"""Unix-socket metric ingestion with replaceable worker generations.

``IngestService`` listens on a local Unix domain stream socket, speaks UTF-8
JSON lines with up to four collector connections and executes every accepted
batch in an independent worker process through ``MetricStore.run``. A new
generation is started by ``reload``: the candidate process proves it can open
the current logical library (including a registered archive) before it is
allowed to take over, and the previous process is retired and reaped only
after its already accepted batches have concluded.

Only the Python 3.9+ standard library is used beyond :mod:`budget_db`.
"""
import json
import os
import re
import socket
import sqlite3
import subprocess
import sys
import threading
from collections import OrderedDict, deque
from contextlib import suppress
from pathlib import Path
from selectors import DefaultSelector, EVENT_READ, EVENT_WRITE

# ``python -I`` (isolated mode) implies -P, so the script directory is not put
# on sys.path automatically; add it explicitly so the worker can find budget_db.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from budget_db import (BatchStopped, HistoryUnavailable, MetricStore, Record,  # noqa: E402
                       Totals)


_INT64_MAX = (1 << 63) - 1
_MAX_BUDGET = 2_000_000
_MAX_CLIENTS = 4
_MAX_FRAME_BYTES = 4096
_MAX_OPS = 16
_HISTORY_DEPTH = 4
_MAX_SOURCE_BYTES = 64
_MAX_VALUE = 1_000_000_000
_PROBE_BUDGET = 100_000
_CLIENT_NAME = re.compile(r'[A-Za-z0-9_-]{1,16}')
_LOOP_TIMEOUT = 0.05


def _strict_int(value):
    """True only for genuine ints (booleans are rejected)."""
    return type(value) is int


def _valid_budget(budget):
    return _strict_int(budget) and 1 <= budget <= _MAX_BUDGET


# ---------------------------------------------------------------------------
# Worker process
# ---------------------------------------------------------------------------

def _ctrl_send_line(sock, payload):
    sock.sendall((json.dumps(payload, separators=(',', ':')) + '\n').encode('utf-8'))


def _decode_op(raw):
    if not isinstance(raw, dict):
        raise ValueError('operation must be an object')
    kind = raw.get('op')
    if kind == 'record':
        if set(raw) != {'op', 'tick', 'source', 'value'}:
            raise ValueError('bad record fields')
        return Record(raw['tick'], raw['source'], raw['value'])
    if kind == 'totals':
        if set(raw) != {'op', 'since'}:
            raise ValueError('bad totals fields')
        return Totals(raw['since'])
    raise ValueError('unknown op')


def _worker_main(fd, db_path, budget, trial):
    """Open the logical library, report readiness, then run batches.

    The readiness probe executes a read-only ``Totals`` batch: with a
    registered migration this ATTACHes the archive too, so a candidate that
    cannot open either file exits before it can take over. The trial never
    writes metrics and never consumes a collector frame.
    """
    ctrl = socket.socket(fileno=fd)
    try:
        store = MetricStore(db_path)
        store.run([Totals(0)], budget=_PROBE_BUDGET)
    except BaseException as exc:
        try:
            _ctrl_send_line(ctrl, {'kind': 'startup_error',
                                   'error_type': type(exc).__name__})
        except OSError:
            pass
        ctrl.close()
        sys.exit(1)
    _ctrl_send_line(ctrl, {'kind': 'ready'})
    if trial:
        # Report readiness and then leave through the same candidate-exit
        # branch the operator is rehearsing, before taking over.
        ctrl.close()
        sys.exit(73)
    reader = ctrl.makefile('rb')
    try:
        for line in reader:
            message = json.loads(line.decode('utf-8'))
            kind = message.get('kind')
            if kind == 'shutdown':
                break
            if kind != 'run':
                continue
            req_id = message['req_id']
            try:
                operations = tuple(_decode_op(raw) for raw in message['ops'])
                results = store.run(operations, budget=budget)
                outcome = {'status': 'ok', 'results': results}
            except HistoryUnavailable as exc:
                # The whole batch was rolled back inside run(); the accepted
                # id stays occupied and its reply is recorded for replays.
                outcome = {'status': 'history_unavailable', 'reason': exc.reason}
            except BatchStopped as stopped:
                outcome = {'status': 'budget_exhausted',
                           'completed': stopped.completed,
                           'callbacks': stopped.callbacks}
            except sqlite3.Error as error:
                outcome = {'status': 'sqlite_error',
                           'error_type': type(error).__name__}
            except BaseException as error:  # pragma: no cover - defensive
                outcome = {'status': 'internal_error',
                           'error_type': type(error).__name__}
            _ctrl_send_line(ctrl, {'kind': 'result', 'req_id': req_id,
                                   'outcome': outcome})
    finally:
        reader.close()
        ctrl.close()


# ---------------------------------------------------------------------------
# Main-process state objects
# ---------------------------------------------------------------------------

class _Slot:
    """One queued reply position on one connection, delivered in FIFO order."""

    __slots__ = ('batch', 'reject_payload', 'data', 'sent', 'held', 'closing')

    def __init__(self, batch=None, reject_payload=None, closing=False):
        self.batch = batch                  # accepted batch reply (shared)
        self.reject_payload = reject_payload  # immediate protocol rejection
        self.data = None
        self.sent = 0
        self.held = False
        self.closing = closing              # close the connection once flushed

    def payload(self):
        if self.reject_payload is not None:
            return self.reject_payload
        if self.batch is not None:
            return self.batch.payload
        return None


class _Batch:
    """Original frame and final reply of one accepted batch (last four kept)."""

    __slots__ = ('id', 'raw_frame', 'generation', 'payload')

    def __init__(self, batch_id, raw_frame, generation):
        self.id = batch_id
        self.raw_frame = raw_frame
        self.generation = generation
        self.payload = None


class _Worker:
    def __init__(self, proc, ctrl, generation, budget, candidate, trial):
        self.proc = proc
        self.ctrl = ctrl
        self.ctrl_in = bytearray()
        self.ctrl_out = bytearray()
        self.generation = generation
        self.budget = budget
        self.candidate = candidate
        self.trial = trial
        self.ready = False
        self.dead = False
        # req_id -> (conn, _Batch); slots reference the batch independently.
        self.pending = {}


class _Conn:
    def __init__(self, sock):
        self.sock = sock
        self.name = None
        self.registered = False
        self.inbuf = bytearray()
        self.pending_frame = None           # complete raw line awaiting processing
        self.oversized = False
        self.closed = False
        self.outbox = deque()
        self.next_id = 1
        self.history = OrderedDict()        # batch id -> _Batch (last four)
        self.holds = set()                  # ids whose reply must be held

    def fragment_bytes(self):
        total = len(self.inbuf)
        if self.pending_frame is not None:
            total += len(self.pending_frame) + 1
        return total


class IngestService:
    """Local JSON-lines ingestion service with reloadable worker generations."""

    def __init__(self, path, socket_path, *, budget):
        if not _valid_budget(budget):
            raise ValueError('budget must be an integer between 1 and 2000000')
        socket_path = os.path.abspath(os.fspath(socket_path))
        parent = os.path.dirname(socket_path)
        if not os.path.isdir(parent):
            raise ValueError('socket parent directory must exist')
        if os.path.lexists(socket_path):
            raise FileExistsError('socket path already exists: %s' % socket_path)
        self._path = os.path.abspath(os.fspath(path))
        self._socket_path = socket_path
        self._closing = False
        self._closed = False
        self._lock = threading.Lock()
        self._commands = deque()
        self._wake_r, self._wake_w = socket.socketpair(socket.AF_UNIX,
                                                       socket.SOCK_STREAM)
        self._wake_r.setblocking(False)
        self._wake_w.setblocking(False)
        self._selector = DefaultSelector()
        self._selector.register(self._wake_r, EVENT_READ)
        self._conns = []
        self._next_req_id = 1
        self._generation = 1
        self._reload = None                 # active reload state machine
        self._active = None
        self._listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self._listener.setblocking(False)
        self._listener.bind(socket_path)
        self._listener.listen(_MAX_CLIENTS + 4)
        self._selector.register(self._listener, EVENT_READ)
        try:
            worker = self._spawn_worker(1, budget, candidate=False, trial=False)
        except BaseException:
            self._selector.close()
            self._listener.close()
            with suppress(FileNotFoundError):
                os.unlink(socket_path)
            raise
        self._active = worker
        self._thread = threading.Thread(target=self._run_loop, daemon=True)
        self._thread.start()
        # The first generation must be ready (library and archive openable)
        # before the constructor reports success.
        self._await(lambda: worker.ready or worker.dead)
        if worker.dead:
            self.close()
            raise RuntimeError('first generation worker failed to open the metric library')

    # ------------------------------------------------------------------
    # Public control API (serialized through the network loop thread)
    # ------------------------------------------------------------------

    def reload(self, *, budget, trial_exit=False):
        if not _valid_budget(budget):
            raise ValueError('budget must be an integer between 1 and 2000000')
        return self._submit(('reload', budget, bool(trial_exit)))

    def hold_reply(self, client, batch_id):
        return self._submit(('hold', client, batch_id))

    def release_reply(self, client, batch_id):
        return self._submit(('release', client, batch_id))

    def observe(self):
        return self._submit(('observe',))

    def close(self):
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._closing = True
        self._wake_loop()
        self._thread.join()
        self._wake_r.close()
        self._wake_w.close()

    # ------------------------------------------------------------------
    # Command plumbing
    # ------------------------------------------------------------------

    def _submit(self, command):
        if self._closed or self._closing:
            raise RuntimeError('service is closed')
        box = {'event': threading.Event(), 'result': None, 'error': None}
        with self._lock:
            self._commands.append((command, box))
        self._wake_loop()
        box['event'].wait()
        if box['error'] is not None:
            raise box['error']
        return box['result']

    def _wake_loop(self):
        try:
            self._wake_w.send(b'\x00')
        except OSError:
            pass

    def _await(self, condition):
        while not condition():
            if self._closed:
                raise RuntimeError('service is closed')
            threading.Event().wait(_LOOP_TIMEOUT)

    # ------------------------------------------------------------------
    # Worker lifecycle
    # ------------------------------------------------------------------

    def _spawn_worker(self, generation, budget, *, candidate, trial):
        parent_sock, child_sock = socket.socketpair(socket.AF_UNIX,
                                                    socket.SOCK_STREAM)
        script = str(Path(__file__).resolve())
        proc = subprocess.Popen(
            [sys.executable, '-I', script, '--worker', str(child_sock.fileno()),
             self._path, str(budget), '1' if trial else '0'],
            pass_fds=(child_sock.fileno(),))
        child_sock.close()
        parent_sock.setblocking(False)
        worker = _Worker(proc, parent_sock, generation, budget, candidate, trial)
        self._selector.register(parent_sock, EVENT_READ, ('worker', worker))
        return worker

    def _reap_worker(self, worker):
        if worker.dead:
            return worker.proc.returncode
        worker.dead = True
        with suppress(OSError):
            self._selector.unregister(worker.ctrl)
        with suppress(OSError):
            worker.ctrl.close()
        return worker.proc.wait()

    # ------------------------------------------------------------------
    # Main selector loop
    # ------------------------------------------------------------------

    def _run_loop(self):
        try:
            while not self._closing:
                self._pump_commands()
                self._pump_reload()
                events = self._selector.select(_LOOP_TIMEOUT)
                for key, mask in events:
                    tag = key.data
                    if key.fileobj is self._wake_r:
                        self._drain_wake()
                    elif tag is None:
                        self._accept_new()
                    elif tag[0] == 'client':
                        self._service_client(tag[1], mask)
                    elif tag[0] == 'worker':
                        self._service_worker(tag[1], mask)
                self._process_pending_frames()
                self._pump_conn_writes()
                self._pump_worker_writes()
                self._sync_interest()
        finally:
            self._teardown()

    def _drain_wake(self):
        try:
            while self._wake_r.recv(4096):
                pass
        except OSError:
            pass

    def _teardown(self):
        for conn in list(self._conns):
            self._close_conn(conn)
        with suppress(OSError):
            self._selector.unregister(self._listener)
        with suppress(OSError):
            self._listener.close()
        workers = [self._active]
        if self._reload is not None and self._reload.get('candidate') is not None:
            workers.append(self._reload['candidate'])
        for worker in workers:
            if worker is None or worker.dead:
                continue
            with suppress(OSError):
                worker.proc.terminate()
            try:
                worker.proc.wait(timeout=2)
            except subprocess.TimeoutExpired:
                worker.proc.kill()
                worker.proc.wait()
            self._reap_worker(worker)
        with suppress(OSError):
            self._selector.close()
        with suppress(FileNotFoundError):
            os.unlink(self._socket_path)
        while self._commands:
            _, box = self._commands.popleft()
            box['error'] = RuntimeError('service is closed')
            box['event'].set()

    # ------------------------------------------------------------------
    # Control commands executed inside the loop thread
    # ------------------------------------------------------------------

    def _pump_commands(self):
        # A reload command stays queued while its state machine runs and is
        # completed by _finish_reload; every other command runs immediately.
        while self._commands:
            command, box = self._commands[0]
            if command[0] == 'reload' and self._reload is not None:
                return
            self._commands.popleft()
            if command[0] == 'reload' and self._reload is None:
                # First time this reload is pumped: spawn the candidate and
                # keep the command queued until the state machine finishes.
                self._handle_command(command)
                self._commands.appendleft((command, box))
                continue
            try:
                result = self._handle_command(command)
            except BaseException as error:  # propagate to the caller
                box['error'] = error
                box['event'].set()
                continue
            box['result'] = result
            box['event'].set()

    def _handle_command(self, command):
        kind = command[0]
        if kind == 'observe':
            clients = OrderedDict()
            for conn in self._conns:
                if not conn.registered:
                    continue
                held_id = None
                for slot in conn.outbox:
                    if slot.held:
                        held_id = slot.batch.id if slot.batch else None
                        break
                clients[conn.name] = {
                    'fragment_bytes': conn.fragment_bytes(),
                    'held_id': held_id,
                }
            return {
                'generation': self._generation,
                'worker_pid': self._active.proc.pid if self._active else None,
                'clients': clients,
            }
        if kind == 'hold':
            conn = self._find_conn(command[1])
            if not _strict_int(command[2]) or not 1 <= command[2] <= _INT64_MAX:
                raise ValueError('id must be a positive 64-bit integer')
            conn.holds.add(command[2])
            for slot in conn.outbox:
                self._materialize_slot(conn, slot)
            return None
        if kind == 'release':
            conn = self._find_conn(command[1])
            if not _strict_int(command[2]) or not 1 <= command[2] <= _INT64_MAX:
                raise ValueError('id must be a positive 64-bit integer')
            conn.holds.discard(command[2])
            for slot in conn.outbox:
                if slot.held and slot.batch is not None and slot.batch.id == command[2]:
                    slot.held = False
                    self._materialize_slot(conn, slot)
            return None
        if kind == 'reload':
            return self._start_reload(command[1], command[2])
        raise RuntimeError('unknown command %r' % (command,))

    def _find_conn(self, name):
        for conn in self._conns:
            if conn.registered and conn.name == name:
                return conn
        raise ValueError('unknown client: %r' % name)

    # ------------------------------------------------------------------
    # Reload state machine
    # ------------------------------------------------------------------

    def _start_reload(self, budget, trial):
        candidate = self._spawn_worker(self._generation + 1, budget,
                                       candidate=True, trial=trial)
        self._reload = {'phase': 'wait_ready', 'candidate': candidate,
                        'trial': trial, 'budget': budget}

    def _pump_reload(self):
        state = self._reload
        if state is None:
            return
        candidate = state['candidate']
        old = self._active

        candidate_code = candidate.proc.poll()
        if candidate_code is not None:
            # Candidate exited before being allowed to take over: the same
            # branch covers startup failures and the rehearsed trial exit.
            self._reap_worker(candidate)
            self._finish_reload({
                'status': 'candidate_exit',
                'generation': self._generation,
                'candidate_pid': candidate.proc.pid,
                'exit_code': candidate_code,
            })
            return

        if state['phase'] == 'wait_ready':
            if candidate.ready:
                state['phase'] = 'drain_old'
            return

        if state['phase'] == 'drain_old':
            # New accepts stop here. Already accepted batches keep running on
            # the old generation; buffered frames and half frames wait for the
            # new generation without blocking the handoff.
            if old is not None and not old.dead and old.pending:
                return
            if old is not None and not old.dead:
                self._queue_worker_line(old, {'kind': 'shutdown'})
            state['phase'] = 'retire_old'
            return

        if state['phase'] == 'retire_old':
            if old is not None and not old.dead and old.proc.poll() is None:
                return
            retired_pid = old.proc.pid if old is not None else None
            if old is not None and not old.dead:
                self._reap_worker(old)
            candidate.candidate = False
            self._active = candidate
            self._generation += 1
            self._finish_reload({
                'status': 'switched',
                'generation': self._generation,
                'worker_pid': candidate.proc.pid,
                'retired_pid': retired_pid,
            })

    def _finish_reload(self, result):
        self._reload = None
        # The deferred reload command sits at the head of the queue.
        for index, (command, box) in enumerate(self._commands):
            if command[0] == 'reload':
                del self._commands[index]
                box['result'] = result
                box['event'].set()
                return

    def _queue_worker_line(self, worker, payload):
        worker.ctrl_out.extend(
            (json.dumps(payload, separators=(',', ':')) + '\n').encode('utf-8'))
        self._sync_worker_interest(worker)

    # ------------------------------------------------------------------
    # Listener and client connections
    # ------------------------------------------------------------------

    def _accept_new(self):
        try:
            sock, _ = self._listener.accept()
        except BlockingIOError:
            return
        sock.setblocking(False)
        registered = sum(1 for conn in self._conns if conn.registered)
        if registered >= _MAX_CLIENTS:
            with suppress(OSError):
                sock.sendall(
                    (json.dumps({'status': 'busy'}) + '\n').encode('utf-8'))
            sock.close()
            return
        conn = _Conn(sock)
        self._conns.append(conn)
        self._selector.register(sock, EVENT_READ, ('client', conn))

    def _service_client(self, conn, mask):
        if conn.closed:
            return
        if mask & EVENT_READ:
            self._read_client(conn)
        if not conn.closed and (mask & EVENT_WRITE):
            self._pump_conn_writes()

    def _read_client(self, conn):
        try:
            chunk = conn.sock.recv(4096)
        except BlockingIOError:
            return
        except OSError:
            self._close_conn(conn)
            return
        if not chunk:
            # A residual half frame on disconnect never enters the library.
            self._close_conn(conn)
            return
        if conn.oversized:
            return
        conn.inbuf.extend(chunk)
        # A frame including its newline may use at most 4096 bytes. Reaching
        # the cap without the newline terminates the connection.
        if b'\n' not in conn.inbuf and len(conn.inbuf) >= _MAX_FRAME_BYTES:
            conn.oversized = True
            self._reject_and_close(conn, {'status': 'frame_too_large'})
            return
        if conn.pending_frame is None and b'\n' in conn.inbuf:
            line_bytes, rest = conn.inbuf.split(b'\n', 1)
            if len(line_bytes) + 1 > _MAX_FRAME_BYTES:
                conn.oversized = True
                self._reject_and_close(conn, {'status': 'frame_too_large'})
                return
            conn.pending_frame = line_bytes.decode('utf-8')
            conn.inbuf = bytearray(rest)

    def _process_pending_frames(self):
        for conn in list(self._conns):
            if conn.closed or conn.pending_frame is None:
                continue
            if conn.registered and conn.outbox:
                # Preserve per-connection ordering and the single outstanding
                # accepted-batch limit; wait until the head position clears.
                continue
            frame = conn.pending_frame
            conn.pending_frame = None
            self._handle_frame(conn, frame)
            if conn.closed:
                continue
            if conn.pending_frame is None and not conn.oversized:
                # A frame buffered through a reload (or while the outbox was
                # occupied) is now consumed: resume reading so a half frame can
                # be completed. _sync_interest runs again later in the same tick.
                with suppress(OSError):
                    self._selector.modify(conn.sock, EVENT_READ,
                                          ('client', conn))

    def _handle_frame(self, conn, raw_frame):
        try:
            message = json.loads(raw_frame)
        except ValueError:
            self._reject_and_close(conn, {'status': 'invalid_frame'})
            return
        if not isinstance(message, dict):
            self._reject_and_close(conn, {'status': 'invalid_frame'})
            return
        if not conn.registered:
            self._handle_registration(conn, message)
        else:
            self._handle_batch_frame(conn, message, raw_frame)

    def _handle_registration(self, conn, message):
        if set(message) != {'client'} or not isinstance(message['client'], str):
            self._reject_and_close(conn, {'status': 'invalid_frame'})
            return
        name = message['client']
        if _CLIENT_NAME.fullmatch(name) is None:
            self._reject_and_close(conn, {'status': 'invalid_frame'})
            return
        if any(other.registered and other.name == name for other in self._conns):
            self._reject_and_close(conn, {'status': 'invalid_frame'})
            return
        if sum(1 for other in self._conns if other.registered) >= _MAX_CLIENTS:
            self._reject_and_close(conn, {'status': 'busy'})
            return
        conn.registered = True
        conn.name = name
        self._enqueue_payload(conn, {'status': 'connected'})

    def _handle_batch_frame(self, conn, message, raw_frame):
        if set(message) != {'id', 'ops'}:
            self._reject_and_close(conn, {'status': 'invalid_frame'})
            return
        batch_id = message['id']
        if not _strict_int(batch_id) or not 1 <= batch_id <= _INT64_MAX:
            self._reject_and_close(conn, {'status': 'invalid_frame'})
            return
        if batch_id < conn.next_id:
            self._handle_replay_or_expired(conn, batch_id, raw_frame)
            return
        if batch_id > conn.next_id:
            self._enqueue_payload(conn, {'id': batch_id,
                                         'status': 'out_of_sequence'})
            return
        operations = self._validate_ops(message.get('ops'))
        if operations is None:
            self._reject_and_close(conn, {'status': 'invalid_frame'})
            return
        # A new batch is accepted only when it is actually assigned to the
        # active generation's worker.
        if self._active is None or self._active.dead or self._reload is not None:
            conn.pending_frame = raw_frame
            return
        self._accept_batch(conn, batch_id, raw_frame, operations)

    def _handle_replay_or_expired(self, conn, batch_id, raw_frame):
        batch = conn.history.get(batch_id)
        if batch is None:
            self._enqueue_payload(conn, {'id': batch_id, 'status': 'expired_id'})
            return
        if raw_frame != batch.raw_frame:
            self._enqueue_payload(conn, {'id': batch_id, 'status': 'id_conflict'})
            return
        # Same id and identical original frame: redeliver the recorded reply
        # without re-executing or spending more budget. The slot shares the
        # batch, so a reply still in flight is delivered once it concludes.
        slot = _Slot(batch=batch)
        conn.outbox.append(slot)
        self._materialize_slot(conn, slot)

    def _validate_ops(self, raw_ops):
        if not isinstance(raw_ops, list) or not 1 <= len(raw_ops) <= _MAX_OPS:
            return None
        operations = []
        for raw in raw_ops:
            if not isinstance(raw, dict):
                return None
            kind = raw.get('op')
            if kind == 'record':
                if set(raw) != {'op', 'tick', 'source', 'value'}:
                    return None
                tick, source, value = raw['tick'], raw['source'], raw['value']
                if not _strict_int(tick) or not 0 <= tick <= _INT64_MAX:
                    return None
                if not isinstance(source, str) or not source \
                        or len(source.encode('utf-8')) > _MAX_SOURCE_BYTES:
                    return None
                if not _strict_int(value) or abs(value) > _MAX_VALUE:
                    return None
                operations.append(Record(tick, source, value))
            elif kind == 'totals':
                if set(raw) != {'op', 'since'}:
                    return None
                since = raw['since']
                if not _strict_int(since) or not 0 <= since <= _INT64_MAX:
                    return None
                operations.append(Totals(since))
            else:
                return None
        return operations

    def _accept_batch(self, conn, batch_id, raw_frame, operations):
        worker = self._active
        batch = _Batch(batch_id, raw_frame, worker.generation)
        conn.history[batch_id] = batch
        while len(conn.history) > _HISTORY_DEPTH:
            conn.history.popitem(last=False)
        conn.next_id = batch_id + 1
        conn.outbox.append(_Slot(batch=batch))
        req_id = self._next_req_id
        self._next_req_id += 1
        worker.pending[req_id] = (conn, batch)
        encoded_ops = [self._encode_op(op) for op in operations]
        self._queue_worker_line(worker, {
            'kind': 'run', 'req_id': req_id,
            'generation': worker.generation, 'ops': encoded_ops,
        })

    @staticmethod
    def _encode_op(op):
        if isinstance(op, Record):
            return {'op': 'record', 'tick': op.tick,
                    'source': op.source, 'value': op.value}
        return {'op': 'totals', 'since': op.since}

    def _reject_and_close(self, conn, payload):
        conn.outbox.append(_Slot(reject_payload=payload, closing=True))

    def _enqueue_payload(self, conn, payload):
        slot = _Slot(reject_payload=payload)
        conn.outbox.append(slot)
        self._materialize_slot(conn, slot)

    def _materialize_slot(self, conn, slot):
        payload = slot.payload()
        if payload is None or slot.data is not None:
            return
        if slot.batch is not None and slot.batch.id in conn.holds:
            slot.held = True
            return
        slot.data = (json.dumps(payload, separators=(',', ':'))
                     + '\n').encode('utf-8')

    # ------------------------------------------------------------------
    # Write pumps and interest management
    # ------------------------------------------------------------------

    def _pump_conn_writes(self):
        for conn in list(self._conns):
            if conn.closed:
                continue
            while conn.outbox:
                slot = conn.outbox[0]
                self._materialize_slot(conn, slot)
                if slot.held or slot.data is None:
                    break
                try:
                    sent = conn.sock.send(slot.data[slot.sent:])
                except BlockingIOError:
                    break
                except OSError:
                    self._close_conn(conn)
                    break
                slot.sent += sent
                if slot.sent < len(slot.data):
                    break
                conn.outbox.popleft()
                if slot.closing:
                    self._close_conn(conn)
                    break

    def _sync_interest(self):
        for conn in list(self._conns):
            if conn.closed:
                continue
            # Stop reading while a frame is buffered so the service holds at
            # most one complete frame (plus one unfinished fragment).
            want_read = (conn.pending_frame is None and not conn.oversized)
            want_write = bool(conn.outbox)
            mask = (EVENT_READ if want_read else 0) | (EVENT_WRITE if want_write else 0)
            with suppress(OSError):
                self._selector.modify(conn.sock, mask, ('client', conn))
        workers = [self._active]
        if self._reload is not None:
            workers.append(self._reload['candidate'])
        for worker in workers:
            if worker is not None and not worker.dead:
                self._sync_worker_interest(worker)

    def _sync_worker_interest(self, worker):
        mask = EVENT_READ | (EVENT_WRITE if worker.ctrl_out else 0)
        with suppress(OSError):
            self._selector.modify(worker.ctrl, mask, ('worker', worker))

    def _pump_worker_writes(self):
        workers = [self._active]
        if self._reload is not None:
            workers.append(self._reload['candidate'])
        for worker in workers:
            if worker is None or worker.dead or not worker.ctrl_out:
                continue
            try:
                sent = worker.ctrl.send(worker.ctrl_out)
                del worker.ctrl_out[:sent]
            except OSError:
                continue

    # ------------------------------------------------------------------
    # Worker control channel
    # ------------------------------------------------------------------

    def _service_worker(self, worker, mask):
        if worker.dead:
            return
        if mask & EVENT_WRITE:
            self._pump_worker_writes()
        if worker.dead or not (mask & EVENT_READ):
            return
        try:
            chunk = worker.ctrl.recv(65536)
        except BlockingIOError:
            return
        except OSError:
            chunk = b''
        if not chunk:
            self._handle_worker_death(worker)
            return
        worker.ctrl_in.extend(chunk)
        while b'\n' in worker.ctrl_in:
            line, worker.ctrl_in = worker.ctrl_in.split(b'\n', 1)
            try:
                message = json.loads(line.decode('utf-8'))
            except ValueError:
                continue
            self._handle_worker_message(worker, message)

    def _handle_worker_message(self, worker, message):
        kind = message.get('kind')
        if kind in ('ready', 'startup_error'):
            if kind == 'ready':
                worker.ready = True
            return
        if kind != 'result':
            return
        entry = worker.pending.pop(message['req_id'], None)
        if entry is None:
            return
        conn, batch = entry
        outcome = message['outcome']
        status = outcome['status']
        if status == 'ok':
            batch.payload = {'id': batch.id, 'generation': batch.generation,
                             'status': 'ok', 'results': outcome['results']}
        elif status == 'history_unavailable':
            batch.payload = {'id': batch.id, 'generation': batch.generation,
                             'status': 'history_unavailable',
                             'reason': outcome.get('reason', 'sealed_write')}
        elif status == 'budget_exhausted':
            batch.payload = {'id': batch.id, 'generation': batch.generation,
                             'status': 'budget_exhausted',
                             'completed': outcome['completed'],
                             'callbacks': outcome['callbacks']}
        else:
            batch.payload = {'id': batch.id, 'generation': batch.generation,
                             'status': status,
                             'error_type': outcome.get('error_type', 'Error')}
        if not conn.closed:
            for slot in conn.outbox:
                if slot.batch is batch:
                    self._materialize_slot(conn, slot)

    def _handle_worker_death(self, worker):
        self._reap_worker(worker)
        # Fail every batch that never concluded. Recorded replies of batches
        # already finished stay available for ordered delivery and replay.
        for req_id, (conn, batch) in list(worker.pending.items()):
            worker.pending.pop(req_id, None)
            batch.payload = {'id': batch.id, 'generation': batch.generation,
                             'status': 'internal_error',
                             'error_type': 'WorkerLost'}
            if not conn.closed:
                for slot in conn.outbox:
                    if slot.batch is batch:
                        self._materialize_slot(conn, slot)

    # ------------------------------------------------------------------
    # Connection teardown
    # ------------------------------------------------------------------

    def _close_conn(self, conn):
        if conn.closed:
            return
        conn.closed = True
        with suppress(OSError):
            self._selector.unregister(conn.sock)
        with suppress(OSError):
            conn.sock.close()
        if conn in self._conns:
            self._conns.remove(conn)


if __name__ == '__main__':
    if len(sys.argv) == 6 and sys.argv[1] == '--worker':
        _worker_main(int(sys.argv[2]), sys.argv[3], int(sys.argv[4]),
                     sys.argv[5] == '1')
        sys.exit(0)
