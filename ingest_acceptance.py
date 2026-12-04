"""End-to-end acceptance walkthrough for metric_ingest.

Runs the full operator scenario through real Unix sockets and the public
IngestService control entry points:

  1. a cold/hot library with a held reply, a half frame, a rehearsed candidate
     exit (code 73) and an independent generation-1 totals connection;
  2. a real generation switch while the reply is still owed and the half frame
     is incomplete, then completing the frame, releasing the hold, reading the
     cross-generation replies in order, replay/id_conflict, a short write and a
     real sqlite IntegrityError;
  3. an overlong unfinished frame (frame_too_large) that leaves the other
     connection working, plus final verification of every committed key.

Run: python3 -I ingest_acceptance.py
"""
import json
import os
import socket
import sqlite3
import sys
import time
from pathlib import Path
from tempfile import TemporaryDirectory

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from budget_db import MetricStore, Record  # noqa: E402
from metric_ingest import IngestService  # noqa: E402


def connect(sock_path):
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.connect(sock_path)
    return sock


def send_line(sock, obj):
    sock.sendall((json.dumps(obj, separators=(',', ':')) + '\n').encode('utf-8'))


_line_buffers = {}


def recv_line(sock):
    buf = _line_buffers.setdefault(sock.fileno(), b'')
    while b'\n' not in buf:
        chunk = sock.recv(4096)
        if not chunk:
            raise ConnectionError('connection closed')
        buf += chunk
    line, buf = buf.split(b'\n', 1)
    _line_buffers[sock.fileno()] = buf
    return json.loads(line.decode('utf-8'))


def wait_until(description, predicate, timeout=10):
    deadline = time.monotonic() + timeout
    while True:
        if predicate():
            return
        if time.monotonic() > deadline:
            raise AssertionError('timed out waiting for %s' % description)
        time.sleep(0.02)


def key_exists(db_path, tick, source):
    with sqlite3.connect(db_path) as db:
        return db.execute('SELECT 1 FROM metrics WHERE tick = ? AND source = ?',
                          (tick, source)).fetchone() is not None


def main():
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        main_db = root / 'metrics.db'
        archive_db = root / 'archive.db'
        sock_path = str(root / 'ingest.sock')

        # --- Fixture: cold/hot split [10, 20), north@12 moved away -------
        MetricStore(archive_db)
        store = MetricStore(main_db)
        store.run([Record(12, 'north', 2)]
                  + [Record(100 + i, 'south', 1) for i in range(1024)],
                  budget=100_000)
        store.begin_move(archive_db, 10, 20)
        done = False
        while not done:
            done = store.advance_move(256).done
        assert not key_exists(main_db, 12, 'north')
        assert key_exists(archive_db, 12, 'north')

        service = IngestService(main_db, sock_path, budget=100_000)
        try:
            north = connect(sock_path)
            send_line(north, {'client': 'north'})
            assert recv_line(north) == {'status': 'connected'}
            other = connect(sock_path)
            send_line(other, {'client': 'probe'})
            assert recv_line(other) == {'status': 'connected'}

            # --- Hold id=1, then send the mixed batch --------------------
            service.hold_reply('north', 1)
            frame1 = {'id': 1, 'ops': [
                {'op': 'record', 'tick': 11, 'source': 'north', 'value': 5},
                {'op': 'record', 'tick': 51, 'source': 'north', 'value': 7},
                {'op': 'totals', 'since': 0},
            ]}
            raw_frame1 = json.dumps(frame1, separators=(',', ':')) + '\n'
            send_line(north, frame1)
            wait_until('id=1 held',
                       lambda: service.observe()['clients']['north']['held_id'] == 1)
            print('id=1 reply held; independent connections see the commit:')
            print('  north@11 in archive:', key_exists(archive_db, 11, 'north'))
            print('  north@51 in main   :', key_exists(main_db, 51, 'north'))
            assert key_exists(archive_db, 11, 'north')
            assert key_exists(main_db, 51, 'north')

            # --- Half of id=2 while the hold is still in place -----------
            frame2 = {'id': 2, 'ops': [
                {'op': 'record', 'tick': 14, 'source': 'north', 'value': 11},
                {'op': 'record', 'tick': 54, 'source': 'north', 'value': 13},
                {'op': 'totals', 'since': 0},
            ]}
            raw_frame2 = json.dumps(frame2, separators=(',', ':')) + '\n'
            head = raw_frame2[:30]
            north.sendall(head.encode('utf-8'))
            wait_until('half frame byte count',
                       lambda: service.observe()['clients']['north']['fragment_bytes'] == len(head))
            observed = service.observe()
            print('half frame observed fragment_bytes:',
                  observed['clients']['north']['fragment_bytes'])

            # --- Rehearsed candidate exit --------------------------------
            trial = service.reload(budget=512, trial_exit=True)
            print('trial reload result:', trial)
            assert trial['status'] == 'candidate_exit'
            assert trial['exit_code'] == 73
            assert trial['generation'] == 1
            after_trial = service.observe()
            assert after_trial['generation'] == 1
            assert after_trial['clients']['north']['held_id'] == 1
            assert after_trial['clients']['north']['fragment_bytes'] == len(head)

            # The other connection still gets a generation-1 full summary.
            send_line(other, {'id': 1, 'ops': [{'op': 'totals', 'since': 0}]})
            summary = recv_line(other)
            print('independent gen-1 totals:', summary)
            assert summary['generation'] == 1 and summary['status'] == 'ok'
            rows = {row[0]: (row[1], row[2]) for row in summary['results'][0]}
            assert rows['south'] == (1024, 1024)
            assert rows['north'] == (3, 14)

            # --- Real switch with reply owed and half frame pending ------
            switched = service.reload(budget=512)
            print('real reload result:', switched)
            assert switched['status'] == 'switched'
            assert switched['generation'] == 2
            gen1_pid = switched['retired_pid']
            gen2_pid = switched['worker_pid']
            assert gen1_pid != gen2_pid
            wait_until('generation 1 reaped',
                       lambda: service.observe()['worker_pid'] == gen2_pid)
            # The retired process must actually be gone (the service, not this
            # script, owns and reaps it).
            assert _process_gone(gen1_pid), 'generation 1 still alive'
            print('generation 1 pid %d retired; active pid %d' % (gen1_pid, gen2_pid))
            assert service.observe()['generation'] == 2

            # Complete the half frame; gen-2 must accept it. The completed
            # frame queues behind the still-held id=1 reply, so observe()
            # reports the whole raw line until the hold is released.
            north.sendall(raw_frame2[len(head):].encode('utf-8'))
            wait_until('completed frame buffered behind the hold',
                       lambda: service.observe()['clients']['north']['fragment_bytes']
                       == len(raw_frame2))
            assert service.observe()['clients']['north']['held_id'] == 1

            # Release the hold and read replies in order.
            service.release_reply('north', 1)
            wait_until('buffered frame consumed by generation 2',
                       lambda: service.observe()['clients']['north']['fragment_bytes'] == 0)
            reply1 = recv_line(north)
            reply2 = recv_line(north)
            print('reply id=1:', reply1)
            print('reply id=2:', reply2)
            assert reply1['id'] == 1 and reply1['generation'] == 1
            assert reply1['status'] == 'ok'
            rows1 = {row[0]: (row[1], row[2]) for row in reply1['results'][2]}
            assert rows1['north'] == (3, 14), rows1
            assert reply2['id'] == 2 and reply2['generation'] == 2
            assert reply2['status'] == 'budget_exhausted'
            assert reply2['completed'] == 2
            assert reply2['callbacks'] == 512
            assert 'results' not in reply2

            # Both id=2 keys rolled back across both files.
            print('after rollback north@14 exists:', key_exists(archive_db, 14, 'north'))
            print('after rollback north@54 exists:', key_exists(main_db, 54, 'north'))
            assert not key_exists(archive_db, 14, 'north')
            assert not key_exists(main_db, 54, 'north')

            # --- Replay semantics ----------------------------------------
            north.sendall(raw_frame1.encode('utf-8'))
            replayed = recv_line(north)
            print('replay id=1:', replayed)
            assert replayed == reply1
            send_line(north, {'id': 1, 'ops': [{'op': 'totals', 'since': 0}]})
            conflict = recv_line(north)
            print('changed id=1:', conflict)
            assert conflict == {'id': 1, 'status': 'id_conflict'}

            # --- A fresh short write succeeds under gen 2 -----------------
            send_line(north, {'id': 3,
                              'ops': [{'op': 'record', 'tick': 70,
                                       'source': 'north', 'value': 9}]})
            short_reply = recv_line(north)
            print('short write id=3:', short_reply)
            assert short_reply['status'] == 'ok' and short_reply['generation'] == 2
            assert key_exists(main_db, 70, 'north')

            # --- A genuine conflicting old key yields sqlite_error --------
            send_line(north, {'id': 4,
                              'ops': [{'op': 'record', 'tick': 51,
                                       'source': 'north', 'value': 99}]})
            sql_reply = recv_line(north)
            print('conflicting old key id=4:', sql_reply)
            assert sql_reply['status'] == 'sqlite_error'
            assert sql_reply['error_type'] == 'IntegrityError'
            assert sql_reply['generation'] == 2

            # --- Overlong unfinished frame on another connection ---------
            long_conn = connect(sock_path)
            send_line(long_conn, {'client': 'long'})
            assert recv_line(long_conn) == {'status': 'connected'}
            long_conn.sendall(b'{"id":99,"ops":[' + b'x' * 4200)  # no newline
            too_large = recv_line(long_conn)
            print('oversized frame:', too_large)
            assert too_large == {'status': 'frame_too_large'}
            assert _peer_closed(long_conn)
            long_conn.close()

            # The original connection still submits another batch and receives
            # a real generation-2 conclusion (the big summary exceeds 512).
            send_line(north, {'id': 5,
                              'ops': [{'op': 'totals', 'since': 0}]})
            after_long = recv_line(north)
            print('batch after frame_too_large:', after_long['status'],
                  'generation', after_long['generation'])
            assert after_long['status'] in ('ok', 'budget_exhausted')
            assert after_long['generation'] == 2
            other.close()
            north.close()

            # --- Final committed key values ------------------------------
            final_main = {(tick, source): value
                          for tick, source, value in _all_rows(main_db)}
            final_archive = {(tick, source): value
                             for tick, source, value in _all_rows(archive_db)}
            print('final archive rows:', sorted(final_archive.items()))
            print('final main north rows:',
                  sorted((k, v) for k, v in final_main.items() if k[1] == 'north'))
            assert final_archive[(11, 'north')] == 5
            assert final_archive[(12, 'north')] == 2
            assert (14, 'north') not in final_archive
            assert final_main[(51, 'north')] == 7
            assert (54, 'north') not in final_main
            assert final_main[(70, 'north')] == 9
            assert sum(1 for key in final_main if key[1] == 'south') == 1024
        finally:
            service.close()
            assert not Path(sock_path).exists()
    print('INGEST ACCEPTANCE OK')


def _all_rows(path):
    with sqlite3.connect(path) as db:
        return tuple(db.execute('SELECT tick, source, value FROM metrics'))


def _process_gone(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return True
    except PermissionError:
        return False
    return False


def _peer_closed(sock):
    sock.settimeout(2)
    try:
        return sock.recv(1) == b''
    except (socket.timeout, ConnectionResetError):
        # A reset is the peer (service) closing right after the error reply.
        return isinstance(sys.exc_info()[1], ConnectionResetError)
    finally:
        sock.settimeout(None)


if __name__ == '__main__':
    main()
