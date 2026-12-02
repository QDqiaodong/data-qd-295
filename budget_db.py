"""Run typed metric batches with a SQLite VM progress budget."""
import os
import re
import sqlite3
import threading
import urllib.parse
from collections import deque
from contextlib import closing
from dataclasses import dataclass


class BatchStopped(Exception):
    def __init__(self, reason, completed, callbacks):
        super().__init__(reason)
        self.reason = reason
        self.completed = completed
        self.callbacks = callbacks


@dataclass(frozen=True)
class Record:
    tick: int
    source: str
    value: int


@dataclass(frozen=True)
class Totals:
    since: int


@dataclass(frozen=True)
class MoveResult:
    """Outcome of one advance_move() step.

    touched is the number of distinct logical keys changed in either metrics
    table during this step; a key moved from the original database to the
    archive counts once. done is True once no in-range key remains in the
    original database.
    """
    touched: int
    done: bool


_INT64_MAX = (1 << 63) - 1
_MAX_CREDIT = 2_000_000
_MAX_VALUE = 1_000_000_000
_MAX_SOURCE_BYTES = 64
_MAX_QUEUE = 32
_MAX_BATCH_OPS = 16
_MAX_MOVE_LIMIT = 256
_TENANT_NAME = re.compile(r'[A-Za-z0-9_-]{1,16}')

_CREATE_METRICS_SQL = ('CREATE TABLE IF NOT EXISTS metrics (tick INTEGER NOT NULL, source TEXT NOT NULL, '
                       'value INTEGER NOT NULL, PRIMARY KEY (tick, source))')
_MOVE_TABLE_SQL = ('CREATE TABLE IF NOT EXISTS metric_move (id INTEGER PRIMARY KEY CHECK (id = 1), '
                   'archived_to TEXT NOT NULL, start_tick INTEGER NOT NULL, stop_tick INTEGER NOT NULL)')


def _rw_uri(path):
    """A read-write SQLite URI that refuses to create a missing file."""
    return 'file:' + urllib.parse.quote(os.path.abspath(path), safe='') + '?mode=rw'


def _attach_archive(db, archived_to):
    """Attach the archive under a schema name not already used by this connection."""
    existing = {row[1] for row in db.execute('PRAGMA database_list')}
    name = 'archive'
    suffix = 2
    while name in existing:
        name = 'archive%d' % suffix
        suffix += 1
    db.execute('ATTACH DATABASE ? AS %s' % name, (_rw_uri(archived_to),))
    return name


def _load_move(db):
    """Return the single migration row (archived_to, start, stop), or None."""
    row = db.execute('SELECT archived_to, start_tick, stop_tick FROM metric_move').fetchone()
    if row is None:
        return None
    return row[0], row[1], row[2]


def _read_move(path):
    """Open the original database read-only-ish to read its migration record."""
    with closing(sqlite3.connect(path, timeout=2)) as db, db:
        try:
            return _load_move(db)
        except sqlite3.OperationalError:
            return None


def _validate_empty_metrics_target(target):
    """Check the archive candidate: metrics table with the original schema and no rows."""
    with closing(sqlite3.connect(target, timeout=2)) as db, db:
        columns = db.execute('PRAGMA table_info(metrics)').fetchall()
        if [(column[1], column[2], column[5]) for column in columns] != [
                ('tick', 'INTEGER', 1), ('source', 'TEXT', 2), ('value', 'INTEGER', 0)]:
            raise ValueError('target must keep the metrics table schema and (tick, source) primary key')
        if db.execute('SELECT COUNT(*) FROM metrics').fetchone()[0] != 0:
            raise ValueError('target metrics table must be empty')
        try:
            existing = db.execute('SELECT COUNT(*) FROM metric_move').fetchone()[0]
        except sqlite3.OperationalError:
            existing = 0
        if existing:
            raise ValueError('target database already participates in a migration')


class MetricStore:
    def __init__(self, path):
        self.path = path
        with closing(sqlite3.connect(path, timeout=2)) as db, db:
            db.execute(_CREATE_METRICS_SQL)

    def begin_move(self, target, start_tick, stop_tick):
        """Register [start_tick, stop_tick) for migration into a separate file.

        Only the migration record is written; metrics rows start moving on the
        first advance_move() call. Registration fails (ValueError) and leaves
        both databases untouched on invalid arguments or a store that does not
        qualify.
        """
        if type(start_tick) is not int or type(stop_tick) is not int:
            raise ValueError('move bounds must be integers')
        if not (0 <= start_tick < stop_tick <= _INT64_MAX):
            raise ValueError('require 0 <= start_tick < stop_tick <= 2**63-1')
        if not isinstance(target, (str, bytes, os.PathLike)):
            raise ValueError('target must be a local file path')
        target_path = os.path.abspath(os.fspath(target))
        if os.path.abspath(os.fspath(self.path)) == target_path:
            raise ValueError('target must differ from the original database')
        if _read_move(self.path) is not None:
            raise ValueError('a migration is already registered for this database')
        if not os.path.isfile(target_path):
            raise ValueError('target must be an existing initialized MetricStore database')
        _validate_empty_metrics_target(target)
        if _read_move(target_path) is not None:
            raise ValueError('target database already participates in a migration')
        with closing(sqlite3.connect(self.path, timeout=2)) as db, db:
            db.execute(_MOVE_TABLE_SQL)
            db.execute('INSERT INTO metric_move (id, archived_to, start_tick, stop_tick) VALUES (1, ?, ?, ?)',
                       (target_path, start_tick, stop_tick))

    def advance_move(self, limit):
        """Move up to limit in-range keys from the original database to the archive.

        Both files change inside one transaction; any SQLite error rolls the
        step (including its progress bookkeeping) back while earlier steps stay
        committed. Returns a MoveResult. Raises ValueError when no migration is
        registered or limit is outside 1..256 (booleans rejected).
        """
        if type(limit) is not int or not 1 <= limit <= _MAX_MOVE_LIMIT:
            raise ValueError('limit must be an integer between 1 and 256')
        move = _read_move(self.path)
        if move is None:
            raise ValueError('no migration is registered for this database')
        archived_to, start_tick, stop_tick = move
        with closing(sqlite3.connect(self.path, timeout=2)) as db:
            # ATTACH happens in autocommit: a missing archive fails here with
            # sqlite3.OperationalError before any write is possible.
            schema = _attach_archive(db, archived_to)
            moved = []
            try:
                db.execute('BEGIN IMMEDIATE')
                cursor = db.execute(
                    'SELECT tick, source, value FROM main.metrics '
                    'WHERE tick >= ? AND tick < ? ORDER BY tick, source LIMIT ?',
                    (start_tick, stop_tick, limit))
                rows = cursor.fetchall()
                for tick, source, value in rows:
                    db.execute('INSERT INTO %s.metrics VALUES (?, ?, ?)' % schema, (tick, source, value))
                    moved.append((tick, source))
                for tick, source in moved:
                    db.execute('DELETE FROM main.metrics WHERE tick = ? AND source = ?', (tick, source))
                pending = db.execute(
                    'SELECT 1 FROM main.metrics WHERE tick >= ? AND tick < ? LIMIT 1',
                    (start_tick, stop_tick)).fetchone()
                db.commit()
            except BaseException:
                db.rollback()
                raise
        return MoveResult(len(moved), pending is None)

    def run(self, operations, *, budget, cancel=None):
        if type(budget) is not int or budget < 1:
            raise ValueError('budget must be a positive callback count')
        operations = tuple(operations)
        for op in operations:
            if isinstance(op, Record):
                if (type(op.tick) is not int or op.tick < 0 or not isinstance(op.source, str)
                        or not op.source or type(op.value) is not int):
                    raise ValueError('invalid metric')
            elif not isinstance(op, Totals) or type(op.since) is not int or op.since < 0:
                raise ValueError('invalid operation')
        move = _read_move(self.path)
        with closing(sqlite3.connect(self.path, timeout=2)) as db, db:
            archive_schema = None
            if move is not None:
                # Fails with sqlite3.Error (never creates an empty archive)
                # before the transaction starts, so no local write remains.
                archive_schema = _attach_archive(db, move[0])
            results = []
            used = 0
            reason = ''

            def progress():
                nonlocal used, reason
                if cancel is not None and cancel.is_set():
                    reason = 'cancelled'
                elif used >= budget:
                    reason = 'budget exhausted'
                else:
                    used += 1
                return bool(reason)

            if cancel is not None and cancel.is_set():
                raise BatchStopped('cancelled', 0, 0)
            db.execute('BEGIN IMMEDIATE' if any(isinstance(op, Record) for op in operations) else 'BEGIN')
            db.set_progress_handler(progress, 1)
            try:
                for op in operations:
                    if isinstance(op, Record):
                        if move is not None:
                            self._insert_split(db, move, op, archive_schema)
                        else:
                            db.execute('INSERT INTO metrics VALUES (?,?,?)', (op.tick, op.source, op.value))
                        results.append(None)
                    else:
                        if move is not None:
                            rows = db.execute(
                                'SELECT source, COUNT(*), SUM(v) FROM ('
                                'SELECT source, value AS v FROM main.metrics WHERE tick >= ? '
                                'UNION ALL '
                                'SELECT source, value FROM %s.metrics WHERE tick >= ?'
                                ') GROUP BY source ORDER BY source' % archive_schema,
                                (op.since, op.since))
                        else:
                            rows = db.execute('SELECT source, COUNT(*), SUM(value) FROM metrics WHERE tick>=? '
                                              'GROUP BY source ORDER BY source', (op.since,))
                        results.append(tuple(rows))
            except sqlite3.OperationalError as error:
                if reason:
                    raise BatchStopped(reason, len(results), used) from error
                raise
            finally:
                db.set_progress_handler(None, 0)
            if cancel is not None and cancel.is_set():
                raise BatchStopped('cancelled', len(results), used)
        return tuple(results)

    @staticmethod
    def _insert_split(db, move, op, archive_schema):
        """Route one Record to the right file, preserving the conflict contract."""
        _, start_tick, stop_tick = move
        in_range = start_tick <= op.tick < stop_tick
        # A logical key lives in exactly one file. Check both files so a
        # duplicate raises sqlite3.IntegrityError just like the single-file
        # contract, regardless of which file owns the key right now.
        schema = archive_schema if in_range else 'main'
        other = 'main' if in_range else archive_schema
        if (db.execute('SELECT 1 FROM %s.metrics WHERE tick = ? AND source = ?' % schema,
                       (op.tick, op.source)).fetchone()
                or db.execute('SELECT 1 FROM %s.metrics WHERE tick = ? AND source = ?' % other,
                              (op.tick, op.source)).fetchone()):
            raise sqlite3.IntegrityError('UNIQUE constraint failed: metrics.tick, metrics.source')
        db.execute('INSERT INTO %s.metrics VALUES (?, ?, ?)' % schema, (op.tick, op.source, op.value))


@dataclass(frozen=True)
class StepResult:
    """Outcome of one MetricScheduler.step() round for one tenant's head batch.

    status is one of 'complete', 'paused', 'budget_exhausted', 'cancelled' or
    'sqlite_error'. used is the number of SQLite VM progress callbacks charged
    this round; remaining is the tenant balance after this round settles.
    results is set only for 'complete', error only for 'sqlite_error'.
    """
    tenant: str
    job_id: int
    status: str
    used: int
    remaining: int
    completed: int
    results: object
    error: object


def _validate_operation(op):
    if isinstance(op, Record):
        if (type(op.tick) is not int or op.tick < 0 or op.tick > _INT64_MAX
                or not isinstance(op.source, str) or not op.source
                or len(op.source.encode('utf-8')) > _MAX_SOURCE_BYTES
                or type(op.value) is not int or abs(op.value) > _MAX_VALUE):
            raise ValueError('invalid metric')
    elif not isinstance(op, Totals) or type(op.since) is not int or op.since < 0 or op.since > _INT64_MAX:
        raise ValueError('invalid operation')


class _Batch:
    __slots__ = ('job_id', 'operations', 'cancel', 'is_read', 'since',
                 'high_water', 'last_rowid', 'accum')

    def __init__(self, job_id, operations, cancel, is_read):
        self.job_id = job_id
        self.operations = operations
        self.cancel = cancel
        self.is_read = is_read
        self.since = operations[0].since if is_read else 0
        # Read-snapshot state for a paused pure-read batch. high_water is the
        # rowid ceiling captured when the batch first executes; rows committed
        # later receive larger rowids and stay invisible to the batch.
        self.high_water = None
        self.last_rowid = 0
        self.accum = {}


class MetricScheduler:
    """Advance queued metric batches one tenant at a time under VM callback credits.

    Tenants rotate in ascending name order. Each step() runs at most one
    tenant's head batch for a round capped at min(quantum, balance) SQLite VM
    progress callbacks. Pure-read batches (a single Totals) pause and resume
    across rounds against the committed snapshot captured when they first
    execute; batches containing Record writes run in a single round and roll
    back entirely when the round cap interrupts them.
    """

    def __init__(self, path, credits, *, quantum=512):
        if type(quantum) is not int or not 128 <= quantum <= 4096:
            raise ValueError('quantum must be an integer between 128 and 4096')
        if not isinstance(credits, dict) or not 1 <= len(credits) <= 8:
            raise ValueError('credits must map 1 to 8 tenants')
        for tenant, amount in credits.items():
            if not isinstance(tenant, str) or _TENANT_NAME.fullmatch(tenant) is None:
                raise ValueError('invalid tenant name')
            if type(amount) is not int or not 0 <= amount <= _MAX_CREDIT:
                raise ValueError('invalid credit amount')
        self.path = path
        self.quantum = quantum
        self._credits = dict(credits)
        self._order = sorted(self._credits)
        self._position = 0
        self._queues = {tenant: deque() for tenant in self._order}
        self._unfinished = 0
        self._next_job_id = 1
        self._closed = False
        with closing(sqlite3.connect(path, timeout=2)) as db, db:
            db.execute(_CREATE_METRICS_SQL)
            try:
                move = _load_move(db)
            except sqlite3.OperationalError:
                move = None
            if move is not None:
                raise ValueError('a registered original database cannot start a new scheduler')

    def add_credit(self, tenant, amount):
        """Add a positive amount to a registered tenant's balance; return it."""
        self._check_open()
        if not isinstance(tenant, str) or tenant not in self._credits:
            raise ValueError('unknown tenant')
        if type(amount) is not int or amount < 1:
            raise ValueError('amount must be a positive integer')
        balance = self._credits[tenant] + amount
        if balance > _MAX_CREDIT:
            raise ValueError('credit balance would exceed the limit')
        self._credits[tenant] = balance
        return balance

    def submit(self, tenant, operations, *, cancel=None):
        """Queue a batch at the tenant's tail; return its increasing batch id."""
        self._check_open()
        if not isinstance(tenant, str) or tenant not in self._credits:
            raise ValueError('unknown tenant')
        if not isinstance(operations, (list, tuple)) or not 1 <= len(operations) <= _MAX_BATCH_OPS:
            raise ValueError('operations must be a list or tuple of 1 to 16 operations')
        operations = tuple(operations)
        for op in operations:
            _validate_operation(op)
        is_read = all(isinstance(op, Totals) for op in operations)
        if is_read and len(operations) != 1:
            raise ValueError('a read-only batch holds exactly one Totals operation')
        if cancel is not None and not isinstance(cancel, threading.Event):
            raise ValueError('cancel must be a threading.Event')
        if self._unfinished >= _MAX_QUEUE:
            raise ValueError('too many unfinished batches')
        batch = _Batch(self._next_job_id, operations, cancel, is_read)
        self._next_job_id += 1
        self._queues[tenant].append(batch)
        self._unfinished += 1
        return batch.job_id

    def step(self):
        """Advance at most one tenant's head batch; return a StepResult or None."""
        self._check_open()
        count = len(self._order)
        for offset in range(count):
            index = (self._position + offset) % count
            tenant = self._order[index]
            queue = self._queues[tenant]
            if not queue:
                continue
            batch = queue[0]
            balance = self._credits[tenant]
            if batch.cancel is not None and batch.cancel.is_set():
                self._position = (index + 1) % count
                queue.popleft()
                self._unfinished -= 1
                return StepResult(tenant, batch.job_id, 'cancelled', 0, balance, 0, None, None)
            if batch.is_read:
                if balance < self.quantum:
                    continue
            elif balance <= 0:
                continue
            self._position = (index + 1) % count
            return self._run_head(tenant, batch)
        return None

    def close(self):
        """Abandon unfinished batches and release their read snapshots."""
        if self._closed:
            return
        self._closed = True
        for queue in self._queues.values():
            queue.clear()
        self._unfinished = 0

    def _check_open(self):
        if self._closed:
            raise ValueError('scheduler is closed')

    def _run_head(self, tenant, batch):
        cap = min(self.quantum, self._credits[tenant])
        if batch.is_read:
            status, used, completed, results, error = self._run_read_round(batch, cap)
        else:
            status, used, completed, results, error = self._run_write_round(batch, cap)
        self._credits[tenant] -= used
        if status != 'paused':
            self._queues[tenant].popleft()
            self._unfinished -= 1
        return StepResult(tenant, batch.job_id, status, used, self._credits[tenant],
                          completed, results, error)

    def _run_read_round(self, batch, cap):
        used = 0
        reason = ''
        cancel = batch.cancel

        def progress():
            nonlocal used, reason
            if cancel is not None and cancel.is_set():
                reason = 'cancelled'
            elif used >= cap:
                reason = 'budget'
            else:
                used += 1
            return bool(reason)

        db = sqlite3.connect(self.path, timeout=2)
        try:
            db.set_progress_handler(progress, 1)
            try:
                if batch.high_water is None:
                    row = db.execute('SELECT MAX(rowid) FROM metrics').fetchone()
                    batch.high_water = 0 if row[0] is None else row[0]
                cursor = db.execute('SELECT rowid, tick, source, value FROM metrics '
                                    'WHERE rowid > ? AND rowid <= ? ORDER BY rowid',
                                    (batch.last_rowid, batch.high_water))
                while True:
                    row = cursor.fetchone()
                    if row is None:
                        break
                    batch.last_rowid = row[0]
                    if row[1] >= batch.since:
                        acc = batch.accum.get(row[2])
                        if acc is None:
                            batch.accum[row[2]] = [1, row[3]]
                        else:
                            acc[0] += 1
                            acc[1] += row[3]
            except sqlite3.OperationalError as error:
                if reason == 'budget':
                    return 'paused', used, 0, None, None
                if reason == 'cancelled':
                    return 'cancelled', used, 0, None, None
                return 'sqlite_error', used, 0, None, error
            except sqlite3.Error as error:
                return 'sqlite_error', used, 0, None, error
            finally:
                db.set_progress_handler(None, 0)
            if cancel is not None and cancel.is_set():
                return 'cancelled', used, 0, None, None
            rows = tuple((source, acc[0], acc[1]) for source, acc in sorted(batch.accum.items()))
            return 'complete', used, 1, (rows,), None
        finally:
            db.close()

    def _run_write_round(self, batch, cap):
        used = 0
        reason = ''
        cancel = batch.cancel

        def progress():
            nonlocal used, reason
            if cancel is not None and cancel.is_set():
                reason = 'cancelled'
            elif used >= cap:
                reason = 'budget'
            else:
                used += 1
            return bool(reason)

        db = sqlite3.connect(self.path, timeout=2)
        try:
            results = []
            outcome = None
            try:
                db.execute('BEGIN IMMEDIATE')
                db.set_progress_handler(progress, 1)
                for op in batch.operations:
                    if isinstance(op, Record):
                        db.execute('INSERT INTO metrics VALUES (?,?,?)', (op.tick, op.source, op.value))
                        results.append(None)
                    else:
                        rows = db.execute('SELECT source, COUNT(*), SUM(value) FROM metrics WHERE tick>=? '
                                          'GROUP BY source ORDER BY source', (op.since,))
                        results.append(tuple(rows))
            except sqlite3.OperationalError as error:
                if reason == 'budget':
                    outcome = ('budget_exhausted', used, len(results), None, None)
                elif reason == 'cancelled':
                    outcome = ('cancelled', used, len(results), None, None)
                else:
                    outcome = ('sqlite_error', used, len(results), None, error)
            except sqlite3.Error as error:
                outcome = ('sqlite_error', used, len(results), None, error)
            finally:
                db.set_progress_handler(None, 0)
            if outcome is None and cancel is not None and cancel.is_set():
                outcome = ('cancelled', used, len(results), None, None)
            if outcome is None:
                try:
                    db.commit()
                except sqlite3.Error as error:
                    outcome = ('sqlite_error', used, len(results), None, error)
                else:
                    outcome = ('complete', used, len(results), tuple(results), None)
            if outcome[0] != 'complete':
                db.rollback()
            return outcome
        finally:
            db.close()
