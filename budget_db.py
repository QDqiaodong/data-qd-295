"""Run typed metric batches with a SQLite VM progress budget."""
import contextlib
import hashlib
import json
import os
import re
import sqlite3
import tempfile
import threading
import time
import urllib.parse
from collections import deque
from contextlib import closing, contextmanager
from dataclasses import dataclass


class BatchStopped(Exception):
    def __init__(self, reason, completed, callbacks):
        super().__init__(reason)
        self.reason = reason
        self.completed = completed
        self.callbacks = callbacks


class HistoryUnavailable(Exception):
    """A historical range is retired and cannot be served at raw precision.

    ``reason`` is one of ``sealed_write`` (a Record targets a covered bucket),
    ``inexact_totals`` (a Totals boundary falls inside a covered bucket) or
    ``raw_unavailable`` (an issue_usage request overlaps the covered prefix).
    """

    SEALED_WRITE = 'sealed_write'
    INEXACT_TOTALS = 'inexact_totals'
    RAW_UNAVAILABLE = 'raw_unavailable'

    def __init__(self, reason):
        super().__init__(reason)
        self.reason = reason


class _PublishIncomplete(Exception):
    """Internal signal: activation rolled back because more keys remain."""


@dataclass(frozen=True)
class Record:
    tick: int
    source: str
    value: int


@dataclass(frozen=True)
class Totals:
    since: int


@dataclass(frozen=True)
class RetentionStatus:
    """Persisted progress of one retention registration.

    covered_until is the right end of the covered bucket prefix, always on a
    bucket boundary and monotone from the registration start to stop. done is
    true once the whole interval is covered and every selected-source raw row
    in the archive range has been reclaimed.
    """
    covered_until: int
    done: bool


@dataclass(frozen=True)
class RetentionResult:
    """Outcome of one advance_retention() round."""
    touched: int
    removed: int
    covered_until: int
    done: bool


@dataclass(frozen=True)
class _RetentionView:
    start: int
    stop: int
    width: int
    bucket_count: int
    covered_until: int
    done: bool
    sources: tuple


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
_MAX_RETENTION_SOURCES = 8
_MIN_RETENTION_WIDTH = 2
_MAX_RETENTION_WIDTH = 65_536
_MAX_RETENTION_BUCKETS = 64
_MAX_RETENTION_LIMIT = 256
_MAX_ALERT_KEYS = 65_536
_MAX_ALERT_SOURCES = 128
_MAX_SHIFT_OFFSET = 256
_MIN_SHIFT_LIMIT = 8
_TENANT_NAME = re.compile(r'[A-Za-z0-9_-]{1,16}')

_CREATE_METRICS_SQL = ('CREATE TABLE IF NOT EXISTS metrics (tick INTEGER NOT NULL, source TEXT NOT NULL, '
                       'value INTEGER NOT NULL, PRIMARY KEY (tick, source))')
_MOVE_TABLE_SQL = ('CREATE TABLE IF NOT EXISTS metric_move (id INTEGER PRIMARY KEY CHECK (id = 1), '
                   'archived_to TEXT NOT NULL, start_tick INTEGER NOT NULL, stop_tick INTEGER NOT NULL)')

_CREATE_RETENTION_SQL = (
    'CREATE TABLE IF NOT EXISTS retention_meta (id INTEGER PRIMARY KEY CHECK (id = 1), '
    'start_tick INTEGER NOT NULL, stop_tick INTEGER NOT NULL, width INTEGER NOT NULL, '
    'bucket_count INTEGER NOT NULL, covered_until INTEGER NOT NULL, done INTEGER NOT NULL DEFAULT 0)',
    'CREATE TABLE IF NOT EXISTS retention_source (source TEXT NOT NULL, position INTEGER NOT NULL, '
    'PRIMARY KEY (source))',
    # Persistent per-bucket/per-source folds of already reclaimed keys: each
    # row is the exact count and sum of the processed subset of that bucket.
    'CREATE TABLE IF NOT EXISTS retention_bucket (bucket_index INTEGER NOT NULL, source TEXT NOT NULL, '
    'cnt INTEGER NOT NULL, total INTEGER NOT NULL, '
    'PRIMARY KEY (bucket_index, source))',
    # Per-bucket lifecycle: started flips once the first raw key of the
    # bucket has been reclaimed (the bucket may then enter the covered
    # prefix while sibling raw rows are cleaned in later rounds).
    'CREATE TABLE IF NOT EXISTS retention_bucket_state (bucket_index INTEGER PRIMARY KEY, '
    'started INTEGER NOT NULL DEFAULT 0, exact INTEGER NOT NULL DEFAULT 0)',
)

_CREATE_ALERT_SQL = (
    'CREATE TABLE IF NOT EXISTS alert_probe (id INTEGER PRIMARY KEY CHECK (id = 1), '
    'source TEXT NOT NULL, threshold INTEGER NOT NULL, max_gap INTEGER NOT NULL, min_span INTEGER NOT NULL)',
    'CREATE TABLE IF NOT EXISTS clock_shift (id INTEGER PRIMARY KEY CHECK (id = 1), '
    'start_tick INTEGER NOT NULL, stop_tick INTEGER NOT NULL, offset_tick INTEGER NOT NULL, '
    "state TEXT NOT NULL CHECK (state IN ('staged', 'active')), active_gen INTEGER NOT NULL DEFAULT 0, "
    'ready INTEGER NOT NULL DEFAULT 0)',
    'CREATE TABLE IF NOT EXISTS clock_cursor (tick INTEGER NOT NULL, source TEXT NOT NULL, '
    'PRIMARY KEY (tick, source))',
    'CREATE TABLE IF NOT EXISTS alert_state (event_tick INTEGER NOT NULL, gen INTEGER NOT NULL, '
    'is_high INTEGER NOT NULL, min_raw INTEGER NOT NULL, max_raw INTEGER NOT NULL, '
    'PRIMARY KEY (event_tick, gen))',
    'CREATE INDEX IF NOT EXISTS ix_alert_state_gen_high ON alert_state (gen, is_high, event_tick)',
    'CREATE TABLE IF NOT EXISTS alert_segment (first_tick INTEGER NOT NULL, gen INTEGER NOT NULL, '
    'last_tick INTEGER NOT NULL, PRIMARY KEY (first_tick, gen))',
    'CREATE INDEX IF NOT EXISTS ix_alert_segment_gen_last ON alert_segment (gen, last_tick)',
    'CREATE TABLE IF NOT EXISTS alert_ack (tick INTEGER NOT NULL, source TEXT NOT NULL, '
    'PRIMARY KEY (tick, source))',
    'CREATE TABLE IF NOT EXISTS alert_key (tick INTEGER NOT NULL, source TEXT NOT NULL, '
    'PRIMARY KEY (tick, source))',
    'CREATE TABLE IF NOT EXISTS alert_source (source TEXT PRIMARY KEY)',
    'CREATE TABLE IF NOT EXISTS alert_caps (id INTEGER PRIMARY KEY CHECK (id = 1), '
    'key_count INTEGER NOT NULL, source_count INTEGER NOT NULL)',
)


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


def _load_retention_view(db):
    """Return the persisted retention registration, or None when absent.

    A missing retention_meta table means retention was never registered.
    A budget interrupt or any other SQLite error is not swallowed here.
    """
    try:
        row = db.execute(
            'SELECT start_tick, stop_tick, width, bucket_count, covered_until, done '
            'FROM retention_meta WHERE id = 1').fetchone()
    except sqlite3.OperationalError as error:
        if 'no such table: retention_meta' in str(error):
            return None
        raise
    if row is None:
        return None
    sources = tuple(item[0] for item in db.execute(
        'SELECT source FROM retention_source ORDER BY position'))
    return _RetentionView(row[0], row[1], row[2], row[3], row[4], bool(row[5]), sources)


def _retention_bucket_index(view, tick):
    return (tick - view.start) // view.width


def _retention_covers_tick(view, tick):
    """True when tick belongs to a bucket already in the covered prefix."""
    return view.start <= tick < view.covered_until


def _retention_request_blocked(view, sources, start, stop):
    """True when an issue_usage request overlaps the covered prefix.

    The source sets must intersect and the half-open request interval
    [start, stop) must intersect [view.start, view.covered_until). The
    prefix is empty (covered_until == start) right after registration.
    """
    if not (set(sources) & set(view.sources)):
        return False
    return max(start, view.start) < min(stop, view.covered_until)


def _retention_totals_sql(archive_schema):
    """Exact merged summary: live raw rows from both files plus bucket folds."""
    return (
        'SELECT source, SUM(c), SUM(s) FROM ('
        'SELECT source, 1 AS c, value AS s FROM main.metrics WHERE tick >= ? '
        'UNION ALL '
        'SELECT source, 1, value FROM %s.metrics WHERE tick >= ? '
        'UNION ALL '
        'SELECT source, cnt, total FROM retention_bucket '
        'WHERE bucket_index < ? AND ? + bucket_index * ? >= ?'
        ') GROUP BY source ORDER BY source' % archive_schema)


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


def _strict_int(value):
    """True only for genuine ints (booleans are rejected)."""
    return type(value) is int


def _validate_half_open(start, stop):
    if not (_strict_int(start) and _strict_int(stop)):
        raise ValueError('bounds must be integers')
    if not (0 <= start < stop <= _INT64_MAX):
        raise ValueError('require 0 <= start < stop <= 2**63-1')


def _shift_event_tick(tick, shift):
    """Apply the pending/active shift rule to one raw tick."""
    start_tick, stop_tick, offset_tick = shift[0], shift[1], shift[2]
    if start_tick <= tick < stop_tick:
        return tick + offset_tick
    return tick


def _read_probe(db):
    """Return the probe row (source, threshold, max_gap, min_span), or None."""
    try:
        row = db.execute('SELECT source, threshold, max_gap, min_span FROM alert_probe WHERE id = 1').fetchone()
    except sqlite3.OperationalError:
        return None
    return None if row is None else tuple(row)


def _read_shift(db):
    """Return the clock_shift row, or None."""
    try:
        row = db.execute(
            'SELECT start_tick, stop_tick, offset_tick, state, active_gen, ready '
            'FROM clock_shift WHERE id = 1').fetchone()
    except sqlite3.OperationalError:
        return None
    return None if row is None else tuple(row)


def _probe_key_present(db, archive_schema, tick, source):
    """Check both files for one logical (tick, source) key."""
    if archive_schema is None:
        return db.execute('SELECT 1 FROM metrics WHERE tick = ? AND source = ?',
                          (tick, source)).fetchone() is not None
    return (db.execute('SELECT 1 FROM main.metrics WHERE tick = ? AND source = ?',
                       (tick, source)).fetchone()
            or db.execute('SELECT 1 FROM %s.metrics WHERE tick = ? AND source = ?' % archive_schema,
                          (tick, source)).fetchone()) is not None


@contextmanager
def _budgeted_transaction(db, budget):
    """Run one budget-guarded write transaction.

    Budget exhaustion raises BatchStopped('budget exhausted'); real SQLite
    errors keep their type. Either way the transaction is rolled back so no
    partial result of this call remains visible.
    """
    used = 0
    reason = ''

    def progress():
        nonlocal used, reason
        if used >= budget:
            reason = 'budget exhausted'
        else:
            used += 1
        return bool(reason)

    # Acquire the write lock before taking any read snapshot. Otherwise a
    # deferred transaction would freeze its snapshot at the first SELECT and
    # miss rows committed by another writer before this transaction's first
    # write, causing the same key to be prepared twice.
    db.execute('BEGIN IMMEDIATE')
    db.set_progress_handler(progress, 1)
    try:
        yield
    except sqlite3.OperationalError as error:
        db.set_progress_handler(None, 0)
        db.rollback()
        if reason:
            raise BatchStopped(reason, 0, used) from error
        raise
    except BaseException:
        # Includes _PublishIncomplete and any real SQLite error: never leave a
        # partial result of this call visible to another instance.
        db.set_progress_handler(None, 0)
        db.rollback()
        raise
    finally:
        db.set_progress_handler(None, 0)
    db.commit()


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

    # ------------------------------------------------------------------
    # Retention bucketing and round-wise raw reclamation
    # ------------------------------------------------------------------
    def begin_retention(self, sources, start, stop, width, *, budget):
        """Register bucketed retention of a sub-interval of the cold move.

        Saves only the range, bucket width and selected sources; no raw
        reading is summarized or reclaimed here. Returns None on success.
        Raises ValueError for bad arguments, a layout that cannot host
        retention, a duplicate registration or a selected probe source.
        """
        if not _strict_int(budget) or budget < 1:
            raise ValueError('budget must be a positive callback count')
        if not isinstance(sources, (list, tuple)) or not 1 <= len(sources) <= _MAX_RETENTION_SOURCES:
            raise ValueError('sources must be a list or tuple of 1 to 8 distinct sources')
        if len(set(sources)) != len(sources):
            raise ValueError('sources must be distinct')
        for source in sources:
            _validate_ledger_source(source)
        if not (_strict_int(start) and _strict_int(stop) and _strict_int(width)):
            raise ValueError('retention bounds and width must be integers (booleans rejected)')
        if not (0 <= start < stop <= _INT64_MAX):
            raise ValueError('require 0 <= start < stop <= 2**63-1')
        if not (_MIN_RETENTION_WIDTH <= width <= _MAX_RETENTION_WIDTH):
            raise ValueError('width must be an integer between 2 and 65536')
        span = stop - start
        if span % width != 0:
            raise ValueError('stop must lie on a bucket boundary measured from start')
        bucket_count = span // width
        if bucket_count > _MAX_RETENTION_BUCKETS:
            raise ValueError('the retention interval may hold at most 64 buckets')

        move = _read_move(self.path)
        if move is None:
            raise ValueError('a cold interval must be registered with begin_move before retention')
        archived_to, move_start, move_stop = move
        if not (move_start <= start and stop <= move_stop):
            raise ValueError('[start, stop) must be a sub-interval of the moved cold interval')

        with closing(sqlite3.connect(self.path, timeout=2)) as db:
            with _budgeted_transaction(db, budget):
                if _load_retention_view(db) is not None:
                    raise ValueError('retention is already registered for this database')
                # The move is complete exactly when no in-range key remains in
                # the original database (same criterion as advance_move.done).
                pending = db.execute(
                    'SELECT 1 FROM main.metrics WHERE tick >= ? AND tick < ? LIMIT 1',
                    (move_start, move_stop)).fetchone()
                if pending is not None:
                    raise ValueError('the cold interval has not finished moving')
                probe = _read_probe(db)
                if probe is not None and probe[0] in sources:
                    raise ValueError('an enabled clock-shift probe source cannot be retained')
                for statement in _CREATE_RETENTION_SQL:
                    db.execute(statement)
                db.execute(
                    'INSERT INTO retention_meta (id, start_tick, stop_tick, width, '
                    'bucket_count, covered_until, done) VALUES (1, ?, ?, ?, ?, ?, 0)',
                    (start, stop, width, bucket_count, start))
                db.executemany(
                    'INSERT INTO retention_source (source, position) VALUES (?, ?)',
                    ((source, position) for position, source in enumerate(sources)))
        return None

    def retention_status(self, *, budget):
        """Return a RetentionStatus(covered_until, done) for the registration."""
        if not _strict_int(budget) or budget < 1:
            raise ValueError('budget must be a positive callback count')
        with closing(sqlite3.connect(self.path, timeout=2)) as db:
            with _budgeted_transaction(db, budget):
                view = _load_retention_view(db)
                if view is None:
                    raise ValueError('no retention is registered for this database')
                status = RetentionStatus(covered_until=view.covered_until, done=view.done)
        return status

    def advance_retention(self, limit, *, budget):
        """Fold up to limit raw keys of the active bucket into persistent
        per-source bucket counts/sums, reclaim their raw rows and advance the
        covered bucket prefix. One transaction per round: any SQLite write
        error or budget exhaustion rolls the whole round back.
        """
        if type(limit) is not int or not 1 <= limit <= _MAX_RETENTION_LIMIT:
            raise ValueError('limit must be an integer between 1 and 256')
        if not _strict_int(budget) or budget < 1:
            raise ValueError('budget must be a positive callback count')
        move = _read_move(self.path)
        if move is None:
            raise ValueError('a cold interval must be registered before retention advances')
        archived_to = move[0]
        outcome = None
        with closing(sqlite3.connect(self.path, timeout=2)) as db:
            # ATTACH happens in autocommit: a missing archive fails here with
            # sqlite3.OperationalError before any write is possible and never
            # creates an empty archive.
            schema = _attach_archive(db, archived_to)
            with _budgeted_transaction(db, budget):
                view = _load_retention_view(db)
                if view is None:
                    raise ValueError('no retention is registered for this database')
                if view.done:
                    outcome = RetentionResult(0, 0, view.stop, True)
                else:
                    outcome = self._advance_retention_round(db, schema, view, limit)
        return outcome

    def _advance_retention_round(self, db, schema, view, limit):
        """Run one retention round inside the caller's budgeted transaction."""
        start, stop, width = view.start, view.stop, view.width
        sources = view.sources
        placeholders = ','.join('?' for _ in sources)

        # All retention target keys live in the archive: the cold move is
        # complete and every write inside the move interval is routed there.
        keys = db.execute(
            'SELECT tick, source, value FROM %s.metrics '
            'WHERE tick >= ? AND tick < ? AND source IN (%s) '
            'ORDER BY tick, source LIMIT ?' % (schema, placeholders),
            (start, stop, *sources, limit)).fetchall()
        touched = len(keys)
        removed = 0
        folds = {}
        touched_buckets = set()
        for tick, source, value in keys:
            bucket_index = _retention_bucket_index(view, tick)
            touched_buckets.add(bucket_index)
            aggregate = folds.get((bucket_index, source))
            if aggregate is None:
                aggregate = [0, 0]
                folds[(bucket_index, source)] = aggregate
            aggregate[0] += 1
            aggregate[1] += value
            cursor = db.execute(
                'DELETE FROM %s.metrics WHERE tick = ? AND source = ?' % schema,
                (tick, source))
            removed += cursor.rowcount if isinstance(cursor.rowcount, int) and cursor.rowcount > 0 else 1

        # Persist the folded subset as the bucket's durable count and sum.
        for (bucket_index, source), (count, total) in folds.items():
            db.execute(
                'INSERT INTO retention_bucket (bucket_index, source, cnt, total) '
                'VALUES (?, ?, ?, ?) ON CONFLICT(bucket_index, source) DO UPDATE SET '
                'cnt = retention_bucket.cnt + excluded.cnt, '
                'total = retention_bucket.total + excluded.total',
                (bucket_index, source, count, total))
        for bucket_index in touched_buckets:
            db.execute(
                'INSERT INTO retention_bucket_state (bucket_index, started, exact) VALUES (?, 1, 0) '
                'ON CONFLICT(bucket_index) DO UPDATE SET started = 1',
                (bucket_index,))

        # Advance the covered prefix across bucket boundaries. A bucket enters
        # the prefix once its first raw record has been reclaimed (its fold is
        # durable and the remaining rows still participate in boundary totals)
        # or when it has no selected-source raw rows at all (its exact result
        # is the persisted zero/aggregate state).
        covered_until = view.covered_until
        while covered_until < stop:
            bucket_index = (covered_until - start) // width
            bucket_right = covered_until + width
            state = db.execute(
                'SELECT started FROM retention_bucket_state WHERE bucket_index = ?',
                (bucket_index,)).fetchone()
            remaining = db.execute(
                'SELECT 1 FROM %s.metrics WHERE tick >= ? AND tick < ? AND source IN (%s) LIMIT 1'
                % (schema, placeholders),
                (covered_until, bucket_right, *sources)).fetchone()
            if state is not None and state[0]:
                covered_until = bucket_right
                continue
            if remaining is None:
                db.execute(
                    'INSERT INTO retention_bucket_state (bucket_index, started, exact) VALUES (?, 1, 1) '
                    'ON CONFLICT(bucket_index) DO UPDATE SET started = 1, exact = 1',
                    (bucket_index,))
                covered_until = bucket_right
                continue
            break

        remaining_any = db.execute(
            'SELECT 1 FROM %s.metrics WHERE tick >= ? AND tick < ? AND source IN (%s) LIMIT 1'
            % (schema, placeholders),
            (start, stop, *sources)).fetchone()
        done = remaining_any is None and covered_until == stop
        db.execute('UPDATE retention_meta SET covered_until = ?, done = ? WHERE id = 1',
                   (covered_until, 1 if done else 0))
        return RetentionResult(touched=touched, removed=removed,
                               covered_until=covered_until, done=done)

    # ------------------------------------------------------------------
    # Clock-shift monitoring: registration
    # ------------------------------------------------------------------
    def enable_alerts(self, source, *, threshold, max_gap, min_span):
        """Register the single probe source and its alarm rule.

        The library must already have a registered archive interval. The
        probe source must have no samples yet and no probe may be enabled
        twice; either case raises ValueError and changes nothing.
        """
        if not isinstance(source, str) or not source or len(source.encode('utf-8')) > _MAX_SOURCE_BYTES:
            raise ValueError('invalid probe source')
        if not (_strict_int(threshold) and _strict_int(max_gap) and _strict_int(min_span)):
            raise ValueError('probe parameters must be integers (booleans rejected)')
        if abs(threshold) > _MAX_VALUE:
            raise ValueError('threshold must share the value range of samples')
        if not (1 <= max_gap <= 65_536) or not (1 <= min_span <= 65_536):
            raise ValueError('max_gap and min_span must be between 1 and 65536')
        move = _read_move(self.path)
        if move is None:
            raise ValueError('an archive interval must be registered before alerts are enabled')
        with closing(sqlite3.connect(self.path, timeout=2)) as db, db:
            if _read_probe(db) is not None:
                raise ValueError('a probe is already enabled for this database')
            retention = _load_retention_view(db)
            if retention is not None and source in retention.sources:
                raise ValueError('the source is selected for retention and cannot enable a probe')
            schema = _attach_archive(db, move[0])
            if self._probe_source_exists(db, schema, source):
                raise ValueError('the probe source already has raw samples')
            for statement in _CREATE_ALERT_SQL:
                db.execute(statement)
            if db.execute('SELECT COUNT(*) FROM alert_caps').fetchone()[0] == 0:
                # Seed the cap bookkeeping with every logical key and source
                # already present across both files.
                if schema is None:
                    existing = db.execute('SELECT tick, source FROM metrics').fetchall()
                else:
                    existing = db.execute(
                        'SELECT tick, source FROM main.metrics UNION ALL '
                        'SELECT tick, source FROM %s.metrics' % schema).fetchall()
                # Keys already reclaimed by retention live only in the
                # persistent bucket folds; they still count toward the
                # 65536-key / 128-source business caps.
                retired_key_count = 0
                retired_sources = set()
                if retention is not None:
                    retired_key_count = db.execute(
                        'SELECT COALESCE(SUM(cnt), 0) FROM retention_bucket').fetchone()[0]
                    retired_sources = {row[0] for row in db.execute(
                        'SELECT DISTINCT source FROM retention_bucket')}
                total_keys = len(existing) + retired_key_count
                if total_keys > _MAX_ALERT_KEYS:
                    raise ValueError('library already holds more than 65536 metric keys')
                db.executemany('INSERT INTO alert_key (tick, source) VALUES (?, ?)', existing)
                sources = {row[1] for row in existing} | retired_sources
                if len(sources) >= _MAX_ALERT_SOURCES:
                    raise ValueError('library already holds the maximum number of sources')
                db.executemany('INSERT INTO alert_source (source) VALUES (?)',
                               ((name,) for name in sources))
                db.execute('INSERT INTO alert_caps (id, key_count, source_count) VALUES (1, ?, ?)',
                           (total_keys, len(sources)))
            db.execute('INSERT INTO alert_probe (id, source, threshold, max_gap, min_span) VALUES (1, ?, ?, ?, ?)',
                       (source, threshold, max_gap, min_span))

    @staticmethod
    def _probe_source_exists(db, schema, source):
        if schema is None:
            return db.execute('SELECT 1 FROM metrics WHERE source = ? LIMIT 1', (source,)).fetchone() is not None
        return (db.execute('SELECT 1 FROM main.metrics WHERE source = ? LIMIT 1', (source,)).fetchone()
                or db.execute('SELECT 1 FROM %s.metrics WHERE source = ? LIMIT 1' % schema,
                              (source,)).fetchone()) is not None

    # ------------------------------------------------------------------
    # Incremental high/low timeline and maximal high segments
    # ------------------------------------------------------------------
    @staticmethod
    def _apply_monitor_state(db, event_tick, raw_tick, value, threshold, gen):
        """Fold one probe sample into one generation's per-moment aggregates.

        Returns 1 when the moment transitioned low -> high, -1 for high -> low
        and 0 otherwise, so callers maintaining segments incrementally can react.
        """
        row = db.execute('SELECT is_high, min_raw, max_raw FROM alert_state '
                         'WHERE event_tick = ? AND gen = ?', (event_tick, gen)).fetchone()
        high = value >= threshold
        if row is None:
            db.execute('INSERT INTO alert_state (event_tick, gen, is_high, min_raw, max_raw) '
                       'VALUES (?, ?, ?, ?, ?)',
                       (event_tick, gen, 1 if high else 0, raw_tick, raw_tick))
            # A new low moment may fall inside an already-built high segment
            # (late or same-moment data); the segment splitter no-ops if not.
            return 1 if high else -1
        was_high, min_raw, max_raw = row
        min_raw = min(min_raw, raw_tick)
        max_raw = max(max_raw, raw_tick)
        db.execute('UPDATE alert_state SET min_raw = ?, max_raw = ? '
                   'WHERE event_tick = ? AND gen = ?',
                   (min_raw, max_raw, event_tick, gen))
        if high and not was_high:
            db.execute('UPDATE alert_state SET is_high = 1 WHERE event_tick = ? AND gen = ?',
                       (event_tick, gen))
            return 1
        if not high and was_high:
            db.execute('UPDATE alert_state SET is_high = 0 WHERE event_tick = ? AND gen = ?',
                       (event_tick, gen))
            return -1
        return 0

    @staticmethod
    def _apply_monitor_sample(db, event_tick, raw_tick, value, threshold, max_gap, gen):
        """Fold one sample into aggregates and update that generation's segments."""
        change = MetricStore._apply_monitor_state(db, event_tick, raw_tick, value, threshold, gen)
        if change == 1:
            MetricStore._seg_add_high(db, event_tick, max_gap, gen)
        elif change == -1:
            MetricStore._seg_break_at(db, event_tick, gen)

    @staticmethod
    def _seg_add_high(db, tick, max_gap, gen):
        # Find any existing segment already covering this event tick; this
        # happens when a high moment is folded out of order into a span that
        # later insertions have already bridged. Such a tick needs no change.
        covering = db.execute(
            'SELECT first_tick, last_tick FROM alert_segment '
            'WHERE gen = ? AND first_tick <= ? AND last_tick >= ?',
            (gen, tick, tick)).fetchone()
        if covering is not None:
            return
        # Two high moments connect when their distance on the event timeline
        # does not exceed max_gap and no low event moment sits between them
        # (the timeline fold guarantees the second condition here).
        left = db.execute('SELECT first_tick, last_tick FROM alert_segment '
                          'WHERE gen = ? AND last_tick < ? ORDER BY last_tick DESC LIMIT 1',
                          (gen, tick)).fetchone()
        right = db.execute('SELECT first_tick, last_tick FROM alert_segment '
                           'WHERE gen = ? AND first_tick > ? ORDER BY first_tick ASC LIMIT 1',
                           (gen, tick)).fetchone()
        touches_left = left is not None and tick - left[1] <= max_gap
        touches_right = right is not None and right[0] - tick <= max_gap
        if touches_left and touches_right:
            db.execute('UPDATE alert_segment SET last_tick = ? WHERE gen = ? AND first_tick = ?',
                       (right[1], gen, left[0]))
            db.execute('DELETE FROM alert_segment WHERE gen = ? AND first_tick = ?', (gen, right[0]))
        elif touches_left:
            db.execute('UPDATE alert_segment SET last_tick = ? WHERE gen = ? AND first_tick = ?',
                       (tick, gen, left[0]))
        elif touches_right:
            db.execute('DELETE FROM alert_segment WHERE gen = ? AND first_tick = ?', (gen, right[0]))
            db.execute('INSERT INTO alert_segment (first_tick, gen, last_tick) VALUES (?, ?, ?)',
                       (tick, gen, right[1]))
        else:
            db.execute('INSERT INTO alert_segment (first_tick, gen, last_tick) VALUES (?, ?, ?)',
                       (tick, gen, tick))

    @staticmethod
    def _rebuild_segments(db, max_gap, gen):
        """Recompute one generation's segments from its high event moments.

        This sweeps only the high moments (one alert_state row per distinct
        moment, never one per raw sample), so its cost is bounded by the number
        of high moments rather than the raw history.
        """
        db.execute('DELETE FROM alert_segment WHERE gen = ?', (gen,))
        high_ticks = [row[0] for row in db.execute(
            'SELECT event_tick FROM alert_state WHERE gen = ? AND is_high = 1 '
            'ORDER BY event_tick', (gen,)).fetchall()]
        batches = []
        first_tick = last_tick = None
        for event_tick in high_ticks:
            if first_tick is None:
                first_tick = last_tick = event_tick
            elif event_tick - last_tick <= max_gap:
                last_tick = event_tick
            else:
                batches.append((first_tick, gen, last_tick))
                first_tick = last_tick = event_tick
        if first_tick is not None:
            batches.append((first_tick, gen, last_tick))
        db.executemany('INSERT INTO alert_segment (first_tick, gen, last_tick) VALUES (?, ?, ?)',
                       batches)

    @staticmethod
    def _seg_break_at(db, tick, gen):
        """A low event moment at tick splits any high segment covering it.

        The moment may equal a segment's first or last high moment as well as
        an interior tick, so the segment is matched on the inclusive span.
        """
        row = db.execute('SELECT first_tick, last_tick FROM alert_segment '
                         'WHERE gen = ? AND first_tick <= ? AND last_tick >= ?',
                         (gen, tick, tick)).fetchone()
        if row is None:
            return
        first_tick, last_tick = row
        db.execute('DELETE FROM alert_segment WHERE gen = ? AND first_tick = ?', (gen, first_tick))
        if first_tick <= tick - 1:
            db.execute('INSERT INTO alert_segment (first_tick, gen, last_tick) VALUES (?, ?, ?)',
                       (first_tick, gen, tick - 1))
        if tick + 1 <= last_tick:
            db.execute('INSERT INTO alert_segment (first_tick, gen, last_tick) VALUES (?, ?, ?)',
                       (tick + 1, gen, last_tick))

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
            probe = _read_probe(db)
            shift = _read_shift(db)
            if probe is not None:
                probe_source, threshold, max_gap, min_span = probe
                # Probe samples keep the scheduler's stricter validation.
                for op in operations:
                    if isinstance(op, Record) and op.source == probe_source:
                        if (op.tick > _INT64_MAX or len(op.source.encode('utf-8')) > _MAX_SOURCE_BYTES
                                or abs(op.value) > _MAX_VALUE):
                            raise ValueError('invalid monitor sample')
                caps = db.execute('SELECT key_count, source_count FROM alert_caps WHERE id = 1').fetchone()
                key_count, source_count = caps
                known_keys = set()
                known_sources = set()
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
                # The retention view, the bucket folds and the raw rows read
                # below share this transaction's snapshot (and, for write
                # batches, the batch's own prior inserts).
                retention = _load_retention_view(db)
                for op in operations:
                    if isinstance(op, Record):
                        if (retention is not None and op.source in retention.sources
                                and _retention_covers_tick(retention, op.tick)):
                            # This precedes the duplicate-key check: a sealed
                            # bucket stays sealed even while raw rows remain.
                            raise HistoryUnavailable(HistoryUnavailable.SEALED_WRITE)
                        if move is not None:
                            self._insert_split(db, move, op, archive_schema)
                        else:
                            db.execute('INSERT INTO metrics VALUES (?,?,?)', (op.tick, op.source, op.value))
                        if probe is not None:
                            key_count, source_count = self._post_insert_bookkeeping(
                                db, op, probe, shift, key_count, source_count, known_keys, known_sources)
                        results.append(None)
                    else:
                        if retention is not None:
                            covered_count = (retention.covered_until - retention.start) // retention.width
                            for index in range(covered_count):
                                left = retention.start + index * retention.width
                                right = left + retention.width
                                if left < op.since < right:
                                    raise HistoryUnavailable(HistoryUnavailable.INEXACT_TOTALS)
                            rows = db.execute(
                                _retention_totals_sql(archive_schema),
                                (op.since, op.since, covered_count,
                                 retention.start, retention.width, op.since))
                        elif move is not None:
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
            if probe is not None and any(isinstance(op, Record) for op in operations):
                db.execute('UPDATE alert_caps SET key_count = ?, source_count = ? WHERE id = 1',
                           (key_count, source_count))
        return tuple(results)

    def _post_insert_bookkeeping(self, db, op, probe, shift, key_count, source_count,
                                 known_keys, known_sources):
        """Fold one inserted Record into cap, cursor and timeline bookkeeping."""
        probe_source, threshold, max_gap, min_span = probe
        key = (op.tick, op.source)
        if key not in known_keys:
            if db.execute('SELECT 1 FROM alert_key WHERE tick = ? AND source = ?', key).fetchone() is None:
                if key_count >= _MAX_ALERT_KEYS:
                    raise ValueError('library already holds the maximum number of metric keys')
                db.execute('INSERT INTO alert_key (tick, source) VALUES (?, ?)', key)
                key_count += 1
            known_keys.add(key)
        if op.source not in known_sources:
            if db.execute('SELECT 1 FROM alert_source WHERE source = ?', (op.source,)).fetchone() is None:
                if source_count >= _MAX_ALERT_SOURCES:
                    raise ValueError('library already holds the maximum number of sources')
                db.execute('INSERT INTO alert_source (source) VALUES (?)', (op.source,))
                source_count += 1
            known_sources.add(op.source)
        if op.source != probe_source:
            return key_count, source_count
        if shift is None:
            self._apply_monitor_sample(db, op.tick, op.tick, op.value, threshold, max_gap, 0)
            return key_count, source_count
        state, active_gen = shift[3], shift[4]
        if state == 'active':
            self._apply_monitor_sample(db, _shift_event_tick(op.tick, shift), op.tick,
                                       op.value, threshold, max_gap, active_gen)
            return key_count, source_count
        # A staged shift: every probe sample written after staging is prepared
        # immediately. The still-effective raw timeline (gen 0) keeps its
        # segments maintained incrementally; the shadow aggregates (gen 1) are
        # folded here but its segments are rebuilt once at readiness. The key is
        # cursored so an advance step never folds the same sample twice.
        self._apply_monitor_sample(db, op.tick, op.tick, op.value, threshold, max_gap, 0)
        self._apply_monitor_state(db, _shift_event_tick(op.tick, shift), op.tick, op.value, threshold, 1)
        db.execute('INSERT OR IGNORE INTO clock_cursor (tick, source) VALUES (?, ?)',
                   (op.tick, op.source))
        return key_count, source_count

    # ------------------------------------------------------------------
    # Read side: event samples, alarm windows, acknowledgements
    # ------------------------------------------------------------------
    def _open_for_monitor_read(self):
        """Open a connection with the archive attached; fail unless enabled."""
        probe = None
        with closing(sqlite3.connect(self.path, timeout=2)) as db:
            probe = _read_probe(db)
        if probe is None:
            raise ValueError('monitoring is not enabled for this database')
        move = _read_move(self.path)
        if move is None:
            raise ValueError('monitoring requires a registered archive interval')
        db = sqlite3.connect(self.path, timeout=2)
        schema = _attach_archive(db, move[0])
        return db, schema, probe, _read_shift(db)

    def event_samples(self, start, stop, *, budget):
        _validate_half_open(start, stop)
        if not _strict_int(budget) or budget < 1:
            raise ValueError('budget must be a positive callback count')
        db, schema, probe, shift = self._open_for_monitor_read()
        source = probe[0]
        used = 0
        reason = ''

        def progress():
            nonlocal used, reason
            if used >= budget:
                reason = 'budget exhausted'
            else:
                used += 1
            return bool(reason)

        try:
            db.set_progress_handler(progress, 1)
            try:
                if schema is None:
                    cursor = db.execute(
                        'SELECT tick, value FROM metrics WHERE source = ? ORDER BY tick', (source,))
                else:
                    cursor = db.execute(
                        'SELECT tick, value FROM main.metrics WHERE source = ? '
                        'UNION ALL SELECT tick, value FROM %s.metrics WHERE source = ? '
                        'ORDER BY tick' % schema, (source, source))
                rows = cursor.fetchall()
            except sqlite3.OperationalError as error:
                if reason:
                    raise BatchStopped(reason, 0, used) from error
                raise
            finally:
                db.set_progress_handler(None, 0)
        finally:
            db.close()
        samples = []
        for raw_tick, value in rows:
            event_tick = _shift_event_tick(raw_tick, shift) if shift is not None and shift[3] == 'active' \
                else raw_tick
            if start <= event_tick < stop:
                samples.append((event_tick, raw_tick, value))
        samples.sort(key=lambda item: (item[0], item[1]))
        return tuple(samples)

    def alarm_windows(self, start, stop, *, budget):
        _validate_half_open(start, stop)
        if not _strict_int(budget) or budget < 1:
            raise ValueError('budget must be a positive callback count')
        with closing(sqlite3.connect(self.path, timeout=2)) as db:
            probe = _read_probe(db)
            if probe is None:
                raise ValueError('monitoring is not enabled for this database')
            shift = _read_shift(db)
            if shift is not None and shift[3] == 'active':
                gen = shift[4]
                # Only raw ticks inside the calibrated interval move; others
                # keep their raw scale as event ticks.
                shifted = (
                    'SELECT CASE WHEN tick >= %d AND tick < %d THEN tick + %d ELSE tick END AS event_tick '
                    'FROM alert_ack' % (shift[0], shift[1], shift[2]))
            else:
                gen = 0
                shifted = 'SELECT tick AS event_tick FROM alert_ack'
            min_span = probe[3]
            used = 0
            reason = ''

            def progress():
                nonlocal used, reason
                if used >= budget:
                    reason = 'budget exhausted'
                else:
                    used += 1
                return bool(reason)

            db.execute('BEGIN')
            db.set_progress_handler(progress, 1)
            try:
                try:
                    segments = db.execute(
                        'SELECT first_tick, last_tick FROM alert_segment WHERE gen = ? '
                        'ORDER BY first_tick', (gen,)).fetchall()
                    acks = db.execute(
                        'SELECT s.event_tick, s.is_high FROM (%s) a '
                        'JOIN alert_state s ON s.event_tick = a.event_tick AND s.gen = ?'
                        % shifted, (gen,)).fetchall()
                except sqlite3.OperationalError as error:
                    if reason:
                        raise BatchStopped(reason, 0, used) from error
                    raise
                finally:
                    db.set_progress_handler(None, 0)
            finally:
                db.rollback()
        suppressed = {tick for tick, is_high in acks if is_high}
        windows = []
        for first_tick, last_tick in segments:
            if last_tick - first_tick < min_span:
                continue
            # A segment is suppressed only while it still contains a confirmed
            # high event moment; anchors that are currently low suppress nothing.
            if any(first_tick <= tick <= last_tick for tick in suppressed):
                continue
            if start <= last_tick and first_tick < stop:
                windows.append((first_tick, last_tick))
        return tuple(windows)

    def acknowledge(self, raw_tick, *, budget):
        if not _strict_int(raw_tick) or raw_tick < 0 or raw_tick > _INT64_MAX:
            raise ValueError('raw_tick must be a valid non-negative integer tick')
        if not _strict_int(budget) or budget < 1:
            raise ValueError('budget must be a positive callback count')
        with closing(sqlite3.connect(self.path, timeout=2)) as db:
            probe = _read_probe(db)
            if probe is None:
                raise ValueError('monitoring is not enabled for this database')
            shift = _read_shift(db)
            if shift is not None and shift[3] == 'active':
                gen = shift[4]
                event_tick = _shift_event_tick(raw_tick, shift)
            else:
                gen = 0
                event_tick = raw_tick
            source, threshold, gap, min_span = probe
            move = _read_move(self.path)
            schema = _attach_archive(db, move[0])
            already_confirmed = False
            with _budgeted_transaction(db, budget):
                if not _probe_key_present(db, schema, raw_tick, source):
                    raise ValueError('the raw key does not exist')
                if db.execute('SELECT 1 FROM alert_ack WHERE tick = ? AND source = ?',
                              (raw_tick, source)).fetchone() is not None:
                    # Idempotent replay: no side effects, still succeeds even
                    # when the anchor no longer qualifies for a new confirmation.
                    already_confirmed = True
                else:
                    state = db.execute(
                        'SELECT is_high FROM alert_state WHERE event_tick = ? AND gen = ?',
                        (event_tick, gen)).fetchone()
                    if state is None or not state[0]:
                        raise ValueError('the key is not at a current high event moment')
                    window = db.execute(
                        'SELECT first_tick, last_tick FROM alert_segment WHERE gen = ? '
                        'AND first_tick <= ? AND last_tick >= ?',
                        (gen, event_tick, event_tick)).fetchone()
                    if window is None or window[1] - window[0] < min_span:
                        raise ValueError('the key is not inside a currently alarmable segment')
                    db.execute('INSERT INTO alert_ack (tick, source) VALUES (?, ?)',
                               (raw_tick, source))
        return None

    # ------------------------------------------------------------------
    # Calibration lifecycle
    # ------------------------------------------------------------------
    def stage_clock_shift(self, start, stop, offset):
        _validate_half_open(start, stop)
        if not _strict_int(offset) or not -_MAX_SHIFT_OFFSET <= offset <= _MAX_SHIFT_OFFSET or offset == 0:
            raise ValueError('offset must be a non-zero integer between -256 and 256')
        if offset < 0 and start + offset < 0:
            raise ValueError('the shifted interval would leave the SQLite non-negative integer range')
        if offset > 0 and stop - 1 + offset > _INT64_MAX:
            raise ValueError('the shifted interval would leave the SQLite integer range')
        with closing(sqlite3.connect(self.path, timeout=2)) as db, db:
            if _read_probe(db) is None:
                raise ValueError('monitoring is not enabled for this database')
            existing = _read_shift(db)
            if existing is not None:
                raise ValueError('a clock shift is already registered for this database')
            db.execute(
                'INSERT INTO clock_shift (id, start_tick, stop_tick, offset_tick, state, active_gen, ready) '
                "VALUES (1, ?, ?, ?, 'staged', 0, 0)",
                (start, stop, offset))

    def advance_clock_shift(self, limit, *, budget):
        if not _strict_int(limit) or not _MIN_SHIFT_LIMIT <= limit <= _MAX_MOVE_LIMIT:
            raise ValueError('limit must be an integer between 8 and 256')
        if not _strict_int(budget) or budget < 1:
            raise ValueError('budget must be a positive callback count')
        with closing(sqlite3.connect(self.path, timeout=2)) as db:
            probe = _read_probe(db)
            if probe is None:
                raise ValueError('monitoring is not enabled for this database')
            shift = _read_shift(db)
            if shift is None:
                raise ValueError('no clock shift is registered for this database')
            start_tick, stop_tick, offset, state, active_gen, ready = shift
            if state == 'active':
                return True
            move = _read_move(self.path)
            schema = _attach_archive(db, move[0])
            source, threshold, max_gap, min_span = probe
            with _budgeted_transaction(db, budget):
                pending = self._collect_pending_probe_keys(db, schema, source, limit)
                capped = pending[1]
                keys = pending[0]
                for tick, value in keys:
                    # A run() batch that committed between this step's snapshot
                    # read and its write lock may have prepared this key already.
                    # Under the IMMEDIATE lock that commit is visible now, so
                    # skip the key instead of folding its sample twice.
                    if db.execute('SELECT 1 FROM clock_cursor WHERE tick = ? AND source = ?',
                                  (tick, source)).fetchone() is not None:
                        continue
                    self._apply_monitor_state(db, _shift_event_tick(tick, shift), tick, value, threshold, 1)
                    db.execute('INSERT OR IGNORE INTO clock_cursor (tick, source) VALUES (?, ?)',
                               (tick, source))
                if not capped:
                    # Every probe key is now folded into the shadow aggregates;
                    # build its maximal segments in one ordered sweep.
                    self._rebuild_segments(db, max_gap, 1)
                    db.execute('UPDATE clock_shift SET ready = 1 WHERE id = 1')
                    ready = True
                else:
                    ready = db.execute('SELECT ready FROM clock_shift WHERE id = 1').fetchone()[0]
        return bool(ready)

    @staticmethod
    def _collect_pending_probe_keys(db, schema, source, limit):
        """Take up to limit not-yet-cursored probe keys from both files.

        Returns (rows, capped) where capped is True when further unprocessed
        probe keys remain after this step.
        """
        if schema is None:
            rows = db.execute(
                'SELECT m.tick, m.value FROM metrics m '
                'WHERE m.source = ? AND NOT EXISTS ('
                'SELECT 1 FROM clock_cursor c WHERE c.tick = m.tick AND c.source = m.source) '
                'ORDER BY m.tick LIMIT ?', (source, limit + 1)).fetchall()
        else:
            rows = db.execute(
                'SELECT m.tick, m.value FROM ('
                'SELECT tick, source, value FROM main.metrics WHERE source = ? '
                'UNION ALL SELECT tick, source, value FROM %s.metrics WHERE source = ?'
                ') m WHERE NOT EXISTS ('
                'SELECT 1 FROM clock_cursor c WHERE c.tick = m.tick AND c.source = m.source) '
                'ORDER BY m.tick LIMIT ?' % schema, (source, source, limit + 1)).fetchall()
        capped = len(rows) > limit
        return rows[:limit], capped

    def activate_clock_shift(self, *, budget):
        if not _strict_int(budget) or budget < 1:
            raise ValueError('budget must be a positive callback count')
        with closing(sqlite3.connect(self.path, timeout=2)) as db:
            probe = _read_probe(db)
            if probe is None:
                raise ValueError('monitoring is not enabled for this database')
            shift = _read_shift(db)
            if shift is None:
                raise ValueError('no clock shift is registered for this database')
            start_tick, stop_tick, offset, state, active_gen, ready = shift
            if state == 'active':
                return True
            if not ready:
                return False
            move = _read_move(self.path)
            schema = _attach_archive(db, move[0])
            source, threshold, max_gap, min_span = probe
            try:
                with _budgeted_transaction(db, budget):
                    # Rows committed after readiness was reached are already
                    # folded into the shadow aggregates by run(); between a
                    # ready=True advance and the publish the contract bounds
                    # them to a single sample. Fold any stragglers, then rebuild
                    # the shadow segments once so the flip publishes a result
                    # consistent with the final event timeline.
                    keys, capped = self._collect_pending_probe_keys(db, schema, source, _MAX_MOVE_LIMIT)
                    if capped:
                        # The complete result cannot be published within this
                        # call; the rollback keeps the effective rule in place.
                        raise _PublishIncomplete()
                    for tick, value in keys:
                        self._apply_monitor_state(db, _shift_event_tick(tick, shift), tick, value, threshold, 1)
                        db.execute('INSERT OR IGNORE INTO clock_cursor (tick, source) VALUES (?, ?)',
                                   (tick, source))
                    self._rebuild_segments(db, max_gap, 1)
                    # Readers see the new event times and the matching alarm
                    # eligibility through this single committed flip.
                    db.execute("UPDATE clock_shift SET state = 'active', active_gen = 1 WHERE id = 1")
            except _PublishIncomplete:
                return False
        return True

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


# ---------------------------------------------------------------------------
# Offline usage statements and the finance ledger
# ---------------------------------------------------------------------------

_ID_NAME = re.compile(r'[A-Za-z0-9_-]{1,32}')
_MAX_STATEMENT_ROWS = 4_096
# Caller-guaranteed ledger capacities (kept here as the documented contract):
# 4096 distinct statement ids, 65536 raw keys, 128 sources, 65536 grant rows.
_MAX_TOTAL_GRANT = 10 ** 15
_STATEMENT_MAGIC = 1
_LEDGER_MAGIC = 1

_CREATE_STATEMENT_SQL = (
    'CREATE TABLE statement_meta (id INTEGER PRIMARY KEY CHECK (id = 1), '
    'magic INTEGER NOT NULL, origin TEXT NOT NULL, statement_id TEXT NOT NULL, '
    'start_tick INTEGER NOT NULL, stop_tick INTEGER NOT NULL)',
    'CREATE TABLE statement_source (source TEXT NOT NULL, position INTEGER NOT NULL, '
    'PRIMARY KEY (source))',
    'CREATE TABLE statement_metric (tick INTEGER NOT NULL, source TEXT NOT NULL, value INTEGER NOT NULL, '
    'PRIMARY KEY (tick, source)) WITHOUT ROWID',
    'CREATE TABLE statement_receipt (id INTEGER PRIMARY KEY CHECK (id = 1), '
    'origin TEXT NOT NULL, statement_id TEXT NOT NULL, body_hash TEXT NOT NULL, '
    'settled_at INTEGER NOT NULL, changes TEXT NOT NULL)',
)

_CREATE_LEDGER_SQL = (
    'CREATE TABLE ledger_meta (id INTEGER PRIMARY KEY CHECK (id = 1), '
    'magic INTEGER NOT NULL, origin TEXT NOT NULL, period_size INTEGER NOT NULL)',
    'CREATE TABLE ledger_reading (tick INTEGER NOT NULL, source TEXT NOT NULL, value INTEGER NOT NULL, '
    'PRIMARY KEY (tick, source)) WITHOUT ROWID',
    'CREATE INDEX ix_ledger_reading_source_tick ON ledger_reading (source, tick)',
    'CREATE TABLE ledger_grant (source TEXT NOT NULL, period INTEGER NOT NULL, granted INTEGER NOT NULL, '
    'PRIMARY KEY (source, period)) WITHOUT ROWID',
    'CREATE TABLE ledger_usage (source TEXT NOT NULL, period INTEGER NOT NULL, used INTEGER NOT NULL, '
    'PRIMARY KEY (source, period)) WITHOUT ROWID',
    'CREATE TABLE ledger_statement (origin TEXT NOT NULL, statement_id TEXT NOT NULL, '
    'body_hash TEXT NOT NULL, settled_at INTEGER NOT NULL, changes TEXT NOT NULL, '
    'PRIMARY KEY (origin, statement_id)) WITHOUT ROWID',
)


class UsageConflict(Exception):
    """A statement disagrees with the ledger or repeats an identity with a new body."""


class UsageLimit(Exception):
    def __init__(self, statement_id, shortfalls):
        super().__init__('statement %r exceeds its authorizations' % statement_id)
        self.statement_id = statement_id
        self.shortfalls = tuple(shortfalls)


def _validate_identity(name):
    if not isinstance(name, str) or _ID_NAME.fullmatch(name) is None:
        raise ValueError('origin and statement_id must be 1..32 ASCII letters, digits, underscore or hyphen')


def _validate_ledger_source(source):
    if not isinstance(source, str) or not source or len(source.encode('utf-8')) > _MAX_SOURCE_BYTES:
        raise ValueError('invalid source')


def _canonical_body(sources, start, stop, rows):
    """Hash the identity-independent statement body.

    The body is the selected source set, both range ends and every raw
    (tick, source, value) triple. Source order, the file's location and any
    receipt fields are deliberately excluded.
    """
    payload = [sorted(sources), start, stop, sorted((tick, source, value) for tick, source, value in rows)]
    return hashlib.sha256(
        json.dumps(payload, ensure_ascii=False, separators=(',', ':')).encode('utf-8')).hexdigest()


def _encode_changes(changes):
    return json.dumps([list(change) for change in changes], separators=(',', ':'))


def _decode_changes(text):
    return tuple(tuple(change) for change in json.loads(text))


class UsageStatement:
    """An issued usage statement file, independent of the originating metric library."""

    def __init__(self, path):
        self.path = os.path.abspath(os.fspath(path))
        if not os.path.isfile(self.path):
            raise ValueError('not a usage statement file')
        with closing(sqlite3.connect(self.path, timeout=2)) as db:
            row = db.execute(
                'SELECT magic, origin, statement_id, start_tick, stop_tick '
                'FROM statement_meta WHERE id = 1').fetchone()
        if row is None or row[0] != _STATEMENT_MAGIC:
            raise ValueError('not a usage statement file')
        self.origin = row[1]
        self.statement_id = row[2]
        self.start = row[3]
        self.stop = row[4]
        with closing(sqlite3.connect(self.path, timeout=2)) as db:
            self.sources = tuple(r[0] for r in db.execute(
                'SELECT source FROM statement_source ORDER BY position'))

    def _load_body(self, db):
        rows = tuple(db.execute(
            'SELECT tick, source, value FROM statement_metric ORDER BY tick, source'))
        return rows, _canonical_body(self.sources, self.start, self.stop, rows)

    def body_hash(self):
        with closing(sqlite3.connect(self.path, timeout=2)) as db:
            return self._load_body(db)[1]

    def rows(self):
        with closing(sqlite3.connect(self.path, timeout=2)) as db:
            return self._load_body(db)[0]

    def receipt(self):
        """Return the settled Receipt recorded on this file, or None when unsettled."""
        with closing(sqlite3.connect(self.path, timeout=2)) as db:
            row = db.execute(
                'SELECT origin, statement_id, body_hash, settled_at, changes '
                'FROM statement_receipt WHERE id = 1').fetchone()
        if row is None:
            return None
        return Receipt(row[0], row[1], row[2], row[3], _decode_changes(row[4]))


@dataclass(frozen=True)
class Receipt:
    origin: str
    statement_id: str
    body_hash: str
    settled_at: int
    changes: tuple


def _write_usage_statement(path, origin, statement_id, sources, start, stop, rows):
    """Create the statement file at path; the caller already proved it is absent."""
    with closing(sqlite3.connect(path, timeout=2)) as db, db:
        for statement_sql in _CREATE_STATEMENT_SQL:
            db.execute(statement_sql)
        db.execute('INSERT INTO statement_meta (id, magic, origin, statement_id, start_tick, stop_tick) '
                   'VALUES (1, ?, ?, ?, ?, ?)',
                   (_STATEMENT_MAGIC, origin, statement_id, start, stop))
        db.executemany('INSERT INTO statement_source (source, position) VALUES (?, ?)',
                       ((source, index) for index, source in enumerate(sources)))
        db.executemany('INSERT INTO statement_metric (tick, source, value) VALUES (?, ?, ?)', rows)


def _install_budget(progress_holder):
    def progress():
        if progress_holder[0] >= progress_holder[1]:
            progress_holder[2] = 'budget exhausted'
        else:
            progress_holder[0] += 1
        return bool(progress_holder[2])
    return progress


def _budget_operational(error, holder):
    if holder[2]:
        raise BatchStopped(holder[2], 0, holder[0]) from error
    raise error


def _ensure_file_receipt(path, receipt, holder):
    """Write a missing receipt from an independent connection; keep any matching one."""
    with closing(sqlite3.connect(path, timeout=2)) as db:
        db.execute('BEGIN IMMEDIATE')
        db.set_progress_handler(_install_budget(holder), 1)
        try:
            existing = db.execute(
                'SELECT origin, statement_id, body_hash, settled_at, changes '
                'FROM statement_receipt WHERE id = 1').fetchone()
            if existing is None:
                db.execute('INSERT INTO statement_receipt '
                           '(id, origin, statement_id, body_hash, settled_at, changes) '
                           'VALUES (1, ?, ?, ?, ?, ?)',
                           (receipt.origin, receipt.statement_id, receipt.body_hash,
                            receipt.settled_at, _encode_changes(receipt.changes)))
        except sqlite3.OperationalError as error:
            db.set_progress_handler(None, 0)
            db.rollback()
            _budget_operational(error, holder)
        except BaseException:
            db.set_progress_handler(None, 0)
            db.rollback()
            raise
        else:
            db.set_progress_handler(None, 0)
            db.commit()
    # A brand-new connection must already be able to read the receipt.
    with closing(sqlite3.connect(path, timeout=2)) as verify_db:
        verify_db.set_progress_handler(_install_budget(holder), 1)
        try:
            row = verify_db.execute(
                'SELECT origin, statement_id, body_hash, settled_at, changes '
                'FROM statement_receipt WHERE id = 1').fetchone()
        except sqlite3.OperationalError as error:
            verify_db.set_progress_handler(None, 0)
            _budget_operational(error, holder)
        finally:
            verify_db.set_progress_handler(None, 0)
    if row is None:
        raise UsageConflict('the receipt could not be read back from a new connection')
    stored = Receipt(row[0], row[1], row[2], row[3], _decode_changes(row[4]))
    if stored != receipt:
        raise UsageConflict('the statement file already carries a different receipt')


class UsageLedger:
    """An independent finance ledger that settles offline usage statements."""

    def __init__(self, path, origin, *, period_size):
        _validate_identity(origin)
        if type(period_size) is not int or not 1 <= period_size <= 65_536:
            raise ValueError('period_size must be an integer between 1 and 65536')
        self.path = os.path.abspath(os.fspath(path))
        parent = os.path.dirname(self.path)
        if not os.path.isdir(parent):
            raise ValueError('the ledger parent directory must exist')
        existed = os.path.exists(self.path)
        if existed and not os.path.isfile(self.path):
            raise ValueError('ledger path is not a file')
        with closing(sqlite3.connect(self.path, timeout=2)) as db, db:
            if existed and os.path.getsize(self.path) > 0:
                row = db.execute(
                    'SELECT magic, origin, period_size FROM ledger_meta WHERE id = 1').fetchone()
                if row is None or row[0] != _LEDGER_MAGIC:
                    raise ValueError('not a usage ledger file')
                if row[1] != origin or row[2] != period_size:
                    raise ValueError('origin and period_size must match the existing ledger')
            else:
                for ledger_sql in _CREATE_LEDGER_SQL:
                    db.execute(ledger_sql)
                db.execute('INSERT INTO ledger_meta (id, magic, origin, period_size) VALUES (1, ?, ?, ?)',
                           (_LEDGER_MAGIC, origin, period_size))
        self.origin = origin
        self.period_size = period_size

    def _max_period(self):
        return _INT64_MAX // self.period_size

    def grant(self, source, period, amount):
        """Add a positive amount to one (source, period) authorization."""
        _validate_ledger_source(source)
        if type(period) is not int or not 0 <= period <= self._max_period():
            raise ValueError('period must be producible from a legal tick in this ledger')
        if type(amount) is not int or amount < 1:
            raise ValueError('amount must be a positive integer')
        with closing(sqlite3.connect(self.path, timeout=2)) as db, db:
            row = db.execute('SELECT granted FROM ledger_grant WHERE source = ? AND period = ?',
                             (source, period)).fetchone()
            total = (row[0] if row is not None else 0) + amount
            if total > _MAX_TOTAL_GRANT:
                raise ValueError('cumulative authorization would exceed 10**15')
            if row is None:
                db.execute('INSERT INTO ledger_grant (source, period, granted) VALUES (?, ?, ?)',
                           (source, period, amount))
            else:
                db.execute('UPDATE ledger_grant SET granted = ? WHERE source = ? AND period = ?',
                           (total, source, period))
        return None

    def balance(self, source, period):
        """Return (granted, used); missing entries read as zero."""
        _validate_ledger_source(source)
        if type(period) is not int or not 0 <= period <= self._max_period():
            raise ValueError('period must be producible from a legal tick in this ledger')
        with closing(sqlite3.connect(self.path, timeout=2)) as db:
            granted = db.execute('SELECT granted FROM ledger_grant WHERE source = ? AND period = ?',
                                 (source, period)).fetchone()
            used = db.execute('SELECT used FROM ledger_usage WHERE source = ? AND period = ?',
                              (source, period)).fetchone()
        return (granted[0] if granted is not None else 0,
                used[0] if used is not None else 0)

    def settled(self):
        """Return the (origin, statement_id) identities already posted, sorted."""
        with closing(sqlite3.connect(self.path, timeout=2)) as db:
            return tuple(db.execute(
                'SELECT origin, statement_id FROM ledger_statement ORDER BY origin, statement_id'))

    def settle(self, statement, *, budget, after_charge=None):
        if type(budget) is not int or budget < 1:
            raise ValueError('budget must be a positive callback count')
        if not isinstance(statement, UsageStatement):
            raise ValueError('statement must be a UsageStatement')
        if statement.origin != self.origin:
            raise ValueError('the statement origin does not match this ledger')
        if after_charge is not None and not callable(after_charge):
            raise ValueError('after_charge must be callable')

        holder = [0, budget, '']  # used, budget, reason
        progress = _install_budget(holder)

        with closing(sqlite3.connect(statement.path, timeout=2)) as sdb:
            sdb.set_progress_handler(progress, 1)
            try:
                srows, body_hash = statement._load_body(sdb)
            except sqlite3.OperationalError as error:
                sdb.set_progress_handler(None, 0)
                _budget_operational(error, holder)
            finally:
                sdb.set_progress_handler(None, 0)

        prior = None
        receipt = None
        with closing(sqlite3.connect(self.path, timeout=2)) as db:
            # Lock acquisition, like the rest of the codebase, is outside the
            # callback budget; the snapshot is taken only once the write lock
            # is held, so no concurrent writer can change the settlement view.
            db.execute('BEGIN IMMEDIATE')
            db.set_progress_handler(progress, 1)
            try:
                prior = db.execute(
                    'SELECT body_hash, settled_at, changes FROM ledger_statement '
                    'WHERE origin = ? AND statement_id = ?',
                    (statement.origin, statement.statement_id)).fetchone()
                if prior is not None:
                    if prior[0] != body_hash:
                        raise UsageConflict(
                            'statement id %r was already settled with a different body'
                            % statement.statement_id)
                    receipt = Receipt(statement.origin, statement.statement_id, body_hash,
                                      prior[1], _decode_changes(prior[2]))
                else:
                    receipt = None
                    change_map = {}
                    new_keys = []
                    for tick, source, value in srows:
                        if type(tick) is not int or not 0 <= tick <= _INT64_MAX:
                            raise ValueError('statement contains an illegal tick')
                        _validate_ledger_source(source)
                        if type(value) is not int or not 0 <= value <= _MAX_VALUE:
                            raise ValueError('statement contains an illegal reading value')
                        existing = db.execute(
                            'SELECT value FROM ledger_reading WHERE tick = ? AND source = ?',
                            (tick, source)).fetchone()
                        if existing is not None:
                            if existing[0] != value:
                                raise UsageConflict(
                                    'conflicting value for (%r, %r): ledger has %r, statement has %r'
                                    % (tick, source, existing[0], value))
                            continue
                        new_keys.append((tick, source, value))

                    def edge_charge(prev_value, value):
                        return value - prev_value if value >= prev_value else value

                    # A source's earliest reading anywhere (ledger or this
                    # statement) is its single free baseline. Every later
                    # adjacency is charged, even when it crosses a period edge.
                    first_seen = set()
                    for source in {item[1] for item in new_keys}:
                        if db.execute(
                                'SELECT 1 FROM ledger_reading WHERE source = ? LIMIT 1',
                                (source,)).fetchone() is not None:
                            first_seen.add(source)

                    for tick, source, value in new_keys:
                        predecessor = db.execute(
                            'SELECT value FROM ledger_reading WHERE source = ? AND tick < ? '
                            'ORDER BY tick DESC LIMIT 1', (source, tick)).fetchone()
                        successor = db.execute(
                            'SELECT tick, value FROM ledger_reading WHERE source = ? AND tick > ? '
                            'ORDER BY tick ASC LIMIT 1', (source, tick)).fetchone()
                        period = tick // self.period_size

                        if predecessor is None:
                            if source not in first_seen:
                                # This is the source's global baseline: free.
                                first_seen.add(source)
                                if successor is not None:
                                    # It takes over the baseline role from the
                                    # reading that used to be the first one.
                                    key = (source, successor[0] // self.period_size)
                                    change_map[key] = change_map.get(key, 0) + edge_charge(
                                        value, successor[1])
                        else:
                            key = (source, period)
                            change_map[key] = change_map.get(key, 0) + edge_charge(predecessor[0], value)
                            if successor is not None:
                                key = (source, successor[0] // self.period_size)
                                # The old adjacency (predecessor -> successor)
                                # is replaced by (new -> successor).
                                change_map[key] = change_map.get(key, 0) + (
                                    edge_charge(value, successor[1])
                                    - edge_charge(predecessor[0], successor[1]))

                        db.execute('INSERT INTO ledger_reading (tick, source, value) VALUES (?, ?, ?)',
                                   (tick, source, value))

                    changes = tuple(sorted((source, period, delta)
                                           for (source, period), delta in change_map.items() if delta != 0))

                    # Apply the deltas before checking the final authorization
                    # position of every affected period.
                    for (source, period), delta in sorted(change_map.items()):
                        if delta == 0:
                            continue
                        db.execute(
                            'INSERT INTO ledger_usage (source, period, used) VALUES (?, ?, ?) '
                            'ON CONFLICT(source, period) DO UPDATE '
                            'SET used = ledger_usage.used + excluded.used',
                            (source, period, delta))

                    shortfalls = []
                    for source, period in sorted(change_map):
                        granted = db.execute(
                            'SELECT granted FROM ledger_grant WHERE source = ? AND period = ?',
                            (source, period)).fetchone()
                        used = db.execute(
                            'SELECT used FROM ledger_usage WHERE source = ? AND period = ?',
                            (source, period)).fetchone()
                        used_amount = used[0] if used is not None else 0
                        granted_amount = granted[0] if granted is not None else 0
                        if used_amount > granted_amount:
                            shortfalls.append((source, period, used_amount - granted_amount))
                    if shortfalls:
                        raise UsageLimit(statement.statement_id, shortfalls)

                    settled_at = time.monotonic_ns()
                    db.execute('INSERT INTO ledger_statement '
                               '(origin, statement_id, body_hash, settled_at, changes) '
                               'VALUES (?, ?, ?, ?, ?)',
                               (statement.origin, statement.statement_id, body_hash,
                                settled_at, _encode_changes(changes)))
                    receipt = Receipt(statement.origin, statement.statement_id, body_hash,
                                      settled_at, changes)
            except sqlite3.OperationalError as error:
                db.set_progress_handler(None, 0)
                db.rollback()
                _budget_operational(error, holder)
            except BaseException:
                db.set_progress_handler(None, 0)
                db.rollback()
                raise
            else:
                db.set_progress_handler(None, 0)
                db.commit()

        # Re-delivery inside the transaction path: the first posting is
        # authoritative; only make sure this file copy carries its receipt.
        if prior is not None:
            _ensure_file_receipt(statement.path, receipt, holder)
            return statement.statement_id, receipt.changes

        # The posting is now durable and readable from independent connections.
        if after_charge is not None:
            after_charge()

        # Backfill the receipt last: a crash here leaves the posting intact, so
        # a retry (or another copy of the file) redelivers the same receipt.
        _ensure_file_receipt(statement.path, receipt, holder)
        return statement.statement_id, changes


def _issue_usage(self, origin, statement_id, sources, start, stop, destination, *, budget):
    _validate_identity(origin)
    _validate_identity(statement_id)
    if not isinstance(sources, (list, tuple)) or not 1 <= len(sources) <= 8:
        raise ValueError('sources must be a list or tuple of 1 to 8 distinct sources')
    if len(set(sources)) != len(sources):
        raise ValueError('sources must be distinct')
    for source in sources:
        _validate_ledger_source(source)
    _validate_half_open(start, stop)
    if type(budget) is not int or budget < 1:
        raise ValueError('budget must be a positive callback count')
    if not isinstance(destination, (str, bytes, os.PathLike)):
        raise ValueError('destination must be a local file path')
    target = os.path.abspath(os.fspath(destination))
    parent = os.path.dirname(target)
    if not os.path.isdir(parent):
        raise ValueError('the destination parent directory must exist')
    if os.path.lexists(target):
        raise ValueError('the destination already exists')

    move = _read_move(self.path)
    placeholders = ','.join('?' for _ in sources)
    if move is None:
        query = ('SELECT tick, source, value FROM metrics '
                 'WHERE tick >= ? AND tick < ? AND source IN (%s) ORDER BY tick, source' % placeholders)
        params = (start, stop, *sources)
    else:
        archived_to = move[0]
        query = ('SELECT tick, source, value FROM main.metrics '
                 'WHERE tick >= ? AND tick < ? AND source IN (%s) '
                 'UNION ALL '
                 'SELECT tick, source, value FROM archive.metrics '
                 'WHERE tick >= ? AND tick < ? AND source IN (%s) '
                 'ORDER BY tick, source'
                 % (placeholders, placeholders))
        params = (start, stop, *sources, start, stop, *sources)

    holder = [0, budget, '']
    progress = _install_budget(holder)
    with closing(sqlite3.connect(self.path, timeout=2)) as db:
        if move is not None:
            # A missing archive fails here, in autocommit, before any write is
            # possible; the original SQLite error class is preserved.
            archive_schema = _attach_archive(db, archived_to)
            if archive_schema != 'archive':
                query = query.replace('archive.metrics', '%s.metrics' % archive_schema)
        db.execute('BEGIN')
        db.set_progress_handler(progress, 1)
        try:
            retention = _load_retention_view(db)
            if retention is not None and _retention_request_blocked(
                    retention, sources, start, stop):
                # The check precedes the raw read and the statement file
                # build, so no destination file can appear for a blocked
                # request.
                raise HistoryUnavailable(HistoryUnavailable.RAW_UNAVAILABLE)
            rows = tuple(db.execute(query, params))
        except sqlite3.OperationalError as error:
            db.set_progress_handler(None, 0)
            db.rollback()
            _budget_operational(error, holder)
        finally:
            db.set_progress_handler(None, 0)
        db.rollback()

    if len(rows) > _MAX_STATEMENT_ROWS:
        raise ValueError('a usage statement holds at most 4096 readings')
    for tick, source, value in rows:
        if type(value) is not int or not 0 <= value <= _MAX_VALUE:
            raise ValueError('issued readings must be between 0 and 1000000000')

    # Build the whole statement in a hidden sibling file, then publish it with
    # one atomic link: a failure or a process exit can never leave a half
    # statement at the destination, and any pre-existing file is untouched.
    descriptor, temp_path = tempfile.mkstemp(prefix='.usage-', suffix='.tmp', dir=parent)
    os.close(descriptor)
    try:
        os.unlink(temp_path)
        _write_usage_statement(temp_path, origin, statement_id, sources, start, stop, rows)
        os.link(temp_path, target)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(temp_path)
        raise
    else:
        os.unlink(temp_path)
    return None


MetricStore.issue_usage = _issue_usage
