"""Run typed metric batches with a SQLite VM progress budget."""
import sqlite3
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


class MetricStore:
    def __init__(self, path):
        self.path = path
        with closing(sqlite3.connect(path, timeout=2)) as db, db:
            db.execute('CREATE TABLE IF NOT EXISTS metrics (tick INTEGER NOT NULL, source TEXT NOT NULL, '
                       'value INTEGER NOT NULL, PRIMARY KEY (tick, source))')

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
        with closing(sqlite3.connect(self.path, timeout=2)) as db, db:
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
                        db.execute('INSERT INTO metrics VALUES (?,?,?)', (op.tick, op.source, op.value))
                        results.append(None)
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
