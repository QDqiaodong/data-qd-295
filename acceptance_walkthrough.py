"""Runnable acceptance walkthrough for offline usage statements and settlement.

Exercises, only through the public API:
  1. issuing across a cold/hot split, the BatchStopped read budget and the
     UsageLimit shortfall tuple;
  2. an independent process that settles and exits inside after_charge, then
     re-delivery of the original receipt through the original file and a copy;
  3. a 4096-row history where budget=1 exhausts real settlement callbacks and
     budget=4096 delivers the final receipt incrementally.

Run: python3 -I acceptance_walkthrough.py
"""
import shutil
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

sys.path.insert(0, str(Path(__file__).resolve().parent))

from budget_db import (BatchStopped, MetricStore, Record, UsageConflict,
                       UsageLedger, UsageLimit, UsageStatement)

ORIGIN = 'plant-A'
PERIOD = 100


def main():
    project = Path(__file__).resolve().parent
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        main_db, archive_db = root / 'metrics.db', root / 'archive.db'
        statements = root / 'statements'
        statements.mkdir()
        MetricStore(archive_db)
        store = MetricStore(main_db)

        # --- Fixture: an in-progress [98, 101) cold move ------------------
        store.run([
            Record(98, 'north', 100), Record(102, 'north', 8),
            Record(97, 'west', 90), Record(104, 'west', 8),
            Record(100, 'extra', 5), Record(105, 'north', 7),
        ], budget=100_000)
        store.begin_move(archive_db, 98, 101)
        store.advance_move(256)

        first = statements / 'first.db'
        store.issue_usage(ORIGIN, 'first', ['north', 'west'], 97, 105, first, budget=1_000_000)
        print('first statement rows:', UsageStatement(first).rows())

        store.run([
            Record(103, 'west', 12), Record(101, 'north', 4),
            Record(99, 'west', 11), Record(99, 'north', 3),
        ], budget=100_000)
        late = statements / 'late.db'
        try:
            store.issue_usage(ORIGIN, 'late', ['north', 'west'], 97, 105, late, budget=1)
        except BatchStopped as error:
            print('under-budget issue: %s after %d callbacks; file present: %s'
                  % (error.reason, error.callbacks, late.exists()))
        store.issue_usage(ORIGIN, 'late', ['north', 'west'], 97, 105, late, budget=1_000_000)
        late_copy = statements / 'late-copy.db'
        shutil.copy2(late, late_copy)

        # --- Finance works with both metric files physically removed -----
        hideaway = root / 'hidden'
        hideaway.mkdir()
        shutil.move(str(main_db), str(hideaway / main_db.name))
        shutil.move(str(archive_db), str(hideaway / archive_db.name))

        ledger_path = root / 'finance.db'
        ledger = UsageLedger(ledger_path, ORIGIN, period_size=PERIOD)
        for source, period, amount in (
                ('north', 0, 2), ('north', 1, 8), ('west', 0, 11), ('west', 1, 9)):
            ledger.grant(source, period, amount)

        sid, changes = ledger.settle(UsageStatement(first), budget=1_000_000)
        print('first settle:', sid, changes)

        try:
            ledger.settle(UsageStatement(late), budget=1_000_000)
        except UsageLimit as error:
            print('late UsageLimit statement_id=%r shortfalls=%s'
                  % (error.statement_id, error.shortfalls))
        print('balances after rejected late:',
              {key: ledger.balance(*key)
               for key in (('north', 0), ('north', 1), ('west', 0), ('west', 1))})
        print('late receipt while unsettled:', UsageStatement(late).receipt())

        # --- Independent process settles and dies in after_charge ---------
        ledger.grant('north', 0, 1)
        proc = subprocess.run(
            [sys.executable, '-I', str(project / 'settle_worker.py'),
             str(ledger_path), str(late), ORIGIN, str(PERIOD), '1000000'],
            cwd=str(project), capture_output=True, text=True)
        print('worker exit code:', proc.returncode)
        reopened = UsageLedger(ledger_path, ORIGIN, period_size=PERIOD)
        print('usage after process exit:',
              {key: reopened.balance(*key)[1]
               for key in (('north', 0), ('north', 1), ('west', 0), ('west', 1))})
        print('late local receipt still unwritten:', UsageStatement(late).receipt() is None)

        # --- follow overlaps; then both late copies replay the receipt ----
        shutil.move(str(hideaway / main_db.name), str(main_db))
        shutil.move(str(hideaway / archive_db.name), str(archive_db))
        store.run([Record(104, 'north', 9)], budget=10_000)
        follow = statements / 'follow.db'
        store.issue_usage(ORIGIN, 'follow', ['north'], 100, 105, follow, budget=1_000_000)
        print('follow settle:', reopened.settle(UsageStatement(follow), budget=1_000_000))

        before = {key: reopened.balance(*key)
                  for key in (('north', 0), ('north', 1), ('west', 0), ('west', 1))}
        sid, replayed = reopened.settle(UsageStatement(late), budget=1_000_000)
        receipt = UsageStatement(late).receipt()
        _, copy_changes = reopened.settle(UsageStatement(late_copy), budget=1_000_000)
        copy_receipt = UsageStatement(late_copy).receipt()
        after = {key: reopened.balance(*key)
                 for key in (('north', 0), ('north', 1), ('west', 0), ('west', 1))}
        print('late replayed changes:', replayed)
        print('copy returns identical receipt:', copy_receipt == receipt)
        print('balances unchanged by replay:', before == after, after)

        conflict = statements / 'late-conflict.db'
        store.issue_usage(ORIGIN, 'late', ['north', 'west'], 97, 104, conflict, budget=1_000_000)
        try:
            reopened.settle(UsageStatement(conflict), budget=1_000_000)
        except UsageConflict:
            print('same id / different body -> UsageConflict; receipt present:',
                  UsageStatement(conflict).receipt() is not None)

        # --- 4096-row history: budget=1 exhausts, budget=4096 completes ----
        big_root = root / 'big'
        big_root.mkdir()
        big_store = MetricStore(big_root / 'metrics.db')
        big_store.run([Record(98, 'meter', 100)]
                      + [Record(tick, 'meter', tick - 92) for tick in range(100, 4195)],
                      budget=50_000_000)
        history = big_root / 'history.db'
        big_store.issue_usage(ORIGIN, 'history', ['meter'], 0, 5000, history, budget=50_000_000)
        big_store.run([Record(99, 'meter', 3)], budget=10_000)
        backfill = big_root / 'backfill.db'
        big_store.issue_usage(ORIGIN, 'backfill', ['meter'], 99, 100, backfill, budget=1_000_000)

        big_ledger = UsageLedger(big_root / 'finance.db', ORIGIN, period_size=PERIOD)
        for period in range(42):
            big_ledger.grant('meter', period, 5000)
        big_ledger.settle(UsageStatement(history), budget=50_000_000)
        print('large history usage p0/p1 before backfill:',
              big_ledger.balance('meter', 0)[1], big_ledger.balance('meter', 1)[1])
        try:
            big_ledger.settle(UsageStatement(backfill), budget=1)
        except BatchStopped as error:
            print('budget=1 settle: %s after %d callback(s); readings unchanged: %s'
                  % (error.reason, error.callbacks,
                     _reading_count(big_ledger.path) == 4096))
        # Measure the real incremental cost on throwaway copies.
        spent = next(candidate for candidate in range(1, 4096)
                     if _probe_settle(big_root, backfill, ORIGIN, PERIOD, candidate))
        print('actual callbacks the incremental backfill needs:', spent)
        sid, changes = big_ledger.settle(UsageStatement(backfill), budget=4096)
        print('backfill receipt:', sid, changes)
        print('large ledger usage p0/p1 after backfill:',
              big_ledger.balance('meter', 0)[1], big_ledger.balance('meter', 1)[1])
        print('reading rows preserved:', _reading_count(big_ledger.path))


def _reading_count(path):
    import sqlite3
    with sqlite3.connect(path) as db:
        return db.execute('SELECT COUNT(*) FROM ledger_reading').fetchone()[0]


def _probe_settle(big_root, backfill, origin, period, budget):
    probe_ledger = big_root / 'probe.db'
    probe_statement = big_root / 'probe-statement.db'
    shutil.copy2(big_root / 'finance.db', probe_ledger)
    shutil.copy2(backfill, probe_statement)
    try:
        UsageLedger(probe_ledger, origin, period_size=period).settle(
            UsageStatement(probe_statement), budget=budget)
    except BatchStopped:
        return False
    return True


if __name__ == '__main__':
    main()
