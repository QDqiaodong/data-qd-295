import os
import shutil
import sqlite3
import subprocess
import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from budget_db import (BatchStopped, Receipt, UsageConflict, UsageLedger,
                       UsageLimit, UsageStatement, MetricStore, Record)

PROJECT = Path(__file__).resolve().parent
ORIGIN = 'plant-A'
PERIOD = 100


def issue(store, statement_id, sources, start, stop, destination, budget=1_000_000):
    return store.issue_usage(ORIGIN, statement_id, sources, start, stop,
                             destination, budget=budget)


class Fixture(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.main = root / 'metrics.db'
        self.archive = root / 'archive.db'
        self.dir = root / 'statements'
        self.dir.mkdir()
        self.ledger_path = root / 'finance.db'
        MetricStore(self.archive)
        self.store = MetricStore(self.main)

    def build_split_library(self):
        # Target readings on both sides of the cold/hot split, a same-window
        # unselected source, and a sample on the excluded upper bound 105.
        self.store.run([
            Record(98, 'north', 100),
            Record(102, 'north', 8),
            Record(97, 'west', 90),
            Record(104, 'west', 8),
            Record(100, 'extra', 5),
            Record(105, 'north', 7),
        ], budget=100_000)
        self.store.begin_move(self.archive, 98, 101)
        self.store.advance_move(256)  # finishes the move, leaving it registered

    def ledger(self):
        return UsageLedger(self.ledger_path, ORIGIN, period_size=PERIOD)


class IssuingTests(Fixture):
    def test_statement_spans_cold_and_hot_and_keeps_one_committed_view(self):
        self.build_split_library()
        first = self.dir / 'first.db'
        issue(self.store, 'first', ['north', 'west'], 97, 105, first)
        statement = UsageStatement(first)
        self.assertEqual((statement.origin, statement.statement_id, statement.start, statement.stop),
                         (ORIGIN, 'first', 97, 105))
        self.assertEqual(statement.sources, ('north', 'west'))
        self.assertEqual(statement.rows(), (
            (97, 'west', 90), (98, 'north', 100), (102, 'north', 8), (104, 'west', 8)))
        self.assertIsNone(statement.receipt())
        # Out-of-range and unselected readings never enter the statement.
        with sqlite3.connect(first) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM statement_metric WHERE source='extra'").fetchone()[0], 0)
            self.assertEqual(db.execute('SELECT COUNT(*) FROM statement_metric WHERE tick >= 105').fetchone()[0], 0)

    def test_reissue_same_identity_and_body_makes_identical_files(self):
        self.build_split_library()
        one = self.dir / 'one.db'
        two = self.dir / 'two.db'
        issue(self.store, 'first', ['west', 'north'], 97, 105, one)
        issue(self.store, 'first', ['north', 'west'], 97, 105, two)
        # Source order is not part of the body: the hashes must match.
        self.assertEqual(UsageStatement(one).body_hash(), UsageStatement(two).body_hash())

    def test_tiny_read_budget_stops_before_any_file_appears(self):
        self.build_split_library()
        target = self.dir / 'late.db'
        self.store.run([
            Record(103, 'west', 12), Record(101, 'north', 4),
            Record(99, 'west', 11), Record(99, 'north', 3),
        ], budget=100_000)
        with self.assertRaises(BatchStopped) as caught:
            issue(self.store, 'late', ['north', 'west'], 97, 105, target, budget=1)
        self.assertEqual(caught.exception.reason, 'budget exhausted')
        self.assertFalse(target.exists())
        self.assertEqual([p.name for p in self.dir.iterdir()], [])

    def test_destination_and_argument_validation(self):
        self.build_split_library()
        target = self.dir / 'first.db'
        issue(self.store, 'first', ['north'], 97, 105, target)
        with self.assertRaises(ValueError):
            issue(self.store, 'first', ['north'], 97, 105, target)
        with self.assertRaises(ValueError):
            issue(self.store, 'first', ['north'], 97, 105, self.dir / 'missing' / 'x.db')
        for bad_id in ('', 'x' * 33, 'bad id', 'slásh'):
            with self.assertRaises(ValueError, msg=bad_id):
                issue(self.store, bad_id, ['north'], 97, 105, self.dir / ('%s.db' % bad_id or 'x'))
        with self.assertRaises(ValueError):
            issue(self.store, 'dup', ['north', 'north'], 97, 105, self.dir / 'dup.db')
        with self.assertRaises(ValueError):
            issue(self.store, 'nine', ['s%d' % i for i in range(9)], 97, 105, self.dir / 'nine.db')
        with self.assertRaises(ValueError):
            issue(self.store, 'bounds', ['north'], 105, 97, self.dir / 'bounds.db')
        with self.assertRaises(ValueError):
            issue(self.store, 'bool', ['north'], True, 105, self.dir / 'bool.db')
        with self.assertRaises(ValueError):
            issue(self.store, 'budget', ['north'], 97, 105, self.dir / 'b.db', budget=True)
        # No half statements and no extra files were left behind.
        self.assertEqual(sorted(p.name for p in self.dir.iterdir()), ['first.db'])

    def test_over_capacity_and_illegal_reading_raise_valueerror(self):
        readings = [Record(100 + i, 'north', i) for i in range(4097)]
        self.store.run(readings, budget=10_000_000)
        target = self.dir / 'too-many.db'
        with self.assertRaises(ValueError):
            issue(self.store, 'big', ['north'], 100, 5000, target)
        self.assertFalse(target.exists())
        # An out-of-contract value in the selected range is rejected too.
        rogue_path = self.dir / 'rogue.db'
        with sqlite3.connect(rogue_path) as db:
            db.execute('CREATE TABLE metrics (tick INTEGER NOT NULL, source TEXT NOT NULL, '
                       'value INTEGER NOT NULL, PRIMARY KEY (tick, source))')
            db.execute('INSERT INTO metrics VALUES (?, ?, ?)', (1, 'north', 1_000_000_001))
        rogue = MetricStore(rogue_path)
        target = self.dir / 'rogue-statement.db'
        with self.assertRaises(ValueError):
            rogue.issue_usage(ORIGIN, 'rogue', ['north'], 0, 10, target, budget=10_000)
        self.assertFalse(target.exists())


class SettlementAcceptanceTests(Fixture):
    def issue_first_and_late(self):
        self.build_split_library()
        first = self.dir / 'first.db'
        issue(self.store, 'first', ['north', 'west'], 97, 105, first)
        self.store.run([
            Record(103, 'west', 12), Record(101, 'north', 4),
            Record(99, 'west', 11), Record(99, 'north', 3),
        ], budget=100_000)
        with self.assertRaises(BatchStopped):
            issue(self.store, 'late', ['north', 'west'], 97, 105,
                  self.dir / 'late.db', budget=1)
        self.assertFalse((self.dir / 'late.db').exists())
        late = self.dir / 'late.db'
        issue(self.store, 'late', ['north', 'west'], 97, 105, late)
        return first, late

    def test_full_offline_flow_shortfall_replay_follow_and_conflict(self):
        first, late = self.issue_first_and_late()

        # The finance side never needs the metric files again.
        hidden = Path(self.tmp.name) / 'hidden'
        hidden.mkdir()
        shutil.move(str(self.main), str(hidden / self.main.name))
        shutil.move(str(self.archive), str(hidden / self.archive.name))

        ledger = self.ledger()
        ledger.grant('north', 0, 2)
        ledger.grant('north', 1, 8)
        ledger.grant('west', 0, 11)
        ledger.grant('west', 1, 9)

        sid, changes = ledger.settle(UsageStatement(first), budget=1_000_000)
        self.assertEqual(sid, 'first')
        self.assertEqual(changes, (('north', 1, 8), ('west', 1, 8)))
        self.assertEqual(ledger.balance('north', 0), (2, 0))
        self.assertEqual(ledger.balance('north', 1), (8, 8))
        self.assertEqual(ledger.balance('west', 0), (11, 0))
        self.assertEqual(ledger.balance('west', 1), (9, 8))
        first_receipt = UsageStatement(first).receipt()
        self.assertIsInstance(first_receipt, Receipt)
        self.assertEqual(first_receipt.changes, (('north', 1, 8), ('west', 1, 8)))

        # late must report only the north period-0 shortfall of 1.
        late_copy_before_settle = self.dir / 'late-copy.db'
        shutil.copy2(late, late_copy_before_settle)
        with self.assertRaises(UsageLimit) as caught:
            ledger.settle(UsageStatement(late), budget=1_000_000)
        self.assertEqual(caught.exception.statement_id, 'late')
        self.assertEqual(caught.exception.shortfalls, (('north', 0, 1),))
        # Balances and both files' receipts are untouched.
        self.assertEqual(ledger.balance('north', 0), (2, 0))
        self.assertEqual(ledger.balance('north', 1), (8, 8))
        self.assertEqual(ledger.balance('west', 0), (11, 0))
        self.assertEqual(ledger.balance('west', 1), (9, 8))
        self.assertIsNone(UsageStatement(late).receipt())
        self.assertIsNone(UsageStatement(late_copy_before_settle).receipt())
        self.assertEqual(ledger.settled(), ((ORIGIN, 'first'),))

        # Top up only the shortfall, then let an independent process settle and
        # die inside after_charge.
        ledger.grant('north', 0, 1)
        worker = PROJECT / 'settle_worker.py'
        proc = subprocess.run(
            [sys.executable, '-I', str(worker), str(self.ledger_path), str(late),
             ORIGIN, str(PERIOD), '1000000'],
            cwd=str(PROJECT), capture_output=True, text=True)
        self.assertEqual(proc.returncode, 17, proc.stderr)
        self.assertEqual(proc.stdout, '')
        # The posting survived the process exit, even though the local copy's
        # receipt backfill never ran.
        reopened = self.ledger()
        self.assertEqual(reopened.balance('north', 0), (3, 3))
        self.assertEqual(reopened.balance('north', 1), (8, 5))
        self.assertEqual(reopened.balance('west', 0), (11, 11))
        self.assertEqual(reopened.balance('west', 1), (9, 9))
        self.assertIsNone(UsageStatement(late).receipt())
        self.assertEqual(reopened.settled(), ((ORIGIN, 'first'), (ORIGIN, 'late')))

        # Another statement overlaps the range and carries an already-posted
        # reading plus one new one; it settles independently.
        shutil.move(str(hidden / self.main.name), str(self.main))
        shutil.move(str(hidden / self.archive.name), str(self.archive))
        self.store.run([Record(104, 'north', 9)], budget=10_000)
        follow = self.dir / 'follow.db'
        issue(self.store, 'follow', ['north'], 100, 105, follow)
        # follow's body contains the already-posted readings and the new 104.
        self.assertEqual(UsageStatement(follow).rows(),
                         ((101, 'north', 4), (102, 'north', 8), (104, 'north', 9)))
        sid, follow_changes = reopened.settle(UsageStatement(follow), budget=1_000_000)
        self.assertEqual(sid, 'follow')
        self.assertEqual(follow_changes, (('north', 1, 1),))
        self.assertEqual(reopened.balance('north', 1), (8, 6))

        balances_before_replay = {
            key: reopened.balance(*key)
            for key in (('north', 0), ('north', 1), ('west', 0), ('west', 1))}

        # Re-delivery of the original late file, then of the copy saved before
        # the first settle: both return the original receipt without changing
        # any balance.
        expected_late_changes = (('north', 0, 3), ('north', 1, -3), ('west', 0, 11), ('west', 1, 1))
        sid, replay_changes = reopened.settle(UsageStatement(late), budget=1_000_000)
        self.assertEqual((sid, replay_changes), ('late', expected_late_changes))
        late_receipt = UsageStatement(late).receipt()
        self.assertIsInstance(late_receipt, Receipt)
        self.assertEqual(late_receipt.changes, expected_late_changes)
        sid, copy_changes = reopened.settle(UsageStatement(late_copy_before_settle), budget=1_000_000)
        self.assertEqual((sid, copy_changes), ('late', expected_late_changes))
        copy_receipt = UsageStatement(late_copy_before_settle).receipt()
        self.assertEqual(copy_receipt, late_receipt)
        for key, balance in balances_before_replay.items():
            self.assertEqual(reopened.balance(*key), balance, key)

        # Same identity, different body (the range changed) is a conflict and
        # leaves the new file without a receipt.
        conflict = self.dir / 'late-conflict.db'
        issue(self.store, 'late', ['north', 'west'], 97, 104, conflict)
        with self.assertRaises(UsageConflict):
            reopened.settle(UsageStatement(conflict), budget=1_000_000)
        self.assertIsNone(UsageStatement(conflict).receipt())
        self.assertEqual(reopened.settled(),
                         ((ORIGIN, 'first'), (ORIGIN, 'follow'), (ORIGIN, 'late')))

    def test_origin_mismatch_and_bools_are_rejected(self):
        first, _ = self.issue_first_and_late()
        other = UsageLedger(self.dir / 'other.db', 'plant-B', period_size=PERIOD)
        with self.assertRaises(ValueError):
            other.settle(UsageStatement(first), budget=1000)
        ledger = self.ledger()
        for bad in (1.0, '1000', None):
            with self.assertRaises((ValueError, TypeError), msg=bad):
                ledger.settle(UsageStatement(first), budget=bad)
        with self.assertRaises(ValueError):
            ledger.settle(UsageStatement(first), budget=True)
        with self.assertRaises(ValueError):
            ledger.settle(UsageStatement(first), budget=0)
        for bad_period in (True, -1, 2**63):
            with self.assertRaises(ValueError):
                ledger.grant('north', bad_period, 1)
        with self.assertRaises(ValueError):
            ledger.grant('north', 0, True)
        # A new ledger with different settings opens fine; reopening it with
        # mismatched settings does not.
        UsageLedger(self.dir / 'mismatch.db', ORIGIN, period_size=50)
        with self.assertRaises(ValueError):
            UsageLedger(self.dir / 'mismatch.db', ORIGIN, period_size=PERIOD)
        with self.assertRaises(ValueError):
            UsageLedger(self.dir / 'mismatch.db', 'plant-B', period_size=50)


class LargeLedgerBudgetTests(Fixture):
    def test_small_backfill_into_a_4096_row_history_is_incremental(self):
        # Seed 4096 meter readings: (98, 100) and ticks 100..4194 with values
        # 8..4102 (a strictly increasing cumulative meter).
        records = [Record(98, 'meter', 100)]
        records.extend(Record(tick, 'meter', tick - 92) for tick in range(100, 4195))
        self.assertEqual(len(records), 4096)
        self.store.run(records, budget=50_000_000)
        big = self.dir / 'history.db'
        issue(self.store, 'history', ['meter'], 0, 5000, big)
        backfill = self.dir / 'backfill.db'
        self.store.run([Record(99, 'meter', 3)], budget=10_000)
        # The backfill statement carries only the new reading; the settled
        # history stays in the ledger rather than the statement.
        issue(self.store, 'backfill', ['meter'], 99, 100, backfill)

        ledger = self.ledger()
        for period in range(42):
            ledger.grant('meter', period, 5_000)
        sid, first_changes = ledger.settle(UsageStatement(big), budget=50_000_000)
        self.assertEqual(sid, 'history')
        # Period 0 holds only the baseline (0 used); period 1 carries the
        # ticks 100..199 edge from value 8 to value 115, i.e. 107, and every
        # later full period keeps the same 100-per-tick pattern.
        self.assertEqual(ledger.balance('meter', 0), (5000, 0))
        self.assertEqual(ledger.balance('meter', 1), (5000, 107))
        self.assertEqual(ledger.balance('meter', 2), (5000, 100))
        self.assertEqual(first_changes[0], ('meter', 1, 107))
        self.assertEqual(first_changes[1], ('meter', 2, 100))
        readings_before = ledger.settled()
        with sqlite3.connect(self.ledger_path) as db:
            count_before = db.execute('SELECT COUNT(*) FROM ledger_reading').fetchone()[0]
        self.assertEqual(count_before, 4096)

        # budget=1 must stop inside the very first settlement statement and
        # leave readings, usage and the settled set completely untouched.
        with self.assertRaises(BatchStopped) as caught:
            ledger.settle(UsageStatement(backfill), budget=1)
        self.assertEqual(caught.exception.reason, 'budget exhausted')
        with sqlite3.connect(self.ledger_path) as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM ledger_reading').fetchone()[0], 4096)
            self.assertEqual(db.execute('SELECT used FROM ledger_usage WHERE period=0').fetchone(), None)
            self.assertEqual(db.execute('SELECT used FROM ledger_usage WHERE period=1').fetchone()[0], 107)
        self.assertEqual(ledger.settled(), readings_before)
        self.assertIsNone(UsageStatement(backfill).receipt())

        # Find the true callback cost of the incremental settle and prove it is
        # tiny against a 4096-row history, then complete with budget=4096.
        spent = None
        for candidate in range(1, 4096):
            probe_ledger = self.dir / 'probe.db'
            shutil.copy2(self.ledger_path, probe_ledger)
            probe_statement = self.dir / 'probe-statement.db'
            shutil.copy2(backfill, probe_statement)
            probe = UsageLedger(probe_ledger, ORIGIN, period_size=PERIOD)
            try:
                probe.settle(UsageStatement(probe_statement), budget=candidate)
            except BatchStopped:
                continue
            spent = candidate
            break
        self.assertIsNotNone(spent)
        self.assertLess(spent, 1000, 'a one-row backfill must not scan the whole history')
        print('\nactual callbacks consumed by the incremental backfill: %d' % spent)

        sid, changes = ledger.settle(UsageStatement(backfill), budget=4096)
        self.assertEqual((sid, changes), ('backfill', (('meter', 0, 3), ('meter', 1, -3))))
        self.assertEqual(ledger.balance('meter', 0), (5000, 3))
        self.assertEqual(ledger.balance('meter', 1), (5000, 104))
        with sqlite3.connect(self.ledger_path) as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM ledger_reading').fetchone()[0], 4097)
            # The original 4096 readings are all still present and unchanged.
            self.assertEqual(db.execute(
                'SELECT COUNT(*) FROM ledger_reading WHERE tick >= 100 AND tick <= 4194').fetchone()[0], 4095)
            self.assertEqual(db.execute('SELECT value FROM ledger_reading WHERE tick=98').fetchone()[0], 100)
        receipt = UsageStatement(backfill).receipt()
        self.assertEqual(receipt.changes, (('meter', 0, 3), ('meter', 1, -3)))


class LedgerSemanticsTests(Fixture):
    def test_empty_statement_is_settled_with_an_empty_receipt(self):
        self.build_split_library()
        empty = self.dir / 'empty.db'
        issue(self.store, 'empty', ['north'], 200, 300, empty)
        self.assertEqual(UsageStatement(empty).rows(), ())
        ledger = self.ledger()
        sid, changes = ledger.settle(UsageStatement(empty), budget=10_000)
        self.assertEqual((sid, changes), ('empty', ()))
        receipt = UsageStatement(empty).receipt()
        self.assertEqual(receipt.statement_id, 'empty')
        self.assertEqual(receipt.changes, ())
        # Re-delivery of the empty statement returns the same empty receipt.
        sid, again = ledger.settle(UsageStatement(empty), budget=10_000)
        self.assertEqual((sid, again), ('empty', ()))

    def test_crash_between_commit_and_receipt_is_repaired_by_replay(self):
        self.build_split_library()
        first = self.dir / 'first.db'
        issue(self.store, 'first', ['north'], 97, 105, first)
        ledger = self.ledger()
        ledger.grant('north', 1, 8)

        def lose_process():
            raise SystemExit(23)

        with self.assertRaises(SystemExit) as caught:
            ledger.settle(UsageStatement(first), budget=1_000_000, after_charge=lose_process)
        self.assertEqual(caught.exception.code, 23)
        # The posting is durable; only this file's receipt backfill is missing.
        self.assertEqual(ledger.settled(), ((ORIGIN, 'first'),))
        self.assertIsNone(UsageStatement(first).receipt())
        sid, changes = ledger.settle(UsageStatement(first), budget=1_000_000)
        self.assertEqual((sid, changes), ('first', (('north', 1, 8),)))
        self.assertEqual(UsageStatement(first).receipt().changes, (('north', 1, 8),))

    def test_integer_arguments_reject_booleans_everywhere(self):
        ledger = self.ledger()
        with self.assertRaises(ValueError):
            ledger.grant('north', True, 1)
        with self.assertRaises(ValueError):
            UsageLedger(self.dir / 'w.db', ORIGIN, period_size=True)
        with self.assertRaises(ValueError):
            self.store.issue_usage(ORIGIN, 'x', ['north'], 0, True,
                                   self.dir / 'x.db', budget=10)
        bad_store = MetricStore(self.dir / 'bad.db')
        with self.assertRaises(ValueError):
            bad_store.issue_usage(ORIGIN, 'x', ['north'], 0, 9,
                                  self.dir / 'y.db', budget=False)

    def test_reset_is_handled_and_conflicts_block_the_whole_settlement(self):
        ledger = self.ledger()
        ledger.grant('north', 0, 100)
        ledger.grant('north', 1, 100)
        # Build statements straight through a small issuing store.
        self.store.run([Record(10, 'north', 10), Record(20, 'north', 8)], budget=10_000)
        a = self.dir / 'a.db'
        issue(self.store, 'a', ['north'], 0, 100, a)
        sid, changes = ledger.settle(UsageStatement(a), budget=100_000)
        self.assertEqual(changes, (('north', 0, 8),))  # reset: value 8 after 10

        # Hand-craft a statement whose body conflicts on the already-posted key.
        bad = self.dir / 'bad.db'
        with sqlite3.connect(bad) as db:
            db.execute('CREATE TABLE statement_meta (id INTEGER PRIMARY KEY CHECK (id = 1), '
                       'magic INTEGER NOT NULL, origin TEXT NOT NULL, statement_id TEXT NOT NULL, '
                       'start_tick INTEGER NOT NULL, stop_tick INTEGER NOT NULL)')
            db.execute('CREATE TABLE statement_source (source TEXT NOT NULL, position INTEGER NOT NULL, '
                       'PRIMARY KEY (source))')
            db.execute('CREATE TABLE statement_metric (tick INTEGER NOT NULL, source TEXT NOT NULL, '
                       'value INTEGER NOT NULL, PRIMARY KEY (tick, source)) WITHOUT ROWID')
            db.execute('CREATE TABLE statement_receipt (id INTEGER PRIMARY KEY CHECK (id = 1), '
                       'origin TEXT NOT NULL, statement_id TEXT NOT NULL, body_hash TEXT NOT NULL, '
                       'settled_at INTEGER NOT NULL, changes TEXT NOT NULL)')
            db.execute('INSERT INTO statement_meta VALUES (1, 1, ?, ?, 0, 100)', (ORIGIN, 'bad'))
            db.execute('INSERT INTO statement_source VALUES (?, 0)', ('north',))
            db.executemany('INSERT INTO statement_metric VALUES (?, ?, ?)',
                           ((20, 'north', 99), (30, 'north', 50)))
        with self.assertRaises(UsageConflict):
            ledger.settle(UsageStatement(bad), budget=100_000)
        # Nothing posted: the new reading never entered the ledger.
        with sqlite3.connect(self.ledger_path) as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM ledger_reading').fetchone()[0], 2)
            self.assertEqual(db.execute('SELECT used FROM ledger_usage').fetchone()[0], 8)
        self.assertIsNone(UsageStatement(bad).receipt())

    def test_grant_cap_and_reopen_validation(self):
        ledger = self.ledger()
        ledger.grant('north', 0, 10**15)
        with self.assertRaises(ValueError):
            ledger.grant('north', 0, 1)
        self.assertEqual(ledger.balance('north', 0), (10**15, 0))
        self.assertEqual(ledger.balance('unknown', 7), (0, 0))
        with self.assertRaises(ValueError):
            UsageLedger(self.ledger_path, 'plant-B', period_size=PERIOD)
        with self.assertRaises(ValueError):
            UsageLedger(self.ledger_path, ORIGIN, period_size=50)
        # Reopening with the same settings works and keeps the authorization.
        reopened = UsageLedger(self.ledger_path, ORIGIN, period_size=PERIOD)
        self.assertEqual(reopened.balance('north', 0), (10**15, 0))


if __name__ == '__main__':
    unittest.main(verbosity=2)
