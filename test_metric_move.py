import os
import shutil
import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event

from budget_db import BatchStopped, MetricScheduler, MetricStore, MoveResult, Record, Totals

INT64_MAX = (1 << 63) - 1


def rows_of(path):
    with sqlite3.connect(path) as db:
        return tuple(sorted(db.execute('SELECT tick, source, value FROM metrics')))


def inject_archive_failure(archive_path, tick, source):
    """Make the archive reject inserts of one specific key with an IntegrityError."""
    if not isinstance(tick, int) or not isinstance(source, str) or not source.replace('_', '').isalnum():
        raise ValueError('test helper only accepts an integer tick and a simple source name')
    with sqlite3.connect(archive_path) as db:
        db.execute(
            "CREATE TRIGGER reject_key BEFORE INSERT ON metrics "
            "WHEN NEW.tick = %d AND NEW.source = '%s' "
            "BEGIN SELECT RAISE(ABORT, 'injected archive failure'); END"
            % (tick, source))


def clear_archive_failure(archive_path):
    with sqlite3.connect(archive_path) as db:
        db.execute('DROP TRIGGER IF EXISTS reject_key')


class MoveFixture(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.main = Path(self.tmp.name) / 'metrics.db'
        self.archive = Path(self.tmp.name) / 'archive.db'
        # An instance created before registration must discover the layout later.
        self.store = MetricStore(self.main)
        MetricStore(self.archive)

    def seed(self):
        self.store.run([
            Record(10, 'beta', 2),
            Record(10, 'gamma', 4),
            Record(9, 'outside', 1),
            Record(20, 'outside', 5),
        ], budget=10_000)


class RegistrationTests(MoveFixture):
    def test_bounds_reject_bad_types_bools_and_out_of_range(self):
        self.seed()
        good = [(0, 1), (INT64_MAX - 1, INT64_MAX)]
        for start, stop in good:
            with TemporaryDirectory() as tmp:
                target = Path(tmp) / 'arc.db'
                MetricStore(target)
                MetricStore(Path(tmp) / 'main.db').begin_move(target, start, stop)
        bad = [
            (-1, 10), (10, 10), (10, 9), (0, INT64_MAX + 1),
            (True, 10), (1, True), (1.0, 2), ('1', 2), (1, None),
        ]
        for start, stop in bad:
            with self.assertRaises(ValueError, msg=(start, stop)):
                self.store.begin_move(self.archive, start, stop)
        self.assertEqual(rows_of(self.main),
                         ((9, 'outside', 1), (10, 'beta', 2), (10, 'gamma', 4), (20, 'outside', 5)))
        self.assertEqual(rows_of(self.archive), ())

    def test_target_must_exist_be_empty_and_keep_schema(self):
        self.seed()
        missing = Path(self.tmp.name) / 'never-created.db'
        with self.assertRaises(ValueError):
            self.store.begin_move(missing, 10, 20)
        self.assertFalse(missing.exists(), 'a failed registration must not create the target')

        nonempty = Path(self.tmp.name) / 'nonempty.db'
        MetricStore(nonempty).run([Record(1, 's', 1)], budget=1000)
        with self.assertRaises(ValueError):
            self.store.begin_move(nonempty, 10, 20)

        broken = Path(self.tmp.name) / 'broken.db'
        with sqlite3.connect(broken) as db:
            db.execute('CREATE TABLE metrics (tick INTEGER, source TEXT, PRIMARY KEY (tick, source))')
        with self.assertRaises(ValueError):
            self.store.begin_move(broken, 10, 20)

        with self.assertRaises(ValueError):
            self.store.begin_move(self.main, 10, 20)
        self.assertEqual(rows_of(self.archive), ())

    def test_registration_is_once_and_only_writes_the_move_record(self):
        self.seed()
        self.store.begin_move(self.archive, 10, 20)
        with self.assertRaises(ValueError):
            self.store.begin_move(self.archive, 10, 20)
        # Registration itself moves no metrics.
        self.assertEqual(rows_of(self.main),
                         ((9, 'outside', 1), (10, 'beta', 2), (10, 'gamma', 4), (20, 'outside', 5)))
        self.assertEqual(rows_of(self.archive), ())
        with sqlite3.connect(self.main) as db:
            self.assertEqual(db.execute('SELECT start_tick, stop_tick FROM metric_move').fetchall(),
                             [(10, 20)])
            self.assertEqual(db.execute('SELECT archived_to FROM metric_move').fetchone()[0],
                             os.path.abspath(self.archive))

    def test_advance_without_registration_or_bad_limit_raises_valueerror(self):
        self.seed()
        for limit in (0, 257, -1, True, 1.0, '2'):
            with self.assertRaises(ValueError, msg=limit):
                self.store.advance_move(limit)
        self.store.begin_move(self.archive, 10, 20)
        for limit in (0, 257, True):
            with self.assertRaises(ValueError, msg=limit):
                self.store.advance_move(limit)


class AcceptanceTests(MoveFixture):
    def test_stepwise_move_late_records_failure_and_resume_on_new_instance(self):
        self.seed()
        self.store.begin_move(self.archive, 10, 20)

        # First step moves exactly one key: (10, 'beta') is the smallest in range.
        result = self.store.advance_move(1)
        self.assertEqual(result, MoveResult(touched=1, done=False))
        self.assertEqual(rows_of(self.main),
                         ((9, 'outside', 1), (10, 'gamma', 4), (20, 'outside', 5)))
        self.assertEqual(rows_of(self.archive), ((10, 'beta', 2),))

        # The pre-registration instance routes a mixed batch across both files
        # and its Totals reads one logical library with each key counted once.
        output = self.store.run([
            Record(10, 'alpha', 3),     # late in-range write -> archive
            Record(15, 'late', 6),      # late in-range write -> archive
            Record(8, 'early', 9),      # out of range -> original
            Totals(10),
        ], budget=1_000_000)
        self.assertEqual(output[3], (
            ('alpha', 1, 3), ('beta', 1, 2), ('gamma', 1, 4),
            ('late', 1, 6), ('outside', 1, 5)))
        self.assertEqual(rows_of(self.archive),
                         ((10, 'alpha', 3), (10, 'beta', 2), (15, 'late', 6)))
        self.assertEqual(rows_of(self.main),
                         ((8, 'early', 9), (9, 'outside', 1), (10, 'gamma', 4), (20, 'outside', 5)))

        # Make the archive reject a specific remaining key; the failed step must
        # keep its sqlite3 error class and change neither file. Both (10, gamma)
        # and (15, late) are still pending in the original database.
        inject_archive_failure(self.archive, 10, 'gamma')
        before_main, before_arc = rows_of(self.main), rows_of(self.archive)
        with self.assertRaises(sqlite3.IntegrityError) as caught:
            self.store.advance_move(256)
        self.assertIn('injected', str(caught.exception))
        self.assertEqual(rows_of(self.main), before_main)
        self.assertEqual(rows_of(self.archive), before_arc)
        # Progress did not advance: the rejected key is still pending afterwards.
        clear_archive_failure(self.archive)

        # A brand-new instance resumes from the persisted registration. The
        # failed key is the only one still pending, so this step finishes.
        resumed = MetricStore(self.main)
        self.assertEqual(resumed.advance_move(1), MoveResult(touched=1, done=True))
        self.assertEqual(resumed.advance_move(256), MoveResult(touched=0, done=True))

        final_archive = (
            (10, 'alpha', 3), (10, 'beta', 2), (10, 'gamma', 4), (15, 'late', 6))
        final_main = ((8, 'early', 9), (9, 'outside', 1), (20, 'outside', 5))
        self.assertEqual(rows_of(self.archive), final_archive)
        self.assertEqual(rows_of(self.main), final_main)

        # Boundaries: tick 9 stays in the original, tick 10..19 in the archive.
        with sqlite3.connect(self.main) as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM metrics WHERE tick >= 10 AND tick < 20')
                             .fetchone()[0], 0)
        with sqlite3.connect(self.archive) as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM metrics WHERE tick < 10 OR tick >= 20')
                             .fetchone()[0], 0)

        # The archive program reads the plain metrics table directly.
        self.assertEqual(rows_of(self.archive), final_archive)

        # Totals across both files still match the single-library view.
        self.assertEqual(self.store.run([Totals(0)], budget=1_000_000), ((
            ('alpha', 1, 3), ('beta', 1, 2), ('early', 1, 9), ('gamma', 1, 4),
            ('late', 1, 6), ('outside', 2, 6),),))

    def test_finished_store_batches_conflicts_budget_and_missing_archive(self):
        self.seed()
        self.store.begin_move(self.archive, 10, 20)
        while not self.store.advance_move(256).done:
            pass

        # A mixed batch touching both files commits together and summarizes live.
        output = self.store.run([
            Record(12, 'stream', 7),   # -> archive
            Record(30, 'stream', 11),  # -> original
            Totals(0),
        ], budget=1_000_000)
        self.assertEqual(output[2], (
            ('beta', 1, 2), ('gamma', 1, 4), ('outside', 2, 6), ('stream', 2, 18)))
        self.assertIn((12, 'stream', 7), rows_of(self.archive))
        self.assertIn((30, 'stream', 11), rows_of(self.main))

        # One new key per file, then a duplicate of a moved key: the conflict
        # rolls back both preceding inserts and keeps the IntegrityError type.
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.run([
                Record(13, 'new-arc', 1),
                Record(31, 'new-main', 1),
                Record(10, 'beta', 99),
            ], budget=1_000_000)
        all_rows = rows_of(self.archive) + rows_of(self.main)
        self.assertNotIn((13, 'new-arc', 1), all_rows)
        self.assertNotIn((31, 'new-main', 1), all_rows)

        # A duplicate against the original-side key is also an IntegrityError.
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.run([Record(20, 'outside', 9)], budget=1_000_000)

        # A tiny budget stops the in-range write before it lands in either file.
        snapshot_before = (rows_of(self.main), rows_of(self.archive))
        with self.assertRaises(BatchStopped) as caught:
            self.store.run([Record(14, 'tight', 1)], budget=1)
        self.assertEqual(caught.exception.reason, 'budget exhausted')
        self.assertEqual((rows_of(self.main), rows_of(self.archive)), snapshot_before)

        totals_before = self.store.run([Totals(0)], budget=1_000_000)

        # With the archive temporarily unavailable, mixed batches and advances
        # fail as sqlite3.Error and leave no partial write or empty archive.
        hidden = Path(self.tmp.name) / 'hidden'
        hidden.mkdir()
        moved_to = hidden / self.archive.name
        shutil.move(str(self.archive), str(moved_to))
        self.assertFalse(self.archive.exists())
        with self.assertRaises(sqlite3.Error):
            self.store.run([Record(14, 'x', 1), Record(32, 'y', 2)], budget=1_000_000)
        with self.assertRaises(sqlite3.Error):
            self.store.advance_move(1)
        self.assertFalse(self.archive.exists(), 'failure must not recreate an empty archive')
        self.assertEqual((rows_of(self.main), rows_of(self.archive) if self.archive.exists() else ()),
                         (snapshot_before[0], ()))

        # Restore: totals are identical to before the outage.
        shutil.move(str(moved_to), str(self.archive))
        self.assertEqual(self.store.run([Totals(0)], budget=1_000_000), totals_before)
        self.assertEqual((rows_of(self.main), rows_of(self.archive)), snapshot_before)


class RoutingAndTransactionTests(MoveFixture):
    def test_late_writes_route_by_range_and_totals_merge(self):
        self.store.run([Record(t, 's', t) for t in (5, 10, 15, 25)], budget=10_000)
        self.store.begin_move(self.archive, 10, 20)
        self.store.advance_move(256)
        # Late records while the move is registered and finished.
        self.store.run([Record(11, 's', 100), Record(21, 's', 200)], budget=10_000)
        self.assertEqual(rows_of(self.archive),
                         ((10, 's', 10), (11, 's', 100), (15, 's', 15)))
        self.assertEqual(rows_of(self.main),
                         ((5, 's', 5), (21, 's', 200), (25, 's', 25)))
        # Totals since=11 merges both files, same key never double counted.
        self.assertEqual(self.store.run([Totals(11)], budget=1_000_000)[0],
                         (('s', 4, 100 + 15 + 200 + 25),))
        # Boundary since values.
        self.assertEqual(self.store.run([Totals(20)], budget=1_000_000)[0],
                         (('s', 2, 225),))

    def test_conflict_against_either_file_rolls_the_whole_batch_back(self):
        self.seed()
        self.store.begin_move(self.archive, 10, 20)
        self.store.advance_move(256)  # (10, beta)/(10, gamma) now live in the archive
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.run([Record(30, 'new', 1), Record(10, 'beta', 2)], budget=1_000_000)
        self.assertNotIn((30, 'new', 1), rows_of(self.main))
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.run([Record(12, 'new', 1), Record(9, 'outside', 2)], budget=1_000_000)
        self.assertNotIn((12, 'new', 1), rows_of(self.archive))

    def test_move_step_limit_counts_distinct_keys_and_batches(self):
        self.store.run([Record(10, 's%d' % i, i) for i in range(5)]
                       + [Record(15, 's%d' % i, i) for i in range(3)], budget=10_000)
        self.store.begin_move(self.archive, 10, 20)
        result = self.store.advance_move(4)
        self.assertEqual(result, MoveResult(touched=4, done=False))
        self.assertEqual(len(rows_of(self.archive)), 4)
        result = self.store.advance_move(256)
        self.assertEqual(result, MoveResult(touched=4, done=True))
        self.assertEqual(len(rows_of(self.archive)), 8)
        self.assertEqual(rows_of(self.main), ())
        # Further advances are stable no-ops.
        self.assertEqual(self.store.advance_move(1), MoveResult(touched=0, done=True))

    def test_failed_step_preserves_prior_steps_and_rolls_back_progress(self):
        self.seed()
        self.store.begin_move(self.archive, 10, 20)
        self.assertEqual(self.store.advance_move(1), MoveResult(touched=1, done=False))
        inject_archive_failure(self.archive, 10, 'gamma')
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.advance_move(256)
        clear_archive_failure(self.archive)
        # The first step remains committed; the failed one moved nothing.
        self.assertEqual(rows_of(self.archive), ((10, 'beta', 2),))
        self.assertEqual(rows_of(self.main),
                         ((9, 'outside', 1), (10, 'gamma', 4), (20, 'outside', 5)))
        self.assertEqual(self.store.advance_move(256), MoveResult(touched=1, done=True))

    def test_cancel_stops_a_split_batch_and_rolls_both_files_back(self):
        self.seed()
        self.store.begin_move(self.archive, 10, 20)
        self.store.advance_move(256)
        signal = Event()
        signal.set()
        with self.assertRaises(BatchStopped) as caught:
            self.store.run([Record(12, 'a', 1), Record(30, 'b', 2)], budget=1_000, cancel=signal)
        self.assertEqual(caught.exception.reason, 'cancelled')
        flat = rows_of(self.archive) + rows_of(self.main)
        self.assertNotIn((12, 'a', 1), flat)
        self.assertNotIn((30, 'b', 2), flat)

    def test_registered_original_rejects_new_schedulers_but_archive_allows_them(self):
        self.seed()
        self.store.begin_move(self.archive, 10, 20)
        with self.assertRaises(ValueError):
            MetricScheduler(self.main, {'a': 100})
        scheduler = MetricScheduler(self.archive, {'a': 100})
        scheduler.submit('a', [Record(11, 'queued', 8)])
        outcome = scheduler.step()
        self.assertEqual(outcome.status, 'complete')
        scheduler.close()
        self.assertIn((11, 'queued', 8), rows_of(self.archive))
        # An unregistered database still supports schedulers exactly as before.
        with TemporaryDirectory() as tmp:
            fresh = MetricScheduler(Path(tmp) / 'fresh.db', {'a': 100})
            fresh.close()

    def test_int64_boundary_interval_moves_extreme_ticks(self):
        self.store.run([
            Record(0, 'zero', 2),
            Record(INT64_MAX - 1, 'edge', 1),
            Record(INT64_MAX, 'outside', 7),
        ], budget=10_000)
        self.store.begin_move(self.archive, 0, INT64_MAX)
        self.assertEqual(self.store.advance_move(256), MoveResult(touched=2, done=True))
        self.assertEqual(rows_of(self.archive),
                         ((0, 'zero', 2), (INT64_MAX - 1, 'edge', 1)))
        self.assertEqual(rows_of(self.main), ((INT64_MAX, 'outside', 7),))


if __name__ == '__main__':
    unittest.main()
