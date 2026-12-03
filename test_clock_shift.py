"""Acceptance tests for clock-shift monitoring and alarm eligibility."""
import multiprocessing
import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from budget_db import BatchStopped, MetricStore, Record

INT64_MAX = (1 << 63) - 1


def rows_of(path, source=None):
    with sqlite3.connect(path) as db:
        if source is None:
            return tuple(sorted(db.execute('SELECT tick, source, value FROM metrics')))
        return tuple(sorted(db.execute(
            'SELECT tick, value FROM metrics WHERE source = ? ORDER BY tick', (source,))))


def inject_archive_failure(archive_path, tick, source):
    with sqlite3.connect(archive_path) as db:
        db.execute(
            "CREATE TRIGGER reject_key BEFORE INSERT ON metrics "
            "WHEN NEW.tick = %d AND NEW.source = '%s' "
            "BEGIN SELECT RAISE(ABORT, 'injected archive failure'); END"
            % (tick, source))


def clear_archive_failure(archive_path):
    with sqlite3.connect(archive_path) as db:
        db.execute('DROP TRIGGER IF EXISTS reject_key')


def _run_first_advance(path, limit, budget, queue):
    try:
        MetricStore(path).advance_clock_shift(limit, budget=budget)
        queue.put('ok')
    except BaseException as exc:  # pragma: no cover - surfaced in the parent
        queue.put(repr(exc))


class MonitorFixture(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.main = Path(self.tmp.name) / 'metrics.db'
        self.archive = Path(self.tmp.name) / 'archive.db'
        self.store = MetricStore(self.main)
        MetricStore(self.archive)
        self.store.begin_move(self.archive, 100, 111)
        self.store.enable_alerts('north', threshold=10, max_gap=4, min_span=4)

    def write(self, tick, value, source='north'):
        self.store.run([Record(tick, source, value)], budget=100_000)

    def prepare_shift(self, insert_per_round=None, limit=32, budget=100_000, max_rounds=256):
        """Drive advance_clock_shift to readiness, optionally inserting per round."""
        rounds = 0
        while True:
            rounds += 1
            self.assertLessEqual(rounds, max_rounds, 'shift was not prepared within the bound')
            ready = self.store.advance_clock_shift(limit, budget=budget)
            if ready:
                return rounds
            if insert_per_round is not None:
                tick, value = insert_per_round(rounds)
                if tick is not None:
                    self.write(tick, value)


class ScenarioOneTests(MonitorFixture):
    def test_shift_merge_ack_suppression_and_new_instance_resume(self):
        for tick in (100, 104, 112, 116, 120):
            self.write(tick, 10)
        self.assertEqual(self.store.alarm_windows(0, 10_000, budget=100_000),
                         ((100, 104), (112, 120)))
        self.assertIsNone(self.store.acknowledge(104, budget=100_000))
        self.assertEqual(self.store.alarm_windows(0, 10_000, budget=100_000), ((112, 120),))

        self.store.run([Record(2000 + i, 'north', 1) for i in range(4096)], budget=10_000_000)
        self.store.stage_clock_shift(110, 10_000, -4)

        # Before publishing, reads and alarms keep using the raw timeline.
        self.assertEqual(self.store.alarm_windows(0, 10_000, budget=100_000), ((112, 120),))
        raw_samples = self.store.event_samples(110, 122, budget=100_000)
        self.assertTrue(all(event == raw for event, raw, _ in raw_samples))

        # The first advance runs in another process; a fresh instance resumes.
        ctx = multiprocessing.get_context('spawn')
        queue = ctx.Queue()
        proc = ctx.Process(target=_run_first_advance,
                           args=(str(self.main), 32, 100_000, queue))
        proc.start()
        proc.join(10)
        self.assertEqual(queue.get_nowait(), 'ok')

        resumed = MetricStore(self.main)
        rounds = 0

        def late_sample(round_index):
            # A high sample at raw 118 arrives during preparation.
            return (118, 10) if round_index == 1 else (None, None)

        while True:
            rounds += 1
            self.assertLessEqual(rounds, 256)
            ready = resumed.advance_clock_shift(32, budget=100_000)
            if ready:
                break
            tick, value = late_sample(rounds)
            if tick is not None:
                resumed.run([Record(tick, 'north', value)], budget=100_000)

        # A high 119 committed after readiness must still be included.
        resumed.run([Record(119, 'north', 10)], budget=100_000)
        self.assertTrue(resumed.activate_clock_shift(budget=100_000))
        self.assertTrue(resumed.activate_clock_shift(budget=100_000), 'publish is idempotent')
        self.assertTrue(resumed.advance_clock_shift(32, budget=100_000),
                        'advance after publish reports ready')

        samples = resumed.event_samples(110, 120, budget=100_000)
        self.assertEqual(sorted(s for s in samples if s[1] in (118, 119)),
                         [(114, 118, 10), (115, 119, 10)])
        # Both original segments merge into [100,116], containing the anchor
        # whose raw 104 maps to event 100, so nothing alarms.
        self.assertEqual(resumed.alarm_windows(0, 10_000, budget=100_000), ())

        # Raw keys, values and archive ownership follow the old rules.
        self.assertEqual([t for t, _ in rows_of(self.archive, 'north')], [100, 104])
        main_ticks = [t for t, _ in rows_of(self.main, 'north')]
        self.assertIn(119, main_ticks)
        self.assertNotIn(119, [t for t, _ in rows_of(self.archive, 'north')])

        # Reopen: acknowledgements, raw ticks and hot/cold placement persist.
        reopened = MetricStore(self.main)
        self.assertEqual(reopened.alarm_windows(0, 10_000, budget=100_000), ())
        self.assertIsNone(reopened.acknowledge(104, budget=100_000))
        self.assertEqual([t for t, _ in rows_of(self.archive, 'north')], [100, 104])


class ScenarioTwoTests(MonitorFixture):
    def _activate(self, with_ack):
        for tick in (100, 104, 112, 116, 120):
            self.write(tick, 10)
        if with_ack:
            self.store.acknowledge(104, budget=100_000)
        self.store.run([Record(2000 + i, 'north', 1) for i in range(256)], budget=10_000_000)
        self.store.stage_clock_shift(110, 10_000, -4)
        self.prepare_shift()
        self.assertTrue(self.store.activate_clock_shift(budget=100_000))

    def test_archive_failure_rollback_split_and_same_moment_low(self):
        self._activate(with_ack=True)
        # A real SQLite error on the archive rejects the whole batch, including
        # the earlier original-database write in the same batch.
        inject_archive_failure(self.archive, 109, 'north')
        before_main = rows_of(self.main)
        before_arc = rows_of(self.archive)
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.run([Record(130, 'north', 10), Record(109, 'north', 1)], budget=100_000)
        self.assertEqual(rows_of(self.main), before_main)
        self.assertEqual(rows_of(self.archive), before_arc)
        clear_archive_failure(self.archive)

        # The pending south record moves into the archive through advance_move.
        self.store.run([Record(105, 'south', 7)], budget=100_000)
        result = self.store.advance_move(256)
        self.assertTrue(result.done)
        self.assertIn((105, 'south', 7), rows_of(self.archive))

        # A normal low 109 (outside the [110,...) interval, so it stays at event
        # 109) splits the merged segment. The ack still suppresses the left
        # segment; the right one alarms with its full endpoints.
        self.write(109, 1)
        self.assertEqual(self.store.alarm_windows(0, 10_000, budget=100_000), ((110, 116),))
        # A narrow query returns the intersecting segment's full endpoints.
        self.assertEqual(self.store.alarm_windows(114, 115, budget=100_000), ((110, 116),))

        # A low raw 108 stays at event tick 108, the same moment the high raw
        # 112 was corrected to. Both samples remain queryable and the moment
        # is now low; the right segment keeps its endpoints because 108 is not
        # part of it.
        samples_before = self.store.event_samples(100, 112, budget=100_000)
        self.assertIn((108, 112, 10), samples_before)
        self.write(108, 1)
        samples_after = self.store.event_samples(100, 112, budget=100_000)
        pair = [s for s in samples_after if s[0] == 108]
        self.assertEqual(sorted(pair), [(108, 108, 1), (108, 112, 10)])
        # The confirmed left segment stays suppressed; the right one still alarms.
        self.assertEqual(self.store.alarm_windows(0, 10_000, budget=100_000), ((110, 116),))

    def test_without_ack_low_moment_changes_left_endpoint(self):
        self._activate(with_ack=False)
        # Without an acknowledgement the merged segment alarms on its own.
        self.assertEqual(self.store.alarm_windows(0, 10_000, budget=100_000), ((100, 116),))
        self.write(109, 1)
        # The merged segment splits at event 109; both halves are long enough
        # to alarm on their own.
        self.assertEqual(self.store.alarm_windows(0, 10_000, budget=100_000),
                         ((100, 108), (110, 116)))
        self.write(108, 1)
        # Event 108 turns low (the high raw 112 shares the moment); the left
        # segment loses its last high moment and shrinks, while the right one
        # is untouched.
        windows = self.store.alarm_windows(0, 10_000, budget=100_000)
        self.assertEqual(windows, ((100, 107), (110, 116)))


class ScenarioThreeTests(MonitorFixture):
    def test_large_segment_narrow_query_and_budget_exhaustion(self):
        self.store.run([Record(20000 + i, 'north', 10) for i in range(8192)], budget=10_000_000)
        self.store.stage_clock_shift(30000, 40000, 4)  # no sample in range; straightforward
        self.prepare_shift(budget=10_000_000)
        self.assertTrue(self.store.activate_clock_shift(budget=10_000_000))

        # A narrow alarm query still delivers the segment's full endpoints.
        self.assertEqual(self.store.alarm_windows(24000, 24001, budget=4096),
                         ((20000, 28191),))

        # Reading the whole segment as event samples at the same low budget
        # must stop with BatchStopped and leave no state change.
        shift_before = self._shift_row()
        with self.assertRaises(BatchStopped) as caught:
            self.store.event_samples(20000, 28192, budget=4096)
        self.assertEqual(caught.exception.reason, 'budget exhausted')
        self.assertEqual(self._shift_row(), shift_before)
        self.assertEqual(self.store.alarm_windows(24000, 24001, budget=4096),
                         ((20000, 28191),))

    def _shift_row(self):
        with sqlite3.connect(self.main) as db:
            return db.execute('SELECT state, active_gen, ready FROM clock_shift').fetchone()

    def test_failed_low_budget_prepare_and_publish_keep_current_rule(self):
        self.store.run([Record(20000 + i, 'north', 10) for i in range(512)], budget=10_000_000)
        self.store.stage_clock_shift(100, 10_000, -4)
        # A tiny budget cannot finish a step; nothing partial becomes visible.
        with self.assertRaises(BatchStopped):
            self.store.advance_clock_shift(8, budget=10)
        with sqlite3.connect(self.main) as db:
            self.assertEqual(db.execute('SELECT ready FROM clock_shift').fetchone()[0], 0)
            self.assertEqual(db.execute('SELECT COUNT(*) FROM clock_cursor').fetchone()[0], 0)
        # Publish before readiness returns False without changing the rule.
        self.assertFalse(self.store.activate_clock_shift(budget=100_000))
        with sqlite3.connect(self.main) as db:
            row = db.execute('SELECT state, active_gen FROM clock_shift').fetchone()
        self.assertEqual(row, ('staged', 0))
        # Raw timeline still governs reads.
        self.assertEqual(self.store.alarm_windows(0, 30000, budget=100_000),
                         ((20000, 20511),))


class ValidationTests(MonitorFixture):
    def test_enable_requires_archive_and_rejects_duplicates_and_existing_samples(self):
        with TemporaryDirectory() as other_tmp:
            fresh = MetricStore(Path(other_tmp) / 'fresh.db')
            with self.assertRaises(ValueError):
                fresh.enable_alerts('north', threshold=10, max_gap=4, min_span=4)
        with self.assertRaises(ValueError):
            self.store.enable_alerts('north', threshold=10, max_gap=4, min_span=4)
        self.write(150, 1, source='south')
        with self.assertRaises(ValueError):
            self.store.enable_alerts('south', threshold=10, max_gap=4, min_span=4)

    def test_enable_rejects_bools_and_bad_ranges(self):
        kwargs = dict(threshold=10, max_gap=4, min_span=4)
        for bad in (
            dict(threshold=True), dict(max_gap=True), dict(min_span=True),
            dict(threshold=1_000_000_001), dict(threshold=-1_000_000_001),
            dict(max_gap=0), dict(max_gap=65_537), dict(min_span=0), dict(min_span=65_537),
        ):
            merged = dict(kwargs)
            merged.update(bad)
            with TemporaryDirectory() as tmp:
                store = MetricStore(Path(tmp) / 'm.db')
                MetricStore(Path(tmp) / 'a.db')
                store.begin_move(Path(tmp) / 'a.db', 0, 10)
                with self.assertRaises(ValueError, msg=bad):
                    store.enable_alerts('north', **merged)

    def test_shift_validation(self):
        for start, stop, offset in (
            (-1, 10, 1), (10, 10, 1), (0, INT64_MAX + 1, 1),
            (0, 10, 0), (0, 10, 257), (0, 10, -257), (0, 10, True),
            (0, 5, -1), (INT64_MAX - 1, INT64_MAX, 2),
        ):
            with self.assertRaises(ValueError, msg=(start, stop, offset)):
                self.store.stage_clock_shift(start, stop, offset)
        # No shift registered yet.
        with self.assertRaises(ValueError):
            self.store.advance_clock_shift(8, budget=1000)
        with self.assertRaises(ValueError):
            self.store.activate_clock_shift(budget=1000)
        for limit in (7, 257, True, 8.0):
            self.store.stage_clock_shift(0, 10, 1)
            with self.assertRaises(ValueError, msg=limit):
                self.store.advance_clock_shift(limit, budget=1000)
            with closing(sqlite3.connect(self.main)) as db:
                db.execute('DELETE FROM clock_shift')
                db.commit()
        # Only one shift per library.
        self.store.stage_clock_shift(0, 10, 1)
        with self.assertRaises(ValueError):
            self.store.stage_clock_shift(0, 10, 1)

    def test_monitor_entries_require_enablement(self):
        with TemporaryDirectory() as tmp:
            store = MetricStore(Path(tmp) / 'm.db')
            with self.assertRaises(ValueError):
                store.event_samples(0, 10, budget=1000)
            with self.assertRaises(ValueError):
                store.alarm_windows(0, 10, budget=1000)
            with self.assertRaises(ValueError):
                store.acknowledge(5, budget=1000)

    def test_acknowledge_validation_and_replay(self):
        self.write(100, 10)
        with self.assertRaises(ValueError):
            self.store.acknowledge(999, budget=100_000)  # missing raw key
        self.write(101, 1)  # low moment
        with self.assertRaises(ValueError):
            self.store.acknowledge(101, budget=100_000)
        # A high moment whose segment is shorter than min_span cannot confirm.
        self.write(102, 10)  # segment [100,102] span 2 < min_span 4
        with self.assertRaises(ValueError):
            self.store.acknowledge(102, budget=100_000)
        self.write(103, 10)
        self.write(104, 10)  # now [100,104] span 4
        self.assertIsNone(self.store.acknowledge(104, budget=100_000))
        # Replay is side-effect free even after the anchor turns low.
        self.write(105, 1)
        self.assertIsNone(self.store.acknowledge(104, budget=100_000))

    def test_duplicate_raw_key_keeps_integrity_error(self):
        self.write(100, 10)
        with self.assertRaises(sqlite3.IntegrityError):
            self.write(100, 11)

    def test_event_samples_same_moment_pair_and_ordering(self):
        self.write(112, 10)
        self.write(108, 10)  # shifts to event 104 only after activation
        self.store.stage_clock_shift(100, 10_000, -4)
        self.prepare_shift()
        self.store.activate_clock_shift(budget=100_000)
        samples = self.store.event_samples(0, 1000, budget=100_000)
        self.assertEqual(samples, ((104, 108, 10), (108, 112, 10)))

    def test_max_gap_uses_event_tick_distance_and_low_moments_are_recorded(self):
        # Gaps of exactly max_gap connect; a gap one tick larger starts a new run.
        self.write(100, 10)
        self.write(104, 10)   # distance 4 == max_gap -> same segment
        self.write(112, 10)   # distance 8 > max_gap -> separate run
        self.write(116, 10)   # extends the second run to span 4 so it can alarm
        self.assertEqual(self.store.alarm_windows(0, 1000, budget=100_000),
                         ((100, 104), (112, 116)))
        # A low moment between two highs stays low in the timeline even though
        # the surrounding high moments are close enough to share one segment.
        self.write(105, 1)
        self.write(106, 10)
        with sqlite3.connect(self.main) as db:
            states = dict(db.execute(
                'SELECT event_tick, is_high FROM alert_state WHERE gen = 0 '
                'AND event_tick BETWEEN 104 AND 106').fetchall())
        self.assertEqual(states, {104: 1, 105: 0, 106: 1})
        # Confirming the high anchor 104 suppresses the whole spanning segment.
        self.assertIsNone(self.store.acknowledge(104, budget=100_000))
        self.assertEqual(self.store.alarm_windows(0, 1000, budget=100_000),
                         ((112, 116),))


if __name__ == '__main__':
    unittest.main()
