"""Tests for bucketed retention, history unavailability and ingest replies."""
import json
import socket
import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from budget_db import (BatchStopped, HistoryUnavailable, MetricStore,
                       Record, RetentionResult, RetentionStatus, Totals,
                       UsageStatement)
from metric_ingest import IngestService


def rows_of(path):
    with sqlite3.connect(path) as db:
        return tuple(sorted(db.execute('SELECT tick, source, value FROM metrics')))


def dump(path, table, columns):
    with sqlite3.connect(path) as db:
        return tuple(sorted(db.execute('SELECT %s FROM %s' % (columns, table))))


def inject_delete_block(archive_path, source='north'):
    with sqlite3.connect(archive_path) as db:
        db.execute(
            "CREATE TRIGGER reject_retention_delete BEFORE DELETE ON metrics "
            "WHEN OLD.source = '%s' "
            "BEGIN SELECT RAISE(ABORT, 'injected retention delete failure'); END"
            % source)
        db.commit()


def clear_delete_block(archive_path):
    with sqlite3.connect(archive_path) as db:
        db.execute('DROP TRIGGER IF EXISTS reject_retention_delete')
        db.commit()


class RetentionFixture(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.main = self.root / 'metrics.db'
        self.archive = self.root / 'archive.db'
        MetricStore(self.archive)
        self.store = MetricStore(self.main)

    def split_library(self, move_stop=16, ticks=None, source='north'):
        """Seed even ticks in [0, move_stop) and complete the cold move."""
        if ticks is None:
            ticks = range(0, move_stop, 2)
        self.store.run([Record(t, source, 1) for t in ticks], budget=1_000_000)
        self.store.begin_move(self.archive, 0, move_stop)
        while not self.store.advance_move(256).done:
            pass

    def begin(self, sources=('north',), start=0, stop=8, width=8, budget=1_000_000):
        return self.store.begin_retention(sources, start, stop, width, budget=budget)


class RegistrationTests(RetentionFixture):
    def test_begin_returns_none_and_only_writes_registration(self):
        self.split_library()
        before_main = rows_of(self.main)
        before_arc = rows_of(self.archive)
        self.assertIsNone(self.begin())
        self.assertEqual(rows_of(self.main), before_main)
        self.assertEqual(rows_of(self.archive), before_arc)
        with sqlite3.connect(self.main) as db:
            self.assertEqual(db.execute('SELECT start_tick, stop_tick, width, bucket_count, '
                                        'covered_until, done FROM retention_meta').fetchone(),
                             (0, 8, 8, 1, 0, 0))
            self.assertEqual(db.execute('SELECT source, position FROM retention_source').fetchall(),
                             [('north', 0)])

    def test_status_and_advance_without_registration_raise_valueerror(self):
        with self.assertRaises(ValueError):
            self.store.retention_status(budget=1000)
        with self.assertRaises(ValueError):
            self.store.advance_retention(1, budget=1000)
        self.split_library()
        # Move registered but retention not yet.
        with self.assertRaises(ValueError):
            self.store.retention_status(budget=1000)
        with self.assertRaises(ValueError):
            self.store.advance_retention(1, budget=1000)

    def test_requires_registered_and_completed_cold_interval(self):
        # No move at all.
        with self.assertRaises(ValueError):
            self.begin()
        # Move registered but still has pending main rows.
        self.store.run([Record(1, 'north', 1)], budget=1000)
        self.store.begin_move(self.archive, 0, 16)
        with self.assertRaises(ValueError):
            self.begin(stop=16, width=8)

    def test_interval_must_be_subinterval_and_boundary_aligned(self):
        self.split_library(move_stop=32)
        bad = [
            dict(start=-1, stop=8, width=8),
            dict(start=0, stop=33, width=8),       # outside move [0,32)
            dict(start=4, stop=32, width=8),        # start below move start? no: 4>=0 but...
            dict(start=0, stop=15, width=8),        # stop not on width boundary
            dict(start=0, stop=1000, width=8),     # 125 buckets > 64
            dict(start=0, stop=16, width=1),        # width below 2
            dict(start=0, stop=16, width=65537),   # width above 65536
            dict(start=0, stop=16, width=0),
        ]
        # The start=4 case is a legal subinterval with aligned span (28 % 8 != 0
        # actually 28/8 remainder 4 -> rejected); replace with a clearly bad set.
        bad[2] = dict(start=1, stop=16, width=8)  # (16-1) % 8 != 0
        for kwargs in bad:
            with self.assertRaises(ValueError, msg=kwargs):
                self.begin(**kwargs)
        # Legal: subinterval starting off zero with aligned span and <=64 buckets.
        self.assertIsNone(self.begin(start=8, stop=32, width=8))  # 3 buckets

    def test_integer_inputs_reject_booleans_and_bad_budget(self):
        self.split_library()
        for kwargs in (
                dict(start=True, stop=8, width=8),
                dict(start=0, stop=True, width=8),
                dict(start=0, stop=8, width=True),
                dict(budget=True), dict(budget=0), dict(budget=1.0)):
            with self.assertRaises(ValueError, msg=kwargs):
                self.begin(**kwargs)
        for limit in (0, 257, -1, True, 1.0, '2'):
            with self.assertRaises(ValueError):
                self.store.advance_retention(limit, budget=1000)

    def test_sources_validation_matches_issue_usage_format(self):
        self.split_library()
        bad_sources = [
            [], ['north'] * 9, ['north', 'north'], [''], ['x' * 65],
            'north', 123, [b'north'],
        ]
        for sources in bad_sources:
            with self.assertRaises(ValueError, msg=sources):
                self.begin(sources=sources)

    def test_source_format_allows_punctuation_and_eight_distinct(self):
        self.split_library()
        # Source format matches issue_usage: non-empty UTF-8 up to 64 bytes
        # (spaces and punctuation are allowed at the source level).
        self.assertIsNone(self.begin(sources=['bad name!'], stop=8, width=8))

    def test_eight_distinct_sources_accepted(self):
        self.split_library(move_stop=16)
        self.assertIsNone(self.begin(sources=['s%d' % i for i in range(8)],
                                     start=0, stop=16, width=4))

    def test_duplicate_registration_rejected(self):
        self.split_library()
        self.begin()
        with self.assertRaises(ValueError):
            self.begin()

    def test_probe_source_cannot_be_selected(self):
        self.split_library()
        self.store.enable_alerts('south', threshold=10, max_gap=4, min_span=4)
        self.store.run([Record(2, 'south', 10), Record(4, 'south', 10)], budget=10000)
        with self.assertRaises(ValueError):
            self.begin(sources=['north', 'south'])
        # Other sources remain selectable.
        self.assertIsNone(self.begin(sources=['north']))

    def test_retained_source_cannot_become_probe_but_others_can(self):
        self.split_library()
        self.begin(sources=['ghost'])  # ghost has no readings at all
        with self.assertRaises(ValueError):
            self.store.enable_alerts('ghost', threshold=10, max_gap=4, min_span=4)
        self.store.enable_alerts('east', threshold=1, max_gap=4, min_span=4)
        self.store.run([Record(2, 'east', 5)], budget=10000)
        self.assertEqual(self.store.event_samples(0, 10, budget=10000),
                         ((2, 2, 5),))

    def test_enabling_alerts_after_retention_counts_retired_keys_in_caps(self):
        # Five north keys in [0,10), all reclaimed into one bucket fold.
        self.split_library(move_stop=10, ticks=range(0, 10, 2))
        self.begin(sources=['north'], start=0, stop=10, width=5)  # 2 buckets
        while not self.store.advance_retention(256, budget=100000).done:
            pass
        with sqlite3.connect(self.main) as db:
            self.assertEqual(db.execute('SELECT SUM(cnt) FROM retention_bucket').fetchone()[0], 5)
        # A different source can become the probe; seeding must add the
        # retired keys/sources to the cap bookkeeping.
        self.store.enable_alerts('east', threshold=10, max_gap=4, min_span=4)
        with sqlite3.connect(self.main) as db:
            caps = db.execute('SELECT key_count, source_count FROM alert_caps WHERE id=1').fetchone()
            seeded_sources = {r[0] for r in db.execute('SELECT source FROM alert_source')}
        self.assertEqual(caps, (5, 1))  # 5 retired north keys; only north source known
        self.assertEqual(seeded_sources, {'north'})
        # New probe samples increment the counter on top of the retired total.
        self.store.run([Record(2, 'east', 10), Record(4, 'east', 10)], budget=10000)
        with sqlite3.connect(self.main) as db:
            caps_after = db.execute('SELECT key_count, source_count FROM alert_caps WHERE id=1').fetchone()
        self.assertEqual(caps_after, (7, 2))


class AdvanceStateTests(RetentionFixture):
    def test_first_round_folds_deletes_and_covers_one_bucket(self):
        self.split_library(move_stop=16)  # 8 north rows, two buckets of width 8
        self.begin(stop=16, width=8)
        result = self.store.advance_retention(3, budget=100000)
        self.assertEqual(result, RetentionResult(3, 3, 8, False))
        self.assertIsInstance(self.store.retention_status(budget=100000), RetentionStatus)
        status = self.store.retention_status(budget=100000)
        self.assertEqual((status.covered_until, status.done), (8, False))
        # Three smallest keys (0,2,4) are gone from the archive; the fold kept
        # their exact count/sum persistently.
        self.assertEqual(rows_of(self.archive),
                         ((6, 'north', 1), (8, 'north', 1), (10, 'north', 1),
                          (12, 'north', 1), (14, 'north', 1)))
        with sqlite3.connect(self.main) as db:
            self.assertEqual(db.execute(
                'SELECT cnt, total FROM retention_bucket WHERE bucket_index=0').fetchone(),
                (3, 3))

    def test_round_invariants_and_monotone_boundary_prefix(self):
        self.split_library(move_stop=16)
        self.begin(stop=16, width=4)  # four buckets [0,4),[4,8),[8,12),[12,16)
        cu = 0
        rounds = 0
        while True:
            result = self.store.advance_retention(2, budget=100000)
            rounds += 1
            self.assertLessEqual(result.removed, result.touched)
            self.assertLessEqual(result.touched, 2)
            self.assertEqual(result.covered_until % 4, 0)
            self.assertGreaterEqual(result.covered_until, cu)
            cu = result.covered_until
            if result.done:
                break
            self.assertLess(rounds, 100)
        self.assertEqual(cu, 16)
        self.assertEqual(rows_of(self.archive), ())
        again = self.store.advance_retention(1, budget=100000)
        self.assertEqual(again, RetentionResult(0, 0, 16, True))
        self.assertEqual(self.store.retention_status(budget=100000),
                         RetentionStatus(16, True))

    def test_resumes_from_a_new_instance_and_processes_across_buckets(self):
        self.split_library(move_stop=16)
        self.begin(stop=16, width=8)
        self.assertEqual(self.store.advance_retention(3, budget=100000).covered_until, 8)
        resumed = MetricStore(self.main)
        result = resumed.advance_retention(256, budget=100000)
        self.assertTrue(result.done)
        self.assertEqual(result.covered_until, 16)
        self.assertEqual(rows_of(self.archive), ())
        with sqlite3.connect(self.main) as db:
            self.assertEqual(db.execute('SELECT SUM(cnt), SUM(total) FROM retention_bucket')
                             .fetchone(), (8, 8))

    def test_budget_exhaustion_rolls_back_the_whole_round(self):
        self.split_library(move_stop=8)  # 4 rows in the single bucket
        self.begin(stop=8, width=8)
        before_status = self.store.retention_status(budget=100000)
        before_arc = rows_of(self.archive)
        before_buckets = dump(self.main, 'retention_bucket', 'bucket_index,source,cnt,total')
        with self.assertRaises(BatchStopped) as caught:
            self.store.advance_retention(4, budget=1)
        self.assertEqual(caught.exception.reason, 'budget exhausted')
        self.assertEqual(self.store.retention_status(budget=100000), before_status)
        self.assertEqual(rows_of(self.archive), before_arc)
        self.assertEqual(dump(self.main, 'retention_bucket',
                              'bucket_index,source,cnt,total'), before_buckets)
        # A funded retry completes the same round.
        result = self.store.advance_retention(4, budget=100000)
        self.assertEqual((result.touched, result.removed, result.covered_until, result.done),
                         (4, 4, 8, True))

    def test_empty_buckets_advance_prefix_and_finish(self):
        MetricStore(self.archive)
        # Move registered over an empty library.
        self.store.begin_move(self.archive, 0, 100)
        self.store.advance_move(256)
        self.begin(sources=['ghost'], start=0, stop=40, width=10)
        result = self.store.advance_retention(8, budget=100000)
        self.assertEqual(result, RetentionResult(0, 0, 40, True))
        self.assertEqual(self.store.retention_status(budget=100000),
                         RetentionStatus(40, True))

    def test_unselected_source_rows_are_never_reclaimed(self):
        self.store.run([Record(t, 'north', 1) for t in range(0, 8, 2)]
                       + [Record(t, 'south', 9) for t in range(0, 8, 2)],
                       budget=1000000)
        self.store.begin_move(self.archive, 0, 8)
        while not self.store.advance_move(256).done:
            pass
        self.begin(sources=['north'], stop=8, width=8)
        while not self.store.advance_retention(256, budget=100000).done:
            pass
        remaining = rows_of(self.archive)
        self.assertNotIn((0, 'north', 1), remaining)
        self.assertIn((0, 'south', 9), remaining)
        self.assertIn((6, 'south', 9), remaining)


class HistoryRulesTests(RetentionFixture):
    def _sealed_prefix_fixture(self):
        """Two 8-wide buckets over [0,16); first round covers B0 only."""
        self.split_library(move_stop=16)
        self.begin(stop=16, width=8)
        first = self.store.advance_retention(1, budget=100000)  # folds north@0
        self.assertEqual(first.covered_until, 8)
        return first

    def test_sealed_write_precedes_duplicate_check_and_keeps_batch_atomic(self):
        self._sealed_prefix_fixture()
        # north@2 still has its raw row and is a duplicate of value 1; the
        # seal rule must win over IntegrityError.
        with self.assertRaises(HistoryUnavailable) as caught:
            self.store.run([Record(2, 'north', 99)], budget=100000)
        self.assertEqual(caught.exception.reason, 'sealed_write')
        self.assertEqual(rows_of(self.archive).count((2, 'north', 1)), 1)
        # A mixed batch: the valid first write rolls back with the sealed one.
        with self.assertRaises(HistoryUnavailable):
            self.store.run([Record(30, 'east', 1), Record(2, 'north', 5)],
                           budget=100000)
        with sqlite3.connect(self.main) as db:
            self.assertIsNone(db.execute(
                "SELECT 1 FROM main.metrics WHERE tick=30 AND source='east'").fetchone())

    def test_writes_outside_covered_prefix_keep_old_rules(self):
        self._sealed_prefix_fixture()
        # A new key exactly at covered_until (the first tick of B1) is not
        # sealed; use an unselected source at that boundary tick.
        self.store.run([Record(8, 'east', 11)], budget=100000)
        self.assertIn((8, 'east', 11), rows_of(self.archive))
        # A new odd tick inside the future bucket B1 is writable.
        self.store.run([Record(11, 'north', 12)], budget=100000)
        self.assertIn((11, 'north', 12), rows_of(self.archive))
        # Unselected source inside the sealed time range is writable; a
        # duplicate there still raises the original IntegrityError.
        self.store.run([Record(1, 'south', 3)], budget=100000)
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.run([Record(1, 'south', 4)], budget=100000)
        # Out of the retention interval entirely stays in the main file.
        self.store.run([Record(40, 'north', 7)], budget=100000)
        self.assertIn((40, 'north', 7), rows_of(self.main))

    def test_totals_interior_is_inexact_but_boundaries_are_exact(self):
        self._sealed_prefix_fixture()
        # since strictly inside covered B0 [0,8): even though the bucket has
        # three raw rows left plus a persistent fold.
        for since in (1, 2, 7):
            with self.assertRaises(HistoryUnavailable) as caught:
                self.store.run([Totals(since)], budget=100000)
            self.assertEqual(caught.exception.reason, 'inexact_totals')
        # since at B0's left boundary merges the fold (north@0) with the
        # remaining B0 rows (2,4,6) and every later reading exactly once.
        totals0 = self.store.run([Totals(0)], budget=100000)[0]
        north = dict((s, (c, sm)) for s, c, sm in totals0)['north']
        self.assertEqual(north, (8, 8))  # 8 original north rows, all value 1
        # since == 8 excludes B0 entirely and reads B1 raw rows (8..14).
        totals8 = self.store.run([Totals(8)], budget=100000)[0]
        self.assertEqual(totals8, (('north', 4, 4),))
        # Outside the retention stop the old merged result is unchanged.
        self.assertEqual(self.store.run([Totals(16)], budget=100000)[0], ())

    def test_totals_sees_prior_writes_in_the_same_batch(self):
        self._sealed_prefix_fixture()
        # B1 write plus a boundary Totals in one batch sees the new row.
        output = self.store.run([Record(9, 'north', 11), Totals(8)], budget=100000)
        self.assertEqual(output[1], (('north', 5, 15),))

    def test_issue_usage_raw_unavailable_matrix_and_no_file(self):
        self._sealed_prefix_fixture()
        blocked = self.root / 'blocked.db'
        with self.assertRaises(HistoryUnavailable) as caught:
            self.store.issue_usage('plant', 'b1', ['north'], 0, 3, blocked,
                                   budget=100000)
        self.assertEqual(caught.exception.reason, 'raw_unavailable')
        self.assertFalse(blocked.exists())
        # Source intersection but a request entirely beyond the prefix is fine
        # (request starting at the covered upper bound).
        ok_boundary = self.root / 'boundary.db'
        self.store.issue_usage('plant', 'b2', ['north'], 8, 10, ok_boundary,
                              budget=100000)
        self.assertEqual(UsageStatement(ok_boundary).rows(), ((8, 'north', 1),))
        # No source intersection: an unselected source in the sealed interval
        # is issued with full raw readings.
        self.store.run([Record(2, 'south', 10)], budget=100000)
        ok_south = self.root / 'south.db'
        self.store.issue_usage('plant', 'b3', ['south'], 0, 8, ok_south,
                                budget=100000)
        self.assertEqual(UsageStatement(ok_south).rows(), ((2, 'south', 10),))
        # The existing destination check still fires before the retention gate.
        with self.assertRaises(ValueError):
            self.store.issue_usage('plant', 'b1', ['north'], 0, 3, ok_boundary,
                                   budget=100000)

    def test_issue_after_completion_blocks_selected_range_but_delivers_rest(self):
        self.split_library(move_stop=16)
        self.begin(stop=16, width=8)
        while not self.store.advance_retention(256, budget=100000).done:
            pass
        blocked = self.root / 'done-blocked.db'
        with self.assertRaises(HistoryUnavailable):
            self.store.issue_usage('plant', 'd1', ['north'], 0, 16, blocked,
                                   budget=100000)
        self.assertFalse(blocked.exists())
        later = self.root / 'later.db'
        self.store.issue_usage('plant', 'd2', ['north'], 16, 20, later,
                                budget=100000)
        self.assertEqual(UsageStatement(later).rows(), ())


class FailureResumeTests(RetentionFixture):
    def test_trigger_error_rolls_back_and_new_instance_finishes(self):
        self.split_library(move_stop=16)
        self.begin(stop=16, width=8)
        self.assertEqual(self.store.advance_retention(1, budget=100000)
                         .covered_until, 8)
        inject_delete_block(self.archive)
        before_main = rows_of(self.main)
        before_arc = rows_of(self.archive)
        before_meta = dump(self.main, 'retention_meta',
                           'start_tick,stop_tick,width,bucket_count,covered_until,done')
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.advance_retention(256, budget=100000)
        self.assertEqual(rows_of(self.main), before_main)
        self.assertEqual(rows_of(self.archive), before_arc)
        self.assertEqual(dump(self.main, 'retention_meta',
                              'start_tick,stop_tick,width,bucket_count,covered_until,done'),
                         before_meta)
        clear_delete_block(self.archive)
        resumed = MetricStore(self.main)
        rounds = 0
        while True:
            result = resumed.advance_retention(32, budget=100000)
            rounds += 1
            self.assertLessEqual(rounds, 1024)
            if result.done:
                break
        self.assertEqual(rows_of(self.archive), ())
        totals = resumed.run([Totals(0)], budget=4096)[0]
        self.assertEqual(totals, (('north', 8, 8),))


class IngestHistoryReplyTests(RetentionFixture):
    def _client(self, sock_path, name):
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.connect(sock_path)
        sock.sendall((json.dumps({'client': name}) + '\n').encode())
        reader = _LineReader(sock)
        self.assertEqual(reader.line(), {'status': 'connected'})
        return sock, reader

    def test_mixed_batch_history_unavailable_reply_and_replay(self):
        self.split_library(move_stop=16)
        self.begin(stop=16, width=8)
        while not self.store.advance_retention(256, budget=100000).done:
            pass
        sock_path = str(self.root / 'ingest.sock')
        service = IngestService(self.main, sock_path, budget=100000)
        self.addCleanup(service.close)
        sock, reader = self._client(sock_path, 'collector')
        self.addCleanup(sock.close)
        frame = {'id': 1, 'ops': [
            {'op': 'record', 'tick': 40, 'source': 'east', 'value': 1},
            {'op': 'record', 'tick': 2, 'source': 'north', 'value': 5}]}
        raw = json.dumps(frame, separators=(',', ':')) + '\n'
        sock.sendall(raw.encode())
        reply = reader.line()
        self.assertEqual(reply, {'id': 1, 'generation': 1,
                                 'status': 'history_unavailable',
                                 'reason': 'sealed_write'})
        self.assertNotIn('results', reply)
        # Whole batch rolled back.
        with sqlite3.connect(self.main) as db:
            self.assertIsNone(db.execute(
                "SELECT 1 FROM main.metrics WHERE tick=40 AND source='east'").fetchone())
        # Identical replay returns the recorded reply without re-execution.
        sock.sendall(raw.encode())
        self.assertEqual(reader.line(), reply)
        # The id is consumed; the next id works and can summarize exactly.
        sock.sendall((json.dumps({'id': 2, 'ops': [
            {'op': 'record', 'tick': 41, 'source': 'east', 'value': 3},
            {'op': 'totals', 'since': 0}]}) + '\n').encode())
        ok = reader.line()
        self.assertEqual(ok['status'], 'ok')
        rows = {r[0]: (r[1], r[2]) for r in ok['results'][1]}
        self.assertEqual(rows['east'], (1, 3))
        self.assertEqual(rows['north'], (8, 8))


class _LineReader:
    def __init__(self, sock):
        self.sock = sock
        self._buf = b''

    def line(self, timeout=10):
        self.sock.settimeout(timeout)
        while b'\n' not in self._buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise ConnectionError('closed')
            self._buf += chunk
        line, self._buf = self._buf.split(b'\n', 1)
        return json.loads(line.decode())


if __name__ == '__main__':
    unittest.main(verbosity=2)
