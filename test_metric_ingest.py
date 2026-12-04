"""Unit tests for the metric_ingest IngestService protocol and reload control."""
import contextlib
import json
import os
import socket
import sqlite3
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from budget_db import MetricStore, Record
from metric_ingest import IngestService


def connect(sock_path):
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.connect(sock_path)
    return sock


def send_line(sock, obj):
    sock.sendall((json.dumps(obj, separators=(',', ':')) + '\n').encode('utf-8'))


def send_raw(sock, data):
    sock.sendall(data if isinstance(data, bytes) else data.encode('utf-8'))


class LineReader:
    """Buffers a socket so one JSON line is returned per call even when
    several replies arrive in the same recv chunk."""

    def __init__(self, sock):
        self.sock = sock
        self._buf = b''

    def line(self, timeout=5):
        self.sock.settimeout(timeout)
        while b'\n' not in self._buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise ConnectionError('connection closed: %r' % self._buf)
            self._buf += chunk
        line, self._buf = self._buf.split(b'\n', 1)
        return json.loads(line.decode('utf-8'))


def recv_line(sock, timeout=5):
    return LineReader(sock).line(timeout)


def maybe_closed(sock):
    sock.settimeout(2)
    try:
        return sock.recv(64) == b''
    except ConnectionError:
        return True
    finally:
        sock.settimeout(None)


def wait_until(predicate, timeout=10):
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError('condition not reached in time')
        time.sleep(0.02)


def make_library(root):
    main_db = root / 'metrics.db'
    archive_db = root / 'archive.db'
    MetricStore(archive_db)
    store = MetricStore(main_db)
    store.run([Record(12, 'north', 2), Record(50, 'north', 4)], budget=100_000)
    store.begin_move(archive_db, 10, 20)
    store.advance_move(256)
    return main_db, archive_db


class ServiceFixture(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.db, self.archive = make_library(self.root)
        self.sock_path = str(self.root / 'ingest.sock')
        self.service = IngestService(self.db, self.sock_path, budget=100_000)
        self.addCleanup(self._cleanup_service)
        self.socks = []

    def _cleanup_service(self):
        for sock in self.socks:
            with contextlib.suppress(OSError):
                sock.close()
        self.service.close()

    def client(self, name):
        sock = connect(self.sock_path)
        self.socks.append(sock)
        send_line(sock, {'client': name})
        self.assertEqual(recv_line(sock), {'status': 'connected'})
        return sock


class ConstructionTests(ServiceFixture):
    def test_socket_path_must_not_exist(self):
        with self.assertRaises(FileExistsError):
            IngestService(self.db, self.sock_path, budget=1000)

    def test_invalid_budget_rejected_including_bools(self):
        other = str(self.root / 'other.sock')
        for bad in (0, -1, 2_000_001, 1.0, True, False, '100', None):
            with self.assertRaises(ValueError):
                IngestService(self.db, other, budget=bad)
            self.assertFalse(Path(other).exists())

    def test_close_is_idempotent_and_removes_socket(self):
        self.service.close()
        self.service.close()
        self.assertFalse(Path(self.sock_path).exists())


class RegistrationTests(ServiceFixture):
    def test_invalid_registrations_close_the_connection(self):
        bad_frames = [
            b'not json\n',
            json.dumps([1, 2]).encode() + b'\n',
            json.dumps({'client': ''}).encode() + b'\n',
            json.dumps({'client': 'bad name!'}).encode() + b'\n',
            json.dumps({'client': 'a' * 17}).encode() + b'\n',
            json.dumps({'client': 'ok', 'extra': 1}).encode() + b'\n',
            json.dumps({'other': 'x'}).encode() + b'\n',
        ]
        for raw in bad_frames:
            sock = connect(self.sock_path)
            sock.sendall(raw)
            self.assertEqual(recv_line(sock), {'status': 'invalid_frame'})
            self.assertTrue(maybe_closed(sock))
            sock.close()

    def test_duplicate_client_name_rejected(self):
        first = self.client('dup')
        second = connect(self.sock_path)
        send_line(second, {'client': 'dup'})
        self.assertEqual(recv_line(second), {'status': 'invalid_frame'})
        self.assertTrue(maybe_closed(second))
        second.close()
        # The first connection is unaffected and still works.
        send_line(first, {'id': 1, 'ops': [{'op': 'totals', 'since': 0}]})
        self.assertEqual(recv_line(first)['status'], 'ok')

    def test_fifth_connection_gets_busy_and_closes(self):
        clients = [self.client('c%d' % i) for i in range(4)]
        fifth = connect(self.sock_path)
        send_raw(fifth, json.dumps({'client': 'fifth'}) + '\n')
        self.assertEqual(recv_line(fifth), {'status': 'busy'})
        self.assertTrue(maybe_closed(fifth))
        fifth.close()
        # A freed slot accepts a new connection again.
        clients[0].close()
        wait_until(lambda: len(self.service.observe()['clients']) == 3)
        replacement = self.client('newcomer')
        replacement.close()


class FrameValidationTests(ServiceFixture):
    def setUp(self):
        super().setUp()
        self.sock = self.client('north')

    def test_frame_without_newline_half_is_retained_then_completes(self):
        frame = json.dumps({'id': 1, 'ops': [{'op': 'totals', 'since': 0}]})
        self.sock.sendall(frame.encode())
        wait_until(lambda: self.service.observe()['clients']['north']['fragment_bytes']
                   == len(frame))
        self.sock.sendall(b'\n')
        reply = recv_line(self.sock)
        self.assertEqual(reply['status'], 'ok')
        self.assertEqual(reply['generation'], 1)

    def test_oversized_unfinished_frame_is_rejected_and_closed(self):
        self.sock.sendall(b'{"id": 1, "ops": [' + b'x' * 4200)  # no newline
        self.assertEqual(recv_line(self.sock), {'status': 'frame_too_large'})
        self.assertTrue(maybe_closed(self.sock))

    def test_frame_just_over_cap_even_with_newline_is_too_large(self):
        frame = json.dumps({'id': 1, 'ops': [{'op': 'totals', 'since': 0}]})
        padding = ' ' * (4096 - len(frame))  # total with newline is 4097
        self.sock.sendall((frame + padding + '\n').encode('utf-8'))
        self.assertEqual(recv_line(self.sock), {'status': 'frame_too_large'})
        self.assertTrue(maybe_closed(self.sock))

    def test_max_sized_frame_is_accepted(self):
        # Pad an otherwise valid totals frame with whitespace before newline.
        base = json.dumps({'id': 1, 'ops': [{'op': 'totals', 'since': 0}]})
        padding = ' ' * (4096 - len(base) - 1)
        frame = (base + padding + '\n').encode('utf-8')
        self.assertEqual(len(frame), 4096)
        self.sock.sendall(frame)
        self.assertEqual(recv_line(self.sock)['status'], 'ok')

    def test_invalid_batch_frames_close_connection(self):
        bad_frames = [
            {'ops': []},                                   # missing id
            {'id': 1},                                     # missing ops
            {'id': True, 'ops': [{'op': 'totals', 'since': 0}]},
            {'id': 0, 'ops': [{'op': 'totals', 'since': 0}]},
            {'id': 1, 'ops': []},                          # empty ops
            {'id': 1, 'ops': [{'op': 'totals', 'since': -1}]},
            {'id': 1, 'ops': [{'op': 'totals', 'since': True}]},
            {'id': 1, 'ops': [{'op': 'record', 'tick': 1,
                               'source': 'north', 'value': True}]},
            {'id': 1, 'ops': [{'op': 'record', 'tick': -1,
                               'source': 'north', 'value': 1}]},
            {'id': 1, 'ops': [{'op': 'record', 'tick': 1,
                               'source': '', 'value': 1}]},
            {'id': 1, 'ops': [{'op': 'mystery'}]},
            {'id': 1, 'ops': [{'op': 'totals', 'since': 0}], 'x': 2},
        ]
        for frame in bad_frames:
            sock = self.client('v%d' % id(frame))
            send_line(sock, frame)
            self.assertEqual(recv_line(sock), {'status': 'invalid_frame'}, frame)
            self.assertTrue(maybe_closed(sock))
            sock.close()

    def test_more_than_sixteen_ops_rejected(self):
        ops = [{'op': 'totals', 'since': 0}] * 17
        sock = self.client('wide')
        send_line(sock, {'id': 1, 'ops': ops})
        self.assertEqual(recv_line(sock), {'status': 'invalid_frame'})
        self.assertTrue(maybe_closed(sock))


class SequenceAndReplayTests(ServiceFixture):
    def setUp(self):
        super().setUp()
        self.sock = self.client('north')
        self.frame1 = {'id': 1,
                       'ops': [{'op': 'record', 'tick': 60,
                                'source': 'north', 'value': 9},
                               {'op': 'totals', 'since': 0}]}
        send_line(self.sock, self.frame1)
        self.reply1 = recv_line(self.sock)
        self.assertEqual(self.reply1['status'], 'ok')

    def test_out_of_sequence_does_not_advance_id(self):
        send_line(self.sock, {'id': 3, 'ops': [{'op': 'totals', 'since': 0}]})
        self.assertEqual(recv_line(self.sock),
                         {'id': 3, 'status': 'out_of_sequence'})
        # The next expected id is still 2.
        send_line(self.sock, {'id': 2, 'ops': [{'op': 'totals', 'since': 0}]})
        self.assertEqual(recv_line(self.sock)['status'], 'ok')

    def test_identical_replay_redelivers_without_reexecuting(self):
        send_line(self.sock, self.frame1)
        replayed = recv_line(self.sock)
        self.assertEqual(replayed, self.reply1)
        # Still expects id 2; replay did not move the sequence.
        send_line(self.sock, {'id': 2, 'ops': [{'op': 'totals', 'since': 0}]})
        self.assertEqual(recv_line(self.sock)['id'], 2)

    def test_same_id_different_frame_is_conflict(self):
        changed = {'id': 1, 'ops': [{'op': 'totals', 'since': 0}]}
        send_line(self.sock, changed)
        self.assertEqual(recv_line(self.sock),
                         {'id': 1, 'status': 'id_conflict'})
        # The recorded reply is still available for replay.
        send_line(self.sock, self.frame1)
        self.assertEqual(recv_line(self.sock), self.reply1)

    def test_expired_id_after_history_eviction(self):
        # Run five batches; only the last four accepted ids are retained.
        replies = {1: self.reply1}
        for batch_id in range(2, 6):
            frame = {'id': batch_id,
                     'ops': [{'op': 'record', 'tick': 100 + batch_id,
                              'source': 'north', 'value': 1}]}
            send_line(self.sock, frame)
            replies[batch_id] = recv_line(self.sock)
        send_line(self.sock, {'id': 1, 'ops': [{'op': 'totals', 'since': 0}]})
        self.assertEqual(recv_line(self.sock),
                         {'id': 1, 'status': 'expired_id'})
        # id 2..5 still replay within the four-deep window.
        frame2 = {'id': 2,
                  'ops': [{'op': 'record', 'tick': 102,
                           'source': 'north', 'value': 1}]}
        send_line(self.sock, frame2)
        self.assertEqual(recv_line(self.sock), replies[2])


class ReloadTests(ServiceFixture):
    def test_successful_switch_retires_and_reaps_old_worker(self):
        sock = self.client('north')
        send_line(sock, {'id': 1, 'ops': [{'op': 'totals', 'since': 0}]})
        self.assertEqual(recv_line(sock)['generation'], 1)
        old_pid = self.service.observe()['worker_pid']
        result = self.service.reload(budget=2048)
        self.assertEqual(result['status'], 'switched')
        self.assertEqual(result['generation'], 2)
        self.assertEqual(result['retired_pid'], old_pid)
        self.assertNotEqual(result['worker_pid'], old_pid)
        self._assert_process_gone(old_pid)
        observed = self.service.observe()
        self.assertEqual(observed['generation'], 2)
        self.assertEqual(observed['worker_pid'], result['worker_pid'])
        send_line(sock, {'id': 2, 'ops': [{'op': 'totals', 'since': 0}]})
        self.assertEqual(recv_line(sock)['generation'], 2)

    def test_reload_invalid_budget_raises(self):
        for bad in (0, 2_000_001, True, 5.0):
            with self.assertRaises(ValueError):
                self.service.reload(budget=bad)

    def test_trial_exit_reports_73_and_keeps_generation(self):
        sock = self.client('north')
        send_line(sock, {'id': 1, 'ops': [
            {'op': 'record', 'tick': 61, 'source': 'north', 'value': 3}]})
        reply = recv_line(sock)
        gen1_pid = self.service.observe()['worker_pid']
        result = self.service.reload(budget=512, trial_exit=True)
        self.assertEqual(result['status'], 'candidate_exit')
        self.assertEqual(result['exit_code'], 73)
        self.assertEqual(result['generation'], 1)
        self._assert_process_gone(result['candidate_pid'])
        observed = self.service.observe()
        self.assertEqual(observed['generation'], 1)
        self.assertEqual(observed['worker_pid'], gen1_pid)
        # The original connection keeps working on the original generation.
        send_line(sock, {'id': 2, 'ops': [{'op': 'totals', 'since': 0}]})
        next_reply = recv_line(sock)
        self.assertEqual(next_reply['generation'], 1)
        self.assertEqual(next_reply['status'], 'ok')

    def test_reload_can_be_retried_after_candidate_exit(self):
        first = self.service.reload(budget=512, trial_exit=True)
        self.assertEqual(first['status'], 'candidate_exit')
        switched = self.service.reload(budget=2048)
        self.assertEqual(switched['status'], 'switched')
        self.assertEqual(switched['generation'], 2)

    def test_half_frame_completed_after_switch_runs_on_new_generation(self):
        sock = self.client('north')
        frame = {'id': 1, 'ops': [{'op': 'totals', 'since': 0}]}
        raw = json.dumps(frame) + '\n'
        sock.sendall(raw[:20].encode())
        wait_until(lambda: self.service.observe()['clients']['north']['fragment_bytes']
                   == 20)
        self.service.reload(budget=2048)
        sock.sendall(raw[20:].encode())
        reply = recv_line(sock)
        self.assertEqual(reply['generation'], 2)
        self.assertEqual(reply['status'], 'ok')

    def test_held_reply_survives_switch_and_is_delivered_in_order(self):
        sock = self.client('north')
        self.service.hold_reply('north', 1)
        frame1 = {'id': 1, 'ops': [
            {'op': 'record', 'tick': 62, 'source': 'north', 'value': 8}]}
        send_line(sock, frame1)
        wait_until(lambda: self.service.observe()['clients']['north']['held_id'] == 1)
        switched = self.service.reload(budget=2048)
        self.assertEqual(switched['generation'], 2)
        # Still held across the switch; nothing has been sent on the wire.
        self.assertEqual(self.service.observe()['clients']['north']['held_id'], 1)
        self.service.release_reply('north', 1)
        reply = recv_line(sock)
        self.assertEqual(reply['generation'], 1)
        self.assertEqual(reply['status'], 'ok')
        send_line(sock, {'id': 2, 'ops': [{'op': 'totals', 'since': 0}]})
        self.assertEqual(recv_line(sock)['generation'], 2)

    def test_budget_exhausted_rolls_back_and_keeps_the_id(self):
        sock = self.client('north')
        switched = self.service.reload(budget=2)
        self.assertEqual(switched['generation'], 2)
        frame = {'id': 1, 'ops': [
            {'op': 'record', 'tick': 63, 'source': 'north', 'value': 1},
            {'op': 'record', 'tick': 64, 'source': 'north', 'value': 1},
            {'op': 'totals', 'since': 0}]}
        send_line(sock, frame)
        reply = recv_line(sock)
        self.assertEqual(reply['status'], 'budget_exhausted')
        self.assertIn('completed', reply)
        self.assertEqual(reply['callbacks'], 2)
        self.assertNotIn('results', reply)
        with sqlite3.connect(self.db) as db:
            self.assertIsNone(db.execute(
                'SELECT 1 FROM metrics WHERE tick = 63').fetchone())
        # The failed batch consumed id 1; the next frame uses id 2. Give the
        # next generation enough budget for a short write.
        self.service.reload(budget=100_000)
        send_line(sock, {'id': 2,
                         'ops': [{'op': 'record', 'tick': 65,
                                  'source': 'north', 'value': 1}]})
        self.assertEqual(recv_line(sock)['status'], 'ok')

    def test_sqlite_integrity_error_keeps_its_type(self):
        sock = self.client('north')
        # tick 50 / north already exists in the hot library.
        send_line(sock, {'id': 1, 'ops': [
            {'op': 'record', 'tick': 50, 'source': 'north', 'value': 99}]})
        reply = recv_line(sock)
        self.assertEqual(reply['status'], 'sqlite_error')
        self.assertEqual(reply['error_type'], 'IntegrityError')

    def test_hold_for_unknown_client_raises(self):
        with self.assertRaises(ValueError):
            self.service.hold_reply('ghost', 1)

    def test_replay_while_original_result_is_in_flight_delivers_same_reply(self):
        sock = self.client('north')
        reader = LineReader(sock)
        self.service.hold_reply('north', 1)
        frame = {'id': 1, 'ops': [
            {'op': 'record', 'tick': 71, 'source': 'north', 'value': 4}]}
        send_line(sock, frame)
        wait_until(lambda: self.service.observe()['clients']['north']['held_id'] == 1)
        # Re-send the identical frame before any reply byte has gone out.
        send_line(sock, frame)
        self.service.release_reply('north', 1)
        first = reader.line()
        second = reader.line()
        self.assertEqual(first['status'], 'ok')
        self.assertEqual(first, second)
        # Only one record was written: replay never re-executed.
        with sqlite3.connect(self.db) as db:
            count = db.execute(
                'SELECT COUNT(*) FROM metrics WHERE tick = 71').fetchone()[0]
        self.assertEqual(count, 1)

    def test_candidate_that_cannot_open_archive_exits_without_switch(self):
        # Hide the registered archive: the candidate probe must fail to open
        # the logical library, while the already-running generation continues.
        hidden = self.root / 'archive.hidden'
        os.rename(self.archive, hidden)
        gen_before = self.service.observe()['generation']
        result = self.service.reload(budget=2048)
        self.assertEqual(result['status'], 'candidate_exit')
        self.assertEqual(result['generation'], gen_before)
        self.assertNotEqual(result['exit_code'], 0)
        os.rename(hidden, self.archive)
        # A later retry with the archive present succeeds.
        switched = self.service.reload(budget=2048)
        self.assertEqual(switched['status'], 'switched')
        self.assertEqual(switched['generation'], gen_before + 1)

    def test_second_reload_while_one_runs_is_serialized(self):
        # Both reloads are issued from one control thread in sequence; the
        # second must observe the generation the first produced.
        first = self.service.reload(budget=2048)
        second = self.service.reload(budget=4096)
        self.assertEqual(first['generation'] + 1, second['generation'])

    @staticmethod
    def _assert_process_gone(pid):
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return
        except PermissionError:
            return
        raise AssertionError('process %d still exists' % pid)


class MultiConnectionTests(ServiceFixture):
    def test_independent_connection_sequences_are_separate(self):
        a = self.client('aaa')
        b = self.client('bbb')
        send_line(a, {'id': 1, 'ops': [{'op': 'totals', 'since': 0}]})
        send_line(b, {'id': 1, 'ops': [{'op': 'totals', 'since': 0}]})
        reply_a = recv_line(a)
        reply_b = recv_line(b)
        self.assertEqual(reply_a['id'], 1)
        self.assertEqual(reply_b['id'], 1)
        self.assertEqual(reply_a['generation'], reply_b['generation'])

    def test_half_frame_on_disconnect_is_discarded(self):
        sock = self.client('ephemeral')
        sock.sendall(b'{"id": 1, "ops":')  # never completed
        wait_until(lambda: self.service.observe()['clients']['ephemeral']['fragment_bytes'] > 0)
        sock.close()
        wait_until(lambda: 'ephemeral' not in self.service.observe()['clients'])
        # The name can be registered again and the library is untouched.
        again = self.client('ephemeral')
        send_line(again, {'id': 1, 'ops': [{'op': 'totals', 'since': 0}]})
        self.assertEqual(recv_line(again)['status'], 'ok')


if __name__ == '__main__':
    unittest.main()
