"""End-to-end acceptance drill for bucketed retention and history rules.

Runs the scenario from the task brief entirely through public entries:

  Phase A-F: an 8,192-row archived north fixture over a completed
  [0, 32768) cold move; begin_retention(['north'], 0, 16384, 8192); the
  limit=32/budget=16000 first round; the north@1 sealed-write probe; the
  north@8193 backfill and the [8192, 8194) statement/Totals checks; the
  Totals(1) -> inexact_totals transition while Totals(0)/Totals(8192) stay
  exact; north raw issuance refused while the south probe source is issued;
  a pre-retirement statement settled offline without the metric files;
  an injected archive DELETE trigger causing a real IntegrityError with full
  rollback comparison; a one-round independent-process advance; a
  budget=1 no-change check; a fresh instance driving to completion within
  1024 successful rounds; final exact Totals(0) under budget=4096; archive
  reclamation counts; south probe samples/acknowledgement; the stop-boundary
  raw request; the still-empty advance_move and the MetricScheduler ban.

  Phase G: an IngestService connection opened before bulk seeding; a mixed
  batch whose first write commits nowhere because the retired north key is
  sealed; the exact history_unavailable reply; a normal worker generation
  switch; identical-frame replay returning the first reply across
  generations; a new-id valid write plus an exact same-batch Totals(0).

Run: python3 -I retention_acceptance.py
"""
import json
import os
import shutil
import socket
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from tempfile import TemporaryDirectory

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from budget_db import (BatchStopped, HistoryUnavailable, MetricScheduler,
                       MetricStore, Record, Totals, UsageLedger,
                       UsageStatement)
from metric_ingest import IngestService

PROJECT = Path(__file__).resolve().parent
ORIGIN = 'plant-A'


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------

def rows_of(path):
    with sqlite3.connect(path) as db:
        return tuple(sorted(db.execute('SELECT tick, source, value FROM metrics')))


def table_dump(path, table, columns):
    with sqlite3.connect(path) as db:
        return tuple(sorted(db.execute(
            'SELECT %s FROM %s' % (columns, table)).fetchall()))


def key_exists(path, tick, source):
    with sqlite3.connect(path) as db:
        return db.execute('SELECT 1 FROM metrics WHERE tick=? AND source=?',
                          (tick, source)).fetchone() is not None


def inject_delete_block(archive_path, source='north'):
    with sqlite3.connect(archive_path) as db:
        db.execute(
            "CREATE TRIGGER IF NOT EXISTS block_retention_delete BEFORE DELETE ON metrics "
            "WHEN OLD.source = '%s' "
            "BEGIN SELECT RAISE(ABORT, 'injected retention delete block'); END" % source)
        db.commit()


def clear_delete_block(archive_path):
    with sqlite3.connect(archive_path) as db:
        db.execute('DROP TRIGGER IF EXISTS block_retention_delete')
        db.commit()


class LineReader:
    def __init__(self, sock):
        self.sock = sock
        self._buf = b''

    def line(self, timeout=10):
        self.sock.settimeout(timeout)
        while b'\n' not in self._buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise ConnectionError('socket closed: %r' % self._buf)
            self._buf += chunk
        line, self._buf = self._buf.split(b'\n', 1)
        return json.loads(line.decode('utf-8'))


def connect_sock(path):
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.connect(path)
    return sock


def send_line(sock, obj):
    sock.sendall((json.dumps(obj, separators=(',', ':')) + '\n').encode('utf-8'))


def wait_until(predicate, timeout=15):
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError('condition not reached in time')
        time.sleep(0.02)


def independent_totals(inputs, since):
    accum = {}
    for (tick, source), value in inputs.items():
        if tick >= since:
            count, total = accum.get(source, (0, 0))
            accum[source] = (count + 1, total + value)
    return tuple((source, count, total) for source, (count, total)
                 in sorted(accum.items()))


def check_totals(store, inputs, since, *, budget=1_000_000, label=''):
    actual = store.run([Totals(since)], budget=budget)[0]
    expected = independent_totals(inputs, since)
    print('  Totals(%d)%s -> %s' % (since, (' ' + label) if label else '', actual))
    assert actual == expected, 'Totals(%d) mismatch: %r != independent %r' % (since, actual, expected)
    return actual


# ---------------------------------------------------------------------------
# Phase A-F: the 8,192-row retention fixture
# ---------------------------------------------------------------------------

def run_main_fixture():
    print('\n=== Phase A-F: bucketed retention on the 8,192-row north archive ===')
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        main_db = root / 'metrics.db'
        archive_db = root / 'archive.db'
        stmt_dir = root / 'statements'
        stmt_dir.mkdir()

        MetricStore(archive_db)
        store = MetricStore(main_db)

        # Independent cumulative input ledger for exact-summary checks.
        inputs = {}

        # 8,192 north readings at even ticks in [0, 16384), each value 1.
        north_even = [Record(t, 'north', 1) for t in range(0, 16384, 2)]
        store.run(north_even, budget=50_000_000)
        for rec in north_even:
            inputs[(rec.tick, rec.source)] = rec.value
        # One reading at the retention stop 16384 (archive after the move)
        # and one at the cold-move stop 32768 (stays in the original DB).
        store.run([Record(16384, 'north', 17), Record(32768, 'north', 19)],
                  budget=100_000)
        inputs[(16384, 'north')] = 17
        inputs[(32768, 'north')] = 19

        store.begin_move(archive_db, 0, 32768)
        # The enabled monitoring probe is south, with samples at raw ticks 2/4.
        store.enable_alerts('south', threshold=10, max_gap=4, min_span=2)
        store.run([Record(2, 'south', 10), Record(4, 'south', 10)], budget=100_000)
        inputs[(2, 'south')] = 10
        inputs[(4, 'south')] = 10

        move_rounds = 0
        while not store.advance_move(256).done:
            move_rounds += 1
        print('cold move finished in %d advance_move rounds; archive north rows=%d'
              % (move_rounds, len(rows_of(archive_db))))

        # A statement issued BEFORE retention is self-contained and signable
        # later without the metric library.
        old_stmt = stmt_dir / 'old-pre-retirement.db'
        store.issue_usage(ORIGIN, 'old0008', ['north'], 0, 8, old_stmt,
                          budget=1_000_000)
        print('pre-retirement statement [0,8) north rows:',
              UsageStatement(old_stmt).rows())

        # --- begin retention: two 8192-wide buckets -----------------------
        assert store.begin_retention(['north'], 0, 16384, 8192,
                                      budget=100_000) is None
        status0 = store.retention_status(budget=100_000)
        print('retention status after begin:', status0)
        assert status0.covered_until == 0 and status0.done is False

        # Before any reclamation, interior Totals is still exactly precise.
        check_totals(store, inputs, 1, label='before first advance')

        # --- First prescribed round: limit=32, budget=16000 ----------------
        first = store.advance_retention(32, budget=16_000)
        print('first advance_retention(32, budget=16000):', first)
        assert first.touched == 32 and first.removed == 32
        assert first.covered_until == 8192 and first.done is False
        assert 0 <= first.removed <= first.touched <= 32
        successful_rounds = 1
        cumulative_removed = first.removed

        # --- north@1 backfill probe: decided by the actual prefix --------
        north_at_1 = None
        try:
            store.run([Record(1, 'north', 7)], budget=100_000)
            north_at_1 = 7
            inputs[(1, 'north')] = 7
            print('north@1=7 ACCEPTED (covered_until=%d); final totals must include it'
                  % first.covered_until)
        except HistoryUnavailable as error:
            north_at_1 = error.reason
            print('north@1=7 -> HistoryUnavailable(reason=%s) '
                  '(covered_until=%d; raw rows may still be present)'
                  % (error.reason, first.covered_until))
            assert error.reason == 'sealed_write'

        # --- The later bucket [8192,16384) is still open: @8193 ---------
        store.run([Record(8193, 'north', 11)], budget=100_000)
        inputs[(8193, 'north')] = 11
        boundary_stmt = stmt_dir / 'boundary-8192.db'
        store.issue_usage(ORIGIN, 'boundary8192', ['north'], 8192, 8194,
                          boundary_stmt, budget=1_000_000)
        boundary_rows = UsageStatement(boundary_stmt).rows()
        print('issue_usage north [8192,8194):', boundary_rows)
        assert boundary_rows == ((8192, 'north', 1), (8193, 'north', 11))
        totals_8192 = check_totals(store, inputs, 8192, label='after @8193 backfill')
        assert dict((s, (c, sm)) for s, c, sm in totals_8192)['north'] == (4099, 4143)

        # Checkpoint exact full-library summary against independent input.
        check_totals(store, inputs, 0, label='checkpoint after first round')

        # --- The prefix now covers [0,8192): Totals(1) is inexact ---------
        try:
            store.run([Totals(1)], budget=100_000)
            raise AssertionError('Totals(1) should be inexact after the prefix advances')
        except HistoryUnavailable as error:
            print('Totals(1) -> HistoryUnavailable(reason=%s)' % error.reason)
            assert error.reason == 'inexact_totals'
        # Boundary starts stay exact.
        check_totals(store, inputs, 0, label='while Totals(1) is inexact')
        check_totals(store, inputs, 8192, label='while Totals(1) is inexact')

        # --- Issuance decisions for the same [0,3) request ----------------
        north_blocked = stmt_dir / 'north-0-3.db'
        try:
            store.issue_usage(ORIGIN, 'north03', ['north'], 0, 3, north_blocked,
                              budget=1_000_000)
            raise AssertionError('north [0,3) must be refused')
        except HistoryUnavailable as error:
            print('issue_usage north [0,3) -> HistoryUnavailable(reason=%s); '
                  'target file exists: %s' % (error.reason, north_blocked.exists()))
            assert error.reason == 'raw_unavailable'
        assert not north_blocked.exists()

        south_stmt = stmt_dir / 'south-0-3.db'
        store.issue_usage(ORIGIN, 'south03', ['south'], 0, 3, south_stmt,
                          budget=1_000_000)
        south_rows = UsageStatement(south_stmt).rows()
        print('issue_usage south [0,3) (unselected probe source):', south_rows)
        assert south_rows == ((2, 'south', 10),)

        # A request starting exactly at the current covered upper bound is
        # delivered as raw readings (already shown for [8192,8194)).

        # --- The old statement is signed by finance without the metric DB -
        hidden = root / 'hidden'
        hidden.mkdir()
        shutil.move(str(main_db), str(hidden / main_db.name))
        shutil.move(str(archive_db), str(hidden / archive_db.name))
        ledger_path = root / 'finance.db'
        ledger = UsageLedger(ledger_path, ORIGIN, period_size=100)
        ledger.grant('north', 0, 100)
        sid, changes = ledger.settle(UsageStatement(old_stmt), budget=1_000_000)
        print('old pre-retirement statement settled with both metric files '
              'moved away: sid=%r changes=%s receipt=%s'
              % (sid, changes, UsageStatement(old_stmt).receipt() is not None))
        assert sid == 'old0008'
        shutil.move(str(hidden / main_db.name), str(main_db))
        shutil.move(str(hidden / archive_db.name), str(archive_db))

        # --- Phase E: injected DELETE trigger causes a real IntegrityError -
        inject_delete_block(archive_db, 'north')
        before_main = rows_of(main_db)
        before_arc = rows_of(archive_db)
        before_meta = table_dump(main_db, 'retention_meta',
                                 'start_tick,stop_tick,width,bucket_count,'
                                 'covered_until,done')
        before_bucket = table_dump(main_db, 'retention_bucket',
                                   'bucket_index,source,cnt,total')
        before_state = table_dump(main_db, 'retention_bucket_state',
                                  'bucket_index,started,exact')
        before_status = store.retention_status(budget=100_000)

        failure = None
        while True:
            try:
                result = store.advance_retention(32, budget=100_000)
            except sqlite3.IntegrityError as error:
                failure = error
                print('advance under delete trigger -> sqlite3.IntegrityError: %s'
                      % error)
                break
            print('  round under trigger (unexpected success):', result)
            if result.done:
                break
        assert failure is not None and 'injected retention delete block' in str(failure)

        # The failed call changed neither database's raw keys nor the
        # persisted retention state.
        assert rows_of(main_db) == before_main
        assert rows_of(archive_db) == before_arc
        assert table_dump(main_db, 'retention_meta',
                           'start_tick,stop_tick,width,bucket_count,covered_until,done') == before_meta
        assert table_dump(main_db, 'retention_bucket',
                           'bucket_index,source,cnt,total') == before_bucket
        assert table_dump(main_db, 'retention_bucket_state',
                           'bucket_index,started,exact') == before_state
        after_status = store.retention_status(budget=100_000)
        assert after_status == before_status
        check_totals(store, inputs, 0, label='after failed trigger round')
        print('failed round rolled back completely: keys, retention state and '
              'logical totals match the pre-call checkpoint')

        # Clear the fault and run exactly one round in ANOTHER process.
        clear_delete_block(archive_db)
        proc = subprocess.run(
            [sys.executable, '-I', str(PROJECT / 'retention_step_worker.py'),
             str(main_db), '32', '100000'],
            capture_output=True, text=True, cwd=str(PROJECT))
        print('independent-process round exit code:', proc.returncode)
        if proc.returncode != 0:
            print(proc.stdout)
            print(proc.stderr)
            raise AssertionError('subprocess retention step failed')
        sub_result = json.loads(proc.stdout.strip().splitlines()[-1])
        print('independent-process round result:', sub_result)
        assert sub_result['touched'] == 32 and sub_result['removed'] == 32
        assert sub_result['covered_until'] == 8192 and sub_result['done'] is False
        cumulative_removed += sub_result['removed']
        successful_rounds += 1

        # budget=1 with work pending must abort and leave every byte of state.
        snap_status = MetricStore(main_db).retention_status(budget=100_000)
        snap_arc_count = len(rows_of(archive_db))
        snap_meta = table_dump(main_db, 'retention_meta', 'covered_until,done')
        try:
            MetricStore(main_db).advance_retention(32, budget=1)
            raise AssertionError('budget=1 advance must raise BatchStopped')
        except BatchStopped as error:
            print('budget=1 pending advance -> BatchStopped(reason=%r, callbacks=%d); '
                  'state unchanged' % (error.reason, error.callbacks))
            assert error.reason == 'budget exhausted'
        assert MetricStore(main_db).retention_status(budget=100_000) == snap_status
        assert len(rows_of(archive_db)) == snap_arc_count
        assert table_dump(main_db, 'retention_meta', 'covered_until,done') == snap_meta

        # --- A brand-new instance drives the fixture to completion ---------
        resumed = MetricStore(main_db)
        last = None
        while True:
            result = resumed.advance_retention(32, budget=100_000)
            successful_rounds += 1
            cumulative_removed += result.removed
            assert 0 <= result.removed <= result.touched <= 32
            assert result.covered_until % 8192 == 0
            assert 0 <= result.covered_until <= 16384
            if successful_rounds <= 5 or result.done:
                print('  resumed round #%d: %s' % (successful_rounds, result))
            last = result
            if result.done:
                break
        print('retention finished; total successful advance rounds on this fixture: %d '
              '(bound 1024); cumulative removed rows: %d'
              % (successful_rounds, cumulative_removed))
        assert successful_rounds <= 1024
        assert last.covered_until == 16384 and last.done is True
        # 8,192 original rows plus every accepted selected-source backfill.
        accepted_backfills = 1 + (1 if north_at_1 == 7 else 0)  # @8193 always; @1 if accepted
        assert cumulative_removed == 8192 + accepted_backfills, (
            cumulative_removed, 8192 + accepted_backfills)

        # A further advance is a stable no-op.
        assert resumed.advance_retention(32, budget=100_000) == \
            type(last)(0, 0, 16384, True)

        # --- Phase F: final exact summary under budget=4096 ----------------
        final_totals = check_totals(resumed, inputs, 0, budget=4096,
                                    label='final budget=4096')
        north_final = dict((s, (c, sm)) for s, c, sm in final_totals)['north']
        print('final north Totals(0): count=%d sum=%d (uncompressed semantics)'
              % north_final)
        expected_north = dict((s, (c, sm)) for s, c, sm in independent_totals(inputs, 0))['north']
        assert north_final == expected_north
        assert north_final[0] == 8195 + (1 if north_at_1 == 7 else 0)

        with sqlite3.connect(archive_db) as db:
            reclaimed_range = db.execute(
                "SELECT COUNT(*) FROM metrics WHERE source='north' "
                'AND tick >= 0 AND tick < 16384').fetchone()[0]
            south_rows = db.execute(
                "SELECT tick, value FROM metrics WHERE source='south' ORDER BY tick").fetchall()
            north_stop = db.execute(
                "SELECT value FROM metrics WHERE tick=16384 AND source='north'").fetchone()
        with sqlite3.connect(main_db) as db:
            north_main_edge = db.execute(
                "SELECT value FROM metrics WHERE tick=32768 AND source='north'").fetchone()
        print('archive north rows remaining in [0,16384):', reclaimed_range)
        assert reclaimed_range == 0
        assert south_rows == [(2, 10), (4, 10)]
        assert north_stop == (17,) and north_main_edge == (19,)

        # The probe's event samples, acknowledgement and alarm read from the
        # untouched retained-origin keys.
        samples = resumed.event_samples(0, 100, budget=100_000)
        print('south event_samples(0,100):', samples)
        assert samples == ((2, 2, 10), (4, 4, 10))
        assert resumed.acknowledge(2, budget=100_000) is None
        windows = resumed.alarm_windows(0, 100, budget=100_000)
        print('south alarm_windows after acknowledging @2:', windows)

        # Selected source at the final retirement upper bound is delivered raw.
        upper_stmt = stmt_dir / 'upper-16384.db'
        resumed.issue_usage(ORIGIN, 'upper16384', ['north'], 16384, 16385,
                            upper_stmt, budget=100_000)
        upper_rows = UsageStatement(upper_stmt).rows()
        print('issue_usage north at stop boundary [16384,16385):', upper_rows)
        assert upper_rows == ((16384, 'north', 17),)

        # The completed layout still reports no move-pending keys and the
        # original database still rejects new MetricScheduler instances.
        move_after = resumed.advance_move(256)
        print('advance_move after retention:', move_after)
        assert move_after.touched == 0 and move_after.done is True
        try:
            MetricScheduler(main_db, {'a': 100})
            raise AssertionError('MetricScheduler must refuse a registered original')
        except ValueError:
            print('MetricScheduler on the registered original still rejected: OK')

    print('PHASE A-F ACCEPTANCE OK')


# ---------------------------------------------------------------------------
# Phase G: IngestService connection held across bulk load and retirement
# ---------------------------------------------------------------------------

def run_ingest_fixture():
    print('\n=== Phase G: IngestService mixed batch, replay and generation switch ===')
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        main_db = root / 'metrics.db'
        archive_db = root / 'archive.db'
        sock_path = str(root / 'ingest.sock')

        MetricStore(archive_db)
        store = MetricStore(main_db)
        store.begin_move(archive_db, 0, 24576)

        # The service (and its generation-1 worker) is up BEFORE bulk data.
        service = IngestService(main_db, sock_path, budget=100_000)
        reader_sock = connect_sock(sock_path)
        reader = LineReader(reader_sock)
        try:
            send_line(reader_sock, {'client': 'collector'})
            connected = reader.line()
            print('collector registration reply:', connected)
            assert connected == {'status': 'connected'}

            # Bulk north history inside the future retention interval.
            north_rows = [Record(t, 'north', 1) for t in range(0, 8192, 2)]
            store.run(north_rows, budget=50_000_000)
            while not store.advance_move(256).done:
                pass
            store.begin_retention(['north'], 0, 8192, 8192, budget=100_000)
            while not store.advance_retention(256, budget=100_000).done:
                pass
            with sqlite3.connect(archive_db) as db:
                arc_range = db.execute(
                    "SELECT COUNT(*) FROM metrics WHERE source='north' AND tick<8192"
                ).fetchone()[0]
            print('retention [0,8192) complete; archive north range rows:', arc_range)

            # Mixed batch, operation order: a valid out-of-range main write
            # first, then a sealed retired north key.
            frame1 = {'id': 1, 'ops': [
                {'op': 'record', 'tick': 30000, 'source': 'east', 'value': 1},
                {'op': 'record', 'tick': 100, 'source': 'north', 'value': 5},
            ]}
            raw_frame1 = json.dumps(frame1, separators=(',', ':')) + '\n'
            reader_sock.sendall(raw_frame1.encode('utf-8'))
            reply1 = reader.line()
            print('mixed batch actual error reply:', reply1)
            assert reply1 == {'id': 1, 'generation': 1,
                              'status': 'history_unavailable',
                              'reason': 'sealed_write'}, reply1
            assert 'results' not in reply1
            # The first operation was rolled back with the whole batch.
            assert not key_exists(main_db, 30000, 'east')
            assert not key_exists(archive_db, 100, 'north')
            print('mixed batch rolled back: east@30000 absent from main, '
                  'north@100 absent from archive')

            # Normal worker generation replacement.
            switched = service.reload(budget=100_000)
            print('reload result:', switched['status'],
                  'generation', switched['generation'])
            assert switched['status'] == 'switched'
            assert switched['generation'] == 2

            # Resend the identical original frame on the same connection:
            # the first reply is redelivered from connection history even
            # though the worker generation changed.
            reader_sock.sendall(raw_frame1.encode('utf-8'))
            replay = reader.line()
            print('identical-frame replay after reload:', replay)
            assert replay == reply1

            # New id on the new generation: one valid out-of-range write and
            # a precise Totals(0) in the same committed batch.
            frame2 = {'id': 2, 'ops': [
                {'op': 'record', 'tick': 30001, 'source': 'east', 'value': 3},
                {'op': 'totals', 'since': 0},
            ]}
            send_line(reader_sock, frame2)
            reply2 = reader.line()
            print('new-id batch reply:', reply2)
            assert reply2['id'] == 2 and reply2['generation'] == 2
            assert reply2['status'] == 'ok', reply2
            rows = {row[0]: (row[1], row[2]) for row in reply2['results'][1]}
            print('same-batch Totals(0) map:', rows)
            assert rows['east'] == (1, 3)
            assert rows['north'] == (4096, 4096)
            assert key_exists(main_db, 30001, 'east')
            assert not key_exists(main_db, 30000, 'east')
            # The failed sealed write never changed the retired summary.
            with sqlite3.connect(main_db) as db:
                bucket = db.execute(
                    'SELECT cnt, total FROM retention_bucket WHERE source=?',
                    ('north',)).fetchone()
            print('persistent north bucket summary after all batches:', bucket)
            assert bucket == (4096, 4096)
        finally:
            reader_sock.close()
            service.close()
            assert not Path(sock_path).exists()

    print('PHASE G ACCEPTANCE OK')


def main():
    run_main_fixture()
    run_ingest_fixture()
    print('\nRETENTION ACCEPTANCE OK')


if __name__ == '__main__':
    main()
