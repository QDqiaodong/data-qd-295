# Interruptible SQLite metric batches

Use `MetricStore.run(operations, budget=..., cancel=...)` to record metrics and query grouped counts and sums in one database transaction. Operations are typed `Record(tick, source, value)` and `Totals(since)` inputs. Queries in a batch see the batch's writes. The caller receives the ordered results only after commit.

The budget counts SQLite VM progress callbacks during statements and result retrieval. Running past that budget or setting the optional cancellation `Event` stops the batch and rolls back earlier writes. `BatchStopped` reports the reason, completed operations and consumed callbacks. SQLite errors such as duplicate keys also roll back the transaction and retain their own error type. Lock acquisition and transaction control are outside the callback budget. Callback counts vary with SQLite versions and query plans. Batch inputs and results are buffered in process memory.

## Scheduling tenants with `MetricScheduler`

`MetricScheduler(path, credits, quantum=...)` shares one database between up to 8 named tenants, each with its own credit balance (at most 2,000,000 callbacks) and FIFO queue. `submit(tenant, operations, cancel=...)` appends a batch and returns its increasing batch id; `step()` advances at most one tenant's head batch for a round capped at `min(quantum, balance)` callbacks, rotating through tenants in ascending name order, and reports the round as a `StepResult` (`tenant`, `job_id`, `status`, `used`, `remaining`, `completed`, `results`, `error`). `add_credit(tenant, amount)` tops a balance up; `close()` abandons unfinished batches.

A pure-read batch (a single `Totals`) needs a full quantum to start or continue. It pauses at the round cap (`status='paused'`, `used == quantum`) and keeps its progress: its summary stays fixed to the committed snapshot from its first execution, so rows committed later — even with earlier ticks — stay invisible, while writes queued before that first execution are seen. Top the tenant up and call `step()` again to resume where it stopped. A batch containing `Record` writes needs only a positive balance to start, runs in a single round, and rolls back entirely when the cap interrupts it (`status='budget_exhausted'`); resubmit it to retry. Cancelled batches (`status='cancelled'`) and SQLite failures (`status='sqlite_error'`, with the original error in `error`) also roll back and leave the queue. Between rounds the same file remains fully usable through `MetricStore.run`.

```python
from pathlib import Path
from tempfile import TemporaryDirectory

from budget_db import MetricScheduler, MetricStore, Record, Totals

with TemporaryDirectory() as tmp:
    path = Path(tmp) / 'metrics.db'
    MetricStore(path).run([Record(tick, 'sensor', 1) for tick in range(256)], budget=100_000)

    scheduler = MetricScheduler(path, {'archive': 128, 'live': 10}, quantum=128)
    scheduler.submit('archive', [Totals(0)])               # long grouped summary
    scheduler.submit('live', [Record(256, 'sensor', 5)])   # short foreground write

    outcome = scheduler.step()
    while outcome is not None:
        if outcome.status == 'paused':
            # Read sliced off at the round cap: top up so it can continue.
            scheduler.add_credit(outcome.tenant, 128)
        elif outcome.status == 'budget_exhausted':
            # Write batch rolled back: fund a retry and resubmit the batch.
            scheduler.add_credit(outcome.tenant, 128)
            scheduler.submit(outcome.tenant, [Record(256, 'sensor', 5)])
        elif outcome.status == 'complete':
            print(outcome.tenant, 'done:', outcome.results)
        outcome = scheduler.step()
    scheduler.close()
```

Output (the summary keeps the snapshot from its first execution, before the write committed):

```text
live done: (None,)
archive done: ((('sensor', 256, 256),),)
```

## Moving a cold tick range into an archive database

`MetricStore.begin_move(target, start_tick, stop_tick)` registers a half-open interval `[start_tick, stop_tick)` for migration to a different local SQLite file. The target must already be an initialized, empty `MetricStore` database keeping the same `metrics(tick, source, value)` table and `(tick, source)` primary key. Registration only writes a `metric_move` record into the original database; no metric moves until `advance_move(limit)` is called. `limit` is between 1 and 256 and the call returns a `MoveResult(touched, done)`: `touched` counts distinct logical keys changed across both files during that step (a moved key counts once), and `done` becomes true once no in-range key remains in the original database.

Each step attaches the archive to the original connection and moves up to `limit` keys inside one SQLite transaction, so both files always commit or roll back together and earlier steps stay committed after a failure. The migration record is durable: a freshly created `MetricStore` on the original path discovers it, and any `MetricStore` instance — even one created before registration — keeps working while the move is in progress. `Record` writes are routed by tick (in-range keys go to the archive, out-of-range keys stay in the original), duplicate keys in either file still raise `sqlite3.IntegrityError`, and `Totals` merges both files so each logical key is counted exactly once. If the archive file is temporarily unavailable, `run` and `advance_move` fail with `sqlite3.Error` without creating an empty archive or partially writing the original database. A registered original database rejects new `MetricScheduler` instances; an archive database does not.

```python
import shutil
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory

from budget_db import MetricStore, Record, Totals

with TemporaryDirectory() as tmp:
    original = Path(tmp) / 'metrics.db'
    archive = Path(tmp) / 'archive.db'
    store = MetricStore(original)          # instance kept across registration
    MetricStore(archive)                   # caller initializes an empty target
    store.run([Record(10, 'alpha', 3), Record(10, 'beta', 2), Record(30, 'alpha', 7)],
              budget=10_000)

    store.begin_move(archive, 10, 20)      # only records the migration
    while True:
        step = store.advance_move(64)      # move a small slice between batches
        print('step:', step)
        if step.done:
            break

    # Late in-range data still lands in the archive; Totals spans both files.
    print(store.run([Record(12, 'alpha', 5), Totals(10)], budget=10_000))

    # Simulate an archive outage: failures keep their sqlite3 error class.
    hidden = Path(tmp) / 'archive.db.hidden'
    shutil.move(str(archive), str(hidden))
    try:
        store.advance_move(1)
    except sqlite3.Error as error:
        print('archive unavailable:', type(error).__name__)
    shutil.move(str(hidden), str(archive))

    # A new instance resumes from the persisted record and reads the same data.
    print(MetricStore(original).run([Totals(0)], budget=10_000))
```

Expected output:

```text
step: MoveResult(touched=2, done=True)
(None, (('alpha', 3, 15), ('beta', 1, 2)))
archive unavailable: OperationalError
((('alpha', 3, 15), ('beta', 1, 2)),)
```

## Bucketing retired history and reclaiming raw records in rounds

After the cold interval has been moved, `MetricStore.begin_retention(sources, start, stop, width, *, budget)` registers one bucketed retirement over a sub-interval `[start, stop)` of the registered move interval. `start` is the left end of the first bucket, every bucket is `width` wide (`2 <= width <= 65536`), `stop` must sit on a bucket boundary measured from `start`, and the interval holds at most 64 buckets. `sources` is the same 1–8 distinct source format as `issue_usage`; buckets with no readings for those sources are allowed. Boolean integers are rejected everywhere, and invalid arguments, a missing/unfinished move, a duplicate registration or selecting an enabled clock-shift probe all raise `ValueError`. Registration writes only the range and parameters — it never reads or deletes target readings — and returns `None`.

`retention_status(*, budget)` returns a `RetentionStatus(covered_until, done)`; `covered_until` is the right end of the covered bucket prefix, advancing monotonically from `start` to `stop` and always landing on a bucket boundary. `advance_retention(limit, *, budget)` (`1 <= limit <= 256`) runs one round inside a single budget-guarded transaction and returns `RetentionResult(touched, removed, covered_until, done)` with `0 <= removed <= touched <= limit`. Each round takes up to `limit` distinct remaining raw keys of the active buckets, folds their per-source `COUNT`/`SUM` into durable `retention_bucket` rows, reclaims the raw rows from the archive `metrics` table, and advances the prefix across buckets whose first raw record has just been reclaimed (or which are empty). A round that hits a SQLite write error or exhausts the VM budget rolls back **all** of its folds, deletes and prefix progress; earlier rounds stay committed and the state is durable in the original database, so another `MetricStore` instance or process can resume. After `done`, further advances return `touched=removed=0, done=True`.

The three readers switch at whole-bucket granularity for every selected source:

* `run` `Record` writes whose selected source and raw tick fall in `[start, covered_until)` raise `HistoryUnavailable('sealed_write')` — this check precedes the duplicate-key check even while the bucket still has raw rows. Writes at or beyond `covered_until`, outside `[start, stop)`, or for unselected sources keep the old routing and conflict rules.
* `Totals(since)` raises `HistoryUnavailable('inexact_totals')` when `since` falls strictly inside any covered bucket (`left < since < right`), even if that bucket still holds some raw rows or was always empty. At a bucket boundary or outside the covered buckets, `Totals` returns the exact whole-library `(source, count, sum)` result by adding the persistent bucket folds to the remaining rows of both metric files; folded keys were deleted, so no key is counted twice.
* `issue_usage` raises `HistoryUnavailable('raw_unavailable')` (and creates no destination file) when its source set intersects the retention sources **and** its half-open range intersects `[start, covered_until)`. Non-intersecting requests still issue complete raw readings — unselected sources inside the retired time range, selected sources in not-yet-covered buckets, and requests starting at the covered upper bound — with the old range, budget and existing-file checks. Statements issued before retirement remain self-contained and can still be opened and settled offline.

`HistoryUnavailable` carries `.reason` (`'sealed_write'`, `'inexact_totals'`, `'raw_unavailable'`). Through `IngestService`, a batch that raises it gets a reply `{'id', 'generation', 'status': 'history_unavailable', 'reason': ...}` with no `results`; the whole batch rolls back, the batch id stays consumed, and resending the identical original frame returns the first reply (also across a worker `reload`). An enabled probe source cannot be selected for retention, and a source registered for retention cannot later enable a probe; existing probe samples, acknowledgements and clock shifts keep working from their untouched raw keys. Retired keys still count toward the 65,536-key / 128-source business caps when alert bookkeeping is seeded after retirement.

```python
from pathlib import Path
from tempfile import TemporaryDirectory

from budget_db import HistoryUnavailable, MetricStore, Record, Totals, UsageStatement

with TemporaryDirectory() as tmp:
    root = Path(tmp)
    store = MetricStore(root / 'metrics.db')
    archive = root / 'archive.db'
    MetricStore(archive)
    store.run([Record(t, 'north', 1) for t in range(0, 16, 2)]
              + [Record(2, 'south', 10), Record(4, 'south', 10)], budget=1_000_000)
    store.begin_move(archive, 0, 16)
    while not store.advance_move(256).done:
        pass

    store.begin_retention(['north'], 0, 8, 8, budget=1_000_000)
    print(store.retention_status(budget=1_000_000))
    print(store.run([Totals(1)], budget=1_000_000)[0])

    print(store.advance_retention(2, budget=1_000_000))
    try:
        store.run([Record(1, 'north', 7)], budget=1_000_000)
    except HistoryUnavailable as error:
        print('backfill rejected:', error.reason)
    try:
        store.run([Totals(1)], budget=1_000_000)
    except HistoryUnavailable as error:
        print('totals rejected:', error.reason)

    print(store.run([Totals(0)], budget=1_000_000)[0])
    try:
        store.issue_usage('plant-A', 'north03', ['north'], 0, 3,
                          root / 'north.db', budget=1_000_000)
    except HistoryUnavailable as error:
        print('issuance rejected:', error.reason)
    store.issue_usage('plant-A', 'south08', ['south'], 0, 8,
                      root / 'south.db', budget=1_000_000)
    print(UsageStatement(root / 'south.db').rows())

    while not store.advance_retention(256, budget=1_000_000).done:
        pass
    print(store.run([Totals(0)], budget=4096)[0])
```

`python3 -I retention_demo.py` runs this exact example and prints:

```text
RetentionStatus(covered_until=0, done=False)
(('north', 7, 7), ('south', 2, 20))
RetentionResult(touched=2, removed=2, covered_until=8, done=False)
backfill rejected: sealed_write
totals rejected: inexact_totals
(('north', 8, 8), ('south', 2, 20))
issuance rejected: raw_unavailable
((2, 'south', 10), (4, 'south', 10))
(('north', 8, 8), ('south', 2, 20))
```

`retention_acceptance.py` runs the full operator drill from the task brief: the 8,192-row fixture with the prescribed `limit=32, budget=16_000` first round, the `north@1`/`north@8193` probes, boundary and interior Totals checkpoints, both sources' issuance decisions, offline settlement of a pre-retirement statement, an injected archive DELETE trigger producing a real `IntegrityError` with full rollback comparison, a one-round independent-process advance, a `budget=1` no-change check, a fresh-instance finish within 1,024 successful rounds, the final `budget=4096` summary, south probe reads, the stop-boundary raw request, and the held IngestService mixed-batch / replay / generation-switch scenario. `test_retention.py` covers the validation matrix, round invariants, rollback and protocol replies.

## Correcting a probe's event clock while alarms keep their meaning

A field probe can keep reporting samples on a skewed raw scale while the collector backfills them. `enable_alerts(source, *, threshold, max_gap, min_span)` registers one probe on an original database that already has an archive interval. Its samples continue to enter through the ordinary `run` entry point (sharing that batch's transaction and VM budget), while the store maintains, on the side, which event moments are high (every sample at the moment reaches `threshold`) and the maximal high segments they form. `alarm_windows(start, stop, *, budget)` returns the alarmable segments intersecting a half-open window, and `acknowledge(raw_tick, *, budget)` confirms the segment containing a raw key; a confirmed anchor suppresses only the segment currently containing its high moment.

`stage_clock_shift(start, stop, offset)` records one pending correction without changing any visible result. `advance_clock_shift(limit, *, budget)` prepares it in steps of at most `limit` distinct raw keys and returns `ready` once the committed samples can be published; collection never has to pause, and a freshly created `MetricStore` on the same path can resume the preparation. `activate_clock_shift(*, budget)` then publishes the new event times and the matching alarm eligibility in one commit. Until activation, `event_samples` and `alarm_windows` keep using the raw scale; afterwards raw ticks inside the interval read as `raw_tick + offset`.

```python
from pathlib import Path
from tempfile import TemporaryDirectory

from budget_db import MetricStore, Record

with TemporaryDirectory() as tmp:
    original = Path(tmp) / 'metrics.db'
    archive = Path(tmp) / 'archive.db'
    store = MetricStore(original)
    MetricStore(archive)
    store.begin_move(archive, 100, 111)
    store.enable_alerts('north', threshold=10, max_gap=4, min_span=4)

    # Two short high runs on the skewed raw scale.
    store.run([Record(tick, 'north', 10) for tick in (100, 104, 112, 116, 120)],
              budget=100_000)
    print('before ack:', store.alarm_windows(0, 10_000, budget=100_000))
    store.acknowledge(104, budget=100_000)
    print('after ack:', store.alarm_windows(0, 10_000, budget=100_000))

    # Backfill low history, then stage a -4 correction over [110, 10000).
    store.run([Record(2000 + i, 'north', 1) for i in range(4096)], budget=10_000_000)
    store.stage_clock_shift(110, 10_000, -4)

    # Preparation is resumable from a brand-new instance on the same file.
    resumed = MetricStore(original)
    while not resumed.advance_clock_shift(32, budget=100_000):
        pass  # collection may keep inserting through run() meanwhile

    # Reads still follow the raw scale until the correction is published.
    print('staged alarms:', resumed.alarm_windows(0, 10_000, budget=100_000))
    resumed.activate_clock_shift(budget=100_000)

    # The two runs merge into one segment containing the confirmed anchor,
    # so the acknowledgement suppresses the whole thing.
    print('published alarms:', resumed.alarm_windows(0, 10_000, budget=100_000))
    print('event samples:', resumed.event_samples(100, 120, budget=100_000))
```

Expected output:

```text
before ack: ((100, 104), (112, 120))
after ack: ((112, 120),)
staged alarms: ((112, 120),)
published alarms: ()
event samples: ((100, 100, 10), (104, 104, 10), (108, 112, 10), (112, 116, 10), (116, 120, 10))
```

## Issuing offline usage statements and settling late readings

`MetricStore.issue_usage(origin, statement_id, sources, start, stop, destination, *, budget)` copies the selected raw `(tick, source, value)` readings of one half-open range `[start, stop)` into a brand-new local SQLite statement file. Readings already moved to the cold archive and readings still in the original database both enter, from one committed view; readings outside the range or from unselected sources never do. The statement holds at most 4,096 readings and may be empty. The read runs under the same SQLite VM progress budget as `run`; overshooting it raises `BatchStopped` before the destination is ever created (the file is built in a hidden sibling and published with one atomic link, so a failure or a process exit can never leave a half statement or touch an existing file). `destination` must not exist yet. Re-issuing the same `(origin, statement_id)` with the same body (source set, range ends and every raw key/value; source order and file location do not matter) produces interchangeable files.

`UsageStatement(path)` opens an issued file independently of the metric library; `.receipt()` returns its `Receipt` (or `None` before settlement) and `.rows()` / `.body_hash()` expose the carried readings and the canonical body hash. `UsageLedger(path, origin, *, period_size)` opens or initializes the independent finance ledger, where periods are numbered `tick // period_size`; reopening requires the same `origin` and width. `grant(source, period, amount)` adds authorization (cumulative cap 10**15) and `balance(source, period)` returns `(granted, used)` with missing entries read as zero.

`ledger.settle(statement, *, budget, after_charge=None)` merges the statement's readings by `(source, tick)`: an identical key/value already posted counts once, a different value raises `UsageConflict` and posts nothing. Per source, readings sort by raw tick; the earliest is the free baseline and every later adjacent pair contributes `b.value - a.value` (or `b.value` after a reset, i.e. when `b.value < a.value`) into the period containing `b`. Backfilled late readings therefore rewire the adjacency and can move usage between periods, including negative changes. The authorization check uses the final per-period position after the whole statement is folded in; an overrun raises `UsageLimit(statement_id, shortfalls)` with the sorted `(source, period, excess)` tuples and leaves the ledger and the file's receipt untouched, so adding a grant and retrying works. A statement identity is `(origin, statement_id)`: the same identity with a changed body is a `UsageConflict`, while re-delivery of the same body returns the original receipt even after other statements changed the balances, and backfills that receipt onto whatever file copy is presented. The posting commits before the optional `after_charge()` callback runs and before the statement file's own receipt is written, so a crash or process exit in either place never undoes the posting — reopening and re-settling redelivers the first result.

```python
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory

from budget_db import (MetricStore, Record, UsageLedger, UsageLimit,
                       UsageStatement)

with TemporaryDirectory() as tmp:
    root = Path(tmp)
    store = MetricStore(root / 'metrics.db')
    store.run([Record(98, 'north', 100), Record(102, 'north', 8),
               Record(97, 'west', 90), Record(104, 'west', 8)], budget=100_000)

    # Issue while the metric library is still available; the statement is then
    # a self-contained file that finance can process fully offline.
    first = root / 'first.db'
    store.issue_usage('plant-A', 'first', ['north', 'west'], 97, 105,
                      first, budget=1_000_000)

    # A late backfill arrives afterwards and goes into a second statement.
    store.run([Record(99, 'north', 3), Record(101, 'north', 4)], budget=10_000)
    late = root / 'late.db'
    store.issue_usage('plant-A', 'late', ['north', 'west'], 97, 105,
                      late, budget=1_000_000)

    # Finance never touches the metric library again.
    shutil.move(str(root / 'metrics.db'), str(root / 'metrics.db.away'))
    ledger = UsageLedger(root / 'finance.db', 'plant-A', period_size=100)
    ledger.grant('north', 0, 2)
    ledger.grant('north', 1, 8)
    ledger.grant('west', 0, 11)
    ledger.grant('west', 1, 9)
    print(ledger.settle(UsageStatement(first), budget=1_000_000))

    try:
        ledger.settle(UsageStatement(late), budget=1_000_000)
    except UsageLimit as error:
        print('shortfall:', error.shortfalls)   # (('north', 0, 1),)

    ledger.grant('north', 0, 1)                 # top up the missing grant
    print(ledger.settle(UsageStatement(late), budget=1_000_000))
    # Re-delivery (same identity and body, any file copy) returns the same
    # receipt instead of posting the readings a second time.
    print(ledger.settle(UsageStatement(late), budget=1_000_000)[1]
          == UsageStatement(late).receipt().changes)
```

Expected output:

```text
('first', (('north', 1, 8), ('west', 1, 8)))
shortfall: (('north', 0, 1),)
('late', (('north', 0, 3), ('north', 1, -3), ('west', 0, 11), ('west', 1, 1)))
True
```

`acceptance_walkthrough.py` runs the full scenario end to end (including the low-budget `BatchStopped`, an independent process that exits inside `after_charge`, receipt replay through a pre-settlement file copy, and a 4,096-row history settled incrementally) and prints the actual shortfalls, post-exit usage, original receipts and consumed VM callbacks.

## Replacing the worker generation without dropping collector connections

`IngestService(path, socket_path, *, budget)` (in `metric_ingest.py`) serves the metric library over a local Unix domain stream socket using UTF-8 JSON lines. Up to four collectors register with a first frame `{"client": "<name>"}`; afterwards each batch frame is `{"id": <n>, "ops": [...]}` with 1–16 `record` / `totals` operations, each frame at most 4,096 bytes including its newline. Every accepted batch runs exactly once through `MetricStore.run` inside an **independent worker process**, charged against that generation's VM-callback budget. Replies carry `id`, `generation` and `status` (`ok` with `results`, or `budget_exhausted` / `sqlite_error`); each connection keeps its last four accepted frames and replies, so resending an identical frame returns the original answer without re-executing.

`reload(*, budget, trial_exit=False)` starts a candidate worker that first proves it can open the current logical library — including a registered cold archive — before it may take over. The rehearsal mode makes the candidate report readiness and then exit with code 73 through the normal `candidate_exit` branch, leaving the original generation, every in-flight byte and every undelivered reply intact. A real switch returns only once the new generation owns acceptance and the old worker process has actually exited and been reaped. `hold_reply` / `release_reply` pause a specific batch's answer for drills, and `observe()` reports the live generation, worker pid and, per client, the received `fragment_bytes` and any `held_id`. `close()` (idempotent) closes collector connections, removes the socket path and terminates the workers it started.

```python
import json
import socket
from pathlib import Path
from tempfile import TemporaryDirectory

from budget_db import MetricStore, Record
from metric_ingest import IngestService


def line(sock, obj=None):
    if obj is not None:
        sock.sendall((json.dumps(obj) + '\n').encode())
    data = b''
    while not data.endswith(b'\n'):
        data += sock.recv(4096)
    return json.loads(data)


with TemporaryDirectory() as tmp:
    root = Path(tmp)
    MetricStore(root / 'metrics.db').run(
        [Record(1, 'north', 10)], budget=100_000)
    service = IngestService(root / 'metrics.db', str(root / 'ingest.sock'),
                            budget=100_000)
    collector = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    collector.connect(str(root / 'ingest.sock'))
    try:
        print(line(collector, {'client': 'north'}))
        print(line(collector, {'id': 1,
                               'ops': [{'op': 'totals', 'since': 0}]}))

        # Rehearse a failing handoff: the candidate exits 73, generation 1
        # keeps serving this same connection.
        print(service.reload(budget=512, trial_exit=True))

        # Real handoff: a new independent process takes over at budget 512.
        print(service.reload(budget=512))
        print(service.observe())
        print(line(collector, {'id': 2,
                               'ops': [{'op': 'totals', 'since': 0}]}))
    finally:
        collector.close()
        service.close()
```

Expected output (process ids vary; the second totals reply reports the new generation):

```text
{'status': 'connected'}
{'id': 1, 'generation': 1, 'status': 'ok', 'results': [[['north', 1, 10]]]}
{'status': 'candidate_exit', 'generation': 1, 'candidate_pid': ..., 'exit_code': 73}
{'status': 'switched', 'generation': 2, 'worker_pid': ..., 'retired_pid': ...}
{'generation': 2, 'worker_pid': ..., 'clients': OrderedDict([('north', {'fragment_bytes': 0, 'held_id': None})])}
{'id': 2, 'generation': 2, 'status': 'ok', 'results': [[['north', 1, 10]]]}
```

`ingest_acceptance.py` runs the full operator drill end to end: a cold/hot library, a held reply, a half frame carried across a real generation switch, the rehearsed code-73 candidate exit, cross-generation ordered replies (`ok` then `budget_exhausted` with the completed/callback counts), replay and `id_conflict`, a real `IntegrityError`, and a `frame_too_large` connection that leaves the other collectors working.

## Run locally

Requires Python 3.9+ with its standard-library SQLite module. The demo uses 256 synthetic measurements in a temporary SQLite database. An aggregation exhausts its budget after the preceding insert completes. A new connection verifies the rollback, and a retry commits a new value. The demo then schedules a 32,768-row summary across rounds: it pauses, lets a short write commit, resumes after a top-up, and prints the delivered rows, charged callbacks and peak Python memory growth.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
.venv/bin/python -I retention_demo.py
.venv/bin/python -I retention_acceptance.py
.venv/bin/python -I acceptance_walkthrough.py
.venv/bin/python -I ingest_acceptance.py
```

`python3 -B -m unittest discover` runs all 114 tests, including `test_retention.py`
for the retention state machine, history rules and ingest protocol replies.

Expected demonstration output (callback and byte counts vary with SQLite versions and query plans):

```text
budget_exhausted=120 completed_before_stop=1 persisted_after_rollback=0 retry_sum=5
scheduler_rows=64 first_row=('src00', 512, 512) last_row=('src63', 512, 512) rounds=267 total_used=272832 remaining=1227168
scheduler_peak_delta_bytes=34512 follow_up_src00=('src00', 513, 1511)
```
