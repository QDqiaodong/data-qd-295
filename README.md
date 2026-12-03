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

## Run locally

Requires Python 3.9+ with its standard-library SQLite module. The demo uses 256 synthetic measurements in a temporary SQLite database. An aggregation exhausts its budget after the preceding insert completes. A new connection verifies the rollback, and a retry commits a new value. The demo then schedules a 32,768-row summary across rounds: it pauses, lets a short write commit, resumes after a top-up, and prints the delivered rows, charged callbacks and peak Python memory growth.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output (callback and byte counts vary with SQLite versions and query plans):

```text
budget_exhausted=120 completed_before_stop=1 persisted_after_rollback=0 retry_sum=5
scheduler_rows=64 first_row=('src00', 512, 512) last_row=('src63', 512, 512) rounds=267 total_used=272832 remaining=1227168
scheduler_peak_delta_bytes=34512 follow_up_src00=('src00', 513, 1511)
```
