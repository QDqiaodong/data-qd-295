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
