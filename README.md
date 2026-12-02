# Interruptible SQLite metric batches

Use `MetricStore.run(operations, budget=..., cancel=...)` to record metrics and query grouped counts and sums in one database transaction. Operations are typed `Record(tick, source, value)` and `Totals(since)` inputs. Queries in a batch see the batch's writes. The caller receives the ordered results only after commit.

The budget counts SQLite VM progress callbacks during statements and result retrieval. Running past that budget or setting the optional cancellation `Event` stops the batch and rolls back earlier writes. `BatchStopped` reports the reason, completed operations and consumed callbacks. SQLite errors such as duplicate keys also roll back the transaction and retain their own error type. Lock acquisition and transaction control are outside the callback budget. Callback counts vary with SQLite versions and query plans. Batch inputs and results are buffered in process memory.

## Run locally

Requires Python 3.9+ with its standard-library SQLite module. The demo uses 256 synthetic measurements in a temporary SQLite database. An aggregation exhausts its budget after the preceding insert completes. A new connection verifies the rollback, and a retry commits a new value.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output:

```text
budget_exhausted=120 completed_before_stop=1 persisted_after_rollback=0 retry_sum=5
```
