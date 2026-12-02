import tracemalloc
from pathlib import Path
from tempfile import TemporaryDirectory

from budget_db import BatchStopped, MetricScheduler, MetricStore, Record, Totals


def exercise(path):
    metrics = MetricStore(path)
    metrics.run((Record(tick, 'sensor', 1) for tick in range(256)), budget=100_000)
    try:
        metrics.run([Record(256, 'sensor', 99), Totals(0)], budget=120)
    except BatchStopped as error:
        stopped = error.reason, error.completed, error.callbacks
    else:
        raise AssertionError('under-budget scan unexpectedly completed')
    unchanged = MetricStore(path).run([Totals(256)], budget=1000)
    after_retry = metrics.run([Record(256, 'sensor', 5), Totals(256)], budget=1000)
    return stopped, unchanged, after_retry


EXPECTED = (('budget exhausted', 1, 120), ((),), (None, (('sensor', 1, 5),)))


def exercise_scheduler(path):
    """Pause a long summary, let a short write commit, then top up and finish."""
    metrics = MetricStore(path)
    metrics.run([Record(101 + i, 'src%02d' % (i % 64), 1) for i in range(32768)], budget=10_000_000)
    scheduler = MetricScheduler(path, {'reader': 1_500_000, 'writer': 2_000_000}, quantum=1024)
    tracemalloc.start()
    base_current, _ = tracemalloc.get_traced_memory()
    scheduler.submit('reader', [Totals(0)])
    outcome = scheduler.step()
    charges = [outcome.used]
    assert outcome.status == 'paused' and outcome.used == 1024, outcome
    scheduler.submit('writer', [Record(1, 'src00', 999)])  # early tick, commits between rounds
    assert scheduler.step().status == 'complete'
    while outcome.status == 'paused':
        outcome = scheduler.step()
        charges.append(outcome.used)
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    rows = outcome.results[0]
    assert len(rows) == 64 and rows[0] == ('src00', 512, 512), rows[0]
    follow = scheduler.submit('reader', [Totals(0)])
    while True:
        out = scheduler.step()
        if out.status == 'complete' and out.job_id == follow:
            break
    scheduler.close()
    assert out.results[0][0] == ('src00', 513, 512 + 999), out.results[0]
    return rows, charges, outcome, peak - base_current, out.results[0][0]


if __name__ == '__main__':
    with TemporaryDirectory() as tmp:
        result = exercise(Path(tmp) / 'metrics.db')
        assert result == EXPECTED, result
        print('budget_exhausted=120 completed_before_stop=1 persisted_after_rollback=0 retry_sum=5')
    with TemporaryDirectory() as tmp:
        rows, charges, outcome, peak_delta, follow_first = exercise_scheduler(Path(tmp) / 'metrics.db')
        print('scheduler_rows=%d first_row=%r last_row=%r rounds=%d total_used=%d remaining=%d'
              % (len(rows), rows[0], rows[-1], len(charges), sum(charges), outcome.remaining))
        print('scheduler_peak_delta_bytes=%d follow_up_src00=%r' % (peak_delta, follow_first))
