from pathlib import Path
from tempfile import TemporaryDirectory

from budget_db import BatchStopped, MetricStore, Record, Totals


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

if __name__ == '__main__':
    with TemporaryDirectory() as tmp:
        result = exercise(Path(tmp) / 'metrics.db')
        assert result == EXPECTED, result
        print('budget_exhausted=120 completed_before_stop=1 persisted_after_rollback=0 retry_sum=5')
