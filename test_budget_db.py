import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event

from budget_db import BatchStopped, MetricStore, Record, Totals
from demo import EXPECTED, exercise


class BudgetTests(unittest.TestCase):
    def test_vm_interrupt_rolls_back_earlier_write_and_retry_commits(self):
        with TemporaryDirectory() as tmp:
            self.assertEqual(exercise(Path(tmp) / 'metrics.db'), EXPECTED)

    def test_constraint_failure_rolls_back_and_is_not_reported_as_budget_exhaustion(self):
        with TemporaryDirectory() as tmp:
            metrics = MetricStore(Path(tmp) / 'metrics.db')
            with self.assertRaises(sqlite3.IntegrityError):
                metrics.run([Record(3, 'sensor', 1), Record(3, 'sensor', 2)], budget=1000)
            self.assertEqual(metrics.run([Totals(0)], budget=1000), ((),))

    def test_cancelled_batch_never_writes(self):
        with TemporaryDirectory() as tmp:
            metrics = MetricStore(Path(tmp) / 'metrics.db')
            signal = Event()
            signal.set()
            with self.assertRaisesRegex(BatchStopped, 'cancelled') as caught:
                metrics.run([Record(3, 'sensor', 1)], budget=1000, cancel=signal)
            self.assertEqual(caught.exception.completed, 0)
            self.assertEqual(metrics.run([Totals(0)], budget=1000), ((),))
