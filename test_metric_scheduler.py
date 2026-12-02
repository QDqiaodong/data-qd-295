import sqlite3
import tracemalloc
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event

from budget_db import MetricScheduler, MetricStore, Record, Totals

INT64_MAX = (1 << 63) - 1


def seed(path, count, source_count, prefix='sensor'):
    MetricStore(path).run(
        [Record(101 + i, '%s%02d' % (prefix, i % source_count), 1) for i in range(count)],
        budget=10_000_000)


def expected_totals(prefix, source_count, per_source):
    return tuple(('%s%02d' % (prefix, s), per_source, per_source) for s in range(source_count))


class SchedulerFixture(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'metrics.db'

    def make_scheduler(self, credits, quantum=512):
        return MetricScheduler(self.path, credits, quantum=quantum)

    def run_read_to_completion(self, scheduler, tenant, job_id, quantum, max_steps=10000):
        charges = []
        for _ in range(max_steps):
            out = scheduler.step()
            self.assertIsNotNone(out, 'no runnable batch while job %d is unfinished' % job_id)
            self.assertEqual((out.tenant, out.job_id), (tenant, job_id))
            charges.append(out.used)
            if out.status == 'complete':
                return out, charges
            self.assertEqual(out.status, 'paused')
            self.assertEqual(out.used, quantum)
            self.assertEqual(out.completed, 0)
            self.assertIsNone(out.results)
            self.assertIsNone(out.error)
        self.fail('job %d did not complete within %d steps' % (job_id, max_steps))


class AcceptanceTests(SchedulerFixture):
    def test_paused_read_snapshot_recharge_and_later_batch(self):
        seed(self.path, 4096, 4)
        original = expected_totals('sensor', 4, 1024)
        with_writes = (('north', 1, 7),) + original + (('west', 1, 11),)

        scheduler = self.make_scheduler({'archive': 512, 'live': 1_000_000})
        first = scheduler.submit('archive', [Totals(0)])
        second = scheduler.submit('archive', [Totals(0)])
        write = scheduler.submit('live', [Record(1, 'north', 7)])
        self.assertEqual((first, second, write), (1, 2, 3))

        out = scheduler.step()
        self.assertEqual((out.tenant, out.job_id, out.status), ('archive', first, 'paused'))
        self.assertEqual(out.used, 512)
        self.assertEqual(out.remaining, 0)
        self.assertIsNone(out.results)

        out = scheduler.step()
        self.assertEqual((out.tenant, out.job_id, out.status), ('live', write, 'complete'))
        self.assertEqual(out.results, (None,))
        self.assertGreater(out.used, 0)
        self.assertEqual(out.remaining, 1_000_000 - out.used)

        MetricStore(self.path).run([Record(2, 'west', 11)], budget=1000)

        self.assertIsNone(scheduler.step(), 'archive must not continue before a top-up')
        # A paused read batch does not block the original entry point.
        self.assertEqual(MetricStore(self.path).run([Totals(0)], budget=100_000), (with_writes,))

        self.assertEqual(scheduler.add_credit('archive', 2_000_000), 2_000_000)
        out, charges = self.run_read_to_completion(scheduler, 'archive', first, 512)
        self.assertEqual(out.results, (original,), 'paused query must deliver its original snapshot')
        self.assertEqual(out.completed, 1)
        self.assertEqual(out.remaining, 2_000_000 - sum(charges))

        out, charges = self.run_read_to_completion(scheduler, 'archive', second, 512)
        self.assertEqual(out.results, (with_writes,),
                         'queued before the writes but first executing after them sees them')
        self.assertEqual(MetricStore(self.path).run([Totals(0)], budget=100_000), out.results)
        scheduler.close()

    def test_zero_initial_credit_first_execution_after_writes(self):
        seed(self.path, 4096, 4)
        with_writes = (('north', 1, 7),) + expected_totals('sensor', 4, 1024) + (('west', 1, 11),)

        scheduler = self.make_scheduler({'archive': 0, 'live': 1_000_000})
        first = scheduler.submit('archive', [Totals(0)])
        scheduler.submit('live', [Record(1, 'north', 7)])

        out = scheduler.step()
        self.assertEqual((out.tenant, out.status), ('live', 'complete'))
        MetricStore(self.path).run([Record(2, 'west', 11)], budget=1000)
        self.assertIsNone(scheduler.step())

        scheduler.add_credit('archive', 2_000_000)
        out, _ = self.run_read_to_completion(scheduler, 'archive', first, 512)
        self.assertEqual(out.results, (with_writes,),
                         'first execution after the writes must include both new rows')
        scheduler.close()

    def test_write_batch_exhaustion_rollback_retry_cancel_and_integrity_error(self):
        seed(self.path, 4096, 4)
        scheduler = self.make_scheduler({'archive': 512, 'live': 2_000_000})

        job = scheduler.submit('archive', [Record(500000, 'north', 99), Totals(0)])
        out = scheduler.step()
        self.assertEqual((out.tenant, out.job_id, out.status), ('archive', job, 'budget_exhausted'))
        self.assertEqual(out.completed, 1)
        self.assertEqual(out.used, 512)
        self.assertEqual(out.remaining, 0)
        self.assertIsNone(out.results)
        self.assertIsNone(out.error)
        self.assertEqual(MetricStore(self.path).run([Totals(500000)], budget=10_000), ((),),
                         'rolled-back key must not be visible on a fresh connection')

        job = scheduler.submit('live', [Record(500000, 'north', 5), Totals(500000)])
        out = scheduler.step()
        self.assertEqual((out.tenant, out.job_id, out.status), ('live', job, 'complete'))
        self.assertEqual(out.results, (None, (('north', 1, 5),)))
        self.assertEqual(MetricStore(self.path).run([Totals(500000)], budget=10_000),
                         ((('north', 1, 5),),))

        # A paused pure-read batch can be cancelled even with a zero balance.
        self.assertEqual(scheduler.add_credit('archive', 512), 512)
        signal = Event()
        paused = scheduler.submit('archive', [Totals(0)], cancel=signal)
        out = scheduler.step()
        self.assertEqual((out.tenant, out.job_id, out.status), ('archive', paused, 'paused'))
        self.assertEqual(out.remaining, 0)
        signal.set()
        out = scheduler.step()
        self.assertEqual((out.tenant, out.job_id, out.status), ('archive', paused, 'cancelled'))
        self.assertEqual(out.used, 0)
        self.assertEqual(out.remaining, 0)

        # The same tenant can start a new batch afterwards.
        scheduler.add_credit('archive', 2_000_000)
        job = scheduler.submit('archive', [Totals(0)])
        out, _ = self.run_read_to_completion(scheduler, 'archive', job, 512)
        self.assertIn(('north', 1, 5), out.results[0])

        # A real IntegrityError keeps its type and rolls back the earlier insert.
        job = scheduler.submit('live', [Record(600000, 'east', 1), Record(500000, 'north', 2)])
        out = scheduler.step()
        self.assertEqual((out.tenant, out.job_id, out.status), ('live', job, 'sqlite_error'))
        self.assertIsInstance(out.error, sqlite3.IntegrityError)
        self.assertEqual(out.completed, 1)
        self.assertGreater(out.used, 0)
        self.assertIsNone(out.results)
        self.assertEqual(MetricStore(self.path).run([Totals(600000)], budget=10_000), ((),),
                         'the first insert of the failed batch must not remain')
        scheduler.close()

    def test_large_scan_memory_per_round_charges_and_follow_up_read(self):
        seed(self.path, 32768, 64, prefix='src')
        original = expected_totals('src', 64, 512)
        scheduler = self.make_scheduler({'reader': 1_500_000, 'writer': 2_000_000}, quantum=1024)

        tracemalloc.start()
        try:
            base_current, _ = tracemalloc.get_traced_memory()
            job = scheduler.submit('reader', [Totals(0)])
            out = scheduler.step()
            self.assertEqual((out.tenant, out.status, out.used), ('reader', 'paused', 1024))
            charges = [out.used]

            scheduler.submit('writer', [Record(1, 'src00', 999)])
            written = scheduler.step()
            self.assertEqual((written.tenant, written.status), ('writer', 'complete'))

            while True:
                out = scheduler.step()
                self.assertIsNotNone(out)
                self.assertEqual((out.tenant, out.job_id), ('reader', job))
                charges.append(out.used)
                if out.status == 'complete':
                    break
                self.assertEqual(out.status, 'paused')
                self.assertEqual(out.used, 1024)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()

        peak_delta = peak - base_current
        total_used = sum(charges)
        self.assertEqual(out.results, (original,), 'early-tick write must stay invisible')
        self.assertLess(total_used, 1_500_000)
        self.assertEqual(out.remaining, 1_500_000 - total_used)
        self.assertLess(peak_delta, 2 * 1024 * 1024)
        print('\nread rows=%d first=%r last=%r rounds=%d total_used=%d remaining=%d peak_delta=%d'
              % (len(out.results[0]), out.results[0][0], out.results[0][-1],
                 len(charges), total_used, out.remaining, peak_delta))

        follow = scheduler.submit('reader', [Totals(0)])
        out, charges = self.run_read_to_completion(scheduler, 'reader', follow, 1024)
        self.assertEqual(out.results[0][0], ('src00', 513, 512 + 999),
                         'a new batch after the write must see the new data')
        print('follow-up rows=%d src00=%r total_used=%d'
              % (len(out.results[0]), out.results[0][0], sum(charges)))
        scheduler.close()


class ValidationTests(SchedulerFixture):
    def test_quantum_and_credits_validation(self):
        for quantum in (127, 4097, True, 1.5, '512'):
            with self.assertRaises(ValueError):
                self.make_scheduler({'a': 0}, quantum=quantum)
        for credits in ({}, {str(i): 0 for i in range(9)}, {'': 0}, {'a' * 17: 0}, {'a b': 0},
                        {'名字': 0}, {1: 0}, {'a': -1}, {'a': 2_000_001}, {'a': True}, {'a': '5'}):
            with self.assertRaises(ValueError, msg=repr(credits)):
                self.make_scheduler(credits)
        scheduler = self.make_scheduler({'Ok-1_x': 2_000_000}, quantum=128)
        scheduler.close()

    def test_add_credit_validation(self):
        scheduler = self.make_scheduler({'a': 10, 'b': 0})
        for tenant, amount in (('c', 1), ('a', 0), ('a', -5), ('a', True), ('a', 1.5)):
            with self.assertRaises(ValueError):
                scheduler.add_credit(tenant, amount)
        with self.assertRaises(ValueError):
            scheduler.add_credit('a', 2_000_000)
        self.assertEqual(scheduler.add_credit('a', 20), 30)
        self.assertEqual(scheduler.add_credit('b', 2_000_000), 2_000_000)
        scheduler.close()

    def test_submit_validation_and_state_untouched(self):
        scheduler = self.make_scheduler({'a': 1_000_000})
        bad_operations = (
            'not-a-list', 123, [], tuple(), [Totals(0)] * 17,
            [Totals(0), Totals(1)],
            [Record(-1, 's', 1)], [Record(INT64_MAX + 1, 's', 1)], [Record(True, 's', 1)],
            [Record(1, '', 1)], [Record(1, 'x' * 65, 1)], [Record(1, 'é' * 33, 1)],
            [Record(1, 5, 1)], [Record(1, 's', 1_000_000_001)], [Record(1, 's', True)],
            [Totals(-1)], [Totals(INT64_MAX + 1)], [Totals(True)], ['junk'], [None],
        )
        for operations in bad_operations:
            with self.assertRaises(ValueError, msg=repr(operations)):
                scheduler.submit('a', operations)
        with self.assertRaises(ValueError):
            scheduler.submit('unknown', [Totals(0)])
        with self.assertRaises(ValueError):
            scheduler.submit('a', [Totals(0)], cancel='not-an-event')
        self.assertEqual(scheduler.submit('a', [Totals(0)]), 1, 'failed submits must not consume ids')
        self.assertEqual(scheduler.submit('a', [Record(INT64_MAX, 'é' * 32, -1_000_000_000)]), 2)
        scheduler.close()

    def test_queue_cap_counts_paused_batches(self):
        scheduler = self.make_scheduler({'a': 0, 'b': 1_000_000})
        scheduler.submit('a', [Totals(0)])  # stuck behind a zero balance, still queued
        for _ in range(31):
            scheduler.submit('b', [Record(1, 'x', 1)])
        with self.assertRaises(ValueError):
            scheduler.submit('b', [Record(1, 'x', 1)])
        scheduler.step()  # completes one of b's batches, freeing a slot
        scheduler.submit('b', [Record(1, 'x', 1)])
        scheduler.close()

    def test_close_is_idempotent_and_final(self):
        scheduler = self.make_scheduler({'a': 100})
        scheduler.submit('a', [Totals(0)])
        scheduler.close()
        scheduler.close()
        with self.assertRaises(ValueError):
            scheduler.submit('a', [Totals(0)])
        with self.assertRaises(ValueError):
            scheduler.add_credit('a', 1)
        with self.assertRaises(ValueError):
            scheduler.step()

    def test_operations_are_frozen_at_submit(self):
        scheduler = self.make_scheduler({'w': 1_000_000})
        operations = [Record(1, 'x', 1)]
        scheduler.submit('w', operations)
        operations[0] = Record(9, 'y', 9)
        operations.append(Record(10, 'z', 10))
        out = scheduler.step()
        self.assertEqual(out.status, 'complete')
        self.assertEqual(MetricStore(self.path).run([Totals(0)], budget=1000), ((('x', 1, 1),),))
        scheduler.close()


class RotationAndExecutionTests(SchedulerFixture):
    def test_rotation_is_ascending_and_wraps(self):
        scheduler = self.make_scheduler({'c': 1_000_000, 'a': 1_000_000, 'b': 1_000_000}, quantum=128)
        scheduler.submit('c', [Record(1, 'x', 1)])
        scheduler.submit('a', [Record(2, 'x', 1)])
        scheduler.submit('b', [Record(3, 'x', 1)])
        self.assertEqual([scheduler.step().tenant for _ in range(3)], ['a', 'b', 'c'])
        self.assertIsNone(scheduler.step())
        scheduler.submit('b', [Record(4, 'x', 1)])
        scheduler.submit('a', [Record(5, 'x', 1)])
        self.assertEqual([scheduler.step().tenant for _ in range(2)], ['a', 'b'])
        scheduler.close()

    def test_write_batch_starts_on_any_positive_balance(self):
        scheduler = self.make_scheduler({'w': 1}, quantum=128)
        scheduler.submit('w', [Record(1, 'x', 1)])
        out = scheduler.step()
        self.assertEqual(out.status, 'budget_exhausted')
        self.assertEqual(out.used, 1)
        self.assertEqual(out.remaining, 0)
        scheduler.close()

    def test_read_batch_waits_for_a_full_quantum(self):
        scheduler = self.make_scheduler({'r': 127}, quantum=128)
        scheduler.submit('r', [Totals(0)])
        self.assertIsNone(scheduler.step())
        self.assertEqual(scheduler.add_credit('r', 1), 128)
        out = scheduler.step()
        self.assertEqual(out.status, 'complete')
        self.assertEqual(out.results, ((),))
        scheduler.close()

    def test_cancel_before_start_costs_nothing(self):
        scheduler = self.make_scheduler({'w': 500})
        signal = Event()
        signal.set()
        scheduler.submit('w', [Record(1, 'x', 1)], cancel=signal)
        out = scheduler.step()
        self.assertEqual(out.status, 'cancelled')
        self.assertEqual(out.used, 0)
        self.assertEqual(out.remaining, 500)
        self.assertEqual(MetricStore(self.path).run([Totals(0)], budget=1000), ((),))
        scheduler.close()

    def test_mixed_batch_totals_see_earlier_writes(self):
        scheduler = self.make_scheduler({'w': 1_000_000}, quantum=4096)
        scheduler.submit('w', [Record(1, 'x', 5), Record(2, 'x', 7), Totals(0)])
        out = scheduler.step()
        self.assertEqual(out.status, 'complete')
        self.assertEqual(out.results, (None, None, (('x', 2, 12),)))
        scheduler.close()

    def test_cancel_observed_during_sql_charges_consumed_callbacks(self):
        class FlipEvent(Event):
            def __init__(self, after):
                super().__init__()
                self._remaining = after

            def is_set(self):
                self._remaining -= 1
                if self._remaining <= 0:
                    self.set()
                return super().is_set()

        seed(self.path, 4096, 4)
        scheduler = self.make_scheduler({'r': 1_000_000, 'w': 1_000_000})

        scheduler.submit('w', [Record(1, 'x', 1), Totals(0)], cancel=FlipEvent(100))
        out = scheduler.step()
        self.assertEqual((out.tenant, out.status), ('w', 'cancelled'))
        self.assertGreater(out.used, 0)
        self.assertEqual(out.completed, 1)
        rows = MetricStore(self.path).run([Totals(0)], budget=10_000_000)[0]
        self.assertNotIn('x', [row[0] for row in rows], 'cancelled write batch must roll back')

        scheduler.submit('r', [Totals(0)], cancel=FlipEvent(100))
        out = scheduler.step()
        self.assertEqual((out.tenant, out.status), ('r', 'cancelled'))
        self.assertGreater(out.used, 0)
        self.assertIsNone(out.results)
        scheduler.close()


if __name__ == '__main__':
    unittest.main()
