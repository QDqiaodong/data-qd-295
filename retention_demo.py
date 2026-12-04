"""Runnable README example: round-wise retention with usable summaries.

Demonstrates, through the public API only:
  * registering bucketed retention after a completed cold move;
  * advancing in rounds and watching covered_until move on bucket bounds;
  * handling sealed writes (sealed_write), interior Totals (inexact_totals)
    and refused raw issuance (raw_unavailable);
  * boundary queries and unselected sources staying fully available;
  * finishing reclamation and reading the exact merged Totals under budget.

Run: python3 -I retention_demo.py
"""
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from budget_db import (HistoryUnavailable, MetricStore, Record, Totals,
                       UsageStatement)


def main():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        main_db = root / 'metrics.db'
        archive_db = root / 'archive.db'
        statements = root / 'statements'
        statements.mkdir()

        MetricStore(archive_db)
        store = MetricStore(main_db)

        # Four north readings in the first 8-tick bucket [0, 8), four more in
        # the later cold bucket [8, 16), and an unselected probe-like source.
        store.run([Record(t, 'north', 1) for t in range(0, 16, 2)]
                  + [Record(2, 'south', 10), Record(4, 'south', 10)],
                  budget=1_000_000)
        store.begin_move(archive_db, 0, 16)
        while not store.advance_move(256).done:
            pass

        # Retire exactly [0, 8) as one 8-wide bucket, selected source north.
        store.begin_retention(['north'], 0, 8, 8, budget=1_000_000)
        print('status after begin:', store.retention_status(budget=1_000_000))
        print('Totals(1) before any reclamation:',
              store.run([Totals(1)], budget=1_000_000)[0])

        # One round touches two keys: their count/sum become persistent and
        # their raw rows are reclaimed; the whole bucket enters the prefix.
        step = store.advance_retention(2, budget=1_000_000)
        print('advance round:', step)
        print('status after round:', store.retention_status(budget=1_000_000))

        # A late backfill into the now-covered bucket is rejected before the
        # duplicate-key check, even though two raw rows still remain.
        try:
            store.run([Record(1, 'north', 7)], budget=1_000_000)
        except HistoryUnavailable as error:
            print('backfill north@1 ->', error.reason)

        # A Totals since strictly inside the covered bucket is not exact.
        try:
            store.run([Totals(1)], budget=1_000_000)
        except HistoryUnavailable as error:
            print('Totals(1) ->', error.reason)

        # Boundary starts stay exact: the persistent fold joins the remaining
        # raw rows, and the later bucket plus the unselected source are whole.
        print('Totals(0) at bucket boundary:',
              store.run([Totals(0)], budget=1_000_000)[0])
        print('Totals(8) at the next boundary:',
              store.run([Totals(8)], budget=1_000_000)[0])

        # Raw issuance for the covered range is refused for north and creates
        # no file; the unselected south source is issued as normal.
        blocked = statements / 'north-0-3.db'
        try:
            store.issue_usage('plant-A', 'north03', ['north'], 0, 3, blocked,
                              budget=1_000_000)
        except HistoryUnavailable as error:
            print('issue north [0,3) ->', error.reason,
                  'file created:', blocked.exists())

        south_file = statements / 'south-0-8.db'
        store.issue_usage('plant-A', 'south08', ['south'], 0, 8, south_file,
                          budget=1_000_000)
        print('issue south [0,8) rows:', UsageStatement(south_file).rows())

        # A request starting at the covered upper bound delivers raw readings.
        boundary_file = statements / 'north-8-10.db'
        store.issue_usage('plant-A', 'north810', ['north'], 8, 10, boundary_file,
                          budget=1_000_000)
        print('issue north [8,10) rows:', UsageStatement(boundary_file).rows())

        # Finish reclaiming the bucket in further rounds; then the summary is
        # the exact compressed replacement for all retired raw keys.
        while True:
            step = store.advance_retention(256, budget=1_000_000)
            if step.done:
                break
        print('final advance:', step)
        print('final Totals(0) with budget=4096:',
              store.run([Totals(0)], budget=4096)[0])
        print('retention demo OK')


if __name__ == '__main__':
    main()
