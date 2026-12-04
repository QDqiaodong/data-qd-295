"""Helper executed in an independent process by retention_acceptance.py.

Runs exactly one ``advance_retention`` round against the original metric
database and prints the resulting ``RetentionResult`` as one JSON line.
Run with ``python -I`` and explicit paths so the script directory is not put
on sys.path automatically.
"""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from budget_db import MetricStore  # noqa: E402


def main():
    db_path = sys.argv[1]
    limit = int(sys.argv[2])
    budget = int(sys.argv[3])
    result = MetricStore(db_path).advance_retention(limit, budget=budget)
    print(json.dumps({'touched': result.touched, 'removed': result.removed,
                      'covered_until': result.covered_until, 'done': result.done}))


if __name__ == '__main__':
    main()
