"""Helper executed in an independent process by test_usage_statement.py.

Settles one usage statement against an already-initialized ledger and exits
inside after_charge, so the test can prove the posting survived the process
death and is redelivered by the replay path. Run with python -I and explicit
paths: the process never opens the original metric library.
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from budget_db import UsageLedger, UsageStatement  # noqa: E402


def main():
    ledger_path, statement_path, origin, period_size, budget = sys.argv[1:6]
    ledger = UsageLedger(ledger_path, origin, period_size=int(period_size))
    statement = UsageStatement(statement_path)

    def stop_here():
        # The new posting must already be readable through an independent
        # instance before the process disappears.
        probe = UsageLedger(ledger_path, origin, period_size=int(period_size))
        assert (origin, statement.statement_id) in probe.settled()
        os._exit(17)

    ledger.settle(statement, budget=int(budget), after_charge=stop_here)


if __name__ == '__main__':
    main()
