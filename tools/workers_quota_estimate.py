"""Standalone non-dispatch estimate; reads an optional trusted operator report.

No Settings, dotenv, DB, credentials, local accounting or HTTP is used.
Report keys: as_of (aware ISO datetime), used_neurons, source, scope.
Unknown/unvalidated reports produce UNKNOWN; arbitrary report text is never echoed.
"""

import argparse
import json
from datetime import datetime
from pathlib import Path

from app.core.services.generation.provider_foundation.quota import (
    WorkersUsageEvidence,
    workers_account_estimate,
)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--operator-report", type=Path)
    parser.add_argument("--redacted", action="store_true")
    args = parser.parse_args(argv)
    evidence = None
    if args.operator_report:
        try:
            if args.operator_report.stat().st_size > 4096:
                raise ValueError
            data = json.loads(args.operator_report.read_text())
            if set(data) != {"as_of", "used_neurons", "source", "scope"}:
                raise ValueError
            data["as_of"] = datetime.fromisoformat(data["as_of"])
            evidence = WorkersUsageEvidence(**data)
        except Exception:
            pass
    observation = workers_account_estimate(evidence)
    if args.redacted:
        observation = observation.redacted()
    print(observation.model_dump_json())
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
