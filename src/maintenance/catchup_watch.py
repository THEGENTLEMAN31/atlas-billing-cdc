"""Wait until Silver catches up to the PostgreSQL expected state after a CDC outage.

Starts a SparkSession, waits for a marker file (created right after Debezium
restarts), then polls Silver counts/sums until they match the expected JSON.
Reports the catch-up duration (MTTR) as JSON.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone

from streaming.cdc_streaming import CATALOG, build_spark

QUERY = f"""
SELECT
  (SELECT count(*) FROM {CATALOG}.silver.plans) AS plans,
  (SELECT count(*) FROM {CATALOG}.silver.customers) AS customers,
  (SELECT count(*) FROM {CATALOG}.silver.subscriptions) AS subscriptions,
  (SELECT count(*) FROM {CATALOG}.silver.invoices) AS invoices,
  (SELECT count(*) FROM {CATALOG}.silver.payments) AS payments,
  (SELECT coalesce(sum(amount_cents), 0) FROM {CATALOG}.silver.invoices) AS invoices_sum,
  (SELECT coalesce(sum(amount_cents), 0) FROM {CATALOG}.silver.payments) AS payments_sum
"""


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--expected", required=True)
    parser.add_argument("--marker", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--timeout", type=int, default=240)
    args = parser.parse_args(argv)

    with open(args.expected, encoding="utf-8") as fh:
        expected = json.load(fh)
    spark = build_spark("atlas-catchup-watch")
    try:
        print("READY waiting for marker", flush=True)
        while not os.path.exists(args.marker):
            time.sleep(0.2)
        started = time.time()
        deadline = started + args.timeout
        last: dict = {}
        converged = False
        while time.time() < deadline:
            row = spark.sql(QUERY).first().asDict()
            last = {k: int(v or 0) for k, v in row.items()}
            if all(last.get(k) == int(expected.get(k, 0)) for k in last):
                converged = True
                break
            time.sleep(1.0)
        elapsed = round(time.time() - started, 2)
        payload = {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "converged": converged,
            "catchup_seconds": elapsed if converged else None,
            "waited_seconds": elapsed,
            "expected": {k: int(v) for k, v in expected.items()},
            "observed": last,
        }
        with open(args.output, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2)
        print(json.dumps(payload, indent=2), flush=True)
        return 0 if converged else 1
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
