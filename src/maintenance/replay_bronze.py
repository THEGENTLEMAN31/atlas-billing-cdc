"""Deterministic Bronze -> Silver replay.

Replays all (or one table's) Bronze CDC events through the exact same Silver
MERGE logic as the streaming job. Used by chaos scenario 3 to prove idempotency:
counts and amount sums before/after replay must be identical.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from typing import Any

from streaming.cdc_streaming import BRONZE_TABLE, CATALOG, build_spark, process_events

TABLES = ["plans", "customers", "subscriptions", "invoices", "payments"]


def snapshot_metrics(spark) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for t in TABLES:
        out[f"{t}_count"] = int(spark.sql(f"SELECT count(*) AS c FROM {CATALOG}.silver.{t}").first()["c"] or 0)
    out["invoices_amount_cents_sum"] = int(
        spark.sql(f"SELECT coalesce(sum(amount_cents), 0) AS s FROM {CATALOG}.silver.invoices").first()["s"] or 0
    )
    out["payments_amount_cents_sum"] = int(
        spark.sql(f"SELECT coalesce(sum(amount_cents), 0) AS s FROM {CATALOG}.silver.payments").first()["s"] or 0
    )
    out["payments_succeeded_sum"] = int(
        spark.sql(
            f"SELECT coalesce(sum(amount_cents), 0) AS s FROM {CATALOG}.silver.payments WHERE status = 'succeeded'"
        ).first()["s"]
        or 0
    )
    out["quarantine_count"] = int(
        spark.sql(f"SELECT count(*) AS c FROM {CATALOG}.silver.quarantine_events").first()["c"] or 0
    )
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Replay Bronze CDC events into Silver")
    parser.add_argument("--table", default="", help="optional single table to replay (e.g. invoices)")
    parser.add_argument("--output", default="", help="optional JSON report path")
    args = parser.parse_args(argv)

    spark = build_spark("atlas-replay-bronze")
    try:
        before = snapshot_metrics(spark)
        query = f"SELECT topic, partition_id, event_offset, kafka_key, raw_value FROM {BRONZE_TABLE}"
        if args.table:
            query += f" WHERE table_name = '{args.table}'"
        query += " ORDER BY partition_id, event_offset"
        rows = spark.sql(query).collect()
        messages = [
            (r["topic"], r["partition_id"], r["event_offset"], r["kafka_key"], r["raw_value"]) for r in rows
        ]
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        stats = process_events(spark, messages, now)
        after = snapshot_metrics(spark)
        identical = all(before[k] == after[k] for k in before)
        payload = {
            "generated_at": now.isoformat(),
            "replayed_events": len(messages),
            "stats": stats,
            "before": before,
            "after": after,
            "identical": identical,
        }
        text = json.dumps(payload, indent=2)
        print(text)
        if args.output:
            os.makedirs(os.path.dirname(args.output), exist_ok=True)
            with open(args.output, "w", encoding="utf-8") as fh:
                fh.write(text + "\n")
        return 0 if identical else 1
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
