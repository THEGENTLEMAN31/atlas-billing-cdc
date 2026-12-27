"""Collect a JSON evidence snapshot from the local Iceberg lakehouse.

Usage:
    python evidence.py --output /opt/evidence/local-evidence.json
    python evidence.py --sql "SELECT count(*) AS c FROM local.gold.dim_customer"
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from typing import Any

from streaming.cdc_streaming import CATALOG, build_spark

SILVER_TABLES = ["plans", "customers", "subscriptions", "invoices", "payments", "quarantine_events", "cdc_tombstones"]
GOLD_TABLES = [
    "dim_customer",
    "dim_plan",
    "dim_subscription_scd2",
    "dim_subscription_current",
    "fct_invoices",
    "fct_payments",
    "mart_mrr_daily",
    "mart_mrr_movements",
    "ml_churn_features",
]


def rows_to_dicts(rows) -> list[dict[str, Any]]:
    out = []
    for r in rows:
        d = r.asDict(recursive=True)
        out.append({k: (str(v) if hasattr(v, "isoformat") else v) for k, v in d.items()})
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Collect Atlas lakehouse evidence")
    parser.add_argument("--output", default="")
    parser.add_argument("--sql", default="")
    args = parser.parse_args(argv)

    spark = build_spark("atlas-evidence")
    try:
        if args.sql:
            rows = rows_to_dicts(spark.sql(args.sql).collect())
            print(json.dumps(rows, indent=2, default=str))
            return 0
        payload: dict[str, Any] = {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "bronze": {},
            "silver": {},
            "gold": {},
            "files": {},
            "quarantine_by_reason": [],
        }
        payload["bronze"]["cdc_events_rows"] = int(
            spark.sql(f"SELECT count(*) AS c FROM {CATALOG}.bronze.cdc_events").first()["c"] or 0
        )
        payload["bronze"]["by_table"] = rows_to_dicts(
            spark.sql(
                f"SELECT table_name, op, count(*) AS events FROM {CATALOG}.bronze.cdc_events "
                f"GROUP BY table_name, op ORDER BY table_name, op"
            ).collect()
        )
        for t in SILVER_TABLES:
            target = f"{CATALOG}.silver.{t}"
            try:
                payload["silver"][t] = int(spark.sql(f"SELECT count(*) AS c FROM {target}").first()["c"] or 0)
            except Exception as exc:  # noqa: BLE001
                payload["silver"][t] = {"error": str(exc)}
        payload["silver"]["invoices_amount_cents_sum"] = int(
            spark.sql(f"SELECT coalesce(sum(amount_cents), 0) AS s FROM {CATALOG}.silver.invoices").first()["s"] or 0
        )
        payload["silver"]["payments_amount_cents_sum"] = int(
            spark.sql(f"SELECT coalesce(sum(amount_cents), 0) AS s FROM {CATALOG}.silver.payments").first()["s"] or 0
        )
        payload["silver"]["payments_succeeded_amount_cents_sum"] = int(
            spark.sql(
                f"SELECT coalesce(sum(amount_cents), 0) AS s FROM {CATALOG}.silver.payments WHERE status = 'succeeded'"
            ).first()["s"]
            or 0
        )
        for t in GOLD_TABLES:
            target = f"{CATALOG}.gold.{t}"
            try:
                payload["gold"][t] = int(spark.sql(f"SELECT count(*) AS c FROM {target}").first()["c"] or 0)
            except Exception:  # noqa: BLE001 - optional tables may not exist yet
                payload["gold"][t] = None
        try:
            payload["quarantine_by_reason"] = rows_to_dicts(
                spark.sql(
                    f"SELECT error_reason, count(*) AS events FROM {CATALOG}.silver.quarantine_events "
                    f"GROUP BY error_reason ORDER BY events DESC"
                ).collect()
            )
        except Exception:  # noqa: BLE001
            pass
        file_targets = [
            f"{CATALOG}.bronze.cdc_events",
            f"{CATALOG}.silver.customers",
            f"{CATALOG}.silver.subscriptions",
            f"{CATALOG}.silver.invoices",
            f"{CATALOG}.silver.payments",
            f"{CATALOG}.silver.quarantine_events",
        ]
        for table in file_targets:
            try:
                row = spark.sql(
                    f"SELECT count(*) AS files, coalesce(sum(file_size_in_bytes), 0) AS bytes, "
                    f"coalesce(avg(file_size_in_bytes), 0) AS avg_bytes FROM {table}.files"
                ).first()
                snap = spark.sql(
                    f"SELECT snapshot_id, committed_at FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1"
                ).first()
                payload["files"][table] = {
                    "files": int(row["files"] or 0),
                    "bytes": int(row["bytes"] or 0),
                    "avg_bytes": round(float(row["avg_bytes"] or 0), 2),
                    "latest_snapshot_id": int(snap["snapshot_id"]) if snap else None,
                    "latest_snapshot_at": str(snap["committed_at"]) if snap else None,
                }
            except Exception as exc:  # noqa: BLE001
                payload["files"][table] = {"error": str(exc)}
        if payload["gold"].get("mart_mrr_daily") is not None:
            payload["gold"]["mart_mrr_daily_rows"] = rows_to_dicts(
                spark.sql(
                    f"SELECT * FROM {CATALOG}.gold.mart_mrr_daily ORDER BY metric_date DESC, plan_id LIMIT 20"
                ).collect()
            )
        text = json.dumps(payload, indent=2, default=str)
        print(text)
        if args.output:
            os.makedirs(os.path.dirname(args.output), exist_ok=True)
            with open(args.output, "w", encoding="utf-8") as fh:
                fh.write(text + "\n")
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
