"""Iceberg maintenance: compaction (rewrite_data_files), snapshot expiry and
file-level metrics used by the chaos benchmarks.

Usage (inside the dbt/spark image):
    python /opt/app/src/maintenance/maintenance.py optimize --output /opt/evidence/compaction.json
    python /opt/app/src/maintenance/maintenance.py expire --retain-last 5
    python /opt/app/src/maintenance/maintenance.py stats
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from typing import Any

from streaming.cdc_streaming import CATALOG, build_spark

TABLES = [
    f"{CATALOG}.bronze.cdc_events",
    f"{CATALOG}.silver.customers",
    f"{CATALOG}.silver.plans",
    f"{CATALOG}.silver.subscriptions",
    f"{CATALOG}.silver.invoices",
    f"{CATALOG}.silver.payments",
    f"{CATALOG}.silver.quarantine_events",
    f"{CATALOG}.silver.cdc_tombstones",
]


def table_stats(spark, table: str) -> dict[str, Any]:
    try:
        row = spark.sql(
            f"SELECT count(*) AS file_count, coalesce(sum(file_size_in_bytes), 0) AS total_bytes, "
            f"coalesce(avg(file_size_in_bytes), 0) AS avg_bytes FROM {table}.files"
        ).first()
        records = spark.sql(f"SELECT count(*) AS c FROM {table}").first()["c"]
        return {
            "table": table,
            "file_count": int(row["file_count"] or 0),
            "total_bytes": int(row["total_bytes"] or 0),
            "avg_file_bytes": float(row["avg_bytes"] or 0),
            "row_count": int(records or 0),
        }
    except Exception as exc:  # noqa: BLE001
        return {"table": table, "error": str(exc)}


def timed_count(spark, table: str) -> dict[str, Any]:
    t0 = time.perf_counter()
    spark.sql(f"SELECT count(*) AS c, count(DISTINCT 1) AS d FROM {table}").collect()
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    return {"table": table, "query_ms": round(elapsed_ms, 2)}


def snapshot_stats(spark) -> dict[str, list[dict[str, Any]]]:
    out: dict[str, list[dict[str, Any]]] = {}
    tables = [t for t in TABLES]
    for table in tables:
        try:
            rows = spark.sql(
                f"SELECT snapshot_id, committed_at, operation, summary['added-records'] AS added_records, "
                f"summary['deleted-records'] AS deleted_records FROM {table}.snapshots "
                f"ORDER BY committed_at DESC LIMIT 20"
            ).collect()
            out[table] = [
                {
                    "snapshot_id": int(r["snapshot_id"]),
                    "committed_at": str(r["committed_at"]),
                    "operation": r["operation"],
                    "added_records": r["added_records"],
                    "deleted_records": r["deleted_records"],
                }
                for r in rows
            ]
        except Exception as exc:  # noqa: BLE001
            out[table] = [{"error": str(exc)}]
    return out


def optimize(spark, tables: list[str], min_input_files: int, target_size_bytes: int) -> list[dict[str, Any]]:
    results = []
    for table in tables:
        before = table_stats(spark, table)
        latency_before = timed_count(spark, table)
        t0 = time.perf_counter()
        try:
            # binpack compaction: merge small files without sorting data.
            out = spark.sql(
                f"CALL {CATALOG}.system.rewrite_data_files("
                f"table => '{table}', strategy => 'binpack', "
                f"options => map('min-input-files', '{min_input_files}', "
                f"'target-file-size-bytes', '{target_size_bytes}'))"
            ).collect()
            rewritten = int(out[0]["rewritten_data_files_count"]) if out else 0
            added = int(out[0]["added_data_files_count"]) if out else 0
            error = None
        except Exception as exc:  # noqa: BLE001
            rewritten = 0
            added = 0
            error = str(exc)
        duration_ms = (time.perf_counter() - t0) * 1000.0
        after = table_stats(spark, table)
        latency_after = timed_count(spark, table)
        results.append(
            {
                "table": table,
                "before": before,
                "after": after,
                "rewritten_data_files_count": rewritten,
                "added_data_files_count": added,
                "duration_ms": round(duration_ms, 2),
                "query_latency_before_ms": latency_before["query_ms"],
                "query_latency_after_ms": latency_after["query_ms"],
                "error": error,
            }
        )
    return results


def expire(spark, retain_last: int, older_than_days: int) -> list[dict[str, Any]]:
    results = []
    older_than = (datetime.now(timezone.utc) - timedelta(days=older_than_days)).strftime("%Y-%m-%d %H:%M:%S")
    for table in TABLES:
        try:
            out = spark.sql(
                f"CALL {CATALOG}.system.expire_snapshots("
                f"table => '{table}', older_than => TIMESTAMP '{older_than}', retain_last => {retain_last})"
            ).collect()
            deleted_data = int(out[0]["deleted_data_files_count"]) if out else 0
            deleted_manifest = int(out[0]["deleted_manifest_files_count"]) if out else 0
            results.append(
                {
                    "table": table,
                    "deleted_data_files_count": deleted_data,
                    "deleted_manifest_files_count": deleted_manifest,
                    "error": None,
                }
            )
        except Exception as exc:  # noqa: BLE001
            results.append({"table": table, "error": str(exc)})
    return results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Atlas Iceberg maintenance")
    sub = parser.add_subparsers(dest="cmd", required=True)
    p_opt = sub.add_parser("optimize")
    p_opt.add_argument("--tables", default="bronze,silver")
    p_opt.add_argument("--min-input-files", type=int, default=2)
    p_opt.add_argument("--target-size-bytes", type=int, default=16 * 1024 * 1024)
    p_opt.add_argument("--output", default="")
    p_exp = sub.add_parser("expire")
    p_exp.add_argument("--retain-last", type=int, default=5)
    p_exp.add_argument("--older-than-days", type=int, default=30)
    p_exp.add_argument("--output", default="")
    p_st = sub.add_parser("stats")
    p_st.add_argument("--output", default="")
    p_snap = sub.add_parser("snapshots")
    p_snap.add_argument("--output", default="")
    args = parser.parse_args(argv)

    spark = build_spark(f"atlas-maintenance-{args.cmd}")
    try:
        if args.cmd == "optimize":
            wanted = [t.strip() for t in args.tables.split(",")]
            tables = []
            if "bronze" in wanted:
                tables.append(f"{CATALOG}.bronze.cdc_events")
            if "silver" in wanted:
                tables.extend(t for t in TABLES if t.startswith(f"{CATALOG}.silver."))
            if "gold" in wanted:
                tables.extend(
                    [
                        f"{CATALOG}.gold.dim_customer",
                        f"{CATALOG}.gold.fct_invoices",
                        f"{CATALOG}.gold.fct_payments",
                        f"{CATALOG}.gold.mart_mrr_daily",
                    ]
                )
            payload: Any = {
                "generated_at": datetime.now(timezone.utc).isoformat(),
                "command": "optimize",
                "results": optimize(spark, tables, args.min_input_files, args.target_size_bytes),
            }
        elif args.cmd == "expire":
            payload = {
                "generated_at": datetime.now(timezone.utc).isoformat(),
                "command": "expire",
                "results": expire(spark, args.retain_last, args.older_than_days),
            }
        elif args.cmd == "snapshots":
            payload = snapshot_stats(spark)
        else:
            payload = {
                "generated_at": datetime.now(timezone.utc).isoformat(),
                "tables": [table_stats(spark, t) for t in TABLES],
            }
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
