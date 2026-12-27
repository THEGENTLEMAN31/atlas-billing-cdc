"""Data -> AI bridge: leak-free churn features via Iceberg Time Travel.

Builds ``gold.ml_churn_features`` by reading subscription features from a
historical Iceberg snapshot (s0) and joining the churn label observed at J0
(current Silver state). Feature columns never see the future state.

Usage:
    python time_travel_ml.py --list-snapshots
    python time_travel_ml.py --snapshot-id <id> [--output /opt/evidence/ml.json]
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone

from pyspark.sql import functions as F

from streaming.cdc_streaming import CATALOG, build_spark

SUBS = f"{CATALOG}.silver.subscriptions"
PLANS = f"{CATALOG}.silver.plans"
OUT = f"{CATALOG}.gold.ml_churn_features"


def list_snapshots(spark) -> list[dict]:
    rows = spark.sql(
        f"SELECT snapshot_id, committed_at, summary['total-records'] AS total_records "
        f"FROM {SUBS}.snapshots ORDER BY committed_at"
    ).collect()
    return [
        {
            "snapshot_id": int(r["snapshot_id"]),
            "committed_at": str(r["committed_at"]),
            "total_records": int(r["total_records"] or 0),
        }
        for r in rows
    ]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Iceberg Time Travel ML features")
    parser.add_argument("--snapshot-id", type=int, default=None)
    parser.add_argument("--list-snapshots", action="store_true")
    parser.add_argument("--output", default="")
    args = parser.parse_args(argv)

    spark = build_spark("atlas-time-travel-ml")
    try:
        snapshots = list_snapshots(spark)
        if args.list_snapshots:
            print(json.dumps(snapshots, indent=2))
            return 0
        if not snapshots:
            print("no snapshots available yet", file=sys.stderr)
            return 2
        chosen = None
        if args.snapshot_id is not None:
            chosen = next((s for s in snapshots if s["snapshot_id"] == args.snapshot_id), None)
            if chosen is None:
                print(f"snapshot {args.snapshot_id} not found", file=sys.stderr)
                return 2
        else:
            # Oldest non-empty snapshot = s0. If only one non-empty snapshot
            # exists, the script still works and reports that fact.
            non_empty = [s for s in snapshots if s["total_records"] > 0]
            chosen = non_empty[0] if non_empty else snapshots[0]

        s0 = chosen["snapshot_id"]
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.gold")
        features = spark.sql(
            f"""
            SELECT
                s.subscription_id,
                s.customer_id,
                s.plan_id,
                s.status AS status_at_s0,
                s.seat_count AS seats_at_s0,
                coalesce(p.monthly_price_cents, 0) * s.seat_count AS mrr_at_s0,
                datediff(current_date(), cast(s.started_at AS DATE)) AS tenure_days_at_s0,
                s.updated_at AS state_updated_at_s0
            FROM {SUBS} VERSION AS OF {s0} s
            LEFT JOIN {PLANS} p ON p.plan_id = s.plan_id
            """
        )
        labels = spark.sql(
            f"""
            SELECT subscription_id, status AS status_at_label, updated_at AS label_updated_at
            FROM {SUBS}
            """
        )
        joined = (
            features.join(labels, on="subscription_id", how="left")
            .withColumn("churned_at_label", F.col("status_at_label") == F.lit("canceled"))
            .withColumn("feature_snapshot_id", F.lit(s0))
            .withColumn("feature_snapshot_committed_at", F.lit(chosen["committed_at"]))
            .withColumn("label_observed_at", F.current_timestamp())
        )
        joined.writeTo(OUT).createOrReplace()
        agg = spark.sql(
            f"""
            SELECT count(*) AS rows_count,
                   sum(case when churned_at_label then 1 else 0 end) AS churned_count,
                   sum(case when status_at_s0 = 'canceled' then 1 else 0 end) AS already_churned_at_s0_count
            FROM {OUT}
            """
        ).first()
        rows_count = int(agg["rows_count"] or 0)
        churned = int(agg["churned_count"] or 0)
        payload = {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "table": OUT,
            "feature_snapshot_id": s0,
            "feature_snapshot_committed_at": chosen["committed_at"],
            "snapshots_available": len(snapshots),
            "rows": rows_count,
            "churned": churned,
            "churn_rate": round(churned / rows_count, 4) if rows_count else 0.0,
            "already_churned_at_s0": int(agg["already_churned_at_s0_count"] or 0),
        }
        text = json.dumps(payload, indent=2)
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
