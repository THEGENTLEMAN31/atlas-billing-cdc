"""Collect lakehouse metrics used to prove the chaos scenarios.

Single Spark session, JSON output:
  - Bronze event count and exact duplicate payloads (extra rows beyond first)
  - Silver current-state counts / sums + duplicate PK sanity check
  - Quarantine events grouped by reason
  - Customer schema columns + non-null promo_code count (schema evolution)
  - Gold tables counts
  - Optional GDPR check for deleted customer ids (absent in Silver & Gold,
    subscription history preserved)

Usage:
  python chaos_checks.py --output /opt/evidence/chaos-02-after.json
  python chaos_checks.py --deleted-ids cus_000001,cus_000002 --output ...
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone
from typing import Any

from streaming.cdc_streaming import BRONZE_TABLE, CATALOG, build_spark

SILVER_TABLES = ["plans", "customers", "subscriptions", "invoices", "payments"]
GOLD_TABLES = [
    "dim_plan",
    "dim_customer",
    "dim_subscription_scd2",
    "dim_subscription_current",
    "fct_invoices",
    "fct_payments",
    "mart_mrr_daily",
    "mart_mrr_movements",
    "ml_churn_features",
]


def scalar(spark, sql: str) -> Any:
    return spark.sql(sql).first()[0]


def table_exists(spark, name: str) -> bool:
    try:
        return bool(spark.catalog.tableExists(name))
    except Exception:  # noqa: BLE001
        return False


def collect(spark, deleted_ids: list[str]) -> dict[str, Any]:
    out: dict[str, Any] = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "bronze": {},
        "silver": {},
        "quarantine": {},
        "schema": {},
        "gold": {},
    }

    out["bronze"]["events"] = int(scalar(spark, f"SELECT count(*) FROM {BRONZE_TABLE}") or 0)
    out["bronze"]["duplicate_extra_rows"] = int(
        scalar(
            spark,
            f"""
            SELECT coalesce(sum(c - 1), 0) FROM (
                SELECT count(*) AS c FROM {BRONZE_TABLE}
                GROUP BY topic, kafka_key, raw_value
                HAVING count(*) > 1
            )
            """,
        )
        or 0
    )
    out["bronze"]["duplicate_groups"] = int(
        scalar(
            spark,
            f"""
            SELECT count(*) FROM (
                SELECT 1 FROM {BRONZE_TABLE}
                GROUP BY topic, kafka_key, raw_value
                HAVING count(*) > 1
            )
            """,
        )
        or 0
    )

    for table in SILVER_TABLES:
        target = f"{CATALOG}.silver.{table}"
        out["silver"][table] = int(scalar(spark, f"SELECT count(*) FROM {target}") or 0)
    out["silver"]["invoices_sum"] = int(
        scalar(spark, f"SELECT coalesce(sum(amount_cents), 0) FROM {CATALOG}.silver.invoices") or 0
    )
    out["silver"]["payments_sum"] = int(
        scalar(spark, f"SELECT coalesce(sum(amount_cents), 0) FROM {CATALOG}.silver.payments") or 0
    )
    out["silver"]["payments_succeeded_sum"] = int(
        scalar(
            spark,
            f"SELECT coalesce(sum(amount_cents), 0) FROM {CATALOG}.silver.payments WHERE status = 'succeeded'",
        )
        or 0
    )
    out["silver"]["duplicate_pk_customers"] = int(
        scalar(
            spark,
            f"SELECT count(*) FROM (SELECT customer_id FROM {CATALOG}.silver.customers "
            f"GROUP BY customer_id HAVING count(*) > 1)",
        )
        or 0
    )
    out["silver"]["duplicate_pk_invoices"] = int(
        scalar(
            spark,
            f"SELECT count(*) FROM (SELECT invoice_id FROM {CATALOG}.silver.invoices "
            f"GROUP BY invoice_id HAVING count(*) > 1)",
        )
        or 0
    )
    out["silver"]["tombstones"] = int(
        scalar(spark, f"SELECT count(*) FROM {CATALOG}.silver.cdc_tombstones") or 0
    )

    qrows = spark.sql(
        f"SELECT error_reason, count(*) AS events FROM {CATALOG}.silver.quarantine_events "
        f"GROUP BY error_reason ORDER BY events DESC, error_reason"
    ).collect()
    out["quarantine"]["by_reason"] = {r["error_reason"]: int(r["events"]) for r in qrows}
    out["quarantine"]["total"] = int(
        scalar(spark, f"SELECT count(*) FROM {CATALOG}.silver.quarantine_events") or 0
    )

    customers_cols = spark.table(f"{CATALOG}.silver.customers").schema.fieldNames()
    out["schema"]["customers_columns"] = customers_cols
    if "promo_code" in customers_cols:
        out["schema"]["promo_code_non_null"] = int(
            scalar(
                spark,
                f"SELECT count(*) FROM {CATALOG}.silver.customers WHERE promo_code IS NOT NULL",
            )
            or 0
        )
        out["schema"]["promo_code_sample"] = [
            r.asDict()
            for r in spark.sql(
                f"SELECT customer_id, promo_code FROM {CATALOG}.silver.customers "
                f"WHERE promo_code IS NOT NULL ORDER BY customer_id LIMIT 3"
            ).collect()
        ]
    else:
        out["schema"]["promo_code_non_null"] = 0

    for table in GOLD_TABLES:
        target = f"{CATALOG}.gold.{table}"
        if table_exists(spark, target):
            out["gold"][table] = int(scalar(spark, f"SELECT count(*) FROM {target}") or 0)
        else:
            out["gold"][table] = None

    # Gold customer schema mirrors Silver schema evolution after dbt run.
    dim_customer = f"{CATALOG}.gold.dim_customer"
    if out["gold"].get("dim_customer") is not None:
        gold_cols = spark.table(dim_customer).schema.fieldNames()
        out["gold"]["dim_customer_columns"] = gold_cols
        if "promo_code" in gold_cols:
            out["gold"]["dim_customer_promo_code_non_null"] = int(
                scalar(spark, f"SELECT count(*) FROM {dim_customer} WHERE promo_code IS NOT NULL") or 0
            )
        else:
            out["gold"]["dim_customer_promo_code_non_null"] = 0

    # Latest MRR total (all plans, latest metric_date) when mart exists.
    if out["gold"].get("mart_mrr_daily") is not None:
        row = spark.sql(
            f"""
            SELECT metric_date, sum(mrr_cents) AS mrr_cents,
                   sum(past_due_mrr_cents) AS past_due_mrr_cents,
                   sum(active_subscriptions) AS active_subscriptions
            FROM {CATALOG}.gold.mart_mrr_daily
            GROUP BY metric_date ORDER BY metric_date DESC LIMIT 1
            """
        ).first()
        if row is not None:
            out["gold"]["latest_mrr"] = {
                "metric_date": str(row["metric_date"]),
                "mrr_cents": int(row["mrr_cents"] or 0),
                "past_due_mrr_cents": int(row["past_due_mrr_cents"] or 0),
                "active_subscriptions": int(row["active_subscriptions"] or 0),
            }

    if deleted_ids:
        quoted = ", ".join("'" + i.replace("'", "''") + "'" for i in deleted_ids)
        gdpr: dict[str, Any] = {
            "deleted_ids": deleted_ids,
            "present_in_silver_customers": int(
                scalar(spark, f"SELECT count(*) FROM {CATALOG}.silver.customers WHERE customer_id IN ({quoted})")
                or 0
            ),
            "subscriptions_of_deleted": int(
                scalar(
                    spark,
                    f"SELECT count(*) FROM {CATALOG}.silver.subscriptions WHERE customer_id IN ({quoted})",
                )
                or 0
            ),
            "invoices_of_deleted_subscriptions": int(
                scalar(
                    spark,
                    f"""
                    SELECT count(*) FROM {CATALOG}.silver.invoices i
                    JOIN {CATALOG}.silver.subscriptions s ON s.subscription_id = i.subscription_id
                    WHERE s.customer_id IN ({quoted})
                    """,
                )
                or 0
            ),
            "present_in_tombstones": int(
                scalar(
                    spark,
                    f"SELECT count(*) FROM {CATALOG}.silver.cdc_tombstones "
                    f"WHERE table_name = 'customers' AND pk IN ({quoted})",
                )
                or 0
            ),
        }
        if out["gold"].get("dim_customer") is not None:
            gdpr["present_in_gold_dim_customer"] = int(
                scalar(
                    spark,
                    f"SELECT count(*) FROM {CATALOG}.gold.dim_customer WHERE customer_id IN ({quoted})",
                )
                or 0
            )
        else:
            gdpr["present_in_gold_dim_customer"] = None
        out["gdpr"] = gdpr
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Atlas chaos lakehouse checks")
    parser.add_argument("--output", default="")
    parser.add_argument("--deleted-ids", default="")
    args = parser.parse_args(argv)
    deleted = [x.strip() for x in args.deleted_ids.split(",") if x.strip()]

    spark = build_spark("atlas-chaos-checks")
    try:
        payload = collect(spark, deleted)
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
