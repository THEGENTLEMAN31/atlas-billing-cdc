#!/usr/bin/env bash
# Chaos scenario 2: live schema evolution (ALTER TABLE ADD COLUMN) + at-least-once
# duplicate delivery + late events on Kafka. Proves:
#  - Iceberg/Spark picks up customers.promo_code via ALTER TABLE ADD COLUMNS
#  - dbt Gold exposes the new column on the next run
#  - duplicate payloads exist in Bronze but Silver has no duplicate PKs
#  - late (older source_ts_ms/lsn) events never regress current state
set -euo pipefail
source "$(dirname "$0")/lib.sh"

OUT="$EVIDENCE_DIR"
echo "[chaos-02] freezing generator and draining pending micro-batches"
freeze_generator 30

echo "[chaos-02] capturing stable baseline"
dbt_python /opt/app/src/maintenance/chaos_checks.py --output /opt/evidence/chaos02-before.json >/dev/null
cp "$OUT/chaos02-before.json" "$OUT/_chaos02-before.json"
assert_silver_matches_pg "$OUT/chaos02-before.json"

echo "[chaos-02] applying online DDL and backfilling promo_code"
psql_cmd "ALTER TABLE customers ADD COLUMN IF NOT EXISTS promo_code text" >/dev/null
psql_cmd "UPDATE customers SET promo_code = 'PROMO-' || upper(substr(customer_id, 5, 4)) WHERE promo_code IS NULL" >/dev/null
PG_PROMO_COUNT="$(psql_cmd "SELECT count(*) FROM customers WHERE promo_code IS NOT NULL")"
wait_spark_trigger 25

echo "[chaos-02] injecting 25 duplicate records and 15 late events into Kafka"
run_generator --inject-duplicates 25 --inject-late 15 > /tmp/chaos02-inject.log 2>&1 || {
  echo "injection failed" >&2; tail -30 /tmp/chaos02-inject.log >&2; exit 1;
}
wait_spark_trigger 25

echo "[chaos-02] refreshing Gold with dbt (snapshot + run + test)"
dbt_build /tmp/chaos02-dbt.log

dbt_python /opt/app/src/maintenance/chaos_checks.py --output /opt/evidence/chaos02-after.json >/dev/null
assert_silver_matches_pg "$OUT/chaos02-after.json"

# Post-conditions enforced as hard failures.
jq -e --argjson promo "$PG_PROMO_COUNT" '
  (.schema.customers_columns | index("promo_code")) != null and
  .schema.promo_code_non_null == $promo and
  (.gold.dim_customer_columns | index("promo_code")) != null and
  .gold.dim_customer_promo_code_non_null == $promo and
  .bronze.duplicate_extra_rows >= 25 and
  .silver.duplicate_pk_customers == 0 and
  .silver.duplicate_pk_invoices == 0' "$OUT/chaos02-after.json" >/dev/null || {
  echo "chaos-02 post-conditions failed" >&2
  cat "$OUT/chaos02-after.json" >&2
  exit 1
}

jq -n \
  --arg generated_at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  --argjson injected_duplicates 25 \
  --argjson injected_late 15 \
  --argjson pg_promo_count "$PG_PROMO_COUNT" \
  --slurpfile before "$OUT/chaos02-before.json" \
  --slurpfile after "$OUT/chaos02-after.json" \
  '{
    scenario: "02_schema_evolution_duplicates_late",
    generated_at: $generated_at,
    injected_duplicates: $injected_duplicates,
    injected_late: $injected_late,
    pg_promo_count: $pg_promo_count,
    before: $before[0],
    after: $after[0],
    result: {
      bronze_events_before: $before[0].bronze.events,
      bronze_events_after: $after[0].bronze.events,
      duplicate_extra_rows_in_bronze: $after[0].bronze.duplicate_extra_rows,
      silver_rows_stable: (($before[0].silver.plans == $after[0].silver.plans) and
                           ($before[0].silver.customers == $after[0].silver.customers) and
                           ($before[0].silver.subscriptions == $after[0].silver.subscriptions) and
                           ($before[0].silver.invoices == $after[0].silver.invoices) and
                           ($before[0].silver.payments == $after[0].silver.payments) and
                           ($before[0].silver.invoices_sum == $after[0].silver.invoices_sum) and
                           ($before[0].silver.payments_sum == $after[0].silver.payments_sum)),
      promo_code_silver_non_null: $after[0].schema.promo_code_non_null,
      promo_code_gold_non_null: $after[0].gold.dim_customer_promo_code_non_null,
      duplicate_pk_customers: $after[0].silver.duplicate_pk_customers,
      duplicate_pk_invoices: $after[0].silver.duplicate_pk_invoices
    }
  }' > "$OUT/chaos-02.json"

resume_generator
echo "[chaos-02] wrote $OUT/chaos-02.json"
jq '.result' "$OUT/chaos-02.json"
