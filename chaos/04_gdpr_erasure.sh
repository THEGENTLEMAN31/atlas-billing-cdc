#!/usr/bin/env bash
# Chaos scenario 4: GDPR right-to-erasure (op=d tombstone).
# Deletes 3 customers in PostgreSQL, then proves:
#  - Debezium emits op=d, Silver records a tombstone and physically deletes rows
#  - Gold dim_customer lists in dbt no longer contain the erased customers
#  - subscription/invoice history is preserved and MRR marts stay populated
set -euo pipefail
source "$(dirname "$0")/lib.sh"

OUT="$EVIDENCE_DIR"
echo "[chaos-04] freezing generator and draining pending micro-batches"
freeze_generator 30

dbt_python /opt/app/src/maintenance/chaos_checks.py --output /opt/evidence/chaos04-before.json >/dev/null
assert_silver_matches_pg "$OUT/chaos04-before.json"

DELETED_IDS="$(psql_cmd "SELECT string_agg(customer_id, ',' ORDER BY customer_id) FROM (SELECT customer_id FROM customers ORDER BY created_at ASC, customer_id ASC LIMIT 3) s")"
if [ -z "$DELETED_IDS" ]; then echo "no customers to delete" >&2; exit 1; fi
IDS_SQL="$(printf "'%s'," ${DELETED_IDS//,/ }; printf "''")"
SUBS_BEFORE="$(psql_cmd "SELECT count(*) FROM subscriptions WHERE customer_id IN (${IDS_SQL})")"
INVOICES_BEFORE="$(psql_cmd "SELECT count(*) FROM invoices i JOIN subscriptions s ON s.subscription_id = i.subscription_id WHERE s.customer_id IN (${IDS_SQL})")"
echo "[chaos-04] deleting customers: $DELETED_IDS"

run_generator --gdpr-delete 3 > /tmp/chaos04-gdpr.log 2>&1 || {
  echo "gdpr delete failed" >&2; tail -30 /tmp/chaos04-gdpr.log >&2; exit 1;
}
RESIDUAL_PG="$(psql_cmd "SELECT count(*) FROM customers WHERE customer_id IN (${IDS_SQL})")"
if [ "$RESIDUAL_PG" != "0" ]; then
  echo "customers still present in PostgreSQL after GDPR delete: $RESIDUAL_PG" >&2
  exit 1
fi
wait_spark_trigger 30

echo "[chaos-04] rebuilding Gold after deletion (dbt snapshot + run + test)"
dbt_build /tmp/chaos04-dbt.log

dbt_python /opt/app/src/maintenance/chaos_checks.py --deleted-ids "$DELETED_IDS" \
  --output /opt/evidence/chaos04-after.json >/dev/null
assert_silver_matches_pg "$OUT/chaos04-after.json"

SILVER_CUSTOMERS="$(jq '.silver.customers' "$OUT/chaos04-after.json")"
GOLD_CUSTOMERS="$(jq '.gold.dim_customer' "$OUT/chaos04-after.json")"
jq -e --argjson subs "$SUBS_BEFORE" --argjson inv "$INVOICES_BEFORE" --argjson silver_customers "$SILVER_CUSTOMERS" --argjson gold_customers "$GOLD_CUSTOMERS" '
  .gdpr.present_in_silver_customers == 0 and
  .gdpr.present_in_gold_dim_customer == 0 and
  .gdpr.present_in_tombstones == 3 and
  .gdpr.subscriptions_of_deleted == $subs and
  .gdpr.invoices_of_deleted_subscriptions == $inv and
  .gold.dim_customer == $silver_customers and
  .gold.dim_customer == $gold_customers and
  .gold.mart_mrr_daily > 0 and
  (.gold.latest_mrr.mrr_cents // 0) > 0' "$OUT/chaos04-after.json" >/dev/null || {
  echo "chaos-04 post-conditions failed" >&2
  jq '{silver, gold, gdpr}' "$OUT/chaos04-after.json" >&2
  exit 1
}

jq -n \
  --arg generated_at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  --arg deleted_ids "$DELETED_IDS" \
  --argjson subs_before "$SUBS_BEFORE" \
  --argjson invoices_before "$INVOICES_BEFORE" \
  --slurpfile before "$OUT/chaos04-before.json" \
  --slurpfile after "$OUT/chaos04-after.json" \
  '{
    scenario: "04_gdpr_erasure_tombstone",
    generated_at: $generated_at,
    deleted_ids: ($deleted_ids | split(",")),
    subscriptions_of_deleted_before: $subs_before,
    invoices_of_deleted_before: $invoices_before,
    before: $before[0],
    after: $after[0],
    result: {
      deleted_customers_pg_after: 0,
      present_in_silver_customers: $after[0].gdpr.present_in_silver_customers,
      present_in_gold_dim_customer: $after[0].gdpr.present_in_gold_dim_customer,
      present_in_tombstones: $after[0].gdpr.present_in_tombstones,
      subscriptions_preserved: ($after[0].gdpr.subscriptions_of_deleted == $subs_before),
      invoices_preserved: ($after[0].gdpr.invoices_of_deleted_subscriptions == $invoices_before),
      customer_count_before: $before[0].silver.customers,
      customer_count_after: $after[0].silver.customers,
      silver_rows_deleted: ($before[0].silver.customers - $after[0].silver.customers),
      gold_dim_customer_after: $after[0].gold.dim_customer,
      gold_latest_mrr: $after[0].gold.latest_mrr,
      mrr_mart_still_populated: ($after[0].gold.mart_mrr_daily > 0)
    }
  }' > "$OUT/chaos-04.json"

resume_generator
echo "[chaos-04] wrote $OUT/chaos-04.json"
jq '.result' "$OUT/chaos-04.json"
