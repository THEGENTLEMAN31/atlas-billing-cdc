#!/usr/bin/env bash
# Chaos scenario 3: poison pills (invalid JSON, missing PK, negative amount,
# invalid enum, invalid attempt_number). Proves validation/quarantine keeps
# Silver identical to PostgreSQL and the pipeline keeps consuming new events.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

OUT="$EVIDENCE_DIR"
echo "[chaos-03] freezing generator and draining pending micro-batches"
freeze_generator 30

dbt_python /opt/app/src/maintenance/chaos_checks.py --output /opt/evidence/chaos03-before.json >/dev/null
assert_silver_matches_pg "$OUT/chaos03-before.json"

echo "[chaos-03] injecting 25 poison pills into Kafka"
run_generator --inject-bad 25 > /tmp/chaos03-inject.log 2>&1 || {
  echo "injection failed" >&2; tail -30 /tmp/chaos03-inject.log >&2; exit 1;
}
wait_spark_trigger 30

dbt_python /opt/app/src/maintenance/chaos_checks.py --output /opt/evidence/chaos03-after.json >/dev/null
assert_silver_matches_pg "$OUT/chaos03-after.json"

# New valid events must still flow after the poison pills.
echo "[chaos-03] proving the pipeline still consumes valid events"
resume_generator
wait_spark_trigger 30
freeze_generator 30
dbt_python /opt/app/src/maintenance/chaos_checks.py --output /opt/evidence/chaos03-recovered.json >/dev/null
assert_silver_matches_pg "$OUT/chaos03-recovered.json"

jq -e --slurpfile b "$OUT/chaos03-before.json" '
  (.quarantine.total - $b[0].quarantine.total) == 25' "$OUT/chaos03-after.json" >/dev/null || {
  echo "expected exactly 25 newly quarantined events" >&2
  jq '.quarantine' "$OUT/chaos03-after.json" >&2
  exit 1
}

jq -n \
  --arg generated_at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  --slurpfile before "$OUT/chaos03-before.json" \
  --slurpfile after "$OUT/chaos03-after.json" \
  --slurpfile recovered "$OUT/chaos03-recovered.json" \
  '{
    scenario: "03_poison_pills_quarantine",
    generated_at: $generated_at,
    injected_bad_events: 25,
    before: $before[0],
    after: $after[0],
    recovered: $recovered[0],
    result: {
      quarantined_delta: ($after[0].quarantine.total - $before[0].quarantine.total),
      quarantine_total: $after[0].quarantine.total,
      quarantine_by_reason: $after[0].quarantine.by_reason,
      silver_unchanged_by_poison: (($before[0].silver.plans == $after[0].silver.plans) and
                                   ($before[0].silver.customers == $after[0].silver.customers) and
                                   ($before[0].silver.subscriptions == $after[0].silver.subscriptions) and
                                   ($before[0].silver.invoices == $after[0].silver.invoices) and
                                   ($before[0].silver.payments == $after[0].silver.payments) and
                                   ($before[0].silver.invoices_sum == $after[0].silver.invoices_sum) and
                                   ($before[0].silver.payments_sum == $after[0].silver.payments_sum)),
      pipeline_kept_consuming: ($recovered[0].bronze.events > $after[0].bronze.events),
      bronze_events_recovered: $recovered[0].bronze.events
    }
  }' > "$OUT/chaos-03.json"

echo "[chaos-03] wrote $OUT/chaos-03.json"
jq '.result' "$OUT/chaos-03.json"
