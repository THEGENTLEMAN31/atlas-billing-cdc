#!/usr/bin/env bash
# Chaos scenario 5: deterministic Bronze -> Silver replay (idempotency) plus
# Iceberg maintenance: binpack compaction (rewrite_data_files) and snapshot
# expiry. Proves replaying every raw CDC event does not change Silver counts or
# monetary sums, and maintenance keeps current state intact.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

OUT="$EVIDENCE_DIR"
echo "[chaos-05] freezing generator and draining pending micro-batches"
freeze_generator 30

dbt_python /opt/app/src/maintenance/chaos_checks.py --output /opt/evidence/chaos05-before.json >/dev/null
assert_silver_matches_pg "$OUT/chaos05-before.json"
dbt_python /opt/app/src/maintenance/maintenance.py stats --output /opt/evidence/chaos05-stats-before.json >/dev/null

echo "[chaos-05] replaying all Bronze CDC events through the Silver MERGE path"
dbt_python /opt/app/src/maintenance/replay_bronze.py --output /opt/evidence/chaos05-replay.json >/dev/null
dbt_python /opt/app/src/maintenance/chaos_checks.py --output /opt/evidence/chaos05-after-replay.json >/dev/null
cp /tmp/chaos05-replay.log "$OUT/chaos05-replay.log" 2>/dev/null || true

echo "[chaos-05] running Iceberg binpack compaction on Bronze and Silver"
dbt_python /opt/app/src/maintenance/maintenance.py optimize --tables bronze,silver \
  --output /opt/evidence/chaos05-optimize.json >/dev/null

echo "[chaos-05] expiring old snapshots (retain_last=5)"
dbt_python /opt/app/src/maintenance/maintenance.py expire --retain-last 5 --older-than-days 0 \
  --output /opt/evidence/chaos05-expire.json >/dev/null

dbt_python /opt/app/src/maintenance/chaos_checks.py --output /opt/evidence/chaos05-after.json >/dev/null
assert_silver_matches_pg "$OUT/chaos05-after.json"
dbt_python /opt/app/src/maintenance/maintenance.py stats --output /opt/evidence/chaos05-stats-after.json >/dev/null

jq -e --slurpfile b "$OUT/chaos05-before.json" --slurpfile r "$OUT/chaos05-replay.json" '
  ($r[0].identical == true) and
  (.silver.plans == $b[0].silver.plans) and
  (.silver.customers == $b[0].silver.customers) and
  (.silver.subscriptions == $b[0].silver.subscriptions) and
  (.silver.invoices == $b[0].silver.invoices) and
  (.silver.payments == $b[0].silver.payments) and
  (.silver.invoices_sum == $b[0].silver.invoices_sum) and
  (.silver.payments_sum == $b[0].silver.payments_sum) and
  (.silver.payments_succeeded_sum == $b[0].silver.payments_succeeded_sum) and
  (.silver.tombstones == $b[0].silver.tombstones) and
  (.quarantine.total == $b[0].quarantine.total) and
  (.bronze.events == $b[0].bronze.events)' "$OUT/chaos05-after.json" >/dev/null || {
  echo "chaos-05 replay/maintenance changed Silver state" >&2
  jq -n --slurpfile b "$OUT/chaos05-before.json" --slurpfile a "$OUT/chaos05-after.json" \
    '{before: $b[0].silver, after: $a[0].silver}' >&2
  exit 1
}

jq -n \
  --arg generated_at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  --slurpfile before "$OUT/chaos05-before.json" \
  --slurpfile afterReplay "$OUT/chaos05-after-replay.json" \
  --slurpfile replay "$OUT/chaos05-replay.json" \
  --slurpfile optimize "$OUT/chaos05-optimize.json" \
  --slurpfile expire "$OUT/chaos05-expire.json" \
  --slurpfile after "$OUT/chaos05-after.json" \
  --slurpfile statsBefore "$OUT/chaos05-stats-before.json" \
  --slurpfile statsAfter "$OUT/chaos05-stats-after.json" \
  '{
    scenario: "05_bronze_replay_idempotency_maintenance",
    generated_at: $generated_at,
    replay: $replay[0],
    optimize: $optimize[0],
    expire: $expire[0],
    stats_before: $statsBefore[0],
    stats_after: $statsAfter[0],
    before: $before[0],
    after_replay: $afterReplay[0],
    after_maintenance: $after[0],
    result: {
      replayed_events: $replay[0].replayed_events,
      replay_identical: $replay[0].identical,
      silver_unchanged_after_replay: (($before[0].silver.plans == $afterReplay[0].silver.plans) and
                                     ($before[0].silver.customers == $afterReplay[0].silver.customers) and
                                     ($before[0].silver.subscriptions == $afterReplay[0].silver.subscriptions) and
                                     ($before[0].silver.invoices == $afterReplay[0].silver.invoices) and
                                     ($before[0].silver.payments == $afterReplay[0].silver.payments) and
                                     ($before[0].silver.invoices_sum == $afterReplay[0].silver.invoices_sum) and
                                     ($before[0].silver.payments_sum == $afterReplay[0].silver.payments_sum) and
                                     ($before[0].quarantine.total == $afterReplay[0].quarantine.total)),
      silver_unchanged_after_maintenance: (($before[0].silver.plans == $after[0].silver.plans) and
                                           ($before[0].silver.customers == $after[0].silver.customers) and
                                           ($before[0].silver.subscriptions == $after[0].silver.subscriptions) and
                                           ($before[0].silver.invoices == $after[0].silver.invoices) and
                                           ($before[0].silver.payments == $after[0].silver.payments) and
                                           ($before[0].silver.invoices_sum == $after[0].silver.invoices_sum) and
                                           ($before[0].silver.payments_sum == $after[0].silver.payments_sum)),
      compaction_tables: ($optimize[0].results | length),
      compaction_rewritten_files: ([$optimize[0].results[].rewritten_data_files_count] | add // 0),
      compaction_duration_ms_total: ([$optimize[0].results[].duration_ms] | add // 0),
      expired_tables: ($expire[0].results | length),
      expired_data_files: ([$expire[0].results[].deleted_data_files_count // 0] | add // 0)
    }
  }' > "$OUT/chaos-05.json"

resume_generator
echo "[chaos-05] wrote $OUT/chaos-05.json"
jq '.result' "$OUT/chaos-05.json"
