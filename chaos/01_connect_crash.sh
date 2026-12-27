#!/usr/bin/env bash
# Chaos scenario 1: crash Debezium / Kafka Connect while the SaaS generator writes.
# Measures WAL growth during outage, Kafka catch-up burst, Silver catch-up MTTR
# and Iceberg small-file / compaction impact.
set -euo pipefail
source "$(dirname "$0")/lib.sh"

OUT_TMP="$EVIDENCE_DIR/_chaos01"
rm -rf "$OUT_TMP" && mkdir -p "$OUT_TMP"
rm -f "$EVIDENCE_DIR/chaos01-restart.marker"

echo "[chaos-01] ensuring generator and connector are running"
compose start generator kafka-connect >/dev/null
wait_connector_running
sleep 8

echo "[chaos-01] capturing baseline evidence and WAL position"
dbt_python /opt/app/src/maintenance/evidence.py --output /opt/evidence/chaos01-before.json >/dev/null
WAL_BEFORE="$(psql_cmd "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint")"
WALDIR_BEFORE="$(psql_cmd "SELECT coalesce(sum(size),0)::bigint FROM pg_ls_waldir()")"
BEFORE_FILE="$EVIDENCE_DIR/chaos01-before.json"

echo "[chaos-01] stopping Kafka Connect for 40s while generator keeps writing"
OUTAGE_START="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
compose stop kafka-connect >/dev/null
sleep 40
WAL_AFTER_OUTAGE="$(psql_cmd "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint")"
WALDIR_AFTER_OUTAGE="$(psql_cmd "SELECT coalesce(sum(size),0)::bigint FROM pg_ls_waldir()")"
OUTAGE_END="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

echo "[chaos-01] freezing generator and recording expected PostgreSQL state"
compose stop generator >/dev/null
pg_expected_json > "$EVIDENCE_DIR/chaos01-expected.json"

echo "[chaos-01] starting catch-up watcher and restarting Kafka Connect"
rm -f "$EVIDENCE_DIR/chaos01-catchup.json" "$EVIDENCE_DIR/chaos01-watch.log"
compose exec -T dbt python /opt/app/src/maintenance/catchup_watch.py \
  --expected /opt/evidence/chaos01-expected.json \
  --marker /opt/evidence/chaos01-restart.marker \
  --output /opt/evidence/chaos01-catchup.json \
  --timeout 240 > "$EVIDENCE_DIR/chaos01-watch.log" 2>&1 &
WATCH_PID=$!
for _ in $(seq 1 120); do
  if grep -q "READY" "$EVIDENCE_DIR/chaos01-watch.log" 2>/dev/null; then break; fi
  sleep 1
done

RESTART_TIME="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
compose start kafka-connect >/dev/null
wait_connector_running
touch "$EVIDENCE_DIR/chaos01-restart.marker"
wait "$WATCH_PID" || true

echo "[chaos-01] capturing post-catch-up evidence and running Iceberg compaction"
dbt_python /opt/app/src/maintenance/evidence.py --output /opt/evidence/chaos01-after.json >/dev/null
dbt_python /opt/app/src/maintenance/maintenance.py optimize --tables bronze,silver \
  --output /opt/evidence/chaos01-compaction.json >/dev/null
dbt_python /opt/app/src/maintenance/evidence.py --output /opt/evidence/chaos01-after-optimize.json >/dev/null
compose start generator >/dev/null

jq -n \
  --arg generated_at "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  --arg outage_start "$OUTAGE_START" \
  --arg outage_end "$OUTAGE_END" \
  --arg restart_time "$RESTART_TIME" \
  --argjson wal_before "${WAL_BEFORE:-0}" \
  --argjson wal_after_outage "${WAL_AFTER_OUTAGE:-0}" \
  --argjson waldir_before "${WALDIR_BEFORE:-0}" \
  --argjson waldir_after_outage "${WALDIR_AFTER_OUTAGE:-0}" \
  --slurpfile before "$BEFORE_FILE" \
  --slurpfile after "$EVIDENCE_DIR/chaos01-after.json" \
  --slurpfile catchup "$EVIDENCE_DIR/chaos01-catchup.json" \
  --slurpfile compaction "$EVIDENCE_DIR/chaos01-compaction.json" \
  '{
    scenario: "01_connect_crash",
    generated_at: $generated_at,
    outage_start: $outage_start,
    outage_end: $outage_end,
    restart_time: $restart_time,
    wal_bytes_before: $wal_before,
    wal_bytes_after_outage: $wal_after_outage,
    wal_growth_bytes_during_outage: ($wal_after_outage - $wal_before),
    wal_dir_bytes_before: $waldir_before,
    wal_dir_bytes_after_outage: $waldir_after_outage,
    wal_dir_growth_bytes: ($waldir_after_outage - $waldir_before),
    bronze_events_before: ($before[0].bronze.cdc_events_rows // 0),
    bronze_events_after: ($after[0].bronze.cdc_events_rows // 0),
    kafka_events_caught_up: (($after[0].bronze.cdc_events_rows // 0) - ($before[0].bronze.cdc_events_rows // 0)),
    catchup: $catchup[0],
    compaction: $compaction[0]
  }' > "$EVIDENCE_DIR/chaos-01.json"

echo "[chaos-01] wrote $EVIDENCE_DIR/chaos-01.json"
jq '{wal_growth_bytes_during_outage, kafka_events_caught_up, catchup_seconds: .catchup.catchup_seconds, converged: .catchup.converged}' "$EVIDENCE_DIR/chaos-01.json"
