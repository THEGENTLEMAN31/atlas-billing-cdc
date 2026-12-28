#!/usr/bin/env bash
# Wait until the local stack is ready for end-to-end use.
set -euo pipefail
cd "$(dirname "$0")/.."
source ./.env

COMPOSE=(docker compose --env-file .env)
fail() { echo "wait_ready: $*" >&2; exit 1; }

wait_healthy() {
  local cname="$1" timeout="${2:-240}" waited=0 status
  while true; do
    status="$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$cname" 2>/dev/null || echo missing)"
    [ "$status" = "healthy" ] && { echo "  OK  $cname healthy"; return 0; }
    [ "$waited" -ge "$timeout" ] && fail "$cname not healthy after ${timeout}s (last=$status)"
    sleep 2; waited=$((waited + 2))
  done
}

wait_running() {
  local cname="$1" timeout="${2:-240}" waited=0 status
  while true; do
    status="$(docker inspect -f '{{.State.Status}}' "$cname" 2>/dev/null || echo missing)"
    [ "$status" = "running" ] && { echo "  OK  $cname running"; return 0; }
    [ "$waited" -ge "$timeout" ] && fail "$cname not running after ${timeout}s (last=$status)"
    sleep 2; waited=$((waited + 2))
  done
}

echo "[wait_ready] core infrastructure"
wait_healthy atlas-postgres 180
wait_healthy atlas-kafka 180
wait_healthy atlas-kafka-connect 240
wait_healthy atlas-minio 180
wait_healthy atlas-iceberg-rest 180

echo "[wait_ready] one-shot Debezium connector registration"
waited=0
while true; do
  status="$(docker inspect -f '{{.State.Status}}:{{.State.ExitCode}}' atlas-connector-init 2>/dev/null || echo missing:1)"
  if [ "$status" = "exited:0" ]; then echo "  OK  connector-init completed"; break; fi
  if [ "$status" = "exited:1" ] || [ "$status" = "exited:2" ]; then
    docker logs atlas-connector-init 2>&1 | tail -20 >&2
    fail "connector-init failed ($status)"
  fi
  [ "$waited" -ge 240 ] && fail "connector-init did not complete ($status)"
  sleep 2; waited=$((waited + 2))
done

echo "[wait_ready] Debezium connector task RUNNING"
waited=0
while true; do
  status="$(docker exec atlas-kafka-connect curl -sf http://localhost:8083/connectors/atlas-postgres-cdc/status 2>/dev/null || true)"
  conn="$(printf '%s' "$status" | jq -r '.connector.state // empty' 2>/dev/null || true)"
  tasks="$(printf '%s' "$status" | jq -r '[.tasks[].state] | join(",")' 2>/dev/null || true)"
  if [ "$conn" = "RUNNING" ] && [ "$tasks" = "RUNNING" ]; then echo "  OK  connector + task RUNNING"; break; fi
  [ "$waited" -ge 180 ] && fail "connector not RUNNING (connector=$conn tasks=$tasks)"
  sleep 2; waited=$((waited + 2))
done

echo "[wait_ready] application containers"
wait_running atlas-generator 120
wait_running atlas-spark-streaming 180
wait_running atlas-dbt 180
wait_running atlas-dagster-webserver 180
wait_running atlas-dagster-daemon 180

echo "[wait_ready] waiting for first Spark micro-batches"
waited=0
while [ "$waited" -lt 45 ]; do
  if docker logs atlas-spark-streaming 2>&1 | grep -q "silver batch"; then
    echo "  OK  Spark micro-batch processed"; break
  fi
  sleep 3; waited=$((waited + 3))
done
[ "$waited" -lt 45 ] || echo "  WARN no 'silver batch' log yet (Spark may still be booting)"

if curl -sf http://localhost:3000/server_info >/dev/null 2>&1; then echo "  OK  Dagster webserver http://localhost:3000"; fi
echo "[wait_ready] stack ready. Dagster UI: http://localhost:3000 | MinIO console: http://localhost:9001"
