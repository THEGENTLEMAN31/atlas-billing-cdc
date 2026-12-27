#!/usr/bin/env bash
# Shared helpers for the Atlas Billing CDC chaos scripts.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

set -a
# shellcheck disable=SC1091
source ./.env
set +a

EVIDENCE_DIR="$ROOT_DIR/docs/evidence"
mkdir -p "$EVIDENCE_DIR"

compose() {
  docker compose -f "$ROOT_DIR/docker-compose.yml" --env-file "$ROOT_DIR/.env" "$@"
}

psql_cmd() {
  compose exec -T postgres psql -U "${PG_USER}" -d "${PG_DATABASE}" -Atc "$1"
}

dbt_python() {
  compose exec -T dbt python "$@"
}

dbt_cli() {
  compose exec -T dbt dbt "$@"
}

# Run dbt snapshot -> run -> test in the atlas-dbt container; logs go to /tmp.
dbt_build() {
  local log="${1:-/tmp/atlas-dbt-build.log}"
  {
    dbt_cli snapshot --project-dir /opt/dbt --profiles-dir /opt/dbt --no-partial-parse
    dbt_cli run --project-dir /opt/dbt --profiles-dir /opt/dbt --no-partial-parse
    dbt_cli test --project-dir /opt/dbt --profiles-dir /opt/dbt --no-partial-parse
  } > "$log" 2>&1 || { echo "dbt build failed, tail of $log:" >&2; tail -60 "$log" >&2; return 1; }
  tail -8 "$log"
}

# Run a one-off generator command (injections, GDPR delete, actions) on the
# Compose network without touching the long-running generator container.
run_generator() {
  compose run --rm --no-deps -T generator python -m generator.main "$@"
}

# Stop the generator and wait for Spark micro-batches to drain the backlog.
freeze_generator() {
  compose stop generator >/dev/null
  wait_spark_trigger "${1:-30}"
}

resume_generator() {
  compose start generator >/dev/null
}

wait_spark_trigger() {
  # Wait long enough for at least two Spark micro-batch triggers (10s each).
  sleep "${1:-25}"
}

container_restart_count() {
  docker inspect -f '{{.RestartCount}}' "$1"
}

container_started_at() {
  docker inspect -f '{{.State.StartedAt}}' "$1"
}

wait_connector_running() {
  for _ in $(seq 1 90); do
    local status state tasks
    status="$(docker exec atlas-kafka-connect curl -sf http://localhost:8083/connectors/atlas-postgres-cdc/status 2>/dev/null || true)"
    state="$(printf '%s' "$status" | jq -r '.connector.state // empty' 2>/dev/null || true)"
    tasks="$(printf '%s' "$status" | jq -r '[.tasks[].state] | join(",")' 2>/dev/null || true)"
    if [ "$state" = "RUNNING" ] && [ -n "$tasks" ] && [[ "$tasks" != *FAILED* ]] && [[ "$tasks" != *UNASSIGNED* ]]; then
      return 0
    fi
    sleep 2
  done
  echo "connector did not become RUNNING" >&2
  return 1
}

# Assert a chaos_checks JSON file's Silver current state matches PostgreSQL.
assert_silver_matches_pg() {
  local metrics_file="$1"
  local expected_file="$EVIDENCE_DIR/_pg_expected.json"
  pg_expected_json > "$expected_file"
  if ! jq -e --slurpfile e "$expected_file" '
      .silver.plans == $e[0].plans and
      .silver.customers == $e[0].customers and
      .silver.subscriptions == $e[0].subscriptions and
      .silver.invoices == $e[0].invoices and
      .silver.payments == $e[0].payments and
      .silver.invoices_sum == $e[0].invoices_sum and
      .silver.payments_sum == $e[0].payments_sum and
      .silver.duplicate_pk_customers == 0 and
      .silver.duplicate_pk_invoices == 0' "$metrics_file" >/dev/null; then
    echo "Silver state does not match PostgreSQL expectation:" >&2
    jq --slurpfile e "$expected_file" '{expected: $e[0], silver: .silver}' "$metrics_file" >&2
    return 1
  fi
  rm -f "$expected_file"
}

# Print a JSON object with PostgreSQL counts/sums used as the expected Silver state.
pg_expected_json() {
  psql_cmd "SELECT json_build_object(
    'plans', (SELECT count(*) FROM plans),
    'customers', (SELECT count(*) FROM customers),
    'subscriptions', (SELECT count(*) FROM subscriptions),
    'invoices', (SELECT count(*) FROM invoices),
    'payments', (SELECT count(*) FROM payments),
    'invoices_sum', (SELECT coalesce(sum(amount_cents),0)::bigint FROM invoices),
    'payments_sum', (SELECT coalesce(sum(amount_cents),0)::bigint FROM payments)
  )::text"
}
