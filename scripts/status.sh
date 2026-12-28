#!/usr/bin/env bash
# Print a compact status snapshot of the local stack.
set -euo pipefail
cd "$(dirname "$0")/.."

echo "== containers"
docker compose ps --format 'table {{.Name}}\t{{.Service}}\t{{.Status}}' 2>/dev/null || docker compose ps

echo
echo "== Debezium connector"
curl -sf http://localhost:8083/connectors/atlas-postgres-cdc/status 2>/dev/null \
  | jq -c '{connector: .connector.state, tasks: [.tasks[].state]}' 2>/dev/null \
  || echo "connector status unavailable (is atlas-kafka-connect running?)"

echo
echo "== Kafka topics"
docker exec atlas-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list 2>/dev/null \
  | grep -v '^__consumer_offsets$' | sort || echo "Kafka not reachable"

echo
echo "== PostgreSQL row counts"
docker exec atlas-postgres psql -U "${PG_USER:-atlas}" -d "${PG_DATABASE:-atlas}" -Atc \
  "SELECT 'plans='||(SELECT count(*) FROM plans)||' customers='||(SELECT count(*) FROM customers)||' subscriptions='||(SELECT count(*) FROM subscriptions)||' invoices='||(SELECT count(*) FROM invoices)||' payments='||(SELECT count(*) FROM payments)" 2>/dev/null \
  || echo "PostgreSQL not reachable"

echo
echo "== Dagster"
curl -sf http://localhost:3000/server_info >/dev/null 2>&1 && echo "webserver OK http://localhost:3000" || echo "webserver not reachable"
