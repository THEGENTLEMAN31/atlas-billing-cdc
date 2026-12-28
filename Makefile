SHELL := /bin/bash
COMPOSE := docker compose
DBT := $(COMPOSE) exec -T dbt dbt
DBT_PY := $(COMPOSE) exec -T dbt python

.PHONY: help env build up down clean restart ps logs status register-connector \
        evidence dbt-build dagster time-travel optimize expire replay \
        test test-unit test-dbt lint chaos chaos-01 chaos-02 chaos-03 chaos-04 chaos-05 \
        gold-queries

help: ## Show available targets
	@grep -E '^[a-zA-Z0-9_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-18s\033[0m %s\n", $$1, $$2}'

env: ## Create local .env from template when missing
	@test -f .env || (cp .env.example .env && echo "Created .env from .env.example")

build: env ## Build custom images (generator, spark+dbt, dagster)
	$(COMPOSE) build

up: env ## Start the full local stack (build images if needed)
	$(COMPOSE) up -d --build --remove-orphans
	./scripts/wait_ready.sh

down: ## Stop the stack (keep volumes / data)
	$(COMPOSE) down --remove-orphans

clean: ## Stop the stack and DELETE all local data volumes
	$(COMPOSE) down -v --remove-orphans

restart: ## Restart all containers
	$(COMPOSE) restart

ps: ## Show container status
	$(COMPOSE) ps

logs: ## Follow logs of all services
	$(COMPOSE) logs -f --tail=80

status: ## Show stack status, connector state and topic list
	./scripts/status.sh

register-connector: ## (Re)register the Debezium PostgreSQL connector
	$(COMPOSE) run --rm --no-deps -T connector-init python /app/scripts/register_connector.py

evidence: ## Collect Lakehouse evidence JSON into docs/evidence/
	$(DBT_PY) /opt/app/src/maintenance/chaos_checks.py --output /opt/evidence/local-metrics.json
	$(DBT_PY) /opt/app/src/maintenance/evidence.py --output /opt/evidence/local-evidence.json

dbt-build: ## Run dbt snapshot + run + test in the dbt container
	$(DBT) snapshot --project-dir /opt/dbt --profiles-dir /opt/dbt --no-partial-parse
	$(DBT) run --project-dir /opt/dbt --profiles-dir /opt/dbt --no-partial-parse
	$(DBT) test --project-dir /opt/dbt --profiles-dir /opt/dbt --no-partial-parse

dagster: ## Trigger the Gold refresh job through Dagster (requires dagster containers)
	@curl -sf -X POST http://localhost:3000/graphql -H 'Content-Type: application/json' \
	  -d '{"query":"mutation { launchPipelineExecution(executionParams: {selector: {jobName: \"gold_refresh_job\"}, runConfigData: {}}) { __typename ... on LaunchRunSuccess { run { runId status } } ... on PythonError { message } } }"}' | jq .

time-travel: ## Build leak-free churn features via Iceberg Time Travel
	$(DBT_PY) /opt/app/src/maintenance/time_travel_ml.py --output /opt/evidence/local-time-travel.json

optimize: ## Compact Bronze/Silver Iceberg tables (binpack)
	$(DBT_PY) /opt/app/src/maintenance/maintenance.py optimize --tables bronze,silver --output /opt/evidence/local-compaction.json

expire: ## Expire old Iceberg snapshots (retain last 5)
	$(DBT_PY) /opt/app/src/maintenance/maintenance.py expire --retain-last 5 --older-than-days 0 --output /opt/evidence/local-expire.json

replay: ## Replay Bronze CDC events into Silver (idempotency check)
	$(DBT_PY) /opt/app/src/maintenance/replay_bronze.py --output /opt/evidence/local-replay.json

test: test-unit ## Run unit tests and shell syntax checks
	@for f in chaos/*.sh scripts/*.sh; do bash -n "$$f" || exit 1; done
	@echo "shell syntax OK"

test-unit: ## Run Python unit tests inside the Spark/dbt image
	$(DBT_PY) -m pytest -q /opt/app/tests

test-dbt: ## Run dbt tests only
	$(DBT) test --project-dir /opt/dbt --profiles-dir /opt/dbt

chaos: ## Run all five chaos scenarios and write docs/evidence/chaos-0N.json
	./chaos/run_all.sh

chaos-01: ## Chaos 1: Kafka Connect / Debezium crash & catch-up
	./chaos/01_connect_crash.sh

chaos-02: ## Chaos 2: live schema evolution + duplicates + late events
	./chaos/02_schema_evolution_duplicates.sh

chaos-03: ## Chaos 3: poison pills & quarantine
	./chaos/03_poison_pills_quarantine.sh

chaos-04: ## Chaos 4: GDPR erasure tombstone
	./chaos/04_gdpr_erasure.sh

chaos-05: ## Chaos 5: Bronze replay idempotency + maintenance
	./chaos/05_replay_idempotency.sh

gold-queries: ## Run example Athena-compatible SQL queries through Spark
	$(DBT_PY) /opt/app/src/maintenance/evidence.py --sql "SELECT * FROM local.gold.mart_mrr_daily ORDER BY metric_date DESC, plan_id LIMIT 20"
