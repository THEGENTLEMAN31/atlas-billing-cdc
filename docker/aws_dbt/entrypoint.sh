#!/usr/bin/env bash
# ECS Fargate entrypoint: dbt snapshot -> run -> test against Athena / Glue.
set -euo pipefail

export DBT_PROFILES_DIR="${DBT_PROFILES_DIR:-/opt/dbt}"
export DBT_TARGET="${DBT_TARGET:-aws}"
export DBT_ATHENA_SCHEMA="${DBT_ATHENA_SCHEMA:-atlas_gold}"
export DBT_ATHENA_DATABASE="${DBT_ATHENA_DATABASE:-AwsDataCatalog}"
export DBT_SILVER_DATABASE="${DBT_SILVER_DATABASE:-AwsDataCatalog}"
export DBT_SILVER_SCHEMA="${DBT_SILVER_SCHEMA:-atlas_silver}"

echo "[dbt-aws] target=${DBT_TARGET} silver=${DBT_SILVER_DATABASE}.${DBT_SILVER_SCHEMA} gold=${DBT_ATHENA_DATABASE}.${DBT_ATHENA_SCHEMA} workgroup=${DBT_ATHENA_WORKGROUP}"
echo "[dbt-aws] staging=${DBT_ATHENA_STAGING_DIR} data=${DBT_ATHENA_DATA_DIR}"

run_step() {
  echo "================ dbt $1 ================"
  dbt "$1" --project-dir /opt/dbt --profiles-dir /opt/dbt --no-partial-parse
  echo "================ dbt $1 OK ================"
}

run_step snapshot
run_step run
run_step test
echo "[dbt-aws] all dbt steps succeeded"
