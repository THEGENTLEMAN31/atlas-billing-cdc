"""Dagster assets for the local Atlas Billing CDC lakehouse.

Dagster orchestrates the batch/ops plane by executing commands inside the
long-lived Compose containers (atlas-dbt, atlas-spark-streaming, ...) through the
mounted Docker socket. The streaming CDC plane itself runs continuously in the
atlas-spark-streaming container.
"""

from __future__ import annotations

import json
import os
from typing import Any

import docker
from dagster import (
    AssetExecutionContext,
    AssetSelection,
    DefaultScheduleStatus,
    Definitions,
    MaterializeResult,
    MetadataValue,
    ScheduleDefinition,
    asset,
    define_asset_job,
)

DBT_CONTAINER = os.getenv("ATLAS_DBT_CONTAINER", "atlas-dbt")
EVIDENCE_DIR = "/opt/evidence"

_client: docker.DockerClient | None = None


def client() -> docker.DockerClient:
    global _client
    if _client is None:
        _client = docker.from_env()
    return _client


def exec_in(container: str, cmd: list[str], timeout: int = 600) -> str:
    c = client().containers.get(container)
    res = c.exec_run(cmd, demux=False)
    output = (res.output or b"").decode("utf-8", errors="replace")
    if res.exit_code != 0:
        raise RuntimeError(f"command failed in {container} ({res.exit_code}): {' '.join(cmd)}\n{output[-4000:]}")
    return output


def _read_json(path: str) -> dict[str, Any]:
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


# --------------------------------------------------------------------------
# Platform / streaming health
# --------------------------------------------------------------------------
@asset(group_name="platform", description="Verify that all local CDC platform containers are running.")
def streaming_health(context: AssetExecutionContext) -> MaterializeResult:
    expected = [
        "atlas-postgres",
        "atlas-kafka",
        "atlas-kafka-connect",
        "atlas-minio",
        "atlas-iceberg-rest",
        "atlas-generator",
        "atlas-spark-streaming",
        "atlas-dbt",
    ]
    states: dict[str, str] = {}
    for name in expected:
        try:
            states[name] = client().containers.get(name).status
        except Exception:  # noqa: BLE001
            states[name] = "missing"
    running = sum(1 for s in states.values() if s == "running")
    context.log.info("container states: %s", states)
    if running < len(expected):
        raise RuntimeError(f"only {running}/{len(expected)} containers running: {states}")
    return MaterializeResult(
        metadata={
            "running_containers": MetadataValue.int(running),
            "states": MetadataValue.json(states),
        }
    )


@asset(group_name="gold", deps=[streaming_health], description="Collect Bronze/Silver/Gold counts as JSON evidence.")
def cdc_silver_evidence(context: AssetExecutionContext) -> MaterializeResult:
    out_path = f"{EVIDENCE_DIR}/dagster-evidence.json"
    output = exec_in(
        DBT_CONTAINER,
        ["python", "/opt/app/src/maintenance/evidence.py", "--output", out_path],
        timeout=900,
    )
    context.log.info(output[-2000:])
    try:
        data = _read_json(out_path)
    except Exception:  # noqa: BLE001
        data = {}
    return MaterializeResult(
        metadata={
            "bronze_events": MetadataValue.int(int(data.get("bronze", {}).get("cdc_events_rows", 0))),
            "silver_customers": MetadataValue.int(int(data.get("silver", {}).get("customers", 0) or 0)),
            "silver_invoices": MetadataValue.int(int(data.get("silver", {}).get("invoices", 0) or 0)),
            "quarantined_events": MetadataValue.int(int(data.get("silver", {}).get("quarantine_events", 0) or 0)),
            "evidence_path": MetadataValue.path(out_path),
        }
    )


# --------------------------------------------------------------------------
# Gold / dbt
# --------------------------------------------------------------------------
@asset(group_name="gold", deps=[cdc_silver_evidence], description="Run dbt snapshot, run and test against local Iceberg.")
def dbt_build_gold(context: AssetExecutionContext) -> MaterializeResult:
    outputs: dict[str, str] = {}
    for step in ("snapshot", "run", "test"):
        cmd = ["dbt", step, "--project-dir", "/opt/dbt", "--profiles-dir", "/opt/dbt", "--no-partial-parse"]
        context.log.info("running: %s", " ".join(cmd))
        out = exec_in(DBT_CONTAINER, cmd, timeout=1800)
        outputs[step] = out[-3000:]
        context.log.info("dbt %s finished", step)
    return MaterializeResult(
        metadata={
            "steps": MetadataValue.json(list(outputs.keys())),
            "dbt_test_tail": MetadataValue.md("```\n" + outputs["test"][-1800:] + "\n```"),
        }
    )


@asset(
    group_name="gold",
    deps=[dbt_build_gold],
    description="Leak-free churn features from Iceberg Time Travel (s0 features, J0 label).",
)
def ml_churn_features(context: AssetExecutionContext) -> MaterializeResult:
    out_path = f"{EVIDENCE_DIR}/dagster-time-travel.json"
    output = exec_in(
        DBT_CONTAINER,
        ["python", "/opt/app/src/maintenance/time_travel_ml.py", "--output", out_path],
        timeout=900,
    )
    context.log.info(output[-2000:])
    data = _read_json(out_path) if os.path.exists(out_path) else {}
    return MaterializeResult(
        metadata={
            "rows": MetadataValue.int(int(data.get("rows", 0) or 0)),
            "churned": MetadataValue.int(int(data.get("churned", 0) or 0)),
            "feature_snapshot_id": MetadataValue.int(int(data.get("feature_snapshot_id", 0) or 0)),
            "output_path": MetadataValue.path(out_path),
        }
    )


# --------------------------------------------------------------------------
# Maintenance
# --------------------------------------------------------------------------
@asset(group_name="maintenance", description="Iceberg binpack compaction (rewrite_data_files) on Bronze/Silver.")
def iceberg_optimize(context: AssetExecutionContext) -> MaterializeResult:
    out_path = f"{EVIDENCE_DIR}/dagster-compaction.json"
    output = exec_in(
        DBT_CONTAINER,
        [
            "python",
            "/opt/app/src/maintenance/maintenance.py",
            "optimize",
            "--tables",
            "bronze,silver",
            "--output",
            out_path,
        ],
        timeout=1800,
    )
    context.log.info(output[-2000:])
    data = _read_json(out_path) if os.path.exists(out_path) else {}
    results = data.get("results", [])
    files_before = sum(int(r.get("before", {}).get("file_count", 0) or 0) for r in results)
    files_after = sum(int(r.get("after", {}).get("file_count", 0) or 0) for r in results)
    return MaterializeResult(
        metadata={
            "tables_optimized": MetadataValue.int(len(results)),
            "files_before": MetadataValue.int(files_before),
            "files_after": MetadataValue.int(files_after),
            "report_path": MetadataValue.path(out_path),
        }
    )


@asset(group_name="maintenance", deps=[iceberg_optimize], description="Expire old Iceberg snapshots (VACUUM semantics).")
def iceberg_expire(context: AssetExecutionContext) -> MaterializeResult:
    out_path = f"{EVIDENCE_DIR}/dagster-expire.json"
    output = exec_in(
        DBT_CONTAINER,
        [
            "python",
            "/opt/app/src/maintenance/maintenance.py",
            "expire",
            "--retain-last",
            "5",
            "--older-than-days",
            "0",
            "--output",
            out_path,
        ],
        timeout=900,
    )
    context.log.info(output[-1500:])
    return MaterializeResult(metadata={"report_path": MetadataValue.path(out_path)})


gold_job = define_asset_job(
    "gold_refresh_job",
    selection=AssetSelection.assets(
        "streaming_health", "cdc_silver_evidence", "dbt_build_gold", "ml_churn_features"
    ),
)
maintenance_job = define_asset_job(
    "maintenance_job",
    selection=AssetSelection.assets("streaming_health", "iceberg_optimize", "iceberg_expire"),
)

gold_hourly = ScheduleDefinition(
    name="gold_hourly",
    job=gold_job,
    cron_schedule="0 * * * *",
    default_status=DefaultScheduleStatus.STOPPED,
)
maintenance_daily = ScheduleDefinition(
    name="maintenance_daily",
    job=maintenance_job,
    cron_schedule="15 2 * * *",
    default_status=DefaultScheduleStatus.STOPPED,
)

defs = Definitions(
    assets=[streaming_health, cdc_silver_evidence, dbt_build_gold, ml_churn_features, iceberg_optimize, iceberg_expire],
    jobs=[gold_job, maintenance_job],
    schedules=[gold_hourly, maintenance_daily],
)
