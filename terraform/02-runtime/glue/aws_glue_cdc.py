"""AWS Glue 5.0 batch CDC job (raw DMS Parquet -> Bronze/Silver Iceberg).

The job is deployed twice with ``--job_mode bronze`` and ``--job_mode silver``.

bronze
  Lists Parquet files written by DMS to ``s3://<raw>/cdc``, derives a
  deterministic (source_ts_ms, lsn) ordering, rebuilds the Debezium-shaped
  Bronze Iceberg table ``glue_catalog.<bronze_db>.cdc_events``.

silver
  Reads all Bronze envelopes and runs the exact same validation, quarantine,
  dedup, tombstone and MERGE INTO code path as the local Spark Structured
  Streaming job (``cdc_streaming.py`` shipped via ``--extra-py-files``).

The job intentionally reprocesses the full (small) raw dataset on every run:
Bronze/Silver are rebuilt idempotently from DMS output, which makes reruns and
replays safe while DMS keeps capturing CDC.
"""

from __future__ import annotations

import json
import os
import sys
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any

from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession

args = getResolvedOptions(
    sys.argv,
    [
        "JOB_NAME",
        "job_mode",
        "raw_bucket",
        "warehouse",
        "bronze_db",
        "silver_db",
        "gold_db",
    ],
)

# cdc_streaming reads these env vars at import time.
os.environ["ICEBERG_CATALOG_NAME"] = "glue_catalog"
os.environ["ICEBERG_BRONZE_NAMESPACE"] = args["bronze_db"]
os.environ["ICEBERG_SILVER_NAMESPACE"] = args["silver_db"]
os.environ["ICEBERG_GOLD_NAMESPACE"] = args["gold_db"]

from cdc_streaming import (  # noqa: E402
    BRONZE_SCHEMA,
    BRONZE_TABLE,
    CATALOG,
    SILVER_SCHEMAS,
    ensure_tables,
    process_events,
)

TABLES = ["plans", "customers", "subscriptions", "invoices", "payments"]
PK_COL = {
    "plans": "plan_id",
    "customers": "customer_id",
    "subscriptions": "subscription_id",
    "invoices": "invoice_id",
    "payments": "payment_id",
}
OP_MAP = {"I": "c", "U": "u", "D": "d", "C": "c", "R": "r"}


def log(msg: str, **kw: Any) -> None:
    print(json.dumps({"msg": msg, **kw}, default=str), flush=True)


def py(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.replace(tzinfo=None).isoformat(sep=" ")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    return value


def to_ts_ms(value: Any, default_ms: int) -> int:
    if value is None:
        return default_ms
    if isinstance(value, datetime):
        dt = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000)
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        v = float(value)
        if abs(v) > 1e14:
            return int(v / 1000)
        if abs(v) > 1e11:
            return int(v)
        return int(v * 1000)
    text = str(value).strip()
    if not text:
        return default_ms
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    for candidate in (text, text.replace(" ", "T", 1)):
        try:
            dt = datetime.fromisoformat(candidate)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return int(dt.timestamp() * 1000)
        except ValueError:
            continue
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S"):
        try:
            dt = datetime.strptime(text, fmt).replace(tzinfo=timezone.utc)
            return int(dt.timestamp() * 1000)
        except ValueError:
            continue
    return default_ms


def list_raw_files(spark: SparkSession, raw_bucket: str) -> list[str]:
    """Recursively list Parquet files in s3://<raw_bucket>/cdc via Hadoop FS."""
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()
    root = jvm.org.apache.hadoop.fs.Path(f"s3://{raw_bucket}/cdc")
    fs = root.getFileSystem(conf)
    found: list[str] = []

    def walk(path: Any) -> None:
        try:
            statuses = fs.listStatus(path)
        except Exception as exc:  # noqa: BLE001
            log("listStatus warning", path=str(path), error=str(exc))
            return
        for st in statuses:
            p = st.getPath()
            if st.isDirectory():
                walk(p)
            else:
                name = p.getName()
                if name.endswith(".parquet") and not name.startswith(".") and not name.startswith("_"):
                    found.append(p.toString())

    walk(root)
    return sorted(found)


def detect_op_column(df: Any, sample_rows: list[Any]) -> tuple[str, str]:
    cols = df.columns
    lowered = {c.lower(): c for c in cols}
    for candidate in ("op", "__op", "operation", "record_type"):
        if candidate in lowered:
            return lowered[candidate], "named"
    if sample_rows:
        first = sample_rows[0].asDict(recursive=True)
        for c in cols:
            v = first.get(c)
            if isinstance(v, str) and v.strip().upper() in OP_MAP:
                return c, "value"
    raise RuntimeError(f"cannot detect DMS operation column in schema: {cols}")


def read_table_entries(
    spark: SparkSession,
    table: str,
    paths: list[str],
    default_ts_ms: int,
) -> list[dict[str, Any]]:
    df = spark.read.option("mergeSchema", "true").parquet(*paths)
    sample_rows = df.limit(5).collect()
    op_col, how = detect_op_column(df, sample_rows)
    ts_col = next((c for c in df.columns if c.lower() == "source_ts_ms"), None)
    if ts_col is None:
        log("timestamp column missing, using job start time", table=table, columns=df.columns)
    data_cols = [c for c in df.columns if c not in (op_col, ts_col) and not c.startswith("__")]
    pk = PK_COL[table]
    if pk not in data_cols:
        raise RuntimeError(f"{table}: primary key {pk} missing from raw schema {df.columns}")
    log("reading raw table", table=table, files=len(paths), op_col=op_col, op_detection=how,
        ts_col=ts_col, data_cols=data_cols)

    entries: list[dict[str, Any]] = []
    for row_idx, row in enumerate(df.collect()):
        raw = row.asDict(recursive=True)
        op_raw = str(raw.get(op_col) or "").strip().upper()
        op_char = op_raw[:1]
        if op_char not in OP_MAP:
            log("skipping row with unknown op", table=table, op=op_raw, row_idx=row_idx)
            continue
        op = OP_MAP[op_char]
        ts_ms = to_ts_ms(raw.get(ts_col) if ts_col else None, default_ts_ms)
        payload = {c: py(raw.get(c)) for c in data_cols}
        pk_val = payload.get(pk)
        if pk_val is None:
            log("skipping row without PK", table=table, op=op_char, row_idx=row_idx)
            continue
        entries.append(
            {
                "table": table,
                "op": op,
                "op_char": op_char,
                "ts_ms": ts_ms,
                "pk": str(pk_val),
                "payload": payload,
                "row_idx": row_idx,
                "source_file": paths[0] if len(paths) == 1 else ",".join(sorted(paths)),
            }
        )
    log("parsed raw table", table=table, rows=len(entries))
    return entries


def build_bronze(spark: SparkSession) -> None:
    raw_bucket = args["raw_bucket"]
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    default_ts_ms = int(now.replace(tzinfo=timezone.utc).timestamp() * 1000)
    files = list_raw_files(spark, raw_bucket)
    log("raw parquet files", count=len(files))
    if not files:
        raise RuntimeError(f"no raw Parquet files under s3://{raw_bucket}/cdc - is the DMS task running?")

    entries: list[dict[str, Any]] = []
    for table in TABLES:
        table_files = [p for p in files if f"/{table}/" in p]
        if not table_files:
            table_files = [p for p in files if f"/{table}" in p]
        if not table_files:
            log("no raw files for table yet", table=table)
            continue
        entries.extend(read_table_entries(spark, table, table_files, default_ts_ms))

    if not entries:
        raise RuntimeError("raw Parquet files exist but no CDC rows could be parsed")

    # Deterministic global ordering: commit timestamp, then table/file/row order.
    entries.sort(key=lambda e: (e["ts_ms"], e["table"], e["source_file"], e["row_idx"], e["op_char"]))
    per_ts: dict[int, int] = {}
    for seq, e in enumerate(entries):
        idx = per_ts.get(e["ts_ms"], 0)
        per_ts[e["ts_ms"]] = idx + 1
        if idx >= 100000:
            raise RuntimeError("more than 100000 rows with identical source_ts_ms; widen lsn encoding")
        # DMS full load stamps every row with the same task start timestamp, so
        # the synthetic LSN packs the deterministic row index under the ms.
        e["lsn"] = e["ts_ms"] * 100000 + idx
        e["seq"] = seq

    rows: list[dict[str, Any]] = []
    for e in entries:
        table = e["table"]
        payload = e["payload"]
        if e["op"] == "d":
            before, after = payload, None
        else:
            before, after = None, payload
        envelope = {
            "before": before,
            "after": after,
            "source": {
                "version": "dms-s3",
                "connector": "dms",
                "name": "atlas-aws",
                "ts_ms": e["ts_ms"],
                "snapshot": "false",
                "db": "atlas",
                "schema": "public",
                "table": table,
                "lsn": e["lsn"],
            },
            "op": e["op"],
            "ts_ms": e["ts_ms"],
        }
        rows.append(
            {
                "topic": f"aws.dms.public.{table}",
                "partition_id": 0,
                "event_offset": e["seq"],
                "kafka_key": e["pk"],
                "raw_value": json.dumps(envelope, separators=(",", ":"), default=str),
                "table_name": table,
                "op": e["op"],
                "source_ts_ms": e["ts_ms"],
                "lsn": e["lsn"],
                "before_json": json.dumps(before, separators=(",", ":"), default=str) if before is not None else None,
                "after_json": json.dumps(after, separators=(",", ":"), default=str) if after is not None else None,
                "kafka_timestamp": datetime.fromtimestamp(e["ts_ms"] / 1000.0, tz=timezone.utc).replace(tzinfo=None),
                "ingested_at": now,
            }
        )

    ensure_tables(spark)
    spark.sql(f"DELETE FROM {BRONZE_TABLE}")
    df = spark.createDataFrame(rows, schema=BRONZE_SCHEMA)
    df.writeTo(BRONZE_TABLE).append()
    log("bronze rebuilt", table=BRONZE_TABLE, events=len(rows), tables=sorted({e["table"] for e in entries}))


def build_silver(spark: SparkSession) -> None:
    ensure_tables(spark)
    rows = spark.sql(
        f"SELECT topic, partition_id, event_offset, kafka_key, raw_value FROM {BRONZE_TABLE} "
        f"ORDER BY source_ts_ms, lsn"
    ).collect()
    if not rows:
        raise RuntimeError("Bronze table is empty - run the bronze job first")
    messages = [
        (
            r["topic"],
            int(r["partition_id"] or 0),
            int(r["event_offset"] or 0),
            (r["kafka_key"] or "").encode("utf-8"),
            (r["raw_value"] or "").encode("utf-8"),
        )
        for r in rows
    ]
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    stats = process_events(spark, messages, now, {"received": 0, "valid": 0, "quarantined": 0, "ignored": 0})
    log("silver rebuilt", events=len(messages), stats=stats)
    for table in SILVER_SCHEMAS:
        count = spark.sql(f"SELECT count(*) AS c FROM {CATALOG}.{args['silver_db']}.{table}").first()["c"]
        log("silver table", table=table, rows=int(count))
    q = spark.sql(
        f"SELECT error_reason, count(*) AS events FROM {CATALOG}.{args['silver_db']}.quarantine_events "
        f"GROUP BY error_reason ORDER BY error_reason"
    ).collect()
    log("quarantine", by_reason={r["error_reason"]: int(r["events"]) for r in q})


def main() -> None:
    spark = SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    mode = args["job_mode"].lower()
    log("glue job start", mode=mode, job=args["JOB_NAME"], spark=str(spark.version), catalog=CATALOG)
    if mode == "bronze":
        build_bronze(spark)
    elif mode == "silver":
        build_silver(spark)
    else:
        raise RuntimeError(f"unknown job_mode {mode}")
    log("glue job done", mode=mode)


if __name__ == "__main__":
    main()
