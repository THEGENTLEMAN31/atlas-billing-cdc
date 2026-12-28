"""Spark Structured Streaming CDC pipeline: Kafka -> Bronze/Silver Iceberg.

Two streaming queries run in one Spark application:
  1. Bronze: append-only raw CDC archive in Iceberg (audit + replay source).
  2. Silver: parsing, validation, quarantine, deduplication by (source_ts_ms, lsn)
     and idempotent MERGE INTO / DELETE on current-state Iceberg tables.

The same core logic is reused by ``replay_bronze.py`` for deterministic replay.
"""

from __future__ import annotations

import json
import logging
import os
import re
import signal
import sys
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
log = logging.getLogger("atlas.streaming")

CATALOG = os.getenv("ICEBERG_CATALOG_NAME", "local")
BRONZE_NS = os.getenv("ICEBERG_BRONZE_NAMESPACE", "bronze")
SILVER_NS = os.getenv("ICEBERG_SILVER_NAMESPACE", "silver")
GOLD_NS = os.getenv("ICEBERG_GOLD_NAMESPACE", "gold")
REST_URI = os.getenv("ICEBERG_REST_URI", "http://iceberg-rest:8181")
WAREHOUSE = os.getenv("ICEBERG_WAREHOUSE", "s3://warehouse/")
S3_ENDPOINT = os.getenv("S3_ENDPOINT_URL", "http://minio:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", os.getenv("AWS_ACCESS_KEY_ID", "minioadmin"))
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", os.getenv("AWS_SECRET_ACCESS_KEY", "minioadmin123"))
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC_PREFIX = os.getenv("KAFKA_TOPIC_PREFIX", "saas")
SPARK_MASTER = os.getenv("SPARK_MASTER", "local[2]")
TRIGGER_INTERVAL = os.getenv("STREAM_TRIGGER_INTERVAL", "10 seconds")
CHECKPOINT_BASE = os.getenv("CHECKPOINT_BASE", "/opt/checkpoints")

BRONZE_TABLE = f"{CATALOG}.{BRONZE_NS}.cdc_events"
QUARANTINE_TABLE = f"{CATALOG}.{SILVER_NS}.quarantine_events"
TOMBSTONE_TABLE = f"{CATALOG}.{SILVER_NS}.cdc_tombstones"

TABLES = ["plans", "customers", "subscriptions", "invoices", "payments"]
PK_COL = {
    "plans": "plan_id",
    "customers": "customer_id",
    "subscriptions": "subscription_id",
    "invoices": "invoice_id",
    "payments": "payment_id",
}

# Typed current-state schemas for Silver tables (business columns only).
SILVER_SCHEMAS: dict[str, dict[str, str]] = {
    "plans": {
        "plan_id": "string",
        "name": "string",
        "monthly_price_cents": "bigint",
        "billing_cycle": "string",
        "is_active": "boolean",
        "updated_at": "timestamp",
    },
    "customers": {
        "customer_id": "string",
        "email_hash": "string",
        "country": "string",
        "segment": "string",
        "created_at": "timestamp",
        "updated_at": "timestamp",
    },
    "subscriptions": {
        "subscription_id": "string",
        "customer_id": "string",
        "plan_id": "string",
        "status": "string",
        "seat_count": "bigint",
        "started_at": "timestamp",
        "updated_at": "timestamp",
    },
    "invoices": {
        "invoice_id": "string",
        "subscription_id": "string",
        "period_start": "timestamp",
        "period_end": "timestamp",
        "amount_cents": "bigint",
        "status": "string",
        "issued_at": "timestamp",
    },
    "payments": {
        "payment_id": "string",
        "invoice_id": "string",
        "amount_cents": "bigint",
        "status": "string",
        "attempt_number": "bigint",
        "event_ts": "timestamp",
    },
}

ENUMS = {
    "billing_cycle": {"monthly", "annual"},
    "segment": {"smb", "mid_market", "enterprise"},
    "subscriptions.status": {"trial", "active", "past_due", "canceled"},
    "invoices.status": {"draft", "open", "paid", "void", "uncollectible"},
    "payments.status": {"pending", "succeeded", "failed", "refunded"},
}

META_COLUMNS = ["source_ts_ms", "lsn", "ingested_at"]
IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

BRONZE_SCHEMA = StructType(
    [
        StructField("topic", StringType(), True),
        StructField("partition_id", LongType(), True),
        StructField("event_offset", LongType(), True),
        StructField("kafka_key", StringType(), True),
        StructField("raw_value", StringType(), True),
        StructField("table_name", StringType(), True),
        StructField("op", StringType(), True),
        StructField("source_ts_ms", LongType(), True),
        StructField("lsn", LongType(), True),
        StructField("before_json", StringType(), True),
        StructField("after_json", StringType(), True),
        StructField("kafka_timestamp", TimestampType(), True),
        StructField("ingested_at", TimestampType(), True),
    ]
)

QUARANTINE_SCHEMA = StructType(
    [
        StructField("topic", StringType(), True),
        StructField("partition_id", LongType(), True),
        StructField("event_offset", LongType(), True),
        StructField("table_name", StringType(), True),
        StructField("pk", StringType(), True),
        StructField("op", StringType(), True),
        StructField("raw_payload", StringType(), True),
        StructField("error_reason", StringType(), True),
        StructField("source_ts_ms", LongType(), True),
        StructField("lsn", LongType(), True),
        StructField("quarantined_at", TimestampType(), True),
    ]
)

TOMBSTONE_SCHEMA = StructType(
    [
        StructField("table_name", StringType(), False),
        StructField("pk", StringType(), False),
        StructField("source_ts_ms", LongType(), False),
        StructField("lsn", LongType(), False),
        StructField("deleted_at", TimestampType(), False),
    ]
)


# --------------------------------------------------------------------- Spark
def build_spark(app_name: str = "atlas-billing-cdc-streaming") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master(SPARK_MASTER)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.type", "rest")
        .config(f"spark.sql.catalog.{CATALOG}.uri", REST_URI)
        .config(f"spark.sql.catalog.{CATALOG}.warehouse", WAREHOUSE)
        .config(f"spark.sql.catalog.{CATALOG}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(f"spark.sql.catalog.{CATALOG}.s3.endpoint", S3_ENDPOINT)
        .config(f"spark.sql.catalog.{CATALOG}.s3.path-style-access", "true")
        .config(f"spark.sql.catalog.{CATALOG}.s3.access-key-id", S3_ACCESS_KEY)
        .config(f"spark.sql.catalog.{CATALOG}.s3.secret-access-key", S3_SECRET_KEY)
        .config(f"spark.sql.catalog.{CATALOG}.s3.region", AWS_REGION)
        # REST catalog metadata cache defaults to 5 minutes, which makes long-lived
        # Spark sessions (catch-up watcher, streaming) read stale snapshots.
        .config(f"spark.sql.catalog.{CATALOG}.cache-enabled", "false")
        .config("spark.sql.defaultCatalog", CATALOG)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    # S3FileIO in Iceberg can also read standard AWS env/config; set Hadoop conf
    # for any component that falls back to s3a (not needed for local checkpoints).
    return spark


def ddl_cols(schema: dict[str, str], extra_meta: bool = True) -> str:
    cols = [f"{name} {typ}" for name, typ in schema.items()]
    if extra_meta:
        cols += ["source_ts_ms bigint", "lsn bigint", "ingested_at timestamp"]
    return ", ".join(cols)


def ensure_tables(spark: SparkSession) -> None:
    for ns in dict.fromkeys((BRONZE_NS, SILVER_NS, GOLD_NS)):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.{ns}")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {BRONZE_TABLE} (
            topic string,
            partition_id bigint,
            event_offset bigint,
            kafka_key string,
            raw_value string,
            table_name string,
            op string,
            source_ts_ms bigint,
            lsn bigint,
            before_json string,
            after_json string,
            kafka_timestamp timestamp,
            ingested_at timestamp
        ) USING iceberg
        PARTITIONED BY (days(ingested_at))
        TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet')
        """
    )
    for table, schema in SILVER_SCHEMAS.items():
        spark.sql(
            f"""
            CREATE TABLE IF NOT EXISTS {CATALOG}.{SILVER_NS}.{table} (
                {ddl_cols(schema)}
            ) USING iceberg
            TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet',
                           'write.merge.mode'='copy-on-write')
            """
        )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {QUARANTINE_TABLE} (
            topic string, partition_id bigint, event_offset bigint, table_name string,
            pk string, op string, raw_payload string, error_reason string,
            source_ts_ms bigint, lsn bigint, quarantined_at timestamp
        ) USING iceberg
        TBLPROPERTIES ('format-version'='2')
        """
    )
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {TOMBSTONE_TABLE} (
            table_name string, pk string, source_ts_ms bigint, lsn bigint, deleted_at timestamp
        ) USING iceberg
        TBLPROPERTIES ('format-version'='2')
        """
    )


# -------------------------------------------------------------- validation
def parse_timestamp(value: Any) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        dt = value
    elif isinstance(value, (int, float)) and not isinstance(value, bool):
        num = float(value)
        if abs(num) > 1e14:  # microseconds
            seconds = num / 1_000_000.0
        elif abs(num) > 1e11:  # milliseconds
            seconds = num / 1000.0
        else:
            seconds = num
        dt = datetime.fromtimestamp(seconds, tz=timezone.utc)
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(text)
        except ValueError:
            return None
    else:
        return None
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


def _int_value(value: Any) -> int | None:
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, str):
        try:
            return int(value)
        except ValueError:
            return None
    return None


def _bool_value(value: Any) -> bool | None:
    if isinstance(value, bool):
        return value
    if isinstance(value, int) and value in (0, 1):
        return bool(value)
    if isinstance(value, str) and value.lower() in ("true", "false"):
        return value.lower() == "true"
    return None


def validate_event(
    table: str, op: Any, before: Any, after: Any, source_ts_ms: Any, lsn: Any
) -> tuple[dict[str, Any] | None, str | None]:
    """Validate a Debezium change event. Returns (record, error_reason)."""
    if table not in SILVER_SCHEMAS:
        return None, f"unknown_table:{table}"
    if op not in ("c", "r", "u", "d"):
        return None, f"invalid_op:{op}"
    ts_ms = _int_value(source_ts_ms)
    lsn_int = _int_value(lsn)
    if ts_ms is None or ts_ms <= 0:
        return None, "missing_or_invalid_source_ts_ms"
    if lsn_int is None:
        return None, "missing_or_invalid_lsn"

    pk_col = PK_COL[table]
    payload = before if op == "d" else after
    if not isinstance(payload, dict):
        return None, "missing_before_after_payload"
    pk_val = payload.get(pk_col)
    if pk_val is None or (isinstance(pk_val, str) and not pk_val.strip()):
        return None, "missing_primary_key"
    pk_val = str(pk_val)
    if op == "d":
        return {"__op__": "d", pk_col: pk_val, "source_ts_ms": ts_ms, "lsn": lsn_int}, None

    schema = SILVER_SCHEMAS[table]
    record: dict[str, Any] = {pk_col: pk_val}
    for field, typ in schema.items():
        if field == pk_col:
            continue
        raw = after.get(field)
        if raw is None:
            return None, f"missing_required_field:{field}"
        if typ == "string":
            if not isinstance(raw, str) or raw == "":
                return None, f"invalid_type:{field}"
            record[field] = raw
        elif typ == "bigint":
            iv = _int_value(raw)
            if iv is None:
                return None, f"invalid_type:{field}"
            if field in ("amount_cents", "monthly_price_cents") and iv < 0:
                return None, f"negative_amount:{field}"
            if field in ("seat_count", "attempt_number") and iv < 1:
                return None, f"invalid_value:{field}"
            record[field] = iv
        elif typ == "boolean":
            bv = _bool_value(raw)
            if bv is None:
                return None, f"invalid_type:{field}"
            record[field] = bv
        elif typ == "timestamp":
            tv = parse_timestamp(raw)
            if tv is None:
                return None, f"invalid_timestamp:{field}"
            record[field] = tv
    # Enumerations (plan billing_cycle, customer segment, statuses).
    if table == "plans" and record["billing_cycle"] not in ENUMS["billing_cycle"]:
        return None, "invalid_enum:billing_cycle"
    if table == "customers" and record["segment"] not in ENUMS["segment"]:
        return None, "invalid_enum:segment"
    if table in ("subscriptions", "invoices", "payments"):
        allowed = ENUMS[f"{table}.status"]
        if record["status"] not in allowed:
            return None, "invalid_enum:status"
    # Extra business columns (schema evolution, e.g. customers.promo_code).
    for key, value in after.items():
        if key in schema or key in ("__op__",):
            continue
        if not isinstance(key, str) or not IDENT_RE.match(key):
            return None, f"invalid_field_name:{key}"
        record[key] = value
    record["source_ts_ms"] = ts_ms
    record["lsn"] = lsn_int
    return record, None


# ----------------------------------------------------------- schema evolve
def _spark_type_for_values(values: list[Any]) -> str:
    sample = next((v for v in values if v is not None), None)
    if isinstance(sample, bool):
        return "boolean"
    if isinstance(sample, int):
        return "bigint"
    if isinstance(sample, float):
        return "double"
    return "string"


def ensure_columns(spark: SparkSession, target: str, records: list[dict[str, Any]]) -> list[str]:
    """Add unknown business columns to an Iceberg table (schema evolution)."""
    existing = set(spark.table(target).schema.fieldNames())
    new_cols: dict[str, list[Any]] = {}
    for rec in records:
        for key, value in rec.items():
            if key.startswith("__") or key in existing or key in ("source_ts_ms", "lsn"):
                continue
            if not IDENT_RE.match(key):
                continue
            new_cols.setdefault(key, []).append(value)
    added = []
    for col, values in new_cols.items():
        typ = _spark_type_for_values(values)
        log.info("schema evolution: ALTER TABLE %s ADD COLUMNS (%s %s)", target, col, typ)
        spark.sql(f"ALTER TABLE {target} ADD COLUMNS (`{col}` {typ})")
        added.append(col)
    return added


def _coerce(value: Any, typ: Any) -> Any:
    """Coerce a Python value to the target Spark schema field type."""
    if value is None:
        return None
    if isinstance(typ, TimestampType):
        return value if isinstance(value, datetime) else parse_timestamp(value)
    if isinstance(typ, BooleanType):
        return value if isinstance(value, bool) else _bool_value(value)
    if isinstance(typ, LongType):
        return value if isinstance(value, int) and not isinstance(value, bool) else _int_value(value)
    if isinstance(typ, DoubleType):
        try:
            return float(value)
        except (TypeError, ValueError):
            return None
    if isinstance(typ, StringType):
        return str(value)
    return value


def records_to_df(spark: SparkSession, target: str, records: list[dict[str, Any]], now: datetime) -> DataFrame:
    schema = spark.table(target).schema
    fields = schema.fieldNames()
    rows: list[dict[str, Any]] = []
    for rec in records:
        row: dict[str, Any] = {}
        for field in schema.fields:
            if field.name == "ingested_at":
                value = now
            else:
                value = rec.get(field.name)
            row[field.name] = _coerce(value, field.dataType)
        rows.append(row)
    return spark.createDataFrame(rows, schema=schema)


# --------------------------------------------------------------- merging
def select_latest_records(table: str, events: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Deterministic dedup inside a micro-batch: for each PK keep the record with
    the highest (source_ts_ms, lsn). Input order does not matter."""
    pk = PK_COL[table]
    latest: dict[str, dict[str, Any]] = {}
    for rec in events:
        key = str(rec[pk])
        cur = latest.get(key)
        if cur is None or (rec["source_ts_ms"], rec["lsn"]) >= (cur["source_ts_ms"], cur["lsn"]):
            latest[key] = rec
    return latest


def apply_table_batch(spark: SparkSession, table: str, events: list[dict[str, Any]], now: datetime) -> None:
    target = f"{CATALOG}.{SILVER_NS}.{table}"
    pk = PK_COL[table]

    latest = select_latest_records(table, events)
    deletes = [r for r in latest.values() if r.get("__op__") == "d"]
    upserts = [r for r in latest.values() if r.get("__op__") != "d"]

    # 1) Record tombstones for deletes (monotonic watermark per PK).
    if deletes:
        tomb_rows = [
            {
                "table_name": table,
                "pk": str(r[pk]),
                "source_ts_ms": int(r["source_ts_ms"]),
                "lsn": int(r["lsn"]),
                "deleted_at": now,
            }
            for r in deletes
        ]
        tomb_df = spark.createDataFrame(tomb_rows, schema=TOMBSTONE_SCHEMA)
        tomb_df.createOrReplaceTempView("_tombstone_batch")
        spark.sql(
            f"""
            MERGE INTO {TOMBSTONE_TABLE} t
            USING _tombstone_batch s
            ON t.table_name = s.table_name AND t.pk = s.pk
            WHEN MATCHED AND (s.source_ts_ms > t.source_ts_ms OR
                              (s.source_ts_ms = t.source_ts_ms AND s.lsn > t.lsn))
                THEN UPDATE SET t.source_ts_ms = s.source_ts_ms, t.lsn = s.lsn, t.deleted_at = s.deleted_at
            WHEN NOT MATCHED THEN INSERT (table_name, pk, source_ts_ms, lsn, deleted_at)
                VALUES (s.table_name, s.pk, s.source_ts_ms, s.lsn, s.deleted_at)
            """
        )
        # Physical delete from Silver (GDPR op=d semantics).
        spark.sql(
            f"""
            MERGE INTO {target} t
            USING (SELECT pk FROM {TOMBSTONE_TABLE} WHERE table_name = '{table}') s
            ON t.{pk} = s.pk
            WHEN MATCHED THEN DELETE
            """
        )
        spark.catalog.dropTempView("_tombstone_batch")

    # 2) Upserts, blocked by a tombstone that is newer or equal.
    if upserts:
        ensure_columns(spark, target, upserts)
        df = records_to_df(spark, target, upserts, now)
        df.createOrReplaceTempView("_upsert_batch")
        tomb = (
            spark.table(TOMBSTONE_TABLE)
            .filter(F.col("table_name") == F.lit(table))
            .select(
                F.col("pk").alias("__tomb_pk"),
                F.col("source_ts_ms").alias("__tomb_ts"),
                F.col("lsn").alias("__tomb_lsn"),
            )
        )
        tomb.createOrReplaceTempView("_tombstones_current")
        allowed = spark.sql(
            """
            SELECT s.* FROM _upsert_batch s
            LEFT JOIN _tombstones_current t ON s.`%s` = t.__tomb_pk
            WHERE t.__tomb_pk IS NULL
               OR s.source_ts_ms > t.__tomb_ts
               OR (s.source_ts_ms = t.__tomb_ts AND s.lsn > t.__tomb_lsn)
            """
            % pk
        )
        allowed.createOrReplaceTempView("_upsert_allowed")
        cols = spark.table(target).schema.fieldNames()
        set_clause = ", ".join(f"t.`{c}` = s.`{c}`" for c in cols if c != pk)
        insert_cols = ", ".join(f"`{c}`" for c in cols)
        source_cols = ", ".join(f"s.`{c}`" for c in cols)
        spark.sql(
            f"""
            MERGE INTO {target} t
            USING _upsert_allowed s
            ON t.`{pk}` = s.`{pk}`
            WHEN MATCHED AND (s.source_ts_ms > t.source_ts_ms OR
                              (s.source_ts_ms = t.source_ts_ms AND s.lsn > t.lsn))
                THEN UPDATE SET {set_clause}
            WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({source_cols})
            """
        )
        for view in ("_upsert_batch", "_tombstones_current", "_upsert_allowed"):
            spark.catalog.dropTempView(view)


def write_quarantine(spark: SparkSession, rows: list[dict[str, Any]]) -> None:
    if not rows:
        return
    df = spark.createDataFrame(rows, schema=QUARANTINE_SCHEMA)
    # Idempotent by Kafka coordinates so replaying Bronze does not duplicate
    # quarantined events in the Silver quarantine table.
    existing = spark.table(QUARANTINE_TABLE).select("topic", "partition_id", "event_offset")
    new_rows = df.join(existing, ["topic", "partition_id", "event_offset"], "left_anti")
    if new_rows.limit(1).count() > 0:
        new_rows.writeTo(QUARANTINE_TABLE).append()


def process_events(
    spark: SparkSession,
    messages: list[tuple[str, int, int, Any, Any]],
    now: datetime,
    stats: dict[str, int] | None = None,
) -> dict[str, int]:
    """Process (topic, partition, offset, key, value) records into Silver.

    Exposed separately from the streaming query so the exact same code path can
    be used by ``replay_bronze.py`` and unit tests.
    """
    stats = stats or {"received": 0, "valid": 0, "quarantined": 0, "ignored": 0}
    valid_by_table: dict[str, list[dict[str, Any]]] = {t: [] for t in TABLES}
    quarantine: list[dict[str, Any]] = []

    for topic, partition, offset, key, value in messages:
        stats["received"] += 1
        if value is None:
            stats["ignored"] += 1  # Kafka tombstone record
            continue
        raw = value.decode("utf-8", errors="replace") if isinstance(value, (bytes, bytearray)) else str(value)
        topic_suffix = topic.split(".public.")[-1] if ".public." in topic else ""
        table_name = topic_suffix if topic_suffix in SILVER_SCHEMAS else topic_suffix or "unknown"
        pk_val: str | None = None
        op = None
        src_ts = None
        lsn = None

        def quarantine_row(reason: str) -> None:
            quarantine.append(
                {
                    "topic": topic,
                    "partition_id": int(partition),
                    "event_offset": int(offset),
                    "table_name": table_name,
                    "pk": pk_val,
                    "op": op,
                    "raw_payload": raw[:65536],
                    "error_reason": reason,
                    "source_ts_ms": src_ts if isinstance(src_ts, int) else None,
                    "lsn": lsn if isinstance(lsn, int) else None,
                    "quarantined_at": now,
                }
            )
            stats["quarantined"] += 1

        try:
            evt = json.loads(raw)
        except Exception:  # noqa: BLE001
            quarantine_row("invalid_json")
            continue
        if not isinstance(evt, dict):
            quarantine_row("payload_not_object")
            continue
        source = evt.get("source") if isinstance(evt.get("source"), dict) else {}
        op = evt.get("op")
        raw_ts = source.get("ts_ms")
        raw_lsn = source.get("lsn")
        src_ts = _int_value(raw_ts)
        lsn = _int_value(raw_lsn)
        payload = evt.get("before") if op == "d" else evt.get("after")
        if isinstance(payload, dict):
            pk_candidate = payload.get(PK_COL.get(table_name, ""), None)
            pk_val = str(pk_candidate) if pk_candidate is not None else None
        if table_name not in SILVER_SCHEMAS:
            quarantine_row(f"unknown_table:{table_name}")
            continue
        # Initial-snapshot records may carry lsn=null in Debezium; treat the
        # snapshot read as lsn 0 (its ts_ms still orders it against live rows).
        eff_lsn = raw_lsn
        if raw_lsn is None and source.get("snapshot") in ("true", True):
            eff_lsn = 0
        record, error = validate_event(table_name, op, evt.get("before"), evt.get("after"), raw_ts, eff_lsn)
        if error is not None or record is None:
            if table_name in PK_COL and isinstance(payload, dict):
                pk_candidate = payload.get(PK_COL[table_name])
                pk_val = str(pk_candidate) if pk_candidate is not None else None
            quarantine_row(error or "validation_failed")
            continue
        # PK was validated; for deletes records use before payload PK.
        if pk_val is None:
            pk_val = str(record.get(PK_COL[table_name], ""))
        valid_by_table[table_name].append(record)
        stats["valid"] += 1

    write_quarantine(spark, quarantine)
    for table in TABLES:
        if valid_by_table[table]:
            apply_table_batch(spark, table, valid_by_table[table], now)
    return stats


# --------------------------------------------------------------- streaming
def kafka_stream(spark: SparkSession) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribePattern", rf"{re.escape(TOPIC_PREFIX)}\.public\..*")
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )


def build_bronze_df(raw: DataFrame) -> DataFrame:
    event_schema = StructType(
        [
            StructField("op", StringType(), True),
            StructField("ts_ms", LongType(), True),
            StructField(
                "source",
                StructType(
                    [
                        StructField("table", StringType(), True),
                        StructField("ts_ms", LongType(), True),
                        StructField("lsn", LongType(), True),
                        StructField("txId", LongType(), True),
                    ]
                ),
                True,
            ),
        ]
    )
    raw_value = F.col("value").cast("string")
    parsed = F.from_json(raw_value, event_schema, {"mode": "PERMISSIVE"})
    return (
        raw.select(
            F.col("topic").alias("topic"),
            F.col("partition").cast("long").alias("partition_id"),
            F.col("offset").cast("long").alias("event_offset"),
            F.col("key").cast("string").alias("kafka_key"),
            raw_value.alias("raw_value"),
            F.regexp_extract(F.col("topic"), r"\.public\.(.+)$", 1).alias("table_name"),
            parsed["op"].alias("op"),
            parsed["source"]["ts_ms"].alias("source_ts_ms"),
            parsed["source"]["lsn"].alias("lsn"),
            F.get_json_object(raw_value, "$.before").alias("before_json"),
            F.get_json_object(raw_value, "$.after").alias("after_json"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.current_timestamp().alias("ingested_at"),
        )
        .select([f.name for f in BRONZE_SCHEMA.fields])
    )


def run() -> None:
    spark = build_spark()
    ensure_tables(spark)
    log.info("catalog=%s rest=%s warehouse=%s kafka=%s", CATALOG, REST_URI, WAREHOUSE, KAFKA_BOOTSTRAP)

    bronze_query = (
        build_bronze_df(kafka_stream(spark))
        .writeStream.format("iceberg")
        .outputMode("append")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/bronze")
        .toTable(BRONZE_TABLE)
    )

    def silver_batch(batch_df: DataFrame, batch_id: int) -> None:
        now = datetime.now(timezone.utc).replace(tzinfo=None)
        rows = batch_df.select("topic", "partition", "offset", "key", "value").collect()
        messages = [(r["topic"], r["partition"], r["offset"], r["key"], r["value"]) for r in rows]
        stats = process_events(spark, messages, now)
        log.info("silver batch %s: %s", batch_id, json.dumps(stats, sort_keys=True))

    silver_query = (
        kafka_stream(spark)
        .writeStream.foreachBatch(silver_batch)
        .outputMode("update")
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/silver")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )

    log.info("streaming queries started (trigger=%s)", TRIGGER_INTERVAL)

    def _stop(signum, frame):  # noqa: ANN001
        log.info("received signal %s, stopping queries", signum)
        for q in spark.streams.active:
            try:
                q.stop()
            except Exception:  # noqa: BLE001
                pass

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    try:
        spark.streams.awaitAnyTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(run())
