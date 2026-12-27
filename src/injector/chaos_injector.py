"""Kafka-based chaos event injector.

The injector produces Debezium-shaped CDC envelopes directly on Kafka topics to
simulate at-least-once duplicates, late events and poison pills. It is used by
the generator process (when INJECT_* variables are set) and by the chaos scripts.
"""

from __future__ import annotations

import json
import logging
import random
import time
from typing import Any

from kafka import KafkaConsumer, KafkaProducer, TopicPartition

log = logging.getLogger("atlas.injector")

TABLES = ["plans", "customers", "subscriptions", "invoices", "payments"]


class KafkaChaosClient:
    def __init__(self, bootstrap_servers: str, topic_prefix: str = "saas") -> None:
        self.bootstrap_servers = bootstrap_servers
        self.topic_prefix = topic_prefix
        self._producer: KafkaProducer | None = None
        self._consumer: KafkaConsumer | None = None

    @property
    def producer(self) -> KafkaProducer:
        if self._producer is None:
            self._producer = KafkaProducer(
                bootstrap_servers=self.bootstrap_servers,
                acks="all",
                retries=3,
                linger_ms=5,
                key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else k,
                value_serializer=lambda v: v.encode("utf-8") if isinstance(v, str) else v,
            )
        return self._producer

    @property
    def consumer(self) -> KafkaConsumer:
        if self._consumer is None:
            self._consumer = KafkaConsumer(
                bootstrap_servers=self.bootstrap_servers,
                enable_auto_commit=False,
                group_id=None,
                consumer_timeout_ms=3000,
                request_timeout_ms=10000,
            )
        return self._consumer

    def topics(self) -> list[str]:
        return [f"{self.topic_prefix}.public.{t}" for t in TABLES]

    def close(self) -> None:
        for c in (self._producer, self._consumer):
            if c is not None:
                try:
                    c.close()
                except Exception:  # pragma: no cover - best effort
                    pass
        self._producer = None
        self._consumer = None

    # ------------------------------------------------------------------ read
    def fetch_latest(self, table: str | None = None) -> tuple[str, bytes, bytes] | None:
        """Fetch the latest record from one of the CDC topics."""
        c = self.consumer
        tables = [table] if table else TABLES
        candidates: list[tuple[str, int, int]] = []
        for t in tables:
            topic = f"{self.topic_prefix}.public.{t}"
            parts = c.partitions_for_topic(topic)
            if not parts:
                continue
            tps = [TopicPartition(topic, p) for p in sorted(parts)]
            try:
                ends = c.end_offsets(tps)
            except Exception as exc:  # broker hiccup
                log.warning("end_offsets failed for %s: %s", topic, exc)
                continue
            for tp in tps:
                end = ends.get(tp, 0)
                if end > 0:
                    candidates.append((topic, tp.partition, end - 1))
        if not candidates:
            return None
        random.shuffle(candidates)
        for topic, partition, offset in candidates:
            tp = TopicPartition(topic, partition)
            c.assign([tp])
            c.seek(tp, offset)
            records = c.poll(timeout_ms=3000, max_records=1)
            for recs in records.values():
                for r in recs:
                    return r.topic, r.key or b"", r.value or b""
        return None

    # ---------------------------------------------------------------- inject
    def inject_duplicate(self, rng: random.Random, table: str | None = None) -> bool:
        rec = self.fetch_latest(table)
        if not rec:
            return False
        topic, key, value = rec
        self.producer.send(topic, key=key, value=value).get(timeout=10)
        self.producer.flush()
        log.info("injected duplicate into %s", topic)
        return True

    def inject_late(self, rng: random.Random, table: str | None = None) -> bool:
        rec = self.fetch_latest(table)
        if not rec:
            return False
        topic, key, value = rec
        try:
            evt = json.loads(value)
            shift_ms = rng.randint(15 * 60 * 1000, 30 * 60 * 1000)
            src = evt.setdefault("source", {})
            old_ts = src.get("ts_ms", evt.get("ts_ms", int(time.time() * 1000)))
            src["ts_ms"] = int(old_ts) - shift_ms
            evt["ts_ms"] = int(evt.get("ts_ms", old_ts)) - shift_ms
            late = json.dumps(evt, separators=(",", ":")).encode("utf-8")
        except Exception:
            return False
        self.producer.send(topic, key=key, value=late).get(timeout=10)
        self.producer.flush()
        log.info("injected late event into %s (shift=%ss)", topic, shift_ms // 1000)
        return True

    def inject_bad(self, rng: random.Random, index: int | None = None) -> dict[str, Any]:
        """Inject a poison pill. Returns a small description of what was injected."""
        n = index if index is not None else rng.randint(1, 10**6)
        now_ms = int(time.time() * 1000)
        kind = n % 5
        if kind == 0:
            table = "invoices"
            after = {
                "invoice_id": f"inv_bad_{n}",
                "subscription_id": "sub_000001",
                "period_start": "2026-01-01T00:00:00Z",
                "period_end": "2026-02-01T00:00:00Z",
                "amount_cents": -500,
                "status": "open",
                "issued_at": "2026-01-01T00:00:00Z",
            }
            payload = self._envelope("invoices", "c", after=after, ts_ms=now_ms, lsn=n)
            desc = "negative_amount"
        elif kind == 1:
            table = "subscriptions"
            after = {
                "subscription_id": f"sub_bad_{n}",
                "customer_id": "cus_000001",
                "plan_id": "plan_growth",
                "status": "mystery_status",
                "seat_count": 3,
                "started_at": "2026-01-01T00:00:00Z",
                "updated_at": "2026-01-01T00:00:00Z",
            }
            payload = self._envelope("subscriptions", "c", after=after, ts_ms=now_ms, lsn=n)
            desc = "invalid_enum:status"
        elif kind == 2:
            table = "customers"
            after = {
                "email_hash": "deadbeef",
                "country": "FR",
                "segment": "smb",
                "created_at": "2026-01-01T00:00:00Z",
                "updated_at": "2026-01-01T00:00:00Z",
            }
            payload = self._envelope("customers", "c", after=after, ts_ms=now_ms, lsn=n)
            desc = "missing_primary_key"
        elif kind == 3:
            table = "payments"
            # Intentionally malformed JSON (poison pill).
            raw = '{"before":null,"after":{"payment_id":"pay_bad_%d","amount_cents":' % n
            topic = f"{self.topic_prefix}.public.{table}"
            self.producer.send(topic, key=f"pay_bad_{n}".encode(), value=raw.encode()).get(timeout=10)
            self.producer.flush()
            log.info("injected bad event kind=invalid_json into %s", topic)
            return {"kind": "invalid_json", "topic": topic}
        else:
            table = "payments"
            after = {
                "payment_id": f"pay_bad_{n}",
                "invoice_id": "inv_000001",
                "amount_cents": 1200,
                "status": "succeeded",
                "attempt_number": 0,
                "event_ts": "2026-01-01T00:00:00Z",
            }
            payload = self._envelope("payments", "c", after=after, ts_ms=now_ms, lsn=n)
            desc = "invalid_value:attempt_number"
        topic = f"{self.topic_prefix}.public.{table}"
        pk_col = {
            "customers": "customer_id",
            "subscriptions": "subscription_id",
            "invoices": "invoice_id",
            "payments": "payment_id",
            "plans": "plan_id",
        }[table]
        key = str(
            (payload.get("after") or payload.get("before") or {}).get(pk_col, f"bad_{n}")
        ).encode()
        self.producer.send(topic, key=key, value=json.dumps(payload).encode()).get(timeout=10)
        self.producer.flush()
        log.info("injected bad event kind=%s into %s", desc, topic)
        return {"kind": desc, "topic": topic}

    def _envelope(
        self,
        table: str,
        op: str,
        *,
        before: dict[str, Any] | None = None,
        after: dict[str, Any] | None = None,
        ts_ms: int,
        lsn: int,
    ) -> dict[str, Any]:
        return {
            "before": before,
            "after": after,
            "source": {
                "version": "2.7.3.Final",
                "connector": "postgresql",
                "name": "saas",
                "ts_ms": ts_ms,
                "snapshot": "false",
                "db": "atlas",
                "schema": "public",
                "table": table,
                "txId": lsn,
                "lsn": lsn,
            },
            "op": op,
            "ts_ms": ts_ms,
            "transaction": None,
        }
