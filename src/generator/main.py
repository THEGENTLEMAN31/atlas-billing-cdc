"""Deterministic SaaS billing domain generator.

Writes realistic, stateful mutations into PostgreSQL (the OLTP source) so that
Debezium captures them from the WAL. The generator can also inject CDC-level
chaos (duplicates, late events, poison pills) into Kafka and GDPR deletes into
PostgreSQL via environment variables or CLI flags.

Usage (inside the generator container):
    python -m generator.main                    # continuous loop
    python -m generator.main --actions 20       # 20 actions then exit
    python -m generator.main --bootstrap-only   # schema seed only
    python -m generator.main --gdpr-delete 3    # delete 3 oldest customers
    python -m generator.main --inject-bad 5     # inject 5 poison pills
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import random
import signal
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

import psycopg
from psycopg.rows import dict_row

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
log = logging.getLogger("atlas.generator")

PREFIXES = {
    "customer": ("customers", "customer_id", "cus"),
    "subscription": ("subscriptions", "subscription_id", "sub"),
    "invoice": ("invoices", "invoice_id", "inv"),
    "payment": ("payments", "payment_id", "pay"),
}

PLANS = [
    ("plan_starter", "Starter", 2900, "monthly", True),
    ("plan_growth", "Growth", 9900, "monthly", True),
    ("plan_scale", "Scale", 29900, "monthly", True),
    ("plan_enterprise", "Enterprise", 99900, "annual", True),
]

COUNTRIES = ["US", "FR", "DE", "GB", "CA", "MA", "NG", "IN", "BR", "JP"]
COUNTRY_WEIGHTS = [25, 15, 10, 10, 8, 5, 5, 8, 8, 6]
SEGMENTS = ["smb", "mid_market", "enterprise"]
SEGMENT_WEIGHTS = [68, 24, 8]
SEGMENT_PLANS = {
    "smb": ["plan_starter", "plan_growth", "plan_scale"],
    "mid_market": ["plan_growth", "plan_scale", "plan_enterprise"],
    "enterprise": ["plan_scale", "plan_enterprise"],
}
SEGMENT_PLAN_WEIGHTS = {
    "smb": [55, 40, 5],
    "mid_market": [50, 40, 10],
    "enterprise": [40, 60],
}
SEAT_RANGES = {"smb": (1, 10), "mid_market": (8, 80), "enterprise": (60, 500)}
FAILURE_PROB = {"smb": 0.08, "mid_market": 0.05, "enterprise": 0.03}


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class Store:
    """Tiny wrapper around a psycopg connection with retry-on-reconnect."""

    def __init__(self, conninfo: str) -> None:
        self.conninfo = conninfo
        self.conn: psycopg.Connection | None = None
        self.connect()

    def connect(self) -> None:
        last_exc: Exception | None = None
        for attempt in range(60):
            try:
                self.conn = psycopg.connect(
                    self.conninfo,
                    autocommit=True,
                    row_factory=dict_row,
                    connect_timeout=5,
                )
                return
            except Exception as exc:  # noqa: BLE001
                last_exc = exc
                log.warning("PostgreSQL not ready (%s/%s): %s", attempt + 1, 60, exc)
                time.sleep(2)
        raise RuntimeError(f"cannot connect to PostgreSQL: {last_exc}")

    def reconnect(self) -> None:
        try:
            if self.conn is not None:
                self.conn.close()
        except Exception:  # noqa: BLE001
            pass
        self.connect()

    def fetchall(self, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        assert self.conn is not None
        with self.conn.cursor() as cur:
            cur.execute(sql, params)
            return list(cur.fetchall())

    def fetchone(self, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
        assert self.conn is not None
        with self.conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchone()

    def scalar(self, sql: str, params: tuple[Any, ...] = ()) -> Any:
        row = self.fetchone(sql, params)
        return next(iter(row.values())) if row else None

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> int:
        assert self.conn is not None
        with self.conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.rowcount


@dataclass
class GeneratorConfig:
    seed: int = 42
    mode: str = "steady"
    interval: float = 1.0
    bootstrap_customers: int = 25
    duplicates_rate: float = 0.0
    late_rate: float = 0.0
    bad_rate: float = 0.0
    gdpr_deletes: bool = False
    kafka_bootstrap: str = "kafka:9092"
    topic_prefix: str = "saas"

    @classmethod
    def from_env(cls) -> "GeneratorConfig":
        return cls(
            seed=int(os.getenv("GENERATOR_SEED", "42")),
            mode=os.getenv("GENERATOR_MODE", "steady").lower(),
            interval=float(os.getenv("GENERATOR_INTERVAL_SECONDS", "1.0")),
            bootstrap_customers=int(os.getenv("BOOTSTRAP_CUSTOMERS", "25")),
            duplicates_rate=float(os.getenv("INJECT_DUPLICATES_RATE", "0.0")),
            late_rate=float(os.getenv("INJECT_LATE_EVENTS_RATE", "0.0")),
            bad_rate=float(os.getenv("INJECT_BAD_EVENTS_RATE", "0.0")),
            gdpr_deletes=os.getenv("INJECT_GDPR_DELETES", "false").strip().lower()
            in ("1", "true", "yes", "on"),
            kafka_bootstrap=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
            topic_prefix=os.getenv("KAFKA_TOPIC_PREFIX", "saas"),
        )


class Generator:
    def __init__(self, store: Store, cfg: GeneratorConfig) -> None:
        self.store = store
        self.cfg = cfg
        self.rng = random.Random(cfg.seed)
        self.counter = 0
        self._seq = {k: 0 for k in PREFIXES}
        self._plan_prices: dict[str, int] = {}
        self._chaos = None
        self._bad_counter = 0

    # ------------------------------------------------------------- helpers
    def _init_sequences(self) -> None:
        for kind, (table, col, _prefix) in PREFIXES.items():
            value = self.store.scalar(
                f"SELECT COALESCE(MAX(CAST(SUBSTRING({col} FROM '[0-9]+$') AS INTEGER)), 0) AS m FROM {table}"
            )
            self._seq[kind] = int(value or 0)

    def next_id(self, kind: str) -> str:
        table, _col, prefix = PREFIXES[kind]
        self._seq[kind] += 1
        return f"{prefix}_{self._seq[kind]:06d}"

    def _refresh_plans(self) -> None:
        rows = self.store.fetchall("SELECT plan_id, monthly_price_cents FROM plans")
        self._plan_prices = {r["plan_id"]: int(r["monthly_price_cents"]) for r in rows}

    def _chaos_client(self):
        if self._chaos is None:
            from injector.chaos_injector import KafkaChaosClient

            self._chaos = KafkaChaosClient(self.cfg.kafka_bootstrap, self.cfg.topic_prefix)
        return self._chaos

    def _pick(self, items: list[Any], weights: list[float] | None = None) -> Any:
        if weights is None:
            return self.rng.choice(items)
        return self.rng.choices(items, weights=weights, k=1)[0]

    # ----------------------------------------------------------- bootstrap
    def ensure_plans(self) -> None:
        if int(self.store.scalar("SELECT count(*) AS c FROM plans") or 0) == 0:
            with self.store.conn.transaction():  # type: ignore[union-attr]
                for plan_id, name, price, cycle, active in PLANS:
                    self.store.execute(
                        "INSERT INTO plans (plan_id, name, monthly_price_cents, billing_cycle, is_active, updated_at) "
                        "VALUES (%s, %s, %s, %s, %s, %s)",
                        (plan_id, name, price, cycle, active, utcnow()),
                    )
            log.info("seeded %s plans", len(PLANS))

    def bootstrap(self) -> None:
        self.ensure_plans()
        self._refresh_plans()
        existing = int(self.store.scalar("SELECT count(*) AS c FROM customers") or 0)
        if existing > 0:
            log.info("bootstrap skipped: %s customers already present", existing)
            return
        now = utcnow()
        n = self.cfg.bootstrap_customers
        log.info("bootstrapping %s customers with historical billing data", n)
        with self.store.conn.transaction():  # type: ignore[union-attr]
            for i in range(n):
                self._create_customer_bundle(now, historical=True, index=i)
        self._init_sequences()
        self._refresh_plans()
        log.info(
            "bootstrap done: customers=%s subscriptions=%s invoices=%s payments=%s",
            self.store.scalar("SELECT count(*) AS c FROM customers"),
            self.store.scalar("SELECT count(*) AS c FROM subscriptions"),
            self.store.scalar("SELECT count(*) AS c FROM invoices"),
            self.store.scalar("SELECT count(*) AS c FROM payments"),
        )

    def _new_customer_values(self, now: datetime, historical: bool = False) -> dict[str, Any]:
        segment = self._pick(SEGMENTS, SEGMENT_WEIGHTS)
        country = self._pick(COUNTRIES, COUNTRY_WEIGHTS)
        created_at = now
        if historical:
            created_at = now - timedelta(days=self.rng.randint(3, 420), minutes=self.rng.randint(0, 1439))
        customer_id = self.next_id("customer")
        email_hash = hashlib.sha256(
            f"{customer_id}@example.test:{self.rng.getrandbits(64)}".encode()
        ).hexdigest()
        return {
            "customer_id": customer_id,
            "email_hash": email_hash,
            "country": country,
            "segment": segment,
            "created_at": created_at,
            "updated_at": created_at,
        }

    def _new_subscription_values(
        self,
        customer: dict[str, Any],
        now: datetime,
        *,
        historical: bool,
        status: str | None = None,
    ) -> dict[str, Any]:
        segment = customer["segment"]
        plan_id = self._pick(SEGMENT_PLANS[segment], SEGMENT_PLAN_WEIGHTS[segment])
        started_at = customer["created_at"] + timedelta(minutes=self.rng.randint(0, 90))
        if status is None:
            if historical:
                status = self._pick(
                    ["active", "trial", "past_due", "canceled"], [70, 12, 10, 8]
                )
            else:
                status = "trial"
        lo, hi = SEAT_RANGES[segment]
        # Skewed towards small seat counts; enterprise still reaches large values.
        seat_count = max(1, int(lo + (hi - lo) * (self.rng.random() ** 2)))
        updated_at = started_at
        if historical:
            # Some recent history so SCD2 has meaningful updated_at values.
            updated_at = now - timedelta(minutes=self.rng.randint(0, 60 * 24 * 30))
            if updated_at < started_at:
                updated_at = started_at
        return {
            "subscription_id": self.next_id("subscription"),
            "customer_id": customer["customer_id"],
            "plan_id": plan_id,
            "status": status,
            "seat_count": seat_count,
            "started_at": started_at,
            "updated_at": updated_at,
        }

    def _insert_customer(self, c: dict[str, Any]) -> None:
        self.store.execute(
            "INSERT INTO customers (customer_id, email_hash, country, segment, created_at, updated_at) "
            "VALUES (%(customer_id)s, %(email_hash)s, %(country)s, %(segment)s, %(created_at)s, %(updated_at)s)",
            c,
        )

    def _insert_subscription(self, s: dict[str, Any]) -> None:
        self.store.execute(
            "INSERT INTO subscriptions (subscription_id, customer_id, plan_id, status, seat_count, started_at, updated_at) "
            "VALUES (%(subscription_id)s, %(customer_id)s, %(plan_id)s, %(status)s, %(seat_count)s, %(started_at)s, %(updated_at)s)",
            s,
        )

    def _insert_invoice(
        self,
        invoice_id: str,
        subscription_id: str,
        period_start: datetime,
        period_end: datetime,
        amount_cents: int,
        status: str,
        issued_at: datetime,
    ) -> None:
        self.store.execute(
            "INSERT INTO invoices (invoice_id, subscription_id, period_start, period_end, amount_cents, status, issued_at) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s)",
            (invoice_id, subscription_id, period_start, period_end, amount_cents, status, issued_at),
        )

    def _insert_payment(
        self,
        payment_id: str,
        invoice_id: str,
        amount_cents: int,
        status: str,
        attempt_number: int,
        event_ts: datetime,
    ) -> None:
        self.store.execute(
            "INSERT INTO payments (payment_id, invoice_id, amount_cents, status, attempt_number, event_ts) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            (payment_id, invoice_id, amount_cents, status, attempt_number, event_ts),
        )

    def _create_customer_bundle(self, now: datetime, *, historical: bool, index: int = 0) -> None:
        customer = self._new_customer_values(now, historical=historical)
        self._insert_customer(customer)
        sub = self._new_subscription_values(customer, now, historical=historical)
        self._insert_subscription(sub)
        price = self._plan_prices.get(sub["plan_id"], 2900)
        amount = price * int(sub["seat_count"])

        if sub["status"] == "trial":
            return
        n_invoices = 1 if sub["status"] == "active" else self.rng.randint(1, 3)
        for k in range(n_invoices):
            age_days = 30 * (n_invoices - k)
            issued_at = now - timedelta(days=age_days) + timedelta(minutes=self.rng.randint(0, 600))
            if issued_at < sub["started_at"]:
                issued_at = sub["started_at"] + timedelta(minutes=5)
            period_start = issued_at
            period_end = issued_at + timedelta(days=30)
            latest = k == n_invoices - 1
            if sub["status"] == "active":
                inv_status = "open" if (latest and self.rng.random() < 0.15) else "paid"
            elif sub["status"] == "past_due":
                inv_status = "open" if latest else "paid"
            else:  # canceled
                inv_status = "uncollectible" if latest else "paid"
            invoice_id = self.next_id("invoice")
            self._insert_invoice(
                invoice_id, sub["subscription_id"], period_start, period_end, amount, inv_status, issued_at
            )
            event_ts = issued_at + timedelta(minutes=self.rng.randint(1, 120))
            if inv_status == "paid":
                self._insert_payment(
                    self.next_id("payment"), invoice_id, amount, "succeeded", 1, event_ts
                )
            elif inv_status == "open":
                self._insert_payment(
                    self.next_id("payment"), invoice_id, amount, "pending", 1, event_ts
                )
            else:
                self._insert_payment(
                    self.next_id("payment"), invoice_id, amount, "failed", 1, event_ts
                )

    # ------------------------------------------------------------ actions
    def _choose_subscription(self, statuses: tuple[str, ...]) -> dict[str, Any] | None:
        placeholders = ",".join(["%s"] * len(statuses))
        rows = self.store.fetchall(
            f"SELECT * FROM subscriptions WHERE status IN ({placeholders}) ORDER BY subscription_id",
            statuses,
        )
        return self._pick(rows) if rows else None

    def action_new_customer(self, now: datetime) -> bool:
        customer = self._new_customer_values(now, historical=False)
        self._insert_customer(customer)
        sub = self._new_subscription_values(customer, now, historical=False, status="trial")
        self._insert_subscription(sub)
        log.info("new_customer %s subscription=%s plan=%s", customer["customer_id"], sub["subscription_id"], sub["plan_id"])
        return True

    def action_update_customer(self, now: datetime) -> bool:
        rows = self.store.fetchall("SELECT * FROM customers ORDER BY customer_id")
        if not rows:
            return False
        c = self._pick(rows)
        country = self._pick(COUNTRIES, COUNTRY_WEIGHTS)
        if country == c["country"]:
            country = self._pick([x for x in COUNTRIES if x != c["country"]])
        segment = c["segment"]
        if self.rng.random() < 0.25:
            segment = self._pick(SEGMENTS, SEGMENT_WEIGHTS)
        self.store.execute(
            "UPDATE customers SET country = %s, segment = %s, updated_at = %s WHERE customer_id = %s",
            (country, segment, now, c["customer_id"]),
        )
        log.info("update_customer %s country=%s segment=%s", c["customer_id"], country, segment)
        return True

    def action_convert_trial(self, now: datetime) -> bool:
        sub = self._choose_subscription(("trial",))
        if not sub:
            return False
        price = self._plan_prices.get(sub["plan_id"], 2900)
        amount = price * int(sub["seat_count"])
        invoice_id = self.next_id("invoice")
        self._insert_invoice(
            invoice_id, sub["subscription_id"], now - timedelta(days=30), now, amount, "open", now
        )
        payment_id = self.next_id("payment")
        self._insert_payment(payment_id, invoice_id, amount, "pending", 1, now)
        paid_at = now + timedelta(seconds=1)
        self.store.execute(
            "UPDATE payments SET status = 'succeeded', event_ts = %s WHERE payment_id = %s",
            (paid_at, payment_id),
        )
        self.store.execute("UPDATE invoices SET status = 'paid' WHERE invoice_id = %s", (invoice_id,))
        self.store.execute(
            "UPDATE subscriptions SET status = 'active', updated_at = %s WHERE subscription_id = %s",
            (paid_at, sub["subscription_id"]),
        )
        log.info("convert_trial %s -> active invoice=%s amount=%s", sub["subscription_id"], invoice_id, amount)
        return True

    def _customer_segment(self, customer_id: str) -> str:
        row = self.store.fetchone("SELECT segment FROM customers WHERE customer_id = %s", (customer_id,))
        return row["segment"] if row else "smb"

    def action_invoice_payment(self, now: datetime) -> bool:
        sub = self._choose_subscription(("active", "past_due"))
        if not sub:
            return False
        segment = self._customer_segment(sub["customer_id"])
        price = self._plan_prices.get(sub["plan_id"], 2900)
        amount = price * int(sub["seat_count"])
        invoice_id = self.next_id("invoice")
        self._insert_invoice(
            invoice_id,
            sub["subscription_id"],
            now - timedelta(days=30),
            now,
            amount,
            "open",
            now,
        )
        failure_prob = 0.65 if sub["status"] == "past_due" else FAILURE_PROB.get(segment, 0.08)
        attempt_ts = now + timedelta(seconds=1)
        if self.rng.random() >= failure_prob:
            payment_id = self.next_id("payment")
            self._insert_payment(payment_id, invoice_id, amount, "pending", 1, now)
            self.store.execute(
                "UPDATE payments SET status = 'succeeded', event_ts = %s WHERE payment_id = %s",
                (attempt_ts, payment_id),
            )
            self.store.execute("UPDATE invoices SET status = 'paid' WHERE invoice_id = %s", (invoice_id,))
            if sub["status"] == "past_due":
                self.store.execute(
                    "UPDATE subscriptions SET status = 'active', updated_at = %s WHERE subscription_id = %s",
                    (attempt_ts, sub["subscription_id"]),
                )
            log.info("invoice_payment %s succeeded invoice=%s amount=%s", sub["subscription_id"], invoice_id, amount)
            return True

        # Failed payment. Count failures for this subscription to decide churn.
        prev_failures = int(
            self.store.scalar(
                "SELECT count(*) AS c FROM payments p JOIN invoices i ON i.invoice_id = p.invoice_id "
                "WHERE i.subscription_id = %s AND p.status = 'failed'",
                (sub["subscription_id"],),
            )
            or 0
        )
        attempt_number = prev_failures + 1
        payment_id = self.next_id("payment")
        self._insert_payment(payment_id, invoice_id, amount, "failed", attempt_number, attempt_ts)
        if sub["status"] == "active":
            self.store.execute(
                "UPDATE subscriptions SET status = 'past_due', updated_at = %s WHERE subscription_id = %s",
                (attempt_ts, sub["subscription_id"]),
            )
            outcome = "past_due"
        elif attempt_number >= 2:
            self.store.execute(
                "UPDATE invoices SET status = 'uncollectible' WHERE invoice_id = %s", (invoice_id,)
            )
            self.store.execute(
                "UPDATE subscriptions SET status = 'canceled', updated_at = %s WHERE subscription_id = %s",
                (attempt_ts + timedelta(seconds=1), sub["subscription_id"]),
            )
            outcome = "canceled"
        else:
            outcome = "past_due"
        log.info(
            "invoice_payment %s failed attempt=%s outcome=%s invoice=%s",
            sub["subscription_id"],
            attempt_number,
            outcome,
            invoice_id,
        )
        return True

    def action_upgrade_downgrade(self, now: datetime) -> bool:
        sub = self._choose_subscription(("active", "trial"))
        if not sub:
            return False
        plan_ids = sorted(self._plan_prices, key=lambda p: self._plan_prices[p])
        if sub["plan_id"] not in plan_ids:
            return False
        idx = plan_ids.index(sub["plan_id"])
        move = 1 if self.rng.random() < 0.65 else -1
        new_idx = min(max(idx + move, 0), len(plan_ids) - 1)
        new_plan = plan_ids[new_idx]
        seat_count = int(sub["seat_count"])
        new_seats = seat_count
        if new_plan == sub["plan_id"] or self.rng.random() < 0.6:
            if self.rng.random() < 0.5:
                new_seats = seat_count + max(1, int(seat_count * 0.25))
            else:
                new_seats = max(1, seat_count - max(1, int(seat_count * 0.2)))
        if new_plan == sub["plan_id"] and new_seats == seat_count:
            new_seats = seat_count + 1
        self.store.execute(
            "UPDATE subscriptions SET plan_id = %s, seat_count = %s, updated_at = %s WHERE subscription_id = %s",
            (new_plan, new_seats, now, sub["subscription_id"]),
        )
        log.info(
            "upgrade_downgrade %s %s->%s seats %s->%s",
            sub["subscription_id"],
            sub["plan_id"],
            new_plan,
            seat_count,
            new_seats,
        )
        return True

    def action_cancel(self, now: datetime) -> bool:
        sub = self._choose_subscription(("active", "past_due"))
        if not sub:
            return False
        self.store.execute(
            "UPDATE subscriptions SET status = 'canceled', updated_at = %s WHERE subscription_id = %s",
            (now, sub["subscription_id"]),
        )
        open_inv = self.store.fetchone(
            "SELECT invoice_id FROM invoices WHERE subscription_id = %s AND status = 'open' "
            "ORDER BY issued_at DESC LIMIT 1",
            (sub["subscription_id"],),
        )
        if open_inv:
            self.store.execute(
                "UPDATE invoices SET status = 'void' WHERE invoice_id = %s", (open_inv["invoice_id"],)
            )
        log.info("cancel %s", sub["subscription_id"])
        return True

    def action_settle_open(self, now: datetime) -> bool:
        invoices = self.store.fetchall("SELECT * FROM invoices WHERE status = 'open' ORDER BY invoice_id")
        if not invoices:
            return False
        inv = self._pick(invoices)
        payment = self.store.fetchone(
            "SELECT * FROM payments WHERE invoice_id = %s AND status = 'pending' ORDER BY payment_id LIMIT 1",
            (inv["invoice_id"],),
        )
        if not payment:
            return False
        self.store.execute(
            "UPDATE payments SET status = 'succeeded', event_ts = %s WHERE payment_id = %s",
            (now, payment["payment_id"]),
        )
        self.store.execute(
            "UPDATE invoices SET status = 'paid' WHERE invoice_id = %s", (inv["invoice_id"],)
        )
        self.store.execute(
            "UPDATE subscriptions SET status = 'active', updated_at = %s "
            "WHERE subscription_id = %s AND status = 'past_due'",
            (now, inv["subscription_id"]),
        )
        log.info("settle_open invoice=%s -> paid payment=%s", inv["invoice_id"], payment["payment_id"])
        return True

    def action_plan_price(self, now: datetime) -> bool:
        plan_ids = sorted(self._plan_prices)
        if not plan_ids:
            return False
        plan_id = self._pick(plan_ids)
        old = self._plan_prices[plan_id]
        delta = self._pick([-300, -200, 200, 300, 500])
        new = max(500, old + delta)
        if new == old:
            new = old + 100
        self.store.execute(
            "UPDATE plans SET monthly_price_cents = %s, updated_at = %s WHERE plan_id = %s",
            (new, now, plan_id),
        )
        self._plan_prices[plan_id] = new
        log.info("plan_price %s %s -> %s cents", plan_id, old, new)
        return True

    def action_noop(self, now: datetime) -> bool:
        return False

    # ------------------------------------------------------------ chaos
    def delete_oldest_customer(self) -> str | None:
        row = self.store.fetchone(
            "SELECT customer_id FROM customers ORDER BY created_at ASC, customer_id ASC LIMIT 1"
        )
        if not row:
            return None
        cid = row["customer_id"]
        self.store.execute("DELETE FROM customers WHERE customer_id = %s", (cid,))
        log.info("gdpr_delete %s", cid)
        return cid

    def _maybe_inject_after_action(self) -> None:
        rng = self.rng
        try:
            if self.cfg.duplicates_rate > 0 and rng.random() < self.cfg.duplicates_rate:
                self._chaos_client().inject_duplicate(rng)
            if self.cfg.late_rate > 0 and rng.random() < self.cfg.late_rate:
                self._chaos_client().inject_late(rng)
            if self.cfg.bad_rate > 0 and rng.random() < self.cfg.bad_rate:
                self._bad_counter += 1
                self._chaos_client().inject_bad(rng, self._bad_counter)
        except Exception as exc:  # noqa: BLE001 - never kill the generator because of injection
            log.warning("chaos injection failed: %s", exc)

    # -------------------------------------------------------------- loop
    def perform_action(self) -> str:
        now = utcnow()
        names = [
            "new_customer",
            "update_customer",
            "convert_trial",
            "invoice_payment",
            "upgrade_downgrade",
            "cancel",
            "settle_open",
            "plan_price",
            "noop",
        ]
        weights = [14, 7, 12, 36, 13, 4, 7, 2, 5]
        name = self._pick(names, weights)
        self.counter += 1
        try:
            action = getattr(self, f"action_{name}")
            ok = action(now)
            if ok:
                self._maybe_inject_after_action()
            if self.cfg.gdpr_deletes and self.counter >= 10 and self.counter % 20 == 0:
                self.delete_oldest_customer()
            return name
        except (psycopg.OperationalError, psycopg.InterfaceError) as exc:
            log.warning("DB connection lost, reconnecting: %s", exc)
            self.store.reconnect()
            self._init_sequences()
            self._refresh_plans()
            return "reconnect"
        except Exception as exc:  # noqa: BLE001
            log.exception("action %s failed: %s", name, exc)
            return "error"

    def run_forever(self, stop_event: Any) -> None:
        self.bootstrap()
        actions_per_tick = 3 if self.cfg.mode == "burst" else 1
        interval = min(self.cfg.interval, 0.2) if self.cfg.mode == "burst" else self.cfg.interval
        while not stop_event.is_set():
            for _ in range(actions_per_tick):
                self.perform_action()
            stop_event.wait(interval)
        log.info("generator stopped after %s actions", self.counter)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Atlas Billing CDC SaaS generator")
    parser.add_argument("--actions", type=int, default=None, help="run N actions then exit")
    parser.add_argument("--interval", type=float, default=None)
    parser.add_argument("--mode", choices=["steady", "burst"], default=None)
    parser.add_argument("--bootstrap-only", action="store_true")
    parser.add_argument("--gdpr-delete", type=int, default=0, help="delete N oldest customers")
    parser.add_argument("--inject-duplicates", type=int, default=0)
    parser.add_argument("--inject-late", type=int, default=0)
    parser.add_argument("--inject-bad", type=int, default=0)
    parser.add_argument("--seed", type=int, default=None)
    args = parser.parse_args(argv)

    env_conninfo = (
        f"host={os.getenv('PG_HOST', 'postgres')} port={os.getenv('PG_PORT', '5432')} "
        f"dbname={os.getenv('PG_DATABASE', 'atlas')} user={os.getenv('PG_USER', 'atlas')} "
        f"password={os.getenv('PG_PASSWORD', 'atlas_local_pw')} "
        f"sslmode={os.getenv('PG_SSLMODE', 'disable')}"
    )
    cfg = GeneratorConfig.from_env()
    if args.interval is not None:
        cfg.interval = args.interval
    if args.mode is not None:
        cfg.mode = args.mode
    if args.seed is not None:
        cfg.seed = args.seed

    if args.inject_duplicates or args.inject_late or args.inject_bad:
        from injector.chaos_injector import KafkaChaosClient

        client = KafkaChaosClient(cfg.kafka_bootstrap, cfg.topic_prefix)
        rng = random.Random(cfg.seed)
        for i in range(args.inject_duplicates):
            log.info("inject duplicate %s/%s -> %s", i + 1, args.inject_duplicates, client.inject_duplicate(rng))
        for i in range(args.inject_late):
            log.info("inject late %s/%s -> %s", i + 1, args.inject_late, client.inject_late(rng))
        for i in range(args.inject_bad):
            log.info("inject bad %s/%s -> %s", i + 1, args.inject_bad, client.inject_bad(rng, i + 1))
        client.close()
        if not args.gdpr_delete and args.actions is None and not args.bootstrap_only:
            return 0

    store = Store(env_conninfo)
    gen = Generator(store, cfg)
    gen.ensure_plans()
    gen._refresh_plans()
    gen._init_sequences()

    if args.bootstrap_only:
        gen.bootstrap()
        return 0

    if args.gdpr_delete:
        for _ in range(args.gdpr_delete):
            cid = gen.delete_oldest_customer()
            if cid is None:
                log.warning("no customer left to delete")
                break
        if args.actions is None:
            return 0

    if args.actions is not None:
        if int(store.scalar("SELECT count(*) AS c FROM customers") or 0) == 0:
            gen.bootstrap()
        for _ in range(args.actions):
            gen.perform_action()
        return 0

    import threading

    stop_event = threading.Event()

    def _stop(signum, frame):  # noqa: ANN001
        log.info("received signal %s, stopping", signum)
        stop_event.set()

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    gen.run_forever(stop_event)
    return 0


if __name__ == "__main__":
    sys.exit(main())
