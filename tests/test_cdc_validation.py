"""Unit tests for CDC validation, dedup and timestamp logic (no Spark needed)."""

from __future__ import annotations

from datetime import datetime

from streaming.cdc_streaming import (
    parse_timestamp,
    select_latest_records,
    validate_event,
)

VALID_INVOICE = {
    "invoice_id": "inv_000001",
    "subscription_id": "sub_000001",
    "period_start": "2026-01-01T00:00:00Z",
    "period_end": "2026-02-01T00:00:00Z",
    "amount_cents": 2900,
    "status": "open",
    "issued_at": "2026-01-01T00:00:00Z",
}


def test_parse_timestamp_iso_and_epoch() -> None:
    assert parse_timestamp("2026-01-01T00:00:00Z") == datetime(2026, 1, 1, 0, 0, 0)
    assert parse_timestamp("2026-01-01T01:00:00+01:00") == datetime(2026, 1, 1, 0, 0, 0)
    assert parse_timestamp(1767225600000) == datetime(2026, 1, 1, 0, 0, 0)  # millis
    assert parse_timestamp(1767225600000000) == datetime(2026, 1, 1, 0, 0, 0)  # micros
    assert parse_timestamp(1767225600) == datetime(2026, 1, 1, 0, 0, 0)  # seconds
    assert parse_timestamp(None) is None
    assert parse_timestamp("not-a-date") is None


def test_valid_invoice_is_accepted() -> None:
    rec, err = validate_event("invoices", "c", None, VALID_INVOICE, 1767225600000, 42)
    assert err is None and rec is not None
    assert rec["invoice_id"] == "inv_000001"
    assert rec["amount_cents"] == 2900
    assert rec["source_ts_ms"] == 1767225600000
    assert rec["lsn"] == 42


def test_negative_invoice_amount_is_quarantined() -> None:
    bad = {**VALID_INVOICE, "amount_cents": -500}
    rec, err = validate_event("invoices", "c", None, bad, 1767225600000, 43)
    assert rec is None
    assert err == "negative_amount:amount_cents"


def test_invalid_enum_status_is_quarantined() -> None:
    bad = {**VALID_INVOICE, "status": "mystery"}
    rec, err = validate_event("invoices", "c", None, bad, 1767225600000, 44)
    assert rec is None
    assert err == "invalid_enum:status"


def test_missing_primary_key_is_quarantined() -> None:
    bad = {"email_hash": "abc", "country": "FR", "segment": "smb",
           "created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-01T00:00:00Z"}
    rec, err = validate_event("customers", "c", None, bad, 1767225600000, 45)
    assert rec is None
    assert err == "missing_primary_key"


def test_invalid_attempt_number_is_quarantined() -> None:
    bad = {"payment_id": "pay_1", "invoice_id": "inv_1", "amount_cents": 1200,
           "status": "succeeded", "attempt_number": 0, "event_ts": "2026-01-01T00:00:00Z"}
    rec, err = validate_event("payments", "c", None, bad, 1767225600000, 46)
    assert rec is None
    assert err == "invalid_value:attempt_number"


def test_missing_technical_metadata_is_quarantined() -> None:
    rec, err = validate_event("invoices", "c", None, VALID_INVOICE, None, 47)
    assert rec is None and err == "missing_or_invalid_source_ts_ms"
    rec, err = validate_event("invoices", "c", None, VALID_INVOICE, 1767225600000, None)
    assert rec is None and err == "missing_or_invalid_lsn"


def test_delete_uses_before_payload_and_allows_null_after() -> None:
    before = {**VALID_INVOICE, "status": "open"}
    rec, err = validate_event("invoices", "d", before, None, 1767225600000, 48)
    assert err is None and rec is not None
    assert rec["__op__"] == "d"
    assert rec["invoice_id"] == "inv_000001"
    # Deletes only need the PK; other fields may be absent from before.
    rec2, err2 = validate_event("invoices", "d", {"invoice_id": "inv_000002"}, None, 1, 1)
    assert err2 is None and rec2["invoice_id"] == "inv_000002"


def test_snapshot_lsn_zero_is_accepted() -> None:
    rec, err = validate_event("invoices", "r", None, VALID_INVOICE, 1767225600000, 0)
    assert err is None and rec is not None and rec["lsn"] == 0


def test_extra_business_column_is_kept_for_schema_evolution() -> None:
    evolved = {"customer_id": "cus_1", "email_hash": "h", "country": "FR", "segment": "smb",
               "created_at": "2026-01-01T00:00:00Z", "updated_at": "2026-01-01T00:00:00Z",
               "promo_code": "PROMO-0001"}
    rec, err = validate_event("customers", "c", None, evolved, 1767225600000, 49)
    assert err is None and rec is not None
    assert rec["promo_code"] == "PROMO-0001"


def test_unknown_table_and_op_are_rejected() -> None:
    assert validate_event("secrets", "c", None, {}, 1, 1)[1] == "unknown_table:secrets"
    assert validate_event("invoices", "t", None, VALID_INVOICE, 1, 1)[1] == "invalid_op:t"


def test_select_latest_records_is_order_independent_and_lsn_aware() -> None:
    events = [
        {"invoice_id": "inv_1", "amount_cents": 100, "source_ts_ms": 200, "lsn": 5},
        {"invoice_id": "inv_1", "amount_cents": 300, "source_ts_ms": 200, "lsn": 9},
        {"invoice_id": "inv_1", "amount_cents": 200, "source_ts_ms": 100, "lsn": 99},
        {"invoice_id": "inv_2", "amount_cents": 500, "source_ts_ms": 150, "lsn": 1},
    ]
    latest = select_latest_records("invoices", events)
    assert latest["inv_1"]["amount_cents"] == 300
    assert latest["inv_2"]["amount_cents"] == 500
    # Same result regardless of input order.
    rev = select_latest_records("invoices", list(reversed(events)))
    assert rev["inv_1"]["amount_cents"] == 300


def test_late_event_loses_to_newer_state() -> None:
    # A late event (older ts/lsn) must never override the newer current record.
    events = [
        {"invoice_id": "inv_1", "amount_cents": 999, "source_ts_ms": 100, "lsn": 1},
        {"invoice_id": "inv_1", "amount_cents": 100, "source_ts_ms": 200, "lsn": 2},
    ]
    assert select_latest_records("invoices", events)["inv_1"]["amount_cents"] == 100
