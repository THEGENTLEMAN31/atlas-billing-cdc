-- AWS RDS (source OLTP) schema for Atlas Billing CDC.
-- DMS connects as the table owner `atlas` (no extra role needed) and captures
-- changes from the RDS logical replication slot. Mirrors configs/postgres/init.sql
-- business tables/indexes without the local Debezium role/publication.

-- NOTE: DMS classifies PostgreSQL `text` (and unbounded varchar) as LOB; with
-- SupportLobs=false it silently omits those columns from S3 Parquet output.
-- All string columns are therefore bounded varchar(n) so DMS emits them as
-- Parquet STRING columns without LOB processing.

CREATE TABLE IF NOT EXISTS plans (
    plan_id              varchar(64) PRIMARY KEY,
    name                 varchar(128) NOT NULL,
    monthly_price_cents  integer NOT NULL,
    billing_cycle        varchar(16) NOT NULL,
    is_active            boolean NOT NULL,
    updated_at           timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS customers (
    customer_id   varchar(64) PRIMARY KEY,
    email_hash    varchar(128) NOT NULL,
    country       varchar(8) NOT NULL,
    segment       varchar(32) NOT NULL,
    created_at    timestamptz NOT NULL,
    updated_at    timestamptz NOT NULL
);

CREATE TABLE IF NOT EXISTS subscriptions (
    subscription_id  varchar(64) PRIMARY KEY,
    customer_id      varchar(64) NOT NULL,
    plan_id          varchar(64) NOT NULL,
    status           varchar(32) NOT NULL,
    seat_count       integer NOT NULL,
    started_at       timestamptz NOT NULL,
    updated_at       timestamptz NOT NULL
);

CREATE TABLE IF NOT EXISTS invoices (
    invoice_id       varchar(64) PRIMARY KEY,
    subscription_id  varchar(64) NOT NULL,
    period_start     timestamptz NOT NULL,
    period_end       timestamptz NOT NULL,
    amount_cents     integer NOT NULL,
    status           varchar(32) NOT NULL,
    issued_at        timestamptz NOT NULL
);

CREATE TABLE IF NOT EXISTS payments (
    payment_id      varchar(64) PRIMARY KEY,
    invoice_id      varchar(64) NOT NULL,
    amount_cents    integer NOT NULL,
    status          varchar(32) NOT NULL,
    attempt_number  integer NOT NULL,
    event_ts        timestamptz NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_subscriptions_customer_id ON subscriptions (customer_id);
CREATE INDEX IF NOT EXISTS idx_subscriptions_plan_id ON subscriptions (plan_id);
CREATE INDEX IF NOT EXISTS idx_invoices_subscription_id ON invoices (subscription_id);
CREATE INDEX IF NOT EXISTS idx_payments_invoice_id ON payments (invoice_id);
