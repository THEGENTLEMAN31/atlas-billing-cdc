-- Local PostgreSQL 16 bootstrap for Atlas Billing CDC.
-- Runs once when the postgres container initializes an empty data directory.
-- Local development credentials only (do NOT reuse in production).

CREATE USER debezium WITH LOGIN REPLICATION PASSWORD 'debezium_pw';

-- Separate database used by the Iceberg REST catalog (JDBC catalog backend).
CREATE DATABASE iceberg OWNER atlas;

CREATE TABLE plans (
    plan_id              text PRIMARY KEY,
    name                 text NOT NULL,
    monthly_price_cents  integer NOT NULL,
    billing_cycle        text NOT NULL,
    is_active            boolean NOT NULL,
    updated_at           timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE customers (
    customer_id   text PRIMARY KEY,
    email_hash    text NOT NULL,
    country       text NOT NULL,
    segment       text NOT NULL,
    created_at    timestamptz NOT NULL,
    updated_at    timestamptz NOT NULL
);

-- No ON DELETE CASCADE on purpose: GDPR deletes remove the customer row while
-- preserving subscription/invoice history for accounting (MRR) aggregates.
CREATE TABLE subscriptions (
    subscription_id  text PRIMARY KEY,
    customer_id      text NOT NULL,
    plan_id          text NOT NULL,
    status           text NOT NULL,
    seat_count       integer NOT NULL,
    started_at       timestamptz NOT NULL,
    updated_at       timestamptz NOT NULL
);

CREATE TABLE invoices (
    invoice_id       text PRIMARY KEY,
    subscription_id  text NOT NULL,
    period_start     timestamptz NOT NULL,
    period_end       timestamptz NOT NULL,
    amount_cents     integer NOT NULL,
    status           text NOT NULL,
    issued_at        timestamptz NOT NULL
);

CREATE TABLE payments (
    payment_id      text PRIMARY KEY,
    invoice_id      text NOT NULL,
    amount_cents    integer NOT NULL,
    status          text NOT NULL,
    attempt_number  integer NOT NULL,
    event_ts        timestamptz NOT NULL
);

CREATE INDEX idx_subscriptions_customer_id ON subscriptions (customer_id);
CREATE INDEX idx_subscriptions_plan_id ON subscriptions (plan_id);
CREATE INDEX idx_invoices_subscription_id ON invoices (subscription_id);
CREATE INDEX idx_payments_invoice_id ON payments (invoice_id);

-- Debezium needs REPLICATION and SELECT on captured tables.
GRANT CONNECT, CREATE ON DATABASE atlas TO debezium;
GRANT USAGE ON SCHEMA public TO debezium;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO debezium;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO debezium;

-- Pre-created publication owned by the schema owner. Debezium runs as the
-- non-owner role `debezium` (CREATE on database + REPLICATION + SELECT), which
-- cannot create a filtered publication in PostgreSQL 16 (table ownership rule).
CREATE PUBLICATION atlas_publication FOR TABLE plans, customers, subscriptions, invoices, payments;
