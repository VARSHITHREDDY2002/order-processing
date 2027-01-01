#!/bin/bash
set -e

PSQL="psql -v ON_ERROR_STOP=1 --username $POSTGRES_USER"

# ── Create one database per microservice ──────────────────────────────────────
$PSQL --dbname postgres <<-SQL
  CREATE DATABASE order_db;
  CREATE DATABASE inventory_db;
  CREATE DATABASE payment_db;
  CREATE DATABASE saga_db;
SQL

# ── order-service schema ──────────────────────────────────────────────────────
$PSQL --dbname order_db <<-SQL
  CREATE TABLE orders (
    id           UUID         PRIMARY KEY,
    customer_id  VARCHAR(255) NOT NULL,
    items        JSONB        NOT NULL,
    total_amount NUMERIC(10,2) NOT NULL,
    status       VARCHAR(20)  NOT NULL DEFAULT 'PENDING',
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW()
  );

  -- outbox table: each service has its own copy
  -- deliver_after enables DB-native retry scheduling (no setTimeout)
  CREATE TABLE outbox (
    id            UUID         PRIMARY KEY,
    topic         VARCHAR(255) NOT NULL,
    event         JSONB        NOT NULL,
    status        VARCHAR(20)  NOT NULL DEFAULT 'PENDING',
    deliver_after TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    published_at  TIMESTAMPTZ
  );
  CREATE INDEX idx_order_outbox_pending
    ON outbox (deliver_after) WHERE status = 'PENDING';

  -- processed_events: idempotency guard per service
  CREATE TABLE processed_events (
    event_id     UUID        PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
  );
SQL

# ── inventory-service schema ──────────────────────────────────────────────────
$PSQL --dbname inventory_db <<-SQL
  CREATE TABLE inventory (
    product_id VARCHAR(255) PRIMARY KEY,
    stock      INTEGER      NOT NULL DEFAULT 0,
    reserved   INTEGER      NOT NULL DEFAULT 0
  );

  -- seed data
  INSERT INTO inventory (product_id, stock) VALUES
    ('PROD-001', 100),
    ('PROD-002', 50),
    ('PROD-003', 5);

  CREATE TABLE reservations (
    id         UUID        PRIMARY KEY,
    order_id   UUID        NOT NULL,
    items      JSONB       NOT NULL,
    status     VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
  );

  CREATE TABLE outbox (
    id            UUID         PRIMARY KEY,
    topic         VARCHAR(255) NOT NULL,
    event         JSONB        NOT NULL,
    status        VARCHAR(20)  NOT NULL DEFAULT 'PENDING',
    deliver_after TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    published_at  TIMESTAMPTZ
  );
  CREATE INDEX idx_inv_outbox_pending
    ON outbox (deliver_after) WHERE status = 'PENDING';

  CREATE TABLE processed_events (
    event_id     UUID        PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
  );
SQL

# ── payment-service schema ────────────────────────────────────────────────────
$PSQL --dbname payment_db <<-SQL
  CREATE TABLE payments (
    id         UUID          PRIMARY KEY,
    order_id   UUID          NOT NULL,
    amount     NUMERIC(10,2) NOT NULL,
    status     VARCHAR(20)   NOT NULL,
    created_at TIMESTAMPTZ   NOT NULL DEFAULT NOW()
  );

  CREATE TABLE outbox (
    id            UUID         PRIMARY KEY,
    topic         VARCHAR(255) NOT NULL,
    event         JSONB        NOT NULL,
    status        VARCHAR(20)  NOT NULL DEFAULT 'PENDING',
    deliver_after TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    published_at  TIMESTAMPTZ
  );
  CREATE INDEX idx_pay_outbox_pending
    ON outbox (deliver_after) WHERE status = 'PENDING';

  CREATE TABLE processed_events (
    event_id     UUID        PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
  );
SQL

# ── saga-orchestrator schema ──────────────────────────────────────────────────
$PSQL --dbname saga_db <<-SQL
  CREATE TABLE sagas (
    id             UUID          PRIMARY KEY,
    order_id       UUID          NOT NULL,
    state          VARCHAR(30)   NOT NULL DEFAULT 'STARTED',
    items          JSONB         NOT NULL,
    total_amount   NUMERIC(10,2) NOT NULL,
    fail_payment   BOOLEAN       NOT NULL DEFAULT FALSE,
    reservation_id UUID,
    payment_id     UUID,
    retry_count    INTEGER       NOT NULL DEFAULT 0,
    max_retries    INTEGER       NOT NULL DEFAULT 2,
    created_at     TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    updated_at     TIMESTAMPTZ   NOT NULL DEFAULT NOW()
  );

  CREATE TABLE outbox (
    id            UUID         PRIMARY KEY,
    topic         VARCHAR(255) NOT NULL,
    event         JSONB        NOT NULL,
    status        VARCHAR(20)  NOT NULL DEFAULT 'PENDING',
    deliver_after TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    published_at  TIMESTAMPTZ
  );
  CREATE INDEX idx_saga_outbox_pending
    ON outbox (deliver_after) WHERE status = 'PENDING';

  CREATE TABLE processed_events (
    event_id     UUID        PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
  );
SQL

echo "All schemas created."
