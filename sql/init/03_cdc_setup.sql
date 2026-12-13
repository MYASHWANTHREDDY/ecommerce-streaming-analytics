-- Operational tables + logical replication setup for the CDC upgrade (see
-- docs/implementation-plan.md Phase 1+2). This is a separate path from the existing
-- Avro event-replay pipeline (producer/ -> orders topic -> streaming/stream_orders.py):
-- these tables are mutated directly by workload/ (plain SQL DML), and Debezium's
-- PostgreSQL connector reads the changes off the write-ahead log, not from any
-- application-level publish call.
--
-- wal_level=logical itself can't be set here (it's a postmaster GUC, needs the server
-- to have been started with it -- see docker-compose.yml's postgres `command:` override).
-- This file only creates the schema, the role, and the publication.

CREATE SCHEMA IF NOT EXISTS ops AUTHORIZATION pipeline;

-- Grain: one row per order, current state only -- order_items/payments are deferred
-- (see docs/implementation-plan.md's "start with orders only" decision) until
-- end-to-end correctness is demonstrated on this table alone.
CREATE TABLE IF NOT EXISTS ops.orders (
    order_id      BIGINT PRIMARY KEY,
    customer_id   BIGINT         NOT NULL,
    order_status  TEXT           NOT NULL,
    currency      TEXT           NOT NULL DEFAULT 'USD',
    -- Fixed-point money (NUMERIC), never float -- see spec's shared engineering standards.
    total_amount  NUMERIC(12, 2) NOT NULL,
    created_at    TIMESTAMPTZ    NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ    NOT NULL DEFAULT now()
);

-- Valid order_status transitions, enforced in workload/ (the generator), not here:
--   created -> paid -> shipped
--   created|paid -> cancelled
--   shipped -> refunded
-- A physical DELETE is also a valid lifecycle event (distinct from a cancellation),
-- producing a Kafka tombstone -- see workload/order_workload.py.

-- Dedicated least-privilege replication role. Dev-only hardcoded password, consistent
-- with this repo's existing POSTGRES_PASSWORD=pipeline convention (see .env.example /
-- README "Limitations" -- dev-grade secrets, local-only, never exposed past localhost
-- per the zero-cost policy's port-binding rule). This file only runs once, against a
-- fresh data directory, so no existence check is needed (Postgres has no
-- `CREATE ROLE IF NOT EXISTS`).
CREATE ROLE debezium WITH REPLICATION LOGIN PASSWORD 'debezium';

GRANT CONNECT ON DATABASE analytics TO debezium;
GRANT USAGE ON SCHEMA ops TO debezium;
-- Debezium needs SELECT for its initial snapshot; REPLICATION (granted on the role
-- above) covers the actual streaming-change reads off the WAL.
GRANT SELECT ON ops.orders TO debezium;

-- pgoutput (Postgres's built-in logical decoding output plugin, no extra extension to
-- install) only streams tables listed in a publication the connector is configured to
-- use (connectors/orders-connector.json's publication.name). This file only runs once,
-- against a fresh data directory (docker-entrypoint-initdb.d semantics), so no
-- existence check is needed.
CREATE PUBLICATION orders_pub FOR TABLE ops.orders;
