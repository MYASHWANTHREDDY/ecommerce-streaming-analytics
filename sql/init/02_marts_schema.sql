-- Gold marts: rebuilt hourly by airflow/dags/batch_quality_marts.py from the full
-- bronze Parquet history via DuckDB. Kept in their own schema (not reusing the
-- "analytics" name, which is already the database name) so they're clearly
-- separate from the streaming speed-layer table (public.live_order_metrics).
CREATE SCHEMA IF NOT EXISTS marts AUTHORIZATION pipeline;

CREATE TABLE IF NOT EXISTS marts.regional_sales (
    event_date        DATE NOT NULL,
    region             TEXT NOT NULL,
    country            TEXT NOT NULL,
    order_count        BIGINT,
    total_units_sold   BIGINT,
    total_revenue      NUMERIC(18, 2),
    total_profit       NUMERIC(18, 2),
    PRIMARY KEY (event_date, region, country)
);

CREATE TABLE IF NOT EXISTS marts.top_items (
    event_date        DATE NOT NULL,
    item_type          TEXT NOT NULL,
    order_count        BIGINT,
    total_units_sold   BIGINT,
    total_revenue      NUMERIC(18, 2),
    total_profit       NUMERIC(18, 2),
    PRIMARY KEY (event_date, item_type)
);

-- Real streaming-derived fulfillment time (seconds, not days) -- see
-- dbt/models/marts/fulfillment_time.sql for why this changed from the dataset's static
-- order_date/ship_date fields to streaming/stream_orders.py's order_placed/
-- order_shipped stream-stream join output.
CREATE TABLE IF NOT EXISTS marts.fulfillment_time (
    event_date                 DATE NOT NULL,
    region                      TEXT NOT NULL,
    sales_channel                TEXT NOT NULL,
    avg_fulfillment_seconds      DOUBLE PRECISION,
    min_fulfillment_seconds      BIGINT,
    max_fulfillment_seconds      BIGINT,
    order_count                  BIGINT,
    PRIMARY KEY (event_date, region, sales_channel)
);

CREATE TABLE IF NOT EXISTS marts.profit_margin (
    event_date         DATE NOT NULL,
    item_type           TEXT NOT NULL,
    sales_channel        TEXT NOT NULL,
    total_revenue        NUMERIC(18, 2),
    total_cost           NUMERIC(18, 2),
    total_profit         NUMERIC(18, 2),
    profit_margin_pct    NUMERIC(6, 3),
    PRIMARY KEY (event_date, item_type, sales_channel)
);

CREATE TABLE IF NOT EXISTS marts.channel_performance (
    event_date       DATE NOT NULL,
    sales_channel      TEXT NOT NULL,
    order_priority     TEXT NOT NULL,
    order_count        BIGINT,
    total_revenue      NUMERIC(18, 2),
    avg_order_value    NUMERIC(18, 2),
    PRIMARY KEY (event_date, sales_channel, order_priority)
);

-- CDC-sourced mart (dbt/models/marts/mart_order_status.sql) -- grain is
-- (event_date, order_status): count of orders that reached that status on that date,
-- computed incrementally from bronze_cdc's immutable event history.
CREATE TABLE IF NOT EXISTS marts.mart_order_status (
    event_date           DATE NOT NULL,
    order_status         TEXT NOT NULL,
    order_count          BIGINT,
    last_processed_lsn   BIGINT,
    PRIMARY KEY (event_date, order_status)
);

-- Observability-only record of each incremental job's last-committed source
-- position (surfaced as cdc_pipeline_progress_lsn in Grafana/Prometheus). Not used
-- to drive any incremental filter -- a single global LSN can't correctly do that
-- across a multi-partition Kafka topic (see mart_order_status_partition_progress
-- below, and docs/decisions.md's "Per-partition offset watermark" entry for why).
CREATE TABLE IF NOT EXISTS marts.pipeline_progress (
    job_name             TEXT NOT NULL,
    last_committed_lsn   BIGINT,
    run_id               TEXT,
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (job_name)
);

-- The real incremental cursor mart_order_status.sql uses to discover new events.
-- Kafka only guarantees ordering *within* a partition; cdc.ops.orders has 3
-- partitions, so a lower-source_lsn event in one partition can become visible in
-- Bronze strictly after a higher-source_lsn event in a different partition. A single
-- global "max LSN seen" watermark would then silently and permanently skip that
-- lower-LSN event on the next incremental run. Tracking progress per
-- (job_name, kafka_partition) instead is lossless, because within one partition
-- Kafka offsets are strictly monotonically increasing and never reused -- not
-- necessarily gapless (transaction control records or log compaction can make a
-- partition's visible offsets non-contiguous in general Kafka usage; this project's
-- Connect worker doesn't use transactional produces and this topic isn't
-- compacted, but the correctness argument here only needs monotonicity, not
-- gaplessness, so it would hold either way) -- see docs/decisions.md.
CREATE TABLE IF NOT EXISTS marts.mart_order_status_partition_progress (
    job_name             TEXT NOT NULL,
    kafka_partition      INTEGER NOT NULL,
    last_processed_offset BIGINT NOT NULL,
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (job_name, kafka_partition)
);

-- Processing lock preventing two concurrent `dbt build` runs targeting
-- mart_order_status from corrupting each other's progress -- see
-- dbt/macros/mart_run_lock.sql and docs/decisions.md's "watermark is a captured
-- boundary" entry for why this exists and what else was tried first. A lock older
-- than 10 minutes is treated as abandoned by a crashed run and reclaimed
-- automatically by the next build; see docs/runbook.md for manually clearing a
-- stuck lock sooner than that.
CREATE TABLE IF NOT EXISTS marts.mart_order_status_run_lock (
    job_name    TEXT NOT NULL,
    run_id      TEXT NOT NULL,
    claimed_at  TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (job_name)
);
