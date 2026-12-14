-- Incremental mart over the CDC event history (not silver_orders_current): grain is
-- (event_date, order_status), one row per "N *change events* resulted in status X
-- on date Y". This is a count of raw events, not distinct orders and not genuine
-- status transitions:
--   * a no-op UPDATE (same order_status re-written) still produces a real Postgres
--     WAL record and a real Debezium change event, and is counted here -- there is
--     no "did the value actually change" dedup, because that would require
--     comparing against the order's *previous* state, which a pure per-event grain
--     deliberately avoids (see docs/decisions.md on why this grain, not a
--     current-state-per-day grain, is what's tractable to recompute incrementally).
--   * the initial Debezium snapshot (op='r') contributes exactly one event per
--     pre-existing row, at the snapshot's timestamp -- not a duplicate of that
--     order's later live changes, since the snapshot only ever runs once per row.
--   * a delete followed by a reinsertion of the same order_id produces two
--     separate, independently-bucketed events ('created'-equivalent and
--     'deleted') -- correct under event-counting semantics, since both are real,
--     distinct events.
--   * an exact duplicate Kafka message at an *already-processed* offset is
--     correctly excluded by the per-partition offset watermark below (it isn't
--     a new offset, so it never becomes a "new event"). A genuine duplicate
--     *redelivery* at a brand-new offset (a true at-least-once producer retry, not
--     a consumer replay) is NOT de-duplicated -- there is no event-level idempotency
--     key here to dedupe on, and adding one is out of scope for this audit. Recorded
--     as a known limitation in docs/decisions.md, not silently assumed away.
--   * incremental recompute must produce the same result as a full --full-refresh
--     rebuild for the same Bronze contents -- see tests/test_mart_watermark.py and
--     the live comparison in docs/test-matrix.md.
-- Each Debezium change event is immutable once written -- its own event_date and
-- resulting order_status never change after the fact -- so this mart's incremental
-- recompute never needs to migrate a row from an old bucket to a new one the way a
-- "current state as of each day" mart would.
--
-- Tombstones (op='t') carry no new information (see streaming/stream_cdc_silver.py's
-- module docstring) and are excluded, same as Silver does. Events whose resulting
-- order_status is not a real, valid business value are also excluded (see the
-- `events` CTE below) -- this mart reads bronze_cdc directly, which only validates
-- envelope *structure*, not business content, so it does not benefit from Silver's
-- business-payload validation (streaming/stream_cdc_silver.py) at all. A real
-- malformed record (order_status="POISONED_BY_STALE_REPLAY", from this project's own
-- stale-replay test probe) was found materialized in this mart as a permanent,
-- un-cleanable bucket before this filter existed -- it only validated envelope
-- structure, not business content.
{{
  config(
    materialized='incremental',
    unique_key=['event_date', 'order_status'],
    incremental_strategy='delete+insert',
    pre_hook=[
      "{{ claim_mart_run_lock_insert_if_missing('mart_order_status') }}",
      "{{ claim_mart_run_lock_update_if_stale('mart_order_status') }}",
      "{{ claim_mart_run_lock_check('mart_order_status') }}",
      "create or replace table main.mart_order_status__run_boundary as select kafka_partition, max(kafka_offset) as max_offset from {{ source('cdc', 'bronze_cdc') }} group by kafka_partition",
      "{{ check_mart_partitions_not_reset_backward('mart_order_status', 'main.mart_order_status__run_boundary', 'analytics_db.marts.mart_order_status_partition_progress') }}"
    ],
    post_hook=[
      "DELETE FROM analytics_db.marts.pipeline_progress WHERE job_name = 'mart_order_status'",
      "INSERT INTO analytics_db.marts.pipeline_progress (job_name, last_committed_lsn, run_id, updated_at) SELECT 'mart_order_status', COALESCE(MAX(last_processed_lsn), 0), '{{ invocation_id }}', now() FROM {{ this }}",
      "DELETE FROM analytics_db.marts.mart_order_status_partition_progress WHERE job_name = 'mart_order_status'",
      "INSERT INTO analytics_db.marts.mart_order_status_partition_progress (job_name, kafka_partition, last_processed_offset, updated_at) SELECT 'mart_order_status', kafka_partition, max_offset, now() FROM main.mart_order_status__run_boundary",
      "{{ release_mart_run_lock('mart_order_status') }}"
    ]
  )
}}

-- Incremental cursor: per-(job, kafka_partition) max offset in
-- marts.mart_order_status_partition_progress, NOT a single global max(source_lsn).
-- Kafka only orders records *within* a partition; cdc.ops.orders has 3. A lower-LSN
-- event in one partition can become durably visible in Bronze strictly after a
-- higher-LSN event in a different partition (independent per-partition produce/fetch
-- timing -- no cross-partition ordering guarantee anywhere in the stack). A single
-- "max LSN ever seen" watermark would then silently and permanently skip that
-- lower-LSN event on the next incremental run -- real, not hypothetical, under
-- concurrent writes across multiple orders. Per-partition *offset* progress is
-- lossless because within one partition, Kafka offsets are strictly monotonically
-- increasing and never reused -- not necessarily gapless (see
-- dbt/macros/mart_partition_boundary.sql's note on why this model never assumes
-- gaplessness), which is all the comparisons below actually rely on. See
-- docs/decisions.md and tests/test_mart_watermark.py.
--
-- A second, subtler race this model used to have: the post-hook that advances
-- per-partition progress used to re-query bronze_cdc's *current* max(kafka_offset)
-- independently, after the model's own SELECT had already run. Bronze is an
-- append-only stream under continuous write from spark-cdc, so if new commits
-- landed in that gap, the post-hook would record progress *past* data the model
-- never actually included in this run's output -- those events would then be
-- silently and permanently skipped, exactly the same failure mode the
-- per-partition-vs-global fix above was meant to close, just introduced a
-- different way. Fixed by capturing one fixed boundary (max offset per partition)
-- in a pre_hook, *before* the model body runs, into a local table; both the model's
-- own SELECT (via mart_order_status__run_boundary below) and the post-hook that
-- advances progress (see the post_hook list above) read that same captured
-- snapshot instead of each independently re-querying the live source at a
-- different moment. Confirmed empirically that a model's pre_hook, body, and
-- post_hook share one DuckDB session within a single dbt invocation, so this local
-- table set up in pre_hook is visible to both.
with run_boundary as (
    select * from main.mart_order_status__run_boundary
),

raw_events as (
    select
        e.entity_key,
        e.op,
        e.source_lsn,
        e.kafka_partition,
        e.kafka_offset,
        -- Deliberately not to_timestamp(...)::date: that cast resolves through
        -- DuckDB's *session* TimeZone setting, so the same source_ts_ms bucketed
        -- into a different calendar date depending on where the query ran (verified:
        -- host duckdb under America/Chicago vs. the dbt container disagreed on the
        -- date for ~40 real rows near a UTC day boundary). Pure epoch-day arithmetic
        -- is timezone-independent and always resolves to the UTC calendar date.
        --
        -- Must floor, not CAST(... / 86400000 AS INTEGER) directly: DuckDB's `/` on
        -- two integers is true (floating-point) division, and CAST-to-INTEGER on a
        -- float *rounds to nearest*, not truncates. That silently shifted every event
        -- from 12:00:00.000 UTC onward (half of every day) into the next calendar
        -- date -- verified directly: CAST(epoch_ms('2026-01-01 18:30:00') / 86400000
        -- AS INTEGER) resolved to 2026-01-02. FLOOR forces truncation toward the
        -- correct (earlier) day regardless of the fractional part.
        date '1970-01-01' + cast(floor(e.source_ts_ms / 86400000.0) as integer) as event_date,
        case
            when e.op = 'd' then 'deleted'
            else json_extract_string(e.after_json, '$.order_status')
        end as order_status
    from {{ source('cdc', 'bronze_cdc') }} e
    -- Restricts this run's *entire* input to the boundary captured above, not just
    -- the incremental delta below -- on both incremental and --full-refresh runs.
    -- Without this, --full-refresh would rebuild from whatever Bronze happens to
    -- contain at the moment each row of this query is scanned, which is the same
    -- kind of inconsistency the boundary capture exists to prevent, not just an
    -- incremental-only concern.
    inner join run_boundary b on b.kafka_partition = e.kafka_partition
    where e.op != 't' and e.kafka_offset <= b.max_offset
),

-- Excludes events whose resulting order_status is not one of the real, closed set
-- of business values (see streaming/stream_cdc_silver.py's _ALLOWED_ORDER_STATUSES
-- -- 'deleted' is this mart's own derived label for op='d', added here to match).
-- bronze_cdc only validates envelope *structure*; this is the mart's own business-
-- content guard, since it reads bronze_cdc directly and does not benefit from
-- Silver's validation.
events as (
    select *
    from raw_events
    where order_status in ('created', 'paid', 'shipped', 'cancelled', 'refunded', 'deleted')
),

new_events as (
    select e.*
    from events e
    {% if is_incremental() %}
    left join analytics_db.marts.mart_order_status_partition_progress p
        on p.job_name = 'mart_order_status' and p.kafka_partition = e.kafka_partition
    where p.last_processed_offset is null or e.kafka_offset > p.last_processed_offset
    {% endif %}
),

-- Only buckets touched by at least one new event get recomputed -- this is the
-- "affected-key/window recomputation" the spec asks for, not a full-table rebuild.
affected_buckets as (
    select distinct event_date, order_status
    from new_events
),

recomputed as (
    select
        e.event_date,
        e.order_status,
        count(*) as order_count,
        max(e.source_lsn) as last_processed_lsn
    from events e
    inner join affected_buckets ab
        on e.event_date = ab.event_date and e.order_status = ab.order_status
    group by e.event_date, e.order_status
)

select * from recomputed
