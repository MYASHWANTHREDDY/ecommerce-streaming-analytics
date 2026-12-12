-- Incremental mart over the CDC event history (not silver_orders_current): grain is
-- (event_date, order_status), one row per "N orders reached status X on date Y".
-- Each Debezium change event is immutable once written -- its own event_date and
-- resulting order_status never change after the fact -- so this mart's incremental
-- recompute never needs to migrate a row from an old bucket to a new one the way a
-- "current state as of each day" mart would. See docs/decisions.md for why this grain
-- was chosen specifically to make correct incremental recomputation tractable without
-- the full order-history table this project doesn't have yet (silver_order_events).
--
-- Tombstones (op='t') carry no new information (see streaming/stream_cdc_silver.py's
-- module docstring) and are excluded, same as Silver does.
{{
  config(
    materialized='incremental',
    unique_key=['event_date', 'order_status'],
    incremental_strategy='delete+insert',
    post_hook=[
      "DELETE FROM analytics_db.marts.pipeline_progress WHERE job_name = 'mart_order_status'",
      "INSERT INTO analytics_db.marts.pipeline_progress (job_name, last_committed_lsn, run_id, updated_at) SELECT 'mart_order_status', COALESCE(MAX(last_processed_lsn), 0), '{{ invocation_id }}', now() FROM {{ this }}"
    ]
  )
}}

with events as (
    select
        entity_key,
        op,
        source_lsn,
        -- Deliberately not to_timestamp(...)::date: that cast resolves through
        -- DuckDB's *session* TimeZone setting, so the same source_ts_ms bucketed
        -- into a different calendar date depending on where the query ran (verified:
        -- host duckdb under America/Chicago vs. the dbt container disagreed on the
        -- date for ~40 real rows near a UTC day boundary). Pure epoch-day arithmetic
        -- is timezone-independent and always resolves to the UTC calendar date.
        date '1970-01-01' + cast(source_ts_ms / 86400000 as integer) as event_date,
        case
            when op = 'd' then 'deleted'
            else json_extract_string(after_json, '$.order_status')
        end as order_status
    from {{ source('cdc', 'bronze_cdc') }}
    where op != 't'
),

new_events as (
    select *
    from events
    {% if is_incremental() %}
    where source_lsn > (select coalesce(max(last_processed_lsn), 0) from {{ this }})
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
