{#
Guards against the source topic (or Bronze's own Delta table) having been reset or
recreated underneath already-recorded progress -- e.g. after the destructive
Bronze-checkpoint-plus-Delta-table reset docs/runbook.md documents for a genuine
Kafka offset discontinuity. If a partition's current max offset is now *lower* than
what was already recorded as processed, offsets are not behaving as the strictly
monotonically increasing, never-reused sequence this model's watermark logic
assumes, and trusting the existing progress would either silently skip real data
(if treated as "nothing new") or double-count it (if progress were blindly reset).
Raising here is deliberate: there is no safe automatic choice between those two
outcomes, so this forces a human to decide via the documented recovery procedure
instead of guessing silently.

Uses DuckDB's error() scalar function rather than run_query()/
exceptions.raise_compiler_error(): confirmed empirically that run_query() returns
None instead of executing when called from a model's own pre_hook list in this
dbt-duckdb version (see dbt/macros/mart_run_lock.sql's note). error() has no such
problem -- it's evaluated as an ordinary expression per matching row, so it only
fires when the WHERE clause actually matches something, with no Jinja-side
branching involved.
#}
{% macro check_mart_partitions_not_reset_backward(job_name, boundary_relation, progress_relation) %}
  select error(
    'job ''' || '{{ job_name }}' || ''': Bronze now has less data than was already recorded as processed for partition ' ||
    cast(p.kafka_partition as varchar) ||
    ' -- the source topic or Bronze''s own Delta table appears to have been reset or recreated underneath this model''s tracked progress. ' ||
    'See docs/runbook.md''s source/topic recreation section: clear marts.mart_order_status_partition_progress and marts.pipeline_progress for this job deliberately (as part of the same reset that cleared Bronze), then rerun with --full-refresh.'
  )
  from {{ progress_relation }} p
  left join {{ boundary_relation }} b on b.kafka_partition = p.kafka_partition
  where p.job_name = '{{ job_name }}'
    and (b.max_offset is null or b.max_offset < p.last_processed_offset)
{% endmacro %}
