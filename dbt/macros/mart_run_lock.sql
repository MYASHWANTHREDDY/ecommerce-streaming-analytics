{#
Claim-based concurrency guard for incremental marts that track their own
per-partition progress (see mart_order_status.sql). Three mechanisms were tried and
ruled out empirically before landing on this one:

  1. A session-scoped Postgres advisory lock (pg_try_advisory_lock/pg_advisory_unlock):
     dbt-duckdb's attached-Postgres connection does not hold one Postgres backend
     session across separate statements within a single dbt invocation -- a lock
     taken in a pre_hook was already gone by the time the post_hook ran, in a
     different underlying Postgres session.
  2. dbt's run_query() + exceptions.raise_compiler_error() to implement "fail if the
     claim didn't succeed": run_query() (via the statement() macro, which checks the
     Jinja `execute` flag) returns None instead of actually running when called from
     a model's own pre_hook list in this dbt-duckdb version -- raises
     "'None' has no attribute 'table'" every time, via `dbt compile` or `dbt build`.
  3. postgres_query() (raw SQL passthrough to the real Postgres backend, which
     correctly handles ON CONFLICT/EXCLUDED where DuckDB's native ATTACH write path
     does not) for the INSERT itself: DuckDB wraps whatever text it's given in its
     own "SELECT ... FROM (<text>) AS sub LIMIT 1" to probe the result schema before
     running it for real, and Postgres rejects a data-modifying statement (even one
     wrapped in its own CTE with RETURNING) that isn't at the literal top level of
     the statement it receives -- so no data-modifying SQL can go through
     postgres_query() at all, independent of how it's nested.

What's left, and what this actually uses: plain INSERT/UPDATE/SELECT through
DuckDB's native Postgres ATTACH (the same mechanism every other hook in this project
already relies on), with no ON CONFLICT and no EXCLUDED. A claim is three statements:
  (a) insert a fresh row only if the job has never run before (first-insert-wins;
      if two runs somehow race here, the table's job_name PRIMARY KEY makes the
      loser's INSERT fail loudly and abort its run -- also a correct outcome, not a
      bug: whoever loses a hook statement to a real SQL error is exactly as blocked
      from proceeding concurrently as whoever loses the claim check below);
  (b) claim the existing row only if it's free/stale, via a plain UPDATE ... WHERE;
      Postgres's own row-level locking during UPDATE execution means only one
      concurrent run's UPDATE actually applies even if two fire near-simultaneously,
      because the second one re-evaluates its WHERE clause against the first one's
      already-committed result once the row's lock is released;
  (c) check whether the row now belongs to *this* run's invocation_id -- if not,
      another run won the claim, and DuckDB's error() scalar function (evaluated
      only when a row reaches it) raises. A real SQL error from a pre_hook statement
      is exactly how dbt already knows to abort a model run.
#}
{#
Each returns ONE SQL statement, meant to be used as three separate pre_hook list
entries (not joined into one string): dbt runs each pre_hook/post_hook list entry
as its own single statement against the adapter, so a semicolon-joined multi-
statement string here would not reliably behave as three real, separate statements.
#}
{% macro claim_mart_run_lock_insert_if_missing(job_name) %}
  insert into analytics_db.marts.mart_order_status_run_lock (job_name, run_id, claimed_at)
  select '{{ job_name }}', '{{ invocation_id }}', now()
  where not exists (
    select 1 from analytics_db.marts.mart_order_status_run_lock where job_name = '{{ job_name }}'
  )
{% endmacro %}

{% macro claim_mart_run_lock_update_if_stale(job_name, stale_after_minutes=10) %}
  update analytics_db.marts.mart_order_status_run_lock
  set run_id = '{{ invocation_id }}', claimed_at = now()
  where job_name = '{{ job_name }}'
    and claimed_at < now() - interval '{{ stale_after_minutes }} minutes'
{% endmacro %}

{% macro claim_mart_run_lock_check(job_name, stale_after_minutes=10) %}
  select error(
    'job ''{{ job_name }}'': another dbt run already holds the processing lock (claimed within the last {{ stale_after_minutes }} minutes) -- refusing to run concurrently, since two overlapping runs could each capture a different processing boundary and race to advance the same progress rows. A crashed run''s stale lock is reclaimed automatically after {{ stale_after_minutes }} minutes.'
  )
  from analytics_db.marts.mart_order_status_run_lock
  where job_name = '{{ job_name }}' and run_id != '{{ invocation_id }}'
{% endmacro %}

{% macro release_mart_run_lock(job_name) %}
  delete from analytics_db.marts.mart_order_status_run_lock
  where job_name = '{{ job_name }}' and run_id = '{{ invocation_id }}'
{% endmacro %}
