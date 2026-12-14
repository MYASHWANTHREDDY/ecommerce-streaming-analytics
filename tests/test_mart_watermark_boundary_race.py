"""Deterministic regression test for mart_order_status.sql's run-boundary race.

A second correctness-audit finding, distinct from (and discovered after) the
cross-partition watermark bug tests/test_mart_watermark.py covers: even with a
per-partition offset watermark in place, the post-hook that *advances* that
watermark used to re-query bronze_cdc's live max(kafka_offset) independently,
*after* the model's own SELECT had already run. Bronze is an append-only stream
under continuous write from spark-cdc, so if new commits landed in the gap between
those two independent reads, the post-hook would record progress past data the
model never actually included in this run's materialized output -- those events
would then be silently and permanently skipped on every future incremental run,
exactly the failure mode the per-partition fix was meant to close, just
reintroduced a different way.

The fix captures one fixed per-partition offset boundary *once*, in a pre_hook,
before the model body runs, into a local table (main.mart_order_status__run_boundary
-- see dbt/macros/mart_partition_boundary.sql and the model's own header comment).
Both the model's SELECT and the post-hook that advances progress read that same
snapshot instead of each independently re-querying the live source at a different
moment.

This test extracts the real boundary-restriction predicate and post-hook text from
the model file (so a regression back to re-querying the live source in the post-hook
fails here), then reproduces the race on a synthetic DuckDB dataset: it captures a
boundary, *then* inserts new events (simulating concurrent Bronze writes landing
mid-run), and proves those new events are excluded from both this run's output and
this run's progress advancement -- and that the next run picks them up, matching a
full rebuild. A full live end-to-end version of a related race (progress-table
self-healing under real concurrent writes) is covered separately in
tests/test_cdc_chaos.py's chaos suite.
"""
from pathlib import Path

import duckdb

MART_SQL_PATH = (
    Path(__file__).parent.parent / "dbt" / "models" / "marts" / "mart_order_status.sql"
)

# The model restricts its *entire* input to a boundary captured before it runs, not
# just the incremental delta -- present on both incremental and --full-refresh runs.
EXPECTED_BOUNDARY_RESTRICTION = "inner join run_boundary b on b.kafka_partition = e.kafka_partition"
EXPECTED_OFFSET_FILTER = "where e.op != 't' and e.kafka_offset <= b.max_offset"

# The post-hook must advance progress from the *same* captured boundary table, not
# by re-querying the live source a second time.
EXPECTED_POST_HOOK_PROGRESS_ADVANCE = (
    "INSERT INTO analytics_db.marts.mart_order_status_partition_progress "
    "(job_name, kafka_partition, last_processed_offset, updated_at) "
    "SELECT 'mart_order_status', kafka_partition, max_offset, now() "
    "FROM main.mart_order_status__run_boundary"
)

# The old buggy post-hook: a second, independent live re-query of bronze_cdc.
OLD_BUGGY_POST_HOOK_PROGRESS_ADVANCE = (
    "SELECT 'mart_order_status', kafka_partition, max(kafka_offset), now() "
    "FROM {{ source('cdc', 'bronze_cdc') }} GROUP BY kafka_partition"
)


def test_mart_sql_restricts_input_to_a_captured_boundary_not_a_live_requery():
    sql = MART_SQL_PATH.read_text()
    assert EXPECTED_BOUNDARY_RESTRICTION in sql, (
        "mart_order_status.sql's boundary join changed -- update this test's "
        "expected text (and re-verify the race scenario below) before trusting it."
    )
    assert EXPECTED_OFFSET_FILTER in sql
    assert EXPECTED_POST_HOOK_PROGRESS_ADVANCE in sql, (
        "the post-hook no longer advances progress from the captured boundary table"
    )
    assert OLD_BUGGY_POST_HOOK_PROGRESS_ADVANCE not in sql, (
        "the post-hook is independently re-querying bronze_cdc's live max(kafka_offset) "
        "again -- this reintroduces the boundary race: new Bronze commits landing "
        "between the model's own read and this post-hook's read would get recorded as "
        "'processed' even though the model never actually included them."
    )


def _events_schema(con, table_name):
    con.execute(
        f"CREATE TABLE {table_name} (order_id INT, kafka_partition INT, kafka_offset BIGINT)"
    )


def _capture_boundary(con):
    """Mirrors the pre_hook: one fixed snapshot of max(kafka_offset) per partition."""
    con.execute(
        "CREATE OR REPLACE TABLE run_boundary AS "
        "SELECT kafka_partition, max(kafka_offset) AS max_offset FROM bronze_cdc GROUP BY kafka_partition"
    )


def _restricted_events(con):
    """Mirrors raw_events/events: bronze_cdc filtered to the captured boundary."""
    return con.execute(
        "SELECT e.order_id, e.kafka_partition, e.kafka_offset "
        "FROM bronze_cdc e INNER JOIN run_boundary b ON b.kafka_partition = e.kafka_partition "
        "WHERE e.kafka_offset <= b.max_offset ORDER BY e.order_id"
    ).fetchall()


def _advance_progress_from_boundary(con):
    """Mirrors the fixed post-hook: progress comes from the captured boundary table,
    never a fresh read of bronze_cdc."""
    return dict(
        con.execute("SELECT kafka_partition, max_offset FROM run_boundary").fetchall()
    )


def _buggy_advance_progress_by_requerying_source(con):
    """Mirrors the OLD buggy post-hook, for the sanity-check test below."""
    return dict(
        con.execute(
            "SELECT kafka_partition, max(kafka_offset) FROM bronze_cdc GROUP BY kafka_partition"
        ).fetchall()
    )


def test_events_landing_between_boundary_capture_and_post_hook_are_excluded_this_run_and_caught_next_run():
    con = duckdb.connect()
    _events_schema(con, "bronze_cdc")
    con.executemany(
        "INSERT INTO bronze_cdc VALUES (?, ?, ?)",
        [(1, 0, 10), (2, 0, 11), (3, 1, 20)],
    )

    # Pre_hook: capture the boundary -- as of right now, partition 0 tops out at
    # offset 11, partition 1 at offset 20.
    _capture_boundary(con)
    boundary_at_capture = dict(
        con.execute("SELECT kafka_partition, max_offset FROM run_boundary").fetchall()
    )
    assert boundary_at_capture == {0: 11, 1: 20}

    # The race: new events commit to Bronze (a live, continuously-written append-only
    # stream) *after* the boundary was captured but before this run finishes.
    con.executemany(
        "INSERT INTO bronze_cdc VALUES (?, ?, ?)",
        [(4, 0, 12), (5, 1, 21)],
    )

    # The model's own SELECT must still only see the boundary captured at the start
    # of the run -- orders 4 and 5 must not appear, even though bronze_cdc now
    # contains them by the time this executes.
    run1_rows = _restricted_events(con)
    run1_order_ids = {r[0] for r in run1_rows}
    assert run1_order_ids == {1, 2, 3}, (
        "the model's restricted SELECT picked up events that arrived after its "
        "boundary was captured -- the boundary join/filter isn't actually freezing "
        "the input set"
    )

    # The post-hook must advance progress from the SAME captured boundary, not from
    # a fresh read of bronze_cdc (which would now see orders 4 and 5 too).
    progress_after_run1 = _advance_progress_from_boundary(con)
    assert progress_after_run1 == {0: 11, 1: 20}, (
        "progress advanced past data this run never actually processed -- orders 4 "
        "and 5 would be silently and permanently skipped on every future run"
    )

    # Run 2: a fresh boundary capture now includes orders 4 and 5.
    _capture_boundary(con)
    boundary_at_run2 = dict(
        con.execute("SELECT kafka_partition, max_offset FROM run_boundary").fetchall()
    )
    assert boundary_at_run2 == {0: 12, 1: 21}

    new_events_run2 = con.execute(
        "SELECT e.order_id FROM bronze_cdc e "
        "INNER JOIN run_boundary b ON b.kafka_partition = e.kafka_partition "
        "LEFT JOIN (SELECT 0 AS kafka_partition, 11 AS last_processed_offset "
        "           UNION ALL SELECT 1, 20) p ON p.kafka_partition = e.kafka_partition "
        "WHERE e.kafka_offset <= b.max_offset "
        "  AND (p.last_processed_offset IS NULL OR e.kafka_offset > p.last_processed_offset) "
        "ORDER BY e.order_id"
    ).fetchall()
    run2_order_ids = {r[0] for r in new_events_run2}
    assert run2_order_ids == {4, 5}, (
        "the next run did not pick up the previously-excluded events -- they'd be "
        "lost forever, not just delayed by one run"
    )

    # Incremental (run 1 + run 2 cumulative) must match a full rebuild over all of
    # bronze_cdc's final contents.
    full_rebuild_ids = {
        r[0] for r in con.execute("SELECT order_id FROM bronze_cdc").fetchall()
    }
    assert run1_order_ids | run2_order_ids == full_rebuild_ids


def test_old_buggy_post_hook_would_have_advanced_progress_past_unprocessed_events():
    """Sanity check on the test harness: confirms the OLD post-hook behavior (an
    independent live re-query of bronze_cdc) really would have recorded progress
    past events this run never processed, so the test above is catching a real
    behavior difference and not a no-op."""
    con = duckdb.connect()
    _events_schema(con, "bronze_cdc")
    con.executemany("INSERT INTO bronze_cdc VALUES (?, ?, ?)", [(1, 0, 10)])

    _capture_boundary(con)
    run1_order_ids = {r[0] for r in _restricted_events(con)}
    assert run1_order_ids == {1}

    # Race: a new event commits after the boundary capture.
    con.execute("INSERT INTO bronze_cdc VALUES (2, 0, 11)")

    buggy_progress = _buggy_advance_progress_by_requerying_source(con)
    assert buggy_progress == {0: 11}, (
        "expected the old buggy post-hook to have recorded progress at offset 11"
    )
    # But this run's actual output only ever included order 1 (offset 10) -- the old
    # post-hook would have marked offset 11 (order 2) as "processed" even though it
    # was never included anywhere in this run's materialized result.
    assert 2 not in run1_order_ids
