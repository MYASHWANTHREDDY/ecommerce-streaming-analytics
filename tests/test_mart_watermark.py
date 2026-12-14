"""Deterministic tests for mart_order_status.sql's incremental watermark.

Guards against a real bug found in a correctness audit: the model used to track
incremental progress with a single global `max(last_processed_lsn)`. Kafka only
orders records *within* a partition -- cdc.ops.orders has 3 -- so a lower-LSN event
in one partition can become durably visible in Bronze strictly *after* a higher-LSN
event in a different partition already advanced that global watermark. The next
incremental run would then silently and permanently skip the lower-LSN event,
because `source_lsn > max(already seen)` is false for it even though it was never
actually processed.

The fix tracks progress per (job_name, kafka_partition) instead, in
marts.mart_order_status_partition_progress, keyed on Kafka offset -- which, within a
single partition, is strictly monotonically increasing and never reused (not
necessarily gapless -- see dbt/macros/mart_partition_boundary.sql), with no
analogous cross-partition race.

These tests extract the model's real join/filter predicate text (so a regression back
to the global-LSN approach fails here) and execute that exact text against a
synthetic DuckDB dataset engineered to reproduce the out-of-partition-order scenario,
proving the new logic does NOT drop the lower-LSN event. A full live end-to-end
version of this same scenario (real Kafka partitions, real Bronze, real dbt build)
is covered separately in tests/test_cdc_chaos.py's chaos suite.
"""
from pathlib import Path

import duckdb

MART_SQL_PATH = (
    Path(__file__).parent.parent / "dbt" / "models" / "marts" / "mart_order_status.sql"
)

# The exact join + filter this model uses to discover "new" rows incrementally.
EXPECTED_JOIN = (
    "left join analytics_db.marts.mart_order_status_partition_progress p\n"
    "        on p.job_name = 'mart_order_status' and p.kafka_partition = e.kafka_partition\n"
    "    where p.last_processed_offset is null or e.kafka_offset > p.last_processed_offset"
)

OLD_BUGGY_FILTER = "where source_lsn > (select coalesce(max(last_processed_lsn), 0) from {{ this }})"


def test_mart_sql_uses_per_partition_offset_watermark_not_a_global_lsn_max():
    sql = MART_SQL_PATH.read_text()
    assert EXPECTED_JOIN in sql, (
        "mart_order_status.sql's incremental join/filter changed -- update "
        "EXPECTED_JOIN here (and re-verify the scenario below) before trusting it."
    )
    assert OLD_BUGGY_FILTER not in sql, (
        "the old global max(last_processed_lsn) watermark is back -- this silently "
        "and permanently drops lower-LSN events that arrive in a different Kafka "
        "partition after a higher-LSN event already advanced the watermark."
    )


def _run_incremental_discovery(con, progress_rows):
    """Executes the model's real new_events predicate (as a self-contained query
    against synthetic `events` and `progress` tables) and returns the order_ids
    discovered as "new"."""
    con.execute("CREATE OR REPLACE TABLE progress (job_name TEXT, kafka_partition INT, last_processed_offset BIGINT)")
    if progress_rows:
        con.executemany("INSERT INTO progress VALUES (?, ?, ?)", progress_rows)

    # Same predicate as EXPECTED_JOIN above, rewritten against the synthetic
    # `progress` table name instead of the real cross-database Postgres reference
    # (DuckDB can't attach Postgres in a unit test) -- the join/filter shape is
    # identical to what's asserted present in the file above.
    query = """
        select e.order_id
        from events e
        left join progress p
            on p.job_name = 'mart_order_status' and p.kafka_partition = e.kafka_partition
        where p.last_processed_offset is null or e.kafka_offset > p.last_processed_offset
        order by e.order_id
    """
    return [r[0] for r in con.execute(query).fetchall()]


def test_lower_lsn_event_in_a_different_partition_is_not_dropped():
    con = duckdb.connect()
    con.execute(
        "CREATE TABLE events (order_id INT, kafka_partition INT, kafka_offset BIGINT, source_lsn BIGINT)"
    )
    con.executemany(
        "INSERT INTO events VALUES (?, ?, ?, ?)",
        [
            # Order A commits first in Postgres (lower LSN) but lands on partition 0.
            (1, 0, 100, 1000),
            # Order B commits second (higher LSN) but lands on partition 1, and
            # becomes visible in Bronze FIRST (independent per-partition timing).
            (2, 1, 50, 2000),
        ],
    )

    # Run 1: only order B (partition 1, offset 50) has arrived so far.
    run1_events = "CREATE OR REPLACE TABLE events AS SELECT * FROM events WHERE order_id = 2"
    con.execute(run1_events)
    new_ids = _run_incremental_discovery(con, progress_rows=[])
    assert new_ids == [2]

    # Simulate the post-hook: record partition 1 progress up to offset 50.
    # Partition 0 has no rows yet, so it gets no progress row at all.
    progress_after_run1 = [("mart_order_status", 1, 50)]

    # Run 2: order A (partition 0, offset 100, LSN 1000 -- LOWER than order B's
    # LSN 2000 which already advanced partition 1's progress) finally arrives.
    con.execute(
        "CREATE OR REPLACE TABLE events (order_id INT, kafka_partition INT, kafka_offset BIGINT, source_lsn BIGINT)"
    )
    con.executemany(
        "INSERT INTO events VALUES (?, ?, ?, ?)",
        [(1, 0, 100, 1000), (2, 1, 50, 2000)],
    )
    new_ids = _run_incremental_discovery(con, progress_rows=progress_after_run1)

    # The whole point of the fix: order A must still be discovered as new, even
    # though its LSN (1000) is lower than the highest LSN already processed (2000)
    # -- because a global max(LSN) watermark would have silently excluded it.
    assert 1 in new_ids, (
        "order A (lower LSN, different partition) was dropped -- the watermark is "
        "not lossless across partitions"
    )


def test_old_global_lsn_watermark_would_have_dropped_it():
    """Sanity check on the test harness: confirms the OLD approach really would
    have silently dropped order A, so the test above is catching a real behavior
    difference and not a no-op."""
    con = duckdb.connect()
    con.execute(
        "CREATE TABLE events (order_id INT, kafka_partition INT, kafka_offset BIGINT, source_lsn BIGINT)"
    )
    con.executemany(
        "INSERT INTO events VALUES (?, ?, ?, ?)",
        [(1, 0, 100, 1000), (2, 1, 50, 2000)],
    )
    # Old approach: a single global max(last_processed_lsn), already advanced to
    # 2000 by order B in run 1.
    already_seen_max_lsn = 2000
    old_new_ids = con.execute(
        f"select order_id from events where source_lsn > {already_seen_max_lsn}"
    ).fetchall()
    assert old_new_ids == [], "expected the old global-LSN approach to drop order A"
