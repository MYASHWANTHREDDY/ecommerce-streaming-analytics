"""Deterministic tests for mart_order_status.sql's business-validity filter.

Guards against a real bug found in a correctness audit: this mart reads bronze_cdc
*directly* (by design, see docs/decisions.md, for full per-event grain) and so never
benefits from Silver's business-payload validation (streaming/stream_cdc_silver.py).
A hand-crafted record with order_status="POISONED_BY_STALE_REPLAY" (from this
project's own stale-replay chaos probe) was found materialized in
marts.mart_order_status as a permanent, un-cleanable bucket before this filter
existed, because bronze_cdc only validates envelope *structure*.

The fix excludes events whose resulting order_status isn't one of the real, closed
set of business values before bucketing. This test extracts that exact filter text
(so a regression away from it fails here) and runs it against a synthetic DuckDB
dataset containing both valid and invalid order_status values.

A live, real-stack version proving incremental and --full-refresh rebuilds agree on
the real data is tests/test_cdc_chaos.py's chaos suite (the end-to-end reconciliation
test already runs the model against live Bronze contents; the full-refresh-after-this-
filter-was-added rebuild was additionally run manually as part of this audit -- see
docs/test-matrix.md).
"""
from pathlib import Path

import duckdb

MART_SQL_PATH = Path(__file__).parent.parent / "dbt" / "models" / "marts" / "mart_order_status.sql"

EXPECTED_FILTER = (
    "where order_status in ('created', 'paid', 'shipped', 'cancelled', 'refunded', 'deleted')"
)


def test_mart_sql_excludes_events_with_invalid_order_status():
    sql = MART_SQL_PATH.read_text()
    assert EXPECTED_FILTER in sql, (
        "mart_order_status.sql's business-validity filter changed -- update "
        "EXPECTED_FILTER here (and re-verify the scenario below) before trusting it."
    )


def test_invalid_order_status_events_are_excluded_from_bucketing():
    con = duckdb.connect()
    con.execute("CREATE TABLE raw_events (order_id INT, order_status TEXT)")
    con.executemany(
        "INSERT INTO raw_events VALUES (?, ?)",
        [
            (1, "created"),
            (2, "paid"),
            (3, "POISONED_BY_STALE_REPLAY"),  # the real corruption this guards against
            (4, "deleted"),
            (5, "NOT_A_REAL_STATUS"),
        ],
    )
    # Same predicate as EXPECTED_FILTER above, run against the synthetic table.
    remaining = con.execute(
        f"select order_id from raw_events {EXPECTED_FILTER} order by order_id"
    ).fetchall()
    assert [r[0] for r in remaining] == [1, 2, 4], (
        "the business-validity filter let an invalid order_status through, or "
        "incorrectly excluded a valid one"
    )
