"""Deterministic tests for mart_order_status.sql's UTC epoch-day bucketing.

Guards against a real bug found in a correctness audit: DuckDB's `/` between two
integers is true (floating-point) division, and `CAST(... AS INTEGER)` on a float
*rounds to nearest* rather than truncating. The original expression,
`CAST(source_ts_ms / 86400000 AS INTEGER)`, silently rounded up for every event from
12:00:00.000 UTC onward -- shifting roughly half of every day's events into the next
calendar date. The fix floors before casting.

These tests execute the mart's actual expression text (via EXPECTED_BUCKETING_EXPR),
not a hand-written reimplementation, and assert that exact text is still present in
the dbt model -- so a future edit that reintroduces the rounding bug fails here, not
silently in production data.
"""
from pathlib import Path

import duckdb
import pytest

MART_SQL_PATH = (
    Path(__file__).parent.parent / "dbt" / "models" / "marts" / "mart_order_status.sql"
)

EXPECTED_BUCKETING_EXPR = "cast(floor(e.source_ts_ms / 86400000.0) as integer)"
OLD_BUGGY_EXPR = "cast(source_ts_ms / 86400000 as integer)"


def _ms(iso_ts: str) -> int:
    con = duckdb.connect()
    return con.execute(f"SELECT epoch_ms(CAST('{iso_ts}' AS TIMESTAMP))").fetchone()[0]


def _bucket_date(ts_ms: int, timezone: str = "UTC") -> str:
    con = duckdb.connect()
    con.execute(f"SET TimeZone='{timezone}'")
    expr = EXPECTED_BUCKETING_EXPR.replace("e.source_ts_ms", str(int(ts_ms)))
    row = con.execute(f"SELECT date '1970-01-01' + {expr}").fetchone()
    return row[0].isoformat()


def test_mart_sql_uses_the_floor_based_expression_not_a_rounding_cast():
    sql = MART_SQL_PATH.read_text()
    assert EXPECTED_BUCKETING_EXPR in sql, (
        "mart_order_status.sql's event_date expression changed -- update "
        "EXPECTED_BUCKETING_EXPR here (and re-verify every boundary case in this "
        "file) before trusting the new expression."
    )
    assert OLD_BUGGY_EXPR not in sql, (
        "the old rounding bug is back: CAST(source_ts_ms / 86400000 AS INTEGER) "
        "rounds instead of truncating in DuckDB, silently shifting roughly half of "
        "every day's events into the next calendar date."
    )


@pytest.mark.parametrize(
    "label,ts_iso,expected_date",
    [
        ("midnight UTC", "2026-01-01 00:00:00.000", "2026-01-01"),
        ("just before noon", "2026-01-01 11:59:59.999", "2026-01-01"),
        ("noon exactly", "2026-01-01 12:00:00.000", "2026-01-01"),
        ("just after noon", "2026-01-01 12:00:00.001", "2026-01-01"),
        ("afternoon", "2026-01-01 18:30:00.000", "2026-01-01"),
        ("last ms of day", "2026-01-01 23:59:59.999", "2026-01-01"),
        ("next day midnight", "2026-01-02 00:00:00.000", "2026-01-02"),
    ],
)
def test_boundary_cases_bucket_to_the_correct_utc_calendar_date(label, ts_iso, expected_date):
    ts_ms = _ms(ts_iso)
    actual = _bucket_date(ts_ms)
    assert actual == expected_date, (
        f"{label} ({ts_iso}, ts_ms={ts_ms}): expected {expected_date}, got {actual}"
    )


@pytest.mark.parametrize(
    "timezone",
    ["UTC", "America/Chicago", "Asia/Kolkata", "Pacific/Kiritimati", "Pacific/Niue"],
)
def test_bucketing_is_independent_of_session_timezone(timezone):
    # 2026-06-15T18:30:00 UTC is unambiguously June 15th in UTC -- independently
    # computed, not derived from the code under test -- regardless of what the query
    # session's (host or container) TimeZone happens to be set to.
    ts_ms = _ms("2026-06-15 18:30:00.000")
    assert _bucket_date(ts_ms, timezone=timezone) == "2026-06-15"


def test_old_buggy_expression_actually_reproduces_the_bug():
    """Sanity check on the test harness itself: confirms the OLD expression really
    does misbucket an afternoon timestamp, so the tests above are catching a real
    behavior difference and not a no-op."""
    con = duckdb.connect()
    ts_ms = _ms("2026-01-01 18:30:00.000")
    buggy_expr = OLD_BUGGY_EXPR.replace("source_ts_ms", str(ts_ms))
    buggy_result = con.execute(
        f"SELECT date '1970-01-01' + {buggy_expr}"
    ).fetchone()[0].isoformat()
    assert buggy_result == "2026-01-02", "expected the old expression to misbucket into the next day"
    assert _bucket_date(ts_ms) == "2026-01-01", "the fixed expression must bucket correctly"
