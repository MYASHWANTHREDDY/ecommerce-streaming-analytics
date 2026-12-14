"""Deterministic regression test for stream_cdc_silver.py's quarantine write
idempotency.

Guards against a real correctness-audit finding: the quarantine write used to be a
plain `.mode("append")` Delta write, issued *before* the Silver MERGE further down
in the same `_merge_batch` call. Spark's `foreachBatch` gives no atomicity across
the multiple sink writes inside one call -- if the quarantine write succeeds but the
MERGE fails afterward (executor loss, any exception), the whole microbatch is
retried from the checkpoint with the *same* batch_id and the *same* input rows, and
a blind append would write the same quarantine records a second time. This is
documented, not hypothetical, Structured Streaming behavior: foreachBatch's own docs
say the same output batch may be reused across multiple executions and it's the
caller's responsibility to make sink writes idempotent.

The fix (_write_quarantine_idempotent in streaming/stream_cdc_silver.py) merges into
the quarantine Delta table keyed on (kafka_topic, kafka_partition, kafka_offset) --
the natural, Kafka-guaranteed-unique identity for any CDC-sourced record -- with
whenNotMatchedInsertAll() only, so a replayed write of rows already present is a
no-op.

A real PySpark+Delta MERGE isn't runnable in this unit-test environment (pyspark
isn't a local dependency -- it only runs inside the Spark container, same as every
other *.py file under streaming/). This test extracts the real source text (so a
regression back to a blind append fails here) and reproduces the exact MERGE
semantics (whenNotMatchedInsertAll, no update branch, keyed on the same three
columns) as an equivalent DuckDB INSERT ... WHERE NOT EXISTS, to prove the failure-
and-retry scenario deterministically: write a batch, simulate a retry of the *same*
batch after a mid-batch failure, and confirm the quarantine table doesn't duplicate
rows -- while a genuinely new batch still gets inserted normally. A live version
against the real Spark/Delta pipeline would require actually killing spark-cdc-silver
mid-microbatch, which is a materially larger, more disruptive addition than this
finding warrants on its own.
"""
from pathlib import Path

import duckdb

SILVER_PATH = (
    Path(__file__).parent.parent / "streaming" / "stream_cdc_silver.py"
)


def test_quarantine_write_merges_on_kafka_identity_not_a_blind_append():
    src = SILVER_PATH.read_text()
    assert "_write_quarantine_idempotent" in src, (
        "stream_cdc_silver.py no longer has an idempotent quarantine write helper"
    )
    assert ".whenNotMatchedInsertAll()" in src
    assert "t.kafka_topic = s.kafka_topic AND t.kafka_partition = s.kafka_partition " in src, (
        "the quarantine MERGE's join key changed -- update this test before trusting it"
    )
    assert "AND t.kafka_offset = s.kafka_offset" in src

    # The old buggy call site: a direct append with no merge/dedup at all.
    quarantine_call_site = src[src.index("invalid = checked.filter"):src.index("parsed = checked.filter")]
    assert ".mode(\"append\")" not in quarantine_call_site, (
        "the quarantine write is back to a blind append -- a retry after a failure "
        "between this write and the Silver MERGE below would duplicate quarantine rows"
    )
    assert "_write_quarantine_idempotent" in quarantine_call_site


def _idempotent_quarantine_insert(con, batch_rows):
    """Mirrors _write_quarantine_idempotent's real MERGE semantics exactly:
    whenNotMatchedInsertAll() with no update branch, keyed on
    (kafka_topic, kafka_partition, kafka_offset)."""
    con.execute("CREATE TABLE IF NOT EXISTS quarantine_batch (kafka_topic TEXT, kafka_partition INT, kafka_offset BIGINT, reason TEXT)")
    if batch_rows:
        con.executemany("INSERT INTO quarantine_batch VALUES (?, ?, ?, ?)", batch_rows)
    con.execute(
        "INSERT INTO quarantine "
        "SELECT * FROM quarantine_batch s "
        "WHERE NOT EXISTS ("
        "  SELECT 1 FROM quarantine t "
        "  WHERE t.kafka_topic = s.kafka_topic AND t.kafka_partition = s.kafka_partition "
        "    AND t.kafka_offset = s.kafka_offset"
        ")"
    )
    con.execute("DROP TABLE quarantine_batch")


def test_retried_microbatch_does_not_duplicate_quarantine_rows():
    con = duckdb.connect()
    con.execute(
        "CREATE TABLE quarantine (kafka_topic TEXT, kafka_partition INT, kafka_offset BIGINT, reason TEXT)"
    )

    batch_1 = [
        ("cdc.ops.orders", 0, 100, "invalid_order_status"),
        ("cdc.ops.orders", 1, 50, "invalid_currency"),
    ]

    # First attempt at this microbatch: the quarantine write succeeds...
    _idempotent_quarantine_insert(con, batch_1)
    assert con.execute("SELECT count(*) FROM quarantine").fetchone()[0] == 2

    # ...but imagine the Silver MERGE that runs right after this, in the same
    # _merge_batch call, then fails (executor loss, any exception). Structured
    # Streaming retries the *same* batch_id with the *same* input rows from the
    # checkpoint -- so _merge_batch runs again from the top, including this exact
    # quarantine write, with identical batch_1 data.
    _idempotent_quarantine_insert(con, batch_1)

    # The retry must not have duplicated anything.
    assert con.execute("SELECT count(*) FROM quarantine").fetchone()[0] == 2, (
        "retrying the same microbatch duplicated quarantine rows -- the write is not "
        "actually idempotent"
    )

    # A later, genuinely different batch (new offsets) must still insert normally.
    batch_2 = [("cdc.ops.orders", 2, 75, "missing_order_id")]
    _idempotent_quarantine_insert(con, batch_2)
    assert con.execute("SELECT count(*) FROM quarantine").fetchone()[0] == 3, (
        "a genuinely new quarantine row was incorrectly treated as a duplicate"
    )


def test_old_buggy_blind_append_would_have_duplicated_on_retry():
    """Sanity check on the test harness: confirms the OLD blind-append behavior
    really would have duplicated rows on a retry, so the test above is catching a
    real behavior difference and not a no-op."""
    con = duckdb.connect()
    con.execute(
        "CREATE TABLE quarantine (kafka_topic TEXT, kafka_partition INT, kafka_offset BIGINT, reason TEXT)"
    )
    batch_1 = [("cdc.ops.orders", 0, 100, "invalid_order_status")]

    con.executemany("INSERT INTO quarantine VALUES (?, ?, ?, ?)", batch_1)
    # Retry of the same batch under the OLD (blind append) behavior:
    con.executemany("INSERT INTO quarantine VALUES (?, ?, ?, ?)", batch_1)

    assert con.execute("SELECT count(*) FROM quarantine").fetchone()[0] == 2, (
        "expected the old blind-append approach to duplicate the row on retry"
    )
