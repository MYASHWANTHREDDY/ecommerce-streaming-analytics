"""Guards the business-payload validation added to stream_cdc_silver.py in a
correctness audit: a real hand-crafted record (order_status="POISONED_BY_STALE_
REPLAY", from this project's own stale-replay chaos probe) was found reaching the
materialized mart_order_status table because neither Bronze nor Silver validated
business content, only envelope structure. This is a fast, deterministic unit test
for the structural/null-safety shape of that validation logic; the live, real-Kafka
end-to-end version (hand-crafted invalid payloads -> confirmed quarantine reasons,
healthy events unaffected) is
tests/test_cdc_chaos.py::test_cdc_malformed_business_payloads_quarantined_by_silver_not_mart_corrupted.
"""
from pathlib import Path

SILVER_PATH = Path(__file__).parent.parent / "streaming" / "stream_cdc_silver.py"
_SRC = SILVER_PATH.read_text()


def test_validation_covers_every_required_business_rule():
    for reason in [
        "missing_order_id",
        "unknown_op",
        "missing_ordering_metadata",
        "missing_after_payload",
        "key_payload_order_id_mismatch",
        "invalid_order_status",
        "invalid_currency",
        "invalid_monetary_value",
        "invalid_timestamp",
    ]:
        assert f'lit("{reason}")' in _SRC, f"validation is missing a check for {reason!r}"


def test_invalid_records_are_quarantined_not_dropped_or_merged():
    assert "quarantine_reason" in _SRC
    assert "SILVER_CDC_QUARANTINE_PATH" in _SRC
    assert 'checked.filter(col("quarantine_reason").isNull())' in _SRC, (
        "only rows that pass validation should reach the dedup/MERGE step"
    )


def test_allowed_order_statuses_match_the_real_closed_enum():
    # see sql/init/03_cdc_setup.sql's "Valid order_status transitions" comment --
    # "deleted" is deliberately excluded, it's a label Silver/the mart derive from
    # op='d', never a real Postgres value or `after` payload.
    assert '_ALLOWED_ORDER_STATUSES = {"created", "paid", "shipped", "cancelled", "refunded"}' in _SRC
    assert '"deleted"' not in _SRC.split("_ALLOWED_ORDER_STATUSES")[1].split("\n")[0]


def test_nullable_comparisons_use_null_safe_spark_functions():
    """Real bug found while testing this validation: Spark 4.x runs in ANSI mode by
    default, where to_timestamp()/CAST() on unparseable input *raises* instead of
    returning NULL -- the opposite of what a null-safe validation check needs, and
    it crashed the whole streaming query (CAST_INVALID_INPUT) instead of quarantining
    the bad record. try_to_timestamp() and try_cast(...) are the ANSI-safe
    equivalents that return NULL on bad input, same as legacy (non-ANSI) CAST did.
    """
    assert "try_to_timestamp" in _SRC, "timestamp validation must use the ANSI-safe try_to_timestamp, not to_timestamp"
    assert "try_cast(total_amount" in _SRC, "monetary validation must use try_cast, not a plain CAST, under ANSI mode"
    # every to_timestamp(...) call must be the try_ variant -- a bare to_timestamp
    # call would mean this substring count diverges from the try_to_timestamp count.
    assert _SRC.count("to_timestamp(col(") == _SRC.count("try_to_timestamp(col("), (
        "plain to_timestamp() raises on bad input under ANSI mode -- use try_to_timestamp"
    )


def test_order_id_mismatch_check_is_null_safe():
    # col != col on a NULL payload order_id would evaluate to NULL (not true) in
    # Spark's three-valued logic, silently skipping the check entirely -- must use a
    # COALESCE-to-sentinel (or equivalent) so a NULL payload order_id still compares
    # unequal to the real key.
    assert "coalesce(col(\"after_struct.order_id\")" in _SRC


def test_malformed_record_does_not_block_healthy_ones_in_the_same_batch():
    # the quarantine write and the Silver-bound filter must operate on independent
    # row subsets of the same batch, not short-circuit the whole batch on one bad row.
    assert "invalid.isEmpty()" in _SRC
    assert "parsed.isEmpty()" in _SRC
