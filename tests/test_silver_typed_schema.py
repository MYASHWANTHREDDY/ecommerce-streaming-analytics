"""Guards the typed monetary/timestamp columns added to stream_cdc_silver.py in a
correctness audit. silver_orders_current originally stored total_amount/created_at/
updated_at as raw strings (Debezium's decimal.handling.mode=string + Postgres
timestamptz JSON serialization). This adds DECIMAL(12,2)/TIMESTAMP typed columns
alongside the originals (kept for lineage) via a metadata-only ADD COLUMNS
migration -- Delta doesn't support widening STRING to DECIMAL/TIMESTAMP in place,
so an in-place type change would require a destructive full-table rewrite, which is
out of scope without explicit approval.
"""
from pathlib import Path

SILVER_PATH = Path(__file__).parent.parent / "streaming" / "stream_cdc_silver.py"
_SRC = SILVER_PATH.read_text()


def test_typed_columns_match_the_real_postgres_precision():
    # ops.orders.total_amount is numeric(12,2) -- see sql/init/03_cdc_setup.sql --
    # the typed column must match exactly, not a narrower/wider precision that
    # could silently lose or misrepresent real monetary values.
    assert "DecimalType(12, 2)" in _SRC
    assert "DECIMAL(12,2)" in _SRC


def test_typed_schema_migration_is_additive_not_destructive():
    assert "ADD COLUMNS (total_amount_decimal DECIMAL(12,2), created_at_ts TIMESTAMP, updated_at_ts TIMESTAMP)" in _SRC
    # the original string columns must still exist -- this must not be a rename or
    # a drop-and-recreate, which would lose raw lineage and risk a destructive
    # rewrite of existing Delta files.
    assert 'StructField("total_amount", StringType())' in _SRC
    assert 'StructField("created_at", StringType())' in _SRC


def test_typed_columns_are_computed_only_after_validation():
    """Ordering matters: total_amount_decimal/created_at_ts/updated_at_ts must be
    computed from `parsed` *after* `parsed = checked.filter(col("quarantine_reason")
    .isNull())`, not before -- otherwise a row that validation was about to
    quarantine for an unparseable value could reach the typed-column computation
    first. Checked by ordinal position in the source, not just substring presence.
    """
    validation_filter_pos = _SRC.index('parsed = checked.filter(col("quarantine_reason").isNull())')
    typed_column_pos = _SRC.index('withColumn("total_amount_decimal"')
    assert validation_filter_pos < typed_column_pos


def test_typed_columns_flow_into_the_merge_source():
    select_block = _SRC[_SRC.index(".select(\n            \"order_id\"") :]
    assert '"total_amount_decimal"' in select_block.split(")", 1)[0]
    assert '"created_at_ts"' in select_block.split(")", 1)[0]
    assert '"updated_at_ts"' in select_block.split(")", 1)[0]
