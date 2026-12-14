"""Spark Structured Streaming: Bronze CDC Delta commits -> idempotent current-state
MERGE into Silver. Separate streaming query, separate checkpoint from
stream_cdc_bronze.py -- reads Bronze as a Delta streaming source (new commits only,
append-only), never touches Kafka directly.

Soft-delete design (see docs/decisions.md): a Debezium tombstone (op="t" in Bronze)
carries no new source_lsn and is dropped before the merge -- the corresponding op="d"
record (which does have a real source_lsn) is what actually marks the row deleted.
This is intentional, not an oversight: the tombstone is a Kafka-compaction marker, not
new information, see docs/data-contracts.md's REPLICA IDENTITY note for why `before` on
a delete can't be trusted for business fields.
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import coalesce, col, expr, from_json, lit, row_number, try_to_timestamp, when
from pyspark.sql.types import (
    BooleanType,
    DecimalType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
from pyspark.sql.window import Window

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_INTERNAL", "")  # unused, kept for parity with other jobs' env contract
BRONZE_CDC_PATH = os.environ.get("BRONZE_CDC_PATH", "/data/bronze_cdc")
SILVER_ORDERS_CURRENT_PATH = os.environ.get("SILVER_ORDERS_CURRENT_PATH", "/data/silver_orders_current")
SILVER_CDC_QUARANTINE_PATH = os.environ.get("SILVER_CDC_QUARANTINE_PATH", "/data/silver_cdc_quarantine")
CHECKPOINT_ROOT = os.environ.get("CHECKPOINT_ROOT", "/data/checkpoints")

_ORDER_SCHEMA = StructType(
    [
        StructField("order_id", LongType()),
        StructField("customer_id", LongType()),
        StructField("order_status", StringType()),
        StructField("currency", StringType()),
        StructField("total_amount", StringType()),  # decimal.handling.mode=string -- see docs/data-contracts.md
        StructField("created_at", StringType()),
        StructField("updated_at", StringType()),
    ]
)

# The real, closed set of business statuses ops.orders can hold -- see
# sql/init/03_cdc_setup.sql's "Valid order_status transitions" comment. "deleted" is
# deliberately NOT in this set: it is never a real value in Postgres or in an `after`
# payload, it's a label Silver/the mart derive themselves from op='d'.
_ALLOWED_ORDER_STATUSES = {"created", "paid", "shipped", "cancelled", "refunded"}
_ALLOWED_OPS = {"c", "u", "d", "r"}  # 't' (tombstone) is filtered out earlier


def _ensure_silver_table_exists(spark):
    """Creates an empty Silver Delta table with the target schema if it doesn't exist
    yet -- MERGE INTO needs a real table to target, and a brand-new deployment has none."""
    from delta.tables import DeltaTable

    if DeltaTable.isDeltaTable(spark, SILVER_ORDERS_CURRENT_PATH):
        return
    empty_df = spark.createDataFrame(
        [],
        schema=StructType(
            [
                StructField("order_id", LongType()),
                StructField("customer_id", LongType()),
                StructField("order_status", StringType()),
                StructField("currency", StringType()),
                StructField("total_amount", StringType()),
                StructField("created_at", StringType()),
                StructField("updated_at", StringType()),
                StructField("is_deleted", BooleanType()),
                StructField("source_lsn", LongType()),
                StructField("source_op", StringType()),
                StructField("kafka_partition", LongType()),
                StructField("kafka_offset", LongType()),
                StructField("total_amount_decimal", DecimalType(12, 2)),
                StructField("created_at_ts", TimestampType()),
                StructField("updated_at_ts", TimestampType()),
            ]
        ),
    )
    empty_df.write.format("delta").mode("errorifexists").save(SILVER_ORDERS_CURRENT_PATH)


def _ensure_silver_table_has_ordering_columns(spark):
    """Schema migration for an existing Silver table from before kafka_partition/
    kafka_offset were added as a deterministic LSN-tie tiebreaker (see module
    docstring). Delta's ALTER TABLE ADD COLUMNS is a metadata-only operation -- it
    does not rewrite or touch a single existing row/file, so this is safe to run
    against live data. Existing rows simply read back as NULL for the two new
    columns, which the merge condition below treats as "unknown, sorts before a real
    offset" -- correct, since a real future event's offset should win over stale
    pre-migration metadata when LSNs ever tie."""
    from delta.tables import DeltaTable

    table = DeltaTable.forPath(spark, SILVER_ORDERS_CURRENT_PATH)
    existing_columns = {f.name for f in table.toDF().schema.fields}
    if {"kafka_partition", "kafka_offset"} <= existing_columns:
        return
    spark.sql(
        f"ALTER TABLE delta.`{SILVER_ORDERS_CURRENT_PATH}` "
        "ADD COLUMNS (kafka_partition BIGINT, kafka_offset BIGINT)"
    )


def _ensure_silver_table_has_typed_columns(spark):
    """Schema migration adding properly-typed monetary/timestamp columns alongside
    the original string ones. The original total_amount/created_at/updated_at stay
    StringType -- they're kept as-is for raw lineage (decimal.handling.mode=string
    preserves Postgres's exact on-the-wire representation, see
    docs/data-contracts.md) and because Delta does not support widening STRING to
    DECIMAL/TIMESTAMP in place (only same-family numeric widening, e.g. INT->LONG),
    so an in-place type change would require a full destructive table rewrite --
    forbidden without explicit approval. ADD COLUMNS is metadata-only and safe
    against live data, same as the kafka_partition/kafka_offset migration above.
    Existing rows would otherwise read back NULL for the three new columns until
    the next real change touches them (whenMatchedUpdateAll naturally backfills on
    update) -- for a row that happens to reach its terminal state and never
    changes again, that gap would be permanent, not just transient, and this
    table's monetary precision would be silently incomplete for exactly the
    historical rows most likely to be queried. So this migration backfills every
    pre-existing row's typed columns from its own already-stored, already-
    validated string values in the same run that adds the columns -- a single
    Delta UPDATE, not a full table rewrite (Delta's UPDATE only rewrites the data
    files whose rows actually change, not the whole table), so it stays
    compatible with the "no destructive full-table rewrite without explicit
    approval" constraint ADD COLUMNS alone was chosen to satisfy. Every row this
    backfill touches already passed this same try_cast/try_to_timestamp
    validation once, when it was first merged into this table (Silver's MERGE
    only ever receives rows that passed stream_cdc_silver.py's own validation) --
    so this never quarantines or drops anything, it can only ever reproduce the
    same typed value validation would have produced had these columns existed
    from the start. A delete row's total_amount/created_at/updated_at are
    already NULL (deletes carry no `after` payload -- see this module's
    docstring), so backfilling those is a correct no-op, not a gap.
    total_amount_decimal is DECIMAL(12,2), matching ops.orders' real
    numeric(12,2) column exactly -- preserves exact monetary precision, no float
    rounding. created_at_ts/updated_at_ts are Spark TimestampType, which always
    represents a UTC instant internally regardless of session timezone; Debezium
    serializes Postgres's timestamptz columns as 'Z'-suffixed (UTC) ISO-8601
    strings (verified against real data), so try_to_timestamp parses them into the
    correct instant with no ambiguity -- there is deliberately no "local time"
    interpretation anywhere in this pipeline.
    """
    from delta.tables import DeltaTable

    table = DeltaTable.forPath(spark, SILVER_ORDERS_CURRENT_PATH)
    existing_columns = {f.name for f in table.toDF().schema.fields}
    if {"total_amount_decimal", "created_at_ts", "updated_at_ts"} <= existing_columns:
        return
    spark.sql(
        f"ALTER TABLE delta.`{SILVER_ORDERS_CURRENT_PATH}` "
        "ADD COLUMNS (total_amount_decimal DECIMAL(12,2), created_at_ts TIMESTAMP, updated_at_ts TIMESTAMP)"
    )
    spark.sql(
        f"UPDATE delta.`{SILVER_ORDERS_CURRENT_PATH}` SET "
        "total_amount_decimal = try_cast(total_amount AS DECIMAL(12,2)), "
        "created_at_ts = try_to_timestamp(created_at), "
        "updated_at_ts = try_to_timestamp(updated_at) "
        "WHERE total_amount_decimal IS NULL OR created_at_ts IS NULL OR updated_at_ts IS NULL"
    )


def _write_quarantine_idempotent(spark, invalid_df):
    """Idempotent quarantine write, keyed on (kafka_topic, kafka_partition,
    kafka_offset) -- the natural, Kafka-guaranteed-unique identity for any
    CDC-sourced record, already used throughout this pipeline as an ordering/
    identity key.

    A plain `.mode("append")` write here would duplicate quarantine rows on a
    partial-failure retry: Spark's foreachBatch gives no atomicity across the
    multiple sink writes inside one call to _merge_batch -- if this quarantine
    write succeeds but the Silver MERGE further down fails (executor loss, a
    crash, anything), the whole microbatch is retried from the checkpoint with
    the *same* batch_id and the *same* input rows, and a blind append would
    write the same quarantine records a second time. MERGE with
    whenNotMatchedInsertAll() only (deliberately no update branch -- a
    quarantine record for a given offset is an immutable historical fact once
    written, same as Bronze itself) makes a replayed write a no-op for rows
    already present: the retry's MERGE source rows all match an existing target
    row on (kafka_topic, kafka_partition, kafka_offset) and nothing is inserted
    again.
    """
    from delta.tables import DeltaTable

    if not DeltaTable.isDeltaTable(spark, SILVER_CDC_QUARANTINE_PATH):
        invalid_df.limit(0).write.format("delta").mode("errorifexists").save(SILVER_CDC_QUARANTINE_PATH)

    target = DeltaTable.forPath(spark, SILVER_CDC_QUARANTINE_PATH)
    (
        target.alias("t")
        .merge(
            invalid_df.alias("s"),
            "t.kafka_topic = s.kafka_topic AND t.kafka_partition = s.kafka_partition "
            "AND t.kafka_offset = s.kafka_offset",
        )
        .whenNotMatchedInsertAll()
        .execute()
    )


def _merge_batch(batch_df, batch_id, spark):
    from delta.tables import DeltaTable

    if batch_df.isEmpty():
        return

    # Drop tombstones (no new LSN, no new information -- see module docstring) and
    # malformed-envelope rows that never got this far (stream_cdc_bronze.py already
    # routed those to quarantine, not Bronze).
    changes = batch_df.filter(col("op") != "t")
    if changes.isEmpty():
        return

    parsed = (
        changes.withColumn("after_struct", from_json(col("after_json"), _ORDER_SCHEMA))
        .withColumn("order_id", col("entity_key").cast("long"))
        .withColumn("is_deleted", (col("op") == "d"))
        .withColumn("customer_id", col("after_struct.customer_id"))
        .withColumn("order_status", col("after_struct.order_status"))
        .withColumn("currency", col("after_struct.currency"))
        .withColumn("total_amount", col("after_struct.total_amount"))
        .withColumn("created_at", col("after_struct.created_at"))
        .withColumn("updated_at", col("after_struct.updated_at"))
        .withColumn("source_op", col("op"))
    )

    # Business-payload validation -- prevents a malformed/corrupt business record
    # from ever reaching Silver's current-state table. Found via a real malformed
    # record in this project's own test data: a hand-crafted/replayed envelope with
    # order_status="POISONED_BY_STALE_REPLAY" landed in Bronze (which only validates
    # envelope *structure*, not business content -- by design, Bronze preserves raw
    # history) and was discovered reaching mart_order_status (which reads Bronze
    # directly). Silver's own stale-LSN guard correctly rejected the same record as a
    # stale replay, but that's a different check -- it doesn't validate business
    # content at all, so a record with a *fresh*, legitimate-looking LSN and garbage
    # order_status would have sailed straight through into Silver. First rule to
    # match wins; null-safe throughout (a null doesn't satisfy any comparison, so
    # explicit isNull checks come first for every field actually used downstream).
    # `col.isin(...)` and `col.rlike(...)` both evaluate to NULL (not false) when
    # `col` itself is NULL -- Spark SQL's three-valued logic -- so negating them
    # (`~col.isin(...)`) would silently fail to flag a NULL order_status/currency
    # instead of catching it. Every check below is written to explicitly treat NULL
    # as invalid rather than relying on negation of a nullable comparison.
    non_delete = col("op") != "d"
    status_is_invalid = col("order_status").isNull() | ~col("order_status").isin(
        *sorted(_ALLOWED_ORDER_STATUSES)
    )
    currency_is_invalid = col("currency").isNull() | ~col("currency").rlike("^[A-Z]{3}$")
    # try_cast / try_to_timestamp, not plain CAST() / to_timestamp(): Spark runs in
    # ANSI mode by default, where an invalid CAST *throws* instead of returning NULL
    # -- found for real, the hard way, while testing this validation: a hand-crafted
    # bad timestamp didn't get quarantined, it crashed the whole streaming query
    # (CAST_INVALID_INPUT), which is the exact opposite of what "validate, don't
    # crash on bad data" requires. The try_* variants are ANSI-safe: they return NULL
    # on unparseable input instead of raising, same as legacy (non-ANSI) CAST did.
    amount_as_decimal = expr("try_cast(total_amount AS decimal(12,2))")
    amount_is_invalid = amount_as_decimal.isNull() | (amount_as_decimal < 0)
    timestamps_are_invalid = (
        try_to_timestamp(col("created_at")).isNull() | try_to_timestamp(col("updated_at")).isNull()
    )
    # NULL-safe "does the payload's own order_id agree with the Kafka key's
    # order_id": COALESCE to a sentinel that order_id can never legitimately be
    # (order_id is a positive BIGINT), so a NULL payload order_id compares unequal
    # (correctly flagged) instead of NULL <> order_id evaluating to NULL (silently
    # not flagged).
    payload_order_id_mismatches_key = (
        coalesce(col("after_struct.order_id"), lit(-1)) != col("order_id")
    )

    reason = (
        when(col("order_id").isNull(), lit("missing_order_id"))
        .when(col("op").isNull() | ~col("op").isin(*sorted(_ALLOWED_OPS)), lit("unknown_op"))
        .when(col("source_lsn").isNull(), lit("missing_ordering_metadata"))
        .when(non_delete & col("after_struct").isNull(), lit("missing_after_payload"))
        .when(non_delete & payload_order_id_mismatches_key, lit("key_payload_order_id_mismatch"))
        .when(non_delete & status_is_invalid, lit("invalid_order_status"))
        .when(non_delete & currency_is_invalid, lit("invalid_currency"))
        .when(non_delete & amount_is_invalid, lit("invalid_monetary_value"))
        .when(non_delete & timestamps_are_invalid, lit("invalid_timestamp"))
        .otherwise(lit(None))
    )
    checked = parsed.withColumn("quarantine_reason", reason)

    invalid = checked.filter(col("quarantine_reason").isNotNull())
    if not invalid.isEmpty():
        _write_quarantine_idempotent(
            spark,
            invalid.select(
                "kafka_topic",
                "kafka_partition",
                "kafka_offset",
                "entity_key",
                "op",
                "source_lsn",
                "before_json",
                "after_json",
                "quarantine_reason",
                "ingestion_ts",
                "event_date",
            ),
        )

    parsed = checked.filter(col("quarantine_reason").isNull())
    if parsed.isEmpty():
        return

    # Typed columns, computed only now that validation above has already quarantined
    # anything try_cast/try_to_timestamp can't parse -- every row reaching this point
    # is guaranteed parseable (or is a delete, where after_struct and everything
    # derived from it is correctly NULL; see module docstring on why `before` on a
    # delete isn't trusted either). See _ensure_silver_table_has_typed_columns for
    # why these are new columns alongside the original strings, not in-place type
    # changes.
    parsed = (
        parsed.withColumn("total_amount_decimal", expr("try_cast(total_amount AS decimal(12,2))"))
        .withColumn("created_at_ts", try_to_timestamp(col("created_at")))
        .withColumn("updated_at_ts", try_to_timestamp(col("updated_at")))
    )

    # Collapse multiple changes to the same order within this microbatch to the one
    # with the highest (source_lsn, kafka_offset) -- same-key MERGE source rows must
    # be unique per the target key, and this is also what "deterministic latest
    # state" means for a batch containing e.g. both an UPDATE and a DELETE for the
    # same order.
    #
    # Ordering by source_lsn alone is not safe: verified directly against this
    # project's pinned Debezium 3.0.0.Final/pgoutput connector that EVERY row read
    # during an initial snapshot shares one identical source_lsn (the snapshot's
    # point-in-time LSN, not a per-row WAL position) -- a real, reproduced equal-LSN
    # case, not a hypothetical. Live streaming changes to the *same* key were
    # independently verified to always get distinct, correctly-ordered LSNs even
    # within one Postgres transaction, but relying on that as a permanent guarantee
    # is fragile -- it depends on Debezium's logical-decoding plugin choice, which
    # could change. kafka_offset is strictly monotonically increasing and never
    # reused *within a partition* (not necessarily gapless -- transaction control
    # records or compaction could skip values in general Kafka usage, though this
    # project's topic uses neither; the ordering argument below only needs
    # monotonicity), and a given order_id is always hashed to the same
    # partition (Kafka's own deterministic key partitioning) -- so for any one key,
    # higher kafka_offset reliably means "produced later" regardless of LSN
    # semantics. (Greater-than-or-equal on source_lsn alone was deliberately not
    # used as the "fix" here -- it doesn't establish a real order among ties, it just
    # silently lets the last-seen-in-this-microbatch row win arbitrarily.)
    window = Window.partitionBy("order_id").orderBy(
        col("source_lsn").desc(), col("kafka_offset").desc()
    )
    deduped = (
        parsed.withColumn("rn", row_number().over(window))
        .filter(col("rn") == 1)
        .drop("rn")
        .select(
            "order_id",
            "customer_id",
            "order_status",
            "currency",
            "total_amount",
            "created_at",
            "updated_at",
            "is_deleted",
            "source_lsn",
            "source_op",
            "kafka_partition",
            "kafka_offset",
            "total_amount_decimal",
            "created_at_ts",
            "updated_at_ts",
        )
    )

    target = DeltaTable.forPath(spark, SILVER_ORDERS_CURRENT_PATH)
    (
        target.alias("t")
        .merge(deduped.alias("s"), "t.order_id = s.order_id")
        # Guards against stale replay/out-of-order delivery (including a delete
        # arriving before an update it should have followed) and against a stale
        # event resurrecting an already-deleted order. source_lsn is Postgres's own
        # monotonic WAL position, so "higher LSN wins" is correct per-key ordering
        # regardless of what order Kafka/Spark happened to deliver batches in -- the
        # kafka_offset comparison only breaks a tie when source_lsn is exactly equal
        # (see the dedup window's comment above for when that's real, not
        # hypothetical). An exact duplicate re-delivery (same lsn, same offset)
        # correctly matches neither branch and is a no-op, preserving idempotency.
        .whenMatchedUpdateAll(
            condition=(
                "s.source_lsn > t.source_lsn OR "
                "(s.source_lsn = t.source_lsn AND "
                "COALESCE(s.kafka_offset, 0) > COALESCE(t.kafka_offset, 0))"
            )
        )
        .whenNotMatchedInsertAll()
        .execute()
    )


def main():
    spark = (
        SparkSession.builder.appName("stream_cdc_silver")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    _ensure_silver_table_exists(spark)
    _ensure_silver_table_has_ordering_columns(spark)
    _ensure_silver_table_has_typed_columns(spark)

    bronze_stream = spark.readStream.format("delta").load(BRONZE_CDC_PATH)

    query = (
        bronze_stream.writeStream.foreachBatch(lambda df, batch_id: _merge_batch(df, batch_id, spark))
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/silver_orders_current")
        .trigger(processingTime="10 seconds")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
