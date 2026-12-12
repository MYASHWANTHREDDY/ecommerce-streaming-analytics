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
from pyspark.sql.functions import col, from_json, lit, row_number
from pyspark.sql.types import BooleanType, LongType, StringType, StructField, StructType
from pyspark.sql.window import Window

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_INTERNAL", "")  # unused, kept for parity with other jobs' env contract
BRONZE_CDC_PATH = os.environ.get("BRONZE_CDC_PATH", "/data/bronze_cdc")
SILVER_ORDERS_CURRENT_PATH = os.environ.get("SILVER_ORDERS_CURRENT_PATH", "/data/silver_orders_current")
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
            ]
        ),
    )
    empty_df.write.format("delta").mode("errorifexists").save(SILVER_ORDERS_CURRENT_PATH)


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

    # Collapse multiple changes to the same order within this microbatch to the one
    # with the highest source_lsn -- same-key MERGE source rows must be unique per the
    # target key, and this is also what "deterministic latest state" means for a batch
    # containing e.g. both an UPDATE and a DELETE for the same order.
    window = Window.partitionBy("order_id").orderBy(col("source_lsn").desc())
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
        )
    )

    target = DeltaTable.forPath(spark, SILVER_ORDERS_CURRENT_PATH)
    (
        target.alias("t")
        .merge(deduped.alias("s"), "t.order_id = s.order_id")
        # Guards against stale replay/out-of-order delivery (including a delete arriving
        # before an update it should have followed) and against a stale event
        # resurrecting an already-deleted order -- source_lsn is Postgres's own
        # monotonic WAL position, so "higher LSN wins" is correct per-key ordering
        # regardless of what order Kafka/Spark happened to deliver batches in.
        .whenMatchedUpdateAll(condition="s.source_lsn > t.source_lsn")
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
