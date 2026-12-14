"""Spark Structured Streaming: Debezium CDC events (Kafka, JSON) -> append-only Delta
Bronze. Separate job, separate checkpoint, separate Delta path from the existing
Avro event-replay pipeline (stream_orders.py) -- this is the new CDC path described in
docs/implementation-plan.md Phase 1+2, not a replacement for the old one.
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    current_timestamp,
    from_json,
    lit,
    to_date,
    when,
)
from pyspark.sql.types import LongType, StringType, StructField, StructType

KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP_INTERNAL"]
TOPIC_CDC_ORDERS = os.environ.get("KAFKA_TOPIC_CDC_ORDERS", "cdc.ops.orders")
BRONZE_CDC_PATH = os.environ.get("BRONZE_CDC_PATH", "/data/bronze_cdc")
BRONZE_CDC_QUARANTINE_PATH = os.environ.get("BRONZE_CDC_QUARANTINE_PATH", "/data/bronze_cdc_quarantine")
CHECKPOINT_ROOT = os.environ.get("CHECKPOINT_ROOT", "/data/checkpoints")

# Bronze envelope schema version -- bumped if this job's own output columns change
# shape, independent of Debezium's own "source.version".
BRONZE_SCHEMA_VERSION = "v1"

# Matches the Debezium envelope observed empirically against a real
# debezium/connect:3.0.0.Final + postgres:16 connector run (see docs/data-contracts.md)
# -- not copied from documentation alone. before/after kept as raw JSON strings here
# (not a typed struct): Bronze preserves exactly what arrived, typed business columns
# are parsed fresh downstream in Silver, matching the spec's "keep event history
# separate from current state" split.
_ENVELOPE_SCHEMA = StructType(
    [
        StructField("before", StringType()),
        StructField("after", StringType()),
        StructField(
            "source",
            StructType(
                [
                    StructField("version", StringType()),
                    StructField("connector", StringType()),
                    StructField("name", StringType()),
                    StructField("db", StringType()),
                    StructField("schema", StringType()),
                    StructField("table", StringType()),
                    StructField("snapshot", StringType()),
                    StructField("txId", LongType()),
                    StructField("lsn", LongType()),
                    StructField("ts_ms", LongType()),
                ]
            ),
        ),
        StructField("op", StringType()),
        StructField("ts_ms", LongType()),
    ]
)

# Debezium's default key shape for a single-column PK: {"order_id": <value>}.
_KEY_SCHEMA = StructType([StructField("order_id", LongType())])


def main():
    spark = (
        SparkSession.builder.appName("stream_cdc_bronze")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # Same reasoning as stream_orders.py's identical setting: laptop core counts,
        # not cluster-scale, so Spark's 200-partition default would be pure overhead.
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC_CDC_ORDERS)
        .option("startingOffsets", "earliest")
        # Fail fast, not Spark's "false" override some other pipelines in this repo
        # use: CDC correctness depends on never silently losing a change event. With
        # "false", a checkpoint pointing at offsets Kafka no longer has (e.g. the
        # topic was deleted and recreated without clearing this job's checkpoint --
        # see docs/runbook.md's "Never reset Kafka offsets..." section) only logs a
        # WARN and silently skips the gap -- a real change event gone, permanently,
        # with no error anywhere. "true" (Spark's own default; set explicitly here
        # for clarity) turns that into a loud query failure instead.
        .option("failOnDataLoss", "true")
        .load()
    )

    # json_value_str/json_key_str cast as text (not Avro's binary wire format, which the
    # old pipeline needs base64 for) -- Debezium's JSON converter writes plain UTF-8.
    df = raw_df.select(
        col("key").cast("string").alias("json_key_str"),
        col("value").cast("string").alias("json_value_str"),
        col("partition").alias("kafka_partition"),
        col("offset").alias("kafka_offset"),
        col("timestamp").alias("kafka_timestamp"),
    ).withColumn("key_parsed", from_json(col("json_key_str"), _KEY_SCHEMA))

    # A tombstone is Debezium's explicit "this key is now gone" marker: value is a
    # real Kafka NULL (not the string "null"), key is present. tombstones.on.delete=true
    # in connectors/orders-connector.json is what makes this message exist at all --
    # confirmed empirically, not assumed, by consuming the real topic after a DELETE.
    is_tombstone = col("json_value_str").isNull() & col("key_parsed.order_id").isNotNull()

    # A NULL-value Kafka message is only a valid Debezium tombstone if it also carries
    # the deleted row's key -- tombstones.on.delete=true always produces one with a
    # real key (Debezium never emits a keyless tombstone by design). A NULL-value
    # message with no key is neither a valid tombstone nor a parseable envelope.
    # Previously this fell through both checks silently: is_malformed only looked at
    # non-null values, is_tombstone requires a real key, so op and entity_key both
    # resolved to NULL for such a row and it vanished at Silver's `op != 't'` filter
    # (NULL != 't' is NULL, not true, so Spark's filter drops it) without ever being
    # counted or quarantined anywhere.
    is_invalid_tombstone = col("json_value_str").isNull() & col("key_parsed.order_id").isNull()

    envelope = from_json(col("json_value_str"), _ENVELOPE_SCHEMA)
    df = df.withColumn("envelope", envelope)

    # Malformed: a non-null value that didn't parse into the expected envelope shape at
    # all (bad JSON, or valid JSON missing the `op` field every real envelope has), or
    # a keyless tombstone (see is_invalid_tombstone above). Anything else -- extra/
    # missing optional sub-fields -- Spark's permissive from_json already tolerates by
    # nulling just that sub-field, not refusing the whole record.
    is_unparseable_envelope = col("json_value_str").isNotNull() & (
        col("envelope").isNull() | col("envelope.op").isNull()
    )
    is_malformed = is_unparseable_envelope | is_invalid_tombstone

    bronze_df = (
        df.filter(~is_malformed)
        .withColumn(
            "op",
            when(is_tombstone, lit("t")).otherwise(col("envelope.op")),
        )
        .withColumn("entity_key", col("key_parsed.order_id").cast("string"))
        .withColumn("before_json", col("envelope.before"))
        .withColumn("after_json", col("envelope.after"))
        .withColumn("connector_name", col("envelope.source.name"))
        .withColumn("source_db", col("envelope.source.db"))
        .withColumn("source_schema_name", col("envelope.source.schema"))
        .withColumn("source_table", col("envelope.source.table"))
        .withColumn("snapshot", col("envelope.source.snapshot"))
        .withColumn("source_lsn", col("envelope.source.lsn"))
        .withColumn("source_txid", col("envelope.source.txId"))
        .withColumn("source_ts_ms", col("envelope.source.ts_ms"))
        .withColumn("ingestion_ts", current_timestamp())
        .withColumn("schema_version", lit(BRONZE_SCHEMA_VERSION))
        .withColumn("parse_status", lit("ok"))
        .withColumn("event_date", to_date(col("ingestion_ts")))
        .select(
            lit(TOPIC_CDC_ORDERS).alias("kafka_topic"),
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp",
            "connector_name",
            "source_db",
            "source_schema_name",
            "source_table",
            "entity_key",
            "op",
            "before_json",
            "after_json",
            "snapshot",
            "source_lsn",
            "source_txid",
            "source_ts_ms",
            "ingestion_ts",
            "schema_version",
            "parse_status",
            "event_date",
        )
    )

    quarantine_df = (
        df.filter(is_malformed)
        .withColumn(
            "reason",
            when(is_invalid_tombstone, lit("tombstone_missing_key")).otherwise(
                lit("unparseable_envelope")
            ),
        )
        .withColumn("ingestion_ts", current_timestamp())
        .withColumn("event_date", to_date(col("ingestion_ts")))
        .select(
            lit(TOPIC_CDC_ORDERS).alias("kafka_topic"),
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp",
            "json_key_str",
            "json_value_str",
            "reason",
            "ingestion_ts",
            "event_date",
        )
    )

    bronze_query = (
        bronze_df.writeStream.format("delta")
        .option("path", BRONZE_CDC_PATH)
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/bronze_cdc")
        .partitionBy("event_date")
        .outputMode("append")
        .start()
    )

    quarantine_query = (
        quarantine_df.writeStream.format("delta")
        .option("path", BRONZE_CDC_QUARANTINE_PATH)
        .option("checkpointLocation", f"{CHECKPOINT_ROOT}/bronze_cdc_quarantine")
        .partitionBy("event_date")
        .outputMode("append")
        .start()
    )

    try:
        spark.streams.awaitAnyTermination()
    except Exception as exc:
        message = str(exc)
        if "failOnDataLoss" in message or "data may have been lost" in message:
            print(
                "FATAL: Kafka reported missing offsets for a checkpointed partition "
                f"of '{TOPIC_CDC_ORDERS}' -- stream_cdc_bronze stopped instead of "
                "silently skipping the gap (failOnDataLoss=true). This almost always "
                "means the topic was deleted/recreated (or its retention expired) "
                "while this job's checkpoint still pointed at the old offsets. See "
                "docs/runbook.md's 'Never reset Kafka offsets or recreate a topic "
                "without clearing the matching checkpoint' section for the safe "
                "recovery procedure (clearing bronze_cdc/, bronze_cdc_quarantine/, "
                "silver_orders_current/, and checkpoints/ together, then "
                "re-registering the connector for a fresh snapshot) before "
                "restarting this job. Original error follows.\n"
                f"{message}"
            )
        raise


if __name__ == "__main__":
    main()
