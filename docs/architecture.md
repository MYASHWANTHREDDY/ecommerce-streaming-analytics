# Architecture — CDC path

The original pipeline (Avro event stream → Spark → batch marts) is documented in the
main `README.md`'s Architecture section and untouched by this work. This doc covers
only the transactional-CDC path added alongside it — a second, independent pipeline
that happens to share the same Kafka cluster and Postgres instance.

```
[Postgres: ops.orders] --logical replication (wal_level=logical, publication orders_pub)-->
[Debezium Postgres connector, Kafka Connect] --JSON envelope (op/before/after/source.lsn)-->
[Kafka: cdc.ops.orders, 3 partitions, keyed by order_id] -->
[spark-cdc: stream_cdc_bronze.py] --append-only, partitioned by event_date, failOnDataLoss=true-->
    [Delta: bronze_cdc]          (malformed envelopes --> [Delta: bronze_cdc_quarantine])
         |
         v  (reads Bronze's own Delta commits incrementally, not Kafka directly)
[spark-cdc-silver: stream_cdc_silver.py] --business-validated, idempotent foreachBatch MERGE, (source_lsn, kafka_offset)-guarded-->
    [Delta: silver_orders_current]   (one row per order_id, typed + raw columns, is_deleted flag, no resurrection)
                                       (invalid business payloads --> [Delta: silver_cdc_quarantine])

[dbt: mart_order_status] --delta_scan() on bronze_cdc, incremental, affected-bucket-only, valid-status-filtered-->
    [Postgres: marts.mart_order_status] + [Postgres: marts.pipeline_progress] + [Postgres: marts.mart_order_status_partition_progress]

[cdc_exporter.py] --polls Connect REST + delta_scan() + pipeline_progress--> [Prometheus: job "cdc"] --> [Grafana]
```

**Why two Spark jobs, not one:** Bronze and Silver are separate streaming queries with
separate checkpoints. Bronze's only job is "did this envelope parse, and if so, append
it somewhere permanent, unmodified" — it never interprets business meaning. Silver is
the only place `op`/`before`/`after` get interpreted into "what is this order's current
state." Keeping them separate means a bug in Silver's merge logic can be fixed and
replayed from Bronze without re-reading Kafka at all (Silver reads Bronze's Delta
commits, not the Kafka topic), and Bronze's append-only history is preserved regardless
of how many times Silver's logic changes.

**Why `mart_order_status` reads `bronze_cdc` directly, not `silver_orders_current`:**
the mart's grain is "how many orders reached status X on date Y" — a question about
*events*, not current state. `silver_orders_current` only has each order's latest row;
asking it "how many orders were created on 2026-12-11" would require tracking every
order's full history somewhere, which is exactly what Bronze already is. See
`docs/decisions.md`'s "No separate `silver_order_events` table" entry.

**Why two independent CDC Spark images, not reusing the existing `spark` service:** the
existing `spark`/`stream_orders.py` service is pinned to Spark 4.1.2 with no Delta
dependency. Delta Lake 4.1.0's release notes name Spark 4.1.0 and 4.0.1 specifically,
not 4.1.2 — rather than assume patch-level compatibility, `streaming/Dockerfile.cdc`
pins its own verified-compatible Spark+Delta combination, isolated from the original
pipeline. See `docs/decisions.md`.

**Where correctness actually lives:** not in Kafka (which only guarantees ordered
delivery *within* a partition, hence keying by `order_id`), not in Bronze (append-only,
makes no correctness claim beyond "I recorded what arrived, if it parsed structurally"),
but in Silver's `MERGE` condition, which orders on `(source_lsn, kafka_offset)` as a
composite key — `source_lsn` alone ties during Debezium's initial snapshot (every
snapshot row shares one point-in-time LSN; see `docs/decisions.md`), so `kafka_offset`
(strictly monotonically increasing and never reused within a partition, not
necessarily gapless -- see dbt/macros/mart_partition_boundary.sql) breaks the tie. That comparison is what
prevents a stale or replayed event from resurrecting a deleted order or overwriting a
newer state with an older one, regardless of what order microbatches happen to process
events in. Business-content correctness (valid order_status/currency/amount/timestamps,
not just envelope structure) is Silver's own job too, via the validation step
immediately before the dedup/MERGE — `mart_order_status` applies a narrower version of
the same business-validity check itself, since it reads `bronze_cdc` directly and
doesn't benefit from Silver's validation at all (see `docs/decisions.md`).

**Resource footprint:** the CDC path adds 3 containers (`debezium-connect`, `spark-cdc`,
`spark-cdc-silver`) plus `cdc-exporter` on top of the existing single-broker-by-default
stack — see `docs/implementation-plan.md`'s Phase 0 row for why the original 3-broker
Kafka cluster became opt-in to make room.
