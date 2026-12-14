# Runbook — CDC path

Operational procedures for the Postgres → Debezium → Kafka → Spark (Bronze/Silver) →
dbt path added in this upgrade. For the original orders/Avro pipeline's own startup,
see the main `README.md`. See `docs/architecture.md` for the component diagram,
`docs/data-contracts.md` for the message shapes, `docs/decisions.md` for why things are
built the way they are.

## Starting the CDC path from scratch

```bash
make up                       # brings up postgres, kafka, debezium-connect, spark-cdc,
                               # spark-cdc-silver, cdc-exporter alongside everything else
curl -X POST -H "Content-Type: application/json" \
  -d @connectors/orders-connector.json \
  localhost:8083/connectors
curl localhost:8083/connectors/orders-connector/status   # expect "state": "RUNNING" twice
```

**Pick the connector file matching your Kafka profile.** `connectors/orders-connector.json`
(RF 1 / min ISR 1) is for the default single-broker stack. If you're running
`docker compose -f docker-compose.yml -f docker-compose.multi-broker.yml up -d` (RF 3 /
min ISR 2 everywhere else), register `connectors/orders-connector.multi-broker.json`
instead — otherwise Debezium auto-creates `cdc.ops.orders` with RF 1 regardless of how
many brokers are up, and the "3-broker cluster survives a broker kill" claim does not
actually hold for this topic (found via a correctness audit: the topic-creation
replication factor was hardcoded at 1 in the connector config, independent of which
Kafka profile was active — confirmed by inspection, not live-tested under 3 brokers,
since running all three brokers alongside the rest of this stack exceeded what was
practical to verify live in that audit; treat the fix as config-verified, not
execution-tested under multi-broker, until someone runs it that way). The two files are
identical except `topic.creation.default.replication.factor` /
`topic.creation.default.min.insync.replicas`; `topic.creation.default.partitions` (3)
is independent of broker count and stays the same in both.

**This only affects topics Debezium creates fresh.** Kafka's topic-creation
replication factor cannot be changed by re-registering the connector against an
*already-existing* topic — if `cdc.ops.orders` was first created under the
single-broker profile (RF 1) and you then switch to the multi-broker override, the
topic stays RF 1 until you explicitly widen it. Do this with Kafka's own
reassignment tool, not by deleting/recreating the topic (which would need an
explicit-approval destructive reset and a fresh snapshot, see below):

```bash
# generate a reassignment plan to RF 3, then execute it
docker compose exec kafka /opt/kafka/bin/kafka-reassign-partitions.sh \
  --bootstrap-server localhost:9092 --topics-to-move-json-file /dev/stdin \
  --broker-list 1,2,3 --generate <<< '{"topics":[{"topic":"cdc.ops.orders"}],"version":1}'
# then apply the "proposed reassignment configuration" JSON it prints with
# --execute, and --verify once it completes
```

The connector registration step is **not** automated by `make up` — Kafka Connect's REST
API isn't ready the instant the container starts, and registering a connector isn't
idempotent to call blindly in a startup script (`POST` on an already-registered
connector name errors). Registering by hand, once, after confirming Connect is up, is
the safer default for a local/dev setup; see "Resetting the CDC path" below for how to
re-register safely.

Generate test traffic:

```bash
python workload/order_workload.py --seed 42 --num-orders 20
```

Check it landed: `curl localhost:9309/metrics` (see `cdc_bronze_rows`,
`cdc_silver_orders_current_rows`) or query the Delta tables directly —
`SELECT * FROM delta_scan('silver_orders_current')` via DuckDB (`INSTALL delta; LOAD
delta;` first).

Build the CDC-sourced mart manually (the hourly `batch_quality_marts` Airflow DAG also
does this automatically — see `docs/decisions.md` and `docs/implementation-plan.md`'s
Phase 4 section for why no separate DAG was needed):

```bash
docker compose run --rm --entrypoint /opt/dbt-venv/bin/dbt airflow-scheduler \
  build --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt \
  --select mart_order_status
```

## Never reset Kafka offsets or recreate a topic without clearing the matching checkpoint

**Found the hard way during this project's own development** (see
`docs/implementation-plan.md`'s Phase 4 section for the full writeup): `spark-cdc` and
`spark-cdc-silver`'s checkpoints live in `./checkpoints/`, a host-bind-mounted
directory — `docker compose down -v` does **not** clear it (it only removes named
Docker volumes like `pgdata`; `checkpoints/`, `bronze_cdc/`, `bronze_cdc_quarantine/`,
and `silver_orders_current/` are all host bind mounts and persist across `down -v`).

If the Kafka topic `cdc.ops.orders` is ever deleted and recreated (e.g. after a
`docker compose down -v` that wipes Kafka's own container, which has no persistent
volume at all) while the old checkpoint survives, Spark's Kafka source detects the
mismatch but — with `failOnDataLoss` at its default — **silently skips the gap instead
of failing loudly**. The only visible sign is a `WARN KafkaMicroBatchStream: Partition
...'s offset was changed from X to Y` log line, easy to miss. Real messages already
produced to the new topic incarnation can be permanently skipped by Bronze this way.

**If you ever reset Kafka/Postgres, clear these together, not separately:**

```bash
docker compose down -v
rm -rf bronze_cdc/ bronze_cdc_quarantine/ silver_orders_current/ checkpoints/ ivy2-cache-cdc/
```

(`make clean` does this for the whole project, including the original pipeline's own
`bronze/`/`bronze_fulfillment/`/`checkpoints/` artifacts.)

### The same reset must also clear `mart_order_status`'s tracked progress

A second correctness audit added a guard to `dbt/models/marts/mart_order_status.sql`'s
pre_hook specifically for this scenario: if Bronze's own Delta table (or the Kafka
topic underneath it) was reset/recreated per the procedure above, the mart's
per-partition tracked progress (`marts.mart_order_status_partition_progress`) can end
up recording a `last_processed_offset` *higher* than what the now-reset Bronze
actually contains for that partition. Left unhandled, the model's boundary-capture
pre_hook would restrict its input to a boundary lower than progress already claims is
done, silently reprocessing nothing and leaving the mart permanently stuck. The
pre_hook now detects this (comparing the freshly captured boundary against tracked
progress) and fails the build loudly instead, with an error naming the affected
partition.

**If you hit that error, it means you reset Bronze/Kafka without also resetting this
mart's tracked progress. Fix: clear both progress tables for this job, deliberately,
as part of the same reset that cleared Bronze/Kafka — not in isolation:**

```bash
docker compose exec postgres psql -U pipeline -d analytics -c \
  "DELETE FROM marts.pipeline_progress WHERE job_name = 'mart_order_status'; \
   DELETE FROM marts.mart_order_status_partition_progress WHERE job_name = 'mart_order_status';"
```

Then rerun with `--full-refresh` so the mart's own data (not just its progress
tracking) is rebuilt consistently from the reset Bronze table, rather than mixing
pre-reset and post-reset rows.

### A stuck `mart_order_status` processing lock

The same audit added a Postgres row lock (`marts.mart_order_status_run_lock`) so two
concurrent `dbt build` runs targeting this model can't corrupt each other's progress.
A lock is automatically reclaimed if it's more than 10 minutes old (covers a crashed
run that never released it), so this should self-heal without intervention in the
normal case. If a build fails immediately with "another dbt run already holds the
processing lock" and you're confident no other build is actually running (e.g. you
just killed one and want to retry sooner than the 10-minute auto-reclaim), clear it
manually:

```bash
docker compose exec postgres psql -U pipeline -d analytics -c \
  "DELETE FROM marts.mart_order_status_run_lock WHERE job_name = 'mart_order_status';"
```

## Resetting just the CDC connector (without touching Kafka/Postgres)

If you need to change connector config (e.g. during this project's own
`decimal.handling.mode` fix):

```bash
curl -X DELETE localhost:8083/connectors/orders-connector
docker compose exec postgres psql -U pipeline -d analytics \
  -c "SELECT pg_drop_replication_slot('debezium_orders_slot');"
# if that errors "replication slot is active for PID <pid>": first
#   SELECT pg_terminate_backend(<pid>); then retry the drop.
curl -X POST -H "Content-Type: application/json" \
  -d @connectors/orders-connector.json localhost:8083/connectors
```

This is correct for a config change, but **does not by itself force a fresh snapshot**
even though `snapshot.mode: initial` is still set -- found this the hard way testing
the spec's "Initial snapshot" scenario. Kafka Connect remembers a connector's last
offset (`"A previous offset indicating a completed snapshot has been found" ... "no
snapshot will be executed"`, visible in `docker compose logs debezium-connect`) in its
own internal offset storage, keyed by connector *name* -- separate from, and unaffected
by, dropping the Postgres replication slot. Re-registering `orders-connector` under the
same name after a slot drop just resumes streaming from the dropped slot's last known
LSN; it does not re-snapshot.

To force a real resnapshot (e.g. to verify "source and sink agree on existing rows",
not just new changes), register under a **different connector name** -- Connect's
`GET /connectors/{name}/offsets` / `DELETE /connectors/{name}/offsets` API exists in
this Connect version but only operates on a still-registered (stopped) connector, not
one already deleted, so a throwaway name is the simpler path for a one-off check:

```bash
curl -X DELETE localhost:8083/connectors/orders-connector
docker compose exec postgres psql -U pipeline -d analytics \
  -c "SELECT pg_drop_replication_slot('debezium_orders_slot');"
# register a copy of connectors/orders-connector.json with "name" changed to e.g.
# "orders-connector-snapshot-test" -- same topic.prefix/slot.name/publication.name,
# so it lands on the same cdc.ops.orders topic and gets cleaned up the same way.
curl -X POST -H "Content-Type: application/json" \
  -d @/tmp/orders-connector-snapshot-test.json localhost:8083/connectors
# ... verify, then tear the temp connector down and restore the real one:
curl -X DELETE localhost:8083/connectors/orders-connector-snapshot-test
docker compose exec postgres psql -U pipeline -d analytics \
  -c "SELECT pg_drop_replication_slot('debezium_orders_slot');"
curl -X POST -H "Content-Type: application/json" \
  -d @connectors/orders-connector.json localhost:8083/connectors
```

Verified for real, 2026-12-13: with 251 pre-existing rows in `ops.orders`, this produced
exactly 251 `op: "r"` events in Bronze, matching a source cut taken immediately before
the reset field-for-field (status, amount), and Silver's current-state table agreed with
all 251 too -- see `docs/resume-evidence.md`.

Every current row re-sent this way lands as a distinct `op: "r"` event in Bronze
(preserved separately from live create events), but Silver's `MERGE` treats it like any
other upsert -- idempotent either way, since it's still gated by `source_lsn`.

## Monitoring

- `http://localhost:9090` — Prometheus. Job `cdc` is `cdc-exporter:9309`.
- `http://localhost:9309/metrics` — the CDC exporter directly: connector up/down, Bronze/
  quarantine/Silver row counts, `mart_order_status`'s committed LSN.
- `http://localhost:3000` — Grafana. "Pipeline Overview" (original path) plus "CDC
  Overview" (`monitoring/grafana/provisioning/dashboards/cdc_overview.json`): connector
  up/task-failed, quarantine count, Bronze/Silver row counts, pipeline LSN.
- `curl localhost:8083/connectors/orders-connector/status` — connector + task state
  directly from Kafka Connect, bypassing Prometheus entirely (useful when debugging
  whether the exporter itself, vs. the connector, is the problem).

## Quarantine

Malformed Debezium envelopes (anything that fails to parse as JSON, or parses but is
missing `op`) land in the `bronze_cdc_quarantine` Delta table with the original raw
string and why it was flagged (`reason='unparseable_envelope'`), instead of crashing
the Bronze stream or being silently dropped. A second correctness audit added a
second reason, `reason='tombstone_missing_key'`: a NULL-value Kafka message with no
key is neither a valid Debezium tombstone (which always carries the deleted row's real
key) nor a parseable envelope — previously this fell through both checks silently and
vanished at Silver's `op != 't'` filter without ever being counted anywhere; now it's
quarantined like any other malformed message. `cdc_bronze_quarantine_rows` on the
exporter should stay at 0 in normal operation — a nonzero value means something
upstream (Debezium config, a manual Kafka produce, etc.) is producing payloads Bronze
doesn't recognize, worth investigating directly rather than ignoring.

Separately, Silver validates business *content* (order_status/currency/amount/
timestamps/ordering metadata against the real closed set of valid values, not just
envelope structure — see `streaming/stream_cdc_silver.py`'s validation step, added in a
correctness audit after a malformed test record was found reaching
`marts.mart_order_status`). Failures land in `silver_cdc_quarantine` with an explicit
`quarantine_reason` column, exposed as `cdc_silver_quarantine_rows` on the exporter.
This should also stay at 0 in normal operation from real Postgres traffic — a nonzero
value means a structurally-valid envelope carried business content that doesn't match
`ops.orders`' real constraints (e.g. an order_status outside `{created, paid, shipped,
cancelled, refunded}`), worth investigating the same way. This write is a Delta MERGE
keyed on Kafka's own `(topic, partition, offset)` identity, not a blind append —
added in a second correctness audit so a retried microbatch (Spark's `foreachBatch`
gives no cross-sink atomicity within one batch, so a failure after this write but
before the batch fully commits can replay it) can't duplicate quarantine rows.
