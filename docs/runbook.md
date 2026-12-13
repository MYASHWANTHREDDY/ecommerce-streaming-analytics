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
string and why it was flagged, instead of crashing the Bronze stream or being silently
dropped. `cdc_bronze_quarantine_rows` on the exporter should stay at 0 in normal
operation — a nonzero value means something upstream (Debezium config, a manual Kafka
produce, etc.) is producing payloads Bronze doesn't recognize, worth investigating
directly rather than ignoring.
