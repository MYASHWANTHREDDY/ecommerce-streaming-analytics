# Implementation plan — transactional CDC upgrade

Gap analysis against `02_ecommerce_streaming_cdc.md` (not committed to the repo; the
upgrade spec supplied for this work). Status values: `existing-verified`, `planned`,
`implemented-unverified`, `verified`, `blocked`.

Zero-cost constraint in force throughout: no paid tiers, no cloud brokers/managed
services, nothing billable. Everything below runs on local Docker Desktop.

## Phase 0 — baseline and compatibility

| Requirement | Current implementation | Proposed change | Verification command | Status |
|---|---|---|---|---|
| Inspect existing Compose services/versions | Kafka 3.8.0 (3-broker KRaft), Schema Registry 7.7.1, Spark 4.1.2, Postgres 16, Airflow 2.11.1, dbt-duckdb 1.10.1/DuckDB (postgres ext baked in), GX 1.18.2. No Delta, no Debezium, no CDC source today. | n/a (inventory only) | — | existing-verified |
| Baseline unit tests still pass before changes | 15 tests in `tests/test_validation.py` | none | `pytest tests/ -v` (venv: `python3.11 -m venv`, `pip install -r requirements.txt`) | verified — 15 passed, 2 deselected (chaos, needs Docker), 2026-12-11 |
| Container runtime available (needed for everything else) | None was installed on this machine | Installed Docker Desktop via `brew install --cask docker` (free, personal use, no paid tier) | `docker compose config -q` | verified — Docker 29.10.1, Compose v5.8.1, Desktop VM: 8.3GB RAM / 10 CPU allocated (host: 16GB RAM / 10 CPU / 794GB free disk) |
| `docker-compose.yml` still valid | n/a | none | `docker compose config -q` | verified |
| Spark/Delta connector compatibility | Spark image pinned to `apache/spark:4.1.2-python3`; no Delta Lake dependency exists yet | **Delta Lake 4.1.0's own release notes state it is built against Spark 4.1.0 and tested against 4.0.1 — 4.1.2 is not mentioned.** Pinning down to the exact tested combination rather than assuming patch-level compatibility: Spark base image → `apache/spark:4.1.0-python3`; Delta Maven coordinate → `io.delta:delta-spark_4.1_2.13:4.1.0` (4.1-suffixed artifact, confirmed on Maven Central); matching `spark-sql-kafka-0-10_2.13:4.1.0` / `spark-avro_2.13:4.1.0`. Delta 4.1.0 requires Java 17+; confirmed the `4.1.0-python3` image ships Java 21 (Temurin). | `docker manifest inspect apache/spark:4.1.0-python3`; `docker run --rm apache/spark:4.1.0-python3 java -version` | verified — image exists, Java 21.0.9 |
| Debezium serialization format and reader support | No Debezium/Kafka Connect service exists | Add `debezium/connect` (official image, bundles Kafka Connect + the Debezium Postgres connector, no separate plugin install). Newest `Final` tag on Docker Hub is `3.0.0.Final` (208 tags checked; nothing newer than 3.0.0.Final is tagged `Final`). JSON converter (`JsonConverter`, `schemas.enable=false`) chosen over Avro for the CDC topics — avoids forcing Debezium's own evolving before/after/op schemas through the existing Confluent Schema Registry, which is a materially harder registry-evolution problem than this spec's correctness bar requires. Documented as a deliberate tradeoff in `docs/decisions.md`, not a silent shortcut. | `docker manifest inspect debezium/connect:3.0.0.Final` | verified — image exists |
| dbt Delta-aware reads (no plain-Parquet-glob-on-Delta fallback) | `dbt/models/marts/_sources.yml` reads bronze today via `read_parquet(..., hive_partitioning=true)` glob — fine for the *existing* Parquet bronze, but would be the explicitly-forbidden pattern if pointed at a Delta directory | New CDC-sourced dbt sources will use DuckDB's `delta` extension (`delta_scan('<path>')`), not `read_parquet`. Smoke-tested: `INSTALL delta; LOAD delta;` loads cleanly on DuckDB 2.0.1. Full read-compatibility against a real Spark-written Delta table (not just "extension loads") is re-verified in Phase 1 once a real table exists, and the Dockerfile-baked-extension step mirrors the existing `INSTALL postgres` pattern in `airflow/Dockerfile`. | `python -c "import duckdb; c=duckdb.connect(); c.execute('INSTALL delta'); c.execute('LOAD delta')"` | implemented-unverified (extension loads; real Delta table read-back pending Phase 1) |
| Debezium × Postgres 16 compatibility | n/a | Postgres 16 is within Debezium's supported range at 3.0.0.Final (broadly supported since well before 16; the stricter "needs 3.1.2+" rule found in research applies only to Postgres 18, not 16) | Verified empirically in Phase 2 by actually bringing up the connector against local Postgres 16 | planned |
| Resource-aware execution contract | Default compose brought up all 3 Kafka brokers unconditionally | `docker-compose.yml`'s `kafka` service is now single-node KRaft (its own 1-voter quorum, RF 1/min ISR 1) by default; `docker-compose.multi-broker.yml` restores the original 3-broker service definitions + the 6 env keys that differ, additive via Compose's per-key env/depends_on merge across `-f` files. `make up` = single-broker; `make up-multi-broker` = original 3-broker cluster. README/Makefile updated so the broker-kill resilience claim is scoped to the multi-broker profile, not claimed as the default. | `docker compose config -q` (single) / `docker compose -f docker-compose.yml -f docker-compose.multi-broker.yml config -q` (multi) — both run; empirically verified both actually boot: single-broker shows `CurrentVoters: [1]`, multi-broker shows `CurrentVoters: [1,2,3]` via `kafka-metadata-quorum.sh describe --status` | verified, 2026-12-11 |

| All host-exposed ports bound to localhost (zero-cost policy: "bind any required UI to localhost", "No public tunnels or exposure of local databases") | Every `ports:` mapping in `docker-compose.yml`/`docker-compose.multi-broker.yml` published on `0.0.0.0` by default (Kafka, Schema Registry, Postgres, Airflow webserver, kafka-exporter, Prometheus, Grafana) | Prefixed every host port mapping with `127.0.0.1:` | `docker compose port kafka 29092` → confirmed `127.0.0.1:29092`, not `0.0.0.0` | verified, 2026-12-11 |

## Phase 1 + 2 — transactional Bronze + PostgreSQL CDC (built as one vertical slice)

These two spec phases are built together: Bronze's envelope (source LSN, before/after,
op) only has meaning once a real CDC event exists to populate it, so there is no
independently-testable "Bronze" without a real Debezium source feeding it first.

| Requirement | Current implementation | Proposed change | Verification command | Status |
|---|---|---|---|---|
| Synthetic operational `orders` table + deterministic workload generator | None — the existing `producer/` replays a static CSV straight into Kafka as Avro events; there is no operational database table to mutate | New `workload/` module: `orders` table in Postgres (own schema, e.g. `ops`), seeded + deterministic insert/update/cancel/refund/delete generator with a fixed seed and a written manifest of expected final states. Starts with `orders` only, per spec §3 ("start with orders if resources are limited"); `order_items`/`payments` added only after end-to-end correctness passes on `orders` alone. | `pytest tests/test_workload.py` (new, deterministic-seed assertions against the manifest) | `ops.orders` table created and verified (see row below); the deterministic generator script itself is still planned — manual `INSERT`/`UPDATE`/`DELETE` via `psql` used so far to prove the CDC path |
| Postgres logical replication, dedicated Debezium user, publication, slot | Not configured — default Postgres 16 image ships `wal_level=replica` | New `sql/init/03_cdc_setup.sql`: `wal_level=logical` (via Compose `command:` override, since `wal_level` needs a server restart, not just a SQL statement), a least-privilege `debezium` replication role, `CREATE PUBLICATION`, and documented slot name/cleanup | `docker compose exec postgres psql -U pipeline -c "SHOW wal_level;"` ; `SELECT * FROM pg_replication_slots;` | verified, 2026-12-11 — `wal_level=logical` confirmed via `SHOW wal_level`, `orders_pub` publication + `debezium` replication role confirmed via `\d ops.orders` / `\du debezium` |
| Debezium PostgreSQL connector, version-compatible config, explicit snapshot behavior | None | New `connectors/orders-connector.json` registered against Kafka Connect's REST API (`debezium/connect:3.0.0.Final`), `snapshot.mode` explicit (not left at implicit default), `topic.prefix` set so topics land as `cdc.ops.orders` | `curl localhost:8083/connectors/orders-connector/status` | verified, 2026-12-11 — connector + task both `RUNNING`; real insert/update/delete against `ops.orders` produced correctly-shaped `op: c/u/d` envelopes plus a tombstone on delete on topic `cdc.ops.orders` (see `docs/data-contracts.md`). Found and fixed a real bug in the process: default `decimal.handling.mode=precise` + `schemas.enable=false` made `total_amount` undecodable (base64 bytes, no scale); switched to `decimal.handling.mode=string`. |
| Bronze envelope (topic/partition/offset/event_id/LSN/event+ingestion ts/payload/op), schema enforcement + quarantine | None | New `streaming/stream_cdc_bronze.py` (Spark 4.1.0 + delta-spark 4.1.0, separate image `streaming/Dockerfile.cdc`): reads `cdc.ops.orders`, parses the Debezium JSON envelope, writes append-only Delta table `bronze_cdc` (new path, new checkpoint — existing `bronze/` Parquet untouched), routes unparseable envelopes to a sibling `bronze_cdc_quarantine` Delta table with reason + source coordinates. Tombstones (`op: "t"`) recorded distinctly, not treated as malformed. | `duckdb` `delta_scan('bronze_cdc')` queried directly | verified, 2026-12-11 — real insert/update/delete/tombstone sequence against `ops.orders` landed correctly in Bronze with the right `op`, `source_lsn`, `before_json`/`after_json` for every row (5/5 rows correct, queried via `delta_scan`) |
| Crash/restart, replay, duplicate prevention | None | Dedup by logical identity (`source_lsn`) inside Silver's `foreachBatch` MERGE (see Phase 3 row below); Bronze itself is append-only so "duplicate" at the Bronze layer just means "appears twice," corrected downstream at Silver | Automated chaos test still planned (modeled on `tests/test_chaos.py`); informally exercised already — this session's laptop sleep mid-stream caused a real, unplanned Kafka disconnect/timeout in `spark-cdc`, recovered cleanly via `docker compose restart spark-cdc` with no data loss (confirmed by querying Bronze afterward: all records from before AND after the restart were present, none lost, none duplicated) | partially verified (real unplanned restart recovered cleanly); formal automated test still planned |
| Retention/checkpoint-reset documentation | None | `docs/runbook.md` section: never reset live offsets silently; documented manual procedure only | — | planned |

## Phase 3 — Silver and dbt

| Requirement | Current implementation | Proposed change | Verification command | Status |
|---|---|---|---|---|
| Idempotent microbatch MERGE to `silver_orders_current` | None — no current-state table exists; today's "gold marts" rebuild straight from bronze Parquet every hour, no merge step at all | New `streaming/stream_cdc_silver.py`: `foreachBatch` on a second streaming query reading committed `bronze_cdc` Delta commits, collapsing same-key changes by `source_lsn` within the batch (`row_number()` window), `MERGE INTO silver_orders_current` with `whenMatchedUpdateAll(condition="s.source_lsn > t.source_lsn")` + `whenNotMatchedInsertAll()`, `is_deleted` boolean driven by `op: "d"` (tombstones dropped before merge — see `docs/decisions.md`) | Test matrix items verified live: create→update→delete sequence applied across 3 separate real microbatches (not a single batch collapse) — each later LSN correctly overwrote the previous state, final state after delete showed `is_deleted=true` with the delete's own LSN, business fields correctly nulled. "Stale event after deletion → no resurrection" is structurally guaranteed by the LSN-guard condition (verified the guard fires on real cross-batch data; a true out-of-order replay scenario is still only inferred from the condition logic, not directly forced — tracked as a remaining automated-test gap) | verified (real cross-batch create/update/delete), 2026-12-11; automated out-of-order-replay test still planned |
| `silver_order_events` (logical event identity grain) | None | Decision pending in `docs/decisions.md`: either a typed/cleaned projection of `bronze_cdc_events` (reuse, no duplicate storage) or a separate Delta table — leaning toward "typed view over Bronze" to avoid redundant storage, confirmed once Bronze schema is final | — | planned |
| dbt reads Delta (not Parquet glob) for new CDC-sourced marts | n/a (existing marts untouched, still read Parquet bronze) | New dbt sources using `delta_scan()`; `airflow/Dockerfile` gets the same `INSTALL delta` bake-in pattern already used for `INSTALL postgres` | `dbt --profiles-dir dbt --project-dir dbt compile` against the new source | planned |
| Incremental marts with affected-key recomputation, full-refresh equivalence test | Existing 5 marts are **full-rebuild only** (`+materialized: table`, DELETE+INSERT post-hook) — there is no incremental dbt model anywhere in this repo today | New incremental model(s) for CDC-sourced marts (e.g. `mart_order_status`) using `dbt-duckdb`'s supported incremental strategy, keyed by affected order_id/date-bucket, with a scripted full-refresh-vs-incremental equivalence check | New `dbt/tests/` equivalence test + manual: `dbt build --full-refresh` vs `dbt build` diffed | planned |
| `pipeline_progress` (sink + source version, committed progress, run ID) | None | New Postgres table + Delta-version-keyed writes from the Silver export step, committed in the same transaction as the export where feasible | Reconciliation test in Phase 5 | planned |

## Phase 4 — scalability, recovery, monitoring

| Requirement | Current | Proposed | Verification | Status |
|---|---|---|---|---|
| Multiple Kafka partitions for CDC topic, keys distributed, skew tracked | Debezium default (1 partition unless configured) | Set partition count on `cdc.ops.orders` explicitly, partitioned by `order_id` (already the natural stable key) | `kafka-topics.sh --describe` | planned |
| CDC-specific metrics: connector events, Delta commit lag, export lag, dead-letter/quarantine count, checkpoint failures | Existing Prometheus/Grafana only cover the old Kafka/Spark-JVM path | New Prometheus scrape target for Kafka Connect's own JMX/REST metrics; extend `monitoring/lag_reporter` or add a sibling exporter for the CDC checkpoint; new Grafana panel | `curl localhost:9090/api/v1/targets` showing the new job `up` | planned |
| Bounded retries, no watermark advancement on failure (Airflow) | Existing DAGs already use bounded retries (`retries=1`) | New bounded-export DAG task for the Silver→Postgres progress export, same pattern | `airflow tasks test ...` | planned |

## Phase 5 — test matrix and benchmark

All 13 scenarios in the spec's §7 table, plus the benchmark protocol in §8, are tracked
as a single checklist in `docs/resume-evidence.md` once Phase 1–4 code exists — writing
them out in detail now, before there's a connector or a Bronze table to test against,
would be speculative. This section will be filled in with real pass/fail/skip evidence
per scenario as each becomes testable, not planned-and-forgotten.

## Decisions requiring a vertical-slice checkpoint before continuing

1. Spark downgraded 4.1.2 → 4.1.0 for verified Delta compatibility (existing `orders`
   Avro pipeline is unaffected either way — only the new CDC Bronze job and a later
   Dockerfile/compose edit touch the Spark version pin).
2. Debezium topics use JSON (not Avro/Schema-Registry) — simpler, lower-risk schema
   evolution story for Debezium's own envelope; documented as a tradeoff, not hidden.
3. `order_items`/`payments` operational tables are deferred until `orders`-only
   correctness (snapshot, insert/update/delete, replay, restart) is actually demonstrated
   end-to-end — matches spec §3's explicit permission to start narrow.

## Not yet verified / explicitly blocked

Nothing is blocked yet. The only hard blocker found so far (no container runtime) is
resolved. Compatibility questions above are resolved by pinning exact tested versions
rather than assuming. The next step is Phase 1+2's vertical slice: Postgres logical
replication → Debezium → Kafka → Spark → Delta Bronze, with real restart/duplicate
tests, before any Silver/dbt work begins.
