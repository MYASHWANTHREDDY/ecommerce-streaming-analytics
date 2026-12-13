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
| dbt Delta-aware reads (no plain-Parquet-glob-on-Delta fallback) | `dbt/models/marts/_sources.yml` reads bronze today via `read_parquet(..., hive_partitioning=true)` glob — fine for the *existing* Parquet bronze, but would be the explicitly-forbidden pattern if pointed at a Delta directory | New CDC-sourced dbt sources (`cdc.bronze_cdc`, `cdc.silver_orders_current`) use DuckDB's `delta` extension (`delta_scan('<path>')`), not `read_parquet`; `airflow/Dockerfile` bakes in `INSTALL delta` the same way it already does `INSTALL postgres`. | `delta_scan('bronze_cdc')` queried both ad hoc (DuckDB 2.0.1 on the host) and from inside a real dbt incremental model run in the Airflow container (DuckDB 1.10.1/dbt-duckdb 1.10.1) | verified, 2026-12-12 — real Spark-written Delta tables read correctly from both environments; see `mart_order_status` row below |
| Debezium × Postgres 16 compatibility | n/a | Postgres 16 is within Debezium's supported range at 3.0.0.Final (broadly supported since well before 16; the stricter "needs 3.1.2+" rule found in research applies only to Postgres 18, not 16) | Verified empirically in Phase 2 by actually bringing up the connector against local Postgres 16 | planned |
| Resource-aware execution contract | Default compose brought up all 3 Kafka brokers unconditionally | `docker-compose.yml`'s `kafka` service is now single-node KRaft (its own 1-voter quorum, RF 1/min ISR 1) by default; `docker-compose.multi-broker.yml` restores the original 3-broker service definitions + the 6 env keys that differ, additive via Compose's per-key env/depends_on merge across `-f` files. `make up` = single-broker; `make up-multi-broker` = original 3-broker cluster. README/Makefile updated so the broker-kill resilience claim is scoped to the multi-broker profile, not claimed as the default. | `docker compose config -q` (single) / `docker compose -f docker-compose.yml -f docker-compose.multi-broker.yml config -q` (multi) — both run; empirically verified both actually boot: single-broker shows `CurrentVoters: [1]`, multi-broker shows `CurrentVoters: [1,2,3]` via `kafka-metadata-quorum.sh describe --status` | verified, 2026-12-11 |

| All host-exposed ports bound to localhost (zero-cost policy: "bind any required UI to localhost", "No public tunnels or exposure of local databases") | Every `ports:` mapping in `docker-compose.yml`/`docker-compose.multi-broker.yml` published on `0.0.0.0` by default (Kafka, Schema Registry, Postgres, Airflow webserver, kafka-exporter, Prometheus, Grafana) | Prefixed every host port mapping with `127.0.0.1:` | `docker compose port kafka 29092` → confirmed `127.0.0.1:29092`, not `0.0.0.0` | verified, 2026-12-11 |

## Phase 1 + 2 — transactional Bronze + PostgreSQL CDC (built as one vertical slice)

These two spec phases are built together: Bronze's envelope (source LSN, before/after,
op) only has meaning once a real CDC event exists to populate it, so there is no
independently-testable "Bronze" without a real Debezium source feeding it first.

| Requirement | Current implementation | Proposed change | Verification command | Status |
|---|---|---|---|---|
| Synthetic operational `orders` table + deterministic workload generator | None — the existing `producer/` replays a static CSV straight into Kafka as Avro events; there is no operational database table to mutate | New `workload/order_workload.py`: seeded, deterministic insert/update/cancel/refund/delete generator (6 lifecycle paths) against `ops.orders`, with a written manifest of expected final states (`write_manifest`). Starts with `orders` only, per spec §3; `order_items`/`payments` deferred (see Decisions). | `pytest tests/test_workload.py` | verified, 2026-12-11 — 7/7 unit tests pass (determinism under a fixed seed, all 6 lifecycle paths reachable, deleted orders carry no final status/amount); used directly by `tests/test_cdc_chaos.py`'s real reconciliation test |
| Postgres logical replication, dedicated Debezium user, publication, slot | Not configured — default Postgres 16 image ships `wal_level=replica` | New `sql/init/03_cdc_setup.sql`: `wal_level=logical` (via Compose `command:` override, since `wal_level` needs a server restart, not just a SQL statement), a least-privilege `debezium` replication role, `CREATE PUBLICATION`, and documented slot name/cleanup | `docker compose exec postgres psql -U pipeline -c "SHOW wal_level;"` ; `SELECT * FROM pg_replication_slots;` | verified, 2026-12-11 — `wal_level=logical` confirmed via `SHOW wal_level`, `orders_pub` publication + `debezium` replication role confirmed via `\d ops.orders` / `\du debezium` |
| Debezium PostgreSQL connector, version-compatible config, explicit snapshot behavior | None | New `connectors/orders-connector.json` registered against Kafka Connect's REST API (`debezium/connect:3.0.0.Final`), `snapshot.mode` explicit (not left at implicit default), `topic.prefix` set so topics land as `cdc.ops.orders` | `curl localhost:8083/connectors/orders-connector/status` | verified, 2026-12-11 — connector + task both `RUNNING`; real insert/update/delete against `ops.orders` produced correctly-shaped `op: c/u/d` envelopes plus a tombstone on delete on topic `cdc.ops.orders` (see `docs/data-contracts.md`). Found and fixed a real bug in the process: default `decimal.handling.mode=precise` + `schemas.enable=false` made `total_amount` undecodable (base64 bytes, no scale); switched to `decimal.handling.mode=string`. |
| Bronze envelope (topic/partition/offset/event_id/LSN/event+ingestion ts/payload/op), schema enforcement + quarantine | None | New `streaming/stream_cdc_bronze.py` (Spark 4.1.0 + delta-spark 4.1.0, separate image `streaming/Dockerfile.cdc`): reads `cdc.ops.orders`, parses the Debezium JSON envelope, writes append-only Delta table `bronze_cdc` (new path, new checkpoint — existing `bronze/` Parquet untouched), routes unparseable envelopes to a sibling `bronze_cdc_quarantine` Delta table with reason + source coordinates. Tombstones (`op: "t"`) recorded distinctly, not treated as malformed. | `duckdb` `delta_scan('bronze_cdc')` queried directly | verified, 2026-12-11 — real insert/update/delete/tombstone sequence against `ops.orders` landed correctly in Bronze with the right `op`, `source_lsn`, `before_json`/`after_json` for every row (5/5 rows correct, queried via `delta_scan`) |
| Crash/restart, replay, duplicate prevention | None | Dedup by logical identity (`source_lsn`) inside Silver's `foreachBatch` MERGE (see Phase 3 row below); Bronze itself is append-only so "duplicate" at the Bronze layer just means "appears twice," corrected downstream at Silver. Normal restart-without-checkpoint-loss already gets exactly-once delivery from Spark Structured Streaming's own checkpoint + Delta transaction log, which is the realistic scenario the spec's "replay duplicate offsets → no duplicate business effect" test targets (not a deliberately-destroyed checkpoint forcing a full Kafka re-read, which is a much more extreme and less representative scenario). | New `tests/test_cdc_chaos.py::test_cdc_spark_restart_recovers_without_losing_committed_state` (real `docker compose kill spark-cdc` + restart, then asserts both pre- and post-restart orders land in Silver); also informally exercised earlier by an unplanned laptop-sleep-induced Kafka disconnect, recovered the same way with no loss/duplication (confirmed via Bronze row count before/after) | verified, 2026-12-12 — automated test passes against the live stack |
| Retention/checkpoint-reset documentation | None | `docs/runbook.md`: manual connector-reset procedure, plus a real operational finding written up from this project's own development (see the Phase 4 note below) about never resetting Kafka/Postgres without clearing the matching local checkpoint directories together | — | verified, 2026-12-12 — the documented gotcha is one this project hit for real, not a hypothetical |

## Phase 3 — Silver and dbt

| Requirement | Current implementation | Proposed change | Verification command | Status |
|---|---|---|---|---|
| Idempotent microbatch MERGE to `silver_orders_current` | None — no current-state table exists; today's "gold marts" rebuild straight from bronze Parquet every hour, no merge step at all | New `streaming/stream_cdc_silver.py`: `foreachBatch` on a second streaming query reading committed `bronze_cdc` Delta commits, collapsing same-key changes by `source_lsn` within the batch (`row_number()` window), `MERGE INTO silver_orders_current` with `whenMatchedUpdateAll(condition="s.source_lsn > t.source_lsn")` + `whenNotMatchedInsertAll()`, `is_deleted` boolean driven by `op: "d"` (tombstones dropped before merge — see `docs/decisions.md`) | Test matrix items verified live: create→update→delete sequence applied across 3 separate real microbatches (not a single batch collapse) — each later LSN correctly overwrote the previous state, final state after delete showed `is_deleted=true` with the delete's own LSN, business fields correctly nulled. Full reconciliation of a 12-order deterministic workload against Silver now runs as an automated test (`tests/test_cdc_chaos.py::test_cdc_end_to_end_reconciliation`). "Stale event after deletion → no resurrection" is structurally guaranteed by the LSN-guard condition; a true out-of-order *replay* (re-delivering an already-applied, lower-LSN change in its own later microbatch) is still only inferred from the condition logic, not directly forced in a test | verified (real cross-batch create/update/delete + automated reconciliation test), 2026-12-12; forced out-of-order-replay test still a gap |
| `silver_order_events` (logical event identity grain) | None | Decided: no separate table. `bronze_cdc` already *is* the immutable event-identity grain (one row per Debezium change event, append-only, never mutated) — `mart_order_status` (below) reads it directly via `json_extract_string()` at query time instead of maintaining a second, redundant typed copy. Revisit only if a consumer needs a stable typed schema Bronze's raw JSON strings don't provide. | — | decided (see `docs/decisions.md`) |
| dbt reads Delta (not Parquet glob) for new CDC-sourced marts | n/a (existing marts untouched, still read Parquet bronze) | New dbt sources (`cdc.bronze_cdc`, `cdc.silver_orders_current`) using `delta_scan()`; `airflow/Dockerfile` gets the same `INSTALL delta` bake-in pattern already used for `INSTALL postgres` | `dbt build --select mart_order_status` against the real stack | verified, 2026-12-12 |
| Incremental marts with affected-key recomputation, full-refresh equivalence test | Existing 5 marts are **full-rebuild only** (`+materialized: table`, DELETE+INSERT post-hook) — there is no incremental dbt model anywhere in this repo today | New `dbt/models/marts/mart_order_status.sql`: grain `(event_date, order_status)`, counts orders that reached a status on a date, built from `bronze_cdc`'s immutable event history. `materialized='incremental'`, `incremental_strategy='delete+insert'`, filtered by `source_lsn > max(last_processed_lsn)` already committed, recomputing only the buckets touched by new events — not a full table rescan. Because each event's own (date, status) never changes after the fact, there's no old→new bucket migration to handle (unlike a "current state as of each day" mart would need). | `dbt build --select mart_order_status --full-refresh` then `dbt build --select mart_order_status` after applying one new order, diffed in Postgres | verified, 2026-12-12 — full-refresh gave 6 correct buckets (counts cross-checked against a direct `delta_scan` aggregate); a follow-up incremental run after inserting 1 new order left all 6 existing buckets' `last_processed_lsn` byte-for-byte unchanged and added exactly the 3 new buckets that order touched. Caught and fixed a real bug in the process: bucketing by `to_timestamp(source_ts_ms/1000)::DATE` resolves through the session's local TimeZone, so the identical data produced different `event_date` values on the host (America/Chicago) vs. inside the dbt container — fixed to UTC-anchored pure epoch-day arithmetic (`date '1970-01-01' + source_ts_ms/86400000`), independent of session timezone. |
| `pipeline_progress` (sink + source version, committed progress, run ID) | None | New `marts.pipeline_progress` Postgres table (`sql/init/02_marts_schema.sql`), upserted by `mart_order_status`'s dbt post-hook with `(job_name, last_committed_lsn, run_id, updated_at)` each run | `SELECT * FROM marts.pipeline_progress` | verified, 2026-12-12 — row updates to the correct LSN and a fresh `run_id`/`updated_at` on every run |

## Phase 4 — scalability, recovery, monitoring

| Requirement | Current | Proposed | Verification | Status |
|---|---|---|---|---|
| Multiple Kafka partitions for CDC topic, keys distributed, skew tracked | Debezium default (1 partition unless configured) | `connectors/orders-connector.json`'s `topic.creation.default.partitions` raised 1 → 3; Debezium keys every message by the table's PK (`order_id`), and Kafka's default partitioner hashes that key, so per-key ordering is preserved automatically — no code change needed beyond the partition count. | `kafka-topics.sh --describe cdc.ops.orders`; `kafka-get-offsets.sh` per partition; `kafka-console-consumer.sh --property print.partition=true --property print.key=true` to confirm one key always lands on one partition | verified, 2026-12-12 — real topic created with 3 partitions, 20 test inserts landed 8/4/8 across partitions 0/1/2, and a real create+2×update sequence for the same `order_id` stayed on the same partition (0) across all 3 messages |
| CDC-specific metrics: connector events, Delta commit lag, export lag, dead-letter/quarantine count, checkpoint failures | Existing Prometheus/Grafana only cover the old Kafka/Spark-JVM path | New `monitoring/cdc_exporter/` (stdlib-only Python, no new runtime dependency beyond duckdb/psycopg2 already used elsewhere): polls Debezium Connect's REST status, real Bronze/quarantine/Silver row counts via `delta_scan`, and `marts.pipeline_progress`'s committed LSN; serves plain-text Prometheus exposition on `:9309/metrics`. New `cdc` job in `monitoring/prometheus.yml`. | `curl localhost:9090/api/v1/targets` showing job `cdc` `up`; `curl localhost:9309/metrics` | verified, 2026-12-12 — real live values (`cdc_connector_up 1`, `cdc_bronze_rows`, `cdc_silver_orders_current_rows`, `cdc_pipeline_progress_lsn`) confirmed against ground truth from direct `delta_scan`/`psql` queries; Prometheus target shows `up` |
| Bounded retries, no watermark advancement on failure (Airflow) | Existing `batch_quality_marts` DAG already uses bounded retries (`retries=1`, 5 min) and runs plain `dbt build` (no `--select`) | No new DAG needed: `mart_order_status` is just another model in the same dbt project, so it inherits the existing DAG's bounded-retry policy and its `dbt build` (not `dbt run`) already fails the task on a failing test, same as any other mart. Watermark (`last_processed_lsn`, both in the mart's own rows and in `pipeline_progress`) only advances via the mart's own `delete+insert` on a *successful* run — a failed run leaves it untouched, so no watermark can advance on failure by construction. | Same `dbt build --project-dir ... --profiles-dir ...` command the DAG runs, executed manually against the live stack | verified, 2026-12-12 |

**Operational finding (not a code bug, documented for the runbook):** tearing down Kafka/Postgres containers without clearing the Spark CDC jobs' *local bind-mounted* checkpoint directories (not Docker volumes, so `docker compose down -v` doesn't touch them) left a stale Kafka checkpoint pointing at a now-deleted topic incarnation. Spark's Kafka source detected the mismatch (`WARN KafkaMicroBatchStream: Partition cdc.ops.orders-0's offset was changed from 93 to 10`) but — with `failOnDataLoss` left at its default — resolved it by silently skipping the gap rather than failing loudly, and a real 10-message gap (order creates + updates) never reached Bronze. Found by comparing actual Bronze row counts against what was inserted, not assumed. Fixed by clearing `bronze_cdc/`, `bronze_cdc_quarantine/`, `silver_orders_current/`, `checkpoints/`, `ivy2-cache-cdc/` and the Postgres volume together, then re-verifying end-to-end on a truly clean start. Written up in `docs/runbook.md`.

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

Nothing is cost-blocked or environment-blocked — the only hard blocker found during
this work (no container runtime) was resolved early, and every compatibility question
was resolved by pinning exact tested versions rather than assuming. Phases 0-2 (resource
profile, Postgres CDC, Bronze), Phase 3 (Silver, incremental dbt mart), and most of
Phase 4 (Kafka partitioning, CDC metrics, bounded retries) are verified with real
evidence — see `docs/resume-evidence.md` for the full ledger.

Closed since the first pass (see `docs/resume-evidence.md` items 17-22 and
`docs/test-matrix.md` for the full scenario-by-scenario table):

- **Phase 5's full 14-scenario test matrix** (the spec's §7 table has 14 rows, not 13
  as originally estimated before the actual spec text was re-read) is now a dedicated
  artifact, `docs/test-matrix.md` — 11/14 verified, 1 not applicable to this mart's
  design (documented why), 2 implemented but not isolated by a dedicated forced test.
- **Forced out-of-order replay** — `tests/test_cdc_chaos.py::test_cdc_stale_update_after_delete_rejected_no_resurrection`
  hand-crafts a raw Kafka message with a stale `source_lsn` and confirms Silver rejects it.
- **Quarantine path** — never actually exercised before now;
  `test_cdc_malformed_envelope_quarantined_healthy_events_continue` proves a malformed
  envelope is quarantined and doesn't block the healthy stream behind it.
- **Initial snapshot** — verified for real against 251 pre-existing rows (also found
  and fixed a real runbook bug: re-registering a connector under the same name does
  **not** force a resnapshot, see `docs/runbook.md`).
- **Connector restart** (Debezium, not just Spark) — `test_cdc_connector_restart_resumes_without_data_loss`.
- **CDC Grafana panel** — `monitoring/grafana/provisioning/dashboards/cdc_overview.json`,
  verified against live Prometheus data.
- **A real test-rerun bug**, found building the above — `_wait_for_silver_to_reflect`
  checked only key presence, so rerunning the chaos suite against an already-running
  (not freshly wiped) stack could match a previous run's stale leftover row. Fixed with
  an LSN-based freshness floor; the whole suite now passes on repeated reruns.

Also attempted since, with explicit approval (it required wiping Kafka's volume):

- **Multi-broker Kafka under live CDC load** — formed the real 3-node KRaft quorum
  (`CurrentVoters: [1,2,3]`, confirmed) and ran the chaos suite against it. 3/5 tests
  passed, then broker 1 restarted on its own with an empty metadata log ~5 minutes in
  (likely memory pressure from 3 Kafka JVMs plus the rest of the stack on this
  machine's fixed allocation), and separately surfaced that `cdc.ops.orders` is RF=1
  regardless of broker count (the connector's own topic-creation setting doesn't
  inherit the cluster's RF-3 default) — so the profile's resilience never actually
  covered this topic. The single-broker default was restored and re-verified clean on
  two consecutive full chaos-suite runs afterward. Real negative result, documented
  rather than hidden or retried into a false pass — see `docs/resume-evidence.md`
  items 23-24 and `benchmarks/README.md`.

What remains genuinely open, not glossed over:

- **`order_items`/`payments`** CDC coverage — deliberately deferred per spec §3's
  explicit permission to start narrow; `orders`-only correctness is what's demonstrated.
  This is the one item left *deferred by choice*, not left incomplete.
- **Same-microbatch dedup** (spec row 3) and **export-commit-then-failure** (spec row
  12) — both implemented and reasoned through, neither isolated with a dedicated forced
  test. See `docs/test-matrix.md` rows 3 and 12, and `docs/resume-evidence.md`'s "Known
  limitations."
