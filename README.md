# Streaming E-Commerce Analytics Pipeline

[![CI](https://github.com/MYASHWANTHREDDY/ecommerce-streaming-analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/MYASHWANTHREDDY/ecommerce-streaming-analytics/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/github/license/MYASHWANTHREDDY/ecommerce-streaming-analytics)](LICENSE)
[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-blue)](requirements.txt)
[![Docker Compose](https://img.shields.io/badge/docker-compose-2496ED?logo=docker&logoColor=white)](docker-compose.yml)

A real-time event pipeline for e-commerce order analytics — Kafka + Avro/Schema Registry, Spark Structured Streaming, Airflow, dbt, Great Expectations, Prometheus/Grafana, a BigQuery export, and a Streamlit dashboard, all wired together with Docker Compose. Alongside it, a second pipeline does real PostgreSQL change data capture via Debezium — see [Transactional CDC upgrade](#transactional-cdc-upgrade).

**Hosted demo:** https://ecommerce-streaming-analytics.streamlit.app/ (static snapshot, synced periodically from the real pipeline — see [Hosted dashboard](#hosted-dashboard) below)

<details>
<summary><strong>Contents</strong></summary>

- [Quick Start](#quick-start)
- [Architecture](#architecture)
- [Transactional CDC upgrade](#transactional-cdc-upgrade)
- [Why these tools](#why-these-tools)
- [Tech Stack](#tech-stack)
- [Key Features](#key-features)
- [Getting Started](#getting-started)
- [Testing](#testing)
- [Hosted dashboard](#hosted-dashboard)
- [Dataset](#dataset)
- [By the numbers](#by-the-numbers)
- [Limitations](#limitations)
- [Production Readiness Roadmap](#production-readiness-roadmap)

</details>

## Quick Start

```bash
# Terminal 1: start everything
make up

# Terminal 2: stream order events
make produce

# Terminal 3: dashboard
make demo
```

Visit `http://localhost:8501` to watch order metrics update in real time.

![Live dashboard demo](docs/dashboard-demo.gif)

## Architecture

![Architecture diagram](docs/architecture.svg)

<details>
<summary>Text version</summary>

```
[Producer] --schema--> [Schema Registry]
    |             \
    v              \--(delayed order_shipped, separate topic)
[Kafka: orders (Avro), 1 broker by default / 3 under the multi-broker profile] --> [Spark Structured Streaming] --> [Bronze Parquet] + [Postgres: live_order_metrics]
                                      |         \
                                      v          \--(stream-stream join)--> [Bronze Fulfillment Parquet]
                          [Kafka: orders_dlq] (bad records + reason)

[Airflow: batch_quality_marts (@hourly)] -> [Great Expectations] -> [dbt/DuckDB] -> [Postgres: marts.*]
[Airflow: export_to_bigquery (@hourly)]  -> reads marts.* -> [GCS Parquet] -> [BigQuery]

[kafka-exporter + Spark metrics + lag-reporter] -> [Prometheus] -> [Grafana]

[Postgres] -> [Streamlit: local dashboard]
[Postgres] --sync_to_cloud_demo.py (manual)--> [Neon Postgres] -> [Streamlit Community Cloud, hosted]
```

</details>

**Speed layer:** Spark reads Avro-encoded events from Kafka continuously, computes 1-minute windowed metrics (order count, revenue by region/channel), and writes them into `live_order_metrics` in Postgres. A second `order_shipped` stream arrives on its own topic a few seconds after each order, and Spark joins the two on the placed event's `event_id` to compute fulfillment time from the actual message timestamps.

**Batch layer:** An hourly Airflow DAG validates the newest bronze partition with Great Expectations, then rebuilds the gold marts with dbt (5 models running on DuckDB against the full bronze history). A second hourly DAG exports those same marts to GCS and loads them into BigQuery.

**Monitoring:** Prometheus scrapes Kafka topic/offset metrics (via `kafka-exporter`), a real consumer-group lag signal (via `lag-reporter`), and Spark's per-executor JVM/task stats, visualized in a Grafana dashboard.

**Serving layer:** A Streamlit dashboard — a Live tab reading the speed layer, an Analytics tab reading the batch layer — running locally against the real pipeline, or hosted on Streamlit Community Cloud against a periodically-synced snapshot.

## Transactional CDC upgrade

A second, independent pipeline added alongside the one above: real PostgreSQL change
data capture via Debezium, not a replayed CSV. `ops.orders` → Debezium (logical
replication) → Kafka (3 partitions, keyed by `order_id`) → Spark Bronze (append-only
Delta) → Spark Silver (idempotent, LSN-guarded `MERGE` into a current-state table) →
an incremental dbt mart that recomputes only the buckets new events actually touch.

| Doc | What's in it |
|---|---|
| [docs/architecture.md](docs/architecture.md) | Full CDC architecture + diagram |
| [docs/implementation-plan.md](docs/implementation-plan.md) | Gap analysis against the upgrade spec, phase by phase |
| [docs/test-matrix.md](docs/test-matrix.md) | All 14 scenarios from the spec's correctness/failure test table, each mapped to real evidence |
| [docs/resume-evidence.md](docs/resume-evidence.md) | Every verified claim, with the command that verified it (24 entries) |
| [docs/decisions.md](docs/decisions.md) | Design tradeoffs and why |
| [docs/runbook.md](docs/runbook.md) | Operating it — startup, resets, the checkpoint/topic-recreation gotcha found the hard way |
| [benchmarks/README.md](benchmarks/README.md) | Real measured latency/throughput/recovery-time, not targets |

Quick check it's real, not simulated:
```bash
docker compose exec postgres psql -U pipeline -d analytics -c "UPDATE ops.orders SET order_status='shipped' WHERE order_id=1;"
curl localhost:9309/metrics   # cdc_silver_orders_current_rows, cdc_pipeline_progress_lsn, etc.
```

Or watch it in Grafana: `http://localhost:3000` (admin/admin) → **CDC Overview** dashboard (connector status, Bronze/Silver/quarantine row counts, pipeline LSN) alongside the original pipeline's **Pipeline Overview** dashboard.

**CDC in action:**

![CDC Overview dashboard](docs/cdc-dashboard-screenshot.png)

## Why these tools

- **Kafka in KRaft mode** as the ingestion buffer — decouples the producer's pace from whatever's consuming it, gives durable replay, and makes a dead-letter pattern natural (bad records get their own topic instead of being dropped). `make up` runs a single broker by default (RF 1) to keep the laptop resource footprint down now that the stack also runs Debezium/CDC services alongside it; `docker compose -f docker-compose.yml -f docker-compose.multi-broker.yml up -d` restores the original 3-broker cluster (RF 3 / min ISR 2), which tolerates a broker dying without losing data or blocking writes — tested by actually killing a broker mid-stream and watching writes keep going through. The single-broker default cannot and does not claim that resilience property; only the multi-broker profile does.
- **Avro + Schema Registry, not raw JSON** — the primary `orders` topic carries a registered schema, so a producer sending a malformed record (missing a required field, wrong type) gets rejected client-side before it ever reaches Kafka, instead of quietly polluting the topic. That does mean a schema can't catch everything — negative prices, absurd values, or a ship date before the order date are all schema-valid but still wrong, so Spark still runs its own semantic checks on top.
- **Spark Structured Streaming** for the speed layer — native Kafka source/sink, and checkpoint-based recovery means killing the Spark container and bringing it back resumes from the last committed offset instead of reprocessing or losing data.
- **Airflow 2.x with `LocalExecutor`, not Airflow 3** — Airflow 3's `LocalExecutor` needs an api-server, scheduler, dag-processor, and triggerer all running at once, which felt like a lot of extra containers for what's really just two hourly DAGs.
- **dbt on DuckDB for the gold marts**, not raw DuckDB scripts — the batch layer just needs SQL over a Parquet lake, and dbt gives that SQL actual schema tests (`not_null`, `unique`) instead of trusting it silently. DuckDB reads the bronze files directly and writes into Postgres through its own `postgres` extension, no second JVM job required.
- **Two-tier data quality** — Spark's in-stream checks (schema, ranges, cross-field consistency) are fast but only see one record at a time. Great Expectations re-checks the newest bronze partition with business-rule checks (valid categories, date ordering, freshness) as a second, independent gate. The gold marts, by contrast, rebuild from the full bronze history every run.
- **A speed layer *and* a batch layer**, instead of one streaming-only pipeline — the speed layer optimizes for freshness (seconds-old numbers), the batch layer for richer aggregates that don't need to be real-time.
- **A stream-stream join for fulfillment time**, not a column subtraction — `order_shipped` is a separate event on its own topic, arriving a few seconds after the matching `order_placed`, and Spark correlates the two on the placed event's `event_id` (not `order_id`, which repeats every replay cycle under `LOOP=true` and would let the join match records from different cycles). The dataset's static `order_date`/`ship_date` columns never factor into it.
- **Prometheus + Grafana** for the operational side of things — throughput, topic offsets, and consumer lag are all observable this way. The lag part needed a small workaround: Structured Streaming's Kafka source never joins a real consumer group, so there was nothing for `kafka-exporter` to report against. Rather than set `kafka.group.id` directly on the production stream (Spark's own docs call that risky for a running pipeline), a separate service just republishes the offset Spark's own checkpoint already recorded as a consumer-group commit, purely for monitoring.
- **BigQuery as a second sink for the marts** — the same lake-then-warehouse pattern a lot of real analytics stacks use, and a reason to touch Airflow's Google provider operators instead of hand-rolling API calls.
- **Docker Compose** for the whole stack — one command to bring everything up or down.

## Tech Stack

- **Ingestion:** Apache Kafka 3.8.0, single-broker KRaft by default (no ZooKeeper), 3-broker KRaft cluster under the `docker-compose.multi-broker.yml` profile, + Confluent Schema Registry, Avro
- **Streaming:** Apache Spark Structured Streaming
- **Orchestration:** Apache Airflow (LocalExecutor), 2 hourly DAGs
- **Transformation:** dbt (dbt-duckdb)
- **Data Quality:** Great Expectations
- **Storage:** PostgreSQL 16 + Parquet (bronze layer); Delta Lake (CDC bronze/silver, see [Transactional CDC upgrade](#transactional-cdc-upgrade))
- **CDC:** Debezium (Kafka Connect, PostgreSQL logical replication)
- **Cloud:** GCP (GCS + BigQuery export), Neon Postgres (hosted dashboard snapshot)
- **Monitoring:** Prometheus + Grafana
- **CI:** GitHub Actions
- **Dashboard:** Streamlit, deployed on Streamlit Community Cloud
- **Containers:** Docker Compose
- **Language:** Python 3.10+

## Key Features

1. Producer replays a dataset as Avro-encoded events into Kafka at a configurable rate, deliberately corrupting ~2% of records across 5 distinct failure modes to exercise the quality checks downstream.
2. Schema Registry rejects structurally invalid records (missing/wrong-typed fields) at serialize time; Spark separately catches the corruption Avro can't — negative values, absurd magnitudes, cross-field inconsistencies, bad date ordering — and routes it to a dead-letter topic tagged with the specific reason.
3. A separate `order_shipped` event arrives on its own topic a few seconds after each order; Spark's stream-stream join computes fulfillment time from the two timestamps.
4. 1-minute windowed aggregations by region and sales channel, written to Postgres.
5. Hourly Great Expectations validation before rebuilding the gold marts with dbt.
6. dbt-based analytics: fulfillment time, profit margins, regional sales, top items, channel performance — 5 models, 19 schema tests.
7. A second hourly DAG exports the same marts to GCS and BigQuery.
8. Prometheus + Grafana for live throughput and consumer-lag visibility.
9. Live dashboard, auto-refreshing every 5 seconds, plus a hosted static-snapshot version.

## Getting Started

### Prerequisites

- Docker Desktop
- Python 3.10+
- At least 8GB allocated to Docker Desktop — the stack now runs two Spark jobs plus Debezium Connect alongside everything else; this was tested against an 8.3GB/10-CPU allocation (see [Limitations](#limitations) for what that allocation couldn't sustain under the opt-in multi-broker profile)

### Setup

1. Clone the repo.
2. Grab the dataset (a 1k-row sample is already committed for quick testing; the full version is optional):
   ```bash
   # https://excelbianalytics.com/wp/downloads-18-sample-csv-files-data-sets-for-testing-sales/
   # unzip and place at data/dataset.csv
   ```
3. Install dependencies:
   ```bash
   python -m venv .venv
   .venv\Scripts\activate   # or `source .venv/bin/activate` on Mac/Linux
   pip install -r requirements.txt
   cp .env.example .env
   ```
4. `make up`, then `make produce` in another terminal, then `make demo` in a third.

Cloud pieces (BigQuery export, hosted dashboard) are optional and need your own GCP/Neon/Streamlit accounts — see [docs/gcp-setup.md](docs/gcp-setup.md) and [docs/hosting-setup.md](docs/hosting-setup.md) for exact setup steps if you want those running too. Everything else works fully offline.

### Verify it's working

```bash
docker compose ps
```

Watch events flow through Kafka (binary Avro, not readable JSON — pipe through `kafka-avro-console-consumer` against `localhost:8081` if you want it decoded):
```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orders --from-beginning --max-messages 20
```

Check the live aggregates:
```bash
psql -h localhost -p 5433 -U pipeline -d analytics -c "SELECT * FROM live_order_metrics ORDER BY window_start DESC LIMIT 10;"
```

Check bronze output:
```bash
ls bronze/
```

Watch the dead-letter queue:
```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic orders_dlq --from-beginning --max-messages 20
```

Dashboard: `http://localhost:8501` — Live tab should update every 5s, Analytics tab should show all 5 gold marts (trigger the DAG manually with `docker compose exec airflow-scheduler airflow dags trigger batch_quality_marts` if you don't want to wait for the hourly schedule).

Grafana: `http://localhost:3000` (admin/admin) — Message Throughput and Consumer Lag by Group panels both move while `make produce` runs; killing the `spark` container mid-stream and watching lag climb then recover is a nice visual companion to `make chaos-test`.

Check the Kafka cluster is healthy:
```bash
docker compose exec kafka /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
```

## Testing

- `make test` — 69 unit tests: the producer's event/corruption logic, the Avro serializer's rejection behavior, the CDC workload generator's determinism, and (from two later correctness audits, see [docs/resume-evidence.md](docs/resume-evidence.md) items 25-41) deterministic regression guards for the mart's date-bucketing, watermark, and boundary-race logic, Bronze's fail-fast setting, Silver's business-payload validation, typed schema (including the legacy-row backfill), and quarantine idempotency, the mart's business-validity filter, the test suite's own stale-result/duplicate-key safety nets, and the per-profile Kafka replication config. No Docker needed, runs in a few seconds.
- `make chaos-test` — kills the Spark container mid-stream and confirms it resumes from checkpoint with no data loss or duplicate processing, then re-runs the gold-marts build twice to check idempotence. Needs `make up` first; both tests together take under 6 minutes, most of it built-in waiting for 1-minute windows to close.
- `pytest tests/test_cdc_chaos.py -v -m chaos` — 11 real integration tests against the live stack: end-to-end reconciliation (a deterministic workload's expected outcomes vs. Silver's actual state), a hand-crafted stale-replay event rejected without resurrecting a deleted order, multiple real updates to the same order fired back-to-back and collapsed to the correct final state, a malformed envelope correctly quarantined without blocking healthy events behind it, a keyless/no-value Kafka message correctly quarantined instead of silently vanishing, a hand-crafted *business-invalid* payload (bad status/currency/amount/timestamp) correctly quarantined by Silver without corrupting the mart, both a `debezium-connect` and a `spark-cdc` kill/restart with no data loss, a simulated progress-table-corruption recovery that doesn't double-count, a simulated mart-publish-left-empty recovery, and incremental-vs-`--full-refresh` equivalence. Needs `make up` plus the CDC connector registered (see [docs/runbook.md](docs/runbook.md)); all 11 pass in a few minutes and are safe to rerun back-to-back against an already-running stack.
- GitHub Actions runs the unit test suite plus a `docker compose config` validation on every push.

## Hosted dashboard

The [hosted version](https://ecommerce-streaming-analytics.streamlit.app/) is a static snapshot, not a live connection — there's no way to run Kafka/Spark/Airflow behind a free static host. `scripts/sync_to_cloud_demo.py` pushes the last 24h of `live_order_metrics` plus all 5 marts tables to a small Neon Postgres instance whenever I want to refresh the public snapshot. The dashboard code is identical either way; it just tries `st.secrets` before falling back to `.env`, and shows a caption on the hosted version so it's clear what you're looking at.

## Dataset

E-commerce transactions from [ExcelBI Analytics](https://excelbianalytics.com/wp/downloads-18-sample-csv-files-data-sets-for-testing-sales/) — region, country, item type, sales channel, priority, units/pricing, order and ship dates. The dataset's own order/ship dates are static and only used for the order details themselves; fulfillment time is computed separately from real streaming event timestamps (see Architecture above), not from these columns.

The producer converts rows into Avro events with fresh timestamps and deliberately corrupts ~2% of them across 5 variants: negative numeric values, bad date ordering, a corrupted wire-format header, absurd-magnitude values, and a revenue/quantity mismatch that no single-field check can catch. Three more variants that existed before the Avro migration (missing field, null field, wrong type) are now structurally impossible — the schema rejects them before they can be serialized at all, which is really the point of having one.

## By the numbers

Measured directly against this repo, not estimated:

- **~4,500-5,000 events/sec** sustained from a single producer process against local Kafka, uncapped rate.
- **69 unit tests** in a few seconds, **2 integration/chaos tests** (restart-recovery + idempotence) in under 6 minutes, plus **11 CDC integration/chaos tests** (reconciliation, stale-replay rejection, same-key multi-update collapse, structural + business-content + keyless-tombstone quarantine, connector restart, Spark restart, progress-table-corruption self-healing, mart-publish-recovery, incremental-vs-full-refresh equivalence) — all currently green, and the CDC suite is verified safe to rerun back-to-back against an already-running stack.
- **5 dbt models, 19 schema tests**, rebuilding 5 gold marts from full bronze history every run.
- **5 corruption variants**, each landing in the dead-letter topic tagged with its own reason — confirmed by consuming the DLQ directly and tallying reasons against what the producer actually sent.
- CI green on every push, consistently finishing in under 35 seconds.
- **3-broker Kafka cluster survives a broker kill** (under the multi-broker profile, not the single-broker default) — kept producing through a live `kafka-3` outage with zero failed writes (min ISR 2 of 3), confirmed via `kafka-metadata-quorum.sh`.
- **Fulfillment time is a real measurement, not a placeholder**: a test batch with an 8-12 second ship delay produced `fulfillment_seconds` values landing cleanly in `[8, 12]` in the gold mart, checked by querying `marts.fulfillment_time` directly.
- **CDC end-to-end latency (Postgres commit → visible in Silver)**: P50 ~6-13s across two real runs (50 and 200 orders) in the most recent re-measurement, zero missing records in either, re-measured again after a second correctness audit fixed the mart's watermark boundary race and Silver's quarantine idempotency — no measurable regression from those fixes — full writeup, history across both audits, and reproduction commands in [benchmarks/README.md](benchmarks/README.md).
- **CDC restart recovery, measured separately for each stage**: ~11 seconds from `docker compose kill spark-cdc` (Bronze) to the next real event landing in Bronze; ~11 seconds from killing `spark-cdc-silver` to the next event landing in Silver — not an assumption, and not a single conflated number.
- **CDC topic partitioning verified, not just configured**: 3 partitions, keys (`order_id`) distributed across all of them, and one order's full create→update→update sequence confirmed to stay on a single partition (ordering preserved).
- **CDC initial snapshot verified against real existing data**: 251/251 pre-existing `ops.orders` rows matched a source cut exactly, field-for-field, after a fresh connector resnapshot — in both Bronze and Silver.
- **CDC quarantine path verified, not just implemented**: a hand-crafted malformed envelope was actually routed to `bronze_cdc_quarantine` with the right reason, and a healthy event sent right behind it still processed normally.
- **12 of the upgrade spec's 14 correctness/failure test scenarios verified** with real, reproducible evidence; 1 is not applicable to this design (documented why), and 1 is a narrowed mixed case (the race it originally flagged is now fixed and forced live; a differently-timed mid-build crash is still argued, not forced) — see [docs/test-matrix.md](docs/test-matrix.md) for the row-by-row breakdown.

## Limitations

- Kafka's own data (topics) has no fault tolerance below the broker level in the default single-broker mode, and even under the multi-broker profile (3 brokers survive one node dying) there's still a single Postgres, single Schema Registry, etc. This is a resilience demo at the Kafka layer specifically, under the multi-broker profile, not a fully HA stack and not the default.
- Spark's built-in Prometheus servlet only exposes per-executor JVM/task stats, not structured-streaming query metrics (batch latency, rows/sec) — those exist internally but aren't on any Prometheus-format path without a custom metrics sink.
- The consumer-lag metric is a real signal but an indirect one: `lag-reporter` republishes the offset Spark's own checkpoint already committed, rather than Spark itself participating in a consumer group. It accurately reflects how far behind Spark's bronze sink is, but it's reading that state secondhand, not observing consumption directly.
- The dead-letter sink is at-least-once, not exactly-once — fine since it's a diagnostic side channel, not the primary data path.
- A non-Spark reader of `bronze/` (dbt/DuckDB) can see uncommitted files if Spark shuts down ungracefully, since only Spark's own metadata log tracks what's actually committed. Ran into this a couple of times while testing restarts and worked around it, but it's not fixed at the architecture level.
- Single Postgres instance, no replication.
- Dev-grade secrets — plaintext `.env`, Airflow's default `admin`/`admin` login. Fine locally, not how this would run in production.
- No dashboard auth. The hosted version is read-only and shows non-sensitive demo data, so this hasn't mattered in practice.
- Single-node Spark — demonstrates the Structured Streaming API correctly, not distributed scale.
- The hosted dashboard's snapshot only updates when I manually run the sync script — there's no scheduled job for it, on purpose.
- CDC path: only `ops.orders` has replication set up (`order_items`/`payments` deferred, see [docs/decisions.md](docs/decisions.md)) — deliberately, per the spec's own permission to start narrow, not an oversight.
- Mart publication to Postgres (`DELETE`+`INSERT` in a project-level post-hook) is not transactional across the two statements — a genuinely atomic swap was built and verified to work in isolation, but dbt-duckdb's own hook-execution wrapping breaks it when actually invoked from a real post-hook, so this wasn't fixable without a larger architectural change out of this audit's scope. What is demonstrated live is reliable recovery, not atomicity: a crash leaving the live table completely empty does not strand it empty — the next normal run fully republishes every row. See [docs/decisions.md](docs/decisions.md)'s "Marts have no cross-statement transactional atomicity" section.
- One CDC scenario remains a narrowed, not fully closed, gap: `mart_order_status`'s watermark boundary race (the model's SELECT and the post-hook's progress-advance disagreeing on what was actually processed) is now fixed and forced live by a dedicated test, but a differently-timed crash — mid-build, after the SELECT but before the post-hook runs at all — is still only argued from the fix's own idempotency, not forced by an actual process kill. See [docs/test-matrix.md](docs/test-matrix.md) row 12.
- Multi-broker Kafka under live CDC load was attempted, not just left aside: the real 3-node quorum was formed and the chaos suite run against it. 3 of 5 tests passed, then a broker restarted on its own with an empty metadata log about 5 minutes in — most likely memory pressure from running 3 Kafka JVMs plus the rest of the stack on a fixed 8.3GB/10-CPU allocation. This also surfaced that `cdc.ops.orders` was replication-factor 1 regardless of broker count, so the 3-broker profile's resilience never actually covered that topic — **fixed in a later correctness audit** via a separate `connectors/orders-connector.multi-broker.json` (RF 3 / min ISR 2), verified by inspection and a unit test, not by re-running the live 3-broker profile (same resource constraint). Reported as a real finding, not retried into a false pass — see [benchmarks/README.md](benchmarks/README.md). The single-broker default was restored and re-verified clean afterward.
- Sustained high-volume CDC throughput wasn't benchmarked, only the measured 50/200-order runs above.
- The CDC section has a dashboard screenshot but no demo GIF yet, unlike the original pipeline's `dashboard-demo.gif` — the screenshot was taken during a quiet moment (no traffic in flight), so there was nothing worth recording yet. Will add one from a run with live traffic.

## Production Readiness Roadmap

The current architecture covers the core streaming, batch, and quality layers end to end.
Taking it further into production would mean:

- Multiple Kafka partitions for `orders`, to exercise partition-level parallelism instead of running everything through a single partition
- A producer `acks=all` strategy, explicitly configured and tested under concurrent load rather than relying on the client default and a single-producer kill test
- A dedicated Spark metrics sink so structured-streaming query metrics (batch latency, rows/sec) show up in Prometheus/Grafana directly, instead of only being visible via `/metrics/json/`

## License

[MIT](LICENSE)
