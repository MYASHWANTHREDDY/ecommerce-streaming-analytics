# Resume evidence ledger — CDC upgrade

Every claim below is backed by a command that was actually run and output that was
actually inspected during this project's development — not a target, not an estimate.
`docs/implementation-plan.md` has the full phase-by-phase gap analysis this ledger
summarizes; `docs/decisions.md` has the rationale behind each design choice;
`benchmarks/README.md` has the full benchmark writeup. Environment throughout: local
Docker Desktop (8.3GB RAM / 10 CPU allocated, host has 16GB RAM / 10 CPU), zero paid
services, no cloud resources.

| # | Claim | Implementation | Verification command | Result | Date | Git rev | Status |
|---|---|---|---|---|---|---|---|
| 1 | Real PostgreSQL CDC capture (insert/update/delete) via logical replication, not polling or a mock | `sql/init/03_cdc_setup.sql`, `connectors/orders-connector.json` | `curl localhost:8083/connectors/orders-connector/status`; direct `psql` insert/update/delete against `ops.orders`, inspected via `kafka-console-consumer.sh` | Connector + task `RUNNING`; real `op: c/u/d` envelopes + tombstone observed for a real insert/update/delete/delete sequence | 2026-12-11 | `44d3159` | verified |
| 2 | Found and fixed a real Debezium decimal-encoding bug, not assumed correct | `connectors/orders-connector.json`'s `decimal.handling.mode: string` | Before: `total_amount` arrived as undecodable base64 (`"E4c="`). After fix + full connector/slot/topic reset: `total_amount: "49.99"` (exact) | Bug reproduced, fixed, re-verified | 2026-12-11 | `44d3159` | verified |
| 3 | Transactional append-only Bronze with quarantine for malformed envelopes | `streaming/stream_cdc_bronze.py` | `delta_scan('bronze_cdc')` queried directly after a real insert/update/delete/tombstone sequence | 5/5 real rows correct (`op`, `source_lsn`, `before_json`/`after_json`) | 2026-12-11 | `9a07548` | verified |
| 4 | Idempotent current-state MERGE (Silver) — no resurrection of deleted orders, no stale overwrite of newer state | `streaming/stream_cdc_silver.py`, LSN-guarded `whenMatchedUpdateAll` | Real create→update→delete sequence across 3 separate microbatches, queried via `delta_scan('silver_orders_current')` | Final state after delete: `is_deleted=true`, correct LSN, business fields correctly nulled; no resurrection | 2026-12-11 | `9a07548` | verified |
| 5 | Full reconciliation: a deterministic workload's expected outcomes match Silver's actual state, automated (not just manual spot-checks) | `workload/order_workload.py`, `tests/test_cdc_chaos.py::test_cdc_end_to_end_reconciliation` | `pytest tests/test_cdc_chaos.py -v -m chaos` | PASSED against the live stack, twice (once on original single-partition topic, once re-run after the 3-partition rebuild) | 2026-12-12 | `495244e` | verified |
| 6 | Real restart recovers without data loss or duplication | `tests/test_cdc_chaos.py::test_cdc_spark_restart_recovers_without_losing_committed_state` | `docker compose kill spark-cdc && docker compose up -d spark-cdc`, then `pytest -m chaos` | PASSED — pre- and post-restart orders both present in Silver | 2026-12-12 | `495244e` | verified |
| 7 | Measured (not assumed) restart recovery time | `benchmarks/cdc_benchmark.py`-style manual timing | Kill → restart → insert → poll Bronze for the new row | **14 seconds** from kill to the new event being correctly processed | 2026-12-12 | `495244e` | verified |
| 8 | End-to-end latency and throughput, measured | `benchmarks/cdc_benchmark.py` | `python benchmarks/cdc_benchmark.py --num-orders 50` and `--num-orders 200` | 50 orders: P50 15.11s/P95 15.12s, 0 missing. 200 orders: P50 13.89s/P95 13.96s, 0 missing. Insert throughput 969-1397/sec (Postgres side) | 2026-12-12 | `495244e` | verified |
| 9 | Kafka partitioning for the CDC topic, with per-key ordering preserved across partitions | `connectors/orders-connector.json`'s `topic.creation.default.partitions: 3` | `kafka-topics.sh --describe`; `kafka-get-offsets.sh`; `kafka-console-consumer.sh --property print.partition=true --property print.key=true` | Real topic created with 3 partitions; 20 inserts distributed 8/4/8; one order's create+2 updates all landed on the same partition (0) | 2026-12-12 | `d88f9d9` | verified |
| 10 | Incremental dbt mart recomputes only affected buckets, not a full rebuild | `dbt/models/marts/mart_order_status.sql` | Full-refresh build, then one new order inserted, then a non-`--full-refresh` build, diffed in `marts.mart_order_status` | 6 pre-existing buckets' `last_processed_lsn` byte-identical before/after; exactly 3 new buckets added for the new order | 2026-12-12 | `52c030e` | verified |
| 11 | Found and fixed a real timezone bug in the incremental mart's date bucketing | Same model, epoch-day arithmetic instead of `to_timestamp(...)::DATE` | Identical query run on host DuckDB (America/Chicago) vs. the dbt container — compared `event_date` output | Before fix: ~40 real rows disagreed on calendar date between environments. After fix: identical, deterministic | 2026-12-12 | `52c030e` | verified |
| 12 | CDC-specific Prometheus monitoring (no existing exporter covered this path) | `monitoring/cdc_exporter/cdc_exporter.py` | `curl localhost:9309/metrics`; `curl localhost:9090/api/v1/targets` | Real live values matched ground truth from direct `delta_scan`/`psql` queries; Prometheus target `up` | 2026-12-12 | `745bf75` | verified |
| 13 | Resource-aware execution: single-broker Kafka by default, 3-broker preserved as opt-in, not deleted | `docker-compose.yml` + `docker-compose.multi-broker.yml` | `kafka-metadata-quorum.sh describe --status` under both profiles | `CurrentVoters: [1]` (default) and `CurrentVoters: [1,2,3]` (multi-broker profile) both actually boot | 2026-12-11 | `12dc441` | verified |
| 14 | Zero-cost compliance: every host port bound to localhost only | `docker-compose.yml`/`docker-compose.multi-broker.yml` | `docker compose port kafka 29092` | Returns `127.0.0.1:29092`, not `0.0.0.0` | 2026-12-11 | `3336970` | verified |
| 15 | Full stack reproducible from a clean state (not just incrementally-patched state) | `sql/init/*.sql`, all `docker-compose.yml` services | `docker compose down -v`, local CDC data/checkpoint dirs cleared, `docker compose up -d` + manual connector registration, re-ran items 5/6/9/10 above | All passed again from a genuinely fresh Postgres volume + fresh Kafka topic | 2026-12-12 | `495244e` | verified |
| 16 | Operational gotcha found and documented from this project's own development, not hypothetical | `docs/runbook.md` | Recreated the scenario: wiped Kafka/Postgres without clearing local checkpoint dirs, observed Spark's `WARN KafkaMicroBatchStream` log line and a real 10-message gap in Bronze | Bug reproduced, root-caused, fixed procedurally (clear checkpoints+data together), re-verified clean | 2026-12-12 | `ed4642e` | verified |

## Known limitations (not silently omitted)

- **Forced out-of-order replay** (re-delivering an already-applied, lower-LSN change in
  its own later microbatch) is not directly forced in an automated test — the LSN-guard
  condition's correctness is verified by code review and by the real cross-batch
  create/update/delete sequence in item 4, but that sequence happened to process in
  LSN order across batches, same as any real Debezium stream would. A test that
  deliberately re-injects a stale event out of order would need to bypass Debezium
  entirely (hand-craft a Kafka message), which wasn't built.
- **`order_items`/`payments`** operational tables are deferred (see
  `docs/decisions.md`) — only `ops.orders` has CDC coverage.
- **Multi-broker Kafka under live CDC load** — the 3-broker profile was verified to
  boot (item 13) but no CDC benchmark or chaos test was run against it specifically;
  all CDC benchmarks/tests ran under the single-broker default.
- **No Grafana panel** for the new `cdc` Prometheus job — metrics are scraped and
  queryable (item 12) but no dashboard panel was built for them.
- **Sustained high-volume throughput** (thousands of orders/sec sustained over minutes)
  was not benchmarked — see `benchmarks/README.md`'s "What's not benchmarked here."
- **`silver_order_events`** as a separate typed table was deliberately not built;
  `bronze_cdc` serves that role directly (see `docs/decisions.md`).
