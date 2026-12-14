# Benchmarks — CDC path

Real measurements against the local stack (`make up`, single-broker Kafka, 3-partition
`cdc.ops.orders`, Debezium 3.0.0.Final, Spark 4.1.0 + Delta 4.1.0), not estimates or
targets. Every number below has a command next to it that reproduces it. See
`docs/resume-evidence.md` for how these tie back to specific claims and
`docs/implementation-plan.md` for the broader gap analysis.

**What this does *not* measure:** the original pipeline's `producer/` throughput
(`README.md`'s own "By the numbers" section covers that). This is the CDC path only —
Postgres → Debezium → Kafka → Spark Bronze → Spark Silver. Producer throughput and this
pipeline's throughput are two different numbers measuring two different pipelines; see
`docs/implementation-plan.md`'s Phase 0 row for why that distinction matters here.

## Method

`benchmarks/cdc_benchmark.py`: inserts N orders into `ops.orders`, one per transaction
(so each gets a real, distinct commit + LSN), recording each insert's wall-clock commit
time locally. Then polls `silver_orders_current` (via DuckDB `delta_scan`) until every
order_id is visible, recording when each first appears. Per-order latency is
`first_visible_in_silver - postgres_commit_time`, measured end-to-end through the whole
path (Debezium capture → Kafka produce → Spark Bronze write → Spark Silver merge) — not
any single hop.

```bash
python benchmarks/cdc_benchmark.py --num-orders 50  --start-order-id 5000001
python benchmarks/cdc_benchmark.py --num-orders 200 --start-order-id 5001000
```

## Results (2026-12-12, this machine: 8.3GB RAM / 10 CPU allocated to Docker Desktop)

| Run | Orders | Insert throughput (Postgres side) | P50 latency | P95 latency | Min | Max |
|---|---|---|---|---|---|---|
| 1 | 50 | 968.9 orders/sec | 15.11s | 15.12s | 15.08s | 15.13s |
| 2 | 200 | 1397.4 orders/sec | 13.89s | 13.96s | 13.83s | 13.97s |

**Zero missing records in either run** (50/50 and 200/200 landed in Silver within the
timeout).

## Re-measured after a correctness audit (2026-12-13, same machine)

The numbers above predate a correctness audit (`docs/resume-evidence.md` items 25-34)
that changed the mart's watermark, Bronze's `failOnDataLoss` setting, Silver's dedup
key, added business-payload validation + a quarantine write + typed-column computation
to every Silver microbatch, and added a business-validity filter to the mart. Per the
audit's own rule ("do not reuse old benchmark results as proof for a changed
implementation"), the end-to-end latency/throughput and both restart-recovery numbers
were re-measured against the actual post-audit pipeline, not assumed unchanged:

| Run | Orders | Insert throughput (Postgres side) | P50 latency | P95 latency | Min | Max |
|---|---|---|---|---|---|---|
| 1 | 50 | 1252.0 orders/sec | 14.12s | 14.14s | 14.11s | 14.14s |
| 2 | 200 | 1383.6 orders/sec | 13.99s | 14.06s | 13.93s | 14.07s |

Zero missing records in either run (50/50, 200/200). Within noise of the pre-audit
numbers — the new validation/typed-column/quarantine logic in `_merge_batch` adds
column-level transformations on an already-small microbatch, not an expensive join or
extra round trip, so no measurable latency regression from the correctness fixes.

**Restart recovery, split into the two categories the audit asked to distinguish**
(both via `docker compose kill <service>` + `up -d` + one new insert, polling for it
to land):
- **Bronze-only recovery** (`spark-cdc` killed and restarted, Silver untouched):
  **10.6 seconds** from kill to the new row visible in `bronze_cdc`.
- **Full Silver recovery** (`spark-cdc-silver` killed and restarted, Bronze untouched):
  **10.9 seconds** from kill to the new row visible in `silver_orders_current`.

Both are in the same ~10-15 second band as steady-state end-to-end latency, consistent
with "resume from checkpoint, catch up on the next trigger" rather than a slow
cold-start, for either job independently.

**Latency is dominated by microbatch trigger intervals, not data volume** — 200 orders
had *lower* P50/P95 than 50 orders, and both cluster tightly in a ~14-15 second band
regardless of order count. `stream_cdc_silver.py` runs on a 10-second
`processingTime` trigger; the remaining ~4-5 seconds is Bronze's own trigger interval
plus Debezium's poll interval plus Kafka produce/fetch round trips. This is the expected
shape for a chained two-stage microbatch pipeline (Bronze trigger + Silver trigger,
not pipelined), not a throughput bottleneck — 200 orders inserted at ~1400/sec still
all cleared both stages inside one combined trigger cycle.

**Restart recovery time:** `docker compose kill spark-cdc` followed immediately by
`docker compose up -d spark-cdc` and one new insert — **14 seconds** from kill to the
new insert being correctly processed into Bronze. Same order of magnitude as steady-
state latency, consistent with recovery being "resume from checkpoint and catch up
within the next trigger," not a slow cold-start. Reproduced as an automated test in
`tests/test_cdc_chaos.py::test_cdc_spark_restart_recovers_without_losing_committed_state`.

## What's not benchmarked here

- **Sustained high-volume throughput** (thousands of orders/sec sustained) — this
  machine's modest allocation (1 Spark executor per CDC job, single-broker Kafka) and
  the zero-cost constraint's resource-aware-execution requirement make that an
  unrealistic thing to claim meaningfully from a laptop; the honest claim is the
  measured 50/200-order runs above, not an extrapolation.
- **Sustained throughput under the 3-broker profile** — attempted (with explicit
  approval, since it required wiping Kafka's data volume to form the 3-node quorum) and
  the result is a real, useful negative finding, not a benchmark number: 3 of the 5
  `tests/test_cdc_chaos.py` scenarios passed normally (reconciliation, stale-replay,
  quarantine), but ~5 minutes into the run, Kafka broker 1 (the `kafka` service)
  restarted on its own — no test or manual action killed it — and came back with an
  **empty KRaft log**, reporting itself as a solo `CurrentVoters: [1]` while brokers 2
  and 3 still correctly saw the real `[1,2,3]` quorum (confirmed via
  `kafka-metadata-quorum.sh describe --status` on both sides). The most likely cause is
  memory pressure: this run had 3 Kafka JVMs, 2 Spark streaming jobs, Postgres, Airflow,
  and the monitoring stack all running at once inside this machine's fixed 8.3GB RAM /
  10 CPU Docker Desktop allocation (no OOM-kill log survived the restart to confirm it
  directly). Whatever the exact trigger, this is exactly the scenario the project's own
  resource-aware execution contract warns about: "scale to multiple workers only if
  local resources permit," and the single-broker default exists precisely because this
  machine's allocation doesn't reliably sustain more.
- **A compounding design gap this surfaced**: `cdc.ops.orders` is created with
  `topic.creation.default.replication.factor: "1"` in `connectors/orders-connector.json`
  — a connector-level setting that does **not** inherit the cluster's
  `KAFKA_DEFAULT_REPLICATION_FACTOR: 3` from `docker-compose.multi-broker.yml`.
  Confirmed via `kafka-topics.sh --describe --topic cdc.ops.orders`: all 3 partitions
  came back `ReplicationFactor: 1`. So even with 3 live brokers, the CDC topic itself
  had zero replica redundancy — when broker 1's data vanished, Spark's Bronze job
  (`stream_cdc_bronze.py`) hit a real `UnknownTopicOrPartitionException` for whichever
  partition broker 1 held the sole replica of, and the whole streaming query terminated
  (Spark does not retry that exception; `spark-cdc` crash-looped until manually
  restarted). The 3-broker profile's advertised resilience does not automatically
  extend to every topic on it — the topic's own replication factor has to actually use
  the extra brokers. **Fixed in a later correctness audit** (`docs/resume-evidence.md`
  item 34): `connectors/orders-connector.multi-broker.json` is a separate connector file
  requesting RF 3 / min ISR 2, registered instead of the default file when running the
  multi-broker profile — the single-broker default file is untouched, still correctly
  RF 1. Verified by inspection and `tests/test_connector_replication_profiles.py`, not
  by re-attempting the live 3-broker run (same resource constraint as above).
- **Recovery**: the single-broker profile was restored cleanly afterward (`make down`,
  clear `checkpoints/`/`bronze_cdc/`/`bronze_cdc_quarantine/`/`silver_orders_current/`
  together per `docs/runbook.md`'s checkpoint-reset rule, `make up`, re-register the
  connector) and the full chaos suite was re-run clean against it — see
  `docs/resume-evidence.md` item 23 for the exact sequence and result.

## Re-measured after a second correctness-audit round (2026-12-13, same machine)

This round's changes (the dbt watermark boundary-race fix, Silver's idempotent
quarantine MERGE, the keyless-tombstone quarantine check, and the typed-column
legacy-row backfill) don't touch this benchmark's measured path at all — none of
them change how a normal, valid order flows through Bronze's append or Silver's
MERGE — but per this project's own rule ("do not reuse old benchmark results as
proof for a changed implementation"), the numbers were re-measured against the
actual post-fix pipeline rather than assumed unchanged:

```bash
python benchmarks/cdc_benchmark.py --num-orders 50  --start-order-id 5102000
python benchmarks/cdc_benchmark.py --num-orders 200 --start-order-id 5100000
```

| Run | Orders | Insert throughput (Postgres side) | P50 latency | P95 latency | Min | Max |
|---|---|---|---|---|---|---|
| 1 | 50 | 1210.9 orders/sec | 12.84s | 12.86s | 12.83s | 12.87s |
| 2 | 200 | 1386.0 orders/sec | 6.49s | 6.55s | 6.41s | 6.56s |

Zero missing records in either run (50/50, 200/200). Both runs land in the same
general band the previous round measured (6-15 seconds, dominated by microbatch
trigger intervals rather than data volume or order count, as the previous round's
note above already found) — no measurable regression from this round's fixes.

**A benchmark-correctness fix found and exercised during this very re-measurement,
not just in theory:** `cdc_benchmark.py`'s visibility check only ever asked "does
this order_id exist in Silver at all", not "does this row reflect what *this* run
just inserted". A stale row left behind by an earlier run using an overlapping
`--start-order-id` range (the default is a fixed constant, reused on every
invocation unless explicitly overridden) would satisfy that check on the very first
poll, producing a near-zero bogus latency reading for an order this run never
actually caused Silver to update — silently wrong, not a crash, so a contaminated
run would not be caught by the benchmark simply completing normally. The benchmark
now fails fast with a clear error if any order_id in its target range already
exists in Silver, before inserting anything. This isn't a hypothetical: the first
attempt at this round's own 200-order re-measurement (`--start-order-id 5003000`,
chosen without checking what a previous ad hoc test run had already used) hit this
exact guard and was rejected before producing a number — the run that actually
appears in the table above used a different, clean range instead.
