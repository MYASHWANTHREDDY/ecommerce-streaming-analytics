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
- **Multi-broker Kafka failure scenarios** (killing a broker mid-stream) — only
  exercised under the single-broker default. `docker-compose.multi-broker.yml` restores
  the original 3-broker topology and was verified to boot correctly
  (`docs/implementation-plan.md`'s Phase 0 row) but a live broker-kill benchmark under
  that profile wasn't run.
