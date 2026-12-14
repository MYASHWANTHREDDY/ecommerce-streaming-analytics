"""Real benchmark for the CDC path: Postgres commit -> Silver current-state visibility.

Not a load generator for its own sake -- measures what the spec's benchmark protocol
asks for: end-to-end latency (P50/P95) and sustained throughput, against the real local
stack (no mocks). Run with the full CDC path already up (`make up` + connector
registered -- see docs/runbook.md).

Method: insert N orders one at a time (each its own transaction, so each gets its own
real LSN/commit timestamp), recording wall-clock commit time locally immediately after
each INSERT returns. Poll silver_orders_current until every order_id is visible,
recording the wall-clock time each one first appears. Per-order latency is
(first-visible-in-silver - commit-time). This measures the full Postgres -> Debezium ->
Kafka -> Spark Bronze -> Spark Silver path, not any single hop in isolation.
"""
import argparse
import os
import sys
import time
from pathlib import Path

import duckdb
import psycopg2

REPO_ROOT = Path(__file__).resolve().parent.parent
SILVER_PATH = os.environ.get("SILVER_ORDERS_CURRENT_PATH_HOST", str(REPO_ROOT / "silver_orders_current"))


def _pg_conn():
    return psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST_EXTERNAL", "localhost"),
        port=os.environ.get("POSTGRES_PORT_EXTERNAL", "5433"),
        dbname=os.environ.get("POSTGRES_DB", "analytics"),
        user=os.environ.get("POSTGRES_USER", "pipeline"),
        password=os.environ.get("POSTGRES_PASSWORD", "pipeline"),
    )


def _silver_order_ids() -> set[int]:
    con = duckdb.connect()
    con.execute("INSTALL delta")
    con.execute("LOAD delta")
    rows = con.execute(f"SELECT order_id FROM delta_scan('{SILVER_PATH}')").fetchall()
    return {r[0] for r in rows}


def run(num_orders: int, start_order_id: int, poll_interval: float, timeout: float) -> None:
    # Guards against a real measurement-correctness gap: _silver_order_ids() below
    # only checks "does this order_id exist in Silver at all", not "does this row
    # reflect what THIS run is about to insert". A prior benchmark run (or any
    # other process) that used an overlapping order_id range -- the default
    # --start-order-id is a fixed constant, reused on every invocation unless
    # explicitly overridden -- could leave a stale row already present (or a
    # DELETE still in flight through Kafka/Spark, not yet reflected in Silver) at
    # the exact moment this run starts polling. That row would satisfy
    # `visible - first_visible.keys()` on the very first poll, producing a
    # near-zero latency reading for an order this run never actually caused Silver
    # to update -- a silently wrong number, not a crash, so it would not get
    # caught just by the benchmark completing normally. Failing fast here, before
    # a single row is inserted, means a contaminated range is caught as a clear
    # error instead of a quietly-too-good latency number.
    target_ids = set(range(start_order_id, start_order_id + num_orders))
    already_present = _silver_order_ids() & target_ids
    if already_present:
        raise SystemExit(
            f"{len(already_present)} order_id(s) in the requested range "
            f"[{start_order_id}, {start_order_id + num_orders}) already exist in "
            "silver_orders_current (e.g. from a previous benchmark run) -- "
            "latency measurements for those order_ids would be contaminated by "
            "stale/pre-existing data, not this run's own inserts. Pick a different "
            "--start-order-id or clean up the existing rows first."
        )

    conn = _pg_conn()
    commit_times: dict[int, float] = {}
    print(f"Inserting {num_orders} orders one at a time (own transaction each)...")
    t_start = time.monotonic()
    with conn:
        for i in range(num_orders):
            order_id = start_order_id + i
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO ops.orders (order_id, customer_id, order_status, currency, total_amount, "
                    "created_at, updated_at) VALUES (%s, %s, 'created', 'USD', 9.99, now(), now())",
                    (order_id, order_id),
                )
            conn.commit()
            commit_times[order_id] = time.monotonic()
    insert_elapsed = time.monotonic() - t_start
    conn.close()

    expected = set(commit_times.keys())
    first_visible: dict[int, float] = {}
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline and len(first_visible) < len(expected):
        now = time.monotonic()
        visible = _silver_order_ids() & expected
        for oid in visible - first_visible.keys():
            first_visible[oid] = now
        if len(first_visible) < len(expected):
            time.sleep(poll_interval)

    missing = expected - first_visible.keys()
    latencies = sorted(first_visible[oid] - commit_times[oid] for oid in first_visible)

    print()
    print(f"Insert throughput: {num_orders / insert_elapsed:.1f} orders/sec (producer side, Postgres inserts only)")
    print(f"Orders visible in Silver within {timeout}s timeout: {len(first_visible)}/{num_orders}")
    if missing:
        print(f"MISSING (never appeared): {sorted(missing)}")
    if latencies:
        def pct(p):
            idx = min(len(latencies) - 1, int(len(latencies) * p))
            return latencies[idx]

        print(f"End-to-end latency (Postgres commit -> visible in Silver), seconds:")
        print(f"  P50: {pct(0.50):.2f}  P95: {pct(0.95):.2f}  max: {latencies[-1]:.2f}  min: {latencies[0]:.2f}")
        print(f"  (poll granularity: {poll_interval}s -- true latency may be up to that much lower)")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--num-orders", type=int, default=50)
    parser.add_argument("--start-order-id", type=int, default=5_000_001)
    parser.add_argument("--poll-interval", type=float, default=1.0)
    parser.add_argument("--timeout", type=float, default=120.0)
    args = parser.parse_args()
    sys.exit(run(args.num_orders, args.start_order_id, args.poll_interval, args.timeout))
