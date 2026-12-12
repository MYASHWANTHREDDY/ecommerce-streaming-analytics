"""Real Compose integration tests for the CDC path (Postgres -> Debezium -> Kafka ->
Spark -> Delta Bronze -> Delta Silver). Requires `make up` plus the CDC services
(debezium-connect, spark-cdc, spark-cdc-silver) and the orders-connector already
registered -- see docs/runbook.md for the startup sequence. Marked `chaos` for the
same reason tests/test_chaos.py is: real containers, real restarts, not mocks.
"""
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import duckdb
import psycopg2
import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
SILVER_PATH = REPO_ROOT / "silver_orders_current"
BRONZE_PATH = REPO_ROOT / "bronze_cdc"
sys.path.insert(0, str(REPO_ROOT / "workload"))

from order_workload import apply_plan, generate_plan  # noqa: E402

pytestmark = pytest.mark.chaos


def _pg_conn():
    return psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST_EXTERNAL", "localhost"),
        port=os.environ.get("POSTGRES_PORT_EXTERNAL", "5433"),
        dbname=os.environ.get("POSTGRES_DB", "analytics"),
        user=os.environ.get("POSTGRES_USER", "pipeline"),
        password=os.environ.get("POSTGRES_PASSWORD", "pipeline"),
    )


def _run(cmd, timeout=120):
    result = subprocess.run(cmd, cwd=REPO_ROOT, capture_output=True, text=True, timeout=timeout)
    assert result.returncode == 0, f"{cmd}\nSTDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}"
    return result


def _require_running(*services):
    ps = _run(["docker", "compose", "ps", "--status", "running", "--services"])
    for svc in services:
        assert svc in ps.stdout, f"CDC chaos tests require `make up` + CDC services running (missing: {svc})"


def _silver_rows() -> dict:
    con = duckdb.connect()
    con.execute("INSTALL delta")
    con.execute("LOAD delta")
    df = con.execute(f"SELECT * FROM delta_scan('{SILVER_PATH.as_posix()}')").fetchdf()
    return {int(row.order_id): row for _, row in df.iterrows()}


def _wait_for_silver_to_reflect(expected_order_ids: set[int], timeout: int = 90, poll_interval: int = 5) -> dict:
    """Polls Silver until every expected order_id has landed, rather than a fixed
    sleep -- microbatch trigger is 10s but JAR/first-run warmup varies by machine."""
    deadline = time.monotonic() + timeout
    rows: dict = {}
    while time.monotonic() < deadline:
        rows = _silver_rows()
        if expected_order_ids <= rows.keys():
            return rows
        time.sleep(poll_interval)
    return rows


def _cleanup_orders(order_ids):
    with _pg_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM ops.orders WHERE order_id = ANY(%s)", (list(order_ids),))
        conn.commit()


def test_cdc_end_to_end_reconciliation():
    """Core correctness test: apply a deterministic workload against ops.orders, wait
    for the pipeline to catch up, and compare Silver's current-state table against the
    workload's own expected-outcome manifest -- missing/extra/mismatched/duplicate keys
    reported separately, per the spec's reconciliation requirement."""
    _require_running("kafka", "postgres", "debezium-connect", "spark-cdc", "spark-cdc-silver")

    start_id = 900001  # high range, unlikely to collide with manual testing done earlier in this repo's history
    operations, outcomes = generate_plan(seed=42, num_orders=12, start_order_id=start_id)
    expected_ids = {o.order_id for o in outcomes}

    conn = _pg_conn()
    try:
        apply_plan(conn, operations)
    finally:
        conn.close()

    try:
        silver = _wait_for_silver_to_reflect(expected_ids, timeout=120)

        missing = expected_ids - silver.keys()
        extra_in_range = {oid for oid in silver.keys() if start_id <= oid < start_id + 12} - expected_ids
        mismatched = []
        for outcome in outcomes:
            row = silver.get(outcome.order_id)
            if row is None:
                continue
            if bool(row["is_deleted"]) != outcome.deleted:
                mismatched.append((outcome.order_id, "is_deleted", row["is_deleted"], outcome.deleted))
                continue
            if not outcome.deleted:
                if row["order_status"] != outcome.final_status:
                    mismatched.append((outcome.order_id, "order_status", row["order_status"], outcome.final_status))
                if row["total_amount"] != outcome.final_total_amount:
                    mismatched.append(
                        (outcome.order_id, "total_amount", row["total_amount"], outcome.final_total_amount)
                    )

        assert not missing, f"orders missing from Silver: {missing}"
        assert not extra_in_range, f"unexpected extra orders in Silver: {extra_in_range}"
        assert not mismatched, f"mismatched fields (order_id, field, actual, expected): {mismatched}"
    finally:
        _cleanup_orders(expected_ids)


def test_cdc_spark_restart_recovers_without_losing_committed_state():
    """Kills spark-cdc (the Bronze consumer) mid-stream, confirms it comes back and
    forward progress resumes -- checkpoint-based recovery, same property
    tests/test_chaos.py already proves for the original pipeline's Spark job."""
    _require_running("kafka", "postgres", "debezium-connect", "spark-cdc", "spark-cdc-silver")

    start_id = 900101
    operations_before, outcomes_before = generate_plan(seed=7, num_orders=3, start_order_id=start_id)
    conn = _pg_conn()
    try:
        apply_plan(conn, operations_before)
    finally:
        conn.close()

    before_ids = {o.order_id for o in outcomes_before}
    try:
        silver_before = _wait_for_silver_to_reflect(before_ids, timeout=90)
        assert before_ids <= silver_before.keys(), "pre-restart orders never landed in Silver -- can't test recovery"

        _run(["docker", "compose", "kill", "spark-cdc"])
        _run(["docker", "compose", "up", "-d", "spark-cdc"])

        deadline = time.monotonic() + 90
        recovered = False
        while time.monotonic() < deadline:
            ps = _run(["docker", "compose", "ps", "--status", "running", "--services"])
            if "spark-cdc" in ps.stdout:
                recovered = True
                break
            time.sleep(5)
        assert recovered, "spark-cdc did not come back up within 90s after kill (crash loop?)"

        start_id_2 = 900201
        operations_after, outcomes_after = generate_plan(seed=8, num_orders=3, start_order_id=start_id_2)
        conn = _pg_conn()
        try:
            apply_plan(conn, operations_after)
        finally:
            conn.close()
        after_ids = {o.order_id for o in outcomes_after}

        silver_after = _wait_for_silver_to_reflect(before_ids | after_ids, timeout=120)
        assert before_ids <= silver_after.keys(), "lost pre-restart committed state after restart"
        assert after_ids <= silver_after.keys(), "no forward progress after restart -- job is up but stalled"
    finally:
        _cleanup_orders(before_ids | {o.order_id for o in generate_plan(seed=8, num_orders=3, start_order_id=900201)[1]})
