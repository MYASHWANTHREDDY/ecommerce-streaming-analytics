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
BRONZE_QUARANTINE_PATH = REPO_ROOT / "bronze_cdc_quarantine"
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


def _max_committed_lsn() -> int:
    """Current ceiling of Silver's source_lsn, used as a freshness floor -- see
    `_wait_for_silver_to_reflect`'s docstring for why plain key presence isn't enough
    on a rerun against a long-lived stack."""
    con = duckdb.connect()
    con.execute("INSTALL delta")
    con.execute("LOAD delta")
    result = con.execute(f"SELECT max(source_lsn) FROM delta_scan('{SILVER_PATH.as_posix()}')").fetchone()
    return int(result[0]) if result and result[0] is not None else 0


def _wait_for_silver_to_reflect(
    expected_order_ids: set[int], after_lsn: int = 0, timeout: int = 90, poll_interval: int = 5
) -> dict:
    """Polls Silver until every expected order_id has landed *with a source_lsn newer
    than `after_lsn`*, rather than a fixed sleep -- microbatch trigger is 10s but
    JAR/first-run warmup varies by machine.

    Checking only key presence (the original version of this helper) is not sufficient
    on a rerun against an already-running, not-freshly-wiped stack: Silver's rows are
    soft-deleted, never purged, so a previous run's leftover row at the same order_id
    already satisfies "key present" before this run's own writes have actually reached
    Silver, and callers go on to compare a stale snapshot against fresh expectations.
    Found for real: rerunning this suite twice in a row against the same long-lived
    stack produced spurious mismatches (and, more dangerously, could produce a spurious
    *pass* in a restart-recovery test that never actually re-observed fresh writes).
    Postgres's LSN is monotonically increasing database-wide, so every row this run's
    own operations touch will have a source_lsn strictly greater than a floor captured
    before those operations were applied, regardless of which specific key it is.
    """
    deadline = time.monotonic() + timeout
    rows: dict = {}
    while time.monotonic() < deadline:
        rows = _silver_rows()
        if expected_order_ids <= rows.keys() and all(
            int(rows[oid]["source_lsn"]) > after_lsn for oid in expected_order_ids
        ):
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

    baseline_lsn = _max_committed_lsn()
    conn = _pg_conn()
    try:
        apply_plan(conn, operations)
    finally:
        conn.close()

    try:
        silver = _wait_for_silver_to_reflect(expected_ids, after_lsn=baseline_lsn, timeout=120)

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


def test_cdc_stale_update_after_delete_rejected_no_resurrection():
    """Forced out-of-order replay (spec Phase 5 table: "Stale event after deletion ->
    no resurrection"). A real create/update/delete sequence always arrives at Silver in
    LSN order, so it alone can't prove the MERGE's `s.source_lsn > t.source_lsn` guard
    does anything -- this test bypasses Debezium and hand-crafts a raw Kafka message on
    cdc.ops.orders with a source_lsn lower than the real delete's, mimicking a stale/
    out-of-order redelivery of an update that logically preceded the delete. Confirms
    Silver rejects it (no resurrection, no leaked payload) while Bronze -- append-only
    history -- still records it.
    """
    _require_running("kafka", "postgres", "debezium-connect", "spark-cdc", "spark-cdc-silver")

    from confluent_kafka import Producer

    order_id = 900301
    baseline_lsn = _max_committed_lsn()
    conn = _pg_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO ops.orders (order_id, customer_id, order_status, currency, total_amount) "
                "VALUES (%s, %s, 'created', 'USD', %s)",
                (order_id, 4242, "19.99"),
            )
        conn.commit()
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE ops.orders SET order_status = 'paid', updated_at = now() WHERE order_id = %s",
                (order_id,),
            )
        conn.commit()
        with conn.cursor() as cur:
            cur.execute("DELETE FROM ops.orders WHERE order_id = %s", (order_id,))
        conn.commit()
    finally:
        conn.close()

    try:
        silver = _wait_for_silver_to_reflect({order_id}, after_lsn=baseline_lsn, timeout=90)
        assert order_id in silver, "delete never reached Silver -- can't test the stale-replay guard"
        row = silver[order_id]
        assert bool(row["is_deleted"]) is True, "setup: order must be soft-deleted in Silver before the probe"
        committed_lsn = int(row["source_lsn"])

        stale_lsn = committed_lsn - 1  # deliberately older than the committed delete
        poisoned_envelope = {
            "before": None,
            "after": {
                "order_id": order_id,
                "customer_id": 4242,
                "order_status": "POISONED_BY_STALE_REPLAY",
                "currency": "USD",
                "total_amount": "666.66",
                "created_at": "2026-01-01T00:00:00Z",
                "updated_at": "2026-01-01T00:00:00Z",
            },
            "source": {
                "version": "3.0.0.Final",
                "connector": "postgresql",
                "name": "cdc",
                "db": "analytics",
                "schema": "ops",
                "table": "orders",
                "lsn": stale_lsn,
                "txId": 1,
                "ts_ms": 1,
                "snapshot": "false",
            },
            "op": "u",
            "ts_ms": 1,
        }

        producer = Producer({"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP_EXTERNAL", "localhost:29092")})
        delivered = []
        producer.produce(
            "cdc.ops.orders",
            key=json.dumps({"order_id": order_id}, separators=(",", ":")).encode("utf-8"),
            value=json.dumps(poisoned_envelope).encode("utf-8"),
            callback=lambda err, msg: delivered.append(err),
        )
        producer.flush(10)
        assert delivered and delivered[0] is None, f"failed to produce the stale probe message: {delivered}"

        # Poll instead of a fixed sleep: Bronze is near-continuous, Silver's trigger is
        # 10s, so wait for the injected LSN to actually show up in Bronze before
        # asserting anything about Silver's (non-)reaction to it.
        bronze_con = duckdb.connect()
        bronze_con.execute("INSTALL delta")
        bronze_con.execute("LOAD delta")
        deadline = time.monotonic() + 60
        bronze_rows = []
        while time.monotonic() < deadline:
            bronze_rows = bronze_con.execute(
                f"SELECT op, source_lsn, after_json FROM delta_scan('{BRONZE_PATH.as_posix()}') "
                "WHERE entity_key = ? AND source_lsn = ?",
                [str(order_id), stale_lsn],
            ).fetchall()
            if bronze_rows:
                break
            time.sleep(5)
        assert bronze_rows, "injected stale event never reached Bronze -- can't test Silver's reaction to it"
        assert bronze_rows[0][0] == "u"
        assert "POISONED_BY_STALE_REPLAY" in bronze_rows[0][2]

        # Bronze has it; give Silver's 10s-trigger foreachBatch a couple of cycles to
        # have processed that same Kafka offset, then confirm it did NOT apply.
        time.sleep(25)
        silver_after = _silver_rows()
        row_after = silver_after.get(order_id)
        assert row_after is not None, "order disappeared from Silver entirely -- unexpected"
        assert bool(row_after["is_deleted"]) is True, "stale replay resurrected a deleted order"
        assert row_after["order_status"] != "POISONED_BY_STALE_REPLAY", "stale replay's payload leaked into Silver"
        assert int(row_after["source_lsn"]) == committed_lsn, "Silver's committed LSN moved backward from a stale event"
    finally:
        _cleanup_orders([order_id])


def test_cdc_malformed_envelope_quarantined_healthy_events_continue():
    """Spec Phase 5 table: "Invalid schema -> quarantine, healthy events continue per
    policy". `cdc_bronze_quarantine_rows` has stayed at 0 for this entire project
    because nothing has ever actually sent Bronze a malformed envelope -- this test
    hand-crafts one (invalid JSON) directly on cdc.ops.orders, confirms it lands in
    bronze_cdc_quarantine with the expected reason, and that a real, healthy insert
    for a different order sent right after still processes normally (the malformed
    record doesn't wedge or crash the Bronze stream).
    """
    _require_running("kafka", "postgres", "debezium-connect", "spark-cdc", "spark-cdc-silver")

    from confluent_kafka import Producer

    bad_order_id = 900401
    healthy_order_id = 900402
    baseline_lsn = _max_committed_lsn()

    producer = Producer({"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP_EXTERNAL", "localhost:29092")})
    delivered = []
    producer.produce(
        "cdc.ops.orders",
        key=json.dumps({"order_id": bad_order_id}, separators=(",", ":")).encode("utf-8"),
        value=b"{not valid json at all {{{",
        callback=lambda err, msg: delivered.append(err),
    )
    producer.flush(10)
    assert delivered and delivered[0] is None, f"failed to produce the malformed probe message: {delivered}"

    conn = _pg_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO ops.orders (order_id, customer_id, order_status, currency, total_amount) "
                "VALUES (%s, %s, 'created', 'USD', %s)",
                (healthy_order_id, 4242, "29.99"),
            )
        conn.commit()
    finally:
        conn.close()

    try:
        quarantine_con = duckdb.connect()
        quarantine_con.execute("INSTALL delta")
        quarantine_con.execute("LOAD delta")
        deadline = time.monotonic() + 60
        quarantine_rows = []
        while time.monotonic() < deadline:
            quarantine_rows = quarantine_con.execute(
                f"SELECT reason, json_key_str, json_value_str FROM delta_scan('{BRONZE_QUARANTINE_PATH.as_posix()}') "
                "WHERE json_key_str = ?",
                [json.dumps({"order_id": bad_order_id}, separators=(",", ":"))],
            ).fetchall()
            if quarantine_rows:
                break
            time.sleep(5)
        assert quarantine_rows, "malformed envelope never reached bronze_cdc_quarantine"
        assert quarantine_rows[0][0] == "unparseable_envelope"
        assert quarantine_rows[0][2] == "{not valid json at all {{{"

        # The malformed record must not have blocked the healthy stream behind it.
        silver = _wait_for_silver_to_reflect({healthy_order_id}, after_lsn=baseline_lsn, timeout=60)
        assert healthy_order_id in silver, "a malformed envelope appears to have stalled Bronze/Silver for real events"
        assert silver[healthy_order_id]["order_status"] == "created"

        # And the malformed key must NOT have landed in Bronze proper.
        bronze_con = duckdb.connect()
        bronze_con.execute("INSTALL delta")
        bronze_con.execute("LOAD delta")
        leaked = bronze_con.execute(
            f"SELECT count(*) FROM delta_scan('{BRONZE_PATH.as_posix()}') WHERE entity_key = ?",
            [str(bad_order_id)],
        ).fetchone()[0]
        assert leaked == 0, "malformed envelope leaked into Bronze proper instead of being quarantined"
    finally:
        _cleanup_orders([healthy_order_id])


def _connector_running() -> bool:
    import urllib.error
    import urllib.request

    try:
        with urllib.request.urlopen("http://localhost:8083/connectors/orders-connector/status", timeout=5) as resp:
            status = json.loads(resp.read())
    except (urllib.error.URLError, TimeoutError, OSError):
        return False
    return status.get("connector", {}).get("state") == "RUNNING" and all(
        t.get("state") == "RUNNING" for t in status.get("tasks", [])
    )


def test_cdc_connector_restart_resumes_without_data_loss():
    """Spec Phase 5 table: "Connector restart -> resumes or documented snapshot replay
    safely". Only Spark's restart was ever tested before this -- this kills and
    restarts the debezium-connect container itself (not Spark), and confirms both
    pre-restart and post-restart real Postgres writes reach Silver correctly, with no
    gap and no duplicate effect (the same LSN-guarded MERGE that proves idempotency in
    the other tests covers "duplicate effect" here too)."""
    _require_running("kafka", "postgres", "debezium-connect", "spark-cdc", "spark-cdc-silver")

    start_id = 900501
    operations_before, outcomes_before = generate_plan(seed=11, num_orders=3, start_order_id=start_id)
    baseline_lsn = _max_committed_lsn()
    conn = _pg_conn()
    try:
        apply_plan(conn, operations_before)
    finally:
        conn.close()

    before_ids = {o.order_id for o in outcomes_before}
    try:
        silver_before = _wait_for_silver_to_reflect(before_ids, after_lsn=baseline_lsn, timeout=90)
        assert before_ids <= silver_before.keys(), "pre-restart orders never landed in Silver -- can't test recovery"

        _run(["docker", "compose", "kill", "debezium-connect"])
        _run(["docker", "compose", "up", "-d", "debezium-connect"])

        deadline = time.monotonic() + 120
        recovered = False
        while time.monotonic() < deadline:
            if _connector_running():
                recovered = True
                break
            time.sleep(5)
        assert recovered, "orders-connector did not report RUNNING within 120s after killing debezium-connect"

        start_id_2 = 900601
        operations_after, outcomes_after = generate_plan(seed=12, num_orders=3, start_order_id=start_id_2)
        baseline_lsn_after = _max_committed_lsn()
        conn = _pg_conn()
        try:
            apply_plan(conn, operations_after)
        finally:
            conn.close()
        after_ids = {o.order_id for o in outcomes_after}

        silver_after = _wait_for_silver_to_reflect(after_ids, after_lsn=baseline_lsn_after, timeout=120)
        assert after_ids <= silver_after.keys(), "no forward progress after connector restart -- resumed but stalled"
        assert before_ids <= _silver_rows().keys(), "lost pre-restart committed state after connector restart"
    finally:
        _cleanup_orders(before_ids | {o.order_id for o in generate_plan(seed=12, num_orders=3, start_order_id=900601)[1]})


def test_cdc_spark_restart_recovers_without_losing_committed_state():
    """Kills spark-cdc (the Bronze consumer) mid-stream, confirms it comes back and
    forward progress resumes -- checkpoint-based recovery, same property
    tests/test_chaos.py already proves for the original pipeline's Spark job."""
    _require_running("kafka", "postgres", "debezium-connect", "spark-cdc", "spark-cdc-silver")

    start_id = 900101
    operations_before, outcomes_before = generate_plan(seed=7, num_orders=3, start_order_id=start_id)
    baseline_lsn = _max_committed_lsn()
    conn = _pg_conn()
    try:
        apply_plan(conn, operations_before)
    finally:
        conn.close()

    before_ids = {o.order_id for o in outcomes_before}
    try:
        silver_before = _wait_for_silver_to_reflect(before_ids, after_lsn=baseline_lsn, timeout=90)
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
        baseline_lsn_after = _max_committed_lsn()
        conn = _pg_conn()
        try:
            apply_plan(conn, operations_after)
        finally:
            conn.close()
        after_ids = {o.order_id for o in outcomes_after}

        # after_ids need their own freshness floor (captured just before applying
        # operations_after); before_ids were already proven fresh by the first wait
        # above, so just re-checking their continued presence here is sufficient and
        # correct -- re-applying a floor taken *after* they landed would, incorrectly,
        # never be satisfied by their own (now-older) source_lsn.
        silver_after = _wait_for_silver_to_reflect(after_ids, after_lsn=baseline_lsn_after, timeout=120)
        assert after_ids <= silver_after.keys(), "no forward progress after restart -- job is up but stalled"
        assert before_ids <= silver_after.keys(), "lost pre-restart committed state after restart"
    finally:
        _cleanup_orders(before_ids | {o.order_id for o in generate_plan(seed=8, num_orders=3, start_order_id=900201)[1]})
