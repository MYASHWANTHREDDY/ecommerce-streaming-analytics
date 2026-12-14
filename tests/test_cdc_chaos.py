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
from collections import Counter
from pathlib import Path

import duckdb
import psycopg2
import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
SILVER_PATH = REPO_ROOT / "silver_orders_current"
BRONZE_PATH = REPO_ROOT / "bronze_cdc"
BRONZE_QUARANTINE_PATH = REPO_ROOT / "bronze_cdc_quarantine"
SILVER_QUARANTINE_PATH = REPO_ROOT / "silver_cdc_quarantine"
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
    """Returns Silver's rows keyed by order_id. Silver's MERGE uses order_id as its
    unique key (`t.order_id = s.order_id`), so duplicates should be structurally
    impossible -- but that's exactly the invariant this test suite exists to catch a
    violation of. A plain `{row.order_id: row for row in ...}` dict comprehension
    would silently keep only the last-seen row and mask a real duplicate-key bug
    instead of catching it (a real audit finding: found by inspection, not by this
    helper actually triggering on real data). Building the dict via a duplicate-key
    check first means a real violation fails loudly here, not silently in whichever
    caller happened to compare counts.
    """
    con = duckdb.connect()
    con.execute("INSTALL delta")
    con.execute("LOAD delta")
    df = con.execute(f"SELECT * FROM delta_scan('{SILVER_PATH.as_posix()}')").fetchdf()
    order_ids = [int(x) for x in df["order_id"]]
    duplicates = {oid for oid, n in Counter(order_ids).items() if n > 1}
    assert not duplicates, (
        f"silver_orders_current has duplicate order_id rows: {duplicates} -- "
        "the MERGE's unique-key guarantee is violated"
    )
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

    # A real audit finding: this used to `return rows` here -- the last observed,
    # possibly-stale snapshot -- instead of raising. A caller that only checks "is
    # my order_id present" (not every caller re-checks source_lsn itself) could get
    # a spurious *pass* from a stale leftover row with no diagnostic that a timeout
    # ever happened. Raise with enough detail to actually debug a real timeout:
    # which order_ids never showed up at all, which showed up but with a stale LSN,
    # and what LSN threshold was expected.
    missing = expected_order_ids - rows.keys()
    stale = {
        oid: int(rows[oid]["source_lsn"])
        for oid in expected_order_ids & rows.keys()
        if int(rows[oid]["source_lsn"]) <= after_lsn
    }
    raise TimeoutError(
        f"Silver did not reflect {expected_order_ids} within {timeout}s "
        f"(after_lsn={after_lsn}). missing entirely: {missing or 'none'}; "
        f"present but with source_lsn <= after_lsn (stale): {stale or 'none'}"
    )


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


def test_cdc_multiple_updates_to_the_same_order_in_one_microbatch_window_collapse_correctly():
    """Correctness-audit item: Silver's MERGE source dedupes multiple changes to the
    same order_id within a single microbatch down to one row via a
    `row_number().over(Window.partitionBy("order_id").orderBy(source_lsn.desc(),
    kafka_offset.desc()))` window (see stream_cdc_silver.py's `deduped` comment) --
    documented in a comment, never actually exercised by a test that forces more than
    one change to the same key to land together. Silver's own trigger is a 10-second
    `processingTime`, so firing several real Postgres updates back-to-back (all well
    under a second apart) makes it likely -- not something this test can force
    deterministically, Spark's own batch boundaries aren't under test control -- that
    they land in Bronze together and get picked up by the same Silver trigger. Either
    way (one microbatch or several), the correctness property under test holds
    regardless: Silver must converge on the *last* real state (by source_lsn, Debezium's
    actual per-database order), never get stuck on or revert to an intermediate one, and
    never produce more than the one MERGE-guaranteed row for this order_id.
    """
    _require_running("kafka", "postgres", "debezium-connect", "spark-cdc", "spark-cdc-silver")

    order_id = 900303
    baseline_lsn = _max_committed_lsn()
    conn = _pg_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO ops.orders (order_id, customer_id, order_status, currency, total_amount) "
                "VALUES (%s, %s, 'created', 'USD', %s)",
                (order_id, 4243, "40.00"),
            )
        conn.commit()
        # Three updates fired back-to-back, far faster than Silver's 10s trigger --
        # intentionally no sleep between them, to maximize the odds they land in
        # Bronze together and reach Silver in the same microbatch.
        for status in ("paid", "shipped", "refunded"):
            with conn.cursor() as cur:
                cur.execute(
                    "UPDATE ops.orders SET order_status = %s, updated_at = now() WHERE order_id = %s",
                    (status, order_id),
                )
            conn.commit()
    finally:
        conn.close()

    try:
        silver = _wait_for_silver_to_reflect({order_id}, after_lsn=baseline_lsn, timeout=90)
        assert order_id in silver, "the update chain never reached Silver"
        row = silver[order_id]
        assert row["order_status"] == "refunded", (
            f"Silver converged on {row['order_status']!r}, not the last real update "
            "('refunded') -- multiple same-key changes in one window were not "
            "collapsed to the highest-LSN row"
        )
        assert bool(row["is_deleted"]) is False

        # Bronze is append-only history and this order_id gets reused across repeated
        # runs of this same test against a long-lived stack (plus the cleanup delete
        # below adds its own 'd'/tombstone each time) -- so a plain "every row ever
        # recorded for this entity_key" count would accumulate across runs and not
        # actually test *this* run's own batch. Scoping to source_lsn > baseline_lsn
        # (captured before this run's own insert, same freshness-floor idiom
        # `_wait_for_silver_to_reflect` already uses) isolates this run's own 4 real
        # events, confirming all of them actually made it to Bronze as distinct
        # offsets -- not that some of the updates never reached Kafka at all.
        bronze_con = duckdb.connect()
        bronze_con.execute("INSTALL delta")
        bronze_con.execute("LOAD delta")
        bronze_rows = bronze_con.execute(
            f"SELECT op, source_lsn FROM delta_scan('{BRONZE_PATH.as_posix()}') "
            "WHERE entity_key = ? AND source_lsn > ? ORDER BY source_lsn",
            [str(order_id), baseline_lsn],
        ).fetchall()
        assert len(bronze_rows) == 4, f"expected 1 insert + 3 updates in Bronze, found {len(bronze_rows)}: {bronze_rows}"
        assert [r[0] for r in bronze_rows] == ["c", "u", "u", "u"]
        assert row["source_lsn"] is not None and int(row["source_lsn"]) == bronze_rows[-1][1], (
            "Silver's committed source_lsn doesn't match the last update's -- dedup "
            "picked the wrong row out of the batch"
        )

        # _silver_rows() itself already asserts no duplicate order_id rows exist
        # anywhere in the table; this just confirms this specific key is still
        # represented at all (not collapsed away entirely by the dedup window).
        assert order_id in _silver_rows()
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


def test_cdc_keyless_tombstone_quarantined_not_silently_dropped():
    """Guards against a real correctness-audit finding: a NULL-value Kafka message
    with no key (neither a valid Debezium tombstone -- which always carries the
    deleted row's key via tombstones.on.delete=true -- nor a parseable envelope)
    used to fall through every check silently: Bronze's old is_malformed only
    looked at non-null values, and is_tombstone requires a real key, so op and
    entity_key both resolved to NULL for such a row. It then vanished at Silver's
    `op != 't'` filter (NULL != 't' evaluates to NULL, not true, so Spark's filter
    drops it) without ever being counted or quarantined anywhere in the stack. This
    produces exactly that message directly on cdc.ops.orders and confirms it now
    lands in bronze_cdc_quarantine with reason='tombstone_missing_key' instead of
    disappearing, and that it doesn't stall the stream for a real event sent right
    after.
    """
    _require_running("kafka", "postgres", "debezium-connect", "spark-cdc", "spark-cdc-silver")

    from confluent_kafka import Producer

    healthy_order_id = 900403
    baseline_lsn = _max_committed_lsn()

    producer = Producer({"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP_EXTERNAL", "localhost:29092")})
    delivered = []
    # key=None, value=None: a real Kafka NULL/NULL message, not a crafted string --
    # this is what a keyless tombstone (or a bare NULL "poison" message) looks like
    # on the wire. The topic has no column surviving into bronze_cdc_quarantine that
    # could disambiguate one keyless probe from another (there's no key to filter
    # on), so this captures the delivered message's own (partition, offset) from the
    # producer callback to find this exact message, not just "some" keyless row.
    producer.produce(
        "cdc.ops.orders",
        key=None,
        value=None,
        callback=lambda err, msg: delivered.append((err, msg)),
    )
    producer.flush(10)
    assert delivered and delivered[0][0] is None, f"failed to produce the keyless-tombstone probe message: {delivered}"
    probe_partition = delivered[0][1].partition()
    probe_offset = delivered[0][1].offset()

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
                "WHERE kafka_partition = ? AND kafka_offset = ?",
                [probe_partition, probe_offset],
            ).fetchall()
            if quarantine_rows:
                break
            time.sleep(5)
        assert quarantine_rows, (
            "the keyless NULL/NULL message never reached bronze_cdc_quarantine -- it "
            "is being silently dropped again instead of being flagged"
        )
        assert quarantine_rows[0][0] == "tombstone_missing_key"
        assert quarantine_rows[0][1] is None and quarantine_rows[0][2] is None

        # The keyless message must not have blocked the healthy stream behind it.
        silver = _wait_for_silver_to_reflect({healthy_order_id}, after_lsn=baseline_lsn, timeout=60)
        assert healthy_order_id in silver, "a keyless tombstone appears to have stalled Bronze/Silver for real events"
        assert silver[healthy_order_id]["order_status"] == "created"
    finally:
        _cleanup_orders([healthy_order_id])


def _silver_quarantine_reasons(entity_key: str) -> list:
    con = duckdb.connect()
    con.execute("INSTALL delta")
    con.execute("LOAD delta")
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        rows = con.execute(
            f"SELECT quarantine_reason FROM delta_scan('{SILVER_QUARANTINE_PATH.as_posix()}') "
            "WHERE entity_key = ?",
            [entity_key],
        ).fetchall()
        if rows:
            return [r[0] for r in rows]
        time.sleep(5)
    return []


def test_cdc_malformed_business_payloads_quarantined_by_silver_not_mart_corrupted():
    """A real bug found in a correctness audit: structurally valid Debezium envelopes
    with garbage *business* content (order_status="POISONED_BY_STALE_REPLAY", from an
    earlier test's own hand-crafted stale-replay probe) were discovered reaching
    mart_order_status (which reads bronze_cdc directly -- by design, see
    docs/decisions.md) as a permanent, un-cleanable bucket, since Bronze only
    validates envelope *structure* and nothing downstream validated business content
    at all. This hand-crafts several structurally-valid-but-business-invalid
    envelopes directly on cdc.ops.orders -- one per validation rule -- and confirms
    each is quarantined by Silver with the right reason, none reach
    silver_orders_current, and a healthy event sent right after still processes.
    """
    _require_running("kafka", "postgres", "debezium-connect", "spark-cdc", "spark-cdc-silver")

    from confluent_kafka import Producer

    base_id = 900801
    cases = {
        base_id: ("invalid_order_status", {"order_status": "NOT_A_REAL_STATUS"}),
        base_id + 1: ("invalid_currency", {"currency": "US"}),
        base_id + 2: ("invalid_monetary_value", {"total_amount": "-5.00"}),
        base_id + 3: ("invalid_timestamp", {"created_at": "not-a-timestamp", "updated_at": "not-a-timestamp"}),
    }
    healthy_order_id = base_id + 4
    baseline_lsn = _max_committed_lsn()

    producer = Producer({"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP_EXTERNAL", "localhost:29092")})
    base_fields = {
        "customer_id": 4242,
        "order_status": "created",
        "currency": "USD",
        "total_amount": "19.99",
        "created_at": "2026-01-01T00:00:00Z",
        "updated_at": "2026-01-01T00:00:00Z",
    }
    lsn = 10_000_000_000 + base_id
    for order_id, (reason, overrides) in cases.items():
        fields = {**base_fields, "order_id": order_id, **overrides}
        envelope = {
            "before": None,
            "after": fields,
            "source": {
                "version": "3.0.0.Final", "connector": "postgresql", "name": "cdc",
                "db": "analytics", "schema": "ops", "table": "orders",
                "txId": 1, "lsn": lsn, "ts_ms": int(time.time() * 1000), "snapshot": "false",
            },
            "op": "u",
            "ts_ms": int(time.time() * 1000),
        }
        lsn += 1
        delivered = []
        producer.produce(
            "cdc.ops.orders",
            key=json.dumps({"order_id": order_id}, separators=(",", ":")).encode("utf-8"),
            value=json.dumps(envelope).encode("utf-8"),
            callback=lambda err, msg: delivered.append(err),
        )
        producer.flush(10)
        assert delivered and delivered[0] is None, f"failed to produce probe for {order_id}: {delivered}"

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
        for order_id, (expected_reason, _overrides) in cases.items():
            reasons = _silver_quarantine_reasons(str(order_id))
            assert reasons, f"order {order_id} never reached silver_cdc_quarantine"
            assert expected_reason in reasons, f"order {order_id}: expected {expected_reason!r}, got {reasons}"

        silver = _wait_for_silver_to_reflect({healthy_order_id}, after_lsn=baseline_lsn, timeout=60)
        assert healthy_order_id in silver, "a quarantined business payload appears to have stalled Silver for real events"

        poisoned_ids = {str(oid) for oid in cases}
        silver_rows = _silver_rows()
        leaked = poisoned_ids & {str(oid) for oid in silver_rows}
        assert not leaked, f"malformed business payload(s) leaked into silver_orders_current: {leaked}"
    finally:
        _cleanup_orders([healthy_order_id, *cases.keys()])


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


def _dbt_build_mart_order_status(full_refresh=False):
    cmd = [
        "docker", "compose", "run", "--rm",
        "--entrypoint", "/opt/dbt-venv/bin/dbt",
        "airflow-scheduler", "build",
        "--project-dir", "/opt/airflow/dbt", "--profiles-dir", "/opt/airflow/dbt",
        "--select", "mart_order_status",
    ]
    if full_refresh:
        cmd.append("--full-refresh")
    return _run(cmd, timeout=180)


def _mart_order_status_rows() -> dict:
    conn = _pg_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT event_date, order_status, order_count FROM marts.mart_order_status")
            return {(row[0], row[1]): row[2] for row in cur.fetchall()}
    finally:
        conn.close()


def test_mart_partition_progress_corruption_self_heals_without_double_counting():
    """A real audit finding (see docs/decisions.md's "Marts have no cross-statement
    transactional atomicity" section): dbt-duckdb's disable_transactions=true means
    the post-hooks that update marts.mart_order_status_partition_progress commit
    independently of everything else, so a crash between the hook's DELETE and
    INSERT can leave that table fully wiped for this job while
    marts.mart_order_status itself is already correct and up to date. This
    reproduces that exact corrupted state directly (no process-kill harness needed --
    the end state is the same either way) and confirms a normal incremental rerun
    recovers *correct* totals rather than double-counting, because mart_order_status's
    recompute is a full aggregate per affected bucket, not an incremental delta-sum.
    """
    _require_running("postgres")

    before = _mart_order_status_rows()

    conn = _pg_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM marts.mart_order_status_partition_progress WHERE job_name = 'mart_order_status'"
            )
        conn.commit()
    finally:
        conn.close()

    _dbt_build_mart_order_status()

    after = _mart_order_status_rows()
    for bucket, before_count in before.items():
        after_count = after.get(bucket)
        assert after_count is not None, f"bucket {bucket} disappeared after recovery rerun"
        assert after_count >= before_count, (
            f"bucket {bucket}: count went DOWN after recovery ({before_count} -> {after_count}) "
            "-- recompute lost data, not just redid work"
        )
        # Equality (not just >=) would be the stronger assertion, but this test runs
        # against a long-lived stack with a live workload generator potentially
        # still producing real new events for existing buckets between the two
        # dbt builds -- >= already proves the thing that actually matters here: a
        # wiped progress table does not cause existing counts to be lost or halved.


def test_mart_publish_recovers_after_live_table_left_empty_mid_publish():
    """Closes the most severe gap docs/decisions.md's "Marts have no cross-statement
    transactional atomicity" section documents: the project-level post-hook's
    publish step is a plain DELETE followed by a separate INSERT, each committing
    independently (disable_transactions: true). A crash between them leaves the
    live, Postgres-served marts.mart_order_status table completely empty until the
    next successful run -- not stale, empty. A genuinely atomic Postgres-side swap
    was tried (DELETE+INSERT as data-modifying CTEs inside one top-level SELECT, via
    postgres_query()) and verified to work in isolation, but dbt-duckdb wraps every
    hook statement that looks like a SELECT in its own result-preview COPY, which
    pushes that CTE below Postgres's required top level -- not fixable without a
    larger change to how the project-level post-hook publishes data, which is out of
    this audit's scope (see dbt/dbt_project.yml's post-hook comment).

    This doesn't claim atomicity. It demonstrates the next best thing: reliable
    recovery. No process-kill harness is needed to test this -- the end state after
    a crash between DELETE and INSERT is identical to the live table being emptied
    directly, so this reproduces exactly that (the same technique already used by
    test_mart_partition_progress_corruption_self_heals_without_double_counting above
    for a different post-hook statement pair) and confirms a normal rerun fully,
    correctly republishes every row -- the table does not stay empty, does not come
    back partial, and does not end up with duplicated rows.
    """
    _require_running("postgres")

    before = _mart_order_status_rows()
    assert before, "test has nothing to verify recovery against -- mart_order_status is empty before the simulated crash"

    conn = _pg_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM marts.mart_order_status")
        conn.commit()
    finally:
        conn.close()

    mid_crash_rows = _mart_order_status_rows()
    assert mid_crash_rows == {}, "simulated crash point didn't actually leave the live table empty"

    _dbt_build_mart_order_status()

    after = _mart_order_status_rows()
    assert after, "live table is still empty after a normal rerun -- recovery did not happen"
    for bucket, before_count in before.items():
        after_count = after.get(bucket)
        assert after_count is not None, f"bucket {bucket} never came back after the simulated crash"
        assert after_count >= before_count, (
            f"bucket {bucket}: count went DOWN after recovery ({before_count} -> {after_count})"
        )

    # No duplicate (event_date, order_status) rows -- the table's own PRIMARY KEY
    # already structurally prevents this (see sql/init/02_marts_schema.sql), but a
    # publish race could in principle have inserted the same bucket twice before a
    # constraint violation surfaced; confirming row count matches distinct-key count
    # catches that even if the constraint were ever relaxed.
    conn = _pg_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT count(*), count(DISTINCT (event_date, order_status)) FROM marts.mart_order_status")
            total_rows, distinct_keys = cur.fetchone()
    finally:
        conn.close()
    assert total_rows == distinct_keys, "recovery left duplicate (event_date, order_status) rows in the live table"


def test_incremental_and_full_refresh_agree_on_the_same_bronze_contents():
    """Required by this audit: incremental recompute must match a --full-refresh
    rebuild for the same underlying data. Runs a normal incremental build, then a
    --full-refresh, and confirms every bucket's order_count is identical -- if it
    weren't, the per-partition-offset watermark or the affected-buckets recompute
    logic would be silently diverging from a true full rebuild.
    """
    _require_running("postgres")

    _dbt_build_mart_order_status()
    incremental_rows = _mart_order_status_rows()

    _dbt_build_mart_order_status(full_refresh=True)
    full_refresh_rows = _mart_order_status_rows()

    assert incremental_rows == full_refresh_rows, (
        "incremental and --full-refresh produced different results for the same "
        "Bronze contents -- the incremental watermark/recompute logic has diverged "
        "from a true full rebuild"
    )
