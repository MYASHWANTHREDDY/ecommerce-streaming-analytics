import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "workload"))

from order_workload import LIFECYCLE_PATHS, generate_plan  # noqa: E402


def test_same_seed_produces_identical_plan():
    ops1, outcomes1 = generate_plan(seed=42, num_orders=15)
    ops2, outcomes2 = generate_plan(seed=42, num_orders=15)
    assert ops1 == ops2
    assert outcomes1 == outcomes2


def test_different_seed_produces_different_plan():
    _, outcomes1 = generate_plan(seed=1, num_orders=15)
    _, outcomes2 = generate_plan(seed=2, num_orders=15)
    assert [o.path for o in outcomes1] != [o.path for o in outcomes2]


def test_every_order_starts_with_insert():
    ops, outcomes = generate_plan(seed=7, num_orders=10)
    first_op_per_order = {}
    for op in ops:
        first_op_per_order.setdefault(op.order_id, op.kind)
    assert all(kind == "insert" for kind in first_op_per_order.values())
    assert len(first_op_per_order) == len(outcomes) == 10


def test_all_lifecycle_paths_reachable_with_enough_orders():
    # Statistical, same reasoning as test_maybe_corrupt_rate_matches_pct_statistically
    # in tests/test_validation.py -- 200 orders is enough that every one of the 6 paths
    # (each ~1/6 probability per order) should appear at least once; this would only
    # flake if one path's probability were near zero, which would itself be a bug.
    _, outcomes = generate_plan(seed=123, num_orders=200)
    seen_paths = {o.path for o in outcomes}
    assert seen_paths == set(LIFECYCLE_PATHS)


def test_deleted_orders_have_no_final_status_or_amount():
    _, outcomes = generate_plan(seed=42, num_orders=50)
    for o in outcomes:
        if o.deleted:
            assert o.final_status is None
            assert o.final_total_amount is None
        else:
            assert o.final_status is not None
            assert o.final_total_amount is not None


def test_final_status_matches_last_update_in_plan():
    ops, outcomes = generate_plan(seed=9, num_orders=30)
    last_status_update = {}
    deleted_orders = set()
    for op in ops:
        if op.kind == "update":
            last_status_update[op.order_id] = op.fields["order_status"]
        elif op.kind == "delete":
            deleted_orders.add(op.order_id)

    for o in outcomes:
        if o.deleted:
            assert o.order_id in deleted_orders
        else:
            assert last_status_update[o.order_id] == o.final_status


def test_order_ids_offset_by_start_order_id():
    _, outcomes = generate_plan(seed=42, num_orders=5, start_order_id=1000)
    assert sorted(o.order_id for o in outcomes) == [1000, 1001, 1002, 1003, 1004]
