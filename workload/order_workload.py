"""Deterministic seeded workload generator for ops.orders (see docs/data-contracts.md).

Produces a fixed sequence of INSERT/UPDATE/DELETE operations exercising every valid
order lifecycle path, applies them to Postgres via plain SQL (not through Kafka --
Debezium picks these changes up off the WAL independently), and writes a manifest of
each order's expected final state. docs/resume-evidence.md's reconciliation tests
compare that manifest against Silver's current-state table after the pipeline catches
up -- this generator is the "known expected output" half of that comparison.

Usage: python -m workload.order_workload --seed 42 --num-orders 20 --manifest-path /tmp/manifest.json
"""
import argparse
import json
import os
import random
from dataclasses import dataclass, field
from decimal import Decimal

import psycopg2

# Valid order_status transitions (see docs/data-contracts.md). Enforced here, in the
# generator, not as a DB constraint -- Debezium/Bronze must record whatever actually
# happened, including (in a future negative-test variant) an invalid transition, so a
# DB-level CHECK constraint would silently prevent exercising that case at all.
LIFECYCLE_PATHS = [
    "created_paid_shipped",
    "created_paid_cancelled",
    "created_cancelled",
    "created_paid_shipped_refunded",
    "created_paid_shipped_deleted",
    "created_deleted",
]


@dataclass
class Operation:
    kind: str  # "insert" | "update" | "delete"
    order_id: int
    fields: dict = field(default_factory=dict)


@dataclass
class OrderOutcome:
    order_id: int
    path: str
    final_status: str | None  # None means the row was physically deleted
    final_total_amount: str | None  # decimal as string, matches the CDC wire contract
    deleted: bool


def _build_order(order_id: int, rng: random.Random) -> dict:
    return {
        "order_id": order_id,
        "customer_id": rng.randint(1, 9999),
        "order_status": "created",
        "currency": "USD",
        "total_amount": str(Decimal(rng.randrange(500, 50000)) / 100),  # $5.00-$500.00
    }


def generate_plan(seed: int, num_orders: int, start_order_id: int = 1) -> tuple[list[Operation], list[OrderOutcome]]:
    """Deterministic for a given (seed, num_orders, start_order_id) -- same inputs
    always produce the same operation sequence and the same expected outcomes."""
    rng = random.Random(seed)
    operations: list[Operation] = []
    outcomes: list[OrderOutcome] = []

    for i in range(num_orders):
        order_id = start_order_id + i
        order = _build_order(order_id, rng)
        path = rng.choice(LIFECYCLE_PATHS)

        operations.append(Operation("insert", order_id, dict(order)))

        if path == "created_paid_shipped":
            operations.append(Operation("update", order_id, {"order_status": "paid"}))
            operations.append(Operation("update", order_id, {"order_status": "shipped"}))
            outcomes.append(OrderOutcome(order_id, path, "shipped", order["total_amount"], False))

        elif path == "created_paid_cancelled":
            operations.append(Operation("update", order_id, {"order_status": "paid"}))
            operations.append(Operation("update", order_id, {"order_status": "cancelled"}))
            outcomes.append(OrderOutcome(order_id, path, "cancelled", order["total_amount"], False))

        elif path == "created_cancelled":
            operations.append(Operation("update", order_id, {"order_status": "cancelled"}))
            outcomes.append(OrderOutcome(order_id, path, "cancelled", order["total_amount"], False))

        elif path == "created_paid_shipped_refunded":
            operations.append(Operation("update", order_id, {"order_status": "paid"}))
            operations.append(Operation("update", order_id, {"order_status": "shipped"}))
            operations.append(Operation("update", order_id, {"order_status": "refunded"}))
            outcomes.append(OrderOutcome(order_id, path, "refunded", order["total_amount"], False))

        elif path == "created_paid_shipped_deleted":
            operations.append(Operation("update", order_id, {"order_status": "paid"}))
            operations.append(Operation("update", order_id, {"order_status": "shipped"}))
            operations.append(Operation("delete", order_id, {}))
            outcomes.append(OrderOutcome(order_id, path, None, None, True))

        elif path == "created_deleted":
            operations.append(Operation("delete", order_id, {}))
            outcomes.append(OrderOutcome(order_id, path, None, None, True))

        else:
            raise AssertionError(f"unhandled lifecycle path: {path}")

    return operations, outcomes


def apply_plan(conn, operations: list[Operation]) -> None:
    """Applies operations in order, one transaction per operation -- each is a
    separate, immediately-committed change so Debezium sees them as distinct WAL
    transactions (txId), not one batch. Matches how a real application would mutate
    this table one request at a time."""
    with conn.cursor() as cur:
        for op in operations:
            if op.kind == "insert":
                f = op.fields
                cur.execute(
                    """
                    INSERT INTO ops.orders (order_id, customer_id, order_status, currency, total_amount)
                    VALUES (%(order_id)s, %(customer_id)s, %(order_status)s, %(currency)s, %(total_amount)s)
                    """,
                    f,
                )
            elif op.kind == "update":
                cur.execute(
                    "UPDATE ops.orders SET order_status = %(order_status)s, updated_at = now() WHERE order_id = %(order_id)s",
                    {"order_status": op.fields["order_status"], "order_id": op.order_id},
                )
            elif op.kind == "delete":
                cur.execute("DELETE FROM ops.orders WHERE order_id = %(order_id)s", {"order_id": op.order_id})
            else:
                raise AssertionError(f"unknown operation kind: {op.kind}")
            conn.commit()


def write_manifest(path: str, seed: int, outcomes: list[OrderOutcome]) -> None:
    payload = {
        "seed": seed,
        "orders": [
            {
                "order_id": o.order_id,
                "path": o.path,
                "final_status": o.final_status,
                "final_total_amount": o.final_total_amount,
                "deleted": o.deleted,
            }
            for o in outcomes
        ],
    }
    with open(path, "w") as f:
        json.dump(payload, f, indent=2)


def _pg_conn():
    return psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST_EXTERNAL", "localhost"),
        port=os.environ.get("POSTGRES_PORT_EXTERNAL", "5433"),
        dbname=os.environ.get("POSTGRES_DB", "analytics"),
        user=os.environ.get("POSTGRES_USER", "pipeline"),
        password=os.environ.get("POSTGRES_PASSWORD", "pipeline"),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--num-orders", type=int, default=20)
    parser.add_argument("--start-order-id", type=int, default=1)
    parser.add_argument("--manifest-path", default="workload/manifest.json")
    args = parser.parse_args()

    operations, outcomes = generate_plan(args.seed, args.num_orders, args.start_order_id)
    conn = _pg_conn()
    try:
        apply_plan(conn, operations)
    finally:
        conn.close()
    write_manifest(args.manifest_path, args.seed, outcomes)
    print(f"Applied {len(operations)} operations across {args.num_orders} orders; manifest -> {args.manifest_path}")


if __name__ == "__main__":
    main()
