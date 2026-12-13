# Data contracts — CDC path

Covers the new Postgres-CDC pipeline (`ops.orders` → Debezium → Kafka → Spark → Delta).
The existing Avro event-replay contract (`producer/schemas/*.avsc`) is unchanged and not
covered here.

## Source table: `ops.orders`

| Column | Type | Notes |
|---|---|---|
| `order_id` | `BIGINT` | primary key, stable entity key |
| `customer_id` | `BIGINT` | |
| `order_status` | `TEXT` | `created` → `paid` → `shipped`; `created`/`paid` → `cancelled`; `shipped` → `refunded`. Enforced by `workload/`, not a DB constraint. |
| `currency` | `TEXT` | default `USD` |
| `total_amount` | `NUMERIC(12,2)` | fixed-point money |
| `created_at`, `updated_at` | `TIMESTAMPTZ` | |

A physical `DELETE` is a distinct, valid lifecycle event (not the same thing as a
`cancelled` status) and produces a Kafka tombstone — see below.

## Debezium envelope (topic `cdc.ops.orders`)

JSON, `schemas.enable=false` (chosen over Avro/Schema-Registry and over
`schemas.enable=true` — see `docs/implementation-plan.md`'s decisions section).
Confirmed empirically against a real `debezium/connect:3.0.0.Final` +
`postgres:16` pair (insert/update/delete all exercised, not just read from docs):

```json
{
  "before": null | {...row...},
  "after":  null | {...row...},
  "source": {
    "version": "3.0.0.Final", "connector": "postgresql", "name": "cdc",
    "db": "analytics", "schema": "ops", "table": "orders",
    "lsn": 31428920, "txId": 762, "ts_ms": 1797028300841, "snapshot": "false"
  },
  "op": "c" | "u" | "d" | "r",   // r = initial snapshot read
  "ts_ms": 1797028301290          // Debezium's own processing time, distinct from source.ts_ms
}
```

Plus a separate tombstone message on the same topic/key, value `null`, right after every
`"op": "d"` record (`tombstones.on.delete=true`).

**Identity.** Kafka transport identity is (topic, partition, offset) — unique, but says
nothing about business ordering across partitions. Logical/business ordering for a
given `order_id` uses `source.lsn` (monotonic per-database, not just per-table) within
this single-table, single-partition setup; the key (`{"order_id": ...}`) pins every
event for one order to the same partition once more than one partition exists, so LSN
ordering is also partition-local ordering for that key.

**Decimal handling.** `total_amount` is configured as `decimal.handling.mode=string`
(connector config), not Debezium's default `precise` mode. Found this the hard way:
with `schemas.enable=false` *and* the default `precise` mode, `total_amount` came
through as opaque base64 bytes (`"E4c="`) with no scale metadata anywhere in the
payload to decode it with — Connect's Decimal logical type normally carries scale in
the schema, which doesn't exist here. `string` mode avoids the problem entirely and
keeps the fixed-point-money requirement intact (no float, no precision loss,
human-readable).

**`before` image completeness.** Postgres's default `REPLICA IDENTITY` (`DEFAULT`) only
logs the primary key in the WAL's old-row image for `UPDATE`/`DELETE` — not the full
previous row. Confirmed empirically: a real `DELETE`'s `before` image showed
`order_id` correctly but zero/empty placeholders for every other column
(`customer_id: 0`, `order_status: ""`, `total_amount: "0.00"`,
`created_at: "1970-01-01T..."`), not the row's actual prior values. This is fine for
this pipeline's actual use of `before` (driving a soft-delete keyed on `order_id`,
nothing else), so `REPLICA IDENTITY FULL` was deliberately not enabled — it would
double WAL volume for a "before" image this design doesn't otherwise need. Documented
here instead of silently relied on.

**Snapshot vs. streaming.** `snapshot.mode=initial`: on first connector start, every
existing row is read once as `op: "r"` (`source.snapshot: "true"`/`"last"`/`"false"`
transitions precisely per Debezium's own snapshot windowing), then the connector
switches to streaming logical-replication events (`op: c/u/d`, `source.snapshot:
"false"`). Both are handled distinctly downstream (both land in Bronze; `r` and `c`
have the same shape otherwise).

## Known limitation carried into Bronze/Silver design

Because `before` is PK-only on delete, Silver's soft-delete marker can only be driven
by `op: "d"` + the tombstone, not by diffing `before`/`after` — this is already the
intended design (see `docs/implementation-plan.md` Phase 3), not a new constraint
introduced by this limitation, but it's the reason that design is the only viable one
given this connector configuration.
