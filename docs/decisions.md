# Decisions — CDC upgrade

Each entry: decision, alternatives considered, rationale, limitations. See
`docs/implementation-plan.md` for the phase-by-phase gap analysis these decisions
support.

## Single-broker Kafka by default; 3-broker kept as an opt-in profile

**Alternatives:** keep 3 brokers as the unconditional default (as the pre-CDC repo had
it); drop multi-broker support entirely.

**Rationale:** the zero-cost spec's resource-aware contract explicitly asks for a
single-broker/single-executor starting point, with the multi-broker setup preserved as
optional, not deleted. Running 3 Kafka brokers unconditionally plus the new CDC
services (Debezium Connect, a second Spark job) on an 8.3GB Docker Desktop VM left
little headroom. `docker-compose.multi-broker.yml` restores the exact original 3-broker
RF3/minISR2 topology verbatim, selected by passing `-f` twice (`make up-multi-broker`).

**Limitation:** the two compose files must be kept in sync by hand if the base `kafka`
service's non-replication settings ever change (ports, listeners, image tag) — Compose
has no native "profile" primitive for swapping an entire service's topology, only
per-key merges across `-f` files.

## All host ports bound to `127.0.0.1`

**Alternatives:** leave Docker's default `0.0.0.0` binding (original repo's behavior).

**Rationale:** the zero-cost policy section explicitly requires "bind any required UI
to localhost" and "No public tunnels or exposure of local databases" — this is a direct
compliance fix, not a judgment call. Every port (Kafka, Schema Registry, Postgres,
Airflow webserver, kafka-exporter, Prometheus, Grafana) now binds `127.0.0.1:<port>`.

**Limitation:** none functionally — `localhost` resolves to `127.0.0.1`, so every
documented host-side command (`psql -h localhost`, `curl localhost:8081`, ...) is
unaffected. Only reachability from other machines on the same network changes.

## Spark pinned to 4.1.0 for the new CDC job, not 4.1.2

**Alternatives:** keep 4.1.2 and assume Delta's "built for 4.1.0" claim holds for the
4.1.x patch line; use Spark 4.0.1 (Delta's other explicitly-supported version).

**Rationale:** Delta Lake 4.1.0's own release notes name 4.1.0 and 4.0.1 specifically
and say nothing about 4.1.2 or any other patch version. Rather than assume patch-level
compatibility, the new `spark-cdc` service pins the exact tested combination
(`apache/spark:4.1.0-python3` + `delta-spark==4.1.0` + matching Maven `--packages`).

**Limitation:** this only affects the *new* CDC job (`streaming/stream_cdc_bronze.py`,
`streaming/Dockerfile.cdc`) — the existing `spark`/`stream_orders.py` service is left on
4.1.2, untouched, since it doesn't use Delta and changing it carries upgrade risk with
zero compatibility benefit.

## `pyspark` pinned explicitly alongside `delta-spark` in the CDC image

**Alternatives:** `pip install delta-spark==4.1.0` alone and accept whatever `pyspark`
version pip's resolver picks.

**Rationale:** found empirically, not assumed — `delta-spark==4.1.0` declares an
unbounded `pyspark>=4.0.1` dependency, which resolved to `pyspark==4.2.1` (the newest
available at build time), a newer Python driver than the image's actual Spark 4.1.0
JVM. `pip install pyspark==4.1.0 delta-spark==4.1.0` pins both to the exact verified
version.

**Limitation:** this pin has to be bumped by hand if Delta/Spark versions are ever
upgraded together; there's no automated check that they stay matched.

## Debezium CDC topics use plain JSON, not Avro/Schema Registry

**Alternatives:** route Debezium through the existing Confluent Schema Registry with
the Avro converter, matching the existing `orders`/`order_shipped` topics' convention.

**Rationale:** Debezium's own envelope schema (before/after struct shape, optional
fields, snapshot/tombstone variants) evolves independently of this project's business
schema and has real schema-evolution subtleties (nullable unions, `before`/`after`
record naming) that add meaningfully more complexity than this spec's correctness bar
needs. Plain JSON keeps the envelope directly inspectable (`kafka-console-consumer`
without an Avro deserializer) and sidesteps that evolution problem entirely.

**Limitation:** JSON is larger on the wire than Avro and has no registry-enforced
contract — a producer-side Debezium config mistake could in principle change the
envelope shape without any compile/serialize-time rejection the way the Avro path's
Schema Registry provides. Documented as an accepted tradeoff, not hidden.

## `decimal.handling.mode=string` for the Debezium connector

See `docs/data-contracts.md` — found and fixed as a real bug (default `precise` mode +
`schemas.enable=false` made `total_amount` undecodable base64 bytes with no scale
metadata). `string` mode keeps money values fixed-point-exact and human-readable
without requiring the embedded-schema JSON payload.

## `REPLICA IDENTITY DEFAULT` (not `FULL`) on `ops.orders`

**Alternatives:** `ALTER TABLE ops.orders REPLICA IDENTITY FULL`, giving Debezium a
complete `before` image on every `UPDATE`/`DELETE`.

**Rationale:** confirmed empirically that `DEFAULT` only logs the primary key in the
old-row image, with every other `before` field on `UPDATE`/`DELETE` showing a
type-default placeholder, not the actual prior value. This pipeline's Silver design
only needs `op`/`after`/the key to drive current-state MERGE and soft-deletes — it
never diffs `before` against `after` — so `FULL`'s roughly-doubled WAL volume buys
nothing here.

**Limitation:** if a future requirement needs genuine audit-quality "what did this row
look like before the update" history, this decision would need to be revisited and
`REPLICA IDENTITY FULL` enabled.

## `order_items` / `payments` deferred

Per spec §3's explicit permission to start narrow: only `ops.orders` exists so far.
`order_items`/`payments` are added only once snapshot/insert/update/delete/replay
correctness is demonstrated end-to-end on `orders` alone (tracked as `planned` in
`docs/implementation-plan.md`, not silently dropped from scope).

## No separate `silver_order_events` table — `bronze_cdc` serves that role directly

**Alternatives:** a dedicated, typed Delta table (or dbt-managed view) projecting
Bronze's raw JSON `before`/`after` strings into real columns, as a stable "logical event
identity" layer distinct from both the raw envelope and the current-state Silver table.

**Rationale:** `bronze_cdc` is already append-only and immutable per row (one row per
Debezium change event, never updated after being written) — exactly the properties a
"logical event identity" grain needs. `mart_order_status` reads it directly via
`json_extract_string()` at query time rather than maintaining a second copy of the same
history with no new information in it.

**Limitation:** every consumer of event-level history has to know the raw JSON shape
and re-parse it (no enforced typed schema); if a second real consumer shows up wanting
typed columns, materializing a typed projection becomes worth the storage duplication
it currently avoids.

## `mart_order_status` buckets by UTC epoch-day arithmetic, not `to_timestamp(...)::DATE`

**Alternatives:** `CAST(to_timestamp(source_ts_ms / 1000.0) AS DATE)`, the more
"obvious" DuckDB expression.

**Rationale:** found empirically, not assumed — that cast resolves through DuckDB's
session `TimeZone` setting. Running the identical query against the identical real
Bronze data gave different `event_date` values for ~40 rows near a UTC day boundary
depending on where it ran: the host's DuckDB (session timezone `America/Chicago`)
bucketed every row into one calendar date, while the containerized dbt run bucketed the
same rows across two dates. An incremental mart whose own grain shifts depending on
which machine runs it can't be trusted. `date '1970-01-01' + source_ts_ms/86400000`
computes the UTC calendar date from the epoch value directly, with no timezone
resolution step at all.

**Limitation:** every event is now bucketed by UTC calendar date regardless of where
the business actually operates; a future requirement for "business-local day boundaries"
would need an explicit, documented timezone conversion, not implicit session state.

## `mart_order_status`'s watermark is a captured boundary, not a live re-query — found and fixed in a second correctness audit

**The bug:** the model's own `SELECT` (which computes this run's output) and its
post-hook's progress-advance (which records how far this run got, so the *next* run
knows where to resume) each independently ran `MAX(kafka_offset)` against live,
continuously-appended Bronze — but at two different wall-clock moments, separated by
however long the model's own computation takes. If a new Bronze row committed in that
gap, the post-hook's later re-query would see it and record progress *past* it, even
though the model's earlier `SELECT` never actually processed it — permanently losing
that event, since the next run would start from a watermark already beyond it. Not
hypothetical: this is exactly the kind of race a correctness audit exists to find
before it loses real data in production, not after.

**The fix:** a pre_hook now runs `create or replace table
main.mart_order_status__run_boundary as select kafka_partition, max(kafka_offset) ...
from {{ source('cdc','bronze_cdc') }} group by kafka_partition` exactly once per
`dbt build` invocation, before the model body runs. Both the model's own `SELECT`
(via an `inner join` restricting its entire input, not just the incremental delta, to
that boundary) and the post-hook's progress-advance (reading from that same captured
table) use this one snapshot — neither ever re-queries live Bronze again within the
same run. This works because of something confirmed empirically, not assumed: a
model's `pre_hook`, model body, and `post_hook` all share one DuckDB session within a
single dbt invocation, so a table created in a pre_hook is visible to the post_hook
later in the same run.

**Alternatives tried and ruled out, not just considered:**
- `run_query()` (via the `statement()` macro) returns `None` instead of executing when
  called from a model's own `pre_hook` list in this dbt-duckdb version — confirmed by
  the `'None' has no attribute 'table'` error on both `dbt compile` and `dbt build`.
  Ruled out for any pre_hook conditional logic as a result.
- A Postgres session-scoped advisory lock (`pg_try_advisory_lock`) does not persist
  across separate dbt hook statements — confirmed by querying `pg_locks` from the
  post_hook and finding the lock already released. DuckDB's postgres ATTACH does not
  hold one persistent Postgres backend session across statements the way a plain
  `psycopg2` connection would.
- `postgres_query()` (DuckDB's raw-SQL passthrough to Postgres) cannot run any DML,
  under any nesting — confirmed three separate ways: a bare `INSERT ... RETURNING`
  fails on DuckDB's own wrapping, the same `INSERT` wrapped in its own CTE fails
  because Postgres requires a data-modifying `WITH` at the literal top level, and
  (found later, during the Item 3 investigation into mart publication below) even a
  pure `SELECT` wrapping two data-modifying CTEs fails once actually invoked from a
  dbt hook, because dbt-duckdb wraps hook statements that look like a `SELECT` in
  their own `COPY (...) TO STDOUT`, pushing the `WITH` below top level again.
- DuckDB's native ATTACH-postgres write path doesn't translate `ON CONFLICT ... DO
  UPDATE ... EXCLUDED` (`Binder Error: missing FROM-clause entry for table
  "EXCLUDED"`), ruling out an upsert-based lock claim through the same mechanism the
  rest of this project already uses for writes.

**What was used instead:** three plain, separate statements through DuckDB's native
ATTACH (`dbt/macros/mart_run_lock.sql`) — insert-a-fresh-lock-row-if-missing,
claim-an-existing-row-if-stale, and a `select error(...) from ... where run_id !=
this_invocation_id` check that raises (via DuckDB's `error()` scalar function, which
raises when evaluated for any row and is silent if zero rows reach it — a pure-SQL
way to conditionally fail a statement with no Jinja branching needed) if this
invocation didn't actually win the claim. A lock older than 10 minutes is treated as
abandoned by a crashed run and reclaimed automatically.

**Also added:** a guard (`dbt/macros/mart_partition_boundary.sql`) that fails loudly,
pointing at `docs/runbook.md`'s recreation procedure, if the freshly captured boundary
for any partition is *lower* than what's already recorded as processed — the signature
of the source topic or Bronze's own Delta table having been reset/recreated
underneath this model's tracked progress, which would otherwise silently reprocess
nothing and leave the mart permanently stuck rather than failing where the operator
can see it.

**Verified live**, not just by the new deterministic unit test
(`tests/test_mart_watermark_boundary_race.py`): a normal incremental build, a
no-op rerun, a simulated concurrent-lock collision (rejected cleanly), a simulated
stale-lock reclaim (succeeded cleanly), a simulated backward-offset-reset (rejected
cleanly), and `--full-refresh` producing the same totals as the incremental path.

**Limitation carried forward, not closed by this fix:** a crash mid-build at a
*different* point than the race this fixes — specifically, after the model's own
`SELECT` commits but before the post-hook runs at all — was not forced by an actual
process kill. In that scenario the sink simply doesn't advance, so the next run
naturally reprocesses the same boundary; this is idempotent by construction (the same
reasoning this project already relies on for Spark's own checkpoint-replay
correctness), not demonstrated by killing the process mid-build.

## Marts have no cross-statement transactional atomicity — confirmed by testing, not assumed

**Context:** every `dbt build` run has always printed a recurring, non-fatal
`DbtInternalError: Tried to commit transaction on connection "...", but it does not
have one open!` traceback. It never failed a build, but its cause and blast radius
were undocumented. A correctness audit traced it to its root cause and tested the
actual guarantees (or lack of them) it implies.

**Root cause, confirmed by reading `profiles.yml` and the dbt-duckdb adapter source:**
`profiles.yml` sets `disable_transactions: true`, required because DuckDB can't
write to two attached databases (the local in-memory `main` catalog, then the
`analytics_db`-attached Postgres) inside one dbt-managed transaction — attempting it
fails every model with "Attempting to write to database ... in a transaction that
has already modified database". With transactions disabled, every statement dbt
issues commits independently (DuckDB's own autocommit behavior), but dbt's normal
per-connection lifecycle still calls `commit_if_has_connection()` regardless — which
finds no open transaction to commit, hence the harmless but recurring error line.

**What this means in practice, confirmed via `dbt --debug` on a real build (see
`docs/test-matrix.md`):** every mart (via the project-level `+post-hook` in
`dbt_project.yml`, not just `mart_order_status`) runs as this exact sequence of
**six independently-committing statements**, with no rollback possible across any of
them:
1. `DELETE FROM analytics_db.marts.<mart>`
2. `INSERT INTO analytics_db.marts.<mart> SELECT * FROM <local table>`
3. `DELETE FROM analytics_db.marts.pipeline_progress WHERE job_name = ...`
4. `INSERT INTO analytics_db.marts.pipeline_progress ...`
5. (mart_order_status only) `DELETE FROM analytics_db.marts.mart_order_status_partition_progress WHERE job_name = ...`
6. (mart_order_status only) `INSERT INTO analytics_db.marts.mart_order_status_partition_progress ...`

The model's own local-table build (`dbt-duckdb`'s `delete+insert` incremental
strategy, see `dbt/include/duckdb/macros/materializations/incremental_strategy/
delete_insert.sql`) is itself a separate `DELETE` + `INSERT` pair against the local
DuckDB table, before any of the six statements above run.

**Confirmed real gaps, most to least severe:**
- A crash between statements 1 and 2 leaves the live, query-facing
  `analytics_db.marts.<mart>` table **completely empty** until the next successful
  run — not stale, not partially updated, empty. This is the most severe gap: any
  dashboard or direct query hitting the table in that window sees zero rows. No test
  exercises this specific window (it would require killing the process mid-statement,
  not attempted here — see Limitations below).
- A crash between statements 2 and 3, or 4 and 5, leaves `pipeline_progress`/
  `mart_order_status_partition_progress` stale from the previous run. **Tested and
  confirmed self-healing**: `mart_order_status`'s recompute is a full aggregate
  per *affected bucket* (not an incremental delta-sum, see the model's own
  `recomputed` CTE), so even a fully wiped partition-progress table (tested directly:
  `DELETE FROM marts.mart_order_status_partition_progress WHERE job_name = ...`,
  then a normal incremental run) does not double-count — it just redundantly
  recomputes already-correct buckets to the same correct totals, at the cost of
  doing more work than a healthy incremental run would.
- dbt's schema tests (`not_null_...`, `unique_mart_order_status`) run **after** the
  model and all six post-hook statements have already committed — standard dbt
  behavior, confirmed here by `--debug` log ordering ("1 of 4 OK created ... 2 of 4
  PASS test ..."). A failing test does not roll back, does not block, and does not
  even run before the live Postgres write. Tests here are observability/alerting
  only, never a write gate.

**Alternatives considered, and actually attempted, not just discussed:** a second
correctness-audit round tried implementing a genuinely atomic Postgres-side swap
(refresh a staging table, then DELETE+INSERT as data-modifying CTEs inside one
top-level `SELECT`, executed via `postgres_query()` — DuckDB's raw SQL passthrough to
the real Postgres backend). This was verified to work *in isolation*: run directly
against a Python DuckDB connection, a forced constraint violation on the INSERT half
rolled the DELETE half back too — real, confirmed, single-statement Postgres
atomicity, with the live table never observably empty. It fails once routed through
an actual dbt hook, though: dbt-duckdb wraps every hook statement that looks like a
`SELECT` in its own `COPY (<hook text>) TO STDOUT (FORMAT binary)` for result-preview
purposes, and that wrapping pushes the swap's `WITH` clause below the top level of
what Postgres ultimately receives — which Postgres categorically disallows for a
`WITH` clause containing a data-modifying statement, regardless of how the statement
is written or nested. Confirmed by actually wiring it into `dbt_project.yml`'s
post-hook and running a real `dbt build`, not assumed from the isolated test alone.
Fixing this would mean not routing the swap through a dbt hook string at all (e.g. a
custom materialization or a Python model), which is a larger architectural change
than this audit's scope, not a small tweak — so the plain DELETE+INSERT stays, with
its known gap, rather than reaching for a bigger redesign to close it.

**Do not read any of the above as "therefore this is safe" or "therefore it's fine
to call it atomic" — it explicitly is not, and nothing here claims cross-system
atomicity.** What *is* now actually demonstrated, live, not just reasoned about: the
most severe gap (a crash between DELETE and INSERT leaving the live, Postgres-served
table completely empty) does not strand the table empty forever.
`tests/test_cdc_chaos.py::test_mart_publish_recovers_after_live_table_left_empty_mid_publish`
reproduces that exact end state directly (no process-kill harness needed — a crash
between the two statements and a direct `DELETE FROM marts.mart_order_status` leave
the identical post-condition) and confirms a normal rerun fully republishes every
row, with no bucket lost and no duplicate `(event_date, order_status)` key — reliable
recovery, demonstrated, not atomicity, claimed.

**Limitation:** the live table is still observably empty *during* the window between
a real crash and the next successful run — there is no way to avoid that without the
larger change described above. What's closed is the *permanent* version of that gap
(the table never recovering); what remains open, honestly, is the *transient* one
(a query landing in that specific window still sees zero rows). A future need for
actual read availability throughout mart refreshes would need the bigger change: not
routing the swap through a plain hook SQL string, but a custom materialization or
Python model able to run it as a true nested statement against Postgres.
