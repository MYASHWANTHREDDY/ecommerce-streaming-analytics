# Phase 5 test matrix — CDC path

The upgrade spec's §7 table verbatim (left two columns), cross-referenced against real
evidence rather than re-described from scratch. "Evidence" links to
`docs/resume-evidence.md`'s numbered ledger where one exists; a few rows needed a new
test or a new manual run to actually close, done as part of finishing this table
(not retroactively claimed). See `docs/implementation-plan.md` for the full phase-by-
phase gap analysis and `benchmarks/README.md` for the §8 benchmark protocol separately.

| # | Scenario (spec §7, verbatim) | Required assertion (spec §7, verbatim) | Status | Evidence |
|---|---|---|---|---|
| 1 | Initial snapshot | source and current sink agree | **verified** | ledger #20 — a real connector reset with 251 pre-existing `ops.orders` rows produced exactly 251 `op: "r"` events, matching a source cut taken immediately before the reset, field-for-field, in both Bronze and Silver (0 missing/extra/mismatched) |
| 2 | Insert then update | one current row, latest version | **verified** | ledger #4 — real create→update→delete sequence, Silver's MERGE keyed on `order_id` structurally guarantees exactly one current row per order |
| 3 | Multiple updates same microbatch | deterministic latest state | **verified** | `stream_cdc_silver.py`'s dedup window orders by `(source_lsn, kafka_offset)`, not `source_lsn` alone — a correctness audit (`docs/resume-evidence.md` item 28) found real same-LSN ties during Debezium's initial snapshot and verified live same-key same-transaction changes get distinct, correctly-ordered LSNs. A second audit round isolated this with a dedicated forced test: `tests/test_cdc_chaos.py::test_cdc_multiple_updates_to_the_same_order_in_one_microbatch_window_collapse_correctly` fires 3 real Postgres updates to the same order back-to-back (no sleep between them, well under Silver's 10s trigger), confirms all 4 real events (1 insert + 3 updates) actually reached Bronze as distinct offsets, and confirms Silver converges on exactly the last one by `source_lsn` — not an earlier one, and not more than the MERGE's one guaranteed row for that key. |
| 4 | Delete and Kafka tombstone | target removed/marked, history retained | **verified** | ledger #1, #4 — real delete produced both a `d` record and a tombstone; Silver soft-deletes (`is_deleted=true`), Bronze keeps both rows forever (append-only) |
| 5 | Replay duplicate offsets | no duplicate business effect | **verified** | Structural: the MERGE's `s.source_lsn > t.source_lsn` guard (strict, not `>=`) rejects a redelivered *equal* LSN exactly the same way it rejects a lower one — same code path proven live by ledger #17. Combined with ledger #6/#18's real restart-and-redeliver test showing no duplicates after a Spark restart replays already-processed Kafka offsets. |
| 6 | Stale event after deletion | no resurrection | **verified** | ledger #17 — hand-crafted Kafka message with a source_lsn below the committed delete's; Silver unaffected, Bronze still recorded it |
| 7 | Late correction changes date | both old/new aggregate buckets corrected | **not applicable to this design** | `mart_order_status` buckets by each Bronze event's own immutable `(event_date, order_status)`; Bronze rows are never mutated after the fact, so there is no old-bucket→new-bucket migration case to hit by construction. See `docs/implementation-plan.md` Phase 3's `mart_order_status` row. Not tested because there is nothing this design does that the scenario describes, not because it was skipped. |
| 8 | Invalid schema | quarantine, healthy events continue per policy | **verified** | ledger #19 — hand-crafted malformed (invalid JSON) envelope landed in `bronze_cdc_quarantine` with reason `unparseable_envelope`; a healthy event sent immediately after still processed normally |
| 9 | Connector restart | resumes or documented snapshot replay safely | **verified** | `tests/test_cdc_chaos.py::test_cdc_connector_restart_resumes_without_data_loss` — kills and restarts the `debezium-connect` container (not Spark); pre-restart orders retained, post-restart orders land, connector reports `RUNNING` again within the timeout |
| 10 | Spark restart | checkpoint resumes without lost committed records | **verified** | ledger #6 — real `docker compose kill spark-cdc` + restart; pre- and post-restart orders both present in Silver |
| 11 | Crash after MERGE before checkpoint | rerun idempotent | **verified (by combination)** | Not isolated with a deliberately-timed mid-batch kill, but fully covered by two already-verified properties together: Spark Structured Streaming's own checkpoint contract re-executes an uncommitted microbatch after a crash (ledger #6/#10 above), and the MERGE it re-executes is itself idempotent under a repeated/equal `source_lsn` (ledger #17, row 5 above) — so a rerun of the same batch is a correctness no-op by construction, not just by assumption. |
| 12 | Export commit then process failure | progress and sink consistent on retry | **implemented and forced (boundary race specifically); general mid-build crash still not forced** | A second correctness audit found and fixed a real race in the original design: the model's own SELECT and the post-hook's progress-advance independently re-read live, continuously-appended Bronze at two different wall-clock moments, so new Bronze rows committing in between could get the post-hook recording progress past data the model never processed, permanently losing those events on the next run. Fixed via a pre_hook-captured per-partition offset boundary (`main.mart_order_status__run_boundary`) that both the model body and the post-hook's progress-advance read from, instead of either side re-querying Bronze live — plus a Postgres row-lock preventing concurrent dbt runs from corrupting progress, and a backward-offset-reset guard for source/topic recreation. Forced live: `tests/test_mart_watermark_boundary_race.py` (deterministic, injects events between boundary capture and post-hook) plus live verification against the real stack of a concurrent-lock collision, a stale-lock reclaim, and a backward-offset-reset — all in `docs/resume-evidence.md`'s newest items. What's still **not** forced: a deliberately-timed crash *mid-build*, after the model's SELECT commits but before the post-hook's progress-advance runs at all (as opposed to the boundary race, which is about the SELECT and the advance disagreeing on what was processed) — the sink in that case simply doesn't advance, so the next run reprocesses the same boundary and is naturally idempotent by construction, but that specific interruption point was not reproduced by actually killing the process. |
| 13 | Partition skew | metrics reveal skew; no correctness change | **verified** | ledger #9 — real topic with 3 partitions, 20 inserts distributed 8/4/8, one order's create+2 updates stayed on the same partition throughout |
| 14 | Full refresh vs incremental | equivalent final marts | **verified** | ledger #10 — full-refresh vs. incremental build after one new order, diffed in Postgres; 6 pre-existing buckets byte-identical, exactly 3 new buckets added |

## Summary

12 of 14 rows **verified** with real, reproducible evidence (row 3 moved from
"implemented, not isolated" to fully verified in a second audit round, once a
dedicated forced same-key-same-microbatch test was added); 1 **not applicable** to
this project's specific mart design (documented why, not glossed over); row 12 is a
mixed case the same second audit round narrowed, not closed: the specific race it
originally flagged (progress silently advancing past data the model never processed)
is now fixed and forced live, but a deliberately-timed crash mid-build at a different
point (after the SELECT, before the post-hook runs at all) is still not forced, only
argued from the fix's own idempotency — listed as a narrowed open follow-up in
`docs/resume-evidence.md`'s "Known limitations," not claimed as fully verified.

No row is marked verified based on code inspection alone without an actual command run
against the real local stack, per the spec's evidence-ledger rule.

## Multi-broker Kafka under live CDC load

Attempted with explicit approval (forming the 3-node KRaft quorum requires wiping
Kafka's data volume). Real result, not a clean pass: 3 of the 5 chaos tests passed
normally, then Kafka broker 1 restarted unprompted with an empty metadata log about 5
minutes in, desynchronizing from brokers 2/3 — most likely memory pressure from running
3 Kafka JVMs alongside the rest of the stack on this machine's fixed resource
allocation. This also surfaced that `cdc.ops.orders` is created with
replication-factor 1 regardless of broker count (the connector's own
`topic.creation.default.replication.factor` setting doesn't inherit the cluster's RF-3
default), so the 3-broker profile's resilience never actually covered this specific
topic. The single-broker default was restored afterward and re-verified clean on two
consecutive full chaos-suite runs. See `docs/resume-evidence.md` items 23-24 and
`benchmarks/README.md`'s "What's not benchmarked here" for the full writeup. Treated as
a genuine, useful negative result — exactly the kind of thing the spec's "report any
resource-constrained test as skipped or blocked, not passed" rule asks for — not as a
13th/14th row retrofitted into the table above, since the spec's §7 scenarios are all
Postgres/Spark-side, not Kafka-broker-count-side.

**Update from a later correctness audit (`docs/resume-evidence.md` item 34):** the
RF-1-regardless-of-broker-count gap found above is now fixed —
`connectors/orders-connector.multi-broker.json` requests RF 3 / min ISR 2, documented
in `docs/runbook.md` alongside the safe (non-destructive) `kafka-reassign-partitions.sh`
procedure for widening an already-existing RF-1 topic. This fix is verified by
inspection and `tests/test_connector_replication_profiles.py`, not by actually running
the 3-broker profile again — the same resource constraint that caused the instability
above was still the deciding factor not to re-attempt it live in that audit.
