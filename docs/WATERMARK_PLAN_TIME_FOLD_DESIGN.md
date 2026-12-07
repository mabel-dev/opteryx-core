# Plan-time fold of a manifest-answerable scalar subquery (M1)

Status: RULED 2026-12-07 — every recommended default in §10 accepted; D6
(empty target) folds. Building.
Date: 2026-12-07. Spec: `docs/REALTIME_INGESTION_OPTIONS.md` §5 "M1", decision D2.

Exemplar: xb500 `ops.billing_events_ingest`
(`xb500.opteryx/app/operations/provision_log_subset_tasks.py:107`),
`… FROM opteryx.ops.stdout_log VERSION AS OF :current_version WHERE … AND
ingest_ms > (SELECT COALESCE(MAX(ingest_ms), 0) FROM platform.billing.events)`,
and the same predicate in the audit/catalog/policy/auth/upload/odata/fleet tasks.

## 1. The problem in one paragraph

`WHERE ingest_ms > (SELECT COALESCE(MAX(ingest_ms), 0) FROM target)` is
decorrelated into a CROSS join against a one-row leg (`_decorrelate`,
uncorrelated branch). JoinAlgorithmStrategy builds that leg first
(`_single_row_leg`) and the runtime one-sided band bound prunes the outer scan
(RUNTIME_MINMAX_FILTER_DESIGN.md §9.5). The plan-time meter
(`planner/data_processed.py`) cannot see the value, so it bills the outer
scan's referenced columns over every file. M1 works the value out during
planning from the target's manifest and puts a literal in the predicate, so
ManifestPruningStrategy prunes at plan time and the meter is right by its
existing definition.

## 2. What exists and is reused (read, not assumed)

| piece | where | what M1 takes from it |
|---|---|---|
| statistics-only answer | `optimizer/strategies/statistics_only_response.py` | the definition of "manifest-answerable": `is_simple_aggregate` (type gate: DATE/INTEGER/TIMESTAMP, not UINT64), `get_min_max_from_manifest`, `get_count_from_manifest`, `get_sum_answer_from_manifest`, the `stats_are_authoritative` LAW and the `has_deletes()` rule |
| subquery plan | the SUBQUERY expression's `.value`, a BOUND `LogicalPlan`; its Scan carries `manifest` from binding (`binder/dataset.py` ~L1894, `context.manifests[alias]`) | the manifest the value is read from; the SAME snapshot the runtime path would read |
| one-row proof | `decorrelate_subquery._emits_exactly_one_row` | an ungrouped Aggregate under Projects only: exactly one row, so no guard is needed and none is lost |
| expression folding | `constant_folding.fold_constants` | evaluates `COALESCE(<literal>, 0)` to a literal |
| plan-time pruning | `ManifestPruningStrategy` (after predicate pushdown) | unchanged: it sees `ingest_ms > <literal>` |
| EXPLAIN decisions | `OptimizationStrategy.record_decision` | how a fold and a refusal show |

## 3. Where the fold lives

A new optimizer strategy, `ScalarSubqueryFoldStrategy`
(`optimizer/strategies/scalar_subquery_fold.py`), Python planning only. It runs
**immediately before DecorrelateSubqueryStrategy** (which today states it runs
first; its docstring and `_validate_strategy_order` are updated to say it runs
second, after the fold).

Why before, and not a branch inside `_decorrelate`:
- after decorrelation the subquery is a join leg; recovering "this leg is a
  foldable scalar" from a join is reverse engineering. Before, it is still a
  SUBQUERY node holding its own plan.
- a folded subquery never becomes a join, so `_guard_scalar_cardinality`,
  `_single_row_leg` and the runtime band are never involved: the refusal path
  is byte-for-byte today's path.
- `decorrelate_subquery.py` is 3,800 lines; the fold is independent of it.

What it does, per Filter node (see D3 for scope):
1. Find each SUBQUERY node in `condition` that is a scalar subquery (not the
   one under EXISTS / IN / ANY / ALL — reuse `_filter_find_subquery`'s rule).
2. Check the embedded plan against the accepted shape (§4) and the guards (§5).
   Any failure → leave the node alone, record the refusal reason.
3. Read the aggregate's value with the statistics-only helpers.
4. Substitute it as a literal for the AGGREGATOR inside the subquery's output
   expression and `fold_constants` it. The result must be a LITERAL node, else
   refuse (an expression that does not fold to a constant is not a value).
5. Replace the SUBQUERY node with that literal, typed as the subquery's
   **bound output column type** (so the comparison's binding is unchanged).
   Rewrite the Filter's `columns` accordingly; write the node back through the
   plan (`plan[nid] = node`) per the mutation contract.

## 4. Accepted shape (all must hold)

```
[Project]* ── Aggregate (ungrouped, exactly ONE aggregate) ── [Project]* ── Scan
```

- exactly one Scan, with a non-None manifest;
- no Filter, Join, Unnest, Union, Distinct, Limit, Order, AggregateAndGroup,
  Window, ScalarSubqueryGuard anywhere in the embedded plan;
- the aggregate passes `is_simple_aggregate` (the statistics-only gate, ONE
  definition) and its parameter is a bare IDENTIFIER of a scan column, by
  identity (the same check `StatisticsOnlyResponseStrategy.complete` makes);
- the subquery has exactly one output column;
- no node in the embedded plan carries an `is_outer_reference` identifier.

Comparator does not matter: the fold is a value substitution, so `>`, `>=`,
`<`, `<=`, `=`, `BETWEEN` operands all fold the same way (see D4).

## 5. Refusal guards (refuse, never approximate)

Each refusal leaves the SUBQUERY node untouched: today's decorrelate → cross
join → runtime band path runs. Never a wrong answer, only an unfolded bill.

| # | guard | why | check |
|---|---|---|---|
| G1 | target has merge-on-read deletes | bounds describe a superset; MAX may be a deleted row → watermark too high → rows skipped **forever** | `manifest.has_deletes()` → refuse MIN/MAX/COUNT(col)/SUM/AVG (D2 on COUNT(*)) |
| G2 | stats not authoritative | refresh-written stats describe the past | `manifest.stats_are_authoritative` (already inside the helpers) |
| G3 | a file does not bound the column | see §5.1 — **today's helper skips it silently** | new exact check, §5.1 |
| G4 | value unknown | helper returns None | refuse |
| G5 | subquery has any predicate | the manifest cannot answer `MAX(x) WHERE y = …` exactly unless every file is wholly in or out, which is rarely provable | any Filter → refuse (D5) |
| G6 | correlated | value depends on the outer row | any `is_outer_reference` → refuse |
| G7 | more than one row possible | GROUP BY / HAVING / DISTINCT / LIMIT / no aggregate | shape (§4); an ungrouped aggregate is exactly one row by proof |
| G8 | output expression does not fold to a literal | not a constant | `fold_constants` result is not LITERAL → refuse |
| G9 | type gate | ordinal bound ≠ value (FLOAT, UINT64, strings) | `is_simple_aggregate`, unchanged |

### 5.1 G3: a hole in the existing MIN/MAX answer (found while reading)

`extreme_ends` (`src/cpp/planner/manifest_estimates.hpp:558`) folds every
file's ends and **skips a file whose end is absent**. A file that has non-null
values but no bound for the column (a parquet footer written without column
statistics: `file_ends` takes footer bounds only when `has_footer`, with no
fallback to manifest bounds) therefore drops out of MAX. The answer is then the
max over the other files — **too low**, not unknown.

- For the statistics-only `SELECT MAX(x) FROM t` this is a wrong answer today
  (pre-existing; I have not shown it occurring on a real dataset).
- For M1 it is worse: a too-low watermark re-reads already-processed rows and
  the derived INSERT duplicates them.

The exact condition: every file either has a present end, or provably holds no
non-null value for the column (`null_count == record_count`, both known). An
empty file list is exact (D6). See D1 for where the check goes.

## 6. Snapshot and the single-writer precondition

The value is read from the manifest bound at planning, i.e. the target
snapshot current at bind time. **This is not new**: the runtime band path also
reads the target through that same bound manifest — it just evaluates MAX
later, over the same files. So folding introduces no staleness the runtime path
does not already have; it moves evaluation earlier by the plan→run interval,
over the same snapshot.

The precondition both paths share, now stated: a watermark task is correct only
if **it is the single writer of its target** and fires are serialised per
target. Two concurrent fires (or another writer committing rows above the
watermark between bind and commit) can skip or duplicate rows under either
path. The engine cannot check this (it does not know the statement is a
watermark task); it is a property of how xb500 provisions tasks. It goes in the
strategy docstring and in xb500's task docs, not in a runtime check (D7).

## 7. EXPLAIN and telemetry

- Fold: `record_decision("scalar subquery", "folded from manifest: MAX(ingest_ms) = 1765093212345 over 412 files")`.
  Snapshot id added if the catalog connector exposes it on the scan (D8).
- Refusal: `record_decision("scalar subquery", "not folded: target has merge-on-read deletes")`
  (one line per refused subquery, reason = the first guard that failed).
  Silent refusal would hide exactly the case a user chasing a large bill needs
  to see.
- Counter: `optimization_scalar_subquery_folded`.
- EXPLAIN's plan shows the literal in the predicate and no `$scalar-*` join.

## 8. Billing consequences

- Outer scan: billed after plan-time pruning → ~1 file + 10 MB floor. This is
  the point.
- Target scan: **disappears from the plan.** The direct statistics-only answer
  (`SELECT MAX(x) FROM t`) keeps a `$one_row` scan and so bills the 10 MB
  floor; a folded subquery would bill nothing for the target. And
  `plan_relations` (the billing event's relation list) would no longer name the
  target. See D9.

## 9. Tests (after rulings)

- sqllogictest: folded and refused shapes return identical results to the
  unfolded path (MAX, MIN, COALESCE(MAX, 0), empty target, `>`, `>=`, `<`).
- Meter: a multi-file catalog-style dataset; `read_bytes` with the fold is the
  one-file figure; with the subquery made unfoldable it is the whole table.
- One test per guard G1, G3, G5, G6, G7, G8, G9 asserting NO fold (decision
  line says "not folded: <reason>") and the correct answer.
- `make q`, `make slt`.

## 10. Decisions for the architect

| # | question | options | recommended default |
|---|---|---|---|
| D1 | G3 (file with values but no bound): where is it checked? | (a) fix `extreme_ends` in the shared native helper so it returns "unknown" — fixes `SELECT MAX` too; (b) M1-only stricter check, leave stats-only as is and report it | **(a)** — one definition of "manifest-answerable", and the hole is a wrong answer in both places. It is an adjacent fix, so it needs your yes |
| D2 | Deletes (G1): blanket refuse, or reuse stats-only's rule (COUNT(*) stays exact under deletes) | blanket / reuse | **reuse** — same definition as stats-only; MIN/MAX refuse under deletes either way |
| D3 | Where in the query does it fold? | Filter conditions only (WHERE/HAVING) / also SELECT list and JOIN ON | **Filter only** — the billing purpose; widen when asked |
| D4 | MIN, and `>=`/`<`/`<=`/`=` forms | in / MAX + `>` only | **in** — the fold is a value; comparator-specific code would be extra code |
| D5 | Subqueries with any predicate (G5) | refuse all / fold when the manifest proves every file wholly in or out | **refuse all** in M1 |
| D6 | Empty target (zero files, record_count 0): fold MAX to NULL (→ `COALESCE(NULL, 0)` = 0)? | fold / refuse | **fold** — exact, and it is every task's first fire |
| D7 | Single-writer precondition | document only / engine check | **document only** — the engine cannot know a task is a watermark task, and the runtime path has the same precondition today |
| D8 | Target snapshot id in the EXPLAIN decision line | yes, if the connector exposes it / no | **yes** if available without new plumbing; otherwise file count only |
| D9 | Target's bill and relation list once the scan is gone | (a) target bills nothing and leaves `relations`; (b) record folded relations on the plan context: each bills `MINIMUM_BILLED_BYTES` and is listed in `plan_relations` | **(b)** — matches the direct `SELECT MAX` (which bills the floor) and keeps the relation list honest. NOTE: the direct statistics-only answer already drops the relation from `plan_relations` (scan renamed `$one_row`) — pre-existing, reported, not fixed here unless you say so |
| D10 | Aggregates beyond MIN/MAX | MIN/MAX only / every aggregate stats-only answers (COUNT, SUM, AVG) | **every aggregate stats-only answers** — reusing its gate is less code than narrowing it |
| D11 | Kill switch variable | none / add one | ~~none~~ **REVERSED 2026-12-07: add one** — every optimizer strategy has an entry in `_STRATEGY_DISABLE_FLAGS`; `FEATURE_DISABLE_SCALAR_SUBQUERY_FOLD` |
| D12 | Connectors | catalog datasets only / any scan with an authoritative manifest | **any authoritative manifest** — correctness is the manifest's property, not the connector's |

## 11. Pre-existing issues found (reported, not fixed)

1. `extreme_ends` skips files with no bound → statistics-only `MIN`/`MAX` can
   answer over a subset of files (§5.1). Not reproduced on real data.
2. The statistics-only rewrite renames the scan to `$one_row`, so
   `plan_relations` omits the relation `SELECT COUNT(*) FROM t` read (D9).

## 12. What was built (2026-12-07)

- `optimizer/strategies/scalar_subquery_fold.py` — `ScalarSubqueryFoldStrategy`,
  position 1, before DecorrelateSubquery. Refusals return a reason (no exceptions)
  recorded as `not folded: <reason>`; folds as `folded from manifest: …`. Counter
  `optimization_scalar_subquery_folded`.
- D1: `extreme_ends` (`src/cpp/planner/manifest_estimates.hpp`) refuses when a file
  missing a bound is not proven empty/all-null. `NativeManifest.extremes` /
  `Manifest.min_max` now return `None` for UNKNOWN and `(None, None)` for "no value",
  so D6 (empty target folds to NULL) is exact. The statistics-only MIN/MAX answer
  goes through the same check.
- D9: `PlanContext.folded_scans`; `data_processed.py` bills each the minimum, reads
  zero, and lists its relation (`iter_scan_nodes` and `_meter_nodes`).
- Tests: `tests/integration/test_scalar_subquery_fold_local.py` (production catalog
  path: fold + meter equal to the hand-written literal; G1, G5, G6, G7, G8, G9 refuse
  and stay exact), `tests/unit/models/test_catalog_manifest_rows.py` (G3 via
  `min_max`), `tests/tools/sqllogictest/tests/results/scalar_subquery_fold_01.slt`.
- Measured on a 3-file source (local catalog): `read_bytes` with the fold equals the
  literal `ingest_ms > 2500` query, one third of the whole-table read.
