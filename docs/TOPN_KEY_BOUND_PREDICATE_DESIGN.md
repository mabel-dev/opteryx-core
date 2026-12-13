# Top-N key bound predicate — a proven `k >= T` pushed into the read

**Status:** BUILT (2026-12-13). D2, D3 ruled yes; D1, D4, D5 agreed with "Yes, build it". As-built notes in §9.
**Covers:** both shapes
- **A** `SELECT … FROM t ORDER BY k [ASC|DESC] LIMIT n` (rows)
- **B** `SELECT k, … FROM t GROUP BY k ORDER BY k [ASC|DESC] LIMIT n` (groups)

**Builds on:** `GroupLimitKeyBoundStrategy` (delivered, shape B for integer/string keys),
`TopNManifestPruningStrategy` (delivered, shape A file pruning by bounds + record counts),
`docs/TOPN_RUNTIME_BOUNDARY_DESIGN.md` (delivered, runtime row-group skipping).

---

## 1. Motivation (measured, 2026-12-13)

```sql
SELECT * FROM benchmarks.clickbench.hits_rugo VERSION AS OF 1797103029927
ORDER BY "EventTime" DESC LIMIT 200
```

Plan: `Heap Sort (LIMIT 200)` directly over `Parquet Read`; `topn scan pushdown | applied`.
`TopNManifestPruningStrategy` runs (every guard passes: authoritative stats, no deletes,
0 NULLs, no predicate) and **prunes nothing**. The manifest (8 files, 99,997,497 rows,
32-bin histograms; dump at `scratchpad/manifest.json` for this session):

| file | rows | rgs | EventTime min | max | rows in bin 30 (≥ lower edge) |
|---|---|---|---|---|---|
| 0 | 14,155,776 | 216 | 07-01 20:00 | 07-31 19:59 | 1,580,100 (≥ 07-30 20:46) |
| 1 | 16,515,072 | 252 | 07-01 20:00 | 07-29 19:59 | — |
| 2 | 12,845,056 | 196 | 07-02 20:00 | 07-29 19:59 | — |
| 3 | 12,582,912 | 192 | 07-02 20:00 | 07-29 19:59 | — |
| 4 | 13,631,488 | 208 | 07-01 20:00 | 07-31 19:59 | 687,509 |
| 5 | 13,893,632 | 212 | 07-01 20:00 | 07-31 19:59 | 916,212 |
| 6 | 13,107,200 | 200 | 07-01 20:00 | 07-31 19:59 | 310,889 |
| 7 | 3,266,361 | 50 | 07-01 20:00 | 07-31 19:59 | 71,513 |

Every file spans the month, so a bound built from file **min/max + record_count** sits at
07-01 and proves nothing. The histogram proves ≥ 200 rows at or after ~07-30 18:00 (bin 30
lower edge minus the §4 margin). Files 1–3 end 07-29 19:59 and cannot hold a top-200 row:
**3 of 8 files, 41.9M of 100.0M rows, 640 of 1526 row groups** are provably out.

Pruning those files is half of it. Expressed as a **predicate pushed into the read**,
the same bound also:
- prunes row groups in the kept files by exact footer min/max from the first submission,
  so DESC no longer scans the oldest data with a loose runtime boundary;
- filters rows inside rugo, so only rows ≥ T enter the engine;
- under late materialisation, decodes the other 104 columns only for survivors.

## 2. The rule (both shapes)

Find a literal T such that the answer is **provably** inside `k >= T` (DESC) or `k <= T`
(ASC), and insert `Filter(k >= T)` directly above the Scan **before PredicatePushdown**.
This is exactly `GroupLimitKeyBoundStrategy`'s mechanism; the ordinary pushdown, manifest
pruning and the reader's row-group pruning do the skipping. The HeapSort / aggregate above
is untouched and makes the final cut, so the filter can only lose rows if T is wrong —
**T must be a proof, never an estimate.** An estimated T is a wrong answer, not a slower one.

Common abandon conditions (silently, no behaviour change):
- the chain is `Limit → Project* → Order → Project* → [AggregateAndGroup → Project*] → Scan`,
  nothing else (a Filter, Join, HAVING, DISTINCT removes rows/groups and voids "at least K");
- the Scan has no predicate, limit or top-N spec; manifest authoritative, no deletes;
- the leading ORDER BY key is a bare column of the scan; K = LIMIT + OFFSET;
- NULLs sort first and the key has NULLs in the manifest (the NULLs are the answer).
  NULLs sorting last need nothing: the proof counts non-null rows only;
- FLOAT keys (NaN), as everywhere else;
- the bound prunes nothing (no file or row group lies wholly beyond T).

Ties are safe: `>=` keeps every row equal to T.

## 3. Shape A — rows (`ORDER BY k LIMIT n`)

**Proof obligation:** at least K non-null rows have `k >= T` (DESC; ASC mirrors).
A unit (file, row group, histogram bin) contributes its non-null row count only when its
**whole** value range is ≥ T. T = the largest candidate edge where the contributions reach K.

Witness tiers, each exact for what it claims:

| tier | unit | range | count | available today |
|---|---|---|---|---|
| A1 | file | manifest min/max | `record_count − null_count` | yes, catalog + filesystem. This is `TopNManifestPruningStrategy`'s algorithm; **0 files on hits_rugo** |
| A2 | row group | footer min/max | footer `num_rows − null_count` | partly: `row_group_key_bounds` returns `(lo, hi, proven_distinct)`, **no row counts**; served by the filesystem connector only (§6 D3) |
| A3 | histogram bin | `[lo + i·span/31 − m, …]` | bin count | data is in the manifest; **requires the §4 contract** (D2) |

Bins: the writer maps `v → int((v − min)/span · 31)`, so bin i covers
`[min + i·span/31, min + (i+1)·span/31)` and bin 31 holds only values equal to max.
Counts sum to the file's non-null count exactly (largest-remainder rounding); per-bin
placement is exact only in the unbounded writer mode (§4).

**Interaction with existing strategies:**
- After pushdown the Filter is a scan predicate, so `TopNManifestPruningStrategy` and
  `LimitFilesPruningStrategy` bail on `node.predicates`. That is correct and needs no tag:
  `ManifestPruningStrategy` drops files with `max < T`, a superset of what A1 drops.
  (Earlier in the conversation I suggested tagging the predicate; with the file tier inside
  this rule, the tag is unnecessary.)
- `TopNScanPushdownStrategy` still stamps: the Filter is absorbed into the scan, so the
  HeapSort is adjacent to the Scan again. To verify in build: the runtime boundary and the
  latmat path both arm for a scan carrying a predicate (Q24 is that case today).
- If A1 is the file tier of this rule, `TopNManifestPruningStrategy` is redundant and should be
  deleted in the same change (D5).

## 4. The histogram error-bound contract (A3 only)

`opteryx_catalog/catalog/manifest.py::_redistribute_histograms` (the accumulator's BOUNDED
mode) assembles the file histogram from per-row-group 256-bin histograms by proportional
redistribution: "error per source bin is bounded by one fine-bin width of that row group's
range: 1/256 of it". A3 is sound only if that sentence is a **guaranteed contract**:
- margin m = max over the file's row groups of `range/256`. The manifest does not carry
  per-row-group ranges; the safe stand-in is the file's `span/256` (≥ any row group's).
  hits_rugo: m ≈ 2.8 h;
- the contract must live in opteryx-catalog as a stated, tested invariant, and the manifest
  must say which mode wrote a row (exact vs bounded) or readers must assume bounded;
- the ANALYZE writer (`opteryx/operators/table_management/_analyze.py`) must meet the same contract.

Today this bound appears only in a code comment. Making pruning depend on it changes it
from documentation into a correctness invariant.

## 5. Shape B — groups (`GROUP BY k ORDER BY k LIMIT n`)

Already built for INTEGER and string keys by `GroupLimitKeyBoundStrategy`: witnesses are
values that **exist** (file and row-group mins/maxes), and K consecutive distinct witnesses
anchored at the sort end bound the window. Row counts and histograms are irrelevant here;
B needs ≥ K **distinct** keys, and a bin count proves only one distinct value per non-empty bin.

Gaps:
- **Temporal keys refused** ("temporals: unit encodings — not v1"). Admitting
  TIMESTAMP64/DATE32 is the same argument as the runtime boundary's 2026-10-12 admission
  (native timestamp decode never rescales; the stat and the value share the unit). Needs:
  `file_value_bounds` returning the int tag for them, the literal built in the column's unit,
  `row_group_int_bounds` accepting the physical int64. (D4)
- **Catalog tables get file-level witnesses only.** `supports_row_group_key_bounds` is set by
  the filesystem connector alone; `OpteryxConnector` doesn't serve it. On hits_rugo file
  witnesses collapse to ~5 distinct values (identical mins/maxes across files), so for any
  K > 5 B finds no window. ~1526 row groups would give ~3000 witnesses. (D3)

## 6. Decisions

| # | Decision | Recommendation |
|---|---|---|
| D1 | Where shape A lives | **AGREED 2026-12-13, BUILT.** Extend `GroupLimitKeyBoundStrategy` (same slot, same chain walk, same Filter insertion), with a row-count proof alongside its distinct-key proof. |
| D2 | Admit the histogram tier (A3) as a proof, making §4 a contract | **RULED YES 2026-12-13.** The §4 error bound becomes a stated, tested invariant in opteryx-catalog (and ANALYZE). |
| D3 | Catalog connector serves row-group key bounds **and row counts** at plan time (footer reads during planning; the files' footers are read by the scan anyway) | **RULED YES 2026-12-13.** Serves A2 and B. Plan-time footer IO to be measured on the 8-file case. |
| D4 | Admit TIMESTAMP64/DATE32 keys in B (and A) | **AGREED 2026-12-13, BUILT.** |
| D5 | Delete `TopNManifestPruningStrategy` once A1 is inside the new rule | **AGREED 2026-12-13, DONE.** Strategy, flag `disable_topn_manifest_pruning`, `Manifest.prune_files_for_topn` and native `prune_files_for_topn` deleted. |

## 7. Effect on the motivating query

- A1 alone: nothing (measured).
- A3 (D2): files 1–3 out at plan time; `EventTime >= ~07-30 18:00` pushed; row-group pruning
  in files 0, 4–7 against T from the first submission. **Measured (with A2), §9.**
- A2 (D3): likely tighter T (row groups whose min ≥ T sum to ≥ 200 quickly if the files are
  time-clustered within). Row-group ordering in these files is unverified.

## 8. Tests

- Proof matrix: ASC/DESC; NULLS FIRST with and without NULLs; ties at T spanning files;
  LIMIT + OFFSET; LIMIT larger than the row count (no bound); every tier alone and combined.
- Wrong-answer guards (each must produce identical results with the rule off):
  a filter above the scan; a JOIN; HAVING; FLOAT key; a bounded-mode histogram built to sit
  at the 1/256 error edge.
- Shape B: TIMESTAMP and DATE keys ASC/DESC; catalog row-group witnesses.
- `make q`, `make slt`, `make ci`; the existing `tests/integration/test_topn_runtime_boundary.py`
  and the group-limit key bound tests unchanged.

## 9. As built (2026-12-13)

- Native proof: `topn_row_bound` in `src/cpp/planner/manifest_prune.hpp` (one sweep over file
  and histogram events; strings by file; the planner takes DESC T = stored min, ASC T = max inc(stored max) over the files ranked up to the proving one). `Manifest.topn_row_bound`.
- Row-group refinement: `row_group_key_bounds` now returns `(min, max, proven_distinct,
  non_null_rows)`; parquet (filesystem and catalog `OpteryxTable`) fills the row count from the
  footer; skene and Vortex units claim no rows (`shortcut:` comments). DATE32 and UINT64 keys get
  no row-group witnesses.
- Shape A requires `connector.supports_predicate_pushdown`, no scan predicates, an authoritative
  manifest with no deletes, a non-FLOAT key, and for NULLS FIRST a column with zero NULLs.
- Contract tests: opteryx-catalog `test_bounded_histogram_error_bound_contract`; core
  `tests/unit/models/test_histogram_error_bound_contract.py` (native writer).
- Coverage given up by D5: plan-time file pruning for DECIMAL and BOOLEAN top-N keys
  (the runtime boundary still prunes those at row-group level).

Motivating query (`SELECT * ... ORDER BY "EventTime" DESC LIMIT 200`, 8 files, 886 row groups):
bound `EventTime >= 2013-07-30 17:57:01`, keeps 5 of 8 files and 97 of 886 row groups.

| | before | after |
|---|---|---|
| cold | 13.89 s (1.2 GB fetched) | 10.27 s (419 MB fetched) |
| warm (12 rounds, interleaved, GCS credential cached) | 0.355 s | 0.318 s |
| billing_bytes | 101.6 GB | 59.2 GB |

The earlier "warm 2.02 s -> 0.39 s" compared runs taken while the cache filled; it was the cache,
not the bound. Warm, the bound first cost +40 ms net: ~100 ms was a second `OpteryxGcsFileSystem()`
(an ADC resolve + token refresh per instance), fixed by caching the process credential in
`get_storage_credentials()`. Two-pass (latmat) vs one-pass with the bound on: no measurable difference.
