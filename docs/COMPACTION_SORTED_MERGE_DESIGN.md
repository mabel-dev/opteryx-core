# Compaction — Merge Pre-Sorted Inputs Instead of Sorting Them

**Status: BUILT 2026-12-09 ("Build as proposed": D-1 … D-6 as in §9).** Measured on the
two production `common_crawl_one_crawl` inputs (10,158,080 rows), 6.5 GiB / 2 workers:
charged peak 3.97–4.18 GB → **0.91 GB**, RSS peak 5.6–5.7 → 2.5 GiB, 16 s → 7.5 s, no
spill. 14.5 GiB / 4 workers: 0.92 GB, 7.8 s.

A sort-aware `OPTIMIZE` pass whose input files are each already sorted on the
clustering key does not need a sort. It needs a streaming k-way merge of the
files, reading each one's row groups in order. Memory then becomes
k × (one decoded row group + read-ahead) + the output chunks in flight, a fixed
amount per input file. It is no longer a fraction of the pass. Nothing is
spilled, and the input is read once.

---

## 1. Motivating failure

`OPTIMIZE TABLE opteryx.test.common_crawl_one_crawl` runs every 6 h on the
background pool. Between 2026-12-07 18:25 and 2026-12-09 12:25 UTC, 5 of its 8
runs were OOM-killed on `worker-us-e1-s-sl7r`. That node is an n4a-standard-2
(8 GB): its container cap is 6,979,321,856 bytes (6.5 GiB), with
`MAX_EXECUTION_WORKERS=2` and `WORKER_POLICY=small`. In the 10 minutes before
the 12:25 run, the idle container was already charged a mean of 4.62 GB.

The pass (`EXPLAIN OPTIMIZE TABLE`):
`combine-split/sort-aware, 2 of 436 files, 8236 MB, -> 3 output(s), reason overlap-decluster`.
That is 10,158,080 rows, 31 columns (27 VARCHAR), clustered on
`url_host_registered_domain`. The plan is Parquet Read, then Sort (external,
spilled), then Compaction Commit.

**Measured** (2026-12-09, Mac). Harness: OpteryxConnector + opteryx_catalog on
local disk, the two real prod files, a streaming output IO like the GCS stream,
and the engine sized for the node through the same formulas: chunk cache,
`IO_BUDGET_PERCENT`, `slab_pool_budget_for`, spill at `file://`. "Charged" is
`process_memory_charged`, sampled every 50 ms.

| container / workers | SORT_RUN_BYTES | charged peak | macOS RSS peak | spill written |
|---|---|---|---|---|
| 6.5 GiB / 2 | 1 GiB (default) | 3.97–4.18 GB | 5.6–5.7 GiB | 3.9 GB |
| 6.5 GiB / 2 | 512 MiB | 2.75 GB | 4.47 GiB | — |
| 6.5 GiB / 2 | 256 MiB | 3.75–4.11 GB (merge, 34 runs) | 5.5 GiB | — |
| 14.5 GiB / 4 | 1 GiB (default) | 4.21 GB | 6.0 GiB | — |

**The inputs are already sorted.** Both files were written by an earlier
sort-aware pass:
- Every row group's `url_host_registered_domain` carries rugo's
  `sorting_columns` claim (`is_sorted=True`, ascending), 77 and 78 row groups.
- A full read of the key column finds **0 order breaks** across 5,046,272 and
  5,111,808 rows.

The pass sorts 8.2 GB to produce an order that a two-cursor merge produces with
no sort at all.

---

## 2. What exists today

| Fact | Source |
|---|---|
| OPTIMIZE desugars to `SELECT * FROM x ORDER BY <cluster cols>` under `CompactionCommitStep`. The Order node is removed for a brute plan only. | `logical_planner.py` `plan_optimize_table`; `compaction_planning.py` `_drop_order` |
| `CompactionPlanningStrategy` already reads footers in one batched acquisition for layout debt (`_mark_layout_debt`), only when that knob is on. | `compaction_planning.py` |
| A sort-aware pass's output claims `sorted_by=<primary key>` on every row group (DataFileStream → writer → `sorting_columns`). Compaction is the only engine writer that sets it. | `compaction_commit.pyx`, `data_file_stream.pyx`; INSERT/MERGE pass none |
| A reader trusts `sorting_columns` only from a rugo-written file (`created_by` gate) and surfaces it as `ColumnStats.is_sorted / sort_descending / sort_nulls_first`. rugo never verifies the claim. | `rugo/src/parquet/metadata.hpp`, `rugo/parquet.py` `sorted_by` |
| Row-group min/max cannot prove order ACROSS row groups. BYTE_ARRAY bounds over 16 bytes are cut (lower ≤ value, upper strictly >), and a key spanning a row-group boundary gives `max == next min`. On the two prod files the stats show 22 and 12 "overlaps" where the data has none. | `_parquet_writer.hpp` `truncate_stat_*`; measured |
| `merge_sorted_runs(nruns, spec, chunk_rows, nthreads, emit_cols, next, stage, emit, err)` is generic over `next(r, block)`. The ordering loop is serial; gathers run on a team a wave at a time. Resident: each run's current block and key lanes, plus ≤ nthreads planned chunks. It does **not** check that a run is sorted. | `draken/morsels/sort.hpp` |
| A sorted result reaches the sink through a pipeline pinned to dop 1 (`set_pipeline_dop(p2, 1)`), which preserves morsel order to the queue. | `compiler.py` SortNode |
| The parquet scan submits row groups in work-item order across a shared in-flight window (18 here) and receives them in completion order. It has no per-file ordered mode. | `native_parquet_scan_source.hpp` |
| SORT_SPILL_DESIGN resolved its D-2 as "the buffer hand-off, not a lazy `MergeSource`". This proposal is a lazy merge **source**, over input files rather than spill runs. | `docs/SORT_SPILL_DESIGN.md` |

---

## 3. Shape

```
before:  Parquet Read ──► Sort (runs → spill → merge) ──► Exit ──► Compaction Commit
after:   Sorted Merge Read (k ordered file cursors → merge) ──► Exit ──► Compaction Commit
```

### 3.1 Planning: the decision and where it is recorded

`CompactionPlanningStrategy.complete`, after selection returns a **sort-aware**
plan:

1. Read the selected files' footers in one batched acquisition, as
   `_mark_layout_debt` already does. These are the same footers the scan reads
   next, so the footer cache usually holds them.
2. The pass is **merge-eligible** when ALL of the following hold:
   - every selected file is parquet, written by rugo;
   - every row group of every file claims `is_sorted` on the clustering key,
     with the direction and null placement the plan's ORDER BY uses;
   - the relation has a **single** clustering column (D-3).
3. Eligible: replace the Order node with a `SortedMerge` step carrying the same
   order-by. Not eligible: leave the Order node alone, which is the path that
   exists today.
4. Record it either way, with the counts:
   `record_decision("compaction", "sorted merge: 2 of 2 inputs sorted on url_host_registered_domain")`
   or `"sort: 1 of 3 inputs unsorted (<path>)"`.

`EXPLAIN OPTIMIZE TABLE` therefore shows which path a pass takes before it runs.
This is a plan-time choice between two plan shapes, made from facts the files
state about themselves. It is not a runtime fallback.

### 3.2 Execution: `NativeSortedMergeSource`

A new engine Source in `src/cpp/engine/`, compiled for `SortedMerge`. Its child
must be the narrowed compaction scan with nothing between them; anything else
fails compile loud (`_unsupported`).

- **Reuses the scan, not a copy of it.** It is built from the same
  `NativeScanPlan` and the same `NativeScanColumnBuilder` decode. Delete
  admission, row identity, absent columns and the embedding column behave
  exactly as on the scan. Only two things differ:
  1. **Submission is per file and demand-driven.** File r's row group i+1 is
     submitted when the merge consumes row group i (read-ahead depth `d`,
     §4).
  2. **Results are routed to their file's slot,** not to the shared completion
     queue.
- **The merge is draken's `merge_sorted_runs`.** Its `next(r, block)` hands back
  file r's next decoded row group in row-group order. One comparator
  (`sort_key_less`) and one merge for both the spill runs and this. The loop is
  monolithic (it drives `emit`), so it either runs on the Source's own thread
  feeding a bounded hand-off, or is restructured into a stateful merger with
  `next_chunk()` that `merge_sorted_runs` itself is rebuilt on, so there is no
  second copy (D-4).
- **The order is verified as it is consumed.** For each input, every key must
  be ≥ the previous key of that input, within a block and across the block
  boundary. This uses the key lanes `build_sort_keys` already builds, so the
  cost is one comparison per row. A violation fails the statement:

  `file <path> row group <n> claims sorting on <col> but row <i> is out of order`

  The stream's existing `abandon` removes the outputs, and nothing commits.
  The claim was false, so the result would have been a mis-sorted file stamped
  as sorted. That is a bug in a writer, not something to work around (D-2).
- **Output is unchanged.** Chunks are stamped sorted (`stamp_sorted_chunk`) and
  leave through a pipeline pinned to dop 1. The sink is
  `CompactionCommit → DataFileStream`, as today.

### 3.3 Scope

- Only sort-aware compaction passes.
- An ordinary `SELECT … ORDER BY` over clustered files could use the same Source
  later. That is out of scope here and not designed.
- Brute passes do not sort today and are untouched.

---

## 4. Memory

Resident, all of it fixed per pass shape and none of it proportional to pass
bytes:

```
  k × (1 current + d read-ahead) decoded row groups      # per input file
+ ≤ nthreads planned output chunks + their gathers
+ DataFileStream's one row-group batch + writer upload chunk (32 MiB)
```

At this width a 65,536-row group is about 23 MB by the footer's
`total_byte_size` and about 55 MB in the manifest's estimate unit (8.6 GB / 155
row groups). With k = 2, d = 1 and dop 2 that is about 6–8 row groups: roughly
**0.2–0.45 GB**, against 3.97–4.18 GB measured for the sort. This is an
estimate; §7 says what to measure.

**k is the one input that still grows.** Selection's pass budget (2.1 × max
file size) and the sort-aware floor (500 MB) allow up to ~17 inputs in a
regular pass, and many more under FINAL (25 GB). At d = 1 that is
17 × 2 × 55 MB ≈ 1.9 GB.

The read-ahead is therefore bounded by bytes: `d = 1` only while
k × 2 × est_rg_bytes ≤ budget, otherwise `d = 0` (decode on demand, no overlap).
If k × est_rg_bytes alone exceeds the budget, the pass is not merge-eligible
and takes the sort path. Which budget, and whether selection should cap k
instead, is D-5.

---

## 5. I/O and time

- The input is read once. There is no spill: on this pass that removes 3.9 GB
  of lz4 spill writes and 17 GB of mmap'd read-back.
- Decode parallelism falls from the scan's 18-row-group window to
  k × (1 + d) in flight. On a 2-file pass decode may become the limit. Today's
  pass decompresses in 2.1 s of CPU across 155 row groups, out of 16 s total
  (Mac), so that is plausible to absorb. Not measured.
- The merge loop's comparisons are the same work the sort's final merge already
  does. The sort and run-encode phases disappear.

---

## 6. What does not change

- Selection rules, pass budget, outputs and their sizes (DataFileStream rolls at
  `TARGET_SIZE_BYTES`), the ordering claim written on outputs, the lease, the
  commit, the vacuum.
- Unsorted inputs still go through `SortSink`, with the memory profile in §1.
  That path's budget problems (run size fixed at 1 GiB on every node; merge
  memory growing with the run count) stay open and are **not** fixed by this
  design.

---

## 7. Test and measurement

- **Unit (engine):** k sorted inputs merge to the same rows, in the same order,
  as the sort path, for k = 1, 2 and 5:
  - ties across files;
  - a key spanning row groups;
  - empty row groups after delete admission;
  - deleted rows.
- **Unit (fail loud):** an input whose row group claims `is_sorted` but holds an
  out-of-order row fails with the file, row group and row, and commits nothing.
  Write it with rugo's `sorted_by`, which is unverified, so the claim can be
  forged.
- **Planner:** EXPLAIN shows `Sorted Merge` when every input claims the key and
  `Sort` when any does not. The recorded decision carries the counts.
- **Integration:** `tests/integration/test_optimize_local.py` style (local
  catalog stack): a clustered dataset compacted twice. The second pass takes
  the merge path, and the result equals the first pass's rows.
- **Measurement:** the scratchpad harness from §1 (same two prod files, 6.5 GiB
  and 14.5 GiB sizing). Report charged peak, RSS peak and time, before and
  after.

---

## 8. Not covered

- How common merge-eligible passes are across the fleet. I expect overlap
  declusters of earlier sort-aware outputs (like this one) to dominate, but
  only this pass was checked. The `record_decision` counts in §3.1 will show it
  per pass once built.
- Linux cgroup charge (page cache from spill, mmap'd inputs) was not measured.
  This design removes spill entirely on eligible passes.
- sl7r's 4.6 GB idle charge (anon vs file) is unexplained, and it sets the real
  headroom on that node.

---

## 9. Decisions

| # | Decision | Proposal |
|---|---|---|
| D-1 | Add a lazy merge Source over input files (SORT_SPILL D-2 chose the buffer hand-off for spill runs) | Yes, for compaction passes only |
| D-2 | A false `is_sorted` claim found mid-merge | Fail the statement loud; no fallback to the sort |
| D-3 | Multi-column clustering keys | Out of scope: the writer claims only the primary column, so a multi-column pass takes the sort path |
| D-4 | Run `merge_sorted_runs` on a Source thread, or restructure it into a stateful `next_chunk()` merger it is itself rebuilt on | Restructure: one merge, no extra thread |
| D-5 | Read-ahead/eligibility budget for k inputs | Derived from the container, like `GROUPBY_SPILL_BYTES`; or selection caps k. Built: `SORTED_MERGE_BYTES`, unset = container / 8; the resident estimate is the sum of each file's largest row group (footer `total_byte_size`) |
| D-6 | Where eligibility is decided | `CompactionPlanningStrategy`, so EXPLAIN shows it |
