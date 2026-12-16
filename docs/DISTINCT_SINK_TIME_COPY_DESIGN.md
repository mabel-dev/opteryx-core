# DISTINCT: copy kept rows at sink time instead of retaining input morsels

Status: **KILLED 2026-12-16 by the D3 bar** (built as amended, measured, deleted; see
§8). Rulings: D1 (a), D2 yes, D3 as written; store amended to partition-ordered compact
morsels.

## 1. Problem

`DistinctSink` (`src/cpp/engine/native_group_sinks.hpp`) never copies a row while it
sinks. It records `(morsel, row)` references for each locally-new row and **retains
every input morsel that contained at least one**. `finalize()` dedups across workers
per hash partition, then pulls the survivors back out of those morsels with
`gather_rows` (`draken/morsels/sort.hpp:1855`).

Two costs follow, both largest exactly when DISTINCT is expensive (high NDV):

- **Memory.** At high NDV nearly every morsel has a new row, so nearly the whole
  projected input is held until finalize — every column, every row, not just the kept
  ones.
- **The finalize gather.** Survivors are read in random order across hundreds of
  retained morsels: cache-cold reads of fixed-width cells and string bytes.

## 2. Measured (Mac, `scratch.hits_rugo_262k`, `KVSTORE_LOCATION=` unset, 2026-12-16)

After the chunk-size change (65,536-row output), best of 5, interleaved:

| query | Opteryx | peak RSS | DuckDB (2026-12-15) | peak RSS |
|---|---|---|---|---|
| `DISTINCT UserID, SearchPhrase` (24.07M rows) | 0.321 s | 6.6 GB | 0.352 s | 4.5 GB |
| `DISTINCT UserID` (17.63M rows) | 0.143 s | 2.7 GB | 0.098 s | 1.0 GB |

New phase timers (CPU summed over threads), two-column query:

| phase | CPU | what |
|---|---|---|
| `fin_gather_ns` | 2.05 s | finalize `gather_rows` from retained morsels |
| `probe_ns` | 1.73 s | sink-side per-worker `CarcharSet` dedup |
| `hash_ns` | 0.37 s | `cxx_hash_c` + densify |
| `fin_dedup_ns` | 0.31 s | finalize cross-worker dedup |
| `apply_ns` | 0.24 s | retain morsel + partition push of refs |

The gather is the largest single phase; the retained morsels are the memory gap.
(`probe_ns` is §5's subject, not this design's.)

## 3. Proposal

In `sink()`, after the local dedup, **copy each locally-new row's output columns into
the worker's per-partition store**, then drop the morsel reference. No morsel is
retained past `sink()`.

- Per partition `p` (the existing `gb_part(h)` bucketing, kGBParts = 64): the dedup
  hash plus one column store per output column — fixed-width cells, string slots with
  long-string bytes in an arena, lazy validity.
- `combine()`: unchanged in shape — queue each worker's partition stores (moves under
  the mutex, O(kGBParts)).
- `finalize()`: per partition, in parallel as today — cross-worker dedup on the hashes,
  then emit 65,536-row morsels by copying survivors out of the partition's stores. The
  reads are now sequential within each worker's store (survivor indices ascend), not
  scattered across the whole input.

This is the layout GroupBySink already uses for its keys: `GroupKeyColumn`
(`GBSegArray` raw cells/slots + `GBArena` for long strings + lazy validity, R1 of
`docs/GROUPBY_REDESIGN_2026_10_12.md`), and its finalize already emits keys from
queued per-worker stores by reference (`keyref` → `gather_key_column`).

### What it costs

- **Cross-worker duplicates are copied, then discarded.** A row new to worker A and
  also new to worker B is copied twice; one copy is dropped in finalize. The ratio
  Σ(local distinct) / (global distinct) decides this. It is ~1 at high NDV with
  little overlap and up to `dop` when every worker sees every key. At low NDV the
  absolute amount is tiny (few distinct rows); the bad case is mid-NDV keys spread
  evenly across all files.
- **The copy moves into `sink()`.** It runs while the morsel is hot in cache and in
  the parallel phase, but `sink()` gets slower; the bet is that this is cheaper than
  the cold random gather it replaces.
- **Final output is still one more copy** (store → output morsel). An emit that hands
  the store's segments over as the output vectors (no copy) is possible later where
  survivors are a contiguous run; not proposed here.

### What it gains (expected, unmeasured)

- Peak memory falls from "projected input" to "Σ(local distinct rows) × output width".
- `fin_gather_ns` shrinks: sequential reads of compact stores instead of random reads
  of the whole input.

## 4. DISTINCT ON and key types

- **DISTINCT ON** (`on_idx` non-empty) outputs non-key columns too — the store holds
  every output column, not just the key columns, and "the kept row" is whichever row
  first won the local dedup, as today. No semantic change.
- **Types.** Today's gather handles any type `gather_rows` handles. GroupBySink's key
  store rejects some key types ("unsupported GROUP BY key column type",
  native_group_sinks.hpp:5176). The store used here must cover every type
  `gather_rows` covers, or the change narrows what DISTINCT accepts — a regression.

## 5. Not in scope

- **Per-worker dedup cost (`probe_ns`, 22% of profile samples).** One unpartitioned
  `CarcharSet` per worker that never flushes. GroupBySink solved the same problem
  with an adaptive flush (`kGBFlushGroups`) and raw mode. Follows this change, because
  whether a worker dedups locally at all changes once rows are copied at sink time
  (in raw mode the sink copies every row and finalize does all the dedup).
- **Other sinks' 131,072-row output chunks** (GroupBy, Sort, window). Separate
  decision; unmeasured.

## 6. Decisions for the architect

**D1 — Build a DistinctSink store, or route DISTINCT through GroupBySink?**

- **(a) DistinctSink gets its own per-partition store** built from GroupBySink's
  storage types (`GroupKeyColumn`/`GBSegVec`/`GBArena`), extended to every type
  `gather_rows` handles. One operator, one code path, scope limited to this sink.
- **(b) Route plain `DISTINCT` (and no-aggregate `GROUP BY`) to GroupBySink with zero
  aggregates.** Gets the store, adaptive flush, raw mode, ticket table and radix merge
  for free — i.e. it would also cover §5's `probe_ns`. But: today's compiler routes
  the no-aggregate GROUP BY the *other* way (into DistinctSink, compiler.py ~2775), and
  GroupBySink refuses "an aggregate node with no aggregates"; DISTINCT ON's carried
  columns and GroupBySink's narrower key-type set mean DistinctSink would stay for
  those, so DISTINCT would have two operators chosen by query shape at plan time.

Recommendation: **(a)**. (b) is bigger, reverses an existing routing decision whose
reason I could not recover (tarchia was unreachable, 401), and splits DISTINCT across
two operators.

**D1 amendment (RULED 2026-12-16): the store is compact morsels, not `GroupKeyColumn`.**
`GroupKeyColumn` holds fixed-width cells and strings only; `gather_rows` also handles
BOOL bit-packing, the self-describing NULL type, recursive ARRAY, elided string
payloads and the logical descriptor. Extending the key store would restate all of that
twice (append and emit). Instead `sink()` counting-sorts the morsel's new rows by
partition and calls the existing `gather_rows` once on that order, producing one
compact morsel per input morsel in which each partition's rows are one contiguous run.
The compact morsel is retained; the input is not. Same memory and copy count as (a),
type coverage identical to today. Expected trade: column-at-a-time sink copy from a
hot morsel (better than a 64-way row scatter), but finalize reads one run per compact
morsel per partition (short runs at mid NDV). If D3's mid-NDV case loses, coalesce new
rows across several input morsels before the gather, or revert to the `GroupKeyColumn`
route.

**D2 — Accept copying rows that turn out to be cross-worker duplicates?** Inherent to
copying at sink time. Recommendation: yes, and measure the mid-NDV case (D3) before
keeping it.

**D3 — Keep/kill bar.** Build, then interleaved A/B against today's sink on:
- the two queries above (high NDV);
- a low-NDV DISTINCT (e.g. `DISTINCT RegionID`) and a mid-NDV, evenly-spread one
  (e.g. `DISTINCT SearchEngineID, AdvEngineID`);
- a DISTINCT ON;
- TPC-H SF100 q22's 10M-in-150M shape (the case that drove the partitioned finalize).

Kept only if wall time is no worse on any of them and peak RSS falls on the high-NDV
pair; otherwise deleted.

## 7. Build outline (after rulings)

1. Store (as amended): `sink()` counting-sorts new rows by `gb_part`, `gather_rows`
   them into one compact morsel, retains that; `DistinctPart` refs point into it.
2. `finalize()`: unchanged — dedup per partition, `gather_rows` survivors from the
   compact morsels.
3. Timers stay (`apply_ns` now includes the copy).
4. `make q`, A/B per D3, then `make slt` + `make ci`.

## 8. Result (2026-12-16) — failed D3, deleted

Interleaved A/B, 5 rounds, fresh process per run, both arms isolated scratch copies of
the same tree differing only in `_operators` (Mac, idle, AC). Row counts identical.

| query | base median | new median | new/base | peak RSS base → new |
|---|---|---|---|---|
| `DISTINCT UserID, SearchPhrase` | 0.289 s | 0.256 s | 0.88 | 6.69 → 6.51 GB |
| `DISTINCT UserID` | 0.128 s | 0.122 s | 0.95 | 2.67 → 2.32 GB |
| `DISTINCT RegionID` | 0.024 s | 0.024 s | 1.00 | |
| `DISTINCT SearchEngineID, AdvEngineID` | 0.032 s | 0.032 s | 0.99 | |
| `DISTINCT WindowClientWidth, WindowClientHeight` (776K) | 0.067 s | 0.071 s | **1.06** | |
| `DISTINCT ON (RegionID) …` | 0.047 s | 0.046 s | 0.97 | |
| TPC-H SF100 `DISTINCT o_custkey` (10M of 150M) | 0.528 s | 0.601 s | **1.14** | 7.41 → 7.23 GB |

CPU timers (ms, summed over threads): the copy moved cost from `fin_gather` into
`apply` as intended. Two-column: gather 1848 → 559, apply 207 → 1076 (net −420). q22
(one INT64 key): gather was already cheap, 81 → 42, while apply rose 753 → 1793 — the
sink-time copy costs more than the gather it removes when the kept row is one 8-byte
cell and nearly every row survives locally.

Findings:
- Slower on the q22 shape (+14%) and the mid-NDV shape (+6%) → deleted per D3.
- **The memory premise was wrong.** Peak RSS barely moved on the high-NDV queries
  (−3% two-column, −13% one-column). Retained morsels are not what makes the 6.5 GB;
  `ru_maxrss` here is dominated by something else (scan-side buffers and/or the
  file-backed pages of the 9.3 GB dataset). The DuckDB RSS gap needs its own
  measurement before any DISTINCT change is justified on memory.
