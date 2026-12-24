# Window partitions: sort on a partition number when partitions repeat

Status: **PROPOSED 2026-12-22, revised 2026-12-24**, nothing built. The revision chooses the method from
the estimated number of partitions and keeps today's output order, so the ruling the first version asked
for is no longer needed.

## 1. Problem

`WindowSink::finalize` (`src/cpp/engine/native_sort.hpp`) sorts every row on
`[partition keys..., order keys...]`, then compares each row's partition keys with the previous row's
to find where partitions start. With string partition keys both steps do string work on every row, and
neither needs to: a window only needs equal keys to end up together.

TPC-DS Q47 ranks 65,283 grouped rows over four string columns (5,440 partitions, about 12 rows each).
`rank()` is the largest single part of Q47's gap to DuckDB: 9.1 of 30.6 ms (SF1).

### Profile (samply, Mac, Q47's `rank()` input, 159 runs, 3,405 samples inside `finalize`)

| Work | Share |
|---|---|
| Sort: radix passes over six 8-byte key parts | 29% |
| Sort: re-sorting strings that tie on their first 8 bytes | 20% |
| Sort: building the 8-byte prefixes, other | 6% |
| Finding partition edges (`win_keys_equal`, mostly `memcmp`) | 40% |
| Building key lanes, writing output | 4% |

All of it ran on **one thread**: the sort and edge pass use one thread per 65,536 rows.

The engine's own timer for the window step (`EXPLAIN ANALYZE`, same rows, only the partition key changed):

| PARTITION BY | Window step |
|---|---|
| 4 strings | 13.5-15.8 ms |
| 1 string | 5.6-5.8 ms |
| 1 integer | 1.5-1.6 ms |

## 2. Proposal

When any PARTITION BY column is a string, estimate how many partitions there are, then pick one of two
ways to sort. **Both give exactly today's output, in today's order**, so a bad estimate can only cost time.

1. **`sink()`**, on the workers: compute each row's `KeyId128` with the existing `compute_key_ids`, keep
   the ids beside the buffered morsel, and feed them to a `KmvSketch1024`. GROUP BY already feeds its
   sketch this way. `combine()` merges the workers' sketches.
2. **`finalize()`**: compare the estimated partitions with the row count.
   - **Partitions repeat (many rows each): number them.**
     1. Give each distinct id a provisional number. One thread's worth of rows uses one hash map; more
        rows are split into the 64 `gb_part` buckets, each numbered in parallel.
     2. Sort one row per distinct partition on the real partition keys, with the existing sort, and
        renumber the partitions in that order.
     3. Sort all rows on `[partition number, order keys...]` with `n_part = 1`.
   - **Close to one row per partition: today's sort**, on the partition strings. The ids are dropped.

The rank arithmetic, LAG/LEAD, `top_k` and output code are untouched. The radix sort skips bits that never
vary, so 5,440 partitions cost 13 bits instead of four string columns.

Windows partitioned only by non-string columns keep today's path, which is already cheap (1.5 ms above),
and compute no ids or sketch.

### The switch point

**Not measured yet.** Numbering wins clearly when distinct partitions are 8% of rows and loses clearly at
100% with 8 threads (§4), so the switch lies between. The threshold is one constant, set from a harness
sweep (§5) on the cautious side: when unsure, use today's sort.

The estimate is exact below 1,024 distinct partitions and typically within about 3% above that, which is
small beside the gap between the two cases.

### Why estimate while running, not in the planner

The planner often has no distinct counts: Parquet files written by rugo carry none. For several
partition columns it would also have to guess how they relate, and Q47's four are strongly related. The
sketch sees the actual rows.

### Why this and not the alternatives

- **Number partitions as they are first seen** (the first version of this design). Faster still (0.18
  instead of 0.24 on Q47's rows), but output is no longer ordered by partition key.
- **Use the estimate to decide whether to keep the order.** Output order would then change as data grows,
  which is hidden behaviour.
- **Hash-partition the rows, then sort each partition separately** (suggested earlier). It needs new
  scheduling, a separate answer for one giant partition, and changes to every step after the sort. The
  partition number gets the main saving while keeping the existing parallel sort, which already copes
  with one giant partition.
- **More threads for small inputs.** It spreads the string work instead of removing it.
- **Faster string compares in the edge pass.** It addresses at most 40% and leaves the sort.

## 3. Correctness

- **Identity.** `KeyId128` is already how GROUP BY, DISTINCT, joins and `WindowTopKSink` decide that two
  keys are equal (E39, decided 2026-12-16). It is exact for one string of up to 15 bytes; otherwise two
  different keys could share an id with probability around 2^-128. `WindowSink` compares values exactly
  today, so this brings it into line with those operators rather than adding a new kind of risk.
- **NULL** has its own id, so NULL partition keys still form one partition. The harness rows include
  1,142 with NULLs.
- **-0.0 and NaN.** The sort treats `-0.0` as `0.0`; ids hash the stored bits. They agree because values
  are canonicalised when read (`draken/ops/float_ops.h`). Checked with a Parquet file holding both
  zeros: window, fused top-k, GROUP BY and DISTINCT all gave one partition. NaN was not checked.
- **Same answer either way.** Partitions are numbered in the order today's sort would put them. In the
  harness the resulting row order was identical to today's in every case.
- **Failure.** If an id cannot be computed the query fails with the existing error. No fallback.

## 4. Measurements so far

Standalone harness: the real `draken/morsels/sort.hpp` and `key_id128.h`, Q47's real rows, today's method
and the new one alternating in the same process. Times cover ids, numbering, sort and edges, but **not the
sketch**. Ratios are against today; below 1 is faster.

| Rows | Partitions | Threads | Today (ms) | Numbering, order kept |
|---|---|---|---|---|
| 65k, Q47's 4 strings | 5,440 | 1 | 12.8 | **0.24** |
| 65k, brand | 694 | 1 | 5.0 | 0.34 |
| 65k, category | 11 | 1 | 4.1 | 0.29 |
| 65k, 1 string, every row unique | 65,283 | 1 | 2.7 | 0.95 |
| 65k, 4 strings, every row unique | 65,283 | 1 | 11.1 | 0.99 |
| 1M, 4 strings | 86,245 | 1 | 316 | 0.17 |
| 1M, 4 strings | 86,245 | 8 | 86.5 | **0.36** |
| 1M, 1 string, every row unique | 1,044,528 | 1 | 62.7 | 0.96 |
| 1M, 1 string, every row unique | 1,044,528 | 8 | 18.6 | **2.52** |

The last row is why the choice is needed: there the design uses today's sort instead.

**Cost when today's sort is chosen:** the ids and sketch are wasted. On the last row the ids took 0.82 ms
of 18.6 (4%); with the sketch I estimate about **1.05**, not measured. That is over the 3% limit in §5.

**Expected on Q47:** about 10 ms off roughly 57 ms, taking it from about 2.1x to about 1.8x DuckDB. That is
an estimate from the harness, not a measured query. Q57 has the same shape. Q67 is the other candidate
(17 ms in its window step, partitioned by category). The windows in Q36, Q44, Q49, Q70 and Q86 each take
under 0.4 ms, so they will not move.

**Limits of these numbers.** Mac only, and the machine was busy with other work (load 14-20), so trust the
ratios more than the milliseconds.

**Memory:** 16 bytes per row for the ids, plus about 8 KB of sketch per worker. Numbering adds 9 bytes per
row, and removes 13 per row per string partition column from the key lanes and 8 per partition column from
the packed sort key. Today's sort saves nothing back, but the ids are freed before it starts.

## 5. Build and test plan

1. **Harness first, before any engine change.** Add the sketch, then sweep the distinct share from 8% to
   100% at 1 and 8 threads, with one and four string columns. This sets the switch point and measures the
   wasted cost. If that cost is over 3%, reduce it or stop here.
2. Baseline: Q47, Q57, Q67, the three `PARTITION BY` shapes in §1, and 1M unique string keys.
3. `native_sort.hpp`: ids and sketch in `sink()`, merge in `combine()`, the choice and numbering in
   `finalize()`. The sink can tell from its input column types that a key is a string, so no planner
   change is expected.
4. Report the estimated partitions and the method chosen in `EXPLAIN ANALYZE`, so the choice is visible.
5. New test comparing every ranking and navigation function with an independent calculation, over: NULL
   keys, mixed string and integer keys, strings either side of the 12/15/16/63-byte id tiers, NaN and both
   zeros, one giant partition, all-unique partitions, shares either side of the switch point, and more
   than 131,072 rows so numbering runs in parallel. It also checks that output order is unchanged on both
   sides of the switch.
6. Interleaved A/B on the Mac, then `make q`, `make slt`, `make ci`. x86 and production ARM are owed after.

**Delete it if** Q47 and Q57 do not both improve, or if any baseline shape is more than 3% slower.

## 6. Not included

- `FramedWindowSink` (`SUM(...) OVER (... ORDER BY ...)`) sorts and compares the same way and could reuse
  the numbering. Worth doing only once this has proved itself.
- The rest of Q47's gap: the four-table join (7.9 ms), GROUP BY (5.7), self-joins and final sort (4.1),
  `avg() OVER` (3.8).
