# Window partitions: sort on a partition number, not the partition strings

Status: **PROPOSED 2026-12-22**, nothing built. One ruling needed (§5).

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

When any PARTITION BY column is a string, replace **all** the partition columns with one integer, the
**partition number**. Everything after the sort stays as it is.

1. **`sink()`**, on the workers: compute each row's `KeyId128` with the existing `compute_key_ids`, and
   keep the ids beside the buffered morsel.
2. **`finalize()`**: give each distinct id a number, 0..P-1.
   - One thread's worth of rows: one hash map, numbered in first-seen order.
   - More: split rows into the 64 `gb_part` buckets, number each bucket in parallel, then add each
     bucket's offset. This is the bucketing GROUP BY and `WindowTopKSink` already use.
3. Sort on `[partition number, order keys...]` with `n_part = 1`.

The edge pass, rank arithmetic, LAG/LEAD, `top_k` and output code are untouched. The radix sort skips
bits that never vary, so 5,440 partitions cost 13 bits instead of four string columns.

Windows partitioned only by non-string columns keep today's path, which is already cheap (1.5 ms above).

### Why this and not the alternatives

- **Hash-partition the rows, then sort each partition separately** (my first suggestion). It needs new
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
- **Failure.** If an id cannot be computed the query fails with the existing error. No fallback.

## 4. Measured ceiling

Standalone harness: the real `draken/morsels/sort.hpp` and `key_id128.h`, Q47's real rows, today's method
and the new one alternating in the same process. Ranks matched row for row in every case. Times are ms and
cover ids, numbering, sort and edges.

| Rows | Partitions | Threads | Today | New | Ratio |
|---|---|---|---|---|---|
| 65k, Q47's 4 strings | 5,440 | 1 | 12.8 | 2.3 | **0.18** |
| 65k, brand | 694 | 1 | 5.0 | 1.6 | 0.33 |
| 65k, category | 11 | 1 | 4.1 | 1.2 | 0.29 |
| 65k, 1 string, every row unique | 65,283 | 1 | 2.7 | 1.2 | 0.43 |
| 1M, 4 strings | 86,245 | 8 | 86.5 | 15.6 | **0.18** |
| 1M, 1 string, every row unique | 1,044,528 | 8 | 18.6 | 15.1 | **0.81** |

**Expected on Q47:** about 10 ms off roughly 57 ms, taking it from about 2.1x to about 1.8x DuckDB. That is
an estimate from the harness, not a measured query. Q57 has the same shape. Q67 is the other candidate
(17 ms in its window step, partitioned by category). The windows in Q36, Q44, Q49, Q70 and Q86 each take
under 0.4 ms, so they will not move.

**Limits of these numbers.** Mac only, and the machine was busy with other work (load 14-20), so trust the
ratios more than the milliseconds. The last row is the thinnest win and the one to watch.

**Memory:** adds 16 bytes per row for the id and 9 for the number. It removes 13 bytes per row per string
partition column from the key lanes, and 8 per partition column from the packed sort key. One string column
therefore costs slightly more and two or more cost less.

## 5. Ruling needed

**R1. May a window's output stop being ordered by its partition keys?**

Today rows leave the window sorted by partition key. That is a side effect: SQL promises no order without
an ORDER BY. Numbering partitions as they are seen loses it.

- **(a) Let it go. Recommended.** Rows of a partition stay together, in window order, but the partitions
  arrive in no fixed order and it can differ between runs. `WindowTopKSink` already works this way (the
  comment in `compiler.py` says nothing downstream relies on it), and I found no optimizer rule that uses
  a window's output order. The visible effect: a query with a window, no ORDER BY and a LIMIT can return
  different rows.
- **(b) Keep it**, by sorting the distinct partitions on their real keys and numbering them in that order.
  Output is then identical to today's (checked in the harness). Q47's shape still wins (0.24), but the
  all-unique 1M case becomes **2.5x slower than today**.

## 6. Build and test plan

1. Baseline first: Q47, Q57, Q67, the four `PARTITION BY` shapes in §1, and 1M unique string keys.
2. `native_sort.hpp`: ids in `sink()`, numbering and the shorter key list in `finalize()`. The sink can
   tell from its input column types that a key is a string, so no planner change is expected.
3. New test comparing every ranking and navigation function with an independent calculation, over: NULL
   keys, mixed string and integer keys, strings either side of the 12/15/16/63-byte id tiers, NaN and both
   zeros, one giant partition, all-unique partitions, and more than 131,072 rows so numbering runs in
   parallel.
4. Interleaved A/B on the Mac, then `make q`, `make slt`, `make ci`. x86 and production ARM are owed after.

**Delete it if** Q47 and Q57 do not both improve, or if any baseline shape is more than 3% slower.

## 7. Not included

- `FramedWindowSink` (`SUM(...) OVER (... ORDER BY ...)`) sorts and compares the same way and could reuse
  the numbering. Worth doing only once this has proved itself.
- The rest of Q47's gap: the four-table join (7.9 ms), GROUP BY (5.7), self-joins and final sort (4.1),
  `avg() OVER` (3.8).
