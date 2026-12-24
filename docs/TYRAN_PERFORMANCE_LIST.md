# Tyran performance list

2026-12-23. Every item was checked against the code. Current numbers are from the baseline run
that day (Mac, mains power, every row verified against RE2):
`scratch/tyran_bench/results/baseline_mac_2026_12_23.{txt,csv}`. Older numbers carry their date
(Oct 26, Dec 9, Dec 10) and are not comparable with it.

Rules for the work: baseline first; prove the change moves the number it targets; anything
slower is deleted; answers stay byte-identical to RE2 (the harness aborts on a difference).

## 1. Measure first

- [x] **1a. Rerun `dev/tyran_bench` on the current tree.** Done 2026-12-23.
- [ ] **1b. Run it on production hardware** (n4a, Axion). No tyran number exists for it. The
  8-row interleave (`kLanes`) was chosen on an M-series, and Axion's core and caches differ.
- [ ] **1c. Finish the workloads.** Added: end-anchored patterns, plain-literal count and
  extract, low-hit replace on long values, `^` extract on 64 KiB rows, lazy-DFA flushing.
  Missing: five or more patterns in one query, and the SQL kernel's output copying.

Where tyran is slower than RE2 today, worst first (time per row, 2026-12-24):

| Pattern | tyran | RE2 | Ratio | Item |
|---|---|---|---|---|
| `[0-9]+zz[^ ]*$` match, 64 KiB rows | 4.2 us | 1.24 us | 3.4 | 2b, what is left |
| `/([^/]*)$` extract | 236 ns | 113 ns | 2.1 | 2b, what is left |
| `\]\(([^)\s/]+\.md)\)` count | 380 ns | 265 ns | 1.4 | 2i |
| two fuzz inputs, and the DFA-thrashing case | | | 1.2 | 2k |
| `^ftp://([^/]+)` extract, no row matches | 5.0 ns | 4.2 ns | 1.2 | |

## 2. Candidates

Grouped by operation. Next is **2f** with **2g**: the smallest change, and it reaches most patterns.

### Whole-row matching (`RLIKE`)

- [x] **2a. Case-insensitive patterns never reached the table tier.** Done 2026-12-24, for
  `RLIKE`. The table takes `(?i)` letters as two-byte classes, and `search_folded` looks for the
  required literal in either case (NEON and SSE2). Per row: `(?i)google\.(com|ru)` 33 -> 8.1 ns,
  level with the same pattern without `(?i)` (RE2 36); 64 KiB rows 21.3 -> 2.1 us (RE2 14.8);
  `(?i)\.(html|php)$` 30 -> 2.4 (RE2 18).
  **Not covered:** `COUNT`, `EXTRACT` and `REPLACE` still have no literal search under `(?i)`, and
  pattern sets still refuse it.
- [x] **2b. End-anchored patterns were read from the front.** Done 2026-12-23. `RLIKE` walks a
  table of the pattern backwards from the last byte; `COUNT`, `EXTRACT` and `REPLACE` go straight
  to finding where the match begins. Before and after, per row: `\.(html|php)$` 69 -> 4.2 ns
  (RE2 24), `[0-9]+$` 30 -> 1.9 (RE2 20), `[0-9]/\n$` on 64 KiB rows 12,900 -> 2.6 (RE2 17),
  `[0-9]+$` count 64 -> 10.5 (RE2 25).
  Cost: `^https?://([^/]+)` on 64 KiB rows got about 6% slower (355 -> 375 ns), and a few
  other rows 1-4%, which is within what moving code around does. 2h has since replaced that path.
  **Not covered:** patterns whose ending takes almost any byte (`.*$`, `/([^/]*)$`). Reading
  those backwards means the whole value without the prefilter, and on
  `RLIKE` four of the shapes tried were 1.3-3.9x slower that way, so they still go forward
  (`runs_on`, `compile.cpp`). The rule is coarse: `[0-9]+zz[^ ]*$` was 3.3x faster backwards.
- [ ] **2c. `\b` and `(?m)` also miss the table tier** and run one row at a time on the lazy
  DFA. That DFA already carries the byte class behind each state, so the table could too.
- [ ] **2d. A plain literal is slower than an alternation.** `google` (literal program) took
  9.0 ns and `google\.(com|ru)` (table) 8.1.
- [ ] **2e. One accelerated state turns interleaving off** for the whole table program, and the
  lazy DFA never interleaves. Retest the rule and the lane count on Axion.

### Finding matches (`REGEXP_COUNT` / `EXTRACT` / `REPLACE`)

- [ ] **2f. The fast substring search isn't used here.** The general tier's prefilter and the
  literal tier call `string_view::find`. The NEON first-and-last-byte search (`search_literal`)
  is only used by the match-only tiers. Smallest change on the list.
- [ ] **2g. The prefilter's hit position is thrown away.** The scan then restarts from the
  front, in both the general and table tiers. When the literal begins the pattern, start at
  the hit. Otherwise the literal's offset in the pattern must be known and fixed.
- [x] **2h. `^` extracts skipped the fast paths.** Done 2026-12-24. They used the backtracker,
  which cleared a bitmap sized to the whole value, or the thread-list NFA on long values. Now a
  one-pass pattern takes a single walk from offset 0 (`find_onepass_first`), and the rest find
  their end with the ordered DFA first, so step 3 covers the match and not the value. The literal
  search runs first only when the walk could loop on most bytes before matching (`^[^?]*\?text=`).
  Per row: `^https?://([^/]+)` extract 98 -> 35 ns (RE2 54) and 382 -> 48 on 64 KiB rows (RE2 83),
  count 115 -> 36 (RE2 45), `^https?://(www\.)?` replace 73 -> 24 (RE2 70). The faster one-pass
  table also cut some unanchored extracts by about 30%.
  Cost: `^(.*?)/` extract 66 -> 71 ns, and two unanchored extracts 4-5%.
- [ ] **2i. Literal-led captures make two passes.** `\[\[([^\]]+)\]\]` and
  `[?&]text=([^&]*)` run a DFA to find the end, then a second walk for the group. "Find the
  literal, then scan to the stop byte" would need one.
- [ ] **2j. Class scans are one byte at a time**, in `find_fast` (`[0-9]+`) and in `next_start`
  when a match can begin with more than one byte. Already 5x faster than RE2.
- [ ] **2k. Each match restarts the DFA from scratch.** The likely cause (not profiled) of the
  two fuzz inputs that are 1.2x slower than RE2; the cost can grow quadratically.
  Ordinary replaces no longer show it.

### `REGEXP_REPLACE` output (`function_regexp.cpp`)

- [ ] **2l. Changed values are written twice**: into a string that grows from empty on every
  batch, then into the result. Write once, into the result.
- [ ] **2m. Unchanged long values are copied.** They can be borrowed when no changed value in
  the batch is over 12 bytes. A mix needs a design change: a result has one arena.
- [ ] **2n. The slicing path computes values no row reads.** `replace_by_slicing` doesn't call
  `kernel_live_slots`; the other paths do. It costs most after a selective filter.

### Memory

- [ ] **2o. The lazy DFA uses 1 KiB per state**, with no byte classes; the one-pass table has
  them. Oct 26 showed table size doesn't matter at 4-25 states, so test many-state patterns only.
- [ ] **2p. The thread cache holds four programs.** A fifth pattern relearns its DFA on every
  batch. Size it from 1c.

### x86 (odata only)

- [ ] **2q. `search_literal` has no x86 SIMD path.** Oct 26: on x86 the prefilter alone was no
  better than state acceleration (36 against 34 ns/row), unlike on ARM.

## 3. Planner cost

- [ ] The `REGEXP_*` functions all carry the same cost, 26,767.88 us per million rows
  (`registrar/text.pyx`), whether the pattern is a literal or needs the general tier.

## 4. Not worth doing

| Claim | Why not |
|---|---|
| 5.1x slower on long replaces | Fixed: 1.0x of RE2 on Dec 10 |
| 10.7 ms to compile `a.{9}$` | Now about 0.17 ms, timed on 2026-12-23 through the `RLIKE` compile path |
| `google\.(com\|ru)` has no prefilter | It has one: `google.` |
| Misaligned table loads | `decode` copies the table, so its offset in the blob doesn't matter |
| Caching compiled patterns across queries | Its case was the 10.7 ms compile |
