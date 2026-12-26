# Tyran performance list

2026-12-23. Every item was checked against the code. Current numbers are from the baseline run
that day (Mac, mains power, every row verified against RE2):
`scratch/tyran_bench/results/baseline_mac_2026_12_23.{txt,csv}`. Older numbers carry their date
(Oct 26, Dec 9, Dec 10) and are not comparable with it.

Status is in Jira, under [CORE-1](https://opteryx.atlassian.net/browse/CORE-1); this file holds the measurements and reasons. An item without a
ticket link has landed, and is not signed off until [CORE-12](https://opteryx.atlassian.net/browse/CORE-12) is done.

Rules for the work: baseline first; prove the change moves the number it targets; anything
slower is deleted; answers stay byte-identical to RE2 (the harness aborts on a difference).

## 1. Measure first

- **1a. Rerun `dev/tyran_bench` on the current tree.** Done 2026-12-23.
- [CORE-7](https://opteryx.atlassian.net/browse/CORE-7) **1b. Run it on production hardware** (n4a, Axion). No tyran number exists for it. The
  8-row interleave (`kLanes`) was chosen on an M-series, and Axion's core and caches differ.
- [CORE-8](https://opteryx.atlassian.net/browse/CORE-8) **1c. Finish the workloads.** Added: end-anchored patterns, plain-literal count and
  extract, low-hit replace on long values, `^` extract on 64 KiB rows, lazy-DFA flushing.
  Missing: five or more patterns in one query, and the SQL kernel's output copying.

Where tyran is slower than RE2 today, worst first (time per row, 2026-12-24):

| Pattern | tyran | RE2 | Ratio | Item |
|---|---|---|---|---|
| `(?s)\?.*$` replace, 64 KiB rows | 104 us | 90 us | 1.15 | 2b |
| two fuzz inputs, and the DFA-thrashing case | | | 1.2 | 2k |
| `^ftp://([^/]+)` extract, no row matches | 5.0 ns | 4.2 ns | 1.2 | |

## 2. Candidates

Grouped by operation. The gaps to RE2 that are left are small or rare; pick by what queries use.

### Whole-row matching (`RLIKE`)

- **2a. Case-insensitive patterns never reached the table tier.** Done 2026-12-24, for
  `RLIKE`. The table takes `(?i)` letters as two-byte classes, and `search_folded` looks for the
  required literal in either case (NEON and SSE2). Per row: `(?i)google\.(com|ru)` 33 -> 8.1 ns,
  level with the same pattern without `(?i)` (RE2 36); 64 KiB rows 21.3 -> 2.1 us (RE2 14.8);
  `(?i)\.(html|php)$` 30 -> 2.4 (RE2 18).
  Pattern sets take `(?i)` since 2026-12-26.
  **Not covered:** `COUNT`, `EXTRACT` and `REPLACE` still have no literal search under `(?i)`.
- **2b. End-anchored patterns were read from the front.** Done 2026-12-23. `RLIKE` walks a
  table of the pattern backwards from the last byte; `COUNT`, `EXTRACT` and `REPLACE` go straight
  to finding where the match begins. Before and after, per row: `\.(html|php)$` 69 -> 4.2 ns
  (RE2 24), `[0-9]+$` 30 -> 1.9 (RE2 20), `[0-9]/\n$` on 64 KiB rows 12,900 -> 2.6 (RE2 17),
  `[0-9]+$` count 64 -> 10.5 (RE2 25).
  Cost: `^https?://([^/]+)` on 64 KiB rows got about 6% slower (355 -> 375 ns), and a few
  other rows 1-4%, which is within what moving code around does. 2h has since replaced that path.
  Extended 2026-12-24 to tails that can run back a long way. `/([^/]*)$` extract 227 -> 115 ns
  (RE2 112), and 108 us -> 0.15 us on 64 KiB rows; `[0-9]+zz[^ ]*$` match on 64 KiB rows
  4.1 -> 1.1 us (RE2 1.2); `/[^/]*$` match 45 -> 10.5 ns; `\?.*$` replace 95 -> 52 ns. The table
  walk skips backwards with vector code (`find_escape_back`), and the finds check the literal and
  the first possible start before walking back (`long_tail`).
  Still forward: `.*$` tails (`open_tail`, `compile.cpp`), except in the finds when only plain
  text comes before an uncaptured one.
  Cost: when the byte the tail excludes is not in the data, going back reads more:
  `\?[a-z]+=[^ ]*$` match 18 -> 30 ns (RE2 93), count 31 -> 42 (RE2 96). The plan cannot know that.
  Tried 2026-12-26 and dropped: looking for the `?` first, 29.6 -> 32 ns (URLs have 0.66 each).
  Long rows, 2026-12-26: the literal was looked for in the whole row before the walk from the end.
  Now a row past 256 bytes (`kTailFirst`) is walked that far back first. 64 KiB rows:
  `\.php[^/]*$` 142 -> 11 ns (RE2 79), `\.phpq[^/]*$` 1,370 -> 9 (RE2 84), `[?&]zid=[^&]*$`
  1,365 -> 218 (RE2 208).
- **2c. `\b` and `(?m)` missed the table tier.** Done 2026-12-26 for `RLIKE`: a table state also
  carries the kind of byte before it, and an assertion is settled by the byte after it. Per row:
  `\b(auto|moto)` 49 -> 30 ns (RE2 119), `\b[0-9]+\b` 35 -> 28 (RE2 97), `(?m)^https?://` 9.4 -> 8.3
  (RE2 21), `\bauto\b` 10.7 -> 9.5 (RE2 119).
- **2d. A plain literal was slower than an alternation.** Done 2026-12-26: a program that is one
  search skips the op loop. `google` 8.7 -> 7.5 ns, against 8.1 for `google\.(com|ru)`.
- [CORE-7](https://opteryx.atlassian.net/browse/CORE-7) **2e. One accelerated state turns interleaving off** for the whole table program, and the
  lazy DFA never interleaves. Retest the rule and the lane count on Axion.

### Finding matches (`REGEXP_COUNT` / `EXTRACT` / `REPLACE`)

- **2f. The fast substring search wasn't used here.** Done 2026-12-24: the prefilter and the
  literal tier use `search_literal`. `google` count 19.5 -> 10.8 ns (RE2 32), and 9.8 -> 1.7 us on
  64 KiB rows (RE2 10.3).
- **2g. The prefilter's hit position was thrown away.** Done 2026-12-24 for the general tier.
  When every match has the same text at a fixed place (`[?&]text=`: one byte in), `next_start`
  jumps to it, and the separate prefilter pass is dropped. `[?&]text=([^&]*)` extract 57 -> 16 ns
  (RE2 121), and 6.9 -> 0.7 us on 64 KiB rows (RE2 10.0). `\]\(([^)\s/]+\.md)\)` now beats RE2.
  Done 2026-12-26 for the table tier too: when a match can begin only so far before its literal,
  the walk starts there, and jumps to the next one whenever no match is under way
  (`kFindLiteral`). `[?&]text=[a-z]` 11.1 -> 9.3 ns, and 10.8 -> 1.7 us on 64 KiB rows (RE2 60);
  `//[0-9]` 48 -> 14 ns (RE2 60); `(?i)auto[0-9]` on 64 KiB rows 30 -> 3.4 us (RE2 16).
  Cost: about 0.1 ns on short end-anchored matches (`[0-9]+$` 2.1 -> 2.2).
  **Not covered:** `(?i)` text is not looked for here. Cost: `(?m)` match 9.7 -> 10.3 ns.
- **2h. `^` extracts skipped the fast paths.** Done 2026-12-24. They used the backtracker,
  which cleared a bitmap sized to the whole value, or the thread-list NFA on long values. Now a
  one-pass pattern takes a single walk from offset 0 (`find_onepass_first`), and the rest find
  their end with the ordered DFA first, so step 3 covers the match and not the value. The literal
  search runs first only when the walk could loop on most bytes before matching (`^[^?]*\?text=`).
  Per row: `^https?://([^/]+)` extract 98 -> 35 ns (RE2 54) and 382 -> 48 on 64 KiB rows (RE2 83),
  count 115 -> 36 (RE2 45), `^https?://(www\.)?` replace 73 -> 24 (RE2 70). The faster one-pass
  table also cut some unanchored extracts by about 30%.
  Cost: `^(.*?)/` extract 66 -> 71 ns, and two unanchored extracts 4-5%.
- [CORE-11](https://opteryx.atlassian.net/browse/CORE-11) **2i. Literal-led captures make two passes.** `\[\[([^\]]+)\]\]` and
  `[?&]text=([^&]*)` run a DFA to find the end, then a second walk for the group. "Find the
  literal, then scan to the stop byte" would need one.
- [CORE-11](https://opteryx.atlassian.net/browse/CORE-11) **2j. Class scans are one byte at a time**, in `find_fast` (`[0-9]+`) and in `next_start`
  when a match can begin with more than one byte. Already 5x faster than RE2.
- [CORE-11](https://opteryx.atlassian.net/browse/CORE-11) **2k. Each match restarts the DFA from scratch.** The likely cause (not profiled) of the
  two fuzz inputs that are 1.2x slower than RE2; the cost can grow quadratically.
  Ordinary replaces no longer show it.

### `REGEXP_REPLACE` output (`function_regexp.cpp`)

- **2l. Changed values were written twice.** Done 2026-12-25 (CORE-6) for results of 12 bytes or
  less, which now go straight into the result. Long ones are still built in a scratch buffer, then
  copied across in one block. The scratch is kept on the thread between batches (up to 16 MiB)
  instead of growing from empty on each.
- **2m. Unchanged long values were copied.** Done 2026-12-25 (CORE-6). When nothing long changed,
  the result borrows the input's bytes. Kernel, old -> new per row: no match 18.3 -> 12.3 ns, few
  changes 18.7 -> 15.9, `^https?://(www\.)?` strip 33.5 -> 26.3; on 64 KiB rows no match
  2.4 -> 1.3 us, a literal 4.8 -> 3.4. SQL over ClickBench URLs: 4-27% less time, answers the same.
  **Mixed batches still copy**, and that is not worth a second arena: copying every value cost
  about 6 ns a row, so that is the most it could save.
- **2n. The slicing path computed values no row reads.** Done 2026-12-24 with CORE-2: the
  character check must not fail on them, so `replace_by_slicing` now calls `kernel_live_slots`.

### Memory

- [CORE-11](https://opteryx.atlassian.net/browse/CORE-11) **2o. The lazy DFA uses 1 KiB per state**, with no byte classes; the one-pass table has
  them. Oct 26 showed table size doesn't matter at 4-25 states, so test many-state patterns only.
- [CORE-8](https://opteryx.atlassian.net/browse/CORE-8) **2p. The thread cache holds four programs.** A fifth pattern relearns its DFA on every
  batch. Size it from 1c.

### x86 (odata only)

- [CORE-7](https://opteryx.atlassian.net/browse/CORE-7) **2q. `search_literal` has no x86 SIMD path.** Oct 26: on x86 the prefilter alone was no
  better than state acceleration (36 against 34 ns/row), unlike on ARM.

## 3. Planner cost

- [CORE-9](https://opteryx.atlassian.net/browse/CORE-9) The `REGEXP_*` functions all carry the same cost, 26,767.88 us per million rows
  (`registrar/text.pyx`), whether the pattern is a literal or needs the general tier.

## 4. Not worth doing

| Claim | Why not |
|---|---|
| 5.1x slower on long replaces | Fixed: 1.0x of RE2 on Dec 10 |
| 10.7 ms to compile `a.{9}$` | Now about 0.17 ms, timed on 2026-12-23 through the `RLIKE` compile path |
| `google\.(com\|ru)` has no prefilter | It has one: `google.` |
| Misaligned table loads | `decode` copies the table, so its offset in the blob doesn't matter |
| Caching compiled patterns across queries | Its case was the 10.7 ms compile |
