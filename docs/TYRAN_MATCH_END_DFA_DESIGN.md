# Tyran — the DFA finds where a match ends (design, 2026-12-09)

Status: **built 2026-12-09 (steps 1-3 of §6; D2 not started), uncommitted.** Results in §7. Companion to
[TYRAN_REGEX_ENGINE_DESIGN.md](TYRAN_REGEX_ENGINE_DESIGN.md) ("Inside the general
tier"). Rulings marked ⚖ are the architect's (2026-12-09: D1-D4 as recommended).

## 1. Problem

The overnight fuzz run (2026-12-08, x86) stopped on two inputs where `count`
takes seconds. At -O2 on the Mac:

| input | subject | insts | tyran | RE2 |
|---|---|---|---|---|
| `(?U:(?:(?s).a{0,13}){1,}?A??){0,11}b+aa{2,5}\|\|/` | 4,782 B | 360 | 12.7 s | 31 ms |
| `(?s:((.{2,}){0,10}/-)c\|(ab+\D)0+\|((?i))bbb\n*){1,16}(…)-\.\|` | 3,753 B | 1,407 | 6.1 s | 20 ms |

Both are general-tier patterns with an empty last alternative. Every one of the
4,783 (and 3,754) matches is empty, yet each `find` costs time in proportion to
the bytes left after it: 1.5 ms from offset 0, 0.12 ms with 282 bytes left,
about 0.3 µs per remaining byte. So `count` is O(n²) at thread-list speed.

## 2. Cause

On the general tier, `find` is: prefilter → lazy DFA → BitState or the
thread-list simulation (matcher.cpp `Matcher::find`).

- The lazy DFA's states are **sets** (`dfa_state` sorts and dedups the kernel),
  so it has no thread priority. It can say whether a match exists, not where
  the leftmost-first match ends. It is only a filter.
- The simulation therefore finds every match. Leftmost-first means it must keep
  running while any thread of higher priority than the best match so far is
  alive. Here the first alternative's lazy `(?s).` loops stay alive to the end
  of the text. Each `find` scans to the end, even though the empty last
  alternative already matched at `pos`.
- `count` and `replace_all` call `find` once per match, so n matches cost n
  scans.

RE2 has the same O(n²) shape in `GlobalReplace` for these patterns. It walks
the scan on its DFA, at about a nanosecond a byte, and runs an NFA only over the
span the DFA already found. That is the whole difference.

## 3. Design

### 3.1 An ordered DFA that finds the end

A second lazy DFA, built the same way as today's (states on first sight, 256
transitions per state, a state budget), but leftmost-first:

- **A state is an ordered list** of the byte-consuming pcs threads wait at, in
  priority order, first occurrence wins (as the thread list does). It is not
  sorted. The key is (`begin` flag, ordered list).
- **Closure in priority order:** depth-first, `Split`'s `x` before `y`, as
  `Matcher::add`.
- **Cut at `Match`.** When the closure reaches `kMatch`, the state is a match
  state and everything after it in the list is dropped: a lower-priority thread
  can no longer win. That is the simulation's cut, done once per state instead
  of once per byte.
- **Restart as a sentinel.** An unanchored search is `.*?` in front of the
  pattern at the lowest priority. The list ends with a sentinel `R`. Stepping
  keeps `R` and the closure expands it to closure(pc 0) followed by `R`. A
  `Match` cut removes `R`, so once a match is found, no later start is tried.
  (Today's DFA re-adds pc 0 after every byte, which is right for a set and
  wrong for leftmost-first.)
- **The walk:** from the start state at `pos`, step byte by byte, remember the
  last position where the state was a match state, and stop when the list is
  empty. At the end of the text, use the closure where `$`/`\z` hold, as
  `match_end` does now. The last remembered position is **E**, the end of the
  leftmost-first match. No match state ever means no match.

This is the thread-list simulation without captures, folded into states. Its E
is the simulation's E: the same priority order, the same cut and the same
override rule (a later match state means a higher-priority thread matched).

### 3.2 `find` with E known

```
find(pos):
    prefilter, as now
    E = dfa_end(pos)            -> no match: false
                                -> over budget: today's path, unchanged
    BitState or the simulation over [pos, E]
```

The step-3 run is told to consume no byte past E. Assertions are still judged
against the whole subject, so `$` does not hold at E unless E is the end.
That gives the same match as the unbounded run:

- The winning match ends at E, so it is still found.
- A higher-priority path never reaches `Match` in the full text, or it would
  have won. Cutting it at E changes nothing.
- Lower-priority paths are cut by the winner in both runs.

It also lets BitState take more finds: its bound becomes insts × (E − pos + 1)
instead of insts × (length − pos + 1).

**Cost.** For both slow inputs, E = pos: the step-3 run is one closure. The DFA
still scans to where its list empties, O(n) per find and O(n²) per `count` in
the worst case, as RE2. That is about a nanosecond per byte instead of about 300.
Across a `count`, the step-3 runs cover Σ(E − pos) ≤ n + matches bytes, so the
NFA side is linear.

### 3.3 What does not change

- **Answers.** The DFA only says where to stop. Over budget, `find` runs
  today's path, so no answer depends on the DFA. The differential fuzzer checks
  this as it stands.
- **The blob format.** The DFA is built from the program's instructions at run
  time. No compiler output changes.
- **`is_match` and RLIKE** keep today's set DFA (it stops at the first match
  state and has fewer states).
- **Patterns with `\b`, `\B` or `(?m)` line anchors** keep today's path in this
  step: the DFA (both of them) does not take them. See D2.

## 4. Decisions

- ⚖ **D1. No reverse program.** RE2 runs a second, reversed DFA from E to find
  where the match begins, then runs its NFA anchored on [start, E]. That needs
  a reversed program in the blob (a format change, and a second compile). A
  forward run over [pos, E] costs the same in total (Σ(E − pos) is linear) and
  changes no format. Recommend: no reverse program. Revisit only if a measured
  workload shows the [pos, start) part of the step-3 run mattering.
- ⚖ **D2. `\b` and line anchors in a second step.** RE2 takes them into the DFA
  by keeping the previous byte's class (word or not, newline or not) in the
  state and settling empty-width ops when the next byte arrives. Without it,
  patterns with `\b` or `(?m)^`/`$` keep the O(n²)-at-NFA-speed worst case.
  Recommend: this step without them, a second step with them, with the fuzzer
  set to report time and not only answers in between.
- ⚖ **D3. State budget.** Ordered lists make more states than sets. Today's DFA
  has a fixed 2,048-state budget and stops using the DFA when it is reached.
  RE2 instead flushes the cache and rebuilds, and gives up only when flushes
  come too often (fewer than about 10 bytes per state). Recommend: keep the
  fixed budget for this step and measure how often the slow inputs and the
  ClickBench patterns hit it. Add a flush only if they do.
- ⚖ **D4. One DFA or two.** The ordered DFA can also answer `is_match` (stop at
  the first match state), which would delete the set DFA. It may hit the budget
  on patterns the set DFA fits. Recommend: two now, and measure merging after.

## 5. Testing and measurement

- **Answers:** `make -C tests/fuzzing/native replay` and the differential
  fuzzer, unchanged. Unit tests for the restart-sentinel cut (`a|` on "xa": an
  empty match at 0, not "a" at 1) and the bounded run's `$` (`a$|a` on "ab":
  "a" at 0 without `$` holding at 1).
- **The two slow inputs go into `corpus/tyran`** once they run in milliseconds,
  so CI's replay catches a regression. They are kept out until then, because
  replay has no timeout and they take 80-90 s under ASan.
- **The fuzzer's 60-second alarm stays** as the time oracle.
- **Performance gate:** the §3 table queries of the engine design doc
  (ClickBench, 100M rows), interleaved A/B, must not regress. The two inputs
  must run within 10x of RE2.

## 6. Order of work

1. The ordered DFA: state build, closure, restart sentinel, cut, walk to E.
   Unit tests that compare E against the simulation's end on the existing
   corpus.
2. `find` with E: the bounded BitState and simulation.
3. Measure: the two inputs, the §3 queries, how often the budget is hit (D3).
4. Corpus and replay; fuzz on the x86 box for 6 hours.
5. D2 (`\b`, line anchors), if ruled in.

## 7. Results (2026-12-09, Mac M5 Pro)

Built as §3: `Matcher::dfa_match_end` (matcher.cpp) beside the set DFA, and
`find_bounded` with a consumption `limit` for BitState and the simulation.
States are keyed by what their closure leaves, not by the kernel.

- **The two slow inputs**, `count` at -O2: 12.7 s → 110 ms and 6.1 s → 81 ms
  (RE2: 45 ms and 29 ms in the same run). Both are in `corpus/tyran` now
  (`crash-slow-count-*`).
- **No regression**, interleaved A/B over 1M ClickBench URLs
  (`scratch.hits_rugo_262k`), 8 rounds, 13 general-tier workloads
  (`REGEXP_REPLACE`/`COUNT`/`EXTRACT`/`RLIKE` shapes, incl. the engine doc's
  §3 queries), identical answers: new/base median 0.966-1.021.
- **D3, the budget:** no workload went over 2,048 states. The largest was
  `a.{9}$` at 367; the slow inputs need 78 and 60.
- **D3 revisited, 2026-12-11.** The 20 h fuzz run found two inputs that do go
  over (crash-30012000, and crash-13093 from the run before). With the DFA
  given up, `find` fell back to step 3 over the whole subject: 49.6 s against
  RE2's 0.2 s on 4 KB. Ruled: flush and go on, as RE2 does. A full DFA now
  drops every state and continues from the one it was building, so at worst
  one state is built per byte, and no path gives up on the DFAs any more.
  `usable` and the fallbacks are deleted; only an anchored pattern skips the
  DFAs. The two inputs now take 2.1 s and 0.32 s. Against RE2 at its default
  8 MB they are 1.7x slower and 2x faster; RE2 at 256 MB, as the fuzz
  harness gives it, takes 0.33 s and 0.37 s. A 65,536-state budget brings the
  first to 0.36 s, so the remaining gap is flush churn at 2,048 states (2 MiB
  of transitions per DFA). RE2 also gives up on its DFA when it flushes too
  often for the bytes it covers.
  - shortcut: tyran never gives up; add RE2's bail-out only if a real pattern
    is slower flushing than step 3 would be.
- **D3, budget raised to 4,096, 2026-12-16.** The 6 h fuzz run found two
  nullable patterns (crash-140001000, crash-150001000) whose `count` makes
  ~4.3k finds on ~4.5 KB, each scanning to the end of the subject, with an
  ordered-DFA working set a little over 4,096 states. At 2,048 every find
  flushed (6,211 flushes, 3.3 s and 1.8 s against RE2's 76 and 50 ms). Ruled:
  4,096 states (4 MiB of transitions per DFA): 123 and 85 ms, 28 flushes.
  8,192 measured 110 and 79 ms; byte-class rows with a byte budget, RE2's
  layout, were the alternative not taken.
- **A decoded blob can disagree.** A hand-made program that saves slot 1
  partway through makes step 3's end differ from the DFA's. `find` reports it
  as a malformed program (`std::runtime_error`, as `check_span` does).
- **A bug the first fuzz round caught:** the walk stopped when no thread
  waited on a byte, and missed a thread that stood only at `$` after the last
  byte (`b$|c` on "ab" found nothing). Fixed, with a unit test and
  `corpus/tyran/crash-match-end-dollar-after-last-byte`.
