# Tyran — the regex engine (design, 2026-12-08)

Status: **steps 1-5 built (2026-12-08)** — `tyran/` compiler and runtime, all tiers,
differential tests (`tests/unit/tyran`). `REGEXP_REPLACE`, `REGEXP_EXTRACT`,
`REGEXP_COUNT` and `RLIKE` run on tyran; the Cython RLIKE compilers and the
`_DFA_EXTRACT` extractor are deleted. Step 6 is built (§7): general-glob LIKE, LIKE ANY
and NOT LIKE ALL run on tyran; LIKE's own compilers are deleted. Rulings marked ⚖ are the architect's (2026-12-08).
Items marked ◻ are recommendations awaiting a ruling.

## 1. Why

`REGEXP_REPLACE` is published but only runs as whole-string capture extraction
(`REGEXP_REPLACE(s, '^…(grp)…$', '\1')` → `_DFA_EXTRACT`). Everything else is
refused. `RLIKE` refuses patterns whose state table is too large. RE2 was
declined as an execution engine: our own matchers are several times faster on
the shapes SQL workloads use.

Tyran is a small, opinionated regex engine for SQL engines. It is part of this
repo, like draken and rugo, and depends on nothing in `opteryx/`.

## 2. Rulings

- ⚖ **RE2 may parse, never execute.** RE2's parser turns the pattern into a
  syntax tree at plan time. No RE2 matcher (`RE2`, `DFA`, `NFA`, `Prog`) runs.
- ⚖ **RE2 answers.** Leftmost match, first alternative wins, greedy unless
  written lazy. Every tier must give the answer RE2 would. Where RE2 has no
  consistent answer, a loop whose body can match empty, tyran gives Perl's: an
  iteration that matches empty ends the loop (ruled 2026-12-13,
  [TYRAN_EMPTY_ITERATION_DESIGN.md](TYRAN_EMPTY_ITERATION_DESIGN.md)).
- ⚖ **Bytes.** `.` is one byte. A class member is one byte. Subjects are byte
  strings; VARCHAR is matched as its UTF-8 bytes.
- ⚖ **Slow path.** A pattern that is valid but fits no fast tier runs on a
  general matcher inside tyran. It is not refused.
- ⚖ **LIKE / ILIKE / LIKE ANY stay where they are** unless tyran is measured
  faster for them.
- ⚖ **New client functions are in scope.**
- ⚖ **Draken includes tyran** (2026-12-08). Tyran is the regex library of
  opteryx, rugo and draken, not an external dependency. Its runtime half is
  compiled into the draken extension, so it ships in both wheels.
- ⚖ **Tyran is also released as a standalone Python library** (2026-12-08).

## 3. Shape

Two halves, so RE2's parser never reaches the rugo wheel:

| half | contents | depends on | shipped in |
|---|---|---|---|
| `tyran/compile/` | pattern + template → program blob | RE2 parser (`third_party/re2`) | `opteryx_core` only (plan time) |
| `tyran/runtime/` | program blob + byte strings → matches / output | nothing | wherever draken kernels are |

- Pure C++. No Python, no draken types, no opteryx includes.
- The runtime's primitive is one byte string, `(pointer, length)`, against a
  reusable `Matcher`. Draken strings are 16-byte slots, not offsets-plus-data,
  so the batch loop belongs to the draken kernel, which calls tyran per row
  with no allocation. Batch entry points are added per tier where they pay.
- The program blob is versioned and owned by tyran. Opteryx passes it as a
  constant VARBINARY operand, as it does today.
- The compiler picks one execution tier per pattern at plan time and records
  it in the blob. There is no run-time tier switching. EXPLAIN and telemetry
  name the tier, so the slow path is never hidden.

### Tiers

| tier | what it runs | source |
|---|---|---|
| step program | anchored whole-string extraction and templates | today's `_DFA_EXTRACT`, widened (class runs, several captures, literal alternation) |
| class-run replace | global replace where the pattern is one byte class or one class repeated | new; SIMD classify, size pass then fill pass |
| literal | pattern with no metacharacters | existing SIMD substring search |
| state table | boolean match; match boundaries for templates without group references | today's `dfa_walk.h` (skip-ahead, prefilter, row interleave) |
| general | everything else, including captures and lazy quantifiers | new; see "Inside the general tier" below |

### Inside the general tier (2026-12-08)

Cheapest first; each step only runs when the one before cannot answer:

1. **Prefilter.** The compiler records the longest literal every match must
   contain (`google\.(com\|ru)` -> `google.`). A row without it is rejected
   with one substring search.
2. **Lazy DFA.** States are built from the program as the data visits them
   (at most 4,096; 1 KiB each up to 512 states, then rows by byte class). It answers "is there a match?" with one table
   load and one test per byte, and skips stretches no match can begin in. It
   is the whole of `RLIKE`; for replace and extract it rejects rows without a
   match (skipped for `^`-anchored patterns, which fail fast anyway). Not used
   when the pattern has `\b`, `\B` or `(?m)` line anchors.
3. **Boundaries and captures.** A depth-first search in priority order that
   never tries an (instruction, position) pair twice (RE2's BitState), while
   instructions x subject length fits 256 Kbit; past that, the thread-list
   simulation. Both jump over positions where no match can begin.
   **Since 2026-12-09** a second, ordered lazy DFA first finds where the
   leftmost-first match ends, and step 3 runs only up to there
   ([TYRAN_MATCH_END_DFA_DESIGN.md](TYRAN_MATCH_END_DFA_DESIGN.md)). It takes
   the patterns step 2 takes, unanchored only. **Since 2026-12-11** a DFA that
   fills its state budget (4,096 since 2026-12-16) flushes and goes on, as RE2 does, instead of
   being given up.
   **Since 2026-12-26** a one-pass pattern whose matches all begin with the same text skips
   both DFAs: one walk from each place the text occurs gives the match and its groups. If the
   walks keep failing, the DFAs take over, so the cost stays linear.

Measured on 100M ClickBench rows, Mac, before -> after these three steps,
answers identical:

| query | before | after |
|---|---|---|
| `URL RLIKE '(?i)google\.(com\|ru)'` | 1984 ms | 168 ms |
| `URL RLIKE '\bauto\b'` | 2100 ms | 228 ms |
| `URL RLIKE 'a.{9}$'` (too many states for the eager DFA) | 2977 ms | 430 ms |
| `REGEXP_REPLACE(URL, 'yandex\.([a-z]+)', 'Y.\1')` | 4345 ms | 316 ms |
| `REGEXP_REPLACE(URL, '([a-z]+)\.(ru\|com)/', '\2:\1/')` (64% of rows match) | 10740 ms | 2395 ms |

For scale: `URL RLIKE 'google\.(com\|ru)'` on the existing eager DFA is 118 ms,
and the no-regex control `URL <> ''` is 62 ms.

## 4. Syntax (◻ recommendation)

Accept whatever RE2 parses in byte (Latin-1) mode with Perl-style flags:

- literals (non-ASCII literals are their UTF-8 bytes), `.`, `[...]`, `[^...]`
- `\d \w \s \D \W \S`, POSIX classes `[[:alpha:]]` — ASCII meaning
- `^ $` (text start/end; line start/end under `(?m)`), `\A \z`, `\b \B` (ASCII)
- `* + ? {n} {n,} {n,m}` and the lazy forms `*? +? ?? {n,m}?`
- `|`, `(...)`, `(?:...)`, `(?P<name>...)` (the name is ignored)
- inline flags `(?i)` (ASCII case only), `(?s)`, `(?m)`, `(?U)`
- `\C`, escapes `\n \t \xHH \Q...\E`

Refused at bind, with a message naming the construct:

- `\p{...}` / `\P{...}` — Unicode classes have no meaning over bytes
- a non-ASCII character inside `[...]` — it is several bytes, not one member
- what RE2 itself rejects: lookahead, lookbehind, backreferences in the
  pattern, possessive quantifiers, repeat counts over 1000

Consequence of bytes, to document for users: `.` and `[^x]` can match half of
a multi-byte character, and `(?i)` does not fold `É`/`é`.

## 5. Behaviour (◻ recommendation)

All functions: the pattern (and template) must be constants; a NULL subject
gives NULL; no flags argument — flags are written inline (`(?i)`).

- **`s RLIKE pat` / `NOT RLIKE`** — true when the pattern matches anywhere in
  `s`. Unchanged.
- **`REGEXP_REPLACE(s, pat, rep)`** — replaces every non-overlapping match,
  left to right. No match returns `s` unchanged. In `rep`: `\0` is the whole
  match, `\1`–`\9` are groups, `\\` is a backslash; any other backslash
  sequence, or a group number the pattern does not have, is refused at bind.
  `$1` is plain text. An unmatched optional group inserts nothing. Empty
  matches follow RE2 `GlobalReplace` (`REGEXP_REPLACE('abc', 'x*', '-')` is
  `-a-b-c-`). Alias `REGEX_REPLACE` kept.
- **`REGEXP_EXTRACT(s, pat[, group])`** (new) — the first match's group
  (`group` defaults to 1 when the pattern has a group, else 0). NULL when
  there is no match, so no-match and empty-match are distinguishable.
  A `group` outside 0..groups, or not a constant integer, is refused at bind.
- **`REGEXP_COUNT(s, pat)`** (new) — number of non-overlapping matches, INT64:
  the replacements `REGEXP_REPLACE` makes, so an empty match where the last
  match ended is not counted (`REGEXP_COUNT('x', 'x*')` is 1; Python `re` and
  Arrow's `count_substring_regex` say 2).

Not proposed: `REGEXP_LIKE` (it is `RLIKE`), a `'g'` flag, `REGEXP_EXTRACT_ALL`
/ `REGEXP_SPLIT` (array results — separate decision).

## 6. Testing

- Differential tests in `tests/` against PyArrow's `match_substring_regex`,
  `replace_substring_regex`, `extract_regex`, `count_substring_regex` — these
  are RE2, so they are the reference for "RE2 answers". PyArrow is allowed in
  `tests/` only.
- Every tier is run against the general tier on generated subjects: the fast
  tiers must agree with the slow path byte for byte.
- sqllogictest cases for each function, including each refusal.

## 7. Order of work

0. **Baselines before the first edit**: ClickBench Q28, the RLIKE benchmarks
   (`dfa_engine_baseline_bench_2026_10_26`), Mac and x86.
1. `tyran/` skeleton, build wiring in `build_common.py`, RE2-parse → tyran
   program, the general tier, differential tests.
2. `REGEXP_REPLACE` unrestricted: general tier plus today's extractor as the
   step-program tier. Catalog restriction (`domain=('\1',)`, `dfa-regex`)
   removed; docs examples added.
   **Built.** The optimizer tries the extractor first, then compiles with tyran
   and rewrites to `_TYRAN_REPLACE(s, program)`. The kernel is
   `draken/ops/kernels/function_regexp.cpp`. It runs once
   per live physical value and keeps the input's shape. Until
   2026-12-25 `\\1` in the replacement was read as `\1`; it is now a backslash
   followed by `1`, as §5 says.
   **Moved (2026-12-22):** `REGEXP_*` calls are now compiled in the binder, as
   `RLIKE` is (`binder/pattern_compile.py`), so they also run in `ORDER BY`,
   `JOIN ... ON` and `PARTITION BY`, and with the optimizer off. A typed NULL
   pattern, template or group answers NULL for every row.
3. Fast replace tiers: class-run, literal, widened step programs. Each is
   benchmarked against the general tier and deleted if not faster.
   **Literal and class-run built.** Both are a faster `find` inside the
   matcher (scalar: `string_view::find`, a 256-entry table); every program
   still carries its instructions, so tests run each tier against the general
   one. Measured on 200k URL-like strings (Mac, one thread, MB/s of input):

   | pattern -> template | general | tier |
   |---|---|---|
   | `www\.` -> `` | 123 | 2046 |
   | `http://` -> `https://` | 110 | 1654 |
   | `quick` -> `slow` (rare) | 124 | 2679 |
   | `[aeiou]` -> `_` | 68 | 538 |
   | `[0-9]+` -> `#` | 90 | 980 |
   | `\s+` -> ` ` | 108 | 1427 |
   | `[0-9]+` -> `<\0>` | 88 | 779 |

   **Widened step programs not built**: it means either extending the Cython
   extractor that step 4 deletes, or a new anchored tier in tyran.
   ⚖ Folded into step 4 (2026-12-08), when the extractor moves into tyran.
4. `RLIKE` onto tyran, and the extractor with it (the step-program tier,
   widened: class runs, several captures, literal alternation): the state-table walker and op-program move from
   draken/opteryx into `tyran/runtime`; too-large patterns use the general
   tier instead of being refused. Must be performance-neutral.
5. `REGEXP_EXTRACT`, `REGEXP_COUNT`. **Built (2026-12-08):** the optimizer
   rewrites both to `_TYRAN_EXTRACT` / `_TYRAN_COUNT`
   (`draken/ops/kernels/function_regexp.cpp`, beside `_TYRAN_REPLACE`), once per
   physical value, shape-preserving; extract slices the input (no copy).
   `_rewrite_predicate` now rewrites a function's arguments before the function,
   so a regex call nested in another call (`LENGTH(REGEXP_EXTRACT(..))`) is
   rewritten too; before, it was refused (REGEXP_REPLACE included).
6. LIKE: measure only. It moves if tyran is faster, otherwise it stays.
   **Measured (2026-12-08):** `COUNT(*) WHERE <filter>` on
   `scratch.hits_rugo_262k` (Mac), LIKE on its own paths vs the same filter as
   `RLIKE` (`%`→`.*`, `_`→`.`, `(?s)`, a leading/trailing `%` drops the anchor),
   interleaved, alternating order, median of 7; counts agree in every case.

   | filter | LIKE path | tyran tier | LIKE | tyran | tyran/LIKE |
   |---|---|---|---|---|---|
   | `URL LIKE '%google%'` | InStr | literal-program | 53.3 ms | 129.8 ms | 2.43 |
   | `Title LIKE '%Google%'` | InStr | literal-program | 27.0 ms | 75.3 ms | 2.79 |
   | `URL ILIKE '%google%'` | IInStr | general | 48.4 ms | 176.5 ms | 3.65 |
   | `URL NOT LIKE '%google%'` | NotInStr | literal-program | 162.8 ms | 124.3 ms | 0.76 |
   | `URL LIKE 'http://%'` | prefix | literal-program | 123.7 ms | 121.2 ms | 0.98 |
   | `URL LIKE '%.html'` | suffix | literal-program | 115.7 ms | 116.3 ms | 1.01 |
   | `URL LIKE 'http://%yandex%'` | glob | table | 209.0 ms | 130.7 ms | 0.63 |
   | `URL LIKE '%google%search%'` | glob | table | 243.0 ms | 117.5 ms | 0.48 |
   | `URL LIKE '%a_b%'` | glob | table | 284.7 ms | 225.7 ms | 0.79 |
   | 3 ORed `LIKE '%x%'` | LIKE ANY | table | 406.6 ms | 193.1 ms | 0.47 |

   `Title ILIKE '%яндекс%'` has no tyran row: `(?i)` is ASCII-only and tyran
   refuses it. Tyran is faster on general globs and LIKE ANY, level on prefix and
   suffix, and slower on a plain contains and on ILIKE (a case-folded literal
   falls to the general tier). "glob" is `draken_like`: `URL` and `Title` are
   VARBINARY here, and the op-program and DFA paths took only VARCHAR. InStr
   beats NotInStr 3x because rugo's raw-page search settles the positive case;
   for NOT LIKE its mask is only a hint and every value is searched again.

   **Moved (2026-12-08)**, on the rule "moves if faster": the optimizer
   (`predicate_rewriter.rewrite_like_to_tyran`, after the exact / prefix /
   suffix / contains rewrites) turns a case-sensitive LIKE or NOT LIKE with a
   constant pattern over VARCHAR or VARBINARY into RLIKE / NOT RLIKE on a tyran
   program (`pattern_compile.like_to_regex`: `%`→`.*`, `_`→`.`, every other
   byte `\xHH`, under `(?s)`). LIKE ANY and NOT LIKE ALL become one alternation,
   unless a pattern in the group is exact, prefix or suffix: `draken_like_any`
   tests those directly, and such a group measured 1.7x slower as an
   alternation. ILIKE, LIKE ALL, NVARCHAR (`_` is a character) and
   non-constant patterns keep their kernels; with the optimizer off a LIKE runs
   on the `draken_like` glob. Deleted: `vector_dfa_compile.pyx`
   (`compile_like_dfa`, `compile_like_program`), `draken_like_adaptive`,
   `draken_like_program`, `like_dfa_ctx`.

   **General tier made fast first (2026-12-08):** prefilter, lazy DFA and
   BitState, above. **Part built (2026-12-08):** a pattern neither RLIKE compiler takes is
   compiled by tyran and run by `draken_rlike` on the general tier (the blob's
   `TYRN` magic selects it, once per batch). Nothing is refused for size,
   case-fold, inner anchors or non-ASCII content any more. The DFA walker,
   the op-program and their Cython compilers have NOT moved yet, so the fast
   paths are byte-for-byte what they were.

   **Step tier built (2026-12-08):** `Tier::kSteps` (blob version 4). The
   compiler takes `^`, plain literals, greedy optional literals, `([^X]+)`
   captures followed by X, and a closing `$` or greedy `.*`/`.+` that reaches
   the end; every match then spans the whole value, optional literals are the
   only choice points (resume stack), and literals of up to 8 bytes compare as
   one masked word. When the template is one group, `_TYRAN_REPLACE` answers
   with slices of the input (borrowed arena, nothing copied). Q28 gate
   (⚖ within 2.5% of `_DFA_EXTRACT` or faster), interleaved A/B on
   `scratch.hits_rugo_262k`, 11 rounds, identical answers: extractor 324.6 ms median, tyran
   331.7 ms; ratio 1.017 min / 1.022 median (it was 4.43 on the general tier).
   Not yet widened (class runs, literal alternation).

   **Step 4 landed (2026-12-08):**
   - `REGEXP_REPLACE` always compiles to tyran (Q28 runs on the step tier);
     `_DFA_EXTRACT`, `vector_dfa_extract.pyx`, `_dfa_extract_shape.h` and
     `src/cpp/dfa_simd_dispatch.h` are deleted. The step tier also takes a
     lazy `.*?` before `$`, the last shape the extractor took that it did not.
   - The two walkers moved into tyran: `tyran/include/tyran/table_walk.h`
     (byte-DFA table, was `dfa_walk.h`) and `tyran/include/tyran/literal_program.h`
     (was `like_program.h`). LIKE still uses both through its own Cython
     compilers (`vector_dfa_compile.pyx`, now LIKE-only and RE2-free), until
     step 6 decides LIKE.
   - `RLIKE` compiles with `tyran.compile(pattern, match_only=True)` (C++
     `tyran::compile_for_match`). That allows two match-only tiers that carry
     a walker blob (program blob version 5): `kLiteralProgram` (literals
     joined by `.*`/`.+`, tried first) and `kTable` (any pattern
     whose DFA fits 512 states; `(?i)` since 2026-12-24, inner assertions since 2026-12-26). Everything else
     keeps the tyran tiers. `draken_rlike` decodes only tyran programs.
   - `vector_rlike.pyx` was dead (no caller) and is deleted; `vector_ops` no
     longer compiles RE2 at all.
   - Behaviour change: the old table compiler read `(?s).` as "any byte but
     newline"; tyran's table reads it as any byte, as RE2 does.
   - RLIKE A/B, old Cython compilers vs tyran, interleaved, 7 rounds,
     `scratch.hits_rugo_262k`, identical row counts, median ratio
     tyran/old: `google` 1.008, `^http://.*yandex` 1.005,
     `yandex.*search.*text=` 1.004, `google\.(com|ru)` 0.997, `[0-9]{5}` 0.998,
     `^https?://[a-z]+\.ru/` 1.004, `a.{3}$` 0.995, `\.(jpg|png|gif)$` 0.996,
     `(?i)google` 0.995, `\bauto\b` 0.986. Performance-neutral.

## 8. Open points

- ◻ §4 syntax and §5 behaviour.
- The slow path has a cost per byte several times the state table's. Whether a
  query should say so (a warning, or only EXPLAIN/telemetry) is undecided;
  the proposal is EXPLAIN/telemetry only.
- State-table size limit: the budget above which a pattern goes to the general
  tier is a measured number to be set in step 4, not guessed here.
