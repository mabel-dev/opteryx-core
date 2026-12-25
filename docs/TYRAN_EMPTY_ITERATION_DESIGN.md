# tyran: an iteration that matches empty ends the loop

Status: built 2026-12-13. D1-D4 ruled as recommended (⚖ below); results in §6.

## 1. The bug

The 20 h fuzz run (2026-12-10) found one disagreement where tyran is the odd
one out against Perl and PCRE2. Minimal form: `(?:|.+?)+-` on `a-b-`. Perl,
PCRE2 and RE2 find 0..2; tyran and Go's `regexp` find 0..4.

Perl's rule (PCRE2 has the same one): when an iteration of a `*`, `+` or
`{n,}` loop matches the empty string, the loop ends there and the match goes
on after it. The empty iteration counts, and its captures are kept.

tyran, like Go, has no such rule. It runs threads in priority order and drops
a thread that comes back to an instruction already seen at the same position.
For `(?:|.+?)+-` at offset 1, after `.+?` has taken the `a`:

- The lazy `.+?` exits and reaches the loop, so iteration 2 starts. Its first
  branch is empty, which leads back to the loop split. The split was already
  seen at this offset, so the thread is dropped, and with it the exit the
  empty iteration should have taken.
- The second branch, `.+?` taking a byte, survives ahead of the `-` thread, so
  the match runs on to 0..4.

## 2. The engines on 21 variants

| pattern | subject | Perl | PCRE2 | RE2 | Go | tyran |
|---|---|---|---|---|---|---|
| `(?:\|.+?)+-` | a-b- | 0..2 | 0..2 | 0..2 | 0..4 | 0..4 |
| `(?:\|.+?)*-` | a-b- | 0..2 | 0..2 | 0..2 | 0..4 | 0..4 |
| `x(?:\|.+?)*-` | xa-b- | 0..3 | 0..3 | **0..5** | 0..5 | 0..5 |
| `(?:\|.+?){2,}-` | a-b- | 0..2 | 0..2 | 0..2 | 0..4 | 0..4 |
| `(\|.+?)+-` | a-b- | 0..2 (g1 1..1) | 0..2 | **0..4** | 0..4 | 0..4 |
| `(?:(?:\|.+?)+\|z)+-` | a-b- | 0..2 | 0..2 | 0..2 | 0..4 | 0..4 |
| `x(?:\|a+)*` (google/re2#715) | xa | 0..1 | 0..1 | **0..2** | 0..1 | 0..1 |

The other 14 variants agree everywhere: `{2}`, `{2,3}`, `{1,3}`, the unrolled
`(?:|.+?)(?:|.+?)-`, `(?:.+?|){2,}-`, `(?:a?)+b`, `(?:a*?)+`, `(?:a??)+`,
`(?:a|b??)+c`, `(?:x*)*y`, `(?:|b)+`, `(?:b|)+`. The script is
`scratchpad/tybug/iter_cmp.py`.

**RE2 has no consistent rule here.** `(?:|.+?)+-` gives Perl's answer, but adding a
capture group, `(|.+?)+-`, gives Go's. `x(?:|.+?)*-` gives an answer neither
Perl nor Go gives. RE2's compiler has the same single loop-back for `+` that
Go and tyran have. Its unflattened program, walked in priority order, gives
0..4. The Perl-like answers come from `Prog::Flatten` reordering threads, the
same pass behind #715. So "tyran gives RE2's answer" cannot be met for this
class without copying that bug.

## 3. Proposed mechanism: a compile-time "consumed yet" copy

Compile the body B of a loop whose body is nullable twice: B0 then B1.

- The loop enters B0. Every byte-consuming instruction in B0 continues into the
  matching instruction of B1, so B0 is "this iteration has not consumed yet"
  and B1 is "it has".
- B0's end goes to the loop exit: the iteration was empty, so the loop ends.
- B1's end goes back to the loop split.

Byte classes, assertions and captures are unchanged. Every matcher (BitState,
the thread list, the three lazy DFAs) runs the program as it does today; none
of them changes. Checked by hand on the table's cases:

- `(|.+?)+-` gives 0..2 with g1 1..1.
- `x(?:|.+?)*-` gives 0..3.
- `x(?:|a+)*` gives 0..1.

Nested nullable loops nest the copies: B0 and B1 each hold the inner loop's two
copies. Shifting B0's consuming instructions by the offset between the copies
lands them on the same instruction in B1, at every depth. So one rule covers
nesting. It replaces today's `(e+)?` rewrite of a nullable `*` (compile.cpp
`kRegexpStar`), which only fixes the first iteration.

Cost: each nullable loop doubles its body. That is 2^k for k nested nullable
loops. It applies only where a body can match empty, which should be rare in real
patterns. Not yet checked against the engine doc's §3 queries. A non-nullable body, such as `[a-z]+` or `(?:ab)*`, compiles
as it does today.

The match-only tiers (table, literal program, step) answer only "is there a
match", which this rule does not change. Their compilers do not have to
follow it, but each one's handling of a nullable loop needs a check during the
build.

## 4. Decisions

- ⚖ **D1. Target semantics.**
  - (a) Perl/PCRE2: an empty iteration ends the loop.
  - (b) Keep the thread-priority answer, as Go does, and record this class as a
    known difference from Perl.
  - RE2's answer is not on offer (§2).
  - *Recommend (a):* it is the only consistent rule that matches RE2 where RE2
    is self-consistent, and SQL users expect Perl/PCRE behaviour. This changes
    the ruling "tyran gives RE2's answer" to "tyran gives RE2's answer, and
    Perl's where RE2 is inconsistent".
- ⚖ **D2. Mechanism.**
  - (a) Compile-time copies (§3): no matcher change, and the DFAs keep working.
  - (b) A per-thread "iteration start" register, as PCRE does: it adds state to
    every thread and the DFAs cannot carry it.
  - *Recommend (a).*
- ⚖ **D3. Size.** The copies count against the existing instruction limit, and a
  pattern over the limit is refused at compile time with an error naming the
  nested nullable loops. There is no fallback to the old semantics.
  *Recommend this.*
- ⚖ **D4. The fuzz oracle.** With (a), tyran still disagrees with RE2 on cases
  like `(|.+?)+-` and `x(?:|.+?)*-`, now with RE2 as the one that is wrong. The
  in-process harness has no Perl.
  - (a) Skip the position compare when the pattern has a loop over a nullable
    body: the harness can tell from RE2's parse.
  - (b) Keep comparing and judge each such finding by hand.
  - *Recommend (a),* with Perl kept as the offline judge in `judge5.py`.

## 5. Build and check (once ruled)

1. compile.cpp: the copy rule for nullable `*`, `+` and `{n,}` bodies. Drop the
   `(e+)?` rewrite.
2. Unit tests: the §2 table against Perl's column, plus the 14 agreeing
   variants.
3. Fuzz: the D4 change, then replay the corpus. All 37 findings from the
   12-10 run must give the same answers, except crash-30006000, which should
   now give Perl's.
4. Interleaved A/B over the 1M ClickBench URLs: answers identical, and timings
   within noise.
5. `make q`, `make slt`, `make ci`.

## 6. Results (2026-12-13)

- **The fix:** compile.cpp `empty_ending_loop` replaces the `(e+)?` rewrite.
  All 21 variants in §2 give Perl's answer, including `(|.+?)+-`'s g1 1..1.
- **Random check against Perl** (`scratchpad/tybug/rand2.py`, seed 1, 20,000
  patterns built around loops over bodies that can match empty):
  - Match bounds agree with Perl on all of them. Old tyran differed on 483.
  - Nothing that agreed before now differs.
  - 54 differ from Perl in capture groups only, and old tyran differed on
    those too. In 44 of them tyran gives RE2's groups. The other 10 mix the
    two: the outer group follows Perl's empty last iteration, and the inner
    group keeps its value as RE2 does.
  - *Corrected 2026-12-25.* This note used to say Perl unsets an inner group in
    a later iteration that skips it. It does not: `((a)|b)+` on `ab` leaves
    group 2 as `a`. Perl keeps what an abandoned attempt captured:
    `(?:(.)|)*-` on `a-` gives group 1 as `-`, the byte matched after the loop.
    A new 20,000-pattern check gave 94 differences. In 74 a literal follows the
    loop, and in 58 of those a Perl group covers that literal, which no
    iteration can have captured. The 54 were not kept, so
    `test_groups_of_a_loop_whose_body_can_match_empty` holds a small set of
    both kinds.
- **Unit tests:** `test_empty_iteration_ends_the_loop` covers the table, and
  `(a*)*` and `(a*)+` (group 1 is now Perl's empty last iteration) leave the
  RE2 template comparison. 529 tyran tests pass.
- **Fuzz (D4):** fuzz_tyran.cpp `loop_over_nullable` skips RE2's position
  checks (count, replace_all, extract, find) for such patterns and keeps
  is_match.
  - All 37 findings of the 12-10 run are in this class, and all now replay
    clean.
  - The cost: 11 of the 51 parsed corpus inputs lose their position checks.
    RE2 cannot judge those positions, so the class is now covered only by the
    unit tests and the Perl check above.
- **Size (D3):** 14 nested loops like `(?:n|(?:m|...x*)*)*` are now refused
  ("pattern too large: ..."). 12 compile.
- **Speed:** interleaved A/B, 8 rounds over the 1M ClickBench URLs, 13
  workloads (none has such a loop): answers identical, new/old 0.975-1.007.
