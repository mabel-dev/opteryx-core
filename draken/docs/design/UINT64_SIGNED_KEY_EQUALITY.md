# UINT64 × signed key equality

Status: **BUILT 2026-12-18** (option A + DECIMAL128 → K128; decisions in §6, all
DECIDED by the architect 2026-12-18). Acceptance tests:
`tests/sql/test_uint64_signed_key_equality.py` (§7) and the boundary-value
`test_join_key_integer_widths_interoperate`.

As built:
- One rule, `uint64_signed_key_type` (`opteryx/types/logical_type.py`): UINT64 ×
  INT8/16/32/64 → DECIMAL(38,0). Used by `_key_pair_target` (compiler; every equi-join
  kind, semi/anti, set-op joins, GROUPJOIN, and now ASOF `ON` keys via
  `_asof_key_coercions`), `_asof_match_coercions`, and `_set_op_common_type` (binder).
- UINT64 × DECIMAL already took the DECIMAL128 join target (DECIMAL(38,18)) and the
  set-op target (e.g. DECIMAL(23,2)); B makes those exact. Forcing DECIMAL(38,0) onto a
  scaled DECIMAL side would truncate its fraction, so that pair keeps its target.
- Statistics gate (§4 B2, accepted as part of A): a join key pair stays uncast when the
  UINT64 side is a scan column whose authoritative manifest `min_max` max is < 2⁶³
  (`_below_sign_bit`). No statistics, stale statistics, a computed column, or a UNION
  output identity (it reuses the left leg's identity but carries every leg's values):
  cast. Set operations take no gate: their output type must not depend on data.
- `_key_id_wide`: a single DECIMAL128 key is K128.
- ASOF MATCH_CONDITION signed × unsigned (§3.4.2): cast to DECIMAL(38,0) for UINT64,
  else INT64 (holds every narrower signed/unsigned value).
- The UnionNode compile now records the union's own (coerced) column types: the output
  reuses the left leg's identities, so the type map still held the left scan's UINT64
  and chose K64 for COUNT(DISTINCT) over a DECIMAL(38,0) union.
Companion to `E39_128bit_key_identity.md` (§8.12, §10). `docs/design/` does not
exist, so this sits beside E39.

## 1. The bug

Keyed operators decide equality from a key id and never compare key bytes. A single
fixed-width key is K64: its 64-bit `draken_hash`, treated as exact because the seed
is the value and the mix is a bijection. Integer seeds are the value extended to 64
bits: sign-extended for signed types, zero-extended for unsigned
(`fixed_int_hash`, `draken/ops/fixed_int_ops.h:379`). That is exact across every
width mix except **UINT64 × signed**, where a UINT64 value v ≥ 2⁶³ has the same
seed as the INT64 value v − 2⁶⁴:

| UINT64 | aliases INT64 |
|---|---|
| 2⁶⁴−1 | −1 |
| 2⁶³ | −2⁶³ |

The join compiler trusts the hash to handle every integer pair:
`_join_key_coercions` (`opteryx/managers/execution/compiler.py:6322`) skips every
INTEGER×INTEGER pair as "verified interoperable". The test that pins that trust,
`test_join_key_integer_widths_interoperate`
(`tests/unit/operators/test_wp07_filter_join_nogil.py:229`), uses only the values
1–4. The `hash_uint64` comment and the E33 block in `draken/ops/hash.h` (~503) say
hash and `in_list` "only need bit-pattern consistency". That holds within one type
and is false between types.

**This cannot be fixed inside 64 bits.** UINT64 ∪ INT64 holds 2⁶⁴ + 2⁶³ distinct
values. A 64-bit id has 2⁶⁴. Any 64-bit id for both types collides somewhere.

## 2. Evidence (run 2026-12-18 against main)

Repros: `/private/tmp/claude-501/s/184643107966/scratchpad/u64/repro.py` (parent
session) and `probe*.py` beside it in `/private/tmp/claude-501/s/727751427936/scratchpad/u64/`.
`u` is UINT64 {2⁶⁴−1, 2⁶³, 5}; `i` is INT64 {−1, −2⁶³, 5}. Only 5 should match.

| query | result | correct? |
|---|---|---|
| `i.k IN (SELECT k FROM u)` and the reverse | aliases match | ✗ |
| `i.k NOT IN (SELECT k FROM u)` | nothing | ✗ |
| `EXISTS (… a.k = b.k)` | aliases match | ✗ |
| `u LEFT / RIGHT / FULL JOIN i ON u.k = i.k` | pairs 2⁶⁴−1 with −1, 2⁶³ with −2⁶³ | ✗ |
| `i INTERSECT u`, `i INTERSECT ALL u`, `u EXCEPT i` | aliases treated as equal | ✗ |
| `u INNER JOIN i` (plain scans) | (5, 5) | ✓, by luck (§2.1) |
| `(SELECT k FROM u GROUP BY k) INNER JOIN (SELECT k FROM i GROUP BY k)` | aliases match | ✗ |
| `u CROSS JOIN i WHERE u.k = i.k` | (5, 5) | ✓ (comparison kernel, not a key id) |
| `u.k IN (-1, -2⁶³)`, `i.k IN (2⁶⁴−1)` (literal lists) | nothing | ✓ |
| `u UNION i`, `GROUP BY` over `u UNION ALL i` | error: `draken_cast_uint_to_int64: value 18446744073709551615 out of range for INT64` | refused (§3.3) |
| every UINT32 × INT32 query | correct | ✓ |

### 2.1 Why INNER JOIN is right

Not the runtime min/max bound: `_runtime_bound_type_ok` (compiler.py:7847) refuses
any pair whose physical types differ, and the runtime key filter is only wired
after the bound accepts. Refuted.

It is **CorrelatedFilters** (`opteryx/planner/optimizer/strategies/correlated_filters.py`),
a plan-time rewrite. On inner and nested-loop joins only, it pushes each leg's
realised key range from the parquet statistics onto the other leg's scan. min(u) ≥ 0
always, so `i.k >= min(u.k)` removes every negative INT64. max(i) ≤ 2⁶³−1 always, so
`u.k <= max(i.k)` removes every UINT64 ≥ 2⁶³. The aliasing rows never reach the
join. Put the keys behind a `GROUP BY`, which drops the statistics, and INNER JOIN
returns the aliases too (table above). INNER JOIN is broken; the optimizer hides it
when statistics flow.

## 3. Inventory

### 3.1 Where UINT64 meets a signed key with no cast: wrong answers

Every join compile path goes through `_join_key_coercions`: `_compile_join` (5717),
`_wire_groupjoin` (5957, used by `_compile_groupjoin_organic`), and
`_compile_groupjoin_outer` (6169). The INTEGER×INTEGER skip applies at all three.

| operator | path | status |
|---|---|---|
| INNER join | `_compile_join` | wrong without statistics (§2.1) |
| LEFT / RIGHT / FULL join | `_compile_join` | wrong, verified |
| semi / anti: IN-subquery, EXISTS, NOT EXISTS | decorrelated to a semi or anti join | wrong, verified |
| NOT IN (null-aware anti) | as above | wrong, verified |
| INTERSECT / EXCEPT (distinct) | `_rewrite_setop_to_join` → semi / anti not-distinct join. Legs are **not** cast on this path | wrong, verified |
| INTERSECT ALL / EXCEPT ALL | `intersect_except_all_to_window_join` → join | wrong, verified (INTERSECT ALL) |
| GROUPJOIN (organic and outer) | `_wire_groupjoin`, `_compile_groupjoin_outer` | same skip; not run |
| ASOF `USING` keys | `_compile_asof_join` resolves the key indices and never calls `_join_key_coercions`, for **any** cross-type pair | read, not run |

### 3.2 Not affected

- GROUP BY, DISTINCT, COUNT(DISTINCT), window PARTITION BY, UNNEST DISTINCT: one
  input column, one type.
- Literal `IN (…)` lists, `=` filters, CROSS JOIN … WHERE: compare values, not ids.
  Verified correct.
- Runtime min/max bound and runtime key filter: refused for mixed physical types
  (`_runtime_bound_type_ok`). The ordinal spaces do differ (`ordinalize_uint64`
  biases by the sign bit; INT64's ordinal is the value), so that refusal is
  load-bearing. A fix must keep it.
- Recursive UNION's visited set: the anchor and body are one layout. Not checked
  for an anchor and body of different integer types.

### 3.3 Set operations: refused, not wrong

`_set_op_common_type` → `find_compatible_type` (`opteryx/types/logical_type.py:706`)
answers INT64 for UINT64 × signed (category INTEGER → canonical INT64). The UNION
legs are cast to INT64, and the checked cast fails at run time on any value ≥ 2⁶³.
So UNION, UNION ALL and GROUP BY / DISTINCT over them fail loud rather than alias.
The binary-operator lattice (`opteryx/types/type_unification.py:271, 311`) already
answers DECIMAL128(38, 0) for UINT64 × signed. The two disagree.

### 3.4 Found on the way, same family

1. **DECIMAL128 same-type keys collide (verified).** `hash_decimal128`
   (`draken/ops/hash.h:232`) seeds a value that does not fit int64 with
   `lo ^ (hi * C)`. For x in [2⁶³, 2⁶⁴), hi = 0, so the seed is lo: the seed of the
   int64 value x − 2⁶⁴. A parquet `decimal(38,0)` column {2⁶⁴−1, −1, 2⁶³, −2⁶³}
   with no NULLs gives `SELECT DISTINCT` 2 rows, `GROUP BY` 2 groups of 2, and
   `COUNT(DISTINCT)` 2. The answer is 4. Collisions are also built at will:
   x = 2⁶⁴ + (v ^ C) seeds to v. E39 §8.2 decided "a single DECIMAL128 or UUID key
   stays lossy for now". That ruling read "lossy" as chance collisions. This is a
   systematic, constructible one. The K128 component for DECIMAL128
   (`key_column`, `draken/morsels/cxx_morsel_ops.cpp:1929`) **is** exact: an int64
   value gives {hash, 0}, any wider value gives {lo, hi ^ sext} with a non-zero
   second word. The same data through a nullable path (K128) gives the right 5
   groups. A join on two explicitly cast `DECIMAL(38,0)` keys takes K64 and aliases
   too (verified). **This matters for option A:** a CAST to DECIMAL128 fixes nothing
   while a single DECIMAL128 key can be K64.
2. **ASOF MATCH_CONDITION, signed × unsigned of any width (verified).**
   `_asof_match_coercions` skips INTEGER×INTEGER as well, trusting `sort_num_key`
   to canonicalise. It does not: signed keys are `v ^ 2⁶³`, unsigned keys are raw
   (`native_sort.hpp`). `a.t INT64 {10,20,30} ASOF JOIN b.t UINT32 {5,15,25}
   MATCH_CONDITION(a.t >= b.t)` gives v = 3 for every row. The answer is 1, 2, 3.
   This is wrong for small values and every width, not only UINT64.
3. **ASOF `USING` keys are never coerced** (§3.1, read only). An INT × FLOAT USING
   key probably has the bug `cross_type_join_key_silent_wrong_answer` fixed for
   equi-joins.

### 3.5 Found while building (2026-12-18, NOT fixed, reported)

1. **`_non_null` and the UNION identity reuse (verified wrong).** A UNION's output keeps
   the left leg's identities. `_track_non_null` adds a scan's non-null column at the
   scan and the UnionNode branch only ever adds, so a non-null left leg keeps the union
   output "non-null" when the right leg has NULLs. `SELECT DISTINCT v FROM (non-null
   {5494274599518006474} UNION ALL {NULL})` returns 1 row (NULL merged with the
   sentinel; K64); GROUP BY gives one group of 2. Answer: 2.
2. **Band-join equality keys are never coerced (verified wrong).** `_compile_band_join`
   hashes `left_columns`/`right_columns` as they are: INT32 {1,2} × FLOAT64 {1.0,2.0}
   `ON a.k = b.k AND b.t BETWEEN a.t - 1 AND a.t + 1` returns 0 rows; answer 2. The
   ASOF ON-key fix here (`_asof_key_coercions`) is the shape it needs.

## 4. Options

### A. The planner casts UINT64 × signed pairs to DECIMAL(38,0), and DECIMAL128 keys are always K128

- `_join_key_coercions`: in the INTEGER×INTEGER branch, when exactly one side is
  UINT64 and the other signed, set the target to `DECIMAL(38, 0)`, the target
  `type_unification` already uses for the pair. Both sides are cast through the
  existing `_coerce_join_keys` machinery. Every other integer pair keeps the skip.
- `_key_id_wide`: any key set with a DECIMAL128 column is K128. This also fixes
  §3.4.1, and it is required. Without it, A produces exactly the values that
  collide.
- The runtime bound and key filter stay off. The key is a synthetic CAST column,
  already refused.

Exactness: the K128 DECIMAL128 component is injective (§3.4.1), and the single-key
fold is a bijection of it.

Cost: Python planning only. Per row on both sides: a 16 B cast column, plus a K128
id instead of K64. E39 §10.2 puts a nullable single key's K128 id at 1.30–1.38
ns/row, against 0.24 for K64. Both costs land only on UINT64 × signed joins and on
DECIMAL128 keys. No ClickBench column is UINT64 (`a1_narrow_unsigned_int_scan_admission`).

### A′. As A, without the cast column: sign-aware pair width (folds into E39 §10)

The compiler marks the pair "UINT64 × signed, width 16". Native code builds the
exact K128 component straight from the 8 B values: signed v → {hash(v), 0}; UINT64
v → v < 2⁶³ ? {hash(v), 0} : {v, ~0}. That is the DECIMAL128 component of the same
value, with no 16 B column. Under E39 §10 it is the packed id with the pair widened
to int128 in the pack load. It replaces §8.12(a)'s "UINT64 × signed: not packed"
with "packs at 16 B, sign- or zero-extended to 128 bits".

Cost: native code in `key_column` / the §10 pack loop, plus a per-pair spec on the
join ref. That is the plumbing §8.12(a) already needs. It saves A's cast column.

### B. Separate the domains inside the hash

Impossible in 64 bits (§1). The two ways out are a wider id (that is A / A′) or:

- **B1. A "never matches" mask.** A UINT64 value ≥ 2⁶³ can equal no signed value.
  Once those rows are excluded, the remaining UINT64 values are < 2⁶³ and alias
  nothing (negative INT64 seeds have the top bit set). So K64 stays exact if those
  rows are marked unmatchable on the unsigned side. Cost: one compare per row, and
  K64 stays. But NULL handling cannot carry the mask. NOT IN must not treat them as
  NULL (a NULL empties the result), and INTERSECT / EXCEPT's not-distinct joins
  match NULL to NULL. So every join mode (inner, outer, semi, anti, null-aware anti,
  not-distinct, GROUPJOIN, ASOF) needs a new "present but unmatched" row class in
  `native_join2.hpp`. That is the most native surface of any option, for a rare
  type pair.
- **B2. Plan-time proof from statistics.** When manifest or parquet statistics
  prove max(UINT64 key) < 2⁶³, today's K64 path is exact and needs no change. This
  is an optimisation over A, not a fix: without statistics, A applies. It is a
  plan-time specialisation, not a run-time fallback, but it adds an eligibility
  gate that must be provably safe. Not recommended unless a real workload shows
  up.

### C. Refuse UINT64 × signed keys at plan time

`_join_key_coercions` raises `UnsupportedSyntaxError` naming both columns and
telling the user to CAST. Smallest change, and honest. But the CAST a user would
write, `DECIMAL(38,0)` on both sides, is itself wrong today (§3.4.1). So C needs
the DECIMAL128 → K128 half of A anyway, or users have no correct spelling. It also
breaks queries over UINT64 data whose values happen to be < 2⁶³, which are correct
today.

### Comparison

| | exact | planner | native | per-row cost on affected joins |
|---|---|---|---|---|
| A | yes | small | none | 16 B cast both sides + K128 |
| A′ | yes | pair spec | `key_column` / §10 pack | K128 only |
| B1 | yes | small | new row class in every join mode | 1 compare, K64 |
| B2 | only with statistics | gate | none | none |
| C | n/a (refuses) | small | none | none |

## 5. Recommendation

**A now; A′ arrives with E39 §10 and replaces A's cast.**

- A is the existing coercion pattern the architect ratified on 2026-08-03
  (`cross_type_join_key_silent_wrong_answer`: "coercion over a guard"). It is
  Python planning only. The extra half (DECIMAL128 → K128) fixes a confirmed
  same-type wrong answer as well.
- The cost lands on a rare pair and on DECIMAL128 keys only. Default: take it.
  **Measurement to confirm:** a 10 M-row probe × 1 M-row build UINT64 × INT64
  inner join, and a 10 M-row `GROUP BY` on a non-null DECIMAL(38,0) column. Compare
  A against today's K64 path (wrong, but the speed floor), interleaved A/B. If A's
  cast is a material share of the join, build A′ before §10, not after.
- When §10 lands, §8.12(a)'s table row "UINT64 × signed: not packed" becomes
  "pair width 16 B, int128-extended". The CAST column goes away and the key set is
  still exact.

Set operations (§3.3): give `_set_op_common_type` its own rule, UINT64 × signed →
DECIMAL(38, 0), and leave `find_compatible_type` alone. Changing it globally would
also change COALESCE and CASE, whose blend kernel (`nc_promote_fixed`) refuses the
pair. UNION then returns the right rows instead of an error, and GROUP BY / DISTINCT
over it are exact by A's DECIMAL128 → K128 rule. INTERSECT / EXCEPT need nothing
extra: they become joins and A covers them.

The `hash_uint64` / E33 comments in `hash.h` and `fixed_int_ops.h` state the false
invariant and get corrected in the same change. The `_key_id_wide` / E39 §1.3 text
("a bijection of the value, so exact") is false for DECIMAL128 and gets corrected
too.

## 6. Decisions for the architect (DECIDED, architect, 2026-12-18)

The architect said "do the fix": A with the entry criterion UINT64 × any signed
integer or DECIMAL, one rule wherever a key common type is chosen, a provably safe
statistics gate (no statistics means cast), and B.

1. **DECIDED: A (cast to DECIMAL(38,0) + K128), with the §4 B2 statistics gate.** Was:
   **how UINT64 × signed join keys are made exact.** A (cast to DECIMAL(38,0)
   + K128), A′ (no-copy pair width, native), B1 (unmatched-row class, K64), or C
   (refuse). **Recommended: A now, A′ with E39 §10.**
2. **DECIDED: (a), DECIMAL128 keys always K128.** Was: **reopen E39 §8.2 for DECIMAL128.** A single DECIMAL128 key was left
   "lossy K64". It collides systematically and constructibly (§3.4.1, verified).
   Options: (a) DECIMAL128 keys always K128; (b) keep K64 and accept it.
   **Recommended: (a).** A depends on it. UUID is not covered by this finding:
   `uuid_hash` was not examined for a constructible collision.
3. **DECIDED: (a), `_set_op_common_type` only.** Was: **set-operation common type for UINT64 × signed.** (a) DECIMAL(38,0) in
   `_set_op_common_type` only; (b) DECIMAL(38,0) in `find_compatible_type` for every
   caller; (c) keep INT64 and the run-time cast error. **Recommended: (a).**
4. **DECIDED: (a), reproduced and fixed by the same cast** (INT64 target below UINT64). Was: **ASOF MATCH_CONDITION signed × unsigned (§3.4.2, verified wrong at every
   width).** (a) drop the INTEGER×INTEGER skip in `_asof_match_coercions` for
   signed × unsigned pairs and cast to the type_unification target (next-wider
   signed type; DECIMAL(38,0) for UINT64); (b) refuse. **Recommended: (a).** It is
   the same coercion. Separate change, same root cause.
5. **DECIDED: repro first, fix if it fails. It failed (ASOF equality keys are written in `ON`; `USING` is refused) and they now take `_key_pair_target`.** Was: **ASOF `USING` keys get no coercion at all (§3.4.3, read, not run).**
   Route them through `_join_key_coercions` like every other join. Needs a repro
   first.

## 7. Acceptance tests

Fixtures are parquet written with pyarrow in the test (no numpy). Every query runs
in two forms. Plain scans, so CorrelatedFilters runs. And with each leg as
`(SELECT k FROM … GROUP BY k)`, so statistics don't flow and INNER JOIN can't hide
the bug (§2.1).

- `U` UINT64: {0, 5, 2⁶³−1, 2⁶³, 2⁶⁴−1, NULL}
- `I` INT64: {−2⁶³, −1, 0, 5, 2⁶³−1, NULL}
- `U'`, `I'`: the same without NULL (for NOT IN)
- matches: M = {0, 5, 2⁶³−1}

| # | query | expected |
|---|---|---|
| 1 | `I.k IN (SELECT k FROM U)` | M |
| 2 | `U.k IN (SELECT k FROM I)` | M |
| 3 | `I.k NOT IN (SELECT k FROM U')` | {−2⁶³, −1} |
| 4 | `U.k NOT IN (SELECT k FROM I')` | {2⁶³, 2⁶⁴−1} |
| 5 | `EXISTS (SELECT 1 FROM U WHERE U.k = I.k)` over I | M |
| 6 | `NOT EXISTS (…)` over I | {−2⁶³, −1, NULL} |
| 7 | `U INNER JOIN I ON U.k = I.k`, both build sides | 3 pairs (m, m), m ∈ M |
| 8 | `U LEFT JOIN I` | 3 pairs + (2⁶³, NULL), (2⁶⁴−1, NULL), (NULL, NULL) |
| 9 | `U RIGHT JOIN I` | 3 pairs + (NULL, −2⁶³), (NULL, −1), (NULL, NULL) |
| 10 | `U FULL JOIN I` | 3 pairs + the 3 + 3 unmatched rows above: 9 rows |
| 11 | `SELECT k FROM I INTERSECT SELECT k FROM U` | M ∪ {NULL} |
| 12 | `SELECT k FROM I EXCEPT SELECT k FROM U` | {−2⁶³, −1} |
| 13 | `SELECT k FROM U EXCEPT SELECT k FROM I` | {2⁶³, 2⁶⁴−1} |
| 14 | INTERSECT ALL / EXCEPT ALL, with every row of I and U doubled | 11–13 with each row twice |
| 15 | GROUPJOIN: `SELECT U.k, COUNT(*) FROM U JOIN I ON U.k = I.k GROUP BY U.k` (organic) and with I's payload aggregated (outer) | 3 groups, count 1 |
| 16 | ASOF `USING (k)` U × I with a common MATCH_CONDITION column | matches only on M |
| 17 | `SELECT k FROM U UNION SELECT k FROM I` | 7 values + NULL, typed DECIMAL(38,0) (per §6.3) |
| 18 | `SELECT k, COUNT(*) FROM (U UNION ALL I) GROUP BY k` | M and NULL count 2, the other 4 count 1 |
| 19 | `COUNT(DISTINCT k)` over `U UNION ALL I` | 7 |
| 20 | narrow signed: INT8 {−1, 5}, INT16 {−1, 5}, INT32 {−1, 5} × UINT64 {2⁶⁴−1, 5}, via IN, LEFT JOIN and INTERSECT | only 5 |
| 21 | DECIMAL(38,0) parquet, no NULL: {2⁶⁴−1, −1, 2⁶³, −2⁶³, 5, 2⁶⁴ + (5 ^ 0x9E3779B97F4A7C15)}: DISTINCT, GROUP BY, COUNT(DISTINCT), self-join | 6 distinct values; self-join 6 pairs |
| 22 | ASOF `a.t` INT64 {10,20,30} × `b.t` UINT32 {5,15,25}, `MATCH_CONDITION(a.t >= b.t)`; repeat INT32 × UINT8 and INT64 × UINT64 with values ≥ 2⁶³ on b | v = 1, 2, 3 (per §6.4) |
| 23 | regression: every non-UINT64 × signed width pair stays uncast (no CAST column in the plan) and correct at its own boundary values (−1, the type's max, 0) | unchanged |
| 24 | the runtime bound and key filter are not wired for a UINT64 × signed key (`runtime_bounds_wired == 0`) | 0 |

`test_join_key_integer_widths_interoperate` grows the boundary values. For the 4
UINT64 × signed pairs (both directions: 8 parametrisations) it expects the
coercion and asserts the plan has the CAST. For the other 56 it keeps the skip and
asserts no CAST.
