# E39 — 128-bit key identity

The AES string hash it uses is named **Gryponyx** (architect, 2026-12-17); its functions in `draken/ops/key_id128.h` are `gryp4` (≤12 B), `grypM` (13–16 B), `grypS` (17–63 B), `grypL` (≥64 B), `grypMix` and `grypFin` (were P4, gxM, gxS4, gxB, combine4 and finish; renamed 2026-12-18). Standalone: mabel-dev/gryponyx.

Status: **PROPOSED**, not implemented and not measured. 2026-12-16: the architect
chose 128-bit identity as the leading solution for the §1.1 bug (§8.1); the other
§8 decisions are open. It depends on E38 (the AES
string seed) and reopens the 2026-10-11 ruling that accepted 64-bit hash identity
"at the moment". Decisions for the architect are in §8.

## 1. Why

Every keyed operator decides equality from a 64-bit hash and never compares key
bytes (`src/cpp/engine/native_key_hash.hpp`: "Equality is 64-bit hash identity,
so no key bytes are stored or compared"). Two different keys with the same hash
are one key: one group, one DISTINCT row, a join match, an IN hit.

### 1.1 Constructible collisions, today

The inline seed for strings of 12 bytes or fewer is `raw.lo + raw.hi * C`
(`draken/ops/string_hash.h:48`). `raw.lo` is the length and bytes 0–3, and
`raw.hi` is bytes 4–11. `C` is odd, so for any change to bytes 0–3 there is
exactly one change to bytes 8–11 that gives the same seed, with bytes 4–7
unchanged. A short random search finds lowercase pairs:

| a | b | seed |
|---|---|---|
| `nrttrpzcynnk` | `fhuarpzcajms` | equal |
| `olvrjeakbawg` | `wexqjeakzrhx` | equal |
| `gckftqemtwbp` | `xivutqemgbap` | equal |

Run through the engine on 2026-12-16 (main, `UNNEST` literals):

| query | result | correct |
|---|---|---|
| `SELECT DISTINCT x FROM UNNEST([a, b]) AS x` | 1 row | 2 rows |
| `SELECT x, COUNT(*) … GROUP BY x` | `(a, 2)` | `(a, 1), (b, 1)` |
| `SELECT COUNT(DISTINCT x) …` | 1 | 2 |
| `… (SELECT x FROM UNNEST([a])) l INNER JOIN (SELECT y FROM UNNEST([b])) r ON l.x = r.y` | 1 row | 0 rows |
| `… WHERE x IN (SELECT y FROM UNNEST([b]) AS y)` | 1 row | 0 rows |
| `… WHERE x IN ('b', 'zzzzzzzzzzzzz')` (literal list) | 0 rows | 0 rows |

These are not chance. Anyone can construct them, and they hold at any scale. No
64-bit seed can fix them: a 12-byte string plus its length is more than 64 bits.

### 1.2 Chance collisions at platform scale

For random collisions among N distinct keys, P(at least one) ≈ N² / 2⁶⁵:

| distinct keys in one operator | P(any 64-bit collision) | at 128 bits |
|---|---|---|
| 100M | ~0.03% | ~10⁻²³ |
| 1B | ~3% | ~10⁻²¹ |
| 5B | ~50% | ~4·10⁻²⁰ |

Platform datasets reach 14B rows. How many distinct keys real queries reach has
not been measured.

### 1.3 Which keys are exact today

- **Exact (cannot collide):** a single key of a fixed-width type of at most 8 bytes
  whose seed is the value. The final mix (`v·C + 1; v ^ v>>32`) is a bijection.
  This covers the integer, date, time, timestamp and DECIMAL(≤18) types. Phase 0
  confirms it type by type (§7). Exact within ONE type: across a join, UINT64 v ≥ 2⁶³
  and INT64 v − 2⁶⁴ share a seed, so that pair is cast to DECIMAL(38,0)
  (`UINT64_SIGNED_KEY_EQUALITY.md`, decided 2026-12-18).
- **Lossy:**
  - strings of every length (VARCHAR, NVARCHAR, VARBINARY, VARIANT);
  - DECIMAL128 and UUID ("wider values mix both 64-bit halves", `draken/ops/hash.h:231`);
  - every multi-column key (a 64-bit chain through `simd_mix_hash`);
  - COUNT(DISTINCT)'s `gb_mix2(group id, value hash)` pair;
  - UNION's whole-row hash.

## 2. Design

### 2.1 The identity

A key's identity is `KeyId128 { lo, hi }`, two u64 words. `lo` is the routing word.
Buckets take its low bits and GROUP BY partitions its top 6 bits, as today, so `lo`
must meet today's spread requirements. Equality compares both words.

### 2.2 Width per key set, chosen at plan time

The planner knows every key's type. A key set that is exact in 64 bits (§1.3) stays
`K64`, the current code and storage. Every other key set is `K128`. Operators are
templated on the width, and an operator instance picks one width when it is
built. There is no runtime dispatch inside loops (§2 of the contract).

### 2.3 Building a 128-bit identity

`P(x)` is a fixed 128-bit permutation built from AES rounds with constant keys,
for example `aesenc(aesenc(x ^ K0, K1), K2)`. Each AES round with a fixed key is a
bijection, so `P` is too: a value of 16 bytes or less, encoded uniquely, gets an
**exact** identity.

| key | identity | exact? |
|---|---|---|
| string ≤ 12 B | `P(slot)`; the 16-byte slot is the length plus 12 zero-padded bytes | yes |
| string 13–15 B | `P` of a second slot encoding: byte 0 = length (13–15), bytes 1–15 the string zero-padded. A ≤12 B slot has byte 0 ≤ 12 and bytes 1–3 zero, so the two encodings never meet | yes |
| string 16 B | `Q`, the 16 bytes through 4 rounds on a key schedule of its own. Exact among 16 B strings; 16 B strings alone fill all 2¹²⁸ ids, so no 128-bit id is exact over all strings ≤16 B | 2⁻¹²⁸ class vs shorter |
| string > 16 B | the full 128-bit state of grypS (17–63 B) or grypL (≥ 64 B), its four chains absorbed in sequence by `grypMix`, two rounds each; grypL gives each chain one more round before its tail, which overlaps the chain's previous block. E38 currently keeps only lane 0 | 2⁻¹²⁸ class |
| UUID, DECIMAL128 | `P(value)` | yes |
| fixed-width ≤ 8 B, as part of a multi-column key | the value zero-extended to 128 bits | yes, before combining |
| two fixed-width ≤ 8 B columns | `P(a ‖ b)`, packed | yes |
| any other multi-column key | `acc = P_k(acc ^ id_k)`, with a different whitening key per column position | 2⁻¹²⁸ class |
| COUNT(DISTINCT) pair | `(group id, value id)` stored as 4 + 16 bytes, or `P(gid ‖ id.lo) ^ id.hi`-style mix | to choose in phase 1 |

Position keys must differ, so that `(a, b)` and `(b, a)` differ. The symmetric
`gb_mix2` defect fixed on 2026-08-08 was exactly this.

The AES rounds are the same primitives as E38, so the platform mapping and the
RISC-V gap (E38 §9.1) are the same.

### 2.4 NULL

**NULL policy (architect, 2026-12-16; §8.10).** NULL has come up again and again
(the 64-bit `NULL_HASH`, the NULL ordinal that equalled INT64's minimum, §8.4).
One rule now covers every place a NULL is encoded:

1. **In a 128-bit key identity, NULL is one random identity per process.**
   `NULL_ID` is drawn once at process start from the OS random source and shared
   by every thread. It is the same for every key type and every K128 operator. It
   replaces the per-type sentinels: the string "impossible slot", the `{0, 1}`
   multi-column component, and a NULL flag for UUID and DECIMAL128.
   - A NULL collides with a given value only if that value's id equals `NULL_ID`:
     2⁻¹²⁸ per distinct value, about n · 2⁻¹²⁸ per query (≈ 4·10⁻²⁹ at 1.4·10¹⁰
     distinct keys). This is the same class E39 already accepts for two hashed
     values (§2.3). The architect accepted this chance.
   - Nobody can construct the colliding value. With a fixed public NULL id, a
     full-domain exact type (UUID, DECIMAL128) has exactly one value whose `P`
     equals it, and `P` inverts; that is the 5494274599518006474 bug at 128 bits.
     A random `NULL_ID` (with the §8.9 secret keys) leaves that value unknown.
   - Where an encoding had a spare value (short strings, ≤8 B components), the
     reserved sentinel gave exactly zero chance. Using one random id for all
     types trades that zero for 2⁻¹²⁸ in return for one mechanism.
2. **An identity never leaves the process that made it.** Spill, cross-worker merge
   and repartition within one process are fine. Anything persisted or exchanged
   between processes (catalog statistics, cached partial aggregates, partial
   results merged across workers) must carry values and validity, never ids: two
   processes have different `NULL_ID`s (and §8.9 keys), so their ids do not match.
   `OPTERYX_KEY_SEED` pins `NULL_ID` with the keys, for tests and debugging.
3. **Everywhere else, NULL lives in validity, never inside the value's range.**
   64-bit hashes, ordinals used for min/max pruning, sort keys, dictionary codes
   and runtime join filters have no spare encoding and no 128-bit id. A NULL there
   is carried by the validity bitmap (or an explicit flag); a code that means both
   a value and NULL is a bug. These sites are to be audited against this rule.
4. **K64 keys never see NULL.** A single fixed-width key stays K64 only when the
   plan proves it non-null (§8.4); otherwise it is K128 and rule 1 applies.

**The NULL-sentinel collision is folded into E39 (architect, 2026-12-16).** Today
`NULL_HASH` is also the hash of a real value, so a NULL key can merge with that
value. Two cases:
- **Multi-column keys: fixed outside E39.** `draken_fold_null_mask` (`draken/ops/hash.h`)
  mixes each row's null mask into the hash in `cxx_hash` and `Morsel.hash`. Rows
  with no NULL hash as before. The tests are in `tests/sql/test_null_key_sentinel_collisions.py`.
- **Single-column keys: E39 fixes these.** A single 64-bit key column has no spare
  hash value. The fix outside E39 would be a NULL group kept separately from the
  hash table in about 12 paths:
  - GROUP BY's six modes, its cross-worker merge, the COUNT(DISTINCT) repartition,
    and a NULL-flag column in the spill format;
  - DISTINCT, the recursive UNION visited set and UNNEST's DISTINCT;
  - INTERSECT and EXCEPT;
  - window top-K and `COUNT(DISTINCT *)`.

  That was not built. Under E39:
  - **K128 key sets:** the random per-process `NULL_ID` (rule 1 above) removes
    the constructible collision.
  - **Exact K64 key sets** (single integer-like keys): every 64-bit value is a
    real value, so a key that can be NULL moves to K128 (§8.4, decided). Where
    NULL keys meet each other (GROUP BY, DISTINCT, COUNT(DISTINCT *), window
    PARTITION BY, the set operations, not-distinct joins), a single fixed-width
    key stays K64 only when the plan proves it never NULL. Equi-joins and
    IN-subqueries stay K64: a NULL key never matches there.
  - **Acceptance:** the 10 single-key tests in `tests/sql/test_null_key_sentinel_collisions.py`
    join E39's acceptance tests (§7), with the outer-join test beside them.

## 3. Where it changes

| site | file | today | at K128 |
|---|---|---|---|
| key hash | `draken/morsels/cxx_morsel_ops.cpp` (`cxx_hash_c`), `cxx_hash.h` | one `DRAKEN_INT64` hash vector, shape-preserving for a single key | 128-bit ids, shape-preserving; representation in §8.3 |
| row hashes | `src/cpp/engine/native_key_hash.hpp` (`compute_row_hashes`, `_shaped`) | `uint64_t` per row or per distinct value | `KeyId128` |
| join tables | `native_join2.hpp` (`JoinCsr`, `RadixJoinTable`) | entry = 8 B hash + 4 B row | 16 + 4 B (+67%); probe compares 2 words |
| group-join | `native_groupjoin.hpp` | 64-bit identity | 128 |
| GROUP BY | `native_group_sinks.hpp`: group tables, radix scatter (hash + ref), merge, hash-only keys | 64-bit identity | 128 |
| COUNT(DISTINCT) | `native_group_sinks.hpp` (`GBDedup`, `gb_mix2`) | `[gid ‖ value hash]` | §2.3 |
| DISTINCT, UNNEST distinct | `CarcharSet` (`third_party/mabel/carchar`, Mabel-owned) | `uint64_t` keys, `kNoHash = 0` | a 128-bit key variant |
| hash index, join index | `carchar_index.hpp`, `carchar_join_index.hpp` | `uint64_t` | 128 |
| UNION visited set | `src/cpp/engine/engine.hpp:272` | one 64-bit row hash | 128 |
| string IN (hash set) | `draken/ops/string_predicates.h` | 64-bit hash-only membership | deleted 2026-12-27 (no production caller) |
| E37 carried seed | `VectorOwner::keyhash_buf`, `rugo/src/parquet/io_pipeline.hpp` | `uint64_t` seed per value | deleted 2026-12-17 (§9.D) |
| spill | `spill_store.hpp`, wherever hashes are spilled | 8 B | 16 B (phase 0 confirms which paths spill hashes) |

**Unchanged:**
- KMV sketch family 2 keeps its 64-bit `Vector.hash()` (XXH3 for strings over 12 B). It is
  stored and merged across files, so it can never use Gryponyx, whose keys are random per process.
- Approximate filters stay 64-bit, because a false positive only costs work: the
  runtime key filter (`runtime_key_filter.hpp`, to be confirmed in phase 0) and
  the parquet bloom probe.
- The planner's MCV lookups and the SQL hash functions stay as they are.

## 4. Costs and risks

- **Memory and bandwidth.** Each stored identity doubles from 8 to 16 bytes. The
  join build is the most sensitive, because it is bandwidth-bound. The GROUP BY
  review (2026-10-12) found storage and copying, not hashing, are the measured
  cost, and this adds to them.
- **Hashing.**
  - Strings over 12 B: free, because the 128-bit state already exists.
  - Strings of 12 B or less: `P` adds two AES rounds per distinct value.
  - Multi-column keys: one AES round per column per row replaces one 64-bit multiply.
- **Two code paths per operator.** `K64` and `K128` must give the same answers.
  Tests run both widths, forced, on the same inputs.
- **CarcharSet lives in `third_party/mabel`.** We own it, but it ships separately,
  so a 128-bit variant is a change there.

## 5. Alternatives considered

1. **Compare the keys after a hash match** (what most engines do). This is exact
   for every type at any width. But hash-only GROUP BY keys and CarcharSet store
   no key bytes, and joins store only build row ids, so this means keeping key
   columns alive and gathering them at random on every match.
2. **Fix the inline seed within 64 bits.** Impossible for 5–12 B strings, which
   carry more than 64 bits. A better 64-bit mix makes the §1.1 pairs hard to find
   but not impossible, and leaves §1.2 untouched.
3. **96 bits.** With 16-byte alignment it saves nothing.
4. **The status quo.** Wrong answers that anyone can construct (§1.1), plus
   chance collisions that grow with N².

## 6. Phases

0. **Measure first.**
   - Microbenchmarks of the `RadixJoinTable` build and probe and the GROUP BY
     table with 8-byte vs 16-byte identities, at 1M–1B keys.
   - The A/B on TPC-H SF10 and ClickBench, on ARM and x86.
   - The `scratch/hashbench` collision battery extended to `P`, the 128-bit grypS
     and grypL outputs, and the multi-column combine, checking spread on `lo`.
   - Confirm the exact type list (§1.3), the spill and runtime-filter paths, and NULL (§2.4).
1. **Build it.** `KeyId128`; the width chosen at plan time; every site in §3.
2. **Sign-off.**
   - The §1.1 queries return the correct results in the engine's own tests.
   - Property tests (no pinned values): `(a, b)` ≠ `(b, a)`; exact types never
     merge; `K64` and `K128` agree wherever `K64` is exact.
   - `make q`, `slt`, `ci`, `dt`, `st`, `rt`.

## 7. Acceptance criteria

1. The 10 single-key NULL tests in `tests/sql/test_null_key_sentinel_collisions.py` pass.
2. The §1.1 queries return the correct results (2 rows, `(a,1),(b,1)`, 2, 0 rows,
   0 rows) under the new identity.
3. `scratch/hashbench ./bench resist` shows 0 failing rows for every identity
   construction in §2.3, measured on `lo` (routing) and on the full 128 bits
   (collisions).
4. The slowdown on TPC-H SF10 and ClickBench, ARM and x86, stays within the budget
   set in §8.5. Key sets that stay `K64` show no change.
5. Every test suite listed in phase 2 passes.

## 8. Decisions for the architect

1. **DECIDED 2026-12-16: 128-bit identity is the leading solution.** Phase 0
   (§6) measures it before phase 1 is built. Was: **reopen the hash-identity ruling?** Choose 128-bit identity (this spec), key
   verification (§5.1), or the status quo. §1.1 shows the status quo gives wrong
   answers today, at any scale.
2. **DECIDED 2026-12-16: per key set, and phase 1 covers strings and multi-column
   keys.** A single string key and every multi-column key set are K128; every
   other single key stays K64 (a single DECIMAL128 or UUID key stays lossy for now).
   **Reopened for DECIMAL128 (architect, 2026-12-18):** its 64-bit hash is not
   one-to-one (2⁶⁴−1 and −1 collide, constructibly), so a single DECIMAL128 key is
   K128 (`UINT64_SIGNED_KEY_EQUALITY.md` §6.2). UUID unchanged.
   Was: **width per key set or always 128?** Per key set keeps integer keys as they
   are, at the cost of two code paths per operator.
3. **DECIDED 2026-12-16: an engine-only 16-byte buffer.** `cxx_hash_c` and
   `Morsel.hash` keep returning 64 bits; a separate native 128-bit hash fills an
   interleaved `{lo, hi}` array (the layout phase 0 measured faster). No
   `DrakenVector` or Python API change. Was: **how a 128-bit hash vector is represented.** Two options:
   - (a) two `DRAKEN_INT64` vectors (`lo`, `hi`) sharing one selection, which
     needs no ABI change;
   - (b) a 16-byte typed vector. Reusing the UUID or DECIMAL128 physical layout
     still changes what `cxx_hash_c` returns.
   Either way, the `DrakenVector` layout itself is untouched.
4. **DECIDED 2026-12-16: nullable single-column K64 keys use 128-bit ids**
   (architect: "Use 128-bit ids"), with no separate NULL group and no null flag. A key is
   non-null, and stays K64, when its scan column is declared non-null or its recorded
   NULL count is 0 (the manifest: parquet footer statistics, or ANALYZE), and no
   operator between the scan and the key can add a NULL (architect: "Use NULL
   counts"). The compiler tracks this (`_Compiler._non_null`): an outer, asof or band
   join drops its padded legs' columns, a scalar guard drops its row, ROLLUP drops
   its keys, a UNION keeps a column only when every leg's is non-null, and computed
   columns start nullable. A file with no NULL count for the column leaves it
   nullable. The binder now marks the padded side of an outer join nullable, and a
   typed NULL literal nullable. Equi-joins and IN-subqueries stay K64. Was: **NULL
   where there is no spare encoding** (UUID and DECIMAL128 keys, and nullable
   single-column K64 keys): a null flag, a NULL group, or promotion to K128.
5. **Performance budget.** What slowdown is acceptable in exchange for exact
   answers? This is the gate for phase 1.
6. **DECIDED 2026-12-16: E38 lands with E39**, as phase 0's 128-bit string set
   (P4 ≤12 B, grypM 13–16 B, grypS 17–63 B, grypL ≥64 B). grypM as first proposed (one block XOR `K3 + len`, one permutation for all four lengths) gave every 13–15 B string a 16 B string with the same 128 bits (SMHasher TwoBytes, 2026-12-16); it is now P4 on a second slot encoding for 13–15 B and its own permutation `Q` for 16 B (§2.3). The long tiers first combined the chains as `R(R(c0, c1), R(c2, c3))`: two chains whose last blocks had one round each met after one S-box layer, and two-byte differences in one column cancelled at 2⁻³², so SMHasher3 TwoBytes merged 48 B keys and a 135M-row table of 128 B strings with two one-letter fields merged 12 pairs (2026-12-17); grypL's tail, one round after the overlapping block before it, cancelled at about 2⁻⁴² (74–79 B). Now `grypMix` and the tail round (§2.3): SMHasher3 `--extra` 252/252 at 128 and 64 bits, about 10% on strings over 16 B, still faster than XXH3-128 at every length (2026-12-18). Was: **ordering with E38.** Landing them together means one seed rewrite and one
   sketch drift. E38 alone (64-bit, lane 0) still leaves §1.1 broken.
7. **The §1.1 bug before E39.** Should it be fixed on its own first, for example by
   routing strings of 5–12 B through `P` and storing 128 bits only for strings,
   or wait for E39?

9. **DECIDED 2026-12-16: the AES keys are secret, drawn at random once per
   process.** With fixed public keys the rounds invert, so anyone can solve for a
   collision on a string of 16 B or more or a multi-column key (for example grypS's
   `grypMix`, `R(R(R(R(c0)) ^ c1) ...)`: any `c0'` with `c1' = c1 ^ RR(c0) ^ RR(c0')`). With secret keys,
   building a collision needs keys that never leave the process. The ids are
   engine-only, so nothing needs them stable across runs; `OPTERYX_KEY_SEED` pins
   the keys for tests and debugging. Strings of 15 B or less, and fixed 16 B values (UUID, DECIMAL128), stay exact either way.

10. **DECIDED 2026-12-16: the NULL policy (§2.4).** In a 128-bit identity NULL is
   one random `NULL_ID` per process, for every type, with the 2⁻¹²⁸ chance of
   matching a value accepted (architect: "accept the 1 in 2^128 chance of
   collision", "randomly select the null identity per engine instance"). Ids never
   leave the process. Everywhere else NULL lives in validity, never inside a
   value's range. Was: NULL recorded in a second structure, or given an identity.

11. **DECIDED (2026-12-18): (a), packed ids for fixed-width key sets of 16 B or less (§10).**
   First cut: the single-input operators (GROUP BY, DISTINCT, COUNT(DISTINCT *) through
   the DISTINCT sink, window PARTITION BY). Joins keep the fold until they are packed.
   A fixed-width key set whose packed width fits in 16 B gets `P4(pack(key))`: the
   column values packed exactly into one block, then gryp4's 4 rounds. This replaces
   a `draken_hash` pass and a 4-round combine per column. Key sets over 16 B, and
   any key set with a string, keep today's path (§8.15). Options:
   - (a) adopt §10;
   - (b) keep today's fold for every K128 key set.

   **Recommended: (a).** It changes no answer (§10.4), and it costs 0.25–0.37× today's
   ids (§10.5). A non-null single INT64 stays K64 either way: 0.24 ns/row, against
   0.47 packed.
12. **DECIDED (2026-12-18): (a), pair widths at plan time** (for joins, when they pack).
   **Integer widths in a packed key.** `draken_hash` sign-extends signed and
   zero-extends unsigned integers to 64 bits, so INT32 7 and INT64 7 have one id.
   `_join_key_coercions` (compiler) relies on this: it skips every INTEGER×INTEGER
   pair, pinned by `test_join_key_integer_widths_interoperate`. Packed at their own
   widths, the two would differ. Only joins meet two key types:
   - GROUP BY, DISTINCT, window PARTITION BY and COUNT(DISTINCT *) see one input;
   - set operations have their legs cast to one type by the binder (`set_ops.py`,
     `_coerce_branch_to`);
   - an IN-subquery is decorrelated to a semi join, so it is a join here.

   Options:
   - (a) **Pair width at plan time.** The compiler picks each join key pair's width
     from both sides' types:
     - signed × signed: the wider, sign-extended;
     - unsigned × unsigned: the wider, zero-extended;
     - signed × unsigned: the narrowest signed width that holds both
       (UINT32 × INT32 packs at 8 B);
     - UINT64 × signed: no exact 8 B form, so the key set is not packed.

     Both sides widen in the pack load, with no CAST column. Cost: plan-time code
     only. The join call sites must pass both key lists, not just the build's.
   - (b) **Every integer at 8 B**, as `draken_hash` does. No pair logic. Cost: at most
     two integers pack. 3×INT32 (24 B) no longer fits, and neither does INT64 + INT32
     + INT16.
   - (c) **CAST the narrow side**, as FLOAT pairs are cast today, dropping the
     INTEGER×INTEGER exception. Cost: a copied column on that side, per row: the copy
     the exception exists to avoid.
   - (d) **Pack only pairs of one type.** A join with any mixed-width pair keeps
     today's fold. Least code, but mixed-width joins gain nothing.

   **Recommended: (a).** GROUP BY and DISTINCT keep their own widths, so 3×INT32
   packs, and joins stay exact across widths without a copy. Found while checking,
   and not verified: UINT64 2⁶⁴−1 and INT64 −1 have the same `draken_hash` seed, so a
   UINT64 × INT64 join may match them today. That is a separate issue.
13. **DECIDED (2026-12-18): (a), rows with a NULL component take the fold.**
   **NULL in a packed key.** (NULL, 1) and (NULL, 2) are two groups; two
   (NULL, 1) rows are one. Options:
   - (a) **Rows with a NULL component take today's fold** (NULL_ID components, §2.4
     rule 1). Rows with none take the packed id.
     - Equal keys have the same NULL pattern, so they always take the same path.
     - A packed id and a fold id are equal only by chance: the 2⁻¹²⁸ class,
       with secret keys, that rule 1 already accepts.
     - It runs as a second, sparse pass over rows whose validity word has a zero
       bit. When no component has a validity bitmap there is no second pass.
     - A single nullable key is NULL_ID when NULL, as today.
   - (b) **A null mask in the block.** One byte, a bit per nullable component, if it
     fits; a NULL component's bytes are zero. Exact, with zero chance. Cost: a byte of
     the 16. WatchID + ClientIP (13 B) still fits, but a nullable 2×INT64 does not.
     It is also a per-key NULL encoding, which rule 1 replaced with one mechanism, so
     it needs a ruling against §2.4.
   - (c) **NULL_ID for the whole key when any component is NULL.** Wrong: it merges
     (NULL, 1) and (NULL, 2) in GROUP BY, DISTINCT, set operations and not-distinct
     joins. Rejected. (Equi-joins never make an id for a NULL key; NULL build rows
     are staged apart.)
   - (d) **Don't pack a key set with any component outside `_non_null`.** Simplest.
     Packing does nothing where the manifest has no NULL count (§8.4), which may
     include ClickBench rugo (not checked).

   **Recommended: (a).** It keeps §2.4 as written, and every eligible key set packs.
14. **OPEN: which fixed-width types pack, and at what width** (table in §10.2).
   Within one operator a column has one type, so equal values pack equally.
   Normalisation matters only where two types meet, at a join. Options:
   - (a) Pack a join pair only when both sides' whole `ColumnType` match (physical,
     and logical: DECIMAL scale, TIMESTAMP and TIME unit and offset) after today's
     coercions, with integers per §8.12. Any other pair keeps today's path.
   - (b) The planner first casts mismatched pairs to one scale or unit, as the binder
     does for set-operation legs, then packs.

   **Recommended: (a)** for packing. (b) is a correctness question for today's path
   too, and is separate from packing. `_join_key_coercions` skips pairs of one
   physical type, so DECIMAL(10,2) × DECIMAL(10,4) and TIMESTAMP[ms] ×
   TIMESTAMP[us] join keys seem to hash their raw payloads today. The binder hit the
   same class for set operations (SUM 100× wrong, mismatched unit). Not verified.
   Floats pack their stored bits, the same bits `draken_hash` seeds today, so 0.0
   and −0.0 stay apart as they do now; whether to canonicalise them is not a
   packing question. Strings, and every type outside `_KEY_COLUMN_TYPES`, stay out.
15. **DECIDED (2026-12-18): (a), keep today's fold.** **Key sets over 16 B.** Options:
   - (a) **Keep today's fold:** a `draken_hash` per column, then `acc = P_k(acc ^ c_k)`,
     4 rounds per column.
   - (b) **Pack, then fold the blocks:** the fixed-width columns are packed into
     16 B blocks, then the blocks (and each string's id) are folded with today's
     combine. That is 4 rounds per block instead of per column, and no `draken_hash`
     pass. 3×INT64 is 2 blocks (8 rounds) instead of 12 rounds and 3 hash passes.
     Q18's key (UserID, minute, SearchPhrase) would be one block plus one string id.

   The combine has never been through a spread battery: phase 0 listed it (§6), but
   `packmix` tested only ≤16 B. §10.4 item 7 proposes that test. **Recommended: (a)
   now, (b) after** the battery passes and a leave-one-out shows (b) is faster. Both
   use the same combine, so the battery gates both.

## 9. Phase 1 build plan (2026-12-16)

Each stage leaves the engine correct and green: an operator switched to K128
gives right answers on its own.

- **A. Draken.** `draken/simd/aes128.h`: one AES round, x86 `aesenc` semantics,
  on NEON+AES, AES-NI and portable scalar (byte-identical). `draken/ops/key_id128.h`:
  `KeyId128 {lo, hi}`; the string id (P4 ≤12 B on the slot, grypM 13–16 B (P4 on the 13–15 B slot, `Q` for 16 B), grypS
  17–63 B, grypL ≥64 B); `NULL_ID`, drawn at random once per process (§2.4 rule 1),
  for a NULL single key and a NULL multi-column component alike; per-column
  components for a multi-column key (a ≤8 B value is today's 64-bit seed
  zero-extended; a 16 B value is its two words); the combine `acc = P_k(acc ^ c_k)` with a key per
  column position. A native entry fills an engine-owned interleaved `{lo, hi}`
  array, with a shaped variant (one id per distinct value plus codes) for a single
  string key. The 64-bit `cxx_hash_c`, `Morsel.hash` and the sketches do not change.
- **B. Width at plan time.** The compiler passes K64/K128 per keyed operator from
  the key types; operators are templated on the key type.
- **C. Operators, one at a time:** DISTINCT; GROUP BY (tables, the six modes,
  merge, COUNT(DISTINCT) pairs, spill: 16 B hash); joins (CSR, radix, semi/anti,
  GROUPJOIN, set operations); window top-K, `COUNT(DISTINCT *)`, UNNEST distinct,
  the recursive UNION, string IN (subquery). CarcharSet/CarcharIndex get a 128-bit
  variant in `third_party/mabel`.
- **D. Clean-up.** There is no single-key NULL group: K128 keys use `NULL_ID`, and
  a K64 key is proven non-null (§2.4 rule 4). Audit the other NULL encodings
  (64-bit hashes, pruning ordinals, sort keys, dictionary codes, runtime join
  filters) against §2.4 rule 3. E37's carried 64-bit seed no
  longer fed a keyed operator once strings were K128: **deleted 2026-12-17**
  (architect), the scan builds no seed and the plumbing is gone.
- **E. Sign-off.** §6 phase 2 and §7.

## 10. Packed ids for fixed-width key sets of 16 B or less (PROPOSED 2026-12-18)

Status: **BUILT for the single-input operators (2026-12-18)**: `draken_key_pack_layout` and
`draken_key_id128_rows_packed` (`draken/morsels/cxx_morsel_ops.cpp`), the sinks' `key_pack`,
the compiler's `_key_pack_types`; tests `tests/sql/test_packed_key_ids.py`. Joins are not
packed yet. §8.14 is still open; the first cut packs the §10.2 table as written. The decisions are §8.11–8.15. The architect's
direction (2026-12-18): the id must be spread, not merely unique, so "pack exactly,
then one mix". The `packmix` microbenchmark (§10.5) found 4 rounds to be the
minimum mix.

### 10.1 The id

- **Block.** The key's columns are written into one 16-byte block: sorted by packed
  width, widest first, ties in key position order, laid end to end from byte 0, with
  the rest zero. The layout depends only on the key's types. So every column is
  naturally aligned, the packed width is the sum of the column widths, and two sides
  with the same types (after §8.12) build the same layout. With equal types, (a, b)
  and (b, a) put different bytes at each offset, so they differ.
- **Mix.** `id = P4(block)`: XOR K0, then the 4 rounds of gryp4 (K1 K2 K0 K1), the
  same rounds and the same secret per-process keys as `string_id`
  (`draken/ops/key_id128.h`). P4 is a bijection, so packing exactly gives an exact
  id. One operator has one layout, so a packed block never meets a string slot or
  another layout.
- **NULL.** Per §8.13.
- **Replaces:** for these key sets, `draken_key_id128_rows`' fold (a `draken_hash`
  per column, then `combine_v`, 4 rounds per column). Strings, and key sets over
  16 B, are unchanged (§8.15).

### 10.2 Eligibility, decided at plan time

A K128 key set packs when every component has a packed width below and the widths
sum to 16 B or less. Per §2.2:
- a non-null single fixed-width key stays **K64** (0.24 ns/row, against 0.47
  packed);
- a nullable single fixed-width key, K128 today only because of NULL (§8.4), packs
  as `(v, 0)`: 1.30–1.38 ns/row today, 0.47 packed.

| type | packed width | what is packed |
|---|---|---|
| BOOL | 1 B | 0 or 1 |
| INT8 / 16 / 32 / 64 | 1 / 2 / 4 / 8 B | the value; at a join, the pair width (§8.12) |
| UINT8 / 16 / 32 / 64 | 1 / 2 / 4 / 8 B | as above |
| FLOAT32 / 64 | 4 / 8 B | the stored bits, as `draken_hash` seeds them (§8.14) |
| DATE32 | 4 B | days |
| TIME32 / TIME64 | 4 / 8 B | the stored value; the unit comes from the type |
| TIMESTAMP64 | 8 B | the stored value; unit and offset come from the type |
| DECIMAL (p ≤ 18) | 8 B | the unscaled int64; the scale comes from the type |
| DECIMAL128, UUID | 16 B | the value; it fills the block, so it packs only alone |
| strings, and anything outside `_KEY_COLUMN_TYPES` | — | not packed |

Fits: WatchID + ClientIP (12 B), 2×INT64 (16 B), 3×INT32 (12 B). Doesn't fit:
3×INT64, or any key set with a string. A single DECIMAL128 or UUID key could become
exact K128 this way; §8.2 left those lossy K64 for now, and this section does not
propose changing that.

**Where the compiler decides.** `_key_id_wide(key_ids, null_keys)`
(`opteryx/managers/execution/compiler.py`) returns a bool today, from the key types
(`_layout_type`) and `_non_null` (filled by `_track_non_null`). It becomes a function
that returns a key-id spec: K64; K128 packed, with per column the position, the
offset, the source width, the pack width and sign- or zero-extension; or K128 fold.
The spec replaces the bool at every call site (line numbers as of 2026-12-18):
- COUNT(DISTINCT *) (~2305);
- COUNT(DISTINCT col) (~2400): a single key with `null_keys=False`, so K64 or a
  string; not affected;
- GROUP BY with no aggregate, which runs as DISTINCT (~2836), and GROUP BY (~2882);
- DISTINCT (~2989);
- window top-K PARTITION BY (~3134);
- the join refs (`new_join2_ref`, ~5731, ~5976, ~6180, ~6785, ~6889);
- GROUPJOIN (~6089);
- the recursive UNION's visited set (~8226).

At a join, the spec is built from both sides' key types (§8.12, §8.14). Today it is
built from `build_keys` alone, after `_coerce_join_keys`.

**Native.** `draken_key_id128_rows` (`draken/morsels/cxx_morsel_ops.cpp`) takes the
spec. It checks each key column's physical type against the spec's source type and
fails loud on a mismatch, naming the column; it never repacks. For parquet the plan
and vector widths agree: `_rugo_schema.py` declares each integer and float column's
real width. A connector that hands over a different width fails, instead of packing
wrongly. The pack loop is one fused pass per row: loads at the source widths,
extension, stores into the block, 4 rounds, store. No per-row type dispatch (§2 of the
contract): the spec is fixed per operator, so the loop is specialised on it.

### 10.3 Consumers that have to agree

An id is compared only with ids from the same spec. The places where two producers'
ids meet, and must use one spec object:

| consumer | where the ids meet | rule |
|---|---|---|
| joins: inner, outer, semi, anti, null-aware anti, not-distinct, ASOF and band keys, GROUPJOIN | build vs probe (`native_join2.hpp`, `compute_row_hashes` in `native_key_hash.hpp`) | one spec on the join ref, used by both sides; pair widths per §8.12 |
| IN-subquery | decorrelated to a semi join | as joins |
| INTERSECT, EXCEPT | rewritten to semi and anti joins (`binder/set_ops.py`, `intersect_except_all_to_window_join.py`); legs already cast to one type | as joins |
| UNION DISTINCT, DISTINCT | one DistinctSink (CarcharSet 128) | one spec |
| GROUP BY: tables, the six modes, partitions, cross-worker merge, spill | one producer per row; ids spill in-process (§2.4 rule 2) | one spec per sink |
| COUNT(DISTINCT *) | `GBDedup` | one spec |
| window top-K | PARTITION BY keys | one spec |
| recursive UNION | anchor vs every iteration (`engine.hpp`, `L.wide`) | one spec, from the body layout |
| UNNEST DISTINCT | one element column (`native_unnest.hpp`) | a single key: a string is unchanged; a fixed-width element follows §10.2 |
| runtime key filter | build ids' `lo` vs `key_filter_hash` recomputed on the probe column (`runtime_key_filter.hpp`) | single keys only. `key_filter_hash` knows the string id and the 64-bit hash. A packed single key (nullable, which only meets NULLs in the not-distinct join modes 6, 7 and 9) must not be filtered unless `key_filter_hash` computes the same packed `lo`. To check: whether a filter is armed on a non-string K128 key today; if it is, today's fold already disagrees with it |

Not affected: the COUNT(DISTINCT) `(group id, value id)` pair, the 64-bit
`cxx_hash_c` and `Morsel.hash`, and the sketches.

### 10.4 Acceptance tests

1. **Unit** (`src/cpp/engine/test_key_id128.cpp`): for every layout §10.2 can emit,
   the block round-trips to the values (exact packing). Equal values at different
   source widths pack equally under §8.12.
2. **Integer widths:** `test_join_key_integer_widths_interoperate` (all 64 width
   mixes) passes with packing, plus a two-column variant, (INT32, INT16) ×
   (INT64, INT64).
3. **NULL:** GROUP BY over (NULL,1), (NULL,2), (NULL,1), (1,NULL), (NULL,NULL),
   (NULL,NULL) gives 4 groups with counts 2, 1, 1, 2. The same rows through
   DISTINCT, COUNT(DISTINCT *), INTERSECT, EXCEPT and an `IS NOT DISTINCT FROM` join
   give the matching answers. `tests/sql/test_null_key_sentinel_collisions.py` passes.
4. **Order:** (a, b) and (b, a) of one type are two groups.
5. **Packed vs fold:** every keyed SQL test runs with packing and with the fold
   forced, and gets identical results. This is a third arm beside §6 phase 2's
   forced K64/K128 pair.
6. **Fail loud:** a morsel whose key column type differs from the spec errors and
   names the column.
7. **Spread battery** (`scratch/hashbench/packmix`, R = 4, two independent seeds,
   0 failing rows):
   - every layout §10.2 can emit, including INT16, BOOL and DATE32 columns, and a
     packed + fold mix with NULL rows (§8.13 (a));
   - for §8.15, the fold battery: 3–4 columns; (int, string) pairs; equal columns
     (a, a); correlated (a, a + 1); permuted (a, b) / (b, a); all-but-one constant;
     and the block-fold arm of §8.15 (b).

   It checks what `packmix spread` checks: zero full-128 collisions; `lo` and `hi`
   low 10/16/20 bits and top 6 bits; 32-bit pair counts. For the fold, it also runs
   SMHasher3 TwoBytes over the concatenated key bytes.
8. `make q`, `slt`, `ci`, `dt`, `st`, `rt`.

### 10.5 Evidence

From `scratch/hashbench/README.md`, section "Pack + one AES mix" (2026-12-18), and
its notes. Mac M-series, mains, idle; two runs with independent random keys;
65,536-row morsels; median ns/row.
- **4 rounds is the minimum.**
  - R = 1 and R = 2 fail outright, by orders of magnitude.
  - R = 3 passes every bucket-bit and partition-bit test (worst z 3.76). It fails
    the 32-bit birthday pair count in both runs: 10 and 8 dataset rows, z 5.3–15.7,
    on different datasets each run. That is structure, not chance, and it matches
    `resist128`'s earlier P3 result.
  - Cutting rounds saves nothing on the Mac anyway: P2, P3 and P4 cost the same to
    within 1%, because the loop is bound by loads, packing and stores.
- **Packing is 0.25–0.37× today's ids**, with the same spread (PASS, worst z
  2.6–3.1) and zero full-128 collisions:

  | key | today (ns/row) | packed P4 (ns/row) |
  |---|---|---|
  | INT64 + INT32 (WatchID, ClientIP) | 2.22–2.43 | 0.64 |
  | 2×INT64 | 2.13–2.31 | 0.59 |
  | 3×INT32 | 3.04–3.47 | 0.84 |
  | nullable single INT64 (K128 fold) | 1.30–1.38 | 0.47 |
  | non-null single INT64 (K64) | 0.24 | — (stays K64) |

- **ClickBench, estimated, not measured.**
  - Q32 (WatchID, ClientIP): about 2–3% faster on the Mac. Ids are about 3–4% of
    its time, and packing removes about 70–75% of that. That is about a fifth of its
    13% gap to pre-E39; the rest is the 16 B table strides.
  - Q30 and Q31 are also eligible.
  - Q16, Q18 and Q33: about 0. Their keys include strings, and the string rounds
    cannot be cut (R = 3 fails). §8.15 (b) would give them a little.
  - x86 should gain more. It is bound by rounds, so a two-column key goes from 8
    rounds to 4. x86 multi-column integer-key queries are still 1.16–1.24× pre-E39
    after AES-NI was enabled (tarchia `e39_x86_aesni_maes_ab_2026_12_17`). Not
    measured with packing: the x86 box was not used.

### 10.6 Measurement plan

Build every part the architect accepts, then leave one out at a time:
- **L1:** packed multi-column ids, 16 B or less;
- **L2:** packed nullable single keys;
- **L3:** the NULL path of §8.13 (a). Its leave-one-out arm is §8.13 (d) (pack
  only non-null key sets), which shows what (a) buys;
- **L4:** the block fold over 16 B, if §8.15 (b) is accepted.

The arms are all-on and all-on-minus-one-part, against main before the change.
Workloads: ClickBench rugo (FULL_SPLIT_RUGO_262K) and TPC-H SF10, on ARM (the Mac:
mains, idle per `top`, `KVSTORE_LOCATION=` unset, interleaved A/B with the arm order
rotated) and on the x86 box (a `-maes` build, confirmed first). Read per query:
- Q30, Q31 and Q32 should gain;
- Q16, Q18 and Q33 should stay flat unless L4 is on;
- queries with K64 keys must stay flat.

TPC-H's multi-column keys show which of its joins and GROUP BYs pack. A part that
is slower in its own leave-one-out is removed. Each report also gives the total
against pre-E39, so it shows how much of the 7–14% gap packing closes.

## 11. Combined codes for compressed multi-column keys (PROPOSED 2026-12-26)

Status: **PROPOSED, recommendation: do not build** (census 2026-12-26, §11.9). Nothing is
built. It is a shape specialization (CLAUDE.md §11), so it would need the architect's
agreement.

### 11.1 The problem

A string key column is already hashed once per distinct value, then expanded to one
id per row. `draken_key_id128_rows` then folds the columns with 4 AES rounds per row
per column. When every key column is compressed, a morsel has at most
`D = D1 × D2 × …` distinct keys, and that is often far fewer than its rows.

Single compressed keys already avoid this: `compute_key_ids_shaped` returns ids plus
codes, and GROUP BY and DISTINCT probe once per code. This section gives multi-column
keys the same result.

### 11.2 The mechanism

- **Digits.** Column c has `Dc = data_length` digits, plus one for NULL if it has a
  validity mask. A `DRAKEN_NULL` column has one digit, NULL.
- **Code.** `code[i] = ((digit1 × D2) + digit2) × D3 + …`, a `uint32_t` per row.
- **Ids.** `ids[code]` for each of the D combinations.
- **Gate**, from column headers only, before any row is read: `D <= kMaxCodes` and
  `D * kMinRatio <= rows`, with D computed in 64 bits and the product abandoned as
  soon as it passes the cap. A dense column has `Dc = rows`, so it fails the ratio
  without a separate shape test. A constant column has `Dc = 1`, so it costs nothing.

**The ids come from the existing functions.** Build a D-row morsel whose key columns
share the real columns' data buffers, with selections (and validity, where there is a
NULL digit) that enumerate the combinations. Then call `draken_key_id128_rows`, or
`draken_key_id128_rows_packed` when the operator has a pack. There is no second copy
of the fold, so the ids equal the per-row ids by construction, for every key type, for
NULLs and for packed sets. That equality is required: one operator will take this path
for some morsels and not others, and the ids must meet in the same table. The views
must clear the source's layout flags, since their selections are new.

### 11.3 Stage 1: GROUP BY and DISTINCT keep the codes

`compute_key_ids_shaped` gains the multi-column case (and takes the pack). Then:

| Consumer (`native_group_sinks.hpp`) | Change |
|---|---|
| GROUP BY sink, `dict_path` | drop `key_idx.size() == 1` from the gate; `shapeable` becomes the §11.2 gate |
| DISTINCT sink, `dict_path` | drop `nkey == 1`; the early stop needs every code used, so multi-column keys scan all rows |

The rest is already right for this. Both sinks take a representative row per code and
store key values from that row, for any number of columns. Both skip codes that no row
uses, so a combination that never occurs cannot become a group.

Per morsel this replaces a 16 B id per row with a 4 B code per row, and one probe per
row with one probe per combination in use.

### 11.4 Stage 2: consumers that need one id per row

Joins, window top-K and COUNT(DISTINCT *) read an id per row. For them, and for keys
where only the leading columns pass the gate, `draken_key_id128_rows` becomes:

1. take the longest leading run of columns whose product passes the gate;
2. build its table of running values and start each row from `table[code[i]]`;
3. fold the remaining columns one column at a time, in 1,024-row chunks.

A run of one column is the JSONBench Q3 prototype (tarchia
`jsonbench_q3_multikey_id_fold_2026_12_26`), and a run of none is the plain
column-at-a-time fold. So Stage 2 extends that work and comes after it lands. The run
must be leading because each column's fold takes the previous result as input.
`GroupBySink::wide_ids` already holds another column-at-a-time fold; the two should
become one function.

Packed key sets already cost one 4-round mix per row (0.47–0.84 ns, §10.5), so a table
may not beat them here. They stay as they are unless the sweep shows a win.

### 11.5 Where the size limit should sit

The two stages touch different memory per code, so they get separate limits:

| Stage | Random access per row | Bytes per code |
|---|---|---|
| 1, COUNT(*) | `dict_cnt`, four lanes | 16 |
| 1, other aggregates | `dict_part`, `dict_gid` | 5 |
| 2 | `table` | 16 |

At 16 bytes per code:

| Machine | L1 data | codes in L1 | L2 | codes in L2 |
|---|---|---|---|---|
| x86 box (i5-8500) | 32 KB | 2,048 | 256 KB | 16,384 |
| Mac, performance core | 128 KB | 8,192 | 16 MB, shared | 1,048,576 |
| Axion (n4a) | read from the box | | read from the box | |

The current single-key limits are 16,384 codes and 2 rows per code. At 16 bytes that
is 256 KB: past L1 on every machine above, and all of L2 on the x86 box. **So Stage 1
starts from the existing limits, not an L1 limit.** Stage 2 has no precedent, and its
lookup replaces only 4 to 8 rounds, so its limit may be lower.

**Hypotheses**
- **H1:** the gain ends where the table leaves L1.
- **H2:** it ends where the table leaves L2.
- **H3:** cache is not the limit; it ends where building D entries costs more than
  the rows save, which is a ratio to rows and not a fixed size.

**Microbenchmark** (`scratch/`), per-row fold against combined codes:
- D from 64 to 65,536 in powers of two; rows 4,096, 16,384 and 65,536 (the most a
  sink received in the census, §11.9);
- codes uniform random (worst case) and skewed (typical);
- build time and per-row time reported separately;
- **the arm that separates H1/H2 from H3:** pad each entry from 16 to 32 bytes. If the
  knee moves to half as many codes, it is cache. If it stays, it is build cost. If it
  moves with the row count, it is the ratio;
- on x86, L1 and L2 miss counts from `perf stat` alongside the times.

The Mac cannot settle L1 against L2, because its L2 is 64 times the x86 box's. The x86
box can, and Axion has to confirm, since it is the production fleet.

**Choosing the numbers.** For each stage take the largest D that is still faster with
uniform codes on every machine, and the smallest ratio that is. Both are compile-time
constants. If one machine's limit costs another more than 3%, use a constant per
architecture. No cache-size detection at run time.

### 11.6 What it can and cannot win

An August measurement (tarchia `multikey_groupby_dict_path_measured_ceiling`) declined
this same extension: about 6% on TPC-H Q1 with a 10% ceiling, and about 0 on ClickBench,
where only Q12, Q41 and Q42 had few enough distinct keys. **What changed is E39.** Then
the per-row hash was 1.61 ns for two columns. The 128-bit fold costs more, 2.1–2.4 ns for
two integers on the Mac (§10.5), and more again on x86. The shapes that qualify have not
changed, and that measurement counted keys that occur, while this gate uses the product,
which is larger.

- **Should win:** several low-cardinality strings, such as JSONBench
  `(event, op, kind)`, and TPC-H Q1.
- **Will not win:** JSONBench Q3 `(event, hour)`. `hour` is computed from a
  near-unique timestamp, so it should arrive dense and fail the gate (to be confirmed
  by the census). Q3's gain is the column-at-a-time fold. Reaching it from here would
  need codes from `value - min` for narrow integer ranges, which is not proposed.
- **Will not win:** keys with a high-cardinality column, which is most of the slow
  ClickBench queries.

### 11.7 Order of work

1. **Census, before any engine code.** For each multi-column GROUP BY, DISTINCT and
   join key in ClickBench, TPC-H and JSONBench: each column's shape and `data_length`
   per morsel, the product, and the share of rows that passes at 2,048, 16,384 and
   65,536 codes. **Stop here if nothing beyond TPC-H Q1 and `(event, op, kind)`
   passes**, and bring the result to the architect.
2. The column-at-a-time fold lands (separate work, already prototyped).
3. The §11.5 microbenchmark, giving the starting limits.
4. Stages 1 and 2 built together in a private tree with a kill switch each.
5. All on, then each stage off in turn, on ARM and x86, interleaved. A stage that is
   not faster is deleted, and the kill switches go before it lands.

### 11.8 Tests

- **Ids:** for every key type, two to four columns, with and without NULLs, packed and
  folded: `ids[code[i]]` equals `draken_key_id128_rows`' id for row i. This covers a
  constant column, an all-NULL column, unused dictionary values, and a compressed
  column with duplicate dictionary values.
- **Mixed morsels:** one query whose morsels fall on both sides of the gate gives one
  group per key.
- **Phantom groups:** `(a, x)` and `(b, y)` occur, `(a, y)` and `(b, x)` do not. GROUP BY
  and DISTINCT return two rows.
- **Limits:** D at the cap, one over it, and a product that would overflow 32 bits.
- **The path is taken:** a groupby_diagnostics counter, so a test cannot pass on the
  per-row path.

### 11.9 Census result (2026-12-26)

`scratch/combined_key_census.py`, on the Mac. It reads shapes and times nothing. "Passes"
is D <= 16,384 and 2D <= rows. The passing share was the same at 2,048 and 16,384 codes for
every query, and at 65,536 for all but Q47 (0.5% of rows). Data: ClickBench part 0 of
`hits_rugo_262k` (14.2M rows; the `CounterID = 62` queries on the full set), TPC-H SF1 rugo,
JSONBench VARIANT (110M rows). The GROUP BY sink received the same number of morsels as the
probe for each query; TPC-H Q18's subquery adds a second GROUP BY.

| Query | rows to the sink | median D per column | rows that pass |
|---|---|---|---|
| TPC-H Q1 | 5.9M | 3, 2 | **100%** |
| ClickBench Q11 | 0.6M | 15, 10 | **100%** |
| ClickBench Q46, extended set only | 14.2M | 14, 21 | **100%** |
| JSONBench event, op, kind (not a suite query) | 110M | 1, 1, 1 | **100%** |
| ClickBench Q14 | 1.7M | 24, 3,096 | 0% |
| ClickBench Q30 | 1.7M | 24, 5,734 | 0% |
| ClickBench Q41 | 0.1M | 779, 861 | 0% |
| JSONBench Q3 | 64M | 1, dense | 0% |
| ClickBench Q16-18, Q31, Q32, Q39, Q40 | | | 0% |
| ClickBench Q47, extended set only | 14.2M | 15,551, 23,002 | 0% |
| TPC-H Q3, Q7, Q9, Q10, Q16, Q18; Q9's two-column join keys | | | 0% |

- **Two official suite queries pass:** TPC-H Q1 and ClickBench Q11. Q11 sends 4% of the
  table to the sink, and its time is in COUNT(DISTINCT), not key ids (tarchia
  `gb_dict_path_already_covers_all_kinds`).
- **The size limit decides nothing here.** Keys that pass have at most a few hundred
  combinations; keys that fail miss by far more than the L1 to L2 range. The §11.5
  benchmark has no workload that depends on its answer.
- **Stage 2 needs only a run of one.** JSONBench Q3 and ClickBench Q14 have one small
  leading column, which the column-at-a-time fold already folds once per distinct value.
  Only ClickBench Q39 has a longer small run (8 x 16 x 2), on 0.7M rows.
- **Morsels** reaching the sinks held at most about 65,536 rows, not the 250k of the
  August measurement.
- **Low-cardinality strings leave most joins dense.** TPC-H Q9's nation name (25 values)
  reaches GROUP BY with one stored value per row, because `gather_rows`
  (`draken/morsels/sort.hpp`) writes one value per output row whatever its input's shape.
  The one compressed path, a consolidated build side, declined three of the four joins that
  carry the name. Keeping it compressed would not make Q9 pass: the year is dense too.

Not covered: SSB, TPC-DS and H2O, and any production workload.
