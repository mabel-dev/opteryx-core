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
  confirms it type by type (§7).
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
| string IN (subquery / hash set) | `draken/ops/string_predicates.h` | 64-bit hash-only membership | 128 |
| E37 carried seed | `VectorOwner::keyhash_buf`, `rugo/src/parquet/io_pipeline.hpp` | `uint64_t` seed per value | deleted 2026-12-17 (§9.D) |
| spill | `spill_store.hpp`, wherever hashes are spilled | 8 B | 16 B (phase 0 confirms which paths spill hashes) |

**Unchanged:**
- KMV sketch family 2 keeps 64 bits, taken from `lo`, so E39 adds no sketch drift beyond E38's.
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
