# E38 — gxB: AES string hash seed (≥ 13 B)

Name: **Gryponyx** (architect, 2026-12-17). The AES string hash family is Gryponyx; the `gx` prefix of its forms (gxM, gxS4, gxB) stands for it.

Status: **PROPOSED**, not implemented. The evidence is a microbenchmark
(`scratch/hashbench`), run on Apple Silicon only. Decisions for the architect are in §9.

## 1. What changes

The string hash seed in `draken/ops/string_hash.h` today has two tiers. This
keeps the inline tier and replaces XXH3 with two AES forms:

| length | seed today | seed with E38 |
|---|---|---|
| ≤ 12 B (inline slot) | `raw.lo + raw.hi * MIX_HASH_CONSTANT` | unchanged |
| **13 – 63 B** | `XXH3_64bits(bytes, len)` | **`gxs64(bytes, len)`** (§2.1) |
| **≥ 64 B** | `XXH3_64bits(bytes, len)` | **`gxb64(bytes, len)`** |

Everything downstream is unchanged: `simd_hash_i64`'s mix (`v = s*C + 1; v ^ v>>32`)
still runs on every seed, and NULL rows still take `NULL_HASH`.

gxB is a **single-purpose** hash. It has to meet exactly what the engine's
consumers rely on, and nothing more:

- collision-free enough to stand in for a ≥64 B string's identity where a
  64-bit hash is treated as the key;
- good spread, after the mix, in the bits actually used: low bits for hash-table
  buckets, the top 6 bits for GROUP BY partitions, and min-k ordering for KMV.

It does **not** aim for seeding, HashDoS resistance, SMHasher-grade avalanche, or
output that stays stable across versions (hash values are disposable).

## 2. Definition

Inputs: `p` (string bytes) and `len` (≥ 64). It reads exactly `[p, p+len)`:
no overread, no padding requirement, no partial-block masking.

`L(o)` is an unaligned 16-byte load at `p + o`.

AES primitives, with x86 semantics on both architectures:

- `aesenc(x, k)     = MixColumns(ShiftRows(SubBytes(x))) ^ k`
- `aesenclast(x, k) = ShiftRows(SubBytes(x)) ^ k`

Keys are 16-byte vectors, each built from two little-endian u64s (low lane first):

| key | lane 0 | lane 1 |
|---|---|---|
| K0 | `0x9E3779B97F4A7C15` | `0xC2B2AE3D27D4EB4F` |
| K1 | `0x165667B19E3779F9` | `0xD6E8FEB86659FD93` |
| K2 | `0xFF51AFD7ED558CCD` | `0xC4CEB9FE1A85EC53` |
| K3 | `K0 ^ K1` | |

```
g  = (len - 1) / 64                      # 64 B groups before the tail group (≥ 1)

c0 = aesenc(L(0)  ^ K0, K1)              # group 0 seeds four chains; key XORed in BEFORE the round
c1 = aesenc(L(16) ^ K1, K1)
c2 = aesenc(L(32) ^ K2, K1)
c3 = aesenc(L(48) ^ K3, K1)

for i in 1 .. g-1:                       # full groups; each block XORed in BEFORE a full round
    cj = aesenc(cj ^ L(64*i + 16*j), K1)     for j = 0..3

t  = len - 64                            # last 64 B, overlapping group g-1 when len % 64 != 0
cj = aesenc(cj ^ L(t + 16*j), K1)        for j = 0..3

h  = aesenc(aesenc(c0, c1), aesenc(c2, c3))
h  = h + len                             # added to each of the four u32 lanes
h  = aesenc(h, K0)
h  = aesenc(h, K1)
h  = aesenclast(h, K2)
return lane0_u64(h)
```

### Rules the definition depends on (each was learned by breaking it)

1. **A block goes into the round's input, never its key.** The first prototype used
   `aesenc(state, block)`, which XORs the block in *after* the round, and combined
   the chains with `aesenclast` (no MixColumns). The last block of each chain was then
   never mixed, and one-byte differences in two such blocks collided on the whole
   128-bit state: 41K–110K colliding pairs per 1M one-byte-variant strings. Every
   block must be followed by a full `aesenc` before its chain is combined.
2. **Chains are combined with full rounds** (`aesenc`, not `aesenclast` or plain XOR).
3. **Four chains, 64 B steps.** Two chains with 16 B steps are latency-bound, and
   their trip count changes every 16–32 B. With mixed lengths that mispredicts
   every row, and it lost to XXH3 below ~100 B. Four chains keep the AES units
   busy, and the 64 B step changes the trip count only every 64 B.
4. **The first round is whitened.** The key is XORed into the first block *before*
   its round. An AES round maps a block of one repeated byte to another such block
   (SubBytes makes every byte S(v); ShiftRows and MixColumns leave a constant block
   constant). An unwhitened first round, `aesenc(L(0), K)`, therefore carried a
   fill byte v forward only as S(v)⊕v, which is not one-to-one.

   With that version, constant fills of 64–128 B with different byte values
   collided on all 64 bits: 7,605 pairs over 256 values × 4096 lengths. Of 1M
   64 B strings made of four one-byte-filled blocks, 125K collided with another
   string. Padding, separator lines and fixed-width filler have exactly this shape.
5. **Three finishing rounds stay.** One round measured no faster at fixed lengths
   and 10–35% slower with mixed lengths.

### 2.1 Short form, 13 – 63 B (gxS)

gxB's group 0 with overlapping loads in place of the tail: four whitened chains,
one round each, the same combine and the same finish. It reads exactly `[p, p+len)`
and has no loop. `L8(a, b)` is a 16-byte vector of the 8-byte loads at `p + a`
(lane 0) and `p + b` (lane 1).

```
if len < 16:                             # 13–15 B: two 8 B loads cover [0, len)
    b0 = b1 = b2 = b3 = L8(0, len - 8)
else:                                    # 16–63 B: four 16 B loads cover [0, len)
    b0 = L(0)
    b1 = L(min(16, len - 16))
    b2 = L(max(len - 32, 0))
    b3 = L(len - 16)

c0 = aesenc(b0 ^ K0, K1)                 # rule 4: whitened
c1 = aesenc(b1 ^ K1, K1)
c2 = aesenc(b2 ^ K2, K1)
c3 = aesenc(b3 ^ K3, K1)
h  = aesenc(aesenc(c0, c1), aesenc(c2, c3))
→ the same finish as gxB (add len, K0, K1, aesenclast K2)
```

The loads always cover `[0, len)` and always overlap, so most bytes go through
two chains (at 16 B all four chains read the same block, under different keys).
The length enters only in the finish, as in gxB.

A branch-free variant (gxS8: eight 8 B loads at `min(8k, len-8)` and
`max(len-32+8k, 0)`, k = 0..3) measured slower everywhere except mixed lengths
across 16 B (§7), and is not proposed.

## 3. Platform mapping

The output must be **bit-identical on ARM and x86** (see §9.2).

| target | aesenc | aesenclast | floor (build_common.py) |
|---|---|---|---|
| AArch64 | `veorq_u8(vaesmcq_u8(vaeseq_u8(x, vdupq_n_u8(0))), k)` | `veorq_u8(vaeseq_u8(x, vdupq_n_u8(0)), k)` | `armv8-a+crc+aes` / `armv9-a+aes+…` ✓ |
| x86-64 | `_mm_aesenc_si128(x, k)` | `_mm_aesenclast_si128(x, k)` | `-march=haswell` (implies AES-NI) ✓ |
| RISC-V | — | — | `rv64gcv` has **no AES**. See §9.1 |

The architecture is chosen at compile time, with no runtime dispatch (§2 of the
contract), and gxB has no Python implementation.

## 4. Integration

There is one point of change: `draken/ops/string_hash.h`.

- `str_hash_seed(slot, arena)`: the long branch becomes
  `len < 64 ? gxs64(...) : gxb64(...)`.
- `draken_build_string_slot_seed(...)`: the same split. E37's invariant still holds:
  the emitted seed is byte-identical to `str_hash_seed` of the built slot.

Every string-keyed hash consumer already goes through these two functions, so
they pick up the change with no edits:

- `hash_string` (dense and compressed);
- `draken_hash_carried*` / the E37 carried `keyhash` producers in `rugo/src/parquet/io_pipeline.hpp`;
- `string_predicates.h` (IN-list hash set, which must match the build path);
- `string_gather.h`;
- `draken_native.cpp` dict ingestion;
- `cxx_morsel_ops` / `morsel` hash keys.

The comments in `string_predicates.h` and `string_compare.h` that say "long = XXH3"
must be updated.

**Not changed:** these XXH3/XXH64 call sites are separate hash identities:

- the SQL hash functions (`function_hash_encoding.cpp`), which are user-visible XXH3 semantics;
- `function_vector_distance.cpp`, `_embedding_fill.hpp`;
- the rugo JSONL `TextInterner`;
- skene (`value_order.cpp`, `checksum.cpp`, KMV family 1);
- the rugo writer's XXH64 bloom/NDV hashes;
- the planner's XXH64 MCV lookups.

## 5. Persisted hashes

draken `Vector.hash()` is KMV family 2: the sketches ANALYZE and the catalog stats
engine write. For values over 12 B it changes, so family-2 string sketches written
before E38 no longer match values hashed after it.

- Uses that depend only on set size are unaffected, e.g. `len() < K ⇒ exact NDV`.
- Anything that merges sketches, or probes them with a freshly hashed value, is affected.

Catalog VARCHAR sketches have drifted across draken string-hash versions before. See §9.3.

## 6. Acceptance criteria

1. **Speed on the production ISA.** On n4a (Axion, Neoverse V2), gxB takes ≤ 0.85×
   XXH3's time per row for ≥64 B, and gxS for 13–63 B (`./bench short`), at spreads 0 / ±8 / ±32, using
   `scratch/hashbench` (`./bench cross`, `./bench`). It must also win on a
   real-string sample (`./bench file`). The Mac numbers (§7) do not count as this proof.
2. **Collisions.** `./bench resist` reports 0 failing rows: 53 structural
   datasets designed against gxB's shape (list in §7), each with 0 full-64
   colliding pairs; lo32/hi32 (and lo40 where its expectation is ≥ 20) pair counts within ±5σ, or, where the expectation is < 20, a Poisson upper-tail p ≥ 3e-7; low-16-bit and top-6-bit χ² within ±5σ wherever every bucket expects ≥ 5.
   `./bench collide` also gives birthday-level results, on the mixed
   output, for every structured dataset (URL-like, zero + counter, one-byte variants,
   random 129–1024 B):
   - 2^20 strings: lo32/hi32 colliding pairs within the noise of ~128;
   - 0 full-64 collisions;
   - top-6 χ² normal (63 df).

   The engine's test suite must carry an equivalent assert-based self-check,
   checking properties, not pinned values.
3. **E37 invariant.** A test that `draken_build_string_slot_seed` emits
   `str_hash_seed(slot)` for lengths 13, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 129 and 1000.
4. **Sign-off:** `make q`, `make slt`, `make ci` green, plus `make dt st rt`
   (native change, per DTSTRT).
5. **End to end.** ClickBench full run with no regression. Q33 (`GROUP BY URL`) is
   the indicator, not the goal; see §8.

## 7. Evidence so far (Apple Silicon, `scratch/hashbench`)

Times are gxB / XXH3 (lower is faster), 65,536 rows per morsel.

| length (centre ± spread) | gxB / XXH3 |
|---|---|
| 64 – 144 B, spreads 0–32 | 0.26 – 0.61 |
| 160 – 192 B | 0.26 – 0.40 |
| 256 B | 0.48 – 0.53 |
| 384 – 512 B | 0.59 – 0.63 |
| 1024 B | 0.64 – 0.67 |

**Short form, 13–63 B** (`./bench short`, ns/row, 65,536 rows):

| lengths | XXH3 | gxS4 (proposed) | gxS8 (branch-free) |
|---|---|---|---|
| fixed 14 / 16 B | 1.46 / 1.05 | 1.24 / 1.07 (0.85× / 1.02×) | 1.68 / 1.37 |
| fixed 20 – 32 B | 1.49 – 1.52 | 1.08 – 1.09 (0.71 – 0.73×) | 1.37 – 1.39 |
| fixed 40 – 62 B | 2.37 – 2.39 | 1.08 – 1.10 (0.45 – 0.46×) | 1.38 – 1.40 |
| mixed, across 16 B (13–18 … 13–32) | 2.32 – 3.13 | 1.12 – 2.50 (0.48 – 0.97×) | 1.39 (0.44 – 0.56×) |
| mixed, 16 – 63 B | 1.59 – 4.19 | 1.09 – 1.23 (0.26 – 0.69×) | 1.39 – 1.40 (0.33 – 0.88×) |

gxS4 runs in ~1.1 ns at any length from 16 B. It loses ground only on a column
that straddles 16 B and mispredicts the `len < 16` branch (13–18 B: 0.97×). gxS8
never branches, but its eight scalar loads cost ~0.3 ns more per row everywhere else.

**Real ClickBench URLs** (2.1M rows; 0.1% ≤12 B, 46.0% 13–63 B, 53.9% ≥64 B;
mean 99 B), hashed in row order, including the length branches:

| | current (XXH3 > 12 B) | XXH3 13–63, gxB ≥64 | gxS4 13–63, gxB ≥64 | change (full E38) |
|---|---|---|---|---|
| one morsel, in cache | 4.23 ns/row | 2.98 ns/row | 2.18 ns/row | −48% |
| 207 MB, out of cache | 5.67 ns/row | 4.22 ns/row | 3.28 ns/row | −42% |

**Collisions** (`./bench resist`, after the rule-1 and rule-4 fixes):

- 0 full-64 collisions on 53 datasets, 4K–16.8M strings each, lengths 13 B –
  1 MiB, both short variants, every statistic within ±3σ (XXH3 control alongside):
  - every single-byte variant at 14 lengths around the 64 B group and tail boundaries;
  - every two-byte variant (all position pairs × 16×16 deltas, 5.1M strings, 200 B);
  - every combination of 16 B blocks from tiny alphabets (6^8, 3^12, 2^20);
  - one-byte-filled blocks (32^4 at 64 B, 6^8 at 128 B);
  - constant fills (256 values × 4096 lengths);
  - a random prefix followed by zeros;
  - 'a'/'b' ASCII at 20 positions;
  - 16 B-periodic strings × 4096 lengths;
  - every 2-bit flip pair at 64, 96 and 128 B;
  - two-byte variants inside the tail-overlap region (100 B);
  - every 4-lane combination of 32 random blocks in one 64 B group;
  - a prefix at every length 64–4159 × every final byte;
  - non-aligned periods of 17, 32, 48 and 64 B × 4096 lengths;
  - an 8-byte counter in zeros at 5 offsets (5.2M);
  - decimal counters zero-padded to 64 B and space-padded to 100 B (4.2M each);
  - 16.8M URL-like strings with an 8-digit counter, the only dataset large enough
    for the 40-bit statistic (expectation ~128).
- Short strings, 13–63 B (18 datasets):
  - every single-byte variant at every length 13–63;
  - every 2-bit flip pair at 16, 32 and 48 B; every byte pair × 16×16 deltas at 24, 40 and 63 B;
  - all 2^24 values of 3 bytes at 13 B (bytes 5–7, read by both 8 B loads) and at 15 B (bytes 0, 7, 14);
  - every combination of 8 four-byte pieces from a 6-piece alphabet (32 B);
  - constant fills and prefix × last byte at every length;
  - zero-padded decimals (20 B), space-padded decimals (16 B), `user_%08d@example.com`,
    UUIDs with a counter, and decimals at every length 13–63 (4.2M each);
  - 'a'/'b' ASCII at 20 positions (32 and 63 B); a counter in zeros at 3 offsets × 4 lengths.
  - The highest statistic, z_lo32 = 3.42 on two-byte variants at 40 B (expectation 4.6),
    is chance: over 12 base strings gxS4 gives 64 colliding pairs against 55.7 expected
    (XXH3: 60).
- Long strings (11 datasets, 4160 B – 1 MiB + 31 B):
  - every single-byte variant at 4160, 4161, 8191, 8192 and 8193 B (8.4M strings);
  - sampled single-byte variants at 64 KiB, 64 KiB + 1, 1 MiB and 1 MiB + 31;
  - sampled two-byte variants at 8229 B, around a group boundary and the overlapping tail (3.2M);
  - constant fills × 1024 lengths up to 66 KB, and × 16 lengths at ~1 MiB;
  - a prefix at every length 4160–8255 × every final byte;
  - periods of 64, 4096 and 4097 B;
  - 20 two-way 16-byte slots spread across 8 KiB;
  - a counter in 16 KiB of zeros at the start, middle and end.
- The one-byte-filled-block dataset is the test for the rule-4 defect: it loses
  125K of 1M distinct hashes on the pre-fix seeding.

## 8. Value at platform scale

ClickBench (100M rows) is a direction signal only. Platform datasets reach 14B rows.

- On URL-like data E38 saves ~1.3–1.5 ns per hashed value, ≈ **18–21 CPU-s per
  14B-row pass** that hashes such a column.
- Dictionary-encoded row groups hash each distinct value once per row group. At
  ClickBench's dedup rate (~⅓ of rows hashed) that is ≈ 6–7 CPU-s per pass.
- The real figure depends on the length distribution of platform string columns,
  which has not been measured.

## 9. Decisions for the architect

1. **RISC-V has no AES in the `rv64gcv` floor.** Three options, and the contract
   rules out silently choosing one:
   - (a) a portable table-based AES round on RISC-V: same output, much slower;
   - (b) raise the RISC-V floor to include Zvkned (vector AES);
   - (c) RISC-V stays on XXH3, so hash identity becomes per-architecture.
     This conflicts with 9.2 if hashes cross processes.
2. **Cross-architecture identity.** If any hash, or family-2 sketch, is produced
   on one architecture and consumed on another (x86 odata vs ARM workers), ARM
   and x86 must agree bit for bit. Proving that needs a known-answer vector test,
   which is a pinned hash value; the hash-parity rule forbids pinning values across
   *versions*. Is a per-version cross-architecture vector acceptable?
3. **Family-2 sketch drift.** Accept it (treat old ≥64 B sketches as stale), or
   re-ANALYZE / tag sketches with a hash version (cf. the pending sketch-unification decision).
4. **The 64 B threshold.** Measured on Apple Silicon only. Re-derive it on Axion,
   since the crossover depends on AES latency and throughput.
5. **13–63 B goes to gxS4** (§2.1), so XXH3 leaves the seed entirely. The one
   case it does not win is a fixed 16 B column (1.02×, parity). The ≤12 B inline
   tier is unchanged. Re-measure on Axion with item 4.
