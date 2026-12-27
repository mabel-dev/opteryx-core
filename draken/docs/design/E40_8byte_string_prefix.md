# E40 — 8-byte string prefix

Status: **PARKED 2026-12-27**, not implemented. The 4 bytes stay dead. Nearly all of the gain
comes from comparing short prefixes inline, which needs no slot change (§0).

## 0. Why it is parked

Profiled on 7.3M rows of NVD ids (Apple M5 Pro, Parquet written by rugo, other work running on
the machine, so times are approximate). Share of CPU spent on the string test:

| Query | CPU share |
|---|---|
| `cve_id LIKE 'CVE-200%'` | 42% |
| `package LIKE 'pip:%'` (generated names) | 38% |
| `vendor_product LIKE 'google/%'` | 30% |
| `cve_id = 'CVE-2021-44228'` | 25% |

A standalone loop over the same `cve_id` values then separated the cost of calling `memcmp`
per row from the cost of reading the arena:

| Test | today | 8 bytes compared inline, read from the arena | E40 |
|---|---|---|---|
| `LIKE 'CVE-200%'` | 2.52 ns/row | **0.90** | 0.70 |
| `= 'CVE-2021-44228'` | 1.37 ns/row | **1.03** | 1.02 |

The call was the cost, not the arena read. `fk_affix` now compares prefixes of up to 8 bytes
inline. Whole-query CPU, before and after, both copies built the same way and alternated:
`cve_id LIKE 'CVE-200%'` -21%, `package LIKE 'pip:%'` -15%; `vendor_product LIKE 'google/%'`,
a 10-byte prefix and `LIKE '%x'` unchanged. The equality compare was left as it is.

Not measured: x86, ranges, and whether E40 would help `ORDER BY`. Reopen if a profile shows
arena reads, not compare calls, as a large share of a real query. CWE, CAPEC and ATT&CK ids
fit inline (12 bytes or fewer), so E40 does nothing for them.

## 1. What changes

A long string slot (> 12 bytes) has four dead bytes: `hash32`, always 0 since E37. This
spec stores bytes 4–7 of the string there, so the slot carries the first 8 bytes instead
of the first 4.

| slot bytes | 0–3 | 4–7 | 8–11 | 12–15 |
|---|---|---|---|---|
| long, today | length | string bytes 0–3 | 0 (dead) | arena offset |
| long, E40 | length | string bytes 0–3 | **string bytes 4–7** | arena offset |
| short, unchanged | length | inline 0–3 | inline 4–7 | inline 8–11 |

The slot stays 16 bytes, `DrakenVector` and `DrakenStringArena` do not change, and the
arena still holds the whole string.

## 2. Why

A 4-byte prefix says nothing about values that share their first 4 bytes. CVE ids are the
clear case: every one is at least 13 bytes, so always long, and every prefix is `CVE-`.
Eight bytes gives `CVE-2021`.

Measured 2026-12-27, long values only: the chance that two random rows agree on the test,
so the slot cannot separate them. Lower is better. "Whole value" is the floor.

| column | 4 bytes | 8 bytes | length + 4 | length + 8 | whole value |
|---|---|---|---|---|---|
| NVD `cve_id` | 100% | **6.7%** | 49.9% | **4.4%** | 0% |
| NVD `description` | 2.6% | 1.2% | 0.03% | 0.03% | 0.007% |
| NVD `product` | 0.34% | 0.20% | 0.11% | 0.10% | 0.07% |
| NVD `cvss_vector` | 100% | 100% | 100% | 100% | 2.3% |
| ClickBench `URL` | 100% | 99.9% | 60.8% | 60.8% | 60.6% |
| ClickBench `Referer` | 100% | 91.4% | 68.3% | 68.2% | 68.1% |
| ClickBench `Title` | 8.0% | 7.5% | 6.3% | 6.3% | 6.3% |

NVD is `testdata/public/nvd_vulnerabilities` (367,259 rows). ClickBench is one file,
`testdata/clickbench_tiny` (1M rows). The first two number columns bear on ordering and
ranges, the next two on `=`.

What this says:

- **Ids with a short fixed lead-in gain a lot.** `cve_id` is the case for the change.
- **URLs gain almost nothing.** `https://` is exactly 8 bytes. ClickBench is not expected
  to speed up; it is there to catch a slowdown.
- **A long fixed lead-in gains nothing.** `CVSS:3.1/…` shares its first 8 bytes.

## 3. Who reads it

| Reader | Today | With E40 |
|---|---|---|
| `STARTS_WITH`, `LIKE 'x%'` (`fk_affix`, `function_kernels.cpp`) | `memcmp` against the arena for every long value; the slot prefix is not used | **Up to 8 bytes: decided from the slot.** Longer: the slot rejects first |
| `<`, `<=`, `>`, `>=`, `BETWEEN`, `MIN`/`MAX` over an array's elements (`str_compare`) | 4-byte prefix, then arena | 8-byte prefix, then arena |
| `ORDER BY … LIMIT` (`TopNCut`, `native_sort.hpp`) | 4-byte prefix, then arena | 8-byte prefix, then arena |
| `=`, `<>`, array membership, dictionary build (`str_eq_slots`, `str_equals`, `sg_eq_slots`) | length + 4 bytes, then arena | length + 8 bytes, then arena |

`LIKE 'CVE-200%'` is the headline. The optimizer already lowers it to `_STARTS_WITH`, and
the 7-byte affix fits, so no long value's arena bytes are read.

**Full `ORDER BY` can gain on some columns.** The radix sort keys on 8 string bytes, but
collection (`sort.hpp`) keeps only a pointer and length per row, so building the key reads
the arena for every long value. The key starts after the column's common lead-in
(`string_key_skip`), which decides what the slot can supply:

| Common lead-in | Key bytes | From the slot |
|---|---|---|
| none, or under 4 bytes (`Title`, `description`) | 0–7 | **all of it**: no arena read to build the key |
| 4 bytes (`cve_id`) | 4–11 | half; the rest needs the arena |
| 8 bytes or more (`URL`) | 8 onwards | none |

It must not replace the skipped key: for `cve_id`, bytes 4–11 (`2021-442`) separate rows far
better than bytes 0–7 (`CVE-2021`). So it applies only when the skip is 0. Collection would
carry the 8-byte prefix per row, and rows that tie on it still need the arena.

Readers that do **not** gain:

- **`GROUP BY` string `MIN`/`MAX`.** `GBStrExt` already keeps its own 8-byte prefix.
- **`GROUP BY`, `JOIN`, `DISTINCT`.** They use E39 128-bit ids, not the slot prefix.
- **`ILIKE`.** The case-insensitive path is unchanged in this spec.
- **Dictionary columns** gain little: the test already runs once per distinct value.

## 4. Encoding

`hash32` is renamed `prefix2` and holds string bytes 4–7 as a big-endian `uint32`, the same
way `prefix` holds bytes 0–3. `prefix` does not move, so every current reader stays right.

```c
// First 8 bytes, zero-padded, as a number that orders the way the bytes do.
static inline uint64_t str_prefix8(const DrakenStringSlot* s) {
    if (!str_is_inline(s))
        return ((uint64_t)s->ext.prefix << 32) | s->ext.prefix2;
    uint64_t raw;
    memcpy(&raw, s->inl.data, 8);          // zero-padded by str_init_inline
    return __builtin_bswap64(raw);         // little-endian hosts, as elsewhere
}
```

Rules:

- **Order.** Different `str_prefix8` values give the byte order of the strings. Equal values
  decide nothing, because of zero padding (`ab` and `ab\0`) and longer tails, so
  `str_compare` falls through to its existing byte compare.
- **Equality.** Two long slots with equal length and unequal `prefix2` differ. Equal ones
  still need the byte compare. `raw.hi` still cannot be compared whole for long slots: it
  contains the arena offset.
- **Starts-with**, affix of `K` bytes on a value of at least `K` bytes: for `K <= 8`, compare
  the top `K` bytes of `str_prefix8`; that is the whole answer. For `K > 8`, reject on all 8,
  then compare bytes. `K = 0` always matches and is handled first, since a 64-bit shift by
  64 is undefined.
- **Zero is a real value.** Bytes 4–7 may be `\0\0\0\0`. `prefix2 == 0` never means
  "not filled in", so there is no way to detect a slot that was never filled. §5 exists
  because of this.

## 5. Every writer must fill it

An unfilled `prefix2` is a silent wrong answer: `str_compare` misorders and `str_eq_slots`
rejects equal strings. The field needs every producer converted before any reader uses it.

**Build from bytes.** All such sites found go through `str_init_extern` or
`draken_build_string_slot` in `string_slot.h`, so one change covers them. Both already
require the source bytes to be readable, and a long value has at least 13.

**Copy a slot.** These carry the third word across already, some by whole-slot copy or
`str_clone_with_offset`, others field by field:

- `draken/draken_native.cpp:788`
- `draken/morsels/cxx_morsel_ops.cpp:788` and `:796`
- `draken/ops/string_gather.h:284`, `:544`, `:726` and `:986`

The rename makes each field-by-field site fail to compile until it is visited.

**Substring results that borrow an arena** (`TRIM`, `SUBSTRING`, regex extract) call
`str_init_extern` on the substring's own bytes, so they are right as they stand.

**Elided payloads** (length-only columns). `build_direct_string_plain` in `io_pipeline.hpp`
builds the slot from real bytes and drops only the arena copy, so `prefix2` is right there.
`skene/tests/build_vectors.h` writes zeros for elided slots and needs updating.

**Read from a file.** Only `skene` stores slots; see §6.

## 6. `skene` files and spill

`skene` stores the slot as four `uint32` lanes. Lane 2 is this field, and existing v3 files
hold 0 there for every long value. Reading one unchanged would break §5.

| Option | What it means | Cost |
|---|---|---|
| **S1. Refill on read (recommended)** | The reader sets `prefix2` from the arena for each long slot. The writer keeps writing 0 for long slots. No version change. | One 4-byte arena read per long slot on load |
| **S2. Format v4** | The writer stores the real bytes; the v3 reader refills. | Version bump; v2 leaves the read window; lane 2 stops collapsing to 8 bytes; v3 mirrors need migrating to benefit |

S1 leaves files, sizes and the read window alone. The refill goes in `build_string_data`
(`skene/src/chunk_decode.cpp`), **after** the loop that checks each slot's arena range, so a
malformed offset is rejected before it is followed. The v2 and v3 readers share that function.

Two consequences of S1:

- **The writer must zero the lane explicitly.** `writer.cpp` copies slot words verbatim, so
  today's code would start writing real bytes into v3 files.
- **A length-only read cannot refill**, because it never loads the arena; nor can a file or
  spill written from a column whose payloads were already elided. There `prefix2` stays 0.
  That is safe only while nothing but the length is read from such a column, which is what
  `LengthOnlyColumnStrategy` proves today. §9 would change that.

Spill files use the same writer and reader, so they get the same treatment.

## 7. Tests and measurement

### 7.1 Tests

- **Helpers:** `str_prefix8` order against `memcmp` for every pair from a set covering
  lengths 0–20, shared leads of 0–12 bytes, embedded and trailing `\0`, and bytes ≥ 0x80.
- **Boundaries:** differences at bytes 3, 4, 7 and 8; lengths 12 and 13; short against long.
- **Operators:** `=`, `<>`, all four ranges, `BETWEEN`, `STARTS_WITH` with affixes of 0–16
  bytes, `MIN`/`MAX`, and `ORDER BY … LIMIT`, in dense, dictionary and constant shapes, with
  NULLs, against a Python oracle.
- **Every producer:** for each reader (Parquet, CSV, JSONL, Avro, ORC, Vortex, `skene`,
  Postgres) and each gather, concat, slice and spill path, check that a long slot's
  `prefix2` equals its string's bytes 4–7. `_slot_fields` already exposes the word. This is
  the test that guards §5.
- **`skene`:** an existing v3 file reads back with the field filled, and a file written after
  the change still has 0 in lane 2 for long values.

### 7.2 Timings

A/B, arms interleaved, on ARM and x86, with short runs.

| Query | Column | Expected |
|---|---|---|
| `LIKE 'CVE-200%'` (matches 10.9% of rows) | `cve_id` | faster |
| `>= 'CVE-2021' AND < 'CVE-2022'` | `cve_id` | faster |
| `= 'CVE-2021-44228'` | `cve_id` | faster or flat |
| `ORDER BY cve_id DESC LIMIT 10` | `cve_id` | faster or flat |
| `LIKE 'https://…%'` with an affix over 8 bytes | `URL` | flat |
| full `ORDER BY` | `description` | faster or flat |
| full `ORDER BY` | `cve_id`, `URL` | flat |
| ClickBench | all | flat |
| Load a string-heavy `skene` file, and a spilling query | — | flat; this is the refill cost |

NVD is only 367k rows. Repeat the table to reach a measurable size, and confirm that the
column arrives dense and that the scan has not already answered the filter by pruning. If it
has, the kernel is not what is being timed.

Build all the readers, then take them out one at a time:

- **Fill only, no readers:** the cost every string column pays.
- **Without `STARTS_WITH`**, **without `str_compare` and top-N**, **without equality**,
  **without the full-sort key**.

A reader that does not pay for itself is deleted. If `STARTS_WITH` and ranges on `cve_id`
show no gain, or fill-only shows a cost on ClickBench that they do not justify, the whole
change is dropped and the field stays dead.

## 8. Decisions for the architect

1. **Spend the bytes on this?** They can be used once. The strongest rival is a buffer
   number, which would let one vector point into several arenas (§10). Recommended: yes,
   if §7.2 holds up.
2. **`skene`: S1 or S2?** Recommended: S1.
3. **Prefix-only decode (§9): in or out?** Recommended: out, as its own spec.

## 9. Follow-on, not in this spec: prefix-only decode

`length_only_columns.py` already describes this extension: if every use of a column needs
only its first `K` bytes, the scan need not copy the payload. With 8 bytes in the slot, a
column used only by `LIKE 'CVE-200%'` could be decoded with no arena at all. That saves the
copy, not only the compare, so it may be worth more than the rest of this spec.

It needs a second annotation in the optimizer, a kernel path proven never to touch the
arena, and, for `skene`, S2 or an arena read.

## 10. Alternatives

| Use of the 4 bytes | Why not |
|---|---|
| Last 4 bytes | Far better than E40 for `=` on `cve_id` (length + 4 + last 4: 0.005%), but does nothing for ranges, ordering or `LIKE 'x%'`. No gain for `=` on ClickBench `URL` |
| Hash of the first 32 bytes, or of the first and last 16 | Same limits as the suffix, and costs more to build. E37 removed the full-string hash because its reject added little after length + 4 |
| Buffer number (several arenas per vector) | Avoids copies in concat, full sort output and joins. Changes the arena struct, every `str_data` caller, spill and lifetime rules. Single-source kernels can already borrow (`docs/STRING_ARENA_BORROW_DESIGN.md`) |
| 64-bit arena offset | Removes the 4 GB cap per vector; the write path already splits batches below it |
| Store the prefix as raw bytes, like short slots | Lets `str_prefix8` drop its branch, but changes the existing `prefix` field and `skene` lane 1 as well |

## 11. Work

1. `string_slot.h`: rename the field, fill it in `str_init_extern`, add `str_prefix8`; update
   `buffers.pxd` and the copy sites in §5.
2. `skene`: refill on read, zero on write; update `FORMAT.md`, `format.h` and the test vectors.
3. The producer test in §7.1. **No reader changes before this passes.**
4. Readers: `str_compare`, the three equality helpers, `TopNCut`, `fk_affix`, and the
   full-sort key when its skip is 0.
5. Measure (§7.2), and delete whatever does not pay.
6. Correct the comments that still call `hash32` live: `string_compare.h`,
   `_vector_bridge.h`, `draken_native.cpp` and `06_value_encoding.md`.

This is mostly header changes, which `make c` can miss, so rebuild the affected extensions
and check their timestamps. `make q`, `make dt`, `make st` and `make rt` while working;
`make slt` and `make ci` for sign-off.
