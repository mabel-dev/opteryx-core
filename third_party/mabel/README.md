# Mabel — Hash Container Library

Hash containers used by the Opteryx query engine. All containers operate on
`uint64_t` keys (pre-hashed by the engine) and are designed for batch columnar
workloads, not general-purpose use.

Six concrete types across three families. Equality is 64-bit hash identity
everywhere: no key bytes are stored or compared.

| Type | Header | Values | Capacity | Used by |
|------|--------|--------|----------|---------|
| `ParviMap` | `parvi/parvi.hpp` | int64 payload | 64 slots, fixed | GROUP BY front map |
| `ParviSet` | `parvi/parvi.hpp` | — | 64 slots, fixed | DISTINCT front set |
| `MediusMap<N>` | `medius/medius.hpp` | int64 payload | N slots, fixed | GROUP BY middle tier |
| `CarcharIndex` | `carchar/carchar_index.hpp` | int64 payload | Doubling | GROUP BY, merge |
| `CarcharSet` | `carchar/carchar_set.hpp` | — | Doubling | DISTINCT, COUNT DISTINCT |
| `CarcharJoinIndex` | `carchar/carchar_join_index.hpp` | row list | Doubling | ASOF join only |

The GROUP BY ladder is Parvi → Medius → Carchar. Each bounded tier reports
"full" instead of growing, and the caller promotes it into the next one with
`drain_into`, keeping the group ids it already handed out.

All three types take the key width as a template parameter (`uint64_t` or the
128-bit `KeyId128`).

---

## Carchar

Swiss-table-style open addressing. Each slot has a 1-byte control value: `0x80`
for empty, or the top 7 bits of the key as a tag (`key >> 57`). Tags never have
the high bit set, so a tag can never read as empty.

Capacity is a power of two (minimum 16); the home slot is the key's low bits.
Probing compares 16 control bytes at once (8 on the scalar path) against the
tag, then confirms the full key. The ISA variant (AVX2, NEON, RVV, scalar) is
fixed at compile time and called by name (`probe_find_slot_direct`), so the tag
compare inlines into the caller's row loop. There is no runtime dispatch.

The load factor is 0.80 for every Carchar type. The table doubles when it
passes it. The new storage is allocated before the old one is released, so a
failed allocation leaves the table intact.

**`CarcharIndex`** — maps a key to an `int64_t` payload (a group id). The key
and payload share one 16-byte slot, so a hit is one random access (merged
2026-08-14: −5.8% on a 17.6M-group aggregate).

**`CarcharSet`** — the same table without the payload. `mark_new` probes a block
of keys in two phases (issue the first-probe loads, then consume them), which
measured −13% on ClickBench Q08 at the grouped-merge sites.

**`CarcharJoinIndex`** — a `CarcharIndex` plus per-key row lists (two inline,
then a heap overflow vector). Only the ASOF join uses it, because ASOF reads
`items()` and `rows_from_payload()`. Every other join uses the CSR in
`src/cpp/engine/native_join2.hpp`.

### Design notes
- No deletion and no tombstones. GROUP BY empties a table by `clear()`, which
  resets the control bytes and keeps the capacity.
- Slots are left uninitialised; the control byte alone says whether a slot is
  live.
- The sink never pre-sizes these tables from an NDV estimate. Doubling from a
  small table keeps the working set in L2 until the data actually needs more.
- No software prefetch. It was measured neutral on M5 and i5 and removed.

---

## Medius

Fixed-capacity middle tier: a power-of-two number of slots (at least 64), no
heap, no resize. It reuses Carchar's probe (`probe_find_slot_direct<2>`) over a
merged `{hash, payload}` slot array. `find_or_insert_id` returns `kFull` at 80%
load, before the insert, so the caller promotes a still-valid table into the
`CarcharIndex`.

The sink keeps one Medius per partition (64 partitions per worker). The slot
count is set where `GBPartitionT` declares it in
`src/cpp/engine/native_group_sinks.hpp`.

---

## Parvi

Fixed-capacity inline map/set: 64 slots arranged as 4 groups of 16. Hash bits
53–54 select the group, and every lookup is one 16-byte compare within that
group. There is no probe loop and no spill to a neighbouring group. All storage
is inline: control bytes, full 64-bit hashes, and (map only) payloads, as three
separate arrays.

Overflow fires when the key's *group* is full, not when all 64 slots are. The
measured effective capacity before the first overflow is ~40–56 distinct keys
(p5 = 40). Promotion decisions must key off the overflow signal, never off
`full()`.

The scalar fallback gathers the match bits with a SWAR multiply instead of a
loop:

```
mask = ((bits & 0x8080808080808080) * 0x8040201008040201) >> 56
```

---

## Selection logic (engine-side)

`GroupBySink`, per partition (`src/cpp/engine/native_group_sinks.hpp`):

```
Parvi   ← armed when the planner's NDV estimate is <= 64 (kGBParviGateNDV)
Medius  ← armed unless the planner's NDV estimate is > 65,536 (kGBMidSkipNDV)
Carchar ← always present; everything promotes into it
```

When Parvi promotes, Medius is retired too, so a key can never get a second
group id. Once any partition of a worker outgrows its Medius, that worker
stops re-arming Medius after its next flush.

`DistinctSink`, per worker:

```
ParviSet   ← planner's NDV estimate <= 16 (kDistinctParviGateNDV)
CarcharSet ← everything else, and the promote target
```

Promotion is one-way and counted in the GROUP BY telemetry (`parvi_promotes`,
`mid_promotes`).
