#pragma once
// src/cpp/engine/native_group_sinks.hpp — the engine's general aggregation and
// dedup breakers: UngroupedAggSink (COUNT(*)/COUNT/SUM/AVG/MIN/MAX/STDDEV/
// STDDEV_SAMP/VAR_POP/VAR_SAMP/MEDIAN, any mix), GroupBySink (multi-key,
// string keys, NULL-key groups), DistinctSink.
//
// Semantics (SQL, not demo shortcuts):
//   - COUNT(*) counts rows; COUNT(col) counts non-NULL values.
//   - SUM over integer-family/DECIMAL operands accumulates EXACT int64 (never a
//     double round-trip); float operands accumulate double. SUM/AVG/MIN/MAX over
//     zero valid values is NULL. AVG is FLOAT64.
//   - STDDEV (== STDDEV_POP) is POPULATION stddev (N denominator); STDDEV_SAMP
//     is SAMPLE stddev (N-1 denominator, Bessel's correction); VAR_POP/VAR_SAMP
//     are their pre-sqrt variances. All four are always FLOAT64, accumulated
//     from the SAME Σx/Σx²/count lanes (agg2_update_stddev — no exactness
//     requirement, unlike SUM/AVG — always double regardless of int or float
//     operand); only the finalize formula (emit_lane_column) differs. The N-1
//     forms are undefined below 2 valid rows and emit NULL, matching DuckDB/the
//     SQL standard — the N forms are instead defined (0) at exactly 1 valid row.
//     DECIMAL operands are rejected on all four (CAST to DOUBLE first): reading
//     the unscaled raw integer as a double would silently compute the wrong
//     numbers' variance.
//   - MEDIAN and PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY x [DESC]) are one
//     exact-quantile aggregate (AggFn::Quantile; MEDIAN is p = 0.5). It buffers
//     every non-null value per group (QuantileState — see _agg_kernels.hpp),
//     bounded by a global byte budget across all groups (256MB, escalating on
//     measured demand to 2GB; fails loud past it: use APPROX_PERCENTILE for
//     larger inputs), and selects via std::nth_element at finalize with linear
//     interpolation. Quantile specs over the same column share ONE buffer (see
//     AggSpec2::quantile_owner). Always FLOAT64, numeric-only (unlike
//     STDDEV/SUM/AVG — no BOOL/DATE32/TIMESTAMP64/TIME32/TIME64/DECIMAL; see
//     median_operand_supported for why). NaN participates as a value ranked
//     above everything else, per draken's total order.
//   - MIN/MAX compare via the same normalized order keys the sort uses
//     (native_sort.hpp): NULLs skipped, NaN highest, -0.0 == +0.0; the OUTPUT is
//     the raw value at the operand's own type/width, logical descriptor carried.
//   - GROUP BY keys: any fixed-width type (raw-byte equality — draken canonicalizes
//     -0.0/NaN at storage) or strings (byte equality). A NULL key is a real group.
//   - DISTINCT dedups on serialized row keys, keeps FIRST-SEEN rows, emits them
//     via the engine's one row gather.
//
// Per-worker state is lock-free; combine merges under one mutex per worker;
// finalize materializes into a MorselBuffer. Anything outside scope sets ErrCtx —
// fail loud, never a silent wrong answer.

#include <algorithm>
#include "core/host_cpus.h"  // draken_host_cpus: the one host CPU count
#include <array>
#include <atomic>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <chrono>
#include <bit>
#include <deque>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <ankerl/unordered_dense.h>

#include "core/tracked_allocator.h"   // draken::tracked_vector — partition arrays charged to the memory account
#include "gb_block_store.hpp"   // GBSegVec / GBSegArray / GBArena — per-group storage (R1)
#include "core/kmv_sketch.h"    // draken::KmvSketch — the sink's runtime group-count estimate (R4)

#include "fork_join.hpp"   // fork_join — exception-safe fan-out
#include "operator.hpp"
#include "pipeline_buffers.hpp"
#include "groupby_tel.hpp"       // diagnostic hash/probe/apply phase timing (GroupBySink::sink)
#include "native_sort.hpp"       // sort_num_key, sort_row_valid, sort_type_is_string,
                                 // string_arena_of, gather_elem_size, gather_rows,
                                 // make canonical string blocks
#include "core/string_slot.h"
#include "core/type_width.h"  // draken_is_string_family — the E39 key-width check
#include "core/vector_owner.h"
#include "core/vector_alloc.h"  // draken_identity_sel — the shared global identity permutation
#include "logical_type.h"        // LogicalType definition (owner only forward-declares it)
#include "morsels/cxx_hash.h"    // cxx_hash_c — draken owns the key hash (DISTINCT/GROUP BY)
#include "morsels/cxx_morsel_c.h"  // cxx_slice_c — HAVING copies its survivors out
#include "carchar_set.hpp"       // opteryx::carchar::CarcharSet — hash-identity dedup set
#include "carchar_index.hpp"     // opteryx::carchar::CarcharIndex — hash → group-id
#include "native_cidr_emit.hpp"  // CIDR_AGG: Roaring32 address sets + minimal-cover emit
#include "medius.hpp"            // opteryx::medius::MediusMap — bounded middle tier
#include "parvi.hpp"             // opteryx::parvi::ParviMap — 64-slot low-card front map
#include "native_key_hash.hpp"     // compute_row_hashes — draken owns the key hash
#include "ops/exact_sum.h"       // draken::ops::exact_sum — ungrouped integer SUM/AVG per morsel
#include "ops/float_ops.h"       // draken::ops::f64_sum/f32_sum — ungrouped float SUM/AVG per morsel
#include "ops/hash.h"            // draken_min/draken_max — ungrouped integer MIN/MAX per morsel
#include "_agg_kernels.hpp"      // opteryx::ungrouped::QuantileState — MEDIAN's per-group
                                 // value buffer, and the global byte budget that bounds it
#include "hllpp.h"               // HllppSketch — APPROX_COUNT_DISTINCT, global namespace
#include "tdigest.h"             // td_histogram_t — APPROX_PERCENTILE, C API (third_party/tdigest-c)

// STRESS BUILD (test-only, never a release build): OPTERYX_GB_STRESS=1 shrinks the
// flush window, the merge leaf and the raw-mode switch so the ordinary test suites
// drive every flush / raw-mode / radix-merge path on small data. The 2026-09-25
// forced stress build is what caught a ROLLUP subtotal split by raw mode.
#ifndef OPTERYX_GB_STRESS
#define OPTERYX_GB_STRESS 0
#endif

namespace opteryx::engine {

// ---- GROUP BY per-group key store ------------------------------------------
// Row-store stride for one GROUP BY key value. BOOL and the string family are
// resolved here (their stride differs from draken's raw vector width); everything
// else delegates to draken_type_itemsize so this can't drift from
// gather_elem_size/concat_fixed_itemsize. `lt` is the column's logical descriptor:
// only VECTOR_FP16 reads it (stride = dimension × 2), every other type ignores it.
//
// A restricted type set is CORRECT here, unlike for a carried payload: a GROUP BY
// key must hash and compare, so eligibility is checked separately by
// sort_key_type_supported (see capture()). This machinery served the join's build
// payload until the join stopped copying values (native_join2.hpp retains its
// columns and emits via gather_rows) — GROUP BY is now its only consumer.
inline size_t gb_key_elem_size(DrakenType t, const LogicalType* lt) {
    if (t == DRAKEN_BOOL) return 1;
    if (draken_type_is_string_storage(t)) return sizeof(DrakenStringSlot);
    return draken_type_itemsize(t, lt);
}

// (join_key_type_supported / join_read_key removed — the key is now hashed by
// draken via cxx_hash_c; nullness is read from the key column, and equality is
// 64-bit hash identity. draken hashes any supported key type, so there is no
// integer-only gate here anymore.)

// Arena-backed storage, i.e. "this row-store slot is a DrakenStringSlot and its
// long-form bytes need rebasing on every hop". A payload column is only being
// CARRIED, never compared, so this is the storage predicate (VARIANT included) —
// not sort_type_is_string, which answers the narrower "has a defined collation".
inline bool gb_key_is_string(DrakenType t) {
    return draken_type_is_string_storage(t);
}

inline bool gb_key_is_bool(DrakenType t) {
    return t == DRAKEN_BOOL;
}

// Read the bit for physical element `phys` out of a bit-packed BOOL vector.
inline uint8_t gb_read_bool_bit(const DrakenVector& v, uint32_t phys) {
    const uint8_t* d = static_cast<const uint8_t*>(v.data);
    return static_cast<uint8_t>((d[phys >> 3] >> (phys & 7)) & 1u);
}

// Allocate a zeroed bit-packed BOOL data buffer for `n` elements.
inline uint8_t* gb_alloc_bool_bits(uint32_t n) {
    size_t nbytes = (static_cast<size_t>(n) + 7u) / 8u;
    if (nbytes == 0) nbytes = 1;
    uint8_t* bits = static_cast<uint8_t*>(draken_malloc(nbytes));
    std::memset(bits, 0, nbytes);
    return bits;
}

// One materialized payload column: `raw` holds `elem_size` bytes per row,
// densely packed in row-store order (NOT the original morsel's own row
// order — rows are appended as build morsels stream in).
//
// Storage is gb_block_store.hpp's (R1, docs/GROUPBY_REDESIGN_2026_10_12.md): `raw` is
// a segmented array (rows never move once written, segments recycled through the
// block pool) and `arena` a chunked arena whose offsets are stable for its life — the
// 16-byte string slot's arena_offset addresses it directly.
//
// `validity` mirrors the DrakenVector convention (1 bit/row, 1 = valid, bit
// index == row-store row index) but is LAZY: as long as every row appended
// so far is valid it stays empty ("empty = all valid"), matching a NULL
// DrakenVector::validity. The first NULL payload value seen allocates it,
// backfilling every prior row as valid — so the common NOT-NULL case pays
// zero bitmap cost.
struct GroupKeyColumn {
    DrakenType type = DRAKEN_INT64;
    size_t elem_size = 0;
    const LogicalType* logical = nullptr;  // borrowed; carried to output columns
    GBSegArray<0> raw;                     // elem_size bytes/row (slots for strings)
    GBArena arena;                         // strings only: long-string bytes
    draken::tracked_vector<uint8_t> validity;  // lazy — see comment above

    // Type the column. The store's row stride is the key's width.
    void set_type(DrakenType t, size_t es, const LogicalType* lt) {
        type = t;
        elem_size = es;
        logical = lt;
        raw.set_stride(es);
    }

    size_t row_count() const { return raw.size(); }

    // Record row-store row `row`'s null-ness. A no-op while every row so far
    // has been valid (the lazy "empty = all valid" state).
    void note_null(size_t row, bool is_null) {
        if (validity.empty() && !is_null) return;
        size_t nbytes = (row / 8) + 1;
        if (validity.size() < nbytes) validity.resize(nbytes, 0xFF);
        if (is_null) validity[row >> 3] &= static_cast<uint8_t>(~(1u << (row & 7)));
        else validity[row >> 3] |= static_cast<uint8_t>(1u << (row & 7));
    }

    bool row_is_null(size_t r) const {
        return !validity.empty() && !((validity[r >> 3] >> (r & 7)) & 1u);
    }

    // One fixed-width key value. (A width-specialised store measured no better
    // than this one memcpy, 2026-10-06 — don't re-add it without a new A/B.)
    inline void put_fixed(const uint8_t* src) {
        std::memcpy(raw.append(), src, elem_size);
    }

    inline void put_slot(const DrakenStringSlot& s) {
        std::memcpy(raw.append(), &s, sizeof(DrakenStringSlot));
    }

    // A NULL row's slot is zero bytes (emit re-zeroes NULL slots regardless).
    inline void put_null() { std::memset(raw.append(), 0, elem_size); }

    // Copy a long string's bytes into this column's arena and point `out` (a clone of
    // `slot`) at them. A slot addresses its bytes with a 32-bit offset, so a store
    // whose long strings pass 4 GB fails loud — it used to wrap the offset silently.
    inline bool put_long(const DrakenStringSlot* slot, const uint8_t* bytes,
                         DrakenStringSlot& out, ErrCtx& err) {
        const uint32_t slen = str_length(slot);
        const uint64_t off = arena.put(bytes, slen);
        if (off + slen > UINT32_MAX) {
            err.code = 1;
            err.msg = "GROUP BY key store: one partition's long-string key bytes exceed the "
                      "4 GB a string slot can address — fail loud, never a wrapped offset";
            return false;
        }
        str_clone_with_offset(&out, slot, static_cast<uint32_t>(off));
        return true;
    }

    void append_row(const DrakenVector& v, uint32_t row, ErrCtx& err, const char*) {
        size_t out_row = row_count();
        bool is_null = v.validity != nullptr
            && !((v.validity[row >> 3] >> (row & 7)) & 1u);
        uint32_t phys = v.selection[row];
        if (gb_key_is_bool(type)) {
            // Bit-packed on the way in, one unpacked 0/1 byte per row in the store.
            *raw.append() = is_null ? 0 : gb_read_bool_bit(v, phys);
            note_null(out_row, is_null);
            return;
        }
        if (is_null) {
            put_null();
            note_null(out_row, true);
            return;
        }
        if (gb_key_is_string(type)) {
            // CANONICAL layout (buffers.h): a string vector's `data` points at a
            // DrakenStringArena STRUCT — slots and arena resolve through it.
            const auto* sa = static_cast<const DrakenStringArena*>(v.data);
            const DrakenStringSlot* slot = &sa->slots[phys];
            DrakenStringSlot rebased;
            if (str_is_inline(slot)) {
                rebased = *slot;
            } else if (!put_long(slot, str_data(slot, sa->arena), rebased, err)) {
                return;
            }
            put_slot(rebased);
        } else {
            put_fixed(static_cast<const uint8_t*>(v.data) + static_cast<size_t>(phys) * elem_size);
        }
        note_null(out_row, false);
    }

    // Append row `r` of another GroupKeyColumn (same type) to this one, rebasing
    // a long-string slot into this column's arena. Used to merge per-group key
    // stores across worker partitions (GROUP BY).
    void append_from(const GroupKeyColumn& src, size_t r, ErrCtx& err) {
        size_t out_row = row_count();
        bool is_null = src.row_is_null(r);
        if (gb_key_is_bool(type)) {
            *raw.append() = is_null ? 0 : *src.raw.at(r);
            note_null(out_row, is_null);
            return;
        }
        if (is_null) {
            put_null();
            note_null(out_row, true);
            return;
        }
        if (gb_key_is_string(type)) {
            const auto* slot = reinterpret_cast<const DrakenStringSlot*>(src.raw.at(r));
            DrakenStringSlot rebased;
            if (str_is_inline(slot)) {
                rebased = *slot;
            } else if (!put_long(slot, src.arena.resolve(slot->ext.arena_offset), rebased, err)) {
                return;
            }
            put_slot(rebased);
        } else {
            put_fixed(src.raw.at(r));
        }
        note_null(out_row, false);
    }
};

// RAII wrapper over td_histogram_t* (third_party/tdigest-c — a plain C API, no
// C++ lifecycle of its own). Default-constructs a fresh digest so
// std::vector<TDigestPtr>::resize(n) "just works" for per-group growth, same
// as QuantileState's resize contract.
struct TDigestPtr {
    td_histogram_t* h = nullptr;
    TDigestPtr() : h(td_new(100.0)) {}
    ~TDigestPtr() { if (h) td_free(h); }
    TDigestPtr(const TDigestPtr&) = delete;
    TDigestPtr& operator=(const TDigestPtr&) = delete;
    TDigestPtr(TDigestPtr&& o) noexcept : h(o.h) { o.h = nullptr; }
    TDigestPtr& operator=(TDigestPtr&& o) noexcept {
        if (this != &o) { if (h) td_free(h); h = o.h; o.h = nullptr; }
        return *this;
    }
};

// ---- aggregate spec + accumulator --------------------------------------------------

enum class AggFn : uint8_t {
    CountStar = 0, Count = 1, Sum = 2, Avg = 3, Min = 4, Max = 5,
    CountDistinct = 6,   // COUNT(DISTINCT col): dedup on serialized value bytes
    ArrayAgg = 7,        // ARRAY_AGG(col): one ARRAY per group; GROUP BY only
    Stddev = 8,          // STDDEV(col): population stddev (N denominator), always DOUBLE
    Quantile = 9,        // exact quantile via QuantileState (std::nth_element): MEDIAN(col)
                         // (p = 0.5) and PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY col
                         // [DESC]). p is AggSpec2::percentile, the direction
                         // AggSpec2::quantile_descending.
    AnyValue = 10,       // ANY_VALUE(col): any real non-null value — implemented by
                         // reusing the MIN machinery unchanged (always the minimum is
                         // A valid ANY_VALUE answer per SQL's contract — "unspecified
                         // which one" — see gb_kind_of / the two ternaries below).
                         // tests/operators/test_grouped_any_value.py's own docstring
                         // confirms callers must not depend on which value comes back.
    ApproxCountDistinct = 11,  // APPROX_COUNT_DISTINCT(col): HyperLogLog++ sketch
                               // (HllppSketch, src/cpp/hllpp.h) — same draken row
                               // hash CountDistinct uses (compute_row_hashes), fed
                               // into a sketch instead of an exact dedup set.
    ApproxPercentile = 12,     // APPROX_PERCENTILE(col, p): t-digest sketch
                               // (td_histogram_t, third_party/tdigest-c) — MEDIAN's
                               // approximate sibling. `p` is AggSpec2::percentile,
                               // a query-time constant, not a second operand column.
    Corr = 13,                 // CORR(x, y): Pearson correlation — the only
                               // aggregate with a SECOND operand COLUMN
                               // (AggSpec2::col_idx2). Rows where either operand
                               // is NULL are skipped (SQL's pairwise contract).
                               // Always DOUBLE; NULL when undefined (no pairs, or
                               // zero variance in either operand).
    CidrAgg = 14,              // CIDR_AGG(ip): the minimal list of CIDR blocks
                               // covering exactly the addresses seen, as
                               // ARRAY<VARCHAR>. Collects into a Roaring bitmap
                               // (native_roaring32.hpp), which dedups on insert,
                               // so its state grows with DISTINCT addresses
                               // rather than rows. Operand must be UINT32
                               // carrying LogicalKind::IPV4 — see
                               // cidr_operand_supported.
    StddevSamp = 15,           // STDDEV_SAMP(col): sample stddev (N-1 denominator,
                               // Bessel's correction). Shares STDDEV's accumulation
                               // (agg2_update_stddev/agg2_merge — Σx, Σx², count);
                               // only the finalize divisor differs. NULL for a
                               // group with fewer than 2 valid rows (N-1 == 0 is
                               // undefined, matching DuckDB/the SQL standard) —
                               // STDDEV_POP/STDDEV is instead defined for N==1
                               // (variance 0). STDDEV_POP is a pure alias for
                               // AggFn::Stddev, not a separate value here.
    VarPop = 16,               // VAR_POP(col): population variance — STDDEV's
                               // finalize formula minus the final sqrt. Same
                               // accumulation and NULL rule as STDDEV (only
                               // NULL when zero valid rows).
    VarSamp = 17,              // VAR_SAMP(col): sample variance — STDDEV_SAMP's
                               // finalize formula minus the final sqrt. Same
                               // accumulation and NULL rule as STDDEV_SAMP
                               // (NULL below 2 valid rows).
};

// AggSpec2.col_idx sentinels — named so a bare -1/-2 is never left for a future
// reader to decode. Both are negative (never a real column index, which is
// always >= 0), but each names a DIFFERENT "no single operand column" case —
// disambiguated together with `fn`, never by value alone.
constexpr int kAggNoOperand = -1;   // CountStar: no operand column
constexpr int kAggWholeRow  = -2;   // CountDistinct: dedup over EVERY column in
                                     // the stream (COUNT(DISTINCT *))
constexpr int kMinMaxUnpaired  = -1;   // AggSpec2::minmax_partner: an ordinary MIN/MAX
constexpr int kMinMaxPairOwner = -2;   // AggSpec2::minmax_partner: owns the pair's record
constexpr int kQuantileOwnsBuffer = -1;   // AggSpec2::quantile_owner: buffers its own

struct AggSpec2 {
    AggFn fn;
    int col_idx;        // operand column; kAggNoOperand for CountStar,
                         // kAggWholeRow for whole-row CountDistinct
    int col_idx2 = kAggNoOperand;   // Corr's second operand column (y);
                                    // kAggNoOperand for every other fn
    std::string name;   // output column identity
    // ARRAY_AGG modifiers — ignored by every other fn. DISTINCT/ORDER BY/LIMIT
    // all apply at finalize, AFTER the per-partition lists are merged: a worker
    // sees an arbitrary row subset, so ordering or truncating locally would give
    // a different answer than the serial plan.
    bool    aa_distinct   = false;
    bool    aa_ordered    = false;
    bool    aa_descending = false;
    int64_t aa_limit      = -1;     // < 0 == no LIMIT
    // No per-group element cap: retained memory is bounded by the GLOBAL byte
    // budget (kArrayAggBudgetBytes, below), the same guard shape MEDIAN uses.
    // A per-group count bounded nothing — the group count is unbounded — while
    // refusing ordinary group sizes.
    // The quantile p of APPROX_PERCENTILE and Quantile (MEDIAN passes 0.5) — a
    // query-time constant in [0, 1], validated at plan time (compiler.py) and again
    // at capture (quantile_spec_check). Ignored by every other fn.
    double  percentile = 0.5;
    // Quantile only: WITHIN GROUP (ORDER BY col DESC) — rank from the top.
    bool    quantile_descending = false;
    // Quantile only: the buffer this spec reads. kQuantileOwnsBuffer (-1) means the
    // spec buffers its own operand; otherwise it is the index of an EARLIER Quantile
    // spec over the same column (neither DISTINCT), whose buffer it reads at
    // finalize and which it never appends to. The compiler assigns it; the sinks
    // check it (quantile_spec_check) — a mis-assigned owner fails, never answers.
    int     quantile_owner = -1;
    // GROUP BY MIN + MAX over one column as one record (docs/GROUPBY_MINMAX_PAIR_DESIGN.md).
    // kMinMaxUnpaired: an ordinary spec. kMinMaxPairOwner: this spec owns the pair's
    // record. Otherwise the index of the EARLIER owner, of the opposite direction over
    // the same column, whose record this spec reads. The compiler assigns it; the sink
    // checks it (minmax_pair_check) — a mis-assigned pair fails, never answers.
    int     minmax_partner = kMinMaxUnpaired;
    // SUM/AVG/STDDEV family/MEDIAN(DISTINCT col) — see agg_fn_takes_distinct_operand.
    // The operand is deduped exactly as COUNT(DISTINCT col) dedups it (draken value
    // hash, 64-bit hash identity, NULLs excluded) and each distinct VALUE is carried
    // beside its hash, then folded into the ordinary lanes only once the per-worker
    // sets are merged: a worker's partial sum over ITS distinct values would count
    // a value twice if two workers both saw it.
    bool    distinct_operand = false;
    // E39: COUNT(DISTINCT) over a string operand or several columns (COUNT(DISTINCT *)
    // over more than one) dedups on 128-bit value ids (KeyId128), decided at plan time.
    bool    value_wide = false;
};

struct AggCell {
    // Field order matters: the SUM/AVG/COUNT hot path touches ONLY the first
    // 40 bytes (one cache line); the MIN/MAX lanes sit after so aggregations
    // without extremes never pull their lines. fsumsq is STDDEV-only (second
    // moment, Σx²) — placed next to fsum so STDDEV shares that same cache
    // line; SUM/AVG/COUNT/MIN/MAX never touch it.
    __int128 isum = 0;   // EXACT integer-domain sum (int64 family AND DECIMAL128 raws)
    double   fsum = 0.0;
    double   fsumsq = 0.0;                // STDDEV: Σ(x-K)² about fshift, always double
    int64_t  valid = 0;                  // non-NULL operand rows
    int64_t  rows = 0;                   // ALL rows — COUNT(*)
    // STDDEV family/CORR: the shift K the moments are taken about (fsum = Σ(x-K),
    // fsumsq = Σ(x-K)²) — the cell's first value. 0 for every other aggregate, which
    // makes agg2_merge's re-basing a plain add for them. See agg2_merge_moments.
    double   fshift = 0.0;
    __int128 min128 = 0, max128 = 0;   // DECIMAL128 order extremes (raw == value order)
    uint64_t min_key = 0, max_key = 0;   // normalized order keys (sort_num_key)
    int64_t  min_raw = 0, max_raw = 0;   // raw value container (widened / bit-stored)
    // CORR-only lanes (Σy, Σy², Σxy — fsum/fsumsq carry Σx/Σx²), placed after
    // the MIN/MAX lanes so every other aggregation's cache footprint is
    // untouched. `valid` counts pairs where BOTH operands are non-NULL.
    double   fsumy = 0.0, fsumyy = 0.0, fsumxy = 0.0;
    double   fshifty = 0.0;   // CORR: y's shift (fsumy = Σ(y-Ky), fsumxy = Σ(x-Kx)(y-Ky))
};

// Captured once from the first morsel a worker sees; merged into the global.
struct AggColMeta {
    DrakenType type = DRAKEN_INT64;
    const LogicalType* logical = nullptr;
    bool is_float = false;
    bool is_string = false;   // MIN/MAX over a string column (parallel string store)
    bool captured = false;
    // Corr's second operand (col_idx2) — unset for every other fn.
    DrakenType type2 = DRAKEN_INT64;
    bool is_float2 = false;
};

inline bool agg2_operand_supported(DrakenType t) {
    switch (t) {
        case DRAKEN_INT8: case DRAKEN_INT16: case DRAKEN_INT32: case DRAKEN_INT64:
        case DRAKEN_DECIMAL: case DRAKEN_DATE32: case DRAKEN_TIMESTAMP64:
        case DRAKEN_TIME32: case DRAKEN_TIME64: case DRAKEN_BOOL:
        case DRAKEN_FLOAT32: case DRAKEN_FLOAT64:
        case DRAKEN_DECIMAL128:   // SUM/AVG/COUNT only — MIN/MAX guarded at capture
        case DRAKEN_UINT8: case DRAKEN_UINT16: case DRAKEN_UINT32: case DRAKEN_UINT64:  // E33
            return true;
        default:
            return false;
    }
}

// MEDIAN is numeric-only — NOT the general agg2_operand_supported set. No
// DECIMAL/DECIMAL128 (no descale — same "never a mis-scaled answer" reasoning
// as STDDEV), and no BOOL/DATE32/TIMESTAMP64/TIME32/TIME64 either, unlike
// SUM/AVG/STDDEV which treat those as meaningful numeric domains. Widening
// this set is a design decision, not a gap to be quietly filled: MEDIAN
// returns FLOAT64, so admitting a temporal or DECIMAL operand would answer in
// a type the caller never asked for. Refuse loudly instead.
// Single source of truth for the exact-quantile budget-overflow message — every
// call site (ungrouped accumulate/merge, grouped accumulate/merge, the DISTINCT
// folds) fails loud with the exact same text, never a silent approximate
// fallback (a query author who wants approximate opts in by name via
// APPROX_PERCENTILE, the budget never silently decides for them). The limit is a
// GLOBAL byte budget across all groups (kMedianBudgetBytes, _agg_kernels.hpp),
// not a per-group value cap — an exact quantile buffers every non-null input
// value, so total memory is what needs bounding. It names the family, because
// one buffer may serve a MEDIAN and a PERCENTILE_CONT at once.
// Names the budget, quotes no figure. A literal here is a SECOND copy of the
// limit, which a build with a different kMedianBytes silently falsifies —
// sending the reader to reason about a number nothing enforces. The variable is
// the discoverable value, and it reads the native constant so it cannot drift.
inline constexpr const char* kQuantileCapExceededMsg =
    "MEDIAN/PERCENTILE_CONT — buffered values exceeded the memory budget (see "
    "@@median_memory_budget_bytes). Use APPROX_PERCENTILE(x, p) for an "
    "approximate percentile over large sets of values.";

// HllppSketch::register_index/rho (hllpp.cpp) read the hash's raw top/bottom
// bits directly — the standard HLL algorithm, correct ONLY if the hash has
// genuine avalanche across all 64 bits. draken's row hash (cxx_hash_c, via
// compute_row_hashes) is tuned for hash-table bucketing — collision-avoidance
// for equality, which is all COUNT(DISTINCT)'s exact dedup set needs — not
// full-bit avalanche. Confirmed empirically: APPROX_COUNT_DISTINCT fed raw
// draken hashes directly was ~25% off on a 50K-row/39K-distinct set, while
// COUNT(DISTINCT) on the identical hashes was exact. SplitMix64's finalizer
// (well-known, cheap: a few multiply-xor-shift ops) re-mixes here, not in
// draken, so every GROUP BY/JOIN/DISTINCT that relies on cxx_hash_c's actual
// tuning is untouched — only this one consumer's stricter requirement changes.
inline uint64_t hll_avalanche(uint64_t h) noexcept {
    h ^= h >> 30;
    h *= 0xbf58476d1ce4e5b9ULL;
    h ^= h >> 27;
    h *= 0x94d049bb133111ebULL;
    h ^= h >> 31;
    return h;
}

// Each row's hash for an APPROX_COUNT_DISTINCT operand: a string's Gryponyx id's `lo`, any
// other type's draken row hash. Gryponyx's keys are random per process, so a string
// estimate can differ slightly between processes (architect, 2026-12-30).
inline bool approx_distinct_hashes(const MorselPtr& in, size_t col, std::vector<uint64_t>& out,
                                   ErrCtx& err) {
    const DrakenVector& v = in->columns[col].view;
    if (!draken_is_string_family(v.type)) return compute_row_hashes(in, {col}, out, err);
    out.resize(v.length);
    if (draken_key_id128_view_lo(&v, out.data()) == 0) return true;
    err.code = 1;
    err.msg = "APPROX_COUNT_DISTINCT: the string operand's bytes were not materialized";
    return false;
}

inline bool median_operand_supported(DrakenType t) {
    switch (t) {
        case DRAKEN_INT8: case DRAKEN_INT16: case DRAKEN_INT32: case DRAKEN_INT64:
        case DRAKEN_FLOAT32: case DRAKEN_FLOAT64:
        case DRAKEN_UINT8: case DRAKEN_UINT16: case DRAKEN_UINT32: case DRAKEN_UINT64:
            return true;
        default:
            return false;
    }
}

// Quantile spec s, checked at capture by both sinks before a value is buffered:
// p within [0, 1] (finalize_quantile indexes by it), and a shared-buffer owner that
// really is an earlier, non-DISTINCT Quantile over the SAME column — reading any
// other buffer would be a confident answer about the wrong values.
inline bool quantile_spec_check(const std::vector<AggSpec2>& specs, size_t s, ErrCtx& err) {
    const AggSpec2& sp = specs[s];
    if (!(sp.percentile >= 0.0 && sp.percentile <= 1.0)) {
        err.code = 1;
        err.msg = "PERCENTILE_CONT percentile outside [0, 1] reached the engine — "
                  "fail loud, never an out-of-range selection";
        return false;
    }
    if (sp.quantile_owner == kQuantileOwnsBuffer) return true;
    const int o = sp.quantile_owner;
    if (o < 0 || static_cast<size_t>(o) >= s || specs[static_cast<size_t>(o)].fn != AggFn::Quantile
            || specs[static_cast<size_t>(o)].quantile_owner != kQuantileOwnsBuffer
            || specs[static_cast<size_t>(o)].col_idx != sp.col_idx
            || specs[static_cast<size_t>(o)].distinct_operand || sp.distinct_operand) {
        err.code = 1;
        err.msg = "exact-quantile spec names a shared buffer that is not an earlier "
                  "non-DISTINCT quantile over the same column — fail loud, never a "
                  "silent wrong answer";
        return false;
    }
    return true;
}

// The types a MIN/MAX pair holds: exactly sort_num_key's integer-domain cases, whose
// order key inverts to the raw container (gb_mm_raw). Floats are not among them: the
// key canonicalises -0.0 and maps every NaN to one value.
inline bool minmax_pair_type_ok(DrakenType t) {
    switch (t) {
        case DRAKEN_INT8: case DRAKEN_INT16: case DRAKEN_INT32: case DRAKEN_INT64:
        case DRAKEN_UINT8: case DRAKEN_UINT16: case DRAKEN_UINT32: case DRAKEN_UINT64:
        case DRAKEN_DATE32: case DRAKEN_TIMESTAMP64: case DRAKEN_TIME32: case DRAKEN_TIME64:
        case DRAKEN_DECIMAL: case DRAKEN_BOOL:
            return true;
        default:
            return false;
    }
}

// sort_num_key's encoding of a raw container, and its inverse — the pair stores keys only.
inline uint64_t gb_mm_key(DrakenType t, int64_t raw) noexcept {
    switch (t) {
        case DRAKEN_UINT8: case DRAKEN_UINT16: case DRAKEN_UINT32: case DRAKEN_UINT64:
            return static_cast<uint64_t>(raw);
        default:
            return static_cast<uint64_t>(raw) ^ 0x8000000000000000ULL;
    }
}
inline int64_t gb_mm_raw(DrakenType t, uint64_t key) noexcept {
    switch (t) {
        case DRAKEN_UINT8: case DRAKEN_UINT16: case DRAKEN_UINT32: case DRAKEN_UINT64:
            return static_cast<int64_t>(key);
        default:
            return static_cast<int64_t>(key ^ 0x8000000000000000ULL);
    }
}

// MIN/MAX pair spec s (AggSpec2::minmax_partner), checked at capture once its operand
// type is known: a non-DISTINCT MIN or MAX over a pairable type, and EITHER an owner
// named by exactly one later spec, OR a spec naming an earlier owner of the opposite
// direction over the same column. Anything else reading a record would be a
// confident answer about the wrong extreme.
inline bool minmax_pair_check(const std::vector<AggSpec2>& specs, size_t s,
                              const AggColMeta& m, ErrCtx& err) {
    const AggSpec2& sp = specs[s];
    if (sp.minmax_partner == kMinMaxUnpaired) return true;
    auto bad = [&err]() {
        err.code = 1;
        err.msg = "GROUP BY MIN/MAX pair spec is not a non-DISTINCT MIN and MAX over the "
                  "same non-float fixed-width column — compiler invariant violated, fail "
                  "loud, never the wrong extreme";
        return false;
    };
    const bool is_minmax = sp.fn == AggFn::Min || sp.fn == AggFn::Max;
    if (!is_minmax || sp.distinct_operand || m.is_string || m.is_float
            || !minmax_pair_type_ok(m.type))
        return bad();
    if (sp.minmax_partner == kMinMaxPairOwner) {
        size_t partners = 0;
        for (size_t t = s + 1; t < specs.size(); ++t)
            if (specs[t].minmax_partner == static_cast<int>(s)) ++partners;
        return partners == 1 ? true : bad();
    }
    const int o = sp.minmax_partner;
    if (o < 0 || static_cast<size_t>(o) >= s) return bad();
    const AggSpec2& os = specs[static_cast<size_t>(o)];
    const bool opposite = (os.fn == AggFn::Min && sp.fn == AggFn::Max)
                          || (os.fn == AggFn::Max && sp.fn == AggFn::Min);
    if (os.minmax_partner != kMinMaxPairOwner || os.col_idx != sp.col_idx || !opposite
            || os.distinct_operand)
        return bad();
    return true;
}

// CORR operand capture, shared by the grouped and ungrouped sinks' capture_meta:
// validates BOTH operands are numeric (median_operand_supported's set — no
// DECIMAL descale, same "never a mis-scaled answer" reasoning as STDDEV) and
// records the second operand's type/floatness in the spec's AggColMeta.
inline bool corr_capture_meta(const AggSpec2& sp, const CxxMorsel& in,
                              DrakenType t_first, AggColMeta& m, ErrCtx& err) {
    if (!median_operand_supported(t_first)) {
        err.code = 1;
        err.msg = "CORR over this column type is not supported — "
                  "only numeric inputs are accepted (CAST DECIMAL to DOUBLE first)";
        return false;
    }
    if (sp.col_idx2 < 0
            || static_cast<size_t>(sp.col_idx2) >= in.columns.size()) {
        err.code = 1;
        err.msg = "CORR second operand column missing from input "
                  "morsel — fail loud, never a silent wrong answer";
        return false;
    }
    DrakenType t2 = in.columns[static_cast<size_t>(sp.col_idx2)].view.type;
    if (!median_operand_supported(t2)) {
        err.code = 1;
        err.msg = "CORR over this column type is not supported — "
                  "only numeric inputs are accepted (CAST DECIMAL to DOUBLE first)";
        return false;
    }
    m.type2 = t2;
    m.is_float2 = (t2 == DRAKEN_FLOAT32 || t2 == DRAKEN_FLOAT64);
    return true;
}

inline __int128 agg2_read_i128(const DrakenVector& v, uint32_t row) {
    const uint8_t* p = static_cast<const uint8_t*>(v.data)
                       + static_cast<size_t>(v.selection[row]) * 16u;
    // UUID rides the DECIMAL128 MIN/MAX lanes as its order key (memcmp order under
    // the lanes' signed compare); emit_i128_lane_column turns it back into bytes.
    if (v.type == DRAKEN_UUID) return draken::ops::uuid_order_key(p);
    __int128 out;
    std::memcpy(&out, p, 16u);
    return out;
}

// Raw value widened into an int64 container: integer family sign-extended; floats
// stored as the DOUBLE's bit pattern (round-trips losslessly to FLOAT32/64 output).
// Same semantics as agg2_read_raw below, but reading from values the caller has
// hoisted out of the row loop. Through a `const DrakenVector&` the compiler must
// re-load v.type / v.data / v.selection on every iteration — the accumulation
// loops store through GBLanes pointers that it cannot prove don't alias the
// vector — so the type switch could never be unswitched out of the loop. Passing
// them as plain locals makes them provably invariant.
inline int64_t agg2_read_raw_at(DrakenType vtype, const void* vdata,
                                const uint32_t* vsel, uint32_t row, bool is_float) {
    uint32_t phys = vsel[row];
    if (is_float) {
        double d = (vtype == DRAKEN_FLOAT32)
            ? static_cast<double>(static_cast<const float*>(vdata)[phys])
            : static_cast<const double*>(vdata)[phys];
        int64_t bits;
        std::memcpy(&bits, &d, sizeof(bits));
        return bits;
    }
    switch (vtype) {
        case DRAKEN_INT8:   return static_cast<const int8_t*>(vdata)[phys];
        case DRAKEN_INT16:  return static_cast<const int16_t*>(vdata)[phys];
        case DRAKEN_INT32:
        case DRAKEN_DATE32:
        case DRAKEN_TIME32: return static_cast<const int32_t*>(vdata)[phys];
        case DRAKEN_BOOL:
            return (static_cast<const uint8_t*>(vdata)[phys >> 3] >> (phys & 7)) & 1u;
        case DRAKEN_UINT8:  return static_cast<int64_t>(static_cast<const uint8_t* >(vdata)[phys]);
        case DRAKEN_UINT16: return static_cast<int64_t>(static_cast<const uint16_t*>(vdata)[phys]);
        case DRAKEN_UINT32: return static_cast<int64_t>(static_cast<const uint32_t*>(vdata)[phys]);
        default:            return static_cast<const int64_t*>(vdata)[phys];
    }
}

// ---- typed operand readers (static dispatch for the update loops) -------------------
// One reader per physical operand type, each returning exactly what agg2_read_raw_at
// returns for that type: the widened int64 container, or a float's bit pattern as a
// double. The update loops dispatch ONCE per spec per morsel (gb_with_raw_reader) and
// are instantiated per reader, so the per-row type switch is gone by construction rather
// than left to the optimizer's loop unswitching (MEASURED 2026-10-12: with the switch in
// the loop, H2O g9's CORR apply ran 2.5x and g1's SUM 1.9x the pre-redesign build).
template <class T>
struct GBRawInt {
    static inline int64_t at(const void* d, uint32_t p) noexcept {
        return static_cast<int64_t>(static_cast<const T*>(d)[p]);
    }
};
struct GBRawF32 {
    static inline int64_t at(const void* d, uint32_t p) noexcept {
        const double x = static_cast<double>(static_cast<const float*>(d)[p]);
        int64_t b;
        std::memcpy(&b, &x, sizeof(b));
        return b;
    }
};
struct GBRawF64 {
    static inline int64_t at(const void* d, uint32_t p) noexcept {
        int64_t b;
        std::memcpy(&b, static_cast<const double*>(d) + p, sizeof(b));
        return b;
    }
};
struct GBRawBool {
    static inline int64_t at(const void* d, uint32_t p) noexcept {
        return (static_cast<const uint8_t*>(d)[p >> 3] >> (p & 7)) & 1u;
    }
};
// Call f(Reader{}) for the operand's physical type — the same cases as agg2_read_raw_at.
template <class F>
inline bool gb_with_raw_reader(DrakenType t, bool is_float, F&& f) {
    if (is_float) return t == DRAKEN_FLOAT32 ? f(GBRawF32{}) : f(GBRawF64{});
    switch (t) {
        case DRAKEN_INT8:   return f(GBRawInt<int8_t>{});
        case DRAKEN_INT16:  return f(GBRawInt<int16_t>{});
        case DRAKEN_INT32:
        case DRAKEN_DATE32:
        case DRAKEN_TIME32: return f(GBRawInt<int32_t>{});
        case DRAKEN_BOOL:   return f(GBRawBool{});
        case DRAKEN_UINT8:  return f(GBRawInt<uint8_t>{});
        case DRAKEN_UINT16: return f(GBRawInt<uint16_t>{});
        case DRAKEN_UINT32: return f(GBRawInt<uint32_t>{});
        default:            return f(GBRawInt<int64_t>{});
    }
}

inline int64_t agg2_read_raw(const DrakenVector& v, uint32_t row, bool is_float) {
    if (is_float) {
        uint32_t phys = v.selection[row];
        double d = (v.type == DRAKEN_FLOAT32)
            ? static_cast<double>(static_cast<const float*>(v.data)[phys])
            : static_cast<const double*>(v.data)[phys];
        int64_t bits;
        std::memcpy(&bits, &d, sizeof(bits));
        return bits;
    }
    uint32_t phys = v.selection[row];
    switch (v.type) {
        case DRAKEN_INT8:   return static_cast<const int8_t*>(v.data)[phys];
        case DRAKEN_INT16:  return static_cast<const int16_t*>(v.data)[phys];
        case DRAKEN_INT32:
        case DRAKEN_DATE32:
        case DRAKEN_TIME32: return static_cast<const int32_t*>(v.data)[phys];
        case DRAKEN_BOOL:
            return (static_cast<const uint8_t*>(v.data)[phys >> 3] >> (phys & 7)) & 1u;
        // E33 — zero-extend (source is unsigned; sign-extending would corrupt).
        // UINT64 is NOT listed here — it falls to `default`, which stores the
        // value's BIT PATTERN in the int64 container. That is right for the
        // MIN/MAX lanes (the raw is copied back out at UINT64) and WRONG for any
        // arithmetic: a value >= 2^63 reads negative. Arithmetic goes through
        // agg2_raw_as_i128 / agg2_raw_as_double, never the raw directly.
        case DRAKEN_UINT8:  return static_cast<int64_t>(static_cast<const uint8_t* >(v.data)[phys]);
        case DRAKEN_UINT16: return static_cast<int64_t>(static_cast<const uint16_t*>(v.data)[phys]);
        case DRAKEN_UINT32: return static_cast<int64_t>(static_cast<const uint32_t*>(v.data)[phys]);
        default:            return static_cast<const int64_t*>(v.data)[phys];
    }
}

// The raw container's VALUE, for arithmetic. A UINT64 raw is the value's bit
// pattern (see agg2_read_raw), so it widens unsigned; everything else is already
// the value, sign-extended. Every sum / moment / median / percentile reads a raw
// through one of these two — `isum += raw` or `static_cast<double>(raw)` on a
// raw is the UINT64 bug (a value >= 2^63 added as value - 2^64).
inline __int128 agg2_raw_as_i128(int64_t raw, bool is_u64) noexcept {
    return is_u64 ? static_cast<__int128>(static_cast<uint64_t>(raw))
                  : static_cast<__int128>(raw);
}

inline double agg2_raw_as_double(int64_t raw, bool is_float, bool is_u64) noexcept {
    if (is_float) {
        double d;
        std::memcpy(&d, &raw, sizeof(d));
        return d;
    }
    return is_u64 ? static_cast<double>(static_cast<uint64_t>(raw))
                  : static_cast<double>(raw);
}

// SUM's INT64 lane: add one raw's value, false when the exact sum leaves INT64
// (the caller raises "SUM overflow"). A UINT64 value >= 2^63 alone exceeds INT64.
inline bool agg2_sum_i64_add(int64_t& lane, int64_t raw, bool is_u64) noexcept {
    if (is_u64 && raw < 0) return false;
    return !__builtin_add_overflow(lane, raw, &lane);
}

// DECIMAL128 SUM/AVG lanes: an exact int128 sum that overflows int128 becomes a
// STICKY poison (INT128_MIN) instead of wrapping - the build's -fno-strict-overflow
// makes the wrap defined, and a sum wrapped past 2^128 can land back inside the
// DECIMAL(38) range as a wrong answer. Every add and merge keeps the poison, and the
// emit refuses it: SUM because |poison| >= 10^38 (kDecimal128SumBound), AVG
// explicitly. Refuses a group whose RUNNING sum passes ~1.7e38 even if its final sum
// fits (values near the DECIMAL(38) maximum, mixed signs) - loud, never wrong, as
// SUM's INT64 lane does.
constexpr __int128 kI128SumPoison = static_cast<__int128>(static_cast<unsigned __int128>(1) << 127);
inline void i128_sum_add(__int128& acc, __int128 v) noexcept {
    if (acc == kI128SumPoison) return;
    if (v == kI128SumPoison || __builtin_add_overflow(acc, v, &acc)) acc = kI128SumPoison;
}

// SUM/AVG of a whole morsel through draken's column reductions — the same
// float_sum Vector.sum() runs, and exact_sum (int128, isum's domain) — instead
// of agg2_update per row. False for a type neither covers (DECIMAL128, UUID,
// BOOL, temporal): those stay on the per-row path.
inline bool agg2_sum_morsel(AggCell& c, const DrakenVector& v, bool is_float) noexcept {
    if (is_float) {
        double s;
        const uint32_t n = (v.type == DRAKEN_FLOAT32) ? draken::ops::f32_sum(v, &s)
                                                      : draken::ops::f64_sum(v, &s);
        c.fsum += s;
        c.valid += n;
        return true;
    }
    __int128 s;
    uint64_t n;
    if (!draken::ops::exact_sum(v, &s, &n)) return false;
    c.isum += s;
    c.valid += static_cast<int64_t>(n);
    return true;
}

// The first non-NULL value of `v` as a double, false when every row is NULL. The
// shift an empty STDDEV/CORR cell adopts.
inline bool agg2_first_valid(const DrakenVector& v, bool is_float, double& out) {
    for (uint32_t i = 0; i < v.length; ++i) {
        if (!sort_row_valid(v, i)) continue;
        out = agg2_raw_as_double(agg2_read_raw(v, i, is_float), is_float,
                                 v.type == DRAKEN_UINT64);
        return true;
    }
    return false;
}

// STDDEV/VAR moments (Σ(x-K), Σ(x-K)²) of a whole morsel through draken's fold instead
// of agg2_update_stddev per row. False for a type it doesn't cover: per-row path.
inline bool agg2_moments_morsel(AggCell& c, const DrakenVector& v) {
    switch (v.type) {
        case DRAKEN_FLOAT64: case DRAKEN_FLOAT32:
        case DRAKEN_INT8: case DRAKEN_INT16: case DRAKEN_INT32: case DRAKEN_INT64:
        case DRAKEN_UINT8: case DRAKEN_UINT16: case DRAKEN_UINT32: case DRAKEN_UINT64:
            break;
        default:
            return false;
    }
    if (c.valid == 0) {
        const bool is_float = v.type == DRAKEN_FLOAT64 || v.type == DRAKEN_FLOAT32;
        if (!agg2_first_valid(v, is_float, c.fshift)) return true;   // all NULL: nothing to fold
    }
    const double k = c.fshift;
    double s = 0.0, q = 0.0;
    uint32_t n = 0;
    switch (v.type) {
        case DRAKEN_FLOAT64: n = draken::ops::numeric_moments<double>(v, k, &s, &q);   break;
        case DRAKEN_FLOAT32: n = draken::ops::numeric_moments<float>(v, k, &s, &q);    break;
        case DRAKEN_INT8:    n = draken::ops::numeric_moments<int8_t>(v, k, &s, &q);   break;
        case DRAKEN_INT16:   n = draken::ops::numeric_moments<int16_t>(v, k, &s, &q);  break;
        case DRAKEN_INT32:   n = draken::ops::numeric_moments<int32_t>(v, k, &s, &q);  break;
        case DRAKEN_INT64:   n = draken::ops::numeric_moments<int64_t>(v, k, &s, &q);  break;
        case DRAKEN_UINT8:   n = draken::ops::numeric_moments<uint8_t>(v, k, &s, &q);  break;
        case DRAKEN_UINT16:  n = draken::ops::numeric_moments<uint16_t>(v, k, &s, &q); break;
        case DRAKEN_UINT32:  n = draken::ops::numeric_moments<uint32_t>(v, k, &s, &q); break;
        default:             n = draken::ops::numeric_moments<uint64_t>(v, k, &s, &q); break;
    }
    c.fsum += s;
    c.fsumsq += q;
    c.valid += n;
    return true;
}

// MIN or MAX of a whole morsel through draken's column reductions, folded into
// the one order-key lane the aggregate reads (emission takes max_raw for MAX,
// min_raw otherwise). Float: total order, NaN highest, same as sort_num_key.
// False for a type the reductions don't cover (temporal, DECIMAL, BOOL, ...):
// those stay on the per-row path.
inline bool agg2_minmax_morsel(AggCell& c, const DrakenVector& v, bool is_float, bool want_max) {
    constexpr uint64_t SIGN = 0x8000000000000000ULL;
    uint32_t n;
    int64_t raw = 0;
    uint64_t key;
    if (is_float) {
        double d;
        const bool f32 = v.type == DRAKEN_FLOAT32;
        n = want_max ? (f32 ? draken::ops::f32_max(v, &d) : draken::ops::f64_max(v, &d))
                     : (f32 ? draken::ops::f32_min(v, &d) : draken::ops::f64_min(v, &d));
        std::memcpy(&raw, &d, sizeof(raw));
        key = sort_float_key(d);
    } else {
        bool is_signed;
        switch (v.type) {
            case DRAKEN_INT8: case DRAKEN_INT16: case DRAKEN_INT32: case DRAKEN_INT64:
                is_signed = true; break;
            case DRAKEN_UINT8: case DRAKEN_UINT16: case DRAKEN_UINT32: case DRAKEN_UINT64:
                is_signed = false; break;
            default:
                return false;
        }
        n = want_max ? draken_max(v, &raw) : draken_min(v, &raw);
        key = is_signed ? (static_cast<uint64_t>(raw) ^ SIGN) : static_cast<uint64_t>(raw);
    }
    if (n == 0) return true;
    if (want_max) {
        if (c.valid == 0 || key > c.max_key) { c.max_key = key; c.max_raw = raw; }
    } else {
        if (c.valid == 0 || key < c.min_key) { c.min_key = key; c.min_raw = raw; }
    }
    c.valid += n;
    return true;
}

inline void agg2_update(AggCell& c, const DrakenVector& v, uint32_t row, bool is_float,
                        bool needs_minmax = true) {
    // caller has already established the row is valid (non-NULL operand)
    if (v.type == DRAKEN_DECIMAL128 || v.type == DRAKEN_UUID) {
        __int128 raw = agg2_read_i128(v, row);
        // A UUID has no sum (MIN/MAX/ANY_VALUE only — the capture guard), and its
        // order keys would overflow the int128 accumulator.
        if (v.type == DRAKEN_DECIMAL128) i128_sum_add(c.isum, raw);
        if (needs_minmax) {
            if (c.valid == 0 || raw < c.min128) c.min128 = raw;
            if (c.valid == 0 || raw > c.max128) c.max128 = raw;
        }
        c.valid += 1;
        return;
    }
    const bool is_u64 = v.type == DRAKEN_UINT64;
    if (!needs_minmax) {
        // SUM/AVG/COUNT-only spec: no normalized order key, no extreme lanes —
        // profiled as pure waste (sort_num_key per row) on Q33-class queries.
        int64_t raw = agg2_read_raw(v, row, is_float);
        if (is_float) {
            double d;
            std::memcpy(&d, &raw, sizeof(d));
            c.fsum += d;
        } else {
            c.isum += agg2_raw_as_i128(raw, is_u64);
        }
        c.valid += 1;
        return;
    }
    uint64_t k = sort_num_key(v, row);
    int64_t raw = agg2_read_raw(v, row, is_float);
    if (is_float) {
        double d;
        std::memcpy(&d, &raw, sizeof(d));
        c.fsum += d;
    } else {
        c.isum += agg2_raw_as_i128(raw, is_u64);
    }
    if (c.valid == 0 || k < c.min_key) { c.min_key = k; c.min_raw = raw; }
    if (c.valid == 0 || k > c.max_key) { c.max_key = k; c.max_raw = raw; }
    c.valid += 1;
}

// STDDEV/STDDEV_SAMP/VAR_POP/VAR_SAMP all accumulate the identical Σ(x-K)/Σ(x-K)²/count
// lanes (agg2_update_stddev/agg2_merge below) — only their finalize formula
// differs (emit_lane_column). Every dispatch site that only cares "is this the
// STDDEV family" (accumulation, DECIMAL rejection) checks this instead of
// enumerating all four AggFn values separately.
inline bool agg_fn_is_stddev_family(AggFn fn) noexcept {
    return fn == AggFn::Stddev || fn == AggFn::StddevSamp
        || fn == AggFn::VarPop || fn == AggFn::VarSamp;
}

// The aggregates AggSpec2::distinct_operand applies to. MIN/MAX/ANY_VALUE/CIDR_AGG/
// APPROX_COUNT_DISTINCT are distinct-invariant (the compiler drops the flag),
// COUNT(DISTINCT) is its own fn, ARRAY_AGG has aa_distinct, and CORR/
// APPROX_PERCENTILE refuse DISTINCT at plan time. A spec outside this set carrying
// the flag is refused at capture — never silently aggregated with duplicates.
inline bool agg_fn_takes_distinct_operand(AggFn fn) noexcept {
    return fn == AggFn::Sum || fn == AggFn::Avg || fn == AggFn::Quantile
        || agg_fn_is_stddev_family(fn);
}

// STDDEV accumulation: always double (mean/variance are inherently non-exact,
// unlike SUM/AVG's int128-exact path), regardless of int or float operand.
// No normalized order key / min-max lanes — STDDEV never needs them.
inline void agg2_update_stddev(AggCell& c, const DrakenVector& v, uint32_t row,
                               bool is_float) noexcept {
    double d = agg2_raw_as_double(agg2_read_raw(v, row, is_float), is_float,
                                  v.type == DRAKEN_UINT64);
    if (c.valid == 0) c.fshift = d;
    d -= c.fshift;
    c.fsum += d;
    c.fsumsq += d * d;
    c.valid += 1;
}

// CORR accumulation: one (x, y) pair, both already known non-NULL. Same
// always-double posture as STDDEV (correlation is inherently non-exact).
inline void agg2_update_corr(AggCell& c, double x, double y) noexcept {
    if (c.valid == 0) { c.fshift = x; c.fshifty = y; }
    x -= c.fshift;
    y -= c.fshifty;
    c.fsum   += x;
    c.fsumsq += x * x;
    c.fsumy  += y;
    c.fsumyy += y * y;
    c.fsumxy += x * y;
    c.valid  += 1;
}

// Pearson r from the six CORR lanes. Returns false when undefined — no pairs,
// or zero variance in either operand — and the caller emits NULL.
inline bool corr_finalize(double n, double sx, double sxx, double sy, double syy,
                          double sxy, double& out) noexcept {
    if (n <= 0.0) return false;
    double mx = sx / n, my = sy / n;
    double varx = sxx / n - mx * mx;
    double vary = syy / n - my * my;
    // Float rounding can push a true-zero variance slightly negative (same
    // clamp STDDEV applies before its sqrt).
    if (varx < 0.0) varx = 0.0;
    if (vary < 0.0) vary = 0.0;
    double denom = std::sqrt(varx * vary);
    if (denom == 0.0) return false;
    double r = (sxy / n - mx * my) / denom;
    // Rounding can nudge |r| past 1 for perfectly-correlated inputs.
    if (r > 1.0) r = 1.0;
    if (r < -1.0) r = -1.0;
    out = r;
    return true;
}

// Fold `from`'s moments into `into`, re-basing them from from's shift onto into's
// (an empty `into` adopts from's): with d = Kfrom - Kinto,
//   Σ(x-Kinto) = Σ(x-Kfrom) + n·d,   Σ(x-Kinto)² = Σ(x-Kfrom)² + 2d·Σ(x-Kfrom) + n·d²,
//   Σ(x-Kx)(y-Ky) gains dx·Σ(y-Ky) + dy·Σ(x-Kx) + n·dx·dy.
// Every non-moment aggregate keeps both shifts at 0, so d is 0 and this is the plain
// add it always was (fsum is also SUM/AVG's float lane).
inline void agg2_merge_moments(AggCell& into, const AggCell& from) noexcept {
    if (from.valid == 0) return;
    if (into.valid == 0) { into.fshift = from.fshift; into.fshifty = from.fshifty; }
    const double n = static_cast<double>(from.valid);
    const double dx = from.fshift - into.fshift;
    const double dy = from.fshifty - into.fshifty;
    into.fsumxy += from.fsumxy + dx * from.fsumy + dy * from.fsum + n * dx * dy;
    into.fsumsq += from.fsumsq + 2.0 * dx * from.fsum + n * dx * dx;
    into.fsumyy += from.fsumyy + 2.0 * dy * from.fsumy + n * dy * dy;
    into.fsum   += from.fsum + n * dx;
    into.fsumy  += from.fsumy + n * dy;
}

inline void agg2_merge(AggCell& into, const AggCell& from) {
    i128_sum_add(into.isum, from.isum);
    agg2_merge_moments(into, from);
    if (from.valid > 0) {
        if (into.valid == 0 || from.min128 < into.min128) into.min128 = from.min128;
        if (into.valid == 0 || from.max128 > into.max128) into.max128 = from.max128;
        if (into.valid == 0 || from.min_key < into.min_key) {
            into.min_key = from.min_key;
            into.min_raw = from.min_raw;
        }
        if (into.valid == 0 || from.max_key > into.max_key) {
            into.max_key = from.max_key;
            into.max_raw = from.max_raw;
        }
    }
    into.valid += from.valid;
    into.rows += from.rows;
}

// ---- string MIN/MAX (parallel std::string store, one extreme per cell slot) ---------
// A slot's fn is EITHER Min OR Max, so one string per (group, slot) suffices.
// Byte-wise lexicographic order: correct for VARCHAR (ASCII), VARBINARY (bytes),
// AND NVARCHAR (UTF-8 byte order == codepoint order). AggCell.valid still counts.

inline void agg2_update_str(AggCell& c, std::string& sval, const DrakenVector& v,
                            uint32_t row, bool want_max) {
    const DrakenStringArena* sa = string_arena_of(v);
    const DrakenStringSlot* slot = &sa->slots[v.selection[row]];
    const char* p = reinterpret_cast<const char*>(str_data(slot, sa->arena));
    uint32_t len = str_length(slot);
    std::string_view sv(p, len);
    std::string_view cur(sval.data(), sval.size());
    if (c.valid == 0 || (want_max ? sv > cur : sv < cur)) sval.assign(p, len);
    c.valid += 1;
}

// §11 compressed-shape twin of agg2_update_str: address a PHYSICAL dict slot
// directly instead of a logical row. The string extreme over all rows equals the
// extreme over the REFERENCED unique values, so a compressed MIN/MAX reduces over
// data_length uniques rather than length rows. c.valid becomes a count of uniques,
// not rows — safe because string MIN/MAX only reads valid as a >0 "has-data" gate
// (agg2_merge_str, emit_string_lane_column) and never emits the count. Caller has
// established the slot is referenced by at least one valid row.
inline void agg2_update_str_phys(AggCell& c, std::string& sval, const DrakenVector& v,
                                 uint32_t phys, bool want_max) {
    const DrakenStringArena* sa = string_arena_of(v);
    const DrakenStringSlot* slot = &sa->slots[phys];
    const char* p = reinterpret_cast<const char*>(str_data(slot, sa->arena));
    uint32_t len = str_length(slot);
    std::string_view sv(p, len);
    std::string_view cur(sval.data(), sval.size());
    if (c.valid == 0 || (want_max ? sv > cur : sv < cur)) sval.assign(p, len);
    c.valid += 1;
}

// MUST run BEFORE agg2_merge on the same cell pair (reads into.valid pre-merge).
inline void agg2_merge_str(const AggCell& into, const AggCell& from,
                           std::string& into_s, const std::string& from_s,
                           bool want_max) {
    if (from.valid > 0 &&
        (into.valid == 0 || (want_max ? from_s > into_s : from_s < into_s)))
        into_s = from_s;
}

// ---- string MIN/MAX extremes in GROUP BY (docs/STRING_MINMAX_GROUPBY_DESIGN.md) -----
// One 24-byte record per group instead of a std::string: no malloc/free per extreme,
// no per-string teardown, and a compare that decides on the record's first 8 bytes
// without touching the extreme's (cold) bytes.
//
// A value of <= kGBStrInline bytes lives in the record until the group first reserves
// arena bytes; from then on every winner is written into the reservation — in place
// when it fits, else into a fresh max(len, 2*cap) range. The abandoned range is
// garbage the arena holds until teardown; doubling bounds it by the final reservation.
// `ext.ptr` is absolute (GBArena chunks never move), so records copy, swap (top-k
// cut) and span freely. cap == 0 with len > kGBStrInline means the bytes belong to
// ANOTHER lanes' arena (adopted at merge — combine_into keeps that arena alive in the
// destination's skeep) or to the caller (gbs_refer) — never written through.

constexpr uint32_t kGBStrInline = 16;

struct GBStrExt {
    uint32_t len;
    uint32_t cap;                  // bytes reserved at ext.ptr in THIS lanes' arena
    union {
        uint8_t inl[kGBStrInline];
        struct {
            uint8_t  prefix[8];    // first min(len, 8) bytes
            uint8_t* ptr;
        } ext;
    };
};
static_assert(sizeof(GBStrExt) == 24, "GBStrExt is a 24-byte lane row");
static_assert(std::is_trivially_copyable_v<GBStrExt>, "GBStrExt lives in a GBSegVec");

inline bool gbs_is_inline(const GBStrExt& r) noexcept {
    return r.cap == 0 && r.len <= kGBStrInline;
}
inline const uint8_t* gbs_data(const GBStrExt& r) noexcept {
    return gbs_is_inline(r) ? r.inl : r.ext.ptr;
}
// 8 readable bytes starting with the value's first min(len, 8) bytes.
inline const uint8_t* gbs_head(const GBStrExt& r) noexcept {
    return gbs_is_inline(r) ? r.inl : r.ext.prefix;
}

// Make r hold [p, p+len), long values in `arena`. Throws std::bad_alloc.
inline void gbs_set(GBStrExt& r, GBArena& arena, const uint8_t* p, uint32_t len) {
    if (r.cap == 0 && len <= kGBStrInline) {
        r.len = len;
        if (len > 0) std::memcpy(r.inl, p, len);
        return;
    }
    if (len > r.cap) {
        const uint32_t cap = len > 2 * r.cap ? len : 2 * r.cap;
        r.ext.ptr = arena.alloc(cap);
        r.cap = cap;
    }
    std::memcpy(r.ext.ptr, p, len);
    std::memcpy(r.ext.prefix, p, len < 8 ? len : 8);
    r.len = len;
}

// Make r REFER to [p, p+len) without copying a long value; the caller keeps the bytes
// alive for r's life.
inline void gbs_refer(GBStrExt& r, const uint8_t* p, uint32_t len) noexcept {
    r.len = len;
    r.cap = 0;
    if (len <= kGBStrInline) {
        if (len > 0) std::memcpy(r.inl, p, len);
        return;
    }
    std::memcpy(r.ext.prefix, p, 8);
    r.ext.ptr = const_cast<uint8_t*>(p);
}

// Three-way byte-lexicographic compare of a value (len bytes; `head` holds its first
// min(len, 8) bytes with 8 readable, `data` all of them) against record r. The first 8
// bytes decide from the record alone; only a tie reads r's bytes. MEASURED 2026-10-29
// (Mac, vs a plain memcmp): 0.88 on GROUP BY RegionID / 0.93 on CounterID string
// extremes, ~1.01 when one group's values share their first 8 bytes. An equality-first
// rewrite of the tie path measured slower (1.07 / 1.13) and was dropped.
inline int gbs_cmp(const uint8_t* head, const uint8_t* data, uint32_t len,
                   const GBStrExt& r) noexcept {
    const uint32_t n = len < r.len ? (len < 8 ? len : 8) : (r.len < 8 ? r.len : 8);
    if (n > 0) {
        uint64_t a, b;
        std::memcpy(&a, head, 8);
        std::memcpy(&b, gbs_head(r), 8);
        a = __builtin_bswap64(a);
        b = __builtin_bswap64(b);
        const uint64_t keep = n == 8 ? ~uint64_t(0) : ~(~uint64_t(0) >> (8 * n));
        a &= keep;
        b &= keep;
        if (a != b) return a < b ? -1 : 1;
    }
    if (n == 8) {
        const uint32_t m = len < r.len ? len : r.len;
        if (m > 8) {
            const int c = std::memcmp(data + 8, gbs_data(r) + 8, m - 8);
            if (c != 0) return c;
        }
    }
    return len < r.len ? -1 : (len > r.len ? 1 : 0);
}

// Emit a string result column as ONE canonical consolidated block (same layout
// emit_key_columns' string arm builds). NULL where valid[g] == 0; get(g) is the
// value's bytes for a valid g.
template <class Get>
inline CxxColumn emit_string_column_by(const AggColMeta& meta, const int64_t* valid,
                                       uint32_t n, Get&& get) {
    size_t total_arena = 0;
    for (uint32_t g = 0; g < n; ++g) {
        if (valid[g] == 0) continue;
        size_t len = get(g).size();
        if (len > STR_INLINE_MAX) total_arena += len;
    }
    size_t slots_off = sizeof(DrakenStringArena);
    size_t arena_off = slots_off
        + static_cast<size_t>(n == 0 ? 1 : n) * sizeof(DrakenStringSlot);
    uint8_t* blk = static_cast<uint8_t*>(draken_malloc(arena_off + total_arena));
    auto* sa = reinterpret_cast<DrakenStringArena*>(blk);
    auto* dst = reinterpret_cast<DrakenStringSlot*>(blk + slots_off);
    uint8_t* out_arena = total_arena > 0 ? blk + arena_off : nullptr;
    sa->slots = dst; sa->arena = out_arena; sa->length = n;
    sa->arena_used = total_arena; sa->arena_cap = total_arena;
    sa->null_bitmap = nullptr; sa->owns_buffers = 0; sa->type = meta.type;
    sa->payloads_elided = 0;   // not self-zeroing (buffers.h): the block is not memset
    size_t vbytes = (static_cast<size_t>(n) + 7) / 8;
    uint8_t* vbits = nullptr;
    size_t arena_pos = 0;
    for (uint32_t g = 0; g < n; ++g) {
        if (valid[g] == 0) {
            std::memset(&dst[g], 0, sizeof(DrakenStringSlot));
            if (vbits == nullptr) {
                vbits = static_cast<uint8_t*>(draken_malloc(vbytes == 0 ? 1 : vbytes));
                std::memset(vbits, 0xFF, vbytes == 0 ? 1 : vbytes);
            }
            vbits[g >> 3] &= static_cast<uint8_t>(~(1u << (g & 7)));
            continue;
        }
        const std::string_view val = get(g);
        const uint8_t* bytes = reinterpret_cast<const uint8_t*>(val.data());
        uint32_t len = static_cast<uint32_t>(val.size());
        if (len <= STR_INLINE_MAX) {
            str_init_inline(&dst[g], bytes, len);
        } else {
            std::memcpy(out_arena + arena_pos, bytes, len);
            str_init_extern(&dst[g], out_arena + arena_pos, len,
                            static_cast<uint32_t>(arena_pos));
            arena_pos += len;
        }
    }
    DrakenVector v;
    v.data = sa; v.selection = draken_identity_sel(n); v.data_length = n; v.length = n;
    v.validity = vbits; v.type = meta.type;
    v.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
    CxxColumn c;
    c.own = std::make_shared<VectorOwner>(v, OwnedBuffer<void>(blk),
                                          OwnedBuffer<uint8_t>(vbits));
    c.own->logical_type = meta.logical;
    c.view = c.own->vec;
    return c;
}

// Per-group LANES (v3 columnar collectors), not interleaved cells.
inline CxxColumn emit_string_lane_column(const AggColMeta& meta,
                                         const std::string* svals,
                                         const int64_t* valid, uint32_t n) {
    return emit_string_column_by(meta, valid, n, [svals](uint32_t g) {
        return std::string_view(svals[g]);
    });
}

inline CxxColumn emit_string_lane_column(const AggColMeta& meta,
                                         const GBStrExt* sext,
                                         const int64_t* valid, uint32_t n) {
    return emit_string_column_by(meta, valid, n, [sext](uint32_t g) {
        return std::string_view(reinterpret_cast<const char*>(gbs_data(sext[g])),
                                sext[g].len);
    });
}

// ---- SUM over DECIMAL ----------------------------------------------------------------
// SUM(DECIMAL(p,s)) is DECIMAL(18,s): the widest precision the exact int64 lane holds
// (binder.py `_aggregate_return_type`). Emitting the OPERAND's precision put sums past
// 10^p under a descriptor they contradict, and a reader of that column (a result
// parquet file) refused it - TPC-H Q1 at SF100 sums DECIMAL(15,2) past 10^15. A sum at
// or past 10^18 is outside even the widened precision, so it fails loud rather than
// being emitted as a value its own type cannot describe.
constexpr int64_t kDecimalSumBound = 1000000000000000000LL;   // 10^18
constexpr uint8_t kDecimalSumPrecision = 18;
inline bool decimal_sum_fits(int64_t v) noexcept {
    return v < kDecimalSumBound && v > -kDecimalSumBound;
}
// The operand's descriptor at the sum's precision, interned (process-lifetime pointer).
inline const LogicalType* decimal_sum_logical(const LogicalType& operand,
                                              uint8_t precision = kDecimalSumPrecision) {
    LogicalType lt = operand;
    lt.precision = precision;
    return logical_type_intern(lt);
}
inline constexpr const char* kDecimalSumOverflowMsg =
    "SUM overflow: exact DECIMAL sum reaches 10^18, past DECIMAL(18, scale) - "
    "CAST the operand to DOUBLE to sum it approximately";

// SUM over DECIMAL128 (DECIMAL(19..38, s)) is DECIMAL(38, s) on the same reasoning:
// the widest precision there is. A sum at or past 10^38 - including an int128
// overflow, which the lane holds as kI128SumPoison - fails loud.
constexpr uint8_t kDecimal128SumPrecision = 38;
constexpr __int128 decimal128_pow10(int n) {
    __int128 v = 1;
    for (int i = 0; i < n; ++i) v *= 10;
    return v;
}
constexpr __int128 kDecimal128SumBound = decimal128_pow10(kDecimal128SumPrecision);   // 10^38
inline bool decimal128_sum_fits(__int128 v) noexcept {
    return v < kDecimal128SumBound && v > -kDecimal128SumBound;
}
inline constexpr const char* kDecimal128SumOverflowMsg =
    "SUM overflow: exact DECIMAL sum reaches 10^38, past DECIMAL(38, scale) - "
    "CAST the operand to DOUBLE to sum it approximately";
inline constexpr const char* kDecimal128AvgOverflowMsg =
    "AVG overflow: the exact DECIMAL sum it divides overflowed 128 bits - "
    "CAST the operand to DOUBLE to average it approximately";

// ---- fixed-width column emit at a given type/width ---------------------------------
// `raws` carries widened int64 containers (float bit patterns for float types);
// `valid_flags[i]==0` marks a NULL output row.

inline CxxColumn emit_fixed_column(const int64_t* raws, const uint8_t* valid_flags,
                                   uint32_t n, DrakenType t, const LogicalType* logical,
                                   ErrCtx& err) {
    if (t == DRAKEN_BOOL) {
        // A BOOL DrakenVector's `data` is BIT-PACKED (consumer reads
        // data[phys>>3]>>(phys&7)&1) — NOT one byte per value. gather_elem_size
        // is not a byte width for BOOL, so this needs a dedicated arm.
        size_t dbytes = (static_cast<size_t>(n) + 7) / 8;
        uint8_t* data = static_cast<uint8_t*>(draken_malloc(dbytes == 0 ? 1 : dbytes));
        std::memset(data, 0, dbytes == 0 ? 1 : dbytes);
        size_t vbytes = (static_cast<size_t>(n) + 7) / 8;
        uint8_t* vbits = nullptr;
        for (uint32_t i = 0; i < n; ++i) {
            if (valid_flags != nullptr && valid_flags[i] == 0) {
                if (vbits == nullptr) {
                    vbits = static_cast<uint8_t*>(draken_malloc(vbytes == 0 ? 1 : vbytes));
                    std::memset(vbits, 0xFF, vbytes == 0 ? 1 : vbytes);
                }
                vbits[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7)));
                continue;  // data bit already 0
            }
            if (raws[i] != 0) data[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
        }
        DrakenVector v;
        v.data = data; v.selection = draken_identity_sel(n); v.data_length = n; v.length = n;
        v.validity = vbits; v.type = t;
        v.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
        CxxColumn c;
        c.own = std::make_shared<VectorOwner>(v, OwnedBuffer<void>(data),
                                              OwnedBuffer<uint8_t>(vbits));
        c.own->logical_type = logical;
        c.view = c.own->vec;
        return c;
    }
    // Tag-only width (NOT the descriptor-aware draken_type_itemsize): every value
    // here arrives in a widened int64 container, so this function's domain is the
    // types whose width the physical tag alone decides AND which fit in 8 bytes.
    // A parameterized-width type (VECTOR_FP16, dimension × 2) has no meaning in an
    // int64 lane and must keep resolving to 0 here — resolving its real width would
    // make the memcpy below read past the 8-byte container. DECIMAL128 likewise
    // never reaches here; it has its own int128 lane (emit_i128_lane_column).
    size_t es = draken_type_fixed_itemsize(t);
    if (es == 0) {
        // Previously this substituted a width of 1, allocating a 1-byte buffer and
        // then memcpy'ing ZERO bytes per row — an unsupported type emitted a column
        // of uninitialized garbage instead of an error. Unreachable today (every
        // aggregate lane resolves to a tag-width type), which is exactly why it had
        // to go: the next type added would have hit it silently.
        err.code = 1;
        err.msg = "aggregate result type has no fixed width — fail "
                  "loud, never silent corruption";
        return CxxColumn{};
    }
    size_t alloc_n = (n == 0 ? 1 : n);
    uint8_t* data = static_cast<uint8_t*>(draken_malloc(alloc_n * es));
    size_t vbytes = (static_cast<size_t>(n) + 7) / 8;
    uint8_t* vbits = nullptr;
    if (es == 8 && t != DRAKEN_FLOAT32) {
        // The lane is already a contiguous array of 8-byte containers and the
        // output width is 8 (INT64/FLOAT64/DECIMAL — FLOAT64 bits pass through
        // unchanged): the whole column is ONE memcpy, with NULL slots patched
        // after. The per-element loop below issues one memcpy CALL per group —
        // `es` is a runtime value, so the compiler cannot collapse it — which on
        // a 99M-group emit was 99M calls, the finalize tail's largest term.
        std::memcpy(data, raws, static_cast<size_t>(n) * 8u);
        if (valid_flags != nullptr) {
            for (uint32_t i = 0; i < n; ++i) {
                if (valid_flags[i] != 0) continue;
                if (vbits == nullptr) {
                    vbits = static_cast<uint8_t*>(draken_malloc(vbytes == 0 ? 1 : vbytes));
                    std::memset(vbits, 0xFF, vbytes == 0 ? 1 : vbytes);
                }
                vbits[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7)));
                std::memset(data + static_cast<size_t>(i) * 8u, 0, 8u);
            }
        }
    } else
    for (uint32_t i = 0; i < n; ++i) {
        if (valid_flags != nullptr && valid_flags[i] == 0) {
            if (vbits == nullptr) {
                vbits = static_cast<uint8_t*>(draken_malloc(vbytes == 0 ? 1 : vbytes));
                std::memset(vbits, 0xFF, vbytes == 0 ? 1 : vbytes);
            }
            vbits[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7)));
            std::memset(data + static_cast<size_t>(i) * es, 0, es);
            continue;
        }
        int64_t raw = raws[i];
        if (t == DRAKEN_FLOAT32) {
            double d;
            std::memcpy(&d, &raw, sizeof(d));
            float f = static_cast<float>(d);
            std::memcpy(data + static_cast<size_t>(i) * es, &f, es);
        } else if (t == DRAKEN_FLOAT64) {
            std::memcpy(data + static_cast<size_t>(i) * es, &raw, es);
        } else {
            // little-endian: the low `es` bytes of the widened container ARE the value
            std::memcpy(data + static_cast<size_t>(i) * es, &raw, es);
        }
    }
    DrakenVector v;
    v.data = data; v.selection = draken_identity_sel(n); v.data_length = n; v.length = n;
    v.validity = vbits; v.type = t;
    v.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
    CxxColumn c;
    c.own = std::make_shared<VectorOwner>(v, OwnedBuffer<void>(data),
                                          OwnedBuffer<uint8_t>(vbits));
    c.own->logical_type = logical;
    c.view = c.own->vec;
    return c;
}

// ---- collector kinds (v3) -----------------------------------------------------------
// One enum per (fn, operand-type) shape: the grouped sink allocates ONLY the
// columnar lanes a kind needs, and update/merge/emit dispatch on it ONCE per
// column pass — never per row.

enum class GBKind : uint8_t {
    Rows,        // COUNT(*) — shared per-partition rows lane
    Valid,       // COUNT(col)
    SumI,        // SUM over int family / DECIMAL64 (exact, overflow fails loud)
    SumF,        // SUM over float
    SumD128,     // SUM over DECIMAL128 (exact int128)
    AvgI, AvgF, AvgD128,
    MinMaxNum,   // MIN or MAX over fixed-width (normalized order key + raw)
    MinMaxD128,
    MinMaxStr,
    CountDistinct,   // per-group dedup on serialized value bytes; count in valid
    ArrayAgg,        // per-group element list (capped); emits one ARRAY per group
    Stddev,      // population stddev — always double, one kind for int AND float
                 // operands (no exactness requirement, unlike Sum/Avg's I/F split)
    StddevSamp,  // sample stddev (N-1 denominator) — same Σx/Σx² lanes as Stddev,
                 // NULL below 2 valid rows (see AggFn::StddevSamp)
    VarPop,      // population variance — Stddev's lanes/NULL rule, no final sqrt
    VarSamp,     // sample variance — StddevSamp's lanes/NULL rule, no final sqrt
    Quantile,    // exact quantile (MEDIAN / PERCENTILE_CONT) — buffers per-group
                 // values (QuantileState), selects and interpolates at finalize;
                 // always double, numeric-only
    QuantileShared,  // a Quantile spec reading another spec's buffer
                     // (AggSpec2::quantile_owner): NO lanes of its own, nothing to
                     // accumulate or merge — emit reads the owner's lanes
    ApproxCountDistinct,  // HyperLogLog++ sketch per group; always INT64, never NULL
                          // (matches CountDistinct: 0 for an empty group, not NULL)
    ApproxPercentile,     // t-digest sketch per group; always DOUBLE, numeric-only
                          // (same restriction as Median — see median_operand_supported)
    Corr,        // Pearson correlation — six double lanes (Σx, Σx², Σy, Σy², Σxy
                 // + pair count in valid); always DOUBLE, numeric-only operands
    CidrAgg,     // per-group Roaring set of IPv4 addresses; emits one
                 // ARRAY<VARCHAR> of CIDR blocks per group. Never NULL — a group
                 // with no non-NULL addresses emits an EMPTY array, matching
                 // "the set of addresses seen", which is a real and empty answer
                 // rather than an unknown one.
    MinMaxPair,     // MIN + MAX over one non-float fixed-width column (AggSpec2::
                    // minmax_partner owner): one GBMinMaxRec per group holds both
                    // order keys and the count; the raw values are the keys inverted
    MinMaxPartner,  // the pair's other spec: NO lanes of its own — emit reads the
                    // owner's record in this spec's direction
};

// Which GBArrayAggState lane an ARRAY_AGG operand's values live in. One store per
// operand type — chosen once per spec, never per row.
enum class AAStore : uint8_t {
    Raw,    // int/uint family, BOOL, temporal, DECIMAL64, floats (bit pattern)
    I128,   // DECIMAL128
    Str,    // VARCHAR / NVARCHAR / VARBINARY
};

inline AAStore aa_store_of(DrakenType t) {
    if (sort_type_is_string(t)) return AAStore::Str;
    if (t == DRAKEN_DECIMAL128) return AAStore::I128;
    return AAStore::Raw;
}

// ARRAY_AGG accepts every type the other aggregates take PLUS the string family —
// it copies values rather than ordering or summing them.
inline bool aa_operand_supported(DrakenType t) {
    return agg2_operand_supported(t) || sort_type_is_string(t);
}

// CIDR_AGG requires a real IPv4 column: DRAKEN_UINT32 REFINED by
// LogicalKind::IPV4, never a bare UINT32.
//
// The descriptor is the only thing separating an address from any other 32-bit
// unsigned number, and the output is meaningless without it — CIDR_AGG over a
// count or an id column would fold integers into confident, well-formed,
// entirely fictional network ranges. That is the silent-wrong-answer shape this
// codebase refuses, so the gate is on the descriptor rather than the width.
//
// Known consequence, accepted with the architect: the catalog write path
// currently drops logical types, so a column that genuinely holds addresses but
// lost its IPV4 tag is refused here until that is fixed. A loud refusal on real
// data beats a plausible answer over data we cannot confirm is addresses.
inline bool cidr_operand_supported(DrakenType t, const LogicalType* logical) noexcept {
    return t == DRAKEN_UINT32 && logical != nullptr && logical->kind == LogicalKind::IPV4;
}

// ---------------------------------------------------------------------------
// ARRAY_AGG memory guard — a GLOBAL byte budget across every GBArrayAggState,
// the same shape QuantileState uses (see _agg_kernels.hpp). ARRAY_AGG buffers
// every input row (NULLs included) into some group's list, so the real OOM risk
// is the TOTAL across all groups: the per-group element cap this replaced
// bounded nothing, because the group count is unbounded, while still refusing
// ordinary group sizes. Charged on capacity growth (amortized — one atomic op
// per doubling, never per append) and released on free. Past the budget,
// `overflowed` latches and appends are refused; emit_array_lane_column checks
// and raises. Silently truncating a list would be a wrong answer wearing the
// shape of a right one.
//
// The counter is a per-shared-object static (inline function local), matching
// the QuantileState convention: the native engine is the only thing that
// compiles this header, so there is exactly one instance and every ARRAY_AGG
// buffer in the process accounts against it. A second .so including this
// header would get its own counter and its own budget.
// ---------------------------------------------------------------------------
constexpr int64_t kArrayAggBudgetBytes = opteryx::agg_budgets::kArrayAggBytes;   // 512MB, all groups

inline std::atomic<int64_t>& array_agg_budget_used() noexcept {
    static std::atomic<int64_t> used{0};
    return used;
}

// Reserve `delta` bytes against the global budget. Returns false (and reserves
// nothing) if that would breach the ceiling.
inline bool aa_budget_take(int64_t delta) noexcept {
    if (delta <= 0) return true;
    if (array_agg_budget_used().fetch_add(delta) + delta > kArrayAggBudgetBytes) {
        array_agg_budget_used().fetch_sub(delta);
        return false;
    }
    return true;
}

inline void aa_budget_give(int64_t delta) noexcept {
    if (delta > 0) array_agg_budget_used().fetch_sub(delta);
}

// Bytes a std::string holds inline before it touches the heap. libc++ and
// libstdc++ differ, so ask the implementation rather than hard-coding either.
// An inline variable (initialized at load time) rather than a function-local
// static, so the charge path is a plain load and not a guarded one.
inline const size_t kAaSsoCapacity = std::string().capacity();

// Heap bytes one element string costs ON TOP of its std::string header. A short
// string lives inside the header, which the per-element capacity charge already
// covers — charging its length again would systematically over-report exactly
// the workload (ARRAY_AGG over short codes) the budget should be most relaxed
// about.
inline int64_t aa_string_heap_bytes(uint32_t len) noexcept {
    return static_cast<size_t>(len) > kAaSsoCapacity
               ? static_cast<int64_t>(len) + 1   // + the NUL std::string keeps
               : 0;
}

// One group's ARRAY_AGG elements. Exactly one value lane is populated (the one
// aa_store_of picks); `nulls` is parallel to it and is the authoritative element
// count. NULLs are kept as elements — every other aggregate skips them, but
// ARRAY_AGG(col) over [1, NULL] is [1, NULL], not [1]. Null positions still push
// a placeholder into the value lane so the two stay index-aligned.
//
// Non-copyable and move-only: the destructor returns this state's charge to the
// global budget, so a copy would double-release. (GBLanes, which holds these,
// is already move-only for the same reason via QuantileState.)
struct GBArrayAggState {
    std::vector<int64_t>     raws;
    std::vector<__int128>    i128s;
    std::vector<std::string> strs;
    std::vector<uint8_t>     nulls;   // 1 == element is NULL
    // The two halves of this state's budget charge, tracked apart because a
    // merge TRANSFERS the heap half (the strings change owner, not owner-count)
    // while re-charging the capacity half on the destination.
    int64_t vec_charged  = 0;         // reserved capacity: nulls + the live lane
    int64_t heap_charged = 0;         // element strings' out-of-header bytes
    size_t  cap          = 0;         // reserved elements (nulls and lane agree)
    bool    overflowed   = false;     // budget refused an append; raised at finalize

    GBArrayAggState() noexcept = default;
    GBArrayAggState(const GBArrayAggState&) = delete;
    GBArrayAggState& operator=(const GBArrayAggState&) = delete;

    GBArrayAggState(GBArrayAggState&& o) noexcept
        : raws(std::move(o.raws)), i128s(std::move(o.i128s)),
          strs(std::move(o.strs)), nulls(std::move(o.nulls)),
          vec_charged(o.vec_charged), heap_charged(o.heap_charged),
          cap(o.cap), overflowed(o.overflowed) {
        o.vec_charged = 0; o.heap_charged = 0; o.cap = 0;
    }

    GBArrayAggState& operator=(GBArrayAggState&& o) noexcept {
        if (this != &o) {
            aa_budget_give(vec_charged + heap_charged);
            raws = std::move(o.raws); i128s = std::move(o.i128s);
            strs = std::move(o.strs); nulls = std::move(o.nulls);
            vec_charged = o.vec_charged; heap_charged = o.heap_charged;
            cap = o.cap; overflowed = o.overflowed;
            o.vec_charged = 0; o.heap_charged = 0; o.cap = 0;
        }
        return *this;
    }

    ~GBArrayAggState() noexcept {
        aa_budget_give(vec_charged + heap_charged);
        vec_charged = 0; heap_charged = 0;
    }

    size_t size() const noexcept { return nulls.size(); }

    // Bytes one element costs in the nulls lane plus the live value lane. For
    // the string lane this is the std::string HEADER only — its heap bytes are
    // charged per string, where the length is known.
    static inline int64_t _elem_bytes(AAStore st) noexcept {
        switch (st) {
            case AAStore::Raw:  return 1 + static_cast<int64_t>(sizeof(int64_t));
            case AAStore::I128: return 1 + static_cast<int64_t>(sizeof(__int128));
            case AAStore::Str:  return 1 + static_cast<int64_t>(sizeof(std::string));
        }
        return 1 + static_cast<int64_t>(sizeof(int64_t));
    }

    // Reserve room for `need` elements, charging the growth to the global
    // budget. Doubling, so the charge is amortized. Reserving both lanes here
    // (rather than letting push_back grow them) is what keeps `cap` an honest
    // record of what has been charged. Returns false and latches `overflowed`
    // when the budget refuses — nothing is reserved and nothing is charged.
    inline bool _reserve(AAStore st, size_t need) noexcept {
        if (need <= cap) return true;
        size_t new_cap = cap == 0 ? 8 : cap * 2;
        while (new_cap < need) new_cap *= 2;
        const int64_t delta = static_cast<int64_t>(new_cap - cap) * _elem_bytes(st);
        if (!aa_budget_take(delta)) { overflowed = true; return false; }
        nulls.reserve(new_cap);
        switch (st) {
            case AAStore::Raw:  raws.reserve(new_cap); break;
            case AAStore::I128: i128s.reserve(new_cap); break;
            case AAStore::Str:  strs.reserve(new_cap); break;
        }
        cap = new_cap;
        vec_charged += delta;
        return true;
    }

    // Append one element. Returns false once the budget refuses (and latches
    // `overflowed`) so callers stop copying bytes into a doomed group.
    //
    // A long element string takes its heap charge here, one atomic per string
    // rather than per doubling. That is deliberate: the charge accompanies a
    // real malloc of the same bytes, which costs more than the fetch_add does,
    // and the alternative (reserving heap in geometric blocks like capacity)
    // would over-charge by up to 2x and halve the usable budget for exactly the
    // long-string workload the guard exists for. Short strings live in the
    // header and pay nothing extra — see aa_string_heap_bytes.
    inline bool push(AAStore st, bool is_null, int64_t raw, __int128 big,
                     const char* sp, uint32_t slen) noexcept {
        if (nulls.size() == cap && !_reserve(st, nulls.size() + 1)) return false;
        if (st == AAStore::Str && !is_null) {
            const int64_t heap = aa_string_heap_bytes(slen);
            if (heap != 0) {
                if (!aa_budget_take(heap)) { overflowed = true; return false; }
                heap_charged += heap;
            }
        }
        nulls.push_back(is_null ? 1 : 0);
        switch (st) {
            case AAStore::Raw:  raws.push_back(is_null ? 0 : raw); break;
            case AAStore::I128: i128s.push_back(is_null ? static_cast<__int128>(0) : big); break;
            case AAStore::Str:
                if (is_null) strs.emplace_back();
                else strs.emplace_back(sp, slen);
                break;
        }
        return true;
    }

    // Concatenate `src`'s elements onto this state, draining it — `src` is
    // released right after the merge, so its element strings are MOVED, never
    // copied. Returns false (latching `overflowed`) when the budget refuses the
    // destination's growth; `src` is left untouched in that case.
    //
    // The moved strings' heap bytes are TRANSFERRED, not re-charged: the bytes
    // changed owner, not owner-count, so the global counter must not move for
    // them. Only the destination's capacity growth is a new charge; the source's
    // own capacity is returned when it is destroyed.
    inline bool append_from(AAStore st, GBArrayAggState& src) noexcept {
        if (src.overflowed) overflowed = true;
        const size_t take = src.size();
        if (take == 0) return true;
        if (!_reserve(st, nulls.size() + take)) return false;
        nulls.insert(nulls.end(), src.nulls.begin(), src.nulls.end());
        switch (st) {
            case AAStore::Raw:
                raws.insert(raws.end(), src.raws.begin(), src.raws.end());
                break;
            case AAStore::I128:
                i128s.insert(i128s.end(), src.i128s.begin(), src.i128s.end());
                break;
            case AAStore::Str:
                strs.insert(strs.end(),
                            std::make_move_iterator(src.strs.begin()),
                            std::make_move_iterator(src.strs.end()));
                break;
        }
        heap_charged += src.heap_charged;
        src.heap_charged = 0;
        return true;
    }
};


inline GBKind gb_kind_of(const AggSpec2& sp, const AggColMeta& m) {
    switch (sp.fn) {
        case AggFn::CountStar:     return GBKind::Rows;
        case AggFn::Count:         return GBKind::Valid;
        case AggFn::CountDistinct: return GBKind::CountDistinct;
        case AggFn::ArrayAgg:      return GBKind::ArrayAgg;
        case AggFn::CidrAgg:       return GBKind::CidrAgg;
        case AggFn::Sum:
            if (m.type == DRAKEN_DECIMAL128) return GBKind::SumD128;
            return m.is_float ? GBKind::SumF : GBKind::SumI;
        case AggFn::Avg:
            if (m.type == DRAKEN_DECIMAL128) return GBKind::AvgD128;
            return m.is_float ? GBKind::AvgF : GBKind::AvgI;
        case AggFn::Min:
        case AggFn::Max:
        case AggFn::AnyValue:   // always the min-direction lane — see AggFn::AnyValue
            // A pair's eligibility (fn, type, partner) is minmax_pair_check's, at capture.
            if (sp.minmax_partner == kMinMaxPairOwner) return GBKind::MinMaxPair;
            if (sp.minmax_partner != kMinMaxUnpaired) return GBKind::MinMaxPartner;
            if (m.is_string) return GBKind::MinMaxStr;
            if (m.type == DRAKEN_DECIMAL128 || m.type == DRAKEN_UUID) return GBKind::MinMaxD128;
            return GBKind::MinMaxNum;
        case AggFn::Stddev:
            return GBKind::Stddev;
        case AggFn::StddevSamp:
            return GBKind::StddevSamp;
        case AggFn::VarPop:
            return GBKind::VarPop;
        case AggFn::VarSamp:
            return GBKind::VarSamp;
        case AggFn::Quantile:
            return sp.quantile_owner == kQuantileOwnsBuffer ? GBKind::Quantile
                                                            : GBKind::QuantileShared;
        case AggFn::ApproxCountDistinct:
            return GBKind::ApproxCountDistinct;
        case AggFn::ApproxPercentile:
            return GBKind::ApproxPercentile;
        case AggFn::Corr:
            return GBKind::Corr;
    }
    return GBKind::Rows;   // unreachable
}

// Exact 16-byte lane values (DECIMAL128 sums/extremes) as a DECIMAL128 column
// carrying the operand's own descriptor (the raw unscaled domain is closed
// under addition; int128 overflow at any real scale is astronomically out of
// range). NULL where valid[i] == 0 (valid == nullptr → all valid).
// `out_type` DRAKEN_DECIMAL128 copies the lanes as-is; DRAKEN_UUID turns each order
// key (agg2_read_i128) back into its 16 bytes.
inline CxxColumn emit_i128_lane_column(const __int128* vals, const int64_t* valid,
                                       uint32_t n, const LogicalType* logical,
                                       DrakenType out_type) {
    size_t alloc_n = (n == 0 ? 1 : n);
    auto* data = static_cast<uint8_t*>(draken_malloc(alloc_n * 16u));
    size_t vbytes = (static_cast<size_t>(n) + 7) / 8;
    uint8_t* vbits = nullptr;
    for (uint32_t i = 0; i < n; ++i) {
        if (valid != nullptr && valid[i] == 0) {
            if (vbits == nullptr) {
                vbits = static_cast<uint8_t*>(draken_malloc(vbytes == 0 ? 1 : vbytes));
                std::memset(vbits, 0xFF, vbytes == 0 ? 1 : vbytes);
            }
            vbits[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7)));
            std::memset(data + static_cast<size_t>(i) * 16u, 0, 16u);
            continue;
        }
        if (out_type == DRAKEN_UUID)
            draken::ops::uuid_from_order_key(vals[i], data + static_cast<size_t>(i) * 16u);
        else
            std::memcpy(data + static_cast<size_t>(i) * 16u, &vals[i], 16u);
    }
    DrakenVector v;
    v.data = data; v.selection = draken_identity_sel(n); v.data_length = n; v.length = n;
    v.validity = vbits; v.type = out_type;
    v.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
    CxxColumn c;
    c.own = std::make_shared<VectorOwner>(v, OwnedBuffer<void>(data),
                                          OwnedBuffer<uint8_t>(vbits));
    c.own->logical_type = logical;
    c.view = c.own->vec;
    return c;
}

// Per-spec lane slices for one emit chunk of `n` groups. Only the pointers the
// spec's kind reads are set.
// A MIN/MAX pair's per-group state (GBKind::MinMaxPair): both order keys and the
// non-NULL count side by side, so one row touches one cache line, not one per lane.
struct GBMinMaxRec {
    uint64_t min_key;
    uint64_t max_key;
    int64_t  valid;
};
static_assert(sizeof(GBMinMaxRec) == 24 && std::is_trivially_copyable_v<GBMinMaxRec>,
              "GBMinMaxRec is a 24-byte trivially copyable lane record");

struct GBLaneView {
    const GBMinMaxRec* mm    = nullptr;   // MIN/MAX pair records (owner's, for a partner)
    bool               mm_max = false;    // which extreme of `mm` this spec emits
    const int64_t*     rows  = nullptr;
    const int64_t*     valid = nullptr;
    const int64_t*     i64   = nullptr;   // int sums / MIN-MAX raw containers
    const double*      f64   = nullptr;   // float sums / STDDEV+CORR Σx
    const double*      f64sq = nullptr;   // STDDEV+CORR Σx²
    const double*      f64y  = nullptr;   // CORR Σy
    const double*      f64yy = nullptr;   // CORR Σy²
    const double*      f64xy = nullptr;   // CORR Σxy
    const __int128*    i128  = nullptr;   // DECIMAL128 sums / extremes
    const GBStrExt*    sext  = nullptr;   // string extremes
    GBArrayAggState*   aa    = nullptr;   // ARRAY_AGG element lists
    const AggSpec2*    aa_spec = nullptr; // ARRAY_AGG DISTINCT/ORDER BY/LIMIT modifiers
    opteryx::roaring32::Roaring32* cidr = nullptr;   // CIDR_AGG per-group address sets
    opteryx::ungrouped::QuantileState* quantile = nullptr;   // MEDIAN/PERCENTILE_CONT per-group buffers
    const HllppSketch* hll = nullptr;     // APPROX_COUNT_DISTINCT per-group sketches
    TDigestPtr* td = nullptr;             // APPROX_PERCENTILE per-group sketches
    const AggSpec2* pct_spec = nullptr;   // APPROX_PERCENTILE / Quantile p (+ direction)
    unsigned quantile_width = 1;          // threads an exact-quantile select may use (ungrouped: query DOP)
};

// Steal a freshly-built column's owner into a unique_ptr for VectorOwner::child_owner.
// Safe ONLY for a column this call just created (use_count()==1): VectorOwner is
// move-constructible and its OwnedBuffers are unique_ptrs, so the husk left behind
// frees nothing. This reuses the real emitters for the child rather than growing a
// second copy of every per-type build.
inline std::unique_ptr<VectorOwner> aa_steal_owner(CxxColumn&& c) {
    return std::make_unique<VectorOwner>(std::move(*c.own));
}

// ankerl has no hash for __int128: fold the halves through its avalanching u64 mix.
struct AAI128Hash {
    using is_avalanching = void;
    uint64_t operator()(__int128 v) const noexcept {
        const auto u = static_cast<unsigned __int128>(v);
        return ankerl::unordered_dense::detail::hash_int(
            static_cast<uint64_t>(u) ^ ankerl::unordered_dense::detail::hash_int(static_cast<uint64_t>(u >> 64)));
    }
};

// Apply DISTINCT → ORDER BY → LIMIT to one group's element list, in that order.
// Matches SQL evaluation order: DISTINCT collapses duplicates, ORDER BY sorts what
// survives, LIMIT truncates last. `idx` is rewritten to the surviving element
// positions so the caller can gather from whichever value lane is live.
inline void aa_finalize_group(const AggSpec2& sp, AAStore st,
                              const GBArrayAggState& A, std::vector<uint32_t>& idx) {
    const uint32_t n = static_cast<uint32_t>(A.size());
    idx.clear();
    idx.reserve(n);
    for (uint32_t i = 0; i < n; ++i) idx.push_back(i);

    if (sp.aa_distinct) {
        // First-seen wins (the order the rows arrived), so an unordered
        // ARRAY_AGG(DISTINCT x) keeps its first occurrence like the serial plan.
        // NULL is one distinct element, not one per row.
        std::vector<uint32_t> keep;
        keep.reserve(idx.size());
        bool seen_null = false;
        ankerl::unordered_dense::set<int64_t> seen_raw;
        ankerl::unordered_dense::set<__int128, AAI128Hash> seen_i128;
        ankerl::unordered_dense::set<std::string_view> seen_str;
        for (uint32_t i : idx) {
            if (A.nulls[i]) {
                if (seen_null) continue;
                seen_null = true;
                keep.push_back(i);
                continue;
            }
            bool fresh = false;
            switch (st) {
                case AAStore::Raw:  fresh = seen_raw.insert(A.raws[i]).second; break;
                case AAStore::I128: fresh = seen_i128.insert(A.i128s[i]).second; break;
                case AAStore::Str:
                    fresh = seen_str.insert(std::string_view(A.strs[i])).second;
                    break;
            }
            if (fresh) keep.push_back(i);
        }
        idx.swap(keep);
    }

    if (sp.aa_ordered) {
        // NULLs sort last in both directions (they carry no order key), matching
        // the ORDER BY the aggregate's own modifier expresses.
        const bool desc = sp.aa_descending;
        std::stable_sort(idx.begin(), idx.end(), [&](uint32_t a, uint32_t b) {
            if (A.nulls[a] != A.nulls[b]) return A.nulls[a] < A.nulls[b];
            if (A.nulls[a]) return false;
            switch (st) {
                case AAStore::Raw:
                    return desc ? A.raws[a] > A.raws[b] : A.raws[a] < A.raws[b];
                case AAStore::I128:
                    return desc ? A.i128s[a] > A.i128s[b] : A.i128s[a] < A.i128s[b];
                case AAStore::Str:
                    return desc ? A.strs[a] > A.strs[b] : A.strs[a] < A.strs[b];
            }
            return false;
        });
    }

    if (sp.aa_limit >= 0 && static_cast<int64_t>(idx.size()) > sp.aa_limit)
        idx.resize(static_cast<size_t>(sp.aa_limit));
}

// Emit ARRAY_AGG as a DRAKEN_ARRAY column: `data` is an int32 offsets buffer of
// n+1 entries and the elements live in a flat child vector hung off
// VectorOwner::child_owner (parent-owns-child RAII — the layout
// make_array_from_sequence builds and cxx_column_child_vec reads).
//
// The ARRAY rows themselves are never NULL: a group exists because it has rows, and
// LIMIT 0 yields an empty list, which is `[]` and not NULL. Element-level NULLs ride
// the child's validity bitmap.
inline CxxColumn emit_array_lane_column(const AggColMeta& meta, const AggSpec2& sp,
                                        GBArrayAggState* states, uint32_t n,
                                        ErrCtx& err) {
    for (uint32_t g = 0; g < n; ++g) {
        if (!states[g].overflowed) continue;
        err.code = 1;
        // Deliberately does NOT suggest the aggregate's own LIMIT: ARRAY_AGG's
        // DISTINCT/ORDER BY/LIMIT modifiers all apply at finalize, AFTER every
        // element has been buffered, so they reduce the OUTPUT and never the
        // memory this budget guards. Only reading fewer rows into the aggregate
        // does that.
        // Names the budget, quotes no figure — see kQuantileCapExceededMsg for why
        // a literal limit in the text is a copy that a differently-configured
        // build silently falsifies.
        err.msg = "ARRAY_AGG — buffered elements exceeded the memory "
                  "budget (see @@array_agg_memory_budget_bytes). Filter the input or "
                  "narrow the groups so fewer rows reach the aggregate; ARRAY_AGG's "
                  "own LIMIT will not help, it truncates the finished list rather "
                  "than what is buffered.";
        return CxxColumn{};
    }

    const AAStore st = aa_store_of(meta.type);
    const size_t off_bytes = (static_cast<size_t>(n) + 1) * sizeof(int32_t);
    int32_t* offsets = static_cast<int32_t*>(draken_malloc(off_bytes));
    offsets[0] = 0;

    // Pass 1: finalize each group and flatten the survivors into child lanes.
    std::vector<int64_t>     craw;
    std::vector<__int128>    ci128;
    std::vector<std::string> cstr;
    std::vector<uint8_t>     cvalid;   // 0 == element is NULL
    std::vector<uint32_t>    idx;
    for (uint32_t g = 0; g < n; ++g) {
        GBArrayAggState& A = states[g];
        aa_finalize_group(sp, st, A, idx);
        for (uint32_t i : idx) {
            cvalid.push_back(A.nulls[i] ? 0 : 1);
            switch (st) {
                case AAStore::Raw:  craw.push_back(A.raws[i]); break;
                case AAStore::I128: ci128.push_back(A.i128s[i]); break;
                case AAStore::Str:  cstr.push_back(A.strs[i]); break;
            }
        }
        offsets[g + 1] = offsets[g] + static_cast<int32_t>(idx.size());
    }

    const uint32_t total = static_cast<uint32_t>(cvalid.size());
    CxxColumn child_col;
    switch (st) {
        case AAStore::Raw:
            child_col = emit_fixed_column(craw.data(), cvalid.data(), total,
                                          meta.type, meta.logical, err);
            if (err.code != 0) return CxxColumn{};
            break;
        case AAStore::I128: {
            // emit_i128_lane_column reads a per-row int64 "valid" lane, not the
            // uint8 flags the other emitters take.
            std::vector<int64_t> v64(total);
            for (uint32_t i = 0; i < total; ++i) v64[i] = cvalid[i];
            child_col = emit_i128_lane_column(ci128.data(), v64.data(), total,
                                              meta.logical, DRAKEN_DECIMAL128);
            break;
        }
        case AAStore::Str: {
            std::vector<int64_t> v64(total);
            for (uint32_t i = 0; i < total; ++i) v64[i] = cvalid[i];
            child_col = emit_string_lane_column(meta, cstr.data(), v64.data(), total);
            break;
        }
    }

    DrakenVector v;
    v.data = offsets; v.selection = draken_identity_sel(n); v.data_length = n; v.length = n;
    v.validity = nullptr; v.type = DRAKEN_ARRAY;
    v.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
    CxxColumn c;
    c.own = std::make_shared<VectorOwner>(v, OwnedBuffer<void>(offsets),
                                          OwnedBuffer<uint8_t>(nullptr));
    c.own->child_owner = aa_steal_owner(std::move(child_col));
    c.view = c.own->vec;
    return c;
}

// One ARRAY<VARCHAR> of CIDR blocks per group.
//
// NEVER NULL. A group whose addresses were every one of them NULL emits an
// EMPTY array, not a NULL one: the answer to "which addresses did this group
// hold" is a set, and the empty set is a real answer. That differs from
// MIN/SUM, where no values means no value is defined — hence no `valid` lane
// for this kind (see gb_lanes_resize).
inline CxxColumn emit_cidr_lane_column(opteryx::roaring32::Roaring32* states,
                                       uint32_t n, ErrCtx& err) {
    // Collection budget first. A set that stopped accepting addresses describes
    // FEWER addresses than the data held, so every block derived from it would
    // be well-formed, confident and wrong — and smaller, which is the direction
    // nothing downstream can detect.
    for (uint32_t g = 0; g < n; ++g) {
        if (!states[g].overflowed) continue;
        err.code = 1;
        // Names the budget, quotes no figure. `err.msg` is a const char*, so a
        // computed string would dangle; a hardcoded "512MB" would be worse still
        // — it is a second copy of the limit that a build with a different
        // constant silently falsifies, sending the reader to tune a number
        // nothing enforces. The variable IS the discoverable figure.
        err.msg = "CIDR_AGG — the address sets exceeded the state "
                  "memory budget (see @@cidr_agg_state_budget_bytes). Narrow the "
                  "groups or filter the input so fewer DISTINCT addresses reach the "
                  "aggregate; repeated addresses cost nothing, the set dedups on "
                  "insert, so only the distinct count counts against this.";
        return CxxColumn{};
    }

    // Built into vectors first and copied into draken buffers only once success
    // is certain: the emit budget can refuse partway through, and allocating the
    // offsets up front would mean a raw buffer to free on every error path.
    std::vector<std::string> cstr;
    std::vector<int32_t> offs(static_cast<size_t>(n) + 1, 0);
    char buf[opteryx::cidr::kMaxCidrTextBytes];
    int64_t charged = 0;
    bool over = false;

    for (uint32_t g = 0; g < n && !over; ++g) {
        opteryx::cidr::emit_cidrs(states[g], [&](uint32_t base, uint8_t prefix) {
            // Charge the EXACT text length before rendering it — cidr_text_length
            // predicts what format_cidr will write, so the budget is never
            // discovered to be blown only after the bytes exist.
            const int64_t need = opteryx::cidr::cidr_text_length(base, prefix);
            if (!opteryx::cidr::emit_budget_take(need)) { over = true; return false; }
            charged += need;
            const uint32_t len = opteryx::cidr::format_cidr(base, prefix, buf);
            cstr.emplace_back(buf, len);
            return true;
        });
        // int32 offsets cannot overflow here: the emit budget caps the block
        // count at 512MB / 9 bytes ~= 59.6M, two orders below INT32_MAX. Without
        // that budget the degenerate input (2^31 blocks) would exceed it by one.
        offs[g + 1] = static_cast<int32_t>(cstr.size());
    }

    opteryx::cidr::emit_budget_give(charged);
    if (over) {
        err.code = 1;
        err.msg = "CIDR_AGG — the emitted CIDR list exceeded the "
                  "output budget (see @@cidr_agg_emit_budget_bytes). This is a "
                  "SEPARATE limit from the state budget and fitting in memory does "
                  "not imply fitting here: the worst case is half-density input "
                  "(every other address), where no block can be folded and the "
                  "cover is one /32 per address.";
        return CxxColumn{};
    }

    const uint32_t total = static_cast<uint32_t>(cstr.size());
    std::vector<int64_t> v64(total == 0 ? 1 : total, 1);   // no element is ever NULL
    AggColMeta smeta;
    smeta.type = DRAKEN_VARCHAR;   // the ELEMENT type, not the operand's UINT32
    CxxColumn child_col = emit_string_lane_column(smeta, cstr.data(), v64.data(), total);

    const size_t off_bytes = (static_cast<size_t>(n) + 1) * sizeof(int32_t);
    int32_t* offsets = static_cast<int32_t*>(draken_malloc(off_bytes));
    std::memcpy(offsets, offs.data(), off_bytes);
    DrakenVector v;
    v.data = offsets; v.selection = draken_identity_sel(n); v.data_length = n; v.length = n;
    v.validity = nullptr; v.type = DRAKEN_ARRAY;
    v.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
    CxxColumn c;
    c.own = std::make_shared<VectorOwner>(v, OwnedBuffer<void>(offsets),
                                          OwnedBuffer<uint8_t>(nullptr));
    c.own->child_owner = aa_steal_owner(std::move(child_col));
    c.view = c.own->vec;
    return c;
}

// One aggregate output column over `n` groups from columnar lanes.
inline CxxColumn emit_lane_column(const AggColMeta& meta, GBKind kind,
                                  const GBLaneView& L, uint32_t n, ErrCtx& err) {
    std::vector<uint8_t> ok;
    auto valid_ok = [&]() -> const uint8_t* {
        ok.resize(n);
        for (uint32_t i = 0; i < n; ++i) ok[i] = L.valid[i] > 0 ? 1 : 0;
        return ok.data();
    };
    switch (kind) {
        case GBKind::Rows:
            return emit_fixed_column(L.rows, nullptr, n, DRAKEN_INT64, nullptr, err);
        case GBKind::Valid:
        case GBKind::CountDistinct:
            // COUNT(col) / COUNT(DISTINCT col) over zero valid rows is 0, not NULL.
            return emit_fixed_column(L.valid, nullptr, n, DRAKEN_INT64, nullptr, err);
        case GBKind::SumI: {
            // exact integer sums (int64 overflow already failed loud at accumulate).
            if (meta.type != DRAKEN_DECIMAL)
                return emit_fixed_column(L.i64, valid_ok(), n, DRAKEN_INT64, nullptr, err);
            // DECIMAL keeps its scale at precision 18 - see kDecimalSumBound.
            if (meta.logical == nullptr) {
                err.code = 1;
                err.msg = "SUM(DECIMAL): operand carries no scale descriptor — "
                          "fail loud, never a mis-scaled sum";
                return CxxColumn{};
            }
            for (uint32_t i = 0; i < n; ++i) {
                if (L.valid[i] > 0 && !decimal_sum_fits(L.i64[i])) {
                    err.code = 1;
                    err.msg = kDecimalSumOverflowMsg;
                    return CxxColumn{};
                }
            }
            return emit_fixed_column(L.i64, valid_ok(), n, DRAKEN_DECIMAL,
                                     decimal_sum_logical(*meta.logical), err);
        }
        case GBKind::SumF:
            // The f64 lane's bits ARE the FLOAT64 output bits — reinterpret, no
            // intermediate copy (emit_fixed_column bulk-copies 8-byte lanes).
            return emit_fixed_column(reinterpret_cast<const int64_t*>(L.f64),
                                     valid_ok(), n, DRAKEN_FLOAT64, nullptr, err);
        case GBKind::SumD128: {
            // DECIMAL128 keeps its scale at precision 38 - see kDecimal128SumBound.
            if (meta.logical == nullptr) {
                err.code = 1;
                err.msg = "SUM(DECIMAL): operand carries no scale descriptor — "
                          "fail loud, never a mis-scaled sum";
                return CxxColumn{};
            }
            for (uint32_t i = 0; i < n; ++i) {
                if (L.valid[i] > 0 && !decimal128_sum_fits(L.i128[i])) {
                    err.code = 1;
                    err.msg = kDecimal128SumOverflowMsg;
                    return CxxColumn{};
                }
            }
            return emit_i128_lane_column(L.i128, L.valid, n,
                                         decimal_sum_logical(*meta.logical, kDecimal128SumPrecision),
                                         DRAKEN_DECIMAL128);
        }
        case GBKind::MinMaxD128:
            return emit_i128_lane_column(L.i128, L.valid, n, meta.logical,
                                         meta.type == DRAKEN_UUID ? DRAKEN_UUID : DRAKEN_DECIMAL128);
        case GBKind::AvgI:
        case GBKind::AvgF:
        case GBKind::AvgD128: {
            // DECIMAL operands accumulated EXACT raw integer sums; the average is
            // raw/valid rescaled by the operand's own descriptor scale.
            double denom_scale = 1.0;
            if (meta.type == DRAKEN_DECIMAL || meta.type == DRAKEN_DECIMAL128) {
                if (meta.logical == nullptr) {
                    err.code = 1;
                    err.msg = "AVG(DECIMAL): operand carries no scale descriptor — "
                              "fail loud, never a mis-scaled average";
                    return CxxColumn{};
                }
                denom_scale = std::pow(10.0, static_cast<double>(meta.logical->scale));
            }
            std::vector<int64_t> raws(n, 0);
            const uint8_t* okp = valid_ok();
            for (uint32_t i = 0; i < n; ++i) {
                if (okp[i] == 0) continue;
                // AvgI and AvgD128 both sum in the exact int128 lane — the
                // AVERAGE must survive sums that exceed INT64 (AVG(UserID)
                // over 99M hash-scale ids is a real workload).
                if (kind == GBKind::AvgD128 && L.i128[i] == kI128SumPoison) {
                    err.code = 1;
                    err.msg = kDecimal128AvgOverflowMsg;
                    return CxxColumn{};
                }
                double num = (kind == GBKind::AvgF) ? L.f64[i]
                                                    : static_cast<double>(L.i128[i]);
                double a = num / static_cast<double>(L.valid[i]) / denom_scale;
                std::memcpy(&raws[i], &a, sizeof(double));
            }
            return emit_fixed_column(raws.data(), okp, n, DRAKEN_FLOAT64, nullptr, err);
        }
        case GBKind::MinMaxNum:
            return emit_fixed_column(L.i64, valid_ok(), n, meta.type, meta.logical, err);
        case GBKind::MinMaxPair:
        case GBKind::MinMaxPartner: {
            // The pair's record (lane_view: this spec's own, or its owner's) read in
            // THIS spec's direction; the raw container is the order key inverted.
            std::vector<int64_t> raws(n, 0);
            ok.resize(n);
            for (uint32_t i = 0; i < n; ++i) {
                const GBMinMaxRec& r = L.mm[i];
                ok[i] = r.valid > 0 ? 1 : 0;
                if (ok[i]) raws[i] = gb_mm_raw(meta.type, L.mm_max ? r.max_key : r.min_key);
            }
            return emit_fixed_column(raws.data(), ok.data(), n, meta.type, meta.logical, err);
        }
        case GBKind::MinMaxStr:
            return emit_string_lane_column(meta, L.sext, L.valid, n);
        case GBKind::ArrayAgg:
            return emit_array_lane_column(meta, *L.aa_spec, L.aa, n, err);
        case GBKind::CidrAgg:
            return emit_cidr_lane_column(L.cidr, n, err);
        case GBKind::Stddev: {
            // Population variance: E[x^2] - E[x]^2, clamped to 0 (float rounding
            // can push a near-zero true variance slightly negative, which would
            // otherwise NaN the sqrt). Always DOUBLE, regardless of operand type.
            std::vector<int64_t> raws(n, 0);
            const uint8_t* okp = valid_ok();
            for (uint32_t i = 0; i < n; ++i) {
                if (okp[i] == 0) continue;
                double cnt = static_cast<double>(L.valid[i]);
                double mean = L.f64[i] / cnt;
                double variance = (L.f64sq[i] / cnt) - (mean * mean);
                if (variance < 0.0) variance = 0.0;
                double sd = std::sqrt(variance);
                std::memcpy(&raws[i], &sd, sizeof(double));
            }
            return emit_fixed_column(raws.data(), okp, n, DRAKEN_FLOAT64, nullptr, err);
        }
        case GBKind::VarPop: {
            // Same population-variance formula as GBKind::Stddev, without the
            // final sqrt — see that case for the clamp rationale.
            std::vector<int64_t> raws(n, 0);
            const uint8_t* okp = valid_ok();
            for (uint32_t i = 0; i < n; ++i) {
                if (okp[i] == 0) continue;
                double cnt = static_cast<double>(L.valid[i]);
                double mean = L.f64[i] / cnt;
                double variance = (L.f64sq[i] / cnt) - (mean * mean);
                if (variance < 0.0) variance = 0.0;
                std::memcpy(&raws[i], &variance, sizeof(double));
            }
            return emit_fixed_column(raws.data(), okp, n, DRAKEN_FLOAT64, nullptr, err);
        }
        case GBKind::StddevSamp:
        case GBKind::VarSamp: {
            // Sample (Bessel-corrected) variance: N/(N-1) * population variance —
            // algebraically identical to (Σx² - N·mean²)/(N-1), computed by
            // scaling the already-clamped population variance so the clamp still
            // holds. Undefined below 2 valid rows (N-1 == 0): NULL, not a
            // divide-by-zero or 0 — matches DuckDB/the SQL standard, unlike
            // GBKind::Stddev/VarPop, which ARE defined at N==1 (variance 0).
            std::vector<int64_t> raws(n, 0);
            std::vector<uint8_t> okp(n, 0);
            for (uint32_t i = 0; i < n; ++i) {
                if (L.valid[i] < 2) continue;
                okp[i] = 1;
                double cnt = static_cast<double>(L.valid[i]);
                double mean = L.f64[i] / cnt;
                double variance = (L.f64sq[i] / cnt) - (mean * mean);
                if (variance < 0.0) variance = 0.0;
                double sample_variance = variance * (cnt / (cnt - 1.0));
                double out_val = (kind == GBKind::StddevSamp) ? std::sqrt(sample_variance)
                                                               : sample_variance;
                std::memcpy(&raws[i], &out_val, sizeof(double));
            }
            return emit_fixed_column(raws.data(), okp.data(), n, DRAKEN_FLOAT64, nullptr, err);
        }
        case GBKind::Corr: {
            // NULL-ness is NOT just valid==0: a group with pairs but zero
            // variance in either operand has no defined correlation — its own
            // okp copy, not the shared valid_ok() view.
            std::vector<int64_t> raws(n, 0);
            std::vector<uint8_t> okp(n, 0);
            for (uint32_t i = 0; i < n; ++i) {
                double r;
                if (!corr_finalize(static_cast<double>(L.valid[i]), L.f64[i],
                                   L.f64sq[i], L.f64y[i], L.f64yy[i], L.f64xy[i], r))
                    continue;
                okp[i] = 1;
                std::memcpy(&raws[i], &r, sizeof(double));
            }
            return emit_fixed_column(raws.data(), okp.data(), n, DRAKEN_FLOAT64, nullptr, err);
        }
        case GBKind::Quantile:
        case GBKind::QuantileShared: {
            // Per-group state, not a fixed lane — null-ness is the state's own
            // `size == 0` (zero non-null values seen), not a parallel valid[]
            // array (Quantile never allocates one — see gb_lanes_resize). A
            // QuantileShared view points at its owner's states (lane_view); the
            // selection reorders them, which a later read of the same buffer
            // tolerates (finalize_quantile selects over the whole buffer).
            const double p = L.pct_spec->percentile;
            const bool desc = L.pct_spec->quantile_descending;
            std::vector<int64_t> raws(n, 0);
            std::vector<uint8_t> okp(n, 0);
            for (uint32_t i = 0; i < n; ++i) {
                if (L.quantile[i].size == 0) continue;
                okp[i] = 1;
                double q = L.quantile[i].finalize_quantile(p, desc, L.quantile_width);
                std::memcpy(&raws[i], &q, sizeof(double));
            }
            return emit_fixed_column(raws.data(), okp.data(), n, DRAKEN_FLOAT64, nullptr, err);
        }
        case GBKind::ApproxCountDistinct: {
            // Never NULL, matching exact CountDistinct: an empty group is 0.
            std::vector<int64_t> raws(n);
            for (uint32_t i = 0; i < n; ++i)
                raws[i] = static_cast<int64_t>(L.hll[i].estimate());
            return emit_fixed_column(raws.data(), nullptr, n, DRAKEN_INT64, nullptr, err);
        }
        case GBKind::ApproxPercentile: {
            double q = L.pct_spec->percentile;
            std::vector<int64_t> raws(n, 0);
            std::vector<uint8_t> okp(n, 0);
            for (uint32_t i = 0; i < n; ++i) {
                if (td_size(L.td[i].h) == 0) continue;
                okp[i] = 1;
                double val = td_quantile(L.td[i].h, q);
                std::memcpy(&raws[i], &val, sizeof(double));
            }
            return emit_fixed_column(raws.data(), okp.data(), n, DRAKEN_FLOAT64, nullptr, err);
        }
    }
    return CxxColumn{};   // unreachable
}


// Mark which PHYSICAL dict slots are referenced by at least one VALID logical
// row — one cheap O(rows) pass, no hashing, no set probes. The dict-shape fast
// paths then do their expensive work once per marked slot instead of per row.
inline void mark_referenced_valid(const DrakenVector& v, std::vector<uint8_t>& ref) {
    ref.assign(v.data_length, 0);
    for (uint32_t i = 0; i < v.length; ++i) {
        if (sort_row_valid(v, i)) ref[v.selection[i]] = 1;
    }
}

// Rebuild the key COLUMNS from the serialized keys (GROUP BY output). Walks every
// group's buffer once per key column; strings get a canonical consolidated block.
struct KeyColMeta {
    DrakenType type = DRAKEN_INT64;
    const LogicalType* logical = nullptr;
    bool captured = false;
};

// ---- shared partitioned-dedup machinery (GroupBy + ungrouped COUNT DISTINCT) -------

// PARTITION BITS (2026-09-26). The partition is hash bits [32, 38), NOT the top
// bits. carchar's SIMD tag is bits 57..63 (key_tag, shared by parvi and medius);
// when the partition was the top 6 bits (58..63) every key in a partition shared 6
// of the 7 tag bits, the tag scan matched ~half the occupied slots and each match
// paid a full hash compare. MEASURED (docs/GROUPBY_SCALING_LIMITS_ASSESSMENT.md,
// interleaved, results identical): COUNT(DISTINCT UserID) 0.71-0.74x, GROUP BY
// UserID 0.84-0.86x, GROUP BY URL 0.93-0.96x at DOP 4 and 16. The bit budget is
// pinned by the static_asserts after kGBMergeMaxBuckets — every range that picks a
// slot, bucket, group or tag from the same hash must stay disjoint.
constexpr size_t kGBParts = 64;
constexpr int kGBPartBits = 6;
constexpr int kGBPartShift = 32;
static_assert(kGBParts == (size_t(1) << kGBPartBits), "kGBParts must be 2^kGBPartBits");
// THE partition of a hash. Every partitioned structure (GroupBySink tables, the
// dict path, ungrouped COUNT(DISTINCT), DistinctSink, WindowTopK) must use this and
// nothing else — they share kGBParts and must agree on the layout.
inline size_t gb_part(const draken::ops::KeyId128& h);
inline size_t gb_part(uint64_t h) {
    return static_cast<size_t>((h >> kGBPartShift) & (kGBParts - 1));
}
inline size_t gb_part(const draken::ops::KeyId128& h) { return gb_part(h.lo); }
// Low-cardinality GROUP BY: when the planner's NDV estimate for the grouped
// key product is <= this, each partition fronts its CarcharIndex with a
// 64-slot ParviMap (4 group-selected groups of 16 — still a single SIMD-group
// probe per key; scratch/parvi_size_curve/bench.cpp). Overflow fires when a
// key's GROUP is full, not at 64 keys. At estimate <= 64 over 64 hash
// partitions the expected per-partition load is ~1, so a partition
// overflowing needs the estimate to be wrong by well over an order of
// magnitude — and then it one-shot promotes to its CarcharIndex (dense group
// ids preserved), so a misfire costs one drain of <= 64 entries per
// partition, never a wrong answer.
constexpr int64_t kGBParviGateNDV = 64;
// DISTINCT low-cardinality gate: DistinctSink deduplicates through ONE
// per-worker CarcharSet (no hash partitioning), so its parvi front set is a
// single 64-slot ParviSet. The gate sits below the measured p5=40 effective
// capacity (group-full can fire before 64) to keep the promote rate near
// zero. On overflow the set drains into the CarcharSet and the morsel's
// remaining rows rescan on the carchar path; the rows the parvi pass already
// marked new are kept, so dup-vs-new answers are unaffected.
constexpr int64_t kDistinctParviGateNDV = 16;
// DISTINCT probes one compressed key once per code when the morsel has at least this
// many rows per distinct value (GROUP BY's kGBDictMinRatio); below it, once per row.
constexpr uint32_t kDistinctDictMinRatio = 2;
// High-NDV adaptive flush: when a worker's TOTAL local group count passes this,
// its partitions are queued for the (parallel) merge and reset. Keeps the
// sink-side probe working set cache-resident on 90M-group aggregations —
// probes into an 11MB+ local table were the profiled Q33 wall. Low-cardinality
// aggregations never reach the cap: zero behavior change. Measured curve
// (Q33, 90M groups): 262144 → 2.21s, 131072 → 1.66s, 65536 → 1.62s,
// 32768 → 1.61s; 65536 picked (flat below it, fewer merge chunks).
// Re-swept per architecture 2026-10-04 (full ClickBench, M5 and i5-8500): 16k/32k
// lose on both (Q09/Q10/Q14/Q19, every round), 131k neutral — 65536 is not
// architecture-sensitive (docs/ARCH_AWARE_PERFORMANCE_TEST_PLAN.md §9).
constexpr size_t kGBFlushEntries = OPTERYX_GB_STRESS ? 8 : 65536;
// ADAPTIVE RAW MODE (2026-09-25). A worker whose local tables are not deduplicating
// stops probing them: at a flush, if the partitions hold more than this fraction of
// the rows sunk since the previous flush (groups / rows > 0.9 — nearly every row a
// new group even inside one window), every later row becomes a NEW local group with
// no probe, and the finalize merge — which dedups anyway — does all of the grouping.
// Sticky per worker.
// 0.9, not the POC's 0.3: MEASURED in the engine (ClickBench, interleaved). A flush
// window cannot see GLOBAL dedup — Q36 is 10% distinct overall yet looks poorly
// deduplicated per 65,536-group window, and at 0.3 it ran +26%; Q17/18 +29%. Raw mode
// only paid on near-unique keys (Q33 -43%, Q32 -13%), which 0.9 still catches.
constexpr double kGBRawSwitchRatio = OPTERYX_GB_STRESS ? 0.0 : 0.9;
// R4 CARDINALITY SIGNAL (docs/GROUPBY_REDESIGN_2026_10_12.md). Two estimates feed the
// mode decisions: the planner's (manifest NDV product, capped by the scans' rows —
// an UPPER bound for correlated keys) and a per-worker KMV sketch (K=1024, ~3%
// error) over the hashes of locally-new groups (every row in raw mode). The window
// ratio above stays the raw-mode trigger — a flush window cannot see global dedup, but
// local pre-aggregation only ever pays within a window, so that is the right question.
// What the estimates add:
//   * raw from the first morsel when the planner says the keys are near-unique
//     (estimate >= kGBRawSwitchRatio x scan rows: ClickBench Q31/Q32), instead of
//     paying one probed window per worker to find out;
//   * medius is never armed when the planner's estimate is far above its capacity
//     (kGBMidSkipNDV), sparing the doomed fill-and-promote of the first window;
//   * the sketch's union over the workers is the query's distinct-group estimate
//     (telemetry est_groups), the presize the ticket table (R9) needs.
// Raw mode stays STICKY and the sketch is NOT fed in raw mode: a per-row feed there
// cost ClickBench Q32 2-6% on x86 (2026-10-23, leave-one-out), and a window sketch
// that let a worker leave raw mode flapped on Q18 (18 entries, 18 exits) — a window's
// distinct ratio measured by a probe and by a sketch straddled the two thresholds. The
// estimate is therefore a LOWER bound once a worker goes raw (the merge's counts are
// exact and sizing never leans on it). Sink-side tables are never pre-sized from either
// estimate (feedback_hashtable_sizing).
// 64 partitions x 102 usable medius entries = ~6.5k groups per worker; an estimate past
// 10x that is not a medius-sized column.
constexpr int64_t kGBMidSkipNDV = 65536;
using GBKmv = draken::KmvSketch1024<draken::KmvHashFamily::kDrakenVectorHash>;
// Feed a locally-new group's hash to the worker's sketch: one compare against a
// register threshold once warm. Probe paths only — never per row in raw mode.
#define GB_R4_FEED(l, h) ((l).kmv.add(key_route(h)))
// RADIX-PARTITIONED MERGE (2026-09-25). A partition whose queued tables hold more
// than kGBMergeLeaf entries is merged in 2^k buckets of <= ~kGBMergeLeaf entries,
// chosen by hash bits [kGBMergeBucketShift, +k): pass 1 scatters every queued entry
// into its bucket (sequential reads, 2^k sequential write streams, no probe); pass 2
// merges one bucket at a time through a table small enough to stay in cache. The
// single merged table it replaces held ~1.5M groups on ClickBench Q33 — a DRAM (and
// TLB) miss per probe. Bits 40..51 keep clear of the partition (32..37), the parvi
// group select (53..54), the carchar tag (57..63) and slot bits (low bits): bucket
// bits inside the tag range would make every tag in a bucket identical and the
// SIMD tag filter useless.
// Re-swept per architecture 2026-10-04 (M5, i5-8500): no single value wins every
// query on either box (Q18 wants larger, Q13 smaller, Q33 flips sign between the
// two); 65536 is within ~1% of the best suite total on both.
constexpr size_t kGBMergeLeaf = OPTERYX_GB_STRESS ? 2 : 65536;
constexpr int kGBMergeBucketShift = 40;
constexpr size_t kGBMergeMaxBuckets = 4096;
// Hash-bit budget (see PARTITION BITS above). Slot bits: carchar indexes slots by
// the low log2(capacity) bits; group ids are uint32 (dict_gid, keyref rows), so no
// per-partition table reaches 2^32 slots and bits 32.. never feed a slot index.
// Merge tables are ~kGBMergeLeaf entries per bucket in practice. Parvi's group select is hard-coded as bits 53..54 in
// third_party/mabel/parvi/parvi.hpp (group_base); the carchar tag is bits 57..63
// (carchar_common.hpp key_tag). Keep these literals in step with those files.
constexpr int kGBParviGroupLo = 53, kGBParviGroupHi = 55;   // [lo, hi)
constexpr int kGBTagLo = 57;
constexpr int kGBMergeBucketBits = std::bit_width(kGBMergeMaxBuckets) - 1;
static_assert(kGBPartShift >= 32, "partition bits overlap table slot bits");
static_assert(kGBPartShift + kGBPartBits <= kGBMergeBucketShift,
              "partition bits overlap radix-merge bucket bits");
static_assert(kGBMergeBucketShift + kGBMergeBucketBits <= kGBParviGroupLo,
              "radix-merge bucket bits overlap parvi group-select bits");
static_assert(kGBParviGroupHi <= kGBTagLo, "parvi group-select bits overlap carchar tag");
constexpr size_t kGBArenaChunk = 1u << 20;   // 1 MiB key-arena chunks (string-key mode)

// ---- R9: shared ticket table (docs/GROUPBY_REDESIGN_2026_10_12.md §8.1, Xue & Marcus) ---
// ONE table shared by every worker maps a key hash to a dense TICKET: linear probing,
// a slot claimed by one compare-and-swap on its hash word, tickets handed out in
// per-worker ranges (kGBTicketRange at a time, so a worker's tickets are mostly
// consecutive). Each worker then aggregates into its OWN lanes indexed by ticket — no
// partition tables, no flush, no partition merge: at finalize the workers' lanes are
// summed per ticket and the groups emitted in ticket ranges, in parallel. What it
// removes is the duplicate discovery every worker does in the partitioned design (each
// worker finds every group it meets for itself; CPU roughly doubles from DOP 2 to 16 on
// a near-unique key) and the merge. What it needs is a presize — a shared table cannot
// be grown without stopping every worker — so the cardinality signal (R4) selects it
// from the PLANNER's estimate only. ⛔ A runtime fallback (the first flushed window's
// distinct ratio projected over the scan's rows) was built and deleted: on rugo
// datasets, whose manifests carry no cardinality sketch, it admitted ClickBench Q15
// (17.7M groups) and Q35 (9.9M), both tables filled, and the spill path cost 3.5x and
// 2.2x with +74% / +35% peak RSS (x86, 2026-10-23) — a window ratio is not an upper
// bound on groups when later rows keep bringing new keys. A table that fills regardless
// STOPS taking rows: the workers go back to the partitioned path and the ticket groups
// are folded into the partitions at finalize (ticket_collect), so a wrong planner
// estimate costs speed, never an answer.
//
// Scope of this first build: the row kinds (COUNT, SUM, AVG, numeric MIN/MAX) and
// COUNT(*), any key type (identity is the 64-bit hash, as everywhere in this sink; the
// winner of a slot writes the key's VALUE by ticket), DOP <= kGBTicketMaxDop (the paper
// and Pivot's numbers say SMT-wide hosts favour partitioning), estimate <=
// kGBTicketMaxGroups, no statistics seed, no DISTINCT operand. The dictionary code pass
// is skipped in this mode (it probes partitions per distinct code). x86 A/B before it
// is a default anywhere (architect, 2026-10-12): measured 2026-10-23 on the i5-8500 at
// DOP 4 with a planner estimate (hits_skene): Q08 -5%, Q09 -5.5%, Q30 -7%, Q35 -1%, RSS
// flat; inert without an estimate and above kGBTicketMaxDop. Kept as the mode R4 selects.
constexpr int      kGBTicketMaxDop    = 8;
constexpr uint64_t kGBTicketMaxGroups = uint64_t(16) << 20;
constexpr uint32_t kGBTicketRange     = 1024;
constexpr double   kGBTicketLoad      = 0.7;    // tickets never exceed this fraction of slots
constexpr uint32_t kGBTicketPending   = UINT32_MAX;
constexpr uint32_t kGBTicketNone      = UINT32_MAX;

struct GBTicketTable {
    size_t   cap = 0;              // slots (power of two)
    uint64_t mask = 0;
    uint32_t ticket_limit = 0;     // tickets ever issued < this (kGBTicketLoad x cap, range-aligned)
    std::unique_ptr<std::atomic<uint64_t>[]> slot_hash;     // 0 = empty (a hash of 0 is stored as 1)
    std::unique_ptr<std::atomic<uint32_t>[]> slot_ticket;   // kGBTicketPending until the winner wrote it
    std::atomic<uint32_t> next_range{0};
    std::atomic<bool> full{false};
    // Per ticket, written ONLY by the slot's winner (so plain stores race with nothing):
    std::unique_ptr<uint64_t[]> hash_of;
    std::unique_ptr<uint8_t[]>  used;
    std::vector<std::unique_ptr<uint8_t[]>> key_raw;    // per stored key: elem_size bytes/ticket
    std::vector<std::unique_ptr<uint8_t[]>> key_null;   // per stored key: 1 = NULL
    std::vector<size_t> key_es;
    std::unique_ptr<uint8_t[]> range_owner;             // range -> worker (string arenas)

    GBTicketTable(uint64_t est_groups, const std::vector<size_t>& elem_sizes) {
        uint64_t want = static_cast<uint64_t>(static_cast<double>(est_groups) / kGBTicketLoad) + 1;
        if (want < (uint64_t(1) << 16)) want = uint64_t(1) << 16;
        cap = static_cast<size_t>(std::bit_ceil(want));
        mask = cap - 1;
        ticket_limit = static_cast<uint32_t>(
            (static_cast<uint64_t>(static_cast<double>(cap) * kGBTicketLoad) / kGBTicketRange) * kGBTicketRange);
        slot_hash = std::make_unique<std::atomic<uint64_t>[]>(cap);
        slot_ticket = std::make_unique<std::atomic<uint32_t>[]>(cap);
        for (size_t i = 0; i < cap; ++i) {
            slot_hash[i].store(0, std::memory_order_relaxed);
            slot_ticket[i].store(kGBTicketPending, std::memory_order_relaxed);
        }
        hash_of = std::make_unique<uint64_t[]>(ticket_limit);
        used = std::make_unique<uint8_t[]>(ticket_limit);
        std::memset(used.get(), 0, ticket_limit);
        key_es = elem_sizes;
        for (size_t es : elem_sizes) {
            key_raw.push_back(std::make_unique<uint8_t[]>(static_cast<size_t>(ticket_limit) * es));
            key_null.push_back(std::make_unique<uint8_t[]>(ticket_limit));
            std::memset(key_null.back().get(), 0, ticket_limit);
        }
        range_owner = std::make_unique<uint8_t[]>(ticket_limit / kGBTicketRange + 1);
    }

    static uint64_t norm(uint64_t h) noexcept { return h == 0 ? 1 : h; }

    // A worker's ticket range cursor.
    struct Cursor { uint32_t next = 0, end = 0; uint8_t wid = 0; };

    // The ticket of hash h, allocating one for a new key. kGBTicketNone when the table
    // is full (the caller leaves ticket mode; the row is NOT recorded).
    inline uint32_t find_or_insert(uint64_t h, Cursor& cur, bool& is_new) {
        h = norm(h);
        size_t i = static_cast<size_t>(h & mask);
        for (;;) {
            uint64_t w = slot_hash[i].load(std::memory_order_acquire);
            if (w == 0) {
                if (cur.next == cur.end) {
                    const uint32_t r = next_range.fetch_add(1, std::memory_order_relaxed);
                    if ((static_cast<uint64_t>(r) + 1) * kGBTicketRange > ticket_limit) {
                        full.store(true, std::memory_order_relaxed);
                        return kGBTicketNone;
                    }
                    cur.next = r * kGBTicketRange;
                    cur.end = cur.next + kGBTicketRange;
                    range_owner[r] = cur.wid;
                }
                if (slot_hash[i].compare_exchange_strong(w, h, std::memory_order_acq_rel,
                                                         std::memory_order_acquire)) {
                    const uint32_t t = cur.next++;
                    hash_of[t] = h;
                    used[t] = 1;
                    slot_ticket[i].store(t, std::memory_order_release);
                    is_new = true;
                    return t;
                }
                // w now holds the hash another worker claimed the slot with.
            }
            if (w == h) {
                uint32_t t;
                while ((t = slot_ticket[i].load(std::memory_order_acquire)) == kGBTicketPending) {}
                is_new = false;
                return t;
            }
            i = (i + 1) & mask;
        }
    }

    uint32_t tickets_issued() const noexcept {
        const uint64_t r = next_range.load(std::memory_order_relaxed);
        const uint64_t t = r * kGBTicketRange;
        return static_cast<uint32_t>(t > ticket_limit ? ticket_limit : t);
    }
};

// Combine a group id with a value hash into one 64-bit dedup key. Both the sink
// and the merge derive the SAME key for the SAME (group, value) pair, so a
// distinct value is counted once per group regardless of which worker saw it.
//
// The two arguments MUST be pre-mixed by DIFFERENT constructions before they are
// combined. This used to be `mix_K(a) ^ b` with mix_K == draken's own value-hash
// finalizer (`x * 0x9E37...15 + 1`, then `^= >>32`). Draken's per-value hash for
// the integer/BOOL family IS mix_K(raw_value) — so `mix_K(a) ^ b` reduced to
// `mix_K(gid) ^ mix_K(raw)`, which is SYMMETRIC: group 0 holding value 1 and
// group 1 holding value 0 produced the SAME dedup key, and the second of the two
// was silently dropped from COUNT(DISTINCT). BOOL hit it on every query — its
// raw seeds are exactly 0 and 1, and 0/1 are the first two group ids in every
// partition — and a small-integer operand collided on ~half of all (group,
// value) pairs. Which pairs actually met in one partition depended on morsel and
// worker layout, so the undercount was non-deterministic run to run.
//
// Pre-mixing `a` with a different multiplier and `b` with a third breaks the
// shared algebra: a collision now needs mix_a(a1) ^ mix_b(b1) == mix_a(a2) ^
// mix_b(b2) across two unrelated constructions, which is the ordinary 64-bit
// hash-identity contract this engine keys on everywhere else. Each stage is a
// bijection, so the key stays injective in either argument with the other fixed.
inline uint64_t gb_mix2(uint64_t a, uint64_t b) {
    uint64_t ga = a * 0xFF51AFD7ED558CCDULL + 0x165667B19E3779F9ULL;
    ga ^= ga >> 32;
    uint64_t vb = b * 0xC4CEB9FE1A85EC53ULL;
    vb ^= vb >> 29;
    uint64_t h = ga ^ vb;
    h *= 0x9E3779B97F4A7C15ULL;
    h ^= h >> 32;
    return h;
}

// BATCHED COUNT(DISTINCT) dedup. The grouped merge's re-key of worker pairs into the
// merged partition's set (combine_into, cd_repartition pass 2) probes sets that miss
// cache, and feeding them through CarcharSet::mark_new (two-phase probe: a block's
// first-probe loads issued together, then consumed) measured Q08 -13% (2026-10-17
// leave-one-out A/B). The UNGROUPED ingest on the dict path is batched too: a morsel's
// referenced unique hashes are scattered by partition, then each partition's run goes
// through UCDPartition::insert_run. Those per-worker sets miss cache on x86: Q04 0.77x,
// Q05 0.92x on x86, neutral on the Mac (Q04 0.98x) (2026-10-30 A/B). The per-ROW forms
// stay one insert per key: grouped ingest (per flush window) and the ungrouped non-dict
// path. A per-row scatter measured a LOSS (Q09 +5%, Q05 +23%, 2026-10-17). The
// ungrouped finalize absorb also stays per key — batching it measured flat (x86 1.01x).
// Keys per mark_new call: bounds the per-call verdict buffer that lives on the stack.
constexpr size_t kCDChunk = 2048;
// GROUPED COUNT(DISTINCT col): a flush window whose set probes found
// at least this share of new pairs removes too few repeats to pay for its set, so the
// next kGBCdAppendWindows windows append pairs unprobed and the merge (which dedups every
// queued pair whatever the window did) settles them. Then one window probes again.
constexpr double   kGBCdAppendMinNew = 0.9;
constexpr uint32_t kGBCdAppendWindows = 7;
// Above this share of rows differing from the row before, the repeat test is a branch
// (it predicts well); below it the kept rows are listed without one. A/B 2026-12-26:
// branch-free is Q08 0.95x where 0.23 are kept, a 2-7% loss at 0.85 and up. 128-bit
// ids always branch: branch-free lost 5% on x86 (COUNT(DISTINCT SearchPhrase)).
constexpr double   kGBCdBranchMinKept = 0.75;
// One COUNT(DISTINCT) spec's state in one worker.
struct GBCdAppend {
    uint64_t probes = 0;   // set probes this window
    uint32_t left = 0;     // windows still to append; 0 = this window probes
    bool branch = false;   // the last morsel kept more than kGBCdBranchMinKept
};

// Per-(spec, partition) COUNT(DISTINCT) dedup. Draken owns the value hash
// (cxx_hash_c over the operand column, or every column for COUNT(DISTINCT *));
// the (group_id, value_hash) pair is deduped by 64-bit hash identity in a
// CarcharSet. pair_gid/pair_vhash keep the DISTINCT pairs so the merge can
// RE-KEY each against the merged partition's renumbered group ids.
//
// E39: a COUNT(DISTINCT) spec over a string or several columns
// (AggSpec2::value_wide) identifies each value by a 128-bit KeyId128 instead:
// those pairs go to `seen_w` under key_w, and the value's hi word is kept in
// pair_vhi, parallel to pair_vhash (its lo word). A spec uses one width only.
struct GBCountDistinct {
    opteryx::carchar::CarcharSet seen;   // dedup on key(gid, value_hash)
    opteryx::carchar::BasicCarcharSet<draken::ops::KeyId128> seen_w;   // value_wide: key_w
    std::vector<uint32_t> pair_gid;      // group id per distinct pair (pre-merge)
    std::vector<uint64_t> pair_vhash;    // value hash per distinct pair (value_wide: lo)
    std::vector<uint64_t> pair_vhi;      // value_wide only: the value id's hi word
    // AggSpec2::distinct_operand only: the operand VALUE of each distinct pair,
    // parallel to pair_gid. Exactly one is filled — pair_raw128 for a DECIMAL128
    // operand, pair_raw (agg2_read_raw's container) for everything else. Both stay
    // empty for COUNT(DISTINCT), which only ever needs the count.
    std::vector<int64_t>  pair_raw;
    std::vector<__int128> pair_raw128;

    size_t size() const { return pair_gid.size(); }
    // THE dedup key of a (group id, value hash) pair — every set probe, single or
    // batched, derives it here.
    static uint64_t key(uint32_t gid, uint64_t vhash) { return gb_mix2(gid, vhash); }
    // The 128-bit pair key. gb_mix2 is a bijection of lo for a fixed gid, and the
    // hi word is XORed with an injective function of gid, so neither two values in
    // one group nor one value in two groups can share a key.
    static draken::ops::KeyId128 key_w(uint32_t gid, uint64_t lo, uint64_t hi) {
        return {gb_mix2(gid, lo), hi ^ (static_cast<uint64_t>(gid) * 0x9E3779B97F4A7C15ULL)};
    }
    bool insert(uint32_t gid, const draken::ops::KeyId128& v) {
        if (seen_w.insert_or_ignore(key_w(gid, v.lo, v.hi))) {
            pair_gid.push_back(gid);
            pair_vhash.push_back(v.lo);
            pair_vhi.push_back(v.hi);
            return true;
        }
        return false;
    }
    // Record the pair without asking the set: it may repeat one already held.
    void append(uint32_t gid, const draken::ops::KeyId128& v) {
        pair_gid.push_back(gid);
        pair_vhash.push_back(v.lo);
        pair_vhi.push_back(v.hi);
    }
    void append(uint32_t gid, uint64_t vhash) {
        pair_gid.push_back(gid);
        pair_vhash.push_back(vhash);
    }
    // Record (gid, vhash); returns true iff this pair is NEW to the set.
    bool insert(uint32_t gid, uint64_t vhash) {
        if (seen.insert_or_ignore(key(gid, vhash))) {
            pair_gid.push_back(gid);
            pair_vhash.push_back(vhash);
            return true;
        }
        return false;
    }
    // Same dedup, carrying the operand value of a NEW pair.
    bool insert_raw(uint32_t gid, uint64_t vhash, int64_t raw) {
        if (!insert(gid, vhash)) return false;
        pair_raw.push_back(raw);
        return true;
    }
    bool insert_raw128(uint32_t gid, uint64_t vhash, __int128 raw) {
        if (!insert(gid, vhash)) return false;
        pair_raw128.push_back(raw);
        return true;
    }
};

// A spill unit is cut once the windows behind it hold this much: a quarter of the
// budget shared across the workers (each holds one unit's windows while it fills, and
// about twice that again while it encodes), within these bounds.
constexpr size_t kGBSpillUnitMinBytes = size_t(1) << 20;
constexpr size_t kGBSpillUnitMaxBytes = size_t(128) << 20;

// An n-row INT64 column of raw containers for the caller to fill through `data`.
inline CxxColumn gb_spill_i64_column(uint32_t n, int64_t*& data) {
    data = static_cast<int64_t*>(draken_malloc(static_cast<size_t>(n == 0 ? 1 : n) * 8u));
    uint8_t* no_validity = nullptr;
    DrakenVector v;
    v.data = data; v.selection = draken_identity_sel(n); v.data_length = n; v.length = n;
    v.validity = nullptr; v.type = DRAKEN_INT64;
    v.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
    CxxColumn c;
    c.own = std::make_shared<VectorOwner>(v, OwnedBuffer<void>(data),
                                          OwnedBuffer<uint8_t>(no_validity));
    c.view = c.own->vec;
    return c;
}

// Ungrouped COUNT(DISTINCT): per-spec, per-hash-partition dedup of distinct VALUE
// hashes (draken owns the value hash via cxx_hash_c). Partitioned by hash so the
// distinct sets union in parallel at finalize; `distinct` keeps the set's hashes
// for that merge. Ungrouped has no group id, so this is a plain value-hash set.
struct UCDPartition {
    opteryx::carchar::CarcharSet seen;
    // E39, AggSpec2::value_wide: the set of 128-bit value ids, which is also their
    // only list (for_each walks it); `distinct` stays empty. A spec uses one width only.
    opteryx::carchar::BasicCarcharSet<draken::ops::KeyId128> seen_w;
    std::vector<uint64_t> distinct;
    // AggSpec2::distinct_operand only — parallel to `distinct`, one filled (see
    // GBCountDistinct::pair_raw).
    std::vector<int64_t>  raw;
    std::vector<__int128> raw128;
    size_t size() const { return distinct.size() + seen_w.size(); }
    // Bytes this set holds: the CarcharSet's control byte + hash per slot, and the
    // distinct list's capacity. What the COUNT(DISTINCT) spill budget counts.
    int64_t bytes() const {
        return static_cast<int64_t>(seen.capacity() * 9 + seen_w.capacity() * 17
                                    + distinct.capacity() * 8);
    }
    bool insert(uint64_t h) {
        if (seen.insert_or_ignore(h)) { distinct.push_back(h); return true; }
        return false;
    }
    bool insert(const draken::ops::KeyId128& h) {
        return seen_w.insert_or_ignore(h);
    }
    void insert_run(const draken::ops::KeyId128* keys, uint8_t* nb, size_t n) {
        seen_w.mark_new(keys, nb, n);
    }
    // Batched insert of a key run (CarcharSet::mark_new); verdicts in nb[0, n).
    void insert_run(const uint64_t* keys, uint8_t* nb, size_t n) {
        seen.mark_new(keys, nb, n);
        for (size_t k = 0; k < n; ++k)
            if (nb[k]) distinct.push_back(keys[k]);
    }
    bool insert_raw(uint64_t h, int64_t r) {
        if (!insert(h)) return false;
        raw.push_back(r);
        return true;
    }
    bool insert_raw128(uint64_t h, __int128 r) {
        if (!insert(h)) return false;
        raw128.push_back(r);
        return true;
    }
    // Union `src` into this set, carrying values. Returns the number of NEW values.
    int64_t absorb(const UCDPartition& src) {
        int64_t added = 0;
        const bool has128 = !src.raw128.empty();
        const bool has64 = !src.raw.empty();
        if (src.seen_w.size() != 0) {   // value_wide: COUNT(DISTINCT) only, no values
            src.seen_w.for_each([&](const draken::ops::KeyId128& h) { added += insert(h); });
            return added;
        }
        for (size_t k = 0; k < src.distinct.size(); ++k) {
            uint64_t h = src.distinct[k];
            bool fresh = has128 ? insert_raw128(h, src.raw128[k])
                       : has64  ? insert_raw(h, src.raw[k])
                                : insert(h);
            if (fresh) added += 1;
        }
        return added;
    }
};

// ---- COUNT(DISTINCT): append, then dedup per partition ------------------------------
// docs/UNGROUPED_COUNT_DISTINCT_APPEND_DEDUP_DESIGN.md. A worker whose sets keep meeting
// new values stops probing them and appends the ids to per-partition buffers; finalize
// dedups each partition once, in tables that fit L2.
constexpr size_t kUCDAppendMinSet = 65536;             // ids in a worker's sets before it may append
constexpr double kUCDAppendMinNew = 0.5;               // least distinct share worth appending
constexpr size_t kUCDAppendFirstCheck = size_t(1) << 20;   // buffered ids before the first re-check
constexpr size_t kUCDLeafIds = 4096;                   // ids per finalize dedup table
using UCDWords = std::vector<uint64_t, draken::TrackedUninitAllocator<uint64_t>>;
// One partition's appended ids, repeats included; a full segment is never copied.
struct UCDBuf {
    struct Seg { UCDWords w; size_t used = 0; };   // words
    std::vector<Seg> segs;
    size_t words = 0;      // used
    size_t cap_words = 0;  // held
    template <class Id> Id* run(size_t n) {        // room for n contiguous ids
        const size_t need = n * (sizeof(Id) / 8);
        if (segs.empty() || segs.back().w.size() - segs.back().used < need) {
            size_t cap = segs.empty() ? 512 : std::min<size_t>(segs.back().w.size() * 2, 32768);
            segs.emplace_back();
            segs.back().w.resize(std::max(cap, need));
            cap_words += segs.back().w.size();
        }
        Seg& g = segs.back();
        Id* p = reinterpret_cast<Id*>(g.w.data() + g.used);
        g.used += need; words += need;
        return p;
    }
};
template <class Id> inline uint64_t ucd_lo(const Id& h) {
    if constexpr (sizeof(Id) == 8) return h; else return h.lo;
}
struct UCDScratch { UCDWords rows, table, win; };
inline size_t ucd_leaf_slots(size_t ids) {
    size_t cap = 64;
    while (cap < ids * 2) cap *= 2;
    return cap;
}
// Split `spans` by hash bits above the partition's into buckets of about kUCDLeafIds ids:
// bucket b is ids [off[b], off[b + 1]) of sc.rows. sc.table is left big enough to hold any
// bucket at half load. Returns the bucket count, 0 when there are no ids.
template <class Id>
size_t ucd_split(const std::vector<std::pair<const Id*, size_t>>& spans, UCDScratch& sc,
                 std::array<size_t, 257>& off, size_t leaf = kUCDLeafIds, int want_bits = -1) {
    constexpr size_t W = sizeof(Id) / 8;
    constexpr int kShift = kGBPartShift + kGBPartBits;
    size_t n = 0;
    for (auto& s : spans) n += s.second;
    if (n == 0) return 0;
    int bits = 0;
    if (want_bits >= 0) bits = want_bits;
    else while (bits < 8 && (n >> bits) > leaf) ++bits;
    const size_t B = size_t(1) << bits, bm = B - 1;
    off.fill(0);
    for (auto& s : spans)
        for (size_t i = 0; i < s.second; ++i) ++off[((ucd_lo(s.first[i]) >> kShift) & bm) + 1];
    size_t widest = 0;
    for (size_t b = 0; b < B; ++b) { widest = std::max(widest, off[b + 1]); off[b + 1] += off[b]; }
    if (sc.rows.size() < n * W) { sc.rows = UCDWords(); sc.rows.resize(n * W); }
    Id* rows = reinterpret_cast<Id*>(sc.rows.data());
    std::array<size_t, 256> pos;
    for (size_t b = 0; b < B; ++b) pos[b] = off[b];
    for (auto& s : spans)
        for (size_t i = 0; i < s.second; ++i)
            rows[pos[(ucd_lo(s.first[i]) >> kShift) & bm]++] = s.first[i];
    const size_t cap = ucd_leaf_slots(widest);
    if (sc.table.size() < cap * W) { sc.table = UCDWords(); sc.table.resize(cap * W); }
    return B;
}
// Distinct ids over `spans`, one bucket at a time in one small reused table.
template <class Id>
int64_t ucd_count_leaves(const std::vector<std::pair<const Id*, size_t>>& spans, UCDScratch& sc) {
    std::array<size_t, 257> off;
    const size_t B = ucd_split(spans, sc, off);
    const Id* rows = reinterpret_cast<const Id*>(sc.rows.data());
    Id* t = reinterpret_cast<Id*>(sc.table.data());
    const Id zero{};
    int64_t cnt = 0;
    bool saw_zero = false;                          // zero marks an empty slot
    for (size_t b = 0; b < B; ++b) {
        const size_t m = off[b + 1] - off[b];
        if (m == 0) continue;
        const size_t cap = ucd_leaf_slots(m);
        std::memset(static_cast<void*>(t), 0, cap * sizeof(Id));
        const Id* r = rows + off[b];
        for (size_t i = 0; i < m; ++i) {
            const Id h = r[i];
            if (h == zero) { saw_zero = true; continue; }
            size_t k = ucd_lo(h) & (cap - 1);
            while (!(t[k] == zero) && !(t[k] == h)) k = (k + 1) & (cap - 1);
            cnt += (t[k] == zero);
            t[k] = h;
        }
    }
    return cnt + (saw_zero ? 1 : 0);
}
template <class Id>
void ucd_add_spans(const UCDBuf& b, std::vector<std::pair<const Id*, size_t>>& spans) {
    for (const UCDBuf::Seg& q : b.segs)
        spans.emplace_back(reinterpret_cast<const Id*>(q.w.data()), q.used / (sizeof(Id) / 8));
}
// Move a buffer's ids into the set of the same partition and free the buffer.
template <class Id>
void ucd_fold(UCDBuf& b, UCDPartition& d, std::vector<uint8_t>& nb) {
    for (UCDBuf::Seg& q : b.segs) {
        const size_t n = q.used / (sizeof(Id) / 8);
        if (nb.size() < n) nb.resize(n);
        d.insert_run(reinterpret_cast<const Id*>(q.w.data()), nb.data(), n);
        q.w = UCDWords();
    }
    b = UCDBuf();
}
// Estimate the distinct ids held in `buf` from four of the partitions; distinct_in(b)
// counts one buffer's. One sample per group of ranks, so a few very common values (which
// pile up in a few partitions) are weighed by the ids they really hold.
template <class F>
double ucd_sampled_distinct(const std::array<UCDBuf, kGBParts>& buf, F&& distinct_in) {
    std::array<uint8_t, kGBParts> by;               // partitions, fullest first
    for (size_t i = 0; i < kGBParts; ++i) by[i] = static_cast<uint8_t>(i);
    std::sort(by.begin(), by.end(), [&](uint8_t x, uint8_t y) { return buf[x].words > buf[y].words; });
    static constexpr size_t kRank[] = {0, 1, 4, 16, kGBParts};
    double uniq = 0;
    for (size_t g = 0; g < 4; ++g) {
        const UCDBuf& b = buf[by[kRank[g]]];
        if (b.words == 0) break;
        size_t group = 0;
        for (size_t r = kRank[g]; r < kRank[g + 1]; ++r) group += buf[by[r]].words;
        uniq += static_cast<double>(distinct_in(b)) * static_cast<double>(group) /
                static_cast<double>(b.words);
    }
    return uniq;
}
struct UCDAppend {                                  // one spec, one worker
    std::array<UCDBuf, kGBParts> buf;
    uint64_t offered = 0;                           // ids sent to the sets
    size_t next_check = kUCDAppendFirstCheck;          // ids
    bool on = false;                                // appending
    bool settled = false;                           // went back to sets: never appends again
    UCDScratch scratch;
    // Once the buffers hold next_check ids, estimate how many are distinct from four of the
    // partitions. Mostly repeats: fold every buffer into the sets and stay there. Otherwise
    // look again at twice the size, so past the first check the buffers hold at most about
    // four ids per distinct value.
    template <class Id> void check(std::array<UCDPartition, kGBParts>& DP) {
        size_t held = 0;
        for (const UCDBuf& b : buf) held += b.words;
        held /= sizeof(Id) / 8;
        if (held < next_check) return;
        std::vector<std::pair<const Id*, size_t>> spans;
        const double uniq = ucd_sampled_distinct(buf, [&](const UCDBuf& b) {
            spans.clear();
            ucd_add_spans<Id>(b, spans);
            return ucd_count_leaves<Id>(spans, scratch);
        });
        if (uniq >= kUCDAppendMinNew * static_cast<double>(held)) {
            next_check = held * 2;
            return;
        }
        std::vector<uint8_t> nb;
        for (size_t i = 0; i < kGBParts; ++i) ucd_fold<Id>(buf[i], DP[i], nb);
        scratch = UCDScratch();
        on = false;
        settled = true;
    }
};

// AggSpec2::distinct_operand, ungrouped: fold one partition's distinct values into
// the spec's cell (or MEDIAN state) with the SAME arithmetic the per-row paths use
// (agg2_update's non-extreme branch, agg2_update_stddev, QuantileState::append), so
// the emitters read the cell exactly as they would for the non-DISTINCT aggregate.
// Only MEDIAN can fail (its value cap).
inline bool agg2_fold_distinct(AggCell& c, opteryx::ungrouped::QuantileState& med,
                               AggFn fn, bool is_float, bool is_u64,
                               const UCDPartition& d, ErrCtx& err) {
    if (!d.raw128.empty()) {   // DECIMAL128: SUM/AVG only (exact int128 lane)
        for (__int128 r : d.raw128) i128_sum_add(c.isum, r);
        c.valid += static_cast<int64_t>(d.raw128.size());
        return true;
    }
    const bool stddev = agg_fn_is_stddev_family(fn);
    bool shifted = c.valid != 0;   // c.valid is only advanced after the loop
    for (int64_t r : d.raw) {
        double x = agg2_raw_as_double(r, is_float, is_u64);
        if (fn == AggFn::Quantile) {
            if (!med.append(x)) {
                err.code = 1;
                err.msg = kQuantileCapExceededMsg;
                return false;
            }
            continue;
        }
        if (stddev) {
            if (!shifted) { c.fshift = x; shifted = true; }
            x -= c.fshift;
            c.fsum += x;
            c.fsumsq += x * x;
        } else if (is_float) {
            c.fsum += x;
        } else {
            c.isum += agg2_raw_as_i128(r, is_u64);
        }
    }
    if (fn != AggFn::Quantile) c.valid += static_cast<int64_t>(d.raw.size());
    return true;
}

// ---- UngroupedAggSink ---------------------------------------------------------------

struct UngroupedAggLocal : LocalSinkState {
    std::vector<AggCell> cells;
    std::vector<std::string> strs;   // string MIN/MAX extremes, parallel to cells
    std::vector<opteryx::ungrouped::QuantileState> quantiles;  // MEDIAN/PERCENTILE_CONT buffers, parallel to cells (empty for a shared-buffer spec)
    std::vector<opteryx::roaring32::Roaring32> cidrs;  // CIDR_AGG address sets, parallel to cells
    std::vector<HllppSketch> hlls;  // APPROX_COUNT_DISTINCT sketches, parallel to cells
    std::vector<TDigestPtr> tds;    // APPROX_PERCENTILE sketches, parallel to cells
    // COUNT(DISTINCT): per-spec, hash-partitioned CarcharSet dedup on draken value
    // hashes (partitioned for the parallel union at finalize).
    std::vector<std::array<UCDPartition, kGBParts>> dparts;
    std::vector<UCDAppend> dapp;   // COUNT(DISTINCT), per spec: ids appended, not yet deduped
    int64_t dbytes_reported = 0;   // this worker's share of UngroupedAggGlobal::dbytes
    std::vector<AggColMeta> meta;
    uint64_t rows_seen = 0;   // every input row, read only by a zero-key GROUP BY
    bool init = false;
};

struct UngroupedAggGlobal : GlobalSinkState {
    std::mutex mtx;
    std::vector<AggCell> cells;
    std::vector<std::string> strs;
    std::vector<opteryx::ungrouped::QuantileState> quantiles;
    // Per spec: the workers' exact-quantile buffers, MOVED here by combine (no copy
    // under the mutex) and merged once at finalize into `quantiles`, reserved at the
    // exact total. Copying value by value under the lock was serial and ~20x
    // DuckDB's combine (ClickBench-extended Q55, 25.4M values: ~120 ms vs ~6 ms).
    std::vector<std::vector<opteryx::ungrouped::QuantileState>> quantile_parts;
    std::vector<opteryx::roaring32::Roaring32> cidrs;
    std::vector<HllppSketch> hlls;
    std::vector<TDigestPtr> tds;
    // per spec, per partition: queued worker tables (disjoint by hash — merged
    // AND counted in parallel at finalize, mirroring GroupBySink).
    std::vector<std::array<std::vector<UCDPartition>, kGBParts>> dpending;
    std::vector<std::array<std::vector<UCDBuf>, kGBParts>> dappend;   // queued append buffers
    // COUNT(DISTINCT) spill: bytes the workers' sets hold (each worker publishes its
    // own), the spilled runs (one claim per (spec, partition) run), and each claim's
    // (spec, partition), parallel to the claims. dspill_tag under mtx.
    std::atomic<int64_t> dbytes{0};
    MorselBuffer dspill;
    bool dspill_on = false;                                  // mtx
    std::vector<std::pair<uint32_t, uint8_t>> dspill_tag;    // mtx
    std::string dspill_err;                                  // mtx; first failure
    std::vector<AggColMeta> meta;
    uint64_t rows_seen = 0;
    bool init = false;
};

// ---- statistics seed (P3, docs/MANIFEST_SUM_STATISTIC_DESIGN.md §7) ---------------
// The planner answered some row groups of the scan below this aggregate from their
// footer statistics (engine/stats_coverage.hpp) and left them out of the scan. Their
// folded partial per aggregate arrives here, to be merged as if those rows had been
// sunk. `seeded` false: nothing was covered for that spec (it contributes nothing).
struct AggSeed {
    bool seeded = false;
    int64_t rows = 0;
    int64_t valid = 0;
    __int128 sum = 0;
    bool any_extreme = false;
    int64_t min = 0, max = 0;       // the VALUES (ordinal == value for the seeded types)
    DrakenType type = DRAKEN_INT64; // the operand's type as the scan decodes it
};

// sort_num_key's order key for an integer / DATE32 VALUE - the key the sink's
// MIN/MAX lanes compare on, so a seeded extreme merges with sunk ones exactly as
// if it had arrived in a morsel. Only the types coverage can seed an extreme for.
inline uint64_t agg2_seed_order_key(DrakenType t, int64_t v) {
    switch (t) {
        case DRAKEN_UINT8: case DRAKEN_UINT16: case DRAKEN_UINT32:
            return static_cast<uint64_t>(v);
        default:
            return static_cast<uint64_t>(v) ^ 0x8000000000000000ULL;
    }
}

// GROUP BY (P4): the covered row groups that each held ONE group, folded per group.
// Group-major: group i's key values are key_vals[i*K .. i*K+K) (key_ok 0 = a NULL
// key) in the sink's key_idx order, and its partials are partials[i*S .. i*S+S) in
// spec order. key_types are the key columns' types as the scan decodes them.
struct GroupSeed {
    size_t groups = 0;
    std::vector<DrakenType> key_types;
    std::vector<int64_t> key_vals;
    std::vector<uint8_t> key_ok;
    std::vector<AggSeed> partials;
};

inline AggCell agg2_seed_cell(const AggSeed& seed) {
    AggCell c;
    c.rows = seed.rows;
    c.valid = seed.valid;
    c.isum = seed.sum;
    if (seed.any_extreme) {
        c.min_raw = seed.min;
        c.max_raw = seed.max;
        c.min_key = agg2_seed_order_key(seed.type, seed.min);
        c.max_key = agg2_seed_order_key(seed.type, seed.max);
    }
    return c;
}

struct UngroupedAggSink : Sink {
    std::vector<AggSpec2> specs;
    MorselBuffer* out;
    std::vector<AggSeed> seed;      // empty, or one per spec
    // Per spec, the plan's operand type: what an aggregate that never saw a morsel
    // emits its NULL as. A captured type (from data) takes precedence.
    std::vector<AggColMeta> declared;
    // A GROUP BY whose keys were all constants (pruned by the binder): ONE group
    // over every row, so it follows the GROUP BY rule - zero input rows emit zero
    // rows, never the ungrouped aggregate's one row of COUNT()=0 / NULLs.
    bool zero_key_group;

    // COUNT(DISTINCT) spill (set by the engine at plan time): the query's spill
    // environment and GROUPBY_SPILL_BYTES, the bytes of distinct sets the workers
    // hold before they write them to spill. 0 = never spill.
    SpillEnv* spill_env = nullptr;
    size_t spill_bytes = 0;

    UngroupedAggSink(std::vector<AggSpec2> s, MorselBuffer* b, std::vector<AggSeed> seeds,
                     std::vector<AggColMeta> declared_meta, bool zero_key)
        : specs(std::move(s)), out(b), seed(std::move(seeds)),
          declared(std::move(declared_meta)), zero_key_group(zero_key) {}

    std::unique_ptr<GlobalSinkState> make_global() override {
        return std::make_unique<UngroupedAggGlobal>();
    }
    std::unique_ptr<LocalSinkState> make_local(GlobalSinkState&) override {
        return std::make_unique<UngroupedAggLocal>();
    }

    bool capture_meta(std::vector<AggColMeta>& meta, const MorselPtr& in, ErrCtx& err) {
        meta.resize(specs.size());
        for (size_t s = 0; s < specs.size(); ++s) {
            // CountStar (kAggNoOperand) and whole-row CountDistinct
            // (kAggWholeRow) both have no SINGLE operand column to capture a
            // type for — whole-row dedup keys every column at sink() time.
            if (specs[s].col_idx < 0) continue;
            if (static_cast<size_t>(specs[s].col_idx) >= in->columns.size()) {
                err.code = 1;
                err.msg = "aggregate operand column missing from "
                          "input morsel — fail loud, never a silent wrong answer";
                return false;
            }
            const CxxColumn& c = in->columns[static_cast<size_t>(specs[s].col_idx)];
            DrakenType t = c.view.type;
            bool str_minmax = sort_type_is_string(t)
                && (specs[s].fn == AggFn::Min || specs[s].fn == AggFn::Max
                    || specs[s].fn == AggFn::AnyValue);
            if (specs[s].distinct_operand && !agg_fn_takes_distinct_operand(specs[s].fn)) {
                err.code = 1;
                err.msg = "DISTINCT operand flag on an aggregate that has no "
                          "distinct-operand path — fail loud, never a silent wrong answer";
                return false;
            }
            // ARRAY_AGG is grouped-only (the binder rejects it without a GROUP BY,
            // and the compiler again at plan time). Reaching the ungrouped sink means
            // one of those gates broke — say so rather than read a lane that the
            // ungrouped AggCell has no room for.
            if (specs[s].fn == AggFn::ArrayAgg) {
                err.code = 1;
                err.msg = "ARRAY_AGG without a GROUP BY reached the "
                          "ungrouped aggregate sink — fail loud, never a silent wrong "
                          "answer";
                return false;
            }
            // CIDR_AGG, unlike ARRAY_AGG above, IS supported ungrouped: its state
            // lives in a side-vector parallel to `cells` (the shape MEDIAN, HLL and
            // t-digest already use), so the fixed-width AggCell never has to hold
            // it. Collapsing a whole address column to one CIDR list is the
            // primary use, not an edge case.
            if (specs[s].fn == AggFn::CidrAgg
                    && !cidr_operand_supported(t, c.own ? c.own->logical_type : nullptr)) {
                err.code = 1;
                err.msg = "CIDR_AGG requires an IPV4 column. A plain integer column "
                          "is refused because folding arbitrary integers into network "
                          "ranges produces a well-formed, confident, wrong answer. "
                          "Use `<column>::IPV4` to cast.";
                return false;
            }
            // STDDEV/STDDEV_SAMP/VAR_POP/VAR_SAMP never descale DECIMAL's fixed-point
            // unscaled integer — reading it as a raw double would compute the
            // variance of the WRONG numbers, a silent wrong answer, not an
            // approximation. CAST to DOUBLE first.
            if (agg_fn_is_stddev_family(specs[s].fn)
                    && (t == DRAKEN_DECIMAL || t == DRAKEN_DECIMAL128)) {
                err.code = 1;
                err.msg = "STDDEV/STDDEV_SAMP/VAR_POP/VAR_SAMP do not support DECIMAL "
                          "operands — CAST to DOUBLE first, never a silently "
                          "mis-scaled variance";
                return false;
            }
            // MEDIAN/PERCENTILE_CONT are numeric-only (see median_operand_supported)
            // — DECIMAL included, unlike STDDEV's DECIMAL-only rejection above.
            if ((specs[s].fn == AggFn::Quantile || specs[s].fn == AggFn::ApproxPercentile)
                    && !median_operand_supported(t)) {
                err.code = 1;
                err.msg = "MEDIAN/PERCENTILE_CONT/APPROX_PERCENTILE over this column "
                          "type is not supported — only numeric inputs are accepted "
                          "(CAST DECIMAL to DOUBLE first)";
                return false;
            }
            if (specs[s].fn == AggFn::Quantile && !quantile_spec_check(specs, s, err))
                return false;
            // The ungrouped cell already holds both extremes; a pair is GROUP BY only.
            if (specs[s].minmax_partner != kMinMaxUnpaired) {
                err.code = 1;
                err.msg = "MIN/MAX pair spec reached the ungrouped aggregate — compiler "
                          "invariant violated, fail loud";
                return false;
            }
            // CORR: both operands numeric — captures the second operand's
            // type/floatness into meta[s] (type2/is_float2).
            if (specs[s].fn == AggFn::Corr
                    && !corr_capture_meta(specs[s], *in, t, meta[s], err)) {
                return false;
            }
            // COUNT only reads validity — any column type is countable.
            // COUNT(DISTINCT) reads serialized value bytes (key_append fails
            // loud on unsupported types at run time).
            // UUID: MIN/MAX/ANY_VALUE only, on the DECIMAL128 extreme lanes.
            const bool uuid_minmax = t == DRAKEN_UUID
                && (specs[s].fn == AggFn::Min || specs[s].fn == AggFn::Max
                    || specs[s].fn == AggFn::AnyValue);
            if (specs[s].fn != AggFn::Count && specs[s].fn != AggFn::CountDistinct
                    && specs[s].fn != AggFn::ApproxCountDistinct
                    && !str_minmax && !uuid_minmax
                    && !agg2_operand_supported(t)) {
                err.code = 1;
                err.msg = "unsupported aggregate operand type — fail "
                          "loud, never a silent wrong answer";
                return false;
            }
            meta[s].type = t;
            meta[s].logical = c.own ? c.own->logical_type : nullptr;
            meta[s].is_float = (t == DRAKEN_FLOAT32 || t == DRAKEN_FLOAT64);
            meta[s].is_string = str_minmax;
            meta[s].captured = true;
        }
        return true;
    }

    // A COUNT(DISTINCT) spec whose set may spill: it carries hashes only. The
    // distinct-operand aggregates (SUM/AVG/... DISTINCT) carry values and stay in memory.
    bool d_spillable(size_t s) const {
        return specs[s].fn == AggFn::CountDistinct && !specs[s].distinct_operand;
    }

    // COUNT(DISTINCT) budget (GROUPBY_SPILL_BYTES): publish this worker's set bytes;
    // once every worker's together pass the budget, a worker holding at least half its
    // share writes its sets to spill and starts empty. Some worker always holds that
    // much (if none did, the total would be under half the budget), so resident sets
    // stay near the budget. Exact: finalize unions every run of a partition.
    void d_account(UngroupedAggGlobal& g, UngroupedAggLocal& l, ErrCtx& err) {
        if (spill_bytes == 0 || l.dparts.empty()) return;
        int64_t mine = 0;
        for (size_t s = 0; s < specs.size(); ++s) {
            if (!d_spillable(s)) continue;
            for (const UCDPartition& d : l.dparts[s]) mine += d.bytes();
            for (const UCDBuf& b : l.dapp[s].buf) mine += static_cast<int64_t>(b.cap_words * 8);
        }
        if (mine == 0 && l.dbytes_reported == 0) return;   // no COUNT(DISTINCT) state here
        const int64_t delta = mine - l.dbytes_reported;
        const int64_t total = g.dbytes.fetch_add(delta, std::memory_order_relaxed) + delta;
        l.dbytes_reported = mine;
        const int64_t budget = static_cast<int64_t>(spill_bytes);
        const int64_t dop = g.exec_dop > 0 ? g.exec_dop : 1;
        if (total < budget || mine < budget / (2 * dop)) return;
        if (spill_env == nullptr || spill_env->root.empty()) {
            err.code = 1;
            err.msg = "COUNT(DISTINCT) state passed GROUPBY_SPILL_BYTES and spill is not "
                      "configured: set KVSTORE_LOCATION to a local directory (file:// or "
                      "a bare path), or use APPROX_COUNT_DISTINCT";
            return;
        }
        {
            std::lock_guard<std::mutex> lk(g.mtx);
            if (!g.dspill_on) {
                g.dspill.configure(spill_env);
                g.dspill.set_label("COUNT(DISTINCT) spill");
                g.dspill_on = true;
            }
        }
        // One row group per (spec, partition): its distinct hashes as INT64. Each set
        // is freed once copied; a unit is cut every kUCDSpillUnitBytes of hashes. Small:
        // every worker spills at once, each holding its pile and the unit's encode
        // buffer — 128 MiB units held +2.4 GiB RSS at 4 workers (2026-12-09).
        constexpr size_t kUCDSpillUnitBytes = size_t(8) << 20;
        std::vector<uint8_t> fold_nb;
        for (UCDAppend& a : l.dapp) { a.next_check = kUCDAppendFirstCheck; a.offered = 0; }
        std::vector<MorselPtr> pile;
        std::vector<std::pair<uint32_t, uint8_t>> tags;
        size_t pile_bytes = 0;
        bool pile_wide = false;   // a unit is one file, one schema: 1 column, or 2 (value_wide)
        auto write_unit = [&]() -> bool {
            if (pile.empty()) return true;
            MorselBuffer::SpillUnit unit;
            std::string msg;
            const bool encoded = g.dspill.encode_unit(pile, unit, msg);
            std::lock_guard<std::mutex> lk(g.mtx);
            if (encoded && g.dspill.add_unit(std::move(unit))) {
                g.dspill_tag.insert(g.dspill_tag.end(), tags.begin(), tags.end());
                pile.clear(); tags.clear(); pile_bytes = 0;
                return true;
            }
            if (g.dspill_err.empty())
                g.dspill_err = encoded ? g.dspill.error() : "COUNT(DISTINCT) spill: " + msg;
            err.code = 1;
            err.msg = g.dspill_err.c_str();
            return false;
        };
        for (size_t s = 0; s < specs.size(); ++s) {
            if (!d_spillable(s)) continue;
            for (size_t p = 0; p < kGBParts; ++p) {
                UCDPartition& d = l.dparts[s][p];
                if (l.dapp[s].buf[p].words != 0) {   // a run holds distinct ids: dedup before writing
                    if (specs[s].value_wide) ucd_fold<draken::ops::KeyId128>(l.dapp[s].buf[p], d, fold_nb);
                    else ucd_fold<uint64_t>(l.dapp[s].buf[p], d, fold_nb);
                }
                const size_t n = d.size();
                if (n == 0) continue;
                if (n > UINT32_MAX) {
                    err.code = 1;
                    err.msg = "COUNT(DISTINCT) spill: one partition passes 2^32 values";
                    return;
                }
                if (!pile.empty() && pile_wide != specs[s].value_wide && !write_unit()) return;
                pile_wide = specs[s].value_wide;
                int64_t* dst;
                auto m = std::make_shared<CxxMorsel>();
                m->zero_col_rows = static_cast<uint32_t>(n);
                m->columns.push_back(gb_spill_i64_column(static_cast<uint32_t>(n), dst));
                m->names.emplace_back();
                if (specs[s].value_wide) {   // lo words, then the hi words as a second column
                    int64_t* hi;
                    m->columns.push_back(gb_spill_i64_column(static_cast<uint32_t>(n), hi));
                    m->names.emplace_back();
                    size_t k = 0;
                    d.seen_w.for_each([&](const draken::ops::KeyId128& h) {
                        dst[k] = static_cast<int64_t>(h.lo);
                        hi[k++] = static_cast<int64_t>(h.hi);
                    });
                } else {
                    std::memcpy(dst, d.distinct.data(), n * 8u);
                }
                d = UCDPartition();
                pile.push_back(std::move(m));
                tags.emplace_back(static_cast<uint32_t>(s), static_cast<uint8_t>(p));
                pile_bytes += n * (specs[s].value_wide ? 16u : 8u);
                if (pile_bytes >= kUCDSpillUnitBytes && !write_unit()) return;
            }
        }
        if (!write_unit()) return;
        g.dbytes.fetch_sub(l.dbytes_reported, std::memory_order_relaxed);
        l.dbytes_reported = 0;
    }

    SinkResult sink(const MorselPtr& in, GlobalSinkState& gs, LocalSinkState& ls,
                    ErrCtx& err) override {
        auto& l = static_cast<UngroupedAggLocal&>(ls);
        // An empty filter result can arrive as a zero-row (possibly zero-column)
        // morsel — nothing to count, nothing safe to capture meta from.
        if (in->num_rows() == 0) return SinkResult::CONTINUE;
        l.rows_seen += in->num_rows();
        if (!l.init) {
            if (!capture_meta(l.meta, in, err)) return SinkResult::CONTINUE;
            l.cells.assign(specs.size(), AggCell{});
            l.strs.assign(specs.size(), std::string());
            l.quantiles.resize(specs.size());   // QuantileState: not copyable, resize (not assign)
            l.cidrs.resize(specs.size());     // Roaring32: likewise move-only
            l.hlls.resize(specs.size());
            l.tds.resize(specs.size());
            l.dparts.resize(specs.size());
            l.dapp.resize(specs.size());
            l.init = true;
        }
        uint32_t rows = in->num_rows();
        for (size_t s = 0; s < specs.size(); ++s) {
            AggCell& c = l.cells[s];
            c.rows += rows;
            if (specs[s].fn == AggFn::CountDistinct && specs[s].col_idx == kAggWholeRow) {
                // COUNT(DISTINCT *): draken hashes EVERY column into one value hash
                // per row; NULL participates as a normal value (whole-row identity),
                // so no per-row null skip. Distinct value hashes are hash-partitioned
                // for the parallel union at finalize.
                std::array<UCDPartition, kGBParts>& DP = l.dparts[s];
                size_t ncols = in->columns.size();
                std::vector<size_t> allcols(ncols);
                for (size_t col = 0; col < ncols; ++col) allcols[col] = col;
                auto dedup = [&](auto& vh) -> bool {
                    if (!compute_key_ids(in, allcols, vh, err)) return false;
                    for (uint32_t i = 0; i < rows; ++i) DP[gb_part(vh[i])].insert(vh[i]);
                    return true;
                };
                if (specs[s].value_wide) {
                    std::vector<draken::ops::KeyId128> vh;
                    if (!dedup(vh)) return SinkResult::CONTINUE;
                } else {
                    std::vector<uint64_t> vh;
                    if (!dedup(vh)) return SinkResult::CONTINUE;
                }
                continue;
            }
            if (specs[s].col_idx == kAggNoOperand) continue;
            const DrakenVector& v = in->columns[static_cast<size_t>(specs[s].col_idx)].view;
            if (specs[s].distinct_operand) {
                // SUM/AVG/STDDEV/MEDIAN(DISTINCT): COUNT(DISTINCT col)'s dedup,
                // carrying each distinct value; the cell is filled from the merged
                // sets at finalize (agg2_fold_distinct), never here.
                std::array<UCDPartition, kGBParts>& DP = l.dparts[s];
                std::vector<size_t> vcol{static_cast<size_t>(specs[s].col_idx)};
                std::vector<uint64_t> vh;
                if (!compute_row_hashes(in, vcol, vh, err)) return SinkResult::CONTINUE;
                if (v.type == DRAKEN_DECIMAL128) {
                    for (uint32_t i = 0; i < v.length; ++i) {
                        if (!sort_row_valid(v, i)) continue;
                        DP[gb_part(vh[i])].insert_raw128(vh[i], agg2_read_i128(v, i));
                    }
                } else {
                    bool is_f = l.meta[s].is_float;
                    for (uint32_t i = 0; i < v.length; ++i) {
                        if (!sort_row_valid(v, i)) continue;
                        DP[gb_part(vh[i])].insert_raw(vh[i], agg2_read_raw(v, i, is_f));
                    }
                }
                continue;
            }
            if (specs[s].fn == AggFn::Count) {
                c.valid += draken::ops::red_valid_count(v.validity, v.length);
            } else if (specs[s].fn == AggFn::CountDistinct) {
                // Draken hashes the operand value per row; dedup distinct value
                // hashes, hash-partitioned for the parallel union at finalize.
                // COUNT(DISTINCT col) ignores NULLs (c.valid unused; count is the
                // union of the partitioned sets).
                std::array<UCDPartition, kGBParts>& DP = l.dparts[s];
                std::vector<size_t> vcol{static_cast<size_t>(specs[s].col_idx)};
                // Id: the spec's value identity — 64-bit, or KeyId128 (value_wide).
                auto dedup = [&](auto& skh) -> bool {
                    using Id = std::remove_const_t<std::remove_pointer_t<decltype(skh.hashes)>>;
                    if (!compute_key_ids_shaped(in, vcol, skh, err)) return false;
                    if (skh.compressed()) {
                        // draken hashed each distinct value once: mark the hashes some
                        // VALID row references, then dedup once per marked hash, not
                        // once per row.
                        std::vector<uint8_t> ref(skh.data_length, 0);
                        for (uint32_t i = 0; i < v.length; ++i) {
                            if (sort_row_valid(v, i)) ref[skh.codes[i]] = 1;
                        }
                        std::array<uint32_t, kGBParts + 1> off{};
                        for (uint32_t j = 0; j < skh.data_length; ++j) {
                            if (ref[j] != 0) off[gb_part(skh.hashes[j]) + 1] += 1;
                        }
                        for (size_t p = 0; p < kGBParts; ++p) off[p + 1] += off[p];
                        const uint32_t nm = off[kGBParts];
                        if (l.dapp[s].on) {
                            std::array<Id*, kGBParts> w;
                            for (size_t p = 0; p < kGBParts; ++p) {
                                const uint32_t n = off[p + 1] - off[p];
                                w[p] = n != 0 ? l.dapp[s].buf[p].template run<Id>(n) : nullptr;
                            }
                            for (uint32_t j = 0; j < skh.data_length; ++j)
                                if (ref[j] != 0) *w[gb_part(skh.hashes[j])]++ = skh.hashes[j];
                            l.dapp[s].template check<Id>(DP);
                            cxx_morsel_delete(skh.owner);
                            return true;
                        }
                        l.dapp[s].offered += nm;
                        std::vector<Id> sc(nm);
                        std::vector<uint8_t> nb(nm);
                        std::array<uint32_t, kGBParts> pos;
                        for (size_t p = 0; p < kGBParts; ++p) pos[p] = off[p];
                        for (uint32_t j = 0; j < skh.data_length; ++j) {
                            if (ref[j] == 0) continue;
                            sc[pos[gb_part(skh.hashes[j])]++] = skh.hashes[j];
                        }
                        for (size_t p = 0; p < kGBParts; ++p) {
                            const uint32_t n = off[p + 1] - off[p];
                            if (n != 0) DP[p].insert_run(sc.data() + off[p], nb.data() + off[p], n);
                        }
                    } else if (l.dapp[s].on) {
                        std::array<uint32_t, kGBParts> cn{};
                        for (uint32_t i = 0; i < v.length; ++i)
                            if (sort_row_valid(v, i)) ++cn[gb_part(skh.hashes[skh.codes[i]])];
                        std::array<Id*, kGBParts> w;
                        for (size_t p = 0; p < kGBParts; ++p)
                            w[p] = cn[p] != 0 ? l.dapp[s].buf[p].template run<Id>(cn[p]) : nullptr;
                        for (uint32_t i = 0; i < v.length; ++i) {
                            if (!sort_row_valid(v, i)) continue;
                            const Id h = skh.hashes[skh.codes[i]];
                            *w[gb_part(h)]++ = h;
                        }
                        l.dapp[s].template check<Id>(DP);
                    } else {
                        for (uint32_t i = 0; i < v.length; ++i) {
                            if (!sort_row_valid(v, i)) continue;
                            const Id h = skh.hashes[skh.codes[i]];
                            DP[gb_part(h)].insert(h);
                        }
                        l.dapp[s].offered += v.length;
                    }
                    if (!l.dapp[s].on && !l.dapp[s].settled) {
                        size_t held = 0;
                        for (const UCDPartition& d : DP) held += d.size();
                        l.dapp[s].on = held >= kUCDAppendMinSet &&
                            static_cast<double>(held) >= kUCDAppendMinNew * static_cast<double>(l.dapp[s].offered);
                    }
                    cxx_morsel_delete(skh.owner);
                    return true;
                };
                if (specs[s].value_wide) {
                    ShapedKeyId128 skh;
                    if (!dedup(skh)) return SinkResult::CONTINUE;
                } else {
                    ShapedKeyHash skh;
                    if (!dedup(skh)) return SinkResult::CONTINUE;
                }
            } else if (l.meta[s].is_string) {
                bool want_max = specs[s].fn == AggFn::Max;
                if (draken_is_compressed(&v)) {
                    // §11: reduce string MIN/MAX over the referenced uniques, not
                    // per row — extreme over rows == extreme over referenced values.
                    std::vector<uint8_t> ref;
                    mark_referenced_valid(v, ref);
                    for (uint32_t j = 0; j < v.data_length; ++j) {
                        if (ref[j] == 0) continue;
                        agg2_update_str_phys(c, l.strs[s], v, j, want_max);
                    }
                } else {
                    for (uint32_t i = 0; i < v.length; ++i) {
                        if (sort_row_valid(v, i)) agg2_update_str(c, l.strs[s], v, i, want_max);
                    }
                }
            } else if (agg_fn_is_stddev_family(specs[s].fn)) {
                bool is_f = l.meta[s].is_float;
                if (agg2_moments_morsel(c, v)) continue;
                for (uint32_t i = 0; i < v.length; ++i) {
                    if (sort_row_valid(v, i)) agg2_update_stddev(c, v, i, is_f);
                }
            } else if (specs[s].fn == AggFn::CidrAgg) {
                // Operand is validated UINT32+IPV4, so the raw read is never a
                // float and the value IS the address. NULLs are skipped: a NULL
                // is not an address and so is not a member of the set. A refused
                // insert latches `overflowed` for emit to raise on — the same
                // contract the grouped path uses.
                opteryx::roaring32::Roaring32& R = l.cidrs[s];
                for (uint32_t i = 0; i < v.length; ++i) {
                    if (!sort_row_valid(v, i)) continue;
                    (void)R.add(static_cast<uint32_t>(agg2_read_raw(v, i, false)));
                }
            } else if (specs[s].fn == AggFn::Quantile) {
                // A shared-buffer spec reads its owner's buffer at finalize and
                // buffers nothing itself (AggSpec2::quantile_owner).
                if (specs[s].quantile_owner != kQuantileOwnsBuffer) continue;
                bool is_f = l.meta[s].is_float;
                opteryx::ungrouped::QuantileState& st = l.quantiles[s];
                const bool is_u64 = v.type == DRAKEN_UINT64;
                for (uint32_t i = 0; i < v.length; ++i) {
                    if (!sort_row_valid(v, i)) continue;
                    double d = agg2_raw_as_double(agg2_read_raw(v, i, is_f), is_f, is_u64);
                    if (!st.append(d)) {
                        err.code = 1;
                        err.msg = kQuantileCapExceededMsg;
                        return SinkResult::CONTINUE;
                    }
                }
            } else if (specs[s].fn == AggFn::Corr) {
                bool is_fx = l.meta[s].is_float;
                bool is_fy = l.meta[s].is_float2;
                const DrakenVector& v2 =
                    in->columns[static_cast<size_t>(specs[s].col_idx2)].view;
                const bool is_ux = v.type == DRAKEN_UINT64;
                const bool is_uy = v2.type == DRAKEN_UINT64;
                if (c.valid == 0) {
                    // The empty cell adopts the first non-NULL PAIR as its shifts.
                    uint32_t i = 0;
                    while (i < v.length && !(sort_row_valid(v, i) && sort_row_valid(v2, i))) ++i;
                    if (i == v.length) continue;   // no pair in this morsel
                    c.fshift  = agg2_raw_as_double(agg2_read_raw(v, i, is_fx), is_fx, is_ux);
                    c.fshifty = agg2_raw_as_double(agg2_read_raw(v2, i, is_fy), is_fy, is_uy);
                }
                draken::ops::PairMoments pm;
                if (draken::ops::numeric_pair_moments(v, v2, c.fshift, c.fshifty, &pm)) {
                    c.fsum += pm.sx;  c.fsumsq += pm.sxx;
                    c.fsumy += pm.sy; c.fsumyy += pm.syy; c.fsumxy += pm.sxy;
                    c.valid += static_cast<int64_t>(pm.n);
                    continue;
                }
                for (uint32_t i = 0; i < v.length; ++i) {
                    // Pairwise: skip the row unless BOTH operands are non-NULL.
                    if (!sort_row_valid(v, i) || !sort_row_valid(v2, i)) continue;
                    double x = agg2_raw_as_double(agg2_read_raw(v, i, is_fx), is_fx, is_ux);
                    double y = agg2_raw_as_double(agg2_read_raw(v2, i, is_fy), is_fy, is_uy);
                    agg2_update_corr(c, x, y);
                }
            } else if (specs[s].fn == AggFn::ApproxCountDistinct) {
                std::vector<uint64_t> vh;
                if (!approx_distinct_hashes(in, static_cast<size_t>(specs[s].col_idx), vh, err))
                    return SinkResult::CONTINUE;
                HllppSketch& sk = l.hlls[s];
                for (uint32_t i = 0; i < v.length; ++i) {
                    if (sort_row_valid(v, i)) sk.add_hash(hll_avalanche(vh[i]));
                }
            } else if (specs[s].fn == AggFn::ApproxPercentile) {
                bool is_f = l.meta[s].is_float;
                td_histogram_t* h = l.tds[s].h;
                const bool is_u64 = v.type == DRAKEN_UINT64;
                for (uint32_t i = 0; i < v.length; ++i) {
                    if (!sort_row_valid(v, i)) continue;
                    double d = agg2_raw_as_double(agg2_read_raw(v, i, is_f), is_f, is_u64);
                    td_add(h, d, 1);
                }
            } else {
                bool is_f = l.meta[s].is_float;
                if ((specs[s].fn == AggFn::Sum || specs[s].fn == AggFn::Avg)
                        && agg2_sum_morsel(c, v, is_f))
                    continue;
                bool nm = specs[s].fn == AggFn::Min || specs[s].fn == AggFn::Max
                    || specs[s].fn == AggFn::AnyValue;
                if (nm && agg2_minmax_morsel(c, v, is_f, specs[s].fn == AggFn::Max))
                    continue;
                for (uint32_t i = 0; i < v.length; ++i) {
                    if (sort_row_valid(v, i)) agg2_update(c, v, i, is_f, nm);
                }
            }
        }
        d_account(static_cast<UngroupedAggGlobal&>(gs), l, err);
        return SinkResult::CONTINUE;
    }
    void combine(GlobalSinkState& gs, LocalSinkState& ls, ErrCtx& err) override {
        auto& g = static_cast<UngroupedAggGlobal&>(gs);
        auto& l = static_cast<UngroupedAggLocal&>(ls);
        std::lock_guard<std::mutex> lk(g.mtx);
        if (!g.init) {
            g.cells.assign(specs.size(), AggCell{});
            g.strs.assign(specs.size(), std::string());
            g.quantiles.resize(specs.size());
            g.quantile_parts.resize(specs.size());
            g.cidrs.resize(specs.size());
            g.hlls.resize(specs.size());
            g.tds.resize(specs.size());
            g.dpending.resize(specs.size());
            g.dappend.resize(specs.size());
            g.meta = declared;
            g.init = true;
        }
        g.rows_seen += l.rows_seen;
        if (l.init) {
            for (size_t s = 0; s < specs.size(); ++s) {
                if (l.meta[s].is_string)   // BEFORE agg2_merge (reads pre-merge valid)
                    agg2_merge_str(g.cells[s], l.cells[s], g.strs[s], l.strs[s],
                                   specs[s].fn == AggFn::Max);
                agg2_merge(g.cells[s], l.cells[s]);
                if (specs[s].fn == AggFn::Quantile && l.quantiles[s].size > 0) {
                    // Parked, not copied: the move hands over the buffer and its
                    // budget charge together. Merged once in finalize.
                    g.quantile_parts[s].push_back(std::move(l.quantiles[s]));
                }
                if (specs[s].fn == AggFn::CidrAgg) {
                    // Union: order- and duplication-insensitive, so the worker
                    // split cannot change the answer.
                    (void)g.cidrs[s].merge_from(l.cidrs[s]);
                }
                if (specs[s].fn == AggFn::ApproxCountDistinct) {
                    if (!g.hlls[s].merge(l.hlls[s])) {
                        err.code = 1;
                        err.msg = "APPROX_COUNT_DISTINCT sketch merge "
                                  "failed (precision mismatch) — unreachable, every "
                                  "sketch shares one fixed precision";
                        return;
                    }
                }
                if (specs[s].fn == AggFn::ApproxPercentile) {
                    td_merge(g.tds[s].h, l.tds[s].h);
                }
                if (specs[s].fn == AggFn::CountDistinct || specs[s].distinct_operand) {
                    for (size_t part = 0; part < kGBParts; ++part) {
                        if (l.dapp[s].buf[part].words != 0)
                            g.dappend[s][part].push_back(std::move(l.dapp[s].buf[part]));
                        if (l.dparts[s][part].size() > 0)
                            g.dpending[s][part].push_back(
                                std::move(l.dparts[s][part]));
                    }
                }
                if (l.meta[s].captured && !g.meta[s].captured) g.meta[s] = l.meta[s];
            }
        }
    }
    void finalize(GlobalSinkState& gs, ErrCtx& err) override {
        auto& g = static_cast<UngroupedAggGlobal&>(gs);
        if (zero_key_group) {
            // A seed folds rows the sink never sees, so rows_seen could not tell an
            // empty input from a fully covered one - the compiler never pairs them.
            if (!seed.empty()) {
                err.code = 1;
                err.msg = "zero-key GROUP BY was given an aggregate statistics seed — "
                          "fail loud, never a silent wrong answer";
                return;
            }
            if (g.rows_seen == 0) return;   // GROUP BY over zero rows: zero groups
        }
        if (!g.init) {
            // zero morsels ever arrived: COUNT()=0, SUM/AVG/MIN/MAX=NULL
            g.cells.assign(specs.size(), AggCell{});
            g.strs.assign(specs.size(), std::string());
            g.quantiles.resize(specs.size());
            g.quantile_parts.resize(specs.size());
            g.cidrs.resize(specs.size());
            g.hlls.resize(specs.size());
            g.tds.resize(specs.size());
            g.dpending.resize(specs.size());
            g.dappend.resize(specs.size());
            g.meta = declared;
        }
        // Exact quantiles: merge the workers' parked buffers into ONE, reserved at the
        // exact total in a single reallocation. The largest is adopted, not copied
        // (realloc may extend it in place); every other one is memcpy'd and freed at
        // once, so the peak is the total plus the buffers not yet copied.
        for (size_t s = 0; s < specs.size(); ++s) {
            std::vector<opteryx::ungrouped::QuantileState>& parts = g.quantile_parts[s];
            if (parts.empty()) continue;
            if (g.quantiles[s].size != 0) {
                err.code = 1;
                err.msg = "exact-quantile merge found values already in the global "
                          "buffer — fail loud, never a silently dropped buffer";
                return;
            }
            size_t total = 0, largest = 0;
            for (size_t k = 0; k < parts.size(); ++k) {
                total += parts[k].size;
                if (parts[k].size > parts[largest].size) largest = k;
            }
            opteryx::ungrouped::QuantileState& dst = g.quantiles[s];
            dst = std::move(parts[largest]);
            if (!dst.reserve_exact(total)) {
                err.code = 1;
                err.msg = kQuantileCapExceededMsg;
                return;
            }
            for (size_t k = 0; k < parts.size(); ++k) {
                if (k == largest) continue;
                dst.append_reserved(parts[k]);
                parts[k] = opteryx::ungrouped::QuantileState{};   // free it now
            }
            parts.clear();
        }
        // The planner's statistics seed: covered row groups' partials, merged as if
        // their rows had been sunk. The seed's operand type IS the scan's decoded
        // type - a captured type that disagrees means the plan and the scan
        // describe different columns, which must fail, never merge.
        if (!seed.empty()) {
            if (seed.size() != specs.size()) {
                err.code = 1;
                err.msg = "aggregate statistics seed does not match the aggregates — "
                          "fail loud, never a silent wrong answer";
                return;
            }
            for (size_t s = 0; s < specs.size(); ++s) {
                if (!seed[s].seeded) continue;
                if (specs[s].col_idx >= 0) {
                    if (g.meta[s].captured && g.meta[s].type != seed[s].type) {
                        err.code = 1;
                        err.msg = "aggregate statistics seed was planned for a different "
                                  "operand type than the scan decodes — fail loud";
                        return;
                    }
                    if (!g.meta[s].captured) {
                        g.meta[s].type = seed[s].type;
                        g.meta[s].is_float = false;
                        g.meta[s].is_string = false;
                        g.meta[s].captured = true;
                    }
                }
                agg2_merge(g.cells[s], agg2_seed_cell(seed[s]));
            }
        }
        // COUNT(DISTINCT): union each spec's queued worker sets. Partitions are
        // disjoint by hash, so (spec, partition) sets union AND count in parallel
        // (one-shot pool-let, same pattern as GroupBySink::finalize).
        // SUM/AVG/STDDEV/MEDIAN(DISTINCT) ride the same union; each item's merged
        // set is kept and folded into the spec's cell below.
        std::vector<std::atomic<int64_t>> dcounts(specs.size());
        for (auto& dc : dcounts) dc.store(0);
        std::vector<std::pair<size_t, size_t>> items;   // (spec, partition)
        std::vector<UCDPartition> item_sets;            // distinct_operand items only
        {
            // Spilled COUNT(DISTINCT) runs, by (spec, partition): claim indices.
            std::vector<std::vector<size_t>> dclaims;
            if (g.dspill.spilled()) {
                if (!g.dspill.seal() || g.dspill.claim_count() != g.dspill_tag.size()) {
                    err.code = 1;
                    err.msg = g.dspill.failed() ? g.dspill.error().c_str()
                                                : "COUNT(DISTINCT) spill: claims do not match the runs written";
                    return;
                }
                dclaims.resize(specs.size() * kGBParts);
                for (size_t i = 0; i < g.dspill_tag.size(); ++i)
                    dclaims[g.dspill_tag[i].first * kGBParts + g.dspill_tag[i].second].push_back(i);
            }
            auto claims_of = [&dclaims](size_t s, size_t part) -> const std::vector<size_t>* {
                return dclaims.empty() ? nullptr : &dclaims[s * kGBParts + part];
            };
            size_t queued = 0;
            for (size_t s = 0; s < specs.size(); ++s) {
                if (specs[s].fn != AggFn::CountDistinct && !specs[s].distinct_operand)
                    continue;
                for (size_t part = 0; part < kGBParts; ++part) {
                    const std::vector<size_t>* cl = claims_of(s, part);
                    for (const UCDBuf& b : g.dappend[s][part]) queued += b.words;
                    if (!g.dpending[s][part].empty() || !g.dappend[s][part].empty() || (cl != nullptr && !cl->empty())) {
                        items.emplace_back(s, part);
                        for (const UCDPartition& d : g.dpending[s][part])
                            queued += d.size();
                        if (cl != nullptr) queued += 65536 * cl->size();   // never inline a spilled read-back
                    }
                }
            }
            item_sets.resize(items.size());
            if (!items.empty()) {
                unsigned nt = static_cast<unsigned>(g.query_dop);
                if (nt > items.size()) nt = static_cast<unsigned>(items.size());
                if (queued < 65536) nt = 1;   // small distinct: inline
                std::atomic<size_t> next{0};
                std::atomic<bool> read_failed{false};
                auto worker = [&](unsigned) {
                    UCDScratch scratch;
                    for (;;) {
                        size_t it = next.fetch_add(1);
                        if (it >= items.size() || read_failed.load(std::memory_order_relaxed)) break;
                        size_t sp = items[it].first;
                        size_t part = items[it].second;
                        auto& list = g.dpending[sp][part];
                        const std::vector<size_t>* cl = claims_of(sp, part);
                        const bool has_runs = cl != nullptr && !cl->empty();
                        auto& bufs = g.dappend[sp][part];
                        // One worker's set and nothing else is already the answer (below).
                        const bool one_set = list.size() == 1 && bufs.empty();
                        if (!specs[sp].distinct_operand && !has_runs && !one_set) {
                            auto count = [&](auto tag) -> int64_t {
                                using Id = decltype(tag);
                                std::vector<std::pair<const Id*, size_t>> spans;
                                std::vector<std::vector<Id>> held;
                                for (const UCDPartition& d : list) {
                                    if constexpr (sizeof(Id) == 8) {
                                        spans.emplace_back(d.distinct.data(), d.distinct.size());
                                    } else {
                                        held.emplace_back();
                                        held.back().reserve(d.seen_w.size());
                                        d.seen_w.for_each([&](const Id& h) { held.back().push_back(h); });
                                        spans.emplace_back(held.back().data(), held.back().size());
                                    }
                                }
                                for (const UCDBuf& b : bufs) ucd_add_spans<Id>(b, spans);
                                return ucd_count_leaves<Id>(spans, scratch);
                            };
                            dcounts[sp].fetch_add(specs[sp].value_wide ? count(draken::ops::KeyId128{})
                                                                       : count(uint64_t{0}));
                            list.clear();
                            bufs.clear();
                            continue;
                        }
                        size_t total = 0;
                        for (const UCDPartition& d : list) total += d.size();
                        UCDPartition merged;
                        if (!list.empty()) merged = std::move(list[0]);
                        if (!has_runs) {
                            // Size the union once from the exact sum of worker sets: no doubling
                            // rehashes. Not with spilled runs: their sum counts every repeat
                            // across spills.
                            if (specs[sp].value_wide) {
                                merged.seen_w.reserve(total);
                            } else {
                                merged.seen.reserve(total);
                                merged.distinct.reserve(total);
                            }
                        }
                        int64_t cnt = static_cast<int64_t>(merged.size());
                        for (size_t i = 1; i < list.size(); ++i) {
                            cnt += merged.absorb(list[i]);
                            list[i] = UCDPartition();
                        }
                        if (has_runs) {
                            std::vector<uint8_t> nb;
                            for (UCDBuf& b : bufs) {
                                if (specs[sp].value_wide) ucd_fold<draken::ops::KeyId128>(b, merged, nb);
                                else ucd_fold<uint64_t>(b, merged, nb);
                            }
                            cnt = static_cast<int64_t>(merged.size());
                            for (size_t idx : *cl) {
                                MorselPtr m;
                                const size_t ncol = specs[sp].value_wide ? 2 : 1;
                                if (!g.dspill.get(idx, m) || m->columns.size() != ncol) {
                                    read_failed.store(true, std::memory_order_relaxed);
                                    return;
                                }
                                const DrakenVector& v = m->columns[0].view;
                                const uint64_t* h = static_cast<const uint64_t*>(v.data);
                                if (ncol == 2) {
                                    const DrakenVector& vh = m->columns[1].view;
                                    const uint64_t* hi = static_cast<const uint64_t*>(vh.data);
                                    for (uint32_t r = 0; r < v.length; ++r)
                                        if (merged.insert(draken::ops::KeyId128{
                                                h[v.selection[r]], hi[vh.selection[r]]}))
                                            cnt += 1;
                                } else {
                                    for (uint32_t r = 0; r < v.length; ++r)
                                        if (merged.insert(h[v.selection[r]])) cnt += 1;
                                }
                            }
                        }
                        dcounts[sp].fetch_add(cnt);
                        if (specs[sp].distinct_operand) item_sets[it] = std::move(merged);
                    }
                };
                fork_join(nt, worker);
                if (read_failed.load()) {
                    err.code = 1;
                    err.msg = g.dspill.failed() ? g.dspill.error().c_str()
                                                : "COUNT(DISTINCT) spill: a read-back run is not its spec's hash columns";
                    return;
                }
            }
            g.dspill.release();
        }
        // Fold each distinct_operand spec's merged sets into its cell, in (spec,
        // partition) order. Serial: one sequential pass over the distinct values,
        // and MEDIAN's state is not safe to append to from several threads.
        for (size_t it = 0; it < items.size(); ++it) {
            size_t sp = items[it].first;
            if (!specs[sp].distinct_operand) continue;
            if (!agg2_fold_distinct(g.cells[sp], g.quantiles[sp], specs[sp].fn,
                                    g.meta[sp].is_float,
                                    g.meta[sp].type == DRAKEN_UINT64,
                                    item_sets[it], err))
                return;
            item_sets[it] = UCDPartition();
        }
        auto m = std::make_shared<CxxMorsel>();
        m->zero_col_rows = 1;
        for (size_t s = 0; s < specs.size(); ++s) {
            // One-group lane views over the AggCell scalars — the SAME emitters
            // the grouped sink uses, never a second copy of the emit semantics.
            const AggCell& c = g.cells[s];
            GBKind kind = gb_kind_of(specs[s], g.meta[s]);
            int64_t rows1 = c.rows, valid1 = c.valid, i641 = 0;
            if (kind == GBKind::CountDistinct)
                valid1 = dcounts[s].load();
            double f641 = c.fsum;
            double f64sq1 = c.fsumsq;
            double f64y1 = c.fsumy, f64yy1 = c.fsumyy, f64xy1 = c.fsumxy;
            __int128 i1281 = 0;
            switch (kind) {
                case GBKind::SumI:
                    if (c.isum > static_cast<__int128>(INT64_MAX)
                            || c.isum < static_cast<__int128>(INT64_MIN)) {
                        err.code = 1;
                        err.msg = "SUM overflow: exact integer sum exceeds INT64 — "
                                  "fail loud, never a wrapped answer";
                        return;
                    }
                    i641 = static_cast<int64_t>(c.isum);
                    break;
                case GBKind::MinMaxNum:
                    // Min and AnyValue both read the min lane — see AggFn::AnyValue.
                    i641 = (specs[s].fn == AggFn::Max) ? c.max_raw : c.min_raw;
                    break;
                case GBKind::AvgI:   // averages divide from the exact int128 sum
                case GBKind::SumD128:
                case GBKind::AvgD128:
                    i1281 = c.isum;
                    break;
                case GBKind::MinMaxD128:
                    i1281 = (specs[s].fn == AggFn::Max) ? c.max128 : c.min128;
                    break;
                default:
                    break;
            }
            // The one string extreme, referred to in place (g.strs outlives the emit).
            GBStrExt sext1{};
            gbs_refer(sext1, reinterpret_cast<const uint8_t*>(g.strs[s].data()),
                      static_cast<uint32_t>(g.strs[s].size()));
            GBLaneView lv;
            lv.rows = &rows1; lv.valid = &valid1; lv.i64 = &i641;
            lv.f64 = &f641; lv.f64sq = &f64sq1; lv.i128 = &i1281; lv.sext = &sext1;
            lv.f64y = &f64y1; lv.f64yy = &f64yy1; lv.f64xy = &f64xy1;
            // A shared-buffer quantile reads its owner's (checked at capture).
            lv.quantile = &g.quantiles[specs[s].quantile_owner == kQuantileOwnsBuffer
                                           ? s : static_cast<size_t>(specs[s].quantile_owner)];
            lv.cidr = &g.cidrs[s];   // one "group": the whole column
            lv.hll = &g.hlls[s];
            lv.td = &g.tds[s];
            lv.pct_spec = &specs[s];
            lv.quantile_width = static_cast<unsigned>(g.query_dop);
            m->columns.push_back(emit_lane_column(g.meta[s], kind, lv, 1, err));
            if (err.code != 0) return;
            m->names.push_back(specs[s].name);
        }
        if (!out->append(m)) {
            err.code = 1;
            err.msg = out->error().c_str();
        }
    }
};

// ---- GroupBySink v3: hash-partitioned, columnar keys + columnar collectors ----------
// v2 (partitioned flat tables + arena keys) fixed the serial-merge wall but kept
// row-shaped storage: 104-byte AggCells × stride per group (28 GB at clickbench
// Q33's ~90M groups — paging territory), per-row key serialization with length
// framing, and emit-time key re-parsing. v3 adopts the proven pre-rewrite
// operator's shape inside the partitioned skeleton:
//   • collectors are per-spec COLUMNAR LANES (8B each), allocated only for what
//     the spec's GBKind needs — update, merge, and emit are per-COLUMN passes
//     that dispatch on the kind once, never per row.
//   • keys live in per-column row stores (GroupKeyColumn), appended once per NEW
//     group and read in place at emit. Identity is the key id K (CarcharIndex):
//     the 64-bit hash for one fixed-width key of 8 B or less, else the 128-bit
//     KeyId128, compared whole (both words). Key bytes are never compared.
//   • sink: rows hash-partition (gb_part over the 64-bit draken row hash)
//     into kGBParts flat open-addressing tables per worker; the 64-bit hash is
//     STORED so no later phase re-hashes.
//   • combine: O(kGBParts) std::move's under the mutex — queued, never merged
//     inline.
//   • finalize: partitions are disjoint, so they merge AND emit in parallel;
//     output order across partitions is unspecified — exactly SQL's contract
//     for GROUP BY without ORDER BY.


// Per-spec columnar collector lanes. Growth is resize (zero-filling the new groups)
// once per morsel per partition — never per row, never per group. The fixed-width
// lanes are segmented arrays (gb_block_store.hpp): growth appends a recycled segment,
// never copies; the per-group OBJECT lanes (strings, lists, sketches) stay vectors.
struct GBLanes {
    GBSegVec<int64_t>  valid;   // non-NULL operand rows (every kind but Rows)
    GBSegVec<int64_t>  i64;     // SumI/AvgI exact sums; MinMaxNum raw containers
    GBSegVec<double>   f64;     // SumF/AvgF sums; Stddev family/Corr Σ(x-K)
    GBSegVec<double>   f64sq;   // Stddev family/Corr Σ(x-K)²
    GBSegVec<double>   f64y;    // Corr Σy
    GBSegVec<double>   f64yy;   // Corr Σy²
    GBSegVec<double>   f64xy;   // Corr Σxy
    // Stddev family/Corr: the group's shift K — f64/f64sq/f64xy are moments about it
    // (see agg2_merge_moments). f64ky is Corr's y shift.
    GBSegVec<double>   f64k;
    GBSegVec<double>   f64ky;
    GBSegVec<uint64_t> mkey;    // MinMaxNum normalized order keys (sort_num_key)
    GBSegVec<__int128> i128;    // SumD128/AvgD128 sums; MinMaxD128 extremes
    GBSegVec<GBStrExt> sext;    // MinMaxStr extremes (records)
    GBSegVec<GBMinMaxRec> mm;   // MinMaxPair records (keys + count)
    // MinMaxStr long-extreme bytes. Shared so the (adopting) merge can keep a source's
    // bytes alive (skeep) after the source table is released.
    std::shared_ptr<GBArena> sbytes;
    std::vector<std::shared_ptr<GBArena>> skeep;   // adopted sources' bytes
    std::vector<GBArrayAggState> aa;  // ArrayAgg per-group element lists
    std::vector<opteryx::roaring32::Roaring32> cidr;  // CidrAgg per-group address sets
    std::vector<opteryx::ungrouped::QuantileState> quantile;  // Quantile per-group buffers (MEDIAN / PERCENTILE_CONT)
    std::vector<HllppSketch> hll;  // ApproxCountDistinct per-group sketches
    std::vector<TDigestPtr> td;    // ApproxPercentile per-group sketches

    // First-segment size for every fixed-width lane (see GBPartData::hint_rows).
    void hint(size_t rows) noexcept {
        valid.hint(rows); i64.hint(rows); f64.hint(rows); f64sq.hint(rows);
        f64y.hint(rows); f64yy.hint(rows); f64xy.hint(rows); mkey.hint(rows);
        f64k.hint(rows); f64ky.hint(rows);
        i128.hint(rows); sext.hint(rows); mm.hint(rows);
    }
};

// Exchange groups `a` and `b`'s state in every lane this spec allocated. Kind-blind
// on purpose: gb_lanes_resize sizes exactly the lanes a kind uses and leaves the
// rest EMPTY, so "swap every non-empty lane" is exactly that kind's lane set.
// A move, never a recompute — which is what lets the top-k cut (GroupBySink::
// topk_select) relocate digests, bitmaps and lists without changing their answer.
inline void gb_lanes_swap(GBLanes& L, size_t a, size_t b) {
    auto sw = [a, b](auto& lane) { if (!lane.empty()) std::swap(lane[a], lane[b]); };
    sw(L.valid); sw(L.i64); sw(L.f64); sw(L.f64sq); sw(L.f64y); sw(L.f64yy);
    sw(L.f64xy); sw(L.f64k); sw(L.f64ky); sw(L.mkey); sw(L.i128); sw(L.sext); sw(L.mm); sw(L.aa); sw(L.cidr);
    sw(L.quantile); sw(L.hll); sw(L.td);
}

inline void gb_lanes_resize(GBLanes& L, GBKind k, size_t n) {
    switch (k) {
        case GBKind::Rows:
            return;   // shared per-partition rows lane, not per-spec
        case GBKind::Valid:
        case GBKind::CountDistinct:   // the dedup table lives on the partition
            L.valid.resize(n);
            return;
        case GBKind::SumI:
            L.valid.resize(n); L.i64.resize(n);
            return;
        case GBKind::SumF: case GBKind::AvgF:
            L.valid.resize(n); L.f64.resize(n);
            return;
        case GBKind::Stddev:
        case GBKind::StddevSamp:
        case GBKind::VarPop:
        case GBKind::VarSamp:
            L.valid.resize(n); L.f64.resize(n); L.f64sq.resize(n); L.f64k.resize(n);
            return;
        case GBKind::Corr:
            L.valid.resize(n); L.f64.resize(n); L.f64sq.resize(n);
            L.f64y.resize(n); L.f64yy.resize(n); L.f64xy.resize(n);
            L.f64k.resize(n); L.f64ky.resize(n);
            return;
        // AvgI sums exact int128 (overflow-proof); SUM's OUTPUT is INT64 so its
        // int64 lane + loud overflow trap loses nothing.
        case GBKind::AvgI:
        case GBKind::SumD128: case GBKind::AvgD128: case GBKind::MinMaxD128:
            L.valid.resize(n); L.i128.resize(n);
            return;
        case GBKind::MinMaxNum:
            L.valid.resize(n); L.i64.resize(n); L.mkey.resize(n);
            return;
        case GBKind::MinMaxPair:
            L.mm.resize(n);   // value-initialised: valid 0 = no value yet
            return;
        case GBKind::MinMaxPartner:
            return;   // no lanes: emit reads the owner spec's record (see lane_view)
        case GBKind::MinMaxStr:
            L.valid.resize(n); L.sext.resize(n);
            if (!L.sbytes) L.sbytes = std::make_shared<GBArena>();
            return;
        case GBKind::ArrayAgg:
            // No `valid` lane: an ARRAY_AGG row is never NULL, and the element
            // count is the state's own nulls.size().
            L.aa.resize(n);
            return;
        case GBKind::CidrAgg:
            // No `valid` lane: a CIDR_AGG row is never NULL — a group holding no
            // non-NULL addresses is the EMPTY set, which emits an empty array.
            // resize() default-constructs empty Roaring32s, the right initial
            // state for a new group (they are move-only, like QuantileState, so a
            // copy cannot double-release their budget charge).
            L.cidr.resize(n);
            return;
        case GBKind::Quantile:
            // No `valid` lane: null-ness is the state's own size==0 (see
            // emit_lane_column). resize() default-constructs new QuantileStates
            // (empty, size==0) — the correct initial state for a new group.
            L.quantile.resize(n);
            return;
        case GBKind::QuantileShared:
            return;   // no lanes: emit reads the owner spec's (see lane_view)
        case GBKind::ApproxCountDistinct:
            // No `valid` lane: never NULL (see emit_lane_column). resize()
            // default-constructs new HllppSketches (precision 14, matching the
            // legacy collector's default — see AggFn::ApproxCountDistinct).
            L.hll.resize(n);
            return;
        case GBKind::ApproxPercentile:
            // No `valid` lane: null-ness is the digest's own td_size()==0 (see
            // emit_lane_column). resize() default-constructs fresh TDigestPtrs.
            L.td.resize(n);
            return;
    }
}

// ---- row-kind pass C, shared by every keying path -----------------------------------
// The per-row update of the plain numeric kinds is the same arithmetic whichever way
// a row found its group: the hash path (partition of mk_hash[i], mk_ent[i]), the
// dictionary path (partition and group of the row's CODE) or the direct-array path
// (the row's slot). `at(i)` resolves row i to its lane set and group; the kind is
// dispatched once, the loop is tight, and the resolver inlines.
inline bool gb_kind_row_resolvable(GBKind k) {
    switch (k) {
        case GBKind::Valid: case GBKind::SumI: case GBKind::AvgI:
        case GBKind::SumF: case GBKind::AvgF: case GBKind::MinMaxNum:
        case GBKind::MinMaxPair: case GBKind::MinMaxPartner:
            return true;
        default:
            return false;
    }
}

// Row i's lane set and group. LT is GBLanes (segmented) or GBFlatLanes (plain
// pointers); the update loops spell the lanes identically over both.
template <class LT>
struct GBRowRef {
    LT* L;
    uint32_t e;
};
using GBRowLane = GBRowRef<GBLanes>;

// A spec's lanes in one partition as plain pointers. Valid only when every fixed-width
// lane the spec uses is ONE segment over the partition's groups (gb_flat_lanes says
// so) — with flush windows sized from their predecessor that is the normal case. Same
// member names as GBLanes, so a loop written against `L.valid[e]` compiles over either.
// Why: under -fno-strict-aliasing the segmented accessor reloads its segment table
// after every lane store; a pointer loaded once per morsel does not (MEASURED,
// ClickBench 2026-10-12: pass C +9..34% on Q08/Q09/Q28/Q35 through the accessor).
struct GBFlatLanes {
    int64_t*  valid = nullptr;
    int64_t*  i64   = nullptr;
    double*   f64   = nullptr;
    double*   f64sq = nullptr;
    double*   f64y  = nullptr;
    double*   f64yy = nullptr;
    double*   f64xy = nullptr;
    double*   f64k  = nullptr;
    double*   f64ky = nullptr;
    uint64_t* mkey  = nullptr;
    __int128* i128  = nullptr;
    GBStrExt* sext  = nullptr;
    GBMinMaxRec* mm = nullptr;
    GBArena*  sbytes = nullptr;
    GBArrayAggState* aa = nullptr;
    opteryx::roaring32::Roaring32* cidr = nullptr;
    opteryx::ungrouped::QuantileState* quantile = nullptr;
    HllppSketch* hll = nullptr;
    TDigestPtr* td = nullptr;
};

// Point f at L's lanes over its n groups. False when a fixed-width lane spans more
// than one segment (the caller then keeps the segmented lanes).
inline bool gb_flat_lanes(GBLanes& L, size_t n, GBFlatLanes& f) {
    bool ok = true;
    auto take = [&ok, n](auto& lane, auto*& out) {
        if (lane.empty()) { out = nullptr; return; }
        out = lane.run_ptr(0, n);
        ok = ok && out != nullptr;
    };
    take(L.valid, f.valid); take(L.i64, f.i64); take(L.f64, f.f64); take(L.f64sq, f.f64sq);
    take(L.f64y, f.f64y); take(L.f64yy, f.f64yy); take(L.f64xy, f.f64xy);
    take(L.f64k, f.f64k); take(L.f64ky, f.f64ky);
    take(L.mkey, f.mkey); take(L.i128, f.i128); take(L.sext, f.sext); take(L.mm, f.mm);
    f.sbytes = L.sbytes.get(); f.aa = L.aa.data(); f.cidr = L.cidr.data();
    f.quantile = L.quantile.data(); f.hll = L.hll.data(); f.td = L.td.data();
    return ok;
}

// The MinMaxStr byte arena of either lane form.
inline GBArena& gb_sbytes(GBLanes& L) noexcept { return *L.sbytes; }
inline GBArena& gb_sbytes(GBFlatLanes& L) noexcept { return *L.sbytes; }

template <class RD, class Resolve>
inline bool gb_apply_row_kind_rd(GBKind kind, bool want_max, bool is_f, const DrakenVector& v,
                                 uint32_t rows, Resolve&& at, ErrCtx& err) {
    const DrakenType   vtype  = v.type;
    const void*        vdata  = v.data;
    const uint32_t*    vsel   = v.selection;
    const uint8_t*     vvalid = v.validity;   // nullptr ⟹ all rows valid
    const bool         is_u64 = vtype == DRAKEN_UINT64;
    auto row_ok = [vvalid](uint32_t i) -> bool {
        return vvalid == nullptr || ((vvalid[i >> 3] >> (i & 7)) & 1u);
    };
    switch (kind) {
        case GBKind::Valid:
            for (uint32_t i = 0; i < rows; ++i) {
                if (!row_ok(i)) continue;
                const auto r = at(i);
                r.L->valid[r.e] += 1;
            }
            return true;
        case GBKind::SumI:
            for (uint32_t i = 0; i < rows; ++i) {
                if (!row_ok(i)) continue;
                const auto r = at(i);
                int64_t raw = RD::at(vdata, vsel[i]);
                if (!agg2_sum_i64_add(r.L->i64[r.e], raw, is_u64)) {
                    err.code = 1;
                    err.msg = "SUM overflow: exact integer sum exceeds INT64 "
                              "— fail loud, never a wrapped answer";
                    return false;
                }
                r.L->valid[r.e] += 1;
            }
            return true;
        case GBKind::AvgI:
            for (uint32_t i = 0; i < rows; ++i) {
                if (!row_ok(i)) continue;
                const auto r = at(i);
                r.L->i128[r.e] += agg2_raw_as_i128(RD::at(vdata, vsel[i]), is_u64);
                r.L->valid[r.e] += 1;
            }
            return true;
        case GBKind::SumF:
        case GBKind::AvgF:
            for (uint32_t i = 0; i < rows; ++i) {
                if (!row_ok(i)) continue;
                const auto r = at(i);
                int64_t bits = RD::at(vdata, vsel[i]);
                double d;
                std::memcpy(&d, &bits, sizeof(d));
                r.L->f64[r.e] += d;
                r.L->valid[r.e] += 1;
            }
            return true;
        case GBKind::MinMaxNum:
            for (uint32_t i = 0; i < rows; ++i) {
                if (!row_ok(i)) continue;
                const auto r = at(i);
                auto& L = *r.L;
                const uint32_t e = r.e;
                uint64_t kk = sort_num_key(v, i);
                if (L.valid[e] == 0 || (want_max ? kk > L.mkey[e] : kk < L.mkey[e])) {
                    L.mkey[e] = kk;
                    L.i64[e] = agg2_read_raw(v, i, is_f);
                }
                L.valid[e] += 1;
            }
            return true;
        case GBKind::MinMaxPair:
            // One key, one record: both extremes and the count in one cache line.
            for (uint32_t i = 0; i < rows; ++i) {
                if (!row_ok(i)) continue;
                const auto r = at(i);
                GBMinMaxRec& m = r.L->mm[r.e];
                const uint64_t kk = sort_num_key(v, i);
                const bool first = m.valid == 0;
                m.min_key = (first || kk < m.min_key) ? kk : m.min_key;
                m.max_key = (first || kk > m.max_key) ? kk : m.max_key;
                m.valid += 1;
            }
            return true;
        case GBKind::MinMaxPartner:
            return true;   // the owner's record carries both extremes
        default:
            err.code = 1;
            err.msg = "gb_apply_row_kind: aggregate kind has no row-kind update — "
                      "eligibility gate and dispatch disagree, fail loud";
            return false;
    }
}

// gb_apply_row_kind_rd with the operand's reader resolved once (gb_with_raw_reader).
// MIN/MAX read through the sort-key normaliser, not the reader, so one instantiation
// serves every operand type there.
template <class Resolve>
inline bool gb_apply_row_kind(GBKind kind, bool want_max, bool is_f, const DrakenVector& v,
                              uint32_t rows, Resolve&& at, ErrCtx& err) {
    if (kind == GBKind::MinMaxNum || kind == GBKind::MinMaxPair || kind == GBKind::MinMaxPartner)
        return gb_apply_row_kind_rd<GBRawInt<int64_t>>(kind, want_max, is_f, v, rows, at, err);
    return gb_with_raw_reader(v.type, is_f, [&](auto rd) {
        return gb_apply_row_kind_rd<decltype(rd)>(kind, want_max, is_f, v, rows, at, err);
    });
}

// ---- DIRECT-ARRAY GROUP BY (PoC 2026-10-09, after Rayforce's "DA" path) ------------
// Integer keys whose combined value range fits a slot budget need no hash and no
// probe: each key maps to a digit (value - min, with one extra digit for NULL) and the
// digits combine mixed-radix into one dense slot id, gid = Σ digit_k * stride_k. A
// worker accumulates into arrays indexed by slot — only the lanes its specs need —
// and at combine (or when a morsel falls outside the layout) its occupied slots are
// turned into ordinary groups of the hash partitions, so the merge, top-k cut, seed
// and emit downstream are the hash path's, unchanged.
//
// Layout: the planner's manifest bounds when every key has them, else a prescan of
// the worker's first morsel. A key value outside the layout is never "handled" — the
// worker spills what it has into the hash partitions and hashes from then on.
// OPTERYX_GB_DA=0 disables (read per query, for A/B from one binary).
// Few-groups pass C (pass_c_few): at most this many groups per worker, summed into
// this many interleaved local copies per group (a power of two).
constexpr size_t   kGBFewGroups = 64;
constexpr uint32_t kGBFewLanes = 4;

constexpr size_t   kGBDAMaxKeys = 8;
constexpr uint64_t kGBDAMinSlots = 262144;               // Rayforce: max(n/8, 262144)
// Per-WORKER cap (architect, 2026-10-09). Rayforce's n/8 is a whole-column budget;
// here every worker holds its own arrays, so n/8 alone grows with the table and the
// DOP (100M rows x 16 workers ≈ GBs per aggregate). 2^19 (lowered from 2^20,
// architect 2026-10-31): a 1M-slot layout lost to hashing, h2o GROUP BY id6 911 ms
// DA vs 545 ms hashed; 2^17..2^20 were flat on every smaller layout measured.
// Per architecture (architect 2026-12-07): on Linux aarch64 (Axion n4a) id6 at 2^20
// is DA 607 vs hashed 625 ms under glibc and 602 vs 836 ms under mimalloc
// PURGE_DELAY=100 (prod). Apple keeps the Mac-measured 2^19; x86 is unmeasured.
#if defined(__aarch64__) && !defined(__APPLE__)
constexpr uint64_t kGBDAMaxSlots = uint64_t(1) << 20;
#else
constexpr uint64_t kGBDAMaxSlots = uint64_t(1) << 19;
#endif

inline bool gb_da_key_type_ok(DrakenType t) {
    switch (t) {
        case DRAKEN_INT8: case DRAKEN_INT16: case DRAKEN_INT32: case DRAKEN_INT64:
        case DRAKEN_UINT8: case DRAKEN_UINT16: case DRAKEN_UINT32:
        case DRAKEN_DATE32:
            return true;
        default:
            return false;
    }
}

// Static dispatch on the key's physical type, once per key per morsel.
template <class F>
inline void gb_da_with_type(DrakenType t, F&& f) {
    switch (t) {
        case DRAKEN_INT8:   f(int8_t{});   return;
        case DRAKEN_INT16:  f(int16_t{});  return;
        case DRAKEN_INT32:
        case DRAKEN_DATE32: f(int32_t{});  return;
        case DRAKEN_INT64:  f(int64_t{});  return;
        case DRAKEN_UINT8:  f(uint8_t{});  return;
        case DRAKEN_UINT16: f(uint16_t{}); return;
        case DRAKEN_UINT32: f(uint32_t{}); return;
        default:            return;   // unreachable: gb_da_key_type_ok gates capture
    }
}

// Min/max of one key over the morsel's non-NULL rows. Returns false as soon as the
// range alone exceeds `budget` (checked every 4096 rows — Rayforce's early abort).
// any = false when every row is NULL.
template <typename T>
inline bool gb_da_prescan(const DrakenVector& v, uint32_t rows, uint64_t budget,
                          int64_t& mn, int64_t& mx, bool& any) {
    const T* d = static_cast<const T*>(v.data);
    const uint32_t* sel = v.selection;
    const uint8_t* val = v.validity;
    int64_t lo = INT64_MAX, hi = INT64_MIN;
    for (uint32_t base = 0; base < rows; base += 4096) {
        const uint32_t end = rows - base < 4096 ? rows : base + 4096;
        for (uint32_t i = base; i < end; ++i) {
            if (val != nullptr && ((val[i >> 3] >> (i & 7)) & 1u) == 0) continue;
            const int64_t x = static_cast<int64_t>(d[sel[i]]);
            lo = x < lo ? x : lo;
            hi = x > hi ? x : hi;
        }
        if (lo <= hi && static_cast<unsigned __int128>(
                static_cast<__int128>(hi) - lo + 2) > budget)
            return false;
    }
    any = lo <= hi;
    mn = any ? lo : 0;
    mx = any ? hi : 0;
    return true;
}

// gid[i] += digit(row i) * stride. digit = value - min, NULL -> nullslot (the key's
// last digit). Returns false when any non-NULL value falls outside [min, min+nullslot)
// — the caller then discards gid, so the wrapped products of a bad row are harmless.
template <typename T>
inline bool gb_da_key_pass(const DrakenVector& v, int64_t mn, uint64_t nullslot,
                           uint64_t stride, uint32_t* gid, uint32_t rows) {
    const T* d = static_cast<const T*>(v.data);
    const uint32_t* sel = v.selection;
    const uint8_t* val = v.validity;
    uint64_t bad = 0;
    if (val == nullptr) {
        for (uint32_t i = 0; i < rows; ++i) {
            const uint64_t dg = static_cast<uint64_t>(static_cast<int64_t>(d[sel[i]]) - mn);
            bad |= static_cast<uint64_t>(dg >= nullslot);
            gid[i] += static_cast<uint32_t>(dg * stride);
        }
    } else {
        for (uint32_t i = 0; i < rows; ++i) {
            const bool ok = (val[i >> 3] >> (i & 7)) & 1u;
            const uint64_t raw = static_cast<uint64_t>(static_cast<int64_t>(d[sel[i]]) - mn);
            bad |= static_cast<uint64_t>(ok & (raw >= nullslot));
            const uint64_t dg = ok ? raw : nullslot;
            gid[i] += static_cast<uint32_t>(dg * stride);
        }
    }
    return bad == 0;
}

// AggSpec2::distinct_operand, grouped: fold a merged partition's distinct
// (group, value) pairs into the spec's lanes — the same per-kind arithmetic
// GroupBySink::sink's pass C applies per row (including SUM's INT64 overflow trap),
// run once over the DISTINCT values after every worker's set has been merged.
// Kind dispatched once, tight loop per kind.
inline bool gb_fold_distinct(GBLanes& L, GBKind kind, bool is_float, bool is_u64,
                             const GBCountDistinct& D, ErrCtx& err) {
    const size_t n = D.size();
    auto as_double = [is_float, is_u64](int64_t r) -> double {
        return agg2_raw_as_double(r, is_float, is_u64);
    };
    switch (kind) {
        case GBKind::SumI:
            for (size_t k = 0; k < n; ++k) {
                uint32_t e = D.pair_gid[k];
                if (!agg2_sum_i64_add(L.i64[e], D.pair_raw[k], is_u64)) {
                    err.code = 1;
                    err.msg = "SUM overflow: exact integer sum exceeds INT64 "
                              "— fail loud, never a wrapped answer";
                    return false;
                }
                L.valid[e] += 1;
            }
            return true;
        case GBKind::AvgI:
            for (size_t k = 0; k < n; ++k) {
                uint32_t e = D.pair_gid[k];
                L.i128[e] += agg2_raw_as_i128(D.pair_raw[k], is_u64);
                L.valid[e] += 1;
            }
            return true;
        case GBKind::SumF:
        case GBKind::AvgF:
            for (size_t k = 0; k < n; ++k) {
                uint32_t e = D.pair_gid[k];
                L.f64[e] += as_double(D.pair_raw[k]);
                L.valid[e] += 1;
            }
            return true;
        case GBKind::SumD128:
        case GBKind::AvgD128:
            for (size_t k = 0; k < n; ++k) {
                uint32_t e = D.pair_gid[k];
                i128_sum_add(L.i128[e], D.pair_raw128[k]);
                L.valid[e] += 1;
            }
            return true;
        case GBKind::Stddev:
        case GBKind::StddevSamp:
        case GBKind::VarPop:
        case GBKind::VarSamp:
            for (size_t k = 0; k < n; ++k) {
                uint32_t e = D.pair_gid[k];
                double x = as_double(D.pair_raw[k]);
                if (L.valid[e] == 0) L.f64k[e] = x;
                x -= L.f64k[e];
                L.f64[e] += x;
                L.f64sq[e] += x * x;
                L.valid[e] += 1;
            }
            return true;
        case GBKind::Quantile:
            for (size_t k = 0; k < n; ++k) {
                if (!L.quantile[D.pair_gid[k]].append(as_double(D.pair_raw[k]))) {
                    err.code = 1;
                    err.msg = kQuantileCapExceededMsg;
                    return false;
                }
            }
            return true;
        default:
            err.code = 1;
            err.msg = "DISTINCT operand fold reached an aggregate kind with no "
                      "distinct-operand path — fail loud, never a silent wrong answer";
            return false;
    }
}

// Materialize rows [start, start+n) of a per-group key store (GroupKeyColumn) as
// an output column — the group-key emit path, replacing emit_key_columns. Mirrors
// the join's build_output per-column materialization over a contiguous range; a
// group whose key value is NULL is emitted NULL via the validity bitmap.
inline CxxColumn jpc_emit_range(const GroupKeyColumn& col, size_t start,
                                uint32_t n, ErrCtx& err) {
    (void)err;
    size_t vbytes = (static_cast<size_t>(n) + 7) / 8;
    uint8_t* vbits = nullptr;
    auto mark_null = [&](uint32_t i) {
        if (vbits == nullptr) {
            vbits = static_cast<uint8_t*>(draken_malloc(vbytes == 0 ? 1 : vbytes));
            std::memset(vbits, 0xFF, vbytes == 0 ? 1 : vbytes);
        }
        vbits[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7)));
    };
    if (gb_key_is_string(col.type)) {
        auto slot_at = [&col](size_t g) {
            return reinterpret_cast<const DrakenStringSlot*>(col.raw.at(g));
        };
        // Store arena bodies were APPENDED in group order, so the out-of-line
        // bytes for [start, start+n) occupy one contiguous window of the arena's
        // address space — copy it chunk by chunk (relative positions preserved, see
        // GBArena) and rebase each slot's offset by the window base, instead of one
        // memcpy per string (18M calls on a GROUP BY URL emit). Bounds are min/max
        // rather than first/last so correctness never leans on the append order: a
        // gap would merely copy a few dead bytes, never mis-point a slot.
        size_t win_lo = SIZE_MAX, win_hi = 0;
        for (uint32_t i = 0; i < n; ++i) {
            size_t g = start + i;
            if (col.row_is_null(g)) continue;
            const auto* slot = slot_at(g);
            if (str_is_inline(slot)) continue;
            const size_t off = slot->ext.arena_offset;
            if (off < win_lo) win_lo = off;
            const size_t end = off + str_length(slot);
            if (end > win_hi) win_hi = end;
        }
        size_t total_arena = (win_lo == SIZE_MAX) ? 0 : win_hi - win_lo;
        size_t slots_off = sizeof(DrakenStringArena);
        size_t arena_off = slots_off + static_cast<size_t>(n == 0 ? 1 : n) * sizeof(DrakenStringSlot);
        uint8_t* blk = static_cast<uint8_t*>(draken_malloc(arena_off + total_arena));
        auto* sa = reinterpret_cast<DrakenStringArena*>(blk);
        auto* dst = reinterpret_cast<DrakenStringSlot*>(blk + slots_off);
        uint8_t* out_arena = total_arena > 0 ? blk + arena_off : nullptr;
        sa->slots = dst; sa->arena = out_arena; sa->length = n;
        sa->arena_used = total_arena; sa->arena_cap = total_arena;
        sa->null_bitmap = nullptr; sa->owns_buffers = 0; sa->type = col.type;
        sa->payloads_elided = 0;   // not self-zeroing (buffers.h): the block is not memset
        if (total_arena > 0) {
            uint8_t* w = out_arena;
            col.arena.for_each_run(win_lo, win_hi, [&w](const uint8_t* p, size_t bytes) {
                if (p != nullptr) std::memcpy(w, p, bytes);   // a skipped chunk holds nothing
                w += bytes;
            });
        }
        for (uint32_t i = 0; i < n; ++i) {
            size_t g = start + i;
            if (col.row_is_null(g)) {
                std::memset(&dst[i], 0, sizeof(DrakenStringSlot));
                mark_null(i);
                continue;
            }
            const auto* slot = slot_at(g);
            if (str_is_inline(slot)) dst[i] = *slot;
            else
                str_clone_with_offset(&dst[i], slot,
                    static_cast<uint32_t>(slot->ext.arena_offset - win_lo));
        }
        DrakenVector v;
        v.data = sa; v.selection = draken_identity_sel(n); v.data_length = n; v.length = n;
        v.validity = vbits; v.type = col.type;
        v.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
        CxxColumn c;
        c.own = std::make_shared<VectorOwner>(v, OwnedBuffer<void>(blk),
                                              OwnedBuffer<uint8_t>(vbits));
        c.own->logical_type = col.logical;
        c.view = c.own->vec;
        return c;
    }
    void* data;
    if (gb_key_is_bool(col.type)) {
        uint8_t* bits = gb_alloc_bool_bits(n);
        for (uint32_t i = 0; i < n; ++i) {
            size_t g = start + i;
            if (col.row_is_null(g)) { mark_null(i); continue; }
            if (*col.raw.at(g)) bits[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
        }
        data = bits;
    } else {
        data = draken_malloc(static_cast<size_t>(n == 0 ? 1 : n) * col.elem_size);
        uint8_t* d = static_cast<uint8_t*>(data);
        // The store range [start, start+n) is one memcpy per segment it spans, then
        // zero the NULL groups' slots (a NULL group appended elem_size zero bytes, so
        // even this patch loop only runs when the column has a validity mask).
        col.raw.copy_out(start, n, d);
        if (!col.validity.empty()) {
            for (uint32_t i = 0; i < n; ++i) {
                if (!col.row_is_null(start + i)) continue;
                std::memset(d + static_cast<size_t>(i) * col.elem_size, 0, col.elem_size);
                mark_null(i);
            }
        }
    }
    DrakenVector v;
    v.data = data; v.selection = draken_identity_sel(n); v.data_length = n; v.length = n;
    v.validity = vbits; v.type = col.type;
    v.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
    CxxColumn c;
    c.own = std::make_shared<VectorOwner>(v, OwnedBuffer<void>(data),
                                          OwnedBuffer<uint8_t>(vbits));
    c.own->logical_type = col.logical;
    c.view = c.own->vec;
    return c;
}

// Finalize phase profile: GroupBySink::finalize's time split into merge, key emit and
// lane emit. OPTERYX_GB_FINALIZE_PROF=1 prints the totals to stderr once per finalize.
inline std::atomic<uint64_t> gb_fin_merge_ns{0}, gb_fin_keys_ns{0},
                             gb_fin_lanes_ns{0}, gb_fin_total_ns{0};
inline bool gb_finalize_prof_on() {
    static const bool on = []() {
        const char* v = getenv("OPTERYX_GB_FINALIZE_PROF");
        return v != nullptr && v[0] == '1';
    }();
    return on;
}
inline uint64_t gb_prof_now() {
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count());
}

// CORR's pass C loop with both operands' readers fixed (see gb_with_raw_reader). A free
// function with explicit parameters, so nothing in the row loop is a lambda capture.
template <class RX, class RY, class LanesOf, class K>
inline void gb_corr_rows(LanesOf lanes_of, uint32_t rows, const K* mkh,
                         const uint32_t* mke, const void* dx, const uint32_t* sx,
                         const uint8_t* vx, bool fx, bool ux, const void* dy,
                         const uint32_t* sy, const uint8_t* vy, bool fy, bool uy) {
    for (uint32_t i = 0; i < rows; ++i) {
        // Pairwise: skip unless BOTH operands are non-NULL.
        if (vx != nullptr && ((vx[i >> 3] >> (i & 7)) & 1u) == 0) continue;
        if (vy != nullptr && ((vy[i >> 3] >> (i & 7)) & 1u) == 0) continue;
        auto& L = lanes_of(gb_part(mkh[i]));
        const uint32_t e = mke[i];
        double x = agg2_raw_as_double(RX::at(dx, sx[i]), fx, ux);
        double y = agg2_raw_as_double(RY::at(dy, sy[i]), fy, uy);
        if (L.valid[e] == 0) { L.f64k[e] = x; L.f64ky[e] = y; }
        x -= L.f64k[e];
        y -= L.f64ky[e];
        L.f64[e]   += x;
        L.f64sq[e] += x * x;
        L.f64y[e]  += y;
        L.f64yy[e] += y * y;
        L.f64xy[e] += x * y;
        L.valid[e] += 1;
    }
}

// Per-partition group DATA: per-group key VALUES for emit (GroupKeyColumn per key
// col), the aggregate lanes indexed by dense group id, the COUNT(DISTINCT) pair stores,
// and hashes[] — each group's key hash, so the merge can re-insert it. This is what a
// flush queues and what the merge consumes; the table that FOUND the groups stays
// behind with the worker (GBPartition), cleared in place for the next window (R3,
// docs/GROUPBY_REDESIGN_2026_10_12.md). The merge never probes a queued table: it
// builds its own (merge_and_emit_partition).
// K: the group key id — the 64-bit hash (K64) or the E39 KeyId128 (K128).
template <class K>
struct GBPartDataT {
    GBSegVec<K> hashes;
    std::vector<GroupKeyColumn> keycols;
    GBSegVec<int64_t> grows;          // COUNT(*) rows lane (any Rows spec)
    std::vector<GBLanes> lanes;       // one per spec
    std::vector<GBCountDistinct> cd;  // one per spec (only CountDistinct fills it)
    // FINALIZE ONLY (the radix merge): where each group's key VALUES live, as
    // (source index << 32 | row) into the partition's queued sources, instead of a
    // copy in `keycols`. Group identity is the hash, so the values are needed once —
    // at emit — and are gathered from the source then. Empty everywhere else.
    GBSegVec<uint64_t> keyref;

    size_t size() const { return hashes.size(); }

    // The partition's known final group count, given before its first group: every
    // per-group column then takes it as its first-segment size (gb_block_store.hpp),
    // so all of them share one geometry and, in the doubling geometry, the partition
    // is one contiguous segment per column. A merge knows its count; a sink-side
    // partition does not and keeps the default geometry. Lanes must exist (sized to
    // nspecs, still empty) for theirs to take it.
    void hint_rows(size_t rows) noexcept {
        hashes.hint(rows);
        grows.hint(rows);
        keyref.hint(rows);
        for (GroupKeyColumn& k : keycols) k.raw.hint(rows);
        for (GBLanes& L : lanes) L.hint(rows);
    }
};

// A worker's (or a merge's) partition: the data plus the table that maps a key hash to
// its dense group id. The table is a CarcharIndex (hash identity), fronted by the
// bounded parvi/medius tiers on the sink side.
template <class K>
struct GBPartitionT : GBPartDataT<K> {
    using GBPartDataT<K>::hashes;
    using GBPartDataT<K>::lanes;
    opteryx::carchar::BasicCarcharIndex<K> index;
    opteryx::parvi::BasicParviMap<K> small;   // low-card front map (kGBParviGateNDV gate)
    // MEDIUS (2026-08-14): the ladder was 64 -> unbounded, so every
    // column above 64 distinct paid full CarcharIndex probe cost. duckdb and
    // clickhouse both special-case this band and size it 8k-20k (see
    // medius.hpp for the sourced numbers). 128 slots PER PARTITION x 64
    // partitions covers a ~6.5k-distinct column in 128 KB per worker (256 KB for 128-bit
    // keys). Armed unless the planner's estimate is past kGBMidSkipNDV; a column that
    // outgrows it simply promotes, exactly as parvi does. 512 and 1024 slots gained
    // nothing on real queries: docs/GROUPBY_PROBE_EXPERIMENT_DESIGN.md §14.
    opteryx::medius::MediusMap<128, K> mid;
    bool use_mid = true;
    bool use_parvi = false;           // armed by GroupBySink when the NDV estimate is low
    // First-segment rows for this partition's next flush window: the size its last
    // window reached, plus a quarter (0 = no window flushed yet → default geometry).
    // Same idea as cd_hint for the distinct-pair sets.
    size_t seg_hint = 0;

    // Size the lane sets for nspecs specs, taking seg_hint while they are still empty.
    void ensure_lanes(size_t nspecs) {
        if (lanes.size() == nspecs) return;
        lanes.resize(nspecs);
        if (seg_hint != 0)
            for (GBLanes& L : lanes) L.hint(seg_hint);
    }

    // One-shot: move the parvi entries into the CarcharIndex. Group ids are
    // assigned from hashes.size() (dense, monotone), so the carchar continues
    // the same id space — no remap of keycols/lanes/grows.
    void promote_small() {
        small.drain_into(index);
        small.clear();
        use_parvi = false;
    }

    // One-shot: move the mid-tier entries into the CarcharIndex. Same contract as
    // promote_small — group ids are already dense and monotone, so nothing is
    // remapped; the carchar simply continues the same id space.
    void promote_mid() {
        mid.drain_into(index);
        mid.clear();
        use_mid = false;
    }

    // Empty every table for the next flush window, keeping their capacity: the window
    // after a flush finds groups in the same tables, not freshly allocated ones.
    void clear_tables() noexcept {
        index.clear();
        small.clear();
        mid.clear();
    }

    // Group-id find-or-insert for the keying loop. next_id must be
    // static_cast<int64_t>(hashes.size()). Returns true iff the group is new.
    inline bool find_or_insert_group(const K& h, int64_t next_id, int64_t& gid,
                                     groupby_tel::GroupByStatsTotal& st) {
        if (use_parvi) {
            const auto r = small.find_or_insert_id(h, next_id, gid);
            if (r != opteryx::parvi::ParviInsert::kFull)
                return r == opteryx::parvi::ParviInsert::kInserted;
            st.parvi_promotes.fetch_add(1, std::memory_order_relaxed);
            promote_small();  // estimate was wrong for this partition — fall through
            // parvi drained into `index`, so the mid tier must be retired too:
            // leaving it armed would let it mint a SECOND group id for a key that
            // is already in `index` (measured: AdvEngineID 19 -> 36 groups).
            use_mid = false;
        }
        if (use_mid) {
            const auto r = mid.find_or_insert_id(h, next_id, gid);
            if (r != opteryx::medius::MediusInsert::kFull)
                return r == opteryx::medius::MediusInsert::kInserted;
            st.mid_promotes.fetch_add(1, std::memory_order_relaxed);
            promote_mid();  // outgrew the bounded tier — fall through to carchar
        }
        return index.find_or_insert_id(h, next_id, gid);
    }
};

// ---- GROUP BY spill (GROUPBY_SPILL_BYTES, ruled 2026-11-12) -------------------------
// Up to the budget, windows queue in memory as ever. Past it, each further window is
// written to the spill store instead, and finalize reads a partition's spilled windows
// back beside its queued ones: the 64 sink partitions are disjoint, so the merge is
// unchanged and only one partition per merge thread is read back at a time. A window travels as plain columns — the group hash, the stored keys, the rows
// lane and every fixed-width lane its kinds use, each lane as raw 8-byte containers (an
// int128 lane as two) so nothing is re-derived on the way back.

constexpr int kGBSpillI128Bit = 15;
// Bits [0, kGBSpillI64Lanes) are gb_each_i64_lane's positions. A MinMaxPair record
// spills as three INT64 columns, one bit each: min key, max key, count.
constexpr int kGBSpillI64Lanes = 10;
constexpr int kGBSpillMMMinBit = 10, kGBSpillMMMaxBit = 11, kGBSpillMMValidBit = 12;
constexpr uint16_t kGBSpillMMBits = (1u << kGBSpillMMMinBit) | (1u << kGBSpillMMMaxBit)
                                    | (1u << kGBSpillMMValidBit);
static_assert(kGBSpillMMValidBit < kGBSpillI128Bit, "pair spill bits overlap the int128 bit");

// Kinds whose whole state is fixed-width lanes. The per-group OBJECT kinds (string
// extremes, lists, sketches, distinct pairs) have no serialiser and never spill.
inline bool gb_kind_spillable(GBKind k) {
    switch (k) {
        case GBKind::Rows: case GBKind::Valid:
        case GBKind::SumI: case GBKind::SumF: case GBKind::SumD128:
        case GBKind::AvgI: case GBKind::AvgF: case GBKind::AvgD128:
        case GBKind::MinMaxNum: case GBKind::MinMaxD128:
        case GBKind::MinMaxPair: case GBKind::MinMaxPartner:
        case GBKind::Stddev: case GBKind::StddevSamp:
        case GBKind::VarPop: case GBKind::VarSamp:
        case GBKind::Corr:
            return true;
        case GBKind::MinMaxStr: case GBKind::CountDistinct: case GBKind::ArrayAgg:
        case GBKind::Quantile: case GBKind::QuantileShared:
        case GBKind::ApproxCountDistinct: case GBKind::ApproxPercentile:
        case GBKind::CidrAgg:
            return false;
    }
    return false;
}

// Every 8-byte lane of a lane set, in one fixed order.
template <class LT, class F>
inline void gb_each_i64_lane(LT& L, F&& f) {
    f(L.valid); f(L.i64); f(L.f64); f(L.f64sq); f(L.f64y); f(L.f64yy); f(L.f64xy);
    f(L.f64k); f(L.f64ky); f(L.mkey);
}

// The lanes a kind allocates: one bit per gb_each_i64_lane position, kGBSpillMMBits
// for the pair record, and kGBSpillI128Bit for the int128 lane. Asked of
// gb_lanes_resize, the one authority.
inline uint16_t gb_spill_lane_mask(GBKind k) {
    GBLanes T;
    gb_lanes_resize(T, k, 1);
    uint16_t m = 0;
    int i = 0;
    gb_each_i64_lane(T, [&m, &i](auto& lane) {
        if (!lane.empty()) m |= static_cast<uint16_t>(1u << i);
        ++i;
    });
    if (!T.mm.empty()) m |= kGBSpillMMBits;
    if (!T.i128.empty()) m |= static_cast<uint16_t>(1u << kGBSpillI128Bit);
    return m;
}

// One morsel holding every group of `wins` — one partition's windows, all of one sink
// (same keys, same kinds). Column order is the read-back's contract (gb_spill_decode).
template <class K>
inline MorselPtr gb_spill_encode(const std::vector<GBPartDataT<K>>& wins,
                                 const std::vector<uint16_t>& masks, bool has_rows,
                                 ErrCtx& err) {
    size_t total = 0;
    using GBPartData = GBPartDataT<K>;
    for (const GBPartData& w : wins) total += w.size();
    auto fail = [&err](const char* msg) {
        err.code = 1;
        err.msg = msg;
        return MorselPtr();
    };
    if (total > UINT32_MAX) return fail("GROUP BY spill: one unit's partition passes 2^32 groups");
    const uint32_t n = static_cast<uint32_t>(total);
    auto m = std::make_shared<CxxMorsel>();
    m->zero_col_rows = n;
    auto add = [&m](CxxColumn&& c) {
        m->columns.push_back(std::move(c));
        m->names.emplace_back();
    };
    // A lane of every window, end to end. `pick(w)` is that window's lane.
    auto add_lane = [&](auto&& pick) -> bool {
        int64_t* d;
        CxxColumn c = gb_spill_i64_column(n, d);
        for (const GBPartData& w : wins) {
            const auto& lane = pick(w);
            if (lane.size() != w.size()) return false;
            lane.for_each_run(0, w.size(), [&d](const auto* p, size_t rows) {
                std::memcpy(d, p, rows * 8u);
                d += rows;
            });
        }
        add(std::move(c));
        return true;
    };
    const char* const unsized = "GROUP BY spill: a queued window's lane is not sized to its groups";
    if constexpr (std::is_integral_v<K>) {
        if (!add_lane([](const GBPartData& w) -> const GBSegVec<uint64_t>& { return w.hashes; }))
            return fail(unsized);
    } else {   // a KeyId128 travels as two INT64 columns, lo then hi
        int64_t *lo, *hi;
        CxxColumn clo = gb_spill_i64_column(n, lo);
        CxxColumn chi = gb_spill_i64_column(n, hi);
        for (const GBPartData& w : wins) {
            w.hashes.for_each_run(0, w.size(), [&lo, &hi](const K* p, size_t rows) {
                for (size_t r = 0; r < rows; ++r) {
                    *lo++ = static_cast<int64_t>(p[r].lo);
                    *hi++ = static_cast<int64_t>(p[r].hi);
                }
            });
        }
        add(std::move(clo));
        add(std::move(chi));
    }
    const size_t nkeys = wins.empty() ? 0 : wins[0].keycols.size();
    for (size_t k = 0; k < nkeys; ++k) {
        if (wins.size() == 1) {
            add(jpc_emit_range(wins[0].keycols[k], 0, n, err));
        } else {
            // shortcut: keys of several windows are joined row by row through the
            // store's own append; upgrade to a per-type run copy if spill encode shows
            // up in a profile.
            GroupKeyColumn all;
            const GroupKeyColumn& first = wins[0].keycols[k];
            all.set_type(first.type, first.elem_size, first.logical);
            all.raw.hint(n);
            for (const GBPartData& w : wins) {
                const GroupKeyColumn& src = w.keycols[k];
                for (size_t r = 0; r < w.size(); ++r) {
                    all.append_from(src, r, err);
                    if (err.code != 0) return MorselPtr();
                }
            }
            add(jpc_emit_range(all, 0, n, err));
        }
        if (err.code != 0) return MorselPtr();
    }
    if (has_rows &&
            !add_lane([](const GBPartData& w) -> const GBSegVec<int64_t>& { return w.grows; }))
        return fail(unsized);
    for (size_t s = 0; s < masks.size(); ++s) {
        for (int bit = 0; bit < kGBSpillI64Lanes; ++bit) {
            if (!((masks[s] >> bit) & 1u)) continue;
            int64_t* d;
            CxxColumn c = gb_spill_i64_column(n, d);
            for (const GBPartData& w : wins) {
                int i = 0;
                bool sized = true;
                gb_each_i64_lane(w.lanes[s], [&](const auto& lane) {
                    if (i++ != bit) return;
                    if (lane.size() != w.size()) { sized = false; return; }
                    lane.for_each_run(0, w.size(), [&d](const auto* p, size_t rows) {
                        std::memcpy(d, p, rows * 8u);
                        d += rows;
                    });
                });
                if (!sized) return fail(unsized);
            }
            add(std::move(c));
        }
        if ((masks[s] & kGBSpillMMBits) != 0) {
            if ((masks[s] & kGBSpillMMBits) != kGBSpillMMBits)
                return fail("GROUP BY spill: a MIN/MAX pair mask without all three record columns");
            int64_t *mn, *mx, *vd;
            CxxColumn cmn = gb_spill_i64_column(n, mn);
            CxxColumn cmx = gb_spill_i64_column(n, mx);
            CxxColumn cvd = gb_spill_i64_column(n, vd);
            for (const GBPartData& w : wins) {
                const GBSegVec<GBMinMaxRec>& lane = w.lanes[s].mm;
                if (lane.size() != w.size()) return fail(unsized);
                lane.for_each_run(0, w.size(), [&mn, &mx, &vd](const GBMinMaxRec* p, size_t rows) {
                    for (size_t r = 0; r < rows; ++r) {
                        *mn++ = static_cast<int64_t>(p[r].min_key);
                        *mx++ = static_cast<int64_t>(p[r].max_key);
                        *vd++ = p[r].valid;
                    }
                });
            }
            add(std::move(cmn));
            add(std::move(cmx));
            add(std::move(cvd));
        }
        if ((masks[s] >> kGBSpillI128Bit) & 1u) {
            int64_t *lo, *hi;
            CxxColumn clo = gb_spill_i64_column(n, lo);
            CxxColumn chi = gb_spill_i64_column(n, hi);
            for (const GBPartData& w : wins) {
                const GBSegVec<__int128>& lane = w.lanes[s].i128;
                if (lane.size() != w.size()) return fail(unsized);
                lane.for_each_run(0, w.size(), [&lo, &hi](const __int128* p, size_t rows) {
                    for (size_t r = 0; r < rows; ++r) {
                        const unsigned __int128 u = static_cast<unsigned __int128>(p[r]);
                        *lo++ = static_cast<int64_t>(static_cast<uint64_t>(u));
                        *hi++ = static_cast<int64_t>(static_cast<uint64_t>(u >> 64));
                    }
                });
            }
            add(std::move(clo));
            add(std::move(chi));
        }
    }
    return m;
}

// The inverse of gb_spill_encode: fill `P` (typed and empty — ready_partition) from one
// spilled morsel. Every column is checked for type and count: a morsel that is not
// what this sink wrote fails loud, never a wrong group.
template <class K>
inline bool gb_spill_decode(const CxxMorsel& m, GBPartDataT<K>& P,
                            const std::vector<GBKind>& kinds,
                            const std::vector<uint16_t>& masks, bool has_rows,
                            ErrCtx& err) {
    auto fail = [&err](const char* msg) {
        err.code = 1;
        err.msg = msg;
        return false;
    };
    const uint32_t n = static_cast<uint32_t>(m.num_rows());
    size_t col = 0;
    // The next column, which must be an all-valid INT64 lane column.
    auto lane_data = [&](const DrakenVector*& d) -> bool {
        if (col >= m.columns.size()) return false;
        const DrakenVector& v = m.columns[col++].view;
        if (v.type != DRAKEN_INT64 || v.length != n || v.validity != nullptr) return false;
        d = &v;
        return true;
    };
    // Read through the selection — whatever shape the reader handed back.
    auto fill = [n](auto& lane, const DrakenVector* v) {
        const int64_t* data = static_cast<const int64_t*>(v->data);
        const uint32_t* sel = v->selection;
        lane.resize_uninit(n);
        lane.for_each_run(0, n, [data, &sel](auto* p, size_t rows) {
            for (size_t r = 0; r < rows; ++r) std::memcpy(&p[r], &data[sel[r]], 8u);
            sel += rows;
        });
    };
    const char* const shape = "GROUP BY spill: a read-back unit does not have the columns "
                              "this sink wrote — fail loud, never a wrong group";
    P.hint_rows(n);
    const DrakenVector* d = nullptr;
    if (!lane_data(d)) return fail(shape);
    if constexpr (std::is_integral_v<K>) {
        fill(P.hashes, d);
    } else {
        const DrakenVector* dh = nullptr;
        if (!lane_data(dh)) return fail(shape);
        const int64_t* lo = static_cast<const int64_t*>(d->data);
        const int64_t* hi = static_cast<const int64_t*>(dh->data);
        const uint32_t* slo = d->selection;
        const uint32_t* shi = dh->selection;
        P.hashes.resize_uninit(n);
        P.hashes.for_each_run(0, n, [lo, hi, &slo, &shi](K* p, size_t rows) {
            for (size_t r = 0; r < rows; ++r)
                p[r] = K{static_cast<uint64_t>(lo[*slo++]), static_cast<uint64_t>(hi[*shi++])};
        });
    }
    for (GroupKeyColumn& k : P.keycols) {
        if (col >= m.columns.size()) return fail(shape);
        const DrakenVector& v = m.columns[col++].view;
        if (v.type != k.type || v.length != n) return fail(shape);
        for (uint32_t r = 0; r < n; ++r) {
            k.append_row(v, r, err, "GROUP BY key value");
            if (err.code != 0) return false;
        }
    }
    if (has_rows) {
        if (!lane_data(d)) return fail(shape);
        fill(P.grows, d);
    }
    for (size_t s = 0; s < masks.size(); ++s) {
        GBLanes& L = P.lanes[s];
        gb_lanes_resize(L, kinds[s], n);
        int i = 0;
        bool ok = true;
        gb_each_i64_lane(L, [&](auto& lane) {
            if (!((masks[s] >> i++) & 1u) || !ok) return;
            if (!lane_data(d)) { ok = false; return; }
            fill(lane, d);
        });
        if (!ok) return fail(shape);
        if ((masks[s] & kGBSpillMMBits) != 0) {
            const DrakenVector *vmn = nullptr, *vmx = nullptr, *vvd = nullptr;
            if ((masks[s] & kGBSpillMMBits) != kGBSpillMMBits || L.mm.size() != n
                    || !lane_data(vmn) || !lane_data(vmx) || !lane_data(vvd))
                return fail(shape);
            const int64_t* mn = static_cast<const int64_t*>(vmn->data);
            const int64_t* mx = static_cast<const int64_t*>(vmx->data);
            const int64_t* vd = static_cast<const int64_t*>(vvd->data);
            const uint32_t* smn = vmn->selection;
            const uint32_t* smx = vmx->selection;
            const uint32_t* svd = vvd->selection;
            L.mm.for_each_run(0, n, [=, &smn, &smx, &svd](GBMinMaxRec* p, size_t rows) {
                for (size_t r = 0; r < rows; ++r) {
                    p[r].min_key = static_cast<uint64_t>(mn[*smn++]);
                    p[r].max_key = static_cast<uint64_t>(mx[*smx++]);
                    p[r].valid = vd[*svd++];
                }
            });
        }
        if ((masks[s] >> kGBSpillI128Bit) & 1u) {
            const DrakenVector *vlo = nullptr, *vhi = nullptr;
            if (!lane_data(vlo) || !lane_data(vhi)) return fail(shape);
            const int64_t* lo = static_cast<const int64_t*>(vlo->data);
            const int64_t* hi = static_cast<const int64_t*>(vhi->data);
            const uint32_t* slo = vlo->selection;
            const uint32_t* shi = vhi->selection;
            L.i128.for_each_run(0, n, [lo, hi, &slo, &shi](__int128* p, size_t rows) {
                for (size_t r = 0; r < rows; ++r) {
                    const unsigned __int128 u =
                        (static_cast<unsigned __int128>(static_cast<uint64_t>(hi[*shi++])) << 64)
                        | static_cast<uint64_t>(lo[*slo++]);
                    p[r] = static_cast<__int128>(u);
                }
            });
        }
    }
    if (col != m.columns.size()) return fail(shape);
    return true;
}


// ---- Packed COUNT(*): one integer key ------------------------------------------------
// The integer key hash is a bijection, so {hash, count} is a whole group. A worker whose
// tables keep meeting new keys stops probing them and appends one entry per distinct key of
// each morsel to COUNT(DISTINCT)'s append buffers (UCDBuf); finalize sums each partition
// once, in tables that fit L2, and rebuilds the key values from the hashes.
// MEASURED 2026-12-22 (x86, 4 workers): ClickBench Q15 595 -> 238 ms, Q35 633 -> 246 ms,
// peak RSS 0.64x.
struct GBCount { uint64_t lo; int64_t n; };         // key hash, rows (never 0)
using GBCountSpans = std::vector<std::pair<const GBCount*, size_t>>;
constexpr uint64_t gb_odd_inverse(uint64_t c) {     // Newton: correct bits double each round
    uint64_t x = c;
    for (int i = 0; i < 6; ++i) x *= 2 - c * x;
    return x;
}
constexpr uint64_t kGBHashInverse = gb_odd_inverse(MIX_HASH_CONSTANT);
static_assert(kGBHashInverse * MIX_HASH_CONSTANT == 1);
// simd_hash_i64 undone: h = y ^ (y >> 32), y = key * MIX_HASH_CONSTANT + 1.
inline uint64_t gb_key_of_hash(uint64_t h) { return ((h ^ (h >> 32)) - 1) * kGBHashInverse; }
inline bool gb_pack_key_type(DrakenType t) {
    return t == DRAKEN_INT8 || t == DRAKEN_INT16 || t == DRAKEN_INT32 || t == DRAKEN_INT64
        || t == DRAKEN_UINT8 || t == DRAKEN_UINT16 || t == DRAKEN_UINT32 || t == DRAKEN_UINT64;
}
// Sum the counts of equal keys over `spans` (one partition). emit(table, slots, groups)
// sees each bucket's finished table; a slot with n == 0 is empty.
template <class E, class Emit>
void gb_sum_counts(const std::vector<std::pair<const E*, size_t>>& spans, UCDScratch& sc,
                   Emit&& emit, size_t leaf = kUCDLeafIds) {
    std::array<size_t, 257> off;
    const size_t B = ucd_split(spans, sc, off, leaf);
    const E* rows = reinterpret_cast<const E*>(sc.rows.data());
    E* t = reinterpret_cast<E*>(sc.table.data());
    for (size_t b = 0; b < B; ++b) {
        const size_t m = off[b + 1] - off[b];
        if (m == 0) continue;
        const size_t cap = ucd_leaf_slots(m);
        std::memset(static_cast<void*>(t), 0, cap * sizeof(E));
        const E* e = rows + off[b];
        size_t groups = 0;
        for (size_t i = 0; i < m; ++i) {
            size_t k = e[i].lo & (cap - 1);
            if constexpr (std::is_same_v<E, GBCount>) {
                while (t[k].n != 0 && t[k].lo != e[i].lo) k = (k + 1) & (cap - 1);
                groups += t[k].n == 0;
                t[k].lo = e[i].lo;
                t[k].n += e[i].n;
            } else {
                while (t[k].n != 0 && !(t[k].lo == e[i].lo && t[k].hi == e[i].hi)) k = (k + 1) & (cap - 1);
                if (t[k].n == 0) { t[k] = e[i]; ++groups; }
                else t[k].n += e[i].n;
            }
        }
        emit(static_cast<const E*>(t), cap, groups);
    }
}
// The groups a finalize partition emits: all of them, or those that can still be among the
// `k` largest counts (ties: every group level with the k-th stays, for a later key to order).
template <class E>
struct GBKeep {
    size_t k;
    bool cut, ties;
    std::vector<E> rows;
    uint64_t least = 1;                             // a smaller count cannot win
    size_t trim_at = k * 2 + 4096;
    void add(const E* t, size_t slots) {
        for (size_t i = 0; i < slots; ++i)
            if (static_cast<uint64_t>(t[i].n) >= least) rows.push_back(t[i]);
        if (cut && rows.size() >= trim_at) trim();
    }
    void trim() {
        if (!cut || rows.size() <= k) return;
        std::nth_element(rows.begin(), rows.begin() + static_cast<std::ptrdiff_t>(k - 1), rows.end(),
                         [](const E& a, const E& b) { return a.n > b.n; });
        const auto kth = rows[k - 1].n;
        if (ties) {
            least = static_cast<uint64_t>(kth);
            std::erase_if(rows, [kth](const E& e) { return e.n < kth; });
        } else {
            least = static_cast<uint64_t>(kth) + 1;
            rows.resize(k);
        }
        trim_at = std::max(trim_at, rows.size() * 2);   // all tied: do not re-trim per bucket
    }
};
struct GBPack {                                     // one worker
    std::array<UCDBuf, kGBParts> buf;               // GBCount entries
    uint64_t offered = 0;                           // keys sent to the tables since the last flush
    size_t next_check = kUCDAppendFirstCheck;       // entries
    int8_t eligible = -1;                           // -1 = undecided
    bool on = false;                                // appending
    bool settled = false;                           // went back to tables: never appends again
    bool used = false;                              // ever appended: the sketch missed those keys
    size_t reported = 0;                            // this worker's share of queued_bytes
    UCDScratch scratch;
    std::vector<uint32_t> cnt;                      // per code: rows (one morsel)
    UCDWords runs;                                  // dense morsels: one entry per run of a key
    size_t bytes() const {
        size_t w = 0;
        for (const UCDBuf& b : buf) w += b.cap_words;
        return w * 8;
    }
    void compact() {                                // one entry per key within each partition
        GBCountSpans spans;
        for (UCDBuf& b : buf) {
            if (b.words == 0) continue;
            spans.clear();
            ucd_add_spans<GBCount>(b, spans);
            UCDBuf d;
            gb_sum_counts(spans, scratch, [&d](const GBCount* t, size_t slots, size_t groups) {
                GBCount* w = d.run<GBCount>(groups);
                for (size_t k = 0; k < slots; ++k) if (t[k].n != 0) *w++ = t[k];
            });
            b = std::move(d);
        }
    }
    // UCDAppend::check's rule: once next_check entries are held, mostly repeats means sum
    // them and stay on tables; otherwise look again at twice the size. True = went back.
    bool check() {
        size_t held = 0;
        for (const UCDBuf& b : buf) held += b.words;
        held /= sizeof(GBCount) / 8;
        if (held < next_check) return false;
        GBCountSpans spans;
        const double uniq = ucd_sampled_distinct(buf, [&](const UCDBuf& b) {
            spans.clear();
            ucd_add_spans<GBCount>(b, spans);
            size_t u = 0;
            gb_sum_counts(spans, scratch, [&u](const GBCount*, size_t, size_t groups) { u += groups; });
            return u;
        });
        if (uniq >= kUCDAppendMinNew * static_cast<double>(held)) {
            next_check = held * 2;
            return false;
        }
        compact();
        scratch = UCDScratch();
        on = false;
        settled = true;
        return true;
    }
};

// ---- Packed COUNT(*): 128-bit keys -----------------------------------------------------
// GBPack for a KeyId128, which cannot be turned back into its key: an entry also refers to
// a row that holds the key's values. The worker keeps each morsel's key columns, or a copy
// of only the referred rows when that is smaller, and finalize reads values for surviving
// groups alone. Only the first row of a run of equal keys is hashed.
// MEASURED 2026-12-22 (x86, 4 workers): ClickBench Q16 1860 -> 812 ms, Q12 671 -> 351 ms,
// Q14 750 -> 420 ms, Q16 peak RSS 0.74x; Q33 (spills) 1.02x.
// Appending stays cheaper than a string table far below GBPack's 0.5: URL at 0.22 distinct
// ran 1.9x faster packed.
constexpr double kGBWideMinNew = 0.05;
constexpr size_t kGBWideLeafIds = 2048;
constexpr uint64_t kGBWideMaxRows = 0xF0000000ull;  // row references and counts are 32 bits
struct GBRef { uint64_t lo, hi; uint32_t n, ref; };
static_assert(sizeof(GBRef) == 24);
struct GBRef64 { uint64_t lo, hi, n, ref; };        // finalize only: 2^32 rows or more
using GBRefSpans = std::vector<std::pair<const GBRef*, size_t>>;
// A key column's values at chosen rows, copied out: what a morsel keeps when that is
// smaller than its columns.
struct GBGather {
    std::vector<uint8_t, draken::TrackedUninitAllocator<uint8_t>> data, arena;
    std::vector<uint8_t> validity;
    DrakenStringArena sa{};
    DrakenVector v{};
    size_t bytes() const { return data.capacity() + arena.capacity() + validity.capacity(); }
};
struct GBKept {                                     // one morsel's stored keys
    uint64_t base; uint32_t rows;
    std::vector<CxxColumn> cols;                    // retained; or, when empty,
    std::vector<std::unique_ptr<GBGather>> got;     // copied out
    const DrakenVector& key(size_t j) const { return cols.empty() ? got[j]->v : cols[j].view; }
};
inline bool gbw_can_gather(const DrakenVector& v) {
    return draken_is_string_family(v.type) || v.type == DRAKEN_INT64 || v.type == DRAKEN_INT32
        || v.type == DRAKEN_INT16 || v.type == DRAKEN_INT8 || v.type == DRAKEN_UINT64
        || v.type == DRAKEN_UINT32 || v.type == DRAKEN_UINT16 || v.type == DRAKEN_UINT8
        || v.type == DRAKEN_DATE32 || v.type == DRAKEN_TIMESTAMP64;
}
inline size_t gbw_width(DrakenType t) {
    switch (t) {
        case DRAKEN_INT8: case DRAKEN_UINT8: return 1;
        case DRAKEN_INT16: case DRAKEN_UINT16: return 2;
        case DRAKEN_INT32: case DRAKEN_UINT32: case DRAKEN_DATE32: return 4;
        case DRAKEN_INT64: case DRAKEN_UINT64: case DRAKEN_TIMESTAMP64: return 8;
        default: return sizeof(DrakenStringSlot);
    }
}
// What gathering m rows would hold (strings: the arena in proportion to the values taken).
inline size_t gbw_gather_estimate(const DrakenVector& v, uint32_t m) {
    size_t b = size_t(m) * gbw_width(v.type);
    if (draken_is_string_family(v.type)) {
        const size_t used = static_cast<const DrakenStringArena*>(v.data)->arena_used;
        b += v.data_length > m ? static_cast<size_t>(double(used) * m / v.data_length) : used;
    }
    return b;
}
inline std::unique_ptr<GBGather> gbw_gather(const DrakenVector& v, const uint32_t* row, uint32_t m,
                                            std::vector<uint32_t>& moved) {
    auto g = std::make_unique<GBGather>();
    const size_t W = gbw_width(v.type);
    g->data.resize(size_t(m) * W);
    const uint32_t* s = v.selection;
    auto fixed = [&](auto tag) {
        using T = decltype(tag);
        const T* d = static_cast<const T*>(v.data);
        T* o = reinterpret_cast<T*>(g->data.data());
        for (uint32_t j = 0; j < m; ++j) o[j] = d[s[row[j]]];
    };
    if (draken_is_string_family(v.type)) {
        const DrakenStringArena* sa = static_cast<const DrakenStringArena*>(v.data);
        DrakenStringSlot* o = reinterpret_cast<DrakenStringSlot*>(g->data.data());
        // A dictionary value's long bytes are copied once: moved[code] = new offset + 1.
        const bool dict = draken_is_compressed(&v);
        if (dict) moved.assign(v.data_length, 0);
        size_t need = 0;
        for (uint32_t j = 0; j < m; ++j) {
            const uint32_t c = s[row[j]];
            o[j] = sa->slots[c];
            const uint32_t len = o[j].inl.length;
            if (len <= STR_INLINE_MAX) continue;
            if (v.validity != nullptr && !((v.validity[row[j] >> 3] >> (row[j] & 7)) & 1u)) {
                std::memset(static_cast<void*>(o + j), 0, sizeof(*o));
                continue;
            }
            if (dict && moved[c] != 0) { o[j].ext.arena_offset = moved[c] - 1; continue; }
            if (dict) moved[c] = static_cast<uint32_t>(need) + 1;
            o[j].ext.arena_offset = static_cast<uint32_t>(need);
            need += len;
        }
        g->arena.resize(need);
        size_t at = 0;                               // the same walk, now with the space
        if (dict) moved.assign(v.data_length, 0);
        for (uint32_t j = 0; j < m; ++j) {
            const uint32_t len = o[j].inl.length;
            if (len <= STR_INLINE_MAX) continue;
            const uint32_t c = s[row[j]];
            if (dict && moved[c]) continue;
            if (dict) moved[c] = 1;
            std::memcpy(g->arena.data() + at, sa->arena + sa->slots[c].ext.arena_offset, len);
            at += len;
        }
        g->sa = *sa;
        g->sa.slots = o;
        g->sa.arena = g->arena.data();
        g->sa.length = m;
        g->sa.arena_used = g->sa.arena_cap = need;
        g->sa.null_bitmap = nullptr;
        g->sa.owns_buffers = 0;
    } else if (W == 8) fixed(uint64_t{});
    else if (W == 4) fixed(uint32_t{});
    else if (W == 2) fixed(uint16_t{});
    else fixed(uint8_t{});
    if (v.validity != nullptr) {
        g->validity.assign((size_t(m) + 7) / 8, 0);
        for (uint32_t j = 0; j < m; ++j)
            g->validity[j >> 3] |= static_cast<uint8_t>(((v.validity[row[j] >> 3] >> (row[j] & 7)) & 1u) << (j & 7));
    }
    g->v = v;
    g->v.data = draken_is_string_family(v.type) ? static_cast<void*>(&g->sa) : static_cast<void*>(g->data.data());
    g->v.selection = draken_identity_sel(m);
    g->v.data_length = g->v.length = m;
    g->v.validity = g->validity.empty() ? nullptr : g->validity.data();
    g->v.flags = 0;
    return g;
}
// With SUM/AVG over 8/16/32-bit integers an entry also carries, per distinct operand
// column, the sum over its rows: 32 bits hold a 16-bit operand's sum over 65,536 rows.
// Entries never cover a NULL operand (such a morsel goes to the tables), so only windows
// count NULLs. Reading operands back by reference at finalize was 17% slower (2026-10-23).
constexpr size_t kGBSumSlots = 4;
constexpr uint32_t kGBSumRunRows = 65536;
template <class V, int S> struct GBSumRef { uint64_t lo, hi; uint32_t n, ref; V v[S]; };
// Lives in 8-aligned word buffers, so a 128-bit sum must not raise its alignment.
#pragma pack(push, 8)
template <class N, class A, int S> struct GBSumSlot { uint64_t lo, hi; N n, ref; A v[S]; N nulls[S]; };
#pragma pack(pop)
static_assert(alignof(GBSumSlot<uint64_t, __int128, 1>) == 8);
struct GBSumPlan {
    int slots = 0;                                  // 0: COUNT(*) only (GBRef entries)
    bool narrow = true;                             // 32-bit sums
    std::array<int, kGBSumSlots> col{-1, -1, -1, -1};   // operand column; -1 pads
    std::vector<int8_t> of;                         // spec -> slot; -1: COUNT(*)
};
template <class F> inline decltype(auto) gb_sum_as(const GBSumPlan& q, F&& f) {
    if (q.narrow) return q.slots == 2 ? f.template operator()<int32_t, 2>() : f.template operator()<int32_t, 4>();
    switch (q.slots) {
        case 1: return f.template operator()<int64_t, 1>();
        case 2: return f.template operator()<int64_t, 2>();
        case 3: return f.template operator()<int64_t, 3>();
        default: return f.template operator()<int64_t, 4>();
    }
}
// gb_sum_counts for entries with sums, plus the windows' rows (already in slot form).
template <class T, class E, class Emit>
void gb_sum_refs(const std::vector<std::pair<const E*, size_t>>& spans, const std::vector<T>& win,
                 UCDScratch& sc, Emit&& emit) {
    constexpr int S = sizeof(T::v) / sizeof(T::v[0]);
    size_t n = win.size();
    for (auto& s : spans) n += s.second;
    if (n == 0) return;
    int bits = 0;
    while (bits < 8 && (n >> bits) > kGBWideLeafIds) ++bits;
    std::array<size_t, 257> off{}, woff{};
    ucd_split(spans, sc, off, kGBWideLeafIds, bits);
    UCDScratch ws;
    ws.rows.swap(sc.win);
    if (!win.empty())
        ucd_split(std::vector<std::pair<const T*, size_t>>{{win.data(), win.size()}}, ws, woff, kGBWideLeafIds, bits);
    const E* rows = reinterpret_cast<const E*>(sc.rows.data());
    const T* wrows = reinterpret_cast<const T*>(ws.rows.data());
    for (size_t b = 0; b < (size_t(1) << bits); ++b) {
        const size_t m = off[b + 1] - off[b], wm = woff[b + 1] - woff[b];
        if (m + wm == 0) continue;
        const size_t cap = ucd_leaf_slots(m + wm);
        const size_t words = cap * (sizeof(T) / 8);
        if (sc.table.size() < words) { sc.table = UCDWords(); sc.table.resize(words); }
        T* t = reinterpret_cast<T*>(sc.table.data());
        std::memset(static_cast<void*>(t), 0, cap * sizeof(T));
        auto slot = [&](const auto& e) -> T& {
            size_t k = e.lo & (cap - 1);
            while (t[k].n != 0 && !(t[k].lo == e.lo && t[k].hi == e.hi)) k = (k + 1) & (cap - 1);
            T& q = t[k];
            if (q.n == 0) { q.lo = e.lo; q.hi = e.hi; q.ref = e.ref; }
            q.n += e.n;
            for (int j = 0; j < S; ++j) q.v[j] += e.v[j];
            return q;
        };
        for (const E *e = rows + off[b], *z = e + m; e != z; ++e) slot(*e);
        for (const T *e = wrows + woff[b], *z = e + wm; e != z; ++e) {
            T& q = slot(*e);
            for (int j = 0; j < S; ++j) q.nulls[j] += e->nulls[j];
        }
        emit(static_cast<const T*>(t), cap);
    }
    sc.win.swap(ws.rows);
}
struct GBWide {                                     // one worker
    std::array<UCDBuf, kGBParts> buf;               // GBRef entries
    std::vector<GBKept> kept;
    size_t next_check = kUCDAppendFirstCheck;       // entries
    int8_t eligible = -1;                           // as in GBPack
    bool on = false, settled = false, used = false;
    size_t kept_bytes = 0;                          // of `kept`
    size_t reported = 0;                            // this worker's share of queued_bytes
    bool half_full = false;                         // queued_bytes was past half the budget
    UCDScratch scratch;
    // One morsel's entries: the row each refers to, its rows, its id.
    std::vector<uint32_t> head, num;
    std::vector<KeyId128, draken::TrackedUninitAllocator<KeyId128>> ids;
    std::vector<uint8_t> diff;                      // gbw_mark
    std::vector<uint32_t> cnt, rep;                 // per code of a compressed key: rows, first row
    std::vector<KeyId128, draken::TrackedUninitAllocator<KeyId128>> dict;
    std::vector<uint32_t> moved;                    // gbw_gather
    GBSumPlan sums;
    size_t entry_words = sizeof(GBRef) / 8;
    std::array<std::vector<int64_t>, kGBSumSlots> val;   // per entry (or per code): its sums
    size_t bytes() const { size_t n = 0; for (const UCDBuf& b : buf) n += b.cap_words; return n * 8 + kept_bytes; }
    size_t held() const { size_t n = 0; for (const UCDBuf& b : buf) n += b.words; return n / entry_words; }
    // Whether the entries, once next_check are held, are mostly repeats.
    bool repeats() {
        const size_t h = held();
        if (h < next_check) return false;
        auto distinct = [&]<class E>(const UCDBuf& b) {
            std::vector<std::pair<const E*, size_t>> sp;
            ucd_add_spans<E>(b, sp);
            size_t c = 0;
            gb_sum_counts(sp, scratch, [&c](const E*, size_t, size_t g) { c += g; }, kGBWideLeafIds);
            return c;
        };
        const double u = ucd_sampled_distinct(buf, [&](const UCDBuf& b) {
            if (sums.slots == 0) return distinct.template operator()<GBRef>(b);
            return gb_sum_as(sums, [&]<class V, int S>() { return distinct.template operator()<GBSumRef<V, S>>(b); });
        });
        if (u >= kGBWideMinNew * static_cast<double>(h)) { next_check = h * 2; return false; }
        return true;
    }
};
// diff[i] = 1 where row i may hold another key than row i - 1 (never 0 when it does).
inline void gbw_mark(const DrakenVector& v, uint32_t n, uint8_t* diff) {
    if (v.type == DRAKEN_NULL) return;
    const uint32_t* s = v.selection;
    if (v.validity != nullptr) {
        auto ok = [&](uint32_t i) { return (v.validity[i >> 3] >> (i & 7)) & 1u; };
        for (uint32_t i = 1; i < n; ++i) diff[i] |= ok(i) != ok(i - 1);
    }
    auto by_value = [&](auto tag, const void* p) {
        using T = decltype(tag);
        const T* d = static_cast<const T*>(p);
        for (uint32_t i = 1; i < n; ++i) diff[i] |= d[s[i]] != d[s[i - 1]];
    };
    if (!draken_is_compressed(&v)) {
        if (draken_is_string_family(v.type)) {
            const uint64_t* w = reinterpret_cast<const uint64_t*>(static_cast<const DrakenStringArena*>(v.data)->slots);
            for (uint32_t i = 1; i < n; ++i) {
                const size_t a = size_t(s[i]) * 2, b = size_t(s[i - 1]) * 2;
                diff[i] |= ((w[a] ^ w[b]) | (w[a + 1] ^ w[b + 1])) != 0;
            }
            return;
        }
        if (v.type == DRAKEN_INT64 || v.type == DRAKEN_TIMESTAMP64) return by_value(uint64_t{}, v.data);
        if (v.type == DRAKEN_INT32 || v.type == DRAKEN_DATE32) return by_value(uint32_t{}, v.data);
        if (v.type == DRAKEN_INT16) return by_value(uint16_t{}, v.data);
    }
    for (uint32_t i = 1; i < n; ++i) diff[i] |= s[i] != s[i - 1];
}

template <class K>
struct GroupByLocalT : LocalSinkState {
    using GBPartData = GBPartDataT<K>;
    std::array<GBPartitionT<K>, kGBParts> parts;
    std::vector<AggColMeta> meta;
    std::vector<GBKind> kinds;
    std::vector<KeyColMeta> key_meta;
    bool has_rows = false;            // any COUNT(*) spec
    bool init = false;
    size_t entries_total = 0;         // Σ partition sizes (adaptive flush trigger)
    // EARLY-PROMOTE (2026-08-14): once any partition has outgrown Medius we know
    // this column is high-cardinality, so fresh partitions after a flush must NOT
    // re-arm it. Without this the bounded tier is refilled and re-promoted on EVERY
    // flush cycle — MEASURED 10,880 promotions on GROUP BY UserID (64 partitions,
    // ~269 flushes) where the ceiling should be 64. That repeated doomed fill is
    // what made Medius a net +0.4% on the suite. duckdb learns the same way
    // (DecideAdaptation -> SkipLookups, decided once from early rows).
    bool mid_disabled = false;
    // COUNT(DISTINCT) pair-set size each partition reached before its last flush,
    // per spec. The partition that replaces it reserves that much up front instead
    // of doubling up from carchar's minimum capacity again every flush window.
    std::array<std::vector<uint32_t>, kGBParts> cd_hint;
    std::vector<GBCdAppend> cd_append;   // per spec
    // ADAPTIVE RAW MODE (see kGBRawSwitchRatio): set at a flush (or from the planner's
    // estimate at make_local), never cleared.
    bool raw = false;
    GBPack pack;                      // packed COUNT(*)
    GBWide wp;                        // packed COUNT(*), 128-bit keys
    size_t rows_since_flush = 0;      // rows since the last flush that asked the table (not the prev-row skips)
    uint64_t rows_total = 0;          // rows sunk by this worker
    // R4: this worker's distinct-group sketch over the hashes of its locally-new
    // groups (probe paths; nothing is fed in raw mode — see kGBMidSkipNDV's block).
    GBKmv kmv;
    // R9 ticket mode: 0 = undecided, 1 = on, -1 = off for this worker. `tl` holds this
    // worker's lanes by ticket (grows + one lane set per spec); `tl_arena` the long
    // bytes of its string keys (one arena per stored key), addressed from the shared
    // slot by (range owner, offset).
    int8_t ticket_mode = 0;
    GBTicketTable::Cursor tcur;
    GBPartData tl;
    std::vector<GBArena> tl_arena;
    uint32_t tl_rows = 0;             // lanes sized to this many tickets
    std::vector<uint32_t> t_ent;      // per row: ticket (pass B scratch)
    // per-morsel ingest scratch
    std::vector<K> mk_hash;           // per row: draken key id
    std::vector<uint32_t> mk_ent;     // per row: group id within its partition
    // Few-groups pass C (this morsel only, few_n == 0 when off): a dense id over the
    // worker's groups per row, the (partition, entry) behind each id, and the
    // kGBFewLanes interleaved local accumulators the updates sum into.
    uint32_t              few_n = 0;
    std::vector<uint8_t>  few_gid;
    std::vector<uint8_t>  few_p;
    std::vector<uint32_t> few_e;
    std::vector<uint32_t> few_cnt;
    std::vector<double>   few_f64;
    std::vector<__int128> few_i128;
    // H20 compressed-key path: one entry per DISTINCT hash, not per row.
    std::vector<uint32_t> dict_rep;   // per code: first row using it (representative)
    std::vector<uint8_t>  dict_part;  // per code: partition index
    std::vector<uint32_t> dict_gid;   // per code: group id within that partition
    std::vector<uint32_t> dict_cnt;   // per code x4 lanes: rows using it (COUNT(*) histogram)
    std::vector<uint64_t> cd_vhash;   // per row: value hash for a CountDistinct spec
    std::vector<draken::ops::KeyId128> cd_vid;   // per row: the same, for a value_wide spec
    std::vector<uint32_t> cd_rows;    // CountDistinct: rows kept after skipping repeats
    // Every spec is COUNT(*) or a row-kind (gb_kind_row_resolvable) without a
    // DISTINCT operand: the shapes the dict code pass and the direct array cover.
    bool row_kinds_only = false;
    bool codepass_on = true;          // OPTERYX_GB_CODEPASS (read per query)
    std::vector<uint8_t> str_fold;    // per spec: this morsel folds it once per code
    // DIRECT-ARRAY state (see GBDirectArray notes above gb_da_key_pass). Groups are
    // slots: `da` holds grows (always — it is the occupancy) and one lane set per
    // spec, indexed by slot id. Never indexed, never hashed; spilled into `parts`.
    int8_t da_mode = 0;               // 0 = undecided, 1 = armed, -1 = off for this worker
    std::vector<int64_t>  da_min;     // per key
    std::vector<uint64_t> da_dom;     // per key: value range + 1 NULL digit
    std::vector<uint64_t> da_stride;  // per key: mixed-radix weight
    uint64_t da_slots = 0;
    GBPartData da;
    std::vector<uint32_t> da_gid;     // per-row slot scratch
    // Spill: once the sink is spilling, this worker's windows collect here per
    // partition and are written as one unit per GroupBySink::spill_unit_bytes.
    std::array<std::vector<GBPartData>, kGBParts> spill_pile;
    size_t spill_pile_bytes = 0;
    int8_t spillable = 0;             // 0 = undecided, 1 = every kind spills, -1 = no
    size_t spill_stride = 0;          // fixed bytes per group: hash + keys + lanes
    std::vector<uint16_t> spill_masks;   // per spec: gb_spill_lane_mask
};
template <class K>
struct GroupByGlobalT : GlobalSinkState {
    using GBPartData = GBPartDataT<K>;
    std::mutex mtx;
    // Queued worker partition DATA (deque: queuing never moves what is already queued).
    std::array<std::deque<GBPartData>, kGBParts> pending;
    std::array<std::vector<UCDBuf>, kGBParts> wpacked;  // workers' GBRef buffers (GBWide)
    GBSumPlan wsums;                                    // ...and their entries' form
    size_t wentry_words = sizeof(GBRef) / 8;
    std::vector<GBKept> kept;             // the rows they refer to; sorted by base at finalize
    std::vector<uint32_t> kept_at;        // ref >> 16 -> first `kept` that may hold it
    std::atomic<uint64_t> next_ref{0};    // next unused row reference
    uint64_t rows_in = 0;                 // rows sunk by every combined worker
    std::array<std::vector<UCDBuf>, kGBParts> packed;   // workers' GBCount buffers (GBPack)
    std::vector<AggColMeta> meta;
    std::vector<GBKind> kinds;
    std::vector<KeyColMeta> key_meta;
    bool has_rows = false;
    bool init = false;
    GBKmv kmv;   // R4: union of every worker's sketch (merged under mtx at flush/combine)
    bool any_raw = false;   // a worker went raw or packed: kmv is then a lower bound (those rows are not fed)
    // Per-partition distinct-group bound for the merge (finalize); SIZE_MAX = entries only.
    size_t merge_groups_bound = SIZE_MAX;
    // R9: the shared ticket table (created once, under mtx), the workers' lanes and
    // arenas handed over at combine, and whether the mode was ever decided.
    std::unique_ptr<GBTicketTable> ticket;
    bool ticket_decided = false;
    uint8_t ticket_workers = 0;
    std::vector<GBPartData> ticket_lanes;                 // one per worker that ran tickets
    std::vector<uint32_t> ticket_lane_rows;
    std::vector<std::vector<GBArena>> ticket_arenas;      // [wid][stored key]
    // COUNT(DISTINCT) pair repartition (finalize only — see cd_repartition). A spec
    // with cd_repart[s] set has had its pairs deduped up front: cd_count[s][id] is
    // the distinct count of the group whose hash cd_dir maps to `id`.
    std::vector<uint8_t> cd_repart;
    std::vector<std::vector<int64_t>> cd_count;
    opteryx::carchar::BasicCarcharIndex<K> cd_dir;
    // COUNT(DISTINCT) top-k cut (see cd_lead, cd_by_rows): cd_best is a min-heap of the
    // best topk_k exact leading values settled so far (mtx); cd_floor is its least once it
    // is full. A group that cannot reach cd_floor cannot be in the answer.
    std::vector<int64_t> cd_best;
    std::atomic<int64_t> cd_floor{0};
    // Spill: `queued_bytes` is what `pending` and the workers' GBPacks hold (mtx). `spilling` latches when it
    // passes the sink's budget; `pending` stays as it is and from then workers write
    // their windows to `spill`. Each
    // spill claim is one partition's groups: spill_part[claim] names the partition.
    size_t queued_bytes = 0;
    std::atomic<bool> spilling{false};
    MorselBuffer spill;
    std::vector<uint8_t> spill_part;                  // mtx
    std::array<uint64_t, kGBParts> spill_rows{};      // mtx
    size_t spill_stride = 0;                          // set at the latch
    std::string spill_err;                            // mtx; the first spill failure
};

// The key-width-independent half of a GROUP BY: its plan-time configuration, what the
// engine sets and reads. GroupBySink<K> is the operator.
struct GroupBySinkBase : Sink {
    // This operator's counters (groupby_tel.hpp); workers add, collect_groupby_stats reads.
    mutable groupby_tel::GroupByStatsTotal gb_stats;
    std::vector<size_t> key_idx;   // EVERY grouping key — all of them are hashed
    // E39 §10: the plan-time pack of a K128 fixed-width key set of 16 B or less
    // (n_cols == 0: the fold). Every id this sink makes from its keys goes through it.
    DrakenKeyPack key_pack{};
    // The EMIT subset of key_idx, in output order. A grouping key's purpose is spent
    // the moment it has been hashed: group identity here is the 64-bit key hash
    // (compute_row_hashes), never a value comparison, so a key that nothing above the
    // aggregate reads still has to be HASHED to separate the groups but its VALUES
    // never have to be stored. The compiler clears such a key's emit flag and the
    // per-group key store then never allocates a column for it — that copy, not the
    // output column, is the cost being killed. `keycols` is parallel to THESE, not to
    // key_idx.
    //
    // store_names carries the identity per emitted column: CxxMorsel::names requires
    // one entry per column (see cxx_morsel.h); this sink is the one output producer
    // that didn't carry them, which stayed invisible until cxx_unnest's drop_source
    // path indexed into it.
    std::vector<size_t> store_col_idx;    // input morsel column index per stored key
    std::vector<size_t> store_key_pos;    // position in key_idx of each stored key
    std::vector<std::string> store_names;
    std::vector<AggSpec2> specs;
    MorselBuffer* out;
    size_t chunk_rows;
    bool low_card;   // planner NDV estimate <= kGBParviGateNDV → parvi front maps
    int64_t planner_ndv;   // the planner's group-count estimate (-1 = unknown), R4

    // GROUP BY -> ORDER BY <aggregate> LIMIT k fusion (docs/GROUPBY_TOPK_FUSION_DESIGN.md).
    // Armed by the compiler (Engine::set_groupby_topk) when a HeapSort consumes this
    // sink's output through nothing but column selects. Each merged partition (or
    // radix bucket) then emits only its top k groups: partitions hold DISJOINT group
    // sets and a merged group's aggregate is final, so the union of per-partition top
    // k contains the global top k. The HeapSort above stays the exact final ORDER BY
    // + LIMIT — this only shrinks its input, and spares the key gather + emit of every
    // group that cannot win (measured: the dominant finalize cost on high-card keys).
    //
    // topk_keys index into `specs` (col_idx = spec index) — the ORDER BY's leading
    // aggregate keys. topk_ties: the ORDER BY continues past them (onto a group key),
    // so every group TIED with the k-th on these keys is kept too, leaving the tie
    // break to the HeapSort. topk_k == 0: not armed.
    std::vector<SortKeySpec> topk_keys;
    size_t topk_k = 0;
    bool topk_ties = false;

    // The planner's statistics seed (P4, docs/MANIFEST_SUM_STATISTIC_DESIGN.md §7):
    // groups answered from covered row groups the scan never reads. Queued at the
    // top of finalize as one more partition set, so the merge, top-k cut and emit
    // treat those groups exactly as sunk ones. groups == 0: none.
    GroupSeed seed;

    // GROUP BY ROLLUP's total rows when the input has no rows at all: a grouping set
    // naming no key still has its one row. Built at plan time; nullptr = no such set.
    MorselPtr empty_total;
    std::atomic<bool> saw_rows{false};

    // The planner's manifest bounds per key (direct-array layout hint) and the
    // scans' total rows (slot budget). Empty = none given.
    std::vector<int64_t> da_lo, da_hi;
    std::vector<uint8_t> da_known;
    int64_t da_rows = -1;

    // Spill (set by the engine at plan time): the query's spill environment and the
    // group-state bytes queued in memory before windows go to disk. 0 = never spill.
    SpillEnv* spill_env = nullptr;
    size_t spill_bytes = 0;

    // HAVING (set by the engine at plan time), run over finalize's output before the
    // output buffer: a group it rejects is never buffered, so never spilled. nullptr =
    // none here (the compiler then filters after the buffer, or there is no HAVING).
    std::unique_ptr<Operator> having;

    // `kemit` has one entry per key (invariant enforced at the binding, which is the
    // only construction site and can raise) — false = hash the key, never store it.
    GroupBySinkBase(std::vector<size_t> keys, std::vector<std::string> knames,
                    std::vector<uint8_t> kemit,
                    std::vector<AggSpec2> s, MorselBuffer* b, int64_t ndv_estimate,
                    size_t chunk = 131072)
        : key_idx(std::move(keys)), specs(std::move(s)),
          out(b), chunk_rows(chunk),
          low_card(ndv_estimate >= 0 && ndv_estimate <= kGBParviGateNDV),
          planner_ndv(ndv_estimate) {
        for (size_t k = 0; k < key_idx.size(); ++k) {
            if (!kemit[k]) continue;
            store_key_pos.push_back(k);
            store_col_idx.push_back(key_idx[k]);
            store_names.push_back(knames[k]);
        }
    }

    // Plan-time arming (compiler, single-threaded, before the pipeline runs). The
    // compiler only arms ORDER BY keys over aggregates whose emit is a pure read of
    // their lanes — never MEDIAN / APPROX_* / ARRAY_AGG / CIDR_AGG, whose emit may
    // consume state (emit_lane_column on a lane twice would be wrong). That is
    // re-checked here against the sink's own kinds, in finalize, where they are known.
    void arm_topk(std::vector<SortKeySpec> keys, size_t k, bool ties) {
        topk_keys = std::move(keys);
        topk_k = k;
        topk_ties = ties;
    }

    // Plan-time (compiler, single-threaded). Shape errors are the caller's and
    // throw; type agreement with the scan is checked in finalize, where it is known.
    void set_seed(GroupSeed s) {
        if (s.key_types.size() != key_idx.size()
                || s.key_vals.size() != s.groups * key_idx.size()
                || s.key_ok.size() != s.groups * key_idx.size()
                || s.partials.size() != s.groups * specs.size()) {
            throw std::runtime_error("GROUP BY statistics seed does not match the sink's "
                                     "keys and aggregates");
        }
        for (const AggSpec2& sp : specs) {
            const bool seedable = sp.fn == AggFn::CountStar || sp.fn == AggFn::Count
                || sp.fn == AggFn::Sum || sp.fn == AggFn::Avg
                || sp.fn == AggFn::Min || sp.fn == AggFn::Max;
            if (!seedable || sp.distinct_operand) {
                throw std::runtime_error("GROUP BY statistics seed over an aggregate "
                                         "statistics cannot answer");
            }
        }
        seed = std::move(s);
    }

    // Plan-time (compiler, single-threaded).
    void set_key_ranges(std::vector<int64_t> lo, std::vector<int64_t> hi,
                        std::vector<uint8_t> known, int64_t rows) {
        if (lo.size() != key_idx.size() || hi.size() != key_idx.size()
                || known.size() != key_idx.size()) {
            throw std::runtime_error("GROUP BY key ranges do not match the sink's keys");
        }
        for (size_t k = 0; k < known.size(); ++k) {
            if (known[k] && lo[k] > hi[k])
                throw std::runtime_error("GROUP BY key range has min > max");
        }
        da_lo = std::move(lo);
        da_hi = std::move(hi);
        da_known = std::move(known);
        da_rows = rows;
    }
};

// K = uint64_t (K64: a single non-string key, its 64-bit draken hash) or KeyId128
// (K128: a single string key or any multi-column key, E39). The compiler picks.
template <class K>
struct GroupBySink : GroupBySinkBase {
    static constexpr bool kWide = !std::is_integral_v<K>;
    using GBPartData = GBPartDataT<K>;
    using GBPartition = GBPartitionT<K>;
    using GroupByLocal = GroupByLocalT<K>;
    using GroupByGlobal = GroupByGlobalT<K>;
    using GroupBySinkBase::GroupBySinkBase;

    std::unique_ptr<GlobalSinkState> make_global() override {
        return std::make_unique<GroupByGlobal>();
    }
    std::unique_ptr<LocalSinkState> make_local(GlobalSinkState&) override {
        auto l = std::make_unique<GroupByLocal>();
        // Read per QUERY, never a process-lifetime static latch: a static froze
        // whichever value the process's first grouped query saw, silently turning
        // every arm of an in-process A/B into the first arm (the FROZENcfg trap).
        {
            const char* v = getenv("OPTERYX_GB_DA");
            if (v != nullptr && v[0] == '0' && v[1] == '\0') l->da_mode = -1;
            const char* c = getenv("OPTERYX_GB_CODEPASS");
            l->codepass_on = !(c != nullptr && c[0] == '0' && c[1] == '\0');
        }
        if (low_card) {
            for (auto& P : l->parts) P.use_parvi = true;
            gb_stats.parvi_sinks.fetch_add(1, std::memory_order_relaxed);
        }
        gb_stats.planner_ndv.store(planner_ndv, std::memory_order_relaxed);
        if (planner_ndv > kGBMidSkipNDV) {
            // Far above medius' ~6.5k-per-worker reach: never arm it (see kGBMidSkipNDV).
            l->mid_disabled = true;
            for (auto& P : l->parts) P.use_mid = false;
            gb_stats.mid_skipped.fetch_add(1, std::memory_order_relaxed);
        }
        if (planner_ndv >= 0 && da_rows > 0
                && static_cast<double>(planner_ndv)
                       >= kGBRawSwitchRatio * static_cast<double>(da_rows)) {
            // Near-unique keys by the planner's own numbers: no local table will
            // deduplicate, so start raw instead of probing one window per worker to
            // learn it. The window sketch can still bring the worker back.
            l->raw = true;
            for (auto& P : l->parts) { P.use_parvi = false; P.use_mid = false; }
            gb_stats.raw_from_plan.fetch_add(1, std::memory_order_relaxed);
        }
        return l;
    }

    // Type a partition's per-group key store from the captured key metadata. Called
    // in capture() for all 64 partitions and again after a partition is reset by an
    // adaptive flush (a fresh GBPartData has no keycol types). `km` is indexed by
    // key_idx position; the store holds only the emitted keys, hence store_key_pos.
    void type_keycols(GBPartData& P, const std::vector<KeyColMeta>& km) {
        P.keycols.resize(store_key_pos.size());
        for (size_t j = 0; j < store_key_pos.size(); ++j) {
            const KeyColMeta& m = km[store_key_pos[j]];
            P.keycols[j].set_type(m.type, gb_key_elem_size(m.type, m.logical), m.logical);
        }
    }

    bool capture(GroupByLocal& l, const MorselPtr& in, ErrCtx& err) {
        l.key_meta.resize(key_idx.size());
        for (size_t k = 0; k < key_idx.size(); ++k) {
            if (key_idx[k] >= in->columns.size()) {
                err.code = 1;
                err.msg = "GROUP BY key column missing from input "
                          "morsel — fail loud, never a silent wrong grouping";
                return false;
            }
            const CxxColumn& c = in->columns[key_idx[k]];
            DrakenType t = c.view.type;
            const LogicalType* lt = c.own ? c.own->logical_type : nullptr;
            // ELIGIBILITY, not storage: a GROUP BY key must be hashable/comparable,
            // which is a semantic property (sort_key_type_supported — the same set
            // the compiler's _KEY_COLUMN_TYPES mirrors at plan time). This used to
            // test `elem_size == 0` and so rejected key types by the accident of
            // their width being unknown; that conflation broke the moment a
            // carry-only type (VARIANT) gained a known stride, since being
            // MOVEABLE says nothing about being GROUPABLE.
            if (!sort_key_type_supported(t)) {
                err.code = 1;
                err.msg = "unsupported GROUP BY key column type";
                return false;
            }
            // Checked for EVERY key, including hash-only ones whose values are never
            // materialized. Deliberate: it mirrors the compiler's plan-time
            // _check_key_type over the whole key list, so which keys the projection
            // above happens to read cannot decide whether a query is accepted.
            if (gb_key_elem_size(t, lt) == 0) {
                err.code = 1;
                err.msg = "GROUP BY key column has no materializable "
                          "width — fail loud, never silent corruption";
                return false;
            }
            l.key_meta[k].type = t;
            l.key_meta[k].logical = lt;
            l.key_meta[k].captured = true;
        }
        // Type every partition's per-group key store (GroupKeyColumn per key col).
        for (size_t p = 0; p < kGBParts; ++p) type_keycols(l.parts[p], l.key_meta);
        l.meta.resize(specs.size());
        l.kinds.resize(specs.size());
        l.cd_append.resize(specs.size());
        l.has_rows = false;
        for (size_t s = 0; s < specs.size(); ++s) {
            if (specs[s].col_idx == kAggNoOperand) {
                l.kinds[s] = GBKind::Rows;
                l.has_rows = true;
                continue;
            }
            if (specs[s].fn == AggFn::CountDistinct && specs[s].col_idx == kAggWholeRow) {
                // Whole-row dedup key is built from every input column at
                // sink() time — no single operand column/type to capture.
                l.kinds[s] = GBKind::CountDistinct;
                continue;
            }
            const CxxColumn& c = in->columns[static_cast<size_t>(specs[s].col_idx)];
            DrakenType t = c.view.type;
            bool str_minmax = sort_type_is_string(t)
                && (specs[s].fn == AggFn::Min || specs[s].fn == AggFn::Max
                    || specs[s].fn == AggFn::AnyValue);
            if (specs[s].distinct_operand && !agg_fn_takes_distinct_operand(specs[s].fn)) {
                err.code = 1;
                err.msg = "DISTINCT operand flag on an aggregate that has no "
                          "distinct-operand path — fail loud, never a silent wrong answer";
                return false;
            }
            // ARRAY_AGG copies values instead of ordering/summing them, so it takes
            // the string family too — its own guard, not agg2's.
            if (specs[s].fn == AggFn::ArrayAgg) {
                if (!aa_operand_supported(t)) {
                    err.code = 1;
                    err.msg = "unsupported ARRAY_AGG operand type — "
                              "fail loud, never a silent wrong answer";
                    return false;
                }
            } else if (specs[s].fn == AggFn::CidrAgg) {
                if (!cidr_operand_supported(t, c.own ? c.own->logical_type : nullptr)) {
                    err.code = 1;
                    err.msg = "CIDR_AGG requires an IPV4 column. A plain integer column "
                              "is refused because folding arbitrary integers into network "
                              "ranges produces a well-formed, confident, wrong answer. "
                              "Use `<column>::IPV4` to cast.";
                    return false;
                }
            } else if (specs[s].fn != AggFn::Count
                    && specs[s].fn != AggFn::CountDistinct
                    && specs[s].fn != AggFn::ApproxCountDistinct
                    && !str_minmax
                    && !(t == DRAKEN_UUID
                         && (specs[s].fn == AggFn::Min || specs[s].fn == AggFn::Max
                             || specs[s].fn == AggFn::AnyValue))
                    && !agg2_operand_supported(t)) {
                // COUNT reads only validity; COUNT(DISTINCT) reads serialized value
                // bytes (key_append fails loud on unsupported types at run time).
                err.code = 1;
                err.msg = "unsupported aggregate operand type — fail "
                          "loud, never a silent wrong answer";
                return false;
            }
            // STDDEV/STDDEV_SAMP/VAR_POP/VAR_SAMP never descale DECIMAL's fixed-point
            // unscaled integer — reading it as a raw double would compute the
            // variance of the WRONG numbers, a silent wrong answer, not an
            // approximation. CAST to DOUBLE first.
            if (agg_fn_is_stddev_family(specs[s].fn)
                    && (t == DRAKEN_DECIMAL || t == DRAKEN_DECIMAL128)) {
                err.code = 1;
                err.msg = "STDDEV/STDDEV_SAMP/VAR_POP/VAR_SAMP do not support DECIMAL "
                          "operands — CAST to DOUBLE first, never a silently "
                          "mis-scaled variance";
                return false;
            }
            // MEDIAN/PERCENTILE_CONT are numeric-only (see median_operand_supported)
            // — DECIMAL included, unlike STDDEV's DECIMAL-only rejection above.
            if ((specs[s].fn == AggFn::Quantile || specs[s].fn == AggFn::ApproxPercentile)
                    && !median_operand_supported(t)) {
                err.code = 1;
                err.msg = "MEDIAN/PERCENTILE_CONT/APPROX_PERCENTILE over this column "
                          "type is not supported — only numeric inputs are accepted "
                          "(CAST DECIMAL to DOUBLE first)";
                return false;
            }
            if (specs[s].fn == AggFn::Quantile && !quantile_spec_check(specs, s, err))
                return false;
            // CORR: both operands numeric — captures the second operand's
            // type/floatness into meta[s] (type2/is_float2).
            if (specs[s].fn == AggFn::Corr
                    && !corr_capture_meta(specs[s], *in, t, l.meta[s], err)) {
                return false;
            }
            l.meta[s].type = t;
            l.meta[s].logical = c.own ? c.own->logical_type : nullptr;
            l.meta[s].is_float = (t == DRAKEN_FLOAT32 || t == DRAKEN_FLOAT64);
            l.meta[s].is_string = str_minmax;
            l.meta[s].captured = true;
            l.kinds[s] = gb_kind_of(specs[s], l.meta[s]);
            if (!minmax_pair_check(specs, s, l.meta[s], err)) return false;
        }
        l.row_kinds_only = true;
        for (size_t s = 0; s < specs.size() && l.row_kinds_only; ++s) {
            if (l.kinds[s] == GBKind::Rows) continue;
            if (specs[s].distinct_operand || !gb_kind_row_resolvable(l.kinds[s]))
                l.row_kinds_only = false;
        }
        bool da_ok = l.row_kinds_only && !key_idx.empty() && key_idx.size() <= kGBDAMaxKeys;
        for (size_t k = 0; k < key_idx.size() && da_ok; ++k)
            if (!gb_da_key_type_ok(l.key_meta[k].type)) da_ok = false;
        if (!da_ok) l.da_mode = -1;
        return true;
    }

    // ---- direct-array path ----------------------------------------------------------
    // Fix this worker's layout, from the planner's bounds when every key has one, else
    // from this (its first) morsel, and allocate the slot arrays — only the lanes the
    // specs need. Leaves da_mode 1 (armed) or -1 (layout over the slot budget — this
    // worker hashes).
    void da_arm(GroupByLocal& l, const MorselPtr& in) {
        const size_t NK = key_idx.size();
        uint64_t budget = kGBDAMinSlots;
        if (da_rows > 0 && static_cast<uint64_t>(da_rows) / 8 > budget)
            budget = static_cast<uint64_t>(da_rows) / 8;
        if (budget > kGBDAMaxSlots) budget = kGBDAMaxSlots;
        bool from_stats = da_known.size() == NK;
        for (size_t k = 0; k < NK && from_stats; ++k)
            if (!da_known[k]) from_stats = false;
        l.da_min.assign(NK, 0);
        l.da_dom.assign(NK, 0);
        l.da_stride.assign(NK, 0);
        const uint32_t rows = in->num_rows();
        unsigned __int128 slots = 1;
        for (size_t k = 0; k < NK; ++k) {
            int64_t mn = 0, mx = 0;
            if (from_stats) {
                mn = da_lo[k];
                mx = da_hi[k];
            } else {
                const DrakenVector& v = in->columns[key_idx[k]].view;
                bool fits = true, any = false;
                gb_da_with_type(v.type, [&](auto tag) {
                    using T = decltype(tag);
                    fits = gb_da_prescan<T>(v, rows, budget, mn, mx, any);
                });
                if (!fits) {
                    l.da_mode = -1;
                    gb_stats.da_rejects.fetch_add(1, std::memory_order_relaxed);
                    return;
                }
            }
            const unsigned __int128 dom =
                static_cast<unsigned __int128>(static_cast<__int128>(mx) - mn + 2);
            l.da_min[k] = mn;
            l.da_stride[k] = static_cast<uint64_t>(slots);
            slots *= dom;
            if (slots > budget) {
                l.da_mode = -1;
                gb_stats.da_rejects.fetch_add(1, std::memory_order_relaxed);
                return;
            }
            l.da_dom[k] = static_cast<uint64_t>(dom);
        }
        l.da_slots = static_cast<uint64_t>(slots);
        l.da.lanes.resize(specs.size());
        l.da.hint_rows(l.da_slots);   // one segment per lane in the doubling geometry
        l.da.grows.resize(l.da_slots);
        for (size_t s = 0; s < specs.size(); ++s)
            gb_lanes_resize(l.da.lanes[s], l.kinds[s], l.da_slots);
        l.da_mode = 1;
        (from_stats ? gb_stats.da_layouts_stats : gb_stats.da_layouts_prescan)
            .fetch_add(1, std::memory_order_relaxed);
    }

    // Aggregate one morsel into the slot arrays. Returns false with err clear when a
    // key falls outside the layout (nothing was accumulated), false with err set on
    // a real error.
    bool da_sink(GroupByLocal& l, const MorselPtr& in, ErrCtx& err) {
        const uint32_t rows = in->num_rows();
        GROUPBY_TEL_START(_daA_t0);
        l.da_gid.assign(rows, 0);
        uint32_t* gid = l.da_gid.data();
        for (size_t k = 0; k < key_idx.size(); ++k) {
            const DrakenVector& v = in->columns[key_idx[k]].view;
            bool ok = true;
            const int64_t mn = l.da_min[k];
            const uint64_t nullslot = l.da_dom[k] - 1;
            const uint64_t stride = l.da_stride[k];
            gb_da_with_type(v.type, [&](auto tag) {
                using T = decltype(tag);
                ok = gb_da_key_pass<T>(v, mn, nullslot, stride, gid, rows);
            });
            if (!ok) return false;
        }
        GROUPBY_TEL_ACCUM(gb_stats.hash_ns, _daA_t0);
        GROUPBY_TEL_START(_daC_t0);
        if (int64_t* grows = l.da.grows.run_ptr(0, l.da_slots)) {
            for (uint32_t i = 0; i < rows; ++i) grows[gid[i]] += 1;
        } else {
            for (uint32_t i = 0; i < rows; ++i) l.da.grows[gid[i]] += 1;
        }
        for (size_t s = 0; s < specs.size(); ++s) {
            const GBKind kind = l.kinds[s];
            if (kind == GBKind::Rows) continue;
            GBLanes* L = &l.da.lanes[s];
            const DrakenVector& dv = in->columns[static_cast<size_t>(specs[s].col_idx)].view;
            const bool want_max = specs[s].fn == AggFn::Max;
            GBFlatLanes fl;
            const bool ok = gb_flat_lanes(*L, l.da_slots, fl)
                ? gb_apply_row_kind(kind, want_max, l.meta[s].is_float, dv, rows,
                                    [f = &fl, gid](uint32_t i) { return GBRowRef<GBFlatLanes>{f, gid[i]}; },
                                    err)
                : gb_apply_row_kind(kind, want_max, l.meta[s].is_float, dv, rows,
                                    [L, gid](uint32_t i) { return GBRowLane{L, gid[i]}; }, err);
            if (!ok) return false;
        }
        GROUPBY_TEL_ACCUM(gb_stats.apply_ns, _daC_t0);
        gb_stats.da_morsels.fetch_add(1, std::memory_order_relaxed);
        return true;
    }

    // Turn every occupied slot into a group of the hash partitions — the key values
    // are rebuilt from the slot id into a small key morsel and hashed by draken
    // exactly as a sunk morsel's keys are, so the groups meet the hash path's (this
    // worker's earlier ones, other workers', the seed's) by hash identity. The slot
    // lanes then fold in through the merge's own combine arms. Leaves da_mode -1.
    void da_spill(GroupByGlobal& g, GroupByLocal& l, ErrCtx& err) {
        {
            std::lock_guard<std::mutex> lk(g.mtx);
            publish_meta(g, l);
        }
        const size_t NK = key_idx.size();
        std::vector<uint32_t> occ;
        for (uint64_t s = 0; s < l.da_slots; ++s)
            if (l.da.grows[s] != 0) occ.push_back(static_cast<uint32_t>(s));
        const uint32_t n = static_cast<uint32_t>(occ.size());
        if (n > 0) {
            auto km = std::make_shared<CxxMorsel>();
            std::vector<int64_t> raws(n);
            std::vector<uint8_t> valid(n);
            std::vector<size_t> kidx(NK);
            for (size_t k = 0; k < NK; ++k) {
                const uint64_t nullslot = l.da_dom[k] - 1;
                for (uint32_t j = 0; j < n; ++j) {
                    const uint64_t dg = (occ[j] / l.da_stride[k]) % l.da_dom[k];
                    valid[j] = dg != nullslot;
                    raws[j] = valid[j] ? l.da_min[k] + static_cast<int64_t>(dg) : 0;
                }
                km->columns.push_back(emit_fixed_column(raws.data(), valid.data(), n,
                                                        l.key_meta[k].type,
                                                        l.key_meta[k].logical, err));
                if (err.code != 0) return;
                km->names.push_back("k");
                kidx[k] = k;
            }
            if (!compute_key_ids(km, kidx, l.mk_hash, err, key_pack)) return;
            std::vector<uint32_t> ge(l.da_slots);
            std::array<std::vector<uint32_t>, kGBParts> psel;
            for (uint32_t j = 0; j < n; ++j) {
                const K h = l.mk_hash[j];
                const size_t pi = gb_part(h);
                GBPartition& P = l.parts[pi];
                int64_t gid = static_cast<int64_t>(P.hashes.size());
                const bool is_new = l.raw || P.find_or_insert_group(h, gid, gid, gb_stats);
                if (is_new) {
                    P.hashes.push_back(h);
                    GB_R4_FEED(l, h);
                    for (size_t jj = 0; jj < store_key_pos.size(); ++jj) {
                        P.keycols[jj].append_row(km->columns[store_key_pos[jj]].view, j,
                                                 err, "GROUP BY key value");
                        if (err.code != 0) return;
                    }
                }
                ge[occ[j]] = static_cast<uint32_t>(gid);
                psel[pi].push_back(occ[j]);
            }
            const size_t nspecs = specs.size();
            for (size_t p = 0; p < kGBParts; ++p) {
                if (psel[p].empty()) continue;
                GBPartition& P = l.parts[p];
                const size_t nn = P.size();
                if (l.has_rows) P.grows.resize(nn);
                P.ensure_lanes(nspecs);
                if (P.cd.size() != nspecs) init_cd(l, p, nspecs);
                for (size_t s = 0; s < nspecs; ++s)
                    gb_lanes_resize(P.lanes[s], l.kinds[s], nn);
                if (!combine_into<true>(g, P, l.da, ge.data(), psel[p].data(),
                                        static_cast<uint32_t>(psel[p].size()), nullptr, err))
                    return;
            }
        }
        l.da = GBPartData();
        l.da_gid = std::vector<uint32_t>();
        l.da_slots = 0;
        l.da_mode = -1;
        l.entries_total = 0;
        for (size_t p = 0; p < kGBParts; ++p) l.entries_total += l.parts[p].size();
    }

    // Size a local partition's COUNT(DISTINCT) stores, reserving each pair set to
    // what this partition's predecessor reached (cd_hint; empty before any flush).
    void init_cd(GroupByLocal& l, size_t p, size_t nspecs) {
        GBPartition& P = l.parts[p];
        P.cd.resize(nspecs);
        const std::vector<uint32_t>& hint = l.cd_hint[p];
        for (size_t s = 0; s < nspecs && s < hint.size(); ++s) {
            if (hint[s] == 0) continue;
            if (specs[s].value_wide) {
                if (l.cd_append[s].left == 0) P.cd[s].seen_w.reserve(hint[s]);
                P.cd[s].pair_vhi.reserve(hint[s]);
            } else {
                if (l.cd_append[s].left == 0) P.cd[s].seen.reserve(hint[s]);
            }
            P.cd[s].pair_gid.reserve(hint[s]);
            P.cd[s].pair_vhash.reserve(hint[s]);
        }
    }

    // Queue every non-empty local partition for the parallel merge and reset
    // the local state (adaptive flush + the combine path share this).
    // First worker to get here publishes the captured key/spec metadata. g.mtx held.
    static void publish_meta(GroupByGlobal& g, const GroupByLocal& l) {
        if (g.init) return;
        g.meta = l.meta;
        g.kinds = l.kinds;
        g.key_meta = l.key_meta;
        g.has_rows = l.has_rows;
        g.init = true;
    }

    // Send every later window to disk (g.mtx held). What is queued stays in memory — it is
    // the budget's worth. Draining it was one worker compressing all of it alone (profiled
    // 2026-11-12: 4.5 of 10.5 s on TPC-H SF100 Q18).
    void start_spilling(GroupByGlobal& g, GroupByLocal& l, ErrCtx& err) {
        if (spill_env == nullptr || spill_env->root.empty()) {
            err.code = 1;
            err.msg = "GROUP BY state passed GROUPBY_SPILL_BYTES and spill is "
                      "not configured: set KVSTORE_LOCATION to a local "
                      "directory (file:// or a bare path)";
            return;
        }
        g.spill.configure(spill_env);
        g.spill.set_label("GROUP BY spill");
        g.spill_stride = l.spill_stride;
        g.spilling.store(true, std::memory_order_release);
    }
    void flush_locals(GroupByGlobal& g, GroupByLocal& l, ErrCtx& err) {
        // R3 (docs/GROUPBY_REDESIGN_2026_10_12.md): a flush queues each partition's
        // DATA and keeps its tables, cleared in place, for the next window — no fresh
        // tables, no front-map promotion (the merge builds its own tables and never
        // probes a queued one). The data is moved out before the lock is taken.
        std::vector<std::pair<size_t, GBPartData>> out;
        out.reserve(kGBParts);
        for (size_t p = 0; p < kGBParts; ++p) {
            GBPartition& P = l.parts[p];
            if (P.size() == 0) continue;
            // A partition that already fell out of Medius proves the column is
            // high-cardinality; remember it before the tables are cleared.
            if (!P.use_mid) l.mid_disabled = true;
            std::vector<uint32_t>& hint = l.cd_hint[p];
            hint.assign(P.cd.size(), 0);
            for (size_t s = 0; s < hint.size(); ++s)
                hint[s] = static_cast<uint32_t>(P.cd[s].size());
            const size_t window_groups = P.size();
            out.emplace_back(p, std::move(static_cast<GBPartData&>(P)));
            static_cast<GBPartData&>(P) = GBPartData();
            P.clear_tables();
            P.use_parvi = low_card && !l.raw;        // re-arm the gate
            P.use_mid = !l.mid_disabled && !l.raw;   // ...but never re-arm a lost cause
            type_keycols(P, l.key_meta);
            // The next window is sized like this one (lanes take it in ensure_lanes).
            // Shrink only: a window that overshot (a flush is checked once per morsel,
            // and a morsel can add far more than one window's worth) must not size the
            // next one up — MEASURED, Q32 peak RSS 12.1 -> 16.7 GB when it did. Big
            // windows keep the default doubling geometry.
            P.seg_hint = std::min(window_groups + window_groups / 4,
                                  size_t(1) << kGBSegHintMaxLog2);
            P.hint_rows(P.seg_hint);
        }
        // Raw mode covers EVERY partition, not only the ones just flushed: a raw
        // partition never probes, so no front map may stay armed on it.
        if (l.raw) {
            for (size_t p = 0; p < kGBParts; ++p) {
                l.parts[p].use_parvi = false;
                l.parts[p].use_mid = false;
            }
        }
        l.entries_total = 0;
        const bool can_spill = spill_bytes != 0 && spill_decide(l);
        if (!can_spill || !g.spilling.load(std::memory_order_acquire)) {
            std::lock_guard<std::mutex> lk(g.mtx);
            publish_meta(g, l);
            // Re-read under the lock, where the latch is set: a window is either
            // queued before the latch or sees it here and goes to this worker's pile.
            if (!can_spill || !g.spilling.load(std::memory_order_relaxed)) {
                for (auto& [p, data] : out) {
                    g.queued_bytes += window_bytes(l, data);
                    g.pending[p].push_back(std::move(data));
                }
                out.clear();
                if (can_spill && g.queued_bytes >= spill_bytes) {
                    start_spilling(g, l, err);
                    if (err.code != 0) return;
                }
            }
        }
        for (auto& [p, data] : out) {
            l.spill_pile_bytes += window_bytes(l, data);
            l.spill_pile[p].push_back(std::move(data));
        }
        if (l.spill_pile_bytes >= spill_unit_bytes(g)) spill_windows(g, l, l.spill_pile, err);
    }

    // HAVING over one worker's finalize output, in place: rejected rows dropped, empty
    // morsels removed. False = the predicate failed; the error is latched in `err`.
    bool apply_having_(std::vector<MorselPtr>& ms, OperatorState* st, ErrCtx& err) {
        if (!having) return true;
        size_t kept = 0;
        for (MorselPtr& m : ms) {
            MorselPtr out_m;
            const bool emitted = having->execute(m, *st, out_m, err) == OpResult::EMIT;
            if (err.code != 0) return false;
            if (!emitted) continue;
            // The filter borrows m's payload, so few survivors would keep (and charge the
            // output buffer for) every rejected group: copy them out. Half or more stay lazy.
            const uint32_t n = static_cast<uint32_t>(out_m->num_rows());
            if (n < m->num_rows() / 2) out_m = MorselPtr(cxx_slice_c(out_m.get(), 0, n), cxx_morsel_delete);
            ms[kept++] = std::move(out_m);
        }
        ms.resize(kept);
        return true;
    }

    size_t spill_unit_bytes(const GroupByGlobal& g) const {
        const size_t dop = g.exec_dop > 0 ? static_cast<size_t>(g.exec_dop) : 1;
        return std::clamp(spill_bytes / (4 * dop), kGBSpillUnitMinBytes, kGBSpillUnitMaxBytes);
    }

    // Whether this sink's aggregates can spill, with the per-group byte stride and the
    // per-spec lane masks the spill path works from. Decided once per worker, after
    // capture (the kinds are the captured operand types').
    bool spill_decide(GroupByLocal& l) {
        if (l.spillable != 0) return l.spillable == 1;
        l.spillable = 1;
        size_t stride = 8 + (l.has_rows ? 8 : 0);
        for (size_t j = 0; j < store_key_pos.size(); ++j) {
            const KeyColMeta& m = l.key_meta[store_key_pos[j]];
            stride += gb_key_elem_size(m.type, m.logical);
        }
        l.spill_masks.resize(specs.size());
        for (size_t s = 0; s < specs.size(); ++s) {
            if (!gb_kind_spillable(l.kinds[s]) || specs[s].distinct_operand) {
                l.spillable = -1;
                return false;
            }
            const uint16_t mask = gb_spill_lane_mask(l.kinds[s]);
            l.spill_masks[s] = mask;
            stride += 8u * static_cast<size_t>(
                          std::popcount(static_cast<uint16_t>(mask & ~(1u << kGBSpillI128Bit))))
                      + (((mask >> kGBSpillI128Bit) & 1u) ? 16u : 0u);
        }
        l.spill_stride = stride;
        return true;
    }

    // A window's group-state bytes: the fixed stride per group plus its long key bytes.
    static size_t window_bytes(const GroupByLocal& l, const GBPartData& w) {
        size_t b = w.size() * l.spill_stride;
        for (const GroupKeyColumn& k : w.keycols) b += static_cast<size_t>(k.arena.used());
        return b;
    }

    // Write `wins` (windows per partition; emptied) to the sink's spill buffer: one
    // row group per partition, a unit cut every spill_unit_bytes. Encoding runs on
    // the calling worker with no lock held; only the unit's registration takes g.mtx.
    void spill_windows(GroupByGlobal& g, GroupByLocal& l,
                       std::array<std::vector<GBPartData>, kGBParts>& wins, ErrCtx& err) {
        std::vector<MorselPtr> pile;
        std::vector<uint8_t> parts;
        std::vector<uint64_t> rows;
        size_t bytes = 0;
        const size_t unit_bytes = spill_unit_bytes(g);
        auto write_unit = [&]() -> bool {
            if (pile.empty()) return true;
            MorselBuffer::SpillUnit unit;
            std::string msg;
            const bool encoded = g.spill.encode_unit(pile, unit, msg);
            std::lock_guard<std::mutex> lk(g.mtx);
            if (encoded && g.spill.add_unit(std::move(unit))) {
                for (size_t i = 0; i < parts.size(); ++i) {
                    g.spill_part.push_back(parts[i]);
                    g.spill_rows[parts[i]] += rows[i];
                }
                pile.clear(); parts.clear(); rows.clear();
                bytes = 0;
                return true;
            }
            if (g.spill_err.empty())
                g.spill_err = encoded ? g.spill.error() : "spill (GROUP BY spill): " + msg;
            err.code = 1;
            err.msg = g.spill_err.c_str();
            return false;
        };
        for (size_t p = 0; p < kGBParts; ++p) {
            std::vector<GBPartData>& w = wins[p];
            if (w.empty()) continue;
            uint64_t n = 0;
            for (const GBPartData& d : w) { n += d.size(); bytes += window_bytes(l, d); }
            MorselPtr m = gb_spill_encode(w, l.spill_masks, l.has_rows, err);
            w = std::vector<GBPartData>();
            if (err.code != 0) return;
            pile.push_back(std::move(m));
            parts.push_back(static_cast<uint8_t>(p));
            rows.push_back(n);
            if (bytes >= unit_bytes && !write_unit()) return;
        }
        l.spill_pile_bytes = 0;
        write_unit();
    }

    // Read partition p's spilled groups back into g.pending[p], for its merge. Only
    // the merge thread that owns p calls this.
    bool load_spilled(GroupByGlobal& g, size_t p, const std::vector<size_t>& claims,
                      const std::vector<uint16_t>& masks, ErrCtx& err) {
        for (size_t idx : claims) {
            MorselPtr m;
            if (!g.spill.get(idx, m)) {
                err.code = 1;
                err.msg = g.spill.error().c_str();
                return false;
            }
            GBPartData P;
            ready_partition(g, P);
            if (!gb_spill_decode(*m, P, g.kinds, masks, g.has_rows, err)) return false;
            g.pending[p].push_back(std::move(P));
        }
        return true;
    }

    // ---- Packed COUNT(*) (see GBPack) ----
    bool pack_eligible(const GroupByLocal& l) const {
        if (key_idx.size() != 1 || store_key_pos.size() != 1 || seed.groups != 0 || !l.has_rows
                || !gb_pack_key_type(l.key_meta[0].type))
            return false;
        for (GBKind k : l.kinds) if (k != GBKind::Rows) return false;
        return true;
    }
    void pack_start(GroupByLocal& l) {
        l.pack.on = true;
        l.pack.used = true;
        gb_stats.pack_switches.fetch_add(1, std::memory_order_relaxed);
    }
    static void pack_store_key(GroupKeyColumn& c, uint64_t h) {
        const uint64_t v = gb_key_of_hash(h);        // little-endian: the low bytes are the key
        c.put_fixed(reinterpret_cast<const uint8_t*>(&v));
    }
    // A NULL key's hash is also some value's hash (E39 §8.4), so it must never be packed.
    // The plan gives a nullable key the 128-bit id; one here breaks that.
    static void pack_null_key(ErrCtx& err) {
        err.code = 1;
        err.msg = "GROUP BY: a NULL reached a key the plan proved non-null (E39: a nullable "
                  "key takes the 128-bit id)";
    }
    void pack_sink(GroupByGlobal& g, GroupByLocal& l, const MorselPtr& in, uint32_t rows,
                   ErrCtx& err) {
        const uint8_t* valid = in->columns[key_idx[0]].view.validity;
        if (valid != nullptr) {
            for (uint32_t i = 0; i < rows; ++i)
                if (!((valid[i >> 3] >> (i & 7)) & 1u)) { pack_null_key(err); return; }
        }
        GROUPBY_TEL_START(_hash_t0);
        ShapedKeyHash skh;
        if (!compute_key_ids_shaped(in, key_idx, skh, err)) return;
        struct HmGuard {
            CxxMorsel* m;
            ~HmGuard() { cxx_morsel_delete(m); }
        } _hm_guard{skh.owner};
        GROUPBY_TEL_ACCUM(gb_stats.hash_ns, _hash_t0);
        GROUPBY_TEL_START(_probe_t0);
        const uint64_t* H = skh.hashes;
        const uint32_t* codes = skh.codes;
        std::array<uint32_t, kGBParts> n{};
        std::array<GBCount*, kGBParts> w;
        auto reserve = [&] {
            for (size_t p = 0; p < kGBParts; ++p)
                w[p] = n[p] != 0 ? l.pack.buf[p].template run<GBCount>(n[p]) : nullptr;
        };
        if (skh.compressed()) {                      // one entry per code in use
            const uint32_t D = skh.data_length;
            // Few codes: four interleaved histograms, so repeats of one do not chain.
            const uint32_t R = D <= 4096 ? 4 : 1;
            l.pack.cnt.assign(static_cast<size_t>(D) * R, 0);
            uint32_t* c = l.pack.cnt.data();
            uint32_t i = 0;
            if (R == 4) {
                for (; i + 4 <= rows; i += 4) {
                    ++c[codes[i]];
                    ++c[D + codes[i + 1]];
                    ++c[2 * D + codes[i + 2]];
                    ++c[3 * D + codes[i + 3]];
                }
            }
            for (; i < rows; ++i) ++c[codes[i]];
            if (R == 4)
                for (uint32_t d = 0; d < D; ++d) c[d] += c[D + d] + c[2 * D + d] + c[3 * D + d];
            for (uint32_t d = 0; d < D; ++d) n[gb_part(H[d])] += c[d] != 0;
            reserve();
            for (uint32_t d = 0; d < D; ++d)
                if (c[d] != 0) *w[gb_part(H[d])]++ = GBCount{H[d], static_cast<int64_t>(c[d])};
        } else {                                     // one entry per run of a key
            if (l.pack.runs.size() < size_t(rows) * 2) l.pack.runs.resize(size_t(rows) * 2);
            GBCount* t = reinterpret_cast<GBCount*>(l.pack.runs.data());
            uint32_t m = 0;
            for (uint32_t i = 0; i < rows; ++i) {
                const uint64_t h = H[codes[i]];
                if (m != 0 && t[m - 1].lo == h) { t[m - 1].n += 1; continue; }
                t[m++] = GBCount{h, 1};
            }
            for (uint32_t j = 0; j < m; ++j) ++n[gb_part(t[j].lo)];
            reserve();
            for (uint32_t j = 0; j < m; ++j) *w[gb_part(t[j].lo)]++ = t[j];
        }
        if (l.pack.check()) gb_stats.pack_returns.fetch_add(1, std::memory_order_relaxed);
        if (spill_bytes != 0) pack_budget(g, l, err);
        GROUPBY_TEL_ACCUM(gb_stats.probe_ns, _probe_t0);
    }
    // Buffers count toward the spill budget. Past it, this worker turns its entries into an
    // ordinary window and stays on tables, so spilling them is flush_locals' job.
    void pack_budget(GroupByGlobal& g, GroupByLocal& l, ErrCtx& err) {
        const size_t held = l.pack.bytes();
        {
            std::lock_guard<std::mutex> lk(g.mtx);
            g.queued_bytes += held - l.pack.reported;
            l.pack.reported = held;
            if (g.queued_bytes < spill_bytes) return;
            g.queued_bytes -= held;                  // flush_locals counts the window
            l.pack.reported = 0;
        }
        l.pack.compact();
        flush_locals(g, l, err);                     // the tables' own window first
        if (err.code != 0) return;
        for (size_t p = 0; p < kGBParts; ++p) {
            const UCDBuf b = std::move(l.pack.buf[p]);
            l.pack.buf[p] = UCDBuf();
            if (b.words == 0) continue;
            GBPartition& P = l.parts[p];
            GBCountSpans spans;
            ucd_add_spans<GBCount>(b, spans);
            for (auto& q : spans)
                for (size_t i = 0; i < q.second; ++i) {
                    P.hashes.push_back(q.first[i].lo);
                    P.grows.push_back(q.first[i].n);
                    pack_store_key(P.keycols[0], q.first[i].lo);
                }
            P.ensure_lanes(specs.size());
            if (P.cd.size() != specs.size()) init_cd(l, p, specs.size());
            for (size_t s = 0; s < specs.size(); ++s) gb_lanes_resize(P.lanes[s], l.kinds[s], P.size());
        }
        l.pack.on = false;
        l.pack.settled = true;
        flush_locals(g, l, err);
        l.rows_since_flush = 0;
    }
    // Merge and emit a partition some worker packed: its buffers and its ordinary windows,
    // summed together. An armed top-k keeps only groups that can still win.
    // Every aggregate is COUNT(*), so whichever leads the ORDER BY is the count.
    template <class E> GBKeep<E> counts_kept() const {
        return {topk_k, topk_k > 0 && !topk_keys.empty() && !topk_keys[0].ascending,
                topk_ties || topk_keys.size() > 1, {}};
    }
    void pack_emit(GroupByGlobal& g, size_t p, UCDScratch& sc, std::vector<MorselPtr>& out_morsels,
                   ErrCtx& err) {
        GBCountSpans spans;
        for (const UCDBuf& b : g.packed[p]) ucd_add_spans<GBCount>(b, spans);
        size_t queued = 0;
        for (const GBPartData& P : g.pending[p]) queued += P.size();
        std::vector<GBCount> windows;
        windows.reserve(queued);
        for (const GBPartData& P : g.pending[p])
            for (size_t e = 0; e < P.size(); ++e) {
                if (P.keycols[0].row_is_null(e)) { pack_null_key(err); return; }
                windows.push_back(GBCount{P.hashes[e], P.grows[e]});
            }
        if (queued != 0) spans.emplace_back(windows.data(), queued);
        GBKeep<GBCount> keep = counts_kept<GBCount>();
        gb_sum_counts(spans, sc, [&](const GBCount* t, size_t slots, size_t) { keep.add(t, slots); });
        keep.trim();
        g.packed[p].clear();
        g.pending[p].clear();
        GBPartition merged;
        ready_partition(g, merged);
        merged.hint_rows(keep.rows.size());
        for (const GBCount& e : keep.rows) {
            merged.hashes.push_back(e.lo);
            merged.grows.push_back(e.n);
            pack_store_key(merged.keycols[0], e.lo);
        }
        grow_lanes(g, merged);
        finish_and_emit(g, merged, nullptr, out_morsels, err);
    }

    // ---- Packed COUNT(*), 128-bit keys (see GBWide) ----
    bool wide_eligible(GroupByLocal& l) const {
        if (seed.groups != 0 || !l.has_rows || key_idx.empty()) return false;
        GBSumPlan q;
        q.of.assign(l.kinds.size(), -1);
        for (size_t s = 0; s < l.kinds.size(); ++s) {
            if (l.kinds[s] == GBKind::Rows) continue;
            if ((l.kinds[s] != GBKind::SumI && l.kinds[s] != GBKind::AvgI) || specs[s].distinct_operand)
                return false;
            const DrakenType t = l.meta[s].type;
            const bool narrow = t == DRAKEN_INT8 || t == DRAKEN_INT16 || t == DRAKEN_UINT8;
            if (!narrow && t != DRAKEN_INT32 && t != DRAKEN_UINT16) return false;
            int j = 0;
            while (j < q.slots && q.col[j] != specs[s].col_idx) ++j;
            if (j == q.slots) {
                if (q.slots == static_cast<int>(kGBSumSlots)) return false;
                q.col[q.slots++] = specs[s].col_idx;
            }
            q.of[s] = static_cast<int8_t>(j);
            q.narrow = q.narrow && narrow;
        }
        if (q.slots != 0) {
            if (q.narrow) q.slots += q.slots & 1;    // whole words
            l.wp.entry_words = 3 + static_cast<size_t>(q.narrow ? q.slots / 2 : q.slots);
        }
        l.wp.sums = std::move(q);
        return true;
    }
    // Per entry, the sums of the operand columns: over a run of rows, or per dictionary code.
    template <class F> static void sum_reader(const DrakenVector& v, F&& f) {
        switch (v.type) {
            case DRAKEN_INT8: f(static_cast<const int8_t*>(v.data)); return;
            case DRAKEN_UINT8: f(static_cast<const uint8_t*>(v.data)); return;
            case DRAKEN_INT16: f(static_cast<const int16_t*>(v.data)); return;
            case DRAKEN_UINT16: f(static_cast<const uint16_t*>(v.data)); return;
            default: f(static_cast<const int32_t*>(v.data)); return;
        }
    }
    // Ids of the rows in wp.head, equal to compute_key_ids' for those rows.
    bool wide_ids(GroupByLocal& l, const MorselPtr& in, uint32_t rows, ErrCtx& err) {
        GBWide& w = l.wp;
        const uint32_t m = static_cast<uint32_t>(w.head.size());
        if (w.ids.size() < m) w.ids.resize(std::max<size_t>(m, rows));
        KeyId128* out = w.ids.data();
        const uint32_t* head = w.head.data();
        const bool one = key_idx.size() == 1;
        bool whole = key_pack.n_cols != 0;           // hash every row, as the tables do
        for (size_t c : key_idx) {
            const DrakenType t = in->columns[c].view.type;
            whole = whole || t == DRAKEN_UUID || t == DRAKEN_DECIMAL128
                    || (one && !draken_is_string_family(t));
        }
        if (whole) {
            if (!compute_key_ids(in, key_idx, l.mk_hash, err, key_pack)) return false;
            for (uint32_t j = 0; j < m; ++j) out[j] = l.mk_hash[head[j]];
            return true;
        }
        static const draken::ops::KeyId128Ctx ctx;
        namespace aes = draken::aes;
        if (!one) std::memset(static_cast<void*>(out), 0, size_t(m) * sizeof(KeyId128));
        for (size_t c = 0; c < key_idx.size(); ++c) {
            const DrakenVector& v = in->columns[key_idx[c]].view;
            const auto wk = ctx.combine_key(static_cast<uint32_t>(c));
            const auto null_v = aes::words(ctx.null_id.lo, ctx.null_id.hi);
            auto fold = [&](auto&& comp) {
                for (uint32_t j = 0; j < m; ++j) {
                    const uint32_t i = head[j];
                    const bool null = v.type == DRAKEN_NULL
                        || (v.validity != nullptr && !((v.validity[i >> 3] >> (i & 7)) & 1u));
                    const auto x = null ? null_v : comp(i);
                    aes::store(out + j, one ? x : ctx.combine_v(aes::load(out + j), x, wk));
                }
            };
            if (v.type == DRAKEN_NULL) { fold([&](uint32_t) { return null_v; }); continue; }
            const uint32_t* s = v.selection;
            if (draken_is_string_family(v.type)) {
                const DrakenStringArena* sa = static_cast<const DrakenStringArena*>(v.data);
                if (sa->payloads_elided) { err.code = 1; err.msg = "GROUP BY: a string key's bytes were not materialized"; return false; }
                if (draken_is_compressed(&v) && v.data_length <= m) {
                    if (w.dict.size() < v.data_length) w.dict.resize(v.data_length);
                    KeyId128* d = w.dict.data();
                    for (uint32_t k = 0; k < v.data_length; ++k) d[k] = ctx.string_id(&sa->slots[k], sa->arena);
                    fold([&](uint32_t i) { return aes::load(d + s[i]); });
                } else {
                    fold([&](uint32_t i) { const KeyId128 x = ctx.string_id(&sa->slots[s[i]], sa->arena); return aes::words(x.lo, x.hi); });
                }
                continue;
            }
            auto ints = [&](auto tag) {
                using T = decltype(tag);
                const T* d = static_cast<const T*>(v.data);
                fold([&](uint32_t i) {
                    const uint64_t y = static_cast<uint64_t>(static_cast<int64_t>(d[s[i]])) * MIX_HASH_CONSTANT + 1;
                    return aes::words(y ^ (y >> 32), 0);
                });
            };
            if (v.type == DRAKEN_INT64) { ints(int64_t{}); continue; }
            if (v.type == DRAKEN_INT32) { ints(int32_t{}); continue; }
            if (v.type == DRAKEN_INT16) { ints(int16_t{}); continue; }
            l.cd_vhash.resize(rows);
            if (draken_hash_view_rows(&v, l.cd_vhash.data()) != 0) {
                err.code = 1;
                err.msg = "GROUP BY: a key column's type has no hash";
                return false;
            }
            fold([&](uint32_t i) { return aes::words(l.cd_vhash[i], 0); });
        }
        return true;
    }
    // False: not taken (more rows than 32 bits can refer to); the tables take the morsel.
    bool wide_sink(GroupByGlobal& g, GroupByLocal& l, const MorselPtr& in, uint32_t rows, ErrCtx& err) {
        GBWide& w = l.wp;
        if (l.rows_total > kGBWideMaxRows) { w.on = false; w.settled = true; return false; }
        const int S = w.sums.slots;
        for (int j = 0; j < S; ++j) {
            if (w.sums.col[j] < 0) continue;
            const uint8_t* ok = in->columns[static_cast<size_t>(w.sums.col[j])].view.validity;
            if (ok == nullptr) continue;
            for (uint32_t i = 0; i < rows; ++i)
                if (!((ok[i >> 3] >> (i & 7)) & 1u)) { w.on = false; w.settled = true; return false; }
        }
        GROUPBY_TEL_START(_h0);
        uint32_t m = 0;
        const DrakenVector& k0 = in->columns[key_idx[0]].view;
        if (key_idx.size() == 1 && draken_is_string_family(k0.type) && draken_is_compressed(&k0)
                && !static_cast<const DrakenStringArena*>(k0.data)->payloads_elided
                && (S == 0 || rows <= kGBSumRunRows)) {
            // One compressed string key: one entry per code in use.
            static const draken::ops::KeyId128Ctx ctx;
            const DrakenStringArena* sa = static_cast<const DrakenStringArena*>(k0.data);
            const uint32_t D = k0.data_length;       // code D: NULL
            w.cnt.assign(size_t(D) + 1, 0);
            w.rep.resize(size_t(D) + 1);
            for (uint32_t i = 0; i < rows; ++i) {
                const bool null = k0.validity != nullptr && !((k0.validity[i >> 3] >> (i & 7)) & 1u);
                const uint32_t c = null ? D : k0.selection[i];
                if (w.cnt[c]++ == 0) w.rep[c] = i;
            }
            for (int j = 0; j < S; ++j) {
                w.val[j].assign(size_t(D) + 1, 0);
                if (w.sums.col[j] < 0) continue;
                const DrakenVector& v = in->columns[static_cast<size_t>(w.sums.col[j])].view;
                sum_reader(v, [&](const auto* d) {
                    int64_t* a = w.val[j].data();
                    for (uint32_t i = 0; i < rows; ++i) {
                        const bool null = k0.validity != nullptr && !((k0.validity[i >> 3] >> (i & 7)) & 1u);
                        a[null ? D : k0.selection[i]] += d[v.selection[i]];
                    }
                });
            }
            w.head.resize(size_t(D) + 1);
            w.num.resize(size_t(D) + 1);
            if (w.ids.size() < size_t(D) + 1) w.ids.resize(size_t(D) + 1);
            for (uint32_t c = 0; c <= D; ++c) {
                if (w.cnt[c] == 0) continue;
                w.head[m] = w.rep[c];
                w.num[m] = w.cnt[c];
                for (int j = 0; j < S; ++j) w.val[j][m] = w.val[j][c];
                w.ids[m++] = c == D ? ctx.null_id : ctx.string_id(&sa->slots[c], sa->arena);
            }
        } else {
            w.diff.assign(rows, 0);
            w.diff[0] = 1;
            for (size_t c : key_idx) gbw_mark(in->columns[c].view, rows, w.diff.data());
            if (S != 0) for (uint32_t i = kGBSumRunRows; i < rows; i += kGBSumRunRows) w.diff[i] = 1;
            w.head.resize(rows);
            for (uint32_t i = 0; i < rows; ++i) { w.head[m] = i; m += w.diff[i]; }
            w.head.resize(m);
            if (!wide_ids(l, in, rows, err)) return true;
            w.num.resize(m);
            for (uint32_t j = 0; j < m; ++j) w.num[j] = (j + 1 < m ? w.head[j + 1] : rows) - w.head[j];
            for (int j = 0; j < S; ++j) {
                if (w.val[j].size() < m) w.val[j].resize(std::max<size_t>(m, rows));
                int64_t* a = w.val[j].data();
                if (w.sums.col[j] < 0) { std::fill_n(a, m, 0); continue; }
                const DrakenVector& v = in->columns[static_cast<size_t>(w.sums.col[j])].view;
                const uint32_t *sel = v.selection, *head = w.head.data(), *num = w.num.data();
                // By value: a counter captured by reference is reloaded in every row loop above.
                sum_reader(v, [a, sel, head, num, m, rows](const auto* d) {
                    if (m == rows) { for (uint32_t i = 0; i < m; ++i) a[i] = d[sel[i]]; return; }
                    for (uint32_t e = 0; e < m; ++e) {
                        int64_t x = 0;
                        for (uint32_t i = head[e], z = i + num[e]; i < z; ++i) x += d[sel[i]];
                        a[e] = x;
                    }
                });
            }
        }
        GROUPBY_TEL_ACCUM(gb_stats.hash_ns, _h0);
        GROUPBY_TEL_START(_p0);
        // Keep the key columns, or only the entries' rows of them when that is under 75% of the
        // size - or smaller at all, once half the spill budget is held: copying costs less than
        // spilling, but always copying slowed Q12 (no spill) by 20%.
        size_t whole = 0, part = 0;
        bool can = true;
        for (size_t j = 0; j < store_col_idx.size(); ++j) {
            const DrakenVector& v = in->columns[store_col_idx[j]].view;
            whole += v.type == DRAKEN_NULL ? 0 : draken_vector_nbytes(&v);
            can = can && gbw_can_gather(v);
            if (can) part += gbw_gather_estimate(v, m);
        }
        const bool gather = can && (w.half_full ? part < whole : part * 4 < whole * 3);
        const uint32_t refs = gather ? m : rows;
        const uint64_t base = g.next_ref.fetch_add(refs, std::memory_order_relaxed);
        if (base + refs > kGBWideMaxRows) { w.on = false; w.settled = true; return false; }
        const KeyId128* id = w.ids.data();
        std::array<uint32_t, kGBParts> n{};
        for (uint32_t j = 0; j < m; ++j) ++n[gb_part(id[j])];
        // Entries are written field by field in place: built aside and copied, they stall on
        // store forwarding (Q32 +20%).
        const uint32_t *head = w.head.data(), *num = w.num.data();
        if (S == 0) {
            std::array<GBRef*, kGBParts> to;
            for (size_t p = 0; p < kGBParts; ++p) to[p] = n[p] != 0 ? w.buf[p].template run<GBRef>(n[p]) : nullptr;
            for (uint32_t j = 0; j < m; ++j)
                *to[gb_part(id[j])]++ = GBRef{id[j].lo, id[j].hi, w.num[j], static_cast<uint32_t>(base + (gather ? j : w.head[j]))};
        } else gb_sum_as(w.sums, [&w, &n, id, head, num, base, gather, m]<class V, int N>() {
            using E = GBSumRef<V, N>;
            std::array<E*, kGBParts> to;
            std::array<const int64_t*, N> a;
            for (int q = 0; q < N; ++q) a[q] = w.val[q].data();
            for (size_t p = 0; p < kGBParts; ++p) to[p] = n[p] != 0 ? w.buf[p].template run<E>(n[p]) : nullptr;
            for (uint32_t j = 0; j < m; ++j) {
                E* e = to[gb_part(id[j])]++;
                e->lo = id[j].lo; e->hi = id[j].hi; e->n = num[j];
                e->ref = static_cast<uint32_t>(base + (gather ? j : head[j]));
                for (int q = 0; q < N; ++q) e->v[q] = static_cast<V>(a[q][j]);
            }
        });
        GBKept k{base, refs, {}, {}};
        for (size_t c : store_col_idx) {
            if (gather) {
                k.got.push_back(gbw_gather(in->columns[c].view, w.head.data(), m, w.moved));
                w.kept_bytes += k.got.back()->bytes();
            } else {
                k.cols.push_back(in->columns[c]);
            }
        }
        if (!gather) w.kept_bytes += whole;
        w.kept.push_back(std::move(k));
        GROUPBY_TEL_ACCUM(gb_stats.probe_ns, _p0);
        if (w.repeats()) {
            gb_stats.pack_returns.fetch_add(1, std::memory_order_relaxed);
            wide_convert(g, l, err);
        } else if (spill_bytes != 0) {
            const size_t held = w.bytes();
            bool over;
            {
                std::lock_guard<std::mutex> lk(g.mtx);
                g.queued_bytes += held - w.reported;
                w.reported = held;
                w.half_full = g.queued_bytes >= spill_bytes / 2;
                over = g.queued_bytes >= spill_bytes || g.spilling.load(std::memory_order_relaxed);
            }
            if (over) wide_stop(g, l, err);
        }
        return true;
    }
    // The budget is full: what the worker packed stays in memory, as flush_locals' queue
    // does, and its later rows go through the tables, whose windows now go to disk.
    void wide_stop(GroupByGlobal& g, GroupByLocal& l, ErrCtx& err) {
        l.wp.on = false;
        l.wp.settled = true;
        l.rows_since_flush = 0;
        if (!spill_decide(l)) return;
        std::lock_guard<std::mutex> lk(g.mtx);
        publish_meta(g, l);
        if (!g.spilling.load(std::memory_order_relaxed)) start_spilling(g, l, err);
    }
    // Summed entries' sums into SUM/AVG lanes, from group `first` on.
    template <class T>
    static void sums_to_lanes(const GBSumPlan& q, const std::vector<GBKind>& kinds, GBPartData& P,
                              size_t first, const std::vector<T>& rows, ErrCtx& err) {
        for (size_t s = 0; s < kinds.size(); ++s) {
            const int j = q.of[s];
            if (j < 0) continue;
            GBLanes& L = P.lanes[s];
            for (size_t i = 0; i < rows.size(); ++i) {
                const __int128 x = rows[i].v[j];
                L.valid[first + i] = static_cast<int64_t>(rows[i].n - rows[i].nulls[j]);
                if (kinds[s] == GBKind::AvgI) { L.i128[first + i] = x; continue; }
                if (x > INT64_MAX || x < INT64_MIN) {
                    err.code = 1;
                    err.msg = "SUM overflow: exact integer sum exceeds INT64 "
                              "— fail loud, never a wrapped answer";
                    return;
                }
                L.i64[first + i] = static_cast<int64_t>(x);
            }
        }
    }
    // Mostly repeats: the worker's entries become an ordinary window, its kept keys are
    // released, and it stays on tables.
    void wide_convert(GroupByGlobal& g, GroupByLocal& l, ErrCtx& err) {
        {
            std::lock_guard<std::mutex> lk(g.mtx);
            g.queued_bytes -= l.wp.reported;         // flush_locals counts the window
            l.wp.reported = 0;
        }
        flush_locals(g, l, err);
        if (err.code != 0) return;
        GBRefSpans sp;
        auto find = [&](uint32_t ref) -> const GBKept& {
            auto it = std::upper_bound(l.wp.kept.begin(), l.wp.kept.end(), uint64_t(ref),
                                       [](uint64_t x, const GBKept& k) { return x < k.base; });
            return *(it - 1);
        };
        for (size_t p = 0; p < kGBParts; ++p) {
            UCDBuf& b = l.wp.buf[p];
            if (b.words == 0) continue;
            GBPartition& P = l.parts[p];
            const size_t first = P.size();
            auto add = [&](const auto& e) {
                P.hashes.push_back(K{e.lo, e.hi});
                P.grows.push_back(e.n);
                const GBKept& q = find(e.ref);
                for (size_t j = 0; j < P.keycols.size(); ++j)
                    P.keycols[j].append_row(q.key(j), static_cast<uint32_t>(e.ref - q.base), err, "");
            };
            if (l.wp.sums.slots != 0) {
                gb_sum_as(l.wp.sums, [&]<class V, int S>() {
                    using T = GBSumSlot<uint32_t, int64_t, S>;
                    std::vector<std::pair<const GBSumRef<V, S>*, size_t>> ss;
                    ucd_add_spans<GBSumRef<V, S>>(b, ss);
                    std::vector<T> got;
                    gb_sum_refs<T>(ss, {}, l.wp.scratch, [&](const T* t, size_t cap) {
                        for (size_t k = 0; k < cap; ++k) if (t[k].n != 0) { add(t[k]); got.push_back(t[k]); }
                    });
                    P.ensure_lanes(specs.size());
                    if (P.cd.size() != specs.size()) init_cd(l, p, specs.size());
                    for (size_t s = 0; s < specs.size(); ++s) gb_lanes_resize(P.lanes[s], l.kinds[s], P.size());
                    sums_to_lanes(l.wp.sums, l.kinds, P, first, got, err);
                });
                if (err.code != 0) return;
                b = UCDBuf();
                continue;
            }
            sp.clear(); ucd_add_spans<GBRef>(b, sp);
            gb_sum_counts(sp, l.wp.scratch, [&](const GBRef* t, size_t cap, size_t) {
                for (size_t k = 0; k < cap; ++k) if (t[k].n != 0) add(t[k]);
            }, kGBWideLeafIds);
            if (err.code != 0) return;
            b = UCDBuf();
            P.ensure_lanes(specs.size());
            if (P.cd.size() != specs.size()) init_cd(l, p, specs.size());
            for (size_t s = 0; s < specs.size(); ++s) gb_lanes_resize(P.lanes[s], l.kinds[s], P.size());
        }
        l.wp.kept.clear();
        l.wp.kept_bytes = 0;
        l.wp.scratch = UCDScratch();
        l.wp.on = false;
        l.wp.settled = true;
        if (err.code == 0) flush_locals(g, l, err);
        l.rows_since_flush = 0;
    }
    // Finalize, before the merge threads: put `kept` in reference order and index it.
    void wide_ready(GroupByGlobal& g) {
        std::sort(g.kept.begin(), g.kept.end(), [](const GBKept& a, const GBKept& b) { return a.base < b.base; });
        g.kept_at.assign((g.next_ref.load() >> 16) + 1, 0);
        size_t i = 0;
        for (size_t b = 0; b < g.kept_at.size(); ++b) {
            while (i < g.kept.size() && g.kept[i].base + g.kept[i].rows <= (uint64_t(b) << 16)) ++i;
            g.kept_at[b] = static_cast<uint32_t>(i);
        }
    }
    void wide_emit(GroupByGlobal& g, size_t p, UCDScratch& sc, std::vector<MorselPtr>& out_morsels, ErrCtx& err) {
        size_t wn = 0;
        for (const GBPartData& P : g.pending[p]) wn += P.size();
        const bool big = g.rows_in > 0xFFFFFFFFull || g.next_ref.load() + wn > 0xFFFFFFFFull;
        if (g.wsums.slots != 0) {
            gb_sum_as(g.wsums, [&]<class V, int S>() {
                if (big) wide_emit_as<GBSumSlot<uint64_t, __int128, S>, GBSumRef<V, S>>(g, p, sc, out_morsels, err);
                else wide_emit_as<GBSumSlot<uint32_t, int64_t, S>, GBSumRef<V, S>>(g, p, sc, out_morsels, err);
            });
            return;
        }
        if (big)
            wide_emit_as<GBRef64>(g, p, sc, out_morsels, err);
        else
            wide_emit_as<GBRef>(g, p, sc, out_morsels, err);
    }
    // E: a summed group. Buf: what the workers buffered.
    template <class E, class Buf = GBRef>
    void wide_emit_as(GroupByGlobal& g, size_t p, UCDScratch& sc, std::vector<MorselPtr>& out_morsels, ErrCtx& err) {
        using N = decltype(E::n);
        constexpr bool kSums = !std::is_same_v<Buf, GBRef>;
        std::vector<std::pair<const E*, size_t>> sp;
        std::vector<std::pair<const Buf*, size_t>> sums_sp;
        std::vector<E> win;
        if constexpr (kSums) {
            for (const UCDBuf& b : g.wpacked[p]) ucd_add_spans<Buf>(b, sums_sp);
        } else if constexpr (sizeof(E) == sizeof(GBRef)) {
            for (const UCDBuf& b : g.wpacked[p]) ucd_add_spans<GBRef>(b, sp);
        } else {
            GBRefSpans narrow;
            for (const UCDBuf& b : g.wpacked[p]) ucd_add_spans<GBRef>(b, narrow);
            for (auto& q : narrow)
                for (size_t i = 0; i < q.second; ++i)
                    win.push_back(E{q.first[i].lo, q.first[i].hi, q.first[i].n, q.first[i].ref});
        }
        std::deque<GBPartData> wins = std::move(g.pending[p]);
        g.pending[p].clear();
        const uint64_t R = g.next_ref.load();        // window rows are referenced from here up
        std::vector<uint64_t> wbase;
        uint64_t next = R;
        for (const GBPartData& P : wins) {
            wbase.push_back(next);
            for (size_t e = 0; e < P.size(); ++e) {
                const K h = P.hashes[e];
                win.push_back(E{h.lo, h.hi, static_cast<N>(P.grows[e]), static_cast<N>(next++)});
                if constexpr (kSums) {
                    E& x = win.back();
                    for (size_t s = specs.size(); s-- > 0;) {
                        const int j = g.wsums.of[s];
                        if (j < 0) continue;
                        const GBLanes& L = P.lanes[s];
                        x.v[j] = static_cast<std::remove_reference_t<decltype(x.v[j])>>(
                            g.kinds[s] == GBKind::AvgI ? L.i128[e] : static_cast<__int128>(L.i64[e]));
                        x.nulls[j] = static_cast<N>(P.grows[e] - L.valid[e]);
                    }
                }
            }
        }
        GBKeep<E> keep = counts_kept<E>();
        if constexpr (kSums) {
            // Cut to the groups that can still lead the ORDER BY, whichever aggregate it is.
            auto run = [&](auto&& rank, int j) {
                using R = std::remove_cvref_t<decltype(rank(win[0]))>;
                const size_t k = topk_k;
                const bool cut = k > 0 && !topk_keys.empty(), ties = topk_ties || topk_keys.size() > 1;
                std::vector<E>& rows = keep.rows;
                std::vector<E> nulls;                // a NULL's place is topk_select's to decide
                size_t trim_at = k * 2 + 4096;
                bool barred = false;
                R bar{};
                auto trim = [&] {
                    if (!cut || rows.size() <= k) return;
                    std::nth_element(rows.begin(), rows.begin() + static_cast<std::ptrdiff_t>(k - 1), rows.end(),
                                     [&](const E& a, const E& b) { return rank(a) > rank(b); });
                    bar = rank(rows[k - 1]);
                    barred = true;
                    if (ties) std::erase_if(rows, [&](const E& e) { return rank(e) < bar; });
                    else rows.resize(k);
                    trim_at = std::max(trim_at, rows.size() * 2);
                };
                gb_sum_refs<E>(sums_sp, win, sc, [&](const E* t, size_t slots) {
                    const bool have = barred, tie = ties;
                    const R at_least = bar;
                    const int col = j;
                    for (size_t i = 0; i < slots; ++i) {
                        if (t[i].n == 0) continue;
                        if (col >= 0 && t[i].nulls[col] == t[i].n) { nulls.push_back(t[i]); continue; }
                        if (have) { const R r = rank(t[i]); if (tie ? r < at_least : r <= at_least) continue; }
                        rows.push_back(t[i]);
                    }
                    if (cut && rows.size() >= trim_at) trim();
                });
                trim();
                rows.insert(rows.end(), nulls.begin(), nulls.end());
                keep.cut = false;                    // done here
            };
            const size_t lead = topk_k > 0 && !topk_keys.empty() ? topk_keys[0].col_idx : 0;
            const int j = g.wsums.of[lead];
            const int64_t sign = topk_k > 0 && !topk_keys.empty() && topk_keys[0].ascending ? -1 : 1;
            using V = std::conditional_t<sizeof(N) == 4, int64_t, __int128>;
            if (j < 0) run([sign](const E& e) { return sign * static_cast<int64_t>(e.n); }, -1);
            else if (g.kinds[lead] == GBKind::AvgI)  // exactly the double emitted
                run([sign, j](const E& e) {
                    return static_cast<double>(sign) * (static_cast<double>(static_cast<__int128>(e.v[j]))
                                                        / static_cast<double>(e.n - e.nulls[j]));
                }, j);
            else run([sign, j](const E& e) { return static_cast<V>(sign * static_cast<V>(e.v[j])); }, j);
        } else {
            if (!win.empty()) sp.emplace_back(win.data(), win.size());
            gb_sum_counts(sp, sc, [&](const E* t, size_t slots, size_t) { keep.add(t, slots); }, kGBWideLeafIds);
        }
        keep.trim();                                 // before any key value is read
        g.wpacked[p].clear();
        GBPartition merged;
        ready_partition(g, merged);
        merged.hint_rows(keep.rows.size());
        std::vector<std::pair<uint32_t, uint32_t>> at;   // (source, row); windows follow the kept
        at.reserve(keep.rows.size());
        const uint32_t NK = static_cast<uint32_t>(g.kept.size());
        for (const E& e : keep.rows) {
            merged.hashes.push_back(K{e.lo, e.hi});
            merged.grows.push_back(static_cast<int64_t>(e.n));
            if (e.ref < R) {
                size_t i = g.kept_at[e.ref >> 16];
                while (g.kept[i].base + g.kept[i].rows <= e.ref) ++i;
                at.emplace_back(static_cast<uint32_t>(i), static_cast<uint32_t>(e.ref - g.kept[i].base));
            } else {
                const size_t i = static_cast<size_t>(std::upper_bound(wbase.begin(), wbase.end(), uint64_t(e.ref)) - wbase.begin()) - 1;
                at.emplace_back(NK + static_cast<uint32_t>(i), static_cast<uint32_t>(e.ref - wbase[i]));
            }
        }
        for (size_t j = 0; j < merged.keycols.size(); ++j)
            for (auto [src, row] : at) {
                if (src < NK) merged.keycols[j].append_row(g.kept[src].key(j), row, err, "");
                else merged.keycols[j].append_from(wins[src - NK].keycols[j], row, err);
                if (err.code != 0) return;
            }
        grow_lanes(g, merged);
        if constexpr (kSums) sums_to_lanes(g.wsums, g.kinds, merged, 0, keep.rows, err);
        if (err.code != 0) return;
        finish_and_emit(g, merged, nullptr, out_morsels, err);
    }

    // At a flush: whether the next window appends its COUNT(DISTINCT) pairs unprobed
    // (kGBCdAppendMinNew).
    void cd_append_decide(GroupByLocal& l) {
        for (size_t s = 0; s < l.cd_append.size(); ++s) {
            GBCdAppend& a = l.cd_append[s];
            if (a.left != 0) {
                --a.left;
            } else if (a.probes != 0) {
                size_t held = 0;
                for (const GBPartition& P : l.parts)
                    if (s < P.cd.size()) held += P.cd[s].size();
                if (static_cast<double>(held) >= kGBCdAppendMinNew * static_cast<double>(a.probes))
                    a.left = kGBCdAppendWindows;
            }
            a.probes = 0;
        }
    }

    // The flush trigger, plus the adaptive raw-mode decision it is the natural point
    // for: a flush is where the tables' size is compared to the rows that built them.
    // Groups only — COUNT(DISTINCT) pairs count toward the flush but say nothing
    // about how well the KEY probe deduplicates.
    void maybe_flush(GroupByGlobal& g, GroupByLocal& l, ErrCtx& err) {
        if (l.entries_total <= kGBFlushEntries) return;
        if constexpr (!kWide) {
            if (l.pack.eligible == 1 && !l.pack.settled
                    && static_cast<double>(l.entries_total)
                           >= kUCDAppendMinNew * static_cast<double>(l.pack.offered)) {
                flush_locals(g, l, err);
                l.rows_since_flush = 0;
                pack_start(l);
                return;
            }
            l.pack.offered = 0;
        } else {
            if (l.wp.eligible == 1 && !l.wp.settled
                    && static_cast<double>(l.entries_total)
                           >= kUCDAppendMinNew * static_cast<double>(l.pack.offered)) {
                flush_locals(g, l, err);
                l.rows_since_flush = 0;
                l.wp.on = l.wp.used = true;
                gb_stats.pack_switches.fetch_add(1, std::memory_order_relaxed);
                return;
            }
            l.pack.offered = 0;
        }

        if (!l.raw) {
            size_t groups = 0;
            for (size_t p = 0; p < kGBParts; ++p) groups += l.parts[p].size();
            if (static_cast<double>(groups) >
                    kGBRawSwitchRatio * static_cast<double>(l.rows_since_flush)) {
                l.raw = true;
                gb_stats.raw_switches.fetch_add(1, std::memory_order_relaxed);
            }
        }
        cd_append_decide(l);
        flush_locals(g, l, err);
        l.rows_since_flush = 0;
    }

    // Pass C (hash path) for one spec over one morsel: the per-kind update loops.
    // lanes_of(p) is partition p's lane set for this spec — GBFlatLanes (plain pointers)
    // when every partition's lanes are one segment, else GBLanes (segmented). The loops
    // are written once and instantiated for both; a member function with explicit
    // parameters, not a capturing lambda, so nothing in a row loop is reloaded through a
    // capture (BYREFCAP: -fno-strict-aliasing).
    // Pass C for SUM/AVG/COUNT(col) when the worker has few groups (l.few_n != 0):
    // each row adds into one of kGBFewLanes local copies of its group's cells, chosen
    // by row index, so consecutive rows of one group no longer chain through the same
    // memory cell; the copies fold into the lanes once per group per morsel. Integer
    // and decimal sums are exact either way; float sums change order (low bits only).
    // A SUM over INT64 checks overflow at the fold, on the morsel's exact partial.
    template <class RD, class LanesOf>
    bool pass_c_few(GroupByLocal& l, const MorselPtr& in, size_t s, GBKind kind,
                    uint32_t rows, LanesOf lanes_of, ErrCtx& err) {
        constexpr uint32_t R = kGBFewLanes;
        const uint32_t     G = l.few_n;
        const uint8_t*     gid = l.few_gid.data();
        const DrakenVector& v = in->columns[static_cast<size_t>(specs[s].col_idx)].view;
        const void*        vdata  = v.data;
        const uint32_t*    vsel   = v.selection;
        const uint8_t*     vvalid = v.validity;
        const bool         is_u64 = v.type == DRAKEN_UINT64;
        auto row_ok = [vvalid](uint32_t i) -> bool {
            return vvalid == nullptr || ((vvalid[i >> 3] >> (i & 7)) & 1u);
        };
        l.few_cnt.assign(static_cast<size_t>(G) * R, 0);
        uint32_t* cnt = l.few_cnt.data();
        auto folded_count = [cnt](uint32_t g) {
            uint32_t c = 0;
            for (uint32_t k = 0; k < R; ++k) c += cnt[g * R + k];
            return c;
        };
        if (kind == GBKind::SumF || kind == GBKind::AvgF) {
            l.few_f64.assign(static_cast<size_t>(G) * R, 0.0);
            double* acc = l.few_f64.data();
            for (uint32_t i = 0; i < rows; ++i) {
                if (!row_ok(i)) continue;
                int64_t bits = RD::at(vdata, vsel[i]);
                double d;
                std::memcpy(&d, &bits, sizeof(d));
                const uint32_t k = gid[i] * R + (i & (R - 1));
                acc[k] += d;
                cnt[k] += 1;
            }
            for (uint32_t g = 0; g < G; ++g) {
                const uint32_t c = folded_count(g);
                if (c == 0) continue;
                auto& L = lanes_of(l.few_p[g]);
                const uint32_t e = l.few_e[g];
                L.f64[e] += (acc[g * R] + acc[g * R + 1]) + (acc[g * R + 2] + acc[g * R + 3]);
                L.valid[e] += c;
            }
            return true;
        }
        if (kind == GBKind::Valid) {
            for (uint32_t i = 0; i < rows; ++i)
                if (row_ok(i)) cnt[gid[i] * R + (i & (R - 1))] += 1;
            for (uint32_t g = 0; g < G; ++g) {
                const uint32_t c = folded_count(g);
                if (c != 0) lanes_of(l.few_p[g]).valid[l.few_e[g]] += c;
            }
            return true;
        }
        // SumI / AvgI / SumD128 / AvgD128: exact int128 partials.
        l.few_i128.assign(static_cast<size_t>(G) * R, 0);
        __int128* acc = l.few_i128.data();
        const bool d128 = kind == GBKind::SumD128 || kind == GBKind::AvgD128;
        for (uint32_t i = 0; i < rows; ++i) {
            if (!row_ok(i)) continue;
            const uint32_t k = gid[i] * R + (i & (R - 1));
            if (d128) i128_sum_add(acc[k], agg2_read_i128(v, i));
            else acc[k] += agg2_raw_as_i128(RD::at(vdata, vsel[i]), is_u64);
            cnt[k] += 1;
        }
        for (uint32_t g = 0; g < G; ++g) {
            const uint32_t c = folded_count(g);
            if (c == 0) continue;   // its partition may have no lanes this morsel
            auto& L = lanes_of(l.few_p[g]);
            const uint32_t e = l.few_e[g];
            __int128 part = acc[g * R];
            if (d128) {
                for (uint32_t r = 1; r < R; ++r) i128_sum_add(part, acc[g * R + r]);
            } else {
                part = (acc[g * R] + acc[g * R + 1]) + (acc[g * R + 2] + acc[g * R + 3]);
            }
            if (kind == GBKind::SumI) {
                const __int128 t = static_cast<__int128>(L.i64[e]) + part;
                if (t > INT64_MAX || t < INT64_MIN) {
                    err.code = 1;
                    err.msg = "SUM overflow: exact integer sum exceeds INT64 "
                              "— fail loud, never a wrapped answer";
                    return false;
                }
                L.i64[e] = static_cast<int64_t>(t);
            } else if (d128) {
                i128_sum_add(L.i128[e], part);
            } else {
                L.i128[e] += part;
            }
            L.valid[e] += c;
        }
        return true;
    }

    template <class RD, class LanesOf>
    bool pass_c_spec(GroupByLocal& l, const MorselPtr& in, size_t s, GBKind kind,
                     uint32_t rows, LanesOf lanes_of, ErrCtx& err) {
        if (l.few_n != 0
                && (kind == GBKind::Valid || kind == GBKind::SumI || kind == GBKind::AvgI
                    || kind == GBKind::SumF || kind == GBKind::AvgF
                    || kind == GBKind::SumD128 || kind == GBKind::AvgD128))
            return pass_c_few<RD>(l, in, s, kind, rows, lanes_of, err);
        using LT = std::remove_reference_t<decltype(lanes_of(size_t{0}))>;
        const DrakenVector& v = in->columns[static_cast<size_t>(specs[s].col_idx)].view;
        const bool         want_max = specs[s].fn == AggFn::Max;
        const DrakenType   vtype  = v.type;
        const void*        vdata  = v.data;
        const uint32_t*    vsel   = v.selection;
        const uint8_t*     vvalid = v.validity;   // nullptr ⟹ all rows valid
        const bool         is_f   = l.meta[s].is_float;
        const bool         is_u64 = vtype == DRAKEN_UINT64;
        const K*           mkh    = l.mk_hash.data();
        const uint32_t*    mke    = l.mk_ent.data();
        auto row_ok = [vvalid](uint32_t i) -> bool {
            return vvalid == nullptr || ((vvalid[i >> 3] >> (i & 7)) & 1u);
        };
        switch (kind) {
            case GBKind::Valid:
            case GBKind::SumI:
            case GBKind::AvgI:
            case GBKind::SumF:
            case GBKind::AvgF: {
                if (!gb_apply_row_kind_rd<RD>(kind, want_max, is_f, v, rows,
                                       [lanes_of, mkh, mke](uint32_t i) {
                                           return GBRowRef<LT>{&lanes_of(gb_part(mkh[i])), mke[i]};
                                       },
                                       err))
                    return false;
                break;
            }
            case GBKind::Stddev:
            case GBKind::StddevSamp:
            case GBKind::VarPop:
            case GBKind::VarSamp:
                // Same shifted Σ(x-K)/Σ(x-K)²/count accumulation for all four —
                // only emit_lane_column's finalize formula differs.
                for (uint32_t i = 0; i < rows; ++i) {
                    if (!row_ok(i)) continue;
                    auto& L = lanes_of(gb_part(mkh[i]));
                    uint32_t e = l.mk_ent[i];
                    double d = agg2_raw_as_double(
                        RD::at(vdata, vsel[i]), is_f, is_u64);
                    if (L.valid[e] == 0) L.f64k[e] = d;
                    d -= L.f64k[e];
                    L.f64[e] += d;
                    L.f64sq[e] += d * d;
                    L.valid[e] += 1;
                }
                break;
            case GBKind::Corr: {
                const DrakenVector& v2 =
                    in->columns[static_cast<size_t>(specs[s].col_idx2)].view;
                const DrakenType vtype2 = v2.type;
                const void*      vdata2 = v2.data;
                const uint32_t*  vsel2  = v2.selection;
                const uint8_t*   vvalid2 = v2.validity;
                const bool       is_f2  = l.meta[s].is_float2;
                const bool       is_u2  = vtype2 == DRAKEN_UINT64;
                gb_with_raw_reader(vtype2, is_f2, [&](auto ry) {
                    gb_corr_rows<RD, decltype(ry)>(lanes_of, rows, mkh, mke,
                                                    vdata, vsel, vvalid, is_f, is_u64,
                                                    vdata2, vsel2, vvalid2, is_f2, is_u2);
                    return true;
                });
                break;
            }
            case GBKind::Quantile:
                for (uint32_t i = 0; i < rows; ++i) {
                    if (!row_ok(i)) continue;
                    auto& L = lanes_of(gb_part(mkh[i]));
                    uint32_t e = l.mk_ent[i];
                    double d = agg2_raw_as_double(
                        RD::at(vdata, vsel[i]), is_f, is_u64);
                    if (!L.quantile[e].append(d)) {
                        err.code = 1;
                        err.msg = kQuantileCapExceededMsg;
                        return false;
                    }
                }
                break;
            case GBKind::QuantileShared:
                break;   // the owner spec buffers these values (AggSpec2::quantile_owner)
            case GBKind::SumD128:
            case GBKind::AvgD128:
                for (uint32_t i = 0; i < rows; ++i) {
                    if (!row_ok(i)) continue;
                    auto& L = lanes_of(gb_part(mkh[i]));
                    uint32_t e = l.mk_ent[i];
                    i128_sum_add(L.i128[e], agg2_read_i128(v, i));
                    L.valid[e] += 1;
                }
                break;
            case GBKind::MinMaxPartner:
                break;   // the owner spec's record carries both extremes
            case GBKind::MinMaxNum:
            case GBKind::MinMaxPair: {
                if (!gb_apply_row_kind_rd<RD>(kind, want_max, is_f, v, rows,
                                       [lanes_of, mkh, mke](uint32_t i) {
                                           return GBRowRef<LT>{&lanes_of(gb_part(mkh[i])), mke[i]};
                                       },
                                       err))
                    return false;
                break;
            }
            case GBKind::MinMaxD128:
                for (uint32_t i = 0; i < rows; ++i) {
                    if (!row_ok(i)) continue;
                    auto& L = lanes_of(gb_part(mkh[i]));
                    uint32_t e = l.mk_ent[i];
                    __int128 r = agg2_read_i128(v, i);
                    if (L.valid[e] == 0
                            || (want_max ? r > L.i128[e] : r < L.i128[e]))
                        L.i128[e] = r;
                    L.valid[e] += 1;
                }
                break;
            case GBKind::ApproxCountDistinct: {
                // A HyperLogLog++ sketch instead of an exact dedup set.
                // NULLs excluded (sort_row_valid skip), matching CountDistinct.
                if (!approx_distinct_hashes(in, static_cast<size_t>(specs[s].col_idx),
                                            l.cd_vhash, err))
                    return false;
                for (uint32_t i = 0; i < rows; ++i) {
                    if (!row_ok(i)) continue;
                    auto& L = lanes_of(gb_part(mkh[i]));
                    L.hll[l.mk_ent[i]].add_hash(hll_avalanche(l.cd_vhash[i]));
                }
                break;
            }
            case GBKind::ApproxPercentile:
                for (uint32_t i = 0; i < rows; ++i) {
                    if (!row_ok(i)) continue;
                    auto& L = lanes_of(gb_part(mkh[i]));
                    uint32_t e = l.mk_ent[i];
                    double d = agg2_raw_as_double(
                        RD::at(vdata, vsel[i]), is_f, is_u64);
                    td_add(L.td[e].h, d, 1);
                }
                break;
            case GBKind::CountDistinct: {
                // Draken hashes the operand value per row; dedup (group,
                // value_hash) per group by 64-bit hash identity. COUNT(DISTINCT
                // col) ignores NULLs (sort_row_valid skip), matching SQL.
                // value_wide (E39): the value ids are 128-bit.
                std::vector<size_t> vcol{static_cast<size_t>(specs[s].col_idx)};
                auto dedup = [&](auto& vid) -> bool {
                    using Id = typename std::remove_reference_t<decltype(vid)>::value_type;
                    if (!compute_key_ids(in, vcol, vid, err)) return false;
                    // A row repeating the previous row's (partition, group, value hash) is
                    // already recorded: skip it (clustered data repeats).
                    GBCdAppend& a = l.cd_append[s];
                    auto each_pair = [&](auto&& record) {
                        size_t nkept = 0;
                        if (!std::is_integral_v<Id> || a.branch) {
                            size_t prev_p = SIZE_MAX;
                            uint32_t prev_e = 0;
                            Id prev_h{};
                            for (uint32_t i = 0; i < rows; ++i) {
                                if (!row_ok(i)) continue;
                                const size_t pi = gb_part(mkh[i]);
                                const uint32_t e = mke[i];
                                const Id h = vid[i];
                                if (pi == prev_p && e == prev_e && h == prev_h) continue;
                                prev_p = pi;
                                prev_e = e;
                                prev_h = h;
                                ++nkept;
                                record(pi, e, h);
                            }
                        } else if (rows != 0) {
                            l.cd_rows.resize(rows);
                            uint32_t* kept = l.cd_rows.data();
                            auto list_kept = [&](auto&& valid_at) {
                                // A NULL row's hash is not a value: the row after one is
                                // never a repeat.
                                bool prev_ok = valid_at(0);
                                kept[0] = 0;
                                nkept = prev_ok;
                                for (uint32_t i = 1; i < rows; ++i) {
                                    const bool ok = valid_at(i);
                                    const bool same = (mke[i] == mke[i - 1])
                                                    & (gb_part(mkh[i]) == gb_part(mkh[i - 1]))
                                                    & (vid[i] == vid[i - 1]);
                                    kept[nkept] = i;
                                    nkept += ok & !(prev_ok & same);
                                    prev_ok = ok;
                                }
                            };
                            if (vvalid == nullptr) list_kept([](uint32_t) { return true; });
                            else list_kept(row_ok);
                            for (size_t k = 0; k < nkept; ++k) {
                                const uint32_t i = kept[k];
                                record(gb_part(mkh[i]), mke[i], vid[i]);
                            }
                        }
                        a.branch = static_cast<double>(nkept)
                                   > kGBCdBranchMinKept * static_cast<double>(rows);
                    };
                    if (a.left != 0) {
                        each_pair([&](size_t pi, uint32_t e, const Id& h) {
                            l.parts[pi].cd[s].append(e, h);
                        });
                        return true;
                    }
                    uint64_t probes = 0;
                    each_pair([&](size_t pi, uint32_t e, const Id& h) {
                        ++probes;
                        if (l.parts[pi].cd[s].insert(e, h))
                            lanes_of(pi).valid[e] += 1;
                    });
                    a.probes += probes;
                    return true;
                };
                if (!(specs[s].value_wide ? dedup(l.cd_vid) : dedup(l.cd_vhash)))
                    return false;
                break;
            }
            case GBKind::MinMaxStr: {
                // A slot's payload always has 8 readable bytes (12 inline in the
                // 16-byte slot, > 12 in the arena), so it is its own gbs_cmp head.
                const DrakenStringArena* sa = string_arena_of(v);
                for (uint32_t i = 0; i < rows; ++i) {
                    if (!row_ok(i)) continue;
                    auto& L = lanes_of(gb_part(mkh[i]));
                    const uint32_t e = mke[i];
                    const DrakenStringSlot* slot = &sa->slots[v.selection[i]];
                    const uint8_t* p = str_data(slot, sa->arena);
                    const uint32_t len = str_length(slot);
                    GBStrExt& cur = L.sext[e];
                    if (L.valid[e] == 0
                            || (want_max ? gbs_cmp(p, p, len, cur) > 0
                                         : gbs_cmp(p, p, len, cur) < 0))
                        gbs_set(cur, gb_sbytes(L), p, len);
                    L.valid[e] += 1;
                }
                break;
            }
            case GBKind::ArrayAgg: {
                // NO sort_row_valid() skip — NULLs are elements of the list.
                // DISTINCT/ORDER BY/LIMIT are NOT applied here: this worker
                // holds an arbitrary row subset, so they must wait for the
                // merged list at finalize.
                const AAStore st = aa_store_of(l.meta[s].type);
                const DrakenStringArena* sa =
                    (st == AAStore::Str) ? string_arena_of(v) : nullptr;
                for (uint32_t i = 0; i < rows; ++i) {
                    GBArrayAggState& A =
                        lanes_of(gb_part(mkh[i])).aa[mke[i]];
                    bool nul = !sort_row_valid(v, i);
                    if (st == AAStore::Str) {
                        const char* p = nullptr;
                        uint32_t len = 0;
                        if (!nul) {
                            const DrakenStringSlot* slot = &sa->slots[v.selection[i]];
                            p = reinterpret_cast<const char*>(
                                str_data(slot, sa->arena));
                            len = str_length(slot);
                        }
                        A.push(st, nul, 0, 0, p, len);
                    } else if (st == AAStore::I128) {
                        A.push(st, nul, 0, nul ? 0 : agg2_read_i128(v, i),
                               nullptr, 0);
                    } else {
                        A.push(st, nul, nul ? 0 : RD::at(vdata, vsel[i]), 0,
                               nullptr, 0);
                    }
                }
                break;
            }
            case GBKind::CidrAgg: {
                // NULLs ARE skipped here, unlike ARRAY_AGG one case up. A NULL
                // is not an address, so it is not a member of the set; a list
                // keeps NULL because it has a slot to keep it in, a set does
                // not. The operand is validated UINT32+IPV4, so the raw read
                // is never a float and the value IS the address (octet A in
                // bits 31..24 — see draken/core/ipv4.h).
                for (uint32_t i = 0; i < rows; ++i) {
                    if (!sort_row_valid(v, i)) continue;
                    opteryx::roaring32::Roaring32& R =
                        lanes_of(gb_part(mkh[i])).cidr[mke[i]];
                    // Return ignored deliberately: a refusal latches
                    // R.overflowed, which emit_cidr_lane_column raises on.
                    // Checking per row would branch the hot loop to reach the
                    // same outcome one morsel earlier.
                    (void)R.add(static_cast<uint32_t>(
                        RD::at(vdata, vsel[i])));
                }
                break;
            }
            case GBKind::Rows:
                break;
        }
        return true;
    }

    SinkResult sink(const MorselPtr& in, GlobalSinkState& gs, LocalSinkState& ls,
                    ErrCtx& err) override {
        if (empty_total && in->num_rows() != 0 && !saw_rows.load(std::memory_order_relaxed))
            saw_rows.store(true, std::memory_order_relaxed);
        auto& l = static_cast<GroupByLocal&>(ls);
        if (in->num_rows() == 0) return SinkResult::CONTINUE;
        if (!l.init) {
            if (!capture(l, in, err)) return SinkResult::CONTINUE;
            l.init = true;
        }
        uint32_t rows = in->num_rows();
        size_t nspecs = specs.size();
        gb_stats.calls.fetch_add(1, std::memory_order_relaxed);
        l.rows_since_flush += rows;
        l.rows_total += rows;
        auto& g_ = static_cast<GroupByGlobal&>(gs);

        // DIRECT ARRAY: no hash, no probe — see gb_da_key_pass. A morsel outside this
        // worker's layout spills the slot state into the partitions and is hashed
        // below, as is every later morsel of this worker.
        if (l.da_mode == 0) da_arm(l, in);
        if (l.da_mode == 1) {
            if (da_sink(l, in, err)) return SinkResult::CONTINUE;
            if (err.code != 0) return SinkResult::CONTINUE;
            gb_stats.da_fallbacks.fetch_add(1, std::memory_order_relaxed);
            da_spill(g_, l, err);
            if (err.code != 0) return SinkResult::CONTINUE;
        }

        // Pass A: draken owns the key hash for the whole morsel (cxx_hash_c is
        // shape-preserving for a single key — it hashes each distinct value once).
        // H20 (2026-08-14): probe once per DISTINCT key, not once per row.
        //
        // For a single key cxx_hash_c is shape-preserving — it returns
        // `data_length` distinct hashes addressed by per-row codes. The dense
        // path below then gathers `out[i] = khashes[codes[i]]` and probes every
        // row, rediscovering groups draken had already separated. On a 65,536-row
        // morsel of RegionID that is ~2-5k distinct hashes turned into 65,536
        // probes; on URL it is ~13.7k turned into 65,536.
        //
        // Compressed path: probe each distinct hash ONCE into (partition, gid),
        // then every row is two small-array lookups indexed by its code. The side
        // arrays are data_length entries, so they stay cache-resident exactly when
        // the win is available. Rows never touch mk_hash/mk_ent at all.
        //
        // Gated: single key only (multi-key hashing is dense per-row by contract),
        // must actually be compressed, and must clear a compression ratio so we
        // never pay the side-array setup for a near-unique column (UserID at ~50k
        // distinct per 65k-row morsel correctly falls through to the dense path).
        // OPTERYX_GB_DICT=0 disables, for A/B from one binary.
        static const bool gb_dict_on = []() {
            const char* v = getenv("OPTERYX_GB_DICT");
            return !(v != nullptr && v[0] == '0' && v[1] == '\0');
        }();
        // 32,768 for string keys, 16,384 for integer keys: past 16,384 a string key gained
        // 5-8% and an integer key, cheap to probe per row, lost 6-7% (Mac, 2026-12-27).
        static constexpr uint32_t kGBDictMaxDistinct = kWide ? 1u << 15 : 1u << 14;
        static const uint32_t kGBDictMinRatio = 2;            // distinct*2 <= rows

        // The dict path itself is kind-agnostic (probe once per distinct value). What
        // differs is pass C: all-COUNT(*) and the row kinds (row_kinds_only) run
        // through the codes; every other shape fills mk_hash/mk_ent from the codes
        // and runs the generic pass C.
        bool gb_rows_only = l.has_rows;
        for (size_t s = 0; s < nspecs && gb_rows_only; ++s)
            if (l.kinds[s] != GBKind::Rows) gb_rows_only = false;

        // R9 tickets CAS a 64-bit hash into a shared table; a KeyId128 has no such slot.
        // shortcut: K128 GROUP BY never takes ticket mode; upgrade with a 16-byte CAS slot
        // if a K128 workload shows tickets' win.
        if constexpr (kWide) l.ticket_mode = -1;
        else if (l.ticket_mode == 0) ticket_decide(g_, l);
        if constexpr (!kWide) {
            if (l.pack.eligible < 0) {
                l.pack.eligible = pack_eligible(l) ? 1 : 0;
                if (l.pack.eligible == 1 && l.raw) pack_start(l);   // the plan expects new keys
            }
            if (l.pack.on && l.ticket_mode != 1) {
                pack_sink(g_, l, in, rows, err);
                return SinkResult::CONTINUE;
            }
        } else {
            if (l.wp.eligible < 0) {
                l.wp.eligible = wide_eligible(l) ? 1 : 0;
                if (l.wp.eligible == 1 && l.raw) l.wp.on = l.wp.used = true;
            }
            if (l.wp.on) {
                if (wide_sink(g_, l, in, rows, err) || err.code != 0) return SinkResult::CONTINUE;
            }
        }
        ShapedKeyIdOf<K> skh;
        bool dict_path = false;
        // A K128 key has a dictionary shape only as one compressed string column; any
        // other K128 key is one id per row, written straight into mk_hash below.
        bool shapeable = true;
        if constexpr (kWide) {
            if (key_idx.size() == 1) {
                const DrakenVector& kv = in->columns[key_idx[0]].view;
                shapeable = draken_is_string_family(kv.type) && draken_is_compressed(&kv);
            }
        }
        if (gb_dict_on && key_idx.size() == 1 && l.ticket_mode != 1 && shapeable) {
            GROUPBY_TEL_START(_gbA_t0);
            if (!compute_key_ids_shaped(in, key_idx, skh, err))
                return SinkResult::CONTINUE;
            GROUPBY_TEL_ACCUM(gb_stats.hash_ns, _gbA_t0);
            dict_path = skh.compressed() && skh.data_length <= kGBDictMaxDistinct &&
                        static_cast<uint64_t>(skh.data_length) * kGBDictMinRatio <=
                            static_cast<uint64_t>(rows);
            if (!dict_path) {
                // Not worth it: densify from the vector we already have rather
                // than hashing a second time.
                l.mk_hash.resize(rows);
                for (uint32_t i = 0; i < rows; ++i)
                    l.mk_hash[i] = skh.hashes[skh.codes[i]];
                cxx_morsel_delete(skh.owner);
                skh.owner = nullptr;
            }
        } else {
            GROUPBY_TEL_START(_gbA_t0);
            if (!compute_key_ids(in, key_idx, l.mk_hash, err, key_pack))
                return SinkResult::CONTINUE;
            GROUPBY_TEL_ACCUM(gb_stats.hash_ns, _gbA_t0);
        }

        if (dict_path) {
            struct HmGuard {
                CxxMorsel* m;
                ~HmGuard() { if (m != nullptr) cxx_morsel_delete(m); }
            } _hm_guard{skh.owner};

            const uint32_t D = skh.data_length;
            l.pack.offered += D;
            GROUPBY_TEL_START(_gbB_t0);
            // First occurrence of each code — the representative row whose key
            // VALUES a new group stores. Same representative the dense path would
            // have picked (the first row that created the group).
            l.dict_rep.assign(D, UINT32_MAX);
            // COUNT(*) through the codes: count each code once per morsel, then add the
            // count to its group once (pass C below) instead of one table add per row.
            // Four interleaved lanes so a run of one code does not serialise on one counter.
            // A string MIN/MAX whose operand carries the key's own codes: one code is one
            // value in one group, so pass C folds it once per code, not once per row.
            l.str_fold.assign(nspecs, 0);
            bool any_fold = false;
            for (size_t s = 0; s < nspecs; ++s) {
                if (l.kinds[s] != GBKind::MinMaxStr) continue;
                const DrakenVector& ov = in->columns[static_cast<size_t>(specs[s].col_idx)].view;
                if (ov.validity != nullptr
                        || (ov.selection != skh.codes
                            && std::memcmp(ov.selection, skh.codes, size_t(rows) * sizeof(uint32_t)) != 0))
                    continue;
                l.str_fold[s] = 1;
                any_fold = true;
            }
            const bool use_cnt = any_fold || gb_rows_only
                                 || (l.has_rows && l.row_kinds_only && l.codepass_on);
            if (use_cnt) {
                l.dict_cnt.assign(static_cast<size_t>(D) * 4, 0);
                uint32_t* h0 = l.dict_cnt.data();
                uint32_t* h1 = h0 + D;
                uint32_t* h2 = h1 + D;
                uint32_t* h3 = h2 + D;
                const uint32_t* codes = skh.codes;
                uint32_t i = 0;
                for (; i + 4 <= rows; i += 4) {
                    ++h0[codes[i]];
                    ++h1[codes[i + 1]];
                    ++h2[codes[i + 2]];
                    ++h3[codes[i + 3]];
                }
                for (; i < rows; ++i) ++h0[codes[i]];
                uint32_t used = 0;
                for (uint32_t d = 0; d < D; ++d) {
                    h0[d] += h1[d] + h2[d] + h3[d];
                    used += h0[d] != 0;
                }
                // First occurrence of each used code; stops once every used code has one.
                for (uint32_t r = 0; used != 0; ++r) {
                    const uint32_t c = codes[r];
                    if (l.dict_rep[c] == UINT32_MAX) {
                        l.dict_rep[c] = r;
                        --used;
                    }
                }
            } else {
                for (uint32_t i = 0; i < rows; ++i) {
                    const uint32_t c = skh.codes[i];
                    if (l.dict_rep[c] == UINT32_MAX) l.dict_rep[c] = i;
                }
            }
            // One probe per distinct value.
            l.dict_part.resize(D);
            l.dict_gid.resize(D);
            for (uint32_t d = 0; d < D; ++d) {
                if (l.dict_rep[d] == UINT32_MAX) continue;  // code never used
                const K h = skh.hashes[d];
                const uint8_t pi = static_cast<uint8_t>(gb_part(h));
                GBPartition& P = l.parts[pi];
                int64_t gid = static_cast<int64_t>(P.hashes.size());
                // Raw mode: each distinct code of this morsel is its own new group —
                // the morsel-level dedup the codes give survives, the table probe goes.
                const bool is_new =
                    l.raw || P.find_or_insert_group(h, gid, gid, gb_stats);
                if (is_new) {
                    P.hashes.push_back(h);
                    GB_R4_FEED(l, h);
                    for (size_t j = 0; j < store_col_idx.size(); ++j) {
                        P.keycols[j].append_row(in->columns[store_col_idx[j]].view,
                                                l.dict_rep[d], err, "GROUP BY key value");
                        if (err.code != 0) return SinkResult::CONTINUE;
                    }
                }
                l.dict_part[d] = pi;
                l.dict_gid[d] = static_cast<uint32_t>(gid);
            }
            for (size_t p = 0; p < kGBParts; ++p) {
                GBPartition& P = l.parts[p];
                if (P.hashes.empty()) continue;
                size_t nn = P.size();
                if (l.has_rows) P.grows.resize(nn);
                P.ensure_lanes(nspecs);
                if (P.cd.size() != nspecs) init_cd(l, p, nspecs);
                for (size_t s = 0; s < nspecs; ++s)
                    gb_lanes_resize(P.lanes[s], l.kinds[s], nn);
            }
            GROUPBY_TEL_ACCUM(gb_stats.probe_ns, _gbB_t0);

            if (gb_rows_only) {
                // Pass C, dict form: one add per used code from the histogram. No
                // mk_hash gather and no mk_ent write anywhere in this path.
                GROUPBY_TEL_START(_gbC_t0);
                for (uint32_t d = 0; d < D; ++d)
                    if (l.dict_cnt[d] != 0)
                        l.parts[l.dict_part[d]].grows[l.dict_gid[d]] += l.dict_cnt[d];
                GROUPBY_TEL_ACCUM(gb_stats.apply_ns, _gbC_t0);
                l.entries_total = 0;
                for (size_t p = 0; p < kGBParts; ++p) l.entries_total += l.parts[p].size();
                maybe_flush(static_cast<GroupByGlobal&>(gs), l, err);
                return SinkResult::CONTINUE;
            }
            if (l.row_kinds_only && l.codepass_on) {
                // Pass C through the codes for COUNT/SUM/AVG/numeric MIN/MAX: each row
                // resolves (partition, group) from dict_part/dict_gid by its code —
                // no mk_hash/mk_ent fill, no per-row gb_part.
                GROUPBY_TEL_START(_gbC_t0);
                const uint32_t* codes = skh.codes;
                const uint8_t* dpart = l.dict_part.data();
                const uint32_t* dgid = l.dict_gid.data();
                if (l.has_rows) {
                    for (uint32_t d = 0; d < D; ++d)
                        if (l.dict_cnt[d] != 0) l.parts[dpart[d]].grows[dgid[d]] += l.dict_cnt[d];
                }
                for (size_t s = 0; s < nspecs; ++s) {
                    const GBKind kind = l.kinds[s];
                    if (kind == GBKind::Rows) continue;
                    GBLanes* lp[kGBParts];
                    for (size_t p = 0; p < kGBParts; ++p)
                        lp[p] = (l.parts[p].lanes.size() == nspecs) ? &l.parts[p].lanes[s]
                                                                    : nullptr;
                    // Plain pointers when every partition's lanes are one segment.
                    GBFlatLanes fl[kGBParts];
                    bool flat = true;
                    for (size_t p = 0; p < kGBParts && flat; ++p)
                        if (lp[p] != nullptr)
                            flat = gb_flat_lanes(*lp[p], l.parts[p].size(), fl[p]);
                    const DrakenVector& cv =
                        in->columns[static_cast<size_t>(specs[s].col_idx)].view;
                    const bool want_max = specs[s].fn == AggFn::Max;
                    const bool ok = flat
                        ? gb_apply_row_kind(kind, want_max, l.meta[s].is_float, cv, rows,
                              [fp = &fl[0], codes, dpart, dgid](uint32_t i) {
                                  const uint32_t c = codes[i];
                                  return GBRowRef<GBFlatLanes>{fp + dpart[c], dgid[c]};
                              }, err)
                        : gb_apply_row_kind(kind, want_max, l.meta[s].is_float, cv, rows,
                              [lpp = &lp[0], codes, dpart, dgid](uint32_t i) {
                                  const uint32_t c = codes[i];
                                  return GBRowLane{lpp[dpart[c]], dgid[c]};
                              }, err);
                    if (!ok) return SinkResult::CONTINUE;
                }
                GROUPBY_TEL_ACCUM(gb_stats.apply_ns, _gbC_t0);
                gb_stats.dict_codepass.fetch_add(1, std::memory_order_relaxed);
                l.entries_total = 0;
                for (size_t p = 0; p < kGBParts; ++p) l.entries_total += l.parts[p].size();
                maybe_flush(static_cast<GroupByGlobal&>(gs), l, err);
                return SinkResult::CONTINUE;
            }
            // Other spec kinds (SUM/AVG/MIN/MAX/CountDistinct) each have their own
            // per-row loop below that indexes mk_hash/mk_ent, so fill those from the
            // code arrays and let the generic pass C run unchanged. The expensive
            // part — the PROBES — has already been done once per DISTINCT value;
            // this fill is two sequential array reads and two writes per row, which
            // the hardware prefetcher covers. This is what lets a single-key
            // `SELECT k, sum(v) ... GROUP BY k` use the per-distinct path: every
            // H2O group-by is that shape, and half of TPC-H's single-key ones are.
            l.mk_hash.resize(rows);
            l.mk_ent.resize(rows);
            for (uint32_t i = 0; i < rows; ++i) {
                const uint32_t c = skh.codes[i];
                l.mk_hash[i] = skh.hashes[c];
                l.mk_ent[i] = l.dict_gid[c];
            }
        }

        if constexpr (!kWide) if (l.ticket_mode == 1) {
            // R9: tickets instead of partitions. Returns false (mode now -1) when the
            // shared table filled mid-morsel: nothing of this morsel was recorded, so
            // it continues on the partitioned path below with the same hashes.
            if (ticket_sink(g_, l, in, rows, err)) return SinkResult::CONTINUE;
            if (err.code != 0) return SinkResult::CONTINUE;
        }
        // Pass B: find-or-insert each row's group into its partition (partition =
        // gb_part(hash); group id from CarcharIndex, equality by 64-bit hash
        // identity). A NEW group appends the key VALUES nothing above has finished
        // with (this representative row) to the partition's per-column key store —
        // NULL keys collapse to one group via the NULL_HASH sentinel, exactly as SQL
        // GROUP BY requires. A hash-only key stores nothing: it separated the groups
        // in pass A and its purpose is spent.
        GROUPBY_TEL_START(_gbB_t0);
        if (!dict_path) {
        l.mk_ent.resize(rows);

        // ⛔ TESTED AND REJECTED 2026-08-14 — slicing passes B+C.
        // Rationale was sound: morsels cap at 65,536 rows, so the inter-pass scratch
        // (mk_hash 512 KB + mk_ent 256 KB = 768 KB) is 3x the i5-8500's 256 KB
        // per-core L2, written in A, read in B, written in B, both read again in C.
        // Slicing to 2k/8k/16k would have kept it resident.
        // MEASURED: flat on ARM; on x86, flat at 9k groups and ~2% SLOWER at 17.6M
        // and 18.3M, at every slice size, 3 interleaved rounds.
        // WHY IT DOES NOTHING: the scratch is streamed STRICTLY SEQUENTIALLY in all
        // three passes, and hardware prefetch covers that regardless of L2 size — it
        // costs bandwidth, not stalls. The real cost is the probe's RANDOM DEPENDENT
        // chain (control_[slot] -> tag -> hashes_[candidate] -> payload_refs_[slot]),
        // which slicing cannot shorten. Same reason software prefetch failed here.
        // Shorten the chain instead: pack hashes_ and payload_refs_ into one array.
        // ⛔ Compute-path software prefetch stays OUT of this loop. The ban
        // (architect, 2026-07-02) rested on Apple Silicon measurements; it was
        // re-tested HERE on x86 (2026-08-14) in case aggressive Apple hardware
        // prefetchers had been masking a real effect. They were not. x86, 3
        // interleaved rounds, prefetching the control line 8/16 rows ahead
        // (optionally also the hashes_ line):
        //   RegionID  9k groups (L2-resident): 0.570 -> 0.615  = 8% SLOWER
        //   SearchPhrase 6M                  : 1.898 -> 1.898  = flat
        //   UserID   17.6M                   : 1.979 -> 1.923  = 2.8%, ranges barely separate
        //   URL      18.3M                   : 9.564 -> 9.506  = noise
        // Net negative across a mixed workload: the cache-resident regression is
        // large and reproducible, the high-cardinality gain marginal. The ban now
        // holds on BOTH architectures. Restructure the passes instead.
        if (l.raw) {
            // ADAPTIVE RAW MODE: no probe — each RUN of one hash is a new group of its
            // partition (a row repeating the previous row's hash is that row's group, as in
            // the probing loop below). The finalize (radix) merge groups them; see
            // kGBRawSwitchRatio.
            K prev_h{};
            uint32_t prev_gid = 0;
            bool have_prev = false;
            for (uint32_t i = 0; i < rows; ++i) {
                const K h = l.mk_hash[i];
                if (have_prev && h == prev_h) {
                    l.mk_ent[i] = prev_gid;
                    continue;
                }
                GBPartition& P = l.parts[gb_part(h)];
                const int64_t gid = static_cast<int64_t>(P.hashes.size());
                P.hashes.push_back(h);
                for (size_t j = 0; j < store_col_idx.size(); ++j) {
                    P.keycols[j].append_row(in->columns[store_col_idx[j]].view, i, err,
                                            "GROUP BY key value");
                    if (err.code != 0) return SinkResult::CONTINUE;
                }
                l.mk_ent[i] = static_cast<uint32_t>(gid);
                prev_h = h;
                prev_gid = static_cast<uint32_t>(gid);
                have_prev = true;
            }
        } else {
        // A row whose hash equals the previous row's is that row's group (groups are
        // identified by hash): reuse its id and skip the probe (clustered data repeats).
        K prev_h{};
        uint32_t prev_gid = 0;
        bool have_prev = false;
        size_t probes = 0;   // counted on the probe path, so the skip path stays bare
        for (uint32_t i = 0; i < rows; ++i) {
            const K h = l.mk_hash[i];
            if (have_prev && h == prev_h) {
                l.mk_ent[i] = prev_gid;
                continue;
            }
            ++probes;
            GBPartition& P = l.parts[gb_part(h)];
            int64_t gid;
            bool is_new = P.find_or_insert_group(
                h, static_cast<int64_t>(P.hashes.size()), gid, gb_stats);
            if (is_new) {
                P.hashes.push_back(h);
                GB_R4_FEED(l, h);
                for (size_t j = 0; j < store_col_idx.size(); ++j) {
                    P.keycols[j].append_row(in->columns[store_col_idx[j]].view, i, err,
                                            "GROUP BY key value");
                    if (err.code != 0) return SinkResult::CONTINUE;
                }
            }
            l.mk_ent[i] = static_cast<uint32_t>(gid);
            prev_h = h;
            prev_gid = static_cast<uint32_t>(gid);
            have_prev = true;
        }
        // The raw-mode trigger (maybe_flush) asks whether the table dedups what it is
        // ASKED: rows the skip absorbed never probed it. Counting them hid a table that
        // dedups nothing — keys sorted per file (JSONBench `did`) miss on ~92% of probes
        // while groups/rows stays ~0.5, under kGBRawSwitchRatio.
        l.rows_since_flush -= rows - probes;
        l.pack.offered += probes;
        }

        // Grow lanes ONCE per morsel to each partition's new entry count
        // (resize zero-fills new groups — the correct initial state).

        for (size_t p = 0; p < kGBParts; ++p) {
            GBPartition& P = l.parts[p];
            if (P.hashes.empty()) continue;
            size_t n = P.size();
            if (l.has_rows) P.grows.resize(n);
            P.ensure_lanes(nspecs);
            if (P.cd.size() != nspecs) init_cd(l, p, nspecs);
            for (size_t s = 0; s < nspecs; ++s)
                gb_lanes_resize(P.lanes[s], l.kinds[s], n);
        }
        }  // !dict_path — the dict path probed per DISTINCT and grew lanes already
        GROUPBY_TEL_ACCUM(gb_stats.probe_ns, _gbB_t0);

        // Pass C: columnar updates — kind dispatched ONCE per spec, tight row loops.
        GROUPBY_TEL_START(_gbC_t0);
        // Few groups: with a handful of groups consecutive rows hit the same cell, and
        // every `+=` waits on the previous one through memory. Give each row a dense
        // id over the worker's groups so pass C can sum into interleaved local copies
        // and fold once per group (pass_c_few).
        l.few_n = 0;
        {
            size_t G = 0;
            for (size_t p = 0; p < kGBParts; ++p) G += l.parts[p].size();
            if (G > 0 && G <= kGBFewGroups) {
                uint8_t off[kGBParts];
                l.few_p.resize(G);
                l.few_e.resize(G);
                uint32_t g = 0;
                for (size_t p = 0; p < kGBParts; ++p) {
                    off[p] = static_cast<uint8_t>(g);
                    for (size_t e = 0; e < l.parts[p].size(); ++e, ++g) {
                        l.few_p[g] = static_cast<uint8_t>(p);
                        l.few_e[g] = static_cast<uint32_t>(e);
                    }
                }
                l.few_gid.resize(rows);
                for (uint32_t i = 0; i < rows; ++i)
                    l.few_gid[i] = static_cast<uint8_t>(off[gb_part(l.mk_hash[i])] + l.mk_ent[i]);
                l.few_n = static_cast<uint32_t>(G);
            }
        }
        if (l.has_rows && l.few_n != 0) {
            l.few_cnt.assign(static_cast<size_t>(l.few_n) * kGBFewLanes, 0);
            for (uint32_t i = 0; i < rows; ++i)
                l.few_cnt[l.few_gid[i] * kGBFewLanes + (i & (kGBFewLanes - 1))] += 1;
            for (uint32_t g = 0; g < l.few_n; ++g) {
                uint32_t c = 0;
                for (uint32_t k = 0; k < kGBFewLanes; ++k) c += l.few_cnt[g * kGBFewLanes + k];
                if (c != 0) l.parts[l.few_p[g]].grows[l.few_e[g]] += c;
            }
        } else if (l.has_rows) {
            int64_t* gp[kGBParts];
            bool gflat = true;
            for (size_t p = 0; p < kGBParts && gflat; ++p) {
                const GBPartition& P = l.parts[p];
                gp[p] = P.grows.empty() ? nullptr : P.grows.run_ptr(0, P.size());
                gflat = P.grows.empty() || gp[p] != nullptr;
            }
            const K* mkh = l.mk_hash.data();
            const uint32_t* mke = l.mk_ent.data();
            if (gflat) {
                for (uint32_t i = 0; i < rows; ++i) gp[gb_part(mkh[i])][mke[i]] += 1;
            } else {
                for (uint32_t i = 0; i < rows; ++i) l.parts[gb_part(mkh[i])].grows[mke[i]] += 1;
            }
        }
        for (size_t s = 0; s < nspecs; ++s) {
            GBKind kind = l.kinds[s];
            if (kind == GBKind::Rows) continue;
            if (kind == GBKind::CountDistinct && specs[s].col_idx == kAggWholeRow) {
                // COUNT(DISTINCT *) per group: draken hashes EVERY column into one
                // value hash per row (NULL participates as a normal value — no
                // sort_row_valid skip), then dedup (group, value_hash) per group.
                size_t ncols = in->columns.size();
                std::vector<size_t> allcols(ncols);
                for (size_t c = 0; c < ncols; ++c) allcols[c] = c;
                auto dedup = [&](auto& vid) -> bool {
                    if (!compute_key_ids(in, allcols, vid, err)) return false;
                    for (uint32_t i = 0; i < rows; ++i) {
                        GBPartition& P = l.parts[gb_part(l.mk_hash[i])];
                        uint32_t e = l.mk_ent[i];
                        if (P.cd[s].insert(e, vid[i]))
                            P.lanes[s].valid[e] += 1;
                    }
                    return true;
                };
                if (!(specs[s].value_wide ? dedup(l.cd_vid) : dedup(l.cd_vhash)))
                    return SinkResult::CONTINUE;
                continue;
            }
            const DrakenVector& v =
                in->columns[static_cast<size_t>(specs[s].col_idx)].view;

            // ---- hoisted out of the row loops (all invariant for this spec) ----
            // lp[p] collapses the per-row `l.parts[p].lanes[s]` chain — array
            // index → vector index → vector data pointer, two dependent loads —
            // into a single array load. Partitions that took no rows this morsel
            // have no lanes; rows can only reach partitions that do.
            GBLanes* lp[kGBParts];
            for (size_t p = 0; p < kGBParts; ++p)
                lp[p] = (l.parts[p].lanes.size() == nspecs) ? &l.parts[p].lanes[s]
                                                            : nullptr;
            const DrakenType   vtype  = v.type;
            const void*        vdata  = v.data;
            const uint32_t*    vsel   = v.selection;
            const uint8_t*     vvalid = v.validity;   // nullptr ⟹ all rows valid
            const bool         is_f   = l.meta[s].is_float;
            // Row-valid test on hoisted locals — same predicate as sort_row_valid.
            auto row_ok = [vvalid](uint32_t i) -> bool {
                return vvalid == nullptr || ((vvalid[i >> 3] >> (i & 7)) & 1u);
            };

            if (specs[s].distinct_operand) {
                // SUM/AVG/STDDEV/MEDIAN(DISTINCT): the CountDistinct dedup below,
                // carrying each new pair's value. The lanes stay untouched until
                // merge_and_emit_partition folds the merged pairs (gb_fold_distinct).
                std::vector<size_t> vcol{static_cast<size_t>(specs[s].col_idx)};
                if (!compute_row_hashes(in, vcol, l.cd_vhash, err))
                    return SinkResult::CONTINUE;
                if (vtype == DRAKEN_DECIMAL128) {
                    for (uint32_t i = 0; i < rows; ++i) {
                        if (!row_ok(i)) continue;
                        l.parts[gb_part(l.mk_hash[i])].cd[s].insert_raw128(
                            l.mk_ent[i], l.cd_vhash[i], agg2_read_i128(v, i));
                    }
                } else {
                    for (uint32_t i = 0; i < rows; ++i) {
                        if (!row_ok(i)) continue;
                        l.parts[gb_part(l.mk_hash[i])].cd[s].insert_raw(
                            l.mk_ent[i], l.cd_vhash[i],
                            agg2_read_raw_at(vtype, vdata, vsel, i, is_f));
                    }
                }
                continue;
            }

            if (dict_path && l.str_fold[s]) {
                const DrakenStringArena* sa = string_arena_of(v);
                const bool want_max = specs[s].fn == AggFn::Max;
                const uint32_t D = static_cast<uint32_t>(l.dict_rep.size());
                for (uint32_t d = 0; d < D; ++d) {
                    const uint32_t c = l.dict_cnt[d];
                    if (c == 0) continue;
                    GBLanes& L = *lp[l.dict_part[d]];
                    const uint32_t e = l.dict_gid[d];
                    const uint8_t* p = str_data(&sa->slots[d], sa->arena);
                    const uint32_t len = str_length(&sa->slots[d]);
                    GBStrExt& cur = L.sext[e];
                    if (L.valid[e] == 0
                            || (want_max ? gbs_cmp(p, p, len, cur) > 0
                                         : gbs_cmp(p, p, len, cur) < 0))
                        gbs_set(cur, gb_sbytes(L), p, len);
                    L.valid[e] += c;
                }
                continue;
            }

            // Plain pointers when every partition's lanes are one segment (the normal
            // case once windows are sized from their predecessor), else segmented.
            GBFlatLanes fl[kGBParts];
            bool flat = true;
            for (size_t p = 0; p < kGBParts && flat; ++p)
                if (lp[p] != nullptr) flat = gb_flat_lanes(*lp[p], l.parts[p].size(), fl[p]);
            // ...and the operand's reader resolved once (gb_with_raw_reader).
            const bool ok = gb_with_raw_reader(v.type, is_f, [&](auto rd) {
                using RD = decltype(rd);
                return flat
                    ? pass_c_spec<RD>(l, in, s, kind, rows,
                                      [fp = &fl[0]](size_t p) -> GBFlatLanes& { return fp[p]; }, err)
                    : pass_c_spec<RD>(l, in, s, kind, rows,
                                      [lpp = &lp[0]](size_t p) -> GBLanes& { return *lpp[p]; }, err);
            });
            if (!ok) return SinkResult::CONTINUE;
        }
        l.entries_total = 0;
        for (size_t p = 0; p < kGBParts; ++p) {
            GBPartition& P = l.parts[p];
            l.entries_total += P.size();
            // COUNT(DISTINCT) pair tables ride the same cache-residency
            // economics: a 25M-pair table (Q09: few groups, many pairs) is the
            // same DRAM-probe wall the group tables had.
            for (const GBCountDistinct& d : P.cd) l.entries_total += d.size();
        }
        GROUPBY_TEL_ACCUM(gb_stats.apply_ns, _gbC_t0);
        maybe_flush(static_cast<GroupByGlobal&>(gs), l, err);
        return SinkResult::CONTINUE;
    }

    void combine(GlobalSinkState& gs, LocalSinkState& ls, ErrCtx& err) override {
        auto& l = static_cast<GroupByLocal&>(ls);
        auto& g = static_cast<GroupByGlobal&>(gs);
        if (!l.init) return;
        if (l.da_mode == 1) {
            da_spill(g, l, err);
            if (err.code != 0) return;
        }
        flush_locals(g, l, err);
        if (err.code != 0) return;
        if (l.spill_pile_bytes != 0) {
            spill_windows(g, l, l.spill_pile, err);
            if (err.code != 0) return;
        }
        if (l.ticket_mode == 1 || l.tl_rows > 0) {   // never under K128 (no tickets)
            std::lock_guard<std::mutex> lk(g.mtx);
            g.ticket_lanes.push_back(std::move(l.tl));
            g.ticket_lane_rows.push_back(l.tl_rows);
            if (g.ticket_arenas.size() <= l.tcur.wid) g.ticket_arenas.resize(size_t(l.tcur.wid) + 1);
            g.ticket_arenas[l.tcur.wid] = std::move(l.tl_arena);
        }
        // The global estimate is read at finalize only, so the union happens once per
        // worker here — not per flush, where 1,024 ordered inserts under g.mtx would be
        // paid ~1,500 times on a 100M-group query.
        std::lock_guard<std::mutex> lk(g.mtx);
        g.kmv.merge(l.kmv);
        g.any_raw = g.any_raw || l.raw || l.pack.used || l.wp.used;
        if (l.wp.used) { g.wsums = l.wp.sums; g.wentry_words = l.wp.entry_words; }
        for (size_t p = 0; p < kGBParts; ++p)
            if (l.wp.buf[p].words != 0) g.wpacked[p].push_back(std::move(l.wp.buf[p]));
        g.rows_in += l.rows_total;
        for (GBKept& k : l.wp.kept) g.kept.push_back(std::move(k));
        l.wp.kept.clear();
        for (size_t p = 0; p < kGBParts; ++p)
            if (l.pack.buf[p].words != 0) g.packed[p].push_back(std::move(l.pack.buf[p]));
    }

    // ---- finalize merge -----------------------------------------------------------
    // R5 MERGE BY REFERENCE (docs/GROUPBY_REDESIGN_2026_10_12.md). The merged table maps
    // a hash to a (source, row) reference into the queued worker windows for EVERY
    // merge (the single-table merge used to copy each new group's key values through
    // append_from), and each emitted chunk gathers its key values from the sources
    // column-at-a-time with a compile-time element width — the "batched, column-at-a-
    // time gather" the 2026-09-25 by-reference PoC named as its missing prerequisite
    // (its per-row append_from gather cost 9.4 s on Q33).
    // ⛔ The radix buckets still SCATTER lanes (scatter_into): a variant that kept only
    // (hash, ref) per bucket and folded lanes straight from the sources per source run
    // MEASURED +17% on ClickBench Q32 and +6% on Q18 (x86, 2026-10-23) — with 2,048
    // buckets over ~1,500 raw windows a run is a fraction of a row, and the per-run
    // overhead (scratch sizing, pair selection, flat-lane checks) dwarfed the lane copy
    // it saved. The scatter IS the efficient layout transform there; it was deleted.
    // Measured 2026-10-23 (x86 leave-one-out): -0.6% on the ClickBench GROUP BY targets,
    // Q18 peak RSS 0.82; neutral on TPC-H.

    // Key column `k` of the groups whose references are keyref[start, start+n), gathered
    // from the sources into one output column. One typed loop per width (the memcpy
    // length is a compile-time constant); strings copy their slot and, for long strings,
    // their bytes into one arena block; a NULL group sets the validity bit.
    static CxxColumn gather_key_column(const std::vector<std::vector<GroupKeyColumn>>& srcs,
                                       const GBSegVec<uint64_t>& keyref, size_t start,
                                       uint32_t n, size_t k, ErrCtx& err) {
        const GroupKeyColumn* proto = nullptr;
        for (const auto& sc : srcs)
            if (sc.size() > k) { proto = &sc[k]; break; }
        if (proto == nullptr) {
            err.code = 1;
            err.msg = "GROUP BY key gather: no source holds the key column — fail loud";
            return CxxColumn{};
        }
        const DrakenType type = proto->type;
        const size_t es = proto->elem_size;
        const size_t vbytes = (static_cast<size_t>(n) + 7) / 8;
        uint8_t* vbits = nullptr;
        auto mark_null = [&](uint32_t i) {
            if (vbits == nullptr) {
                vbits = static_cast<uint8_t*>(draken_malloc(vbytes == 0 ? 1 : vbytes));
                std::memset(vbits, 0xFF, vbytes == 0 ? 1 : vbytes);
            }
            vbits[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7)));
        };
        auto src_of = [&srcs, k](uint64_t ref) -> const GroupKeyColumn& {
            return srcs[static_cast<size_t>(ref >> 32)][k];
        };
        void* data = nullptr;
        if (gb_key_is_string(type)) {
            // Pass 1: bytes the long strings need. Pass 2: slots (+ bytes) in group order.
            size_t total = 0;
            for (uint32_t i = 0; i < n; ++i) {
                const uint64_t ref = keyref[start + i];
                const GroupKeyColumn& c = src_of(ref);
                const size_t r = static_cast<size_t>(ref & 0xFFFFFFFFu);
                if (c.row_is_null(r)) continue;
                const auto* slot = reinterpret_cast<const DrakenStringSlot*>(c.raw.at(r));
                if (!str_is_inline(slot)) total += str_length(slot);
            }
            const size_t slots_off = sizeof(DrakenStringArena);
            const size_t arena_off = slots_off + static_cast<size_t>(n == 0 ? 1 : n) * sizeof(DrakenStringSlot);
            uint8_t* blk = static_cast<uint8_t*>(draken_malloc(arena_off + total));
            auto* sa = reinterpret_cast<DrakenStringArena*>(blk);
            auto* dst = reinterpret_cast<DrakenStringSlot*>(blk + slots_off);
            uint8_t* out_arena = total > 0 ? blk + arena_off : nullptr;
            sa->slots = dst; sa->arena = out_arena; sa->length = n;
            sa->arena_used = total; sa->arena_cap = total;
            sa->null_bitmap = nullptr; sa->owns_buffers = 0; sa->type = type;
            sa->payloads_elided = 0;   // not self-zeroing (buffers.h): the block is not memset
            size_t w = 0;
            for (uint32_t i = 0; i < n; ++i) {
                const uint64_t ref = keyref[start + i];
                const GroupKeyColumn& c = src_of(ref);
                const size_t r = static_cast<size_t>(ref & 0xFFFFFFFFu);
                if (c.row_is_null(r)) {
                    std::memset(&dst[i], 0, sizeof(DrakenStringSlot));
                    mark_null(i);
                    continue;
                }
                const auto* slot = reinterpret_cast<const DrakenStringSlot*>(c.raw.at(r));
                if (str_is_inline(slot)) {
                    dst[i] = *slot;
                } else {
                    const uint32_t len = str_length(slot);
                    std::memcpy(out_arena + w, c.arena.resolve(slot->ext.arena_offset), len);
                    str_clone_with_offset(&dst[i], slot, static_cast<uint32_t>(w));
                    w += len;
                }
            }
            data = sa;
            DrakenVector v;
            v.data = data; v.selection = draken_identity_sel(n); v.data_length = n; v.length = n;
            v.validity = vbits; v.type = type;
            v.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
            CxxColumn out;
            out.own = std::make_shared<VectorOwner>(v, OwnedBuffer<void>(blk),
                                                    OwnedBuffer<uint8_t>(vbits));
            out.own->logical_type = proto->logical;
            out.view = out.own->vec;
            return out;
        }
        if (gb_key_is_bool(type)) {
            uint8_t* bits = gb_alloc_bool_bits(n);
            for (uint32_t i = 0; i < n; ++i) {
                const uint64_t ref = keyref[start + i];
                const GroupKeyColumn& c = src_of(ref);
                const size_t r = static_cast<size_t>(ref & 0xFFFFFFFFu);
                if (c.row_is_null(r)) { mark_null(i); continue; }
                if (*c.raw.at(r)) bits[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
            }
            data = bits;
        } else {
            uint8_t* d = static_cast<uint8_t*>(draken_malloc(static_cast<size_t>(n == 0 ? 1 : n) * es));
            auto gather = [&](auto width_tag) {
                constexpr size_t W = decltype(width_tag)::value;
                for (uint32_t i = 0; i < n; ++i) {
                    const uint64_t ref = keyref[start + i];
                    const GroupKeyColumn& c = src_of(ref);
                    const size_t r = static_cast<size_t>(ref & 0xFFFFFFFFu);
                    if (c.row_is_null(r)) {
                        std::memset(d + static_cast<size_t>(i) * W, 0, W);
                        mark_null(i);
                        continue;
                    }
                    std::memcpy(d + static_cast<size_t>(i) * W, c.raw.at(r), W);
                }
            };
            switch (es) {
                case 1:  gather(std::integral_constant<size_t, 1>{}); break;
                case 2:  gather(std::integral_constant<size_t, 2>{}); break;
                case 4:  gather(std::integral_constant<size_t, 4>{}); break;
                case 8:  gather(std::integral_constant<size_t, 8>{}); break;
                case 16: gather(std::integral_constant<size_t, 16>{}); break;
                default:
                    // Parameterised widths (VECTOR_FP16): the one memcpy per row the
                    // copying path always made.
                    for (uint32_t i = 0; i < n; ++i) {
                        const uint64_t ref = keyref[start + i];
                        const GroupKeyColumn& c = src_of(ref);
                        const size_t r = static_cast<size_t>(ref & 0xFFFFFFFFu);
                        if (c.row_is_null(r)) {
                            std::memset(d + static_cast<size_t>(i) * es, 0, es);
                            mark_null(i);
                            continue;
                        }
                        std::memcpy(d + static_cast<size_t>(i) * es, c.raw.at(r), es);
                    }
            }
            data = d;
        }
        DrakenVector v;
        v.data = data; v.selection = draken_identity_sel(n); v.data_length = n; v.length = n;
        v.validity = vbits; v.type = type;
        v.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
        CxxColumn out;
        out.own = std::make_shared<VectorOwner>(v, OwnedBuffer<void>(data),
                                                OwnedBuffer<uint8_t>(vbits));
        out.own->logical_type = proto->logical;
        out.view = out.own->vec;
        return out;
    }

    // Pair selection for COUNT(DISTINCT) / distinct-operand re-keying when only some
    // of a source's groups are combined (the radix scatter): indices into the
    // source's cd[s] pairs. Null `psel` = every pair.
    struct PairSel { const uint32_t* idx = nullptr; size_t n = 0; };

    // An empty partition typed for this sink: key stores, one lane set and one
    // distinct-pair store per spec. The merge's fresh (indexed) tables and the
    // scatter's buckets start here.
    void ready_partition(GroupByGlobal& g, GBPartData& P) {
        type_keycols(P, g.key_meta);
        P.lanes.resize(specs.size());
        P.cd.resize(specs.size());
    }

    // Size dst's lanes to its group count. New groups are value-initialized, which
    // is their required starting state (zero sums/counts, no value yet).
    void grow_lanes(GroupByGlobal& g, GBPartData& dst) {
        const size_t nspecs = specs.size();
        const size_t mn = dst.size();
        if (g.has_rows) dst.grows.resize(mn);
        if (dst.lanes.size() != nspecs) dst.lanes.resize(nspecs);
        if (dst.cd.size() != nspecs) dst.cd.resize(nspecs);
        for (size_t s = 0; s < nspecs; ++s)
            gb_lanes_resize(dst.lanes[s], g.kinds[s], mn);
    }

    // Fold source groups into dst: source group e combines into dst group ge[e].
    // kSel = false: every group of src (n == src.size()). kSel = true: only groups
    // sel[0..n); ge is read only at those, and COUNT(DISTINCT) pairs come from
    // psel[s]. The per-kind arms are the merge's own, unchanged — the scatter is a
    // combine into freshly zeroed groups, which is exactly a copy. Consumes src's
    // element states where the kind moves them (ArrayAgg, Quantile, t-digest).
    template <bool kSel>
    bool combine_into(GroupByGlobal& g, GBPartData& dst, GBPartData& src,
                      const uint32_t* ge, const uint32_t* sel, uint32_t n,
                      const PairSel* psel, ErrCtx& err) {
        const size_t nspecs = specs.size();
        auto pick = [sel](uint32_t ii) -> uint32_t {
            if constexpr (kSel) return sel[ii];
            else { (void)sel; return ii; }
        };
        // COUNT(DISTINCT) pairs: resolved at COMPILE time like `pick` — the full-merge
        // instantiation's pair loops are the original ones, with no per-pair branch.
        auto pair_count = [psel](size_t s, const GBCountDistinct& SC) -> size_t {
            if constexpr (kSel) return psel[s].n;
            else { (void)psel; (void)s; return SC.size(); }
        };
        auto pair_at = [psel](size_t s, size_t pj) -> size_t {
            if constexpr (kSel) return psel[s].idx[pj];
            else { (void)psel; (void)s; return pj; }
        };
        if (g.has_rows) {
            for (uint32_t ii = 0; ii < n; ++ii) {
                const uint32_t e = pick(ii);
                dst.grows[ge[e]] += src.grows[e];
            }
        }
        for (size_t s = 0; s < nspecs; ++s) {
            GBKind kind = g.kinds[s];
            if (kind == GBKind::Rows) continue;
            if (specs[s].distinct_operand) {
                // Re-key the worker's distinct (group, value) pairs under the
                // merged group ids, carrying values; its lanes are still empty
                // (the fold after this loop fills the merged lanes).
                GBCountDistinct& SC = src.cd[s];
                GBCountDistinct& DC = dst.cd[s];
                const size_t np = pair_count(s, SC);
                if (!SC.pair_raw128.empty()) {
                    for (size_t pj = 0; pj < np; ++pj) {
                        const size_t pi = pair_at(s, pj);
                        DC.insert_raw128(ge[SC.pair_gid[pi]], SC.pair_vhash[pi],
                                         SC.pair_raw128[pi]);
                    }
                } else {
                    for (size_t pj = 0; pj < np; ++pj) {
                        const size_t pi = pair_at(s, pj);
                        DC.insert_raw(ge[SC.pair_gid[pi]], SC.pair_vhash[pi],
                                      SC.pair_raw[pi]);
                    }
                }
                continue;
            }
            const bool want_max = specs[s].fn == AggFn::Max;
            // The fold runs over raw lane pointers when the merged lanes and the
            // source's are each one segment (the merged table is hinted to its final
            // size; a source window to its predecessor's), else over the segmented
            // lanes. Same member names, so the arms below compile over either.
            auto fold = [&](auto& D, const auto& S) -> bool {
            switch (kind) {
                case GBKind::Valid:
                    for (uint32_t ii = 0; ii < n; ++ii) {
                        const uint32_t e = pick(ii);
                        D.valid[ge[e]] += S.valid[e];
                    }
                    break;
                case GBKind::SumI:
                    for (uint32_t ii = 0; ii < n; ++ii) { const uint32_t e = pick(ii);
                        uint32_t m = ge[e];
                        if (__builtin_add_overflow(D.i64[m], S.i64[e],
                                                   &D.i64[m])) {
                            err.code = 1;
                            err.msg = "SUM overflow: exact integer sum exceeds "
                                      "INT64 — fail loud, never a wrapped answer";
                            return false;
                        }
                        D.valid[m] += S.valid[e];
                    }
                    break;
                case GBKind::AvgI:
                    for (uint32_t ii = 0; ii < n; ++ii) { const uint32_t e = pick(ii);
                        uint32_t m = ge[e];
                        D.i128[m] += S.i128[e];
                        D.valid[m] += S.valid[e];
                    }
                    break;
                case GBKind::SumF:
                case GBKind::AvgF:
                    for (uint32_t ii = 0; ii < n; ++ii) { const uint32_t e = pick(ii);
                        uint32_t m = ge[e];
                        D.f64[m] += S.f64[e];
                        D.valid[m] += S.valid[e];
                    }
                    break;
                case GBKind::Stddev:
                case GBKind::StddevSamp:
                case GBKind::VarPop:
                case GBKind::VarSamp:
                    for (uint32_t ii = 0; ii < n; ++ii) { const uint32_t e = pick(ii);
                        uint32_t m = ge[e];
                        // Re-base onto the destination's shift — agg2_merge_moments.
                        if (D.valid[m] == 0) D.f64k[m] = S.f64k[e];
                        const double nb = static_cast<double>(S.valid[e]);
                        const double d = S.f64k[e] - D.f64k[m];
                        D.f64sq[m] += S.f64sq[e] + 2.0 * d * S.f64[e] + nb * d * d;
                        D.f64[m] += S.f64[e] + nb * d;
                        D.valid[m] += S.valid[e];
                    }
                    break;
                case GBKind::Corr:
                    for (uint32_t ii = 0; ii < n; ++ii) { const uint32_t e = pick(ii);
                        uint32_t m = ge[e];
                        // Re-base onto the destination's shifts — agg2_merge_moments.
                        if (D.valid[m] == 0) { D.f64k[m] = S.f64k[e]; D.f64ky[m] = S.f64ky[e]; }
                        const double nb = static_cast<double>(S.valid[e]);
                        const double dx = S.f64k[e] - D.f64k[m];
                        const double dy = S.f64ky[e] - D.f64ky[m];
                        D.f64xy[m] += S.f64xy[e] + dx * S.f64y[e] + dy * S.f64[e] + nb * dx * dy;
                        D.f64sq[m] += S.f64sq[e] + 2.0 * dx * S.f64[e] + nb * dx * dx;
                        D.f64yy[m] += S.f64yy[e] + 2.0 * dy * S.f64y[e] + nb * dy * dy;
                        D.f64[m]   += S.f64[e] + nb * dx;
                        D.f64y[m]  += S.f64y[e] + nb * dy;
                        D.valid[m] += S.valid[e];
                    }
                    break;
                case GBKind::Quantile: {
                    // QuantileState has no merge-by-move (unlike ArrayAgg's element
                    // lists) — append each source value into the dest group's
                    // state. Total buffered values are budget-bounded (the
                    // global exact-quantile budget), so this is bounded work, not
                    // a hot-path concern.
                    GBLanes& SL = src.lanes[s];
                    for (uint32_t ii = 0; ii < n; ++ii) { const uint32_t e = pick(ii);
                        opteryx::ungrouped::QuantileState& src_st = SL.quantile[e];
                        opteryx::ungrouped::QuantileState& dst_st = D.quantile[ge[e]];
                        for (size_t k = 0; k < src_st.size; ++k) {
                            if (!dst_st.append(src_st.buf[k])) {
                                err.code = 1;
                                err.msg = kQuantileCapExceededMsg;
                                return false;
                            }
                        }
                    }
                    break;
                }
                case GBKind::QuantileShared:
                    break;   // no lanes — the owner spec's merge carries the values
                case GBKind::MinMaxPartner:
                    break;   // no lanes — the owner spec's record carries both extremes
                case GBKind::MinMaxPair:
                    for (uint32_t ii = 0; ii < n; ++ii) { const uint32_t e = pick(ii);
                        const GBMinMaxRec& sr = S.mm[e];
                        if (sr.valid == 0) continue;
                        GBMinMaxRec& dr = D.mm[ge[e]];
                        const bool first = dr.valid == 0;
                        dr.min_key = (first || sr.min_key < dr.min_key) ? sr.min_key : dr.min_key;
                        dr.max_key = (first || sr.max_key > dr.max_key) ? sr.max_key : dr.max_key;
                        dr.valid += sr.valid;
                    }
                    break;
                case GBKind::SumD128:
                case GBKind::AvgD128:
                    for (uint32_t ii = 0; ii < n; ++ii) { const uint32_t e = pick(ii);
                        uint32_t m = ge[e];
                        i128_sum_add(D.i128[m], S.i128[e]);
                        D.valid[m] += S.valid[e];
                    }
                    break;
                case GBKind::MinMaxNum:
                    for (uint32_t ii = 0; ii < n; ++ii) { const uint32_t e = pick(ii);
                        if (S.valid[e] == 0) continue;
                        uint32_t m = ge[e];
                        if (D.valid[m] == 0
                                || (want_max ? S.mkey[e] > D.mkey[m]
                                             : S.mkey[e] < D.mkey[m])) {
                            D.mkey[m] = S.mkey[e];
                            D.i64[m] = S.i64[e];
                        }
                        D.valid[m] += S.valid[e];
                    }
                    break;
                case GBKind::MinMaxD128:
                    for (uint32_t ii = 0; ii < n; ++ii) { const uint32_t e = pick(ii);
                        if (S.valid[e] == 0) continue;
                        uint32_t m = ge[e];
                        if (D.valid[m] == 0
                                || (want_max ? S.i128[e] > D.i128[m]
                                             : S.i128[e] < D.i128[m]))
                            D.i128[m] = S.i128[e];
                        D.valid[m] += S.valid[e];
                    }
                    break;
                case GBKind::MinMaxStr:
                    for (uint32_t ii = 0; ii < n; ++ii) { const uint32_t e = pick(ii);
                        if (S.valid[e] == 0) continue;
                        uint32_t m = ge[e];
                        const GBStrExt& sx = S.sext[e];
                        if (D.valid[m] == 0
                                || (want_max ? gbs_cmp(gbs_head(sx), gbs_data(sx), sx.len, D.sext[m]) > 0
                                             : gbs_cmp(gbs_head(sx), gbs_data(sx), sx.len, D.sext[m]) < 0)) {
                            // Adopt: point at the source's bytes, which the caller
                            // keeps alive in the destination (skeep). Copying them
                            // into the destination's arena MEASURED slower everywhere
                            // (2026-10-29, 0.93-1.00) with no peak-RSS change.
                            if (sx.len <= kGBStrInline) gbs_refer(D.sext[m], gbs_data(sx), sx.len);
                            else { GBStrExt& d = D.sext[m]; d.len = sx.len; d.cap = 0; d.ext = sx.ext; }
                        }
                        D.valid[m] += S.valid[e];
                    }
                    break;
                case GBKind::ArrayAgg: {
                    // Concatenate the worker's list onto the merged one. The
                    // destination's growth is charged against the global byte
                    // budget here just as it is on append: N workers each holding
                    // a share of one group can cross the budget on merge even when
                    // no single worker did.
                    const AAStore ast = aa_store_of(g.meta[s].type);
                    // The other arms only read the source, so the loop aliases it
                    // const. This one drains it: `src` is released right after the
                    // merge, so its element strings are moved, not copied.
                    GBLanes& SL = src.lanes[s];
                    for (uint32_t ii = 0; ii < n; ++ii) { const uint32_t e = pick(ii);
                        D.aa[ge[e]].append_from(ast, SL.aa[e]);
                    }
                    break;
                }
                case GBKind::CidrAgg: {
                    // Union — the set operation, so merging is order- and
                    // duplication-insensitive and needs no finalize-time
                    // reconciliation. Two workers that both saw an address
                    // contribute it once, which is exactly what makes the
                    // partitioned plan agree with the serial one.
                    //
                    // Charged against the state budget the same way an insert
                    // is: N workers each under the ceiling can still cross it
                    // combined, and a refusal latches overflowed on the
                    // destination for emit to raise on.
                    for (uint32_t ii = 0; ii < n; ++ii) { const uint32_t e = pick(ii);
                        (void)D.cidr[ge[e]].merge_from(src.lanes[s].cidr[e]);
                    }
                    break;
                }
                case GBKind::ApproxCountDistinct:
                    for (uint32_t ii = 0; ii < n; ++ii) { const uint32_t e = pick(ii);
                        if (!D.hll[ge[e]].merge(S.hll[e])) {
                            err.code = 1;
                            err.msg = "APPROX_COUNT_DISTINCT sketch "
                                      "merge failed (precision mismatch) — "
                                      "unreachable, every sketch shares one fixed "
                                      "precision";
                            return false;
                        }
                    }
                    break;
                case GBKind::ApproxPercentile: {
                    // td_merge's `from` isn't const in the vendored C API —
                    // mutable alias, like Quantile's src-consuming merge.
                    GBLanes& SL = src.lanes[s];
                    for (uint32_t ii = 0; ii < n; ++ii) {
                        const uint32_t e = pick(ii);
                        td_merge(D.td[ge[e]].h, SL.td[e].h);
                    }
                    break;
                }
                case GBKind::CountDistinct: {
                    // Re-key each distinct (group, value_hash) pair under the
                    // merged partition's renumbered group ids; the same pair may
                    // arrive from several workers — only a merged-set MISS counts.
                    GBCountDistinct& SC = src.cd[s];
                    GBCountDistinct& DC = dst.cd[s];
                    const size_t np = pair_count(s, SC);
                    if (specs[s].value_wide) {   // E39: 128-bit value ids, per pair
                        for (size_t pj = 0; pj < np; ++pj) {
                            const size_t pi = pair_at(s, pj);
                            const uint32_t m = ge[SC.pair_gid[pi]];
                            if (DC.insert(m, draken::ops::KeyId128{SC.pair_vhash[pi],
                                                                  SC.pair_vhi[pi]}))
                                D.valid[m] += 1;
                        }
                        break;
                    }
                    // Batched: a chunk of re-keyed pairs goes through mark_new as one
                    // run, then the misses are recorded under the merged group ids.
                    uint64_t kb[kCDChunk];
                    uint8_t  nb[kCDChunk];
                    for (size_t c0 = 0; c0 < np; c0 += kCDChunk) {
                        const size_t cn = std::min(kCDChunk, np - c0);
                        for (size_t j = 0; j < cn; ++j) {
                            const size_t pi = pair_at(s, c0 + j);
                            kb[j] = GBCountDistinct::key(ge[SC.pair_gid[pi]], SC.pair_vhash[pi]);
                        }
                        DC.seen.mark_new(kb, nb, cn);
                        for (size_t j = 0; j < cn; ++j) {
                            if (!nb[j]) continue;
                            const size_t pi = pair_at(s, c0 + j);
                            const uint32_t m = ge[SC.pair_gid[pi]];
                            DC.pair_gid.push_back(m);
                            DC.pair_vhash.push_back(SC.pair_vhash[pi]);
                            D.valid[m] += 1;
                        }
                    }
                    break;
                }
                case GBKind::Rows:
                    break;
            }
            return true;
            };
            GBFlatLanes fd, fs;
            const bool flat = gb_flat_lanes(dst.lanes[s], dst.size(), fd)
                              && gb_flat_lanes(src.lanes[s], src.size(), fs);
            // Adopted records point into the source's arenas: keep them for the
            // destination's life (the source may be released, or merged on into
            // other radix buckets, before the destination emits).
            if (kind == GBKind::MinMaxStr && src.lanes[s].sbytes) {
                GBLanes& DL = dst.lanes[s];
                const GBLanes& SL = src.lanes[s];
                DL.skeep.push_back(SL.sbytes);
                DL.skeep.insert(DL.skeep.end(), SL.skeep.begin(), SL.skeep.end());
            }
            if (!(flat ? fold(fd, fs) : fold(dst.lanes[s], std::as_const(src.lanes[s]))))
                return false;
        }
        return true;
    }

    // Map every group of src into dst by PROBING dst's index. Fills ge[0..src.size()).
    // A new dst group takes a key REFERENCE, never key bytes: src's own keyref when it
    // is a radix bucket, else (src_idx, row) for a queued worker window (R5).
    bool map_probe(GBPartition& dst, GBPartData& src, std::vector<uint32_t>& ge,
                   ErrCtx& err, uint32_t src_idx = 0) {
        (void)err;
        const uint32_t sn = static_cast<uint32_t>(src.size());
        ge.resize(sn);
        const bool own_ref = !src.keyref.empty();
        const uint64_t src_tag = static_cast<uint64_t>(src_idx) << 32;
        for (uint32_t e = 0; e < sn; ++e) {
            int64_t mg;
            bool is_new = dst.index.find_or_insert_id(
                src.hashes[e], static_cast<int64_t>(dst.hashes.size()), mg);
            if (is_new) {
                dst.hashes.push_back(src.hashes[e]);
                dst.keyref.push_back(own_ref ? src.keyref[e] : (src_tag | e));
            }
            ge[e] = static_cast<uint32_t>(mg);
        }
        return true;
    }

    // Probe-merge ALL of src into dst (dst must be indexed; src need not be).
    bool merge_probe(GroupByGlobal& g, GBPartition& dst, GBPartData& src,
                     std::vector<uint32_t>& ge, ErrCtx& err) {
        if (!map_probe(dst, src, ge, err)) return false;
        grow_lanes(g, dst);
        const int lead = cd_lead(g);
        const bool cut = (lead >= 0 || cd_by_rows(g)) && cd_pairs(src) != 0;
        if (cut)
            cd_cut_sources(g, dst.size(), 1, [&](size_t) -> GBPartData& { return src; },
                           [&](size_t) { return ge.data(); });
        if (!combine_into<false>(g, dst, src, ge.data(), nullptr,
                                 static_cast<uint32_t>(src.size()), nullptr, err))
            return false;
        if (cut && lead >= 0) cd_raise_floor(g, dst, lead);
        return true;
    }

    // Scratch for scatter_into, reused across a partition's sources.
    struct ScatterScratch {
        std::vector<uint32_t> bucket;                // per source group
        std::vector<uint32_t> start;                 // per bucket, +1
        std::vector<uint32_t> sel;                   // source groups ordered by bucket
        std::vector<uint32_t> ge;                    // source group -> bucket group
        std::vector<std::vector<uint32_t>> pairs;    // per spec: pairs ordered by bucket
        std::vector<std::vector<uint32_t>> pstart;   // per spec, per bucket, +1
        std::vector<PairSel> psel;                   // per spec, for one bucket
    };

    // RADIX SCATTER (pass 1): append every group of src, unprobed, to the bucket its
    // hash bits [kGBMergeBucketShift, +log2 nb) select. Source reads are sequential
    // and each bucket is written sequentially; no table is touched. A bucket may
    // then hold the same hash more than once — pass 2 probe-merges it. Key VALUES do
    // not move: the bucket records (src_idx, row), and src's key columns are kept
    // until the partition is emitted (see merge_and_emit_partition).
    bool scatter_into(GroupByGlobal& g, GBPartData& src, uint32_t src_idx,
                      std::vector<GBPartData>& frag,
                      size_t nb, ScatterScratch& sc, ErrCtx& err) {
        const uint32_t sn = static_cast<uint32_t>(src.size());
        if (sn == 0) return true;
        const size_t nspecs = specs.size();
        const uint64_t bmask = static_cast<uint64_t>(nb - 1);
        sc.bucket.resize(sn);
        sc.start.assign(nb + 1, 0);
        for (uint32_t e = 0; e < sn; ++e) {
            const uint32_t b = static_cast<uint32_t>((key_route(src.hashes[e]) >> kGBMergeBucketShift) & bmask);
            sc.bucket[e] = b;
            sc.start[b + 1] += 1;
        }
        for (size_t b = 0; b < nb; ++b) sc.start[b + 1] += sc.start[b];
        sc.sel.resize(sn);
        {
            std::vector<uint32_t> pos(sc.start.begin(), sc.start.end() - 1);
            for (uint32_t e = 0; e < sn; ++e) sc.sel[pos[sc.bucket[e]]++] = e;
        }
        // COUNT(DISTINCT) pairs follow their group's bucket.
        sc.pairs.resize(nspecs);
        sc.pstart.resize(nspecs);
        sc.psel.assign(nspecs, PairSel{});
        for (size_t s = 0; s < nspecs; ++s) {
            const size_t np = s < src.cd.size() ? src.cd[s].size() : 0;
            sc.pstart[s].assign(nb + 1, 0);
            if (np == 0) { sc.pairs[s].clear(); continue; }
            const GBCountDistinct& SC = src.cd[s];
            for (size_t pi = 0; pi < np; ++pi) sc.pstart[s][sc.bucket[SC.pair_gid[pi]] + 1] += 1;
            for (size_t b = 0; b < nb; ++b) sc.pstart[s][b + 1] += sc.pstart[s][b];
            sc.pairs[s].resize(np);
            std::vector<uint32_t> pos(sc.pstart[s].begin(), sc.pstart[s].end() - 1);
            for (size_t pi = 0; pi < np; ++pi)
                sc.pairs[s][pos[sc.bucket[SC.pair_gid[pi]]]++] = static_cast<uint32_t>(pi);
        }
        sc.ge.resize(sn);
        for (size_t b = 0; b < nb; ++b) {
            const uint32_t lo = sc.start[b], hi = sc.start[b + 1];
            if (lo == hi) continue;
            GBPartData& D = frag[b];
            const uint64_t src_tag = static_cast<uint64_t>(src_idx) << 32;
            for (uint32_t ii = lo; ii < hi; ++ii) {
                const uint32_t e = sc.sel[ii];
                sc.ge[e] = static_cast<uint32_t>(D.hashes.size());
                D.hashes.push_back(src.hashes[e]);
                D.keyref.push_back(src_tag | e);
            }
            grow_lanes(g, D);
            for (size_t s = 0; s < nspecs; ++s) {
                if (sc.pairs[s].empty()) { sc.psel[s] = PairSel{}; continue; }
                sc.psel[s] = PairSel{sc.pairs[s].data() + sc.pstart[s][b],
                                     static_cast<size_t>(sc.pstart[s][b + 1] - sc.pstart[s][b])};
            }
            if (!combine_into<true>(g, D, src, sc.ge.data(), sc.sel.data() + lo, hi - lo,
                                    sc.psel.data(), err))
                return false;
        }
        return true;
    }

    // Merge one partition's queued worker tables and emit it in chunk_rows morsels.
    // Partitions are disjoint; runs concurrently across them.
    //   <= kGBMergeLeaf entries, all tables indexed: fold into the first table (the
    //      cheap case — its index is small and warm).
    //   <= kGBMergeLeaf with a raw (unindexed) table: fold into a fresh table.
    //   larger: RADIX-PARTITIONED — scatter into nb buckets, then merge and emit one
    //      bucket at a time through a cache-sized table (see kGBMergeLeaf).
    void merge_and_emit_partition(GroupByGlobal& g, size_t p,
                                  std::vector<MorselPtr>& out_morsels,
                                  UCDScratch& pack_sc, ErrCtx& err) {
        if constexpr (!kWide) {
            if (!g.packed[p].empty()) { pack_emit(g, p, pack_sc, out_morsels, err); return; }
        } else {
            if (!g.wpacked[p].empty()) { wide_emit(g, p, pack_sc, out_morsels, err); return; }
        }
        auto& list = g.pending[p];
        if (list.empty()) return;
        const bool prof = gb_finalize_prof_on();
        uint64_t merge_ns = 0;
        uint64_t t0 = prof ? gb_prof_now() : 0;
        size_t merge_total = 0;
        for (const GBPartData& P : list) merge_total += P.size();
        size_t nb = 1;
        // The partition's distinct groups: its queued entries, or fewer by the sketch.
        const size_t groups = std::min(merge_total, g.merge_groups_bound);
        // Groups that fit one leaf skip the scatter; otherwise the bucket count stays on
        // entries, the geometry kGBMergeLeaf was swept against.
        if (groups > kGBMergeLeaf)
            while (nb < kGBMergeMaxBuckets && merge_total > nb * kGBMergeLeaf) nb <<= 1;
        std::vector<uint32_t> ge;

        if (nb == 1) {
            // Always a FRESH table sized to the group bound: its columns are then one
            // segment each (doubling geometry) and emit reads them in place; a bound
            // that falls short only grows them. A queued source is never the merge
            // base — the probe of its groups this costs is bounded by kGBMergeLeaf.
            GBPartition merged;
            ready_partition(g, merged);
            merged.hint_rows(groups);
            merged.index.reserve(groups);
            // The merged table references each new group's key values in the source
            // (R5); only the key columns of a source outlive its fold.
            std::vector<std::vector<GroupKeyColumn>> key_sources(list.size());
            const int lead = cd_lead(g);
            size_t cut_from = 0;
            if (lead >= 0 || cd_by_rows(g))
                for (const GBPartData& P : list) cut_from += cd_pairs(P);
            if (cut_from != 0) {
                // The cut needs every source, so all are mapped before any folds.
                std::vector<std::vector<uint32_t>> ges(list.size());
                for (size_t i = 0; i < list.size(); ++i)
                    if (!map_probe(merged, list[i], ges[i], err, static_cast<uint32_t>(i))) return;
                grow_lanes(g, merged);
                cd_cut_sources(g, merged.size(), list.size(),
                               [&](size_t i) -> GBPartData& { return list[i]; },
                               [&](size_t i) { return ges[i].data(); });
                for (size_t i = 0; i < list.size(); ++i) {
                    if (!combine_into<false>(g, merged, list[i], ges[i].data(), nullptr,
                                             static_cast<uint32_t>(list[i].size()), nullptr, err))
                        return;
                    key_sources[i] = std::move(list[i].keycols);
                    list[i] = GBPartData();
                }
                if (lead >= 0) cd_raise_floor(g, merged, lead);
            } else {
                for (size_t i = 0; i < list.size(); ++i) {
                    if (!map_probe(merged, list[i], ge, err, static_cast<uint32_t>(i))) return;
                    grow_lanes(g, merged);
                    if (!combine_into<false>(g, merged, list[i], ge.data(), nullptr,
                                             static_cast<uint32_t>(list[i].size()), nullptr, err))
                        return;
                    key_sources[i] = std::move(list[i].keycols);
                    list[i] = GBPartData();
                }
            }
            list.clear();
            if (prof) gb_fin_merge_ns.fetch_add(gb_prof_now() - t0, std::memory_order_relaxed);
            finish_and_emit(g, merged, &key_sources, out_morsels, err);
            return;
        }

        gb_stats.merge_bucketed.fetch_add(1, std::memory_order_relaxed);
        gb_stats.merge_buckets.fetch_add(static_cast<long long>(nb), std::memory_order_relaxed);
        // Each bucket's exact size, so its columns are sized once (one segment each,
        // doubling geometry) instead of growing segment by segment under the scatter.
        std::vector<size_t> fill(nb, 0);
        {
            const uint64_t bmask = static_cast<uint64_t>(nb - 1);
            for (const GBPartData& P : list)
                for (size_t e = 0; e < P.size(); ++e)
                    fill[(key_route(P.hashes[e]) >> kGBMergeBucketShift) & bmask] += 1;
        }
        std::vector<GBPartData> frag(nb);
        for (size_t b = 0; b < nb; ++b) {
            ready_partition(g, frag[b]);
            frag[b].hint_rows(fill[b]);
        }
        // Each source's KEY COLUMNS outlive the scatter (the buckets reference them);
        // everything else of the source — index, hashes, lanes, distinct pairs — is
        // released as soon as it has been scattered.
        std::vector<std::vector<GroupKeyColumn>> key_sources(list.size());
        {
            ScatterScratch sc;
            for (size_t i = 0; i < list.size(); ++i) {
                if (!scatter_into(g, list[i], static_cast<uint32_t>(i), frag, nb, sc, err))
                    return;
                key_sources[i] = std::move(list[i].keycols);
                list[i] = GBPartData();
            }
        }
        list.clear();
        if (prof) merge_ns += gb_prof_now() - t0;
        for (size_t b = 0; b < nb; ++b) {
            if (frag[b].size() == 0) continue;
            if (prof) t0 = gb_prof_now();
            GBPartition merged;
            ready_partition(g, merged);
            // Bucket bits are hash-uniform: each holds ~1/nb of the sketch's groups.
            const size_t bgroups = std::min(frag[b].size(), g.merge_groups_bound / nb + 1);
            merged.hint_rows(bgroups);
            merged.index.reserve(bgroups);
            if (!merge_probe(g, merged, frag[b], ge, err)) return;
            frag[b] = GBPartData();
            if (prof) merge_ns += gb_prof_now() - t0;
            finish_and_emit(g, merged, &key_sources, out_morsels, err);
            if (err.code != 0) return;
        }
        if (prof) gb_fin_merge_ns.fetch_add(merge_ns, std::memory_order_relaxed);
    }

    // Copies of fixed-width lane ranges that are not one segment (see lane_view).
    struct GBLaneScratch {
        std::vector<int64_t> rows, valid, i64;
        std::vector<double> f64, f64sq, f64y, f64yy, f64xy;
        std::vector<__int128> i128;
        std::vector<GBStrExt> sext;
        std::vector<GBMinMaxRec> mm;
    };

    // Read-only view of spec `s`'s lanes in `P` over groups [start, start+n) — what
    // emit_lane_column consumes. A range inside one segment of every lane (a hinted
    // merge, doubling geometry) is a plain pointer into it; anything else is copied
    // into `sc`, which must outlive the view's use.
    GBLaneView lane_view(const GroupByGlobal& g, GBPartData& P, size_t s, size_t start,
                         size_t n, GBLaneScratch& sc) {
        const GBKind kind = g.kinds[s];
        const GBLanes& L = P.lanes[s];
        GBLaneView lv;
        if (kind == GBKind::Rows) {
            lv.rows = P.grows.span(start, n, sc.rows);
        } else if (kind == GBKind::ArrayAgg) {
            lv.aa = const_cast<GBArrayAggState*>(L.aa.data()) + start;
            lv.aa_spec = &specs[s];
        } else if (kind == GBKind::CidrAgg) {
            // No `valid` lane (see gb_lanes_resize) — never NULL.
            lv.cidr = const_cast<opteryx::roaring32::Roaring32*>(L.cidr.data()) + start;
        } else if (kind == GBKind::Quantile) {
            // No `valid` lane (Quantile never allocates one — see
            // gb_lanes_resize); null-ness is each state's own size==0.
            lv.quantile = const_cast<opteryx::ungrouped::QuantileState*>(
                L.quantile.data()) + start;
            lv.pct_spec = &specs[s];
        } else if (kind == GBKind::QuantileShared) {
            // The owner spec's buffers in this same partition (quantile_owner,
            // checked at capture), read with THIS spec's p and direction. Specs
            // emit one after another per chunk, so the reads never overlap.
            const GBLanes& O = P.lanes[static_cast<size_t>(specs[s].quantile_owner)];
            lv.quantile = const_cast<opteryx::ungrouped::QuantileState*>(
                O.quantile.data()) + start;
            lv.pct_spec = &specs[s];
        } else if (kind == GBKind::MinMaxPair || kind == GBKind::MinMaxPartner) {
            // The pair's record — a partner's is its owner's in this same partition
            // (minmax_partner, checked at capture) — read in THIS spec's direction.
            const GBLanes& O = kind == GBKind::MinMaxPair
                ? L : P.lanes[static_cast<size_t>(specs[s].minmax_partner)];
            lv.mm = O.mm.span(start, n, sc.mm);
            lv.mm_max = specs[s].fn == AggFn::Max;
        } else if (kind == GBKind::ApproxCountDistinct) {
            // No `valid` lane either — never NULL (see emit_lane_column).
            lv.hll = L.hll.data() + start;
        } else if (kind == GBKind::ApproxPercentile) {
            // No `valid` lane: null-ness is each digest's own td_size()==0.
            lv.td = const_cast<TDigestPtr*>(L.td.data()) + start;
            lv.pct_spec = &specs[s];
        } else {
            lv.valid = L.valid.span(start, n, sc.valid);
            if (!L.i64.empty())   lv.i64   = L.i64.span(start, n, sc.i64);
            if (!L.f64.empty())   lv.f64   = L.f64.span(start, n, sc.f64);
            if (!L.f64sq.empty()) lv.f64sq = L.f64sq.span(start, n, sc.f64sq);
            if (!L.f64y.empty())  lv.f64y  = L.f64y.span(start, n, sc.f64y);
            if (!L.f64yy.empty()) lv.f64yy = L.f64yy.span(start, n, sc.f64yy);
            if (!L.f64xy.empty()) lv.f64xy = L.f64xy.span(start, n, sc.f64xy);
            if (!L.i128.empty())  lv.i128  = L.i128.span(start, n, sc.i128);
            if (!L.sext.empty())  lv.sext  = L.sext.span(start, n, sc.sext);
        }
        return lv;
    }

    // An aggregate kind whose emit_lane_column is a PURE read of its lanes. The
    // others (ARRAY_AGG / CIDR_AGG / MEDIAN / APPROX_*) hand emit mutable state, so
    // emitting their lane once to select on and again for the winners is not
    // allowed — and none of them is an ORDER BY key the compiler arms.
    static bool topk_key_kind_pure(GBKind k) {
        switch (k) {
            case GBKind::ArrayAgg: case GBKind::CidrAgg: case GBKind::Quantile:
            case GBKind::QuantileShared:
            case GBKind::ApproxCountDistinct: case GBKind::ApproxPercentile:
                return false;
            default:
                return true;
        }
    }

    // COUNT(DISTINCT) TOP-K CUT. When the armed top-k ranks first by a COUNT(DISTINCT),
    // largest first, a group's queued pairs bound its count from above: repeats only
    // inflate them. A group whose bound is under the k-th best exact count cannot win,
    // so its pairs are dropped instead of deduplicated and its count reads 0, which
    // ranks it below k groups that are final. Equality never cuts: a later key may
    // decide it. Returns the leading spec, or -1 when the cut does not apply.
    int cd_lead(const GroupByGlobal& g) const {
        if (topk_k == 0 || topk_keys.empty() || topk_keys[0].ascending) return -1;
        const size_t s = topk_keys[0].col_idx;
        if (s >= specs.size() || g.kinds[s] != GBKind::CountDistinct || specs[s].distinct_operand)
            return -1;
        return static_cast<int>(s);
    }
    // The same cut when the armed top-k ranks first by COUNT(*), largest first: row counts
    // are exact before any pair is deduplicated, so only the winners' pairs need be.
    bool cd_by_rows(const GroupByGlobal& g) const {
        return topk_k != 0 && !topk_keys.empty() && !topk_keys[0].ascending
               && topk_keys[0].col_idx < specs.size()
               && g.kinds[topk_keys[0].col_idx] == GBKind::Rows;
    }
    // Pairs a cut could drop from `P`.
    size_t cd_pairs(const GBPartData& P) const {
        size_t n = 0;
        for (size_t s = 0; s < P.cd.size(); ++s)
            if (!specs[s].distinct_operand) n += P.cd[s].size();
        return n;
    }
    // Before the sources of `merged` fold into it (ges[i]: source i's group -> merged
    // group; they hold ALL its rows and pairs), drop the pairs of groups that cannot win.
    template <class Src, class Ge>
    void cd_cut_sources(GroupByGlobal& g, size_t merged_groups, size_t n, Src&& src, Ge&& ge) {
        const int lead = cd_lead(g);
        std::vector<int64_t> bound;
        if (lead < 0) {
            bound.assign(merged_groups, 0);
            for (size_t i = 0; i < n; ++i) {
                const GBPartData& P = src(i);
                for (size_t e = 0; e < P.size(); ++e) bound[ge(i)[e]] += P.grows[e];
            }
            cd_raise_floor(g, bound.data(), merged_groups);
        }
        const int64_t floor = g.cd_floor.load(std::memory_order_relaxed);
        if (floor <= 1) return;   // every group with a pair reaches 1
        if (lead >= 0) {
            bound.assign(merged_groups, 0);
            for (size_t i = 0; i < n; ++i)
                for (uint32_t e : src(i).cd[static_cast<size_t>(lead)].pair_gid) bound[ge(i)[e]] += 1;
        }
        for (size_t i = 0; i < n; ++i) cd_drop(src(i), ge(i), bound, floor);
    }
    // Drop the pairs of `src` whose merged group (ge) is bounded under `floor`.
    void cd_drop(GBPartData& src, const uint32_t* ge, const std::vector<int64_t>& bound,
                 int64_t floor) {
        size_t cut = 0;
        for (size_t s = 0; s < src.cd.size(); ++s) {
            if (specs[s].distinct_operand) continue;
            GBCountDistinct& C = src.cd[s];
            const size_t np = C.size();
            const bool wide = !C.pair_vhi.empty();
            size_t n = 0;
            for (size_t i = 0; i < np; ++i) {
                const uint32_t e = C.pair_gid[i];
                C.pair_gid[n] = e;
                C.pair_vhash[n] = C.pair_vhash[i];
                if (wide) C.pair_vhi[n] = C.pair_vhi[i];
                n += bound[ge[e]] >= floor;
            }
            C.pair_gid.resize(n);
            C.pair_vhash.resize(n);
            if (wide) C.pair_vhi.resize(n);
            cut += np - n;
        }
        gb_stats.cd_cut_pairs.fetch_add(static_cast<long long>(cut), std::memory_order_relaxed);
    }
    // Offer settled counts to the k-th best.
    void cd_raise_floor(GroupByGlobal& g, const int64_t* counts, size_t n) {
        const int64_t floor = g.cd_floor.load(std::memory_order_relaxed);
        std::vector<int64_t> up;
        for (size_t i = 0; i < n; ++i) if (counts[i] > floor) up.push_back(counts[i]);
        if (up.size() > topk_k) {
            std::nth_element(up.begin(), up.begin() + static_cast<std::ptrdiff_t>(topk_k - 1),
                             up.end(), std::greater<int64_t>());
            up.resize(topk_k);
        }
        if (up.empty()) return;
        std::lock_guard<std::mutex> lk(g.mtx);
        auto& h = g.cd_best;
        for (int64_t c : up) {
            if (h.size() == topk_k) {
                if (c <= h.front()) continue;
                std::pop_heap(h.begin(), h.end(), std::greater<int64_t>());
                h.back() = c;
            } else {
                h.push_back(c);
            }
            std::push_heap(h.begin(), h.end(), std::greater<int64_t>());
        }
        if (h.size() == topk_k) g.cd_floor.store(h.front(), std::memory_order_relaxed);
    }
    void cd_raise_floor(GroupByGlobal& g, GBPartData& merged, int lead) {
        std::vector<int64_t> tmp;
        cd_raise_floor(g, merged.lanes[static_cast<size_t>(lead)].valid.span(0, merged.size(), tmp),
                       merged.size());
    }

    // TOP-K SELECTION (armed sinks only; see topk_keys). Cuts `merged` down to its
    // top topk_k groups by the ORDER BY aggregate keys, IN PLACE:
    //   * the winners' lane state is SWAPPED into groups [0, n) — moved, never
    //     recomputed, so every aggregate kind (digests, bitmaps, lists included)
    //     emits bit-identically to the un-armed path;
    //   * merged.keycols is replaced by the winners' key values, gathered ONCE and
    //     only for them (from key_sources when the radix merge left references).
    // Ranking uses draken's own sort keys and comparator (build_sort_keys +
    // sort_perm — the ones the HeapSort above uses), over the aggregate columns as
    // emit_lane_column produces them, so NULL/NaN/-0.0 placement cannot drift from
    // the final sort. Returns the surviving group count n (winners in ascending
    // group order); 0 with err set on failure.
    size_t topk_select(const GroupByGlobal& g, GBPartData& merged,
                       const std::vector<std::vector<GroupKeyColumn>>* key_sources,
                       ErrCtx& err) {
        const size_t total = merged.size();
        const uint32_t N = static_cast<uint32_t>(total);
        const size_t k = topk_k;
        // 1. The ORDER BY aggregate columns, full range, as one morsel.
        auto km = std::make_shared<CxxMorsel>();
        km->zero_col_rows = N;
        std::vector<SortKeySpec> kspec;
        kspec.reserve(topk_keys.size());
        for (const SortKeySpec& tk : topk_keys) {
            const size_t s = tk.col_idx;
            if (s >= specs.size() || !topk_key_kind_pure(g.kinds[s])) {
                err.code = 1;
                err.msg = "GROUP BY top-k fusion armed on an ORDER BY aggregate it cannot "
                          "rank (invalid spec or state-consuming aggregate) — compiler "
                          "invariant violated";
                return 0;
            }
            kspec.push_back(SortKeySpec{km->columns.size(), tk.ascending, tk.nulls_first});
            GBLaneScratch sc;
            km->columns.push_back(emit_lane_column(g.meta[s], g.kinds[s],
                                                   lane_view(g, merged, s, 0, N, sc), N, err));
            if (err.code != 0) return 0;
        }
        // 2. Rank: the top k by the exact comparator the final sort uses.
        std::vector<SortKeyColumn> keys;
        if (!build_sort_keys({km}, kspec, keys, err)) return 0;
        std::vector<uint32_t> perm(total);
        for (uint32_t i = 0; i < N; ++i) perm[i] = i;
        sort_perm(keys, perm, k, 1u);   // partial sort: perm[0, k) is the top k
        std::vector<uint32_t> win(perm.begin(), perm.begin() + static_cast<std::ptrdiff_t>(k));
        // A k-th under the COUNT(DISTINCT) floor cannot be in the answer, nor can its
        // ties - which are every group the cut set to 0.
        std::vector<int64_t> kth_count;
        const int lead = cd_lead(g);
        const bool kth_loses = lead >= 0
            && merged.lanes[static_cast<size_t>(lead)].valid.span(perm[k - 1], 1, kth_count)[0]
                   < g.cd_floor.load(std::memory_order_relaxed);
        if (topk_ties && !kth_loses) {
            // The ORDER BY continues onto a group key, so the tie among groups equal
            // to the k-th on the aggregate keys is broken ABOVE — keep all of them.
            // perm[k, N) holds no row ordered before the k-th, so a row there is tied
            // with it exactly when the k-th is not ordered before it either.
            const SortKeyCmp cmp{keys};
            const uint32_t kth = perm[k - 1];
            for (size_t j = k; j < total; ++j) {
                if (!cmp(kth, perm[j])) win.push_back(perm[j]);
            }
        }
        // Ascending group order: the in-place swap below needs it (win[i] >= i, so a
        // swap never displaces a winner not yet moved), and it keeps the key gather
        // and lane moves walking forward through memory.
        std::sort(win.begin(), win.end());
        const size_t n = win.size();
        // 3. Winners' key values — the only key bytes this partition copies.
        GBPartData gathered;
        type_keycols(gathered, g.key_meta);
        for (size_t kc = 0; kc < gathered.keycols.size(); ++kc) {
            GroupKeyColumn& col = gathered.keycols[kc];
            for (uint32_t w : win) {
                if (key_sources == nullptr) {
                    col.append_from(merged.keycols[kc], w, err);
                } else {
                    const uint64_t ref = merged.keyref[w];
                    col.append_from((*key_sources)[ref >> 32][kc],
                                    static_cast<size_t>(ref & 0xFFFFFFFFu), err);
                }
                if (err.code != 0) return 0;
            }
        }
        merged.keycols = std::move(gathered.keycols);
        // 4. Winners' lane state into groups [0, n).
        for (size_t i = 0; i < n; ++i) {
            const size_t w = win[i];
            if (w == i) continue;
            for (GBLanes& L : merged.lanes) gb_lanes_swap(L, i, w);
            if (!merged.grows.empty()) std::swap(merged.grows[i], merged.grows[w]);
        }
        gb_stats.topk_pruned.fetch_add(1, std::memory_order_relaxed);
        return n;
    }

    // Fold the distinct-operand pairs, then emit `merged` in chunk_rows morsels.
    // `key_sources` null: key values are in merged.keycols. Non-null: merged.keyref
    // locates each group's values in those sources, and each chunk's key columns
    // are gathered from them — the ONE copy a group's key values make in finalize.
    // An armed top-k sink first cuts `merged` to its winners (topk_select), which
    // leaves their keys in merged.keycols — so the emit below reads those.
    void finish_and_emit(GroupByGlobal& g, GBPartData& merged,
                         const std::vector<std::vector<GroupKeyColumn>>* key_sources,
                         std::vector<MorselPtr>& out_morsels, ErrCtx& err) {
        const size_t nspecs = specs.size();
        const bool prof = gb_finalize_prof_on();
        // Repartitioned COUNT(DISTINCT): the merge carried no pairs for these specs;
        // the count was settled in cd_repartition, keyed by group hash.
        for (size_t s = 0; s < nspecs && s < g.cd_repart.size(); ++s) {
            if (!g.cd_repart[s]) continue;
            GBLanes& L = merged.lanes[s];
            const std::vector<int64_t>& cnt = g.cd_count[s];
            for (size_t m = 0; m < merged.size(); ++m) {
                int64_t id;
                L.valid[m] = g.cd_dir.lookup_fast(merged.hashes[m], id)
                                 ? cnt[static_cast<size_t>(id)] : 0;
            }
        }
        // SUM/AVG/STDDEV/MEDIAN(DISTINCT): every worker's pairs are merged now, so
        // each distinct (group, value) is present exactly once — fold them in.
        for (size_t s = 0; s < nspecs; ++s) {
            if (!specs[s].distinct_operand) continue;
            if (!gb_fold_distinct(merged.lanes[s], g.kinds[s], g.meta[s].is_float,
                                  g.meta[s].type == DRAKEN_UINT64,
                                  merged.cd[s], err))
                return;
            merged.cd[s] = GBCountDistinct();
        }
        // Emit chunk_rows-group morsels — lanes are contiguous vectors, so a
        // chunk is a plain slice.
        size_t total = merged.size();
        if (topk_k > 0 && total > topk_k) {
            total = topk_select(g, merged, key_sources, err);
            if (err.code != 0) return;
            key_sources = nullptr;   // the winners' keys now live in merged.keycols
        }
        for (size_t start = 0; start < total; start += chunk_rows) {
            uint32_t n = static_cast<uint32_t>(std::min(chunk_rows, total - start));
            auto m = std::make_shared<CxxMorsel>();
            m->zero_col_rows = n;
            // Group-key columns: materialize a contiguous [start, start+n) slice of
            // each per-group key store (GroupKeyColumn) into the output morsel. Only
            // the emitted keys have a store — a hash-only key has no column here.
            const uint64_t prof_tk = prof ? gb_prof_now() : 0;
            if (key_sources == nullptr) {
                for (size_t k = 0; k < merged.keycols.size(); ++k) {
                    m->columns.push_back(jpc_emit_range(merged.keycols[k], start, n, err));
                    if (err.code != 0) return;
                    m->names.push_back(store_names[k]);
                }
            } else {
                // One typed gather per key column from the sources, straight into the
                // output (R5).
                size_t nk = 0;
                for (const auto& sc : *key_sources) nk = std::max(nk, sc.size());
                for (size_t k = 0; k < nk; ++k) {
                    m->columns.push_back(gather_key_column(*key_sources, merged.keyref, start, n, k, err));
                    if (err.code != 0) return;
                    m->names.push_back(store_names[k]);
                }
            }
            const uint64_t prof_tl = prof ? gb_prof_now() : 0;
            if (prof) gb_fin_keys_ns.fetch_add(prof_tl - prof_tk,
                                               std::memory_order_relaxed);
            for (size_t s = 0; s < nspecs; ++s) {
                GBLaneScratch sc;
                m->columns.push_back(emit_lane_column(g.meta[s], g.kinds[s],
                                                      lane_view(g, merged, s, start, n, sc),
                                                      n, err));
                if (err.code != 0) return;
                m->names.push_back(specs[s].name);
            }
            if (prof) gb_fin_lanes_ns.fetch_add(gb_prof_now() - prof_tl,
                                                std::memory_order_relaxed);
            out_morsels.push_back(std::move(m));
        }
    }

    // The statistics seed as queued partitions, one per hash partition it touches -
    // as if one more worker had flushed. Keys are hashed by the SAME path as sunk
    // rows (a typed key morsel through compute_row_hashes), so a seeded group and a
    // sunk group with equal keys merge into one. With no morsel sunk, the seed
    // types the sink (key, operand metadata); otherwise its types must equal the
    // captured ones - a disagreement means plan and scan describe different
    // columns, which fails, never merges.
    bool queue_seed(GroupByGlobal& g, ErrCtx& err) {
        const size_t NK = key_idx.size();
        const size_t S = specs.size();
        const size_t G = seed.groups;
        auto fail = [&err](const char* msg) {
            err.code = 1;
            err.msg = msg;
            return false;
        };
        std::vector<AggColMeta> meta(S);
        std::vector<GBKind> kinds(S);
        bool has_rows = false;
        for (size_t s = 0; s < S; ++s) {
            if (specs[s].col_idx == kAggNoOperand) {
                kinds[s] = GBKind::Rows;
                has_rows = true;
                continue;
            }
            meta[s].type = seed.partials[s].type;   // group 0: every group carries the same
            meta[s].captured = true;
            kinds[s] = gb_kind_of(specs[s], meta[s]);
            if (kinds[s] != GBKind::Valid && kinds[s] != GBKind::SumI
                    && kinds[s] != GBKind::AvgI && kinds[s] != GBKind::MinMaxNum
                    && kinds[s] != GBKind::MinMaxPair && kinds[s] != GBKind::MinMaxPartner)
                return fail("GROUP BY statistics seed over an aggregate kind statistics "
                            "cannot answer — fail loud");
            if (!minmax_pair_check(specs, s, meta[s], err)) return false;
        }
        if (!g.init) {
            g.key_meta.assign(NK, KeyColMeta{});
            for (size_t k = 0; k < NK; ++k) {
                g.key_meta[k].type = seed.key_types[k];
                g.key_meta[k].captured = true;
            }
            g.meta = meta;
            g.kinds = kinds;
            g.has_rows = has_rows;
            g.init = true;
        } else {
            for (size_t k = 0; k < NK; ++k) {
                if (g.key_meta[k].type != seed.key_types[k] || g.key_meta[k].logical != nullptr)
                    return fail("GROUP BY statistics seed was planned for a different key "
                                "type than the scan decodes — fail loud");
            }
            for (size_t s = 0; s < S; ++s) {
                if (kinds[s] == GBKind::Rows) continue;
                if (g.meta[s].type != meta[s].type || g.kinds[s] != kinds[s])
                    return fail("GROUP BY statistics seed was planned for a different "
                                "operand type than the scan decodes — fail loud");
            }
        }

        // The seed's keys as a typed morsel, in key_idx order (the multi-key mix
        // is order-sensitive), hashed exactly as sink() hashes a morsel.
        auto keys = std::make_shared<CxxMorsel>();
        std::vector<int64_t> vals(G);
        std::vector<uint8_t> ok(G);
        std::vector<size_t> cols(NK);
        for (size_t k = 0; k < NK; ++k) {
            for (size_t i = 0; i < G; ++i) {
                vals[i] = seed.key_vals[i * NK + k];
                ok[i] = seed.key_ok[i * NK + k];
            }
            keys->columns.push_back(emit_fixed_column(vals.data(), ok.data(),
                                                      static_cast<uint32_t>(G),
                                                      seed.key_types[k], nullptr, err));
            if (err.code != 0) return false;
            keys->names.push_back(std::string());
            cols[k] = k;
        }
        keys->zero_col_rows = static_cast<uint32_t>(G);
        std::vector<K> hashes;
        if (!compute_key_ids(keys, cols, hashes, err, key_pack)) return false;

        // Heap: 64 partitions hold their front maps inline (hundreds of KB), and a macOS
        // worker thread's whole stack is 512 KiB.
        const auto parts_owner =
            std::make_unique_for_overwrite<std::array<GBPartition, kGBParts>>();
        std::array<GBPartition, kGBParts>& parts = *parts_owner;
        std::array<bool, kGBParts> touched{};
        for (size_t i = 0; i < G; ++i) {
            const K h = hashes[i];
            const size_t p = gb_part(h);
            GBPartition& P = parts[p];
            if (!touched[p]) {
                // index-only: the merge probes a queued partition's CarcharIndex
                // directly (see flush_locals' promote_* before it queues one).
                P.use_mid = false;
                P.use_parvi = false;
                ready_partition(g, P);
                touched[p] = true;
            }
            int64_t gid;
            if (P.index.find_or_insert_id(h, static_cast<int64_t>(P.hashes.size()), gid)) {
                P.hashes.push_back(h);
                for (size_t j = 0; j < store_key_pos.size(); ++j) {
                    P.keycols[j].append_row(keys->columns[store_key_pos[j]].view,
                                            static_cast<uint32_t>(i), err,
                                            "GROUP BY statistics seed key");
                    if (err.code != 0) return false;
                }
                grow_lanes(g, P);
            }
            const AggSeed* part = &seed.partials[i * S];
            if (g.has_rows) P.grows[gid] += part[0].rows;   // one shared COUNT(*) lane
            for (size_t s = 0; s < S; ++s) {
                const AggSeed& a = part[s];
                GBLanes& L = P.lanes[s];
                switch (kinds[s]) {
                    case GBKind::Rows:
                        break;
                    case GBKind::Valid:
                        L.valid[gid] += a.valid;
                        break;
                    case GBKind::SumI: {
                        const __int128 lim = INT64_MAX;
                        if (a.sum > lim || a.sum < -lim - 1
                                || __builtin_add_overflow(L.i64[gid], static_cast<int64_t>(a.sum),
                                                          &L.i64[gid]))
                            return fail("SUM overflow: exact integer sum exceeds "
                                        "INT64 — fail loud, never a wrapped answer");
                        L.valid[gid] += a.valid;
                        break;
                    }
                    case GBKind::AvgI:
                        L.i128[gid] += a.sum;
                        L.valid[gid] += a.valid;
                        break;
                    case GBKind::MinMaxNum: {
                        if (!a.any_extreme) break;   // no non-null value: nothing to offer
                        const bool want_max = specs[s].fn == AggFn::Max;
                        const int64_t v = want_max ? a.max : a.min;
                        const uint64_t kk = agg2_seed_order_key(a.type, v);
                        if (L.valid[gid] == 0 || (want_max ? kk > L.mkey[gid] : kk < L.mkey[gid])) {
                            L.mkey[gid] = kk;
                            L.i64[gid] = v;
                        }
                        L.valid[gid] += a.valid;
                        break;
                    }
                    case GBKind::MinMaxPair: {
                        if (!a.any_extreme) break;   // no non-null value: nothing to offer
                        // gb_mm_key, not agg2_seed_order_key: the record's raw values
                        // are recovered by gb_mm_raw, its exact inverse.
                        const uint64_t kmin = gb_mm_key(meta[s].type, a.min);
                        const uint64_t kmax = gb_mm_key(meta[s].type, a.max);
                        GBMinMaxRec& m = L.mm[gid];
                        const bool first = m.valid == 0;
                        m.min_key = (first || kmin < m.min_key) ? kmin : m.min_key;
                        m.max_key = (first || kmax > m.max_key) ? kmax : m.max_key;
                        m.valid += a.valid;
                        break;
                    }
                    case GBKind::MinMaxPartner:
                        break;   // the owner spec's record took both extremes
                    default:
                        return fail("GROUP BY statistics seed over an aggregate kind "
                                    "statistics cannot answer — fail loud");
                }
            }
        }
        for (size_t p = 0; p < kGBParts; ++p)
            if (touched[p]) g.pending[p].push_back(std::move(static_cast<GBPartData&>(parts[p])));
        return true;
    }

    // ---- R9 ticket mode ---------------------------------------------------------------
    // Shapes the ticket path handles: every spec a row kind or COUNT(*), no seed, and a
    // merge width the paper's own numbers favour.
    bool ticket_eligible(const GroupByGlobal& g, const GroupByLocal& l) const {
        return l.row_kinds_only && seed.groups == 0 && g.exec_dop >= 1
            && g.exec_dop <= kGBTicketMaxDop && !key_idx.empty();
    }

    // Create the shared table (g.mtx held) sized from `est` groups; the stored keys'
    // widths come from the first worker's typed store.
    void ticket_create(GroupByGlobal& g, GroupByLocal& l, uint64_t est) {
        std::vector<size_t> es;
        for (const GroupKeyColumn& c : l.parts[0].keycols) es.push_back(c.elem_size);
        g.ticket = std::make_unique<GBTicketTable>(est, es);
        g.ticket_decided = true;
    }

    // Join the table this worker: a worker id for its arenas, lanes hinted to the
    // table's ticket limit (one segment each — the lane updates stay flat pointers).
    void ticket_join(GroupByGlobal& g, GroupByLocal& l) {
        l.tcur = GBTicketTable::Cursor{};
        l.tcur.wid = g.ticket_workers++;
        l.ticket_mode = 1;
        l.tl = GBPartData();
        l.tl.lanes.resize(specs.size());
        l.tl.hint_rows(g.ticket->ticket_limit);
        l.tl_rows = 0;
        l.tl_arena.clear();
        l.tl_arena.resize(l.parts[0].keycols.size());
        gb_stats.ticket_sinks.fetch_add(1, std::memory_order_relaxed);
    }

    // Decision at a worker's first morsel: the planner's estimate decides, once per
    // query; every worker makes the same call (the inputs are the query's).
    void ticket_decide(GroupByGlobal& g, GroupByLocal& l) {
        if (!ticket_eligible(g, l) || l.da_mode == 1 || planner_ndv <= 0
                || static_cast<uint64_t>(planner_ndv) > kGBTicketMaxGroups) {
            l.ticket_mode = -1;
            return;
        }
        std::lock_guard<std::mutex> lk(g.mtx);
        if (!g.ticket) {
            publish_meta(g, l);
            ticket_create(g, l, static_cast<uint64_t>(planner_ndv));
        }
        ticket_join(g, l);
    }

    // Write a new ticket's key values (the slot's winner only).
    inline bool ticket_store_keys(GroupByGlobal& g, GroupByLocal& l, const MorselPtr& in,
                                  uint32_t row, uint32_t t, ErrCtx& err) {
        GBTicketTable& T = *g.ticket;
        for (size_t j = 0; j < T.key_raw.size(); ++j) {
            const DrakenVector& v = in->columns[store_col_idx[j]].view;
            const bool is_null = v.validity != nullptr && !((v.validity[row >> 3] >> (row & 7)) & 1u);
            const size_t es = T.key_es[j];
            uint8_t* dst = T.key_raw[j].get() + static_cast<size_t>(t) * es;
            if (is_null) {
                T.key_null[j][t] = 1;
                std::memset(dst, 0, es);
                continue;
            }
            const uint32_t phys = v.selection[row];
            const DrakenType kt = l.parts[0].keycols[j].type;
            if (gb_key_is_bool(kt)) {
                *dst = gb_read_bool_bit(v, phys);
            } else if (gb_key_is_string(kt)) {
                const auto* sa = static_cast<const DrakenStringArena*>(v.data);
                const DrakenStringSlot* slot = &sa->slots[phys];
                DrakenStringSlot rebased;
                if (str_is_inline(slot)) {
                    rebased = *slot;
                } else {
                    const uint32_t slen = str_length(slot);
                    const uint64_t off = l.tl_arena[j].put(str_data(slot, sa->arena), slen);
                    if (off + slen > UINT32_MAX) {
                        err.code = 1;
                        err.msg = "GROUP BY ticket key store: one worker's long-string key bytes "
                                  "exceed the 4 GB a string slot can address — fail loud";
                        return false;
                    }
                    str_clone_with_offset(&rebased, slot, static_cast<uint32_t>(off));
                }
                std::memcpy(dst, &rebased, sizeof(DrakenStringSlot));
            } else {
                std::memcpy(dst, static_cast<const uint8_t*>(v.data) + static_cast<size_t>(phys) * es, es);
            }
        }
        return true;
    }

    // Pass B + C through the ticket table. False with err clear = the table filled and
    // this morsel was NOT recorded (the worker is now partitioned).
    bool ticket_sink(GroupByGlobal& g, GroupByLocal& l, const MorselPtr& in, uint32_t rows,
                     ErrCtx& err) {
        GBTicketTable& T = *g.ticket;
        if (T.full.load(std::memory_order_relaxed)) { l.ticket_mode = -1; return false; }
        GROUPBY_TEL_START(_tkB_t0);
        l.t_ent.resize(rows);
        uint32_t* te = l.t_ent.data();
        const K* mkh = l.mk_hash.data();
        uint32_t maxt = l.tl_rows;
        // A row whose hash equals the previous row's is that row's group (groups are
        // identified by hash): reuse its ticket and skip the shared-table probe.
        K prev_h{};
        uint32_t prev_t = 0;
        bool have_prev = false;
        for (uint32_t i = 0; i < rows; ++i) {
            if (have_prev && mkh[i] == prev_h) {
                te[i] = prev_t;
                continue;
            }
            bool is_new;
            const uint32_t t = T.find_or_insert(mkh[i], l.tcur, is_new);
            if (t == kGBTicketNone) {
                // Full. Groups this morsel already minted exist with zero lanes; their
                // rows now go to the partitions and ticket_collect folds the two.
                l.ticket_mode = -1;
                return false;
            }
            if (is_new) {
                GB_R4_FEED(l, mkh[i]);
                if (!ticket_store_keys(g, l, in, i, t, err)) return false;
            }
            te[i] = t;
            if (t >= maxt) maxt = t + 1;
            prev_h = mkh[i];
            prev_t = t;
            have_prev = true;
        }
        if (maxt > l.tl_rows) {
            l.tl_rows = maxt;
            if (l.has_rows) l.tl.grows.resize(maxt);
            for (size_t s2 = 0; s2 < specs.size(); ++s2) gb_lanes_resize(l.tl.lanes[s2], l.kinds[s2], maxt);
        }
        GROUPBY_TEL_ACCUM(gb_stats.probe_ns, _tkB_t0);
        GROUPBY_TEL_START(_tkC_t0);
        if (l.has_rows) {
            if (int64_t* gp = l.tl.grows.run_ptr(0, l.tl_rows)) {
                for (uint32_t i = 0; i < rows; ++i) gp[te[i]] += 1;
            } else {
                for (uint32_t i = 0; i < rows; ++i) l.tl.grows[te[i]] += 1;
            }
        }
        for (size_t s2 = 0; s2 < specs.size(); ++s2) {
            const GBKind kind = l.kinds[s2];
            if (kind == GBKind::Rows) continue;
            GBLanes* L = &l.tl.lanes[s2];
            const DrakenVector& dv = in->columns[static_cast<size_t>(specs[s2].col_idx)].view;
            const bool want_max = specs[s2].fn == AggFn::Max;
            GBFlatLanes fl;
            const bool ok = gb_flat_lanes(*L, l.tl_rows, fl)
                ? gb_apply_row_kind(kind, want_max, l.meta[s2].is_float, dv, rows,
                                    [f = &fl, te](uint32_t i) { return GBRowRef<GBFlatLanes>{f, te[i]}; },
                                    err)
                : gb_apply_row_kind(kind, want_max, l.meta[s2].is_float, dv, rows,
                                    [L, te](uint32_t i) { return GBRowLane{L, te[i]}; }, err);
            if (!ok) return false;
        }
        GROUPBY_TEL_ACCUM(gb_stats.apply_ns, _tkC_t0);
        return true;
    }

    // Fold one worker's ticket lanes into dst for the tickets sel[0..n) (each < W's lane
    // size), dst row = ge[ticket]. The row kinds only — ticket_eligible guarantees it.
    void ticket_fold(const GroupByGlobal& g, GBPartData& dst, const GBPartData& W, uint32_t wrows,
                     const uint32_t* ge, const uint32_t* sel, uint32_t n) {
        if (g.has_rows && !W.grows.empty()) {
            const int64_t* src = W.grows.run_ptr(0, wrows);
            for (uint32_t ii = 0; ii < n; ++ii) {
                const uint32_t t = sel[ii];
                dst.grows[ge[t]] += src != nullptr ? src[t] : W.grows[t];
            }
        }
        for (size_t s2 = 0; s2 < specs.size(); ++s2) {
            const GBKind kind = g.kinds[s2];
            if (kind == GBKind::Rows) continue;
            const GBLanes& S = W.lanes[s2];
            GBLanes& D = dst.lanes[s2];
            // No state: a partner (its owner's record is folded) or no row reached it.
            if (S.valid.empty() && S.mm.empty()) continue;
            const bool want_max = specs[s2].fn == AggFn::Max;
            for (uint32_t ii = 0; ii < n; ++ii) {
                const uint32_t t = sel[ii];
                const uint32_t m = ge[t];
                switch (kind) {
                    case GBKind::Valid:
                        D.valid[m] += S.valid[t];
                        break;
                    case GBKind::SumI:
                        D.i64[m] += S.i64[t];
                        D.valid[m] += S.valid[t];
                        break;
                    case GBKind::AvgI:
                        D.i128[m] += S.i128[t];
                        D.valid[m] += S.valid[t];
                        break;
                    case GBKind::SumF:
                    case GBKind::AvgF:
                        D.f64[m] += S.f64[t];
                        D.valid[m] += S.valid[t];
                        break;
                    case GBKind::MinMaxNum:
                        if (S.valid[t] == 0) break;
                        if (D.valid[m] == 0 || (want_max ? S.mkey[t] > D.mkey[m] : S.mkey[t] < D.mkey[m])) {
                            D.mkey[m] = S.mkey[t];
                            D.i64[m] = S.i64[t];
                        }
                        D.valid[m] += S.valid[t];
                        break;
                    case GBKind::MinMaxPair: {
                        const GBMinMaxRec& sr = S.mm[t];
                        if (sr.valid == 0) break;
                        GBMinMaxRec& dr = D.mm[m];
                        const bool first = dr.valid == 0;
                        dr.min_key = (first || sr.min_key < dr.min_key) ? sr.min_key : dr.min_key;
                        dr.max_key = (first || sr.max_key > dr.max_key) ? sr.max_key : dr.max_key;
                        dr.valid += sr.valid;
                        break;
                    }
                    default:
                        break;   // unreachable: ticket_eligible admits the row kinds only
                }
            }
        }
    }

    // Append ticket t's key values to P's store.
    bool ticket_append_keys(GroupByGlobal& g, GBPartData& P, uint32_t t, ErrCtx& err) {
        GBTicketTable& T = *g.ticket;
        for (size_t j = 0; j < P.keycols.size(); ++j) {
            GroupKeyColumn& col = P.keycols[j];
            const size_t out_row = col.row_count();
            if (T.key_null[j][t]) {
                if (gb_key_is_bool(col.type)) *col.raw.append() = 0;
                else col.put_null();
                col.note_null(out_row, true);
                continue;
            }
            const uint8_t* src = T.key_raw[j].get() + static_cast<size_t>(t) * T.key_es[j];
            if (gb_key_is_bool(col.type)) {
                *col.raw.append() = *src;
            } else if (gb_key_is_string(col.type)) {
                const auto* slot = reinterpret_cast<const DrakenStringSlot*>(src);
                DrakenStringSlot rebased;
                if (str_is_inline(slot)) {
                    rebased = *slot;
                } else {
                    const uint8_t wid = T.range_owner[t / kGBTicketRange];
                    const GBArena& arena = g.ticket_arenas[wid][j];
                    if (!col.put_long(slot, arena.resolve(slot->ext.arena_offset), rebased, err)) return false;
                }
                col.put_slot(rebased);
            } else {
                col.put_fixed(src);
            }
            col.note_null(out_row, false);
        }
        return true;
    }

    // Tickets [t0, t1) as one GBPartData (keys + summed lanes). `ge` is indexed by
    // ticket (shared, disjoint ranges per caller). Returns the group count.
    bool ticket_collect_range(GroupByGlobal& g, uint32_t t0, uint32_t t1, GBPartData& out,
                              std::vector<uint32_t>& ge, std::vector<uint32_t>& sel, ErrCtx& err) {
        GBTicketTable& T = *g.ticket;
        ready_partition(g, out);
        out.hint_rows(t1 - t0);
        sel.clear();
        for (uint32_t t = t0; t < t1; ++t) {
            if (!T.used[t]) continue;
            ge[t] = static_cast<uint32_t>(out.hashes.size());
            out.hashes.push_back(T.hash_of[t]);
            if (!ticket_append_keys(g, out, t, err)) return false;
            sel.push_back(t);
        }
        grow_lanes(g, out);
        for (size_t w = 0; w < g.ticket_lanes.size(); ++w) {
            const uint32_t wrows = g.ticket_lane_rows[w];
            if (wrows == 0) continue;
            // Only tickets this worker's lanes reach.
            uint32_t n = 0;
            while (n < sel.size() && sel[n] < wrows) ++n;
            if (n == 0) continue;
            ticket_fold(g, out, g.ticket_lanes[w], wrows, ge.data(), sel.data(), n);
        }
        return true;
    }

    // Every ticket group into the hash partitions (the mixed case): one GBPartData per
    // partition, queued as if a worker had flushed it.
    bool ticket_collect(GroupByGlobal& g, ErrCtx& err) {
        GBTicketTable& T = *g.ticket;
        const uint32_t nt = T.tickets_issued();
        std::vector<uint32_t> ge(nt);
        std::array<std::vector<uint32_t>, kGBParts> psel;
        std::array<GBPartData, kGBParts> parts;
        for (size_t p = 0; p < kGBParts; ++p) ready_partition(g, parts[p]);
        for (uint32_t t = 0; t < nt; ++t) {
            if (!T.used[t]) continue;
            const size_t p = gb_part(T.hash_of[t]);
            ge[t] = static_cast<uint32_t>(parts[p].hashes.size());
            parts[p].hashes.push_back(T.hash_of[t]);
            if (!ticket_append_keys(g, parts[p], t, err)) return false;
            psel[p].push_back(t);
        }
        for (size_t p = 0; p < kGBParts; ++p) {
            if (psel[p].empty()) continue;
            grow_lanes(g, parts[p]);
            for (size_t w = 0; w < g.ticket_lanes.size(); ++w) {
                const uint32_t wrows = g.ticket_lane_rows[w];
                if (wrows == 0) continue;
                // psel[p] is ascending; the prefix below wrows is what this worker reaches.
                uint32_t n = 0;
                while (n < psel[p].size() && psel[p][n] < wrows) ++n;
                if (n == 0) continue;
                ticket_fold(g, parts[p], g.ticket_lanes[w], wrows, ge.data(), psel[p].data(), n);
            }
            g.pending[p].push_back(std::move(parts[p]));
        }
        g.ticket_lanes.clear();
        g.ticket_lane_rows.clear();
        return true;
    }

    void store_est_groups(const GroupByGlobal& g) {
        gb_stats.est_groups.store(static_cast<long long>(g.kmv.estimate()),
                                  std::memory_order_relaxed);
        gb_stats.est_groups_is_lower_bound.store(g.any_raw || seed.groups > 0,
                                                 std::memory_order_relaxed);
    }

    // fork_join, with each thread's CPU added to merge_cpu_ns.
    template <typename F>
    void merge_fork_join(unsigned nt, F&& fn) {
        fork_join(nt, [&](unsigned t) {
            const uint64_t c0 = telem_cpu_now_ns();
            fn(t);
            gb_stats.merge_cpu_ns.fetch_add(static_cast<long long>(telem_cpu_now_ns() - c0),
                                            std::memory_order_relaxed);
        });
    }

    // The pure ticket run: no merge — ticket ranges are emitted in parallel, each range
    // through finish_and_emit (so the distinct fold, the top-k cut and the chunked emit
    // are the partitioned path's own).
    void ticket_emit(GroupByGlobal& g, ErrCtx& err) {
        GBTicketTable& T = *g.ticket;
        const uint32_t nt = T.tickets_issued();
        std::vector<uint32_t> ge(nt);
        const uint32_t step = static_cast<uint32_t>(chunk_rows);
        const size_t nchunks = (static_cast<size_t>(nt) + step - 1) / step;
        unsigned width = g.exec_dop > 0 ? static_cast<unsigned>(g.exec_dop) : 1u;
        if (width > nchunks) width = static_cast<unsigned>(nchunks);
        if (nt < 65536) width = 1;
        if (width < 1) width = 1;
        std::atomic<size_t> next{0};
        std::mutex out_mtx;
        std::vector<ErrCtx> errs(width);
        auto worker = [&](unsigned tid) {
            std::vector<MorselPtr> local_out;
            std::vector<uint32_t> sel;
            std::unique_ptr<OperatorState> hst = having ? having->make_state() : nullptr;
            for (;;) {
                const size_t c = next.fetch_add(1);
                if (c >= nchunks) break;
                const uint32_t t0 = static_cast<uint32_t>(c * step);
                const uint32_t t1 = static_cast<uint32_t>(std::min<size_t>(nt, (c + 1) * step));
                GBPartData out_part;
                if (!ticket_collect_range(g, t0, t1, out_part, ge, sel, errs[tid])) break;
                if (out_part.size() == 0) continue;
                finish_and_emit(g, out_part, nullptr, local_out, errs[tid]);
                if (errs[tid].code != 0) break;
            }
            if (!apply_having_(local_out, hst.get(), errs[tid])) return;
            if (!local_out.empty()) {
                std::lock_guard<std::mutex> lk(out_mtx);
                for (MorselPtr& m : local_out) {
                    if (!out->append(m)) {
                        errs[tid].code = 1;
                        errs[tid].msg = out->error().c_str();
                        break;
                    }
                }
            }
        };
        gb_stats.merge_width.store(width, std::memory_order_relaxed);
        merge_fork_join(width, worker);
        for (unsigned t = 0; t < width; ++t)
            if (errs[t].code != 0) { err = errs[t]; return; }
        store_est_groups(g);
    }

    // COUNT(DISTINCT) PAIR REPARTITION (2026-10-02). Sink-side, a (group, value)
    // pair lives in its GROUP's partition, and the merge re-keys pairs one partition
    // at a time — so few groups put every pair in a few partitions and the merge runs
    // on a thread or two however many pairs there are (JSONBench Q2: 13 groups, 1.7M
    // distinct pairs, threads=1, 64ms of an 89ms query; the thread gate also never
    // saw the pairs, only the 13 groups). When groups are few and pairs many, dedup
    // the pairs here instead: give each group hash a dense id, re-key each pair as
    // gb_mix2(dense id, value hash) — the same 64-bit identity the merge uses, over a
    // global id instead of a per-partition one — scatter by that key's partition bits
    // and dedup the kGBParts buckets in parallel. The pair vectors are released, so
    // the partition merge sees none for these specs; finish_and_emit writes the counts.
    // distinct_operand specs keep the merge path (they carry values, not counts).
    static constexpr size_t kCDRepartMinPairs = 65536;
    static constexpr size_t kCDRepartMaxGroups = 65536;
    // The top-k cut reads the pairs twice more, so it runs only when a sample of about
    // kCDCutSample sources puts 1/kCDCutMinShare of the pairs in groups under half the
    // k-th largest. Under half, and at least kCDCutMinKth pairs in the k-th: groups of
    // equal size differ by chance in a sample, and must not look cuttable.
    static constexpr int64_t kCDCutMinShare = 4;
    static constexpr int64_t kCDCutMinKth = 64;
    static constexpr size_t kCDCutSample = 64;
    // Measured 2026-10-17 (leave-one-out, ClickBench Q08/Q09): scattering the pairs
    // into one contiguous run per bucket instead of a per-source slice per bucket
    // earned nothing (deleted); presizing each bucket's set to its pair count (not
    // its distinct count) is worth ~5% on Q08 and stays.
    void cd_repartition(GroupByGlobal& g, unsigned nt) {
        const size_t nspecs = specs.size();
        g.cd_repart.assign(nspecs, 0);
        if (g.kinds.size() != nspecs) return;
        std::vector<size_t> rs;
        for (size_t s = 0; s < nspecs; ++s)
            if (g.kinds[s] == GBKind::CountDistinct && !specs[s].distinct_operand)
                rs.push_back(s);
        if (rs.empty()) return;
        std::vector<GBPartData*> srcs;
        size_t pairs = 0, max_src_groups = 0;
        for (size_t p = 0; p < kGBParts; ++p) {
            for (GBPartData& P : g.pending[p]) {
                srcs.push_back(&P);
                max_src_groups = std::max(max_src_groups, P.size());
                for (size_t s : rs) if (s < P.cd.size()) pairs += P.cd[s].size();
            }
        }
        if (pairs < kCDRepartMinPairs) return;
        // The group ceiling is on DISTINCT groups. Summing every queued window's
        // groups (the previous gate) made a low-cardinality GROUP BY look huge —
        // ClickBench Q08 queues ~1500 windows of the same 9k RegionIDs — so this path
        // never fired on the shape it was written for. One source's groups are
        // distinct within it, so the largest source is a lower bound: over the
        // ceiling here means over it for sure, before any directory work.
        if (max_src_groups > kCDRepartMaxGroups) return;
        const bool prof = gb_finalize_prof_on();
        const uint64_t prof_t0 = prof ? gb_prof_now() : 0;
        if (nt < 1) nt = 1;
        if (nt > kGBParts) nt = static_cast<unsigned>(kGBParts);
        auto par = [this, nt](size_t n, auto&& fn) {
            std::atomic<size_t> next{0};
            auto w = [&](unsigned t) {
                for (size_t i; (i = next.fetch_add(1)) < n;) fn(t, i);
            };
            merge_fork_join(nt, w);
        };
        // Dense id per distinct group hash, built in PARALLEL: each thread indexes
        // the sources it takes into its own directory (local ids, hash kept per id),
        // stopping once that directory alone passes the ceiling; the thread
        // directories are then unioned serially into g.cd_dir (at most nt x ceiling
        // entries) and every source's local ids are remapped to the global ones.
        struct ThreadDir {
            opteryx::carchar::BasicCarcharIndex<K> index;
            std::vector<K> hashes;          // hash per local id
            std::vector<int64_t> rows;      // COUNT(*) per local id (by_rows only)
            std::vector<uint32_t> remap;    // local id -> global id (after the union)
        };
        const bool by_rows = cd_by_rows(g);
        std::vector<ThreadDir> dirs(nt);
        std::vector<std::vector<uint32_t>> tr(srcs.size());
        std::vector<uint8_t> src_thread(srcs.size(), 0);
        std::atomic<bool> too_many{false};
        par(srcs.size(), [&](unsigned t, size_t i) {
            if (too_many.load(std::memory_order_relaxed)) return;
            ThreadDir& d = dirs[t];
            const GBPartData& P = *srcs[i];
            src_thread[i] = static_cast<uint8_t>(t);
            tr[i].resize(P.size());
            for (size_t e = 0; e < P.size(); ++e) {
                int64_t id;
                if (d.index.find_or_insert_id(P.hashes[e],
                                              static_cast<int64_t>(d.hashes.size()), id))
                    d.hashes.push_back(P.hashes[e]);
                tr[i][e] = static_cast<uint32_t>(id);
            }
            if (by_rows) {
                d.rows.resize(d.hashes.size(), 0);
                for (size_t e = 0; e < P.size(); ++e) d.rows[tr[i][e]] += P.grows[e];
            }
            if (d.hashes.size() > kCDRepartMaxGroups) too_many.store(true, std::memory_order_relaxed);
        });
        if (too_many.load()) return;
        g.cd_dir = opteryx::carchar::BasicCarcharIndex<K>();
        int64_t ng = 0;
        std::vector<int64_t> rows;   // COUNT(*) per global id (by_rows only)
        for (ThreadDir& d : dirs) {
            d.remap.resize(d.hashes.size());
            for (size_t lid = 0; lid < d.hashes.size(); ++lid) {
                int64_t id;
                if (g.cd_dir.find_or_insert_id(d.hashes[lid], ng, id)) ++ng;
                d.remap[lid] = static_cast<uint32_t>(id);
            }
            if (by_rows) {
                rows.resize(static_cast<size_t>(ng), 0);
                for (size_t lid = 0; lid < d.rows.size(); ++lid) rows[d.remap[lid]] += d.rows[lid];
            }
        }
        if (static_cast<size_t>(ng) > kCDRepartMaxGroups) return;
        par(srcs.size(), [&](unsigned, size_t i) {
            const std::vector<uint32_t>& remap = dirs[src_thread[i]].remap;
            for (uint32_t& e : tr[i]) e = remap[e];
        });
        const uint64_t prof_t1 = prof ? gb_prof_now() : 0;

        std::vector<std::vector<int64_t>> tc(nt);
        g.cd_count.assign(nspecs, {});
        // key: a 64-bit spec's pair keys; keyw: a value_wide spec's (E39).
        struct Scat {
            std::vector<uint64_t> key;
            std::vector<draken::ops::KeyId128> keyw;
            std::vector<uint32_t> gid;
            std::array<uint32_t, kGBParts + 1> off{};
        };
        std::vector<Scat> sc(srcs.size());
        // `take`: only pairs of groups marked in it, the sources kept (release = false)
        // for a later round; null = every pair. Counts add to cd_count[s].
        std::atomic<long long> left_out{0};   // pairs `take` passed over
        auto repart = [&](size_t s, auto id_tag, const std::vector<uint8_t>* take, bool release) {
            using Id = decltype(id_tag);
            auto keys_of = [](auto& o) -> auto& {
                if constexpr (std::is_integral_v<Id>) return o.key;
                else return o.keyw;
            };

            // Pass 1, per source: counting-sort its pairs by gb_part(pair key), then
            // release them. A 64-bit spec overwrites pair_vhash with the key in place.
            par(srcs.size(), [&](unsigned, size_t i) {
                Scat& o = sc[i];
                o.off.fill(0);
                std::vector<Id>& ko = keys_of(o);
                ko.clear();
                o.gid.clear();
                if (s >= srcs[i]->cd.size()) return;
                GBCountDistinct& SC = srcs[i]->cd[s];
                const size_t np = SC.size();
                const std::vector<uint32_t>& t = tr[i];
                if (take != nullptr) {
                    std::vector<uint32_t> from(np), group(np);
                    size_t n = 0;
                    for (size_t k = 0; k < np; ++k) {
                        const uint32_t gid = t[SC.pair_gid[k]];
                        from[n] = static_cast<uint32_t>(k);
                        group[n] = gid;
                        n += (*take)[gid];
                    }
                    left_out.fetch_add(static_cast<long long>(np - n), std::memory_order_relaxed);
                    std::vector<Id> keys(n);
                    for (size_t k = 0; k < n; ++k) {
                        if constexpr (std::is_integral_v<Id>)
                            keys[k] = gb_mix2(group[k], SC.pair_vhash[from[k]]);
                        else
                            keys[k] = GBCountDistinct::key_w(group[k], SC.pair_vhash[from[k]],
                                                             SC.pair_vhi[from[k]]);
                        o.off[gb_part(keys[k]) + 1] += 1;
                    }
                    for (size_t b = 0; b < kGBParts; ++b) o.off[b + 1] += o.off[b];
                    ko.resize(n);
                    o.gid.resize(n);
                    std::array<uint32_t, kGBParts> pos;
                    std::copy(o.off.begin(), o.off.end() - 1, pos.begin());
                    for (size_t k = 0; k < n; ++k) {
                        const uint32_t at = pos[gb_part(keys[k])]++;
                        ko[at] = keys[k];
                        o.gid[at] = group[k];
                    }
                    if (release) SC = GBCountDistinct();
                    return;
                }
                std::vector<Id> tmpw;
                Id* tmp;
                if constexpr (std::is_integral_v<Id>) {
                    tmp = SC.pair_vhash.data();
                } else {
                    tmpw.resize(np);
                    tmp = tmpw.data();
                }
                for (size_t k = 0; k < np; ++k) {
                    const uint32_t gid = t[SC.pair_gid[k]];
                    Id key;
                    if constexpr (std::is_integral_v<Id>)
                        key = gb_mix2(gid, SC.pair_vhash[k]);
                    else
                        key = GBCountDistinct::key_w(gid, SC.pair_vhash[k], SC.pair_vhi[k]);
                    tmp[k] = key;
                    o.off[gb_part(key) + 1] += 1;
                }
                for (size_t b = 0; b < kGBParts; ++b) o.off[b + 1] += o.off[b];
                ko.resize(np);
                o.gid.resize(np);
                std::array<uint32_t, kGBParts> pos;
                std::copy(o.off.begin(), o.off.end() - 1, pos.begin());
                for (size_t k = 0; k < np; ++k) {
                    const Id key = tmp[k];
                    const uint32_t at = pos[gb_part(key)]++;
                    ko[at] = key;
                    o.gid[at] = t[SC.pair_gid[k]];
                }
                SC = GBCountDistinct();
            });
            // Pass 2, per bucket: dedup every source's slice of it; count per group.
            for (auto& c : tc) c.assign(static_cast<size_t>(ng), 0);
            par(kGBParts, [&](unsigned t, size_t b) {
                size_t tot = 0;
                for (const Scat& o : sc) tot += o.off[b + 1] - o.off[b];
                if (tot == 0) return;
                opteryx::carchar::BasicCarcharSet<Id> seen;
                seen.reserve(tot);
                int64_t* c = tc[t].data();
                for (const Scat& o : sc) {
                    uint8_t nb[kCDChunk];
                    for (uint32_t k = o.off[b]; k < o.off[b + 1]; k += kCDChunk) {
                        const size_t cn = std::min<size_t>(kCDChunk, o.off[b + 1] - k);
                        seen.mark_new(keys_of(o).data() + k, nb, cn);
                        for (size_t j = 0; j < cn; ++j) c[o.gid[k + j]] += nb[j];
                    }
                }
            });
            std::vector<int64_t>& out = g.cd_count[s];
            out.resize(static_cast<size_t>(ng), 0);
            for (const auto& c : tc)
                for (size_t id = 0; id < c.size(); ++id) out[id] += c[id];
            g.cd_repart[s] = 1;
        };
        auto run = [&](size_t s, const std::vector<uint8_t>* take, bool release) {
            if (specs[s].value_wide) repart(s, draken::ops::KeyId128{}, take, release);
            else repart(s, uint64_t{}, take, release);
        };
        // Top-k cut (cd_lead): settle the k groups with the largest bounds, whose least
        // count is the floor; then only the groups whose bound reaches it.
        std::vector<uint8_t> take;
        const int lead = cd_lead(g);
        if (lead >= 0 && static_cast<size_t>(ng) > topk_k) {
            const size_t ls = static_cast<size_t>(lead);
            // Pairs per group in every `step`-th source, on one thread.
            std::vector<int64_t> bound(static_cast<size_t>(ng), 0);
            const size_t step = std::max<size_t>(1, srcs.size() / kCDCutSample);
            for (size_t i = 0; i < srcs.size(); i += step)
                if (ls < srcs[i]->cd.size())
                    for (uint32_t e : srcs[i]->cd[ls].pair_gid) bound[tr[i][e]] += 1;
            std::vector<uint32_t> ord(static_cast<size_t>(ng));
            for (uint32_t i = 0; i < ord.size(); ++i) ord[i] = i;
            // Moves the k largest bounds to the front of `ord`; returns the least of them.
            auto rank = [&] {
                std::nth_element(ord.begin(), ord.begin() + static_cast<std::ptrdiff_t>(topk_k - 1),
                                 ord.end(),
                                 [&](uint32_t a, uint32_t b) { return bound[a] > bound[b]; });
                return bound[ord[topk_k - 1]];
            };
            const int64_t kth = rank();
            int64_t all = 0, under = 0;   // under: groups that are clearly not in the top k
            for (int64_t b : bound) { all += b; if (b < kth / 2) under += b; }
            if (kth >= kCDCutMinKth && under * kCDCutMinShare >= all) {
                for (auto& c : tc) c.assign(static_cast<size_t>(ng), 0);
                par(srcs.size(), [&](unsigned t, size_t i) {
                    if (ls >= srcs[i]->cd.size()) return;
                    for (uint32_t e : srcs[i]->cd[ls].pair_gid) tc[t][tr[i][e]] += 1;
                });
                std::fill(bound.begin(), bound.end(), 0);
                for (const auto& c : tc)
                    for (size_t id = 0; id < c.size(); ++id) bound[id] += c[id];
                rank();
                take.assign(static_cast<size_t>(ng), 0);
                for (size_t i = 0; i < topk_k; ++i) take[ord[i]] = 1;
                run(ls, &take, false);
                int64_t floor = INT64_MAX;
                for (size_t i = 0; i < topk_k; ++i) floor = std::min(floor, g.cd_count[ls][ord[i]]);
                g.cd_floor.store(floor, std::memory_order_relaxed);
                std::vector<uint8_t> live(static_cast<size_t>(ng));
                long long cut_pairs = 0;
                for (size_t id = 0; id < live.size(); ++id) {
                    live[id] = bound[id] >= floor;
                    if (!live[id]) cut_pairs += bound[id];
                    take[id] = live[id] && !take[id];
                }
                run(ls, &take, true);
                for (size_t s : rs) if (s != ls) run(s, &live, true);
                gb_stats.cd_cut_pairs.fetch_add(cut_pairs, std::memory_order_relaxed);
            }
        }
        // Ranked by COUNT(*): the winners are known, so one round of theirs, ties included.
        if (by_rows && static_cast<size_t>(ng) > topk_k) {
            std::vector<int64_t> ord = rows;
            std::nth_element(ord.begin(), ord.begin() + static_cast<std::ptrdiff_t>(topk_k - 1),
                             ord.end(), std::greater<int64_t>());
            const int64_t kth = ord[topk_k - 1];
            // Whether enough pairs are outside them, from the same sample as above.
            size_t all = 0, under = 0;
            const size_t step = std::max<size_t>(1, srcs.size() / kCDCutSample);
            for (size_t i = 0; i < srcs.size(); i += step)
                for (size_t s : rs) {
                    if (s >= srcs[i]->cd.size()) continue;
                    for (uint32_t e : srcs[i]->cd[s].pair_gid) under += rows[tr[i][e]] < kth;
                    all += srcs[i]->cd[s].size();
                }
            if (under * static_cast<size_t>(kCDCutMinShare) >= all) {
                take.resize(rows.size());
                for (size_t id = 0; id < rows.size(); ++id) take[id] = rows[id] >= kth;
                for (size_t s : rs) run(s, &take, true);
                gb_stats.cd_cut_pairs.fetch_add(left_out.load(), std::memory_order_relaxed);
            }
        }
        if (take.empty())
            for (size_t s : rs) run(s, nullptr, true);
        if (prof) {
            size_t distinct = 0;
            for (size_t s : rs)
                for (int64_t c : g.cd_count[s]) distinct += static_cast<size_t>(c);
            fprintf(stderr,
                    "[gb-finalize-prof] cd-repartition specs=%zu sources=%zu groups=%lld "
                    "pairs=%zu distinct=%zu threads=%u directory=%.1fms total=%.1fms\n",
                    rs.size(), srcs.size(), static_cast<long long>(ng), pairs, distinct, nt,
                    (prof_t1 - prof_t0) / 1e6, (gb_prof_now() - prof_t0) / 1e6);
        }
    }

    void finalize(GlobalSinkState& gs, ErrCtx& err) override {
        auto& g = static_cast<GroupByGlobal&>(gs);
        if (empty_total && !saw_rows.load(std::memory_order_relaxed)) {
            if (!out->append(empty_total)) {
                err.code = 1;
                err.msg = out->error().c_str();
            }
            return;
        }
        if (seed.groups > 0 && !queue_seed(g, err)) return;
        // Spilled groups: each claim is one partition's row group of some unit.
        const bool spilled = g.spill.spilled();
        std::array<std::vector<size_t>, kGBParts> spill_claims;
        std::vector<uint16_t> spill_masks;
        if (spilled) {
            if (!g.spill.seal() || g.spill.claim_count() != g.spill_part.size()) {
                err.code = 1;
                err.msg = g.spill.failed() ? g.spill.error().c_str()
                                           : "GROUP BY spill: claims do not match the units written";
                return;
            }
            for (size_t i = 0; i < g.spill_part.size(); ++i)
                spill_claims[g.spill_part[i]].push_back(i);
            for (GBKind k : g.kinds) spill_masks.push_back(gb_spill_lane_mask(k));
        }
        if constexpr (!kWide) if (g.ticket) {
            bool pending = spilled;
            for (size_t p = 0; p < kGBParts && !pending; ++p) pending = !g.pending[p].empty();
            if (!pending) {
                ticket_emit(g, err);
                return;
            }
            // Mixed: some worker (or morsel) went partitioned — fold the ticket groups
            // into the partitions and let the merge below settle them.
            gb_stats.ticket_spills.fetch_add(1, std::memory_order_relaxed);
            if (!ticket_collect(g, err)) return;
        }
        // Adaptive parallelism: thread spawn/join costs ~ms — pure overhead for
        // small aggregations (profiled: sub-50ms queries doubled under 14 idle
        // spawns). Thread only when the queued group count justifies it.
        size_t total_entries = 0;
        size_t nonempty_parts = 0;
        size_t biggest_part = 0;
        for (size_t p = 0; p < kGBParts; ++p) {
            size_t part_entries = 0;
            for (const GBPartData& pt : g.pending[p]) part_entries += pt.size();
            part_entries += static_cast<size_t>(g.spill_rows[p]);
            for (const UCDBuf& b : g.wpacked[p]) part_entries += b.words / g.wentry_words;
            for (const UCDBuf& b : g.packed[p]) part_entries += b.words / (sizeof(GBCount) / 8);
            biggest_part = std::max(biggest_part, part_entries);
            total_entries += part_entries;
            if (part_entries > 0) ++nonempty_parts;
        }
        // Merge width = max(DOP, min(16, host CPUs - 2)), capped at the non-empty
        // partitions: a partition merges on one thread. It can exceed the DOP on
        // purpose — width = DOP slowed every DOP < 16 arm (high-NDV GROUP BY 0.66x at
        // DOP 2) — so MAX_EXECUTION_WORKERS alone does not narrow it.
        unsigned hw = draken_host_cpus();
        unsigned nt = hw > 2 ? hw - 2 : 1;
        if (nt > 16) nt = 16;
        if (g.exec_dop > 0 && static_cast<unsigned>(g.exec_dop) > nt)
            nt = static_cast<unsigned>(g.exec_dop);
        // EXPERIMENT PROBE (temporary, 2026-08-29): force the merge width, so the
        // pre-fix behaviour (16) can be measured against this one on a wide host.
        // NOT an API — delete once that before/after is recorded.
        if (const char* mw = std::getenv("OPTERYX_GB_MERGE_THREADS")) {
            int v = std::atoi(mw);
            if (v > 0) nt = static_cast<unsigned>(v);
        }
        cd_repartition(g, nt);
        store_est_groups(g);
        if (nt > nonempty_parts) nt = static_cast<unsigned>(nonempty_parts);
        if (total_entries < 65536) nt = 1;   // small agg: inline, no threads
        // Queued ENTRIES overstate a partition's groups by the flush windows' redundancy
        // (JSONBench Q4: >= 12.8x), so whether the merge scatters, and its table sizes, take
        // the sketch union (+25%, spread over the hash-uniform partitions) when it saw every
        // group: no raw worker (raw rows are not fed) and no statistics seed (not fed).
        if (!g.any_raw && seed.groups == 0)
            g.merge_groups_bound = static_cast<size_t>(g.kmv.estimate() * 1.25 / kGBParts) + 1;
        if (spilled) {
            // A partition being merged is in memory about three times over (queued or
            // read back, scattered, merged), so the merge runs only as wide as the
            // budget holds — on top of the queue, which is released as it merges.
            const uint64_t per_merge = 3 * static_cast<uint64_t>(biggest_part) * g.spill_stride;
            const uint64_t fit = per_merge == 0 ? nt : spill_bytes / per_merge;
            if (fit < nt) nt = static_cast<unsigned>(fit);
        }
        if (nt < 1) nt = 1;
        if constexpr (kWide) wide_ready(g);
        std::atomic<size_t> next_part{0};
        std::vector<ErrCtx> errs(nt);
        auto worker = [&](unsigned tid) {
            std::vector<MorselPtr> local_out;
            UCDScratch pack_sc;
            std::unique_ptr<OperatorState> hst = having ? having->make_state() : nullptr;
            for (;;) {
                size_t p = next_part.fetch_add(1);
                if (p >= kGBParts) break;
                if (!load_spilled(g, p, spill_claims[p], spill_masks, errs[tid])) break;
                merge_and_emit_partition(g, p, local_out, pack_sc, errs[tid]);
                if (errs[tid].code != 0) break;
                if (!apply_having_(local_out, hst.get(), errs[tid])) break;
                // Handed to the output buffer per partition, never held to the end of
                // the merge: the buffer is what bounds (and spills) the output.
                for (MorselPtr& m : local_out) {
                    if (!out->append(m)) {
                        errs[tid].code = 1;
                        errs[tid].msg = out->error().c_str();
                        break;
                    }
                }
                local_out.clear();
                if (errs[tid].code != 0) break;
            }
        };
        gb_stats.merge_width.store(nt, std::memory_order_relaxed);
        merge_fork_join(nt, worker);
        g.spill.release();
        for (unsigned t = 0; t < nt; ++t) {
            if (errs[t].code != 0) { err = errs[t]; return; }
        }
        if (gb_finalize_prof_on()) {
            fprintf(stderr,
                    "[gb-finalize-prof] threads=%u merge=%.1fms keys=%.1fms "
                    "lanes=%.1fms (cpu-sums across threads)\n",
                    nt,
                    gb_fin_merge_ns.exchange(0) / 1e6,
                    gb_fin_keys_ns.exchange(0) / 1e6,
                    gb_fin_lanes_ns.exchange(0) / 1e6);
        }
    }
};

// ---- DistinctSink -------------------------------------------------------------------

// One worker's locally-new rows for ONE hash partition. Bucketed at sink time by
// gb_part of the dedup hash — the same partitioning GroupBySink
// uses — so the cross-worker dedup can run per-partition in parallel at finalize.
template <class K>
struct DistinctPart {
    std::vector<K> hashes;                // dedup key id per kept row
    std::vector<uint32_t> ref_m, ref_r;   // (morsel, row) of each locally-new row
};
// One worker's queued contribution to a partition. `base` is where that worker's
// retained morsels landed in the global morsel list, applied to ref_m at merge time
// (not under the combine lock).
template <class K>
struct DistinctChunk {
    uint32_t base;
    DistinctPart<K> part;
};

template <class K>
struct DistinctLocal : LocalSinkState {
    opteryx::carchar::BasicCarcharSet<K> seen;   // per-worker dedup on the key id
    opteryx::parvi::BasicParviSet<K> small;      // low-card front set (kDistinctParviGateNDV)
    bool use_parvi = false;               // armed by DistinctSink when the estimate is low
    std::vector<MorselPtr> morsels;       // source morsels a kept row references
    std::array<DistinctPart<K>, kGBParts> parts;   // locally-new rows, hash-partitioned
    std::vector<K> rowh;                  // per-morsel scratch: the key ids to probe
    std::vector<int32_t> newidx;          // per-morsel scratch: indices into rowh of new ids
    std::vector<uint32_t> firstrow;       // per-morsel scratch: rowh[j]'s row (dict path)
    std::vector<uint8_t> code_seen;       // per-morsel scratch: 1 = the code has a row (dict path)
};
template <class K>
struct DistinctGlobal : GlobalSinkState {
    std::mutex mtx;
    std::vector<MorselPtr> morsels;
    // Per-partition queues of worker contributions. combine() only MOVES into these
    // (O(kGBParts) under the mutex); the cross-worker dedup itself happens in
    // finalize(), in parallel across disjoint partitions. The old design deduped in
    // combine() through one global CarcharSet under this mutex — measured on TPC-H
    // SF100 q22 (GROUP BY o_custkey, 10M distinct in 150M rows) that serialized
    // ~6M surviving rows PER WORKER through one lock: 3.4 cores busy at dop=16 and
    // wall time RISING past dop=4.
    std::array<std::vector<DistinctChunk<K>>, kGBParts> pending;
};

// The key-width-independent half: what the engine registry and stats read.
struct DistinctSinkBase : Sink {
    // This operator's counters (groupby_tel.hpp); workers add, collect_groupby_stats reads.
    mutable groupby_tel::GroupByStatsTotal gb_stats;
    std::vector<size_t> on_idx;   // dedup key columns; empty = all columns
    DrakenKeyPack key_pack{};     // E39 §10 plan-time pack (n_cols == 0: the fold)
    MorselBuffer* out;
    size_t chunk_rows;
    bool low_card;   // planner NDV estimate <= kDistinctParviGateNDV → parvi front set

    DistinctSinkBase(std::vector<size_t> on, MorselBuffer* b, int64_t ndv_estimate,
                     size_t chunk)
        : on_idx(std::move(on)), out(b), chunk_rows(chunk),
          low_card(ndv_estimate >= 0 && ndv_estimate <= kDistinctParviGateNDV) {
        gb_stats.planner_ndv.store(ndv_estimate, std::memory_order_relaxed);
    }
};

// K = uint64_t (K64: a single non-string key, its 64-bit draken hash) or KeyId128
// (K128: a single string key or any multi-column key, E39). The compiler picks.
template <class K>
struct DistinctSink : DistinctSinkBase {
    static constexpr bool kWide = !std::is_integral_v<K>;

    DistinctSink(std::vector<size_t> on, MorselBuffer* b, int64_t ndv_estimate,
                 size_t chunk = 65536)   // the internal morsel size: consumers cap at 64K, a bigger chunk is re-sliced
        : DistinctSinkBase(std::move(on), b, ndv_estimate, chunk) {}

    std::unique_ptr<GlobalSinkState> make_global() override {
        return std::make_unique<DistinctGlobal<K>>();
    }
    std::unique_ptr<LocalSinkState> make_local(GlobalSinkState&) override {
        auto l = std::make_unique<DistinctLocal<K>>();
        if (low_card) {
            l->use_parvi = true;
            gb_stats.distinct_parvi_sinks.fetch_add(1, std::memory_order_relaxed);
        }
        return l;
    }

    SinkResult sink(const MorselPtr& in, GlobalSinkState&, LocalSinkState& ls,
                    ErrCtx& err) override {
        auto& l = static_cast<DistinctLocal<K>&>(ls);
        uint32_t rows = in->num_rows();
        if (rows == 0) return SinkResult::CONTINUE;
        gb_stats.calls.fetch_add(1, std::memory_order_relaxed);
        GROUPBY_TEL_START(_dA_t0);

        // Key columns: explicit on_idx, or every column when empty (SELECT DISTINCT *).
        size_t ncols = in->columns.size();
        size_t nkey = on_idx.empty() ? ncols : on_idx.size();
        std::vector<int32_t> col_idxs(nkey);
        if (on_idx.empty())
            for (size_t c = 0; c < ncols; ++c) col_idxs[c] = static_cast<int32_t>(c);
        else
            for (size_t c = 0; c < nkey; ++c) col_idxs[c] = static_cast<int32_t>(on_idx[c]);

        const uint32_t mi = static_cast<uint32_t>(l.morsels.size());
        l.rowh.resize(rows);
        uint32_t nprobe = rows;   // ids in rowh: one per row, or one per distinct code
        // One compressed key repeats its ids by code: probe each code once, at its first
        // row. Codes are taken in row order, so the rows kept, and their order, are the
        // per-row path's. A 128-bit id has a dictionary shape only for a string key.
        bool dict_path = false;
        if (nkey == 1) {
            const DrakenVector& kv = in->columns[col_idxs[0]].view;
            dict_path = draken_is_compressed(&kv) &&
                        static_cast<uint64_t>(kv.data_length) * kDistinctDictMinRatio <= rows &&
                        (!kWide || draken_is_string_family(kv.type));
        }
        if (dict_path) {
            ShapedKeyIdOf<K> skh;
            const std::vector<size_t> keys(1, static_cast<size_t>(col_idxs[0]));
            if (!compute_key_ids_shaped(in, keys, skh, err)) return SinkResult::CONTINUE;
            l.firstrow.resize(rows);
            l.code_seen.assign(skh.data_length, 0);
            // Stop once every code has a row. A string key without NULLs never uses the
            // NULL code at the end; a dictionary with unused codes scans every row.
            const uint32_t codes_used = skh.data_length -
                (kWide && in->columns[col_idxs[0]].view.validity == nullptr ? 1u : 0u);
            nprobe = 0;
            for (uint32_t i = 0; i < rows && nprobe < codes_used; ++i) {
                const uint32_t c = skh.codes[i];
                l.rowh[nprobe] = skh.hashes[c];
                l.firstrow[nprobe] = i;
                nprobe += l.code_seen[c] ^ 1u;
                l.code_seen[c] = 1;
            }
            cxx_morsel_delete(skh.owner);
            gb_stats.distinct_dict_morsels.fetch_add(1, std::memory_order_relaxed);
        } else if constexpr (kWide) {
            // Draken owns the id (E39): one KeyId128 per row. A NULL string and a NULL
            // column component are ids no value has, so NULL keys need no side path.
            const std::vector<size_t> keys(col_idxs.begin(), col_idxs.end());
            if (!compute_key_ids(in, keys, l.rowh, err, key_pack)) return SinkResult::CONTINUE;
        } else {
        {
            const std::vector<size_t> keys(col_idxs.begin(), col_idxs.end());
            if (!key_id64_admitted(in, keys, err)) return SinkResult::CONTINUE;
        }
        // Draken owns the hash: cxx_hash_c hashes the key column into one INT64 hash
        // column, bijective for a fixed-width value, so equality is exact.
        CxxMorsel* hashm = cxx_hash_c(in.get(), col_idxs.data(),
                                      static_cast<uint32_t>(nkey));
        if (hashm == nullptr) {
            err.code = 1;
            err.msg = "native DISTINCT: cxx_hash_c allocation failed";
            return SinkResult::CONTINUE;
        }
        const DrakenVector& hv = hashm->columns[0].view;
        const uint64_t* khashes = static_cast<const uint64_t*>(hv.data);
        const uint32_t* codes = hv.selection;   // never NULL (draken invariant)
        // Densify to one hash per row for the batch dedup probe.
        for (uint32_t i = 0; i < rows; ++i) l.rowh[i] = khashes[codes[i]];
        cxx_morsel_delete(hashm);
        }
        GROUPBY_TEL_ACCUM(gb_stats.hash_ns, _dA_t0);
        GROUPBY_TEL_START(_dB_t0);

        // Local dedup: the indices of ids that are new to THIS worker.
        l.newidx.resize(nprobe);
        size_t nnew;
        if (l.use_parvi) {
            const auto [count, overflow] =
                l.small.mark_new_indices(l.rowh.data(), l.newidx.data(), nprobe);
            nnew = count;
            if (overflow) {
                // Estimate was wrong — drain into the CarcharSet and rescan the
                // full range on it. Rows the parvi pass already marked new are in
                // the drained set (no longer new), so the rescan appends only the
                // unprocessed tail's new rows — index order stays ascending.
                gb_stats.distinct_parvi_promotes.fetch_add(1, std::memory_order_relaxed);
                l.small.drain_into(l.seen);
                l.use_parvi = false;
                nnew += l.seen.mark_new_indices_32(l.rowh.data(),
                                                   l.newidx.data() + nnew, nprobe);
            }
        } else {
            nnew = l.seen.mark_new_indices_32(l.rowh.data(), l.newidx.data(), nprobe);
        }
        GROUPBY_TEL_ACCUM(gb_stats.probe_ns, _dB_t0);
        if (nnew == 0) return SinkResult::CONTINUE;
        GROUPBY_TEL_START(_dC_t0);

        l.morsels.push_back(in);   // retain: a kept row references it
        for (size_t j = 0; j < nnew; ++j) {
            const uint32_t idx = static_cast<uint32_t>(l.newidx[j]);
            const uint32_t row = dict_path ? l.firstrow[idx] : idx;
            const K& h = l.rowh[idx];
            DistinctPart<K>& P = l.parts[gb_part(opteryx::carchar::detail::route(h))];
            P.hashes.push_back(h);
            P.ref_m.push_back(mi);
            P.ref_r.push_back(row);
        }
        GROUPBY_TEL_ACCUM(gb_stats.apply_ns, _dC_t0);
        return SinkResult::CONTINUE;
    }

    void combine(GlobalSinkState& gs, LocalSinkState& ls, ErrCtx&) override {
        auto& g = static_cast<DistinctGlobal<K>&>(gs);
        auto& l = static_cast<DistinctLocal<K>&>(ls);
        std::lock_guard<std::mutex> lk(g.mtx);
        uint32_t base = static_cast<uint32_t>(g.morsels.size());
        for (MorselPtr& m : l.morsels) g.morsels.push_back(std::move(m));
        // Queue, never merge, under the lock: O(kGBParts) moves per worker. The
        // per-row cross-worker dedup runs partition-parallel in finalize().
        for (size_t p = 0; p < kGBParts; ++p) {
            if (!l.parts[p].hashes.empty())
                g.pending[p].push_back(DistinctChunk<K>{base, std::move(l.parts[p])});
        }
    }

    void finalize(GlobalSinkState& gs, ErrCtx& err) override {
        auto& g = static_cast<DistinctGlobal<K>&>(gs);
        size_t total = 0;
        size_t nonempty_parts = 0;
        for (size_t p = 0; p < kGBParts; ++p) {
            size_t pe = 0;
            for (const DistinctChunk<K>& c : g.pending[p]) pe += c.part.hashes.size();
            total += pe;
            if (pe > 0) ++nonempty_parts;
        }
        if (total == 0 || g.morsels.empty()) return;
        const std::vector<std::string>& names = g.morsels.front()->names;
        // Same adaptive one-shot pool-let as GroupBySink::finalize: partitions are
        // disjoint by hash, so they dedup AND emit in parallel; output order across
        // partitions is unspecified — exactly SQL's contract for DISTINCT / GROUP BY
        // without ORDER BY (and the compiler never dop-1-pins this sink's consumer).
        unsigned nt = static_cast<unsigned>(g.query_dop);
        if (nt > nonempty_parts) nt = static_cast<unsigned>(nonempty_parts);
        if (total < 65536) nt = 1;   // small distinct: inline, no threads
        if (nt < 1) nt = 1;
        std::atomic<size_t> next_part{0};
        std::mutex out_mtx;
        std::vector<ErrCtx> errs(nt);
        auto worker = [&](unsigned tid) {
            std::vector<MorselPtr> local_out;
            std::vector<uint32_t> rm, rr;      // partition survivors: (morsel, row)
            std::vector<int32_t> newi;         // per-chunk scratch
            for (;;) {
                size_t p = next_part.fetch_add(1);
                if (p >= kGBParts) break;
                auto& list = g.pending[p];
                if (list.empty()) continue;
                size_t ptotal = 0;
                for (const DistinctChunk<K>& c : list) ptotal += c.part.hashes.size();
                GROUPBY_TEL_START(_dF_t0);
                opteryx::carchar::BasicCarcharSet<K> seen;
                seen.reserve(ptotal);
                rm.clear(); rr.clear();
                for (const DistinctChunk<K>& c : list) {
                    size_t n = c.part.hashes.size();
                    newi.resize(n);
                    size_t nn = seen.mark_new_indices_32(c.part.hashes.data(),
                                                         newi.data(), n);
                    for (size_t j = 0; j < nn; ++j) {
                        uint32_t i = static_cast<uint32_t>(newi[j]);
                        rm.push_back(c.base + c.part.ref_m[i]);
                        rr.push_back(c.part.ref_r[i]);
                    }
                }
                size_t kept = rm.size();
                GROUPBY_TEL_ACCUM(gb_stats.fin_dedup_ns, _dF_t0);
                if (kept == 0) continue;
                GROUPBY_TEL_START(_dG_t0);
                // gather_rows indexes rows by GLOBAL row id via (row_m, row_r) maps —
                // here the refs already ARE (morsel, row) pairs, so feed them through.
                std::vector<uint32_t> order(kept);
                for (size_t i = 0; i < kept; ++i) order[i] = static_cast<uint32_t>(i);
                for (size_t start = 0; start < kept; start += chunk_rows) {
                    size_t count = std::min(chunk_rows, kept - start);
                    MorselPtr m = gather_rows(g.morsels, order, start, count, rm, rr,
                                              names, errs[tid]);
                    if (errs[tid].code != 0) return;
                    local_out.push_back(std::move(m));
                }
                GROUPBY_TEL_ACCUM(gb_stats.fin_gather_ns, _dG_t0);
            }
            if (!local_out.empty()) {
                std::lock_guard<std::mutex> lk(out_mtx);
                for (MorselPtr& m : local_out) {
                    if (!out->append(m)) {
                        errs[tid].code = 1;
                        errs[tid].msg = out->error().c_str();
                        break;
                    }
                }
            }
        };
        fork_join(nt, worker);
        for (unsigned t = 0; t < nt; ++t) {
            if (errs[t].code != 0) { err = errs[t]; return; }
        }
    }
};

// ---- WindowTopKSink (ROW_NUMBER top-K per partition, no full sort) -----------------
// `ROW_NUMBER() OVER (PARTITION BY p... ORDER BY o)` with a WindowTopKFusionStrategy-
// fused `WHERE rn <= K`: streams instead of buffer-then-sort. sink() hashes each
// morsel's partition columns (compute_row_hashes — the same 64-bit hash-only
// identity contract GROUP BY/DISTINCT use) and maintains, per worker, a bounded
// max-heap of the K best rows per partition hash — O(log K) per row instead of an
// O(n log n) sort of every row, bucketed by gb_part of the hash (kGBParts). combine()
// only QUEUES each worker's bucket maps under the global mutex (O(kGBParts) moves —
// bounded per bucket: at most K survivors per partition per worker). finalize()
// merges the queued worker heaps bucket-parallel (buckets are disjoint by hash),
// sorts each partition's <= K survivors by the order key (cheap — K is small) to
// assign sequential ROW_NUMBERs, and emits.
//
// Scope: the compiler only routes here when there is exactly one ROW_NUMBER
// function (no RANK/DENSE_RANK — tie handling needs the full rank first, see
// WindowSink) and exactly one ORDER BY column of a fixed-width numeric/temporal/
// bool type (sort_num_key's supported set; VARCHAR/DECIMAL128 order keys use
// WindowSink instead). Row order among order-key ties is NOT guaranteed to match
// WindowSink's arrival-order tie-break — SQL doesn't guarantee one for ROW_NUMBER
// either, so this is a legitimate (if different) answer, not a correctness gap.

struct WindowTopKCandidate {
    uint64_t key;         // sort_num_key(), direction-normalized so smaller = better
    uint8_t valid;         // order-key validity; 0 = NULL
    uint32_t morsel_idx;   // index into the owning state's retained-morsels vector
    uint32_t row;
};

// NULLS FIRST under ASC / NULLS LAST under DESC (native_sort.hpp's documented
// convention) — matches SortKeyCmp exactly. true if `a` ranks strictly earlier
// (better) than `b` — a plain ascending "<" over the rank ordering, so feeding
// this directly as push_heap/pop_heap's comparator gives front() == the WORST
// kept candidate (the one nothing else ranks behind), which is what a bounded
// top-K eviction needs: cheap access to "which one goes if a better one shows up".
struct WindowTopKBetter {
    bool ascending;
    bool operator()(const WindowTopKCandidate& a, const WindowTopKCandidate& b) const {
        if (a.valid != b.valid) return ascending ? (a.valid == 0) : (a.valid != 0);
        if (!a.valid) return false;   // both NULL — tie, arbitrary/stable is fine
        return a.key < b.key;         // smaller normalized key = ranks earlier/better
    }
};

// Offer `c` into a bounded (<= k) heap of the current top-K: fills up to k, then
// only replaces the current worst (heap.front(), under WindowTopKBetter) if `c`
// ranks better than it.
template <class Heap>
inline void window_topk_offer(Heap& heap,
                              const WindowTopKCandidate& c, size_t k,
                              const WindowTopKBetter& better) {
    if (heap.size() < k) {
        heap.push_back(c);
        std::push_heap(heap.begin(), heap.end(), better);
    } else if (better(c, heap.front())) {   // c ranks better than the current worst -> c survives
        std::pop_heap(heap.begin(), heap.end(), better);
        heap.back() = c;
        std::push_heap(heap.begin(), heap.end(), better);
    }
}

// One partition's kept candidates, stored in the map entry itself: offering a row
// touches the entry and nothing else, and a partition costs no allocation. The
// caller bounds size() by k <= N (window_topk_offer never pushes past k).
template <size_t N>
struct WindowTopKInlineHeap {
    WindowTopKCandidate c[N];
    uint32_t n = 0;

    size_t size() const { return n; }
    WindowTopKCandidate* begin() { return c; }
    WindowTopKCandidate* end() { return c + n; }
    WindowTopKCandidate& front() { return c[0]; }
    WindowTopKCandidate& back() { return c[n - 1]; }
    void push_back(const WindowTopKCandidate& x) { c[n++] = x; }
};
// The common k <= 2 on a 64-bit key is one cache line per map entry.
static_assert(sizeof(std::pair<uint64_t, WindowTopKInlineHeap<2>>) == 64);

// N: the inline capacity; 0 = a vector per partition, for a k too large to inline.
template <size_t N>
using WindowTopKHeap = std::conditional_t<N == 0, std::vector<WindowTopKCandidate>,
                                          WindowTopKInlineHeap<N == 0 ? 1 : N>>;

// K: the PARTITION BY key identity (E39) — 64-bit, or KeyId128 for a string or
// multi-column partition key.
template <class K, size_t N>
using WindowTopKHeapMap = std::conditional_t<
    std::is_integral_v<K>,
    ankerl::unordered_dense::map<uint64_t, WindowTopKHeap<N>>,
    ankerl::unordered_dense::map<draken::ops::KeyId128, WindowTopKHeap<N>,
                                 KeyIdHash>>;

template <class K, size_t N>
struct WindowTopKLocal : LocalSinkState {
    std::vector<MorselPtr> morsels;
    // Heaps bucketed by gb_part of the partition hash (the same
    // partitioning GroupBySink/DistinctSink use) so the cross-worker merge can run
    // per-bucket in parallel at finalize.
    std::array<WindowTopKHeapMap<K, N>, kGBParts> heaps;
};
template <class K, size_t N>
struct WindowTopKGlobal : GlobalSinkState {
    std::mutex mtx;
    std::vector<MorselPtr> morsels;
    // Per-bucket queues of (morsel base, worker heap map). combine() only MOVES into
    // these (O(kGBParts) under the mutex); the heap merge itself happens in
    // finalize(), in parallel across disjoint buckets. The old design offered every
    // worker candidate into one global map under this mutex — measured on h2o g8
    // (1M partitions × 16 workers) that serialized ~16M map probes through one lock:
    // 17.2s of combine wall against a 3.5s pipeline.
    std::array<std::vector<std::pair<uint32_t, WindowTopKHeapMap<K, N>>>, kGBParts> pending;
};

template <class K, size_t N>
struct WindowTopKSink : Sink {
    std::vector<size_t> part_idx;   // partition-key column indices (hashed, not sorted)
    DrakenKeyPack key_pack{};       // E39 §10 plan-time pack (n_cols == 0: the fold)
    size_t order_idx;               // single ORDER BY column index
    bool ascending;
    size_t k;                       // WindowTopKFusionStrategy's fused K (>= 1)
    std::string out_name;           // ROW_NUMBER output column name
    MorselBuffer* out;
    size_t chunk_rows;

    WindowTopKSink(std::vector<size_t> p, size_t oi, bool asc, size_t kk,
                   std::string name, MorselBuffer* b, size_t chunk = 131072)
        : part_idx(std::move(p)), order_idx(oi), ascending(asc), k(kk),
          out_name(std::move(name)), out(b), chunk_rows(chunk) {}

    std::unique_ptr<GlobalSinkState> make_global() override {
        return std::make_unique<WindowTopKGlobal<K, N>>();
    }
    std::unique_ptr<LocalSinkState> make_local(GlobalSinkState&) override {
        return std::make_unique<WindowTopKLocal<K, N>>();
    }

    SinkResult sink(const MorselPtr& in, GlobalSinkState&, LocalSinkState& ls,
                    ErrCtx& err) override {
        uint32_t rows = in->num_rows();
        if (rows == 0) return SinkResult::CONTINUE;
        auto& l = static_cast<WindowTopKLocal<K, N>&>(ls);

        std::vector<K> phashes;
        if (!compute_key_ids(in, part_idx, phashes, err, key_pack)) return SinkResult::CONTINUE;

        const DrakenVector& ov = in->columns[order_idx].view;
        uint32_t mi = static_cast<uint32_t>(l.morsels.size());
        l.morsels.push_back(in);

        WindowTopKBetter better{ascending};
        for (uint32_t r = 0; r < rows; ++r) {
            bool ok = sort_row_valid(ov, r);
            uint64_t raw = ok ? sort_num_key(ov, r) : 0;
            WindowTopKCandidate c;
            c.key = ok ? (ascending ? raw : ~raw) : 0;
            c.valid = ok ? 1 : 0;
            c.morsel_idx = mi;
            c.row = r;
            const K& ph = phashes[r];
            window_topk_offer(l.heaps[gb_part(ph)][ph], c, k, better);
        }
        return SinkResult::CONTINUE;
    }

    void combine(GlobalSinkState& gs, LocalSinkState& ls, ErrCtx&) override {
        auto& g = static_cast<WindowTopKGlobal<K, N>&>(gs);
        auto& l = static_cast<WindowTopKLocal<K, N>&>(ls);
        std::lock_guard<std::mutex> lk(g.mtx);
        uint32_t base = static_cast<uint32_t>(g.morsels.size());
        for (MorselPtr& m : l.morsels) g.morsels.push_back(std::move(m));
        // Queue, never merge, under the lock: O(kGBParts) moves per worker. The
        // per-candidate merge runs bucket-parallel in finalize().
        for (size_t p = 0; p < kGBParts; ++p) {
            if (!l.heaps[p].empty())
                g.pending[p].emplace_back(base, std::move(l.heaps[p]));
        }
    }

    void finalize(GlobalSinkState& gs, ErrCtx& err) override {
        auto& g = static_cast<WindowTopKGlobal<K, N>&>(gs);
        if (g.morsels.empty()) return;
        // Gate on queued PARTITION entries (map.size() is O(1)), not candidates —
        // candidates are at most k per entry, so this is the same scale and avoids
        // walking millions of map nodes serially just to pick a thread count.
        size_t entry_total = 0;
        size_t nonempty_buckets = 0;
        for (size_t p = 0; p < kGBParts; ++p) {
            size_t pe = 0;
            for (const auto& [base, hm] : g.pending[p]) pe += hm.size();
            entry_total += pe;
            if (pe > 0) ++nonempty_buckets;
        }
        if (entry_total == 0) return;

        WindowTopKBetter better{ascending};
        // Merge phase: buckets are disjoint by partition-hash bits, so each bucket's
        // worker-heap merge, per-partition sort and ROW_NUMBER assignment run in
        // parallel (adaptive one-shot pool-let — same idiom as GroupBySink::finalize).
        // Each bucket fills its own slot of per-bucket row lists; the slots
        // concatenate afterwards so the emission phase below is untouched.
        std::array<std::vector<uint32_t>, kGBParts> b_row_m, b_row_r;
        std::array<std::vector<int64_t>, kGBParts> b_rn;
        {
            unsigned mnt = static_cast<unsigned>(g.query_dop);
            if (mnt > nonempty_buckets) mnt = static_cast<unsigned>(nonempty_buckets);
            if (entry_total < 65536) mnt = 1;   // small window: inline, no threads
            if (mnt < 1) mnt = 1;
            std::atomic<size_t> next_bucket{0};
            auto merge_worker = [&](unsigned) {
                for (;;) {
                    size_t p = next_bucket.fetch_add(1);
                    if (p >= kGBParts) break;
                    auto& list = g.pending[p];
                    if (list.empty()) continue;
                    // Merge worker maps in queue order; rebase morsel refs here (not
                    // under the combine lock).
                    WindowTopKHeapMap<K, N> merged = std::move(list[0].second);
                    uint32_t base0 = list[0].first;
                    if (base0 != 0) {
                        for (auto& [phash, heap] : merged)
                            for (WindowTopKCandidate& c : heap) c.morsel_idx += base0;
                    }
                    for (size_t i = 1; i < list.size(); ++i) {
                        uint32_t base = list[i].first;
                        for (auto& [phash, local_heap] : list[i].second) {
                            WindowTopKHeap<N>& heap = merged[phash];
                            for (WindowTopKCandidate c : local_heap) {
                                c.morsel_idx += base;
                                window_topk_offer(heap, c, k, better);
                            }
                        }
                    }
                    for (auto& [phash, heap] : merged) {
                        // Best-first: `a` sorts before `b` iff `a` ranks better.
                        std::sort(heap.begin(), heap.end(), better);
                        int64_t pos = 1;
                        for (const WindowTopKCandidate& c : heap) {
                            b_row_m[p].push_back(c.morsel_idx);
                            b_row_r[p].push_back(c.row);
                            b_rn[p].push_back(pos++);
                        }
                    }
                    // Free this bucket's queued worker maps HERE, on the pool-let,
                    // not at global-state destruction: at 1M partitions × dop
                    // workers that is millions of map nodes, and freeing them
                    // serially after the pipeline measured ~1.8s of invisible
                    // teardown wall.
                    list.clear();
                    list.shrink_to_fit();
                }
            };
            fork_join(mnt, merge_worker);
        }
        std::vector<uint32_t> row_m, row_r;
        std::vector<int64_t> rn;
        for (size_t p = 0; p < kGBParts; ++p) {
            row_m.insert(row_m.end(), b_row_m[p].begin(), b_row_m[p].end());
            row_r.insert(row_r.end(), b_row_r[p].begin(), b_row_r[p].end());
            rn.insert(rn.end(), b_rn[p].begin(), b_rn[p].end());
        }
        size_t total = row_m.size();
        if (total == 0) return;
        std::vector<uint32_t> order(total);
        for (size_t i = 0; i < total; ++i) order[i] = static_cast<uint32_t>(i);

        // Same one-shot thread pool-let idiom as GroupBySink::finalize /
        // WindowSink::finalize — total is bounded by (#partitions * k), typically
        // small, so this is headroom for large-K/large-cardinality cases rather
        // than the primary win (that's avoiding the O(n log n) sort above).
        const std::vector<std::string>& names = g.morsels.front()->names;
        size_t num_chunks = (total + chunk_rows - 1) / chunk_rows;
        std::vector<MorselPtr> chunk_out(num_chunks);

        unsigned nt = static_cast<unsigned>(g.query_dop);
        if (nt > num_chunks) nt = static_cast<unsigned>(num_chunks);
        if (total < 200000) nt = 1;
        if (nt < 1) nt = 1;

        std::vector<ErrCtx> errs(nt);
        std::atomic<size_t> next_chunk{0};
        auto worker = [&](unsigned tid) {
            for (;;) {
                size_t ci = next_chunk.fetch_add(1);
                if (ci >= num_chunks) break;
                size_t start = ci * chunk_rows;
                size_t count = std::min(chunk_rows, total - start);
                MorselPtr m = gather_rows(g.morsels, order, start, count, row_m, row_r,
                                          names, errs[tid]);
                if (errs[tid].code != 0) return;
                uint32_t cn = static_cast<uint32_t>(count);
                int64_t* data = static_cast<int64_t*>(
                    draken_malloc((cn == 0 ? 1 : cn) * sizeof(int64_t)));
                for (uint32_t j = 0; j < cn; ++j) data[j] = rn[start + j];
                DrakenVector v;
                v.data = data; v.selection = draken_identity_sel(cn); v.data_length = cn; v.length = cn;
                v.validity = nullptr; v.type = DRAKEN_INT64;
                v.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
                CxxColumn c;
                c.own = std::make_shared<VectorOwner>(
                    v, OwnedBuffer<void>(data), OwnedBuffer<uint8_t>(nullptr));
                c.own->logical_type = nullptr;
                c.view = c.own->vec;
                m->columns.push_back(std::move(c));
                m->names.push_back(out_name);
                chunk_out[ci] = std::move(m);
            }
        };
        fork_join(nt, worker);
        for (ErrCtx& e : errs) {
            if (e.code != 0) { err = e; return; }
        }
        for (MorselPtr& m : chunk_out) {
            if (!out->append(m)) {
                err.code = 1;
                err.msg = out->error().c_str();
                return;
            }
        }
    }
};

}  // namespace opteryx::engine
