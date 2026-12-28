#pragma once
// draken/morsels/sort.hpp — THE sort. One implementation, pure C++.
//
// Used by rugo (standalone, no query engine) and by opteryx's ORDER BY / Heap Sort /
// Window operators (src/cpp/engine/native_sort.hpp re-exports these names and wraps
// them in its Sink classes). Nothing here depends on the engine (no Sink, no
// MorselBuffer) or on Python — only draken's own vector/morsel types.
//
// STAGES (full sort):
//   0. a parallel run census (sort_run_census) over adjacent pairs, when the input
//      is wide enough for more than one thread: no descent at all means the input is
//      already in order and the sort is the identity; a transition count that proves
//      vergesort would decline skips stage 1.
//   1. vergesort run-detection prepass — exploits pre-existing order (time-series,
//      already-clustered data) in O(n) instead of O(n log n).
//   2. if vergesort declines (too many runs): a parallel LSD radix sort when every key
//      normalizes to one uint64 (radix_sort_perm), otherwise a parallel stable
//      comparison sort.
//   The LIMIT/TopN case skips both and uses std::partial_sort — O(n log k) is already
//   cheaper than either stage when k is small. A large k takes the full sort and
//   reads its first k rows instead (topn_full_sort_cheaper).
//
// KEYS: each ORDER BY column is normalized to an order-preserving scalar
// (sort_num_key), so the comparator never re-interprets raw types. Where every key
// column normalizes to a single uint64 and there are at most SORT_AOS_MAX_PARTS of
// them, the keys are packed ROW-CONTIGUOUS (RowKeyN) and compared with a per-part
// short-circuit (AoSKeyCmpN) — measured 1.03-1.36x over the per-column SortKeyCmp,
// because a tie on part k finds part k+1 in the same cache line instead of in a
// separate array. A DECIMAL128 key packs as two such parts (sort_i128_parts), so the
// limit counts PARTS. Everything else (string keys outside the radix, UUID, more than
// SORT_AOS_MAX_PARTS parts) uses SortKeyCmp, which is the same ordering by a slower
// route — never a different answer.
//
// Ordering contract:
//   - Null placement is PER KEY and independent of direction (SortKeySpec::nulls_first).
//     The SQL default the planner resolves when no NULLS clause is written is
//     "NULL is the lowest value": NULLS FIRST under ASC, NULLS LAST under DESC.
//   - Floats: IEEE total order -inf .. -0.0==+0.0 .. +inf, NaN sorts HIGHEST
//     (draken rule; -0.0 canonicalized to +0.0).
//   - Strings (VARCHAR/NVARCHAR/VARBINARY): unsigned byte-wise comparison
//     (== codepoint order for UTF-8), shorter prefix first.
//   - Multi-key: lexicographic, most significant first; the sort is stable.
//
// The row gather here is the general "take these rows, in this order, from this list
// of morsels" utility — also used by joins, UNNEST, and LIMIT's partial slice.

#include <algorithm>
#include <array>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "core/string_slot.h"    // DrakenStringSlot, str_length, str_data
#include "core/tracked_allocator.h"   // TrackedUninitAllocator — radix scratch is charged
#include "core/vector_owner.h"   // VectorOwner, OwnedBuffer
#include "core/vector_alloc.h"   // draken_zero_sel — the DRAKEN_NULL gather arm
#include "core/vergesort.h"      // vergesort_generic — stage 1
#include "logical_type.h"        // LogicalType + draken_type_itemsize
#include "morsels/cxx_morsel.h"  // CxxMorsel, CxxColumn, ErrCtx
#include "ops/uuid_ops.h"        // uuid_key — UUID sort order

using MorselPtr = std::shared_ptr<CxxMorsel>;

// Every field is REQUIRED: the explicit constructor makes a two-field brace init
// (`SortKeySpec{idx, asc}`) a compile error instead of a silent nulls_first=false.
// The default constructor exists only for Cython's declare-then-assign pattern,
// which must set all three fields.
struct SortKeySpec {
    size_t col_idx;
    bool ascending;
    bool nulls_first;   // resolved by the planner; never implied by `ascending` here
    SortKeySpec() = default;
    SortKeySpec(size_t c, bool asc, bool nf) : col_idx(c), ascending(asc), nulls_first(nf) {}
};

// CANONICAL string layout (buffers.h / draken's own kernels, e.g.
// string_predicates.h): a string DrakenVector's `data` points at a
// DrakenStringArena STRUCT — slots and arena live inside it. NOT a raw
// DrakenStringSlot array with the arena on the owner; that convention exists in
// the GROUP BY key store, but mismatches everything the live scan actually
// produces — flagged, not copied. Read and WRITE the canonical form here.
inline const DrakenStringArena* string_arena_of(const DrakenVector& v) {
    return static_cast<const DrakenStringArena*>(v.data);
}

inline bool sort_row_valid(const DrakenVector& v, uint32_t row) {
    return v.validity == nullptr || ((v.validity[row >> 3] >> (row & 7)) & 1u);
}

// ORDER BY / sort-KEY string-ness: the types with a defined byte collation.
// NOT the storage predicate — VARIANT is stored identically (German string) but
// has no defined ordering, so it must never reach the key comparator. Value-moving
// paths (gather, join payload) use draken_type_is_string_storage instead; keeping
// the two apart is what lets VARIANT be carried without becoming sortable.
inline bool sort_type_is_string(DrakenType t) {
    return t == DRAKEN_VARCHAR || t == DRAKEN_NVARCHAR || t == DRAKEN_VARBINARY;
}

inline bool sort_key_type_supported(DrakenType t) {
    switch (t) {
        case DRAKEN_INT8: case DRAKEN_INT16: case DRAKEN_INT32: case DRAKEN_INT64:
        case DRAKEN_DECIMAL: case DRAKEN_DATE32: case DRAKEN_TIMESTAMP64:
        case DRAKEN_TIME32: case DRAKEN_TIME64: case DRAKEN_BOOL:
        case DRAKEN_FLOAT32: case DRAKEN_FLOAT64:
        case DRAKEN_VARCHAR: case DRAKEN_NVARCHAR: case DRAKEN_VARBINARY:
        case DRAKEN_DECIMAL128:   // int128 lane in SortKeyColumn
        case DRAKEN_UUID:         // int128 lane, memcmp order (uuid_key, sign-flipped)
        case DRAKEN_UINT8: case DRAKEN_UINT16: case DRAKEN_UINT32: case DRAKEN_UINT64:  // E33
            return true;
        default:
            return false;   // ARRAY/INTERVAL/VARIANT keys: fail loud
    }
}

// Order-preserving uint64 key for a non-null fixed-width value (validity is the
// caller's dimension). Integers/temporals/bool: sign-flip into unsigned order.
// Floats: negatives -> ~bits, positives -> bits|SIGN — the CORRECT total order.
//
// NOTE the float arms below: the sign bit is PRESERVED (set on positives, inverted
// along with everything else on negatives), never masked off. Masking it away is
// exactly the bug that made the retired Vector.compress()-based key path sort small
// negatives above large positives; see tests/compiled/morsel_ops/test_sort.py's
// float sign-order regression case.
inline uint64_t sort_float_key(double d) {
    constexpr uint64_t SIGN = 0x8000000000000000ULL;
    if (d != d) return UINT64_MAX;   // NaN sorts highest (draken rule)
    if (d == 0.0) d = 0.0;           // canonicalize -0.0
    uint64_t bits;
    std::memcpy(&bits, &d, sizeof(bits));
    return (bits & SIGN) ? ~bits : (bits | SIGN);
}

inline uint64_t sort_num_key(const DrakenVector& v, uint32_t row) {
    constexpr uint64_t SIGN = 0x8000000000000000ULL;
    uint32_t phys = v.selection[row];
    int64_t sv = 0;
    switch (v.type) {
        case DRAKEN_INT8:   sv = static_cast<const int8_t*>(v.data)[phys]; break;
        case DRAKEN_INT16:  sv = static_cast<const int16_t*>(v.data)[phys]; break;
        case DRAKEN_INT32:
        case DRAKEN_DATE32:
        case DRAKEN_TIME32: sv = static_cast<const int32_t*>(v.data)[phys]; break;
        case DRAKEN_INT64:
        case DRAKEN_DECIMAL:
        case DRAKEN_TIMESTAMP64:
        case DRAKEN_TIME64: sv = static_cast<const int64_t*>(v.data)[phys]; break;
        case DRAKEN_BOOL:
            sv = (static_cast<const uint8_t*>(v.data)[phys >> 3] >> (phys & 7)) & 1u;
            break;
        // E33 — genuinely unsigned: already naturally ordered when compared as
        // uint64_t directly, so no sign-flip (unlike the signed cases above,
        // which need `^ SIGN` to make unsigned-comparison equal signed-order).
        // Return here rather than falling through to the `sv ^ SIGN` tail.
        case DRAKEN_UINT8:  return static_cast<uint64_t>(static_cast<const uint8_t* >(v.data)[phys]);
        case DRAKEN_UINT16: return static_cast<uint64_t>(static_cast<const uint16_t*>(v.data)[phys]);
        case DRAKEN_UINT32: return static_cast<uint64_t>(static_cast<const uint32_t*>(v.data)[phys]);
        case DRAKEN_UINT64: return static_cast<const uint64_t*>(v.data)[phys];
        case DRAKEN_FLOAT32:
        case DRAKEN_FLOAT64:
            return sort_float_key((v.type == DRAKEN_FLOAT32)
                ? static_cast<double>(static_cast<const float*>(v.data)[phys])
                : static_cast<const double*>(v.data)[phys]);
        default: return 0;   // unreachable — sort_key_type_supported checked first
    }
    return static_cast<uint64_t>(sv) ^ SIGN;
}

// ---- normalized key columns over a flattened morsel list -------------------------

// A sort's per-row working arrays (key lanes, packed keys): charged to the process
// memory account (tracked_allocator.h) so the charged figure and the chunk cache's
// give-way see them. Same value-initialising semantics as std::vector.
template <class T>
using SortLane = std::vector<T, draken::TrackedAllocator<T>>;

struct SortKeyColumn {
    bool asc = true;
    bool nulls_first = true;
    bool is_str = false;
    bool is_i128 = false;
    bool is_uuid = false;                   // is_i128 lane holding a UUID order key
    SortLane<uint8_t> valid;
    SortLane<uint64_t> num;                 // fixed-width path
    SortLane<__int128> num128;              // DECIMAL128 path (raw ordering == value
                                            //  ordering at one scale)
    SortLane<const uint8_t*> sptr;          // string path (points into source buffers,
    SortLane<uint32_t> slen;                //  which the caller keeps alive)
};

// Rows each team member must own before another member is worth spawning. Matches the
// granularity the stable comparison sort already threads at (one thread below 200k).
inline constexpr size_t SORT_TEAM_ROWS_PER_THREAD = 65536;

inline unsigned sort_team_width(size_t n, unsigned nthreads) {
    size_t cap = n / SORT_TEAM_ROWS_PER_THREAD;
    if (cap < 1) cap = 1;
    unsigned nt = nthreads < 1 ? 1u : nthreads;
    return cap < nt ? static_cast<unsigned>(cap) : nt;
}

// Run fn(t) for t in [0, nt) — member 0 on the calling thread.
template <class Fn>
inline void sort_team_run(unsigned nt, Fn fn) {
    std::vector<std::thread> team;
    team.reserve(nt > 0 ? nt - 1 : 0);
    for (unsigned t = 1; t < nt; ++t) team.emplace_back([&fn, t]() { fn(t); });
    fn(0);
    for (std::thread& th : team) th.join();
}

// First global row of each morsel in the flattened row order every helper here shares
// (morsel by morsel, row by row): off[i] = first row of ms[i], off.back() = total.
inline std::vector<size_t> sort_morsel_offsets(const std::vector<MorselPtr>& ms) {
    std::vector<size_t> off(ms.size() + 1, 0);
    for (size_t i = 0; i < ms.size(); ++i) off[i + 1] = off[i] + ms[i]->num_rows();
    return off;
}

// fn(mb, me) over contiguous morsel ranges [mb, me), one range per team member,
// balanced by ROWS: a member takes every morsel whose first row falls in its share.
// Width follows sort_team_width, so nthreads == 1 (a caller running ON an execution
// worker, which must not fan out) runs fn(0, all) on the calling thread. fn writes
// pre-sized buffers by index and must not allocate: sort_team_run does not carry
// exceptions across threads.
template <class Fn>
inline void sort_for_morsel_ranges(const std::vector<size_t>& off, unsigned nthreads, Fn fn) {
    const size_t nm = off.size() - 1;
    const size_t n = off[nm];
    unsigned nt = sort_team_width(n, nthreads);
    if (nt > nm) nt = nm < 1 ? 1u : static_cast<unsigned>(nm);
    if (nt <= 1) { fn(size_t{0}, nm); return; }
    sort_team_run(nt, [&off, &fn, nm, n, nt](unsigned t) {
        auto first_at = [&off, nm](size_t row) {
            return static_cast<size_t>(
                std::lower_bound(off.begin(), off.begin() + nm, row) - off.begin());
        };
        const size_t mb = first_at(n * t / nt);
        const size_t me = t + 1 == nt ? nm : first_at(n * (t + 1) / nt);
        fn(mb, me);
    });
}

// Normalized key lanes for `spec` over the flattened rows of `ms`. Typing and the
// range/type checks run serially (one check per morsel); every lane is then sized
// to the row count once and filled BY INDEX, a morsel range per team member
// (sort_for_morsel_ranges) — no per-row push_back. nthreads defaults to 1 for the
// callers that run on an execution worker.
inline bool build_sort_keys(const std::vector<MorselPtr>& ms,
                            const std::vector<SortKeySpec>& spec,
                            std::vector<SortKeyColumn>& out, ErrCtx& err,
                            unsigned nthreads = 1) {
    out.clear();
    out.resize(spec.size());
    const std::vector<size_t> off = sort_morsel_offsets(ms);
    const size_t total = off.back();
    for (size_t k = 0; k < spec.size(); ++k) {
        SortKeyColumn& col = out[k];
        col.asc = spec[k].ascending;
        col.nulls_first = spec[k].nulls_first;
        bool typed = false;
        for (const MorselPtr& m : ms) {
            if (m->num_rows() == 0) continue;
            if (spec[k].col_idx >= m->columns.size()) {
                err.code = 1;
                err.msg = "SortSink: key column index out of range";
                return false;
            }
            const DrakenVector& v = m->columns[spec[k].col_idx].view;
            if (v.length != m->num_rows()) {
                // The lanes are indexed by the morsel's row offsets: a key column of
                // another length would misalign every later row's key.
                err.code = 1;
                err.msg = "SortSink: key column length differs from its morsel's row "
                          "count — fail loud, never a misaligned key";
                return false;
            }
            if (!typed) {
                if (!sort_key_type_supported(v.type)) {
                    err.code = 1;
                    err.msg = "SortSink: unsupported ORDER BY key column type — fail "
                              "loud, never a silent wrong order";
                    return false;
                }
                col.is_str = sort_type_is_string(v.type);
                col.is_i128 = (v.type == DRAKEN_DECIMAL128 || v.type == DRAKEN_UUID);
                col.is_uuid = (v.type == DRAKEN_UUID);
                typed = true;
            }
        }
        col.valid.resize(total);
        if (col.is_str) { col.sptr.resize(total); col.slen.resize(total); }
        else if (col.is_i128) { col.num128.resize(total); }
        else { col.num.resize(total); }
    }
    sort_for_morsel_ranges(off, nthreads, [&ms, &spec, &out, &off](size_t mb, size_t me) {
        for (size_t mi = mb; mi < me; ++mi) {
            const CxxMorsel& m = *ms[mi];
            const uint32_t rows = m.num_rows();
            if (rows == 0) continue;
            const size_t base = off[mi];
            for (size_t k = 0; k < spec.size(); ++k) {
                SortKeyColumn& col = out[k];
                const DrakenVector& v = m.columns[spec[k].col_idx].view;
                uint8_t* valid = col.valid.data() + base;
                if (col.is_str) {
                    const DrakenStringArena* sa = string_arena_of(v);
                    uint32_t* slen = col.slen.data() + base;
                    const uint8_t** sptr = col.sptr.data() + base;
                    for (uint32_t r = 0; r < rows; ++r) {
                        const bool ok = sort_row_valid(v, r);
                        valid[r] = ok ? 1 : 0;
                        if (ok) {
                            const DrakenStringSlot* slot = &sa->slots[v.selection[r]];
                            slen[r] = str_length(slot);
                            sptr[r] = reinterpret_cast<const uint8_t*>(str_data(slot, sa->arena));
                        } else {
                            slen[r] = 0;
                            sptr[r] = nullptr;
                        }
                    }
                } else if (col.is_i128) {
                    __int128* num128 = col.num128.data() + base;
                    const bool is_uuid = col.is_uuid;
                    for (uint32_t r = 0; r < rows; ++r) {
                        const bool ok = sort_row_valid(v, r);
                        valid[r] = ok ? 1 : 0;
                        __int128 kv = 0;
                        if (ok) {
                            const uint8_t* p = static_cast<const uint8_t*>(v.data)
                                               + static_cast<size_t>(v.selection[r]) * 16u;
                            if (is_uuid) {
                                // memcmp order as a signed key (the lane compares signed).
                                kv = draken::ops::uuid_order_key(p);
                            } else {
                                std::memcpy(&kv, p, 16u);
                            }
                        }
                        num128[r] = kv;
                    }
                } else {
                    uint64_t* num = col.num.data() + base;
                    for (uint32_t r = 0; r < rows; ++r) {
                        const bool ok = sort_row_valid(v, r);
                        valid[r] = ok ? 1 : 0;
                        num[r] = ok ? sort_num_key(v, r) : 0;
                    }
                }
            }
        }
    });
    return true;
}

// Multi-key row comparator over normalized SortKeyColumns — the GENERAL path: any
// number of key columns, any supported key type. The AoS comparator below is a
// faster route to the SAME ordering for the subset of cases it accepts; this one is
// the definition both must agree with.
//
// Two-sided so the external sort's merge (rows of DIFFERENT runs, each with its own
// key lanes) compares through this same definition; SortKeyCmp passes one set twice.
// The lanes in `ka` and `kb` must come from the same `spec`.
inline bool sort_key_less(const std::vector<SortKeyColumn>& ka, uint32_t a,
                          const std::vector<SortKeyColumn>& kb, uint32_t b) {
    for (size_t k = 0; k < ka.size(); ++k) {
        const SortKeyColumn& c = ka[k];
        const SortKeyColumn& d = kb[k];
        int cmp;
        uint8_t va = c.valid[a], vb = d.valid[b];
        if (!va || !vb) {
            if (va == vb) continue;                 // both NULL: equal on this key
            // Null placement is NOT subject to direction: a precedes b exactly
            // when a is the NULL and NULLs go first.
            return (!va) == c.nulls_first;
        } else if (c.is_str) {
            uint32_t la = c.slen[a], lb = d.slen[b];
            uint32_t common = la < lb ? la : lb;
            int r = common ? std::memcmp(c.sptr[a], d.sptr[b], common) : 0;
            cmp = r != 0 ? r : (la < lb ? -1 : (la > lb ? 1 : 0));
        } else if (c.is_i128) {
            cmp = c.num128[a] < d.num128[b] ? -1
                : (c.num128[a] > d.num128[b] ? 1 : 0);
        } else {
            cmp = c.num[a] < d.num[b] ? -1 : (c.num[a] > d.num[b] ? 1 : 0);
        }
        if (cmp != 0) return c.asc ? (cmp < 0) : (cmp > 0);
    }
    return false;   // equal — stability preserves arrival order
}

struct SortKeyCmp {
    const std::vector<SortKeyColumn>& keys;
    bool operator()(uint32_t a, uint32_t b) const { return sort_key_less(keys, a, keys, b); }
};

// ---- AoS (row-contiguous) key layout — the fast comparator ------------------------

// Widest key (in PARTS) worth specializing. ClickBench/TPC-H/H2O/JOB top out at 4
// columns (TPC-H q02/q16) and 80% are single-column, but TPC-DS window/rollup sorts
// carry 5-6 (q47: 6, q57: 5) and took SortKeyCmp at 4. 8 is the hard ceiling: the
// per-row validity mask is one uint8_t, one bit per part. Beyond it, SortKeyCmp
// handles it — same order, one indirection more per compare.
inline constexpr size_t SORT_AOS_MAX_PARTS = 8;
static_assert(SORT_AOS_MAX_PARTS <= 8, "the per-row validity mask is a uint8_t: one bit per part");

// Validity lives in a SEPARATE compact side array, NOT in RowKeyN. A leading
// uint8_t next to uint64_t parts[] pads the struct up to the next 8-byte multiple
// (measured: RowKeyN<3> would be 32B instead of 24B, RowKeyN<4> 40B instead of 32B
// — 25-33% more memory traffic on EVERY comparison, to carry a byte only the rare
// null path reads). Keeping `parts` unpadded is the whole point of the layout; the
// masks pack 64-rows-per-cache-line in their own array.
template <int NPARTS>
struct RowKeyN {
    uint64_t parts[NPARTS];   // direction (asc/desc) pre-baked via bit-flip
};
static_assert(sizeof(RowKeyN<1>) == 8,  "RowKeyN<1> must be unpadded");
static_assert(sizeof(RowKeyN<2>) == 16, "RowKeyN<2> must be unpadded");
static_assert(sizeof(RowKeyN<3>) == 24, "RowKeyN<3> must be unpadded");
static_assert(sizeof(RowKeyN<4>) == 32, "RowKeyN<4> must be unpadded");
static_assert(sizeof(RowKeyN<5>) == 40, "RowKeyN<5> must be unpadded");
static_assert(sizeof(RowKeyN<6>) == 48, "RowKeyN<6> must be unpadded");
static_assert(sizeof(RowKeyN<7>) == 56, "RowKeyN<7> must be unpadded");
static_assert(sizeof(RowKeyN<8>) == 64, "RowKeyN<8> must be unpadded");

// Mirrors SortKeyCmp's null semantics exactly: both NULL -> next part; one NULL ->
// a precedes b iff a is the NULL and that part's NULLs go first. Direction never
// touches the null arm.
//
// The hot (no-null) path is a plain `parts[k] < parts[k]` with NO direction branch
// (direction is baked into the value at construction) and NO type branch (the key
// is already normalized). The null check is only taken when a null is actually in
// the compared pair.
template <int NPARTS>
struct AoSKeyCmpN {
    const RowKeyN<NPARTS>* rows;
    const uint8_t* valid_masks;
    std::array<bool, NPARTS> nulls_first;
    bool operator()(uint32_t a, uint32_t b) const {
        const RowKeyN<NPARTS>& ra = rows[a];
        const RowKeyN<NPARTS>& rb = rows[b];
        uint8_t ma = valid_masks[a], mb = valid_masks[b];
        for (int k = 0; k < NPARTS; ++k) {
            bool va = (ma >> k) & 1u;
            bool vb = (mb >> k) & 1u;
            if (!va || !vb) {
                if (va == vb) continue;              // both null here -> next part
                return (!va) == nulls_first[k];
            }
            if (ra.parts[k] != rb.parts[k]) return ra.parts[k] < rb.parts[k];
        }
        return false;   // equal — stability preserves arrival order
    }
};

// A DECIMAL128 key packs as TWO uint64 parts — high half then low half of its
// sign-flipped value — so the AoS/radix paths count PARTS, not key columns: part p
// of a RowKeyN is not keys[p] once a DECIMAL128 precedes it. Both halves carry the
// key's validity bit and NULL placement, which reproduces SortKeyCmp's null arm (one
// NULL decides on the high half; both NULL tie on both halves). UUID rides the same
// __int128 lane but stays on SortKeyCmp: only DECIMAL128 was taken onto this path.
inline bool sort_key_two_parts(const SortKeyColumn& c) { return c.is_i128 && !c.is_uuid; }

inline size_t sort_part_count(const std::vector<SortKeyColumn>& keys) {
    size_t parts = 0;
    for (const SortKeyColumn& c : keys) parts += sort_key_two_parts(c) ? 2u : 1u;
    return parts;
}

inline bool keys_have_two_part(const std::vector<SortKeyColumn>& keys) {
    for (const SortKeyColumn& c : keys) {
        if (sort_key_two_parts(c)) return true;
    }
    return false;
}

// Order-preserving halves of a signed int128: flip the sign bit, then high/low.
// Unsigned (hi, lo) lexicographic order == signed int128 order.
inline void sort_i128_parts(__int128 v, uint64_t& hi, uint64_t& lo) {
    const unsigned __int128 u =
        static_cast<unsigned __int128>(v) ^ (static_cast<unsigned __int128>(1) << 127);
    hi = static_cast<uint64_t>(u >> 64);
    lo = static_cast<uint64_t>(u);
}

// The AoS key packs uint64 parts, so it can only represent columns whose normalized
// key IS uint64 parts: no strings (pointer+length), no UUID. DECIMAL128 takes two
// parts. Those, and anything wider than SORT_AOS_MAX_PARTS parts, take SortKeyCmp.
inline bool aos_keys_eligible(const std::vector<SortKeyColumn>& keys) {
    if (keys.empty()) return false;
    for (const SortKeyColumn& c : keys) {
        if (c.is_str || c.is_uuid) return false;
    }
    return sort_part_count(keys) <= SORT_AOS_MAX_PARTS;
}

// ---- string keys in the radix: an order-preserving 8-byte prefix + tie fix-up -----
//
// A string key column joins the radix as ONE AoS part: its first 8 bytes, big-endian,
// zero-padded (string_prefix_key). That order is a COARSENING of the string order
// (memcmp, then shorter first): a < b implies prefix(a) <= prefix(b). So after the
// stable radix, the only rows that can still be out of order are runs of rows
// IDENTICAL on every part — and radix_fixup_ties stable_sorts exactly those runs with
// the full SortKeyCmp. Radix stable + fix-up stable within ties = std::stable_sort's
// permutation. The prefix parts are NEVER compared by AoSKeyCmpN: with a string key,
// every comparison-based stage (census, vergesort, Top-N, small n) uses SortKeyCmp.
//
// Measured 2026-10-10 on real columns (2M-row samples), the fix-up's comparison work
// as a share of a full comparison sort at an 8-byte prefix: SearchPhrase 4%, h2o id1
// 0%, h2o id3 68%, TPC-H comments 42-43%, Title 55%, Referer 67%, URL 88%. Long text
// needs the next bytes (MSD recursion inside the fix-up) to gain much; short strings
// are settled by the radix alone.
//
// The 8 bytes start AFTER the column's common prefix (string_key_skip): bytes
// every valid value shares carry no order, so a URL column keys on its path, not on
// "https://". Order is unchanged — with equal leading bytes, memcmp-then-length order
// is the suffixes' order — and the fix-up continues from the same offset.
inline constexpr unsigned SORT_STRING_PREFIX_BYTES = 8;

inline uint64_t string_prefix_key(const uint8_t* p, uint32_t len) {
    uint64_t k = 0;
    const uint32_t m = len < SORT_STRING_PREFIX_BYTES ? len : SORT_STRING_PREFIX_BYTES;
    for (uint32_t i = 0; i < m; ++i) k |= static_cast<uint64_t>(p[i]) << (56 - 8 * i);
    return k;
}

// How many leading bytes string key `c`'s radix prefix skips: the bytes every VALID
// value shares (NULLs carry none), or 0 when skipping cannot pay. A serial probe of
// the first SORT_SKIP_PROBE_ROWS rows decides: under SORT_STRING_SKIP_MIN shared bytes
// the unskipped 8-byte key already varies enough (and a longer key only adds radix
// passes), and with every probed value within 8 bytes the key already holds them
// whole. MEASURED 2026-11-05 (1M rows): without the probe, random text, 3-byte and
// 2-byte prefixes ran 3-8% slower on the scan and team start alone.
// shortcut: decided on the first rows; a column whose shared prefix or long values only
// show past the probe keeps 0 — correct, just unskipped; widen the probe if that shows up.
// Past the probe each team member shrinks the bound over its slice and stops at 0.
inline constexpr size_t SORT_SKIP_PROBE_ROWS = 4096;
inline constexpr uint32_t SORT_STRING_SKIP_MIN = 4;

inline uint32_t string_key_skip(const SortKeyColumn& c, size_t n, unsigned nthreads) {
    size_t ref = 0;
    while (ref < n && !c.valid[ref]) ++ref;
    if (ref == n) return 0;
    const uint8_t* rp = c.sptr[ref];
    // Shrink bound `k` to the bytes row i shares with the reference row.
    auto shared = [&](size_t i, uint32_t k) {
        const uint32_t m = c.slen[i] < k ? c.slen[i] : k;
        const uint8_t* q = c.sptr[i];
        uint32_t j = 0;
        while (j < m && q[j] == rp[j]) ++j;
        return j;
    };
    uint32_t k = c.slen[ref];
    uint32_t longest = 0;
    const size_t pe = n - ref < SORT_SKIP_PROBE_ROWS ? n : ref + SORT_SKIP_PROBE_ROWS;
    for (size_t i = ref; i < pe && k >= SORT_STRING_SKIP_MIN; ++i) {
        if (!c.valid[i]) continue;
        k = shared(i, k);
        longest = c.slen[i] > longest ? c.slen[i] : longest;
    }
    if (k < SORT_STRING_SKIP_MIN || longest <= SORT_STRING_PREFIX_BYTES) return 0;
    const size_t rest = n - pe;
    const unsigned nt = sort_team_width(rest, nthreads);
    std::vector<uint32_t> part(nt, k);
    sort_team_run(nt, [&](unsigned t) {
        const size_t lo = pe + rest * t / nt, hi = pe + rest * (t + 1) / nt;
        uint32_t b = k;
        for (size_t i = lo; i < hi && b > 0; ++i)
            if (c.valid[i]) b = shared(i, b);
        part[t] = b;
    });
    for (uint32_t v : part) k = v < k ? v : k;
    return k;
}

// Per PART: the bytes the string part's key skips (string_key_skip; 0 for every
// other part). NPARTS is sort_part_count(keys).
template <int NPARTS>
inline std::array<uint32_t, NPARTS> string_key_skips(const std::vector<SortKeyColumn>& keys,
                                                     size_t n, unsigned nthreads) {
    std::array<uint32_t, NPARTS> skip{};
    int k = 0;
    for (const SortKeyColumn& c : keys) {
        if (c.is_str) skip[k] = string_key_skip(c, n, nthreads);
        k += sort_key_two_parts(c) ? 2 : 1;
    }
    return skip;
}

// The radix accepts strings (as prefix parts) and DECIMAL128 (two parts); UUID and
// more than SORT_AOS_MAX_PARTS parts still not.
inline bool radix_keys_eligible(const std::vector<SortKeyColumn>& keys) {
    if (keys.empty()) return false;
    for (const SortKeyColumn& c : keys) {
        if (c.is_uuid) return false;
    }
    return sort_part_count(keys) <= SORT_AOS_MAX_PARTS;
}

inline bool keys_have_string(const std::vector<SortKeyColumn>& keys) {
    for (const SortKeyColumn& c : keys) {
        if (c.is_str) return true;
    }
    return false;
}

// Smallest TopN limit at which building the AoS keys pays for itself.
//
// MEASURED 2026-07-28, dev/sort_key_bench/bench_unified_sort.cpp (5M rows, 2 key
// columns), AoS vs the per-column comparator on the std::partial_sort path:
//     LIMIT 10 / 100 / 1k -> 0.68x / 0.67x / 0.73x   (AoS LOSES)
//     LIMIT 10k           -> 1.07x                    (break-even)
//     LIMIT 50k / 100k    -> 1.40x / 1.84x            (AoS wins)
// A small-k partial_sort compares each row about once, against a heap top that stays
// hot in cache — there is almost nothing for a cheaper comparator to save, so the
// O(n) key build is pure added cost. A full sort does O(n log n) comparisons and
// amortises the same build many times over. 16384 sits clear of the break-even so
// the fast path is only taken where it is an unambiguous win.
inline constexpr size_t SORT_AOS_TOPN_MIN = 16384;

// Build the AoS keys only when the sort will do enough comparisons to earn the O(n)
// build. A TopN that is most of its input never reaches here as a partial sort:
// sort_perm sends it down the full path first (topn_full_sort_cheaper).
inline bool aos_build_worth_it(size_t n, size_t take_first) {
    return take_first >= n || take_first >= SORT_AOS_TOPN_MIN;
}

template <int NPARTS>
inline void build_aos_keys(const std::vector<SortKeyColumn>& keys, size_t n,
                           SortLane<RowKeyN<NPARTS>>& rows_out,
                           SortLane<uint8_t>& masks_out,
                           std::array<bool, NPARTS>& nulls_first_out) {
    rows_out.resize(n);
    masks_out.resize(n);
    for (int k = 0; k < NPARTS; ++k) nulls_first_out[k] = keys[k].nulls_first;
    for (size_t i = 0; i < n; ++i) {
        uint8_t mask = 0;
        for (int k = 0; k < NPARTS; ++k) {
            const SortKeyColumn& c = keys[k];
            if (c.valid[i]) mask |= static_cast<uint8_t>(1u << k);
            uint64_t v = c.num[i];
            // DESC is a bit-flip of the normalized key, so the comparator never
            // branches on direction. Value is irrelevant when !valid — the mask
            // check short-circuits before it is read.
            rows_out[i].parts[k] = c.asc ? v : ~v;
        }
        masks_out[i] = mask;
    }
}

// build_aos_keys for the arms whose parts are not one-uint64-per-column: the string
// radix arm (sort_perm's DRAKEN_SORT_STR_ARM) and any key list with a DECIMAL128. A
// string part is its prefix key (string_prefix_key — compared by the radix, never by
// AoSKeyCmpN), a NULL's is 0 like c.num's; a DECIMAL128 fills two parts
// (sort_i128_parts), both carrying its validity bit and NULL placement. Kept apart
// from build_aos_keys so the numeric build carries no per-row string test: folding
// them measured the 100M-row int ORDER BY 6.6% slower end to end. NPARTS is the PART
// count (sort_part_count), not keys.size(). `skip[k]`: the string part's common prefix
// (string_key_skips), which its key starts after; 0 everywhere else.
template <int NPARTS>
inline void build_aos_keys_by_column(const std::vector<SortKeyColumn>& keys, size_t n,
                                     SortLane<RowKeyN<NPARTS>>& rows_out,
                                     SortLane<uint8_t>& masks_out,
                                     std::array<bool, NPARTS>& nulls_first_out,
                                     const std::array<uint32_t, NPARTS>& skip) {
    rows_out.resize(n);
    masks_out.resize(n);
    for (size_t i = 0; i < n; ++i) masks_out[i] = 0;
    int k = 0;   // next part
    for (const SortKeyColumn& c : keys) {   // column at a time: the type test is per column
        const bool asc = c.asc;
        RowKeyN<NPARTS>* rows = rows_out.data();
        uint8_t* masks = masks_out.data();
        const uint8_t* valid = c.valid.data();
        if (sort_key_two_parts(c)) {
            nulls_first_out[k] = c.nulls_first;
            nulls_first_out[k + 1] = c.nulls_first;
            const uint8_t bits = static_cast<uint8_t>(3u << k);
            const __int128* num128 = c.num128.data();
            for (size_t i = 0; i < n; ++i) {
                uint64_t hi, lo;
                sort_i128_parts(num128[i], hi, lo);
                rows[i].parts[k] = asc ? hi : ~hi;
                rows[i].parts[k + 1] = asc ? lo : ~lo;
                if (valid[i]) masks[i] |= bits;
            }
            k += 2;
            continue;
        }
        nulls_first_out[k] = c.nulls_first;
        const uint8_t bit = static_cast<uint8_t>(1u << k);
        if (c.is_str) {
            const uint8_t* const* sp = c.sptr.data();
            const uint32_t* sl = c.slen.data();
            const uint32_t sk = skip[k];   // every valid value is at least this long
            for (size_t i = 0; i < n; ++i) {
                const uint64_t v = valid[i] ? string_prefix_key(sp[i] + sk, sl[i] - sk) : 0;
                rows[i].parts[k] = asc ? v : ~v;
                if (valid[i]) masks[i] |= bit;
            }
        } else {
            const uint64_t* num = c.num.data();
            for (size_t i = 0; i < n; ++i) {
                rows[i].parts[k] = asc ? num[i] : ~num[i];
                if (valid[i]) masks[i] |= bit;
            }
        }
        k += 1;
    }
}

// ---- stage 2: parallel stable comparison sort ------------------------------------

// Full stable sort of `perm`, parallelized: each of `nt` threads stable_sorts its
// own disjoint contiguous slice (no shared writes, safe without locks), then the
// slices are merged pairwise in a binary tree.
// One-shot pool-let, same idiom as GroupBySink::finalize / UngroupedAggGlobal's
// COUNT(DISTINCT) merge — thread only when it's worth it.
//
// `nthreads` is the CALLER's width — the engine passes the query's authorised DOP, a
// standalone caller (rugo, draken's Python sort) passes its own. It used to be derived
// here as `min(16, hardware_concurrency() - 2)`, a second width behind the query's
// back that held a 192-vCPU host to 16 (removed 2026-09-23).
template <class Cmp>
inline void parallel_stable_sort_cmp(Cmp cmp, std::vector<uint32_t>& perm, unsigned nthreads) {
    const size_t n = perm.size();

    unsigned nt = nthreads;
    if (n < 200000) nt = 1;   // small: thread spawn/join overhead isn't worth it
    if (nt < 1) nt = 1;

    if (nt <= 1) {
        std::stable_sort(perm.begin(), perm.end(), cmp);
        return;
    }

    size_t chunk = (n + nt - 1) / nt;
    std::vector<std::pair<size_t, size_t>> ranges;
    for (size_t s = 0; s < n; s += chunk) ranges.emplace_back(s, std::min(s + chunk, n));

    std::vector<std::thread> threads;
    threads.reserve(ranges.size() - 1);
    for (size_t r = 1; r < ranges.size(); ++r) {
        threads.emplace_back([&perm, &cmp, &ranges, r]() {
            std::stable_sort(perm.begin() + static_cast<ptrdiff_t>(ranges[r].first),
                             perm.begin() + static_cast<ptrdiff_t>(ranges[r].second), cmp);
        });
    }
    std::stable_sort(perm.begin() + static_cast<ptrdiff_t>(ranges[0].first),
                     perm.begin() + static_cast<ptrdiff_t>(ranges[0].second), cmp);
    for (std::thread& t : threads) t.join();

    if (ranges.size() == 1) return;

    // Bottom-up merge into an explicit scratch buffer, ping-ponging each round —
    // deliberately NOT std::inplace_merge. inplace_merge's O(n) path depends on
    // successfully allocating a same-sized internal temp buffer; when that fails
    // (a real risk merging multi-million-element ranges) it silently falls back
    // to an O(n log n) rotation-based algorithm — correct, but a catastrophic,
    // easy-to-miss perf cliff at this scale. An explicit buffer makes every
    // round's O(n) cost guaranteed rather than a library heuristic.
    std::vector<uint32_t> scratch(n);
    uint32_t* src = perm.data();
    uint32_t* dst = scratch.data();
    while (ranges.size() > 1) {
        std::vector<std::pair<size_t, size_t>> next_ranges;
        for (size_t i = 0; i + 1 < ranges.size(); i += 2) {
            size_t a0 = ranges[i].first, a1 = ranges[i].second, a2 = ranges[i + 1].second;
            std::merge(src + a0, src + a1, src + a1, src + a2, dst + a0, cmp);
            next_ranges.emplace_back(a0, a2);
        }
        if (ranges.size() % 2 == 1) {
            const auto& last = ranges.back();
            std::copy(src + last.first, src + last.second, dst + last.first);
            next_ranges.push_back(last);
        }
        std::swap(src, dst);
        ranges = std::move(next_ranges);
    }
    if (src != perm.data()) std::copy(src, src + n, perm.data());
}

// Pre-unification entry point, kept for callers that hold SortKeyColumns and want
// the general comparator explicitly.
inline void parallel_stable_sort_perm(const std::vector<SortKeyColumn>& keys,
                                      std::vector<uint32_t>& perm, unsigned nthreads) {
    parallel_stable_sort_cmp(SortKeyCmp{keys}, perm, nthreads);
}

// ---- the full-sort stages ---------------------------------------------------------

// Run-count cutoff for the vergesort prepass: merge K sorted runs only when K is
// small enough that log2(K) merge passes beat sorting outright.
//
// DERIVED EMPIRICALLY, 2026-07-28, via dev/sort_key_bench/bench_vergesort_threshold.cpp
// (5M rows, AoS comparator, run counts 1..2048, 1-4 key columns, 0/30% nulls):
//     K=16 -> vergesort wins 1.16x / 1.20x / 1.28x across the three configurations
//     K=32 -> 0.90x / 1.03x / 0.95x  (at or below parity — loses in 2 of 3)
// so 16, not the 32 this file's predecessor used. That 32 was correct for the RADIX
// fallback it was written against ("our fallback is radix sort (O(8n)), which is much
// cheaper" — draken/core/vergesort.h); a comparison-sort fallback is dearer, which
// moves the crossover DOWN, not up. Re-derive if the fallback changes again.
// The threshold is conservative at small n: below 200k rows the fallback runs
// single-threaded, so vergesort wins by more than these numbers (measured with the
// fallback at full parallel strength).
inline constexpr uint32_t SORT_VERGESORT_THRESHOLD = 16;

// The same cutoff when the fallback is the RADIX sort (radix_sort_perm): a function
// of the radix team width, not a constant, because vergesort's merge is SERIAL while
// the radix runs on the whole team — the wider the team, the fewer runs a merge can
// afford. The merge costs ceil(log2 K) passes, so only 1 / 2 / 4 / 8 are distinct.
//
// MEASURED 2026-10-10 with a sweep of the merge vs radix_sort_perm over K equal
// sorted runs (1M and 10M rows, 1 and 2 key columns, 0% and 30% NULLs), radix time
// over merge time:
//     x86 i5-8500, team 4:  K=2 1.45-2.20  K=4 0.84-1.29 (tie)  K=8 0.59-0.89
//     x86 i5-8500, team 6:  K=2 1.27-1.97  K=4 0.74-1.17        K=8 0.52-0.82
//     Apple M5 Pro, team 16: K=2 0.46-1.06  K=4 0.24-0.51       K=8 0.17-0.38
// so: team <= 4 -> 4 runs, team <= 8 -> 2, wider -> 1 (vergesort then only reverses
// a single descending run). The 8 boundary interpolates between 6 and 16 — no team
// width in that range was measured. A team of 1 (n below ~131k) gets 4, the most
// merge-friendly value measured; small-n crossovers were not swept.
inline uint32_t sort_vergesort_radix_threshold(unsigned team_width) {
    if (team_width <= 4) return 4;
    if (team_width <= 8) return 2;
    return 1;
}

// ---- sort team: one thread team, phases separated by a barrier -------------------
//
// The radix sort runs up to ~10 dependent phases (key build, then per digit a
// histogram and a scatter). Spawning a thread set per phase would pay the spawn/join
// cost ten times over, so one team is spawned per sort and the phases are separated
// by this barrier.
class SortTeamBarrier {
    std::mutex mtx_;
    std::condition_variable cv_;
    const unsigned n_;
    unsigned waiting_ = 0;
    uint64_t generation_ = 0;
public:
    explicit SortTeamBarrier(unsigned n) : n_(n) {}
    void wait() {
        if (n_ <= 1) return;
        std::unique_lock<std::mutex> lk(mtx_);
        const uint64_t gen = generation_;
        if (++waiting_ == n_) {
            waiting_ = 0;
            ++generation_;
            cv_.notify_all();
            return;
        }
        cv_.wait(lk, [&] { return generation_ != gen; });
    }
};

// ---- stage 0: run census ------------------------------------------------------------
//
// Over the adjacent pairs (perm[p], perm[p+1]): `descents` counts pairs out of order
// (cmp(perm[p+1], perm[p])); `transitions` counts adjacent PAIRS whose descent-ness
// differs. vergesort_generic partitions the rows into runs, each either non-descending
// (no descent pair inside) or strictly descending (only descent pairs inside), with
// one boundary pair between consecutive runs. Two pairs of different class therefore
// cannot both lie inside one run, so every transition touches a boundary pair, and a
// boundary pair touches at most two transitions:
//     transitions <= 2 * (runs - 1)   =>   runs >= transitions / 2 + 1.
// So `transitions / 2 + 1 > threshold` PROVES vergesort would decline at `threshold`,
// and its serial O(n) scan can be skipped. `descents == 0` proves the input is
// already in order — vergesort's one-run case — so the sort is the identity.
//
// A member stops counting as soon as its own transitions reach the decline bound
// (`decided`): that alone settles both questions (a transition implies a descent).
// On random input that happens within the first few dozen pairs.
// When the census does NOT rule vergesort out, its transitions number fewer than
// 2 * threshold (<= 2 * SORT_VERGESORT_THRESHOLD), so it also records WHERE they are:
// with the descent-ness of pair 0 that determines vergesort's greedy run split
// exactly (sort_census_runs), and vergesort's own serial scan is never run on top of
// the parallel one — measured 4-10% of a 2-4-run sort on x86 at team width 4.
inline constexpr size_t SORT_CENSUS_MAX_POS = 2 * static_cast<size_t>(SORT_VERGESORT_THRESHOLD);

struct SortRunCensus {
    size_t descents = 0;
    size_t transitions = 0;
    bool decided = false;      // transitions already prove vergesort would decline
    bool first_desc = false;   // pair 0 is a descent (set by the range that starts at 0)
    uint32_t n_pos = 0;        // recorded transition pair indices, ascending
    size_t pos[SORT_CENSUS_MAX_POS];
};

inline bool sort_census_declines(const SortRunCensus& c, uint32_t threshold) {
    return c.decided || c.transitions / 2 + 1 > threshold;
}

// `cmp` is taken BY VALUE and the counters are plain locals: with a by-reference
// comparator and counters living in the (NRVO) result struct, the compiler cannot
// prove the counter stores leave the comparator's pointers alone and reloads them on
// every pair — measured 3x slower per pair than vergesort's by-value scan.
template <class Cmp>
inline SortRunCensus sort_census_range(Cmp cmp, const uint32_t* perm,
                                       size_t lo, size_t hi, uint32_t threshold) {
    // Pairs p in [lo, hi). The transition between pair lo-1 and pair lo belongs here.
    const size_t decide_at = 2 * static_cast<size_t>(threshold);
    SortRunCensus c;
    size_t descents = 0, transitions = 0;
    bool decided = false;
    const bool first = lo > 0 ? cmp(perm[lo], perm[lo - 1]) : cmp(perm[1], perm[0]);
    bool prev = first;
    for (size_t p = lo; p < hi; ++p) {
        const bool desc = cmp(perm[p + 1], perm[p]);
        descents += desc;
        if (__builtin_expect(desc != prev, 0)) {   // pair 0 seeds prev with itself
            // transitions < decide_at <= SORT_CENSUS_MAX_POS here, so the slot exists
            c.pos[transitions++] = p;
            if (transitions >= decide_at) { decided = true; break; }
        }
        prev = desc;
    }
    c.descents = descents;
    c.transitions = transitions;
    c.decided = decided;
    c.first_desc = lo == 0 ? first : false;
    c.n_pos = static_cast<uint32_t>(transitions);
    return c;
}

// The serial probe of the first SORT_CENSUS_PROBE pairs decides random input without
// spawning the team at all.
inline constexpr size_t SORT_CENSUS_PROBE = 4096;

template <class Cmp>
inline SortRunCensus sort_run_census(const Cmp& cmp, const uint32_t* perm, size_t n,
                                     unsigned nthreads, uint32_t threshold) {
    SortRunCensus total;
    if (n < 2) return total;
    const size_t npairs = n - 1;
    const size_t probe = npairs < SORT_CENSUS_PROBE ? npairs : SORT_CENSUS_PROBE;
    SortRunCensus head = sort_census_range(cmp, perm, 0, probe, threshold);
    if (head.decided || probe == npairs) return head;

    const size_t rest = npairs - probe;
    const unsigned nt = sort_team_width(rest, nthreads);
    std::vector<SortRunCensus> part(nt);
    sort_team_run(nt, [&](unsigned t) {
        size_t lo = probe + rest * t / nt, hi = probe + rest * (t + 1) / nt;
        part[t] = sort_census_range(cmp, perm, lo, hi, threshold);
    });
    total = head;
    for (const SortRunCensus& c : part) {
        total.descents += c.descents;
        total.transitions += c.transitions;
        total.decided = total.decided || c.decided;
        // Positions are only needed (and only fit) when vergesort is not ruled out;
        // ranges are in pair order, so concatenation keeps them ascending.
        for (uint32_t k = 0; k < c.n_pos && total.n_pos < SORT_CENSUS_MAX_POS; ++k)
            total.pos[total.n_pos++] = c.pos[k];
    }
    return total;
}

// vergesort_generic's greedy run split, rebuilt from a census that did not rule it
// out (so its recorded positions are complete). The class of pair q is
// first_desc XOR (number of transitions at or before q is odd). A run starting at row
// i keeps pair i's class until the first transition t > i, and ends at row t (row
// n-1 if none); pair t is the boundary pair and the next run starts at t+1 — exactly
// vergesort_generic's loop. Returns false when that split has more than `threshold`
// runs (vergesort would decline). runs[] needs threshold + 1 slots (the sentinel).
inline bool sort_census_runs(const SortRunCensus& c, size_t n, uint32_t threshold,
                             uint32_t* runs, bool* run_desc, uint32_t& num_runs) {
    num_runs = 0;
    uint32_t ti = 0;
    size_t i = 0;
    while (i < n) {
        if (num_runs >= threshold) return false;
        runs[num_runs] = static_cast<uint32_t>(i);
        if (i + 1 >= n) { run_desc[num_runs++] = false; break; }
        while (ti < c.n_pos && c.pos[ti] <= i) ++ti;   // transitions at or before pair i
        run_desc[num_runs++] = c.first_desc ^ ((ti & 1u) != 0);
        const size_t end = ti < c.n_pos ? c.pos[ti] : n - 1;
        i = end + 1;
    }
    runs[num_runs] = static_cast<uint32_t>(n);
    return true;
}

// ---- stage 2a: parallel LSD radix sort over the AoS keys ---------------------------
//
// Applies to exactly the keys the AoS comparator accepts (aos_keys_eligible: 1..4
// columns, each normalized to ONE uint64 with direction pre-baked), and produces
// exactly AoSKeyCmpN's stable order:
//   - Each key column k is a value digit-string (the RowKeyN part) plus, when the
//     column holds a NULL, a one-bit NULL rank MORE significant than the value
//     (rank 0 sorts first: NULL when nulls_first, valid otherwise). A NULL row's value
//     is the same constant for every NULL row of that column (build_aos_keys stores
//     the normalized 0, bit-flipped under DESC), so NULLs tie on the value and fall
//     through to the next column — SortKeyCmp's "both NULL: equal on this key".
//   - Columns are processed least significant first; LSD radix is stable, so ties on
//     the whole key keep their order in `perm` — the stable sort's answer.
//
// Byte skipping: a byte position where every row holds the same value is a no-op pass.
// The census pass ORs (key ^ first_key) per column; a zero byte in that mask is
// skipped. Only the high-bit width hb = 64 - clz(mask) of each column is ever sorted.
//
// Packed key|index: when the sum of every column's hb (+1 per nullable column) plus
// the bits of an index into perm fits in 64, each row becomes ONE uint64
//     [col0 rank][col0 value bits]...[colK-1 rank][colK-1 value bits][perm position]
// and the passes move 8 bytes per row instead of a key plus an index. The position in
// the low bits makes every packed key distinct and orders ties by arrival, so the
// result is the stable order without relying on pass stability at all.
//
// SORT_RADIX_MIN: below it the comparison sort is used. Below ~131k rows both sides
// run on one thread, so this is a per-core crossover, not a DOP one.
//
// MEASURED 2026-10-10, radix_sort_perm vs parallel_stable_sort_cmp over the AoS keys
// (1 and 2 key columns, 0% and 30% NULLs), radix time over comparison time:
//     x86 i5-8500:  n=512 0.62-1.17 (loses with NULLs)  n=1024 0.39-0.65  n=2048 0.33-0.55
//     Apple M5 Pro: n=1024 0.46-1.55 (noisy)  n=2048 0.25-0.78  n=4096 0.33-1.02
//                   n=8192 and up: wins in every configuration
// 2048 is clear of the crossover on both.
inline constexpr size_t SORT_RADIX_MIN = 2048;

// Radix scratch: charged to the process memory account (mem_account.h) like every
// other engine buffer, and NOT zero-filled — every element is written before it is
// read, exactly as the new[] blocks this replaced.
template <class T>
using SortScratch = std::vector<T, draken::TrackedUninitAllocator<T>>;

inline unsigned sort_bit_width(uint64_t x) {
    return x == 0 ? 0u : 64u - static_cast<unsigned>(__builtin_clzll(x));
}

inline uint64_t sort_low_mask(unsigned bits) {
    return bits >= 64 ? ~0ULL : ((1ULL << bits) - 1ULL);
}

// One LSD pass over the digit at `shift`, team member t of nt. Reads src_k/src_i over
// the member's slice twice (histogram, then scatter); `hist` is nt*256 counters.
// CARRY=false is the packed mode (the index lives inside the key).
template <bool CARRY>
inline void radix_team_pass(unsigned t, unsigned nt, size_t n, unsigned shift,
                            const uint64_t* src_k, const uint32_t* src_i,
                            uint64_t* dst_k, uint32_t* dst_i,
                            size_t* hist, SortTeamBarrier& bar) {
    const size_t lo = n * t / nt, hi = n * (t + 1) / nt;
    size_t* h = hist + static_cast<size_t>(t) * 256;
    std::memset(h, 0, 256 * sizeof(size_t));
    for (size_t i = lo; i < hi; ++i) ++h[(src_k[i] >> shift) & 0xFF];
    bar.wait();
    size_t off[256];
    size_t run = 0;
    for (unsigned b = 0; b < 256; ++b) {
        for (unsigned u = 0; u < nt; ++u) {
            if (u == t) off[b] = run;
            run += hist[static_cast<size_t>(u) * 256 + b];
        }
    }
    for (size_t i = lo; i < hi; ++i) {
        const uint64_t k = src_k[i];
        const size_t o = off[(k >> shift) & 0xFF]++;
        dst_k[o] = k;
        if constexpr (CARRY) dst_i[o] = src_i[i];
    }
    bar.wait();   // every scatter lands before the next pass reads, or hist is reused
}

// The digit shifts a column needs: every byte of [base, base + bits) whose `mask`
// bits are not all zero. LSD order (least significant first).
inline void radix_digit_shifts(uint64_t mask, unsigned base, unsigned bits,
                               std::vector<unsigned>& shifts) {
    for (unsigned s = 0; s < bits; s += 8) {
        if ((mask >> s) & 0xFF) shifts.push_back(base + s);
    }
}

template <int NPARTS>
inline void radix_sort_perm(const RowKeyN<NPARTS>* rows, const uint8_t* masks,
                            const std::array<bool, NPARTS>& nulls_first,
                            std::vector<uint32_t>& perm, unsigned nthreads) {
    const size_t n = perm.size();
    if (n < 2) return;
    const unsigned nt = sort_team_width(n, nthreads);

    // Census of the keys themselves: per column, which bits vary among the VALID rows
    // (OR ^ AND — a bit varies iff some row has it set and some clear) and whether any
    // row is NULL. NULL rows are left out of the bit census: their value only has to
    // be one constant (it is masked to the sorted width below), and leaving them in
    // would widen a DESC column to all 64 bits (a NULL's normalized key is ~0 there).
    std::vector<std::array<uint64_t, NPARTS>> or_part(nt), and_part(nt);
    std::vector<uint8_t> null_part(nt, 0);
    sort_team_run(nt, [&](unsigned t) {
        const size_t lo = n * t / nt, hi = n * (t + 1) / nt;
        std::array<uint64_t, NPARTS> o{}, a;
        a.fill(~0ULL);
        uint8_t all_valid = 0xFF;
        for (size_t i = lo; i < hi; ++i) {
            const uint32_t r = perm[i];
            const uint8_t m = masks[r];
            for (int k = 0; k < NPARTS; ++k) {
                const uint64_t vm = 0ULL - static_cast<uint64_t>((m >> k) & 1u);
                const uint64_t v = rows[r].parts[k];
                o[k] |= v & vm;
                a[k] &= v | ~vm;
            }
            all_valid &= m;
        }
        or_part[t] = o;
        and_part[t] = a;
        null_part[t] = static_cast<uint8_t>(~all_valid);
    });
    std::array<uint64_t, NPARTS> diff{};
    uint8_t has_null = 0;
    {
        std::array<uint64_t, NPARTS> o{}, a;
        a.fill(~0ULL);
        for (unsigned t = 0; t < nt; ++t) {
            for (int k = 0; k < NPARTS; ++k) { o[k] |= or_part[t][k]; a[k] &= and_part[t][k]; }
            has_null |= null_part[t];
        }
        // An all-NULL column has o = 0, a = ~0: o ^ a would claim every bit varies.
        for (int k = 0; k < NPARTS; ++k) diff[k] = (o[k] & ~a[k]);
    }
    std::array<unsigned, NPARTS> hb{};
    std::array<unsigned, NPARTS> nb{};
    unsigned key_bits = 0;
    for (int k = 0; k < NPARTS; ++k) {
        hb[k] = sort_bit_width(diff[k]);
        nb[k] = (has_null >> k) & 1u;
        key_bits += hb[k] + nb[k];
    }
    if (key_bits == 0) return;   // every row ties on the whole key: stable = identity

    // NULL rank of column k for row-validity mask m: 0 sorts first.
    auto rank_of = [&](uint8_t m, int k) -> uint64_t {
        const uint64_t valid = (m >> k) & 1u;
        return nulls_first[k] ? valid : (valid ^ 1u);
    };

    const unsigned idx_bits = sort_bit_width(static_cast<uint64_t>(n - 1));
    SortTeamBarrier bar(nt);
    SortScratch<size_t> hist(static_cast<size_t>(nt) * 256);

    if (key_bits + idx_bits <= 64) {
        // ---- packed key|index ----
        SortScratch<uint64_t> a(n), b(n);
        std::vector<uint64_t> pdiff_part(nt, 0);
        const uint64_t idx_mask = sort_low_mask(idx_bits);
        auto pack = [&](uint32_t r) -> uint64_t {
            uint64_t acc = 0;
            for (int k = 0; k < NPARTS; ++k) {
                if (nb[k]) acc = (acc << 1) | rank_of(masks[r], k);
                if (hb[k]) acc = (acc << hb[k]) | (rows[r].parts[k] & sort_low_mask(hb[k]));
            }
            return acc;
        };
        const uint64_t pfirst = pack(perm[0]);
        std::vector<unsigned> shifts;
        uint32_t* out = perm.data();
        SortScratch<uint32_t> src_perm(n);
        uint64_t* final_k = nullptr;
        sort_team_run(nt, [&](unsigned t) {
            const size_t lo = n * t / nt, hi = n * (t + 1) / nt;
            uint64_t d = 0;
            for (size_t i = lo; i < hi; ++i) {
                const uint64_t pk = pack(out[i]);
                d |= pk ^ pfirst;
                a[i] = (pk << idx_bits) | static_cast<uint64_t>(i);
                src_perm[i] = out[i];
            }
            pdiff_part[t] = d;
            bar.wait();
            if (t == 0) {
                uint64_t pd = 0;
                for (uint64_t x : pdiff_part) pd |= x;
                radix_digit_shifts(pd, idx_bits, key_bits, shifts);
            }
            bar.wait();
            uint64_t* src = a.data();
            uint64_t* dst = b.data();
            for (unsigned s : shifts) {
                radix_team_pass<false>(t, nt, n, s, src, nullptr, dst, nullptr,
                                       hist.data(), bar);
                std::swap(src, dst);
            }
            if (t == 0) final_k = src;
            bar.wait();
            for (size_t i = lo; i < hi; ++i) out[i] = src_perm[final_k[i] & idx_mask];
        });
        return;
    }

    // ---- key + carried index, one column at a time (least significant first) ----
    SortScratch<uint64_t> ka(n), kb(n);
    SortScratch<uint32_t> ib(n);
    uint32_t* cur_i = perm.data();   // row ids in current order
    uint32_t* alt_i = ib.data();
    for (int k = NPARTS - 1; k >= 0; --k) {
        // Fold the NULL rank in above the value bits when there is room; a nullable
        // column whose values span all 64 bits gets its rank as a separate pass.
        const bool fold = nb[k] && hb[k] < 64;
        const bool rank_pass = nb[k] && !fold;
        const unsigned bits = hb[k] + (fold ? 1u : 0u);
        std::vector<unsigned> shifts;
        radix_digit_shifts(diff[k] | (fold ? (1ULL << hb[k]) : 0ULL), 0, bits, shifts);
        if (shifts.empty() && !rank_pass) continue;
        const uint64_t vmask = sort_low_mask(hb[k]);
        uint32_t* res_i = cur_i;
        sort_team_run(nt, [&](unsigned t) {
            const size_t lo = n * t / nt, hi = n * (t + 1) / nt;
            for (size_t i = lo; i < hi; ++i) {
                const uint32_t r = cur_i[i];
                uint64_t v = rows[r].parts[k] & vmask;
                if (fold) v |= rank_of(masks[r], k) << hb[k];
                ka[i] = v;
            }
            bar.wait();
            uint64_t* sk = ka.data();
            uint64_t* dk = kb.data();
            uint32_t* si = cur_i;
            uint32_t* di = alt_i;
            for (unsigned s : shifts) {
                radix_team_pass<true>(t, nt, n, s, sk, si, dk, di, hist.data(), bar);
                std::swap(sk, dk);
                std::swap(si, di);
            }
            if (rank_pass) {
                for (size_t i = lo; i < hi; ++i) sk[i] = rank_of(masks[si[i]], k);
                bar.wait();
                radix_team_pass<true>(t, nt, n, 0, sk, si, dk, di, hist.data(), bar);
                std::swap(si, di);
            }
            if (t == 0) res_i = si;
        });
        if (res_i != cur_i) std::swap(cur_i, alt_i);
    }
    if (cur_i != perm.data()) std::memcpy(perm.data(), cur_i, n * sizeof(uint32_t));
}

// After radix_sort_perm over AoS keys holding string prefix parts, put right the only
// rows the radix can have misordered — MSD style: a tie is resolved by radixing its
// NEXT 8 bytes, level by level, not by handing it to a comparison sort.
//
// The radix order is exact lexicographic on the parts; a string part is a COARSENING
// of its column, and every part AFTER a string part means nothing while that string
// is undecided. So, for a range whose parts before k0 are equal:
//   - let s be the first string part at or after k0 (none: the range is settled);
//   - split the range into RUNS equal on parts k0..s;
//   - each run of 2+ rows is a task (run, s, depth=1): its column-s strings agree on
//     their first 8*depth bytes (zero-padded), and its later parts are still in the
//     radix's order (every step below is stable).
// A task:
//   - if every column-s string in it ends within 8*depth bytes: they share one length
//     -> ONE string value, continue on the later parts (the range rule from s+1); they
//     differ in length -> exact stable_sort (only trailing-NUL ties get here);
//   - if it is small (< SORT_FIXUP_SMALL rows): exact stable_sort, cheaper than a pass;
//   - otherwise: stable radix on bytes [8*depth, 8*depth+8) of the column-s strings
//     (zero-padded; ~ under DESC, so a shorter string still sorts on its correct
//     side), then each sub-run of 2+ rows equal on those bytes is a task at depth+1.
// Radix stable + every step stable within its run = std::stable_sort's permutation.
// Tasks are held on an explicit stack (long strings mean deep chains, never deep
// recursion). Big tasks run their radix on the whole team; the rest are claimed by
// team members, each with its own reused scratch.
inline constexpr size_t SORT_FIXUP_SMALL = 32;
inline constexpr size_t SORT_FIXUP_PARALLEL_MIN = 2 * SORT_TEAM_ROWS_PER_THREAD;

struct RadixFixupTask {
    size_t i, j;    // the run, positions in perm
    int s;          // the string part being resolved
    uint32_t depth; // skip[s] + 8*depth leading bytes of column s already equal across the run
};

struct RadixFixupScratch {
    SortScratch<uint64_t> ka, kb;
    SortScratch<uint32_t> ia, ib;
    SortScratch<size_t> hist;
    void reserve(size_t len, unsigned nt) {
        if (ka.size() < len) { ka.resize(len); kb.resize(len); ia.resize(len); ib.resize(len); }
        if (hist.size() < static_cast<size_t>(nt) * 256) hist.resize(static_cast<size_t>(nt) * 256);
    }
};

template <int NPARTS>
struct RadixFixup {
    const RowKeyN<NPARTS>* rows;
    const uint8_t* masks;
    const std::vector<SortKeyColumn>* keys;
    // key_of[p]: the key column part p belongs to. NOT the identity once a DECIMAL128
    // (two parts) precedes it. A string is always exactly one part.
    std::array<int, NPARTS> key_of;
    // skip[p]: string part p's common prefix (string_key_skips) — its keys start there.
    std::array<uint32_t, NPARTS> skip;

    int first_string_from(int k0) const {
        for (int k = k0; k < NPARTS; ++k)
            if ((*keys)[key_of[k]].is_str) return k;
        return -1;
    }
    bool same(uint32_t a, uint32_t b, int k0, int s) const {
        const uint8_t span = static_cast<uint8_t>(((1u << (s + 1)) - 1u) & ~((1u << k0) - 1u));
        if ((masks[a] ^ masks[b]) & span) return false;
        for (int k = k0; k <= s; ++k)
            if (rows[a].parts[k] != rows[b].parts[k]) return false;
        return true;
    }
    // Split [lo, hi) — parts before k0 equal — into tasks for the next string part.
    template <class Push>
    void range(const uint32_t* p, size_t lo, size_t hi, int k0, Push& push) const {
        const int s = first_string_from(k0);
        if (s < 0) return;
        size_t i = lo;
        while (i < hi) {
            size_t j = i + 1;
            while (j < hi && same(p[j - 1], p[j], k0, s)) ++j;
            if (j - i > 1) push(RadixFixupTask{i, j, s, 1});
            i = j;
        }
    }
    // Every column-s string ends within `cover` bytes: 0 = no; 1 = yes, one length
    // (one value); 2 = yes, lengths differ. A NULL column s is one value.
    int ends_within(const uint32_t* p, size_t i, size_t j, int s, uint64_t cover) const {
        if (!((masks[p[i]] >> s) & 1u)) return 1;
        const SortKeyColumn& c = (*keys)[key_of[s]];
        const uint32_t l0 = c.slen[p[i]];
        bool same_len = true;
        for (size_t q = i; q < j; ++q) {
            const uint32_t l = c.slen[p[q]];
            if (l > cover) return 0;
            same_len = same_len && l == l0;
        }
        return same_len ? 1 : 2;
    }
    uint64_t level_key(uint32_t r, int s, uint32_t depth) const {
        const SortKeyColumn& c = (*keys)[key_of[s]];
        const uint64_t off = skip[s] + static_cast<uint64_t>(depth) * SORT_STRING_PREFIX_BYTES;
        const uint32_t len = c.slen[r];
        const uint64_t k = len > off ? string_prefix_key(c.sptr[r] + off, static_cast<uint32_t>(len - off)) : 0;
        return c.asc ? k : ~k;
    }
    // One task's own step; children go to `push`. `nt` > 1 only for a big task.
    template <class Push>
    void step(uint32_t* p, const RadixFixupTask& t, unsigned nt, RadixFixupScratch& sc,
              Push& push) const {
        const size_t len = t.j - t.i;
        const uint64_t cover = skip[t.s] + static_cast<uint64_t>(t.depth) * SORT_STRING_PREFIX_BYTES;
        int ends;
        if (nt <= 1) {
            ends = ends_within(p, t.i, t.j, t.s, cover);
        } else {
            // A big run's check is a full pass of random reads: on the team. Each
            // member answers for its slice; one length across slices needs l0 agreeing.
            std::vector<int> part(nt, 1);
            std::vector<uint32_t> first_len(nt, 0);
            sort_team_run(nt, [&](unsigned m) {
                const size_t lo = t.i + len * m / nt, hi = t.i + len * (m + 1) / nt;
                part[m] = ends_within(p, lo, hi, t.s, cover);
                first_len[m] = (*keys)[key_of[t.s]].slen[p[lo]];
            });
            ends = 1;
            for (unsigned m = 0; m < nt; ++m) {
                if (part[m] == 0) { ends = 0; break; }
                if (part[m] == 2 || first_len[m] != first_len[0]) ends = 2;
            }
        }
        if (ends == 1) { range(p, t.i, t.j, t.s + 1, push); return; }
        if (ends == 2 || len < SORT_FIXUP_SMALL) {
            std::stable_sort(p + t.i, p + t.j, SortKeyCmp{*keys});
            return;
        }
        sc.reserve(len, nt);
        uint64_t* ka = sc.ka.data();
        uint32_t* ia = sc.ia.data();
        SortTeamBarrier bar(nt);
        std::vector<uint64_t> or_part(nt, 0), and_part(nt, ~0ULL);
        std::vector<unsigned> shifts;
        const uint64_t* res_k = ka;
        const uint32_t* res_i = ia;
        sort_team_run(nt, [&](unsigned m) {
            const size_t lo = len * m / nt, hi = len * (m + 1) / nt;
            uint64_t o = 0, a = ~0ULL;
            for (size_t q = lo; q < hi; ++q) {
                const uint32_t r = p[t.i + q];
                const uint64_t k = level_key(r, t.s, t.depth);
                ka[q] = k;
                ia[q] = r;
                o |= k;
                a &= k;
            }
            or_part[m] = o;
            and_part[m] = a;
            bar.wait();
            if (m == 0) {
                uint64_t oo = 0, aa = ~0ULL;
                for (unsigned u = 0; u < nt; ++u) { oo |= or_part[u]; aa &= and_part[u]; }
                radix_digit_shifts(oo & ~aa, 0, 64, shifts);
            }
            bar.wait();
            uint64_t* sk = sc.ka.data();
            uint64_t* dk = sc.kb.data();
            uint32_t* si = sc.ia.data();
            uint32_t* di = sc.ib.data();
            for (unsigned sh : shifts) {
                radix_team_pass<true>(m, nt, len, sh, sk, si, dk, di, sc.hist.data(), bar);
                std::swap(sk, dk);
                std::swap(si, di);
            }
            if (m == 0) { res_k = sk; res_i = si; }
            bar.wait();
            for (size_t q = lo; q < hi; ++q) p[t.i + q] = res_i[q];
        });
        // Sub-runs equal on this level's 8 bytes -> tasks one level deeper.
        size_t q = 0;
        while (q < len) {
            size_t e = q + 1;
            while (e < len && res_k[e] == res_k[q]) ++e;
            if (e - q > 1) push(RadixFixupTask{t.i + q, t.i + e, t.s, t.depth + 1});
            q = e;
        }
    }
};

template <int NPARTS>
inline void radix_fixup_ties(const RowKeyN<NPARTS>* rows, const uint8_t* masks,
                             const std::vector<SortKeyColumn>& keys,
                             const std::array<uint32_t, NPARTS>& skip,
                             std::vector<uint32_t>& perm, unsigned nthreads) {
    const size_t n = perm.size();
    if (n < 2) return;
    std::array<int, NPARTS> key_of{};
    {
        int k = 0;
        for (size_t c = 0; c < keys.size(); ++c) {
            const int width = sort_key_two_parts(keys[c]) ? 2 : 1;
            for (int h = 0; h < width; ++h) key_of[k + h] = static_cast<int>(c);
            k += width;
        }
        if (k != NPARTS) std::abort();   // NPARTS must be sort_part_count(keys)
    }
    const RadixFixup<NPARTS> fx{rows, masks, &keys, key_of, skip};
    uint32_t* p = perm.data();
    // Level 0: the top-level runs (parts 0..first string part), found by the team —
    // a read-only pass over perm with random reads of the keys; serial, it measured
    // 0.8s of a 100M-row sort. A member owns the runs that START in its slice.
    const int s0 = fx.first_string_from(0);
    if (s0 < 0) return;
    std::vector<RadixFixupTask> pending;
    {
        const unsigned nt0 = sort_team_width(n, nthreads);
        std::vector<std::vector<RadixFixupTask>> found(nt0);
        sort_team_run(nt0, [&](unsigned t) {
            const size_t lo = n * t / nt0, hi = n * (t + 1) / nt0;
            size_t i = lo;
            if (i > 0) while (i < hi && fx.same(p[i - 1], p[i], 0, s0)) ++i;   // previous member's
            while (i < hi) {
                size_t j = i + 1;
                while (j < n && fx.same(p[j - 1], p[j], 0, s0)) ++j;
                if (j - i > 1) found[t].push_back(RadixFixupTask{i, j, s0, 1});
                i = j;
            }
        });
        for (auto& f : found) pending.insert(pending.end(), f.begin(), f.end());
    }
    RadixFixupScratch big_scratch;
    while (!pending.empty()) {
        // Big tasks: one at a time, each radix on the whole team; their children join
        // `pending` for the next round.
        std::vector<RadixFixupTask> small, next;
        for (const RadixFixupTask& t : pending) {
            if (t.j - t.i >= SORT_FIXUP_PARALLEL_MIN) {
                auto push_next = [&](RadixFixupTask c) { next.push_back(c); };
                fx.step(p, t, sort_team_width(t.j - t.i, nthreads), big_scratch, push_next);
            } else {
                small.push_back(t);
            }
        }
        // Small tasks: claimed across the team, each settled to the bottom by its
        // member on a private stack (tasks are disjoint row ranges of perm).
        const unsigned nt = sort_team_width(n, nthreads) < small.size()
                                ? sort_team_width(n, nthreads)
                                : static_cast<unsigned>(small.size() ? small.size() : 1);
        std::atomic<size_t> claim{0};
        sort_team_run(nt, [&](unsigned) {
            RadixFixupScratch sc;
            std::vector<RadixFixupTask> stack;
            auto push_local = [&](RadixFixupTask c) { stack.push_back(c); };
            for (;;) {
                const size_t k = claim.fetch_add(1, std::memory_order_relaxed);
                if (k >= small.size()) return;
                stack.push_back(small[k]);
                while (!stack.empty()) {
                    const RadixFixupTask t = stack.back();
                    stack.pop_back();
                    fx.step(p, t, 1, sc, push_local);
                }
            }
        });
        pending.swap(next);
    }
}

// ---- the full-sort driver ------------------------------------------------------------

// Full stable sort of `perm` by `cmp`: census, then vergesort (merging at most
// `threshold` runs — the fallback decides what a merge must beat), then
// `fallback(perm)`.
template <class Cmp, class Fallback>
inline void sort_perm_full(const Cmp& cmp, std::vector<uint32_t>& perm, unsigned nthreads,
                           uint32_t threshold, Fallback fallback) {
    const size_t n = perm.size();
    if (n < 2) return;
    // Stage 0 — only when it can run on more than one thread. Serially it does more
    // per pair than vergesort's own scan, which already finds sorted input in one
    // pass and gives up early on random input: measured 10M sorted rows, team of 1,
    // 8.2ms with the census vs 6.4ms without; team of 16, 2.7ms vs 6.4ms.
    if (sort_team_width(n, nthreads) > 1) {
        const SortRunCensus census = sort_run_census(cmp, perm.data(), n, nthreads, threshold);
        if (census.descents == 0) return;   // already in order: the stable sort is identity
        if (!sort_census_declines(census, threshold)) {
            // Stage 1 from the census: same runs, same reversals, same merge as
            // vergesort_generic, without its serial scan.
            uint32_t runs[SORT_VERGESORT_THRESHOLD + 1];
            bool run_desc[SORT_VERGESORT_THRESHOLD];
            uint32_t num_runs = 0;
            if (threshold > SORT_VERGESORT_THRESHOLD) std::abort();
            if (sort_census_runs(census, n, threshold, runs, run_desc, num_runs)) {
                for (uint32_t r = 0; r < num_runs; ++r) {
                    if (run_desc[r]) std::reverse(perm.begin() + runs[r], perm.begin() + runs[r + 1]);
                }
                if (num_runs > 1) {
                    std::unique_ptr<uint32_t[]> tmp(new uint32_t[n]);
                    _vgs_merge_runs_cmp(perm.data(), tmp.get(), cmp, runs, num_runs,
                                        static_cast<uint32_t>(n));
                }
                return;
            }
        }
        fallback(perm);
        return;
    }
    {
        // Team of one: stage 1 is vergesort's own scan. `tmp` is only written during
        // the merge, so on a miss its pages are
        // never faulted in — new[] (not vector) to skip the value-initialization that
        // would touch all n*4 bytes up front.
        std::unique_ptr<uint32_t[]> tmp(new uint32_t[n]);
        // +3, not +2 — see vergesort_generic's contract: num_runs can reach
        // threshold+2 and the sentinel write needs one slot past that. Every
        // threshold in this file is at most SORT_VERGESORT_THRESHOLD.
        uint32_t runs[SORT_VERGESORT_THRESHOLD + 3];
        if (threshold > SORT_VERGESORT_THRESHOLD) std::abort();
        if (vergesort_generic(perm.data(), tmp.get(), cmp, n, threshold, runs)) {
            return;
        }
    }
    // Stage 2. On a miss vergesort has reversed some descending runs in place, but
    // that does NOT disturb stability: runs are extended with STRICT `<`, so a
    // reversed run contains no equal keys, and reversal keeps every element inside
    // its own run's index range — so the relative order of equal keys is unchanged
    // and the stable fallback yields exactly what it would have from the identity.
    fallback(perm);
}

// Sort `perm` (pre-filled with row ids) by `cmp`.
//
// `take_first`: rows actually consumed downstream. SIZE_MAX (full sort) runs the
// census, the vergesort prepass, then the parallel stable sort. A real limit uses
// partial_sort — O(n log k) instead of O(n log n), the difference between compacting
// 65k TopN candidates to 10 and fully sorting them — and deliberately SKIPS the
// census and vergesort: an extra O(n) scan cannot pay for itself against a bound that
// is already cheaper than one full pass. Ties at the boundary are unspecified either
// way (SQL's ORDER BY..LIMIT contract; cross-worker compaction is already
// tie-unstable).
template <class Cmp>
inline void sort_perm_cmp(Cmp cmp, std::vector<uint32_t>& perm, size_t take_first,
                          unsigned nthreads) {
    const size_t n = perm.size();
    if (take_first < n) {
        std::partial_sort(perm.begin(),
                          perm.begin() + static_cast<ptrdiff_t>(take_first),
                          perm.end(), cmp);
        return;
    }
    sort_perm_full(cmp, perm, nthreads, SORT_VERGESORT_THRESHOLD,
                   [&](std::vector<uint32_t>& p) {
        parallel_stable_sort_cmp(cmp, p, nthreads);
    });
}

// std::partial_sort is serial and O(n log k); once k is a large enough share of n the
// full path (census, parallel radix) is cheaper, and its first k rows are the top k.
// MEASURED 2026-11-05 (int, string and 2-int keys; 65536 / 1M / 10M rows; Mac M5 Pro):
// partial and full break even at 0.6-2% of n on one thread and 0.07-0.3% on a team of
// 16. The divisors sit at or above every measured break-even: never measured slower.
inline constexpr size_t SORT_TOPN_FULL_DIV_SERIAL = 64;
inline constexpr size_t SORT_TOPN_FULL_DIV_TEAM = 256;

inline bool topn_full_sort_cheaper(size_t n, size_t take_first, unsigned nthreads) {
    const size_t div = sort_team_width(n, nthreads) > 1 ? SORT_TOPN_FULL_DIV_TEAM
                                                        : SORT_TOPN_FULL_DIV_SERIAL;
    return take_first < n && take_first * div >= n;
}

// Stable multi-key permutation over `perm`, dispatching to the AoS comparator when
// the key shape allows it and to SortKeyCmp otherwise. Both produce the same order.
// A full sort over AoS keys falls back to the radix sort instead of the comparison
// sort once there are SORT_RADIX_MIN rows — again the same order.
// `release`, when set, is `keys` itself, handed over by the caller: the AoS arm frees
// its lanes once they are packed, so they never coexist with the sort's scratch.
inline void sort_perm_impl(const std::vector<SortKeyColumn>& keys,
                           std::vector<SortKeyColumn>* release, std::vector<uint32_t>& perm,
                           size_t take_first, unsigned nthreads) {
    const size_t n = perm.size();
    if (topn_full_sort_cheaper(n, take_first, nthreads)) take_first = SIZE_MAX;
    if (take_first >= n && n >= SORT_RADIX_MIN && keys_have_string(keys) &&
        radix_keys_eligible(keys)) {
        // String key(s), full sort: every comparison stage uses the EXACT comparator;
        // the radix (over prefix parts) + tie fix-up is the fallback.
        const SortKeyCmp exact{keys};
        const uint32_t threshold = sort_vergesort_radix_threshold(sort_team_width(n, nthreads));
        switch (sort_part_count(keys)) {
#define DRAKEN_SORT_STR_ARM(NP)                                                  \
            case NP: {                                                           \
                /* The prefix keys are built INSIDE the fallback: the census and */\
                /* vergesort compare exactly and need none, and building them   */\
                /* reads every row's bytes — measured 4x the sort phase on      */\
                /* already-sorted strings when built up front.                  */\
                const std::vector<SortKeyColumn>* keys_p = &keys;                \
                sort_perm_full(exact, perm, nthreads, threshold,                 \
                               [keys_p, n, nthreads](std::vector<uint32_t>& p) { \
                                   SortLane<RowKeyN<NP>> rows;                   \
                                   SortLane<uint8_t> masks;                      \
                                   std::array<bool, NP> nf{};                    \
                                   const std::array<uint32_t, NP> skip =         \
                                       string_key_skips<NP>(*keys_p, n, nthreads);\
                                   build_aos_keys_by_column<NP>(*keys_p, n,      \
                                       rows, masks, nf, skip);                   \
                                   const RowKeyN<NP>* rows_p = rows.data();      \
                                   const uint8_t* masks_p = masks.data();        \
                                   radix_sort_perm<NP>(rows_p, masks_p, nf, p,   \
                                                       nthreads);                \
                                   radix_fixup_ties<NP>(rows_p, masks_p, *keys_p,\
                                                        skip,                    \
                                                        p, nthreads);            \
                               });                                               \
                return;                                                          \
            }
            DRAKEN_SORT_STR_ARM(1)
            DRAKEN_SORT_STR_ARM(2)
            DRAKEN_SORT_STR_ARM(3)
            DRAKEN_SORT_STR_ARM(4)
            DRAKEN_SORT_STR_ARM(5)
            DRAKEN_SORT_STR_ARM(6)
            DRAKEN_SORT_STR_ARM(7)
            DRAKEN_SORT_STR_ARM(8)
#undef DRAKEN_SORT_STR_ARM
            default: break;   // unreachable — radix_keys_eligible bounds the size
        }
    }
    if (aos_keys_eligible(keys) && aos_build_worth_it(n, take_first)) {
        const bool by_column = keys_have_two_part(keys);
        switch (sort_part_count(keys)) {
#define DRAKEN_SORT_AOS_ARM(NP)                                                  \
            case NP: {                                                           \
                SortLane<RowKeyN<NP>> rows;                                      \
                SortLane<uint8_t> masks;                                         \
                std::array<bool, NP> nf{};                                       \
                if (by_column)                                                   \
                    build_aos_keys_by_column<NP>(keys, n, rows, masks, nf,       \
                                                 std::array<uint32_t, NP>{});    \
                else                                                             \
                    build_aos_keys<NP>(keys, n, rows, masks, nf);                \
                if (release) release->clear();   /* keys is not read past here */ \
                /* Raw pointers, captured BY VALUE below: a [&] capture of the */ \
                /* vectors lets their addresses escape, and the uint8_t mask    */ \
                /* stores in the inlined key build may then alias them — the    */ \
                /* build reloads its pointers per row (measured 2.6x slower).   */ \
                const RowKeyN<NP>* rows_p = rows.data();                         \
                const uint8_t* masks_p = masks.data();                           \
                AoSKeyCmpN<NP> cmp{rows_p, masks_p, nf};                         \
                if (take_first >= n && n >= SORT_RADIX_MIN) {                    \
                    sort_perm_full(cmp, perm, nthreads,                          \
                                   sort_vergesort_radix_threshold(               \
                                       sort_team_width(n, nthreads)),            \
                                   [rows_p, masks_p, nf, nthreads](              \
                                       std::vector<uint32_t>& p) {               \
                                       radix_sort_perm<NP>(rows_p, masks_p, nf,  \
                                                           p, nthreads);         \
                                   });                                           \
                } else {                                                         \
                    sort_perm_cmp(cmp, perm, take_first, nthreads);              \
                }                                                                \
                return;                                                          \
            }
            DRAKEN_SORT_AOS_ARM(1)
            DRAKEN_SORT_AOS_ARM(2)
            DRAKEN_SORT_AOS_ARM(3)
            DRAKEN_SORT_AOS_ARM(4)
            DRAKEN_SORT_AOS_ARM(5)
            DRAKEN_SORT_AOS_ARM(6)
            DRAKEN_SORT_AOS_ARM(7)
            DRAKEN_SORT_AOS_ARM(8)
#undef DRAKEN_SORT_AOS_ARM
            default: break;   // unreachable — aos_keys_eligible bounds the size
        }
    }
    sort_perm_cmp(SortKeyCmp{keys}, perm, take_first, nthreads);
}

inline void sort_perm(const std::vector<SortKeyColumn>& keys, std::vector<uint32_t>& perm,
                      size_t take_first, unsigned nthreads) {
    sort_perm_impl(keys, nullptr, perm, take_first, nthreads);
}

// The keys are consumed: on the AoS arm they are freed before the sort runs (9 B/row
// per numeric key off the peak); afterwards `keys` is empty or unspecified.
inline void sort_perm(std::vector<SortKeyColumn>&& keys, std::vector<uint32_t>& perm,
                      size_t take_first, unsigned nthreads) {
    sort_perm_impl(keys, &keys, perm, take_first, nthreads);
}

// One level of an ARRAY column's element subtree: the element's physical type plus
// its logical descriptor. A chain describes the whole subtree outermost-element
// first — {VARCHAR} is ARRAY<VARCHAR>, {ARRAY, INT64} is ARRAY<ARRAY<INT64>> — so a
// zero-row ARRAY column can be built with the child vector every ARRAY consumer
// requires (vector_owner.h: child_owner is non-null for DRAKEN_ARRAY).
struct EmptyColElem {
    DrakenType         type;
    const LogicalType* lt;
};

// Zero-row typed column — the courtesy empty-result morsel (schema visibility when a
// query legitimately returns no rows) and the plan-typed schema a join emits its
// NULL half against. String-family columns get a canonical empty DrakenStringArena
// header (buffers.h: a string vector's `data` points at the arena STRUCT, even when
// empty); ARRAY columns get a one-entry offsets buffer and, when `elem` describes
// the element subtree, a zero-row child vector.
//
// `elem` empty on an ARRAY leaves the column CHILDLESS, which is what the caller
// gets when it cannot resolve the element type. That column is not well-formed and
// every consumer that reaches for the child fails loud on its absence — it is never
// silently treated as an empty array.
inline CxxColumn make_empty_col(DrakenType t, const LogicalType* lt,
                                const std::vector<EmptyColElem>& elem = {},
                                size_t depth = 0) {
    void* data;
    if (draken_type_is_string_storage(t)) {
        auto* sa = static_cast<DrakenStringArena*>(draken_malloc(sizeof(DrakenStringArena)));
        sa->slots = nullptr; sa->arena = nullptr; sa->length = 0;
        sa->arena_used = 0; sa->arena_cap = 0; sa->null_bitmap = nullptr;
        sa->owns_buffers = 0; sa->type = t;
        sa->payloads_elided = 0;
        data = sa;
    } else if (t == DRAKEN_ARRAY) {
        // An ARRAY's `data` is int32 offsets[length+1] (vector_owner.h), so even a
        // zero-row one owes its consumers offsets[0] == 0.
        auto* offsets = static_cast<int32_t*>(draken_malloc(sizeof(int32_t)));
        offsets[0] = 0;
        data = offsets;
    } else {
        data = draken_malloc(1);
    }
    uint32_t* sel = static_cast<uint32_t*>(draken_malloc(sizeof(uint32_t)));
    DrakenVector v;
    v.data = data; v.selection = sel; v.data_length = 0; v.length = 0;
    v.validity = nullptr; v.type = t; v.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
    CxxColumn c;
    c.own = std::make_shared<VectorOwner>(v, OwnedBuffer<void>(data),
                                          OwnedBuffer<uint8_t>(nullptr), OwnedBuffer<void>(sel));
    // TIMESTAMP64/DECIMAL/DECIMAL128 carry their descriptor out-of-band on the owner,
    // never on DrakenVector itself (draken/logical_type.h) — a zero-row column is no
    // exception; omitting it here left the courtesy empty-result morsel with a
    // TIMESTAMP64/DECIMAL column draken treats as a hard error the moment it's
    // re-encoded (e.g. a query with 0 rows still gets written out to Parquet).
    c.own->logical_type = lt;
    if (t == DRAKEN_ARRAY && depth < elem.size()) {
        CxxColumn child = make_empty_col(elem[depth].type, elem[depth].lt, elem, depth + 1);
        // `child.own` was just built here (use_count() == 1), so its VectorOwner can
        // be moved into sole ownership under this parent — same hand-off gather_rows
        // makes for a gathered ARRAY child.
        c.own->child_owner = std::make_unique<VectorOwner>(std::move(*child.own));
    }
    c.view = c.own->vec;
    return c;
}

// ---- general row gather -----------------------------------------------------------
// Copy `order[first..first+count)` (global row ids over `ms`, any order) into ONE
// fresh dense morsel. `row_m`/`row_r` map a global row id to (morsel, local row).

// Sentinel `order` entry meaning "this output row is NULL in every column" — it
// addresses no source row at all, so row_m/row_r are NOT consulted for it.
//
// Exists for LEFT OUTER / ASOF joins, whose unmatched probe rows must emit a fully
// NULL build side. Every type arm below already has a null path (for a source row
// whose validity bit is clear), so this rides that path instead of adding a second
// one — which is precisely why it costs nothing per type and cannot reintroduce
// per-type gaps. A caller with no unmatched rows never passes it.
inline constexpr uint32_t kGatherNullRow = UINT32_MAX;

// Callers reach this only for the plain fixed-width families — string
// (sort_type_is_string) and BOOL are intercepted earlier in gather_rows with
// their own row-store encodings, and ARRAY recurses on its child vector — so
// this is a pure alias to the canonical table, kept in one place so it can't
// drift from join_elem_size/concat_fixed_itemsize again. `lt` is the column's
// logical descriptor: only VECTOR_FP16 reads it (its stride is dimension × 2),
// every other type ignores it.
inline size_t gather_elem_size(DrakenType t, const LogicalType* lt) {
    return draken_type_itemsize(t, lt);
}

// One fixed-width column's cells, from per-morsel tables built once per column.
// ES is the element width when it is a compile-time constant (a constant-size memcpy
// is one load and one store); ES == 0 takes the runtime width `es`. `check_nulls`
// is false only when no output row is a NULL row and no source carries validity —
// then every cell is a plain copy. IDENT: every source carries DRAKEN_SEL_IDENTITY
// (selection[r] == r), so the selection read is skipped; same cells either way.
template <size_t ES, bool IDENT, class MarkNull>
inline void gather_fixed_cells(uint8_t* data, size_t es, uint32_t n, const uint32_t* gm,
                               const uint32_t* gr, const uint8_t* const* base,
                               const uint32_t* const* sel, const uint8_t* const* val,
                               bool check_nulls, MarkNull& mark_null) {
    const size_t w = ES != 0 ? ES : es;
    if (!check_nulls) {
        for (uint32_t i = 0; i < n; ++i) {
            const uint32_t m = gm[i];
            const size_t p = IDENT ? gr[i] : sel[m][gr[i]];
            std::memcpy(data + static_cast<size_t>(i) * w, base[m] + p * w, ES != 0 ? ES : es);
        }
        return;
    }
    for (uint32_t i = 0; i < n; ++i) {
        const uint32_t m = gm[i];
        const uint32_t r = gr[i];
        if (m == kGatherNullRow || (val[m] != nullptr && !((val[m][r >> 3] >> (r & 7)) & 1u))) {
            std::memset(data + static_cast<size_t>(i) * w, 0, w);
            mark_null(i);
            continue;
        }
        const size_t p = IDENT ? r : sel[m][r];
        std::memcpy(data + static_cast<size_t>(i) * w, base[m] + p * w, ES != 0 ? ES : es);
    }
}

// `emit_cols`, when non-null, is the subset of INPUT column indices to materialize,
// in output order — the gather is where a column costs (a two-pass arena rebuild for
// a string), so a column whose purpose is spent by the time we get here must not be
// copied at all; a select above the gather would only free a buffer already built.
// `names` stays the FULL input name list in every caller: the subsetting of names
// happens here, beside the subsetting of columns, so the two cannot drift.
// nullptr (the default) emits every column — the behaviour every existing caller,
// including the standalone rugo wheel, keeps unchanged.
inline MorselPtr gather_rows(const std::vector<MorselPtr>& ms,
                             const std::vector<uint32_t>& order,
                             size_t first, size_t count,
                             const std::vector<uint32_t>& row_m,
                             const std::vector<uint32_t>& row_r,
                             const std::vector<std::string>& names,
                             ErrCtx& err,
                             const std::vector<uint32_t>* emit_cols = nullptr) {
    uint32_t n = static_cast<uint32_t>(count);
    auto out = std::make_shared<CxxMorsel>();
    out->zero_col_rows = n;
    if (ms.empty()) {
        out->names = names;
        return out;
    }
    size_t ncols = ms.front()->columns.size();
    size_t nemit = emit_cols == nullptr ? ncols : emit_cols->size();

    // Names are POSITIONAL and optional inside the engine: a morsel handed between
    // native operators normally carries none at all (a join's output morsel is built
    // from columns alone; the cursor takes its names from the plan's final schema),
    // while rugo's callers do carry a full parallel array. So subset `names` only
    // when it is parallel to the input columns, and leave it empty when the input
    // had none — never index it independently of `columns`.
    if (emit_cols == nullptr) {
        out->names = names;
    } else if (names.size() == ncols) {
        out->names.reserve(nemit);
        for (uint32_t ci : *emit_cols) {
            if (ci >= ncols) {
                err.code = 1;
                err.msg = "gather_rows: emit column index out of range for the input "
                          "column list";
                return out;
            }
            out->names.push_back(names[ci]);
        }
    } else if (!names.empty()) {
        err.code = 1;
        err.msg = "gather_rows: input name list is neither empty nor parallel to the "
                  "input columns — cannot narrow it to the emit subset";
        return out;
    }

    out->columns.reserve(nemit);
    size_t vbytes = (static_cast<size_t>(n) + 7) / 8;

    // Resolve every output row to its (source morsel, source row) ONCE, not once per
    // column: re-reading order -> row_m/row_r -> ms[m]->columns[ci] for every cell
    // made the gather cache-miss bound (audit 2026-11-05: 45-80% of ORDER BY time).
    // gm[i] == kGatherNullRow marks a NULL row; gr[i] is then unused.
    std::unique_ptr<uint32_t[]> gm(new uint32_t[n == 0 ? 1 : n]);
    std::unique_ptr<uint32_t[]> gr(new uint32_t[n == 0 ? 1 : n]);
    bool any_null_row = false;
    for (uint32_t i = 0; i < n; ++i) {
        const uint32_t g = order[first + i];
        if (g == kGatherNullRow) {
            gm[i] = kGatherNullRow;
            gr[i] = 0;
            any_null_row = true;
            continue;
        }
        gm[i] = row_m[g];
        gr[i] = row_r[g];
    }
    // Per-column source views, one per input morsel, indexed by gm[i].
    const size_t nm = ms.size();
    std::vector<const DrakenVector*> src(nm);

    for (size_t ei = 0; ei < nemit; ++ei) {
        size_t ci = emit_cols == nullptr ? ei : static_cast<size_t>((*emit_cols)[ei]);
        if (ci >= ncols) {
            err.code = 1;
            err.msg = "gather_rows: emit column index out of range for the input "
                      "column list";
            return out;
        }
        DrakenType t = ms.front()->columns[ci].view.type;
        // Parameterized physical types (DECIMAL scale, TIMESTAMP unit, …) carry a
        // registry-interned logical descriptor on the owner — it must survive the
        // gather or the cursor's materialization fails loud.
        const LogicalType* src_lt =
            ms.front()->columns[ci].own ? ms.front()->columns[ci].own->logical_type
                                        : nullptr;
        for (size_t m = 0; m < nm; ++m) src[m] = &ms[m]->columns[ci].view;

        // Validity: allocate lazily on the first NULL encountered.
        uint8_t* vbits = nullptr;
        auto mark_null = [&](uint32_t i) {
            if (vbits == nullptr) {
                vbits = static_cast<uint8_t*>(draken_malloc(vbytes == 0 ? 1 : vbytes));
                std::memset(vbits, 0xFF, vbytes == 0 ? 1 : vbytes);
            }
            vbits[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7)));
        };

        if (t == DRAKEN_NULL) {
            // Self-describing null (buffers.h): type==NULL ⟹ every row is null.
            // Which source rows were picked is irrelevant — the gather of n rows is
            // just a length-n NULL vector (no data, all-zero validity, as
            // make_null_vector builds it), which is why this cannot go through the width path below
            // (0 there means "unsupported", not "no bytes by nature").
            // All-zero validity: a missing bitmap reads as all-VALID everywhere.
            const uint32_t nbm = (n + 7u) / 8u;
            const size_t nvbytes = nbm > 0u ? ((nbm + 7u) & ~7u) : 8u;
            uint8_t* nvalid = static_cast<uint8_t*>(draken_malloc(nvbytes));
            if (!nvalid) throw std::bad_alloc();
            std::memset(nvalid, 0, nvbytes);
            OwnedBuffer<uint8_t> nvalid_buf;
            nvalid_buf.reset(nvalid);
            DrakenVector v;
            v.data = nullptr;
            v.selection = draken_zero_sel(n > 0 ? n : 1);
            v.data_length = 0;
            v.length = n;
            v.validity = nvalid;
            v.type = DRAKEN_NULL;
            v.flags = 0;
            CxxColumn c;
            c.own = std::make_shared<VectorOwner>(v, OwnedBuffer<void>(nullptr),
                                                  std::move(nvalid_buf));
            c.own->logical_type = src_lt;
            c.view = c.own->vec;
            out->columns.push_back(std::move(c));
            continue;
        }

        if (draken_type_is_string_storage(t)) {
            // Two-pass string gather into ONE canonical consolidated block:
            // [DrakenStringArena header | slots[n] | arena bytes] — `data` points at
            // the header, exactly what draken's own kernels read (buffers.h contract).
            // A long slot's OWN offset says whether its payload exists
            // (STR_ELIDED_PAYLOAD_OFFSET = it does not) — checked per slot, never
            // inferred from DrakenStringArena.payloads_elided, which is a struct
            // byte and not a proof. An elided payload contributes no arena bytes
            // here and is carried through as the same trap offset below, so the
            // gathered vector keeps saying exactly what the source said: this
            // value's length is known and its bytes were never materialized.
            size_t total_arena = 0;
            bool any_elided = false;
            std::vector<const DrakenStringArena*> sarena(nm);
            bool ident = true;   // every source selection[r] == r: skip the selection read
            for (size_t m = 0; m < nm; ++m) {
                sarena[m] = string_arena_of(*src[m]);
                ident = ident && (src[m]->flags & DRAKEN_SEL_IDENTITY) != 0;
            }
            for (uint32_t i = 0; i < n; ++i) {
                const uint32_t m = gm[i];
                if (m == kGatherNullRow) continue;   // NULL row: no arena bytes
                const DrakenVector& v = *src[m];
                const uint32_t r = gr[i];
                if (!sort_row_valid(v, r)) continue;
                const DrakenStringSlot* slot = &sarena[m]->slots[ident ? r : v.selection[r]];
                if (str_is_inline(slot)) continue;
                if (slot->ext.arena_offset == STR_ELIDED_PAYLOAD_OFFSET) any_elided = true;
                else total_arena += str_length(slot);
            }
            size_t slots_off = sizeof(DrakenStringArena);
            size_t arena_off = slots_off + static_cast<size_t>(n == 0 ? 1 : n) * sizeof(DrakenStringSlot);
            uint8_t* blk = static_cast<uint8_t*>(draken_malloc(arena_off + total_arena));
            auto* sa_out = reinterpret_cast<DrakenStringArena*>(blk);
            auto* dst = reinterpret_cast<DrakenStringSlot*>(blk + slots_off);
            uint8_t* out_arena = total_arena > 0 ? blk + arena_off : nullptr;
            sa_out->slots = dst;
            sa_out->arena = out_arena;
            sa_out->length = n;
            sa_out->arena_used = total_arena;
            sa_out->arena_cap = total_arena;
            sa_out->null_bitmap = nullptr;
            sa_out->owns_buffers = 0;   // the VectorOwner frees the one block
            sa_out->payloads_elided = any_elided ? 1u : 0u;
            sa_out->type = t;
            size_t arena_pos = 0;
            for (uint32_t i = 0; i < n; ++i) {
                const uint32_t m = gm[i];
                if (m == kGatherNullRow) {
                    std::memset(&dst[i], 0, sizeof(DrakenStringSlot));
                    mark_null(i);
                    continue;
                }
                const DrakenVector& v = *src[m];
                const uint32_t r = gr[i];
                if (!sort_row_valid(v, r)) {
                    std::memset(&dst[i], 0, sizeof(DrakenStringSlot));
                    mark_null(i);
                    continue;
                }
                const DrakenStringArena* sa = sarena[m];
                const DrakenStringSlot* slot = &sa->slots[ident ? r : v.selection[r]];
                if (str_is_inline(slot)) {
                    dst[i] = *slot;
                } else if (slot->ext.arena_offset == STR_ELIDED_PAYLOAD_OFFSET) {
                    // No bytes to copy and none to point at: the trap offset is
                    // propagated verbatim so a later read faults instead of
                    // landing on whatever this gather's arena happens to hold.
                    str_clone_with_offset(&dst[i], slot, STR_ELIDED_PAYLOAD_OFFSET);
                } else {
                    uint32_t slen = str_length(slot);
                    std::memcpy(out_arena + arena_pos, str_data(slot, sa->arena), slen);
                    str_clone_with_offset(&dst[i], slot, static_cast<uint32_t>(arena_pos));
                    arena_pos += slen;
                }
            }
            DrakenVector v;
            v.data = sa_out; v.selection = draken_identity_sel(n); v.data_length = n; v.length = n;
            v.validity = vbits; v.type = t;
            v.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
            CxxColumn c;
            c.own = std::make_shared<VectorOwner>(v, OwnedBuffer<void>(blk),
                                                  OwnedBuffer<uint8_t>(vbits));
            c.own->logical_type = src_lt;
            c.view = c.own->vec;
            out->columns.push_back(std::move(c));
            continue;
        }

        if (t == DRAKEN_BOOL) {
            // Bit-packed values: gather bit by bit.
            size_t dbytes = (static_cast<size_t>(n) + 7) / 8;
            uint8_t* data = static_cast<uint8_t*>(draken_malloc(dbytes == 0 ? 1 : dbytes));
            std::memset(data, 0, dbytes == 0 ? 1 : dbytes);
            for (uint32_t i = 0; i < n; ++i) {
                const uint32_t m = gm[i];
                if (m == kGatherNullRow) { mark_null(i); continue; }  // data bit stays 0
                const DrakenVector& v = *src[m];
                const uint32_t r = gr[i];
                if (!sort_row_valid(v, r)) { mark_null(i); continue; }
                uint32_t phys = v.selection[r];
                if ((static_cast<const uint8_t*>(v.data)[phys >> 3] >> (phys & 7)) & 1u) {
                    data[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
                }
            }
            DrakenVector v;
            v.data = data; v.selection = draken_identity_sel(n); v.data_length = n; v.length = n;
            v.validity = vbits; v.type = t;
            v.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
            CxxColumn c;
            c.own = std::make_shared<VectorOwner>(v, OwnedBuffer<void>(data),
                                                  OwnedBuffer<uint8_t>(vbits));
            c.own->logical_type = src_lt;
            c.view = c.own->vec;
            out->columns.push_back(std::move(c));
            continue;
        }

        if (t == DRAKEN_ARRAY) {
            // An ARRAY column is an int32 offsets buffer plus a flat child vector
            // hung off VectorOwner::child_owner. Gathering rows means gathering each
            // row's element RANGE out of the child — and the child can be any type
            // (including another ARRAY). Rather than restate every per-type gather
            // here, expand the ranges into child-level (morsel, row) pairs and RECURSE
            // on a synthetic one-column view of each source's child.
            std::vector<uint32_t> c_order, c_row_m, c_row_r;
            int32_t* offsets = static_cast<int32_t*>(
                draken_malloc((static_cast<size_t>(n) + 1) * sizeof(int32_t)));
            offsets[0] = 0;
            for (uint32_t i = 0; i < n; ++i) {
                const uint32_t m = gm[i];
                if (m == kGatherNullRow) {   // empty element range + NULL parent
                    offsets[i + 1] = offsets[i];
                    mark_null(i);
                    continue;
                }
                const CxxColumn& sc = ms[m]->columns[ci];
                const DrakenVector& v = sc.view;
                const uint32_t r = gr[i];
                if (!sort_row_valid(v, r)) {
                    offsets[i + 1] = offsets[i];
                    mark_null(i);
                    continue;
                }
                if (!sc.own || !sc.own->child_owner) {
                    draken_free(offsets);
                    if (vbits) draken_free(vbits);
                    err.code = 1;
                    err.msg = "gather_rows: ARRAY column has no child vector — fail "
                              "loud, never silent corruption";
                    return nullptr;
                }
                const int32_t* soff = static_cast<const int32_t*>(v.data);
                uint32_t phys = v.selection[r];
                int32_t s0 = soff[phys], s1 = soff[phys + 1];
                for (int32_t j = s0; j < s1; ++j) {
                    c_order.push_back(static_cast<uint32_t>(c_row_m.size()));
                    c_row_m.push_back(m);
                    c_row_r.push_back(static_cast<uint32_t>(j));
                }
                offsets[i + 1] = offsets[i] + (s1 - s0);
            }

            // One synthetic morsel per source morsel, index-parallel to `ms` so the
            // child-level row_m indices line up. The aliasing shared_ptr points at the
            // child owner while keeping the PARENT owner alive — the child's buffers
            // belong to that subtree, not to us.
            std::vector<MorselPtr> child_ms;
            child_ms.reserve(ms.size());
            for (const MorselPtr& m : ms) {
                auto cm = std::make_shared<CxxMorsel>();
                const CxxColumn& sc = m->columns[ci];
                CxxColumn cc;
                if (sc.own && sc.own->child_owner) {
                    cc.own = std::shared_ptr<VectorOwner>(sc.own, sc.own->child_owner.get());
                    cc.view = sc.own->child_owner->vec;
                }
                cm->columns.push_back(std::move(cc));
                cm->names.push_back("c");
                child_ms.push_back(std::move(cm));
            }
            std::vector<std::string> child_names{"c"};
            MorselPtr child_out = gather_rows(child_ms, c_order, 0, c_order.size(),
                                              c_row_m, c_row_r, child_names, err);
            if (child_out == nullptr || err.code != 0) {
                draken_free(offsets);
                if (vbits) draken_free(vbits);
                return nullptr;
            }

            DrakenVector av;
            av.data = offsets; av.selection = draken_identity_sel(n); av.data_length = n; av.length = n;
            av.validity = vbits; av.type = DRAKEN_ARRAY;
            av.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
            CxxColumn c;
            c.own = std::make_shared<VectorOwner>(av, OwnedBuffer<void>(offsets),
                                                  OwnedBuffer<uint8_t>(vbits));
            c.own->logical_type = src_lt;
            // child_out's column owner was just built here (use_count()==1), so its
            // VectorOwner can be moved into sole ownership under this parent.
            c.own->child_owner =
                std::make_unique<VectorOwner>(std::move(*child_out->columns[0].own));
            c.view = c.own->vec;
            out->columns.push_back(std::move(c));
            continue;
        }

        size_t es = gather_elem_size(t, src_lt);
        if (es == 0) {
            err.code = 1;
            err.msg = "gather_rows: unsupported column type (e.g. VARIANT, or a "
                      "VECTOR with no dimension descriptor) — fail loud, never "
                      "silent corruption";
            return nullptr;
        }
        uint8_t* data = static_cast<uint8_t*>(
            draken_malloc((n == 0 ? 1 : static_cast<size_t>(n)) * es));
        std::vector<const uint8_t*> fbase(nm), fval(nm);
        std::vector<const uint32_t*> fsel(nm);
        bool check_nulls = any_null_row;
        bool ident = true;
        for (size_t m = 0; m < nm; ++m) {
            fbase[m] = static_cast<const uint8_t*>(src[m]->data);
            fsel[m] = src[m]->selection;
            fval[m] = src[m]->validity;
            check_nulls = check_nulls || fval[m] != nullptr;
            ident = ident && (src[m]->flags & DRAKEN_SEL_IDENTITY) != 0;
        }
        switch (es) {
#define DRAKEN_GATHER_FIXED(ES)                                                         \
            if (ident)                                                                  \
                gather_fixed_cells<ES, true>(data, es, n, gm.get(), gr.get(),           \
                                             fbase.data(), fsel.data(), fval.data(),    \
                                             check_nulls, mark_null);                   \
            else                                                                        \
                gather_fixed_cells<ES, false>(data, es, n, gm.get(), gr.get(),          \
                                              fbase.data(), fsel.data(), fval.data(),   \
                                              check_nulls, mark_null);                  \
            break;
            case 1:  DRAKEN_GATHER_FIXED(1)
            case 2:  DRAKEN_GATHER_FIXED(2)
            case 4:  DRAKEN_GATHER_FIXED(4)
            case 8:  DRAKEN_GATHER_FIXED(8)
            case 16: DRAKEN_GATHER_FIXED(16)
            default: DRAKEN_GATHER_FIXED(0)
#undef DRAKEN_GATHER_FIXED
        }
        DrakenVector v;
        v.data = data; v.selection = draken_identity_sel(n); v.data_length = n; v.length = n;
        v.validity = vbits; v.type = t;
        v.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
        CxxColumn c;
        c.own = std::make_shared<VectorOwner>(v, OwnedBuffer<void>(data),
                                              OwnedBuffer<uint8_t>(vbits));
        c.own->logical_type = src_lt;
        c.view = c.own->vec;
        out->columns.push_back(std::move(c));
    }
    return out;
}

// Flatten a morsel list into global-row maps, appended to row_m / row_r. Returns the
// total row count. Sized once and filled by index, a morsel range per team member
// (sort_for_morsel_ranges); nthreads defaults to 1 for callers on an execution worker.
inline size_t flatten_rows(const std::vector<MorselPtr>& ms,
                           std::vector<uint32_t>& row_m, std::vector<uint32_t>& row_r,
                           unsigned nthreads = 1) {
    const std::vector<size_t> off = sort_morsel_offsets(ms);
    const size_t n = off.back();
    const size_t bm = row_m.size(), br = row_r.size();
    row_m.resize(bm + n);
    row_r.resize(br + n);
    uint32_t* pm = row_m.data() + bm;
    uint32_t* pr = row_r.data() + br;
    sort_for_morsel_ranges(off, nthreads, [&ms, &off, pm, pr](size_t mb, size_t me) {
        for (size_t mi = mb; mi < me; ++mi) {
            const uint32_t rows = ms[mi]->num_rows();
            const uint32_t id = static_cast<uint32_t>(mi);
            uint32_t* om = pm + off[mi];
            uint32_t* orow = pr + off[mi];
            for (uint32_t r = 0; r < rows; ++r) {
                om[r] = id;
                orow[r] = r;
            }
        }
    });
    return n;
}

// ---- the entry point --------------------------------------------------------------

// Sort every row across `ms` by `spec`, keep the first `take_first` (SIZE_MAX = all),
// and append the sorted rows to `out` as dense morsels of at most `chunk_rows` rows.
//
// Engine-agnostic on purpose: no Sink, no MorselBuffer, no plan. This is what rugo
// calls with no query engine present, and what opteryx's SortSink/TopNSink wrap.
// Returns false with `err` set on failure — never a silent partial or wrong order.
//
// `emit_cols` (nullptr = every column, which is what rugo passes) narrows what the
// gather materializes — see gather_rows. It NEVER narrows what is sorted: `spec`
// indexes the INPUT columns and the keys are built from `src`, which is alive for
// the whole call, so a key that is not emitted is still read normally. That also
// means SortKeyColumn's raw `sptr`/`slen` into a string key's source arena stay
// valid — nothing is released early here, only not copied out.
// Output position of the PRIMARY sort key, for the DRAKEN_ROW_SORTED stamp.
// Under an emit subset the input index `spec[0].col_idx` addresses a DIFFERENT
// output column (or none at all), and stamping it would claim a column is sorted
// when it is not — a silent wrong answer downstream, not a slowdown. SIZE_MAX =
// the key is not emitted, so there is nothing to stamp.
//
// The flag's meaning pins null placement to the default (NULLS FIRST under ASC,
// NULLS LAST under DESC — buffers.h). A key sorted with the other placement is
// NOT what the flag claims, so it is left unstamped rather than mislabelled.
inline size_t sorted_output_index(const std::vector<SortKeySpec>& spec,
                                  const std::vector<uint32_t>* emit_cols) {
    if (spec.empty() || spec[0].nulls_first != spec[0].ascending) return SIZE_MAX;
    if (emit_cols == nullptr) return spec[0].col_idx;
    for (size_t i = 0; i < emit_cols->size(); ++i)
        if ((*emit_cols)[i] == spec[0].col_idx) return i;
    return SIZE_MAX;
}

// Each chunk is a contiguous slice of a globally-sorted order, so the PRIMARY
// (leading) sort key is PROVEN monotonic within it — not a hint, the sort just
// produced the fact. Secondary keys are only ordered within ties of the primary key,
// not globally, so they are not marked. Covers every sorted chunk (SortSink/TopNSink/
// Window, the external sort's merge, and the standalone rugo wheel) uniformly.
//
// CxxColumn.view is a hot-path-only inline COPY of own->vec (see cxx_morsel.h) —
// the Python-visible Vector reads own->vec via to_vectors(), so both copies must
// be set or the flag is invisible outside this translation unit despite
// compiling clean.
inline void stamp_sorted_chunk(CxxMorsel& m, size_t sorted_out_idx, bool ascending) {
    if (sorted_out_idx == SIZE_MAX || sorted_out_idx >= m.columns.size()) return;
    CxxColumn& col = m.columns[sorted_out_idx];
    uint8_t bits = DRAKEN_ROW_SORTED | (ascending ? 0 : DRAKEN_ROW_SORTED_DESC);
    uint8_t clear = static_cast<uint8_t>(~(DRAKEN_ROW_SORTED | DRAKEN_ROW_SORTED_DESC));
    col.view.flags = static_cast<uint8_t>((col.view.flags & clear) | bits);
    if (col.own)
        col.own->vec.flags = static_cast<uint8_t>((col.own->vec.flags & clear) | bits);
}

// The sorted permutation over `ms`, and the row maps the gather reads it through.
// `src` keeps the non-empty inputs alive (string keys point into their arenas).
struct SortedRows {
    std::vector<MorselPtr> src;
    std::vector<uint32_t> row_m, row_r, perm;
    size_t total = 0;
    // perm, row_m and row_r are std::vectors (every sort_perm / gather_rows caller's
    // type); this charges their capacity to the process account while they live.
    draken::MemCharge charge;
};

inline bool sort_rows(const std::vector<MorselPtr>& ms, const std::vector<SortKeySpec>& spec,
                      size_t take_first, unsigned nthreads, SortedRows& s, ErrCtx& err) {
    s.src.reserve(ms.size());
    for (const MorselPtr& m : ms) if (m->num_rows() > 0) s.src.push_back(m);
    if (s.src.empty()) return true;
    size_t n = 0;
    for (const MorselPtr& m : s.src) n += m->num_rows();
    {
        // Keys live only for the sort: freed before the row maps the gather needs are
        // built, so neither coexists with the sort's own scratch (peak RSS, not time).
        std::vector<SortKeyColumn> keys;
        if (!build_sort_keys(s.src, spec, keys, err)) return false;
        s.perm.resize(n);
        for (size_t i = 0; i < n; ++i) s.perm[i] = static_cast<uint32_t>(i);
        s.charge.set(static_cast<int64_t>(s.perm.capacity() * sizeof(uint32_t)));
        sort_perm(std::move(keys), s.perm, take_first, nthreads);
    }
    flatten_rows(s.src, s.row_m, s.row_r);
    s.charge.set(static_cast<int64_t>(
        (s.perm.capacity() + s.row_m.capacity() + s.row_r.capacity()) * sizeof(uint32_t)));
    s.total = n < take_first ? n : take_first;
    return true;
}

inline bool sort_morsels(const std::vector<MorselPtr>& ms,
                         const std::vector<SortKeySpec>& spec,
                         size_t take_first, size_t chunk_rows, unsigned nthreads,
                         std::vector<MorselPtr>& out, ErrCtx& err,
                         const std::vector<uint32_t>* emit_cols = nullptr) {
    SortedRows s;
    if (!sort_rows(ms, spec, take_first, nthreads, s, err)) return false;
    if (s.src.empty()) return true;
    const std::vector<MorselPtr>& src = s.src;
    const std::vector<uint32_t>& row_m = s.row_m;
    const std::vector<uint32_t>& row_r = s.row_r;
    const std::vector<uint32_t>& perm = s.perm;
    const size_t total = s.total;
    const std::vector<std::string>& names = src.front()->names;
    const size_t sorted_out_idx = sorted_output_index(spec, emit_cols);
    auto stamp_sorted = [&](CxxMorsel& m) {
        stamp_sorted_chunk(m, sorted_out_idx, spec[0].ascending);
    };

    // The gather, PARALLEL over output chunks. Chunks are independent: each reads the
    // immutable sources and `perm` and writes only the buffers its own gather_rows
    // call allocates, so there is no shared write state. Chunk k lands in slot k, so
    // the output order is the sorted order regardless of which member gathered it.
    // Members claim chunks from an atomic counter rather than a static split, so a
    // slower core (an efficiency core) simply takes fewer. The width follows the same
    // rows-per-member rule as the radix team; a Top-N's handful of rows stays serial.
    if (total == 0) return true;
    const size_t nchunks = (total + chunk_rows - 1) / chunk_rows;
    std::vector<MorselPtr> chunks(nchunks);
    std::vector<ErrCtx> chunk_err(nchunks);
    unsigned nt = sort_team_width(total, nthreads);
    if (nt > nchunks) nt = static_cast<unsigned>(nchunks);
    std::atomic<size_t> next_chunk{0};
    std::atomic<bool> failed{false};
    sort_team_run(nt, [&](unsigned) {
        for (;;) {
            if (failed.load(std::memory_order_relaxed)) return;
            const size_t k = next_chunk.fetch_add(1, std::memory_order_relaxed);
            if (k >= nchunks) return;
            const size_t start = k * chunk_rows;
            const size_t count = std::min(chunk_rows, total - start);
            ErrCtx e;
            MorselPtr m = gather_rows(src, perm, start, count, row_m, row_r, names, e,
                                      emit_cols);
            if (e.code != 0) {
                chunk_err[k] = e;
                failed.store(true, std::memory_order_relaxed);
                return;
            }
            stamp_sorted(*m);
            chunks[k] = std::move(m);
        }
    });
    // Fail loud: the first failed chunk in output order reports (every gather error
    // is a property of a column, not of a row range, so any chunk names the same one).
    for (size_t k = 0; k < nchunks; ++k) {
        if (chunk_err[k].code != 0) { err = chunk_err[k]; return false; }
    }
    out.reserve(out.size() + nchunks);
    for (MorselPtr& m : chunks) out.push_back(std::move(m));
    return true;
}

// ---- the external sort's two halves ------------------------------------------------
//
// An ORDER BY whose input outgrows its budget is sorted in RUNS: each run is sorted in
// memory by the code above and written out in chunks, then the runs are merged. Both
// halves are engine-agnostic like sort_morsels; where a run is kept is the caller's.

// Both halves hand chunks over in two steps, a wave of up to `nthreads` at a time:
// `stage(MorselPtr&& chunk, unsigned slot)` runs ON THE TEAM thread that gathered the
// chunk (where the caller does its per-chunk work — the engine encodes it to disk) and
// records its own outcome in the slot; then `emit(unsigned slot)` runs on the calling
// thread for every staged slot, in sorted order, and returns false to stop, having
// reported whatever the stage recorded.

// Bytes row `r` of a column takes once gathered (dense). A dict-shaped source holds a
// repeated value once and a gathered chunk holds it per row, so the source's own size
// says nothing about the chunk's.
inline size_t gathered_cell_bytes(const DrakenVector& v, const VectorOwner* own, uint32_t r) {
    if (draken_type_is_string_storage(v.type)) {
        size_t bytes = sizeof(DrakenStringSlot);
        if (sort_row_valid(v, r)) {
            const uint32_t len = str_length(&string_arena_of(v)->slots[v.selection[r]]);
            if (len > STR_INLINE_MAX) bytes += len;
        }
        return bytes;
    }
    if (v.type == DRAKEN_BOOL) return 1;
    if (v.type == DRAKEN_ARRAY) {
        size_t bytes = sizeof(int32_t);
        if (own == nullptr || !own->child_owner || !sort_row_valid(v, r)) return bytes;
        const VectorOwner& child = *own->child_owner;
        const int32_t* off = static_cast<const int32_t*>(v.data);
        const uint32_t phys = v.selection[r];
        for (int32_t j = off[phys]; j < off[phys + 1]; ++j)
            bytes += gathered_cell_bytes(child.vec, &child, static_cast<uint32_t>(j));
        return bytes;
    }
    return gather_elem_size(v.type, own != nullptr ? own->logical_type : nullptr);
}

inline size_t gathered_row_bytes(const CxxMorsel& m, uint32_t r) {
    size_t bytes = 0;
    for (const CxxColumn& c : m.columns) bytes += gathered_cell_bytes(c.view, c.own.get(), r);
    return bytes;
}

// Mean gathered width of `rows` rows, from up to kRowWidthSamples of them evenly spaced.
// `width(i)` is row i's. Never 0, so a byte bound can divide by it.
inline constexpr size_t kRowWidthSamples = 512;
template <class Width>
inline size_t mean_row_bytes(size_t rows, Width width) {
    const size_t step = rows <= kRowWidthSamples ? 1 : rows / kRowWidthSamples;
    size_t bytes = 0, seen = 0;
    for (size_t i = 0; i < rows; i += step, ++seen) bytes += width(i);
    return seen == 0 || bytes < seen ? 1 : bytes / seen;
}

// sort_morsels, but each chunk is staged and emitted as soon as its wave is gathered,
// instead of every chunk being held until the end — so a run's dense output is never
// resident whole. Every column is emitted: a run carries its keys into the merge.
// A chunk holds up to `chunk_rows` rows, fewer when that many would gather to more than
// about `chunk_bytes`: a row count alone lets the row's width set the memory.
template <class Stage, class Emit>
inline bool sort_morsels_streamed(const std::vector<MorselPtr>& ms,
                                  const std::vector<SortKeySpec>& spec, size_t chunk_rows,
                                  size_t chunk_bytes, unsigned nthreads, Stage stage, Emit emit,
                                  ErrCtx& err) {
    SortedRows s;
    if (!sort_rows(ms, spec, SIZE_MAX, nthreads, s, err)) return false;
    if (s.src.empty()) return true;
    const std::vector<std::string>& names = s.src.front()->names;
    const size_t sorted_out_idx = sorted_output_index(spec, nullptr);
    unsigned nt = sort_team_width(s.total, nthreads);
    if (nt < 1) nt = 1;
    std::vector<ErrCtx> wave_err(nt);
    std::vector<std::pair<size_t, size_t>> wave;   // (first row, rows) per slot
    for (size_t at = 0; at < s.total;) {
        wave.clear();
        while (wave.size() < nt && at < s.total) {
            size_t rows = std::min(chunk_rows, s.total - at);
            const size_t row_bytes = mean_row_bytes(rows, [&](size_t i) {
                const uint32_t g = s.perm[at + i];
                return gathered_row_bytes(*s.src[s.row_m[g]], s.row_r[g]);
            });
            rows = std::min(rows, std::max<size_t>(1, chunk_bytes / row_bytes));
            wave.emplace_back(at, rows);
            at += rows;
        }
        const unsigned width = static_cast<unsigned>(wave.size());
        sort_team_run(width, [&](unsigned t) {
            wave_err[t] = ErrCtx();
            MorselPtr chunk = gather_rows(s.src, s.perm, wave[t].first, wave[t].second,
                                          s.row_m, s.row_r, names, wave_err[t]);
            if (wave_err[t].code != 0) return;
            stamp_sorted_chunk(*chunk, sorted_out_idx, spec[0].ascending);
            stage(std::move(chunk), t);
        });
        for (unsigned t = 0; t < width; ++t) {
            if (wave_err[t].code != 0) { err = wave_err[t]; return false; }
            if (!emit(t)) return false;
        }
    }
    return true;
}

// K-way merge of sorted runs, one output chunk at a time. `next(r, block)` yields run
// r's next block in its sorted order: 1 = a block, 0 = the run is exhausted, -1 =
// failed (the caller has recorded why). Rows compare through sort_key_less, the one
// definition of the order; ties go to the lower run index (runs are numbered in arrival
// order), matching the stability sort_perm gives within a run.
//
// plan_next only decides WHICH rows make the next chunk; gather — the cost — builds it,
// and distinct plans may be gathered concurrently. Resident: each run's current block
// and key lanes, plus the blocks the plans not yet gathered read — never a run's whole
// contents. A chunk ends at `chunk_rows` rows or about `chunk_bytes` gathered bytes,
// whichever comes first (SIZE_MAX: rows only).
//
// `verify_order`: the runs are an input's CLAIM to be sorted (a file's sorting_columns,
// which nothing verifies at write), not sorted by construction. Every block is checked
// as it loads — each row against the one before it, the first against the run's
// previous block's last — and a row out of order fails the merge: what was claimed
// sorted is not, and merging it would emit an unsorted result stamped sorted.
// order_violation_run/row then say where.
template <class Next>
class SortedRunMerger {
  public:
    // One output chunk, decided but not yet gathered.
    struct Plan {
        std::vector<MorselPtr> live;
        std::vector<uint32_t> row_m, row_r;
        bool empty() const { return row_m.empty(); }
    };

    SortedRunMerger(size_t nruns, const std::vector<SortKeySpec>& spec, size_t chunk_rows,
                    size_t chunk_bytes, const std::vector<uint32_t>* emit_cols, Next next,
                    bool verify_order)
        : spec_(spec), chunk_rows_(chunk_rows), chunk_bytes_(chunk_bytes),
          emit_cols_(emit_cols), next_(std::move(next)),
          verify_(verify_order), cur_(nruns), order_(chunk_rows),
          sorted_out_idx_(sorted_output_index(spec, emit_cols)) {
        for (size_t i = 0; i < chunk_rows; ++i) order_[i] = static_cast<uint32_t>(i);
    }

    // Load every run's first block. Once, before plan_next.
    bool start(ErrCtx& err) {
        for (size_t r = 0; r < cur_.size(); ++r) {
            bool got;
            if (!load_(r, got, err)) return false;
            if (got) heap_.push_back(static_cast<uint32_t>(r));
        }
        std::make_heap(heap_.begin(), heap_.end(), After{&cur_});
        return true;
    }

    // Decide the next chunk of up to chunk_rows rows into `plan`. An empty plan: done.
    bool plan_next(Plan& plan, ErrCtx& err) {
        plan = Plan();
        plan.row_m.reserve(chunk_rows_);
        plan.row_r.reserve(chunk_rows_);
        const After after{&cur_};
        size_t bytes = 0;
        while (!heap_.empty() && plan.row_m.size() < chunk_rows_ && bytes < chunk_bytes_) {
            std::pop_heap(heap_.begin(), heap_.end(), after);
            const uint32_t r = heap_.back();
            Cursor& c = cur_[r];
            plan.row_m.push_back(c.slot);
            plan.row_r.push_back(c.row);
            bytes += c.row_bytes;
            if (++c.row == c.rows) {
                bool got;
                if (!load_(r, got, err)) return false;
                if (got) std::push_heap(heap_.begin(), heap_.end(), after);
                else heap_.pop_back();
            } else {
                std::push_heap(heap_.begin(), heap_.end(), after);
            }
        }
        if (plan.row_m.empty()) return true;
        // The chunk keeps the blocks it reads; `live` restarts with only the blocks a
        // cursor still reads.
        plan.live = live_;
        std::vector<MorselPtr> kept;
        kept.reserve(heap_.size());
        for (uint32_t r : heap_) {
            cur_[r].slot = static_cast<uint32_t>(kept.size());
            kept.push_back(cur_[r].block);
        }
        live_.swap(kept);
        return true;
    }

    // Build a planned chunk, stamped sorted. Reads only the plan and immutable state.
    MorselPtr gather(const Plan& plan, ErrCtx& err) const {
        MorselPtr chunk = gather_rows(plan.live, order_, 0, plan.row_m.size(), plan.row_m,
                                      plan.row_r, names_, err, emit_cols_);
        if (err.code == 0) stamp_sorted_chunk(*chunk, sorted_out_idx_, spec_[0].ascending);
        return chunk;
    }

    size_t order_violation_run() const { return bad_run_; }
    uint32_t order_violation_row() const { return bad_row_; }

  private:
    struct Cursor {
        MorselPtr block;
        std::vector<SortKeyColumn> keys;
        uint32_t row = 0, rows = 0, slot = 0;   // slot: the block's index in `live_`
        size_t row_bytes = 0;                   // mean gathered; 0 when chunks have no byte bound
    };
    // Heap order: x's current row sorts AFTER y's (std heaps keep the "largest" on top).
    struct After {
        const std::vector<Cursor>* cur;
        bool operator()(uint32_t x, uint32_t y) const {
            const Cursor& a = (*cur)[x];
            const Cursor& b = (*cur)[y];
            if (sort_key_less(b.keys, b.row, a.keys, a.row)) return true;
            if (sort_key_less(a.keys, a.row, b.keys, b.row)) return false;
            return x > y;
        }
    };

    bool load_(size_t r, bool& got, ErrCtx& err) {
        got = false;
        for (;;) {
            MorselPtr b;
            const int rc = next_(r, b);
            if (rc < 0) return false;
            if (rc == 0) return true;
            if (b->num_rows() == 0) continue;
            Cursor& c = cur_[r];
            const std::vector<MorselPtr> one{b};
            std::vector<SortKeyColumn> keys;
            if (!build_sort_keys(one, spec_, keys, err)) return false;
            const uint32_t rows = static_cast<uint32_t>(b->num_rows());
            if (verify_ && !verify_block_(r, c, keys, rows, err)) return false;
            if (names_.empty()) names_ = b->names;
            c.keys = std::move(keys);
            c.block = std::move(b);
            c.row = 0;
            c.rows = rows;
            if (chunk_bytes_ != SIZE_MAX)
                c.row_bytes = mean_row_bytes(rows, [&](size_t i) {
                    return gathered_row_bytes(*c.block, static_cast<uint32_t>(i));
                });
            c.slot = static_cast<uint32_t>(live_.size());
            live_.push_back(c.block);
            got = true;
            return true;
        }
    }

    // `c` still holds the run's previous block (if any) when the next one is checked.
    bool verify_block_(size_t r, const Cursor& c, const std::vector<SortKeyColumn>& keys,
                       uint32_t rows, ErrCtx& err) {
        uint32_t bad = UINT32_MAX;
        if (c.block != nullptr && sort_key_less(keys, 0, c.keys, c.rows - 1)) bad = 0;
        for (uint32_t i = 1; bad == UINT32_MAX && i < rows; ++i)
            if (sort_key_less(keys, i, keys, i - 1)) bad = i;
        if (bad == UINT32_MAX) return true;
        bad_run_ = r;
        bad_row_ = bad;
        err.code = 1;
        err.msg = "merge: a run claimed sorted holds a row out of order";
        return false;
    }

    const std::vector<SortKeySpec>& spec_;
    const size_t chunk_rows_;
    const size_t chunk_bytes_;
    const std::vector<uint32_t>* emit_cols_;
    Next next_;
    const bool verify_;
    std::vector<Cursor> cur_;
    std::vector<uint32_t> heap_;
    std::vector<MorselPtr> live_;
    std::vector<std::string> names_;
    std::vector<uint32_t> order_;
    const size_t sorted_out_idx_;
    size_t bad_run_ = SIZE_MAX;
    uint32_t bad_row_ = UINT32_MAX;
};

// merge_sorted_runs into chunks of `chunk_rows` rows or about `chunk_bytes`, whichever
// comes first, handed to `emit` in order: the gathers run on a team of `nthreads`, a wave of chunks at a time. The runs are
// sorted by construction (the external sort's own spill runs), so not verified.
template <class Next, class Stage, class Emit>
inline bool merge_sorted_runs(size_t nruns, const std::vector<SortKeySpec>& spec,
                              size_t chunk_rows, size_t chunk_bytes, unsigned nthreads,
                              const std::vector<uint32_t>* emit_cols,
                              Next next, Stage stage, Emit emit, ErrCtx& err) {
    using Merger = SortedRunMerger<Next>;
    Merger merger(nruns, spec, chunk_rows, chunk_bytes, emit_cols, std::move(next), false);
    if (!merger.start(err)) return false;
    const unsigned width = nthreads < 1 ? 1u : nthreads;
    std::vector<typename Merger::Plan> wave;
    wave.reserve(width);
    auto gather_wave = [&]() -> bool {
        const unsigned n = static_cast<unsigned>(wave.size());
        if (n == 0) return true;
        std::vector<ErrCtx> out_err(n);
        sort_team_run(n, [&](unsigned t) {
            MorselPtr chunk = merger.gather(wave[t], out_err[t]);
            wave[t] = typename Merger::Plan();   // release this chunk's sources once gathered
            if (out_err[t].code != 0) return;
            stage(std::move(chunk), t);
        });
        wave.clear();
        for (unsigned t = 0; t < n; ++t) {
            if (out_err[t].code != 0) { err = out_err[t]; return false; }
            if (!emit(t)) return false;
        }
        return true;
    };
    for (;;) {
        typename Merger::Plan plan;
        if (!merger.plan_next(plan, err)) return false;
        if (plan.empty()) break;
        wave.push_back(std::move(plan));
        if (wave.size() == width && !gather_wave()) return false;
    }
    return gather_wave();
}
