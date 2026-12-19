// draken/morsels/cxx_morsel_ops.cpp — the Python-free half of draken_native.so:
// VectorOwner-level operations (core/vector_owner_ops.h, core/draken_capi.h)
// and the native morsel ops over CxxMorsel with their extern "C" ABI
// (morsels/cxx_morsel_ops.h, morsels/cxx_morsel_c.h).
//
// No <Python.h>, no nanobind: the native engine calls these per morsel and
// draken must execute without Python (CLAUDE.md §1/§2). The binding
// (draken_native.cpp) is the Python edge and calls in through the headers.
//
// ONE translation unit on purpose: ops/hash.h's dispatch table and kernels are
// `static inline`, so every TU that includes it carries its own copy. Splitting
// this file in two cost a third copy (~0.75 MB of .so) for no measured gain.

#include <algorithm>   // std::push_heap / std::pop_heap (cxx_ordinal_topn_c)
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <random>
#include <cstring>
#include <functional>  // std::greater (cxx_ordinal_topn_c)
#include <memory>
#include <new>
#include <stdexcept>
#include <string>
#include <vector>

#include "core/alloc.h"
#include "core/tracked_allocator.h"     // TrackedUninitAllocator: E39 id scratch, no zero-fill
#include "core/draken_capi.h"
#include "core/string_slot.h"
#include "core/vector_alloc.h"
#include "core/vector_owner_ops.h"
#include "ops/kernels/result_helpers.h"   // draken_string_compact_arena
#include "core/validity_word.h"
#include "logical_type.h"
#include "morsels/cxx_morsel_c.h"
#include "morsels/cxx_morsel_ops.h"
#include "ops/hash.h"                  // take/slice/hash/ordinalize kernels, g_ops_table, simd_hash_i64/simd_mix_hash
#include "ops/key_id128.h"             // E39 KeyId128: keys, string id, multi-column combine
#include "morsels/cxx_hash.h"          // E39 §10 DrakenKeyPack and the key-id entry points
#include "core/type_width.h"           // draken_is_string_family
#include "ops/kernels/cast_kernels.h"  // WP-07: nogil join-key cast (to_float64/to_int64)

namespace draken::owner_ops {

// ---------------------------------------------------------------------------
// D.11: null vector — self-describing, no data buffer; every row is null.
// It carries an ALL-ZERO validity bitmap: everything that reads validity treats
// a missing bitmap as all-VALID, so a bare type tag made COUNT(NULL) count every
// row. Kernels may still short-circuit on type==NULL.
// ---------------------------------------------------------------------------
VectorOwner make_null_vector(uint32_t length) {
    const uint32_t bm     = (length + 7u) / 8u;
    const uint32_t padded = ((bm + 7u) & ~7u);
    const size_t   vbytes = padded > 0u ? padded : 8u;
    uint8_t* validity = static_cast<uint8_t*>(draken_malloc(vbytes));
    if (!validity) throw std::bad_alloc();
    std::memset(validity, 0, vbytes);
    OwnedBuffer<uint8_t> validity_buf;
    validity_buf.reset(validity);
    DrakenVector v;
    v.data        = nullptr;
    v.selection   = draken_zero_sel(length > 0u ? length : 1u);
    v.data_length = 0u;
    v.length      = length;
    v.validity    = validity;
    v.type        = DRAKEN_NULL;
    v.flags       = 0u;
    return VectorOwner(v, OwnedBuffer<void>(nullptr), std::move(validity_buf));
}

// ---------------------------------------------------------------------------
// D.11: fp16 descriptor helpers.
// ---------------------------------------------------------------------------
void require_fp16_descriptor(const VectorOwner& v, const char* ctx) {
    if (!v.logical_type || v.logical_type->kind != LogicalKind::VECTOR
            || v.logical_type->dimension == 0u)
        throw std::invalid_argument(
            std::string(ctx) +
            ": VECTOR_FP16 requires a logical-type descriptor with dimension >= 1");
}

// D.11: fp16 take — gather rows by index list, producing a dense output vector.
VectorOwner make_fp16_take(const VectorOwner& v,
                                  const int32_t* indices, uint32_t n) {
    require_fp16_descriptor(v, "take");
    const uint32_t dim = v.logical_type->dimension;
    const uint16_t* src = static_cast<const uint16_t*>(v.vec.data);

    const size_t data_bytes = static_cast<size_t>(n > 0u ? n : 1u)
                              * dim * sizeof(uint16_t);
    uint16_t* dst = static_cast<uint16_t*>(draken_malloc(data_bytes));
    if (!dst) throw std::bad_alloc();
    std::memset(dst, 0, data_bytes);
    OwnedBuffer<void> data_buf(dst);

    bool has_nulls = false;
    for (uint32_t i = 0u; i < n; ++i) {
        int32_t idx = indices[i];
        const int32_t vlen = static_cast<int32_t>(v.vec.length);
        if (idx < 0) idx += vlen;
        if (idx < 0 || idx >= vlen)
            throw std::out_of_range("take: index out of range");
        if (!row_is_valid(v.vec, static_cast<uint32_t>(idx))) {
            has_nulls = true;  // data row zeroed by memset
        } else {
            std::memcpy(dst + static_cast<size_t>(i) * dim,
                        src + v.vec.selection[static_cast<uint32_t>(idx)]
                              * static_cast<size_t>(dim),
                        dim * sizeof(uint16_t));
        }
    }

    OwnedBuffer<uint8_t> validity_buf;
    uint8_t* validity = nullptr;
    if (has_nulls) {
        const uint32_t bm     = (n + 7u) / 8u;
        const uint32_t padded = ((bm + 7u) & ~7u);
        const size_t   vbytes = padded > 0u ? padded : 8u;
        validity = static_cast<uint8_t*>(draken_malloc(vbytes));
        if (!validity) throw std::bad_alloc();
        validity_buf.reset(validity);
        std::memset(validity, 0xFF, vbytes);
        for (uint32_t i = 0u; i < n; ++i) {
            int32_t idx = indices[i];
            const int32_t vlen = static_cast<int32_t>(v.vec.length);
            if (idx < 0) idx += vlen;
            if (!row_is_valid(v.vec, static_cast<uint32_t>(idx)))
                validity[i / 8u] &= static_cast<uint8_t>(~(1u << (i % 8u)));
        }
    }

    DrakenVector vr = draken_vector_from_dense(dst, n, DRAKEN_VECTOR_FP16, validity);
    VectorOwner owner(vr, std::move(data_buf), std::move(validity_buf));
    owner.logical_type = v.logical_type;
    return owner;
}

// D.12: bool take — gather logical rows of a bit-packed DRAKEN_BOOL vector by index.
// Uniform access pattern: data[selection[i]] at bit level.
VectorOwner make_bool_take(const VectorOwner& v,
                                   const int32_t* indices, uint32_t n) {
    if (v.vec.type != DRAKEN_BOOL)
        throw std::invalid_argument("make_bool_take: expected DRAKEN_BOOL");

    const uint8_t* src_data = static_cast<const uint8_t*>(v.vec.data);

    const uint32_t bm_out    = (n + 7u) >> 3;
    const size_t   alloc_out = (bm_out > 0u) ? static_cast<size_t>((bm_out + 7u) & ~7u) : 8u;
    uint8_t* out_data = static_cast<uint8_t*>(draken_malloc(alloc_out));
    if (!out_data) throw std::bad_alloc();
    std::memset(out_data, 0, alloc_out);
    OwnedBuffer<void> data_buf(out_data);

    bool has_nulls = false;
    for (uint32_t i = 0u; i < n; ++i) {
        int32_t idx = indices[i];
        const int32_t vlen = static_cast<int32_t>(v.vec.length);
        if (idx < 0) idx += vlen;
        if (idx < 0 || idx >= vlen)
            throw std::out_of_range("take: index out of range");
        if (!row_is_valid(v.vec, static_cast<uint32_t>(idx))) {
            has_nulls = true;
        } else {
            const uint32_t code = v.vec.selection[static_cast<uint32_t>(idx)];
            const uint32_t bit  = (src_data[code >> 3] >> (code & 7u)) & 1u;
            if (bit)
                out_data[i >> 3] |= static_cast<uint8_t>(1u << (i & 7u));
        }
    }

    OwnedBuffer<uint8_t> validity_buf;
    uint8_t* validity = nullptr;
    if (has_nulls) {
        const uint32_t bm     = (n + 7u) / 8u;
        const uint32_t padded = ((bm + 7u) & ~7u);
        const size_t   vbytes = padded > 0u ? padded : 8u;
        validity = static_cast<uint8_t*>(draken_malloc(vbytes));
        if (!validity) throw std::bad_alloc();
        validity_buf.reset(validity);
        std::memset(validity, 0xFF, vbytes);
        for (uint32_t i = 0u; i < n; ++i) {
            int32_t idx = indices[i];
            const int32_t vlen = static_cast<int32_t>(v.vec.length);
            if (idx < 0) idx += vlen;
            if (!row_is_valid(v.vec, static_cast<uint32_t>(idx)))
                validity[i / 8u] &= static_cast<uint8_t>(~(1u << (i % 8u)));
        }
    }

    DrakenVector vr = draken_vector_from_dense(out_data, n, DRAKEN_BOOL, validity);
    return VectorOwner(vr, std::move(data_buf), std::move(validity_buf));
}

// ---------------------------------------------------------------------------
// C.2: convert a VecResult into a VectorOwner, transferring ownership.
// Consumes r — do not use r after this call.
// ---------------------------------------------------------------------------
// The LogicalType a VecResult's descriptor fields (ts_unit, dec_precision/scale,
// vec_dimension) describe, or nullptr when it carries none.
const LogicalType* vecresult_logical_type(const VecResult& r) {
    // Phase 9c: the timestamp unit descriptor, when the kernel set one.
    if (r.type == DRAKEN_TIMESTAMP64 && r.ts_unit != 0xFFu) {
        LogicalType lt;
        lt.kind           = LogicalKind::TIMESTAMP;
        lt.unit           = static_cast<TimestampUnit>(r.ts_unit);
        lt.offset_minutes = 0;
        return logical_type_intern(lt);
    }
    // TIME32/TIME64 results (Phase 9c cast kernels): mirrors the TIMESTAMP64
    // block above. Both TIME tiers are parameterized-physical types — a result
    // with no LogicalType attached would fail downstream (to_pylist etc.).
    if ((r.type == DRAKEN_TIME32 || r.type == DRAKEN_TIME64) && r.ts_unit != 0xFFu) {
        LogicalType lt;
        lt.kind           = LogicalKind::TIME;
        lt.unit           = static_cast<TimestampUnit>(r.ts_unit);
        lt.offset_minutes = 0;
        return logical_type_intern(lt);
    }
    // S-A.2: attach the DECIMAL precision/scale descriptor when the kernel set one
    // (dec_precision > 0). Mirrors the timestamp block; the arena DV*/VecResult
    // carry no LogicalType, so DECIMAL results would otherwise fail to_pylist.
    if ((r.type == DRAKEN_DECIMAL || r.type == DRAKEN_DECIMAL128) && r.dec_precision > 0u) {
        LogicalType lt;
        lt.kind      = LogicalKind::DECIMAL;
        lt.precision = r.dec_precision;
        lt.scale     = r.dec_scale;
        return logical_type_intern(lt);
    }
    // Vector results: attach the width descriptor the kernel set. Mirrors the two
    // blocks above. A VECTOR_FP16 with no dimension is a hard error downstream
    // (make_fp16_* enforce dimension >= 1), so fail here — where the producing
    // kernel is still named — rather than at an opaque readback.
    if (r.type == DRAKEN_VECTOR_FP16) {
        if (r.vec_dimension == 0u)
            throw std::invalid_argument(
                "vecresult_to_owner: VECTOR_FP16 result requires vec_dimension >= 1");
        LogicalType lt;
        lt.kind      = LogicalKind::VECTOR;
        lt.dimension = r.vec_dimension;
        return logical_type_intern(lt);
    }
    return nullptr;
}

VectorOwner vecresult_to_owner(VecResult r) {
    DrakenVector v;
    v.data        = r.data;
    v.selection   = r.selection;
    v.data_length = r.data_length;
    v.length      = r.length;
    v.validity    = r.validity;
    v.type        = r.type;
    v.flags       = r.flags;

    OwnedBuffer<void>    data_buf(r.data);
    // Phase 9c: when validity is embedded in the data block (string-family
    // output), it is freed with the block — do NOT own it as a second buffer.
    OwnedBuffer<uint8_t> val_buf(r.validity_embedded ? nullptr : r.validity);
    OwnedBuffer<void>    codes_buf(r.owns_selection
                                    ? const_cast<void*>(static_cast<const void*>(r.selection))
                                    : nullptr);
    // A string result that kept its byte arena as a separate allocation hands it
    // over here; nullptr (every consolidated result) leaves arena_buf empty and
    // the block owns its own bytes exactly as before. Freeing this is not
    // optional — the vector's slots point into it.
    OwnedBuffer<uint8_t> arena_buf(r.arena);
    VectorOwner owner(v, std::move(data_buf), std::move(val_buf), std::move(codes_buf),
                      std::move(arena_buf));
    // A result that BORROWS its input's arena (VecResult::arena_lender) cannot keep
    // that input alive from here — nothing here knows its owner — so it becomes
    // self-contained: its referenced bytes are copied into an arena of its own.
    // The expression VM, which can keep the lender alive, never routes a borrowing
    // result through this function.
    if (r.arena_lender != 0xFFu) {
        int ok = 1;
        uint8_t* own = draken_string_compact_arena(static_cast<DrakenStringArena*>(owner.vec.data), &ok);
        if (!ok) throw std::bad_alloc();
        owner.arena_buf.reset(own);
    }

    // DrakenVector/VecResult carry no LogicalType; it lives on the VectorOwner.
    owner.logical_type = vecresult_logical_type(r);
    // ARRAY results: adopt the owned child element VecResult into child_owner.
    // `data` above owns only the int32_t offsets[length+1]; the elements are the
    // child. Recursive, so ARRAY<ARRAY<T>> chains; VectorOwner's destructor then
    // frees the whole subtree. `new`-allocated by the kernel, deleted here — the
    // VecResult is consumed exactly once, on this path only.
    if (r.child) {
        owner.child_owner =
            std::make_unique<VectorOwner>(vecresult_to_owner(*r.child));
        delete r.child;
    }
    return owner;
}

// ---------------------------------------------------------------------------
// Helper: take child elements by a flat index array (non-negative raw indices).
// Routes by child type; recursive for DRAKEN_ARRAY children.
// ---------------------------------------------------------------------------
VectorOwner take_child(const VectorOwner& src_child,
                               const std::vector<int32_t>& cidx) {
    const uint32_t cn = static_cast<uint32_t>(cidx.size());
    if (src_child.vec.type == DRAKEN_ARRAY)
        return make_array_take(src_child, cidx.data(), cn);
    if (src_child.vec.type == DRAKEN_VECTOR_FP16)
        return make_fp16_take(src_child, cidx.data(), cn);
    // bool is bit-packed; draken_take has no bool slot — mirror vector_take_impl.
    if (src_child.vec.type == DRAKEN_BOOL)
        return make_bool_take(src_child, cidx.data(), cn);
    auto result = vecresult_to_owner(draken_take(src_child.vec, cidx.data(), cn));
    result.vec.type     = src_child.vec.type;
    result.logical_type = src_child.logical_type;
    return result;
}

// ---------------------------------------------------------------------------
// D.13: array take — gather rows by index array → new owned DRAKEN_ARRAY.
// Indices are int32_t; negative values are resolved before calling this function.
// Result owns its own offsets + a new child (recursive RAII).
// ---------------------------------------------------------------------------
VectorOwner make_array_take(const VectorOwner& v,
                                   const int32_t* indices, uint32_t n) {
    const int32_t* src_offsets = static_cast<const int32_t*>(v.vec.data);
    const int32_t  vlen        = static_cast<int32_t>(v.vec.length);

    // Build new offsets and child index list in one pass.
    const size_t off_bytes = (n + 1u) * sizeof(int32_t);
    int32_t* new_offsets = static_cast<int32_t*>(
        draken_malloc(off_bytes > 0u ? off_bytes : sizeof(int32_t)));
    if (!new_offsets) throw std::bad_alloc();
    OwnedBuffer<void> data_buf(new_offsets);
    new_offsets[0] = 0;

    std::vector<int32_t> child_idx;
    bool has_nulls = false;

    for (uint32_t i = 0u; i < n; ++i) {
        int32_t idx = indices[i];
        if (idx < 0) idx += vlen;
        if (idx < 0 || idx >= vlen)
            throw std::out_of_range("take: array index out of range");
        if (!row_is_valid(v.vec, static_cast<uint32_t>(idx))) {
            has_nulls = true;
            new_offsets[i + 1u] = new_offsets[i];
        } else {
            const uint32_t sel_i = v.vec.selection[static_cast<uint32_t>(idx)];
            const int32_t  start = src_offsets[sel_i];
            const int32_t  end   = src_offsets[sel_i + 1u];
            for (int32_t j = start; j < end; ++j)
                child_idx.push_back(j);
            new_offsets[i + 1u] = new_offsets[i] + (end - start);
        }
    }

    // Build validity bitmap for output rows.
    OwnedBuffer<uint8_t> validity_buf;
    uint8_t* validity = nullptr;
    if (has_nulls) {
        const uint32_t bm     = (n + 7u) / 8u;
        const uint32_t padded = ((bm + 7u) & ~7u);
        const size_t   vbytes = padded > 0u ? padded : 8u;
        validity = static_cast<uint8_t*>(draken_malloc(vbytes));
        if (!validity) throw std::bad_alloc();
        validity_buf.reset(validity);
        std::memset(validity, 0xFF, vbytes);
        for (uint32_t i = 0u; i < n; ++i) {
            int32_t idx = indices[i];
            if (idx < 0) idx += vlen;
            if (!row_is_valid(v.vec, static_cast<uint32_t>(idx)))
                validity[i / 8u] &= static_cast<uint8_t>(~(1u << (i % 8u)));
        }
    }

    // Gather child elements (recursive RAII — result owns its child).
    std::unique_ptr<VectorOwner> new_child;
    if (v.child_owner)
        new_child = std::make_unique<VectorOwner>(take_child(*v.child_owner, child_idx));

    DrakenVector vr = draken_vector_from_dense(new_offsets, n, DRAKEN_ARRAY, validity);
    VectorOwner owner(vr, std::move(data_buf), std::move(validity_buf));
    owner.child_owner = std::move(new_child);
    return owner;
}

// ---------------------------------------------------------------------------
// take — shared dispatch over a raw int32 index buffer. The nb::list `take`
// binding boxes into a std::vector and calls this; the C bridge
// (draken_vector_take_buffer) passes a typed memoryview pointer directly, so
// hot-path Cython callers (Morsel.take / _take_inplace / align_tables) avoid
// per-row PyObject boxing entirely.
// ---------------------------------------------------------------------------
VectorOwner vector_take_impl(const VectorOwner& v, const int32_t* idx, uint32_t n) {
    // D.11: null — taking from null always produces a null vector of length n.
    if (v.vec.type == DRAKEN_NULL) return make_null_vector(n);
    // D.13: array — gather rows with owned child copy.
    if (v.vec.type == DRAKEN_ARRAY) return make_array_take(v, idx, n);
    // D.11: fp16 — gather rows by index.
    if (v.vec.type == DRAKEN_VECTOR_FP16) return make_fp16_take(v, idx, n);
    // D.12: bool — bit-packed gather.
    if (v.vec.type == DRAKEN_BOOL) return make_bool_take(v, idx, n);
    auto result = vecresult_to_owner(draken_take(v.vec, idx, n));
    // Typed kernels hardcode their own type tag in VecResult (e.g. i64_take
    // always emits DRAKEN_INT64). Restore the original physical type so that
    // TIMESTAMP64 (and any future aliased type) stays correct after gather.
    result.vec.type     = v.vec.type;
    result.logical_type = v.logical_type;
    return result;
}

// S0: slice/mask compute extracted from the nanobind Vector.slice/.mask lambdas so
// cxx_slice/cxx_mask share ONE body (no duplication). Pure C++ over DrakenVector
// structs — the callers (the lambdas, and the nogil cxx_* ops) manage the GIL.
VectorOwner vector_slice_impl(const VectorOwner& v, uint32_t start, uint32_t length) {
    if (static_cast<uint64_t>(start) + length > v.vec.length)
        throw std::out_of_range("Vector.slice: start + length exceeds vector length");
    if (v.vec.type == DRAKEN_NULL) return make_null_vector(length);
    if (v.vec.type == DRAKEN_ARRAY || v.vec.type == DRAKEN_VECTOR_FP16 ||
        v.vec.type == DRAKEN_BOOL) {
        std::vector<int32_t> idx_vec(length);
        for (uint32_t i = 0; i < length; ++i)
            idx_vec[i] = static_cast<int32_t>(start + i);
        if (v.vec.type == DRAKEN_ARRAY)       return make_array_take(v, idx_vec.data(), length);
        if (v.vec.type == DRAKEN_VECTOR_FP16) return make_fp16_take(v, idx_vec.data(), length);
        return make_bool_take(v, idx_vec.data(), length);
    }
    auto result = vecresult_to_owner(draken_slice(v.vec, start, length));
    result.vec.type     = v.vec.type;
    result.logical_type = v.logical_type;
    // Slicing rows copies the dictionary VERBATIM (same values, same order) when the
    // result keeps the full dictionary (data_length unchanged), so a sorted dict stays
    // sorted — carry the DRAKEN_DICT_KEYS_SORTED hint through (CLAUDE.md §6).
    if ((v.vec.flags & DRAKEN_DICT_KEYS_SORTED) && draken_is_dict(&result.vec) &&
        result.vec.data_length == v.vec.data_length)
        result.vec.flags |= DRAKEN_DICT_KEYS_SORTED;
    // A contiguous row-range slice of a row-sorted vector is still row-sorted
    // (a sub-range of a monotonic sequence is monotonic) — carry ROW_SORTED
    // (+DESC) through by the same reasoning as DICT_KEYS_SORTED above. Without
    // this, execute_to_morsels' chunking (Morsel.slice, always applied even to
    // a full-length no-op slice) silently drops the flag before any caller of
    // the standard query API ever sees it.
    if (v.vec.flags & DRAKEN_ROW_SORTED)
        result.vec.flags |= (v.vec.flags & (DRAKEN_ROW_SORTED | DRAKEN_ROW_SORTED_DESC));
    return result;
}

// Surviving bits (valid AND true) of 64-row word `w` of an IDENTITY mask.
// Full words only (w < n >> 6): no tail mask, one 8-byte load per bitmap.
template <bool HasValidity>
static inline uint64_t mask_full_word(const uint8_t* d, const uint8_t* v, uint32_t w) {
    uint64_t b = draken_validity_full_bits(d, w);
    if constexpr (HasValidity) b &= draken_validity_full_bits(v, w);
    return b;
}

template <bool HasValidity>
static void mask_indices_identity(const uint8_t* d, const uint8_t* v, uint32_t n,
                                  std::vector<int32_t>& out_vec) {
    const uint32_t nfull = n >> 6;
    const uint32_t nw    = draken_validity_word_count(n);
    // The partial tail word (if any): both bitmaps loaded tail-masked, so garbage
    // bits past the row count never survive.
    uint64_t tail = 0;
    if (nw > nfull) {
        tail = draken_validity_bits(d, nfull, n);
        if constexpr (HasValidity) tail &= draken_validity_bits(v, nfull, n);
    }
    // Pass 1: exact survivor count, so the output is sized once.
    size_t total = static_cast<size_t>(__builtin_popcountll(tail));
    for (uint32_t w = 0; w < nfull; ++w)
        total += static_cast<size_t>(__builtin_popcountll(mask_full_word<HasValidity>(d, v, w)));
    out_vec.resize(total);
    int32_t* out = out_vec.data();
    // Pass 2: all-true words are a run; otherwise one ctz per survivor. Zero
    // words cost one load and one compare — no per-row branch anywhere.
    for (uint32_t w = 0; w < nw; ++w) {
        uint64_t b = w < nfull ? mask_full_word<HasValidity>(d, v, w) : tail;
        const int32_t base = static_cast<int32_t>(w << 6);
        if (b == ~uint64_t{0}) {
            for (int32_t k = 0; k < 64; ++k) out[k] = base + k;
            out += 64;
            continue;
        }
        while (b != 0) {
            *out++ = base + __builtin_ctzll(b);
            b &= b - 1;
        }
    }
}

// Derive the surviving-row indices (valid AND true) from a DRAKEN_BOOL mask.
// Shared by the single-column vector_mask_impl and the whole-morsel cxx_mask so
// the index list is built ONCE per mask, not re-scanned per column.
std::vector<int32_t> mask_indices(const DrakenVector& m) {
    if (m.type != DRAKEN_BOOL)
        throw std::invalid_argument("mask: expected a DRAKEN_BOOL mask vector");
    const uint32_t mn = m.length;
    std::vector<int32_t> idx_vec;
    // IDENTITY fast path (§11, ratified 2026-08-06): selection[i] == i, so data
    // bit i IS row i and the mask is walked 64 rows per word. Same answer as the
    // uniform loop below, which every other shape takes.
    if (m.flags & DRAKEN_SEL_IDENTITY) {
        const uint8_t* d = static_cast<const uint8_t*>(m.data);
        if (m.validity == nullptr) mask_indices_identity<false>(d, nullptr, mn, idx_vec);
        else                       mask_indices_identity<true>(d, m.validity, mn, idx_vec);
        return idx_vec;
    }
    idx_vec.reserve(mn);
    for (uint32_t i = 0; i < mn; ++i)
        if (row_is_valid(m, i) && row_bool(m, i))
            idx_vec.push_back(static_cast<int32_t>(i));
    return idx_vec;
}

// ── Shape-preserving keying hash — ONE implementation shared by the
//    Vector.hash_shaped binding and the nogil C-ABI cxx_hash_c. Pure C++,
//    GIL-free (no PyObject/nanobind). Mirrors the old hash_shaped lambda body.
VectorOwner hash_shaped_impl(const VectorOwner& v) {
    if (v.vec.type == DRAKEN_ARRAY)
        throw std::invalid_argument("hash_shaped: not supported for DRAKEN_ARRAY");
    const uint32_t n = v.vec.length;
    if (v.vec.type != DRAKEN_NULL && v.vec.type != DRAKEN_VECTOR_FP16
            && v.vec.type != DRAKEN_DECIMAL128) {
        return vecresult_to_owner(draken_hash_shaped(v.vec));
    }
    // Dense fallback for NULL / FP16 / DECIMAL128: materialise n row hashes.
    // DECIMAL128 has no OpsTable hash slot (its hash is boundary-only); the
    // per-row hash here is the SAME cross-tier-consistent logic as .hash(), so a
    // DECIMAL128 key collides with the int64-decimal of the same value.
    uint64_t* out = static_cast<uint64_t*>(
        draken_malloc((n > 0u ? n : 1u) * sizeof(uint64_t)));
    if (!out) throw std::bad_alloc();
    OwnedBuffer<uint64_t> out_owned(out);
    uint64_t scratch[1024];
    uint32_t i = 0u;
    if (v.vec.type == DRAKEN_NULL) {
        while (i < n) {
            const uint32_t block = (n - i < 1024u) ? (n - i) : 1024u;
            for (uint32_t j = 0u; j < block; ++j) scratch[j] = NULL_HASH;
            simd_hash_i64(scratch, out + i, block);
            i += block;
        }
    } else if (v.vec.type == DRAKEN_DECIMAL128) {
        while (i < n) {
            const uint32_t block = (n - i < 1024u) ? (n - i) : 1024u;
            for (uint32_t j = 0u; j < block; ++j) {
                if (!row_is_valid(v.vec, i + j)) {
                    scratch[j] = NULL_HASH;
                } else {
                    const __int128 x = row_int128(v.vec, i + j);
                    const uint64_t lo = static_cast<uint64_t>(x);
                    const uint64_t hi = static_cast<uint64_t>(x >> 64);
                    scratch[j] = (hi == static_cast<uint64_t>(static_cast<int64_t>(lo) >> 63))
                        ? lo
                        : (lo ^ (hi * 0x9E3779B97F4A7C15ULL));
                }
            }
            simd_hash_i64(scratch, out + i, block);
            i += block;
        }
    } else {  // FP16
        require_fp16_descriptor(v, "hash_shaped");
        const uint32_t dim = v.logical_type->dimension;
        const uint16_t* data = static_cast<const uint16_t*>(v.vec.data);
        while (i < n) {
            const uint32_t block = (n - i < 1024u) ? (n - i) : 1024u;
            for (uint32_t j = 0u; j < block; ++j) {
                scratch[j] = row_is_valid(v.vec, i + j)
                    ? fp16_row_fnv_seed(data + v.vec.selection[i + j]
                                             * static_cast<size_t>(dim), dim)
                    : NULL_HASH;
            }
            simd_hash_i64(scratch, out + i, block);
            i += block;
        }
    }
    VecResult r;
    r.data = out_owned.release();
    r.validity = nullptr;
    r.selection = draken_identity_sel(n);
    r.owns_selection = false;
    r.data_length = n;
    r.length = n;
    r.type = DRAKEN_INT64;
    r.flags = static_cast<uint8_t>(DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION);
    return vecresult_to_owner(r);
}
// ---------------------------------------------------------------------------
// CONCAT — vertical concatenation of N same-type vectors into one dense vector.
//
// Buffer-level; no Python objects, no decode, no factory map. The result type
// tag and logical_type are taken from the first input (combine requires a
// uniform schema). Each input is read via the uniform data[selection[i]]
// access so dense/dict/constant shapes all concatenate correctly.
// ---------------------------------------------------------------------------

// Was its own hand-copied switch (independently missing TIME32/TIME64 relative
// to the canonical table); now a thin alias so concat, join, and sort/group-by
// row-gather can't drift apart from each other again. `lt` is the (already
// uniformity-checked) logical descriptor: only VECTOR_FP16 reads it, for its
// dimension × 2 stride.
static inline size_t concat_fixed_itemsize(DrakenType t,
                                           const LogicalType* lt) noexcept {
    return draken_type_itemsize(t, lt);
}

static VectorOwner concat_fixed(const std::vector<const VectorOwner*>& parts,
                                size_t itemsize, DrakenType type,
                                const LogicalType* lt) {
    uint64_t total = 0u;
    bool any_null = false;
    for (const VectorOwner* p : parts) {
        total += p->vec.length;
        if (p->vec.validity != nullptr) any_null = true;
    }
    if (total > static_cast<uint64_t>(UINT32_MAX))
        throw std::overflow_error("concat: total length exceeds u32");
    const uint32_t n = static_cast<uint32_t>(total);

    uint8_t* data = static_cast<uint8_t*>(draken_malloc((n > 0u ? n : 1u) * itemsize));
    if (!data) throw std::bad_alloc();
    OwnedBuffer<void> data_buf(data);

    uint8_t* validity = nullptr;
    OwnedBuffer<uint8_t> val_buf;
    if (any_null) {
        const uint32_t padded = ((((n + 7u) >> 3) + 7u) & ~7u);
        const size_t vbytes = padded > 0u ? padded : 8u;
        validity = static_cast<uint8_t*>(draken_malloc(vbytes));
        if (!validity) throw std::bad_alloc();
        val_buf.reset(validity);
        std::memset(validity, 0xFF, vbytes);
    }

    uint32_t out = 0u;
    for (const VectorOwner* p : parts) {
        const DrakenVector& v = p->vec;
        const uint8_t* src = static_cast<const uint8_t*>(v.data);
        const uint32_t len = v.length;
        if ((v.flags & DRAKEN_SEL_IDENTITY) && draken_is_dense(&v)) {
            std::memcpy(data + static_cast<size_t>(out) * itemsize,
                        src, static_cast<size_t>(len) * itemsize);
        } else {
            for (uint32_t i = 0u; i < len; ++i)
                std::memcpy(data + static_cast<size_t>(out + i) * itemsize,
                            src + static_cast<size_t>(v.selection[i]) * itemsize,
                            itemsize);
        }
        if (validity) {
            for (uint32_t i = 0u; i < len; ++i)
                if (!row_is_valid(v, i))
                    validity[(out + i) >> 3] &=
                        static_cast<uint8_t>(~(1u << ((out + i) & 7u)));
        }
        out += len;
    }

    DrakenVector rv = draken_vector_from_dense(data, n, type, validity);
    VectorOwner owner(rv, std::move(data_buf), std::move(val_buf));
    owner.logical_type = lt;
    return owner;
}

static VectorOwner concat_bool(const std::vector<const VectorOwner*>& parts) {
    uint64_t total = 0u;
    bool any_null = false;
    for (const VectorOwner* p : parts) {
        total += p->vec.length;
        if (p->vec.validity != nullptr) any_null = true;
    }
    if (total > static_cast<uint64_t>(UINT32_MAX))
        throw std::overflow_error("concat: total length exceeds u32");
    const uint32_t n = static_cast<uint32_t>(total);

    const uint32_t bm = (n + 7u) >> 3;
    const uint32_t padded = ((bm + 7u) & ~7u);
    const size_t alloc_out = padded > 0u ? padded : 8u;
    uint8_t* data = static_cast<uint8_t*>(draken_malloc(alloc_out));
    if (!data) throw std::bad_alloc();
    std::memset(data, 0, alloc_out);
    OwnedBuffer<void> data_buf(data);

    uint8_t* validity = nullptr;
    OwnedBuffer<uint8_t> val_buf;
    if (any_null) {
        validity = static_cast<uint8_t*>(draken_malloc(alloc_out));
        if (!validity) throw std::bad_alloc();
        val_buf.reset(validity);
        std::memset(validity, 0xFF, alloc_out);
    }

    uint32_t out = 0u;
    for (const VectorOwner* p : parts) {
        const DrakenVector& v = p->vec;
        const uint32_t len = v.length;
        for (uint32_t i = 0u; i < len; ++i) {
            if (row_is_valid(v, i)) {
                if (row_bool(v, i))
                    data[(out + i) >> 3] |= static_cast<uint8_t>(1u << ((out + i) & 7u));
            } else if (validity) {
                validity[(out + i) >> 3] &=
                    static_cast<uint8_t>(~(1u << ((out + i) & 7u)));
            }
        }
        out += len;
    }

    DrakenVector rv = draken_vector_from_dense(data, n, DRAKEN_BOOL, validity);
    return VectorOwner(rv, std::move(data_buf), std::move(val_buf));
}

static VectorOwner concat_string(const std::vector<const VectorOwner*>& parts,
                                 DrakenType type) {
    uint64_t total = 0u;
    size_t   total_extern = 0u;
    bool     any_null = false;
    // A slot's OWN offset says whether its payload exists
    // (STR_ELIDED_PAYLOAD_OFFSET = it does not) — checked per-slot, never
    // inferred from a vector-level flag (DrakenStringArena.payloads_elided is
    // not self-zeroing across every arena constructor in the tree, so it is not
    // a trustworthy gate here; see buffers.h).
    bool     any_elided = false;
    for (const VectorOwner* p : parts) {
        const DrakenVector& v = p->vec;
        total += v.length;
        if (v.validity != nullptr) any_null = true;
        const DrakenStringArena* sa =
            static_cast<const DrakenStringArena*>(v.data);
        for (uint32_t i = 0u; i < v.length; ++i) {
            if (!row_is_valid(v, i)) continue;
            const DrakenStringSlot* s = &sa->slots[v.selection[i]];
            if (!str_is_inline(s)) {
                if (s->ext.arena_offset == STR_ELIDED_PAYLOAD_OFFSET) any_elided = true;
                else total_extern += s->ext.length;
            }
        }
    }
    if (total > static_cast<uint64_t>(UINT32_MAX))
        throw std::overflow_error("concat: total length exceeds u32");
    if (total_extern > static_cast<size_t>(UINT32_MAX))
        throw std::overflow_error("concat: total arena bytes exceed 4 GB");
    const uint32_t n = static_cast<uint32_t>(total);

    constexpr size_t kSlotAlign = alignof(DrakenStringSlot);
    const size_t struct_end =
        (sizeof(DrakenStringArena) + kSlotAlign - 1u) & ~(kSlotAlign - 1u);
    const size_t slots_bytes  = (n > 0u ? n : 1u) * sizeof(DrakenStringSlot);
    const size_t arena_start  = struct_end + slots_bytes;
    const size_t validity_start = arena_start + total_extern;

    size_t validity_bytes = 0u;
    if (any_null) {
        const uint32_t bm = (n + 7u) / 8u;
        const uint32_t padded = (bm + 7u) & ~7u;
        validity_bytes = padded > 0u ? padded : 8u;
    }
    const size_t total_alloc = validity_start + validity_bytes;

    uint8_t* block = static_cast<uint8_t*>(
        draken_malloc(total_alloc > 0u ? total_alloc : sizeof(DrakenStringArena)));
    if (!block) throw std::bad_alloc();
    std::memset(block, 0, total_alloc > 0u ? total_alloc : sizeof(DrakenStringArena));
    OwnedBuffer<void> data_buf(block);

    DrakenStringArena* sa_out = reinterpret_cast<DrakenStringArena*>(block);
    DrakenStringSlot*  slots  = reinterpret_cast<DrakenStringSlot*>(block + struct_end);
    uint8_t* arena  = (total_extern > 0u) ? (block + arena_start) : nullptr;
    uint8_t* bitmap = any_null ? (block + validity_start) : nullptr;

    sa_out->slots = slots; sa_out->arena = arena;
    sa_out->length = n; sa_out->arena_used = 0u; sa_out->arena_cap = total_extern;
    sa_out->null_bitmap = nullptr; sa_out->owns_buffers = 0;
    sa_out->payloads_elided = any_elided ? 1u : 0u;
    sa_out->type = type;
    if (any_null) { std::memset(bitmap, 0xFF, validity_bytes); sa_out->null_bitmap = bitmap; }

    uint32_t out = 0u;
    for (const VectorOwner* p : parts) {
        const DrakenVector& v = p->vec;
        const DrakenStringArena* sa_in =
            static_cast<const DrakenStringArena*>(v.data);
        for (uint32_t i = 0u; i < v.length; ++i, ++out) {
            if (!row_is_valid(v, i)) {
                if (bitmap)
                    bitmap[out >> 3] &= static_cast<uint8_t>(~(1u << (out & 7u)));
                continue;
            }
            const DrakenStringSlot* src = &sa_in->slots[v.selection[i]];
            if (str_is_inline(src)) {
                slots[out] = *src;
            } else if (src->ext.arena_offset == STR_ELIDED_PAYLOAD_OFFSET) {
                // No payload to move; carry the length/prefix and the trap offset.
                slots[out].ext.length       = src->ext.length;
                slots[out].ext.prefix       = src->ext.prefix;
                slots[out].ext.hash32       = src->ext.hash32;
                slots[out].ext.arena_offset = STR_ELIDED_PAYLOAD_OFFSET;
            } else {
                const uint32_t slen = src->ext.length;
                const uint32_t off  = static_cast<uint32_t>(sa_out->arena_used);
                std::memcpy(arena + off, str_data(src, sa_in->arena), slen);
                slots[out].ext.length       = slen;
                slots[out].ext.prefix       = src->ext.prefix;
                slots[out].ext.hash32       = src->ext.hash32;
                slots[out].ext.arena_offset = off;
                sa_out->arena_used += slen;
            }
        }
    }

    DrakenVector rv = draken_vector_from_dense(sa_out, n, type, bitmap);
    return VectorOwner(rv, std::move(data_buf), OwnedBuffer<uint8_t>(nullptr));
}

// CONCAT — DRAKEN_ARRAY (offsets + child, recursive RAII).
//
// Result layout mirrors make_array_take: dense int32 offsets[n+1], a single
// child VectorOwner holding every used element of every part (in part order),
// and a row-level validity bitmap. Each part's used child elements are gathered
// via take_child (which references that part's OWN child indices) and the
// per-part gathered children are then vertically concatenated via concat_owners.
//
// NULL-typed / empty parts: a part that contributes no elements (all rows null
// or empty sublists, e.g. a schema-evolution all-null array column whose child
// type was never resolved) is simply skipped from the child concat. The concrete
// element type is therefore adopted from the parts that do carry data, and the
// skipped part's rows survive as null/empty in the offsets+validity (offsets[i]
// == offsets[i+1]). If no part carries any element the result keeps an EMPTY
// child taken from the parts' children; only when no part has a child at all
// does the result have none.
static VectorOwner concat_array(const std::vector<const VectorOwner*>& parts) {
    uint64_t total = 0u;
    bool any_null = false;
    for (const VectorOwner* p : parts) {
        total += p->vec.length;
        if (p->vec.validity != nullptr) any_null = true;
    }
    if (total > static_cast<uint64_t>(UINT32_MAX))
        throw std::overflow_error("concat: total length exceeds u32");
    const uint32_t n = static_cast<uint32_t>(total);

    const size_t off_bytes = (static_cast<size_t>(n) + 1u) * sizeof(int32_t);
    int32_t* new_offsets = static_cast<int32_t*>(draken_malloc(off_bytes));
    if (!new_offsets) throw std::bad_alloc();
    OwnedBuffer<void> data_buf(new_offsets);
    new_offsets[0] = 0;

    OwnedBuffer<uint8_t> val_buf;
    uint8_t* validity = nullptr;
    if (any_null) {
        const uint32_t bm     = (n + 7u) / 8u;
        const uint32_t padded = ((bm + 7u) & ~7u);
        const size_t   vbytes = padded > 0u ? padded : 8u;
        validity = static_cast<uint8_t*>(draken_malloc(vbytes));
        if (!validity) throw std::bad_alloc();
        val_buf.reset(validity);
        std::memset(validity, 0xFF, vbytes);
    }

    // Gather each part's used child elements; own the gathered children so their
    // buffers outlive the concat_owners call below.
    std::vector<VectorOwner> gathered;
    gathered.reserve(parts.size());

    uint32_t out = 0u;
    for (const VectorOwner* p : parts) {
        const DrakenVector& v = p->vec;
        const int32_t* src_off = static_cast<const int32_t*>(v.data);
        std::vector<int32_t> child_idx;
        for (uint32_t i = 0u; i < v.length; ++i, ++out) {
            if (!row_is_valid(v, i)) {
                if (validity)
                    validity[out >> 3] &= static_cast<uint8_t>(~(1u << (out & 7u)));
                new_offsets[out + 1u] = new_offsets[out];
                continue;
            }
            const uint32_t sel_i = v.selection[i];
            const int32_t  start = src_off[sel_i];
            const int32_t  end   = src_off[sel_i + 1u];
            for (int32_t j = start; j < end; ++j)
                child_idx.push_back(j);
            new_offsets[out + 1u] = new_offsets[out] + (end - start);
        }
        if (!child_idx.empty()) {
            if (!p->child_owner)
                throw std::invalid_argument(
                    "concat: ARRAY part has elements but no child vector");
            gathered.push_back(take_child(*p->child_owner, child_idx));
        }
    }

    std::unique_ptr<VectorOwner> child;
    if (!gathered.empty()) {
        std::vector<const VectorOwner*> child_parts;
        child_parts.reserve(gathered.size());
        for (VectorOwner& g : gathered)
            child_parts.push_back(&g);
        child = std::make_unique<VectorOwner>(concat_owners(child_parts));
    } else {
        // No part contributes an element (every row null or empty), but the
        // result must still carry an EMPTY child of the element type: a nested
        // ARRAY whose child is dropped here loses its grandchild type and cannot
        // be written. Adopt the type from the first resolved (non-NULL) child.
        const VectorOwner* typed = nullptr;
        for (const VectorOwner* p : parts) {
            if (!p->child_owner) continue;
            if (!typed || (typed->child_owner->vec.type == DRAKEN_NULL &&
                           p->child_owner->vec.type != DRAKEN_NULL))
                typed = p;
        }
        if (typed)
            child = std::make_unique<VectorOwner>(
                take_child(*typed->child_owner, std::vector<int32_t>()));
    }

    DrakenVector vr = draken_vector_from_dense(new_offsets, n, DRAKEN_ARRAY, validity);
    VectorOwner owner(vr, std::move(data_buf), std::move(val_buf));
    owner.logical_type = parts[0]->logical_type;
    owner.child_owner = std::move(child);
    return owner;
}

// `context` names what is being concatenated (a column name, say) and appears in
// every error below. A concat mismatch is only ever diagnosed by "which column,
// which types" -- a message carrying neither forces the reader back to the data.
VectorOwner concat_owners(const std::vector<const VectorOwner*>& parts,
                          const char* context) {
    const std::string where = (context && *context)
                                  ? std::string(" for '") + context + "'"
                                  : std::string();
    if (parts.empty())
        throw std::invalid_argument("concat: empty input" + where);
    const DrakenType type = parts[0]->vec.type;
    const LogicalType* lt = parts[0]->logical_type;
    bool one_type = true;
    for (size_t i = 1u; i < parts.size(); ++i)
        if (parts[i]->vec.type != type) { one_type = false; break; }
    if (!one_type) {
        // Report WHICH types are present and how many parts carry each -- never a
        // part's index. The parts are morsels, and morsel boundaries follow thread
        // scheduling, so an index is a position in a list the reader never sees AND
        // is not stable between runs of the same query: the identical query would
        // name "input 5" and "input 7" on alternate runs. Counts are stable, are
        // order-independent, and say more (a third disagreeing type shows up as a
        // third entry instead of never being mentioned).
        std::vector<std::string> names;
        std::vector<size_t> counts;
        for (const VectorOwner* p : parts) {
            std::string name = type_display_name(p->vec.type, p->logical_type);
            size_t k = 0u;
            for (; k < names.size(); ++k)
                if (names[k] == name) break;
            if (k == names.size()) { names.push_back(std::move(name)); counts.push_back(1u); }
            else ++counts[k];
        }
        std::string found;
        for (size_t k = 0u; k < names.size(); ++k) {
            if (k) found += ", ";
            found += names[k] + " (" + std::to_string(counts[k]) +
                     (counts[k] == 1u ? " part)" : " parts)");
        }
        throw std::invalid_argument(
            "concat: all inputs must share one type" + where + " - found " + found);
    }

    // TIMESTAMP64/DECIMAL/DECIMAL128 carry a required out-of-band logical-type
    // descriptor (unit, or precision/scale) that lives on VectorOwner, not on
    // the physical DrakenVector. Result type/logical_type below are taken from
    // parts[0] only; without this check a part missing its descriptor (or
    // disagreeing with the others) is silently accepted as long as parts[0]
    // happens to be a well-formed one, and the defect only resurfaces much
    // later as an opaque "missing logical-type descriptor" error deep in the
    // writer. Fail here, at the point of concat, instead.
    if (type == DRAKEN_TIMESTAMP64 || type == DRAKEN_DECIMAL || type == DRAKEN_DECIMAL128) {
        for (const VectorOwner* p : parts)
            if (!p->logical_type)
                throw std::invalid_argument(
                    "concat: TIMESTAMP/DECIMAL part missing logical-type descriptor" + where);
        if (type == DRAKEN_TIMESTAMP64) {
            for (const VectorOwner* p : parts)
                if (p->logical_type->unit != lt->unit ||
                    p->logical_type->offset_minutes != lt->offset_minutes)
                    throw std::invalid_argument(
                        "concat: TIMESTAMP parts have mismatched unit/offset_minutes" + where);
        } else {
            for (const VectorOwner* p : parts)
                if (p->logical_type->precision != lt->precision ||
                    p->logical_type->scale != lt->scale)
                    throw std::invalid_argument(
                        "concat: DECIMAL parts have mismatched precision/scale" + where);
        }
    }

    VectorOwner result = [&]() -> VectorOwner {
        // VARIANT shares VARCHAR's German-string arena storage exactly (see the
        // is_varchar_family(...) || type == DRAKEN_VARIANT precedent at this file's
        // max_display_width binding) -- concat_string is generic over that storage
        // and only needs `type` to propagate correctly to the result, which it
        // already does. Not routing VARIANT here isn't a deliberate exclusion (unlike
        // VARIANT's CAST/comparison/GROUP-BY-key blocks elsewhere): concatenation is
        // a valid, meaningful operation on VARIANT, just a missed case.
        if (type == DRAKEN_VARCHAR || type == DRAKEN_NVARCHAR || type == DRAKEN_VARBINARY
            || type == DRAKEN_VARIANT)
            return concat_string(parts, type);
        if (type == DRAKEN_BOOL)
            return concat_bool(parts);
        if (type == DRAKEN_ARRAY)
            return concat_array(parts);
        const size_t itemsize = concat_fixed_itemsize(type, lt);
        if (itemsize == 0u)
            throw std::invalid_argument("concat: unsupported type");
        return concat_fixed(parts, itemsize, type, lt);
    }();
    // Concatenation is NOT provably row-order-preserving from index shape alone
    // the way slice/mask/identity-take are: whether the result stays sorted
    // depends on whether part[i]'s last value precedes part[i+1]'s first value,
    // a real value comparison this call site does not make. Every builder above
    // already returns flags==0 by fresh construction, but clear explicitly here
    // — the ONE place every concat path funnels through — so that invariant is a
    // stated decision, not an accident of "nothing happens to set it today".
    result.vec.flags &= static_cast<uint8_t>(~(DRAKEN_ROW_SORTED | DRAKEN_ROW_SORTED_DESC));
    return result;
}

}  // namespace draken::owner_ops

using namespace draken::owner_ops;

// draken_vecresult_child_owner_new_c — see core/draken_capi.h. Delegates to the SAME
// vecresult_to_owner used by draken_vector_own, so a child gets identical
// TIMESTAMP64/DECIMAL descriptor handling and recursive child adoption — just
// without the Python-wrapping step.
extern "C" VectorOwner* draken_vecresult_child_owner_new_c(VecResult res) {
    return new VectorOwner(vecresult_to_owner(res));
}

extern "C" void draken_vecresult_discard_c(VecResult* res) {
    if (res == nullptr) return;
    { VectorOwner tmp = vecresult_to_owner(*res); }   // RAII frees data/validity/selection/child
    delete res;
}

// draken_hash_rows — each logical row's Vector.hash_shaped() value, through the
// SAME hash_shaped_impl, into out[0..v->vec.length). For native statistics that
// must agree with what the binding computes (the KMV sketches a manifest
// stores). Pure C++, GIL-free. Returns 0, or -1 with the reason in `error`
// (hash_shaped refuses DRAKEN_ARRAY; a VECTOR needs its logical type).
extern "C" int draken_hash_rows(const VectorOwner* v, uint64_t* out, char* error, size_t error_len) {
    try {
        const VectorOwner hashed = hash_shaped_impl(*v);
        const uint64_t* data = static_cast<const uint64_t*>(hashed.vec.data);
        for (uint32_t i = 0; i < hashed.vec.length; ++i) out[i] = data[hashed.vec.selection[i]];
        return 0;
    } catch (const std::exception& e) {
        std::snprintf(error, error_len, "%s", e.what());
        return -1;
    }
}

// draken_hash_view_rows — see core/draken_capi.h. The same draken_hash_shaped
// hash_shaped_impl uses for every type it routes through the ops table, so a row's
// value here equals the one a single-column cxx_hash produces for it (the E37
// carried-seed path there is byte-identical by construction).
extern "C" int draken_hash_view_rows(const DrakenVector* v, uint64_t* out) {
    const DrakenType t = v->type;
    if (t == DRAKEN_ARRAY || t == DRAKEN_NULL || t == DRAKEN_VECTOR_FP16 ||
        t == DRAKEN_DECIMAL128)
        return -1;
    try {
        const VectorOwner hashed = vecresult_to_owner(draken_hash_shaped(*v));
        const uint32_t n = hashed.vec.length;
        if (n > 0u && hashed.vec.data == nullptr) return -1;
        const uint64_t* data = static_cast<const uint64_t*>(hashed.vec.data);
        const uint32_t* sel = hashed.vec.selection;   // never NULL (§11)
        for (uint32_t i = 0; i < n; ++i) out[i] = data[sel[i]];
        return 0;
    } catch (const std::exception&) {
        return -1;
    }
}

namespace draken::morsel_ops {

// S0: gather all columns of a CxxMorsel at the given row indices (nogil; reuses
// vector_take_impl — VectorOwner in/out, no PyObject). Returns a new CxxMorsel.
CxxMorsel cxx_take(const CxxMorsel& m, const int32_t* idx, uint32_t n) {
    CxxMorsel out;
    out.names = m.names;
    if (m.columns.empty()) { out.zero_col_rows = n; return out; }
    out.columns.reserve(m.columns.size());
    for (const CxxColumn& col : m.columns) {
        CxxColumn nc;
        nc.own  = std::make_shared<VectorOwner>(vector_take_impl(*col.own, idx, n));
        nc.view = nc.own->vec;
        out.columns.push_back(std::move(nc));
    }
    return out;
}

// CROSS JOIN UNNEST (nogil). Expand ARRAY column `array_idx` into one output row
// per element: every parent row is repeated by its array length and gains the
// flattened element under `target_name`.
//
// ─── THE UNNEST ROW-COUNT RULE — DRAKEN OWNS IT, THIS IS THE STATEMENT ───────
// A parent row contributes exactly as many output rows as its array has
// elements. A NULL array and an empty array both have zero elements, so both
// contribute ZERO output rows — the parent row does not survive the unnest.
// That is INNER semantics: unnest is a fan-out keyed on element count, and a
// count of zero is not a special case to be rescued with a NULL-padded row.
// An OUTER variant (parent survives with a NULL element) is a DIFFERENT
// operator and does not exist here; do not smuggle one in behind a flag.
//
// This is draken's rule to state because draken is where the expansion happens
// and draken must be correct without opteryx. Callers restate it only by
// reference — see src/cpp/engine/native_unnest.hpp and the compiler's
// _compile_unnest. If this paragraph and a caller disagree, this one is right
// and the caller is stale.
// ─────────────────────────────────────────────────────────────────────────────
//
// All parent
// columns (INCLUDING the source ARRAY, which downstream may still reference) are
// replicated via cxx_take; the flattened element column is built by take_child
// over the owner's child subtree. A parent row's array span is read through the
// uniform DrakenVector access (`offsets[selection[i]]`, validity keyed on the
// LOGICAL row) so it is correct for dense/constant/dict array shapes alike.
//
// When the expansion is empty (every row null/empty) the result carries 0 rows;
// the caller drops such a morsel (no output), so the placeholder NULL-typed
// target is never observed downstream. Caller owns the result (cxx_morsel_delete).
//
// `drop_source`: when true the consumed source ARRAY column is REPLACED in place by
// the flattened target (nothing above the unnest reads the raw array — and a
// replicated ARRAY cannot pass a downstream gather_rows join/sort). When false the
// target is APPENDED and the raw array survives, which `SELECT *` needs.
//
// `child_mask`: optional, one byte per LOGICAL child position (0 = drop the
// element, non-zero = keep). NULL applies no filter, which is the shape every
// caller had before pushed filters existed. This is a pushed WHERE on the
// unnested column, and it is deliberately a MASK rather than a predicate: draken
// stays predicate-agnostic, and the caller evaluates whatever it likes with
// whatever kernels it likes (opteryx runs the same compiled bytecode the
// standalone Filter would have run, so folding cannot change an answer).
//
// The mask is applied in pass 1, which is the entire point — a dropped element
// never enters `child_idx` or `parent_idx`, so it is never flattened by
// take_child and its parent row is never replicated for it. Filtering AFTER the
// expansion cannot recover that: the copies are already built. Because
// row-count semantics are element-count semantics (above), an element masked off
// is indistinguishable from an element that was never in the array, and a parent
// row whose every element is masked off contributes zero rows — the same INNER
// rule a NULL or empty array already follows.
static CxxMorsel cxx_unnest(const CxxMorsel& m, uint32_t array_idx,
                            const std::string& target_name, bool drop_source,
                            const uint8_t* child_mask = nullptr) {
    const CxxColumn& arrcol = m.columns[array_idx];
    const DrakenVector& av = arrcol.view;
    const int32_t* offsets = static_cast<const int32_t*>(av.data);
    const uint32_t nrows = av.length;

    // Pass 1: parent logical-row index (with repeats) + flat child index array.
    std::vector<int32_t> parent_idx;
    std::vector<int32_t> child_idx;
    for (uint32_t i = 0u; i < nrows; ++i) {
        if (!row_is_valid(av, i)) continue;              // null array row → no rows
        const uint32_t sel_i = av.selection[i];
        const int32_t start = offsets[sel_i];
        const int32_t end   = offsets[sel_i + 1u];
        for (int32_t j = start; j < end; ++j) {
            // Pushed WHERE on the unnested column: skip the element BEFORE it is
            // recorded, so neither it nor a copy of its parent row is ever built.
            if (child_mask != nullptr && child_mask[j] == 0u) continue;
            parent_idx.push_back(static_cast<int32_t>(i));
            child_idx.push_back(j);
        }
    }
    const uint32_t out_n = static_cast<uint32_t>(parent_idx.size());

    // Flatten the element column into the unnest target BEFORE replicating parents:
    // take_child reads the ORIGINAL child owner (child_idx are physical child
    // positions), independent of the parent gather.
    CxxColumn tc;
    if (out_n > 0u && arrcol.own && arrcol.own->child_owner) {
        tc.own = std::make_shared<VectorOwner>(take_child(*arrcol.own->child_owner, child_idx));
    } else {
        // No elements anywhere → empty target (morsel is dropped by the caller).
        tc.own = std::make_shared<VectorOwner>(make_null_vector(out_n));
    }
    tc.view = tc.own->vec;

    // Replicate the parent columns (ARRAY-aware) by the expanded parent index, then
    // either replace the consumed source array in place or append alongside it. The
    // compiler's _compile_unnest tracks the identical column layout either way.
    //
    // UNDER drop_source THE SOURCE ARRAY IS NEVER REPLICATED. It used to go through
    // the take with everything else and be overwritten on the very next line, which
    // made the operator QUADRATIC in the array length: a parent row holding an
    // N-element array expands to out_n == N rows, and replicating the array column
    // to N rows materialises N copies of the N elements — N² elements built and
    // immediately discarded. Measured on a 635K-block CIDR_AGG result that is a
    // 35 GB peak RSS and a SIGKILL where the un-unnested query needs 319 MB.
    // Skipping the column is not an optimisation of the old path; it is the same
    // answer with the discarded work never done — `tc` lands in exactly the slot
    // the overwrite used to fill, in the same position, under the same name.
    CxxMorsel out;
    out.names = m.names;
    out.columns.reserve(m.columns.size() + (drop_source ? 0u : 1u));
    for (uint32_t ci = 0u; ci < static_cast<uint32_t>(m.columns.size()); ++ci) {
        if (drop_source && ci == array_idx) {
            out.columns.push_back(std::move(tc));   // consumed source: target in place
            continue;
        }
        CxxColumn nc;
        nc.own  = std::make_shared<VectorOwner>(
            vector_take_impl(*m.columns[ci].own, parent_idx.data(), out_n));
        nc.view = nc.own->vec;
        out.columns.push_back(std::move(nc));
    }
    // A zero-column parent cannot reach here (the operator rejects an out-of-range
    // array_idx first), so `columns` is never empty and num_rows() reads a real
    // column — but keep parity with cxx_take's row-count carry regardless.
    if (out.columns.empty()) out.zero_col_rows = out_n;
    // `names` is decorative mid-pipeline: the native engine addresses columns
    // POSITIONALLY and several producers leave the vector empty (the join2 probe
    // builds its output by pushing columns only; the sink stamps final_names). It
    // is copied from the input, so it can arrive short of — or empty against — the
    // column list. Restore the one-name-per-column invariant cxx_morsel.h declares
    // BEFORE indexing it, or `names[array_idx]` writes off the end of an empty
    // vector.
    if (out.names.size() != out.columns.size()) out.names.resize(out.columns.size());
    if (drop_source) {
        out.names[array_idx] = target_name;
    } else {
        out.columns.push_back(std::move(tc));
        out.names.push_back(target_name);
    }
    return out;
}

// CROSS JOIN UNNEST over a LITERAL array (nogil). `vals` is a plan-constant
// one-column morsel holding the literal's elements. Every parent row is repeated
// `k = vals.num_rows()` times and the literal is tiled across them, so the output
// is the cartesian product parent x literal — the semantics of
// `T CROSS JOIN UNNEST((a,b,c)) AS x`. Unlike the column form there is no source
// ARRAY column to consume, so the target column is APPENDED. A zero-length literal
// yields 0 rows (caller drops the morsel).
static CxxMorsel cxx_unnest_literal(const CxxMorsel& m, const CxxMorsel& vals,
                                    const std::string& target_name) {
    const uint32_t nrows = m.num_rows();
    const uint32_t k = vals.num_rows();

    std::vector<int32_t> parent_idx;
    std::vector<int32_t> child_idx;
    const size_t total = static_cast<size_t>(nrows) * static_cast<size_t>(k);
    parent_idx.reserve(total);
    child_idx.reserve(total);
    for (uint32_t i = 0u; i < nrows; ++i) {
        for (uint32_t j = 0u; j < k; ++j) {
            parent_idx.push_back(static_cast<int32_t>(i));
            child_idx.push_back(static_cast<int32_t>(j));
        }
    }
    const uint32_t out_n = static_cast<uint32_t>(total);

    CxxMorsel out   = cxx_take(m,    parent_idx.data(), out_n);
    CxxMorsel tiled = cxx_take(vals, child_idx.data(),  out_n);
    // Same invariant repair as cxx_unnest: `names` is decorative mid-pipeline and
    // producers (the join2 probe) leave it empty, so appending the target to an
    // unsized vector would leave one name against N+1 columns.
    if (out.names.size() != out.columns.size()) out.names.resize(out.columns.size());
    out.columns.push_back(std::move(tiled.columns[0]));
    out.names.push_back(target_name);
    return out;
}

// WP-07: cast ONE key column of a CxxMorsel to FLOAT64 (target==0) or INT64
// (target==1) via the phase-9c native cast dispatch kernels (nogil, no PyObject).
// Returns a NEW heap CxxMorsel sharing every other column's owner (shared_ptr
// copy — no data copy), with columns[col_idx] replaced by the cast result. This
// mirrors `_apply_join_key_casts`, which replaces the key column in-morsel so the
// cast value flows to BOTH the join-key hash AND the emitted output. Returns
// nullptr on a cast error (the kernel's VecResult data==nullptr sentinel) so the
// caller surfaces it via ErrCtx; nullptr too if col_idx is out of range.
static CxxMorsel* cxx_cast_column(const CxxMorsel& m, uint32_t col_idx, int target) {
    if (col_idx >= m.columns.size()) return nullptr;
    VecResult r = (target == 0)
        ? draken_cast_to_float64(nullptr, &m.columns[col_idx].view)
        : draken_cast_to_int64(nullptr, &m.columns[col_idx].view);
    if (r.data == nullptr) return nullptr;  // cast-error sentinel
    CxxMorsel* out = new CxxMorsel();
    out->names = m.names;
    out->state = m.state;
    out->zero_col_rows = m.zero_col_rows;
    out->columns.reserve(m.columns.size());
    for (uint32_t i = 0; i < static_cast<uint32_t>(m.columns.size()); ++i) {
        if (i == col_idx) {
            CxxColumn nc;
            nc.own  = std::make_shared<VectorOwner>(vecresult_to_owner(r));
            nc.view = nc.own->vec;
            out->columns.push_back(std::move(nc));
        } else {
            out->columns.push_back(m.columns[i]);  // shares owner, no copy
        }
    }
    return out;
}

// S0: slice a row window from all columns (nogil; reuses vector_slice_impl).
CxxMorsel cxx_slice(const CxxMorsel& m, uint32_t start, uint32_t length) {
    CxxMorsel out;
    out.names = m.names;
    if (m.columns.empty()) { out.zero_col_rows = length; return out; }
    out.columns.reserve(m.columns.size());
    for (const CxxColumn& col : m.columns) {
        CxxColumn nc;
        nc.own  = std::make_shared<VectorOwner>(vector_slice_impl(*col.own, start, length));
        nc.view = nc.own->vec;
        out.columns.push_back(std::move(nc));
    }
    return out;
}

// LAZY FILTER (PoC): carry the selection forward instead of gathering the payload.
//
// The survivor list composes with the column's own selection — codes[j] =
// selection[idx[j]] — and the result BORROWS the source payload, kept alive by
// VectorOwner::data_source, exactly the shape native_join2.hpp's emit_build_dict
// already hands every downstream operator. Per column the filter now writes 4
// bytes/row of codes (+1 bit/row of validity when the source has nulls) instead of
// the value itself, and for strings no slot/arena copy at all.
//
// data_length stays the SOURCE's, so a filtered dense column has data_length >
// length: none of the four shape predicates holds and every reader takes the
// uniform data[selection[i]] path (§11). Flags: the payload is untouched, so a
// sorted dictionary stays sorted; survivors keep their order, so ROW_SORTED carries.
// DICT_CODES_DENSE does not (filtered-out values are now dead entries).
//
// Returns false for a type that cannot be expressed this way (bool's bit-packed
// payload, ARRAY's offsets + child, FP16's descriptor-width rows, NULL) — the
// caller gathers those as before.
static bool lazy_select_column(const CxxColumn& col, const int32_t* idx, uint32_t n,
                               CxxColumn& out) {
    const VectorOwner& src = *col.own;
    const DrakenVector& sv = src.vec;
    if (draken_type_fixed_itemsize(sv.type) == 0u && !draken_type_is_string_storage(sv.type))
        return false;

    uint32_t* codes = static_cast<uint32_t*>(
        draken_malloc((n > 0u ? static_cast<size_t>(n) : 1u) * sizeof(uint32_t)));
    if (codes == nullptr) throw std::bad_alloc();
    OwnedBuffer<void> codes_buf(codes);
    const uint32_t* ssel = sv.selection;
    for (uint32_t j = 0; j < n; ++j) codes[j] = ssel[idx[j]];

    // Validity is per LOGICAL row, so it is the one thing that must be re-projected.
    // Padded to whole 8-byte words like every other producer (word-wise readers).
    OwnedBuffer<uint8_t> validity_buf;
    uint8_t* vbits = nullptr;
    if (sv.validity != nullptr) {
        const size_t bm = (static_cast<size_t>(n) + 7u) / 8u;
        const size_t padded = std::max<size_t>(8u, (bm + 7u) & ~static_cast<size_t>(7u));
        vbits = static_cast<uint8_t*>(draken_malloc(padded));
        if (vbits == nullptr) throw std::bad_alloc();
        std::memset(vbits, 0, padded);
        bool any_null = false;
        for (uint32_t j = 0; j < n; ++j) {
            if (row_is_valid(sv, static_cast<uint32_t>(idx[j])))
                vbits[j >> 3] |= static_cast<uint8_t>(1u << (j & 7u));
            else
                any_null = true;
        }
        if (any_null) {
            validity_buf.reset(vbits);
        } else {
            draken_free(vbits);
            vbits = nullptr;
        }
    }

    DrakenVector v;
    v.data        = sv.data;            // BORROWED — see data_source below
    v.selection   = codes;
    v.data_length = sv.data_length;
    v.length      = n;
    v.validity    = vbits;
    v.type        = sv.type;
    v.flags       = static_cast<uint8_t>(sv.flags & (DRAKEN_DICT_KEYS_SORTED |
                                                     DRAKEN_ROW_SORTED |
                                                     DRAKEN_ROW_SORTED_DESC));
    out.own = std::make_shared<VectorOwner>(v, OwnedBuffer<void>(nullptr),
                                            std::move(validity_buf), std::move(codes_buf));
    out.own->logical_type = src.logical_type;
    // Keep the ROOT payload owner alive, not the intermediate view: a column that
    // is itself borrowed (an earlier filter, a join build dict) points at its own
    // data_source, so chained filters never chain owners.
    out.own->data_source = src.data_source ? src.data_source : col.own;
    out.view = out.own->vec;
    return true;
}

// S1: filter every column by a DRAKEN_BOOL mask (keep rows valid AND true).
// Derives the surviving-row indices ONCE, then emits each column as a lazy
// selection over its source (lazy_select_column), gathering only the types that
// cannot be borrowed. A mask that keeps every row shares the columns unchanged.
// nogil — no PyObject, shared-owner result. Zero-column morsels carry the
// surviving row count (== mask count_true), which matches the PyObject
// filter_mask path.
CxxMorsel cxx_mask(const CxxMorsel& m, const DrakenVector& mask) {
    CxxMorsel out;
    out.names = m.names;
    std::vector<int32_t> idx_vec = mask_indices(mask);
    const uint32_t n = static_cast<uint32_t>(idx_vec.size());
    if (m.columns.empty()) { out.zero_col_rows = n; return out; }
    out.columns.reserve(m.columns.size());
    const bool keeps_all = n == m.columns[0].own->vec.length;
    for (const CxxColumn& col : m.columns) {
        if (keeps_all) { out.columns.push_back(col); continue; }
        CxxColumn nc;
        if (lazy_select_column(col, idx_vec.data(), n, nc)) {
            out.columns.push_back(std::move(nc));
            continue;
        }
        nc.own  = std::make_shared<VectorOwner>(vector_take_impl(*col.own, idx_vec.data(), n));
        // mask_indices() is strictly increasing (a filter never reorders
        // survivors) — carry ROW_SORTED through, same reasoning as
        // vector_slice_impl/vector_mask_impl above.
        if (col.own->vec.flags & DRAKEN_ROW_SORTED)
            nc.own->vec.flags |= (col.own->vec.flags &
                                  (DRAKEN_ROW_SORTED | DRAKEN_ROW_SORTED_DESC));
        nc.view = nc.own->vec;
        out.columns.push_back(std::move(nc));
    }
    return out;
}

// Clone a scalar literal's single value into a freshly OWNED constant vector of
// `length` rows.
//
// A const-broadcast column must own its value like every other column: the morsel
// owns its vectors and the vectors own their memory. The predicate program's
// literal buffers do not outlive the kernel call (see ExprFilterFn's out-param
// contract in src/cpp/engine/native_expression.hpp), so a column that merely
// POINTED at `scalar->data` dangled as soon as the stream advanced — reading a
// filtered morsel after the next pull segfaulted, for any equality predicate
// (`WHERE name = 'Earth'`). It went unnoticed because the cursor sliced every
// morsel before buffering it, and slicing copies.
//
// Returns false when the value cannot be cloned here — a null-carrying literal
// (the broadcast contract is a never-null literal, and a 1-row validity bitmap
// has no meaning spread over n rows) or a type with no flat width. The caller
// then gathers that column the ordinary way: always correct, only slower.
static bool clone_scalar_constant(const DrakenVector& scalar, uint32_t length,
                                  std::shared_ptr<VectorOwner>& out) {
    if (scalar.validity != nullptr || scalar.data == nullptr) return false;
    const uint32_t src_idx = scalar.selection[0];   // selection is never NULL

    if (draken_type_is_string_storage(scalar.type)) {
        const DrakenStringArena* src_sa =
            static_cast<const DrakenStringArena*>(scalar.data);
        if (src_sa->slots == nullptr) return false;
        const DrakenStringSlot* src_slot = &src_sa->slots[src_idx];
        const bool inln = str_is_inline(src_slot) != 0;
        if (!inln && src_slot->ext.arena_offset == STR_ELIDED_PAYLOAD_OFFSET) return false;
        const size_t arena_ext = inln ? 0u : static_cast<size_t>(src_slot->ext.length);
        // Same single-block layout make_string_constant builds:
        // [DrakenStringArena | DrakenStringSlot[1] | payload]
        constexpr size_t kSlotAlign = alignof(DrakenStringSlot);
        const size_t struct_end =
            (sizeof(DrakenStringArena) + kSlotAlign - 1u) & ~(kSlotAlign - 1u);
        const size_t arena_start = struct_end + sizeof(DrakenStringSlot);
        const size_t total = arena_start + arena_ext;
        uint8_t* block = static_cast<uint8_t*>(draken_malloc(total));
        if (block == nullptr) return false;
        std::memset(block, 0, total);
        OwnedBuffer<void> data_buf(block);
        DrakenStringArena* sa   = reinterpret_cast<DrakenStringArena*>(block);
        DrakenStringSlot*  slot = reinterpret_cast<DrakenStringSlot*>(block + struct_end);
        uint8_t*           arena = (arena_ext > 0u) ? (block + arena_start) : nullptr;
        sa->slots           = slot;
        sa->arena           = arena;
        sa->length          = 1u;
        sa->arena_used      = arena_ext;
        sa->arena_cap       = arena_ext;
        sa->null_bitmap     = nullptr;
        sa->owns_buffers    = 0;
        sa->payloads_elided = 0;
        sa->type            = scalar.type;
        if (arena_ext > 0u) {
            if (src_sa->arena == nullptr) return false;
            std::memcpy(arena, src_sa->arena + src_slot->ext.arena_offset, arena_ext);
        }
        // Verbatim slot copy, rebased to offset 0 (our arena holds this one value).
        str_clone_with_offset(slot, src_slot, 0u);
        DrakenVector v = draken_vector_from_constant(sa, length, scalar.type, nullptr);
        out = std::make_shared<VectorOwner>(v, std::move(data_buf),
                                            OwnedBuffer<uint8_t>(nullptr));
        return true;
    }

    if (scalar.type == DRAKEN_BOOL) {
        // Bit-packed: the single value is one bit; the clone holds it at bit 0.
        uint8_t* b = static_cast<uint8_t*>(draken_malloc(1u));
        if (b == nullptr) return false;
        const uint8_t* src = static_cast<const uint8_t*>(scalar.data);
        b[0] = static_cast<uint8_t>((src[src_idx >> 3] >> (src_idx & 7u)) & 1u);
        DrakenVector v = draken_vector_from_constant(b, length, scalar.type, nullptr);
        out = std::make_shared<VectorOwner>(v, OwnedBuffer<void>(b),
                                            OwnedBuffer<uint8_t>(nullptr));
        return true;
    }

    const size_t width = draken_type_fixed_itemsize(scalar.type);
    if (width == 0u) return false;   // array/fp16/null — gather instead
    uint8_t* buf = static_cast<uint8_t*>(draken_malloc(width));
    if (buf == nullptr) return false;
    std::memcpy(buf, static_cast<const uint8_t*>(scalar.data) +
                     static_cast<size_t>(src_idx) * width, width);
    DrakenVector v = draken_vector_from_constant(buf, length, scalar.type, nullptr);
    out = std::make_shared<VectorOwner>(v, OwnedBuffer<void>(buf),
                                        OwnedBuffer<uint8_t>(nullptr));
    return true;
}

// S1 twin: like cxx_mask, but columns listed in const_col_idx are known (by the
// caller's static analysis of the predicate, e.g. `WHERE col = 7`) to be a single
// literal value on every surviving row. Those columns are broadcast in O(1) from a
// pre-resolved scalar DrakenVector* (data_length == 1, validity == nullptr — a
// never-null literal) instead of being gathered via vector_take_impl and then
// thrown away. The scalar's ONE value is CLONED into the output column's own
// buffer (clone_scalar_constant) — the caller's literal is not kept alive by the
// result, and a column that cannot be cloned falls back to the gather path.
static CxxMorsel cxx_mask_with_consts(const CxxMorsel& m, const DrakenVector& mask,
                                       const int32_t* const_col_idx,
                                       const DrakenVector* const* const_scalar_dv,
                                       uint32_t n_consts) {
    CxxMorsel out;
    out.names = m.names;
    std::vector<int32_t> idx_vec = mask_indices(mask);
    const uint32_t n = static_cast<uint32_t>(idx_vec.size());
    if (m.columns.empty()) { out.zero_col_rows = n; return out; }
    out.columns.reserve(m.columns.size());
    for (uint32_t ci = 0; ci < static_cast<uint32_t>(m.columns.size()); ++ci) {
        const DrakenVector* scalar = nullptr;
        for (uint32_t k = 0; k < n_consts; ++k) {
            if (static_cast<uint32_t>(const_col_idx[k]) == ci) { scalar = const_scalar_dv[k]; break; }
        }
        CxxColumn nc;
        std::shared_ptr<VectorOwner> cloned;
        if (scalar != nullptr && clone_scalar_constant(*scalar, n, cloned)) {
            nc.own = std::move(cloned);
        } else if (lazy_select_column(m.columns[ci], idx_vec.data(), n, nc)) {
            out.columns.push_back(std::move(nc));
            continue;
        } else {
            nc.own = std::make_shared<VectorOwner>(
                vector_take_impl(*m.columns[ci].own, idx_vec.data(), n));
            // mask_indices() is strictly increasing — see cxx_mask above. Not
            // applicable to the const-broadcast branch (that column isn't
            // gathered from source order at all).
            if (m.columns[ci].own->vec.flags & DRAKEN_ROW_SORTED)
                nc.own->vec.flags |= (m.columns[ci].own->vec.flags &
                                      (DRAKEN_ROW_SORTED | DRAKEN_ROW_SORTED_DESC));
        }
        nc.view = nc.own->vec;
        out.columns.push_back(std::move(nc));
    }
    return out;
}

// Rebuild every column of `m` as a fresh, plain-C++-owned VectorOwner (ordinary
// `delete`, never nanobind's `py_deleter`) via an identity take — the same
// vector_take_impl kernel cxx_mask uses, with idx[i]=i instead of a filtered
// mask. Exists solely to strip Python-object ownership from a morsel about to
// cross into a nogil-driven engine Source: cxx_from_vectors_list (below) wraps
// a fresh shared_ptr<VectorOwner> around a Python-owned buffer via nb::cast,
// and nanobind's shared_ptr caster attaches a py_deleter that does
// `gil_scoped_acquire; Py_DECREF` on last-ref-drop — on free-threaded builds
// gil_scoped_acquire attaches but does NOT serialize, so that decref can race a
// concurrent Python-side read on another thread (the StreamingScanSource
// trampoline's production SIGSEGV). Calling this once, right after a pulled
// morsel is assembled and before it is handed to the C++ Source, makes the
// morsel's lifetime pure-C++ regardless of how it was built (single-pass,
// LATMAT/two-pass, or the empty-manifest fallback all funnel through the same
// call site — see _scan_pull_run_inner in opteryx/operators/_operators.pyx).
static CxxMorsel cxx_morsel_materialize_native(const CxxMorsel& m) {
    CxxMorsel out;
    out.names = m.names;
    out.state = m.state;
    if (m.columns.empty()) { out.zero_col_rows = m.zero_col_rows; return out; }
    const uint32_t n = m.num_rows();
    std::vector<int32_t> idx_vec(n);
    for (uint32_t i = 0; i < n; ++i) idx_vec[i] = static_cast<int32_t>(i);
    out.columns.reserve(m.columns.size());
    for (const CxxColumn& col : m.columns) {
        CxxColumn nc;
        nc.own  = std::make_shared<VectorOwner>(vector_take_impl(*col.own, idx_vec.data(), n));
        // idx_vec is the identity permutation (i -> i) — this is ownership-only
        // reshuffling, not a reorder, so a row-sorted source stays row-sorted.
        // Without this, a morsel pulled through the older Python-trampoline scan
        // path (_scan_pull_run_inner in _operators.pyx, which always calls this
        // before the morsel crosses into the C++ engine) would silently lose the
        // flag even when the native scan producer set it.
        if (col.own->vec.flags & DRAKEN_ROW_SORTED)
            nc.own->vec.flags |= (col.own->vec.flags &
                                  (DRAKEN_ROW_SORTED | DRAKEN_ROW_SORTED_DESC));
        nc.view = nc.own->vec;
        out.columns.push_back(std::move(nc));
    }
    return out;
}

// Keying hash over the group-key columns of a CxxMorsel → a 1-column CxxMorsel
// holding the INT64 hash vector. Mirrors Morsel.hash_keys EXACTLY: single key →
// shape-preserving (dict→dict) via hash_shaped_impl; multi key → dense mix
// (draken_hash per column + simd_mix_hash into a zeroed buffer). The 1-column
// wrapper lets the engine read columns[0].view and free via cxx_morsel_delete.
// GIL-free. Group keys are never DRAKEN_ARRAY (the binder rejects them).
CxxMorsel cxx_hash(const CxxMorsel& m, const int32_t* col_idxs, uint32_t n_cols) {
    std::shared_ptr<VectorOwner> sp;
    if (n_cols == 1) {
        sp = std::make_shared<VectorOwner>(hash_shaped_impl(*m.columns[col_idxs[0]].own));
    } else {
        const uint32_t n = m.num_rows();
        uint64_t* buf = static_cast<uint64_t*>(
            draken_malloc((n > 0u ? n : 1u) * sizeof(uint64_t)));
        if (!buf) throw std::bad_alloc();
        OwnedBuffer<uint64_t> buf_owned(buf);
        std::memset(buf, 0, static_cast<size_t>(n) * sizeof(uint64_t));  // zeroed: required by simd_mix_hash
        if (n > 0u) {
            uint64_t* tmp = static_cast<uint64_t*>(draken_malloc(n * sizeof(uint64_t)));
            if (!tmp) throw std::bad_alloc();
            OwnedBuffer<uint64_t> tmp_owned(tmp);
            std::vector<const DrakenVector*> views(n_cols);
            for (uint32_t c = 0u; c < n_cols; ++c) views[c] = &m.columns[col_idxs[c]].view;
            for (uint32_t c = 0u; c < n_cols; ++c) {
                const CxxColumn& kc = m.columns[col_idxs[c]];
                draken_hash(kc.view, tmp, n);
                if (c + 1u == n_cols) draken_fold_null_mask(views.data(), n_cols, tmp, n);
                simd_mix_hash(buf, tmp, static_cast<size_t>(n));
            }
        }
        VecResult r;
        r.data = buf_owned.release();
        r.validity = nullptr;
        r.selection = draken_identity_sel(n);
        r.owns_selection = false;
        r.data_length = n;
        r.length = n;
        r.type = DRAKEN_INT64;
        r.flags = static_cast<uint8_t>(DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION);
        sp = std::make_shared<VectorOwner>(vecresult_to_owner(r));
    }
    CxxMorsel out;
    out.columns.push_back(CxxColumn{sp->vec, sp});
    out.names.push_back(std::string("$keyhash"));
    return out;
}

// Row-routing scatter — partition a morsel into W disjoint sub-morsels by
// hash(group-key) % W. Reuses cxx_hash (the SAME keying hash, so every
// occurrence of a key routes to one bin ⇒ the bins share no keys ⇒ a parallel
// grouped aggregate finalises by concatenation, never a merge) and cxx_take (so
// every column type, strings included, is materialised by the one tested take
// path). The only routing-specific work is the single bucketing pass. GIL-free.
// Group keys are never DRAKEN_ARRAY (the binder rejects them), same as cxx_hash.
//
// Uniform access only (§11): the routing key is read as h[selection[i]] with no
// shape discrimination — a dict-shaped single-key hash routes correctly because
// the read goes through `selection`, never the raw data array.
std::vector<CxxMorsel> cxx_scatter(
        const CxxMorsel& m, const int32_t* col_idxs, uint32_t n_cols, uint32_t W) {
    if (W == 0u) throw std::invalid_argument("cxx_scatter: W must be >= 1");
    if (n_cols == 0u) throw std::invalid_argument("cxx_scatter: no key columns");
    const uint32_t n = m.num_rows();
    std::vector<std::vector<int32_t>> bins(W);
    if (n > 0u) {
        CxxMorsel hashm = cxx_hash(m, col_idxs, n_cols);   // 1-col INT64 hash vector
        const DrakenVector& hv = hashm.columns[0].view;
        const uint64_t* h = static_cast<const uint64_t*>(hv.data);
        const uint32_t* sel = hv.selection;                // never NULL (§11)
        for (uint32_t i = 0u; i < n; ++i)
            bins[h[sel[i]] % W].push_back(static_cast<int32_t>(i));
    }
    std::vector<CxxMorsel> out;
    out.reserve(W);
    for (uint32_t b = 0u; b < W; ++b) {
        const uint32_t bn = static_cast<uint32_t>(bins[b].size());
        out.push_back(cxx_take(m, bn > 0u ? bins[b].data() : nullptr, bn));
    }
    return out;
}
}  // namespace draken::morsel_ops

using namespace draken::morsel_ops;

// ---------------------------------------------------------------------------
// S-B.0(a) — C-ABI transform surface.
//
// Thin `extern "C"` wrappers over the pure-C++ `cxx_*` ops (declared in
// morsels/cxx_morsel_c.h) so the native engine and the Cython operators call them
// at C level (nogil, no PyObject, no nanobind), resolved across the .so boundary
// through the RTLD_GLOBAL load of draken_native. Each returns a heap CxxMorsel
// the caller owns (free via cxx_morsel_delete); the result is move-constructed,
// so the columns' shared_ptrs are shared, not copied.
extern "C" CxxMorsel* cxx_take_c(const CxxMorsel* m, const int32_t* idx, uint32_t n) {
    return new CxxMorsel(cxx_take(*m, idx, n));
}
// CROSS JOIN UNNEST (see cxx_unnest). array_idx is the ARRAY column to expand;
// target_name is the identity (opaque bytes) of the flattened element column
// appended after every replicated parent column. `child_mask` is an optional
// pushed WHERE on the unnested column — one byte per logical child position,
// NULL for no filter. Caller owns the result and must check num_rows(): a 0-row
// result means the batch produced no unnested rows (which a mask that rejects
// everything now also produces, and which the caller already drops).
extern "C" CxxMorsel* cxx_unnest_c(const CxxMorsel* m, uint32_t array_idx,
                                   const char* target_name, uint32_t target_name_len,
                                   int drop_source, const uint8_t* child_mask) {
    return new CxxMorsel(cxx_unnest(*m, array_idx,
                                    std::string(target_name, target_name_len),
                                    drop_source != 0, child_mask));
}
// CROSS JOIN UNNEST over a literal array (see cxx_unnest_literal). `vals` is the
// plan-constant one-column morsel of literal elements. Caller owns the result.
extern "C" CxxMorsel* cxx_unnest_literal_c(const CxxMorsel* m, const CxxMorsel* vals,
                                           const char* target_name, uint32_t target_name_len) {
    if (vals == nullptr || vals->columns.size() != 1u) return nullptr;
    return new CxxMorsel(cxx_unnest_literal(*m, *vals,
                                            std::string(target_name, target_name_len)));
}
extern "C" CxxMorsel* cxx_slice_c(const CxxMorsel* m, uint32_t start, uint32_t length) {
    return new CxxMorsel(cxx_slice(*m, start, length));
}
// WP-07: nogil join-key cast (see cxx_cast_column). target 0=FLOAT64, 1=INT64.
// Returns nullptr on cast error / out-of-range col_idx. Caller owns the result.
extern "C" CxxMorsel* cxx_cast_column_c(const CxxMorsel* m, uint32_t col_idx, int target) {
    return cxx_cast_column(*m, col_idx, target);
}
extern "C" CxxMorsel* cxx_mask_c(const CxxMorsel* m, const DrakenVector* mask) {
    return new CxxMorsel(cxx_mask(*m, *mask));
}
extern "C" CxxMorsel* cxx_mask_with_consts_c(
        const CxxMorsel* m, const DrakenVector* mask,
        const int32_t* const_col_idx, const DrakenVector* const* const_scalar_dv,
        uint32_t n_consts) {
    return new CxxMorsel(cxx_mask_with_consts(*m, *mask, const_col_idx, const_scalar_dv, n_consts));
}
extern "C" CxxMorsel* cxx_morsel_materialize_native_c(const CxxMorsel* m) {
    return new CxxMorsel(cxx_morsel_materialize_native(*m));
}

// A borrowed-arena string column rebuilt with an arena of its own: its K physical
// slots copied, only the bytes they reference copied after them (in slot order),
// the shape carried (kernel_preserve_shape). Throws std::bad_alloc.
static CxxColumn compact_borrowed_arena(const CxxColumn& c) {
    const DrakenVector& v = c.view;
    const auto* sa = static_cast<const DrakenStringArena*>(v.data);
    const uint32_t k = v.data_length;
    size_t total = 0u;
    for (uint32_t j = 0; j < k; ++j)
        if (!str_is_inline(&sa->slots[j])) total += str_length(&sa->slots[j]);
    DrakenStringSlot* slots;
    uint8_t* arena;
    uint8_t* unused;
    uint8_t* block = vecresult_string_block_alloc(k, total, 0, &slots, &arena, &unused);
    if (block == nullptr) throw std::bad_alloc();
    size_t pos = 0u;
    for (uint32_t j = 0; j < k; ++j) {
        slots[j] = sa->slots[j];
        if (str_is_inline(&slots[j])) continue;
        const uint32_t len = str_length(&slots[j]);
        std::memcpy(arena + pos, str_data(&sa->slots[j], sa->arena), len);
        slots[j].ext.arena_offset = static_cast<uint32_t>(pos);
        pos += len;
    }
    VecResult r = vecresult_from_string_block(block, k, total, 0, v.type);
    try {
        kernel_preserve_shape(r, &v);
    } catch (...) {
        draken_free(block);
        throw;
    }
    auto own = std::make_shared<VectorOwner>(vecresult_to_owner(r));
    own->logical_type = c.own->logical_type;
    return CxxColumn{own->vec, own};
}

extern "C" CxxMorsel* cxx_morsel_own_arenas_c(const CxxMorsel* m) {
    try {
        std::unique_ptr<CxxMorsel> out(new CxxMorsel());
        cxx_morsel_shallow_into(*out, *m);
        for (CxxColumn& col : out->columns)
            if (col.own && (col.own->arena_source
                            || (col.own->data_source && col.own->data_source->arena_source)))
                col = compact_borrowed_arena(col);
        return out.release();
    } catch (...) {
        return nullptr;
    }
}
// S-B.2: select/reorder columns by identity name (bytes → ptr+len arrays, since
// identity names are opaque bytes). Pure container op (shares owners, no copy).
extern "C" CxxMorsel* cxx_select_c(const CxxMorsel* m, const char** name_ptrs,
                                   const uint32_t* name_lens, uint32_t n) {
    std::vector<std::string> want;
    want.reserve(n);
    for (uint32_t i = 0; i < n; ++i)
        want.emplace_back(name_ptrs[i], name_lens[i]);
    try {
        return new CxxMorsel(cxx_select(*m, want));
    } catch (const std::invalid_argument&) {
        return nullptr;  // C ABI: a requested name is held by two columns
    }
}
extern "C" void cxx_morsel_delete(CxxMorsel* m) {
    delete m;
}

extern "C" CxxMorsel* cxx_hash_c(const CxxMorsel* m, const int32_t* col_idxs, uint32_t n_cols) {
    return new CxxMorsel(cxx_hash(*m, col_idxs, n_cols));
}

// ---------------------------------------------------------------------------
// E39 128-bit key identity (draken/ops/key_id128.h). The keys live HERE only, so
// every extension that resolves draken_key_id128_keys (RTLD_GLOBAL) shares one set:
// two copies would give one key two ids.
// ---------------------------------------------------------------------------
namespace {

uint64_t key_splitmix(uint64_t& x) {
    uint64_t z = (x += 0x9E3779B97F4A7C15ull);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBull;
    return z ^ (z >> 31);
}

DrakenKeyId128Keys make_key_id128_keys() {
    // Fill a flat array and copy it in: indexing k.k[0] past its two words is UB.
    constexpr size_t nw = sizeof(DrakenKeyId128Keys) / sizeof(uint64_t);
    uint64_t w[nw];
    if (const char* pin = std::getenv("OPTERYX_KEY_SEED")) {
        uint64_t x = std::strtoull(pin, nullptr, 10);
        for (size_t i = 0; i < nw; ++i) w[i] = key_splitmix(x);
    } else {
        std::random_device rd;   // secret per process (E39 §8.9)
        for (size_t i = 0; i < nw; ++i)
            w[i] = (static_cast<uint64_t>(rd()) << 32) ^ static_cast<uint64_t>(rd());
    }
    static_assert(sizeof(w) == sizeof(DrakenKeyId128Keys), "keys are whole words, no padding");
    DrakenKeyId128Keys k;
    std::memcpy(&k, w, sizeof(k));
    return k;
}

using draken::ops::KeyId128;
using draken::ops::KeyId128Ctx;
namespace aes = draken::aes;

inline bool kid_valid(const DrakenVector& v, uint32_t i) {
    return v.validity == nullptr || ((v.validity[i >> 3] >> (i & 7u)) & 1u) != 0u;
}

// Per-thread scratch reused across morsels: grown, never zero-filled.
template <class T>
T* kid_scratch(std::vector<T, draken::TrackedUninitAllocator<T>>& buf, size_t n) {
    if (buf.size() < n) buf.resize(n);
    return buf.data();
}

// One column's string ids per row; `null_id` for NULL rows. False: a long value's
// bytes were never materialized (payloads elided), so it cannot be identified.
// `put(i, id)` stores row i's id: the whole id, or only its `lo` (view_lo).
template <class Put>
bool key_string_ids_put(const KeyId128Ctx& ctx, const DrakenVector& v, KeyId128 null_id,
                        uint32_t n, Put put) {
    const DrakenStringArena* sa = static_cast<const DrakenStringArena*>(v.data);
    if (sa->payloads_elided) return false;
    if (draken_is_compressed(&v)) {   // one id per distinct value, then gather
        thread_local std::vector<KeyId128, draken::TrackedUninitAllocator<KeyId128>> t_dict;
        KeyId128* ids = kid_scratch(t_dict, v.data_length);
        for (uint32_t d = 0; d < v.data_length; ++d) ids[d] = ctx.string_id(&sa->slots[d], sa->arena);
        for (uint32_t i = 0; i < n; ++i) put(i, kid_valid(v, i) ? ids[v.selection[i]] : null_id);
        return true;
    }
    for (uint32_t i = 0; i < n; ++i)
        put(i, kid_valid(v, i) ? ctx.string_id(&sa->slots[v.selection[i]], sa->arena) : null_id);
    return true;
}
bool key_string_ids(const KeyId128Ctx& ctx, const DrakenVector& v, KeyId128 null_id,
                    KeyId128* out, uint32_t n) {
    return key_string_ids_put(ctx, v, null_id, n, [out](uint32_t i, KeyId128 id) { out[i] = id; });
}

// One column of a multi-column key, as the fused build reads it per row: a <= 8-byte
// value is its 64-bit draken_hash with hi = 0 (`h64`; the final mix is a bijection, so
// this is exact and keeps draken_hash's equality across integer widths); a string,
// UUID or DECIMAL128 is a 128-bit component (`wide`). A DECIMAL128 that fits int64
// matches the DECIMAL(<=18) of equal value (hash_decimal128's contract); one that does
// not is {lo, hi ^ sext(lo)}, never hi = 0. A UUID is its two words. A NULL row is
// NULL_ID, read from `validity` (nullptr: no NULL rows).
// shortcut: INTERVAL keeps its 64-bit draken_hash identity (months and micros folded,
// lossy); upgrade when INTERVAL keys need exact identity.
struct KeyColumn {
    const uint64_t* h64 = nullptr;
    const KeyId128* wide = nullptr;
    const DrakenVector* v = nullptr;
    bool all_null = false;
};

bool key_column(const KeyId128Ctx& ctx, const DrakenVector& v, uint32_t n, KeyColumn& kc,
                std::vector<uint64_t, draken::TrackedUninitAllocator<uint64_t>>& h64,
                std::vector<KeyId128, draken::TrackedUninitAllocator<KeyId128>>& wide) {
    kc.v = &v;
    if (v.type == DRAKEN_NULL) { kc.all_null = true; return true; }
    if (draken_is_string_family(v.type)) {
        if (!key_string_ids(ctx, v, ctx.null_id, kid_scratch(wide, n), n)) return false;
        kc.wide = wide.data();
        return true;
    }
    if (v.type == DRAKEN_UUID) {
        const uint64_t* d = static_cast<const uint64_t*>(v.data);
        KeyId128* w = kid_scratch(wide, n);
        for (uint32_t i = 0; i < n; ++i) {
            const uint32_t r = v.selection[i];
            w[i] = KeyId128{d[2 * r], d[2 * r + 1]};
        }
        kc.wide = w;
        return true;
    }
    uint64_t* h = kid_scratch(h64, n);
    draken_hash(v, h, n);
    if (v.type == DRAKEN_DECIMAL128) {
        KeyId128* w = kid_scratch(wide, n);
        const __int128* d = static_cast<const __int128*>(v.data);
        for (uint32_t i = 0; i < n; ++i) {
            const __int128 x = d[v.selection[i]];
            const uint64_t lo = static_cast<uint64_t>(x), hi = static_cast<uint64_t>(x >> 64);
            const uint64_t sext = static_cast<uint64_t>(static_cast<int64_t>(lo) >> 63);
            w[i] = hi != sext ? KeyId128{lo, hi ^ sext} : KeyId128{h[i], 0};
        }
        kc.wide = w;
        return true;
    }
    kc.h64 = h;
    return true;
}

}  // namespace

extern "C" const DrakenKeyId128Keys* draken_key_id128_keys(void) {
    static const DrakenKeyId128Keys keys = make_key_id128_keys();
    return &keys;
}

// Each row's id: out[i] for i < num_rows. A single string key is its string id
// (NULL_ID for NULL rows); any other key set folds its columns' components, and a
// NULL single key is NULL_ID. The fold is one pass over the rows: every column's
// component is read per row and the running id stays in a register.
// Returns 0, or 1 when a key value cannot be identified (elided string payloads).
extern "C" int draken_key_id128_rows(const CxxMorsel* m, const int32_t* col_idxs,
                                     uint32_t n_cols, draken::ops::KeyId128* out) {
    const uint32_t n = m->num_rows();
    const KeyId128Ctx ctx;
    if (n_cols == 1 && draken_is_string_family(m->columns[col_idxs[0]].view.type))
        return key_string_ids(ctx, m->columns[col_idxs[0]].view, ctx.null_id, out, n) ? 0 : 1;
    thread_local std::vector<std::vector<uint64_t, draken::TrackedUninitAllocator<uint64_t>>> t_h64;
    thread_local std::vector<std::vector<KeyId128, draken::TrackedUninitAllocator<KeyId128>>> t_wide;
    if (t_h64.size() < n_cols) { t_h64.resize(n_cols); t_wide.resize(n_cols); }
    std::vector<KeyColumn> cols(n_cols);
    std::vector<aes::v128> w(n_cols);
    for (uint32_t c = 0; c < n_cols; ++c) {
        if (!key_column(ctx, m->columns[col_idxs[c]].view, n, cols[c], t_h64[c], t_wide[c])) return 1;
        w[c] = ctx.combine_key(c);
    }
    const aes::v128 null_v = aes::words(ctx.null_id.lo, ctx.null_id.hi);
    for (uint32_t i = 0; i < n; ++i) {
        aes::v128 acc = aes::words(0, 0);
        bool any_null = false;
        for (uint32_t c = 0; c < n_cols; ++c) {
            const KeyColumn& kc = cols[c];
            const bool is_null = kc.all_null || (kc.v->validity != nullptr && !kid_valid(*kc.v, i));
            any_null |= is_null;
            const aes::v128 comp = is_null ? null_v
                                 : kc.h64 != nullptr ? aes::words(kc.h64[i], 0)
                                                     : aes::load(kc.wide + i);
            acc = ctx.combine_v(acc, comp, w[c]);
        }
        // a NULL single key is NULL_ID itself, not a fold of it
        aes::store(out + i, n_cols == 1 && any_null ? null_v : acc);
    }
    return 0;
}

// The routing word (KeyId128::lo) of each row's string id: what a K128 join's runtime
// key filter holds (runtime_key_filter.hpp). 1 = not a string column, or elided.
extern "C" int draken_key_id128_view_lo(const DrakenVector* v, uint64_t* out) {
    if (!draken_is_string_family(v->type)) return 1;
    const KeyId128Ctx ctx;
    return key_string_ids_put(ctx, *v, ctx.null_id, v->length,
                              [out](uint32_t i, KeyId128 id) { out[i] = id.lo; }) ? 0 : 1;
}

// A single string key, shape-preserving: ids[d] for each of the column's
// data_length values, ids[data_length] = NULL_ID, and codes[i] per row
// (data_length for a NULL row). `ids` holds data_length + 1 entries, `codes` num_rows;
// `codes` is nullptr when the caller reads the vector's own selection (no validity).
extern "C" int draken_key_id128_shaped(const CxxMorsel* m, int32_t col,
                                       draken::ops::KeyId128* ids, uint32_t* codes) {
    const DrakenVector& v = m->columns[col].view;
    const DrakenStringArena* sa = static_cast<const DrakenStringArena*>(v.data);
    if (!draken_is_string_family(v.type) || sa->payloads_elided) return 1;
    const KeyId128Ctx ctx;
    for (uint32_t d = 0; d < v.data_length; ++d) ids[d] = ctx.string_id(&sa->slots[d], sa->arena);
    ids[v.data_length] = ctx.null_id;
    if (codes != nullptr)
        for (uint32_t i = 0; i < v.length; ++i) codes[i] = kid_valid(v, i) ? v.selection[i] : v.data_length;
    return 0;
}

// ---------------------------------------------------------------------------
// E39 §10: packed ids for fixed-width key sets of 16 B or less. The key's values
// are written exactly into one 16 B block (layout from the plan's types alone:
// widest first, ties in key order, end to end from byte 0, rest zero), then
// gryp4's 4 rounds. Exact (P4 is a bijection) and spread (packmix, 2026-12-18).
// ---------------------------------------------------------------------------
namespace {

uint32_t key_pack_width(int32_t t) {
    switch (t) {
        case DRAKEN_BOOL: case DRAKEN_INT8: case DRAKEN_UINT8: return 1;
        case DRAKEN_INT16: case DRAKEN_UINT16: return 2;
        case DRAKEN_INT32: case DRAKEN_UINT32: case DRAKEN_FLOAT32: case DRAKEN_DATE32:
        case DRAKEN_TIME32: return 4;
        case DRAKEN_INT64: case DRAKEN_UINT64: case DRAKEN_FLOAT64: case DRAKEN_DECIMAL:
        case DRAKEN_TIMESTAMP64: case DRAKEN_TIME64: return 8;
        case DRAKEN_DECIMAL128: case DRAKEN_UUID: return 16;
        default: return 0;   // strings, INTERVAL, everything else: not packed
    }
}

constexpr uint32_t kPackChunk = 1024;   // rows per block buffer: 16 KB, stays in L1

// Column c's bytes of rows [i0, i0 + cnt) into the chunk's blocks at `off`, read
// through the selection (the uniform access path). One loop per column per chunk:
// no per-row type dispatch.
template <uint32_t W>
void pack_put(const DrakenVector& v, uint32_t i0, uint32_t cnt, uint8_t* blk, uint32_t off) {
    const uint8_t* d = static_cast<const uint8_t*>(v.data);
    for (uint32_t j = 0; j < cnt; ++j)
        std::memcpy(blk + 16u * j + off, d + static_cast<size_t>(v.selection[i0 + j]) * W, W);
}
void pack_put_bool(const DrakenVector& v, uint32_t i0, uint32_t cnt, uint8_t* blk, uint32_t off) {
    const uint8_t* d = static_cast<const uint8_t*>(v.data);   // bit-packed (buffers.h)
    for (uint32_t j = 0; j < cnt; ++j) {
        const uint32_t r = v.selection[i0 + j];
        blk[16u * j + off] = static_cast<uint8_t>((d[r >> 3] >> (r & 7u)) & 1u);
    }
}

}  // namespace

extern "C" int draken_key_pack_layout(const int32_t* types, uint32_t n_cols, DrakenKeyPack* out) {
    std::memset(out, 0, sizeof(*out));
    if (n_cols == 0 || n_cols > DRAKEN_KEY_PACK_MAX_COLS) return 0;
    uint32_t total = 0;
    for (uint32_t c = 0; c < n_cols; ++c) {
        const uint32_t w = key_pack_width(types[c]);
        if (w == 0) return 0;
        total += w;
        out->types[c] = types[c];
        out->width[c] = static_cast<uint8_t>(w);
    }
    if (total > 16) return 0;
    uint32_t off = 0;   // widest first, ties in key order: every column naturally aligned
    for (uint32_t w = 16; w >= 1; w /= 2)
        for (uint32_t c = 0; c < n_cols; ++c)
            if (out->width[c] == w) { out->offset[c] = static_cast<uint8_t>(off); off += w; }
    out->n_cols = n_cols;
    return 1;
}

extern "C" int draken_key_id128_rows_packed(const CxxMorsel* m, const int32_t* col_idxs,
                                            const DrakenKeyPack* pack, KeyId128* out,
                                            uint32_t* bad_col) {
    const uint32_t n = m->num_rows();
    const uint32_t nc = pack->n_cols;
    bool any_validity = false;
    for (uint32_t c = 0; c < nc; ++c) {
        const DrakenVector& v = m->columns[col_idxs[c]].view;
        // An all-NULL column arrives as DRAKEN_NULL: every row takes the fold below.
        if (v.type != pack->types[c] && v.type != DRAKEN_NULL) { *bad_col = c; return 2; }
        any_validity |= v.validity != nullptr;
    }
    const KeyId128Ctx ctx;
    alignas(16) uint8_t blk[kPackChunk * 16];
    for (uint32_t i0 = 0; i0 < n; i0 += kPackChunk) {
        const uint32_t cnt = n - i0 < kPackChunk ? n - i0 : kPackChunk;
        std::memset(blk, 0, static_cast<size_t>(cnt) * 16u);
        for (uint32_t c = 0; c < nc; ++c) {
            const DrakenVector& v = m->columns[col_idxs[c]].view;
            const uint32_t off = pack->offset[c];
            if (v.type == DRAKEN_NULL) continue;
            if (v.type == DRAKEN_BOOL) { pack_put_bool(v, i0, cnt, blk, off); continue; }
            switch (pack->width[c]) {
                case 1: pack_put<1>(v, i0, cnt, blk, off); break;
                case 2: pack_put<2>(v, i0, cnt, blk, off); break;
                case 4: pack_put<4>(v, i0, cnt, blk, off); break;
                case 8: pack_put<8>(v, i0, cnt, blk, off); break;
                default: pack_put<16>(v, i0, cnt, blk, off); break;
            }
        }
        for (uint32_t j = 0; j < cnt; ++j)
            aes::store(out + i0 + j, ctx.gryp4(aes::load(blk + 16u * j)));
    }
    if (!any_validity) return 0;
    // E39 §8.13 (a): a row with a NULL component takes the fold (NULL_ID components).
    // shortcut: the fold runs over the whole morsel once any key row is NULL; upgrade
    // to a sparse fold over the NULL rows if nullable keys with few NULLs show in profiles.
    bool any_null = false;
    for (uint32_t c = 0; c < nc && !any_null; ++c) {
        const DrakenVector& v = m->columns[col_idxs[c]].view;
        if (v.validity == nullptr) continue;
        for (uint32_t i = 0; i < n && !any_null; ++i) any_null = !kid_valid(v, i);
    }
    if (!any_null) return 0;
    thread_local std::vector<KeyId128, draken::TrackedUninitAllocator<KeyId128>> t_fold;
    KeyId128* fold = kid_scratch(t_fold, n);
    if (draken_key_id128_rows(m, col_idxs, nc, fold) != 0) return 1;
    for (uint32_t i = 0; i < n; ++i) {
        bool row_null = false;
        for (uint32_t c = 0; c < nc; ++c) row_null |= !kid_valid(m->columns[col_idxs[c]].view, i);
        if (row_null) out[i] = fold[i];
    }
    return 0;
}

// ---------------------------------------------------------------------------
// cxx_ordinal_bounds_c — the ORDINAL min/max of one column, over its NON-NULL
// rows. The build-side capture for runtime min/max join filters
// (docs/RUNTIME_MINMAX_FILTER_DESIGN.md).
//
// This lives HERE, not in src/cpp/engine, for the same reason cxx_hash_c does:
// ops/hash.h's dispatch table is `static inline`, so including it in a second
// shared object would give that object its own copy. Routing through one
// extern "C" symbol (resolved via RTLD_GLOBAL, the pattern executor.hpp
// documents for the thread pool) keeps ONE ops table and ONE definition of what
// a value's ordinal is — the same one skene::compute_statistics writes file
// statistics with and Manifest._ordinalize_literal produces plan terms with.
//
// Returns 1 and writes *out_lo/*out_hi only when a bound genuinely exists.
// Returns 0 — meaning "no bound", i.e. PRUNE NOTHING, never "empty" — for:
//   * a type with no ordinalize kernel (DECIMAL128 deliberately has none),
//   * DRAKEN_ARRAY / DRAKEN_VECTOR_FP16 / DRAKEN_NULL,
//   * zero rows, or every row null.
// It never throws: the type check is made against the ops table before
// dispatch, so nothing can propagate across the C ABI.
//
// NULLS ARE EXCLUDED BY VALIDITY, NOT BY SENTINEL. draken_ordinalize writes
// ORDINAL_NULL (== INT64_MIN) for a null row, but INT64_MIN is also the honest
// ordinal of a real INT64 value, so filtering on the sentinel would drop that
// value out of the bound and OVER-PRUNE. The validity bitmap is re-read per row
// instead — the same choice skene/src/statistics.cpp makes, and for the same
// reason.
extern "C" int cxx_ordinal_bounds_c(const CxxMorsel* m, int32_t col_idx,
                                    int64_t* out_lo, int64_t* out_hi) {
    if (m == nullptr || out_lo == nullptr || out_hi == nullptr) return 0;
    if (col_idx < 0 || static_cast<size_t>(col_idx) >= m->columns.size()) return 0;
    const DrakenVector& v = m->columns[static_cast<size_t>(col_idx)].view;
    if (v.type == DRAKEN_ARRAY || v.type == DRAKEN_VECTOR_FP16 || v.type == DRAKEN_NULL)
        return 0;
    const unsigned type_idx = static_cast<unsigned>(v.type);
    if (type_idx >= OpsTable::kSize || g_ops_table().entries[type_idx].ordinalize == nullptr)
        return 0;
    const uint32_t n = v.length;
    if (n == 0u) return 0;

    std::vector<int64_t> ordinals(n);
    draken_ordinalize(v, ordinals.data(), n);

    const uint8_t* validity = v.validity;
    int64_t lo = 0;
    int64_t hi = 0;
    bool any = false;
    for (uint32_t i = 0u; i < n; ++i) {
        if (validity != nullptr && ((validity[i >> 3] >> (i & 7u)) & 1u) == 0u) continue;
        const int64_t o = ordinals[i];
        if (!any) { lo = o; hi = o; any = true; continue; }
        if (o < lo) lo = o;
        if (o > hi) hi = o;
    }
    if (!any) return 0;
    *out_lo = lo;
    *out_hi = hi;
    return 1;
}

// cxx_ordinal_topn_c — keep the n BEST non-null ordinals of one column, across
// calls. The producer half of the Top-N runtime boundary
// (docs/TOPN_RUNTIME_BOUNDARY_DESIGN.md §3): the caller owns the heap and feeds
// it morsel after morsel; once it holds n entries, heap[0] is the n-th best value
// seen so far — the boundary.
//
// Lives here for the same reason as cxx_ordinal_bounds_c above: one ops table,
// one definition of a value's ordinal, the one the file statistics are written in.
//
// State: `heap` is caller-owned with room for min(n, *heap_len + rows) entries
// (this call never writes past that); `*heap_len` is how many are valid, in
// heap order, on entry and on exit. `ascending != 0` keeps the n SMALLEST — a
// max-heap, so heap[0] is the worst kept (the largest). `ascending == 0` keeps
// the n LARGEST — a min-heap, heap[0] the smallest. Once full, a value is
// admitted only when STRICTLY better than heap[0]: an equal value would replace
// the boundary with itself.
//
// Returns 1 when the column has an ordinal (the heap may be unchanged), 0 for a
// type with no ordinalize kernel, ARRAY / VECTOR_FP16 / NULL, or a bad column
// index — with the heap untouched, which the caller treats as "no boundary".
//
// Uniform access only (§11): ordinals come from draken_ordinalize over the
// logical rows, whatever the shape. Nulls are excluded by VALIDITY, not by the
// ORDINAL_NULL sentinel, for the reason cxx_ordinal_bounds_c documents: the
// sentinel is also the honest ordinal of INT64_MIN. The per-thread scratch keeps
// the ordinal buffer from being reallocated on every morsel.
extern "C" int cxx_ordinal_topn_c(const CxxMorsel* m, int32_t col_idx, uint32_t n,
                                  int ascending, int64_t* heap, uint32_t* heap_len) {
    if (m == nullptr || heap == nullptr || heap_len == nullptr) return 0;
    if (col_idx < 0 || static_cast<size_t>(col_idx) >= m->columns.size()) return 0;
    const DrakenVector& v = m->columns[static_cast<size_t>(col_idx)].view;
    if (v.type == DRAKEN_ARRAY || v.type == DRAKEN_VECTOR_FP16 || v.type == DRAKEN_NULL)
        return 0;
    const unsigned type_idx = static_cast<unsigned>(v.type);
    if (type_idx >= OpsTable::kSize || g_ops_table().entries[type_idx].ordinalize == nullptr)
        return 0;
    const uint32_t rows = v.length;
    if (n == 0u || rows == 0u) return 1;

    thread_local std::vector<int64_t> scratch;
    if (scratch.size() < rows) scratch.resize(rows);
    draken_ordinalize(v, scratch.data(), rows);

    const uint8_t* validity = v.validity;
    uint32_t len = *heap_len;
    if (ascending != 0) {
        for (uint32_t i = 0u; i < rows; ++i) {
            if (validity != nullptr && ((validity[i >> 3] >> (i & 7u)) & 1u) == 0u) continue;
            const int64_t o = scratch[i];
            if (len < n) {
                heap[len++] = o;
                std::push_heap(heap, heap + len);
            } else if (o < heap[0]) {
                std::pop_heap(heap, heap + len);
                heap[len - 1u] = o;
                std::push_heap(heap, heap + len);
            }
        }
    } else {
        const std::greater<int64_t> worse_on_top{};
        for (uint32_t i = 0u; i < rows; ++i) {
            if (validity != nullptr && ((validity[i >> 3] >> (i & 7u)) & 1u) == 0u) continue;
            const int64_t o = scratch[i];
            if (len < n) {
                heap[len++] = o;
                std::push_heap(heap, heap + len, worse_on_top);
            } else if (o > heap[0]) {
                std::pop_heap(heap, heap + len, worse_on_top);
                heap[len - 1u] = o;
                std::push_heap(heap, heap + len, worse_on_top);
            }
        }
    }
    *heap_len = len;
    return 1;
}

// ---------------------------------------------------------------------------
// S-B.1a — boundary bridges (Morsel ⇄ shared_ptr<CxxMorsel>).
//
// `CxxMorsel` is move-only; a shallow copy duplicates the `columns` vector, which
// copies each `CxxColumn{view, shared_ptr<VectorOwner> own}` — sharing the column
// OWNERS (refcount++), NOT the bytes. So two CxxMorsels can reference the same
// buffers, kept alive independently of any Python handle. The shallow copy itself
// is cxx_morsel_shallow_into (morsels/cxx_morsel_ops.h), shared with the binding's
// cxx_morsel_to_handle.

extern "C" CxxMorsel* cxx_morsel_shallow_copy(const CxxMorsel* m) {
    CxxMorsel* out = new CxxMorsel();
    cxx_morsel_shallow_into(*out, *m);
    return out;
}
// S-B: the end-of-stream marker — a valid (empty) morsel carrying the EOS flag.
extern "C" CxxMorsel* cxx_morsel_new_eos() {
    CxxMorsel* out = new CxxMorsel();
    out->state = MorselState::END_OF_STREAM;
    return out;
}
