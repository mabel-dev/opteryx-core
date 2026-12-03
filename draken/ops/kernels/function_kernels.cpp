// draken/ops/kernels/function_kernels.cpp — Phase 9a-fn: scalar function kernels on
// the C ABI. Signature is the design's func_fn_t:
//
//     VecResult fn(void* ctx, const DrakenVector* const* args, uint32_t nargs)
//
// These are dispatched DIRECTLY from the nogil DV* VM (evaluation.pyx's BC_FUNCTION
// C-native arm) — no Python, no nanobind, no GIL. Every kernel:
//   - reads inputs uniformly via data[selection[i]] (buffers.h contract; string
//     inputs resolve through the canonical DrakenStringArena header in `data`),
//   - returns an owned VecResult (fixed buffers via draken_malloc, string results
//     via the consolidated-block helpers in result_helpers.h); a COMPRESSED operand
//     is processed over its value array and keeps its encoding where the result is
//     a pure function of one value (compressed_helpers.h),
//   - fails LOUD with an error sentinel for anything outside its contract — never
//     a silent wrong answer.
//
// Case transforms accept VARCHAR and VARBINARY: both carry the exact same
// DrakenStringSlot/arena byte layout with no UTF-8 assumption, so an ASCII-range
// byte fold (non-ASCII bytes pass through unchanged) is correct for either, and
// preserves the input's tag. NVARCHAR needs full Unicode case mapping — that is
// a different feature; returning an error sentinel beats silently drifting from
// str.upper() semantics.

#include <algorithm>   // std::binary_search — draken_in_list
#include "ops/float_ops.h"   // fp_canon (rounding can yield -0.0; hashes need +0.0)
#include <vector>      // per-value staging
#include <cstdint>
#include <cstring>
#include <cmath>

#include "core/buffers.h"
#include "core/string_slot.h"
#include "core/alloc.h"
#include "core/vector_alloc.h"     // draken_identity_sel
#include "ops/vec_result.h"
#include "ops/int64_compare.h"        // draken::ops::cmp_dict_scatter — draken_in_list key scatter
#include "ops/kernels/result_helpers.h"
#include "ops/kernels/compressed_helpers.h"   // kernel_map_compressed / kernel_map_compressed_live / kernel_pred_compressed
#include "ops/kernels/kernel_context.h"  // binary_op_ctx — carries the DECIMAL operand scale
#include "ops/kernels/error_handling.h"
#include "ops/temporal_arith.h"       // ta_with_ticks_per_second — compile-time unit divisor
#include "ops/kernels/glob_match.h"      // draken_glob::like_match — shared with draken_like_any
#include "ops/kernels/dfa_walk.h"        // draken_dfa::match — length-adaptive LIKE fast path
#include "ops/kernels/like_program.h"    // draken_like_prog::match — SIMD op-program LIKE matcher
#include "ops/kernels/utf8_ci_match.h"   // draken_utf8ci::* — Unicode casefold match for ci+NVARCHAR
#include "xxhash.h"                // XXH3_64bits — long-slot hash32, same as every builder
#include "simd_find.h"             // simd_contains_cs — draken/simd shared search

namespace {

inline bool fk_row_valid(const DrakenVector* v, uint32_t row) {
    return v->validity == nullptr || ((v->validity[row >> 3] >> (row & 7)) & 1u);
}

inline bool fk_is_string(DrakenType t) {
    return t == DRAKEN_VARCHAR || t == DRAKEN_NVARCHAR || t == DRAKEN_VARBINARY;
}

// An untyped NULL operand (DRAKEN_NULL) makes a LIKE-family predicate NULL on every
// row. Row count comes from the typed side; NULL LIKE NULL takes the subject's.
VecResult fk_null_bool(const DrakenVector* v, const DrakenVector* p) {
    const uint32_t n = v->type == DRAKEN_NULL && p->type != DRAKEN_NULL ? p->length : v->length;
    const size_t nb = (static_cast<size_t>(n) + 7) / 8;
    auto* out = static_cast<uint8_t*>(draken_malloc(nb > 0 ? nb : 1));
    auto* validity = static_cast<uint8_t*>(draken_malloc(nb > 0 ? nb : 1));
    if (out == nullptr || validity == nullptr) {
        draken_free(out);
        draken_free(validity);
        return draken_error_sentinel("allocation failed");
    }
    std::memset(out, 0, nb > 0 ? nb : 1);
    std::memset(validity, 0, nb > 0 ? nb : 1);
    VecResult r{};
    r.data = out;
    r.validity = validity;
    r.selection = draken_identity_sel(n);
    r.owns_selection = false;
    r.data_length = n;
    r.length = n;
    r.type = DRAKEN_BOOL;
    r.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
    return r;
}

// Shared ASCII case transform (VARCHAR/VARBINARY only — see file header).
//
// SHAPE-PRESERVING (the string-CAST pattern, cast_string.cpp): the fold is a pure
// per-value byte map that never changes a string's length, so it is computed ONCE
// per data_length PHYSICAL unique value (a dict's K entries, a constant's single
// value, or a dense column's `length` values), then kernel_preserve_shape carries
// the input's selection + per-logical-row validity onto the result. Dense stays
// dense, constant stays constant, dict stays dict — no force-expand to `length`.
// Validity is per-logical-row, so the K-slot physical block carries none; the
// preserved validity (copied from the input) is the sole null authority.
VecResult ascii_case_transform(const DrakenVector* v, bool to_upper, const char* who) {
    if (v->type != DRAKEN_VARCHAR && v->type != DRAKEN_VARBINARY) {
        return draken_error_sentinel_fmt(
            "%s: VARCHAR or VARBINARY (ASCII-range byte fold) input required — "
            "NVARCHAR case mapping is not implemented natively yet (fail loud, "
            "never wrong)", who);
    }
    const auto* sa = static_cast<const DrakenStringArena*>(v->data);
    const uint32_t k = v->data_length;   // physical unique count

    // Pass 1: exact long-form byte total over the K physical values (lengths are
    // unchanged by casing).
    size_t arena_len = 0;
    for (uint32_t j = 0; j < k; ++j) {
        uint32_t len = str_length(&sa->slots[j]);
        if (len > STR_INLINE_MAX) arena_len += len;
    }

    // K-slot physical string block, NO embedded validity — nulls live per-logical-
    // row and are supplied by kernel_preserve_shape below.
    DrakenStringSlot* slots;
    uint8_t* arena;
    uint8_t* validity_unused;
    uint8_t* block = vecresult_string_block_alloc(k, arena_len, /*want_validity=*/0,
                                                  &slots, &arena, &validity_unused);
    if (block == nullptr) return draken_error_sentinel("ascii_case: allocation failed");

    uint8_t buf_inline[STR_INLINE_MAX];
    size_t arena_pos = 0;
    for (uint32_t j = 0; j < k; ++j) {
        const DrakenStringSlot* slot = &sa->slots[j];
        uint32_t len = str_length(slot);
        const uint8_t* src = str_data(slot, sa->arena);
        if (len <= STR_INLINE_MAX) {
            for (uint32_t b = 0; b < len; ++b) {
                uint8_t c = src[b];
                buf_inline[b] = to_upper
                    ? ((c >= 'a' && c <= 'z') ? c - 32 : c)
                    : ((c >= 'A' && c <= 'Z') ? c + 32 : c);
            }
            str_init_inline(&slots[j], buf_inline, len);
        } else {
            uint8_t* dst = arena + arena_pos;
            for (uint32_t b = 0; b < len; ++b) {
                uint8_t c = src[b];
                dst[b] = to_upper
                    ? ((c >= 'a' && c <= 'z') ? c - 32 : c)
                    : ((c >= 'A' && c <= 'Z') ? c + 32 : c);
            }
            str_init_extern(&slots[j], dst, len,
                            static_cast<uint32_t>(arena_pos));
            arena_pos += len;
        }
    }

    // vecresult_from_string_block hands back a dense K-shape (selection = non-owned
    // global identity over K, validity NULL); kernel_preserve_shape then overrides
    // selection/validity/length with the input's shape. The identity it replaces is
    // shared/non-owned, so the override does not leak. kernel_preserve_shape may
    // throw std::bad_alloc — catch it here (this kernel is not wrapped in
    // DRAKEN_KERNEL_TRY) so nothing escapes into the nogil VM, and free the block.
    VecResult r = vecresult_from_string_block(block, k, arena_len, /*has_validity=*/0, v->type);
    try {
        kernel_preserve_shape(r, v);   // r.validity = input copy (or NULL), non-embedded
    } catch (const std::exception&) {
        draken_free(block);
        return draken_error_sentinel("ascii_case: shape-carry allocation failed");
    }
    return r;
}

}  // namespace

extern "C" {

// LENGTH(string) -> INT64. VARCHAR/VARBINARY: byte length; NVARCHAR: UTF-8
// codepoint count (continuation bytes excluded) — the type family's own length
// semantics (string_family model).
VecResult draken_length(void* /*ctx*/, const DrakenVector* const* args, uint32_t nargs) {
    if (nargs != 1) return draken_error_sentinel("draken_length: expected 1 argument");
    const DrakenVector* v = args[0];
    if (!fk_is_string(v->type)) {
        return draken_error_sentinel("draken_length: string input required "
                                     "(ARRAY length is a separate kernel)");
    }
    const auto* sa = static_cast<const DrakenStringArena*>(v->data);
    const bool utf8 = v->type == DRAKEN_NVARCHAR;
    // One value's length: bytes, or codepoints for NVARCHAR.
    auto len_of = [sa, utf8](uint32_t phys) -> int64_t {
        const DrakenStringSlot* slot = &sa->slots[phys];
        const uint32_t blen = str_length(slot);
        if (!utf8) return blen;
        const uint8_t* p = str_data(slot, sa->arena);
        int64_t cp = 0;
        for (uint32_t b = 0; b < blen; ++b) {
            if ((p[b] & 0xC0u) != 0x80u) ++cp;
        }
        return cp;
    };
    // Compressed: one length per value — the NVARCHAR codepoint scan in particular
    // must not repeat per row — and the result keeps the operand's encoding.
    if (draken_is_compressed(v))
        return kernel_map_compressed<int64_t>(v, DRAKEN_INT64, len_of);
    uint32_t n = v->length;
    auto* out = static_cast<int64_t*>(
        draken_malloc((n > 0 ? n : 1) * sizeof(int64_t)));
    if (out == nullptr) return draken_error_sentinel("draken_length: allocation failed");
    uint8_t* validity = nullptr;
    if (v->validity != nullptr) {
        size_t vb = (static_cast<size_t>(n) + 7) / 8;
        validity = static_cast<uint8_t*>(draken_malloc(vb > 0 ? vb : 1));
        if (validity == nullptr) {
            draken_free(out);
            return draken_error_sentinel("draken_length: allocation failed");
        }
        std::memcpy(validity, v->validity, vb > 0 ? vb : 1);
    }
    for (uint32_t i = 0; i < n; ++i)
        out[i] = fk_row_valid(v, i) ? len_of(v->selection[i]) : 0;
    VecResult r{};
    r.data = out;
    r.validity = validity;
    r.selection = draken_identity_sel(n);
    r.owns_selection = false;
    r.data_length = n;
    r.length = n;
    r.type = DRAKEN_INT64;
    r.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
    return r;
}

VecResult draken_upper(void* /*ctx*/, const DrakenVector* const* args, uint32_t nargs) {
    if (nargs != 1) return draken_error_sentinel("draken_upper: expected 1 argument");
    return ascii_case_transform(args[0], true, "draken_upper");
}

VecResult draken_lower(void* /*ctx*/, const DrakenVector* const* args, uint32_t nargs) {
    if (nargs != 1) return draken_error_sentinel("draken_lower: expected 1 argument");
    return ascii_case_transform(args[0], false, "draken_lower");
}

}  // extern "C"

// ---- numeric scalar functions -----------------------------------------------------
// All accept INT8..64 / UINT8..64 / FLOAT32/64 / DECIMAL operands, read uniformly via
// data[selection[i]], and preserve the input's validity (copied).
//
// DECIMAL is an int64 unscaled value; the scale lives on the LogicalType descriptor,
// not on DrakenVector (core/buffers.h freezes that layout). A kernel whose ANSWER or
// whose RESULT DESCRIPTOR depends on the scale takes it from the bind-time
// binary_op_ctx (left_scale / result_scale / result_precision) and fails loud without
// one. A kernel that is scale-invariant end to end needs no ctx — SIGN is the only
// one: sign(unscaled) == sign(value), and it returns INTEGER.
//
// DECIMAL128 is int128-backed and is NOT admitted by fk_is_numeric — only the
// ROUND/FLOOR/CEILING family reads it (fk_round_family).

namespace {

inline bool fk_is_signed_int(DrakenType t) {
    switch (t) {
        case DRAKEN_INT8: case DRAKEN_INT16: case DRAKEN_INT32: case DRAKEN_INT64:
            return true;
        default:
            return false;
    }
}

inline bool fk_is_unsigned_int(DrakenType t) {
    switch (t) {
        case DRAKEN_UINT8: case DRAKEN_UINT16: case DRAKEN_UINT32: case DRAKEN_UINT64:
            return true;
        default:
            return false;
    }
}

inline bool fk_is_float(DrakenType t) {
    return t == DRAKEN_FLOAT32 || t == DRAKEN_FLOAT64;
}

inline bool fk_is_numeric(DrakenType t) {
    return fk_is_signed_int(t) || fk_is_unsigned_int(t) || fk_is_float(t)
        || t == DRAKEN_DECIMAL;
}

// Each reader enumerates EXACTLY the types it accepts. There is deliberately no
// catch-all `default:` that casts v->data to the reader's own element type: the old
// `default: static_cast<const double*>(...)` reinterpreted an int64/uint32 bit
// pattern as an IEEE double for anything the entry guard admitted, which is a silent
// wrong answer rather than a crash. Callers gate on the fk_is_* predicates above.

// `_at` readers take a PHYSICAL index (compressed paths walk the value array);
// the row readers map a logical row through the selection onto them.
inline double fk_read_double_at(const DrakenVector* v, uint32_t phys) {
    switch (v->type) {
        case DRAKEN_INT8:    return static_cast<const int8_t*>(v->data)[phys];
        case DRAKEN_INT16:   return static_cast<const int16_t*>(v->data)[phys];
        case DRAKEN_INT32:   return static_cast<const int32_t*>(v->data)[phys];
        case DRAKEN_INT64:   return static_cast<double>(static_cast<const int64_t*>(v->data)[phys]);
        case DRAKEN_UINT8:   return static_cast<const uint8_t*>(v->data)[phys];
        case DRAKEN_UINT16:  return static_cast<const uint16_t*>(v->data)[phys];
        case DRAKEN_UINT32:  return static_cast<const uint32_t*>(v->data)[phys];
        case DRAKEN_UINT64:  return static_cast<double>(static_cast<const uint64_t*>(v->data)[phys]);
        case DRAKEN_FLOAT32: return static_cast<const float*>(v->data)[phys];
        case DRAKEN_FLOAT64: return static_cast<const double*>(v->data)[phys];
        default:             return 0.0;   // unreachable: fk_is_* gates every caller
    }
}

// DECIMAL yields its raw int64 unscaled value. UINT64 is absent by design — it does
// not fit int64; unsigned callers use fk_read_uint64.
inline int64_t fk_read_int64_at(const DrakenVector* v, uint32_t phys) {
    switch (v->type) {
        case DRAKEN_INT8:    return static_cast<const int8_t*>(v->data)[phys];
        case DRAKEN_INT16:   return static_cast<const int16_t*>(v->data)[phys];
        case DRAKEN_INT32:   return static_cast<const int32_t*>(v->data)[phys];
        case DRAKEN_UINT8:   return static_cast<const uint8_t*>(v->data)[phys];
        case DRAKEN_UINT16:  return static_cast<const uint16_t*>(v->data)[phys];
        case DRAKEN_UINT32:  return static_cast<const uint32_t*>(v->data)[phys];
        case DRAKEN_INT64:
        case DRAKEN_DECIMAL: return static_cast<const int64_t*>(v->data)[phys];
        default:             return 0;     // unreachable: fk_is_* gates every caller
    }
}

inline uint64_t fk_read_uint64_at(const DrakenVector* v, uint32_t phys) {
    switch (v->type) {
        case DRAKEN_UINT8:   return static_cast<const uint8_t*>(v->data)[phys];
        case DRAKEN_UINT16:  return static_cast<const uint16_t*>(v->data)[phys];
        case DRAKEN_UINT32:  return static_cast<const uint32_t*>(v->data)[phys];
        case DRAKEN_UINT64:  return static_cast<const uint64_t*>(v->data)[phys];
        default:             return 0;     // unreachable: fk_is_unsigned_int gates it
    }
}

inline double fk_read_double(const DrakenVector* v, uint32_t row) {
    return fk_read_double_at(v, v->selection[row]);
}
inline int64_t fk_read_int64(const DrakenVector* v, uint32_t row) {
    return fk_read_int64_at(v, v->selection[row]);
}
inline uint64_t fk_read_uint64(const DrakenVector* v, uint32_t row) {
    return fk_read_uint64_at(v, v->selection[row]);
}

// Rejection for an operand fk_is_numeric does not admit. DECIMAL128 IS numeric, it
// simply has no int128 reader in this file, so saying "numeric input required" about
// it would send the reader hunting for a type error that isn't there.
inline VecResult fk_reject_operand(const DrakenVector* v, const char* who) {
    if (v->type == DRAKEN_DECIMAL128) {
        return draken_error_sentinel_fmt(
            "%s: DECIMAL128 operand (precision > 18) is not supported by this kernel", who);
    }
    return draken_error_sentinel_fmt("%s: numeric input required", who);
}

// Shared dense-numeric result assembly (validity copied from the operand).
template <typename T>
VecResult fk_numeric_result(const DrakenVector* src_validity_of, T* out, uint32_t n,
                            DrakenType t) {
    uint8_t* validity = nullptr;
    if (src_validity_of->validity != nullptr) {
        size_t vb = (static_cast<size_t>(n) + 7) / 8;
        validity = static_cast<uint8_t*>(draken_malloc(vb > 0 ? vb : 1));
        if (validity == nullptr) {
            draken_free(out);
            return draken_error_sentinel("function kernel: allocation failed");
        }
        std::memcpy(validity, src_validity_of->validity, vb > 0 ? vb : 1);
    }
    VecResult r{};
    r.data = out;
    r.validity = validity;
    r.selection = draken_identity_sel(n);
    r.owns_selection = false;
    r.data_length = n;
    r.length = n;
    r.type = t;
    r.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
    return r;
}

// Dense same-type gather: out[i] = data[selection[i]]. Used by ABS over an unsigned
// operand, where |x| == x and the catalog's "same as `num`" return type must be kept
// exactly (widening UINT64 to INT64 would corrupt values above INT64_MAX).
template <typename T>
VecResult fk_gather_dense(const DrakenVector* v, uint32_t n, DrakenType t) {
    if (draken_is_compressed(v)) {
        const T* vals = static_cast<const T*>(v->data);
        return kernel_map_compressed<T>(v, t, [vals](uint32_t j) { return vals[j]; });
    }
    auto* out = static_cast<T*>(draken_malloc((n > 0 ? n : 1) * sizeof(T)));
    if (out == nullptr) return draken_error_sentinel("allocation failed");
    const T* src = static_cast<const T*>(v->data);
    for (uint32_t i = 0; i < n; ++i) {
        out[i] = fk_row_valid(v, i) ? src[v->selection[i]] : static_cast<T>(0);
    }
    return fk_numeric_result(v, out, n, t);
}

// Unary numeric kernel body: INT-family -> INT64 via `ifn`; floats -> FLOAT64 via
// `ffn` (SIGN forces INT64 output for floats too via `force_int`).
//
// Callers must handle UNSIGNED and DECIMAL operands BEFORE delegating here, except
// where the int64 path is provably right for them: fk_read_int64 reads a DECIMAL as
// its unscaled int64, so SIGN(DECIMAL) is correct through this body. Unsigned never
// is — fk_read_int64 has no UINT64 arm.
template <typename IFn, typename FFn>
VecResult fk_unary_numeric(const DrakenVector* const* args, uint32_t nargs,
                           const char* who, IFn ifn, FFn ffn, bool force_int) {
    if (nargs != 1) return draken_error_sentinel_fmt("%s: expected 1 argument", who);
    const DrakenVector* v = args[0];
    if (!fk_is_numeric(v->type))
        return fk_reject_operand(v, who);
    if (draken_is_compressed(v)) {
        if (fk_is_float(v->type) && !force_int)
            return kernel_map_compressed<double>(v, DRAKEN_FLOAT64, [&](uint32_t j) {
                return static_cast<double>(ffn(fk_read_double_at(v, j)));
            });
        if (fk_is_float(v->type))
            return kernel_map_compressed<int64_t>(v, DRAKEN_INT64, [&](uint32_t j) {
                return static_cast<int64_t>(ffn(fk_read_double_at(v, j)));
            });
        return kernel_map_compressed<int64_t>(v, DRAKEN_INT64, [&](uint32_t j) {
            return static_cast<int64_t>(ifn(fk_read_int64_at(v, j)));
        });
    }
    uint32_t n = v->length;
    if (fk_is_float(v->type) && !force_int) {
        auto* out = static_cast<double*>(draken_malloc((n > 0 ? n : 1) * sizeof(double)));
        if (out == nullptr) return draken_error_sentinel("allocation failed");
        for (uint32_t i = 0; i < n; ++i) {
            out[i] = fk_row_valid(v, i) ? ffn(fk_read_double(v, i)) : 0.0;
        }
        return fk_numeric_result(v, out, n, DRAKEN_FLOAT64);
    }
    auto* out = static_cast<int64_t*>(draken_malloc((n > 0 ? n : 1) * sizeof(int64_t)));
    if (out == nullptr) return draken_error_sentinel("allocation failed");
    if (fk_is_float(v->type)) {
        for (uint32_t i = 0; i < n; ++i) {
            out[i] = fk_row_valid(v, i)
                ? static_cast<int64_t>(ffn(fk_read_double(v, i))) : 0;
        }
    } else {
        for (uint32_t i = 0; i < n; ++i) {
            out[i] = fk_row_valid(v, i) ? ifn(fk_read_int64(v, i)) : 0;
        }
    }
    return fk_numeric_result(v, out, n, DRAKEN_INT64);
}

// digits operand for ROUND/FLOOR/CEILING's optional second argument (constant or
// per-row column, integer family).
inline bool fk_read_digits(const DrakenVector* v, uint32_t row, int64_t& out) {
    switch (v->type) {
        case DRAKEN_INT8: case DRAKEN_INT16: case DRAKEN_INT32: case DRAKEN_INT64:
            out = fk_read_int64(v, row);
            return true;
        default:
            return false;
    }
}

// One DECIMAL value rounded to `d` digits from scale `s` (requires d >= s, or
// s - d <= 18 for int64 / 38 for int128 — the caller owns the out-of-domain
// error). Exact in the raw integer domain of T (int64 DECIMAL, int128 DECIMAL128).
template <typename T>
inline double fk_round_dec_value(T raw, int64_t s, int64_t d, int op) {
    if (d >= s) {
        // no fractional information beyond scale s — the value is exact
        return static_cast<double>(raw) / std::pow(10.0, static_cast<double>(s));
    }
    const int64_t steps = s - d;
    T p = 1;
    for (int64_t k = 0; k < steps; ++k) p *= 10;
    T q = raw / p;
    T r = raw % p;
    if (op == 0) {                       // half away from zero, exact
        T ar = r < 0 ? -r : r;
        if (ar * 2 >= p) q += (raw > 0) - (raw < 0);
    } else if (op == 1) {                // floor
        if (r != 0 && raw < 0) q -= 1;
    } else {                             // ceil
        if (r != 0 && raw > 0) q += 1;
    }
    return static_cast<double>(q) * std::pow(10.0, -static_cast<double>(d));
}

// One floating value rounded at `scale` (= 10^digits).
inline double fk_round_dbl_value(double x, double scale, int op) {
    double scaled = x * scale;
    double r = (op == 0) ? std::round(scaled)
             : (op == 1) ? std::floor(scaled)
                         : std::ceil(scaled);
    return draken::ops::fp_canon(r / scale);   // ROUND(-0.4) / CEIL(-0.5) give -0.0
}

// Digits for the compressed path: absent, or ONE non-null integer constant. Any
// other digits operand (a column, a NULL) keeps the row loop, which owns its errors.
inline bool fk_round_const_digits(const DrakenVector* dg, int64_t& d) {
    d = 0;
    if (dg == nullptr) return true;
    return draken_is_constant(dg) && dg->validity == nullptr && fk_read_digits(dg, 0, d);
}

// The DECIMAL / DECIMAL128 arm of fk_round_family, over the raw unscaled integer T.
// `max_steps` is the largest power of ten T holds (18 / 38).
template <typename T>
VecResult fk_round_decimal(const DrakenVector* v, const DrakenVector* dg, int s,
                           const char* who, int op, int64_t max_steps, const char* domain) {
    const T* vals = static_cast<const T*>(v->data);
    const uint32_t n = v->length;
    int64_t cd = 0;
    if (draken_is_compressed(v) && fk_round_const_digits(dg, cd)
            && (cd >= s || s - cd <= max_steps)) {
        return kernel_map_compressed<double>(v, DRAKEN_FLOAT64, [&](uint32_t j) {
            return fk_round_dec_value<T>(vals[j], s, cd, op);
        });
    }
    auto* out = static_cast<double*>(draken_malloc((n > 0 ? n : 1) * sizeof(double)));
    if (out == nullptr) return draken_error_sentinel("allocation failed");
    for (uint32_t i = 0; i < n; ++i) {
        if (!fk_row_valid(v, i)) { out[i] = 0.0; continue; }
        const T raw = vals[v->selection[i]];
        int64_t d = 0;
        if (dg != nullptr) {
            if (!fk_row_valid(dg, i) || !fk_read_digits(dg, i, d)) {
                draken_free(out);
                return draken_error_sentinel_fmt("%s: integer digits required", who);
            }
        }
        if (d < s && s - d > max_steps) {
            draken_free(out);
            return draken_error_sentinel_fmt(
                "%s: rounding step exceeds the %s decimal domain", who, domain);
        }
        out[i] = fk_round_dec_value<T>(raw, s, d, op);
    }
    return fk_numeric_result(v, out, n, DRAKEN_FLOAT64);
}

// ROUND/FLOOR/CEILING(x[, digits]) -> FLOAT64 (catalog contract). `op`: 0=round
// (half-away-from-zero, the SQL convention), 1=floor, 2=ceil.
//
// DECIMAL operands round EXACTLY in the raw int64 domain (the double image of a
// decimal like 2.675 is 2.6749999…, so double-domain rounding gives the WRONG
// digit) — the operand's scale arrives via the bind-time binary_op_ctx
// (left_scale); a DECIMAL operand with no ctx fails loud.
VecResult fk_round_family(void* ctx, const DrakenVector* const* args, uint32_t nargs,
                          const char* who, int op) {
    if (nargs < 1 || nargs > 2)
        return draken_error_sentinel_fmt("%s: expected 1 or 2 arguments", who);
    const DrakenVector* v = args[0];
    const DrakenVector* dg = (nargs == 2) ? args[1] : nullptr;
    uint32_t n = v->length;

    if (v->type == DRAKEN_DECIMAL || v->type == DRAKEN_DECIMAL128) {
        if (ctx == nullptr) {
            return draken_error_sentinel_fmt(
                "%s: DECIMAL operand needs its bind-time scale context", who);
        }
        int s = static_cast<const binary_op_ctx*>(ctx)->left_scale;
        if (v->type == DRAKEN_DECIMAL)
            return fk_round_decimal<int64_t>(v, dg, s, who, op, 18, "int64");
        return fk_round_decimal<__int128>(v, dg, s, who, op, 38, "int128");
    }

    if (!fk_is_numeric(v->type))
        return fk_reject_operand(v, who);
    int64_t cd = 0;
    if (draken_is_compressed(v) && fk_round_const_digits(dg, cd)) {
        const double cscale = (dg != nullptr) ? std::pow(10.0, static_cast<double>(cd)) : 1.0;
        return kernel_map_compressed<double>(v, DRAKEN_FLOAT64, [&](uint32_t j) {
            return fk_round_dbl_value(fk_read_double_at(v, j), cscale, op);
        });
    }
    auto* out = static_cast<double*>(draken_malloc((n > 0 ? n : 1) * sizeof(double)));
    if (out == nullptr) return draken_error_sentinel("allocation failed");
    for (uint32_t i = 0; i < n; ++i) {
        if (!fk_row_valid(v, i)) { out[i] = 0.0; continue; }
        double x = fk_read_double(v, i);
        double scale = 1.0;
        if (dg != nullptr) {
            int64_t d = 0;
            if (!fk_row_valid(dg, i) || !fk_read_digits(dg, i, d)) {
                draken_free(out);
                return draken_error_sentinel_fmt("%s: integer digits required", who);
            }
            scale = std::pow(10.0, static_cast<double>(d));
        }
        out[i] = fk_round_dbl_value(x, scale, op);
    }
    return fk_numeric_result(v, out, n, DRAKEN_FLOAT64);
}

}  // namespace

extern "C" {

// ABS(num) -> same as `num` (catalog contract).
//   unsigned : |x| == x, so gather at the operand's own width — never widen.
//   DECIMAL  : |unscaled| IS the unscaled |value|, so the arithmetic is scale-free,
//              but the result must be tagged DECIMAL(p, s). VecResult carries the
//              descriptor out; the kernel cannot read it off the input vector, so it
//              comes from the bind-time ctx and a DECIMAL operand without one fails.
VecResult draken_abs(void* ctx, const DrakenVector* const* args, uint32_t nargs) {
    if (nargs != 1) return draken_error_sentinel("draken_abs: expected 1 argument");
    const DrakenVector* v = args[0];
    uint32_t n = v->length;

    if (fk_is_unsigned_int(v->type)) {
        switch (v->type) {
            case DRAKEN_UINT8:  return fk_gather_dense<uint8_t>(v, n, DRAKEN_UINT8);
            case DRAKEN_UINT16: return fk_gather_dense<uint16_t>(v, n, DRAKEN_UINT16);
            case DRAKEN_UINT32: return fk_gather_dense<uint32_t>(v, n, DRAKEN_UINT32);
            default:            return fk_gather_dense<uint64_t>(v, n, DRAKEN_UINT64);
        }
    }

    if (v->type == DRAKEN_DECIMAL) {
        if (ctx == nullptr) {
            return draken_error_sentinel(
                "draken_abs: DECIMAL operand needs its bind-time scale context");
        }
        const auto* c = static_cast<const binary_op_ctx*>(ctx);
        VecResult r;
        if (draken_is_compressed(v)) {
            const int64_t* vals = static_cast<const int64_t*>(v->data);
            r = kernel_map_compressed<int64_t>(v, DRAKEN_DECIMAL, [vals](uint32_t j) {
                return vals[j] < 0 ? -vals[j] : vals[j];
            });
        } else {
            auto* out = static_cast<int64_t*>(draken_malloc((n > 0 ? n : 1) * sizeof(int64_t)));
            if (out == nullptr) return draken_error_sentinel("allocation failed");
            for (uint32_t i = 0; i < n; ++i) {
                if (!fk_row_valid(v, i)) { out[i] = 0; continue; }
                int64_t raw = fk_read_int64(v, i);
                out[i] = raw < 0 ? -raw : raw;
            }
            r = fk_numeric_result(v, out, n, DRAKEN_DECIMAL);
        }
        if (r.data == nullptr) return r;
        r.dec_precision = c->result_precision;
        r.dec_scale = c->result_scale;
        return r;
    }

    if (v->type == DRAKEN_INT64) {
        // |INT64_MIN| = 2^63 does not fit: FAILS LOUD like every other INT64
        // overflow (ops/int64_checked.h), never wraps. Only LIVE rows are read —
        // NULL slots (arbitrary data) are skipped, and iterating logical rows
        // through the selection never touches a dead dict entry. INT8/16/32
        // widen to INT64 below and cannot overflow.
        if (draken_is_compressed(v)) {
            const int64_t* vals = static_cast<const int64_t*>(v->data);
            return kernel_map_compressed_live<int64_t>(v, DRAKEN_INT64,
                [vals](uint32_t j, int64_t* o) -> const char* {
                    if (vals[j] == INT64_MIN)
                        return "INT64 absolute value overflow: exact integer result exceeds INT64 "
                               "— fail loud, never a wrapped answer";
                    *o = vals[j] < 0 ? -vals[j] : vals[j];
                    return nullptr;
                });
        }
        auto* out = static_cast<int64_t*>(draken_malloc((n > 0 ? n : 1) * sizeof(int64_t)));
        if (out == nullptr) return draken_error_sentinel("allocation failed");
        for (uint32_t i = 0; i < n; ++i) {
            if (!fk_row_valid(v, i)) { out[i] = 0; continue; }
            const int64_t x = fk_read_int64(v, i);
            if (x == INT64_MIN) {
                draken_free(out);
                return draken_error_sentinel(
                    "INT64 absolute value overflow: exact integer result exceeds INT64 "
                    "— fail loud, never a wrapped answer");
            }
            out[i] = x < 0 ? -x : x;
        }
        return fk_numeric_result(v, out, n, DRAKEN_INT64);
    }

    return fk_unary_numeric(args, nargs, "draken_abs",
                            [](int64_t x) { return x < 0 ? -x : x; },
                            [](double x) { return std::fabs(x); }, false);
}

// SIGN(num) -> INTEGER (catalog contract). Scale-invariant for DECIMAL, so no ctx:
// fk_read_int64 hands back the unscaled int64 and sign(unscaled) == sign(value).
// Unsigned must not reach fk_unary_numeric (no UINT64 arm in fk_read_int64, so a
// value above INT64_MAX would read negative and report -1).
VecResult draken_sign(void* /*ctx*/, const DrakenVector* const* args, uint32_t nargs) {
    if (nargs != 1) return draken_error_sentinel("draken_sign: expected 1 argument");
    const DrakenVector* v = args[0];

    if (fk_is_unsigned_int(v->type)) {
        if (draken_is_compressed(v))
            return kernel_map_compressed<int64_t>(v, DRAKEN_INT64, [v](uint32_t j) -> int64_t {
                return fk_read_uint64_at(v, j) != 0u ? 1 : 0;
            });
        uint32_t n = v->length;
        auto* out = static_cast<int64_t*>(draken_malloc((n > 0 ? n : 1) * sizeof(int64_t)));
        if (out == nullptr) return draken_error_sentinel("allocation failed");
        for (uint32_t i = 0; i < n; ++i) {
            out[i] = fk_row_valid(v, i) ? (fk_read_uint64(v, i) != 0u ? 1 : 0) : 0;
        }
        return fk_numeric_result(v, out, n, DRAKEN_INT64);
    }

    return fk_unary_numeric(args, nargs, "draken_sign",
                            [](int64_t x) -> int64_t { return (x > 0) - (x < 0); },
                            [](double x) -> double { return (x > 0.0) - (x < 0.0); },
                            true);
}

// SQRT(num) -> FLOAT (catalog contract). DECIMAL needs the ACTUAL value, so unlike
// SIGN it cannot work off the unscaled int64: sqrt(unscaled) != sqrt(value). The
// operand's scale arrives via the bind-time ctx; without one it fails loud.
VecResult draken_sqrt(void* ctx, const DrakenVector* const* args, uint32_t nargs) {
    if (nargs != 1) return draken_error_sentinel("draken_sqrt: expected 1 argument");
    const DrakenVector* v = args[0];
    if (!fk_is_numeric(v->type))
        return fk_reject_operand(v, "draken_sqrt");
    uint32_t n = v->length;

    double dec_unscale = 1.0;
    if (v->type == DRAKEN_DECIMAL) {
        if (ctx == nullptr) {
            return draken_error_sentinel(
                "draken_sqrt: DECIMAL operand needs its bind-time scale context");
        }
        dec_unscale = std::pow(
            10.0, -static_cast<double>(static_cast<const binary_op_ctx*>(ctx)->left_scale));
    }

    if (draken_is_compressed(v)) {
        if (v->type == DRAKEN_DECIMAL)
            return kernel_map_compressed<double>(v, DRAKEN_FLOAT64, [v, dec_unscale](uint32_t j) {
                return std::sqrt(static_cast<double>(fk_read_int64_at(v, j)) * dec_unscale);
            });
        return kernel_map_compressed<double>(v, DRAKEN_FLOAT64, [v](uint32_t j) {
            return std::sqrt(fk_read_double_at(v, j));
        });
    }

    auto* out = static_cast<double*>(draken_malloc((n > 0 ? n : 1) * sizeof(double)));
    if (out == nullptr) return draken_error_sentinel("allocation failed");
    if (v->type == DRAKEN_DECIMAL) {
        for (uint32_t i = 0; i < n; ++i) {
            out[i] = fk_row_valid(v, i)
                ? std::sqrt(static_cast<double>(fk_read_int64(v, i)) * dec_unscale) : 0.0;
        }
    } else {
        for (uint32_t i = 0; i < n; ++i) {
            out[i] = fk_row_valid(v, i) ? std::sqrt(fk_read_double(v, i)) : 0.0;
        }
    }
    return fk_numeric_result(v, out, n, DRAKEN_FLOAT64);
}

VecResult draken_round(void* ctx, const DrakenVector* const* args, uint32_t nargs) {
    return fk_round_family(ctx, args, nargs, "draken_round", 0);
}

VecResult draken_floor(void* ctx, const DrakenVector* const* args, uint32_t nargs) {
    return fk_round_family(ctx, args, nargs, "draken_floor", 1);
}

VecResult draken_ceiling(void* ctx, const DrakenVector* const* args, uint32_t nargs) {
    return fk_round_family(ctx, args, nargs, "draken_ceiling", 2);
}

}  // extern "C"

// ---------------------------------------------------------------------------
// EXTRACT(part FROM date/timestamp) — draken_date_part
// ---------------------------------------------------------------------------

namespace {

// Part ids — bind-time contract with compiled_expression.pyx (_EXTRACT_PARTS);
// carried in binary_op_ctx.op_code. The operand's TimestampUnit (0=s,1=ms,
// 2=us,3=ns) rides in left_unit; DATE32 operands ignore it (days).
enum {
    FK_PART_YEAR = 1, FK_PART_MONTH = 2, FK_PART_DAY = 3, FK_PART_QUARTER = 4,
    FK_PART_HOUR = 5, FK_PART_MINUTE = 6, FK_PART_SECOND = 7,
};

inline int64_t fk_floor_div(int64_t a, int64_t b) {
    int64_t q = a / b, r = a % b;
    return (r != 0 && ((r < 0) != (b < 0))) ? q - 1 : q;
}

// Howard Hinnant's civil-from-days (proleptic Gregorian, days since 1970-01-01).
struct fk_civil { int64_t y; unsigned m; unsigned d; };
inline fk_civil fk_civil_from_days(int64_t z) {
    z += 719468;
    const int64_t era = (z >= 0 ? z : z - 146096) / 146097;
    const unsigned doe = static_cast<unsigned>(z - era * 146097);
    const unsigned yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    const int64_t y = static_cast<int64_t>(yoe) + era * 400;
    const unsigned doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    const unsigned mp = (5 * doy + 2) / 153;
    const unsigned d = doy - (153 * mp + 2) / 5 + 1;
    const unsigned m = mp < 10 ? mp + 3 : mp - 9;
    return {y + (m <= 2), m, d};
}

// Inverse: days since 1970-01-01 for a proleptic-Gregorian y/m/d.
inline int64_t fk_days_from_civil(int64_t y, unsigned m, unsigned d) {
    y -= m <= 2;
    const int64_t era = (y >= 0 ? y : y - 399) / 400;
    const unsigned yoe = static_cast<unsigned>(y - era * 400);
    const unsigned doy = (153 * (m > 2 ? m - 3 : m + 9) + 2) / 5 + d - 1;
    const unsigned doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    return era * 146097 + static_cast<int64_t>(doe) - 719468;
}

// One TIMESTAMP64 value's part, unit divisor and part fixed at compile time (the
// divides become multiply-shifts and the part switch disappears).
template <int64_t DIV, int PART>
inline int64_t fk_ts_part(int64_t x) {
    const int64_t secs = fk_floor_div(x, DIV);
    const int64_t days = fk_floor_div(secs, 86400);
    const int64_t sod = secs - days * 86400;   // seconds-of-day
    if constexpr (PART == FK_PART_YEAR) return fk_civil_from_days(days).y;
    else if constexpr (PART == FK_PART_MONTH) return fk_civil_from_days(days).m;
    else if constexpr (PART == FK_PART_DAY) return fk_civil_from_days(days).d;
    else if constexpr (PART == FK_PART_QUARTER) return (fk_civil_from_days(days).m - 1) / 3 + 1;
    else if constexpr (PART == FK_PART_HOUR) return sod / 3600;
    else if constexpr (PART == FK_PART_MINUTE) return (sod / 60) % 60;
    else return sod % 60;   // FK_PART_SECOND
}

// Every row's part through the uniform data[selection[i]] access; NULL rows read
// their slot like any other (the caller zeroes them).
template <int64_t DIV, int PART>
void fk_ts_part_rows(const DrakenVector* v, int64_t* out, uint32_t n) {
    const int64_t* d = static_cast<const int64_t*>(v->data);
    const uint32_t* sel = v->selection;
    for (uint32_t i = 0; i < n; ++i) out[i] = fk_ts_part<DIV, PART>(d[sel[i]]);
}

template <int64_t DIV>
void fk_ts_part_rows_unit(const DrakenVector* v, int part, int64_t* out, uint32_t n) {
    switch (part) {
        case FK_PART_YEAR:    fk_ts_part_rows<DIV, FK_PART_YEAR>(v, out, n); break;
        case FK_PART_MONTH:   fk_ts_part_rows<DIV, FK_PART_MONTH>(v, out, n); break;
        case FK_PART_DAY:     fk_ts_part_rows<DIV, FK_PART_DAY>(v, out, n); break;
        case FK_PART_QUARTER: fk_ts_part_rows<DIV, FK_PART_QUARTER>(v, out, n); break;
        case FK_PART_HOUR:    fk_ts_part_rows<DIV, FK_PART_HOUR>(v, out, n); break;
        case FK_PART_MINUTE:  fk_ts_part_rows<DIV, FK_PART_MINUTE>(v, out, n); break;
        default:              fk_ts_part_rows<DIV, FK_PART_SECOND>(v, out, n); break;
    }
}

// TRUNC part ids (bind-time contract with compiled_expression.pyx _TRUNC_PARTS).
enum {
    FK_TR_SECOND = 1, FK_TR_MINUTE = 2, FK_TR_HOUR = 3, FK_TR_DAY = 4,
    FK_TR_WEEK = 5, FK_TR_MONTH = 6, FK_TR_QUARTER = 7, FK_TR_YEAR = 8,
};

}  // namespace

extern "C" {

VecResult draken_date_part(void* ctx, const DrakenVector* const* args, uint32_t nargs) {
    if (nargs != 1)
        return draken_error_sentinel("draken_date_part: expected 1 argument");
    if (ctx == nullptr)
        return draken_error_sentinel("draken_date_part: missing bind-time ctx (part id)");
    const auto* c = static_cast<const binary_op_ctx*>(ctx);
    const int part = c->op_code;
    const DrakenVector* v = args[0];
    if (v->type != DRAKEN_DATE32 && v->type != DRAKEN_TIMESTAMP64)
        return draken_error_sentinel("draken_date_part: DATE/TIMESTAMP input required");
    if (v->type == DRAKEN_DATE32 &&
        (part == FK_PART_HOUR || part == FK_PART_MINUTE || part == FK_PART_SECOND))
        return draken_error_sentinel("draken_date_part: sub-day part of a DATE");

    static const int64_t unit_div[4] = {1, 1000, 1000000, 1000000000};
    const int64_t div = unit_div[c->left_unit & 3];

    if (part < FK_PART_YEAR || part > FK_PART_SECOND)
        return draken_error_sentinel("draken_date_part: unsupported part id");
    // One value's part — shared by the compressed (per value) and row loops.
    auto part_of = [v, div, part](uint32_t phys) -> int64_t {
        int64_t days, sod = 0;   // sod = seconds-of-day
        if (v->type == DRAKEN_DATE32) {
            days = static_cast<const int32_t*>(v->data)[phys];
        } else {
            int64_t secs = fk_floor_div(static_cast<const int64_t*>(v->data)[phys], div);
            days = fk_floor_div(secs, 86400);
            sod = secs - days * 86400;
        }
        switch (part) {
            case FK_PART_YEAR:    return fk_civil_from_days(days).y;
            case FK_PART_MONTH:   return fk_civil_from_days(days).m;
            case FK_PART_DAY:     return fk_civil_from_days(days).d;
            case FK_PART_QUARTER: return (fk_civil_from_days(days).m - 1) / 3 + 1;
            case FK_PART_HOUR:    return sod / 3600;
            case FK_PART_MINUTE:  return (sod / 60) % 60;
            default:              return sod % 60;   // FK_PART_SECOND (range checked above)
        }
    };
    if (draken_is_compressed(v))
        return kernel_map_compressed<int64_t>(v, DRAKEN_INT64, part_of);
    uint32_t n = v->length;
    auto* out = static_cast<int64_t*>(draken_malloc((n > 0 ? n : 1) * sizeof(int64_t)));
    if (out == nullptr) return draken_error_sentinel("allocation failed");
    if (v->type == DRAKEN_TIMESTAMP64) {
        switch (c->left_unit & 3) {
            case 0:  fk_ts_part_rows_unit<1>(v, part, out, n); break;
            case 1:  fk_ts_part_rows_unit<1000>(v, part, out, n); break;
            case 2:  fk_ts_part_rows_unit<1000000>(v, part, out, n); break;
            default: fk_ts_part_rows_unit<1000000000>(v, part, out, n); break;
        }
        if (v->validity != nullptr)
            for (uint32_t i = 0; i < n; ++i)
                if (!fk_row_valid(v, i)) out[i] = 0;
    } else {
        for (uint32_t i = 0; i < n; ++i)
            out[i] = fk_row_valid(v, i) ? part_of(v->selection[i]) : 0;
    }
    return fk_numeric_result(v, out, n, DRAKEN_INT64);
}

// TRUNC(ts, unit) — floor a TIMESTAMP64 to the unit boundary; result is the same
// TIMESTAMP64 (unit preserved). ctx=binary_op_ctx: op_code=trunc part id,
// left_unit=operand TimestampUnit (0=s,1=ms,2=us,3=ns). A DATE32 operand is read as
// the TIMESTAMP64 at the start of its day, in left_unit — TRUNC(DATE) is a TIMESTAMP.
VecResult draken_date_trunc(void* ctx, const DrakenVector* const* args, uint32_t nargs) {
    if (nargs != 1) return draken_error_sentinel("draken_date_trunc: expected 1 argument");
    if (ctx == nullptr) return draken_error_sentinel("draken_date_trunc: missing ctx");
    const auto* c = static_cast<const binary_op_ctx*>(ctx);
    const int part = c->op_code;
    const DrakenVector* v = args[0];
    if (v->type != DRAKEN_TIMESTAMP64 && v->type != DRAKEN_DATE32)
        return draken_error_sentinel("draken_date_trunc: DATE or TIMESTAMP input required");
    const bool is_date = v->type == DRAKEN_DATE32;

    // A compressed operand truncates each of its data_length values once and the
    // result keeps the operand's encoding; a dense operand truncates per row.
    const bool comp = draken_is_compressed(v);
    const uint32_t n = v->length;
    const uint32_t cnt = comp ? v->data_length : n;
    auto* out = static_cast<int64_t*>(draken_malloc((cnt > 0 ? cnt : 1) * sizeof(int64_t)));
    if (out == nullptr) return draken_error_sentinel("allocation failed");
    // Sub-second ticks per second is a compile-time constant per unit, so the
    // floor divisions below are multiply-high + shift, not a divide per row.
    const int64_t* const src = static_cast<const int64_t*>(v->data);
    const int32_t* const src_days = static_cast<const int32_t*>(v->data);
    const uint32_t* const sel = v->selection;
    const bool ok = ta_with_ticks_per_second(static_cast<int>(c->left_unit & 3),
                                             [v, src, src_days, is_date, sel, out, cnt, comp, part](auto k) {
      constexpr int64_t sub = decltype(k)::value;
      for (uint32_t i = 0; i < cnt; ++i) {
        if (!comp && !fk_row_valid(v, i)) { out[i] = 0; continue; }
        const uint32_t at = comp ? i : sel[i];
        int64_t raw = is_date ? static_cast<int64_t>(src_days[at]) * 86400 * sub : src[at];
        int64_t secs = fk_floor_div(raw, sub);          // whole seconds since epoch
        int64_t sub_ticks = raw - secs * sub;            // preserved-then-dropped
        int64_t days = fk_floor_div(secs, 86400);
        int64_t sod = secs - days * 86400;               // seconds-of-day
        int64_t tsecs;                                   // truncated whole seconds
        switch (part) {
            case FK_TR_SECOND: tsecs = secs; break;
            case FK_TR_MINUTE: tsecs = secs - (sod % 60); break;
            case FK_TR_HOUR:   tsecs = secs - (sod % 3600); break;
            case FK_TR_DAY:    tsecs = days * 86400; break;
            case FK_TR_WEEK: {   // ISO week: back up to Monday (1970-01-01 = Thursday)
                int64_t dow = ((days % 7) + 7 + 3) % 7;  // 0 = Monday
                tsecs = (days - dow) * 86400; break;
            }
            case FK_TR_MONTH: {
                fk_civil cv = fk_civil_from_days(days);
                tsecs = fk_days_from_civil(cv.y, cv.m, 1) * 86400; break;
            }
            case FK_TR_QUARTER: {
                fk_civil cv = fk_civil_from_days(days);
                unsigned qm = ((cv.m - 1) / 3) * 3 + 1;
                tsecs = fk_days_from_civil(cv.y, qm, 1) * 86400; break;
            }
            case FK_TR_YEAR: {
                fk_civil cv = fk_civil_from_days(days);
                tsecs = fk_days_from_civil(cv.y, 1, 1) * 86400; break;
            }
            default:
                return false;
        }
        (void)sub_ticks;
        out[i] = tsecs * sub;   // back into the operand's unit; sub-second dropped
      }
      return true;
    });
    if (!ok) {
        draken_free(out);
        return draken_error_sentinel("draken_date_trunc: unsupported unit");
    }
    VecResult r{};
    if (comp) {
        r.data = out; r.type = DRAKEN_TIMESTAMP64; r.validity_embedded = 0u;
        try {
            kernel_preserve_shape(r, v);
        } catch (...) {
            draken_free(out);
            return draken_error_sentinel("allocation failed");
        }
    } else {
        r = fk_numeric_result(v, out, n, DRAKEN_TIMESTAMP64);
    }
    // fk_numeric_result leaves ts_unit at its VecResult default (0xFF = unset),
    // which vecresult_to_owner() (draken_native.cpp) reads as "no LogicalType" —
    // the result would silently lose its logical_type_unit descriptor (a hard
    // error the next time anything reads TimestampUnit off it, e.g. a further
    // DATE_TRUNC/EXTRACT/DATEDIFF). The trunc preserves the operand's unit
    // (see the comment above: `out[i] = tsecs * sub` stays in that unit).
    if (r.data != nullptr) r.ts_unit = c->left_unit;
    return r;
}

}  // extern "C"

// ---------------------------------------------------------------------------
// CASE / IIF blend — draken_if_then_else(mask, then, else)
// ---------------------------------------------------------------------------

namespace {

// THE canonical width (core/buffers.h), not a private table. The private one
// this replaces listed only the SIGNED types, so every unsigned branch reported
// width 0 and the blend refused outright: CASE ... THEN CAST(x AS UINT32) died
// with "unsupported branch type" on the runtime path (and an IPv4 column, being
// UINT32, with it). The blend below is a type-agnostic memcpy of `es` bytes, so
// there is nothing signedness-specific about it — only the table was wrong.
// 0 still means "no flat per-element width" (bool and the string family are
// handled by their own blocks above) and is still refused.
inline size_t fk_fixed_elem_size(DrakenType t) {
    return draken_type_fixed_itemsize(t);
}

}  // namespace

extern "C" {

// A branch materialised as DRAKEN_NULL (a typed NULL literal — e.g. an implicit
// CASE ELSE, or a literal ELSE/THEN of NULL) has no `data`/`selection` to read:
// per its contract ("no data, no validity") every row is invalid. Treat it as
// invalid UNCONDITIONALLY, never call fk_row_valid or dereference its buffers.
inline bool fk_ite_branch_valid(const DrakenVector* v, bool is_null_branch, uint32_t row) {
    return !is_null_branch && fk_row_valid(v, row);
}

// SQL CASE semantics: a NULL condition row selects the else branch; the output
// row's validity is the CHOSEN branch's validity. Non-NULL branch types must
// already match (bind-time literal coercion in the plan compiler) — never
// coerced here. A DRAKEN_NULL branch (typed-NULL literal that lost its type —
// see `_materialise_constant_literal`'s comment: only VARCHAR family keeps a
// typed null) is the one exception: it pairs with ANY other branch type and
// contributes only invalidity, never data.
VecResult draken_if_then_else(void* /*ctx*/, const DrakenVector* const* args, uint32_t nargs) {
    if (nargs != 3)
        return draken_error_sentinel("draken_if_then_else: expected 3 arguments");
    const DrakenVector* m = args[0];
    const DrakenVector* a = args[1];
    const DrakenVector* b = args[2];
    if (m->type != DRAKEN_BOOL)
        return draken_error_sentinel("draken_if_then_else: condition must be BOOLEAN");

    const bool a_isnull = (a->type == DRAKEN_NULL);
    const bool b_isnull = (b->type == DRAKEN_NULL);
    if (a_isnull && b_isnull) {
        // CASE WHEN ... THEN NULL ELSE NULL END (or equivalent) — every row is
        // NULL regardless of the condition, and neither branch has a real type
        // to borrow (SQL narrows an all-NULL expression's declared type at bind
        // time; this kernel never sees that type). `VecResult.data == nullptr`
        // is the ABI's ERROR sentinel (see _dv_function_kernel_c) — a genuine
        // all-NULL SUCCESS must never use it: allocate a
        // real dummy buffer of a concrete placeholder type (content is never
        // read — every row is marked invalid) instead of the DRAKEN_NULL tag.
        uint32_t n = m->length;
        auto* out_data = static_cast<int64_t*>(draken_malloc((n > 0 ? n : 1) * sizeof(int64_t)));
        if (out_data == nullptr) return draken_error_sentinel("allocation failed");
        const size_t nb = (static_cast<size_t>(n) + 7) / 8;
        auto* out_validity = static_cast<uint8_t*>(draken_malloc(nb > 0 ? nb : 1));
        if (out_validity == nullptr) { draken_free(out_data); return draken_error_sentinel("allocation failed"); }
        std::memset(out_validity, 0, nb > 0 ? nb : 1);
        VecResult r{};
        r.data = out_data;
        r.validity = out_validity;
        r.selection = draken_identity_sel(n);
        r.owns_selection = false;
        r.data_length = n;
        r.length = n;
        r.type = DRAKEN_INT64;
        r.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
        return r;
    }
    // Dispatch (family selection, output-type decisions) always uses the REAL
    // side's type when the other is a null branch — the blend loops below never
    // read the null branch's data, only its (unconditional) invalidity.
    const DrakenType a_eff = a_isnull ? b->type : a->type;
    const DrakenType b_eff = b_isnull ? a->type : b->type;
    const bool force_validity = a_isnull || b_isnull;

    // String code-space blend (compressed_helpers.h): when both branches are
    // compressed (or a typed NULL), a string result is a dictionary over [then
    // values, else values] with code = base[k] + branch.selection[row]. Same
    // chooser as the row loops. Fixed-width and BOOL results stay dense (measured).
    const DrakenVector* ite_br[2] = {a, b};
    const auto* ite_mbits = static_cast<const uint8_t*>(m->data);
    auto ite_pick = [&](uint32_t i) -> int {
        bool cond = false;
        if (fk_row_valid(m, i)) {
            uint32_t mp = m->selection[i];
            cond = (ite_mbits[mp >> 3] >> (mp & 7)) & 1u;
        }
        const int k = cond ? 0 : 1;
        return fk_ite_branch_valid(ite_br[k], k == 0 ? a_isnull : b_isnull, i) ? k : -1;
    };
    uint32_t ite_base[2];

    // STRING branches: blend into one canonical consolidated block. A mixed
    // {VARCHAR, NVARCHAR} pair widens to NVARCHAR (ASCII is valid UTF-8 —
    // exact); VARBINARY only pairs with VARBINARY (fail loud otherwise).
    if (fk_is_string(a_eff) && fk_is_string(b_eff)) {
        DrakenType s_t;
        if (a_eff == b_eff) {
            s_t = a_eff;
        } else if ((a_eff == DRAKEN_VARCHAR && b_eff == DRAKEN_NVARCHAR) ||
                   (a_eff == DRAKEN_NVARCHAR && b_eff == DRAKEN_VARCHAR)) {
            s_t = DRAKEN_NVARCHAR;
        } else {
            return draken_error_sentinel_fmt(
                "draken_if_then_else: VARBINARY branch paired with a text branch "
                "(THEN type %d, ELSE type %d)", (int)a->type, (int)b->type);
        }
        if (const uint32_t total = kernel_blend_bases(ite_br, 2u, m->length, ite_base))
            return kernel_blend_string(ite_br, 2u, m->length, ite_base, total, s_t, ite_pick,
                                       "draken_if_then_else");
        const auto* asa = a_isnull ? nullptr : static_cast<const DrakenStringArena*>(a->data);
        const auto* bsa = b_isnull ? nullptr : static_cast<const DrakenStringArena*>(b->data);
        const auto* smbits = static_cast<const uint8_t*>(m->data);
        uint32_t sn = m->length;
        const int want_validity =
            (force_validity || a->validity != nullptr || b->validity != nullptr) ? 1 : 0;
        // Pass 1: long-form byte total of the CHOSEN branch per row.
        size_t arena_len = 0;
        for (uint32_t i = 0; i < sn; ++i) {
            bool cond = false;
            if (fk_row_valid(m, i)) {
                uint32_t mp = m->selection[i];
                cond = (smbits[mp >> 3] >> (mp & 7)) & 1u;
            }
            const DrakenVector* src = cond ? a : b;
            if (!fk_ite_branch_valid(src, cond ? a_isnull : b_isnull, i)) continue;
            const auto* sa = cond ? asa : bsa;
            uint32_t len = str_length(&sa->slots[src->selection[i]]);
            if (len > STR_INLINE_MAX) arena_len += len;
        }
        DrakenStringSlot* slots;
        uint8_t* arena;
        uint8_t* svalidity;
        uint8_t* block = vecresult_string_block_alloc(sn, arena_len, want_validity,
                                                      &slots, &arena, &svalidity);
        if (block == nullptr)
            return draken_error_sentinel("draken_if_then_else: allocation failed");
        if (want_validity) {
            size_t vb = (static_cast<size_t>(sn) + 7) / 8;
            std::memset(svalidity, 0xFF, vb > 0 ? vb : 1);
        }
        size_t arena_pos = 0;
        for (uint32_t i = 0; i < sn; ++i) {
            bool cond = false;
            if (fk_row_valid(m, i)) {
                uint32_t mp = m->selection[i];
                cond = (smbits[mp >> 3] >> (mp & 7)) & 1u;
            }
            const DrakenVector* src = cond ? a : b;
            if (!fk_ite_branch_valid(src, cond ? a_isnull : b_isnull, i)) {
                std::memset(&slots[i], 0, sizeof(DrakenStringSlot));
                svalidity[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7)));
                continue;
            }
            const auto* sa = cond ? asa : bsa;
            const DrakenStringSlot* sslot = &sa->slots[src->selection[i]];
            const uint8_t* bytes = str_data(sslot, sa->arena);
            uint32_t len = str_length(sslot);
            if (len <= STR_INLINE_MAX) {
                str_init_inline(&slots[i], bytes, len);
            } else {
                uint8_t* dst = arena + arena_pos;
                std::memcpy(dst, bytes, len);
                str_init_extern(&slots[i], dst, len,
                                static_cast<uint32_t>(arena_pos));
                arena_pos += len;
            }
        }
        return vecresult_from_string_block(block, sn, arena_len, want_validity, s_t);
    }

    // BOOL branches: bit-packed, not a fixed-width element array — blend bit by
    // bit rather than through the memcpy path below (which assumes `es` bytes
    // per row). Mirrors the STRING block's per-row cond-select shape.
    if (a_eff == DRAKEN_BOOL && b_eff == DRAKEN_BOOL) {
        uint32_t bn = m->length;
        size_t bnb = (static_cast<size_t>(bn) + 7) / 8;
        auto* bout = static_cast<uint8_t*>(draken_malloc(bnb > 0 ? bnb : 1));
        if (bout == nullptr) return draken_error_sentinel("allocation failed");
        std::memset(bout, 0, bnb > 0 ? bnb : 1);
        uint8_t* bvalidity = nullptr;
        if (force_validity || a->validity != nullptr || b->validity != nullptr) {
            bvalidity = static_cast<uint8_t*>(draken_malloc(bnb > 0 ? bnb : 1));
            if (bvalidity == nullptr) { draken_free(bout); return draken_error_sentinel("allocation failed"); }
            std::memset(bvalidity, 0xFF, bnb > 0 ? bnb : 1);
        }
        const auto* mbits = static_cast<const uint8_t*>(m->data);
        const auto* abits = a_isnull ? nullptr : static_cast<const uint8_t*>(a->data);
        const auto* bbits = b_isnull ? nullptr : static_cast<const uint8_t*>(b->data);
        for (uint32_t i = 0; i < bn; ++i) {
            bool cond = false;
            if (fk_row_valid(m, i)) {
                uint32_t mp = m->selection[i];
                cond = (mbits[mp >> 3] >> (mp & 7)) & 1u;
            }
            const DrakenVector* src = cond ? a : b;
            if (!fk_ite_branch_valid(src, cond ? a_isnull : b_isnull, i)) {
                if (bvalidity != nullptr)
                    bvalidity[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7)));
                continue;
            }
            const uint8_t* sbits = cond ? abits : bbits;
            uint32_t sp = src->selection[i];
            if ((sbits[sp >> 3] >> (sp & 7)) & 1u)
                bout[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
        }
        VecResult br{};
        br.data = bout;
        br.validity = bvalidity;
        br.selection = draken_identity_sel(bn);
        br.owns_selection = false;
        br.data_length = bn;
        br.length = bn;
        br.type = DRAKEN_BOOL;
        br.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
        return br;
    }

    DrakenType out_t = a_eff;
    bool widen = false;   // DECIMAL (int64 tier) side sign-extends to int128
    if (a_eff != b_eff) {
        // DECIMAL literal branches cannot materialize at the int128 tier, so a
        // {DECIMAL, DECIMAL128} pair is legitimate — the plan compiler
        // guarantees equal scales (raw-domain widening is then exact).
        if ((a_eff == DRAKEN_DECIMAL && b_eff == DRAKEN_DECIMAL128) ||
            (a_eff == DRAKEN_DECIMAL128 && b_eff == DRAKEN_DECIMAL)) {
            out_t = DRAKEN_DECIMAL128;
            widen = true;
        } else {
            return draken_error_sentinel_fmt(
                "draken_if_then_else: branch types differ (%d vs %d) — bind-time "
                "coercion missing", (int)a_eff, (int)b_eff);
        }
    }
    size_t es = fk_fixed_elem_size(out_t);
    if (es == 0)
        return draken_error_sentinel("draken_if_then_else: unsupported branch type");

    uint32_t n = m->length;
    auto* out = static_cast<uint8_t*>(draken_malloc((n > 0 ? n : 1) * es));
    if (out == nullptr) return draken_error_sentinel("allocation failed");
    uint8_t* validity = nullptr;
    if (force_validity || a->validity != nullptr || b->validity != nullptr) {
        size_t vb = (static_cast<size_t>(n) + 7) / 8;
        validity = static_cast<uint8_t*>(draken_malloc(vb > 0 ? vb : 1));
        if (validity == nullptr) { draken_free(out); return draken_error_sentinel("allocation failed"); }
        std::memset(validity, 0xFF, vb > 0 ? vb : 1);
    }
    const auto* mbits = static_cast<const uint8_t*>(m->data);
    for (uint32_t i = 0; i < n; ++i) {
        bool cond = false;
        if (fk_row_valid(m, i)) {
            uint32_t mp = m->selection[i];
            cond = (mbits[mp >> 3] >> (mp & 7)) & 1u;
        }
        const DrakenVector* src = cond ? a : b;
        if (!fk_ite_branch_valid(src, cond ? a_isnull : b_isnull, i)) {
            validity[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7)));
            std::memset(out + static_cast<size_t>(i) * es, 0, es);
            continue;
        }
        if (widen && src->type == DRAKEN_DECIMAL) {
            __int128 w = static_cast<const int64_t*>(src->data)[src->selection[i]];
            std::memcpy(out + static_cast<size_t>(i) * es, &w, 16);
            continue;
        }
        std::memcpy(out + static_cast<size_t>(i) * es,
                    static_cast<const uint8_t*>(src->data)
                        + static_cast<size_t>(src->selection[i]) * es, es);
    }
    VecResult r{};
    r.data = out;
    r.validity = validity;
    r.selection = draken_identity_sel(n);
    r.owns_selection = false;
    r.data_length = n;
    r.length = n;
    r.type = out_t;
    r.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
    return r;
}

}  // extern "C"

// ---------------------------------------------------------------------------
// LIKE — draken_like(value, pattern), ctx.op_code: 0=LIKE 1=NOT LIKE 2=ILIKE 3=NOT ILIKE
// ---------------------------------------------------------------------------

namespace {

// fk_ascii_lower / fk_like_match now live in the shared glob_match.h so
// draken_like and draken_like_any share ONE implementation (§2). Thin aliases
// keep the existing call sites in this file unchanged.
inline uint8_t fk_ascii_lower(uint8_t c) { return draken_glob::ascii_lower(c); }
inline bool fk_like_match(const uint8_t* s, uint32_t sn, const uint8_t* p, uint32_t pn, bool ci) {
    return draken_glob::like_match(s, sn, p, pn, ci);
}
// ci_utf8 = ci && NVARCHAR haystack — Unicode codepoint fold instead of the
// ASCII byte fold above (draken_like's NVARCHAR+'_' guard already rejects
// the one shape this can't express — see call sites).
inline bool fk_like_match_ci(const uint8_t* s, uint32_t sn, const uint8_t* p, uint32_t pn,
                             bool ci, bool ci_utf8) {
    if (ci_utf8) return draken_utf8ci::like_match(s, sn, p, pn);
    return draken_glob::like_match(s, sn, p, pn, ci);
}

}  // namespace

extern "C" {

// STARTS_WITH / ENDS_WITH — the optimizer rewrites `LIKE 'x%'` → _STARTS_WITH,
// `LIKE '%x'` → _ENDS_WITH (CI variants for ILIKE; negation wraps in a NOT node,
// so no negate flag here). ctx.op_code bit1 = case-insensitive: ASCII byte-fold
// on VARCHAR, Unicode codepoint-fold (draken_utf8ci) on NVARCHAR.
VecResult fk_affix(void* ctx, const DrakenVector* const* args, uint32_t nargs,
                   bool suffix, const char* who) {
    if (nargs != 2) return draken_error_sentinel_fmt("%s: expected 2 arguments", who);
    const bool ci = (ctx != nullptr) && ((static_cast<const binary_op_ctx*>(ctx)->op_code & 2) != 0);
    const DrakenVector* v = args[0];
    const DrakenVector* p = args[1];
    if (v->type == DRAKEN_NULL || p->type == DRAKEN_NULL)
        return fk_null_bool(v, p);
    if (!fk_is_string(v->type) || !fk_is_string(p->type))
        return draken_error_sentinel_fmt("%s: string operands required", who);
    // VARBINARY is a legal case-insensitive subject: it folds ASCII, exactly as
    // VARCHAR does — only NVARCHAR takes the Unicode codepoint fold. Refusing it
    // here left ILIKE the odd one out of a family where LIKE, NOT LIKE, RLIKE and
    // NOT RLIKE all accept a VARBINARY subject, and where VARBINARY is already a
    // legal ILIKE *pattern*. See draken_like for the same lift.
    const bool ci_utf8 = ci && v->type == DRAKEN_NVARCHAR;
    const auto* vsa = static_cast<const DrakenStringArena*>(v->data);
    const auto* psa = static_cast<const DrakenStringArena*>(p->data);
    uint32_t n = v->length;
    size_t nb = (static_cast<size_t>(n) + 7) / 8;
    auto* out = static_cast<uint8_t*>(draken_malloc(nb > 0 ? nb : 1));
    if (out == nullptr) return draken_error_sentinel("allocation failed");
    std::memset(out, 0, nb > 0 ? nb : 1);
    uint8_t* validity = nullptr;
    if (v->validity != nullptr || p->validity != nullptr) {
        validity = static_cast<uint8_t*>(draken_malloc(nb > 0 ? nb : 1));
        if (validity == nullptr) { draken_free(out); return draken_error_sentinel("allocation failed"); }
        std::memset(validity, 0xFF, nb > 0 ? nb : 1);
    }
    // One affix verdict for one (haystack slot, affix) pair. Extracted so the
    // per-DISTINCT fast path below and the per-row path cannot drift apart — the
    // failure mode of duplicating it is a shape-dependent WRONG ANSWER, which is
    // exactly what §11 forbids of a fast path.
    auto affix_hit = [&](const DrakenStringSlot* vs, const DrakenStringSlot* ps) -> bool {
        const uint8_t* hay = str_data(vs, vsa->arena);
        const uint8_t* aff = str_data(ps, psa->arena);
        const uint32_t hlen = str_length(vs), alen = str_length(ps);
        if (alen > hlen) return false;
        if (ci_utf8) {
            // Codepoint-based: folded byte length isn't guaranteed equal to
            // the source, so this can't reuse the fixed byte-offset `base`
            // the ASCII/binary paths below rely on.
            return suffix ? draken_utf8ci::ends_with(hay, hlen, aff, alen)
                          : draken_utf8ci::starts_with(hay, hlen, aff, alen);
        }
        const uint8_t* base = suffix ? hay + (hlen - alen) : hay;
        if (!ci) return std::memcmp(base, aff, alen) == 0;
        for (uint32_t k = 0; k < alen; ++k)
            if (fk_ascii_lower(base[k]) != fk_ascii_lower(aff[k])) return false;
        return true;
    };

    if (draken_is_compressed(v) && draken_is_constant(p) && fk_row_valid(p, 0)) {
        // Dict/constant haystack, constant affix: one verdict per DISTINCT slot,
        // then scatter — data_length probes instead of length. Same gate and
        // structure as draken_contains, which already had this; without it an
        // ANCHORED match cost more than an unanchored one on the same column,
        // which is backwards for a strictly cheaper test.
        const DrakenStringSlot* ps = &psa->slots[p->selection[0]];
        std::vector<uint8_t> uhit(v->data_length > 0 ? v->data_length : 1, 0);
        for (uint32_t j = 0; j < v->data_length; ++j)
            uhit[j] = affix_hit(&vsa->slots[j], ps) ? 1 : 0;
        for (uint32_t i = 0; i < n; ++i) {
            if (!fk_row_valid(v, i)) {
                validity[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7)));
                continue;
            }
            if (uhit[v->selection[i]]) out[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
        }
    } else {
        for (uint32_t i = 0; i < n; ++i) {
            if (!fk_row_valid(v, i) || !fk_row_valid(p, i)) {
                validity[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7)));
                continue;
            }
            if (affix_hit(&vsa->slots[v->selection[i]], &psa->slots[p->selection[i]]))
                out[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
        }
    }
    VecResult r{};
    r.data = out; r.validity = validity; r.selection = draken_identity_sel(n);
    r.owns_selection = false; r.data_length = n; r.length = n;
    r.type = DRAKEN_BOOL; r.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
    return r;
}

VecResult draken_starts_with(void* ctx, const DrakenVector* const* args, uint32_t nargs) {
    return fk_affix(ctx, args, nargs, false, "draken_starts_with");
}
VecResult draken_ends_with(void* ctx, const DrakenVector* const* args, uint32_t nargs) {
    return fk_affix(ctx, args, nargs, true, "draken_ends_with");
}

// The needle form fk_contains_hit takes: ASCII-folded into `buf` for the
// VARCHAR / VARBINARY ILIKE search (simd_contains_ci folds only the haystack),
// the needle itself otherwise.
static inline const uint8_t* fk_contains_needle(const uint8_t* ndl, uint32_t nlen, bool ascii_ci,
                                                std::vector<uint8_t>& buf) {
    if (!ascii_ci) return ndl;
    buf.resize(nlen);
    for (uint32_t k = 0; k < nlen; ++k) buf[k] = fk_ascii_lower(ndl[k]);
    return buf.data();
}

// Single haystack/needle substring verdict: SIMD two-anchor search; ci = ASCII
// fold (`ndl` already folded by fk_contains_needle), or Unicode codepoint fold
// via draken_utf8ci::contains when ci_utf8.
static inline bool fk_contains_hit(const uint8_t* hay, uint32_t hlen,
                                   const uint8_t* ndl, uint32_t nlen, bool ci,
                                   bool ci_utf8) {
    if (nlen == 0) return true;
    if (nlen > hlen) return false;
    if (ci_utf8) return draken_utf8ci::contains(hay, hlen, ndl, nlen);
    if (!ci) return simd_contains_cs(hay, hlen, ndl, nlen);
    return simd_contains_ci(hay, hlen, ndl, nlen);
}

// CONTAINS — draken_contains(value, needle): the optimizer's InStr family
// (`LIKE '%x%'` rewritten to a plain substring test, no wildcard semantics).
// ctx.op_code: bit0 = negate, bit1 = case-insensitive (same encoding as LIKE).
// Compressed haystack + constant needle: probe each DISTINCT slot once, then
// scatter the per-slot verdicts (§11 fast path — bit-identical to the per-row
// scan). Otherwise per-row SIMD search; NULL row → NULL out.
VecResult draken_contains(void* ctx, const DrakenVector* const* args, uint32_t nargs) {
    if (nargs != 2)
        return draken_error_sentinel("draken_contains: expected 2 arguments");
    if (ctx == nullptr)
        return draken_error_sentinel("draken_contains: missing bind-time ctx (mode)");
    const int mode = static_cast<const binary_op_ctx*>(ctx)->op_code;
    const bool negate = (mode & 1) != 0;
    const bool ci = (mode & 2) != 0;
    const DrakenVector* v = args[0];
    const DrakenVector* p = args[1];
    if (v->type == DRAKEN_NULL || p->type == DRAKEN_NULL)
        return fk_null_bool(v, p);
    if (!fk_is_string(v->type) || !fk_is_string(p->type))
        return draken_error_sentinel("draken_contains: string operands required");
    // VARBINARY folds ASCII like VARCHAR — see draken_like for the ruling. This is
    // the `ILIKE '%x%'` rewrite target, so it has to lift with it or the binder
    // would accept a predicate the optimizer then rewrites into a refusal.
    const bool ci_utf8 = ci && v->type == DRAKEN_NVARCHAR;
    const bool ascii_ci = ci && !ci_utf8;
    std::vector<uint8_t> ndl_buf;   // the ASCII-folded needle (ascii_ci only)

    const auto* vsa = static_cast<const DrakenStringArena*>(v->data);
    const auto* psa = static_cast<const DrakenStringArena*>(p->data);
    uint32_t n = v->length;
    size_t nb = (static_cast<size_t>(n) + 7) / 8;
    auto* out = static_cast<uint8_t*>(draken_malloc(nb > 0 ? nb : 1));
    if (out == nullptr) return draken_error_sentinel("allocation failed");
    std::memset(out, 0, nb > 0 ? nb : 1);
    uint8_t* validity = nullptr;
    if (v->validity != nullptr || p->validity != nullptr) {
        validity = static_cast<uint8_t*>(draken_malloc(nb > 0 ? nb : 1));
        if (validity == nullptr) { draken_free(out); return draken_error_sentinel("allocation failed"); }
        std::memset(validity, 0xFF, nb > 0 ? nb : 1);
    }
    if (draken_is_compressed(v) && draken_is_constant(p) && fk_row_valid(p, 0)) {
        // dict/constant haystack, constant needle: one verdict per DISTINCT slot.
        const DrakenStringSlot* ps = &psa->slots[p->selection[0]];
        const uint32_t nlen = str_length(ps);
        const uint8_t* ndl = fk_contains_needle(str_data(ps, psa->arena), nlen, ascii_ci, ndl_buf);
        std::vector<uint8_t> uhit(v->data_length > 0 ? v->data_length : 1, 0);
        for (uint32_t j = 0; j < v->data_length; ++j) {
            const DrakenStringSlot* vs = &vsa->slots[j];
            bool hit = fk_contains_hit(str_data(vs, vsa->arena), str_length(vs),
                                       ndl, nlen, ci, ci_utf8);
            uhit[j] = (hit != negate) ? 1 : 0;
        }
        for (uint32_t i = 0; i < n; ++i) {
            if (!fk_row_valid(v, i)) {
                validity[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7)));
                continue;
            }
            if (uhit[v->selection[i]])
                out[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
        }
    } else {
        for (uint32_t i = 0; i < n; ++i) {
            if (!fk_row_valid(v, i) || !fk_row_valid(p, i)) {
                validity[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7)));
                continue;
            }
            const DrakenStringSlot* vs = &vsa->slots[v->selection[i]];
            const DrakenStringSlot* ps = &psa->slots[p->selection[i]];
            const uint32_t nlen = str_length(ps);
            bool hit = fk_contains_hit(
                str_data(vs, vsa->arena), str_length(vs),
                fk_contains_needle(str_data(ps, psa->arena), nlen, ascii_ci, ndl_buf), nlen,
                ci, ci_utf8);
            if (hit != negate) out[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
        }
    }
    VecResult r{};
    r.data = out;
    r.validity = validity;
    r.selection = draken_identity_sel(n);
    r.owns_selection = false;
    r.data_length = n;
    r.length = n;
    r.type = DRAKEN_BOOL;
    r.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
    return r;
}

VecResult draken_like(void* ctx, const DrakenVector* const* args, uint32_t nargs) {
    if (nargs != 2)
        return draken_error_sentinel("draken_like: expected 2 arguments");
    if (ctx == nullptr)
        return draken_error_sentinel("draken_like: missing bind-time ctx (mode)");
    const int mode = static_cast<const binary_op_ctx*>(ctx)->op_code;
    const bool negate = (mode & 1) != 0;
    const bool ci = (mode & 2) != 0;
    const DrakenVector* v = args[0];
    const DrakenVector* p = args[1];
    if (v->type == DRAKEN_NULL || p->type == DRAKEN_NULL)
        return fk_null_bool(v, p);
    if (!fk_is_string(v->type) || !fk_is_string(p->type))
        return draken_error_sentinel("draken_like: string operands required");
    // ILIKE accepts a VARBINARY subject. Case folding on VARBINARY is the SAME
    // ASCII byte fold VARCHAR gets (draken_glob::like_match's `ci` flag); only
    // NVARCHAR needs the Unicode codepoint fold, which is what ci_utf8 selects.
    // Refusing VARBINARY made ILIKE the only member of the LIKE family that would
    // not take a VARBINARY subject — LIKE, NOT LIKE, RLIKE and NOT RLIKE all do,
    // and a VARBINARY *pattern* was already legal (`name ILIKE b'%a%'`) — so the
    // rule was "bytes are text enough for wildcards and for regex, but not for
    // case", which is not a rule anyone could infer.
    const bool ci_utf8 = ci && v->type == DRAKEN_NVARCHAR;

    const auto* vsa = static_cast<const DrakenStringArena*>(v->data);
    const auto* psa = static_cast<const DrakenStringArena*>(p->data);
    uint32_t n = v->length;
    size_t nb = (static_cast<size_t>(n) + 7) / 8;
    auto* out = static_cast<uint8_t*>(draken_malloc(nb > 0 ? nb : 1));
    if (out == nullptr) return draken_error_sentinel("allocation failed");
    std::memset(out, 0, nb > 0 ? nb : 1);
    uint8_t* validity = nullptr;
    if (v->validity != nullptr || p->validity != nullptr) {
        validity = static_cast<uint8_t*>(draken_malloc(nb > 0 ? nb : 1));
        if (validity == nullptr) { draken_free(out); return draken_error_sentinel("allocation failed"); }
        std::memset(validity, 0xFF, nb > 0 ? nb : 1);
    }
    if (draken_is_compressed(v) && draken_is_constant(p) && fk_row_valid(p, 0)) {
        // §11 fast path: compressed (dict/constant) haystack + constant pattern —
        // run the wildcard matcher once per DISTINCT slot, scatter the verdicts
        // (bit-identical to the per-row loop). draken_is_compressed is the
        // canonical shape predicate (buffers.h), not an open-coded compare.
        const DrakenStringSlot* ps = &psa->slots[p->selection[0]];
        const uint32_t plen = str_length(ps);
        const uint8_t* pdat =
            reinterpret_cast<const uint8_t*>(str_data(ps, psa->arena));
        if (v->type == DRAKEN_NVARCHAR) {
            for (uint32_t k = 0; k < plen; ++k) {
                if (pdat[k] == '_') {
                    draken_free(out);
                    if (validity != nullptr) draken_free(validity);
                    return draken_error_sentinel(
                        "draken_like: '_' against NVARCHAR (UTF-8) is not byte-safe "
                        "— not implemented natively (fail loud, never wrong)");
                }
            }
        }
        std::vector<uint8_t> uhit(v->data_length > 0 ? v->data_length : 1, 0);
        for (uint32_t j = 0; j < v->data_length; ++j) {
            const DrakenStringSlot* vs = &vsa->slots[j];
            bool hit = fk_like_match_ci(
                reinterpret_cast<const uint8_t*>(str_data(vs, vsa->arena)),
                str_length(vs), pdat, plen, ci, ci_utf8);
            uhit[j] = (hit != negate) ? 1 : 0;
        }
        for (uint32_t i = 0; i < n; ++i) {
            if (!fk_row_valid(v, i)) {
                validity[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7)));
                continue;
            }
            if (uhit[v->selection[i]])
                out[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
        }
    } else {
        for (uint32_t i = 0; i < n; ++i) {
            if (!fk_row_valid(v, i) || !fk_row_valid(p, i)) {
                validity[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7)));
                continue;
            }
            const DrakenStringSlot* vs = &vsa->slots[v->selection[i]];
            const DrakenStringSlot* ps = &psa->slots[p->selection[i]];
            uint32_t plen = str_length(ps);
            const uint8_t* pdat = reinterpret_cast<const uint8_t*>(str_data(ps, psa->arena));
            if (v->type == DRAKEN_NVARCHAR) {
                for (uint32_t k = 0; k < plen; ++k) {
                    if (pdat[k] == '_') {
                        draken_free(out);
                        if (validity != nullptr) draken_free(validity);
                        return draken_error_sentinel(
                            "draken_like: '_' against NVARCHAR (UTF-8) is not byte-safe "
                            "— not implemented natively (fail loud, never wrong)");
                    }
                }
            }
            bool hit = fk_like_match_ci(
                reinterpret_cast<const uint8_t*>(str_data(vs, vsa->arena)), str_length(vs),
                pdat, plen, ci, ci_utf8);
            if (hit != negate) out[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
        }
    }
    VecResult r{};
    r.data = out;
    r.validity = validity;
    r.selection = draken_identity_sel(n);
    r.owns_selection = false;
    r.data_length = n;
    r.length = n;
    r.type = DRAKEN_BOOL;
    r.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
    return r;
}

// Length-adaptive LIKE — same answer as draken_like, chosen matcher varies by
// the column's average string length: a plan-time LIKE-DFA blob (ctx) on SHORT
// columns (the DFA table-walk wins ~2.2x there), the glob matcher on long ones
// (its early-exit backtrack wins). Only ever emitted for a constant, ASCII,
// case-sensitive pattern over a VARCHAR column whose glob DID NOT reduce to an
// affix/contains rewrite — so args[1] is the single glob pattern, ctx.blob the
// verified-equivalent DFA. Both paths dict-dedup + scatter identically; the
// length test can only change speed, never the result (§11).
VecResult draken_like_adaptive(void* ctx, const DrakenVector* const* args, uint32_t nargs) {
    if (nargs != 2)
        return draken_error_sentinel("draken_like_adaptive: expected 2 arguments");
    if (ctx == nullptr)
        return draken_error_sentinel("draken_like_adaptive: missing bind-time ctx");
    const auto* c = static_cast<const like_dfa_ctx*>(ctx);
    const bool negate = (c->op_code & 1) != 0;
    const bool ci = (c->op_code & 2) != 0;
    const uint8_t* blob = like_dfa_ctx_blob(c);
    const size_t blob_len = c->blob_len;

    const DrakenVector* v = args[0];
    const DrakenVector* p = args[1];
    if (v->type == DRAKEN_NULL || p->type == DRAKEN_NULL)
        return fk_null_bool(v, p);
    if (!fk_is_string(v->type) || !fk_is_string(p->type))
        return draken_error_sentinel("draken_like_adaptive: string operands required");

    const auto* vsa = static_cast<const DrakenStringArena*>(v->data);
    const auto* psa = static_cast<const DrakenStringArena*>(p->data);
    const uint32_t n = v->length;
    const size_t nb = (static_cast<size_t>(n) + 7) / 8;
    const size_t nb_alloc = nb > 0 ? nb : 1;

    auto* out = static_cast<uint8_t*>(draken_malloc(nb_alloc));
    if (out == nullptr) return draken_error_sentinel("allocation failed");
    std::memset(out, 0, nb_alloc);
    uint8_t* validity = nullptr;
    if (v->validity != nullptr || p->validity != nullptr) {
        validity = static_cast<uint8_t*>(draken_malloc(nb_alloc));
        if (validity == nullptr) { draken_free(out); return draken_error_sentinel("allocation failed"); }
        std::memset(validity, 0xFF, nb_alloc);
    }

    auto finish = [&]() -> VecResult {
        VecResult r{};
        r.data = out; r.validity = validity;
        r.selection = draken_identity_sel(n); r.owns_selection = false;
        r.data_length = n; r.length = n; r.type = DRAKEN_BOOL;
        r.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
        return r;
    };

    // NULL pattern -> every row NULL (SQL comparison-with-NULL).
    if (p->validity != nullptr && !fk_row_valid(p, 0)) {
        std::memset(validity, 0x00, nb_alloc);
        return finish();
    }

    const uint32_t k = v->data_length;                 // distinct physical values
    // Average string length estimate (sampled) chooses the matcher.
    uint32_t sample = k < 256u ? k : 256u;
    uint64_t total = 0;
    for (uint32_t j = 0; j < sample; ++j) total += str_length(&vsa->slots[j]);
    const uint32_t avg = sample > 0u ? static_cast<uint32_t>(total / sample) : 0u;
    const bool use_dfa = (blob_len > 0u) && (avg < c->threshold);

    // The LIKE-DFA blob is plan-time-produced; decode it ONCE (a failure here
    // means compiler/kernel drift), then walk the decoded program in the hot loop.
    draken_dfa::DfaProgram dfa{};
    if (use_dfa && !draken_dfa::decode(blob, blob_len, &dfa)) {
        draken_free(out); if (validity) draken_free(validity);
        return draken_error_sentinel("draken_like_adaptive: malformed LIKE-DFA blob");
    }

    const DrakenStringSlot* ps = &psa->slots[p->selection[0]];
    const uint8_t* pdat = reinterpret_cast<const uint8_t*>(str_data(ps, psa->arena));
    const uint32_t plen = str_length(ps);
    auto matches = [&](const DrakenStringSlot* vs) -> bool {
        const uint8_t* sd = reinterpret_cast<const uint8_t*>(str_data(vs, vsa->arena));
        const uint32_t sl = str_length(vs);
        return use_dfa ? (draken_dfa::match(&dfa, sd, sl) != 0)
                       : fk_like_match(sd, sl, pdat, plen, ci);
    };

    // Dedup keyed on the canonical shape predicate draken_is_compressed(v) — NOT
    // an open-coded data_length compare (buffers.h §"Shape predicates"). A
    // compressed vector (dict/constant) matches each unique once and scatters;
    // a dense vector matches per row (no extra scatter pass).
    if (draken_is_compressed(v)) {
        std::vector<uint8_t> uhit(k > 0u ? k : 1u, 0);
        for (uint32_t j = 0; j < k; ++j)
            uhit[j] = (matches(&vsa->slots[j]) != negate) ? 1 : 0;
        for (uint32_t i = 0; i < n; ++i) {
            if (!fk_row_valid(v, i)) {
                validity[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7)));
                continue;
            }
            if (uhit[v->selection[i]])
                out[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
        }
    } else {
        for (uint32_t i = 0; i < n; ++i) {
            if (!fk_row_valid(v, i)) {
                validity[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7)));
                continue;
            }
            if (matches(&vsa->slots[v->selection[i]]) != negate)
                out[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
        }
    }
    return finish();
}

// SIMD op-program LIKE — draken_like_program(value, pattern). The optimizer
// compiles a decomposable ASCII glob (anchored fixed prefix + %-separated
// floating literals + optional anchored suffix) into a version-2 op-program
// blob (compile_like_program), which rides in like_dfa_ctx (threshold unused).
// draken_like_prog::match walks it with SIMD substring scans — O(segments),
// not O(bytes). Non-decomposable globs never reach here (the bind site keeps
// the transition-table draken_like_adaptive / glob path for those). Same
// dict-dedup + scatter, same NULL semantics as draken_like_adaptive; the op
// program can only change SPEED, never the answer (§11).
VecResult draken_like_program(void* ctx, const DrakenVector* const* args, uint32_t nargs) {
    if (nargs != 2)
        return draken_error_sentinel("draken_like_program: expected 2 arguments");
    if (ctx == nullptr)
        return draken_error_sentinel("draken_like_program: missing bind-time ctx");
    const auto* c = static_cast<const like_dfa_ctx*>(ctx);
    const bool negate = (c->op_code & 1) != 0;
    const uint8_t* blob = like_dfa_ctx_blob(c);
    const size_t blob_len = c->blob_len;

    const DrakenVector* v = args[0];
    const DrakenVector* p = args[1];
    if (v->type == DRAKEN_NULL || p->type == DRAKEN_NULL)
        return fk_null_bool(v, p);
    if (!fk_is_string(v->type) || !fk_is_string(p->type))
        return draken_error_sentinel("draken_like_program: string operands required");

    const auto* vsa = static_cast<const DrakenStringArena*>(v->data);
    const uint32_t n = v->length;
    const size_t nb = (static_cast<size_t>(n) + 7) / 8;
    const size_t nb_alloc = nb > 0 ? nb : 1;

    auto* out = static_cast<uint8_t*>(draken_malloc(nb_alloc));
    if (out == nullptr) return draken_error_sentinel("allocation failed");
    std::memset(out, 0, nb_alloc);
    uint8_t* validity = nullptr;
    if (v->validity != nullptr || p->validity != nullptr) {
        validity = static_cast<uint8_t*>(draken_malloc(nb_alloc));
        if (validity == nullptr) { draken_free(out); return draken_error_sentinel("allocation failed"); }
        std::memset(validity, 0xFF, nb_alloc);
    }

    auto finish = [&]() -> VecResult {
        VecResult r{};
        r.data = out; r.validity = validity;
        r.selection = draken_identity_sel(n); r.owns_selection = false;
        r.data_length = n; r.length = n; r.type = DRAKEN_BOOL;
        r.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
        return r;
    };

    // NULL pattern -> every row NULL (SQL comparison-with-NULL).
    if (p->validity != nullptr && !fk_row_valid(p, 0)) {
        std::memset(validity, 0x00, nb_alloc);
        return finish();
    }

    // The op-program blob is plan-time-produced; decode its format ONCE (a
    // failure means compiler/kernel drift), then walk the decoded program per
    // row with no blob re-parsing.
    draken_like_prog::LikeProgram prog;
    if (!draken_like_prog::decode(blob, blob_len, &prog)) {
        draken_free(out); if (validity) draken_free(validity);
        return draken_error_sentinel("draken_like_program: malformed op-program blob");
    }

    const uint32_t k = v->data_length;
    auto matches = [&](const DrakenStringSlot* vs) -> bool {
        const uint8_t* sd = reinterpret_cast<const uint8_t*>(str_data(vs, vsa->arena));
        const uint32_t sl = str_length(vs);
        return draken_like_prog::match(&prog, sd, sl) != 0;
    };

    // Dict/constant: match each unique value once, then scatter (§11). Keyed on
    // the canonical shape predicate, identical to draken_like_adaptive.
    if (draken_is_compressed(v)) {
        std::vector<uint8_t> uhit(k > 0u ? k : 1u, 0);
        for (uint32_t j = 0; j < k; ++j)
            uhit[j] = (matches(&vsa->slots[j]) != negate) ? 1 : 0;
        for (uint32_t i = 0; i < n; ++i) {
            if (!fk_row_valid(v, i)) {
                validity[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7)));
                continue;
            }
            if (uhit[v->selection[i]])
                out[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
        }
    } else {
        for (uint32_t i = 0; i < n; ++i) {
            if (!fk_row_valid(v, i)) {
                validity[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7)));
                continue;
            }
            if (matches(&vsa->slots[v->selection[i]]) != negate)
                out[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
        }
    }
    return finish();
}

// ---------------------------------------------------------------------------
// IN-list membership — draken_in_list(value); the set rides in in_list_ctx.
// ---------------------------------------------------------------------------

// Mixed-type NUMERIC comparison — draken_compare_dv declines any type mismatch
// (DECIMAL vs FLOAT64, INT vs FLOAT, DECIMAL vs DECIMAL128, cross-scale DECIMAL).
// Two paths, chosen from the operand types at runtime:
//   • BOTH decimal-family → promote to int128, rescale to common scale — EXACT.
//   • otherwise (any float) → promote both to double (decimals divided by
//     10^scale) and compare — matches SQL's numeric-promotion semantics.
// ctx = binary_op_ctx: op_code (1=Eq 2=NotEq 3=Lt 4=Gt 5=LtEq 6=GtEq),
// left_scale, right_scale (0 for non-decimal).
//
// NULLS: a null on either side makes the comparison UNKNOWN, which is a cleared
// VALIDITY bit, not a definite false. Clearing only the data bit is enough for a
// WHERE filter (which drops the row either way) but it is a silent wrong answer
// for anything that reads the third value — `(a > b) IS NULL` answered FALSE for
// every row. Result validity is the AND of both operands', matching the
// contract draken_compare_dv's own paths obey (int64_compare.h): null row →
// validity bit 0 AND data bit 0.
inline bool fk_is_float_t(DrakenType t) {
    return t == DRAKEN_FLOAT32 || t == DRAKEN_FLOAT64;
}

// Read any integer-or-decimal operand as a RAW int128 (scale-0 for ints; the
// caller rescales by 10^(maxscale-own_scale) to a common scale — exact).
//
// EVERY width this kernel can be routed for MUST have a case here. The `default`
// reads eight bytes, so a type that falls through to it while storing fewer —
// every unsigned width did, until they were added — reads past the end of a
// one-, two- or four-byte-per-row buffer and answers from whatever follows it.
// That is why the unsigned entries in `_NUM_PHYS` (compiled_expression.pyx, the
// gate that decides what routes here) and these cases are ONE change: the gate
// without the cases is an out-of-bounds read, and it is strictly worse than the
// hard `err_op=11` decline that preceded both.
//
// int128 holds every UINT64 exactly, so unsigned needs no double promotion and
// loses nothing — a value above INT64_MAX compares as itself, not as the
// negative int64 its bits spell.
inline __int128 fk_read_dec(const DrakenVector* v, uint32_t phys) {
    switch (v->type) {
        case DRAKEN_DECIMAL128: return static_cast<const __int128*>(v->data)[phys];
        case DRAKEN_INT8:       return static_cast<const int8_t*>(v->data)[phys];
        case DRAKEN_INT16:      return static_cast<const int16_t*>(v->data)[phys];
        case DRAKEN_INT32:      return static_cast<const int32_t*>(v->data)[phys];
        case DRAKEN_UINT8:      return static_cast<const uint8_t*>(v->data)[phys];
        case DRAKEN_UINT16:     return static_cast<const uint16_t*>(v->data)[phys];
        case DRAKEN_UINT32:     return static_cast<const uint32_t*>(v->data)[phys];
        case DRAKEN_UINT64:     return static_cast<__int128>(
                                           static_cast<const uint64_t*>(v->data)[phys]);
        default:                return static_cast<const int64_t*>(v->data)[phys];  // INT64/DECIMAL
    }
}

inline __int128 fk_pow10_i128(int e) {
    __int128 r = 1;
    for (int i = 0; i < e; ++i) r *= 10;
    return r;
}

inline double fk_read_num_double(const DrakenVector* v, uint32_t phys, int scale) {
    switch (v->type) {
        case DRAKEN_FLOAT32: return static_cast<const float*>(v->data)[phys];
        case DRAKEN_FLOAT64: return static_cast<const double*>(v->data)[phys];
        case DRAKEN_INT8:    return static_cast<const int8_t*>(v->data)[phys];
        case DRAKEN_INT16:   return static_cast<const int16_t*>(v->data)[phys];
        case DRAKEN_INT32:   return static_cast<const int32_t*>(v->data)[phys];
        // See fk_read_dec: the `default` reads eight bytes, so every narrow width
        // routed here needs its own case or it reads past its buffer.
        case DRAKEN_UINT8:   return static_cast<const uint8_t*>(v->data)[phys];
        case DRAKEN_UINT16:  return static_cast<const uint16_t*>(v->data)[phys];
        case DRAKEN_UINT32:  return static_cast<const uint32_t*>(v->data)[phys];
        case DRAKEN_UINT64:  return static_cast<double>(
                                        static_cast<const uint64_t*>(v->data)[phys]);
        case DRAKEN_DECIMAL128: {
            double d = static_cast<double>(fk_read_dec(v, phys));
            for (int i = 0; i < scale; ++i) d /= 10.0;
            return d;
        }
        case DRAKEN_DECIMAL: {
            double d = static_cast<double>(static_cast<const int64_t*>(v->data)[phys]);
            for (int i = 0; i < scale; ++i) d /= 10.0;
            return d;
        }
        default:             return static_cast<double>(static_cast<const int64_t*>(v->data)[phys]);
    }
}

// op: 1=Eq 2=NotEq 3=Lt 4=Gt 5=LtEq 6=GtEq. Two non-template overloads — a
// template can't live in the extern "C" block this kernel is declared in.
inline bool fk_cmp_i128(int op, __int128 a, __int128 b) {
    switch (op) {
        case 1: return a == b; case 2: return a != b; case 3: return a <  b;
        case 4: return a >  b; case 5: return a <= b; default: return a >= b;
    }
}
// The ruled float total order (float_ops.h, architect 2026-05-22): NaN == NaN, NaN
// above every number, -0.0 == 0.0 — the order FLOAT-vs-FLOAT compares already use.
// Raw IEEE operators made `int_col < NaN` FALSE while `NaN > float_col` was TRUE.
inline bool fk_cmp_dbl(int op, double a, double b) {
    using draken::ops::fp_total_eq;
    using draken::ops::fp_total_lt;
    switch (op) {
        case 1: return fp_total_eq(a, b);  case 2: return !fp_total_eq(a, b);
        case 3: return fp_total_lt(a, b);  case 4: return fp_total_lt(b, a);
        case 5: return !fp_total_lt(b, a); default: return !fp_total_lt(a, b);
    }
}

VecResult draken_numeric_cmp(void* ctx, const DrakenVector* const* args, uint32_t nargs) {
    if (nargs != 2)
        return draken_error_sentinel("draken_numeric_cmp: expected 2 arguments");
    if (ctx == nullptr)
        return draken_error_sentinel("draken_numeric_cmp: missing ctx (op + scales)");
    const auto* c = static_cast<const binary_op_ctx*>(ctx);
    const int op = c->op_code;
    if (op < 1 || op > 6)
        return draken_error_sentinel("draken_numeric_cmp: bad op_code");
    const int ls = c->left_scale, rs = c->right_scale;
    const DrakenVector* L = args[0];
    const DrakenVector* R = args[1];
    // Exact int128 path whenever NO float is involved (ints are scale-0 decimals);
    // double promotion only when a float operand forces it (SQL numeric semantics).
    const bool any_float = fk_is_float_t(L->type) || fk_is_float_t(R->type);
    const int maxs = ls > rs ? ls : rs;
    const __int128 lmul = fk_pow10_i128(maxs - ls);
    const __int128 rmul = fk_pow10_i128(maxs - rs);

    // One side a non-null constant, the other compressed: convert the constant
    // once and compare each value of the compressed side once (operand order kept).
    const bool l_const = draken_is_constant(L) && L->validity == nullptr;
    const bool r_const = draken_is_constant(R) && R->validity == nullptr;
    if ((r_const && draken_is_compressed(L)) || (l_const && draken_is_compressed(R))) {
        const bool x_left = r_const && draken_is_compressed(L);
        const DrakenVector* xv = x_left ? L : R;
        const DrakenVector* cv = x_left ? R : L;
        const int xs = x_left ? ls : rs, cs = x_left ? rs : ls;
        if (!any_float) {
            const __int128 xmul = x_left ? lmul : rmul;
            const __int128 cval = fk_read_dec(cv, cv->selection[0]) * (x_left ? rmul : lmul);
            return kernel_pred_compressed(xv, [&](uint32_t j) {
                const __int128 xval = fk_read_dec(xv, j) * xmul;
                return x_left ? fk_cmp_i128(op, xval, cval) : fk_cmp_i128(op, cval, xval);
            });
        }
        const double cval = fk_read_num_double(cv, cv->selection[0], cs);
        return kernel_pred_compressed(xv, [&](uint32_t j) {
            const double xval = fk_read_num_double(xv, j, xs);
            return x_left ? fk_cmp_dbl(op, xval, cval) : fk_cmp_dbl(op, cval, xval);
        });
    }

    uint32_t n = L->length;
    size_t nb = (static_cast<size_t>(n) + 7) / 8;
    const size_t nb_alloc = nb > 0 ? nb : 1;
    auto* out = static_cast<uint8_t*>(draken_malloc(nb_alloc));
    if (out == nullptr) return draken_error_sentinel("allocation failed");
    std::memset(out, 0, nb_alloc);
    // UNKNOWN rows need a cleared validity bit, not just a cleared data bit.
    // Allocated all-valid only when an operand can carry a null; bits are cleared
    // in the compare loop below, so the mask is exact for either shape of operand.
    uint8_t* validity = nullptr;
    if (L->validity != nullptr || R->validity != nullptr) {
        validity = static_cast<uint8_t*>(draken_malloc(nb_alloc));
        if (validity == nullptr) { draken_free(out); return draken_error_sentinel("allocation failed"); }
        std::memset(validity, 0xFF, nb_alloc);
        if ((n & 7u) != 0)
            validity[nb - 1] = static_cast<uint8_t>((1u << (n & 7u)) - 1u);
    }

    if (!any_float) {
        for (uint32_t i = 0; i < n; ++i) {
            if (!fk_row_valid(L, i) || !fk_row_valid(R, i)) {
                validity[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7)));
                continue;
            }
            __int128 a = fk_read_dec(L, L->selection[i]) * lmul;
            __int128 b = fk_read_dec(R, R->selection[i]) * rmul;
            if (fk_cmp_i128(op, a, b)) out[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
        }
    } else {
        for (uint32_t i = 0; i < n; ++i) {
            if (!fk_row_valid(L, i) || !fk_row_valid(R, i)) {
                validity[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7)));
                continue;
            }
            double a = fk_read_num_double(L, L->selection[i], ls);
            double b = fk_read_num_double(R, R->selection[i], rs);
            if (fk_cmp_dbl(op, a, b)) out[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
        }
    }
    VecResult r{};
    r.data = out;
    r.validity = validity;
    r.selection = draken_identity_sel(n);
    r.owns_selection = false;
    r.data_length = n;
    r.length = n;
    r.type = DRAKEN_BOOL;
    r.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
    return r;
}

// Read one temporal row and promote it to a common fine domain: NANOSECONDS,
// held in __int128 so no date (days×86.4e12) or ns TIMESTAMP ever overflows.
// DATE32 rows are days-since-epoch (unit-less — SQL promotes a DATE to the
// instant at midnight); TIMESTAMP64 rows carry their unit in ctx (0=s,1=ms,
// 2=us,3=ns). The vector's OWN type tag says which it is — the unit is only
// consulted for the TIMESTAMP64 side. Kept in ns (not us) so a nanosecond
// TIMESTAMP compares exactly rather than being truncated.
inline __int128 fk_temporal_to_ns(const DrakenVector* v, uint32_t phys,
                                  unsigned char unit) {
    if (v->type == DRAKEN_DATE32) {
        return static_cast<__int128>(static_cast<const int32_t*>(v->data)[phys])
               * static_cast<__int128>(86400000000000LL);   // days -> ns
    }
    static const int64_t unit_to_ns[4] = {1000000000LL, 1000000LL, 1000LL, 1LL};
    return static_cast<__int128>(static_cast<const int64_t*>(v->data)[phys])
           * static_cast<__int128>(unit_to_ns[unit & 3]);   // {s,ms,us,ns} -> ns
}

// Mixed-domain TEMPORAL comparison. draken_compare_dv's fast path declines any
// type mismatch (DATE32 vs TIMESTAMP64) and silently mis-compares two TIMESTAMP64
// operands carried at DIFFERENT units (raw-int ordering ignores the unit) — both
// leave a WHERE predicate wrong with no fallback on the native engine. The
// compiler routes here ONLY when the two temporal operands differ in physical
// type OR unit (a matched date/date or same-unit ts/ts pair stays on the fast
// draken_compare_dv). Both sides promote to ns in __int128, then compare.
//
// NULLS: same contract as draken_numeric_cmp above — a null on either side is
// UNKNOWN, which is a cleared VALIDITY bit, not a definite false. Result
// validity is the AND of both operands'.
VecResult draken_temporal_cmp(void* ctx, const DrakenVector* const* args, uint32_t nargs) {
    if (nargs != 2)
        return draken_error_sentinel("draken_temporal_cmp: expected 2 arguments");
    if (ctx == nullptr)
        return draken_error_sentinel("draken_temporal_cmp: missing ctx (op + units)");
    const auto* c = static_cast<const binary_op_ctx*>(ctx);
    const int op = c->op_code;
    if (op < 1 || op > 6)
        return draken_error_sentinel("draken_temporal_cmp: bad op_code");
    const DrakenVector* L = args[0];
    const DrakenVector* R = args[1];
    if ((L->type != DRAKEN_DATE32 && L->type != DRAKEN_TIMESTAMP64) ||
        (R->type != DRAKEN_DATE32 && R->type != DRAKEN_TIMESTAMP64))
        return draken_error_sentinel("draken_temporal_cmp: DATE/TIMESTAMP operands required");

    // One side a non-null constant, the other compressed: promote the constant
    // once and compare each value of the compressed side once (operand order kept).
    const bool l_const = draken_is_constant(L) && L->validity == nullptr;
    const bool r_const = draken_is_constant(R) && R->validity == nullptr;
    if ((r_const && draken_is_compressed(L)) || (l_const && draken_is_compressed(R))) {
        const bool x_left = r_const && draken_is_compressed(L);
        const DrakenVector* xv = x_left ? L : R;
        const DrakenVector* cv = x_left ? R : L;
        const unsigned char xu = x_left ? c->left_unit : c->right_unit;
        const __int128 cval = fk_temporal_to_ns(cv, cv->selection[0], x_left ? c->right_unit : c->left_unit);
        return kernel_pred_compressed(xv, [&](uint32_t j) {
            const __int128 xval = fk_temporal_to_ns(xv, j, xu);
            return x_left ? fk_cmp_i128(op, xval, cval) : fk_cmp_i128(op, cval, xval);
        });
    }

    uint32_t n = L->length;
    size_t nb = (static_cast<size_t>(n) + 7) / 8;
    const size_t nb_alloc = nb > 0 ? nb : 1;
    auto* out = static_cast<uint8_t*>(draken_malloc(nb_alloc));
    if (out == nullptr) return draken_error_sentinel("allocation failed");
    std::memset(out, 0, nb_alloc);
    uint8_t* validity = nullptr;
    if (L->validity != nullptr || R->validity != nullptr) {
        validity = static_cast<uint8_t*>(draken_malloc(nb_alloc));
        if (validity == nullptr) { draken_free(out); return draken_error_sentinel("allocation failed"); }
        std::memset(validity, 0xFF, nb_alloc);
        if ((n & 7u) != 0)
            validity[nb - 1] = static_cast<uint8_t>((1u << (n & 7u)) - 1u);
    }

    for (uint32_t i = 0; i < n; ++i) {
        if (!fk_row_valid(L, i) || !fk_row_valid(R, i)) {
            validity[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7)));
            continue;
        }
        __int128 a = fk_temporal_to_ns(L, L->selection[i], c->left_unit);
        __int128 b = fk_temporal_to_ns(R, R->selection[i], c->right_unit);
        if (fk_cmp_i128(op, a, b)) out[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
    }
    VecResult r{};
    r.data = out;
    r.validity = validity;
    r.selection = draken_identity_sel(n);
    r.owns_selection = false;
    r.data_length = n;
    r.length = n;
    r.type = DRAKEN_BOOL;
    r.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
    return r;
}

// col <> '' / col = '' lower to UNARY IsNotEmpty/IsEmpty.
//
// NULLS: a null operand makes the predicate UNKNOWN, which is a cleared VALIDITY
// bit — NOT a definite false with the validity left all-valid. That older
// spelling was enough for the WHERE filter this lowering was built for (the row
// is dropped either way) and wrong for everything that reads the third value:
// `(s <> '') IS NULL` answered FALSE for every row. Same contract as
// draken_numeric_cmp / draken_temporal_cmp above; one operand, so the result
// validity is a copy of the input's.
VecResult draken_string_empty(void* ctx, const DrakenVector* const* args, uint32_t nargs,
                              bool want_empty) {
    if (nargs != 1)
        return draken_error_sentinel("draken_string_empty: expected 1 argument");
    const DrakenVector* v = args[0];
    if (!fk_is_string(v->type))
        return draken_error_sentinel("draken_string_empty: string operand required");
    const auto* sa = static_cast<const DrakenStringArena*>(v->data);
    if (draken_is_compressed(v))
        return kernel_pred_compressed(v, [sa, want_empty](uint32_t j) {
            return (str_length(&sa->slots[j]) == 0) == want_empty;
        });
    uint32_t n = v->length;
    size_t nb = (static_cast<size_t>(n) + 7) / 8;
    const size_t nb_alloc = nb > 0 ? nb : 1;
    auto* out = static_cast<uint8_t*>(draken_malloc(nb_alloc));
    if (out == nullptr) return draken_error_sentinel("allocation failed");
    std::memset(out, 0, nb_alloc);
    uint8_t* validity = nullptr;
    if (v->validity != nullptr) {
        validity = static_cast<uint8_t*>(draken_malloc(nb_alloc));
        if (validity == nullptr) { draken_free(out); return draken_error_sentinel("allocation failed"); }
        std::memset(validity, 0xFF, nb_alloc);
        if ((n & 7u) != 0)
            validity[nb - 1] = static_cast<uint8_t>((1u << (n & 7u)) - 1u);
    }
    for (uint32_t i = 0; i < n; ++i) {
        if (!fk_row_valid(v, i)) {
            validity[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7)));   // NULL → UNKNOWN
            continue;
        }
        bool empty = str_length(&sa->slots[v->selection[i]]) == 0;
        if (empty == want_empty) out[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
    }
    VecResult r{};
    r.data = out;
    r.validity = validity;
    r.selection = draken_identity_sel(n);
    r.owns_selection = false;
    r.data_length = n;
    r.length = n;
    r.type = DRAKEN_BOOL;
    r.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
    return r;
}

// BITWISE NOT (~x) over the integer family — widened INT64 result (dense).
VecResult draken_bitwise_not(void* /*ctx*/, const DrakenVector* const* args, uint32_t nargs) {
    if (nargs != 1) return draken_error_sentinel("draken_bitwise_not: expected 1 argument");
    const DrakenVector* v = args[0];
    switch (v->type) {
        case DRAKEN_INT8: case DRAKEN_INT16: case DRAKEN_INT32: case DRAKEN_INT64:
            break;
        default:
            return draken_error_sentinel("draken_bitwise_not: integer operand required");
    }
    if (draken_is_compressed(v))
        return kernel_map_compressed<int64_t>(v, DRAKEN_INT64, [v](uint32_t j) {
            return ~fk_read_int64_at(v, j);
        });
    uint32_t n = v->length;
    auto* out = static_cast<int64_t*>(draken_malloc((n > 0 ? n : 1) * sizeof(int64_t)));
    if (out == nullptr) return draken_error_sentinel("allocation failed");
    for (uint32_t i = 0; i < n; ++i) {
        if (!fk_row_valid(v, i)) { out[i] = 0; continue; }
        uint32_t phys = v->selection[i];
        int64_t x;
        switch (v->type) {
            case DRAKEN_INT8:  x = static_cast<const int8_t*>(v->data)[phys]; break;
            case DRAKEN_INT16: x = static_cast<const int16_t*>(v->data)[phys]; break;
            case DRAKEN_INT32: x = static_cast<const int32_t*>(v->data)[phys]; break;
            default:           x = static_cast<const int64_t*>(v->data)[phys]; break;
        }
        out[i] = ~x;
    }
    return fk_numeric_result(v, out, n, DRAKEN_INT64);
}

VecResult draken_is_empty(void* ctx, const DrakenVector* const* args, uint32_t nargs) {
    return draken_string_empty(ctx, args, nargs, true);
}

VecResult draken_is_not_empty(void* ctx, const DrakenVector* const* args, uint32_t nargs) {
    return draken_string_empty(ctx, args, nargs, false);
}

// SUBSTRING(str, start, count) — start 1-based (SQL); Python-slice semantics after
// `start -= 1` when start > 0. VARCHAR/VARBINARY byte-indexed; NVARCHAR codepoint-
// indexed (UTF-8 aware, matches Python str slicing). ctx = substring_ctx.
inline uint32_t fk_cp_to_byte(const uint8_t* data, uint32_t blen, long target) {
    long cnt = 0;
    uint32_t bb = 0;
    for (; bb < blen; ++bb) {
        if ((data[bb] & 0xC0u) != 0x80u) {
            if (cnt == target) return bb;
            ++cnt;
        }
    }
    return blen;
}

// VARCHAR slices bytes; a slice whose start or end lands inside a multi-byte
// UTF-8 character produces bytes that are not text (and fail every decode
// downstream), so it is refused rather than returned.
inline bool fk_cuts_utf8_char(const uint8_t* data, uint32_t blen, uint32_t off, uint32_t len) {
    auto continuation = [&](uint32_t b) { return b < blen && (data[b] & 0xC0u) == 0x80u; };
    return len > 0 && (continuation(off) || continuation(off + len));
}

inline VecResult fk_split_char_error() {
    return draken_error_sentinel(
        "SUBSTRING/LEFT/RIGHT on VARCHAR counts bytes, and this slice would cut a "
        "multi-byte UTF-8 character in half. Cast the value to NVARCHAR to slice by "
        "character, e.g. SUBSTRING(CAST(col AS NVARCHAR), 2, 1)");
}

inline void fk_substr_range(const uint8_t* data, uint32_t blen, bool is_utf8,
                            long start0, bool has_count, long count,
                            uint32_t* out_off, uint32_t* out_len) {
    long unit_len;
    if (!is_utf8) {
        unit_len = blen;
    } else {
        unit_len = 0;
        for (uint32_t b = 0; b < blen; ++b) if ((data[b] & 0xC0u) != 0x80u) ++unit_len;
    }
    long s = start0;
    if (s < 0) { s += unit_len; if (s < 0) s = 0; } else if (s > unit_len) s = unit_len;
    long e;
    if (has_count && start0 < 0) {
        // From-the-end start: the window runs `count` units from the resolved
        // start, as the column-argument path (vector_string_slice) does.
        e = s + count;
        if (e > unit_len) e = unit_len;
    } else if (has_count) {
        e = count + start0;
        if (e < 0) { e += unit_len; if (e < 0) e = 0; } else if (e > unit_len) e = unit_len;
    } else {
        e = unit_len;
    }
    if (e < s) e = s;
    if (!is_utf8) {
        *out_off = static_cast<uint32_t>(s);
        *out_len = static_cast<uint32_t>(e - s);
    } else {
        uint32_t bs = fk_cp_to_byte(data, blen, s);
        uint32_t be = fk_cp_to_byte(data, blen, e);
        *out_off = bs;
        *out_len = be - bs;
    }
}

VecResult draken_substring(void* ctx, const DrakenVector* const* args, uint32_t nargs) {
    if (nargs != 1) return draken_error_sentinel("draken_substring: expected 1 argument");
    if (ctx == nullptr) return draken_error_sentinel("draken_substring: missing ctx");
    const auto* c = static_cast<const substring_ctx*>(ctx);
    const DrakenVector* v = args[0];
    if (!fk_is_string(v->type))
        return draken_error_sentinel("draken_substring: string operand required");
    const bool is_utf8 = (v->type == DRAKEN_NVARCHAR);
    const bool has_count = c->has_count != 0;
    long start0 = c->start;
    if (start0 > 0) start0 -= 1;

    const auto* sa = static_cast<const DrakenStringArena*>(v->data);
    const uint32_t k = v->data_length;   // physical unique count

    // SHAPE-PRESERVING (see ascii_case_transform): the substring range is a pure
    // function of a physical value's bytes plus the bind-time start/count, so it is
    // computed ONCE per data_length physical value, then kernel_preserve_shape
    // carries the input's selection + per-logical-row validity onto the result.
    // A long substring is a byte range of a long input value, so its slot points
    // into the INPUT's arena (kernel_borrow_input_arena) — no bytes are copied.

    // K-slot physical block, NO embedded validity (per-logical-row nulls come from
    // kernel_preserve_shape) and no arena of its own.
    DrakenStringSlot* slots;
    uint8_t* arena_unused;
    uint8_t* validity_unused;
    uint8_t* block = vecresult_string_block_alloc(k, 0, /*want_validity=*/0,
                                                  &slots, &arena_unused, &validity_unused);
    if (block == nullptr) return draken_error_sentinel("draken_substring: allocation failed");

    const bool refuse_split = v->type == DRAKEN_VARCHAR;
    std::vector<uint8_t> live;
    const uint8_t* lv = nullptr;
    bool lv_ready = false;
    for (uint32_t j = 0; j < k; ++j) {
        const DrakenStringSlot* slot = &sa->slots[j];
        const uint8_t* src = str_data(slot, sa->arena);
        uint32_t off, len;
        fk_substr_range(src, str_length(slot), is_utf8, start0, has_count, c->count, &off, &len);
        if (refuse_split && fk_cuts_utf8_char(src, str_length(slot), off, len)) {
            // Only a value some valid row reads can fail the statement.
            if (!lv_ready) { lv = kernel_live_slots(v, live); lv_ready = true; }
            if (lv == nullptr || lv[j]) {
                draken_free(block);
                return fk_split_char_error();
            }
        }
        const uint8_t* sub = src + off;
        if (len <= STR_INLINE_MAX)
            str_init_inline(&slots[j], sub, len);
        else
            str_init_extern(&slots[j], sub, len, kernel_lender_offset(v, sub));
    }

    // Carry the input's shape onto the dense K-block (see ascii_case_transform for
    // the identity-replacement and bad_alloc-containment rationale).
    VecResult r = vecresult_from_string_block(block, k, 0, /*has_validity=*/0, v->type);
    kernel_borrow_input_arena(r, v, 0);
    try {
        kernel_preserve_shape(r, v);
    } catch (const std::exception&) {
        draken_free(block);
        return draken_error_sentinel("draken_substring: shape-carry allocation failed");
    }
    return r;
}

// SUBSTRING(str, start_col, count_col) / LEFT(str, n_col) / RIGHT(str, n_col) — the
// column-valued sibling of draken_substring above. That kernel's ctx bakes start/count
// in at COMPILE time and reduces work over data_length PHYSICAL uniques (shape-
// preserving); here start/count come from vector OPERANDS and vary per LOGICAL row,
// so neither the ctx nor the physical-dict reduction applies — every row is resolved
// independently and the output is built dense over `length`, mirroring
// draken_random_string's two-pass (size-then-emit) pattern. `mode` distinguishes how
// the 1-2 non-string args map to (start, has_count, count), matching the three shapes
// draken_substring's literal callers already use:
//   SUBSTRING: args = [str, start, count?]  — start from args[1], optional count args[2]
//   LEFT:      args = [str, n]              — start fixed at 0 (SQL 1), count = n
//   RIGHT:     args = [str, n]              — start = -n, no count (runs to end)
// Three tiny extern "C" entry points (draken_substring_dynamic/_left_dynamic/
// _right_dynamic) share one implementation and carry the mode — no ctx needed.
enum FkSubstrDynMode : uint8_t {
    FK_SUBSTR_DYN_SUBSTRING = 0,
    FK_SUBSTR_DYN_LEFT = 1,
    FK_SUBSTR_DYN_RIGHT = 2,
};

// Resolve one logical row's (start0, has_count, count) per `mode` and compute its
// substring [off, len) via fk_substr_range. Returns false (row is NULL) when the
// string, start, or count operand is NULL at this row — TVL null propagation.
inline bool fk_substr_dyn_row(const DrakenVector* sv, const DrakenVector* a1,
                              const DrakenVector* a2, FkSubstrDynMode mode, bool is_utf8,
                              uint32_t row, uint32_t* out_off, uint32_t* out_len) {
    if (!fk_row_valid(sv, row)) return false;
    long start0;
    bool has_count;
    long count = 0;
    switch (mode) {
        case FK_SUBSTR_DYN_LEFT: {
            if (!fk_row_valid(a1, row)) return false;
            start0 = 0;   // SQL start=1 -> 0-based 0 (matches literal LEFT: start=1)
            has_count = true;
            count = static_cast<long>(fk_read_int64(a1, row));
            break;
        }
        case FK_SUBSTR_DYN_RIGHT: {
            if (!fk_row_valid(a1, row)) return false;
            const long n = static_cast<long>(fk_read_int64(a1, row));
            start0 = -n;   // matches literal RIGHT: start=-n, has_count=0 (runs to end)
            has_count = false;
            break;
        }
        default: {   // FK_SUBSTR_DYN_SUBSTRING
            if (!fk_row_valid(a1, row)) return false;
            const long start = static_cast<long>(fk_read_int64(a1, row));
            start0 = start > 0 ? start - 1 : start;
            has_count = (a2 != nullptr);
            if (has_count) {
                if (!fk_row_valid(a2, row)) return false;
                count = static_cast<long>(fk_read_int64(a2, row));
            }
            break;
        }
    }
    const uint32_t phys = sv->selection[row];
    const auto* sa = static_cast<const DrakenStringArena*>(sv->data);
    const DrakenStringSlot* slot = &sa->slots[phys];
    fk_substr_range(str_data(slot, sa->arena), str_length(slot), is_utf8,
                    start0, has_count, count, out_off, out_len);
    return true;
}

VecResult fk_substring_dynamic_impl(FkSubstrDynMode mode, const DrakenVector* const* args,
                                    uint32_t nargs) {
    if (mode == FK_SUBSTR_DYN_SUBSTRING) {
        if (nargs != 2 && nargs != 3)
            return draken_error_sentinel("draken_substring_dynamic: expected 2 or 3 arguments");
    } else if (nargs != 2) {
        return draken_error_sentinel("draken_substring_dynamic: expected 2 arguments");
    }
    const DrakenVector* sv = args[0];
    if (!fk_is_string(sv->type))
        return draken_error_sentinel("draken_substring_dynamic: string operand required");
    const DrakenVector* a1 = args[1];
    const DrakenVector* a2 = (mode == FK_SUBSTR_DYN_SUBSTRING && nargs == 3) ? args[2] : nullptr;
    const bool is_utf8 = (sv->type == DRAKEN_NVARCHAR);
    const uint32_t n = sv->length;

    try {
        // A long substring is a byte range of a long input value: its slot points
        // into the INPUT's arena (kernel_borrow_input_arena) — no bytes are copied.
        DrakenStringSlot* slots;
        uint8_t* arena_unused;
        uint8_t* validity;
        uint8_t* block = vecresult_string_block_alloc(n, 0, /*want_validity=*/1,
                                                       &slots, &arena_unused, &validity);
        if (block == nullptr)
            return draken_error_sentinel("draken_substring_dynamic: allocation failed");

        const auto* sa = static_cast<const DrakenStringArena*>(sv->data);
        std::memset(validity, 0, (static_cast<size_t>(n) + 7) / 8);
        for (uint32_t i = 0; i < n; ++i) {
            uint32_t off = 0, len = 0;
            if (!fk_substr_dyn_row(sv, a1, a2, mode, is_utf8, i, &off, &len)) {
                str_init_null(&slots[i]);
                continue;
            }
            const DrakenStringSlot* src_slot = &sa->slots[sv->selection[i]];
            if (sv->type == DRAKEN_VARCHAR &&
                    fk_cuts_utf8_char(str_data(src_slot, sa->arena), str_length(src_slot), off, len)) {
                draken_free(block);
                return fk_split_char_error();
            }
            validity[i >> 3] |= static_cast<uint8_t>(1u << (i & 7u));
            const uint8_t* src = str_data(src_slot, sa->arena) + off;
            if (len <= STR_INLINE_MAX)
                str_init_inline(&slots[i], src, len);
            else
                str_init_extern(&slots[i], src, len, kernel_lender_offset(sv, src));
        }
        VecResult r = vecresult_from_string_block(block, n, 0, /*has_validity=*/1, sv->type);
        kernel_borrow_input_arena(r, sv, 0);
        return r;
    } catch (const std::exception& e) {
        return draken_error_sentinel(e.what());
    } catch (...) {
        return draken_error_sentinel("draken_substring_dynamic: unknown error");
    }
}

VecResult draken_substring_dynamic(void* /*ctx*/, const DrakenVector* const* args,
                                   uint32_t nargs) {
    return fk_substring_dynamic_impl(FK_SUBSTR_DYN_SUBSTRING, args, nargs);
}

VecResult draken_left_dynamic(void* /*ctx*/, const DrakenVector* const* args, uint32_t nargs) {
    return fk_substring_dynamic_impl(FK_SUBSTR_DYN_LEFT, args, nargs);
}

VecResult draken_right_dynamic(void* /*ctx*/, const DrakenVector* const* args, uint32_t nargs) {
    return fk_substring_dynamic_impl(FK_SUBSTR_DYN_RIGHT, args, nargs);
}

}  // extern "C"

namespace {

// draken_in_list's shape split (§11, ratified 2026-10-18). A compressed operand
// (dict or constant — draken_is_compressed) tests membership once per KEY and
// scatters the key bits to rows with cmp_dict_scatter; a dense operand tests per
// row. `hit(phys)` is the one membership predicate for both, so the answer is the
// same either way. A null row ends 0 in `out` on both paths: the scatter ANDs the
// validity, the row loop skips it. `out` must be zeroed. Returns false only when
// the per-key buffer cannot be allocated.
template <typename Hit>
bool fk_in_list_emit(const DrakenVector* v, bool negate, uint8_t* out, Hit hit) {
    const uint32_t n = v->length;
    if (draken_is_compressed(v)) {
        const uint32_t dl = v->data_length;
        auto* key_bits = static_cast<uint8_t*>(draken_malloc(dl > 0 ? dl : 1));
        if (key_bits == nullptr) return false;
        for (uint32_t k = 0; k < dl; ++k)
            key_bits[k] = (hit(k) != negate) ? 1u : 0u;
        draken::ops::cmp_dict_scatter(key_bits, dl, v->selection, v->validity, out, n);
        draken_free(key_bits);
        return true;
    }
    for (uint32_t i = 0; i < n; ++i) {
        if (!fk_row_valid(v, i)) continue;
        if (hit(v->selection[i]) != negate)
            out[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
    }
    return true;
}

}  // namespace

extern "C" {

VecResult draken_in_list(void* ctx, const DrakenVector* const* args, uint32_t nargs) {
    if (nargs != 1)
        return draken_error_sentinel("draken_in_list: expected 1 argument");
    if (ctx == nullptr)
        return draken_error_sentinel("draken_in_list: missing bind-time ctx (value set)");
    const auto* c = static_cast<const in_list_ctx*>(ctx);
    const uint8_t* payload = reinterpret_cast<const uint8_t*>(c) + sizeof(in_list_ctx);
    const DrakenVector* v = args[0];
    const bool negate = c->negate != 0;

    uint32_t n = v->length;
    size_t nb = (static_cast<size_t>(n) + 7) / 8;
    auto* out = static_cast<uint8_t*>(draken_malloc(nb > 0 ? nb : 1));
    if (out == nullptr) return draken_error_sentinel("allocation failed");
    std::memset(out, 0, nb > 0 ? nb : 1);
    uint8_t* validity = nullptr;
    if (v->validity != nullptr) {
        validity = static_cast<uint8_t*>(draken_malloc(nb > 0 ? nb : 1));
        if (validity == nullptr) { draken_free(out); return draken_error_sentinel("allocation failed"); }
        std::memcpy(validity, v->validity, nb > 0 ? nb : 1);
    }
    auto fail = [&](const char* msg) {
        draken_free(out);
        if (validity != nullptr) draken_free(validity);
        return draken_error_sentinel(msg);
    };

    bool ok;
    if (c->kind == 0) {   // int64 raw, sorted ascending — binary search per value
        const auto* items = reinterpret_cast<const int64_t*>(payload);
        const auto* items_end = items + c->count;
        // Operand width resolved once, outside the value loop.
        auto run = [&](const auto* data) {
            return fk_in_list_emit(v, negate, out, [&](uint32_t phys) {
                return std::binary_search(items, items_end, static_cast<int64_t>(data[phys]));
            });
        };
        switch (v->type) {
            case DRAKEN_INT8:   ok = run(static_cast<const int8_t*>(v->data)); break;
            case DRAKEN_INT16:  ok = run(static_cast<const int16_t*>(v->data)); break;
            case DRAKEN_INT32:
            case DRAKEN_DATE32: ok = run(static_cast<const int32_t*>(v->data)); break;
            case DRAKEN_INT64:
            case DRAKEN_DECIMAL:
            case DRAKEN_TIMESTAMP64:
                ok = run(static_cast<const int64_t*>(v->data)); break;
            case DRAKEN_BOOL: {
                // BOOL is bit-packed: value `phys` is bit `phys`; the set holds 0/1.
                const auto* bits = static_cast<const uint8_t*>(v->data);
                ok = fk_in_list_emit(v, negate, out, [&](uint32_t phys) {
                    return std::binary_search(items, items_end,
                                              static_cast<int64_t>((bits[phys >> 3] >> (phys & 7u)) & 1u));
                });
                break;
            }
            default:
                return fail("draken_in_list: integer-family operand required for kind-0 set");
        }
    } else if (c->kind == 3) {   // uint64 raw, sorted ascending — binary search per value
        const auto* items = reinterpret_cast<const uint64_t*>(payload);
        const auto* items_end = items + c->count;
        auto run = [&](const auto* data) {
            return fk_in_list_emit(v, negate, out, [&](uint32_t phys) {
                return std::binary_search(items, items_end, static_cast<uint64_t>(data[phys]));
            });
        };
        switch (v->type) {
            case DRAKEN_UINT8:  ok = run(static_cast<const uint8_t*>(v->data)); break;
            case DRAKEN_UINT16: ok = run(static_cast<const uint16_t*>(v->data)); break;
            case DRAKEN_UINT32: ok = run(static_cast<const uint32_t*>(v->data)); break;
            case DRAKEN_UINT64: ok = run(static_cast<const uint64_t*>(v->data)); break;
            default:
                return fail("draken_in_list: unsigned-integer operand required for kind-3 set");
        }
    } else if (c->kind == 4) {   // 16-byte raw (DECIMAL128 / UUID), sorted ascending
        // UUID rides this arm too: membership is byte EQUALITY, and two 16-byte
        // values are byte-equal exactly when their int128 readings are equal. The
        // sort order is only the binary search's own (the blob is packed in it).
        if (v->type != DRAKEN_DECIMAL128 && v->type != DRAKEN_UUID)
            return fail("draken_in_list: DECIMAL128 or UUID operand required for kind-4 set");
        // The payload follows an 8-byte header, so it is NOT 16-byte aligned and
        // an __int128 load straight from it would be misaligned. Copy the (small,
        // bind-time) set once into aligned storage and binary-search that.
        std::vector<__int128> items(c->count);
        if (c->count > 0)
            std::memcpy(items.data(), payload, static_cast<size_t>(c->count) * sizeof(__int128));
        const auto* data = static_cast<const __int128*>(v->data);
        ok = fk_in_list_emit(v, negate, out, [&](uint32_t phys) {
            return std::binary_search(items.begin(), items.end(), data[phys]);
        });
    } else if (c->kind == 2) {   // float64, FLOAT64 operand — total-order equality
        if (v->type != DRAKEN_FLOAT64)
            return fail("draken_in_list: FLOAT64 operand required for kind-2 set");
        // The engine's float equality is total-order: NaN = NaN, -0.0 = 0.0. NaN has
        // no place in a `<` order, so it is split out into one flag; the rest are
        // copied (the payload follows the 8-byte header, unaligned for a double load)
        // and sorted here — kind 2 carries no sortedness contract. Under `<`, -0.0 and
        // 0.0 are equivalent, so binary_search already matches them to each other.
        bool set_has_nan = false;
        std::vector<double> items;
        items.reserve(c->count);
        for (uint32_t e = 0; e < c->count; ++e) {
            double d;
            std::memcpy(&d, payload + static_cast<size_t>(e) * sizeof(double), sizeof(double));
            if (std::isnan(d)) set_has_nan = true;
            else items.push_back(d);
        }
        std::sort(items.begin(), items.end());
        const auto* data = static_cast<const double*>(v->data);
        ok = fk_in_list_emit(v, negate, out, [&](uint32_t phys) {
            const double d = data[phys];
            return std::isnan(d) ? set_has_nan
                                 : std::binary_search(items.begin(), items.end(), d);
        });
    } else if (c->kind == 1) {   // string entries: (u32 len + bytes), linear scan
        if (!fk_is_string(v->type))
            return fail("draken_in_list: string operand required for kind-1 set");
        const auto* sa = static_cast<const DrakenStringArena*>(v->data);
        ok = fk_in_list_emit(v, negate, out, [&](uint32_t phys) {
            const DrakenStringSlot* slot = &sa->slots[phys];
            uint32_t vlen = str_length(slot);
            const uint8_t* vdat = reinterpret_cast<const uint8_t*>(str_data(slot, sa->arena));
            const uint8_t* p = payload;
            for (uint32_t e = 0; e < c->count; ++e) {
                uint32_t elen;
                std::memcpy(&elen, p, 4);
                p += 4;
                if (elen == vlen && std::memcmp(p, vdat, elen) == 0) return true;
                p += elen;
            }
            return false;
        });
    } else {
        // Every kind is dispatched explicitly: this used to be a bare `else` that
        // read ANY unrecognised kind as string entries.
        return fail("draken_in_list: unsupported membership-set kind");
    }
    if (!ok) return fail("allocation failed");
    VecResult r{};
    r.data = out;
    r.validity = validity;
    r.selection = draken_identity_sel(n);
    r.owns_selection = false;
    r.data_length = n;
    r.length = n;
    r.type = DRAKEN_BOOL;
    r.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
    return r;
}

}  // extern "C"
