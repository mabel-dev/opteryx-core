#pragma once
// draken/ops/fixed_int_ops.h — templated kernels for int8_t / int16_t / int32_t.
//
// Template strategy:
//   T   = element type (int8_t, int16_t, int32_t)
//   TAG = corresponding DrakenType (DRAKEN_INT8, DRAKEN_INT16, DRAKEN_INT32)
//
// ARITHMETIC RESULT TYPE (Architect decision, D.6):
//   int8+int8   → int16 (DRAKEN_INT16)
//   int16+int16 → int32 (DRAKEN_INT32)
//   int32+int32 → int64 (DRAKEN_INT64)
//   Cross-width: promote narrower to the wider type first (lossless), then
//   the wider type's "next power" rule applies.
//   Rationale: there are no narrow-int arithmetic kernels to inherit;
//   the architect chose "widen to next power" for draken.
//
// COMPARE / BETWEEN / IN_LIST:
//   T values are widened to int64_t before comparison against int64_t scalar.
//
// SUM / MIN / MAX:
//   Accumulate into int64_t (avoids narrow-type overflow in reductions).
//
// GATHER (take / materialize / dictionary_encode):
//   Result type stays T (same width). Compact T elements in output.
//
// HASH:
//   Sign-extend T → int64_t → uint64_t, then simd_hash_i64.
//   Ensures value 5 as int8 hashes identically to 5 as int64.
//
// All internal helper symbols use fi_ prefix to avoid ODR clashes.

#include <stdint.h>
#include <stddef.h>
#include <string.h>
#include <stdexcept>
#include "ops/int64_checked.h"
#include "ops/int_divisor.h"     // I64Divisor — batch-constant DIV/MOD divisor
#include <limits>
#include <type_traits>
#include <unordered_map>
#include <vector>

#include <new>        // std::bad_alloc / placement new — not reliably pulled in by <stdexcept> on stricter libc++
#include "core/buffers.h"
#include "core/alloc.h"
#include "core/vector_alloc.h"
#include "ops/vec_result.h"
#include "ops/dict_take.h"
#include "ops/slice_shape.h"  // slice_keep_dict — the shared keep-or-flatten rule
#include "ops/int64_compare.h"    // CmpEq/Ne/Gt/Ge/Lt/Le, cmp_alloc_bool_buf,
                                  // cmp_copy_validity, cmp_and_validity
#include "ops/fixed_int_cmp_simd.h"  // native-width SIMD compare (identity operands)
#include "ops/int64_predicates.h" // BetweenOp<lo_incl,hi_incl>
#include "simd_hash.h"            // simd_hash_i64, NULL_HASH
#include "carchar_set.hpp"        // opteryx::carchar::CarcharSet

namespace draken { namespace ops {

// ===========================================================================
// NextWider: T → next wider signed type and its DRAKEN tag.
// ===========================================================================
template<typename T> struct NextWider;
template<> struct NextWider<int8_t>  {
    using type = int16_t;
    static constexpr DrakenType tag = DRAKEN_INT16;
};
template<> struct NextWider<int16_t> {
    using type = int32_t;
    static constexpr DrakenType tag = DRAKEN_INT32;
};
template<> struct NextWider<int32_t> {
    using type = int64_t;
    static constexpr DrakenType tag = DRAKEN_INT64;
};

// E33 — unsigned narrow widths widen to the next wider UNSIGNED type (same-sign,
// matching the signed ladder above). UINT64 has no entry here — it's the widest
// fixed-width unsigned type, so its arithmetic stays same-width (see u64_add
// etc., mirroring how int64_arithmetic.h's i64_add is also same-width/non-
// templated for the same reason).
template<> struct NextWider<uint8_t>  {
    using type = uint16_t;
    static constexpr DrakenType tag = DRAKEN_UINT16;
};
template<> struct NextWider<uint16_t> {
    using type = uint32_t;
    static constexpr DrakenType tag = DRAKEN_UINT32;
};
template<> struct NextWider<uint32_t> {
    using type = uint64_t;
    static constexpr DrakenType tag = DRAKEN_UINT64;
};

// ===========================================================================
// Internal helpers (fi_ prefix)
// ===========================================================================

static inline bool fi_row_valid(const uint8_t* validity, uint32_t i) noexcept {
    return (validity == nullptr) || ((validity[i >> 3] >> (i & 7)) & 1u);
}

static inline void fi_set_valid_bit(uint8_t* bitmap, uint32_t i) noexcept {
    bitmap[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
}

static inline uint8_t* fi_copy_validity(const uint8_t* src, uint32_t n) {
    if (src == nullptr) return nullptr;
    const uint32_t nb = (n + 7u) >> 3;
    const size_t bytes = nb > 0u ? static_cast<size_t>(nb) : 1u;
    uint8_t* dst = static_cast<uint8_t*>(draken_malloc(bytes));
    if (!dst) throw std::bad_alloc();
    memcpy(dst, src, nb);
    return dst;
}

static inline uint8_t* fi_normalize_validity(uint8_t* validity, uint32_t n) noexcept {
    if (validity == nullptr) return nullptr;
    const uint32_t nb = (n + 7u) >> 3;
    for (uint32_t k = 0; k < nb; ++k) {
        uint8_t expected = 0xFFu;
        if (k == nb - 1u && (n & 7u) != 0u)
            expected = static_cast<uint8_t>((1u << (n & 7u)) - 1u);
        if (validity[k] != expected) return validity;
    }
    draken_free(validity);
    return nullptr;
}

static inline uint8_t* fi_combine_validity(
    const uint8_t* a, const uint8_t* b, uint32_t n)
{
    if (a == nullptr && b == nullptr) return nullptr;
    const uint32_t nb = (n + 7u) >> 3;
    const size_t bytes = nb > 0u ? static_cast<size_t>(nb) : 1u;
    uint8_t* out = static_cast<uint8_t*>(draken_malloc(bytes));
    if (!out) throw std::bad_alloc();
    if (a != nullptr && b != nullptr)
        for (uint32_t k = 0; k < nb; ++k) out[k] = a[k] & b[k];
    else if (a != nullptr)
        memcpy(out, a, nb);
    else
        memcpy(out, b, nb);
    // Drop a fully-valid result so downstream takes the validity==nullptr path.
    return fi_normalize_validity(out, n);
}

template<typename T>
static inline T* fi_alloc(uint32_t n) {
    const size_t bytes = (n > 0u ? static_cast<size_t>(n) : 1u) * sizeof(T);
    T* p = static_cast<T*>(draken_malloc(bytes));
    if (!p) throw std::bad_alloc();
    return p;
}

template<typename T, DrakenType TAG>
static inline VecResult fi_make_dense(T* data, uint8_t* validity, uint32_t n) {
    VecResult r;
    r.data           = data;
    r.validity       = validity;
    r.selection      = draken_identity_sel(n);
    r.owns_selection = false;
    r.data_length    = n;
    r.length         = n;
    r.type           = TAG;
    r.flags          = static_cast<uint8_t>(DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION);
    return r;
}

// ===========================================================================
// ARITHMETIC (D.6 widen-to-next-power) — int8/16/32/64 element-wise.
//
// P9.1 (unify binops onto the registry kernel_fn ABI). Reads every operand as
// int64 (sign-extended through its declared width, via selection so all three
// vector shapes work uniformly), applies the op with the proven i64 semantics
// (div/mod by zero raises, C truncation toward zero — matches int64_arithmetic.h),
// and writes the D.6 result width: int8→int16, int16→int32, int32→int64; for
// cross-width the wider operand's rank wins. Add/sub/mul cannot overflow the
// widened result, so the downcast to the result width is lossless. Output is
// dense; validity is the per-logical-row AND of the inputs.
//
// TRUE division (BOP_DIVIDE → float64) is NOT handled here — the dispatch routes
// it to the float path. Covers PLUS/MINUS/MULTIPLY/MODULO/INT_DIVIDE only.
// ===========================================================================

// Operand storage types are resolved ONCE per batch (fi_with_*_operand) and the
// row loops are instantiated per (left type, right type, op): no per-row switch
// on DrakenType or op code. Each operand is read through the uniform
// data[selection[i]] access and widened to the 64-bit compute type.
template<typename T> struct FiType { using type = T; };

// Signed-space operands. E33: also UINT8/16/32 — their full range fits in int64's
// positive half, so a signed-vs-narrow-unsigned pair (e.g. INT32 + UINT16) can
// compute here safely. UINT64 is deliberately NOT handled — its range doesn't fit
// in int64_t; UINT64 x UINT64/narrow-unsigned goes through fi_uint_arith below,
// and UINT64 x signed is the DECIMAL128 escape (draken_binop).
template<typename F>
static inline VecResult fi_with_i64_operand(DrakenType t, F&& f) {
    switch (t) {
        case DRAKEN_INT8:   return f(FiType<int8_t>{});
        case DRAKEN_INT16:  return f(FiType<int16_t>{});
        case DRAKEN_INT32:  return f(FiType<int32_t>{});
        case DRAKEN_INT64:  return f(FiType<int64_t>{});
        case DRAKEN_UINT8:  return f(FiType<uint8_t>{});
        case DRAKEN_UINT16: return f(FiType<uint16_t>{});
        case DRAKEN_UINT32: return f(FiType<uint32_t>{});
        default: throw std::invalid_argument("fi_int_arith: non-integer operand");
    }
}

// D.6 result width = next-power of the wider operand width. E33: extended with an
// "effective rank" that maps narrow-unsigned types (UINT8/16/32) to the rank of
// the smallest SIGNED type that fully covers their range (matches
// type_unification.py's cross-sign lattice) before applying the same
// widen-the-max-rank-by-one rule used for pure-signed pairs.
template<typename T> constexpr int fi_signed_rank() {
    if constexpr (std::is_same<T, int8_t>::value)   return 0;
    if constexpr (std::is_same<T, uint8_t>::value)  return 1;  // needs INT16
    if constexpr (std::is_same<T, int16_t>::value)  return 1;
    if constexpr (std::is_same<T, uint16_t>::value) return 2;  // needs INT32
    if constexpr (std::is_same<T, int32_t>::value)  return 2;
    if constexpr (std::is_same<T, uint32_t>::value) return 3;  // needs INT64
    if constexpr (std::is_same<T, int64_t>::value)  return 3;
    return -1;
}
template<typename TA, typename TB> struct FiIntResult {
    static constexpr int ra = fi_signed_rank<TA>(), rb = fi_signed_rank<TB>();
    static_assert(ra >= 0 && rb >= 0, "FiIntResult: non-integer operand");
    static constexpr int r = ra > rb ? ra : rb;
    using W = typename std::conditional<r == 0, int16_t,          // int8  → int16
              typename std::conditional<r == 1, int32_t,          // int16 → int32
                                        int64_t>::type>::type;    // int32/int64 → int64
    static constexpr DrakenType tag = r == 0 ? DRAKEN_INT16 : r == 1 ? DRAKEN_INT32 : DRAKEN_INT64;
};

// Overflow FAILS LOUD (ops/int64_checked.h), never wraps; INT64_MIN / -1 never
// reaches idiv; a zero divisor on a live row raises. A narrow result (operands
// <= 16 bits) is computed exactly in int64 and always fits W.
template<typename Op, typename TA, typename TB>
static inline VecResult fi_int_arith_op(const DrakenVector& a, const DrakenVector& b) {
    using R = FiIntResult<TA, TB>;
    using W = typename R::W;
    const uint32_t n = a.length;
    const TA* const ad = static_cast<const TA*>(a.data);
    const TB* const bd = static_cast<const TB*>(b.data);
    const uint32_t* const asel = a.selection;
    const uint32_t* const bsel = b.selection;
    W* dst = fi_alloc<W>(n);
    auto xat = [ad, asel](uint32_t i) { return static_cast<int64_t>(ad[asel[i]]); };
    if constexpr (Op::kDivMod) {
        // §11 constant-divisor dispatch (ratified 2026-10-10): a batch-constant
        // divisor with |d| >= 2 divides by a precomputed magic multiplier
        // (ops/int_divisor.h) instead of one hardware divide per row. Nothing can
        // fail there. d in {-1, 0, 1} — and a NULL constant whose slot happens to
        // hold one — takes the uniform loop below, which owns those rules.
        if (n > 0u && draken_is_constant(&b)) {
            const int64_t d = static_cast<int64_t>(bd[bsel[0]]);
            if (d >= 2 || d <= -2) {
                const I64Divisor dv = i64_divisor(d);
                if constexpr (std::is_same<Op, I64OvfDiv>::value) {
                    for (uint32_t i = 0; i < n; ++i) dst[i] = static_cast<W>(i64_div_by(dv, xat(i)));
                } else {
                    static_assert(std::is_same<Op, I64OvfMod>::value, "fi_int_arith_op: div/mod only");
                    for (uint32_t i = 0; i < n; ++i) dst[i] = static_cast<W>(i64_mod_by(dv, xat(i)));
                }
                return fi_make_dense<W, R::tag>(dst, fi_combine_validity(a.validity, b.validity, n), n);
            }
        }
    }
    i64_checked_rows<Op>(n, dst, xat,
        [bd, bsel](uint32_t i) { return static_cast<int64_t>(bd[bsel[i]]); },
        a.validity, b.validity);
    return fi_make_dense<W, R::tag>(dst, fi_combine_validity(a.validity, b.validity, n), n);
}

template<typename TA, typename TB>
static inline VecResult fi_int_arith_typed(int op, const DrakenVector& a, const DrakenVector& b) {
    // op codes match BCBinaryOpCode: 1=PLUS 2=MINUS 3=MULTIPLY 5=MODULO 6=INT_DIVIDE.
    switch (op) {
        case 1: return fi_int_arith_op<I64OvfAdd, TA, TB>(a, b);
        case 2: return fi_int_arith_op<I64OvfSub, TA, TB>(a, b);
        case 3: return fi_int_arith_op<I64OvfMul, TA, TB>(a, b);
        case 5: return fi_int_arith_op<I64OvfMod, TA, TB>(a, b);
        case 6: return fi_int_arith_op<I64OvfDiv, TA, TB>(a, b);
        default: throw std::invalid_argument("fi_int_arith: unsupported op");
    }
}

// Integer arithmetic entry (PLUS/MINUS/MULTIPLY/MODULO/INT_DIVIDE), D.6 result width.
static inline VecResult fi_int_arith(int op, const DrakenVector& a, const DrakenVector& b) {
    if (a.length != b.length)
        throw std::invalid_argument("fi_int_arith: length mismatch");
    return fi_with_i64_operand(a.type, [&](auto ta) {
        return fi_with_i64_operand(b.type, [&](auto tb) {
            return fi_int_arith_typed<typename decltype(ta)::type,
                                      typename decltype(tb)::type>(op, a, b);
        });
    });
}

// ===========================================================================
// E33 — all-unsigned cross-width arithmetic, mirroring fi_int_arith/fi_read_i64
// exactly but in uint64_t space (zero-extend, unsigned div/mod). add/sub/mul
// overflow fails loud (ruling 2026-09-29, superseding E33's wrap). Used only when
// BOTH operands are unsigned (UINT8/16/32/64 in any combination); a signed
// operand paired with UINT64 cannot go through here (doesn't fit int64_t) and
// is the DECIMAL128 escape in draken_binop instead.
// ===========================================================================

template<typename F>
static inline VecResult fi_with_u64_operand(DrakenType t, F&& f) {
    switch (t) {
        case DRAKEN_UINT8:  return f(FiType<uint8_t>{});
        case DRAKEN_UINT16: return f(FiType<uint16_t>{});
        case DRAKEN_UINT32: return f(FiType<uint32_t>{});
        case DRAKEN_UINT64: return f(FiType<uint64_t>{});
        default: throw std::invalid_argument("fi_uint_arith: non-unsigned-integer operand");
    }
}

// Same-width widens by one step (mirroring FiIntResult's convention for
// pure-signed pairs); UINT64 is the ceiling (stays UINT64, matching int64→int64).
template<typename TA, typename TB> struct FiUintResult {
    static constexpr int ra = sizeof(TA) == 1 ? 0 : sizeof(TA) == 2 ? 1 : sizeof(TA) == 4 ? 2 : 3;
    static constexpr int rb = sizeof(TB) == 1 ? 0 : sizeof(TB) == 2 ? 1 : sizeof(TB) == 4 ? 2 : 3;
    static constexpr int r = ra > rb ? ra : rb;
    using W = typename std::conditional<r == 0, uint16_t,
              typename std::conditional<r == 1, uint32_t, uint64_t>::type>::type;
    static constexpr DrakenType tag = r == 0 ? DRAKEN_UINT16 : r == 1 ? DRAKEN_UINT32 : DRAKEN_UINT64;
};

template<typename Op, typename TA, typename TB>
static inline VecResult fi_uint_arith_op(const DrakenVector& a, const DrakenVector& b) {
    using R = FiUintResult<TA, TB>;
    using W = typename R::W;
    const uint32_t n = a.length;
    const TA* const ad = static_cast<const TA*>(a.data);
    const TB* const bd = static_cast<const TB*>(b.data);
    const uint32_t* const asel = a.selection;
    const uint32_t* const bsel = b.selection;
    W* dst = fi_alloc<W>(n);
    u_checked_rows<Op, W>(n, dst,
        [ad, asel](uint32_t i) { return static_cast<uint64_t>(ad[asel[i]]); },
        [bd, bsel](uint32_t i) { return static_cast<uint64_t>(bd[bsel[i]]); },
        a.validity, b.validity);
    return fi_make_dense<W, R::tag>(dst, fi_combine_validity(a.validity, b.validity, n), n);
}

// All-unsigned cross-width arithmetic. add / sub / mul are overflow-checked and FAIL
// LOUD (ops/int64_checked.h) — including a subtraction below zero and a result above
// the result width; div / mod by zero on a live row raises.
template<typename TA, typename TB>
static inline VecResult fi_uint_arith_typed(int op, const DrakenVector& a, const DrakenVector& b) {
    switch (op) {
        case 1: return fi_uint_arith_op<U64OvfAdd, TA, TB>(a, b);
        case 2: return fi_uint_arith_op<U64OvfSub, TA, TB>(a, b);
        case 3: return fi_uint_arith_op<U64OvfMul, TA, TB>(a, b);
        case 5: return fi_uint_arith_op<U64OvfMod, TA, TB>(a, b);
        case 6: return fi_uint_arith_op<U64OvfDiv, TA, TB>(a, b);
        default: throw std::invalid_argument("fi_uint_arith: unsupported op");
    }
}

static inline VecResult fi_uint_arith(int op, const DrakenVector& a, const DrakenVector& b) {
    if (a.length != b.length)
        throw std::invalid_argument("fi_uint_arith: length mismatch");
    return fi_with_u64_operand(a.type, [&](auto ta) {
        return fi_with_u64_operand(b.type, [&](auto tb) {
            return fi_uint_arith_typed<typename decltype(ta)::type,
                                       typename decltype(tb)::type>(op, a, b);
        });
    });
}

// ===========================================================================
// HASH — sign-extend T → int64_t → uint64_t, then simd_hash_i64
// ===========================================================================

template<typename T, DrakenType TAG>
static inline void fixed_int_hash(
    const DrakenVector& v, uint64_t* out, uint32_t n)
{
    if (n == 0) return;
    const T*       data     = static_cast<const T*>(v.data);
    const uint8_t* validity = v.validity;
    uint64_t scratch[1024];

    uint32_t i = 0;
    while (i < n) {
        const uint32_t block = (n - i < 1024u) ? (n - i) : 1024u;
        if (validity != nullptr) {
            for (uint32_t j = 0; j < block; ++j) {
                const uint64_t is_valid =
                    (validity[(i + j) >> 3] >> ((i + j) & 7)) & 1u;
                const uint64_t raw = static_cast<uint64_t>(
                    static_cast<int64_t>(data[v.selection[i + j]]));
                scratch[j] = (raw * is_valid) | (NULL_HASH * (1u - is_valid));
            }
        } else {
            for (uint32_t j = 0; j < block; ++j)
                scratch[j] = static_cast<uint64_t>(
                    static_cast<int64_t>(data[v.selection[i + j]]));
        }
        simd_hash_i64(scratch, out + i, block);
        i += block;
    }
}

// ===========================================================================
// HASH — DRAKEN_BOOL: bit-packed (1 bit/value), accessed via the uniform
// pattern data[selection[i]] at bit granularity:
//   bit = (data[code >> 3] >> (code & 7)) & 1   where code = selection[i]
// Seed is the bit value (0 or 1) widened to uint64_t; null rows bake NULL_HASH.
// Matches fixed_int_hash's branchless null-select so true/false/null collide
// consistently across the dense and compressed (data_length distinct) paths.
// ===========================================================================
static inline void hash_bool(const DrakenVector& v, uint64_t* out, uint32_t n) {
    if (n == 0) return;
    const uint8_t* data     = static_cast<const uint8_t*>(v.data);
    const uint8_t* validity = v.validity;
    uint64_t scratch[1024];

    uint32_t i = 0;
    while (i < n) {
        const uint32_t block = (n - i < 1024u) ? (n - i) : 1024u;
        if (validity != nullptr) {
            for (uint32_t j = 0; j < block; ++j) {
                const uint64_t is_valid =
                    (validity[(i + j) >> 3] >> ((i + j) & 7)) & 1u;
                const uint32_t code = v.selection[i + j];
                const uint64_t raw  = (data[code >> 3] >> (code & 7u)) & 1u;
                scratch[j] = (raw * is_valid) | (NULL_HASH * (1u - is_valid));
            }
        } else {
            for (uint32_t j = 0; j < block; ++j) {
                const uint32_t code = v.selection[i + j];
                scratch[j] = (data[code >> 3] >> (code & 7u)) & 1u;
            }
        }
        simd_hash_i64(scratch, out + i, block);
        i += block;
    }
}

// ===========================================================================
// COMPARE SCALAR — widen T to int64_t, compare against int64_t scalar
// ===========================================================================

// Identity == true: selection is the identity permutation, so index data[pos]
// directly — contiguous loads the compiler can vectorise. Identity == false:
// gather data[selection[pos]]. Same answer either way (CLAUDE.md §11 hint-based
// dispatch, ratified identity fast path; the caller selects the specialisation from
// the input's DRAKEN_SEL_IDENTITY flag and falls back to the uniform gather form).
template<typename T, typename Op, bool Identity>
static inline void fi_cmp_scalar_kernel(
    const T*        data,
    const uint32_t* selection,
    int64_t         scalar,
    const uint8_t*  src_null,
    uint8_t*        dst,
    uint32_t        n)
{
    const uint32_t whole_bytes = n >> 3;
    // Identity: native-width SIMD (ops/fixed_int_cmp_simd.h) writes whole bytes for
    // rows [0, 8*b0); the uniform loops below finish the rest. b0 == 0 when there is
    // no SIMD target or the scalar does not fit T — the loops then do all the work.
    uint32_t b0 = 0;
    if constexpr (Identity) {
        b0 = fi_native_cmp_vs<T, Op>(data, scalar, dst, n) >> 3;
        if (src_null != nullptr)
            for (uint32_t b = 0; b < b0; ++b) dst[b] &= src_null[b];
    }
    auto at = [&](uint32_t pos) -> int64_t {
        if constexpr (Identity) return static_cast<int64_t>(data[pos]);
        else                    return static_cast<int64_t>(data[selection[pos]]);
    };
    // Pack the 8 comparisons for logical rows [base, base+8) into one byte.
    auto pack = [&](uint32_t base) -> uint8_t {
        return static_cast<uint8_t>(
            (static_cast<unsigned>(Op::apply(at(base+0), scalar)) << 0) |
            (static_cast<unsigned>(Op::apply(at(base+1), scalar)) << 1) |
            (static_cast<unsigned>(Op::apply(at(base+2), scalar)) << 2) |
            (static_cast<unsigned>(Op::apply(at(base+3), scalar)) << 3) |
            (static_cast<unsigned>(Op::apply(at(base+4), scalar)) << 4) |
            (static_cast<unsigned>(Op::apply(at(base+5), scalar)) << 5) |
            (static_cast<unsigned>(Op::apply(at(base+6), scalar)) << 6) |
            (static_cast<unsigned>(Op::apply(at(base+7), scalar)) << 7));
    };
    if (src_null == nullptr) {
        for (uint32_t b = b0; b < whole_bytes; ++b) dst[b] = pack(b << 3);
        for (uint32_t i = whole_bytes << 3; i < n; ++i)
            if (Op::apply(at(i), scalar))
                dst[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
    } else {
        for (uint32_t b = b0; b < whole_bytes; ++b)
            dst[b] = static_cast<uint8_t>(pack(b << 3) & src_null[b]);
        for (uint32_t i = whole_bytes << 3; i < n; ++i)
            if ((src_null[i >> 3] >> (i & 7)) & 1u)
                if (Op::apply(at(i), scalar))
                    dst[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
    }
}

template<typename T, typename Op>
static inline VecResult fi_compare_scalar_impl(const DrakenVector& v, int64_t scalar) {
    const uint32_t n        = v.length;
    const T*       data     = static_cast<const T*>(v.data);
    const uint8_t* src_null = v.validity;

    if (draken_is_constant(&v))
        return cmp_constant_bool_result(
            Op::apply(static_cast<int64_t>(data[0]), scalar), src_null, n);

    if (draken_is_dict(&v)) {
        const uint32_t dl = v.data_length;
        uint8_t* db = static_cast<uint8_t*>(draken_malloc(dl));
        if (!db) throw std::bad_alloc();
        for (uint32_t k = 0; k < dl; ++k)
            db[k] = Op::apply(static_cast<int64_t>(data[k]), scalar) ? 1u : 0u;
        VecResult r;
        try { r = cmp_dict_bool_result(db, v); }
        catch (...) { draken_free(db); throw; }
        draken_free(db);
        return r;
    }

    uint8_t* dst      = cmp_alloc_bool_buf(n);
    uint8_t* out_null = nullptr;
    if (src_null != nullptr) {
        try { out_null = cmp_copy_validity(src_null, n); }
        catch (...) { draken_free(dst); throw; }
    }
    if (v.flags & DRAKEN_SEL_IDENTITY)
        fi_cmp_scalar_kernel<T, Op, true>(data, v.selection, scalar, src_null, dst, n);
    else
        fi_cmp_scalar_kernel<T, Op, false>(data, v.selection, scalar, src_null, dst, n);

    VecResult r;
    r.data           = dst;
    r.validity       = out_null;
    r.selection      = draken_identity_sel(n);
    r.owns_selection = false;
    r.data_length    = n;
    r.length         = n;
    r.type           = DRAKEN_BOOL;
    r.flags          = static_cast<uint8_t>(DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION);
    return r;
}

template<typename T>
static inline VecResult fixed_int_compare_scalar(
    const DrakenVector& v, int64_t scalar, int op)
{
    switch (op) {
        case 0: return fi_compare_scalar_impl<T, CmpEq>(v, scalar);
        case 1: return fi_compare_scalar_impl<T, CmpNe>(v, scalar);
        case 2: return fi_compare_scalar_impl<T, CmpGt>(v, scalar);
        case 3: return fi_compare_scalar_impl<T, CmpGe>(v, scalar);
        case 4: return fi_compare_scalar_impl<T, CmpLt>(v, scalar);
        default: return fi_compare_scalar_impl<T, CmpLe>(v, scalar);
    }
}

// ===========================================================================
// COMPARE VECTOR — both operands same type T, widened to int64_t
// ===========================================================================

// Identity == true requires BOTH operands identity-selected (contiguous loads);
// any other mix takes the uniform gather form. Same answer either way (§11).
template<typename T, typename Op, bool Identity>
static inline void fi_cmp_vector_kernel(
    const T*        a_data, const uint32_t* a_sel,
    const T*        b_data, const uint32_t* b_sel,
    const uint8_t*  comb_null,
    uint8_t*        dst,
    uint32_t        n)
{
    const uint32_t whole_bytes = n >> 3;
    // Identity: native-width SIMD for rows [0, 8*b0); see fi_cmp_scalar_kernel.
    uint32_t b0 = 0;
    if constexpr (Identity) {
        b0 = fi_native_cmp_vv<T, Op>(a_data, b_data, dst, n) >> 3;
        if (comb_null != nullptr)
            for (uint32_t b = 0; b < b0; ++b) dst[b] &= comb_null[b];
    }
    auto at_a = [&](uint32_t pos) -> int64_t {
        if constexpr (Identity) return static_cast<int64_t>(a_data[pos]);
        else                    return static_cast<int64_t>(a_data[a_sel[pos]]);
    };
    auto at_b = [&](uint32_t pos) -> int64_t {
        if constexpr (Identity) return static_cast<int64_t>(b_data[pos]);
        else                    return static_cast<int64_t>(b_data[b_sel[pos]]);
    };
    auto pack = [&](uint32_t base) -> uint8_t {
        return static_cast<uint8_t>(
            (static_cast<unsigned>(Op::apply(at_a(base+0), at_b(base+0))) << 0) |
            (static_cast<unsigned>(Op::apply(at_a(base+1), at_b(base+1))) << 1) |
            (static_cast<unsigned>(Op::apply(at_a(base+2), at_b(base+2))) << 2) |
            (static_cast<unsigned>(Op::apply(at_a(base+3), at_b(base+3))) << 3) |
            (static_cast<unsigned>(Op::apply(at_a(base+4), at_b(base+4))) << 4) |
            (static_cast<unsigned>(Op::apply(at_a(base+5), at_b(base+5))) << 5) |
            (static_cast<unsigned>(Op::apply(at_a(base+6), at_b(base+6))) << 6) |
            (static_cast<unsigned>(Op::apply(at_a(base+7), at_b(base+7))) << 7));
    };
    if (comb_null == nullptr) {
        for (uint32_t b = b0; b < whole_bytes; ++b) dst[b] = pack(b << 3);
        for (uint32_t i = whole_bytes << 3; i < n; ++i)
            if (Op::apply(at_a(i), at_b(i)))
                dst[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
    } else {
        for (uint32_t b = b0; b < whole_bytes; ++b)
            dst[b] = static_cast<uint8_t>(pack(b << 3) & comb_null[b]);
        for (uint32_t i = whole_bytes << 3; i < n; ++i)
            if ((comb_null[i >> 3] >> (i & 7)) & 1u)
                if (Op::apply(at_a(i), at_b(i)))
                    dst[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
    }
}

template<typename T, typename Op>
static inline VecResult fi_compare_vector_impl(
    const DrakenVector& a, const DrakenVector& b)
{
    const uint32_t n = a.length;
    if (b.length != n)
        throw std::invalid_argument("fi_compare_vector: operand lengths must match");
    const T* a_data = static_cast<const T*>(a.data);
    const T* b_data = static_cast<const T*>(b.data);

    if (draken_is_constant(&a) && draken_is_constant(&b)) {
        uint8_t* comb = cmp_and_validity(a.validity, b.validity, n);
        VecResult r;
        try {
            r = cmp_constant_bool_result(
                Op::apply(static_cast<int64_t>(a_data[0]),
                          static_cast<int64_t>(b_data[0])), comb, n);
        } catch (...) { if (comb) draken_free(comb); throw; }
        if (comb) draken_free(comb);
        return r;
    }

    // constant ⇄ non-constant → the scalar path, which carries the dict
    // (compressed) and dense fast paths on the non-constant side — the same
    // §11-ratified reduction int64_compare.h's compare_vector_impl makes. Without
    // it `WHERE int16_col <> literal` ran the two-gather vector kernel over every
    // row (ClickBench Q01/Q07: 36% of busy samples, 2026-10-17). A NULL constant
    // (validity present) stays on the validity-aware generic path below.
    if (draken_is_constant(&b) && b.validity == nullptr)
        return fi_compare_scalar_impl<T, Op>(a, static_cast<int64_t>(b_data[0]));
    if (draken_is_constant(&a) && a.validity == nullptr)
        return fi_compare_scalar_impl<T, typename ReversedOp<Op>::type>(
            b, static_cast<int64_t>(a_data[0]));

    uint8_t* out_null = cmp_and_validity(a.validity, b.validity, n);
    uint8_t* dst = nullptr;
    try { dst = cmp_alloc_bool_buf(n); }
    catch (...) { if (out_null) draken_free(out_null); throw; }

    if (a.flags & b.flags & DRAKEN_SEL_IDENTITY)
        fi_cmp_vector_kernel<T, Op, true>(
            a_data, a.selection, b_data, b.selection, out_null, dst, n);
    else
        fi_cmp_vector_kernel<T, Op, false>(
            a_data, a.selection, b_data, b.selection, out_null, dst, n);

    VecResult r;
    r.data           = dst;
    r.validity       = out_null;
    r.selection      = draken_identity_sel(n);
    r.owns_selection = false;
    r.data_length    = n;
    r.length         = n;
    r.type           = DRAKEN_BOOL;
    r.flags          = static_cast<uint8_t>(DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION);
    return r;
}

template<typename T>
static inline VecResult fixed_int_compare_vector(
    const DrakenVector& a, const DrakenVector& b, int op)
{
    switch (op) {
        case 0: return fi_compare_vector_impl<T, CmpEq>(a, b);
        case 1: return fi_compare_vector_impl<T, CmpNe>(a, b);
        case 2: return fi_compare_vector_impl<T, CmpGt>(a, b);
        case 3: return fi_compare_vector_impl<T, CmpGe>(a, b);
        case 4: return fi_compare_vector_impl<T, CmpLt>(a, b);
        default: return fi_compare_vector_impl<T, CmpLe>(a, b);
    }
}

// ===========================================================================
// REDUCTIONS — accumulate into int64_t
// ===========================================================================

template<typename T>
static inline uint32_t fixed_int_sum(
    const DrakenVector& v, int64_t* out_value) noexcept
{
    const uint32_t n        = v.length;
    const T*       data     = static_cast<const T*>(v.data);
    const uint8_t* validity = v.validity;
    int64_t total = 0;
    uint32_t count = 0;

    if (validity == nullptr) {
        count = n;
        if (v.flags & DRAKEN_SEL_IDENTITY) {
            for (uint32_t i = 0; i < n; ++i) total += static_cast<int64_t>(data[i]);
        } else {
            for (uint32_t i = 0; i < n; ++i) total += static_cast<int64_t>(data[v.selection[i]]);
        }
    } else {
        if (v.flags & DRAKEN_SEL_IDENTITY) {
            for (uint32_t i = 0; i < n; ++i) {
                const uint32_t valid = (validity[i >> 3] >> (i & 7)) & 1u;
                total += static_cast<int64_t>(data[i]) * static_cast<int64_t>(valid);
                count += valid;
            }
        } else {
            for (uint32_t i = 0; i < n; ++i) {
                const uint32_t valid = (validity[i >> 3] >> (i & 7)) & 1u;
                total += static_cast<int64_t>(data[v.selection[i]]) * static_cast<int64_t>(valid);
                count += valid;
            }
        }
    }
    *out_value = total;
    return count;
}

template<typename T>
static inline uint32_t fixed_int_min(
    const DrakenVector& v, int64_t* out_min) noexcept
{
    const uint32_t n        = v.length;
    const T*       data     = static_cast<const T*>(v.data);
    const uint8_t* validity = v.validity;
    int64_t m = static_cast<int64_t>(std::numeric_limits<T>::max());
    uint32_t count = 0;

    if (validity == nullptr) {
        count = n;
        if (v.flags & DRAKEN_SEL_IDENTITY) {
            for (uint32_t i = 0; i < n; ++i) {
                const int64_t val = static_cast<int64_t>(data[i]);
                m = val < m ? val : m;
            }
        } else {
            for (uint32_t i = 0; i < n; ++i) {
                const int64_t val = static_cast<int64_t>(data[v.selection[i]]);
                m = val < m ? val : m;
            }
        }
    } else {
        if (v.flags & DRAKEN_SEL_IDENTITY) {
            for (uint32_t i = 0; i < n; ++i) {
                if ((validity[i >> 3] >> (i & 7)) & 1u) {
                    const int64_t val = static_cast<int64_t>(data[i]);
                    m = val < m ? val : m;
                    ++count;
                }
            }
        } else {
            for (uint32_t i = 0; i < n; ++i) {
                if ((validity[i >> 3] >> (i & 7)) & 1u) {
                    const int64_t val = static_cast<int64_t>(data[v.selection[i]]);
                    m = val < m ? val : m;
                    ++count;
                }
            }
        }
    }
    *out_min = m;
    return count;
}

template<typename T>
static inline uint32_t fixed_int_max(
    const DrakenVector& v, int64_t* out_max) noexcept
{
    const uint32_t n        = v.length;
    const T*       data     = static_cast<const T*>(v.data);
    const uint8_t* validity = v.validity;
    int64_t m = static_cast<int64_t>(std::numeric_limits<T>::min());
    uint32_t count = 0;

    if (validity == nullptr) {
        count = n;
        if (v.flags & DRAKEN_SEL_IDENTITY) {
            for (uint32_t i = 0; i < n; ++i) {
                const int64_t val = static_cast<int64_t>(data[i]);
                m = val > m ? val : m;
            }
        } else {
            for (uint32_t i = 0; i < n; ++i) {
                const int64_t val = static_cast<int64_t>(data[v.selection[i]]);
                m = val > m ? val : m;
            }
        }
    } else {
        if (v.flags & DRAKEN_SEL_IDENTITY) {
            for (uint32_t i = 0; i < n; ++i) {
                if ((validity[i >> 3] >> (i & 7)) & 1u) {
                    const int64_t val = static_cast<int64_t>(data[i]);
                    m = val > m ? val : m;
                    ++count;
                }
            }
        } else {
            for (uint32_t i = 0; i < n; ++i) {
                if ((validity[i >> 3] >> (i & 7)) & 1u) {
                    const int64_t val = static_cast<int64_t>(data[v.selection[i]]);
                    m = val > m ? val : m;
                    ++count;
                }
            }
        }
    }
    *out_max = m;
    return count;
}

// ===========================================================================
// ARITHMETIC — result type is NextWider<T>::type
// div/mod by zero on a live row raises (ruling 2026-09-29). Null propagation: binary AND; unary copies.
// ===========================================================================

template<typename T>
static inline VecResult fixed_int_add(const DrakenVector& a, const DrakenVector& b) {
    using W = typename NextWider<T>::type;
    constexpr DrakenType WTAG = NextWider<T>::tag;
    if (a.length != b.length) throw std::invalid_argument("fixed_int_add: length mismatch");
    const uint32_t n = a.length;
    const T* ad = static_cast<const T*>(a.data);
    const T* bd = static_cast<const T*>(b.data);
    W* dst = fi_alloc<W>(n);
    for (uint32_t i = 0; i < n; ++i)
        dst[i] = static_cast<W>(ad[a.selection[i]]) + static_cast<W>(bd[b.selection[i]]);
    return fi_make_dense<W, WTAG>(dst, fi_combine_validity(a.validity, b.validity, n), n);
}

// Scalar arithmetic (vector x int64 scalar) for the narrow widths. The result
// type is W = NextWider<T>. The operation is computed EXACTLY in int64 (checked,
// ops/int64_checked.h) and the result must then fit W — otherwise it FAILS LOUD
// (per batch), like every other INT overflow. The scalar is never cast to W
// first: that silently truncated any scalar outside W's range (INT8 + 70000).
// Logical rows only (selection followed), NULL rows skipped on the error rescan.
// div/mod: zero divisor -> 0 (unchanged, separate ruling); a narrow dividend
// cannot overflow, so those never trip the range check.
// UNSIGNED source (UINT8/16/32): the result width W is unsigned too, and the int64
// scalar may be negative (UINT8 + -1). The operation is computed EXACTLY in int128
// (an unsigned value < 2^32 against an int64 scalar cannot overflow it) and the
// result must lie in [0, max(W)] — otherwise it fails loud, like every other
// overflow. A subtraction below zero is exactly that case.
template<typename T, int OPC>
static inline VecResult fixed_uint_scalar_checked(const DrakenVector& a, int64_t scalar) {
    using W = typename NextWider<T>::type;
    constexpr DrakenType WTAG = NextWider<T>::tag;
    constexpr __int128 wmax = static_cast<__int128>(std::numeric_limits<W>::max());
    const uint32_t n = a.length;
    const T* ad = static_cast<const T*>(a.data);
    const __int128 sv = static_cast<__int128>(scalar);
    auto calc = [&](uint32_t i, bool& bad) -> W {
        const __int128 x = static_cast<__int128>(ad[a.selection[i]]);
        __int128 r = 0;
        if (OPC == 1) r = x + sv;
        else if (OPC == 2) r = x - sv;
        else if (OPC == 3) r = x * sv;
        else if (OPC == 6) r = (sv == 0) ? 0 : x / sv;     // zero divisor reported below
        else               r = (sv == 0) ? 0 : x % sv;
        bad = (r < 0) | (r > wmax) | ((OPC >= 5) & (sv == 0));
        return static_cast<W>(r);
    };
    W* dst = fi_alloc<W>(n);
    bool any = false;
    for (uint32_t i = 0; i < n; ++i) { bool bad; dst[i] = calc(i, bad); any |= bad; }
    if (any) {
        for (uint32_t i = 0; i < n; ++i) {
            bool bad;
            calc(i, bad);
            if (bad && fi_row_valid(a.validity, i)) {
                draken_free(dst);
                const std::string w = "UINT" + std::to_string(sizeof(W) * 8);
                const char* nm = OPC == 1 ? "addition" : OPC == 2 ? "subtraction"
                               : OPC == 3 ? "multiplication" : OPC == 6 ? "division" : "modulo";
                if (OPC >= 5 && sv == 0)
                    throw std::domain_error(
                        w + " " + nm + " by zero: the divisor is 0 — fail loud, never a silent 0");
                throw std::overflow_error(
                    w + " " + nm + " overflow: exact integer result is outside " + w +
                    " — fail loud, never a wrapped answer");
            }
        }
    }
    return fi_make_dense<W, WTAG>(dst, fi_copy_validity(a.validity, n), n);
}

template<typename T, typename Op>
static inline VecResult fixed_int_scalar_checked(const DrakenVector& a, int64_t scalar) {
    using W = typename NextWider<T>::type;
    constexpr DrakenType WTAG = NextWider<T>::tag;
    static_assert(std::is_signed<T>::value, "unsigned sources use fixed_uint_scalar_checked");
    constexpr int64_t wmin = static_cast<int64_t>(std::numeric_limits<W>::min());
    constexpr int64_t wmax = static_cast<int64_t>(std::numeric_limits<W>::max());
    const uint32_t n = a.length;
    const T* ad = static_cast<const T*>(a.data);
    W* dst = fi_alloc<W>(n);
    bool any = false;
    for (uint32_t i = 0; i < n; ++i) {
        int64_t r;
        bool o = Op::apply(static_cast<int64_t>(ad[a.selection[i]]), scalar, r);
        o |= (r < wmin) | (r > wmax);
        dst[i] = static_cast<W>(r);
        any |= o;
    }
    if (any) {
        for (uint32_t i = 0; i < n; ++i) {
            int64_t r;
            bool o = Op::apply(static_cast<int64_t>(ad[a.selection[i]]), scalar, r);
            o |= (r < wmin) | (r > wmax);
            if (o && fi_row_valid(a.validity, i)) {
                draken_free(dst);
                if (Op::kDivMod && scalar == 0)
                    throw std::domain_error(
                        std::string("INT") + std::to_string(sizeof(W) * 8) + " " + Op::kName +
                        " by zero: the divisor is 0 — fail loud, never a silent 0");
                throw std::overflow_error(
                    std::string("INT") + std::to_string(sizeof(W) * 8) + " " + Op::kName +
                    " overflow: exact integer result exceeds INT" +
                    std::to_string(sizeof(W) * 8) + " — fail loud, never a wrapped answer");
            }
        }
    }
    return fi_make_dense<W, WTAG>(dst, fi_copy_validity(a.validity, n), n);
}

template<typename T>
static inline VecResult fixed_int_add_scalar(const DrakenVector& a, int64_t scalar) {
    if constexpr (std::is_unsigned<T>::value) return fixed_uint_scalar_checked<T, 1>(a, scalar);
    else return fixed_int_scalar_checked<T, I64OvfAdd>(a, scalar);
}

template<typename T>
static inline VecResult fixed_int_sub(const DrakenVector& a, const DrakenVector& b) {
    using W = typename NextWider<T>::type;
    constexpr DrakenType WTAG = NextWider<T>::tag;
    if (a.length != b.length) throw std::invalid_argument("fixed_int_sub: length mismatch");
    const uint32_t n = a.length;
    const T* ad = static_cast<const T*>(a.data);
    const T* bd = static_cast<const T*>(b.data);
    W* dst = fi_alloc<W>(n);
    if constexpr (std::is_unsigned<T>::value) {
        // add / mul of two narrow unsigned values always fit the next width; a
        // subtraction below zero does not — fail loud, never wrap (ops/int64_checked.h).
        u_checked_rows<U64OvfSub, W>(n, dst,
            [&](uint32_t i) { return static_cast<uint64_t>(ad[a.selection[i]]); },
            [&](uint32_t i) { return static_cast<uint64_t>(bd[b.selection[i]]); },
            a.validity, b.validity);
    } else {
        for (uint32_t i = 0; i < n; ++i)
            dst[i] = static_cast<W>(ad[a.selection[i]]) - static_cast<W>(bd[b.selection[i]]);
    }
    return fi_make_dense<W, WTAG>(dst, fi_combine_validity(a.validity, b.validity, n), n);
}

template<typename T>
static inline VecResult fixed_int_sub_scalar(const DrakenVector& a, int64_t scalar) {
    if constexpr (std::is_unsigned<T>::value) return fixed_uint_scalar_checked<T, 2>(a, scalar);
    else return fixed_int_scalar_checked<T, I64OvfSub>(a, scalar);
}

template<typename T>
static inline VecResult fixed_int_mul(const DrakenVector& a, const DrakenVector& b) {
    using W = typename NextWider<T>::type;
    constexpr DrakenType WTAG = NextWider<T>::tag;
    if (a.length != b.length) throw std::invalid_argument("fixed_int_mul: length mismatch");
    const uint32_t n = a.length;
    const T* ad = static_cast<const T*>(a.data);
    const T* bd = static_cast<const T*>(b.data);
    W* dst = fi_alloc<W>(n);
    for (uint32_t i = 0; i < n; ++i)
        dst[i] = static_cast<W>(ad[a.selection[i]]) * static_cast<W>(bd[b.selection[i]]);
    return fi_make_dense<W, WTAG>(dst, fi_combine_validity(a.validity, b.validity, n), n);
}

template<typename T>
static inline VecResult fixed_int_mul_scalar(const DrakenVector& a, int64_t scalar) {
    if constexpr (std::is_unsigned<T>::value) return fixed_uint_scalar_checked<T, 3>(a, scalar);
    else return fixed_int_scalar_checked<T, I64OvfMul>(a, scalar);
}

// Vector x vector DIV / MOD run the draken_binop integer loops (fi_int_arith_op /
// fi_uint_arith_op) — one signed and one unsigned implementation, not a copy per
// width. The OpsTable dispatches on a.type and both operands are T (as before), so
// only the <T, T> instantiation is pulled in here; its D.6 result width equals
// NextWider<T>.
template<typename T>
static inline VecResult fixed_int_div(const DrakenVector& a, const DrakenVector& b) {
    if (a.length != b.length) throw std::invalid_argument("fixed_int_div: length mismatch");
    if constexpr (std::is_unsigned<T>::value) return fi_uint_arith_op<U64OvfDiv, T, T>(a, b);
    else return fi_int_arith_op<I64OvfDiv, T, T>(a, b);
}

template<typename T>
static inline VecResult fixed_int_div_scalar(const DrakenVector& a, int64_t scalar) {
    if constexpr (std::is_unsigned<T>::value) return fixed_uint_scalar_checked<T, 6>(a, scalar);
    else return fixed_int_scalar_checked<T, I64OvfDiv>(a, scalar);
}

template<typename T>
static inline VecResult fixed_int_mod(const DrakenVector& a, const DrakenVector& b) {
    if (a.length != b.length) throw std::invalid_argument("fixed_int_mod: length mismatch");
    if constexpr (std::is_unsigned<T>::value) return fi_uint_arith_op<U64OvfMod, T, T>(a, b);
    else return fi_int_arith_op<I64OvfMod, T, T>(a, b);
}

template<typename T>
static inline VecResult fixed_int_mod_scalar(const DrakenVector& a, int64_t scalar) {
    if constexpr (std::is_unsigned<T>::value) return fixed_uint_scalar_checked<T, 5>(a, scalar);
    else return fixed_int_scalar_checked<T, I64OvfMod>(a, scalar);
}

// Unary negation: widened so -(INT8_MIN) = 128 fits in int16, etc.
template<typename T>
static inline VecResult fixed_int_neg(const DrakenVector& a) {
    using W = typename NextWider<T>::type;
    constexpr DrakenType WTAG = NextWider<T>::tag;
    const uint32_t n = a.length;
    const T* ad = static_cast<const T*>(a.data);
    W* dst = fi_alloc<W>(n);
    for (uint32_t i = 0; i < n; ++i)
        dst[i] = -static_cast<W>(ad[a.selection[i]]);
    return fi_make_dense<W, WTAG>(dst, fi_copy_validity(a.validity, n), n);
}

// ===========================================================================
// GATHER — take / materialize / dictionary_encode (result stays type T)
// ===========================================================================

template<typename T, DrakenType TAG>
static inline VecResult fixed_int_take(
    const DrakenVector& v, const int32_t* indices, uint32_t n_indices)
{
    const uint32_t n        = n_indices;
    const T*       data     = static_cast<const T*>(v.data);
    const uint8_t* src_null = v.validity;

    // Compression-preserving + compacting gather (see ops/dict_take.h).
    if (v.data_length <= n && draken_is_compressed(&v))
        return fixed_dict_compact_take<T, TAG>(v, indices, n);

    T* dst = fi_alloc<T>(n);

    uint8_t* out_null = nullptr;
    if (src_null != nullptr && n > 0) {
        const uint32_t nb = (n + 7u) >> 3;
        out_null = static_cast<uint8_t*>(draken_malloc(nb));
        if (!out_null) { draken_free(dst); throw std::bad_alloc(); }
        memset(out_null, 0, nb);
    }

    for (uint32_t i = 0; i < n; ++i) {
        const uint32_t src_idx = static_cast<uint32_t>(indices[i]);
        if (!fi_row_valid(src_null, src_idx)) {
            dst[i] = T(0);
        } else {
            dst[i] = data[v.selection[src_idx]];
            if (out_null != nullptr) fi_set_valid_bit(out_null, i);
        }
    }

    out_null = fi_normalize_validity(out_null, n);

    VecResult r;
    r.data           = dst;
    r.validity       = out_null;
    r.selection      = draken_identity_sel(n);
    r.owns_selection = false;
    r.data_length    = n;
    r.length         = n;
    r.type           = TAG;
    r.flags          = static_cast<uint8_t>(DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION);
    return r;
}

template<typename T, DrakenType TAG>
static inline VecResult fixed_int_materialize(const DrakenVector& v) {
    const uint32_t n        = v.length;
    const T*       data     = static_cast<const T*>(v.data);
    const uint8_t* src_null = v.validity;

    T* dst = fi_alloc<T>(n);

    for (uint32_t i = 0; i < n; ++i) {
        if (src_null != nullptr && !((src_null[i >> 3] >> (i & 7)) & 1u))
            dst[i] = T(0);
        else
            dst[i] = data[v.selection[i]];
    }

    VecResult r;
    r.data           = dst;
    r.validity       = fi_copy_validity(src_null, n);
    r.selection      = draken_identity_sel(n);
    r.owns_selection = false;
    r.data_length    = n;
    r.length         = n;
    r.type           = TAG;
    r.flags          = static_cast<uint8_t>(DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION);
    return r;
}

template<typename T, DrakenType TAG>
static inline VecResult fixed_int_dictionary_encode(const DrakenVector& v) {
    const uint32_t n        = v.length;
    const T*       data     = static_cast<const T*>(v.data);
    const uint8_t* src_null = v.validity;

    if (n == 0) {
        T* d = fi_alloc<T>(1); d[0] = T(0);
        VecResult r;
        r.data = d; r.validity = nullptr;
        r.selection = draken_identity_sel(0); r.owns_selection = false;
        r.data_length = 0; r.length = 0; r.type = TAG; r.flags = 0;
        return r;
    }

    std::unordered_map<T, uint32_t> value_to_code;
    value_to_code.reserve(n < 256u ? n : 256u);
    std::vector<T> dict_values;

    for (uint32_t i = 0; i < n; ++i) {
        if (!fi_row_valid(src_null, i)) continue;
        T val = data[v.selection[i]];
        if (value_to_code.find(val) == value_to_code.end()) {
            uint32_t code = static_cast<uint32_t>(dict_values.size());
            value_to_code[val] = code;
            dict_values.push_back(val);
        }
    }

    const uint32_t dict_size = static_cast<uint32_t>(dict_values.size());

    if (dict_size == 0) {
        T* d = fi_alloc<T>(1); d[0] = T(0);
        uint8_t* out_null = nullptr;
        if (src_null != nullptr) {
            const uint32_t nb = (n + 7u) >> 3;
            out_null = static_cast<uint8_t*>(draken_malloc(nb));
            if (!out_null) { draken_free(d); throw std::bad_alloc(); }
            memcpy(out_null, src_null, nb);
        }
        VecResult r;
        r.data = d; r.validity = out_null;
        r.selection = draken_zero_sel(n); r.owns_selection = false;
        r.data_length = 1; r.length = n; r.type = TAG; r.flags = 0;
        return r;
    }

    T* dict_buf = static_cast<T*>(draken_malloc(dict_size * sizeof(T)));
    if (!dict_buf) throw std::bad_alloc();
    for (uint32_t k = 0; k < dict_size; ++k) dict_buf[k] = dict_values[k];

    uint32_t* codes = static_cast<uint32_t*>(draken_malloc(n * sizeof(uint32_t)));
    if (!codes) { draken_free(dict_buf); throw std::bad_alloc(); }
    for (uint32_t i = 0; i < n; ++i)
        codes[i] = fi_row_valid(src_null, i) ? value_to_code.at(data[v.selection[i]]) : 0u;

    uint8_t* out_null = nullptr;
    if (src_null != nullptr) {
        const uint32_t nb = (n + 7u) >> 3;
        out_null = static_cast<uint8_t*>(draken_malloc(nb));
        if (!out_null) { draken_free(dict_buf); draken_free(codes); throw std::bad_alloc(); }
        memcpy(out_null, src_null, nb);
    }

    VecResult r;
    r.data = dict_buf; r.validity = out_null;
    r.selection = codes; r.owns_selection = true;
    r.data_length = dict_size; r.length = n; r.type = TAG; r.flags = 0;
    return r;
}

// ===========================================================================
// BETWEEN — widen T to int64_t, compare against int64_t lo/hi
// ===========================================================================

// Inner loop, factored out of fi_between_impl so the selection lookup can be a
// COMPILE-TIME choice rather than a per-row one. Identity == true reads data[pos]
// contiguously (which is what lets the compiler vectorise the 8-way pack);
// Identity == false gathers data[selection[pos]]. Same answer either way — the
// accessor is the only difference, everything downstream is one shared body, so
// a dense vector and a dictionary vector cannot drift apart.
//
// This is the same shape specialisation int64_predicates.h's between_kernel and
// ops/ipv4_predicates.h already use, and it is here for the same reason: the
// gather is what blocks vectorisation, so hoisting it out of the dense case is
// the whole win. §11's identity/compressed fast paths (ratified 2026-08-06)
// cover it; the narrow widths were simply never given one, so an INT64 column's
// BETWEEN took the fast path and the same predicate on an INT32/UINT32 column —
// an IPv4 address after the CIDR-to-range rewrite, for one — did not.
template<typename T, bool lo_incl, bool hi_incl, bool Identity>
static inline void fi_between_kernel(
    const T*        data,
    const uint32_t* selection,
    int64_t         lo,
    int64_t         hi,
    const uint8_t*  src_null,
    uint8_t*        dst,
    uint32_t        n)
{
    using Op = BetweenOp<lo_incl, hi_incl>;
    const uint32_t whole_bytes = n >> 3;
    auto at = [&](uint32_t pos) -> int64_t {
        if constexpr (Identity) return static_cast<int64_t>(data[pos]);
        else                    return static_cast<int64_t>(data[selection[pos]]);
    };

    if (src_null == nullptr) {
        for (uint32_t b = 0; b < whole_bytes; ++b) {
            const uint32_t base = b << 3;
            dst[b] = static_cast<uint8_t>(
                (static_cast<unsigned>(Op::apply(at(base+0), lo, hi)) << 0) |
                (static_cast<unsigned>(Op::apply(at(base+1), lo, hi)) << 1) |
                (static_cast<unsigned>(Op::apply(at(base+2), lo, hi)) << 2) |
                (static_cast<unsigned>(Op::apply(at(base+3), lo, hi)) << 3) |
                (static_cast<unsigned>(Op::apply(at(base+4), lo, hi)) << 4) |
                (static_cast<unsigned>(Op::apply(at(base+5), lo, hi)) << 5) |
                (static_cast<unsigned>(Op::apply(at(base+6), lo, hi)) << 6) |
                (static_cast<unsigned>(Op::apply(at(base+7), lo, hi)) << 7));
        }
        for (uint32_t i = whole_bytes << 3; i < n; ++i)
            if (Op::apply(at(i), lo, hi))
                dst[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
    } else {
        // Branchless: AND the packed result with the validity byte so a null row
        // yields 0 without a per-row branch.
        for (uint32_t b = 0; b < whole_bytes; ++b) {
            const uint32_t base = b << 3;
            const uint8_t m = static_cast<uint8_t>(
                (static_cast<unsigned>(Op::apply(at(base+0), lo, hi)) << 0) |
                (static_cast<unsigned>(Op::apply(at(base+1), lo, hi)) << 1) |
                (static_cast<unsigned>(Op::apply(at(base+2), lo, hi)) << 2) |
                (static_cast<unsigned>(Op::apply(at(base+3), lo, hi)) << 3) |
                (static_cast<unsigned>(Op::apply(at(base+4), lo, hi)) << 4) |
                (static_cast<unsigned>(Op::apply(at(base+5), lo, hi)) << 5) |
                (static_cast<unsigned>(Op::apply(at(base+6), lo, hi)) << 6) |
                (static_cast<unsigned>(Op::apply(at(base+7), lo, hi)) << 7));
            dst[b] = static_cast<uint8_t>(m & src_null[b]);
        }
        for (uint32_t i = whole_bytes << 3; i < n; ++i)
            if ((src_null[i >> 3] >> (i & 7)) & 1u)
                if (Op::apply(at(i), lo, hi))
                    dst[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
    }
}

template<typename T, bool lo_incl, bool hi_incl>
static inline VecResult fi_between_impl(
    const DrakenVector& v, int64_t lo, int64_t hi)
{
    const uint32_t n        = v.length;
    const T*       data     = static_cast<const T*>(v.data);
    const uint8_t* src_null = v.validity;

    if (draken_is_constant(&v))
        return cmp_constant_bool_result(
            BetweenOp<lo_incl, hi_incl>::apply(static_cast<int64_t>(data[0]), lo, hi),
            src_null, n);

    if (draken_is_dict(&v)) {
        const uint32_t dl = v.data_length;
        uint8_t* db = static_cast<uint8_t*>(draken_malloc(dl));
        if (!db) throw std::bad_alloc();
        for (uint32_t k = 0; k < dl; ++k)
            db[k] = BetweenOp<lo_incl, hi_incl>::apply(
                        static_cast<int64_t>(data[k]), lo, hi) ? 1u : 0u;
        VecResult r;
        try { r = cmp_dict_bool_result(db, v); }
        catch (...) { draken_free(db); throw; }
        draken_free(db);
        return r;
    }

    uint8_t* dst      = cmp_alloc_bool_buf(n);
    uint8_t* out_null = nullptr;
    if (src_null != nullptr) {
        try { out_null = cmp_copy_validity(src_null, n); }
        catch (...) { draken_free(dst); throw; }
    }

    // The dense claim is CHECKED, not assumed: DRAKEN_SEL_IDENTITY is a layout
    // hint ("0 = don't know", buffers.h), so a missing flag costs a gather and
    // never a wrong answer. `data_length >= n` is verified too — the identity
    // path reads data[0 .. n-1] directly, and a vector that claimed identity
    // while carrying a shorter data buffer would read out of bounds rather than
    // merely answer slowly.
    const bool identity = ((v.flags & DRAKEN_SEL_IDENTITY) != 0u)
                       && (v.data_length >= n);
    if (identity)
        fi_between_kernel<T, lo_incl, hi_incl, true >(data, v.selection, lo, hi, src_null, dst, n);
    else
        fi_between_kernel<T, lo_incl, hi_incl, false>(data, v.selection, lo, hi, src_null, dst, n);

    VecResult r;
    r.data = dst; r.validity = out_null;
    r.selection = draken_identity_sel(n); r.owns_selection = false;
    r.data_length = n; r.length = n; r.type = DRAKEN_BOOL;
    r.flags = static_cast<uint8_t>(DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION);
    return r;
}

template<typename T>
static inline VecResult fixed_int_between(
    const DrakenVector& v, int64_t lo, int64_t hi, bool lo_incl, bool hi_incl)
{
    if (lo_incl) {
        if (hi_incl) return fi_between_impl<T, true,  true >(v, lo, hi);
        else         return fi_between_impl<T, true,  false>(v, lo, hi);
    } else {
        if (hi_incl) return fi_between_impl<T, false, true >(v, lo, hi);
        else         return fi_between_impl<T, false, false>(v, lo, hi);
    }
}

// ===========================================================================
// IN_LIST — sign-extend T → int64_t → uint64_t, hash, probe set
// §1 EXCEPTION (same as int64): hash-only, no key verification.
// ===========================================================================

template<typename T>
static inline VecResult fixed_int_in_list(
    const DrakenVector& v,
    const opteryx::carchar::CarcharSet& set)
{
    const uint32_t n        = v.length;
    const T*       data     = static_cast<const T*>(v.data);
    const uint8_t* src_null = v.validity;

    if (draken_is_constant(&v)) {
        uint64_t raw = static_cast<uint64_t>(static_cast<int64_t>(data[0]));
        uint64_t h;
        simd_hash_i64(&raw, &h, 1);
        return cmp_constant_bool_result(set.contains(h), src_null, n);
    }

    if (draken_is_dict(&v)) {
        const uint32_t dl = v.data_length;
        uint8_t* db = static_cast<uint8_t*>(draken_malloc(dl));
        if (!db) throw std::bad_alloc();
        uint64_t scratch[1024], hashes[1024];
        uint32_t done = 0;
        while (done < dl) {
            const uint32_t block = (dl - done < 1024u) ? (dl - done) : 1024u;
            for (uint32_t j = 0; j < block; ++j)
                scratch[j] = static_cast<uint64_t>(
                    static_cast<int64_t>(data[done + j]));
            simd_hash_i64(scratch, hashes, block);
            for (uint32_t j = 0; j < block; ++j)
                db[done + j] = set.contains(hashes[j]) ? 1u : 0u;
            done += block;
        }
        VecResult r;
        try { r = cmp_dict_bool_result(db, v); }
        catch (...) { draken_free(db); throw; }
        draken_free(db);
        return r;
    }

    uint8_t* dst      = cmp_alloc_bool_buf(n);
    uint8_t* out_null = nullptr;
    if (src_null != nullptr) {
        try { out_null = cmp_copy_validity(src_null, n); }
        catch (...) { draken_free(dst); throw; }
    }

    uint64_t scratch[1024], hashes[1024];
    uint32_t i = 0;
    while (i < n) {
        const uint32_t block = (n - i < 1024u) ? (n - i) : 1024u;
        for (uint32_t j = 0; j < block; ++j)
            scratch[j] = static_cast<uint64_t>(
                static_cast<int64_t>(data[v.selection[i + j]]));
        simd_hash_i64(scratch, hashes, block);
        if (src_null == nullptr) {
            for (uint32_t j = 0; j < block; ++j)
                if (set.contains(hashes[j]))
                    dst[(i + j) >> 3] |= static_cast<uint8_t>(1u << ((i + j) & 7));
        } else {
            for (uint32_t j = 0; j < block; ++j) {
                const uint32_t row = i + j;
                if ((src_null[row >> 3] >> (row & 7)) & 1u)
                    if (set.contains(hashes[j]))
                        dst[row >> 3] |= static_cast<uint8_t>(1u << (row & 7));
            }
        }
        i += block;
    }

    VecResult r;
    r.data = dst; r.validity = out_null;
    r.selection = draken_identity_sel(n); r.owns_selection = false;
    r.data_length = n; r.length = n; r.type = DRAKEN_BOOL;
    r.flags = static_cast<uint8_t>(DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION);
    return r;
}

// ===========================================================================
// PROMOTION — lossless widening for cross-width dispatch
// ===========================================================================

template<typename FromT, typename ToT, DrakenType ToTag>
static inline VecResult fi_promote(const DrakenVector& v) {
    const uint32_t n = v.length;
    const FromT* data = static_cast<const FromT*>(v.data);
    ToT* dst = fi_alloc<ToT>(n);
    for (uint32_t i = 0; i < n; ++i)
        dst[i] = static_cast<ToT>(data[v.selection[i]]);
    return fi_make_dense<ToT, ToTag>(dst, fi_copy_validity(v.validity, n), n);
}

static inline VecResult promote_i8_to_i16(const DrakenVector& v)  { return fi_promote<int8_t,  int16_t, DRAKEN_INT16>(v); }
static inline VecResult promote_i8_to_i32(const DrakenVector& v)  { return fi_promote<int8_t,  int32_t, DRAKEN_INT32>(v); }
static inline VecResult promote_i8_to_i64(const DrakenVector& v)  { return fi_promote<int8_t,  int64_t, DRAKEN_INT64>(v); }
static inline VecResult promote_i16_to_i32(const DrakenVector& v) { return fi_promote<int16_t, int32_t, DRAKEN_INT32>(v); }
static inline VecResult promote_i16_to_i64(const DrakenVector& v) { return fi_promote<int16_t, int64_t, DRAKEN_INT64>(v); }
static inline VecResult promote_i32_to_i64(const DrakenVector& v) { return fi_promote<int32_t, int64_t, DRAKEN_INT64>(v); }

// Promote v to target_type (must be wider than v.type for integer types).
static inline VecResult promote_narrow_int(const DrakenVector& v, DrakenType target) {
    if (v.type == DRAKEN_INT8) {
        if (target == DRAKEN_INT16) return promote_i8_to_i16(v);
        if (target == DRAKEN_INT32) return promote_i8_to_i32(v);
        if (target == DRAKEN_INT64) return promote_i8_to_i64(v);
    } else if (v.type == DRAKEN_INT16) {
        if (target == DRAKEN_INT32) return promote_i16_to_i32(v);
        if (target == DRAKEN_INT64) return promote_i16_to_i64(v);
    } else if (v.type == DRAKEN_INT32) {
        if (target == DRAKEN_INT64) return promote_i32_to_i64(v);
    }
    throw std::invalid_argument("promote_narrow_int: invalid type combination");
}

// ===========================================================================
// Public entry-point wrappers — instantiate templates for each width
// ===========================================================================

// --- INT8 ---
static inline void     hash_int8(const DrakenVector& v, uint64_t* o, uint32_t n) { fixed_int_hash<int8_t,  DRAKEN_INT8>(v, o, n); }
static inline VecResult i8_compare_scalar(const DrakenVector& v, int64_t s, int op) { return fixed_int_compare_scalar<int8_t>(v, s, op); }
static inline VecResult i8_compare_vector(const DrakenVector& a, const DrakenVector& b, int op) { return fixed_int_compare_vector<int8_t>(a, b, op); }
static inline uint32_t  i8_sum(const DrakenVector& v, int64_t* o) { return fixed_int_sum<int8_t>(v, o); }
static inline uint32_t  i8_min(const DrakenVector& v, int64_t* o) { return fixed_int_min<int8_t>(v, o); }
static inline uint32_t  i8_max(const DrakenVector& v, int64_t* o) { return fixed_int_max<int8_t>(v, o); }
static inline VecResult i8_add(const DrakenVector& a, const DrakenVector& b)   { return fixed_int_add<int8_t>(a, b); }
static inline VecResult i8_add_scalar(const DrakenVector& a, int64_t s)        { return fixed_int_add_scalar<int8_t>(a, s); }
static inline VecResult i8_sub(const DrakenVector& a, const DrakenVector& b)   { return fixed_int_sub<int8_t>(a, b); }
static inline VecResult i8_sub_scalar(const DrakenVector& a, int64_t s)        { return fixed_int_sub_scalar<int8_t>(a, s); }
static inline VecResult i8_mul(const DrakenVector& a, const DrakenVector& b)   { return fixed_int_mul<int8_t>(a, b); }
static inline VecResult i8_mul_scalar(const DrakenVector& a, int64_t s)        { return fixed_int_mul_scalar<int8_t>(a, s); }
static inline VecResult i8_div(const DrakenVector& a, const DrakenVector& b)   { return fixed_int_div<int8_t>(a, b); }
static inline VecResult i8_div_scalar(const DrakenVector& a, int64_t s)        { return fixed_int_div_scalar<int8_t>(a, s); }
static inline VecResult i8_mod(const DrakenVector& a, const DrakenVector& b)   { return fixed_int_mod<int8_t>(a, b); }
static inline VecResult i8_mod_scalar(const DrakenVector& a, int64_t s)        { return fixed_int_mod_scalar<int8_t>(a, s); }
static inline VecResult i8_neg(const DrakenVector& a)                           { return fixed_int_neg<int8_t>(a); }
static inline VecResult i8_take(const DrakenVector& v, const int32_t* idx, uint32_t n) { return fixed_int_take<int8_t,  DRAKEN_INT8>(v, idx, n); }

static inline void fi_copy_validity_range(uint8_t* dst, const uint8_t* src,
                                           uint32_t start, uint32_t n) noexcept {
    if (n == 0) return;
    const uint32_t nb = (n + 7u) >> 3;
    if ((start & 7u) == 0) {
        std::memcpy(dst, src + (start >> 3), nb);
    } else {
        const uint32_t shift = start & 7u;
        const uint32_t byte0 = start >> 3;
        const uint32_t last_src_byte = (start + n - 1u) >> 3;
        for (uint32_t i = 0; i < nb; ++i) {
            const uint8_t lo = src[byte0 + i] >> shift;
            const uint8_t hi = (byte0 + i < last_src_byte)
                               ? src[byte0 + i + 1] << (8u - shift) : 0u;
            dst[i] = lo | hi;
        }
    }
    if (n & 7u) dst[nb - 1] &= static_cast<uint8_t>((1u << (n & 7u)) - 1u);
}

template<typename T, DrakenType TAG>
static inline VecResult fixed_int_slice(const DrakenVector& v, uint32_t start, uint32_t length) {
    const uint32_t n        = length;
    const T*       data     = static_cast<const T*>(v.data);
    const uint8_t* src_null = v.validity;

    uint8_t* out_null = nullptr;
    if (src_null != nullptr && n > 0u) {
        const uint32_t nb = (n + 7u) >> 3;
        out_null = static_cast<uint8_t*>(draken_malloc(nb));
        if (!out_null) throw std::bad_alloc();
        fi_copy_validity_range(out_null, src_null, start, n);
        out_null = fi_normalize_validity(out_null, n);
    }

    // Keep the source's dictionary when that copies strictly fewer bytes than
    // flattening it. One rule for every fixed-width family (ops/slice_shape.h);
    // the width arithmetic there makes this unreachable for types <= 4 bytes.
    VecResult kept;
    if (slice_keep_dict<T>(v, start, n, out_null, TAG, kept)) return kept;


    T* dst = fi_alloc<T>(n);

    // Physical memcpy valid ONLY when selection is identity; data_length==length
    // also admits a PERMUTATION which would silently reorder. Require IDENTITY.
    if (draken_is_dense(&v) && (v.flags & DRAKEN_SEL_IDENTITY)) {
        std::memcpy(dst, data + start, n * sizeof(T));
    } else {
        for (uint32_t i = 0; i < n; ++i)
            dst[i] = data[v.selection[start + i]];
    }


    VecResult r;
    r.data           = dst;
    r.validity       = out_null;
    r.selection      = draken_identity_sel(n);
    r.owns_selection = false;
    r.data_length    = n;
    r.length         = n;
    r.type           = TAG;
    r.flags          = static_cast<uint8_t>(DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION);
    return r;
}

static inline VecResult i8_slice(const DrakenVector& v, uint32_t s, uint32_t n)  { return fixed_int_slice<int8_t,  DRAKEN_INT8>(v, s, n); }
static inline VecResult i8_materialize(const DrakenVector& v)                    { return fixed_int_materialize<int8_t,  DRAKEN_INT8>(v); }
static inline VecResult i8_dictionary_encode(const DrakenVector& v)                       { return fixed_int_dictionary_encode<int8_t,  DRAKEN_INT8>(v); }
static inline VecResult i8_between(const DrakenVector& v, int64_t lo, int64_t hi, bool li, bool hi_i) { return fixed_int_between<int8_t>(v, lo, hi, li, hi_i); }
static inline VecResult i8_in_list(const DrakenVector& v, const opteryx::carchar::CarcharSet& s) { return fixed_int_in_list<int8_t>(v, s); }

// --- INT16 ---
static inline void     hash_int16(const DrakenVector& v, uint64_t* o, uint32_t n) { fixed_int_hash<int16_t, DRAKEN_INT16>(v, o, n); }
static inline VecResult i16_compare_scalar(const DrakenVector& v, int64_t s, int op) { return fixed_int_compare_scalar<int16_t>(v, s, op); }
static inline VecResult i16_compare_vector(const DrakenVector& a, const DrakenVector& b, int op) { return fixed_int_compare_vector<int16_t>(a, b, op); }
static inline uint32_t  i16_sum(const DrakenVector& v, int64_t* o) { return fixed_int_sum<int16_t>(v, o); }
static inline uint32_t  i16_min(const DrakenVector& v, int64_t* o) { return fixed_int_min<int16_t>(v, o); }
static inline uint32_t  i16_max(const DrakenVector& v, int64_t* o) { return fixed_int_max<int16_t>(v, o); }
static inline VecResult i16_add(const DrakenVector& a, const DrakenVector& b)   { return fixed_int_add<int16_t>(a, b); }
static inline VecResult i16_add_scalar(const DrakenVector& a, int64_t s)        { return fixed_int_add_scalar<int16_t>(a, s); }
static inline VecResult i16_sub(const DrakenVector& a, const DrakenVector& b)   { return fixed_int_sub<int16_t>(a, b); }
static inline VecResult i16_sub_scalar(const DrakenVector& a, int64_t s)        { return fixed_int_sub_scalar<int16_t>(a, s); }
static inline VecResult i16_mul(const DrakenVector& a, const DrakenVector& b)   { return fixed_int_mul<int16_t>(a, b); }
static inline VecResult i16_mul_scalar(const DrakenVector& a, int64_t s)        { return fixed_int_mul_scalar<int16_t>(a, s); }
static inline VecResult i16_div(const DrakenVector& a, const DrakenVector& b)   { return fixed_int_div<int16_t>(a, b); }
static inline VecResult i16_div_scalar(const DrakenVector& a, int64_t s)        { return fixed_int_div_scalar<int16_t>(a, s); }
static inline VecResult i16_mod(const DrakenVector& a, const DrakenVector& b)   { return fixed_int_mod<int16_t>(a, b); }
static inline VecResult i16_mod_scalar(const DrakenVector& a, int64_t s)        { return fixed_int_mod_scalar<int16_t>(a, s); }
static inline VecResult i16_neg(const DrakenVector& a)                           { return fixed_int_neg<int16_t>(a); }
static inline VecResult i16_take(const DrakenVector& v, const int32_t* idx, uint32_t n) { return fixed_int_take<int16_t, DRAKEN_INT16>(v, idx, n); }
static inline VecResult i16_slice(const DrakenVector& v, uint32_t s, uint32_t n) { return fixed_int_slice<int16_t, DRAKEN_INT16>(v, s, n); }
static inline VecResult i16_materialize(const DrakenVector& v)                    { return fixed_int_materialize<int16_t, DRAKEN_INT16>(v); }
static inline VecResult i16_dictionary_encode(const DrakenVector& v)                       { return fixed_int_dictionary_encode<int16_t, DRAKEN_INT16>(v); }
static inline VecResult i16_between(const DrakenVector& v, int64_t lo, int64_t hi, bool li, bool hi_i) { return fixed_int_between<int16_t>(v, lo, hi, li, hi_i); }
static inline VecResult i16_in_list(const DrakenVector& v, const opteryx::carchar::CarcharSet& s) { return fixed_int_in_list<int16_t>(v, s); }

// --- INT32 ---
static inline void     hash_int32(const DrakenVector& v, uint64_t* o, uint32_t n) { fixed_int_hash<int32_t, DRAKEN_INT32>(v, o, n); }
static inline VecResult i32_compare_scalar(const DrakenVector& v, int64_t s, int op) { return fixed_int_compare_scalar<int32_t>(v, s, op); }
static inline VecResult i32_compare_vector(const DrakenVector& a, const DrakenVector& b, int op) { return fixed_int_compare_vector<int32_t>(a, b, op); }
static inline uint32_t  i32_sum(const DrakenVector& v, int64_t* o) { return fixed_int_sum<int32_t>(v, o); }
static inline uint32_t  i32_min(const DrakenVector& v, int64_t* o) { return fixed_int_min<int32_t>(v, o); }
static inline uint32_t  i32_max(const DrakenVector& v, int64_t* o) { return fixed_int_max<int32_t>(v, o); }
static inline VecResult i32_add(const DrakenVector& a, const DrakenVector& b)   { return fixed_int_add<int32_t>(a, b); }
static inline VecResult i32_add_scalar(const DrakenVector& a, int64_t s)        { return fixed_int_add_scalar<int32_t>(a, s); }
static inline VecResult i32_sub(const DrakenVector& a, const DrakenVector& b)   { return fixed_int_sub<int32_t>(a, b); }
static inline VecResult i32_sub_scalar(const DrakenVector& a, int64_t s)        { return fixed_int_sub_scalar<int32_t>(a, s); }
static inline VecResult i32_mul(const DrakenVector& a, const DrakenVector& b)   { return fixed_int_mul<int32_t>(a, b); }
static inline VecResult i32_mul_scalar(const DrakenVector& a, int64_t s)        { return fixed_int_mul_scalar<int32_t>(a, s); }
static inline VecResult i32_div(const DrakenVector& a, const DrakenVector& b)   { return fixed_int_div<int32_t>(a, b); }
static inline VecResult i32_div_scalar(const DrakenVector& a, int64_t s)        { return fixed_int_div_scalar<int32_t>(a, s); }
static inline VecResult i32_mod(const DrakenVector& a, const DrakenVector& b)   { return fixed_int_mod<int32_t>(a, b); }
static inline VecResult i32_mod_scalar(const DrakenVector& a, int64_t s)        { return fixed_int_mod_scalar<int32_t>(a, s); }
static inline VecResult i32_neg(const DrakenVector& a)                           { return fixed_int_neg<int32_t>(a); }
static inline VecResult i32_take(const DrakenVector& v, const int32_t* idx, uint32_t n) { return fixed_int_take<int32_t, DRAKEN_INT32>(v, idx, n); }
static inline VecResult i32_slice(const DrakenVector& v, uint32_t s, uint32_t n) { return fixed_int_slice<int32_t, DRAKEN_INT32>(v, s, n); }
static inline VecResult i32_materialize(const DrakenVector& v)                    { return fixed_int_materialize<int32_t, DRAKEN_INT32>(v); }
static inline VecResult i32_dictionary_encode(const DrakenVector& v)                       { return fixed_int_dictionary_encode<int32_t, DRAKEN_INT32>(v); }
static inline VecResult i32_between(const DrakenVector& v, int64_t lo, int64_t hi, bool li, bool hi_i) { return fixed_int_between<int32_t>(v, lo, hi, li, hi_i); }
static inline VecResult i32_in_list(const DrakenVector& v, const opteryx::carchar::CarcharSet& s) { return fixed_int_in_list<int32_t>(v, s); }

// ===========================================================================
// E33 — unsigned gather ops (take/slice/materialize/dictionary_encode). These templates
// are signedness-agnostic (pure value copies via data[selection[i]] — no
// arithmetic, no comparison), so instantiating them for uint8_t/16/32/64 needs
// no new logic, only registration. Arithmetic/comparison/hash/aggregation
// kernels for the unsigned family are Stage 2 scope and land separately.
// ===========================================================================
static inline VecResult u8_take(const DrakenVector& v, const int32_t* idx, uint32_t n) { return fixed_int_take<uint8_t, DRAKEN_UINT8>(v, idx, n); }
static inline VecResult u8_slice(const DrakenVector& v, uint32_t s, uint32_t n) { return fixed_int_slice<uint8_t, DRAKEN_UINT8>(v, s, n); }
static inline VecResult u8_materialize(const DrakenVector& v) { return fixed_int_materialize<uint8_t, DRAKEN_UINT8>(v); }
static inline VecResult u8_dictionary_encode(const DrakenVector& v) { return fixed_int_dictionary_encode<uint8_t, DRAKEN_UINT8>(v); }

static inline VecResult u16_take(const DrakenVector& v, const int32_t* idx, uint32_t n) { return fixed_int_take<uint16_t, DRAKEN_UINT16>(v, idx, n); }
static inline VecResult u16_slice(const DrakenVector& v, uint32_t s, uint32_t n) { return fixed_int_slice<uint16_t, DRAKEN_UINT16>(v, s, n); }
static inline VecResult u16_materialize(const DrakenVector& v) { return fixed_int_materialize<uint16_t, DRAKEN_UINT16>(v); }
static inline VecResult u16_dictionary_encode(const DrakenVector& v) { return fixed_int_dictionary_encode<uint16_t, DRAKEN_UINT16>(v); }

static inline VecResult u32_take(const DrakenVector& v, const int32_t* idx, uint32_t n) { return fixed_int_take<uint32_t, DRAKEN_UINT32>(v, idx, n); }
static inline VecResult u32_slice(const DrakenVector& v, uint32_t s, uint32_t n) { return fixed_int_slice<uint32_t, DRAKEN_UINT32>(v, s, n); }
static inline VecResult u32_materialize(const DrakenVector& v) { return fixed_int_materialize<uint32_t, DRAKEN_UINT32>(v); }
static inline VecResult u32_dictionary_encode(const DrakenVector& v) { return fixed_int_dictionary_encode<uint32_t, DRAKEN_UINT32>(v); }

// Hash reuses fixed_int_hash directly even at 64-bit width: for values whose
// high bit is set (>= 2^63) the int64_t cast inside the template just
// reinterprets the bit pattern, which is fine for hashing (only same-type
// equal-key-hashes-equal matters) — unlike sum/min/max/compare, where the
// VALUE reported to Python must be correct, hashing never needs to interpret
// the bits as a number at all. Across types it is NOT fine: UINT64 v >= 2^63 and
// INT64 v - 2^64 hash alike, so a UINT64 x signed key pair is cast to
// DECIMAL(38,0) at plan time (draken/docs/design/UINT64_SIGNED_KEY_EQUALITY.md).
static inline void      hash_uint64(const DrakenVector& v, uint64_t* o, uint32_t n) { fixed_int_hash<uint64_t, DRAKEN_UINT64>(v, o, n); }
// in_list is hash-only membership (same §1 exception as the signed family) —
// safe to reuse fixed_int_in_list directly even at 64-bit width: the
// int64_t/uint64_t double-cast it performs is a lossless bit-reinterpretation
// round-trip, so the hashed value is bit-identical to the original uint64_t
// regardless of the intermediate signed cast (same reasoning as hash_uint64
// above). This is NOT true of between (see u64_between in uint64_compare.h),
// which does a genuine ORDER comparison and needs real unsigned semantics.
static inline VecResult u64_in_list(const DrakenVector& v, const opteryx::carchar::CarcharSet& s) { return fixed_int_in_list<uint64_t>(v, s); }
static inline VecResult u64_take(const DrakenVector& v, const int32_t* idx, uint32_t n) { return fixed_int_take<uint64_t, DRAKEN_UINT64>(v, idx, n); }
static inline VecResult u64_slice(const DrakenVector& v, uint32_t s, uint32_t n) { return fixed_int_slice<uint64_t, DRAKEN_UINT64>(v, s, n); }
static inline VecResult u64_materialize(const DrakenVector& v) { return fixed_int_materialize<uint64_t, DRAKEN_UINT64>(v); }
static inline VecResult u64_dictionary_encode(const DrakenVector& v) { return fixed_int_dictionary_encode<uint64_t, DRAKEN_UINT64>(v); }

// ===========================================================================
// E33 — same-type OpsTable kernels for UINT8/16/32 (arithmetic, compare,
// between/in_list, sum/min/max). Every template used below (fixed_int_add,
// fixed_int_compare_scalar, fixed_int_sum, etc.) is already generic over T —
// unsigned T zero-extends correctly into the wider signed compute space these
// templates use internally (int64_t/NextWider<T>), so no new kernel logic is
// needed here, only instantiation + OpsTable registration (see hash.h).
// `neg` is deliberately NOT instantiated for unsigned types (no such operation;
// an unregistered slot fails loudly via the kSize/nullptr guard in hash.h).
// UINT64 is NOT instantiated from these templates — its arithmetic needs
// genuine uint64_t semantics (wrapping, unsigned div/mod/compare), which none
// of these int64_t-based templates provide; see uint64_arithmetic.h /
// uint64_compare.h instead.
// ===========================================================================

static inline VecResult u8_add(const DrakenVector& a, const DrakenVector& b) { return fixed_int_add<uint8_t>(a, b); }
static inline VecResult u8_add_scalar(const DrakenVector& a, int64_t s) { return fixed_int_add_scalar<uint8_t>(a, s); }
static inline VecResult u8_sub(const DrakenVector& a, const DrakenVector& b) { return fixed_int_sub<uint8_t>(a, b); }
static inline VecResult u8_sub_scalar(const DrakenVector& a, int64_t s) { return fixed_int_sub_scalar<uint8_t>(a, s); }
static inline VecResult u8_mul(const DrakenVector& a, const DrakenVector& b) { return fixed_int_mul<uint8_t>(a, b); }
static inline VecResult u8_mul_scalar(const DrakenVector& a, int64_t s) { return fixed_int_mul_scalar<uint8_t>(a, s); }
static inline VecResult u8_div(const DrakenVector& a, const DrakenVector& b) { return fixed_int_div<uint8_t>(a, b); }
static inline VecResult u8_div_scalar(const DrakenVector& a, int64_t s) { return fixed_int_div_scalar<uint8_t>(a, s); }
static inline VecResult u8_mod(const DrakenVector& a, const DrakenVector& b) { return fixed_int_mod<uint8_t>(a, b); }
static inline VecResult u8_mod_scalar(const DrakenVector& a, int64_t s) { return fixed_int_mod_scalar<uint8_t>(a, s); }
static inline VecResult u8_compare_scalar(const DrakenVector& v, int64_t s, int op) { return fixed_int_compare_scalar<uint8_t>(v, s, op); }
static inline VecResult u8_compare_vector(const DrakenVector& a, const DrakenVector& b, int op) { return fixed_int_compare_vector<uint8_t>(a, b, op); }
static inline VecResult u8_between(const DrakenVector& v, int64_t lo, int64_t hi, bool li, bool hi_i) { return fixed_int_between<uint8_t>(v, lo, hi, li, hi_i); }
static inline VecResult u8_in_list(const DrakenVector& v, const opteryx::carchar::CarcharSet& s) { return fixed_int_in_list<uint8_t>(v, s); }
static inline uint32_t  u8_sum(const DrakenVector& v, int64_t* o) { return fixed_int_sum<uint8_t>(v, o); }
static inline uint32_t  u8_min(const DrakenVector& v, int64_t* o) { return fixed_int_min<uint8_t>(v, o); }
static inline uint32_t  u8_max(const DrakenVector& v, int64_t* o) { return fixed_int_max<uint8_t>(v, o); }
// Hash reuses fixed_int_hash directly: it sign/zero-extends T through int64_t
// before hashing, which for unsigned T just reinterprets the bit pattern —
// harmless for hashing (only same-type equal-key-hashes-equal matters, not
// cross-type consistency or numeric ordering), unlike the sum/min/max/compare
// concern where the VALUE reported to Python must be correct.
static inline void      hash_uint8(const DrakenVector& v, uint64_t* o, uint32_t n) { fixed_int_hash<uint8_t, DRAKEN_UINT8>(v, o, n); }

static inline VecResult u16_add(const DrakenVector& a, const DrakenVector& b) { return fixed_int_add<uint16_t>(a, b); }
static inline VecResult u16_add_scalar(const DrakenVector& a, int64_t s) { return fixed_int_add_scalar<uint16_t>(a, s); }
static inline VecResult u16_sub(const DrakenVector& a, const DrakenVector& b) { return fixed_int_sub<uint16_t>(a, b); }
static inline VecResult u16_sub_scalar(const DrakenVector& a, int64_t s) { return fixed_int_sub_scalar<uint16_t>(a, s); }
static inline VecResult u16_mul(const DrakenVector& a, const DrakenVector& b) { return fixed_int_mul<uint16_t>(a, b); }
static inline VecResult u16_mul_scalar(const DrakenVector& a, int64_t s) { return fixed_int_mul_scalar<uint16_t>(a, s); }
static inline VecResult u16_div(const DrakenVector& a, const DrakenVector& b) { return fixed_int_div<uint16_t>(a, b); }
static inline VecResult u16_div_scalar(const DrakenVector& a, int64_t s) { return fixed_int_div_scalar<uint16_t>(a, s); }
static inline VecResult u16_mod(const DrakenVector& a, const DrakenVector& b) { return fixed_int_mod<uint16_t>(a, b); }
static inline VecResult u16_mod_scalar(const DrakenVector& a, int64_t s) { return fixed_int_mod_scalar<uint16_t>(a, s); }
static inline VecResult u16_compare_scalar(const DrakenVector& v, int64_t s, int op) { return fixed_int_compare_scalar<uint16_t>(v, s, op); }
static inline VecResult u16_compare_vector(const DrakenVector& a, const DrakenVector& b, int op) { return fixed_int_compare_vector<uint16_t>(a, b, op); }
static inline VecResult u16_between(const DrakenVector& v, int64_t lo, int64_t hi, bool li, bool hi_i) { return fixed_int_between<uint16_t>(v, lo, hi, li, hi_i); }
static inline VecResult u16_in_list(const DrakenVector& v, const opteryx::carchar::CarcharSet& s) { return fixed_int_in_list<uint16_t>(v, s); }
static inline uint32_t  u16_sum(const DrakenVector& v, int64_t* o) { return fixed_int_sum<uint16_t>(v, o); }
static inline uint32_t  u16_min(const DrakenVector& v, int64_t* o) { return fixed_int_min<uint16_t>(v, o); }
static inline uint32_t  u16_max(const DrakenVector& v, int64_t* o) { return fixed_int_max<uint16_t>(v, o); }
static inline void      hash_uint16(const DrakenVector& v, uint64_t* o, uint32_t n) { fixed_int_hash<uint16_t, DRAKEN_UINT16>(v, o, n); }

static inline VecResult u32_add(const DrakenVector& a, const DrakenVector& b) { return fixed_int_add<uint32_t>(a, b); }
static inline VecResult u32_add_scalar(const DrakenVector& a, int64_t s) { return fixed_int_add_scalar<uint32_t>(a, s); }
static inline VecResult u32_sub(const DrakenVector& a, const DrakenVector& b) { return fixed_int_sub<uint32_t>(a, b); }
static inline VecResult u32_sub_scalar(const DrakenVector& a, int64_t s) { return fixed_int_sub_scalar<uint32_t>(a, s); }
static inline VecResult u32_mul(const DrakenVector& a, const DrakenVector& b) { return fixed_int_mul<uint32_t>(a, b); }
static inline VecResult u32_mul_scalar(const DrakenVector& a, int64_t s) { return fixed_int_mul_scalar<uint32_t>(a, s); }
static inline VecResult u32_div(const DrakenVector& a, const DrakenVector& b) { return fixed_int_div<uint32_t>(a, b); }
static inline VecResult u32_div_scalar(const DrakenVector& a, int64_t s) { return fixed_int_div_scalar<uint32_t>(a, s); }
static inline VecResult u32_mod(const DrakenVector& a, const DrakenVector& b) { return fixed_int_mod<uint32_t>(a, b); }
static inline VecResult u32_mod_scalar(const DrakenVector& a, int64_t s) { return fixed_int_mod_scalar<uint32_t>(a, s); }
static inline VecResult u32_compare_scalar(const DrakenVector& v, int64_t s, int op) { return fixed_int_compare_scalar<uint32_t>(v, s, op); }
static inline VecResult u32_compare_vector(const DrakenVector& a, const DrakenVector& b, int op) { return fixed_int_compare_vector<uint32_t>(a, b, op); }
static inline VecResult u32_between(const DrakenVector& v, int64_t lo, int64_t hi, bool li, bool hi_i) { return fixed_int_between<uint32_t>(v, lo, hi, li, hi_i); }
static inline VecResult u32_in_list(const DrakenVector& v, const opteryx::carchar::CarcharSet& s) { return fixed_int_in_list<uint32_t>(v, s); }
static inline uint32_t  u32_sum(const DrakenVector& v, int64_t* o) { return fixed_int_sum<uint32_t>(v, o); }
static inline uint32_t  u32_min(const DrakenVector& v, int64_t* o) { return fixed_int_min<uint32_t>(v, o); }
static inline uint32_t  u32_max(const DrakenVector& v, int64_t* o) { return fixed_int_max<uint32_t>(v, o); }
static inline void      hash_uint32(const DrakenVector& v, uint64_t* o, uint32_t n) { fixed_int_hash<uint32_t, DRAKEN_UINT32>(v, o, n); }

}} // namespace draken::ops
