#pragma once
// draken/ops/vector_cosine_row.h — cosine similarity of ONE pair of fp16 rows.
//
// The single definition of the engine's cosine arithmetic. Every caller (the cosine and
// MATCH kernels in function_vector_distance.cpp) computes through this function, so the
// same pair of rows has the same score everywhere.
//
// Arithmetic contract — identical bits on every ISA:
//   * fp16 -> fp64 widening is exact, and the product of two fp16 values is exact in
//     fp64 (11-bit significands), so fused and unfused multiply-add agree.
//   * Element k accumulates into lane (k mod 8), in increasing k. The NEON (4 x f64x2),
//     AVX2 (2 x f64x4) and scalar (8 doubles) paths keep exactly these 8 lanes.
//   * A tail shorter than 8 is zero-padded; adding an exact 0.0 changes no lane.
//   * The 8 lanes are reduced in scalar, in one fixed tree.
// Zero norm -> NaN (0/0 is an undefined direction, not "dissimilar").

#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>

#include "fp16/fp16.h"
#include "simd/simd_dispatch.h"

#if defined(__AVX2__)
#include <immintrin.h>
#elif defined(__ARM_NEON) || defined(__ARM_NEON__)
#include <arm_neon.h>
#endif

namespace draken { namespace ops {

struct CosineLanes { double dot[8]; double aa[8]; double bb[8]; };

static inline double cosine_lanes_tree(const double* v) noexcept {
    return ((v[0] + v[1]) + (v[2] + v[3])) + ((v[4] + v[5]) + (v[6] + v[7]));
}

// `bb` is the fixed-tree sum of b's lanes: computed here, or once up front for a constant b
// (cosine_norm_sq_fp16) — the same additions in the same order, so the same bits.
static inline double cosine_lanes_finish(const CosineLanes& l, double bb) noexcept {
    const double dot = cosine_lanes_tree(l.dot);
    const double aa  = cosine_lanes_tree(l.aa);
    const double denom = std::sqrt(aa) * std::sqrt(bb);
    return (denom == 0.0) ? std::numeric_limits<double>::quiet_NaN() : dot / denom;
}

// kNormB = false skips b's lanes: the caller already holds b's norm.
template <bool kNormB>
static inline void cosine_lanes_scalar(const uint16_t* a, const uint16_t* b, uint32_t dims,
                                       CosineLanes& l) noexcept {
    for (int j = 0; j < 8; ++j) { l.dot[j] = 0.0; l.aa[j] = 0.0; l.bb[j] = 0.0; }
    for (uint32_t k = 0; k < dims; ++k) {
        const uint32_t j = k & 7u;
        const double fa = static_cast<double>(fp16_ieee_to_fp32_value(a[k]));
        const double fb = static_cast<double>(fp16_ieee_to_fp32_value(b[k]));
        // Separate statements: each product is exact, so contraction is harmless, but
        // keeping one rounding point per add matches the SIMD paths by construction.
        const double pab = fa * fb;
        const double paa = fa * fa;
        l.dot[j] += pab;
        l.aa[j]  += paa;
        if (kNormB) { const double pbb = fb * fb; l.bb[j] += pbb; }
    }
}

#if defined(__AVX2__)
template <bool kNormB>
static inline void cosine_lanes_avx2(const uint16_t* a, const uint16_t* b, uint32_t dims,
                                     CosineLanes& l) noexcept {
    __m256d d0 = _mm256_setzero_pd(), d1 = _mm256_setzero_pd();
    __m256d a0 = _mm256_setzero_pd(), a1 = _mm256_setzero_pd();
    __m256d b0 = _mm256_setzero_pd(), b1 = _mm256_setzero_pd();
    const uint32_t full = dims & ~7u;
    uint16_t ta[8], tb[8];
    for (uint32_t k = 0; k < dims; k += 8) {
        const uint16_t* pa = a + k;
        const uint16_t* pb = b + k;
        if (k >= full) {
            std::memset(ta, 0, sizeof(ta)); std::memset(tb, 0, sizeof(tb));
            std::memcpy(ta, pa, (dims - k) * sizeof(uint16_t));
            std::memcpy(tb, pb, (dims - k) * sizeof(uint16_t));
            pa = ta; pb = tb;
        }
        const __m256 fa = _mm256_cvtph_ps(_mm_loadu_si128(reinterpret_cast<const __m128i*>(pa)));
        const __m256 fb = _mm256_cvtph_ps(_mm_loadu_si128(reinterpret_cast<const __m128i*>(pb)));
        const __m256d alo = _mm256_cvtps_pd(_mm256_castps256_ps128(fa));
        const __m256d ahi = _mm256_cvtps_pd(_mm256_extractf128_ps(fa, 1));
        const __m256d blo = _mm256_cvtps_pd(_mm256_castps256_ps128(fb));
        const __m256d bhi = _mm256_cvtps_pd(_mm256_extractf128_ps(fb, 1));
        d0 = _mm256_fmadd_pd(alo, blo, d0); d1 = _mm256_fmadd_pd(ahi, bhi, d1);
        a0 = _mm256_fmadd_pd(alo, alo, a0); a1 = _mm256_fmadd_pd(ahi, ahi, a1);
        if (kNormB) { b0 = _mm256_fmadd_pd(blo, blo, b0); b1 = _mm256_fmadd_pd(bhi, bhi, b1); }
    }
    _mm256_storeu_pd(l.dot, d0); _mm256_storeu_pd(l.dot + 4, d1);
    _mm256_storeu_pd(l.aa,  a0); _mm256_storeu_pd(l.aa + 4,  a1);
    _mm256_storeu_pd(l.bb,  b0); _mm256_storeu_pd(l.bb + 4,  b1);
}
#endif

#if defined(__ARM_NEON) || defined(__ARM_NEON__)
template <bool kNormB>
static inline void cosine_lanes_neon(const uint16_t* a, const uint16_t* b, uint32_t dims,
                                     CosineLanes& l) noexcept {
    float64x2_t d[4], sa[4], sb[4];
    for (int j = 0; j < 4; ++j) { d[j] = vdupq_n_f64(0.0); sa[j] = d[j]; sb[j] = d[j]; }
    const uint32_t full = dims & ~7u;
    uint16_t ta[8], tb[8];
    for (uint32_t k = 0; k < dims; k += 8) {
        const uint16_t* pa = a + k;
        const uint16_t* pb = b + k;
        if (k >= full) {
            std::memset(ta, 0, sizeof(ta)); std::memset(tb, 0, sizeof(tb));
            std::memcpy(ta, pa, (dims - k) * sizeof(uint16_t));
            std::memcpy(tb, pb, (dims - k) * sizeof(uint16_t));
            pa = ta; pb = tb;
        }
        const float16x8_t ha = vreinterpretq_f16_u16(vld1q_u16(pa));
        const float16x8_t hb = vreinterpretq_f16_u16(vld1q_u16(pb));
        const float32x4_t alo = vcvt_f32_f16(vget_low_f16(ha));
        const float32x4_t ahi = vcvt_high_f32_f16(ha);
        const float32x4_t blo = vcvt_f32_f16(vget_low_f16(hb));
        const float32x4_t bhi = vcvt_high_f32_f16(hb);
        // Lanes {0,1} {2,3} {4,5} {6,7}.
        const float64x2_t av[4] = { vcvt_f64_f32(vget_low_f32(alo)), vcvt_high_f64_f32(alo),
                                    vcvt_f64_f32(vget_low_f32(ahi)), vcvt_high_f64_f32(ahi) };
        const float64x2_t bv[4] = { vcvt_f64_f32(vget_low_f32(blo)), vcvt_high_f64_f32(blo),
                                    vcvt_f64_f32(vget_low_f32(bhi)), vcvt_high_f64_f32(bhi) };
        for (int j = 0; j < 4; ++j) {
            d[j]  = vfmaq_f64(d[j],  av[j], bv[j]);
            sa[j] = vfmaq_f64(sa[j], av[j], av[j]);
            if (kNormB) sb[j] = vfmaq_f64(sb[j], bv[j], bv[j]);
        }
    }
    for (int j = 0; j < 4; ++j) {
        vst1q_f64(l.dot + 2 * j, d[j]);
        vst1q_f64(l.aa  + 2 * j, sa[j]);
        vst1q_f64(l.bb  + 2 * j, sb[j]);
    }
}
#endif

static inline double cosine_row_fp16(const uint16_t* a, const uint16_t* b,
                                     uint32_t dims) noexcept {
    CosineLanes l;
    SIMD_STATIC_SELECT(cosine_lanes_avx2<true>, cosine_lanes_neon<true>,
                       cosine_lanes_scalar<true>, cosine_lanes_scalar<true>)(a, b, dims, l);
    return cosine_lanes_finish(l, cosine_lanes_tree(l.bb));
}

// ||b||^2 of one row, summed exactly as cosine_row_fp16 sums b's lanes.
static inline double cosine_norm_sq_fp16(const uint16_t* b, uint32_t dims) noexcept {
    CosineLanes l;
    SIMD_STATIC_SELECT(cosine_lanes_avx2<false>, cosine_lanes_neon<false>,
                       cosine_lanes_scalar<false>, cosine_lanes_scalar<false>)(b, b, dims, l);
    return cosine_lanes_tree(l.aa);
}

// cosine_row_fp16 against a b whose cosine_norm_sq_fp16 is already known: b's lanes are
// not recomputed. Same bits as cosine_row_fp16(a, b, dims).
static inline double cosine_row_fp16_normed_b(const uint16_t* a, const uint16_t* b,
                                              uint32_t dims, double b_norm_sq) noexcept {
    CosineLanes l;
    SIMD_STATIC_SELECT(cosine_lanes_avx2<false>, cosine_lanes_neon<false>,
                       cosine_lanes_scalar<false>, cosine_lanes_scalar<false>)(a, b, dims, l);
    return cosine_lanes_finish(l, b_norm_sq);
}

}} // namespace draken::ops
