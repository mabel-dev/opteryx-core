#pragma once
// half_floats.hpp - runs of IEEE half and single floats, converted. A half is exact as a
// float; a float is rounded to the nearest half, ties to even.
//
// AArch64 and the x86-64 builds (-march=haswell) both convert in hardware; anything else
// (the WebAssembly build) takes core/fp16.h's arithmetic, one value at a time.
#include <algorithm>
#include <cstddef>
#include <cstdint>

#if defined(__aarch64__)
#include <arm_neon.h>
#elif defined(__F16C__)
#include <immintrin.h>
#else
#include "core/fp16.h"
#endif

namespace rugo {

#if defined(__aarch64__)
constexpr size_t kHalfLanes = 4;
inline void widen_halves(const uint16_t* in, float* out) {
  vst1q_f32(out, vcvt_f32_f16(vreinterpret_f16_u16(vld1_u16(in))));
}
inline void narrow_floats(const float* in, uint16_t* out) {
  vst1_u16(out, vreinterpret_u16_f16(vcvt_f16_f32(vld1q_f32(in))));
}
#elif defined(__F16C__)
constexpr size_t kHalfLanes = 8;
inline void widen_halves(const uint16_t* in, float* out) {
  _mm256_storeu_ps(out, _mm256_cvtph_ps(_mm_loadu_si128(reinterpret_cast<const __m128i*>(in))));
}
inline void narrow_floats(const float* in, uint16_t* out) {
  _mm_storeu_si128(reinterpret_cast<__m128i*>(out),
                   _mm256_cvtps_ph(_mm256_loadu_ps(in), _MM_FROUND_TO_NEAREST_INT));
}
#else
constexpr size_t kHalfLanes = 1;
inline void widen_halves(const uint16_t* in, float* out) { *out = draken_fp16_to_fp32(*in); }
inline void narrow_floats(const float* in, uint16_t* out) { *out = draken_fp32_to_fp16(*in); }
#endif

// `convert` over n values, the last few through a block padded with zeros.
template <typename In, typename Out>
inline void convert_blocks(void (*convert)(const In*, Out*), const In* in, size_t n, Out* out) {
  size_t i = 0;
  for (; i + kHalfLanes <= n; i += kHalfLanes) convert(in + i, out + i);
  if (i == n) return;
  In from[kHalfLanes] = {};
  Out to[kHalfLanes];
  std::copy(in + i, in + n, from);
  convert(from, to);
  std::copy(to, to + (n - i), out + i);
}

inline void halves_to_floats(const uint16_t* in, size_t n, float* out) {
  convert_blocks<uint16_t, float>(widen_halves, in, n, out);
}

// False if any of them has no finite half: it is NaN, infinite or beyond 65504. `out` is
// filled either way.
inline bool floats_to_halves(const float* in, size_t n, uint16_t* out) {
  convert_blocks<float, uint16_t>(narrow_floats, in, n, out);
  uint32_t bad = 0;
  for (size_t k = 0; k < n; ++k) bad |= (out[k] & 0x7C00u) == 0x7C00u;
  return bad == 0;
}

}  // namespace rugo
