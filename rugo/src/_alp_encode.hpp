#pragma once
// ALP encoder primitives shared by rugo's writers: the Parquet writer's ALP pages
// (parquet/_parquet_writer.hpp) and the Vortex writer's vortex.alp arrays
// (vortex/_vortex_writer.hpp). Both decode a value as `encoded * 10^f * 10^-e`, multiplied in
// that order, so a value this file accepts reads back bit for bit in either format.

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <vector>

namespace rugo_alp {

// Parameter search follows the paper's two levels: up to kAlpSampleVectors
// vectors spread over the page each try all (e, f) pairs on a sample, and the
// pairs that win most often (at most kAlpPresetSize) form the page's preset;
// each vector then picks the preset pair that sizes smallest on its own
// sample, and is encoded with it.
static constexpr size_t kAlpLogVectorSize = 10;  // 1024 values, the spec default
static constexpr size_t kAlpVectorSize = (size_t)1 << kAlpLogVectorSize;
static constexpr size_t kAlpSampleVectors = 8;
static constexpr size_t kAlpPresetSampleValues = 256;
static constexpr size_t kAlpVectorSampleValues = 32;
static constexpr size_t kAlpPresetSize = 5;

template <typename F> struct AlpWriteTraits;
template <> struct AlpWriteTraits<float> {
  using Signed = int32_t;
  using Unsigned = uint32_t;
  static constexpr uint8_t kMaxExponent = 10;
  static constexpr float kMagic = 12582912.0f;  // 2^22 + 2^23: rounds in float precision
  // One ulp inside int32 so rounding cannot carry a value past it.
  static constexpr float kUpper = 2147483392.0f;
  static constexpr float kLower = -2147483392.0f;
  static constexpr float kPow10[11] = {1e0f, 1e1f, 1e2f, 1e3f, 1e4f, 1e5f,
                                       1e6f, 1e7f, 1e8f, 1e9f, 1e10f};
  static constexpr float kNegPow10[11] = {1e0f,  1e-1f, 1e-2f, 1e-3f, 1e-4f, 1e-5f,
                                          1e-6f, 1e-7f, 1e-8f, 1e-9f, 1e-10f};
};
template <> struct AlpWriteTraits<double> {
  using Signed = int64_t;
  using Unsigned = uint64_t;
  static constexpr uint8_t kMaxExponent = 18;
  static constexpr double kMagic = 6755399441055744.0;  // 2^51 + 2^52
  static constexpr double kUpper = 9223372036854773760.0;  // 2^63 - 2^11
  static constexpr double kLower = -9223372036854773760.0;
  static constexpr double kPow10[19] = {1e0,  1e1,  1e2,  1e3,  1e4,  1e5,  1e6,
                                        1e7,  1e8,  1e9,  1e10, 1e11, 1e12, 1e13,
                                        1e14, 1e15, 1e16, 1e17, 1e18};
  static constexpr double kNegPow10[19] = {1e0,   1e-1,  1e-2,  1e-3,  1e-4,
                                           1e-5,  1e-6,  1e-7,  1e-8,  1e-9,
                                           1e-10, 1e-11, 1e-12, 1e-13, 1e-14,
                                           1e-15, 1e-16, 1e-17, 1e-18};
};

// `v` as an integer under (e, f), or false when it must be an exception:
// NaN, +-Inf, -0.0, out of the integer range, or not bit-exact on decode.
template <typename F>
inline bool alp_encode_value(F v, uint8_t e, uint8_t f,
                             typename AlpWriteTraits<F>::Signed &out) {
  using T = AlpWriteTraits<F>;
  using S = typename T::Signed;
  const F scaled = v * T::kPow10[e] * T::kNegPow10[f];
  if (!(scaled >= T::kLower && scaled <= T::kUpper)) return false;  // NaN fails both
  const F rounded = scaled >= 0 ? (scaled + T::kMagic) - T::kMagic
                                : (scaled - T::kMagic) + T::kMagic;
  const S enc = static_cast<S>(rounded);
  const F dec = static_cast<F>(enc) * T::kPow10[f] * T::kNegPow10[e];
  if (std::memcmp(&dec, &v, sizeof(F)) != 0) return false;
  out = enc;
  return true;
}

inline uint32_t alp_bit_width(uint64_t range) {
  return range == 0 ? 0u : 64u - (uint32_t)__builtin_clzll(range);
}

// Estimated bits for `n` sampled values (every `stride`-th from `v`) under (e, f).
template <typename F>
inline uint64_t alp_estimate_bits(const F *v, size_t n, size_t stride, uint8_t e,
                                  uint8_t f) {
  using S = typename AlpWriteTraits<F>::Signed;
  using U = typename AlpWriteTraits<F>::Unsigned;
  S lo = 0, hi = 0;
  bool any = false;
  uint64_t exceptions = 0;
  for (size_t k = 0; k < n; ++k) {
    S enc;
    if (!alp_encode_value(v[k * stride], e, f, enc)) {
      ++exceptions;
      continue;
    }
    if (!any) { lo = hi = enc; any = true; }
    else { lo = std::min(lo, enc); hi = std::max(hi, enc); }
  }
  const uint64_t width = any ? alp_bit_width((uint64_t)((U)hi - (U)lo)) : 0;
  return n * width + exceptions * (8 * sizeof(F) + 16);
}

// The step for sampling about `samples` of `count` values. It shares no factor with 10: decimal
// data has structure in powers of 2 and 5 (i / 8 sampled every 4th value holds only halves), and
// a stride that aliases with it picks an (e, f) the unsampled values fail.
inline size_t alp_sample_stride(size_t count, size_t samples) {
  size_t s = std::max<size_t>(1, count / samples);
  while (s % 2 == 0 || s % 5 == 0) ++s;
  return s;
}

struct AlpPair {
  uint8_t e, f;
};

// The page's preset: the (e, f) pairs that win most often over sampled vectors.
template <typename F>
inline std::vector<AlpPair> alp_page_preset(const F *v, size_t n) {
  using T = AlpWriteTraits<F>;
  const size_t num_vectors = (n + kAlpVectorSize - 1) / kAlpVectorSize;
  const size_t samples = std::min(num_vectors, kAlpSampleVectors);
  struct Win { AlpPair p; uint32_t wins; uint64_t bits; };
  std::vector<Win> wins;
  for (size_t s = 0; s < samples; ++s) {
    const size_t vec = s * num_vectors / samples;
    const size_t start = vec * kAlpVectorSize;
    const size_t count = std::min(kAlpVectorSize, n - start);
    const size_t stride = alp_sample_stride(count, kAlpPresetSampleValues);
    const size_t sn = (count + stride - 1) / stride;
    AlpPair best{0, 0};
    uint64_t best_bits = UINT64_MAX;
    for (uint8_t e = 0; e <= T::kMaxExponent; ++e)
      for (uint8_t f = 0; f <= e; ++f) {
        const uint64_t bits = alp_estimate_bits(v + start, sn, stride, e, f);
        // Ties keep the larger exponent, then factor (the paper's order).
        if (bits <= best_bits) { best_bits = bits; best = AlpPair{e, f}; }
      }
    auto it = std::find_if(wins.begin(), wins.end(), [&](const Win &w) {
      return w.p.e == best.e && w.p.f == best.f;
    });
    if (it == wins.end()) wins.push_back(Win{best, 1, best_bits});
    else { ++it->wins; it->bits = std::min(it->bits, best_bits); }
  }
  std::sort(wins.begin(), wins.end(), [](const Win &a, const Win &b) {
    if (a.wins != b.wins) return a.wins > b.wins;
    if (a.bits != b.bits) return a.bits < b.bits;
    if (a.p.e != b.p.e) return a.p.e > b.p.e;
    return a.p.f > b.p.f;
  });
  std::vector<AlpPair> preset;
  for (size_t k = 0; k < wins.size() && k < kAlpPresetSize; ++k) preset.push_back(wins[k].p);
  return preset;
}

}  // namespace rugo_alp
