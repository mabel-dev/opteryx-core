#pragma once
// rugo/src/vortex/fastlanes.hpp — FastLanes bit-unpacking (the transposed layout of the
// FastLanes 0.8.3 crate, spiraldb/fastlanes src/{lib,bitpacking,macros}.rs). Header-only so
// dev/bench_vortex_unpack.cpp measures the kernel decode.cpp runs.

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <utility>

namespace rugo::vortex::fastlanes {

// A block is 1024 values of an unsigned T, packed as LANES = 1024 / T_BITS interleaved
// lanes: word k of lane l is packed[LANES * k + l]. Lane l holds T_BITS rows, row r in bits
// [r * W, r * W + W) of the lane's word stream, and row r of lane l is the value at
// FL_ORDER[r / 8] * 16 + (r % 8) * 128 + l. For a fixed row the lanes are contiguous on both
// sides, so each row is a run of whole-register loads, shifts, masks and stores.
//
// The vectorisation is written out, not left to the optimiser: with scalar loops clang fully
// unrolls the 32- and 16-lane rows of u32 / u64 before its vectoriser runs and emits scalar
// code (measured 2026-12-10, dev/bench_vortex_unpack.cpp). Rows are compile-time, so every
// shift and mask is an immediate. `Vec` is the GCC/Clang vector extension: one NEON or SSE
// register on either target, no intrinsics.

constexpr unsigned kFlOrder[8] = {0, 4, 2, 6, 1, 5, 3, 7};

template <typename T>
using Vec = T __attribute__((vector_size(16)));

template <typename T>
inline Vec<T> load_vec(const T* p) {
    Vec<T> v;
    std::memcpy(&v, p, sizeof(v));
    return v;
}

template <typename T, unsigned W, unsigned Row>
inline __attribute__((always_inline)) void unpack_row(const T* __restrict in, T* __restrict out) {
    constexpr unsigned kBits = sizeof(T) * 8;
    constexpr unsigned kLanes = 1024 / kBits;
    constexpr unsigned kPerVec = sizeof(Vec<T>) / sizeof(T);
    constexpr unsigned kStart = Row * W;
    constexpr unsigned kShift = kStart % kBits;
    T* o = out + kFlOrder[Row / 8] * 16 + (Row % 8) * 128;
    const T* lo = in + kLanes * (kStart / kBits);
    for (unsigned lane = 0; lane < kLanes; lane += kPerVec) {
        Vec<T> v = load_vec(lo + lane);
        if constexpr (W != kBits) {
            constexpr T kMask = static_cast<T>((T(1) << W) - 1);
            if constexpr (kShift + W <= kBits) {
                v = (v >> kShift) & kMask;
            } else {
                v = ((v >> kShift) | (load_vec(lo + kLanes + lane) << (kBits - kShift))) & kMask;
            }
        }
        std::memcpy(o + lane, &v, sizeof(v));
    }
}

template <typename T, unsigned W, unsigned... Row>
inline __attribute__((always_inline)) void unpack_rows(const T* __restrict in, T* __restrict out,
                                                       std::integer_sequence<unsigned, Row...>) {
    (unpack_row<T, W, Row>(in, out), ...);
}

template <typename T, unsigned W>
void unpack_block(const T* __restrict in, T* __restrict out) {
    if constexpr (W == 0) {
        std::memset(out, 0, 1024 * sizeof(T));
    } else {
        unpack_rows<T, W>(in, out, std::make_integer_sequence<unsigned, sizeof(T) * 8>{});
    }
}

template <typename T>
using UnpackFn = void (*)(const T*, T*);

template <typename T, size_t... W>
constexpr std::array<UnpackFn<T>, sizeof...(W)> make_unpack_table(std::index_sequence<W...>) {
    return {&unpack_block<T, static_cast<unsigned>(W)>...};
}

template <typename T>
UnpackFn<T> unpack_fn(unsigned width) {
    static constexpr auto table = make_unpack_table<T>(std::make_index_sequence<sizeof(T) * 8 + 1>{});
    return table[width];
}

// Rows [b, e) of a packed array whose first row is physical row `off`, into out[0, e - b).
template <typename T>
void unpack_range(const uint8_t* packed, unsigned width, uint64_t off, uint64_t b, uint64_t e, T* out) {
    const UnpackFn<T> fn = unpack_fn<T>(width);
    const size_t block_bytes = 128u * width;
    alignas(64) T scratch[1024];
    alignas(64) T aligned_in[1024];
    uint64_t p = off + b;
    const uint64_t stop = off + e;
    while (p < stop) {
        const uint64_t block = p / 1024;
        const uint64_t first = p - block * 1024;
        const uint64_t last = std::min<uint64_t>(stop - block * 1024, 1024);
        const uint8_t* src = packed + block * block_bytes;
        const T* in = reinterpret_cast<const T*>(src);
        if (reinterpret_cast<uintptr_t>(src) % alignof(T) != 0) {   // the file's bytes need not be aligned in memory
            std::memcpy(aligned_in, src, block_bytes);
            in = aligned_in;
        }
        if (first == 0 && last == 1024) {
            fn(in, out);
        } else {
            fn(in, scratch);
            std::memcpy(out, scratch + first, (last - first) * sizeof(T));
        }
        out += last - first;
        p = block * 1024 + last;
    }
}

}  // namespace rugo::vortex::fastlanes
