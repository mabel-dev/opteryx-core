#pragma once
// Finds and counts the bytes of a class, 16 at a time where the CPU can look up
// a 16-byte table (NEON, SSSE3), one at a time elsewhere.

#include <cstddef>
#include <cstdint>

#include "tyran/program.h"

#if defined(__ARM_NEON) || defined(__ARM_NEON__)
#include <arm_neon.h>
#define TYRAN_CLASS_NEON 1
#elif defined(__SSSE3__)
#include <tmmintrin.h>
#define TYRAN_CLASS_SSSE3 1
#endif

namespace tyran {

struct ClassScan {
    uint8_t in[256] = {}; // 1 for a member
    // Bit (b >> 4) & 7 of entry b & 15 is set for a member b: one table below 0x80, one above.
    alignas(16) uint8_t low[16] = {};
    alignas(16) uint8_t high[16] = {};

    void add(uint8_t b) {
        in[b] = 1;
        (b < 0x80 ? low : high)[b & 15] |= static_cast<uint8_t>(1u << ((b >> 4) & 7));
    }

#if defined(TYRAN_CLASS_NEON)
    static constexpr int kLane = 4; // bits of a mask per byte
    // Every byte of s[0, 16): its kLane bits are set for a member.
    uint64_t mask(const uint8_t* s) const {
        static constexpr uint8_t kBit[16] = {1, 2, 4, 8, 16, 32, 64, 128, 1, 2, 4, 8, 16, 32, 64, 128};
        const uint8x16_t x = vld1q_u8(s);
        // A table lookup gives 0 past 15, so each table sees only its half of the bytes.
        const uint8x16_t rows = vorrq_u8(vqtbl1q_u8(vld1q_u8(low), vandq_u8(x, vdupq_n_u8(0x8F))),
                                         vqtbl1q_u8(vld1q_u8(high), vandq_u8(veorq_u8(x, vdupq_n_u8(0x80)), vdupq_n_u8(0x8F))));
        const uint8x16_t hit = vtstq_u8(rows, vqtbl1q_u8(vld1q_u8(kBit), vshrq_n_u8(x, 4)));
        return vget_lane_u64(vreinterpret_u64_u8(vshrn_n_u16(vreinterpretq_u16_u8(hit), 4)), 0);
    }
    static constexpr uint64_t kAll = ~uint64_t{0};
#elif defined(TYRAN_CLASS_SSSE3)
    static constexpr int kLane = 1;
    uint64_t mask(const uint8_t* s) const {
        const __m128i x = _mm_loadu_si128(reinterpret_cast<const __m128i*>(s));
        const __m128i keep = _mm_set1_epi8(static_cast<char>(0x8F));
        const __m128i rows = _mm_or_si128(
            _mm_shuffle_epi8(_mm_load_si128(reinterpret_cast<const __m128i*>(low)), _mm_and_si128(x, keep)),
            _mm_shuffle_epi8(_mm_load_si128(reinterpret_cast<const __m128i*>(high)),
                             _mm_and_si128(_mm_xor_si128(x, _mm_set1_epi8(static_cast<char>(0x80))), keep)));
        const __m128i bits = _mm_shuffle_epi8(_mm_setr_epi8(1, 2, 4, 8, 16, 32, 64, -128, 1, 2, 4, 8, 16, 32, 64, -128),
                                              _mm_and_si128(_mm_srli_epi16(x, 4), _mm_set1_epi8(15)));
        const __m128i miss = _mm_cmpeq_epi8(_mm_and_si128(rows, bits), _mm_setzero_si128());
        return static_cast<uint16_t>(~_mm_movemask_epi8(miss));
    }
    static constexpr uint64_t kAll = 0xFFFF;
#endif

    // The first byte in s[pos, end) that is a member (Want) or is not; `end` when there is none.
    // The first `Near` bytes are read one at a time: most gaps in short rows are short.
    template <bool Want, size_t Near = 4>
    size_t find(const uint8_t* s, size_t end, size_t pos) const {
#if defined(TYRAN_CLASS_NEON) || defined(TYRAN_CLASS_SSSE3)
        for (const size_t near = end - pos < Near ? end : pos + Near; pos < near; ++pos)
            if ((in[s[pos]] != 0) == Want) return pos;
        for (; end - pos >= 16; pos += 16) {
            const uint64_t hit = Want ? mask(s + pos) : mask(s + pos) ^ kAll;
            if (hit != 0) return pos + static_cast<size_t>(__builtin_ctzll(hit) / kLane);
        }
#endif
        while (pos < end && (in[s[pos]] != 0) != Want) ++pos;
        return pos;
    }

    // How many members s[0, length) has, or with `runs`, how many runs of them.
    size_t count(const uint8_t* s, size_t length, bool runs) const {
        size_t pos = 0;
        size_t total = 0;
        uint64_t before = 0; // the byte behind is a member
#if defined(TYRAN_CLASS_NEON) || defined(TYRAN_CLASS_SSSE3)
        for (; length - pos >= 16; pos += 16) {
            const uint64_t hit = mask(s + pos);
            const uint64_t behind = hit << kLane | (before ? (uint64_t{1} << kLane) - 1 : 0);
            total += static_cast<size_t>(__builtin_popcountll(runs ? hit & ~behind : hit)) / kLane;
            before = hit >> (15 * kLane) & 1;
        }
#endif
        for (; pos < length; ++pos) {
            const uint64_t hit = in[s[pos]];
            total += runs ? hit & ~before : hit;
            before = hit;
        }
        return total;
    }
};

} // namespace tyran
