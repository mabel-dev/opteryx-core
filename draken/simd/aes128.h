#pragma once
// draken/simd/aes128.h — one AES round on a 128-bit block, x86 `aesenc` semantics
// (ShiftRows, SubBytes, MixColumns, then XOR the round key), for the E39 128-bit key
// identity (draken/ops/key_id128.h). Three backends with byte-identical results:
// AArch64 with the AES extension (AESE with a zero key, AESMC, then the XOR), x86
// AES-NI, and a portable scalar round (RISC-V and anything else).
// See draken/docs/design/E39_128bit_key_identity.md.

#include <cstdint>
#include <cstring>

// The block layout (words(), lo64/hi64, the 13-15 B length byte) is little-endian.
#if defined(__BYTE_ORDER__) && __BYTE_ORDER__ != __ORDER_LITTLE_ENDIAN__
#error "draken/simd/aes128.h: big-endian hosts are not supported"
#endif

// DRAKEN_AES_FORCE_SCALAR: the scalar round on any host (its parity test only).
#if defined(__aarch64__) && defined(__ARM_FEATURE_AES) && !defined(DRAKEN_AES_FORCE_SCALAR)
#include <arm_neon.h>
#define DRAKEN_AES_NEON 1
#elif (defined(__x86_64__) || defined(__i386__)) && defined(__AES__) && !defined(DRAKEN_AES_FORCE_SCALAR)
#include <immintrin.h>
#define DRAKEN_AES_NI 1
#elif (defined(__x86_64__) || defined(__i386__)) && !defined(DRAKEN_AES_FORCE_SCALAR)
// No silent scalar fallback on x86: the ISA floor carries AES-NI (build_common.py).
#error "draken/simd/aes128.h: x86 build without AES-NI; compile with -maes"
#endif

namespace draken { namespace aes {

#if defined(DRAKEN_AES_NEON)
typedef uint8x16_t v128;
static inline v128 load(const void* p) { return vld1q_u8(static_cast<const uint8_t*>(p)); }
static inline void store(void* p, v128 a) { vst1q_u8(static_cast<uint8_t*>(p), a); }
static inline v128 vxor(v128 a, v128 b) { return veorq_u8(a, b); }
static inline v128 round(v128 x, v128 k) { return veorq_u8(vaesmcq_u8(vaeseq_u8(x, vdupq_n_u8(0))), k); }
static inline v128 words(uint64_t lo, uint64_t hi) {
    return vreinterpretq_u8_u64(vcombine_u64(vcreate_u64(lo), vcreate_u64(hi)));
}
static inline uint64_t lo64(v128 a) { return vgetq_lane_u64(vreinterpretq_u64_u8(a), 0); }
static inline uint64_t hi64(v128 a) { return vgetq_lane_u64(vreinterpretq_u64_u8(a), 1); }
// Add `n` to each 32-bit lane.
static inline v128 add32(v128 a, uint32_t n) {
    return vreinterpretq_u8_u32(vaddq_u32(vreinterpretq_u32_u8(a), vdupq_n_u32(n)));
}
// Byte i of the result is a[m[i]], or 0 where m[i] has its top bit set (0x80).
static inline v128 shuffle(v128 a, v128 m) { return vqtbl1q_u8(a, m); }
#elif defined(DRAKEN_AES_NI)
typedef __m128i v128;
static inline v128 load(const void* p) { return _mm_loadu_si128(static_cast<const __m128i*>(p)); }
static inline void store(void* p, v128 a) { _mm_storeu_si128(static_cast<__m128i*>(p), a); }
static inline v128 vxor(v128 a, v128 b) { return _mm_xor_si128(a, b); }
static inline v128 round(v128 x, v128 k) { return _mm_aesenc_si128(x, k); }
static inline v128 words(uint64_t lo, uint64_t hi) {
    return _mm_set_epi64x(static_cast<long long>(hi), static_cast<long long>(lo));
}
static inline uint64_t lo64(v128 a) { return static_cast<uint64_t>(_mm_cvtsi128_si64(a)); }
static inline uint64_t hi64(v128 a) { return static_cast<uint64_t>(_mm_extract_epi64(a, 1)); }
static inline v128 add32(v128 a, uint32_t n) { return _mm_add_epi32(a, _mm_set1_epi32(static_cast<int>(n))); }
static inline v128 shuffle(v128 a, v128 m) { return _mm_shuffle_epi8(a, m); }
#else
// Portable scalar round. Byte i of the block is row i % 4, column i / 4 (the x86 and
// AArch64 register layout), so the result matches the hardware rounds exactly.
struct v128 { uint8_t b[16]; };
static inline v128 load(const void* p) { v128 r; std::memcpy(r.b, p, 16); return r; }
static inline void store(void* p, v128 a) { std::memcpy(p, a.b, 16); }
static inline v128 vxor(v128 a, v128 b) {
    for (int i = 0; i < 16; ++i) a.b[i] ^= b.b[i];
    return a;
}
static inline uint8_t sbox(uint8_t x) {
    static const uint8_t S[256] = {
        0x63,0x7c,0x77,0x7b,0xf2,0x6b,0x6f,0xc5,0x30,0x01,0x67,0x2b,0xfe,0xd7,0xab,0x76,
        0xca,0x82,0xc9,0x7d,0xfa,0x59,0x47,0xf0,0xad,0xd4,0xa2,0xaf,0x9c,0xa4,0x72,0xc0,
        0xb7,0xfd,0x93,0x26,0x36,0x3f,0xf7,0xcc,0x34,0xa5,0xe5,0xf1,0x71,0xd8,0x31,0x15,
        0x04,0xc7,0x23,0xc3,0x18,0x96,0x05,0x9a,0x07,0x12,0x80,0xe2,0xeb,0x27,0xb2,0x75,
        0x09,0x83,0x2c,0x1a,0x1b,0x6e,0x5a,0xa0,0x52,0x3b,0xd6,0xb3,0x29,0xe3,0x2f,0x84,
        0x53,0xd1,0x00,0xed,0x20,0xfc,0xb1,0x5b,0x6a,0xcb,0xbe,0x39,0x4a,0x4c,0x58,0xcf,
        0xd0,0xef,0xaa,0xfb,0x43,0x4d,0x33,0x85,0x45,0xf9,0x02,0x7f,0x50,0x3c,0x9f,0xa8,
        0x51,0xa3,0x40,0x8f,0x92,0x9d,0x38,0xf5,0xbc,0xb6,0xda,0x21,0x10,0xff,0xf3,0xd2,
        0xcd,0x0c,0x13,0xec,0x5f,0x97,0x44,0x17,0xc4,0xa7,0x7e,0x3d,0x64,0x5d,0x19,0x73,
        0x60,0x81,0x4f,0xdc,0x22,0x2a,0x90,0x88,0x46,0xee,0xb8,0x14,0xde,0x5e,0x0b,0xdb,
        0xe0,0x32,0x3a,0x0a,0x49,0x06,0x24,0x5c,0xc2,0xd3,0xac,0x62,0x91,0x95,0xe4,0x79,
        0xe7,0xc8,0x37,0x6d,0x8d,0xd5,0x4e,0xa9,0x6c,0x56,0xf4,0xea,0x65,0x7a,0xae,0x08,
        0xba,0x78,0x25,0x2e,0x1c,0xa6,0xb4,0xc6,0xe8,0xdd,0x74,0x1f,0x4b,0xbd,0x8b,0x8a,
        0x70,0x3e,0xb5,0x66,0x48,0x03,0xf6,0x0e,0x61,0x35,0x57,0xb9,0x86,0xc1,0x1d,0x9e,
        0xe1,0xf8,0x98,0x11,0x69,0xd9,0x8e,0x94,0x9b,0x1e,0x87,0xe9,0xce,0x55,0x28,0xdf,
        0x8c,0xa1,0x89,0x0d,0xbf,0xe6,0x42,0x68,0x41,0x99,0x2d,0x0f,0xb0,0x54,0xbb,0x16};
    return S[x];
}
static inline uint8_t xtime(uint8_t x) { return static_cast<uint8_t>((x << 1) ^ ((x >> 7) * 0x1b)); }
static inline v128 round(v128 x, v128 k) {
    v128 t;
    for (int c = 0; c < 4; ++c)          // ShiftRows + SubBytes: row r rotates left by r
        for (int r = 0; r < 4; ++r) t.b[4 * c + r] = sbox(x.b[4 * ((c + r) & 3) + r]);
    v128 o;
    for (int c = 0; c < 4; ++c) {        // MixColumns
        const uint8_t a0 = t.b[4 * c], a1 = t.b[4 * c + 1], a2 = t.b[4 * c + 2], a3 = t.b[4 * c + 3];
        const uint8_t all = a0 ^ a1 ^ a2 ^ a3;
        o.b[4 * c]     = a0 ^ all ^ xtime(a0 ^ a1);
        o.b[4 * c + 1] = a1 ^ all ^ xtime(a1 ^ a2);
        o.b[4 * c + 2] = a2 ^ all ^ xtime(a2 ^ a3);
        o.b[4 * c + 3] = a3 ^ all ^ xtime(a3 ^ a0);
    }
    return vxor(o, k);
}
static inline v128 words(uint64_t lo, uint64_t hi) {
    v128 r;
    std::memcpy(r.b, &lo, 8);
    std::memcpy(r.b + 8, &hi, 8);
    return r;
}
static inline uint64_t lo64(v128 a) { uint64_t v; std::memcpy(&v, a.b, 8); return v; }
static inline uint64_t hi64(v128 a) { uint64_t v; std::memcpy(&v, a.b + 8, 8); return v; }
static inline v128 add32(v128 a, uint32_t n) {
    for (int i = 0; i < 4; ++i) {
        uint32_t w;
        std::memcpy(&w, a.b + 4 * i, 4);
        w += n;
        std::memcpy(a.b + 4 * i, &w, 4);
    }
    return a;
}
static inline v128 shuffle(v128 a, v128 m) {
    v128 r;
    for (int i = 0; i < 16; ++i) r.b[i] = (m.b[i] & 0x80) ? 0 : a.b[m.b[i] & 15];
    return r;
}
#endif

}}  // namespace draken::aes
