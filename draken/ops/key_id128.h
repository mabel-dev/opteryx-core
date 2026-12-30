#pragma once
// draken/ops/key_id128.h — the E39 128-bit key identity (KeyId128) for keyed operators.
// See draken/docs/design/E39_128bit_key_identity.md (§2, §8, §9).
//
// A K128 key set (a single string key, or any multi-column key) is identified by two
// 64-bit words. `lo` routes (buckets, partitions); equality compares both words.
// The string id is Gryponyx (the gryp* functions; standalone: mabel-dev/gryponyx).
//
//   string, len <= 12   gryp4(slot): the 16-byte slot (length, then 12 zero-padded
//                       bytes) through a 4-round keyed AES permutation. Exact.
//   string, 13-15 B     grypM: gryp4's rounds on a second slot encoding: byte 0 =
//                       length (13..15; the shuffle zeroes byte 0 and the length enters
//                       through the whitening, K0 ^ len, which is the same block),
//                       bytes 1-15 the string zero-padded. Disjoint
//                       from every gryp4 slot (byte 0 <= 12, bytes 1-3 zero), so
//                       EXACT for <= 15 B.
//   string, 16 B        grypM: the 16 bytes through 4 rounds on a key schedule of its
//                       own. Exact within 16 B; 16 B strings alone fill all 2^128
//                       ids, so 16 B vs shorter is the 2^-128 class.
//   string, 17-63 B     grypS: four overlapping 16-byte loads, four whitened chains.
//   string, >= 64 B     grypL: four chains over 64-byte groups, the last 64 B as tail
//                       (one more round on each chain before it, for when the tail
//                       overlaps, i.e. len not a multiple of 64; harmless otherwise).
//                       Both tiers end in grypMix: the chains absorbed in sequence,
//                       two rounds each, so two chains' differences cannot cancel.
//   NULL                NULL_ID, one random id per process for every key type (E39 §2.4).
//   multi-column        acc = P_c(acc ^ comp_c) per column position c, where comp is
//                       the column's component (key_column / KeyColumn in
//                       draken/morsels/cxx_morsel_ops.cpp) and P_c is 4 rounds
//                       with a whitening key of its own per position.
//
// The keys are secret, drawn at random once per process (draken_key_id128_keys, one
// home in draken_native): with public keys the rounds invert and anyone could solve
// for a collision on a key of 16 bytes or more. OPTERYX_KEY_SEED pins them for tests.
// The ids never leave the process; the 64-bit draken_hash and every persisted sketch
// are unchanged.

#include <cstdint>
#include <cstring>

#include "core/string_slot.h"
#include "simd/aes128.h"

extern "C" {
// Raw key material: four round keys and NULL_ID, the one id of NULL for every key
// type, single key or multi-column component (E39 §2.4 rule 1).
typedef struct {
    uint64_t k[4][2];
    uint64_t null_id[2];
} DrakenKeyId128Keys;
// The process's keys (defined in draken/ops/key_id128_keys.cpp only).
const DrakenKeyId128Keys* draken_key_id128_keys(void);
}

namespace draken { namespace ops {

struct KeyId128 {
    uint64_t lo, hi;
    bool operator==(const KeyId128& o) const noexcept { return lo == o.lo && hi == o.hi; }
    bool operator!=(const KeyId128& o) const noexcept { return !(*this == o); }
    // An arbitrary total order (lo, then hi), for sorted runs of equal ids.
    bool operator<(const KeyId128& o) const noexcept { return lo < o.lo || (lo == o.lo && hi < o.hi); }
    bool operator>(const KeyId128& o) const noexcept { return o < *this; }
};
static_assert(sizeof(KeyId128) == 16, "KeyId128 is two words, interleaved");

// The keys as registers, loaded once per call site.
struct KeyId128Ctx {
    aes::v128 K0, K1, K2, K3;
    // grypM per-length tables, index len - 13: the byte shuffle from the loads at 0 and
    // len-8 to the block, the whitening (length byte folded in), the round keys.
    aes::v128 grypm_sh[4], grypm_w[4], grypm_r1[4], grypm_r2[4];
    KeyId128 null_id;

    KeyId128Ctx() {
        const DrakenKeyId128Keys* k = draken_key_id128_keys();
        K0 = aes::words(k->k[0][0], k->k[0][1]);
        K1 = aes::words(k->k[1][0], k->k[1][1]);
        K2 = aes::words(k->k[2][0], k->k[2][1]);
        K3 = aes::words(k->k[3][0], k->k[3][1]);
        null_id = {k->null_id[0], k->null_id[1]};
        for (uint32_t L = 13; L <= 16; ++L) {
            const bool s16 = L == 16;
            uint8_t m[16];   // 13-15 B: byte 0 left for the length, s[0..6] at 1..7, s[7..L-1] at 8..
            for (uint32_t j = 0; j < 16; ++j)
                m[j] = s16 ? static_cast<uint8_t>(j)
                     : j == 0 ? 0x80
                     : j < 8 ? static_cast<uint8_t>(j - 1)
                     : j <= L ? static_cast<uint8_t>(j + 15 - L) : 0x80;
            grypm_sh[L - 13] = aes::load(m);
            grypm_w[L - 13] = s16 ? K3 : aes::vxor(K0, aes::words(L, 0));
            grypm_r1[L - 13] = s16 ? K2 : K1;
            grypm_r2[L - 13] = s16 ? K1 : K2;
        }
    }

    static KeyId128 out(aes::v128 v) { return {aes::lo64(v), aes::hi64(v)}; }

    aes::v128 gryp4(aes::v128 x) const {
        return aes::round(aes::round(aes::round(aes::round(aes::vxor(x, K0), K1), K2), K0), K1);
    }
    aes::v128 grypFin(aes::v128 h, uint32_t len) const {
        h = aes::add32(h, len);
        h = aes::round(h, K0);
        h = aes::round(h, K1);
        return aes::round(h, K2);
    }
    // Each lane's last block has had one round; a lane meets the next only after the
    // running state has had a further round, so two lanes' differences never cancel at
    // one S-box layer each (the 2^-32 column cancel SMHasher3 found, 2026-12-17).
    aes::v128 grypMix(aes::v128 c0, aes::v128 c1, aes::v128 c2, aes::v128 c3, uint32_t len) const {
        aes::v128 h = aes::round(aes::round(c0, K2), K3);
        h = aes::round(aes::round(aes::vxor(h, c1), K2), K3);
        h = aes::round(aes::round(aes::vxor(h, c2), K2), K3);
        return grypFin(aes::vxor(h, c3), len);
    }
    static aes::v128 ld8x2(const uint8_t* a, const uint8_t* b) {
        uint64_t x, y;
        std::memcpy(&x, a, 8);
        std::memcpy(&y, b, 8);
        return aes::words(x, y);
    }
    // 13-16 B. Loads stay inside [p, p + len). Length must not meet the data only by
    // XOR before one shared permutation: that made every 13-15 B key share its id with
    // a 16 B key (SMHasher TwoBytes, 2026-12-16).
    // 13-15 B is gryp4's rounds on the second slot encoding, 16 B its own key schedule. No
    // branch on 16 (mispredicts on mixed lengths): one byte shuffle of the two loads,
    // per-length tables.
    aes::v128 grypM(const uint8_t* p, uint32_t len) const {
        const uint32_t i = len - 13;
        const aes::v128 x = aes::vxor(aes::shuffle(ld8x2(p, p + len - 8), grypm_sh[i]), grypm_w[i]);
        return aes::round(aes::round(aes::round(aes::round(x, grypm_r1[i]), grypm_r2[i]), K0), grypm_r1[i]);
    }
    // 17-63 B (string_id_ext sends <= 16 B to grypM): loads at 0, min(16, len-16),
    // max(len-32, 0), len-16 cover [0, len).
    aes::v128 grypS(const uint8_t* p, uint32_t len) const {
        const uint32_t o1 = len - 16 < 16 ? len - 16 : 16;
        const uint32_t o2 = len < 32 ? 0 : len - 32;
        const aes::v128 c0 = aes::round(aes::vxor(aes::load(p), K0), K1);
        const aes::v128 c1 = aes::round(aes::vxor(aes::load(p + o1), K1), K1);
        const aes::v128 c2 = aes::round(aes::vxor(aes::load(p + o2), K2), K1);
        const aes::v128 c3 = aes::round(aes::vxor(aes::load(p + len - 16), K3), K1);
        return grypMix(c0, c1, c2, c3, len);
    }
    // >= 64 B: four chains over 64-byte groups, then the last 64 bytes (overlapping).
    aes::v128 grypL(const uint8_t* p, uint32_t len) const {
        const uint32_t ngroups = (len - 1) / 64;
        aes::v128 c0 = aes::round(aes::vxor(aes::load(p), K0), K1);
        aes::v128 c1 = aes::round(aes::vxor(aes::load(p + 16), K1), K1);
        aes::v128 c2 = aes::round(aes::vxor(aes::load(p + 32), K2), K1);
        aes::v128 c3 = aes::round(aes::vxor(aes::load(p + 48), K3), K1);
        for (uint32_t g = 1; g < ngroups; ++g) {
            const uint8_t* q = p + 64 * static_cast<size_t>(g);
            c0 = aes::round(aes::vxor(c0, aes::load(q)), K1);
            c1 = aes::round(aes::vxor(c1, aes::load(q + 16)), K1);
            c2 = aes::round(aes::vxor(c2, aes::load(q + 32)), K1);
            c3 = aes::round(aes::vxor(c3, aes::load(q + 48)), K1);
        }
        // When len is not a multiple of 64 the tail overlaps each chain's previous block:
        // one more round first, so a byte in both is not cancelled one round apart
        // (TwoBytes 74-79 B, 2026-12-18). Applied always: no branch, harmless otherwise.
        const uint8_t* t = p + len - 64;
        c0 = aes::round(aes::vxor(aes::round(c0, K3), aes::load(t)), K1);
        c1 = aes::round(aes::vxor(aes::round(c1, K3), aes::load(t + 16)), K1);
        c2 = aes::round(aes::vxor(aes::round(c2, K3), aes::load(t + 32)), K1);
        c3 = aes::round(aes::vxor(aes::round(c3, K3), aes::load(t + 48)), K1);
        return grypMix(c0, c1, c2, c3, len);
    }

    // Inlined into the row loops; left to the compiler it was one out-of-line call per row.
    // The round keys still reload from the stack every row: the loop also calls
    // string_id_ext, and AArch64 calls keep only the low 64 bits of v8-v15. A two-pass
    // split (a <= 12 B loop with no call, the keys in registers) measured no gain on
    // ClickBench Q05/Q13/Q16/Q18/Q33/Q34 (2026-12-19) and was deleted.
    __attribute__((always_inline)) KeyId128 string_id(const DrakenStringSlot* s,
                                                      const uint8_t* arena) const {
        if (s->inl.length <= STR_INLINE_MAX) return out(gryp4(aes::load(s)));
        return string_id_ext(s, arena);
    }
    // > 12 B: out of line, so the long tiers do not bloat every loop.
    __attribute__((noinline)) KeyId128 string_id_ext(const DrakenStringSlot* s,
                                                     const uint8_t* arena) const {
        return out(gryp_long(arena + s->ext.arena_offset, s->inl.length));
    }
    __attribute__((always_inline)) aes::v128 gryp_long(const uint8_t* p, uint32_t len) const {
        if (len <= 16) return grypM(p, len);
        if (len < 64) return grypS(p, len);
        return grypL(p, len);
    }

    // The id of a value held as bytes, not a slot: string_id of the slot those bytes make.
    __attribute__((always_inline)) KeyId128 bytes_id(const uint8_t* p, uint32_t len) const {
        if (len > STR_INLINE_MAX) return bytes_id_ext(p, len);
        uint64_t d0 = 0, d1 = 0;   // bytes 0-7 and 8-11, zero-padded; loads stay in [p, p + len)
        if (len >= 8) {
            std::memcpy(&d0, p, 8);
            uint32_t t;
            std::memcpy(&t, p + len - 4, 4);
            d1 = static_cast<uint64_t>(t) >> (8u * (12u - len));
        } else if (len >= 4) {
            uint32_t a, t;
            std::memcpy(&a, p, 4);
            std::memcpy(&t, p + len - 4, 4);
            d0 = a | (static_cast<uint64_t>(t) << (8u * (len - 4u)));
        } else if (len != 0) {
            d0 = p[0] | (static_cast<uint64_t>(p[len >> 1]) << (8u * (len >> 1)))
               | (static_cast<uint64_t>(p[len - 1]) << (8u * (len - 1u)));
        }
        return out(gryp4(aes::words(len | (d0 << 32), (d0 >> 32) | (d1 << 32))));
    }
    __attribute__((noinline)) KeyId128 bytes_id_ext(const uint8_t* p, uint32_t len) const {
        return out(gryp_long(p, len));
    }

    // The whitening of column `position`'s combine, hoisted out of a row loop.
    aes::v128 combine_key(uint32_t position) const { return aes::add32(K2, position + 1u); }
    // One column of a multi-column key folded into the running id, on registers.
    __attribute__((always_inline)) aes::v128 combine_v(aes::v128 acc, aes::v128 comp,
                                                       aes::v128 w) const {
        const aes::v128 x = aes::vxor(acc, comp);
        return aes::round(aes::round(aes::round(aes::round(aes::vxor(x, w), K1), K3), K0), K1);
    }
};

}}  // namespace draken::ops
