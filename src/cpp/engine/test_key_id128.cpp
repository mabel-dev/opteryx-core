// E39 KeyId128 self-check (draken/ops/key_id128.h, draken/simd/aes128.h).
//
// `digest` mode prints a digest of chained AES rounds; make key-id128-test builds
// this file twice (hardware rounds, and DRAKEN_AES_FORCE_SCALAR) and requires the
// two digests to match. The default mode checks the identity's properties: distinct
// strings (including the 64-bit seed's constructed collisions, sparse keys across
// the 13-20 B lengths and TwoBytes pairs the long tiers once merged) get distinct ids, the
// NULL string id is no string's id, and a multi-column combine depends on position.
//
// Build/run: make key-id128-test (ASan + UBSan).
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <random>
#include <string>
#include <unordered_set>
#include <vector>

#include "ops/key_id128.h"

extern "C" const DrakenKeyId128Keys* draken_key_id128_keys(void) {
    static const DrakenKeyId128Keys k = {{{0x9E3779B97F4A7C15ull, 0xC2B2AE3D27D4EB4Full},
                                          {0x165667B19E3779F9ull, 0xD6E8FEB86659FD93ull},
                                          {0xFF51AFD7ED558CCDull, 0xC4CEB9FE1A85EC53ull},
                                          {0x2545F4914F6CDD1Dull, 0x8CB92BA72F3D8DD7ull}},
                                         {0x1234567890ABCDEFull, 0x0FEDCBA987654321ull}};
    return &k;
}

using draken::ops::KeyId128;
using draken::ops::KeyId128Ctx;

namespace {

int failures = 0;
void check(bool ok, const char* what) {
    if (!ok) {
        std::printf("FAIL: %s\n", what);
        ++failures;
    }
}

struct IdHash {
    size_t operator()(const KeyId128& k) const { return k.lo ^ (k.hi * 0x9E3779B97F4A7C15ull); }
};

KeyId128 id_of(const KeyId128Ctx& ctx, const std::string& s) {
    DrakenStringSlot slot;
    const uint8_t* p = reinterpret_cast<const uint8_t*>(s.data());
    const uint32_t n = static_cast<uint32_t>(s.size());
    if (n <= STR_INLINE_MAX) {
        str_init_inline(&slot, p, n);
        return ctx.string_id(&slot, nullptr);
    }
    str_init_extern(&slot, p, n, 0);
    return ctx.string_id(&slot, p);
}

int digest() {
    using namespace draken::aes;
    v128 x = words(0x0123456789ABCDEFull, 0xFEDCBA9876543210ull);
    v128 k = words(0x0F1E2D3C4B5A6978ull, 0x8796A5B4C3D2E1F0ull);
    uint64_t d = 0;
    for (int i = 0; i < 100000; ++i) {
        x = round(x, k);
        k = add32(vxor(k, x), static_cast<uint32_t>(i));
        d = (d * 0x100000001B3ull) ^ lo64(x) ^ (hi64(x) << 1);
    }
    std::printf("%016llx\n", static_cast<unsigned long long>(d));
    return 0;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc > 1 && std::strcmp(argv[1], "digest") == 0) return digest();
    const KeyId128Ctx ctx;
    std::mt19937_64 rng(7);

    // The 64-bit inline seed's constructed collisions (E39 §1.1) must part.
    const char* pairs[][2] = {{"nrttrpzcynnk", "fhuarpzcajms"},
                              {"olvrjeakbawg", "wexqjeakzrhx"},
                              {"gckftqemtwbp", "xivutqemgbap"}};
    for (auto& p : pairs) check(id_of(ctx, p[0]) != id_of(ctx, p[1]), "an E39 1.1 pair collides");

    // Zero keys with two set bytes that shared an id under these keys before grypMix and
    // grypL's tail round (SMHasher3 TwoBytes, 2026-12-17): {len, pos, val, pos, val} x 2.
    // 48 B: the lane combine (two one-round lanes cancelled); 79 B: the tail overlap.
    const uint8_t twobytes[][9] = {{48, 16, 0x16, 21, 0xe3, 21, 0xa5, 31, 0xbe},
                                   {48, 17, 0xe0, 22, 0xb4, 27, 0xea, 28, 0x37},
                                   {79, 5, 0x8d, 15, 0x01, 0, 0xcf, 10, 0xbc},
                                   {79, 64, 0xf9, 66, 0xe9, 63, 0xf9, 65, 0x10}};
    for (auto& t : twobytes) {
        std::string a(t[0], '\0'), b(t[0], '\0');
        a[t[1]] = static_cast<char>(t[2]), a[t[3]] = static_cast<char>(t[4]);
        b[t[5]] = static_cast<char>(t[6]), b[t[7]] = static_cast<char>(t[8]);
        check(id_of(ctx, a) != id_of(ctx, b), "a TwoBytes pair from SMHasher3 collides");
    }

    // Every string of <= 2 bytes, plus low-entropy strings of every length class up
    // to 200 B: no id repeats, and none is the NULL string id.
    std::unordered_set<std::string> strs;
    for (uint32_t v = 0; v < 65536u + 256u + 1u; ++v) {
        const uint32_t n = v < 65536u ? 2u : (v < 65536u + 256u ? 1u : 0u);
        std::string s(n, '\0');
        for (uint32_t b = 0; b < n; ++b) s[b] = static_cast<char>((v >> (8 * b)) & 0xFF);
        strs.insert(s);
    }
    // Zero keys of every length 13..20 with two non-zero bytes (1..15) at every position
    // pair: ACROSS lengths. The 13-16 B tier once paired a 15 B key with a 16 B key.
    for (uint32_t n = 13; n <= 20; ++n)
        for (uint32_t x = 0; x < n; ++x)
            for (uint32_t y = x + 1; y < n; ++y)
                for (uint32_t v = 0; v < 225; ++v) {
                    std::string s(n, '\0');
                    s[x] = static_cast<char>(v / 15 + 1);
                    s[y] = static_cast<char>(v % 15 + 1);
                    strs.insert(s);
                }
    for (int i = 0; i < 400000; ++i) {
        const uint32_t len = static_cast<uint32_t>(rng() % 200);
        std::string s(len, '\0');
        for (uint32_t b = 0; b < len; ++b) s[b] = static_cast<char>('a' + rng() % 3);
        strs.insert(s);
    }
    std::unordered_set<KeyId128, IdHash> seen;
    for (const std::string& s : strs) {
        const KeyId128 id = id_of(ctx, s);
        check(id != ctx.null_id, "a string has NULL_ID");
        check(ctx.bytes_id(reinterpret_cast<const uint8_t*>(s.data()), static_cast<uint32_t>(s.size())) == id,
              "bytes_id differs from the slot's string_id");
        if (!seen.insert(id).second) {
            check(false, "two strings share an id");
            break;
        }
    }

    // A multi-column combine depends on position: (a, b) != (b, a).
    for (int i = 0; i < 1000; ++i) {
        const KeyId128 a{rng(), 0}, b{rng(), 0};
        using draken::aes::words;
        const auto zero = words(0, 0), wa = words(a.lo, a.hi), wb = words(b.lo, b.hi);
        const auto w0 = ctx.combine_key(0), w1 = ctx.combine_key(1);
        const auto ab = ctx.combine_v(ctx.combine_v(zero, wa, w0), wb, w1);
        const auto ba = ctx.combine_v(ctx.combine_v(zero, wb, w0), wa, w1);
        check(draken::aes::lo64(ab) != draken::aes::lo64(ba) || draken::aes::hi64(ab) != draken::aes::hi64(ba),
              "combine ignores column position");
    }

    if (failures == 0) std::printf("key_id128: all checks passed (%zu strings)\n", strs.size());
    return failures == 0 ? 0 : 1;
}
