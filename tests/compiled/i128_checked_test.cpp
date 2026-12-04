// i128_mul_overflow must agree with __builtin_mul_overflow (flag AND wrapped
// value) on every edge pair. Run on a toolchain where the builtin links (macOS).
#include <cstdio>
#include <cstdint>
#include <vector>

#include "i128_checked.h"

int main() {
    using u128 = unsigned __int128;
    const __int128 MAX = static_cast<__int128>(~u128(0) >> 1), MIN = -MAX - 1;
    const __int128 S = static_cast<__int128>(1) << 63;  // sqrt(2^126)
    std::vector<__int128> v = {0, 1, -1, 2, -2, 3, MAX, MIN, MAX - 1, MIN + 1, MAX / 2, MIN / 2,
                               S, -S, S - 1, -S + 1, S + 1, S * 2, -S * 2, static_cast<__int128>(1) << 64,
                               INT64_MAX, INT64_MIN, 1000000, -1000000,
                               static_cast<__int128>(1000000000000000000LL) * 10000000000LL};
    uint64_t x = 0x9E3779B97F4A7C15ULL;
    for (int i = 0; i < 2000; ++i) {
        x ^= x << 13; x ^= x >> 7; x ^= x << 17;
        const uint64_t y = x * 0xBF58476D1CE4E5B9ULL;
        v.push_back(static_cast<__int128>((u128(x) << 64) | y) >> (x % 127));
    }
    long bad = 0;
    for (__int128 a : v)
        for (__int128 b : v) {
            __int128 want, got;
            const bool wo = __builtin_mul_overflow(a, b, &want);
            const bool go = i128_mul_overflow(a, b, &got);
            if (wo != go || want != got) ++bad;
        }
    std::printf("i128_mul_overflow: %zu^2 pairs, %ld mismatches\n", v.size(), bad);
    return bad != 0;
}
