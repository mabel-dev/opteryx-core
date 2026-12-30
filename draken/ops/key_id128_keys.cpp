// draken/ops/key_id128_keys.cpp — the process's Gryponyx keys (ops/key_id128.h).
//
// draken_native is the ONLY extension that compiles this file: every other one resolves
// draken_key_id128_keys from it (RTLD_GLOBAL), so the process holds one set. Two copies
// would give one key two ids. A standalone binary links it once.

#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <random>

#include "ops/key_id128.h"

namespace {

uint64_t key_splitmix(uint64_t& x) {
    uint64_t z = (x += 0x9E3779B97F4A7C15ull);
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ull;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBull;
    return z ^ (z >> 31);
}

DrakenKeyId128Keys make_key_id128_keys() {
    // Fill a flat array and copy it in: indexing k.k[0] past its two words is UB.
    constexpr size_t nw = sizeof(DrakenKeyId128Keys) / sizeof(uint64_t);
    uint64_t w[nw];
    if (const char* pin = std::getenv("OPTERYX_KEY_SEED")) {
        uint64_t x = std::strtoull(pin, nullptr, 10);
        for (size_t i = 0; i < nw; ++i) w[i] = key_splitmix(x);
    } else {
        std::random_device rd;   // secret per process (E39 §8.9)
        for (size_t i = 0; i < nw; ++i)
            w[i] = (static_cast<uint64_t>(rd()) << 32) ^ static_cast<uint64_t>(rd());
    }
    static_assert(sizeof(w) == sizeof(DrakenKeyId128Keys), "keys are whole words, no padding");
    DrakenKeyId128Keys k;
    std::memcpy(&k, w, sizeof(k));
    return k;
}

}  // namespace

extern "C" const DrakenKeyId128Keys* draken_key_id128_keys(void) {
    static const DrakenKeyId128Keys keys = make_key_id128_keys();
    return &keys;
}
