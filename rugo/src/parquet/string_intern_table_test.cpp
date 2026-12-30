// StringInternTable's hash must spread keys that differ only in some byte positions:
// a clustered table still answers correctly, so only the lookup length shows it.
// Run with `make string-intern-table-test`.
#include <cstdio>
#include <string>

#include "string_intern_table.hpp"

extern "C" const DrakenKeyId128Keys* draken_key_id128_keys(void) {
    static const DrakenKeyId128Keys k = {{{0x9E3779B97F4A7C15ull, 0xC2B2AE3D27D4EB4Full},
                                          {0x165667B19E3779F9ull, 0xD6E8FEB86659FD93ull},
                                          {0xFF51AFD7ED558CCDull, 0xC4CEB9FE1A85EC53ull},
                                          {0x2545F4914F6CDD1Dull, 0x8CB92BA72F3D8DD7ull}},
                                         {0x1234567890ABCDEFull, 0x0FEDCBA987654321ull}};
    return &k;
}

// Mean slots visited looking up every key, in a table built as the decoder seeds one.
static double mean_probe(const char* fmt, size_t n) {
    size_t cap = 64;
    while (cap < n * 2) cap *= 2;
    std::vector<uint64_t> home(n);
    std::vector<uint32_t> table(cap, 0);
    char key[64];
    const StringInternTable hasher;
    for (size_t i = 0; i < n; ++i) {
        const int len = std::snprintf(key, sizeof key, fmt, i);
        home[i] = hasher.hash_bytes(key, static_cast<size_t>(len));
        size_t b = home[i] & (cap - 1);
        while (table[b] != 0) b = (b + 1) & (cap - 1);
        table[b] = static_cast<uint32_t>(i + 1);
    }
    size_t visited = 0;
    for (size_t i = 0; i < n; ++i) {
        size_t b = home[i] & (cap - 1);
        for (++visited; table[b] != i + 1; ++visited) b = (b + 1) & (cap - 1);
    }
    return static_cast<double>(visited) / static_cast<double>(n);
}

int main() {
    int failures = 0;
    const StringInternTable hasher;
    for (uint32_t len = 0; len <= STR_INLINE_MAX; ++len) {   // same id as the slot's
        const uint8_t bytes[] = "\xf1\x02\xe3\x04\xd5\x06\xc7\x08\xb9\x0a\xab\x0c";
        DrakenStringSlot slot;
        str_init_inline(&slot, bytes, len);
        const bool ok = hasher.hash_bytes(reinterpret_cast<const char*>(bytes), len) ==
                        hasher.ids.string_id(&slot, nullptr).lo;
        if (!ok) std::printf("  length %u: id differs from the slot's  FAIL\n", len);
        failures += !ok;
    }
    for (const char* fmt : {"%08zu", "%016zu", "%010zu", "Supplier#%09zu", "Customer#%09zu", "%zu"}) {
        for (size_t n : {size_t{1000}, size_t{10000}, size_t{50000}}) {
            const double p = mean_probe(fmt, n);   // ~1.5 at 50% load when well spread
            const bool ok = p < 2.5;
            std::printf("  %-16s %6zu keys: %8.2f slots per lookup  %s\n", fmt, n, p, ok ? "ok" : "FAIL");
            failures += !ok;
        }
    }
    std::printf(failures ? "%d FAILED\n" : "ALL PASS\n", failures);
    return failures != 0;
}
