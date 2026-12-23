// StringInternTable's hash must spread keys that differ only in some byte positions:
// a clustered table still answers correctly, so only the lookup length shows it.
// Run with `make string-intern-table-test`.
#include <cstdio>
#include <string>

#include "string_intern_table.hpp"

// Mean slots visited looking up every key, in a table built as the decoder seeds one.
static double mean_probe(const char* fmt, size_t n) {
    size_t cap = 64;
    while (cap < n * 2) cap *= 2;
    std::vector<uint64_t> home(n);
    std::vector<uint32_t> table(cap, 0);
    char key[64];
    for (size_t i = 0; i < n; ++i) {
        const int len = std::snprintf(key, sizeof key, fmt, i);
        home[i] = StringInternTable::hash_bytes(key, static_cast<size_t>(len));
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
