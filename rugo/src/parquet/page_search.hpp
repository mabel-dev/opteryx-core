#pragma once
// page_search.hpp — substring search over raw PLAIN byte_array bytes.
//
// docs/PARQUET_PAGE_SEARCH_DESIGN.md §2. A PLAIN byte_array value region (a
// data page's value stream, or a PLAIN dictionary page) is one buffer:
// [len32][bytes][len32][bytes]... A `LIKE '%x%'` does not need the values as
// strings to be answered — it needs the bytes. One SIMD search runs over the
// whole region, ignoring value boundaries; each occurrence is then mapped back
// to its value by a length-prefix cursor that only ever moves forward, and only
// as far as the last occurrence. A region with no occurrence costs one SIMD
// pass and no walk at all.
//
// Correctness: a value contains the needle iff some occurrence lies wholly
// inside that value's payload. An occurrence that straddles a value boundary or
// overlaps a length prefix is rejected and the search resumes one byte later
// (occurrences may overlap), so no candidate occurrence is ever skipped
// unexamined. After an accepted occurrence the search resumes at the end of that
// value: the value is decided, and nothing before its end can start a match in
// a later value.

#include "simd_find.h"   // simd_find_{cs,ci}_pair / simd_pick_pair{,_ci} (draken/simd)

#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string>

namespace rugo { namespace page_search {

// Set hit[v] = 1 for every value v (v < n_values) of the PLAIN byte_array region
// [region, region + region_len) that contains `pat`. `hit` must hold n_values
// bytes; entries already 1 stay 1 (several needles OR into one array). Returns
// the number of values this call newly marked.
//
// Values past n_values are not walked: bytes after the n_values-th value are not
// values (the decoder's value loop stops at present_count too), so an occurrence
// there is ignored. A length prefix that runs past the region is a corrupt page
// and throws — stopping early would silently drop matching rows.
//
// CI (docs/PARQUET_PAGE_SEARCH_CI_DESIGN.md): ASCII case-insensitive — `pat` is
// the ASCII-lowercased needle and a value matches in either case. The caller
// folds the needle; an upper-case byte in it here is a caller bug and throws
// (it could never match, so every value would silently be dropped).
template <bool CI>
inline uint32_t mark_values_containing(const uint8_t* region, size_t region_len,
                                       uint32_t n_values,
                                       const uint8_t* pat, size_t pat_len,
                                       uint8_t* hit) {
    if (pat_len == 0)
        throw std::logic_error("page search: empty needle (the caller must not arm it)");
    if constexpr (CI) {
        for (size_t k = 0; k < pat_len; ++k)
            if (pat[k] >= 'A' && pat[k] <= 'Z')
                throw std::logic_error("page search: case-insensitive needle is not ASCII-lowercased");
    }
    // Anchor pair for the SIMD candidate filter: the two rarest needle bytes by
    // a histogram of the region's first 16 KiB, picked ONCE for the whole
    // region (the search restarts after every hit). Small regions keep
    // first+last — the histogram would cost more than it saves.
    size_t anchor_a = 0, anchor_b = pat_len - 1;
    if (pat_len >= 2 && region_len >= 4096) {
        const size_t sample_len = region_len < 16384 ? region_len : 16384;
        if constexpr (CI) simd_pick_pair_ci(region, sample_len, pat, pat_len, &anchor_a, &anchor_b);
        else              simd_pick_pair(region, sample_len, pat, pat_len, &anchor_a, &anchor_b);
    }
    uint32_t marked = 0;
    size_t from = 0;
    // Cursor: value `v` has payload [vstart, vend). v == n_values means "not loaded yet"
    // for the first value only; `loaded` distinguishes it.
    uint32_t v = 0;
    size_t vstart = 0, vend = 0;
    bool loaded = false;
    auto load_at = [&](size_t prefix_at) {
        if (prefix_at + 4 > region_len)
            throw std::runtime_error("PLAIN byte_array page: value " + std::to_string(v) +
                                     " length prefix runs past the page");
        int32_t len;
        std::memcpy(&len, region + prefix_at, 4);
        if (len < 0 || prefix_at + 4 + static_cast<size_t>(len) > region_len)
            throw std::runtime_error("PLAIN byte_array page: value " + std::to_string(v) +
                                     " length runs past the page");
        vstart = prefix_at + 4;
        vend = vstart + static_cast<size_t>(len);
    };
    while (from < region_len) {
        size_t p = CI ? simd_find_ci_pair(region + from, region_len - from, pat, pat_len,
                                          anchor_a, anchor_b)
                      : simd_find_cs_pair(region + from, region_len - from, pat, pat_len,
                                          anchor_a, anchor_b);
        if (p == SIZE_MAX) break;
        p += from;
        if (!loaded) {
            if (n_values == 0) break;
            load_at(0);
            loaded = true;
        }
        // Advance to the value whose payload ends after p (prefix bytes belong to
        // the value that follows them).
        while (vend <= p) {
            if (v + 1 >= n_values) return marked;   // p lies past the last value
            ++v;
            load_at(vend);
        }
        if (p >= vstart && p + pat_len <= vend) {
            if (!hit[v]) { hit[v] = 1; ++marked; }
            from = vend;
        } else {
            from = p + 1;
        }
    }
    return marked;
}

}}  // namespace rugo::page_search
