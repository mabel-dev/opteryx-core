// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//     http://www.apache.org/licenses/LICENSE-2.0
// Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

// draken/ops/pattern_profile.h — what a string column holds: one walk of a
// tyran pattern SET (tyran/set_walk.h) per value, counted by mask.
//
// For each valid value it computes two masks:
//   value mask    which patterns match the whole value
//   element mask  for a value that is a LIST (its value mask has a split bit,
//                 and none of the no-split bits), the AND of the masks of its
//                 elements -- split on that bit's delimiter, each element
//                 trimmed of spaces -- so bit i means EVERY element matches
//                 pattern i. For any other value, the value mask itself.
// and counts values by the pair, packed as (value_mask << 32) | element_mask.
// Masks are at most 31 bits (tyran::set::kMaxPatterns), so a key is always a
// non-negative int64.
//
// The counts are additive: row groups, files and snapshots merge by summing.
//
// ELEMENTS. Every value is also taken apart into elements: a list value's
// elements as above, any other value as one element; each trimmed of spaces.
// `smallest` keeps the kSketchSize smallest DISTINCT element hashes (a KMV
// sketch): merging is the smallest kSketchSize of the union, and the distinct
// element count is exact below kSketchSize - 1 hashes and estimated above.
// The hash is part of the stored format: 64-bit FNV-1a of the trimmed bytes,
// then the splitmix64 finalizer, then >> 1, so every hash is a non-negative
// int64. Changing it means a new profile version.

#pragma once

#include <algorithm>
#include <cstdint>
#include <unordered_map>
#include <vector>

#include "core/buffers.h"
#include "core/string_slot.h"
#include "tyran/set_walk.h"

namespace draken {
namespace ops {

struct PatternSplit {
    uint32_t bit;      // the pattern bit that marks a list
    uint8_t delimiter; // the byte its elements are separated by
};

struct PatternProfile {
    std::unordered_map<uint64_t, uint64_t> counts; // packed mask pair -> values
    uint64_t list_values = 0;   // values that were split
    uint64_t list_elements = 0; // elements of those values
    uint64_t element_bytes = 0; // trimmed bytes of those elements
    std::vector<uint64_t> smallest; // ascending, distinct: the element sketch
};

constexpr size_t kSketchSize = 32;

namespace pattern_profile_detail {

inline bool is_space(uint8_t b) { return b == ' '; }

inline uint64_t element_hash(const uint8_t* p, uint32_t len) {
    uint64_t h = 0xcbf29ce484222325ull;
    for (uint32_t i = 0; i < len; ++i) {
        h ^= p[i];
        h *= 0x100000001b3ull;
    }
    h ^= h >> 30;
    h *= 0xbf58476d1ce4e5b9ull;
    h ^= h >> 27;
    h *= 0x94d049bb133111ebull;
    h ^= h >> 31;
    return h >> 1;
}

inline void sketch_add(std::vector<uint64_t>& s, uint64_t h) {
    if (s.size() == kSketchSize && h >= s.back()) return;
    auto it = std::lower_bound(s.begin(), s.end(), h);
    if (it != s.end() && *it == h) return;
    s.insert(it, h);
    if (s.size() > kSketchSize) s.pop_back();
}

inline void add_element(const uint8_t* p, uint32_t lo, uint32_t hi, PatternProfile& out) {
    sketch_add(out.smallest, element_hash(p + lo, hi - lo));
}

// AND of the element masks of `p[0..len)` split on `delim`; an empty element
// matches nothing, so it zeroes the result.
inline uint32_t element_mask(const tyran::set::SetProgram& set, const uint8_t* p, uint32_t len,
                             uint8_t delim, PatternProfile& out) {
    uint32_t mask = 0xFFFFFFFFu;
    uint32_t start = 0;
    for (uint32_t i = 0; i <= len; ++i) {
        if (i < len && p[i] != delim) continue;
        uint32_t lo = start;
        uint32_t hi = i;
        while (lo < hi && is_space(p[lo])) ++lo;
        while (hi > lo && is_space(p[hi - 1])) --hi;
        mask &= hi > lo ? tyran::set::match_mask(set, p + lo, hi - lo) : 0u;
        add_element(p, lo, hi, out);
        out.list_elements += 1;
        out.element_bytes += hi - lo;
        start = i + 1;
    }
    return mask;
}

} // namespace pattern_profile_detail

// `v` must be a string vector (is_string_type). Accumulates into `out`, so a
// caller can fold several vectors (row groups) into one profile.
inline void pattern_profile(const DrakenVector& v, const tyran::set::SetProgram& set,
                            const PatternSplit* splits, uint32_t split_count,
                            uint32_t no_split_mask, PatternProfile& out) {
    const DrakenStringArena* sa = static_cast<const DrakenStringArena*>(v.data);
    std::unordered_map<uint64_t, uint64_t>& counts = out.counts;
    for (uint32_t i = 0; i < v.length; ++i) {
        if (v.validity != nullptr && !((v.validity[i >> 3] >> (i & 7u)) & 1u)) continue;
        const DrakenStringSlot* slot = &sa->slots[v.selection[i]];
        const uint8_t* p = str_data(slot, sa->arena);
        const uint32_t len = str_length(slot);
        const uint32_t value_mask = tyran::set::match_mask(set, p, len);
        uint32_t elements = value_mask;
        bool split = false;
        if ((value_mask & no_split_mask) == 0) {
            for (uint32_t s = 0; s < split_count; ++s) {
                if (value_mask & (uint32_t{1} << splits[s].bit)) {
                    elements = pattern_profile_detail::element_mask(set, p, len, splits[s].delimiter, out);
                    out.list_values += 1;
                    split = true;
                    break;
                }
            }
        }
        if (!split) {
            uint32_t lo = 0;
            uint32_t hi = len;
            while (lo < hi && pattern_profile_detail::is_space(p[lo])) ++lo;
            while (hi > lo && pattern_profile_detail::is_space(p[hi - 1])) --hi;
            pattern_profile_detail::add_element(p, lo, hi, out);
        }
        counts[(static_cast<uint64_t>(value_mask) << 32) | elements] += 1;
    }
}

} // namespace ops
} // namespace draken
