#pragma once
// tyran's pattern SET: up to 31 patterns compiled into ONE byte-DFA that says,
// in a single walk of a subject, which of them match the WHOLE subject.
//
// Built by tyran::compile_set (compile.cpp) from the same Thompson NFA and
// subset construction as the table tier (table_walk.h). The one difference is
// the accept: a table-tier state accepts or not, a set state carries a bitmask
// of the patterns whose accept states its NFA subset holds. The subset
// construction is identical, so a set has exactly as many states as the
// alternation `^(?:p0|p1|...)$` would.
//
// Every pattern is matched against the whole subject, with or without `^`/`$`.
// A walk stops at the first byte no pattern can take: its mask is 0.
//
// Used where a column is profiled for its content type (draken
// ops/pattern_profile.h). Runtime half: standard library only.
//
// Blob format (version 4, little-endian):
//   u8  version (=4)
//   u8  pattern_count (1..31)
//   u16 num_states (1..kMaxSetStates)
//   num_states * u32 accept masks (bit i = pattern i matches when the walk ends here)
//   num_states * 256 u16 transitions: the target state, or 0xFFFF (dead)
// Start state is state 0.

#include <cstddef>
#include <cstdint>
#include <cstring>

namespace tyran::set {

constexpr uint8_t kVersion = 4;
constexpr uint16_t kDead = 0xFFFFu;
// 31, not 32: a mask always fits a signed 32-bit integer, so consumers can
// store it (or pack two of them) in signed columns without overflow.
constexpr uint32_t kMaxPatterns = 31;
constexpr uint32_t kMaxSetStates = 1024;

struct SetProgram {
    const uint8_t* masks = nullptr; // num_states * 4 bytes, read with memcpy
    const uint8_t* table = nullptr; // num_states * 256 * 2 bytes, read with memcpy
    uint16_t num_states = 0;
    uint8_t pattern_count = 0;
};

// Parse the blob. Returns 1 on success, 0 if malformed.
inline int decode(const uint8_t* blob, size_t blob_len, SetProgram* p) {
    if (blob == nullptr || blob_len < 4) return 0;
    if (blob[0] != kVersion) return 0;
    const uint8_t pattern_count = blob[1];
    if (pattern_count == 0 || pattern_count > kMaxPatterns) return 0;
    const uint16_t num_states =
        static_cast<uint16_t>(blob[2]) | static_cast<uint16_t>(static_cast<uint16_t>(blob[3]) << 8);
    if (num_states == 0 || num_states > kMaxSetStates) return 0;
    const size_t masks_len = static_cast<size_t>(num_states) * 4;
    const size_t table_len = static_cast<size_t>(num_states) * 256 * 2;
    if (blob_len != 4 + masks_len + table_len) return 0;
    p->masks = blob + 4;
    p->table = blob + 4 + masks_len;
    p->num_states = num_states;
    p->pattern_count = pattern_count;
    // Every transition must land on a real state, or the walk would read past
    // the table: checked once here so match_mask needs no bounds test.
    for (size_t i = 0; i < static_cast<size_t>(num_states) * 256; ++i) {
        uint16_t t;
        std::memcpy(&t, p->table + i * 2, 2);
        if (t != kDead && t >= num_states) return 0;
    }
    return 1;
}

// The mask of patterns that match the whole of `subject`.
inline uint32_t match_mask(const SetProgram& p, const uint8_t* subject, size_t length) {
    uint32_t state = 0;
    for (size_t i = 0; i < length; ++i) {
        uint16_t next;
        std::memcpy(&next, p.table + (static_cast<size_t>(state) * 256 + subject[i]) * 2, 2);
        if (next == kDead) return 0;
        state = next;
    }
    uint32_t mask;
    std::memcpy(&mask, p.masks + static_cast<size_t>(state) * 4, 4);
    return mask;
}

} // namespace tyran::set
