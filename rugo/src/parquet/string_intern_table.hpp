#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <utility>
#include <vector>

#include "ops/key_id128.h"

// ─── Open-addressed string intern table ──────────────────────────────────────
// Replaces std::unordered_map<std::string, int32_t> for the per-column-chunk
// unified dictionary on byte_array columns.  Designed for the parquet decode
// hot path: PLAIN-encoded data pages call intern() per row, millions of times
// for URL-shaped columns.  The std::unordered_map version dominates decode
// CPU because each call does a heap-alloc'd std::string key + node lookup.
//
// Wins:
//   - No per-call heap allocation: arena bytes are the canonical key storage;
//     slots reference into the arena by (offset, length).
//   - Open addressing with linear probing → one cache line per probe.
//   - Gryponyx (AES) hash: 16-byte lanes, no byte-at-a-time tail.
struct StringInternSlot {
  uint64_t hash;
  uint32_t arena_off;
  int32_t  len;        // -1 = empty slot
  int32_t  code;
};

struct StringInternTable {
  std::vector<StringInternSlot> slots;
  size_t mask = 0;     // capacity - 1; capacity is always a power of two
  size_t used = 0;
  const draken::ops::KeyId128Ctx ids;

  inline bool empty() const { return used == 0; }

  inline void clear() {
    slots.clear();
    mask = 0;
    used = 0;
  }

  inline void resize_to(size_t new_capacity) {
    std::vector<StringInternSlot> old = std::move(slots);
    slots.assign(new_capacity, StringInternSlot{0, 0, -1, 0});
    mask = new_capacity - 1;
    for (const auto& s : old) {
      if (s.len < 0) continue;
      size_t b = s.hash & mask;
      while (slots[b].len >= 0) b = (b + 1) & mask;
      slots[b] = s;
    }
  }

  // The low word of the bytes' Gryponyx id, the hash GROUP BY keys use (E39). Up to 12
  // bytes the slot is built in registers: storing it and loading it back stalls (x86, 2x).
  inline uint64_t hash_bytes(const char* data, size_t len) const {
    const uint8_t* p = reinterpret_cast<const uint8_t*>(data);
    if (len > STR_INLINE_MAX) {
      DrakenStringSlot slot;
      slot.ext.length = static_cast<uint32_t>(len);
      slot.ext.arena_offset = 0;
      return ids.string_id_ext(&slot, p).lo;
    }
    uint64_t lo = len, hi = 0;   // length, bytes 0-3 | bytes 4-11
    if (len >= 4) {
      lo |= load4(p) << 32;
      const size_t rest = len - 4;
      const uint64_t tail = load4(p + rest);
      hi = rest >= 4 ? (load4(p + 4) | tail << ((rest - 4) * 8)) : tail >> ((4 - rest) * 8);
    } else if (len > 0) {
      lo |= (uint64_t{p[0]} | uint64_t{p[len >> 1]} << (8 * (len >> 1)) |
             uint64_t{p[len - 1]} << (8 * (len - 1))) << 32;
    }
    return draken::aes::lo64(ids.gryp4(draken::aes::words(lo, hi)));
  }

  static inline uint64_t load4(const uint8_t* p) {
    uint32_t v;
    std::memcpy(&v, p, 4);
    return v;
  }
};
