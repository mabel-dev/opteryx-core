#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <utility>
#include <vector>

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
//   - 8-byte-chunked FNV-style hash → ~3-5 ns per short URL-sized value.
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

  // 8-byte-chunked FNV-1a–style hash. The multiply only carries upward, so bytes 6-7 of
  // each chunk never reach the low bits that pick a slot: without the finalizer ids and
  // timestamps cluster (8-digit ids: 215 slots a lookup). string_intern_table_test.cpp.
  static inline uint64_t hash_bytes(const char* data, size_t len) {
    uint64_t h = 0xcbf29ce484222325ULL;
    size_t i = 0;
    while (i + 8 <= len) {
      uint64_t chunk;
      std::memcpy(&chunk, data + i, 8);
      h ^= chunk;
      h *= 0x100000001b3ULL;
      i += 8;
    }
    while (i < len) {
      h ^= static_cast<uint8_t>(data[i]);
      h *= 0x100000001b3ULL;
      ++i;
    }
    h ^= h >> 32;
    h *= 0xff51afd7ed558ccdULL;
    h ^= h >> 29;
    return h;
  }
};
