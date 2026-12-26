// Puffin `deletion-vector-v1` blobs (docs/ICEBERG_V3_DELETION_VECTORS_DESIGN.md §4).
//
// Pure C++, bytes in: no Python, no IO.
#pragma once

#include <cstddef>
#include <cstdint>
#include <vector>

namespace rugo::puffin {

// Decode an uncompressed deletion-vector-v1 blob into ascending row positions.
//
// `expected_cardinality` is what the caller was told the vector holds (the manifest
// entry's record_count). Anything that does not match the format exactly - length
// prefix, magic, CRC-32, container structure, cardinalities, trailing bytes - throws
// std::runtime_error naming the reason, as does a position >= 2^32 (the engine's
// ordinals are uint32). `out` is replaced; on a throw its contents are unspecified.
void read_deletion_vector(const uint8_t* blob, size_t size, int64_t expected_cardinality,
                          std::vector<uint32_t>& out);

}  // namespace rugo::puffin
