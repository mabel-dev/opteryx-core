// Puffin file reader (docs/ICEBERG_V3_DELETION_VECTORS_DESIGN.md §4.1; the format is
// Iceberg's format/puffin-spec.md, version 1).
//
// Pure C++, bytes in: the caller fetches the ranges, this parses them.
#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <utility>
#include <vector>

#include "compression/stream_decompress.hpp"

namespace rugo::puffin {

using Properties = std::vector<std::pair<std::string, std::string>>;

struct BlobMetadata {
    std::string type;
    std::vector<int32_t> fields;
    int64_t snapshot_id = 0;
    int64_t sequence_number = 0;
    int64_t offset = 0;
    int64_t length = 0;
    std::string compression_codec;   // "" = not compressed
    Properties properties;
};

struct FileMetadata {
    std::vector<BlobMetadata> blobs;
    Properties properties;
};

// Parse the footer from `tail`, the last `size` bytes of a file of `file_size` bytes.
//
// Returns 0 when `out` was filled. When `tail` does not hold the whole footer, returns
// how many trailing bytes the caller must fetch (12 when `tail` is too short even to
// say how long the footer is). A malformed file throws std::runtime_error.
size_t read_footer(const uint8_t* tail, size_t size, int64_t file_size, FileMetadata& out);

// Decompress one blob's bytes. `codec` is BlobMetadata::compression_codec, not empty.
void decompress_blob(const uint8_t* data, size_t size, const std::string& codec,
                     rugo::compression::ByteBuffer& out);

}  // namespace rugo::puffin
