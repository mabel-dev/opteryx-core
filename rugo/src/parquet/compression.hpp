#pragma once
#include <cstdint>
#include <memory>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "core/append_buffer.h"  // draken::AppendBuffer — decompression scratch

namespace rugo {
namespace compression {


enum class CompressionCodec {
    UNCOMPRESSED = 0,
    SNAPPY = 1,
    GZIP = 2,
    LZO = 3,
    BROTLI = 4,
    LZ4 = 5,      // legacy Hadoop-framed LZ4 (deprecated; unsupported — see compression.cpp)
    ZSTD = 6,
    LZ4_RAW = 7   // raw LZ4 block — what modern writers (Arrow/parquet-cpp) emit
};

// In-place variant: writes into caller-supplied buffer, resizing as needed.
// Reusing the same buffer across calls avoids repeated heap allocation.
void DecompressInto(
    const uint8_t* compressed_data,
    size_t compressed_size,
    size_t uncompressed_size,
    CompressionCodec codec,
    draken::AppendBuffer<uint8_t>& out_buf
);

// Decompress into caller-owned memory of exactly `uncompressed_size` bytes
// (the page header's figure). Used by the chunk cache's fill path, which
// decompresses each page straight into the cache entry's buffer.
void DecompressIntoRaw(
    const uint8_t* compressed_data,
    size_t compressed_size,
    size_t uncompressed_size,
    CompressionCodec codec,
    uint8_t* out
);

// Helper to convert parquet codec integers to our enum
CompressionCodec CodecFromInt(int32_t codec_int);

// Helper to get codec name for debugging
std::string CodecName(CompressionCodec codec);

}  // namespace compression
}  // namespace rugo