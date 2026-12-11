#pragma once
// rugo/src/vortex/envelope.hpp — a Vortex file's metadata: the EOF marker, postscript,
// footer registries, root dtype and layout tree, and the array tree at the head of a
// flat segment (docs/VORTEX_FORMAT_PROPOSAL.md §2.1-§2.5). Pure C++, no Python, no
// decoding of column data.
//
// Schemas: vortex-data/vortex tag 0.97.0 — vortex-file/flatbuffers/vortex-file/footer.fbs,
// vortex-layout/flatbuffers/vortex-layout/layout.fbs,
// vortex-array/flatbuffers/vortex-array/array.fbs, vortex-array/flatbuffers/vortex-dtype/dtype.fbs.
//
// Everything here throws std::runtime_error naming what is wrong; nothing is skipped.

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace rugo::vortex {

// dtype.fbs `union Type`: the ordinals are the file's.
enum class DTypeKind : uint8_t {
    Null = 1, Bool = 2, Primitive = 3, Decimal = 4, Utf8 = 5, Binary = 6, Struct = 7,
    List = 8, Extension = 9, FixedSizeList = 10, Variant = 11, Union = 12, Map = 13,
    FixedSizeBinary = 14,
};

// dtype.fbs `enum PType`.
enum class PType : uint8_t { U8, U16, U32, U64, I8, I16, I32, I64, F16, F32, F64 };

struct DType {
    DTypeKind kind = DTypeKind::Null;
    bool nullable = false;          // Null is always nullable; an Extension takes its storage's
    PType ptype = PType::U8;        // Primitive
    uint8_t precision = 0;          // Decimal
    int8_t scale = 0;               // Decimal
    uint32_t size = 0;              // FixedSizeList / FixedSizeBinary
    std::string ext_id;             // Extension
    std::string ext_metadata;       // Extension: opaque bytes
    std::vector<std::string> names; // Struct / Union: one per child
    // Struct / Union: the fields. List / FixedSizeList: the element. Extension: the
    // storage dtype. Map: key then value.
    std::vector<DType> children;
};

// A byte range of the file (footer.fbs `SegmentSpec`).
struct SegmentSpec {
    uint64_t offset = 0;
    uint32_t length = 0;
    uint8_t alignment_exponent = 0;
};

struct Layout {
    uint16_t encoding = 0;           // index into FileTail::layout_specs
    uint64_t row_count = 0;
    std::string metadata;            // opaque to this layer
    std::vector<Layout> children;
    std::vector<uint32_t> segments;  // indexes into FileTail::segments
};

// The file's tail, parsed from the last `tail_len` bytes of a `file_size` byte file. One
// read of 64 KiB always covers the EOF marker and the postscript; the dtype, layout and
// footer segments usually sit just before it. A segment outside the bytes given is an
// error that names the offset the caller must read from.
// One top-level field's file statistics (footer.fbs FileStatistics.field_stats, array.fbs
// ArrayStats). min and max are protobuf ScalarValues, empty when not recorded; a bound is usable
// as the true min or max only when it is exact.
struct FieldStats {
    std::string min, max;
    bool min_exact = false, max_exact = false;
    bool has_null_count = false;
    uint64_t null_count = 0;
};

// The offset a tail read must start at for FileTail to parse it: the earliest of the postscript
// and the segments it names. `tail` is the last `tail_len` bytes of the file and must hold the
// EOF marker (kTailRead always does). Throws on a tail that is not a Vortex file's.
constexpr size_t kTailRead = 64 * 1024;
uint64_t tail_read_start(const uint8_t* tail, size_t tail_len, uint64_t file_size);

class FileTail {
public:
    FileTail(const uint8_t* tail, size_t tail_len, uint64_t file_size);

    uint16_t version = 0;
    DType dtype;
    Layout layout;
    std::vector<std::string> array_specs;   // every id the WRITER registered, used or not
    std::vector<std::string> layout_specs;
    std::vector<SegmentSpec> segments;
    std::vector<FieldStats> field_stats;    // one per top-level field; empty: no statistics segment

    uint64_t row_count() const { return layout.row_count; }
};

struct ArrayNode {
    uint16_t encoding = 0;           // index into FileTail::array_specs
    std::string metadata;            // opaque to this layer
    std::vector<ArrayNode> children;
    std::vector<uint16_t> buffers;   // indexes into FlatArray::buffers
};

// One data buffer of a flat segment (array.fbs `Buffer`), located within the segment.
struct BufferSpec {
    uint64_t offset = 0;             // from the start of the segment, after its padding
    uint32_t length = 0;
    uint8_t alignment_exponent = 0;
    uint8_t compression = 0;         // 0 None, 1 LZ4
};

struct FlatArray {
    ArrayNode root;
    std::vector<BufferSpec> buffers;
};

// The array tree and buffer table of one flat segment: the buffers come first, then the
// `Array` flatbuffer, then its length as a little-endian u32 (vortex-array/src/serde.rs).
// `array_spec_count` bounds every node's encoding index.
FlatArray parse_flat_segment(const uint8_t* segment, size_t length, size_t array_spec_count);

}  // namespace rugo::vortex
