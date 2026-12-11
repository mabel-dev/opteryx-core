// rugo/src/vortex/envelope.cpp — see envelope.hpp.

#include "envelope.hpp"

#include "flatbuf.hpp"

#include <cstring>

namespace rugo::vortex {

namespace {

constexpr size_t kEofSize = 8;      // u16 version, u16 postscript length, "VTXF"
constexpr uint16_t kVersion = 1;
constexpr int kMaxDepth = 64;       // dtype / layout / array nesting; deeper is refused
constexpr char kMagic[4] = {'V', 'T', 'X', 'F'};

// Two offsets may point at one table, so a small message can describe a tree of
// unbounded size. A real tree has one table per node and a table is at least 4 bytes.
struct NodeBudget {
    size_t left;
    explicit NodeBudget(const FbBuf& buf) : left(buf.n / 4 + 1) {}
    void take() {
        if (left == 0) fail("a metadata tree has more nodes than its message can hold");
        --left;
    }
};

DType parse_dtype(const FbTable& t, NodeBudget& budget, int depth) {
    if (depth > kMaxDepth) fail("the dtype is nested deeper than " + std::to_string(kMaxDepth) + " levels");
    budget.take();
    // table DType { type: Type } — a union is two slots: the member's ordinal, then its table.
    const uint8_t kind = t.scalar<uint8_t>(0, 0);
    const FbTable m = t.table(1);
    if (kind < 1 || kind > 14 || !m.present()) fail("a dtype has no type (union ordinal " + std::to_string(kind) + ")");
    DType d;
    d.kind = static_cast<DTypeKind>(kind);
    auto child = [&](unsigned slot) {
        const FbTable c = m.table(slot);
        if (!c.present()) fail("a nested dtype is missing its child dtype");
        d.children.push_back(parse_dtype(c, budget, depth + 1));
    };
    auto children = [&](unsigned names_slot, unsigned dtypes_slot) {
        const FbVec names = m.vec(names_slot, 4);
        const FbVec dtypes = m.vec(dtypes_slot, 4);
        if (names.count != dtypes.count) fail("a struct dtype has " + std::to_string(names.count) + " names for " + std::to_string(dtypes.count) + " fields");
        for (uint32_t i = 0; i < names.count; ++i) {
            d.names.emplace_back(m.string_at(names, i));
            d.children.push_back(parse_dtype(m.table_at(dtypes, i), budget, depth + 1));
        }
    };
    switch (d.kind) {
        case DTypeKind::Null:
            d.nullable = true;
            break;
        case DTypeKind::Bool:
        case DTypeKind::Utf8:
        case DTypeKind::Binary:
        case DTypeKind::Variant:
            d.nullable = m.scalar<uint8_t>(0, 0) != 0;
            break;
        case DTypeKind::Primitive: {
            const uint8_t p = m.scalar<uint8_t>(0, 0);
            if (p > static_cast<uint8_t>(PType::F64)) fail("a primitive dtype has unknown ptype " + std::to_string(p));
            d.ptype = static_cast<PType>(p);
            d.nullable = m.scalar<uint8_t>(1, 0) != 0;
            break;
        }
        case DTypeKind::Decimal:
            d.precision = m.scalar<uint8_t>(0, 0);
            d.scale = m.scalar<int8_t>(1, 0);
            d.nullable = m.scalar<uint8_t>(2, 0) != 0;
            break;
        case DTypeKind::FixedSizeBinary:
            d.size = m.scalar<uint32_t>(0, 0);
            d.nullable = m.scalar<uint8_t>(1, 0) != 0;
            break;
        case DTypeKind::Struct:
            children(0, 1);
            d.nullable = m.scalar<uint8_t>(2, 0) != 0;
            break;
        case DTypeKind::List:
            child(0);
            d.nullable = m.scalar<uint8_t>(1, 0) != 0;
            break;
        case DTypeKind::FixedSizeList:
            child(0);
            d.size = m.scalar<uint32_t>(1, 0);
            d.nullable = m.scalar<uint8_t>(2, 0) != 0;
            break;
        case DTypeKind::Extension:
            d.ext_id = std::string(m.bytes(0));
            child(1);
            d.ext_metadata = std::string(m.bytes(2));
            d.nullable = d.children[0].nullable;
            break;
        case DTypeKind::Union:
            children(0, 1);
            d.nullable = m.scalar<uint8_t>(3, 0) != 0;
            break;
        case DTypeKind::Map:
            child(0);
            child(1);
            d.nullable = m.scalar<uint8_t>(3, 0) != 0;
            break;
    }
    return d;
}

Layout parse_layout(const FbTable& t, size_t layout_specs, size_t segment_specs, NodeBudget& budget, int depth) {
    if (depth > kMaxDepth) fail("the layout tree is nested deeper than " + std::to_string(kMaxDepth) + " levels");
    budget.take();
    Layout l;
    l.encoding = t.scalar<uint16_t>(0, 0);
    if (l.encoding >= layout_specs) fail("a layout names layout spec " + std::to_string(l.encoding) + " of " + std::to_string(layout_specs));
    l.row_count = t.scalar<uint64_t>(1, 0);
    l.metadata = std::string(t.bytes(2));
    const FbVec kids = t.vec(3, 4);
    l.children.reserve(kids.count);
    for (uint32_t i = 0; i < kids.count; ++i)
        l.children.push_back(parse_layout(t.table_at(kids, i), layout_specs, segment_specs, budget, depth + 1));
    const FbVec segs = t.vec(4, 4);
    l.segments.reserve(segs.count);
    for (uint32_t i = 0; i < segs.count; ++i) {
        const uint32_t s = t.buf().load<uint32_t>(segs.at + 4u * i);
        if (s >= segment_specs) fail("a layout names segment " + std::to_string(s) + " of " + std::to_string(segment_specs));
        l.segments.push_back(s);
    }
    return l;
}

ArrayNode parse_array_node(const FbTable& t, size_t array_specs, size_t buffer_count, NodeBudget& budget, int depth) {
    if (depth > kMaxDepth) fail("an array tree is nested deeper than " + std::to_string(kMaxDepth) + " levels");
    budget.take();
    ArrayNode a;
    a.encoding = t.scalar<uint16_t>(0, 0);
    if (a.encoding >= array_specs) fail("an array names array spec " + std::to_string(a.encoding) + " of " + std::to_string(array_specs));
    a.metadata = std::string(t.bytes(1));
    const FbVec kids = t.vec(2, 4);
    a.children.reserve(kids.count);
    for (uint32_t i = 0; i < kids.count; ++i)
        a.children.push_back(parse_array_node(t.table_at(kids, i), array_specs, buffer_count, budget, depth + 1));
    const FbVec bufs = t.vec(3, 2);
    a.buffers.reserve(bufs.count);
    for (uint32_t i = 0; i < bufs.count; ++i) {
        const uint16_t b = t.buf().load<uint16_t>(bufs.at + 2u * i);
        if (b >= buffer_count) fail("an array names buffer " + std::to_string(b) + " of " + std::to_string(buffer_count));
        a.buffers.push_back(b);
    }
    return a;
}

std::vector<std::string> parse_specs(const FbTable& footer, unsigned slot) {
    const FbVec v = footer.vec(slot, 4);
    std::vector<std::string> ids;
    ids.reserve(v.count);
    for (uint32_t i = 0; i < v.count; ++i) {
        const FbTable spec = footer.table_at(v, i);
        if (!spec.has(0)) fail("a footer spec has no id");
        ids.emplace_back(spec.bytes(0));
    }
    return ids;
}

}  // namespace

uint64_t tail_read_start(const uint8_t* tail, size_t tail_len, uint64_t file_size) {
    if (tail_len > file_size) fail("the tail read is longer than the file");
    if (tail_len < kEofSize) fail("the file is too short to be a Vortex file (" + std::to_string(file_size) + " bytes)");
    const uint8_t* eof = tail + tail_len - kEofSize;
    if (std::memcmp(eof + 4, kMagic, 4) != 0) fail("not a Vortex file: the last four bytes are not 'VTXF'");
    uint16_t postscript_len;
    std::memcpy(&postscript_len, eof + 2, 2);
    if (file_size < kEofSize + postscript_len) fail("the postscript is longer than the file");
    uint64_t start = file_size - kEofSize - postscript_len;
    if (postscript_len > tail_len - kEofSize) return start;   // read the postscript first
    const FbTable postscript = FbTable::root(FbBuf{eof - postscript_len, postscript_len});
    for (unsigned slot = 0; slot <= 3; ++slot) {
        const FbTable s = postscript.table(slot);
        if (!s.present()) continue;
        const uint64_t offset = s.scalar<uint64_t>(0, 0);
        if (offset > file_size) fail("a postscript segment lies outside the file");
        start = std::min(start, offset);
    }
    return start;
}

FileTail::FileTail(const uint8_t* tail, size_t tail_len, uint64_t file_size) {
    if (tail_len > file_size) fail("the tail read is longer than the file");
    if (tail_len < kEofSize) fail("the file is too short to be a Vortex file (" + std::to_string(file_size) + " bytes)");
    const uint8_t* eof = tail + tail_len - kEofSize;
    if (std::memcmp(eof + 4, kMagic, 4) != 0) fail("not a Vortex file: the last four bytes are not 'VTXF'");
    if (tail_len == file_size && (file_size < kEofSize + 4 || std::memcmp(tail, kMagic, 4) != 0))
        fail("not a Vortex file: the first four bytes are not 'VTXF'");
    uint16_t postscript_len;
    std::memcpy(&version, eof, 2);
    std::memcpy(&postscript_len, eof + 2, 2);
    if (version != kVersion) fail("file format version " + std::to_string(version) + " is not supported (this reader reads version 1)");
    if (postscript_len > tail_len - kEofSize) fail("the postscript (" + std::to_string(postscript_len) + " bytes) is longer than the tail read");

    const uint64_t tail_start = file_size - tail_len;
    const FbTable postscript = FbTable::root(FbBuf{eof - postscript_len, postscript_len});

    // A postscript segment as a message. Its compression and encryption are declared
    // inline; this reader reads neither, and says so.
    auto segment = [&](unsigned slot, const char* name) -> FbBuf {
        const FbTable s = postscript.table(slot);
        if (!s.present()) fail(std::string("the postscript has no ") + name + " segment");
        const uint64_t offset = s.scalar<uint64_t>(0, 0);
        const uint32_t length = s.scalar<uint32_t>(1, 0);
        if (s.table(3).scalar<uint8_t>(0, 0) != 0) fail(std::string("the ") + name + " segment is compressed, which this reader does not read");
        if (s.has(4)) fail(std::string("the ") + name + " segment is encrypted, which this reader does not read");
        if (offset > file_size || file_size - offset < length) fail(std::string("the ") + name + " segment lies outside the file");
        if (offset < tail_start)
            fail(std::string("the tail read is too short: the ") + name + " segment starts at byte " + std::to_string(offset) + " and the read starts at byte " + std::to_string(tail_start));
        return FbBuf{tail + (offset - tail_start), length};
    };

    const FbBuf footer_buf = segment(3, "footer");
    const FbTable footer = FbTable::root(footer_buf);
    array_specs = parse_specs(footer, 0);
    layout_specs = parse_specs(footer, 1);
    const FbVec segs = footer.vec(2, 16);
    segments.reserve(segs.count);
    for (uint32_t i = 0; i < segs.count; ++i) {
        const size_t at = segs.at + 16u * i;
        SegmentSpec s;
        s.offset = footer_buf.load<uint64_t>(at);
        s.length = footer_buf.load<uint32_t>(at + 8);
        s.alignment_exponent = footer_buf.load<uint8_t>(at + 12);
        // Reserved by the format and unused in version 1: a set value is a file this reader
        // would misread.
        if (footer_buf.load<uint8_t>(at + 13) != 0 || footer_buf.load<uint16_t>(at + 14) != 0)
            fail("segment " + std::to_string(i) + " sets a reserved compression or encryption field");
        if (s.offset > file_size || file_size - s.offset < s.length) fail("segment " + std::to_string(i) + " lies outside the file");
        segments.push_back(s);
    }

    // The writer may leave the dtype out (`exclude_dtype`); then the reader must be given
    // one, and nothing gives this reader one.
    if (!postscript.table(0).present()) fail("the file was written without its dtype, which this reader does not read");
    const FbBuf dtype_buf = segment(0, "dtype");
    NodeBudget dtype_budget(dtype_buf);
    dtype = parse_dtype(FbTable::root(dtype_buf), dtype_budget, 0);

    const FbBuf layout_buf = segment(1, "layout");
    NodeBudget layout_budget(layout_buf);
    layout = parse_layout(FbTable::root(layout_buf), layout_specs.size(), segments.size(), layout_budget, 0);

    // FileStatistics: field_stats, one ArrayStats {0 min, 1 min_precision, 2 max, 3 max_precision,
    // ..., 8 null_count} per top-level field (the reference reader requires exactly one each). The
    // aggregate fields after it are a newer writer's and are not read.
    if (postscript.table(2).present()) {
        const FbTable stats = FbTable::root(segment(2, "statistics"));
        const FbVec fields = stats.vec(0, 4);
        if (fields.count != dtype.names.size())
            fail("the file statistics describe " + std::to_string(fields.count) + " fields of " + std::to_string(dtype.names.size()));
        field_stats.resize(fields.count);
        for (uint32_t i = 0; i < fields.count; ++i) {
            const FbTable a = stats.table_at(fields, i);
            FieldStats& f = field_stats[i];
            if (a.has(0)) f.min = std::string(a.bytes(0));
            if (a.has(2)) f.max = std::string(a.bytes(2));
            f.min_exact = a.scalar<uint8_t>(1, 0) == 1;
            f.max_exact = a.scalar<uint8_t>(3, 0) == 1;
            f.has_null_count = a.has(8);
            f.null_count = a.scalar<uint64_t>(8, 0);
        }
    }
}

FlatArray parse_flat_segment(const uint8_t* segment, size_t length, size_t array_spec_count) {
    if (length < 4) fail("a flat segment is too short to hold its array message");
    uint32_t fb_len;
    std::memcpy(&fb_len, segment + length - 4, 4);
    if (fb_len > length - 4) fail("a flat segment's array message is longer than the segment");
    const size_t fb_start = length - 4 - fb_len;
    const FbBuf buf{segment + fb_start, fb_len};
    const FbTable array = FbTable::root(buf);

    FlatArray out;
    const FbVec bufs = array.vec(1, 8);
    out.buffers.reserve(bufs.count);
    uint64_t pos = 0;
    for (uint32_t i = 0; i < bufs.count; ++i) {
        const size_t at = bufs.at + 8u * i;
        BufferSpec b;
        pos += buf.load<uint16_t>(at);   // padding written before the buffer
        b.offset = pos;
        b.alignment_exponent = buf.load<uint8_t>(at + 2);
        b.compression = buf.load<uint8_t>(at + 3);
        b.length = buf.load<uint32_t>(at + 4);
        pos += b.length;
        if (pos > fb_start) fail("buffer " + std::to_string(i) + " of a flat segment runs into its array message");
        if (b.compression > 1) fail("buffer " + std::to_string(i) + " of a flat segment uses unknown compression " + std::to_string(b.compression));
        out.buffers.push_back(b);
    }
    const FbTable root = array.table(0);
    if (!root.present()) fail("a flat segment's array message has no root array");
    NodeBudget budget(buf);
    out.root = parse_array_node(root, array_spec_count, out.buffers.size(), budget, 0);
    return out;
}

}  // namespace rugo::vortex
