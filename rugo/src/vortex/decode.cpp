// rugo/src/vortex/decode.cpp — see decode.hpp.
//
// Formats read from vortex-data/vortex tag 0.97.0: vortex-array/src/arrays/{primitive,constant,
// bool,extension,masked,dict,varbin,varbinview}/vtable/plugin.rs,
// encodings/fastlanes/src/{bitpacking,for_}/plugin/v1.rs, encodings/{sequence,zigzag}/src/array/
// plugin.rs, encodings/alp/src/{alp,alp_rd}/array/plugin.rs, encodings/fsst/src/array/plugin.rs,
// encodings/onpair/src/{array/plugin.rs,canonical.rs}, encodings/sparse/src/plugin.rs,
// vortex-layout/src/layouts/dict/plugin.rs, vortex-array/src/patches.rs; and from the crates
// they call: FastLanes 0.8.3 (spiraldb/fastlanes), alp 0.0.6 (spiraldb/alp src/alp/mod.rs,
// src/alp_rd/mod.rs), fsst-rs (spiraldb/fsst src/lib.rs, ESCAPE_CODE), onpair 0.4.1
// (spiraldb/onpair src/core/dictionary/compact.rs, src/decoding/mod.rs).
//
// Every array node is decoded for a row range [b, e) of its own rows, straight into the
// caller's output at a row position: a parent (FoR, zigzag, ALP) decodes its child in place and
// then transforms those rows. The parent supplies each child's dtype and length, as the
// format does: an array node stores neither. Strings go to Draken string slots and an arena.

#include "decode.hpp"
#include "../_fsst.hpp"

#include <algorithm>
#include <array>
#include <cstring>
#include <memory>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "core/alloc.h"
#include "core/append_buffer.h"
#include "core/string_slot.h"
#include "base64/_base64.h"         // mabel bintob64: binary in JSON text is quoted base64
#include "interop/value_format.hpp" // the JSON value rendering Parquet's, Avro's and ORC's structs use
#include "ops/float_ops.h"          // fp_canon: the same -0.0 / NaN canon as the scan
#include "fastlanes.hpp"
#include "flatbuf.hpp"
#include "proto.hpp"

namespace rugo::vortex {

namespace {

enum class Enc : uint8_t {
    Unknown, Primitive, Constant, Bool, Ext, Masked, Sequence, ZigZag, For, BitPacked,
    Alp, AlpRd, Dict, Sparse, RunEnd, DateTimeParts, VarBinView, VarBin, Fsst, OnPair,
    Decimal, DecimalByteParts, List, FixedSizeList, ListView, Struct,
};

Enc enc_of(const std::string& id) {
    if (id == "vortex.primitive") return Enc::Primitive;
    if (id == "vortex.constant") return Enc::Constant;
    if (id == "vortex.bool") return Enc::Bool;
    if (id == "vortex.ext") return Enc::Ext;
    if (id == "vortex.masked") return Enc::Masked;
    if (id == "vortex.sequence") return Enc::Sequence;
    if (id == "vortex.zigzag") return Enc::ZigZag;
    if (id == "fastlanes.for") return Enc::For;
    if (id == "fastlanes.bitpacked") return Enc::BitPacked;
    if (id == "vortex.alp") return Enc::Alp;
    if (id == "vortex.alprd") return Enc::AlpRd;
    if (id == "vortex.dict") return Enc::Dict;
    if (id == "vortex.sparse") return Enc::Sparse;
    if (id == "vortex.runend") return Enc::RunEnd;
    if (id == "vortex.datetimeparts") return Enc::DateTimeParts;
    if (id == "vortex.varbinview") return Enc::VarBinView;
    if (id == "vortex.varbin") return Enc::VarBin;
    if (id == "vortex.fsst") return Enc::Fsst;
    if (id == "vortex.onpair") return Enc::OnPair;
    if (id == "vortex.decimal") return Enc::Decimal;
    if (id == "vortex.decimal_byte_parts") return Enc::DecimalByteParts;
    if (id == "vortex.list") return Enc::List;
    if (id == "vortex.fixed_size_list") return Enc::FixedSizeList;
    if (id == "vortex.listview") return Enc::ListView;
    if (id == "vortex.struct") return Enc::Struct;
    return Enc::Unknown;
}

size_t ptype_width(PType p) {
    switch (p) {
        case PType::U8: case PType::I8: return 1;
        case PType::U16: case PType::I16: case PType::F16: return 2;
        case PType::U32: case PType::I32: case PType::F32: return 4;
        case PType::U64: case PType::I64: case PType::F64: return 8;
    }
    fail("unknown ptype");
}
// Bytes per decoded value of a fixed-width dtype: a decimal decodes to its __int128 unscaled
// value (DECIMAL128), or an int64 when its precision is at most 18 (DECIMAL).
size_t value_width(const DType& d) {
    if (d.kind == DTypeKind::Extension) return value_width(d.children[0]);
    if (d.kind == DTypeKind::Decimal) return d.precision <= 18 ? 8 : 16;
    return ptype_width(d.ptype);
}

bool ptype_is_int(PType p) { return p <= PType::I64; }
bool ptype_is_signed(PType p) { return p >= PType::I8 && p <= PType::I64; }

const char* ptype_name(PType p) {
    static const char* names[] = {"u8", "u16", "u32", "u64", "i8", "i16", "i32", "i64", "f16", "f32", "f64"};
    return names[static_cast<uint8_t>(p)];
}

PType proto_ptype(uint64_t v, const char* what) {
    if (v > static_cast<uint64_t>(PType::F64)) fail(std::string("unknown ptype ") + std::to_string(v) + " in " + what);
    return static_cast<PType>(v);
}

DType primitive(PType p, bool nullable) {
    DType d;
    d.kind = DTypeKind::Primitive;
    d.ptype = p;
    d.nullable = nullable;
    return d;
}

bool is_string(const DType& d) { return d.kind == DTypeKind::Utf8 || d.kind == DTypeKind::Binary; }
// A struct, or a list holding structs at any depth: read as JSON text, one value per row.
bool is_json(const DType& d) {
    if (d.kind == DTypeKind::Struct) return true;
    if (d.kind == DTypeKind::List || d.kind == DTypeKind::FixedSizeList) return is_json(d.children[0]);
    return false;
}

// ── bits ────────────────────────────────────────────────────────────────────

inline bool get_bit(const uint8_t* b, uint64_t i) { return (b[i >> 3] >> (i & 7)) & 1; }
inline void put_bit(uint8_t* b, uint64_t i, bool v) {
    const uint8_t m = static_cast<uint8_t>(1u << (i & 7));
    b[i >> 3] = v ? static_cast<uint8_t>(b[i >> 3] | m) : static_cast<uint8_t>(b[i >> 3] & ~m);
}

void copy_bits(const uint8_t* src, uint64_t s, uint8_t* dst, uint64_t d, uint64_t n) {
    if ((s & 7) == (d & 7)) {
        for (; n && (d & 7); --n) put_bit(dst, d++, get_bit(src, s++));
        std::memcpy(dst + (d >> 3), src + (s >> 3), n >> 3);
        d += n & ~uint64_t(7);
        s += n & ~uint64_t(7);
        n &= 7;
    }
    // shortcut: runs whose bit phases differ copy one bit at a time; the reference writer's
    // chunks and our ranges start on 8-row multiples, so this is the head and tail of a
    // bool array's offset. Vectorise if a profile shows it.
    for (; n; --n) put_bit(dst, d++, get_bit(src, s++));
}

void fill_bits(uint8_t* dst, uint64_t d, uint64_t n, bool v) {
    for (; n && (d & 7); --n) put_bit(dst, d++, v);
    std::memset(dst + (d >> 3), v ? 0xFF : 0x00, n >> 3);
    d += n & ~uint64_t(7);
    for (n &= 7; n; --n) put_bit(dst, d++, v);
}

// ── outputs ─────────────────────────────────────────────────────────────────

// Rows of a string column: one Draken slot per row, long payloads appended to the arena.
struct StrSink {
    DrakenStringSlot* slots;
    draken::AppendBuffer<uint8_t>* arena;

    void put(uint64_t row, const uint8_t* p, uint64_t len) {
        if (len == 0) {
            slots[row] = DrakenStringSlot{};
            return;
        }
        if (len > UINT32_MAX) fail("a string longer than 4 GiB");
        if (len <= STR_INLINE_MAX) {
            str_init_inline(&slots[row], p, static_cast<uint32_t>(len));
            return;
        }
        const size_t off = arena->size();
        if (off + len > UINT32_MAX) fail("a batch's string bytes exceed 4 GiB");
        arena->append(p, static_cast<size_t>(len));
        draken_build_string_slot(&slots[row], p, static_cast<uint32_t>(len), static_cast<uint32_t>(off));
    }

    // Slots for rows already written back to back in the arena from byte `start`: row i has
    // lengths[i] bytes. A short row's bytes stay in the arena unused; its slot holds them inline.
    void slots_for_run(uint64_t pos, size_t start, const std::vector<uint64_t>& lengths) {
        const uint8_t* base = arena->data();
        size_t off = start;
        for (uint64_t i = 0; i < lengths.size(); ++i) {
            const uint64_t n = lengths[i];
            if (n == 0) slots[pos + i] = DrakenStringSlot{};
            else if (n <= STR_INLINE_MAX) str_init_inline(&slots[pos + i], base + off, static_cast<uint32_t>(n));
            else draken_build_string_slot(&slots[pos + i], base + off, static_cast<uint32_t>(n), static_cast<uint32_t>(off));
            off += n;
        }
    }
};

struct ListLevel;

// Where decoded rows go. A fixed-width column writes `values` (bits when the dtype is Bool); a
// string column writes `str`; a list column appends to `list`. `valid` holds validity bits
// (1 = valid), preset to all-ones, or is NULL to discard validity.
struct Out {
    uint8_t* values;
    uint8_t* valid;
    StrSink* str;
    ListLevel* list = nullptr;
};

// One level of a list column, rows appended in order: its offsets (row i's elements are
// [offsets[i], offsets[i + 1])), its elements' validity, and the elements themselves - fixed-width
// values (bits for Bool), string slots and arena, or (a list of lists) the next level, whose
// rows are these elements.
struct ListLevel {
    const DType* element;
    std::vector<int32_t> offsets{0};
    std::vector<uint8_t> element_valid;   // bits, preset to all-ones
    std::vector<uint8_t> values;
    std::vector<DrakenStringSlot> slots;
    draken::AppendBuffer<uint8_t> arena;
    std::unique_ptr<ListLevel> child;

    explicit ListLevel(const DType& e) : element(&e) {
        if (e.kind == DTypeKind::List || e.kind == DTypeKind::FixedSizeList) child = std::make_unique<ListLevel>(e.children[0]);
    }
    uint64_t rows() const { return offsets.size() - 1; }
    uint64_t elements() const { return static_cast<uint64_t>(offsets.back()); }
};

// A whole array decoded into memory this reader owns: dictionary values, patch values, and
// the integer children (codes, offsets) other encodings index by.
class Temp {
public:
    Temp(const DType& dtype, uint64_t n, bool track_valid) : n_(n) {
        if (is_string(dtype) || is_json(dtype)) {
            slots_.assign(n, DrakenStringSlot{});
            sink_ = StrSink{slots_.data(), &arena_};
        } else {
            const DType& phys = dtype.kind == DTypeKind::Extension ? dtype.children[0] : dtype;
            values_.assign(phys.kind == DTypeKind::Bool ? (n + 7) / 8 : n * value_width(phys), 0);
        }
        if (track_valid) valid_.assign((n + 7) / 8, 0xFF);
    }
    Temp(const Temp&) = delete;
    Temp& operator=(const Temp&) = delete;

    Out out() { return Out{values_.data(), valid_.empty() ? nullptr : valid_.data(), slots_.empty() ? nullptr : &sink_}; }
    const uint8_t* values() const { return values_.data(); }
    const uint8_t* valid_bits() const { return valid_.empty() ? nullptr : valid_.data(); }
    bool valid(uint64_t i) const { return valid_.empty() || get_bit(valid_.data(), i); }
    const DrakenStringSlot* slots() const { return slots_.data(); }
    const uint8_t* arena() const { return arena_.data(); }
    std::string_view string(uint64_t i) const {
        const DrakenStringSlot& s = slots_[i];
        return std::string_view(reinterpret_cast<const char*>(str_data(&s, arena_.data())), str_length(&s));
    }
    uint64_t size() const { return n_; }

private:
    uint64_t n_;
    std::vector<uint8_t> values_;
    std::vector<uint8_t> valid_;
    std::vector<DrakenStringSlot> slots_;
    draken::AppendBuffer<uint8_t> arena_;
    StrSink sink_{nullptr, nullptr};
};

// The first n integers of a decoded integer array, widened; refused when one is negative.
template <typename T>
void widen_into(const uint8_t* src, uint64_t n, uint64_t* dst, const char* what) {
    const T* s = reinterpret_cast<const T*>(src);
    if constexpr (std::is_signed_v<T>) {
        T low = 0;
        for (uint64_t i = 0; i < n; ++i) { dst[i] = static_cast<uint64_t>(s[i]); low = std::min(low, s[i]); }
        if (low < 0) fail(std::string(what) + " hold a negative value");
    } else {
        for (uint64_t i = 0; i < n; ++i) dst[i] = s[i];
    }
}

std::vector<uint64_t> widen(const Temp& t, PType p, uint64_t n, const char* what) {
    std::vector<uint64_t> v(n);
    switch (p) {
        case PType::U8: widen_into<uint8_t>(t.values(), n, v.data(), what); break;
        case PType::U16: widen_into<uint16_t>(t.values(), n, v.data(), what); break;
        case PType::U32: widen_into<uint32_t>(t.values(), n, v.data(), what); break;
        case PType::U64: widen_into<uint64_t>(t.values(), n, v.data(), what); break;
        case PType::I8: widen_into<int8_t>(t.values(), n, v.data(), what); break;
        case PType::I16: widen_into<int16_t>(t.values(), n, v.data(), what); break;
        case PType::I32: widen_into<int32_t>(t.values(), n, v.data(), what); break;
        case PType::I64: widen_into<int64_t>(t.values(), n, v.data(), what); break;
        default: fail(std::string(what) + " are not integers");
    }
    return v;
}

// Integer i of a decoded integer array, widened; refused when negative.
uint64_t uint_at(const Temp& t, PType p, uint64_t i, const char* what) {
    const uint8_t* v = t.values();
    switch (p) {
        case PType::U8: return v[i];
        case PType::U16: { uint16_t x; std::memcpy(&x, v + 2 * i, 2); return x; }
        case PType::U32: { uint32_t x; std::memcpy(&x, v + 4 * i, 4); return x; }
        case PType::U64: { uint64_t x; std::memcpy(&x, v + 8 * i, 8); return x; }
        case PType::I8: { int8_t x; std::memcpy(&x, v + i, 1); if (x < 0) break; return static_cast<uint64_t>(x); }
        case PType::I16: { int16_t x; std::memcpy(&x, v + 2 * i, 2); if (x < 0) break; return static_cast<uint64_t>(x); }
        case PType::I32: { int32_t x; std::memcpy(&x, v + 4 * i, 4); if (x < 0) break; return static_cast<uint64_t>(x); }
        case PType::I64: { int64_t x; std::memcpy(&x, v + 8 * i, 8); if (x < 0) break; return static_cast<uint64_t>(x); }
        default: fail(std::string(what) + " are not integers");
    }
    fail(std::string(what) + " hold a negative value");
}

// ── nodes ───────────────────────────────────────────────────────────────────

struct Ctx {
    const FileTail& tail;
    const std::vector<Enc>& encs;
    const uint8_t* segment;
    const FlatArray& flat;
};

const DType& bool_dtype() {
    static const DType d = [] { DType t; t.kind = DTypeKind::Bool; return t; }();
    return d;
}

std::string_view node_buffer(const Ctx& c, const ArrayNode& node, size_t i) {
    if (i >= node.buffers.size()) fail("an array has too few buffers");
    const BufferSpec& b = c.flat.buffers[node.buffers[i]];
    if (b.compression != 0) fail("LZ4-compressed array buffers are not implemented yet");
    return std::string_view(reinterpret_cast<const char*>(c.segment + b.offset), b.length);
}

const std::string& enc_name(const Ctx& c, const ArrayNode& node) { return c.tail.array_specs[node.encoding]; }

void expect_counts(const Ctx& c, const ArrayNode& node, size_t buffers, size_t min_children, size_t max_children) {
    if (node.buffers.size() != buffers)
        fail(enc_name(c, node) + " expects " + std::to_string(buffers) + " buffers, has " + std::to_string(node.buffers.size()));
    if (node.children.size() < min_children || node.children.size() > max_children)
        fail(enc_name(c, node) + " has " + std::to_string(node.children.size()) + " children");
}

PType int_ptype(const Ctx& c, const ArrayNode& node, const DType& dtype) {
    if (dtype.kind != DTypeKind::Primitive || !ptype_is_int(dtype.ptype))
        fail(enc_name(c, node) + " over a non-integer dtype");
    return dtype.ptype;
}

// A non-null integer scalar as the low bytes of a `p`, refused when it does not fit.
uint64_t int_bits(const Scalar& s, PType p, const char* what) {
    const unsigned bits = static_cast<unsigned>(ptype_width(p) * 8);
    if (s.kind == Scalar::Kind::Int64) {
        const int64_t v = static_cast<int64_t>(s.bits);
        const bool fits = ptype_is_signed(p) ? (bits == 64 || (v >= -(int64_t(1) << (bits - 1)) && v < (int64_t(1) << (bits - 1))))
                                              : (v >= 0 && (bits == 64 || static_cast<uint64_t>(v) < (uint64_t(1) << bits)));
        if (!fits) fail(std::string(what) + " " + std::to_string(v) + " does not fit " + ptype_name(p));
        return s.bits;
    }
    if (s.kind == Scalar::Kind::Uint64) {
        const uint64_t limit = ptype_is_signed(p) ? (uint64_t(1) << (bits - 1)) : (bits == 64 ? 0 : uint64_t(1) << bits);
        if (limit != 0 && s.bits >= limit) fail(std::string(what) + " " + std::to_string(s.bits) + " does not fit " + ptype_name(p));
        return s.bits;
    }
    fail(std::string(what) + " is not an integer");
}

template <typename F>
void each_width(size_t width, F&& f) {
    switch (width) {
        case 1: f(uint8_t{}); return;
        case 2: f(uint16_t{}); return;
        case 4: f(uint32_t{}); return;
        case 8: f(uint64_t{}); return;
        default: fail("unsupported value width " + std::to_string(width));
    }
}

// A value moved whole, never computed on: a decimal's 16 bytes as well as the integer widths.
struct Bytes16 { uint64_t lo, hi; };

template <typename F>
void each_copy_width(size_t width, F&& f) {
    if (width == 16) { f(Bytes16{}); return; }
    each_width(width, std::forward<F>(f));
}

void decode(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos);

// A child decoded whole into a Temp.
std::unique_ptr<Temp> decode_whole(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t len, bool track_valid) {
    auto t = std::make_unique<Temp>(dtype, len, track_valid);
    decode(c, node, dtype, len, 0, len, t->out(), 0);
    return t;
}

// Rows [b, e) of an integer child, widened.
std::vector<uint64_t> decode_uints(const Ctx& c, const ArrayNode& node, PType p, uint64_t len, uint64_t b, uint64_t e, const char* what) {
    if (!ptype_is_int(p)) fail(std::string(what) + " are not integers");
    Temp t(primitive(p, false), e - b, false);
    decode(c, node, primitive(p, false), len, b, e, t.out(), 0);
    return widen(t, p, e - b, what);
}

void decode_validity(const Ctx& c, const ArrayNode* child, const DType& dtype, uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    if (child == nullptr) return;   // every row valid: the bits are preset
    if (!dtype.nullable) fail("a non-nullable array carries a validity child");
    if (out.valid == nullptr) return;
    decode(c, *child, bool_dtype(), len, b, e, Out{out.valid, nullptr, nullptr}, pos);
}

// ── patches (vortex-array/src/patches.rs) ───────────────────────────────────

struct PatchesMeta {
    bool present = false;
    uint64_t len = 0;
    uint64_t offset = 0;
    PType indices_ptype = PType::U8;   // proto3 omits a field at its default: ptype 0 is u8
    bool has_chunk_offsets = false;

    size_t children() const { return present ? (has_chunk_offsets ? 3 : 2) : 0; }
};

PatchesMeta parse_patches(std::string_view msg) {
    PatchesMeta m;
    m.present = true;
    ProtoReader r(msg);
    uint32_t field, wire;
    while (r.next(field, wire)) {
        if (wire != 0) { r.skip(wire); continue; }
        const uint64_t v = r.varint();
        switch (field) {
            case 1: m.len = v; break;
            case 2: m.offset = v; break;
            case 3: m.indices_ptype = proto_ptype(v, "patch metadata"); break;
            case 5: m.has_chunk_offsets = true; break;   // chunk_offsets_ptype: the chunk index exists
            default: break;                              // chunk_offsets_len, offset_within_chunk: an index we do not use
        }
    }
    if (!ptype_is_int(m.indices_ptype) || ptype_is_signed(m.indices_ptype)) fail("patch indices are not unsigned integers");
    return m;
}

// The patched rows (positions in the array, strictly increasing) from the indices child.
// shortcut: every range that touches the array decodes all of its patches; patches are the
// few exceptions, so this is small. Binary-search the range if a profile shows it.
std::vector<uint64_t> patch_rows(const Ctx& c, const ArrayNode& indices, const PatchesMeta& m, uint64_t len) {
    std::vector<uint64_t> rows = decode_uints(c, indices, m.indices_ptype, m.len, 0, m.len, "patch indices");
    for (uint64_t i = 0; i < rows.size(); ++i) {
        if (rows[i] < m.offset || rows[i] - m.offset >= len) fail("a patch lies outside its array");
        rows[i] -= m.offset;
        if (i > 0 && rows[i] <= rows[i - 1]) fail("patch indices are not strictly increasing");
    }
    return rows;
}

// Overwrite the patched rows that fall in [b, e) with fixed-width patch values.
void apply_patches(const Ctx& c, const ArrayNode& node, size_t first_child, const PatchesMeta& m, const DType& dtype,
                   uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    if (!m.present || m.len == 0) return;
    const std::vector<uint64_t> rows = patch_rows(c, node.children[first_child], m, len);
    const auto values = decode_whole(c, node.children[first_child + 1], dtype, m.len, false);
    const size_t w = ptype_width(dtype.ptype);
    for (uint64_t i = 0; i < rows.size(); ++i)
        if (rows[i] >= b && rows[i] < e) std::memcpy(out.values + (pos + rows[i] - b) * w, values->values() + i * w, w);
}

// ── fixed-width encodings ───────────────────────────────────────────────────

void decode_primitive(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    if (!node.metadata.empty()) fail("vortex.primitive has metadata");
    expect_counts(c, node, 1, 0, 1);
    if (dtype.kind != DTypeKind::Primitive) fail("vortex.primitive over a non-primitive dtype");
    const size_t w = ptype_width(dtype.ptype);
    const std::string_view buf = node_buffer(c, node, 0);
    if (buf.size() != len * w) fail("vortex.primitive has " + std::to_string(buf.size()) + " bytes for " + std::to_string(len) + " values");
    std::memcpy(out.values + pos * w, buf.data() + b * w, (e - b) * w);
    decode_validity(c, node.children.empty() ? nullptr : &node.children[0], dtype, len, b, e, out, pos);
}

// A little-endian two's-complement integer of 1 to 32 bytes, as an __int128; refused when it
// does not fit one (an i256 beyond 38 digits).
__int128 decimal_bytes(std::string_view bytes, const char* what) {
    const size_t n = bytes.size();
    if (n == 0 || n > 32) fail(std::string("a decimal ") + what + " has " + std::to_string(n) + " bytes");
    const auto* p = reinterpret_cast<const uint8_t*>(bytes.data());
    const bool negative = p[n - 1] & 0x80;
    unsigned __int128 u = negative ? ~static_cast<unsigned __int128>(0) : 0;
    for (size_t i = 0; i < std::min<size_t>(n, 16); ++i) {
        u &= ~(static_cast<unsigned __int128>(0xFF) << (8 * i));
        u |= static_cast<unsigned __int128>(p[i]) << (8 * i);
    }
    for (size_t i = 16; i < n; ++i)
        if (p[i] != (negative ? 0xFF : 0x00)) fail(std::string("a decimal ") + what + " does not fit 128 bits");
    const __int128 v = static_cast<__int128>(u);
    if (n > 16 && (v < 0) != negative) fail(std::string("a decimal ") + what + " does not fit 128 bits");
    return v;
}

// Rows [pos, pos + n) of `out` all hold scalar `s` (a constant, or a sparse array's fill).
void scalar_json(const DType& d, const Scalar& s, std::string& o);

void fill_scalar(const DType& logical, const Scalar& s, uint64_t n, Out out, uint64_t pos, const char* what) {
    if (is_json(logical) && s.kind != Scalar::Kind::Null) {
        if (!out.str) fail("internal: a JSON value decoded to other than text");
        if (n == 0) return;
        std::string text;
        scalar_json(logical, s, text);
        out.str->put(pos, reinterpret_cast<const uint8_t*>(text.data()), text.size());
        for (uint64_t i = 1; i < n; ++i) out.str->slots[pos + i] = out.str->slots[pos];
        return;
    }
    // A scalar holds its value in the storage type when its dtype is an extension.
    const DType& dtype = logical.kind == DTypeKind::Extension ? logical.children[0] : logical;
    if (s.kind == Scalar::Kind::Null) {
        if (!dtype.nullable) fail(std::string("a non-nullable ") + what + " is null");
        if (out.str) for (uint64_t i = 0; i < n; ++i) out.str->slots[pos + i] = DrakenStringSlot{};
        else if (dtype.kind == DTypeKind::Bool) fill_bits(out.values, pos, n, false);
        else std::memset(out.values + pos * value_width(dtype), 0, n * value_width(dtype));
        if (out.valid) fill_bits(out.valid, pos, n, false);
        return;
    }
    if (out.str) {
        if (s.kind != Scalar::Kind::Bytes) fail(std::string("a string ") + what + " holds a non-string value");
        if (n == 0) return;
        const auto* p = reinterpret_cast<const uint8_t*>(s.bytes.data());
        out.str->put(pos, p, s.bytes.size());   // a long value goes to the arena once,
        for (uint64_t i = 1; i < n; ++i) out.str->slots[pos + i] = out.str->slots[pos];   // and every row shares it
        return;
    }
    if (dtype.kind == DTypeKind::Bool) {
        if (s.kind != Scalar::Kind::Bool) fail(std::string("a bool ") + what + " holds a non-bool value");
        fill_bits(out.values, pos, n, s.bits != 0);
        return;
    }
    if (dtype.kind == DTypeKind::Decimal) {
        // A decimal scalar is its unscaled value as little-endian two's-complement bytes.
        if (s.kind != Scalar::Kind::Bytes) fail(std::string("a decimal ") + what + " holds a non-decimal value");
        const __int128 v = decimal_bytes(s.bytes, what);
        if (value_width(dtype) == 8) {
            if (v < INT64_MIN || v > INT64_MAX) fail(std::string("a decimal ") + what + " does not fit its precision");
            int64_t* o = reinterpret_cast<int64_t*>(out.values) + pos;
            std::fill(o, o + n, static_cast<int64_t>(v));
        } else {
            for (uint64_t i = 0; i < n; ++i) std::memcpy(out.values + (pos + i) * 16, &v, 16);
        }
        return;
    }
    if (dtype.kind != DTypeKind::Primitive) fail(std::string(what) + " over a dtype this reader does not decode");
    uint64_t v;
    if (dtype.ptype == PType::F32) {
        if (s.kind != Scalar::Kind::F32) fail(std::string("an f32 ") + what + " holds a non-f32 value");
        v = s.bits;
    } else if (dtype.ptype == PType::F64) {
        if (s.kind != Scalar::Kind::F64) fail(std::string("an f64 ") + what + " holds a non-f64 value");
        v = s.bits;
    } else if (ptype_is_int(dtype.ptype)) {
        v = int_bits(s, dtype.ptype, what);
    } else {
        fail(std::string(what) + " of " + ptype_name(dtype.ptype) + " is not implemented yet");
    }
    each_width(ptype_width(dtype.ptype), [&](auto t) {
        using T = decltype(t);
        T* o = reinterpret_cast<T*>(out.values) + pos;
        std::fill(o, o + n, static_cast<T>(v));
    });
}

// ── JSON text ───────────────────────────────────────────────────────────────
// A struct column, or a list holding structs, reads as NVARCHAR JSON text, one value per row, by
// the rules Parquet's, Avro's and ORC's struct columns read by (rugo/src/parquet/nested_json.cpp):
// fields in file order, a null field `null`, a null row SQL NULL; NaN and the infinities `null`;
// decimals bare; dates and timestamps quoted ISO 8601; binary quoted base64.

template <typename T>
T value_at(const uint8_t* values, uint64_t i) {
    T v;
    std::memcpy(&v, values + i * sizeof(T), sizeof(T));
    return v;
}

// The JSON text of non-null value i of a decoded leaf (anything column_kind admits but a list).
void leaf_json(const DType& d, const uint8_t* values, const DrakenStringSlot* slots, const uint8_t* arena, uint64_t i, std::string& o) {
    if (d.kind == DTypeKind::Extension) {
        if (d.ext_id == "vortex.date") return rugo_text::fmt_date_quoted(o, value_at<int32_t>(values, i));
        // vortex units 0 ns, 1 us, 2 ms, 3 s; value_format's U_S 0, U_MS 1, U_US 2, U_NS 3
        if (d.ext_id == "vortex.timestamp")
            return rugo_text::fmt_timestamp_quoted(o, value_at<int64_t>(values, i), 3 - static_cast<uint8_t>(d.ext_metadata[0]));
        fail("internal: extension type '" + d.ext_id + "' rendered as JSON");
    }
    switch (d.kind) {
        case DTypeKind::Bool: o.append(get_bit(values, i) ? "true" : "false"); return;
        case DTypeKind::Utf8: {
            const DrakenStringSlot& s = slots[i];
            return rugo_text::json_string(o, reinterpret_cast<const char*>(str_data(&s, arena)), str_length(&s));
        }
        case DTypeKind::Binary: {
            const DrakenStringSlot& s = slots[i];
            const size_t len = str_length(&s);
            o.push_back('"');
            const size_t at = o.size();
            o.resize(at + b64_encoded_size(len));   // includes bintob64's trailing NUL
            bintob64(&o[at], str_data(&s, arena), len);
            o.resize(at + b64_encoded_size(len) - 1);
            o.push_back('"');
            return;
        }
        case DTypeKind::Decimal:
            if (d.precision <= 18) return rugo_text::fmt_decimal_i64(o, value_at<int64_t>(values, i), d.scale);
            return rugo_text::fmt_decimal_ptr128(o, values + i * 16, d.scale);
        case DTypeKind::Primitive: break;
        default: fail("internal: a dtype with no JSON rendering");
    }
    switch (d.ptype) {
        case PType::U8: return rugo_text::fmt_uint64(o, value_at<uint8_t>(values, i));
        case PType::U16: return rugo_text::fmt_uint64(o, value_at<uint16_t>(values, i));
        case PType::U32: return rugo_text::fmt_uint64(o, value_at<uint32_t>(values, i));
        case PType::U64: return rugo_text::fmt_uint64(o, value_at<uint64_t>(values, i));
        case PType::I8: return rugo_text::fmt_int64(o, value_at<int8_t>(values, i));
        case PType::I16: return rugo_text::fmt_int64(o, value_at<int16_t>(values, i));
        case PType::I32: return rugo_text::fmt_int64(o, value_at<int32_t>(values, i));
        case PType::I64: return rugo_text::fmt_int64(o, value_at<int64_t>(values, i));
        case PType::F32: {
            const float v = draken::ops::fp_canon(value_at<float>(values, i));
            if (rugo_text::double_is_nan_or_inf(static_cast<double>(v))) o.append("null");
            else rugo_text::fmt_float(o, v);
            return;
        }
        case PType::F64: {
            const double v = draken::ops::fp_canon(value_at<double>(values, i));
            if (rugo_text::double_is_nan_or_inf(v)) o.append("null");
            else rugo_text::fmt_double(o, v);
            return;
        }
        case PType::F16: break;
    }
    fail("internal: an f16 value rendered as JSON");
}

// A struct's keys, each `"name":`.
std::vector<std::string> json_keys(const DType& d) {
    if (d.names.size() != d.children.size()) fail("a struct dtype has " + std::to_string(d.names.size()) + " names for " +
                                                  std::to_string(d.children.size()) + " fields");
    std::vector<std::string> keys(d.names.size());
    for (size_t k = 0; k < keys.size(); ++k) {
        rugo_text::json_string(keys[k], d.names[k].data(), d.names[k].size());
        keys[k].push_back(':');
    }
    return keys;
}

// The JSON text of a constant value of `d`; a struct value is its fields' values in order.
void scalar_json(const DType& d, const Scalar& s, std::string& o) {
    if (s.kind == Scalar::Kind::Null) {
        if (!d.nullable) fail("a non-nullable constant value is null");
        o.append("null");
        return;
    }
    if (d.kind == DTypeKind::Struct || d.kind == DTypeKind::List || d.kind == DTypeKind::FixedSizeList) {
        if (s.kind != Scalar::Kind::List) fail("a constant struct or list holds a value of another kind");
        const std::vector<Scalar> values = list_scalar_values(s);
        const bool is_struct = d.kind == DTypeKind::Struct;
        if (is_struct && values.size() != d.children.size())
            fail("a constant struct holds " + std::to_string(values.size()) + " values for " + std::to_string(d.children.size()) + " fields");
        const std::vector<std::string> keys = is_struct ? json_keys(d) : std::vector<std::string>{};
        o.push_back(is_struct ? '{' : '[');
        for (size_t k = 0; k < values.size(); ++k) {
            if (k) o.push_back(',');
            if (is_struct) o.append(keys[k]);
            scalar_json(is_struct ? d.children[k] : d.children[0], values[k], o);
        }
        o.push_back(is_struct ? '}' : ']');
        return;
    }
    Temp t(d, 1, false);
    fill_scalar(d, s, 1, t.out(), 0, "constant value");
    leaf_json(d, t.values(), t.slots(), t.arena(), 0, o);
}

void decode_bool(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    expect_counts(c, node, 1, 0, 1);
    if (dtype.kind != DTypeKind::Bool) fail("vortex.bool over a non-bool dtype");
    uint64_t offset = 0;
    ProtoReader r(node.metadata);
    uint32_t field, wire;
    while (r.next(field, wire)) {
        if (field == 1 && wire == 0) offset = r.varint();
        else r.skip(wire);
    }
    if (offset >= 8) fail("vortex.bool has bit offset " + std::to_string(offset));
    const std::string_view buf = node_buffer(c, node, 0);
    if ((offset + len + 7) / 8 > buf.size()) fail("vortex.bool has too few bytes for its length");
    copy_bits(reinterpret_cast<const uint8_t*>(buf.data()), offset + b, out.values, pos, e - b);
    decode_validity(c, node.children.empty() ? nullptr : &node.children[0], dtype, len, b, e, out, pos);
}

void decode_sequence(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    expect_counts(c, node, 0, 0, 0);
    const PType p = int_ptype(c, node, dtype);
    Scalar base, step;
    ProtoReader r(node.metadata);
    uint32_t field, wire;
    while (r.next(field, wire)) {
        if (field == 1 && wire == 2) base = parse_scalar(r.bytes());
        else if (field == 2 && wire == 2) step = parse_scalar(r.bytes());
        else r.skip(wire);
    }
    const uint64_t first = int_bits(base, p, "a vortex.sequence base");
    if (step.kind != Scalar::Kind::Int64 && step.kind != Scalar::Kind::Uint64) fail("a vortex.sequence multiplier is not an integer");
    const uint64_t mult = step.bits;
    each_width(ptype_width(p), [&](auto t) {
        using T = decltype(t);
        T* o = reinterpret_cast<T*>(out.values) + pos;
        for (uint64_t i = b; i < e; ++i) *o++ = static_cast<T>(first + i * mult);   // wraps, as the format does
    });
}

void decode_zigzag(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    if (!node.metadata.empty()) fail("vortex.zigzag has metadata");
    expect_counts(c, node, 0, 1, 1);
    const PType p = int_ptype(c, node, dtype);
    if (!ptype_is_signed(p)) fail("vortex.zigzag over an unsigned dtype");
    DType encoded = dtype;
    encoded.ptype = static_cast<PType>(static_cast<uint8_t>(p) - 4);   // I8..I64 -> U8..U64
    decode(c, node.children[0], encoded, len, b, e, out, pos);
    each_width(ptype_width(p), [&](auto t) {
        using T = decltype(t);
        T* o = reinterpret_cast<T*>(out.values) + pos;
        for (uint64_t i = 0; i < e - b; ++i) o[i] = static_cast<T>((o[i] >> 1) ^ static_cast<T>(T(0) - (o[i] & 1)));
    });
}

void decode_for(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    expect_counts(c, node, 0, 1, 1);
    const PType p = int_ptype(c, node, dtype);
    const Scalar ref = parse_scalar(node.metadata);
    const uint64_t reference = int_bits(ref, p, "a fastlanes.for reference");
    decode(c, node.children[0], dtype, len, b, e, out, pos);
    each_width(ptype_width(p), [&](auto t) {
        using T = decltype(t);
        const T add = static_cast<T>(reference);
        T* o = reinterpret_cast<T*>(out.values) + pos;
        for (uint64_t i = 0; i < e - b; ++i) o[i] = static_cast<T>(o[i] + add);   // wraps, as the format does
    });
}

void decode_bitpacked(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    const PType p = int_ptype(c, node, dtype);
    uint64_t width = 0, offset = 0;
    PatchesMeta patches;
    ProtoReader r(node.metadata);
    uint32_t field, wire;
    while (r.next(field, wire)) {
        if (field == 1 && wire == 0) width = r.varint();
        else if (field == 2 && wire == 0) offset = r.varint();
        else if (field == 3 && wire == 2) patches = parse_patches(r.bytes());
        else r.skip(wire);
    }
    const size_t w = ptype_width(p);
    if (width > w * 8) fail("fastlanes.bitpacked bit width " + std::to_string(width) + " is wider than " + ptype_name(p));
    if (offset >= 1024) fail("fastlanes.bitpacked offset " + std::to_string(offset) + " is not below 1024");
    const size_t pc = patches.children();
    expect_counts(c, node, 1, pc, pc + 1);
    const std::string_view packed = node_buffer(c, node, 0);
    const uint64_t blocks = (offset + len + 1023) / 1024;
    if (packed.size() < blocks * 128 * width) fail("fastlanes.bitpacked has too few bytes for its length");

    const auto* src = reinterpret_cast<const uint8_t*>(packed.data());
    each_width(w, [&](auto t) {
        using T = decltype(t);
        fastlanes::unpack_range<T>(src, static_cast<unsigned>(width), offset, b, e, reinterpret_cast<T*>(out.values) + pos);
    });
    apply_patches(c, node, 0, patches, dtype, len, b, e, out, pos);
    decode_validity(c, node.children.size() > pc ? &node.children[pc] : nullptr, dtype, len, b, e, out, pos);
}

// ALP (alp 0.0.6, src/alp/mod.rs): a float is (float)encoded * F10[f] * IF10[e], multiplied in
// that order. The literals are the crate's; C++ parses them to the same nearest values.
constexpr float kF10f[] = {1.0f, 10.0f, 100.0f, 1000.0f, 10000.0f, 100000.0f, 1000000.0f, 10000000.0f,
                           100000000.0f, 1000000000.0f, 10000000000.0f};
constexpr float kIF10f[] = {1.0f, 0.1f, 0.01f, 0.001f, 0.0001f, 0.00001f, 0.000001f, 0.0000001f,
                            0.00000001f, 0.000000001f, 0.0000000001f};
constexpr double kF10d[] = {1.0, 10.0, 100.0, 1000.0, 10000.0, 100000.0, 1000000.0, 10000000.0,
                            100000000.0, 1000000000.0, 10000000000.0, 100000000000.0, 1000000000000.0,
                            10000000000000.0, 100000000000000.0, 1000000000000000.0, 10000000000000000.0,
                            100000000000000000.0, 1000000000000000000.0, 10000000000000000000.0,
                            100000000000000000000.0, 1000000000000000000000.0, 10000000000000000000000.0,
                            100000000000000000000000.0};
constexpr double kIF10d[] = {1.0, 0.1, 0.01, 0.001, 0.0001, 0.00001, 0.000001, 0.0000001, 0.00000001,
                             0.000000001, 0.0000000001, 0.00000000001, 0.000000000001, 0.0000000000001,
                             0.00000000000001, 0.000000000000001, 0.0000000000000001, 0.00000000000000001,
                             0.000000000000000001, 0.0000000000000000001, 0.00000000000000000001,
                             0.000000000000000000001, 0.0000000000000000000001, 0.00000000000000000000001};

void decode_alp(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    if (dtype.kind != DTypeKind::Primitive || (dtype.ptype != PType::F32 && dtype.ptype != PType::F64))
        fail("vortex.alp over a non-float dtype");
    const bool f64 = dtype.ptype == PType::F64;
    uint64_t exp_e = 0, exp_f = 0;
    PatchesMeta patches;
    ProtoReader r(node.metadata);
    uint32_t field, wire;
    while (r.next(field, wire)) {
        if (field == 1 && wire == 0) exp_e = r.varint();
        else if (field == 2 && wire == 0) exp_f = r.varint();
        else if (field == 3 && wire == 2) patches = parse_patches(r.bytes());
        else r.skip(wire);
    }
    const uint64_t table = f64 ? std::size(kF10d) : std::size(kF10f);
    if (exp_e >= table || exp_f >= table) fail("vortex.alp exponents are out of range");
    const size_t pc = patches.children();
    expect_counts(c, node, 0, 1 + pc, 1 + pc);
    decode(c, node.children[0], primitive(f64 ? PType::I64 : PType::I32, dtype.nullable), len, b, e, out, pos);
    const uint64_t n = e - b;
    if (f64) {
        const double mf = kF10d[exp_f], me = kIF10d[exp_e];
        auto* o = reinterpret_cast<int64_t*>(out.values) + pos;
        for (uint64_t i = 0; i < n; ++i) {
            const double d = static_cast<double>(o[i]) * mf * me;
            std::memcpy(o + i, &d, 8);
        }
    } else {
        const float mf = kF10f[exp_f], me = kIF10f[exp_e];
        auto* o = reinterpret_cast<int32_t*>(out.values) + pos;
        for (uint64_t i = 0; i < n; ++i) {
            const float d = static_cast<float>(o[i]) * mf * me;
            std::memcpy(o + i, &d, 4);
        }
    }
    apply_patches(c, node, 1, patches, dtype, len, b, e, out, pos);
}

// ALP-RD (alp 0.0.6, src/alp_rd/mod.rs): a float's bits are (left << right_bit_width) | right,
// where `left` comes through a small dictionary unless the row is patched.
void decode_alprd(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    if (dtype.kind != DTypeKind::Primitive || (dtype.ptype != PType::F32 && dtype.ptype != PType::F64))
        fail("vortex.alprd over a non-float dtype");
    const bool f64 = dtype.ptype == PType::F64;
    uint64_t right_bits = 0, dict_len = 0;
    std::vector<uint64_t> dict;
    PType left_ptype = PType::U8;   // proto3 default
    PatchesMeta patches;
    ProtoReader r(node.metadata);
    uint32_t field, wire;
    while (r.next(field, wire)) {
        if (field == 1 && wire == 0) right_bits = r.varint();
        else if (field == 2 && wire == 0) dict_len = r.varint();
        else if (field == 3 && wire == 2) {   // repeated uint32, packed: bare varints
            ProtoReader packed(r.bytes());
            while (!packed.at_end()) dict.push_back(packed.varint());
        } else if (field == 3 && wire == 0) dict.push_back(r.varint());   // the unpacked form
        else if (field == 4 && wire == 0) left_ptype = proto_ptype(r.varint(), "vortex.alprd metadata");
        else if (field == 5 && wire == 2) patches = parse_patches(r.bytes());
        else r.skip(wire);
    }
    const unsigned width = f64 ? 64 : 32;
    if (right_bits == 0 || right_bits >= width) fail("vortex.alprd right bit width " + std::to_string(right_bits) + " is out of range");
    if (dict_len > dict.size()) fail("vortex.alprd dictionary length exceeds its stored entries");
    if (left_ptype != PType::U8 && left_ptype != PType::U16) fail("vortex.alprd left parts are not u8 or u16");
    for (uint64_t i = 0; i < dict_len; ++i)
        if (dict[i] > 0xFFFF) fail("a vortex.alprd dictionary entry does not fit u16");
    const size_t pc = patches.children();
    expect_counts(c, node, 0, 2 + pc, 2 + pc);
    const uint64_t n = e - b;

    // right parts straight into the output; left codes (and the column's validity) aside
    decode(c, node.children[1], primitive(f64 ? PType::U64 : PType::U32, false), len, b, e, out, pos);
    Temp left(primitive(left_ptype, dtype.nullable), n, dtype.nullable);
    decode(c, node.children[0], primitive(left_ptype, dtype.nullable), len, b, e, left.out(), 0);
    if (out.valid && left.valid_bits()) copy_bits(left.valid_bits(), 0, out.valid, pos, n);
    const std::vector<uint64_t> left_codes = widen(left, left_ptype, n, "vortex.alprd left parts");
    std::vector<uint16_t> lefts(n);
    for (uint64_t i = 0; i < n; ++i) {
        const uint64_t code = left_codes[i];
        const bool row_valid = out.valid == nullptr || get_bit(out.valid, pos + i);
        if (code >= dict_len) {
            if (row_valid) fail("a vortex.alprd left code is outside its dictionary");
            lefts[i] = 0;
        } else {
            lefts[i] = static_cast<uint16_t>(dict[code]);
        }
    }
    if (patches.present && patches.len > 0) {
        const std::vector<uint64_t> rows = patch_rows(c, node.children[2], patches, len);
        const auto values = decode_whole(c, node.children[3], primitive(left_ptype, false), patches.len, false);
        for (uint64_t i = 0; i < rows.size(); ++i)
            if (rows[i] >= b && rows[i] < e) lefts[rows[i] - b] = static_cast<uint16_t>(uint_at(*values, left_ptype, i, "vortex.alprd patches"));
    }
    if (f64) {
        auto* o = reinterpret_cast<uint64_t*>(out.values) + pos;
        for (uint64_t i = 0; i < n; ++i) o[i] |= static_cast<uint64_t>(lefts[i]) << right_bits;
    } else {
        auto* o = reinterpret_cast<uint32_t*>(out.values) + pos;
        for (uint64_t i = 0; i < n; ++i) o[i] |= static_cast<uint32_t>(lefts[i]) << right_bits;
    }
}

// The first n integers of a decoded integer array as int64, sign kept; refused when a u64
// does not fit.
std::vector<int64_t> as_int64(const Temp& t, PType p, uint64_t n, const char* what) {
    std::vector<int64_t> v(n);
    each_width(ptype_width(p), [&](auto u) {
        using U = decltype(u);
        const U* src = reinterpret_cast<const U*>(t.values());
        for (uint64_t i = 0; i < n; ++i) {
            if (ptype_is_signed(p)) {
                std::make_signed_t<U> x;
                std::memcpy(&x, src + i, sizeof(U));
                v[i] = x;
            } else {
                if constexpr (sizeof(U) == 8)
                    if (src[i] > static_cast<uint64_t>(INT64_MAX)) fail(std::string(what) + " hold a value beyond int64");
                v[i] = static_cast<int64_t>(src[i]);
            }
        }
    });
    return v;
}

// DateTimeParts (encodings/datetime-parts): a timestamp split into days, seconds within the
// day, and the sub-second count in the column's unit, recombined as
// days * 86400 * per_second + seconds * per_second + subseconds. Validity is the days'.
void decode_datetimeparts(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    if (dtype.kind != DTypeKind::Extension || dtype.ext_id != "vortex.timestamp" || dtype.ext_metadata.empty())
        fail("vortex.datetimeparts over a non-timestamp dtype");
    expect_counts(c, node, 0, 3, 3);
    static const int64_t per_second[] = {1000000000, 1000000, 1000, 1};   // ns, us, ms, s
    const auto unit = static_cast<uint8_t>(dtype.ext_metadata[0]);
    if (unit > 3) fail("vortex.datetimeparts over a timestamp in days");
    PType days_p = PType::U8, seconds_p = PType::U8, sub_p = PType::U8;   // proto3 defaults
    ProtoReader r(node.metadata);
    uint32_t field, wire;
    while (r.next(field, wire)) {
        if (wire != 0) { r.skip(wire); continue; }
        const uint64_t v = r.varint();
        if (field == 1) days_p = proto_ptype(v, "vortex.datetimeparts metadata");
        else if (field == 2) seconds_p = proto_ptype(v, "vortex.datetimeparts metadata");
        else if (field == 3) sub_p = proto_ptype(v, "vortex.datetimeparts metadata");
    }
    if (!ptype_is_int(days_p) || !ptype_is_int(seconds_p) || !ptype_is_int(sub_p))
        fail("vortex.datetimeparts parts are not integers");
    const uint64_t n = e - b;
    Temp days(primitive(days_p, dtype.nullable), n, dtype.nullable);
    decode(c, node.children[0], primitive(days_p, dtype.nullable), len, b, e, days.out(), 0);
    Temp seconds(primitive(seconds_p, false), n, false);
    decode(c, node.children[1], primitive(seconds_p, false), len, b, e, seconds.out(), 0);
    Temp subs(primitive(sub_p, false), n, false);
    decode(c, node.children[2], primitive(sub_p, false), len, b, e, subs.out(), 0);
    if (out.valid && days.valid_bits()) copy_bits(days.valid_bits(), 0, out.valid, pos, n);
    const std::vector<int64_t> d = as_int64(days, days_p, n, "vortex.datetimeparts days");
    const std::vector<int64_t> s = as_int64(seconds, seconds_p, n, "vortex.datetimeparts seconds");
    const std::vector<int64_t> u = as_int64(subs, sub_p, n, "vortex.datetimeparts subseconds");
    const int64_t scale = per_second[unit];
    auto* o = reinterpret_cast<int64_t*>(out.values) + pos;
    for (uint64_t i = 0; i < n; ++i) {
        int64_t day_part, second_part, total;
        if (__builtin_mul_overflow(d[i], 86400 * scale, &day_part) ||
            __builtin_mul_overflow(s[i], scale, &second_part) ||
            __builtin_add_overflow(day_part, second_part, &total) ||
            __builtin_add_overflow(total, u[i], &total)) {
            if (days.valid(i)) fail("a vortex.datetimeparts timestamp overflows int64");
            total = 0;
        }
        o[i] = total;
    }
}

// ── generic encodings: fixed-width and strings ──────────────────────────────

// out[pos + i] = values[codes[i]] for i in [0, n): the dict array and the dict layout.
// `codes_valid` marks rows whose code is valid (NULL = all); a null code is a null row.
// ── decimals ────────────────────────────────────────────────────────────────

// The unscaled values of rows [b, e) of a decimal array, each `in_width` bytes of little-endian
// two's complement at `src`, written to `out` at the column's value width.
void put_decimals(const uint8_t* src, size_t in_width, const DType& dtype, uint64_t n, Out out, uint64_t pos, const char* what) {
    const size_t w = value_width(dtype);
    for (uint64_t i = 0; i < n; ++i) {
        const __int128 v = decimal_bytes(std::string_view(reinterpret_cast<const char*>(src + i * in_width), in_width), what);
        if (w == 8) {
            if (v < INT64_MIN || v > INT64_MAX) fail(std::string(what) + " holds a value wider than its precision");
            const int64_t x = static_cast<int64_t>(v);
            std::memcpy(out.values + (pos + i) * 8, &x, 8);
        } else {
            std::memcpy(out.values + (pos + i) * 16, &v, 16);
        }
    }
}

// vortex.decimal: one buffer of values at the width its metadata names (field 1, the
// DecimalValueType: 0 i8, 1 i16, 2 i32, 3 i64, 4 i128, 5 i256), then an optional validity child.
void decode_decimal(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    expect_counts(c, node, 1, 0, 1);
    if (dtype.kind != DTypeKind::Decimal) fail("vortex.decimal over a non-decimal dtype");
    uint64_t value_type = 0;
    ProtoReader r(node.metadata);
    uint32_t field, wire;
    while (r.next(field, wire)) {
        if (field == 1 && wire == 0) value_type = r.varint();
        else r.skip(wire);
    }
    if (value_type > 5) fail("vortex.decimal has value type " + std::to_string(value_type));
    const size_t in_width = size_t(1) << value_type;
    const std::string_view buf = node_buffer(c, node, 0);
    if (buf.size() != len * in_width) fail("vortex.decimal has " + std::to_string(buf.size()) + " bytes for " + std::to_string(len) + " values");
    put_decimals(reinterpret_cast<const uint8_t*>(buf.data()) + b * in_width, in_width, dtype, e - b, out, pos, "vortex.decimal");
    decode_validity(c, node.children.empty() ? nullptr : &node.children[0], dtype, len, b, e, out, pos);
}

// vortex.decimal_byte_parts: the unscaled value's most significant part as a signed integer
// array (metadata field 1, its ptype), carrying the validity; field 2 counts lower u64 parts,
// which this reader does not decode.
void decode_decimal_byte_parts(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    if (dtype.kind != DTypeKind::Decimal) fail("vortex.decimal_byte_parts over a non-decimal dtype");
    PType msp = PType::U8;   // proto3 default
    uint64_t lower = 0;
    ProtoReader r(node.metadata);
    uint32_t field, wire;
    while (r.next(field, wire)) {
        if (field == 1 && wire == 0) msp = proto_ptype(r.varint(), "vortex.decimal_byte_parts metadata");
        else if (field == 2 && wire == 0) lower = r.varint();
        else r.skip(wire);
    }
    if (lower != 0) fail("vortex.decimal_byte_parts with lower parts is not implemented yet");
    expect_counts(c, node, 0, 1, 1);
    if (!ptype_is_signed(msp)) fail("vortex.decimal_byte_parts parts are not signed integers");
    const uint64_t n = e - b;
    const DType part = primitive(msp, dtype.nullable);
    Temp t(part, n, dtype.nullable);
    decode(c, node.children[0], part, len, b, e, t.out(), 0);
    put_decimals(t.values(), ptype_width(msp), dtype, n, out, pos, "vortex.decimal_byte_parts");
    if (dtype.nullable && out.valid && t.valid_bits()) copy_bits(t.valid_bits(), 0, out.valid, pos, n);
}

// ── lists ───────────────────────────────────────────────────────────────────

// Elements [eb, ee) of a list's element array `node` (of `len` elements), appended to `lvl`.
void append_elements(const Ctx& c, const ArrayNode& node, ListLevel& lvl, uint64_t len, uint64_t eb, uint64_t ee) {
    const uint64_t at = lvl.elements(), n = ee - eb;
    if (at + n > static_cast<uint64_t>(INT32_MAX)) fail("a list column holds more than 2^31 elements in one batch");
    const DType& e = *lvl.element;
    lvl.element_valid.resize((at + n + 7) / 8, 0xFF);
    Out out{nullptr, lvl.element_valid.data(), nullptr, nullptr};
    StrSink sink{nullptr, &lvl.arena};
    if (lvl.child) {
        out.list = lvl.child.get();
    } else if (is_string(e)) {
        lvl.slots.resize(at + n);
        sink.slots = lvl.slots.data();
        out.str = &sink;
    } else if (e.kind == DTypeKind::Bool) {
        lvl.values.resize((at + n + 7) / 8, 0);
        out.values = lvl.values.data();
    } else {
        lvl.values.resize((at + n) * value_width(e));
        out.values = lvl.values.data();
    }
    decode(c, node, e, len, eb, ee, out, at);
}

// The rows [b, e) of a list whose row i holds elements [starts[i - b], starts[i - b + 1]) of
// its element array: their offsets appended to `lvl`, then the elements.
void append_rows(const Ctx& c, const ArrayNode& elements, uint64_t elements_len, const std::vector<uint64_t>& starts,
                 ListLevel& lvl) {
    // the elements first: a nested level's next row is this level's element count before the push
    const int64_t shift = static_cast<int64_t>(lvl.elements()) - static_cast<int64_t>(starts.front());
    append_elements(c, elements, lvl, elements_len, starts.front(), starts.back());
    for (size_t i = 1; i < starts.size(); ++i)
        lvl.offsets.push_back(static_cast<int32_t>(static_cast<int64_t>(starts[i]) + shift));   // fits: checked above
}

void put_json_list_rows(const Ctx& c, const ArrayNode& elements, uint64_t elements_len, const std::vector<uint64_t>& starts,
                        const DType& element, Out out, uint64_t pos);

// A run of list rows whose row i holds elements [starts[i], starts[i + 1]) of its element array,
// for the rows from `pos`: appended to the list level, or (a list of structs) as JSON text.
void list_run(const Ctx& c, const ArrayNode& elements, uint64_t elements_len, const std::vector<uint64_t>& starts,
              const DType& dtype, Out out, uint64_t pos, const char* what) {
    for (size_t i = 1; i < starts.size(); ++i)
        if (starts[i] < starts[i - 1]) fail(std::string(what) + " offsets are not ascending");
    if (starts.back() > elements_len) fail(std::string(what) + " offsets run past its elements");
    if (!out.list) return put_json_list_rows(c, elements, elements_len, starts, dtype.children[0], out, pos);
    if (pos != out.list->rows()) fail("internal: list rows decoded out of order");
    append_rows(c, elements, elements_len, starts, *out.list);
}

// vortex.list: children [elements, offsets (len + 1), optional validity]; metadata field 1 the
// element count, field 2 the offsets' ptype.
void decode_list(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    if (dtype.kind != DTypeKind::List) fail("vortex.list over a non-list dtype");
    expect_counts(c, node, 0, 2, 3);
    uint64_t elements_len = 0;
    PType offsets_ptype = PType::U8;   // proto3 default
    ProtoReader r(node.metadata);
    uint32_t field, wire;
    while (r.next(field, wire)) {
        if (field == 1 && wire == 0) elements_len = r.varint();
        else if (field == 2 && wire == 0) offsets_ptype = proto_ptype(r.varint(), "vortex.list metadata");
        else r.skip(wire);
    }
    const std::vector<uint64_t> starts = decode_uints(c, node.children[1], offsets_ptype, len + 1, b, e + 1, "vortex.list offsets");
    list_run(c, node.children[0], elements_len, starts, dtype, out, pos, "vortex.list");
    decode_validity(c, node.children.size() == 3 ? &node.children[2] : nullptr, dtype, len, b, e, out, pos);
}

// vortex.listview: children [elements, offsets (len), sizes (len), optional validity]; metadata
// field 1 the element count, fields 2 and 3 the offsets' and sizes' ptypes. Row i holds elements
// [offsets[i], offsets[i] + sizes[i]), anywhere in the elements: each run of rows whose ranges
// follow one another is appended with one call.
void decode_list_view(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    if (dtype.kind != DTypeKind::List) fail("vortex.listview over a non-list dtype");
    expect_counts(c, node, 0, 3, 4);
    uint64_t elements_len = 0;
    PType offsets_ptype = PType::U8, sizes_ptype = PType::U8;   // proto3 defaults
    ProtoReader r(node.metadata);
    uint32_t field, wire;
    while (r.next(field, wire)) {
        if (field == 1 && wire == 0) elements_len = r.varint();
        else if (field == 2 && wire == 0) offsets_ptype = proto_ptype(r.varint(), "vortex.listview metadata");
        else if (field == 3 && wire == 0) sizes_ptype = proto_ptype(r.varint(), "vortex.listview metadata");
        else r.skip(wire);
    }
    const std::vector<uint64_t> offsets = decode_uints(c, node.children[1], offsets_ptype, len, b, e, "vortex.listview offsets");
    const std::vector<uint64_t> sizes = decode_uints(c, node.children[2], sizes_ptype, len, b, e, "vortex.listview sizes");
    const uint64_t n = e - b;
    for (uint64_t i = 0; i < n; ++i)
        if (offsets[i] > elements_len || sizes[i] > elements_len - offsets[i]) fail("vortex.listview row runs past its elements");
    for (uint64_t i = 0; i < n;) {
        uint64_t j = i + 1;
        while (j < n && offsets[j] == offsets[j - 1] + sizes[j - 1]) ++j;
        std::vector<uint64_t> starts{offsets[i]};
        for (uint64_t k = i; k < j; ++k) starts.push_back(offsets[k] + sizes[k]);
        list_run(c, node.children[0], elements_len, starts, dtype, out, pos + i, "vortex.listview");
        i = j;
    }
    decode_validity(c, node.children.size() == 4 ? &node.children[3] : nullptr, dtype, len, b, e, out, pos);
}

// vortex.fixed_size_list: children [elements (len * size), optional validity]; the size is the
// dtype's.
void decode_fixed_size_list(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    if (dtype.kind != DTypeKind::FixedSizeList) fail("vortex.fixed_size_list over a non-list dtype");
    expect_counts(c, node, 0, 1, 2);
    std::vector<uint64_t> starts(e - b + 1);
    for (uint64_t i = b; i <= e; ++i) starts[i - b] = i * dtype.size;
    list_run(c, node.children[0], len * dtype.size, starts, dtype, out, pos, "vortex.fixed_size_list");
    decode_validity(c, node.children.size() == 2 ? &node.children[1] : nullptr, dtype, len, b, e, out, pos);
}

// `rows` rows that each hold the list scalar `s` (a List, or Null), appended to `lvl`; their
// validity goes to `valid` (may be NULL) from `pos`. A list of lists recurses one element at a time.
// shortcut: a nested constant re-parses its element lists per row; batch it if one is ever hot.
void append_scalar_rows(ListLevel& lvl, const DType& dtype, const Scalar& s, uint64_t rows, uint8_t* valid, uint64_t pos) {
    if (s.kind == Scalar::Kind::Null) {
        if (!dtype.nullable) fail("a non-nullable list column is null");
        lvl.offsets.insert(lvl.offsets.end(), rows, lvl.offsets.back());
        if (valid) fill_bits(valid, pos, rows, false);
        return;
    }
    if (s.kind != Scalar::Kind::List) fail("a constant list column holds a non-list value");
    const std::vector<Scalar> values = list_scalar_values(s);
    const uint64_t k = values.size(), at = lvl.elements(), n = rows * k;
    if (at + n > static_cast<uint64_t>(INT32_MAX)) fail("a list column holds more than 2^31 elements in one batch");
    const DType& el = *lvl.element;
    lvl.element_valid.resize((at + n + 7) / 8, 0xFF);
    if (lvl.child) {
        for (uint64_t r = 0; r < rows; ++r) {
            for (uint64_t j = 0; j < k; ++j)
                append_scalar_rows(*lvl.child, el, values[j], 1, lvl.element_valid.data(), at + r * k + j);
            lvl.offsets.push_back(static_cast<int32_t>(at + (r + 1) * k));
        }
        return;
    }
    // every row the same k elements: element j of each row is values[j]
    Out eo{nullptr, lvl.element_valid.data(), nullptr, nullptr};
    StrSink sink{nullptr, &lvl.arena};
    if (is_string(el)) {
        lvl.slots.resize(at + n);
        sink.slots = lvl.slots.data();
        eo.str = &sink;
    } else if (el.kind == DTypeKind::Bool) {
        lvl.values.resize((at + n + 7) / 8, 0);
        eo.values = lvl.values.data();
    } else if (k) {
        lvl.values.resize((at + n) * value_width(el));
        eo.values = lvl.values.data();
    }
    for (uint64_t r = 0; r < rows; ++r) {
        for (uint64_t j = 0; j < k; ++j) fill_scalar(el, values[j], 1, eo, at + r * k + j, "constant list element");
        lvl.offsets.push_back(static_cast<int32_t>(at + (r + 1) * k));
    }
}

void decode_list_rows(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos);

// vortex.sparse over a list column: the fill value's rows, and the patched rows from the patch
// values, appended in row order (each run of patches on consecutive rows in one call).
void decode_sparse_list(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    expect_counts(c, node, 1, 2, 2);
    PatchesMeta patches;
    ProtoReader r(node.metadata);
    uint32_t field, wire;
    while (r.next(field, wire)) {
        if (field == 1 && wire == 2) patches = parse_patches(r.bytes());
        else r.skip(wire);
    }
    if (!patches.present) fail("vortex.sparse metadata has no patches");
    const Scalar fill = parse_scalar(node_buffer(c, node, 0));
    const std::vector<uint64_t> rows = patches.len ? patch_rows(c, node.children[0], patches, len) : std::vector<uint64_t>{};
    ListLevel& lvl = *out.list;
    uint64_t at = b;   // the next row to append
    for (uint64_t i = 0; i < rows.size();) {
        if (rows[i] < b || rows[i] >= e) { ++i; continue; }
        if (rows[i] < at) fail("vortex.sparse patch rows are not ascending");
        if (rows[i] > at) append_scalar_rows(lvl, dtype, fill, rows[i] - at, out.valid, pos + at - b);
        uint64_t j = i + 1;
        while (j < rows.size() && rows[j] == rows[j - 1] + 1 && rows[j] < e) ++j;
        decode_list_rows(c, node.children[1], dtype, patches.len, i, j, out, pos + rows[i] - b);
        at = rows[j - 1] + 1;
        i = j;
    }
    if (at < e) append_scalar_rows(lvl, dtype, fill, e - at, out.valid, pos + at - b);
}

// A list column's rows: a list encoding, or a constant, sparse or masked list.
void decode_list_rows(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    const Enc enc = c.encs[node.encoding];
    if (enc == Enc::List) return decode_list(c, node, dtype, len, b, e, out, pos);
    if (enc == Enc::FixedSizeList) return decode_fixed_size_list(c, node, dtype, len, b, e, out, pos);
    if (enc == Enc::ListView) return decode_list_view(c, node, dtype, len, b, e, out, pos);
    if (enc == Enc::Constant) {
        expect_counts(c, node, 1, 0, 0);
        if (pos != out.list->rows()) fail("internal: list rows decoded out of order");
        return append_scalar_rows(*out.list, dtype, parse_scalar(node_buffer(c, node, 0)), e - b, out.valid, pos);
    }
    if (enc == Enc::Sparse) return decode_sparse_list(c, node, dtype, len, b, e, out, pos);
    if (enc == Enc::Masked) {
        if (!node.metadata.empty()) fail("vortex.masked has metadata");
        expect_counts(c, node, 0, 1, 2);
        DType child = dtype;
        child.nullable = false;
        decode_list_rows(c, node.children[0], child, len, b, e, out, pos);
        decode_validity(c, node.children.size() == 2 ? &node.children[1] : nullptr, dtype, len, b, e, out, pos);
        return;
    }
    fail("array encoding '" + enc_name(c, node) + "' over a list column is not implemented yet");
}

// The JSON text of row `row` of a decoded list level, whose rows' validity is `valid`.
void level_json(const ListLevel& lvl, const uint8_t* valid, uint64_t row, std::string& o) {
    if (!get_bit(valid, row)) { o.append("null"); return; }
    o.push_back('[');
    for (int32_t k = lvl.offsets[row]; k < lvl.offsets[row + 1]; ++k) {
        if (k > lvl.offsets[row]) o.push_back(',');
        if (lvl.child) level_json(*lvl.child, lvl.element_valid.data(), k, o);
        else if (!get_bit(lvl.element_valid.data(), k)) o.append("null");
        else leaf_json(*lvl.element, lvl.values.data(), lvl.slots.data(), lvl.arena.data(), k, o);
    }
    o.push_back(']');
}

// n rows of one part of a JSON value - a struct's fields, a list's elements - decoded to out(),
// then rendered one row at a time: a leaf, a list of leaves (as a list level), or JSON text.
class JsonPart {
public:
    JsonPart(const DType& d, uint64_t n) : d_(&d) {
        if ((d.kind == DTypeKind::List || d.kind == DTypeKind::FixedSizeList) && !is_json(d)) {
            list_ = std::make_unique<ListLevel>(d.children[0]);
            list_valid_.assign((n + 7) / 8, 0xFF);
        } else {
            temp_ = std::make_unique<Temp>(d, n, true);
        }
    }
    Out out() { return list_ ? Out{nullptr, list_valid_.data(), nullptr, list_.get()} : temp_->out(); }
    void render(uint64_t i, std::string& o) const {
        if (list_) return level_json(*list_, list_valid_.data(), i, o);
        if (!temp_->valid(i)) { o.append("null"); return; }
        if (is_json(*d_)) { o.append(temp_->string(i)); return; }
        leaf_json(*d_, temp_->values(), temp_->slots(), temp_->arena(), i, o);
    }

private:
    const DType* d_;
    std::unique_ptr<Temp> temp_;
    std::unique_ptr<ListLevel> list_;
    std::vector<uint8_t> list_valid_;
};

// shortcut: every row's text is built in a std::string and copied to the arena, one row at a
// time; write straight into the arena if a struct column ever profiles hot.
void put_json_list_rows(const Ctx& c, const ArrayNode& elements, uint64_t elements_len, const std::vector<uint64_t>& starts,
                        const DType& element, Out out, uint64_t pos) {
    if (!out.str) fail("internal: a JSON value decoded to other than text");
    const uint64_t first = starts.front();
    JsonPart part(element, starts.back() - first);
    decode(c, elements, element, elements_len, first, starts.back(), part.out(), 0);
    std::string row;
    for (size_t i = 0; i + 1 < starts.size(); ++i) {
        row.assign(1, '[');
        for (uint64_t k = starts[i]; k < starts[i + 1]; ++k) {
            if (k > starts[i]) row.push_back(',');
            part.render(k - first, row);
        }
        row.push_back(']');
        out.str->put(pos + i, reinterpret_cast<const uint8_t*>(row.data()), row.size());
    }
}

// n struct rows from their decoded fields: a row whose bit in `valid` is clear is a null row.
void put_struct_rows(const DType& dtype, const std::vector<JsonPart>& fields, const std::vector<uint8_t>& valid,
                     uint64_t n, Out out, uint64_t pos) {
    if (!out.str) fail("internal: a JSON value decoded to other than text");
    const std::vector<std::string> keys = json_keys(dtype);
    std::string row;
    for (uint64_t i = 0; i < n; ++i) {
        if (!get_bit(valid.data(), i)) {
            if (!out.valid) fail("internal: a null struct row with no validity to record it");
            out.str->slots[pos + i] = DrakenStringSlot{};
            put_bit(out.valid, pos + i, false);
            continue;
        }
        row.assign(1, '{');
        for (size_t k = 0; k < fields.size(); ++k) {
            if (k) row.push_back(',');
            row.append(keys[k]);
            fields[k].render(i, row);
        }
        row.push_back('}');
        out.str->put(pos + i, reinterpret_cast<const uint8_t*>(row.data()), row.size());
    }
}

// vortex.struct: children [optional validity, then one per field]; no buffers, no metadata.
void decode_struct(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    if (dtype.kind != DTypeKind::Struct) fail("vortex.struct over a non-struct dtype");
    const size_t nf = dtype.children.size();
    expect_counts(c, node, 0, nf, nf + 1);
    const size_t skip = node.children.size() - nf;
    const uint64_t n = e - b;
    std::vector<JsonPart> fields;
    fields.reserve(nf);
    for (size_t k = 0; k < nf; ++k) {
        fields.emplace_back(dtype.children[k], n);
        decode(c, node.children[skip + k], dtype.children[k], len, b, e, fields.back().out(), 0);
    }
    std::vector<uint8_t> valid((n + 7) / 8, 0xFF);
    decode_validity(c, skip ? &node.children[0] : nullptr, dtype, len, b, e, Out{nullptr, valid.data(), nullptr}, 0);
    put_struct_rows(dtype, fields, valid, n, out, pos);
}

void gather(const std::vector<uint64_t>& codes, const std::vector<uint8_t>& codes_valid, const Temp& values,
            const DType& dtype, Out out, uint64_t pos, const char* what) {
    const uint64_t n = codes.size();
    const uint64_t nvalues = values.size();
    auto row_valid = [&](uint64_t i) { return codes_valid.empty() || get_bit(codes_valid.data(), i); };
    if (!codes_valid.empty()) {
        if (!dtype.nullable) fail(std::string(what) + " has nullable codes over a non-nullable dtype");
        if (out.valid) copy_bits(codes_valid.data(), 0, out.valid, pos, n);
    }
    auto out_of_range = [&](uint64_t i) {
        fail(std::string(what) + " code " + std::to_string(codes[i]) + " is outside its " + std::to_string(nvalues) + " values");
    };
    bool values_all_valid = true;
    for (uint64_t v = 0; v < nvalues && values_all_valid; ++v) values_all_valid = values.valid(v);
    if (out.str) {
        // every value placed in the output arena once, then each row copies its value's slot
        // shortcut: a value no row in the range uses still costs its bytes in the arena; the
        // values are few. Place on first use if a profile shows arena growth.
        std::vector<DrakenStringSlot> placed(nvalues);
        for (uint64_t v = 0; v < nvalues; ++v) {
            const std::string_view s = values.string(v);
            out.str->put(pos, reinterpret_cast<const uint8_t*>(s.data()), s.size());
            placed[v] = out.str->slots[pos];
        }
        DrakenStringSlot* o = out.str->slots + pos;
        if (codes_valid.empty()) {
            for (uint64_t i = 0; i < n; ++i) {
                if (codes[i] >= nvalues) out_of_range(i);
                o[i] = placed[codes[i]];
            }
        } else {
            for (uint64_t i = 0; i < n; ++i) {
                if (!row_valid(i)) { o[i] = DrakenStringSlot{}; continue; }
                if (codes[i] >= nvalues) out_of_range(i);
                o[i] = placed[codes[i]];
            }
        }
        if (!values_all_valid && out.valid)
            for (uint64_t i = 0; i < n; ++i)
                if (row_valid(i) && !values.valid(codes[i])) put_bit(out.valid, pos + i, false);
        return;
    }
    const DType& phys = dtype.kind == DTypeKind::Extension ? dtype.children[0] : dtype;
    if (phys.kind == DTypeKind::Bool) {
        for (uint64_t i = 0; i < n; ++i) {
            if (row_valid(i) && codes[i] >= nvalues) out_of_range(i);
            const bool v = row_valid(i) && get_bit(values.values(), codes[i]);
            put_bit(out.values, pos + i, v);
            if (row_valid(i) && !values.valid(codes[i]) && out.valid) put_bit(out.valid, pos + i, false);
        }
        return;
    }
    each_copy_width(value_width(phys), [&](auto t) {
        using T = decltype(t);
        const T* src = reinterpret_cast<const T*>(values.values());
        T* o = reinterpret_cast<T*>(out.values) + pos;
        for (uint64_t i = 0; i < n; ++i) {
            if (!row_valid(i)) { o[i] = T{}; continue; }
            if (codes[i] >= nvalues) out_of_range(i);
            o[i] = src[codes[i]];
            if (!values.valid(codes[i]) && out.valid) put_bit(out.valid, pos + i, false);
        }
    });
}

struct DictMeta {
    uint64_t values_len = 0;
    PType codes_ptype = PType::U8;   // proto3 default
    bool codes_nullable = false;
};

// vortex.dict, the array: child 0 holds one code per row, child 1 the values.
DictMeta dict_array_meta(const Ctx& c, const ArrayNode& node, const DType& dtype) {
    expect_counts(c, node, 0, 2, 2);
    DictMeta m;
    m.codes_nullable = dtype.nullable;
    ProtoReader r(node.metadata);
    uint32_t field, wire;
    while (r.next(field, wire)) {
        if (field == 1 && wire == 0) m.values_len = r.varint();
        else if (field == 2 && wire == 0) m.codes_ptype = proto_ptype(r.varint(), "vortex.dict metadata");
        else if (field == 3 && wire == 0) m.codes_nullable = r.varint() != 0;
        else r.skip(wire);
    }
    if (!ptype_is_int(m.codes_ptype)) fail("vortex.dict codes are not integers");
    return m;
}

void decode_dict(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    const auto [values_len, codes_ptype, codes_nullable] = dict_array_meta(c, node, dtype);
    const uint64_t n = e - b;
    Temp codes(primitive(codes_ptype, codes_nullable), n, codes_nullable);
    decode(c, node.children[0], primitive(codes_ptype, codes_nullable), len, b, e, codes.out(), 0);
    std::vector<uint64_t> code = widen(codes, codes_ptype, n, "vortex.dict codes");
    std::vector<uint8_t> code_valid;
    if (codes_nullable) code_valid.assign(codes.valid_bits(), codes.valid_bits() + (n + 7) / 8);
    const auto values = decode_whole(c, node.children[1], dtype, values_len, dtype.nullable);
    gather(code, code_valid, *values, dtype, out, pos, "vortex.dict");
}

void decode_sparse(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    expect_counts(c, node, 1, 2, 2);
    PatchesMeta patches;
    ProtoReader r(node.metadata);
    uint32_t field, wire;
    while (r.next(field, wire)) {
        if (field == 1 && wire == 2) patches = parse_patches(r.bytes());
        else r.skip(wire);
    }
    if (!patches.present) fail("vortex.sparse metadata has no patches");
    fill_scalar(dtype, parse_scalar(node_buffer(c, node, 0)), e - b, out, pos, "vortex.sparse fill value");
    if (patches.len == 0) return;
    const std::vector<uint64_t> rows = patch_rows(c, node.children[0], patches, len);
    const auto values = decode_whole(c, node.children[1], dtype, patches.len, dtype.nullable);
    const DType& phys = dtype.kind == DTypeKind::Extension ? dtype.children[0] : dtype;
    for (uint64_t i = 0; i < rows.size(); ++i) {
        if (rows[i] < b || rows[i] >= e) continue;
        const uint64_t at = pos + rows[i] - b;
        if (out.str) {
            const std::string_view s = values->string(i);
            out.str->put(at, reinterpret_cast<const uint8_t*>(s.data()), s.size());
        } else if (phys.kind == DTypeKind::Bool) {
            put_bit(out.values, at, get_bit(values->values(), i));
        } else {
            const size_t w = value_width(phys);
            std::memcpy(out.values + at * w, values->values() + i * w, w);
        }
        if (out.valid) put_bit(out.valid, at, values->valid(i));
    }
}

// Run-end (vortex-array/src/arrays/runend): run r covers physical rows [ends[r - 1], ends[r]),
// and logical row i is physical row i + offset. Expanded here: no run-length shape leaves the scan.
void decode_runend(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    expect_counts(c, node, 0, 2, 2);
    PType ends_ptype = PType::U8;   // proto3 default
    uint64_t runs = 0, offset = 0;
    ProtoReader r(node.metadata);
    uint32_t field, wire;
    while (r.next(field, wire)) {
        if (field == 1 && wire == 0) ends_ptype = proto_ptype(r.varint(), "vortex.runend metadata");
        else if (field == 2 && wire == 0) runs = r.varint();
        else if (field == 3 && wire == 0) offset = r.varint();
        else r.skip(wire);
    }
    const std::vector<uint64_t> ends = decode_uints(c, node.children[0], ends_ptype, runs, 0, runs, "vortex.runend ends");
    for (uint64_t i = 1; i < runs; ++i)
        if (ends[i] <= ends[i - 1]) fail("vortex.runend ends are not strictly increasing");
    if (runs == 0 || ends.back() < offset + len) fail("vortex.runend runs do not cover its rows");
    const auto values = decode_whole(c, node.children[1], dtype, runs, dtype.nullable);
    std::vector<uint64_t> run(e - b);
    uint64_t at = static_cast<uint64_t>(std::upper_bound(ends.begin(), ends.end(), b + offset) - ends.begin());
    for (uint64_t i = b; i < e; ++i) {
        while (ends[at] <= i + offset) ++at;
        run[i - b] = at;
    }
    gather(run, {}, *values, dtype, out, pos, "vortex.runend");
}

// ── string encodings ────────────────────────────────────────────────────────

// VarBinView: 16-byte views (the last buffer), long strings in the data buffers before it.
// A view is [u32 len][12 inline bytes] when len <= 12, else [u32 len][4-byte prefix][u32
// buffer index][u32 offset].
void decode_varbinview(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    if (!node.metadata.empty()) fail("vortex.varbinview has metadata");
    if (node.buffers.empty()) fail("vortex.varbinview has no buffers");
    if (node.children.size() > 1) fail("vortex.varbinview has " + std::to_string(node.children.size()) + " children");
    const size_t ndata = node.buffers.size() - 1;
    std::vector<std::string_view> data(ndata);
    for (size_t i = 0; i < ndata; ++i) data[i] = node_buffer(c, node, i);
    const std::string_view views = node_buffer(c, node, ndata);
    if (views.size() != len * 16) fail("vortex.varbinview has " + std::to_string(views.size()) + " view bytes for " + std::to_string(len) + " rows");
    const auto* v = reinterpret_cast<const uint8_t*>(views.data());
    for (uint64_t i = b; i < e; ++i) {
        const uint8_t* view = v + 16 * i;
        uint32_t n;
        std::memcpy(&n, view, 4);
        if (n <= 12) {
            out.str->put(pos + i - b, view + 4, n);
            continue;
        }
        uint32_t index, offset;
        std::memcpy(&index, view + 8, 4);
        std::memcpy(&offset, view + 12, 4);
        if (index >= ndata || offset > data[index].size() || data[index].size() - offset < n)
            fail("a vortex.varbinview view points outside its data buffers");
        out.str->put(pos + i - b, reinterpret_cast<const uint8_t*>(data[index].data()) + offset, n);
    }
    decode_validity(c, node.children.empty() ? nullptr : &node.children[0], dtype, len, b, e, out, pos);
}

// Rows [b, e) of a string array stored as offsets into one byte buffer: row i is
// bytes[offsets[i], offsets[i + 1]). `offsets` holds the e - b + 1 boundaries.
void put_offset_strings(const std::vector<uint64_t>& offsets, std::string_view bytes, Out out, uint64_t pos, const char* what) {
    for (uint64_t i = 0; i + 1 < offsets.size(); ++i) {
        if (offsets[i + 1] < offsets[i] || offsets[i + 1] > bytes.size()) fail(std::string(what) + " offsets are out of order or outside their bytes");
        out.str->put(pos + i, reinterpret_cast<const uint8_t*>(bytes.data()) + offsets[i], offsets[i + 1] - offsets[i]);
    }
}

void decode_varbin(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    expect_counts(c, node, 1, 1, 2);
    PType offsets_ptype = PType::U8;   // proto3 default
    ProtoReader r(node.metadata);
    uint32_t field, wire;
    while (r.next(field, wire)) {
        if (field == 1 && wire == 0) offsets_ptype = proto_ptype(r.varint(), "vortex.varbin metadata");
        else r.skip(wire);
    }
    const std::vector<uint64_t> offsets = decode_uints(c, node.children[0], offsets_ptype, len + 1, b, e + 1, "vortex.varbin offsets");
    put_offset_strings(offsets, node_buffer(c, node, 0), out, pos, "vortex.varbin");
    decode_validity(c, node.children.size() == 2 ? &node.children[1] : nullptr, dtype, len, b, e, out, pos);
}

// FSST (fsst-rs): up to 255 symbols of 1..8 bytes (each stored as a little-endian u64), and
// per-row code bytes where 255 escapes the next byte as a literal.
void decode_fsst(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    if (node.buffers.size() == 2) fail("the legacy two-buffer vortex.fsst layout is not implemented yet");
    expect_counts(c, node, 3, 2, 3);
    PType lengths_ptype = PType::U8, offsets_ptype = PType::U8;   // proto3 defaults
    ProtoReader r(node.metadata);
    uint32_t field, wire;
    while (r.next(field, wire)) {
        if (field == 1 && wire == 0) lengths_ptype = proto_ptype(r.varint(), "vortex.fsst metadata");
        else if (field == 2 && wire == 0) offsets_ptype = proto_ptype(r.varint(), "vortex.fsst metadata");
        else r.skip(wire);
    }
    const std::string_view symbols = node_buffer(c, node, 0);
    const std::string_view lengths_buf = node_buffer(c, node, 1);
    const std::string_view codes = node_buffer(c, node, 2);
    const size_t nsym = lengths_buf.size();
    if (symbols.size() != nsym * 8 || nsym > 255) fail("vortex.fsst has a malformed symbol table");
    for (size_t i = 0; i < nsym; ++i)
        if (lengths_buf[i] < 1 || lengths_buf[i] > 8) fail("a vortex.fsst symbol has length " + std::to_string(static_cast<int>(lengths_buf[i])));
    const std::vector<uint64_t> offsets = decode_uints(c, node.children[1], offsets_ptype, len + 1, b, e + 1, "vortex.fsst code offsets");
    const std::vector<uint64_t> lengths = decode_uints(c, node.children[0], lengths_ptype, len, b, e, "vortex.fsst lengths");
    uint64_t total = 0;
    for (uint64_t l : lengths) total += l;
    const auto* sym = reinterpret_cast<const uint8_t*>(symbols.data());
    const auto* sym_len = reinterpret_cast<const uint8_t*>(lengths_buf.data());
    const auto* code = reinterpret_cast<const uint8_t*>(codes.data());
    for (uint64_t i = 0; i + 1 < offsets.size(); ++i)
        if (offsets[i + 1] < offsets[i]) fail("vortex.fsst code offsets are out of order");
    if (offsets.back() > codes.size()) fail("vortex.fsst code offsets lie outside its codes");
    // As the reference decodes: the range's codes are one contiguous run, decoded back to back
    // (every symbol is stored in 8 bytes, so each code is one fixed 8-byte copy), then cut into
    // rows by their stored lengths. The bytes written must equal the stored total. An escape at
    // a row's end would run into the next row's codes, which the stored lengths then catch.
    draken::AppendBuffer<uint8_t>& arena = *out.str->arena;
    const size_t start = arena.size();
    if (start + total > UINT32_MAX) fail("a batch's string bytes exceed 4 GiB");
    uint8_t* dst = arena.extend(total + 8);   // + 8: the last symbol's fixed copy
    if (const char* why = rugo_fsst::decode(sym, sym_len, nsym, code + offsets.front(), offsets.back() - offsets.front(), dst, total))
        fail(why);
    arena.resize_uninit(start + total);
    out.str->slots_for_run(pos, start, lengths);
    decode_validity(c, node.children.size() == 3 ? &node.children[2] : nullptr, dtype, len, b, e, out, pos);
}

// Every token of one OnPair range, back to back from `dst`: one fixed 16-byte copy per token,
// as the onpair crate decodes. Returns the bytes written.
template <typename C>
size_t onpair_tokens(const C* codes, uint64_t ncodes, const uint32_t* tok, uint64_t dict_size, const uint8_t* dict,
                     uint8_t* dst, size_t room) {
    size_t w = 0;
    for (uint64_t k = 0; k < ncodes; ++k) {
        const uint64_t t = codes[k];
        if (t >= dict_size) fail("a vortex.onpair code is outside its token dictionary");
        const uint32_t n = tok[t + 1] - tok[t];
        if (w + n > room) fail("vortex.onpair codes decode to more bytes than its stored lengths");
        std::memcpy(dst + w, dict + tok[t], 16);
        w += n;
    }
    return w;
}

// OnPair (onpair 0.4.1): token t is dict_bytes[dict_offsets[t], dict_offsets[t + 1]), 1..16
// bytes; row i is the concatenation of the tokens codes[codes_offsets[i], codes_offsets[i + 1]).
void decode_onpair(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    if (node.buffers.size() != 1) fail("vortex.onpair expects 1 buffer");
    if (node.children.size() != 4 && node.children.size() != 5) fail("vortex.onpair has " + std::to_string(node.children.size()) + " children");
    uint64_t dict_size = 0, codes_len = 0;
    PType lengths_ptype = PType::U8, dict_offsets_ptype = PType::U8, codes_ptype = PType::U8, codes_offsets_ptype = PType::U8;   // proto3 defaults
    ProtoReader r(node.metadata);
    uint32_t field, wire;
    while (r.next(field, wire)) {
        if (wire != 0) { r.skip(wire); continue; }
        const uint64_t v = r.varint();
        switch (field) {
            case 1: lengths_ptype = proto_ptype(v, "vortex.onpair metadata"); break;
            case 3: dict_size = v; break;
            case 4: codes_len = v; break;
            case 5: dict_offsets_ptype = proto_ptype(v, "vortex.onpair metadata"); break;
            case 6: codes_ptype = proto_ptype(v, "vortex.onpair metadata"); break;
            case 7: codes_offsets_ptype = proto_ptype(v, "vortex.onpair metadata"); break;
            default: break;
        }
    }
    const std::string_view dict_bytes = node_buffer(c, node, 0);
    if (dict_bytes.size() > UINT32_MAX) fail("vortex.onpair token bytes exceed 4 GiB");
    // shortcut: the token offsets are decoded again for every range; they are one entry per
    // token (a few thousand). Decode once per array if a profile shows it.
    const std::vector<uint64_t> tok64 = decode_uints(c, node.children[0], dict_offsets_ptype, dict_size + 1, 0, dict_size + 1, "vortex.onpair token offsets");
    std::vector<uint32_t> tok(dict_size + 1);
    for (uint64_t t = 0; t <= dict_size; ++t) {
        if (t < dict_size && (tok64[t + 1] <= tok64[t] || tok64[t + 1] - tok64[t] > 16)) fail("vortex.onpair has a malformed token dictionary");
        if (tok64[t] > dict_bytes.size()) fail("vortex.onpair has a malformed token dictionary");
        tok[t] = static_cast<uint32_t>(tok64[t]);
    }
    const std::vector<uint64_t> row_codes = decode_uints(c, node.children[2], codes_offsets_ptype, len + 1, b, e + 1, "vortex.onpair code offsets");
    const uint64_t first = row_codes.front(), last = row_codes.back();
    if (last < first || last > codes_len) fail("vortex.onpair code offsets are out of order or outside its codes");
    // Decoded as the reference does: the range's codes are one contiguous run of tokens, so
    // they decode back to back with no per-row work, and the rows' stored lengths then cut
    // that run into rows. The bytes written must equal the stored total.
    const std::vector<uint64_t> lengths = decode_uints(c, node.children[3], lengths_ptype, len, b, e, "vortex.onpair lengths");
    uint64_t total = 0;
    for (uint64_t l : lengths) total += l;
    // tokens are at most 16 bytes: with 16 bytes of padding each one is a single fixed copy
    std::vector<uint8_t> d(dict_bytes.size() + 16, 0);
    std::memcpy(d.data(), dict_bytes.data(), dict_bytes.size());
    if (!ptype_is_int(codes_ptype) || ptype_is_signed(codes_ptype)) fail("vortex.onpair codes are not unsigned integers");
    Temp codes(primitive(codes_ptype, false), last - first, false);
    decode(c, node.children[1], primitive(codes_ptype, false), codes_len, first, last, codes.out(), 0);
    draken::AppendBuffer<uint8_t>& arena = *out.str->arena;
    const size_t start = arena.size();
    if (start + total > UINT32_MAX) fail("a batch's string bytes exceed 4 GiB");
    uint8_t* dst = arena.extend(total + 16);   // + 16: the last token's fixed copy
    const uint64_t ncodes = last - first;
    size_t written;
    switch (codes_ptype) {
        case PType::U8: written = onpair_tokens(codes.values(), ncodes, tok.data(), dict_size, d.data(), dst, total); break;
        case PType::U16: written = onpair_tokens(reinterpret_cast<const uint16_t*>(codes.values()), ncodes, tok.data(), dict_size, d.data(), dst, total); break;
        case PType::U32: written = onpair_tokens(reinterpret_cast<const uint32_t*>(codes.values()), ncodes, tok.data(), dict_size, d.data(), dst, total); break;
        default: written = onpair_tokens(reinterpret_cast<const uint64_t*>(codes.values()), ncodes, tok.data(), dict_size, d.data(), dst, total); break;
    }
    if (written != total) fail("vortex.onpair codes decode to fewer bytes than its stored lengths");
    arena.resize_uninit(start + total);
    out.str->slots_for_run(pos, start, lengths);
    decode_validity(c, node.children.size() == 5 ? &node.children[4] : nullptr, dtype, len, b, e, out, pos);
}

void decode(const Ctx& c, const ArrayNode& node, const DType& dtype, uint64_t len, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    if (b > e || e > len) fail("a row range lies outside its array");
    if (b == e) return;
    if (out.list) return decode_list_rows(c, node, dtype, len, b, e, out, pos);
    const Enc enc = c.encs[node.encoding];
    // encodings whose output is the same for fixed-width and string columns
    switch (enc) {
        case Enc::Constant: expect_counts(c, node, 1, 0, 0); fill_scalar(dtype, parse_scalar(node_buffer(c, node, 0)), e - b, out, pos, "vortex.constant"); return;
        case Enc::Dict: decode_dict(c, node, dtype, len, b, e, out, pos); return;
        case Enc::Sparse: decode_sparse(c, node, dtype, len, b, e, out, pos); return;
        case Enc::RunEnd: decode_runend(c, node, dtype, len, b, e, out, pos); return;
        case Enc::Masked: {
            // a non-nullable child, then an optional validity child
            if (!node.metadata.empty()) fail("vortex.masked has metadata");
            expect_counts(c, node, 0, 1, 2);
            DType child = dtype;
            child.nullable = false;
            if (child.kind == DTypeKind::Extension) child.children[0].nullable = false;
            decode(c, node.children[0], child, len, b, e, out, pos);
            decode_validity(c, node.children.size() == 2 ? &node.children[1] : nullptr, dtype, len, b, e, out, pos);
            return;
        }
        default: break;
    }
    if (is_json(dtype)) {
        if (!out.str) fail("internal: a JSON value decoded to other than text");
        switch (enc) {
            case Enc::Struct: decode_struct(c, node, dtype, len, b, e, out, pos); return;
            case Enc::List: decode_list(c, node, dtype, len, b, e, out, pos); return;
            case Enc::ListView: decode_list_view(c, node, dtype, len, b, e, out, pos); return;
            case Enc::FixedSizeList: decode_fixed_size_list(c, node, dtype, len, b, e, out, pos); return;
            default: break;
        }
        fail("array encoding '" + enc_name(c, node) + "' over a struct column is not implemented yet");
    }
    if (out.str) {
        if (!is_string(dtype)) fail(enc_name(c, node) + " decoded as strings over a non-string dtype");
        switch (enc) {
            case Enc::VarBinView: decode_varbinview(c, node, dtype, len, b, e, out, pos); return;
            case Enc::VarBin: decode_varbin(c, node, dtype, len, b, e, out, pos); return;
            case Enc::Fsst: decode_fsst(c, node, dtype, len, b, e, out, pos); return;
            case Enc::OnPair: decode_onpair(c, node, dtype, len, b, e, out, pos); return;
            default: break;
        }
        fail("array encoding '" + enc_name(c, node) + "' over a string column is not implemented yet");
    }
    switch (enc) {
        case Enc::Primitive: decode_primitive(c, node, dtype, len, b, e, out, pos); return;
        case Enc::Bool: decode_bool(c, node, dtype, len, b, e, out, pos); return;
        case Enc::Sequence: decode_sequence(c, node, dtype, b, e, out, pos); return;
        case Enc::ZigZag: decode_zigzag(c, node, dtype, len, b, e, out, pos); return;
        case Enc::For: decode_for(c, node, dtype, len, b, e, out, pos); return;
        case Enc::BitPacked: decode_bitpacked(c, node, dtype, len, b, e, out, pos); return;
        case Enc::Alp: decode_alp(c, node, dtype, len, b, e, out, pos); return;
        case Enc::AlpRd: decode_alprd(c, node, dtype, len, b, e, out, pos); return;
        case Enc::DateTimeParts: decode_datetimeparts(c, node, dtype, len, b, e, out, pos); return;
        case Enc::Decimal: decode_decimal(c, node, dtype, len, b, e, out, pos); return;
        case Enc::DecimalByteParts: decode_decimal_byte_parts(c, node, dtype, len, b, e, out, pos); return;
        case Enc::Ext:
            if (!node.metadata.empty()) fail("vortex.ext has metadata");
            expect_counts(c, node, 0, 1, 1);
            if (dtype.kind != DTypeKind::Extension) fail("vortex.ext over a non-extension dtype");
            decode(c, node.children[0], dtype.children[0], len, b, e, out, pos);
            return;
        default: break;
    }
    fail("array encoding '" + enc_name(c, node) + "' is not implemented yet");
}

// ── layouts ─────────────────────────────────────────────────────────────────

struct File {
    const FileTail& tail;
    const std::vector<Enc>& encs;
    const SegmentTable& segments;
};

const uint8_t* segment_at(const FileTail& tail, const SegmentTable& segments, uint32_t i) {
    if (segments.size() != tail.segments.size())
        fail("a segment table of " + std::to_string(segments.size()) + " entries for " + std::to_string(tail.segments.size()) + " segments");
    if (segments[i] == nullptr) fail("segment " + std::to_string(i) + " was not read");
    return segments[i];
}

// The routing of decode_layout, collecting the flat segments a row range reads.
void layout_segments(const FileTail& tail, const Layout& l, uint64_t b, uint64_t e, std::vector<uint32_t>& out) {
    if (b > e || e > l.row_count) fail("a row range lies outside its layout");
    if (b == e) return;
    const std::string& name = tail.layout_specs[l.encoding];
    if (name == "vortex.zoned" || name == "vortex.stats") {
        if (l.children.size() != 2) fail(name + " has " + std::to_string(l.children.size()) + " children, not 2");
        layout_segments(tail, l.children[0], b, e, out);
        return;
    }
    if (name == "vortex.chunked") {
        uint64_t start = 0;
        for (const Layout& chunk : l.children) {
            const uint64_t stop = start + chunk.row_count;
            if (stop > b && start < e) layout_segments(tail, chunk, std::max(b, start) - start, std::min(e, stop) - start, out);
            start = stop;
        }
        return;
    }
    if (name == "vortex.dict") {
        if (l.children.size() != 2) fail("vortex.dict layout has " + std::to_string(l.children.size()) + " children, not 2");
        layout_segments(tail, l.children[1], b, e, out);
        layout_segments(tail, l.children[0], 0, l.children[0].row_count, out);
        return;
    }
    if (name == "vortex.flat") {
        if (l.segments.size() != 1) fail("vortex.flat has " + std::to_string(l.segments.size()) + " segments, not 1");
        out.push_back(l.segments[0]);
        return;
    }
    if (name == "vortex.struct") {
        for (const Layout& child : l.children) layout_segments(tail, child, b, e, out);
        return;
    }
    fail("layout '" + name + "' is not implemented yet");
}

// vortex.dict, the layout: child 0 holds the values, child 1 one code per row.
DictMeta dict_layout_meta(const Layout& l, const DType& dtype) {
    if (l.children.size() != 2) fail("vortex.dict layout has " + std::to_string(l.children.size()) + " children, not 2");
    DictMeta m;
    m.values_len = l.children[0].row_count;
    m.codes_nullable = dtype.nullable;
    ProtoReader r(l.metadata);
    uint32_t field, wire;
    while (r.next(field, wire)) {
        if (field == 1 && wire == 0) m.codes_ptype = proto_ptype(r.varint(), "vortex.dict layout metadata");
        else if (field == 2 && wire == 0) m.codes_nullable = r.varint() != 0;
        else r.skip(wire);
    }
    if (!ptype_is_int(m.codes_ptype)) fail("vortex.dict layout codes are not integers");
    if (l.children[1].row_count != l.row_count) fail("vortex.dict layout's codes have the wrong row count");
    return m;
}

void decode_layout(const File& f, const Layout& l, const DType& dtype, uint64_t b, uint64_t e, Out out, uint64_t pos) {
    if (b > e || e > l.row_count) fail("a row range lies outside its layout");
    if (b == e) return;
    const std::string& name = f.tail.layout_specs[l.encoding];
    if (name == "vortex.zoned" || name == "vortex.stats") {
        // child 0 is the data, child 1 the zone table (read for pruning, not for rows)
        if (l.children.size() != 2) fail(name + " has " + std::to_string(l.children.size()) + " children, not 2");
        if (l.children[0].row_count != l.row_count) fail(name + "'s data child has the wrong row count");
        decode_layout(f, l.children[0], dtype, b, e, out, pos);
        return;
    }
    if (name == "vortex.chunked") {
        if (!l.metadata.empty()) fail("vortex.chunked has metadata");
        uint64_t start = 0;
        for (const Layout& chunk : l.children) {
            const uint64_t stop = start + chunk.row_count;
            if (stop > b && start < e) {
                const uint64_t lo = std::max(b, start), hi = std::min(e, stop);
                decode_layout(f, chunk, dtype, lo - start, hi - start, out, pos + (lo - b));
            }
            start = stop;
        }
        if (start != l.row_count) fail("vortex.chunked's chunks do not add up to its row count");
        return;
    }
    if (name == "vortex.dict") {
        const auto [nvalues, codes_ptype, codes_nullable] = dict_layout_meta(l, dtype);
        const uint64_t n = e - b;
        Temp codes(primitive(codes_ptype, codes_nullable), n, codes_nullable);
        decode_layout(f, l.children[1], primitive(codes_ptype, codes_nullable), b, e, codes.out(), 0);
        std::vector<uint64_t> code = widen(codes, codes_ptype, n, "vortex.dict layout codes");
        std::vector<uint8_t> code_valid;
        if (codes_nullable) code_valid.assign(codes.valid_bits(), codes.valid_bits() + (n + 7) / 8);
        // shortcut: the values are decoded again for every range; the design (§5.2) decodes
        // them once per column per file. Do that when a profile of reference files shows it.
        Temp values(dtype, nvalues, dtype.nullable);
        decode_layout(f, l.children[0], dtype, 0, nvalues, values.out(), 0);
        gather(code, code_valid, values, dtype, out, pos, "vortex.dict layout");
        return;
    }
    if (name == "vortex.flat") {
        if (l.segments.size() != 1) fail("vortex.flat has " + std::to_string(l.segments.size()) + " segments, not 1");
        const SegmentSpec& s = f.tail.segments[l.segments[0]];
        const uint8_t* segment = segment_at(f.tail, f.segments, l.segments[0]);
        const FlatArray flat = parse_flat_segment(segment, s.length, f.tail.array_specs.size());
        const Ctx c{f.tail, f.encs, segment, flat};
        decode(c, flat.root, dtype, l.row_count, b, e, out, pos);
        return;
    }
    if (name == "vortex.struct") {
        // children [validity, when the struct is nullable; then one per field]
        if (dtype.kind != DTypeKind::Struct) fail("vortex.struct layout over a non-struct dtype");
        const size_t skip = dtype.nullable ? 1 : 0, nf = dtype.children.size();
        if (l.children.size() != nf + skip) fail("vortex.struct layout does not have one child per field");
        for (const Layout& child : l.children)
            if (child.row_count != l.row_count) fail("vortex.struct layout child has the wrong row count");
        const uint64_t n = e - b;
        std::vector<JsonPart> fields;
        fields.reserve(nf);
        for (size_t k = 0; k < nf; ++k) {
            fields.emplace_back(dtype.children[k], n);
            decode_layout(f, l.children[skip + k], dtype.children[k], b, e, fields.back().out(), 0);
        }
        std::vector<uint8_t> valid((n + 7) / 8, 0xFF);
        if (skip) decode_layout(f, l.children[0], bool_dtype(), b, e, Out{valid.data(), nullptr, nullptr}, 0);
        put_struct_rows(dtype, fields, valid, n, out, pos);
        return;
    }
    fail("layout '" + name + "' is not implemented yet");
}

std::string column_kind(const DType& d, avro::AvroColumn& col);

// Why a struct column, or a list holding structs, is not read as JSON text; empty when it is:
// every leaf is one column_kind admits.
std::string json_refusal(const DType& d) {
    if (d.kind == DTypeKind::Struct) {
        if (d.names.size() != d.children.size()) return "a struct dtype whose names do not match its fields";
        for (size_t k = 0; k < d.children.size(); ++k) {
            const std::string why = json_refusal(d.children[k]);
            if (!why.empty()) return "struct field '" + d.names[k] + "': " + why;
        }
        return {};
    }
    if (d.kind == DTypeKind::List || d.kind == DTypeKind::FixedSizeList) return json_refusal(d.children[0]);
    avro::AvroColumn leaf;
    return column_kind(d, leaf);
}

// The Draken form of a top-level column's dtype into `col`; an empty string, or the refusal.
std::string column_kind(const DType& d, avro::AvroColumn& col) {
    using avro::OutKind;
    if (d.kind == DTypeKind::Bool) { col.kind = OutKind::Raw; col.type = DRAKEN_BOOL; return {}; }
    if (d.kind == DTypeKind::Utf8) { col.kind = OutKind::String; col.type = DRAKEN_VARCHAR; return {}; }
    if (d.kind == DTypeKind::Binary) { col.kind = OutKind::String; col.type = DRAKEN_VARBINARY; return {}; }
    if (d.kind == DTypeKind::Primitive) {
        static const DrakenType map[] = {DRAKEN_UINT8, DRAKEN_UINT16, DRAKEN_UINT32, DRAKEN_UINT64,
                                         DRAKEN_INT8, DRAKEN_INT16, DRAKEN_INT32, DRAKEN_INT64,
                                         DRAKEN_INT64 /* f16: refused below */, DRAKEN_FLOAT32, DRAKEN_FLOAT64};
        if (d.ptype == PType::F16) return "an f16 column has no Draken type";
        col.kind = OutKind::Raw;
        col.type = map[static_cast<uint8_t>(d.ptype)];
        return {};
    }
    if (is_json(d)) {
        const std::string why = json_refusal(d);
        if (!why.empty()) return why;
        col.kind = OutKind::String;
        col.type = DRAKEN_NVARCHAR;
        return {};
    }
    if (d.kind == DTypeKind::List || d.kind == DTypeKind::FixedSizeList) {
        // ARRAY: the elements draken's array vectors carry (integers, floats, bool, strings),
        // or lists of them to any depth.
        const DType* e = &d.children[0];
        while (e->kind == DTypeKind::List || e->kind == DTypeKind::FixedSizeList) e = &e->children[0];
        avro::AvroColumn element;
        const std::string why = column_kind(*e, element);
        if (!why.empty()) return "a list whose elements are not decoded: " + why;
        if (element.kind != OutKind::String && (element.kind != OutKind::Raw || e->kind == DTypeKind::Extension))
            return "a list of " + (e->kind == DTypeKind::Extension ? "'" + e->ext_id + "'" : std::string("decimal")) +
                   " values is not implemented yet";
        col.kind = OutKind::Array;
        col.type = DRAKEN_ARRAY;
        col.child_type = element.type;
        return {};
    }
    if (d.kind == DTypeKind::Decimal) {
        if (d.precision < 1 || d.precision > 38)
            return "a decimal column of precision " + std::to_string(d.precision) + " has no Draken type";
        if (d.scale < 0 || d.scale > d.precision)
            return "a decimal column of scale " + std::to_string(d.scale) + " has no Draken type";
        col.kind = d.precision <= 18 ? OutKind::Decimal64 : OutKind::Decimal128;
        col.type = d.precision <= 18 ? DRAKEN_DECIMAL : DRAKEN_DECIMAL128;
        col.precision = d.precision;
        col.scale = static_cast<uint8_t>(d.scale);
        return {};
    }
    if (d.kind == DTypeKind::Extension) {
        const DType& storage = d.children[0];
        // Extension metadata (observed from vortex-data 0.97.0): byte 0 is the TimeUnit,
        // 0 ns, 1 us, 2 ms, 3 s, 4 days; a timestamp follows it with a u16 time-zone length
        // and the zone name.
        const std::string& m = d.ext_metadata;
        if (d.ext_id == "vortex.date") {
            if (m.size() == 1 && m[0] == 4 && storage.kind == DTypeKind::Primitive && storage.ptype == PType::I32) {
                col.kind = OutKind::Raw;
                col.type = DRAKEN_DATE32;
                return {};
            }
            return "a vortex.date column stored in other than i32 days is not implemented yet";
        }
        if (d.ext_id == "vortex.timestamp") {
            if (m.size() < 3 || storage.kind != DTypeKind::Primitive || storage.ptype != PType::I64)
                return "a vortex.timestamp column has malformed metadata";
            uint16_t tz_len;
            std::memcpy(&tz_len, m.data() + 1, 2);
            if (m.size() != 3u + tz_len) return "a vortex.timestamp column has malformed metadata";
            // The stored ticks are UTC instants in the column's unit; a time zone only says how to
            // display them, as Parquet's isAdjustedToUTC, so any zone reads as the same instants.
            if (static_cast<uint8_t>(m[0]) > 3) return "a vortex.timestamp column has an unknown time unit";
            col.time_unit = static_cast<uint8_t>(m[0]);
            col.kind = OutKind::Timestamp;
            col.type = DRAKEN_TIMESTAMP64;
            return {};
        }
        return "extension type '" + d.ext_id + "' is not implemented yet";
    }
    static const char* kinds[] = {"", "null", "bool", "primitive", "decimal", "utf8", "binary", "struct",
                                  "list", "extension", "fixed_size_list", "variant", "union", "map", "fixed_size_binary"};
    return std::string("a ") + kinds[static_cast<uint8_t>(d.kind)] + " column is not implemented yet";
}

}  // namespace

int column_draken_type(const DType& dtype, std::string& refusal, ColumnInfo& info) {
    avro::AvroColumn col;
    refusal = column_kind(dtype, col);
    info = ColumnInfo{col.time_unit, col.precision, col.scale, 0, -1};
    if (refusal.empty() && col.kind == avro::OutKind::Array) {
        const DType* e = &dtype;
        for (; e->kind == DTypeKind::List || e->kind == DTypeKind::FixedSizeList; e = &e->children[0]) ++info.array_depth;
        info.element_type = static_cast<int>(col.child_type);
    }
    return refusal.empty() ? static_cast<int>(col.type) : -1;
}

namespace {

// The layout of top-level field `field` of the file's root struct.
const Layout& field_layout(const FileTail& tail, size_t field) {
    const DType& root = tail.dtype;
    if (root.kind != DTypeKind::Struct) fail("the file's dtype is not a struct");
    if (field >= root.children.size()) fail("field " + std::to_string(field) + " of " + std::to_string(root.children.size()));
    const Layout& top = tail.layout;
    if (tail.layout_specs[top.encoding] != "vortex.struct") fail("the root layout is not vortex.struct");
    const size_t skip = root.nullable ? 1 : 0;   // a nullable struct's child 0 is its validity
    if (top.children.size() != root.children.size() + skip) fail("the root layout does not have one child per field");
    return top.children[field + skip];
}

std::vector<Enc> encodings_of(const FileTail& tail) {
    std::vector<Enc> encs;
    encs.reserve(tail.array_specs.size());
    for (const std::string& id : tail.array_specs) encs.push_back(enc_of(id));
    return encs;
}

}  // namespace

SegmentTable whole_file_segments(const FileTail& tail, const uint8_t* file, size_t file_size) {
    SegmentTable out(tail.segments.size());
    for (size_t i = 0; i < out.size(); ++i) {
        const SegmentSpec& s = tail.segments[i];
        if (s.offset > file_size || file_size - s.offset < s.length) fail("segment " + std::to_string(i) + " lies outside the file");
        out[i] = file + s.offset;
    }
    return out;
}

void column_segments(const FileTail& tail, size_t field, uint64_t begin, uint64_t end, std::vector<uint32_t>& out) {
    if (begin > end || end > tail.row_count()) fail("rows [" + std::to_string(begin) + ", " + std::to_string(end) + ") lie outside the file");
    layout_segments(tail, field_layout(tail, field), begin, end, out);
}

namespace {

template <typename T>
T* draken_copy(const std::vector<T>& v) {
    void* p = draken_malloc(v.empty() ? 1 : v.size() * sizeof(T));
    if (p == nullptr) fail("out of memory");
    if (!v.empty()) std::memcpy(p, v.data(), v.size() * sizeof(T));
    return static_cast<T*>(p);
}

// A decoded list level into the array carrier `col` (kind Array, rows and validity already set):
// its offsets, then its elements - the next level as `child_col`, or the leaf values.
void take_list(ListLevel& lvl, avro::AvroColumn& col) {
    col.offsets = draken_copy(lvl.offsets);
    col.child_length = static_cast<uint32_t>(lvl.elements());
    uint8_t* element_valid = lvl.element->nullable ? draken_copy(lvl.element_valid) : nullptr;
    if (lvl.child) {
        col.child_type = DRAKEN_ARRAY;
        col.child_col = std::make_unique<avro::AvroColumn>();
        avro::AvroColumn& inner = *col.child_col;
        inner.kind = avro::OutKind::Array;
        inner.type = DRAKEN_ARRAY;
        inner.length = col.child_length;
        inner.validity = element_valid;
        take_list(*lvl.child, inner);
        return;
    }
    col.child_validity = element_valid;
    avro::AvroColumn leaf;
    column_kind(*lvl.element, leaf);   // admitted by the column's own column_kind
    col.child_type = leaf.type;
    if (is_string(*lvl.element)) {
        col.slots = draken_copy(lvl.slots);
        col.arena_len = lvl.arena.size();
        col.arena = lvl.arena.release();
    } else {
        col.data = draken_copy(lvl.values);
    }
}

// `col.validity` with no bits past the last row, or freed and NULL when every row is valid.
void settle_validity(avro::AvroColumn& col) {
    if (col.validity == nullptr) return;
    const uint64_t n = col.length;
    const size_t bitmap_bytes = (n + 7) / 8;
    if (n & 7) col.validity[bitmap_bytes - 1] &= static_cast<uint8_t>((1u << (n & 7)) - 1);
    bool all_valid = true;
    for (size_t i = 0; i + 1 < bitmap_bytes && all_valid; ++i) all_valid = col.validity[i] == 0xFF;
    if (all_valid && bitmap_bytes > 0) {
        const uint8_t last = (n & 7) ? static_cast<uint8_t>((1u << (n & 7)) - 1) : 0xFF;
        all_valid = col.validity[bitmap_bytes - 1] == last;
    }
    if (all_valid) {
        draken_free(col.validity);
        col.validity = nullptr;
    }
}

}  // namespace

avro::AvroColumn decode_column(const FileTail& tail, const SegmentTable& segments,
                               size_t field, uint64_t begin, uint64_t end) {
    const Layout& layout = field_layout(tail, field);
    if (begin > end || end > tail.row_count()) fail("rows [" + std::to_string(begin) + ", " + std::to_string(end) + ") lie outside the file");
    const std::vector<Enc> encs = encodings_of(tail);
    const DType& dtype = tail.dtype.children[field];
    avro::AvroColumn col;
    const std::string refusal = column_kind(dtype, col);
    if (!refusal.empty()) fail(refusal);
    const uint64_t n = end - begin;
    const size_t bitmap_bytes = (n + 7) / 8;
    col.length = static_cast<uint32_t>(n);
    if (n != col.length) fail("a row range of more than 2^32 rows");
    draken::AppendBuffer<uint8_t> arena;
    StrSink sink{nullptr, &arena};
    Out out{nullptr, nullptr, nullptr};
    std::unique_ptr<ListLevel> list;
    if (col.kind == avro::OutKind::Array) {
        list = std::make_unique<ListLevel>(dtype.children[0]);
        out.list = list.get();
    } else if (col.kind == avro::OutKind::String) {
        // not zeroed: every string decoder writes the slot of every row in its range
        col.slots = static_cast<DrakenStringSlot*>(draken_malloc((n ? n : 1) * sizeof(DrakenStringSlot)));
        if (col.slots == nullptr) fail("out of memory");
        sink.slots = col.slots;
        out.str = &sink;
    } else if (dtype.kind == DTypeKind::Bool) {
        col.data = draken_calloc(bitmap_bytes ? bitmap_bytes : 1, 1);
        if (col.data == nullptr) fail("out of memory");
        out.values = static_cast<uint8_t*>(col.data);
    } else {
        const DType& phys = dtype.kind == DTypeKind::Extension ? dtype.children[0] : dtype;
        col.data = draken_malloc(n ? n * value_width(phys) : 1);
        if (col.data == nullptr) fail("out of memory");
        out.values = static_cast<uint8_t*>(col.data);
    }
    if (dtype.nullable) {
        col.validity = static_cast<uint8_t*>(draken_malloc(bitmap_bytes ? bitmap_bytes : 1));
        if (col.validity == nullptr) fail("out of memory");
        std::memset(col.validity, 0xFF, bitmap_bytes);
        out.valid = col.validity;
    }

    const File f{tail, encs, segments};
    decode_layout(f, layout, dtype, begin, end, out, 0);
    if (list) {
        if (list->rows() != n) fail("internal: a list column decoded " + std::to_string(list->rows()) + " of " + std::to_string(n) + " rows");
        take_list(*list, col);
    }

    if (out.str) {
        col.arena_len = arena.size();
        col.arena = arena.release();
    }
    settle_validity(col);
    return col;
}

namespace {

// The dictionary column of `col.length` rows: `decode_codes` and `decode_values` fill an Out with
// every row's code and every value. A row is null when its code is, or its value is. False, with
// nothing decoded, when the dictionary does not compress these rows.
template <typename CodesFn, typename ValuesFn>
bool take_dictionary(const DictMeta& m, const DType& dtype, CodesFn&& decode_codes, ValuesFn&& decode_values, avro::AvroColumn& col) {
    const uint64_t n = col.length, nvalues = m.values_len;
    if (nvalues == 0 || nvalues >= n || ptype_is_signed(m.codes_ptype)) return false;

    draken::AppendBuffer<uint8_t> arena;
    StrSink sink{nullptr, &arena};
    std::vector<uint8_t> value_valid(dtype.nullable ? (nvalues + 7) / 8 : 0, 0xFF);
    Out values{nullptr, value_valid.empty() ? nullptr : value_valid.data(), nullptr};
    if (is_string(dtype)) {
        col.slots = static_cast<DrakenStringSlot*>(draken_malloc(nvalues * sizeof(DrakenStringSlot)));
        if (col.slots == nullptr) fail("out of memory");
        sink.slots = col.slots;
        values.str = &sink;
    } else {
        const DType& phys = dtype.kind == DTypeKind::Extension ? dtype.children[0] : dtype;
        col.data = draken_malloc(nvalues * value_width(phys));
        if (col.data == nullptr) fail("out of memory");
        values.values = static_cast<uint8_t*>(col.data);
    }
    decode_values(values);
    if (values.str) {
        col.arena_len = arena.size();
        col.arena = arena.release();
    }

    Temp codes(primitive(m.codes_ptype, m.codes_nullable), n, m.codes_nullable);
    decode_codes(codes.out());
    if (m.codes_nullable && !dtype.nullable) fail("vortex.dict has nullable codes over a non-nullable dtype");
    col.codes = static_cast<uint32_t*>(draken_malloc(n * sizeof(uint32_t)));
    if (col.codes == nullptr) fail("out of memory");
    each_width(ptype_width(m.codes_ptype), [&](auto t) {
        using T = decltype(t);
        const T* src = reinterpret_cast<const T*>(codes.values());
        bool outside = false;
        if (m.codes_nullable) {   // a null row's code means nothing: 0, so every code is a value
            for (uint64_t i = 0; i < n; ++i) {
                const T v = codes.valid(i) ? src[i] : T{0};
                outside |= v >= nvalues;
                col.codes[i] = static_cast<uint32_t>(v);
            }
        } else {
            for (uint64_t i = 0; i < n; ++i) {
                outside |= src[i] >= nvalues;
                col.codes[i] = static_cast<uint32_t>(src[i]);
            }
        }
        if (outside) fail("a vortex.dict code is outside its " + std::to_string(nvalues) + " values");
    });
    col.dict_len = static_cast<uint32_t>(nvalues);

    if (dtype.nullable) {
        const size_t bitmap_bytes = (n + 7) / 8;
        col.validity = static_cast<uint8_t*>(draken_malloc(bitmap_bytes));
        if (col.validity == nullptr) fail("out of memory");
        if (m.codes_nullable) std::memcpy(col.validity, codes.valid_bits(), bitmap_bytes);
        else std::memset(col.validity, 0xFF, bitmap_bytes);
        bool null_value = false;
        for (uint64_t v = 0; v < nvalues && !null_value; ++v) null_value = !get_bit(value_valid.data(), v);
        if (null_value)
            for (uint64_t i = 0; i < n; ++i)
                if (!get_bit(value_valid.data(), col.codes[i])) put_bit(col.validity, i, false);
        settle_validity(col);
    }
    return true;
}

}  // namespace

bool decode_dictionary_column(const FileTail& tail, const SegmentTable& segments,
                              size_t field, uint64_t begin, uint64_t end, avro::AvroColumn& out) {
    const Layout* l = &field_layout(tail, field);
    const DType& dtype = tail.dtype.children[field];
    if (!is_string(dtype) && dtype.kind != DTypeKind::Primitive && dtype.kind != DTypeKind::Extension) return false;
    avro::AvroColumn col;
    if (!column_kind(dtype, col).empty()) return false;
    if (begin >= end || end - begin > UINT32_MAX) return false;
    col.length = static_cast<uint32_t>(end - begin);

    // down to the one layout holding every row; anything malformed is left for decode_column to refuse
    uint64_t b = begin, e = end;
    for (;;) {
        if (e > l->row_count) return false;
        const std::string& name = tail.layout_specs[l->encoding];
        if (name == "vortex.zoned" || name == "vortex.stats") {
            if (l->children.size() != 2 || l->children[0].row_count != l->row_count) return false;
            l = &l->children[0];
        } else if (name == "vortex.chunked") {
            const Layout* holder = nullptr;
            uint64_t start = 0, holder_start = 0;
            for (const Layout& chunk : l->children) {
                if (b >= start && e <= start + chunk.row_count) { holder = &chunk; holder_start = start; }
                start += chunk.row_count;
            }
            if (holder == nullptr || start != l->row_count || !l->metadata.empty()) return false;
            l = holder;
            b -= holder_start;
            e -= holder_start;
        } else {
            break;
        }
    }

    const std::vector<Enc> encs = encodings_of(tail);
    const std::string& name = tail.layout_specs[l->encoding];
    if (name == "vortex.dict") {
        const DictMeta m = dict_layout_meta(*l, dtype);
        const File f{tail, encs, segments};
        if (!take_dictionary(m, dtype,
                [&](Out o) { decode_layout(f, l->children[1], primitive(m.codes_ptype, m.codes_nullable), b, e, o, 0); },
                [&](Out o) { decode_layout(f, l->children[0], dtype, 0, m.values_len, o, 0); }, col))
            return false;
    } else if (name == "vortex.flat" && l->segments.size() == 1) {
        const uint8_t* segment = segment_at(tail, segments, l->segments[0]);
        const FlatArray flat = parse_flat_segment(segment, tail.segments[l->segments[0]].length, tail.array_specs.size());
        const Ctx c{tail, encs, segment, flat};
        const ArrayNode* node = &flat.root;
        const DType* stored = &dtype;
        if (encs[node->encoding] == Enc::Ext) {
            if (!node->metadata.empty() || !node->buffers.empty() || node->children.size() != 1 || dtype.kind != DTypeKind::Extension) return false;
            node = &node->children[0];
            stored = &dtype.children[0];
        }
        if (encs[node->encoding] != Enc::Dict) return false;
        const DictMeta m = dict_array_meta(c, *node, *stored);
        if (!take_dictionary(m, *stored,
                [&](Out o) { decode(c, node->children[0], primitive(m.codes_ptype, m.codes_nullable), l->row_count, b, e, o, 0); },
                [&](Out o) { decode(c, node->children[1], *stored, m.values_len, 0, m.values_len, o, 0); }, col))
            return false;
    } else {
        return false;
    }
    out = std::move(col);
    return true;
}

namespace {

// The storage of a column whose bounds are read as stored integers (integer other than u64,
// date, timestamp), or null.
const DType* int_bounded(const DType& dtype) {
    avro::AvroColumn probe;
    if (!column_kind(dtype, probe).empty()) return nullptr;
    const DType& phys = dtype.kind == DTypeKind::Extension ? dtype.children[0] : dtype;
    if (phys.kind != DTypeKind::Primitive || !ptype_is_int(phys.ptype) || phys.ptype == PType::U64) return nullptr;
    return &phys;
}

}  // namespace

bool column_file_stats(const FileTail& tail, size_t field, FileColumnStats& out) {
    out = FileColumnStats();
    if (tail.field_stats.empty()) return false;
    field_layout(tail, field);   // the field exists
    const DType* phys = int_bounded(tail.dtype.children[field]);
    if (phys == nullptr) return false;
    const FieldStats& f = tail.field_stats[field];
    out.has_null_count = f.has_null_count;
    out.null_count = f.null_count;
    if (f.min_exact && f.max_exact && !f.min.empty() && !f.max.empty()) {
        const Scalar lo = parse_scalar(f.min), hi = parse_scalar(f.max);
        // a null bound: no value in the file
        if (lo.kind != Scalar::Kind::Null && hi.kind != Scalar::Kind::Null) {
            out.min = static_cast<int64_t>(int_bits(lo, phys->ptype, "a file minimum"));
            out.max = static_cast<int64_t>(int_bits(hi, phys->ptype, "a file maximum"));
            out.has_bounds = true;
        }
    }
    return out.has_bounds || out.has_null_count;
}

void zone_segments(const FileTail& tail, size_t field, std::vector<uint32_t>& out) {
    const Layout& l = field_layout(tail, field);
    const std::string& name = tail.layout_specs[l.encoding];
    if (int_bounded(tail.dtype.children[field]) == nullptr || (name != "vortex.zoned" && name != "vortex.stats")) return;
    if (l.children.size() != 2) fail(name + " has " + std::to_string(l.children.size()) + " children, not 2");
    for (const uint32_t s : l.children[1].segments) out.push_back(s);
}

bool column_zone_bounds(const FileTail& tail, const SegmentTable& segments, size_t field, ZoneBounds& out) {
    const Layout& l = field_layout(tail, field);
    const DType& dtype = tail.dtype.children[field];
    const DType* bounded = int_bounded(dtype);
    if (bounded == nullptr) return false;
    const DType& phys = *bounded;
    const std::string& layout_name = tail.layout_specs[l.encoding];
    if (layout_name != "vortex.zoned" && layout_name != "vortex.stats") return false;
    if (l.children.size() != 2) fail(layout_name + " has " + std::to_string(l.children.size()) + " children, not 2");

    uint64_t zone_len = 0;
    size_t naggs = 0, imin = SIZE_MAX, imax = SIZE_MAX, inull = SIZE_MAX;
    bool null_count_nullable = false;
    if (layout_name == "vortex.stats") {
        // The legacy zone table: a u32 zone length, then a bitset of Stat ids (IsConstant 0,
        // IsSorted 1, IsStrictSorted 2, Max 3, Min 4, Sum 5, NullCount 6, UncompressedSize 7,
        // NaNCount 8). One nullable field per set Stat in id order, Max and Min each followed by
        // a *_is_truncated bool; an integer column has no NaNCount field.
        if (l.metadata.size() < 4) fail("vortex.stats metadata is shorter than its zone length");
        zone_len = static_cast<uint64_t>(static_cast<uint8_t>(l.metadata[0])) |
                   static_cast<uint64_t>(static_cast<uint8_t>(l.metadata[1])) << 8 |
                   static_cast<uint64_t>(static_cast<uint8_t>(l.metadata[2])) << 16 |
                   static_cast<uint64_t>(static_cast<uint8_t>(l.metadata[3])) << 24;
        for (size_t bit = 0; bit < (l.metadata.size() - 4) * 8; ++bit) {
            if (!((static_cast<uint8_t>(l.metadata[4 + bit / 8]) >> (bit % 8)) & 1)) continue;
            if (bit > 8) fail("vortex.stats records an unknown Stat id " + std::to_string(bit));
            if (bit == 8) continue;
            if (bit == 3) imax = naggs;
            if (bit == 4) imin = naggs;
            if (bit == 6) inull = naggs;
            naggs += (bit == 3 || bit == 4) ? 2 : 1;
        }
        null_count_nullable = true;
    } else {
        // A version byte (1), then ZonedMetadataProto {1: zone_len, 2: repeated AggregateFn {1: id,
        // 2: options}}; the zone table has one field per aggregate, in this order.
        if (l.metadata.empty() || l.metadata[0] != 1) fail("vortex.zoned metadata has an unknown version");
        ProtoReader r(std::string_view(l.metadata).substr(1));
        uint32_t f, w;
        while (r.next(f, w)) {
            if (f == 1 && w == 0) {
                zone_len = r.varint();
            } else if (f == 2 && w == 2) {
                ProtoReader agg(r.bytes());
                std::string_view id;
                uint32_t af, aw;
                while (agg.next(af, aw)) {
                    if (af == 1 && aw == 2) id = agg.bytes();
                    else agg.skip(aw);
                }
                if (id == "vortex.min") imin = naggs;
                else if (id == "vortex.max") imax = naggs;
                else if (id == "vortex.null_count") inull = naggs;
                ++naggs;
            } else {
                r.skip(w);
            }
        }
    }
    if (zone_len == 0) fail(layout_name + " has a zone length of 0");
    if (imin == SIZE_MAX || imax == SIZE_MAX) return false;
    const uint64_t nzones = (l.row_count + zone_len - 1) / zone_len;
    const Layout& zt = l.children[1];
    if (zt.row_count != nzones) fail(layout_name + "'s zone table has " + std::to_string(zt.row_count) + " zones, not " + std::to_string(nzones));
    if (tail.layout_specs[zt.encoding] != "vortex.flat" || zt.segments.size() != 1)
        fail("a zone table stored as other than one vortex.flat is not implemented yet");
    const SegmentSpec& s = tail.segments[zt.segments[0]];
    const uint8_t* segment = segment_at(tail, segments, zt.segments[0]);
    const FlatArray flat = parse_flat_segment(segment, s.length, tail.array_specs.size());
    const std::vector<Enc> encs = encodings_of(tail);
    const Ctx c{tail, encs, segment, flat};
    // a non-nullable struct: one child per field, no validity child
    if (tail.array_specs[flat.root.encoding] != "vortex.struct") fail("a zone table that is not a vortex.struct array");
    if (flat.root.children.size() != naggs) fail("a zone table has " + std::to_string(flat.root.children.size()) + " fields for " + std::to_string(naggs) + " aggregates");

    DType zd = dtype;   // min and max are the column's dtype, nullable: null for a zone of nulls
    zd.nullable = true;
    if (zd.kind == DTypeKind::Extension) zd.children[0].nullable = true;
    Temp tmin(zd, nzones, true), tmax(zd, nzones, true);
    decode(c, flat.root.children[imin], zd, nzones, 0, nzones, tmin.out(), 0);
    decode(c, flat.root.children[imax], zd, nzones, 0, nzones, tmax.out(), 0);
    out.zone_len = zone_len;
    out.min = as_int64(tmin, phys.ptype, nzones, "zone minima");
    out.max = as_int64(tmax, phys.ptype, nzones, "zone maxima");
    out.has_value.resize(nzones);
    for (uint64_t z = 0; z < nzones; ++z) out.has_value[z] = tmin.valid(z) && tmax.valid(z);
    out.null_count.clear();
    if (inull != SIZE_MAX) {
        // a u64 per zone: non-nullable in vortex.zoned, nullable in vortex.stats
        const DType nd = primitive(PType::U64, null_count_nullable);
        Temp tn(nd, nzones, null_count_nullable);
        decode(c, flat.root.children[inull], nd, nzones, 0, nzones, tn.out(), 0);
        out.null_count = widen(tn, PType::U64, nzones, "zone null counts");
        for (uint64_t z = 0; z < nzones; ++z)
            if (!tn.valid(z)) fail(layout_name + " has a null zone null count");
    }
    return true;
}

}  // namespace rugo::vortex
