#pragma once
// rugo/src/vortex/proto.hpp — the protobuf wire subset Vortex's per-encoding metadata needs
// (prost messages, and `vortex.scalar.ScalarValue`). Header-only, no protobuf library.
//
// shortcut: rugo/src/orc/orc_proto.hpp has the same wire reader under ORC's error prefix;
// share one reader if the architect wants the two formats to depend on a common header.

#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>

#include "flatbuf.hpp"   // fail()

namespace rugo::vortex {

class ProtoReader {
public:
    explicit ProtoReader(std::string_view msg)
        : p_(reinterpret_cast<const uint8_t*>(msg.data())), end_(p_ + msg.size()) {}

    // The next field's number and wire type; false at the end of the message.
    bool next(uint32_t& field, uint32_t& wire) {
        if (p_ == end_) return false;
        const uint64_t key = varint();
        field = static_cast<uint32_t>(key >> 3);
        wire = static_cast<uint32_t>(key & 7);
        if (field == 0) fail("a metadata message has field number 0");
        return true;
    }

    uint64_t varint() {
        uint64_t v = 0;
        for (unsigned shift = 0; shift < 64; shift += 7) {
            if (p_ == end_) fail("a metadata varint runs past the end of its message");
            const uint8_t b = *p_++;
            v |= static_cast<uint64_t>(b & 0x7f) << shift;
            if ((b & 0x80) == 0) return v;
        }
        fail("a metadata varint is longer than 10 bytes");
    }

    std::string_view bytes() {
        const uint64_t len = varint();
        if (len > static_cast<uint64_t>(end_ - p_)) fail("a metadata field runs past the end of its message");
        std::string_view s(reinterpret_cast<const char*>(p_), static_cast<size_t>(len));
        p_ += len;
        return s;
    }

    template <typename T>
    T fixed() {
        if (static_cast<size_t>(end_ - p_) < sizeof(T)) fail("a metadata field runs past the end of its message");
        T v;
        std::memcpy(&v, p_, sizeof(T));
        p_ += sizeof(T);
        return v;
    }

    bool at_end() const { return p_ == end_; }

    // Skip a field of a type this reader does not read.
    void skip(uint32_t wire) {
        switch (wire) {
            case 0: varint(); return;
            case 1: fixed<uint64_t>(); return;
            case 2: bytes(); return;
            case 5: fixed<uint32_t>(); return;
            default: fail("a metadata message uses unsupported wire type " + std::to_string(wire));
        }
    }

private:
    const uint8_t* p_;
    const uint8_t* end_;
};

// A decoded `vortex.scalar.ScalarValue` (scalar.proto): the fixed-width kinds, and string /
// bytes values as a view into the message.
struct Scalar {
    enum class Kind : uint8_t { Absent, Null, Bool, Int64, Uint64, F32, F64, Bytes, List } kind = Kind::Absent;
    uint64_t bits = 0;       // Bool 0/1; Int64 two's complement; Uint64; F32 / F64 raw IEEE bits
    std::string_view bytes;  // Bytes: a string_value or bytes_value; List: the ListValue message
};

inline Scalar parse_scalar(std::string_view msg) {
    Scalar s;
    ProtoReader r(msg);
    uint32_t field, wire;
    while (r.next(field, wire)) {
        auto set = [&](Scalar::Kind kind, uint32_t want_wire) {
            if (wire != want_wire) fail("a scalar value field " + std::to_string(field) + " has wire type " + std::to_string(wire));
            if (s.kind != Scalar::Kind::Absent) fail("a scalar value sets more than one kind");
            s.kind = kind;
        };
        switch (field) {
            case 1: set(Scalar::Kind::Null, 0); r.varint(); break;
            case 2: set(Scalar::Kind::Bool, 0); s.bits = r.varint() != 0; break;
            case 3: {  // sint64: zigzag
                set(Scalar::Kind::Int64, 0);
                const uint64_t z = r.varint();
                s.bits = (z >> 1) ^ (~(z & 1) + 1);
                break;
            }
            case 4: set(Scalar::Kind::Uint64, 0); s.bits = r.varint(); break;
            case 5: set(Scalar::Kind::F32, 5); s.bits = r.fixed<uint32_t>(); break;
            case 6: set(Scalar::Kind::F64, 1); s.bits = r.fixed<uint64_t>(); break;
            case 7: case 8: set(Scalar::Kind::Bytes, 2); s.bytes = r.bytes(); break;
            case 9: set(Scalar::Kind::List, 2); s.bytes = r.bytes(); break;
            default:
                // f16, variant, union: no column this reader decodes holds them
                fail("a scalar value of kind " + std::to_string(field) + " is not implemented yet");
        }
    }
    return s;
}

// The elements of a List scalar (ListValue: repeated ScalarValue values = 1).
inline std::vector<Scalar> list_scalar_values(const Scalar& list) {
    std::vector<Scalar> values;
    ProtoReader r(list.bytes);
    uint32_t field, wire;
    while (r.next(field, wire)) {
        if (field == 1 && wire == 2) values.push_back(parse_scalar(r.bytes()));
        else r.skip(wire);
    }
    return values;
}

}  // namespace rugo::vortex
