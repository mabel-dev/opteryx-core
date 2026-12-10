#pragma once
// rugo/src/vortex/flatbuf.hpp — the FlatBuffers subset a Vortex file's metadata needs.
// Pure C++, header-only, no flatbuffers library (docs/VORTEX_FORMAT_PROPOSAL.md §4).
//
// Every read is bounds-checked against the buffer the table lives in: a truncated or
// corrupt message throws std::runtime_error, never reads outside its buffer. Fields are
// found through the vtable by slot, so a field a newer writer appended costs nothing and
// a field an older writer never wrote reads as absent.

#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string>
#include <string_view>

#if defined(__BYTE_ORDER__) && __BYTE_ORDER__ != __ORDER_LITTLE_ENDIAN__
#error "rugo's Vortex reader loads little-endian FlatBuffers fields directly"
#endif

namespace rugo::vortex {

[[noreturn]] inline void fail(const std::string& msg) { throw std::runtime_error("Vortex: " + msg); }

// One FlatBuffers message: the bytes every offset inside it is checked against.
struct FbBuf {
    const uint8_t* p = nullptr;
    size_t n = 0;

    template <typename T>
    T load(size_t at) const {
        if (at > n || n - at < sizeof(T)) fail("a metadata field lies outside its message");
        T v;
        std::memcpy(&v, p + at, sizeof(T));
        return v;
    }
    void need(size_t at, size_t len) const {
        if (at > n || n - at < len) fail("a metadata vector lies outside its message");
    }
};

// A vector's first element and element count. `at` is an offset into the message.
struct FbVec {
    size_t at = 0;
    uint32_t count = 0;
};

class FbTable {
public:
    FbTable() = default;
    FbTable(FbBuf buf, size_t pos) : buf_(buf), pos_(pos) {
        const int32_t back = buf_.load<int32_t>(pos_);
        // vtable = pos - back; back may be negative (a vtable after its table).
        const int64_t vt = static_cast<int64_t>(pos_) - back;
        if (vt < 0 || static_cast<uint64_t>(vt) > buf_.n) fail("a metadata table's vtable lies outside its message");
        vt_ = static_cast<size_t>(vt);
        vt_len_ = buf_.load<uint16_t>(vt_);
        buf_.need(vt_, vt_len_);
        present_ = true;
    }

    // The message's root table.
    static FbTable root(FbBuf buf) { return FbTable(buf, buf.load<uint32_t>(0)); }

    // False for a default-constructed table: an optional sub-table that is absent.
    bool present() const { return present_; }

    template <typename T>
    T scalar(unsigned slot, T absent) const {
        const size_t off = field(slot);
        return off ? buf_.load<T>(pos_ + off) : absent;
    }
    bool has(unsigned slot) const { return field(slot) != 0; }

    FbTable table(unsigned slot) const {
        const size_t off = field(slot);
        if (!off) return FbTable();
        return FbTable(buf_, follow(pos_ + off));
    }

    // A vector of `elem` byte elements (scalars or inline structs).
    FbVec vec(unsigned slot, size_t elem) const {
        const size_t off = field(slot);
        if (!off) return FbVec{};
        const size_t v = follow(pos_ + off);
        const uint32_t count = buf_.load<uint32_t>(v);
        buf_.need(v + 4, static_cast<size_t>(count) * elem);
        return FbVec{v + 4, count};
    }

    // Element i of a vector of tables (or strings: see string_at).
    FbTable table_at(const FbVec& v, uint32_t i) const { return FbTable(buf_, follow(v.at + 4u * i)); }

    std::string_view bytes(unsigned slot) const {
        const FbVec v = vec(slot, 1);
        return std::string_view(reinterpret_cast<const char*>(buf_.p + v.at), v.count);
    }
    std::string_view string_at(const FbVec& v, uint32_t i) const {
        const size_t s = follow(v.at + 4u * i);
        const uint32_t len = buf_.load<uint32_t>(s);
        buf_.need(s + 4, len);
        return std::string_view(reinterpret_cast<const char*>(buf_.p + s + 4), len);
    }

    const FbBuf& buf() const { return buf_; }

private:
    // The field's offset from the table, 0 when the writer did not store it.
    size_t field(unsigned slot) const {
        if (!present_) return 0;
        const size_t entry = 4 + 2 * static_cast<size_t>(slot);
        if (entry + 2 > vt_len_) return 0;
        return buf_.load<uint16_t>(vt_ + entry);
    }
    // The position a uoffset stored at `at` points to.
    size_t follow(size_t at) const {
        const uint64_t target = static_cast<uint64_t>(at) + buf_.load<uint32_t>(at);
        if (target > buf_.n) fail("a metadata offset points outside its message");
        return static_cast<size_t>(target);
    }

    FbBuf buf_;
    size_t pos_ = 0;
    size_t vt_ = 0;
    uint16_t vt_len_ = 0;
    bool present_ = false;
};

}  // namespace rugo::vortex
