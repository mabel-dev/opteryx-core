#include "deletion_vector.hpp"

#include <cstring>
#include <stdexcept>
#include <string>

#include "compression/stream_decompress.hpp"

namespace rugo::puffin {

namespace {

constexpr uint8_t kMagic[4] = {0xD1, 0xD3, 0x39, 0x64};
// Roaring's portable 32-bit layout (RoaringFormatSpec).
constexpr uint32_t kCookieNoRuns = 12346;
constexpr uint32_t kCookieRuns = 12347;     // low 16 bits; the high 16 are count - 1
constexpr uint32_t kOffsetHeaderMin = 4;    // run cookie: offsets only from 4 containers
constexpr uint32_t kArrayMax = 4096;        // above this a non-run container is a bitset
constexpr size_t kBitsetWords = 1024;

[[noreturn]] void fail(const std::string& why) {
    throw std::runtime_error("deletion vector: " + why);
}

inline uint16_t le16(const uint8_t* p) { return static_cast<uint16_t>(p[0] | (p[1] << 8)); }
inline uint32_t le32(const uint8_t* p) { return rugo::compression::read_le32(p); }
inline uint64_t le64(const uint8_t* p) { return le32(p) | (uint64_t(le32(p + 4)) << 32); }
inline uint32_t be32(const uint8_t* p) {
    return (uint32_t(p[0]) << 24) | (uint32_t(p[1]) << 16) | (uint32_t(p[2]) << 8) | p[3];
}

struct Cursor {
    const uint8_t* p;
    const uint8_t* end;

    const uint8_t* take(size_t n, const char* what) {
        if (static_cast<size_t>(end - p) < n) fail(std::string("truncated in the ") + what);
        const uint8_t* at = p;
        p += n;
        return at;
    }
};

// The containers write through a raw pointer: read_bitmap has sized `out` from the
// declared cardinalities, and each reader emits exactly `card` values or throws.

uint32_t* read_array(Cursor& c, uint32_t high, uint32_t card, uint32_t* w) {
    const uint8_t* v = c.take(size_t(card) * 2, "array container");
    int32_t prev = -1;
    for (uint32_t i = 0; i < card; ++i) {
        const int32_t x = le16(v + size_t(i) * 2);
        if (x <= prev) fail("array container values are not strictly ascending");
        prev = x;
        *w++ = high | static_cast<uint32_t>(x);
    }
    return w;
}

uint32_t* read_bitset(Cursor& c, uint32_t high, uint32_t card, uint32_t* w) {
    const uint8_t* v = c.take(kBitsetWords * 8, "bitset container");
    uint32_t seen = 0;
    for (size_t i = 0; i < kBitsetWords; ++i) seen += __builtin_popcountll(le64(v + i * 8));
    if (seen != card)
        fail("bitset container holds " + std::to_string(seen) + " positions but declares " +
             std::to_string(card));
    for (size_t i = 0; i < kBitsetWords; ++i) {
        uint64_t word = le64(v + i * 8);
        const uint32_t base = high | static_cast<uint32_t>(i * 64);
        while (word != 0) {
            *w++ = base + static_cast<uint32_t>(__builtin_ctzll(word));
            word &= word - 1;
        }
    }
    return w;
}

uint32_t* read_runs(Cursor& c, uint32_t high, uint32_t card, uint32_t* w) {
    const uint32_t nruns = le16(c.take(2, "run container"));
    const uint8_t* v = c.take(size_t(nruns) * 4, "run container");
    uint32_t emitted = 0;
    int32_t prev_end = -1;
    for (uint32_t r = 0; r < nruns; ++r) {
        const uint32_t start = le16(v + size_t(r) * 4);
        const uint32_t extra = le16(v + size_t(r) * 4 + 2);   // run length - 1
        const uint32_t last = start + extra;
        if (static_cast<int32_t>(start) <= prev_end) fail("run container runs overlap or are not ascending");
        if (last > 0xFFFF) fail("run container run extends past its container");
        prev_end = static_cast<int32_t>(last);
        if (extra + 1 > card - emitted) fail("run container holds more positions than it declares");
        emitted += extra + 1;
        for (uint32_t x = start; x <= last; ++x) *w++ = high | x;
    }
    if (emitted != card)
        fail("run container holds " + std::to_string(emitted) + " positions but declares " +
             std::to_string(card));
    return w;
}

// One 32-bit Roaring bitmap. Appends to `out`; `remaining` is how many more positions
// the vector may hold, checked before anything is allocated.
void read_bitmap(Cursor& c, uint64_t& remaining, std::vector<uint32_t>& out) {
    const uint32_t cookie = le32(c.take(4, "bitmap cookie"));
    uint32_t n;
    const uint8_t* run_flags = nullptr;
    bool has_offsets = true;
    if (cookie == kCookieNoRuns) {
        n = le32(c.take(4, "container count"));
        if (n > 65536) fail("bitmap declares " + std::to_string(n) + " containers; the most is 65536");
    } else if ((cookie & 0xFFFF) == kCookieRuns) {
        n = (cookie >> 16) + 1;
        run_flags = c.take((n + 7) / 8, "run flags");
        has_offsets = n >= kOffsetHeaderMin;
    } else {
        fail("bitmap cookie " + std::to_string(cookie) + " is not Roaring's portable format");
    }

    const uint8_t* header = c.take(size_t(n) * 4, "container header");
    if (has_offsets) c.take(size_t(n) * 4, "offset header");   // read in order, so not needed

    uint64_t total = 0;
    int32_t prev_key = -1;
    for (uint32_t i = 0; i < n; ++i) {
        const int32_t key = le16(header + size_t(i) * 4);
        if (key <= prev_key) fail("container keys are not strictly ascending");
        prev_key = key;
        total += uint32_t(le16(header + size_t(i) * 4 + 2)) + 1;
    }
    if (total > remaining) fail("holds more positions than the expected cardinality");
    remaining -= total;

    const size_t at = out.size();
    out.resize(at + total);
    uint32_t* w = out.data() + at;
    for (uint32_t i = 0; i < n; ++i) {
        const uint32_t high = uint32_t(le16(header + size_t(i) * 4)) << 16;
        const uint32_t card = uint32_t(le16(header + size_t(i) * 4 + 2)) + 1;
        if (run_flags != nullptr && ((run_flags[i / 8] >> (i % 8)) & 1)) {
            w = read_runs(c, high, card, w);
        } else if (card > kArrayMax) {
            w = read_bitset(c, high, card, w);
        } else {
            w = read_array(c, high, card, w);
        }
    }
}

}  // namespace

void read_deletion_vector(const uint8_t* blob, size_t size, int64_t expected_cardinality,
                          std::vector<uint32_t>& out) {
    out.clear();
    if (expected_cardinality < 0)
        fail("the expected cardinality is negative (" + std::to_string(expected_cardinality) + ")");
    if (size < 12) fail("blob of " + std::to_string(size) + " bytes is too short");
    const uint32_t length = be32(blob);
    if (length != size - 8)
        fail("blob declares " + std::to_string(length) + " bytes but carries " + std::to_string(size - 8));
    if (std::memcmp(blob + 4, kMagic, 4) != 0) fail("bad magic");
    const uint32_t want = be32(blob + size - 4);
    const uint32_t got = rugo::compression::crc32_update(0, blob + 4, length);
    if (want != got) fail("CRC-32 mismatch (the blob is corrupt)");

    Cursor c{blob + 8, blob + size - 4};
    const uint64_t bitmaps = le64(c.take(8, "bitmap count"));
    uint64_t remaining = static_cast<uint64_t>(expected_cardinality);
    int64_t prev_key = -1;
    for (uint64_t b = 0; b < bitmaps; ++b) {
        const uint32_t key = le32(c.take(4, "bitmap key"));
        if (key & 0x80000000u) fail("bitmap key is negative");
        if (static_cast<int64_t>(key) <= prev_key) fail("bitmap keys are not strictly ascending");
        if (key != 0) fail("a position >= 2^32 is not supported");
        prev_key = key;
        read_bitmap(c, remaining, out);
    }
    if (c.p != c.end) fail(std::to_string(c.end - c.p) + " trailing bytes after the last bitmap");
    if (remaining != 0)
        fail("holds " + std::to_string(out.size()) + " positions but " +
             std::to_string(expected_cardinality) + " were expected");
}

}  // namespace rugo::puffin
