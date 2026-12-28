#include "avro_container.hpp"

#include <algorithm>
#include <climits>
#include <cstring>
#include <memory>
#include <stdexcept>

#include "avro_varint.hpp"
#include "bzlib.h"
#include "compression/stream_decompress.hpp"  // crc32_update
#include "libdeflate.h"
#include "snappy.h"

// Our own zstd decoder is 64-bit only, so the WebAssembly build alone keeps libzstd.
#if defined(__wasm__)
#include "zstd.h"
#else
#include "zstd/mabel_zstd.hpp"  // third_party/mabel/zstd
#endif

namespace rugo::avro {

namespace {

[[noreturn]] void corrupt(const std::string& msg) { throw std::runtime_error("Avro container: " + msg); }

// Strict UTF-8 (RFC 3629): no overlongs, no surrogates, nothing past U+10FFFF — the
// same rule Python's decoder applies, so a key that passes here decodes there.
bool utf8_strict(const std::string& s) {
    const auto* p = reinterpret_cast<const uint8_t*>(s.data());
    const uint8_t* end = p + s.size();
    while (p < end) {
        const uint8_t b = *p;
        if (b < 0x80) { ++p; continue; }
        size_t n;
        uint32_t cp, min;
        if ((b & 0xE0) == 0xC0) { n = 2; cp = b & 0x1F; min = 0x80; }
        else if ((b & 0xF0) == 0xE0) { n = 3; cp = b & 0x0F; min = 0x800; }
        else if ((b & 0xF8) == 0xF0) { n = 4; cp = b & 0x07; min = 0x10000; }
        else return false;
        if (static_cast<size_t>(end - p) < n) return false;
        for (size_t i = 1; i < n; ++i) {
            if ((p[i] & 0xC0) != 0x80) return false;
            cp = (cp << 6) | (p[i] & 0x3F);
        }
        if (cp < min || cp > 0x10FFFF || (cp >= 0xD800 && cp <= 0xDFFF)) return false;
        p += n;
    }
    return true;
}

// A header value for an error message: printable ASCII as is, every other byte \xNN.
std::string printable(const std::string& s) {
    static const char* hex = "0123456789abcdef";
    std::string o;
    for (unsigned char ch : s) {
        if (ch >= 0x20 && ch < 0x7F && ch != '\\') { o.push_back(static_cast<char>(ch)); continue; }
        o += "\\x";
        o.push_back(hex[ch >> 4]);
        o.push_back(hex[ch & 15]);
    }
    return o;
}

std::string read_string(Cursor& c) {
    const uint64_t n = read_length(c);
    std::string s(reinterpret_cast<const char*>(c.p), static_cast<size_t>(n));
    c.p += n;
    return s;
}

}  // namespace

Header read_header(const uint8_t* data, size_t size) {
    static constexpr uint8_t kMagic[4] = {'O', 'b', 'j', 1};
    if (size < 4 || std::memcmp(data, kMagic, 4) != 0) corrupt("not an Avro object container file (bad magic)");
    Header h;
    Cursor c{data + 4, data + size};
    bool have_schema = false;
    std::string codec = "null";
    for (;;) {
        const int64_t count = read_item_count(c);
        if (count == 0) break;
        for (int64_t i = 0; i < count; ++i) {
            std::string k = read_string(c);
            std::string v = read_string(c);
            if (!utf8_strict(k)) corrupt("a metadata key is not valid UTF-8");
            if (k == "avro.schema") { h.schema_json = v; have_schema = true; }
            else if (k == "avro.codec") codec = v;
            h.metadata.emplace_back(std::move(k), std::move(v));
        }
    }
    if (!have_schema) corrupt("the header has no 'avro.schema'");
    if (!utf8_strict(h.schema_json)) corrupt("'avro.schema' is not valid UTF-8");
    if (codec == "null") h.codec = BlockCodec::Null;
    else if (codec == "deflate") h.codec = BlockCodec::Deflate;
    else if (codec == "snappy") h.codec = BlockCodec::Snappy;
    else if (codec == "zstandard") h.codec = BlockCodec::Zstandard;
    else if (codec == "bzip2") h.codec = BlockCodec::Bzip2;
    else corrupt("codec '" + printable(codec) + "' is not supported (null, deflate, snappy, zstandard and bzip2 are)");
    need(c, 16);
    std::memcpy(h.sync, c.p, 16);
    c.p += 16;
    h.first_block = static_cast<size_t>(c.p - data);
    return h;
}

BlockReader::BlockReader(const uint8_t* data, size_t size, const Header& h)
    : data_(data), size_(size), pos_(h.first_block), sync_(h.sync) {}

bool BlockReader::next(Block& out) {
    if (pos_ == size_) return false;
    Cursor c{data_ + pos_, data_ + size_};
    const int64_t count = read_long(c);
    const int64_t bytes = read_long(c);
    if (count < 0 || bytes < 0) corrupt("block " + std::to_string(index_) + " has a negative count or size");
    if (static_cast<uint64_t>(c.end - c.p) < static_cast<uint64_t>(bytes) + 16)
        corrupt("block " + std::to_string(index_) + " runs past the end of the file");
    out.count = count;
    out.bytes = c.p;
    out.size = static_cast<size_t>(bytes);
    c.p += bytes;
    if (std::memcmp(c.p, sync_, 16) != 0)
        corrupt("block " + std::to_string(index_) + " is not followed by the file's sync marker");
    c.p += 16;
    pos_ = static_cast<size_t>(c.p - data_);
    ++index_;
    return true;
}

namespace {

// Raw RFC 1951 inflate with libdeflate (third_party/libdeflate). Avro does not record a
// block's uncompressed size, so `out` starts at the larger of 4x the input and the
// capacity earlier blocks grew it to, and doubles on INSUFFICIENT_SPACE (which restarts
// the block). D10 (a): fastavro and PyIceberg write `zlib.compress(data)[2:-1]` — the
// raw stream followed by 3 leftover bytes of the zlib adler32 — so up to the 4 bytes of
// that trailer are accepted after the end-of-stream marker; more is corrupt.
void inflate_raw(libdeflate_decompressor* d, const uint8_t* src, size_t n,
                 draken::AppendBuffer<uint8_t>& out) {
    out.clear();
    size_t cap = std::max<size_t>(out.capacity(), n * 4 > 4096 ? n * 4 : 4096);
    for (;;) {
        out.reserve(cap);
        size_t in_used = 0, out_used = 0;
        const libdeflate_result r = libdeflate_deflate_decompress_ex(
            d, src, n, out.data(), out.capacity(), &in_used, &out_used);
        if (r == LIBDEFLATE_SUCCESS) {
            if (n - in_used > 4) corrupt("deflate: trailing bytes after the compressed block");
            out.resize_uninit(out_used);
            return;
        }
        if (r != LIBDEFLATE_INSUFFICIENT_SPACE) corrupt("deflate: the compressed block is corrupt");
        cap = out.capacity() * 2;
    }
}

#if defined(__wasm__)
void unzstd(const uint8_t* src, size_t n, draken::AppendBuffer<uint8_t>& out) {
    std::unique_ptr<ZSTD_DCtx, size_t (*)(ZSTD_DCtx*)> dctx(ZSTD_createDCtx(), ZSTD_freeDCtx);
    if (!dctx) throw std::bad_alloc();
    out.clear();
    const unsigned long long known = ZSTD_getFrameContentSize(src, n);
    size_t cap = (known != ZSTD_CONTENTSIZE_UNKNOWN && known != ZSTD_CONTENTSIZE_ERROR)
                     ? static_cast<size_t>(known) : (n * 4 > 4096 ? n * 4 : 4096);
    out.reserve(cap ? cap : 1);
    ZSTD_inBuffer in{src, n, 0};
    size_t last = 0;
    for (;;) {
        ZSTD_outBuffer ob{out.data(), out.capacity(), out.size()};
        last = ZSTD_decompressStream(dctx.get(), &ob, &in);
        if (ZSTD_isError(last)) corrupt(std::string("zstandard: ") + ZSTD_getErrorName(last));
        out.resize_uninit(ob.pos);
        if (in.pos == in.size && last == 0) break;
        if (in.pos == in.size && ob.pos < ob.size) corrupt("zstandard: the compressed block is truncated");
        if (ob.pos == ob.size) out.reserve(out.capacity() * 2);
    }
}
#else
void unzstd(const uint8_t* src, size_t n, draken::AppendBuffer<uint8_t>& out) {
    // To the decoder no input is no frames, not an error.
    if (n == 0) corrupt("zstandard: the compressed block is truncated");
    out.clear();
    size_t bound = 0, produced = 0;
    mabel::zstd::Status status = mabel::zstd::output_bound(src, n, &bound);
    if (status == mabel::zstd::Status::kOk) {
        out.reserve(bound ? bound : 1);
        status = mabel::zstd::decompress(src, n, out.data(), bound, &produced, mabel::zstd::thread_workspace());
    }
    if (status == mabel::zstd::Status::kTruncated) corrupt("zstandard: the compressed block is truncated");
    if (status != mabel::zstd::Status::kOk) corrupt(std::string("zstandard: ") + mabel::zstd::status_text(status));
    out.resize_uninit(produced);
}
#endif

void unsnappy(const uint8_t* src, size_t n, draken::AppendBuffer<uint8_t>& out) {
    if (n < 4) corrupt("snappy: the block is shorter than its CRC trailer");
    const size_t body = n - 4;
    size_t len = 0;
    if (!snappy::GetUncompressedLength(reinterpret_cast<const char*>(src), body, &len))
        corrupt("snappy: the compressed block is corrupt");
    out.clear();
    out.resize_uninit(len);
    uint8_t none;  // an empty buffer is null, and snappy does arithmetic on its output pointer
    uint8_t* dst = len == 0 ? &none : out.data();
    if (!snappy::RawUncompress(reinterpret_cast<const char*>(src), body, reinterpret_cast<char*>(dst)))
        corrupt("snappy: the compressed block is corrupt");
    const uint8_t* t = src + body;
    const uint32_t want = (uint32_t(t[0]) << 24) | (uint32_t(t[1]) << 16) | (uint32_t(t[2]) << 8) | t[3];
    if (rugo::compression::crc32_update(0, out.data(), len) != want)
        corrupt("snappy: CRC32 mismatch (the block is corrupt)");
}

// libbzip2 (third_party/bzip2, built with BZ_NO_STDIO by _bzip2_lib.c) reports an
// internal consistency failure by calling bz_internal_error() and then carrying on, so
// the code is recorded here and checked after every BZ2_bzDecompress call. Per thread:
// each worker decodes its own blocks.
thread_local int bz_internal_code = 0;

// One Avro bzip2 block is one complete bzip2 stream. Like deflate the uncompressed size
// is not recorded, so `out` starts at the larger of 4x the input and the capacity
// earlier blocks grew it to, and doubles while the decompressor fills it.
void unbzip2(const uint8_t* src, size_t n, draken::AppendBuffer<uint8_t>& out) {
    bz_stream s;
    std::memset(&s, 0, sizeof(s));
    const int init = BZ2_bzDecompressInit(&s, 0, 0);
    if (init == BZ_MEM_ERROR) throw std::bad_alloc();
    if (init != BZ_OK) corrupt("bzip2: the decompressor could not be initialised (code " + std::to_string(init) + ")");
    struct End {
        bz_stream* s;
        ~End() { BZ2_bzDecompressEnd(s); }
    } end{&s};
    if (n > UINT_MAX) corrupt("bzip2: the compressed block is larger than 4 GiB");
    out.clear();
    out.reserve(std::max<size_t>(out.capacity(), n * 4 > 4096 ? n * 4 : 4096));
    s.next_in = const_cast<char*>(reinterpret_cast<const char*>(src));
    s.avail_in = static_cast<unsigned int>(n);
    bz_internal_code = 0;
    for (;;) {
        const size_t room = std::min<size_t>(out.capacity() - out.size(), UINT_MAX);
        s.next_out = reinterpret_cast<char*>(out.data() + out.size());
        s.avail_out = static_cast<unsigned int>(room);
        const unsigned int in_before = s.avail_in;
        const int r = BZ2_bzDecompress(&s);
        const size_t produced = room - s.avail_out;
        out.resize_uninit(out.size() + produced);
        if (bz_internal_code != 0)
            corrupt("bzip2: internal error " + std::to_string(bz_internal_code) + " in libbzip2");
        if (r == BZ_STREAM_END) {
            if (s.avail_in != 0) corrupt("bzip2: trailing bytes after the compressed block");
            return;
        }
        if (r == BZ_DATA_ERROR_MAGIC) corrupt("bzip2: the block is not a bzip2 stream (bad magic)");
        if (r == BZ_DATA_ERROR) corrupt("bzip2: the compressed block is corrupt");
        if (r == BZ_MEM_ERROR) throw std::bad_alloc();
        if (r != BZ_OK) corrupt("bzip2: decompression failed (code " + std::to_string(r) + ")");
        if (s.avail_out == 0) {
            out.reserve(out.capacity() * 2);
            continue;
        }
        if (s.avail_in == 0) corrupt("bzip2: the compressed block is truncated");
        if (s.avail_in == in_before && produced == 0) corrupt("bzip2: the decompressor made no progress");
    }
}

}  // namespace

int take_bz_internal_error() {
    const int code = bz_internal_code;
    bz_internal_code = 0;
    return code;
}

BlockDecoder::BlockDecoder() = default;

BlockDecoder::~BlockDecoder() {
    if (inflater_ != nullptr) libdeflate_free_decompressor(inflater_);
}

std::pair<const uint8_t*, size_t> BlockDecoder::payload(const Block& b, BlockCodec codec) {
    switch (codec) {
        case BlockCodec::Null: return {b.bytes, b.size};
        case BlockCodec::Deflate:
            if (inflater_ == nullptr) {
                inflater_ = libdeflate_alloc_decompressor();
                if (inflater_ == nullptr) throw std::bad_alloc();
            }
            inflate_raw(inflater_, b.bytes, b.size, scratch_);
            break;
        case BlockCodec::Snappy:    unsnappy(b.bytes, b.size, scratch_); break;
        case BlockCodec::Zstandard: unzstd(b.bytes, b.size, scratch_); break;
        case BlockCodec::Bzip2:     unbzip2(b.bytes, b.size, scratch_); break;
    }
    return {scratch_.data(), scratch_.size()};
}

}  // namespace rugo::avro

// libbzip2's BZ_NO_STDIO hook (see unbzip2): record, never exit.
extern "C" void bz_internal_error(int errcode) { rugo::avro::bz_internal_code = errcode; }
