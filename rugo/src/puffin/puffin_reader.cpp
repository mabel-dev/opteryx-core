#include "puffin_reader.hpp"

#include <algorithm>
#include <cstring>
#include <memory>
#include <stdexcept>

#include "yyjson.h"

namespace rugo::puffin {

namespace {

constexpr uint8_t kMagic[4] = {0x50, 0x46, 0x41, 0x31};   // "PFA1"
constexpr size_t kTrailer = 12;                           // payload size, flags, magic
constexpr uint32_t kFlagCompressed = 1;                   // byte 0, bit 0
constexpr const char* kDeletionVector = "deletion-vector-v1";

using rugo::compression::ByteBuffer;
using rugo::compression::Codec;
using rugo::compression::read_le32;

[[noreturn]] void fail(const std::string& why) { throw std::runtime_error("Puffin: " + why); }

// The content size the frame declares. Puffin requires one in both codecs.
uint64_t declared_size(const uint8_t* p, size_t n, Codec codec) {
    if (codec == Codec::ZSTD) {
        const size_t frame = ZSTD_findFrameCompressedSize(p, n);
        if (ZSTD_isError(frame)) fail(std::string("zstd: ") + ZSTD_getErrorName(frame));
        if (frame != n) fail("zstd data is not a single frame");
        const unsigned long long size = ZSTD_getFrameContentSize(p, n);
        if (size == ZSTD_CONTENTSIZE_ERROR) fail("not a zstd frame");
        if (size == ZSTD_CONTENTSIZE_UNKNOWN) fail("the zstd frame does not declare its content size");
        return size;
    }
    if (n < 14 || read_le32(p) != 0x184D2204u) fail("not an lz4 frame");
    if (!((p[4] >> 3) & 1)) fail("the lz4 frame does not declare its content size");
    return read_le32(p + 6) | (uint64_t(read_le32(p + 10)) << 32);
}

void decompress(const uint8_t* p, size_t n, Codec codec, ByteBuffer& out) {
    const uint64_t want = declared_size(p, n, codec);
    auto decoder = rugo::compression::make_decoder(codec, p, n);
    // Grown as data arrives, never allocated on the declared size's word alone. One
    // spare byte, so a stream longer than it declares is seen rather than cut off.
    out.len = 0;
    out.reserve(static_cast<size_t>(std::min<uint64_t>(want, 1u << 20)) + 1);
    for (;;) {
        if (out.len == out.cap) out.reserve(out.cap * 2);
        const size_t got = decoder->read(out.data.get() + out.len, out.cap - out.len);
        if (got == 0) break;
        out.len += got;
        if (out.len > want) break;
    }
    if (out.len != want)
        fail("compressed data declares " + std::to_string(want) + " bytes but holds " +
             (out.len > want ? "more" : std::to_string(out.len)));
}

Codec codec_of(const std::string& name) {
    if (name == "lz4") return Codec::LZ4;
    if (name == "zstd") return Codec::ZSTD;
    fail("compression codec '" + name + "' is not supported");
}

std::string text(yyjson_val* v) { return std::string(yyjson_get_str(v), yyjson_get_len(v)); }

yyjson_val* required(yyjson_val* obj, const char* key) {
    yyjson_val* v = yyjson_obj_get(obj, key);
    if (v == nullptr) fail(std::string("footer: required field '") + key + "' is missing");
    return v;
}

int64_t integer(yyjson_val* v, const char* key) {
    if (!yyjson_is_int(v) || (yyjson_is_uint(v) && yyjson_get_uint(v) > uint64_t(INT64_MAX)))
        fail(std::string("footer: '") + key + "' is not a 64-bit integer");
    return yyjson_get_sint(v);
}

void read_properties(yyjson_val* obj, Properties& out) {
    yyjson_val* props = yyjson_obj_get(obj, "properties");
    if (props == nullptr) return;
    if (!yyjson_is_obj(props)) fail("footer: 'properties' is not an object");
    size_t i, n;
    yyjson_val *k, *v;
    yyjson_obj_foreach(props, i, n, k, v) {
        if (!yyjson_is_str(v)) fail("footer: property '" + text(k) + "' is not a string");
        out.emplace_back(text(k), text(v));
    }
}

BlobMetadata read_blob_metadata(yyjson_val* v, int64_t footer_start) {
    if (!yyjson_is_obj(v)) fail("footer: a blob is not an object");
    BlobMetadata b;
    yyjson_val* type = required(v, "type");
    if (!yyjson_is_str(type)) fail("footer: 'type' is not a string");
    b.type = text(type);
    yyjson_val* fields = required(v, "fields");
    if (!yyjson_is_arr(fields)) fail("footer: 'fields' is not a list");
    size_t i, n;
    yyjson_val* f;
    yyjson_arr_foreach(fields, i, n, f) {
        const int64_t id = integer(f, "fields");
        if (id < INT32_MIN || id > INT32_MAX) fail("footer: 'fields' holds a value that is not a 32-bit integer");
        b.fields.push_back(static_cast<int32_t>(id));
    }
    b.snapshot_id = integer(required(v, "snapshot-id"), "snapshot-id");
    b.sequence_number = integer(required(v, "sequence-number"), "sequence-number");
    b.offset = integer(required(v, "offset"), "offset");
    b.length = integer(required(v, "length"), "length");
    if (b.offset < 4 || b.length < 0 || b.offset > footer_start || b.length > footer_start - b.offset)
        fail("footer: blob at offset " + std::to_string(b.offset) + ", length " +
             std::to_string(b.length) + " is outside the file's blob area");
    yyjson_val* codec = yyjson_obj_get(v, "compression-codec");
    if (codec != nullptr && !yyjson_is_null(codec)) {
        if (!yyjson_is_str(codec)) fail("footer: 'compression-codec' is not a string");
        b.compression_codec = text(codec);
        codec_of(b.compression_codec);
        if (b.type == kDeletionVector) fail("footer: a deletion-vector-v1 blob must not be compressed");
    }
    read_properties(v, b.properties);
    return b;
}

}  // namespace

size_t read_footer(const uint8_t* tail, size_t size, int64_t file_size, FileMetadata& out) {
    // Leading magic, then a footer of at least its own magic and trailer.
    if (file_size < static_cast<int64_t>(4 + 4 + kTrailer))
        fail("a file of " + std::to_string(file_size) + " bytes is too short");
    if (size > static_cast<uint64_t>(file_size)) fail("the tail is longer than the file");
    if (size < kTrailer) return kTrailer;

    const uint8_t* trailer = tail + size - kTrailer;
    if (std::memcmp(trailer + 8, kMagic, 4) != 0) fail("bad magic at the end of the file");
    const int32_t payload_size = static_cast<int32_t>(read_le32(trailer));
    const uint32_t flags = read_le32(trailer + 4);
    if (payload_size < 0) fail("the footer declares a negative size");
    if (flags & ~kFlagCompressed) fail("unknown footer flags are set (" + std::to_string(flags) + ")");
    const size_t footer = 4 + static_cast<size_t>(payload_size) + kTrailer;
    if (static_cast<int64_t>(footer) > file_size - 4) fail("the footer is larger than the file");
    if (footer > size) return footer;

    const uint8_t* start = tail + size - footer;
    if (std::memcmp(start, kMagic, 4) != 0) fail("bad magic at the start of the footer");
    if (size == static_cast<uint64_t>(file_size) && std::memcmp(tail, kMagic, 4) != 0)
        fail("bad magic at the start of the file");

    const uint8_t* json = start + 4;
    size_t json_size = static_cast<size_t>(payload_size);
    ByteBuffer plain;
    if (flags & kFlagCompressed) {
        decompress(json, json_size, Codec::LZ4, plain);
        json = plain.data.get();
        json_size = plain.len;
    }

    yyjson_read_err err;
    std::unique_ptr<yyjson_doc, decltype(&yyjson_doc_free)> doc(
        yyjson_read_opts(const_cast<char*>(reinterpret_cast<const char*>(json)), json_size,
                         YYJSON_READ_NOFLAG, nullptr, &err),
        yyjson_doc_free);
    if (!doc) fail(std::string("footer: not valid JSON (") + err.msg + ")");
    yyjson_val* root = yyjson_doc_get_root(doc.get());
    if (!yyjson_is_obj(root)) fail("footer: not a JSON object");
    yyjson_val* blobs = required(root, "blobs");
    if (!yyjson_is_arr(blobs)) fail("footer: 'blobs' is not a list");

    out = FileMetadata{};
    size_t i, n;
    yyjson_val* b;
    const int64_t footer_start = file_size - static_cast<int64_t>(footer);
    yyjson_arr_foreach(blobs, i, n, b) out.blobs.push_back(read_blob_metadata(b, footer_start));
    read_properties(root, out.properties);
    return 0;
}

void decompress_blob(const uint8_t* data, size_t size, const std::string& codec, ByteBuffer& out) {
    decompress(data, size, codec_of(codec), out);
}

}  // namespace rugo::puffin
