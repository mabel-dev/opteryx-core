// Fuzz mabel::zstd against the vendored libzstd: any bytes in, both decode them.
//
// THE ORACLE IS LIBZSTD's one-shot decoder, built with HUF_FORCE_DECOMPRESS_X1 and
// HUF_DISABLE_FAST_DECODE so that, like ours, it requires every Huffman stream to end exactly.
// Ours may never accept what it refuses, nor give other bytes. Ours may refuse what it accepts
// only for a ruled difference, each proved for the input at hand:
//   - a block, or a compressed block's output, over min(window, 128 KB) (exempt_block);
//   - a table description running off its section, which libzstd wraps round (exempt_block);
//   - StreamReader only: a window over 128 MB, or an offset reaching past the window
//     (exempt_stream).
// Dictionary ids need no exemption: libzstd refuses them too without the dictionary.
//
// Also checked: output_bound, StreamReader against decompress, the exact output limit, and that
// nothing is written past dst_size. The sanitizers are a second oracle.

#define ZSTD_STATIC_LINKING_ONLY

#include <zstd.h>
#include <zstd_errors.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <vector>

#include "decompress/zstd_decompress_internal.h"

#include "mabel_zstd.hpp"

namespace {

namespace mz = mabel::zstd;
using mz::Status;

constexpr size_t kCap = size_t{1} << 20;  // the output limit both decoders get
constexpr size_t kGuard = 64;
constexpr uint8_t kPattern = 0xA5;
constexpr size_t kNone = SIZE_MAX;

[[noreturn]] void fail(const char* why, Status a = Status::kOk, Status b = Status::kOk) {
    std::fprintf(stderr, "\nZSTD FUZZ: %s (%s / %s)\n", why, mz::status_text(a), mz::status_text(b));
    std::abort();
}

ZSTD_DCtx* oracle() {
    static ZSTD_DCtx* const dctx = ZSTD_createDCtx();
    return dctx;
}

// Exact-size heap buffers, so that ASan sees the first byte past either.
struct Buffer {
    std::unique_ptr<uint8_t[]> data;
    size_t size;
    explicit Buffer(size_t n) : data(new uint8_t[n]), size(n) {}
};

struct Result {
    Status status;
    size_t produced;
};

Result run(const uint8_t* src, size_t size, uint8_t* dst, size_t limit) {
    Result r{};
    r.produced = SIZE_MAX;
    r.status = mz::decompress(src, size, dst, limit, &r.produced, mz::thread_workspace());
    if (r.status != Status::kOk && r.produced != 0) fail("a refusal reported output", r.status);
    if (r.produced > limit) fail("produced more than dst_size", r.status);
    return r;
}

uint32_t le32(const uint8_t* p) {
    return p[0] | (uint32_t{p[1]} << 8) | (uint32_t{p[2]} << 16) | (uint32_t{p[3]} << 24);
}

// Whether the table description at the start of p runs past n bytes: only then can what follows
// them change how libzstd reads it.
bool overruns(const uint8_t* p, size_t n, unsigned max_symbol, size_t* used) {
    constexpr size_t kLongest = 1024;  // more than any description takes
    uint8_t padded[2 * kLongest] = {};
    std::memcpy(padded, p, std::min(n, kLongest));
    short counts[256];
    unsigned symbols = max_symbol, log;
    *used = FSE_readNCount(counts, &symbols, &log, p, n);
    symbols = max_symbol;
    return FSE_readNCount(counts, &symbols, &log, padded, sizeof padded) != *used;
}

// Whether a table description in this compressed block, which libzstd accepts, overruns.
bool has_overrun(const uint8_t* p, size_t n) {
    const uint32_t type = p[0] & 3, format = p[0] >> 2 & 3;
    size_t at, used;
    if (type < 2) {
        at = format == 1 ? 2 : format == 3 ? 3 : 1;
        const uint32_t head = p[0] | (at > 1 ? uint32_t{p[1]} << 8 : 0) | (at > 2 ? uint32_t{p[2]} << 16 : 0);
        at += type == 1 ? 1 : head >> (at == 1 ? 3 : 4);
    } else {
        const size_t head = format < 2 ? 3 : format + 2, bits = format < 2 ? 10 : format == 2 ? 14 : 18;
        uint64_t value = 0;
        for (size_t i = 0; i < head; ++i) value |= uint64_t{p[i]} << (8 * i);
        if (type == 2 && p[head] < 128 && overruns(p + head + 1, p[head], 255, &used)) return true;
        at = head + (value >> (4 + bits) & ((1u << bits) - 1));
    }
    at += p[at] < 128 ? 1 : p[at] < 255 ? 2 : 3;
    if (at == n) return false;  // no sequences
    const uint32_t modes = p[at++];
    const struct { uint32_t mode; unsigned max_symbol; } tables[] = {
        {modes >> 6, MaxLL}, {modes >> 4 & 3, MaxOff}, {modes >> 2 & 3, MaxML}};
    for (const auto& t : tables) {
        if (t.mode == 1) ++at;
        if (t.mode != 2) continue;
        if (overruns(p + at, n - at, t.max_symbol, &used)) return true;
        at += used;
    }
    return false;
}

// ── walking src block by block with libzstd ──────────────────────────────────
// Used only to prove an exemption. Returns the offset in src of the first block header for which
// `refuses` holds, or kNone if there is none, or the walk cannot get that far.
//   window_limited: libzstd decodes each block with only `window` bytes of history, which is
//                   StreamReader's rule; stops at the first block that only then fails.
//   otherwise:      stops at the first block over min(window, 128 KB) or with a table description
//                   that runs off its section.
size_t walk(const uint8_t* src, size_t size, bool window_limited, size_t stop_after = kNone) {
    static uint8_t* const out = static_cast<uint8_t*>(std::malloc(kCap));
    ZSTD_DCtx* const dctx = oracle();
    size_t at = 0, pos = 0;
    while (size - at >= 8) {
        if ((le32(src + at) & ~15u) == ZSTD_MAGIC_SKIPPABLE_START) {
            const size_t skip = le32(src + at + 4);
            if (skip > size - at - 8) return kNone;
            at += 8 + skip;
            continue;
        }
        ZSTD_FrameHeader header;
        if (ZSTD_getFrameHeader(&header, src + at, size - at) != 0) return kNone;
        const size_t block_max = std::min<uint64_t>(header.windowSize, ZSTD_BLOCKSIZE_MAX);
        ZSTD_decompressBegin(dctx);
        const size_t frame_start = pos;
        at += header.headerSize;
        for (bool last = false; !last;) {
            if (size - at < 3) return kNone;
            const size_t block_at = at;
            const uint32_t bits = src[at] | (uint32_t{src[at + 1]} << 8) | (uint32_t{src[at + 2]} << 16);
            last = bits & 1;
            const uint32_t type = bits >> 1 & 3;
            const size_t block_size = bits >> 3;
            const size_t stored = type == 1 ? 1 : block_size;
            at += 3;
            if (type == 3 || stored > size - at) return kNone;
            size_t produced = block_size;
            if (type == 2) {
                dctx->previousDstEnd = out + pos;
                dctx->prefixStart = dctx->virtualStart = out + frame_start;
                dctx->dictEnd = out + frame_start;
                if (window_limited && pos - frame_start > header.windowSize) {
                    dctx->prefixStart = dctx->virtualStart = dctx->dictEnd = out + pos - header.windowSize;
                }
                produced = ZSTD_decompressBlock(dctx, out + pos, kCap - pos, src + at, block_size);
                if (ZSTD_isError(produced)) return window_limited && block_at != stop_after ? block_at : kNone;
                if (!window_limited && (produced > block_max || has_overrun(src + at, block_size))) return block_at;
            } else {
                if (!window_limited && block_size > block_max) return block_at;
                if (block_size > kCap - pos) return kNone;
                if (type == 0) std::memcpy(out + pos, src + at, block_size);
                else std::memset(out + pos, src[at], block_size);
            }
            if (block_at == stop_after) return block_at;
            pos += produced;
            at += stored;
        }
        if (header.checksumFlag) {
            if (size - at < 4) return kNone;
            at += 4;
        }
    }
    return kNone;
}

// Ours refused what libzstd accepts: true only if the first block that `walk` stops at is why.
bool exempt_block(const uint8_t* src, size_t size, Status status) {
    if (status != Status::kCorrupt) return false;
    const size_t at = walk(src, size, false);
    if (at == kNone) return false;
    // Cut just before that block, everything must have been fine.
    Buffer prefix(at);
    std::memcpy(prefix.data.get(), src, at);
    Buffer out(kCap);
    return run(prefix.data.get(), at, out.data.get(), kCap).status == Status::kTruncated;
}

// The offset of the first frame whose window is over StreamReader's limit, or kNone.
size_t big_window_frame(const uint8_t* src, size_t size) {
    size_t at = 0;
    while (size - at >= 6) {
        if ((le32(src + at) & ~15u) == ZSTD_MAGIC_SKIPPABLE_START) {
            if (size - at < 8 || le32(src + at + 4) > size - at - 8) return kNone;
            at += 8 + le32(src + at + 4);
            continue;
        }
        if (le32(src + at) != ZSTD_MAGICNUMBER) return kNone;
        const uint8_t descriptor = src[at + 4];
        if ((descriptor & 0x20) == 0) {  // a window byte, which may name one libzstd itself refuses
            const uint64_t base = uint64_t{1} << (10 + (src[at + 5] >> 3));
            if (base + base / 8 * (src[at + 5] & 7) > mz::kMaxStreamWindow) return at;
        } else {
            ZSTD_FrameHeader header;
            if (ZSTD_getFrameHeader(&header, src + at, size - at) != 0) return kNone;
            if (header.windowSize > mz::kMaxStreamWindow) return at;
        }
        const size_t frame = ZSTD_findFrameCompressedSize(src + at, size - at);
        if (ZSTD_isError(frame)) return kNone;
        at += frame;
    }
    return kNone;
}

// Whether every frame says how long its content is. Call only on input libzstd accepts.
bool all_sizes_declared(const uint8_t* src, size_t size) {
    for (size_t at = 0; at < size;) {
        ZSTD_FrameHeader header;
        if (ZSTD_getFrameHeader(&header, src + at, size - at) != 0) fail("accepted input has a bad frame header");
        if (header.frameType != ZSTD_skippableFrame && header.frameContentSize == ZSTD_CONTENTSIZE_UNKNOWN) {
            return false;
        }
        const size_t frame = ZSTD_findFrameCompressedSize(src + at, size - at);
        if (ZSTD_isError(frame)) fail("accepted input has a bad frame");
        at += frame;
    }
    return true;
}

// ── StreamReader ─────────────────────────────────────────────────────────────

struct Stream {
    Status status;
    std::vector<uint8_t> out;
    bool over_cap;  // stopped reading because it had given more than kCap
};

Stream drain(const uint8_t* src, size_t size, uint64_t seed) {
    static const size_t kCapacities[] = {0, 1, 2, 3, 7, 31, 33, 255, 4096, 65536, 131071, 131072, 131073, 300000};
    Stream s{Status::kOk, {}, false};
    mz::StreamReader reader(src, size);
    for (size_t reads = 0;; ++reads) {
        seed = seed * 6364136223846793005ull + 1442695040888963407ull;
        size_t capacity = kCapacities[(seed >> 33) % std::size(kCapacities)];
        if (reads >= 48) capacity = 65536;  // tiny reads are tried; the total work stays bounded
        Buffer piece(capacity);
        size_t produced = SIZE_MAX;
        s.status = reader.read(piece.data.get(), capacity, &produced);
        if (produced > capacity) fail("StreamReader produced more than the capacity", s.status);
        if (s.status != Status::kOk) {
            if (produced != 0) fail("StreamReader reported output with an error", s.status);
            size_t again = SIZE_MAX;
            const Status next = reader.read(piece.data.get(), capacity, &again);
            if (next != s.status || again != 0) fail("a StreamReader error is not final", s.status, next);
            return s;
        }
        s.out.insert(s.out.end(), piece.data.get(), piece.data.get() + produced);
        if (s.out.size() > kCap) {
            s.over_cap = true;
            return s;
        }
        if (produced < capacity) {
            size_t more = SIZE_MAX;
            uint8_t one;
            if (reader.read(&one, 1, &more) != Status::kOk || more != 0) fail("StreamReader went on after its end");
            return s;
        }
    }
}

// StreamReader gave a status decompress did not: true only for its two ruled limits.
bool exempt_stream(const uint8_t* src, size_t size, Status status, uint64_t seed) {
    if (status == Status::kWindowTooLarge) return big_window_frame(src, size) != kNone;
    if (status != Status::kCorrupt) return false;
    const size_t at = walk(src, size, true);
    // The same block must decode with all of the history.
    if (at == kNone || walk(src, size, false, at) == kNone) return false;
    Buffer prefix(at);
    std::memcpy(prefix.data.get(), src, at);
    return drain(prefix.data.get(), at, seed).status == Status::kTruncated;
}

}  // namespace

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
    Buffer input(size);
    if (size > 0) std::memcpy(input.data.get(), data, size);
    const uint8_t* const src = input.data.get();

    uint64_t seed = 0xcbf29ce484222325ull;
    for (size_t i = 0; i < size; ++i) seed = (seed ^ data[i]) * 0x100000001b3ull;

    static uint8_t* const expected = static_cast<uint8_t*>(std::malloc(kCap));
    const size_t z = ZSTD_decompressDCtx(oracle(), expected, kCap, src, size);
    const bool zstd_ok = !ZSTD_isError(z);

    size_t bound = SIZE_MAX;
    const Status bounded = mz::output_bound(src, size, &bound);

    // The limit: exactly the output when there is one, else what our own bound allows.
    const size_t limit = zstd_ok ? z : bounded == Status::kOk ? std::min(bound, kCap) : kCap;

    Buffer out(limit);
    const Result ours = run(src, size, out.data.get(), limit);
    if (ours.status == Status::kOk) {
        if (!zstd_ok) fail("ACCEPTED what libzstd refuses");
        if (ours.produced != z) fail("size differs from libzstd");
        if (walk(src, size, false) != kNone) fail("accepted a block over the maximum, or a table past its section");
        if (z > 0 && std::memcmp(out.data.get(), expected, z) != 0) fail("bytes differ from libzstd");
        if (bounded != Status::kOk) fail("output_bound refused what decompress accepts", bounded);
        if (bound < z) fail("output_bound is under the output");
        if (bound != z && all_sizes_declared(src, size)) fail("output_bound is not exact with declared sizes");
    } else if (zstd_ok && !exempt_block(src, size, ours.status)) {
        fail("refused what libzstd accepts", ours.status);
    }

    // Again with guard bytes after dst_size, which must not change.
    {
        Buffer guarded(limit + kGuard);
        std::memset(guarded.data.get() + limit, kPattern, kGuard);
        const Result again = run(src, size, guarded.data.get(), limit);
        for (size_t i = limit; i < guarded.size; ++i) {
            if (guarded.data[i] != kPattern) fail("wrote past dst_size", again.status);
        }
        if (again.status != ours.status || again.produced != ours.produced) {
            fail("a second decode changes the result", ours.status, again.status);
        }
        if (again.produced > 0 && std::memcmp(out.data.get(), guarded.data.get(), again.produced) != 0) {
            fail("a second decode changes the bytes");
        }
    }

    // One byte too little room must be said, not overrun: into an exact-size buffer for ASan, then
    // with guard bytes after dst_size.
    if (ours.status == Status::kOk && z > 0) {
        Buffer exact(z - 1);
        const Result tight = run(src, size, exact.data.get(), z - 1);
        if (tight.status != Status::kOutputTooSmall) fail("wrong result with one byte too little", tight.status);
        Buffer small(z - 1 + kGuard);
        std::memset(small.data.get() + z - 1, kPattern, kGuard);
        const Result r = run(src, size, small.data.get(), z - 1);
        if (r.status != Status::kOutputTooSmall) fail("wrong result with one byte too little", r.status);
        for (size_t i = z - 1; i < small.size; ++i) {
            if (small.data[i] != kPattern) fail("wrote past dst_size with one byte too little");
        }
    }

    const Stream s = drain(src, size, seed);
    if (ours.status == Status::kOk) {
        const bool prefix = s.out.size() <= z && std::equal(s.out.begin(), s.out.end(), expected);
        if (!prefix) fail("StreamReader bytes differ from decompress", s.status);
        if (s.status == Status::kOk) {
            if (s.out.size() != z) fail("StreamReader ended early");
        } else if (!exempt_stream(src, size, s.status, seed)) {
            fail("StreamReader refused what decompress accepts", s.status);
        }
    } else if (ours.status == Status::kOutputTooSmall) {
        // It has no limit, so it may go on to anything except a short, clean end.
        if (s.status == Status::kOk && !s.over_cap && s.out.size() <= limit) {
            fail("StreamReader accepted what decompress found too large for its limit");
        }
    } else if (s.status != ours.status && !exempt_stream(src, size, s.status, seed)) {
        fail("StreamReader and decompress refuse differently", ours.status, s.status);
    }
    return 0;
}
