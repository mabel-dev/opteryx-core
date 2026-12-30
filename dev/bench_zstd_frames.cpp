// dev/bench_zstd_frames.cpp — decode speed on the zstd frames our files really hold.
//
// docs/NATIVE_ZSTD_DESIGN.md Phase 0. bench_zstd_build.cpp recompresses a file into
// equal frames, which hides the real mix of frame sizes, levels and writers; this one
// lifts the frames out of parquet / ORC / .zst files unchanged.
//
//   extract <out.zfs> <file>...   copy every zstd frame into a frame set
//   check   <set.zfs>...          decode every frame and compare size and hash; no timing
//   run     <set.zfs> [passes=9]  time decoding, one reused DCtx, one thread, min of passes
//
// `run` times three groups apart: frames of <= 4 KB, other one-block frames, and
// multi-block frames. Every number is output bytes per second for that group.
//
// Frames are found by magic number, then kept only if libzstd decodes them whole.
//
// shortcut: a set is read in this machine's byte order; little-endian machines only.
//
// build (add -march=haswell -mtune=generic and huf_decompress_amd64.S on x86, as production does):
//   clang++ -O3 -std=c++20 -DZSTD_STATIC_LINKING_ONLY -Ithird_party/zstd -Ithird_party/zstd/common \
//       dev/bench_zstd_frames.cpp third_party/zstd/common/*.cpp third_party/zstd/decompress/*.cpp \
//       -o /tmp/bench_zstd_frames

#include <zstd.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

#include "../third_party/zstd/common/zstd_xxhash.h"

namespace {

constexpr char kMagic[8] = {'Z', 'F', 'R', 'S', 'E', 'T', '0', '1'};

struct FrameHead {
    uint64_t stored, raw, hash;
};

struct Frame {
    FrameHead head;
    const uint8_t* data;
};

[[noreturn]] void die(const std::string& why) {
    std::fprintf(stderr, "bench_zstd_frames: %s\n", why.c_str());
    std::exit(1);
}

std::vector<uint8_t> read_file(const char* path) {
    FILE* f = std::fopen(path, "rb");
    if (!f) die(std::string("cannot open ") + path);
    std::fseek(f, 0, SEEK_END);
    std::vector<uint8_t> bytes(static_cast<size_t>(std::ftell(f)));
    std::fseek(f, 0, SEEK_SET);
    if (std::fread(bytes.data(), 1, bytes.size(), f) != bytes.size()) die(std::string("short read of ") + path);
    std::fclose(f);
    return bytes;
}

// The frame's block count, from its headers alone. libzstd has already accepted the frame.
size_t block_count(const uint8_t* p) {
    p += ZSTD_frameHeaderSize(p, ZSTD_FRAMEHEADERSIZE_MAX);
    for (size_t n = 1;; ++n) {
        const uint32_t h = p[0] | (p[1] << 8) | (p[2] << 16);
        if (h & 1) return n;
        p += 3 + (((h >> 1) & 3) == 1 ? 1 : h >> 3);
    }
}

int extract(int argc, char** argv) {
    FILE* out = std::fopen(argv[2], "wb");
    if (!out) die(std::string("cannot create ") + argv[2]);
    std::fwrite(kMagic, 1, sizeof kMagic, out);
    ZSTD_DCtx* dctx = ZSTD_createDCtx();
    std::vector<uint8_t> plain;
    uint64_t frames = 0, stored = 0, raw = 0;
    for (int a = 3; a < argc; ++a) {
        const std::vector<uint8_t> file = read_file(argv[a]);
        const uint8_t* p = file.data();
        const uint8_t* const end = p + file.size();
        while (end - p >= 4) {
            const uint32_t magic = ZSTD_MAGICNUMBER;
            p = std::search(p, end, reinterpret_cast<const uint8_t*>(&magic),
                            reinterpret_cast<const uint8_t*>(&magic) + 4);
            if (p == end) break;
            const size_t n = ZSTD_findFrameCompressedSize(p, static_cast<size_t>(end - p));
            const unsigned long long bound = ZSTD_isError(n) ? ZSTD_CONTENTSIZE_ERROR : ZSTD_decompressBound(p, n);
            if (bound == ZSTD_CONTENTSIZE_ERROR || bound > (4ull << 30)) { ++p; continue; }
            if (plain.size() < bound) plain.resize(bound);
            const size_t got = ZSTD_decompressDCtx(dctx, plain.data(), bound, p, n);
            if (ZSTD_isError(got)) { ++p; continue; }
            const FrameHead head{n, got, XXH64(plain.data(), got, 0)};
            std::fwrite(&head, sizeof head, 1, out);
            std::fwrite(p, 1, n, out);
            ++frames; stored += n; raw += got;
            p += n;
        }
    }
    ZSTD_freeDCtx(dctx);
    if (frames == 0) die("no zstd frames found");
    if (std::ferror(out) || std::fclose(out) != 0) die(std::string("cannot write ") + argv[2]);
    std::printf("%s: %llu frames, %.1f MB stored, %.1f MB raw\n", argv[2],
                (unsigned long long)frames, stored / 1e6, raw / 1e6);
    return 0;
}

std::vector<Frame> load(const std::vector<uint8_t>& set, const char* path) {
    if (set.size() < sizeof kMagic || std::memcmp(set.data(), kMagic, sizeof kMagic) != 0)
        die(std::string(path) + " is not a frame set");
    std::vector<Frame> frames;
    for (size_t at = sizeof kMagic; at < set.size();) {
        Frame f;
        if (set.size() - at < sizeof f.head) die(std::string(path) + " is truncated");
        std::memcpy(&f.head, set.data() + at, sizeof f.head);
        at += sizeof f.head;
        if (set.size() - at < f.head.stored) die(std::string(path) + " is truncated");
        f.data = set.data() + at;
        at += f.head.stored;
        frames.push_back(f);
    }
    return frames;
}

int check(int argc, char** argv) {
    ZSTD_DCtx* dctx = ZSTD_createDCtx();
    std::vector<uint8_t> plain;
    for (int a = 2; a < argc; ++a) {
        const std::vector<uint8_t> set = read_file(argv[a]);
        const std::vector<Frame> frames = load(set, argv[a]);
        for (size_t i = 0; i < frames.size(); ++i) {
            const FrameHead& h = frames[i].head;
            if (plain.size() < h.raw) plain.resize(h.raw);
            const size_t got = ZSTD_decompressDCtx(dctx, plain.data(), h.raw, frames[i].data, h.stored);
            if (ZSTD_isError(got) || got != h.raw || XXH64(plain.data(), got, 0) != h.hash)
                die(std::string(argv[a]) + ": frame " + std::to_string(i) + " does not decode to its recorded bytes");
        }
        std::printf("%s: %zu frames ok\n", argv[a], frames.size());
    }
    ZSTD_freeDCtx(dctx);
    return 0;
}

int run(int argc, char** argv) {
    const int passes = argc > 3 ? std::atoi(argv[3]) : 9;
    if (passes < 1) die("passes must be at least 1");
    const std::vector<uint8_t> set = read_file(argv[2]);
    static const char* const kNames[3] = {"<=4KB", "1-block", "multi"};
    std::vector<Frame> groups[3];
    size_t largest = 0;
    for (const Frame& f : load(set, argv[2])) {
        groups[f.head.raw <= 4096 ? 0 : block_count(f.data) == 1 ? 1 : 2].push_back(f);
        largest = std::max<size_t>(largest, f.head.raw);
    }
    std::vector<uint8_t> plain(largest);
    ZSTD_DCtx* dctx = ZSTD_createDCtx();
    double best[3] = {1e300, 1e300, 1e300}, best_total = 1e300;
    for (int pass = 0; pass < passes; ++pass) {
        double total = 0;
        for (int g = 0; g < 3; ++g) {
            const auto t0 = std::chrono::steady_clock::now();
            for (const Frame& f : groups[g]) {
                const size_t got = ZSTD_decompressDCtx(dctx, plain.data(), f.head.raw, f.data, f.head.stored);
                if (got != f.head.raw) die("a frame failed to decode");
            }
            const double s = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
            best[g] = std::min(best[g], s);
            total += s;
        }
        best_total = std::min(best_total, total);
    }
    ZSTD_freeDCtx(dctx);
    std::printf("%s  zstd %s  min of %d\n", argv[2], ZSTD_versionString(), passes);
    uint64_t all = 0;
    for (int g = 0; g < 3; ++g) {
        uint64_t raw = 0;
        for (const Frame& f : groups[g]) raw += f.head.raw;
        all += raw;
        if (!groups[g].empty())
            std::printf("  %-8s %7zu frames %9.1f MB %9.2f ms %7.0f MB/s\n", kNames[g], groups[g].size(),
                        raw / 1e6, best[g] * 1e3, raw / 1e6 / best[g]);
    }
    std::printf("  %-8s %14s %9.1f MB %9.2f ms %7.0f MB/s\n", "all", "", all / 1e6, best_total * 1e3,
                all / 1e6 / best_total);
    return 0;
}

}  // namespace

int main(int argc, char** argv) {
    const std::string mode = argc > 1 ? argv[1] : "";
    if (mode == "extract" && argc > 3) return extract(argc, argv);
    if (mode == "check" && argc > 2) return check(argc, argv);
    if (mode == "run" && argc > 2) return run(argc, argv);
    std::fprintf(stderr, "usage: %s extract <out.zfs> <file>... | check <set.zfs>... | run <set.zfs> [passes]\n", argv[0]);
    return 2;
}
