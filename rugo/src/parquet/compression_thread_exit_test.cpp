// A thread's decompression contexts must be freed when the thread exits.
//
// Every remote scan builds its own decode pool and joins it when the scan ends, so a
// context that outlives its thread is lost for good: ~96 KB per decode thread per scan
// (measured in production 2026-12-24: 10,085 of them, 945 MB, in one 31-hour process).
// libdeflate's are counted by wrapping the create/free calls compression.cpp makes, and our
// zstd decoder's by watching operator new and delete for a block of its Workspace's size.

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <new>
#include <thread>

#include "libdeflate.h"
#include "zstd/mabel_zstd.cpp"  // for the size of Workspace, which the header leaves undefined

static std::atomic<int> zstd_made{0}, zstd_freed{0}, gzip_made{0}, gzip_freed{0};

// The threads run one at a time, so there is never more than one live workspace to remember.
static std::atomic<void*> workspace{nullptr};

void* operator new(size_t size) {
    void* p = std::malloc(size);
    if (p == nullptr) throw std::bad_alloc();
    if (size == sizeof(mabel::zstd::Workspace)) {
        ++zstd_made;
        workspace = p;
    }
    return p;
}
void operator delete(void* p) noexcept {
    if (p != nullptr && p == workspace) {
        ++zstd_freed;
        workspace = nullptr;
    }
    std::free(p);
}
void operator delete(void* p, size_t) noexcept { operator delete(p); }

static libdeflate_decompressor* counted_gzip_create() {
    ++gzip_made;
    return libdeflate_alloc_decompressor();
}
[[maybe_unused]] static void counted_gzip_free(libdeflate_decompressor* d) {
    ++gzip_freed;
    libdeflate_free_decompressor(d);
}

#define libdeflate_alloc_decompressor counted_gzip_create
#define libdeflate_free_decompressor counted_gzip_free
#include "compression.cpp"

// "opteryx!" as one zstd frame (single segment, one raw block) and as one gzip member.
static const uint8_t kZstd[] = {0x28, 0xb5, 0x2f, 0xfd, 0x20, 0x08, 0x41, 0x00, 0x00,
                                'o',  'p',  't',  'e',  'r',  'y',  'x',  '!'};
static const uint8_t kGzip[] = {0x1f, 0x8b, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0xff,
                                0xcb, 0x2f, 0x28, 0x49, 0x2d, 0xaa, 0xac, 0x50, 0x04, 0x00,
                                0xd7, 0xd2, 0x79, 0x70, 0x08, 0x00, 0x00, 0x00};

int main() {
    using rugo::compression::CompressionCodec;
    using rugo::compression::DecompressIntoRaw;
    constexpr int kThreads = 64, kPages = 5;
    std::atomic<int> wrong{0};

    for (int t = 0; t < kThreads; ++t) {
        std::thread([&] {
            for (int i = 0; i < kPages; ++i) {
                uint8_t out[8] = {};
                DecompressIntoRaw(kZstd, sizeof kZstd, 8, CompressionCodec::ZSTD, out);
                if (std::memcmp(out, "opteryx!", 8) != 0) ++wrong;
                std::memset(out, 0, sizeof out);
                DecompressIntoRaw(kGzip, sizeof kGzip, 8, CompressionCodec::GZIP, out);
                if (std::memcmp(out, "opteryx!", 8) != 0) ++wrong;
            }
        }).join();
    }

    std::printf("zstd made %d freed %d | gzip made %d freed %d | wrong pages %d\n",
                zstd_made.load(), zstd_freed.load(), gzip_made.load(), gzip_freed.load(),
                wrong.load());
    // One per thread (reused across its pages), and every one freed.
    const bool ok = wrong == 0 && zstd_made == kThreads && zstd_freed == kThreads &&
                    gzip_made == kThreads && gzip_freed == kThreads;
    std::puts(ok ? "ALL PASS" : "FAIL: decompression contexts outlive their threads");
    return ok ? 0 : 1;
}
