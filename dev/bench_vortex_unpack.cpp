// dev/bench_vortex_unpack.cpp — throughput of rugo's FastLanes bit-unpack kernel
// (rugo/src/vortex/fastlanes.hpp), the one decoder docs/VORTEX_FORMAT_PROPOSAL.md §8 risk 5
// says decides whether a Vortex scan can beat our Parquet scan.
//
// For each lane type and bit width it times, single-threaded:
//   kernel   unpack_block<T, W> over blocks that stay in cache (the kernel's own speed);
//   stream   unpack_range over 64 MiB of output (the kernel plus memory traffic);
//   scalar   a per-value decoder of the same layout (what a non-vectorised reader costs);
//   memcpy   copying the same output bytes (a bandwidth ceiling for `stream`).
// Every kernel result is first checked against the scalar decoder.
//
//   clang++ -O3 -std=c++20 -Irugo/src dev/bench_vortex_unpack.cpp -o /tmp/bench && /tmp/bench

#include "vortex/fastlanes.hpp"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <random>
#include <vector>

namespace fl = rugo::vortex::fastlanes;
using Clock = std::chrono::steady_clock;

namespace {

volatile uint64_t g_sink;   // keeps results alive

// The value at block index `idx`, read the slow way: find its lane and row, then its bits.
template <typename T>
T scalar_value(const T* packed, unsigned width, unsigned idx) {
    constexpr unsigned kBits = sizeof(T) * 8, kLanes = 1024 / kBits;
    if (width == 0) return 0;
    const unsigned lane = idx % kLanes;
    const unsigned s = idx / 128;
    const unsigned order = (idx - s * 128 - lane) / 16;
    const unsigned o = fl::kFlOrder[order];   // FL_ORDER is its own inverse
    const unsigned row = o * 8 + s;
    const unsigned start = row * width;
    const unsigned word = start / kBits, shift = start % kBits;
    uint64_t v = static_cast<uint64_t>(packed[kLanes * word + lane]) >> shift;
    if (shift + width > kBits) v |= static_cast<uint64_t>(packed[kLanes * (word + 1) + lane]) << (kBits - shift);
    const uint64_t mask = width == 64 ? ~uint64_t(0) : (uint64_t(1) << width) - 1;
    return static_cast<T>(v & mask);
}

template <typename T>
void scalar_block(const T* packed, unsigned width, T* out) {
    for (unsigned i = 0; i < 1024; ++i) out[i] = scalar_value(packed, width, i);
}

template <typename F>
double median_ns(F&& f, int reps) {
    std::vector<double> t;
    for (int r = 0; r < reps; ++r) {
        const auto a = Clock::now();
        f();
        t.push_back(std::chrono::duration<double, std::nano>(Clock::now() - a).count());
    }
    std::sort(t.begin(), t.end());
    return t[t.size() / 2];
}

template <typename T>
void run(const std::vector<unsigned>& widths) {
    constexpr unsigned kBits = sizeof(T) * 8;
    constexpr size_t kHotBlocks = 8;                               // 8 blocks: in L1/L2
    const size_t stream_blocks = (64u << 20) / (1024 * sizeof(T)); // 64 MiB of output
    std::mt19937_64 rng(42);
    std::vector<T> packed(stream_blocks * kBits * 1024 / kBits);   // widest case: W = kBits
    for (auto& w : packed) w = static_cast<T>(rng());
    std::vector<T> out(stream_blocks * 1024), check(1024);

    for (unsigned width : widths) {
        const size_t block_words = 1024 * width / kBits;
        auto fn = fl::unpack_fn<T>(width);
        for (size_t b = 0; b < kHotBlocks; ++b) {   // correctness first
            fn(packed.data() + b * block_words, out.data());
            scalar_block(packed.data() + b * block_words, width, check.data());
            if (std::memcmp(out.data(), check.data(), 1024 * sizeof(T)) != 0) {
                std::fprintf(stderr, "u%u width %u: kernel and scalar decoder disagree\n", kBits, width);
                std::exit(1);
            }
        }
        const int hot_iters = 2000;
        const double hot = median_ns([&] {
            for (int it = 0; it < hot_iters; ++it)
                for (size_t b = 0; b < kHotBlocks; ++b) fn(packed.data() + b * block_words, out.data() + b * 1024);
            g_sink = out[17];
        }, 9) / (hot_iters * kHotBlocks * 1024.0);
        const double scalar = median_ns([&] {
            for (size_t b = 0; b < kHotBlocks; ++b) scalar_block(packed.data() + b * block_words, width, out.data() + b * 1024);
            g_sink = out[17];
        }, 9) / (kHotBlocks * 1024.0);
        const double stream = median_ns([&] {
            fl::unpack_range<T>(reinterpret_cast<const uint8_t*>(packed.data()), width, 0, 0, stream_blocks * 1024, out.data());
            g_sink = out[17];
        }, 5) / (stream_blocks * 1024.0);
        const double copy = median_ns([&] {
            std::memcpy(out.data(), packed.data(), stream_blocks * 1024 * sizeof(T));
            g_sink = out[17];
        }, 5) / (stream_blocks * 1024.0);
        std::printf("u%-2u W=%2u  kernel %6.3f ns/val (%6.2f GB/s out)  scalar %6.3f ns/val  x%5.1f  "
                    "stream %6.3f ns/val (%6.2f GB/s)  memcpy %6.3f ns/val\n",
                    kBits, width, hot, sizeof(T) / hot, scalar, scalar / hot, stream, sizeof(T) / stream, copy);
    }
}

}  // namespace

int main() {
    run<uint8_t>({1, 3, 7, 8});
    run<uint16_t>({1, 5, 10, 15, 16});
    run<uint32_t>({1, 7, 13, 21, 31, 32});
    run<uint64_t>({1, 7, 13, 24, 40, 63, 64});
    return 0;
}
