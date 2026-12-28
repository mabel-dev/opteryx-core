// The decoder behind mabel_zstd.hpp. From the bottom up: bit readers, FSE tables, Huffman
// literals, the sequence section, the sequence loop, blocks, frames, and the public calls.
//
// Two loops are fast, the one over sequences and the one over Huffman symbols. Each checks once
// for a batch of steps that the largest possible step fits as many times, and leaves the rest,
// near the ends of its buffers, to code that checks every step.
//
// Everything read from src is untrusted. A length is checked against the bytes that are left
// before it is used, and the first bad value ends the call, so no state from a refused block is
// ever used again.

#if defined(__aarch64__) && defined(__GNUC__) && !defined(__clang__)
#define MABEL_GCC_ARM 1
// GCC's first scheduling pass delays the steps that the next sequence waits for. It must come before
// the includes, so that every function here has the same options and can be inlined into any other.
#pragma GCC optimize("no-schedule-insns")
#endif

#include "mabel_zstd.hpp"

// All of xxHash's functions become static, so this file neither exports nor needs its symbols,
// whichever other copies are linked into the same library.
#define XXH_INLINE_ALL
#define XXH_NO_XXH3
#include "../../cyan4973/xxhash.h"

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <utility>

#if defined(__BMI2__) || defined(__AVX2__)
#include <immintrin.h>
#elif defined(__aarch64__)
#include <arm_neon.h>
#endif

#define MABEL_INLINE inline __attribute__((always_inline))
#define MABEL_RARE(x) __builtin_expect(!!(x), 0)

namespace mabel::zstd {
namespace {

static_assert(std::endian::native == std::endian::little && sizeof(size_t) == 8);

constexpr uint32_t kFrameMagic = 0xFD2FB528;
constexpr uint32_t kSkippableMagic = 0x184D2A50;  // the low four bits are free
constexpr size_t kMaxBlock = size_t{128} << 10;
constexpr uint64_t kUnknownSize = UINT64_MAX;
constexpr uint64_t kWindowEnd = uint64_t{1} << 32;  // libzstd takes any window below this

MABEL_INLINE uint64_t load_le(const uint8_t* p, size_t bytes) {
    uint64_t v = 0;
    std::memcpy(&v, p, bytes);
    return v;
}

// memcpy and memset may not be given the null dst of an empty output, even for no bytes.
void copy_bytes(uint8_t* to, const uint8_t* from, size_t n) {
    if (n > 0) std::memcpy(to, from, n);
}

void fill_bytes(uint8_t* to, uint8_t value, size_t n) {
    if (n > 0) std::memset(to, value, n);
}

struct Input {
    const uint8_t* at;
    size_t left;

    void skip(size_t n) {
        at += n;
        left -= n;
    }
};

// ---------------------------------------------------------------- bit streams

// Reads a bitstream backwards from its last byte. Loads may start up to 8 bytes before it, which
// is always inside src: a frame header, a block header and a section header come first.
struct BackwardBits {
    const uint8_t* data = nullptr;
    size_t left = 0;  // unread bits; the next read takes the highest of them
    bool overrun = false;

    bool open(const uint8_t* src, size_t size) {
        if (size == 0 || src[size - 1] == 0) return false;
        // The highest set bit of the last byte is an end mark, not data.
        data = src;
        left = size * 8 - 9 + static_cast<size_t>(std::bit_width(src[size - 1]));
        return true;
    }

    // The unread bits from the top of the word down: 57 or more, or all that are left. What
    // follows the last of them is not part of the stream.
    uint64_t peek() const {
        const size_t end = (left + 7) / 8;
        return load_le(data + end - 8, 8) << (end * 8 - left);
    }

    // At most 32 bits.
    uint32_t read(uint32_t n) {
        if (n == 0) return 0;
        if (n > left) {
            overrun = true;
            return 0;
        }
        const uint64_t word = peek();
        left -= n;
        return static_cast<uint32_t>(word >> (64 - n));
    }
};

// ---------------------------------------------------------------- FSE tables

// An entry of a table, held in one register. By its lowest bit:
//     0   minus its extra bits and, except for an offset, its state bits, in 8 bits
//     8   state bits
//    16   set if it means no literals, or a repeat of the last offset
//    17   set if it is not for the fast loop
//    20   extra bits
//    28   base, to which the value of the extra bits is added
//    55   next state, above three zeros: shifted down by 52 it is an offset in bytes
// A sequence's fields lie in its word from the top down: extra bits of offset, match and literals, then
// states of literals, match and offset. One that ends E bits down is brought to the bottom by a shift
// of 64 - E, of which only the low six bits count, so sums of the counts above are those shifts.
// Those sums carry at most 2 out of the low byte and state bits come to at most 26, so nothing
// reaches bit 16 from below. Bits 17 to 19 of a sum of three entries are zero unless one of them has
// bit 17, or two have bit 16, which is a repeat of the offset before the last.
constexpr uint32_t kStateBitsAt = 8, kExtraAt = 20, kBaseAt = 28, kStateAt = 55;
// The base has 24 bits, clear of the three zeros, and the state the nine that are left.
static_assert(kExtraAt + 8 == kBaseAt && kBaseAt + 24 == kStateAt - 3 && kStateAt + 9 == 64);
constexpr uint64_t kHalfRare = 1u << 16;
constexpr uint64_t kRare = 1u << 17;
constexpr uint64_t kAnyRare = 7u << 17;

constexpr uint64_t make_entry(uint64_t base, uint64_t extra, uint64_t flags) {
    return base << kBaseAt | extra << kExtraAt | (-extra & 0xFF) | flags;
}

MABEL_INLINE uint32_t next_state(uint64_t e) { return static_cast<uint32_t>(e >> kStateAt); }
MABEL_INLINE uint32_t state_bits(uint64_t e) { return static_cast<uint8_t>(e >> kStateBitsAt); }
MABEL_INLINE constexpr uint32_t extra_bits(uint64_t e) { return static_cast<uint8_t>(e >> kExtraAt); }
MABEL_INLINE uint32_t base_of(uint64_t e) { return static_cast<uint32_t>(e >> kBaseAt) & 0xFFFFFF; }

struct FseCounts {
    int16_t count[256];  // -1 is a symbol rarer than one in the table's size
    uint32_t symbols;
    uint32_t log;
};

// Reads a table description and returns the bytes it takes, or 0 if it is not valid. On success
// the counts fill a table of 1 << log exactly, with no more than max_symbol + 1 symbols.
size_t read_fse_counts(const uint8_t* src, size_t size, uint32_t max_symbol, uint32_t max_log,
                       FseCounts& out) {
    size_t at = 0;  // in bits, lowest first; those past the end read as 0 and are refused below
    const auto peek = [&](uint32_t n) {
        const size_t byte = std::min(at / 8, size);
        const uint64_t word = size - byte >= 4 ? load_le(src + byte, 4) : load_le(src + byte, size - byte);
        return static_cast<uint32_t>(word >> (at % 8)) & ((1u << n) - 1);
    };

    out.log = peek(4) + 5;
    at = 4;
    if (out.log > max_log) return 0;
    std::memset(out.count, 0, sizeof out.count);

    uint32_t symbol = 0;
    uint32_t remaining = (1u << out.log) + 1;
    while (remaining > 1) {
        if (symbol > max_symbol || at > size * 8) return 0;
        // One of remaining + 1 values, so the smallest of them can do with a bit less.
        const uint32_t bits = static_cast<uint32_t>(std::bit_width(remaining));
        const uint32_t half = 1u << (bits - 1);
        const uint32_t short_codes = 2 * half - 1 - remaining;
        uint32_t value = peek(bits);
        if ((value & (half - 1)) < short_codes) {
            value &= half - 1;
            at += bits - 1;
        } else {
            if (value >= half) value -= short_codes;
            at += bits;
        }
        const int count = static_cast<int>(value) - 1;
        remaining -= count < 0 ? 1 : static_cast<uint32_t>(count);
        out.count[symbol++] = static_cast<int16_t>(count);
        if (count == 0) {
            uint32_t zeros;
            do {
                zeros = peek(2);
                at += 2;
                symbol += zeros;
            } while (zeros == 3 && symbol <= max_symbol);
        }
    }
    if (at > size * 8) return 0;
    out.symbols = symbol;
    return (at + 7) / 8;
}

// Fills 1 << log entries from counts that add up to exactly that. codes[s] is what an entry for
// symbol s holds besides its states. Entries of offsets leave the state bits out of their low byte.
constexpr void build_fse_table(const int16_t* count, uint32_t symbols, uint32_t log, const uint64_t* codes,
                               bool of_offsets, uint64_t* table) {
    const uint32_t size = 1u << log;
    uint16_t next[256];
    uint8_t symbol_at[512];
    uint32_t end = size;  // the rarest symbols take the cells from here up
    for (uint32_t s = 0; s < symbols; ++s) {
        next[s] = static_cast<uint16_t>(count[s] < 0 ? 1 : count[s]);
        if (count[s] < 0) symbol_at[--end] = static_cast<uint8_t>(s);
    }
    // The others are dealt out in steps that visit every cell once, passing over the rarest's.
    const uint32_t step = (size >> 1) + (size >> 3) + 3;
    uint32_t cell = 0;
    for (uint32_t s = 0; s < symbols; ++s) {
        for (int i = 0; i < count[s]; ++i) {
            symbol_at[cell] = static_cast<uint8_t>(s);
            do {
                cell = (cell + step) & (size - 1);
            } while (cell >= end);
        }
    }
    for (uint32_t i = 0; i < size; ++i) {
        const uint32_t s = symbol_at[i];
        const uint32_t state = next[s]++;
        const uint32_t bits = log + 1 - static_cast<uint32_t>(std::bit_width(state));
        const uint64_t low = (codes[s] - (of_offsets ? 0 : bits)) & 0xFF;  // wraps within its byte
        table[i] = (codes[s] & ~uint64_t{0xFF}) + low + (uint64_t{bits} << kStateBitsAt) +
                   (uint64_t{(state << bits) - size} << kStateAt);
    }
}

// ---------------------------------------------------------------- sequence codes

// The fast loop's largest sequence. Its copies are of these fixed sizes, whatever the length.
// Longer ones leave fewer sequences to any_sequence but cost every other one more instructions.
constexpr uint32_t kMaxFastLiterals = 32;
constexpr uint32_t kMaxFastMatch = 32;
constexpr uint32_t kMaxFastOffsetBits = kStateAt - 3 - kBaseAt;  // the most whose base fits an entry

// Each length code starts where the one before it ends.
template <size_t N>
constexpr std::array<uint64_t, N> length_codes(uint32_t first, uint32_t longest_fast,
                                               const uint8_t (&extra)[N]) {
    std::array<uint64_t, N> codes{};
    for (size_t i = 0; i < N; ++i) {
        const uint32_t end = first + (1u << extra[i]);
        const uint64_t flags = (first == 0 ? kHalfRare : 0) | (end - 1 > longest_fast ? kRare : 0);
        codes[i] = make_entry(first, extra[i], flags);
        first = end;
    }
    return codes;
}

constexpr auto kLiteralCodes = length_codes<36>(
    0, kMaxFastLiterals, {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1,
                          1, 1, 2, 2, 3, 3, 4, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16});

constexpr auto kMatchCodes = length_codes<53>(
    3, kMaxFastMatch, {0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                       0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1,
                       2, 2, 3, 3, 4, 4, 5, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16});

// Codes 0 and 1 are the repeats, with base 0 and 1. The others are real: values of 1 to 3 being
// repeats too, an offset is its value less 3.
constexpr uint32_t offset_base(uint32_t code) { return code < 2 ? code : (1u << code) - 3; }

constexpr auto kOffsetCodes = [] {
    std::array<uint64_t, 32> codes{};
    for (uint32_t i = 0; i < 32; ++i) {
        const uint64_t flags = (i == 0 ? kHalfRare : 0) | (i == 1 || i > kMaxFastOffsetBits ? kRare : 0);
        codes[i] = make_entry(offset_base(i) & 0xFFFFFF, i, flags);
    }
    return codes;
}();

// The most extra bits of a code the fast loop takes.
template <size_t N>
constexpr uint32_t most_fast_bits(const std::array<uint64_t, N>& codes) {
    uint32_t most = 0;
    for (const uint64_t e : codes) most = std::max(most, (e & kRare) != 0 ? 0 : extra_bits(e));
    return most;
}

template <uint32_t Log, size_t Symbols, size_t N>
constexpr std::array<uint64_t, 1u << Log> predefined(const std::array<uint64_t, N>& codes, bool of_offsets,
                                                     const int16_t (&count)[Symbols]) {
    std::array<uint64_t, 1u << Log> entries{};
    build_fse_table(count, Symbols, Log, codes.data(), of_offsets, entries.data());
    return entries;
}

constexpr auto kLiteralPredefined = predefined<6>(
    kLiteralCodes, false, {4, 3, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 1, 1, 1, 2, 2,
                    2, 2, 2, 2, 2, 2, 2, 3, 2, 1, 1, 1, 1, 1, -1, -1, -1, -1});
constexpr auto kOffsetPredefined = predefined<5>(
    kOffsetCodes, true, {1, 1, 1, 1, 1, 1, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, -1, -1, -1, -1, -1});
constexpr auto kMatchPredefined = predefined<6>(
    kMatchCodes, false, {1, 4, 3, 2, 2, 2, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
                  1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, -1, -1, -1, -1, -1, -1, -1});

// ---------------------------------------------------------------- the sequence loop's contract

// Bytes past the literals that may be read, so that a loop can copy in fixed steps. The 8 before
// the bitstream may be too, as BackwardBits needs.
constexpr size_t kLiteralsSlack = 32;

// The entries of a block's tables, side by side so that the loop needs one address for all three.
struct SeqEntries {
    uint64_t ll[512], ml[512], of[256];
};

// Of the number of entries of each. 0 for an RLE table.
struct SeqLogs {
    uint32_t ll, of, ml;
};

struct SeqBlock {
    const uint8_t* bits;  // sequence bitstream only, read backwards from its last byte
    size_t bits_size;
    uint32_t count;       // may be 0: bits and tables are then meaningless, copy the literals
    SeqLogs logs;
    const SeqEntries* entries;
    const uint8_t* literals;  // always contiguous, never overlapping the output
    size_t literals_size;
    uint8_t* out;
    const uint8_t* out_start;  // first byte of history: no offset may reach before it
    uint8_t* out_limit;        // most this block may produce, and nothing is written past it
};

constexpr uint32_t kMaxHuffmanLog = 12;  // the format's writers stop at 11, but libzstd reads 12

}  // namespace

struct Workspace {
    // What a block may take over from the one before it. Reset for every frame.
    uint32_t rep[3];
    bool has_huffman;
    bool has_tables;
    uint32_t huffman_log;
    SeqLogs logs;
    SeqEntries entries;

    // By the next huffman_log bits: the symbol, above the 8 bits that say how many of them it took.
    // The last 3 are there only so that it can be filled in steps of 4.
    uint16_t huffman[(1u << kMaxHuffmanLog) + 3];
    uint8_t literals[kMaxBlock + kLiteralsSlack];

    void start_frame() {
        rep[0] = 1;
        rep[1] = 4;
        rep[2] = 8;
        has_huffman = has_tables = false;
    }
};

namespace {

// ---------------------------------------------------------------- Huffman literals

// Decodes the FSE-coded weights of a Huffman table. Returns how many, at most 255, or 0 if they are
// not valid.
size_t read_fse_weights(const uint8_t* src, size_t size, uint8_t* weights) {
    constexpr uint32_t kMaxLog = 6;
    constexpr uint32_t kMaxSymbols = 92;
    static constexpr auto kCodes = [] {
        std::array<uint64_t, kMaxSymbols> codes{};
        for (uint64_t s = 0; s < kMaxSymbols; ++s) codes[s] = s << kBaseAt;
        return codes;
    }();
    FseCounts counts;
    const size_t used = read_fse_counts(src, size, 255, kMaxLog, counts);
    if (used == 0) return 0;
    // A weight over 12 is refused if it is ever decoded. These limits on merely naming one have no
    // basis in the format: they are what fits libzstd's workspace.
    if (counts.symbols > (counts.log == kMaxLog ? 12 : kMaxSymbols)) return 0;
    uint64_t table[1u << kMaxLog];
    build_fse_table(counts.count, counts.symbols, counts.log, kCodes.data(), false, table);

    BackwardBits in;
    if (!in.open(src + used, size - used)) return 0;
    // Two states take turns. The stream has no count: it ends when one of them lacks the bits to
    // move on, and then the other gives one last weight.
    uint32_t state = in.read(counts.log);
    uint32_t other = in.read(counts.log);
    if (in.overrun) return 0;
    for (size_t n = 0; n < 254;) {
        const uint64_t e = table[state];
        weights[n++] = static_cast<uint8_t>(base_of(e));
        state = next_state(e) + in.read(state_bits(e));
        std::swap(state, other);
        if (in.overrun) {
            weights[n++] = static_cast<uint8_t>(base_of(table[state]));
            return n;
        }
    }
    return 0;  // the 256th symbol's weight is always implied, so 255 is the most
}

// Reads a Huffman table description and returns the bytes it takes, or 0 if it is not valid.
size_t read_huffman_table(const uint8_t* src, size_t size, Workspace& ws) {
    if (size == 0) return 0;
    uint8_t weights[256];
    size_t symbols, used;
    if (src[0] >= 128) {
        symbols = src[0] - 127u;
        used = 1 + (symbols + 1) / 2;
        if (used > size) return 0;
        for (size_t i = 0; i < symbols; ++i) weights[i] = src[1 + i / 2] >> (i % 2 == 0 ? 4 : 0) & 15;
    } else {
        used = 1 + size_t{src[0]};
        if (used > size) return 0;
        symbols = read_fse_weights(src + 1, used - 1, weights);
        if (symbols == 0) return 0;
    }

    uint8_t most = 0;
    for (size_t i = 0; i < symbols; ++i) most = std::max(most, weights[i]);
    if (most > kMaxHuffmanLog) return 0;
    // Counted and then sorted a quarter of the symbols beside the next, because neighbours often have
    // the same weight and would wait for each other's count. The last quarter also has the odd ones.
    const size_t part = symbols / 4;
    uint32_t counts[4][kMaxHuffmanLog + 1] = {};
    for (size_t i = 0; i < part; ++i) {
        for (size_t q = 0; q < 4; ++q) ++counts[q][weights[q * part + i]];
    }
    for (size_t i = 4 * part; i < symbols; ++i) ++counts[3][weights[i]];
    uint32_t count[kMaxHuffmanLog + 1];
    for (uint32_t w = 0; w <= kMaxHuffmanLog; ++w) count[w] = counts[0][w] + counts[1][w] + counts[2][w] + counts[3][w];
    // Weight w > 0 takes 2^(w-1) cells. The last symbol's is left out: it fills the table up to
    // the next power of two, and so must be a power of two itself.
    uint32_t total = 0;
    for (uint32_t w = 1; w <= kMaxHuffmanLog; ++w) {
        total += count[w] << (w - 1);
    }
    if (total == 0) return 0;
    const uint32_t log = static_cast<uint32_t>(std::bit_width(total));
    if (log > kMaxHuffmanLog) return 0;
    const uint32_t rest = (1u << log) - total;
    if (!std::has_single_bit(rest)) return 0;
    const uint32_t last = static_cast<uint32_t>(std::bit_width(rest));
    weights[symbols] = static_cast<uint8_t>(last);
    ++count[last];
    ++counts[3][last];
    if (count[1] < 2) return 0;  // the longest codes always come in pairs

    // Cells go to the lowest weight first, and within a weight to the lowest symbol. Unused symbols,
    // of weight 0, go after all others.
    uint32_t next[4][kMaxHuffmanLog + 1];
    uint32_t place = 0;
    for (uint32_t k = 1; k <= kMaxHuffmanLog + 1; ++k) {
        const uint32_t w = k % (kMaxHuffmanLog + 1);
        for (size_t q = 0; q < 4; ++q) {
            next[q][w] = place;
            place += counts[q][w];
        }
    }
    uint8_t sorted[256];
    for (size_t i = 0; i < part; ++i) {
        for (size_t q = 0; q < 4; ++q) sorted[next[q][weights[q * part + i]]++] = static_cast<uint8_t>(q * part + i);
    }
    for (size_t i = 4 * part; i <= symbols; ++i) sorted[next[3][weights[i]]++] = static_cast<uint8_t>(i);
    // In steps of 4 cells. What a symbol with fewer writes too much, the next one overwrites.
    uint16_t* cell = ws.huffman;
    const uint8_t* next_symbol = sorted;
    for (uint32_t w = 1; w <= log; ++w) {
        const uint32_t each = 1u << (w - 1);
        for (uint32_t k = count[w]; k > 0; --k) {
            const uint64_t four = (uint64_t{*next_symbol++} << 8 | (log + 1 - w)) * 0x0001000100010001;
            for (uint32_t i = 0; i < each; i += 4) std::memcpy(cell + i, &four, 8);
            cell += each;
        }
    }
    ws.huffman_log = log;
    return used;
}

// Decodes n symbols one at a time, which must take exactly the rest of the stream.
bool finish_huffman_stream(const Workspace& ws, BackwardBits in, uint8_t* out, size_t n) {
    for (uint8_t* const end = out + n; out < end;) {
        if (in.left == 0) return false;
        // This may look past the end of the stream. The bits there can't change a code that is whole,
        // and one that is not is refused.
        const uint32_t e = ws.huffman[in.peek() >> (64 - ws.huffman_log)];
        const uint32_t bits = e & 0xFF;
        if (bits > in.left) return false;
        *out++ = static_cast<uint8_t>(e >> 8);
        in.left -= bits;
    }
    return in.left == 0;
}

// `word` holds the 8 bytes at `at`, with the bits already used shifted out of the top. Its lowest
// bit is replaced by a 1, so that the zeros below that say how many were used.
struct HuffmanStream {
    const uint8_t* at;
    uint64_t word;
};

// Symbols of a stream per round, the last kAhead of them looked up in the old word while the next
// one is loading, and the longest code that allows as many.
constexpr int kPerRound = 3;
constexpr int kAhead = 2;
constexpr uint32_t kMaxRoundLog = 11;  // a table of 12 is legal, but no writer makes one
static_assert((kAhead + kPerRound) * kMaxRoundLog <= 56);

// Decodes kPerRound symbols of each stream `rounds` times. Moving `at` back over the whole bytes
// used leaves at most 7 bits of a new word used and one lost to the mark, so it has 56 to give:
// kAhead codes of this round, and kPerRound of the next before it is replaced. A round moves `at` by
// at most 7 bytes.
void decode_huffman_rounds(const uint16_t* table, uint32_t log, HuffmanStream (&streams)[4],
                           uint8_t* out, size_t part, size_t rounds) {
    HuffmanStream s[4];  // copies, which no write to `out` can alias
    std::copy_n(streams, 4, s);
    const auto decode = [&](int i, int k) {
        const uint32_t e = table[s[i].word >> (64 - log)];
        out[i * part + k] = static_cast<uint8_t>(e >> 8);
        s[i].word <<= e & 63;
        return e & 63;
    };
    for (uint8_t* const end = out + rounds * kPerRound; out < end; out += kPerRound) {
        for (int k = 0; k < kPerRound - kAhead; ++k) {
            for (int i = 0; i < 4; ++i) decode(i, k);
        }
        uint64_t next[4];
        for (int i = 0; i < 4; ++i) {
            const int used = std::countr_zero(s[i].word);
            s[i].at -= used >> 3;
            next[i] = (load_le(s[i].at, 8) | 1) << (used & 7);
        }
        for (int k = kPerRound - kAhead; k < kPerRound; ++k) {
            for (int i = 0; i < 4; ++i) next[i] <<= decode(i, k);
        }
        for (int i = 0; i < 4; ++i) s[i].word = next[i];
    }
    std::copy_n(s, 4, streams);
}

// Decodes n symbols from four streams, after a table of the sizes of the first three. Each stream
// holds the same share, rounded up, but the last, which has what is left. Each must be used up.
bool decode_huffman4(const Workspace& ws, Input src, uint8_t* out, size_t n) {
    constexpr size_t kJumpTable = 6;
    if (n < 6 || src.left < kJumpTable) return false;  // fewer than 6 can't be split this way
    const uint8_t* const sizes = src.at;
    src.skip(kJumpTable);
    BackwardBits in[4];
    HuffmanStream s[4];
    for (int i = 0; i < 4; ++i) {
        const size_t size = i < 3 ? load_le(sizes + 2 * i, 2) : src.left;
        if (size > src.left || !in[i].open(src.at, size)) return false;
        src.skip(size);
        s[i].at = in[i].data + size - 8;
        s[i].word = (load_le(s[i].at, 8) | 1) << (size * 8 - in[i].left);
    }
    const size_t part = (n + 3) / 4;
    const size_t last = n - 3 * part;
    size_t done = 0;
    while (ws.huffman_log <= kMaxRoundLog) {
        // The one check for a batch: that the last stream, which has the fewest, needs all these
        // symbols, and that no load starts more than 8 bytes before its stream, the same limit as
        // for BackwardBits. Bits from there are only ever used if the input is damaged, and then the
        // stream has less than nothing left.
        size_t rounds = (last - done) / kPerRound;
        for (int i = 0; i < 4; ++i) rounds = std::min(rounds, static_cast<size_t>(s[i].at + 8 - in[i].data) / 7);
        if (rounds == 0) break;
        decode_huffman_rounds(ws.huffman, ws.huffman_log, s, out + done, part, rounds);
        done += rounds * kPerRound;
    }
    for (int i = 0; i < 4; ++i) {
        const ptrdiff_t left = (s[i].at + 8 - in[i].data) * 8 - std::countr_zero(s[i].word);
        if (left < 0) return false;
        in[i].left = static_cast<size_t>(left);
        if (!finish_huffman_stream(ws, in[i], out + i * part + done, (i < 3 ? part : last) - done)) return false;
    }
    return true;
}

// Reads the literals section at the start of a block and moves `in` past it.
bool read_literals(Input& in, size_t block_max, Workspace& ws, SeqBlock& block) {
    enum { kRaw, kRle, kHuffman, kHuffmanRepeat };
    if (in.left == 0) return false;
    const uint32_t type = in.at[0] & 3;
    const uint32_t format = in.at[0] >> 2 & 3;

    if (type == kRaw || type == kRle) {
        const size_t header = format == 1 ? 2 : format == 3 ? 3 : 1;
        if (header > in.left) return false;
        const size_t size = load_le(in.at, header) >> (header == 1 ? 3 : 4);
        if (size > block_max) return false;
        in.skip(header);
        const size_t stored = type == kRaw ? size : 1;
        if (stored > in.left) return false;
        block.literals_size = size;
        if (type == kRaw && in.left - size >= kLiteralsSlack) {
            block.literals = in.at;
        } else {
            block.literals = ws.literals;
            if (type == kRaw) std::memcpy(ws.literals, in.at, size);
            else std::memset(ws.literals, in.at[0], size);
        }
        in.skip(stored);
        return true;
    }

    const size_t header = format < 2 ? 3 : format + 2;
    if (header > in.left) return false;
    const uint32_t size_bits = format < 2 ? 10 : format == 2 ? 14 : 18;
    const uint64_t sizes = load_le(in.at, header) >> 4;
    const size_t size = sizes & ((1u << size_bits) - 1);
    const size_t stored = sizes >> size_bits;
    if (size > block_max) return false;
    in.skip(header);
    if (stored > in.left) return false;

    size_t table_size = 0;
    if (type == kHuffman) {
        table_size = read_huffman_table(in.at, stored, ws);
        if (table_size == 0) return false;
        ws.has_huffman = true;
    } else if (!ws.has_huffman) {
        return false;
    }
    const Input streams{in.at + table_size, stored - table_size};
    BackwardBits one;
    if (format != 0 ? !decode_huffman4(ws, streams, ws.literals, size)
                    : !one.open(streams.at, streams.left) || !finish_huffman_stream(ws, one, ws.literals, size)) {
        return false;
    }
    block.literals = ws.literals;
    block.literals_size = size;
    in.skip(stored);
    return true;
}

// ---------------------------------------------------------------- sequences

// Sets a table's entries and log as its two mode bits say and moves `in` past any description of it.
template <size_t N, size_t Size>
bool read_table(Input& in, uint32_t mode, const std::array<uint64_t, N>& codes, uint32_t max_log,
                const std::array<uint64_t, Size>& preset, bool of_offsets, bool has_previous,
                uint64_t* entries, uint32_t& log) {
    enum { kPredefined, kRle, kFse, kRepeat };
    if (mode == kRepeat) return has_previous;
    if (mode == kPredefined) {
        std::copy(preset.begin(), preset.end(), entries);
        log = std::countr_zero(Size);
        return true;
    }
    if (mode == kRle) {
        if (in.left == 0 || in.at[0] >= N) return false;
        entries[0] = codes[in.at[0]];
        log = 0;
        in.skip(1);
        return true;
    }
    FseCounts counts;
    const size_t used = read_fse_counts(in.at, in.left, N - 1, max_log, counts);
    if (used == 0) return false;
    log = counts.log;
    build_fse_table(counts.count, counts.symbols, log, codes.data(), of_offsets, entries);
    in.skip(used);
    return true;
}

// Reads the header of the sequences section, which is all that is left of the block.
bool read_sequences_header(Input& in, Workspace& ws, SeqBlock& block) {
    if (in.left == 0) return false;
    const uint32_t first = in.at[0];
    const size_t header = first < 128 ? 1 : first < 255 ? 2 : 3;
    if (header > in.left) return false;
    block.count = header == 1 ? first
                : header == 2 ? (first - 128) * 256 + in.at[1]
                              : static_cast<uint32_t>(load_le(in.at + 1, 2)) + 0x7F00;
    in.skip(header);
    if (block.count == 0) return in.left == 0;

    if (in.left == 0) return false;
    const uint32_t modes = in.at[0];
    if ((modes & 3) != 0) return false;
    in.skip(1);
    SeqEntries& entries = ws.entries;
    const bool repeat = ws.has_tables;
    if (!read_table(in, modes >> 6, kLiteralCodes, 9, kLiteralPredefined, false, repeat, entries.ll, ws.logs.ll) ||
        !read_table(in, modes >> 4 & 3, kOffsetCodes, 8, kOffsetPredefined, true, repeat, entries.of, ws.logs.of) ||
        !read_table(in, modes >> 2 & 3, kMatchCodes, 9, kMatchPredefined, false, repeat, entries.ml, ws.logs.ml)) {
        return false;
    }
    ws.has_tables = true;
    block.logs = ws.logs;
    block.entries = &ws.entries;
    block.bits = in.at;
    block.bits_size = in.left;
    return true;
}

// The low n bits of v. Only the low byte of n counts, and it is below 64.
MABEL_INLINE uint64_t low_bits(uint64_t v, uint64_t n) {
#if defined(__BMI2__)
    return _bzhi_u64(v, static_cast<uint32_t>(n));
#else
    return v & ~(~uint64_t{0} << (n & 63));
#endif
}

// Only the low six bits of n count, as in the instruction.
MABEL_INLINE uint64_t shift_down(uint64_t v, uint64_t n) { return v >> (static_cast<int>(n) & 63); }

MABEL_INLINE void copy16(uint8_t* to, const uint8_t* from) { std::memcpy(to, from, 16); }

MABEL_INLINE void copy32(uint8_t* to, const uint8_t* from) {
#if defined(__AVX2__)
    // In one step: GCC, tuned for no particular CPU, makes two of a memcpy.
    _mm256_storeu_si256(reinterpret_cast<__m256i*>(to), _mm256_loadu_si256(reinterpret_cast<const __m256i*>(from)));
#else
    std::memcpy(to, from, 32);
#endif
}

// For offsets of 1 to 15: spread[o] repeats the first o bytes across 16, and back[o] is the
// smallest multiple of o that is at least 16, from where whole 16-byte steps are safe.
struct ShortOffsets {
    alignas(16) uint8_t spread[16][16];
    uint8_t back[16];
};
constexpr ShortOffsets kShort = [] {
    ShortOffsets s{};
    for (int o = 1; o < 16; ++o) {
        for (int i = 0; i < 16; ++i) s.spread[o][i] = static_cast<uint8_t>(i % o);
        s.back[o] = static_cast<uint8_t>((15 + o) / o * o);
    }
    return s;
}();

// Writes the first 16 bytes of a match with an offset of 1 to 15 and returns where the rest,
// from op + 16, can be copied from in steps of 16. Reads and writes nothing past op + 16.
MABEL_INLINE const uint8_t* start_short_match(uint8_t* op, size_t offset) {
#if defined(__AVX2__)
    const __m128i pattern = _mm_loadu_si128(reinterpret_cast<const __m128i*>(op - offset));
    const __m128i order = _mm_load_si128(reinterpret_cast<const __m128i*>(kShort.spread[offset]));
    _mm_storeu_si128(reinterpret_cast<__m128i*>(op), _mm_shuffle_epi8(pattern, order));
#elif defined(__aarch64__)
    vst1q_u8(op, vqtbl1q_u8(vld1q_u8(op - offset), vld1q_u8(kShort.spread[offset])));
#else
    for (int i = 0; i < 16; ++i) op[i] = op[i - static_cast<ptrdiff_t>(offset)];
#endif
    return op + 16 - kShort.back[offset];
}

constexpr uint32_t kSeen = 256;

struct SeqState {
    uint64_t ll, of, ml;  // the next sequence's entries
    int64_t left;         // the next unread bit is number `left` - 1 of the stream
    uint8_t* op;
    const uint8_t* lit;
    // The last offset is seen[top], and the two before it are below. `seen` itself is kept apart: an
    // array in here would keep every other member in memory.
    uint64_t top;
};

constexpr uint32_t kMaxPeek = 56;

// The n bits below bit `left`, for n of at most kMaxPeek: a load whose top byte holds bit `left`
// has at least that many. It starts no earlier than 7 bytes before `bits`, and since the end mark
// sits above every unread bit, it never passes the end.
MABEL_INLINE uint64_t peek(const uint8_t* bits, int64_t left, uint64_t n) {
    return shift_down(load_le(bits + (left >> 3) - 7, 8), (static_cast<uint64_t>(left) | 56) - n);
}

// One sequence of any kind, with every check. No output is written unless it is valid.
MABEL_INLINE Status any_sequence(const SeqBlock& b, SeqState& s, uint32_t* seen, bool last) {
    const uint64_t ll = s.ll, of = s.of, ml = s.ml;
    const uint32_t length_bits = extra_bits(ll) + extra_bits(ml);
    const uint32_t states_bits = last ? 0 : state_bits(ll) + state_bits(of) + state_bits(ml);
    const uint32_t total = extra_bits(of) + length_bits + states_bits;
    if (total > s.left) return Status::kCorrupt;

    // Three fields, the first read being the highest. Nearly always one load holds them all;
    // otherwise each has its own, being at most 31, 32 and 26 bits.
    uint64_t states = peek(b.bits, s.left, total);
    uint64_t lengths = states >> states_bits;
    uint64_t offset_bits = lengths >> length_bits;
    if (MABEL_RARE(total > kMaxPeek)) {
        offset_bits = peek(b.bits, s.left, extra_bits(of));
        lengths = peek(b.bits, s.left - extra_bits(of), length_bits);
        states = peek(b.bits, s.left - extra_bits(of) - length_bits, states_bits);
    }
    s.left -= total;
    // The table's own bases of offsets lack the top bits of the largest.
    const uint32_t raw_base = extra_bits(of) > kMaxFastOffsetBits ? offset_base(extra_bits(of)) : base_of(of);
    const uint32_t raw = raw_base + static_cast<uint32_t>(low_bits(offset_bits, extra_bits(of)));
    const size_t lit_len = base_of(ll) + low_bits(lengths, extra_bits(ll));
    const size_t match_len = base_of(ml) + low_bits(lengths >> extra_bits(ll), extra_bits(ml));
    if (!last) {
        s.of = b.entries->of[next_state(of) + low_bits(states, state_bits(of))];
        states >>= state_bits(of);
        s.ml = b.entries->ml[next_state(ml) + low_bits(states, state_bits(ml))];
        s.ll = b.entries->ll[next_state(ll) + low_bits(states >> state_bits(ml), state_bits(ll))];
    }

    uint32_t* const last_seen = seen + s.top;
    uint32_t offset;
    if (extra_bits(of) > 1) {
        last_seen[1] = offset = raw;
        ++s.top;
    } else {
        // Repeating the last offset right after its own match would be pointless, so without
        // literals the codes move on by one, and the last of them means one less than it.
        const uint32_t which = raw + (base_of(ll) == 0);
        offset = which == 3 ? last_seen[0] - 1 : last_seen[-static_cast<ptrdiff_t>(which)];
        if (which > 1) last_seen[-2] = last_seen[-1];
        if (which > 0) last_seen[-1] = last_seen[0];
        last_seen[0] = offset;
    }

    if (lit_len > static_cast<size_t>(b.literals + b.literals_size - s.lit)) return Status::kCorrupt;
    if (lit_len + match_len > static_cast<size_t>(b.out_limit - s.op)) return Status::kOutputTooSmall;
    if (offset == 0 || offset > static_cast<size_t>(s.op + lit_len - b.out_start)) return Status::kCorrupt;

    // The steps below write at most this far past the sequence, and read as far past its literals.
    constexpr size_t kOver = 32;
    if (MABEL_RARE(lit_len + match_len + kOver > static_cast<size_t>(b.out_limit - s.op))) {
        std::memcpy(s.op, s.lit, lit_len);
        s.op += lit_len;
        s.lit += lit_len;
        const uint8_t* const match = s.op - offset;
        for (size_t i = 0; i < match_len; ++i) s.op[i] = match[i];
        s.op += match_len;
        return Status::kOk;
    }

    // The first step is always taken. Most long matches end within the first 128 bytes, which spares
    // a loop exit that is hard to predict.
    copy32(s.op, s.lit);
    for (size_t i = 32; i < lit_len; i += 32) copy32(s.op + i, s.lit + i);
    s.op += lit_len;
    s.lit += lit_len;
    const uint8_t* from = s.op - offset;
    if (offset >= 32) {
        if (static_cast<size_t>(b.out_limit - s.op) >= match_len + 128) {
            for (size_t i = 0; i < 128; i += 32) copy32(s.op + i, from + i);
            for (size_t i = 128; i < match_len; i += 64) {
                for (size_t k = 0; k < 64; k += 32) copy32(s.op + i + k, from + i + k);
            }
        } else {
            for (size_t i = 0; i < match_len; i += 32) copy32(s.op + i, from + i);
        }
    } else {
        size_t i = 0;
        if (offset < 16) {
            from = start_short_match(s.op, offset) - 16;
            i = 16;
        }
        for (; i < match_len; i += 16) copy16(s.op + i, from + i);
    }
    s.op += match_len;
    return Status::kOk;
}

constexpr size_t kMaxFastOutput = kMaxFastLiterals + kMaxFastMatch;
constexpr int64_t kMaxFastBits =  // with the largest tables, of 9, 9 and 8 bits
    9 + 9 + 8 + most_fast_bits(kLiteralCodes) + most_fast_bits(kOffsetCodes);
static_assert(kMaxFastBits <= kMaxPeek && most_fast_bits(kMatchCodes) == 0);

// Makes GCC on ARM hold this address as it is. Left alone it derives the three tables' addresses from
// one, and adds the state after the bits have arrived: more steps for the next sequence to wait for.
template <typename T>
MABEL_INLINE const T* keep_address(const T* p) {
#ifdef MABEL_GCC_ARM
    asm("" : "+r"(p));
#endif
    return p;
}

// The entry at `index` past the next state of `e`. Only the index has to wait for the bitstream.
MABEL_INLINE uint64_t entry_at(const uint64_t* table, uint64_t e, uint64_t index) {
    const uint8_t* next = keep_address(reinterpret_cast<const uint8_t*>(table) + (e >> (kStateAt - 3)));
    return reinterpret_cast<const uint64_t*>(next)[index];
}

// The room check: how many of the largest fast sequences surely fit what is left of the output,
// the bitstream and `seen`, leaving out the block's last one, which updates no state. The fixed
// copies of any one end within the kMaxFastOutput bytes set aside for it.
MABEL_INLINE uint32_t fast_room(const SeqBlock& b, const SeqState& s, uint32_t todo) {
    const uint64_t output = static_cast<uint64_t>(b.out_limit - s.op) / kMaxFastOutput;
    const uint64_t input = static_cast<uint64_t>(s.left) / kMaxFastBits;
    return static_cast<uint32_t>(std::min({output, input, uint64_t{todo - 1}, kSeen - 2 - s.top}));
}

// `b` is a copy, which no write to the output can alias.
MABEL_INLINE Status all_sequences(const SeqBlock b, SeqState& s, uint32_t rep[3]) {
    uint32_t seen[kSeen];
    for (int i = 0; i < 3; ++i) seen[i] = rep[2 - i];
    s.top = 2;
    const uint8_t* const lit_end = b.literals + b.literals_size;
    const int64_t out_start = reinterpret_cast<int64_t>(b.out_start);
    const uint64_t* const ll_table = keep_address(b.entries->ll);
    const uint64_t* const ml_table = keep_address(b.entries->ml);
    const uint64_t* const of_table = keep_address(b.entries->of);

    for (uint32_t todo = b.count; todo > 0;) {
        if (s.top > kSeen / 2) {
            for (int i = 0; i < 3; ++i) seen[i] = seen[s.top - 2 + i];
            s.top = 2;
        }
        uint32_t n = fast_room(b, s, todo);
        todo -= n;
        // Never 0: any_sequence refuses the one way to get there, a repeat of 1 less 1.
        uint32_t offset = seen[s.top];
        for (; n > 0; --n) {
            const uint64_t ll = s.ll, of = s.of, ml = s.ml;
            // Each is 64 less the bits down to the end of the fields so far, in the low six bits.
            const uint64_t to_ll = of + ll, to_ml = of + (ll + ml);
            if (MABEL_RARE((to_ml & kAnyRare) != 0)) break;
            const uint64_t to_of = to_ml - state_bits(of);

            // The unread bits from the top down, 56 or more of them.
            const uint64_t word = load_le(b.bits + (s.left >> 3) - 7, 8) << (8 - (s.left & 7));
            s.left += static_cast<int8_t>(to_of);  // minus all the bits taken
            const uint64_t ll_field = shift_down(word, to_ll);
            s.ll = entry_at(ll_table, ll, low_bits(ll_field, ll >> kStateBitsAt));
            s.ml = entry_at(ml_table, ml, low_bits(shift_down(word, to_ml), ml >> kStateBitsAt));
            s.of = entry_at(of_table, of, low_bits(shift_down(word, to_of), of >> kStateBitsAt));
            const uint64_t lit_len =
                base_of(ll) + low_bits(shift_down(ll_field, ll >> kStateBitsAt), extra_bits(ll));
            const uint64_t match_len = base_of(ml);  // the matches that need extra bits are longer
            // Without extra bits it is a repeat of the last, and what is stored is left behind.
            const bool real = (of & kHalfRare) == 0;
            const uint32_t raw = base_of(of) + static_cast<uint32_t>(shift_down(word, of));
            seen[s.top + 1] = raw;
            s.top += real;
            offset = real ? raw : offset;

            // `lit` is not past its end yet, so this reads no further than the slack.
            copy32(s.op, s.lit);
            s.op += lit_len;
            s.lit += lit_len;
            // Signed, because op - offset may be below zero, and an address never reaches 2^63.
            const int64_t from_at = reinterpret_cast<int64_t>(s.op) - static_cast<int64_t>(offset);
            if (MABEL_RARE(s.lit > lit_end)) return Status::kCorrupt;
            if (MABEL_RARE(from_at < out_start)) return Status::kCorrupt;

            const uint8_t* from = reinterpret_cast<const uint8_t*>(from_at);
            if (offset >= 32) {
                copy32(s.op, from);
            } else {
                if (offset >= 16) copy16(s.op, from);
                else from = start_short_match(s.op, offset) - 16;
                copy16(s.op + 16, from + 16);
            }
            s.op += match_len;
        }
        todo += n;
        // Here for a rare sequence, for want of room, or at the end of a run. One sequence with
        // every check is right for all three.
        const Status status = any_sequence(b, s, seen, todo == 1);
        if (status != Status::kOk) return status;
        --todo;
    }
    for (int i = 0; i < 3; ++i) rep[i] = seen[s.top - i];
    return s.left == 0 ? Status::kOk : Status::kCorrupt;
}

// Decodes a block's sequences, trailing literals included. `rep` holds the three repeat offsets,
// updated for the next block. kOutputTooSmall means it would pass out_limit. Inlined into its caller,
// it is about 2% slower on both the M5 and Coffee Lake.
__attribute__((noinline)) Status decode_sequences(const SeqBlock& b, uint32_t rep[3], size_t* produced) {
    SeqState s;
    s.op = b.out;
    s.lit = b.literals;
    if (b.count > 0) {
        BackwardBits in;
        if (!in.open(b.bits, b.bits_size)) return Status::kCorrupt;
        s.ll = b.entries->ll[in.read(b.logs.ll)];
        s.of = b.entries->of[in.read(b.logs.of)];
        s.ml = b.entries->ml[in.read(b.logs.ml)];
        if (in.overrun) return Status::kCorrupt;
        s.left = static_cast<int64_t>(in.left);
        const Status status = all_sequences(b, s, rep);
        if (status != Status::kOk) return status;
    }

    const size_t tail = static_cast<size_t>(b.literals + b.literals_size - s.lit);
    if (tail > static_cast<size_t>(b.out_limit - s.op)) return Status::kOutputTooSmall;
    copy_bytes(s.op, s.lit, tail);
    *produced = static_cast<size_t>(s.op + tail - b.out);
    return Status::kOk;
}

// ---------------------------------------------------------------- frames and blocks

struct FrameHeader {
    uint64_t content_size;  // kUnknownSize if the frame does not say
    uint64_t window;
    size_t block_max;
    bool single_segment;
    bool checksum;
};

// Moves past any skippable frames and the next frame's header. *found is false at the end of src.
Status open_frame(Input& in, FrameHeader& header, bool* found) {
    *found = false;
    while (in.left > 0) {
        const uint32_t magic = static_cast<uint32_t>(load_le(in.at, std::min<size_t>(in.left, 4)));
        if (in.left < 4) {
            const uint32_t mask = (1u << (8 * in.left)) - 1;
            const bool could_be = magic == (kFrameMagic & mask) || (magic & ~15u) == (kSkippableMagic & mask);
            return could_be ? Status::kTruncated : Status::kCorrupt;
        }
        if ((magic & ~15u) == kSkippableMagic) {
            if (in.left < 8) return Status::kTruncated;
            const size_t size = load_le(in.at + 4, 4);
            if (size > in.left - 8) return Status::kTruncated;
            in.skip(8 + size);
            continue;
        }
        if (magic != kFrameMagic) return Status::kCorrupt;
        if (in.left < 5) return Status::kTruncated;

        const uint32_t descriptor = in.at[4];
        const uint32_t size_code = descriptor >> 6;
        header.single_segment = (descriptor & 0x20) != 0;
        header.checksum = (descriptor & 4) != 0;
        if ((descriptor & 8) != 0) return Status::kCorrupt;  // reserved
        const size_t window_bytes = header.single_segment ? 0 : 1;
        const size_t dictionary_bytes = (size_t{1} << (descriptor & 3)) >> 1;
        const size_t size_bytes = size_code == 0 ? (header.single_segment ? 1 : 0) : size_t{1} << size_code;
        in.skip(5);
        if (in.left < window_bytes + dictionary_bytes + size_bytes) return Status::kTruncated;

        if (!header.single_segment) {
            const uint64_t base = uint64_t{1} << (10 + (in.at[0] >> 3));
            header.window = base + base / 8 * (in.at[0] & 7);
        }
        in.skip(window_bytes);
        if (load_le(in.at, dictionary_bytes) != 0) return Status::kDictionary;
        in.skip(dictionary_bytes);
        header.content_size = size_bytes == 0 ? kUnknownSize : load_le(in.at, size_bytes);
        if (size_bytes == 2) header.content_size += 256;
        in.skip(size_bytes);
        if (header.single_segment) header.window = header.content_size;
        header.block_max = static_cast<size_t>(std::min<uint64_t>(header.window, kMaxBlock));
        *found = true;
        return Status::kOk;
    }
    return Status::kOk;
}

// A frame decoded in one piece needs no window, but libzstd refuses these and so do we.
Status check_one_shot(const FrameHeader& header) {
    return !header.single_segment && header.window >= kWindowEnd ? Status::kCorrupt : Status::kOk;
}

enum BlockType : uint32_t { kRawBlock, kRleBlock, kCompressedBlock, kReservedBlock };

struct BlockHeader {
    uint32_t type;
    bool last;
    size_t size;    // of the output, or for a compressed block of its body
    size_t stored;  // bytes that follow the header, known to be there
};

Status read_block_header(Input& in, size_t block_max, BlockHeader& block) {
    if (in.left < 3) return Status::kTruncated;
    const uint32_t bits = static_cast<uint32_t>(load_le(in.at, 3));
    in.skip(3);
    block.last = (bits & 1) != 0;
    block.type = bits >> 1 & 3;
    block.size = bits >> 3;
    block.stored = block.type == kRleBlock ? 1 : block.size;
    if (block.type == kReservedBlock || block.size > block_max) return Status::kCorrupt;
    return block.stored > in.left ? Status::kTruncated : Status::kOk;
}

// Adds up the most that a frame's blocks can produce, from their headers, until there are no more
// or the sum reaches `enough`. On an error *sum covers the blocks before it.
Status sum_blocks(Input& in, size_t block_max, uint64_t enough, uint64_t* sum) {
    *sum = 0;
    for (BlockHeader block{}; !block.last && *sum < enough;) {
        const Status status = read_block_header(in, block_max, block);
        if (status != Status::kOk) return status;
        *sum += block.type == kCompressedBlock ? block_max : block.size;
        in.skip(block.stored);
    }
    return Status::kOk;
}

struct Frame {
    FrameHeader header;
    uint64_t produced;
    bool done;
    XXH64_state_t hash;

    void start(Workspace& ws) {
        produced = 0;
        done = false;
        if (header.checksum) XXH64_reset(&hash, 0);
        ws.start_frame();
    }
};

// Decodes the frame's next block to `out`, where there is `room` for it, and after the last one checks
// the frame's size and checksum. Matches may reach back to `history`.
Status decode_block(Input& in, Frame& frame, Workspace& ws, uint8_t* out, const uint8_t* history,
                    size_t room, size_t* produced) {
    const FrameHeader& header = frame.header;
    BlockHeader block;
    Status status = read_block_header(in, header.block_max, block);
    if (status != Status::kOk) return status;

    const size_t allowed = static_cast<size_t>(
        std::min<uint64_t>(header.block_max, header.content_size - frame.produced));
    const size_t limit = std::min(allowed, room);
    size_t size = block.size;
    if (block.type == kCompressedBlock) {
        Input body{in.at, block.stored};
        SeqBlock sequences{};
        if (!read_literals(body, header.block_max, ws, sequences)) return Status::kCorrupt;
        if (!read_sequences_header(body, ws, sequences)) return Status::kCorrupt;
        sequences.out = out;
        sequences.out_start = history;
        sequences.out_limit = out + limit;
        status = decode_sequences(sequences, ws.rep, &size);
    } else if (size > limit) {
        status = Status::kOutputTooSmall;
    } else if (block.type == kRawBlock) {
        copy_bytes(out, in.at, size);
    } else {
        fill_bytes(out, in.at[0], size);
    }
    // With room for all that the frame may hold, wanting more is the frame's own fault.
    if (status == Status::kOutputTooSmall && room >= allowed) return Status::kCorrupt;
    if (status != Status::kOk) return status;
    in.skip(block.stored);

    frame.produced += size;
    if (header.checksum) XXH64_update(&frame.hash, out, size);
    if (block.last) {
        if (header.content_size != kUnknownSize && frame.produced != header.content_size) return Status::kCorrupt;
        if (header.checksum) {
            if (in.left < 4) return Status::kTruncated;
            if (load_le(in.at, 4) != (XXH64_digest(&frame.hash) & 0xFFFFFFFF)) return Status::kChecksum;
            in.skip(4);
        }
        frame.done = true;
    }
    *produced = size;
    return Status::kOk;
}

}  // namespace

// ---------------------------------------------------------------- public calls

const char* status_text(Status status) noexcept {
    switch (status) {
        case Status::kOk: return "no error";
        case Status::kCorrupt: return "the data is corrupt";
        case Status::kTruncated: return "the data is cut short";
        case Status::kOutputTooSmall: return "the data is larger than expected";
        case Status::kChecksum: return "the data does not match its checksum";
        case Status::kDictionary: return "the data needs a dictionary";
        case Status::kWindowTooLarge: return "the data needs a window over 128 MB";
    }
    return "unknown status";
}

Workspace& thread_workspace() {
    // Only a pointer lives in thread-local storage: a library loaded late has little of it.
    thread_local std::unique_ptr<Workspace> workspace;
    if (!workspace) workspace.reset(new Workspace);
    return *workspace;
}

Status decompress(const uint8_t* src, size_t src_size, uint8_t* dst, size_t dst_size,
                  size_t* produced, Workspace& workspace) noexcept {
    *produced = 0;
    Input in{src, src_size};
    size_t done = 0;
    for (;;) {
        Frame frame;
        bool found;
        Status status = open_frame(in, frame.header, &found);
        if (status == Status::kOk && found) status = check_one_shot(frame.header);
        if (status != Status::kOk) return status;
        if (!found) break;
        frame.start(workspace);
        const uint8_t* const start = dst + done;
        while (!frame.done) {
            size_t size;
            status = decode_block(in, frame, workspace, dst + done, start, dst_size - done, &size);
            if (status != Status::kOk) return status;
            done += size;
        }
    }
    *produced = done;
    return Status::kOk;
}

Status output_bound(const uint8_t* src, size_t src_size, size_t* bound) noexcept {
    *bound = 0;
    Input in{src, src_size};
    uint64_t total = 0;
    for (;;) {
        FrameHeader header;
        bool found;
        Status status = open_frame(in, header, &found);
        if (status == Status::kOk && found) status = check_one_shot(header);
        if (status != Status::kOk) return status;
        if (!found) break;
        uint64_t size;
        status = sum_blocks(in, header.block_max, UINT64_MAX, &size);
        if (status != Status::kOk) return status;
        if (header.checksum) {
            if (in.left < 4) return Status::kTruncated;
            in.skip(4);
        }
        if (header.content_size != kUnknownSize) size = header.content_size;
        if (size > UINT64_MAX - total) return Status::kCorrupt;
        total += size;
    }
    *bound = total;
    return Status::kOk;
}

Status frame_info(const uint8_t* src, size_t src_size, FrameInfo* info) noexcept {
    *info = {};
    if (src_size >= 8 && (load_le(src, 4) & ~uint64_t{15}) == kSkippableMagic) {
        const size_t size = load_le(src + 4, 4);
        if (size > src_size - 8) return Status::kTruncated;
        *info = {8 + size, true, 0};
        return Status::kOk;
    }
    Input in{src, src_size};
    FrameHeader header;
    bool found;
    Status status = open_frame(in, header, &found);
    if (status != Status::kOk) return status;
    if (!found) return Status::kTruncated;
    uint64_t sum;
    status = sum_blocks(in, header.block_max, UINT64_MAX, &sum);
    if (status != Status::kOk) return status;
    if (header.checksum) {
        if (in.left < 4) return Status::kTruncated;
        in.skip(4);
    }
    info->stored = src_size - in.left;
    info->declares_size = header.content_size != kUnknownSize;
    info->content_size = info->declares_size ? header.content_size : 0;
    return Status::kOk;
}

struct StreamReader::State {
    Input in;
    size_t src_size;
    Status status = Status::kOk;
    Frame frame;
    Workspace workspace;

    // The frame's latest output: [begin, end) is still to be read, and what is before it is
    // history. When it is full, the last `window` bytes move to the front.
    std::unique_ptr<uint8_t[]> buffer;
    size_t allocated = 0;
    size_t capacity = 0;  // of this frame, at most `allocated`
    size_t begin = 0;
    size_t end = 0;

    State(const uint8_t* src, size_t size) : in{src, size}, src_size(size) { frame.done = true; }

    Status start_frame() {
        if (frame.header.window > kMaxStreamWindow) return Status::kWindowTooLarge;
        // Room past the window costs memory, and less of it means moving the window more often:
        // half a window moves each byte of output about twice.
        const size_t window = static_cast<size_t>(frame.header.window);
        const uint64_t full = window + std::max(frame.header.block_max, window / 2);
        // A frame that turns out to be short needs no more than it holds. An error in its headers
        // is met again, and reported, when decoding gets there.
        Input ahead = in;
        uint64_t holds;
        sum_blocks(ahead, frame.header.block_max, full, &holds);
        capacity = static_cast<size_t>(std::min({full, holds, frame.header.content_size}));
        begin = end = 0;
        if (capacity > allocated) {
            // If this throws, output already copied for the caller is lost, so never resume.
            status = Status::kWindowTooLarge;
            allocated = 0;
            buffer.reset();
            buffer.reset(new uint8_t[capacity]);
            allocated = capacity;
            status = Status::kOk;
        }
        frame.start(workspace);
        return Status::kOk;
    }

    // Moves on to the next frame, all output before it having been read. *finished at the end of src.
    Status next_frame(bool* finished) {
        bool found;
        Status opened = open_frame(in, frame.header, &found);
        if (opened == Status::kOk && found) opened = start_frame();
        *finished = opened == Status::kOk && !found;
        return opened;
    }

    // How far back a match in the frame's next block may reach.
    size_t reach() const { return static_cast<size_t>(std::min(frame.header.window, frame.produced)); }

    // Takes the history from the caller's output, which ends at `output_end`, into the buffer.
    void keep_history(const uint8_t* output_end) {
        begin = end = reach();
        copy_bytes(buffer.get(), output_end - end, end);
    }

    // Decodes the frame's next block into the buffer, all output before it having been read.
    Status advance() {
        const size_t window = static_cast<size_t>(frame.header.window);
        if (capacity - end < frame.header.block_max && end > window) {
            std::memmove(buffer.get(), buffer.get() + end - window, window);
            end = window;
        }
        const uint8_t* const history = buffer.get() + (end > window ? end - window : 0);
        size_t size;
        const Status decoded = decode_block(in, frame, workspace, buffer.get() + end, history, capacity - end,
                                            &size);
        if (decoded != Status::kOk) return decoded;
        begin = end;
        end += size;
        return Status::kOk;
    }
};

StreamReader::StreamReader(const uint8_t* src, size_t src_size) : state_(new State(src, src_size)) {}
StreamReader::~StreamReader() = default;

Status StreamReader::read(uint8_t* dst, size_t capacity, size_t* produced) {
    State& s = *state_;
    *produced = 0;
    size_t done = 0;
    size_t latest = 0;    // how many bytes before dst + done are this frame's latest output
    bool direct = false;  // the frame's latest block went straight to dst, so the buffer is behind
    while (s.status == Status::kOk) {
        if (!direct) {
            const size_t n = std::min(capacity - done, s.end - s.begin);
            copy_bytes(dst + done, s.buffer.get() + s.begin, n);
            s.begin += n;
            done += n;
            latest += n;
        }
        bool finished = false;
        if (done < capacity && s.frame.done) {
            s.status = s.next_frame(&finished);
            latest = 0;
            direct = false;
            if (s.status != Status::kOk) break;
        }
        if (done == capacity || finished) {
            if (direct) s.keep_history(dst + done);
            *produced = done;
            return Status::kOk;
        }
        // Once dst holds all that a match can reach, decoding there saves copying through the buffer.
        if (latest >= s.reach() && capacity - done >= s.frame.header.block_max) {
            size_t size;
            s.status = decode_block(s.in, s.frame, s.workspace, dst + done, dst + done - s.reach(), capacity - done,
                                    &size);
            if (s.status != Status::kOk) break;
            done += size;
            latest += size;
            direct = true;
        } else {
            if (direct) s.keep_history(dst + done);
            direct = false;
            s.status = s.advance();
        }
    }
    return s.status;
}

size_t StreamReader::consumed() const noexcept { return state_->src_size - state_->in.left; }

}  // namespace mabel::zstd
