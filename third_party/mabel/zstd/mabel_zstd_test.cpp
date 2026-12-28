// Tests for mabel::zstd (CORE-31), written against mabel_zstd.hpp and RFC 8878 only, with
// libzstd as the oracle. Design: docs/NATIVE_ZSTD_DESIGN.md §7. Run: make mabel-zstd-test.
//
// Frames come from two sources. A small assembler here writes each mode on purpose (libzstd's
// compressor can't be told to emit most of them), and libzstd's compressor writes the rest.
//
// The oracle for both entry points is libzstd's one-shot decoder, built with
// HUF_FORCE_DECOMPRESS_X1 and HUF_DISABLE_FAST_DECODE: only then does it require every Huffman
// stream to end exactly, as ours does. Ours may never accept what it refuses, or give other bytes.
// Every frame is parsed back to prove it holds the mode it is named for, and every hand-built
// frame must decode in libzstd to the assembler's own idea of the output, so a wrong assembler
// fails the run instead of testing nothing.

#define ZSTD_STATIC_LINKING_ONLY
#define FSE_STATIC_LINKING_ONLY

#include <zstd.h>
#include <zstd_errors.h>

#include <algorithm>
#include <atomic>
#include <cstdarg>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include <sanitizer/common_interface_defs.h>

#include "fse.h"
#include "zstd_internal.h"
#include "zstd_xxhash.h"

#include "mabel_zstd.hpp"

namespace {

namespace mz = mabel::zstd;
using mz::Status;
using Bytes = std::vector<uint8_t>;

// ------------------------------------------------------------------------- reporting

std::string current_case = "startup";
int failures = 0;
std::mutex report_mutex;

void fail(const char* fmt, ...) {
    std::lock_guard<std::mutex> lock(report_mutex);
    if (++failures > 60) return;
    std::fprintf(stderr, "FAIL [%s] ", current_case.c_str());
    va_list args;
    va_start(args, fmt);
    std::vfprintf(stderr, fmt, args);
    va_end(args);
    std::fputc('\n', stderr);
}

// A broken test is not a finding about the decoder, so it stops the run.
[[noreturn]] void die(const char* why) {
    std::fprintf(stderr, "TEST BUG [%s] %s\n", current_case.c_str(), why);
    std::exit(2);
}

void on_sanitizer_death() { std::fprintf(stderr, "FAIL [%s] sanitizer report above\n", current_case.c_str()); }

const char* name_of(Status s) {
    static const char* const kNames[] = {"kOk",       "kCorrupt",    "kTruncated",      "kOutputTooSmall",
                                         "kChecksum", "kDictionary", "kWindowTooLarge"};
    const unsigned i = static_cast<unsigned>(s);
    return i < 7 ? kNames[i] : "(not a Status)";
}

std::string hex(const Bytes& b) {
    std::string out;
    for (size_t i = 0; i < b.size() && i < 700; ++i) {
        char two[3];
        std::snprintf(two, sizeof two, "%02x", b[i]);
        out += two;
    }
    if (b.size() > 700) out += "...";
    return out;
}

// ------------------------------------------------------------------------- data

struct Rng {
    uint64_t state;
    uint32_t next() {
        state = state * 6364136223846793005ull + 1442695040888963407ull;
        return static_cast<uint32_t>(state >> 33);
    }
};

Bytes random_bytes(size_t n, uint64_t seed, unsigned symbols = 256) {
    Rng rng{seed};
    Bytes b(n);
    for (auto& c : b) c = static_cast<uint8_t>(rng.next() % symbols);
    return b;
}

// Skewed bytes with no useful matches: Huffman literals, many distinct symbols.
Bytes skewed_bytes(size_t n, uint64_t seed, unsigned symbols) {
    Rng rng{seed};
    Bytes b(n);
    for (auto& c : b) {
        const unsigned a = rng.next() % symbols, d = rng.next() % symbols;
        c = static_cast<uint8_t>(std::min(a, d));
    }
    return b;
}

Bytes text_bytes(size_t n, uint64_t seed) {
    static const char* const kWords[] = {"select ", "from ", "where ", "planet", "opteryx ", "the ",
                                         "2024-01-01,", "null,", "\n", "aaaaaaaaaaaaaaaa"};
    Rng rng{seed};
    Bytes b;
    b.reserve(n + 32);
    while (b.size() < n) {
        const char* w = kWords[rng.next() % 10];
        b.insert(b.end(), w, w + std::strlen(w));
        if (rng.next() % 7 == 0) b.push_back(static_cast<uint8_t>('0' + rng.next() % 10));
    }
    b.resize(n);
    return b;
}

void append(Bytes& to, const Bytes& from) { to.insert(to.end(), from.begin(), from.end()); }
Bytes cat(std::initializer_list<Bytes> parts) {
    Bytes out;
    for (const Bytes& p : parts) append(out, p);
    return out;
}
void put_le(Bytes& to, uint64_t value, int bytes) {
    for (int i = 0; i < bytes; ++i) to.push_back(static_cast<uint8_t>(value >> (8 * i)));
}
uint64_t get_le(const uint8_t* p, int bytes) {
    uint64_t v = 0;
    for (int i = 0; i < bytes; ++i) v |= static_cast<uint64_t>(p[i]) << (8 * i);
    return v;
}
unsigned high_bit(uint64_t v) { return 63 - static_cast<unsigned>(__builtin_clzll(v)); }

// ------------------------------------------------------------------------- assembler

// A zstd bitstream is written forwards and read backwards, closed by a 1 bit.
struct BitWriter {
    Bytes out;
    uint64_t acc = 0;
    int used = 0;
    void put(uint64_t value, int bits) {
        acc |= (value & ((uint64_t{1} << bits) - 1)) << used;
        used += bits;
        for (; used >= 8; used -= 8, acc >>= 8) out.push_back(static_cast<uint8_t>(acc));
    }
    Bytes finish() {
        put(1, 1);
        if (used) out.push_back(static_cast<uint8_t>(acc));
        return out;
    }
};

struct FseState {
    uint8_t symbol, bits;
    uint16_t base;
};
struct FseTable {
    unsigned log = 0;
    std::vector<FseState> states;
};

// RFC 8878 §4.1.1
FseTable build_fse(const std::vector<int16_t>& norm, unsigned log) {
    const uint32_t size = 1u << log;
    std::vector<uint8_t> symbols(size);
    std::vector<uint32_t> next(norm.size());
    uint32_t high = size - 1;
    for (size_t s = 0; s < norm.size(); ++s) {
        if (norm[s] == -1) {
            symbols[high--] = static_cast<uint8_t>(s);
            next[s] = 1;
        } else {
            next[s] = static_cast<uint32_t>(norm[s]);
        }
    }
    uint32_t pos = 0;
    const uint32_t step = (size >> 1) + (size >> 3) + 3;
    for (size_t s = 0; s < norm.size(); ++s) {
        for (int i = 0; i < norm[s]; ++i) {
            symbols[pos] = static_cast<uint8_t>(s);
            do {
                pos = (pos + step) & (size - 1);
            } while (pos > high);
        }
    }
    if (pos != 0) die("normalized counts do not fill the table");
    FseTable t{log, std::vector<FseState>(size)};
    for (uint32_t u = 0; u < size; ++u) {
        const uint32_t x = next[symbols[u]]++;
        const unsigned bits = log - high_bit(x);
        t.states[u] = {symbols[u], static_cast<uint8_t>(bits), static_cast<uint16_t>((x << bits) - size)};
    }
    return t;
}

// The state for `symbol` that reaches `after` (any state of the symbol when after < 0).
uint32_t fse_state(const FseTable& t, uint8_t symbol, int after) {
    for (uint32_t u = 0; u < t.states.size(); ++u) {
        const FseState& s = t.states[u];
        if (s.symbol != symbol) continue;
        if (after < 0 || (after >= s.base && after < s.base + (1 << s.bits))) return u;
    }
    die("symbol has no state in the table");
}

enum Mode { kPredefined = 0, kRle = 1, kFse = 2, kRepeat = 3 };
struct TableSpec {
    Mode mode = kPredefined;
    std::vector<int16_t> norm{};  // kFse
    unsigned log = 0;             // kFse
};
struct Seq {
    uint32_t ll, ml, ofv;  // ofv is the raw Offset_Value: 1..3 repeat, else offset + 3
};

enum LitType { kLitRaw = 0, kLitRle = 1, kLitHuffman = 2, kLitTreeless = 3 };
struct Literals {
    LitType type = kLitRaw;
    Bytes data{};
    // raw and RLE: header bytes 1..3; Huffman and treeless: size format 0..3. -1 picks the smallest.
    int form = -1;
    std::vector<uint8_t> weights{};  // Huffman: one per symbol, the last one included
};

struct HeaderOpts {
    int fcs_bytes = -1;  // 0, 1, 2, 4, 8; -1 picks a single-segment size
    bool single = true;
    uint8_t window_byte = 0x58;  // 2 MB
    bool checksum = false;
    bool bad_checksum = false;
    int dict_bytes = 0;
    uint32_t dict_id = 0;
    bool reserved_bit = false;
    bool unused_bit = false;
    int64_t fcs_lie = 0;
};

constexpr uint32_t kZstdMagic = 0xFD2FB528;

struct Frame {
    Bytes blocks;
    Bytes out;  // what the frame must decode to
    size_t last_header = 0;
    size_t largest_compressed = 0;
    bool any_block = false;
    uint32_t rep[3] = {1, 4, 8};
    FseTable prev[3];  // literal length, offset, match length
    std::vector<uint8_t> prev_weights;
    std::set<std::string> tags;  // repeat offset cases, which only the assembler can see

    void header(int type, size_t size) {
        last_header = blocks.size();
        any_block = true;
        put_le(blocks, (size << 3) | (static_cast<uint32_t>(type) << 1), 3);
    }
    Frame& raw(const Bytes& data) {
        header(0, data.size());
        append(blocks, data);
        append(out, data);
        return *this;
    }
    Frame& rle(uint8_t byte, size_t n) {
        header(1, n);
        blocks.push_back(byte);
        out.insert(out.end(), n, byte);
        return *this;
    }
    Frame& block(const Bytes& body) {  // a compressed block from literal bytes, for malformed input
        header(2, body.size());
        largest_compressed = std::max(largest_compressed, body.size());
        append(blocks, body);
        return *this;
    }

    Bytes literals_section(const Literals& lit) {
        const size_t n = lit.data.size();
        Bytes s;
        if (lit.type == kLitRaw || lit.type == kLitRle) {
            const int form = lit.form > 0 ? lit.form : n < 32 ? 1 : n < 4096 ? 2 : 3;
            if (form == 1) put_le(s, static_cast<unsigned>(lit.type) | (n << 3), 1);
            else put_le(s, static_cast<unsigned>(lit.type) | ((form == 2 ? 1 : 3) << 2) | (n << 4), form);
            if (lit.type == kLitRaw) append(s, lit.data);
            else s.push_back(n ? lit.data[0] : 0);
            return s;
        }
        const std::vector<uint8_t>& w = lit.type == kLitHuffman ? lit.weights : prev_weights;
        if (w.empty()) die("treeless literals with no earlier table");
        uint32_t total = 0;
        for (uint8_t x : w) total += x ? 1u << (x - 1) : 0;
        const unsigned max_bits = high_bit(total);
        std::vector<uint16_t> code(w.size());
        std::vector<uint8_t> bits(w.size());
        uint32_t start = 0;
        for (unsigned weight = 1; weight <= max_bits; ++weight) {
            for (size_t sym = 0; sym < w.size(); ++sym) {
                if (w[sym] != weight) continue;
                code[sym] = static_cast<uint16_t>(start >> (weight - 1));
                bits[sym] = static_cast<uint8_t>(max_bits + 1 - weight);
                start += 1u << (weight - 1);
            }
        }
        const auto stream = [&](size_t from, size_t to) {
            BitWriter bw;
            for (size_t i = to; i-- > from;) {
                const uint8_t c = lit.data[i];
                if (c >= w.size() || !w[c]) die("literal has no Huffman code");
                bw.put(code[c], bits[c]);
            }
            return bw.finish();
        };
        Bytes body;
        if (lit.type == kLitHuffman) {
            const size_t listed = w.size() - 1;
            if (listed > 128) die("too many weights for the direct form");
            body.push_back(static_cast<uint8_t>(127 + listed));
            for (size_t i = 0; i < listed; i += 2)
                body.push_back(static_cast<uint8_t>((w[i] << 4) | (i + 1 < listed ? w[i + 1] : 0)));
            prev_weights = w;
        }
        const int form = lit.form >= 0 ? lit.form : n < 256 ? 0 : n < 1000 ? 1 : n < 16000 ? 2 : 3;
        if (form == 0) {
            append(body, stream(0, n));
        } else {
            const size_t part = (n + 3) / 4;
            Bytes st[4];
            for (size_t k = 0; k < 4; ++k) st[k] = stream(std::min(n, k * part), k == 3 ? n : std::min(n, (k + 1) * part));
            for (int k = 0; k < 3; ++k) put_le(body, st[k].size(), 2);
            for (const Bytes& x : st) append(body, x);
        }
        const int width = form < 2 ? 10 : form == 2 ? 14 : 18;
        if (n >= (1u << width) || body.size() >= (1u << width)) die("literal sizes do not fit the size format");
        put_le(s, static_cast<unsigned>(lit.type) | (form << 2) | (static_cast<uint64_t>(n) << 4) |
                      (static_cast<uint64_t>(body.size()) << (4 + width)),
               form < 2 ? 3 : form == 2 ? 4 : 5);
        append(s, body);
        return s;
    }

    // RFC 8878 §3.1.1.5: apply one sequence to the model output and repeat offsets.
    void execute(const Seq& q, const Bytes& lits, size_t& lit_at) {
        if (lit_at + q.ll > lits.size()) die("sequences use more literals than the block has");
        out.insert(out.end(), lits.begin() + lit_at, lits.begin() + lit_at + q.ll);
        lit_at += q.ll;
        uint32_t offset;
        if (q.ofv > 3) {
            offset = q.ofv - 3;
            rep[2] = rep[1], rep[1] = rep[0], rep[0] = offset;
            tags.insert(q.ll ? "rep.new" : "rep.new.ll0");
        } else {
            const uint32_t index = q.ofv - 1 + (q.ll == 0);
            tags.insert((q.ll ? "rep.value" : "rep.ll0.value") + std::to_string(q.ofv));
            offset = index == 3 ? rep[0] - 1 : rep[index];
            if (index > 1) rep[2] = rep[1];
            if (index > 0) rep[1] = rep[0], rep[0] = offset;
        }
        if (offset == 0 || offset > out.size()) die("sequence offset is outside the output");
        for (uint32_t i = 0; i < q.ml; ++i) out.push_back(out[out.size() - offset]);
    }

    // count_form: bytes used for Number_of_Sequences (0 picks the smallest).
    // model = false for deliberately invalid sequences, whose output is never checked.
    Frame& compressed(const Literals& lit, const std::vector<Seq>& seqs = {}, TableSpec ll = {},
                      TableSpec of = {}, TableSpec ml = {}, int count_form = 0, bool model = true) {
        Bytes body = literals_section(lit);
        const size_t n = seqs.size();
        if (count_form == 0) count_form = n < 128 ? 1 : n < 0x7F00 ? 2 : 3;
        if (count_form == 1) body.push_back(static_cast<uint8_t>(n));
        else if (count_form == 2) body.push_back(static_cast<uint8_t>(128 + (n >> 8))), body.push_back(static_cast<uint8_t>(n));
        else body.push_back(255), put_le(body, n - 0x7F00, 2);
        size_t lit_at = 0;
        if (n) {
            const TableSpec* spec[3] = {&ll, &of, &ml};
            struct Code {
                uint8_t code[3];
                uint32_t extra[3];
                uint8_t extra_bits[3];
            };
            static const std::vector<uint32_t> ll_base = bases(LL_bits, MaxLL, 0);
            static const std::vector<uint32_t> ml_base = bases(ML_bits, MaxML, 3);
            std::vector<Code> codes;
            for (const Seq& q : seqs) {
                Code c;
                c.code[0] = code_for(ll_base, q.ll);
                c.extra_bits[0] = LL_bits[c.code[0]];
                c.extra[0] = q.ll - ll_base[c.code[0]];
                c.code[1] = static_cast<uint8_t>(high_bit(q.ofv));
                c.extra_bits[1] = c.code[1];
                c.extra[1] = q.ofv - (1u << c.code[1]);
                c.code[2] = code_for(ml_base, q.ml);
                c.extra_bits[2] = ML_bits[c.code[2]];
                c.extra[2] = q.ml - ml_base[c.code[2]];
                codes.push_back(c);
            }
            body.push_back(static_cast<uint8_t>((ll.mode << 6) | (of.mode << 4) | (ml.mode << 2)));
            FseTable table[3];
            for (int f = 0; f < 3; ++f) {
                if (spec[f]->mode == kPredefined) {
                    const int16_t* norm = f == 0 ? LL_defaultNorm : f == 1 ? OF_defaultNorm : ML_defaultNorm;
                    const size_t symbols = f == 0 ? MaxLL + 1 : f == 1 ? DefaultMaxOff + 1 : MaxML + 1;
                    table[f] = build_fse({norm, norm + symbols}, f == 1 ? 5 : 6);
                } else if (spec[f]->mode == kRle) {
                    const uint8_t symbol = codes[0].code[f];
                    for (const Code& c : codes)
                        if (c.code[f] != symbol) die("RLE table needs one code for every sequence");
                    body.push_back(symbol);
                    table[f] = {0, {{symbol, 0, 0}}};
                } else if (spec[f]->mode == kFse) {
                    uint8_t desc[512];
                    const size_t len = FSE_writeNCount(desc, sizeof desc, spec[f]->norm.data(),
                                                       static_cast<unsigned>(spec[f]->norm.size() - 1), spec[f]->log);
                    if (FSE_isError(len)) die("FSE_writeNCount failed");
                    body.insert(body.end(), desc, desc + len);
                    table[f] = build_fse(spec[f]->norm, spec[f]->log);
                } else {
                    if (prev[f].states.empty()) die("repeat mode with no earlier table");
                    table[f] = prev[f];
                }
                prev[f] = table[f];
            }
            // Written last to first; the decoder reads LL, OF, ML states, then per sequence the
            // OF, ML, LL extra bits and the LL, ML, OF state updates.
            BitWriter bw;
            int state[3] = {-1, -1, -1};
            for (size_t i = n; i-- > 0;) {
                const Code& c = codes[i];
                uint32_t mine[3];
                for (int f = 0; f < 3; ++f) mine[f] = fse_state(table[f], c.code[f], state[f]);
                if (i + 1 < n) {
                    for (int f : {1, 2, 0}) {
                        const FseState& s = table[f].states[mine[f]];
                        bw.put(static_cast<uint32_t>(state[f]) - s.base, s.bits);
                    }
                }
                for (int f = 0; f < 3; ++f) state[f] = static_cast<int>(mine[f]);
                bw.put(c.extra[0], c.extra_bits[0]);
                bw.put(c.extra[2], c.extra_bits[2]);
                bw.put(c.extra[1], c.extra_bits[1]);
            }
            for (int f : {2, 1, 0}) bw.put(static_cast<uint32_t>(state[f]), static_cast<int>(table[f].log));
            append(body, bw.finish());
        }
        if (body.size() > (128u << 10) && model) die("compressed block over 128 KB");
        const size_t before = out.size();
        if (model) {
            for (const Seq& q : seqs) execute(q, lit.data, lit_at);
            out.insert(out.end(), lit.data.begin() + lit_at, lit.data.end());
            if (out.size() - before > (128u << 10)) die("block decodes to over 128 KB");
        }
        return block(body);
    }

    static std::vector<uint32_t> bases(const U8* bits, int max_code, uint32_t first) {
        std::vector<uint32_t> base{first};
        for (int c = 0; c < max_code; ++c) base.push_back(base.back() + (1u << bits[c]));
        return base;
    }
    static uint8_t code_for(const std::vector<uint32_t>& base, uint32_t value) {
        return static_cast<uint8_t>(std::upper_bound(base.begin(), base.end(), value) - base.begin() - 1);
    }

    Bytes build(HeaderOpts o = {}) const {
        const size_t n = out.size();
        const uint64_t claim = n + o.fcs_lie;
        int fcs = o.fcs_bytes;
        // A single segment's window is its content size, which no block may exceed, compressed or not.
        if (fcs < 0 && o.single && largest_compressed > n) o.single = false, fcs = 4;
        if (fcs < 0) fcs = !o.single ? 0 : n < 256 ? 1 : n < 65792 ? 2 : 4;
        if (fcs == 1 && !o.single) die("a 1-byte content size needs a single segment");
        if (fcs == 0 && o.single) die("a single segment frame declares its size");
        Bytes f;
        put_le(f, kZstdMagic, 4);
        const int fcs_flag = fcs == 8 ? 3 : fcs == 4 ? 2 : fcs == 2 ? 1 : 0;
        const int dict_flag = o.dict_bytes == 4 ? 3 : o.dict_bytes;
        f.push_back(static_cast<uint8_t>((fcs_flag << 6) | (o.single << 5) | (o.unused_bit << 4) |
                                         (o.reserved_bit << 3) | (o.checksum << 2) | dict_flag));
        if (!o.single) f.push_back(o.window_byte);
        put_le(f, o.dict_id, o.dict_bytes);
        put_le(f, fcs == 2 ? claim - 256 : claim, fcs);
        Bytes b = blocks;
        if (!any_block) b = {0, 0, 0};
        b[any_block ? last_header : 0] |= 1;
        append(f, b);
        if (o.checksum) put_le(f, static_cast<uint32_t>(ZSTD_XXH64(out.data(), n, 0)) ^ (o.bad_checksum ? 0x80000000u : 0), 4);
        return f;
    }
};

Bytes skippable(unsigned variant, const Bytes& data) {
    Bytes f;
    put_le(f, 0x184D2A50 + variant, 4);
    put_le(f, data.size(), 4);
    append(f, data);
    return f;
}

// ------------------------------------------------------------------------- inspector

struct Seen {
    std::set<std::string> tags;
    std::vector<size_t> frame_ends;
    bool all_declare_size = true;
};

// Reads the headers of well-formed frames and names every mode they hold.
Seen inspect(const Bytes& src) {
    Seen seen;
    auto& t = seen.tags;
    size_t at = 0, frames = 0;
    const auto need = [&](size_t n) {
        if (at + n > src.size()) die("inspector ran off the end of a frame the test built");
    };
    while (at < src.size()) {
        need(4);
        const uint32_t magic = static_cast<uint32_t>(get_le(&src[at], 4));
        if ((magic & 0xFFFFFFF0u) == 0x184D2A50) {
            need(8);
            at += 8 + get_le(&src[at + 4], 4);
            t.insert("skippable");
            seen.frame_ends.push_back(at);
            continue;
        }
        if (magic != kZstdMagic) die("inspector: bad magic");
        if (++frames == 2) t.insert("multiframe");
        need(5);
        const uint8_t fhd = src[at + 4];
        at += 5;
        const bool single = fhd & 32;
        t.insert(single ? "fh.single" : "fh.window");
        if (!single) ++at;
        const int dict = (fhd & 3) == 3 ? 4 : fhd & 3;
        if (dict) t.insert("fh.dict" + std::to_string(dict));
        at += dict;
        const int fcs = (fhd >> 6) == 0 ? (single ? 1 : 0) : 1 << (fhd >> 6);
        t.insert("fh.fcs" + std::to_string(fcs));
        if (!fcs) seen.all_declare_size = false;
        at += fcs;
        for (size_t blocks = 1;; ++blocks) {
            need(3);
            const uint32_t h = static_cast<uint32_t>(get_le(&src[at], 3));
            at += 3;
            const bool last = h & 1;
            const uint32_t type = (h >> 1) & 3, size = h >> 3;
            if (type == 3) die("inspector: reserved block");
            const size_t stored = type == 1 ? 1 : size;
            need(stored);
            if (last && blocks > 1) t.insert("block.multi");
            if (last && size == 0 && type == 0) t.insert("block.empty_last");
            t.insert(type == 0 ? "block.raw" : type == 1 ? "block.rle" : "block.compressed");
            if (type == 2) {
                const uint8_t* p = &src[at];
                const unsigned lt = p[0] & 3, sf = (p[0] >> 2) & 3;
                size_t head, payload;
                if (lt < 2) {
                    head = (sf & 1) == 0 ? 1 : sf == 1 ? 2 : 3;
                    const size_t regen = head == 1 ? p[0] >> 3 : get_le(p, static_cast<int>(head)) >> 4;
                    payload = lt == 0 ? regen : 1;
                    t.insert(std::string(lt == 0 ? "lit.raw.h" : "lit.rle.h") + std::to_string(head));
                } else {
                    head = sf < 2 ? 3 : sf == 2 ? 4 : 5;
                    const int width = sf < 2 ? 10 : sf == 2 ? 14 : 18;
                    payload = (get_le(p, static_cast<int>(head)) >> (4 + width)) & ((1u << width) - 1);
                    t.insert(std::string(lt == 2 ? "lit.huf" : "lit.treeless") + (sf == 0 ? ".1s" : ".4s"));
                    t.insert(std::string(lt == 2 ? "lit.huf" : "lit.treeless") + ".sf" + std::to_string(sf));
                    if (lt == 2) t.insert(p[head] >= 128 ? "weights.direct" : "weights.fse");
                }
                p += head + payload;
                size_t count = p[0];
                int form = 1;
                if (count == 255) count = get_le(p + 1, 2) + 0x7F00, form = 3;
                else if (count >= 128) count = ((count - 128) << 8) + p[1], form = 2;
                if (count == 0) t.insert("seq.zero");
                else {
                    t.insert("seq.count" + std::to_string(form));
                    const uint8_t modes = p[form];
                    static const char* const kMode[] = {"predefined", "rle", "fse", "repeat"};
                    t.insert(std::string("ll.") + kMode[modes >> 6]);
                    t.insert(std::string("of.") + kMode[(modes >> 4) & 3]);
                    t.insert(std::string("ml.") + kMode[(modes >> 2) & 3]);
                }
            }
            at += stored;
            if (last) break;
        }
        if (fhd & 4) {
            need(4);
            at += 4;
            t.insert("fh.checksum");
        }
        seen.frame_ends.push_back(at);
    }
    if (at != src.size()) die("inspector: frames do not end at the end of the input");
    return seen;
}

// ------------------------------------------------------------------------- oracle

struct Result {
    Status status = Status::kOk;
    Bytes out;
};

struct Oracle {
    ZSTD_DCtx* dctx = ZSTD_createDCtx();
    Bytes buffer;
    ~Oracle() { ZSTD_freeDCtx(dctx); }

    // nullopt: libzstd refuses
    std::optional<Bytes> one_shot(const Bytes& src, size_t limit) {
        buffer.resize(limit + 1);
        const size_t got = ZSTD_decompressDCtx(dctx, buffer.data(), limit, src.data(), src.size());
        if (ZSTD_isError(got)) return std::nullopt;
        return Bytes(buffer.begin(), buffer.begin() + got);
    }
    // Only to tell whether an input asks for more window than a streaming decoder may give.
    bool window_too_large(const Bytes& src) {
        ZSTD_DCtx_reset(dctx, ZSTD_reset_session_only);
        Bytes chunk(1 << 16);
        ZSTD_inBuffer in{src.data(), src.size(), 0};
        for (;;) {
            ZSTD_outBuffer o{chunk.data(), chunk.size(), 0};
            const size_t before = in.pos;
            const size_t r = ZSTD_decompressStream(dctx, &o, &in);
            if (ZSTD_isError(r)) return ZSTD_getErrorCode(r) == ZSTD_error_frameParameter_windowTooLarge;
            if ((r == 0 && in.pos == in.size) || (in.pos == before && o.pos == 0)) return false;
        }
    }
};

Oracle oracle;
Oracle stream_oracle;  // a StreamReader has no dst_size, so its oracle gets a large fixed one
constexpr size_t kStreamLimit = 16 << 20;

// ------------------------------------------------------------------------- the decoder

constexpr size_t kGuard = 64;
constexpr uint8_t kGuardByte = 0xA5;

std::atomic<size_t> decodes{0}, stream_decodes{0};

// Every one-shot decode in the program goes through here: src in an allocation of exactly its
// size. dst is `room` bytes over dst_size = limit: kGuard guard bytes that must not change, or 0 for
// an allocation of exactly dst_size, so that ASan sees any write past it.
Result decode(const Bytes& src, size_t limit, size_t room = kGuard, bool null_dst = false) {
    std::unique_ptr<uint8_t[]> in(new uint8_t[src.size()]);
    if (!src.empty()) std::memcpy(in.get(), src.data(), src.size());
    std::unique_ptr<uint8_t[]> dst(new uint8_t[limit + room]);
    std::memset(dst.get(), kGuardByte, limit + room);
    size_t produced = ~size_t{0};
    decodes++;
    Result r;
    r.status = mz::decompress(in.get(), src.size(), null_dst ? nullptr : dst.get(), limit, &produced,
                              mz::thread_workspace());
    for (size_t i = 0; i < room; ++i) {
        if (dst[limit + i] != kGuardByte) {
            fail("decompress wrote past dst_size %zu (byte +%zu)", limit, i);
            break;
        }
    }
    if (r.status != Status::kOk) {
        if (produced != 0) fail("decompress returned %s with *produced = %zu, not 0", name_of(r.status), produced);
    } else if (produced > limit) {
        fail("decompress produced %zu, over dst_size %zu", produced, limit);
    } else if (!null_dst) {
        r.out.assign(dst.get(), dst.get() + produced);
    }
    return r;
}

Result stream_decode(const Bytes& src, size_t capacity) {
    std::unique_ptr<uint8_t[]> in(new uint8_t[src.size()]);
    if (!src.empty()) std::memcpy(in.get(), src.data(), src.size());
    std::unique_ptr<uint8_t[]> dst(new uint8_t[capacity + kGuard]);
    std::memset(dst.get() + capacity, kGuardByte, kGuard);
    mz::StreamReader reader(in.get(), src.size());
    stream_decodes++;
    Result r;
    for (size_t calls = 0;; ++calls) {
        size_t produced = ~size_t{0};
        r.status = reader.read(dst.get(), capacity, &produced);
        for (size_t i = 0; i < kGuard; ++i) {
            if (dst[capacity + i] != kGuardByte) {
                fail("StreamReader wrote past its capacity %zu", capacity);
                return r;
            }
        }
        if (r.status != Status::kOk) break;
        if (produced > capacity) {
            fail("StreamReader produced %zu into capacity %zu", produced, capacity);
            return r;
        }
        r.out.insert(r.out.end(), dst.get(), dst.get() + produced);
        if (produced < capacity) break;
        if (reader.consumed() > src.size()) {
            fail("StreamReader consumed %zu of %zu", reader.consumed(), src.size());
            return r;
        }
        if (r.out.size() > (64u << 20) || calls > (64u << 20)) {
            fail("StreamReader does not end");
            return r;
        }
    }
    if (r.status == Status::kOk && reader.consumed() != src.size())
        fail("StreamReader consumed %zu of %zu at the end", reader.consumed(), src.size());
    for (int again = 0; again < 3; ++again) {
        size_t produced = ~size_t{0};
        const Status s = reader.read(dst.get(), capacity, &produced);
        if (s != r.status) fail("StreamReader: %s then %s on a later call", name_of(r.status), name_of(s));
        else if (s == Status::kOk && produced != 0) fail("StreamReader produced %zu after the end", produced);
    }
    return r;
}

struct Bound {
    Status status;
    size_t value;
};

// frame_info against libzstd, for any input.
void check_frame_info(const Bytes& src) {
    std::unique_ptr<uint8_t[]> in(new uint8_t[src.size()]);
    if (!src.empty()) std::memcpy(in.get(), src.data(), src.size());
    mz::FrameInfo info{};
    const Status s = mz::frame_info(in.get(), src.size(), &info);
    const size_t stored = ZSTD_findFrameCompressedSize(in.get(), src.size());
    const unsigned long long size = ZSTD_getFrameContentSize(in.get(), src.size());
    if (s != Status::kOk) return;  // what is refused is checked by name in test_frame_info
    if (ZSTD_isError(stored)) return fail("frame_info accepted what libzstd refuses; input %s", hex(src).c_str());
    if (info.stored != stored) fail("frame_info: stored %zu, libzstd %zu", info.stored, stored);
    if (info.declares_size != (size != ZSTD_CONTENTSIZE_UNKNOWN)) fail("frame_info: declares_size is wrong");
    if (info.content_size != (info.declares_size ? size : 0)) fail("frame_info: content_size is wrong");
}

Bound bound_of(const Bytes& src) {
    std::unique_ptr<uint8_t[]> in(new uint8_t[src.size()]);
    if (!src.empty()) std::memcpy(in.get(), src.data(), src.size());
    Bound b{Status::kOk, ~size_t{0}};
    b.status = mz::output_bound(in.get(), src.size(), &b.value);
    return b;
}

// ------------------------------------------------------------------------- expectations

bool same(const Result& r, const Bytes& want) { return r.status == Status::kOk && r.out == want; }

// A valid input: it holds every tag, and every entry point gives `want`.
void expect_good(const std::string& name, const Bytes& src, const Bytes& want,
                 std::initializer_list<const char*> tags = {}, const std::set<std::string>* extra = nullptr,
                 bool stream = true) {
    current_case = name;
    const Seen seen = inspect(src);
    for (const char* tag : tags) {
        if (!seen.tags.count(tag) && !(extra && extra->count(tag))) {
            std::fprintf(stderr, "missing mode %s\n", tag);
            die("the frame does not hold the mode it is named for");
        }
    }
    const size_t n = want.size();
    const std::optional<Bytes> ref = oracle.one_shot(src, n);
    if (!ref || *ref != want) die("libzstd does not decode this input to the expected bytes");

    const size_t layouts[][2] = {{n, 0}, {n, kGuard}, {n + 1, kGuard}, {n + 1000, kGuard}};  // {dst_size, room}
    for (const auto& l : layouts) {
        const Result r = decode(src, l[0], l[1]);
        if (!same(r, want))
            fail("decompress(dst_size %zu, room %zu): %s, %zu bytes, wanted kOk and %zu%s", l[0], l[1],
                 name_of(r.status), r.out.size(), n, r.status == Status::kOk ? " (bytes differ)" : "");
    }
    if (n == 0) {
        const Result r = decode(src, 0, kGuard, true);
        if (r.status != Status::kOk) fail("decompress(null dst, limit 0): %s", name_of(r.status));
    } else {
        for (const size_t limit : {n - 1, n / 2, size_t{1}, size_t{0}, n > 40 ? n - 33 : 0}) {
            if (limit >= n) continue;
            for (const size_t room : {size_t{0}, kGuard}) {
                const Result r = decode(src, limit, room);
                if (r.status != Status::kOutputTooSmall)
                    fail("decompress(dst_size %zu of %zu, room %zu): %s, wanted kOutputTooSmall", limit, n,
                         room, name_of(r.status));
            }
        }
        const Result r = decode(src, 0, kGuard, true);
        if (r.status != Status::kOutputTooSmall) fail("decompress(null dst, limit 0): %s", name_of(r.status));
    }
    check_frame_info(src);
    const Bound b = bound_of(src);
    if (b.status != Status::kOk) fail("output_bound: %s", name_of(b.status));
    else if (b.value < n) fail("output_bound %zu is below the %zu bytes produced", b.value, n);
    else if (seen.all_declare_size && b.value != n) fail("output_bound %zu, but sizes are declared: %zu", b.value, n);

    if (!stream) return;
    // 200000 holds one full block but not two, so blocks go straight to dst and through the window by turns.
    for (const size_t capacity : {size_t{1}, size_t{7}, size_t{4096}, size_t{200000}, size_t{1} << 20}) {
        if ((capacity == 1 && n > 5000) || (capacity == 7 && n > 70000)) continue;
        const Result r = stream_decode(src, capacity);
        if (!same(r, want))
            fail("StreamReader(capacity %zu): %s, %zu bytes, wanted %zu%s", capacity, name_of(r.status), r.out.size(),
                 n, r.status == Status::kOk && r.out.size() == n ? " (bytes differ)" : "");
    }
}

void expect_frame(const std::string& name, const Frame& f, std::initializer_list<const char*> tags = {},
                  HeaderOpts o = {}, bool stream = true) {
    expect_good(name, f.build(o), f.out, tags, &f.tags, stream);
}

// An invalid input: libzstd and both entry points refuse. `status` when the header defines it.
void expect_bad(const std::string& name, const Bytes& src, std::optional<Status> status = std::nullopt,
                size_t limit = 1 << 20) {
    current_case = name;
    if (oracle.one_shot(src, limit)) die("libzstd accepts an input the test calls invalid");
    for (const size_t room : {size_t{0}, kGuard}) {
        const Result r = decode(src, limit, room);
        if (r.status == Status::kOk) fail("decompress accepted it (%zu bytes); input %s", r.out.size(), hex(src).c_str());
        else if (status && r.status != *status)
            fail("decompress: %s, wanted %s; input %s", name_of(r.status), name_of(*status), hex(src).c_str());
    }
    for (const size_t capacity : {size_t{7}, size_t{4096}}) {
        const Result r = stream_decode(src, capacity);
        if (r.status == Status::kOk) fail("StreamReader accepted it (%zu bytes); input %s", r.out.size(), hex(src).c_str());
        else if (status && *status != Status::kOutputTooSmall && r.status != *status)
            fail("StreamReader: %s, wanted %s; input %s", name_of(r.status), name_of(*status), hex(src).c_str());
    }
}

// Where ours is stricter than libzstd by design, so libzstd is not consulted.
void expect_stricter(const std::string& name, const Bytes& src) {
    current_case = name;
    for (const size_t room : {size_t{0}, kGuard}) {
        const Result r = decode(src, 1 << 20, room);
        if (r.status != Status::kCorrupt)
            fail("decompress: %s (%zu bytes), wanted kCorrupt; input %s", name_of(r.status), r.out.size(), hex(src).c_str());
    }
    for (const size_t capacity : {size_t{7}, size_t{4096}}) {
        const Result r = stream_decode(src, capacity);
        if (r.status != Status::kCorrupt)
            fail("StreamReader: %s (%zu bytes), wanted kCorrupt; input %s", name_of(r.status), r.out.size(), hex(src).c_str());
    }
}

// ------------------------------------------------------------------------- hand-built cases

// Lengths 1, 2, 3, 4, 4 over the bytes 0..4.
const std::vector<uint8_t> kSmallWeights = {4, 3, 2, 1, 1};

std::vector<uint8_t> flat_weights(unsigned symbols, unsigned first) {  // symbols a power of two, all equal
    std::vector<uint8_t> w(first + symbols, 0);
    for (unsigned i = 0; i < symbols; ++i) w[first + i] = 1;
    return w;
}

Literals raw_lit(const Bytes& data, int form = -1) { return {kLitRaw, data, form, {}}; }
Literals rle_lit(uint8_t byte, size_t n, int form = -1) { return {kLitRle, Bytes(n, byte), form, {}}; }
Literals huf_lit(const Bytes& data, int form = -1, std::vector<uint8_t> w = kSmallWeights) {
    return {kLitHuffman, data, form, std::move(w)};
}
Literals treeless(const Bytes& data, int form = -1) { return {kLitTreeless, data, form, {}}; }

const TableSpec kPre{kPredefined};
const TableSpec kR{kRle};
const TableSpec kRep{kRepeat};
TableSpec fse(std::vector<std::pair<int, int>> counts, unsigned log) {
    TableSpec t{kFse, {}, log};
    for (const auto& [symbol, count] : counts) {
        if (static_cast<size_t>(symbol) >= t.norm.size()) t.norm.resize(symbol + 1, 0);
        t.norm[symbol] = static_cast<int16_t>(count);
    }
    return t;
}

// Sequences with codes that predefined and the FSE specs below can all carry.
std::vector<Seq> mixed_seqs(size_t n, uint64_t seed) {
    Rng rng{seed};
    std::vector<Seq> seqs;
    for (size_t i = 0; i < n; ++i) {
        const uint32_t ll = rng.next() % 4, ml = 3 + rng.next() % 4;
        const uint32_t ofv = 4 + rng.next() % 8;  // offsets 1..8, codes 2 and 3
        seqs.push_back({ll, ml, ofv});
    }
    return seqs;
}

void block_and_literal_cases() {
    const Bytes hello = random_bytes(100, 1);
    expect_frame("empty frame", Frame(), {"block.empty_last", "fh.fcs1"});
    expect_frame("raw block", Frame().raw(hello), {"block.raw"});
    expect_frame("RLE block", Frame().rle('z', 1000), {"block.rle"});
    expect_frame("RLE block of 128 KB", Frame().rle(7, 128 << 10), {"block.rle"});
    expect_frame("raw block of 128 KB", Frame().raw(random_bytes(128 << 10, 2)), {"block.raw"});
    expect_frame("empty raw last block", Frame().raw(hello).raw({}), {"block.empty_last", "block.multi"});
    expect_frame("zero-size RLE blocks", Frame().rle('a', 0).raw(hello).rle('b', 0), {"block.rle", "block.multi"});

    for (const int form : {1, 2, 3}) {
        for (const size_t n : {size_t{0}, size_t{1}, size_t{31}, size_t{4095}, size_t{100000}}) {
            if ((form == 1 && n > 31) || (form == 2 && n > 4095)) continue;
            const std::string id = " literals, " + std::to_string(form) + "-byte header, " + std::to_string(n);
            const std::string raw_tag = "lit.raw.h" + std::to_string(form);
            const std::string rle_tag = "lit.rle.h" + std::to_string(form);
            expect_frame("raw" + id, Frame().compressed(raw_lit(random_bytes(n, 3), form)),
                         {raw_tag.c_str(), "seq.zero"});
            expect_frame("RLE" + id, Frame().compressed(rle_lit('q', n, form)), {rle_tag.c_str(), "seq.zero"});
        }
    }

    for (const size_t n : {size_t{1}, size_t{2}, size_t{7}, size_t{255}, size_t{1000}}) {
        expect_frame("Huffman 1 stream, " + std::to_string(n), Frame().compressed(huf_lit(random_bytes(n, 4, 5), 0)),
                     {"lit.huf.1s", "weights.direct"});
    }
    const struct {
        int form;
        size_t n;
    } four[] = {{1, 6}, {1, 9}, {1, 500}, {2, 500}, {2, 9000}, {3, 9000}, {3, 90000}, {3, 128 << 10}};
    for (const auto& c : four) {
        const std::string tag = "lit.huf.sf" + std::to_string(c.form);
        expect_frame("Huffman 4 streams, format " + std::to_string(c.form) + ", " + std::to_string(c.n),
                     Frame().compressed(huf_lit(random_bytes(c.n, 5, 5), c.form)), {tag.c_str(), "lit.huf.4s"});
    }
    {
        Bytes all;
        for (int i = 0; i < 4000; ++i) all.push_back(static_cast<uint8_t>('a' + i % 16));
        expect_frame("Huffman 16 equal symbols", Frame().compressed(huf_lit(all, 2, flat_weights(16, 'a'))),
                     {"weights.direct"});
        std::vector<uint8_t> wide(129, 1);
        wide[128] = 8;  // the longest direct list: 128 weights given, the 129th deduced
        expect_frame("Huffman 128 listed weights", Frame().compressed(huf_lit(random_bytes(3000, 6, 129), 2, wide)),
                     {"weights.direct"});
        std::vector<uint8_t> deep;
        for (int w = 11; w >= 1; --w) deep.push_back(static_cast<uint8_t>(w));
        deep.push_back(1);  // 11-bit codes, the format's limit
        for (const size_t n : {size_t{200}, size_t{20000}}) {
            Bytes d = skewed_bytes(n, 7, 12);
            expect_frame("Huffman 11-bit codes, " + std::to_string(n), Frame().compressed(huf_lit(d, -1, deep)),
                         {"weights.direct"});
        }
    }
    for (const int first : {0, 2}) {
        for (const int second : {0, 1, 2, 3}) {
            const size_t n = second == 0 ? 200 : second == 1 ? 800 : second == 2 ? 3000 : 40000;
            Frame f;
            f.compressed(huf_lit(random_bytes(300, 8, 5), first));
            f.compressed(treeless(random_bytes(n, 9, 5), second));
            const std::string tag = "lit.treeless.sf" + std::to_string(second);
            expect_frame("treeless format " + std::to_string(second) + " after format " + std::to_string(first), f,
                         {tag.c_str()});
        }
    }
    {
        Frame f;
        f.compressed(huf_lit(random_bytes(400, 10, 5)))
            .raw(hello)
            .compressed(raw_lit(hello))
            .rle('r', 50)
            .compressed(rle_lit('s', 40))
            .compressed(treeless(random_bytes(400, 11, 5)))
            .compressed(treeless(random_bytes(100, 12, 5), 0));
        expect_frame("treeless after raw and RLE blocks", f, {"lit.treeless.4s", "lit.treeless.1s", "block.rle"});
    }
}

void sequence_cases() {
    const Bytes seed = random_bytes(64, 20);
    const Bytes lits = random_bytes(600, 21);

    expect_frame("zero sequences", Frame().raw(seed).compressed(raw_lit(lits)), {"seq.zero"});
    expect_frame("zero sequences, no literals", Frame().raw(seed).compressed(raw_lit({})), {"seq.zero"});
    expect_frame("one predefined sequence", Frame().compressed(raw_lit(lits), {{10, 5, 3 + 4}}),
                 {"ll.predefined", "of.predefined", "ml.predefined", "seq.count1"});
    expect_frame("predefined tables", Frame().raw(seed).compressed(raw_lit(lits), mixed_seqs(100, 22)),
                 {"ll.predefined", "of.predefined", "ml.predefined"});

    for (const size_t n : {size_t{127}, size_t{128}, size_t{300}}) {
        const std::string tag = n < 128 ? "seq.count1" : "seq.count2";
        expect_frame("sequence count " + std::to_string(n),
                     Frame().raw(seed).compressed(raw_lit(random_bytes(n * 3, 23)), mixed_seqs(n, 24)), {tag.c_str()});
    }
    expect_frame("2-byte count form for 5 sequences",
                 Frame().raw(seed).compressed(raw_lit(lits), mixed_seqs(5, 25), kPre, kPre, kPre, 2), {"seq.count2"});
    for (const size_t n : {size_t{0x7EFF}, size_t{0x7F00}, size_t{40000}}) {
        std::vector<Seq> seqs(n, {0, 3, 5});
        const std::string tag = n < 0x7F00 ? "seq.count2" : "seq.count3";
        expect_frame("sequence count " + std::to_string(n), Frame().raw(seed).compressed(raw_lit({}), seqs),
                     {tag.c_str()});
    }

    // RLE tables, one field at a time and all together.
    {
        std::vector<Seq> ll_fixed, of_fixed, ml_fixed, all_fixed;
        for (const Seq& q : mixed_seqs(80, 26)) {
            ll_fixed.push_back({2, q.ml, q.ofv});
            of_fixed.push_back({q.ll, q.ml, 4 + q.ofv % 4});
            ml_fixed.push_back({q.ll, 5, q.ofv});
            all_fixed.push_back({2, 5, 4 + q.ofv % 4});
        }
        expect_frame("RLE literal length table", Frame().raw(seed).compressed(raw_lit(lits), ll_fixed, kR), {"ll.rle"});
        expect_frame("RLE offset table", Frame().raw(seed).compressed(raw_lit(lits), of_fixed, kPre, kR), {"of.rle"});
        expect_frame("RLE match length table", Frame().raw(seed).compressed(raw_lit(lits), ml_fixed, kPre, kPre, kR),
                     {"ml.rle"});
        expect_frame("all RLE tables", Frame().raw(seed).compressed(raw_lit(lits), all_fixed, kR, kR, kR),
                     {"ll.rle", "of.rle", "ml.rle"});
    }

    // FSE tables: smallest accuracy, "less than one" probabilities, long zero runs, largest accuracy.
    const TableSpec ll5 = fse({{0, 8}, {1, 8}, {2, 8}, {3, 7}, {35, -1}}, 5);
    const TableSpec of5 = fse({{2, 16}, {3, 15}, {17, -1}}, 5);
    const TableSpec ml5 = fse({{0, 8}, {1, 8}, {2, 8}, {3, 7}, {52, -1}}, 5);
    const TableSpec ll9 = fse({{0, 200}, {1, 100}, {2, 100}, {3, 100}, {16, 10}, {24, 1}, {35, -1}}, 9);
    const TableSpec of8 = fse({{0, -1}, {2, 100}, {3, 150}, {12, 4}, {31, -1}}, 8);
    const TableSpec ml9 = fse({{0, 200}, {1, 100}, {2, 100}, {3, 100}, {32, 10}, {52, 2}}, 9);
    expect_frame("FSE tables, accuracy 5",
                 Frame().raw(seed).compressed(raw_lit(lits), mixed_seqs(150, 27), ll5, of5, ml5),
                 {"ll.fse", "of.fse", "ml.fse"});
    expect_frame("FSE tables, largest accuracy",
                 Frame().raw(seed).compressed(raw_lit(lits), mixed_seqs(150, 28), ll9, of8, ml9),
                 {"ll.fse", "of.fse", "ml.fse"});
    expect_frame("FSE literal length only", Frame().raw(seed).compressed(raw_lit(lits), mixed_seqs(50, 29), ll5),
                 {"ll.fse", "of.predefined"});
    expect_frame("FSE offset only", Frame().raw(seed).compressed(raw_lit(lits), mixed_seqs(50, 30), kPre, of5),
                 {"of.fse", "ll.predefined"});
    expect_frame("FSE match length only",
                 Frame().raw(seed).compressed(raw_lit(lits), mixed_seqs(50, 31), kPre, kPre, ml5),
                 {"ml.fse", "of.predefined"});

    // Repeat mode after each kind of table, and across blocks that carry no tables.
    {
        const auto after = [&](const std::string& name, TableSpec ll, TableSpec of, TableSpec ml,
                               const std::vector<Seq>& seqs) {
            Frame f;
            f.raw(seed)
                .compressed(raw_lit(lits), seqs, ll, of, ml)
                .compressed(raw_lit(lits), seqs, kRep, kRep, kRep)
                .raw(seed)
                .compressed(raw_lit(lits))
                .rle('x', 9)
                .compressed(raw_lit(lits), seqs, kRep, kRep, kRep);
            expect_frame("repeat tables after " + name, f, {"ll.repeat", "of.repeat", "ml.repeat", "seq.zero"});
        };
        after("predefined", kPre, kPre, kPre, mixed_seqs(60, 32));
        after("FSE", ll9, of8, ml9, mixed_seqs(60, 33));
        after("RLE", kR, kR, kR, std::vector<Seq>(40, {2, 5, 6}));
        Frame f;
        f.raw(seed)
            .compressed(raw_lit(lits), mixed_seqs(60, 34), ll5, of5, ml5)
            .compressed(raw_lit(lits), mixed_seqs(60, 35), kRep, kPre, kRep)
            .compressed(raw_lit(lits), mixed_seqs(60, 36), kPre, kRep, kPre)
            .compressed(raw_lit(lits), mixed_seqs(60, 37), kRep, kRep, ml5);
        expect_frame("repeat mode mixed per field", f, {"ll.repeat", "of.repeat", "ml.repeat"});
    }

    // Repeat offsets. 1, 2, 3 with and without literals before them.
    {
        Frame f;
        f.raw(seed);
        std::vector<Seq> seqs = {{1, 4, 3 + 17}, {1, 4, 3 + 29}, {1, 4, 3 + 41}};
        for (const uint32_t ll : {1u, 0u}) {
            for (const uint32_t ofv : {1u, 2u, 3u, 1u, 3u, 2u, 2u, 3u, 3u}) {
                seqs.push_back({ll, 4, ofv});
                seqs.push_back({1, 3, ofv == 3 ? 2u : 3u});
                seqs.push_back({ll, 5, ofv});
            }
        }
        f.compressed(raw_lit(lits), seqs);
        expect_frame("repeat offsets, every case", f,
                     {"rep.value1", "rep.value2", "rep.value3", "rep.ll0.value1", "rep.ll0.value2", "rep.ll0.value3"});
    }
    // The offsets every frame starts with: 1, 4, 8.
    for (const uint32_t ofv : {1u, 2u, 3u}) {
        expect_frame("first offsets, repeat " + std::to_string(ofv),
                     Frame().raw(seed).compressed(raw_lit(lits), {{1, 6, ofv}, {1, 6, ofv}}));
    }
    for (const uint32_t ofv : {1u, 2u}) {
        expect_frame("first offsets, no literals, repeat " + std::to_string(ofv),
                     Frame().raw(seed).compressed(raw_lit({}), {{0, 6, ofv}, {0, 6, ofv}}));
    }
    expect_frame("last offset minus one, repeatedly",
                 Frame().raw(seed).compressed(raw_lit({}), {{0, 3, 3 + 40}, {0, 4, 3}, {0, 4, 3}, {0, 4, 3}}),
                 {"rep.ll0.value3"});
    expect_frame("last offset minus one with RLE tables",
                 Frame().raw(seed).compressed(raw_lit({}), {{0, 3, 3 + 50}}).compressed(
                     raw_lit({}), std::vector<Seq>(40, {0, 3, 3}), kR, kR, kR),
                 {"rep.ll0.value3", "of.rle"});
    expect_frame("repeat offsets carried across blocks",
                 Frame().raw(seed).compressed(raw_lit(lits), {{2, 4, 3 + 33}, {2, 4, 3 + 21}})
                     .raw(seed).compressed(raw_lit(lits)).compressed(raw_lit(lits), {{2, 4, 2}, {0, 4, 1}, {0, 4, 3}}));

    // Overlapping and short copies at every offset and length near the copy widths.
    for (uint32_t offset = 1; offset <= 40; ++offset) {
        std::vector<Seq> seqs;
        for (const uint32_t ml : {3u, 4u, 7u, 8u, 9u, 15u, 16u, 17u, 31u, 32u, 33u, 63u, 100u}) seqs.push_back({1, ml, offset + 3});
        expect_frame("match offset " + std::to_string(offset), Frame().raw(seed).compressed(raw_lit(lits), seqs));
    }
    for (const uint32_t ll : {15u, 16u, 17u, 31u, 32u, 33u, 64u, 200u}) {
        expect_frame("literal run " + std::to_string(ll),
                     Frame().raw(seed).compressed(raw_lit(lits), {{ll, 3, 3 + 20}, {ll, 40, 3 + 50}}));
        // ends exactly on a match, so no trailing literals
        expect_frame("block ends on a match after " + std::to_string(ll),
                     Frame().compressed(raw_lit(random_bytes(ll, 38)), {{ll, 9, 3 + 3}}));
    }

    // Every literal-length and match-length code with extra bits, at both ends of its range.
    {
        const auto ll_base = Frame::bases(LL_bits, MaxLL, 0);
        const auto ml_base = Frame::bases(ML_bits, MaxML, 3);
        for (int code = 16; code <= MaxLL; ++code) {
            const uint32_t lo = ll_base[code], hi = std::min<uint32_t>(lo + (1u << LL_bits[code]) - 1, 100000);
            for (const uint32_t ll : {lo, hi})
                expect_frame("literal length " + std::to_string(ll),
                             Frame().raw(seed).compressed(raw_lit(random_bytes(ll + 3, 39)), {{ll, 4, 3 + 9}}), {}, {},
                             false);
        }
        for (int code = 32; code <= MaxML; ++code) {
            const uint32_t lo = ml_base[code], hi = std::min<uint32_t>(lo + (1u << ML_bits[code]) - 1, 120000);
            for (const uint32_t ml : {lo, hi})
                expect_frame("match length " + std::to_string(ml),
                             Frame().raw(seed).compressed(raw_lit(lits), {{5, ml, 3 + 9}}), {}, {}, false);
        }
    }

    // Large offsets: many extra bits in one sequence, with long lengths beside them.
    {
        Frame f;
        f.raw(random_bytes(128 << 10, 40));
        for (int i = 0; i < 70; ++i) f.rle(static_cast<uint8_t>(i), 128 << 10);
        const uint32_t size = static_cast<uint32_t>(f.out.size());
        f.compressed(raw_lit(random_bytes(40000, 41)), {{32768, 70000, 3 + size}, {100, 3000, 3 + (1u << 22)},
                                                        {0, 40, 3 + (1u << 16)}, {0, 40, 1}});
        HeaderOpts o;
        o.single = false;
        o.fcs_bytes = 4;
        o.window_byte = 14 << 3;  // 16 MB
        expect_frame("9 MB offset with long lengths", f, {}, o);
    }
}

void frame_cases() {
    const Frame small = Frame().raw(random_bytes(200, 50));
    const auto windowed = [](int fcs) {
        HeaderOpts o;
        o.single = false;
        o.fcs_bytes = fcs;
        return o;
    };
    const auto single = [](int fcs) {
        HeaderOpts o;
        o.fcs_bytes = fcs;
        return o;
    };
    expect_frame("content size: absent", small, {"fh.fcs0", "fh.window"}, windowed(0));
    expect_frame("content size: 1 byte", small, {"fh.fcs1", "fh.single"}, single(1));
    for (const size_t n : {size_t{256}, size_t{65791}}) {
        const Frame f = Frame().raw(random_bytes(n, 51));
        expect_frame("content size: 2 bytes, " + std::to_string(n), f, {"fh.fcs2", "fh.single"}, single(2));
        expect_frame("content size: 2 bytes windowed, " + std::to_string(n), f, {"fh.fcs2", "fh.window"}, windowed(2));
    }
    expect_frame("content size: 4 bytes", small, {"fh.fcs4", "fh.single"}, single(4));
    expect_frame("content size: 4 bytes windowed", small, {"fh.fcs4", "fh.window"}, windowed(4));
    expect_frame("content size: 8 bytes", small, {"fh.fcs8", "fh.single"}, single(8));
    expect_frame("content size: 8 bytes windowed", small, {"fh.fcs8", "fh.window"}, windowed(8));
    {
        HeaderOpts o;
        o.unused_bit = true;
        expect_frame("unused header bit set", small, {}, o);
    }
    {
        HeaderOpts o;
        o.checksum = true;
        expect_frame("checksum", small, {"fh.checksum"}, o);
        expect_frame("checksum of empty frame", Frame(), {"fh.checksum"}, o);
        for (const size_t n : {size_t{1}, size_t{31}, size_t{32}, size_t{33}, size_t{100000}})
            expect_frame("checksum, " + std::to_string(n), Frame().raw(random_bytes(n, 52)), {"fh.checksum"}, o);
        o.single = false;
        o.fcs_bytes = 0;
        expect_frame("checksum, unknown size", small, {"fh.checksum", "fh.fcs0"}, o);
        o.bad_checksum = true;
        current_case = "wrong checksum";
        expect_bad("wrong checksum, unknown size", small.build(o), Status::kChecksum);
        o.single = true;
        o.fcs_bytes = -1;
        expect_bad("wrong checksum", small.build(o), Status::kChecksum);
        HeaderOpts good;
        good.checksum = true;
        expect_bad("wrong checksum in the second frame", cat({small.build(good), small.build(o)}), Status::kChecksum);
        expect_bad("wrong checksum in the first frame", cat({small.build(o), small.build(good)}), Status::kChecksum);
    }
    for (const int width : {1, 2, 4}) {
        HeaderOpts o;
        o.dict_bytes = width;
        const std::string tag = "fh.dict" + std::to_string(width);
        expect_frame("dictionary id 0, " + std::to_string(width) + " bytes", small, {tag.c_str()}, o);
        o.dict_id = width == 1 ? 7 : width == 2 ? 0x1234 : 0x12345678;
        expect_bad("dictionary id, " + std::to_string(width) + " bytes", small.build(o), Status::kDictionary);
        expect_bad("dictionary frame after a good one", cat({small.build(), small.build(o)}), Status::kDictionary);
    }
    {
        HeaderOpts o;
        o.reserved_bit = true;
        expect_bad("reserved header bit", small.build(o), Status::kCorrupt);
        Bytes f = small.build();
        f[6] = static_cast<uint8_t>(f[6] | 6);  // block type 3; magic, descriptor, size byte, header
        expect_bad("reserved block type", f, Status::kCorrupt);
        Bytes legacy = small.build();
        legacy[0] = 0x27;
        expect_bad("pre-1.0 magic", legacy, Status::kCorrupt);
        const Bytes whole = small.build();
        expect_bad("magicless frame", Bytes(whole.begin() + 4, whole.end()));
        expect_bad("not zstd at all", random_bytes(100, 53), Status::kCorrupt);
        expect_bad("trailing garbage", cat({whole, {1, 2, 3, 4, 5, 6, 7, 8}}), Status::kCorrupt);
        expect_bad("trailing byte", cat({whole, {0}}));
    }
    for (const int64_t lie : {int64_t{1}, int64_t{-1}, int64_t{1000}}) {
        HeaderOpts o;
        o.fcs_lie = lie;
        o.fcs_bytes = 4;
        expect_bad("content size off by " + std::to_string(lie), small.build(o));
    }

    expect_good("empty input", {}, {});
    Bytes big_frame;
    {
        HeaderOpts sum;
        sum.checksum = true;
        HeaderOpts unknown;
        unknown.single = false;
        unknown.fcs_bytes = 0;
        const Frame a = Frame().raw(random_bytes(300, 54)).rle('k', 700);
        const Frame b = Frame().compressed(huf_lit(random_bytes(900, 55, 5)));
        const Frame c = Frame().raw(random_bytes(20, 56)).compressed(raw_lit(random_bytes(20, 57)), {{5, 30, 3 + 12}});
        expect_good("concatenated frames", cat({a.build(), b.build(sum), Frame().build(), c.build()}),
                    cat({a.out, b.out, c.out}), {"multiframe", "fh.checksum"});
        expect_good("concatenated frames, one of unknown size", cat({a.build(), c.build(unknown)}), cat({a.out, c.out}),
                    {"multiframe", "fh.fcs0"});
        const Bytes pad = skippable(0, random_bytes(33, 58));
        expect_good("skippable before", cat({pad, a.build()}), a.out, {"skippable"});
        expect_good("skippable after", cat({a.build(), pad}), a.out, {"skippable"});
        expect_good("skippable between", cat({a.build(), pad, b.build()}), cat({a.out, b.out}), {"skippable"});
        expect_good("skippable only", cat({pad, skippable(15, {})}), {}, {"skippable"});
        Bytes all;
        for (unsigned v = 0; v < 16; ++v) append(all, skippable(v, random_bytes(v, 59)));
        append(all, a.build());
        expect_good("every skippable magic", all, a.out, {"skippable"});
        Bytes huge = skippable(3, random_bytes(4, 60));
        huge[6] = 0xFF;
        expect_bad("skippable frame longer than the input", cat({a.build(), huge}), Status::kTruncated);
        std::memset(&huge[4], 0xFF, 4);  // wraps 32 bits once the header is added
        expect_bad("skippable frame of 4 GB", cat({a.build(), huge}));
    }
}

void invalid_block_cases() {
    const Bytes seed = random_bytes(32, 70);
    const Bytes lits = random_bytes(40, 71);
    HeaderOpts o;
    o.single = false;
    o.fcs_bytes = 0;
    const auto bad = [&](const std::string& name, const Frame& f, std::optional<Status> s = Status::kCorrupt) {
        expect_bad(name, f.build(o), s);
    };
    const auto sequences = [&](const std::vector<Seq>& seqs, const Bytes& l, TableSpec ll = kPre, TableSpec of = kPre,
                               TableSpec ml = kPre) {
        Frame f;
        f.raw(seed).compressed(raw_lit(l), seqs, ll, of, ml, 0, false);
        return f;
    };
    bad("offset before the start of the output", sequences({{1, 4, 3 + 34}}, lits));
    bad("offset far before the start", sequences({{1, 4, 3 + 100000}}, lits));
    bad("repeat offset with no output", Frame().compressed(raw_lit(lits), {{0, 4, 1}}, kPre, kPre, kPre, 0, false));
    // Whether libzstd refuses these depends on how it got to offset 0; it does here.
    bad("last offset minus one is zero", sequences({{0, 4, 3}}, {}));
    bad("more literals used than given", sequences({{41, 4, 3 + 3}}, lits));
    {
        Frame treeless_first;
        treeless_first.prev_weights = kSmallWeights;
        treeless_first.compressed(treeless(random_bytes(50, 72, 5)));
        // Decode tables first, so a workspace that leaks them across calls is caught.
        Frame with_table;
        with_table.compressed(huf_lit(random_bytes(50, 73, 5)));
        expect_frame("frame that leaves a Huffman table", with_table);
        bad("treeless literals with no table", treeless_first);
        expect_bad("treeless table must not carry across frames",
                   cat({with_table.build(), treeless_first.build(o)}), Status::kCorrupt);
        Frame tables;
        tables.raw(seed).compressed(raw_lit(lits), mixed_seqs(10, 74));
        expect_frame("frame that leaves sequence tables", tables);
        Frame repeat_first;
        repeat_first.raw(seed);
        repeat_first.prev[0] = tables.prev[0], repeat_first.prev[1] = tables.prev[1], repeat_first.prev[2] = tables.prev[2];
        repeat_first.compressed(raw_lit(lits), mixed_seqs(10, 74), kRep, kRep, kRep, 0, false);
        bad("repeat tables with none earlier", repeat_first);
        expect_bad("repeat tables must not carry across frames",
                   cat({tables.build(), repeat_first.build(o)}), Status::kCorrupt);
    }
    {
        // header 1 byte, 40 literals need the 2-byte form
        const Bytes section = Frame().literals_section(raw_lit(lits));
        bad("compressed block of no bytes", Frame().block({}), std::nullopt);
        bad("block with literals but no sequence header", Frame().block(section), std::nullopt);
        bad("zero sequences followed by junk", Frame().block(cat({section, {0, 0xAA}})), std::nullopt);
        bad("reserved sequence mode bits", Frame().block(cat({section, {1, 0x01, 0x80}})), std::nullopt);
        bad("literal length RLE symbol 36", Frame().block(cat({section, {1, 0x40, 36, 0x80}})), std::nullopt);
        bad("offset RLE symbol 32", Frame().block(cat({section, {1, 0x10, 32, 0x80}})), std::nullopt);
        bad("match length RLE symbol 53", Frame().block(cat({section, {1, 0x04, 53, 0x80}})), std::nullopt);
        bad("sequence bitstream ending in a zero byte", Frame().block(cat({section, {1, 0x00, 0x00}})), std::nullopt);
        bad("no sequence bitstream", Frame().block(cat({section, {1, 0x00}})), std::nullopt);
        bad("literal length accuracy 10", Frame().block(cat({section, {1, 0x80, 0x05, 0xFF, 0xFF, 0xFF, 0x80}})),
            std::nullopt);
        bad("offset accuracy 9", Frame().block(cat({section, {1, 0x20, 0x04, 0xFF, 0xFF, 0xFF, 0x80}})), std::nullopt);
        Frame extra;
        extra.raw(seed).compressed(raw_lit(lits), {{4, 4, 3 + 5}}, kR, kR, kR);
        Bytes body(extra.blocks.begin() + extra.last_header + 3, extra.blocks.end());
        body.insert(body.begin() + section.size() + 5, 0x55);  // count, modes, three symbols, then the bitstream
        bad("unread bits left in the sequence bitstream", Frame().raw(seed).block(body), std::nullopt);
        bad("literals size over 128 KB", Frame().compressed(rle_lit('a', (128 << 10) + 1, 3), {}, {}, {}, {}, 0, false),
            std::nullopt);
    }
    {
        Frame twice;
        twice.raw(seed).compressed(raw_lit({}), {{0, 100000, 1}, {0, 100000, 1}}, kPre, kPre, kPre, 0, false);
        bad("block decodes to over 128 KB", twice);
        // No block, and no compressed block's output, may exceed min(window, 128 KB).
        HeaderOpts kb = o;
        kb.window_byte = 0;  // 1 KB
        const auto over = [&](const std::string& what, const Frame& f) { expect_stricter(what, f.build(kb)); };
        over("raw block over the window", Frame().raw(random_bytes(1025, 76)));
        over("RLE block over the window", Frame().rle('a', 1025));
        over("compressed block over the window", Frame().compressed(raw_lit(random_bytes(1025, 77))));
        over("RLE literals decode to over the window", Frame().compressed(rle_lit('a', 1025)));
        over("Huffman literals decode to over the window", Frame().compressed(huf_lit(random_bytes(1025, 78, 5))));
        Frame wide;
        wide.raw(seed).compressed(raw_lit({}), {{0, 2000, 1}}, kPre, kPre, kPre, 0, false);
        over("matches decode to over the window", wide);
        HeaderOpts big = o;
        big.window_byte = 11 << 3;  // 2 MB, so 128 KB is the limit
        expect_stricter("raw block over 128 KB", Frame().raw(random_bytes((128 << 10) + 1, 79)).build(big));
        expect_stricter("RLE block over 128 KB", Frame().rle('a', (128 << 10) + 1).build(big));
    }
    {
        // Raw literals are usable in place when enough of the block follows them, so an overrun
        // reads the input itself: far enough leaves src's allocation, where only ASan can see.
        const auto overrun = [&](const std::string& name, uint32_t last_ll, int spare) {
            std::vector<Seq> seqs = mixed_seqs(100, 80);
            uint32_t used = 0;
            for (const Seq& q : seqs) used += q.ll;
            seqs.push_back({last_ll, 4, 3 + 9});
            Frame f;
            f.raw(seed).compressed(raw_lit(random_bytes(used + last_ll + spare, 81)), seqs, kPre, kPre, kPre, 0, false);
            bad(name, f);
        };
        overrun("literal length far past the literals", 60000, -59990);
        overrun("literal length one past the literals", 8, -1);
    }
    {
        // A compressed block's own size has the same limit as what it decodes to.
        const auto over_body = [&](const std::string& name, size_t literals, uint8_t window_byte) {
            HeaderOpts w = o;
            w.window_byte = window_byte;
            const Bytes src = Frame().compressed(raw_lit(random_bytes(literals, 82)), {}, {}, {}, {}, 0, false).build(w);
            expect_stricter(name, src);
            const Bound b = bound_of(src);
            if (b.status != Status::kCorrupt) fail("output_bound: %s, wanted kCorrupt", name_of(b.status));
        };
        over_body("block of 1025 bytes, 1022 out, 1 KB window", 1022, 0);
        over_body("block over 128 KB, output under it", (128 << 10) - 2, 11 << 3);
    }
    {
        const auto with_weights = [&](const Bytes& tree, const Bytes& stream) {
            const Bytes body = cat({tree, stream});
            Bytes s;
            put_le(s, 2 | (4u << 4) | (static_cast<uint64_t>(body.size()) << 14), 3);
            append(s, body);
            s.push_back(0);  // no sequences
            return Frame().block(s);
        };
        bad("Huffman weight over 11 bits", with_weights({128 + 1, 0xC1}, {0x10}), std::nullopt);
        bad("Huffman weights all zero", with_weights({128 + 1, 0x00}, {0x10}), std::nullopt);
        bad("Huffman weights leave no power of two", with_weights({128 + 2, 0x31, 0x00}, {0x10}), std::nullopt);
        // Listed 1, 1, 4: the last weight would be worth 6. Two longest codes, and a stream of four
        // of the first symbol that ends exactly, so nothing else is wrong with it.
        bad("Huffman last weight not a power of two", with_weights({128 + 2, 0x11, 0x40}, {0x00, 0x00, 0x01}));
        bad("Huffman tree longer than the section", with_weights({127, 0x11}, {}), std::nullopt);
        bad("Huffman stream ending in zero", with_weights({128, 0x10}, {0x00}), std::nullopt);
        bad("Huffman stream with bits left over", with_weights({128, 0x10}, {0x55, 0x55, 0x13}), std::nullopt);
        bad("Huffman stream too short", with_weights({128, 0x10}, {0x05}), std::nullopt);
        Frame four;
        four.compressed(huf_lit(random_bytes(400, 75, 5), 1));
        Bytes body(four.blocks.begin() + 3, four.blocks.end());
        body[3 + 3] = 0xFF, body[3 + 4] = 0xFF;  // literals header, tree, then the jump table
        bad("Huffman jump table past the end", Frame().block(body), std::nullopt);
    }
}

// A table description one byte short. Its last symbol is "less than one", which is written as zero
// bits, so the missing byte is zero and a reader that fills it in sees a whole table. These counts
// are ones for which going on past the section is visibly wrong, which not all are.
Bytes short_table() {
    const std::vector<int16_t> norm = {26, 5, 0, -1};
    uint8_t desc[64];
    const size_t n = FSE_writeNCount(desc, sizeof desc, norm.data(), 3, 5);
    if (FSE_isError(n) || desc[n - 1] != 0) die("the table description no longer ends in a zero byte");
    return Bytes(desc, desc + n - 1);
}

void short_table_cases() {
    HeaderOpts o;
    o.single = false;
    o.fcs_bytes = 0;
    const Bytes section = Frame().literals_section(raw_lit(random_bytes(40, 90)));
    const Bytes table = short_table();
    // The table ends the block and the input: a reader that goes on reads past src.
    const auto bad = [&](const std::string& name, uint8_t modes) {
        expect_bad(name, Frame().block(cat({section, {1, modes}, table})).build(o), Status::kCorrupt);
    };
    bad("short literal length table", 0x80);
    bad("short literal length table, more tables due", 0xA8);
    bad("short offset table", 0x20);
    bad("short offset table, another due", 0x28);
    bad("short match length table", 0x08);

    // Huffman weights: the section ends inside the description, with the zero byte and then a
    // stream still following.
    for (const Bytes& after : {Bytes{}, Bytes{0x00, 0x01}, Bytes{0x00, 0x00, 0x00, 0x01}}) {
        const Bytes body = cat({{static_cast<uint8_t>(table.size())}, table, after});
        Bytes s;
        put_le(s, 2 | (4u << 4) | (static_cast<uint64_t>(body.size()) << 14), 3);
        append(s, body);
        s.push_back(0);
        expect_bad("short weight table, " + std::to_string(after.size()) + " bytes after", Frame().block(s).build(o),
                   Status::kCorrupt);
    }
}

// ------------------------------------------------------------------------- where the fast loops end

// Sequences of every kind in one block, long enough that the fast loop runs, stops for a rare one
// or for want of room, and starts again.
std::vector<Seq> all_kinds_seqs(size_t n, Rng& rng, size_t history, size_t* literals) {
    std::vector<Seq> seqs;
    size_t made = history;
    *literals = 0;
    for (size_t i = 0; i < n; ++i) {
        const auto pick = [&](uint32_t below) { return static_cast<uint32_t>(rng.next() % below); };
        const uint32_t ll = pick(3) == 0 ? 0 : pick(12) == 0 ? 33 + pick(60) : pick(33);
        const uint32_t ml = 3 + (pick(12) == 0 ? 30 + pick(300) : pick(30));
        // Repeat codes 1 and 2 only: the last offset less 1 may be 0.
        const uint32_t ofv = pick(3) == 0 ? 1 + pick(2) : 3 + 1 + (pick(2) ? pick(36) : pick(static_cast<uint32_t>(made)));
        seqs.push_back({ll, ml, ofv});
        made += ll + ml;
        *literals += ll;
    }
    return seqs;
}

void sequence_edge_cases() {
    Rng rng{100};
    const Bytes seed = random_bytes(64, 101);
    // Each length on both sides of where offsets are moved down and of a run's largest size.
    for (const size_t n : {1, 2, 3, 4, 5, 9, 126, 127, 128, 129, 130, 252, 253, 254, 255, 256, 257, 380, 600, 1000}) {
        for (const size_t tail : {0, 1, 31, 32, 33, 63, 64, 65, 200}) {
            size_t used;
            const std::vector<Seq> seqs = all_kinds_seqs(n, rng, seed.size(), &used);
            expect_frame(std::to_string(n) + " sequences of all kinds, " + std::to_string(tail) + " literals after",
                         Frame().raw(seed).compressed(raw_lit(random_bytes(used + tail, n)), seqs), {}, {}, tail < 2);
        }
    }

    // Output of every length after the last sequence that the fast loop could take: none is spare.
    for (uint32_t tail = 0; tail <= 70; ++tail) {
        std::vector<Seq> seqs(12, {7, 20, 3 + 40});
        seqs.push_back({tail / 2, 3 + tail % 40, 3 + 1 + tail});
        expect_frame("output ends " + std::to_string(tail) + " after the fast loop",
                     Frame().raw(seed).raw(seed).compressed(raw_lit(random_bytes(12 * 7 + tail, tail)), seqs));
    }

    // The largest sequences of the fast loop only, so that a limit cuts a run of them short.
    expect_frame("400 sequences of 63 bytes",
                 Frame().raw(seed).compressed(raw_lit(random_bytes(400 * 31, 106)), std::vector<Seq>(400, {31, 32, 3 + 50})));

    // Raw literals used up long before the last sequence, with every number of bytes from there to
    // the end of the input, so that steps past the literals would leave it.
    std::set<size_t> after;
    for (size_t n = 1; n <= 40; ++n) {
        for (const uint32_t offset : {1u, 9u, 20u, 50u}) {
            std::vector<Seq> seqs(n, {0, 5, 1});
            seqs[0] = {31, 5, 3 + offset};
            const Frame f = Frame().raw(seed).compressed(raw_lit(random_bytes(31, n)), seqs);
            after.insert(f.blocks.size() - (3 + 64 + 3 + 1 + 31));
            expect_frame("literals end near the end of the input, " + std::to_string(n), f);
        }
    }
    for (const size_t bytes : {30, 31, 32}) {
        if (!after.count(bytes)) die("no literals end this close to the end of the input");
    }
    for (const size_t n : {1, 5, 31, 32, 33, 64}) {
        expect_frame("literals are the end of the input but one, " + std::to_string(n),
                     Frame().compressed(raw_lit(random_bytes(n, n))));
    }

    // More literals than there are, and an offset before the output, met by the fast loop.
    HeaderOpts o;
    o.single = false;
    o.fcs_bytes = 0;
    for (const size_t at : {0, 1, 20, 38, 39}) {
        std::vector<Seq> seqs(40, {2, 6, 3 + 12});
        const Bytes lits = random_bytes(80, 102);
        std::vector<Seq> far = seqs;
        far[at].ofv = static_cast<uint32_t>(3 + 64 + at * 8 + 2 + 1);
        expect_bad("offset one too far at sequence " + std::to_string(at),
                   Frame().raw(seed).compressed(raw_lit(lits), far, {}, {}, {}, 0, false).build(o), Status::kCorrupt);
        far[at].ofv -= 1;
        expect_frame("offset to the first byte at sequence " + std::to_string(at),
                     Frame().raw(seed).compressed(raw_lit(lits), far));
        seqs[at].ll = 3;
        // With room for less than a whole block, only the literals can be at fault.
        expect_bad("a literal too few, sequence " + std::to_string(at),
                   Frame().raw(seed).compressed(raw_lit(lits), seqs, {}, {}, {}, 0, false).build(o), Status::kCorrupt,
                   1000);
    }
    {
        // The one too many goes to the fast loop, and the sequences after it ask for none.
        std::vector<Seq> seqs(40, {2, 6, 3 + 12});
        seqs[5].ll = 3;
        for (int i = 20; i < 40; ++i) seqs[i].ll = 0;
        expect_bad("a literal too few, none for the last sequences",
                   Frame().raw(seed).compressed(raw_lit(random_bytes(40, 108)), seqs, {}, {}, {}, 0, false).build(o),
                   Status::kCorrupt, 1000);
    }
    expect_bad("2000 literals too few",
               Frame().raw(seed).compressed(raw_lit(random_bytes(40, 107)), std::vector<Seq>(100, {20, 6, 3 + 12}), {},
                                            {}, {}, 0, false).build(o),
               Status::kCorrupt);
    // Bitstreams far too short for the count, so close to the start of the input that reading on
    // would leave it.
    for (uint64_t i = 0; i < 1500; ++i) {
        Bytes tail = random_bytes(3 + i % 9, 200 + i);
        tail.back() |= 1;
        expect_bad("short sequence bitstream " + std::to_string(i),
                   Frame().block(cat({{31 << 3 | 1, 'a', 200, 200, 0}, tail})).build(o), Status::kCorrupt);
        // Always a repeated or small offset, a length of 3, and more literals than are asked for: here
        // only the bits run out.
        const uint8_t offset_code = i % 2 ? 2 : 0;
        const Bytes head = {0x0D, 0x40, 0x1F, static_cast<uint8_t>(i), 200, 200, 0x14, offset_code, 0};
        expect_bad("short sequence bitstream, all else valid, " + std::to_string(i),
                   Frame().rle('a', 64).block(cat({head, tail})).build(o), Status::kCorrupt);
    }
    {
        // A repeat of 1 less 1 among sequences for the fast loop.
        std::vector<Seq> seqs(40, {2, 6, 3 + 1});
        seqs[20] = {0, 6, 3};
        expect_bad("offset 0 amid others",
                   Frame().raw(seed).compressed(raw_lit(random_bytes(80, 103)), seqs, {}, {}, {}, 0, false).build(o),
                   Status::kCorrupt);
    }
    for (const int less : {1, 2, 9}) {
        // The bitstream holds more sequences than the header counts, or fewer.
        const std::vector<Seq> seqs(60, {0, 6, 3 + 12});
        for (const int by : {-less, less}) {
            Bytes body = Frame().raw(seed).compressed(raw_lit({}), seqs).blocks;
            body.erase(body.begin(), body.begin() + 3 + 64 + 3);
            body[1] = static_cast<uint8_t>(60 + by);
            expect_bad("sequence count off by " + std::to_string(by), Frame().raw(seed).block(body).build(o),
                       Status::kCorrupt);
        }
    }

    // The most bits that a sequence can take in the fast loop, and more: every state is the only one
    // of its symbol, so each move reads all of 9, 9 and 8 bits, beside 2 for the literals and 24 for
    // the offset.
    {
        Frame f;
        f.raw(random_bytes(128 << 10, 104));
        for (int i = 0; i < 280; ++i) f.rle(static_cast<uint8_t>(i), 128 << 10);
        const TableSpec ll = fse({{0, 256}, {1, 250}, {20, -1}, {21, -1}, {22, -1}, {23, -1}, {24, -1}, {25, -1}}, 9);
        const TableSpec of = fse({{2, 251}, {22, -1}, {23, -1}, {24, -1}, {25, -1}, {0, -1}}, 8);
        const TableSpec ml = fse({{0, 507}, {28, -1}, {29, -1}, {33, -1}, {43, -1}, {45, -1}}, 9);
        const uint32_t lls[] = {31, 24, 32, 47, 48, 30, 100}, mls[] = {31, 32, 200, 37, 1000};
        std::vector<Seq> seqs;
        size_t used = 0;
        for (uint32_t i = 0; i < 300; ++i) {
            const uint32_t code = i % 40 < 30 ? 24 : 22 + i % 4;
            const uint32_t ll_now = i % 40 < 30 ? 31 - i % 8 : lls[i % 7];
            // From the lowest value of the code to the highest.
            seqs.push_back({ll_now, i % 40 < 30 ? 31 + i % 2 : mls[i % 5],
                            (1u << code) + (i % 3 == 0 ? 0 : i % 3 == 1 || code == 25 ? 1234567 + i : (1u << code) - 1)});
            used += ll_now;
        }
        f.compressed(raw_lit(random_bytes(used, 105)), seqs, ll, of, ml);
        HeaderOpts big;
        big.single = false;
        big.fcs_bytes = 4;
        big.window_byte = 16 << 3;  // 64 MB
        expect_frame("sequences of 52 bits and more", f, {"ll.fse", "of.fse", "ml.fse"}, big, false);
    }
}

void huffman_edge_cases() {
    HeaderOpts o;
    o.single = false;
    o.fcs_bytes = 0;
    for (unsigned log = 1; log <= 12; ++log) {
        std::vector<uint8_t> w;
        for (unsigned weight = log; weight >= 1; --weight) w.push_back(static_cast<uint8_t>(weight));
        w.push_back(1);
        // Only the longest codes, only the shortest, and any. The largest n takes several batches.
        for (int kind = 0; kind < 3; ++kind) {
            const auto data = [&](size_t n) {
                Bytes d = random_bytes(n, n * 3 + kind, log + 1);
                for (uint8_t& b : d) b = static_cast<uint8_t>(kind == 0 ? log - b % 2 : kind == 1 ? 0 : b);
                return d;
            };
            const std::string id = std::to_string(log) + " bits, kind " + std::to_string(kind) + ", ";
            for (size_t n = 6; n <= 1000; n += n < 80 ? 1 : 131) {
                expect_frame("Huffman edge, " + id + std::to_string(n), Frame().compressed(huf_lit(data(n), n < 600 ? 1 : 2, w)), {},
                             {}, false);
            }
            for (const size_t n : {1, 2, 3, 7, 8, 9, 20, 64, 65}) {
                expect_frame("Huffman edge, 1 stream, " + id + std::to_string(n),
                             Frame().compressed(huf_lit(data(n), 0, w)), {}, {}, false);
            }
            // Streams that hold a symbol more or less than the header says: the last of them does if
            // the share of the others stays the same.
            for (const size_t n : {size_t{10}, size_t{50}, size_t{202}, size_t{602}}) {
                for (const int by : {-1, 1}) {
                    for (const int form : {0, 1}) {
                        Bytes body = Frame().literals_section(huf_lit(data(n), form, w));
                        const uint64_t header = get_le(body.data(), 3) + static_cast<uint64_t>(by * 16);
                        for (int i = 0; i < 3; ++i) body[i] = static_cast<uint8_t>(header >> (8 * i));
                        body.push_back(0);
                        expect_bad("Huffman streams off by " + std::to_string(by) + ", form " + std::to_string(form) +
                                       ", " + id + std::to_string(n),
                                   Frame().block(body).build(o), Status::kCorrupt);
                    }
                }
            }
        }
    }
    // Streams far too short for the size, or that end inside a code, close to the start of the input.
    for (uint64_t i = 0; i < 1500; ++i) {
        const size_t each = 1 + i % 17, form = i % 3 == 0 ? 0 : 1;
        Bytes streams;
        for (size_t k = 0; k < (form ? 4 : 1); ++k) {
            // Zeros are the longest codes.
            Bytes one = i % 2 ? random_bytes(each, 5000 + i * 4 + k) : Bytes(each, 0);
            one.back() |= 1;
            append(streams, one);
        }
        Bytes body = {127 + 11, 0xBA, 0x98, 0x76, 0x54, 0x32, 0x10};  // weights 11 to 1
        if (form) for (int k = 0; k < 3; ++k) put_le(body, each, 2);
        append(body, streams);
        Bytes block;
        put_le(block, 2 | form << 2 | uint64_t{1000} << 4 | uint64_t{body.size()} << 14, 3);
        append(block, body);
        block.push_back(0);
        expect_bad("short Huffman streams " + std::to_string(i), Frame().block(block).build(o), Status::kCorrupt);
    }
}

// ------------------------------------------------------------------------- libzstd's compressor

struct CompressOpts {
    int level = 3;
    bool checksum = false;
    bool size = true;
    int window_log = 0;
    bool streamed = false;  // fed in pieces with flushes, which gives several blocks and table reuse
};

Bytes zcompress(const Bytes& src, CompressOpts o = {}) {
    ZSTD_CCtx* cctx = ZSTD_createCCtx();
    ZSTD_CCtx_setParameter(cctx, ZSTD_c_compressionLevel, o.level);
    ZSTD_CCtx_setParameter(cctx, ZSTD_c_checksumFlag, o.checksum);
    ZSTD_CCtx_setParameter(cctx, ZSTD_c_contentSizeFlag, o.size);
    if (o.window_log) ZSTD_CCtx_setParameter(cctx, ZSTD_c_windowLog, o.window_log);
    Bytes dst(ZSTD_compressBound(src.size()) + 4096);
    ZSTD_outBuffer out{dst.data(), dst.size(), 0};
    if (!o.streamed) {
        const size_t n = ZSTD_compress2(cctx, dst.data(), dst.size(), src.data(), src.size());
        if (ZSTD_isError(n)) die("ZSTD_compress2 failed");
        out.pos = n;
    } else {
        for (size_t at = 0;;) {
            const size_t piece = std::min<size_t>(src.size() - at, 20000);
            const bool last = at + piece == src.size();
            ZSTD_inBuffer in{src.data() + at, piece, 0};
            const size_t r = ZSTD_compressStream2(cctx, &out, &in, last ? ZSTD_e_end : ZSTD_e_flush);
            if (ZSTD_isError(r) || r != 0) die("ZSTD_compressStream2 did not finish a piece");
            at += piece;
            if (last) break;
        }
    }
    ZSTD_freeCCtx(cctx);
    dst.resize(out.pos);
    return dst;
}

void libzstd_cases() {
    std::set<std::string> found;
    const auto run = [&](const std::string& name, const Bytes& data, CompressOpts o) {
        const Bytes frame = zcompress(data, o);
        const Seen seen = inspect(frame);
        found.insert(seen.tags.begin(), seen.tags.end());
        current_case = "libzstd " + name + " level " + std::to_string(o.level) + " size " + std::to_string(data.size());
        const Result r = decode(frame, data.size());
        if (!same(r, data)) fail("decompress: %s, %zu bytes", name_of(r.status), r.out.size());
        const Result exact = decode(frame, data.size(), 0);
        if (!same(exact, data)) fail("decompress, exact-size dst: %s", name_of(exact.status));
        const Bound b = bound_of(frame);
        if (b.status != Status::kOk || b.value < data.size() || (o.size && !o.streamed && b.value != data.size()))
            fail("output_bound: %s %zu", name_of(b.status), b.value);
        const Result s = stream_decode(frame, data.size() > 50000 ? 1 << 20 : 4096);
        if (!same(s, data)) fail("StreamReader: %s, %zu bytes", name_of(s.status), s.out.size());
    };
    struct Kind {
        const char* name;
        Bytes data;
    };
    const size_t big = 400000;
    Bytes periodic = random_bytes(5000, 80);
    while (periodic.size() < big) append(periodic, Bytes(periodic.begin(), periodic.begin() + 5000));
    Bytes mixed = cat({text_bytes(150000, 81), random_bytes(140000, 82), Bytes(150000, 0), skewed_bytes(100000, 83, 40)});
    const Kind kinds[] = {{"text", text_bytes(big, 84)},       {"random", random_bytes(big, 85)},
                          {"zeros", Bytes(big, 0)},            {"skew200", skewed_bytes(big, 86, 220)},
                          {"skew12", skewed_bytes(big, 87, 12)}, {"periodic", periodic},
                          {"mixed", mixed}};
    for (const Kind& k : kinds) {
        for (const int level : {-5, 1, 3, 7, 19}) {
            CompressOpts o;
            o.level = level;
            if (level == 19) run(k.name, Bytes(k.data.begin(), k.data.begin() + 150000), o);
            else run(k.name, k.data, o);
        }
        for (const size_t n : {size_t{0}, size_t{1}, size_t{5}, size_t{32}, size_t{255}, size_t{256}, size_t{1000},
                               size_t{4096}, size_t{20000}}) {
            CompressOpts o;
            o.checksum = n % 2 == 0;
            run(k.name, Bytes(k.data.begin(), k.data.begin() + n), o);
        }
        for (const size_t n : {size_t{131071}, size_t{131072}, size_t{131073}}) {
            run(k.name, Bytes(k.data.begin(), k.data.begin() + n), {});
        }
        CompressOpts o;
        o.streamed = true;
        o.checksum = true;
        run(std::string(k.name) + " streamed", k.data, o);
        o.level = 19;
        run(std::string(k.name) + " streamed", Bytes(k.data.begin(), k.data.begin() + 100000), o);
        o.level = 3;
        o.size = false;
        o.window_log = 10;  // 1 KB window: a stream reader's history wraps many times
        run(std::string(k.name) + " window 1 KB", Bytes(k.data.begin(), k.data.begin() + 60000), o);
    }
    for (const size_t n : {size_t{3000}, size_t{4000}}) {
        CompressOpts o;
        o.size = false;
        o.window_log = 10;
        const Bytes data = text_bytes(n, 88);
        expect_good("small window, capacity 1, " + std::to_string(n), zcompress(data, o), data, {"fh.window"});
    }
    current_case = "libzstd corpus";
    for (const char* tag : {"weights.fse", "weights.direct", "lit.huf.1s", "lit.huf.4s", "lit.treeless.4s", "ll.fse",
                            "of.fse", "ml.fse", "ll.repeat", "of.repeat", "ml.repeat", "ll.predefined", "seq.count2",
                            "block.raw", "block.rle", "block.compressed"}) {
        if (!found.count(tag)) {
            std::fprintf(stderr, "libzstd corpus lacks %s\n", tag);
            die("libzstd's compressor no longer produces a mode this test relies on it for");
        }
    }
    const Bytes skew = skewed_bytes(6000, 89, 220);
    expect_good("FSE-coded weights", zcompress(skew), skew, {"weights.fse", "lit.huf.4s"});
}

// ------------------------------------------------------------------------- windows

void window_cases() {
    // A window of 1 KB with offsets of exactly the window, in many blocks.
    {
        Frame f;
        f.raw(random_bytes(1024, 100));
        for (int i = 0; i < 40; ++i)
            f.compressed(raw_lit(random_bytes(50, 101 + i)), {{13, 600, 3 + 1024}, {0, 200, 3 + 1024}, {7, 90, 1}});
        HeaderOpts o;
        o.single = false;
        o.fcs_bytes = 0;
        o.window_byte = 0;
        expect_frame("offsets equal to a 1 KB window", f, {"fh.window", "fh.fcs0"}, o);
        o.window_byte = 3;  // 1 KB + 3/8
        expect_frame("window with a mantissa", f, {"fh.window"}, o);
    }
    // A match reaching past the window, into bytes a stream reader may well still hold. One-shot
    // decoding has the whole output and takes it, as libzstd does; a StreamReader must not.
    // The reader measures the window from the start of the block, so with 8 literals first the
    // furthest it takes is 1032. How much it keeps depends on the blocks before, hence the layouts.
    const struct {
        std::vector<size_t> before;  // raw blocks ahead of the one with the match
        uint32_t back;
    } reaches[] = {{{1024, 1024}, 1033},
                   {{1024, 1024}, 1500},
                   {{1024, 1024}, 2040},
                   {{1024, 100}, 1100},
                   {{600, 600}, 1100},
                   {{1000, 200}, 1100},
                   {std::vector<size_t>(12, 100), 1100}};
    for (const auto& reach : reaches) {
        Frame f;
        for (const size_t n : reach.before) f.raw(random_bytes(n, 111 + n));
        f.compressed(raw_lit(random_bytes(8, 113)), {{8, 16, 3 + reach.back}});
        HeaderOpts w;
        w.single = false;
        w.fcs_bytes = 0;
        w.window_byte = 0;
        const Bytes src = f.build(w);
        current_case = "match " + std::to_string(reach.back) + " back, 1 KB window, after " +
                       std::to_string(reach.before.size()) + " blocks from " + std::to_string(reach.before[0]);
        const std::optional<Bytes> ref = oracle.one_shot(src, f.out.size());
        if (!ref || *ref != f.out) die("libzstd one-shot refuses an offset past the window");
        const Result one = decode(src, f.out.size());
        if (!same(one, f.out)) fail("decompress: %s, wanted kOk", name_of(one.status));
        for (const size_t capacity : {size_t{7}, size_t{4096}, size_t{1} << 20}) {
            const Result r = stream_decode(src, capacity);
            if (r.status != Status::kCorrupt)
                fail("StreamReader(capacity %zu): %s, wanted kCorrupt; input %s", capacity, name_of(r.status),
                     hex(src).c_str());
        }
    }
    // The same against a 1 MB window, large enough for a reader to keep more than a window behind
    // it: the offset reaches everything written, 100 bytes beyond the window.
    {
        Frame f;
        for (int i = 0; i < 8; ++i) f.raw(random_bytes(128 << 10, 120 + i));
        f.raw(random_bytes(100, 128)).compressed(raw_lit(random_bytes(8, 129)), {{8, 16, 3 + (1u << 20) + 100}});
        HeaderOpts w;
        w.single = false;
        w.fcs_bytes = 0;
        w.window_byte = 10 << 3;
        const Bytes src = f.build(w);
        current_case = "match 100 bytes past a 1 MB window";
        const std::optional<Bytes> ref = oracle.one_shot(src, f.out.size());
        if (!ref || *ref != f.out) die("libzstd one-shot refuses an offset past the window");
        const Result one = decode(src, f.out.size());
        if (!same(one, f.out)) fail("decompress: %s, wanted kOk", name_of(one.status));
        for (const size_t capacity : {size_t{4096}, size_t{2} << 20}) {
            const Result r = stream_decode(src, capacity);
            if (r.status != Status::kCorrupt)
                fail("StreamReader(capacity %zu): %s, wanted kCorrupt", capacity, name_of(r.status));
        }
    }
    const Frame small = Frame().raw(random_bytes(100, 110));
    HeaderOpts o;
    o.single = false;
    o.fcs_bytes = 0;
    o.window_byte = 17 << 3;  // exactly 128 MB
    expect_frame("window of exactly kMaxStreamWindow", small, {}, o);
    for (const uint8_t byte : {static_cast<uint8_t>((17 << 3) | 1), static_cast<uint8_t>(18 << 3)}) {
        o.window_byte = byte;
        const Bytes f = small.build(o);
        current_case = "window over kMaxStreamWindow " + std::to_string(byte);
        const Result one = decode(f, small.out.size());
        if (!same(one, small.out)) fail("decompress has no window limit, but gave %s", name_of(one.status));
        const Result s = stream_decode(f, 4096);
        if (s.status != Status::kWindowTooLarge) fail("StreamReader: %s, wanted kWindowTooLarge", name_of(s.status));
        const Result after = stream_decode(cat({small.build(), f}), 7);
        if (after.status != Status::kWindowTooLarge)
            fail("second frame, StreamReader: %s, wanted kWindowTooLarge", name_of(after.status));
    }
    {
        current_case = "single segment of 200 MB";
        Bytes f;
        put_le(f, kZstdMagic, 4);
        f.push_back(0xA0);  // 4-byte content size, single segment
        put_le(f, 200u << 20, 4);
        put_le(f, (100u << 3) | 1, 3);
        append(f, small.out);
        const Result s = stream_decode(f, 4096);
        if (s.status != Status::kWindowTooLarge) fail("StreamReader: %s, wanted kWindowTooLarge", name_of(s.status));
    }
}

void frame_info_cases() {
    const Bytes data(300000, 'a');
    for (const bool sized : {true, false}) {
        current_case = sized ? "frame_info, declared size" : "frame_info, no declared size";
        ZSTD_CCtx* const cctx = ZSTD_createCCtx();
        ZSTD_CCtx_setParameter(cctx, ZSTD_c_contentSizeFlag, sized);
        ZSTD_CCtx_setParameter(cctx, ZSTD_c_checksumFlag, 1);
        Bytes f(ZSTD_compressBound(data.size()));
        f.resize(ZSTD_compress2(cctx, f.data(), f.size(), data.data(), data.size()));
        ZSTD_freeCCtx(cctx);
        for (const Bytes& src : {f, cat({f, f}), cat({f, Bytes{'x'}})}) {
            mz::FrameInfo info{};
            const Status s = mz::frame_info(src.data(), src.size(), &info);
            if (s != Status::kOk || info.stored != f.size() || info.declares_size != sized ||
                info.content_size != (sized ? data.size() : 0))
                fail("%s, stored %zu of %zu", name_of(s), info.stored, f.size());
        }
        for (size_t kept = 0; kept < f.size(); ++kept) {
            const Bytes cut(f.begin(), f.begin() + kept);
            mz::FrameInfo info{};
            const Status s = mz::frame_info(cut.data(), cut.size(), &info);
            if (s != Status::kTruncated) fail("cut to %zu: %s, wanted kTruncated", kept, name_of(s));
        }
    }
    current_case = "frame_info, skippable and foreign";
    const Bytes skippable = {0x50, 0x2A, 0x4D, 0x18, 3, 0, 0, 0, 'a', 'b', 'c'};
    mz::FrameInfo info{};
    if (mz::frame_info(skippable.data(), skippable.size(), &info) != Status::kOk || info.stored != 11 ||
        !info.declares_size || info.content_size != 0)
        fail("skippable frame: stored %zu", info.stored);
    if (mz::frame_info(skippable.data(), skippable.size() - 1, &info) != Status::kTruncated) fail("cut skippable frame");
    if (mz::frame_info(data.data(), data.size(), &info) != Status::kCorrupt) fail("not a frame");
}

// ------------------------------------------------------------------------- damage

struct Sample {
    std::string name;
    Bytes src;
    size_t size;  // decoded
};

// Small inputs that between them hold every mode.
std::vector<Sample> damage_set() {
    std::vector<Sample> set;
    std::set<std::string> found;
    const auto add = [&](const std::string& name, const Bytes& src) {
        current_case = "damage set " + name;
        const std::optional<Bytes> ref = oracle.one_shot(src, 1 << 16);
        if (!ref) die("libzstd refuses a damage sample");
        const Seen seen = inspect(src);
        found.insert(seen.tags.begin(), seen.tags.end());
        set.push_back({name, src, ref->size()});
    };
    const Bytes seed = random_bytes(24, 120);
    const Bytes lits = random_bytes(30, 121);
    HeaderOpts sum;
    sum.checksum = true;
    HeaderOpts windowed;
    windowed.single = false;
    windowed.fcs_bytes = 0;
    windowed.window_byte = 0;
    const std::vector<Seq> seqs = {{2, 5, 3 + 7}, {0, 4, 3}, {1, 6, 1}, {0, 3, 2}, {3, 40, 3 + 20}, {0, 4, 1}, {1, 3, 3}};

    add("blocks", Frame().raw(seed).rle('a', 40).raw({}).build(windowed));
    add("literals", Frame().compressed(raw_lit(lits, 1)).compressed(rle_lit('b', 40, 2)).compressed(raw_lit(lits, 3)).build(sum));
    add("huffman", Frame().compressed(huf_lit(random_bytes(40, 122, 5), 0))
                       .compressed(huf_lit(random_bytes(60, 123, 5), 1))
                       .compressed(treeless(random_bytes(30, 124, 5), 0))
                       .compressed(treeless(random_bytes(30, 125, 5), 2))
                       .compressed(treeless(random_bytes(30, 126, 5), 3)).build());
    add("predefined and repeat", Frame().raw(seed).compressed(raw_lit(lits), seqs)
                                     .compressed(raw_lit(lits), seqs, kRep, kRep, kRep).build(sum));
    add("rle tables", Frame().raw(seed).compressed(raw_lit(lits), std::vector<Seq>(6, {2, 5, 6}), kR, kR, kR)
                          .compressed(raw_lit(lits), std::vector<Seq>(6, {2, 5, 7}), kRep, kRep, kRep).build(windowed));
    add("fse tables", Frame().raw(seed).compressed(raw_lit(lits), mixed_seqs(12, 127),
                                                   fse({{0, 8}, {1, 8}, {2, 8}, {3, 7}, {35, -1}}, 5),
                                                   fse({{2, 16}, {3, 15}, {17, -1}}, 5),
                                                   fse({{0, 8}, {1, 8}, {2, 8}, {3, 7}, {52, -1}}, 5)).build());
    add("long lengths", Frame().raw(seed).compressed(raw_lit(random_bytes(90, 128)), {{70, 300, 3 + 90}, {0, 140, 3}}).build(sum));
    add("2-byte count", Frame().raw(seed).compressed(raw_lit({}), std::vector<Seq>(130, {0, 3, 5}), kPre, kPre, kPre).build());
    add("frames", cat({skippable(1, random_bytes(5, 129)), Frame().raw(seed).build(sum), skippable(2, {}),
                       Frame().build(), Frame().rle('c', 300).build(windowed), skippable(3, random_bytes(3, 130))}));
    {
        const Bytes data = skewed_bytes(700, 131, 180);
        add("fse weights", zcompress(data, {3, true}));
        const Bytes text = text_bytes(2500, 132);
        add("libzstd text", zcompress(text, {19, true}));
    }
    current_case = "damage set coverage";
    for (const char* tag :
         {"block.raw", "block.rle", "block.compressed", "block.empty_last", "lit.raw.h1", "lit.raw.h3", "lit.rle.h2",
          "lit.huf.1s", "lit.huf.4s", "lit.treeless.1s", "lit.treeless.4s", "weights.direct", "weights.fse", "seq.zero",
          "seq.count1", "seq.count2", "ll.predefined", "of.predefined", "ml.predefined", "ll.rle", "of.rle", "ml.rle",
          "ll.fse", "of.fse", "ml.fse", "ll.repeat", "of.repeat", "ml.repeat", "fh.fcs0", "fh.fcs1", "fh.single",
          "fh.window", "fh.checksum", "skippable", "multiframe"}) {
        if (!found.count(tag)) {
            std::fprintf(stderr, "damage set lacks %s\n", tag);
            die("the damage set no longer covers every mode");
        }
    }
    return set;
}

void truncation_cases(const std::vector<Sample>& set) {
    for (const Sample& s : set) {
        const Seen seen = inspect(s.src);
        for (size_t cut = 0; cut < s.src.size(); ++cut) {
            current_case = "truncated " + s.name + " at " + std::to_string(cut);
            const Bytes src(s.src.begin(), s.src.begin() + cut);
            size_t start = 0;
            for (const size_t end : seen.frame_ends)
                if (end <= cut) start = end;
            const std::optional<Bytes> ref = oracle.one_shot(src, s.size);
            if (cut == start) {
                if (!ref) die("libzstd refuses a cut at a frame boundary");
                const Result r = decode(src, s.size);
                if (!same(r, *ref)) fail("cut between frames: decompress %s", name_of(r.status));
                const Result st = stream_decode(src, 7);
                if (!same(st, *ref)) fail("cut between frames: StreamReader %s", name_of(st.status));
                const Bound b = bound_of(src);
                if (b.status != Status::kOk || b.value < ref->size()) fail("cut between frames: output_bound %s", name_of(b.status));
                continue;
            }
            if (ref) die("libzstd accepts a truncated input");
            // With 1 to 3 bytes of a frame there is no telling it was going to be one.
            const bool knowable = cut - start >= 4;
            const Result r = decode(src, s.size);
            if (r.status == Status::kOk || (knowable && r.status != Status::kTruncated))
                fail("decompress: %s, wanted kTruncated; input %s", name_of(r.status), hex(src).c_str());
            const Result st = stream_decode(src, cut % 2 ? 7 : 4096);
            if (st.status == Status::kOk || (knowable && st.status != Status::kTruncated))
                fail("StreamReader: %s, wanted kTruncated; input %s", name_of(st.status), hex(src).c_str());
            if (bound_of(src).status == Status::kOk) fail("output_bound accepted it; input %s", hex(src).c_str());
        }
    }
}

// Whether a block header, in damaged input, gives a size over min(window, 128 KB): the one thing a
// flip can do that ours refuses and libzstd takes. Headers only, so it never reads past src.
bool block_over_limit(const Bytes& src) {
    for (size_t at = 0; at + 8 <= src.size();) {
        const uint32_t magic = static_cast<uint32_t>(get_le(&src[at], 4));
        if ((magic & 0xFFFFFFF0u) == 0x184D2A50) {
            at += 8 + get_le(&src[at + 4], 4);
            continue;
        }
        if (magic != kZstdMagic) return false;
        ZSTD_frameHeader h;
        if (ZSTD_getFrameHeader(&h, &src[at], src.size() - at) != 0) return false;
        const uint64_t most = std::min<uint64_t>(h.windowSize, 128 << 10);
        for (at += h.headerSize; at + 3 <= src.size();) {
            const uint32_t block = static_cast<uint32_t>(get_le(&src[at], 3));
            if ((block >> 3) > most) return true;
            at += 3 + (((block >> 1) & 3) == 1 ? 1 : block >> 3);
            if (block & 1) break;
        }
        if (h.checksumFlag) at += 4;
    }
    return false;
}

void bit_flip_cases(const std::vector<Sample>& set) {
    size_t stricter = 0;
    for (const Sample& s : set) {
        const size_t limit = s.size + 512;
        int reported = 0, disagreements = 0;
        for (size_t bit = 0; bit < s.src.size() * 8; ++bit) {
            current_case = "bit flip " + s.name + " byte " + std::to_string(bit / 8) + " bit " + std::to_string(bit % 8);
            Bytes src = s.src;
            src[bit / 8] ^= static_cast<uint8_t>(1u << (bit % 8));
            const auto compare = [&](const char* who, const Result& r, const std::optional<Bytes>& ref) {
                const bool ok = r.status == Status::kOk;
                if (ok == ref.has_value() && (!ok || r.out == *ref)) return;
                // Never for an accept: ours may only be the one refusing.
                if (r.status == Status::kCorrupt && ref && block_over_limit(src)) {
                    ++stricter;
                    return;
                }
                ++disagreements;
                if (++reported > 4) return;
                const char* what = !ok ? "ours refuses what libzstd accepts"
                                   : ref ? "BYTES DIFFER from libzstd"
                                         : "ours ACCEPTS what libzstd refuses";
                fail("%s: %s; ours %s (%zu bytes), libzstd %zu bytes; limit %zu; input %s", who, what,
                     name_of(r.status), r.out.size(), ref ? ref->size() : 0, limit, hex(src).c_str());
            };
            const std::optional<Bytes> ref = oracle.one_shot(src, limit);
            const Result r = decode(src, limit, bit % 2 ? 0 : kGuard);
            compare("decompress", r, ref);
            const Result streamed = stream_decode(src, 4096);
            if (streamed.status != Status::kWindowTooLarge || !stream_oracle.window_too_large(src))
                compare("StreamReader", streamed, stream_oracle.one_shot(src, kStreamLimit));
            const Bound b = bound_of(src);
            if (r.status == Status::kOk && (b.status != Status::kOk || b.value < r.out.size()))
                fail("output_bound %s %zu for an input that decodes to %zu; input %s", name_of(b.status), b.value,
                     r.out.size(), hex(src).c_str());
        }
        current_case = "bit flips " + s.name;
        if (disagreements > 4) fail("%d disagreements with libzstd in all", disagreements);
    }
    std::printf("mabel zstd: %zu flips refused for an oversize block that libzstd accepts\n", stricter);
}

// ------------------------------------------------------------------------- threads, text

void thread_cases(const std::vector<Sample>& set) {
    current_case = "threads";
    std::vector<std::pair<Bytes, Bytes>> work;
    for (const Sample& s : set) work.emplace_back(s.src, *oracle.one_shot(s.src, s.size));
    for (int i = 0; i < 4; ++i) {
        const Bytes data = i % 2 ? text_bytes(200000, 140 + i) : skewed_bytes(200000, 140 + i, 30);
        work.emplace_back(zcompress(data), data);
    }
    mz::Workspace* mine = &mz::thread_workspace();
    if (mine != &mz::thread_workspace()) fail("thread_workspace moves within a thread");
    constexpr int kThreads = 8;
    mz::Workspace* theirs[kThreads] = {};
    std::atomic<int> ready{0};
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t] {
            theirs[t] = &mz::thread_workspace();
            ready++;
            while (ready < kThreads) std::this_thread::yield();  // all alive, so addresses can't be reused
            for (int round = 0; round < 6; ++round) {
                for (size_t i = 0; i < work.size(); ++i) {
                    const auto& [src, want] = work[(i + t) % work.size()];
                    const Result r = decode(src, want.size());
                    if (!same(r, want)) fail("thread %d: decompress %s on input %zu", t, name_of(r.status), i);
                }
            }
        });
    }
    for (auto& t : threads) t.join();
    std::set<mz::Workspace*> distinct(theirs, theirs + kThreads);
    distinct.insert(mine);
    if (distinct.size() != kThreads + 1) fail("threads share a workspace: %zu distinct of %d", distinct.size(), kThreads + 1);
}

void status_text_cases() {
    current_case = "status_text";
    std::set<std::string> texts;
    for (int i = 0; i < 7; ++i) {
        const char* t = mz::status_text(static_cast<Status>(i));
        if (!t || !*t) {
            fail("status_text(%s) is empty", name_of(static_cast<Status>(i)));
            continue;
        }
        if (t[0] >= 'A' && t[0] <= 'Z') fail("status_text(%s) is not lower-case: %s", name_of(static_cast<Status>(i)), t);
        texts.insert(t);
    }
    if (texts.size() != 7) fail("status_text is not distinct for each status");
}

}  // namespace

int main() {
    __sanitizer_set_death_callback(on_sanitizer_death);
    status_text_cases();
    block_and_literal_cases();
    sequence_cases();
    frame_cases();
    invalid_block_cases();
    short_table_cases();
    sequence_edge_cases();
    huffman_edge_cases();
    libzstd_cases();
    window_cases();
    frame_info_cases();
    const std::vector<Sample> set = damage_set();
    truncation_cases(set);
    bit_flip_cases(set);
    thread_cases(set);
    if (failures) {
        std::fprintf(stderr, "mabel zstd: %d failures\n", failures);
        return 1;
    }
    size_t bytes = 0;
    for (const Sample& sample : set) bytes += sample.src.size();
    std::printf("mabel zstd: all cases passed (%zu one-shot and %zu streamed decodes; damage set %zu inputs, %zu bytes)\n",
                decodes.load(), stream_decodes.load(), set.size(), bytes);
    return 0;
}
