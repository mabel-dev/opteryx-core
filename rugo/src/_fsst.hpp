// rugo/src/_fsst.hpp — FSST (Boncz, Neumann, Leis, VLDB 2020), our own (D4): symbol-table training,
// the encoder, the decoder. One encoder serves the Vortex writer's rows and the scan's predicate
// literals (D13), so a compare on codes is a compare on strings only because both use encode().
//
// Format (vortex.fsst / fsst-rs): at most 255 symbols of 1..8 bytes, each stored as a little-endian
// u64 (zero padded) beside a u8 length; per-row code bytes, where 255 escapes the next byte.
#pragma once

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <cstring>
#include <map>
#include <utility>
#include <vector>

namespace rugo_fsst {

static_assert(std::endian::native == std::endian::little, "FSST symbols are little-endian u64 words");

constexpr uint8_t kEscape = 255;
constexpr size_t kMaxSymbols = 255;
constexpr uint64_t kSampleBytes = 16 * 1024;  // the paper's FSST_SAMPLETARGET
constexpr int kGenerations = 5;

struct Span {
  const uint8_t *p;
  uint64_t n;
};

struct Table {
  std::vector<uint64_t> sym;  // little-endian symbol bytes, zero padded
  std::vector<uint8_t> len;   // 1..8
};

inline uint64_t mask_of(unsigned bytes) { return bytes >= 8 ? ~uint64_t{0} : (uint64_t{1} << (8 * bytes)) - 1; }

inline uint64_t load(const uint8_t *p, uint64_t avail) {
  uint64_t w = 0;
  std::memcpy(&w, p, avail < 8 ? avail : 8);
  return w;
}

// Greedy longest match: at each position the longest symbol that is a prefix of the rest (the
// lowest code among equal symbols), else an escape. The output is a function of (table, input).
class Encoder {
 public:
  explicit Encoder(const Table &t) : t_(t), start_(65537, 0) {
    single_.fill(-1);
    std::vector<uint8_t> multi;
    for (size_t c = 0; c < t.sym.size(); ++c) {
      if (t.len[c] == 1) {
        int &s = single_[t.sym[c] & 0xFF];
        if (s < 0) s = static_cast<int>(c);
      } else {
        multi.push_back(static_cast<uint8_t>(c));
      }
    }
    std::sort(multi.begin(), multi.end(), [&](uint8_t a, uint8_t b) {
      const uint32_t ka = t.sym[a] & 0xFFFF, kb = t.sym[b] & 0xFFFF;
      if (ka != kb) return ka < kb;
      if (t.len[a] != t.len[b]) return t.len[a] > t.len[b];
      return a < b;
    });
    for (uint8_t c : multi) ++start_[(t.sym[c] & 0xFFFF) + 1];
    for (size_t k = 1; k < start_.size(); ++k) start_[k] += start_[k - 1];
    codes_ = std::move(multi);
  }

  // The code matching at p (avail > 0 bytes left) and its length; code -1: escape, length 1.
  std::pair<int, unsigned> match(const uint8_t *p, uint64_t avail) const {
    const uint64_t w = load(p, avail);
    if (avail >= 2) {
      const uint32_t key = w & 0xFFFF;
      for (uint32_t k = start_[key]; k < start_[key + 1]; ++k) {
        const uint8_t c = codes_[k];
        const unsigned L = t_.len[c];
        if (L <= avail && ((w ^ t_.sym[c]) & mask_of(L)) == 0) return {c, L};
      }
    }
    return {single_[p[0]], 1};
  }

  void encode(const uint8_t *s, uint64_t n, std::vector<uint8_t> &out) const {
    for (uint64_t pos = 0; pos < n;) {
      const auto [c, L] = match(s + pos, n - pos);
      if (c < 0) {
        out.push_back(kEscape);
        out.push_back(s[pos]);
      } else {
        out.push_back(static_cast<uint8_t>(c));
      }
      pos += L;
    }
  }

 private:
  const Table &t_;
  std::array<int, 256> single_;
  std::vector<uint32_t> start_;  // CSR over the first two bytes of every multi-byte symbol
  std::vector<uint8_t> codes_;   // per bucket: longest first, then lowest code
};

// Evenly spaced rows totalling about kSampleBytes (every row when the input is smaller). No seed:
// the same input always gives the same sample, so the writer stays byte-deterministic.
template <typename At>
inline std::vector<Span> sample(uint64_t rows, uint64_t total_bytes, At at) {
  std::vector<Span> out;
  if (rows == 0) return out;
  const uint64_t take = total_bytes <= kSampleBytes ? rows : std::max<uint64_t>(1, rows * kSampleBytes / total_bytes);
  for (uint64_t k = 0; k < take; ++k) {
    const Span s = at(k * rows / take);
    if (s.n) out.push_back(s);
  }
  return out;
}

// The paper's training: kGenerations rounds of encoding the sample with the current table,
// counting each symbol (single bytes, escaped or not, counted too) and each adjacent pair, then
// keeping the 255 candidates of highest gain (count × length; single bytes × 8, as libfsst
// promotes them). The last round adds no pairs. Ties break on length, then symbol bytes.
inline Table train(const std::vector<Span> &spans) {
  Table t;
  constexpr uint32_t kIds = 512;  // 0..254 symbols, 256 + b: the single byte b
  std::vector<uint64_t> c1(kIds), c2(size_t{kIds} * kIds);
  for (int gen = 0; gen < kGenerations; ++gen) {
    const Encoder enc(t);
    std::fill(c1.begin(), c1.end(), 0);
    std::fill(c2.begin(), c2.end(), 0);
    for (const Span &s : spans) {
      int prev = -1;
      for (uint64_t pos = 0; pos < s.n;) {
        const auto [c, L] = enc.match(s.p + pos, s.n - pos);
        const uint32_t id = c < 0 ? 256u + s.p[pos] : static_cast<uint32_t>(c);
        ++c1[id];
        if (L > 1) ++c1[256u + s.p[pos]];
        if (prev >= 0) ++c2[size_t(prev) * kIds + id];
        prev = static_cast<int>(id);
        pos += L;
      }
    }
    auto sym_of = [&](uint32_t id) -> std::pair<uint64_t, unsigned> {
      return id < 256 ? std::pair<uint64_t, unsigned>{t.sym[id], t.len[id]} : std::pair<uint64_t, unsigned>{id - 256, 1};
    };
    std::map<std::pair<unsigned, uint64_t>, uint64_t> gain;  // (length, bytes) -> gain
    for (uint32_t a = 0; a < kIds; ++a) {
      if (!c1[a]) continue;
      const auto [wa, la] = sym_of(a);
      gain[{la, wa}] += c1[a] * la * (la == 1 ? 8 : 1);
      if (gen == kGenerations - 1 || la == 8) continue;
      for (uint32_t b = 0; b < kIds; ++b) {
        const uint64_t n2 = c2[size_t(a) * kIds + b];
        if (!n2) continue;
        const auto [wb, lb] = sym_of(b);
        const unsigned l = std::min(8u, la + lb);
        gain[{l, (wa | (wb << (8 * la))) & mask_of(l)}] += n2 * l;
      }
    }
    std::vector<std::pair<uint64_t, std::pair<unsigned, uint64_t>>> ranked;
    ranked.reserve(gain.size());
    for (const auto &[k, g] : gain) ranked.push_back({g, k});
    const size_t keep = std::min(kMaxSymbols, ranked.size());
    std::partial_sort(ranked.begin(), ranked.begin() + keep, ranked.end(), [](const auto &x, const auto &y) {
      if (x.first != y.first) return x.first > y.first;
      if (x.second.first != y.second.first) return x.second.first > y.second.first;
      return x.second.second < y.second.second;
    });
    // The stored order fsst-rs validates: lengths 2, 3 .. 8 ascending, then every 1-byte symbol.
    std::sort(ranked.begin(), ranked.begin() + keep, [](const auto &x, const auto &y) {
      const unsigned lx = x.second.first == 1 ? 9 : x.second.first, ly = y.second.first == 1 ? 9 : y.second.first;
      return lx != ly ? lx < ly : x.second.second < y.second.second;
    });
    t.sym.clear();
    t.len.clear();
    for (size_t i = 0; i < keep; ++i) {
      t.len.push_back(static_cast<uint8_t>(ranked[i].second.first));
      t.sym.push_back(ranked[i].second.second);
    }
  }
  return t;
}

// Decodes ncodes code bytes into dst, which has room for total + 8 bytes (each symbol is one
// fixed 8-byte copy). Returns nullptr, or why the codes do not decode to exactly total bytes.
inline const char *decode(const uint8_t *sym, const uint8_t *sym_len, size_t nsym, const uint8_t *code,
                          uint64_t ncodes, uint8_t *dst, uint64_t total) {
  uint64_t w = 0;
  for (uint64_t k = 0; k < ncodes; ++k) {
    const uint8_t cd = code[k];
    if (cd == kEscape) {
      if (++k >= ncodes || w + 1 > total) return "a vortex.fsst escape runs past its codes or stored lengths";
      dst[w++] = code[k];
    } else {
      if (cd >= nsym) return "a vortex.fsst code is outside its symbol table";
      if (w + sym_len[cd] > total) return "vortex.fsst codes decode to more bytes than its stored lengths";
      std::memcpy(dst + w, sym + 8 * cd, 8);
      w += sym_len[cd];
    }
  }
  if (w != total) return "vortex.fsst codes decode to fewer bytes than its stored lengths";
  return nullptr;
}

}  // namespace rugo_fsst
