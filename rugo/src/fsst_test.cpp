// rugo/src/fsst_test.cpp — checks for rugo/src/_fsst.hpp (`make fsst-test`).
//
// Always: train + encode + decode round-trips, the stored symbol order fsst-rs validates, and
// determinism. With FSST_ARRAYS=<file> (written by tests/rugo/test_fsst_conformance.py from
// vortex-data files): our encoder, given each fsst-rs array's own table, must reproduce its
// codes byte for byte (§9.12.11 F4). That is what arms compares on codes for foreign files.
//
// Arrays file, repeated: u32 nsym, u32 nrows, u32 ncodes; nsym u64 symbols; nsym u8 lengths;
// ncodes code bytes; nrows u32 string lengths; the strings back to back.
#include "_fsst.hpp"

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

static int failures = 0;
#define CHECK(cond, what)                                   \
  do {                                                      \
    if (!(cond)) {                                          \
      std::printf("FAIL: %s (%s:%d)\n", what, __FILE__, __LINE__); \
      ++failures;                                           \
    }                                                       \
  } while (0)

static std::vector<std::string> corpus(uint32_t seed, size_t n) {
  static const std::string words[] = {"https://", "www.", "example", ".com/", "search?q=", "item", "&id=", "погода",
                                       std::string("\xff\x00", 2)};
  std::vector<std::string> out;
  uint32_t x = seed;
  for (size_t i = 0; i < n; ++i) {
    std::string s;
    x = x * 1664525u + 1013904223u;
    for (uint32_t k = 0; k < (x >> 28); ++k) {
      x = x * 1664525u + 1013904223u;
      if ((x >> 29) == 7) s += static_cast<char>(x >> 8);  // a stray byte: escapes
      else s += words[(x >> 24) % 9];
    }
    out.push_back(s);
  }
  return out;
}

static rugo_fsst::Table train_on(const std::vector<std::string> &rows) {
  uint64_t total = 0;
  for (const std::string &s : rows) total += s.size();
  return rugo_fsst::train(rugo_fsst::sample(rows.size(), total, [&](uint64_t i) {
    return rugo_fsst::Span{reinterpret_cast<const uint8_t *>(rows[i].data()), rows[i].size()};
  }));
}

static void self_checks() {
  for (uint32_t seed : {1u, 2u, 3u}) {
    const std::vector<std::string> rows = corpus(seed, 20000);
    const rugo_fsst::Table t = train_on(rows);
    CHECK(!t.sym.empty() && t.sym.size() <= rugo_fsst::kMaxSymbols, "table size");
    // fsst-rs order: lengths 2..8 ascending, then the 1-byte symbols
    unsigned expected = 2;
    for (uint8_t l : t.len) {
      CHECK(l >= 1 && l <= 8, "symbol length 1..8");
      if (expected == 1) CHECK(l == 1, "only 1-byte symbols after the first");
      else if (l == 1) expected = 1;
      else { CHECK(l >= expected, "lengths ascend"); expected = l; }
    }
    const rugo_fsst::Table again = train_on(rows);
    CHECK(again.sym == t.sym && again.len == t.len, "training is deterministic");
    const rugo_fsst::Encoder enc(t);
    uint64_t raw = 0, coded = 0;
    for (const std::string &s : rows) {
      std::vector<uint8_t> codes, again_codes;
      enc.encode(reinterpret_cast<const uint8_t *>(s.data()), s.size(), codes);
      enc.encode(reinterpret_cast<const uint8_t *>(s.data()), s.size(), again_codes);
      CHECK(codes == again_codes, "encode is deterministic");
      std::vector<uint8_t> back(s.size() + 8);
      const char *why = rugo_fsst::decode(reinterpret_cast<const uint8_t *>(t.sym.data()), t.len.data(), t.sym.size(),
                                          codes.data(), codes.size(), back.data(), s.size());
      CHECK(why == nullptr && std::memcmp(back.data(), s.data(), s.size()) == 0, "round trip");
      raw += s.size();
      coded += codes.size();
    }
    CHECK(coded < raw, "the corpus compresses");
  }
  const rugo_fsst::Table empty;
  const rugo_fsst::Encoder none(empty);
  std::vector<uint8_t> codes;
  none.encode(reinterpret_cast<const uint8_t *>("ab"), 2, codes);
  CHECK((codes == std::vector<uint8_t>{255, 'a', 255, 'b'}), "an empty table escapes every byte");
}

static void conformance(const char *path) {
  FILE *f = std::fopen(path, "rb");
  if (!f) {
    std::printf("FAIL: cannot open %s\n", path);
    ++failures;
    return;
  }
  uint32_t h[3];
  int arrays = 0;
  auto read = [&](void *p, size_t sz, size_t n) {
    if (n && std::fread(p, sz, n, f) != n) {
      std::printf("FAIL: %s is truncated\n", path);
      std::exit(1);
    }
  };
  while (std::fread(h, 4, 3, f) == 3) {
    rugo_fsst::Table t;
    t.sym.resize(h[0]);
    t.len.resize(h[0]);
    read(t.sym.data(), 8, h[0]);
    read(t.len.data(), 1, h[0]);
    std::vector<uint8_t> want(h[2]);
    read(want.data(), 1, h[2]);
    std::vector<uint32_t> lens(h[1]);
    read(lens.data(), 4, h[1]);
    const rugo_fsst::Encoder enc(t);
    std::vector<uint8_t> got, s;
    for (uint32_t r = 0; r < h[1]; ++r) {
      s.resize(lens[r]);
      read(s.data(), 1, lens[r]);
      enc.encode(s.data(), s.size(), got);
    }
    ++arrays;
    // Equal concatenations mean equal rows: each row's codes end where its bytes end.
    if (got != want) {
      std::printf("FAIL: array %d (%u symbols, %u rows): our codes differ from fsst-rs's\n", arrays, h[0], h[1]);
      ++failures;
    }
  }
  std::fclose(f);
  CHECK(arrays > 0, "the arrays file holds at least one array");
  std::printf("conformance: %d fsst-rs arrays checked\n", arrays);
}

int main(int argc, char **argv) {
  self_checks();
  if (argc > 1) conformance(argv[1]);
  if (failures) {
    std::printf("%d FAILED\n", failures);
    return 1;
  }
  std::printf("ALL PASS\n");
  return 0;
}
