#pragma once
// rugo/src/vortex/_vortex_writer.hpp — the rugo Vortex writer (docs/VORTEX_FORMAT_PROPOSAL.md §6
// as revised by §9.12, rulings D12/D13).
//
// Pure C++ over plain logical-order buffers: vortex_writer.pxi is the only place draken is
// touched, as with the parquet writer. Writes the core2025.10.0 edition floor:
//
//   struct ─ per column: vortex.stats (8 192-row zones) ─┬─ flat            (one chunk)
//                                                        │  chunked ─ flat… (one per 65 536 rows, W5)
//                                                        └─ flat            (the zone table)
//
// Segments: data column-major inside blocks of 4 chunks (W6), then every zone table, together,
// immediately before the dtype / layout / statistics / footer flatbuffers and the postscript (W4).
// Statistics: field_stats per column (W1, W2), per-chunk ArrayStats on each chunk's root (W8).

#include "fastlanes.hpp"         // kFlOrder: the transposed FastLanes row order the packer inverts
#include "../_column_names.hpp"  // shared duplicate-name refusal
#include "../_alp_encode.hpp"     // shared ALP parameter search and per-value test (with the Parquet writer)
#include "../_fsst.hpp"           // shared FSST encoder (with the scan's compares on codes, D13)

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <functional>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <vector>

#ifndef RUGO_PARQUET_CREATED_BY
#error "RUGO_PARQUET_CREATED_BY (the build's writer identity, build_common.py) must be defined"
#endif

namespace rugo::vortex::writer {

constexpr uint64_t kChunkRows = 65536;  // W5: one chunk = one scan unit
constexpr uint64_t kZoneRows = 8192;    // W3: the only zone grid every reader expects
constexpr uint64_t kBlockChunks = 4;    // W6: column-major inside blocks of 262 144 rows
constexpr size_t kBoundBytes = 64;      // W3: string bounds cut to 64 bytes, flagged truncated

using Bytes = std::vector<uint8_t>;

[[noreturn]] inline void fail(const std::string &m) { throw std::invalid_argument("write_vortex: " + m); }

// ---------------------------------------------------------------------------------------------
// FlatBuffers, written front to back. A uoffset is unsigned, so every referenced object is
// written after the field that points at it: a table writes its vtable, then itself with
// placeholder offsets, then each child, patching the placeholders. Alignment is relative to the
// buffer start, and every buffer is placed at an 8-aligned file offset.
// ---------------------------------------------------------------------------------------------
class Fb {
 public:
  Bytes b;
  size_t align(size_t a, size_t extra = 0) {
    while ((b.size() + extra) % a) b.push_back(0);
    return b.size();
  }
  template <class T>
  size_t put(T v) {
    const size_t at = b.size();
    b.resize(at + sizeof(T));
    std::memcpy(b.data() + at, &v, sizeof(T));
    return at;
  }
  void append(const void *p, size_t n) {
    const auto *s = static_cast<const uint8_t *>(p);
    b.insert(b.end(), s, s + n);
  }
  void link(size_t field, size_t target) {
    const uint32_t d = static_cast<uint32_t>(target - field);
    std::memcpy(b.data() + field, &d, 4);
  }
};

using Obj = std::function<size_t(Fb &)>;

struct Field {
  uint16_t slot;
  uint8_t size;     // 1, 2, 4 or 8; an offset field is 4
  uint64_t value;   // scalar fields
  Obj child;        // offset fields
};
inline Field f_u8(uint16_t s, uint8_t v) { return {s, 1, v, nullptr}; }
inline Field f_u16(uint16_t s, uint16_t v) { return {s, 2, v, nullptr}; }
inline Field f_u32(uint16_t s, uint32_t v) { return {s, 4, v, nullptr}; }
inline Field f_u64(uint16_t s, uint64_t v) { return {s, 8, v, nullptr}; }
inline Field f_obj(uint16_t s, Obj o) { return {s, 4, 0, std::move(o)}; }

inline size_t fb_table(Fb &fb, std::vector<Field> fields) {
  // Widest first, so every field lands aligned to its own size.
  std::stable_sort(fields.begin(), fields.end(),
                   [](const Field &a, const Field &b) { return a.size > b.size; });
  uint16_t nslots = 0;
  for (const Field &f : fields) nslots = std::max<uint16_t>(nslots, f.slot + 1);
  std::vector<uint16_t> at(nslots, 0);
  uint16_t pos = 4;
  for (const Field &f : fields) {
    at[f.slot] = pos;
    pos = static_cast<uint16_t>(pos + f.size);
  }
  const size_t vt = fb.align(2);
  fb.put<uint16_t>(static_cast<uint16_t>(4 + 2 * nslots));
  fb.put<uint16_t>(pos);
  for (uint16_t s = 0; s < nslots; ++s) fb.put<uint16_t>(at[s]);
  const size_t t = (!fields.empty() && fields[0].size == 8) ? fb.align(8, 4) : fb.align(4);
  fb.put<int32_t>(static_cast<int32_t>(t - vt));
  std::vector<std::pair<size_t, const Obj *>> links;
  for (const Field &f : fields) {
    switch (f.size) {
      case 1: fb.put<uint8_t>(static_cast<uint8_t>(f.value)); break;
      case 2: fb.put<uint16_t>(static_cast<uint16_t>(f.value)); break;
      case 8: fb.put<uint64_t>(f.value); break;
      default:
        if (f.child) links.emplace_back(fb.put<uint32_t>(0), &f.child);
        else fb.put<uint32_t>(static_cast<uint32_t>(f.value));
    }
  }
  for (auto &[field, obj] : links) {
    const size_t target = (*obj)(fb);
    fb.link(field, target);
  }
  return t;
}

// A vector of `count` scalars or structs, each `elem` bytes, aligned to `elem_align`.
inline size_t fb_vec(Fb &fb, const void *p, size_t count, size_t elem, size_t elem_align) {
  const size_t at = fb.align(std::max<size_t>(4, elem_align), 4);
  fb.put<uint32_t>(static_cast<uint32_t>(count));
  fb.append(p, count * elem);
  return at;
}
inline size_t fb_bytes(Fb &fb, const Bytes &v) { return fb_vec(fb, v.data(), v.size(), 1, 1); }

inline size_t fb_string(Fb &fb, const std::string &s) {
  const size_t at = fb.align(4);
  fb.put<uint32_t>(static_cast<uint32_t>(s.size()));
  fb.append(s.data(), s.size());
  fb.b.push_back(0);
  return at;
}

inline size_t fb_objs(Fb &fb, const std::vector<Obj> &objs) {
  const size_t at = fb.align(4);
  fb.put<uint32_t>(static_cast<uint32_t>(objs.size()));
  std::vector<size_t> slots;
  for (size_t i = 0; i < objs.size(); ++i) slots.push_back(fb.put<uint32_t>(0));
  for (size_t i = 0; i < objs.size(); ++i) fb.link(slots[i], objs[i](fb));
  return at;
}

inline Bytes fb_finish(const Obj &root) {
  Fb fb;
  fb.put<uint32_t>(0);
  fb.link(0, root(fb));
  fb.align(8);
  return std::move(fb.b);
}

// ---------------------------------------------------------------------------------------------
// Protobuf: ScalarValue (array/layout stats, constants, FoR references) and encoding metadata.
// ---------------------------------------------------------------------------------------------
inline void pb_varint(Bytes &o, uint64_t v) {
  while (v >= 0x80) {
    o.push_back(static_cast<uint8_t>(v) | 0x80);
    v >>= 7;
  }
  o.push_back(static_cast<uint8_t>(v));
}
inline void pb_uint_field(Bytes &o, uint32_t field, uint64_t v) {  // proto3: omitted at 0
  if (v == 0) return;
  pb_varint(o, uint64_t(field) << 3);
  pb_varint(o, v);
}
inline Bytes sv_null() { return {0x08, 0x00}; }
inline Bytes sv_bool(bool v) { return {0x10, static_cast<uint8_t>(v)}; }
inline Bytes sv_i64(int64_t v) {
  Bytes o{0x18};
  pb_varint(o, (static_cast<uint64_t>(v) << 1) ^ static_cast<uint64_t>(v >> 63));
  return o;
}
inline Bytes sv_u64(uint64_t v) {
  Bytes o{0x20};
  pb_varint(o, v);
  return o;
}
inline Bytes sv_f32(float v) {
  Bytes o{0x2d, 0, 0, 0, 0};
  std::memcpy(o.data() + 1, &v, 4);
  return o;
}
inline Bytes sv_f64(double v) {
  Bytes o{0x31, 0, 0, 0, 0, 0, 0, 0, 0};
  std::memcpy(o.data() + 1, &v, 8);
  return o;
}
inline Bytes sv_str(bool utf8, const std::string &s) {
  Bytes o{static_cast<uint8_t>(utf8 ? 0x3a : 0x42)};
  pb_varint(o, s.size());
  o.insert(o.end(), s.begin(), s.end());
  return o;
}

// ---------------------------------------------------------------------------------------------
// FastLanes bit-packing: the inverse of fastlanes::unpack_block. Block b of 1024 values becomes
// 128 * width bytes at out + b * 128 * width (out zeroed by the caller).
// ---------------------------------------------------------------------------------------------
template <typename T>
inline void fl_pack(const T *in, size_t n, unsigned width, uint8_t *out) {
  constexpr unsigned kBits = sizeof(T) * 8;
  constexpr unsigned kLanes = 1024 / kBits;
  T block[1024];
  for (size_t b = 0; b * 1024 < n; ++b) {
    const size_t count = std::min<size_t>(1024, n - b * 1024);
    std::memcpy(block, in + b * 1024, count * sizeof(T));
    std::memset(block + count, 0, (1024 - count) * sizeof(T));
    T words[1024];  // at most kBits rows of kLanes words
    std::memset(words, 0, sizeof(words));
    for (unsigned r = 0; r < kBits; ++r) {
      const unsigned start = r * width, word = start / kBits, shift = start % kBits;
      const T *row = block + fastlanes::kFlOrder[r / 8] * 16 + (r % 8) * 128;
      for (unsigned l = 0; l < kLanes; ++l) {
        const T v = row[l];
        words[kLanes * word + l] |= static_cast<T>(v << shift);
        if (shift + width > kBits) words[kLanes * (word + 1) + l] |= static_cast<T>(v >> (kBits - shift));
      }
    }
    std::memcpy(out + b * 128 * width, words, 128 * width);
  }
}

// ---------------------------------------------------------------------------------------------
// The input: one column, in logical row order.
// ---------------------------------------------------------------------------------------------
enum class Kind : uint8_t { I8, I16, I32, I64, U8, U16, U32, U64, F32, F64, Bool, Utf8, Binary, Date, Timestamp, Decimal };

struct Str {
  const uint8_t *ptr;
  uint32_t len;
};

struct ColumnIn {
  std::string name;
  Kind kind;
  const void *values = nullptr;     // fixed width; Bool: one byte (0/1) per row
  const Str *strs = nullptr;        // Utf8 / Binary
  const uint8_t *validity = nullptr;  // one LSB-first bit per row; nullptr: no nulls
  uint8_t time_unit = 1;            // Timestamp: Vortex TimeUnit byte (0 ns, 1 µs, 2 ms, 3 s)
  uint8_t precision = 0, scale = 0;  // Decimal: values are int64 when precision <= 18, else __int128
};

inline bool row_valid(const uint8_t *validity, uint64_t r) {
  return validity == nullptr || ((validity[r >> 3] >> (r & 7)) & 1);
}

// PType ids (dtype.fbs).
enum PType : uint8_t { P_U8, P_U16, P_U32, P_U64, P_I8, P_I16, P_I32, P_I64, P_F16, P_F32, P_F64 };

// ---------------------------------------------------------------------------------------------
// Statistics, arrays, layouts, dtypes: the in-memory trees the flatbuffers are written from.
// ---------------------------------------------------------------------------------------------
struct Stats {
  std::optional<Bytes> min, max, sum;
  bool min_exact = true, max_exact = true;
  std::optional<bool> sorted, strict_sorted;
  std::optional<uint64_t> null_count, nan_count;
};

struct Buf {
  Bytes bytes;
  uint8_t align_exp;
};

struct Node {
  std::string enc;
  Bytes meta;
  std::vector<Buf> bufs;
  std::vector<Node> kids;
  std::optional<Stats> stats;
};

struct LNode {
  std::string enc;
  uint64_t rows;
  Bytes meta;
  std::vector<LNode> kids;
  std::vector<uint32_t> segs;
};

struct DType {
  uint8_t type;  // union id: Bool 2, Primitive 3, Utf8 5, Binary 6, Struct_ 7, Extension 9
  uint8_t ptype = 0;
  bool nullable = true;
  std::string ext_id;
  Bytes ext_meta;
  std::vector<std::string> names;
  std::vector<DType> kids;  // Struct_ fields, or the Extension's storage
  uint8_t precision = 0, scale = 0;  // Decimal 4
};

inline DType dt_prim(uint8_t p, bool nullable) { return DType{3, p, nullable, {}, {}, {}, {}}; }
inline DType dt_bool(bool nullable) { return DType{2, 0, nullable, {}, {}, {}, {}}; }

class Specs {  // encoding ids, interned in first-use order (footer array_specs / layout_specs)
 public:
  std::vector<std::string> ids;
  uint16_t intern(const std::string &id) {
    for (size_t i = 0; i < ids.size(); ++i)
      if (ids[i] == id) return static_cast<uint16_t>(i);
    ids.push_back(id);
    return static_cast<uint16_t>(ids.size() - 1);
  }
};

inline size_t fb_stats(Fb &fb, const Stats &s) {
  std::vector<Field> f;
  if (s.min) {
    f.push_back(f_obj(0, [&](Fb &b) { return fb_bytes(b, *s.min); }));
    f.push_back(f_u8(1, s.min_exact ? 1 : 0));
  }
  if (s.max) {
    f.push_back(f_obj(2, [&](Fb &b) { return fb_bytes(b, *s.max); }));
    f.push_back(f_u8(3, s.max_exact ? 1 : 0));
  }
  if (s.sum) f.push_back(f_obj(4, [&](Fb &b) { return fb_bytes(b, *s.sum); }));
  if (s.sorted) f.push_back(f_u8(5, *s.sorted));
  if (s.strict_sorted) f.push_back(f_u8(6, *s.strict_sorted));
  if (s.null_count) f.push_back(f_u64(8, *s.null_count));
  if (s.nan_count) f.push_back(f_u64(10, *s.nan_count));
  return fb_table(fb, std::move(f));
}

inline size_t fb_dtype(Fb &fb, const DType &d) {
  Obj inner;
  switch (d.type) {
    case 2: case 5: case 6:
      inner = [&](Fb &b) { return fb_table(b, {f_u8(0, d.nullable)}); };
      break;
    case 3:
      inner = [&](Fb &b) { return fb_table(b, {f_u8(0, d.ptype), f_u8(1, d.nullable)}); };
      break;
    case 4:
      inner = [&](Fb &b) { return fb_table(b, {f_u8(0, d.precision), f_u8(1, d.scale), f_u8(2, d.nullable)}); };
      break;
    case 7:
      inner = [&](Fb &b) {
        return fb_table(b, {
            f_obj(0, [&](Fb &c) {
              std::vector<Obj> names;
              for (const std::string &n : d.names) names.push_back([&](Fb &e) { return fb_string(e, n); });
              return fb_objs(c, names);
            }),
            f_obj(1, [&](Fb &c) {
              std::vector<Obj> kids;
              for (const DType &k : d.kids) kids.push_back([&](Fb &e) { return fb_dtype(e, k); });
              return fb_objs(c, kids);
            }),
            f_u8(2, d.nullable)});
      };
      break;
    case 9:
      inner = [&](Fb &b) {
        return fb_table(b, {f_obj(0, [&](Fb &c) { return fb_string(c, d.ext_id); }),
                            f_obj(1, [&](Fb &c) { return fb_dtype(c, d.kids[0]); }),
                            f_obj(2, [&](Fb &c) { return fb_bytes(c, d.ext_meta); })});
      };
      break;
    default:
      fail("internal: no dtype writer for union id " + std::to_string(d.type));
  }
  return fb_table(fb, {f_u8(0, d.type), f_obj(1, inner)});
}

inline size_t fb_layout(Fb &fb, const LNode &l, Specs &layouts) {
  std::vector<Field> f{f_u16(0, layouts.intern(l.enc)), f_u64(1, l.rows)};
  if (!l.meta.empty()) f.push_back(f_obj(2, [&](Fb &b) { return fb_bytes(b, l.meta); }));
  if (!l.kids.empty())
    f.push_back(f_obj(3, [&](Fb &b) {
      std::vector<Obj> kids;
      for (const LNode &k : l.kids) kids.push_back([&](Fb &e) { return fb_layout(e, k, layouts); });
      return fb_objs(b, kids);
    }));
  if (!l.segs.empty())
    f.push_back(f_obj(4, [&](Fb &b) { return fb_vec(b, l.segs.data(), l.segs.size(), 4, 4); }));
  return fb_table(fb, std::move(f));
}

// Buffer indices are pre-order: a node's own buffers, then each child's subtree in turn.
inline size_t fb_array_node(Fb &fb, const Node &n, uint16_t &next_buf, Specs &arrays) {
  const uint16_t enc = arrays.intern(n.enc);
  std::vector<uint16_t> bufs;
  for (size_t i = 0; i < n.bufs.size(); ++i) bufs.push_back(next_buf++);
  std::vector<Field> f{f_u16(0, enc)};
  if (!n.meta.empty()) f.push_back(f_obj(1, [&](Fb &b) { return fb_bytes(b, n.meta); }));
  if (!n.kids.empty())
    f.push_back(f_obj(2, [&](Fb &b) {
      std::vector<Obj> kids;
      for (const Node &k : n.kids) kids.push_back([&](Fb &e) { return fb_array_node(e, k, next_buf, arrays); });
      return fb_objs(b, kids);
    }));
  if (!bufs.empty())
    f.push_back(f_obj(3, [&, bufs](Fb &b) { return fb_vec(b, bufs.data(), bufs.size(), 2, 2); }));
  if (n.stats) f.push_back(f_obj(4, [&](Fb &b) { return fb_stats(b, *n.stats); }));
  return fb_table(fb, std::move(f));
}

inline void collect_bufs(const Node &n, std::vector<const Buf *> &out) {
  for (const Buf &b : n.bufs) out.push_back(&b);
  for (const Node &k : n.kids) collect_bufs(k, out);
}

// A flat segment: each buffer after its padding, the Array flatbuffer (8-aligned), its u32
// length. The segment's alignment is its widest buffer's (at least the flatbuffer's 8).
inline Bytes flat_segment(const Node &root, Specs &arrays, uint8_t &align_exp) {
  std::vector<const Buf *> bufs;
  collect_bufs(root, bufs);
  align_exp = 3;
  for (const Buf *b : bufs) align_exp = std::max(align_exp, b->align_exp);
  Bytes seg;
  struct Desc { uint16_t padding; uint8_t align_exp, compression; uint32_t length; };
  static_assert(sizeof(Desc) == 8, "fb Buffer struct is 8 bytes");
  std::vector<Desc> descs;
  for (const Buf *b : bufs) {
    const size_t a = size_t(1) << b->align_exp;
    const size_t pad = (a - seg.size() % a) % a;
    if (b->bytes.size() > UINT32_MAX)
      fail("an array buffer exceeds 4 GiB (the format's u32 buffer length)");
    seg.resize(seg.size() + pad, 0);
    descs.push_back(Desc{static_cast<uint16_t>(pad), b->align_exp, 0, static_cast<uint32_t>(b->bytes.size())});
    seg.insert(seg.end(), b->bytes.begin(), b->bytes.end());
  }
  seg.resize((seg.size() + 7) / 8 * 8, 0);
  uint16_t next_buf = 0;
  const Bytes fb = fb_finish([&](Fb &b) {
    return fb_table(b, {f_obj(0, [&](Fb &c) { return fb_array_node(c, root, next_buf, arrays); }),
                        f_obj(1, [&](Fb &c) { return fb_vec(c, descs.data(), descs.size(), 8, 4); })});
  });
  seg.insert(seg.end(), fb.begin(), fb.end());
  const uint32_t len = static_cast<uint32_t>(fb.size());
  seg.insert(seg.end(), reinterpret_cast<const uint8_t *>(&len), reinterpret_cast<const uint8_t *>(&len) + 4);
  return seg;
}

// ---------------------------------------------------------------------------------------------
// String bounds (W3): at most 64 bytes; a cut min is a prefix, a cut max the next value above it.
// ---------------------------------------------------------------------------------------------
inline std::string lower_bound(const uint8_t *p, size_t n, bool utf8, bool &truncated) {
  truncated = n > kBoundBytes;
  if (!truncated) return std::string(reinterpret_cast<const char *>(p), n);
  size_t cut = kBoundBytes;
  while (utf8 && cut > 0 && (p[cut] & 0xC0) == 0x80) --cut;  // a UTF-8 char boundary
  return std::string(reinterpret_cast<const char *>(p), cut);
}

inline void utf8_append(std::string &s, uint32_t c) {
  if (c < 0x80) {
    s.push_back(static_cast<char>(c));
  } else if (c < 0x800) {
    s.push_back(static_cast<char>(0xC0 | (c >> 6)));
    s.push_back(static_cast<char>(0x80 | (c & 0x3F)));
  } else if (c < 0x10000) {
    s.push_back(static_cast<char>(0xE0 | (c >> 12)));
    s.push_back(static_cast<char>(0x80 | ((c >> 6) & 0x3F)));
    s.push_back(static_cast<char>(0x80 | (c & 0x3F)));
  } else {
    s.push_back(static_cast<char>(0xF0 | (c >> 18)));
    s.push_back(static_cast<char>(0x80 | ((c >> 12) & 0x3F)));
    s.push_back(static_cast<char>(0x80 | ((c >> 6) & 0x3F)));
    s.push_back(static_cast<char>(0x80 | (c & 0x3F)));
  }
}

// nullopt: no bound fits in 64 bytes (every byte 0xFF, or every char U+10FFFF).
inline std::optional<std::string> upper_bound(const uint8_t *p, size_t n, bool utf8, bool &truncated) {
  truncated = n > kBoundBytes;
  if (!truncated) return std::string(reinterpret_cast<const char *>(p), n);
  if (!utf8) {
    std::string s(reinterpret_cast<const char *>(p), kBoundBytes);
    for (size_t i = s.size(); i-- > 0;) {
      const uint8_t inc = static_cast<uint8_t>(static_cast<uint8_t>(s[i]) + 1);
      s[i] = static_cast<char>(inc);
      if (inc != 0) {
        s.resize(i + 1);
        return s;
      }
    }
    return std::nullopt;
  }
  std::string s(reinterpret_cast<const char *>(p), lower_bound(p, n, true, truncated).size());
  while (!s.empty()) {  // raise the last char; drop it when it cannot be raised
    size_t start = s.size() - 1;
    while (start > 0 && (static_cast<uint8_t>(s[start]) & 0xC0) == 0x80) --start;
    const auto *c = reinterpret_cast<const uint8_t *>(s.data()) + start;
    const size_t len = s.size() - start;
    uint32_t cp = len == 1 ? c[0] : len == 2 ? ((c[0] & 0x1F) << 6) | (c[1] & 0x3F)
                 : len == 3 ? ((c[0] & 0x0F) << 12) | ((c[1] & 0x3F) << 6) | (c[2] & 0x3F)
                            : ((c[0] & 0x07) << 18) | ((c[1] & 0x3F) << 12) | ((c[2] & 0x3F) << 6) | (c[3] & 0x3F);
    s.resize(start);
    if (cp == 0x10FFFF) continue;
    cp = cp == 0xD7FF ? 0xE000 : cp + 1;  // skip the surrogates
    utf8_append(s, cp);
    return s;
  }
  return std::nullopt;
}

// ---------------------------------------------------------------------------------------------
// Chunk encoders. Each returns the root of one flat segment, with its ArrayStats (W8).
// ---------------------------------------------------------------------------------------------
inline Bytes bits_of(const uint8_t *validity, uint64_t row0, uint64_t n) {  // row0 % 8 == 0
  Bytes o((n + 7) / 8, 0);
  std::memcpy(o.data(), validity + row0 / 8, o.size());
  if (n % 8) o.back() &= static_cast<uint8_t>((1u << (n % 8)) - 1);
  return o;
}

inline Node validity_node(const uint8_t *validity, uint64_t row0, uint64_t n) {
  return Node{"vortex.bool", {}, {Buf{bits_of(validity, row0, n), 0}}, {}, std::nullopt};
}

inline Node constant_node(Bytes scalar, std::optional<Stats> st = std::nullopt) {
  return Node{"vortex.constant", {}, {Buf{std::move(scalar), 0}}, {}, std::move(st)};
}

template <typename T>
inline Bytes scalar_of(T v) {
  if constexpr (std::is_same_v<T, float>) return sv_f32(v);
  else if constexpr (std::is_same_v<T, double>) return sv_f64(v);
  else if constexpr (std::is_signed_v<T>) return sv_i64(static_cast<int64_t>(v));
  else return sv_u64(static_cast<uint64_t>(v));
}

template <typename T>
constexpr uint8_t align_exp_of() {
  return sizeof(T) == 1 ? 0 : sizeof(T) == 2 ? 1 : sizeof(T) == 4 ? 2 : 3;
}

template <typename T>
inline Bytes raw_bytes(const T *v, uint64_t n) {
  Bytes o(n * sizeof(T));
  if (n) std::memcpy(o.data(), v, o.size());
  return o;
}

// Integers (and the i32 / i64 storage of DATE32 / TIMESTAMP64): constant, FoR over bitpacked,
// bitpacked alone (min 0), or primitive when the range needs every bit.
template <typename T>
inline Node int_chunk(const T *v, const uint8_t *validity, uint64_t row0, uint64_t n) {
  using U = std::make_unsigned_t<T>;
  uint64_t nulls = 0;
  bool any = false, sorted = true, strict = true;
  T lo{}, hi{}, prev{};
  for (uint64_t i = 0; i < n; ++i) {
    if (!row_valid(validity, row0 + i)) {
      ++nulls;
      continue;
    }
    const T x = v[row0 + i];
    if (!any) {
      lo = hi = x;
      any = true;
    } else {
      sorted &= prev <= x;
      strict &= prev < x;
      lo = std::min(lo, x);
      hi = std::max(hi, x);
    }
    prev = x;
  }
  Stats st;
  st.null_count = nulls;
  if (!any) return constant_node(sv_null(), st);
  st.min = scalar_of(lo);
  st.max = scalar_of(hi);
  if (nulls == 0) {  // order is only claimed over a chunk without nulls
    st.sorted = sorted;
    st.strict_sorted = strict;
  }
  if (nulls == 0 && lo == hi) return constant_node(scalar_of(lo), st);

  const bool masked = nulls != 0;
  const U range = static_cast<U>(static_cast<U>(hi) - static_cast<U>(lo));
  const unsigned width = range == 0 ? 0u : 64u - static_cast<unsigned>(__builtin_clzll(static_cast<uint64_t>(range)));
  if (width == sizeof(T) * 8) {
    Node prim{"vortex.primitive", {}, {Buf{raw_bytes(v + row0, n), align_exp_of<T>()}}, {}, st};
    if (masked) prim.kids.push_back(validity_node(validity, row0, n));
    return prim;
  }
  std::vector<U> enc(n);
  for (uint64_t i = 0; i < n; ++i)  // a null row packs as 0
    enc[i] = row_valid(validity, row0 + i) ? static_cast<U>(static_cast<U>(v[row0 + i]) - static_cast<U>(lo)) : U(0);
  Bytes packed(((n + 1023) / 1024) * 128 * width, 0);
  if (width) fl_pack<U>(enc.data(), n, width, packed.data());
  Bytes meta;
  pb_uint_field(meta, 1, width);  // BitPackedMetadata{bit_width, offset = 0, no patches}
  Node bp{"fastlanes.bitpacked", std::move(meta), {Buf{std::move(packed), align_exp_of<T>()}}, {}, std::nullopt};
  if (masked) bp.kids.push_back(validity_node(validity, row0, n));
  if (lo == T(0)) {
    bp.stats = st;
    return bp;
  }
  return Node{"fastlanes.for", scalar_of(lo), {}, {std::move(bp)}, st};
}

// The IEEE total order Vortex compares floats by (-0.0 below +0.0); NaN is counted, not ordered.
template <typename F>
inline auto total_key(F f) {
  using K = std::conditional_t<sizeof(F) == 4, uint32_t, uint64_t>;
  K b;
  std::memcpy(&b, &f, sizeof(F));
  constexpr K sign = K(1) << (sizeof(K) * 8 - 1);
  return (b & sign) ? K(~b) : K(b | sign);
}

template <typename F>
struct FloatSummary {
  uint64_t nulls = 0, nans = 0;
  bool any = false;
  F lo{}, hi{};
};

template <typename F>
inline FloatSummary<F> float_summary(const F *v, const uint8_t *validity, uint64_t row0, uint64_t n) {
  FloatSummary<F> s;
  for (uint64_t i = 0; i < n; ++i) {
    if (!row_valid(validity, row0 + i)) {
      ++s.nulls;
      continue;
    }
    const F x = v[row0 + i];
    if (x != x) {
      ++s.nans;
      continue;
    }
    if (!s.any) {
      s.lo = s.hi = x;
      s.any = true;
    } else {
      if (total_key(x) < total_key(s.lo)) s.lo = x;
      if (total_key(x) > total_key(s.hi)) s.hi = x;
    }
  }
  return s;
}

template <typename F>
inline Node float_chunk(const F *v, const uint8_t *validity, uint64_t row0, uint64_t n) {
  const FloatSummary<F> s = float_summary(v, validity, row0, n);
  Stats st;
  st.null_count = s.nulls;
  st.nan_count = s.nans;
  if (s.any) {
    st.min = scalar_of(s.lo);
    st.max = scalar_of(s.hi);
  }
  if (s.nulls == n) return constant_node(sv_null(), st);
  if (s.nulls == 0 && n > 0) {
    bool same = true;
    for (uint64_t i = 1; i < n && same; ++i) same = std::memcmp(&v[row0 + i], &v[row0], sizeof(F)) == 0;
    if (same) return constant_node(scalar_of(v[row0]), st);
  }
  Node prim{"vortex.primitive", {}, {Buf{raw_bytes(v + row0, n), align_exp_of<F>()}}, {}, st};
  if (s.nulls) prim.kids.push_back(validity_node(validity, row0, n));
  return prim;
}

inline Node bool_chunk(const uint8_t *v, const uint8_t *validity, uint64_t row0, uint64_t n) {
  uint64_t nulls = 0, trues = 0;
  for (uint64_t i = 0; i < n; ++i) {
    if (!row_valid(validity, row0 + i)) ++nulls;
    else trues += v[row0 + i] != 0;
  }
  Stats st;
  st.null_count = nulls;
  if (nulls == n) return constant_node(sv_null(), st);
  st.min = sv_bool(trues == n - nulls);
  st.max = sv_bool(trues != 0);
  if (nulls == 0 && (trues == 0 || trues == n)) return constant_node(sv_bool(trues != 0), st);
  Bytes bits((n + 7) / 8, 0);
  for (uint64_t i = 0; i < n; ++i)
    if (v[row0 + i] && row_valid(validity, row0 + i)) bits[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
  Node b{"vortex.bool", {}, {Buf{std::move(bits), 0}}, {}, st};
  if (nulls) b.kids.push_back(validity_node(validity, row0, n));
  return b;
}

// varbinview: one data buffer holding every value over 12 bytes, then 16-byte views.
inline Node string_chunk(const Str *v, const uint8_t *validity, uint64_t row0, uint64_t n, bool utf8) {
  uint64_t nulls = 0;
  for (uint64_t i = 0; i < n; ++i) nulls += !row_valid(validity, row0 + i);
  Stats st;
  st.null_count = nulls;
  if (nulls == n) return constant_node(sv_null(), st);
  if (nulls == 0) {
    bool same = true;
    const Str &a = v[row0];
    for (uint64_t i = 1; i < n && same; ++i)
      same = v[row0 + i].len == a.len && (a.len == 0 || std::memcmp(v[row0 + i].ptr, a.ptr, a.len) == 0);
    if (same) return constant_node(sv_str(utf8, std::string(reinterpret_cast<const char *>(a.ptr), a.len)), st);
  }
  Bytes data, views(n * 16, 0);
  for (uint64_t i = 0; i < n; ++i) {
    if (!row_valid(validity, row0 + i)) continue;
    const Str &s = v[row0 + i];
    uint8_t *view = views.data() + i * 16;
    std::memcpy(view, &s.len, 4);
    if (s.len <= 12) {
      if (s.len) std::memcpy(view + 4, s.ptr, s.len);
      continue;
    }
    if (data.size() + s.len > UINT32_MAX)
      fail("a 65 536-row string chunk exceeds 4 GiB (varbinview offsets are u32)");
    const uint32_t buffer = 0, offset = static_cast<uint32_t>(data.size());
    std::memcpy(view + 4, s.ptr, 4);
    std::memcpy(view + 8, &buffer, 4);
    std::memcpy(view + 12, &offset, 4);
    data.insert(data.end(), s.ptr, s.ptr + s.len);
  }
  Node vbv{"vortex.varbinview", {}, {}, {}, st};
  if (!data.empty()) vbv.bufs.push_back(Buf{std::move(data), 0});
  vbv.bufs.push_back(Buf{std::move(views), 4});
  if (nulls) vbv.kids.push_back(validity_node(validity, row0, n));
  return vbv;
}

// ---------------------------------------------------------------------------------------------
// Dictionary (vortex.dict): one per chunk, values sorted, codes bit-packed. Kept only when its
// bytes are fewer than the plain chunk's: no tolerance, because a dict string still reaches
// Draken as a gather (§9.12), so a dict that does not save bytes only costs reads.
// ---------------------------------------------------------------------------------------------
inline uint64_t node_bytes(const Node &n) {
  uint64_t b = n.meta.size();
  for (const Buf &x : n.bufs) b += x.bytes.size();
  for (const Node &k : n.kids) b += node_bytes(k);
  return b;
}

// The sorted distinct values of the chunk's valid rows; codes[i] is row i's rank (0 for a null row).
template <typename K, typename KeyAt>
inline std::vector<K> sorted_dict(KeyAt key_at, const uint8_t *validity, uint64_t row0, uint64_t n,
                                  std::vector<uint32_t> &codes) {
  std::unordered_map<K, uint32_t> first;
  first.reserve(n);
  std::vector<K> seen;
  codes.assign(n, 0);
  for (uint64_t i = 0; i < n; ++i) {
    if (!row_valid(validity, row0 + i)) continue;
    const auto [it, fresh] = first.try_emplace(key_at(i), static_cast<uint32_t>(seen.size()));
    if (fresh) seen.push_back(it->first);
    codes[i] = it->second;
  }
  std::vector<uint32_t> order(seen.size());
  for (uint32_t r = 0; r < order.size(); ++r) order[r] = r;
  std::sort(order.begin(), order.end(), [&](uint32_t a, uint32_t b) { return seen[a] < seen[b]; });
  std::vector<uint32_t> rank(seen.size());
  std::vector<K> sorted(seen.size());
  for (uint32_t r = 0; r < order.size(); ++r) {
    rank[order[r]] = r;
    sorted[r] = seen[order[r]];
  }
  for (uint64_t i = 0; i < n; ++i)
    if (row_valid(validity, row0 + i)) codes[i] = rank[codes[i]];
  return sorted;
}

template <typename C>
inline Node codes_node(const std::vector<uint32_t> &codes, const Bytes *valid_bits) {
  std::vector<C> narrow(codes.begin(), codes.end());
  return int_chunk<C>(narrow.data(), valid_bits ? valid_bits->data() : nullptr, 0, narrow.size());
}

// DictMetadata{values_len 1, codes_ptype 2, is_nullable_codes 3, all_values_referenced 4}.
inline Node dict_node(const std::vector<uint32_t> &codes, uint64_t nvalues, Node values, const uint8_t *validity,
                      uint64_t row0, uint64_t nulls, const std::optional<Stats> &st) {
  std::optional<Bytes> valid_bits;
  if (nulls) valid_bits = bits_of(validity, row0, codes.size());
  const bool narrow = nvalues <= 256;  // a chunk holds at most 65 536 rows, so u16 always fits
  Bytes meta;
  pb_uint_field(meta, 1, nvalues);
  pb_uint_field(meta, 2, narrow ? P_U8 : P_U16);
  meta.push_back(0x18);  // field 3 and 4 are `optional`: written even when false
  meta.push_back(nulls != 0);
  meta.push_back(0x20);
  meta.push_back(1);  // every value came from a row
  const Bytes *vb = valid_bits ? &*valid_bits : nullptr;
  Node c = narrow ? codes_node<uint8_t>(codes, vb) : codes_node<uint16_t>(codes, vb);
  return Node{"vortex.dict", std::move(meta), {}, {std::move(c), std::move(values)}, st};
}

template <typename T>
inline Node int_dict_or_plain(const T *v, const uint8_t *validity, uint64_t row0, uint64_t n) {
  Node plain = int_chunk<T>(v, validity, row0, n);
  if (plain.enc == "vortex.constant") return plain;
  std::vector<uint32_t> codes;
  const std::vector<T> values =
      sorted_dict<T>([&](uint64_t i) { return v[row0 + i]; }, validity, row0, n, codes);
  Node d = dict_node(codes, values.size(), int_chunk<T>(values.data(), nullptr, 0, values.size()), validity, row0,
                     *plain.stats->null_count, plain.stats);
  return node_bytes(d) < node_bytes(plain) ? std::move(d) : std::move(plain);
}

// FSST (vortex.fsst, D13: the remote posture only). One symbol table per array, trained on a
// fixed-stride sample; every row is encoded by rugo_fsst::Encoder, the encoder the scan will use for
// predicate literals, so equal strings have equal codes. Codes stay raw: a compare reads them as is.
// FSSTMetadata{uncompressed_lengths_ptype 1, codes_offsets_ptype 2}; children [uncompressed_lengths,
// codes_offsets (n + 1), validity]; buffers [symbols (u64 each), symbol lengths, codes].
inline Node fsst_chunk(const Str *v, const uint8_t *validity, uint64_t row0, uint64_t n, std::optional<Stats> st) {
  uint64_t total = 0, nulls = 0;
  for (uint64_t i = 0; i < n; ++i) {
    if (row_valid(validity, row0 + i)) total += v[row0 + i].len;
    else ++nulls;
  }
  const rugo_fsst::Table table = rugo_fsst::train(rugo_fsst::sample(n, total, [&](uint64_t i) {
    return row_valid(validity, row0 + i) ? rugo_fsst::Span{v[row0 + i].ptr, v[row0 + i].len} : rugo_fsst::Span{nullptr, 0};
  }));
  const rugo_fsst::Encoder enc(table);
  Bytes codes;
  std::vector<uint32_t> offsets(n + 1, 0), lengths(n, 0);
  for (uint64_t i = 0; i < n; ++i) {
    if (row_valid(validity, row0 + i)) {
      enc.encode(v[row0 + i].ptr, v[row0 + i].len, codes);
      lengths[i] = v[row0 + i].len;
    }
    if (codes.size() > UINT32_MAX) fail("a 65 536-row FSST chunk's codes exceed 4 GiB (u32 offsets)");
    offsets[i + 1] = static_cast<uint32_t>(codes.size());
  }
  Bytes meta;
  pb_uint_field(meta, 1, P_U32);
  pb_uint_field(meta, 2, P_U32);
  Node f{"vortex.fsst", std::move(meta),
         {Buf{raw_bytes(table.sym.data(), table.sym.size()), 3}, Buf{table.len, 0}, Buf{std::move(codes), 0}},
         {int_chunk<uint32_t>(lengths.data(), nullptr, 0, n), int_chunk<uint32_t>(offsets.data(), nullptr, 0, n + 1)},
         std::move(st)};
  if (nulls) f.kids.push_back(validity_node(validity, row0, n));
  return f;
}

// The smaller of the varbinview chunk and, when fsst, its FSST form.
inline Node string_or_fsst(const Str *v, const uint8_t *validity, uint64_t row0, uint64_t n, bool utf8, bool fsst) {
  Node plain = string_chunk(v, validity, row0, n, utf8);
  if (!fsst || plain.enc == "vortex.constant") return plain;
  Node f = fsst_chunk(v, validity, row0, n, plain.stats);
  return node_bytes(f) < node_bytes(plain) ? std::move(f) : std::move(plain);
}

inline Node string_dict_or_plain(const Str *v, const uint8_t *validity, uint64_t row0, uint64_t n, bool utf8,
                                 bool fsst) {
  Node plain = string_or_fsst(v, validity, row0, n, utf8, fsst);
  if (plain.enc == "vortex.constant") return plain;
  std::vector<uint32_t> codes;
  const std::vector<std::string_view> values = sorted_dict<std::string_view>(
      [&](uint64_t i) { return std::string_view(reinterpret_cast<const char *>(v[row0 + i].ptr), v[row0 + i].len); },
      validity, row0, n, codes);
  std::vector<Str> strs(values.size());
  for (size_t i = 0; i < values.size(); ++i)
    strs[i] = Str{reinterpret_cast<const uint8_t *>(values[i].data()), static_cast<uint32_t>(values[i].size())};
  Node vals = string_or_fsst(strs.data(), nullptr, 0, strs.size(), utf8, fsst);
  vals.stats->sorted = true;
  vals.stats->strict_sorted = true;
  Node d = dict_node(codes, values.size(), std::move(vals), validity, row0, *plain.stats->null_count, plain.stats);
  return node_bytes(d) < node_bytes(plain) ? std::move(d) : std::move(plain);
}

// ALP (vortex.alp, D13): one (e, f) pair per chunk, chosen by the shared search; a value that does
// not read back bit for bit (NaN, infinities, -0.0, too many digits) becomes a patch. Kept only
// when smaller than the plain chunk.
template <typename F>
inline Node alp_or_plain(const F *v, const uint8_t *validity, uint64_t row0, uint64_t n) {
  using S = typename rugo_alp::AlpWriteTraits<F>::Signed;
  Node plain = float_chunk(v, validity, row0, n);
  if (plain.enc == "vortex.constant") return plain;
  std::vector<F> present;
  present.reserve(n);
  for (uint64_t i = 0; i < n; ++i)
    if (row_valid(validity, row0 + i)) present.push_back(v[row0 + i]);
  rugo_alp::AlpPair p{0, 0};
  uint64_t best = UINT64_MAX;
  for (const rugo_alp::AlpPair &c : rugo_alp::alp_page_preset(present.data(), present.size())) {
    const uint64_t bits = rugo_alp::alp_estimate_bits(present.data(), present.size(), 1, c.e, c.f);
    if (bits < best) {
      best = bits;
      p = c;
    }
  }
  std::vector<S> enc(n, 0);
  std::vector<uint16_t> patch_rows;  // a chunk holds at most 65 536 rows
  std::vector<F> patch_values;
  bool any = false;
  S first = 0;
  for (uint64_t i = 0; i < n; ++i) {
    if (!row_valid(validity, row0 + i)) continue;
    if (rugo_alp::alp_encode_value(v[row0 + i], p.e, p.f, enc[i])) {
      if (!any) first = enc[i];
      any = true;
    } else {
      patch_rows.push_back(static_cast<uint16_t>(i));
      patch_values.push_back(v[row0 + i]);
    }
  }
  if (!any) return plain;
  for (uint16_t r : patch_rows) enc[r] = first;  // a patched row must not widen the frame of reference
  const uint64_t nulls = *plain.stats->null_count;
  const Bytes valid_bits = nulls ? bits_of(validity, row0, n) : Bytes{};
  Node encoded = int_chunk<S>(enc.data(), nulls ? valid_bits.data() : nullptr, 0, n);
  Bytes meta;  // ALPMetadata{exp_e 1, exp_f 2, patches 3: PatchesMetadata{len 1, offset 2, indices_ptype 3}}
  pb_uint_field(meta, 1, p.e);
  pb_uint_field(meta, 2, p.f);
  Node alp{"vortex.alp", {}, {}, {std::move(encoded)}, plain.stats};
  if (!patch_rows.empty()) {
    Bytes pm;
    pb_uint_field(pm, 1, patch_rows.size());
    pb_uint_field(pm, 3, P_U16);
    meta.push_back(0x1a);
    pb_varint(meta, pm.size());
    meta.insert(meta.end(), pm.begin(), pm.end());
    alp.kids.push_back(Node{"vortex.primitive", {}, {Buf{raw_bytes(patch_rows.data(), patch_rows.size()), 1}}, {}, std::nullopt});
    alp.kids.push_back(Node{"vortex.primitive", {}, {Buf{raw_bytes(patch_values.data(), patch_values.size()), align_exp_of<F>()}}, {}, std::nullopt});
  }
  alp.meta = std::move(meta);
  return node_bytes(alp) < node_bytes(plain) ? std::move(alp) : std::move(plain);
}

// vortex.datetimeparts: a timestamp as days, seconds within the day and the sub-second count in
// the column's unit, split with truncating division as the reference does (encodings/datetime-parts
// timestamp.rs), so days * 86400 * per_second + seconds * per_second + subseconds gives it back.
// Days carry the validity; seconds and subseconds are non-nullable, 0 on a null row. Each part is
// encoded as the smallest integer chunk (dict, FoR, constant). Kept only when smaller than the
// vortex.ext chunk.
inline Node datetime_parts(const int64_t *v, const uint8_t *validity, uint64_t row0, uint64_t n, uint8_t unit,
                           const std::optional<Stats> &st) {
  static const int64_t per_second[] = {1000000000, 1000000, 1000, 1};  // TimeUnit ns, us, ms, s
  const int64_t d = per_second[unit];
  std::vector<int64_t> days(n, 0);
  std::vector<int32_t> seconds(n, 0), subseconds(n, 0);
  for (uint64_t i = 0; i < n; ++i) {
    if (!row_valid(validity, row0 + i)) continue;
    const int64_t t = v[row0 + i];
    const int64_t total_seconds = t / d;
    days[i] = t / (86400 * d);
    seconds[i] = static_cast<int32_t>(total_seconds - days[i] * 86400);
    subseconds[i] = static_cast<int32_t>(t - total_seconds * d);
  }
  const uint64_t nulls = *st->null_count;
  const Bytes valid_bits = nulls ? bits_of(validity, row0, n) : Bytes{};
  Bytes meta;  // DateTimePartsMetadata{days_ptype 1, seconds_ptype 2, subseconds_ptype 3}
  pb_uint_field(meta, 1, P_I64);
  pb_uint_field(meta, 2, P_I32);
  pb_uint_field(meta, 3, P_I32);
  Node days_node = int_dict_or_plain<int64_t>(days.data(), nulls ? valid_bits.data() : nullptr, 0, n);
  Node seconds_node = int_dict_or_plain<int32_t>(seconds.data(), nullptr, 0, n);
  Node sub_node = int_dict_or_plain<int32_t>(subseconds.data(), nullptr, 0, n);
  return Node{"vortex.datetimeparts", std::move(meta), {}, {std::move(days_node), std::move(seconds_node), std::move(sub_node)}, st};
}

inline bool is_ext(Kind k) { return k == Kind::Date || k == Kind::Timestamp; }

// A decimal chunk, as vortex-data writes one: precision <= 18 as vortex.decimal_byte_parts over
// its int64 unscaled values (field 1: that part's ptype; no lower parts), so the values take the
// integer encodings; wider as vortex.decimal holding i128 values (DecimalValueType 4).
inline Node decimal_chunk(const ColumnIn &c, uint64_t row0, uint64_t n) {
  Bytes meta;
  if (c.precision <= 18) {
    pb_uint_field(meta, 1, P_I64);
    return Node{"vortex.decimal_byte_parts", std::move(meta), {},
                {int_dict_or_plain<int64_t>(static_cast<const int64_t *>(c.values), c.validity, row0, n)}, std::nullopt};
  }
  pb_uint_field(meta, 1, 4);
  Bytes values(static_cast<const uint8_t *>(c.values) + row0 * 16, static_cast<const uint8_t *>(c.values) + (row0 + n) * 16);
  Node dec{"vortex.decimal", std::move(meta), {Buf{std::move(values), 4}}, {}, std::nullopt};
  bool nulls = false;
  for (uint64_t i = row0; i < row0 + n && !nulls; ++i) nulls = !row_valid(c.validity, i);
  if (nulls) dec.kids.push_back(validity_node(c.validity, row0, n));
  return dec;
}
inline bool is_string(Kind k) { return k == Kind::Utf8 || k == Kind::Binary; }
inline bool is_float(Kind k) { return k == Kind::F32 || k == Kind::F64; }

// Calls fn with a typed null pointer naming the column's physical value type.
template <typename Fn>
inline auto with_int_type(Kind k, Fn &&fn) {
  switch (k) {
    case Kind::I8: return fn(static_cast<const int8_t *>(nullptr));
    case Kind::I16: return fn(static_cast<const int16_t *>(nullptr));
    case Kind::I32: case Kind::Date: return fn(static_cast<const int32_t *>(nullptr));
    case Kind::I64: case Kind::Timestamp: return fn(static_cast<const int64_t *>(nullptr));
    case Kind::U8: return fn(static_cast<const uint8_t *>(nullptr));
    case Kind::U16: return fn(static_cast<const uint16_t *>(nullptr));
    case Kind::U32: return fn(static_cast<const uint32_t *>(nullptr));
    case Kind::U64: return fn(static_cast<const uint64_t *>(nullptr));
    default: fail("internal: not an integer kind");
  }
}

// Local: files read from local disk (strings as varbinview, copied one-to-one). Remote: files read
// over the network, where bytes cost more than decode, so strings may also take FSST (D13).
enum class Posture : uint8_t { Local, Remote };

inline Node encode_chunk(const ColumnIn &c, uint64_t row0, uint64_t n, Posture posture) {
  switch (c.kind) {
    case Kind::F32: return alp_or_plain(static_cast<const float *>(c.values), c.validity, row0, n);
    case Kind::F64: return alp_or_plain(static_cast<const double *>(c.values), c.validity, row0, n);
    case Kind::Bool: return bool_chunk(static_cast<const uint8_t *>(c.values), c.validity, row0, n);
    case Kind::Utf8: case Kind::Binary:
      return string_dict_or_plain(c.strs, c.validity, row0, n, c.kind == Kind::Utf8, posture == Posture::Remote);
    case Kind::Decimal: return decimal_chunk(c, row0, n);
    default: break;
  }
  Node storage = with_int_type(c.kind, [&](auto tag) {
    using T = std::remove_const_t<std::remove_pointer_t<decltype(tag)>>;
    return int_dict_or_plain<T>(static_cast<const T *>(c.values), c.validity, row0, n);
  });
  if (!is_ext(c.kind) || storage.enc == "vortex.constant") return storage;  // a constant takes the ext dtype as is
  std::optional<Stats> st = std::move(storage.stats);
  storage.stats.reset();
  Node ext{"vortex.ext", {}, {}, {std::move(storage)}, st};
  if (c.kind != Kind::Timestamp) return ext;
  Node parts = datetime_parts(static_cast<const int64_t *>(c.values), c.validity, row0, n, c.time_unit, st);
  return node_bytes(parts) < node_bytes(ext) ? std::move(parts) : std::move(ext);
}

// ---------------------------------------------------------------------------------------------
// DTypes.
// ---------------------------------------------------------------------------------------------
inline DType column_dtype(const ColumnIn &c) {
  switch (c.kind) {
    case Kind::I8: return dt_prim(P_I8, true);
    case Kind::I16: return dt_prim(P_I16, true);
    case Kind::I32: return dt_prim(P_I32, true);
    case Kind::I64: return dt_prim(P_I64, true);
    case Kind::U8: return dt_prim(P_U8, true);
    case Kind::U16: return dt_prim(P_U16, true);
    case Kind::U32: return dt_prim(P_U32, true);
    case Kind::U64: return dt_prim(P_U64, true);
    case Kind::F32: return dt_prim(P_F32, true);
    case Kind::F64: return dt_prim(P_F64, true);
    case Kind::Bool: return dt_bool(true);
    case Kind::Utf8: return DType{5, 0, true, {}, {}, {}, {}};
    case Kind::Binary: return DType{6, 0, true, {}, {}, {}, {}};
    case Kind::Date: return DType{9, 0, true, "vortex.date", {4}, {}, {dt_prim(P_I32, true)}};  // TimeUnit::Days
    case Kind::Timestamp:  // TimeUnit, then a u16 time-zone length: 0, no zone (draken has none)
      return DType{9, 0, true, "vortex.timestamp", {c.time_unit, 0, 0}, {}, {dt_prim(P_I64, true)}};
    case Kind::Decimal: return DType{4, 0, true, {}, {}, {}, {}, c.precision, c.scale};
  }
  fail("internal: unknown kind");
}

// ---------------------------------------------------------------------------------------------
// Zone tables (W3) and field statistics (W1, W2).
// ---------------------------------------------------------------------------------------------
enum StatId : uint8_t { S_MAX = 3, S_MIN = 4, S_NULL_COUNT = 6, S_NAN_COUNT = 8 };

struct ZoneTable {
  std::vector<uint8_t> stats;  // Stat ids present, ascending
  Node array;                  // non-nullable struct, one field per stat (+ truncation flags)
  DType dtype;
  uint64_t zones;
};

inline Node plain_u64(const std::vector<uint64_t> &v) {
  return Node{"vortex.primitive", {}, {Buf{raw_bytes(v.data(), v.size()), 3}}, {}, std::nullopt};
}
inline Node plain_bools(const std::vector<uint8_t> &v) {
  Bytes bits((v.size() + 7) / 8, 0);
  for (size_t i = 0; i < v.size(); ++i)
    if (v[i]) bits[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
  return Node{"vortex.bool", {}, {Buf{std::move(bits), 0}}, {}, std::nullopt};
}
inline Node with_mask(Node n, const std::vector<uint8_t> &valid) {  // nullable child: validity when needed
  if (std::find(valid.begin(), valid.end(), 0) != valid.end()) n.kids.push_back(plain_bools(valid));
  return n;
}

template <typename T>
inline Node plain_values(const std::vector<T> &v, const std::vector<uint8_t> &valid) {
  return with_mask(Node{"vortex.primitive", {}, {Buf{raw_bytes(v.data(), v.size()), align_exp_of<T>()}}, {}, std::nullopt}, valid);
}

inline Node plain_strings(const std::vector<std::string> &v, const std::vector<uint8_t> &valid) {
  Bytes data, views(v.size() * 16, 0);
  for (size_t i = 0; i < v.size(); ++i) {
    const uint32_t len = static_cast<uint32_t>(v[i].size());
    uint8_t *view = views.data() + i * 16;
    std::memcpy(view, &len, 4);
    if (len <= 12) {
      std::memcpy(view + 4, v[i].data(), len);
      continue;
    }
    const uint32_t buffer = 0, offset = static_cast<uint32_t>(data.size());
    std::memcpy(view + 4, v[i].data(), 4);
    std::memcpy(view + 8, &buffer, 4);
    std::memcpy(view + 12, &offset, 4);
    data.insert(data.end(), v[i].begin(), v[i].end());
  }
  Node n{"vortex.varbinview", {}, {}, {}, std::nullopt};
  if (!data.empty()) n.bufs.push_back(Buf{std::move(data), 0});
  n.bufs.push_back(Buf{std::move(views), 4});
  return with_mask(std::move(n), valid);
}

struct ZoneBuild {  // the per-zone columns of one stat, in Stat order
  uint8_t stat;
  std::string name;
  Node values;
  DType dtype;
  std::optional<std::vector<uint8_t>> truncated;
};

inline ZoneTable zone_table(const ColumnIn &c, uint64_t nrows) {
  const uint64_t zones = (nrows + kZoneRows - 1) / kZoneRows;
  const DType col = column_dtype(c);
  std::vector<uint64_t> nulls(zones, 0), nans(zones, 0);
  std::vector<uint8_t> has(zones, 0), lo_trunc(zones, 0), hi_trunc(zones, 0), hi_has(zones, 0);
  std::vector<ZoneBuild> parts;

  auto rows_of = [&](uint64_t z, uint64_t &r0, uint64_t &n) {
    r0 = z * kZoneRows;
    n = std::min(kZoneRows, nrows - r0);
  };

  if (is_string(c.kind)) {
    const bool utf8 = c.kind == Kind::Utf8;
    std::vector<std::string> lo(zones), hi(zones);
    for (uint64_t z = 0; z < zones; ++z) {
      uint64_t r0, n;
      rows_of(z, r0, n);
      const Str *mn = nullptr, *mx = nullptr;
      for (uint64_t i = r0; i < r0 + n; ++i) {
        if (!row_valid(c.validity, i)) {
          ++nulls[z];
          continue;
        }
        const Str &s = c.strs[i];
        auto less = [](const Str &a, const Str &b) {
          const int r = std::memcmp(a.ptr, b.ptr, std::min(a.len, b.len));
          return r < 0 || (r == 0 && a.len < b.len);
        };
        if (!mn || less(s, *mn)) mn = &s;
        if (!mx || less(*mx, s)) mx = &s;
      }
      if (!mn) continue;
      has[z] = 1;
      bool t = false;
      lo[z] = lower_bound(mn->ptr, mn->len, utf8, t);
      lo_trunc[z] = t;
      std::optional<std::string> up = upper_bound(mx->ptr, mx->len, utf8, t);
      if (up) {
        hi[z] = std::move(*up);
        hi_has[z] = 1;
        hi_trunc[z] = t;
      }
    }
    if (std::find(hi_has.begin(), hi_has.end(), 1) != hi_has.end())
      parts.push_back({S_MAX, "max", plain_strings(hi, hi_has), col, hi_trunc});
    if (std::find(has.begin(), has.end(), 1) != has.end())
      parts.push_back({S_MIN, "min", plain_strings(lo, has), col, lo_trunc});
  } else if (is_float(c.kind)) {
    auto build = [&](auto tag) {
      using F = std::remove_const_t<std::remove_pointer_t<decltype(tag)>>;
      std::vector<F> lo(zones), hi(zones);
      for (uint64_t z = 0; z < zones; ++z) {
        uint64_t r0, n;
        rows_of(z, r0, n);
        const FloatSummary<F> s = float_summary(static_cast<const F *>(c.values), c.validity, r0, n);
        nulls[z] = s.nulls;
        nans[z] = s.nans;
        has[z] = s.any;
        lo[z] = s.lo;
        hi[z] = s.hi;
      }
      if (std::find(has.begin(), has.end(), 1) != has.end()) {
        parts.push_back({S_MAX, "max", plain_values(hi, has), col, lo_trunc});  // never truncated: all 0
        parts.push_back({S_MIN, "min", plain_values(lo, has), col, lo_trunc});
      }
    };
    if (c.kind == Kind::F32) build(static_cast<const float *>(nullptr));
    else build(static_cast<const double *>(nullptr));
  } else if (c.kind == Kind::Bool || c.kind == Kind::Decimal) {  // null counts only
    for (uint64_t z = 0; z < zones; ++z) {
      uint64_t r0, n;
      rows_of(z, r0, n);
      for (uint64_t i = r0; i < r0 + n; ++i) nulls[z] += !row_valid(c.validity, i);
    }
  } else {
    with_int_type(c.kind, [&](auto tag) {
      using T = std::remove_const_t<std::remove_pointer_t<decltype(tag)>>;
      const T *v = static_cast<const T *>(c.values);
      std::vector<T> lo(zones), hi(zones);
      for (uint64_t z = 0; z < zones; ++z) {
        uint64_t r0, n;
        rows_of(z, r0, n);
        for (uint64_t i = r0; i < r0 + n; ++i) {
          if (!row_valid(c.validity, i)) {
            ++nulls[z];
            continue;
          }
          if (!has[z]) {
            lo[z] = hi[z] = v[i];
            has[z] = 1;
          } else {
            lo[z] = std::min(lo[z], v[i]);
            hi[z] = std::max(hi[z], v[i]);
          }
        }
      }
      if (std::find(has.begin(), has.end(), 1) == has.end()) return 0;
      auto typed = [&](std::vector<T> &vals) {
        Node prim = plain_values(vals, has);
        if (!is_ext(c.kind)) return prim;
        return Node{"vortex.ext", {}, {}, {std::move(prim)}, std::nullopt};
      };
      parts.push_back({S_MAX, "max", typed(hi), col, lo_trunc});
      parts.push_back({S_MIN, "min", typed(lo), col, lo_trunc});
      return 0;
    });
  }
  parts.push_back({S_NULL_COUNT, "null_count", plain_u64(nulls), dt_prim(P_U64, true), std::nullopt});
  if (is_float(c.kind))
    parts.push_back({S_NAN_COUNT, "nan_count", plain_u64(nans), dt_prim(P_U64, true), std::nullopt});

  ZoneTable zt{{}, Node{"vortex.struct", {}, {}, {}, std::nullopt}, DType{7, 0, false, {}, {}, {}, {}}, zones};
  for (ZoneBuild &p : parts) {
    zt.stats.push_back(p.stat);
    zt.array.kids.push_back(std::move(p.values));
    zt.dtype.names.push_back(p.name);
    zt.dtype.kids.push_back(p.dtype);
    if (p.truncated) {
      zt.array.kids.push_back(plain_bools(*p.truncated));
      zt.dtype.names.push_back(p.name + "_is_truncated");
      zt.dtype.kids.push_back(dt_bool(false));
    }
  }
  return zt;
}

// The vortex.stats layout metadata: u32 zone length, then a bitset of the Stat ids recorded.
inline Bytes stats_layout_meta(const std::vector<uint8_t> &stats) {
  Bytes m{static_cast<uint8_t>(kZoneRows), static_cast<uint8_t>(kZoneRows >> 8), static_cast<uint8_t>(kZoneRows >> 16),
          static_cast<uint8_t>(kZoneRows >> 24), 0, 0};
  for (uint8_t s : stats) m[4 + s / 8] |= static_cast<uint8_t>(1u << (s % 8));
  return m;
}

// File statistics: one ArrayStats per top-level field (W1), with the integer sum (W2).
inline Stats field_stats(const ColumnIn &c, uint64_t nrows) {
  Stats st;
  uint64_t nulls = 0;
  for (uint64_t i = 0; i < nrows; ++i) nulls += !row_valid(c.validity, i);
  st.null_count = nulls;
  if (nulls == nrows || c.kind == Kind::Decimal) return st;  // shortcut: no decimal bounds; add them with decimal pruning
  if (is_string(c.kind)) {
    const bool utf8 = c.kind == Kind::Utf8;
    const Str *mn = nullptr, *mx = nullptr;
    auto less = [](const Str &a, const Str &b) {
      const int r = std::memcmp(a.ptr, b.ptr, std::min(a.len, b.len));
      return r < 0 || (r == 0 && a.len < b.len);
    };
    for (uint64_t i = 0; i < nrows; ++i) {
      if (!row_valid(c.validity, i)) continue;
      if (!mn || less(c.strs[i], *mn)) mn = &c.strs[i];
      if (!mx || less(*mx, c.strs[i])) mx = &c.strs[i];
    }
    bool t = false;
    st.min = sv_str(utf8, lower_bound(mn->ptr, mn->len, utf8, t));
    st.min_exact = !t;
    std::optional<std::string> up = upper_bound(mx->ptr, mx->len, utf8, t);
    if (up) {
      st.max = sv_str(utf8, *up);
      st.max_exact = !t;
    }
  } else if (c.kind == Kind::F32) {
    const FloatSummary<float> s = float_summary(static_cast<const float *>(c.values), c.validity, 0, nrows);
    st.nan_count = s.nans;
    if (s.any) {
      st.min = sv_f32(s.lo);
      st.max = sv_f32(s.hi);
    }
  } else if (c.kind == Kind::F64) {
    const FloatSummary<double> s = float_summary(static_cast<const double *>(c.values), c.validity, 0, nrows);
    st.nan_count = s.nans;
    if (s.any) {
      st.min = sv_f64(s.lo);
      st.max = sv_f64(s.hi);
    }
  } else if (c.kind == Kind::Bool) {
    const auto *v = static_cast<const uint8_t *>(c.values);
    uint64_t trues = 0;
    for (uint64_t i = 0; i < nrows; ++i) trues += row_valid(c.validity, i) && v[i];
    st.min = sv_bool(trues == nrows - nulls);
    st.max = sv_bool(trues != 0);
  } else {
    with_int_type(c.kind, [&](auto tag) {
      using T = std::remove_const_t<std::remove_pointer_t<decltype(tag)>>;
      using Acc = std::conditional_t<std::is_signed_v<T>, int64_t, uint64_t>;
      const T *v = static_cast<const T *>(c.values);
      bool any = false, sorted = true, strict = true, overflow = false;
      T lo{}, hi{}, prev{};
      Acc sum = 0;
      for (uint64_t i = 0; i < nrows; ++i) {
        if (!row_valid(c.validity, i)) continue;
        const T x = v[i];
        overflow |= __builtin_add_overflow(sum, static_cast<Acc>(x), &sum);
        if (!any) {
          lo = hi = x;
          any = true;
        } else {
          sorted &= prev <= x;
          strict &= prev < x;
          lo = std::min(lo, x);
          hi = std::max(hi, x);
        }
        prev = x;
      }
      st.min = scalar_of(lo);
      st.max = scalar_of(hi);
      if (nulls == 0) {
        st.sorted = sorted;
        st.strict_sorted = strict;
      }
      // Sum's dtype is i64 for signed and u64 for unsigned input; an overflowed sum is left out,
      // as Vortex leaves it. Temporal columns have no sum (sum_return_dtype is None for them).
      if (!is_ext(c.kind) && !overflow) st.sum = std::is_signed_v<T> ? sv_i64(int64_t(sum)) : sv_u64(uint64_t(sum));
      return 0;
    });
  }
  return st;
}

// ---------------------------------------------------------------------------------------------
// The file.
// ---------------------------------------------------------------------------------------------
inline void put_segment(Bytes &file, std::vector<std::array<uint64_t, 3>> &specs, const Bytes &seg, uint8_t align_exp) {
  const size_t a = size_t(1) << align_exp;
  file.resize((file.size() + a - 1) / a * a, 0);
  specs.push_back({file.size(), seg.size(), align_exp});
  file.insert(file.end(), seg.begin(), seg.end());
}

inline Bytes write_vortex(const std::vector<ColumnIn> &cols, uint64_t nrows, Posture posture) {
  if (cols.empty()) fail("no columns to write");
  require_unique_column_names("write_vortex", cols.size(), [&](size_t i) -> const std::string & { return cols[i].name; });

  Bytes file{'V', 'T', 'X', 'F'};
  std::vector<std::array<uint64_t, 3>> segs;  // offset, length, alignment exponent
  Specs arrays, layouts;
  const uint64_t nchunks = (nrows + kChunkRows - 1) / kChunkRows;
  std::vector<std::vector<uint32_t>> chunk_seg(cols.size(), std::vector<uint32_t>(nchunks));

  // W6: data column-major inside blocks of kBlockChunks chunks.
  // shortcut: chunks encode serially; parallel encode (the parquet writer's _writer_pool) when the
  // write path is measured.
  for (uint64_t b0 = 0; b0 < nchunks; b0 += kBlockChunks)
    for (size_t c = 0; c < cols.size(); ++c)
      for (uint64_t k = b0; k < std::min(nchunks, b0 + kBlockChunks); ++k) {
        const uint64_t row0 = k * kChunkRows, n = std::min(kChunkRows, nrows - row0);
        uint8_t align_exp = 3;
        const Bytes seg = flat_segment(encode_chunk(cols[c], row0, n, posture), arrays, align_exp);
        chunk_seg[c][k] = static_cast<uint32_t>(segs.size());
        put_segment(file, segs, seg, align_exp);
      }

  // W4: every zone table together, right before the tail.
  std::vector<LNode> fields;
  for (size_t c = 0; c < cols.size(); ++c) {
    LNode data{"vortex.chunked", nrows, {}, {}, {}};
    for (uint64_t k = 0; k < nchunks; ++k)
      data.kids.push_back(LNode{"vortex.flat", std::min(kChunkRows, nrows - k * kChunkRows), {}, {}, {chunk_seg[c][k]}});
    if (nchunks == 1) {  // one chunk: a bare flat, as the reference writes it
      LNode only = std::move(data.kids[0]);
      data = std::move(only);
    }
    if (nrows == 0) {  // as the reference writes an empty column: a chunked layout with no chunks
      fields.push_back(std::move(data));
      continue;
    }
    const ZoneTable zt = zone_table(cols[c], nrows);
    uint8_t align_exp = 3;
    const Bytes seg = flat_segment(zt.array, arrays, align_exp);
    const uint32_t zseg = static_cast<uint32_t>(segs.size());
    put_segment(file, segs, seg, align_exp);
    LNode zone{"vortex.flat", zt.zones, {}, {}, {zseg}};
    fields.push_back(LNode{"vortex.stats", nrows, stats_layout_meta(zt.stats), {std::move(data), std::move(zone)}, {}});
  }
  const LNode root{"vortex.struct", nrows, {}, std::move(fields), {}};

  DType schema{7, 0, false, {}, {}, {}, {}};
  for (const ColumnIn &c : cols) {
    schema.names.push_back(c.name);
    schema.kids.push_back(column_dtype(c));
  }
  std::vector<Stats> fstats;
  for (const ColumnIn &c : cols) fstats.push_back(field_stats(c, nrows));

  // Postscript user metadata `writer`: this build's identity, the trust key the Parquet writer's
  // created_by carries (§6). A reader arms rugo-only claims (compares on FSST codes) on it.
  const std::string writer_id = RUGO_PARQUET_CREATED_BY;
  file.resize((file.size() + 7) / 8 * 8, 0);
  const std::array<uint64_t, 3> writer_at{file.size(), writer_id.size(), 0};
  file.insert(file.end(), writer_id.begin(), writer_id.end());

  auto tail = [&](const Bytes &fb) {
    file.resize((file.size() + 7) / 8 * 8, 0);
    const std::array<uint64_t, 3> at{file.size(), fb.size(), 3};
    file.insert(file.end(), fb.begin(), fb.end());
    return at;
  };
  const auto dtype_at = tail(fb_finish([&](Fb &b) { return fb_dtype(b, schema); }));
  const auto layout_at = tail(fb_finish([&](Fb &b) { return fb_layout(b, root, layouts); }));
  const auto stats_at = tail(fb_finish([&](Fb &b) {
    return fb_table(b, {f_obj(0, [&](Fb &c) {
      std::vector<Obj> objs;
      for (const Stats &s : fstats) objs.push_back([&](Fb &e) { return fb_stats(e, s); });
      return fb_objs(c, objs);
    })});
  }));
  const auto footer_at = tail(fb_finish([&](Fb &b) {
    auto ids = [](const Specs &s) {
      return [&s](Fb &c) {
        std::vector<Obj> objs;
        for (const std::string &id : s.ids)
          objs.push_back([&](Fb &e) { return fb_table(e, {f_obj(0, [&](Fb &g) { return fb_string(g, id); })}); });
        return fb_objs(c, objs);
      };
    };
    struct SegSpec { uint64_t offset; uint32_t length; uint8_t align_exp, compression; uint16_t encryption; };
    static_assert(sizeof(SegSpec) == 16, "fb SegmentSpec struct is 16 bytes");
    std::vector<SegSpec> specs;
    for (const auto &s : segs)
      specs.push_back(SegSpec{s[0], static_cast<uint32_t>(s[1]), static_cast<uint8_t>(s[2]), 0, 0});
    return fb_table(b, {f_obj(0, ids(arrays)), f_obj(1, ids(layouts)),
                        f_obj(2, [specs](Fb &c) { return fb_vec(c, specs.data(), specs.size(), 16, 8); })});
  }));
  auto ps_segment = [](const std::array<uint64_t, 3> &s) {
    return [s](Fb &b) {
      return fb_table(b, {f_u64(0, s[0]), f_u32(1, static_cast<uint32_t>(s[1])), f_u8(2, static_cast<uint8_t>(s[2]))});
    };
  };
  const Bytes ps = fb_finish([&](Fb &b) {
    return fb_table(b, {f_obj(0, ps_segment(dtype_at)), f_obj(1, ps_segment(layout_at)),
                        f_obj(2, ps_segment(stats_at)), f_obj(3, ps_segment(footer_at)),
                        f_obj(4, [&](Fb &c) {  // [PostscriptMetadata{key, segment}]
                          return fb_objs(c, {[&](Fb &e) {
                            return fb_table(e, {f_obj(0, [](Fb &g) { return fb_string(g, "writer"); }),
                                                f_obj(1, ps_segment(writer_at))});
                          }});
                        })});
  });
  if (ps.size() > UINT16_MAX) fail("internal: postscript exceeds u16");
  file.insert(file.end(), ps.begin(), ps.end());
  const uint16_t version = 1, ps_len = static_cast<uint16_t>(ps.size());
  file.insert(file.end(), reinterpret_cast<const uint8_t *>(&version), reinterpret_cast<const uint8_t *>(&version) + 2);
  file.insert(file.end(), reinterpret_cast<const uint8_t *>(&ps_len), reinterpret_cast<const uint8_t *>(&ps_len) + 2);
  file.insert(file.end(), {'V', 'T', 'X', 'F'});
  return file;
}

}  // namespace rugo::vortex::writer
