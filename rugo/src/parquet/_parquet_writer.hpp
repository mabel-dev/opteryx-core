#pragma once
// Parquet WRITER core (Phase 1) for rugo.
//
// Structural inverse of the reader under rugo/src/parquet/. This header is the
// pure-C++ encoder: it works on plain typed buffers + a validity bitmap and
// knows nothing about DrakenVector. The .pyx edge (a later phase) extracts
// those buffers from vectors and calls in here — mirroring how the reader's
// decode core produces DecodedColumn independently of vector construction.
//
// Scope (see docs/PARQUET_WRITER_DESIGN.md, Phase 1):
//   - PLAIN encoding for INT64, DOUBLE, BOOLEAN, BYTE_ARRAY(UTF8 string)
//   - flat columns only (no repetition); nullability via def level 0/1, RLE
//   - single data page (v1) per column chunk; UNCOMPRESSED
//   - one row group (the whole input)
//   - statistics, zstd, decimal/temporal logical types: later phases
//
// HARD REQUIREMENT: output must be readable by PyArrow (and DuckDB). A file
// only rugo can read is a defect.

#include "_thrift_writer.hpp"
#include "page_index_writer.hpp"
#include "_bloom_writer.hpp"
#include "../_writer_pool.hpp"   // shared writer pool: column chunks encode in parallel
#include "../_column_names.hpp"  // shared duplicate-name refusal
#include "../_alp_encode.hpp"     // shared ALP parameter search and per-value test
#include "chunk_sum.hpp"
#include "file_ndv.hpp"
#include "file_mcv.hpp"

#include "core/kmv_sketch.h"  // THE shared KMV sketch (draken, header-only)

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <limits>
#include <new>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#ifdef HAVE_ZSTD
#include "zstd.h"           // canonical vendored copy: third_party/zstd
#endif

// `created_by` footer string. Baked at build time from the package version
// (setup.py passes -DRUGO_PARQUET_CREATED_BY); falls back if unset.
#ifndef RUGO_PARQUET_CREATED_BY
#define RUGO_PARQUET_CREATED_BY "opteryx-rugo"
#endif

namespace rugo_pq_write {

using namespace rugo_alp;

// ---- compression ----
//
// ZSTD is gated on HAVE_ZSTD so the pure-C++ core (and the scratch test) still
// compile and run uncompressed without linking zstd. Requesting zstd in a build
// without it is a hard error — never a silent fallback to uncompressed.
struct ZstdSettings {
  int level;
  int large_min_match;  // for more than 256 KB, where libzstd changes a level's own; 0 = keep that
};

inline std::vector<uint8_t> zstd_compress_block(const std::vector<uint8_t> &src,
                                                ZstdSettings zstd) {
#ifdef HAVE_ZSTD
  size_t bound = ZSTD_compressBound(src.size());
  std::vector<uint8_t> out(bound);
  ZSTD_CCtx *ctx = ZSTD_createCCtx();
  if (ctx == nullptr) throw std::bad_alloc();
  size_t n = ZSTD_CCtx_setParameter(ctx, ZSTD_c_compressionLevel, zstd.level);
  if (!ZSTD_isError(n))
    n = ZSTD_CCtx_setParameter(ctx, ZSTD_c_minMatch,
                               src.size() > (256u << 10) ? zstd.large_min_match : 0);
  if (!ZSTD_isError(n))
    n = ZSTD_compress2(ctx, out.data(), bound, src.data(), src.size());
  ZSTD_freeCCtx(ctx);
  if (ZSTD_isError(n))
    throw std::runtime_error(std::string("parquet writer: zstd compress failed: ") +
                             ZSTD_getErrorName(n));
  out.resize(n);
  return out;
#else
  (void)src;
  (void)zstd;
  throw std::runtime_error(
      "parquet writer: zstd compression requested but built without HAVE_ZSTD");
#endif
}

// ---- compression profile ----
//
// FAST is the default: the write side of CTAS and uploads, where latency is
// the constraint. STORAGE is for the defragmenter, which rewrites bytes that
// are then read many times and can afford to compress slowly.
enum WriteProfile : int32_t {
  PROFILE_FAST = 0,
  PROFILE_STORAGE = 1,
};

// Parquet physical Type enum (parquet.thrift `enum Type`).
enum PType : int32_t {
  PT_BOOLEAN = 0,
  PT_INT32 = 1,
  PT_INT64 = 2,
  PT_FLOAT = 4,
  PT_DOUBLE = 5,
  PT_BYTE_ARRAY = 6,
  PT_FLBA = 7,
};

// Encoding / codec / page / repetition / converted-type enum values.
enum { ENC_PLAIN = 0, ENC_PLAIN_DICTIONARY = 2, ENC_RLE = 3, ENC_DELTA_BINARY_PACKED = 5,
       ENC_RLE_DICTIONARY = 8, ENC_ALP = 10 };
enum { CODEC_UNCOMPRESSED = 0, CODEC_ZSTD = 6 };

// ---- keep-compressed floor ----
//
// A column chunk is stored compressed only when the compressed form is below
// this fraction of the raw bytes; otherwise the raw pages are stored and the
// chunk records CODEC_UNCOMPRESSED. Compression that barely works is the worst
// of both: it costs a full decompression pass on every read for a rounding
// error in bytes, and decompression is 80.5% of parquet read CPU (measured,
// make clickbench-profile 2026-08-11).
//
// 0.95, NOT the 0.85 first proposed. The deciding case is the REMOTE path
// (architect ruling, 2026-08-11), and there the exchange rate is set by the
// ~64 MB/s production GCS ceiling against the decompressor:
//
//     C/64 + R/decomp_rate  <  R/64
//
// which solves to C < 0.96R single-threaded (zstd's worst measured decode,
// 1590 MB/s) and C < 0.998R with parallel decode (40,501 MB/s aggregate at 18
// threads). An 0.85 floor would give away the entire 0.85-0.95 band, where
// compression is still comfortably net-positive remotely. 0.95 keeps that band
// and still rejects the "barely worth it" tail the floor exists for.
//
// Measurements: dev/codec_matrix_bench.cpp, dev/codec_parallel_scaling.cpp
// (both ARM and x86 — ratios are bit-identical across architectures).
inline constexpr double kKeepCompressedFloor = 0.95;

inline bool compressed_clears_floor(size_t compressed_bytes, size_t raw_bytes) {
  return static_cast<double>(compressed_bytes)
       < kKeepCompressedFloor * static_cast<double>(raw_bytes);
}
enum { PAGE_DATA = 0, PAGE_DICTIONARY = 2 };
enum { REP_REQUIRED = 0, REP_OPTIONAL = 1, REP_REPEATED = 2 };
// ConvertedType values (parquet.thrift enum ConvertedType).
enum {
  CONV_UTF8 = 0,
  CONV_LIST = 3,
  CONV_DECIMAL = 5,
  CONV_DATE = 6,
  CONV_TIME_MILLIS = 7,
  CONV_TIME_MICROS = 8,
  CONV_TIMESTAMP_MILLIS = 9,
  CONV_TIMESTAMP_MICROS = 10,
  CONV_UINT_8 = 11,
  CONV_UINT_16 = 12,
  CONV_UINT_32 = 13,
  CONV_UINT_64 = 14,
  CONV_INT_8 = 15,
  CONV_INT_16 = 16,
  CONV_INT_32 = 17,
  CONV_INT_64 = 18,
  CONV_INTERVAL = 21,
};

// Logical-type annotation the writer attaches to a column (drives both the
// ConvertedType and the LogicalType union in the schema). NONE = plain
// physical type.
enum LogicalKindPq {
  LK_NONE = 0,
  LK_DATE,
  LK_TIMESTAMP,
  LK_DECIMAL,
  LK_TIME,
  LK_INTERVAL,
  LK_UUID,      // FLBA(16), the 16 bytes verbatim (network order), UUIDType annotation
  LK_FLOAT16,   // FLBA(2), the IEEE half bits verbatim (little-endian), Float16Type annotation
};

// Parquet TimeUnit union member ids (1=MILLIS, 2=MICROS, 3=NANOS).
enum { TU_MILLIS = 1, TU_MICROS = 2, TU_NANOS = 3 };

// A byte-array value (string / binary). For null rows the slice is ignored.
struct StrSlice {
  const uint8_t *ptr;
  uint32_t len;
};

// A group schema element written before a leaf (see ColumnInput::groups).
struct SchemaGroup {
  std::string name;
  int32_t num_children = 0;
  bool top = false;       // a top-level field
  bool required = false;
  bool variant = false;   // annotated VARIANT
  int32_t field_id = -1;
};

// One column to write. Exactly one of the typed buffers is consulted, chosen
// by `type`. `validity` is a 1-bit-per-row mask (1 = valid); NULL = all valid.
// Buffers hold one entry PER ROW (including null rows — null entries are read
// but not emitted), matching the reader's positional layout.
struct ColumnInput {
  std::string name;
  PType type;
  // SchemaElement.field_id (thrift field 9) — Iceberg's column id; -1 = none
  // written. For an ARRAY, `element_ids[k]` is the id of LIST level k's element
  // (Iceberg's element-id): the nested LIST group named "element" at level k+1,
  // and the leaf for the last. Empty = none written; else array_depth entries.
  int32_t field_id = -1;
  std::vector<int32_t> element_ids;
  bool is_utf8 = false; // BYTE_ARRAY annotated as STRING (ConvertedType UTF8)

  const uint8_t *validity = nullptr; // bit per row, 1=valid; NULL => all valid

  const int32_t *i32 = nullptr;     // DATE32 (days)
  const int64_t *i64 = nullptr;     // INT64 / TIMESTAMP64
  // FLOAT32 is written as parquet FLOAT (4 bytes), NOT widened to DOUBLE.
  // Widening was lossless per value but not per COLUMN: the file then declares
  // float64, so every reader — including opteryx's own schema inference — binds
  // the column at 8 bytes and rugo cannot round-trip a 4-byte float at all.
  const float *f32 = nullptr;
  const double *f64 = nullptr;
  const uint8_t *boolean = nullptr; // one byte per row, 0/1
  const StrSlice *strs = nullptr;   // one per row
  // DECIMAL/DECIMAL128: native-endian unscaled values, `dec_width` bytes each
  // (8 = int64-backed, 16 = int128-backed). Emitted big-endian as FLBA.
  const uint8_t *dec_raw = nullptr;

  // Logical-type annotation.
  LogicalKindPq logical = LK_NONE;
  int dec_width = 0;        // FLBA byte width (== source width)
  int dec_scale = 0;
  int dec_precision = 0;
  int ts_unit = TU_MICROS;  // TIMESTAMP TimeUnit member id
  bool ts_utc = false;      // TIMESTAMP isAdjustedToUTC

  // ---- Draken logical descriptor for kinds parquet CANNOT express ----
  //
  // `logical` above covers every kind parquet has a logical type to map onto
  // (DATE / TIME / TIMESTAMP / DECIMAL / INTERVAL): those survive a round trip
  // through the schema annotation and need nothing more. Draken's IPV4 has no
  // parquet equivalent at all — it is DRAKEN_UINT32 plus a descriptor carried
  // out-of-band on the VectorOwner — so without a side channel it is written as
  // a bare unsigned integer and read back as one: a perfectly well-formed
  // column, wrong type, no error. Measured end to end 2026-08-19.
  //
  // This is the draken LogicalKind ORDINAL (draken/vectors/_vector_bridge.h:
  // 0 NONE, 1 TIMESTAMP, 2 TIME, 3 DECIMAL, 4 VECTOR, 5 IPV4). 0 emits nothing.
  // Only kinds parquet cannot express belong here — annotating a kind the
  // schema already carries would create two sources of truth that can disagree.
  // Value-carrying kinds (unit / precision / dimension) add their own fields to
  // this struct when they are wired; the WIRE format already accommodates them
  // (see write_draken_logical_kv).
  int draken_logical_kind = 0;

  bool bloom = false;       // emit a split-block bloom filter for this column

  // ---- ALP (parquet encoding 10) ----
  // Encode this FLOAT/DOUBLE column's data pages with ALP instead of PLAIN
  // (alp_encode below). ALP is a Preview encoding, and a reader without it cannot
  // read the column at all, so only the "storage" profile sets it unasked. Dictionary pages stay PLAIN (the spec
  // requires it) and a dictionary-encoded chunk's data pages are codes, so only
  // a PLAIN chunk changes. Set on any other type it is a hard error.
  bool alp = false;

  // ---- dictionary encoding ----
  //
  // Two ways a column becomes dictionary-encoded (RLE_DICTIONARY):
  //
  //   1. PRESERVE — the edge already holds a dictionary (the incoming
  //      DrakenVector was dict/constant-shaped). It sets `codes` (one dict
  //      code per logical row; null rows carry an arbitrary in-range code),
  //      `dict_count`, and points the typed buffers (i32/i64/f32/f64/strs) at the
  //      `dict_count` DICTIONARY VALUES rather than per-row values. `codes !=
  //      nullptr` is the discriminator for this mode: encode/stats/bloom then
  //      read value[codes[i]] for logical row i.
  //
  //   2. AUTO-BUILD — the edge holds plain per-row buffers and sets
  //      `dict_enabled`. The encoder hashes the column; if the cardinality is
  //      low enough it builds a dictionary internally, otherwise it falls back
  //      to PLAIN. Never set together with `codes`.
  const uint32_t *codes = nullptr; // per-row dict codes (PRESERVE mode)
  uint32_t dict_count = 0;         // number of dictionary entries
  bool dict_enabled = false;       // attempt AUTO-BUILD for plain buffers

  // ---- integer width/signedness logical annotation ----
  // Parquet's only integer physical types are INT32 and INT64. Every narrower
  // width — and unsignedness at any width — is expressed as an INTEGER(bitWidth,
  // isSigned) LogicalType annotation over the next physical type up that holds
  // it: int8/int16/uint8/uint16/uint32 ride on INT32, uint64 on INT64. The
  // stored bits are the plain signed reinterpret (lossless), so nothing changes
  // in the value encoders — only the schema gains the annotation, and a
  // conformant reader (PyArrow/DuckDB/Polars/rugo) recovers the declared type.
  //
  // `int_bit_width` is 8/16/32/64 and, with `is_unsigned`, selects the
  // annotation; 0 means emit none. For a scalar column it annotates the column,
  // for an ARRAY it annotates the leaf `element`.
  //
  // INT32 and INT64 are deliberately left un-annotated (int_bit_width == 0):
  // the physical type alone already says exactly that, which is what PyArrow
  // and parquet-mr emit. Readers must therefore treat a bare physical INT32 as
  // a 32-bit signed column, not widen it.
  //
  // NOTE: when `is_unsigned`, values at or above the signed midpoint occupy
  // NEGATIVE physical slots. Anything that ORDERS those slots (column
  // statistics, sorted dictionaries) must compare them as unsigned or it will
  // record a wrong min/max — see compute_stats and build_dict_column.
  bool is_unsigned = false;
  int int_bit_width = 0;

  // ---- ARRAY (LIST) columns ----
  // When `is_array`, this column is a list nested `array_depth` levels deep
  // (1 = list<scalar>, 2 = list<list<scalar>>). The leaf element values live in
  // the typed buffers above (i32/i64/f32/f64/boolean/strs), holding only the
  // num_elements PRESENT elements in order; `elem_type`/`elem_is_utf8` describe
  // the leaf. `rep_levels`/`def_levels` hold `num_levels` entries under the
  // all-nullable nesting scheme (max_rep == array_depth, max_def ==
  // 2*array_depth + 1). `is_unsigned`/`int_bit_width` (above), when set,
  // annotate the leaf element's declared width/signedness — the leaf is stored
  // at its OWN physical width (INT8/16/32 and UINT8/16/32 on physical INT32,
  // INT64/UINT64 on INT64, FLOAT32 on FLOAT), exactly like a scalar column.
  bool is_array = false;
  int array_depth = 1;
  PType elem_type = PT_INT64;
  bool elem_is_utf8 = false;
  const uint8_t *rep_levels = nullptr;
  const uint8_t *def_levels = nullptr;
  size_t num_levels = 0;
  size_t num_elements = 0;
  // Row-group splitting for arrays: rep/def levels and flat element values are
  // NOT one-per-row (a row can expand into 0, 1, or many level/element entries
  // via nesting/repetition), so a row-group's [rg_start, rg_start+rg_rows)
  // window can't be pointer-sliced the way scalar per-row buffers are. These
  // two arrays (size num_rows+1, monotonic) give, for each row, the starting
  // index into rep_levels/def_levels and into the flat element buffer
  // respectively — row r's levels are [row_level_offsets[r], row_level_offsets
  // [r+1]) and its elements are [row_element_offsets[r], row_element_offsets
  // [r+1]). Built once by the caller while it constructs rep_levels/def_levels/
  // the elem_* buffers (it already walks rows in order to do so).
  const uint32_t *row_level_offsets = nullptr;
  const uint32_t *row_element_offsets = nullptr;
  // FINITE_VECTOR(vector_dim) when > 0 (draken VECTOR_FP16): array_depth 1,
  // a REQUIRED FLBA(2) FLOAT16 leaf in dec_raw (dec_width 2, logical
  // LK_FLOAT16), so max_def is 2 not 3 (array_max_def). Every non-null row
  // holds exactly vector_dim elements; the caller enforces that and finiteness.
  int32_t vector_dim = 0;
  // The same vectors as a plain LIST of REQUIRED FLOAT (elem_type PT_FLOAT, f32): for a
  // table format with no vector type, whose readers would refuse a FINITE_VECTOR.
  bool vector_as_list = false;

  // ---- a leaf of a group column (a shredded VARIANT, variant_columns.hpp) ----
  // `path` is the leaf's path_in_schema from the top-level field down; empty for
  // every other column. `groups` are the group schema elements written just
  // before this leaf (a group opens at its first leaf). `levels` holds ONE
  // definition level per row, at most `max_def`; a row holds a value exactly
  // when its level is max_def, which `validity` says too, so the value encoders
  // and statistics need nothing new. `name` is the dotted path.
  std::vector<std::string> path;
  std::vector<SchemaGroup> groups;
  bool leaf_required = false;
  const uint8_t *levels = nullptr;
  int max_def = 1;

  // ---- clustering / sort-order hint ----
  // Caller-supplied assertion that this column's values, within each row
  // group written from this ColumnInput, are already ordered. Written
  // verbatim into RowGroup.sorting_columns (parquet.thrift SortingColumn)
  // with NO verification by the writer — the caller (e.g. compaction merging
  // pre-sorted runs) is the source of truth. A wrong hint produces a wrong
  // footer claim; see the reader's created_by trust gate in metadata.cpp,
  // which only believes sorting_columns from files rugo itself wrote.
  bool sorted_hint = false;
  bool sorted_descending = false;
  bool sorted_nulls_first = false;
};

// Max definition level of an ARRAY leaf: all-nullable nesting is 2*depth + 1;
// a FINITE_VECTOR's element is REQUIRED, which drops the leaf's own +1.
inline int array_max_def(const ColumnInput &col) {
  return 2 * col.array_depth + (col.vector_dim > 0 ? 0 : 1);
}

// Minimum bit width to hold values in [0, maxval]. bit_width(0)=0, (1)=1,
// (2)=2, (5)=3. Used for RLE level packing of rep/def streams.
inline int level_bit_width(uint32_t maxval) {
  int bw = 0;
  while (maxval) { bw++; maxval >>= 1; }
  return bw;
}

// ---- compression policy ----
//
// The zstd level is chosen PER COLUMN from its physical type; callers pick a
// profile, never a level. Measured on ClickBench with
// dev/rugo_parquet_codec_bench.cpp (10M rows, interleaved rounds): BYTE_ARRAY
// is the only physical type that responds to level — 4 -> 7 buys 13.7% on the
// string columns, but only ~2% on INT32/INT64 for 2-3x the compress time, and
// high-cardinality integers (WatchID) are incompressible at EVERY level. So
// numerics stay at 4 in both profiles and only the string level moves; a
// blanket level 7 costs 14% more compress time than "strings 7, ints 4" for
// 1.2% fewer bytes.
//
// Storage strings of more than 256 KB also take a minimum match of 6, not level
// 7's own 5: fewer, longer matches decode 5-6% faster and come out 1-2% smaller
// (ClickBench and TPC-H lineitem text, M5, 2026-12-27). Smaller ones can grow by
// 3%, dictionary codes by 3-12%, and numbers and level 4 strings grow too, so
// none of those take it.
inline ZstdSettings zstd_settings_for(const ColumnInput &col, int profile) {
  const PType t = col.is_array ? col.elem_type : col.type;
  if (t == PT_BYTE_ARRAY && profile == PROFILE_STORAGE) return {7, 6};
  return {4, 0};
}

// ---- small endian helpers ----

inline void put_u32_le(std::vector<uint8_t> &b, uint32_t v) {
  b.push_back((uint8_t)(v & 0xFF));
  b.push_back((uint8_t)((v >> 8) & 0xFF));
  b.push_back((uint8_t)((v >> 16) & 0xFF));
  b.push_back((uint8_t)((v >> 24) & 0xFF));
}

inline void put_u64_le(std::vector<uint8_t> &b, uint64_t v) {
  for (int i = 0; i < 8; i++) {
    b.push_back((uint8_t)(v & 0xFF));
    v >>= 8;
  }
}

inline void put_varint(std::vector<uint8_t> &b, uint64_t v) {
  while (v >= 0x80) {
    b.push_back((uint8_t)v | 0x80);
    v >>= 7;
  }
  b.push_back((uint8_t)v);
}

inline bool is_valid(const uint8_t *validity, size_t i) {
  return validity == nullptr || (validity[i >> 3] >> (i & 7)) & 1;
}

// RLE/bit-packing-hybrid encode of `n` definition/repetition levels at the
// given bit width (run-length form; value stored in ceil(bit_width/8) bytes,
// = 1 for bit widths up to 8). Used for array rep/def levels (rep bw=1, def
// bw=2 for the 3-level LIST encoding).
inline std::vector<uint8_t> encode_levels_rle(const uint8_t *levels, size_t n,
                                              int bit_width) {
  std::vector<uint8_t> out;
  int value_bytes = (bit_width + 7) / 8;
  size_t i = 0;
  while (i < n) {
    uint8_t v = levels[i];
    size_t run = 1;
    while (i + run < n && levels[i + run] == v)
      run++;
    put_varint(out, (uint64_t)run << 1); // low bit 0 => RLE run
    for (int b = 0; b < value_bytes; b++)
      out.push_back((uint8_t)((v >> (8 * b)) & 0xFF));
    i += run;
  }
  return out;
}

// Append a `width`-byte big-endian copy of a native-endian (little-endian
// target) unscaled decimal value. Targets are all little-endian, so this is a
// byte reversal; sign is preserved because width == source width.
inline void put_be_from_le(std::vector<uint8_t> &out, const uint8_t *le,
                           int width) {
  for (int k = width - 1; k >= 0; k--)
    out.push_back(le[k]);
}

// ---- definition levels (max def level = 1, bit width 1) ----
//
// RLE/bit-packing hybrid. At bit width 1 a bit-packed run IS the validity bitmap,
// so the page is walked in whole validity bytes (groups of 8 levels): a long
// stretch of all-valid or all-null bytes becomes an RLE run, everything between
// is copied through as one bit-packed run. Staying on byte boundaries means only
// the page's final group can need padding, the one place padding is legal (see
// encode_dict_indices).
//
// A page of one repeated level is always ONE RLE run, however short: the reader's
// all-present fast path (LevelStreamIsSingleRunOf) recognises only that form.
inline std::vector<uint8_t> encode_def_levels(const uint8_t *validity,
                                              size_t num_rows) {
  // An RLE run costs 2-4 bytes, plus a new header for the literal after it.
  constexpr size_t kMinRleGroups = 8;
  std::vector<uint8_t> out;
  if (num_rows == 0) return out;
  auto emit_rle = [&](size_t run, uint8_t level) {
    put_varint(out, (uint64_t)run << 1); // low bit 0 => RLE run
    out.push_back(level);
  };
  if (validity == nullptr) {
    emit_rle(num_rows, 1);
    return out;
  }

  const size_t groups = (num_rows + 7) / 8;
  // Bits past num_rows in the last validity byte are not ours to read.
  const uint8_t tail_mask = (uint8_t)(0xFFu >> (groups * 8 - num_rows));
  auto group_is = [&](size_t g, uint8_t fill) {
    const uint8_t mask = (g + 1 == groups) ? tail_mask : 0xFF;
    return ((validity[g] ^ fill) & mask) == 0;
  };
  auto emit_bitpacked = [&](size_t from, size_t to) {
    if (from == to) return;
    put_varint(out, ((uint64_t)(to - from) << 1) | 1u); // low bit 1 => bit-packed
    out.insert(out.end(), validity + from, validity + to);
    if (to == groups) out.back() &= tail_mask;
  };

  size_t literal = 0; // first group not yet emitted
  size_t g = 0;
  while (g < groups) {
    const uint8_t fill = (validity[g] & 1) ? 0xFF : 0x00;
    size_t end = g;
    while (end < groups && group_is(end, fill)) end++;
    const size_t run = end - g;
    if (run >= kMinRleGroups || run == groups) {
      emit_bitpacked(literal, g);
      emit_rle(std::min(run * 8, num_rows - g * 8), fill & 1);
      literal = end;
    }
    g = run > 0 ? end : g + 1;
  }
  emit_bitpacked(literal, groups);
  return out;
}

// A data page's definition levels for rows [start, start + count) of a scalar
// column: a group leaf's own levels, else the validity bit.
inline std::vector<uint8_t> page_def_levels(const ColumnInput &col, size_t start,
                                            size_t count) {
  if (col.levels)
    return encode_levels_rle(col.levels + start, count,
                             level_bit_width((uint32_t)col.max_def));
  return encode_def_levels(col.validity ? col.validity + (start >> 3) : nullptr, count);
}

// ---- PLAIN value encoders (non-null values only) ----

// PLAIN is little-endian, and so is every target (ARM64, x86-64, RISC-V), so a
// fixed-width value's in-memory bytes ARE its PLAIN bytes.
static_assert(__BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__,
              "parquet writer: PLAIN encoding copies native little-endian bytes");

// Fixed-width PLAIN: the present values' bytes, appended with the output sized
// once (no per-byte push_back). No validity mask = one contiguous copy.
template <size_t W>
inline void encode_fixed_plain(const uint8_t *src, const uint8_t *validity,
                               size_t num_rows, std::vector<uint8_t> &out) {
  if (validity == nullptr) {
    out.insert(out.end(), src, src + num_rows * W);
    return;
  }
  size_t present = 0;
  for (size_t i = 0; i < num_rows; i++)
    present += is_valid(validity, i);
  size_t at = out.size();
  out.resize(at + present * W);
  uint8_t *dst = out.data() + at;
  for (size_t i = 0; i < num_rows; i++)
    if (is_valid(validity, i)) {
      std::memcpy(dst, src + i * W, W);
      dst += W;
    }
}

inline void encode_values(const ColumnInput &col, size_t num_rows,
                          std::vector<uint8_t> &out) {
  switch (col.type) {
  case PT_INT32:
    encode_fixed_plain<4>((const uint8_t *)col.i32, col.validity, num_rows, out);
    break;
  case PT_FLOAT:
    encode_fixed_plain<4>((const uint8_t *)col.f32, col.validity, num_rows, out);
    break;
  case PT_INT64:
    encode_fixed_plain<8>((const uint8_t *)col.i64, col.validity, num_rows, out);
    break;
  case PT_DOUBLE:
    encode_fixed_plain<8>((const uint8_t *)col.f64, col.validity, num_rows, out);
    break;
  case PT_BOOLEAN: {
    // bit-pack non-null values, LSB-first.
    uint8_t cur = 0;
    int nbits = 0;
    for (size_t i = 0; i < num_rows; i++) {
      if (!is_valid(col.validity, i))
        continue;
      if (col.boolean[i])
        cur |= (uint8_t)(1 << nbits);
      if (++nbits == 8) {
        out.push_back(cur);
        cur = 0;
        nbits = 0;
      }
    }
    if (nbits > 0)
      out.push_back(cur);
    break;
  }
  case PT_BYTE_ARRAY: {
    // 4-byte length + payload per present value, output sized once.
    size_t total = 0;
    for (size_t i = 0; i < num_rows; i++)
      if (is_valid(col.validity, i))
        total += 4u + (size_t)col.strs[i].len;
    size_t at = out.size();
    out.resize(at + total);
    uint8_t *dst = out.data() + at;
    for (size_t i = 0; i < num_rows; i++)
      if (is_valid(col.validity, i)) {
        const StrSlice &s = col.strs[i];
        std::memcpy(dst, &s.len, 4);
        if (s.len) std::memcpy(dst + 4, s.ptr, s.len);
        dst += 4u + s.len;
      }
    break;
  }
  case PT_FLBA:
    // DECIMAL: big-endian unscaled value. INTERVAL: 12 bytes verbatim (the
    // edge already laid them out as 3 little-endian uint32 months/days/millis).
    for (size_t i = 0; i < num_rows; i++)
      if (is_valid(col.validity, i)) {
        const uint8_t *p = col.dec_raw + (size_t)i * col.dec_width;
        if (col.logical == LK_INTERVAL || col.logical == LK_UUID || col.logical == LK_FLOAT16)
          out.insert(out.end(), p, p + col.dec_width);
        else
          put_be_from_le(out, p, col.dec_width);
      }
    break;
  default:
    throw std::runtime_error("parquet writer: unsupported physical type");
  }
}

// ---- ALP encoding (parquet-format AlpEncoding.md) ----
//
// The page is a 7-byte header, a uint32 offset per vector, then the vectors;
// each vector is (exponent, factor, exception count), (frame of reference, bit
// width), the FOR deltas bit-packed LSB-first, then the exceptions' positions
// and raw values. Only the layout and the decode are normative: a value is an
// exception whenever `encoded * 10^f * 10^-e`, computed exactly as every
// reader must, does not give back its bits — so the parameter search below
// affects size, never correctness.
//
// The parameter search and the per-value test live in ../_alp_encode.hpp (shared with the
// Vortex writer).

// Append `n` values of `bit_width` bits, LSB-first, zero-padded to a byte.
template <typename U>
inline void alp_pack(const U *vals, size_t n, uint32_t bit_width, std::vector<uint8_t> &out) {
  if (bit_width == 0) return;
  size_t at = out.size();
  out.resize(at + (n * bit_width + 7) / 8);
  uint8_t *p = out.data() + at;
  unsigned __int128 acc = 0;
  uint32_t fill = 0;
  for (size_t i = 0; i < n; ++i) {
    acc |= (unsigned __int128)vals[i] << fill;
    fill += bit_width;
    while (fill >= 8) {
      *p++ = (uint8_t)acc;
      acc >>= 8;
      fill -= 8;
    }
  }
  if (fill > 0) *p = (uint8_t)acc;
}

// One vector of `count` values under (e, f), appended to `out`.
template <typename F>
inline void alp_encode_vector(const F *v, size_t count, AlpPair p, std::vector<uint8_t> &out) {
  using S = typename AlpWriteTraits<F>::Signed;
  using U = typename AlpWriteTraits<F>::Unsigned;
  S enc[kAlpVectorSize];
  uint16_t exc_pos[kAlpVectorSize];
  size_t num_exc = 0;
  bool have_first = false;
  S first = 0;
  for (size_t i = 0; i < count; ++i) {
    if (alp_encode_value(v[i], p.e, p.f, enc[i])) {
      if (!have_first) { first = enc[i]; have_first = true; }
    } else {
      exc_pos[num_exc++] = (uint16_t)i;
    }
  }
  // Exceptions take the first encodable value as a placeholder so they do not
  // widen the frame of reference.
  for (size_t k = 0; k < num_exc; ++k) enc[exc_pos[k]] = first;
  S lo = count ? enc[0] : 0, hi = lo;
  for (size_t i = 1; i < count; ++i) { lo = std::min(lo, enc[i]); hi = std::max(hi, enc[i]); }
  const uint32_t bit_width = alp_bit_width((uint64_t)((U)hi - (U)lo));
  U deltas[kAlpVectorSize];
  for (size_t i = 0; i < count; ++i) deltas[i] = (U)enc[i] - (U)lo;

  out.push_back(p.e);
  out.push_back(p.f);
  out.push_back((uint8_t)num_exc);
  out.push_back((uint8_t)(num_exc >> 8));
  const U frame = (U)lo;
  const uint8_t *fb = reinterpret_cast<const uint8_t *>(&frame);
  out.insert(out.end(), fb, fb + sizeof(U));
  out.push_back((uint8_t)bit_width);
  alp_pack(deltas, count, bit_width, out);
  for (size_t k = 0; k < num_exc; ++k) {
    out.push_back((uint8_t)exc_pos[k]);
    out.push_back((uint8_t)(exc_pos[k] >> 8));
  }
  for (size_t k = 0; k < num_exc; ++k) {
    const uint8_t *vb = reinterpret_cast<const uint8_t *>(v + exc_pos[k]);
    out.insert(out.end(), vb, vb + sizeof(F));
  }
}

// ALP page body for the present values of `src` (one bit per row in `validity`).
template <typename F>
inline void alp_encode(const F *src, const uint8_t *validity, size_t num_rows,
                       std::vector<uint8_t> &out) {
  std::vector<F> present;
  const F *v = src;
  size_t n = num_rows;
  if (validity != nullptr) {
    present.reserve(num_rows);
    for (size_t i = 0; i < num_rows; i++)
      if (is_valid(validity, i)) present.push_back(src[i]);
    v = present.data();
    n = present.size();
  }
  if (n > (size_t)INT32_MAX)
    throw std::runtime_error("parquet writer: ALP page holds more than INT32_MAX values");

  out.push_back(0);  // compression_mode: ALP
  out.push_back(0);  // integer_encoding: FOR + bit-packing
  out.push_back((uint8_t)kAlpLogVectorSize);
  put_u32_le(out, (uint32_t)n);
  const size_t num_vectors = (n + kAlpVectorSize - 1) / kAlpVectorSize;
  const size_t offsets_at = out.size();
  out.resize(offsets_at + num_vectors * 4);
  if (n == 0) return;

  const std::vector<AlpPair> preset = alp_page_preset(v, n);
  for (size_t vec = 0; vec < num_vectors; ++vec) {
    const size_t start = vec * kAlpVectorSize;
    const size_t count = std::min(kAlpVectorSize, n - start);
    AlpPair p = preset[0];
    if (preset.size() > 1) {
      const size_t stride = alp_sample_stride(count, kAlpVectorSampleValues);
      const size_t sn = (count + stride - 1) / stride;
      uint64_t best = UINT64_MAX;
      for (const AlpPair &c : preset) {
        const uint64_t bits = alp_estimate_bits(v + start, sn, stride, c.e, c.f);
        if (bits < best) { best = bits; p = c; }
      }
    }
    const uint32_t off = (uint32_t)(out.size() - offsets_at);
    std::memcpy(out.data() + offsets_at + vec * 4, &off, 4);
    alp_encode_vector(v + start, count, p, out);
  }
}

// Present values of a FLOAT/DOUBLE column as an ALP page body.
inline void encode_values_alp(const ColumnInput &col, size_t num_rows,
                              std::vector<uint8_t> &out) {
  if (col.type == PT_FLOAT) alp_encode(col.f32, col.validity, num_rows, out);
  else if (col.type == PT_DOUBLE) alp_encode(col.f64, col.validity, num_rows, out);
  else throw std::runtime_error("parquet writer: ALP applies to FLOAT and DOUBLE columns only "
                                "(column '" + col.name + "')");
}

// The ALP gate. A chunk that asks for ALP keeps it only when it takes fewer bytes than PLAIN;
// otherwise its pages are PLAIN. "fast" counts both sides before compression, as the dictionary
// gate does. "storage" counts what the chunk would store (after zstd and the keep floor), because a
// smaller ALP body can compress to a larger one. It is set on the per-row-group views, which the
// pages and the footer both read, so the declared encoding always matches the pages.
inline void gate_alp_column(ColumnInput &c, size_t rg_rows, int profile) {
  ColumnInput values = c;
  size_t n = rg_rows, present = rg_rows;
  if (c.is_array) {
    values.type = c.elem_type;
    values.validity = nullptr;
    n = present = c.num_elements;
  } else if (c.validity) {
    present = 0;
    for (size_t r = 0; r < n; r++) present += is_valid(c.validity, r);
  }
  std::vector<uint8_t> body;
  encode_values_alp(values, n, body);
  if (profile != PROFILE_STORAGE) {
    c.alp = body.size() < present * (values.type == PT_FLOAT ? 4 : 8);
    return;
  }
  const ZstdSettings zstd = zstd_settings_for(c, profile);
  auto stored = [&](const std::vector<uint8_t> &raw) {
    const size_t compressed = zstd_compress_block(raw, zstd).size();
    return compressed_clears_floor(compressed, raw.size()) ? compressed : raw.size();
  };
  std::vector<uint8_t> plain;
  encode_values(values, n, plain);
  c.alp = stored(body) < stored(plain);
}

// One row group's sliced columns, for the gate to settle.
struct AlpGateJob {
  std::vector<ColumnInput> *cols;
  size_t rows;
};

// Gate every ALP column of `jobs` (a block) at once on the writer pool: the storage gate compresses.
inline void gate_alp(const std::vector<AlpGateJob> &jobs, int profile) {
  std::vector<std::future<void>> futs;
  for (const AlpGateJob &j : jobs)
    for (ColumnInput &c : *j.cols) {
      if (!c.alp || c.codes) continue;  // a PRESERVE-dict chunk's pages are codes
      futs.push_back(rugo_writer::pool().submit_task(
          [&c, rows = j.rows, profile]() { gate_alp_column(c, rows, profile); }));
    }
  for (std::future<void> &f : futs) f.wait();
  for (std::future<void> &f : futs) f.get();
}

// ---- DELTA_BINARY_PACKED (non-dictionary INT32/INT64 chunks) ----
//
// Spec shape: header <block=128><miniblocks=4><count><zigzag first value>, then
// per block <zigzag min delta><4 bit widths><4 x 32 values bit-packed LSB-first>;
// miniblocks past the last value keep a zero width and carry no body. Deltas
// wrap in the column's own width (U), which the reader's int64-sum-then-cast
// reproduces.
inline bool delta_eligible(const ColumnInput &col) {
  return !col.is_array && !col.alp && (col.type == PT_INT32 || col.type == PT_INT64);
}

inline void put_uleb128(std::vector<uint8_t> &out, uint64_t v) {
  while (v >= 0x80) { out.push_back((uint8_t)(v | 0x80)); v >>= 7; }
  out.push_back((uint8_t)v);
}

template <typename T, typename U>
inline void delta_encode(const T *v, const uint8_t *validity, size_t num_rows,
                         std::vector<uint8_t> &out) {
  constexpr size_t kBlock = 128, kMini = 4, kPerMini = 32;
  std::vector<T> vals;
  vals.reserve(num_rows);
  for (size_t i = 0; i < num_rows; i++)
    if (is_valid(validity, i)) vals.push_back(v[i]);
  const size_t n = vals.size();
  auto zigzag = [](int64_t x) { return ((uint64_t)x << 1) ^ (uint64_t)(x >> 63); };
  put_uleb128(out, kBlock);
  put_uleb128(out, kMini);
  put_uleb128(out, n);
  put_uleb128(out, zigzag(n ? (int64_t)vals[0] : 0));

  U deltas[kBlock];
  for (size_t start = 1; start < n; start += kBlock) {
    const size_t cnt = std::min(kBlock, n - start);
    T min_d = std::numeric_limits<T>::max();
    for (size_t j = 0; j < cnt; j++) {
      const U d = (U)vals[start + j] - (U)vals[start + j - 1];
      deltas[j] = d;
      if ((T)d < min_d) min_d = (T)d;
    }
    for (size_t j = 0; j < cnt; j++) deltas[j] -= (U)min_d;
    for (size_t j = cnt; j < kBlock; j++) deltas[j] = 0;
    put_uleb128(out, zigzag((int64_t)min_d));

    uint8_t widths[kMini];
    for (size_t m = 0; m < kMini; m++) {
      U acc = 0;
      for (size_t j = m * kPerMini; j < (m + 1) * kPerMini; j++) acc |= deltas[j];
      widths[m] = acc ? (uint8_t)(64 - __builtin_clzll((uint64_t)acc)) : 0;
    }
    out.insert(out.end(), widths, widths + kMini);

    for (size_t m = 0; m < kMini && m * kPerMini < cnt; m++) {
      const unsigned w = widths[m];
      if (w == 0) continue;
      const size_t at = out.size();
      out.resize(at + 4 * w);  // 32 values * w bits / 8
      uint8_t *dst = out.data() + at;
      unsigned __int128 bits = 0;
      unsigned nbits = 0;
      for (size_t j = m * kPerMini; j < (m + 1) * kPerMini; j++) {
        bits |= (unsigned __int128)(uint64_t)deltas[j] << nbits;
        nbits += w;
        while (nbits >= 8) { *dst++ = (uint8_t)bits; bits >>= 8; nbits -= 8; }
      }
    }
  }
}

inline void encode_values_delta(const ColumnInput &col, size_t num_rows,
                                std::vector<uint8_t> &out) {
  if (col.type == PT_INT32) delta_encode<int32_t, uint32_t>(col.i32, col.validity, num_rows, out);
  else if (col.type == PT_INT64) delta_encode<int64_t, uint64_t>(col.i64, col.validity, num_rows, out);
  else throw std::runtime_error("parquet writer: DELTA_BINARY_PACKED applies to INT32 and INT64 "
                                "columns only (column '" + col.name + "')");
}

// The encoding of a non-dictionary chunk's data pages.
inline int32_t data_page_encoding(const ColumnInput &col) {
  if (col.alp) return ENC_ALP;
  return delta_eligible(col) ? ENC_DELTA_BINARY_PACKED : ENC_PLAIN;
}

// ---- column statistics ----
//
// min_value/max_value are PLAIN-encoded (same byte layout as page values) so
// readers decode them the same way. Ordering MUST match the reader's pruning
// comparison: signed for ints, IEEE for doubles (NaN ignored), unsigned-byte
// lexicographic for strings. We emit fields 5/6 (+null_count) and a
// TypeDefinedOrder column_orders entry so the v2 stats are trusted.
struct ColumnStats {
  bool has_minmax = false;
  std::vector<uint8_t> min_bytes;
  std::vector<uint8_t> max_bytes;
  int64_t null_count = 0;
  // Hash-derived NDV (distinct non-null values), set only for bloom-eligible
  // columns where the bloom build already computes it for free. -1 = not
  // present. Hash-distinct, so a collision (xxhash64, vanishingly rare at these
  // counts) would undercount — same hash-only equality basis as the bloom.
  int64_t distinct_count = -1;
  // Exact sum of the chunk's non-null values — integer columns only (see
  // chunk_sum.hpp). Written as the chunk's `rugo.sum` key_value_metadata entry.
  bool has_sum = false;
  __int128 sum = 0;
  // SizeStatistics.unencoded_byte_array_data_bytes: summed length of the
  // chunk's present BYTE_ARRAY values, length prefixes excluded. -1 = not a
  // BYTE_ARRAY column.
  int64_t unencoded_ba_bytes = -1;
  // min_bytes / max_bytes ARE the chunk's min / max. Always true for bounds
  // this writer computes; the patch path carries a source file's flags, whose
  // bounds may already be truncated. write_column_chunk ANDs in its own cut.
  bool min_exact = true;
  bool max_exact = true;
};

// Does this column chunk get a `rugo.sum`? A scalar INT32/INT64 chunk with no
// logical annotation beyond an integer width/sign one (chunk_sum.hpp).
inline bool chunk_has_sum(const ColumnInput &col) {
  return !col.is_array && col.path.empty() && col.logical == LK_NONE &&
         (col.type == PT_INT32 || col.type == PT_INT64);
}

// unsigned-byte lexicographic compare (memcmp + shorter-is-smaller tiebreak),
// matching how the reader (Python bytes) orders BYTE_ARRAY stats.
inline bool str_lt(const StrSlice &a, const StrSlice &b) {
  uint32_t n = a.len < b.len ? a.len : b.len;
  int c = (n == 0) ? 0 : std::memcmp(a.ptr, b.ptr, n);
  if (c != 0)
    return c < 0;
  return a.len < b.len;
}

// Null rows among the first `num_rows` logical rows. The one counter: compute_stats
// reports it, and a chunk written with statistics off still needs it to size its
// dictionary decision.
inline int64_t count_nulls(const ColumnInput &col, size_t num_rows) {
  int64_t nulls = 0;
  for (size_t i = 0; i < num_rows; i++)
    if (!is_valid(col.validity, i))
      nulls++;
  return nulls;
}

// `with_sum`: false for the page index's per-page bounds, which never carry a
// sum — only chunk statistics do.
inline ColumnStats compute_stats(const ColumnInput &col, size_t num_rows,
                                 bool with_sum = true) {
  ColumnStats st;
  st.null_count = count_nulls(col, num_rows);

  // PRESERVE mode: typed buffers hold dict values; logical row i reads
  // value[codes[i]]. Plain/auto-build: codes==nullptr => value[i].
  const uint32_t *codes = col.codes;

  switch (col.type) {
  // Integer min/max are compared in the column's DECLARED domain, not the
  // physical slot's. An unsigned column at or above the signed midpoint sits in
  // a negative slot, so a signed compare would report a wrong min/max and a
  // reader doing sound unsigned pruning could skip a row group that holds
  // matching rows. Both branches emit the same PLAIN bytes either way — only
  // WHICH value wins changes.
  case PT_INT32: {
    bool any = false;
    int32_t lo = 0, hi = 0;
    const bool want_sum = with_sum && chunk_has_sum(col);
    __int128 total = 0;
    for (size_t i = 0; i < num_rows; i++) {
      if (!is_valid(col.validity, i))
        continue;
      int32_t v = col.i32[codes ? codes[i] : i];
      if (want_sum)
        total += col.is_unsigned ? (__int128)(uint32_t)v : (__int128)v;
      if (!any) { lo = hi = v; any = true; }
      else if (col.is_unsigned) {
        if ((uint32_t)v < (uint32_t)lo) lo = v;
        if ((uint32_t)v > (uint32_t)hi) hi = v;
      } else {
        if (v < lo) lo = v;
        if (v > hi) hi = v;
      }
    }
    if (any) {
      st.has_minmax = true;
      put_u32_le(st.min_bytes, (uint32_t)lo);
      put_u32_le(st.max_bytes, (uint32_t)hi);
    }
    st.has_sum = want_sum;
    st.sum = total;
    break;
  }
  case PT_INT64: {
    bool any = false;
    int64_t lo = 0, hi = 0;
    const bool want_sum = with_sum && chunk_has_sum(col);
    __int128 total = 0;
    for (size_t i = 0; i < num_rows; i++) {
      if (!is_valid(col.validity, i))
        continue;
      int64_t v = col.i64[codes ? codes[i] : i];
      if (want_sum)
        total += col.is_unsigned ? (__int128)(uint64_t)v : (__int128)v;
      if (!any) {
        lo = hi = v;
        any = true;
      } else if (col.is_unsigned) {
        if ((uint64_t)v < (uint64_t)lo) lo = v;
        if ((uint64_t)v > (uint64_t)hi) hi = v;
      } else {
        if (v < lo) lo = v;
        if (v > hi) hi = v;
      }
    }
    if (any) {
      st.has_minmax = true;
      put_u64_le(st.min_bytes, (uint64_t)lo);
      put_u64_le(st.max_bytes, (uint64_t)hi);
    }
    st.has_sum = want_sum;
    st.sum = total;
    break;
  }
  case PT_FLBA: { // DECIMAL: numeric min/max of the unscaled value, BE-encoded
    if (col.logical == LK_INTERVAL)
      break; // parquet INTERVAL has UNKNOWN sort order — emit null_count only
    if (col.logical == LK_UUID) {
      // UUID sorts as UNSIGNED bytes (parquet's FLBA type-defined order), which is
      // also the type's own order; the stats ARE the stored bytes.
      const uint8_t *lo = nullptr, *hi = nullptr;
      for (size_t i = 0; i < num_rows; i++) {
        if (!is_valid(col.validity, i))
          continue;
        const uint8_t *p = col.dec_raw + i * col.dec_width;
        if (lo == nullptr || std::memcmp(p, lo, col.dec_width) < 0) lo = p;
        if (hi == nullptr || std::memcmp(p, hi, col.dec_width) > 0) hi = p;
      }
      if (lo != nullptr) {
        st.has_minmax = true;
        st.min_bytes.assign(lo, lo + col.dec_width);
        st.max_bytes.assign(hi, hi + col.dec_width);
      }
      break;
    }
    // lo_i / hi_i index the VALUE buffer (a dictionary slot in PRESERVE /
    // auto-dict mode), not the logical row.
    bool any = false;
    __int128 lo = 0, hi = 0;
    size_t lo_i = 0, hi_i = 0;
    for (size_t i = 0; i < num_rows; i++) {
      if (!is_valid(col.validity, i))
        continue;
      const size_t vi = codes ? codes[i] : i;
      const uint8_t *p = col.dec_raw + vi * col.dec_width;
      __int128 v = 0;
      if (col.dec_width == 8) {
        int64_t t;
        std::memcpy(&t, p, 8);
        v = t;
      } else {
        std::memcpy(&v, p, 16); // dec_width == 16
      }
      if (!any) { lo = hi = v; lo_i = hi_i = vi; any = true; }
      else {
        if (v < lo) { lo = v; lo_i = vi; }
        if (v > hi) { hi = v; hi_i = vi; }
      }
    }
    if (any) {
      st.has_minmax = true;
      put_be_from_le(st.min_bytes, col.dec_raw + lo_i * col.dec_width,
                     col.dec_width);
      put_be_from_le(st.max_bytes, col.dec_raw + hi_i * col.dec_width,
                     col.dec_width);
    }
    break;
  }
  case PT_FLOAT: {
    // Same rules as PT_DOUBLE below, at binary32 width: NaN excluded from
    // min/max (parquet spec), bytes written little-endian at the PHYSICAL
    // width — a 4-byte column whose stats carry 8 bytes is unreadable.
    bool any = false;
    float lo = 0, hi = 0;
    for (size_t i = 0; i < num_rows; i++) {
      if (!is_valid(col.validity, i))
        continue;
      float v = col.f32[codes ? codes[i] : i];
      if (v != v) // skip NaN (parquet: NaN excluded from min/max)
        continue;
      if (!any) {
        lo = hi = v;
        any = true;
      } else {
        if (v < lo) lo = v;
        if (v > hi) hi = v;
      }
    }
    if (any) {
      st.has_minmax = true;
      uint32_t b;
      std::memcpy(&b, &lo, 4);
      put_u32_le(st.min_bytes, b);
      std::memcpy(&b, &hi, 4);
      put_u32_le(st.max_bytes, b);
    }
    break;
  }
  case PT_DOUBLE: {
    bool any = false;
    double lo = 0, hi = 0;
    for (size_t i = 0; i < num_rows; i++) {
      if (!is_valid(col.validity, i))
        continue;
      double v = col.f64[codes ? codes[i] : i];
      if (v != v) // skip NaN (parquet: NaN excluded from min/max)
        continue;
      if (!any) {
        lo = hi = v;
        any = true;
      } else {
        if (v < lo) lo = v;
        if (v > hi) hi = v;
      }
    }
    if (any) {
      st.has_minmax = true;
      uint64_t b;
      std::memcpy(&b, &lo, 8);
      put_u64_le(st.min_bytes, b);
      std::memcpy(&b, &hi, 8);
      put_u64_le(st.max_bytes, b);
    }
    break;
  }
  case PT_BOOLEAN: {
    bool any = false, saw_false = false, saw_true = false;
    for (size_t i = 0; i < num_rows; i++) {
      if (!is_valid(col.validity, i))
        continue;
      any = true;
      if (col.boolean[i]) saw_true = true;
      else saw_false = true;
    }
    if (any) {
      st.has_minmax = true;
      st.min_bytes.push_back(saw_false ? 0 : 1);
      st.max_bytes.push_back(saw_true ? 1 : 0);
    }
    break;
  }
  case PT_BYTE_ARRAY: {
    bool any = false;
    int64_t value_bytes = 0;
    StrSlice lo{nullptr, 0}, hi{nullptr, 0};
    for (size_t i = 0; i < num_rows; i++) {
      if (!is_valid(col.validity, i))
        continue;
      const StrSlice &s = col.strs[codes ? codes[i] : i];
      value_bytes += (int64_t)s.len;
      if (!any) {
        lo = hi = s;
        any = true;
      } else {
        if (str_lt(s, lo)) lo = s;
        if (str_lt(hi, s)) hi = s;
      }
    }
    if (any) {
      st.has_minmax = true;
      st.min_bytes.assign(lo.ptr, lo.ptr + lo.len);
      st.max_bytes.assign(hi.ptr, hi.ptr + hi.len);
    }
    st.unencoded_ba_bytes = value_bytes;
    break;
  }
  default:
    throw std::runtime_error("parquet writer: unsupported physical type");
  }
  return st;
}

// XXH64 hash of each value's PLAIN-encoded bytes — the exact bytes a reader
// hashes when probing. Matches encode_values: INT64/TIMESTAMP = 8 LE,
// INT32/DATE = 4 LE, DOUBLE = 8 LE IEEE, BYTE_ARRAY = raw value bytes (no
// length prefix), FLBA/DECIMAL = the big-endian fixed-width bytes.
//
// ⭐ ONE hash pass per column, shared by BOTH consumers that need a value hash:
// the bloom filter and the dictionary-encoding decision. They hash the same
// values with the same function over the same byte images, so computing them
// separately was the same work done twice. The buffer is indexed BY ROW (null
// rows hold an unused 0) because the dictionary build needs a code per logical
// row; bloom takes the compacted present-only view via compact_present_hashes.
//
// Returns false for a physical type with no value hash (bool), leaving
// `row_hashes` untouched — neither consumer runs for those.
inline bool hash_column_rows(const ColumnInput &col, size_t num_rows,
                             std::vector<uint64_t> &row_hashes) {
  switch (col.type) {
  case PT_INT32:
  case PT_INT64:
  case PT_FLOAT:
  case PT_DOUBLE:
  case PT_BYTE_ARRAY:
  case PT_FLBA:
    break;
  default:
    return false; // bool / unsupported: no bloom, no dictionary
  }
  row_hashes.assign(num_rows, 0);
  uint8_t buf[16];
  // PRESERVE mode resolves value[codes[i]]; see compute_stats.
  const uint32_t *codes = col.codes;
  for (size_t i = 0; i < num_rows; i++) {
    if (!is_valid(col.validity, i))
      continue;
    size_t vi = codes ? codes[i] : i;
    switch (col.type) {
    case PT_INT32: {
      int32_t v = col.i32[vi];
      std::memcpy(buf, &v, 4);
      row_hashes[i] = bloom_hash(buf, 4);
      break;
    }
    case PT_INT64: {
      int64_t v = col.i64[vi];
      std::memcpy(buf, &v, 8);
      row_hashes[i] = bloom_hash(buf, 8);
      break;
    }
    // Floats are hashed over their BIT PATTERN, which is also how the
    // dictionary keys them: -0.0 and +0.0 must not share an entry and each NaN
    // payload stays distinct, so the sketch must count them as distinct too.
    case PT_FLOAT:
      std::memcpy(buf, &col.f32[vi], 4);
      row_hashes[i] = bloom_hash(buf, 4);
      break;
    case PT_DOUBLE:
      std::memcpy(buf, &col.f64[vi], 8);
      row_hashes[i] = bloom_hash(buf, 8);
      break;
    case PT_BYTE_ARRAY: {
      const StrSlice &s = col.strs[vi];
      row_hashes[i] = bloom_hash(s.ptr, s.len);
      break;
    }
    case PT_FLBA: {
      // Hash the fixed-width bytes as written to the page: big-endian for
      // DECIMAL, verbatim for UUID.
      const uint8_t *le = col.dec_raw + vi * col.dec_width;
      if (col.logical == LK_UUID) {
        row_hashes[i] = bloom_hash(le, col.dec_width);
        break;
      }
      for (int k = 0; k < col.dec_width; k++)
        buf[k] = le[col.dec_width - 1 - k];
      row_hashes[i] = bloom_hash(buf, col.dec_width);
      break;
    }
    default:
      break;
    }
  }
  return true;
}

// The present (non-null) hashes in row order — what the bloom filter indexes.
inline std::vector<uint64_t> compact_present_hashes(
    const std::vector<uint64_t> &row_hashes, const uint8_t *validity,
    size_t num_rows) {
  std::vector<uint64_t> present;
  present.reserve(num_rows);
  for (size_t i = 0; i < num_rows; i++) {
    if (is_valid(validity, i))
      present.push_back(row_hashes[i]);
  }
  return present;
}
// EXACT count of distinct hashes — it sizes the bloom filter and is written as
// the chunk's distinct_count statistic, so it must not be an estimate. Counted
// with an open-addressed set (load <= 0.5, linear probing) rather than a sort:
// one pass, no copy of the input. XXH64 bits are already uniformly mixed, so
// the hash indexes the table directly. 0 is the empty-slot marker, so the
// value 0 is counted on the side.
inline size_t bloom_ndv(const std::vector<uint64_t> &hashes) {
  size_t cap = 16;
  while (cap < hashes.size() * 2) cap <<= 1;
  const size_t mask = cap - 1;
  std::vector<uint64_t> table(cap, 0);
  size_t ndv = 0;
  bool have_zero = false;
  for (uint64_t h : hashes) {
    if (h == 0) { have_zero = true; continue; }
    size_t s = (size_t)h & mask;
    while (table[s] != 0 && table[s] != h) s = (s + 1) & mask;
    if (table[s] == 0) { table[s] = h; ndv++; }
  }
  return ndv + (have_zero ? 1 : 0);
}

// A value hash and the rows holding it.
struct HashCount {
  uint64_t hash;
  uint64_t count;
};

// The heaviest hashes one row group keeps for the file's `rugo.mcv` (FileMcv).
// More than the file states (kFileMcvMaxEntries) so a value heavy across the
// file but ranked lower in one group is still counted there.
inline constexpr size_t kRowGroupMcvKeep = 256;

// bloom_ndv's EXACT distinct count, plus every hash's exact occurrence count:
// the `keep` heaviest go to `top` (count descending, hash ascending). The table
// is sized from `ndv_bound`, an upper bound on the distinct count (the chunk's
// sketch size when it is exact, else the row count), so a low-cardinality
// chunk counts in a cache-sized table.
inline size_t count_hashes(const std::vector<uint64_t> &hashes, size_t ndv_bound,
                           size_t keep, std::vector<HashCount> &top) {
  size_t cap = 16;
  while (cap < ndv_bound * 2) cap <<= 1;
  const size_t mask = cap - 1;
  std::vector<HashCount> table(cap, HashCount{0, 0});
  uint64_t zero_count = 0; // 0 is the empty-slot marker: counted on the side
  for (uint64_t h : hashes) {
    if (h == 0) { zero_count++; continue; }
    size_t s = (size_t)h & mask;
    while (table[s].count != 0 && table[s].hash != h) s = (s + 1) & mask;
    table[s].hash = h;
    table[s].count++;
  }
  top.clear();
  for (const HashCount &e : table)
    if (e.count != 0) top.push_back(e);
  if (zero_count != 0) top.push_back(HashCount{0, zero_count});
  const size_t ndv = top.size();
  auto heavier = [](const HashCount &a, const HashCount &b) {
    return a.count != b.count ? a.count > b.count : a.hash < b.hash;
  };
  if (top.size() > keep) {
    std::partial_sort(top.begin(), top.begin() + keep, top.end(), heavier);
    top.resize(keep);
  } else {
    std::sort(top.begin(), top.end(), heavier);
  }
  return ndv;
}

// Serialize a BloomFilterHeader (Compact Protocol): numBytes(1),
// algorithm(2)=SplitBlockAlgorithm{}, hash(3)=XxHash{}, compression(4)=
// Uncompressed{} — each union member is field 1 holding an empty struct.
inline std::vector<uint8_t> build_bloom_header(int32_t num_bytes) {
  TCompactWriter h;
  h.structBegin();
  h.writeI32Field(1, num_bytes);
  h.writeFieldHeader(CT_STRUCT, 2); // algorithm
  h.structBegin();
  h.writeFieldHeader(CT_STRUCT, 1); // BLOCK = SplitBlockAlgorithm
  h.structBegin();
  h.structEnd();
  h.structEnd();
  h.writeFieldHeader(CT_STRUCT, 3); // hash
  h.structBegin();
  h.writeFieldHeader(CT_STRUCT, 1); // XXHASH = XxHash
  h.structBegin();
  h.structEnd();
  h.structEnd();
  h.writeFieldHeader(CT_STRUCT, 4); // compression
  h.structBegin();
  h.writeFieldHeader(CT_STRUCT, 1); // UNCOMPRESSED = Uncompressed
  h.structBegin();
  h.structEnd();
  h.structEnd();
  h.structEnd();
  return h.buf;
}

// A built column chunk: the on-disk bytes (page header + possibly-compressed
// body) plus the uncompressed total (page header + raw body) for metadata.
//
// `plain_bytes` carries the SAME pages built under CODEC_UNCOMPRESSED, so the
// caller can apply the keep-whichever-is-smaller rule (see
// write_row_group_chunks) without re-encoding the column. It is populated only
// when a compressing codec was requested — under CODEC_UNCOMPRESSED `bytes` is
// already the plain form and duplicating it would be pure waste. Holding both
// costs no extra peak memory: the raw body and the compressed body are both
// live inside the builders anyway.
struct PageBuild {
  std::vector<uint8_t> bytes;
  std::vector<uint8_t> plain_bytes;
  size_t uncompressed_total;
  // One entry per data page in `bytes` / `plain_bytes`, in order. Empty unless
  // a page index was requested.
  std::vector<PageMeta> pages;
  // Data pages in `bytes`, counted whether or not a page index was requested:
  // ColumnMetaData.encoding_stats states it. The single-page builds keep 1.
  uint32_t data_pages = 1;
};

// Per-page bounds/null state for one page, from that page's own column slice.
// Reuses compute_stats so a page bound is derived by EXACTLY the same rules
// (and the same declared-domain integer ordering) as the chunk bound the footer
// carries — a page bound that disagreed with the chunk bound would be a bug.
inline PageMeta make_page_meta(const ColumnInput &sub, size_t count,
                               int64_t first_row, const PageBuild &pb, int codec) {
  const ColumnStats ps = compute_stats(sub, count, /*with_sum=*/false);
  PageMeta pm;
  pm.first_row_index = first_row;
  pm.null_count = ps.null_count;
  pm.null_page = (ps.null_count == (int64_t)count);
  pm.has_bounds = ps.has_minmax;
  if (ps.has_minmax) {
    pm.min_bytes = ps.min_bytes;
    pm.max_bytes = ps.max_bytes;
  }
  pm.stored_size = pb.bytes.size();
  pm.plain_size = (codec == CODEC_ZSTD) ? pb.plain_bytes.size() : pb.bytes.size();
  return pm;
}

// Rows per data page for a byte-size-triggered split. Estimated from
// column-specific bytes/row (exact for fixed-width types, measured for
// variable-width) and rounded up to a multiple of 8 so validity byte offsets
// stay exact, mirroring row-group splitting's rounding.
//
// `col.codes != nullptr` (dictionary-encoded chunk) is sized on the PLAIN
// footprint of the values a row resolves to, NOT on the encoded code stream.
// That is deliberate: a dict column's code stream is so small that a byte
// budget over it would put a whole row group in one page, which is exactly the
// case the page index exists to break up. Sizing on the plain footprint gives a
// dict column the same page GRID as it would have had unencoded — the
// dictionary's win shows up as a smaller stored page, not as a coarser index.
inline size_t rows_per_page_for(const ColumnInput &col, size_t rg_rows,
                                size_t max_page_bytes) {
  const uint32_t *codes = col.codes;
  size_t rows_per_page;
  if (col.type == PT_BYTE_ARRAY) {
    // Variable width: measure actual encoded bytes (4-byte length + payload,
    // present rows only) to get an honest average.
    size_t total = 0;
    for (size_t i = 0; i < rg_rows; i++)
      if (is_valid(col.validity, i)) total += 4 + col.strs[codes ? codes[i] : i].len;
    double bpr = rg_rows > 0 ? (double)total / (double)rg_rows : 1.0;
    rows_per_page = (size_t)((double)max_page_bytes / std::max(1.0, bpr));
  } else if (col.type == PT_FLBA) {
    rows_per_page = max_page_bytes / (size_t)std::max(1, col.dec_width);
  } else if (col.type == PT_BOOLEAN) {
    rows_per_page = max_page_bytes * 8; // ~1 bit/row (def-level overhead ignored, small)
  } else {
    // 4-byte physical types (INT32, FLOAT) vs 8-byte (INT64, DOUBLE).
    size_t width = (col.type == PT_INT32 || col.type == PT_FLOAT) ? 4 : 8;
    rows_per_page = max_page_bytes / width;
  }
  if (rows_per_page == 0) rows_per_page = 8;
  return (rows_per_page + 7) & ~(size_t)7; // byte-aligned validity slicing
}

// Offset a scalar ColumnInput's per-row buffers to start at row `start`.
// PRESERVE/auto-dict columns (codes != nullptr) keep their typed buffers
// pointing at the DICTIONARY values and slice `codes` instead.
inline ColumnInput slice_rows(const ColumnInput &col, size_t start) {
  ColumnInput sub = col;
  if (col.codes) {
    sub.codes = col.codes + start;
  } else {
    if (col.i32)     sub.i32     = col.i32     + start;
    if (col.i64)     sub.i64     = col.i64     + start;
    if (col.f32)     sub.f32     = col.f32     + start;
    if (col.f64)     sub.f64     = col.f64     + start;
    if (col.boolean) sub.boolean = col.boolean + start;
    if (col.strs)    sub.strs    = col.strs    + start;
    if (col.dec_raw) sub.dec_raw = col.dec_raw + start * (size_t)col.dec_width;
  }
  if (col.validity) sub.validity = col.validity + (start >> 3);
  if (col.levels) sub.levels = col.levels + start;
  return sub;
}

// header ++ body, sized exactly.
inline std::vector<uint8_t> concat_page(const std::vector<uint8_t> &header,
                                        const std::vector<uint8_t> &body) {
  std::vector<uint8_t> out;
  out.reserve(header.size() + body.size());
  out.insert(out.end(), header.begin(), header.end());
  out.insert(out.end(), body.begin(), body.end());
  return out;
}

// ---- per-column data page (v1) ----
//
// body = [4-byte LE def-rle length][def rle][values]. Repetition levels
// omitted (max rep level = 0). The body is compressed per `codec`; the page
// header records both uncompressed and compressed body sizes.
inline PageBuild build_data_page(const ColumnInput &col, size_t num_rows,
                                 int codec, ZstdSettings zstd) {
  std::vector<uint8_t> body;
  std::vector<uint8_t> def = page_def_levels(col, 0, num_rows);
  put_u32_le(body, (uint32_t)def.size());
  body.insert(body.end(), def.begin(), def.end());
  if (col.alp) encode_values_alp(col, num_rows, body);
  else if (delta_eligible(col)) encode_values_delta(col, num_rows, body);
  else encode_values(col, num_rows, body);

  size_t uncompressed_body = body.size();

  // PageHeader (Compact Protocol). Only compressed_page_size differs between
  // the stored and plain variants, so the header is built per variant.
  auto header = [&](size_t stored_size) {
    TCompactWriter h;
    h.structBegin();
    h.writeI32Field(1, PAGE_DATA);                    // type
    h.writeI32Field(2, (int32_t)uncompressed_body);   // uncompressed_page_size
    h.writeI32Field(3, (int32_t)stored_size);         // compressed_page_size
    h.writeFieldHeader(CT_STRUCT, 5);                 // data_page_header
    h.structBegin();
    h.writeI32Field(1, (int32_t)num_rows);            // num_values (incl. nulls)
    h.writeI32Field(2, data_page_encoding(col));      // encoding
    h.writeI32Field(3, ENC_RLE);                      // definition_level_encoding
    h.writeI32Field(4, ENC_RLE);                      // repetition_level_encoding (required)
    h.structEnd();
    h.structEnd();
    return h.buf;
  };

  PageBuild pb;
  if (codec == CODEC_ZSTD) {
    std::vector<uint8_t> stored = zstd_compress_block(body, zstd);
    pb.bytes = concat_page(header(stored.size()), stored);
    pb.plain_bytes = concat_page(header(uncompressed_body), body);
    pb.uncompressed_total = pb.plain_bytes.size();
  } else {
    pb.bytes = concat_page(header(uncompressed_body), body);
    pb.uncompressed_total = pb.bytes.size();
  }
  return pb;
}

// ---- per-column ARRAY (LIST) data page (v1) ----
//
// body = [4-byte rep-rle length][rep rle][4-byte def-rle length][def rle]
//        [element values]. Repetition levels are present (max rep = 1, bw 1);
// definition levels use the 3-level LIST scheme (max def = 3, bw 2). Only the
// num_elements present (def==3) element values are PLAIN-encoded.
inline PageBuild build_array_data_page(const ColumnInput &col, int codec,
                                       ZstdSettings zstd) {
  // All-nullable nesting scheme: max_rep == array_depth, max_def ==
  // 2*array_depth + 1. RLE level packing needs the bit width of each max
  // (depth 1: rep bw 1, def bw 2; depth 2: rep bw 2, def bw 3).
  const int rep_bw = level_bit_width((uint32_t)col.array_depth);
  const int def_bw = level_bit_width((uint32_t)array_max_def(col));
  std::vector<uint8_t> body;
  std::vector<uint8_t> rep = encode_levels_rle(col.rep_levels, col.num_levels, rep_bw);
  put_u32_le(body, (uint32_t)rep.size());
  body.insert(body.end(), rep.begin(), rep.end());
  std::vector<uint8_t> def = encode_levels_rle(col.def_levels, col.num_levels, def_bw);
  put_u32_le(body, (uint32_t)def.size());
  body.insert(body.end(), def.begin(), def.end());

  // Element values: a primitive view over the flattened present elements.
  ColumnInput elem = col;
  elem.type = col.elem_type;
  elem.is_utf8 = col.elem_is_utf8;
  elem.validity = nullptr; // present-only; nullity is in the def levels
  elem.logical = col.vector_dim > 0 && !col.vector_as_list ? LK_FLOAT16 : LK_NONE;
  if (elem.alp) encode_values_alp(elem, col.num_elements, body);
  else encode_values(elem, col.num_elements, body);

  size_t uncompressed_body = body.size();

  auto header = [&](size_t stored_size) {
    TCompactWriter h;
    h.structBegin();
    h.writeI32Field(1, PAGE_DATA);
    h.writeI32Field(2, (int32_t)uncompressed_body);
    h.writeI32Field(3, (int32_t)stored_size);
    h.writeFieldHeader(CT_STRUCT, 5); // data_page_header
    h.structBegin();
    h.writeI32Field(1, (int32_t)col.num_levels); // num_values = level count
    h.writeI32Field(2, data_page_encoding(col));
    h.writeI32Field(3, ENC_RLE); // definition_level_encoding
    h.writeI32Field(4, ENC_RLE); // repetition_level_encoding
    h.structEnd();
    h.structEnd();
    return h.buf;
  };

  PageBuild pb;
  if (codec == CODEC_ZSTD) {
    std::vector<uint8_t> stored = zstd_compress_block(body, zstd);
    pb.bytes = concat_page(header(stored.size()), stored);
    pb.plain_bytes = concat_page(header(uncompressed_body), body);
    pb.uncompressed_total = pb.plain_bytes.size();
  } else {
    pb.bytes = concat_page(header(uncompressed_body), body);
    pb.uncompressed_total = pb.bytes.size();
  }
  return pb;
}

// ---- page splitting (byte-size-triggered, independent per column) ----
//
// A column chunk's ColumnMetaData fields (num_values, data_page_offset,
// total_compressed/uncompressed_size) are CHUNK-level aggregates — how many
// data pages compose the chunk is invisible at that level, so splitting here
// needs no footer changes (unlike row-group splitting, where num_values is
// itself a per-row-group value). The reader already loops page headers until
// it has consumed total_compressed_size bytes (needed to read files written
// by other tools, which always page-split), so an unmodified reader handles
// multi-page chunks with zero changes on that side either.
//
// max_page_bytes == 0 disables splitting (single page per chunk, previous
// behavior — the only path exercised before this feature existed). rows/page
// comes from rows_per_page_for.
//
// Dictionary-encoded chunks (build_dict_column) split too, on the same knob and
// the same row grid: one shared dictionary page followed by N RLE_DICTIONARY
// data pages. They have to — a page index over single-page dict chunks would
// prune at row-group granularity on exactly the low-cardinality clustered
// columns page pruning exists for. Arrays split via build_array_data_pages and
// carry no page index (no leaf statistics, same rule as the footer's
// Statistics).
//
// `want_index` asks for per-page bounds/offsets (PageMeta) alongside the bytes.
// It costs one extra stats pass over the column, so it is off unless a page
// index is actually going to be written.

inline PageBuild build_data_pages(const ColumnInput &col, size_t rg_rows,
                                  int codec, ZstdSettings zstd,
                                  size_t max_page_bytes, bool want_index) {
  if (max_page_bytes == 0 || rg_rows <= 1) {
    PageBuild pb = build_data_page(col, rg_rows, codec, zstd);
    if (want_index)
      pb.pages.push_back(make_page_meta(col, rg_rows, 0, pb, codec));
    return pb;
  }

  const size_t rows_per_page = rows_per_page_for(col, rg_rows, max_page_bytes);

  std::vector<uint8_t> out;
  std::vector<uint8_t> plain_out;
  std::vector<PageMeta> pages;
  size_t total_uncompressed = 0;
  for (size_t start = 0; start < rg_rows; start += rows_per_page) {
    size_t count = std::min(rows_per_page, rg_rows - start);
    ColumnInput sub = slice_rows(col, start);
    PageBuild pb = build_data_page(sub, count, codec, zstd);
    if (want_index)
      pages.push_back(make_page_meta(sub, count, (int64_t)start, pb, codec));
    out.insert(out.end(), pb.bytes.begin(), pb.bytes.end());
    plain_out.insert(plain_out.end(), pb.plain_bytes.begin(), pb.plain_bytes.end());
    total_uncompressed += pb.uncompressed_total;
  }
  PageBuild result;
  result.bytes = std::move(out);
  result.plain_bytes = std::move(plain_out);
  result.uncompressed_total = total_uncompressed;
  result.pages = std::move(pages);
  result.data_pages = (uint32_t)((rg_rows + rows_per_page - 1) / rows_per_page);
  return result;
}

inline PageBuild build_array_data_pages(const ColumnInput &rg_col, int codec,
                                        ZstdSettings zstd, size_t rg_rows,
                                        size_t max_page_bytes) {
  if (max_page_bytes == 0 || rg_rows <= 1)
    return build_array_data_page(rg_col, codec, zstd);

  // Derive this row group's own row->level and row->element boundaries by
  // walking its rep/def streams once (rep==0 marks a new row; def==max_def
  // marks a present leaf element, i.e. one consumed elem_* entry). Entirely
  // local to rg_col's already row-group-scoped buffers — no dependency on
  // the caller's global row_level_offsets/row_element_offsets.
  const int max_def = array_max_def(rg_col);
  std::vector<uint32_t> row_lvl(rg_rows + 1);
  std::vector<uint32_t> row_elem(rg_rows + 1);
  size_t row = 0, elem_count = 0;
  row_lvl[0] = 0;
  row_elem[0] = 0;
  for (size_t i = 0; i < rg_col.num_levels; i++) {
    if (rg_col.rep_levels[i] == 0 && i > 0) {
      row++;
      row_lvl[row] = (uint32_t)i;
      row_elem[row] = (uint32_t)elem_count;
    }
    if (rg_col.def_levels[i] == max_def) elem_count++;
  }
  row++;
  row_lvl[row] = (uint32_t)rg_col.num_levels;
  row_elem[row] = (uint32_t)elem_count;

  // Rough bytes/row estimate (levels are 1 byte each pre-RLE; element payload
  // measured for strings, fixed-width otherwise) — good enough to pick a page
  // boundary; RLE/zstd make the final byte size the authority, not this.
  size_t elem_bytes;
  if (rg_col.elem_type == PT_BYTE_ARRAY) {
    size_t total_str = 0;
    for (size_t i = 0; i < rg_col.num_elements; i++) total_str += 4 + rg_col.strs[i].len;
    elem_bytes = total_str;
  } else if (rg_col.elem_type == PT_BOOLEAN) {
    elem_bytes = (rg_col.num_elements + 7) / 8;
  } else {
    // Leaves are stored at their own width (INT32/FLOAT are 4 bytes, INT64/
    // DOUBLE are 8) — this only sizes a page boundary, but an 8-byte assumption
    // over a 4-byte leaf halves the rows a page holds for no reason.
    const size_t elem_width =
        rg_col.elem_type == PT_FLBA ? (size_t)rg_col.dec_width
        : (rg_col.elem_type == PT_INT32 || rg_col.elem_type == PT_FLOAT) ? 4 : 8;
    elem_bytes = rg_col.num_elements * elem_width;
  }
  size_t approx_bytes = rg_col.num_levels * 2 /* rep+def, pre-RLE */ + elem_bytes;
  double bpr = rg_rows > 0 ? (double)approx_bytes / (double)rg_rows : 1.0;
  size_t rows_per_page = (size_t)((double)max_page_bytes / std::max(1.0, bpr));
  if (rows_per_page == 0) rows_per_page = 8;
  rows_per_page = (rows_per_page + 7) & ~(size_t)7;

  std::vector<uint8_t> out;
  std::vector<uint8_t> plain_out;
  size_t total_uncompressed = 0;
  for (size_t start = 0; start < rg_rows; start += rows_per_page) {
    size_t count = std::min(rows_per_page, rg_rows - start);
    uint32_t lvl_s = row_lvl[start],  lvl_e = row_lvl[start + count];
    uint32_t el_s  = row_elem[start], el_e  = row_elem[start + count];
    ColumnInput sub = rg_col;
    sub.rep_levels   = rg_col.rep_levels + lvl_s;
    sub.def_levels   = rg_col.def_levels + lvl_s;
    sub.num_levels   = lvl_e - lvl_s;
    sub.num_elements = el_e - el_s;
    if (rg_col.i32)     sub.i32     = rg_col.i32     + el_s;
    if (rg_col.i64)     sub.i64     = rg_col.i64     + el_s;
    if (rg_col.f32)     sub.f32     = rg_col.f32     + el_s;
    if (rg_col.f64)     sub.f64     = rg_col.f64     + el_s;
    if (rg_col.boolean) sub.boolean = rg_col.boolean + el_s;
    if (rg_col.strs)    sub.strs    = rg_col.strs    + el_s;
    if (rg_col.dec_raw) sub.dec_raw = rg_col.dec_raw + (size_t)el_s * (size_t)rg_col.dec_width;
    PageBuild pb = build_array_data_page(sub, codec, zstd);
    out.insert(out.end(), pb.bytes.begin(), pb.bytes.end());
    plain_out.insert(plain_out.end(), pb.plain_bytes.begin(), pb.plain_bytes.end());
    total_uncompressed += pb.uncompressed_total;
  }
  PageBuild result;
  result.bytes = std::move(out);
  result.plain_bytes = std::move(plain_out);
  result.uncompressed_total = total_uncompressed;
  result.data_pages = (uint32_t)((rg_rows + rows_per_page - 1) / rows_per_page);
  return result;
}

// ---- dictionary encoding ----
//
// Auto-build gate: BYTES, not entry count. A dictionary is built when the
// bytes it would occupy beat the bytes PLAIN would occupy:
//
//     dict_page_bytes + code_bytes  <=  plain_bytes * DICT_BYTE_TOLERANCE
//
// where, over the `n` present (non-null) values of one column chunk:
//
//   plain_bytes     = n*w                 (fixed width w)
//                   = n*4 + sum(len)      (BYTE_ARRAY: 4-byte length prefix)
//   dict_page_bytes = NDV*w    /  NDV*4 + sum(len over DISTINCT values)
//   code_bytes      = n * bit_width(NDV) / 8
//
// This replaces a single distinct-ratio constant (0.5) that priced an 8-byte
// integer exactly like a 54-byte URL. The ratio at which dictionary encoding
// starts to pay is width-dependent, and the inequality above IS that
// dependence: rearranged for a distinct ratio r = NDV/n it reads
// r = 1 - bit_width(NDV)/(8*value_bytes). Measured against public.github.events
// that reproduces the observed break-evens — INT64 `repo_id` 0.719 predicted vs
// 0.734 measured, and a 54-byte `actor_avatar_url` 0.963 predicted vs 0.963
// measured. The old 0.5 was far too tight for wide strings and right only by
// accident for narrow integers.
//
// ⛔ The comparison is UNCOMPRESSED bytes on both sides. ZSTD may reorder the
// winner; deciding truthfully would mean encoding both ways and keeping the
// smaller, which doubles the encode work. Ruled (2026-09-16): stay
// uncompressed-only and say so here rather than pretend the gate is
// codec-aware.
//
// The tolerance lets a dictionary win at slight byte parity, because a
// dictionary column is also cheaper to READ — a sorted dictionary turns a
// predicate into a contiguous code range, and the dict-skip probe can reject a
// chunk without touching the data page. 1.05 buys that for at most 5% of bytes.
static const double DICT_BYTE_TOLERANCE = 1.05;

// Ceiling on the dictionary PAGE — the constraint the old entry-count cap
// claimed to enforce and did not: entry count is not byte count for BYTE_ARRAY,
// and 2^20 sixty-byte URLs is a 60 MB dictionary page.
//
// The ceiling is RELATIVE to the column chunk, not absolute. A fixed ceiling
// (1 MiB, pyarrow's `dictionary_pagesize_limit` default) was measured to be the
// binding constraint in exactly the regime this gate was redesigned for: 114k
// distinct 55-byte URLs is a 6.7 MB dictionary page against an 11.8 MB PLAIN
// column, so a fixed 1 MiB refused it before the width-aware inequality above
// got a vote — 0.00% where the inequality alone measured -12.5%. A ceiling
// below ~0.6x of PLAIN re-creates that block, which is why the fraction is
// generous: the INEQUALITY is the economics, and the ceiling is only a guard
// against an absolutely enormous page. A dictionary can never be larger than
// PLAIN anyway — the inequality already forbids it.
//
// The absolute floor keeps small columns from being gated into nothing: below
// ~1.4 MB of PLAIN the floor is what applies.
static const size_t DICT_MIN_PAGE_BYTES = 1u << 20; // 1 MiB floor
static const double DICT_MAX_PAGE_FRACTION = 0.75;  // of the chunk's PLAIN bytes

// Codes are uint32_t, so the dictionary cannot exceed UINT32_MAX entries. With
// a relative ceiling that bound is no longer implied by the ceiling itself (the
// old 2^20 cap implied it), and the smallest BYTE_ARRAY entry is 4 bytes, so it
// is clamped explicitly. Reaching it needs a ~17 GB dictionary page; the clamp
// exists so overflow is impossible rather than merely implausible.
static const size_t DICT_MAX_BUDGET_BYTES = (size_t)0xFFFFFFFFull * 4ull;

// PLAIN-encoded width of one value, or 0 for the variable-width types. Only the
// types the auto-build switch below actually handles return non-zero. BOOLEAN
// never reaches the gate; of the FLBA kinds only DECIMAL does (its width is the
// edge's dec_width, 8 or 16 — the bytes encode_values writes per value).
// INTERVAL and UUID FLBA columns never set dict_enabled.
inline size_t dict_fixed_value_bytes(const ColumnInput &col) {
  switch (col.type) {
  case PT_INT32:
  case PT_FLOAT:
    return 4;
  case PT_INT64:
  case PT_DOUBLE:
    return 8;
  case PT_FLBA:
    return col.logical == LK_DECIMAL ? (size_t)col.dec_width : 0;
  default:
    return 0;
  }
}

// BuiltDict owns the dictionary values + per-row codes produced by an
// auto-build; it must outlive the build_dict_column call that reads it.
struct BuiltDict {
  std::vector<int32_t> i32;
  std::vector<int64_t> i64;
  std::vector<float> f32;
  std::vector<double> f64;
  std::vector<StrSlice> strs;
  std::vector<uint8_t> dec;    // DECIMAL FLBA: dict_count * dec_width LE bytes
  std::vector<uint32_t> codes; // one code per logical row (null rows => 0)
};

// Minimum bit width to represent dict codes [0, dict_count). Never 0: a
// single-entry dictionary still needs bit_width==1 so the RLE_DICTIONARY data
// page carries a real RLE run of zero-codes. Emitting bit_width==0 (empty index
// stream) only round-trips with our own reader's bit_width==0 fast path — strict
// readers (Arrow "Invalid number of indices: 0", DuckDB "Out of buffer") reject
// it. Conformance beats the byte we'd save on degenerate columns.
inline int dict_bit_width(uint32_t dict_count) {
  if (dict_count <= 1)
    return 1;
  uint32_t maxv = dict_count - 1;
  int bw = 0;
  while (maxv) {
    bw++;
    maxv >>= 1;
  }
  return bw;
}

// RLE/bit-packing-hybrid encode of dictionary codes (the RLE_DICTIONARY data
// stream, no length prefix). A run of >=8 equal codes becomes an RLE run;
// everything else is bit-packed, LSB-first, at `bit_width`. Inverse of
// DecodeRLEBitPackedIndicesNoPrefix in decode_encodings.cpp.
//
// INVARIANT (load-bearing): a bit-packed run always decodes exactly groups*8
// values — the reader has no per-run value count, it unpacks whole groups of 8
// and only the page-level num_values caps the total. So zero-padding the final
// group of a bit-packed run is ONLY safe when that group is the last thing in
// the stream (its pad values fall past num_values and are dropped). Padding a
// bit-packed run that is followed by any further run injects phantom values
// that shift every subsequent code — catastrophic corruption on high-cardinality
// columns (mostly-literal streams with occasional runs). Therefore a literal
// segment emits only whole groups of 8; a non-multiple-of-8 tail that precedes
// more data is emitted as RLE runs instead (RLE run length may be any value >=1,
// so this is always legal), and only a tail at the very end of the stream is
// bit-packed with padding.
inline std::vector<uint8_t> encode_dict_indices(const uint32_t *codes, size_t n,
                                                int bit_width) {
  std::vector<uint8_t> out;
  const int value_bytes = (bit_width + 7) / 8;
  const uint32_t mask =
      (bit_width >= 32) ? 0xFFFFFFFFu : ((1u << bit_width) - 1u);
  auto emit_rle = [&](uint32_t val, size_t run) {
    put_varint(out, (uint64_t)run << 1); // low bit 0 => RLE run
    uint32_t v = val & mask;
    for (int b = 0; b < value_bytes; b++)
      out.push_back((uint8_t)((v >> (8 * b)) & 0xFF));
  };
  // Bit-pack `count` codes starting at `base`, padding the final group with
  // zeros. Safe mid-stream only when count is a multiple of 8 (no padding);
  // the padded (count % 8 != 0) form is reserved for the stream's final run.
  auto emit_bitpacked = [&](const uint32_t *base, size_t count) {
    size_t groups = (count + 7) / 8;
    put_varint(out, ((uint64_t)groups << 1) | 1u); // low bit 1 => bit-packed
    uint64_t acc = 0;
    int nbits = 0;
    size_t total = groups * 8; // values, zero-padded to a whole group
    for (size_t k = 0; k < total; k++) {
      uint32_t v = (k < count) ? (base[k] & mask) : 0u;
      acc |= (uint64_t)v << nbits;
      nbits += bit_width;
      while (nbits >= 8) {
        out.push_back((uint8_t)(acc & 0xFF));
        acc >>= 8;
        nbits -= 8;
      }
    }
    // total*bit_width is a whole number of bytes, so acc is drained here.
  };
  size_t i = 0;
  while (i < n) {
    size_t run = 1;
    while (i + run < n && codes[i + run] == codes[i])
      run++;
    if (run >= 8) {
      emit_rle(codes[i], run);
      i += run;
      continue;
    }
    // Literal segment [lit_start, j): consecutive codes up to the next run>=8
    // (or the end of the stream).
    size_t lit_start = i;
    size_t j = i;
    while (j < n) {
      size_t r = 1;
      while (j + r < n && codes[j + r] == codes[j])
        r++;
      if (r >= 8)
        break;
      j += r;
    }
    size_t lit_n = j - lit_start;
    size_t full = (lit_n / 8) * 8; // whole groups of 8
    if (full > 0)
      emit_bitpacked(codes + lit_start, full);
    size_t leftover = lit_n - full; // 0..7 trailing codes
    if (leftover > 0) {
      if (j >= n) {
        // Final run of the stream: padding is safe (reader caps at num_values).
        emit_bitpacked(codes + lit_start + full, leftover);
      } else {
        // Followed by more data: emit the tail as RLE runs so no padding is
        // injected mid-stream.
        size_t k = lit_start + full;
        while (k < lit_start + lit_n) {
          size_t r = 1;
          while (k + r < lit_start + lit_n && codes[k + r] == codes[k])
            r++;
          emit_rle(codes[k], r);
          k += r;
        }
      }
    }
    i = j;
  }
  return out;
}

// ── Dictionary-encoding decision: ONE hash pass, KMV, then reuse ────────────
//
// Every present value is hashed EXACTLY ONCE, into `row_hashes`. Those hashes
// then serve both halves of the decision:
//
//   1. a KMV sketch over them estimates the column's distinct count, and
//   2. if that says proceed, the dictionary is built FROM THE SAME HASHES
//      rather than hashing the column a second time.
//
// What this replaces: a 512-row strided sample whose distinct RATIO decided
// whether to attempt the build. That statistic was structurally wrong, not
// merely coarse. Distinct-count-in-a-sample is not an estimator of
// distinct-fraction-in-a-column: drawing m values from a column holding NDV
// distinct ones yields about NDV(1 - e^(-m/NDV)) distinct, which saturates
// toward m — that is, toward "100% distinct" — for every NDV much larger than
// m. Expected collisions are ~m^2/(2*NDV), so at m=512 the ratio only falls
// below 0.95 when NDV is under ~5,000, and the pre-check therefore declined
// dictionary encoding for essentially EVERY column above ~5k distinct values,
// however repetitive.
//
// Measured on public.github.events row group 0 (262,144 rows), before this:
// dictionary=True and dictionary=False produced BYTE-IDENTICAL output
// (11,574,990 bytes both) — the pre-check rejected all 8 actor/repo columns,
// including the integer ones. Their real distinct ratios are 0.23-0.28 against
// a 0.5 gate, and feeding the writer dict-shaped vectors instead (PRESERVE
// mode, which bypasses this gate entirely) measured 44.15 -> 31.83 B/row,
// -27.9%, ~4.1 GB on that one dataset.
//
// The distinct count itself is no longer estimated here: every hashable
// chunk counts its distinct hashes exactly (encode_column_chunk), and the
// gate below receives that count.

// ── File-level NDV (FileMetaData key_value_metadata `rugo.ndv.<column>`) ──
//
// The per-chunk distinct_count is exact, but a FILE's NDV cannot be derived
// from per-chunk counts once a mid-cardinality column is spread unsorted over
// many row groups: the reader's merge (AggregateColumnStats) brackets it
// between the max and the sum, and measured 5-50x LOW on TPC-DS key columns
// (ss_customer_sk 90,858 true -> 5,366), which flipped Q72's join order. So
// every chunk feeds the SAME XXH64-of-PLAIN hashes it already computed into a
// K=1024 sketch, the file's sketches are merged as row groups are encoded
// (FileNdv), and the footer stores ONE scalar per column: the exact count
// while the merged sketch holds fewer than K hashes, else the KMV estimate
// (~3% relative standard error).
//
// Only the count is stored, never the sketch, so the family tag binds nothing
// outside this writer: it keeps these XXH64 sketches from ever being merged
// with a stored draken-hash (family 2) sketch, which would be meaningless —
// see draken/core/kmv_sketch.h.
using FileNdvSketch =
    draken::KmvSketch<1024u, draken::KmvHashFamily::kRugoWriterDecision>;

// One column chunk's input to FileNdv. `tracked` is false for a type with no
// value hash (bool) and for arrays; one untracked chunk drops the column from
// the file-level NDV (a partial sketch would under-count).
struct ColumnKmv {
  bool tracked = false;
  uint64_t present = 0; // non-null rows the sketch covers
  FileNdvSketch sketch;
};

// How far over the budget a BYTE_ARRAY dictionary's PREDICTED size must sit
// before the build is skipped.
//
// This is a skip-the-work threshold, not the gate. The gate is the BYTE budget,
// enforced exactly, per value, inside the builders below — this only decides
// whether attempting the build is worth the pass. The distinct COUNT is exact,
// but the DISTINCT values' byte size is unknowable before the build and is
// priced at the mean present-value length; the margin absorbs that length
// skew so it cannot decline a column the builder would have accepted.
static const double DICT_STRING_SKIP_MARGIN = 1.25;

// Total PLAIN bytes the present values of this column chunk would occupy. For
// BYTE_ARRAY this walks the lengths only — the payload bytes are never touched.
inline size_t dict_plain_bytes(const ColumnInput &col, size_t num_rows,
                               size_t present) {
  const size_t w = dict_fixed_value_bytes(col);
  if (w != 0)
    return present * w;
  if (col.type != PT_BYTE_ARRAY)
    return 0;
  size_t total = 0;
  for (size_t i = 0; i < num_rows; i++) {
    if (!is_valid(col.validity, i))
      continue;
    total += 4u + (size_t)col.strs[i].len;
  }
  return total;
}

// The byte budget a dictionary build must stay inside, plus whether attempting
// the build is worth the pass at all. `ndv` is the chunk's EXACT distinct
// count of present values (encode_column_chunk counts it from the hashes).
struct DictBudget {
  bool worth_attempting = false;
  size_t byte_budget = 0; // dictionary-page bytes the build may not exceed
};

inline DictBudget dict_byte_budget(const ColumnInput &col, size_t num_rows,
                                   size_t present, size_t ndv) {
  DictBudget out;
  const size_t plain_bytes = dict_plain_bytes(col, num_rows, present);
  if (plain_bytes == 0 || present == 0 || ndv == 0)
    return out;

  const uint32_t bw_ndv = (uint32_t)std::min<size_t>(ndv, 0xFFFFFFFFu);
  const size_t code_bytes =
      (present * (size_t)dict_bit_width(bw_ndv) + 7u) / 8u;

  const double allowed =
      (double)plain_bytes * DICT_BYTE_TOLERANCE - (double)code_bytes;
  if (allowed <= 0.0)
    return out; // the codes alone already cost more than PLAIN
  const size_t page_ceiling = std::max<size_t>(
      DICT_MIN_PAGE_BYTES, (size_t)((double)plain_bytes * DICT_MAX_PAGE_FRACTION));
  out.byte_budget = std::min<size_t>((size_t)allowed, page_ceiling);
  out.byte_budget = std::min<size_t>(out.byte_budget, DICT_MAX_BUDGET_BYTES);

  // Skip-the-work prediction. For a fixed width the dictionary's byte size is
  // known exactly from the distinct count, so this is the real answer. For
  // BYTE_ARRAY the DISTINCT values' byte size is unknowable until they are
  // seen, so this prices them at the mean present-value length and leans
  // generous by DICT_STRING_SKIP_MARGIN — the running budget inside
  // build_string_dict is what actually enforces the gate, per value.
  const size_t w = dict_fixed_value_bytes(col);
  double predicted;
  double ceiling = (double)out.byte_budget;
  if (w != 0) {
    predicted = (double)ndv * (double)w;
  } else {
    predicted = (double)ndv * ((double)plain_bytes / (double)present);
    ceiling *= DICT_STRING_SKIP_MARGIN;
  }
  out.worth_attempting = predicted <= ceiling;
  return out;
}

// ── Dictionary build over PRECOMPUTED row hashes ───────────────────────────
//
// Open-addressed hash -> code table keyed by the hash computed above, so the
// build costs a probe per row and no second hash pass. Power-of-two capacity,
// linear probing, doubled at 70% load; a rehash only moves (hash, row, code)
// triples and never re-reads a value.
//
// ⛔ The VALUE is compared on every hash match, and that is a correctness
// obligation rather than a tuning choice: XXH64 collides, and two distinct
// values sharing one dictionary entry would silently write one value in place
// of the other. `eq` is bit equality — which is what the std::unordered_map
// keys this replaces meant for every type, integers by `==` and floats by the
// bit pattern they were explicitly memcpy'd into.
class HashedDictIndex {
public:
  explicit HashedDictIndex(size_t expected) {
    size_t want = 16;
    while (want < expected * 2u)
      want <<= 1;
    slots_.assign(want, Slot{});
    mask_ = want - 1u;
  }

  // Returns the existing code for `hash`/`row`, or kAbsent with `at` set to the
  // slot the caller must fill via `insert`.
  static const uint32_t kAbsent = 0xFFFFFFFFu;

  template <typename EqFn>
  uint32_t find(uint64_t hash, size_t row, EqFn &&eq, size_t &at) const {
    size_t idx = (size_t)(hash * 0x9E3779B97F4A7C15ull >> 32) & mask_;
    for (;;) {
      const Slot &s = slots_[idx];
      if (!s.used) {
        at = idx;
        return kAbsent;
      }
      if (s.hash == hash && eq(s.row, row))
        return s.code;
      idx = (idx + 1u) & mask_;
    }
  }

  void insert(size_t at, uint64_t hash, size_t row, uint32_t code) {
    slots_[at] = Slot{hash, (uint32_t)row, code, true};
    if (++count_ * 10u > slots_.size() * 7u)
      grow();
  }

private:
  struct Slot {
    uint64_t hash = 0;
    uint32_t row = 0;
    uint32_t code = 0;
    bool used = false;
  };

  void grow() {
    std::vector<Slot> bigger(slots_.size() * 2u, Slot{});
    const size_t mask = bigger.size() - 1u;
    for (const Slot &s : slots_) {
      if (!s.used)
        continue;
      size_t idx = (size_t)(s.hash * 0x9E3779B97F4A7C15ull >> 32) & mask;
      while (bigger[idx].used)
        idx = (idx + 1u) & mask;
      bigger[idx] = s;
    }
    slots_.swap(bigger);
    mask_ = mask;
  }

  std::vector<Slot> slots_;
  size_t mask_ = 0;
  size_t count_ = 0;
};

// Auto-build a dictionary over fixed-width values from the precomputed row
// hashes. Returns false (=> emit PLAIN) once the distinct count exceeds the
// gate; on success `dict` holds the unique values in first-seen order and
// `codes` one code per logical row.
//
// Values are keyed on their BIT PATTERN via memcmp, so this one template serves
// integers and floats alike: -0.0 and +0.0 stay distinct dictionary entries and
// NaN payloads are preserved verbatim, and the dictionary round-trips the exact
// stored value rather than an ==-equivalent one.
template <typename T>
inline bool build_numeric_dict(const T *vals, const uint8_t *validity,
                               size_t num_rows, size_t byte_budget,
                               const std::vector<uint64_t> &row_hashes,
                               size_t expected_distinct, std::vector<T> &dict,
                               std::vector<uint32_t> &codes) {
  const size_t cap = byte_budget / sizeof(T); // entries the budget affords
  HashedDictIndex index(std::min(expected_distinct, cap));
  auto eq = [vals](size_t a, size_t b) {
    return std::memcmp(&vals[a], &vals[b], sizeof(T)) == 0;
  };
  codes.assign(num_rows, 0);
  for (size_t i = 0; i < num_rows; i++) {
    if (!is_valid(validity, i))
      continue;
    size_t at = 0;
    const uint32_t found = index.find(row_hashes[i], i, eq, at);
    if (found != HashedDictIndex::kAbsent) {
      codes[i] = found;
    } else {
      if (dict.size() >= cap)
        return false;
      const uint32_t code = (uint32_t)dict.size();
      index.insert(at, row_hashes[i], i, code);
      dict.push_back(vals[i]);
      codes[i] = code;
    }
  }
  return true;
}

// DECIMAL (FLBA) variant of build_numeric_dict: the values are `width`-byte
// little-endian unscaled integers (8 or 16 — the edge's dec_width), keyed on
// their bytes exactly as build_numeric_dict keys on its bit pattern.
inline bool build_decimal_dict(const uint8_t *vals, size_t width,
                               const uint8_t *validity, size_t num_rows,
                               size_t byte_budget,
                               const std::vector<uint64_t> &row_hashes,
                               size_t expected_distinct,
                               std::vector<uint8_t> &dict,
                               std::vector<uint32_t> &codes) {
  const size_t cap = byte_budget / width; // entries the budget affords
  HashedDictIndex index(std::min(expected_distinct, cap));
  auto eq = [vals, width](size_t a, size_t b) {
    return std::memcmp(vals + a * width, vals + b * width, width) == 0;
  };
  codes.assign(num_rows, 0);
  uint32_t count = 0;
  for (size_t i = 0; i < num_rows; i++) {
    if (!is_valid(validity, i))
      continue;
    size_t at = 0;
    const uint32_t found = index.find(row_hashes[i], i, eq, at);
    if (found != HashedDictIndex::kAbsent) {
      codes[i] = found;
    } else {
      if (count >= cap)
        return false;
      index.insert(at, row_hashes[i], i, count);
      dict.insert(dict.end(), vals + i * width, vals + (i + 1) * width);
      codes[i] = count++;
    }
  }
  return true;
}

inline bool build_string_dict(const StrSlice *vals, const uint8_t *validity,
                              size_t num_rows, size_t byte_budget,
                              const std::vector<uint64_t> &row_hashes,
                              size_t expected_distinct,
                              std::vector<StrSlice> &dict,
                              std::vector<uint32_t> &codes) {
  // The dictionary's byte size is only knowable as the distinct values arrive,
  // so the budget is enforced here, per value, as a RUNNING total: 4 bytes of
  // PLAIN length prefix plus the payload, exactly what the dictionary page will
  // hold. `expected_distinct` sizes the index and is not a gate.
  size_t dict_bytes = 0;
  HashedDictIndex index(expected_distinct);
  auto eq = [vals](size_t a, size_t b) {
    return vals[a].len == vals[b].len &&
           std::memcmp(vals[a].ptr, vals[b].ptr, vals[a].len) == 0;
  };
  codes.assign(num_rows, 0);
  for (size_t i = 0; i < num_rows; i++) {
    if (!is_valid(validity, i))
      continue;
    size_t at = 0;
    const uint32_t found = index.find(row_hashes[i], i, eq, at);
    if (found != HashedDictIndex::kAbsent) {
      codes[i] = found;
    } else {
      const size_t entry_bytes = 4u + (size_t)vals[i].len;
      if (dict_bytes + entry_bytes > byte_budget)
        return false;
      dict_bytes += entry_bytes;
      const uint32_t code = (uint32_t)dict.size();
      index.insert(at, row_hashes[i], i, code);
      dict.push_back(vals[i]);
      codes[i] = code;
    }
  }
  return true;
}
// Build a dictionary page (PLAIN-encoded dict values) followed by an
// RLE_DICTIONARY data page. `col` must point its typed buffers at the
// `col.dict_count` dictionary values, with `col.codes` (one per logical row)
// and `col.validity` (per logical row) set. Only the entries a valid row uses
// are written: a PRESERVE dictionary may be shared with rows outside this row
// group (a scan morsel holds its source row group's whole dictionary). Returns
// the concatenated page bytes plus the dictionary-page length so the caller can
// locate the data page.
struct DictColumnBuild {
  std::vector<uint8_t> bytes;
  size_t uncompressed_total; // both page headers + both raw bodies
  size_t dict_page_len;      // bytes occupied by the dictionary page
  // The same two pages under CODEC_UNCOMPRESSED, for the
  // keep-whichever-is-smaller rule. Populated only when a compressing codec was
  // requested. The dictionary page has its own length in this variant, so the
  // caller must swap BOTH fields together or data_page_offset will point into
  // the middle of the dictionary page.
  std::vector<uint8_t> plain_bytes;
  size_t plain_dict_page_len = 0;
  // One entry per DATA page (the dictionary page is not listed). Empty unless
  // a page index was requested.
  std::vector<PageMeta> pages;
  // DATA pages after the dictionary page, always counted (encoding_stats).
  uint32_t data_pages = 0;
};

inline DictColumnBuild build_dict_column(const ColumnInput &col, size_t num_rows,
                                         int codec, ZstdSettings zstd,
                                         size_t max_page_bytes, bool want_index) {
  ColumnInput dv = col;
  dv.validity = nullptr; // dict values carry no nulls
  dv.codes = nullptr;    // read the dict buffer positionally [0, dict_count)

  // ---- sort the dictionary (WORM: pay the ordering cost once at write) ----
  //
  // A sorted dictionary lets a reader turn a range/equality predicate into a
  // contiguous CODE interval (two binary searches + an integer range compare),
  // advertised via DictionaryPageHeader.is_sorted. Sortable types: INT32/INT64
  // (incl. DATE32/TIMESTAMP64) numerically, DECIMAL FLBA by its signed unscaled
  // value (the order compute_stats bounds it by), BYTE_ARRAY by unsigned-byte
  // lexicographic order (matches compute_stats / Parquet BYTE_ARRAY ordering).
  // Floats are deliberately excluded — NaN / -0.0 break monotonic code ranges.
  // We emit the dictionary-page values in sorted order and remap each row's
  // code through the inverse permutation; column stats and bloom were computed
  // from the original codes upstream, so they are unaffected.
  const bool is_decimal = col.type == PT_FLBA && col.logical == LK_DECIMAL;
  const bool sorted = (col.type == PT_INT32 || col.type == PT_INT64 ||
                       col.type == PT_BYTE_ARRAY || is_decimal);
  // perm[new_code] = old_code, over the used entries only; inv is its inverse.
  std::vector<uint32_t> perm;
  std::vector<uint32_t> inv(col.dict_count, 0);
  {
    std::vector<uint8_t> used(col.dict_count, 0);
    uint32_t n_used = 0;
    for (size_t i = 0; i < num_rows && n_used < col.dict_count; i++) {
      if (!is_valid(col.validity, i))
        continue;
      uint8_t &u = used[col.codes[i]];
      n_used += !u;
      u = 1;
    }
    perm.reserve(n_used);
    for (uint32_t k = 0; k < col.dict_count; k++)
      if (used[k])
        perm.push_back(k);
    if (perm.empty() && col.dict_count > 0)
      perm.push_back(0); // no valid row: keep one entry, not an empty page
  }
  const uint32_t D = (uint32_t)perm.size();
  std::vector<int32_t> s_i32;    // the written entries, in dictionary-page order
  std::vector<int64_t> s_i64;
  std::vector<float> s_f32;
  std::vector<double> s_f64;
  std::vector<StrSlice> s_str;
  std::vector<uint8_t> s_dec;
  if (D > 0) {
    // Order in the DECLARED domain: an unsigned value at or above the signed
    // midpoint occupies a negative slot, so a signed compare would emit a
    // dictionary that is not actually ordered while still advertising
    // is_sorted=true — breaking the code-interval search that flag promises.
    if (col.type == PT_INT64)
      std::sort(perm.begin(), perm.end(), [&](uint32_t a, uint32_t b) {
        return col.is_unsigned ? (uint64_t)col.i64[a] < (uint64_t)col.i64[b]
                               : col.i64[a] < col.i64[b];
      });
    else if (col.type == PT_INT32)
      std::sort(perm.begin(), perm.end(), [&](uint32_t a, uint32_t b) {
        return col.is_unsigned ? (uint32_t)col.i32[a] < (uint32_t)col.i32[b]
                               : col.i32[a] < col.i32[b];
      });
    else if (is_decimal) {
      const size_t w = (size_t)col.dec_width;
      std::vector<__int128> key(col.dict_count);
      for (uint32_t k : perm) {
        const uint8_t *p = col.dec_raw + (size_t)k * w;
        if (w == 8) {
          int64_t t;
          std::memcpy(&t, p, 8);
          key[k] = t;
        } else {
          std::memcpy(&key[k], p, 16); // dec_width == 16
        }
      }
      std::sort(perm.begin(), perm.end(),
                [&](uint32_t a, uint32_t b) { return key[a] < key[b]; });
    } else if (col.type == PT_BYTE_ARRAY)
      std::sort(perm.begin(), perm.end(), [&](uint32_t a, uint32_t b) {
        return str_lt(col.strs[a], col.strs[b]);
      });
    for (uint32_t k = 0; k < D; k++)
      inv[perm[k]] = k;
    auto pick = [&](const auto *src, auto &dst) {
      dst.resize(D);
      for (uint32_t k = 0; k < D; k++)
        dst[k] = src[perm[k]];
      return dst.data();
    };
    switch (col.type) {
    case PT_INT32:      dv.i32 = pick(col.i32, s_i32); break;
    case PT_INT64:      dv.i64 = pick(col.i64, s_i64); break;
    case PT_FLOAT:      dv.f32 = pick(col.f32, s_f32); break;
    case PT_DOUBLE:     dv.f64 = pick(col.f64, s_f64); break;
    case PT_BYTE_ARRAY: dv.strs = pick(col.strs, s_str); break;
    case PT_FLBA: {
      const size_t w = (size_t)col.dec_width;
      s_dec.resize((size_t)D * w);
      for (uint32_t k = 0; k < D; k++)
        std::memcpy(s_dec.data() + (size_t)k * w,
                    col.dec_raw + (size_t)perm[k] * w, w);
      dv.dec_raw = s_dec.data();
      break;
    }
    default:
      throw std::logic_error("parquet writer: a dictionary over an unsupported physical type");
    }
  }

  // ---- dictionary page: PLAIN values, all present (in sorted order) ----
  std::vector<uint8_t> dict_body;
  encode_values(dv, D, dict_body);
  size_t dict_uncompressed = dict_body.size();
  std::vector<uint8_t> dict_stored = (codec == CODEC_ZSTD)
                                         ? zstd_compress_block(dict_body, zstd)
                                         : dict_body;

  auto dict_header = [&](size_t stored_size) {
    TCompactWriter dh;
    dh.structBegin();
    dh.writeI32Field(1, PAGE_DICTIONARY);            // type
    dh.writeI32Field(2, (int32_t)dict_uncompressed); // uncompressed_page_size
    dh.writeI32Field(3, (int32_t)stored_size);       // compressed_page_size
    dh.writeFieldHeader(CT_STRUCT, 7);               // dictionary_page_header
    dh.structBegin();
    dh.writeI32Field(1, (int32_t)D);                 // num_values
    dh.writeI32Field(2, ENC_PLAIN);                  // encoding (PLAIN values)
    dh.writeBoolField(3, sorted);                    // is_sorted (see above)
    dh.structEnd();
    dh.structEnd();
    return dh.buf;
  };
  std::vector<uint8_t> dh_buf = dict_header(dict_stored.size());

  // ---- data pages: def levels, bit_width byte, RLE/bit-packed indices ----
  //
  // One page per row range. The dictionary page above is SHARED by all of them
  // (parquet allows exactly one dictionary page per column chunk); each data
  // page carries its own definition levels and its own slice of the code
  // stream, so a reader that jumps straight to page k still needs the
  // dictionary page but no other data page — which is what makes page-level
  // pruning work on a dict-encoded column.
  const int bw = dict_bit_width(D);
  const size_t rows_per_page =
      (max_page_bytes == 0 || num_rows <= 1)
          ? num_rows
          : rows_per_page_for(col, num_rows, max_page_bytes);

  // Build one data page covering rows [start, start+count) of the chunk.
  auto build_one = [&](size_t start, size_t count) {
    std::vector<uint8_t> data_body;
    std::vector<uint8_t> def = page_def_levels(col, start, count);
    put_u32_le(data_body, (uint32_t)def.size());
    data_body.insert(data_body.end(), def.begin(), def.end());
    data_body.push_back((uint8_t)bw);
    std::vector<uint32_t> present;
    present.reserve(count);
    for (size_t i = start; i < start + count; i++)
      if (is_valid(col.validity, i))
        present.push_back(inv[col.codes[i]]);
    std::vector<uint8_t> idx =
        encode_dict_indices(present.data(), present.size(), bw);
    data_body.insert(data_body.end(), idx.begin(), idx.end());

    const size_t data_uncompressed = data_body.size();
    // Codes repeat in short runs that a longer minimum match would miss.
    std::vector<uint8_t> data_stored =
        (codec == CODEC_ZSTD) ? zstd_compress_block(data_body, {zstd.level, 0}) : data_body;

    auto data_header = [&](size_t stored_size) {
      TCompactWriter ph;
      ph.structBegin();
      ph.writeI32Field(1, PAGE_DATA);
      ph.writeI32Field(2, (int32_t)data_uncompressed);
      ph.writeI32Field(3, (int32_t)stored_size);
      ph.writeFieldHeader(CT_STRUCT, 5); // data_page_header
      ph.structBegin();
      ph.writeI32Field(1, (int32_t)count);     // num_values (incl. nulls)
      ph.writeI32Field(2, ENC_RLE_DICTIONARY); // encoding
      ph.writeI32Field(3, ENC_RLE);            // definition_level_encoding
      ph.writeI32Field(4, ENC_RLE);            // repetition_level_encoding
      ph.structEnd();
      ph.structEnd();
      return ph.buf;
    };

    PageBuild pb;
    pb.bytes = concat_page(data_header(data_stored.size()), data_stored);
    if (codec == CODEC_ZSTD) {
      pb.plain_bytes = concat_page(data_header(data_uncompressed), data_body);
      pb.uncompressed_total = pb.plain_bytes.size();
    } else {
      pb.uncompressed_total = pb.bytes.size();
    }
    return pb;
  };

  std::vector<uint8_t> data_stored_all;  // every data page, compressed variant
  std::vector<uint8_t> data_plain_all;   // every data page, uncompressed variant
  std::vector<PageMeta> pages;
  // A zero-row chunk still emits one (empty) data page, as the single-page
  // build always did — rows_per_page is 0 there and the loop runs exactly once.
  uint32_t n_data_pages = 0;
  for (size_t start = 0;;) {
    const size_t count = (rows_per_page == 0) ? 0 : std::min(rows_per_page, num_rows - start);
    PageBuild pb = build_one(start, count);
    ++n_data_pages;
    if (want_index) {
      ColumnInput sub = slice_rows(col, start);
      pages.push_back(make_page_meta(sub, count, (int64_t)start, pb, codec));
    }
    data_stored_all.insert(data_stored_all.end(), pb.bytes.begin(), pb.bytes.end());
    data_plain_all.insert(data_plain_all.end(), pb.plain_bytes.begin(), pb.plain_bytes.end());
    start += count;
    if (start >= num_rows) break;
  }

  auto assemble = [](const std::vector<uint8_t> &dhb,
                     const std::vector<uint8_t> &dbody,
                     const std::vector<uint8_t> &data_pages) {
    std::vector<uint8_t> b;
    b.reserve(dhb.size() + dbody.size() + data_pages.size());
    b.insert(b.end(), dhb.begin(), dhb.end());
    b.insert(b.end(), dbody.begin(), dbody.end());
    b.insert(b.end(), data_pages.begin(), data_pages.end());
    return b;
  };

  DictColumnBuild out;
  out.dict_page_len = dh_buf.size() + dict_stored.size();
  out.bytes = assemble(dh_buf, dict_stored, data_stored_all);
  out.pages = std::move(pages);
  out.data_pages = n_data_pages;
  if (codec == CODEC_ZSTD) {
    std::vector<uint8_t> pdh = dict_header(dict_uncompressed);
    out.plain_dict_page_len = pdh.size() + dict_uncompressed;
    out.plain_bytes = assemble(pdh, dict_body, data_plain_all);
    out.uncompressed_total = out.plain_bytes.size();
  } else {
    out.uncompressed_total = out.bytes.size();
  }
  return out;
}

// ---- schema serialization ----

// Emit an INTEGER(bitWidth, isSigned) LogicalType annotation as the current
// schema element's field 10 (logicalType). Matches PyArrow/parquet-mr output
// for narrow and unsigned integer columns: the physical type stays INT32/INT64
// and a conformant reader recovers the declared width and signedness. Field 10
// is the last field in a SchemaElement, preserving ascending field-id order.
inline void emit_int_logical(TCompactWriter &w, int bit_width, bool is_signed,
                             int32_t field_id = -1) {
  // Emits the legacy ConvertedType (field 6) AND the modern logicalType union
  // (field 10); the caller owns the enclosing SchemaElement struct's
  // structBegin/structEnd. Both are written because some readers (DuckDB) key
  // width/signedness detection on the legacy ConvertedType, matching
  // parquet-mr/PyArrow output. Field ids stay ascending (6 before 10); caller
  // has already written fields <= 4.
  int conv;
  if (is_signed)
    conv = bit_width == 8 ? CONV_INT_8
         : bit_width == 16 ? CONV_INT_16
         : bit_width == 32 ? CONV_INT_32
         : CONV_INT_64;
  else
    conv = bit_width == 8 ? CONV_UINT_8
         : bit_width == 16 ? CONV_UINT_16
         : bit_width == 32 ? CONV_UINT_32
         : CONV_UINT_64;
  w.writeI32Field(6, conv);            // ConvertedType INT_N / UINT_N
  if (field_id >= 0) w.writeI32Field(9, field_id);  // field_id, between 8 and 10
  w.writeFieldHeader(CT_STRUCT, 10);   // logicalType
  w.structBegin();                     //   LogicalType union
  w.writeFieldHeader(CT_STRUCT, 10);   //   INTEGER member (union field id 10)
  w.structBegin();                     //     IntType { 1: i8 bitWidth; 2: bool isSigned }
  w.writeFieldHeader(CT_BYTE, 1);      //       bitWidth (i8)
  w.writeByte((uint8_t)bit_width);
  w.writeBoolField(2, is_signed);      //       isSigned
  w.structEnd();                       //     IntType
  w.structEnd();                       //   LogicalType union
}

// SchemaElement.field_id (9): written after fields <= 8 and before logicalType
// (10), keeping field ids ascending; -1 writes nothing (no-id files unchanged).
inline void emit_field_id(TCompactWriter &w, int32_t id) {
  if (id >= 0) w.writeI32Field(9, id);
}

inline void write_schema(TCompactWriter &w, const std::vector<ColumnInput> &cols) {
  // Flat pre-order list: root + each column's subtree. A primitive is 1 element;
  // a LIST nested `array_depth` deep is (2*array_depth + 1): each level adds a
  // LIST group + a repeated "list" group, plus the single leaf "element".
  // A group leaf adds its `groups`; the root's children are the top-level fields.
  uint32_t n_elems = 1;
  int32_t top_fields = 0;
  for (const auto &c : cols) {
    n_elems += c.is_array ? (uint32_t)(2 * c.array_depth + 1) : 1;
    n_elems += (uint32_t)c.groups.size();
    if (c.path.empty()) top_fields++;
    for (const SchemaGroup &g : c.groups) top_fields += g.top ? 1 : 0;
  }
  w.writeFieldHeader(CT_LIST, 2); // FileMetaData.schema
  w.writeListHeader(CT_STRUCT, n_elems);

  // root
  w.structBegin();
  w.writeStringField(4, "schema");                 // name
  w.writeI32Field(5, top_fields);                  // num_children
  w.structEnd();

  for (const auto &c : cols) {
    for (const SchemaGroup &g : c.groups) {
      w.structBegin();
      w.writeI32Field(3, g.required ? REP_REQUIRED : REP_OPTIONAL);
      w.writeStringField(4, g.name);
      w.writeI32Field(5, g.num_children);
      emit_field_id(w, g.field_id);
      if (g.variant) {
        w.writeFieldHeader(CT_STRUCT, 10);         // logicalType
        w.structBegin();                           //   LogicalType union
        w.writeFieldHeader(CT_STRUCT, 16);         //   VARIANT member
        w.structBegin();                           //     VariantType
        w.writeFieldHeader(CT_BYTE, 1);            //     specification_version (i8)
        w.writeByte(1);
        w.structEnd();
        w.structEnd();
      }
      w.structEnd();
    }
    if (c.is_array) {
      // `array_depth` nested LIST levels then the leaf. Each level is a LIST
      // group (OPTIONAL) followed by a repeated "list" group. The outermost
      // group carries the column name; deeper LIST groups are named "element"
      // (the element of the enclosing list is itself a list). Mirrors Arrow/
      // PyArrow's encoding, e.g. depth 2:
      //   name(List) -> list -> element(List) -> list -> element(leaf).
      auto elem_id = [&](int k) { return c.element_ids.empty() ? -1 : c.element_ids[k]; };
      for (int lvl = 0; lvl < c.array_depth; lvl++) {
        w.structBegin();                           // LIST group
        w.writeI32Field(3, REP_OPTIONAL);          // repetition_type
        w.writeStringField(4, lvl == 0 ? c.name : std::string("element"));
        w.writeI32Field(5, 1);                     // num_children
        w.writeI32Field(6, CONV_LIST);             // converted_type LIST
        emit_field_id(w, lvl == 0 ? c.field_id : elem_id(lvl - 1));
        w.writeFieldHeader(CT_STRUCT, 10);         // logicalType
        w.structBegin();                           //   LogicalType union
        if (c.vector_dim > 0 && !c.vector_as_list) {
          w.writeFieldHeader(CT_STRUCT, 20);       //   FINITE_VECTOR member
          w.structBegin();                         //   FiniteVectorType
          w.writeI32Field(1, c.vector_dim);        //     num_elements
          w.structEnd();
        } else {
          w.writeFieldHeader(CT_STRUCT, 3);        //   LIST member
          w.structBegin();                         //   ListType {}
          w.structEnd();
        }
        w.structEnd();
        w.structEnd();

        w.structBegin();                           // repeated group "list"
        w.writeI32Field(3, REP_REPEATED);
        w.writeStringField(4, "list");
        w.writeI32Field(5, 1);                     // num_children
        w.structEnd();
      }

      w.structBegin();                             // "element" leaf
      w.writeI32Field(1, (int32_t)c.elem_type);    // type
      if (c.vector_as_list) {
        w.writeI32Field(3, REP_REQUIRED);
        w.writeStringField(4, "element");
        emit_field_id(w, elem_id(0));
        w.structEnd();
        continue;
      }
      if (c.vector_dim > 0) {
        // FINITE_VECTOR leaf: REQUIRED FLBA(2) annotated FLOAT16 (LogicalTypes.md
        // "Finite Vectors" requires the element REQUIRED).
        w.writeI32Field(2, c.dec_width);           // type_length
        w.writeI32Field(3, REP_REQUIRED);
        w.writeStringField(4, "element");
        emit_field_id(w, elem_id(0));
        w.writeFieldHeader(CT_STRUCT, 10);         // logicalType
        w.structBegin();                           //   LogicalType union
        w.writeFieldHeader(CT_STRUCT, 15);         //   FLOAT16 member
        w.structBegin();                           //   Float16Type {}
        w.structEnd();
        w.structEnd();
        w.structEnd();
        continue;
      }
      w.writeI32Field(3, REP_OPTIONAL);            // repetition_type
      w.writeStringField(4, "element");
      if (c.elem_type == PT_BYTE_ARRAY && c.elem_is_utf8)
        w.writeI32Field(6, CONV_UTF8);
      if (c.int_bit_width > 0)                    // narrow/unsigned leaf annotation
        emit_int_logical(w, c.int_bit_width, !c.is_unsigned, elem_id(c.array_depth - 1));
      else
        emit_field_id(w, elem_id(c.array_depth - 1));
      w.structEnd();
      continue;
    }
    w.structBegin();
    // Field order MUST be ascending: type(1), type_length(2), repetition(3),
    // name(4), converted_type(6), scale(7), precision(8), logicalType(10).
    w.writeI32Field(1, (int32_t)c.type);           // type
    if (c.type == PT_FLBA)
      w.writeI32Field(2, c.dec_width);             // type_length
    w.writeI32Field(3, c.leaf_required ? REP_REQUIRED : REP_OPTIONAL); // repetition_type
    w.writeStringField(4, c.path.empty() ? c.name : c.path.back());   // name

    if (c.logical == LK_DECIMAL) {
      w.writeI32Field(6, CONV_DECIMAL);
      w.writeI32Field(7, c.dec_scale);             // scale
      w.writeI32Field(8, c.dec_precision);         // precision
      emit_field_id(w, c.field_id);
      w.writeFieldHeader(CT_STRUCT, 10);           // logicalType
      w.structBegin();                             //   LogicalType union
      w.writeFieldHeader(CT_STRUCT, 5);            //   DECIMAL member
      w.structBegin();                             //     DecimalType
      w.writeI32Field(1, c.dec_scale);
      w.writeI32Field(2, c.dec_precision);
      w.structEnd();
      w.structEnd();
    } else if (c.logical == LK_DATE) {
      w.writeI32Field(6, CONV_DATE);
      emit_field_id(w, c.field_id);
      w.writeFieldHeader(CT_STRUCT, 10);
      w.structBegin();                             // LogicalType union
      w.writeFieldHeader(CT_STRUCT, 6);            // DATE member
      w.structBegin();                             // DateType {}
      w.structEnd();
      w.structEnd();
    } else if (c.logical == LK_INTERVAL) {
      // FLBA(12); only ConvertedType INTERVAL (no LogicalType union member).
      w.writeI32Field(6, CONV_INTERVAL);
      emit_field_id(w, c.field_id);
    } else if (c.logical == LK_UUID) {
      // FLBA(16); LogicalType UUID (union member 14, empty UUIDType). There is
      // no ConvertedType for UUID.
      emit_field_id(w, c.field_id);
      w.writeFieldHeader(CT_STRUCT, 10);
      w.structBegin();                             // LogicalType union
      w.writeFieldHeader(CT_STRUCT, 14);           // UUID member
      w.structBegin();                             // UUIDType {}
      w.structEnd();
      w.structEnd();
    } else if (c.logical == LK_TIME) {
      if (c.ts_unit == TU_MILLIS)
        w.writeI32Field(6, CONV_TIME_MILLIS);
      else if (c.ts_unit == TU_MICROS)
        w.writeI32Field(6, CONV_TIME_MICROS);
      emit_field_id(w, c.field_id);
      w.writeFieldHeader(CT_STRUCT, 10);
      w.structBegin();                             // LogicalType union
      w.writeFieldHeader(CT_STRUCT, 7);            // TIME member
      w.structBegin();                             // TimeType
      w.writeBoolField(1, c.ts_utc);               //   isAdjustedToUTC
      w.writeFieldHeader(CT_STRUCT, 2);            //   unit
      w.structBegin();                             //   TimeUnit union
      w.writeFieldHeader(CT_STRUCT, c.ts_unit);    //     MILLIS/MICROS/NANOS
      w.structBegin();
      w.structEnd();
      w.structEnd();
      w.structEnd();
      w.structEnd();
    } else if (c.logical == LK_TIMESTAMP) {
      // ConvertedType only covers MILLIS/MICROS; NANOS relies on logicalType.
      if (c.ts_unit == TU_MILLIS)
        w.writeI32Field(6, CONV_TIMESTAMP_MILLIS);
      else if (c.ts_unit == TU_MICROS)
        w.writeI32Field(6, CONV_TIMESTAMP_MICROS);
      emit_field_id(w, c.field_id);
      w.writeFieldHeader(CT_STRUCT, 10);
      w.structBegin();                             // LogicalType union
      w.writeFieldHeader(CT_STRUCT, 8);            // TIMESTAMP member
      w.structBegin();                             // TimestampType
      w.writeBoolField(1, c.ts_utc);               //   isAdjustedToUTC
      w.writeFieldHeader(CT_STRUCT, 2);            //   unit
      w.structBegin();                             //   TimeUnit union
      w.writeFieldHeader(CT_STRUCT, c.ts_unit);    //     MILLIS/MICROS/NANOS
      w.structBegin();                             //     (empty)
      w.structEnd();
      w.structEnd();
      w.structEnd();
      w.structEnd();
    } else if (c.type == PT_BYTE_ARRAY && c.is_utf8) {
      w.writeI32Field(6, CONV_UTF8);               // converted_type
      emit_field_id(w, c.field_id);
    } else if (c.int_bit_width > 0) {
      // Narrow and/or unsigned integer column: physical INT32/INT64 +
      // INTEGER(width, isSigned) logicalType. Bits are the signed reinterpret;
      // a conformant reader recovers the declared width and signedness. INT32
      // and INT64 carry no annotation (int_bit_width == 0) — the physical type
      // already states them exactly.
      emit_int_logical(w, c.int_bit_width, !c.is_unsigned, c.field_id);
    } else {
      emit_field_id(w, c.field_id);                // no annotation at all
    }
    w.structEnd();
  }
}

// ---- PageIndex serialization ----
//
// PageMeta and the two Thrift serializers live in page_index_writer.hpp, which
// depends on nothing but the Compact Protocol writer so page_index_test.cpp can
// round-trip writer output through the reader's parser directly.

// Map a column's parquet physical type onto the bound ordering the PageIndex
// writer needs. Returns false for a column that cannot carry a sound
// ColumnIndex: arrays (no leaf statistics, same rule as the footer's
// Statistics) and FLBA (DECIMAL/INTERVAL), whose stats bytes are big-endian
// two's complement and do not order byte-wise across zero.
inline bool page_index_bound_kind(const ColumnInput &c, PageBoundKind &kind) {
  // shortcut: no index for a group leaf (the reader prunes top-level columns only); add one when it prunes leaves.
  if (c.is_array || !c.path.empty()) return false;
  switch (c.type) {
  case PT_INT32:   kind = PB_INT32;  return true;
  case PT_INT64:   kind = PB_INT64;  return true;
  case PT_FLOAT:   kind = PB_FLOAT;  return true;
  case PT_DOUBLE:  kind = PB_DOUBLE; return true;
  case PT_BOOLEAN: kind = PB_BYTES;  return true;  // 1 byte, byte-wise order
  case PT_BYTE_ARRAY: kind = PB_BYTES; return true;
  default: return false;
  }
}

// ---- ColumnMetaData.encoding_stats ----
//
// One parquet PageEncodingStats: how many pages of `page_type` use `encoding`.
struct PageEncStat {
  int32_t page_type;
  int32_t encoding;
  int32_t count;
};

// What this writer's chunk holds: a dictionary chunk (`data_encoding` ==
// RLE_DICTIONARY) is ONE PLAIN dictionary page then `data_pages` RLE_DICTIONARY
// data pages (never a PLAIN fallback); any other chunk is `data_pages` data
// pages in `data_encoding` (PLAIN, or ALP when the column asks for it and gate_alp
// kept it). Stating
// it lets a reader know from the footer alone whether every data page is
// dictionary-encoded.
inline std::vector<PageEncStat> chunk_encoding_stats(int32_t data_encoding,
                                                     uint32_t data_pages) {
  std::vector<PageEncStat> out;
  if (data_encoding == ENC_RLE_DICTIONARY)
    out.push_back(PageEncStat{PAGE_DICTIONARY, ENC_PLAIN, 1});
  out.push_back(PageEncStat{PAGE_DATA, data_encoding, (int32_t)data_pages});
  return out;
}

// ---- BYTE_ARRAY bound truncation ----
//
// A chunk's min/max are bounds, and parquet lets a writer store shorter ones
// than the values (is_min/max_value_exact = false). Long strings (URLs, titles,
// free text) are most of a footer's statistics bytes, and 16 bytes already
// separates the values that prune: an id, a CVE number, a URL's scheme+host.
// Both cuts keep the bound sound under unsigned-byte lexicographic order (the
// order rugo's reader prunes with), and a UTF-8 column's cut stays valid UTF-8:
//
//   lower: the value cut at the longest prefix <= 16 bytes that ends on a
//          character boundary. A prefix sorts at or before the value.
//   upper: the value cut after its last byte j < 16 that can be incremented
//          (UTF-8: an ASCII byte below 0x7F; binary: any byte below 0xFF),
//          with that byte incremented. It agrees with the value up to j and is
//          greater at j, so it sorts after the value.
//
// A value of at most 16 bytes, or one with no incrementable byte in its first
// 16, is written whole and stays exact. A truncated min can never equal a
// truncated or exact max (the upper cut is strictly greater than its value),
// so `min == max` keeps meaning "constant chunk".
static const size_t kStatTruncateBytes = 16;

inline bool truncate_stat_lower(const std::vector<uint8_t> &v, bool utf8,
                                std::vector<uint8_t> &out) {
  if (v.size() <= kStatTruncateBytes) return false;
  size_t cut = kStatTruncateBytes;
  if (utf8)
    while (cut > 0 && (v[cut] & 0xC0) == 0x80) cut--; // back off a continuation byte
  out.assign(v.begin(), v.begin() + (std::ptrdiff_t)cut);
  return true;
}

inline bool truncate_stat_upper(const std::vector<uint8_t> &v, bool utf8,
                                std::vector<uint8_t> &out) {
  if (v.size() <= kStatTruncateBytes) return false;
  for (size_t j = kStatTruncateBytes; j-- > 0;) {
    const uint8_t b = v[j];
    if (utf8 ? b < 0x7F : b != 0xFF) {
      out.assign(v.begin(), v.begin() + (std::ptrdiff_t)j);
      out.push_back((uint8_t)(b + 1));
      return true;
    }
  }
  return false;
}

// ---- ColumnMetaData / ColumnChunk / RowGroup ----

inline void write_column_chunk(TCompactWriter &w, const ColumnInput &c,
                               size_t num_rows, int64_t data_page_offset,
                               int64_t dict_page_offset,
                               size_t compressed_total, size_t uncompressed_total,
                               int codec, bool statistics, const ColumnStats &stats,
                               int64_t bloom_offset, int32_t bloom_length,
                               int64_t oi_offset, int32_t oi_length,
                               int64_t ci_offset, int32_t ci_length,
                               const std::vector<PageEncStat> &encoding_stats) {
  w.structBegin(); // ColumnChunk
  // file_offset points at the first page of the chunk (the dictionary page
  // when present, otherwise the data page).
  w.writeI64Field(2, dict_page_offset >= 0 ? dict_page_offset : data_page_offset);
  w.writeFieldHeader(CT_STRUCT, 3);                // meta_data
  {
    w.structBegin(); // ColumnMetaData
    w.writeI32Field(1, (int32_t)(c.is_array ? c.elem_type : c.type)); // type
    // encodings: dict chunks declare [RLE_DICTIONARY, PLAIN, RLE] (data page,
    // dict page, def levels); other chunks declare [PLAIN or ALP, RLE].
    if (dict_page_offset >= 0) {
      w.writeFieldHeader(CT_LIST, 2);
      w.writeListHeader(CT_I32, 3);
      w.writeListI32(ENC_RLE_DICTIONARY);
      w.writeListI32(ENC_PLAIN);
      w.writeListI32(ENC_RLE);
    } else {
      w.writeFieldHeader(CT_LIST, 2);
      w.writeListHeader(CT_I32, 2);
      w.writeListI32(data_page_encoding(c));
      w.writeListI32(ENC_RLE);
    }
    // path_in_schema: [name] for primitives; for a list nested `array_depth`
    // deep, [name, ("list","element") x array_depth] — e.g. depth 1
    // [name,"list","element"], depth 2 [name,"list","element","list","element"].
    w.writeFieldHeader(CT_LIST, 3);
    if (c.is_array) {
      w.writeListHeader(CT_BINARY, (uint32_t)(1 + 2 * c.array_depth));
      w.writeListString(c.name);
      for (int lvl = 0; lvl < c.array_depth; lvl++) {
        w.writeListString("list");
        w.writeListString("element");
      }
    } else if (!c.path.empty()) {
      w.writeListHeader(CT_BINARY, (uint32_t)c.path.size());
      for (const std::string &step : c.path) w.writeListString(step);
    } else {
      w.writeListHeader(CT_BINARY, 1);
      w.writeListString(c.name);
    }
    w.writeI32Field(4, codec);                     // codec
    w.writeI64Field(5, (int64_t)(c.is_array ? c.num_levels : num_rows)); // num_values
    w.writeI64Field(6, (int64_t)uncompressed_total); // total_uncompressed_size
    w.writeI64Field(7, (int64_t)compressed_total);   // total_compressed_size
    // key_value_metadata (field 8): the chunk's exact integer sum (chunk_sum.hpp).
    if (statistics && stats.has_sum) {
      w.writeFieldHeader(CT_LIST, 8);
      w.writeListHeader(CT_STRUCT, 1);
      w.structBegin(); // KeyValue
      w.writeStringField(1, rugo_parquet::kChunkSumKey);
      w.writeStringField(2, rugo_parquet::format_chunk_sum(stats.sum));
      w.structEnd();
    }
    w.writeI64Field(9, data_page_offset);          // data_page_offset
    if (dict_page_offset >= 0)
      w.writeI64Field(11, dict_page_offset);       // dictionary_page_offset
    // statistics (field 12): null_count(3), distinct_count(4), max_value(5),
    // min_value(6), is_max_value_exact(7), is_min_value_exact(8). Ascending
    // ids. Omitted for LIST columns (nested null semantics — no leaf stats), and
    // for every column of a file written with statistics off.
    if (statistics && !c.is_array) {
      w.writeFieldHeader(CT_STRUCT, 12);
      w.structBegin(); // Statistics
      w.writeI64Field(3, stats.null_count);
      if (stats.distinct_count >= 0)
        w.writeI64Field(4, stats.distinct_count); // hash-derived NDV
      if (stats.has_minmax) {
        // BYTE_ARRAY bounds are cut to kStatTruncateBytes (truncate_stat_*);
        // every other type's bound is its PLAIN value, exact.
        std::vector<uint8_t> max_cut, min_cut;
        const bool is_ba = c.type == PT_BYTE_ARRAY;
        const bool max_truncated =
            is_ba && truncate_stat_upper(stats.max_bytes, c.is_utf8, max_cut);
        const bool min_truncated =
            is_ba && truncate_stat_lower(stats.min_bytes, c.is_utf8, min_cut);
        const std::vector<uint8_t> &max_out = max_truncated ? max_cut : stats.max_bytes;
        const std::vector<uint8_t> &min_out = min_truncated ? min_cut : stats.min_bytes;
        w.writeBinaryField(5, max_out.data(), max_out.size());
        w.writeBinaryField(6, min_out.data(), min_out.size());
        w.writeBoolField(7, stats.max_exact && !max_truncated); // is_max_value_exact
        w.writeBoolField(8, stats.min_exact && !min_truncated); // is_min_value_exact
      }
      w.structEnd();
    }
    // encoding_stats (field 13), verbatim (see chunk_encoding_stats); omitted
    // when not stated.
    if (!encoding_stats.empty()) {
      w.writeFieldHeader(CT_LIST, 13);
      w.writeListHeader(CT_STRUCT, (uint32_t)encoding_stats.size());
      for (const PageEncStat &s : encoding_stats) {
        w.structBegin();                // PageEncodingStats
        w.writeI32Field(1, s.page_type); //   page_type
        w.writeI32Field(2, s.encoding);  //   encoding
        w.writeI32Field(3, s.count);     //   count
        w.structEnd();
      }
    }
    // bloom_filter_offset(14) / bloom_filter_length(15) — ascending after 13.
    if (bloom_offset >= 0) {
      w.writeI64Field(14, bloom_offset);
      w.writeI32Field(15, bloom_length);
    }
    // size_statistics (field 16): only unencoded_byte_array_data_bytes (1).
    // The level histograms (2, 3) carry nothing for a flat column that
    // null_count does not, and the spec lets them be omitted there.
    if (statistics && !c.is_array && stats.unencoded_ba_bytes >= 0) {
      w.writeFieldHeader(CT_STRUCT, 16);
      w.structBegin(); // SizeStatistics
      w.writeI64Field(1, stats.unencoded_ba_bytes);
      w.structEnd();
    }
    w.structEnd();
  }
  // PageIndex locations (ColumnChunk fields 4-7, ascending after meta_data).
  // Both pairs are written together or not at all — rugo's reader needs both to
  // prune, and a lone OffsetIndex would cost tail bytes nothing here consumes.
  if (oi_offset >= 0 && ci_offset >= 0) {
    w.writeI64Field(4, oi_offset); // offset_index_offset
    w.writeI32Field(5, oi_length); // offset_index_length
    w.writeI64Field(6, ci_offset); // column_index_offset
    w.writeI32Field(7, ci_length); // column_index_length
  }
  w.structEnd();
}

// ---- shared row-group / footer assembly ----
//
// Per-row-group metadata collected during the write loop and consumed by the
// footer. Namespace-scope so both the one-shot WriteParquet and the streaming
// writer below share it (no drift — CLAUDE.md §11).
struct RGMeta {
  std::vector<int64_t>     data_offsets;
  std::vector<int64_t>     dict_offsets;
  std::vector<size_t>      sizes;
  std::vector<size_t>      uncompressed;
  std::vector<ColumnStats> stats;
  std::vector<int64_t>     bloom_offset;
  std::vector<int32_t>     bloom_length;
  // Codec is PER COLUMN CHUNK, not per file: a chunk whose compressed form is
  // no smaller than its raw form is stored raw and records CODEC_UNCOMPRESSED
  // here. Parquet declares the codec in ColumnMetaData, so this is legal and
  // every conforming reader dispatches on it (rugo's own does).
  std::vector<int32_t>     codecs;
  // Per-chunk ColumnMetaData.encoding_stats, written verbatim. Filled by
  // encode_column_chunk from the pages it built (chunk_encoding_stats), or
  // carried from a source footer by the patch path; empty = not stated.
  std::vector<std::vector<PageEncStat>> encoding_stats;
  // Per-column data-page metadata for the PageIndex. Empty (per column, or
  // entirely) when no page index was requested or the column carries none
  // (arrays). ci_*/oi_* are filled by write_page_index once the tail is laid
  // out; -1/0 means "this chunk has no index" and the footer omits the fields.
  std::vector<std::vector<PageMeta>> pages;
  std::vector<int64_t>     ci_offset;
  std::vector<int32_t>     ci_length;
  std::vector<int64_t>     oi_offset;
  std::vector<int32_t>     oi_length;
  size_t row_count      = 0;
  size_t total_byte_size = 0;
  // False when the row group was written with statistics off: its chunks carry
  // no Statistics struct, no `rugo.sum`, no SizeStatistics, and `stats` above is
  // left default. The footer reads this, so the patch path (which carries a
  // source file's statistics) keeps the default.
  bool   statistics     = true;

  // Size every per-column vector for a row group of `ncols` columns, with the
  // "nothing here" defaults the footer reads as absence. ONE place, so a new
  // per-column field cannot be initialised by write_row_group_chunks and missed
  // by the patch path (whose footer would then index past the end).
  void init_columns(size_t ncols, int codec) {
    data_offsets.assign(ncols, 0);
    dict_offsets.assign(ncols, -1);
    sizes.assign(ncols, 0);
    uncompressed.assign(ncols, 0);
    stats.assign(ncols, ColumnStats{});
    bloom_offset.assign(ncols, -1);
    bloom_length.assign(ncols, 0);
    codecs.assign(ncols, codec);
    encoding_stats.assign(ncols, std::vector<PageEncStat>{});
    pages.assign(ncols, std::vector<PageMeta>{});
    ci_offset.assign(ncols, -1);
    ci_length.assign(ncols, 0);
    oi_offset.assign(ncols, -1);
    oi_length.assign(ncols, 0);
  }
};

// ---- shared row-group encoding and placement ----
//
// Encoding and placement are two steps. encode_row_group serialises every
// column chunk of ONE row group into position-independent buffers; the
// place_* helpers append those buffers to the file and pin the absolute
// offsets the footer records. Splitting the two is what lets a file be laid
// out COLUMN-MAJOR IN BLOCKS (write_block) with every bloom filter in the tail
// (write_bloom_tail) — the grouped layout of
// docs/PARQUET_GROUPED_COLUMN_MAJOR_DESIGN.md — while the column patcher keeps
// its row-major, bloom-before-chunk arrangement through write_row_group_chunks.
// One encoder feeds both layouts, so the two cannot drift.
struct EncodedChunk {
  std::vector<uint8_t> bytes;    // [dictionary page][data pages...], as stored
  int64_t dict_len = -1;         // bytes of the dictionary page at the front; -1 = none
  std::vector<PageMeta> pages;   // data pages; file_offset RELATIVE to bytes[0]
};

struct EncodedRowGroup {
  size_t rows = 0;
  std::vector<EncodedChunk> chunks;            // per column, schema order
  std::vector<std::vector<uint8_t>> blooms;    // per column; empty = no filter
  std::vector<ColumnKmv> kmv;                  // per column; FileNdv's input
  std::vector<std::vector<HashCount>> top;     // per column; FileMcv's input
  RGMeta meta;                                 // offsets are filled by placement
};

// The file's per-column NDV, merged one row group at a time as row groups are
// encoded (the chunk sketches die with their EncodedRowGroup), and stated once
// in the footer as `rugo.ndv.<column>` (file_ndv.hpp). Memory: one K=1024
// sketch per column, whatever the file's size.
struct FileNdv {
  struct Col {
    bool poisoned = false; // some chunk had no sketch: the column is not stated
    uint64_t present = 0;  // non-null rows merged
    FileNdvSketch sketch;
  };
  std::vector<Col> cols;

  void add(const EncodedRowGroup &erg) {
    if (cols.empty()) cols.resize(erg.kmv.size());
    if (cols.size() != erg.kmv.size())
      throw std::logic_error("FileNdv: row groups disagree on the column count");
    for (size_t i = 0; i < cols.size(); i++) {
      Col &c = cols[i];
      if (c.poisoned) continue;
      const ColumnKmv &k = erg.kmv[i];
      if (!k.tracked) {
        c.poisoned = true;
        c.sketch = FileNdvSketch{};
        continue;
      }
      c.present += k.present;
      c.sketch.merge(k.sketch);
    }
  }

  // Footer values, one per column, "" when the column is not stated
  // (untracked, or no non-null value in the whole file). Below K distinct the
  // sketch holds every distinct hash, so the count is exact. Above it the KMV
  // estimate is clamped to what is certain: at least the K distinct hashes
  // held, at most the non-null rows.
  std::vector<std::string> values() const {
    std::vector<std::string> out(cols.size());
    for (size_t i = 0; i < cols.size(); i++) {
      bool exact = false;
      const uint64_t n = count(i, exact);
      if (n != 0) out[i] = rugo_parquet::format_file_ndv(exact, n);
    }
    return out;
  }

  // Column i's stated count (0 = not stated), and whether it is exact.
  uint64_t count(size_t i, bool &exact) const {
    const Col &c = cols[i];
    exact = false;
    if (c.poisoned || c.sketch.size() == 0) return 0;
    if (c.sketch.is_exact()) {
      exact = true;
      return (uint64_t)c.sketch.size();
    }
    uint64_t n = (uint64_t)std::llround(c.sketch.estimate());
    n = std::max<uint64_t>(n, (uint64_t)c.sketch.size());
    return std::min<uint64_t>(n, c.present);
  }
};

// The file's per-column most frequent values, merged one row group at a time
// from each group's kRowGroupMcvKeep heaviest hashes (exact within the group)
// and stated once in the footer as `rugo.mcv.<column>` (file_mcv.hpp). A
// value's file count is the sum of its counts in the groups that kept it, so
// it is a lower bound. Memory: at most kFileMcvTrackCap hashes per column;
// past it the lightest are dropped (a dropped value that recurs restarts from
// its later groups — still a lower bound).
inline constexpr size_t kFileMcvTrackCap = 8192;

struct FileMcv {
  struct Col {
    bool poisoned = false; // some chunk was not counted: the column is not stated
    std::unordered_map<uint64_t, uint64_t> counts;
  };
  std::vector<Col> cols;

  void add(const EncodedRowGroup &erg) {
    if (cols.empty()) cols.resize(erg.top.size());
    if (cols.size() != erg.top.size() || cols.size() != erg.kmv.size())
      throw std::logic_error("FileMcv: row groups disagree on the column count");
    for (size_t i = 0; i < cols.size(); i++) {
      Col &c = cols[i];
      if (c.poisoned) continue;
      if (!erg.kmv[i].tracked) {
        c.poisoned = true;
        c.counts.clear();
        continue;
      }
      for (const HashCount &e : erg.top[i]) c.counts[e.hash] += e.count;
      if (c.counts.size() > kFileMcvTrackCap) prune(c);
    }
  }

  // Footer values, one per column, "" when not stated: the heaviest values
  // above twice the uniform rate (non-null rows / NDV), at most
  // kFileMcvMaxEntries. A count past uint32 is refused, not clamped.
  std::vector<std::string> values(const FileNdv &ndv) const {
    std::vector<std::string> out(cols.size());
    if (ndv.cols.size() != cols.size())
      throw std::logic_error("FileMcv: NDV and MCV disagree on the column count");
    for (size_t i = 0; i < cols.size(); i++) {
      const Col &c = cols[i];
      bool exact = false;
      const uint64_t distinct = ndv.count(i, exact);
      if (c.poisoned || c.counts.empty() || distinct == 0) continue;
      const double floor = 2.0 * (double)ndv.cols[i].present / (double)distinct;
      std::vector<HashCount> heavy;
      for (const auto &e : c.counts)
        if ((double)e.second > floor) heavy.push_back(HashCount{e.first, e.second});
      if (heavy.empty()) continue;
      const size_t keep = std::min(heavy.size(), rugo_parquet::kFileMcvMaxEntries);
      std::partial_sort(heavy.begin(), heavy.begin() + keep, heavy.end(), heavier);
      std::vector<rugo_parquet::FileMcvEntry> entries(keep);
      for (size_t k = 0; k < keep; k++) {
        if (heavy[k].count > UINT32_MAX)
          throw std::runtime_error("parquet writer: a value's count in this file exceeds the "
                                   "rugo.mcv uint32 field");
        entries[k] = rugo_parquet::FileMcvEntry{(uint32_t)heavy[k].hash, (uint32_t)heavy[k].count};
      }
      out[i] = rugo_parquet::format_file_mcv(entries);
    }
    return out;
  }

 private:
  static bool heavier(const HashCount &a, const HashCount &b) {
    return a.count != b.count ? a.count > b.count : a.hash < b.hash;
  }

  static void prune(Col &c) {
    std::vector<HashCount> all;
    all.reserve(c.counts.size());
    for (const auto &e : c.counts) all.push_back(HashCount{e.first, e.second});
    const size_t keep = kFileMcvTrackCap / 2;
    std::partial_sort(all.begin(), all.begin() + keep, all.end(), heavier);
    c.counts.clear();
    for (size_t k = 0; k < keep; k++) c.counts.emplace(all[k].hash, all[k].count);
  }
};

// An empty EncodedRowGroup for `ncols` columns of `rg_rows` rows: every
// per-column slot exists before any column is encoded, so the columns can fill
// their own slots concurrently.
inline EncodedRowGroup init_encoded_row_group(size_t ncols, size_t rg_rows,
                                              int codec, bool statistics) {
  EncodedRowGroup erg;
  erg.rows = rg_rows;
  erg.chunks.resize(ncols);
  erg.blooms.resize(ncols);
  erg.kmv.resize(ncols);
  erg.top.resize(ncols);
  erg.meta.row_count = rg_rows;
  erg.meta.init_columns(ncols, codec);
  erg.meta.statistics = statistics;
  return erg;
}

// Encode column chunk `i` of ONE row group into `erg`. `rg_cols` are the
// already-sliced per-row-group column views; `rg_rows` their row count. Writes
// ONLY erg's index-i slots (meta.*[i], chunks[i], blooms[i]) and reads nothing
// another column writes, which is what lets encode_row_groups run every column
// of a block at once. Nothing here knows where the bytes will land:
// data_offsets / dict_offsets / bloom_offset and the page offsets are assigned
// by place_chunk / place_bloom.
inline void encode_column_chunk(EncodedRowGroup &erg,
                                const std::vector<ColumnInput> &rg_cols,
                                size_t i, size_t rg_rows, int codec, int profile,
                                size_t max_page_bytes, bool want_index) {
  RGMeta &meta = erg.meta;

  // Settle each page's stored-vs-plain size and its offset RELATIVE to the
  // chunk's first byte, now that the chunk's variant is decided. Data pages run
  // contiguously from `first` (0, or the dictionary page's length).
  auto relativise_pages = [&](size_t i, std::vector<PageMeta> pages, int64_t first) {
    if (pages.empty()) return;
    const bool use_plain = (codec == CODEC_ZSTD && meta.codecs[i] == CODEC_UNCOMPRESSED);
    int64_t at = first;
    for (PageMeta &pm : pages) {
      pm.size = (int64_t)(use_plain ? pm.plain_size : pm.stored_size);
      pm.file_offset = at;
      at += pm.size;
    }
    erg.chunks[i].pages = std::move(pages);
  };

  // Keep the compressed chunk only when it clears kKeepCompressedFloor. NOT
  // "whichever is smaller" — a chunk compressing to 96-100% of raw costs a full
  // decompression pass on every read to save a rounding error in bytes, and
  // decompression is 80.5% of parquet read CPU (make clickbench-profile,
  // 2026-08-11). The floor buys those reads back at a bounded byte cost.
  //
  // zstd emits a frame header even when it finds nothing to compress, so an
  // incompressible chunk comes back LARGER than the bytes that went in — 17 of
  // ClickBench hits' 105 columns land at 0.847x. The floor subsumes that case;
  // the wasted compress work is bounded because the chunks that fail it are
  // precisely the ones zstd bails out of at near-memcpy speed.
  auto keep_compressed = [&](PageBuild &pb, size_t i) {
    if (codec != CODEC_ZSTD) return;
    if (compressed_clears_floor(pb.bytes.size(), pb.plain_bytes.size())) return;
    pb.bytes = std::move(pb.plain_bytes);
    meta.codecs[i] = CODEC_UNCOMPRESSED;
  };

  {
    const ZstdSettings zstd = zstd_settings_for(rg_cols[i], profile);
    if (rg_cols[i].is_array) {
      PageBuild pb = build_array_data_pages(rg_cols[i], codec, zstd,
                                            rg_rows, max_page_bytes);
      keep_compressed(pb, i);
      meta.sizes[i]        = pb.bytes.size();
      meta.uncompressed[i] = pb.uncompressed_total;
      meta.encoding_stats[i] = chunk_encoding_stats(data_page_encoding(rg_cols[i]), pb.data_pages);
      erg.chunks[i].bytes  = std::move(pb.bytes);
      return;   // arrays carry no statistics, no bloom and no page index
    }

    // Statistics off: no min/max/sum/size pass and no NDV (chunk or file). Only
    // the null count survives, because the dictionary decision needs the number
    // of present rows.
    size_t null_count;
    if (meta.statistics) {
      meta.stats[i] = compute_stats(rg_cols[i], rg_rows);
      null_count = (size_t)meta.stats[i].null_count;
    } else {
      null_count = (size_t)count_nulls(rg_cols[i], rg_rows);
    }

    // ONE XXH64 pass per column, shared by every consumer of a value hash:
    // the chunk's distinct_count, the file-level NDV (FileNdv), the bloom
    // filter and the dictionary-encoding decision — see hash_column_rows.
    // Taken for a hashable type whenever one of those consumers exists: the NDV
    // statistics are written whether or not the column carries a bloom filter (a
    // bloom-less column used to lose its distinct_count with it). A chunk with
    // statistics off, no bloom and no dictionary has no consumer, so it pays no
    // hash pass.
    const size_t present_rows = rg_rows - null_count;
    std::vector<uint64_t> row_hashes;
    const bool have_row_hashes =
        (meta.statistics || rg_cols[i].bloom || rg_cols[i].dict_enabled) &&
        hash_column_rows(rg_cols[i], rg_rows, row_hashes);

    // Set below from the distinct hashes, so it is EXACT; the dictionary
    // decision reuses it.
    size_t exact_ndv = 0;

    if (have_row_hashes) {
      std::vector<uint64_t> hashes =
          compact_present_hashes(row_hashes, rg_cols[i].validity, rg_rows);
      if (meta.statistics) {
        ColumnKmv &kmv = erg.kmv[i];
        kmv.tracked = true;
        kmv.present = (uint64_t)hashes.size();
        kmv.sketch.add_many(hashes.data(), hashes.size());
        if (!hashes.empty()) {
          // One counting pass gives the exact distinct count and the group's
          // heaviest values (FileMcv). Below K distinct the sketch's size IS
          // the count, which bounds the table to a cache-sized one.
          const bool small = kmv.sketch.is_exact();
          exact_ndv = count_hashes(hashes, small ? kmv.sketch.size() : hashes.size(),
                                   kRowGroupMcvKeep, erg.top[i]);
          if (small && exact_ndv != kmv.sketch.size())
            throw std::logic_error("parquet writer: hash count disagrees with the exact sketch");
          meta.stats[i].distinct_count = (int64_t)exact_ndv;
        }
      } else if (!hashes.empty()) {
        // No sketch to read the count from; the bloom size and the dictionary
        // budget still need it.
        exact_ndv = bloom_ndv(hashes);
      }
      if (rg_cols[i].bloom && !hashes.empty()) {
        BloomFilter bf = bloom_build(hashes, exact_ndv, 0.01);
        std::vector<uint8_t> hdr = build_bloom_header((int32_t)bf.bitset.size());
        std::vector<uint8_t> &bloom = erg.blooms[i];
        bloom.reserve(hdr.size() + bf.bitset.size());
        bloom.insert(bloom.end(), hdr.begin(), hdr.end());
        bloom.insert(bloom.end(), bf.bitset.begin(), bf.bitset.end());
        meta.bloom_length[i] = (int32_t)bloom.size();
      }
    }

    bool use_dict = false;
    DictColumnBuild dcb;
    BuiltDict bd;
    if (rg_cols[i].codes != nullptr) {
      use_dict = true;
      dcb = build_dict_column(rg_cols[i], rg_rows, codec, zstd,
                              max_page_bytes, want_index);
    } else if (rg_cols[i].dict_enabled) {
      const size_t present = present_rows;
      ColumnInput dcol = rg_cols[i];
      bool built = false;
      if (have_row_hashes) {
        // exact_ndv is the chunk's distinct count; an all-null chunk leaves it
        // 0, which dict_byte_budget declines.
        const size_t expected = exact_ndv;
        const DictBudget budget = dict_byte_budget(rg_cols[i], rg_rows, present,
                                                   exact_ndv);
        const size_t byte_budget = budget.byte_budget;
        if (budget.worth_attempting) {
          switch (rg_cols[i].type) {
          case PT_INT32:
            built = build_numeric_dict<int32_t>(rg_cols[i].i32, rg_cols[i].validity,
                                                rg_rows, byte_budget, row_hashes, expected,
                                                bd.i32, bd.codes);
            if (built) { dcol.i32 = bd.i32.data(); dcol.dict_count = (uint32_t)bd.i32.size(); }
            break;
          case PT_INT64:
            built = build_numeric_dict<int64_t>(rg_cols[i].i64, rg_cols[i].validity,
                                                rg_rows, byte_budget, row_hashes, expected,
                                                bd.i64, bd.codes);
            if (built) { dcol.i64 = bd.i64.data(); dcol.dict_count = (uint32_t)bd.i64.size(); }
            break;
          case PT_FLOAT:
            built = build_numeric_dict<float>(rg_cols[i].f32, rg_cols[i].validity,
                                              rg_rows, byte_budget, row_hashes, expected,
                                              bd.f32, bd.codes);
            if (built) { dcol.f32 = bd.f32.data(); dcol.dict_count = (uint32_t)bd.f32.size(); }
            break;
          case PT_DOUBLE:
            built = build_numeric_dict<double>(rg_cols[i].f64, rg_cols[i].validity,
                                               rg_rows, byte_budget, row_hashes, expected,
                                               bd.f64, bd.codes);
            if (built) { dcol.f64 = bd.f64.data(); dcol.dict_count = (uint32_t)bd.f64.size(); }
            break;
          case PT_BYTE_ARRAY:
            built = build_string_dict(rg_cols[i].strs, rg_cols[i].validity,
                                      rg_rows, byte_budget, row_hashes, expected,
                                      bd.strs, bd.codes);
            if (built) { dcol.strs = bd.strs.data(); dcol.dict_count = (uint32_t)bd.strs.size(); }
            break;
          case PT_FLBA: {
            // Only DECIMAL sets dict_enabled among the FLBA kinds; the byte
            // budget above already declined anything else (width 0).
            const size_t w = (size_t)rg_cols[i].dec_width;
            built = build_decimal_dict(rg_cols[i].dec_raw, w, rg_cols[i].validity,
                                       rg_rows, byte_budget, row_hashes, expected,
                                       bd.dec, bd.codes);
            if (built) { dcol.dec_raw = bd.dec.data(); dcol.dict_count = (uint32_t)(bd.dec.size() / w); }
            break;
          }
          default:
            break;
          }
        }
      }
      if (built) {
        dcol.codes = bd.codes.data();
        use_dict = true;
        dcb = build_dict_column(dcol, rg_rows, codec, zstd,
                                max_page_bytes, want_index);
      }
    }

    // "storage" stores the smaller of a built dictionary and ALP. A PRESERVE-dict chunk has no row
    // values to encode, so it stays a dictionary.
    PageBuild pb;
    if (use_dict && profile == PROFILE_STORAGE && rg_cols[i].alp && !rg_cols[i].codes) {
      auto stored = [](size_t compressed, size_t raw) {
        return compressed_clears_floor(compressed, raw) ? compressed : raw;
      };
      pb = build_data_pages(rg_cols[i], rg_rows, codec, zstd, max_page_bytes, want_index);
      use_dict = stored(dcb.bytes.size(), dcb.plain_bytes.size()) <=
                 stored(pb.bytes.size(), pb.plain_bytes.size());
    }

    if (use_dict) {
      // Both the bytes and the dictionary-page length move together — the
      // plain dictionary page is a different size, and data_page_offset is
      // derived from it.
      if (codec == CODEC_ZSTD &&
          !compressed_clears_floor(dcb.bytes.size(), dcb.plain_bytes.size())) {
        dcb.bytes = std::move(dcb.plain_bytes);
        dcb.dict_page_len = dcb.plain_dict_page_len;
        meta.codecs[i] = CODEC_UNCOMPRESSED;
      }
      erg.chunks[i].dict_len = (int64_t)dcb.dict_page_len;
      meta.encoding_stats[i] = chunk_encoding_stats(ENC_RLE_DICTIONARY, dcb.data_pages);
      meta.sizes[i]        = dcb.bytes.size();
      meta.uncompressed[i] = dcb.uncompressed_total;
      relativise_pages(i, std::move(dcb.pages), (int64_t)dcb.dict_page_len);
      erg.chunks[i].bytes = std::move(dcb.bytes);
    } else {
      if (pb.bytes.empty())  // not already built for the comparison above
        pb = build_data_pages(rg_cols[i], rg_rows, codec, zstd, max_page_bytes, want_index);
      keep_compressed(pb, i);
      meta.sizes[i]        = pb.bytes.size();
      meta.uncompressed[i] = pb.uncompressed_total;
      meta.encoding_stats[i] = chunk_encoding_stats(data_page_encoding(rg_cols[i]), pb.data_pages);
      relativise_pages(i, std::move(pb.pages), 0);
      erg.chunks[i].bytes = std::move(pb.bytes);
    }
  }
}

// One row group to encode: its sliced column views and row count. The views
// must outlive the encode_row_groups call.
struct RowGroupJob {
  const std::vector<ColumnInput> *cols;
  size_t rows;
};

// Encode every column chunk of every row group in `jobs` — normally one block —
// as independent tasks on the shared writer pool, then return the row groups in
// `jobs` order. The bytes are identical to encoding them one after another:
// each chunk is a pure function of its own column slice, and placement (which
// fixes the file order) happens afterwards, serially, in place_chunk.
inline std::vector<EncodedRowGroup> encode_row_groups(
    const std::vector<RowGroupJob> &jobs, int codec, int profile,
    size_t max_page_bytes, bool want_index, bool statistics) {
  std::vector<EncodedRowGroup> out;
  out.reserve(jobs.size());
  size_t ntasks = 0;
  for (const RowGroupJob &j : jobs) {
    out.push_back(init_encoded_row_group(j.cols->size(), j.rows, codec, statistics));
    ntasks += j.cols->size();
  }
  auto run = [&](size_t g, size_t i) {
    encode_column_chunk(out[g], *jobs[g].cols, i, jobs[g].rows, codec, profile,
                        max_page_bytes, want_index);
  };
  if (ntasks <= 1 || rugo_writer::pool_width() <= 1) {
    for (size_t g = 0; g < jobs.size(); g++)
      for (size_t i = 0; i < jobs[g].cols->size(); i++)
        run(g, i);
  } else {
    BS::thread_pool<> &pool = rugo_writer::pool();
    std::vector<std::future<void>> futs;
    futs.reserve(ntasks);
    for (size_t g = 0; g < jobs.size(); g++)
      for (size_t i = 0; i < jobs[g].cols->size(); i++)
        futs.push_back(pool.submit_task([&run, g, i]() { run(g, i); }));
    // Every task reads `jobs` and writes `out`, so ALL of them must finish
    // before either can go out of scope — wait for every one, then surface the
    // first failure.
    for (std::future<void> &f : futs) f.wait();
    for (std::future<void> &f : futs) f.get();
  }
  for (EncodedRowGroup &erg : out) {
    erg.meta.total_byte_size = 0;
    for (size_t s : erg.meta.uncompressed) erg.meta.total_byte_size += s;
  }
  return out;
}

// Encode every column chunk of ONE row group (see encode_row_groups).
inline EncodedRowGroup encode_row_group(const std::vector<ColumnInput> &rg_cols,
                                        size_t rg_rows, int codec, int profile,
                                        size_t max_page_bytes, bool want_index,
                                        bool statistics) {
  std::vector<EncodedRowGroup> one = encode_row_groups(
      {RowGroupJob{&rg_cols, rg_rows}}, codec, profile, max_page_bytes, want_index,
      statistics);
  return std::move(one[0]);
}

// Append column `i`'s chunk to `out` and pin its absolute offsets (dictionary
// page, first data page, every indexed page) into erg.meta. `base_offset` is
// the absolute file position of out[0]. The chunk's bytes are released once
// copied: a placed chunk is dead weight, and a block writer that kept them
// would hold two copies of every block.
inline void place_chunk(std::vector<uint8_t> &out, int64_t base_offset,
                        RGMeta &meta, EncodedChunk &ch, size_t i) {
  const int64_t at = base_offset + (int64_t)out.size();
  if (ch.dict_len >= 0) {
    meta.dict_offsets[i] = at;
    meta.data_offsets[i] = at + ch.dict_len;
  } else {
    meta.dict_offsets[i] = -1;
    meta.data_offsets[i] = at;
  }
  for (PageMeta &pm : ch.pages) pm.file_offset += at;
  meta.pages[i] = std::move(ch.pages);
  out.insert(out.end(), ch.bytes.begin(), ch.bytes.end());
  std::vector<uint8_t>().swap(ch.bytes);
}

inline void place_chunk(std::vector<uint8_t> &out, int64_t base_offset,
                        EncodedRowGroup &erg, size_t i) {
  place_chunk(out, base_offset, erg.meta, erg.chunks[i], i);
}

// Append one column's bloom filter (if it has one) and pin bloom_offset.
inline void place_bloom(std::vector<uint8_t> &out, int64_t base_offset,
                        RGMeta &meta, std::vector<uint8_t> &bloom, size_t i) {
  if (bloom.empty()) return;
  meta.bloom_offset[i] = base_offset + (int64_t)out.size();
  out.insert(out.end(), bloom.begin(), bloom.end());
  std::vector<uint8_t>().swap(bloom);
}

// ROW-MAJOR placement of one row group: for each column, its bloom filter then
// its chunk, in schema order — the arrangement the column patcher appends its
// synthesised chunks in (the bloom rides in the same range as its chunk). This
// is NOT the layout WriteParquet / StreamingParquetWriter produce; they place
// blocks column-major and put every bloom in the file tail (see write_block).
inline void write_row_group_chunks(std::vector<uint8_t> &out, int64_t base_offset,
                                   const std::vector<ColumnInput> &rg_cols,
                                   size_t rg_rows, int codec, int profile,
                                   size_t max_page_bytes, bool want_index,
                                   RGMeta &meta) {
  // Its only caller is the column patcher, whose footer carries every chunk's
  // statistics: always on.
  EncodedRowGroup erg = encode_row_group(rg_cols, rg_rows, codec, profile,
                                         max_page_bytes, want_index,
                                         /*statistics=*/true);
  for (size_t i = 0; i < rg_cols.size(); i++) {
    place_bloom(out, base_offset, erg.meta, erg.blooms[i], i);
    place_chunk(out, base_offset, erg, i);
  }
  meta = std::move(erg.meta);
}

// COLUMN-MAJOR placement of one block of row groups: every column's chunks for
// the block's row groups byte-adjacent, columns in schema order —
//
//     [rg1.c1 rg2.c1 .. rgG.c1][rg1.c2 rg2.c2 .. rgG.c2] ...
//
// so a reader projecting c1 over the block fetches ONE range instead of G. No
// bloom filter is placed here (they go to the tail, write_bloom_tail): a filter
// between two chunks of the same column would split that range. The row group
// stays the unit of decode, statistics and pruning; only the byte order in the
// file changes, and every chunk is still located by its own footer offsets.
inline void write_block(std::vector<uint8_t> &out, int64_t base_offset,
                        std::vector<EncodedRowGroup> &block) {
  if (block.empty()) return;
  const size_t ncols = block[0].chunks.size();
  for (size_t i = 0; i < ncols; i++)
    for (EncodedRowGroup &erg : block)
      place_chunk(out, base_offset, erg, i);
}

// PER-COLUMN block size (docs/PARQUET_WRITE_FOR_READ_SPEED.md §4.5 item 3,
// measured in §4.6, hardened in §4.7). Off by default (chunk_bytes == 0): every
// column is placed by write_block. On, a column is one of two classes:
//
//   WIDE   — placed exactly as write_block places it: column-major in blocks of
//            G, wide columns in schema order, so a reader's fetch block over a
//            wide column stays a block of G and the decode pipeline keeps the
//            granularity §4.4 showed it needs.
//   NARROW — its chunks are NOT placed with the block; they are held and placed
//            later as one byte-adjacent RUN per column, in row-group order,
//            narrow columns in schema order:
//
//     [wide blk1][wide blk2]..[wide blkN][c_a rg1..rgK][c_b rg1..rgK].. [blooms]
//
// Classification, decided from the FIRST block: a column is narrow when its
// LARGEST encoded chunk in that block is at or below `chunk_bytes` (the max,
// not the mean: §4.6 item 6 — one empty row group must not average a wide
// column under the threshold).
//
// Demotion on growth: a narrow column whose chunk in a later block exceeds
// `chunk_bytes × kDemoteFactor` is demoted to WIDE for the rest of the file. Its
// held run is placed at that block boundary (before the block), and from that
// block on its chunks go with the wide ones. Data sorted by one column can start
// a file with a near-empty column that is wide everywhere else (hits OriginalURL:
// 27 KiB a chunk in block 0, 379 KiB over the file, a 364 MiB run undemoted).
// A demoted column's run sits earlier in the file than the remaining narrow
// runs; the reader needs only adjacency within a run, and every chunk is located
// by its own footer offsets.
//
// When runs close: every `run_blocks` blocks when that is > 0; before a block
// whose narrow chunks would take the held bytes past `held_budget` when that is
// > 0 (all runs close together, at the block boundary, and new ones start with
// the block); and once at the end, before the bloom tail. So with a budget and
// run_blocks 0, runs are whole-file when memory allows and degrade to shorter
// runs when it does not. Run boundaries always fall on block boundaries.
//
// Why the reader needs no change: ParquetIOPipeline::infer_fetch_blocks joins
// row group k+1 to k's fetch block only when EVERY projected column's chunk is
// byte-adjacent to its predecessor. A projection of narrow columns alone reads a
// run as ONE fetch block; a projection that includes a wide column falls back to
// blocks of G, and the narrow columns' chunks for those G row groups are fetched
// from their runs as extra ranges (§4.6.2 item 3). A demoted column reads as a
// run up to its demotion and as blocks of G after.
//
// Memory: the held chunks — `held_bytes`, peak `peak_held_bytes`. Without a
// budget that is narrow columns × row groups per run × up to kDemoteFactor ×
// chunk_bytes; with one, at most the budget plus one block's narrow chunks (a
// single block over the budget is held whole and placed at the next boundary).
struct NarrowColumnRuns {
  // A narrow chunk this many times over the threshold demotes its column.
  static constexpr size_t kDemoteFactor = 4;

  size_t chunk_bytes = 0;   // 0 = off
  size_t run_blocks = 0;    // blocks per run; 0 = no fixed length
  size_t held_budget = 0;   // bytes; 0 = no budget
  bool classified = false;
  std::vector<uint8_t> narrow;                                   // per column
  std::vector<std::vector<std::pair<size_t, EncodedChunk>>> held; // [col] -> (rg, chunk)
  std::vector<size_t> held_col_bytes;                            // per column
  size_t blocks_in_run = 0;
  size_t held_bytes = 0;      // bytes of held narrow chunks right now
  size_t peak_held_bytes = 0; // the most ever held at once (after a block is held)
  size_t demoted = 0;         // columns demoted to wide so far
  size_t budget_closes = 0;   // runs closed early by the budget

  bool enabled() const { return chunk_bytes > 0; }

  // Decide the column classes from `block` — the file's FIRST block — once.
  void classify(const std::vector<EncodedRowGroup> &block) {
    if (classified || block.empty()) return;
    const size_t ncols = block[0].chunks.size();
    narrow.assign(ncols, 0);
    held.assign(ncols, {});
    held_col_bytes.assign(ncols, 0);
    for (size_t i = 0; i < ncols; i++) {
      size_t largest = 0;
      for (const EncodedRowGroup &erg : block)
        largest = std::max(largest, erg.chunks[i].bytes.size());
      narrow[i] = largest <= chunk_bytes ? 1 : 0;
    }
    classified = true;
  }

  // Place one block. In order: demote narrow columns this block shows to have
  // grown (their runs placed now); close every run if this block's narrow chunks
  // would take the held bytes past the budget; then wide columns as write_block
  // would (column-major, schema order) and narrow columns' chunks moved to
  // `held`. `first_rg` is the file index of block[0]'s row group; `rg_meta` is
  // indexed by file row-group index and holds every PREVIOUS block's metadata
  // (the callers move a block's metadata out right after this returns).
  void place_block(std::vector<uint8_t> &out, int64_t base_offset,
                   std::vector<EncodedRowGroup> &block, size_t first_rg,
                   std::vector<RGMeta> &rg_meta) {
    if (block.empty()) return;
    const bool first = !classified;
    classify(block);
    const size_t ncols = block[0].chunks.size();
    if (narrow.size() != ncols)
      throw std::logic_error("NarrowColumnRuns: blocks disagree on the column count");
    if (!first) {
      const size_t demote_above = chunk_bytes * kDemoteFactor;
      for (size_t i = 0; i < ncols; i++) {
        if (!narrow[i]) continue;
        bool grew = false;
        for (const EncodedRowGroup &erg : block)
          if (erg.chunks[i].bytes.size() > demote_above) { grew = true; break; }
        if (!grew) continue;
        place_column_run(out, base_offset, rg_meta, i);
        narrow[i] = 0;
        demoted++;
      }
    }
    if (held_budget > 0 && held_bytes > 0) {
      size_t incoming = 0;
      for (size_t i = 0; i < ncols; i++)
        if (narrow[i])
          for (const EncodedRowGroup &erg : block) incoming += erg.chunks[i].bytes.size();
      if (held_bytes + incoming > held_budget) {
        place_runs(out, base_offset, rg_meta);
        budget_closes++;
      }
    }
    for (size_t i = 0; i < ncols; i++) {
      if (narrow[i]) {
        for (size_t k = 0; k < block.size(); k++) {
          const size_t n = block[k].chunks[i].bytes.size();
          held_bytes += n;
          held_col_bytes[i] += n;
          held[i].emplace_back(first_rg + k, std::move(block[k].chunks[i]));
        }
      } else {
        for (EncodedRowGroup &erg : block) place_chunk(out, base_offset, erg, i);
      }
    }
    peak_held_bytes = std::max(peak_held_bytes, held_bytes);
    blocks_in_run++;
  }

  bool run_due() const { return run_blocks > 0 && blocks_in_run >= run_blocks; }

  // Place column i's held chunks, in row-group order, byte-adjacent.
  void place_column_run(std::vector<uint8_t> &out, int64_t base_offset,
                        std::vector<RGMeta> &rg_meta, size_t i) {
    for (auto &entry : held[i]) {
      if (entry.first >= rg_meta.size())
        throw std::logic_error("NarrowColumnRuns: held chunk precedes its row group's metadata");
      place_chunk(out, base_offset, rg_meta[entry.first], entry.second, i);
    }
    held[i].clear();
    held_bytes -= held_col_bytes[i];
    held_col_bytes[i] = 0;
  }

  // Place every held chunk: narrow columns in schema order, each column's
  // chunks in row-group order, byte-adjacent. `rg_meta` must already hold the
  // metadata of every held row group.
  void place_runs(std::vector<uint8_t> &out, int64_t base_offset,
                  std::vector<RGMeta> &rg_meta) {
    for (size_t i = 0; i < held.size(); i++) place_column_run(out, base_offset, rg_meta, i);
    held_bytes = 0;
    blocks_in_run = 0;
  }
};

// Every bloom filter of the file, after the last block and before the page
// index. Column-major over the WHOLE file — column c's filter for row group k
// is immediately followed by its filter for row group k+1 — so one column's
// filters for any run of row groups (a block, or the entire file) are one
// contiguous range. `blooms[rg][i]` is consumed (released) as it is written.
inline void write_bloom_tail(std::vector<uint8_t> &out, int64_t base_offset,
                             std::vector<RGMeta> &rg_meta,
                             std::vector<std::vector<std::vector<uint8_t>>> &blooms) {
  if (rg_meta.empty()) return;
  const size_t ncols = rg_meta[0].bloom_offset.size();
  for (size_t i = 0; i < ncols; i++)
    for (size_t rg = 0; rg < rg_meta.size(); rg++)
      place_bloom(out, base_offset, rg_meta[rg], blooms[rg][i], i);
}

// Per-row-group column views of `cols` for rows [rg_start, rg_start + rg_rows):
// pointers offset, nothing copied. Validity is bit-packed, so rg_start MUST be a
// multiple of 8 (WriteParquet and the streaming writer round the row-group size
// up to one) for the byte offset rg_start>>3 to be exact.
// PRESERVE-dict columns (codes != nullptr): the typed buffers hold dictionary
// VALUES, not per-row data, so only the codes are offset.
inline std::vector<ColumnInput> slice_row_group_cols(const std::vector<ColumnInput> &cols,
                                                     size_t rg_start, size_t rg_rows) {
  std::vector<ColumnInput> rg_cols(cols.size());
  for (size_t i = 0; i < cols.size(); i++) {
    rg_cols[i] = cols[i];
    if (cols[i].is_array) {
      // Arrays aren't one-per-row in rep_levels/def_levels/elem_* — slice
      // via the row->level and row->element offset indexes instead of a
      // flat rg_start pointer add.
      const uint32_t lvl_start = cols[i].row_level_offsets[rg_start];
      const uint32_t lvl_end   = cols[i].row_level_offsets[rg_start + rg_rows];
      const uint32_t el_start  = cols[i].row_element_offsets[rg_start];
      const uint32_t el_end    = cols[i].row_element_offsets[rg_start + rg_rows];
      rg_cols[i].rep_levels  = cols[i].rep_levels + lvl_start;
      rg_cols[i].def_levels  = cols[i].def_levels + lvl_start;
      rg_cols[i].num_levels  = lvl_end - lvl_start;
      rg_cols[i].num_elements = el_end - el_start;
      if (cols[i].i32)     rg_cols[i].i32     = cols[i].i32     + el_start;
      if (cols[i].i64)     rg_cols[i].i64     = cols[i].i64     + el_start;
      if (cols[i].f32)     rg_cols[i].f32     = cols[i].f32     + el_start;
      if (cols[i].f64)     rg_cols[i].f64     = cols[i].f64     + el_start;
      if (cols[i].boolean) rg_cols[i].boolean = cols[i].boolean + el_start;
      if (cols[i].strs)    rg_cols[i].strs    = cols[i].strs    + el_start;
      if (cols[i].dec_raw) rg_cols[i].dec_raw = cols[i].dec_raw
                                                 + (size_t)el_start * (size_t)cols[i].dec_width;
      // Row-level validity bitmap (outer-list null/not-null) is still one
      // bit per ROW like any scalar column — same rg_start>>3 slice below.
    } else if (!cols[i].codes) {
      if (cols[i].i32)     rg_cols[i].i32     = cols[i].i32     + rg_start;
      if (cols[i].i64)     rg_cols[i].i64     = cols[i].i64     + rg_start;
      if (cols[i].f32)     rg_cols[i].f32     = cols[i].f32     + rg_start;
      if (cols[i].f64)     rg_cols[i].f64     = cols[i].f64     + rg_start;
      if (cols[i].boolean) rg_cols[i].boolean = cols[i].boolean + rg_start;
      if (cols[i].strs)    rg_cols[i].strs    = cols[i].strs    + rg_start;
      if (cols[i].dec_raw) rg_cols[i].dec_raw = cols[i].dec_raw
                                                 + rg_start * (size_t)cols[i].dec_width;
    }
    if (cols[i].validity)
      rg_cols[i].validity = cols[i].validity + (rg_start >> 3);
    if (cols[i].levels)
      rg_cols[i].levels = cols[i].levels + rg_start;
    if (cols[i].codes)
      rg_cols[i].codes = cols[i].codes + rg_start;
  }
  return rg_cols;
}

// Row-group splitting needs every ARRAY column to be sliceable per row group
// (see ColumnInput's row_level_offsets / row_element_offsets). Fail loud rather
// than silently degrading to a single row group: a caller that asked for N-row
// row groups and got one giant row group with no error is exactly the "hidden
// behaviour" this project forbids.
inline void require_array_row_offsets(const std::vector<ColumnInput> &cols,
                                      const char *who) {
  for (const auto &c : cols) {
    if (c.is_array && (!c.row_level_offsets || !c.row_element_offsets)) {
      throw std::invalid_argument(
          std::string(who) + ": row-group splitting requires row_level_offsets/"
          "row_element_offsets on every ARRAY column (needed to slice "
          "rep/def levels and element values per row group)");
    }
  }
}

// Row-group size as written: rounded UP to a multiple of 8 so validity
// bit-offsets stay byte-aligned (slice_row_group_cols). 0 = one row group.
inline size_t aligned_rows_per_row_group(size_t max_rows_per_rg) {
  return max_rows_per_rg > 0 ? ((max_rows_per_rg + 7) & ~(size_t)7) : 0;
}

// Emit RowGroup.sorting_columns (field 4): one SortingColumn per schema
// column whose ColumnInput carries sorted_hint, in schema order. Omits the
// field entirely when no column in this row group is hinted (matches the
// optional-field-by-omission pattern used elsewhere in this writer, e.g.
// bloom_filter_offset/length). The writer does not verify the hint — see
// ColumnInput::sorted_hint.
inline void write_sorting_columns(TCompactWriter &fm,
                                  const std::vector<ColumnInput> &rg_cols) {
  std::vector<size_t> idxs;
  for (size_t i = 0; i < rg_cols.size(); i++)
    if (rg_cols[i].sorted_hint) idxs.push_back(i);
  if (idxs.empty())
    return;

  fm.writeFieldHeader(CT_LIST, 4);
  fm.writeListHeader(CT_STRUCT, (uint32_t)idxs.size());
  for (size_t i : idxs) {
    fm.structBegin(); // SortingColumn
    fm.writeI32Field(1, (int32_t)i);                     // column_idx
    fm.writeBoolField(2, rg_cols[i].sorted_descending);   // descending
    fm.writeBoolField(3, rg_cols[i].sorted_nulls_first);  // nulls_first
    fm.structEnd();
  }
}

// Draken logical-descriptor side channel — FileMetaData.key_value_metadata.
//
// KEY:   "draken.logical." + the column's TOP-LEVEL name (the same name
//        FileStats::schema_columns reports, so a reader matches without
//        re-deriving a path). The prefix is stripped whole, so a name that
//        itself contains dots parses back unambiguously.
// VALUE: comma-separated `name=value` pairs drawn from the draken descriptor —
//        kind, unit, offset, precision, scale, dimension. Only non-default
//        fields are emitted; an absent field means 0, and a reader IGNORES a
//        name it does not know. That is what lets the remaining LogicalKind
//        ordinals be added later without a second format change. Today only
//        `kind` is ever written (IPV4 is the only kind wired — see
//        ColumnInput::draken_logical_kind), so the value is "kind=5".
//
// FILE-LEVEL, not ColumnChunk-level (parquet.thrift also offers field 8 on
// ColumnMetaData), ratified 2026-08-19. The descriptor is a property of the
// SCHEMA, not of a chunk: a per-row-group copy is written N times and can
// disagree with itself. Decisively, the reader skips row groups entirely on a
// `schema_only` parse (ReadParquetMetadata's read_metadata path) and skips
// ColumnMetaData key_value_metadata again when `include_statistics` is off — so
// a chunk-level annotation would be invisible to exactly the type-discovery
// read that needs it.
//
// Emitted only for columns that carry a descriptor, matching the
// optional-field-by-omission pattern used for sorting_columns and the bloom
// filter offsets.
//
// FileMetaData has ONE key_value_metadata list, so every file-level entry —
// these and the `rugo.ndv.<column>` counts (file_ndv.hpp, FileNdv) — is
// collected first and written once by write_file_kv; the field is omitted
// when there is nothing to say.
inline void append_draken_logical_kv(
    std::vector<std::pair<std::string, std::string>> &kv,
    const std::vector<ColumnInput> &schema_cols) {
  for (const ColumnInput &c : schema_cols)
    if (c.draken_logical_kind != 0)
      kv.emplace_back("draken.logical." + c.name,
                      "kind=" + std::to_string(c.draken_logical_kind));
}

// `file_ndv`: one `rugo.ndv` value per schema column ("" = not stated), from
// FileNdv::values() or carried over by the patch path; nullptr = none.
// `file_mcv`: the same for `rugo.mcv` (FileMcv::values(), file_mcv.hpp).
// The footer key that records a per-column-layout write: the writer's
// narrow_chunk_bytes, in decimal. Stamped whenever the layout was ON for the file
// (whether or not any column turned out narrow), absent otherwise, so compaction
// can tell a file written under the current threshold from one that was not
// without re-deriving the layout from chunk adjacency — which cannot tell "no
// column was narrow" from "the layout was off" and would rewrite the first
// forever (docs/PARQUET_WRITE_FOR_READ_SPEED.md §4.7.3).
inline constexpr const char *kNarrowChunkBytesKey = "rugo.narrow_chunk_bytes";

// The footer key that records which write profile the file was written under and the version of that
// profile's policy, e.g. "storage:1", so compaction can find files an older or lighter policy wrote.
// It states what was applied, not what it chose: a file where ALP never paid carries it all the same,
// or compaction would rewrite that file forever. Raise a version when that profile's policy changes
// enough to be worth rewriting files for. A patched file keeps it only when
// every chunk was copied (_parquet_patch.hpp); a file with appended row groups states none.
inline constexpr const char *kWriteProfileKey = "rugo.write_profile";
inline constexpr int kFastProfileVersion = 1;
inline constexpr int kStorageProfileVersion = 1;

inline std::string write_profile_value(int profile) {
  return profile == PROFILE_STORAGE ? "storage:" + std::to_string(kStorageProfileVersion)
                                    : "fast:" + std::to_string(kFastProfileVersion);
}

// The prefixes of the footer keys rugo writes itself. A caller's own entries
// (StreamingParquetWriter::set_key_value_metadata) may not use them.
inline bool is_rugo_owned_kv_key(const std::string &key) {
  return key.rfind("rugo.", 0) == 0 || key.rfind("draken.", 0) == 0;
}

// Does `c` get file-level `rugo.ndv` / `rugo.mcv` entries? A top-level scalar column, and a
// shredded VARIANT's typed leaf (ruled 2026-12-29), keyed by its Parquet column path. A
// leaf's path always ends in a structural name, so this cannot mistake a field called
// "typed_value". Not the `metadata` and `value` leaves: their bytes are encodings, not values.
inline bool has_file_value_stats(const ColumnInput &c) {
  return c.path.empty() || c.path.back() == "typed_value";
}

// `extra_kv`: the caller's own file-level entries, written after rugo's, verbatim.
// `write_profile`: the kWriteProfileKey value; empty = not stated.
inline void write_file_kv(TCompactWriter &fm,
                          const std::vector<ColumnInput> &schema_cols,
                          const std::vector<std::string> *file_ndv,
                          size_t narrow_chunk_bytes = 0,
                          const std::vector<std::string> *file_mcv = nullptr,
                          const std::vector<std::pair<std::string, std::string>> *extra_kv = nullptr,
                          const std::string &write_profile = "") {
  std::vector<std::pair<std::string, std::string>> kv;
  append_draken_logical_kv(kv, schema_cols);
  if (!write_profile.empty()) kv.emplace_back(kWriteProfileKey, write_profile);
  if (narrow_chunk_bytes > 0)
    kv.emplace_back(kNarrowChunkBytesKey, std::to_string(narrow_chunk_bytes));
  if (file_ndv != nullptr) {
    if (file_ndv->size() != schema_cols.size())
      throw std::logic_error("write_file_kv: file NDV values do not match the schema");
    for (size_t i = 0; i < schema_cols.size(); i++)
      if (!(*file_ndv)[i].empty() && has_file_value_stats(schema_cols[i]))
        kv.emplace_back(std::string(rugo_parquet::kFileNdvKeyPrefix) + schema_cols[i].name,
                        (*file_ndv)[i]);
  }
  if (file_mcv != nullptr) {
    if (file_mcv->size() != schema_cols.size())
      throw std::logic_error("write_file_kv: file MCV values do not match the schema");
    for (size_t i = 0; i < schema_cols.size(); i++)
      if (!(*file_mcv)[i].empty() && has_file_value_stats(schema_cols[i]))
        kv.emplace_back(std::string(rugo_parquet::kFileMcvKeyPrefix) + schema_cols[i].name,
                        (*file_mcv)[i]);
  }
  if (extra_kv != nullptr)
    kv.insert(kv.end(), extra_kv->begin(), extra_kv->end());
  if (kv.empty())
    return;
  fm.writeFieldHeader(CT_LIST, 5);
  fm.writeListHeader(CT_STRUCT, (uint32_t)kv.size());
  for (const auto &e : kv) {
    fm.structBegin(); // KeyValue
    fm.writeStringField(1, e.first);  // key
    fm.writeStringField(2, e.second); // value
    fm.structEnd();
  }
}

// Append the file's PageIndex tail to `out` and record each chunk's index
// locations in `rg_meta`. MUST be called after every row group's bytes and
// before write_parquet_footer.
//
// Layout: ALL ColumnIndex structs first, then ALL OffsetIndex structs — the
// spec's recommended order, and the one rugo's reader relies on when it fetches
// the whole index region of a file as a single range.
//
// A chunk gets both structs or neither: page_index_bound_kind declines a column
// whose bounds cannot be ordered soundly (arrays, FLBA decimals) and
// serialize_column_index declines a page that is neither all-NULL nor bounded,
// and an OffsetIndex alone would be tail bytes no reader here consumes.
//
// ⛔ A SINGLE-PAGE CHUNK GETS NO INDEX, whatever max_page_bytes says. The knob
// is a byte budget; whether a chunk actually splits depends on its width and the
// row group's row count, so `max_page_bytes > 0` does NOT imply more than one
// page — a 1 MiB budget over a 262 144-row row group leaves every 4-byte column
// in one page. A one-entry index restates the footer's own Statistics, and it is
// not merely wasted: the reader fetches the whole index region as ONE range and
// gates on its size against the bytes it could save, so degenerate entries push
// that gate toward declining and penalise the columns that DID split.
inline void write_page_index(std::vector<uint8_t> &out, int64_t base_offset,
                             std::vector<RGMeta> &rg_meta,
                             const std::vector<std::vector<ColumnInput>> &all_rg_cols) {
  std::vector<std::vector<std::vector<uint8_t>>> ci(rg_meta.size());
  for (size_t rg = 0; rg < rg_meta.size(); rg++) {
    RGMeta &meta = rg_meta[rg];
    ci[rg].resize(meta.pages.size());
    if (meta.row_count == 0) continue;
    for (size_t i = 0; i < meta.pages.size(); i++) {
      if (meta.pages[i].size() < 2) continue; // see the single-page rule above
      PageBoundKind kind;
      if (!page_index_bound_kind(all_rg_cols[rg][i], kind)) continue;
      ci[rg][i] = serialize_column_index(meta.pages[i], kind,
                                         all_rg_cols[rg][i].is_unsigned);
    }
  }

  for (size_t rg = 0; rg < rg_meta.size(); rg++) {
    RGMeta &meta = rg_meta[rg];
    for (size_t i = 0; i < ci[rg].size(); i++) {
      if (ci[rg][i].empty()) continue;
      meta.ci_offset[i] = base_offset + (int64_t)out.size();
      meta.ci_length[i] = (int32_t)ci[rg][i].size();
      out.insert(out.end(), ci[rg][i].begin(), ci[rg][i].end());
    }
  }
  for (size_t rg = 0; rg < rg_meta.size(); rg++) {
    RGMeta &meta = rg_meta[rg];
    for (size_t i = 0; i < ci[rg].size(); i++) {
      if (ci[rg][i].empty()) continue;
      std::vector<uint8_t> oi = serialize_offset_index(meta.pages[i]);
      meta.oi_offset[i] = base_offset + (int64_t)out.size();
      meta.oi_length[i] = (int32_t)oi.size();
      out.insert(out.end(), oi.begin(), oi.end());
    }
  }
}

// Append the FileMetaData footer + footer length + trailing PAR1 to `out`.
// `schema_cols` supplies the schema/column shape (types, names, array depth);
// `all_rg_cols[rg][i]` supplies each chunk's per-row-group shape (num_levels for
// arrays). Data pointers in these are never read here (see write_column_chunk),
// so a stripped copy with dangling/nulled data buffers is fine.
inline void write_parquet_footer(std::vector<uint8_t> &out,
                                 const std::vector<ColumnInput> &schema_cols,
                                 size_t total_rows,
                                 const std::vector<RGMeta> &rg_meta,
                                 const std::vector<std::vector<ColumnInput>> &all_rg_cols,
                                 const std::vector<std::string> *file_ndv = nullptr,
                                 size_t narrow_chunk_bytes = 0,
                                 const std::vector<std::string> *file_mcv = nullptr,
                                 const std::vector<std::pair<std::string, std::string>> *extra_kv = nullptr,
                                 const std::string &write_profile = "") {
  const char *MAGIC = "PAR1";
  TCompactWriter fm;
  fm.structBegin();
  fm.writeI32Field(1, 1); // version
  write_schema(fm, schema_cols); // field 2
  fm.writeI64Field(3, (int64_t)total_rows);

  fm.writeFieldHeader(CT_LIST, 4);
  fm.writeListHeader(CT_STRUCT, (uint32_t)rg_meta.size());
  for (size_t rg = 0; rg < rg_meta.size(); rg++) {
    const RGMeta &meta = rg_meta[rg];
    fm.structBegin(); // RowGroup
    fm.writeFieldHeader(CT_LIST, 1);
    fm.writeListHeader(CT_STRUCT, (uint32_t)schema_cols.size());
    for (size_t i = 0; i < schema_cols.size(); i++)
      write_column_chunk(fm, all_rg_cols[rg][i], meta.row_count, meta.data_offsets[i],
                         meta.dict_offsets[i], meta.sizes[i], meta.uncompressed[i],
                         meta.codecs[i], meta.statistics, meta.stats[i],
                         meta.bloom_offset[i],
                         meta.bloom_length[i], meta.oi_offset[i], meta.oi_length[i],
                         meta.ci_offset[i], meta.ci_length[i], meta.encoding_stats[i]);
    fm.writeI64Field(2, (int64_t)meta.total_byte_size); // total_byte_size
    fm.writeI64Field(3, (int64_t)meta.row_count);       // num_rows
    write_sorting_columns(fm, all_rg_cols[rg]);         // sorting_columns (field 4, optional)
    // file_offset (5) / total_compressed_size (6): the row group's FIRST byte
    // and the SUM of its chunks' bytes. Honest under the grouped layout too,
    // where a row group's chunks are not contiguous (write_block interleaves
    // them with the block's other row groups): the pair then brackets more
    // than the row group's own bytes, and a reader must locate chunks by their
    // own ColumnChunk offsets — which every reader tested does (design doc §2).
    int64_t rg_first = -1, rg_compressed = 0;
    for (size_t i = 0; i < schema_cols.size(); i++) {
      const int64_t start = meta.dict_offsets[i] >= 0 ? meta.dict_offsets[i]
                                                      : meta.data_offsets[i];
      if (rg_first < 0 || start < rg_first) rg_first = start;
      rg_compressed += (int64_t)meta.sizes[i];
    }
    fm.writeI64Field(5, rg_first);                      // file_offset
    fm.writeI64Field(6, rg_compressed);                 // total_compressed_size
    fm.structEnd();
  }
  write_file_kv(fm, schema_cols, file_ndv, narrow_chunk_bytes, file_mcv, extra_kv, write_profile); // key_value_metadata (field 5, optional)
  fm.writeStringField(6, RUGO_PARQUET_CREATED_BY); // created_by
  // column_orders (field 7): one TypeDefinedOrder per leaf column.
  fm.writeFieldHeader(CT_LIST, 7);
  fm.writeListHeader(CT_STRUCT, (uint32_t)schema_cols.size());
  for (size_t i = 0; i < schema_cols.size(); i++) {
    fm.structBegin();                  // ColumnOrder (union)
    fm.writeFieldHeader(CT_STRUCT, 1); // TYPE_ORDER
    fm.structBegin();                  // TypeDefinedOrder {}
    fm.structEnd();
    fm.structEnd();
  }
  fm.structEnd();

  out.insert(out.end(), fm.buf.begin(), fm.buf.end());
  put_u32_le(out, (uint32_t)fm.buf.size()); // footer length
  out.insert(out.end(), MAGIC, MAGIC + 4);
}

// Two outputs are made OF the statistics: the PageIndex (per-page min/max) and
// the whole-file bounds. A write that asks for either while statistics are off
// cannot be honoured, and silently writing neither would hide the conflict —
// refuse it. `where` names the caller in the message.
inline void require_statistics_for_outputs(bool statistics, bool want_index,
                                           bool want_bounds, const char *where) {
  if (statistics) return;
  if (want_index)
    throw std::invalid_argument(
        std::string(where) + ": statistics=False cannot write a page index (it is "
        "per-page min/max); pass page_index=False or max_page_bytes=0");
  if (want_bounds)
    throw std::invalid_argument(
        std::string(where) + ": statistics=False cannot return column bounds");
}

// ---- top-level file assembly ----
//
// Returns the complete parquet file as bytes. All columns must have the same
// row count (`num_rows`).
//
// Layout (docs/PARQUET_GROUPED_COLUMN_MAJOR_DESIGN.md): row groups of at most
// `max_rows_per_rg` rows, written in BLOCKS of `row_groups_per_block` row
// groups. Within a block every column's chunks are byte-adjacent, columns in
// schema order (write_block); every bloom filter goes in the tail after the
// last block (write_bloom_tail), then the page index, then the footer. The
// last block of a file may be partial. The row group stays the unit of
// decode, statistics and pruning; a reader infers the blocks from the chunk
// offsets, nothing in the footer names them.
//
//   max_rows_per_rg      0 = a single row group. N > 0 is rounded up to a
//                        multiple of 8 so validity bit-offsets stay byte-aligned.
//   row_groups_per_block G >= 1. 1 = row-major (each row group's chunks
//                        contiguous, as parquet is conventionally written) —
//                        still with tail blooms. The defaults (64k rows, 4 per
//                        block) are the measured values in the design doc §3.
//   narrow_chunk_bytes   0 (default) = every column in blocks of G. > 0 = a
//                        per-column block size: columns whose first-block mean
//                        encoded chunk is at or below this many bytes are placed
//                        as long runs instead (NarrowColumnRuns).
//   narrow_run_blocks    blocks per narrow run; 0 = no fixed length. Only read
//                        when narrow_chunk_bytes > 0.
//   narrow_held_budget   bytes of held narrow chunks before every run closes
//                        at the next block boundary; 0 = no budget (one run
//                        per file unless narrow_run_blocks says otherwise).
//
// out_stats, when given, receives whole-file per-column statistics (min/max/
// null_count over EVERY row group, computed over the full columns by the same
// compute_stats the chunks use, minus the sum) — so a bounds caller is not
// limited to single-row-group files. A pass over every column, one pool task
// per column: pass nullptr unless the result is read.
// The file's top-level field names: a plain column's own, a group's once (at
// the leaf that opens it). Names are unique over these, not over group leaves.
inline std::vector<std::string> top_level_names(const std::vector<ColumnInput> &cols) {
  std::vector<std::string> out;
  for (const ColumnInput &c : cols) {
    if (c.path.empty()) out.push_back(c.name);
    else if (!c.groups.empty() && c.groups.front().top) out.push_back(c.groups.front().name);
  }
  return out;
}

inline std::vector<uint8_t> WriteParquet(const std::vector<ColumnInput> &cols,
                                         size_t num_rows,
                                         int codec = CODEC_UNCOMPRESSED,
                                         int profile = PROFILE_FAST,
                                         std::vector<ColumnStats> *out_stats =
                                             nullptr,
                                         size_t max_rows_per_rg = 65536,
                                         size_t max_page_bytes = 0,
                                         bool page_index = true,
                                         size_t row_groups_per_block = 4,
                                         bool statistics = true,
                                         size_t narrow_chunk_bytes = 0,
                                         size_t narrow_run_blocks = 0,
                                         size_t narrow_held_budget = 0) {
  if (row_groups_per_block == 0)
    throw std::invalid_argument("WriteParquet: row_groups_per_block must be >= 1");
  const std::vector<std::string> top_names = top_level_names(cols);
  rugo::require_unique_column_names(
      "write_parquet: cannot write", top_names.size(),
      [&](size_t i) -> const std::string & { return top_names[i]; });
  NarrowColumnRuns runs;
  runs.chunk_bytes = narrow_chunk_bytes;
  runs.run_blocks = narrow_run_blocks;
  runs.held_budget = narrow_held_budget;
  // A PageIndex over one page per chunk would describe the granularity the
  // footer's own Statistics already carry, so it rides on page splitting being
  // on — see write_page_index.
  const bool want_index = page_index && max_page_bytes > 0;
  require_statistics_for_outputs(statistics, want_index, out_stats != nullptr,
                                 "WriteParquet");
  if (max_rows_per_rg > 0)
    require_array_row_offsets(cols, "WriteParquet");
  max_rows_per_rg = aligned_rows_per_row_group(max_rows_per_rg);

  size_t rg_size = (max_rows_per_rg > 0 && max_rows_per_rg < num_rows)
                       ? max_rows_per_rg
                       : num_rows;
  size_t n_rg = (num_rows == 0) ? 1 : (num_rows + rg_size - 1) / rg_size;

  // Per-row-group metadata and bloom filters, consumed by the tail and footer.
  std::vector<RGMeta> rg_meta(n_rg);
  std::vector<std::vector<std::vector<uint8_t>>> blooms(n_rg);
  // Per-row-group sliced ColumnInputs must stay alive until the footer is
  // written: for an array column, num_levels/num_elements/rep_levels/
  // def_levels are only correct for THIS row group's slice, not the global
  // `cols[i]` — the footer loop below must read from here, never from `cols`.
  std::vector<std::vector<ColumnInput>> all_rg_cols(n_rg);

  FileNdv ndv; // merged per row group below, stated in the footer
  FileMcv mcv; // likewise

  std::vector<uint8_t> file;
  file.reserve(1024);
  const char *MAGIC = "PAR1";
  file.insert(file.end(), MAGIC, MAGIC + 4);

  // One block of encoded row groups is held at a time — every chunk of the
  // block encoded at once (encode_row_groups) — and its chunk bytes are
  // released as the block is placed, so peak memory is the file so far plus
  // one block plus the file's bloom filters. The file's last block may be
  // partial.
  for (size_t block_first = 0; block_first < n_rg;
       block_first += row_groups_per_block) {
    const size_t block_end = std::min(n_rg, block_first + row_groups_per_block);
    std::vector<RowGroupJob> jobs;
    std::vector<AlpGateJob> gates;
    jobs.reserve(block_end - block_first);
    for (size_t rg = block_first; rg < block_end; rg++) {
      size_t rg_start = rg * rg_size;
      size_t rg_rows  = std::min(rg_size, num_rows - rg_start);
      all_rg_cols[rg] = slice_row_group_cols(cols, rg_start, rg_rows);
      gates.push_back(AlpGateJob{&all_rg_cols[rg], rg_rows});
      jobs.push_back(RowGroupJob{&all_rg_cols[rg], rg_rows});
    }
    gate_alp(gates, profile);
    std::vector<EncodedRowGroup> block =
        encode_row_groups(jobs, codec, profile, max_page_bytes, want_index, statistics);
    // base_offset == 0: `file` already starts at absolute 0 and includes the
    // leading PAR1, so file.size() is the absolute position.
    if (runs.enabled())
      runs.place_block(file, /*base_offset=*/0, block, block_first, rg_meta);
    else
      write_block(file, /*base_offset=*/0, block);
    for (size_t k = 0; k < block.size(); k++) {
      ndv.add(block[k]);
      mcv.add(block[k]);
      rg_meta[block_first + k] = std::move(block[k].meta);
      blooms[block_first + k]  = std::move(block[k].blooms);
    }
    if (runs.enabled() && runs.run_due())
      runs.place_runs(file, /*base_offset=*/0, rg_meta);
  }
  if (runs.enabled())
    runs.place_runs(file, /*base_offset=*/0, rg_meta); // the last (or only) run

  write_bloom_tail(file, /*base_offset=*/0, rg_meta, blooms);
  if (want_index)
    write_page_index(file, /*base_offset=*/0, rg_meta, all_rg_cols);
  const std::vector<std::string> ndv_values = ndv.values();
  const std::vector<std::string> mcv_values = mcv.values(ndv);
  write_parquet_footer(file, cols, num_rows, rg_meta, all_rg_cols, &ndv_values,
                       runs.chunk_bytes, &mcv_values, nullptr, write_profile_value(profile));

  if (out_stats) {
    // One pool task per column: each is an independent pass over its whole
    // column, and run serially on the caller's thread it measured as ~25% of that
    // thread's time in a 105-column write while every pool worker sat idle
    // (samply, 2026-10-20). No sum: nothing reads a whole-file sum, and it is an
    // extra __int128 accumulation per integer column.
    out_stats->assign(cols.size(), ColumnStats{});
    auto stat_one = [&](size_t i) {
      if (!cols[i].is_array)
        (*out_stats)[i] = compute_stats(cols[i], num_rows, /*with_sum=*/false);
    };
    if (cols.size() <= 1 || rugo_writer::pool_width() <= 1) {
      for (size_t i = 0; i < cols.size(); i++) stat_one(i);
    } else {
      BS::thread_pool<> &pool = rugo_writer::pool();
      std::vector<std::future<void>> futs;
      futs.reserve(cols.size());
      for (size_t i = 0; i < cols.size(); i++)
        futs.push_back(pool.submit_task([&stat_one, i]() { stat_one(i); }));
      // Every task reads `cols` and writes `out_stats`: wait for ALL of them
      // before either can go out of scope, then surface the first failure.
      for (std::future<void> &f : futs) f.wait();
      for (std::future<void> &f : futs) f.get();
    }
  }
  return file;
}

// ---- streaming file assembly ----
//
// StreamingParquetWriter writes a parquet file incrementally, one row group per
// add_row_group() call, keeping only the current BLOCK's encoded bytes, the
// file's bloom filters and the (small, bounded) footer metadata in memory. Each
// call encodes its batch as ONE row group at once; a block is written to the
// pending buffer as soon as `row_groups_per_block` row groups are held. The
// caller drains the buffer with take_pending() after each call (and once more
// after finish()) and forwards the bytes to its sink. Absolute offsets survive
// draining because `abs_offset_` tracks how many bytes have already been
// handed out.
//
// One add_row_group == one parquet row group: the caller controls row-group
// sizing by how much it passes (the sinks batch to the 64k-row default, see
// DataFileStream); the writer owns only the grouping of those row groups into
// column-major blocks.
//
// Memory: one block of encoded chunks, plus EVERY bloom filter of the file
// until finish() (they are written in the tail, after the last block — the
// ruled placement, see write_bloom_tail). Peak = one block + the file's blooms.
// With narrow_chunk_bytes > 0 (per-column block size, NarrowColumnRuns) add the
// held narrow chunks: bounded by narrow_held_budget (plus one block's narrow
// chunks) when that is set; otherwise narrow columns × row groups per run × up
// to 4 × the threshold. held_narrow_bytes / peak_held_narrow_bytes report it.
//
// Every batch must share the same column schema (names/types); the schema is
// captured from the first batch.
class StreamingParquetWriter {
 public:
  StreamingParquetWriter(int codec, int profile, size_t max_page_bytes,
                         bool page_index, size_t row_groups_per_block = 4,
                         bool statistics = true, size_t narrow_chunk_bytes = 0,
                         size_t narrow_run_blocks = 0, size_t narrow_held_budget = 0)
      : codec_(codec), profile_(profile), max_page_bytes_(max_page_bytes),
        want_index_(page_index && max_page_bytes > 0),
        statistics_(statistics),
        row_groups_per_block_(row_groups_per_block) {
    if (row_groups_per_block == 0)
      throw std::invalid_argument(
          "StreamingParquetWriter: row_groups_per_block must be >= 1");
    runs_.chunk_bytes = narrow_chunk_bytes;
    runs_.run_blocks = narrow_run_blocks;
    runs_.held_budget = narrow_held_budget;
    require_statistics_for_outputs(statistics, want_index_, /*want_bounds=*/false,
                                   "StreamingParquetWriter");
    const char *MAGIC = "PAR1";
    buf_.insert(buf_.end(), MAGIC, MAGIC + 4); // header (drained with block 1)
    block_.reserve(row_groups_per_block_);
  }

  // Append one row group built from `rg_cols` (the whole batch is one row
  // group). Data pointers in `rg_cols` need only stay valid for this call: the
  // row group is fully encoded before it returns.
  void add_row_group(const std::vector<ColumnInput> &rg_cols, size_t rg_rows) {
    if (!have_schema_) {
      const std::vector<std::string> top_names = top_level_names(rg_cols);
      rugo::require_unique_column_names(
          "write_parquet: cannot write", top_names.size(),
          [&](size_t i) -> const std::string & { return top_names[i]; });
      schema_cols_ = strip_data(rg_cols);
      have_schema_ = true;
    } else {
      require_same_schema(rg_cols);
    }
    std::vector<ColumnInput> cols = rg_cols;
    gate_alp({AlpGateJob{&cols, rg_rows}}, profile_);
    block_.push_back(encode_row_group(cols, rg_rows, codec_, profile_,
                                      max_page_bytes_, want_index_, statistics_));
    // Footer reads only shape fields (never data pointers) from these — store a
    // stripped copy so no per-batch data buffer is retained across row groups.
    all_rg_cols_.push_back(strip_data(cols));
    total_rows_ += rg_rows;
    if (block_.size() == row_groups_per_block_)
      flush_block();
  }

  // Move out the bytes serialised so far; advance the absolute offset. The
  // caller forwards the returned bytes to its sink. Safe to call after every
  // add_row_group (constant memory) or just once before finish().
  std::vector<uint8_t> take_pending() {
    std::vector<uint8_t> out = std::move(buf_);
    buf_.clear();
    abs_offset_ += (int64_t)out.size();
    return out;
  }

  // Emit the last (possibly partial) block, the bloom tail, the page index and
  // the footer, then return all remaining pending bytes. After this the writer
  // is complete.
  std::vector<uint8_t> finish() {
    if (!block_.empty())
      flush_block();
    if (runs_.enabled())
      runs_.place_runs(buf_, abs_offset_, rg_meta_); // the last (or only) run
    // abs_offset_ + buf_.size() is the absolute position whether or not the
    // caller has been draining as it goes.
    write_bloom_tail(buf_, abs_offset_, rg_meta_, blooms_);
    if (want_index_)
      write_page_index(buf_, abs_offset_, rg_meta_, all_rg_cols_);
    const std::vector<std::string> ndv_values = ndv_.values();
    const std::vector<std::string> mcv_values = mcv_.values(ndv_);
    write_parquet_footer(buf_, schema_cols_, (size_t)total_rows_, rg_meta_,
                         all_rg_cols_, &ndv_values, runs_.chunk_bytes, &mcv_values,
                         &extra_kv_, write_profile_value(profile_));
    return take_pending();
  }

  // The caller's own file-level key_value_metadata entries, written verbatim in the
  // footer after rugo's. A key under a prefix rugo writes itself, or given twice, is
  // refused: the footer would carry two meanings for one key.
  void set_key_value_metadata(const std::vector<std::pair<std::string, std::string>> &kv) {
    for (size_t i = 0; i < kv.size(); i++) {
      if (is_rugo_owned_kv_key(kv[i].first))
        throw std::invalid_argument("key_value_metadata: '" + kv[i].first +
                                    "' is under a prefix rugo writes itself (rugo., draken.)");
      for (size_t j = 0; j < i; j++)
        if (kv[j].first == kv[i].first)
          throw std::invalid_argument("key_value_metadata: '" + kv[i].first + "' is given twice");
    }
    extra_kv_ = kv;
  }

 private:
  std::vector<std::pair<std::string, std::string>> extra_kv_;

  void flush_block() {
    if (runs_.enabled())
      runs_.place_block(buf_, abs_offset_, block_, rg_meta_.size(), rg_meta_);
    else
      write_block(buf_, abs_offset_, block_);
    for (EncodedRowGroup &erg : block_) {
      ndv_.add(erg);
      mcv_.add(erg);
      rg_meta_.push_back(std::move(erg.meta));
      blooms_.push_back(std::move(erg.blooms));
    }
    block_.clear();
    if (runs_.enabled() && runs_.run_due())
      runs_.place_runs(buf_, abs_offset_, rg_meta_);
  }

 public:
  // Bytes of narrow chunks held back for the current run (0 when the
  // per-column layout is off) — the writer's extra memory, exactly.
  size_t held_narrow_bytes() const { return runs_.held_bytes; }
  // The most narrow-chunk bytes held at once so far, and how many columns were
  // demoted to wide / how many times the budget closed the runs early.
  size_t peak_held_narrow_bytes() const { return runs_.peak_held_bytes; }
  size_t narrow_demoted_columns() const { return runs_.demoted; }
  size_t narrow_budget_closes() const { return runs_.budget_closes; }

 private:

  // Copy ColumnInput vector with all data/level/offset pointers nulled — keeps
  // only the shape/schema (name is a self-owning std::string). Used for the
  // footer-side copies so nothing dangles into freed per-batch buffers.
  static std::vector<ColumnInput> strip_data(const std::vector<ColumnInput> &in) {
    std::vector<ColumnInput> out = in;
    for (ColumnInput &c : out) {
      c.validity = nullptr;
      c.i32 = nullptr; c.i64 = nullptr; c.f32 = nullptr; c.f64 = nullptr;
      c.boolean = nullptr; c.strs = nullptr; c.dec_raw = nullptr;
      c.codes = nullptr;
      c.rep_levels = nullptr; c.def_levels = nullptr;
      c.row_level_offsets = nullptr; c.row_element_offsets = nullptr;
      c.levels = nullptr;
    }
    return out;
  }

  // The footer schema is the FIRST row group's, so a later row group whose
  // columns differ would be written under the wrong names/types — refuse it.
  void require_same_schema(const std::vector<ColumnInput> &rg_cols) const {
    const std::string at = "write_parquet: cannot write row group " +
                           std::to_string(all_rg_cols_.size());
    if (rg_cols.size() != schema_cols_.size())
      throw std::invalid_argument(at + ": it has " + std::to_string(rg_cols.size()) +
                                  " columns, the first row group has " +
                                  std::to_string(schema_cols_.size()));
    for (size_t i = 0; i < rg_cols.size(); ++i) {
      const ColumnInput &a = schema_cols_[i], &b = rg_cols[i];
      if (a.name != b.name)
        throw std::invalid_argument(at + ": column " + std::to_string(i) + " is '" + b.name +
                                    "', the first row group has '" + a.name + "'");
      const bool same_type =
          a.type == b.type && a.is_utf8 == b.is_utf8 && a.logical == b.logical &&
          a.dec_width == b.dec_width && a.dec_scale == b.dec_scale &&
          a.dec_precision == b.dec_precision && a.ts_unit == b.ts_unit &&
          a.ts_utc == b.ts_utc && a.draken_logical_kind == b.draken_logical_kind &&
          a.is_unsigned == b.is_unsigned && a.int_bit_width == b.int_bit_width &&
          a.is_array == b.is_array && a.array_depth == b.array_depth &&
          a.elem_type == b.elem_type && a.elem_is_utf8 == b.elem_is_utf8 &&
          a.path == b.path && a.max_def == b.max_def && a.leaf_required == b.leaf_required &&
          a.vector_dim == b.vector_dim && a.vector_as_list == b.vector_as_list;
      if (!same_type)
        throw std::invalid_argument(at + ": column '" + b.name +
                                    "' has a different type from the first row group's");
    }
  }

  int codec_;
  int profile_;
  size_t max_page_bytes_;
  bool want_index_;
  bool statistics_;
  size_t row_groups_per_block_;
  NarrowColumnRuns runs_;              // per-column block size; off by default
  bool have_schema_ = false;
  int64_t abs_offset_ = 0;             // bytes already drained via take_pending
  int64_t total_rows_ = 0;
  std::vector<uint8_t> buf_;           // pending (undrained) bytes
  std::vector<ColumnInput> schema_cols_;
  std::vector<EncodedRowGroup> block_; // encoded, not yet placed
  std::vector<RGMeta> rg_meta_;
  FileNdv ndv_;                        // one sketch per column, until finish()
  FileMcv mcv_;                        // heaviest hashes per column, until finish()
  std::vector<std::vector<std::vector<uint8_t>>> blooms_;   // [rg][col], until finish()
  std::vector<std::vector<ColumnInput>> all_rg_cols_;
};

} // namespace rugo_pq_write
