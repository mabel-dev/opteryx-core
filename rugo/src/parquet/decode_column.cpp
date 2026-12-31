// decode_column.cpp
// Core column-level decoding:
//   DecodeColumnFromChunk  -- decodes a single column from a raw memory region
//                             (static; called only by DecodeColumnFromMemory)
//   DecodeColumnFromMemory -- public API: locates the column chunk inside a full
//                             file buffer and delegates to DecodeColumnFromChunk

#include "decode.hpp"
#include "page_search.hpp"
#include "decode_primitives.hpp"
#include "vector_fp16_levels.hpp"
#include "decode_encodings.hpp"
#include "decode_page.hpp"
#include "compression.hpp"
#include "metadata.hpp"
#include "telemetry.hpp"
#include "simd_gather.hpp"
#include "string_intern_table.hpp"
#include "simd_validity_bitmap.hpp"
#include "type_widening.hpp"
#include "thread_pool.hpp"
#include "core/chunk_cache.h"   // C7 cross-query decompressed chunk cache (draken_native)
#include "_thrift_writer.hpp"    // C7 chunk image: page headers re-emitted uncompressed
#include <atomic>
#include <chrono>
#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <stdexcept>
#include <string>
#include <unordered_map>

namespace {

// Number of set bytes in a 0/1 byte mask: eight bytes a popcount, no
// data-dependent branch. The page search sums one per searched page.
inline int32_t count_set_bytes(const uint8_t* m, size_t n) {
  size_t c = 0, i = 0;
  for (; i + 8 <= n; i += 8) {
    uint64_t w;
    std::memcpy(&w, m + i, 8);
    c += static_cast<size_t>(__builtin_popcountll(w));
  }
  for (; i < n; ++i) c += m[i];
  return static_cast<int32_t>(c);
}

inline uint8_t CodeWidthForDictSize(size_t dict_size) {
  if (dict_size <= 256) return 1;
  if (dict_size <= 65536) return 2;
  return 4;
}

// Read a big-endian, two's-complement signed integer of `width` bytes
// (1..8) into int64_t. Used to widen FIXED_LEN_BYTE_ARRAY DECIMAL values
// to int64. The first byte is sign-extended.
inline int64_t ReadBESignExt(const uint8_t* p, int width) {
  int64_t v = static_cast<int64_t>(static_cast<int8_t>(p[0]));
  for (int i = 1; i < width; ++i) {
    v = (v << 8) | static_cast<int64_t>(p[i]);
  }
  return v;
}

// Big-endian two's-complement signed integer of `width` bytes (9..16) into
// __int128. The first byte is sign-extended. Used to widen FIXED_LEN_BYTE_ARRAY
// DECIMAL values with precision > 18 into the int128-backed DECIMAL128 tier.
// UUID (FLBA(16) + UUID logical type): the 16 bytes verbatim — network order is the
// storage order (docs/UUID_TYPE_DESIGN.md), so there is nothing to convert.
inline __int128 ReadRaw16(const uint8_t* p) {
  __int128 v;
  std::memcpy(&v, p, 16);
  return v;
}

// INTERVAL (FLBA(12)): three little-endian uint32 (months, days, millis) into the
// DRAKEN_INTERVAL slot [int64 months][int64 us]. The fields are unsigned per the
// parquet spec, so they are zero-extended. False when days + millis exceed int64
// microseconds (more than ~106.7 million days), which the slot cannot hold.
inline bool ReadParquetInterval(const uint8_t* p, __int128* out) {
  int64_t slot[2];
  slot[0] = static_cast<int64_t>(static_cast<uint32_t>(ReadLE32(p)));
  if (__builtin_mul_overflow(static_cast<int64_t>(static_cast<uint32_t>(ReadLE32(p + 4))),
                             86400000000LL, &slot[1]) ||
      __builtin_add_overflow(slot[1],
                             static_cast<int64_t>(static_cast<uint32_t>(ReadLE32(p + 8))) * 1000LL,
                             &slot[1]))
    return false;
  std::memcpy(out, slot, 16);
  return true;
}

inline __int128 ReadBESignExt128(const uint8_t* p, int width) {
  __int128 v = static_cast<__int128>(static_cast<int8_t>(p[0]));
  for (int i = 1; i < width; ++i) {
    v = (v << 8) | static_cast<__int128>(p[i]);
  }
  return v;
}

inline void WritePackedCode(uint8_t* codes_array, size_t row_index,
                            int32_t code, uint8_t code_width) {
  switch (code_width) {
    case 1:
      codes_array[row_index] = (uint8_t)code;
      break;
    case 2:
      *(uint16_t*)(codes_array + row_index * 2) = (uint16_t)code;
      break;
    case 4:
      *(uint32_t*)(codes_array + row_index * 4) = (uint32_t)code;
      break;
  }
}

// Inverse of WritePackedCode. Returns -1 on an invalid code_width so the
// caller's bounds check (code < 0) fails loud instead of reading garbage.
inline int32_t ReadPackedCode(const uint8_t* codes_array, size_t row_index,
                              uint8_t code_width) {
  switch (code_width) {
    case 1:
      return (int32_t)codes_array[row_index];
    case 2:
      return (int32_t)*(const uint16_t*)(codes_array + row_index * 2);
    case 4:
      return (int32_t)*(const uint32_t*)(codes_array + row_index * 4);
  }
  return -1;
}

inline int32_t InternByteArrayToDictionary(
    const char* value_ptr,
    int32_t value_len,
    StringInternTable& table,
    draken::AppendBuffer<uint8_t>& arena,
    draken::AppendBuffer<uint32_t>& offsets,
    draken::AppendBuffer<int32_t>& lens) {
  if (table.slots.empty()) table.resize_to(64);
  // Grow at 75% load factor.
  if ((table.used + 1) * 4 > (table.mask + 1) * 3) {
    table.resize_to((table.mask + 1) * 2);
  }
  const uint64_t h = table.hash_bytes(value_ptr, (size_t)value_len);
  size_t b = h & table.mask;
  while (true) {
    auto& s = table.slots[b];
    if (s.len < 0) {
      // Empty: append to arena, register slot.
      const uint32_t off = static_cast<uint32_t>(arena.size());
      arena.append(
                   reinterpret_cast<const uint8_t*>(value_ptr),
                   static_cast<size_t>(value_len));
      const int32_t code = static_cast<int32_t>(lens.size());
      offsets.push_back(off);
      lens.push_back(value_len);
      s.hash = h;
      s.arena_off = off;
      s.len = value_len;
      s.code = code;
      ++table.used;
      return code;
    }
    if (s.hash == h && s.len == value_len &&
        std::memcmp(arena.data() + s.arena_off, value_ptr, (size_t)value_len) == 0) {
      return s.code;
    }
    b = (b + 1) & table.mask;
  }
}

inline void SeedDictionaryMapFromArena(
    StringInternTable& table,
    const draken::AppendBuffer<uint8_t>& arena,
    const draken::AppendBuffer<uint32_t>& offsets,
    const draken::AppendBuffer<int32_t>& lens) {
  if (lens.empty()) return;
  size_t cap = 64;
  while (cap < lens.size() * 2) cap *= 2;
  table.resize_to(cap);
  for (size_t i = 0; i < lens.size(); ++i) {
    const char* ptr = reinterpret_cast<const char*>(arena.data() + offsets[i]);
    const int32_t l = lens[i];
    const uint64_t h = table.hash_bytes(ptr, (size_t)l);
    size_t b = h & table.mask;
    while (table.slots[b].len >= 0) b = (b + 1) & table.mask;
    table.slots[b] = {h, offsets[i], l, static_cast<int32_t>(i)};
    ++table.used;
  }
}

// ─── Mixed dict+PLAIN chunk: dict→dense prefix materialisation ───────────────
// A PLAIN/DELTA data page inside a dict-mode numeric chunk is the writer's
// high-cardinality verdict: its dictionary hit the size cap and spilled.
// Honour it rather than fighting it at read time — materialise the rows
// decoded so far (dict codes) into the type's dense values vector, drop the
// dictionary, and decode this and every later page dense. We never intern a
// PLAIN page into a dictionary on read (same rule as the byte_array
// transition in the page loop). The old per-value hash-intern path was the
// dominant scan cost on high-NDV columns (one probe/insert per PLAIN value)
// and could silently truncate codes once interning grew the dictionary past
// the packed code_width frozen at dict-page decode.

// Selective decode: compact the values appended for one page (v[from..end)) to
// those whose `sel` byte is set, in place. sel is indexed from the page's first
// PRESENT value, which is v[from].
template <typename T>
inline void compact_page_tail(draken::AppendBuffer<T>& v, size_t from, const uint8_t* sel) {
  const size_t n = v.size() - from;
  if (n == 0) return;
  T* p = v.data() + from;
  size_t w = 0;
  for (size_t i = 0; i < n; ++i) {
    p[w] = p[i];
    w += sel[i];
  }
  v.resize_uninit(from + w);   // shrink only
}

inline void GatherDictValues(const draken::AppendBuffer<int32_t>& dict,
                             const int32_t* codes, size_t n,
                             draken::AppendBuffer<int32_t>& out) {
  parquet_simd::gather_int32(dict.data(), codes, n, out);
}
inline void GatherDictValues(const draken::AppendBuffer<int64_t>& dict,
                             const int32_t* codes, size_t n,
                             draken::AppendBuffer<int64_t>& out) {
  parquet_simd::gather_int64(dict.data(), codes, n, out);
}
inline void GatherDictValues(const draken::AppendBuffer<float>& dict,
                             const int32_t* codes, size_t n,
                             draken::AppendBuffer<float>& out) {
  parquet_simd::gather_float32(dict.data(), codes, n, out);
}
inline void GatherDictValues(const draken::AppendBuffer<double>& dict,
                             const int32_t* codes, size_t n,
                             draken::AppendBuffer<double>& out) {
  parquet_simd::gather_float64(dict.data(), codes, n, out);
}
inline void GatherDictValues(const draken::AppendBuffer<__int128>& dict,
                             const int32_t* codes, size_t n,
                             draken::AppendBuffer<__int128>& out) {
  const size_t old_sz = out.size();
  out.resize_uninit(old_sz + n);
  __int128* dst = out.data() + old_sz;
  for (size_t i = 0; i < n; ++i) dst[i] = dict[codes[i]];
}

// Materialise the dict-coded prefix of a mixed dict+PLAIN numeric chunk into
// the type's dense values vector, then drop the dictionary state. Covers the
// three code-container variants:
//   - dict_codes_array non-empty: nullable, unmasked — positional packed
//     codes with zero doubling as the null placeholder.
//   - dict_indices non-empty: non-nullable (positional) or nullable+masked
//     (compact present-only) — both orders coincide with the value stream.
//   - both empty: the first data page is PLAIN — nothing to materialise.
// Output is the compact present-only dense form, exactly what the PLAIN
// dense decode appends; validity is rebuilt from def levels in the epilogue.
// Returns false (fail loud) on any out-of-range code.
template <typename T>
inline bool MaterializeDictPrefixToDense(
    draken::AppendBuffer<T>& dict_values,
    draken::AppendBuffer<T>& dense_values,
    draken::AppendBuffer<int32_t>& dict_indices,
    draken::AppendBuffer<uint8_t>& dict_codes_array,
    uint8_t code_width,
    const draken::AppendBuffer<int32_t>& all_def_levels,
    int32_t rows_so_far,
    int32_t max_def,
    int32_t total_needed) {
  const int32_t dict_sz = static_cast<int32_t>(dict_values.size());
  // The pre-loop reserve targeted the dict containers for this column; the
  // dense DELTA paths rely on "resize never reallocates", so restore that
  // invariant for the dense vector taking over.
  dense_values.reserve(static_cast<size_t>(total_needed));
  if (!dict_codes_array.empty()) {
    // Walk the def levels for the rows decoded so far. The CURRENT page's
    // def levels are already appended to all_def_levels, but its codes are
    // not in dict_codes_array — the bound is rows_so_far, never
    // all_def_levels.size(). Null rows are skipped, so their zero
    // placeholder is never misread as a code.
    if (static_cast<size_t>(rows_so_far) > all_def_levels.size()) return false;
    const uint8_t* codes = dict_codes_array.data();
    for (int32_t i = 0; i < rows_so_far; ++i) {
      if (all_def_levels[i] != max_def) continue;
      const int32_t code =
          ReadPackedCode(codes, static_cast<size_t>(i), code_width);
      if (code < 0 || code >= dict_sz) return false;
      dense_values.push_back(dict_values[code]);
    }
    dict_codes_array.clear();
  } else if (!dict_indices.empty()) {
    // Validate all codes up front (min/max scan), then SIMD gather — the
    // AVX2 gather has no per-lane bounds checks.
    int32_t lo = dict_indices[0], hi = dict_indices[0];
    for (size_t i = 1; i < dict_indices.size(); ++i) {
      const int32_t v = dict_indices[i];
      if (v < lo) lo = v;
      if (v > hi) hi = v;
    }
    if (lo < 0 || hi >= dict_sz) return false;
    GatherDictValues(dict_values, dict_indices.data(), dict_indices.size(),
                     dense_values);
    dict_indices.clear();
  }
  dict_values.clear();
  return true;
}

// ─────────────────────────────────────────────────────────────────────────
// Tier 3A: Page-parallel decode structures
// ─────────────────────────────────────────────────────────────────────────

// PageTask captures metadata for a single data page, used for parallel decoding.
// During pre-scan phase, we collect these without decoding.
// Then in parallel phase, each task decodes its own page independently.
struct PageTask {
  const uint8_t* compressed_data;  // The page's values region (past any V2 levels)
  size_t         compressed_size;  // Bytes of the values region
  uint32_t       uncompressed_size;  // Values region once decompressed
  bool           values_compressed;  // Values region is compressed with the chunk codec
  int32_t        num_values;       // page_header.num_values
  int32_t        encoding;         // page_header.encoding
  int32_t        out_offset;       // Where this page's values start in output vectors
};

// ─────────────────────────────────────────────────────────────────────────
// Per-page checks shared by the sequential page walk and the parallel (Tier 3)
// page walk. Both walks must give the same answer for the same page — a page
// one refuses, the other refuses with the same reason — so these rules live
// here once instead of being restated (and drifting) in each walk.
// ─────────────────────────────────────────────────────────────────────────

// Where a data page's encoded values sit inside its payload. V1: the whole
// payload, compressed iff the chunk has a codec (any levels are inside the
// compressed payload). V2: after the uncompressed repetition + definition
// level regions, compressed iff the chunk has a codec AND is_compressed.
struct PageValuesRegion {
  size_t levels_len = 0;    // V2 level bytes preceding the values (0 for V1)
  bool   compressed = false;
};

// Empty on success, else the reason the page's layout is unusable.
std::string ResolvePageValuesRegion(const PageHeader& h, int32_t codec,
                                    size_t compressed_size, PageValuesRegion& out) {
  if (!h.is_v2) {
    out.levels_len = 0;
    out.compressed = (codec != 0);
    return std::string();
  }
  const int32_t rep_len = h.repetition_levels_byte_length;
  const int32_t def_len = h.definition_levels_byte_length;
  if (rep_len < 0 || def_len < 0) {
    return "parquet DATA_PAGE_V2: negative level byte length";
  }
  const size_t levels_len = (size_t)rep_len + (size_t)def_len;
  if (levels_len > compressed_size) {
    return "parquet DATA_PAGE_V2: level bytes exceed compressed page size";
  }
  out.levels_len = levels_len;
  out.compressed = (codec != 0 && h.is_compressed);
  return std::string();
}

// Value encodings no walk can decode for this column's physical type, refused
// by name (ValueEncodingRefusal, decode_page.hpp). Empty when admitted.
std::string PageValueEncodingError(int32_t encoding, const std::string& physical_type,
                                   const std::string& col_name) {
  const char* reason = ValueEncodingRefusal(encoding, physical_type);
  if (reason == nullptr) return std::string();
  return "unsupported page encoding " + std::to_string(encoding) + " (" +
         EncodingToString(encoding) + ") for " + physical_type + " column '" + col_name +
         "': " + reason;
}

// A fixed-width page read value-by-value (anything but DELTA_BINARY_PACKED)
// must hold every value it declares.
std::string FixedWidthPageTooShort(int32_t values, size_t bytes, size_t width) {
  return "page holds " + std::to_string(bytes) + " value bytes, too few for " +
         std::to_string(values) + " values of " + std::to_string(width) + " bytes";
}

// Level encodings a V1 page may use: RLE (3) and the deprecated BIT_PACKED (4).
// Asked only for a level the column has. Empty when admitted.
std::string PageLevelEncodingError(int32_t encoding, const char* level,
                                   const std::string& col_name) {
  if (encoding == 3 || encoding == 4) return std::string();
  return std::string("unsupported ") + level + " level encoding " +
         std::to_string(encoding) + " (" + EncodingToString(encoding) +
         ") for column '" + col_name + "': levels are RLE or BIT_PACKED";
}

std::string BitPackedLevelsTooShort(int32_t values, size_t bytes, const char* level) {
  return "page holds " + std::to_string(bytes) + " bytes, too few for " +
         std::to_string(values) + " BIT_PACKED " + level + " levels";
}

// Every decode failure states a reason: a bare `return` reaches the user as "no
// reason recorded". Cold and out of line, so the per-value checks stay cheap.
[[gnu::cold, gnu::noinline]] void FailDecode(DecodedColumn& result, const char* reason) {
  if (result.error_message.empty()) result.error_message = reason;
}

// Step over a PLAIN byte_array value's 4-byte length to its payload. False when
// the length or the payload does not fit the page.
inline bool NextPlainStringLength(const uint8_t*& p, const uint8_t* end, int32_t& length) {
  if (p + 4 > end) [[unlikely]] return false;
  length = ReadLE32(p);
  p += 4;
  // Unsigned: a negative length is larger than any page (page sizes are int32).
  return static_cast<uint32_t>(length) <= static_cast<size_t>(end - p);
}
constexpr const char* kPlainStringOverrun = "PLAIN string runs past the end of its page";

std::string DeltaPageTooShort(int32_t decoded, int32_t values) {
  return "DELTA_BINARY_PACKED page decoded " + std::to_string(decoded) + " of " +
         std::to_string(values) + " values";
}

}  // namespace

// ---------------------------------------------------------------------------
// Pre-Scan Helper (Tier 3A)
// ---------------------------------------------------------------------------
// A page's value count sizes buffers before its bytes are decoded, so it must fit in
// what the column chunk has left. Shared by both page walks.
static void CheckPageValueCount(int32_t page_values, int32_t collected, int32_t needed) {
  if (page_values > needed - collected)
    throw std::runtime_error(
        "a data page declares " + std::to_string(page_values) + " values but the column chunk has " +
        std::to_string(needed - collected) + " left (the file is corrupt)");
}

// Walk through all pages and collect metadata without decoding, stopping like the
// sequential walk once the chunk's `needed` values are found.
// Returns total number of values across all data pages. Applies the shared
// per-page checks (values region, value encoding) up front and throws with the
// same reason the sequential walk would report.

int32_t PreScanPages(
    const uint8_t* cursor,
    const uint8_t* chunk_limit,
    int32_t codec,
    const std::string& physical_type,
    const std::string& col_name,
    int32_t needed,
    std::vector<PageTask>& pages_out)
{
  int32_t total_values = 0;

  while (cursor < chunk_limit && total_values < needed) {
    // Parse page header
    TInput header_in{cursor, chunk_limit};
    PageHeader page_header = ParsePageHeader(header_in);
    size_t header_size = (size_t)(header_in.p - cursor);

    // Skip dictionary pages (already loaded)
    if (page_header.page_type == 2) {
      cursor += header_size + (size_t)page_header.compressed_page_size;
      continue;
    }

    // Fail loud on unsupported page types. rugo decodes DATA_PAGE v1 (type 0),
    // DATA_PAGE_V2 (type 3) and DICTIONARY_PAGE (type 2). INDEX_PAGE (type 1) is
    // not supported — silently breaking here would drop the page's rows and
    // report a short/empty column (a silent-degrade); throw instead so the
    // reason surfaces to the caller (§ fail fast, fail clean).
    //
    if (page_header.page_type != 0 && page_header.page_type != 3) {
      throw std::runtime_error(
          "unsupported parquet page type " +
          std::to_string(page_header.page_type) +
          " (only DATA_PAGE v1/v2 and DICTIONARY_PAGE are supported)");
    }

    int32_t page_values = page_header.num_values;
    if (page_values <= 0) break;
    CheckPageValueCount(page_values, total_values, needed);

    // Locate compressed payload
    const uint8_t* compressed_data = cursor + header_size;
    size_t compressed_size = (size_t)page_header.compressed_page_size;
    size_t avail = (size_t)(chunk_limit - compressed_data);
    if (compressed_size > avail) compressed_size = avail;

    PageValuesRegion region;
    std::string page_error =
        ResolvePageValuesRegion(page_header, codec, compressed_size, region);
    if (page_error.empty()) page_error = PageValueEncodingError(page_header.encoding, physical_type, col_name);
    if (!page_error.empty()) throw std::runtime_error(page_error);
    const int64_t values_usize =
        (int64_t)page_header.uncompressed_page_size - (int64_t)region.levels_len;
    if (region.compressed && values_usize < 0) {
      throw std::runtime_error(
          "parquet DATA_PAGE_V2: level bytes exceed uncompressed page size");
    }

    // Record this page's metadata for later parallel decoding
    PageTask task;
    task.compressed_data = compressed_data + region.levels_len;
    task.compressed_size = compressed_size - region.levels_len;
    task.uncompressed_size = region.compressed ? (uint32_t)values_usize
                                               : (uint32_t)task.compressed_size;
    task.values_compressed = region.compressed;
    task.num_values = page_values;
    task.encoding = page_header.encoding;
    task.out_offset = total_values;
    pages_out.push_back(task);

    total_values += page_values;
    cursor = compressed_data + compressed_size;
  }

  return total_values;
}

// ---------------------------------------------------------------------------
// ChunkPageSource — this call's FILL side of the cross-query chunk cache (C7).
// ---------------------------------------------------------------------------
// A HIT never reaches here: DecodeColumnFromChunk decodes the cached chunk IMAGE
// instead (DecodeFromChunkImage), and the bytes in `data` are not read at all —
// which is what lets the IO planner skip the GET for a pinned chunk.
// FILL (miss + admit): each page is decompressed straight into one buffer sized
// by the chunk's total_uncompressed_size; commit() then lays the chunk out as an
// UNCOMPRESSED column chunk — every page header rewritten (compressed size =
// body size, crc dropped, V2 is_compressed = false) followed by its decompressed
// body (V2: the raw level bytes, then the values) — and inserts that image,
// indexed by each page header's offset in `data`. Only when a header walk proves
// every compressed page has its slot (partial chunks are not cached — any skipped
// page, early exit or error leaves a gap and the fill is dropped).
// A REMOTE UNCOMPRESSED chunk fetched whole is already such an image: after a
// successful decode commit() copies its bytes verbatim (no slots, no rewrite).
// Otherwise (no request, local uncompressed column, cache off): the scratch
// path, exactly as before.
namespace {
// Modelled cost of re-fetching a remote chunk (ChunkPageSource): a rough form,
// not a measurement — 30 ms per GET plus 60 MB/s.
constexpr int64_t kRemoteFetchFixedNs = 30000000;
constexpr int64_t kRemoteFetchBytesPerSec = 60000000;

// Copy one Thrift-compact field VALUE (everything after its header) verbatim.
inline void CopyFieldValue(TInput& in, uint8_t type, rugo_pq_write::TCompactWriter& w,
                           int16_t id) {
  if (type == 1 || type == 2) { w.writeBoolField(id, type == 1); return; }
  w.writeFieldHeader(type, id);
  const uint8_t* v = in.p;
  SkipField(in, type);
  w.writeBytes(v, static_cast<size_t>(in.p - v));
}

// Re-emit the PageHeader at `p` for the uncompressed image: field 3
// (compressed_page_size) := body_len, field 4 (crc, of the compressed bytes)
// dropped, and in data_page_header_v2 (field 8) field 7 (is_compressed) := false.
// Every other field is copied verbatim. Returns the original header's length.
size_t RewriteHeaderUncompressed(const uint8_t* p, const uint8_t* end, int32_t body_len,
                                 rugo_pq_write::TCompactWriter& w) {
  TInput in{p, end};
  int16_t last = 0;
  w.last_field_id = 0;   // one writer carries every page's header: each starts afresh
  while (true) {
    const FieldHeader fh = ReadFieldHeader(in, last);
    if (fh.type == 0) break;
    if (fh.id == 3) { SkipField(in, fh.type); w.writeI32Field(3, body_len); continue; }
    if (fh.id == 4) { SkipField(in, fh.type); continue; }
    if (fh.id == 8 && fh.type == 12) {
      w.writeFieldHeader(12, 8);
      w.structBegin();
      int16_t ilast = 0;
      bool wrote7 = false;
      while (true) {
        const FieldHeader ih = ReadFieldHeader(in, ilast);
        if (ih.type == 0) break;
        if (ih.id == 7) { w.writeBoolField(7, false); wrote7 = true; continue; }
        if (ih.id > 7 && !wrote7) { w.writeBoolField(7, false); wrote7 = true; }
        CopyFieldValue(in, ih.type, w, ih.id);
      }
      if (!wrote7) w.writeBoolField(7, false);
      w.structEnd();
      continue;
    }
    CopyFieldValue(in, fh.type, w, fh.id);
  }
  w.writeByte(rugo_pq_write::CT_STOP);
  return static_cast<size_t>(in.p - p);
}

// Index key of the image's entry positions (ImageDict::starts), behind its last page.
constexpr int64_t kDictStartsKey = -1;

// The positions of a PLAIN byte_array dictionary page's `n` entries, as ImageDict::starts.
// Empty when the page does not hold exactly n entries (the decode reports that).
std::vector<uint32_t> DictStarts(const uint8_t* page, size_t len, int32_t n) {
  std::vector<uint32_t> starts;
  if (n <= 0) return starts;
  starts.reserve(static_cast<size_t>(n) + 1);
  size_t at = 0;
  for (int32_t i = 0; i < n; ++i) {
    if (len - at < 4) return {};
    const int32_t l = ReadLE32(page + at);
    at += 4;
    if (l < 0 || static_cast<size_t>(l) > len - at) return {};
    starts.push_back(static_cast<uint32_t>(at));
    at += static_cast<size_t>(l);
  }
  starts.push_back(static_cast<uint32_t>(at + 4));
  return starts;
}

class ChunkPageSource {
 public:
  // `skips_pages`: the decode follows a page jump plan, so it skips pages by
  // design — never fill. `predicated`: a dictionary skip / page search / row mask
  // may stop early or pass pages by; fill, but remember a chunk that came out
  // incomplete. `fill_ok`: the cache's answer to this decode's miss. `swap_from`:
  // the COMPRESSED entry this decode reads (`data` is its bytes) — a complete
  // decode builds its image and swaps it in (§30) instead of inserting.
  ChunkPageSource(const ChunkCacheRequest* req, const ColumnStats* col,
                  const uint8_t* data, size_t size, bool skips_pages, bool predicated,
                  bool fill_ok, const DrakenChunkEntry* swap_from)
      : req_(req), data_(data), predicated_(predicated && swap_from == nullptr),
        swap_from_(swap_from), byte_array_(col->physical_type == "byte_array") {
    if (req == nullptr || !req->admit || (swap_from == nullptr && !fill_ok)) return;
    if (swap_from == nullptr && req->remote && col->codec != 0) {
      // A remote COMPRESSED chunk's miss fills its bytes as fetched (§30): one
      // copy, no image, whatever this decode goes on to skip. Bytes absent
      // between page-pruned runs cannot be copied.
      if (req->whole && size > 0 && claim(static_cast<int64_t>(size))) {
        uint8_t* copy = draken_cc_fill_alloc(static_cast<int64_t>(size));
        std::memcpy(copy, data, size);
        kept_ = draken_cc_insert_compressed(req->path, req->path_len, req->chunk_offset, copy,
                                            static_cast<int64_t>(size),
                                            kRemoteFetchFixedNs + static_cast<int64_t>(size) *
                                                                      1000000000LL / kRemoteFetchBytesPerSec) != 0;
      }
      return;
    }
    if (skips_pages || col->total_uncompressed_size <= 0) return;
    if (col->codec == 0) {
      // An UNCOMPRESSED chunk reaches here only when remote (the gate in
      // DecodeColumnFromChunk). It is already an image: commit copies the
      // fetched bytes as they are. Its whole cost is the re-fetch; there is no
      // decompression. Bytes absent between page-pruned runs cannot be copied.
      if (!req->whole || col->total_compressed_size <= 0 || !claim(col->total_compressed_size)) return;
      verbatim_ = true;
      cost_ns_.store(kRemoteFetchFixedNs +
                         col->total_compressed_size * 1000000000LL / kRemoteFetchBytesPerSec,
                     std::memory_order_relaxed);
      return;
    }
    // A swap replaces an entry already admitted: only a new chunk counts.
    if (swap_from == nullptr && !claim(col->total_uncompressed_size)) return;
    cap_ = static_cast<size_t>(col->total_uncompressed_size);
    fill_ = draken_cc_fill_alloc(static_cast<int64_t>(cap_));
    // A remote chunk's refill also pays a re-fetch. Modelled, not measured
    // (ruling 2026-10-08): a GET's fixed latency plus transfer of the
    // compressed bytes. A local chunk's fetch is 0 — its page faults already
    // land inside the measured decompress.
    if (req->remote && col->total_compressed_size > 0) {
      cost_ns_.store(kRemoteFetchFixedNs +
                         col->total_compressed_size * 1000000000LL / kRemoteFetchBytesPerSec,
                     std::memory_order_relaxed);
    }
  }
  ~ChunkPageSource() {
    if (fill_ != nullptr) {   // never committed: the decode stopped short or failed
      draken_cc_fill_discard(fill_);
      mark_incomplete();
    }
    // A claim whose fill never entered the cache gives its bytes back.
    if (claimed_ != 0 && !kept_) draken_cc_unclaim(req_->filled, claimed_);
  }
  ChunkPageSource(const ChunkPageSource&) = delete;
  ChunkPageSource& operator=(const ChunkPageSource&) = delete;

  // FILL: reserve the slot for the page at `src`. Single-threaded (the caller's
  // thread, also for the parallel path, which reserves before dispatch).
  // nullptr when not filling.
  uint8_t* reserve(const uint8_t* src, size_t usize) {
    if (fill_ == nullptr) return nullptr;
    if (used_ + usize > cap_) {   // footer under-states the chunk: give up the fill
      abandon();
      return nullptr;
    }
    uint8_t* dst = fill_ + used_;
    index_.push_back(static_cast<int64_t>(src - data_));
    index_.push_back(static_cast<int64_t>(used_));
    index_.push_back(static_cast<int64_t>(usize));
    used_ += usize;
    return dst;
  }

  void add_cost(int64_t ns) { cost_ns_.fetch_add(ns, std::memory_order_relaxed); }

  void abandon() {
    if (fill_ != nullptr) draken_cc_fill_discard(fill_);
    fill_ = nullptr;
  }

  void mark_incomplete() const {
    if (predicated_) draken_cc_mark_incomplete(req_->path, req_->path_len, req_->chunk_offset);
  }

  // The decompressed bytes of one page for a serial decode site: filled, or (not
  // filling) decompressed into `scratch`. Throws on a decompression error.
  const uint8_t* page(const uint8_t* src, size_t csize, size_t usize,
                      rugo::compression::CompressionCodec codec,
                      draken::AppendBuffer<uint8_t>& scratch, size_t* out_size) {
    if (uint8_t* dst = reserve(src, usize)) {
      const auto t0 = std::chrono::steady_clock::now();
      rugo::compression::DecompressIntoRaw(src, csize, usize, codec, dst);
      add_cost(std::chrono::duration_cast<std::chrono::nanoseconds>(
                   std::chrono::steady_clock::now() - t0).count());
      *out_size = usize;
      return dst;
    }
    rugo::compression::DecompressInto(src, csize, usize, codec, scratch);
    *out_size = scratch.size();
    return scratch.data();
  }

  // After a successful decode of the whole chunk `data_[0, size)`: build the
  // uncompressed image from the raw headers + the filled bodies and insert it.
  void commit(size_t size) {
    if (verbatim_) {
      commit_verbatim(size);
      return;
    }
    if (fill_ == nullptr) return;
    // Fill slots by the chunk offset of their compressed region.
    std::vector<std::pair<int64_t, size_t>> have;   // (region offset, triple index)
    have.reserve(index_.size() / 3);
    for (size_t i = 0; i < index_.size(); i += 3) have.emplace_back(index_[i], i);
    std::sort(have.begin(), have.end());
    auto slot_of = [&](int64_t region) -> const int64_t* {
      auto it = std::lower_bound(have.begin(), have.end(),
                                 std::make_pair(region, static_cast<size_t>(0)));
      if (it == have.end() || it->first != region) return nullptr;
      return &index_[it->second];
    };

    // One planned page of the image: its rewritten header, then up to two body
    // parts copied from the raw chunk (`raw`, V2 levels / uncompressed values) or
    // the fill buffer (`filled`).
    struct ImgPage {
      int64_t hdr_off;              // header offset in data_ (the index key)
      size_t  hdr_start, hdr_len;   // in headers.buf
      const uint8_t* raw; size_t raw_len;
      const uint8_t* filled; size_t filled_len;
    };
    std::vector<ImgPage> plan;
    std::vector<uint32_t> starts;
    rugo_pq_write::TCompactWriter headers;
    const uint8_t* cursor = data_;
    const uint8_t* end = data_ + size;
    while (cursor < end) {
      TInput in{cursor, end};
      PageHeader h = ParsePageHeader(in);
      const uint8_t* body = in.p;
      if (body > end) { abandon(); return; }
      size_t csize = static_cast<size_t>(h.compressed_page_size);
      const size_t avail = static_cast<size_t>(end - body);
      if (csize == 0 || csize > avail) csize = avail;
      const bool v2 = h.page_type == 3;
      if (h.page_type != 0 && h.page_type != 2 && h.page_type != 3) { abandon(); return; }
      ImgPage pg{cursor - data_, 0, 0, nullptr, 0, nullptr, 0};
      if (v2) {
        const size_t levels = static_cast<size_t>(h.repetition_levels_byte_length) +
                              static_cast<size_t>(h.definition_levels_byte_length);
        if (levels > csize) { abandon(); return; }
        pg.raw = body;
        pg.raw_len = h.is_compressed ? levels : csize;   // uncompressed values ride raw
      }
      if (!(v2 && !h.is_compressed)) {
        const uint8_t* region =
            v2 ? body + h.repetition_levels_byte_length + h.definition_levels_byte_length : body;
        const int64_t* slot = slot_of(static_cast<int64_t>(region - data_));
        if (slot == nullptr) {
          abandon();
          mark_incomplete();
          return;
        }
        pg.filled = fill_ + slot[1];
        pg.filled_len = static_cast<size_t>(slot[2]);
      }
      if (h.page_type == 2 && byte_array_)
        starts = DictStarts(pg.filled, pg.filled_len, h.num_values);
      const size_t body_len = pg.raw_len + pg.filled_len;
      if (body_len > static_cast<size_t>(INT32_MAX)) { abandon(); return; }
      pg.hdr_start = headers.size();
      RewriteHeaderUncompressed(cursor, end, static_cast<int32_t>(body_len), headers);
      pg.hdr_len = headers.size() - pg.hdr_start;
      plan.push_back(pg);
      cursor = body + csize;
    }

    size_t total = 0;
    for (const ImgPage& pg : plan) total += pg.hdr_len + pg.raw_len + pg.filled_len;
    const size_t starts_at = total;
    total += starts.size() * sizeof(uint32_t);
    uint8_t* image = draken_cc_fill_alloc(static_cast<int64_t>(total));
    std::vector<int64_t> img_index;
    img_index.reserve(plan.size() * 3);
    size_t at = 0;
    for (const ImgPage& pg : plan) {
      const size_t page_start = at;
      std::memcpy(image + at, headers.buf.data() + pg.hdr_start, pg.hdr_len);
      at += pg.hdr_len;
      if (pg.raw_len) { std::memcpy(image + at, pg.raw, pg.raw_len); at += pg.raw_len; }
      if (pg.filled_len) { std::memcpy(image + at, pg.filled, pg.filled_len); at += pg.filled_len; }
      img_index.push_back(pg.hdr_off);
      img_index.push_back(static_cast<int64_t>(page_start));
      img_index.push_back(static_cast<int64_t>(at - page_start));
    }
    if (!starts.empty()) {
      std::memcpy(image + starts_at, starts.data(), starts.size() * sizeof(uint32_t));
      img_index.push_back(kDictStartsKey);
      img_index.push_back(static_cast<int64_t>(starts_at));
      img_index.push_back(static_cast<int64_t>(starts.size() * sizeof(uint32_t)));
    }
    draken_cc_fill_discard(fill_);
    fill_ = nullptr;
    // Ownership of the image passes to the cache whether it admits it or not.
    if (swap_from_ != nullptr)
      draken_cc_replace(req_->path, req_->path_len, req_->chunk_offset, swap_from_, image,
                        static_cast<int64_t>(total), img_index.data(),
                        static_cast<int32_t>(img_index.size() / 3),
                        cost_ns_.load(std::memory_order_relaxed));
    else
      kept_ = draken_cc_insert(req_->path, req_->path_len, req_->chunk_offset, image,
                               static_cast<int64_t>(total), img_index.data(),
                               static_cast<int32_t>(img_index.size() / 3),
                               cost_ns_.load(std::memory_order_relaxed)) != 0;
  }

 private:
  // The UNCOMPRESSED chunk `data_[0, size)` as its own image: the bytes verbatim,
  // each page indexed at its header's offset (image offset == chunk offset). The
  // headers already say compressed size == body, so nothing is rewritten.
  void commit_verbatim(size_t size) {
    verbatim_ = false;
    std::vector<int64_t> img_index;
    const uint8_t* cursor = data_;
    const uint8_t* end = data_ + size;
    while (cursor < end) {
      TInput in{cursor, end};
      PageHeader h = ParsePageHeader(in);
      const uint8_t* body = in.p;
      if (body > end) return;
      if (h.page_type != 0 && h.page_type != 2 && h.page_type != 3) return;
      const size_t csize = static_cast<size_t>(h.compressed_page_size);
      if (csize > static_cast<size_t>(end - body)) return;
      img_index.push_back(static_cast<int64_t>(cursor - data_));
      img_index.push_back(static_cast<int64_t>(cursor - data_));
      img_index.push_back(static_cast<int64_t>(body + csize - cursor));
      cursor = body + csize;
    }
    if (img_index.empty()) return;
    uint8_t* image = draken_cc_fill_alloc(static_cast<int64_t>(size));
    std::memcpy(image, data_, size);
    // Ownership of the image passes to the cache whether it admits it or not.
    kept_ = draken_cc_insert(req_->path, req_->path_len, req_->chunk_offset, image,
                             static_cast<int64_t>(size), img_index.data(),
                             static_cast<int32_t>(img_index.size() / 3),
                             cost_ns_.load(std::memory_order_relaxed)) != 0;
  }

  // Count `bytes` against the scan's fill total (draken_cc_claim); false when the
  // scan is past the cache's limit and stops filling.
  bool claim(int64_t bytes) {
    if (req_->filled == nullptr) return true;
    if (draken_cc_claim(req_->filled, bytes) == 0) return false;
    claimed_ = bytes;
    return true;
  }

  const ChunkCacheRequest* req_;
  const uint8_t* data_;
  bool predicated_ = false;
  const DrakenChunkEntry* swap_from_ = nullptr;
  bool byte_array_ = false;
  bool verbatim_ = false;   // a remote UNCOMPRESSED chunk: commit copies data_ whole
  int64_t claimed_ = 0;     // bytes counted against the scan's fill total (claim)
  bool kept_ = false;       // the fill entered the cache: the claim stands
  uint8_t* fill_ = nullptr;
  size_t cap_ = 0;
  size_t used_ = 0;
  std::vector<int64_t> index_;   // (offset in data_, start in fill_, length) triples
  std::atomic<int64_t> cost_ns_{0};
};
}  // namespace

// ---------------------------------------------------------------------------
// DecodeFromChunkImage — a chunk cache HIT (C7).
// ---------------------------------------------------------------------------
// The entry is the chunk re-laid as an UNCOMPRESSED column chunk (ChunkPageSource
// ::commit), indexed by each page header's offset in the original chunk. The hit
// is the ordinary uncompressed decode of that image: the column's offsets and any
// page jump plan are mapped through the index, the codec becomes UNCOMPRESSED,
// and nothing of the original chunk bytes is read. Every output equals the miss's:
// same decoder, byte-identical page bodies. An offset the index does not hold is a
// broken entry or a broken plan — refused with the reason, never guessed.
namespace {
void DecodeFromChunkImage(DecodedColumn& result, const DrakenChunkEntry* hit,
                          const ColumnStats* target_col,
                          int64_t* ext_int64, double* ext_float64,
                          int32_t* ext_int32, float* ext_float32,
                          const uint8_t* row_mask, bool prefer_dict,
                          const ValuePredicate* skip_pred, const PageJumpPlan* jump,
                          PageSearchOut* search, bool length_only, bool borrow) {
  const uint8_t* img = nullptr;
  int64_t img_len = 0;
  draken_cc_entry_bytes(hit, &img, &img_len);
  ImageDict image_dict;
  image_dict.borrow = borrow;
  int64_t starts_len = 0;
  if (draken_cc_page(hit, kDictStartsKey, &image_dict.starts, &starts_len)) {
    image_dict.n = static_cast<uint32_t>(starts_len / 4 - 1);
    img_len -= starts_len;   // the pages end where the positions begin
  }
  // (original header offset) -> (image offset, image page length)
  auto map = [&](int64_t off, int64_t* img_off, int64_t* page_len) -> bool {
    const uint8_t* p = nullptr;
    int64_t n = 0;
    if (!draken_cc_page(hit, off, &p, &n)) return false;
    *img_off = static_cast<int64_t>(p - img);
    if (page_len != nullptr) *page_len = n;
    return true;
  };
  ColumnStats ic = *target_col;
  ic.codec = 0;
  ic.total_compressed_size = img_len;
  ic.total_uncompressed_size = img_len;
  int64_t len = 0;
  if (!map(target_col->data_page_offset, &ic.data_page_offset, &len)) {
    result.reset();
    result.error_message = "chunk cache image has no page at data_page_offset " +
                           std::to_string(target_col->data_page_offset);
    return;
  }
  if (target_col->dictionary_page_offset >= 0 &&
      !map(target_col->dictionary_page_offset, &ic.dictionary_page_offset, &len)) {
    result.reset();
    result.error_message = "chunk cache image has no page at dictionary_page_offset " +
                           std::to_string(target_col->dictionary_page_offset);
    return;
  }
  PageJumpPlan img_jump;
  if (jump != nullptr) {
    img_jump = *jump;
    for (size_t p = 0; p < img_jump.size(); ++p) {
      int64_t n = 0;
      if (!map(jump->page_offsets[p], &img_jump.page_offsets[p], &n) || n > INT32_MAX) {
        result.reset();
        result.error_message = "chunk cache image has no page at jump plan offset " +
                               std::to_string(jump->page_offsets[p]);
        return;
      }
      img_jump.page_sizes[p] = static_cast<int32_t>(n);
    }
  }
  DecodeColumnFromChunk(result, img, static_cast<size_t>(img_len), &ic,
                        ext_int64, ext_float64, ext_int32, ext_float32,
                        row_mask, prefer_dict, skip_pred,
                        jump != nullptr ? &img_jump : nullptr, search, length_only,
                        /*cache=*/nullptr, &image_dict);
}
}  // namespace

// ---------------------------------------------------------------------------
// DecodeColumnFromChunk (internal)
// ---------------------------------------------------------------------------
// Decodes a single column starting at target_col->dictionary_page_offset (if
// present) and target_col->data_page_offset inside the supplied memory region.

// In-place (buffer-reusing) primary. Decodes into the caller-owned `result`,
// resetting it at entry so a scratch reused across columns is laundered of any
// prior column's state (see DecodedColumn::reset). reset() MUST precede the ext_*
// re-stash below (it nulls them via the base default), else the zero-copy path
// silently dies. The by-value overload is a thin shim (below).
void DecodeColumnFromChunk(DecodedColumn &result,
                                    const uint8_t *file_data,
                                    size_t file_size,
                                    const ColumnStats *target_col,
                                    int64_t* ext_int64,
                                    double*  ext_float64,
                                    int32_t* ext_int32,
                                    float*   ext_float32,
                                    const uint8_t* row_mask,
                                    bool prefer_dict,
                                    const ValuePredicate* skip_pred,
                                    const PageJumpPlan* jump,
                                    PageSearchOut* search,
                                    bool length_only,
                                    const ChunkCacheRequest* cache,
                                    const ImageDict* image_dict) {
  result.reset();
  // A masked decode (a later column of a multi-predicate scan, pass 2) fills too:
  // it still decompresses every page it walks, and commit() refuses a chunk with a
  // page missing, so a fill is complete or not inserted. It counts as predicated so
  // a chunk that came out incomplete is remembered and not re-filled every query.
  // Keeping masked decodes out left every non-leading predicate column of ClickBench
  // Q22 (URL, SearchPhrase) decompressed afresh on every run. A page JUMP skips
  // pages by design, so it still never fills.
  const bool predicated = skip_pred != nullptr || search != nullptr || row_mask != nullptr;
  int fill_ok = 0;
  // A COMPRESSED hit (§30) is decoded from its bytes as if fetched; this decode's
  // own pin on it (none when the IO planner holds it) outlives `pages` below.
  const DrakenChunkEntry* swap_from = nullptr;
  struct OwnPin {
    const DrakenChunkEntry* p = nullptr;
    ~OwnPin() { if (p != nullptr) draken_cc_unpin(p); }
  } own_pin;
  // An UNCOMPRESSED chunk is cached only when remote: a hit saves its GET.
  // Locally the OS page cache already holds those bytes; a copy would only
  // double them.
  if (cache != nullptr && (target_col->codec != 0 || cache->remote) && draken_cc_enabled()) {
    // HIT: decode the cached entry; `file_data` is never read. An entry the IO
    // planner pinned (cache->pinned) was fetched-around — there may be no bytes.
    const DrakenChunkEntry* hit = cache->pinned;
    if (hit == nullptr) {
      hit = draken_cc_lookup(cache->path, cache->path_len, cache->chunk_offset,
                             predicated ? 1 : 0, &fill_ok);
      own_pin.p = hit;
    }
    if (hit != nullptr && !draken_cc_entry_compressed(hit)) {
      DecodeFromChunkImage(result, hit, target_col, ext_int64, ext_float64, ext_int32,
                           ext_float32, row_mask, prefer_dict, skip_pred, jump, search,
                           length_only, cache->keep != nullptr);
      if (result.dict_page != nullptr && own_pin.p != nullptr) {
        *cache->keep = own_pin.p;   // the result reads the image: the caller unpins
        own_pin.p = nullptr;
      }
      return;
    }
    if (hit != nullptr) {
      int64_t len = 0;
      draken_cc_entry_bytes(hit, &file_data, &len);
      file_size = static_cast<size_t>(len);
      swap_from = hit;
    }
  }
  ChunkPageSource pages(cache, target_col, file_data, file_size,
                        /*skips_pages=*/jump != nullptr, predicated, fill_ok != 0, swap_from);
  if (search != nullptr) {
    search->row_mask.clear();
    search->applied = false;
    search->decided = false;
  }
  result.ext_int64   = ext_int64;
  result.ext_float64 = ext_float64;
  result.ext_int32   = ext_int32;
  result.ext_float32 = ext_float32;
  result.ext_written = 0;

  // When masking, disable zero-copy external buffers — force internal vectors
  // so the post-loop filter has a single consistent place to apply the mask.
  if (row_mask != nullptr) {
    ext_int64  = nullptr;
    ext_float64 = nullptr;
    ext_int32  = nullptr;
    ext_float32 = nullptr;
  }

  // PageIndex jump plan invariants (PageJumpPlan, decode.hpp). Both are caller
  // bugs, not file conditions, and a wrong answer is the failure mode — so they
  // are refused with a reason rather than tolerated.
  if (jump != nullptr) {
    if (row_mask == nullptr) {
      result.error_message = "page jump plan supplied without a row_mask";
      return;
    }
    if (target_col->max_repetition_level != 0) {
      result.error_message = "page jump plan supplied for a LIST column";
      return;
    }
  }

  try {
    // Guard: only supported codecs.
    // UNCOMPRESSED(0), SNAPPY(1), GZIP(2), ZSTD(6), LZ4_RAW(7).
    // A bare `return` here left success=false with NO reason, which every
    // caller reads as the honest "column absent from this row group" outcome —
    // so an unreadable column was silently dropped and read_parquet handed back
    // a zero-column, zero-row morsel for a file whose footer said otherwise.
    // An unsupported codec is a hard failure and must carry its reason.
    if (target_col->codec != 0 && target_col->codec != 1 &&
        target_col->codec != 2 && target_col->codec != 6 &&
        target_col->codec != 7) {
      result.error_message =
          "compression codec " +
          rugo::compression::CodecName(
              rugo::compression::CodecFromInt(target_col->codec)) +
          " (parquet codec " + std::to_string(target_col->codec) +
          ") is not supported; supported codecs are UNCOMPRESSED, SNAPPY, "
          "GZIP, ZSTD and LZ4_RAW";
      return;
    }

    // Guard: at least one listed encoding decodes this column's values
    // (ValueEncodingRefusal, decode_page.hpp — the rule CanDecode and the
    // per-page check also apply). A column whose ONLY listed encoding is delta,
    // as emitted for DELTA-encoded OPTIONAL columns, clears it.
    bool has_supported_encoding = false;
    for (int32_t enc : target_col->encodings) {
      if (ValueEncodingRefusal(enc, target_col->physical_type) == nullptr) {
        has_supported_encoding = true;
        break;
      }
    }
    if (!has_supported_encoding) {
      std::string listed;
      for (int32_t enc : target_col->encodings) {
        if (!listed.empty()) listed += ", ";
        listed += std::to_string(enc) + " " + EncodingToString(enc);
      }
      result.error_message =
          "column declares no encoding decodable for " + target_col->physical_type +
          " (parquet encodings: " + (listed.empty() ? std::string("none") : listed) + ")";
      return;
    }

    result.type = target_col->physical_type;
    result.logical_type = target_col->logical_type;
    result.max_rep_level = target_col->max_repetition_level;
    result.max_def_level = target_col->max_definition_level;
    result.list_def_thresholds = target_col->list_def_thresholds;

    // E33: detect an IntType logical-type annotation ("int8"/"int16"/"int32"/
    // "int64" and the "uint*" forms, built in metadata.cpp from bitWidth +
    // isSigned). Declared width can be narrower than the physical wire width
    // (Parquet has no int8/int16 physical storage — INT8/UINT8/INT16/UINT16
    // all arrive as physical "int32").
    // For a LIST column the leaf's logical type is carried on the container as
    // "array<uint64>" (or "array<array<uint64>>" when nested), so match the
    // innermost element type rather than only a leading prefix — the leaf
    // element's width and signedness govern how its values decode.
    //
    // "uint" must be tested FIRST and the signed search must reject a match
    // preceded by 'u': "uint8" contains "int8" at offset 1, so a bare "int"
    // search would silently mis-tag every unsigned column as signed.
    //
    // A physical int32 carrying NO annotation is a 32-bit signed column — the
    // physical type already states that exactly, which is what PyArrow and
    // parquet-mr emit for int32. int_bit_width stays 0 there and the consumer
    // (direct_kind_for) treats absent-width as 32 for physical int32.
    {
      const std::string &lt = target_col->logical_type;
      size_t pos = lt.rfind("uint");
      if (pos != std::string::npos && pos + 4 < lt.size() &&
          lt[pos + 4] >= '0' && lt[pos + 4] <= '9') {
        result.is_unsigned = true;
        result.int_bit_width = std::atoi(lt.c_str() + pos + 4);
      } else {
        pos = lt.rfind("int");
        if (pos != std::string::npos && pos + 3 < lt.size() &&
            lt[pos + 3] >= '0' && lt[pos + 3] <= '9' &&
            !(pos > 0 && lt[pos - 1] == 'u')) {
          result.is_unsigned = false;
          result.int_bit_width = std::atoi(lt.c_str() + pos + 3);
        }
      }
    }

    // Draken logical descriptor (IPV4). Parquet has no logical type for it, so
    // it arrives out-of-band in the file's key-value metadata; carried through
    // untouched for the materializer to attach.
    result.draken_logical_kind = target_col->draken_logical_kind;

    // DECIMAL: parse "decimal(P,S)" (built in metadata.cpp) so the Cython layer
    // can build a real DECIMAL/DECIMAL128 vector carrying precision+scale. Applies
    // to every physical tier (int32 / int64 / fixed_len_byte_array); the physical
    // type alone cannot distinguish a decimal from a plain int.
    if (target_col->logical_type.rfind("decimal", 0) == 0) {
      int _p = 0, _s = 0;
      if (std::sscanf(target_col->logical_type.c_str(), "decimal(%d,%d)", &_p, &_s) == 2) {
        result.is_decimal        = true;
        result.decimal_precision = static_cast<uint8_t>(_p);
        result.decimal_scale     = static_cast<uint8_t>(_s);
      }
    }

    // FIXED_LEN_BYTE_ARRAY DECIMAL is decoded big-endian sign-extended:
    //   width <= 8  → int64   (DECIMAL,  precision <= 18)
    //   width 9..16 → int128  (DECIMAL128, precision > 18) — type "int128"
    // flba_byte_width > 0 selects the BE-stride read path; flba_int128 picks the tier.
    // INT96 (deprecated): 12 bytes on the wire, one nanosecond timestamp.
    // Converted to int64 nanos at every read site and decoded as an int64
    // column from here on — int96_stride > 0 selects the 12-byte-stride read
    // exactly as flba_byte_width selects the big-endian decimal stride.
    int int96_stride = 0;
    if (target_col->physical_type == "int96") {
      int96_stride = 12;
      result.type = "int64";
    }

    int flba_byte_width = 0;
    bool flba_int128 = false;
    bool fp16_raw = false;  // FINITE_VECTOR FLOAT16 leaf: PLAIN values land raw in fp16_values
    // A LIST<FLOAT> read as vectors: decoded as floats, then made halves after the walk.
    const bool fp32_vector =
        IsVectorFp32Leaf(target_col->logical_type, target_col->physical_type) &&
        target_col->max_repetition_level > 0;
    if (target_col->physical_type == "fixed_len_byte_array") {
      const bool flba_uuid =
          target_col->logical_type == "uuid" && target_col->type_length == 16;
      const bool flba_interval =
          target_col->logical_type == "interval" && target_col->type_length == 12;
      // FINITE_VECTOR of FLOAT16: PLAIN pages are copied whole into fp16_values
      // (raw little-endian half bits); a dictionary page rides the BE-stride int64
      // dictionary read. vector_fp16_levels.hpp builds VECTOR_FP16 from either.
      const bool flba_fp16 =
          IsVectorFp16Leaf(target_col->logical_type, target_col->type_length) &&
          target_col->max_repetition_level > 0;
      if (target_col->type_length <= 0 || target_col->type_length > 16 ||
          (!flba_uuid && !flba_interval && !flba_fp16 &&
           target_col->logical_type.rfind("decimal", 0) != 0)) {
        // Other FIXED_LEN_BYTE_ARRAY (fixed-width hashes, ...) and out-of-range
        // widths have no decode path. Reason-carrying so callers fail loud
        // instead of reading this as an absent column.
        result.error_message =
            "fixed_len_byte_array column is only decodable as DECIMAL with "
            "width 1..16, UUID with width 16 or INTERVAL with width 12 (got width " +
            std::to_string(target_col->type_length) +
            ", logical type '" + target_col->logical_type + "')";
        return;
      }
      result.is_uuid = flba_uuid;
      result.is_interval = flba_interval;
      fp16_raw = flba_fp16;
      flba_byte_width = target_col->type_length;
      if (flba_byte_width > 8) {
        flba_int128 = true;
        result.type = "int128";
      } else {
        result.type = "int64";
      }
    }

    // DECIMAL128 (FLBA width 9..16) dict pages are wired into the typed dict-code
    // decode machinery below via int128_dict_mode: the dictionary page populates
    // dict_int128_values, and per-row codes land in dict_codes_array (nullable) or
    // dict_indices (non-nullable), exactly like the int64 FLBA-dict path. int128
    // never takes the rle_path (there is no rle_int128 output) — the dense/dict
    // shape is preserved end-to-end. (Width<=8 dict decimals ride the int64 path.)
    (void)flba_int128;

    // -----------------------------------------------------------------
    // Step 1: Load dictionary page (if present)
    // -----------------------------------------------------------------
    int32_t dict_size = 0;

    // ── Page search arming (docs/PARQUET_PAGE_SEARCH_DESIGN.md) ──────────────
    // The caller arms it on one column by passing `search`; it applies to a
    // scalar byte_array column under a string conjunct (kinds 1..5) with no empty
    // pattern (= '' is a real test, so kind 1 may hold an empty value). Anything
    // else is declined and the column
    // decodes exactly as it would without it (search->applied stays false).
    // Decided HERE, before the dictionary page loads, because the load below
    // behaves differently with the search armed (see dict_bytes).
    const bool str_kind =
        skip_pred != nullptr && skip_pred->kind >= 1 && skip_pred->kind <= 5 &&
        skip_pred->str_vals != nullptr && !skip_pred->str_vals->empty();
    bool patterns_nonempty = str_kind;
    if (str_kind && skip_pred->kind != 1)
      for (const std::string& pat : *skip_pred->str_vals)
        if (pat.empty()) { patterns_nonempty = false; break; }
    bool search_str_on =
        search != nullptr && patterns_nonempty &&
        result.type == "byte_array" && target_col->max_repetition_level == 0;
    // The string conjunct's verdict on each of the `n` values of a PLAIN byte_array
    // region (a data page, or the dictionary page): pass[v] = 0 / 1.
    auto mark_passing = [&](const uint8_t* region, size_t region_len, uint32_t n,
                            std::vector<uint8_t>& pass) {
      namespace ps = rugo::page_search;
      pass.assign(n, 0);
      if (skip_pred->kind == 1) {
        ps::mark_values_equal(region, region_len, n, *skip_pred->str_vals, pass.data());
        return;
      }
      for (const std::string& pat : *skip_pred->str_vals) {
        if (pat.empty()) {   // an empty pattern is in every value
          std::fill(pass.begin(), pass.end(), uint8_t(1));
          break;
        }
        if (skip_pred->kind == 2) {
          ps::mark_values_affix<false>(region, region_len, n, pat, pass.data());
        } else if (skip_pred->kind == 3) {
          ps::mark_values_affix<true>(region, region_len, n, pat, pass.data());
        } else {
          const auto mark = skip_pred->ci ? ps::mark_values_containing<true>
                                          : ps::mark_values_containing<false>;
          mark(region, region_len, n, reinterpret_cast<const uint8_t*>(pat.data()),
               pat.size(), pass.data());
        }
      }
      if (skip_pred->kind == 5)
        for (uint8_t& p : pass) p ^= 1u;
    };
    // PageSearchOut::mask_only: string search only. `decided` holds until a page
    // the search cannot decide.
    const bool search_mask_only = search_str_on && search->mask_only;
    if (search_str_on) search->decided = true;
    // Integer form (docs/PARQUET_RUN_DOMAIN_PREDICATE_DESIGN.md §11): a scalar
    // int32/int64 column of plain integer logical type under a kind 0 (=/IN),
    // 6 (range) or 7 (<>/NOT IN) conjunct. Eligible here; ARMED only once the
    // dictionary is loaded and not every entry passes (search_int_on below) —
    // a chunk nothing can be dropped from decodes exactly as without it. A
    // UINT64 range declines: its entries compare as raw int64 bits, which
    // orders values above INT64_MAX wrongly (equality is exact either way).
    const bool int_kind =
        skip_pred != nullptr && skip_pred->int_vals != nullptr &&
        ((skip_pred->kind == 0 || skip_pred->kind == 7)
             ? !skip_pred->int_vals->empty()
             : (skip_pred->kind == 6 && skip_pred->int_vals->size() == 2));
    const bool search_int_eligible =
        search != nullptr && int_kind &&
        (result.type == "int32" || result.type == "int64") &&
        target_col->max_repetition_level == 0 &&
        (target_col->logical_type.empty() ||
         IsPlainIntegerLogical(target_col->logical_type)) &&
        !(skip_pred->kind == 6 && target_col->logical_type == "uint64");
    // The conjunct's verdict on one integer value in the column's logical domain.
    auto int_value_pass = [&](int64_t v) -> uint8_t {
      const std::vector<int64_t>& iv = *skip_pred->int_vals;
      if (skip_pred->kind == 6) return (v >= iv[0] && v <= iv[1]) ? 1 : 0;
      for (int64_t needle : iv)
        if (v == needle) return skip_pred->kind == 0 ? 1 : 0;
      return skip_pred->kind == 0 ? 0 : 1;
    };
    // The decompressed byte_array dictionary page, wherever it lies. Without the
    // search it is copied into string_dict_arena up front (the arena IS the
    // page). With the search armed the copy is deferred: the page is searched
    // where it already is — file bytes, a chunk-cache image or a fill slot, all
    // alive for this decode — and settle_dictionary_bytes() then copies in ONLY
    // the entries that pass (the compacted dictionary), or the whole page when
    // every entry passes. Measured 2026-10-22 (ClickBench Q20, URL dictionaries
    // of 22M entries / 3 GB per query): the up-front copy was 12-18% of CPU and
    // the full dictionary then rode out to the engine a second time.
    const uint8_t* dict_bytes = nullptr;
    size_t dict_bytes_len = 0;
    const bool borrow_dict = image_dict != nullptr && image_dict->borrow &&
                             target_col->max_repetition_level == 0;
    bool dict_in_arena = true;

    // Keep decompressed buffers alive across dictionary and data page decoding.
    draken::AppendBuffer<uint8_t> dict_decompressed_data;
    draken::AppendBuffer<uint8_t> page_decompressed_data;

    if (target_col->dictionary_page_offset >= 0 &&
        (uint64_t)target_col->dictionary_page_offset < file_size) {

      const uint8_t *dict_ptr     = file_data + target_col->dictionary_page_offset;
      const uint8_t *dict_end_ptr = file_data + file_size;

      TInput dict_header_in{dict_ptr, dict_end_ptr};
      PageHeader dict_page_header = ParsePageHeader(dict_header_in);

      if (dict_page_header.page_type == 2) {  // DICTIONARY_PAGE
        result.dict_ordered = dict_page_header.dictionary_is_sorted;
        size_t dict_header_size = dict_header_in.p - dict_ptr;
        if (dict_header_size > (size_t)(dict_end_ptr - dict_ptr))
          return FailDecode(result, "dictionary page header runs past the column chunk");

        size_t dict_compressed_size = dict_page_header.compressed_page_size;
        const uint8_t *dict_compressed_data = dict_ptr + dict_header_size;
        if (dict_compressed_size == 0 ||
            dict_compressed_size >
                (size_t)(dict_end_ptr - dict_compressed_data)) {
          dict_compressed_size = dict_end_ptr - dict_compressed_data;
        }

        const uint8_t *dict_data_ptr;
        size_t         dict_data_size;

        // Zero-copy byte_array dictionary: the dictionary page is decompressed
        // (or, uncompressed, copied once) straight into string_dict_arena, which
        // then IS the arena — entries are located by a length-prefix scan
        // instead of being copied out one by one (measured 2026-09-28: removing
        // this costs ClickBench 5.0%, JOB 2.1%).
        const bool zc_byte_array = result.type == "byte_array";

        if (zc_byte_array && target_col->codec == 0 && (search_str_on || borrow_dict)) {
          // Search armed: no copy — the page is read in place (file bytes or a
          // chunk-cache image) and settled after the entry verdicts are known.
          dict_data_ptr  = dict_compressed_data;
          dict_data_size = dict_compressed_size;
          dict_in_arena  = false;
        } else if (zc_byte_array && target_col->codec == 0) {
          RUGO_TEL_START(_zc_t0);
          result.string_dict_arena.assign(dict_compressed_data,
                                          dict_compressed_data + dict_compressed_size);
          RUGO_TEL_ACCUM(result.stats.dict_parse_ns, _zc_t0);
          dict_data_ptr  = result.string_dict_arena.data();
          dict_data_size = result.string_dict_arena.size();
        } else if (target_col->codec == 0) {
          dict_data_ptr  = dict_compressed_data;
          dict_data_size = dict_compressed_size;
        } else {
          try {
            auto codec = rugo::compression::CodecFromInt(target_col->codec);
            { RUGO_TEL_START(_dc_t0);
              draken::AppendBuffer<uint8_t>& dict_dst =
                  zc_byte_array ? result.string_dict_arena : dict_decompressed_data;
              size_t got = 0;
              const uint8_t* got_ptr = pages.page(
                  dict_compressed_data, dict_compressed_size,
                  dict_page_header.uncompressed_page_size, codec, dict_dst, &got);
              // The zero-copy byte_array dictionary IS the output arena, which the
              // result owns: a page served from the chunk cache (or filled into it)
              // is copied in rather than aliased.
              if (zc_byte_array && got_ptr != dict_dst.data()) {
                if (search_str_on) {
                  // Search armed: read the served page in place (the cache
                  // entry / fill slot outlives this decode); settle later.
                  dict_in_arena = false;
                } else {
                  dict_dst.assign(got_ptr, got_ptr + got);
                  got_ptr = dict_dst.data();
                }
              }
              RUGO_TEL_ACCUM(result.stats.decompress_ns, _dc_t0);
              dict_data_ptr  = got_ptr;
              dict_data_size = got; }
          } catch (const std::exception &e) {
            // Fail loud: surface the specific decompression reason rather than
            // collapsing to a generic "Decode failed" upstream.
            result.error_message = e.what();
            return;
          } catch (...) {
            return FailDecode(result, "unknown error decompressing the dictionary page");
          }
        }

        dict_size = dict_page_header.num_values;
        if (dict_size > 0) {
          result.code_width = CodeWidthForDictSize(static_cast<size_t>(dict_size));
        }
        const uint8_t *dict_end = dict_data_ptr + dict_data_size;

        RUGO_TEL_START(_dp_t0);
        if (result.type == "int32") {
          int32_t safe_count = std::min(dict_size, (int32_t)((dict_end - dict_data_ptr) / 4));
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
          result.dict_int32_values.resize_uninit(safe_count);
          if (safe_count > 0) std::memcpy(result.dict_int32_values.data(), dict_data_ptr, safe_count * sizeof(int32_t));
          dict_data_ptr += safe_count * 4;
#else
          result.dict_int32_values.reserve(dict_size);
          for (int32_t i = 0; i < safe_count; i++) {
            result.dict_int32_values.push_back(ReadLE32(dict_data_ptr));
            dict_data_ptr += 4;
          }
#endif
        } else if (result.type == "int64") {
          if (int96_stride > 0) {
            // INT96 dict: 12 bytes per entry, converted to int64 nanos here so
            // every downstream consumer (rle_path, dict codes, dense
            // materialisation) sees an ordinary int64 dictionary.
            int32_t safe_count = std::min(
                dict_size,
                (int32_t)((dict_end - dict_data_ptr) / int96_stride));
            result.dict_int64_values.resize_uninit(safe_count);
            for (int32_t i = 0; i < safe_count; i++) {
              if (!Int96ToUnixNanos(dict_data_ptr,
                                    result.dict_int64_values.data() + i)) {
                result.error_message =
                    "int96 timestamp out of representable range at dictionary "
                    "entry " + std::to_string(i);
                return;
              }
              dict_data_ptr += int96_stride;
            }
          } else if (flba_byte_width > 0) {
            // FIXED_LEN_BYTE_ARRAY DECIMAL dict: each value is `flba_byte_width`
            // bytes, big-endian, signed. Sign-extend to int64.
            int32_t safe_count = std::min(
                dict_size,
                (int32_t)((dict_end - dict_data_ptr) / flba_byte_width));
            result.dict_int64_values.reserve(safe_count);
            for (int32_t i = 0; i < safe_count; i++) {
              result.dict_int64_values.push_back(
                  ReadBESignExt(dict_data_ptr, flba_byte_width));
              dict_data_ptr += flba_byte_width;
            }
          } else {
          int32_t safe_count = std::min(dict_size, (int32_t)((dict_end - dict_data_ptr) / 8));
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
          result.dict_int64_values.resize_uninit(safe_count);
          if (safe_count > 0) std::memcpy(result.dict_int64_values.data(), dict_data_ptr, safe_count * sizeof(int64_t));
          dict_data_ptr += safe_count * 8;
#else
          result.dict_int64_values.reserve(dict_size);
          for (int32_t i = 0; i < safe_count; i++) {
            result.dict_int64_values.push_back(ReadLE64(dict_data_ptr));
            dict_data_ptr += 8;
          }
#endif
          }
        } else if (result.type == "int128") {
          // FIXED_LEN_BYTE_ARRAY DECIMAL128 dict (width 9..16): each entry is
          // `flba_byte_width` big-endian signed bytes → int128. Mirrors the
          // int64 FLBA-dict branch above.
          int32_t safe_count = std::min(
              dict_size,
              (int32_t)((dict_end - dict_data_ptr) / flba_byte_width));
          result.dict_int128_values.reserve(safe_count);
          for (int32_t i = 0; i < safe_count; i++) {
            __int128 v;
            if (result.is_interval) {
              if (!ReadParquetInterval(dict_data_ptr, &v)) {
                result.error_message =
                    "interval out of representable range at dictionary entry " +
                    std::to_string(i);
                return;
              }
            } else {
              v = result.is_uuid ? ReadRaw16(dict_data_ptr)
                                 : ReadBESignExt128(dict_data_ptr, flba_byte_width);
            }
            result.dict_int128_values.push_back(v);
            dict_data_ptr += flba_byte_width;
          }
        } else if (zc_byte_array) {
          // The arena (or, search armed, the page in place) already holds the
          // values: record each entry's payload offset (past its 4-byte length
          // prefix) and length relative to that base. No bytes move.
          const uint8_t* arena_base = dict_data_ptr;
          dict_bytes = dict_data_ptr;
          dict_bytes_len = dict_data_size;
          result.string_dict_offsets.reserve(dict_size);
          result.string_dict_lens.reserve(dict_size);
          if (image_dict != nullptr && image_dict->starts != nullptr && dict_size > 0 &&
              image_dict->n == static_cast<uint32_t>(dict_size)) {
            uint32_t* off = result.string_dict_offsets.extend(static_cast<size_t>(dict_size));
            int32_t* len = result.string_dict_lens.extend(static_cast<size_t>(dict_size));
            std::memcpy(off, image_dict->starts, static_cast<size_t>(dict_size) * 4);
            for (int32_t i = 0; i + 1 < dict_size; ++i)
              len[i] = static_cast<int32_t>(off[i + 1] - off[i] - 4u);
            len[dict_size - 1] = static_cast<int32_t>(
                static_cast<uint32_t>(ReadLE32(image_dict->starts + static_cast<size_t>(dict_size) * 4)) -
                off[dict_size - 1] - 4u);
          } else
          for (int32_t i = 0; i < dict_size && dict_data_ptr + 4 <= dict_end; i++) {
            int32_t length = ReadLE32(dict_data_ptr);
            dict_data_ptr += 4;
            if (length < 0 || dict_data_ptr + length > dict_end) break;
            result.string_dict_offsets.push_back((uint32_t)(dict_data_ptr - arena_base));
            result.string_dict_lens.push_back(length);
            dict_data_ptr += length;
          }
        } else if (result.type == "float32") {
          int32_t safe_count = std::min(dict_size, (int32_t)((dict_end - dict_data_ptr) / 4));
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
          result.dict_float32_values.resize_uninit(safe_count);
          if (safe_count > 0) std::memcpy(result.dict_float32_values.data(), dict_data_ptr, safe_count * sizeof(float));
          dict_data_ptr += safe_count * 4;
#else
          result.dict_float32_values.reserve(dict_size);
          for (int32_t i = 0; i < safe_count; i++) {
            result.dict_float32_values.push_back(ReadFloat32(dict_data_ptr));
            dict_data_ptr += 4;
          }
#endif
        } else if (result.type == "float64") {
          int32_t safe_count = std::min(dict_size, (int32_t)((dict_end - dict_data_ptr) / 8));
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
          result.dict_float64_values.resize_uninit(safe_count);
          if (safe_count > 0) std::memcpy(result.dict_float64_values.data(), dict_data_ptr, safe_count * sizeof(double));
          dict_data_ptr += safe_count * 8;
#else
          result.dict_float64_values.reserve(dict_size);
          for (int32_t i = 0; i < safe_count; i++) {
            result.dict_float64_values.push_back(ReadFloat64(dict_data_ptr));
            dict_data_ptr += 8;
          }
#endif
        }
        RUGO_TEL_ACCUM(result.stats.dict_parse_ns, _dp_t0);
        // Codes are bounds-checked against dict_size, so a dictionary body
        // shorter than its header's num_values must fail here, not be
        // truncated to fewer entries than the codes may address.
        const size_t dict_loaded =
            result.dict_int32_values.size() + result.dict_int64_values.size() +
            result.dict_int128_values.size() + result.string_dict_offsets.size() +
            result.dict_float32_values.size() + result.dict_float64_values.size();
        if (dict_size > 0 && dict_loaded != static_cast<size_t>(dict_size)) {
          result.error_message =
              "dictionary page declares " + std::to_string(dict_size) +
              " entries but holds " + std::to_string(dict_loaded) + " (corrupt file)";
          return;
        }
      }
    }

    // Empty column (0 rows): a genuinely-empty parquet column carries
    // num_values == 0 and, for some writers (e.g. pyarrow), NO data page at all
    // — only a dictionary page. Short-circuit to a successful empty result;
    // otherwise the data-page loop treats num_values == 0 as "unbounded",
    // walks past the (absent) data page, and mis-parses the footer as a page
    // (throwing "unsupported page type -1"). result.type is already set above.
    // A negative count is not empty: ColumnStats::num_values defaults to -1 for the
    // unparsed/unknown case, which must stay on the normal decode path.
    if (target_col->num_values == 0) {
      result.num_rows = 0;
      result.success  = true;
      return;
    }

    // -----------------------------------------------------------------
    // Step 2: Iterate over all data pages in this column chunk
    // -----------------------------------------------------------------
    if (target_col->data_page_offset < 0 ||
        (uint64_t)target_col->data_page_offset >= file_size) {
      return FailDecode(result, "data page offset lies outside the column chunk");
    }

    // Compute the end of the column chunk (upper bound for cursor).
    uint64_t chunk_end;
    {
      uint64_t chunk_start =
          (target_col->dictionary_page_offset >= 0 &&
           target_col->dictionary_page_offset < target_col->data_page_offset)
              ? (uint64_t)target_col->dictionary_page_offset
              : (uint64_t)target_col->data_page_offset;
      if (target_col->total_compressed_size > 0) {
        chunk_end = chunk_start + (uint64_t)target_col->total_compressed_size;
        if (chunk_end > file_size) chunk_end = file_size;
      } else {
        chunk_end = file_size;
      }
    }

    // The count is what proves the page walk complete. A chunk that states none
    // (a required footer field), or more than the walk can count, is refused: its
    // rows could be cut short unnoticed.
    if (target_col->num_values < 0 || target_col->num_values > INT32_MAX) {
      result.error_message = "column chunk metadata has no usable value count (" +
                             std::to_string(target_col->num_values) + ")";
      return;
    }
    const int32_t total_needed = static_cast<int32_t>(target_col->num_values);

    // Accumulate repetition and definition levels across all pages.
    // rep_levels: only populated when max_repetition_level > 0 (list columns).
    // def_levels: used both for validity bitmap (all nullable columns) and for
    //             list offset reconstruction (Step 10).
    draken::AppendBuffer<int32_t> all_rep_levels;
    draken::AppendBuffer<int32_t> all_def_levels;

    // A FINITE_VECTOR chunk with no dictionary: a page whose level runs prove every row
    // whole or null adds its rows to result.vector_rows and expands no level (two int32
    // per element otherwise). As with the deferral below, it is all or nothing: the first
    // page that cannot be proven expands the rows so far (flush_vector_rows), and every
    // later page expands its levels.
    bool vector_rows_only =
        (fp16_raw || fp32_vector) && dict_size == 0 && target_col->max_repetition_level == 1 &&
        target_col->list_def_thresholds.size() == 2u &&
        (target_col->max_definition_level == target_col->list_def_thresholds[1] + 1 ||
         (fp32_vector &&
          target_col->max_definition_level == target_col->list_def_thresholds[1] + 2));
    const uint32_t vector_dimension =
        vector_rows_only ? rugo::_parquet::vector_fp16_dimension(result) : 0u;
    auto flush_vector_rows = [&]() {
      if (!vector_rows_only) return;
      vector_rows_only = false;
      all_rep_levels.reserve((size_t)total_needed);
      all_def_levels.reserve((size_t)total_needed);
      for (const uint8_t is_vector : result.vector_rows) {
        all_rep_levels.push_back(0);
        if (is_vector) {
          all_rep_levels.resize_fill(all_rep_levels.size() + vector_dimension - 1u, 1);
          all_def_levels.resize_fill(all_def_levels.size() + vector_dimension,
                                     target_col->max_definition_level);
        } else {
          all_def_levels.push_back(0);
        }
      }
      result.vector_rows.clear();
    };

    if (target_col->max_repetition_level > 0 && !vector_rows_only) {
      all_rep_levels.reserve((size_t)total_needed);
    }

    // ── All-present definition-level fast path ────────────────────────────
    // Nearly every file in the wild is written OPTIONAL (pyarrow/pandas
    // default) while containing no nulls at all, so max_definition_level > 0
    // says almost nothing about whether nulls exist.  When a page's def-level
    // stream is provably a single RLE run at max_definition_level, the levels
    // it would expand to are a constant — one int32 per row, written, copied,
    // scanned for present_count, and scanned again for the bitmap, only to
    // conclude "all valid".  Instead we count those rows here and leave
    // all_def_levels EMPTY, which is already the established all-valid
    // encoding: DecodedColumn::valid_bits documents "empty = all-valid", and a
    // required column (max_definition_level == 0) has always reached the
    // consumers that way.
    //
    // Correctness rests on one invariant, maintained by flush_deferred_def_levels:
    //   all_def_levels is EITHER empty (every page so far was provably
    //   all-present) OR complete for every row accumulated so far.
    // It is never partially filled, so no consumer can read a short array and
    // silently treat a real row as null.  The moment a page cannot be proven
    // all-present, the deferred rows are materialised as max_definition_level
    // BEFORE that page appends, which is what keeps mixed chunks (one clean
    // page, one page with nulls) correct.
    //
    // The `all_def_levels.empty()` half of the page guard is what makes that
    // one-way: once real levels exist, EVERY later page must append real
    // levels too.  Deferring after a flush would silently drop rows off the
    // end of the array (nulls in page 1, clean page 2 — the array would stop
    // at page 1 and page 2's rows would read as out-of-range).
    //
    // Nested columns are excluded: list reconstruction consumes def_levels
    // positionally (ipc_serialize's level walk, _make_array_vector), so for
    // them an empty array means "no values", not "all valid".
    const bool def_defer_eligible = (target_col->max_definition_level > 0 &&
                                     target_col->max_repetition_level == 0);
    int32_t deferred_all_present_rows = 0;
    auto flush_deferred_def_levels = [&]() {
      if (deferred_all_present_rows <= 0) return;
      all_def_levels.reserve((size_t)total_needed);
      all_def_levels.resize_fill(all_def_levels.size() + (size_t)deferred_all_present_rows,
                                 target_col->max_definition_level);
      deferred_all_present_rows = 0;
    };

    if (target_col->max_definition_level > 0 && !def_defer_eligible && !vector_rows_only) {
      all_def_levels.reserve((size_t)total_needed);
    }

    int32_t total_collected = 0;
    const uint8_t *cursor      = file_data + (uint64_t)target_col->data_page_offset;
    const uint8_t *chunk_limit = file_data + chunk_end;

    // When true, byte_array values are kept dictionary-encoded. Mixed dict/plain
    // pages are unified into a synthetic per-chunk dictionary via unified_dict_map.
    bool byte_array_dict_mode = (result.type == "byte_array" && dict_size > 0);
    // Length-only decode (the planner proved no read of this column dereferences a
    // payload). A LIST column cannot be length-only — its post-loop mask filter
    // re-reads each value's bytes — so asking is a caller bug, refused loudly.
    if (length_only && target_col->max_repetition_level != 0) {
      result.error_message = "length_only requested for a LIST column";
      return;
    }
    // Stub the value bytes only when no stubbed value can reach the IPC serializer.
    // A column with nulls takes the pool path (compact present-only strings +
    // validity), and the serializer reads `len` bytes at each offset; a stub would be
    // overread. The footer proves "no nulls" two ways — a REQUIRED column, or an
    // explicit zero null_count (-1 means the writer recorded none: not proof). A
    // column the footer cannot clear decodes in full, exactly as it did before.
    // If the footer lies and a null page appears anyway, the consumer refuses the
    // column (io_pipeline.hpp, emit_col) instead of serializing stubs.
    const bool stub_strings =
        length_only && result.type == "byte_array" &&
        (target_col->max_definition_level == 0 || target_col->null_count == 0);
    // One entry point for every dense append below: full bytes, or the stub.
    auto append_value = [&](const void* p, size_t len) {
      if (stub_strings) result.append_string_stub(p, len);
      else              result.append_string(p, len);
    };
    bool int32_dict_mode = (result.type == "int32" && dict_size > 0);
    bool int64_dict_mode = (result.type == "int64" && dict_size > 0);
    bool float32_dict_mode = (result.type == "float32" && dict_size > 0);
    bool float64_dict_mode = (result.type == "float64" && dict_size > 0);
    bool int128_dict_mode = (result.type == "int128" && dict_size > 0);

    // (search_str_on is decided above the dictionary load.)

    // Per-dictionary-entry verdict of the pushed conjunct, computed at most once
    // per chunk. Strings (kinds 1..5): mark_passing over the dictionary page
    // itself (dict_bytes: the decompressed page, length prefixes intact, in the
    // arena or in place). Integers (kinds 0/6/7): each entry widened to
    // the column's logical value and tested. Parquet has no narrow or unsigned
    // physical storage — INT8/UINT8/INT16/UINT16/UINT32 all arrive as physical
    // int32 — so an unsigned column must ZERO-extend, exactly as the RLE
    // materialisation below does. Sign-extending is what broke it once:
    // 192.168.4.136 is stored as 0xC0A80488, which read as int32 is
    // -1062730616 and equals no needle, so `= <any value with bit 31 set>`
    // found the dictionary "disjoint", skipped EVERY dictionary-encoded row
    // group, and returned zero rows with no error. Comparing in int64 also
    // removes the need for an INT32 range guard on the needle: one outside the
    // column's range simply matches nothing, which is the right answer.
    std::vector<uint8_t> entry_pass;
    uint32_t entry_pass_count = 0;
    bool entry_pass_ready = false;
    auto compute_entry_pass = [&]() {
      if (entry_pass_ready) return;
      entry_pass_ready = true;
      uint32_t n = 0;
      if (int32_dict_mode || int64_dict_mode) {
        n = static_cast<uint32_t>(int32_dict_mode ? result.dict_int32_values.size()
                                                  : result.dict_int64_values.size());
        entry_pass.assign(n, 0);
        for (uint32_t k = 0; k < n; ++k) {
          const int64_t v = int64_dict_mode
              ? result.dict_int64_values[k]
              : (result.is_unsigned ? (int64_t)(uint32_t)result.dict_int32_values[k]
                                    : (int64_t)result.dict_int32_values[k]);
          entry_pass[k] = int_value_pass(v);
        }
      } else {
        n = static_cast<uint32_t>(result.string_dict_lens.size());
        mark_passing(dict_bytes, dict_bytes_len, n, entry_pass);
      }
      for (uint32_t k = 0; k < n; ++k) entry_pass_count += entry_pass[k];
      result.stats.ps_dict_entries += n;
      result.stats.ps_dict_entries_pass += entry_pass_count;
    };

    // ── Compacted dictionary (search armed) ───────────────────────────────────
    // Once the entry verdicts are known, the arena receives only the entries
    // that pass: the data pages' surviving codes all reference passing entries
    // (a row whose entry fails is dropped by the search), so the rest of the
    // dictionary is dead weight — it would be copied into the arena, copied
    // again into the output vector, and given a slot each, for nothing.
    // dict_remap maps a page's code (dictionary order) to its compacted index;
    // UINT32_MAX marks a non-passing entry, which no surviving code may carry.
    // Empty when nothing was compacted (search off, no dictionary, every entry
    // passes, or none does).
    std::vector<uint32_t> dict_remap;
    bool dict_settled = false;
    auto settle_dictionary_bytes = [&]() {
      if (dict_settled) return;
      dict_settled = true;
      const uint32_t n = static_cast<uint32_t>(result.string_dict_lens.size());
      // Compaction pays only when it leaves most of the dictionary behind: it
      // copies the passing entries one by one, rebuilds their offsets and
      // remaps every surviving code, against the one memcpy it replaces. With
      // nearly every entry passing (`LIKE '%http%'`, `NOT LIKE '%.google.%'`)
      // that is pure overhead — measured 2026-10-22: +15% / +7% on those
      // canaries ungated, flat with the gate — so at most half may pass.
      const bool compactable = search_str_on && entry_pass_ready && n > 0 &&
                               entry_pass_count > 0 && entry_pass_count * 2u <= n;
      if (!compactable) {
        if (dict_in_arena) return;   // the arena already is the page
        dict_in_arena = true;
        if (entry_pass_ready && n > 0 && entry_pass_count == 0) {
          // Every row of the chunk is dropped (the caller stops on
          // dict_all_filtered); leave no dictionary that points at bytes the
          // result does not own.
          result.string_dict_arena.clear();
          result.string_dict_offsets.clear();
          result.string_dict_lens.clear();
          return;
        }
        if (borrow_dict) {
          result.dict_page = dict_bytes;
          result.dict_page_len = dict_bytes_len;
          return;
        }
        // No verdict to compact by: the arena becomes the page, as without the
        // search. Offsets were recorded relative to the page base, so they
        // hold in the copy.
        RUGO_TEL_START(_st_t0);
        result.string_dict_arena.assign(dict_bytes, dict_bytes + dict_bytes_len);
        RUGO_TEL_ACCUM(result.stats.dict_parse_ns, _st_t0);
        return;
      }
      // dict_bytes may alias the arena itself (page decompressed straight into
      // it): the compacted copy is built aside and assigned afterwards.
      RUGO_TEL_START(_st_t0);
      size_t bytes = 0;
      for (uint32_t k = 0; k < n; ++k)
        if (entry_pass[k]) bytes += static_cast<size_t>(result.string_dict_lens[k]);
      std::vector<uint8_t>  arena; arena.reserve(bytes);
      std::vector<uint32_t> offs;  offs.reserve(entry_pass_count);
      std::vector<int32_t>  lens;  lens.reserve(entry_pass_count);
      dict_remap.assign(n, UINT32_MAX);
      for (uint32_t k = 0; k < n; ++k) {
        if (!entry_pass[k]) continue;
        const int32_t len = result.string_dict_lens[k];
        dict_remap[k] = static_cast<uint32_t>(offs.size());
        offs.push_back(static_cast<uint32_t>(arena.size()));
        lens.push_back(len);
        const uint8_t* src = dict_bytes + result.string_dict_offsets[k];
        arena.insert(arena.end(), src, src + static_cast<size_t>(len));
      }
      result.string_dict_arena.assign(arena.data(), arena.data() + arena.size());
      result.string_dict_offsets.assign(offs.data(), offs.data() + offs.size());
      result.string_dict_lens.assign(lens.data(), lens.data() + lens.size());
      dict_in_arena = true;
      RUGO_TEL_ACCUM(result.stats.dict_parse_ns, _st_t0);
    };

    // ── Integer search arming (docs/PARQUET_RUN_DOMAIN_PREDICATE_DESIGN.md §11) ──
    // Decided here, with the dictionary loaded and before any path choice below
    // (the skip, sel_mode, the packed-code reserve): the search is armed only
    // when at least one entry fails, so a chunk it could drop nothing from —
    // the no-prune canary — takes exactly the decode it takes today. A chunk
    // without a dictionary page is not searched: its PLAIN values would have to
    // be evaluated one by one for no run structure to exploit.
    bool search_int_on = false;
    if (search_int_eligible && (int32_dict_mode || int64_dict_mode)) {
      compute_entry_pass();
      search_int_on = entry_pass_count < entry_pass.size();
    }
    // String equality / prefix / suffix (kinds 1..3) over a dictionary: declined, so
    // the chunk decodes as without the search, unless dropping rows can pay.
    // Selecting codes costs more than decoding the page whole; what pays is leaving
    // most of a LARGE dictionary behind (settle_dictionary_bytes compacts it).
    // Measured 2026-12-27 (Mac): ungated, TPC-H l_shipmode / l_returnflag filters
    // cost 1.2-1.4x. Under mask_only nothing is decoded, so the search always pays.
    // The first entries stand for the rest: walking 22M entries to learn that nearly
    // all pass cost 1.13x on `URL LIKE 'http%'`. 512 rows an entry, not 64: a file
    // whose modest dictionary spills to PLAIN pages gains on those pages, and 64
    // declined it (canon ClickBench URL prefix: 0.15x became 0.34x).
    bool entry_seen_passing = false;   // the sample alone proves some entry passes
    if (search_str_on && !search_mask_only && skip_pred->kind <= 3 && byte_array_dict_mode) {
      constexpr uint32_t kSampleEntries = 1024;
      constexpr uint64_t kMaxRowsPerEntry = 512;
      const uint32_t n = static_cast<uint32_t>(result.string_dict_lens.size());
      const uint32_t sampled = std::min(n, kSampleEntries);
      std::vector<uint8_t> sample;
      mark_passing(dict_bytes, dict_bytes_len, sampled, sample);
      const size_t passing = count_set_bytes(sample.data(), sample.size());
      entry_seen_passing = passing > 0;
      search_str_on = passing * 2u <= sampled &&
                      (uint64_t)n * kMaxRowsPerEntry >= (uint64_t)total_needed;
    }
    const bool search_on = search_str_on || search_int_on;

    // ── Phase 2: dictionary-membership / per-value decode-skip ────────────────
    // Evaluate the pushed predicate against this dict-encoded column's dictionary
    // (decoded above, before any data page). If NO unique value satisfies it,
    // every row is a non-match → skip decoding the data pages and emit an
    // all-non-match marker. Valid for any per-value conjunct (membership for
    // int/str =, IN; starts-/ends-with / contains for the LIKE-rewrites) — the
    // same conjunct assumption as min/max row-group pruning. Only when not masking.
    //
    // SOUNDNESS GUARD: the skip is only valid if the dictionary covers EVERY
    // value in the chunk. Parquet dictionary FALLBACK (used by Arrow/Spark/etc.
    // once a dictionary outgrows its page-size limit) emits PLAIN/DELTA data
    // pages whose values are NOT in the dictionary page — skipping on a dict
    // miss there silently drops real matches (e.g. `WHERE name = 'Trump'` when
    // 'Trump' landed in a fallback PLAIN page). Pre-scan the data-page headers
    // (header-only, no decompression) and only permit the skip when every DATA
    // page is dictionary-encoded (RLE_DICTIONARY=8 / PLAIN_DICTIONARY=2). Any
    // non-dict page, or any header we can't safely advance past, disables it.
    //
    // Under a row_mask (pass-2 late materialization, PageIndex page pruning)
    // the skip stays ARMED for a scalar column: the dictionary decides exactly
    // as it does unmasked, and the row count it reports is the mask's survivor
    // count. A LIST column declines it under a mask — its mask is per logical
    // row while num_values counts slots, so the two cannot be reconciled here.
    const bool skip_eligible =
        skip_pred != nullptr && skip_pred->kind >= 0 &&
        (row_mask == nullptr || target_col->max_repetition_level == 0);
    bool dict_covers_all_rows = true;
    if (skip_eligible && jump != nullptr) {
      // With a page-jump plan only the SURVIVING pages are consulted: a pruned
      // page contributes no rows whatever its encoding, and on the remote path
      // its bytes are an unfetched hole that must not be parsed.
      for (size_t p = 0; p < jump->size(); ++p) {
        if (jump->pruned[p]) continue;
        const uint8_t* at = file_data + jump->page_offsets[p];
        if (at >= chunk_limit) { dict_covers_all_rows = false; break; }
        TInput hin{at, chunk_limit};
        PageHeader ph = ParsePageHeader(hin);
        if (ph.page_type != 0 || (ph.encoding != 8 && ph.encoding != 2)) {
          dict_covers_all_rows = false;
          break;
        }
      }
    } else if (skip_eligible) {
      const uint8_t* hscan = cursor;  // == data_page_offset
      while (hscan < chunk_limit) {
        TInput hin{hscan, chunk_limit};
        PageHeader ph = ParsePageHeader(hin);
        size_t hsize = (size_t)(hin.p - hscan);
        if (hsize == 0) { dict_covers_all_rows = false; break; }
        if (ph.page_type == 2) {  // dictionary page in the data range
          hscan += hsize + (size_t)ph.compressed_page_size;
          continue;
        }
        if (ph.page_type != 0 && ph.page_type != 3) break;  // not a data page (V1/V2) → end of data pages
        if (ph.encoding != 8 && ph.encoding != 2) {  // PLAIN/DELTA fallback
          dict_covers_all_rows = false;
          break;
        }
        size_t cs = (size_t)ph.compressed_page_size;
        if (cs == 0) { dict_covers_all_rows = false; break; }  // can't advance
        hscan += hsize + cs;
      }
    }
    if (skip_eligible && dict_covers_all_rows) {
      bool any_match = false;
      const int kind = skip_pred->kind;
      if (int_kind && (int64_dict_mode || int32_dict_mode)) {
        // =/IN, range, <>/NOT IN over an integer dictionary: the per-entry
        // verdicts (kind 6 on a UINT64 column is excluded from the search but
        // not from the skip — a raw-bits range test could skip a chunk whose
        // values above INT64_MAX pass, so it must not decide here either).
        if (kind == 6 && int64_dict_mode && target_col->logical_type == "uint64") {
          any_match = true;
        } else {
          compute_entry_pass();
          any_match = entry_pass_count > 0;
        }
      } else if (str_kind && byte_array_dict_mode) {
        if (!entry_seen_passing) compute_entry_pass();
        any_match = entry_seen_passing || entry_pass_count > 0;
      } else {
        // Predicate kind doesn't match the column's dict shape → can't skip.
        any_match = true;
      }
      if (!any_match) {
        result.dict_all_filtered = true;
        if (search_on) {
          // Every row of the chunk is dropped; the caller stops on
          // dict_all_filtered, but the mask stays truthful.
          search->row_mask.assign(
              (size_t)total_needed, 0);
          search->applied = true;
        }
        if (row_mask != nullptr) {
          // Scalar column (LIST declined above): one mask byte per value.
          int64_t survivors = 0;
          for (int64_t r = 0; r < target_col->num_values; ++r) survivors += row_mask[r];
          result.num_rows = static_cast<int32_t>(survivors);
        } else {
          result.num_rows = target_col->num_values;
        }
        settle_dictionary_bytes();
        result.success = true;
        return;
      }
    }

    StringInternTable unified_dict_map;
    // Early-abandon probe for the PLAIN re-derive: entries the table held when
    // interning began, and PLAIN values interned since.
    size_t rederive_seed = 0;
    size_t rederive_seen = 0;

    // ── RLE skip-dense path gate ────────────────────────────────────────────
    // For non-nullable dict columns (max_definition_level == 0) we bypass the
    // O(N) dict_indices dense array entirely.  C++ resolves one dict lookup
    // per run and accumulates directly into the rle_* output vectors, which
    // the build_direct_rle_* builders (io_pipeline.hpp) turn into a dict shape.
    //
    // Nullable columns (max_definition_level > 0) continue to use the existing
    // dict_indices path because nulls are interleaved in the index stream.
    //
    // prefer_dict (int and float): when the caller wants the §11 "compressed"
    // (Dict-shaped) representation for an int32/int64/float32/float64 dict
    // column, bypass the rle resolve-to-values path so the dictionary + per-row
    // codes survive. String dict columns are unaffected — they keep the rle
    // skip-dense path.
    // ── Selective decode ────────────────────────────────────────────────────
    // Under a row mask (scalar columns), every page emits ONLY its selected
    // rows: dict codes are decoded selectively (bit-packed groups with nothing
    // selected are never unpacked), PLAIN values are compacted per page while
    // hot, byte_array values skip unselected entries, and def levels are
    // compacted per page. There is no post-loop compaction (measured
    // 2026-09-28: removing this costs JOB 11.4%, ClickBench 2.0%). LIST columns
    // keep the post-loop logical-row filter.
    // The page search selects rows itself (only scalar columns are armed), so
    // it runs on the same selective machinery as a caller's row mask.
    const bool sel_mode =
        (row_mask != nullptr || search_on) && target_col->max_repetition_level == 0;
    // Rows emitted under sel_mode (total_collected keeps counting rows WALKED,
    // which drives the page loop and the success check).
    int32_t total_emitted = 0;

    // Under sel_mode the run path is off: a masked column's runs were always
    // expanded to dense after the loop anyway, so the dense-codes path yields
    // the same final shape without building runs first.
    const bool rle_path =
        !sel_mode &&
        target_col->max_definition_level == 0 &&
        // byte_array is excluded: its codes always stay codes (dict_indices).
        (int32_dict_mode || int64_dict_mode ||
         float32_dict_mode || float64_dict_mode) &&
        !(prefer_dict && (int32_dict_mode || int64_dict_mode ||
                          float32_dict_mode || float64_dict_mode));

    // ── Tier 1A: Pre-reserve output vectors ────────────────────────────
    // total_needed is known from column metadata; reserve once to eliminate
    // incremental reallocation across pages.
    if (total_needed > 0) {
      const size_t tn = static_cast<size_t>(total_needed);
      if (rle_path) {
        // For RLE path: reserve run arrays with a conservative estimate.
        // Highly repetitive columns have O(1) runs; worst case is O(N) runs
        // (all unique values in sequence).  A /16 estimate is very conservative
        // but avoids over-allocating when the column is nearly random.
        const size_t est_runs = std::max<size_t>(1, tn / 16);
        if (int64_dict_mode || int32_dict_mode)
          result.rle_int64_values.reserve(est_runs);
        else if (float64_dict_mode || float32_dict_mode)
          result.rle_float64_values.reserve(est_runs);
        result.rle_run_lengths.reserve(est_runs);
      } else if (dict_size > 0 && !rle_path &&
                 (int32_dict_mode || int64_dict_mode ||
                  float32_dict_mode || float64_dict_mode || int128_dict_mode) &&
                 target_col->max_definition_level > 0 &&
                 result.ext_int64 == nullptr && result.ext_int32 == nullptr &&
                 result.ext_float64 == nullptr && result.ext_float32 == nullptr &&
                 row_mask == nullptr) {
        // Nullable numeric dict column with no caller-provided dense buffer and no
        // row-mask: pre-allocate packed codes array (zero = null sentinel).
        // Under the page search the array is positional by EMITTED row: a page
        // that keeps every row decodes straight into it at total_emitted, a
        // selective page scatters its survivors there compactly.
        // byte_array is excluded: mixed dict/plain chunks determine at the first
        // PLAIN page whether to intern (dict_indices) or materialise to dense.
        // When row_mask is active the dict_codes_array would not be filtered, so
        // fall through to the dict_indices path which IS correctly compacted.
        result.dict_codes_array.clear();
        result.dict_codes_array.resize_fill(
            static_cast<size_t>(tn) * result.code_width, 0);
      } else if (dict_size > 0) {
        result.dict_indices.reserve(tn);
      } else if (result.type == "int32") {
        result.int32_values.reserve(tn);
      } else if (fp16_raw) {
        result.fp16_values.reserve(tn);
      } else if (result.type == "int64") {
        result.int64_values.reserve(tn);
      } else if (result.type == "float32") {
        result.float32_values.reserve(tn);
      } else if (result.type == "float64") {
        result.float64_values.reserve(tn);
      } else if (result.type == "boolean") {
        result.boolean_values.reserve(tn);
      }
    }

    int32_t page_row_offset = 0;
    // Page-local scratch, hoisted to chunk scope so each page reuses the
    // previous page's capacity instead of allocating afresh. Every consumer
    // clear()s before writing (see the references inside the page loop).
    draken::AppendBuffer<int32_t> _page_rep_levels;
    draken::AppendBuffer<int32_t> _page_def_levels;
    // A DELTA_LENGTH_BYTE_ARRAY / BYTE_STREAM_SPLIT / ALP page decoded into
    // PLAIN layout; chunk-scoped for its capacity, like the level buffers.
    draken::AppendBuffer<uint8_t> _page_plain;
    draken::AppendBuffer<int32_t> _page_dict_indices;
    draken::AppendBuffer<uint8_t> _page_vsel;  // sel_mode: one 0/1 byte per PRESENT value of the page
    // Page search scratch (search_on): per-PRESENT-value verdict and per-row
    // selection. A dict-encoded page's verdicts come straight off its code
    // stream (DecodeRLEBitPackedVerdicts); its codes are never materialised here.
    // thread_local (as the decompression scratch below): one 64 KB buffer per
    // row group, allocated and freed per call, was a malloc-lock round trip on
    // every row group of a 16-thread scan (profile 2026-10-24); the capacity
    // now lives with the thread. Every use sizes or assigns before reading.
    static thread_local std::vector<uint8_t> _page_vpass;
    static thread_local std::vector<uint8_t> _page_search_sel;
    // Page search counters, flushed once after the page loop.
    long long _ps_pages = 0, _ps_discarded = 0, _ps_fallthrough = 0;
    long long _ps_rows_in = 0, _ps_rows_out = 0;
    long long _ps_runs = 0, _ps_unpacked = 0, _ps_whole = 0;
    if (search_on) {
      search->applied = true;
      if (byte_array_dict_mode) compute_entry_pass();
    }
    // With the search armed the dictionary page was read in place; it must be
    // owned (whole or compacted) before any data page references it. Under
    // mask_only no data page does: the verdicts come from entry_pass.
    if (!search_mask_only) settle_dictionary_bytes();
    // The search row mask is materialised LAZILY: a chunk every evaluated page
    // of which keeps all its rows needs no mask at all (the search is reported
    // as not applied and the column holds every row, as without it), and the
    // 64 KB zero-fill, per-page fill and the caller's count over it were a
    // measurable fraction of a short query (2026-10-24). Until the first
    // selective or discarded page, whole pages are only recorded; that page
    // starts the mask (every row 0: pages the caller's row mask or jump plan
    // skipped never visit the search and must stay out) and replays them.
    static thread_local std::vector<std::pair<int32_t, int32_t>> _search_whole_ranges;
    _search_whole_ranges.clear();
    bool search_mask_started = false;
    auto search_mask_start = [&]() {
      if (search_mask_started) return;
      search_mask_started = true;
      search->row_mask.assign(
          (size_t)total_needed, 0);
      for (const auto& r : _search_whole_ranges) {
        const size_t end = (size_t)r.first + (size_t)r.second;
        if (search->row_mask.size() < end) search->row_mask.resize(end, 0);
        std::memset(search->row_mask.data() + r.first, 1, (size_t)r.second);
      }
      _search_whole_ranges.clear();
    };
    // Rows [base, base + n) of the chunk: copy the page's selection (or mark
    // every row) into the search row mask. A discarded page leaves its rows 0.
    auto search_mark_rows = [&](int32_t base, int32_t n, const uint8_t* sel) {
      if (sel == nullptr && !search_mask_started) {
        _search_whole_ranges.emplace_back(base, n);
        return;
      }
      search_mask_start();
      const size_t end = (size_t)base + (size_t)n;
      if (search->row_mask.size() < end) search->row_mask.resize(end, 0);
      if (sel != nullptr) std::memcpy(search->row_mask.data() + base, sel, (size_t)n);
      else std::memset(search->row_mask.data() + base, 1, (size_t)n);
    };

    // ── Tier 3: Parallel page decode ──────────────────────────────────────
    // For non-nullable, non-dict, non-nested, fixed-width columns with more
    // than 2 pages, pre-scan → pre-allocate → parallel decompress + decode.
    // Columns that don't meet the eligibility criteria take the sequential
    // walk. An eligible column's pages are refused here exactly as the
    // sequential walk would refuse them (the shared per-page checks), and the
    // first failure's reason is reported directly — there is no re-walk.
    //
    // Eligible types:
    //   - dict_size == 0          (no dictionary; no interning, pages independent)
    //   - max_definition_level == 0 (non-nullable; no def-level decode needed)
    //   - max_repetition_level == 0 (non-nested; no rep-level decode needed)
    //   - row_mask == nullptr      (no filtering; post-loop filter stays simple)
    //   - type in {int32,int64,float32,float64} (fixed-width; bulk copy per page)
    //   - page_count > 2           (not worth the overhead for 1-2 pages)

    bool used_parallel_path = false;

    {
      const bool tier3_eligible = (
          dict_size == 0 &&
          target_col->max_definition_level == 0 &&
          target_col->max_repetition_level == 0 &&
          row_mask == nullptr &&
          flba_byte_width == 0 &&
          // int96 reports result.type "int64" but is 12 bytes on the wire; the
          // parallel page workers bulk-copy at the natural width, so it must
          // stay on the sequential (stride-aware) path.
          int96_stride == 0 &&
          (result.type == "int32" || result.type == "int64" ||
           result.type == "float32" || result.type == "float64")
      );

      if (tier3_eligible) {
        // Phase 1: Pre-scan (cheap: parses page headers only, no decompression)
        RUGO_TEL_START(_ps_t0);
        std::vector<PageTask> page_tasks;
        page_tasks.reserve(64);
        const int32_t prescan_total = PreScanPages(cursor, chunk_limit,
                                                   target_col->codec,
                                                   target_col->physical_type,
                                                   target_col->name, total_needed, page_tasks);
        RUGO_TEL_ACCUM(result.stats.prescan_ns, _ps_t0);

        if (page_tasks.size() > 2 && prescan_total > 0) {
          // Phase 2: Pre-allocate output buffers exactly (no growth during decode)
          // For ext_* paths (Tier 4A), the buffer is pre-allocated by the caller.
          const bool has_ext = (result.ext_int32 != nullptr || result.ext_int64 != nullptr ||
                                result.ext_float32 != nullptr || result.ext_float64 != nullptr);
          if (!has_ext) {
            const size_t tn = (size_t)prescan_total;
            if      (result.type == "int32")   result.int32_values.resize_uninit(tn);
            else if (result.type == "int64")   result.int64_values.resize_uninit(tn);
            else if (result.type == "float32") result.float32_values.resize_uninit(tn);
            else if (result.type == "float64") result.float64_values.resize_uninit(tn);
          }

          // Phase 3: Dispatch pages to module-level thread pool.
          // Module-level pool is created once and reused across all calls —
          // eliminates per-column thread creation overhead.
          // All hardware threads used; no artificial cap.
          PageDecodePool& pool = rugo_pool::get_page_decode_pool();

          std::atomic<bool>    any_error{false};
          std::atomic<int32_t> decoded_count{0};
          // The first failing page's reason (first writer wins, under its mutex).
          std::mutex  error_mutex;
          std::string first_error;

          // Per-batch completion tracking.
          // Shared pool requires batch-scoped sync — cannot use pool's global wait
          // as multiple callers may submit concurrently to the same pool.
          const int32_t active_task_count = (int32_t)page_tasks.size();
          std::atomic<int32_t> batch_remaining{active_task_count};
          std::mutex batch_mutex;
          std::condition_variable batch_cv;

          // Workers time their decompression here; folded into result.stats after the batch.
          std::atomic<long long> pp_decompress_ns{0};
          // Snapshot read-only state for thread-safe lambda capture
          const std::string col_type  = result.type;
          const int32_t     col_codec = target_col->codec;
          int64_t*  xint64   = result.ext_int64;
          double*   xfloat64 = result.ext_float64;
          int32_t*  xint32   = result.ext_int32;
          float*    xfloat32 = result.ext_float32;
          // Pointers to pre-allocated internal vectors (resized above; stable address)
          int32_t* ivec_i32  = result.int32_values.empty()   ? nullptr : result.int32_values.data();
          int64_t* ivec_i64  = result.int64_values.empty()   ? nullptr : result.int64_values.data();
          float*   ivec_f32  = result.float32_values.empty() ? nullptr : result.float32_values.data();
          double*  ivec_f64  = result.float64_values.empty() ? nullptr : result.float64_values.data();

          RUGO_TEL_START(_pp_t0);
          ChunkPageSource* pages_ptr = &pages;
          for (const PageTask& ptask : page_tasks) {
            // Chunk cache (C7) fill slot, resolved HERE on the calling thread.
            // Workers never touch the cache's bookkeeping; a fill slot is
            // disjoint memory per page.
            uint8_t* cc_dst = nullptr;
            // Only a compressed values region has a decompressed form to cache.
            if (ptask.values_compressed)
              cc_dst = pages.reserve(ptask.compressed_data, ptask.uncompressed_size);

            pool.push_task([ptask, col_type, col_codec, cc_dst, pages_ptr,
                            xint64, xfloat64, xint32, xfloat32,
                            ivec_i32, ivec_i64, ivec_f32, ivec_f64,
                            &any_error, &decoded_count, &pp_decompress_ns, &error_mutex, &first_error,
                            &batch_remaining, &batch_mutex, &batch_cv]() {
              // Signal this task complete. The decrement and the notify happen
              // under batch_mutex: the waiter checks batch_remaining while holding
              // it, so an unlocked notify could land between that check and the
              // block (lost wakeup -> the scan hangs forever). Holding it also keeps
              // the waiter from returning — and destroying these stack-local
              // mutex/cv — until this task has finished touching them.
              auto finish_task = [&batch_remaining, &batch_mutex, &batch_cv]() {
                std::lock_guard<std::mutex> lk(batch_mutex);
                if (batch_remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) batch_cv.notify_one();
              };
              // Record this page's failure (the first one is the one reported)
              // and stop the remaining pages from doing work.
              auto fail_task = [&any_error, &error_mutex, &first_error, &finish_task](
                                   std::string reason) {
                {
                  std::lock_guard<std::mutex> lk(error_mutex);
                  if (first_error.empty()) first_error = std::move(reason);
                }
                any_error.store(true, std::memory_order_relaxed);
                finish_task();
              };
              if (!any_error.load(std::memory_order_relaxed)) {

              // Decompression scratch buffer: thread_local so it is allocated
              // once per worker thread and reused across every page task that
              // thread runs — as compression.cpp does with its zstd
              // workspace. DecompressInto's
              // out_buf.resize() only grows the backing allocation when a
              // page needs more capacity than any this thread has already
              // handled. Confirmed via dev/decomp_buffer_ab (matched A/B
              // against the real DecompressInto + the real page-decode pool):
              // consistent win at every page size tested, no regression.
              static thread_local draken::AppendBuffer<uint8_t> decomp_buf;
              const uint8_t* dp;
              size_t         ds;

              if (!ptask.values_compressed) {
                dp = ptask.compressed_data;
                ds = ptask.compressed_size;
              } else if (cc_dst != nullptr) {
                try {
                  auto codec = rugo::compression::CodecFromInt(col_codec);
                  const auto c0 = std::chrono::steady_clock::now();
                  RUGO_TEL_START(_pf_t0);
                  rugo::compression::DecompressIntoRaw(
                      ptask.compressed_data, ptask.compressed_size,
                      ptask.uncompressed_size, codec, cc_dst);
                  pp_decompress_ns.fetch_add(rugo_tel::elapsed_ns(_pf_t0), std::memory_order_relaxed);
                  pages_ptr->add_cost(std::chrono::duration_cast<std::chrono::nanoseconds>(
                      std::chrono::steady_clock::now() - c0).count());
                  dp = cc_dst;
                  ds = ptask.uncompressed_size;
                } catch (const std::exception& e) {
                  fail_task(e.what());
                  return;
                }
              } else {
                try {
                  auto codec = rugo::compression::CodecFromInt(col_codec);
                  RUGO_TEL_START(_pt_t0);
                  rugo::compression::DecompressInto(
                      ptask.compressed_data, ptask.compressed_size,
                      ptask.uncompressed_size, codec, decomp_buf);
                  pp_decompress_ns.fetch_add(rugo_tel::elapsed_ns(_pt_t0), std::memory_order_relaxed);
                  dp = decomp_buf.data();
                  ds = decomp_buf.size();
                } catch (const std::exception& e) {
                  fail_task(e.what());
                  return;
                }
              }

              const int32_t nv  = ptask.num_values;
              const size_t  off = (size_t)ptask.out_offset;
              const bool is_int = (col_type == "int32" || col_type == "int64");
              const bool delta  = is_int && ptask.encoding == 5;
              // BYTE_STREAM_SPLIT / ALP: decoded (and size-checked) by their own
              // decoders, straight into this page's output slot.
              const bool unsplit = ptask.encoding == 9 || ptask.encoding == 10;
              const size_t width = (col_type == "int32" || col_type == "float32") ? 4 : 8;
              if (!delta && !unsplit) {
                if (ds < (size_t)nv * width) {
                  fail_task(FixedWidthPageTooShort(nv, ds, width));
                  return;
                }
              }

              if (unsplit) {
                uint8_t* dst =
                    col_type == "int32"   ? reinterpret_cast<uint8_t*>(xint32 ? xint32 + off : ivec_i32 + off)
                  : col_type == "int64"   ? reinterpret_cast<uint8_t*>(xint64 ? xint64 + off : ivec_i64 + off)
                  : col_type == "float32" ? reinterpret_cast<uint8_t*>(xfloat32 ? xfloat32 + off : ivec_f32 + off)
                  :                         reinterpret_cast<uint8_t*>(xfloat64 ? xfloat64 + off : ivec_f64 + off);
                std::string err = ptask.encoding == 9
                                      ? DecodeByteStreamSplit(dp, ds, nv, width, dst)
                                      : DecodeAlp(dp, ds, nv, width, dst);
                if (!err.empty()) {
                  fail_task(std::move(err));
                  return;
                }
              } else if (col_type == "int32") {
                int32_t* dst = xint32 ? (xint32 + off) : (ivec_i32 + off);
                if (delta) {
                  const int32_t decoded = DecodeDeltaBinaryPacked(dp, ds, nv, dst);
                  if (decoded != nv) {
                    fail_task(DeltaPageTooShort(decoded, nv));
                    return;
                  }
                } else {
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
                  std::memcpy(dst, dp, (size_t)nv * sizeof(int32_t));
#else
                  for (int32_t i = 0; i < nv; i++) dst[i] = ReadLE32(dp + i * 4);
#endif
                }
              } else if (col_type == "int64") {
                int64_t* dst = xint64 ? (xint64 + off) : (ivec_i64 + off);
                if (delta) {
                  const int32_t decoded = DecodeDeltaBinaryPacked(dp, ds, nv, dst);
                  if (decoded != nv) {
                    fail_task(DeltaPageTooShort(decoded, nv));
                    return;
                  }
                } else {
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
                  std::memcpy(dst, dp, (size_t)nv * sizeof(int64_t));
#else
                  for (int32_t i = 0; i < nv; i++) dst[i] = ReadLE64(dp + i * 8);
#endif
                }
              } else if (col_type == "float32") {
                float* dst = xfloat32 ? (xfloat32 + off) : (ivec_f32 + off);
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
                std::memcpy(dst, dp, (size_t)nv * sizeof(float));
#else
                for (int32_t i = 0; i < nv; i++) dst[i] = ReadFloat32(dp + i * 4);
#endif
              } else if (col_type == "float64") {
                double* dst = xfloat64 ? (xfloat64 + off) : (ivec_f64 + off);
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
                std::memcpy(dst, dp, (size_t)nv * sizeof(double));
#else
                for (int32_t i = 0; i < nv; i++) dst[i] = ReadFloat64(dp + i * 8);
#endif
              }

              decoded_count.fetch_add(1, std::memory_order_relaxed);
              } // end if !any_error

              finish_task();
            });
          }

          // Wait for this batch specifically (not all pool tasks)
          if (active_task_count > 0) {
            std::unique_lock<std::mutex> lock(batch_mutex);
            batch_cv.wait(lock, [&batch_remaining]() {
              return batch_remaining.load(std::memory_order_acquire) == 0;
            });
          }
          RUGO_TEL_ACCUM(result.stats.page_parallel_ns, _pp_t0);
          result.stats.decompress_ns += pp_decompress_ns.load(std::memory_order_relaxed);

          // A failed page fails the column with that page's reason, as the
          // sequential walk would; the partial cache fill is dropped.
          if (any_error.load()) {
            pages.abandon();
            result.error_message = first_error;
            return;
          }
          total_collected = prescan_total;
          result.pages_decoded += decoded_count.load();
          if (has_ext) {
            result.ext_written = prescan_total;
          }
          used_parallel_path = true;
        }
      }
    }  // end Tier 3 parallel scope

    if (!used_parallel_path) {
    // Index of the DATA page the cursor is about to read, in OffsetIndex order
    // (dictionary pages are not counted — the OffsetIndex never lists them).
    size_t jump_page = 0;
    // ── Sequential page loop ──────────────────────────────────────────────
    while (cursor < chunk_limit && total_collected < total_needed) {

      // ── PageIndex page jump ──────────────────────────────────────────
      // A page the plan marks pruned has no surviving row: advance past it by
      // the OffsetIndex geometry WITHOUT reading its header. On the remote
      // path its bytes were never fetched (a zero hole), and a zero byte parses
      // as a Thrift STOP — header-walking into it would end the column early
      // and silently drop every page after it.
      if (jump != nullptr && jump_page < jump->size() && jump->pruned[jump_page]) {
        const uint8_t* at = file_data + jump->page_offsets[jump_page];
        if (cursor > at) {
          throw std::runtime_error(
              "page jump plan does not match the page layout: cursor is past pruned "
              "data page " + std::to_string(jump_page));
        }
        const int32_t rows = jump->page_rows[jump_page];
        page_row_offset += rows;
        total_collected += rows;
        ++result.pages_skipped;
        cursor = at + jump->page_sizes[jump_page];
        ++jump_page;
        continue;
      }

      // Parse the page header at current cursor position.
      TInput header_in{cursor, chunk_limit};
      PageHeader page_header = ParsePageHeader(header_in);
      size_t header_size = (size_t)(header_in.p - cursor);

      if (page_header.page_type == 2) {
        // DICTIONARY_PAGE in the data range – already loaded above; skip it.
        cursor += header_size + (size_t)page_header.compressed_page_size;
        continue;
      }
      if (page_header.page_type != 0 && page_header.page_type != 3) {
        // Unsupported page type (INDEX_PAGE): fail loud rather than silently
        // dropping rows. See PreScanPages for the rationale. DATA_PAGE_V2
        // (type 3) is handled below alongside V1.
        throw std::runtime_error(
            "unsupported parquet page type " +
            std::to_string(page_header.page_type) +
            " (only DATA_PAGE v1/v2 and DICTIONARY_PAGE are supported)");
      }

      int32_t page_values = page_header.num_values;
      if (page_values <= 0) break;  // Corrupt or empty page
      CheckPageValueCount(page_values, total_collected, total_needed);

      // A surviving data page must start exactly where the OffsetIndex says
      // this page index starts; anything else means the plan and the bytes
      // disagree, and the only honest outcome is a refusal.
      if (jump != nullptr) {
        if (jump_page >= jump->size() ||
            cursor != file_data + jump->page_offsets[jump_page]) {
          throw std::runtime_error(
              "page jump plan does not match the page layout at data page " +
              std::to_string(jump_page));
        }
        ++jump_page;
      }

      // Locate compressed payload.
      const uint8_t *compressed_data = cursor + header_size;
      size_t compressed_size = (size_t)page_header.compressed_page_size;
      size_t avail = (size_t)(chunk_limit - compressed_data);
      if (compressed_size == 0 || compressed_size > avail)
        compressed_size = avail;

      // sel_mode page state: set by the mask check below.
      bool           page_selective = false;   // some but not all rows selected
      int32_t        page_sel_rows  = 0;       // selected rows in this page
      const uint8_t* page_sel_mask  = nullptr; // row_mask slice for this page

      // ── Row-mask page skipping ──────────────────────────────────────
      // LIST columns (max_repetition_level > 0) skip this block: the caller
      // supplies a per-logical-row mask, but page_values counts physical slots.
      // Applying a per-slot mask to a per-row buffer reads past its end.
      // Logical-row masking for LIST columns is applied post-loop instead.
      if (row_mask != nullptr && target_col->max_repetition_level == 0) {
        // Tier 1D: Word-at-a-time scan for any selected row in this page.
        const uint8_t* mp = row_mask + page_row_offset;
        const size_t pv = static_cast<size_t>(page_values);
        bool any_selected = false;
        size_t si = 0;
        for (; si + 8 <= pv; si += 8) {
          uint64_t w;
          std::memcpy(&w, mp + si, 8);
          if (w) { any_selected = true; break; }
        }
        if (!any_selected) {
          for (; si < pv; ++si) {
            if (mp[si]) { any_selected = true; break; }
          }
        }
        if (!any_selected) {
          // No selected rows in this page: skip decompression entirely.
          page_row_offset += page_values;
          total_collected += page_values;
          cursor = compressed_data + compressed_size;
          ++result.pages_skipped;
          continue;
        }
        int32_t n_sel = 0;
        for (size_t k = 0; k < pv; ++k) n_sel += mp[k];
        page_sel_rows  = n_sel;
        page_selective = (n_sel < page_values);
        page_sel_mask  = mp;
        page_row_offset += page_values;
      }
      // ────────────────────────────────────────────────────────────────

      // ── Page search: a dictionary-encoded page when no entry passes ───────
      // Every row of the page is a guaranteed non-pass: drop it before it is
      // decompressed. This is the page-level form of the dictionary skip, so
      // it also covers chunks whose dictionary spilled to PLAIN pages.
      if (search_on && entry_pass_ready && entry_pass_count == 0 &&
          (page_header.encoding == 2 || page_header.encoding == 8)) {
        ++_ps_pages;
        ++_ps_discarded;
        _ps_rows_in += page_values;
        search_mask_start();   // its rows stay 0
        total_collected += page_values;
        cursor = compressed_data + compressed_size;
        ++result.pages_skipped;
        continue;
      }

      ++result.pages_decoded;  // this page survived the row_mask check (or no mask); will be decompressed

      // Step 3: Decompress and decode repetition/definition levels.
      //
      // V1 and V2 differ only in (a) the level source and (b) the decompression
      // scope; both paths leave data_ptr/data_size pointing at the decoded value
      // stream and populate page_rep_levels / def_levels (accumulating into
      // all_rep_levels / all_def_levels), so the value decode below is shared.
      //   V1: whole page (levels + values) is one compressed block; each level
      //       stream is RLE/bit-packed with a 4-byte LE length prefix.
      //   V2: rep/def level regions sit UNCOMPRESSED at the front of the page
      //       with EXPLICIT byte lengths (no prefix); only the values region is
      //       compressed (iff is_compressed).
      const uint8_t *data_ptr;
      size_t         data_size;
      // Chunk-scoped (declared above the page loop): every DecodeRLEBitPacked*
      // entry point clear()s its output before writing, so these carry no state
      // across pages — but they do carry their CAPACITY, which turns a
      // reserve+realloc per page into one allocation per column chunk.
      draken::AppendBuffer<int32_t>& page_rep_levels = _page_rep_levels;
      draken::AppendBuffer<int32_t>& def_levels      = _page_def_levels;

      // Set when THIS page's def levels were proven to be one all-present RLE
      // run and therefore never expanded. def_levels is cleared in that case,
      // so consumers that walk it per row must use this flag instead — an
      // empty def_levels on a nullable column means "all present", never
      // "no rows".
      bool page_all_present = false;

      // Set when this page's rows went to result.vector_rows: neither level array was
      // expanded, and page_present is its element count.
      bool page_vector_rows = false;
      int32_t page_present = page_values;

      // Level bit-widths (0 when the corresponding max level is 0 → not decoded).
      int rep_bit_width = 0;
      if (target_col->max_repetition_level > 0) {
        int32_t m = target_col->max_repetition_level;
        while (m > 0) { rep_bit_width++; m >>= 1; }
      }
      int def_bit_width = 0;
      if (target_col->max_definition_level > 0) {
        int32_t m = target_col->max_definition_level;
        while (m > 0) { def_bit_width++; m >>= 1; }
      }

      auto prove_vector_rows = [&](const uint8_t* rep, size_t rep_size,
                                   const uint8_t* def, size_t def_size) {
        int32_t present_rows = 0;
        if (!VectorRowsFromLevelRuns(rep, rep_size, def, def_size, page_values,
                                     vector_dimension, def_bit_width,
                                     target_col->list_def_thresholds[1],
                                     target_col->max_definition_level,
                                     result.vector_rows, present_rows))
          return;
        page_vector_rows = true;
        page_present = present_rows * (int32_t)vector_dimension;  // <= page_values
        page_rep_levels.clear();  // chunk-scoped scratch: drop any prior page
        def_levels.clear();
      };

      if (!page_header.is_v2) {
        // ── DATA_PAGE v1 ────────────────────────────────────────────────────
        PageValuesRegion region;
        {
          std::string region_error = ResolvePageValuesRegion(
              page_header, target_col->codec, compressed_size, region);
          if (!region_error.empty()) {
            result.error_message = std::move(region_error);
            break;
          }
        }
        if (!region.compressed) {
          data_ptr  = compressed_data;
          data_size = compressed_size;
        } else {
          try {
            auto codec = rugo::compression::CodecFromInt(target_col->codec);
            { RUGO_TEL_START(_pg_t0);
              data_ptr = pages.page(compressed_data, compressed_size,
                                    page_header.uncompressed_page_size, codec,
                                    page_decompressed_data, &data_size);
              RUGO_TEL_ACCUM(result.stats.decompress_ns, _pg_t0); }
          } catch (const std::exception &e) {
            // Decompression failure: capture the specific reason and stop the
            // page loop. total_rows_all_pages falls short of total_needed, so
            // the success gate below yields success=false — a partial column
            // never reports success. The message is surfaced verbatim.
            result.error_message = e.what();
            break;
          }
        }

        if (target_col->max_repetition_level > 0)
          result.error_message = PageLevelEncodingError(
              page_header.repetition_level_encoding, "repetition", target_col->name);
        if (result.error_message.empty() && target_col->max_definition_level > 0)
          result.error_message = PageLevelEncodingError(
              page_header.definition_level_encoding, "definition", target_col->name);
        if (!result.error_message.empty()) break;

        if (vector_rows_only && page_header.repetition_level_encoding != 4 &&
            page_header.definition_level_encoding != 4 && data_size >= 8) {
          const size_t rep_bytes = ReadLE32(data_ptr);
          if (rep_bytes <= data_size - 8) {
            const uint8_t* def = data_ptr + 4 + rep_bytes;
            const size_t def_bytes = ReadLE32(def);
            if (def_bytes <= data_size - 8 - rep_bytes)
              prove_vector_rows(data_ptr + 4, rep_bytes, def + 4, def_bytes);
            if (page_vector_rows) {
              data_ptr  += 8 + rep_bytes + def_bytes;
              data_size -= 8 + rep_bytes + def_bytes;
            }
          }
        }
        if (!page_vector_rows) flush_vector_rows();

        // Repetition levels: RLE/bit-packed with a 4-byte LE length prefix, or
        // BIT_PACKED with none.
        if (page_vector_rows) {
          // Both level streams are consumed.
        } else if (target_col->max_repetition_level > 0 &&
            page_header.repetition_level_encoding == 4) {
          const int64_t used = DecodeBitPackedLevels(
              data_ptr, data_size, page_values, rep_bit_width, page_rep_levels);
          if (used < 0) {
            result.error_message = BitPackedLevelsTooShort(page_values, data_size, "repetition");
            break;
          }
          data_ptr  += used;
          data_size -= (size_t)used;
          all_rep_levels.append(page_rep_levels.data(), page_rep_levels.size());
        } else if (target_col->max_repetition_level > 0) {
          if (data_size < 4) return FailDecode(result, "repetition levels run past the end of the page");
          uint32_t rep_payload_bytes = ReadLE32(data_ptr);
          size_t   rep_slice_size    = 4 + (size_t)rep_payload_bytes;
          if (rep_slice_size > data_size)
            return FailDecode(result, "repetition levels run past the end of the page");
          size_t bytes_consumed_rep = 0;
          int32_t decoded_rep = DecodeRLEBitPackedIndicesWithConsumption(
              data_ptr, rep_slice_size,
              page_values, rep_bit_width, page_rep_levels, bytes_consumed_rep);
          if (decoded_rep != page_values)
            return FailDecode(result, "repetition levels do not decode to the page's value count");
          data_ptr  += rep_slice_size;
          data_size -= rep_slice_size;
          all_rep_levels.append(page_rep_levels.data(), page_rep_levels.size());
        }

        // Definition levels: the same two forms.
        if (page_vector_rows) {
          // Both level streams are consumed.
        } else if (target_col->max_definition_level > 0 &&
            page_header.definition_level_encoding == 4) {
          const int64_t used = DecodeBitPackedLevels(
              data_ptr, data_size, page_values, def_bit_width, def_levels);
          if (used < 0) {
            result.error_message = BitPackedLevelsTooShort(page_values, data_size, "definition");
            break;
          }
          flush_deferred_def_levels();
          data_ptr  += used;
          data_size -= (size_t)used;
          all_def_levels.append(def_levels.data(), def_levels.size());
        } else if (target_col->max_definition_level > 0) {
          if (data_size < 4) return FailDecode(result, "definition levels run past the end of the page");
          uint32_t level_payload_bytes = ReadLE32(data_ptr);
          size_t   level_slice_size    = 4 + (size_t)level_payload_bytes;
          if (level_slice_size > data_size)
            return FailDecode(result, "definition levels run past the end of the page");
          // Probe the RLE header BEFORE expanding — the whole point is to not
          // build the array we are about to prove constant. The probe spans the
          // stream after the 4-byte prefix.
          if (def_defer_eligible && all_def_levels.empty() &&
              LevelStreamIsSingleRunOf(data_ptr + 4, level_slice_size - 4,
                                       page_values, def_bit_width,
                                       target_col->max_definition_level)) {
            def_levels.clear();      // chunk-scoped scratch: drop any prior page
            page_all_present = true;
            deferred_all_present_rows += page_values;
          } else {
            flush_deferred_def_levels();
            size_t bytes_consumed = 0;
            int32_t decoded_levels = DecodeRLEBitPackedIndicesWithConsumption(
                data_ptr, level_slice_size,
                page_values, def_bit_width, def_levels, bytes_consumed);
            if (decoded_levels != page_values)
              return FailDecode(result, "definition levels do not decode to the page's value count");
            all_def_levels.append(def_levels.data(), def_levels.size());
          }
          data_ptr  += level_slice_size;
          data_size -= level_slice_size;
        }
      } else {
        // ── DATA_PAGE_V2 ────────────────────────────────────────────────────
        // Layout: [rep levels: rep_len bytes UNCOMPRESSED]
        //         [def levels: def_len bytes UNCOMPRESSED]
        //         [values: compressed iff is_compressed]
        const int32_t rep_len = page_header.repetition_levels_byte_length;
        const int32_t def_len = page_header.definition_levels_byte_length;
        PageValuesRegion region;
        {
          std::string region_error = ResolvePageValuesRegion(
              page_header, target_col->codec, compressed_size, region);
          if (!region_error.empty()) {
            result.error_message = std::move(region_error);
            break;
          }
        }
        const size_t levels_len = region.levels_len;
        const uint8_t* rep_region    = compressed_data;
        const uint8_t* def_region    = compressed_data + rep_len;
        const uint8_t* values_region = compressed_data + levels_len;
        const size_t   values_csize  = compressed_size - levels_len;

        if (vector_rows_only)
          prove_vector_rows(rep_region, (size_t)rep_len, def_region, (size_t)def_len);
        if (!page_vector_rows) flush_vector_rows();

        // Repetition levels: raw RLE span, EXPLICIT byte count, no prefix.
        if (target_col->max_repetition_level > 0 && !page_vector_rows) {
          int32_t decoded_rep = DecodeRLEBitPackedIndicesNoPrefix(
              rep_region, (size_t)rep_len, page_values, rep_bit_width,
              page_rep_levels);
          if (decoded_rep != page_values)
            return FailDecode(result, "repetition levels do not decode to the page's value count");
          all_rep_levels.append(page_rep_levels.data(), page_rep_levels.size());
        }

        // Definition levels: raw RLE span, EXPLICIT byte count, no prefix.
        if (target_col->max_definition_level > 0 && !page_vector_rows) {
          if (def_defer_eligible && all_def_levels.empty() &&
              LevelStreamIsSingleRunOf(def_region, (size_t)def_len,
                                       page_values, def_bit_width,
                                       target_col->max_definition_level)) {
            def_levels.clear();      // chunk-scoped scratch: drop any prior page
            page_all_present = true;
            deferred_all_present_rows += page_values;
          } else {
            flush_deferred_def_levels();
            int32_t decoded_levels = DecodeRLEBitPackedIndicesNoPrefix(
                def_region, (size_t)def_len, page_values, def_bit_width,
                def_levels);
            if (decoded_levels != page_values)
              return FailDecode(result, "definition levels do not decode to the page's value count");
            all_def_levels.append(def_levels.data(), def_levels.size());
          }
        }

        // Values region only: decompress iff is_compressed (never the level
        // prefix). The uncompressed values size excludes the level regions.
        if (!region.compressed) {
          data_ptr  = values_region;
          data_size = values_csize;
        } else {
          const int32_t values_usize =
              page_header.uncompressed_page_size - rep_len - def_len;
          if (values_usize < 0) {
            result.error_message =
                "parquet DATA_PAGE_V2: level bytes exceed uncompressed page size";
            break;
          }
          try {
            auto codec = rugo::compression::CodecFromInt(target_col->codec);
            { RUGO_TEL_START(_pg_t0);
              data_ptr = pages.page(values_region, values_csize,
                                    static_cast<size_t>(values_usize), codec,
                                    page_decompressed_data, &data_size);
              RUGO_TEL_ACCUM(result.stats.decompress_ns, _pg_t0); }
          } catch (const std::exception &e) {
            result.error_message = e.what();
            break;
          }
        }
      }

      // ── Value encoding: admit, then decode 6/9/10 into PLAIN layout ──────
      // The page's encoding is checked against this column's type first
      // (shared with the parallel walk's pre-scan: PageValueEncodingError).
      // DELTA_LENGTH_BYTE_ARRAY, BYTE_STREAM_SPLIT and ALP pages are then
      // decoded into PLAIN layout in page scratch and the page's encoding
      // becomes PLAIN: from here on the page IS a PLAIN page, so page search,
      // selective decode, dictionary re-derivation and every value path read
      // it unchanged.
      {
        std::string encoding_error = PageValueEncodingError(
            page_header.encoding, target_col->physical_type, target_col->name);
        if (!encoding_error.empty()) {
          result.error_message = std::move(encoding_error);
          return;
        }
      }
      if (page_header.encoding == 6 || page_header.encoding == 9 ||
          page_header.encoding == 10) {
        int32_t present = page_present;
        if (!def_levels.empty()) {
          present = 0;
          for (int32_t dl : def_levels) present += (dl == target_col->max_definition_level);
        }
        std::string encoding_error;
        if (page_header.encoding == 6) {
          encoding_error =
              DecodeDeltaLengthByteArray(data_ptr, data_size, present, _page_plain);
        } else {
          const std::string& pt = target_col->physical_type;
          const size_t width = pt == "fixed_len_byte_array" ? (size_t)target_col->type_length
                               : (pt == "int32" || pt == "float32") ? 4 : 8;
          _page_plain.resize_uninit((size_t)present * width);
          encoding_error =
              page_header.encoding == 9
                  ? DecodeByteStreamSplit(data_ptr, data_size, present, width, _page_plain.data())
                  : DecodeAlp(data_ptr, data_size, present, width, _page_plain.data());
        }
        if (!encoding_error.empty()) {
          result.error_message = "column '" + target_col->name + "': " + encoding_error;
          return;
        }
        data_ptr = _page_plain.data();
        data_size = _page_plain.size();
        page_header.encoding = 0;
      }

      const uint8_t *data_end = data_ptr + data_size;

      // ── Page search (docs/PARQUET_PAGE_SEARCH_DESIGN.md §3, §4) ──────────
      // Decide each PRESENT value of the page from its raw bytes (PLAIN) or its
      // dictionary code (dict-encoded), then fold the verdicts into a per-row
      // selection ANDed with the row mask. A page with no passing row is
      // dropped here — its def levels are taken back out and nothing is
      // copied. Otherwise the selection drives the existing selective decode.
      if (search_on) {
        const int32_t enc = page_header.encoding;
        const int32_t max_def = target_col->max_definition_level;
        int32_t pc = page_values;
        if (!def_levels.empty()) {
          pc = 0;
          for (int32_t dl : def_levels) pc += (dl == max_def);
        }
        bool evaluated = false;
        bool whole_by_probe = false;   // the prefix probe kept the page whole
        constexpr uint64_t kSearchKeepWholeDenom = 64;   // a page is kept whole above 1/64 of its rows passing
        if (enc == 0 && search_str_on) {
          // Kinds 1..3: a page most of whose first values pass is kept whole, as
          // the integer probe below does; the scan's filter decides its rows.
          constexpr int32_t kProbeStrings = 64;
          if (!search_mask_only && skip_pred->kind <= 3 && pc > kProbeStrings) {
            mark_passing(data_ptr, data_size, (uint32_t)kProbeStrings, _page_vpass);
            whole_by_probe =
                count_set_bytes(_page_vpass.data(), (size_t)kProbeStrings) * 2 > (size_t)kProbeStrings;
          }
          if (!whole_by_probe) mark_passing(data_ptr, data_size, (uint32_t)pc, _page_vpass);
          evaluated = true;
        } else if (enc == 0 && search_int_on) {
          // A PLAIN page in a dictionary-encoded chunk (the writer's dictionary
          // spilled): its values are not in the dictionary, so each is tested.
          const size_t width = result.type == "int32" ? 4 : 8;
          if (data_size < (size_t)pc * width) {
            result.error_message = "column '" + target_col->name +
                "': PLAIN page at row " + std::to_string(total_collected) + " holds " +
                std::to_string(data_size / width) + " values for " + std::to_string(pc) +
                " present rows";
            return;
          }
          _page_vpass.resize((size_t)pc);
          for (int32_t v = 0; v < pc; ++v) {
            int64_t val;
            if (width == 4) {
              int32_t raw;
              std::memcpy(&raw, data_ptr + (size_t)v * 4, 4);
              val = result.is_unsigned ? (int64_t)(uint32_t)raw : (int64_t)raw;
            } else {
              std::memcpy(&val, data_ptr + (size_t)v * 8, 8);
            }
            _page_vpass[v] = int_value_pass(val);
          }
          evaluated = true;
        } else if ((enc == 2 || enc == 8) && dict_size > 0 && entry_pass_ready &&
                   entry_pass_count < entry_pass.size()) {
          // Codes: 1 byte bit width, then RLE/bit-packed with no length prefix.
          // Verdicts come straight off the stream: an RLE run is one lookup and
          // a fill, a bit-packed group is unpacked and looked up per code.
          if (data_size < 1) {
            result.error_message = "column '" + target_col->name +
                "': dictionary-encoded page at row " + std::to_string(total_collected) +
                " has no code stream";
            return;
          }
          const int bw = (int)data_ptr[0];
          _page_vpass.resize((size_t)pc);
          uint32_t bad_code = 0;
          // Integer search: probe the page's first values before walking all of
          // it. A page most of whose rows pass is kept whole (the gate below),
          // and knowing that from a prefix costs a fraction of the page: on a
          // bit-packed page the full walk unpacks every code only to keep every
          // row (measured 2026-10-24: +15% on a 55%-pass predicate with the
          // full walk). The probe is pruning-only: a page whose prefix passes
          // but whose tail fails merely keeps rows the scan's filter then drops.
          // 512: at 4096 the probe alone cost 1-5% on bit-packed pages that keep
          // every row (x86, 2026-10-24); 512 values still decide a 1/64 gate.
          constexpr int32_t kProbeValues = 512;
          if (search_int_on && pc > kProbeValues) {
            long long probe_runs = 0, probe_unpacked = 0;
            const int32_t probed = DecodeRLEBitPackedVerdicts(
                data_ptr + 1, data_size - 1, kProbeValues, bw, entry_pass.data(),
                (uint32_t)entry_pass.size(), _page_vpass.data(), &bad_code,
                &probe_runs, &probe_unpacked);
            if (probed == kProbeValues &&
                (uint64_t)count_set_bytes(_page_vpass.data(), (size_t)kProbeValues) * kSearchKeepWholeDenom >
                    (uint64_t)kProbeValues) {
              whole_by_probe = true;
              _ps_runs += probe_runs;
              _ps_unpacked += probe_unpacked;
            }
            // A short or malformed prefix is reported by the full walk below.
          }
          const int32_t got = whole_by_probe ? pc : DecodeRLEBitPackedVerdicts(
              data_ptr + 1, data_size - 1, pc, bw, entry_pass.data(),
              (uint32_t)entry_pass.size(), _page_vpass.data(), &bad_code,
              &_ps_runs, &_ps_unpacked);
          if (got == -2) {
            result.error_message = "column '" + target_col->name +
                "': dictionary code " + std::to_string(bad_code) +
                " in the page at row " + std::to_string(total_collected) +
                " is outside the " + std::to_string(entry_pass.size()) +
                "-entry dictionary";
            return;
          }
          if (got != pc) {
            result.error_message = "column '" + target_col->name +
                "': dictionary code stream of the page at row " +
                std::to_string(total_collected) + " ends before its " +
                std::to_string(pc) + " values";
            return;
          }
          evaluated = true;
        } else if (enc == 7 || enc == 5) {
          // DELTA_BYTE_ARRAY (front-coded) / DELTA_BINARY_PACKED: not evaluated
          // raw; the page keeps every row and the scan's filter decides them.
          ++_ps_fallthrough;
        }
        if (search_mask_only && !evaluated) {
          // Every row must be decided here. A dictionary page every entry of
          // which passes is (only its nulls fail); any other page is not, and the
          // column holds nothing: the caller decodes it again without mask_only.
          if ((enc == 2 || enc == 8) && dict_size > 0 && entry_pass_ready &&
              entry_pass_count == entry_pass.size()) {
            _page_vpass.assign((size_t)pc, 1);
            evaluated = true;
          } else {
            search->decided = false;
            result.success = true;
            return;
          }
        }
        if (evaluated) {
          // The per-row selection. Every path here is a straight pass over
          // 0/1 bytes with no data-dependent branch: this runs once per row of
          // every searched page (ClickBench Q01: 70M rows a query), and the
          // branchy form of it was 22% of the query's CPU (profile 2026-10-24).
          uint8_t* sel = nullptr;
          int32_t n;
          if (whole_by_probe) {
            // Kept whole from the prefix: no selection is built; every row of
            // the page is emitted (under the page mask, as without the search).
            n = page_values;
          } else if (def_levels.empty() && page_sel_mask == nullptr) {
            // Required column (or all-present page), no mask: the verdicts ARE
            // the selection — no copy.
            sel = _page_vpass.data();
            n = count_set_bytes(sel, (size_t)page_values);
          } else {
            _page_search_sel.resize((size_t)page_values);
            sel = _page_search_sel.data();
            if (def_levels.empty()) {
              const uint8_t* vp = _page_vpass.data();
              for (int32_t i = 0; i < page_values; ++i) sel[i] = vp[i] & page_sel_mask[i];
            } else {
              // A null row reads verdict slot vi without advancing, then masks
              // it out; the slot it reads is the next present row's, or one
              // past the last when the page ends in nulls — so the buffer
              // holds one spare slot (its value never reaches `sel`).
              if (_page_vpass.size() < (size_t)pc + 1) _page_vpass.resize((size_t)pc + 1);
              const uint8_t* vp = _page_vpass.data();
              int32_t vi = 0;
              if (page_sel_mask != nullptr) {
                for (int32_t i = 0; i < page_values; ++i) {
                  const uint8_t present = def_levels[i] == max_def;
                  sel[i] = present & vp[vi] & page_sel_mask[i];
                  vi += present;
                }
              } else {
                for (int32_t i = 0; i < page_values; ++i) {
                  const uint8_t present = def_levels[i] == max_def;
                  sel[i] = present & vp[vi];
                  vi += present;
                }
              }
            }
            n = count_set_bytes(sel, (size_t)page_values);
          }
          // Integer search: a page more than a 64th of whose rows pass is kept
          // WHOLE. Selecting rows costs per survivor AND per bit-packed group
          // holding one (the selective code walk unpacks every such group, on
          // x86 with the scalar unpacker), so it pays only when survivors are
          // rare; a kept-whole page decodes as without the search and the
          // scan's filter decides its rows. Measured 2026-10-24: ungated, a
          // 55%-pass predicate cost 1.33x and an 18%-pass one 1.09x (Mac); at
          // an eighth the 18%-pass case still cost 1.11x on x86 from its 15%
          // of selective pages, while ClickBench Q01 (0.9% pass) won. Strings
          // are not gated: the string decode is the expensive part, so dropping
          // any row pays.
          const bool keep_whole =
              whole_by_probe ||
              (search_int_on && n > 0 && (uint64_t)n * kSearchKeepWholeDenom > (uint64_t)page_values);
          ++_ps_pages;
          _ps_rows_in += page_values;
          _ps_rows_out += keep_whole ? page_values : n;
          if (keep_whole) ++_ps_whole;
          if (n == 0) {
            // Take this page's def levels back out: it emits nothing.
            if (page_all_present) {
              deferred_all_present_rows -= page_values;
            } else if (!def_levels.empty()) {
              all_def_levels.resize_uninit(all_def_levels.size() - (size_t)page_values);
            }
            ++_ps_discarded;
            search_mask_start();   // its rows stay 0
            total_collected += page_values;
            cursor = compressed_data + compressed_size;
            continue;
          }
          if (n < page_values && !keep_whole) {
            page_selective = true;
            page_sel_rows  = n;
            page_sel_mask  = sel;
          }
        }
      }
      if (search_mask_only) {
        // The verdict is all the caller wants: no value of this page is decoded.
        search_mark_rows(total_collected, page_values, page_selective ? page_sel_mask : nullptr);
        total_collected += page_values;
        cursor = compressed_data + compressed_size;
        continue;
      }

      // sel_mode: compact this page's def levels to the selected rows and build
      // the per-PRESENT-value selection the value decoders consume.
      const uint8_t* page_vsel = nullptr;
      if (page_selective) {
        const int32_t max_def = target_col->max_definition_level;
        if (page_all_present) {
          // Deferred rows count toward the emitted column: only the selected ones.
          deferred_all_present_rows -= (page_values - page_sel_rows);
          page_vsel = page_sel_mask;
        } else if (def_levels.empty()) {
          page_vsel = page_sel_mask;  // required column: value i == row i
        } else {
          _page_vsel.clear();
          _page_vsel.reserve((size_t)page_values);
          const size_t tail = all_def_levels.size() - (size_t)page_values;
          size_t w = tail;
          for (int32_t i = 0; i < page_values; ++i) {
            const int32_t dl = def_levels[i];
            if (dl == max_def) _page_vsel.push_back(page_sel_mask[i]);
            if (page_sel_mask[i]) all_def_levels[w++] = dl;
          }
          all_def_levels.resize_uninit(w);   // shrink only
          page_vsel = _page_vsel.data();
        }
      }

      // Compute the number of present (non-null) values in this page.
      // The value stream only contains entries for present slots; null slots
      // are represented solely in the validity bitmap built from def_levels.
      // An empty def_levels means every slot is present: either the column is
      // required (levels never decoded) or this page took the all-present fast
      // path (levels proven constant, never expanded). Both give page_values. A
      // page that went to vector_rows is neither: page_present is its own count.
      int32_t present_count = page_present;  // default: all values present
      if (!def_levels.empty()) {
        int32_t max_def = target_col->max_definition_level;
        present_count = 0;
        for (int32_t dl : def_levels)
          if (dl == max_def) ++present_count;
      }

      // Step 4: Decode page values
      bool encoding_requires_dictionary =
          (page_header.encoding == 2 || page_header.encoding == 8);
      bool page_uses_dictionary = encoding_requires_dictionary && dict_size > 0;

      // Some writers emit dictionary-encoded nullable pages where every row is
      // null: dictionary page has 0 entries and present_count is 0.
      // This is valid because no dictionary indices are consumed.
      if (encoding_requires_dictionary && dict_size == 0 && present_count > 0) {
        return FailDecode(result, "dictionary-encoded page in a column chunk with no dictionary entries");
      }

      if (page_uses_dictionary) {
        // On-disk layout: 1 byte bit_width, then RLE/bit-packed indices with no
        // length prefix.  Read bit_width and decode directly — no synthetic copy.
        // A page with no present values may hold no code stream at all.
        int bit_width = 0;
        if (data_size > 0) {
          bit_width = (int)data_ptr[0];
          data_ptr++;
          data_size--;
        } else if (present_count > 0) {
          return FailDecode(result, "dictionary-encoded page has no code stream");
        }

        RUGO_TEL_START(_vx_t0);

        if (rle_path) {
          // ── Skip-dense RLE path ──────────────────────────────────────────
          // Decode RLE/bit-packed indices directly into per-page run arrays
          // (no O(N) dense intermediate).  For each run, resolve the dict code
          // to the actual value in C++ and accumulate with page-boundary merge.
          draken::AppendBuffer<int32_t> run_codes, run_counts;
          { RUGO_TEL_START(_rle_t0);
            int32_t decoded = DecodeRLEBitPackedIndicesToRuns(
                data_ptr, data_size, present_count, bit_width, run_codes, run_counts);
            RUGO_TEL_ACCUM(result.stats.rle_ns, _rle_t0);
            if (decoded != present_count)
              return FailDecode(result, "page holds fewer dictionary codes than present values"); }

          if (int64_dict_mode) {
            const int32_t dict_sz = (int32_t)result.dict_int64_values.size();
            for (size_t r = 0; r < run_codes.size(); ++r) {
              const int32_t code = run_codes[r];
              if (code < 0 || code >= dict_sz) return FailDecode(result, "dictionary code out of range");
              const int64_t val = result.dict_int64_values[code];
              const int32_t cnt = run_counts[r];
              if (!result.rle_int64_values.empty() &&
                  result.rle_int64_values.back() == val) {
                result.rle_run_lengths.back() += cnt;  // page-boundary merge
              } else {
                result.rle_int64_values.push_back(val);
                result.rle_run_lengths.push_back(cnt);
              }
            }
          } else if (int32_dict_mode) {
            // Widen int32 → int64 in C++ to simplify the Cython binding. E33: an
            // unsigned column must zero-extend, not sign-extend, or a value with
            // the high bit set (e.g. a genuine UINT32 > INT32_MAX) corrupts to
            // negative. rle_int64_values stays the internal 64-bit holding buffer
            // either way — the consumer narrows back to the declared UINT8/16/32
            // width (result.int_bit_width) when tagging the final Draken vector.
            const int32_t dict_sz = (int32_t)result.dict_int32_values.size();
            for (size_t r = 0; r < run_codes.size(); ++r) {
              const int32_t code = run_codes[r];
              if (code < 0 || code >= dict_sz) return FailDecode(result, "dictionary code out of range");
              const int64_t val = result.is_unsigned
                  ? (int64_t)(uint32_t)result.dict_int32_values[code]
                  : (int64_t)result.dict_int32_values[code];
              const int32_t cnt = run_counts[r];
              if (!result.rle_int64_values.empty() &&
                  result.rle_int64_values.back() == val) {
                result.rle_run_lengths.back() += cnt;
              } else {
                result.rle_int64_values.push_back(val);
                result.rle_run_lengths.push_back(cnt);
              }
            }
          } else if (float64_dict_mode) {
            const int32_t dict_sz = (int32_t)result.dict_float64_values.size();
            for (size_t r = 0; r < run_codes.size(); ++r) {
              const int32_t code = run_codes[r];
              if (code < 0 || code >= dict_sz) return FailDecode(result, "dictionary code out of range");
              const double  val  = result.dict_float64_values[code];
              const int32_t cnt  = run_counts[r];
              if (!result.rle_float64_values.empty() &&
                  result.rle_float64_values.back() == val) {
                result.rle_run_lengths.back() += cnt;
              } else {
                result.rle_float64_values.push_back(val);
                result.rle_run_lengths.push_back(cnt);
              }
            }
          } else if (float32_dict_mode) {
            // Widen float32 → float64 in C++ to simplify the Cython binding.
            const int32_t dict_sz = (int32_t)result.dict_float32_values.size();
            for (size_t r = 0; r < run_codes.size(); ++r) {
              const int32_t code = run_codes[r];
              if (code < 0 || code >= dict_sz) return FailDecode(result, "dictionary code out of range");
              const double  val  = (double)result.dict_float32_values[code];
              const int32_t cnt  = run_counts[r];
              if (!result.rle_float64_values.empty() &&
                  result.rle_float64_values.back() == val) {
                result.rle_run_lengths.back() += cnt;
              } else {
                result.rle_float64_values.push_back(val);
                result.rle_run_lengths.push_back(cnt);
              }
            }
          }
          result.rle_total_length += (size_t)present_count;

        } else {
          // ── Dense path: nullable columns or non-RLE-mode dict types ─────
          draken::AppendBuffer<int32_t>& indices = _page_dict_indices;  // chunk-scoped; cleared by the decoder
          // One pass (docs/PARQUET_PACKED_CODES_ONE_PASS_DESIGN.md §3b): an
          // all-present page of a nullable dict column is positional, so its
          // codes decode straight into dict_codes_array at code_width — no int32
          // index buffer, no per-row scatter, one bounds check per page. Pages
          // with nulls (def levels expanded) and selective decode keep the
          // two-pass path below. `indices` stays untouched: every consumer below
          // skips it while dict_codes_array is in use.
          if (!result.dict_codes_array.empty() && page_uses_dictionary &&
              page_all_present && page_vsel == nullptr) {
            if (present_count != page_values) {
              result.error_message = "column '" + target_col->name +
                  "': all-present dictionary page has " + std::to_string(present_count) +
                  " values for " + std::to_string(page_values) + " rows";
              return;
            }
            const size_t code_width = result.code_width;
            if ((size_t)(total_emitted + page_values) * code_width >
                result.dict_codes_array.size()) {
              result.error_message = "column '" + target_col->name +
                  "': dictionary page at row " + std::to_string(total_collected) +
                  " runs past the column chunk's " +
                  std::to_string(result.dict_codes_array.size() / code_width) + " rows";
              return;
            }
            uint32_t max_code = 0;
            RUGO_TEL_START(_rle_t0);
            const int32_t decoded = DecodeRLEBitPackedCodesPacked(
                data_ptr, data_size, present_count, bit_width,
                result.dict_codes_array.data() + (size_t)total_emitted * code_width,
                result.code_width, &max_code);
            RUGO_TEL_ACCUM(result.stats.rle_ns, _rle_t0);
            if (decoded != present_count) {
              result.error_message = "column '" + target_col->name +
                  "': dictionary code stream of the page at row " +
                  std::to_string(total_collected) + " ends before its " +
                  std::to_string(present_count) + " values";
              return;
            }
            if (present_count > 0 && max_code >= (uint32_t)dict_size) {
              result.error_message = "column '" + target_col->name +
                  "': dictionary code " + std::to_string(max_code) +
                  " in the page at row " + std::to_string(total_collected) +
                  " is outside the " + std::to_string(dict_size) + "-entry dictionary";
              return;
            }
          } else {
            { RUGO_TEL_START(_rle_t0);
              // sel_mode: only the selected codes land in `indices`; everything
              // below then gathers / appends survivors only.
              int32_t decoded = page_vsel != nullptr
                  ? DecodeRLEBitPackedIndicesSelected(
                        data_ptr, data_size, present_count, bit_width, page_vsel, indices)
                  : DecodeRLEBitPackedIndicesNoPrefix(
                        data_ptr, data_size, present_count, bit_width, indices);
              RUGO_TEL_ACCUM(result.stats.rle_ns, _rle_t0);
              if (decoded != present_count) {
                return FailDecode(result, "page holds fewer dictionary codes than present values"); } }

            // Compacted dictionary: the page's codes are in dictionary order;
            // every surviving code must land on a passing entry.
            if (!dict_remap.empty()) {
              const uint32_t nmap = static_cast<uint32_t>(dict_remap.size());
              for (size_t q = 0; q < indices.size(); ++q) {
                const int32_t c = indices[q];
                if (c < 0 || static_cast<uint32_t>(c) >= nmap ||
                    dict_remap[static_cast<uint32_t>(c)] == UINT32_MAX) {
                  result.error_message = "column '" + target_col->name +
                      "': dictionary code " + std::to_string(c) +
                      " survived the page search but its entry did not pass";
                  return;
                }
                indices[q] = static_cast<int32_t>(dict_remap[static_cast<uint32_t>(c)]);
              }
            }

            // ── Scatter packed codes for nullable dict columns ──
            if (!result.dict_codes_array.empty() && page_uses_dictionary &&
                page_vsel != nullptr) {
              // Selective page (page search): `indices` holds the codes of the
              // SELECTED present values, in order, and the array is positional by
              // emitted row. An all-present page's survivors are consecutive from
              // total_emitted — one store per survivor, nothing per row. A page
              // with nulls interleaves its selected null rows (zero placeholder,
              // already there) with the selected present ones.
              const int32_t max_def = target_col->max_definition_level;
              const int32_t row_offset = total_emitted;
              if ((size_t)(total_emitted + page_sel_rows) * result.code_width >
                  result.dict_codes_array.size()) {
                result.error_message = "column '" + target_col->name +
                    "': selected rows of the page at row " + std::to_string(total_collected) +
                    " run past the column chunk's " +
                    std::to_string(result.dict_codes_array.size() / result.code_width) + " rows";
                return;
              }
              if (page_all_present || def_levels.empty()) {
                if ((int32_t)indices.size() != page_sel_rows) {
                  result.error_message = "column '" + target_col->name +
                      "': page at row " + std::to_string(total_collected) + " selected " +
                      std::to_string(page_sel_rows) + " rows but decoded " +
                      std::to_string(indices.size()) + " codes";
                  return;
                }
                for (int32_t k = 0; k < page_sel_rows; ++k) {
                  const int32_t code = indices[k];
                  if (code < 0 || code >= (int32_t)dict_size)
                    return FailDecode(result, "dictionary code out of range");
                  WritePackedCode(result.dict_codes_array.data(), row_offset + k,
                                  code, result.code_width);
                }
              } else {
                int32_t code_idx = 0, out = 0;
                for (int32_t i = 0; i < page_values && i < (int32_t)def_levels.size(); ++i) {
                  if (!page_sel_mask[i]) continue;
                  if (def_levels[i] == max_def) {
                    if (code_idx >= (int32_t)indices.size())
                      return FailDecode(result, "page holds fewer dictionary codes than present values");
                    const int32_t code = indices[code_idx++];
                    if (code < 0 || code >= (int32_t)dict_size)
                      return FailDecode(result, "dictionary code out of range");
                    WritePackedCode(result.dict_codes_array.data(), row_offset + out,
                                    code, result.code_width);
                  }
                  ++out;
                }
                if (out != page_sel_rows || code_idx != (int32_t)indices.size()) {
                  result.error_message = "column '" + target_col->name +
                      "': page at row " + std::to_string(total_collected) +
                      " selected rows and decoded codes disagree";
                  return;
                }
              }
            } else if (!result.dict_codes_array.empty() && page_uses_dictionary) {
              // Scatter sparse indices into full-width packed codes array
              if (indices.size() != (size_t)present_count)
                return FailDecode(result, "page holds fewer dictionary codes than present values");
              int32_t max_def = target_col->max_definition_level;
              int32_t code_idx = 0;
              int32_t row_offset = total_emitted;

              if (page_all_present) {
                // Fast-path page: def_levels was never expanded, and every slot
                // is present, so the value stream is positional — code_idx == i.
                // Walking the (empty) def_levels here would scatter NOTHING and
                // leave every code at its zero placeholder.
                if ((int32_t)indices.size() < page_values)
                  return FailDecode(result, "page holds fewer dictionary codes than present values");
                for (int32_t i = 0; i < page_values; ++i) {
                  int32_t code = indices[i];
                  if (code < 0 || code >= (int32_t)dict_size)
                    return FailDecode(result, "dictionary code out of range");
                  WritePackedCode(result.dict_codes_array.data(), row_offset + i,
                                 code, result.code_width);
                }
              } else {
              for (int32_t i = 0; i < page_values && i < (int32_t)def_levels.size(); ++i) {
                if (def_levels[i] == max_def) {
                  if (code_idx >= (int32_t)indices.size())
                    return FailDecode(result, "page holds fewer dictionary codes than present values");
                  int32_t code = indices[code_idx++];
                  if (code < 0 || code >= (int32_t)dict_size)
                    return FailDecode(result, "dictionary code out of range");
                  WritePackedCode(result.dict_codes_array.data(), row_offset + i,
                                 code, result.code_width);
                }
                // Null rows already zero-initialized
              }
              }
            }
          }

          // ── Tier 1B helper: batch bounds-check + insert for dict indices ──
          // Hoists the per-element range check into a single min/max scan
          // (auto-vectorizable), then uses bulk insert instead of push_back.
          auto batch_append_dict_indices = [&](const draken::AppendBuffer<int32_t>& idx_vec,
                                               int32_t dict_sz) -> bool {
            if (idx_vec.empty()) return true;
            int32_t lo = idx_vec[0], hi = idx_vec[0];
            for (size_t i = 1; i < idx_vec.size(); ++i) {
              int32_t v = idx_vec[i];
              if (v < lo) lo = v;
              if (v > hi) hi = v;
            }
            if (lo < 0 || hi >= dict_sz) return false;
            result.dict_indices.append(idx_vec.data(), idx_vec.size());
            return true;
          };

          // ── Tier 2A helper: validate indices then SIMD gather ──
          // Validates all indices upfront (min/max scan), then uses SIMD gather
          // if available, with scalar fallback.
          auto validate_and_gather_int32 = [&](const draken::AppendBuffer<int32_t>& idx_vec,
                                               draken::AppendBuffer<int32_t>& result_vec) -> bool {
            if (idx_vec.empty()) return true;
            int32_t lo = idx_vec[0], hi = idx_vec[0];
            for (size_t i = 1; i < idx_vec.size(); ++i) {
              int32_t v = idx_vec[i];
              if (v < lo) lo = v;
              if (v > hi) hi = v;
            }
            if (lo < 0 || hi >= (int32_t)result.dict_int32_values.size()) return false;
            parquet_simd::gather_int32(result.dict_int32_values.data(), idx_vec.data(), idx_vec.size(), result_vec);
            return true;
          };

          auto validate_and_gather_int64 = [&](const draken::AppendBuffer<int32_t>& idx_vec,
                                               draken::AppendBuffer<int64_t>& result_vec) -> bool {
            if (idx_vec.empty()) return true;
            int32_t lo = idx_vec[0], hi = idx_vec[0];
            for (size_t i = 1; i < idx_vec.size(); ++i) {
              int32_t v = idx_vec[i];
              if (v < lo) lo = v;
              if (v > hi) hi = v;
            }
            if (lo < 0 || hi >= (int32_t)result.dict_int64_values.size()) return false;
            parquet_simd::gather_int64(result.dict_int64_values.data(), idx_vec.data(), idx_vec.size(), result_vec);
            return true;
          };

          auto validate_and_gather_float32 = [&](const draken::AppendBuffer<int32_t>& idx_vec,
                                                 draken::AppendBuffer<float>& result_vec) -> bool {
            if (idx_vec.empty()) return true;
            int32_t lo = idx_vec[0], hi = idx_vec[0];
            for (size_t i = 1; i < idx_vec.size(); ++i) {
              int32_t v = idx_vec[i];
              if (v < lo) lo = v;
              if (v > hi) hi = v;
            }
            if (lo < 0 || hi >= (int32_t)result.dict_float32_values.size()) return false;
            parquet_simd::gather_float32(result.dict_float32_values.data(), idx_vec.data(), idx_vec.size(), result_vec);
            return true;
          };

          auto validate_and_gather_float64 = [&](const draken::AppendBuffer<int32_t>& idx_vec,
                                                 draken::AppendBuffer<double>& result_vec) -> bool {
            if (idx_vec.empty()) return true;
            int32_t lo = idx_vec[0], hi = idx_vec[0];
            for (size_t i = 1; i < idx_vec.size(); ++i) {
              int32_t v = idx_vec[i];
              if (v < lo) lo = v;
              if (v > hi) hi = v;
            }
            if (lo < 0 || hi >= (int32_t)result.dict_float64_values.size()) return false;
            parquet_simd::gather_float64(result.dict_float64_values.data(), idx_vec.data(), idx_vec.size(), result_vec);
            return true;
          };

          if (result.type == "int32") {
            if (!result.dict_codes_array.empty()) {
              // Codes already scattered into dict_codes_array; dict-only output.
            } else if (int32_dict_mode) {
              if (!batch_append_dict_indices(indices, (int32_t)result.dict_int32_values.size()))
                return FailDecode(result, "dictionary code out of range");
            } else {
              if (result.ext_int32) {
                int32_t lo = indices.empty() ? 0 : indices[0];
                int32_t hi = lo;
                for (int32_t idx : indices) {
                  if (idx < lo) lo = idx;
                  if (idx > hi) hi = idx;
                }
                if (lo < 0 || hi >= (int32_t)result.dict_int32_values.size())
                  return FailDecode(result, "dictionary code out of range");
                size_t n = indices.size();
                for (size_t i = 0; i < n; ++i)
                  result.ext_int32[result.ext_written + i] = result.dict_int32_values[indices[i]];
                result.ext_written += n;
              } else {
                if (!validate_and_gather_int32(indices, result.int32_values))
                  return FailDecode(result, "dictionary code out of range");
              }
            }
          } else if (result.type == "int64") {
            if (!result.dict_codes_array.empty()) {
              // Codes already scattered into dict_codes_array; dict-only output.
            } else if (int64_dict_mode) {
              if (!batch_append_dict_indices(indices, (int32_t)result.dict_int64_values.size()))
                return FailDecode(result, "dictionary code out of range");
            } else {
              if (result.ext_int64) {
                int32_t lo = indices.empty() ? 0 : indices[0];
                int32_t hi = lo;
                for (int32_t idx : indices) {
                  if (idx < lo) lo = idx;
                  if (idx > hi) hi = idx;
                }
                if (lo < 0 || hi >= (int32_t)result.dict_int64_values.size())
                  return FailDecode(result, "dictionary code out of range");
                size_t n = indices.size();
                for (size_t i = 0; i < n; ++i)
                  result.ext_int64[result.ext_written + i] = result.dict_int64_values[indices[i]];
                result.ext_written += n;
              } else {
                if (!validate_and_gather_int64(indices, result.int64_values))
                  return FailDecode(result, "dictionary code out of range");
              }
            }
          } else if (result.type == "byte_array") {
            if (result.dict_codes_array.empty()) {
              // Only append to dict_indices if not using packed codes
              if (!batch_append_dict_indices(indices, (int32_t)result.string_dict_lens.size()))
                return FailDecode(result, "dictionary code out of range");
            }
          } else if (result.type == "float32") {
            if (!result.dict_codes_array.empty()) {
              // Codes already scattered into dict_codes_array; dict-only output.
            } else if (float32_dict_mode) {
              if (!batch_append_dict_indices(indices, (int32_t)result.dict_float32_values.size()))
                return FailDecode(result, "dictionary code out of range");
            } else {
              if (result.ext_float32) {
                int32_t lo = indices.empty() ? 0 : indices[0];
                int32_t hi = lo;
                for (int32_t idx : indices) {
                  if (idx < lo) lo = idx;
                  if (idx > hi) hi = idx;
                }
                if (lo < 0 || hi >= (int32_t)result.dict_float32_values.size())
                  return FailDecode(result, "dictionary code out of range");
                size_t n = indices.size();
                for (size_t i = 0; i < n; ++i)
                  result.ext_float32[result.ext_written + i] = result.dict_float32_values[indices[i]];
                result.ext_written += n;
              } else {
                if (!validate_and_gather_float32(indices, result.float32_values))
                  return FailDecode(result, "dictionary code out of range");
              }
            }
          } else if (result.type == "float64") {
            if (!result.dict_codes_array.empty()) {
              // Codes already scattered into dict_codes_array; dict-only output.
            } else if (float64_dict_mode) {
              if (!batch_append_dict_indices(indices, (int32_t)result.dict_float64_values.size()))
                return FailDecode(result, "dictionary code out of range");
            } else {
              if (result.ext_float64) {
                int32_t lo = indices.empty() ? 0 : indices[0];
                int32_t hi = lo;
                for (int32_t idx : indices) {
                  if (idx < lo) lo = idx;
                  if (idx > hi) hi = idx;
                }
                if (lo < 0 || hi >= (int32_t)result.dict_float64_values.size())
                  return FailDecode(result, "dictionary code out of range");
                size_t n = indices.size();
                for (size_t i = 0; i < n; ++i)
                  result.ext_float64[result.ext_written + i] = result.dict_float64_values[indices[i]];
                result.ext_written += n;
              } else {
                if (!validate_and_gather_float64(indices, result.float64_values))
                  return FailDecode(result, "dictionary code out of range");
              }
            }
          } else if (result.type == "int128") {
            // DECIMAL128 dict. Nullable columns scatter codes into dict_codes_array
            // (handled generically above); non-nullable columns keep per-row lookup
            // indices in dict_indices. int128 never resolves to a values buffer here
            // (no int128 gather path) — the pxi resolves code → dict_int128_values.
            if (!result.dict_codes_array.empty()) {
              // Codes already scattered into dict_codes_array; dict-only output.
            } else if (int128_dict_mode) {
              if (!batch_append_dict_indices(indices, (int32_t)result.dict_int128_values.size()))
                return FailDecode(result, "dictionary code out of range");
            }
          }
        }  // end dense path

        RUGO_TEL_ACCUM(result.stats.val_expand_ns, _vx_t0);

      } else {
        // PLAIN or DELTA encoding
        int32_t page_encoding = page_header.encoding;

        // ── Mixed-encoding transition ──────────────────────────────────────
        // When a column starts with dict-encoded pages and then switches to
        // PLAIN/DELTA pages mid-chunk, the rle_path has already accumulated
        // runs into rle_*_values / rle_run_lengths. The PLAIN branch below
        // writes into dict_indices (or *_values), so materialize the rle_*
        // accumulation into the same dense form before continuing.
        if (rle_path && !result.rle_run_lengths.empty()) {
          // A mid-chunk switch to a PLAIN/DELTA page is the writer's verdict that
          // the column is too high-cardinality to dictionary-encode: standard
          // Parquet dictionary fallback is one-way per column chunk (all dict pages
          // precede all PLAIN pages). Honour that decision rather than re-deriving
          // it at read time — materialise the dict-encoded prefix decoded so far to
          // dense values, abandon the dictionary, and let the PLAIN branch below
          // append straight to the dense *_values buffers for the rest of the
          // chunk. We never re-intern a PLAIN page into a dictionary on read; the
          // page encoding already carries the write-time decision.
          //
          // This is the rle_path (max_definition_level == 0, non-nullable), so the
          // dense buffers are row-aligned with no null scatter and the serializer
          // takes the dense path once dict state is cleared. The nullable
          // (dict_codes_array) path is intentionally untouched: abandoning a packed
          // code array would require a def-level-aware gather back to dense.
          if ((int32_dict_mode || int64_dict_mode) &&
                     !result.rle_int64_values.empty()) {
            const size_t n_runs = result.rle_run_lengths.size();
            if (int32_dict_mode) {
              result.int32_values.reserve(result.int32_values.size() +
                                          result.rle_total_length);
              for (size_t r = 0; r < n_runs; ++r) {
                const int32_t val = static_cast<int32_t>(result.rle_int64_values[r]);
                const int32_t cnt = result.rle_run_lengths[r];
                for (int32_t j = 0; j < cnt; ++j) result.int32_values.push_back(val);
              }
              result.dict_int32_values.clear();
              int32_dict_mode = false;
            } else {
              result.int64_values.reserve(result.int64_values.size() +
                                          result.rle_total_length);
              for (size_t r = 0; r < n_runs; ++r) {
                const int64_t val = result.rle_int64_values[r];
                const int32_t cnt = result.rle_run_lengths[r];
                for (int32_t j = 0; j < cnt; ++j) result.int64_values.push_back(val);
              }
              result.dict_int64_values.clear();
              int64_dict_mode = false;
            }
            result.rle_int64_values.clear();
          } else if ((float32_dict_mode || float64_dict_mode) &&
                     !result.rle_float64_values.empty()) {
            const size_t n_runs = result.rle_run_lengths.size();
            if (float32_dict_mode) {
              result.float32_values.reserve(result.float32_values.size() +
                                            result.rle_total_length);
              for (size_t r = 0; r < n_runs; ++r) {
                const float val = static_cast<float>(result.rle_float64_values[r]);
                const int32_t cnt = result.rle_run_lengths[r];
                for (int32_t j = 0; j < cnt; ++j) result.float32_values.push_back(val);
              }
              result.dict_float32_values.clear();
              float32_dict_mode = false;
            } else {
              result.float64_values.reserve(result.float64_values.size() +
                                            result.rle_total_length);
              for (size_t r = 0; r < n_runs; ++r) {
                const double  val = result.rle_float64_values[r];
                const int32_t cnt = result.rle_run_lengths[r];
                for (int32_t j = 0; j < cnt; ++j) result.float64_values.push_back(val);
              }
              result.dict_float64_values.clear();
              float64_dict_mode = false;
            }
            result.rle_float64_values.clear();
          }
          result.rle_run_lengths.clear();
          result.rle_total_length = 0;
        }
        // ──────────────────────────────────────────────────────────────────

        // ── Mixed-encoding transition (numeric dict codes) ─────────────────
        // Same verdict-honouring rule as the rle_path block above and the
        // byte_array transition below: a PLAIN/DELTA page in a dict-mode
        // chunk means the dictionary spilled — materialise the dict-coded
        // prefix to dense, drop the dictionary, and decode this and every
        // later page dense. See MaterializeDictPrefixToDense for the
        // container variants. Mutually exclusive with the rle_path block:
        // when that fired, the mode flags are already false.
        if (int32_dict_mode || int64_dict_mode || int128_dict_mode ||
            float32_dict_mode || float64_dict_mode) {
          // This walks all_def_levels positionally over the rows decoded so
          // far, so the deferred rows must be real before it runs. Only fires
          // on a mixed dict+PLAIN chunk, so materialising here costs nothing
          // on the common path.
          flush_deferred_def_levels();
          const int32_t _md = target_col->max_definition_level;
          bool _ok;
          if (int32_dict_mode) {
            _ok = MaterializeDictPrefixToDense(
                result.dict_int32_values, result.int32_values,
                result.dict_indices, result.dict_codes_array,
                result.code_width, all_def_levels, sel_mode ? total_emitted : total_collected, _md,
                total_needed);
            int32_dict_mode = false;
          } else if (int64_dict_mode) {
            _ok = MaterializeDictPrefixToDense(
                result.dict_int64_values, result.int64_values,
                result.dict_indices, result.dict_codes_array,
                result.code_width, all_def_levels, sel_mode ? total_emitted : total_collected, _md,
                total_needed);
            int64_dict_mode = false;
            if (_ok && fp16_raw) {
              // The dictionary prefix arrives BE sign-extended; the PLAIN pages that
              // follow append raw halves, so the prefix joins them as raw halves.
              const size_t _np = result.int64_values.size();
              result.fp16_values.resize_uninit(result.fp16_values.size() + _np);
              uint16_t* _dst = result.fp16_values.data() + result.fp16_values.size() - _np;
              for (size_t _k = 0; _k < _np; ++_k) {
                const uint16_t _be = (uint16_t)result.int64_values[_k];
                _dst[_k] = (uint16_t)((_be >> 8) | (_be << 8));
              }
              result.int64_values.clear();
            }
          } else if (int128_dict_mode) {
            _ok = MaterializeDictPrefixToDense(
                result.dict_int128_values, result.int128_values,
                result.dict_indices, result.dict_codes_array,
                result.code_width, all_def_levels, sel_mode ? total_emitted : total_collected, _md,
                total_needed);
            int128_dict_mode = false;
          } else if (float32_dict_mode) {
            _ok = MaterializeDictPrefixToDense(
                result.dict_float32_values, result.float32_values,
                result.dict_indices, result.dict_codes_array,
                result.code_width, all_def_levels, sel_mode ? total_emitted : total_collected, _md,
                total_needed);
            float32_dict_mode = false;
          } else {
            _ok = MaterializeDictPrefixToDense(
                result.dict_float64_values, result.float64_values,
                result.dict_indices, result.dict_codes_array,
                result.code_width, all_def_levels, sel_mode ? total_emitted : total_collected, _md,
                total_needed);
            float64_dict_mode = false;
          }
          // The (possibly sorted) dictionary no longer exists — the flag
          // must not survive to describe the dense output.
          result.dict_ordered = false;
          if (!_ok)
            return FailDecode(result, "dictionary rows could not be expanded to values at a switch to a PLAIN page");
        }
        // ──────────────────────────────────────────────────────────────────

        // A fixed-width page read value-by-value must hold every present value
        // it declares (shared with the parallel walk: FixedWidthPageTooShort).
        {
          const bool is_int = (result.type == "int32" || result.type == "int64");
          size_t width = 0;
          if (result.type == "int32" || result.type == "float32") width = 4;
          else if (result.type == "float64") width = 8;
          else if (result.type == "int64")
            width = int96_stride > 0 ? (size_t)int96_stride
                    : flba_byte_width > 0 ? (size_t)flba_byte_width : 8;
          else if (result.type == "int128") width = (size_t)flba_byte_width;
          const size_t value_bytes = (size_t)(data_end - data_ptr);
          if (width > 0 && !(is_int && page_encoding == 5) &&
              value_bytes < (size_t)present_count * width) {
            result.error_message = FixedWidthPageTooShort(present_count, value_bytes, width);
            return;
          }
        }

        // sel_mode: fixed-width PLAIN/DELTA values are appended whole for the
        // page and compacted to the selection immediately (cache-hot); strings
        // skip unselected values while reading (below).
        const size_t _sz_i32 = result.int32_values.size();
        const size_t _sz_i64 = result.int64_values.size();
        const size_t _sz_i128 = result.int128_values.size();
        const size_t _sz_f32 = result.float32_values.size();
        const size_t _sz_f64 = result.float64_values.size();
        const size_t _sz_bool = result.boolean_values.size();

        if (result.type == "int32") {
          if (result.ext_int32) {
            if (page_encoding == 5) {
              int32_t decoded = DecodeDeltaBinaryPacked(
                  data_ptr, data_size, present_count, result.ext_int32 + result.ext_written);
              if (decoded != present_count) {
                result.error_message = DeltaPageTooShort(decoded, present_count);
                return;
              }
              result.ext_written += decoded;
            } else {
              int32_t safe_count = std::min(present_count, (int32_t)((data_end - data_ptr) / 4));
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
              std::memcpy(result.ext_int32 + result.ext_written, data_ptr, safe_count * sizeof(int32_t));
#else
              int32_t* edst = result.ext_int32 + result.ext_written;
              for (int32_t i = 0; i < safe_count; i++) {
                *edst++ = ReadLE32(data_ptr + i * 4);
              }
#endif
              data_ptr += safe_count * 4;
              result.ext_written += safe_count;
            }
          } else {
            if (page_encoding == 5) {
              // int32_values is pre-reserved to the column's total row count
              // (see the pre-loop reserve above), so this resize never
              // reallocates in the success path — decode straight into the
              // grown tail instead of a temp vector + insert().
              size_t old_sz = result.int32_values.size();
              result.int32_values.resize_uninit(old_sz + present_count);
              int32_t decoded = DecodeDeltaBinaryPacked(
                  data_ptr, data_size, present_count, result.int32_values.data() + old_sz);
              if (decoded != present_count) {
                result.error_message = DeltaPageTooShort(decoded, present_count);
                result.int32_values.resize_uninit(old_sz);
                return;
              }
            } else {
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
              // LE bulk copy: on-disk int32 LE layout matches in-memory layout.
              int32_t safe_count = std::min(present_count, (int32_t)((data_end - data_ptr) / 4));
              size_t old_sz = result.int32_values.size();
              result.int32_values.resize_uninit(old_sz + safe_count);
              std::memcpy(result.int32_values.data() + old_sz, data_ptr, safe_count * sizeof(int32_t));
              data_ptr += safe_count * 4;
#else
              for (int32_t i = 0; i < present_count && data_ptr + 4 <= data_end; i++) {
                result.int32_values.push_back(ReadLE32(data_ptr));
                data_ptr += 4;
              }
#endif
            }
          }
        } else if (result.type == "int64") {
          if (result.ext_int64) {
            if (page_encoding == 5) {
              int32_t decoded = DecodeDeltaBinaryPacked(
                  data_ptr, data_size, present_count, result.ext_int64 + result.ext_written);
              if (decoded != present_count) {
                result.error_message = DeltaPageTooShort(decoded, present_count);
                return;
              }
              result.ext_written += decoded;
            } else if (int96_stride > 0) {
              int32_t safe_count = std::min(
                  present_count,
                  (int32_t)((data_end - data_ptr) / int96_stride));
              int64_t* edst = result.ext_int64 + result.ext_written;
              for (int32_t i = 0; i < safe_count; i++) {
                if (!Int96ToUnixNanos(data_ptr + i * int96_stride, edst + i)) {
                  result.error_message =
                      "int96 timestamp out of representable range at row " +
                      std::to_string(result.ext_written + i);
                  return;
                }
              }
              data_ptr += safe_count * int96_stride;
              result.ext_written += safe_count;
            } else if (flba_byte_width > 0) {
              int32_t safe_count = std::min(
                  present_count,
                  (int32_t)((data_end - data_ptr) / flba_byte_width));
              int64_t* edst = result.ext_int64 + result.ext_written;
              for (int32_t i = 0; i < safe_count; i++) {
                edst[i] = ReadBESignExt(data_ptr + i * flba_byte_width,
                                        flba_byte_width);
              }
              data_ptr += safe_count * flba_byte_width;
              result.ext_written += safe_count;
            } else {
              int32_t safe_count = std::min(present_count, (int32_t)((data_end - data_ptr) / 8));
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
              std::memcpy(result.ext_int64 + result.ext_written, data_ptr, safe_count * sizeof(int64_t));
#else
              int64_t* edst = result.ext_int64 + result.ext_written;
              for (int32_t i = 0; i < safe_count; i++) {
                *edst++ = ReadLE64(data_ptr + i * 8);
              }
#endif
              data_ptr += safe_count * 8;
              result.ext_written += safe_count;
            }
          } else {
            if (page_encoding == 5) {
              // int64_values is pre-reserved to the column's total row count
              // (see the pre-loop reserve above), so this resize never
              // reallocates in the success path — decode straight into the
              // grown tail instead of a temp vector + insert().
              size_t old_sz = result.int64_values.size();
              result.int64_values.resize_uninit(old_sz + present_count);
              int32_t decoded = DecodeDeltaBinaryPacked(
                  data_ptr, data_size, present_count, result.int64_values.data() + old_sz);
              if (decoded != present_count) {
                result.error_message = DeltaPageTooShort(decoded, present_count);
                result.int64_values.resize_uninit(old_sz);
                return;
              }
            } else if (int96_stride > 0) {
              int32_t safe_count = std::min(
                  present_count,
                  (int32_t)((data_end - data_ptr) / int96_stride));
              size_t old_sz = result.int64_values.size();
              result.int64_values.resize_uninit(old_sz + safe_count);
              int64_t* dst = result.int64_values.data() + old_sz;
              for (int32_t i = 0; i < safe_count; i++) {
                if (!Int96ToUnixNanos(data_ptr + i * int96_stride, dst + i)) {
                  result.error_message =
                      "int96 timestamp out of representable range at row " +
                      std::to_string(old_sz + i);
                  result.int64_values.resize_uninit(old_sz);
                  return;
                }
              }
              data_ptr += safe_count * int96_stride;
            } else if (fp16_raw) {
              // FLBA(2) FLOAT16: the page's values are one contiguous run of
              // little-endian halves (present elements only).
              int32_t safe_count = std::min(present_count, (int32_t)((data_end - data_ptr) / 2));
              size_t old_sz = result.fp16_values.size();
              result.fp16_values.resize_uninit(old_sz + safe_count);
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
              std::memcpy(result.fp16_values.data() + old_sz, data_ptr, (size_t)safe_count * 2u);
#else
              uint16_t* dst = result.fp16_values.data() + old_sz;
              for (int32_t i = 0; i < safe_count; i++)
                dst[i] = (uint16_t)(data_ptr[2 * i] | (data_ptr[2 * i + 1] << 8));
#endif
              data_ptr += (size_t)safe_count * 2u;
            } else if (flba_byte_width > 0) {
              int32_t safe_count = std::min(
                  present_count,
                  (int32_t)((data_end - data_ptr) / flba_byte_width));
              size_t old_sz = result.int64_values.size();
              result.int64_values.resize_uninit(old_sz + safe_count);
              int64_t* dst = result.int64_values.data() + old_sz;
              for (int32_t i = 0; i < safe_count; i++) {
                dst[i] = ReadBESignExt(data_ptr + i * flba_byte_width,
                                       flba_byte_width);
              }
              data_ptr += safe_count * flba_byte_width;
            } else {
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
              int32_t safe_count = std::min(present_count, (int32_t)((data_end - data_ptr) / 8));
              size_t old_sz = result.int64_values.size();
              result.int64_values.resize_uninit(old_sz + safe_count);
              std::memcpy(result.int64_values.data() + old_sz, data_ptr, safe_count * sizeof(int64_t));
              data_ptr += safe_count * 8;
#else
              for (int32_t i = 0; i < present_count && data_ptr + 8 <= data_end; i++) {
                result.int64_values.push_back(ReadLE64(data_ptr));
                data_ptr += 8;
              }
#endif
            }
          }
        } else if (result.type == "int128") {
          // PLAIN FLBA width 9..16 → int128 (DECIMAL128). A mixed dict+PLAIN
          // chunk already dropped to dense via the numeric transition above.
          // There is no ext_int128 buffer and no DELTA encoding for FLBA
          // decimals, so only the FLBA big-endian read applies.
          if (flba_byte_width > 0) {
            // Dense append, present rows only.
            // The shared null-expansion step scatters them by def-level.
            int32_t safe_count = std::min(
                present_count,
                (int32_t)((data_end - data_ptr) / flba_byte_width));
            size_t old_sz = result.int128_values.size();
            result.int128_values.resize_uninit(old_sz + safe_count);
            __int128* dst = result.int128_values.data() + old_sz;
            for (int32_t i = 0; i < safe_count; i++) {
              if (result.is_interval) {
                if (!ReadParquetInterval(data_ptr + i * flba_byte_width, dst + i)) {
                  result.error_message =
                      "interval out of representable range at row " +
                      std::to_string(old_sz + i);
                  result.int128_values.resize_uninit(old_sz);
                  return;
                }
              } else {
                dst[i] = result.is_uuid
                             ? ReadRaw16(data_ptr + i * flba_byte_width)
                             : ReadBESignExt128(data_ptr + i * flba_byte_width,
                                                flba_byte_width);
              }
            }
            data_ptr += safe_count * flba_byte_width;
          }
        } else if (result.type == "byte_array") {
          // A PLAIN/DELTA page after dictionary pages ends the writer's dictionary.
          // What that MEANS depends on who wrote the file:
          //
          //   rugo  — our own writer already applied its ratified cardinality gate
          //           (distinct <= present/2, capped; _parquet_writer.hpp), so the
          //           switch IS the decision and we honour it. We do not relitigate
          //           our own writer's output.
          //   other — the switch reflects THAT writer's budget, which is typically a
          //           dictionary-PAGE BYTE cap (parquet-cpp: ~1MB). Long values blow
          //           through it at low cardinality — ClickBench URL is 13-54%
          //           distinct per file and still ships dense — so it says nothing
          //           about the encoding's value to us. We re-derive under OUR gate.
          //
          // Re-deriving means interning the plain page into the unified dictionary
          // instead of materialising dense. Cost-to-build is bounded by the SAME
          // rule the writer uses, so a foreign file converges on the encoding rugo
          // would have chosen for it; exceeding the cap aborts to dense, paying at
          // most one partial pass.
          //
          // Materialise everything decoded so far to dense strings and abandon the
          // dictionary. Used both to honour a rugo verdict up front and to abort a
          // re-derivation that outgrew the gate.
          auto drop_dictionary_to_dense = [&]() {
            result.string_offsets.reserve(result.string_offsets.size() +
                                          result.dict_indices.size());
            result.string_lens.reserve(result.string_lens.size() +
                                       result.dict_indices.size());
            for (int32_t code : result.dict_indices) {
              if (code >= 0 && code < (int32_t)result.string_dict_lens.size()) {
                const uint32_t off = result.string_dict_offsets[code];
                const int32_t  len = result.string_dict_lens[code];
                append_value(
                    result.dict_base() + off,
                    static_cast<size_t>(len));
              }
            }
            result.dict_indices.clear();
            result.dict_page = nullptr;
            result.dict_page_len = 0;
            result.string_dict_arena.clear();
            result.string_dict_offsets.clear();
            result.string_dict_lens.clear();
            byte_array_dict_mode = false;
            // The (possibly sorted) dictionary no longer exists — the flag
            // must not survive to describe the dense output.
            result.dict_ordered = false;
            unified_dict_map.clear();
          };

          // DELTA_BYTE_ARRAY is decoded whole-page into std::string; it is rare and
          // is not worth a second interning path, so it always honours the switch.
          // A length-only column never re-derives: interning hashes and compares every
          // value's full bytes to build a dictionary nothing will read, and the stub
          // path below keeps no bytes to intern. It takes the same dictionary-to-dense
          // transition as a rugo-written file. So does a required column read whole:
          // re-deriving there slowed TPC-H Q13 by 8% (o_comment, near-unique).
          const bool rederive = byte_array_dict_mode &&
                                (target_col->max_definition_level > 0 || sel_mode) &&
                                !target_col->writer_is_rugo &&
                                page_encoding != 7 &&
                                !stub_strings;
          if (byte_array_dict_mode && !rederive) drop_dictionary_to_dense();

          if (page_encoding == 7) {
            std::vector<std::string> page_strs;
            int32_t decoded = DecodeDeltaByteArray(data_ptr, data_size,
                                                    present_count, page_strs);
            if (decoded != present_count)
              return FailDecode(result, "DELTA_BYTE_ARRAY page does not decode to its present value count");
            for (size_t si = 0; si < page_strs.size(); ++si) {
              if (page_vsel != nullptr && !page_vsel[si]) continue;
              append_value(page_strs[si].data(), page_strs[si].size());
            }
          } else {
            // NO per-page reserve() here. reserve(size + page_span) sets capacity
            // to that EXACT size, so the next page reserves again and reallocates
            // — one full arena copy per page, i.e. quadratic in the chunk. Let the
            // insert below grow the buffers geometrically (amortized O(1)) instead.
            //
            // Mirrors _parquet_writer.hpp's auto-build gate: at most half the chunk's
            // values distinct, and an absolute entry ceiling. Kept as a local
            // constant because the decoder must not include the writer header — the
            // writer remains the source of truth for the policy.
            static const size_t kRederiveMaxCardinality = 1u << 20;  // == DICT_MAX_CARDINALITY
            const size_t dict_cap = std::min<size_t>(
                kRederiveMaxCardinality,
                (size_t)total_needed / 2);
            bool interning = rederive && dict_cap > 0;
            if (interning) result.own_dict_page();   // new entries are appended to it
            if (interning && unified_dict_map.empty()) {
              SeedDictionaryMapFromArena(
                  unified_dict_map,
                  result.string_dict_arena,
                  result.string_dict_offsets,
                  result.string_dict_lens);
              rederive_seed = result.string_dict_lens.size();
              // H12b TRIED AND DROPPED 2026-08-14. A single reserve per chunk to the
              // chunk's uncompressed size (the only form the arena rule permits — the
              // banned form is `reserve(size()+page_span)` inside the page loop, which
              // measured -7%) was worth at most ~2.3% on `URL LIKE` and nothing at all
              // on plain URL decode, with the OLD/NEW ranges overlapping. Measured
              // over 7 interleaved rounds from one binary with a non-string control
              // that stayed flat (0.041s both arms), so there was no arm offset —
              // the effect is simply too small to justify the knob.
            }
            // Zero-copy PLAIN page: a dense, unselected page is appended to
            // string_arena WHOLE in one copy, and each value is recorded by
            // offset + length into it — no per-value copy. The consumer's slot
            // build then copies the arena once (build_direct_string_plain).
            // Measured 2026-09-28: removing this costs JOB 4.0%, ClickBench 2.9%.
            // Interning and selective pages keep the per-value loop below.
            if (!interning && page_vsel == nullptr && !stub_strings) {
              const size_t base = result.string_arena.size();
              const uint8_t* page_start = data_ptr;
              result.string_arena.append(data_ptr, (size_t)(data_end - data_ptr));
              result.string_offsets.reserve(result.string_offsets.size() + (size_t)present_count);
              result.string_lens.reserve(result.string_lens.size() + (size_t)present_count);
              for (int32_t i = 0; i < present_count; i++) {
                int32_t length;
                if (!NextPlainStringLength(data_ptr, data_end, length)) [[unlikely]]
                  return FailDecode(result, kPlainStringOverrun);
                result.string_offsets.push_back(
                    static_cast<uint32_t>(base + (size_t)(data_ptr - page_start)));
                result.string_lens.push_back(length);
                data_ptr += length;
              }
            } else if (stub_strings && page_vsel == nullptr) {
              // Length-only PLAIN page, every value kept: the same stubs
              // append_string_stub writes, with the three output buffers sized once
              // for the page instead of a capacity check per value per buffer. Each
              // value copies a fixed 16-byte window (when the page has 16 bytes left)
              // and the arena cursor advances only by what the stub keeps; the
              // trailing bytes land in slack the next value overwrites or the final
              // resize drops. (interning is always off here: rederive excludes stubs.)
              const size_t n0 = result.string_lens.size();
              const size_t a0 = result.string_arena.size();
              result.string_offsets.resize_uninit(n0 + (size_t)present_count);
              result.string_lens.resize_uninit(n0 + (size_t)present_count);
              result.string_arena.resize_uninit(a0 + (size_t)present_count * kStringStubInline + 16);
              uint32_t* offs = result.string_offsets.data() + n0;
              int32_t*  lens = result.string_lens.data() + n0;
              uint8_t*  arena = result.string_arena.data();
              size_t a = a0;
              for (int32_t k = 0; k < present_count; ++k) {
                int32_t length;
                if (!NextPlainStringLength(data_ptr, data_end, length)) [[unlikely]]
                  return FailDecode(result, kPlainStringOverrun);
                const size_t keep = (size_t)length <= kStringStubInline ? (size_t)length
                                                                        : kStringStubPrefix;
                offs[k] = static_cast<uint32_t>(a);
                lens[k] = length;
                if (data_ptr + 16 <= data_end) std::memcpy(arena + a, data_ptr, 16);
                else                           std::memcpy(arena + a, data_ptr, keep);
                a += keep;
                data_ptr += length;
              }
              result.string_arena.resize_uninit(a);
              if (present_count > 0) result.payloads_stubbed = true;
            } else
            for (int32_t i = 0; i < present_count; i++) {
              int32_t length;
              if (!NextPlainStringLength(data_ptr, data_end, length)) [[unlikely]]
                return FailDecode(result, kPlainStringOverrun);
              if (page_vsel != nullptr && !page_vsel[i]) {
                data_ptr += length;
                continue;
              }
              if (interning) {
                const int32_t code = InternByteArrayToDictionary(
                    reinterpret_cast<const char*>(data_ptr), length,
                    unified_dict_map,
                    result.string_dict_arena,
                    result.string_dict_offsets,
                    result.string_dict_lens);
                result.dict_indices.push_back(code);
                // Probe: once kRederiveProbe PLAIN values are in, a chunk whose new
                // entries exceed 90% of them is near-unique — the dictionary would be
                // as large as the data, so stop now rather than at dict_cap. Measured
                // 2026-10-31: never fires on ClickBench canon (identical telemetry);
                // a 50% threshold did fire there and lost as often as it won.
                static const size_t kRederiveProbe = 16384;
                if (++rederive_seen == kRederiveProbe &&
                    (result.string_dict_lens.size() - rederive_seed) * 10 > kRederiveProbe * 9) {
                  drop_dictionary_to_dense();
                  interning = false;
                } else
                if (result.string_dict_lens.size() > dict_cap) {
                  // Outgrew our own gate: this column is genuinely high-cardinality.
                  // Abandon the re-derivation, flush what was interned (including
                  // this value) to dense, and finish the page dense.
                  drop_dictionary_to_dense();
                  interning = false;
                }
              } else {
                append_value(data_ptr, length);
              }
              data_ptr += length;
            }
          }
        } else if (result.type == "boolean") {
          if (page_encoding == 3) {
            // RLE encoding (encoding id 3): 4-byte LE length prefix + RLE/bit-packed
            // data with bit_width=1.  The value stream contains only present values.
            draken::AppendBuffer<int32_t> rle_vals;
            int32_t decoded = DecodeRLEBitPackedIndices(
                data_ptr, data_size, present_count, 1, rle_vals);
            if (decoded != present_count)
              return FailDecode(result, "RLE boolean page does not decode to its present value count");
            for (auto v : rle_vals)
              result.boolean_values.push_back((uint8_t)(v & 1));
          } else {
            // PLAIN: 1 bit per present value, LSB-first; bit index resets per page.
            const uint8_t *bool_start = data_ptr;
            if (((int64_t)present_count + 7) / 8 > data_end - data_ptr)
              return FailDecode(result, "PLAIN boolean page is too short for its present value count");
            for (int32_t i = 0; i < present_count; i++) {
              uint8_t byte_value = bool_start[i / 8];
              result.boolean_values.push_back((byte_value >> (i % 8)) & 1);
            }
            data_ptr += (present_count + 7) / 8;
          }
        } else if (result.type == "float32") {
          if (result.ext_float32) {
            int32_t safe_count = std::min(present_count, (int32_t)((data_end - data_ptr) / 4));
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
            std::memcpy(result.ext_float32 + result.ext_written, data_ptr, safe_count * sizeof(float));
#else
            float* edst = result.ext_float32 + result.ext_written;
            for (int32_t i = 0; i < safe_count; i++) {
              *edst++ = ReadFloat32(data_ptr + i * 4);
            }
#endif
            data_ptr += safe_count * 4;
            result.ext_written += safe_count;
          } else {
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
            int32_t safe_count = std::min(present_count, (int32_t)((data_end - data_ptr) / 4));
            size_t old_sz = result.float32_values.size();
            result.float32_values.resize_uninit(old_sz + safe_count);
            std::memcpy(result.float32_values.data() + old_sz, data_ptr, safe_count * sizeof(float));
            data_ptr += safe_count * 4;
#else
            for (int32_t i = 0; i < present_count && data_ptr + 4 <= data_end; i++) {
              result.float32_values.push_back(ReadFloat32(data_ptr));
              data_ptr += 4;
            }
#endif
          }
        } else if (result.type == "float64") {
          if (result.ext_float64) {
            int32_t safe_count = std::min(present_count, (int32_t)((data_end - data_ptr) / 8));
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
            std::memcpy(result.ext_float64 + result.ext_written, data_ptr, safe_count * sizeof(double));
#else
            double* edst = result.ext_float64 + result.ext_written;
            for (int32_t i = 0; i < safe_count; i++) {
              *edst++ = ReadFloat64(data_ptr + i * 8);
            }
#endif
            data_ptr += safe_count * 8;
            result.ext_written += safe_count;
          } else {
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
            int32_t safe_count = std::min(present_count, (int32_t)((data_end - data_ptr) / 8));
            size_t old_sz = result.float64_values.size();
            result.float64_values.resize_uninit(old_sz + safe_count);
            std::memcpy(result.float64_values.data() + old_sz, data_ptr, safe_count * sizeof(double));
            data_ptr += safe_count * 8;
#else
            for (int32_t i = 0; i < present_count && data_ptr + 8 <= data_end; i++) {
              result.float64_values.push_back(ReadFloat64(data_ptr));
              data_ptr += 8;
            }
#endif
          }
        }

        if (page_vsel != nullptr) {
          compact_page_tail(result.int32_values, _sz_i32, page_vsel);
          compact_page_tail(result.int64_values, _sz_i64, page_vsel);
          compact_page_tail(result.int128_values, _sz_i128, page_vsel);
          compact_page_tail(result.float32_values, _sz_f32, page_vsel);
          compact_page_tail(result.float64_values, _sz_f64, page_vsel);
          compact_page_tail(result.boolean_values, _sz_bool, page_vsel);
        }
      }

      if (search_on)
        search_mark_rows(total_collected, page_values, page_selective ? page_sel_mask : nullptr);
      total_collected += page_values;
      total_emitted += page_selective ? page_sel_rows : page_values;
      cursor = compressed_data + compressed_size;
    }  // end page loop
    if (search_on) {
      result.stats.ps_pages += _ps_pages;
      result.stats.ps_pages_discarded += _ps_discarded;
      result.stats.ps_pages_fallthrough += _ps_fallthrough;
      result.stats.ps_rows_in += _ps_rows_in;
      result.stats.ps_rows_out += _ps_rows_out;
      result.stats.ps_runs_filled += _ps_runs;
      result.stats.ps_codes_unpacked += _ps_unpacked;
      result.stats.ps_pages_whole += _ps_whole;
      // No page dropped a row: the column holds every row the caller asked for,
      // exactly as without the search — report it as not applied so the caller
      // decodes the other columns under its own mask and counts nothing here.
      if (!search_mask_started) search->applied = false;
    }
    if (search_mask_only) {
      // No column was built; the walk's completeness is the success check.
      result.success = total_collected == total_needed;
      if (result.success) pages.commit(file_size);
      else if (result.error_message.empty())
        result.error_message = "page walk (mask only) collected " + std::to_string(total_collected) +
                               " of " + std::to_string(total_needed) + " values";
      return;
    }
    }  // end if (!used_parallel_path) [sequential fallback]

    const int32_t total_rows_all_pages = total_collected;
    // sel_mode: every page already emitted only its selected rows.
    if (sel_mode) total_collected = total_emitted;

    if (fp32_vector && !result.float32_values.empty()) {
      const size_t n = result.float32_values.size();
      result.fp16_values.resize_uninit(n);
      if (!rugo::floats_to_halves(result.float32_values.data(), n, result.fp16_values.data())) {
        result.error_message = "vector column '" + target_col->name +
                               "' holds an element that is not a finite half float";
        return;
      }
      result.float32_values = draken::AppendBuffer<float>();
    }

    // ── Post-loop row-mask filter (LIST columns only) ──────────────────────
    // Scalar columns emitted only their selected rows page by page (sel_mode).
    // A LIST column's mask is per logical row while its pages count value
    // slots, so it is filtered here, walking the repetition levels.
    RUGO_TEL_START(_mf_t0);
    if (row_mask != nullptr && !result.vector_rows.empty()) {
      // Vectors without levels: keep each selected row's byte and its elements.
      const size_t rows = result.vector_rows.size();
      size_t present = 0;
      for (size_t r = 0; r < rows; ++r) present += result.vector_rows[r];
      if (result.fp16_values.size() != present * vector_dimension) {
        result.error_message = "FINITE_VECTOR column '" + target_col->name + "': " +
                               std::to_string(result.fp16_values.size()) + " values for " +
                               std::to_string(present) + " vectors";
        return;
      }
      uint16_t* values = result.fp16_values.data();
      size_t kept = 0, from = 0, to = 0;  // rows kept; vectors read; vectors kept
      for (size_t r = 0; r < rows; ++r) {
        const uint8_t is_vector = result.vector_rows[r];
        if (row_mask[r]) {
          if (is_vector) {
            if (to != from)
              std::memmove(values + to * vector_dimension, values + from * vector_dimension,
                           (size_t)vector_dimension * sizeof(uint16_t));
            ++to;
          }
          result.vector_rows[kept++] = is_vector;
        }
        from += is_vector;
      }
      result.vector_rows.resize_uninit(kept);
      result.fp16_values.resize_uninit(to * vector_dimension);
      total_collected = (int32_t)kept;
    } else if (row_mask != nullptr && target_col->max_repetition_level > 0) {
      // LIST column: input row_mask is per-logical-row; apply by walking rep_levels.
      // rep_level == 0 marks the start of each new logical row.
      const int32_t max_def_lvl = target_col->max_definition_level;

      draken::AppendBuffer<int32_t> new_rep, new_def;
      draken::AppendBuffer<uint8_t> new_str_arena;
      draken::AppendBuffer<uint32_t> new_str_offsets;
      draken::AppendBuffer<int32_t>  new_str_lens;
      draken::AppendBuffer<int32_t> new_dict_indices;
      const bool use_strings = !result.string_lens.empty();
      const bool use_dicts   = !result.dict_indices.empty();
      // The fixed-width value buffers (one entry per present value) are compacted in
      // place after the walk: the selected rows' values form runs [begin, end) of
      // value indices, each moved whole, so the work follows the selected values.
      const bool use_fixed =
          !result.int32_values.empty() || !result.int64_values.empty() ||
          !result.int128_values.empty() || !result.float32_values.empty() ||
          !result.float64_values.empty() || !result.boolean_values.empty() ||
          !result.fp16_values.empty();
      draken::AppendBuffer<int32_t> run_begin, run_end;

      int32_t logical_row = -1;
      bool     selected   = false;
      int32_t  value_idx  = 0;
      int32_t  out_rows   = 0;

      for (size_t i = 0; i < all_rep_levels.size(); ++i) {
        if (all_rep_levels[i] == 0) {
          ++logical_row;
          selected = (row_mask[logical_row] != 0);
          if (selected) ++out_rows;
        }
        const bool is_value = (!all_def_levels.empty() &&
                               i < all_def_levels.size() &&
                               all_def_levels[i] == max_def_lvl);
        if (selected) {
          new_rep.push_back(all_rep_levels[i]);
          if (i < all_def_levels.size())
            new_def.push_back(all_def_levels[i]);
          if (is_value) {
            if (use_strings && value_idx < (int32_t)result.string_lens.size()) {
              new_str_offsets.push_back(static_cast<uint32_t>(new_str_arena.size()));
              new_str_lens.push_back(result.string_lens[value_idx]);
              const uint8_t* b =
                  result.string_arena.data() + result.string_offsets[value_idx];
              new_str_arena.append(b, (size_t)result.string_lens[value_idx]);
            }
            if (use_dicts && value_idx < (int32_t)result.dict_indices.size())
              new_dict_indices.push_back(result.dict_indices[value_idx]);
          }
        }
        if (is_value) {
          if (use_fixed && selected) {
            if (!run_end.empty() && run_end[run_end.size() - 1] == value_idx) {
              ++run_end[run_end.size() - 1];
            } else {
              run_begin.push_back(value_idx);
              run_end.push_back(value_idx + 1);
            }
          }
          ++value_idx;
        }
      }

      if (use_fixed) {
        bool sizes_ok = true;
        auto compact_values = [&](auto& values) {
          if (values.empty()) return;
          if (values.size() != (size_t)value_idx) { sizes_ok = false; return; }
          size_t w = 0;
          for (size_t r = 0; r < run_begin.size(); ++r) {
            const size_t len = (size_t)(run_end[r] - run_begin[r]);
            if (w != (size_t)run_begin[r])
              std::memmove(values.data() + w, values.data() + run_begin[r],
                           len * sizeof(values[0]));
            w += len;
          }
          values.resize_uninit(w);
        };
        compact_values(result.int32_values);
        compact_values(result.int64_values);
        compact_values(result.int128_values);
        compact_values(result.float32_values);
        compact_values(result.float64_values);
        compact_values(result.boolean_values);
        compact_values(result.fp16_values);
        if (!sizes_ok) {
          result.error_message =
              "LIST column '" + target_col->name + "': " + std::to_string(value_idx) +
              " present values in the levels but a value buffer of another size";
          return;
        }
      }

      all_rep_levels = std::move(new_rep);
      all_def_levels = std::move(new_def);
      if (use_strings) {
        result.string_arena   = std::move(new_str_arena);
        result.string_offsets = std::move(new_str_offsets);
        result.string_lens    = std::move(new_str_lens);
      }
      if (use_dicts)   result.dict_indices   = std::move(new_dict_indices);
      total_collected = out_rows;
    }
    // ── End post-loop row-mask filter ──────────────────────────────────────
    RUGO_TEL_ACCUM(result.stats.mask_filter_ns, _mf_t0);

    result.num_rows = total_collected;

    // dict_codes_array (nullable path) was allocated and packed with the initial code_width
    // set at dict-page decode time.  Updating code_width here when dict_codes_array is
    // non-empty would make the serialiser write codes_len = num_rows * new_cw, which
    // overreads the num_rows * old_cw buffer when new_cw > old_cw (buffer overread →
    // garbage codes in IPC → out-of-bounds offsets access → crash in materialize).
    // Only recalculate for the dict_indices path (rle_path, plain pages, or non-nullable),
    // where the final dict size is authoritative and no pre-packed array exists.
    if (result.dict_codes_array.empty()) {
      if (result.type == "byte_array" && !result.string_dict_lens.empty()) {
        result.code_width = CodeWidthForDictSize(result.string_dict_lens.size());
      } else if (result.type == "int32" && !result.dict_int32_values.empty()) {
        result.code_width = CodeWidthForDictSize(result.dict_int32_values.size());
      } else if (result.type == "int64" && !result.dict_int64_values.empty()) {
        result.code_width = CodeWidthForDictSize(result.dict_int64_values.size());
      } else if (result.type == "float32" && !result.dict_float32_values.empty()) {
        result.code_width = CodeWidthForDictSize(result.dict_float32_values.size());
      } else if (result.type == "float64" && !result.dict_float64_values.empty()) {
        result.code_width = CodeWidthForDictSize(result.dict_float64_values.size());
      } else if (result.type == "int128" && !result.dict_int128_values.empty()) {
        result.code_width = CodeWidthForDictSize(result.dict_int128_values.size());
      }
    }

    // If every byte_array page used dictionary encoding, the dense string arena is still empty
    // and dict_indices holds all per-row lookup indices.  The compact dictionary is
    // already in result.string_dict_arena / string_dict_offsets / string_dict_lens;
    // no action needed here.

    // Store accumulated levels in result for use by the Cython binding.
    // rep_levels and def_levels are needed for list column reconstruction (Step 10).
    // valid_bits is built from def_levels for direct null-bitmap use by flat columns.
    result.rep_levels = std::move(all_rep_levels);

    // Build validity bitmap from accumulated definition levels (Tier 2D: SIMD-accelerated).
    // Built BEFORE the move below — that ordering is what lets def_levels move
    // instead of being copied (a nullable column's levels are one int32 per row,
    // so the copy was a full extra pass + allocation per column chunk).
    { RUGO_TEL_START(_vb_t0);
    if (!all_def_levels.empty()) {
      int32_t total_rows = (int32_t)all_def_levels.size();
      int32_t max_def = target_col->max_definition_level;
      // Use SIMD-accelerated bitmap building (AVX2: 8 rows/iteration, scalar fallback)
      parquet_simd::build_validity_bitmap(all_def_levels.data(), total_rows, max_def, result.valid_bits);
    }
    RUGO_TEL_ACCUM(result.stats.validity_bmp_ns, _vb_t0); }

    result.def_levels = std::move(all_def_levels);

    // Success: every value the footer states was collected.
    result.success = (total_rows_all_pages == total_needed);
    if (result.success) {
      pages.commit(file_size);
    } else if (result.error_message.empty()) {
      // A short page walk is a corrupt chunk or a decoder bug, never an
      // "absent column": say how short, so it cannot be misread as the latter.
      // A walk that stopped on a specific failure (a decompression error, a
      // malformed page) already carries that reason; it is not overwritten.
      result.error_message =
          "page walk collected " + std::to_string(total_rows_all_pages) +
          " of " + std::to_string(total_needed) + " values" +
          (jump != nullptr ? " (under a page jump plan)" : "");
    }

    if (result.type == "byte_array" && result.payloads_stubbed) result.stats.ba_stub_chunks = 1;

  } catch (const std::exception &e) {
    result.success = false;
    if (result.error_message.empty()) result.error_message = e.what();
  } catch (...) {
    result.success = false;
    FailDecode(result, "unknown error decoding the column");
  }

  return;
}

// By-value overload — thin shim over the in-place primary. Kept for legacy
// callers (the standalone rugo Cython endpoint via parquet_reader.pxd, and
// DecodeColumnFromMemory below), which construct a fresh DecodedColumn per call.
DecodedColumn DecodeColumnFromChunk(const uint8_t *file_data,
                                    size_t file_size,
                                    const ColumnStats *target_col,
                                    int64_t* ext_int64,
                                    double*  ext_float64,
                                    int32_t* ext_int32,
                                    float*   ext_float32,
                                    const uint8_t* row_mask,
                                    bool prefer_dict,
                                    const ValuePredicate* skip_pred,
                                    const PageJumpPlan* jump) {
  DecodedColumn result;
  DecodeColumnFromChunk(result, file_data, file_size, target_col,
                        ext_int64, ext_float64, ext_int32, ext_float32,
                        row_mask, prefer_dict, skip_pred, jump);
  return result;
}

// ---------------------------------------------------------------------------
// DecodeColumnFromMemory (public)
// ---------------------------------------------------------------------------

DecodedColumn DecodeColumnFromMemory(const uint8_t *data, size_t size,
                                     const std::string &column_name,
                                     const RowGroupStats &row_group,
                                     int row_group_index,
                                     int64_t* ext_int64,
                                     double*  ext_float64,
                                     int32_t* ext_int32,
                                     float*   ext_float32) {
  DecodedColumn result;

  try {
    const ColumnStats *target_col = nullptr;
    for (const auto &col : row_group.columns) {
      if (col.name == column_name) {
        target_col = &col;
        break;
      }
    }
    if (!target_col) {
      result.absent = true;
      return result;
    }

    // An empty chunk (num_values == 0) may have no pages and so no meaningful
    // offsets; DecodeColumnFromChunk turns it into an empty column.
    int64_t offset     = target_col->data_page_offset;
    int64_t total_size = target_col->total_compressed_size;
    if (target_col->num_values != 0 &&
        (offset < 0 || total_size <= 0 || offset >= (int64_t)size)) {
      result.error_message =
          "column chunk metadata out of range (data_page_offset " + std::to_string(offset) +
          ", total_compressed_size " + std::to_string(total_size) + ", file size " +
          std::to_string(size) + ")";
      return result;
    }

    return DecodeColumnFromChunk(data, size, target_col,
                                 ext_int64, ext_float64, ext_int32, ext_float32);

  } catch (const std::exception &e) {
    result.success = false;
    result.error_message = e.what();
  } catch (...) {
    result.success = false;
    result.error_message = "unknown error decoding the column";
  }

  return result;
}
