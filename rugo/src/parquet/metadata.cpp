#include "metadata.hpp"
#include "../_column_names.hpp"  // shared duplicate-name refusal
#include "thrift.hpp"
#include "chunk_sum.hpp"
#include "file_ndv.hpp"
#include "nested_json.hpp"  // chunk_holds_nothing
#include <algorithm>
#include <cmath>
#include <cstring>
#include <limits>
#include <fstream>
#include <iostream>
#include <functional>
#include <stdexcept>
#include <vector>
#include <ankerl/unordered_dense.h>

// ------------------- Helpers -------------------

static inline uint32_t ReadLE32(const uint8_t *p) {
  return (uint32_t)p[0] | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) |
         ((uint32_t)p[3] << 24);
}

static inline const char *ParquetTypeToString(int t) {
  switch (t) {
  case 0:
    return "boolean";
  case 1:
    return "int32";
  case 2:
    return "int64";
  case 3:
    return "int96";
  case 4:
    return "float32";
  case 5:
    return "float64";
  case 6:
    return "byte_array";
  case 7:
    return "fixed_len_byte_array";
  default:
    return "unknown";
  }
}

// Legacy `converted_type` (parquet.thrift enum ConvertedType) -> the SAME logical
// type vocabulary ParseLogicalType emits for the modern `logicalType` union.
//
// Both properties here are load-bearing and both were previously wrong:
//
//   1. The enum values must match the spec exactly:
//        UTF8=0 MAP=1 MAP_KEY_VALUE=2 LIST=3 ENUM=4 DECIMAL=5 DATE=6
//        TIME_MILLIS=7 TIME_MICROS=8 TIMESTAMP_MILLIS=9 TIMESTAMP_MICROS=10
//        UINT_8=11 UINT_16=12 UINT_32=13 UINT_64=14
//        INT_8=15 INT_16=16 INT_32=17 INT_64=18 JSON=19 BSON=20 INTERVAL=21
//      MAP_KEY_VALUE=2 was missing, shifting every value above it by one: a DATE
//      column came back "TIME_MILLIS", a DECIMAL came back "DATE", an INT_64 came
//      back "JSON".
//
//   2. The strings must be the ones consumers actually match, which are the
//      lowercase forms the modern path produces ("uint8", "date32[day]",
//      "timestamp[ms]"). The old UPPER_SNAKE spellings matched nothing —
//      decode_column.cpp's IntType detection, io_pipeline's admission gate and
//      _rugo_schema's type maps are all lowercase — so a legacy-annotated
//      unsigned column silently decoded as signed.
//
// Only reached for files carrying NO modern logicalType (pre-2.4 writers, some
// Hive/Impala/Spark-legacy output); modern writers emit both and field 10 wins.
//
// DECIMAL needs the element's precision/scale to build "decimal(p,s)", and those
// arrive in LATER thrift fields (7/8) than converted_type (6) — so this is called
// after the field loop completes, not inline. See ParseSchemaElement.
static inline std::string ConvertedTypeToString(int t, int32_t precision,
                                                int32_t scale) {
  switch (t) {
  case 0:
    return "varchar"; // UTF8
  case 1:
  case 2:
    return "map"; // MAP, MAP_KEY_VALUE
  case 3:
    return "array"; // LIST
  case 4:
    return "enum";
  case 5:
    return "decimal(" + std::to_string(precision) + "," + std::to_string(scale) + ")";
  case 6:
    return "date32[day]";
  case 7:
    return "time[ms]";
  case 8:
    return "time[us]";
  case 9:
    return "timestamp[ms]";
  case 10:
    return "timestamp[us]";
  case 11:
    return "uint8";
  case 12:
    return "uint16";
  case 13:
    return "uint32";
  case 14:
    return "uint64";
  case 15:
    return "int8";
  case 16:
    return "int16";
  case 17:
    return "int32";
  case 18:
    return "int64";
  case 19:
    return "json";
  case 20:
    return "bson";
  case 21:
    return "interval";
  default:
    return "";
  }
}

const char *EncodingToString(int32_t enc) {
  switch (enc) {
  case 0:
    return "PLAIN";
  case 1:
    return "GROUP_VAR_INT";        // deprecated
  case 2:
    return "PLAIN_DICTIONARY";
  case 3:
    return "RLE";
  case 4:
    return "BIT_PACKED";           // deprecated
  case 5:
    return "DELTA_BINARY_PACKED";
  case 6:
    return "DELTA_LENGTH_BYTE_ARRAY";
  case 7:
    return "DELTA_BYTE_ARRAY";
  case 8:
    return "RLE_DICTIONARY";
  case 9:
    return "BYTE_STREAM_SPLIT";
  case 10:
    return "ALP";
  default:
    return "UNKNOWN";
  }
}

const char *CompressionCodecToString(int32_t codec) {
  switch (codec) {
  case 0:
    return "UNCOMPRESSED";
  case 1:
    return "SNAPPY";
  case 2:
    return "GZIP";
  case 3:
    return "LZO";
  case 4:
    return "BROTLI";
  case 5:
    return "LZ4";
  case 6:
    return "ZSTD";
  case 7:
    return "LZ4_RAW";
  default:
    return "UNKNOWN";
  }
}

static inline std::string CanonicalizeColumnName(std::string name) {
  if (name.rfind("schema.", 0) == 0) {
    name.erase(0, 7); // strip schema.
  }
  // A nested list flattens to a repeated ".list.element" (or ".list.item")
  // suffix PER nesting level, e.g. list<list<int64>> -> "x.list.element.list.element".
  // Strip every trailing list-wrapper suffix so a nested column reports its
  // top-level field name ("x"), matching single-level lists. Struct paths
  // (e.g. "address.city") are preserved — only list wrappers are removed.
  for (;;) {
    if (name.size() >= 13 &&
        name.compare(name.size() - 13, 13, ".list.element") == 0) {
      name.erase(name.size() - 13);
    } else if (name.size() >= 10 &&
               name.compare(name.size() - 10, 10, ".list.item") == 0) {
      name.erase(name.size() - 10);
    } else {
      break;
    }
  }
  return name;
}

// ------------------- Schema parsing -------------------

// Correct logical type structure parsing
// `finite_vector_dim` receives FINITE_VECTOR's num_elements (union member 20),
// which the returned string cannot carry; it is left untouched otherwise.
static std::string ParseLogicalType(TInput &in, int32_t &finite_vector_dim) {
  std::string result;
  int16_t last_id = 0;

  while (true) {
    auto fh = ReadFieldHeader(in, last_id);
    if (fh.type == 0)
      break;

    switch (fh.id) {
    case 1: {             // STRING (StringType - empty struct)
      SkipStruct(in);     // Just skip the empty StringType struct
      result = "varchar"; // Use varchar for STRING type
      break;
    }
    case 2: { // MAP (MapType - empty struct)
      SkipStruct(in);
      result = "map";
      break;
    }
    case 3: { // LIST (ListType - empty struct)
      SkipStruct(in);
      result = "array";
      break;
    }
    case 4: { // ENUM (EnumType - empty struct)
      SkipStruct(in);
      result = "enum";
      break;
    }
    case 5: { // DECIMAL (DecimalType)
      int32_t scale = 0, precision = 0;
      int16_t decimal_last = 0;
      while (true) {
        auto inner = ReadFieldHeader(in, decimal_last);
        if (inner.type == 0)
          break;
        if (inner.id == 1)
          scale = ReadI32(in);
        else if (inner.id == 2)
          precision = ReadI32(in);
        else
          SkipField(in, inner.type);
      }
      result = "decimal(" + std::to_string(precision) + "," +
               std::to_string(scale) + ")";
      break;
    }
    case 6: { // DATE (DateType - empty struct)
      SkipStruct(in);
      result = "date32[day]";
      break;
    }
    case 7: { // TIME (TimeType)
      int16_t time_last = 0;
      bool isAdjustedToUTC = false;
      std::string unit = "ms";
      while (true) {
        auto inner = ReadFieldHeader(in, time_last);
        if (inner.type == 0)
          break;
        if (inner.id == 1)
          isAdjustedToUTC = ReadBool(inner.type);
        else if (inner.id == 2) { // unit
          int16_t unit_last = 0;
          while (true) {
            auto unit_fh = ReadFieldHeader(in, unit_last);
            if (unit_fh.type == 0)
              break;
            if (unit_fh.id == 1) { // MILLISECONDS
              SkipStruct(in);
              unit = "ms";
            } else if (unit_fh.id == 2) { // MICROSECONDS
              SkipStruct(in);
              unit = "us";
            } else if (unit_fh.id == 3) { // NANOSECONDS
              SkipStruct(in);
              unit = "ns";
            } else {
              SkipField(in, unit_fh.type);
            }
          }
        } else {
          SkipField(in, inner.type);
        }
      }
      result = "time[" + unit + (isAdjustedToUTC ? ",UTC" : "") + "]";
      break;
    }
    case 8: { // TIMESTAMP (TimestampType)
      int16_t ts_last = 0;
      bool isAdjustedToUTC = false;
      std::string unit = "ms";
      while (true) {
        auto inner = ReadFieldHeader(in, ts_last);
        if (inner.type == 0)
          break;
        if (inner.id == 1)
          isAdjustedToUTC = ReadBool(inner.type);
        else if (inner.id == 2) { // unit
          int16_t unit_last = 0;
          while (true) {
            auto unit_fh = ReadFieldHeader(in, unit_last);
            if (unit_fh.type == 0)
              break;
            if (unit_fh.id == 1) { // MILLISECONDS
              SkipStruct(in);
              unit = "ms";
            } else if (unit_fh.id == 2) { // MICROSECONDS
              SkipStruct(in);
              unit = "us";
            } else if (unit_fh.id == 3) { // NANOSECONDS
              SkipStruct(in);
              unit = "ns";
            } else {
              SkipField(in, unit_fh.type);
            }
          }
        } else {
          SkipField(in, inner.type);
        }
      }
      result = "timestamp[" + unit + (isAdjustedToUTC ? ",UTC" : "") + "]";
      break;
    }
    case 10: { // INTEGER (IntType)
      int16_t int_last = 0;
      int8_t bitWidth = 0;
      bool isSigned = true;

      while (true) {
        auto inner = ReadFieldHeader(in, int_last);
        if (inner.type == 0)
          break; // STOP

        if (inner.id == 1) {
          // bitWidth is just a single byte
          bitWidth = static_cast<int8_t>(in.readByte());
        } else if (inner.id == 2) {
          if (inner.type == T_BOOL_TRUE) {
            isSigned = true;
          } else if (inner.type == T_BOOL_FALSE) {
            isSigned = false;
          } else {
            isSigned = ReadBool(inner.type);
          }
        } else {
          SkipField(in, inner.type); // future-proof
        }
      }

      result = (isSigned ? "int" : "uint") + std::to_string((int)bitWidth);
      break;
    }
    case 11: { // UNKNOWN (NullType - empty)
      SkipStruct(in);
      result = "unknown";
      break;
    }
    case 12: { // JSON (JsonType - empty)
      SkipStruct(in);
      result = "json";
      break;
    }
    case 13: { // BSON (BsonType - empty)
      SkipStruct(in);
      result = "bson";
      break;
    }
    case 14: { // UUID (UUIDType - empty struct): FIXED_LEN_BYTE_ARRAY(16)
      SkipStruct(in);
      result = "uuid";
      break;
    }
    case 15: {        // FLOAT16 (Float16Type - empty struct)
      SkipStruct(in); // it’s defined as an empty struct
      result = "float16";
      break;
    }
    case 16: { // VARIANT (VariantType { 1: optional i8 specification_version })
      SkipStruct(in);
      result = "variant";
      break;
    }
    case 20: { // FINITE_VECTOR (FiniteVectorType { 1: required i32 num_elements })
      int16_t fv_last = 0;
      int32_t num_elements = 0;
      while (true) {
        auto inner = ReadFieldHeader(in, fv_last);
        if (inner.type == 0)
          break;
        if (inner.id == 1)
          num_elements = ReadI32(in);
        else
          SkipField(in, inner.type);
      }
      if (num_elements <= 0)
        throw std::runtime_error("parquet FINITE_VECTOR declares num_elements " +
                                 std::to_string(num_elements) + "; it must be > 0");
      finite_vector_dim = num_elements;
      result = "array"; // annotates the canonical 3-level LIST structure
      break;
    }
    default:
      std::cerr << "Skipping unknown logical type id " << fh.id << " type "
                << (int)fh.type << "\n";
      SkipField(in, fh.type);
      break;
    }
  }

  return result;
}

// Parse a SchemaElement
static SchemaElement ParseSchemaElement(TInput &in) {
  SchemaElement elem;
  int16_t last_id = 0;
  bool saw_physical_type = false;
  // Legacy converted_type (field 6), resolved AFTER the loop: DECIMAL needs
  // precision/scale, which arrive in later fields (7/8). -1 = absent.
  int32_t converted_type = -1;

  while (true) {
    auto fh = ReadFieldHeader(in, last_id);
    if (fh.type == 0)
      break;

    switch (fh.id) {
    case 1: { // type (Physical type)
      int32_t t = ReadI32(in);
      saw_physical_type = true;
      elem.physical_type = ParquetTypeToString(t);
      break;
    }
    case 2: { // type_length (for FIXED_LEN_BYTE_ARRAY)
      int32_t len = ReadI32(in);
      elem.type_length = len;
      break;
    }
    case 3: { // repetition_type
      elem.repetition_type = ReadI32(in);
      break;
    }
    case 4: { // name
      elem.name = ReadString(in);
      break;
    }
    case 5: { // num_children
      elem.num_children = ReadI32(in);
      break;
    }
    case 6: { // converted_type (legacy logical type) — resolved after the loop
      converted_type = ReadI32(in);
      break;
    }
    case 7: { // scale (for DECIMAL)
      int32_t scale = ReadI32(in);
      elem.scale = scale;
      break;
    }
    case 8: { // precision (for DECIMAL)
      int32_t precision = ReadI32(in);
      elem.precision = precision;
      break;
    }
    case 9: { // field_id
      elem.field_id = ReadI32(in);
      break;
    }
    case 10: { // logicalType (newer format)
      std::string logical = ParseLogicalType(in, elem.finite_vector_dim);
      if (!logical.empty()) {
        elem.logical_type = logical;
      }
      break;
    }
    default:
      SkipField(in, fh.type);
      break;
    }
  }

  // Legacy converted_type applies ONLY when no modern logicalType was present.
  // Deferred to here so DECIMAL can read the precision/scale fields, which are
  // parsed after converted_type. Field 10 (logicalType) always wins when set —
  // same precedence as before, just resolved later.
  if (elem.logical_type.empty() && converted_type >= 0) {
    elem.logical_type =
        ConvertedTypeToString(converted_type, elem.precision, elem.scale);
  }

  // Detect struct nodes: no physical type, has children, no logical_type
  if (elem.num_children > 0 && !saw_physical_type &&
      elem.logical_type.empty()) {
    elem.logical_type = "struct";
  }

  return elem;
}

// ------------------- Parsers -------------------

// parquet.thrift Statistics
// 1: optional binary max
// 2: optional binary min
// 3: optional i64 null_count
// 4: optional i64 distinct_count
// 5: optional binary max_value
// 6: optional binary min_value
// 7: optional bool is_max_value_exact
// 8: optional bool is_min_value_exact
static void ParseStatistics(TInput &in, ColumnStats &cs) {
  // Hold string_views into the (still-live) footer buffer; only the chosen
  // version is materialized as std::string at the end. Avoids allocating both
  // legacy and v2 min/max when only one is used downstream.
  std::string_view legacy_min, legacy_max, v2_min, v2_max;
  bool legacy_min_set = false;
  bool legacy_max_set = false;
  bool v2_min_set = false;
  bool v2_max_set = false;
  bool v2_max_exact = false;
  bool v2_min_exact = false;
  int16_t last_id = 0;
  while (true) {
    auto fh = ReadFieldHeader(in, last_id);
    if (fh.type == 0)
      break;
    switch (fh.id) {
    case 1:
      legacy_max = ReadStringView(in);
      legacy_max_set = true;
      break;
    case 2:
      legacy_min = ReadStringView(in);
      legacy_min_set = true;
      break;
    case 3:
      cs.null_count = ReadI64(in);
      break;
    case 4:
      cs.distinct_count = ReadI64(in);
      break;
    case 5:
      v2_max = ReadStringView(in);
      v2_max_set = true;
      break;
    case 6:
      v2_min = ReadStringView(in);
      v2_min_set = true;
      break;
    case 7:
      v2_max_exact = ReadBool(fh.type);
      break;
    case 8:
      v2_min_exact = ReadBool(fh.type);
      break;
    default:
      SkipField(in, fh.type);
      break;
    }
  }
  // The exactness flags describe max_value / min_value only.
  cs.max_exact = v2_max_set && v2_max_exact;
  cs.min_exact = v2_min_set && v2_min_exact;
  if (v2_min_set) {
    cs.min.assign(v2_min.data(), v2_min.size());
    cs.has_min = true;
  } else if (legacy_min_set) {
    cs.min.assign(legacy_min.data(), legacy_min.size());
    cs.has_min = true;
    cs.minmax_legacy = true;
  } else {
    cs.min.clear();
    cs.has_min = false;
  }

  if (v2_max_set) {
    cs.max.assign(v2_max.data(), v2_max.size());
    cs.has_max = true;
  } else if (legacy_max_set) {
    cs.max.assign(legacy_max.data(), legacy_max.size());
    cs.has_max = true;
    cs.minmax_legacy = true;
  } else {
    cs.max.clear();
    cs.has_max = false;
  }
}

// parquet.thrift ColumnMetaData
//  1: required Type type
//  2: required list<Encoding> encodings
//  3: required list<string> path_in_schema
//  4: required CompressionCodec codec
//  5: required i64 num_values
//  6: required i64 total_uncompressed_size
//  7: required i64 total_compressed_size
//  8: optional KeyValueMetaData key_value_metadata
//  9: optional i64 data_page_offset
// 10: optional i64 index_page_offset
// 11: optional i64 dictionary_page_offset
// 12: optional Statistics statistics
// 13: optional list<PageEncodingStats> encoding_stats
// 14+: later additions; Bloom filter fields are commonly (per spec updates):
//      14: optional i64 bloom_filter_offset
//      15: optional i64 bloom_filter_length
static void ParseColumnMeta(TInput &in, ColumnStats &cs,
                            const MetadataParseOptions &opts) {
  int16_t last_id = 0;
  while (true) {
    auto fh = ReadFieldHeader(in, last_id);
    if (fh.type == 0)
      break;

    switch (fh.id) {
    case 1: {
      int32_t t = ReadI32(in);
      cs.physical_type = ParquetTypeToString(t);
      break;
    }
    case 2: { // encodings (Thrift i32 enum — ZigZag encoded)
      auto lh = ReadListHeader(in);
      cs.encodings.reserve(lh.size);
      for (uint32_t i = 0; i < lh.size; i++) {
        int32_t enc = ReadI32(in);
        cs.encodings.push_back(enc);
      }
      break;
    }
    case 3: {
      auto lh = ReadListHeader(in);
      // Build path directly into one std::string instead of allocating a
      // temporary std::string per path component.
      std::string name;
      for (uint32_t i = 0; i < lh.size; i++) {
        std::string_view part = ReadStringView(in);
        if (!name.empty())
          name.push_back('.');
        name.append(part.data(), part.size());
      }
      cs.name = CanonicalizeColumnName(std::move(name));
      break;
    }
    case 4: {
      cs.codec = ReadI32(in);
      break;
    }
    case 5: {
      cs.num_values = ReadI64(in);
      break;
    }
    case 6: {
      cs.total_uncompressed_size = ReadI64(in);
      break;
    }
    case 7: {
      cs.total_compressed_size = ReadI64(in);
      break;
    }
    case 8: { // key_value_metadata: list<struct>
      auto lh = ReadListHeader(in);
      if (!opts.include_statistics) {
        // Skip without allocating when caller doesn't want stats-class data.
        for (uint32_t i = 0; i < lh.size; i++) {
          int16_t kv_last = 0;
          while (true) {
            auto kvfh = ReadFieldHeader(in, kv_last);
            if (kvfh.type == 0)
              break;
            SkipField(in, kvfh.type);
          }
        }
        break;
      }
      for (uint32_t i = 0; i < lh.size; i++) {
        int16_t kv_last = 0;
        std::string key, value;
        while (true) {
          auto kvfh = ReadFieldHeader(in, kv_last);
          if (kvfh.type == 0)
            break;
          switch (kvfh.id) {
          case 1:
            key = ReadString(in);
            break;
          case 2:
            value = ReadString(in);
            break;
          default:
            SkipField(in, kvfh.type);
            break;
          }
        }
        if (key == rugo_parquet::kChunkSumKey) {
          __int128 parsed = 0;
          if (rugo_parquet::parse_chunk_sum(value, &parsed)) {
            cs.has_sum = true;   // revoked below for a file rugo did not write
            cs.sum = parsed;
          }
        }
        if (!key.empty()) {
          cs.key_value_metadata.emplace(std::move(key), std::move(value));
        }
      }
      break;
    }
    case 9: {
      cs.data_page_offset = ReadI64(in);
      break;
    }
    case 10: {
      cs.index_page_offset = ReadI64(in);
      break;
    }
    case 11: {
      cs.dictionary_page_offset = ReadI64(in);
      break;
    }
    case 12: {
      if (opts.include_statistics) {
        ParseStatistics(in, cs);
      } else {
        SkipField(in, fh.type);
      }
      break;
    } // statistics
    case 13: { // encoding_stats: list<PageEncodingStats>
      if (!opts.include_statistics) {
        SkipField(in, fh.type);
        break;
      }
      auto lh = ReadListHeader(in);
      cs.encoding_stats.reserve(lh.size);
      for (uint32_t i = 0; i < lh.size; i++) {
        PageEncodingStat s;
        int16_t sid = 0;
        while (true) {
          auto sfh = ReadFieldHeader(in, sid);
          if (sfh.type == 0) break;
          switch (sfh.id) {
          case 1: s.page_type = ReadI32(in); break;
          case 2: s.encoding = ReadI32(in); break;
          case 3: s.count = ReadI32(in); break;
          default: SkipField(in, sfh.type); break;
          }
        }
        cs.encoding_stats.push_back(s);
      }
      break;
    }
    case 14: {
      if (opts.include_statistics) {
        cs.bloom_offset = ReadI64(in);
      } else {
        (void)ReadI64(in);
      }
      break;
    } // bloom_filter_offset (common)
    case 15: {
      if (opts.include_statistics) {
        cs.bloom_length = ReadI64(in);
      } else {
        (void)ReadI64(in);
      }
      break;
    } // bloom_filter_length (common)
    case 16: { // size_statistics: SizeStatistics
      if (!opts.include_statistics) {
        SkipField(in, fh.type);
        break;
      }
      int16_t sid = 0;
      while (true) {
        auto sfh = ReadFieldHeader(in, sid);
        if (sfh.type == 0) break;
        if (sfh.id == 1)
          cs.unencoded_byte_array_data_bytes = ReadI64(in);
        else
          SkipField(in, sfh.type); // level histograms: not used here
      }
      break;
    }
    default:
      SkipField(in, fh.type);
      break;
    }
  }
}

// parse a ColumnChunk, and descend into meta_data when present
static void ParseColumnChunk(TInput &in, ColumnStats &out,
                             const MetadataParseOptions &opts) {
  int16_t last_id = 0;
  while (true) {
    auto fh = ReadFieldHeader(in, last_id);
    if (fh.type == 0)
      break;
    switch (fh.id) {
    case 1: {
      SkipBinary(in);
      break;
    } // file_path (always discarded)
    case 2: {
      (void)ReadI64(in); // file_offset: not used by any consumer, skip
      break;
    }
    case 3: { // meta_data (ColumnMetaData)
      ParseColumnMeta(in, out, opts);
      break;
    }
    case 4: { // offset_index_offset (i64)
      out.offset_index_offset = ReadI64(in);
      break;
    }
    case 5: { // offset_index_length (i32)
      out.offset_index_length = ReadI32(in);
      break;
    }
    case 6: { // column_index_offset (i64)
      out.column_index_offset = ReadI64(in);
      break;
    }
    case 7: { // column_index_length (i32)
      out.column_index_length = ReadI32(in);
      break;
    }
    // skip everything else
    default:
      SkipField(in, fh.type);
      break;
    }
  }
}

// A RowGroup.sorting_columns entry (parquet.thrift SortingColumn), as parsed
// off the wire before we know whether the file's creator is trusted. Applied
// to rg.columns[column_idx] only after the whole RowGroup struct has been
// read, so it does not matter whether field 4 arrives before or after field 1
// on the wire (our own writer always emits 1 then 4, but a malformed/foreign
// file is not assumed to).
struct RawSortingColumn {
  int32_t column_idx;
  bool descending;
  bool nulls_first;
};

// FIX: correct RowGroup field IDs (columns=1, total_byte_size=2, num_rows=3)
static void ParseRowGroup(TInput &in, RowGroupStats &rg,
                          const MetadataParseOptions &opts) {
  int16_t last_id = 0;
  std::vector<RawSortingColumn> raw_sorting_columns;
  while (true) {
    auto fh = ReadFieldHeader(in, last_id);
    if (fh.type == 0)
      break;

    switch (fh.id) {
    case 1: { // columns: list<ColumnChunk>
      auto lh = ReadListHeader(in);
      rg.columns.reserve(lh.size);
      for (uint32_t i = 0; i < lh.size; i++) {
        ColumnStats cs;
        ParseColumnChunk(in, cs, opts); // <-- go via ColumnChunk
        rg.columns.push_back(std::move(cs));
      }
      break;
    }
    case 2:
      rg.total_byte_size = ReadI64(in);
      break;
    case 3:
      rg.num_rows = ReadI64(in);
      break;
    case 5:
      rg.file_offset = ReadI64(in);
      break;
    case 6:
      rg.total_compressed_size = ReadI64(in);
      break;
    case 4: { // sorting_columns: list<SortingColumn>
      auto lh = ReadListHeader(in);
      raw_sorting_columns.reserve(lh.size);
      for (uint32_t i = 0; i < lh.size; i++) {
        RawSortingColumn sc{-1, false, false};
        int16_t sc_last = 0;
        while (true) {
          auto sfh = ReadFieldHeader(in, sc_last);
          if (sfh.type == 0)
            break;
          switch (sfh.id) {
          case 1:
            sc.column_idx = ReadI32(in);
            break;
          case 2:
            sc.descending = ReadBool(sfh.type);
            break;
          case 3:
            sc.nulls_first = ReadBool(sfh.type);
            break;
          default:
            SkipField(in, sfh.type);
            break;
          }
        }
        raw_sorting_columns.push_back(sc);
      }
      break;
    }
    default:
      SkipField(in, fh.type);
      break;
    }
  }

  for (const auto &sc : raw_sorting_columns) {
    if (sc.column_idx < 0 || (size_t)sc.column_idx >= rg.columns.size())
      continue; // malformed/foreign file: out-of-range index, ignored not fatal
    ColumnStats &cs = rg.columns[(size_t)sc.column_idx];
    cs.is_sorted = true;
    cs.sort_descending = sc.descending;
    cs.sort_nulls_first = sc.nulls_first;
  }
}

// ------------------- Schema Walker -------------------

// `budget` is how many SchemaElements the list still holds: a node cannot claim
// more children than exist, which bounds the reserve() and, with the depth
// cap, the recursion a hostile footer can force.
static std::vector<SchemaElement>
WalkSchema(TInput &in, int remaining, uint32_t &budget, int depth,
           const std::string &parent_path = "") {
  if (remaining < 0 || static_cast<uint32_t>(remaining) > budget)
    throw std::runtime_error("Parquet schema: num_children exceeds the schema element count (corrupt footer)");
  if (depth > kMaxSkipDepth)
    throw std::runtime_error("Parquet schema: nesting deeper than 64 levels (corrupt footer)");
  budget -= static_cast<uint32_t>(remaining);
  std::vector<SchemaElement> nodes;
  nodes.reserve(remaining);

  for (int i = 0; i < remaining; i++) {
    SchemaElement elem = ParseSchemaElement(in);
    elem.full_name =
        parent_path.empty() ? elem.name : parent_path + "." + elem.name;

    if (elem.num_children > 0) {
      elem.children = WalkSchema(in, elem.num_children, budget, depth + 1, elem.full_name);
    }

    nodes.push_back(std::move(elem));
  }
  return nodes;
}

static inline bool IsOptional(const SchemaElement &elem) {
  return elem.repetition_type == 1;
}

// A leaf's scalar logical type: its annotation, else derived from the physical
// type. Shared by the scalar branch of EmitSchemaEntry and by the legacy 2-level
// list branch (which wraps the result in "array<...>") so the two cannot drift.
// Mirrored by the WalkLeaves fallback — the map entry this produces is what
// WalkLeaves actually finds, so the two must agree.
static std::string ResolveScalarLogicalType(const SchemaElement &elem) {
  if (!elem.logical_type.empty()) return elem.logical_type;
  if (elem.physical_type == "int96") {
    // INT96 has exactly one meaning in the Parquet spec: a nanosecond timestamp
    // (Impala/Hive legacy). It carries no ConvertedType/LogicalType annotation,
    // so without this the schema reports logical "int96" and the timestamp never
    // gets retagged. The decoder converts the 12-byte wire value to int64 nanos,
    // so the logical type it advertises must match what consumers receive.
    return "timestamp[ns]";
  }
  if (elem.type_length > 0 && elem.physical_type == "fixed_len_byte_array") {
    return "fixed_len_byte_array[" + std::to_string(elem.type_length) + "]";
  }
  if (elem.physical_type == "byte_array" ||
      elem.physical_type == "fixed_len_byte_array") {
    return "binary";
  }
  if (!elem.physical_type.empty()) return elem.physical_type;
  return "unknown";
}

// Does this LIST hold groups (STRUCT / MAP) at the bottom of its list nesting? Such a LIST has no
// Draken ARRAY form (an ARRAY holds scalars), so it is surfaced like a STRUCT / MAP: one JSON
// value per row (docs/UUID_AND_NESTED_COLUMNS_DESIGN.md §3.1, rugo/src/parquet/nested_json.hpp).
// A list of lists of scalars is NOT this case; it stays the nested ARRAY the scan already builds.
static bool ListHoldsGroups(const SchemaElement &list) {
  const SchemaElement *cur = &list;
  while (cur->logical_type == "array") {
    if (cur->children.size() != 1) return false;
    const SchemaElement &rep = cur->children[0];
    if (rep.children.empty()) return false;            // legacy 2-level list of a scalar
    if (rep.children.size() > 1) return true;          // legacy: the repeated group IS a struct element
    const SchemaElement &el = rep.children[0];
    if (el.children.empty()) return false;             // a scalar element
    if (el.logical_type != "array") return true;       // STRUCT or MAP element
    cur = &el;
  }
  return false;
}

static std::string ResolveArrayLogicalType(const SchemaElement &elem) {
  std::string child_type = "unknown";
  if (!elem.children.empty()) {
    const SchemaElement *cur = &elem.children[0];
    while (cur) {
      // A list of lists keeps every level: `array<array<int64>>`, not the leaf's `array<int64>`.
      if (cur->logical_type == "array")
        return "array<" + ResolveArrayLogicalType(*cur) + ">";
      if (!cur->logical_type.empty() && cur->logical_type != "struct") {
        child_type = cur->logical_type;
        break;
      }
      if (!cur->physical_type.empty() && cur->logical_type.empty() &&
          cur->children.empty()) {
        child_type = cur->physical_type;
        break;
      }
      if (cur->children.empty())
        break;
      cur = &cur->children[0];
    }
  }
  return "array<" + child_type + ">";
}

// A top-level column's field ids: its own, and for a 3-level LIST each level's
// element id (the shape write_schema emits; any other shape leaves the list empty).
static void SetFieldIds(const SchemaElement &elem, SchemaField &field) {
  field.field_id = elem.field_id;
  const SchemaElement *cur = &elem;
  while (cur->logical_type == "array" && cur->children.size() == 1 &&
         cur->children[0].children.size() == 1) {
    cur = &cur->children[0].children[0];
    field.element_field_ids.push_back(cur->field_id);
  }
}

static void EmitSchemaEntry(const SchemaElement &elem, bool ancestor_optional,
                            bool is_top_level,
                            std::vector<SchemaField> &columns,
                            std::unordered_map<std::string, std::string> &map) {
  const bool nullable = ancestor_optional || IsOptional(elem);
  const std::string canonical = CanonicalizeColumnName(
      elem.full_name.empty() ? elem.name : elem.full_name);

  // A VARIANT group (metadata + value [+ typed_value]) is folded from its leaves into
  // one JSON value per row exactly as a STRUCT is (nested_json.hpp); only the type it
  // reports differs.
  if (elem.logical_type == "struct" || elem.logical_type == "variant") {
    const char *as = elem.logical_type == "variant" ? "variant" : "json";
    if (is_top_level) {
      SchemaField field;
      field.name = canonical;
      field.physical_type = "struct";
      field.logical_type = as;
      field.nullable = nullable;
      SetFieldIds(elem, field);
      columns.push_back(std::move(field));
    }

    map[canonical] = as;

    for (const auto &child : elem.children) {
      EmitSchemaEntry(child, nullable, false, columns, map);
    }
    return;
  }

  if (elem.logical_type == "array" && ListHoldsGroups(elem)) {
    // A LIST of STRUCT / MAP: JSON text, exactly as a STRUCT / MAP column is.
    if (is_top_level) {
      SchemaField field;
      field.name = canonical;
      field.physical_type = "struct";
      field.logical_type = "json";
      field.nullable = nullable;
      SetFieldIds(elem, field);
      columns.push_back(std::move(field));
    }
    map[canonical] = "json";
    return;
  }

  if (elem.logical_type == "array") {
    std::string array_type = ResolveArrayLogicalType(elem);
    // FINITE_VECTOR(n) of FLOAT16 is draken's VECTOR_FP16 of dimension n; any
    // other element type reads as the ARRAY it is (draken has no other vector tag).
    if (elem.finite_vector_dim > 0 && array_type == "array<float16>")
      array_type = "vector_fp16(" + std::to_string(elem.finite_vector_dim) + ")";
    if (is_top_level) {
      SchemaField field;
      field.name = canonical;
      field.physical_type = "list";
      field.logical_type = array_type;
      field.nullable = nullable;
      SetFieldIds(elem, field);
      columns.push_back(std::move(field));
    }

    map[canonical] = array_type;
    return;
  }

  // Legacy 2-level list encoding: a REPEATED leaf with no LIST annotation, as
  // pre-annotation parquet-mr / Hive / Impala wrote it —
  //     message schema { repeated binary tags (UTF8); }
  // The element type is the node's OWN type (there is no wrapper group and no
  // child to walk), and the column is a list exactly as the 3-level form is: it
  // must be indistinguishable from here on, or the decoder produces list-shaped
  // output while this layer advertises a scalar and the two paths collide.
  //
  // Leaves only. A REPEATED *group* with no annotation is a legacy list of
  // structs, which is not supported anywhere else in the engine — it keeps
  // falling through to the scalar branch, exactly as before.
  //
  // The 3-level form never reaches here: its LIST group is caught by the branch
  // above, which returns without descending, so the inner `repeated group list`
  // is never visited. A MAP's `repeated group key_value` is likewise unreachable
  // (the MAP node has children and falls through without recursing).
  if (elem.repetition_type == 2 && elem.children.empty()) {
    const std::string array_type = "array<" + ResolveScalarLogicalType(elem) + ">";
    if (is_top_level) {
      SchemaField field;
      field.name = canonical;
      field.physical_type = "list";
      field.logical_type = array_type;
      // Deliberately `ancestor_optional`, not `nullable`: a REPEATED field has
      // no null state of its own — an absent value is an EMPTY list, never a
      // null one — so only an optional ancestor can make this column nullable.
      field.nullable = ancestor_optional;
      SetFieldIds(elem, field);
      columns.push_back(std::move(field));
    }

    map[canonical] = array_type;
    return;
  }

  const std::string logical = ResolveScalarLogicalType(elem);

  if (is_top_level) {
    SchemaField field;
    field.name = canonical;
    field.physical_type =
        elem.physical_type.empty() ? logical : elem.physical_type;
    field.logical_type = logical;
    field.nullable = nullable;
    SetFieldIds(elem, field);
    columns.push_back(std::move(field));
  }

  map[canonical] = logical;
}

static void
CollectSchemaArtifacts(const std::vector<SchemaElement> &top_level,
                       std::vector<SchemaField> &columns,
                       std::unordered_map<std::string, std::string> &map) {
  for (const auto &field : top_level) {
    EmitSchemaEntry(field, false, true, columns, map);
  }
  rugo::require_unique_column_names(
      "parquet file", columns.size(),
      [&](size_t i) -> const std::string & { return columns[i].name; });
}

// How rugo's created_by starts: the opteryx_core wheel writes "opteryx-rugo
// version X.Y.Z (build N)", the standalone rugo wheel "rugo version X.Y.Z".
// Anchored, so a tool that merely mentions rugo is not taken for it. Files are
// permanent: add a form here, never remove one. build_common.py's
// write_rugo_build_identity refuses to build a wheel that stamps anything else.
static constexpr std::string_view kRugoCreatedByPrefixes[] = {
    "opteryx-rugo version ", "rugo version "};

// Row-group sorting_columns is a claim the WRITER makes about its own bytes;
// unlike min/max stats (checkable via TestBloomFilter-style spot checks
// elsewhere), nothing here re-derives it from the data. So it is trusted only
// when `created_by` identifies rugo as the writer — a foreign tool's claim is
// parsed (ParseRowGroup already ran) and then discarded here, never surfaced.
static bool IsTrustedRugoWriter(const std::string &created_by) {
  for (std::string_view prefix : kRugoCreatedByPrefixes)
    if (created_by.starts_with(prefix)) return true;
  return false;
}

static FileStats ParseFileMeta(TInput &in, const MetadataParseOptions &opts) {
  FileStats fs;
  std::string created_by;

  int16_t last_id = 0;
  while (true) {
    auto fh = ReadFieldHeader(in, last_id);
    if (fh.type == 0)
      break;

    switch (fh.id) {
    case 2: { // schema (list<SchemaElement>)
      const auto schema_lh = ReadListHeader(in);
      uint32_t schema_budget = schema_lh.size > 0 ? schema_lh.size - 1 : 0;
      // The first SchemaElement is always the file's message-level root — a
      // Parquet-spec wrapper (pyarrow's "schema", arrow-rs's "arrow_schema",
      // Hive's "hive_schema", ...) whose own name must never appear in a
      // column's path, and nothing else about it is used. Parse it only to
      // learn how many top-level columns follow, then store those columns
      // themselves — not the wrapper — as fs.schema.
      SchemaElement msg_root = ParseSchemaElement(in);
      fs.schema = WalkSchema(in, msg_root.num_children, schema_budget, 0);
      break;
    }
    case 3:
      fs.num_rows = ReadI64(in);
      break;
    case 4: { // row_groups (list<RowGroup>)
      auto lh = ReadListHeader(in);
      fs.num_row_groups = static_cast<int64_t>(lh.size);
      if (opts.schema_only) {
        for (uint32_t i = 0; i < lh.size; i++) {
          SkipStruct(in);
        }
      } else {
        uint32_t limit = lh.size;
        if (opts.max_row_groups >= 0) {
          limit = std::min<uint32_t>(
              lh.size, static_cast<uint32_t>(opts.max_row_groups));
        }
        fs.row_groups.reserve(limit);
        for (uint32_t i = 0; i < lh.size; i++) {
          if (i < limit) {
            RowGroupStats rg;
            ParseRowGroup(in, rg, opts);
            fs.row_groups.push_back(std::move(rg));
          } else {
            SkipStruct(in);
          }
        }
      }
      break;
    }
    case 5: { // key_value_metadata: list<KeyValue>
      // Parsed unconditionally — including under schema_only/include_statistics
      // = false. This is where the draken logical descriptor lives (see
      // ApplyDrakenLogicalKV), and schema-only is exactly the read that wants
      // it; it is also a handful of short strings, not stats-class bulk.
      auto lh = ReadListHeader(in);
      for (uint32_t i = 0; i < lh.size; i++) {
        int16_t kv_last = 0;
        std::string key, value;
        while (true) {
          auto kvfh = ReadFieldHeader(in, kv_last);
          if (kvfh.type == 0)
            break;
          switch (kvfh.id) {
          case 1:
            key = ReadString(in);
            break;
          case 2:
            value = ReadString(in);
            break;
          default:
            SkipField(in, kvfh.type);
            break;
          }
        }
        if (!key.empty())
          fs.key_value_metadata.emplace(std::move(key), std::move(value));
      }
      break;
    }
    case 6: // created_by
      created_by = ReadString(in);
      break;
    default:
      SkipField(in, fh.type);
      break;
    }
  }

  // Trust gate: sorting_columns was parsed unconditionally above (field 4
  // arrives before field 6 on the wire in every writer, including our own),
  // so it must be revoked here, after created_by is known, for any file rugo
  // did not write itself. See IsTrustedRugoWriter.
  const bool trusted = IsTrustedRugoWriter(created_by);
  for (auto &rg : fs.row_groups) {
    for (auto &col : rg.columns) {
      // Recorded for every file, not only untrusted ones: the decoder branches
      // on provenance rather than merely losing a claim (see ColumnStats).
      col.writer_is_rugo = trusted;
      if (!trusted) {
        col.is_sorted = false;
        col.sort_descending = false;
        col.sort_nulls_first = false;
        col.has_sum = false;   // a foreign writer's `rugo.sum` is not ours
        col.sum = 0;
      }
    }
  }
  return fs;
}
// Per-leaf schema info, in the same order as schema leaves (= row group column order).
// Built once per file; applied to every row group by index — no hash lookups.
struct LeafInfo {
  std::string logical_type;
  int32_t repetition_type  = -1;
  int32_t max_def_level    =  0;
  int32_t max_rep_level    =  0;
  int32_t type_length      =  0;
  // See ColumnStats::list_def_thresholds. Index 0 unused; depth k reads at [k].
  std::vector<int32_t> list_def_thresholds;
};

// Walk the schema tree once, collecting one LeafInfo per physical leaf in
// schema order.  acc_def/acc_rep carry the running Dremel level counts.
static void WalkLeaves(
    const SchemaElement &elem,
    int32_t acc_def, int32_t acc_rep,
    const std::unordered_map<std::string, std::string> &logical_type_map,
    std::vector<LeafInfo> &out,
    std::vector<int32_t> &list_thresholds)
{
  // Accumulate Dremel levels for this node. A REPEATED node opens a new nesting
  // depth: record the def level reached BEFORE it is counted, which is exactly
  // the smallest def at which the list it introduces is non-null (every OPTIONAL
  // ancestor above it is then defined). REQUIRED ancestors contribute nothing, so
  // an all-required path yields 0 — a list that can never be null.
  const size_t thresholds_pushed = (elem.repetition_type == 2) ? 1u : 0u;
  if (elem.repetition_type == 2) { list_thresholds.push_back(acc_def); acc_def++; acc_rep++; }
  else if (elem.repetition_type == 1) { acc_def++; }

  if (elem.children.empty()) {
    // Physical leaf: resolve logical type then emit.
    const std::string canonical = CanonicalizeColumnName(
        elem.full_name.empty() ? elem.name : elem.full_name);

    LeafInfo li;
    li.repetition_type = elem.repetition_type;
    li.max_def_level   = acc_def;
    li.max_rep_level   = acc_rep;
    li.type_length     = elem.type_length;
    if (acc_rep > 0) {
      // Index 0 is unused so depth k reads at [k]; list_thresholds holds the
      // ancestors of THIS leaf, in depth order, one per REPEATED node.
      li.list_def_thresholds.reserve(list_thresholds.size() + 1);
      li.list_def_thresholds.push_back(0);
      li.list_def_thresholds.insert(li.list_def_thresholds.end(),
                                    list_thresholds.begin(), list_thresholds.end());
    }

    // Keyed by full name only: a bare-name alias let a nested field (a STRUCT member, a shredded
    // VARIANT field) overwrite the entry of a top-level column of the same name.
    auto it = logical_type_map.find(canonical);
    if (it != logical_type_map.end()) {
      li.logical_type = it->second;
    } else {
      // Fallback: derive from physical type (mirrors ApplyLogicalTypes).
      if (elem.physical_type == "int96") {
        li.logical_type = "timestamp[ns]";
      } else if (!elem.logical_type.empty()) {
        li.logical_type = elem.logical_type;
      } else if (elem.type_length > 0 &&
                 std::strcmp(elem.physical_type.c_str(), "fixed_len_byte_array") == 0) {
        li.logical_type = "fixed_len_byte_array[" +
                          std::to_string(elem.type_length) + "]";
      } else if (elem.physical_type == "byte_array" ||
                 elem.physical_type == "fixed_len_byte_array") {
        li.logical_type = "binary";
      } else if (!elem.physical_type.empty()) {
        li.logical_type = elem.physical_type;
      } else {
        li.logical_type = "unknown";
      }
    }

    out.push_back(std::move(li));
    if (thresholds_pushed) list_thresholds.pop_back();
    return;
  }

  for (const auto &child : elem.children) {
    WalkLeaves(child, acc_def, acc_rep, logical_type_map, out, list_thresholds);
  }
  if (thresholds_pushed) list_thresholds.pop_back();
}

// Apply per-leaf schema info to every row group's columns by position.
// Replaces both ApplyLogicalTypes and EnrichColumnStatsWithSchemaInfo.
static void ApplyLeafInfosByIndex(FileStats &fs,
                                  const std::vector<LeafInfo> &leaf_infos) {
  if (leaf_infos.empty()) return;
  const size_t n = leaf_infos.size();

  for (auto &rg : fs.row_groups) {
    const size_t cols = std::min(rg.columns.size(), n);
    for (size_t i = 0; i < cols; ++i) {
      auto &col       = rg.columns[i];
      const auto &li  = leaf_infos[i];
      col.logical_type       = li.logical_type;
      col.repetition_type    = li.repetition_type;
      col.max_definition_level = li.max_def_level;
      col.max_repetition_level = li.max_rep_level;
      col.list_def_thresholds  = li.list_def_thresholds;
      if (li.type_length > 0) col.type_length = li.type_length;
    }
  }
}

// Legacy min/max (Statistics fields 1/2) were written in SIGNED order by old
// writers, so for byte arrays ("a" < "é" inverted) and unsigned ints they bound
// the wrong range and pruning drops matching row groups. Kept only for types
// whose signed order is their real order (parquet-cpp's HasCorrectStatistics).
static void DropUntrustedLegacyMinMax(FileStats &fs) {
  for (auto &rg : fs.row_groups)
    for (auto &col : rg.columns) {
      if (!col.minmax_legacy) continue;
      const std::string &pt = col.physical_type;
      const bool signed_sort = (pt == "boolean" || pt == "int32" || pt == "int64" ||
                                pt == "float32" || pt == "float64") &&
                               !StatsLogicalIsUnsigned(col.logical_type);
      if (signed_sort) continue;
      col.has_min = col.has_max = false;
      col.min.clear();
      col.max.clear();
    }
}

// ------------------- Draken logical descriptor side channel -------------------
//
// rugo writes FileMetaData.key_value_metadata (parquet.thrift field 5) entries
// of the form
//     key   "draken.logical.<top-level column name>"
//     value "kind=<LogicalKind ordinal>[,<name>=<value>...]"
// for draken logical kinds parquet has NO logical type to express. Today that
// is IPV4 alone (draken DRAKEN_UINT32 plus a descriptor that lives on the
// VectorOwner, not in the DrakenVector) — without this the column is written as
// a bare unsigned integer and read back as one: well formed, wrong type, no
// error. See write_draken_logical_kv in _parquet_writer.hpp for the format and
// for why this is file-level rather than per column chunk.
//
// ABSENT MEANS "DON'T KNOW", NEVER "NOT IPV4". Every file written before this
// existed carries no entry, and an unparseable or unrecognised payload is
// treated the same way: the kind stays 0 and the column reads back exactly as
// it does today.
//
// The kind is recorded verbatim, NOT validated against the column's physical
// type here: this function reports what the file says. Whether a kind may be
// applied to a given column is the consumer's decision, and every consumer
// guards it (a descriptor is only ever attached to a physical type that can
// carry it) — see the IPV4 gates on the read paths.
static int ParseDrakenLogicalKind(const std::string &value) {
  static const char kKind[] = "kind=";
  const size_t kKindLen = sizeof(kKind) - 1;
  size_t pos = 0;
  while (pos < value.size()) {
    size_t end = value.find(',', pos);
    if (end == std::string::npos)
      end = value.size();
    if (value.compare(pos, kKindLen, kKind) == 0) {
      size_t d = pos + kKindLen;
      if (d >= end)
        return 0; // "kind=" with no digits — not a payload we wrote
      int kind = 0;
      for (size_t i = d; i < end; i++) {
        if (value[i] < '0' || value[i] > '9')
          return 0;
        kind = kind * 10 + (value[i] - '0');
        if (kind > 255)
          return 0;
      }
      return kind;
    }
    pos = end + 1;
  }
  return 0; // no `kind` pair — an annotation carrying only future fields
}

static void ApplyDrakenLogicalKV(FileStats &fs) {
  if (fs.key_value_metadata.empty())
    return;
  static const char kPrefix[] = "draken.logical.";
  const size_t kPrefixLen = sizeof(kPrefix) - 1;
  for (const auto &kv : fs.key_value_metadata) {
    if (kv.first.size() <= kPrefixLen ||
        kv.first.compare(0, kPrefixLen, kPrefix) != 0)
      continue;
    // The prefix is stripped WHOLE, so a column name containing dots comes
    // back intact.
    const std::string name = kv.first.substr(kPrefixLen);
    const int kind = ParseDrakenLogicalKind(kv.second);
    if (kind == 0)
      continue;
    for (auto &field : fs.schema_columns)
      if (field.name == name)
        field.draken_logical_kind = kind;
    for (auto &element : fs.schema)
      if (element.name == name)
        element.draken_logical_kind = kind;
    for (auto &rg : fs.row_groups)
      for (auto &col : rg.columns)
        if (col.name == name)
          col.draken_logical_kind = kind;
  }
}

// ------------------- Entry point -------------------

FileStats ReadParquetMetadataFromBuffer(const uint8_t *buf, size_t size,
                                        const MetadataParseOptions &opts) {
  if (size < 8) {
    throw std::runtime_error("Buffer too small");
  }

  // trailer is always last 8 bytes
  const uint8_t *trailer = buf + size - 8;

  if (memcmp(trailer + 4, "PAR1", 4) != 0)
    throw std::runtime_error("Not a parquet file");

  uint32_t footer_len = ReadLE32(trailer);
  // Widen before adding: footer_len is uint32 and a crafted footer_len near
  // UINT32_MAX would wrap the sum, pass the check, and underflow footer_start
  // below into a wild pointer. Matches the file-path variant's guard.
  if (static_cast<uint64_t>(footer_len) + 8 > static_cast<uint64_t>(size))
    throw std::runtime_error("Footer length invalid");

  const uint8_t *footer_start = buf + size - 8 - footer_len;
  const uint8_t *footer_end = buf + size - 8;

  TInput in{footer_start, footer_end};
  FileStats fs = ParseFileMeta(in, opts);

  // Build schema_columns + logical_type_map from the schema tree (single pass
  // over the schema — typically 105 nodes, not 23k row-group columns).
  std::unordered_map<std::string, std::string> logical_type_map;
  if (!fs.schema.empty()) {
    CollectSchemaArtifacts(fs.schema, fs.schema_columns, logical_type_map);
  }

  // Walk schema leaves once to collect per-leaf info in schema order.
  // Then apply to all row groups by index — no hash lookups per row group.
  if (!fs.row_groups.empty() && !fs.schema.empty()) {
    std::vector<LeafInfo> leaf_infos;
    leaf_infos.reserve(fs.schema_columns.size() > 0
                           ? fs.schema_columns.size()
                           : 64);
    std::vector<int32_t> list_thresholds;   // scratch: REPEATED ancestors of the current leaf
    for (const auto &field : fs.schema) {
      WalkLeaves(field, 0, 0, logical_type_map, leaf_infos, list_thresholds);
    }
    ApplyLeafInfosByIndex(fs, leaf_infos);
  }

  ApplyDrakenLogicalKV(fs);
  DropUntrustedLegacyMinMax(fs);

  return fs;
}

FileStats ReadParquetMetadataFromBuffer(const uint8_t *buf, size_t size) {
  MetadataParseOptions opts;
  return ReadParquetMetadataFromBuffer(buf, size, opts);
}

FileStats ReadParquetMetadata(const std::string &path,
                              const MetadataParseOptions &options) {
  std::ifstream file(path, std::ios::binary);
  if (!file.is_open()) {
    throw std::runtime_error("Unable to open parquet file: " + path);
  }

  file.seekg(0, std::ios::end);
  const std::streamoff file_size = file.tellg();
  if (file_size < 8) {
    throw std::runtime_error("File too small to be a parquet file");
  }

  file.seekg(file_size - 8);
  uint8_t trailer[8];
  file.read(reinterpret_cast<char *>(trailer), 8);
  if (file.gcount() != 8) {
    throw std::runtime_error("Failed to read parquet footer");
  }

  if (std::memcmp(trailer + 4, "PAR1", 4) != 0) {
    throw std::runtime_error("Not a parquet file");
  }

  const uint32_t footer_len = ReadLE32(trailer);
  if (static_cast<uint64_t>(footer_len) + 8 >
      static_cast<uint64_t>(file_size)) {
    throw std::runtime_error("Footer length invalid");
  }

  std::vector<uint8_t> buffer(static_cast<size_t>(footer_len) + 8);
  file.seekg(file_size - 8 - footer_len);
  file.read(reinterpret_cast<char *>(buffer.data()), footer_len);
  if (file.gcount() != static_cast<std::streamsize>(footer_len)) {
    throw std::runtime_error("Failed to read parquet footer metadata");
  }

  std::memcpy(buffer.data() + footer_len, trailer, 8);

  return ReadParquetMetadataFromBuffer(buffer.data(), buffer.size(), options);
}

FileStats ReadParquetMetadata(const std::string &path) {
  MetadataParseOptions opts;
  return ReadParquetMetadata(path, opts);
}

// ------------------- AggregateColumnStats -------------------
//
// StatsLogicalIsUnsigned now lives in metadata.hpp — the engine's
// stat_bytes_to_ordinal needs the same rule, and two copies would let the
// signedness decision drift between plan-time and runtime pruning.

// Compare two raw-bytes statistics values for a given physical type.
// Returns <0 if a < b, 0 if equal, >0 if a > b.
// Falls back to lexicographic for unrecognised types.
//
// An UNSIGNED column stores its magnitude in a signed int32/int64 slot, so any
// value at or above the signed midpoint has a NEGATIVE bit pattern. Comparing
// those as signed picks the WRONG winner when aggregating min-of-mins /
// max-of-maxes across row groups, which hands callers an inverted range and lets
// stats-based pruning discard files that genuinely match.
static int CompareStatBytes(const std::string &a, const std::string &b,
                             const std::string &physical_type,
                             const std::string &logical_type) {
  const bool is_unsigned = StatsLogicalIsUnsigned(logical_type);
  if (physical_type == "int32") {
    if (a.size() < 4 || b.size() < 4) return 0;
    if (is_unsigned) {
      uint32_t ua = 0, ub = 0;
      std::memcpy(&ua, a.data(), 4);
      std::memcpy(&ub, b.data(), 4);
      return (ua < ub) ? -1 : (ua > ub) ? 1 : 0;
    }
    int32_t va = 0, vb = 0;
    std::memcpy(&va, a.data(), 4);
    std::memcpy(&vb, b.data(), 4);
    return (va < vb) ? -1 : (va > vb) ? 1 : 0;
  }
  if (physical_type == "int64") {
    if (a.size() < 8 || b.size() < 8) return 0;
    if (is_unsigned) {
      uint64_t ua = 0, ub = 0;
      std::memcpy(&ua, a.data(), 8);
      std::memcpy(&ub, b.data(), 8);
      return (ua < ub) ? -1 : (ua > ub) ? 1 : 0;
    }
    int64_t va = 0, vb = 0;
    std::memcpy(&va, a.data(), 8);
    std::memcpy(&vb, b.data(), 8);
    return (va < vb) ? -1 : (va > vb) ? 1 : 0;
  }
  if (physical_type == "float32") {
    if (a.size() < 4 || b.size() < 4) return 0;
    float va = 0.0f, vb = 0.0f;
    std::memcpy(&va, a.data(), 4);
    std::memcpy(&vb, b.data(), 4);
    return (va < vb) ? -1 : (va > vb) ? 1 : 0;
  }
  if (physical_type == "float64") {
    if (a.size() < 8 || b.size() < 8) return 0;
    double va = 0.0, vb = 0.0;
    std::memcpy(&va, a.data(), 8);
    std::memcpy(&vb, b.data(), 8);
    return (va < vb) ? -1 : (va > vb) ? 1 : 0;
  }
  // byte_array, fixed_len_byte_array, boolean, int96: lexicographic
  return a.compare(b);
}

// The value domain D a row group's distinct count implies: the D for which
// n rows drawn uniformly from D values are expected to hold d distinct ones,
// d = D(1 - e^(-n/D)). Strictly increasing in D towards n, so for 0 < d < n
// there is exactly one D >= d; d >= n (every row distinct) bounds nothing and
// returns +inf. Bisection on the bracket [d, hi], hi doubled until it holds d.
static double DistinctDomainEstimate(double d, double n) {
  if (d <= 0.0) return 0.0;
  if (d >= n) return std::numeric_limits<double>::infinity();
  auto expected = [n](double domain) { return -domain * std::expm1(-n / domain); };
  double lo = d, hi = 2.0 * d;
  while (expected(hi) < d) {
    lo = hi;
    hi *= 2.0;
    if (hi > 1e18) return std::numeric_limits<double>::infinity();
  }
  for (int i = 0; i < 64 && hi - lo > 0.5; ++i) {
    const double mid = 0.5 * (lo + hi);
    if (expected(mid) < d) lo = mid; else hi = mid;
  }
  return hi;
}

// AggregateColumnStats' typed VARIANT leaves (metadata.hpp says which and why).
static void AppendVariantLeafStats(const FileStats &fs, std::vector<AggColumnStat> &result) {
  static const std::string kTyped = ".typed_value";
  const std::vector<ColumnStats> &first = fs.row_groups[0].columns;
  for (size_t leaf = 0; leaf < first.size(); ++leaf) {
    const ColumnStats &col = first[leaf];
    const std::string &name = col.name;
    if (name.size() <= kTyped.size() ||
        name.compare(name.size() - kTyped.size(), kTyped.size(), kTyped) != 0)
      continue;
    const bool text = col.physical_type == "byte_array" && col.logical_type == "varchar";
    if (!text && !(col.physical_type == "int64" && col.logical_type == "int64")) continue;
    if (col.max_repetition_level != 0) continue;
    auto ndv = fs.key_value_metadata.find(std::string(rugo_parquet::kFileNdvKeyPrefix) + name);
    if (ndv == fs.key_value_metadata.end()) continue;

    const std::string value_name = name.substr(0, name.size() - kTyped.size()) + ".value";
    size_t value = first.size();
    for (size_t k = 0; k < first.size(); ++k) {
      if (first[k].name == value_name) { value = k; break; }
    }
    if (value == first.size()) continue;

    AggColumnStat agg;
    agg.name = name;
    agg.variant_leaf = true;
    agg.physical_type = col.physical_type;
    agg.logical_type = col.logical_type;
    bool whole = true;
    for (const RowGroupStats &rg : fs.row_groups) {
      if (rg.columns.size() != first.size() || rg.columns[leaf].null_count < 0 ||
          !rugo::chunk_holds_nothing(rg.columns[value])) {
        whole = false;
        break;
      }
      agg.null_count += rg.columns[leaf].null_count;
    }
    if (!whole) continue;

    bool exact = false;
    int64_t count = 0;
    if (!rugo_parquet::parse_file_ndv(ndv->second, &exact, &count))
      throw std::runtime_error("parquet footer: malformed " + ndv->first + " value '" + ndv->second + "'");
    // A sketch's count is not a floor; the writer only sketches past 1024 values.
    agg.distinct_count = exact ? count : 1024;
    agg.distinct_estimate = count;
    if (text) {
      auto mcv = fs.key_value_metadata.find(std::string(rugo_parquet::kFileMcvKeyPrefix) + name);
      if (mcv != fs.key_value_metadata.end() &&
          !rugo_parquet::parse_file_mcv(mcv->second, &agg.frequent))
        throw std::runtime_error("parquet footer: malformed " + mcv->first + " value");
    }
    result.push_back(std::move(agg));
  }
}

std::vector<AggColumnStat> AggregateColumnStats(const FileStats &fs) {
  // Build display-name → index map from schema_columns (top-level only).
  ankerl::unordered_dense::map<std::string, size_t> col_index;
  col_index.reserve(fs.schema_columns.size());
  std::vector<AggColumnStat> result;
  result.reserve(fs.schema_columns.size());

  for (size_t i = 0; i < fs.schema_columns.size(); ++i) {
    col_index[fs.schema_columns[i].name] = i;
    AggColumnStat agg;
    agg.name = fs.schema_columns[i].name;
    result.push_back(std::move(agg));
  }

  // Tracks columns whose distinct_count can no longer be trusted: a row group
  // without the statistic, or a nested leaf (leaf-level NDVs say nothing about
  // the display column). Parallel to `result`.
  std::vector<uint8_t> distinct_poisoned(result.size(), 0);
  // distinct_estimate's inputs, parallel to `result` and poisoned with it: the
  // sum of the row groups' counts (also a hard ceiling), the non-null rows they
  // cover, and how many row groups contributed. See
  // AggColumnStat::distinct_estimate.
  std::vector<int64_t> distinct_ceiling(result.size(), 0);
  std::vector<int64_t> distinct_rows(result.size(), 0);
  std::vector<int64_t> distinct_groups(result.size(), 0);
  // Whether any two row groups' ranges OVERLAPPED during the merge (or a range
  // was unknown). Without an overlap the merge is exact up to the boundary
  // values touching row groups may share — tighter than any sketch — so the
  // file-level KMV estimate below is applied only where an overlap left the
  // merge a bracket.
  std::vector<uint8_t> distinct_overlapped(result.size(), 0);
  // Same idea for the sum: poisoned by any chunk without one (or a nested leaf,
  // or an overflowing fold). `sum_seen` starts every column unknown until its
  // first chunk contributes.
  std::vector<uint8_t> sum_poisoned(result.size(), 0);
  // The one leaf a nested column's null count is read from (see the null count).
  std::vector<std::string> null_leaf(result.size());

  for (const auto &rg : fs.row_groups) {
    for (const auto &col : rg.columns) {
      // Map leaf path to top-level display name (everything before first dot).
      const std::string &col_name = col.name;
      size_t dot = col_name.find('.');
      std::string display = (dot == std::string::npos)
                                ? col_name
                                : col_name.substr(0, dot);

      auto it = col_index.find(display);
      if (it == col_index.end()) continue;
      AggColumnStat &agg = result[it->second];

      // Capture physical/logical type from first leaf encountered.
      if (agg.physical_type.empty() && !col.physical_type.empty()) {
        agg.physical_type = col.physical_type;
        agg.logical_type  = col.logical_type;
      }

      // Merge distinct_count BEFORE the min/max updates below extend the
      // running range — disjointness is judged against the range of the row
      // groups already merged. See AggColumnStat::distinct_count for the rule.
      if (!distinct_poisoned[it->second]) {
        if (dot != std::string::npos || col.distinct_count < 0) {
          distinct_poisoned[it->second] = 1;
          agg.distinct_count = -1;
        } else {
          // distinct_estimate's inputs. The row group's non-null rows: an
          // unknown null count makes them all rows, which only lowers the
          // implied domain (the safe direction).
          const int64_t present =
              rg.num_rows - (col.null_count > 0 ? col.null_count : 0);
          distinct_ceiling[it->second] += col.distinct_count;
          distinct_rows[it->second] += present;
          distinct_groups[it->second] += 1;

          if (agg.distinct_count < 0) {
            agg.distinct_count = col.distinct_count;
          } else {
            // disjoint: no value in common. touching: the ranges meet at one
            // end, so at most that one boundary value is shared - the sum
            // less one is still a floor. A sorted key whose runs straddle row
            // groups (TPC-H l_orderkey: an order's lines split across a
            // boundary) is touching at most boundaries; taking the max there
            // floored it at a quarter of its count.
            bool disjoint = false;
            bool touching = false;
            if (col.has_min && col.has_max && agg.has_min && agg.has_max) {
              const int above = CompareStatBytes(col.min, agg.max_bytes,
                                                 agg.physical_type, agg.logical_type);
              const int below = CompareStatBytes(col.max, agg.min_bytes,
                                                 agg.physical_type, agg.logical_type);
              disjoint = above > 0 || below < 0;
              touching = !disjoint && (above == 0 || below == 0);
            }
            if (disjoint) {
              agg.distinct_count += col.distinct_count;
            } else if (touching) {
              agg.distinct_count += std::max<int64_t>(0, col.distinct_count - 1);
            } else {
              distinct_overlapped[it->second] = 1;
              if (col.distinct_count > agg.distinct_count)
                agg.distinct_count = col.distinct_count;
            }
          }
        }
      }

      // Aggregate sum (see AggColumnStat::has_sum).
      if (!sum_poisoned[it->second]) {
        __int128 folded = 0;
        if (dot != std::string::npos || !col.has_sum ||
            __builtin_add_overflow(agg.sum, col.sum, &folded)) {
          sum_poisoned[it->second] = 1;
          agg.has_sum = false;
          agg.sum = 0;
        } else {
          agg.sum = folded;
          agg.has_sum = true;
        }
      }

      // Aggregate null count. A nested column's leaves each count the rows THAT
      // LEAF holds nothing in, so their sum is not the column's null rows (a
      // shredded VARIANT's read as 28 nulls a row). A VARIANT's `metadata` leaf
      // is required inside its group: null exactly where the column is. Any
      // other column of more than one leaf states no null count.
      bool counts_nulls = true;
      if (dot != std::string::npos) {
        if (fs.schema_columns[it->second].logical_type == "variant") {
          counts_nulls = col_name == display + ".metadata";
        } else if (null_leaf[it->second].empty()) {
          null_leaf[it->second] = col_name;
        } else if (null_leaf[it->second] != col_name) {
          agg.null_count_complete = false;
        }
      }
      if (counts_nulls && agg.null_count_complete) {
        if (col.null_count >= 0) {
          agg.null_count += col.null_count;
        } else {
          agg.null_count_complete = false;
        }
      }

      // Aggregate uncompressed size (sum across row groups and, for a
      // nested column, across every leaf rolled into this display name).
      if (col.total_uncompressed_size > 0) {
        agg.total_uncompressed_size += col.total_uncompressed_size;
      }

      // Aggregate min: keep the smallest value.
      if (col.has_min) {
        if (!agg.has_min ||
            CompareStatBytes(col.min, agg.min_bytes, agg.physical_type,
                             agg.logical_type) < 0) {
          agg.min_bytes = col.min;
          agg.has_min   = true;
        }
      }

      // Aggregate max: keep the largest value.
      if (col.has_max) {
        if (!agg.has_max ||
            CompareStatBytes(col.max, agg.max_bytes, agg.physical_type,
                             agg.logical_type) > 0) {
          agg.max_bytes = col.max;
          agg.has_max   = true;
        }
      }
    }
  }

  for (size_t i = 0; i < result.size(); ++i) {
    AggColumnStat &agg = result[i];
    if (distinct_poisoned[i] || agg.distinct_count < 0) continue;
    // The domain D the row groups imply, POOLED: the mean count of a row
    // group against its mean row count. Near saturation the inversion is very
    // sensitive to a group's sampling noise, so a per-group maximum is biased
    // high (measured +28% at d/n = 0.97); the mean is not. Then the file's own
    // expected count over its N non-null rows: D(1 - e^(-N/D)), N when D is
    // unbounded.
    const double rows = static_cast<double>(distinct_rows[i]);
    const double groups = static_cast<double>(distinct_groups[i]);
    if (groups == 0.0) continue;
    const double domain = DistinctDomainEstimate(
        static_cast<double>(distinct_ceiling[i]) / groups, rows / groups);
    const double expected =
        std::isinf(domain) ? rows : -domain * std::expm1(-rows / domain);
    const double estimate =
        std::min(expected, static_cast<double>(distinct_ceiling[i]));
    agg.distinct_estimate = std::max(agg.distinct_count,
                                     static_cast<int64_t>(std::llround(estimate)));
  }

  // The writer's file-level count (`rugo.ndv.<column>`, file_ndv.hpp)
  // supersedes the row-group merge above, which can only bracket an unsorted
  // column's NDV between the max and the sum of its row groups' counts.
  // Trusted only from a file rugo wrote (the created_by gate every row-group
  // column records); a malformed value there is an error, not a guess.
  const bool rugo_writer = !fs.row_groups.empty() && !fs.row_groups[0].columns.empty() &&
                           fs.row_groups[0].columns[0].writer_is_rugo;
  if (rugo_writer) {
    for (size_t i = 0; i < result.size(); ++i) {
      AggColumnStat &agg = result[i];
      // The writer's most frequent values (file_mcv.hpp), same trust rule.
      auto mt = fs.key_value_metadata.find(
          std::string(rugo_parquet::kFileMcvKeyPrefix) + agg.name);
      if (mt != fs.key_value_metadata.end() &&
          !rugo_parquet::parse_file_mcv(mt->second, &agg.frequent))
        throw std::runtime_error("parquet footer: malformed " + mt->first + " value");
      auto it = fs.key_value_metadata.find(
          std::string(rugo_parquet::kFileNdvKeyPrefix) + agg.name);
      if (it == fs.key_value_metadata.end()) continue;
      bool exact = false;
      int64_t count = 0;
      if (!rugo_parquet::parse_file_ndv(it->second, &exact, &count))
        throw std::runtime_error("parquet footer: malformed " + it->first + " value '" +
                                 it->second + "'");
      if (exact) {
        // Exact: both the floor and the estimate.
        agg.distinct_count = count;
        agg.distinct_estimate = count;
      } else if (agg.distinct_count >= 0 && distinct_overlapped[i]) {
        // Estimate, where the merge could only bracket the count: kept inside
        // what the row groups make certain — at least the merged floor, at
        // most the sum of their exact counts. Without a floor it is not
        // applied, keeping distinct_estimate -1 exactly when distinct_count is
        // (AggColumnStat's contract).
        agg.distinct_estimate = std::min(std::max(count, agg.distinct_count),
                                         distinct_ceiling[i]);
      }
    }
    AppendVariantLeafStats(fs, result);
  }

  return result;
}
