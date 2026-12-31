#pragma once
#include <cstdint>
#include <string>
#include <unordered_map>
#include <vector>

#include "file_mcv.hpp"

struct MetadataParseOptions {
  bool schema_only = false;
  bool include_statistics = true;
  int64_t max_row_groups = -1;
};

struct LogicalTypeInfo {
  std::string type_name; // e.g. "STRING", "TIMESTAMP_MILLIS", "DECIMAL"
  // Additional logical type parameters could be added here if needed
};

// One ColumnMetaData.encoding_stats entry (parquet.thrift PageEncodingStats):
// `count` pages of `page_type` (0 DATA_PAGE, 2 DICTIONARY_PAGE, 3 DATA_PAGE_V2)
// use `encoding`.
struct PageEncodingStat {
  int32_t page_type = -1;
  int32_t encoding = -1;
  int32_t count = 0;
};

// `int8`..`int64` / `uint8`..`uint64` — the logical spellings metadata.cpp gives
// a plain integer column (a bare physical `int32`/`int64` carries "" instead,
// which callers treat as plain signed). Shared by the PageIndex range tests and
// the decoder's integer dictionary search so the two admit the same columns.
inline bool IsPlainIntegerLogical(const std::string &lt) {
  const size_t s = (!lt.empty() && lt[0] == 'u') ? 1 : 0;
  if (lt.compare(s, 3, "int") != 0) return false;
  const std::string w = lt.substr(s + 3);
  return w == "8" || w == "16" || w == "32" || w == "64";
}

// A FINITE_VECTOR(n) of FLOAT16 leaf: FLBA(2) under the "vector_fp16(n)" logical
// type metadata.cpp gives the column. Decoded as raw FLBA(2) values and built as
// draken VECTOR_FP16 (column_materialize.cpp materialize_vector_fp16).
inline bool IsVectorFp16Leaf(const std::string &lt, int32_t type_length) {
  return type_length == 2 && lt.rfind("vector_fp16(", 0) == 0;
}

// The same column of a table that stores its vectors as LIST<FLOAT> (Iceberg): the scan
// gives the leaf the logical type the table declares (parquet_field_names.hpp).
inline bool IsVectorFp32Leaf(const std::string &lt, const std::string &physical_type) {
  return physical_type == "float32" && lt.rfind("vector_fp16(", 0) == 0;
}

struct ColumnStats {
  std::string name;          // joined path_in_schema: "a.b.c"
  std::string physical_type; // e.g. "INT64", "BYTE_ARRAY"
  std::string logical_type;  // e.g. "STRING", "TIMESTAMP_MILLIS", "DECIMAL"

  // Sizes & counts
  int64_t num_values = -1;
  int64_t total_uncompressed_size = -1;
  int64_t total_compressed_size = -1;

  // Offsets
  int64_t data_page_offset = -1;
  int64_t index_page_offset = -1;
  int64_t dictionary_page_offset = -1;
  int64_t column_chunk_file_offset = -1;  // Optional ColumnChunk.file_offset

  // Statistics
  bool has_min = false;
  bool has_max = false;
  std::string min;
  std::string max;
  // min or max came from the deprecated Statistics fields 1/2, whose sort order
  // is signed bytes; only trusted for signed-sort types (see the parse pass).
  bool minmax_legacy = false;
  int64_t null_count = -1;
  int64_t distinct_count = -1;

  // Bloom filter
  int64_t bloom_offset = -1;
  int64_t bloom_length = -1;

  // Page Index (Parquet 2.x). All -1 when the file was written without page indexes.
  // column_index = per-page min/max/null_count (for predicate pruning)
  // offset_index = per-page byte offset + compressed length (to skip pages on read)
  int64_t column_index_offset = -1;
  int32_t column_index_length = -1;
  int64_t offset_index_offset = -1;
  int32_t offset_index_length = -1;

  // Encodings & codec
  std::vector<int32_t> encodings;
  int32_t codec = -1;

  // Schema information
  int32_t repetition_type = -1;  // 0=REQUIRED, 1=OPTIONAL, 2=REPEATED
  int32_t max_definition_level = -1;
  int32_t max_repetition_level = -1;

  // Per-nesting-depth definition-level thresholds for a REPEATED (list) column.
  // Size is max_repetition_level + 1; index 0 is unused so depth k reads at [k].
  // list_def_thresholds[k] is the SMALLEST definition level at which the list at
  // depth k is non-null; that level plus one is the smallest at which it holds at
  // least one entry (a REPEATED node always contributes exactly one def level).
  //
  // These replace the constants 2k-1 / 2k, which are correct ONLY when every
  // schema node on the path is OPTIONAL. A `required` element, a `required` LIST
  // group, or the legacy 2-level `repeated <leaf>` encoding all shift them, and
  // the offsets cannot be recovered downstream: max_definition_level alone has
  // already collapsed the per-node repetition types away. Derived in WalkLeaves,
  // which is the one place that still sees them.
  //
  // Empty for a non-repeated column (max_repetition_level == 0).
  std::vector<int32_t> list_def_thresholds;

  // Width of FIXED_LEN_BYTE_ARRAY values (bytes). 0 for other physical types.
  int32_t type_length = 0;

  // Raw key/value metadata (flattened for now)
  std::unordered_map<std::string, std::string> key_value_metadata;

  // The chunk's exact integer sum (`rugo.sum`, chunk_sum.hpp), decoded from the
  // key_value_metadata above. has_sum is false when the chunk carries none, when
  // the text does not parse, and ALWAYS in a file rugo did not write (same trust
  // gate as is_sorted below) — false means NOT TRACKED, never zero.
  bool has_sum = false;
  __int128 sum = 0;

  // Clustering: set from the row group's SortingColumn (parquet.thrift) ONLY
  // when the file's `created_by` footer field identifies rugo as the writer
  // (see ParseFileMeta in metadata.cpp) — a foreign-written file's claimed
  // sorting_columns is parsed but then discarded, never surfaced here.
  bool is_sorted = false;
  bool sort_descending = false;
  bool sort_nulls_first = false;

  // True when the file's `created_by` identifies rugo as the writer (same gate
  // as is_sorted above, kept rather than only consumed). The decoder needs the
  // verdict, not just its side effect: a PLAIN page following dictionary pages
  // is OUR writer's ratified cardinality decision on a rugo file and is honoured,
  // but on a foreign file it is that writer's own budget — parquet-cpp overflows
  // on a dictionary-PAGE BYTE cap, which long values blow through at low
  // cardinality — so it carries no information about the encoding's value to us.
  // See the byte_array branch in decode_column.cpp.
  bool writer_is_rugo = false;

  // Draken logical-descriptor KIND recovered from the file's key-value
  // metadata (0 = the file carries no annotation for this column, which means
  // "don't know", NEVER "no descriptor"). See ApplyDrakenLogicalKV.
  int draken_logical_kind = 0;

  // Statistics.is_min_value_exact / is_max_value_exact (fields 8 / 7): `min` /
  // `max` ARE the chunk's values rather than bounds. False when the writer did
  // not say, or when only the legacy min/max (fields 1 / 2) were present —
  // unknown is not exact. Every pruning use treats min/max as bounds and is
  // sound either way; a consumer that returns them AS values must check these.
  // Appended last: every field above keeps its offset.
  bool min_exact = false;
  bool max_exact = false;

  // ColumnMetaData.encoding_stats (field 13), verbatim; empty when the writer
  // stated none. Parsed under include_statistics, like the bloom location.
  std::vector<PageEncodingStat> encoding_stats;
  // SizeStatistics.unencoded_byte_array_data_bytes (field 16, member 1): the
  // chunk's BYTE_ARRAY payload bytes, length prefixes excluded. -1 = not stated.
  int64_t unencoded_byte_array_data_bytes = -1;
};

struct RowGroupStats {
  int64_t num_rows = 0;
  int64_t total_byte_size = 0;
  // RowGroup.file_offset (5) / total_compressed_size (6), optional: the row
  // group's first byte and the sum of its chunks' compressed bytes, -1 when
  // the writer omitted them. Informational — a reader locates every chunk by
  // its own ColumnChunk offsets, and under rugo's grouped layout a row group's
  // chunks are interleaved with its block-mates', so [file_offset,
  // file_offset + total_compressed_size) brackets MORE than the row group.
  int64_t file_offset = -1;
  int64_t total_compressed_size = -1;
  std::vector<ColumnStats> columns;
};

struct SchemaElement {
  std::string name;
  std::string full_name;
  std::string physical_type;
  std::string logical_type;
  int num_children = 0;
  int32_t type_length = 0; // for FIXED_LEN_BYTE_ARRAY (e.g. flba5)
  int32_t scale = 0;       // for DECIMAL
  int32_t precision = 0;   // for DECIMAL
  int32_t repetition_type = -1;
  int32_t field_id = -1;   // the schema's field id (Iceberg writes one on every field); -1 = absent
  // FINITE_VECTOR(num_elements) (LogicalType union member 20) on a LIST-shaped
  // group; 0 = not one. The group's logical_type stays "array": it IS the
  // canonical 3-level list structure, so every list walk applies unchanged.
  int32_t finite_vector_dim = 0;
  // Draken logical-descriptor kind (see ColumnStats::draken_logical_kind).
  // Stamped on TOP-LEVEL elements only — the annotation is keyed by the
  // column's top-level name. Carried here so the column-patch writer, which
  // rebuilds its ColumnInputs from this tree, does not silently drop it.
  int draken_logical_kind = 0;
  std::vector<SchemaElement> children;
};

struct SchemaField {
  std::string name;
  std::string physical_type;
  std::string logical_type;
  bool nullable = true;
  // Draken logical-descriptor kind (see ColumnStats::draken_logical_kind).
  int draken_logical_kind = 0;
  // The column's schema field_id (-1 = absent); for a 3-level LIST, each level's
  // element field_id from the outermost down (-1 where absent), else empty.
  int32_t field_id = -1;
  std::vector<int32_t> element_field_ids;
};

struct FileStats {
  int64_t num_rows = 0;
  std::vector<RowGroupStats> row_groups;
  std::vector<SchemaElement> schema;
  std::vector<SchemaField> schema_columns;
  // FileMetaData.key_value_metadata (parquet.thrift field 5), verbatim. rugo
  // writes "draken.logical.<column>" entries here for draken logical kinds
  // parquet cannot express; see write_draken_logical_kv in _parquet_writer.hpp
  // and ApplyDrakenLogicalKV in metadata.cpp. Foreign keys are kept, not
  // interpreted.
  std::unordered_map<std::string, std::string> key_value_metadata;
  // How many row groups the footer lists - set even under schema_only, which parses
  // none of them (row_groups stays empty there). Appended last: every field above keeps
  // its offset.
  int64_t num_row_groups = 0;
};

FileStats ReadParquetMetadata(const std::string &path,
                             const MetadataParseOptions &options);
FileStats ReadParquetMetadata(const std::string &path);
FileStats ReadParquetMetadataFromBuffer(const uint8_t *buf, size_t size,
                                        const MetadataParseOptions &options);
FileStats ReadParquetMetadataFromBuffer(const uint8_t *buf, size_t size);

inline FileStats ReadParquetMetadataC(const char *path) {
  return ReadParquetMetadata(std::string(path));
}

inline FileStats ReadParquetMetadataC(const char *path,
                                      const MetadataParseOptions &options) {
  return ReadParquetMetadata(std::string(path), options);
}

// Helper functions to convert enums to strings
const char *EncodingToString(int32_t enc);
const char *CompressionCodecToString(int32_t codec);

// New functions for bloom filter testing
bool TestBloomFilter(const std::string &file_path, int64_t bloom_offset,
                     int64_t bloom_length, const std::string &value);

// In-memory sibling of TestBloomFilter: probe a bloom filter whose serialized
// bytes (header + bitset) are already in memory, rather than reading them from a
// file. `data`/`len` span exactly the bloom region (the `bloom_length` bytes the
// footer records). `value` is the PLAIN-encoded needle bytes, encoded identically
// to the writer's bloom_hashes (int32=4 LE, int64=8 LE, byte_array=raw). Returns
// true if the value MAY be present, false only if it is provably absent. Exposed
// as rugo.rugo_native.bloom_filter_bytes_maybe_contains; the pipeline no longer
// probes blooms on the remote path (the writer puts them in the file tail).
bool TestBloomFilterBytes(const uint8_t *data, size_t len,
                          const std::string &value);

// Aggregated per-column statistics across all row groups.
// Used by the planning phase to extract min/max/null_count without building
// per-row-group Python dicts.
// E33: does this logical type mark the column UNSIGNED? Matches the innermost
// "uint<width>" so a LIST leaf ("array<uint32>") is caught too — same rule as
// decode_column.cpp's IntType detection and rugo.parquet.decode_value.
//
// Lives in the header, not in metadata.cpp, because two callers need it and a
// second copy is exactly the drift this rule exists to prevent: AggregateColumnStats'
// CompareStatBytes (metadata.cpp) and the engine's stat_bytes_to_ordinal
// (src/cpp/engine/parquet_stat_ordinal.hpp), which must agree about signedness or
// a runtime min/max filter prunes row groups that genuinely match.
inline bool StatsLogicalIsUnsigned(const std::string &lt) {
  size_t pos = lt.rfind("uint");
  return pos != std::string::npos && pos + 4 < lt.size() &&
         lt[pos + 4] >= '0' && lt[pos + 4] <= '9';
}

struct AggColumnStat {
  std::string name;          // top-level (display) name
  std::string physical_type; // from ColumnStats leaf
  std::string logical_type;  // from ColumnStats leaf (enriched by schema)
  std::string min_bytes;     // raw bytes of the minimum value (global min of mins)
  std::string max_bytes;     // raw bytes of the maximum value (global max of maxes)
  int64_t null_count = 0;
  int64_t total_uncompressed_size = 0;  // sum of ColumnStats.total_uncompressed_size
                                         // across every row group (and, for a nested
                                         // column, every leaf rolled into this display
                                         // name) -- the on-disk uncompressed footprint,
                                         // for planner byte-size estimation.
  // File-level NDV merged from per-row-group Statistics.distinct_count (rugo's
  // writer emits a real hash-derived count for bloom-eligible columns). -1 when
  // ANY row group lacks the statistic, or the column is a nested leaf — a
  // partial merge would under-count, and unknown is not zero. Merge rule:
  // disjoint row-group value ranges sum their counts (each range holds its own
  // values); ranges that only touch at one end sum less one (at most the
  // boundary value is shared); overlapping ranges take the max (the safe floor — the true NDV
  // lies between max and sum, and under-counting only makes downstream
  // equality-selectivity LESS aggressive). See AggregateColumnStats.
  int64_t distinct_count = -1;
  // File-level NDV ESTIMATE, for costing: `distinct_count` is a floor, and for
  // a key spread over every row group it is pinned at about one row group's
  // row count (each group nearly all-distinct, every range overlapping) — 65,536
  // for a 1e8-distinct join key, which flips build sides. The row groups' mean
  // count d over their mean n non-null rows is inverted under uniform sampling,
  // d = D(1 - e^(-n/D)), for the domain D it implies (unbounded when d >= n),
  // and the file reports the count its own N non-null
  // rows are expected to hold, D(1 - e^(-N/D)) (N when D is unbounded), capped
  // by the sum of the row groups' counts and floored at `distinct_count` (so a
  // file of disjoint row groups keeps its exact sum). -1 exactly when
  // `distinct_count` is.
  int64_t distinct_estimate = -1;
  bool has_min = false;
  bool has_max = false;
  bool null_count_complete = true;
  // File-level exact integer sum: the sum of every row group's `rugo.sum`
  // (ColumnStats::has_sum). has_sum is false when ANY row group's chunk lacks
  // one, for a nested leaf, or when the fold overflows __int128 — a partial sum
  // is not a sum, and unknown is not zero.
  bool has_sum = false;
  __int128 sum = 0;
  // The writer's most frequent values (`rugo.mcv.<column>`, file_mcv.hpp):
  // hash prefix and lower-bound row count, heaviest first. Empty = NOT STATED
  // (no key, or a file rugo did not write), never "no frequent values".
  std::vector<rugo_parquet::FileMcvEntry> frequent;
  // A typed leaf of a shredded VARIANT, named by its Parquet column path
  // (AggregateColumnStats appends these after the top-level columns).
  bool variant_leaf = false;
};

// Aggregate column statistics across all row groups in a single C++ pass.
// Binary comparison avoids decoding intermediate values — only the winner
// per column is decoded by the caller (Cython).
//
// After the top-level columns, one entry per typed leaf of a shredded VARIANT
// (`variant_leaf`), named by its Parquet column path
// (`data.typed_value.kind.typed_value`): the null count, the writer's file-level
// distinct count and, for a string leaf, its most frequent values. Only from a
// file rugo wrote, for a string or int64 leaf, and only where the leaf's sibling
// `value` chunk holds nothing in every row group - the leaf then holds every
// value the path has, so the figures are the path's. No bounds, sum or size.
std::vector<AggColumnStat> AggregateColumnStats(const FileStats &fs);
