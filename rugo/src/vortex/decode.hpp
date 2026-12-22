#pragma once
// rugo/src/vortex/decode.hpp — decode a row range of one top-level column of a Vortex file
// into Draken buffers (docs/VORTEX_FORMAT_PROPOSAL.md §2.4-§2.8, §5.2). Pure C++, no Python.
//
// Implemented so far — integer, float, bool, date, timestamp, decimal, utf8 and binary columns;
// lists of the integer, float, bool, utf8 and binary values to any depth as ARRAY; and structs,
// or lists holding structs, as NVARCHAR JSON text (the Parquet nested-JSON rules), stored as:
//   layouts  vortex.struct (the root, and struct columns), vortex.zoned / vortex.stats (data
//            child only), vortex.chunked, vortex.dict, vortex.flat
//   arrays   vortex.primitive, vortex.constant, vortex.bool, vortex.ext, vortex.masked,
//            vortex.sequence, vortex.zigzag, fastlanes.for, fastlanes.bitpacked (with patches),
//            vortex.alp, vortex.alprd, vortex.dict, vortex.sparse, vortex.runend,
//            vortex.datetimeparts, vortex.decimal, vortex.decimal_byte_parts, vortex.varbinview,
//            vortex.varbin, vortex.fsst, vortex.onpair, vortex.list, vortex.listview,
//            vortex.fixed_size_list, vortex.struct
// decode_column gives one value per row; decode_dictionary_column keeps a dictionary as values and codes.
// Anything else is refused by name ("... is not implemented yet"), never skipped.

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include "avro/avro_reader.hpp"   // AvroColumn: the carrier the ORC reader also uses
#include "envelope.hpp"

namespace rugo::vortex {

// What a column decodes to, beyond its DrakenType: a TIMESTAMP64's stored unit (0 ns, 1 us,
// 2 ms, 3 s); a DECIMAL's precision and scale; an ARRAY's levels of nesting (1 = a plain array)
// and its innermost element's DrakenType.
struct ColumnInfo {
    uint8_t time_unit = 1;
    uint8_t precision = 0;
    uint8_t scale = 0;
    uint8_t array_depth = 0;
    int element_type = -1;
};

// The DrakenType a column of `dtype` decodes to, or -1 with `refusal` saying why it is not
// decoded: the one place that decides, for planning and decoding alike.
int column_draken_type(const DType& dtype, std::string& refusal, ColumnInfo& info);

// Where a file's segments are in memory: one pointer per FileTail::segments entry, each to
// that segment's `length` bytes; null for a segment that was not read (§9.17 R1). Decoding
// a null segment fails, naming it.
using SegmentTable = std::vector<const uint8_t*>;

// The table for a file held whole in memory (mapped or read): every segment, in place.
SegmentTable whole_file_segments(const FileTail& tail, const uint8_t* file, size_t file_size);

// The segments decode_column reads for rows [begin, end) of field `field`, appended to `out`
// (§9.17 R2; repeats are possible). Throws where decode_column would refuse the layout.
void column_segments(const FileTail& tail, size_t field, uint64_t begin, uint64_t end, std::vector<uint32_t>& out);

// Rows [begin, end) of top-level field `field` of the file's root struct. The result owns
// draken_malloc'd buffers; validity is NULL when every row in the range is valid.
avro::AvroColumn decode_column(const FileTail& tail, const SegmentTable& segments,
                               size_t field, uint64_t begin, uint64_t end);

// The same rows left as a dictionary: `out` has `dict_len` values in its value buffers and one
// `codes` entry per row, validity per row. False, with `out` untouched, when decode_column must be
// used: the rows are not all in one dictionary, it holds as many values as there are rows or more,
// or the column is not a string, number, date or timestamp (a decimal's dictionary would be tagged
// as a timestamp by NativeScanColumnBuilder). Throws on a malformed dictionary.
bool decode_dictionary_column(const FileTail& tail, const SegmentTable& segments,
                              size_t field, uint64_t begin, uint64_t end, avro::AvroColumn& out);

// A column's zone table as stored integers (a date is days, a timestamp its ticks): zone z
// covers rows [z * zone_len, (z + 1) * zone_len). `has_value[z]` is 0 when the zone holds no
// non-null value; min and max are then meaningless. `null_count` is empty when the zone table
// does not record vortex.null_count.
struct ZoneBounds {
    uint64_t zone_len = 0;
    std::vector<int64_t> min, max;
    std::vector<uint8_t> has_value;
    std::vector<uint64_t> null_count;
};

// Top-level field `field`'s zone bounds into `out`. False when there are none this reader
// reads: the column is not an integer (other than u64), date or timestamp, or its layout is
// neither vortex.zoned with vortex.min and vortex.max nor vortex.stats with Min and Max.
// Throws on a zone table that is malformed.
bool column_zone_bounds(const FileTail& tail, const SegmentTable& segments, size_t field, ZoneBounds& out);

// The segments column_zone_bounds reads for field `field`, appended to `out`; none when it
// reads no zone bounds for the column.
void zone_segments(const FileTail& tail, size_t field, std::vector<uint32_t>& out);

// Top-level field `field`'s statistics from the file's tail (FileTail::field_stats), for the
// columns column_zone_bounds reads: min and max as stored integers when both are recorded exact
// (`has_bounds`), and the null count when recorded. False when the file records nothing for it.
struct FileColumnStats {
    bool has_bounds = false;
    int64_t min = 0, max = 0;
    bool has_null_count = false;
    uint64_t null_count = 0;
};
bool column_file_stats(const FileTail& tail, size_t field, FileColumnStats& out);

}  // namespace rugo::vortex
