#pragma once
// rugo/src/vortex/decode.hpp — decode a row range of one top-level column of a Vortex file
// into Draken buffers (docs/VORTEX_FORMAT_PROPOSAL.md §2.4-§2.8, §5.2). Pure C++, no Python.
//
// Implemented so far — integer, float, bool, date, timestamp, utf8 and binary columns stored as:
//   layouts  vortex.struct, vortex.zoned / vortex.stats (data child only), vortex.chunked,
//            vortex.dict, vortex.flat
//   arrays   vortex.primitive, vortex.constant, vortex.bool, vortex.ext, vortex.masked,
//            vortex.sequence, vortex.zigzag, fastlanes.for, fastlanes.bitpacked (with patches),
//            vortex.alp, vortex.alprd, vortex.dict, vortex.sparse, vortex.runend,
//            vortex.datetimeparts, vortex.varbinview, vortex.varbin, vortex.fsst, vortex.onpair
// Strings are materialised into Draken slots; a dictionary does not yet reach Draken as a
// dict-shaped vector.
// Anything else is refused by name ("... is not implemented yet"), never skipped.

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include "avro/avro_reader.hpp"   // AvroColumn: the carrier the ORC reader also uses
#include "envelope.hpp"

namespace rugo::vortex {

// The DrakenType a column of `dtype` decodes to, or -1 with `refusal` saying why it is not
// decoded: the one place that decides, for planning and decoding alike. `time_unit` is a
// TIMESTAMP64's stored unit (0 ns, 1 us, 2 ms, 3 s); `precision` and `scale` a DECIMAL's.
int column_draken_type(const DType& dtype, std::string& refusal, uint8_t& time_unit, uint8_t& precision, uint8_t& scale);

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
