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
// decoded: the one place that decides, for planning and decoding alike.
int column_draken_type(const DType& dtype, std::string& refusal);

// Rows [begin, end) of top-level field `field` of the file's root struct. `file` is the
// whole file. The result owns draken_malloc'd buffers; validity is NULL when every row in
// the range is valid.
avro::AvroColumn decode_column(const FileTail& tail, const uint8_t* file, size_t file_size,
                               size_t field, uint64_t begin, uint64_t end);

// A column's zone table as stored integers (a date is days, a timestamp its ticks): zone z
// covers rows [z * zone_len, (z + 1) * zone_len). `has_value[z]` is 0 when the zone holds no
// non-null value; min and max are then meaningless.
struct ZoneBounds {
    uint64_t zone_len = 0;
    std::vector<int64_t> min, max;
    std::vector<uint8_t> has_value;
};

// Top-level field `field`'s zone bounds into `out`. False when there are none this reader
// reads: the column is not an integer (other than u64), date or timestamp, or its layout is
// not vortex.zoned with vortex.min and vortex.max. Throws on a zone table that is malformed.
// shortcut: vortex.stats (the older edition's zone table) is not read; read it with the writer (P4).
bool column_zone_bounds(const FileTail& tail, const uint8_t* file, size_t file_size, size_t field, ZoneBounds& out);

}  // namespace rugo::vortex
