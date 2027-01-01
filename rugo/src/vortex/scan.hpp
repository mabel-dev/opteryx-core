#pragma once
// rugo/src/vortex/scan.hpp — a Vortex scan's shared state, on the scan output contract every
// rugo scan shares (rugo/src/_scan_common.hpp; docs/VORTEX_FORMAT_PROPOSAL.md §9.8).
//
// Built once at plan time from the files and the projected columns: each file's tail parsed
// once, and the scan cut into units of work, each a row range of one file starting on its zone
// grid, less the zones the prune terms drop. decode_unit is const and safe from any number of
// threads: the engine's workers claim units and decode them inline. Pure C++, no Python, no
// opteryx.
//
// A local file is mapped through the process-wide LocalFileTable. A remote one
// (docs/VORTEX_FORMAT_PROPOSAL.md §9.17; only with RUGO_ENABLE_HTTP) is read in ranges: every
// remote file's tail in one batch at open, then the zone tables the prune terms test; each
// unit fetches the segments its projected columns read, in one batch, on the worker that
// claimed it, and decodes from those bytes.

#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "../_scan_common.hpp"
#include "decode.hpp"   // SegmentTable
#include "envelope.hpp"
#include "fetch.hpp"    // RemoteAccess (RUGO_ENABLE_HTTP)

namespace rugo::vortex {

// One conjunct of a WHERE the scan tests against its columns' zone bounds: `column` indexes the
// scan's columns, the values are the column's stored integers (a date is days since 1970-01-01,
// a timestamp its ticks). The same shape as the ORC reader's (rugo/src/orc/orc_reader.hpp).
enum class PruneOp : uint8_t { Eq = 0, NotEq = 1, Gt = 2, GtEq = 3, Lt = 4, LtEq = 5, InList = 6 };

struct PruneTerm {
    uint32_t column = 0;
    PruneOp op = PruneOp::Eq;
    std::vector<int64_t> values;   // one; InList: every listed value
};

// A term from an op code, for bindings that cannot name a scoped enum; VortexScan refuses a bad code.
inline PruneTerm prune_term(uint32_t column, uint8_t op, std::vector<int64_t> values) {
    return PruneTerm{column, static_cast<PruneOp>(op), std::move(values)};
}

// Rows [begin, end) of file `file`.
struct ScanUnit {
    uint32_t file = 0;
    uint64_t begin = 0;
    uint64_t end = 0;
};

// Where a scan's files are read from: parallel to its paths, the URL to GET ("" = the path is
// local and is mapped), the file's size in bytes (required for a remote file) and the version a
// remote file must still be at when it is read ("" = it is write-once); with RUGO_ENABLE_HTTP, how the GETs authenticate and coalesce.
struct ScanSources {
    std::vector<std::string> urls;
    std::vector<uint64_t> sizes;
    std::vector<std::string> versions;
#ifdef RUGO_ENABLE_HTTP
    RemoteAccess access;
#endif
};

// One unit's bounds on a column, folded from the zones it overlaps (a zone it shares with a
// neighbouring unit counts whole, which only widens them). `bounded` false: the column has
// no zone bounds in that file. min and max are stored integers, valid when `any_value`;
// `nulls` is valid when `nulls_known`.
struct UnitKeyBounds {
    bool bounded = false;
    bool any_value = false;
    int64_t min = 0, max = 0;
    bool nulls_known = false;
    uint64_t nulls = 0;
};

class VortexScan {
public:
    // `columns` are the projected top-level column names, in output order; empty for a scan
    // that reads no column (COUNT(*)). `unit_rows` is a multiple of 8192. Throws
    // std::runtime_error naming the file and the problem: a file that cannot be mapped or
    // parsed, a missing column, or a column whose dtype differs from the first file's.
    // `terms` drop the zones none of whose rows can pass them; a unit never spans a dropped zone.
    // `sources` says where each path is read from; a remote file without RUGO_ENABLE_HTTP is refused.
    VortexScan(std::vector<std::string> paths, ScanSources sources, std::vector<std::string> columns,
               uint64_t unit_rows, const std::vector<PruneTerm>& terms);

    size_t unit_count() const { return units_.size(); }
    const ScanUnit& unit(size_t i) const { return units_[i]; }
    const std::string& path(uint32_t file) const { return files_[file].path; }
    uint64_t total_rows() const { return total_rows_; }
    uint64_t rows_pruned() const { return rows_pruned_; }   // rows in zones the terms dropped
    size_t column_count() const { return columns_.size(); }
    // Why projected column `column` is not decoded, "" when it is: column_draken_type's
    // refusal for the first file's dtype, which every file shares (the constructor checks).
    std::string column_refusal(size_t column) const;

    // Unit i's projected columns into `out`: one ColumnOut per projected column, in order;
    // `out.free_fn` is draken_free. Throws std::runtime_error naming the file and the column.
    void decode_unit(size_t i, MorselRef& out) const;

    // Rows [begin, end) of file `file` (an index into the paths, in order), as decode_unit
    // decodes a unit; `out.unit_idx` is -1. Throws std::runtime_error as decode_unit does, and
    // for a range outside the file.
    void decode_rows(uint32_t file, uint64_t begin, uint64_t end, MorselRef& out) const;
    size_t file_count() const { return files_.size(); }

    // Every unit's bounds on projected column `column` (unit order), from the zone tables
    // column_zone_bounds reads. Throws std::runtime_error naming a zone table that cannot be read.
    std::vector<UnitKeyBounds> unit_key_bounds(size_t column) const;

private:
    struct OpenFile {
        std::string path;
        std::string url;                                // "" = local
        std::string version;
        std::shared_ptr<LocalFileTable::File> handle;   // local: keeps the mapping alive
        uint64_t size = 0;
        std::unique_ptr<FileTail> tail;
        SegmentTable segments;                          // local: every segment, in the mapping
        std::vector<size_t> fields;                     // root field of each projected column
    };

    // Bytes a remote read holds, and the segment table pointing into them; for a local file the
    // table is the file's own and nothing is held.
    struct Segments {
        SegmentTable table;
#ifdef RUGO_ENABLE_HTTP
        Fetched held;
#endif
    };
    // Remote file `f`'s segments listed in `want` fetched in one batch, into `out`: a table with
    // those segments and every other one null.
    void segments_for(const OpenFile& f, const std::vector<uint32_t>& want, Segments& out) const;
    // The table column_zone_bounds reads root field `field` from: a local file's own, or a remote
    // file's zone-table segments fetched into `holder`.
    const SegmentTable& zone_table_for(const OpenFile& f, size_t field, Segments& holder) const;

    std::vector<OpenFile> files_;
#ifdef RUGO_ENABLE_HTTP
    RemoteAccess access_;
#endif
    std::vector<std::string> columns_;
    std::vector<ScanUnit> units_;
    uint64_t total_rows_ = 0;
    uint64_t rows_pruned_ = 0;
};

}  // namespace rugo::vortex
