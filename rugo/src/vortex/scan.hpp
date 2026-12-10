#pragma once
// rugo/src/vortex/scan.hpp — a Vortex scan's shared state, on the scan output contract every
// rugo scan shares (rugo/src/_scan_common.hpp; docs/VORTEX_FORMAT_PROPOSAL.md §9.8).
//
// Built once at plan time from the files and the projected columns: each file mapped through
// the process-wide LocalFileTable, its tail parsed once, and the scan cut into units of work,
// each a row range of one file starting on its zone grid, less the zones the prune terms drop. decode_unit is const and safe from
// any number of threads: the engine's workers claim units and decode them inline. Pure C++,
// no Python, no opteryx.

#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "../_scan_common.hpp"
#include "envelope.hpp"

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

class VortexScan {
public:
    // `columns` are the projected top-level column names, in output order; empty for a scan
    // that reads no column (COUNT(*)). `unit_rows` is a multiple of 8192. Throws
    // std::runtime_error naming the file and the problem: a file that cannot be mapped or
    // parsed, a missing column, or a column whose dtype differs from the first file's.
    // `terms` drop the zones none of whose rows can pass them; a unit never spans a dropped zone.
    VortexScan(std::vector<std::string> paths, std::vector<std::string> columns, uint64_t unit_rows,
               const std::vector<PruneTerm>& terms);

    size_t unit_count() const { return units_.size(); }
    const ScanUnit& unit(size_t i) const { return units_[i]; }
    const std::string& path(uint32_t file) const { return files_[file].path; }
    uint64_t total_rows() const { return total_rows_; }
    uint64_t rows_pruned() const { return rows_pruned_; }   // rows in zones the terms dropped
    size_t column_count() const { return columns_.size(); }

    // Unit i's projected columns into `out`: one ColumnOut per projected column, in order;
    // `out.free_fn` is draken_free. Throws std::runtime_error naming the file and the column.
    void decode_unit(size_t i, MorselRef& out) const;

private:
    struct OpenFile {
        std::string path;
        std::shared_ptr<LocalFileTable::File> handle;   // keeps the mapping alive
        const uint8_t* data = nullptr;
        size_t size = 0;
        std::unique_ptr<FileTail> tail;
        std::vector<size_t> fields;                     // root field of each projected column
    };

    std::vector<OpenFile> files_;
    std::vector<std::string> columns_;
    std::vector<ScanUnit> units_;
    uint64_t total_rows_ = 0;
    uint64_t rows_pruned_ = 0;
};

}  // namespace rugo::vortex
