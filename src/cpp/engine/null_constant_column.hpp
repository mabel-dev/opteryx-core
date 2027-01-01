#pragma once
// src/cpp/engine/null_constant_column.hpp — an all-NULL or one-value column of any type,
// `n` rows long, at no per-row cost. Shared by GROUP BY ROLLUP's masked keys
// (native_grouping_expand.hpp) and the scans' fill of a projected column a file does not
// hold (AbsentValues, and native_parquet_scan_source.hpp).

#include <cstdint>
#include <memory>
#include <stdexcept>
#include <utility>
#include <vector>

#include "core/buffers.h"        // DrakenVector
#include "core/vector_alloc.h"   // draken_zero_sel, draken_zero_validity
#include "core/vector_owner.h"   // VectorOwner, OwnedBuffer
#include "morsels/cxx_morsel.h"  // CxxColumn

namespace opteryx::engine {

// A constant-shaped view of `src`'s first data slot, `n` rows long, with `validity`:
// null = every row valid, else a process-wide shared mask.
//
// The payload is BORROWED, never copied: `data_source` holds the source column's owner
// alive, which is the sanctioned borrowing path (see vector_owner.h — `data_buf` and
// `arena_buf` stay null exactly because the bytes live in the source). `selection`
// points at draken's process-wide shared global, which is never freed and so is not
// owned here either. The net cost is one VectorOwner allocation per column
// per call — no per-row work at all.
//
// `src` must hold at least one data slot: the view reads `data[0]` for every row.
//
// Type and logical type ride along from the source, so a TIMESTAMP64 keeps its
// MANDATORY descriptor (a timestamp vector with a null logical_type is a hard error
// in draken) and a DECIMAL keeps its precision/scale.
inline CxxColumn constant_column(const CxxColumn& src, uint32_t n, uint8_t* validity = nullptr) {
    DrakenVector v = src.view;
    v.selection   = draken_zero_sel(n);
    v.data_length = 1;
    v.length      = n;
    v.validity    = validity;
    // No layout hints survive the reshape: this is neither the source's shape nor a
    // known-identity selection. 0 == "don't know", which is always safe.
    v.flags       = 0;

    auto owner = std::make_shared<VectorOwner>(v, OwnedBuffer<void>(nullptr),
                                               OwnedBuffer<uint8_t>(nullptr));
    owner->logical_type = src.own ? src.own->logical_type : nullptr;
    // Null when the source column is itself unowned (a constant/zero-column morsel);
    // borrowing from nothing is the source's own lifetime story, not a new one.
    owner->data_source  = src.own;

    CxxColumn out;
    out.view = v;
    out.own  = std::move(owner);
    return out;
}

// `constant_column`, every row NULL.
inline CxxColumn null_constant_column(const CxxColumn& src, uint32_t n) {
    return constant_column(src, n, const_cast<uint8_t*>(draken_zero_validity(n)));
}

// What the rows of a file hold in a column the file leaves out, where the table says: an
// Iceberg identity partition value. Planning builds it; a scan reads it only for a column
// it finds absent.
struct AbsentValues {
    std::shared_ptr<CxxMorsel> values;   // one column of one valid row per distinct value
    std::vector<int32_t> value_of;       // per file, per column: a column of `values`, or -1 = NULL
    size_t columns = 0;                  // the columns of each file's run in `value_of`

    void set(std::shared_ptr<CxxMorsel> v, std::vector<int32_t> of, size_t files, size_t ncols) {
        if (of.size() != files * ncols)
            throw std::invalid_argument("absent values: one entry per column per file");
        for (const int32_t at : of)
            if (at < -1 || (at >= 0 && static_cast<size_t>(at) >= v->columns.size()))
                throw std::invalid_argument("absent values: an entry names no value");
        for (const CxxColumn& c : v->columns)
            if (c.view.length != 1 || c.view.data_length != 1 || c.view.validity != nullptr)
                throw std::invalid_argument("absent values: a value is one valid row");
        values = std::move(v);
        value_of = std::move(of);
        columns = ncols;
    }

    // The value of `column` in `file`, or nullptr when it is NULL.
    const CxxColumn* at(size_t file, size_t column) const {
        if (value_of.empty()) return nullptr;
        const int32_t k = value_of[file * columns + column];
        return k < 0 ? nullptr : &values->columns[static_cast<size_t>(k)];
    }
};

}  // namespace opteryx::engine
