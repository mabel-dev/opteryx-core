#pragma once
// src/cpp/engine/typed_null_columns.hpp — an untyped NULL column takes a declared type.
//
// A bare NULL, and a CASE whose every row took a NULL branch, reach a write sink as a
// DRAKEN_NULL column. The parquet writer has no type to give one and stores INT32, so the
// file disagrees with the relation's schema and the relation can no longer be read.

#include <memory>
#include <vector>

#include "engine/engine.hpp"

namespace opteryx::engine {

// `m` with each DRAKEN_NULL column replaced by an all-NULL column of its declared type;
// `m` itself when it has none. `declared[i]` is column i's type in the element-chain form
// (decode_elem_chain): its own level first, then an ARRAY's elements. Empty = leave as is.
inline MorselPtr type_null_columns(const MorselPtr& m,
                                   const std::vector<std::vector<int>>& declared, ErrCtx& err) {
    MorselPtr out;
    for (size_t i = 0; i < m->columns.size() && i < declared.size(); ++i) {
        if (m->columns[i].view.type != DRAKEN_NULL || declared[i].empty()) continue;
        const std::vector<EmptyColElem> chain = decode_elem_chain(declared[i]);
        auto schema = std::make_shared<CxxMorsel>();
        schema->columns.push_back(make_empty_col(
            chain[0].type, chain[0].lt, std::vector<EmptyColElem>(chain.begin() + 1, chain.end())));
        // Every row is the gather's NULL row: the path an outer join's unmatched rows take.
        const std::vector<uint32_t> order(m->num_rows(), kGatherNullRow);
        MorselPtr nulls = gather_rows({schema}, order, 0, order.size(), {}, {}, {}, err);
        if (err.code != 0) return m;
        if (out == nullptr) {
            out = std::make_shared<CxxMorsel>();
            out->columns = m->columns;
            out->names = m->names;
        }
        out->columns[i] = nulls->columns[0];
    }
    return out == nullptr ? m : out;
}

}  // namespace opteryx::engine
