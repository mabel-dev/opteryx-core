#pragma once
// src/cpp/engine/row_lineage.hpp — the row ids a compaction carries into its outputs
// (opteryx/constants/row_identity.py, ROW_LINEAGE_ID / ROW_LINEAGE_SEQUENCE).

#include <cstdint>
#include <cstring>
#include <memory>
#include <vector>

#include "engine/engine.hpp"

namespace opteryx::engine {

// `m` with the NULLs of its row id and sequence number columns filled: the id is the first
// row id of the row's file plus its ordinal there, the sequence number is the file's. The
// A file whose first row id is -1 has rows with no id yet: theirs, and their sequence
// number, stay NULL. The `file` and `ordinal` columns, which say where the row came from, are dropped. Each of
// the last four arguments is a column's position. All four columns are INT64.
inline MorselPtr fill_row_lineage(const MorselPtr& m, const std::vector<int64_t>& first_row_ids,
                                  const std::vector<int64_t>& sequences, size_t id, size_t sequence,
                                  size_t file, size_t ordinal, ErrCtx& err) {
    const size_t positions[] = {id, sequence, file, ordinal};
    for (size_t p : positions) {
        if (p >= m->columns.size() || m->columns[p].view.type != DRAKEN_INT64) {
            err.code = 1;
            err.msg = "row lineage: a column is missing or is not INT64";
            return m;
        }
    }
    const uint32_t n = m->num_rows();
    const DrakenVector& files = m->columns[file].view;
    const DrakenVector& ordinals = m->columns[ordinal].view;
    const auto* file_data = static_cast<const int64_t*>(files.data);
    const auto* ordinal_data = static_cast<const int64_t*>(ordinals.data);
    if (files.validity != nullptr || ordinals.validity != nullptr) {
        err.code = 1;
        err.msg = "row lineage: a row has no address";
        return m;
    }
    for (uint32_t i = 0; i < n; ++i) {
        if (static_cast<uint64_t>(file_data[files.selection[i]]) >= first_row_ids.size()) {
            err.code = 1;
            err.msg = "row lineage: a row is from a file the scan did not list";
            return m;
        }
    }

    auto fill = [&](const DrakenVector& held, auto&& inherited) {
        uint8_t* validity = nullptr;
        auto* data = static_cast<int64_t*>(draken_malloc(static_cast<size_t>(n == 0 ? 1 : n) * 8u));
        const auto* values = static_cast<const int64_t*>(held.data);
        for (uint32_t i = 0; i < n; ++i) {
            const bool stated = held.validity == nullptr || ((held.validity[i >> 3] >> (i & 7)) & 1u);
            if (stated || first_row_ids[file_data[files.selection[i]]] >= 0) {
                data[i] = stated ? values[held.selection[i]] : inherited(i);
                continue;
            }
            if (validity == nullptr) {
                validity = static_cast<uint8_t*>(draken_malloc((n + 7) / 8));
                std::memset(validity, 0xFF, (n + 7) / 8);
            }
            data[i] = 0;
            validity[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7)));
        }
        CxxColumn column;
        column.own = std::make_shared<VectorOwner>(draken_vector_from_dense(data, n, DRAKEN_INT64, validity),
                                                   OwnedBuffer<void>(data), OwnedBuffer<uint8_t>(validity));
        column.view = column.own->vec;
        return column;
    };

    auto out = std::make_shared<CxxMorsel>();
    for (size_t c = 0; c < m->columns.size(); ++c) {
        if (c == file || c == ordinal) continue;
        out->names.push_back(m->names[c]);
        if (c == id) {
            out->columns.push_back(fill(m->columns[c].view, [&](uint32_t i) {
                return first_row_ids[file_data[files.selection[i]]] + ordinal_data[ordinals.selection[i]];
            }));
        } else if (c == sequence) {
            out->columns.push_back(fill(m->columns[c].view, [&](uint32_t i) {
                return sequences[file_data[files.selection[i]]];
            }));
        } else {
            out->columns.push_back(m->columns[c]);
        }
    }
    return out;
}

}  // namespace opteryx::engine
