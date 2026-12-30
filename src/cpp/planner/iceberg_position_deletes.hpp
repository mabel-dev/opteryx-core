// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// See the License at http://www.apache.org/licenses/LICENSE-2.0
// Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

// src/cpp/planner/iceberg_position_deletes.hpp — the rows of Iceberg v2 position
// delete files, (file_path, pos), gathered per data file into the ascending, distinct
// uint32 ordinals the scan subtracts (engine/delete_admission.hpp).
//
// One delete file may name many data files, and be out of force for some it names
// (sequence number, partition): the caller says which data files each applies to, and
// a row naming any other is dropped, as the spec has it.

#pragma once

#include <algorithm>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "core/buffers.h"
#include "core/string_slot.h"

namespace opteryx::planner::iceberg {

class PositionDeletes {
  public:
    explicit PositionDeletes(std::vector<std::string> paths)
        : paths_(std::move(paths)), rows_(paths_.size()), applies_(paths_.size(), 0u), named_(paths_.size(), 0u) {
        for (size_t f = 0; f < paths_.size(); ++f) by_path_.emplace(paths_[f], f);
    }

    // Start a delete file, in force for the data files at `files`.
    void begin(const std::vector<size_t>& files) {
        ++current_;
        for (size_t f : files) applies_.at(f) = current_;
    }

    // Add one morsel of the current delete file.
    void add(const DrakenVector* path, const DrakenVector* pos) {
        if (!draken_type_is_string_storage(path->type) || pos->type != DRAKEN_INT64 || path->length != pos->length)
            throw std::invalid_argument("its columns are not (file_path string, pos long)");
        if (path->validity != nullptr || pos->validity != nullptr) refuse_nulls(path, pos);
        const auto* arena = static_cast<const DrakenStringArena*>(path->data);
        const auto* positions = static_cast<const int64_t*>(pos->data);
        // The data file each distinct path is, looked up once.
        std::vector<int64_t> file_of(path->data_length, kNotLookedUp);
        for (uint32_t i = 0; i < path->length; ++i) {
            const uint32_t code = path->selection[i];
            int64_t file = file_of[code];
            if (file == kNotLookedUp) file = file_of[code] = find(&arena->slots[code], arena->arena);
            if (file == kNotOurs) continue;
            const int64_t position = positions[pos->selection[i]];
            if (position < 0 || position > std::numeric_limits<uint32_t>::max())
                throw std::invalid_argument("it deletes row " + std::to_string(position) + " of " +
                                            paths_[static_cast<size_t>(file)]);
            rows_[static_cast<size_t>(file)].push_back(static_cast<uint32_t>(position));
            named_[static_cast<size_t>(file)] = current_;
        }
    }

    // Whether the current delete file deleted a row of data file `file`.
    bool named(size_t file) const { return named_.at(file) == current_; }

    // Data file `file`'s deleted rows, ascending and distinct.
    const std::vector<uint32_t>& rows(size_t file) {
        std::vector<uint32_t>& rows = rows_.at(file);
        if (!std::is_sorted(rows.begin(), rows.end())) std::sort(rows.begin(), rows.end());
        rows.erase(std::unique(rows.begin(), rows.end()), rows.end());
        return rows;
    }

  private:
    static constexpr int64_t kNotLookedUp = -2;
    static constexpr int64_t kNotOurs = -1;

    int64_t find(const DrakenStringSlot* slot, const uint8_t* arena) const {
        const std::string_view path(reinterpret_cast<const char*>(str_data(slot, arena)), str_length(slot));
        const auto it = by_path_.find(path);
        if (it == by_path_.end() || applies_[it->second] != current_) return kNotOurs;
        return static_cast<int64_t>(it->second);
    }

    static void refuse_nulls(const DrakenVector* path, const DrakenVector* pos) {
        for (const DrakenVector* v : {path, pos})
            for (uint32_t i = 0; v->validity != nullptr && i < v->length; ++i)
                if (!((v->validity[i >> 3] >> (i & 7u)) & 1u))
                    throw std::invalid_argument("it has a null file_path or pos");
    }

    std::vector<std::string> paths_;
    std::vector<std::vector<uint32_t>> rows_;
    std::unordered_map<std::string_view, size_t> by_path_;   // views into paths_
    // The last delete file in force for / naming each data file, by its number.
    std::vector<uint32_t> applies_, named_;
    uint32_t current_ = 0;
};

}  // namespace opteryx::planner::iceberg
