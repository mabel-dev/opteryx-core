#pragma once
// src/cpp/engine/row_range_admission.hpp — `$row_id` paging on the native parquet scan.
//
// A RowAdmission (native_parquet_scan_source.hpp) that admits exactly the rows whose
// `$row_id` (constants/row_identity.py: the file's base plus the row's ordinal) is in
// [lo, hi). A row group wholly inside admits every row (nullptr mask); one wholly
// outside admits nothing and is never submitted; one across an edge admits through a
// one-byte-per-row mask, decoded selectively. Decided once at execution start
// (prepare, in the scan's make_global) from the scan's own footers.

#include <algorithm>
#include <cstdint>
#include <string>
#include <vector>
#include <ankerl/unordered_dense.h>

#include "engine/native_parquet_scan_source.hpp"

namespace opteryx::engine {

struct RowRangeAdmission : RowAdmission {
    // Every file the scan reads: its FETCH path (the key work items and the footer map
    // use) and its first row's `$row_id`.
    struct File {
        std::string path;
        int64_t base;
    };
    std::vector<File> files;
    int64_t lo = 0;
    int64_t hi = 0;

    bool prepare(const ParquetFooterMap& footers, std::string* err) override {
        masks_.clear();
        for (const File& f : files) {
            auto fit = footers.find(f.path);
            if (fit == footers.end()) {
                *err = "$row_id range: no footer for " + f.path;
                return false;
            }
            std::vector<Admit>& admits = masks_[f.path];
            int64_t at = f.base;
            for (const auto& rg : fit->second->row_groups) {
                const int64_t n = static_cast<int64_t>(rg.num_rows);
                const int64_t a = std::max(at, lo), b = std::min(at + n, hi);
                Admit admit;
                if (a >= b) {
                    admit.none = true;
                } else if (a > at || b < at + n) {
                    admit.mask.assign(static_cast<size_t>(n), 0u);
                    std::fill(admit.mask.begin() + (a - at), admit.mask.begin() + (b - at), uint8_t{1});
                }
                admits.push_back(std::move(admit));
                at += n;
            }
        }
        return true;
    }

    const std::vector<uint8_t>* mask(const std::string& path, int rg) const override {
        auto it = masks_.find(path);
        if (it == masks_.end() || rg < 0 || static_cast<size_t>(rg) >= it->second.size())
            return &kNone;  // not a file of this range: nothing admitted
        const Admit& a = it->second[static_cast<size_t>(rg)];
        if (a.none) return &kNone;
        return a.mask.empty() ? nullptr : &a.mask;
    }

  private:
    struct Admit {
        bool none = false;           // no row admitted: the row group is never submitted
        std::vector<uint8_t> mask;   // empty = every row admitted
    };
    // Admits nothing: the scan drops a unit whose mask holds no 1 (apply_row_admission).
    inline static const std::vector<uint8_t> kNone{};
    ankerl::unordered_dense::map<std::string, std::vector<Admit>> masks_;
};

}  // namespace opteryx::engine
