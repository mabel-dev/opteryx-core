#pragma once
// src/cpp/engine/native_sorted_merge_source.hpp — the sort-aware OPTIMIZE pass over
// input files that are each already sorted on the clustering key
// (docs/COMPACTION_SORTED_MERGE_DESIGN.md): a k-way merge of the files, read one row
// group at a time in row-group order, in place of a sort over all of them.
//
// It OWNS the compaction scan's NativeParquetScanSource, moved out of the pipeline
// after the compiler wired it (admission, absent columns, row identity), and reads
// through it: the scan's make_global prepares the run, submit_row_groups asks for
// one file's next row group, build_result turns each decoded result into the morsel
// the scan itself would have emitted. Only the ORDER of submission differs — per
// file, as the merge consumes — and results come back in completion order, so the
// ones that arrive before they are wanted wait in `stash`.
//
// Resident: per file, the row group the merge is reading plus `readahead` submitted
// ahead of it, and the blocks the chunk being planned reads. Not the pass.
//
// The files' sorted claim is unverified at write, so the merge verifies it as it
// consumes (SortedRunMerger's verify_order): a row out of order fails the statement
// naming the file and row group. Never a fallback to sorting: a false claim is a
// writer's bug, and the result would otherwise be unsorted rows stamped sorted.
//
// Runs on ONE worker (the pipeline is pinned to dop 1 to keep the merged order);
// decode runs on the scan's IO pipeline.

#include <algorithm>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "native_parquet_scan_source.hpp"
#include "native_sort.hpp"   // SortedRunMerger (draken), kSortRunRowGroupRows

namespace opteryx::engine {

struct NativeSortedMergeSource;

// One input file, as the merge reads it.
struct SortedMergeFile {
    std::string path;
    std::vector<int> rgs;      // its row groups, ascending
    size_t next_submit = 0;    // index into rgs of the next to submit
    size_t next_take = 0;      // index into rgs of the next to hand the merge
    int last_rg = -1;          // the row group last handed the merge
};

// SortedRunMerger's `next`: file r's next row group, built.
struct SortedMergeNext {
    NativeSortedMergeSource* src;
    int operator()(size_t r, MorselPtr& block);
};

struct SortedMergeGlobal : GlobalSourceState {
    std::unique_ptr<GlobalSourceState> scan;   // the scan's own (admission, fetch blocks)
    std::vector<SortedMergeFile> files;
    std::map<std::pair<std::string, int>, rugo::MorselRef> stash;
    std::unique_ptr<SortedRunMerger<SortedMergeNext>> merger;
    ErrCtx* err = nullptr;                     // the get_morsel call `next` runs under
    std::string err_buf;                       // outlives the call ErrCtx::msg names
    bool started = false;
};

struct NativeSortedMergeSource : Source {
    std::unique_ptr<NativeParquetScanSource> scan;
    std::vector<SortKeySpec> spec;
    int readahead;   // row groups submitted per file beyond the one being read: 0 or 1
    SortedMergeGlobal* g_ = nullptr;   // dop 1: one global, one worker

    NativeSortedMergeSource(std::unique_ptr<NativeParquetScanSource> s,
                            std::vector<SortKeySpec> sp, int ahead)
        : scan(std::move(s)), spec(std::move(sp)), readahead(ahead) {}

    std::unique_ptr<GlobalSourceState> make_global() override {
        auto g = std::make_unique<SortedMergeGlobal>();
        g->scan = scan->make_global();
        auto& sg = static_cast<NativeParquetScanGlobal&>(*g->scan);
        // The files in the order the scan lists them (manifest order): the merge's
        // tie-break goes to the lower file index, as the sort's went to the earlier row.
        std::map<std::string, size_t> index;
        const int n = sg.item_count(scan->work_items->size());
        for (int u = 0; u < n; ++u) {
            const auto& wi = (*scan->work_items)[static_cast<size_t>(sg.item_index(u))];
            auto it = index.find(wi.first);
            if (it == index.end()) {
                it = index.emplace(wi.first, g->files.size()).first;
                g->files.push_back(SortedMergeFile{wi.first, {}, 0, 0, -1});
            }
            g->files[it->second].rgs.push_back(wi.second);
        }
        for (auto& f : g->files) std::sort(f.rgs.begin(), f.rgs.end());
        g->merger = std::make_unique<SortedRunMerger<SortedMergeNext>>(
            g->files.size(), spec, kSortRunRowGroupRows, SIZE_MAX, nullptr, SortedMergeNext{this},
            true);
        g_ = g.get();
        return g;
    }
    std::unique_ptr<LocalSourceState> make_local(GlobalSourceState&) override {
        return std::make_unique<LocalSourceState>();
    }

    SourceResult get_morsel(GlobalSourceState& gs, LocalSourceState&, MorselPtr& out,
                            ErrCtx& err) override {
        auto& g = static_cast<SortedMergeGlobal&>(gs);
        auto& sg = static_cast<NativeParquetScanGlobal&>(*g.scan);
        if (!sg.admission_error.empty()) {
            g.err_buf = "Sorted merge: " + sg.admission_error;
            return fail_(g, err);
        }
        g.err = &err;
        if (!g.started) {
            g.started = true;
            // Every file's first row groups in flight before the merge waits on any.
            for (size_t r = 0; r < g.files.size(); ++r)
                if (!submit_ahead_(g, r, err)) return SourceResult::FINISHED;
            if (!g.merger->start(err)) return merge_failed_(g, err);
        }
        SortedRunMerger<SortedMergeNext>::Plan plan;
        if (!g.merger->plan_next(plan, err)) return merge_failed_(g, err);
        if (plan.empty()) return SourceResult::FINISHED;
        out = g.merger->gather(plan, err);
        return err.code == 0 ? SourceResult::HAVE_MORE : SourceResult::FINISHED;
    }

    // File r's next row group, built: 1 = `block`, 0 = the file is exhausted, -1 =
    // failed (recorded in the current call's ErrCtx).
    int next_block(size_t r, MorselPtr& block) {
        SortedMergeGlobal& g = *g_;
        ErrCtx& err = *g.err;
        auto& sg = static_cast<NativeParquetScanGlobal&>(*g.scan);
        for (;;) {
            SortedMergeFile& f = g.files[r];
            if (f.next_take >= f.rgs.size()) return 0;
            if (!submit_ahead_(g, r, err)) return -1;
            const std::pair<std::string, int> want(f.path, f.rgs[f.next_take]);
            auto it = g.stash.find(want);
            while (it == g.stash.end()) {
                rugo::MorselRef res;
                if (!scan->pipeline->wait_and_get_result(res)) {
                    err.code = 1;
                    err.msg = "Sorted merge: pipeline drained with result(s) missing";
                    return -1;
                }
                std::pair<std::string, int> key(res.path, res.unit_idx);
                g.stash.emplace(std::move(key), std::move(res));
                it = g.stash.find(want);
            }
            rugo::MorselRef res = std::move(it->second);
            g.stash.erase(it);
            f.last_rg = f.rgs[f.next_take++];
            block.reset();
            switch (scan->build_result(sg, res, block, err)) {
                case NativeParquetScanSource::ResultBuild::EMITTED: return 1;
                case NativeParquetScanSource::ResultBuild::SKIP: continue;
                case NativeParquetScanSource::ResultBuild::FAILED: return -1;
            }
        }
    }

  private:
    // Keep file r's row groups submitted through `readahead` past the one it reads.
    bool submit_ahead_(SortedMergeGlobal& g, size_t r, ErrCtx& err) {
        SortedMergeFile& f = g.files[r];
        const size_t until = std::min(f.rgs.size(), f.next_take + 1 + static_cast<size_t>(readahead));
        while (f.next_submit < until) {
            scan->submit_row_groups(f.path, {f.rgs[f.next_submit]}, err);
            if (err.code != 0) return false;
            ++f.next_submit;
        }
        return true;
    }

    SourceResult merge_failed_(SortedMergeGlobal& g, ErrCtx& err) {
        const size_t r = g.merger->order_violation_run();
        if (r == SIZE_MAX) return SourceResult::FINISHED;   // `err` already says why
        const SortedMergeFile& f = g.files[r];
        g.err_buf = "Sorted merge: '" + f.path + "' row group " + std::to_string(f.last_rg) +
                    " claims to be sorted on the merge key, but its row " +
                    std::to_string(g.merger->order_violation_row()) +
                    " is out of order (against the row before it). The file's sorting "
                    "claim is false; nothing was committed.";
        return fail_(g, err);
    }

    static SourceResult fail_(SortedMergeGlobal& g, ErrCtx& err) {
        err.code = 1;
        err.msg = g.err_buf.c_str();
        return SourceResult::FINISHED;
    }
};

inline int SortedMergeNext::operator()(size_t r, MorselPtr& block) {
    return src->next_block(r, block);
}

}  // namespace opteryx::engine
