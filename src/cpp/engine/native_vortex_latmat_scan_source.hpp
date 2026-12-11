#pragma once
// src/cpp/engine/native_vortex_latmat_scan_source.hpp — the two-pass late-materialization
// Vortex scan Source: the Vortex twin of native_skene_latmat_scan_source.hpp, for
//
//   `SELECT <wide> FROM t WHERE <pred> ORDER BY <col> LIMIT n` (ClickBench Q23)
//
// which the single-pass Source answers by decoding every projected column of every row and
// keeping n of them (16.7 s against Parquet's 34 ms, docs/VORTEX_FORMAT_PROPOSAL.md §9.14).
//
//   pass 1  decode ONLY the predicate's columns plus the sort key, unit by unit (the pass-1
//           VortexScan, its units already cut by the zone bounds); evaluate the predicate;
//           keep each survivor's sort key and its row in the file.
//   reduce  across every unit, keep the survivors not strictly worse than the n-th best
//           (topn_keep_mask: draken's own sort keys and comparator, the HeapSort's, so ties,
//           NULLs and NaN are right by construction).
//   pass 2  for each 8192-row zone of a file holding a kept row, decode the projection over
//           [first kept row, last kept row + 1) of that zone (the pass-2 VortexScan's
//           decode_rows) and gather the kept rows.
//
// A row is dropped only when it fails the predicate or is strictly worse than the n-th best
// key, which the HeapSort (it stays in the plan) would have dropped; so the scan emits a
// superset of the answer. Pass 1 applies the WHOLE predicate (pushed and residual
// conjuncts); the compiler declines this Source for a predicate pass 1 cannot evaluate.
//
// Top-N runtime boundary (docs/TOPN_RUNTIME_BOUNDARY_DESIGN.md §4.2, when armed): pass 1 is
// producer AND consumer. Each worker folds its units' survivor keys into its own tracker and
// offers the n-th best to the shared boundary (one worker's n-th best over its own survivors is
// already a sound boundary, so no coordination is needed); before decoding a unit a worker
// skips it when its sort-key zone bounds prove no row can beat the boundary
// (topn_excludes_unit). A skipped unit completes with no survivors; the cut is unchanged.
//
// Threading is skene's: workers claim pass-1 units from a counter and publish candidates
// under a mutex; the worker finishing the last unit runs the reduction and releases the
// barrier; every worker then claims pass-2 items. Planning stays in Python
// (compiler.py::_vortex_latmat_scan_plan); nothing here touches a PyObject.

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "native_sort.hpp"                 // gather_rows, SortKeySpec
#include "native_vortex_scan_source.hpp"   // VortexScanSpec, NativeScanColumnBuilder, topn_excludes_unit
#include "operator.hpp"
#include "topn_keep.hpp"                   // topn_keep_mask — the shared top-n cut

namespace opteryx::engine {

// opteryx_pass1_predicate_eval's C ABI, as the parquet and skene late-materialization Sources
// call it: `ctx` is the Pass1PredCtx the NativePlan keeps alive.
using VortexLatmatPredFn = int (*)(void*, DrakenVector**, int, uint32_t, uint8_t*);

// What the compiler fixes for one two-pass Vortex scan. The Python plan (VortexLatmatScanPlan
// in _operators.pyx) owns it and the two VortexScanPlans its specs point at.
struct VortexLatmatSpec {
    const VortexScanSpec* pass1 = nullptr;   // the predicate's columns + the sort key
    const VortexScanSpec* pass2 = nullptr;   // the projection, emitted as the scan's output
    std::vector<int> pred_col_to_p1;         // the predicate's k-th column: a pass-1 column
    int sort_p1_index = -1;
    bool sort_ascending = true;
    bool sort_nulls_first = false;
    int64_t limit = 0;
    void* pred_fn = nullptr;
    void* pred_ctx = nullptr;
};

struct VortexLatmatCandidates {
    uint32_t file = 0;
    std::vector<uint64_t> rows;   // ascending rows in the file
    MorselPtr key;                // the sort key, gathered to `rows`
};

struct VortexLatmatPass2Item {
    uint32_t file = 0;
    uint64_t begin = 0, end = 0;   // the range decoded: one zone's kept rows and those between
    std::vector<uint32_t> rows;    // kept rows, relative to `begin`
};

struct VortexLatmatGlobal : GlobalSourceState {
    std::atomic<size_t> p1_next{0};
    std::atomic<bool> abort{false};
    std::atomic<bool> pass2_ready{false};
    std::mutex mtx;
    std::condition_variable cv;
    size_t p1_completed = 0;
    std::vector<VortexLatmatCandidates> candidates;
    int err_code = 0;
    std::string err_msg;   // first failure wins; ErrCtx::msg points here
    // Written once by the reduction (under `mtx`, before `pass2_ready`), then read-only.
    std::vector<VortexLatmatPass2Item> work;
    std::atomic<size_t> p2_next{0};
};

class NativeVortexLatmatScanSource : public Source {
public:
    explicit NativeVortexLatmatScanSource(const VortexLatmatSpec* spec) : spec_(spec) {
        if (spec_ == nullptr || spec_->pass1 == nullptr || spec_->pass2 == nullptr ||
            spec_->pass1->scan == nullptr || spec_->pass2->scan == nullptr || spec_->pred_fn == nullptr)
            throw std::runtime_error("NativeVortexLatmatScanSource: an incomplete plan");
        const rugo::vortex::VortexScan& s1 = *spec_->pass1->scan;
        const rugo::vortex::VortexScan& s2 = *spec_->pass2->scan;
        if (s1.file_count() != s2.file_count())
            throw std::runtime_error("NativeVortexLatmatScanSource: the two passes read different files");
        if (spec_->sort_p1_index < 0 || static_cast<size_t>(spec_->sort_p1_index) >= s1.column_count())
            throw std::runtime_error("NativeVortexLatmatScanSource: the sort key is not a pass-1 column");
        for (const int c : spec_->pred_col_to_p1)
            if (c < 0 || static_cast<size_t>(c) >= s1.column_count())
                throw std::runtime_error("NativeVortexLatmatScanSource: a predicate column is not a pass-1 column");
        if (spec_->limit <= 0) throw std::runtime_error("NativeVortexLatmatScanSource: no LIMIT");
        const VortexScanSpec& o = *spec_->pass2;
        if (o.zero_columns || o.emit_index.size() != o.out_identities.size())
            throw std::runtime_error("NativeVortexLatmatScanSource: the output does not match the decoded columns");
        for (const uint32_t d : o.emit_index)
            if (d >= s2.column_count()) throw std::runtime_error("NativeVortexLatmatScanSource: an output names no decoded column");
        for (const VortexScanSpec* p : {spec_->pass1, spec_->pass2})
            if (p->string_types.size() != p->scan->column_count() || p->logical_coerce.size() != p->scan->column_count())
                throw std::runtime_error("NativeVortexLatmatScanSource: the column plan does not match the decoded columns");
        b1_.string_types = &spec_->pass1->string_types;
        b1_.logical_coerce = &spec_->pass1->logical_coerce;
        b2_.string_types = &spec_->pass2->string_types;
        b2_.logical_coerce = &spec_->pass2->logical_coerce;
        pred_fn_ = reinterpret_cast<VortexLatmatPredFn>(spec_->pred_fn);
    }

    // Arm the Top-N boundary on the sort key; the pass-1 units' bounds on it are read now,
    // from the zone tables.
    void set_topn_boundary(TopNBoundary* boundary) {
        if (boundary == nullptr) throw std::runtime_error("NativeVortexLatmatScanSource: no Top-N boundary");
        if (boundary->ascending != spec_->sort_ascending)
            throw std::runtime_error("NativeVortexLatmatScanSource: the boundary's direction is not the sort's");
        // the tracker counts in uint32; a truncated n would publish a boundary that is too tight
        if (spec_->limit > static_cast<int64_t>(UINT32_MAX))
            throw std::runtime_error("NativeVortexLatmatScanSource: LIMIT outside the tracker's range");
        unit_key_bounds_ = spec_->pass1->scan->unit_key_bounds(static_cast<size_t>(spec_->sort_p1_index));
        topn_boundary_ = boundary;
    }

    std::unique_ptr<GlobalSourceState> make_global() override {
        return std::make_unique<VortexLatmatGlobal>();
    }
    std::unique_ptr<LocalSourceState> make_local(GlobalSourceState&) override {
        return std::make_unique<LocalSourceState>();
    }

    SourceResult get_morsel(GlobalSourceState& gs, LocalSourceState&, MorselPtr& out, ErrCtx& err) override {
        auto& g = static_cast<VortexLatmatGlobal&>(gs);
        if (!g.pass2_ready.load(std::memory_order_acquire)) {
            run_pass1(g);
            std::unique_lock<std::mutex> lock(g.mtx);
            g.cv.wait(lock, [&g] { return g.pass2_ready.load(std::memory_order_acquire); });
        }
        if (g.err_code != 0) return report(g, err);
        while (true) {
            if (g.abort.load(std::memory_order_relaxed)) return report(g, err);
            const size_t i = g.p2_next.fetch_add(1, std::memory_order_relaxed);
            if (i >= g.work.size()) return SourceResult::FINISHED;
            std::string why;
            MorselPtr m = run_pass2(g.work[i], why);
            if (!why.empty()) {
                std::lock_guard<std::mutex> lock(g.mtx);
                record_error(g, why);
                return report(g, err);
            }
            out = std::move(m);
            return SourceResult::HAVE_MORE;
        }
    }

private:
    static SourceResult report(VortexLatmatGlobal& g, ErrCtx& err) {
        std::lock_guard<std::mutex> lock(g.mtx);
        err.code = g.err_code;
        err.msg = g.err_msg.c_str();
        return SourceResult::FINISHED;
    }

    // With g.mtx held.
    static void record_error(VortexLatmatGlobal& g, const std::string& why) {
        if (g.err_code == 0) {
            g.err_code = kErrCodeReadError;
            g.err_msg = "Vortex scan: " + why;
        }
        g.abort.store(true, std::memory_order_relaxed);
    }

    // `rows` (indices into `src`) gathered into a fresh dense morsel.
    static MorselPtr take_rows(const MorselPtr& src, const std::vector<uint32_t>& rows, std::string& why) {
        std::vector<MorselPtr> ms{src};
        std::vector<uint32_t> row_m(src->num_rows(), 0), row_r(src->num_rows());
        for (uint32_t i = 0; i < src->num_rows(); ++i) row_r[i] = i;
        ErrCtx err;
        MorselPtr m = gather_rows(ms, rows, 0, rows.size(), row_m, row_r, src->names, err);
        if (err.code != 0) why = err.msg != nullptr ? err.msg : "gathering rows failed";
        return m;
    }

    // Decoded columns of `ref`, built with `b`; false with `why` set on failure.
    static bool build(NativeScanColumnBuilder& b, rugo::MorselRef& ref, std::vector<CxxColumn>& cols, std::string& why) {
        cols.resize(ref.columns.size());
        for (size_t c = 0; c < ref.columns.size(); ++c) {
            ErrCtx err;
            if (!b.build_column(ref, c, cols[c], err)) {
                why = ref.path + ": " + (err.msg != nullptr ? err.msg : "column build failed");
                return false;
            }
        }
        return true;
    }

    // One pass-1 unit: its survivors and their sort key. False with `why` set on failure.
    bool pass1_unit(size_t u, VortexLatmatCandidates& out, std::string& why) {
        const rugo::vortex::VortexScan& scan = *spec_->pass1->scan;
        const rugo::vortex::ScanUnit& unit = scan.unit(u);
        rugo::MorselRef ref;
        try {
            scan.decode_unit(u, ref);
        } catch (const std::exception& e) {
            why = e.what();
            return false;
        }
        std::vector<CxxColumn> cols;
        if (!build(b1_, ref, cols, why)) return false;
        const uint32_t nrows = static_cast<uint32_t>(unit.end - unit.begin);
        std::vector<DrakenVector*> args;
        args.reserve(spec_->pred_col_to_p1.size());
        for (const int c : spec_->pred_col_to_p1) args.push_back(&cols[static_cast<size_t>(c)].view);
        std::vector<uint8_t> mask((static_cast<size_t>(nrows) + 7u) >> 3, 0u);
        if (pred_fn_(spec_->pred_ctx, args.data(), static_cast<int>(args.size()), nrows, mask.data()) != 0) {
            why = scan.path(unit.file) + ": the pass-1 predicate failed";
            return false;
        }
        std::vector<uint32_t> positions;
        for (uint32_t r = 0; r < nrows; ++r)
            if ((mask[r >> 3] >> (r & 7)) & 1u) positions.push_back(r);
        if (positions.empty()) return true;
        auto key = std::make_shared<CxxMorsel>();
        key->names.push_back("key");
        key->columns.push_back(cols[static_cast<size_t>(spec_->sort_p1_index)]);
        out.key = take_rows(key, positions, why);
        if (!why.empty()) return false;
        out.file = unit.file;
        out.rows.reserve(positions.size());
        for (const uint32_t r : positions) out.rows.push_back(unit.begin + r);
        return true;
    }

    void run_pass1(VortexLatmatGlobal& g) {
        const size_t n = spec_->pass1->scan->unit_count();
        TopNBoundaryTracker tracker;
        while (!g.abort.load(std::memory_order_relaxed)) {
            const size_t u = g.p1_next.fetch_add(1, std::memory_order_relaxed);
            if (u >= n) break;
            VortexLatmatCandidates cand;
            std::string why;
            bool ok = true;
            if (topn_boundary_ != nullptr &&
                topn_excludes_unit(unit_key_bounds_[u], spec_->sort_ascending, spec_->sort_nulls_first,
                                   topn_boundary_->load())) {
                topn_boundary_->row_groups_skipped.fetch_add(1, std::memory_order_relaxed);
            } else {
                ok = pass1_unit(u, cand, why);
                if (ok && topn_boundary_ != nullptr && cand.key != nullptr)
                    tracker.observe(cand.key.get(), 0, static_cast<uint32_t>(spec_->limit), *topn_boundary_);
            }
            std::lock_guard<std::mutex> lock(g.mtx);
            if (!ok) record_error(g, why);
            else if (!cand.rows.empty()) g.candidates.push_back(std::move(cand));
            g.p1_completed += 1;
            finish_pass1_if_done(g, n);
        }
        // A worker that claimed nothing may be the one that sees the final state.
        std::lock_guard<std::mutex> lock(g.mtx);
        finish_pass1_if_done(g, n);
    }

    // With g.mtx held.
    void finish_pass1_if_done(VortexLatmatGlobal& g, size_t n) {
        if (g.pass2_ready.load(std::memory_order_relaxed)) return;
        if (g.err_code == 0) {
            if (g.p1_completed < n) return;
            reduce_to_topn(g);
        }
        g.candidates.clear();
        g.pass2_ready.store(true, std::memory_order_release);
        g.cv.notify_all();
    }

    // With g.mtx held, once: the kept survivors as pass-2 work, one item per (file, zone).
    void reduce_to_topn(VortexLatmatGlobal& g) {
        std::vector<MorselPtr> ms;
        ms.reserve(g.candidates.size());
        for (const VortexLatmatCandidates& c : g.candidates) ms.push_back(c.key);
        if (ms.empty()) return;
        std::vector<uint8_t> keep;
        const std::vector<SortKeySpec> sort{SortKeySpec{0, spec_->sort_ascending, spec_->sort_nulls_first}};
        ErrCtx kerr;
        if (!topn_keep_mask(ms, sort, static_cast<size_t>(spec_->limit), keep, kerr)) {
            record_error(g, kerr.msg != nullptr ? kerr.msg : "could not build the top-n sort key");
            return;
        }
        std::vector<std::pair<uint32_t, uint64_t>> kept;   // (file, row)
        size_t base = 0;
        for (const VortexLatmatCandidates& c : g.candidates) {
            for (size_t s = 0; s < c.rows.size(); ++s)
                if (keep[base + s]) kept.emplace_back(c.file, c.rows[s]);
            base += c.rows.size();
        }
        std::sort(kept.begin(), kept.end());
        constexpr uint64_t kZone = 8192;
        for (const auto& [file, row] : kept) {
            if (g.work.empty() || g.work.back().file != file || g.work.back().begin / kZone != row / kZone) {
                VortexLatmatPass2Item item;
                item.file = file;
                item.begin = row;
                g.work.push_back(std::move(item));
            }
            VortexLatmatPass2Item& item = g.work.back();
            item.rows.push_back(static_cast<uint32_t>(row - item.begin));
            item.end = row + 1;
        }
    }

    MorselPtr run_pass2(const VortexLatmatPass2Item& item, std::string& why) {
        const VortexScanSpec& o = *spec_->pass2;
        rugo::MorselRef ref;
        try {
            o.scan->decode_rows(item.file, item.begin, item.end, ref);
        } catch (const std::exception& e) {
            why = e.what();
            return nullptr;
        }
        std::vector<CxxColumn> cols;
        if (!build(b2_, ref, cols, why)) return nullptr;
        auto m = std::make_shared<CxxMorsel>();
        m->columns.reserve(o.emit_index.size());
        for (const uint32_t d : o.emit_index) m->columns.push_back(cols[d]);
        m->names = o.out_identities;
        if (item.rows.size() == item.end - item.begin) return m;   // every decoded row is kept
        return take_rows(m, item.rows, why);
    }

    const VortexLatmatSpec* spec_;
    VortexLatmatPredFn pred_fn_ = nullptr;
    // The Top-N boundary, when armed, and every pass-1 unit's bounds on the sort key.
    TopNBoundary* topn_boundary_ = nullptr;
    std::vector<rugo::vortex::UnitKeyBounds> unit_key_bounds_;
    NativeScanColumnBuilder b1_, b2_;
};

}  // namespace opteryx::engine
