#pragma once
// src/cpp/engine/native_vortex_scan_source.hpp — the native scan Source for Vortex datasets
// (docs/VORTEX_FORMAT_PROPOSAL.md §9.8: the Parquet pattern, not ORC's).
//
// The plan holds a rugo::vortex::VortexScan built at compile time: the files mapped, their
// tails parsed, the scan cut into row-range units, any unit no zone can satisfy already
// dropped. Execution's workers claim units and decode them inline — no decode pool of its
// own, as Parquet's measured behaviour is that decode parallelism tracks the engine pool —
// through the scan output contract every rugo scan shares (MorselRef / ColumnOut), and build
// engine columns with the same NativeScanColumnBuilder the Parquet Sources use. A predicate the
// optimizer pushed into the scan runs as the relocated ExprFilter directly after this Source,
// over the read set it emits (projection plus predicate-only columns), as for Parquet.
//
// Not yet here: the worker-side predicate (decode the predicate's columns first, the rest only
// for survivors), LIMIT and top-N pushdown, join key admission, remote files.

#include <atomic>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "native_parquet_scan_source.hpp"   // NativeScanColumnBuilder (the shared column builder)
#include "operator.hpp"

#include "vortex/scan.hpp"

namespace opteryx::engine {

// What the compiler fixes for one Vortex scan. The Python plan (VortexScanPlan in
// _operators.pyx) owns it; the engine borrows it for the run.
struct VortexScanSpec {
    std::shared_ptr<rugo::vortex::VortexScan> scan;
    // Output: one entry per emitted column, an index into the scan's decoded columns (a
    // decoded column can feed several identities), and the identities.
    std::vector<uint32_t> emit_index;
    std::vector<std::string> out_identities;
    bool zero_columns = false;   // COUNT(*): row counts only, nothing decoded
    // The column builder's plan-time arrays, parallel to the decoded columns.
    std::vector<int> string_types;
    std::vector<int> logical_coerce;
    // Telemetry the Source writes back when the run ends (-1 until then).
    mutable int64_t rows_read = -1;
    mutable int64_t units_read = -1;
    mutable int64_t rows_emitted = -1;
};

struct NativeVortexScanGlobal : GlobalSourceState {
    std::atomic<size_t> next{0};
    std::atomic<bool> failed{false};
    std::atomic<int64_t> rows_read{0}, units_read{0}, rows_emitted{0};
    std::mutex mtx;
    std::string err;   // first failure wins; ErrCtx::msg points here
    const VortexScanSpec* spec = nullptr;

    ~NativeVortexScanGlobal() override {
        if (spec == nullptr) return;
        spec->rows_read = rows_read.load();
        spec->units_read = units_read.load();
        spec->rows_emitted = rows_emitted.load();
    }
};

class NativeVortexScanSource : public Source, public NativeScanColumnBuilder {
public:
    explicit NativeVortexScanSource(const VortexScanSpec* spec) : spec_(spec) {
        if (spec_ == nullptr || spec_->scan == nullptr)
            throw std::runtime_error("NativeVortexScanSource: no scan");
        const size_t ncols = spec_->scan->column_count();
        if (spec_->zero_columns ? (ncols != 0 || !spec_->emit_index.empty())
                                : (spec_->emit_index.size() != spec_->out_identities.size()))
            throw std::runtime_error("NativeVortexScanSource: the output does not match the decoded columns");
        for (const uint32_t d : spec_->emit_index)
            if (d >= ncols) throw std::runtime_error("NativeVortexScanSource: an output names no decoded column");
        if (spec_->string_types.size() != ncols || spec_->logical_coerce.size() != ncols)
            throw std::runtime_error("NativeVortexScanSource: the column plan does not match the decoded columns");
        string_types = &spec_->string_types;
        logical_coerce = &spec_->logical_coerce;
    }

    std::unique_ptr<GlobalSourceState> make_global() override {
        auto g = std::make_unique<NativeVortexScanGlobal>();
        g->spec = spec_;
        return g;
    }
    std::unique_ptr<LocalSourceState> make_local(GlobalSourceState&) override {
        return std::make_unique<LocalSourceState>();
    }

    SourceResult get_morsel(GlobalSourceState& gs, LocalSourceState&, MorselPtr& out, ErrCtx& err) override {
        auto& g = static_cast<NativeVortexScanGlobal&>(gs);
        const rugo::vortex::VortexScan& scan = *spec_->scan;
        if (g.failed.load(std::memory_order_acquire)) return SourceResult::FINISHED;
        const size_t u = g.next.fetch_add(1, std::memory_order_relaxed);
        if (u >= scan.unit_count()) return SourceResult::FINISHED;
        const rugo::vortex::ScanUnit& unit = scan.unit(u);
        const uint64_t rows = unit.end - unit.begin;
        g.units_read.fetch_add(1, std::memory_order_relaxed);
        g.rows_read.fetch_add(static_cast<int64_t>(rows), std::memory_order_relaxed);

        if (spec_->zero_columns) {
            // A bare COUNT(*): the unit's rows, nothing decoded. Under a pushed predicate the
            // read set holds the predicate's columns, so a scan is zero-column only without one.
            auto m = std::make_shared<CxxMorsel>();
            m->zero_col_rows = static_cast<uint32_t>(rows);
            g.rows_emitted.fetch_add(static_cast<int64_t>(rows), std::memory_order_relaxed);
            out = std::move(m);
            return SourceResult::HAVE_MORE;
        }

        rugo::MorselRef ref;
        try {
            scan.decode_unit(u, ref);
        } catch (const std::exception& e) {
            return fail(g, err, e.what());
        }
        std::vector<CxxColumn> decoded(ref.columns.size());
        for (size_t c = 0; c < ref.columns.size(); ++c) {
            if (!build_column(ref, c, decoded[c], err)) {
                std::string why = err.msg != nullptr ? err.msg : "column build failed";
                return fail(g, err, scan.path(unit.file) + ": " + why);
            }
        }
        auto m = std::make_shared<CxxMorsel>();
        m->columns.reserve(spec_->emit_index.size());
        for (const uint32_t d : spec_->emit_index) m->columns.push_back(decoded[d]);
        m->names = spec_->out_identities;
        g.rows_emitted.fetch_add(static_cast<int64_t>(m->num_rows()), std::memory_order_relaxed);
        out = std::move(m);
        return SourceResult::HAVE_MORE;
    }

private:
    // First failure wins; every worker stops claiming. The message lives in the global
    // state, which outlives the raise.
    static SourceResult fail(NativeVortexScanGlobal& g, ErrCtx& err, std::string message) {
        {
            std::lock_guard<std::mutex> lock(g.mtx);
            if (!g.failed.load(std::memory_order_relaxed)) {
                g.err = "Vortex scan: " + std::move(message);
                g.failed.store(true, std::memory_order_release);
            }
            err.code = kErrCodeReadError;
            err.msg = g.err.c_str();
        }
        return SourceResult::FINISHED;
    }

    const VortexScanSpec* spec_;
};

}  // namespace opteryx::engine
