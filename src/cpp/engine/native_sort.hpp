#pragma once
// src/cpp/engine/native_sort.hpp — ORDER BY breaker SINKS for the engine.
//
// The sort itself is NOT here. It lives in draken/morsels/sort.hpp — one
// implementation (vergesort prepass -> comparison-sort fallback over normalized
// keys), shared with rugo, which has no query engine at all. This file is only the
// engine-side wrapper: the Sink/state classes that plug that sort into the
// morsel-driven pipeline.
//
// SortSink: accumulate all input (per-worker, lock-free) -> combine (append under
// one mutex per worker) -> finalize: sort every buffered row and gather them into
// fresh dense morsels (chunked) in sorted order.
// TopNSink: the ORDER BY + LIMIT fusion (HeapSortNode) — same ordering, but each
// worker keeps only a bounded candidate set (periodic compaction to the top N), so
// memory stays O(N), never O(input).
// WindowSink: ROW_NUMBER / RANK / DENSE_RANK over PARTITION BY + ORDER BY.
//
// The `using` block below re-exports draken's sort names into opteryx::engine so
// every engine header that reaches them through this one — native_key_hash.hpp,
// native_join2.hpp, native_group_sinks.hpp, native_unnest.hpp, engine.hpp, and
// _operators.pyx's `cdef extern ... namespace "opteryx::engine"` — keeps compiling
// unchanged. These are re-exports, NOT redefinitions: there is exactly one
// definition of each, in draken.

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "fork_join.hpp"   // fork_join — exception-safe fan-out
#include "operator.hpp"
#include "pipeline_buffers.hpp"
#include "morsels/sort.hpp"      // THE sort (build: -Idraken)
#include "topn_boundary.hpp"     // TopNBoundary / TopNBoundaryTracker (Top-N runtime boundary)

namespace opteryx::engine {

// ---- re-exports from draken/morsels/sort.hpp --------------------------------------
// Key building / comparison
using ::SortKeySpec;
using ::SortKeyColumn;
using ::SortKeyCmp;
using ::build_sort_keys;
using ::sort_num_key;
using ::sort_row_valid;
using ::sort_type_is_string;
using ::sort_key_type_supported;
using ::string_arena_of;
// Ordering
using ::sort_perm;
using ::parallel_stable_sort_perm;
using ::sort_morsels;
// Row materialization (also used by joins, UNNEST and LIMIT's partial slice)
using ::gather_rows;
using ::gather_elem_size;
using ::flatten_rows;
using ::make_empty_col;
using ::EmptyColElem;
using ::kGatherNullRow;

// Sort `ms` and append the fully sorted rows, chunked, into `out`. The engine's
// MorselBuffer hand-off around draken's engine-agnostic sort_morsels().
//
// `emit_cols` (nullptr = every column) is the sink's EMIT set — the columns still
// wanted ABOVE the sort. It is disjoint in purpose from `spec`, the READ set: the
// ORDER BY key is read here and, unless something above also selects it, is never
// copied into an output row. Only ever valid on a TERMINAL sort: an intermediate
// one (TopNSink::compact) must keep the key, because the next round sorts on it
// again.
inline void sort_and_emit(const std::vector<MorselPtr>& ms,
                          const std::vector<SortKeySpec>& spec,
                          size_t take_first,          // SIZE_MAX = all rows
                          size_t chunk_rows,
                          unsigned nthreads,          // sort width — see parallel_stable_sort_cmp
                          MorselBuffer* out, ErrCtx& err,
                          const std::vector<uint32_t>* emit_cols = nullptr) {
    std::vector<MorselPtr> sorted;
    if (!sort_morsels(ms, spec, take_first, chunk_rows, nthreads, sorted, err, emit_cols)) return;
    for (MorselPtr& m : sorted) {
        if (!out->append(m)) {
            err.code = 1;
            err.msg = out->error().c_str();
            return;
        }
    }
}

// ---- SortSink ---------------------------------------------------------------------

// Every worker appends to ONE pile, under the lock, so the pile's bytes are the
// sink's bytes: a per-worker share would spill a run of a quarter of the budget.
// One lock per morsel is the same granularity as the byte charge.
// One sorted run on disk, and its largest row group in memory: what the merge pays to
// hold it open is two of those (the one it reads and the one decoding behind it).
struct SortRun {
    std::unique_ptr<MorselBuffer> buf;
    size_t block_bytes = 0;
    size_t merge_bytes() const { return 2 * block_bytes; }
};

struct SortGlobal : GlobalSinkState {
    std::mutex mtx;
    std::condition_variable cv;
    std::vector<MorselPtr> morsels;
    size_t pile_bytes = 0;
    bool run_active = false;                        // one run sorts at a time
    std::vector<SortRun> runs;                      // in arrival order: the merge's tie-break
    std::string err;                                // latched once; ErrCtx points here
};

// An emit subset is a genuine three-state: "no subset given" (emit everything) is
// NOT the same as "the subset is empty" (emit a zero-column morsel — what a
// COUNT(*) over an ordered subquery legitimately wants). An empty vector cannot
// carry both, so the two are separated: `emit_prune` is the switch, `emit_cols` the
// value. `emit_ptr()` folds them back into the nullptr-or-subset argument draken's
// sort_morsels/gather_rows take.
struct EmitSubset {
    bool emit_prune = false;
    std::vector<uint32_t> emit_cols;
    const std::vector<uint32_t>* emit_ptr() const {
        return emit_prune ? &emit_cols : nullptr;
    }
};

// External sort (docs/SORT_SPILL_DESIGN.md §3; architect ruling 2026-11-01): input
// accumulates to `run_bytes`, is sorted in memory, and is written out as a RUN of
// row groups through a spill-configured MorselBuffer; finalize merges the runs, two row
// groups per run resident at a time. Input that never reaches the budget takes exactly
// the in-memory path.
//
// Everything the merge holds is bounded in BYTES. A row group is kSortRunRowGroupRows
// rows or about kSortRunRowGroupBytes, whichever is smaller, and the runs merged at once
// are those whose row groups fit `run_bytes`; more runs than that merge in passes
// (cap_fan_in_). With rows alone the row's width set the memory: 24 runs of 2.9 KB rows
// held ~9 GB, and killed a 14.5 GiB node (OPTIMIZE ... FINAL, 2026-12-28).
inline constexpr size_t kSortRunRowGroupRows = 65536;
inline constexpr size_t kSortRunRowGroupBytes = 16u << 20;
// The merge's output chunks, one per worker in flight.
inline constexpr size_t kSortMergeChunkBytes = 32u << 20;

struct SortSink : Sink, EmitSubset {
    std::vector<SortKeySpec> spec;
    MorselBuffer* out;
    size_t chunk_rows;
    // Where runs spill, and the input bytes that make one (SORT_RUN_BYTES).
    SpillEnv* spill_env;
    size_t run_bytes;

    SortSink(std::vector<SortKeySpec> s, MorselBuffer* b, SpillEnv* env, size_t run,
             size_t chunk = 131072, bool prune = false, std::vector<uint32_t> emit = {})
        : spec(std::move(s)), out(b), chunk_rows(chunk), spill_env(env), run_bytes(run) {
        emit_prune = prune;
        emit_cols = std::move(emit);
    }

    std::unique_ptr<GlobalSinkState> make_global() override {
        return std::make_unique<SortGlobal>();
    }
    std::unique_ptr<LocalSinkState> make_local(GlobalSinkState&) override {
        return std::make_unique<LocalSinkState>();
    }
    SinkResult sink(const MorselPtr& in, GlobalSinkState& gs, LocalSinkState&,
                    ErrCtx& err) override {
        if (in->num_rows() == 0) return SinkResult::CONTINUE;
        auto& g = static_cast<SortGlobal&>(gs);
        std::vector<MorselPtr> pile;
        {
            std::unique_lock<std::mutex> lk(g.mtx);
            g.morsels.push_back(in);
            g.pile_bytes += cxx_morsel_nbytes(in.get());
            if (g.pile_bytes < run_bytes) return SinkResult::CONTINUE;
            // Backpressure: one run sorts at a time, so resident input stays near two
            // budgets however many workers feed the sink.
            g.cv.wait(lk, [&g] { return !g.run_active; });
            if (g.pile_bytes < run_bytes) return SinkResult::CONTINUE;  // another took it
            pile.swap(g.morsels);
            g.pile_bytes = 0;
            g.run_active = true;
        }
        // The query's full width: the other workers fill the next pile and then wait
        // here, so a single-threaded run is the phase's ceiling (profiled 2026-11-01).
        write_run_(g, pile, static_cast<unsigned>(g.query_dop), err);
        {
            std::lock_guard<std::mutex> lk(g.mtx);
            g.run_active = false;
        }
        g.cv.notify_all();
        return SinkResult::CONTINUE;
    }
    void combine(GlobalSinkState&, LocalSinkState&, ErrCtx&) override {}
    void finalize(GlobalSinkState& gs, ErrCtx& err) override {
        auto& g = static_cast<SortGlobal&>(gs);
        const unsigned dop = static_cast<unsigned>(g.query_dop);
        if (g.runs.empty()) {
            sort_and_emit(g.morsels, spec, SIZE_MAX, chunk_rows, dop, out, err, emit_ptr());
            return;
        }
        if (!g.morsels.empty()) {
            std::vector<MorselPtr> pile;
            pile.swap(g.morsels);
            if (!write_run_(g, pile, dop, err)) return;
        }
        if (!cap_fan_in_(g, dop, err)) return;
        merge_runs_(g, 0, g.runs.size(), chunk_rows, kSortMergeChunkBytes, dop, emit_ptr(), out,
                    nullptr, err);
        for (SortRun& run : g.runs) run.buf->release();
    }

  private:
    static void fail_(SortGlobal& g, ErrCtx& err, const std::string& msg) {
        std::lock_guard<std::mutex> lk(g.mtx);
        if (g.err.empty()) g.err = msg;
        err.code = 1;
        err.msg = g.err.c_str();
    }

    // Encodes a wave's chunks to `to` on the team threads that gathered them, and adds
    // them in order: the stage/emit pair draken's sort_morsels_streamed and
    // merge_sorted_runs hand chunks to. `block_bytes`: the largest chunk written.
    struct UnitWriter {
        SortGlobal& g;
        ErrCtx& err;
        MorselBuffer* to;
        std::vector<MorselBuffer::SpillUnit> units;
        std::vector<std::string> unit_err;
        std::vector<size_t> unit_bytes;
        size_t block_bytes = 0;

        UnitWriter(SortGlobal& global, ErrCtx& e, MorselBuffer* target, unsigned nthreads)
            : g(global), err(e), to(target), units(nthreads < 1 ? 1 : nthreads),
              unit_err(units.size()), unit_bytes(units.size(), 0) {}

        void stage(MorselPtr&& m, unsigned slot) {
            unit_bytes[slot] = cxx_morsel_nbytes(m.get());
            std::vector<MorselPtr> one{std::move(m)};
            units[slot] = MorselBuffer::SpillUnit();
            unit_err[slot].clear();
            if (!to->encode_unit(one, units[slot], unit_err[slot]) && unit_err[slot].empty())
                unit_err[slot] = "spill encode failed";
        }
        bool emit(unsigned slot) {
            if (!unit_err[slot].empty()) {
                fail_(g, err, unit_err[slot]);
                return false;
            }
            block_bytes = std::max(block_bytes, unit_bytes[slot]);
            if (to->add_unit(std::move(units[slot]))) return true;
            fail_(g, err, to->error());
            return false;
        }
    };

    std::unique_ptr<MorselBuffer> new_run_() const {
        auto run = std::make_unique<MorselBuffer>();
        run->configure(spill_env);
        run->set_label("Sort run");
        return run;
    }

    // Merge runs [first, first + count) into `to`. Each run's NEXT row group decodes in
    // the background while the merge consumes the current one: read-back otherwise
    // serializes on this thread.
    bool merge_runs_(SortGlobal& g, size_t first, size_t count, size_t rows, size_t bytes,
                     unsigned dop, const std::vector<uint32_t>* emit, MorselBuffer* to,
                     size_t* block_bytes, ErrCtx& err) {
        using Fetched = std::pair<bool, MorselPtr>;
        auto fetch = [](MorselBuffer* run, size_t rg) {
            return std::async(std::launch::async, [run, rg]() {
                MorselPtr m;
                const bool ok = run->get(rg, m);
                return Fetched(ok, std::move(m));
            });
        };
        std::vector<size_t> next_rg(count, 0);
        std::vector<std::future<Fetched>> ahead(count);
        auto next = [&](size_t r, MorselPtr& block) -> int {
            MorselBuffer& run = *g.runs[first + r].buf;
            const size_t claims = run.claim_count();
            if (next_rg[r] >= claims) return 0;
            if (!ahead[r].valid()) ahead[r] = fetch(&run, next_rg[r]);
            Fetched got = ahead[r].get();
            if (++next_rg[r] < claims) ahead[r] = fetch(&run, next_rg[r]);
            if (!got.first) {
                fail_(g, err, run.error());
                return -1;
            }
            block = std::move(got.second);
            return 1;
        };
        UnitWriter w(g, err, to, dop);
        const bool ok = merge_sorted_runs(
            count, spec, rows, bytes, dop, emit, next,
            [&w](MorselPtr&& m, unsigned slot) { w.stage(std::move(m), slot); },
            [&w](unsigned slot) { return w.emit(slot); }, err);
        for (auto& f : ahead) if (f.valid()) f.wait();
        if (block_bytes != nullptr) *block_bytes = w.block_bytes;
        return ok;
    }

    // Merge neighbouring runs into one until what is left fits `run_bytes` open at once.
    // Neighbours only, and the result takes their place, so ties still resolve in arrival
    // order. A group stops as soon as enough runs are gone: rewriting more is wasted
    // disk. Sweeps left to right, so no run is rewritten twice before every run has been
    // once. Two runs always merge, whatever their rows weigh.
    bool cap_fan_in_(SortGlobal& g, unsigned dop, ErrCtx& err) {
        size_t open = 0;
        for (const SortRun& run : g.runs) open += run.merge_bytes();
        size_t at = 0;
        while (open > run_bytes && g.runs.size() > 2) {
            if (at + 1 >= g.runs.size()) at = 0;
            size_t count = 0, held = 0, widest = 0;
            while (at + count < g.runs.size()) {
                const size_t add = g.runs[at + count].merge_bytes();
                if (count >= 2 && (held + add > run_bytes || open - held + widest <= run_bytes))
                    break;
                held += add;
                widest = std::max(widest, add);
                ++count;
            }
            SortRun merged;
            merged.buf = new_run_();
            if (!merge_runs_(g, at, count, kSortRunRowGroupRows, kSortRunRowGroupBytes, dop,
                             nullptr, merged.buf.get(), &merged.block_bytes, err))
                return false;
            if (!merged.buf->seal()) {
                fail_(g, err, merged.buf->error());
                return false;
            }
            for (size_t r = at; r < at + count; ++r) g.runs[r].buf->release();
            open = open - held + merged.merge_bytes();
            g.runs[at] = std::move(merged);
            g.runs.erase(g.runs.begin() + static_cast<std::ptrdiff_t>(at + 1),
                         g.runs.begin() + static_cast<std::ptrdiff_t>(at + count));
            ++at;
        }
        return true;
    }

    // Sort `pile` and write it as one run. Fails loud when spill is not configured:
    // the alternative is holding past the budget, which is the OOM this exists to stop.
    bool write_run_(SortGlobal& g, std::vector<MorselPtr>& pile, unsigned nthreads,
                    ErrCtx& err) {
        if (spill_env == nullptr || spill_env->root.empty()) {
            fail_(g, err,
                  "ORDER BY input passed SORT_RUN_BYTES (" + std::to_string(run_bytes) +
                      " bytes) and spill is not configured: set KVSTORE_LOCATION to a "
                      "local directory (file:// or a bare path)");
            return false;
        }
        SortRun run;
        run.buf = new_run_();
        UnitWriter w(g, err, run.buf.get(), nthreads);
        if (!sort_morsels_streamed(
                pile, spec, kSortRunRowGroupRows, kSortRunRowGroupBytes, nthreads,
                [&w](MorselPtr&& m, unsigned slot) { w.stage(std::move(m), slot); },
                [&w](unsigned slot) { return w.emit(slot); }, err))
            return false;
        pile.clear();
        if (!run.buf->seal()) {
            fail_(g, err, run.buf->error());
            return false;
        }
        run.block_bytes = w.block_bytes;
        std::lock_guard<std::mutex> lk(g.mtx);
        g.runs.push_back(std::move(run));
        return true;
    }
};

// ---- TopNSink (ORDER BY + LIMIT fused — HeapSortNode) -------------------------------

// One ORDER BY key of a worker's current n-th best row. A later row that does not sort
// before that row has n better (or equal and earlier) rows already held, so it is dropped
// before it is buffered.
struct TopNCut {
    bool null = false;
    DrakenType type{};
    uint32_t prefix = 0;            // string keys: str_prefix4 of `bytes`
    std::string bytes;
    uint64_t num = 0;
    __int128 wide = 0;

    static __int128 wide_key(const DrakenVector& v, uint32_t r) {
        const uint8_t* p = static_cast<const uint8_t*>(v.data) + static_cast<size_t>(v.selection[r]) * 16u;
        if (v.type == DRAKEN_UUID) return draken::ops::uuid_order_key(p);
        __int128 x;
        std::memcpy(&x, p, 16u);
        return x;
    }
    void take(const DrakenVector& v, uint32_t r) {
        type = v.type;
        null = !sort_row_valid(v, r);
        if (null) return;
        if (sort_type_is_string(type)) {
            const DrakenStringArena* sa = string_arena_of(v);
            const DrakenStringSlot* slot = &sa->slots[v.selection[r]];
            prefix = str_prefix4(slot);
            bytes.assign(reinterpret_cast<const char*>(str_data(slot, sa->arena)), str_length(slot));
        } else if (type == DRAKEN_DECIMAL128 || type == DRAKEN_UUID) {
            wide = wide_key(v, r);
        } else {
            num = sort_num_key(v, r);
        }
    }
    // Judge `n` rows of `v` (all rows when `in` is nullptr) on this key: better[r] = 1 for
    // a row that sorts before the cut; rows equal to it go to `tied`. Returns their number.
    uint32_t judge(const DrakenVector& v, const SortKeySpec& k, const uint32_t* in, uint32_t n,
                   uint8_t* better, uint32_t* tied) const {
        auto run = [&k, in, n, better, tied, cut_null = null, valid = v.validity](auto&& cmp) {
            const bool asc = k.ascending, nulls_first = k.nulls_first;
            uint32_t t = 0;
            for (uint32_t i = 0; i < n; ++i) {
                const uint32_t r = in != nullptr ? in[i] : i;
                const bool ok = valid == nullptr || ((valid[r >> 3] >> (r & 7)) & 1u);
                bool win, tie;
                if (!ok || cut_null) {
                    tie = !ok && cut_null;
                    win = !tie && (!ok) == nulls_first;
                } else {
                    const int c = cmp(r);
                    tie = c == 0;
                    win = !tie && (c < 0) == asc;
                }
                better[r] = win;
                tied[t] = r;              // t <= i: `tied` may be `in`
                t += tie;
            }
            return t;
        };
        if (sort_type_is_string(type)) {
            const DrakenStringArena* sa = string_arena_of(v);
            return run([slots = sa->slots, arena = sa->arena, sel = v.selection, head = prefix,
                        p = bytes.data(), len = static_cast<uint32_t>(bytes.size())](uint32_t r) {
                const DrakenStringSlot* slot = &slots[sel[r]];
                const uint32_t h = str_prefix4(slot);
                if (h != head) return h < head ? -1 : 1;
                const uint32_t n = str_length(slot), common = n < len ? n : len;
                const int c = common ? std::memcmp(str_data(slot, arena), p, common) : 0;
                return c != 0 ? c : (n < len ? -1 : (n > len ? 1 : 0));
            });
        }
        if (type == DRAKEN_DECIMAL128 || type == DRAKEN_UUID)
            return run([&v, w = wide](uint32_t r) {
                const __int128 x = wide_key(v, r);
                return x < w ? -1 : (x > w ? 1 : 0);
            });
        return run([&v, w = num](uint32_t r) {
            const uint64_t x = sort_num_key(v, r);
            return x < w ? -1 : (x > w ? 1 : 0);
        });
    }
};

struct TopNLocal : LocalSinkState {
    std::vector<MorselPtr> morsels;
    size_t rows = 0;
    std::vector<TopNCut> cut;       // one per ORDER BY key; empty until n rows are held
    bool rejecting = true;          // the last batch lost rows to the cut
    std::vector<uint8_t> better;    // reject()'s scratch
    std::vector<uint32_t> kept;
    // Top-N runtime boundary producer (only used when the sink is armed).
    TopNBoundaryTracker tracker;
};
struct TopNGlobal : GlobalSinkState {
    std::mutex mtx;
    std::vector<MorselPtr> candidates;
};

struct TopNSink : Sink, EmitSubset {
    std::vector<SortKeySpec> spec;
    size_t n_limit;
    MorselBuffer* out;
    size_t compact_threshold;
    size_t reject_threshold;
    // Top-N runtime boundary (docs/TOPN_RUNTIME_BOUNDARY_DESIGN.md). When armed, every
    // worker tracks the n best non-null values of the LEADING key over the rows it
    // receives and publishes the n-th into `boundary`, which the scan feeding this
    // sink reads before it submits each row group. It cannot be derived from
    // compact(): that only runs every max(4n, 65536) buffered rows, which a selective
    // scan never reaches mid-flight. nullptr = not armed (every pre-feature plan).
    // `boundary_col` is spec[0].col_idx; Engine::arm_topn_sink_boundary sets both.
    TopNBoundary* boundary = nullptr;
    int32_t boundary_col = -1;

    TopNSink(std::vector<SortKeySpec> s, size_t n, MorselBuffer* b,
             bool prune = false, std::vector<uint32_t> emit = {})
        : spec(std::move(s)), n_limit(n), out(b),
          compact_threshold(std::max<size_t>(4 * n, 65536)),
          reject_threshold(std::max<size_t>(4 * n, 4096)) {
        emit_prune = prune;
        emit_cols = std::move(emit);
    }

    std::unique_ptr<GlobalSinkState> make_global() override {
        return std::make_unique<TopNGlobal>();
    }
    std::unique_ptr<LocalSinkState> make_local(GlobalSinkState&) override {
        return std::make_unique<TopNLocal>();
    }

    // Reduce the worker's candidate set to its top N (bounds memory to O(N)).
    // NO emit subset here, deliberately: this is an INTERMEDIATE sort whose output
    // is sorted again on the next round and once more in finalize. Dropping the
    // ORDER BY key here would leave nothing to sort by.
    //
    // Width 1: this runs ON an execution worker, which must not fan out threads of its
    // own. Width 1 keeps both sort_perm paths (partial, or full for a large n_limit)
    // on this thread.
    void compact(TopNLocal& l, ErrCtx& err) {
        MorselBuffer tmp;
        sort_and_emit(l.morsels, spec, n_limit, n_limit == 0 ? 1 : n_limit, 1u, &tmp, err);
        if (err.code != 0) return;
        l.morsels = tmp.take_resident();
        l.rows = 0;
        for (const MorselPtr& m : l.morsels) l.rows += m->num_rows();
        if (n_limit != 0 && l.rows == n_limit) {
            const MorselPtr& last = l.morsels.back();
            l.cut.resize(spec.size());
            for (size_t k = 0; k < spec.size(); ++k)
                l.cut[k].take(last->columns[spec[k].col_idx].view, last->num_rows() - 1);
        }
    }

    // The rows among the first `rows` of `in` that sort before the cut, into l.kept.
    uint32_t survivors(const CxxMorsel& in, TopNLocal& l, uint32_t rows) const {
        uint32_t tied = rows;
        for (size_t k = 0; k < spec.size() && tied != 0; ++k)
            tied = l.cut[k].judge(in.columns[spec[k].col_idx].view, spec[k],
                                  k == 0 ? nullptr : l.kept.data(), tied, l.better.data(),
                                  l.kept.data());
        uint32_t n = 0;
        for (uint32_t r = 0; r < rows; ++r) {
            l.kept[n] = r;
            n += l.better[r];
        }
        return n;
    }

    // `in` without the rows the cut rules out: nullptr when none is left. Anything the
    // cut cannot judge passes through whole, for the sort to accept or refuse.
    MorselPtr reject(const MorselPtr& in, TopNLocal& l, ErrCtx& err) const {
        if (l.cut.empty()) return in;
        l.rejecting = false;
        const uint32_t rows = in->num_rows();
        for (size_t k = 0; k < spec.size(); ++k) {
            if (spec[k].col_idx >= in->columns.size()) return in;
            const DrakenVector& v = in->columns[spec[k].col_idx].view;
            if (v.type != l.cut[k].type || v.length != rows) return in;
        }
        l.better.resize(rows);
        l.kept.resize(rows);
        // A batch whose first rows mostly survive is not worth judging in full.
        const uint32_t sample = std::min<uint32_t>(rows, 512);
        if (survivors(*in, l, sample) > sample / 2) return in;
        const uint32_t n = survivors(*in, l, rows);
        if (n > rows / 2) return in;                 // copying most of it buys nothing
        l.rejecting = true;
        if (n == 0) return nullptr;
        l.kept.resize(n);
        std::vector<uint32_t> order(n), from(n, 0);
        for (uint32_t i = 0; i < n; ++i) order[i] = i;
        return gather_rows({in}, order, 0, n, from, l.kept, in->names, err);
    }

    SinkResult sink(const MorselPtr& batch, GlobalSinkState&, LocalSinkState& ls,
                    ErrCtx& err) override {
        auto& l = static_cast<TopNLocal&>(ls);
        MorselPtr in = batch;
        if (in->num_rows() == 0) return SinkResult::CONTINUE;
        if (boundary != nullptr)
            l.tracker.observe(in.get(), boundary_col, static_cast<uint32_t>(n_limit),
                              *boundary);
        in = reject(in, l, err);
        if (in == nullptr || err.code != 0) return SinkResult::CONTINUE;
        l.morsels.push_back(in);
        l.rows += in->num_rows();
        // Sort early while it buys rejections: to get a cut, then to tighten it.
        if (l.rows > (l.rejecting ? reject_threshold : compact_threshold)) compact(l, err);
        return SinkResult::CONTINUE;
    }
    void combine(GlobalSinkState& gs, LocalSinkState& ls, ErrCtx& err) override {
        auto& g = static_cast<TopNGlobal&>(gs);
        auto& l = static_cast<TopNLocal&>(ls);
        if (l.rows > n_limit) compact(l, err);
        if (err.code != 0) return;
        std::lock_guard<std::mutex> lk(g.mtx);
        for (MorselPtr& m : l.morsels) g.candidates.push_back(std::move(m));
    }
    void finalize(GlobalSinkState& gs, ErrCtx& err) override {
        auto& g = static_cast<TopNGlobal&>(gs);
        sort_and_emit(g.candidates, spec, n_limit, n_limit == 0 ? 1 : n_limit,
                      static_cast<unsigned>(g.query_dop), out, err, emit_ptr());
    }
};

// ---- WindowSink (the ranking / navigation / value window functions) ---------------
// ROW_NUMBER, RANK, DENSE_RANK, NTILE, PERCENT_RANK, CUME_DIST, LAG, LEAD,
// FIRST_VALUE, LAST_VALUE, NTH_VALUE.
//
// OVER (PARTITION BY p... ORDER BY o...). Breaker: buffer all input, sort by
// (partition keys ASC, order keys with their asc), one pass over the sorted rows
// computes every function's per-row value, appends them as columns, emits in
// sorted order. Sort-key equality (win_keys_equal) defines partition boundaries
// and order-ties EXACTLY (value compare, not a hash).
//
// That pass walks PARTITION at a time and, inside a partition, PEER GROUP at a
// time (a run of rows equal on the ORDER BY keys). Both are contiguous because
// the sort made them so, so the walk is still O(n) — and it gives every function
// the four numbers it needs as a closed form: the partition's start and end and
// the peer group's start and end. A row-at-a-time pass cannot serve NTILE,
// PERCENT_RANK or CUME_DIST (they need the partition's SIZE) nor LAST_VALUE /
// NTH_VALUE (they need its END), none of which is known until it closes.
//
// The gather kinds — LAG/LEAD/FIRST_VALUE/LAST_VALUE/NTH_VALUE — are a
// PERMUTATION GATHER, not a kernel: the value for output row i (in sorted order)
// is the argument column's value at some other sorted position within row i's
// partition, or NULL when that position falls outside it. LAG/LEAD locate it
// RELATIVE to i (i ∓ offset); FIRST_VALUE/LAST_VALUE/NTH_VALUE locate it against
// the PARTITION (its first row, its last row, its nth row). gather_rows already
// supports both halves of that — kGatherNullRow rows and a single-column emit
// subset — so these outputs reuse the canonical row gather and inherit every
// type it supports, string arenas and ARRAY children included.
//
// FIRST_VALUE/LAST_VALUE/NTH_VALUE are computed over the WHOLE ordered partition.
// See VALUE_FUNCTIONS in opteryx/operators/window/helpers.py for why that, and
// not the SQL standard's default frame, is the reading here.
//
// The mirror of these codes is WINDOW_FUNCTIONS in
// opteryx/operators/window/helpers.py — change one, change both.

enum class WinFn : uint8_t {
    RowNumber = 0, Rank = 1, DenseRank = 2, Lag = 3, Lead = 4,
    Ntile = 5, PercentRank = 6, CumeDist = 7,
    FirstValue = 8, LastValue = 9, NthValue = 10,
};

// The three output shapes. Every kind is in exactly one of them, and the
// switch statements below are exhaustive over each — a new kind that is added
// to the enum without being classified here lands in no shape and produces no
// column, so classify it in ALL THREE predicates, not just the one that looks
// relevant.
//
// GATHER: the output is a VALUE read from another row of the partition. The
// per-row result is a SOURCE ROW ID and the value is produced by the canonical
// row gather, so the output takes the ARGUMENT's type, whatever it is.
inline bool win_fn_is_gather(WinFn k) {
    return k == WinFn::Lag || k == WinFn::Lead || k == WinFn::FirstValue ||
           k == WinFn::LastValue || k == WinFn::NthValue;
}
// FLOAT: the output is a FRACTION of the partition — FLOAT64.
inline bool win_fn_is_float(WinFn k) {
    return k == WinFn::PercentRank || k == WinFn::CumeDist;
}
// INT: everything else — a count or an ordinal, INT64.
//
// win_fn_is_rank_valued is NARROWER than win_fn_is_int: NTILE is an INT64
// ordinal but is not a rank, so a fused `output <= K` top-K filter must not be
// applied to it (its bucket boundaries depend on the partition size). The
// mirror of this set is RANK_VALUED in opteryx/operators/window/helpers.py.
inline bool win_fn_is_rank_valued(WinFn k) {
    return k == WinFn::RowNumber || k == WinFn::Rank || k == WinFn::DenseRank;
}

// arg_col / offset are only meaningful for SOME kinds:
//   arg_col — the INPUT column the value is read from; the gather kinds only,
//             -1 for every other kind.
//   offset  — the kind's single constant integer parameter:
//               Lag/Lead  the row shift (>= 0)
//               Ntile     the bucket count (>= 1)
//               NthValue  the 1-based position within the partition (>= 1)
//             unused (0) for every other kind.
struct WindowFnSpec { WinFn kind; std::string name; int arg_col = -1; int64_t offset = 0; };

struct WindowLocal : LocalSinkState { std::vector<MorselPtr> morsels; };
struct WindowGlobal : GlobalSinkState { std::mutex mtx; std::vector<MorselPtr> morsels; };

inline bool win_keys_equal(const std::vector<SortKeyColumn>& keys, uint32_t a,
                           uint32_t b, size_t kb, size_t ke) {
    for (size_t k = kb; k < ke; ++k) {
        const SortKeyColumn& c = keys[k];
        uint8_t va = c.valid[a], vb = c.valid[b];
        if (va != vb) return false;
        if (!va) continue;                       // both NULL → equal on this key
        if (c.is_str) {
            if (c.slen[a] != c.slen[b]) return false;
            if (c.slen[a] && std::memcmp(c.sptr[a], c.sptr[b], c.slen[a]) != 0)
                return false;
        } else if (c.is_i128) {
            if (c.num128[a] != c.num128[b]) return false;
        } else {
            if (c.num[a] != c.num[b]) return false;
        }
    }
    return true;
}

struct WindowSink : Sink, EmitSubset {
    std::vector<SortKeySpec> sort_spec;   // [partition keys asc..., order keys...]
    size_t n_part;                        // # partition keys at the front of sort_spec
    std::vector<WindowFnSpec> funcs;
    MorselBuffer* out;
    int64_t top_k;                        // WindowTopKFusionStrategy hint; <0 = none
    size_t chunk_rows;

    WindowSink(std::vector<SortKeySpec> s, size_t np, std::vector<WindowFnSpec> f,
               MorselBuffer* b, int64_t topk = -1, size_t chunk = 131072,
               bool prune = false, std::vector<uint32_t> emit = {})
        : sort_spec(std::move(s)), n_part(np), funcs(std::move(f)), out(b),
          top_k(topk), chunk_rows(chunk) {
        emit_prune = prune;
        emit_cols = std::move(emit);
    }

    std::unique_ptr<GlobalSinkState> make_global() override {
        return std::make_unique<WindowGlobal>();
    }
    std::unique_ptr<LocalSinkState> make_local(GlobalSinkState&) override {
        return std::make_unique<WindowLocal>();
    }
    SinkResult sink(const MorselPtr& in, GlobalSinkState&, LocalSinkState& ls,
                    ErrCtx&) override {
        if (in->num_rows() > 0) static_cast<WindowLocal&>(ls).morsels.push_back(in);
        return SinkResult::CONTINUE;
    }
    void combine(GlobalSinkState& gs, LocalSinkState& ls, ErrCtx&) override {
        auto& g = static_cast<WindowGlobal&>(gs);
        auto& l = static_cast<WindowLocal&>(ls);
        std::lock_guard<std::mutex> lk(g.mtx);
        for (MorselPtr& m : l.morsels) g.morsels.push_back(std::move(m));
    }
    void finalize(GlobalSinkState& gs, ErrCtx& err) override {
        auto& g = static_cast<WindowGlobal&>(gs);
        std::vector<MorselPtr> src;
        for (const MorselPtr& m : g.morsels) if (m->num_rows() > 0) src.push_back(m);
        if (src.empty()) return;

        const unsigned dop = static_cast<unsigned>(g.query_dop);
        std::vector<uint32_t> row_m, row_r;
        size_t n = flatten_rows(src, row_m, row_r, dop);
        std::vector<SortKeyColumn> keys;
        if (!build_sort_keys(src, sort_spec, keys, err, dop)) return;
        std::vector<uint32_t> perm(n);
        for (size_t i = 0; i < n; ++i) perm[i] = static_cast<uint32_t>(i);
        sort_perm(keys, perm, SIZE_MAX, dop);

        // Rank numbers in perm order (gather_rows emits rows in perm order too).
        // Navigation functions (LAG/LEAD) get no rank: their per-row value is a
        // SOURCE ROW ID — the global row id of the row `offset` sorted positions
        // away, or kGatherNullRow when that position falls outside the partition.
        // Same-partition is decided by partition-key equality, which is exact: the
        // sort groups each partition contiguously, so the row at i±offset is in row
        // i's partition iff their partition keys compare equal (win_keys_equal).
        size_t nf = funcs.size();
        if (top_k >= 0 && nf > 0 && !win_fn_is_rank_valued(funcs[0].kind)) {
            // WindowTopKFusionStrategy only fuses rank-valued outputs. Fusing
            // any other kind would filter on its values as if they were ranks —
            // a NTILE bucket, a CUME_DIST fraction, or a LAG'd value.
            err.code = 1;
            err.msg = "WindowSink: top_k fused onto a window function that is not "
                      "rank-valued — fail loud, never a silent wrong answer";
            return;
        }
        for (size_t f = 0; f < nf; ++f) {
            if (funcs[f].kind == WinFn::Ntile && funcs[f].offset < 1) {
                err.code = 1;
                err.msg = "WindowSink: NTILE bucket count must be >= 1";
                return;
            }
            if (funcs[f].kind == WinFn::NthValue && funcs[f].offset < 1) {
                err.code = 1;
                err.msg = "WindowSink: NTH_VALUE position must be >= 1";
                return;
            }
        }
        std::vector<std::vector<int64_t>> ranks(nf);
        std::vector<std::vector<double>> fracs(nf);
        std::vector<std::vector<uint32_t>> nav_order(nf);
        for (size_t f = 0; f < nf; ++f) {
            if (win_fn_is_gather(funcs[f].kind)) nav_order[f].resize(n);
            else if (win_fn_is_float(funcs[f].kind)) fracs[f].resize(n);
            else ranks[f].resize(n);
        }

        // Partition at a time, and within a partition peer group at a time.
        //
        // The previous single forward pass could not serve the whole set: NTILE,
        // PERCENT_RANK and CUME_DIST need the partition's SIZE, and FIRST_VALUE/
        // LAST_VALUE/NTH_VALUE need its BOUNDS — none of which is known until the
        // partition closes. Walking the extents first costs the same O(n) (the
        // sort already grouped both partitions and peer groups contiguously) and
        // makes every per-row value a closed-form expression of
        // (partition start, partition end, peer-group start, peer-group end)
        // rather than of the previous row.
        //
        // A peer group is a run equal on the ORDER BY keys. With no ORDER BY (the
        // internal INTERSECT/EXCEPT ALL ROW_NUMBER) the key range is empty,
        // win_keys_equal is vacuously true, and the whole partition is one peer
        // group — which is the right reading: with no ordering every row ties.
        //
        // The extents are found in parallel, in sorted order. Pass 1 classifies each
        // sorted position against its predecessor — brk[i] = 2 opens a partition, 1
        // opens a peer group inside one, 0 continues the group — the same split as
        // comparing every row with its run's FIRST row, because win_keys_equal is an
        // exact equality. Pass 2 gives every row its value from (partition start,
        // partition end, peer-group start, peer-group end, dense rank), each team
        // member walking its own slice of the sorted positions. What a slice inherits
        // from the slices before it (the open group and partition, the dense rank so
        // far) and the first break after it are settled serially, between the passes,
        // from one summary per slice.
        const size_t nk = sort_spec.size();
        const unsigned wt = sort_team_width(n, dop);
        auto slice_lo = [n, wt](unsigned t) { return n * t / wt; };
        constexpr size_t kNone = SIZE_MAX;
        struct WalkSlice {
            size_t first_g = SIZE_MAX, last_g = SIZE_MAX;   // first / last group break
            size_t first_p = SIZE_MAX, last_p = SIZE_MAX;   // first / last partition break
            int64_t groups = 0;                       // group breaks in the slice
            int64_t groups_from_last_p = 0;           // ...from last_p on (all if none)
        };
        std::vector<uint8_t> brk(n);
        std::vector<WalkSlice> slices(wt);
        fork_join(wt, [&](unsigned t) {
            const size_t lo = slice_lo(t), hi = slice_lo(t + 1);
            WalkSlice sl;
            for (size_t i = lo; i < hi; ++i) {
                uint8_t b;
                if (i == 0 || !win_keys_equal(keys, perm[i], perm[i - 1], 0, n_part)) b = 2;
                else b = win_keys_equal(keys, perm[i], perm[i - 1], n_part, nk) ? 0 : 1;
                brk[i] = b;
                if (b == 0) continue;
                if (sl.first_g == kNone) sl.first_g = i;
                sl.last_g = i;
                ++sl.groups;
                if (b == 2) {
                    if (sl.first_p == kNone) sl.first_p = i;
                    sl.last_p = i;
                    sl.groups_from_last_p = 0;
                }
                ++sl.groups_from_last_p;
            }
            slices[t] = sl;
        });

        // Carry-in for each slice: the group and partition open at its first row, the
        // dense rank reached just before it, and the first group / partition break
        // after it (n when none). Slice 0 starts on a partition break, so its
        // carry-in is never read.
        struct WalkCarry { size_t gs = 0, ps = 0, ge_after = 0, pe_after = 0; int64_t dense = 0; };
        std::vector<WalkCarry> carry(wt);
        {
            size_t gs = 0, ps = 0;
            int64_t dense = 0;
            for (unsigned t = 0; t < wt; ++t) {
                carry[t].gs = gs;
                carry[t].ps = ps;
                carry[t].dense = dense;
                const WalkSlice& sl = slices[t];
                if (sl.last_g != kNone) gs = sl.last_g;
                if (sl.last_p != kNone) { ps = sl.last_p; dense = sl.groups_from_last_p; }
                else dense += sl.groups;
            }
            size_t ge = n, pe = n;
            for (unsigned t = wt; t-- > 0;) {
                carry[t].ge_after = ge;
                carry[t].pe_after = pe;
                if (slices[t].first_g != kNone) ge = slices[t].first_g;
                if (slices[t].first_p != kNone) pe = slices[t].first_p;
            }
        }

        // Every function's value for sorted position i, given its extents.
        auto emit_row = [&](size_t i, size_t ps, size_t pe, size_t gs, size_t ge,
                            int64_t dense) {
            const int64_t pn = static_cast<int64_t>(pe - ps);
            // RANK is the peer group's FIRST position; CUME_DIST counts through
            // its LAST. Both are properties of the group, not of the row.
            const int64_t rank = static_cast<int64_t>(gs - ps) + 1;
            const int64_t through_last_peer = static_cast<int64_t>(ge - ps);
            const int64_t idx = static_cast<int64_t>(i - ps);  // 0-based
            for (size_t f = 0; f < nf; ++f) {
                const WindowFnSpec& fn = funcs[f];
                if (win_fn_is_gather(fn.kind)) {
                    // Every gather kind resolves to one absolute position
                    // within [ps, pe); anything outside is NULL.
                    int64_t j;
                    switch (fn.kind) {
                        case WinFn::Lag:
                            j = static_cast<int64_t>(i) - fn.offset; break;
                        case WinFn::Lead:
                            j = static_cast<int64_t>(i) + fn.offset; break;
                        case WinFn::FirstValue:
                            j = static_cast<int64_t>(ps); break;
                        case WinFn::LastValue:
                            j = static_cast<int64_t>(pe) - 1; break;
                        default:  // NthValue, 1-based within the partition
                            j = static_cast<int64_t>(ps) + fn.offset - 1; break;
                    }
                    bool in_part = j >= static_cast<int64_t>(ps) &&
                                   j < static_cast<int64_t>(pe);
                    nav_order[f][i] =
                        in_part ? perm[static_cast<size_t>(j)] : kGatherNullRow;
                    continue;
                }
                if (win_fn_is_float(fn.kind)) {
                    double val;
                    if (fn.kind == WinFn::PercentRank) {
                        // (rank - 1) / (rows - 1); a one-row partition has
                        // no spread to be a fraction of, and the standard
                        // fixes that degenerate case at 0.
                        val = pn > 1
                            ? static_cast<double>(rank - 1) /
                              static_cast<double>(pn - 1)
                            : 0.0;
                    } else {  // CumeDist — always in (0, 1]
                        val = static_cast<double>(through_last_peer) /
                              static_cast<double>(pn);
                    }
                    fracs[f][i] = val;
                    continue;
                }
                int64_t val;
                switch (fn.kind) {
                    case WinFn::RowNumber: val = idx + 1; break;
                    case WinFn::Rank:      val = rank; break;
                    case WinFn::DenseRank: val = dense; break;
                    default: {  // Ntile
                        // pn rows into k buckets: the first (pn % k) buckets
                        // take one row more than the rest. When k > pn the
                        // quotient is 0, every one of the first pn buckets
                        // takes exactly one row, and `big` spans the whole
                        // partition — so the `/ q` branch is unreachable and
                        // cannot divide by zero.
                        const int64_t k = fn.offset;
                        const int64_t q = pn / k;
                        const int64_t r = pn % k;
                        const int64_t big = r * (q + 1);
                        val = idx < big ? idx / (q + 1) + 1
                                        : r + (idx - big) / q + 1;
                        break;
                    }
                }
                ranks[f][i] = val;
            }
        };

        fork_join(wt, [&](unsigned t) {
            const size_t lo = slice_lo(t), hi = slice_lo(t + 1);
            const WalkCarry& c = carry[t];
            // First position in [from, hi) whose break is at least `level`, else the
            // first such break after the slice.
            auto next_break = [&brk, hi](size_t from, uint8_t level, size_t after) {
                for (size_t j = from; j < hi; ++j) if (brk[j] >= level) return j;
                return after;
            };
            size_t ps = c.ps, gs = c.gs;
            int64_t dense = c.dense;
            // Ends of the group / partition open at `lo` (recomputed below when `lo`
            // itself opens one).
            size_t ge = next_break(lo, 1, c.ge_after);
            size_t pe = next_break(lo, 2, c.pe_after);
            for (size_t i = lo; i < hi; ++i) {
                const uint8_t b = brk[i];
                if (b == 2) {
                    ps = i;
                    pe = next_break(i + 1, 2, c.pe_after);
                    dense = 0;
                }
                if (b != 0) {
                    gs = i;
                    ge = next_break(i + 1, 1, c.ge_after);
                    ++dense;
                }
                emit_row(i, ps, pe, gs, ge, dense);
            }
        });

        // WindowTopKFusionStrategy's fused `WHERE <rank> <= K` filter (top_k >= 0):
        // every row still got an exact rank above — RANK/DENSE_RANK ties can only be
        // resolved once every row in the partition is known — but only the surviving
        // prefix needs to be gathered and emitted. Compacts `perm`/`ranks` down to the
        // kept rows once (O(n) pass, no per-element branch in the gather loop below),
        // so a query keeping 200k of 10M ranked rows doesn't materialize, copy, then
        // immediately filter back out the other 9.8M via a separate downstream Filter.
        std::vector<uint32_t> kept_perm;
        std::vector<std::vector<int64_t>> filtered_ranks;
        std::vector<std::vector<double>> filtered_fracs;
        std::vector<std::vector<uint32_t>> filtered_nav;
        const std::vector<uint32_t>* gather_order = &perm;
        const std::vector<std::vector<int64_t>>* ranks_src = &ranks;
        const std::vector<std::vector<double>>* fracs_src = &fracs;
        const std::vector<std::vector<uint32_t>>* nav_src = &nav_order;
        size_t total = n;
        if (top_k >= 0 && nf > 0) {
            std::vector<uint32_t> kept;
            kept.reserve(n);
            for (size_t i = 0; i < n; ++i) if (ranks[0][i] <= top_k) kept.push_back(static_cast<uint32_t>(i));
            total = kept.size();
            kept_perm.resize(total);
            for (size_t j = 0; j < total; ++j) kept_perm[j] = perm[kept[j]];
            // Nav entries are GLOBAL row ids (or kGatherNullRow), so compacting the
            // OUTPUT rows never invalidates them — a source row outside the kept set
            // is still gathered from `src` by id.
            //
            // funcs[0] is rank-valued (guarded above), but the OTHER functions on the
            // same window are not restricted: `ROW_NUMBER() OVER w, CUME_DIST() OVER w
            // ... WHERE rn <= 5` compacts a float column alongside the rank. Every
            // per-row array is compacted, whatever its shape.
            filtered_ranks.assign(nf, {});
            filtered_fracs.assign(nf, {});
            filtered_nav.assign(nf, {});
            for (size_t f = 0; f < nf; ++f) {
                if (!ranks[f].empty()) {
                    filtered_ranks[f].resize(total);
                    for (size_t j = 0; j < total; ++j) filtered_ranks[f][j] = ranks[f][kept[j]];
                }
                if (!fracs[f].empty()) {
                    filtered_fracs[f].resize(total);
                    for (size_t j = 0; j < total; ++j) filtered_fracs[f][j] = fracs[f][kept[j]];
                }
                if (!nav_order[f].empty()) {
                    filtered_nav[f].resize(total);
                    for (size_t j = 0; j < total; ++j) filtered_nav[f][j] = nav_order[f][kept[j]];
                }
            }
            gather_order = &kept_perm;
            ranks_src = &filtered_ranks;
            fracs_src = &filtered_fracs;
            nav_src = &filtered_nav;
        }

        // Chunked gather: each chunk builds one independent output morsel (its own
        // gather_rows call + its own rank columns) — no cross-chunk state, so chunks
        // are dispatched to a one-shot thread pool-let (same idiom as
        // parallel_stable_sort_perm / GroupBySink::finalize above) and written into
        // pre-sized slots so `out->morsels` still ends up in sorted-chunk order,
        // which downstream relies on (WindowNode's pipeline runs at dop 1 to
        // preserve it).
        const std::vector<std::string>& names = src.front()->names;
        size_t num_chunks = (total + chunk_rows - 1) / chunk_rows;
        std::vector<MorselPtr> chunk_out(num_chunks);

        unsigned nt = static_cast<unsigned>(g.query_dop);
        if (nt > num_chunks) nt = static_cast<unsigned>(num_chunks);
        if (total < 200000) nt = 1;
        if (nt < 1) nt = 1;

        std::vector<ErrCtx> errs(nt);
        std::atomic<size_t> next_chunk{0};
        auto worker = [&](unsigned tid) {
            for (;;) {
                size_t ci = next_chunk.fetch_add(1);
                if (ci >= num_chunks) break;
                size_t start = ci * chunk_rows;
                size_t count = std::min(chunk_rows, total - start);
                // The PARTITION BY / ORDER BY keys were consumed by build_sort_keys
                // and win_keys_equal above — the ranks are already computed — so a
                // key nothing above this window reads dies here rather than being
                // gathered into every output row.
                MorselPtr m = gather_rows(src, *gather_order, start, count, row_m, row_r,
                                          names, errs[tid], emit_ptr());
                if (errs[tid].code != 0) return;
                uint32_t cn = static_cast<uint32_t>(count);
                for (size_t f = 0; f < nf; ++f) {
                    if (win_fn_is_gather(funcs[f].kind)) {
                        // LAG/LEAD/FIRST_VALUE/LAST_VALUE/NTH_VALUE: gather the
                        // argument column by the source ids computed above.
                        // gather_rows handles the NULL rows (kGatherNullRow) and
                        // every supported type; the emit subset narrows it to the
                        // one argument column.
                        size_t ncols_in = src.front()->columns.size();
                        if (funcs[f].arg_col < 0 ||
                            static_cast<size_t>(funcs[f].arg_col) >= ncols_in) {
                            errs[tid].code = 1;
                            errs[tid].msg = "WindowSink: window function "
                                            "argument column index out of range";
                            return;
                        }
                        std::vector<uint32_t> one_col{
                            static_cast<uint32_t>(funcs[f].arg_col)};
                        MorselPtr nav = gather_rows(src, (*nav_src)[f], start, count,
                                                    row_m, row_r, names, errs[tid],
                                                    &one_col);
                        if (nav == nullptr || errs[tid].code != 0) return;
                        m->columns.push_back(std::move(nav->columns[0]));
                        m->names.push_back(funcs[f].name);
                        continue;
                    }
                    // A computed output column: INT64 counts/ordinals, or the
                    // FLOAT64 fractions PERCENT_RANK/CUME_DIST produce. Same
                    // dense-identity vector either way, so the two differ only in
                    // element width, source array, and DrakenType.
                    const bool is_float = win_fn_is_float(funcs[f].kind);
                    const size_t width = is_float ? sizeof(double) : sizeof(int64_t);
                    void* data = draken_malloc((cn == 0 ? 1 : cn) * width);
                    if (data == nullptr) {
                        errs[tid].code = 1;
                        errs[tid].msg = "WindowSink: out of memory allocating a "
                                        "window function output column";
                        return;
                    }
                    if (is_float) {
                        double* out_d = static_cast<double*>(data);
                        for (uint32_t j = 0; j < cn; ++j) out_d[j] = (*fracs_src)[f][start + j];
                    } else {
                        int64_t* out_i = static_cast<int64_t*>(data);
                        for (uint32_t j = 0; j < cn; ++j) out_i[j] = (*ranks_src)[f][start + j];
                    }
                    uint32_t* sel = static_cast<uint32_t*>(
                        draken_malloc((cn == 0 ? 1 : cn) * sizeof(uint32_t)));
                    if (sel == nullptr) {
                        draken_free(data);
                        errs[tid].code = 1;
                        errs[tid].msg = "WindowSink: out of memory allocating a "
                                        "window function selection vector";
                        return;
                    }
                    for (uint32_t j = 0; j < cn; ++j) sel[j] = j;
                    DrakenVector v;
                    v.data = data; v.selection = sel; v.data_length = cn; v.length = cn;
                    v.validity = nullptr;
                    v.type = is_float ? DRAKEN_FLOAT64 : DRAKEN_INT64;
                    v.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
                    CxxColumn c;
                    c.own = std::make_shared<VectorOwner>(
                        v, OwnedBuffer<void>(data), OwnedBuffer<uint8_t>(nullptr),
                        OwnedBuffer<void>(sel));
                    c.own->logical_type = nullptr;
                    c.view = c.own->vec;
                    m->columns.push_back(std::move(c));
                    m->names.push_back(funcs[f].name);
                }
                chunk_out[ci] = std::move(m);
            }
        };
        fork_join(nt, worker);
        for (ErrCtx& e : errs) {
            if (e.code != 0) { err = e; return; }
        }
        for (MorselPtr& m : chunk_out) {
            if (!out->append(m)) {
                err.code = 1;
                err.msg = out->error().c_str();
                return;
            }
        }
    }
};

}  // namespace opteryx::engine
