#pragma once
// Per-operator counters for the native GROUP BY and DISTINCT sinks.
//
// Each GroupBySink / DistinctSink owns a GroupByStatsTotal; its worker threads add
// into it, and Engine::collect_groupby_stats() reads one row per operator after the
// run, which the compiler stores in the query's telemetry (`groupby_diagnostics`).
// No process-wide state: every number belongs to one operator of one query.
// Accumulation is per morsel or per event, never per row.

#include <atomic>
#include <chrono>

namespace opteryx::engine::groupby_tel {

// X(name, initial): every counter, once. Timers are nanoseconds.
#define GROUPBY_STATS(X)                                                                   \
    X(hash_ns, 0)            /* Pass A: compute_row_hashes over GROUP BY keys */          \
    X(probe_ns, 0)           /* Pass B: find_or_insert_id + partition lane growth */      \
    X(apply_ns, 0)           /* Pass C: per-aggregate-function state update */            \
    X(calls, 0)              /* GroupBySink::sink() calls (morsels) */                    \
    X(fin_dedup_ns, 0)       /* DistinctSink finalize: cross-worker dedup (cpu sum) */    \
    X(fin_gather_ns, 0)      /* DistinctSink finalize: gather_rows emit (cpu sum) */      \
    /* Parvi low-card gate engagement. */                                                  \
    X(parvi_sinks, 0)        /* GroupBySink locals armed with parvi partitions */         \
    X(parvi_promotes, 0)     /* partition's parvi front map overflowed (estimate misfire) */ \
    X(mid_promotes, 0)       /* partition outgrew the bounded mid tier -> carchar */      \
    X(distinct_parvi_sinks, 0)    /* DistinctSink locals armed with a parvi front set */  \
    X(distinct_parvi_promotes, 0) /* front set overflowed (estimate misfire) */           \
    X(distinct_dict_morsels, 0)   /* DistinctSink morsels probed once per dictionary code */ \
    /* Adaptive raw mode and the radix-partitioned merge. */                               \
    X(raw_switches, 0)       /* worker stopped probing its local tables */                \
    X(pack_switches, 0)      /* worker started appending {hash, count} (GBPack) */         \
    X(pack_returns, 0)       /* ...and went back to its tables: mostly repeats */          \
    X(merge_bucketed, 0)     /* partitions merged through radix buckets */                \
    X(merge_buckets, 0)      /* buckets those partitions were split into */               \
    X(merge_width, 0)        /* threads GroupBySink finalize merged/emitted on (stored) */ \
    X(merge_cpu_ns, 0)       /* GroupBySink finalize CPU, summed over its threads */      \
    /* GROUP BY -> ORDER BY <aggregate> LIMIT k (docs/GROUPBY_TOPK_FUSION_DESIGN.md). */   \
    X(topk_pruned, 0)        /* merged partitions/buckets cut to their top k */           \
    X(cd_cut_pairs, 0)       /* COUNT(DISTINCT) pairs dropped: their group cannot win */  \
    X(da_morsels, 0)         /* morsels aggregated by the direct-array path */            \
    X(da_layouts_stats, 0)   /* direct-array layouts fixed from planner bounds */         \
    X(da_layouts_prescan, 0) /* ...fixed from a first-morsel prescan */                   \
    X(da_rejects, 0)         /* layout over the slot budget: worker hashes */             \
    X(da_fallbacks, 0)       /* key outside the layout: state spilled to hashing */       \
    X(dict_codepass, 0)      /* dict-path morsels aggregated through codes */             \
    /* R4 cardinality signal (docs/GROUPBY_REDESIGN_2026_10_12.md). */                     \
    X(raw_from_plan, 0)      /* workers that started raw on the planner's estimate */     \
    X(mid_skipped, 0)        /* workers that never armed medius (estimate far above it) */ \
    X(est_groups, 0)         /* merged per-worker KMV estimate at finalize (stored) */    \
    X(est_groups_is_lower_bound, 0) /* 1: raw or seeded groups never reached the sketch */ \
    X(planner_ndv, -1)       /* the planner's estimate handed to the sink (stored) */     \
    X(ticket_sinks, 0)       /* R9: locals that ran the shared ticket table */            \
    X(ticket_spills, 0)      /* R9: ticket tables that overflowed into the partitions */

// One operator's counts, as read after the run.
struct GroupByStats {
#define GROUPBY_TEL_FIELD(n, init) long long n = init;
    GROUPBY_STATS(GROUPBY_TEL_FIELD)
#undef GROUPBY_TEL_FIELD
};

// An operator's running total: its workers add concurrently.
struct GroupByStatsTotal {
#define GROUPBY_TEL_FIELD(n, init) std::atomic<long long> n{init};
    GROUPBY_STATS(GROUPBY_TEL_FIELD)
#undef GROUPBY_TEL_FIELD

    GroupByStats snapshot() const {
        GroupByStats s;
#define GROUPBY_TEL_LOAD(n, init) s.n = n.load(std::memory_order_relaxed);
        GROUPBY_STATS(GROUPBY_TEL_LOAD)
#undef GROUPBY_TEL_LOAD
        return s;
    }
};

using Clock = std::chrono::steady_clock;
using TP    = std::chrono::time_point<Clock>;

inline TP now() { return Clock::now(); }

inline long long elapsed_ns(TP t0) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - t0).count();
}

// GROUP BY block pool (gb_block_store.hpp): process-wide, because the pool is. Defined
// there, declared here for the Cython surface so this header stays dependency-free.
inline long long gb_pool_hits_count();
inline long long gb_pool_misses_count();
inline long long gb_pool_os_bytes_count();
inline long long gb_pool_freed_bytes_count();
inline long long gb_pool_retained_bytes();

}  // namespace opteryx::engine::groupby_tel

#define GROUPBY_TEL_START(name)      auto name = opteryx::engine::groupby_tel::now()
#define GROUPBY_TEL_ACCUM(acc, name) (acc).fetch_add(opteryx::engine::groupby_tel::elapsed_ns(name), \
                                                       std::memory_order_relaxed)
