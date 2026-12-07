#pragma once
// Per-decode counters for the rugo Parquet decoder.
//
// Every DecodeColumnFromChunk call fills the DecodeStats in its DecodedColumn
// (zeroed at entry with the rest of DecodedColumnMeta), and the caller adds it
// into whatever owns the work: the engine's ParquetIOPipeline keeps a
// DecodeStatsTotal and reports it in that scan's diagnostics, so every number
// belongs to one scan of one query. Nothing here is process-wide: header-defined
// globals were one copy per extension under clang on Linux (extensions load
// RTLD_LOCAL), and they mixed the counts of concurrent queries.

#include <atomic>
#include <chrono>

namespace rugo_tel {

// X(name): every counter, once. Timers are nanoseconds.
#define RUGO_DECODE_STATS(X)                                                              \
    X(decompress_ns)        /* ZSTD/Snappy decompression, dictionary and data pages */   \
    X(dict_parse_ns)        /* dictionary value parsing */                               \
    X(prescan_ns)           /* page pre-scan metadata collection */                      \
    X(page_parallel_ns)     /* parallel page decoding */                                 \
    X(rle_ns)               /* RLE/bit-packed index decode */                            \
    X(val_expand_ns)        /* index -> value expansion */                               \
    X(mask_filter_ns)       /* post-loop row-mask filter */                              \
    X(validity_bmp_ns)      /* validity bitmap construction */                           \
    X(ba_stub_chunks)       /* byte_array chunks decoded length-only (values stubbed) */ \
    /* Page search (docs/PARQUET_PAGE_SEARCH_DESIGN.md §9). */                           \
    X(ps_pages)             /* data pages the search evaluated */                        \
    X(ps_pages_discarded)   /* of those, pages that emitted no row */                    \
    X(ps_pages_fallthrough) /* pages the search cannot read (DELTA_BYTE_ARRAY) */        \
    X(ps_rows_in)           /* rows of evaluated pages */                                \
    X(ps_rows_out)          /* rows of evaluated pages that passed */                    \
    X(ps_dict_entries)      /* dictionary entries searched */                            \
    X(ps_dict_entries_pass) /* dictionary entries that passed */                         \
    /* Dictionary pages decided per code (docs/PARQUET_RUN_DOMAIN_PREDICATE_DESIGN.md    \
       §11): values decided from one RLE run lookup vs codes unpacked. */                \
    X(ps_runs_filled)                                                                    \
    X(ps_codes_unpacked)                                                                 \
    X(ps_pages_whole)       /* integer-search pages kept whole (>1/64 of rows passed) */

// One decode call's counts. Written only by the thread running that call.
struct DecodeStats {
#define RUGO_TEL_FIELD(n) long long n = 0;
    RUGO_DECODE_STATS(RUGO_TEL_FIELD)
#undef RUGO_TEL_FIELD
};

// A scan's running total: its decode workers add concurrently.
struct DecodeStatsTotal {
#define RUGO_TEL_FIELD(n) std::atomic<long long> n{0};
    RUGO_DECODE_STATS(RUGO_TEL_FIELD)
#undef RUGO_TEL_FIELD

    void add(const DecodeStats& s) {
#define RUGO_TEL_ADD(n) n.fetch_add(s.n, std::memory_order_relaxed);
        RUGO_DECODE_STATS(RUGO_TEL_ADD)
#undef RUGO_TEL_ADD
    }

    DecodeStats snapshot() const {
        DecodeStats s;
#define RUGO_TEL_LOAD(n) s.n = n.load(std::memory_order_relaxed);
        RUGO_DECODE_STATS(RUGO_TEL_LOAD)
#undef RUGO_TEL_LOAD
        return s;
    }
};

using Clock = std::chrono::steady_clock;
using TP    = std::chrono::time_point<Clock>;

inline TP now() { return Clock::now(); }

inline long long elapsed_ns(TP t0) {
    return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - t0).count();
}

} // namespace rugo_tel

#define RUGO_TEL_START(name)       auto name = rugo_tel::now()
#define RUGO_TEL_ACCUM(acc, name)  ((acc) += rugo_tel::elapsed_ns(name))
