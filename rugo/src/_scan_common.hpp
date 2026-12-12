#pragma once
// rugo/src/_scan_common.hpp — what every rugo scan pipeline shares, whatever the format: the
// process-wide local file table and its off-path unmapper, and the output contract a scan
// hands the engine (PoolSink, DirectKind, ColumnOut, MorselRef, the worker-side predicate and
// key-admission callbacks). Moved verbatim out of rugo/src/parquet/io_pipeline.hpp
// (docs/VORTEX_FORMAT_PROPOSAL.md D8a) so the Vortex pipeline builds on the same contract.

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <limits>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>
#include <fcntl.h>
#include <unistd.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <sys/stat.h>

#include "core/string_slot.h"
#include "ops/string_hash.h"
#include "core/buffers.h"
#include "core/bitmap_ops.h"
#include "core/vector_alloc.h"

namespace rugo {

// Off-critical-path unmapper for the whole-file local mmap cache (H6).
//
// On x86 every local file is mapped whole, once per pipeline, and the pipeline's destructor
// used to `munmap` each one SERIALLY on the query's critical path: ~0.65 ms per file (a mapping
// with ~6k touched pages), i.e. ~70 ms of a ~400 ms Q28 at 100 files, constant across DOP
// (scan teardown, `time_engine_teardown_close_scans`). Unmapping per row group instead only
// moves the same work into the workers (measured neutral-to-worse), so the work is kept and
// taken OFF the query: the destructor hands its mappings here and returns.
//
// One detached native thread per extension; the object is deliberately leaked so the thread can
// never race static destruction at process exit (the OS reclaims the address space then anyway).
// Ownership: a submitted mapping belongs to the reaper. The caller has already waited for its
// workers (`wait_shutdown()`), so no slice into it is held — the same guarantee the inline
// `munmap` relied on. NOTE: `munmap` takes the process-wide mmap lock for write, so a reaper
// unmapping while the next query faults pages can stall that query; it yields between files.
class MappingReaper {
public:
    struct Mapping { void* base; size_t len; };

    static MappingReaper& instance() {
        static MappingReaper* r = new MappingReaper();
        return *r;
    }

    void submit(std::vector<Mapping>&& maps) {
        if (maps.empty()) return;
        {
            std::lock_guard<std::mutex> lk(mu_);
            if (!started_) {
                started_ = true;
                std::thread([this] { run(); }).detach();
            }
            for (const Mapping& m : maps) queue_.push_back(m);
        }
        cv_.notify_one();
    }

private:
    MappingReaper() = default;

    void run() {
        std::vector<Mapping> batch;
        for (;;) {
            {
                std::unique_lock<std::mutex> lk(mu_);
                cv_.wait(lk, [this] { return !queue_.empty(); });
                batch.swap(queue_);
            }
            for (const Mapping& m : batch) {
                munmap(m.base, m.len);
                std::this_thread::yield();
            }
            batch.clear();
        }
    }

    std::mutex mu_;
    std::condition_variable cv_;
    std::vector<Mapping> queue_;
    bool started_ = false;
};

// ── Spin-then-block acquisition ──────────────────────────────────────────────
// For a mutex whose critical sections are a few hundred nanoseconds but which
// many threads take per row group (ParquetIOPipeline::queue_mutex_). A thread
// that BLOCKS on a contended std::mutex sleeps in the kernel and is woken and
// rescheduled only after ~20 µs. MEASURED 2026-10-25 (Mac M5 Pro, 16 workers,
// ClickBench Q01): the queue lock was HELD 1.2 ms per query (~0.3 µs per hold)
// while its acquirers WAITED ~90 thread-ms — the lock was mostly free, the cost
// was the sleep. Spinning on try_lock first takes it as soon as the holder lets
// go. Bounded by TIME, not iterations: the spin hint costs ~1 cycle (ARM
// `yield`) to ~140 cycles (x86 `pause`). Only acquisition spins: the returned
// lock is an ordinary unique_lock, so std::condition_variable waits (and their
// relock on wake) are untouched. docs/PARQUET_LOCAL_LAZY_MAPPING.md §7–§8.
// The spin budget per architecture (MEASURED 2026-10-25, docs/PARQUET_LOCAL_LAZY_MAPPING.md §8):
// past it the acquirer blocks exactly as std::mutex::lock would. arm64 (M5 Pro):
// Q01 0.78, knee at 4 µs, 16 µs costs a string GROUP BY 2%. x86-64 (i5-8500,
// glibc): no gain at any budget from 1 to 16 µs — so no spin there.
#if defined(__aarch64__)
inline constexpr std::chrono::nanoseconds kQueueSpinBudget{4000};
#else
inline constexpr std::chrono::nanoseconds kQueueSpinBudget{0};
#endif
inline std::chrono::nanoseconds queue_spin_budget() { return kQueueSpinBudget; }

inline void spin_hint() {
#if defined(__aarch64__)
    asm volatile("yield" ::: "memory");
#elif defined(__x86_64__)
    __builtin_ia32_pause();
#endif
}

inline std::unique_lock<std::mutex> spin_then_lock(std::mutex& m) {
    if (m.try_lock()) return std::unique_lock<std::mutex>(m, std::adopt_lock);
    const std::chrono::nanoseconds budget = queue_spin_budget();
    if (budget.count() > 0) {   // a zero budget is a plain blocking lock
        const auto deadline = std::chrono::steady_clock::now() + budget;
        do {
            for (int i = 0; i < 16; ++i) {
                spin_hint();
                if (m.try_lock()) return std::unique_lock<std::mutex>(m, std::adopt_lock);
            }
        } while (std::chrono::steady_clock::now() < deadline);
    }
    return std::unique_lock<std::mutex>(m);
}


// ── Local file table (process lifetime) ──────────────────────────────────────
// One descriptor and, on first need, one whole-file read-only mapping per LOCAL
// parquet path, shared by every scan in the process. Keyed by path ALONE: files
// are immutable (architect ruling 2026-09-28), so a path names the same bytes for
// the life of the process and nothing is revalidated.
//
// Why process lifetime (MEASURED 2026-10-25, Mac M5 Pro, 16 workers, ClickBench
// Q01 over 100 files): the per-pipeline descriptor and mapping caches this
// replaces opened (and mapped) every file on every query, and took a global
// mutex per chunk; those opens, maps and lock waits were most of the workers'
// non-idle time on short queries. docs/PARQUET_LOCAL_LAZY_MAPPING.md.
//
// The lookup happens at SUBMIT (once per block, on the submitting thread) and the
// work item carries its file's handle, so workers read with no table access.
//
// Bounded: at most RLIMIT_NOFILE/16 (soft limit) entries, process-wide, so
// concurrent queries and the HTTP client's sockets keep headroom. Over the cap,
// entries no work item holds are dropped least-recently-used first; a held handle
// is never closed under its reader (its descriptor and mapping go when the last
// holder releases it). A dropped file is opened again on its next use.
//
// One table per extension (a function-local static does not merge across .so
// boundaries); a pipeline reaches it through the pointer bound when it is
// constructed (ParquetIOPipeline::files_), so this header's code compiled into
// another extension (the consumer's inline-decode path) uses the same table.
class LocalFileTable {
public:
    class File {
    public:
        explicit File(std::string p) : path_(std::move(p)) {}
        File(const File&) = delete;
        File& operator=(const File&) = delete;
        ~File() {
            const int fd = fd_.load(std::memory_order_relaxed);
            if (fd >= 0) close(fd);
            // Off the caller's thread: a whole-file munmap costs ~0.65 ms.
            if (map_state_.load(std::memory_order_relaxed) == kMapped)
                MappingReaper::instance().submit({MappingReaper::Mapping{base_, len_}});
        }

        // The descriptor, opened on first use; -1 when the open fails. A failed
        // open is not remembered: the next caller tries again, and the reader
        // raises "Cannot open file" exactly as a fresh open would.
        int fd() {
            const int fd = fd_.load(std::memory_order_acquire);
            if (fd >= 0) return fd;
            std::lock_guard<std::mutex> lk(mu_);
            return open_locked();
        }

        // The whole file, mapped PROT_READ | MAP_SHARED on first use. False when
        // it cannot be mapped; the reader then preads. A failed open is not
        // remembered (as fd()); a failed fstat/mmap, or an empty file, is — the
        // reader falls back to pread without retrying the map per row group.
        bool mapping(void*& base, size_t& len) {
            int st = map_state_.load(std::memory_order_acquire);
            if (st == kUnknown) {
                std::lock_guard<std::mutex> lk(mu_);
                st = map_state_.load(std::memory_order_relaxed);
                if (st == kUnknown) {
                    const int fd = open_locked();
                    if (fd < 0) return false;
                    st = kFailed;
                    struct stat sb;
                    if (fstat(fd, &sb) == 0 && sb.st_size > 0) {
                        void* b = mmap(nullptr, static_cast<size_t>(sb.st_size),
                                       PROT_READ, MAP_SHARED, fd, 0);
                        if (b != MAP_FAILED) {
                            base_ = b;
                            len_  = static_cast<size_t>(sb.st_size);
                            st = kMapped;
                        }
                    }
                    map_state_.store(st, std::memory_order_release);
                }
            }
            if (st != kMapped) return false;
            base = base_;
            len  = len_;
            return true;
        }

        // Whether `path` is still the file this handle opened (same device, inode, size and
        // modification time). A handle never opened holds nothing stale.
        bool unchanged() {
            std::lock_guard<std::mutex> lk(mu_);
            if (fd_.load(std::memory_order_relaxed) < 0) return true;
            struct stat now;
            return stat(path_.c_str(), &now) == 0 && same_file(now, opened_);
        }

    private:
        static constexpr int kUnknown = 0, kMapped = 1, kFailed = 2;
        static bool same_file(const struct stat& a, const struct stat& b) {
#ifdef __APPLE__
            const auto &ma = a.st_mtimespec, &mb = b.st_mtimespec;
#else
            const auto &ma = a.st_mtim, &mb = b.st_mtim;
#endif
            return a.st_dev == b.st_dev && a.st_ino == b.st_ino && a.st_size == b.st_size &&
                   ma.tv_sec == mb.tv_sec && ma.tv_nsec == mb.tv_nsec;
        }
        int open_locked() {
            int fd = fd_.load(std::memory_order_relaxed);
            if (fd >= 0) return fd;
            fd = open(path_.c_str(), O_RDONLY | O_CLOEXEC);
            if (fd >= 0 && fstat(fd, &opened_) != 0) {
                close(fd);
                return -1;
            }
            if (fd >= 0) fd_.store(fd, std::memory_order_release);
            return fd;
        }

        const std::string path_;
        std::mutex mu_;                      // first open / first map only
        std::atomic<int> fd_{-1};
        std::atomic<int> map_state_{kUnknown};
        void*  base_ = nullptr;              // published by map_state_ (release)
        size_t len_  = 0;
        struct stat opened_ {};              // the file as opened (under mu_)
    };

    static LocalFileTable& instance() {
        // Leaked, like MappingReaper: no static destruction racing a scan at exit.
        static LocalFileTable* t = new LocalFileTable();
        return *t;
    }

    // The handle for `path`, created unopened on a miss. A cached handle whose file was since
    // replaced or rewritten is dropped for a fresh one (one stat): its mapping would read the old
    // inode, or fault past a rewritten file's new end. Scans still holding it keep it alive.
    // A file rewritten WHILE a scan reads it can still fault: no mapped reader survives that.
    std::shared_ptr<File> get(const std::string& path) {
        std::lock_guard<std::mutex> lk(mu_);
        auto it = files_.find(path);
        if (it != files_.end()) {
            if (it->second.file->unchanged()) {
                it->second.last_use = ++tick_;
                return it->second.file;
            }
            files_.erase(it);
        }
        if (files_.size() >= cap_) evict_locked();
        auto f = std::make_shared<File>(path);
        files_.emplace(path, Entry{f, ++tick_});
        return f;
    }

private:
    struct Entry {
        std::shared_ptr<File> file;
        uint64_t last_use = 0;
    };

    LocalFileTable() {
        struct rlimit rl;
        if (getrlimit(RLIMIT_NOFILE, &rl) != 0)
            throw std::runtime_error("getrlimit(RLIMIT_NOFILE) failed");
        const rlim_t soft = rl.rlim_cur == RLIM_INFINITY ? static_cast<rlim_t>(1) << 20 : rl.rlim_cur;
        cap_ = std::max<size_t>(1, static_cast<size_t>(soft / 16));
    }

    // Drop least-recently-used entries no work item holds until a slot is free.
    // Under mu_, so no new holder can appear while use_count() is read. Held
    // entries stay: the table may exceed the cap by what is in flight.
    void evict_locked() {
        while (files_.size() >= cap_) {
            auto victim = files_.end();
            for (auto j = files_.begin(); j != files_.end(); ++j)
                if (j->second.file.use_count() == 1 &&
                    (victim == files_.end() || j->second.last_use < victim->second.last_use))
                    victim = j;
            if (victim == files_.end()) return;
            files_.erase(victim);
        }
    }

    std::mutex mu_;
    std::unordered_map<std::string, Entry> files_;
    uint64_t tick_ = 0;
    size_t cap_ = 1;
};


// C-ABI sink for handing decoded columns to the opteryx side. Pure C types only
// — rugo must not depend on opteryx/draken; the opteryx adapter fills these in
// (opteryx/compiled/structures/pool_sink_adapter.hpp).
//   reserve(ctx, size, &ptr) -> ref_id : reserve `size` MemoryPool bytes, set
//       *ptr to the writable region; returns ref_id (>=0) or -1 on exhaustion.
//   finalize(ctx, ref_id, actual_len)  : commit the reserved segment.
//   draken_alloc / draken_free         : the Draken allocator (WP-6b direct
//       path). Non-nullable fixed-width columns are serialized as raw Draken
//       buffers the consumer wraps into a Vector with zero copy; abandoned
//       buffers are freed via draken_free in MorselRef's destructor.
struct PoolSink {
    void*   ctx = nullptr;
    int64_t (*reserve)(void* ctx, int64_t size, void** out_ptr) = nullptr;
    void    (*finalize)(void* ctx, int64_t ref_id, int64_t actual_len) = nullptr;
    void*   (*draken_alloc)(size_t n) = nullptr;
    void    (*draken_free)(void* p) = nullptr;
    // True when draken_free releases draken_malloc'd memory — the allocator a
    // DecodedColumn's AppendBuffers use. Only then may a decoded buffer become a
    // direct column's data without a copy (AppendBuffer::release). Set by the
    // sink's owner, never inferred from the function pointers.
    bool    adopts_decoded_buffers = false;
};

// rugo-local discriminant for a column's handoff form. Kept as a plain int in
// ColumnOut so the .pxd sees a stable layout.
//   0           : pool path — IPC blob in MemoryPool at ref_id (WP-6a).
//   1..5        : direct path — `data` (+ optional `validity`) is a Draken-owned
//                 POSITIONAL buffer of `length` rows the consumer wraps via
//                 draken_vector_own_raw (zero copy). The worker has already done
//                 any compact→positional scatter (WP-6b-2).
enum DirectKind {
    DK_POOL = 0, DK_INT64 = 1, DK_FLOAT32 = 2, DK_FLOAT64 = 3,
    DK_BOOL = 4, DK_DECIMAL128 = 5,
    // Stage 4b — variable-width direct path. `data` is a draken_alloc'd
    // DrakenStringSlot array; `arena` holds the long-string bytes. DK_VARCHAR is
    // one slot per row (plain). DK_VARCHAR_DICT carries `data_length` unique-value
    // slots + a `codes` selection of `length` (build_direct_string_dict).
    DK_VARCHAR = 6, DK_VARCHAR_DICT = 7,
    // Numeric "compressed" (§11 Dict-shaped) direct path. `data` is a
    // draken_alloc'd int64_t[data_length] dictionary of unique values; `codes`
    // is a uint32_t[length] per-row selection. int32 dictionaries widen to
    // int64. The consumer wraps via draken_vector_own_dict_i64 (zero copy).
    DK_INT64_DICT = 8,
    // Float "compressed" (Dict-shaped) direct path — like DK_INT64_DICT but the
    // dictionary holds float64/float32 values (no widening). Consumer wraps via
    // draken_vector_own_dict_f64 / _f32.
    DK_FLOAT64_DICT = 9,
    DK_FLOAT32_DICT = 10,
    // E33 — unsigned integer direct paths. `data` is a draken_alloc'd positional
    // array of the EXACT declared width (1/2/4/8 bytes per row, matching
    // DRAKEN_UINT8/16/32/64) — unlike the signed int32 path, these never widen.
    // Consumer wraps via draken_vector_own_raw with the matching DrakenType tag.
    DK_UINT8 = 11, DK_UINT16 = 12, DK_UINT32 = 13, DK_UINT64 = 14,
    // Unsigned "compressed" (Dict-shaped) direct path, mirroring DK_INT64_DICT:
    // `data` is a draken_alloc'd dictionary of `data_length` unique values at the
    // exact declared element width (1/2/4/8 bytes); `codes` is the uint32_t[length]
    // per-row selection. Consumer wraps via the generic type-parameterised
    // draken_vector_own_dict with the matching DrakenType tag.
    DK_UINT8_DICT = 15, DK_UINT16_DICT = 16, DK_UINT32_DICT = 17, DK_UINT64_DICT = 18,
    // Signed narrow integer direct paths — the signed mirror of DK_UINT8/16/32.
    // `data` is a positional array at the EXACT declared width (1/2/4 bytes,
    // matching DRAKEN_INT8/16/32); these never widen. A parquet int8/int16 is
    // physically int32 with an INTEGER(8|16, signed) annotation, and a BARE
    // physical int32 IS a 32-bit signed column — so an un-annotated int32 lands
    // on DK_INT32, not DK_INT64. Only physical int64 yields DK_INT64.
    DK_INT8 = 19, DK_INT16 = 20, DK_INT32 = 21,
    // Signed narrow "compressed" (Dict-shaped) direct path, mirroring
    // DK_UINT*_DICT: dictionary at the exact declared width + uint32_t codes.
    DK_INT8_DICT = 22, DK_INT16_DICT = 23, DK_INT32_DICT = 24,
    // DECIMAL128 "compressed" (Dict-shaped) direct path: `data` is a draken_alloc'd
    // __int128[data_length] dictionary of unscaled values, `codes` the uint32_t[length]
    // per-row selection, dec_* the descriptor (as DK_DECIMAL128). A dictionary-encoded
    // FLBA/BYTE_ARRAY decimal wider than 8 bytes - pyarrow's DEFAULT encoding for
    // precision > 18 - used to fall to DK_POOL, which the native Source cannot consume
    // ("unsupported column encoding") and which the pool serializer read from the
    // EMPTY int128_values.
    DK_DECIMAL128_DICT = 25,
    // UUID (FLBA(16) + UUID logical type): the same 16-byte buffers as DECIMAL128
    // (int128_values / dict_int128_values hold the RAW bytes), typed DRAKEN_UUID
    // with no descriptor. Built by build_direct_fixed / build_direct_int128_dict.
    DK_UUID = 26, DK_UUID_DICT = 27,
    // INTERVAL (FLBA(12) + INTERVAL converted type): the same 16-byte buffers, which
    // the decoder already filled with the DRAKEN_INTERVAL slot [int64 months][int64 us].
    DK_INTERVAL = 28, DK_INTERVAL_DICT = 29,
    // An ARRAY already decoded (Vortex lists): `nested` holds a rugo::avro::AvroColumn of kind
    // Array, the carrier the Avro and ORC readers produce. Parquet's arrays go through DK_POOL.
    DK_ARRAY = 30
};

struct ColumnOut {
    int      direct_kind = DK_POOL;  // DirectKind
    void*    data = nullptr;         // direct: draken_alloc'd positional values / string slots
    uint8_t* validity = nullptr;     // direct: draken_alloc'd null bitmap, or NULL
    uint32_t length = 0;             // direct: logical row count
    int64_t  ref_id = -1;            // pool path: MemoryPool ref
    uint8_t  dec_precision = 0;      // DK_DECIMAL128: descriptor
    uint8_t  dec_scale = 0;
    // DK_VARCHAR* string buffers (draken_alloc'd). OWNERSHIP: the consumer hands
    // these to draken_vector_own_string, which COPIES + frees them; so the
    // consumer must `morsel_take_string` (null them) to stop this destructor from
    // double-freeing. Any not taken (decode error / abandonment) are freed here.
    void*    arena = nullptr;        // long-string byte arena
    size_t   arena_len = 0;          // valid bytes in arena
    // 1 = long-form payload bytes were deliberately never materialized (the
    // planner proved every read of this column is length-answerable). Explicit
    // state — never inferred from arena/arena_len. See draken/core/buffers.h.
    bool     payloads_elided = false;
    void*    codes = nullptr;        // DK_VARCHAR_DICT: uint32 code per row
    uint32_t data_length = 0;        // DK_VARCHAR_DICT: number of unique-value slots
    bool     dict_sorted = false;    // dict shapes: `data` is ascending (is_sorted)
    // Row-group-level clustering hint (rugo parquet sorting_columns, trusted
    // only from a rugo-written file — see metadata.cpp's created_by gate), NOT
    // the dictionary-value-array concept above. Applies to any direct_kind, not
    // just dict shapes. Copied verbatim from ColumnStats.is_sorted/sort_descending
    // where this ColumnOut is built (col_stats already in scope there).
    bool     row_sorted = false;
    bool     row_sorted_descending = false;
    // Draken logical descriptor KIND recovered from the file's key-value
    // metadata (metadata.cpp's ApplyDrakenLogicalKV): the side channel for
    // kinds parquet has no logical type to express, today only IPV4 (5).
    // 0 = the file says nothing, which means "don't know", never "no
    // descriptor". Carried, not applied — the consumer decides whether to
    // attach it (see the IPV4 gates on the two opteryx scan paths).
    int      draken_logical_kind = 0;
    // Unit of a parquet TIME column, from THIS file's footer logical type
    // ("time[ms]" / "time[us]" / "time[ns]"): 1=ms 2=us 3=ns, the same coding the
    // temporal retag uses for TIMESTAMP units. 0 = not a TIME column. The unit is
    // per FILE (a relation can mix ms and ns files), so it cannot come from the plan;
    // the scan needs it to scale the stored integers to the declared microseconds.
    uint8_t  time_unit = 0;
    // E37 carried key-hash: per-data-element hash seed (str_hash_seed) computed
    // during slot build, one uint64 per slot (plain: length; dict: data_length).
    // draken_vector_own_string* COPIES it, so unlike the buffers above this is NOT
    // "taken" — the MorselRef dtor always frees it. nullptr for non-string columns.
    void*    keyhash = nullptr;
    // DK_ARRAY: the decoded array (a rugo::avro::AvroColumn), freed with the ColumnOut
    // unless the consumer takes its buffers.
    std::shared_ptr<void> nested;
};

// Owns the direct-path Draken buffers (data + validity) it carries: any not
// "taken" by the consumer (via morsel_take_direct) are draken_free'd on
// destruction — covering decode-error, LIMIT early-exit, and shutdown-drain
// paths. Move-only; std::vector move leaves the source's columns empty so a
// moved-from MorselRef frees nothing.
struct MorselRef {
    std::string path;
    int unit_idx = -1;   // the unit of work: a row group for Parquet, a row range for Vortex
    std::vector<std::string> column_names;
    std::vector<ColumnOut> columns;
    void (*free_fn)(void* p) = nullptr;   // = PoolSink.draken_free
    int64_t bytes_fetched = 0;
    uint64_t read_ns = 0;
    uint64_t decode_ns = 0;
    std::string error;
    bool success = false;
    // The failure was FETCHING the bytes (the store refused or dropped the
    // request), not decoding them. Lets the consumer report a storage read
    // error rather than an internal fault. Meaningful only when !success.
    bool read_failed = false;
    // Phase 2: this row group yields zero rows (a pushed-conjunct equality
    // column's dictionary lacked every needle). The consumer skips it entirely.
    bool empty_filtered = false;
    int64_t empty_rows = 0;   // pre-filter row count, for telemetry
    // Q24 latmat: bit-packed per-row survivor mask computed on the worker by a
    // pushed pass-1 predicate (opteryx callback). Empty = no predicate pushed / not
    // applicable → the consumer evaluates on the main thread (fallback). std::vector,
    // freed automatically — NOT a draken buffer, so NOT touched by free_fn below.
    std::vector<uint8_t> survivor_mask;
    // Runtime key admission (set_key_admissions): bit-packed, one bit per row this
    // result EMITS (after the predicate, if any), 1 = the row's join key may match.
    // Empty = no key filter applied (or every row kept). The consumer filters the
    // assembled morsel by it before any operator sees a row. std::vector, freed
    // automatically — NOT a draken buffer, so NOT touched by free_fn.
    std::vector<uint8_t> key_mask;
    uint32_t key_mask_rows = 0;   // the rows key_mask covers (bits beyond are padding)
    // Range settlement (ParquetIOPipeline::set_range_settle): the worker applied the
    // whole predicate itself — rows proven ALL-PASS without evaluating, the rest
    // evaluated — so every non-predicate column already holds exactly the
    // `settled_rows` survivors and the predicate columns are EMPTY (never decoded,
    // or released). survivor_mask is empty. The consumer must not build them.
    bool settled = false;
    int64_t settled_rows = 0;
    // Memory admission (the process IO budget, draken_io_*): the decoded-bytes
    // estimate this result holds on the pipeline's ledger, released by the
    // consumer's pop (try_get_result / wait_and_get_result). 0 = budget off.
    int64_t charged_bytes = 0;
    // Row identity (ParquetIOPipeline::set_report_kept_rows): one byte per row of the
    // row group, 1 = the row is in this result's non-predicate columns (row mask, page
    // pruning and the worker prefilter's survivors combined). Empty = every row. Filled
    // only when the pipeline was asked; a scan addressing rows numbers them from it.
    std::vector<uint8_t> kept_rows;

    MorselRef() = default;
    MorselRef(const MorselRef&) = delete;
    MorselRef& operator=(const MorselRef&) = delete;
    MorselRef(MorselRef&&) = default;
    MorselRef& operator=(MorselRef&&) = default;
    ~MorselRef() {
        if (free_fn) {
            for (auto& c : columns) {
                if (c.data) free_fn(c.data);
                if (c.validity) free_fn(c.validity);
                if (c.arena) free_fn(c.arena);
                if (c.codes) free_fn(c.codes);
                if (c.keyhash) free_fn(c.keyhash);   // E37: always ours (own_string COPIES)
            }
        }
    }
};

// Q24 latmat pass-1 predicate pushed from opteryx. `fn` is an opaque C-ABI callback
// (opteryx_pass1_predicate_eval): int fn(void* ctx, DrakenVector** cols, int ncols,
// uint32_t num_rows, uint8_t* out_mask). rugo stays opteryx-free — only draken's
// DrakenVector and this fn-ptr cross the boundary. `cols` are the predicate's columns
// by name, in the order the worker passes them (== ctx's resolved col_idx order).
typedef int (*Pass1PredFn)(void*, DrakenVector**, int, uint32_t, uint8_t*);
struct Pass1Pred {
    Pass1PredFn fn = nullptr;
    void*       ctx = nullptr;
    std::vector<std::string> cols;   // predicate column names, in pass-order
};

// Runtime key admission (opteryx docs/VELOX_BORROW_PLAN.md item 1): a join's
// build-side key filter, tested over a decoded probe-key column on the decode
// worker. `fn` is an opaque C-ABI callback (opteryx_key_admission_eval):
// int fn(void* ctx, DrakenVector* col, uint32_t n, const uint8_t* in_bits,
// uint8_t* out_bits) — bit i set when row i may match; `in_bits` (nullable) marks the
// rows still alive, the only ones tested; non-zero = declined, and every row is kept.
// The filter is a
// SUPERSET of the join's matches, so declining is always safe. rugo stays
// opteryx-free — only draken's DrakenVector and this fn-ptr cross the boundary.
typedef int (*KeyAdmitFn)(void*, DrakenVector*, uint32_t, const uint8_t*, uint8_t*);
struct KeyAdmission {
    KeyAdmitFn  fn = nullptr;
    void*       ctx = nullptr;
    std::string col;   // the key column's in-file name
};

// The DrakenType a fixed-width direct kind's buffers hold — the SAME mapping the
// consumer applies (NativeScanColumnBuilder::draken_type_for). Dense and dict-shaped
// variants of a kind share a tag: the shape is in the buffers, not in the type.
// Returns 0 (not a valid DrakenType) for anything this view does not build:
//   DK_POOL       — a serialized IPC blob, not a viewable buffer at all;
//   DK_DECIMAL128 — its precision/scale live in a logical descriptor the consumer
//                   attaches OUTSIDE the DrakenVector (VectorOwner::logical_type),
//                   so a bare view would be a decimal with no scale — a different
//                   answer, not a cheaper one.
static inline DrakenType pass1_natural_type(int dk) {
    switch (dk) {
        case DK_INT8:    case DK_INT8_DICT:    return DRAKEN_INT8;
        case DK_INT16:   case DK_INT16_DICT:   return DRAKEN_INT16;
        case DK_INT32:   case DK_INT32_DICT:   return DRAKEN_INT32;
        case DK_INT64:   case DK_INT64_DICT:   return DRAKEN_INT64;
        case DK_UINT8:   case DK_UINT8_DICT:   return DRAKEN_UINT8;
        case DK_UINT16:  case DK_UINT16_DICT:  return DRAKEN_UINT16;
        case DK_UINT32:  case DK_UINT32_DICT:  return DRAKEN_UINT32;
        case DK_UINT64:  case DK_UINT64_DICT:  return DRAKEN_UINT64;
        case DK_FLOAT32: case DK_FLOAT32_DICT: return DRAKEN_FLOAT32;
        case DK_FLOAT64: case DK_FLOAT64_DICT: return DRAKEN_FLOAT64;
        case DK_BOOL:                          return DRAKEN_BOOL;
        default:                               return static_cast<DrakenType>(0);
    }
}

// Is `dk` one of the §11 Dict-shaped direct kinds (dictionary values in `data`,
// per-row uint32 codes in `codes`)? String dicts are handled separately — their
// `data` is a slot array that has to be fronted by a DrakenStringArena header.
static inline bool pass1_is_numeric_dict(int dk) {
    switch (dk) {
        case DK_INT8_DICT:  case DK_INT16_DICT:  case DK_INT32_DICT: case DK_INT64_DICT:
        case DK_UINT8_DICT: case DK_UINT16_DICT: case DK_UINT32_DICT: case DK_UINT64_DICT:
        case DK_FLOAT32_DICT: case DK_FLOAT64_DICT:
            return true;
        default:
            return false;
    }
}

// Build a NON-owning DrakenVector view over a decoded ColumnOut so the pushed
// predicate can read it without a copy. Returns false for column shapes not yet
// supported worker-side (caller then leaves survivor_mask empty → serial fallback).
// `sa` backs a string column's arena header and must outlive `v`'s use.
//
// CLAUDE.md §11: the view is built with draken's own constructors so `data[sel[i]]`
// holds for every shape and the vector is field-for-field what the consumer would
// have built from the same buffers — the worker-side mask and the serial fallback
// are the same computation over the same vector, not two implementations of it.
// The buffers stay owned by the ColumnOut (nothing here allocates or frees; the
// codes handed to draken_vector_from_dict are borrowed, NOT transferred).
//
// The TAG is the one thing a view cannot derive: a column the plan retags (DATE /
// TIMESTAMP / TIME-unit / DECIMAL) or declares NVARCHAR / VARBINARY reaches the
// consumer as a different type than its physical buffers say. rugo cannot know
// that — it is opteryx plan state — so the opteryx side does not push the
// predicate at all unless every predicate column lands on its natural tag
// (pass1_worker_predicate_admissible, connectors/parquet_io/pass1_predicate_gate.py).
static inline bool pass1_build_dv_view(ColumnOut& co, uint32_t nrows,
                                       DrakenStringArena& sa, DrakenVector& v) {
    const int dk = co.direct_kind;
    if (dk == DK_VARCHAR || dk == DK_VARCHAR_DICT) {
        // DK_VARCHAR: one slot per row (plain). DK_VARCHAR_DICT: `data_length`
        // unique-value slots + a per-row uint32 code selection. Both put long
        // values in `arena` at offsets relative to its base, so the header below
        // fronts them identically — only the slot COUNT and the selection differ.
        const bool is_dict = (dk == DK_VARCHAR_DICT);
        if (is_dict && (co.codes == nullptr || co.data_length == 0)) return false;
        const uint32_t nslots = is_dict ? co.data_length : nrows;
        sa.slots       = static_cast<DrakenStringSlot*>(co.data);
        sa.arena       = static_cast<uint8_t*>(co.arena);
        sa.length      = nslots;
        sa.arena_used  = co.arena_len;
        sa.arena_cap   = co.arena_len;
        // Validity is per LOGICAL ROW and travels on the vector; the arena header's
        // own bitmap is indexed by SLOT, which for a dict is a different space
        // entirely. The consumer leaves it null (consolidate_string_block) — so
        // does this, for both shapes.
        sa.null_bitmap = nullptr;
        sa.owns_buffers = 0;
        // Carry the decoder's state: if the payloads were never materialized the
        // predicate reads lengths only, and anything that would move bytes (the
        // gather that compacts survivors) must see it too.
        sa.payloads_elided = co.payloads_elided ? 1u : 0u;
        sa.type        = DRAKEN_VARCHAR;
        v = is_dict
            ? draken_vector_from_dict(&sa, nslots, static_cast<const uint32_t*>(co.codes),
                                      nrows, DRAKEN_VARCHAR, co.validity)
            : draken_vector_from_dense(&sa, nrows, DRAKEN_VARCHAR, co.validity);
        if (is_dict && co.dict_sorted && draken_is_dict(&v))
            v.flags |= DRAKEN_DICT_KEYS_SORTED;
        return true;
    }
    const DrakenType t = pass1_natural_type(dk);
    if (t == static_cast<DrakenType>(0)) return false;   // unsupported kind → fallback
    if (co.data == nullptr) return false;
    if (pass1_is_numeric_dict(dk)) {
        if (co.codes == nullptr || co.data_length == 0) return false;
        v = draken_vector_from_dict(co.data, co.data_length,
                                    static_cast<const uint32_t*>(co.codes), nrows, t,
                                    co.validity);
        if (co.dict_sorted && draken_is_dict(&v))
            v.flags |= DRAKEN_DICT_KEYS_SORTED;
        return true;
    }
    // Dense: a positional array at the kind's exact width (DK_BOOL is the bit-packed
    // member of this set — same construction, draken reads the bit through the same
    // data[sel[i]] contract).
    v = draken_vector_from_dense(co.data, nrows, t, co.validity);
    return true;
}

#if defined(__BYTE_ORDER__) && __BYTE_ORDER__ != __ORDER_LITTLE_ENDIAN__
#error "survivor_bits_to_bytes stores 8 row bytes per mask byte little-endian"
#endif

// Set bits among the first n of a bit-packed survivor mask. Bits past n in the
// last byte are not counted — the predicate callback owns that byte.
static inline uint32_t survivor_bits_count(const uint8_t* sm, uint32_t n) {
    const size_t full = n >> 3;
    uint32_t c = static_cast<uint32_t>(simd_popcount(sm, full));
    const uint32_t tail = n & 7u;
    if (tail) c += static_cast<uint32_t>(__builtin_popcount(sm[full] & ((1u << tail) - 1u)));
    return c;
}

// Number of set bytes in a 0/1 byte mask: eight bytes a popcount, no
// data-dependent branch (a byte-at-a-time sum over a 65k-row mask per row
// group was 4% of ClickBench Q01's CPU, profile 2026-10-24).
static inline size_t count_set_bytes(const uint8_t* m, size_t n) {
    size_t c = 0, i = 0;
    for (; i + 8 <= n; i += 8) {
        uint64_t w;
        std::memcpy(&w, m + i, 8);
        c += static_cast<size_t>(__builtin_popcountll(w));
    }
    for (; i < n; ++i) c += m[i];
    return c;
}

// Unpack the first n bits of a survivor mask to one 0/1 byte per row. Each mask
// byte becomes 8 row bytes in one multiply: broadcast, isolate bit j in byte j,
// then normalise each byte's nonzero to 1 (+0x7F carries into bit 7, never out).
static inline void survivor_bits_to_bytes(const uint8_t* sm, uint32_t n, uint8_t* out) {
    const size_t full = n >> 3;
    for (size_t b = 0; b < full; ++b) {
        uint64_t w = (static_cast<uint64_t>(sm[b]) * 0x0101010101010101ULL) & 0x8040201008040201ULL;
        w = ((w + 0x7F7F7F7F7F7F7F7FULL) >> 7) & 0x0101010101010101ULL;
        std::memcpy(out + (b << 3), &w, 8);
    }
    for (uint32_t r = static_cast<uint32_t>(full << 3); r < n; ++r)
        out[r] = (sm[r >> 3] >> (r & 7)) & 1u;
}

// Run the pushed pass-1 predicate over a fully-decoded row group, filling
// result.survivor_mask (bit-packed, nbytes). Leaves it empty (→ serial fallback) if
// any predicate column is absent or an unsupported shape. Pure C++/no GIL — safe on
// the decode worker thread.
static inline void pass1_run_predicate(MorselRef& result, const Pass1Pred& pred) {
    if (!pred.fn || !result.success || result.columns.empty()) return;
    const int ncols = static_cast<int>(pred.cols.size());
    if (ncols == 0 || ncols > 64) return;
    // Row count from the first predicate column: under the scan prefilter only
    // the predicate columns are decoded when this runs.
    uint32_t nrows = 0;
    {
        int c0 = -1;
        for (size_t j = 0; j < result.column_names.size(); ++j)
            if (result.column_names[j] == pred.cols[0]) { c0 = static_cast<int>(j); break; }
        if (c0 < 0 || static_cast<size_t>(c0) >= result.columns.size()) return;
        nrows = result.columns[c0].length;
    }
    if (nrows == 0) return;
    DrakenStringArena arenas[64];
    DrakenVector      dvs[64];
    DrakenVector*     dvp[64];
    for (int i = 0; i < ncols; ++i) {
        int ci = -1;
        for (size_t j = 0; j < result.column_names.size(); ++j)
            if (result.column_names[j] == pred.cols[i]) { ci = static_cast<int>(j); break; }
        if (ci < 0) return;                                   // column missing → fallback
        if (result.columns[ci].length != nrows) return;       // width mismatch → fallback
        if (!pass1_build_dv_view(result.columns[ci], nrows, arenas[i], dvs[i]))
            return;                                            // unsupported shape → fallback
        dvp[i] = &dvs[i];
    }
    const size_t nbytes = (static_cast<size_t>(nrows) + 7) >> 3;
    result.survivor_mask.assign(nbytes, 0);
    const int rc = pred.fn(pred.ctx, dvp, ncols, nrows, result.survivor_mask.data());
    if (rc != 0) {
        result.survivor_mask.clear();
        // rc 4 is a KERNEL error — the program ran and the kernel failed. rc 96 is a
        // kernel DATA error, and it deliberately does NOT join it: its message is the
        // user-facing text naming the offending value, which the mask callback has no
        // way to carry back (only `result.error`, a fixed string, reaches the caller).
        // Declining hands the identical program to the consumer's serial path, which
        // fails with that message intact — strictly more informative than the fixed
        // text this arm could set. Every other non-zero rc means the c-native VM does
        // not APPLY to these operands (compare
        // not-available for the pair of types, a NULL operand, a string result, an
        // arena it could not take). That is a capability statement, not a fault, and
        // the consumer's serial path is strictly more capable — the trampoline drops
        // to the GIL Morsel VM for exactly these rcs. So decline (empty mask) and let
        // the consumer answer, which is the SAME rule the main thread already applies
        // in predicate_filter_and_mask_c_native: raise on 4, otherwise fall back.
        // Nothing is hidden — a consumer that is no more capable re-runs the identical
        // program and fails loud there.
        if (rc == 4) {
            result.success = false;
            result.error = "pass-1 predicate eval failed (rc=4, kernel error)";
        } else if (rc == 95) {
            // A predicate column decoded as a type the plan's can be neither re-tagged
            // to nor widened to: evaluating it would read the wrong bytes. A fault,
            // not a capability statement — the serial path would meet the same file.
            result.success = false;
            result.error = "pass-1 predicate eval failed (rc=95, a predicate column "
                           "decoded as a type the plan cannot read it as)";
        }
    }
}

// Take ownership of column i's direct buffers: returns `data` and (via out param)
// `validity`, nulling both slots so MorselRef's destructor won't free them (the
// consumer's Vector now owns them). Returns nullptr for a pool-path column.
static inline void* morsel_take_direct(MorselRef& m, size_t i, uint8_t** out_validity) {
    void* p = m.columns[i].data;
    *out_validity = m.columns[i].validity;
    m.columns[i].data = nullptr;
    m.columns[i].validity = nullptr;
    return p;
}

// Take ownership of column i's variable-width string buffers (arena + dict codes),
// nulling the slots so the destructor won't free them — REQUIRED for DK_VARCHAR*
// columns because draken_vector_own_string frees the arena it is handed. Pairs
// with morsel_take_direct (which takes the slots `data` + validity).
static inline void morsel_take_string(MorselRef& m, size_t i,
                                      void** out_arena, void** out_codes) {
    *out_arena = m.columns[i].arena;
    *out_codes = m.columns[i].codes;
    m.columns[i].arena = nullptr;
    m.columns[i].codes = nullptr;
}

}  // namespace rugo
