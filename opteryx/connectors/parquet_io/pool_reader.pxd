# pool_reader.pxd — public Cython interface for pool_reader.pyx
#
# Cython rule: when a .pxd exists for a .pyx, ALL cdef class C attributes
# MUST be declared here; the .pyx body can only add method implementations.
#
# parquet_read.pyx cimports:
#   CppIOPipeline            (to hold a typed reference + call submit_work_native)
#   _read_footer_payload     (cdef function → sequential footer fetch)
#   (row-group pruning is internal to pool_reader.pyx: _prune_row_groups)

from libc.stdint cimport uint8_t, int32_t, int64_t, uint32_t, uint64_t
from libc.stddef cimport size_t
from libcpp.string cimport string
from libcpp.vector cimport vector
from libcpp.pair cimport pair
from libcpp.memory cimport shared_ptr
from libcpp.unordered_map cimport unordered_map

from opteryx.compiled.structures.memory_pool cimport MemoryPool, CppMemoryPool
from opteryx.compiled.structures.footer_cache cimport ParquetFooterBytesCache, ParquetFooterMap, ParquetFooterRef
from opteryx.compiled.thread_pool cimport CppThreadPool, PriorityPool
from rugo.parquet_reader cimport ColumnStats, RowGroupStats, FileStats


cdef extern from "../declared_shape.hpp" namespace "rugo":
    # One node of the shape a TABLE declares for a nested column (pre-order; see NestedField.flatten()).
    cdef cppclass DeclaredNode:
        int kind
        int64_t field_id
        string name
        int n_children


# One scan's decode counters (rugo/src/parquet/telemetry.hpp, RUGO_DECODE_STATS). Returned
# as a dict by Cython's struct conversion, so the field list here IS the reported key set.
cdef extern from "telemetry.hpp" namespace "rugo_tel":
    cdef struct DecodeStats:
        long long decompress_ns
        long long dict_parse_ns
        long long prescan_ns
        long long page_parallel_ns
        long long rle_ns
        long long val_expand_ns
        long long mask_filter_ns
        long long validity_bmp_ns
        long long ba_stub_chunks
        long long ps_pages
        long long ps_pages_discarded
        long long ps_pages_fallthrough
        long long ps_rows_in
        long long ps_rows_out
        long long ps_dict_entries
        long long ps_dict_entries_pass
        long long ps_runs_filled
        long long ps_codes_unpacked
        long long ps_pages_whole

cdef extern from "io_pipeline.hpp" namespace "rugo":
    cdef cppclass ColumnOut:
        int direct_kind      # 0=pool 1=int64 2=float32 3=float64 4=bool 5=decimal128 6=varchar
        void* data           # direct: draken_alloc'd positional values / string slots
        uint8_t* validity    # direct: draken_alloc'd null bitmap, or NULL
        uint32_t length      # direct: logical row count
        int64_t ref_id       # pool path: MemoryPool ref
        uint8_t dec_precision # DK_DECIMAL128 descriptor
        uint8_t dec_scale
        void* arena          # DK_VARCHAR*: long-string byte arena
        size_t arena_len     # DK_VARCHAR*: valid arena bytes
        void* codes          # DK_VARCHAR_DICT: uint32 code per row
        uint32_t data_length # DK_VARCHAR_DICT: unique-value slot count
        bint dict_sorted     # dict shapes: `data` is ascending (is_sorted)
        bint row_sorted      # clustering hint: row order sorted (any shape), trust-gated
        bint row_sorted_descending
        int draken_logical_kind  # draken LogicalKind from the file's KV metadata; 0 = absent
        void* keyhash        # E37: per-data-element hash seed (uint64), or NULL
        bint payloads_elided # 1 = long-form payload bytes never materialized

    cdef cppclass MorselRef:
        string path
        int unit_idx
        vector[string] column_names
        vector[ColumnOut] columns
        int64_t bytes_fetched
        uint64_t read_ns
        uint64_t decode_ns
        string error
        bint success
        bint empty_filtered
        int64_t empty_rows
        vector[uint8_t] survivor_mask

    # Take ownership of column i's direct buffers (data returned, validity via
    # out param); nulls both slots so MorselRef's destructor won't free them.
    void* morsel_take_direct(MorselRef& m, size_t i, uint8_t** out_validity) nogil
    # Take ownership of column i's DK_VARCHAR* arena + dict codes (nulls both so
    # the destructor won't double-free what draken_vector_own_string frees).
    void morsel_take_string(MorselRef& m, size_t i, void** out_arena, void** out_codes) nogil

    cdef cppclass ParquetIOPipeline:
        ParquetIOPipeline(int decode_workers, size_t queue_capacity) except +
        # Gap #3 Phase 2b: shares an externally-owned priority pool (the query's
        # exec CppThreadPool) instead of self-constructing one — see the injecting
        # constructor in io_pipeline.hpp for the ownership/lifetime contract.
        ParquetIOPipeline(shared_ptr[PriorityPool] pool, size_t queue_capacity) except +
        # E37: per-projected-column key flag; 1 = build the hash seed for this
        # string column. Set once at plan time; empty → no string hashing.
        void set_hash_key_columns(const vector[uint8_t]& v)
        void set_length_only_columns(const vector[uint8_t]& v)
        void set_variant_leaf_passthrough(bint on)
        void set_chunk_cache_admit(bint v)
        void set_cache_versions(const unordered_map[string, string]& v)
        # Query-scoped HTTP tuning (host-connection cap / retries / bandwidth-
        # derived timeout floor). Set once at plan time, by value — see
        # HttpTuning's comment in http_client.hpp for why this is never stored
        # on the (thread_local, process-lifetime) HttpClient itself.
        void set_coalesce_tuning(double waste_ratio, int64_t max_bytes, int64_t gap_bytes)
        # Fetch-ahead depth (0 = off): dedicated GET-only pool so concurrent
        # fetches are decoupled from the decode thread count. Plan-time, once,
        # before any submit — see set_fetch_ahead in io_pipeline.hpp.
        void set_fetch_ahead(int depth) except +
        void set_http_tuning(long max_host_connections, int max_retries,
                              bint use_multiplexing, bint use_pipewait, bint force_http11,
                              long stall_ms, long ceiling_ms, long connect_ms)
        # Query-scoped Authorization header, the alternative to pre-signing every
        # object — one credential for the caller instead of one IAM signBlob RPC
        # per file. Same set-once-at-plan-time lifecycle as set_http_tuning above.
        void set_auth_header(const string& v)
        # GCS_TRANSPORT=grpc: gs:// ranges over DirectPath with `connections` ALTS
        # connections. Plan-time, once, before any submit.
        void set_gcs_transport_grpc(int connections) except +
        void submit_row_group(
            const string& path, int rg_idx,
            const vector[string]& column_names,
            const vector[ColumnStats]& column_stats,
        ) nogil
        void submit_row_group(
            const string& path, int rg_idx,
            const vector[string]& column_names,
            const vector[ColumnStats]& column_stats,
            const vector[uint8_t]& row_mask,
        ) nogil
        # One FETCH BLOCK: the kept row groups of one block of one file, fetched
        # together (their extents coalesce across row groups), decoded and
        # returned one result per row group. See io_pipeline.hpp.
        void submit_block(
            const string& path, const vector[int]& rg_idx,
            const vector[string]& column_names,
            const vector[vector[ColumnStats]]& column_stats,
            const vector[vector[uint8_t]]& row_masks,
        ) except + nogil
        @staticmethod
        vector[int32_t] infer_fetch_blocks(const FileStats& fs, const vector[string]& column_names) nogil
        void add_int_needles(const string& column, const vector[int64_t]& needles) nogil
        void add_str_pred(const string& column, int kind, const vector[string]& vals, bint ci) except + nogil
        void add_int_range(const string& column, int64_t lo, int64_t hi) nogil
        void add_int_not_needles(const string& column, const vector[int64_t]& needles) nogil
        void set_pass1_predicate(void* fn, void* ctx, const vector[string]& cols) nogil
        void set_prefilter(bint on) nogil
        void set_range_settle(bint on) except + nogil
        void set_string_settle() except + nogil
        uint64_t settled_rows() nogil
        uint64_t prefilter_rows_in() nogil
        uint64_t prefilter_rows_out() nogil
        uint64_t key_filter_rows_in() nogil
        uint64_t key_filter_rows_out() nogil
        void clear_eq_needles() nogil
        bint try_get_result(MorselRef& out) nogil
        bint wait_and_get_result(MorselRef& out) nogil
        void cancel() nogil
        void wait_shutdown() nogil
        int pending_work_count() nogil
        uint64_t cancelled_skips() nogil
        int fetch_ahead_depth() nogil
        int gcs_grpc_connections() nogil
        uint64_t http_stalls() nogil
        uint64_t http_ceiling_timeouts() nogil
        int64_t fetch_in_flight_peak() nogil
        uint64_t request_cap_wait_ns() nogil
        uint64_t fetch_request_ns() nogil
        int64_t fetch_span_ns() nogil
        uint64_t prefetch_discarded_bytes() nogil
        int64_t memory_budget_bytes() nogil
        int64_t memory_held_high_watermark() nogil
        uint64_t admission_blocked_ns() nogil
        uint64_t admission_waits() nogil
        uint64_t page_index_pages_pruned() nogil
        DecodeStats decode_stats() nogil
        uint64_t whole_file_mapped_row_groups() nogil
        uint64_t page_index_bytes_pruned() nogil
        uint64_t page_index_row_groups_pruned() nogil
        uint64_t page_index_rows_all_pass() nogil
        uint64_t page_index_fetches() nogil
        uint64_t cc_get_skipped_chunks() nogil
        uint64_t cc_get_skipped_bytes() nogil
        uint64_t cc_pread_skipped_chunks() nogil
        uint64_t cc_pread_skipped_bytes() nogil
        uint64_t bloom_cache_hits() nogil
        uint64_t bloom_cache_misses() nogil
        int64_t bloom_cache_bytes() nogil
        uint64_t page_index_bytes_fetched() nogil
        uint64_t page_index_gate_declines() nogil
        uint64_t spin_iterations() nogil
        uint64_t enqueue_count() nogil
        size_t queue_high_watermark() nogil
        uint64_t http_request_count() nogil
        uint64_t http_fetch_ops() nogil
        int http_latency_bucket_count() nogil
        uint64_t http_latency_bucket_bound_ms(int i) nogil
        uint64_t http_latency_bucket(int i) nogil
        uint64_t worker_blocked_ns() nogil
        uint64_t ipc_bytes_serialized() nogil
        uint64_t bytes_fetched() nogil
        uint64_t row_groups_decoded() nogil
        uint64_t rows_decoded() nogil
        uint64_t http_retries() nogil


cdef extern from "pool_sink_adapter.hpp" namespace "opteryx":
    # Wire an opteryx::MemoryPool into the pipeline so workers serialize columns
    # straight into pool-reserved memory (no heap buffer, no commit() copy).
    void wire_pool_sink(ParquetIOPipeline* pipe, CppMemoryPool* pool)


cdef class CppIOPipeline:
    cdef ParquetIOPipeline* pipeline
    cdef public MemoryPool pool        # `public` → accessible as Python attribute
    # Legacy commit-copy counter. WP-6a eliminated the consumer-side commit
    # memcpy (workers now serialize straight into pool-reserved memory), so this
    # stays 0 — its being 0 while ipc_bytes_serialized is large is the evidence
    # the copy is gone. Kept for the harness before/after comparison.
    cdef public uint64_t committed_bytes
    cdef submit_work_native(self, str cpp_path, int rg_idx, list column_names, const RowGroupStats* rg)
    cdef submit_work_native_masked(self, str cpp_path, int rg_idx, list column_names, const RowGroupStats* rg, bytes row_mask)
    cdef submit_block_native(self, str cpp_path, const FileStats* fs, list rg_idxs, list column_names, list row_masks)


cdef tuple _read_footer_payload(
    str path,
    int64_t file_size,
    ParquetFooterBytesCache footer_cache,
)



# Remote bloom membership (src/cpp/engine/parquet_bloom_probe.hpp): one bloom
# test planned for one work item; the native scan issues and applies them.
cdef extern from "engine/parquet_bloom_probe.hpp" nogil:
    cdef cppclass ParquetBloomProbe:
        int32_t item
        int64_t offset
        int64_t length
        vector[string] needles


# NativeScanPlan — planning-time output for the fully-native (zero-Python)
# scan-pull path (src/cpp/engine/native_parquet_scan_source.hpp). See the class
# docstring in pool_reader.pyx for the scope boundary (first landing).
cdef class NativeScanPlan:
    cdef ParquetIOPipeline* pipeline_ptr
    cdef ParquetFooterMap* footer_map
    cdef vector[pair[string, int]] work_items
    cdef vector[string] column_names
    # Per-projected-column declared string DrakenType (parallel to column_names):
    # DRAKEN_VARCHAR/NVARCHAR/VARBINARY tag for string columns, 0 for non-string.
    # The native Source borrows &string_types for per-column typing + DK_POOL
    # varchar routing (WP-01).
    cdef vector[int] string_types
    # WP-11: parallel to column_names. `decimal_columns[i]` = 1 marks an int64-backed
    # DECIMAL column (DK_POOL) so the native Source routes it to the decimal decoder;
    # `logical_coerce[i]` packs the DATE/TIMESTAMP/TIME/DECIMAL retag kind + unit /
    # precision-scale (see LC_* packing in native_parquet_scan_source.hpp). 0 = none.
    cdef vector[uint8_t] decimal_columns
    cdef vector[int] logical_coerce
    # R6: parallel to column_names. `array_columns[i]` = 1 marks an ARRAY (parquet
    # LIST) column. Those always land DK_POOL — a column with repetition levels has
    # no direct kind — so this flag is what routes the pool blob to the native
    # TAG_ARRAY decoder rather than the decimal / varchar ones.
    cdef vector[uint8_t] array_columns
    # Parallel to column_names: the shape a catalog table declares for a nested column (an empty
    # entry = none). The native Source renders such a column with the TABLE's member names, matching
    # each file's fields by field id.
    cdef vector[vector[DeclaredNode]] declared_shapes
    # Parallel to column_names. The DECLARED numeric width for a column the
    # relation's schema types wider than some file stores it (0 = no widening).
    # The native Source coerces those files' vectors to it so every file in a
    # relation presents one type — see `widen_types` in
    # native_parquet_scan_source.hpp for why an uncoerced one breaks concat.
    cdef vector[int] widen_types
    # E37: parallel to column_names. 1 = this column is a GROUP BY/JOIN/DISTINCT key
    # downstream, so the native Source carries its hash seed (keyhash_buf). All-zero
    # (the default) → no sidecar built — the pay-for-use gate.
    cdef vector[uint8_t] hash_key_columns
    # Parallel to column_names. 1 = every read of this column is length-answerable
    # (LengthOnlyColumnStrategy proved it), so the decoder records lengths but
    # skips copying long-value payloads. All-zero (the default) → decode unchanged.
    cdef vector[uint8_t] length_only_columns
    cdef int in_flight_limit
    # Byte window beside the row-group window (NativeParquetScanSource::
    # window_bytes): the arena less one row group's estimate on a scan with any
    # remote work item when PARQUET_IO_BYTE_WINDOW is on; 0 = row-group window only.
    cdef int64_t window_bytes
    cdef int n_items
    # WP-02: row groups excluded by pushed-predicate min/max + bloom pruning at
    # plan time. n_items is the SURVIVING (scanned) count; pruned + n_items ==
    # every row group in the projected files. 0 when no predicates are pushed.
    cdef int pruned_items
    # Runtime min/max join filter: row groups the RUN-TIME bound excluded that
    # plan-time pruning had not already dropped — the MARGINAL win, which is the
    # only number worth reporting. -1 means no bound was wired for this scan, so
    # "the filter did not fire here" stays distinguishable from "it fired and
    # pruned nothing". Written once by the Source in make_global, on the driver
    # thread, and read by Python only after the driver has finished.
    cdef int64_t row_groups_pruned_runtime
    # Remote bloom membership: the bloom tests planned for this scan's REMOTE
    # work items (empty = none), and how many units they excluded at run time.
    # -1 = no probe was planned, so "did not fire" stays distinguishable from
    # "fired and excluded nothing". Written by the Source under its lock; read by
    # Python only after the driver has finished.
    cdef vector[ParquetBloomProbe] bloom_probes
    cdef int64_t row_groups_pruned_bloom
    # The bloom bytes those probes read (distinct filters), and the remote files
    # left without probes because theirs would take the scan past
    # REMOTE_BLOOM_ROUND_PERCENT. Written at plan time only.
    cdef int64_t remote_bloom_bytes
    cdef int remote_bloom_files_over_budget
    # Statistics coverage (P3, docs/MANIFEST_SUM_STATISTIC_DESIGN.md §7): the
    # row groups answered from their footer statistics at plan time - dropped
    # from work_items, their partials folded into `coverage_seed` (see
    # stats_coverage.pxd `coverage_seed`: per aggregate when ungrouped, per
    # group when grouped; None when no coverage was requested) for the
    # aggregate to be seeded with.
    # `coverage_disjoint_items` counts the row groups the exact terms proved
    # empty beyond plan-time pruning.
    cdef public object coverage_seed
    cdef public int covered_items
    cdef public int coverage_disjoint_items
    # Which scan node this plan belongs to, so the post-run telemetry fold can
    # attribute the Source's counters. Set by the compiler; None on a plan the
    # compiler did not record (nothing to attribute).
    cdef public object scan_identity
    cdef bint _closed
    # drain() ran: the pipeline is cancelled and quiescent but not yet freed.
    cdef bint _drained
    cdef MemoryPool _pool
    # Wall time spent fetching/parsing footers not already in _PARSED_FOOTER_CACHE
    # (one network round-trip per uncached file, serial). This is genuine IO, not
    # plan compilation — kept separate so callers can report it as its own cost
    # instead of it silently inflating whatever timer wraps this function.
    cdef public uint64_t footer_fetch_ns
    # {original path: fetch path} for every path the plan signed (empty when none
    # were): work items name files by their FETCH path, and a row admission
    # (delete_admission.hpp) must name them the same way.
    cdef public dict fetch_paths

    cpdef void drain(self)
    cpdef void close(self)


# One scan's parsed footers, keyed by ORIGINAL path, held by reference from the
# footer gate to `open_native_scan_plan` so neither depends on the evicting
# `_PARSED_FOOTER_CACHE` to hand footers on.
cdef class ScanFooters:
    cdef ParquetFooterMap footers
    cdef uint64_t epoch


cpdef NativeScanPlan open_native_scan_plan(
    paths,
    column_names,
    int decode_workers=*,
    predicates=*,
    file_sizes=*,
    string_types=*,
    decimal_columns=*,
    array_columns=*,
    logical_coerce=*,
    widen_types=*,
    declared_shapes=*,
    hash_key_columns=*,
    length_only_columns=*,
    pool=*,
    filesystem=*,
    footer_bytes_cache=*,
    int fetch_ahead=*,
    int fetch_ahead_min_blocks=*,
    int remote_decode_workers=*,
    int in_flight_limit_override=*,
    http_tuning=*,
    coalesce_tuning=*,
    coverage=*,
    ScanFooters footers=*,
)

# Plan-time eligibility gate for the native scan Source: proves from parsed
# footers that every projected column, in every row group, decodes to a
# DirectKind the Source supports (increment-1 scope: plain numerics only).
# `absent`, when given, records the columns each file lacks instead of refusing.
# `declared_shapes`, when given, is {column: NestedField.flatten()} each nested column of each file
# is verified against.
# `filesystem` supplies the signed-URL rewrite that makes a remote path eligible.
# `footers`, when given, receives every footer the gate parsed, for the plan.
cpdef str native_scan_rejection(paths, column_names, expected_kinds, file_sizes=*,
                                filesystem=*, footer_bytes_cache=*, dict absent=*,
                                declared_shapes=*, ScanFooters footers=*)
