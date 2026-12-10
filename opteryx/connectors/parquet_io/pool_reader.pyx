# cython: language_level=3
# cython: nonecheck=False
# cython: cdivision=True
# cython: initializedcheck=False
# cython: infer_types=True
# cython: wraparound=False
# cython: boundscheck=False
# cython: optimize.use_switch=True
# cython: optimize.unpack_method_calls=True

"""
C++ Parquet IO pipeline with lock-free queues.

No Python in the hot path. All IO, decode, and IPC-serialize run in C++:
- Local files: POSIX pread()
- HTTP / HTTPS: libcurl range reads
- GCS gs://: rewritten to https://storage.googleapis.com/... then libcurl
- MemoryPool: zero-copy IPC handoff to the query engine
"""

from libc.stdint cimport uint8_t, int32_t, int64_t, uint32_t, uint64_t
from libc.stddef cimport size_t
from libc.string cimport memcpy
from libcpp.string cimport string
from libcpp.vector cimport vector
from libcpp.pair cimport pair
from libcpp.memory cimport shared_ptr, weak_ptr
from libcpp.unordered_map cimport unordered_map
from cython.operator cimport dereference as deref
import time
import struct

from opteryx.utils.cancellation import raise_if_cancelled

# Remote footers fetched per `_fetch_footers_many` batch in `_acquire_remote_footers`;
# the statement's cancel request is checked between batches. Large enough that the
# per-batch tail (one round trip) is noise against the batch itself.
_FOOTER_FETCH_CHUNK = 1024

# Gap #3 Phase 2b: shares the exec pool with a scan's decode pool instead of two
# uncoordinated ones — see open_native_scan_plan's `pool` parameter.
from opteryx.compiled.thread_pool cimport CppThreadPool, PriorityPool

# Native mutex for thread-safe concurrent pull (M4 / no-GIL target). The lock is
# the real cross-thread synchronisation once the GIL is gone; today it is held
# only over GIL-release-free bookkeeping (cursor advance + accounting), never
# across the nogil decode wait or work submission, so no GIL/mutex inversion.
cdef extern from "<mutex>" namespace "std" nogil:
    cppclass cpp_mutex "std::mutex":
        cpp_mutex()
        void lock()
        void unlock()

from opteryx.compiled.structures.memory_pool cimport MemoryPool
from opteryx.compiled.structures.column_deserializer cimport deserialize_row_group
from opteryx.compiled.structures.footer_cache cimport ParquetFooterBytesCache, ParquetParsedFooterCache
from opteryx.compiled.structures.column_stats cimport FileColumnStats, file_column_stats_from_agg

# WP-6b direct path: wrap worker-built Draken buffers into Vectors (consumer-side,
# GIL held). DirectKind 1=int64 2=float32 3=float64 4=bool 5=decimal128.
from draken.core.buffers cimport (
    DrakenType, DrakenVector,
    DRAKEN_INT64, DRAKEN_FLOAT32, DRAKEN_FLOAT64, DRAKEN_BOOL, DRAKEN_DECIMAL128, DRAKEN_VARCHAR,
    DRAKEN_UINT8, DRAKEN_UINT16, DRAKEN_UINT32, DRAKEN_UINT64,
    DRAKEN_INT8, DRAKEN_INT16, DRAKEN_INT32
)
from draken.vectors.vector cimport Vector, from_decoded as _vector_from_decoded
from cpython.ref cimport PyObject

# All-NULL column factory for schema-evolution NULL-fill (a projected column
# absent from a file). NULL-typed: no storage, absorbed by type promotion.
from draken.draken_native import vector_null_from_length

# Zero-copy attach of the IPV4 logical-type descriptor to a UINT32 Vector. Used
# for the FILE-declared IPv4 fill-in below; it is the same function the
# catalog-driven retag in parquet_read.pyx (`_uint32_to_ipv4`) calls, so a
# column reconstructed from the file's annotation is indistinguishable from one
# the catalog declared.
from draken.draken_native import vector_retag_uint32_as_ipv4 as _retag_ipv4

# Stage 4b: wrap worker-built direct string slots into a VARCHAR Vector. Mirrors
# column_deserializer._wrap_raw_pyobj — draken_vector_own_string copies the
# slots+arena into a self-owned block and frees the inputs, so the worker buffers
# must have been taken (nulled) on the MorselRef first to avoid a double free.
cdef extern from "core/mem_account.h" nogil:
    int64_t draken_io_requests_cap()

cdef extern from "core/string_slot.h" nogil:
    ctypedef struct DrakenStringSlot:
        pass

cdef extern from *:
    """static inline void _pr_decref(PyObject* op) { Py_DECREF(op); }"""
    void _pr_decref(PyObject* op)

from opteryx.compiled.structures.stats_coverage cimport (
    CoverageAccumulator, CoverageRequest, CoverageSpec, coverage_fill, coverage_seed,
)


cdef extern from "engine/parquet_stats_coverage.hpp" namespace "opteryx::engine":
    int parquet_cover_row_group(const FileStats& footer, size_t rg_index, const CoverageSpec& spec,
                                CoverageAccumulator& acc) except +


cdef extern from "nested_json.hpp" namespace "rugo":
    # Can every leaf of STRUCT/MAP/LIST column `name` be rendered as JSON text - and, with `declared`
    # (a table's declared shape, or NULL), matched to it by field id? (footer only)
    bint group_renderable(const FileStats& fs, const string& name, string& err,
                          const vector[DeclaredNode]* declared) except +
    # A `::INT64` path: proven, by this file's statistics, never to need a cast (see the header).
    bint typed_path_proven(const FileStats& fs, const string& name) except +
    # A path's destination leaf chunk and its field's `value` chunk (see the header).
    bint path_dest_chunks(const FileStats& fs, const string& name, int64_t& leaf, int64_t& value) except +
    bint chunk_holds_nothing(const ColumnStats& c)

    # A VARIANT path column's name (`data->'commit'->>'collection'`), split.
    cdef cppclass VariantPath:
        string base

    bint parse_variant_path(const string& name, VariantPath& out) except +


cdef bint _has_group_chunks(const RowGroupStats* rg, const string& name):
    """True when the row group stores `name` as a nested group: chunks `<name>.<leaf>`."""
    cdef string prefix = name + b"."
    cdef size_t i
    for i in range(rg.columns.size()):
        if rg.columns[i].name.compare(0, prefix.size(), prefix) == 0:
            return True
    return False


cdef bint _has_path_base_chunks(const RowGroupStats* rg, const string& name):
    """True when `name` is a VARIANT path whose base column the row group stores as a group."""
    cdef VariantPath variant_path
    return parse_variant_path(name, variant_path) and _has_group_chunks(rg, variant_path.base)


cdef string _path_text_chunk(const RowGroupStats* rg, const string& name):
    """The chunk a VARIANT path is read from when the row group holds its base column as
    one chunk of JSON text; empty when `name` is not such a path."""
    cdef VariantPath variant_path
    cdef size_t i
    if parse_variant_path(name, variant_path):
        for i in range(rg.columns.size()):
            if rg.columns[i].name == variant_path.base:
                return variant_path.base
    return string()


cdef _refuse_nested_group_column(const RowGroupStats* rg, const string& name, str path):
    """A projected column with no chunk of its own name is schema evolution and is
    NULL-filled downstream - EXCEPT when the file stores it as a nested group
    (STRUCT / MAP), whose chunks are the dotted leaves `<name>.<leaf>`. Those have
    no decoder, and filling them with NULL would be a silent wrong answer."""
    cdef string prefix = name + b"."
    cdef size_t i
    for i in range(rg.columns.size()):
        if rg.columns[i].name.compare(0, prefix.size(), prefix) == 0:
            raise NotImplementedError(
                f"column '{name.decode('utf-8')}' of {path} is a nested parquet column (a STRUCT or "
                "MAP, or a LIST of them) that the native scan could not take: it is rendered "
                "as JSON text only there, and this scan fell to the trampoline, which cannot "
                "decode it; refusing to return NULLs for it"
            )




def _in_flight_avg(request_ns, span_ns):
    """Average requests on the wire over a scan's fetch span (0.0 before any fetch)."""
    return request_ns / span_ns if span_ns > 0 else 0.0

cdef class _CoverageRequest:
    """Owns one scan's native statistics-coverage request (P3/P4,
    stats_coverage_request.hpp) for the length of open_native_scan_plan - freed
    however that call ends. ``coverage`` = (terms, aggs, keys), see
    stats_coverage.pxd ``coverage_fill``."""
    cdef CoverageRequest* req
    cdef size_t n_aggs
    cdef size_t n_keys

    def __cinit__(self, object coverage):
        self.req = new CoverageRequest()
        coverage_fill(self.req, coverage)
        self.n_aggs = len(coverage[1])
        self.n_keys = len(coverage[2])

    def __dealloc__(self):
        del self.req


cdef extern from "vectors/_vector_bridge.h":
    const DrakenVector* draken_vector_unwrap(PyObject* obj)
    int draken_vector_mark_dict_sorted(PyObject* obj)
    int draken_vector_mark_row_sorted(PyObject* obj, int descending)
    PyObject* draken_vector_own_string(
        DrakenStringSlot* slots, uint8_t* arena, size_t arena_len,
        uint8_t* validity, uint32_t length, DrakenType vec_type,
        const uint64_t* keyhash, bint payloads_elided)
    PyObject* draken_vector_own_string_dict(
        DrakenStringSlot* slots, uint8_t* arena, size_t arena_len,
        uint32_t* codes, uint32_t data_length,
        uint8_t* validity, uint32_t length, DrakenType vec_type,
        const uint64_t* keyhash)
    PyObject* draken_vector_own_dict_i64(
        void* data, uint32_t data_length,
        uint32_t* codes, uint32_t length, uint8_t* validity)
    PyObject* draken_vector_own_dict_f64(
        void* data, uint32_t data_length,
        uint32_t* codes, uint32_t length, uint8_t* validity)
    PyObject* draken_vector_own_dict_f32(
        void* data, uint32_t data_length,
        uint32_t* codes, uint32_t length, uint8_t* validity)
    PyObject* draken_vector_own_dict(
        void* data, uint32_t data_length,
        uint32_t* codes, uint32_t length, uint8_t* validity, DrakenType vec_type)

from rugo.parquet import decode_value as _decode_value_c, _make_scan_row_group
from libcpp.utility cimport move
from rugo.parquet_reader cimport ReadParquetMetadataFromBuffer, FileStats, RowGroupStats, ColumnStats, AggColumnStat, AggregateColumnStats
from rugo.parquet_reader cimport TestBloomFilter, TestBloomFilterBytes
from posix.fcntl cimport open as posix_open, O_RDONLY
from posix.types cimport off_t
from posix.unistd cimport close as posix_close, pread
from rugo.parquet_reader cimport EncodingToString, CompressionCodecToString
from rugo.parquet_reader cimport ParquetFooterResult, FetchParquetFooter, FetchParquetFootersMany
from rugo.parquet_reader cimport footer_suffix_bytes as _cpp_footer_suffix_bytes

# Cross-instance footer cache: one batched MGET serves footers another instance already
# fetched, keyed by data-file path. Envelope bytes only — reconstructed through the same
# parser as a cold fetch, so a hit can never disagree with a cold read.
from opteryx.connectors.parquet_io.footer_remote_cache import remote_footer_cache
# Instance-local footer cache on disk: survives a process restart, probed before the
# cross-instance tier.
from opteryx.connectors.parquet_io.footer_disk_cache import footer_disk_cache
from opteryx.exceptions import DatasetDataReadError
from opteryx.logging import get_logger

_logger = get_logger(__name__)

_PARQUET_MAGIC = b"PAR1"
_PARQUET_FOOTER_SUFFIX = 8

# Process-global cache for parsed Parquet footers, shared by reference and bounded
# by config.PARQUET_FOOTER_CACHE_BYTES. Avoids repeated Thrift deserialization when
# the same files are scanned across queries, and — because scans hold the cached
# `shared_ptr<const FileStats>` instead of a copy — costs nothing per query on a
# hit. Keyed by canonical file path (never signed URLs). Typed so Cython
# dispatches the cdef methods (get / put) statically.
from opteryx import config as _config
cdef ParquetParsedFooterCache _PARSED_FOOTER_CACHE = ParquetParsedFooterCache(
    _config.PARQUET_FOOTER_CACHE_BYTES)


cpdef dict parsed_footer_cache_stats():
    """`_PARSED_FOOTER_CACHE.stats()` — residency, hits and scan refusals."""
    return _PARSED_FOOTER_CACHE.stats()

# Per-file ADMIT verdicts of `native_scan_rejection`, keyed by path + request
# signature (projected names, kinds, declared types, whether absent columns are
# fillable). The gate's per-file walk is a pure function of the parsed footer and
# that signature, and it ran on every query over every row group (Q41: 1.5 ms of a
# 10 ms query on 1526 row groups). An entry holds a WEAK reference to the footer it
# was proven against: a hit requires that exact parsed object still to be live and
# to be the one the footer cache serves now, so a re-parse or an eviction
# invalidates it without the entry pinning an evicted footer in memory.
# Rejections are never cached — they are rare, and their reason names the file and
# row group. Only touched with the GIL held (the gate is a cpdef that never
# releases it), which is what serialises access.
ctypedef weak_ptr[const FileStats] _WeakFooterRef
ctypedef pair[_WeakFooterRef, vector[int]] _AdmitEntry
cdef unordered_map[string, _AdmitEntry] _ADMIT_CACHE
# Bound on entries (files x distinct request signatures). Overflow clears the whole
# map: the cost is one re-proof per file, never a wrong answer.
cdef size_t _ADMIT_CACHE_MAX_ENTRIES = 1 << 15

# Process-lifetime decode pools for LOCAL scans, one per width, the way rugo's
# page-decode pool is (rugo/src/parquet/thread_pool.hpp). Constructing and then
# joining a 16-thread pool for every query cost ~1 ms + ~0.5 ms of a 10 ms query.
# Each pipeline reaches its pool through ParquetIOPipeline's injection path: a
# ticket only claims from its own pipeline's pending queue, a blocked consumer
# decodes items itself, and teardown waits on the pipeline's own in-flight
# tickets, never on the pool. Nothing but parquet decode tickets is ever submitted
# here, so the reentrant exec-pool deadlock that disabled exec-pool sharing
# (2026-07-07) has no path. Concurrent queries in one process share the threads.
# Like that page pool, these are not fork-safe: a child forked after a scan
# inherits pools with no threads.
cdef dict _LOCAL_DECODE_POOLS = {}


cdef CppThreadPool _local_decode_pool(int width):
    cdef CppThreadPool decode_pool = _LOCAL_DECODE_POOLS.get(width)
    if decode_pool is None:
        decode_pool = CppThreadPool(width, "parquet-local-decode")
        _LOCAL_DECODE_POOLS[width] = decode_pool
    return decode_pool


cdef inline Vector _wrap_string_direct(MorselRef* result, size_t i, DrakenType want_type=DRAKEN_VARCHAR):
    """Stage 4b: wrap direct DK_VARCHAR column i into a dense Vector tagged
    `want_type` (VARCHAR/NVARCHAR/VARBINARY — the schema's declared physical
    type; all three share this exact byte layout).

    Takes the worker's slots (data) + validity via morsel_take_direct and the arena
    via morsel_take_string — nulling ALL of them on the MorselRef — then hands them
    to draken_vector_own_string, which copies into a self-owned block and frees the
    slots+arena (and owns the validity). Because every buffer was taken, the
    MorselRef destructor frees nothing for this column: no double free.
    """
    cdef uint32_t dlen = result.columns[i].length
    cdef size_t arena_len = result.columns[i].arena_len
    cdef void* slots_ptr
    cdef uint8_t* dval
    cdef void* arena_ptr
    cdef void* codes_ptr
    cdef PyObject* raw
    cdef Vector vec
    slots_ptr = morsel_take_direct(result[0], i, &dval)
    morsel_take_string(result[0], i, &arena_ptr, &codes_ptr)
    # E37: keyhash is COPIED by own_string (not taken) — MorselRef dtor frees it.
    raw = draken_vector_own_string(
        <DrakenStringSlot*>slots_ptr, <uint8_t*>arena_ptr, arena_len,
        dval, dlen, want_type, <const uint64_t*>result.columns[i].keyhash,
        result.columns[i].payloads_elided)
    if raw == NULL:
        raise MemoryError("draken_vector_own_string failed")
    vec = Vector.__new__(Vector)
    vec._nb = <object>raw          # Cython incref → refcount 2
    _pr_decref(raw)                # balance the NEW ref → refcount 1
    vec._dv = draken_vector_unwrap(raw)
    if result.columns[i].row_sorted:
        draken_vector_mark_row_sorted(raw, result.columns[i].row_sorted_descending)
    return vec


cdef inline Vector _wrap_string_dict_direct(MorselRef* result, size_t i, DrakenType want_type=DRAKEN_VARCHAR):
    """Stage 4b: wrap direct DK_VARCHAR_DICT column i into a dict-shape Vector
    tagged `want_type` (VARCHAR/NVARCHAR/VARBINARY — same byte layout). Like the
    plain wrap but also hands the codes selection to draken_vector_own_string_dict,
    which owns all four buffers; morsel_take_direct + morsel_take_string null
    slots/validity/arena/codes so the destructor frees none of them (no double free)."""
    cdef uint32_t dlen = result.columns[i].length
    cdef size_t arena_len = result.columns[i].arena_len
    cdef uint32_t data_length = result.columns[i].data_length
    cdef void* slots_ptr
    cdef uint8_t* dval
    cdef void* arena_ptr
    cdef void* codes_ptr
    cdef PyObject* raw
    cdef Vector vec
    slots_ptr = morsel_take_direct(result[0], i, &dval)
    morsel_take_string(result[0], i, &arena_ptr, &codes_ptr)
    raw = draken_vector_own_string_dict(
        <DrakenStringSlot*>slots_ptr, <uint8_t*>arena_ptr, arena_len,
        <uint32_t*>codes_ptr, data_length,
        dval, dlen, want_type, <const uint64_t*>result.columns[i].keyhash)
    if raw == NULL:
        raise MemoryError("draken_vector_own_string_dict failed")
    vec = Vector.__new__(Vector)
    vec._nb = <object>raw
    _pr_decref(raw)
    vec._dv = draken_vector_unwrap(raw)
    if result.columns[i].dict_sorted:
        draken_vector_mark_dict_sorted(raw)
    if result.columns[i].row_sorted:
        draken_vector_mark_row_sorted(raw, result.columns[i].row_sorted_descending)
    return vec


cdef inline Vector _wrap_num_dict_direct(MorselRef* result, size_t i, int dk):
    """Wrap a numeric §11 compressed (Dict-shaped) column into a Vector. `data`
    (dictionary) + validity come via morsel_take_direct; the codes selection via
    morsel_take_string (arena is NULL for numeric dicts). The draken own_dict_*
    entry owns all three buffers; both takes null the MorselRef slots so the
    destructor frees nothing. dk: 8=int64, 9=float64, 10=float32,
    15..18=uint8/16/32/64, 22..24=int8/16/32 (E33 — exact declared width, no
    widening), 25=decimal128 (its precision/scale descriptor is attached by the
    caller, `_wrap_direct`)."""
    cdef uint32_t dlen = result.columns[i].length
    cdef uint32_t data_length = result.columns[i].data_length
    cdef void* data_ptr
    cdef uint8_t* dval
    cdef void* arena_ptr
    cdef void* codes_ptr
    cdef PyObject* raw
    cdef Vector vec
    cdef DrakenType udtype
    data_ptr = morsel_take_direct(result[0], i, &dval)
    morsel_take_string(result[0], i, &arena_ptr, &codes_ptr)
    if dk == 9:
        raw = draken_vector_own_dict_f64(data_ptr, data_length, <uint32_t*>codes_ptr, dlen, dval)
    elif dk == 10:
        raw = draken_vector_own_dict_f32(data_ptr, data_length, <uint32_t*>codes_ptr, dlen, dval)
    elif dk >= 15 and dk <= 18 or dk >= 22 and dk <= 25:
        if dk == 15:
            udtype = DRAKEN_UINT8
        elif dk == 16:
            udtype = DRAKEN_UINT16
        elif dk == 17:
            udtype = DRAKEN_UINT32
        elif dk == 18:
            udtype = DRAKEN_UINT64
        elif dk == 22:
            udtype = DRAKEN_INT8
        elif dk == 23:
            udtype = DRAKEN_INT16
        elif dk == 24:
            udtype = DRAKEN_INT32
        else:
            udtype = DRAKEN_DECIMAL128
        raw = draken_vector_own_dict(data_ptr, data_length, <uint32_t*>codes_ptr, dlen, dval, udtype)
    else:
        raw = draken_vector_own_dict_i64(data_ptr, data_length, <uint32_t*>codes_ptr, dlen, dval)
    if raw == NULL:
        raise MemoryError("draken_vector_own_dict_* failed")
    vec = Vector.__new__(Vector)
    vec._nb = <object>raw
    _pr_decref(raw)
    vec._dv = draken_vector_unwrap(raw)
    if result.columns[i].dict_sorted:
        draken_vector_mark_dict_sorted(raw)
    if result.columns[i].row_sorted:
        draken_vector_mark_row_sorted(raw, result.columns[i].row_sorted_descending)
    return vec


# draken LogicalKind ordinal for IPV4 (draken/vectors/_vector_bridge.h). The only
# kind rugo writes to the parquet key-value side channel: every other kind
# draken models has a parquet logical type of its own.
cdef int _DRAKEN_LK_IPV4 = 5


cdef inline Vector _attach_file_logical(MorselRef* result, size_t i, Vector vec):
    """Attach the descriptor the FILE declares for column i, if any.

    rugo writes the draken logical kind into the parquet key-value metadata for
    kinds parquet cannot express (see write_draken_logical_kv in
    rugo/src/parquet/_parquet_writer.hpp); ColumnOut carries it through the
    decode. Without this a scan whose schema came from the footer rather than a
    catalog declaration reads an IPv4 column back as a bare uint32 — well
    formed, wrong type, no error.

    THE CATALOG STILL WINS (ratified 2026-08-19): the catalog-driven retag in
    parquet_read.pyx runs after this on the assembled row group and re-attaches
    IPV4 for every column it declares, which is idempotent. This only fills in
    where the catalog declares no descriptor at all.

    Absent (kind 0) — every file written before the writer emitted an
    annotation — returns the vector untouched: absent means "don't know", never
    "not IPV4". Guarded on UINT32 because IPV4 REFINES uint32; a kind that
    cannot apply to the column as decoded is left alone rather than
    reinterpreting unrelated bytes as addresses.
    """
    if result.columns[i].draken_logical_kind != _DRAKEN_LK_IPV4:
        return vec
    if vec._dv == NULL or vec._dv.type != DRAKEN_UINT32:
        return vec
    if vec._nb.logical_type_kind is not None:
        return vec
    return Vector(_retag_ipv4(vec._nb))


cdef inline Vector _wrap_direct(MorselRef* result, size_t i, DrakenType want_type=DRAKEN_VARCHAR):
    """Wrap direct column i into a Draken Vector via ownership transfer.
    morsel_take_direct hands the draken_alloc'd buffer + validity to the Vector and
    nulls the MorselRef slots so the destructor won't double-free. Fixed-width kinds
    1..5; DK_VARCHAR (6)/DK_VARCHAR_DICT (7) route to the string wrap, tagged
    `want_type` (VARCHAR/NVARCHAR/VARBINARY — the schema's declared physical type).
    """
    cdef int dk = result.columns[i].direct_kind
    cdef uint32_t dlen = result.columns[i].length
    cdef DrakenType dtype
    cdef void* dptr
    cdef uint8_t* dval
    cdef Vector vec
    if dk == 6:
        return _wrap_string_direct(result, i, want_type)
    if dk == 7:
        return _wrap_string_dict_direct(result, i, want_type)
    if dk == 25:
        # DECIMAL128 dict-shaped: the precision/scale descriptor is mandatory
        # (draken hard-errors on a DECIMAL128 vector without one), exactly as the
        # dense dk == 5 arm below attaches it.
        vec = _wrap_num_dict_direct(result, i, dk)
        if dlen > 0:
            vec._nb.set_decimal_descriptor(
                result.columns[i].dec_precision, result.columns[i].dec_scale)
        return _attach_file_logical(result, i, vec)
    if (dk == 8 or dk == 9 or dk == 10 or dk >= 15 and dk <= 18
            or dk >= 22 and dk <= 24):
        # A dict-shaped uint32 column is the common case for addresses (low
        # cardinality), so the file-declared descriptor has to be attached on
        # this path too, not only on the dense one below.
        return _attach_file_logical(result, i, _wrap_num_dict_direct(result, i, dk))
    if dk == 1:
        dtype = DRAKEN_INT64
    elif dk == 2:
        dtype = DRAKEN_FLOAT32
    elif dk == 3:
        dtype = DRAKEN_FLOAT64
    elif dk == 4:
        dtype = DRAKEN_BOOL
    elif dk == 11:
        dtype = DRAKEN_UINT8
    elif dk == 12:
        dtype = DRAKEN_UINT16
    elif dk == 13:
        dtype = DRAKEN_UINT32
    elif dk == 14:
        dtype = DRAKEN_UINT64
    elif dk == 19:
        dtype = DRAKEN_INT8
    elif dk == 20:
        dtype = DRAKEN_INT16
    elif dk == 21:
        dtype = DRAKEN_INT32
    elif dk == 5:
        dtype = DRAKEN_DECIMAL128
    else:
        # An unrecognised kind used to fall into the DECIMAL128 branch, which
        # silently mistyped the column and only surfaced much later as
        # "DECIMAL vector is missing its logical-type descriptor".
        raise ValueError(f"_wrap_direct: unhandled DirectKind {dk}")
    dptr = morsel_take_direct(result[0], i, &dval)
    vec = _vector_from_decoded(dptr, dval, dlen, dtype)
    if dk == 5 and dlen > 0:
        vec._nb.set_decimal_descriptor(
            result.columns[i].dec_precision, result.columns[i].dec_scale)
    if result.columns[i].row_sorted:
        draken_vector_mark_row_sorted(<PyObject*>vec._nb, result.columns[i].row_sorted_descending)
    return _attach_file_logical(result, i, vec)


cdef inline tuple _split_columns(MorselRef* result):
    """Split a result's columns into (pool ref_ids, direct Vectors).

    Pool-path columns (direct_kind == 0) return their MemoryPool ref_id for the
    deserializer. Direct-path columns are wrapped here via _wrap_direct.
    """
    cdef dict ref_ids = {}
    cdef dict direct = {}
    cdef bytes col_name
    cdef size_t i
    for i in range(result.columns.size()):
        col_name = result.column_names[i]   # bytes — names are bytes throughout
        if result.columns[i].direct_kind == 0:
            ref_ids[col_name] = result.columns[i].ref_id
            continue
        direct[col_name] = _wrap_direct(result, i)
    return ref_ids, direct


cdef inline int64_t _absent_as_sentinel(object value) except? -1:
    """Translate fetch_column_chunk_info's absent-field spelling into the C++ one.

    The two halves of this module's public API disagree on how to say "this
    metadata field is not present": fetch_column_chunk_info emits None, while
    rugo's ColumnStats (rugo/src/parquet/metadata.hpp) spells absent as a -1
    sentinel. Without this translation a present-but-None value flows into
    `.get(key, -1)` unchanged — the default never fires — and assigning it to an
    int64_t field raises `TypeError: an integer is required`, so the two halves
    could not compose for any column lacking a dictionary page.
    """
    if value is None:
        return -1
    return <int64_t>value


cdef int _validate_fetch_ahead(int remote_decode_workers, int fetch_ahead,
                               int in_flight_limit_override) except -1:
    """Reject a CONFIGURED fetch-ahead depth that could only be inert. Returns 0.

    Split out of `_submission_window` so it can be run against the value the
    session actually set, BEFORE `_gated_fetch_ahead` may zero it: otherwise a
    mis-set depth would raise only on scans big enough to arm it, and a small
    remote scan would quietly accept a setting the next query rejects.

    ``remote_decode_workers`` is the decode width a REMOTE scan runs
    (``parquet_gcs_io_workers``) — the pool the fetch pool actually pairs with.
    It is passed on EVERY scan, local ones included, and is deliberately not the
    scan's own ``decode_workers``: a local scan never arms the fetch pool, and its
    decode width scales with the host (``resolve_parquet_local_io_workers``), so
    checking the depth against it rejected every local scan once that width
    reached the depth (64 on a 66+ vCPU host — all of ClickBench on the 192-vCPU
    fleet machines, 2026-10-04).

    Two combinations are REJECTED rather than silently inert (the design rule:
    never ship a knob whose wrong setting is quietly slower):
      * ``0 < fetch_ahead <= remote_decode_workers`` — a fetch pool no wider than
        the decode pool adds a hand-off and no concurrency. Measured on the rig:
        fetch_ahead=4 with workers=4 ran 5.42s where coupled ran 4.46s.
      * an explicit window smaller than ``fetch_ahead`` — the depth would be
        capped by the window and the knob would appear to do nothing."""
    if fetch_ahead < 0:
        raise ValueError(f"parquet_io_fetch_ahead must be >= 0 (0 = off), got {fetch_ahead}")
    if fetch_ahead > 0 and remote_decode_workers <= 0:
        raise ValueError(
            f"parquet_io_fetch_ahead={fetch_ahead} needs the remote decode worker count "
            f"to validate against, got remote_decode_workers={remote_decode_workers}; "
            "pass the resolved parquet_gcs_io_workers"
        )
    if 0 < fetch_ahead <= remote_decode_workers:
        raise ValueError(
            f"parquet_io_fetch_ahead={fetch_ahead} must exceed the remote decode worker "
            f"count (parquet_gcs_io_workers={remote_decode_workers}) or be 0 (off): a "
            "fetch pool no wider than the decode pool adds a hand-off and no "
            "concurrency (measured slower)"
        )
    if in_flight_limit_override > 0 and fetch_ahead > in_flight_limit_override:
        raise ValueError(
            f"parquet_io_in_flight_limit={in_flight_limit_override} is smaller "
            f"than parquet_io_fetch_ahead={fetch_ahead}: the submission window "
            "caps fetch depth, so this setting would silently do nothing"
        )
    return 0


# The fetch-ahead gate's unit: the 256k-row fetch block the production sweep
# that calibrated `PARQUET_IO_FETCH_AHEAD_MIN_BLOCKS` was made on (one 256k-row
# row group then; 4 × 64k row groups in one block since). A remote fetch block
# counts as max(1, ceil(kept rows / this)) units — see _fetch_block_units.
cdef int64_t _FETCH_AHEAD_GATE_UNIT_ROWS = 262144


cdef int _fetch_block_units(dict rows_per_block) except -1:
    """Gate units over the remote fetch blocks of a scan: `rows_per_block` maps
    (path, block id) to the kept rows the block carries.

    [D-1, ruled 2026-09-24] counted fetch blocks so that the production
    calibration, made when a fetch unit was one 256k-row row group, carried over
    to files written as 64k row groups in blocks of four. A block of four 64k
    row groups is one unit here too, and a row-major 64k file still counts one
    per row group — nothing moves on today's layout. What changes is a file
    whose blocks are LONGER than the calibration unit: a per-column layout's
    narrow run (docs/PARQUET_WRITE_FOR_READ_SPEED.md §4.5 items 3-4) or a
    64-row-group block. Counted as one block each, a scan of a few long runs
    looked tiny to the gate and ran coupled with ≤ workers requests in flight —
    hits Q01 0.53 s coupled against 0.31 s armed at blocks of 64 (§4.4). Counted
    in 256k-row units it is the same amount of work it always was, so the gate
    keeps its calibration, its name and its default, and the knob still counts
    blocks — of the size the calibration was made on."""
    cdef int units = 0
    cdef int64_t rows
    for rows in rows_per_block.values():
        if rows <= _FETCH_AHEAD_GATE_UNIT_ROWS:
            units += 1
        else:
            units += <int>((rows + _FETCH_AHEAD_GATE_UNIT_ROWS - 1) // _FETCH_AHEAD_GATE_UNIT_ROWS)
    return units


cdef int _count_remote_fetch_blocks(list work_items, list block_ids, list rg_rows) except -1:
    """How many FETCH BLOCKS of this scan are fetched over the wire, in the
    gate's 256k-row units (_fetch_block_units).

    The fetch stage dispatches ONE task per remote fetch block (io_pipeline.hpp
    submit_block — the kept row groups of one block of one file, one coalesced
    fetch); `rg_rows` is each work item's row-group row count, parallel to
    `work_items`. Local items never enter the stage — they are mmap'd in decode
    — so they are not counted. The remote test is `_any_remote_path`'s,
    character for character, so the count and the arming condition can never
    disagree about what "remote" means."""
    cdef dict rows_per_block = {}
    cdef Py_ssize_t i
    cdef object p, key
    for i in range(len(work_items)):
        p = work_items[i][0]
        if p.startswith("gs://") or p.startswith("http://") or p.startswith("https://"):
            key = (p, block_ids[i])
            rows_per_block[key] = rows_per_block.get(key, 0) + rg_rows[i]
    return _fetch_block_units(rows_per_block)


cdef int _count_remote_fetch_blocks_native(list work_items,
                                           ParquetFooterMap* footer_map,
                                           list column_names) except -1:
    """`_count_remote_fetch_blocks` for the native plan, whose block ids come
    straight from the C++ footer map (keyed by the FETCH url, as `work_items`
    is)."""
    cdef vector[string] names, held
    cdef vector[int32_t] ids
    cdef dict per_file = {}
    cdef dict rows_per_block = {}
    cdef object p, key
    cdef string path_bytes_cpp
    cdef const FileStats* fsp
    cdef const RowGroupStats* rg0
    cdef size_t ci, k
    cdef bint present
    cdef string text_chunk
    for c in column_names:
        names.push_back(c.encode('utf-8'))
    for p, rg_idx in work_items:
        if not (p.startswith("gs://") or p.startswith("http://") or p.startswith("https://")):
            continue
        path_bytes_cpp = p.encode('utf-8')
        fsp = footer_map[0][path_bytes_cpp].get()
        if p not in per_file:
            # Blocks are inferred over the columns the file HOLDS, exactly as the Source
            # assigns them (a schema-evolved file lacks some projected columns, and an
            # absent column has no chunk to be adjacent): the schema is per file, so
            # row group 0 speaks for every row group.
            held.clear()
            rg0 = &fsp.row_groups[0]
            for k in range(names.size()):
                # A path read from JSON text reads its base column's chunk: that is the
                # chunk whose adjacency says which row groups fetch together.
                text_chunk = _path_text_chunk(rg0, names[k])
                if text_chunk.size() != 0:
                    held.push_back(text_chunk)
                    continue
                present = _has_group_chunks(rg0, names[k]) or _has_path_base_chunks(rg0, names[k])
                for ci in range(rg0.columns.size()):
                    if rg0.columns[ci].name == names[k]:
                        present = True
                        break
                if present:
                    held.push_back(names[k])
            ids = ParquetIOPipeline.infer_fetch_blocks(deref(fsp), held)
            per_file[p] = [ids[k] for k in range(ids.size())]
        key = (p, per_file[p][rg_idx])
        rows_per_block[key] = rows_per_block.get(key, 0) + fsp.row_groups[rg_idx].num_rows
    return _fetch_block_units(rows_per_block)


cdef int _gated_fetch_ahead(int fetch_ahead, int gate, int remote_blocks) except -1:
    """The depth this scan actually runs: the configured depth once the scan has
    at least ``gate`` remote fetch blocks to fetch — counted in the gate's
    256k-row units (_fetch_block_units) — otherwise 0 (coupled path).

    The depth is a THREAD COUNT and `set_fetch_ahead` builds that pool eagerly,
    while the auto window widens to cover it and sizes the IO arena from the
    result — so a small remote scan pays threads plus roughly double the arena
    reservation for concurrency it has too few row groups to use.

    ``gate`` is a SEPARATE knob from the depth and is NOT derived from it or from
    the worker count (architect, 2026-09-13): the depth is how wide to fetch, the
    gate is how big a scan has to be before that width pays, and each has to be
    movable without the other for either to be measurable.

    0 is no minimum — the test is a plain ``>=``, so gate 0 reproduces the
    pre-gate behaviour with no special case. The depth is validated separately by
    `_validate_fetch_ahead`; this only ever turns a legal depth off, never on."""
    if gate < 0:
        raise ValueError(
            f"parquet_io_fetch_ahead_min_blocks must be >= 0 (0 = no minimum), got {gate}"
        )
    if fetch_ahead <= 0:
        return 0
    if remote_blocks < gate:
        return 0
    return fetch_ahead


cdef int _submission_window(int decode_workers, int remote_decode_workers,
                            int fetch_ahead, int in_flight_limit_override) except -1:
    """Row groups submitted but not yet consumed, given the decode width, the
    EFFECTIVE fetch-ahead depth (post-gate) and an explicit override (0 = auto).

    Auto is ``max(decode_workers, fetch_ahead) + 2``: with fetch-ahead off that is
    the historical ``workers + 2`` exactly; with it on, the window must cover the
    fetch pool or the extra depth can never be issued — fetch-ahead only runs as
    far ahead as there are submitted items.

    Sized from the EFFECTIVE depth, so a gated-off scan gets the historical
    ``workers + 2`` window and the smaller arena that goes with it. The same
    validation runs here (against a depth the gate may already have zeroed, where
    it is a no-op) so no caller can reach this with an inert depth."""
    _validate_fetch_ahead(remote_decode_workers, fetch_ahead, in_flight_limit_override)
    if in_flight_limit_override > 0:
        return in_flight_limit_override
    return max(decode_workers, fetch_ahead) + 2


cdef bint _any_remote_path(paths):
    """True when at least one scan path is served over HTTP(S)/GCS — the only
    paths the fetch-ahead stage does any work for. Mirrors the C++ side's
    path_is_local (io_pipeline.hpp): local files are mmap'd in decode and never
    enter the fetch stage, so a local-only scan must not spin up a fetch pool."""
    for p in paths:
        if p.startswith("gs://") or p.startswith("http://") or p.startswith("https://"):
            return True
    return False


cdef class CppIOPipeline:
    # C attributes declared in pool_reader.pxd; only method bodies here.

    def __cinit__(self, int decode_workers=4, size_t queue_capacity=256,
                  int64_t pool_size=256*1024*1024,
                  http_tuning=None, coalesce_tuning=None, auth_header=None,
                  int fetch_ahead=0, cache_versions=None):
        self.pipeline = new ParquetIOPipeline(decode_workers, queue_capacity)
        # {fetch path: object version} for files that can change under one path
        # (`_object_versions`): joins their chunk-cache key. Before any submit.
        cdef unordered_map[string, string] _cv
        if cache_versions:
            for _k, _v in cache_versions.items():
                _cv[(<str>_k).encode("utf-8")] = (<str>_v).encode("utf-8")
            self.pipeline.set_cache_versions(_cv)
        # Fetch-ahead depth (0 = off = the coupled path). Validated by the
        # opener via _submission_window; set before any submit.
        if fetch_ahead > 0:
            self.pipeline.set_fetch_ahead(fetch_ahead)
        self.pool = MemoryPool(pool_size, name="parquet-io", auto_resize=False)
        self.committed_bytes = 0
        # Workers serialize decoded columns directly into this pool's reserved
        # memory — no intermediate heap buffer, no consumer-side commit() copy.
        wire_pool_sink(self.pipeline, self.pool._pool)
        # Query-scoped HTTP tuning (host-connection cap / retries / bandwidth-
        # derived timeout floor) — see HttpTuning's comment in http_client.hpp.
        # http_tuning is None unless the caller resolved a SET override; when
        # None, the pipeline leaves HttpClient::default_tuning() (env-derived)
        # in effect, unchanged from before this existed.
        # Remote range coalescing (rugo-side, not HttpClient state) — None keeps
        # ParquetIOPipeline's own defaults.
        if coalesce_tuning is not None:
            _waste_ratio, _max_bytes, _gap_bytes = coalesce_tuning
            self.pipeline.set_coalesce_tuning(<double>_waste_ratio, <int64_t>_max_bytes,
                                              <int64_t>_gap_bytes)
        if http_tuning is not None:
            (_max_host_connections, _max_retries, _use_multiplexing, _use_pipewait,
             _force_http11, _stall_ms, _ceiling_ms, _connect_ms) = http_tuning
            self.pipeline.set_http_tuning(
                <long>_max_host_connections, <int>_max_retries,
                <bint>_use_multiplexing, <bint>_use_pipewait, <bint>_force_http11,
                <long>_stall_ms, <long>_ceiling_ms, <long>_connect_ms,
            )
        # Bearer credential for the C++ fetches — the alternative to pre-signing
        # each object (see _sign_paths). None when the connector still signs, in
        # which case the URL carries its own credential and no header is wanted.
        if auth_header:
            self.pipeline.set_auth_header(auth_header.encode("utf-8"))
        if _config.GCS_TRANSPORT == "grpc":
            self.pipeline.set_gcs_transport_grpc(_config.GCS_GRPC_CONNECTIONS)

    def __dealloc__(self):
        if self.pipeline:
            del self.pipeline
            self.pipeline = NULL

    def add_int_needles(self, str column, list needles):
        """Phase 2: register pushed int equality/IN needles for a column so the
        worker can skip data-page decode when the dictionary is disjoint."""
        cdef vector[int64_t] v
        cdef int64_t x
        for x in needles:
            v.push_back(x)
        self.pipeline.add_int_needles(column.encode('utf-8'), v)

    def add_int_range(self, str column, int64_t lo, int64_t hi):
        """Register a pushed inclusive int range (kind 6): PageIndex page pruning,
        range settlement, and the integer dictionary skip / search. Ignored for a
        column already carrying a predicate."""
        self.pipeline.add_int_range(column.encode('utf-8'), lo, hi)

    def add_int_not_needles(self, str column, list needles):
        """Register pushed int not-membership needles (kind 7: `<>` / NOT IN) for
        the integer dictionary skip / search. Ignored for a column already
        carrying a predicate."""
        cdef vector[int64_t] v
        cdef int64_t x
        for x in needles:
            v.push_back(x)
        self.pipeline.add_int_not_needles(column.encode('utf-8'), v)

    def add_str_pred(self, str column, int kind, list patterns, bint ci):
        """Phase 2: register a pushed string decode-skip predicate. kind: 1=membership
        (=/IN), 2=starts-with, 3=ends-with, 4=contains, 5=not-contains. `patterns`
        are bytes. `ci` (kinds 4/5 only): ASCII case-insensitive, patterns already
        ASCII-lowercased."""
        cdef vector[string] v
        cdef bytes b
        for p in patterns:
            b = p if isinstance(p, bytes) else str(p).encode('utf-8')
            v.push_back(<string>b)
        self.pipeline.add_str_pred(column.encode('utf-8'), kind, v, ci)

    def set_pass1_predicate(self, size_t fn, size_t ctx, list columns):
        """Q24 latmat: register a pushed pass-1 predicate evaluated on the decode
        workers. `fn` is opteryx_pass1_predicate_eval's address (get_pass1_eval_fn_ptr),
        `ctx` a Pass1PredCtx* address (kept alive by the caller for the scan's life),
        `columns` the predicate's column names (bytes) in the ctx's col_idx order."""
        cdef vector[string] v
        cdef bytes b
        for c in columns:
            b = c if isinstance(c, bytes) else str(c).encode('utf-8')
            v.push_back(<string>b)
        self.pipeline.set_pass1_predicate(<void*>fn, <void*>ctx, v)

    def submit_work(self, str path, int rg_idx, list column_names, list column_stats_dicts):
        """Submit a row group for C++ read+decode+serialize (absolute file offsets)."""
        cdef vector[string] col_names_vec
        cdef vector[ColumnStats] col_stats_vec
        cdef string path_str

        # Full Parquet-spec name<->code tables (rugo/src/parquet/metadata.cpp's
        # CompressionCodecToString/EncodingToString, which is what populated these
        # names in the first place via fetch_column_chunk_info). Complete on
        # purpose: `.get(name, 0)`/`if name in map` used to silently coerce an
        # unmapped-but-valid name (e.g. LZ4_RAW, missing below until now) to
        # UNCOMPRESSED/dropped — handing compressed bytes to the plain decoder,
        # or silently rejecting a column whose only listed encoding (e.g. a
        # DELTA_BINARY_PACKED-only int column) the decoder actually supports.
        # Being IN this table is "spec-recognised", not "rugo can decode it" —
        # decodability is a narrower, separate gate the C++ worker already
        # enforces and reports (decode_column.cpp's codec/encoding guards), so
        # this layer only needs to catch names it doesn't even recognise.
        codec_map = {
            'UNCOMPRESSED': 0, 'SNAPPY': 1, 'GZIP': 2, 'LZO': 3,
            'BROTLI': 4, 'LZ4': 5, 'ZSTD': 6, 'LZ4_RAW': 7,
        }
        encoding_map = {
            'PLAIN': 0, 'GROUP_VAR_INT': 1, 'PLAIN_DICTIONARY': 2, 'RLE': 3,
            'BIT_PACKED': 4, 'DELTA_BINARY_PACKED': 5, 'DELTA_LENGTH_BYTE_ARRAY': 6,
            'DELTA_BYTE_ARRAY': 7, 'RLE_DICTIONARY': 8, 'BYTE_STREAM_SPLIT': 9,
        }

        path_str = path.encode('utf-8')

        for col_name in column_names:
            col_names_vec.push_back(col_name.encode('utf-8'))

        cdef ColumnStats stats
        for s_dict in column_stats_dicts:
            col_name = s_dict['name']
            codec_name = s_dict.get('compression_codec', 'UNCOMPRESSED')
            if codec_name is None:
                # fetch_column_chunk_info reports an unknown codec as None.
                raise ValueError(
                    f"Column '{col_name}': compression codec is absent; cannot decode"
                )
            if codec_name not in codec_map:
                raise ValueError(
                    f"Column '{col_name}': unrecognised compression codec {codec_name!r}"
                )

            encoding_names = s_dict.get('encodings', [])
            unrecognised = [e for e in encoding_names if e not in encoding_map]
            if unrecognised:
                raise ValueError(
                    f"Column '{col_name}': unrecognised encoding(s) {unrecognised!r}"
                )
            encoding_codes = [encoding_map[e] for e in encoding_names]

            # Definition/repetition levels drive nullability and list structure in
            # the decoder (it branches on > 0 vs == 0), so there is no sound value
            # to substitute when they are missing — refuse rather than guess.
            for level_field in ('max_definition_level', 'max_repetition_level'):
                if s_dict.get(level_field, 0) is None:
                    raise ValueError(
                        f"Column '{col_name}': {level_field} is absent; cannot decode"
                    )

            stats.name = col_name.encode('utf-8')
            stats.physical_type = s_dict['physical_type'].encode('utf-8')
            stats.logical_type = s_dict.get('logical_type', '').encode('utf-8')
            stats.num_values = _absent_as_sentinel(s_dict.get('num_values'))
            stats.total_uncompressed_size = _absent_as_sentinel(s_dict.get('total_uncompressed_size'))
            stats.total_compressed_size = _absent_as_sentinel(s_dict.get('total_compressed_size'))
            stats.data_page_offset = _absent_as_sentinel(s_dict.get('data_page_offset'))
            stats.dictionary_page_offset = _absent_as_sentinel(s_dict.get('dictionary_page_offset'))
            stats.codec = codec_map[codec_name]
            stats.max_definition_level = s_dict.get('max_definition_level', 0)
            stats.max_repetition_level = s_dict.get('max_repetition_level', 0)
            # Per-depth list level thresholds, for the same reason the levels
            # above are refused rather than defaulted: a LIST column's structure
            # cannot be reconstructed without them, and no substitute is sound.
            thresholds = s_dict.get('list_def_thresholds') or []
            if stats.max_repetition_level > 0 and len(thresholds) != stats.max_repetition_level + 1:
                raise ValueError(
                    f"Column '{col_name}': list_def_thresholds is absent or the wrong "
                    f"length ({len(thresholds)}, expected {stats.max_repetition_level + 1}); "
                    "cannot decode a list column without it"
                )
            stats.list_def_thresholds.clear()
            for threshold in thresholds:
                stats.list_def_thresholds.push_back(threshold)
            stats.type_length = s_dict.get('type_length') or 0
            stats.encodings.clear()
            for enc_code in encoding_codes:
                stats.encodings.push_back(enc_code)
            col_stats_vec.push_back(stats)

        with nogil:
            self.pipeline.submit_row_group(path_str, rg_idx, col_names_vec, col_stats_vec)

    cdef submit_work_native(self, str cpp_path, int rg_idx, list column_names, const RowGroupStats* rg):
        """Submit a row group using C++ ColumnStats directly — no Python dict round-trip."""
        cdef vector[string] col_names_vec
        cdef vector[ColumnStats] col_stats_vec
        cdef string path_str = cpp_path.encode('utf-8')
        cdef string cpp_col_name
        cdef size_t i

        # A projected column absent from this file (schema evolution) has no
        # ColumnStats — push the name only when a stat is found, keeping names and
        # stats strictly parallel. The consumer (next_vectors) realigns the decoded
        # columns back to the full projection, filling missing ones with NULLs.
        for col_name in column_names:
            cpp_col_name = col_name.encode('utf-8')
            for i in range(rg.columns.size()):
                if rg.columns[i].name == cpp_col_name:
                    col_names_vec.push_back(cpp_col_name)
                    col_stats_vec.push_back(rg.columns[i])
                    break
            else:
                _refuse_nested_group_column(rg, cpp_col_name, cpp_path)

        with nogil:
            self.pipeline.submit_row_group(path_str, rg_idx, col_names_vec, col_stats_vec)

    cdef submit_work_native_masked(self, str cpp_path, int rg_idx, list column_names, const RowGroupStats* rg, bytes row_mask):
        """Submit a row group with a per-row mask using C++ ColumnStats directly."""
        cdef vector[string] col_names_vec
        cdef vector[ColumnStats] col_stats_vec
        cdef vector[uint8_t] mask_vec
        cdef string path_str = cpp_path.encode('utf-8')
        cdef string cpp_col_name
        cdef Py_ssize_t i
        cdef Py_ssize_t num_rows = <Py_ssize_t>rg.num_rows
        cdef Py_ssize_t packed_len = (num_rows + 7) >> 3
        cdef const uint8_t* mask_ptr = <const uint8_t*>row_mask

        # Schema evolution: keep names and stats strictly parallel (push the name
        # only when its stat is found) — the consumer realigns + NULL-fills.
        for col_name in column_names:
            cpp_col_name = col_name.encode('utf-8')
            for i in range(rg.columns.size()):
                if rg.columns[i].name == cpp_col_name:
                    col_names_vec.push_back(cpp_col_name)
                    col_stats_vec.push_back(rg.columns[i])
                    break
            else:
                _refuse_nested_group_column(rg, cpp_col_name, cpp_path)

        if num_rows > 0 and len(row_mask) < packed_len:
            raise ValueError(
                f"row mask for row group {rg_idx} is too short: "
                f"expected at least {packed_len} packed bytes for {num_rows} rows, "
                f"got {len(row_mask)}"
            )

        # Pass-1 stores a bit-packed bitmap; the native parquet decoder expects
        # one byte per logical row, so expand it here before handing off.
        mask_vec.resize(num_rows)
        for i in range(num_rows):
            mask_vec[i] = (mask_ptr[i >> 3] >> (i & 7)) & 1

        with nogil:
            self.pipeline.submit_row_group(path_str, rg_idx, col_names_vec, col_stats_vec, mask_vec)

    cdef submit_block_native(self, str cpp_path, const FileStats* fs, list rg_idxs, list column_names, list row_masks):
        """Submit the row groups `rg_idxs` of one file as ONE fetch block, using
        C++ ColumnStats directly. `row_masks` is None (decode every row) or a
        list parallel to `rg_idxs` of bit-packed pass-1 masks. Same
        names/stats lockstep as submit_work_native; a projected column absent
        from ANY member makes the block ineligible for grouping here — the
        consumer's NULL-fill realignment needs the names per row group — so
        such a block is refused loud rather than half-filled."""
        cdef vector[int] idx_vec
        cdef vector[string] col_names_vec
        cdef vector[vector[ColumnStats]] stats_vec
        cdef vector[vector[uint8_t]] masks_vec
        cdef vector[ColumnStats] one
        cdef vector[uint8_t] mask_vec
        cdef string path_str = cpp_path.encode('utf-8')
        cdef string cpp_col_name
        cdef size_t i
        cdef Py_ssize_t r, num_rows, packed_len, k
        cdef const uint8_t* mask_ptr
        cdef const RowGroupStats* rg
        for col_name in column_names:
            col_names_vec.push_back(col_name.encode('utf-8'))
        for k in range(len(rg_idxs)):
            rg = &fs.row_groups[<size_t>rg_idxs[k]]
            one.clear()
            for cpp_col_name in col_names_vec:
                for i in range(rg.columns.size()):
                    if rg.columns[i].name == cpp_col_name:
                        one.push_back(rg.columns[i])
                        break
            if one.size() != col_names_vec.size():
                raise ValueError(
                    f"row group {rg_idxs[k]} of {cpp_path} is missing a projected column; "
                    "a schema-evolved row group cannot share a fetch block"
                )
            idx_vec.push_back(<int>rg_idxs[k])
            stats_vec.push_back(one)
            if row_masks is not None:
                num_rows = <Py_ssize_t>rg.num_rows
                packed_len = (num_rows + 7) >> 3
                if num_rows > 0 and len(<bytes>row_masks[k]) < packed_len:
                    raise ValueError(
                        f"row mask for row group {rg_idxs[k]} is too short: "
                        f"expected at least {packed_len} packed bytes for {num_rows} rows, "
                        f"got {len(<bytes>row_masks[k])}"
                    )
                mask_ptr = <const uint8_t*><bytes>row_masks[k]
                mask_vec.resize(num_rows)
                for r in range(num_rows):
                    mask_vec[r] = (mask_ptr[r >> 3] >> (r & 7)) & 1
                masks_vec.push_back(mask_vec)
        with nogil:
            self.pipeline.submit_block(path_str, idx_vec, col_names_vec, stats_vec, masks_vec)

    def get_result(self):
        cdef MorselRef result
        cdef bint got_result

        with nogil:
            got_result = self.pipeline.try_get_result(result)

        if not got_result:
            return None

        if not result.success:
            return {
                'success': False,
                'error': result.error.decode('utf-8'),
                'path': result.path.decode('utf-8'),
                'rg_idx': result.unit_idx,
            }

        # Pool columns → ref_ids (deserialized later); direct columns (WP-6b) →
        # Vectors wrapped here via ownership transfer.
        cdef dict ref_ids
        cdef dict direct
        ref_ids, direct = _split_columns(&result)

        return {
            'success': True,
            'path': result.path.decode('utf-8'),
            'rg_idx': result.unit_idx,
            'ref_ids': ref_ids,
            'direct': direct,
            'bytes_fetched': result.bytes_fetched,
            'read_ns': result.read_ns,
            'decode_ns': result.decode_ns,
        }

    def wait_result(self):
        """Block (GIL released) until a result is available or pipeline is drained."""
        cdef MorselRef result
        cdef bint got_result

        with nogil:
            got_result = self.pipeline.wait_and_get_result(result)

        if not got_result:
            return None

        if not result.success:
            return {
                'success': False,
                'error': result.error.decode('utf-8'),
                'path': result.path.decode('utf-8'),
                'rg_idx': result.unit_idx,
            }

        # Pool columns → ref_ids (deserialized later); direct columns (WP-6b) →
        # Vectors wrapped here via ownership transfer.
        cdef dict ref_ids
        cdef dict direct
        ref_ids, direct = _split_columns(&result)

        return {
            'success': True,
            'path': result.path.decode('utf-8'),
            'rg_idx': result.unit_idx,
            'ref_ids': ref_ids,
            'direct': direct,
            'bytes_fetched': result.bytes_fetched,
            'read_ns': result.read_ns,
            'decode_ns': result.decode_ns,
        }

    def cancel(self):
        """WP-8: signal early cancellation so queued-but-unstarted decode tasks
        bail before doing IO/decode. Non-blocking; the wait for in-flight tasks
        happens in close(). Idempotent and safe to call before close()."""
        with nogil:
            self.pipeline.cancel()

    def close(self):
        with nogil:
            self.pipeline.wait_shutdown()

    def diagnostics(self):
        cdef int i
        cdef int n_buckets = self.pipeline.http_latency_bucket_count()
        # Histogram as [{"le_ms": upper_bound, "count": n}, ...]; bound 0 = overflow
        # bucket. List of MAPS, not list of tuples — this telemetry is persisted to
        # Firestore, which rejects arrays-of-arrays (nested entities); a map inside
        # an array is allowed.
        cdef list latency_histogram = [
            {"le_ms": self.pipeline.http_latency_bucket_bound_ms(i),
             "count": self.pipeline.http_latency_bucket(i)}
            for i in range(n_buckets)
        ]
        # `bytes_fetched` is the scan's real IO volume. The two ipc_bytes_* counters
        # are NOT: they measure the pool-path handoff strategy, and are both 0 on a
        # direct-path scan by design (WP-6a/WP-6b) — do not read them as IO volume.
        return {
            "spin_iterations": self.pipeline.spin_iterations(),
            "enqueue_count": self.pipeline.enqueue_count(),
            "queue_high_watermark": self.pipeline.queue_high_watermark(),
            "http_request_count": self.pipeline.http_request_count(),
            "http_fetch_ops": self.pipeline.http_fetch_ops(),
            "http_retries": self.pipeline.http_retries(),
            "http_latency_histogram_ms": latency_histogram,
            "worker_blocked_ns": self.pipeline.worker_blocked_ns(),
            "bytes_fetched": self.pipeline.bytes_fetched(),
            "ipc_bytes_serialized": self.pipeline.ipc_bytes_serialized(),
            "ipc_bytes_committed": self.committed_bytes,
            "cancelled_skips": self.pipeline.cancelled_skips(),
            # Fetch-ahead: the depth the pipeline actually runs (0 = off) — the
            # read-back that proves `parquet_io_fetch_ahead` reached the scan —
            # and the compressed bytes it bought that a cancel then discarded.
            "fetch_ahead_depth": self.pipeline.fetch_ahead_depth(),
            "prefetch_discarded_bytes": self.pipeline.prefetch_discarded_bytes(),
            # How this scan's gs:// ranges travel, read back from the pipeline.
            "gcs_transport": "grpc" if self.pipeline.gcs_grpc_connections() > 0 else "rest",
            # This scan's requests: which deadline failed an attempt, the most on
            # the wire at once, and the average (Σ request time / fetch span).
            "http_stalls": self.pipeline.http_stalls(),
            "http_ceiling_timeouts": self.pipeline.http_ceiling_timeouts(),
            "fetch_in_flight_peak": self.pipeline.fetch_in_flight_peak(),
            "request_cap": draken_io_requests_cap(),
            "request_cap_wait_ns": self.pipeline.request_cap_wait_ns(),
            "fetch_in_flight_avg": _in_flight_avg(self.pipeline.fetch_request_ns(),
                                                  self.pipeline.fetch_span_ns()),
            # Memory admission: the process IO budget the pipeline ran under (0 =
            # off), the peak THIS scan held, and how long its tickets waited.
            "memory_budget_bytes": self.pipeline.memory_budget_bytes(),
            "memory_held_high_watermark": self.pipeline.memory_held_high_watermark(),
            "admission_blocked_ns": self.pipeline.admission_blocked_ns(),
            "admission_waits": self.pipeline.admission_waits(),
            # PageIndex page pruning: pages/bytes the ColumnIndex proved could not
            # match a pushed predicate (never decoded, and on a remote path never
            # fetched), row groups where nothing survived, and the index reads.
            "page_index_pages_pruned": self.pipeline.page_index_pages_pruned(),
            # Every column decode's counters, summed over this scan (rugo telemetry.hpp).
            "decode": self.pipeline.decode_stats(),
            "whole_file_mapped_row_groups": self.pipeline.whole_file_mapped_row_groups(),
            "page_index_bytes_pruned": self.pipeline.page_index_bytes_pruned(),
            "page_index_row_groups_pruned": self.pipeline.page_index_row_groups_pruned(),
            "page_index_rows_all_pass": self.pipeline.page_index_rows_all_pass(),
            "page_index_fetches": self.pipeline.page_index_fetches(),
            "page_index_bytes_fetched": self.pipeline.page_index_bytes_fetched(),
            "page_index_gate_declines": self.pipeline.page_index_gate_declines(),
            # C7 chunk cache hits that cost no IO: remote chunks never requested
            # (compressed bytes) and local small chunks never pread.
            "chunk_cache_get_skipped_chunks": self.pipeline.cc_get_skipped_chunks(),
            "chunk_cache_get_skipped_bytes": self.pipeline.cc_get_skipped_bytes(),
            "chunk_cache_pread_skipped_chunks": self.pipeline.cc_pread_skipped_chunks(),
            "chunk_cache_pread_skipped_bytes": self.pipeline.cc_pread_skipped_bytes(),
        }


# Remote footer fetches fail with the C++ HttpError (a std::runtime_error carrying the
# HTTP status). Through the shared `except +` declaration it reaches Python as a bare
# RuntimeError, where the status is lost and the failure is indistinguishable from an
# engine fault. These wrappers catch HttpError ONLY - any other C++ exception still
# propagates through `except +` exactly as before - and report it as a value, so the
# Cython callers raise the typed storage error with an ordinary check. The message is
# HttpError::what(), which names the object and has the URL's query (the presigned
# credential) already redacted.
cdef extern from *:
    """
    #include <string>
    #include <vector>
    #include "filesystem.hpp"
    #include "http_client.hpp"

    namespace opteryx_pool_footer {

    struct FooterFetchOutcome {
        std::vector<rugo::ParquetFooterResult> results;
        bool http_failed = false;
        long http_status = 0;
        std::string message;
    };

    static inline FooterFetchOutcome fetch_footer(const std::string& path, int64_t file_size) {
        FooterFetchOutcome out;
        try {
            out.results.push_back(rugo::FetchParquetFooter(path, file_size));
        } catch (const HttpError& err) {
            out.http_failed = true;
            out.http_status = err.http_status;
            out.message = err.what();
        }
        return out;
    }

    static inline FooterFetchOutcome fetch_footers_many(
            const std::vector<std::string>& paths, const std::vector<int64_t>& sizes,
            const std::string& auth_header) {
        FooterFetchOutcome out;
        try {
            out.results = rugo::FetchParquetFootersMany(paths, sizes, auth_header);
        } catch (const HttpError& err) {
            out.http_failed = true;
            out.http_status = err.http_status;
            out.message = err.what();
        }
        return out;
    }

    }  // namespace opteryx_pool_footer
    """
    cdef cppclass FooterFetchOutcome "opteryx_pool_footer::FooterFetchOutcome":
        vector[ParquetFooterResult] results
        bint http_failed
        long http_status
        string message

    FooterFetchOutcome _fetch_footer_outcome "opteryx_pool_footer::fetch_footer"(
        const string& path, int64_t file_size) except + nogil
    FooterFetchOutcome _fetch_footers_many_outcome "opteryx_pool_footer::fetch_footers_many"(
        const vector[string]& paths, const vector[int64_t]& sizes,
        const string& auth_header) except + nogil


cdef FileStats _parse_footer_nogil(const uint8_t* buf, size_t size) except *:
    """Parse a footer envelope with the GIL released — the thrift walk is pure C++."""
    cdef FileStats fs
    with nogil:
        fs = ReadParquetMetadataFromBuffer(buf, size)
    return move(fs)


cdef int _raise_footer_read_error(const FooterFetchOutcome& outcome) except -1:
    """Raise the typed storage error for a footer fetch that failed over HTTP.

    The native message names the object (bucket and path), which is operational
    detail: it is logged in full and the user-facing text carries only what the
    status says about the cause."""
    _logger.error(
        "Parquet footer fetch failed (HTTP %d): %s",
        outcome.http_status,
        outcome.message.decode("utf-8", "replace"),
    )
    if outcome.http_status in (401, 403):
        cause = "access to the data file was denied"
    elif outcome.http_status == 404:
        cause = "the data file was not found"
    else:
        cause = "the read did not complete"
    raise DatasetDataReadError(
        f"Unable to read a Parquet footer from storage, {cause}. "
        "The cause has been logged."
    )


cdef tuple _read_footer_payload(
    str path,
    int64_t file_size,
    ParquetFooterBytesCache footer_cache,
    str auth_header=None,
    str cache_key=None,
):
    """Fetch the Parquet footer envelope. Pure C++ IO, typed cache.

    `cache_key` keys `footer_cache` (default: `path`) - a versioned file's key
    carries its object version (`_vkey`).

    Returns (envelope_bytes, bytes_fetched). Pass file_size=-1 to auto-detect
    via stat() (local) or HEAD (http/gcs). Pass footer_cache=None to bypass
    the cache.

    `auth_header` authenticates a REMOTE fetch for a filesystem that does not
    pre-sign (`_native_auth_header`). The single-file C++ fetch cannot carry a
    header, so a remote read with one goes through the batch fetch as a batch of
    one; without it an evicted footer is re-read anonymously and a private bucket
    answers 403.
    """
    cdef ParquetFooterResult result
    cdef size_t env_sz
    cdef const uint8_t* env_ptr
    cdef bytes envelope
    cdef FooterFetchOutcome outcome
    cdef vector[string] cpp_paths
    cdef vector[int64_t] cpp_sizes
    cdef string cpp_auth
    cdef string cpp_path

    if cache_key is None:
        cache_key = path
    if footer_cache is not None:
        cached = footer_cache.get(cache_key)
        if cached is not None:
            return cached, 0

    if auth_header and _is_remote_url(path):
        cpp_paths.push_back(path.encode("utf-8"))
        cpp_sizes.push_back(file_size)
        cpp_auth = auth_header.encode("utf-8")
        with nogil:
            outcome = _fetch_footers_many_outcome(cpp_paths, cpp_sizes, cpp_auth)
    else:
        cpp_path = path.encode("utf-8")
        with nogil:
            outcome = _fetch_footer_outcome(cpp_path, file_size)
    if outcome.http_failed:
        _raise_footer_read_error(outcome)
    result = outcome.results[0]

    env_sz = result.envelope.size()
    env_ptr = result.envelope.data()
    envelope = env_ptr[:env_sz]

    if footer_cache is not None:
        footer_cache.put(cache_key, envelope)

    return envelope, result.bytes_fetched


cdef list _fetch_footers_many(list urls, list sizes, str auth_header=None):
    """Concurrently fetch footer envelopes for many remote files (one get_many
    batch in C++). `urls` are the already-rewritten fetch URLs; `sizes` are the
    known file sizes (no per-file HEAD). Returns envelopes (bytes) in input order.

    `auth_header` authenticates the fetch when the caller did NOT pre-sign the
    URLs. Exactly one of the two supplies the credential: a signed URL carries it
    in the query string, an unsigned one needs the header. Neither yields an
    anonymous request and a 403 on a private bucket.
    """
    cdef vector[string] cpp_paths
    cdef vector[int64_t] cpp_sizes
    cdef string cpp_auth = (auth_header or "").encode("utf-8")
    cdef Py_ssize_t i, n = len(urls)
    cdef str url
    cpp_paths.reserve(n)
    cpp_sizes.reserve(n)
    for i in range(n):
        url = urls[i]
        cpp_paths.push_back(url.encode("utf-8"))
        cpp_sizes.push_back(<int64_t>sizes[i])

    cdef FooterFetchOutcome outcome
    with nogil:
        outcome = _fetch_footers_many_outcome(cpp_paths, cpp_sizes, cpp_auth)
    if outcome.http_failed:
        _raise_footer_read_error(outcome)
    cdef vector[ParquetFooterResult] results
    results.swap(outcome.results)

    cdef list out = []
    cdef size_t k
    cdef const uint8_t* env_ptr
    cdef size_t env_sz
    for k in range(results.size()):
        env_sz = results[k].envelope.size()
        env_ptr = results[k].envelope.data()
        out.append(env_ptr[:env_sz])
    return out


cpdef dict fetch_column_chunk_info(
    str path,
    int rg_idx,
    list column_names,
    ParquetFooterBytesCache footer_bytes_cache = None,
):
    """Return decode metadata for the requested columns in one row group.

    Returns {col_name: col_info_dict} containing only the fields needed to
    read and decode column chunks (offsets, sizes, codec, encodings, levels,
    type info).  Only requested columns are decoded — no Python objects created
    for the rest of the schema.
    """
    cdef bytes envelope
    cdef const uint8_t* buf_ptr
    cdef size_t buf_size
    cdef ParquetFooterRef footer
    cdef const FileStats* fsp        # held alive by `footer` for this call
    cdef size_t rg_count, col_count, col_i
    cdef str col_name

    cdef uint64_t epoch = _PARSED_FOOTER_CACHE.new_epoch()
    footer = _PARSED_FOOTER_CACHE.get(path, epoch)
    if footer.get() == NULL:
        envelope, _ = _read_footer_payload(path, -1, footer_bytes_cache)
        buf_ptr = <const uint8_t*>envelope
        buf_size = <size_t>len(envelope)
        footer = _PARSED_FOOTER_CACHE.put(path, _parse_footer_nogil(buf_ptr, buf_size), epoch)
    fsp = footer.get()

    rg_count = fsp.row_groups.size()
    if rg_idx < 0 or <size_t>rg_idx >= rg_count:
        raise IndexError(
            f"Row group {rg_idx} out of range [0, {rg_count})"
        )

    requested = set(column_names)
    cdef dict result = {}
    col_count = fsp.row_groups[rg_idx].columns.size()
    for col_i in range(col_count):
        col = fsp.row_groups[rg_idx].columns[col_i]
        col_name = col.name.decode("utf-8")
        # Use display name (top-level) for lookup — matches schema_columns naming.
        dot = col_name.find(".")
        display = col_name[:dot] if dot >= 0 else col_name
        if display not in requested:
            continue
        if display in result:
            raise ValueError(
                f"Column '{display}' has more than one leaf ('{col_name}' is another); chunk info "
                f"describes one column chunk, so a struct or VARIANT column cannot be fetched by its top-level name"
            )
        encodings_list = [
            EncodingToString(enc).decode("utf-8")
            for enc in col.encodings
        ]
        codec_str = CompressionCodecToString(col.codec).decode("utf-8") if col.codec >= 0 else None
        result[display] = {
            "name":                  display,
            "physical_type":         col.physical_type.decode("utf-8"),
            "logical_type":          col.logical_type.decode("utf-8") if col.logical_type.size() > 0 else "",
            "data_page_offset":      col.data_page_offset      if col.data_page_offset >= 0      else None,
            "dictionary_page_offset":col.dictionary_page_offset if col.dictionary_page_offset >= 0 else None,
            "total_compressed_size": col.total_compressed_size  if col.total_compressed_size >= 0  else None,
            "compression_codec":     codec_str,
            "encodings":             encodings_list,
            "max_definition_level":  col.max_definition_level  if col.max_definition_level >= 0  else None,
            "max_repetition_level":  col.max_repetition_level  if col.max_repetition_level >= 0  else None,
            # Per-depth list level thresholds. Must ride this dict: the decoder
            # cannot re-derive them (only the schema walk sees the per-node
            # repetition types) and without them a LIST column is undecodable.
            # Empty list for a non-list column.
            "list_def_thresholds":   [t for t in col.list_def_thresholds],
            "type_length":           col.type_length            if col.type_length > 0             else None,
            "num_values":            col.num_values             if col.num_values >= 0             else None,
        }

    return result


cdef inline bint _is_local_path(str path):
    """True for filesystem paths the C++ bloom probe (ifstream) can open."""
    return not (path.startswith("gs://") or path.startswith("s3://")
                or path.startswith("http://") or path.startswith("https://")
                or path.startswith("file://"))


cdef bint _bloom_value_bytes(const string& physical_type, object value, string* out):
    """Encode a predicate literal into the exact PLAIN bytes the writer hashed
    into the bloom filter for this physical type. Returns False (=> skip the
    bloom probe) for any type/value we can't encode byte-identically — never
    guess, a wrong encoding would prune live rows.

    Matches _parquet_writer.hpp bloom_hashes: int32=4 LE, int64=8 LE,
    byte_array=raw value bytes (no length prefix)."""
    cdef bytes b
    # bool is an int subclass but boolean columns are never bloom-filtered.
    if isinstance(value, bool):
        return False
    if physical_type == b"byte_array":
        if isinstance(value, str):
            b = (<str>value).encode("utf-8")
        elif isinstance(value, (bytes, bytearray)):
            b = bytes(value)
        else:
            return False
    elif physical_type == b"int64":
        if not isinstance(value, int):
            return False
        try:
            b = struct.pack("<q", value)
        except (struct.error, OverflowError):
            return False
    elif physical_type == b"int32":
        if not isinstance(value, int):
            return False
        try:
            b = struct.pack("<i", value)
        except (struct.error, OverflowError):
            return False
    else:
        # int96/float/double/fixed_len_byte_array(decimal): not wired yet.
        return False
    out[0] = <string>b
    return True


cdef tuple _bloom_needles(const string& physical_type, object op, object value):
    """The PLAIN-encoded needles a bloom probe for (op, value) tests, or None when
    no probe applies: the op is not Eq/InList, or a candidate cannot be encoded
    byte-identically (it could then never be proven absent)."""
    cdef string vbytes
    if op == "Eq":
        if not _bloom_value_bytes(physical_type, value, &vbytes):
            return None
        return (<bytes>vbytes,)
    if op == "InList":
        needles = []
        for v in value:
            if not _bloom_value_bytes(physical_type, v, &vbytes):
                return None
            needles.append(<bytes>vbytes)
        return tuple(needles)
    return None


cdef bint _bloom_proves_absent(const uint8_t* data, size_t length, tuple needles):
    """True only when the bloom bytes prove EVERY needle absent (safe to prune).
    A probe error fails OPEN (keep the row group) — the contract this check has
    always had: a bloom is an optimisation, and an unreadable one proves nothing."""
    cdef string needle
    for n in needles:
        needle = <bytes>n
        try:
            if TestBloomFilterBytes(data, length, needle):
                return False
        except Exception:
            return False
    return True


cdef tuple _bloom_coalesce_policy(object coalesce_tuning):
    """(waste_ratio, max_bytes) bloom reads coalesce under: the scan's resolved
    coalesce tuning when the caller resolved one (io_tuning.resolve_coalesce_tuning),
    else the configured parquet defaults — the same two values that tuning resolves
    from when nothing overrides them."""
    if coalesce_tuning is not None:
        return (float(coalesce_tuning[0]), int(coalesce_tuning[1]))
    return (float(_config.PARQUET_IO_COALESCE_WASTE_RATIO), int(_config.PARQUET_IO_COALESCE_MAX_BYTES))


cdef class _PrunePredicates:
    """A scan's pushed predicates prepared ONCE for `_prune_row_groups`: the
    column name as UTF-8 bytes, the operator code and the value, in predicate
    order. Every file of the scan used to rebuild them."""
    cdef list predicates
    cdef vector[string] pcols
    cdef vector[int] pops
    cdef list pvals
    # Per predicate: its column is a VARIANT path (`->` in the name), resolved per file to its
    # destination leaf chunk by path_dest_chunks (docs/parquet_variant_path_read_design.md §6b).
    cdef vector[bint] ppath


cdef _PrunePredicates _prepare_prune_predicates(list predicates):
    cdef _PrunePredicates pp = _PrunePredicates()
    pp.predicates = predicates
    pp.pvals = []
    for pred in predicates:
        col_name, op, value = pred
        pp.pcols.push_back(col_name.encode('utf-8'))   # str names from the binder
        pp.pops.push_back(_pred_op_code(op))
        pp.pvals.append(value)
        pp.ppath.push_back("->" in col_name)
    return pp


cdef list _prune_row_groups(const FileStats& fs, _PrunePredicates pp, str bloom_path,
                            double waste_ratio, int64_t max_bytes):
    """Indices of `fs`'s row groups that hold rows and survive the pushed `predicates`.

    A row group with num_rows == 0 is never kept: its column chunks may carry no
    data page at all (BigQuery exports write a lone empty dictionary page), so
    handing one to the decoder walks off the end of the chunk.

    Min/max first (`_rg_passes_predicates_native`), then bloom membership for the
    Eq/InList predicates — but only on the row groups min/max kept, and with the
    file's bloom bytes READ ONCE for all of them: every needed bloom's range is
    gathered, coalesced under the same (waste_ratio, max_bytes) rule the parquet
    IO pipeline coalesces with, and fetched with one descriptor and one pread per
    coalesced run. A grouped (column-major) file keeps a column's blooms for every
    row group contiguous in its tail, so that is one read per predicate column.
    It used to be one file open + read per (row group, predicate).

    `bloom_path` is the LOCAL path to read blooms from, or None (remote) to prune
    on min/max only. A bloom whose length the footer does not record cannot be
    planned into a range read; it is probed on its own through TestBloomFilter,
    which parses the header to find its extent."""
    cdef size_t rg_i, ci, pi, n_rg = fs.row_groups.size()
    cdef list keep = []
    cdef list predicates = pp.predicates
    # Each predicate's column chunk, and the statistic decode it needs, resolved ONCE
    # per file: the parquet spec lists every row group's column chunks in the
    # schema's leaf order, so row group 0's index is every row group's (the test
    # checks the name per row group and raises if a file breaks that). -1 = the
    # file holds no such column, which tests nothing — as the name scan did.
    cdef vector[Py_ssize_t] pidx
    cdef vector[Py_ssize_t] pguard
    cdef vector[string] pchunk
    cdef vector[int] pkind
    cdef const RowGroupStats* rg0
    cdef int64_t leaf_ci, value_ci
    if predicates and n_rg > 0:
        rg0 = &fs.row_groups[0]
        for pi in range(pp.pcols.size()):
            pidx.push_back(-1)
            pguard.push_back(-1)
            pchunk.push_back(pp.pcols[pi])
            pkind.push_back(_SK_DECODE_VALUE)
            if pp.ppath[pi]:
                # A path is tested on its destination leaf's statistics, and only in a row
                # group where its field's `value` chunk holds nothing (pguard).
                if (path_dest_chunks(fs, pp.pcols[pi], leaf_ci, value_ci)
                        and <size_t>leaf_ci < rg0.columns.size()):
                    pidx[pi] = <Py_ssize_t>leaf_ci
                    pguard[pi] = <Py_ssize_t>value_ci
                    pchunk[pi] = rg0.columns[<size_t>leaf_ci].name
                    pkind[pi] = _stat_kind(rg0.columns[<size_t>leaf_ci])
                continue
            for ci in range(rg0.columns.size()):
                if rg0.columns[ci].name == pp.pcols[pi]:
                    pidx[pi] = <Py_ssize_t>ci
                    pkind[pi] = _stat_kind(rg0.columns[ci])
                    break
    for rg_i in range(n_rg):
        if fs.row_groups[rg_i].num_rows == 0:
            continue
        if not predicates:
            keep.append(rg_i)
            continue
        if _rg_passes_predicates_native(fs.row_groups[rg_i], pchunk, pidx, pguard, pkind,
                                        pp.pops, pp.pvals):
            keep.append(rg_i)
    if bloom_path is None or not keep or not predicates:
        return keep

    cdef list probes, unsized
    cdef Py_ssize_t pos
    probes, unsized = _bloom_probe_list(fs, keep, predicates)
    if not probes and not unsized:
        return keep

    cdef bytearray dropped = bytearray(len(keep))
    cdef list runs = _coalesce_bloom_ranges(
        sorted({(p[1], p[2]) for p in probes}), waste_ratio, max_bytes)
    cdef list run_bytes = _pread_runs(bloom_path, runs)
    cdef Py_ssize_t r
    cdef int64_t off, length, run_start
    cdef const uint8_t* base
    for pos, off, length, needles in probes:
        if dropped[pos]:
            continue
        r = _run_index(runs, off)
        run_start = runs[r][0]
        base = <const uint8_t*>(<bytes>run_bytes[r])
        if _bloom_proves_absent(base + (off - run_start), <size_t>length, needles):
            dropped[pos] = 1
    cdef string path_b
    cdef string needle
    if unsized:
        path_b = bloom_path.encode('utf-8')
        for pos, off, needles in unsized:
            if dropped[pos]:
                continue
            absent = True
            for n in needles:
                needle = <bytes>n
                try:
                    if TestBloomFilter(path_b, off, -1, needle):
                        absent = False
                        break
                except Exception:
                    absent = False
                    break
            if absent:
                dropped[pos] = 1
    return [keep[pos] for pos in range(len(keep)) if not dropped[pos]]


cdef tuple _bloom_probe_list(const FileStats& fs, list keep, list predicates):
    """The bloom tests the Eq/InList `predicates` ask of `fs`'s `keep` row groups:
    (sized, unsized) — sized = [(keep position, offset, length, needles)], unsized =
    [(keep position, offset, needles)] for a bloom whose length the footer omits.
    A column without a bloom, or a literal that cannot be encoded byte-identically
    (`_bloom_needles`), contributes no test."""
    cdef const RowGroupStats* rgp
    cdef const ColumnStats* csp
    cdef string col_str
    cdef size_t ci
    cdef Py_ssize_t pos
    cdef list probes = []
    cdef list unsized = []
    for pred in predicates:
        col_name, op, value = pred
        if op != "Eq" and op != "InList":
            continue
        col_str = col_name.encode('utf-8')
        for pos in range(len(keep)):
            rgp = &fs.row_groups[<size_t>keep[pos]]
            for ci in range(rgp.columns.size()):
                csp = &rgp.columns[ci]
                if csp.name != col_str:
                    continue
                if csp.bloom_offset >= 0:
                    needles = _bloom_needles(csp.physical_type, op, value)
                    if needles is not None:
                        if csp.bloom_length > 0:
                            probes.append((pos, csp.bloom_offset, csp.bloom_length, needles))
                        else:
                            unsized.append((pos, csp.bloom_offset, needles))
                break
    return probes, unsized


# Remote bloom membership (docs/PARQUET_WRITE_FOR_READ_SPEED.md §3.3b): a REMOTE
# file's bloom bytes are read by the native scan in its first fetch round, so the
# only cost they add is their own bytes, competing with the data for bandwidth —
# never a serial round trip. This caps that cost: a file's blooms are read only
# when their bytes are at most this fraction of the projected chunk bytes of the
# row groups they guard, i.e. a bloom that rejects nothing costs at most a
# quarter more bytes. MEASURED on ClickBench hits (64k row groups, blocks of 4):
# the Q20 UserID point lookup — 834 row groups after min/max, 6 after the bloom
# — sits at 0.150 per file at the median and 0.189 at the maximum; the CounterID
# / flag predicates of Q37-Q43, which reject nothing, at 0.000-0.154.
cdef double _REMOTE_BLOOM_MAX_COST_RATIO = 0.25

# The per-scan cap on planned remote bloom bytes (config.REMOTE_BLOOM_ROUND_PERCENT); 0 = uncapped.
from opteryx.compiled.platform import cgroup_memory_limit_bytes as _cgroup_bytes
from opteryx.compiled.platform import physical_memory_total_bytes as _physical_bytes

cdef int64_t _REMOTE_BLOOM_ROUND_MAX_BYTES = (
    (_cgroup_bytes() or _physical_bytes()) * _config.REMOTE_BLOOM_ROUND_PERCENT // 100)


def configure_remote_bloom_round(int64_t max_bytes):
    """Set the per-scan cap on planned remote bloom bytes (0 = uncapped); returns the
    previous cap. Import sets it from REMOTE_BLOOM_ROUND_PERCENT; tests pin it."""
    global _REMOTE_BLOOM_ROUND_MAX_BYTES
    previous = _REMOTE_BLOOM_ROUND_MAX_BYTES
    _REMOTE_BLOOM_ROUND_MAX_BYTES = max_bytes
    return previous


cdef list _remote_bloom_probes(const FileStats& fs, list keep, list predicates, set projected):
    """[(row group, offset, length, needles)] the native scan should test for the
    REMOTE file `fs`'s `keep` row groups, or [] when the file's bloom bytes exceed
    _REMOTE_BLOOM_MAX_COST_RATIO x the projected chunk bytes of the row groups they
    test. A bloom the footer does not size cannot be planned into a range read
    and is not tested."""
    if not keep or not predicates:
        return []
    cdef list probes, unsized
    probes, unsized = _bloom_probe_list(fs, keep, predicates)
    if not probes:
        return []
    cdef int64_t bloom_bytes = 0
    cdef int64_t guarded = 0
    cdef const RowGroupStats* rgp
    cdef size_t ci
    for off, length in {(p[1], p[2]) for p in probes}:
        bloom_bytes += length
    for pos in {p[0] for p in probes}:
        rgp = &fs.row_groups[<size_t>keep[pos]]
        for ci in range(rgp.columns.size()):
            if <bytes>rgp.columns[ci].name in projected and rgp.columns[ci].total_compressed_size > 0:
                guarded += rgp.columns[ci].total_compressed_size
    if bloom_bytes > _REMOTE_BLOOM_MAX_COST_RATIO * guarded:
        return []
    return [(keep[p[0]], p[1], p[2], p[3]) for p in probes]


cdef list _coalesce_bloom_ranges(list ranges, double waste_ratio, int64_t max_bytes):
    """Sorted, distinct (offset, length) ranges merged into [start, end) runs: a run
    grows while its cumulative gap bytes stay <= waste_ratio * its useful bytes and
    its span stays <= max_bytes (0 = uncapped) — the parquet IO pipeline's rule.
    Touching or overlapping ranges always merge (their gap is zero)."""
    cdef list runs = []
    cdef int64_t start, end, useful, gaps, off, length, gap, new_end
    if not ranges:
        return runs
    start, length = ranges[0]
    end = start + length
    useful = length
    gaps = 0
    for off, length in ranges[1:]:
        new_end = max(end, off + length)
        gap = off - end if off > end else 0
        if gap == 0 or (
            gaps + gap <= waste_ratio * (useful + length)
            and (max_bytes == 0 or new_end - start <= max_bytes)
        ):
            gaps += gap
            useful += length
            end = new_end
            continue
        runs.append((start, end))
        start = off
        end = off + length
        useful = length
        gaps = 0
    runs.append((start, end))
    return runs


cdef Py_ssize_t _run_index(list runs, int64_t offset):
    """Index of the run holding `offset` (runs are sorted and disjoint)."""
    cdef Py_ssize_t lo = 0, hi = len(runs) - 1, mid
    while lo < hi:
        mid = (lo + hi + 1) >> 1
        if runs[mid][0] <= offset:
            lo = mid
        else:
            hi = mid - 1
    return lo


cdef list _pread_runs(str path, list runs):
    """Read every [start, end) run of the local file `path` through ONE descriptor.
    A short read or an unopenable file raises: the scan is about to read this file,
    so a failure here is the scan failing early, not a pruning miss."""
    cdef bytes p = path.encode('utf-8')
    cdef const char* cpath = p
    cdef int fd
    cdef list out = []
    cdef bytearray buf
    cdef int64_t start, end, got, n
    cdef char* dst
    with nogil:
        fd = posix_open(cpath, O_RDONLY)
    if fd < 0:
        raise DatasetDataReadError(f"Unable to open '{path}' to read its bloom filters")
    try:
        for start, end in runs:
            buf = bytearray(end - start)
            dst = buf
            got = 0
            while got < end - start:
                with nogil:
                    n = pread(fd, dst + got, <size_t>(end - start - got), <off_t>(start + got))
                if n <= 0:
                    raise DatasetDataReadError(
                        f"Short read of bloom filters in '{path}' at offset {start + got}"
                    )
                got += n
            out.append(bytes(buf))
    finally:
        posix_close(fd)
    return out


# ---- row-group pruning: statistic decode without the Python decoder -------------------
# `_rg_passes_predicates_native` runs once per row group per pushed predicate on EVERY
# query, over cached immutable footers. It used to hand each min and max to rugo's
# `decode_value`, which converts three std::strings to Python strings and runs
# struct.unpack — the larger part of ~1 µs per row group (ClickBench Q01: 1,091 row
# groups, 1.4 ms of plan time, 2026-10-18). For the fixed-width physical types below
# the statistic is decoded here instead, into the SAME Python object decode_value
# returns (int / float / bool), so every comparison that follows is unchanged. Every
# other column — a DECIMAL annotation, byte arrays, int96, a statistic whose byte
# length is not the type's width, a non-ASCII annotation — goes to decode_value
# exactly as before.
cdef string _PT_INT32 = b"int32"
cdef string _PT_INT64 = b"int64"
cdef string _PT_FLOAT32 = b"float32"
cdef string _PT_FLOAT64 = b"float64"
cdef string _PT_BOOLEAN = b"boolean"
cdef string _LT_DECIMAL = b"decimal("
cdef string _LT_UINT = b"uint"

cdef enum:
    _SK_DECODE_VALUE = 0    # rugo's decode_value decides
    _SK_I32 = 1
    _SK_U32 = 2
    _SK_I64 = 3
    _SK_U64 = 4
    _SK_F32 = 5
    _SK_F64 = 6
    _SK_BOOL = 7


cdef int _stat_kind(const ColumnStats& c) noexcept:
    """Which decode `decode_value` would perform for this column's statistics, for
    the fixed-width physical types; _SK_DECODE_VALUE for everything else. Mirrors its
    dispatch: a "decimal(" annotation wins over the physical type, and an int column
    is unsigned when the INNERMOST "uint" in the annotation is followed by a digit
    (decode_value's rfind rule, E33)."""
    cdef const string* lt = &c.logical_type
    cdef size_t i, pos
    cdef size_t n = lt.size()
    cdef bint unsigned_int
    for i in range(n):
        if <unsigned char>deref(lt)[i] >= 128:
            return _SK_DECODE_VALUE     # decode_value indexes the DECODED str; keep it
    if lt.rfind(_LT_DECIMAL, 0) == 0:          # starts with "decimal("
        return _SK_DECODE_VALUE
    pos = lt.rfind(_LT_UINT)
    unsigned_int = (
        pos != <size_t>-1
        and pos + 4 < n
        and <unsigned char>deref(lt)[pos + 4] >= 48       # '0'
        and <unsigned char>deref(lt)[pos + 4] <= 57       # '9'
    )
    if c.physical_type == _PT_INT32:
        return _SK_U32 if unsigned_int else _SK_I32
    if c.physical_type == _PT_INT64:
        return _SK_U64 if unsigned_int else _SK_I64
    if c.physical_type == _PT_FLOAT32:
        return _SK_F32
    if c.physical_type == _PT_FLOAT64:
        return _SK_F64
    if c.physical_type == _PT_BOOLEAN:
        return _SK_BOOL
    return _SK_DECODE_VALUE


cdef inline uint32_t _le32(const string& raw) noexcept:
    cdef const unsigned char* p = <const unsigned char*>raw.data()
    return ((<uint32_t>p[0]) | ((<uint32_t>p[1]) << 8) |
            ((<uint32_t>p[2]) << 16) | ((<uint32_t>p[3]) << 24))


cdef inline uint64_t _le64(const string& raw) noexcept:
    cdef const unsigned char* p = <const unsigned char*>raw.data()
    cdef uint64_t v = 0
    cdef int k
    for k in range(7, -1, -1):
        v = (v << 8) | (<uint64_t>p[k])
    return v


cdef object _stat_value(int kind, const ColumnStats& c, const string& raw):
    """`decode_value(c.physical_type, c.logical_type, raw, False)`, decoded here for
    the fixed-width kinds (little-endian, as struct "<i"/"<I"/"<q"/"<Q"/"<f"/"<d"
    read it) when `raw` has exactly the type's width; otherwise decode_value itself."""
    cdef size_t n = raw.size()
    cdef uint32_t u32
    cdef uint64_t u64
    cdef float f32
    cdef double f64
    if kind == _SK_I32 and n == 4:
        return <int32_t>_le32(raw)
    if kind == _SK_U32 and n == 4:
        return _le32(raw)
    if kind == _SK_I64 and n == 8:
        return <int64_t>_le64(raw)
    if kind == _SK_U64 and n == 8:
        return _le64(raw)
    if kind == _SK_F32 and n == 4:
        u32 = _le32(raw)
        memcpy(&f32, &u32, 4)
        return <double>f32
    if kind == _SK_F64 and n == 8:
        u64 = _le64(raw)
        memcpy(&f64, &u64, 8)
        return f64
    if kind == _SK_BOOL and n >= 1:
        return True if raw[0] != 0 else False
    return _decode_value_c(c.physical_type, c.logical_type, raw, False)


# Predicate operator codes for `_rg_passes_predicates_native`, resolved once per
# `_prune_row_groups` call with the same `==` tests the per-row-group chain used.
cdef enum:
    _OP_OTHER = 0
    _OP_EQ = 1
    _OP_NOT_EQ = 2
    _OP_GT = 3
    _OP_GT_EQ = 4
    _OP_LT = 5
    _OP_LT_EQ = 6
    _OP_IN_LIST = 7
    _OP_NOT_IN_LIST = 8


cdef int _pred_op_code(object op):
    if op == "Eq":
        return _OP_EQ
    if op == "NotEq":
        return _OP_NOT_EQ
    if op == "Gt":
        return _OP_GT
    if op == "GtEq":
        return _OP_GT_EQ
    if op == "Lt":
        return _OP_LT
    if op == "LtEq":
        return _OP_LT_EQ
    if op == "InList":
        return _OP_IN_LIST
    if op == "NotInList":
        return _OP_NOT_IN_LIST
    return _OP_OTHER


cdef bint _rg_passes_predicates_native(const RowGroupStats& rg, const vector[string]& pcols,
                                       const vector[Py_ssize_t]& pidx, const vector[Py_ssize_t]& pguard,
                                       const vector[int]& pkind,
                                       const vector[int]& pops, list pvals):
    """Evaluate AND-combined predicates against RowGroupStats min/max without
    materialising a Python dict. Bloom membership is NOT tested here — it needs
    the file's bloom bytes, which `_prune_row_groups` reads once per file for
    every row group this test keeps.

    The predicates arrive PREPARED (column name as UTF-8 bytes, operator code,
    value) once per scan, and with each one's chunk index and statistic decode
    resolved once per file by `_prune_row_groups` (-1 = the file has no such
    column: nothing to test).

    Every test below assumes the row group's values lie in [min_val, max_val].
    That is FALSE for a float column holding a NaN — Parquet keeps NaN out of
    min/max while draken ranks it above every value — so the (column, op) pairs
    it would break are refused upstream by `predicates._nan_invisible_to_bounds`
    and never appear in `predicates`. Do not "restore" the missing pruning here:
    the rule lives at extraction precisely so this function and its Python twin
    (`predicates._can_prune_rowgroup`) cannot drift apart."""
    cdef size_t i, pi
    cdef int op, kind
    cdef object min_val, max_val, value

    for pi in range(pcols.size()):
        if pidx[pi] < 0:
            continue
        # A path's leaf speaks for it only where its field's `value` chunk holds nothing.
        if pguard[pi] >= 0 and (<size_t>pguard[pi] >= rg.columns.size()
                                or not chunk_holds_nothing(rg.columns[<size_t>pguard[pi]])):
            continue
        i = <size_t>pidx[pi]
        if i >= rg.columns.size() or rg.columns[i].name != pcols[pi]:
            raise ValueError(
                "parquet row group lists its column chunks in a different order from "
                "row group 0 (column " + pcols[pi].decode("utf-8", "replace") + ")")
        op = pops[pi]
        value = pvals[pi]
        kind = pkind[pi]
        min_val = _stat_value(kind, rg.columns[i], rg.columns[i].min) \
            if rg.columns[i].has_min else None
        max_val = _stat_value(kind, rg.columns[i], rg.columns[i].max) \
            if rg.columns[i].has_max else None
        if min_val is not None and max_val is not None:
            try:
                if op == _OP_EQ:
                    if value < min_val or value > max_val:
                        return False
                elif op == _OP_NOT_EQ:
                    if min_val == max_val == value:
                        return False
                elif op == _OP_GT:
                    if max_val <= value:
                        return False
                elif op == _OP_GT_EQ:
                    if max_val < value:
                        return False
                elif op == _OP_LT:
                    if min_val >= value:
                        return False
                elif op == _OP_LT_EQ:
                    if min_val > value:
                        return False
                elif op == _OP_IN_LIST:
                    # Prune only when no candidate value falls in [min, max].
                    # Mirrors predicates._can_prune_rowgroup; an empty list
                    # matches nothing so any() is False -> prune.
                    if not any(min_val <= v <= max_val for v in value):
                        return False
                elif op == _OP_NOT_IN_LIST:
                    # Prune only when the whole group is a single excluded value.
                    if min_val == max_val and min_val in value:
                        return False
            except TypeError:
                pass
    return True


cdef class IpcRowGroupSource:
    """Native single-pass row-group driver: owns the C++ pipeline lifecycle and
    feeds decoded row groups one at a time WITHOUT a Python generator frame.

    ``open_ipc_source`` does the once-per-scan planning (footer fetch, work-item
    pruning, pool sizing); ``next_vectors`` submits the bounded in-flight window
    and blocks (GIL released) for the next decoded row group, returning a tuple
    ``(vectors, bytes_fetched, read_ns, decode_ns, path, rg_idx)`` in submission
    order. All ``MorselRef`` / C++ handling stays inside this module.

    Thread-safe concurrent pull (M4 / no-GIL target): a native ``std::mutex``
    guards the cursor (``next_to_submit`` / ``results_received``). The claim
    (advance the submit window + take one result slot) runs under the lock; the
    actual work submission and the blocking decode wait run OUTSIDE the lock — so
    the lock is never held across a GIL-releasing region (no GIL/mutex inversion
    while a GIL still exists) and N threads decode/assemble in parallel. Per-row
    telemetry is RETURNED, never stored on the instance, so concurrent callers
    can't clobber each other's values. The bounded window keeps peak pool
    occupancy ~ ``in_flight_limit`` row groups plus the few in-flight per thread.
    """

    cdef CppIOPipeline pipeline
    cdef list work_items                 # [(path, rg_idx)]
    cdef list column_names               # str, submission order
    cdef list column_names_bytes         # bytes, for name-keyed callers
    cdef list column_null_fillers        # per-column callable n->Vector (schema-evolution NULL-fill); None = untyped
    cdef dict column_string_types        # bytes name -> declared DrakenType (VARCHAR/NVARCHAR/VARBINARY); None = all VARCHAR
    cdef ParquetFooterMap* footer_map
    cdef object prefetched_footers
    cdef dict orig_to_cpp
    cdef dict cpp_to_orig
    cdef int in_flight_limit
    cdef int n_items
    cdef int next_to_submit
    cdef int results_received
    cdef bint _closed
    cdef list masks                      # pass-2: bit-packed survival mask per work item (else None)
    # Fetch-block id per work item (parallel to work_items): consecutive items
    # with the same path and id are one pipeline submission, fetched together.
    # Inferred per file from the footer's chunk offsets (infer_fetch_blocks);
    # an item whose footer is only held as a Python dict (prefetched_footers)
    # is its own block. Filled by _assign_blocks once work_items is final.
    cdef list block_ids
    cdef cpp_mutex* _mtx                  # guards the cursor under concurrent pull
    # Footer cache visibility for this scan's telemetry (see `diagnostics`).
    # -1 means "not applicable to this scan" — distinct from 0, which means "applicable,
    # and the count really was zero". A caller must not conflate the two.
    #
    # `footer_cache_*` covers the shared (remote) tier and is -1 only when this scan had
    # no footer to fetch at all; a scan that needed one with no tier configured reports
    # it as a miss, so a mis-set OPTERYX_FOOTER_CACHE_LOCATION shows up as 0 hits rather
    # than as silence indistinguishable from "the tier wasn't needed".
    # `footer_process_cache_hits` covers the in-process caches, which sit IN FRONT of the
    # remote tier: a footer they serve never becomes a remote candidate, so the remote
    # pair is legitimately absent on a warm process. Without this counter that absence is
    # unreadable — it looks the same as a tier that was never wired up.
    cdef int footer_cache_hits
    cdef int footer_cache_misses
    cdef int footer_process_cache_hits
    # Footers served from the local disk tier, which sits between the in-process caches
    # and the remote tier; -1 when no disk tier is configured or nothing reached it.
    cdef int footer_disk_cache_hits
    # Row groups excluded by pushed-predicate min/max + bloom pruning at plan
    # time (open_ipc_source), before any work item is submitted for decode.
    # Stays 0 for a pass-2 source (open_pass2_source) — pass-1 already chose
    # the row groups, so pass-2 does no pruning of its own. `public` so the
    # trampoline scan (parquet_read.pyx, which holds this as `object`) can
    # read it as a plain attribute, same as `n_items`'s `row_group_count`.
    cdef public int pruned_row_group_count

    def __cinit__(self):
        self.footer_map = NULL
        self._closed = False
        self.pipeline = None
        self.column_null_fillers = None
        self.column_string_types = None
        self.next_to_submit = 0
        self.results_received = 0
        self.n_items = 0
        self.in_flight_limit = 0
        self.masks = None
        self.block_ids = None
        self._mtx = new cpp_mutex()
        self.footer_cache_hits = -1
        self.footer_cache_misses = -1
        self.footer_process_cache_hits = -1
        self.footer_disk_cache_hits = -1
        self.pruned_row_group_count = 0

    def __dealloc__(self):
        if self.footer_map != NULL:
            del self.footer_map
            self.footer_map = NULL
        if self._mtx != NULL:
            del self._mtx
            self._mtx = NULL

    def diagnostics(self):
        """IO-pipeline counters (GCS/HTTP request count, retries, latency
        histogram, worker_blocked_ns) for this trampoline scan — the same surface
        NativeScanPlan.diagnostics() exposes on the native path. Returns {} once the
        pipeline is gone. Read BEFORE close() drops the pipeline reference.

        Includes `footer_cache_hits`/`footer_cache_misses` — how many of this scan's
        remote-file footers came from the shared Valkey tier versus origin — whenever
        this scan had a footer to fetch at all. A scan that needed one with no tier
        configured reports every footer as a miss: "configured but cold" and "never
        wired up" must not both be silent. Omitted only when there was nothing to
        fetch (all files local, prefetched, or served in-process), so a caller cannot
        mistake "not applicable" for "always misses".

        Includes `footer_process_cache_hits` — footers served from the in-process
        caches, which sit in front of the remote tier — whenever this scan considered
        a remote-scheme file. This is what makes an absent `footer_cache_*` pair
        readable: a non-zero count beside it means the tier was not needed (a warm
        process already held the footers), not that it failed."""
        if self.pipeline is None:
            return {}
        diag = self.pipeline.diagnostics()
        if self.footer_process_cache_hits >= 0:
            diag["footer_process_cache_hits"] = self.footer_process_cache_hits
        if self.footer_disk_cache_hits >= 0:
            diag["footer_disk_cache_hits"] = self.footer_disk_cache_hits
        if self.footer_cache_hits >= 0:
            diag["footer_cache_hits"] = self.footer_cache_hits
            diag["footer_cache_misses"] = self.footer_cache_misses
        return diag

    cdef void _assign_blocks(self):
        """Fetch-block id for every work item — see `block_ids`."""
        cdef dict per_file = {}
        cdef vector[string] names
        cdef vector[int32_t] ids
        cdef string path_bytes_cpp
        cdef Py_ssize_t i
        cdef object path
        for c in self.column_names:
            names.push_back(c.encode('utf-8'))
        self.block_ids = [0] * len(self.work_items)
        for i in range(len(self.work_items)):
            path = self.work_items[i][0]
            if self.prefetched_footers and path in self.prefetched_footers:
                self.block_ids[i] = -1 - i          # dict-held footer: its own block
                continue
            if path not in per_file:
                path_bytes_cpp = path.encode('utf-8')
                ids = ParquetIOPipeline.infer_fetch_blocks(deref(self.footer_map[0][path_bytes_cpp]), names)
                per_file[path] = [ids[k] for k in range(ids.size())]
            self.block_ids[i] = per_file[path][self.work_items[i][1]]

    cdef bint _same_block(self, int a, int b):
        return (self.work_items[a][0] == self.work_items[b][0] and
                self.block_ids[a] == self.block_ids[b])

    cdef void _submit_span(self, int first, int last):
        """Submit work items [first, last) — consecutive members of one fetch
        block — as one pipeline submission (fetched together, decoded per row
        group). Called OUTSIDE the cursor lock, like _submit_one."""
        cdef object path = self.work_items[first][0]
        cdef str cpp_path = self.orig_to_cpp.get(path, path)
        cdef string path_bytes_cpp
        cdef int idx
        if last - first == 1 or (self.prefetched_footers and path in self.prefetched_footers):
            for idx in range(first, last):
                self._submit_one(idx)
            return
        path_bytes_cpp = path.encode('utf-8')
        self.pipeline.submit_block_native(
            cpp_path, self.footer_map[0][path_bytes_cpp].get(),
            [self.work_items[idx][1] for idx in range(first, last)],
            self.column_names,
            None if self.masks is None else [self.masks[idx] for idx in range(first, last)])

    cdef void _submit_one(self, int idx):
        """Submit one work item to the C++ pipeline. Called OUTSIDE the cursor
        lock — the pipeline's work queue is itself thread-safe and the footer map
        is read-only after open(), so disjoint claimed ranges submit safely in
        parallel."""
        cdef object path = self.work_items[idx][0]
        cdef int rg_idx = self.work_items[idx][1]
        cdef str cpp_path = self.orig_to_cpp.get(path, path)
        cdef string path_bytes_cpp
        cdef const RowGroupStats* rg_ptr
        cdef list column_stats_dicts
        cdef list present_names
        cdef object meta, rg_meta, col_meta, col_name
        if self.masks is not None:
            # Pass-2 late materialization: decode only surviving rows (the
            # bit-packed mask from pass-1) — always the native-footer path.
            path_bytes_cpp = path.encode('utf-8')
            rg_ptr = &deref(self.footer_map[0][path_bytes_cpp]).row_groups[rg_idx]
            self.pipeline.submit_work_native_masked(
                cpp_path, rg_idx, self.column_names, rg_ptr, self.masks[idx])
            return
        if self.prefetched_footers and path in self.prefetched_footers:
            meta = self.prefetched_footers[path]
            rg_meta = meta["row_groups"][rg_idx]
            # Keep names and stats parallel: a projected column absent from this
            # file contributes neither (schema evolution). next_vectors realigns.
            column_stats_dicts = []
            present_names = []
            for col_name in self.column_names:
                for col_meta in rg_meta["columns"]:
                    if col_meta["name"] == col_name:
                        column_stats_dicts.append(col_meta)
                        present_names.append(col_name)
                        break
            self.pipeline.submit_work(cpp_path, rg_idx, present_names, column_stats_dicts)
        else:
            path_bytes_cpp = path.encode('utf-8')
            rg_ptr = &deref(self.footer_map[0][path_bytes_cpp]).row_groups[rg_idx]
            self.pipeline.submit_work_native(cpp_path, rg_idx, self.column_names, rg_ptr)

    def set_pass1_predicate(self, size_t fn, size_t ctx, list cols):
        """Q24 latmat: register the pushed pass-1 predicate on the underlying pipeline
        (forwards to CppIOPipeline). Must be called before the first next_vectors()
        (i.e. before any row group is submitted). No-op when all row groups were
        pruned (self.pipeline is None, n_items == 0) — nothing to scan."""
        if self.pipeline is None:
            return
        self.pipeline.set_pass1_predicate(fn, ctx, cols)

    cpdef tuple next_vectors(self):
        """Block for the next decoded row group; return
        ``(vectors, bytes_fetched, read_ns, decode_ns, path, rg_idx)`` (vectors in
        submission order) or None on exhaustion. Direct (WP-6b) columns are wrapped
        zero-copy; pool-path columns are deserialized and slotted positionally."""
        cdef MorselRef result
        cdef bint got
        cdef list vectors
        cdef dict ref_ids
        cdef dict pool_dict
        cdef dict present
        cdef list aligned
        cdef Py_ssize_t i, ncols, max_len, this_len, nreq, k
        cdef int submit_start, submit_end, idx
        cdef int64_t fill_rows
        cdef bytes req_name
        cdef str cpp_path, path_str
        cdef DrakenType want_type
        cdef bytes survivor_mask

        # ── Claim phase (under the cursor lock): advance the submit window to keep
        # it full, then take one result slot. No GIL-releasing call runs here. ──
        with nogil:
            self._mtx.lock()
        submit_start = self.next_to_submit
        submit_end = submit_start
        # The window advances a whole FETCH BLOCK at a time (the kept row groups
        # of one block are one submission), overshooting by at most block - 1.
        while submit_end < self.n_items and \
                (submit_end - self.results_received) < self.in_flight_limit:
            submit_end += 1
            while submit_end < self.n_items and self._same_block(submit_end - 1, submit_end):
                submit_end += 1
        self.next_to_submit = submit_end
        if self.results_received >= self.n_items:
            self._mtx.unlock()
            return None
        self.results_received += 1
        self._mtx.unlock()

        # ── Submit the claimed range OUTSIDE the lock (queue is thread-safe),
        # one fetch block per submission. ──
        idx = submit_start
        while idx < submit_end:
            k = idx + 1
            while k < submit_end and self._same_block(k - 1, k):
                k += 1
            self._submit_span(idx, k)
            idx = k

        # ── Blocking wait OUTSIDE the lock; the C++ queue hands each concurrent
        # caller a distinct completed result. ──
        with nogil:
            got = self.pipeline.pipeline.wait_and_get_result(result)
        if not got:
            raise RuntimeError("Parquet pipeline drained with result(s) missing")
        if not result.success:
            # The underlying failure (URL, byte range, CURL errno, retry count) is
            # operational detail: logged in full, kept out of the user-facing message.
            _logger.error(
                "Parquet pipeline error: %s",
                result.error.decode('utf-8'),
            )
            raise DatasetDataReadError(
                "Unable to read data from storage, the read did not complete. "
                "The cause has been logged."
            )

        cpp_path = result.path.decode('utf-8')
        path_str = self.cpp_to_orig.get(cpp_path, cpp_path)

        # Phase 2 empty row group: a pushed-conjunct equality column's dictionary
        # lacked every needle → zero surviving rows. Skip all assembly; the
        # consumer records telemetry and moves on (vectors=None sentinel).
        if result.empty_filtered:
            return (None, result.bytes_fetched, result.read_ns,
                    result.decode_ns, path_str, result.unit_idx, result.empty_rows)

        ncols = result.columns.size()
        vectors = [None] * ncols
        ref_ids = None
        for i in range(ncols):
            if result.columns[i].direct_kind == 0:
                if ref_ids is None:
                    ref_ids = {}
                ref_ids[result.column_names[i]] = result.columns[i].ref_id
                continue
            if self.column_string_types is not None:
                want_type = <DrakenType><int>self.column_string_types.get(result.column_names[i], DRAKEN_VARCHAR)
            else:
                want_type = DRAKEN_VARCHAR
            vectors[i] = _wrap_direct(&result, i, want_type)

        # Pool-path columns (strings/dict/list) are deserialized here and slotted
        # positionally; fixed-width + date/timestamp arrive direct via _wrap_direct.
        if ref_ids is not None:
            pool_dict = deserialize_row_group(ref_ids, self.pipeline.pool, self.column_string_types)
            for i in range(ncols):
                if vectors[i] is None:
                    vectors[i] = pool_dict[result.column_names[i]]

        # Defensive: a zero-length column in an otherwise non-empty row group is
        # a C++ decoder bug (silent data loss).
        max_len = 0
        for i in range(ncols):
            this_len = len(vectors[i])
            if this_len > max_len:
                max_len = this_len
        if max_len > 0:
            for i in range(ncols):
                if len(vectors[i]) == 0:
                    raise RuntimeError(
                        f"C++ decoder produced zero-length column in non-empty row "
                        f"group for path={path_str!r} rg={result.unit_idx}"
                    )

        # ── Schema-evolution realignment ────────────────────────────────────
        # The decoded columns cover only the projected columns PRESENT in this
        # file, in projection order. Realign them to the full projection,
        # inserting an all-NULL column for any column the file lacks, so the
        # caller's positional pairing (identity names ↔ vectors) stays correct.
        # NULL-typed columns are absorbed by type promotion downstream and are
        # skipped by the DATE/TIMESTAMP/DECIMAL coercion (type != INT64).
        nreq = len(self.column_names_bytes)
        if ncols != nreq:
            present = {}
            for i in range(ncols):
                present[result.column_names[i]] = vectors[i]
            fill_rows = max_len
            if fill_rows == 0:
                fill_rows = self._rg_num_rows(path_str, result.unit_idx)
            aligned = [None] * nreq
            for k in range(nreq):
                req_name = self.column_names_bytes[k]
                if req_name in present:
                    aligned[k] = present[req_name]
                elif self.column_null_fillers is not None:
                    # Typed all-NULL column of the column's physical type, so it
                    # concatenates cleanly with the same column from files that
                    # do carry it (small-morsel combine).
                    aligned[k] = Vector(self.column_null_fillers[k](<uint32_t>fill_rows))
                else:
                    # No type info supplied (non-schema-driven callers): a
                    # NULL-typed all-null column. Correct for the scan; absorbed
                    # by type promotion where the consumer is type-uniform.
                    aligned[k] = Vector(vector_null_from_length(<uint32_t>fill_rows))
            vectors = aligned

        # Q24 latmat: worker-computed pass-1 survivor bitmap (bit-packed, over the
        # RG's rows). None when no predicate was pushed / unsupported shape → the
        # scan evaluates the predicate on the main thread (serial fallback).
        survivor_mask = None
        if result.survivor_mask.size() > 0:
            survivor_mask = <bytes>(<char*>result.survivor_mask.data())[:result.survivor_mask.size()]

        return (vectors, result.bytes_fetched, result.read_ns,
                result.decode_ns, path_str, result.unit_idx, survivor_mask)

    cdef int64_t _rg_num_rows(self, str path_str, int rg_idx):
        """Row-group logical row count, for NULL-filling a row group whose every
        projected column is absent from the file. Reads the already-parsed footer
        (native footer_map keyed by original path, or the prefetched footer dict)."""
        cdef string key = path_str.encode('utf-8')
        if self.footer_map != NULL and self.footer_map[0].count(key) > 0:
            return deref(self.footer_map[0][key]).row_groups[rg_idx].num_rows
        if self.prefetched_footers and path_str in self.prefetched_footers:
            return self.prefetched_footers[path_str]["row_groups"][rg_idx]["num_rows"]
        return 0

    cpdef list rg_row_counts(self, str path_str):
        """Per-row-group logical row counts for one file, in row-group order.

        Read from the already-parsed footer (native footer_map, or the
        prefetched footer dict), so this costs no I/O. The read node uses it
        to map a row group's file-LOCAL row ordinals to the file-global
        ordinal space that merge-on-read delete vectors are recorded in
        (offset of rg N = sum of counts[0..N)). Indexed by the file's REAL
        row-group index, so predicate pruning upstream does not shift it.
        Empty list when the footer is unknown — the caller must treat that as
        an error for a delete-bearing file, never as "no rows"."""
        cdef string key = path_str.encode('utf-8')
        cdef list out = []
        cdef size_t i
        if self.footer_map != NULL and self.footer_map[0].count(key) > 0:
            for i in range(deref(self.footer_map[0][key]).row_groups.size()):
                out.append(deref(self.footer_map[0][key]).row_groups[i].num_rows)
            return out
        if self.prefetched_footers and path_str in self.prefetched_footers:
            return [rg["num_rows"] for rg in self.prefetched_footers[path_str]["row_groups"]]
        return out

    cpdef void close(self):
        """Cancel outstanding work, drain the pool, free the footer map. Safe to
        call more than once and on a source that produced no work."""
        if self._closed:
            return
        self._closed = True
        if self.pipeline is not None:
            self.pipeline.cancel()
            self.pipeline.close()
        if self.footer_map != NULL:
            del self.footer_map
            self.footer_map = NULL


# The int64 slot the C++ decode-skip probe compares needles in, and the bounds of
# what fits in it. UINT64 is the one column type whose values do not all fit as a
# SIGNED int64, so those needles ride the slot as their two's-complement bit
# pattern — see `_needle_slot`.
_I64_MAX = (1 << 63) - 1
_I64_MIN = -(1 << 63)
_U64_MAX = (1 << 64) - 1


def _needle_slot(value):
    """A Python int as the int64 slot the decode-skip probe compares in, or None.

    The probe (`decode_column.cpp`) compares a needle against a row group's
    dictionary entries, which are the RAW wire values: a UINT64 column's
    dictionary holds int64s that are negative for every value above INT64_MAX.
    The needle therefore has to be the same 64 bits, not the same signed number,
    so a value in (INT64_MAX, UINT64_MAX] is carried as its two's-complement
    pattern and matches its own dictionary entry exactly.

    Without this, `WHERE u64col = 18446744073709551611` did not return a wrong
    answer — it raised `OverflowError: Python int too large to convert to C long`
    out of the `cdef int64_t` conversion in the two callers below, at scan-open
    time, so the query could not run at all. Every other route to the same rows
    (`>=`, `MAX`, the un-pushed form) was already correct.

    Returning None DECLINES the needle: the column simply gets no decode-skip and
    is read in full, which is the correct answer minus an optimisation. That is
    the only safe direction to fail here, and it is why a value too large for any
    64-bit column is declined rather than treated as "matches nothing" — a needle
    that eliminates row groups on a value it cannot represent is the
    wrong-answer direction.

    The reverse risk — an INT64 column whose dictionary genuinely holds the
    negative number some huge unsigned needle wrapped onto — costs nothing: a
    needle that matches only makes the probe DECLINE to skip, so a false match is
    a slower scan and never a dropped row.
    """
    if type(value) is not int:
        return None
    if _I64_MIN <= value <= _I64_MAX:
        return value
    if _I64_MAX < value <= _U64_MAX:
        return value - (1 << 64)
    return None


def _flatten_value_predicates(predicates):
    """Flatten pushed (col, op, value) triples into the decoder's per-value
    predicate inputs (ValuePredicate, rugo/src/parquet/decode.hpp):
    ``(int_needles{col:[int]}, str_preds{col:(kind,[bytes],ci)}, int_ranges{col:[lo, hi]},
    int_not_needles{col:[int]})``.
    kind: 1=membership (=/IN), 2=starts-with, 3=ends-with, 4=contains,
    5=not-contains. `ci` is True for IInStr/NotIInStr (kinds 4/5, needle already
    ASCII-lowercased by `predicates._try_extract_str_func`). One predicate per column for strings (first wins) — a single
    conjunct is sound for skipping. `str_preds` keeps the order the conjuncts were
    pushed in, and the page search picks its column in that order (first
    registered kind 4/5 column wins, then the integer columns).

    Every int needle leaves here already in the probe's int64 slot (`_needle_slot`)
    — the two callers below push straight into a `vector[int64_t]` and must not be
    the place that discovers a value does not fit.

    `int_not_needles` (kind 7: the integer dictionary skip / search) is the union
    of every `<>` / NOT IN int literal on a column — a conjunction of
    not-memberships is one not-membership. A member that does not fit int64 is
    left out: no int64 value equals it, so leaving it out drops no row it would
    have dropped and only weakens the pruning. A column that also carries a
    membership or a range keeps that (the C++ side registers kind 7 only on a
    column with no predicate yet).

    `int_ranges` (kind 6: PageIndex page pruning, and range settlement) intersects
    every Gt/GtEq/Lt/LtEq conjunct with a Python int literal on a column into one
    inclusive [lo, hi] (lo > hi = contradictory conjuncts, every page fails). A
    bound beyond int64 on its OPEN side is clamped (`x > -2**70` is `x >= INT64_MIN`
    for every value an int64 page bound can express; rugo treats a uint64 bound
    past INT64_MAX as undecidable). One beyond int64 on its CLOSED side (`x > 2**70`)
    cannot be clamped — that would claim INT64_MAX passes — so the conjunct is
    left out of the range, which only weakens pruning; see `range_conjuncts_exact`."""
    return _flatten_value_predicates_exact(predicates)[:4]


def range_conjuncts_exact(triples):
    """The columns of `triples` when EVERY triple is an int range conjunct
    (Gt/GtEq/Lt/LtEq, Python int literal) that `_flatten_value_predicates` folds
    into its column's kind-6 range without leaving any out, else None. The
    planner's half of the range-settlement proof: such ranges ARE the predicate."""
    if not triples:
        return None
    for p_col, p_op, p_val in triples:
        if p_op not in _RANGE_OPS or type(p_val) is not int:
            return None
    _, _, int_ranges, _, declined = _flatten_value_predicates_exact(triples)
    if declined:
        return None
    return set(int_ranges)


def _flatten_value_predicates_exact(predicates):
    """`_flatten_value_predicates` plus the set of columns one or more of whose
    range conjuncts could not be represented (left out of the range)."""
    int_needles = {}
    str_preds = {}
    int_ranges = {}
    int_not_needles = {}
    declined = set()
    _kind = {"_STARTS_WITH": 2, "_ENDS_WITH": 3, "InStr": 4, "NotInStr": 5, "IInStr": 4, "NotIInStr": 5}
    for pred in predicates:
        p_col, p_op, p_val = pred
        if p_op == "Eq":
            if type(p_val) is int:
                slot = _needle_slot(p_val)
                if slot is not None:
                    int_needles.setdefault(p_col, []).append(slot)
            else:
                b = p_val if isinstance(p_val, bytes) else (p_val.encode("utf-8") if isinstance(p_val, str) else None)
                if b is not None and p_col not in str_preds:
                    str_preds[p_col] = (1, [b], False)
        elif p_op == "InList":
            # An IN list is a disjunction: a member that cannot be represented
            # cannot be shown absent either, so ONE unrepresentable member
            # forfeits the whole list's skip rather than eliminating row groups
            # on the members that survived.
            raw_ints = [vv for vv in (p_val or []) if type(vv) is int]
            ints = [_needle_slot(vv) for vv in raw_ints]
            if ints and None not in ints:
                int_needles.setdefault(p_col, []).extend(ints)
            elif not raw_ints and p_col not in str_preds:
                strs = []
                for vv in (p_val or []):
                    if isinstance(vv, bytes):
                        strs.append(vv)
                    elif isinstance(vv, str):
                        strs.append(vv.encode("utf-8"))
                if strs:
                    str_preds[p_col] = (1, strs, False)
        elif p_op == "NotEq":
            if type(p_val) is int:
                slot = _needle_slot(p_val)
                if slot is not None:
                    int_not_needles.setdefault(p_col, []).append(slot)
        elif p_op == "NotInList":
            # Only an all-int list: a member of another type says the column is
            # not an integer one (or the list mixes domains), and this probe
            # compares integers only.
            members = list(p_val or [])
            if members and all(type(vv) is int for vv in members):
                slots = [_needle_slot(vv) for vv in members]
                slots = [s for s in slots if s is not None]
                if slots:
                    int_not_needles.setdefault(p_col, []).extend(slots)
        elif p_op in _kind:
            b = p_val if isinstance(p_val, bytes) else (p_val.encode("utf-8") if isinstance(p_val, str) else None)
            if b is not None and p_col not in str_preds:
                str_preds[p_col] = (_kind[p_op], [b], p_op in ("IInStr", "NotIInStr"))
        elif p_op in _RANGE_OPS and type(p_val) is int:
            if p_op in ("Gt", "GtEq"):
                lo = p_val + 1 if p_op == "Gt" else p_val
                if lo > _I64_MAX:
                    declined.add(p_col)
                    continue
                rng = int_ranges.setdefault(p_col, [_I64_MIN, _I64_MAX])
                rng[0] = max(rng[0], lo)
            else:
                hi = p_val - 1 if p_op == "Lt" else p_val
                if hi < _I64_MIN:
                    declined.add(p_col)
                    continue
                rng = int_ranges.setdefault(p_col, [_I64_MIN, _I64_MAX])
                rng[1] = min(rng[1], hi)
    return int_needles, str_preds, int_ranges, int_not_needles, declined


_RANGE_OPS = frozenset(("Gt", "GtEq", "Lt", "LtEq"))


cdef inline bint _is_remote_url(str url):
    """True for a fetch URL the C++ HTTP client reads (as opposed to an ifstream
    path). Complements `_is_local_path`, which classifies the ORIGINAL path; this
    classifies the post-signing FETCH url, where a gs:// original has already
    become https://."""
    return (url.startswith("gs://") or url.startswith("http://")
            or url.startswith("https://"))


cdef str _native_auth_header(object filesystem):
    """Bearer credential for the C++ fetches, or None when the caller pre-signs.

    Exactly one of this and `_sign_paths` does the authenticating — never both,
    never neither. A filesystem that signs returns None here (its URLs already
    carry a credential); one that does not sign returns a header, and the C++ side
    attaches it to every range GET. Both returning nothing means an unauthenticated
    request, which GCS answers with a 401, so a connector exposing neither hook is
    a local filesystem by construction."""
    header_for = getattr(filesystem, "native_auth_header", None)
    return header_for() if header_for is not None else None


cdef tuple _sign_paths(object filesystem, object paths):
    """Signed-URL rewrite (GCS): rewrites a gs:// path to a signed HTTPS URL whose
    credential rides in the query string, for callers that cannot send a header.

    Returns (orig_to_cpp, cpp_to_orig). Both are EMPTY when the filesystem does not
    sign — a local scan, a connector with no rewrite hook, or (since bearer-token
    support landed in the pipeline) a connector that authenticates by header
    instead. Every caller reads through `orig_to_cpp.get(path, path)`, so an
    unsigned path passes through unchanged and is authenticated by
    `_native_auth_header` instead. The reverse map exists so C++ result paths
    translate back to originals for telemetry; a caller whose native Source never
    reports paths back (NativeScanPlan) can discard it.

    Signing costs one IAM signBlob RPC per file wherever there is no local private
    key (Compute Engine / Cloud Run), so `signs_urls` defaults to False on the GCS
    filesystem and this returns empty maps there."""
    cdef dict orig_to_cpp = {}
    cdef dict cpp_to_orig = {}
    cdef str cpp_path
    sign_url = getattr(filesystem, "rewrite_to_signed_url", None)
    if sign_url and getattr(filesystem, "signs_urls", True):
        for path in paths:
            if path not in orig_to_cpp:
                cpp_path = sign_url(path)
                orig_to_cpp[path] = cpp_path
                cpp_to_orig[cpp_path] = path
    return orig_to_cpp, cpp_to_orig


cdef dict _object_versions(object filesystem, object paths):
    """{original path: object version} when this scan's files can change under the
    same path, else None.

    Every Parquet cache tier here - the parsed and bytes footer caches, the disk and
    shared (cross-instance) footer tiers, and the C++ chunk cache - is process- or
    fleet-wide and was keyed by path alone, on the ruling that files are write-once.
    That holds for platform files and NOT for a customer's bucket read through
    READ_*: a rewritten object kept being served its old footer and chunks (stale
    COUNT/MIN/MAX, filters pruning live rows, a new column read as NULL), and a
    caller who could read only the NEW object was served the OLD one's statistics
    and bytes - including another tenant's, at a reused bucket name.

    A filesystem built for such a read carries `object_versions`: the version token
    each object had when THIS caller's own authorised HEAD looked at it (the binder
    records it; see binder/dataset.py READ_PARQUET). Its presence switches every tier
    to (path, version) keys for this scan (`_vkey`, `chunk_cache_key`), so a cached
    entry is served only for the exact object version this caller has proven it can
    read. A path the binder did not HEAD is HEADed here, with the same filesystem,
    before any cache is consulted - there is no unversioned fallback. Filesystems
    without the attribute (platform storage) keep path-only keys: None here."""
    versions = getattr(filesystem, "object_versions", None)
    if versions is None:
        return None
    missing = [p for p in dict.fromkeys(paths) if p not in versions]
    if missing:
        infos = filesystem.get_file_info(missing)
        if not isinstance(infos, list):
            infos = [infos]
        for p, info in zip(missing, infos):
            versions[p] = getattr(info, "version", None) or f"s:{getattr(info, 'size', 0) or 0}"
    return versions


cdef inline str _vkey(str key, dict versions, str path):
    """`key` (a path, or the fetch URL the bytes cache uses) as a cache key for the
    file at original `path`: unchanged for an immutable file, joined with the object's
    version for a versioned one (`_object_versions`). '\x1f' never appears in a path
    or URL, so a versioned key cannot collide with an unversioned one."""
    if versions is None:
        return key
    return key + "\x1f" + <str>versions[path]


cdef unordered_map[string, string] _cpp_cache_versions(
        dict versions, dict orig_to_cpp, object paths):
    """`versions` re-keyed by FETCH path, for the C++ pipeline's chunk-cache key
    (io_pipeline.hpp `chunk_cache_key`). Empty when the scan is unversioned."""
    cdef unordered_map[string, string] out
    if versions is None:
        return out
    for p in paths:
        out[(<str>orig_to_cpp.get(p, p)).encode("utf-8")] = (<str>versions[p]).encode("utf-8")
    return out


cdef class ScanFooters:
    """One scan's parsed footers, keyed by ORIGINAL path: the gate fills it and
    `open_native_scan_plan` reads it. Both walk every file after acquiring every
    footer, so a table whose footers outgrow `_PARSED_FOOTER_CACHE` had evicted
    each footer before its walk reached it — and each walk then re-fetched every
    file serially (measured 2026-11-05: 429 footers, 2 x 32 s on the fleet). The
    shared references here pin them for the scan's planning instead.

    `epoch` is the scan's identity in `_PARSED_FOOTER_CACHE`: gate and plan touch the
    cache as ONE scan, so the cache never evicts this scan's footers to fit more of
    them (ParquetParsedFooterCache's scan resistance)."""

    def __cinit__(self):
        self.epoch = _PARSED_FOOTER_CACHE.new_epoch()


cdef tuple _acquire_remote_footers(
    object paths,
    dict orig_to_cpp,
    object file_sizes,
    ParquetFooterBytesCache footer_bytes_cache,
    ParquetFooterMap* footer_map,
    object prefetched_footers,
    uint64_t epoch,
    str auth_header=None,
    dict versions=None,
):
    """Acquire the Parquet footer for every REMOTE file in `paths`, in three steps
    that share ONE eligibility pass so the caching rules can't drift apart (they used
    to be two near-identical loops):

      1. classify: for each remote-scheme, non-prefetched file, parse it straight
         from the in-process parsed-struct cache or the in-process bytes cache, or
         record it as still needing a footer;
      2. probe the local disk cache, then the shared (cross-instance) footer cache with
         ONE batched mget for the disk misses, and parse any envelope found; a shared
         hit is written to disk;
      3. fetch the residual (probe misses) from origin in ONE concurrent batch
         (`_fetch_footers_many`, which releases the GIL), parse it, and write those
         envelopes to disk and back to the shared cache in ONE batched set.

    Step 3 is the ONLY place a remote footer is read from origin, so it is the only
    place that writes the shared cache. A caller's own per-path loop must never
    origin-fetch a remote file — that would be the serial, GIL-held
    `FetchParquetFooter` this batching exists to avoid.

    POSTCONDITION, which is what callers rely on: every non-prefetched remote file in
    `paths` has a PARSED footer in `_PARSED_FOOTER_CACHE`, keyed by its ORIGINAL path
    (as `_vkey` makes it: with its object version when `versions` is given — see
    `_object_versions`; every tier probed and written here uses that same key).
    The original is the stable key — a signed URL carries an expiring signature, so
    keying the persistent caches by the fetch URL would bust them on every query.

    `footer_map`, when non-NULL, additionally receives each parsed footer keyed by
    original path (the trampoline's `IpcRowGroupSource` convention). Pass NULL when
    the caller keys its own map differently — `open_native_scan_plan` keys by FETCH
    url, because the C++ Source uses `work_items[i].first` for BOTH the footer_map
    lookup and the `submit_row_group` fetch — or needs no map at all
    (`native_scan_rejection` only reads types).

    Returns (remote_files_seen, process_hits, disk_hits, tier_hits, tier_misses) for
    telemetry; `tier_misses` is the count fetched from origin.
    `remote_files_seen == 0` means the scan was all-local and the other counters carry
    no information — the caller should report nothing rather than report zeros."""
    cdef ParquetFooterRef probe
    cdef Py_ssize_t bi
    cdef str path, fetch_url, ckey
    cdef bytes envelope

    # Telemetry for the two in-process caches probed below. Counted together: both mean
    # "no network round trip for this footer", which is the question an operator is asking
    # when the remote tier looks idle. (They differ in that a bytes hit still pays a parse
    # and a parsed hit doesn't — a cost split, not a cache-effectiveness one.)
    cdef Py_ssize_t process_hits = 0
    # Remote-scheme, non-prefetched files this scan looked at. Not reported — it only gates
    # whether `process_hits` applies at all, separating "0 served in-process" (a cold
    # process, worth reporting) from "nothing to serve" (an all-local scan, report nothing).
    cdef Py_ssize_t remote_files_seen = 0

    # (orig_path, fetch_url, size) for remote files that still need a footer fetched.
    remote_candidates = []
    footer_remote = remote_footer_cache()
    footer_disk = footer_disk_cache()
    cdef Py_ssize_t disk_hits = 0

    # ── Step 1: classify ────────────────────────────────────────────────────────
    for path in paths:
        if prefetched_footers and path in prefetched_footers:
            continue
        fetch_url = orig_to_cpp.get(path, path)
        if not _is_remote_url(fetch_url):
            continue
        remote_files_seen += 1
        # Already held by the caller's map (the gate filled it for this plan).
        if footer_map != NULL and footer_map[0].count(path.encode('utf-8')) != 0:
            process_hits += 1
            continue
        # Parsed-struct cache hit → nothing to parse. Probing the cache (not
        # footer_map[key]) keeps a MISS from inserting an empty reference into the
        # map. On a hit the map takes a SHARED reference — no copy — which keeps the
        # footer alive for the map's lifetime even if the cache evicts it.
        ckey = _vkey(path, versions, path)
        probe = _PARSED_FOOTER_CACHE.get(ckey, epoch)
        if probe.get() != NULL:
            if footer_map != NULL:
                footer_map[0][path.encode('utf-8')] = probe
            process_hits += 1
            continue
        if footer_bytes_cache is not None:
            envelope = footer_bytes_cache.get(_vkey(fetch_url, versions, path))
            if envelope is not None:
                _parse_and_cache_footer(path, ckey, envelope, footer_map, epoch)
                process_hits += 1
                continue
        remote_candidates.append((path, fetch_url,
                                  file_sizes.get(path, -1) if file_sizes else -1))

    if not remote_candidates:
        return (remote_files_seen, process_hits, 0, 0, 0)

    # ── Step 2: probe the local disk, then one batched probe of the shared cache ─
    probe_hits = set()
    if footer_disk is not None:
        for path, fetch_url, _ in remote_candidates:
            ckey = _vkey(path, versions, path)
            envelope = footer_disk.get(ckey)
            if envelope is None:
                continue
            if footer_bytes_cache is not None:
                footer_bytes_cache.put(_vkey(fetch_url, versions, path), envelope)
            _parse_and_cache_footer(path, ckey, envelope, footer_map, epoch)
            probe_hits.add(path)
        disk_hits = len(probe_hits)
    if footer_remote is not None:
        # The shared tier is probed by the versioned key and answers by it.
        tier_keys = {_vkey(c[0], versions, c[0]): c[0]
                     for c in remote_candidates if c[0] not in probe_hits}
        for ckey, envelope in footer_remote.get_many(list(tier_keys)).items():
            path = tier_keys[ckey]
            if footer_bytes_cache is not None:
                footer_bytes_cache.put(_vkey(orig_to_cpp.get(path, path), versions, path), envelope)
            _parse_and_cache_footer(path, ckey, envelope, footer_map, epoch)
            if footer_disk is not None:
                footer_disk.put(ckey, envelope)
            probe_hits.add(path)

    # ── Step 3: fetch the residual from origin in one concurrent batch ─────────
    batch_orig = []
    batch_urls = []
    batch_sizes = []
    for path, fetch_url, size in remote_candidates:
        if path in probe_hits:
            continue
        batch_orig.append(path)
        batch_urls.append(fetch_url)
        batch_sizes.append(size)
    # In chunks, with a cancel check between them: one batch over a cold table of many
    # files is minutes inside C++ with nothing to stop it. Each chunk is cached as it
    # lands, so a cancelled statement leaves the footers it did fetch for the next one.
    cdef Py_ssize_t chunk_start
    for chunk_start in range(0, len(batch_urls), _FOOTER_FETCH_CHUNK):
        raise_if_cancelled()
        chunk_urls = batch_urls[chunk_start:chunk_start + _FOOTER_FETCH_CHUNK]
        envelopes = _fetch_footers_many(
            chunk_urls, batch_sizes[chunk_start:chunk_start + _FOOTER_FETCH_CHUNK], auth_header)
        pending_remote = []
        for bi in range(len(chunk_urls)):
            path = batch_orig[chunk_start + bi]
            ckey = _vkey(path, versions, path)
            envelope = envelopes[bi]
            if footer_bytes_cache is not None:
                footer_bytes_cache.put(_vkey(chunk_urls[bi], versions, path), envelope)
            _parse_and_cache_footer(path, ckey, envelope, footer_map, epoch)
            # Write back only AFTER a successful parse, so a cross-instance reader never
            # receives bytes that fail to decode here.
            if footer_disk is not None:
                footer_disk.put(ckey, envelope)
            pending_remote.append((ckey, envelope))
        if footer_remote is not None and pending_remote:
            footer_remote.put_many(pending_remote)

    # Telemetry keyed off `remote_candidates`, NOT off the tier existing: a candidate is
    # a footer this scan must fetch from origin unless the tier serves it, so with no
    # tier every candidate genuinely IS a miss and is reported as one. Staying silent
    # there would make a mis-set OPTERYX_FOOTER_CACHE_LOCATION look identical to a warm
    # process that simply didn't need the tier — the two failure modes must be
    # distinguishable from telemetry alone.
    return (remote_files_seen, process_hits, disk_hits,
            len(probe_hits) - disk_hits, len(remote_candidates) - len(probe_hits))


cdef void _parse_and_cache_footer(
    str path,
    str cache_key,
    bytes envelope,
    ParquetFooterMap* footer_map,
    uint64_t epoch,
):
    """Parse one footer envelope and land it in `_PARSED_FOOTER_CACHE` under
    `cache_key` (the stable ORIGINAL path, versioned by `_vkey` where the file is),
    plus `footer_map` under `path` (the same shared reference) when the caller keeps
    one."""
    cdef const uint8_t* buf_ptr = <const uint8_t*>envelope
    cdef size_t buf_size = len(envelope)
    cdef ParquetFooterRef footer = _PARSED_FOOTER_CACHE.put(
        cache_key, _parse_footer_nogil(buf_ptr, buf_size), epoch)
    if footer_map != NULL:
        footer_map[0][path.encode('utf-8')] = footer


cdef ParquetFooterRef _footer_after_acquire(
    str path,
    dict orig_to_cpp,
    dict file_sizes,
    ParquetFooterBytesCache footer_bytes_cache,
    ParquetFooterMap* footer_map,
    uint64_t epoch,
    str auth_header=None,
    dict versions=None,
):
    """The parsed footer of `path` once `_acquire_remote_footers` has run over it:
    from `footer_map` for a remote file (its postcondition, holding for cache hits
    and fetches alike), else read directly - a local path needs no signing, so the
    original path IS the fetch path."""
    cdef string path_bytes = path.encode("utf-8")
    cdef ParquetFooterRef footer
    cdef bytes envelope
    cdef const uint8_t* buf_ptr
    cdef size_t buf_size
    cdef str fetch_url
    # Probe with count() first: indexing a std::unordered_map default-constructs
    # an empty FileStats on a miss, which reads downstream as "zero row groups".
    if footer_map[0].count(path_bytes) != 0:
        return footer_map[0][path_bytes]
    footer = _PARSED_FOOTER_CACHE.get(_vkey(path, versions, path), epoch)
    if footer.get() == NULL:
        fetch_url = orig_to_cpp.get(path, path)
        envelope, _ = _read_footer_payload(
            fetch_url,
            file_sizes.get(path, -1) if file_sizes else -1,
            footer_bytes_cache,
            auth_header,
            _vkey(fetch_url, versions, path),
        )
        buf_ptr = <const uint8_t*>envelope
        buf_size = <size_t>len(envelope)
        footer = _PARSED_FOOTER_CACHE.put(
            _vkey(path, versions, path), _parse_footer_nogil(buf_ptr, buf_size), epoch)
    return footer


cpdef int64_t footer_suffix_bytes(int64_t file_size):
    """Bytes to read from the end of a `file_size`-byte Parquet file to reach its
    whole footer in one request (-1 = size unknown). The native rule
    (rugo/src/parquet/filesystem.hpp `footer_suffix_bytes`), exposed so a Python
    footer read sizes its tail exactly as the native readers do."""
    return _cpp_footer_suffix_bytes(file_size)


cpdef list fetch_column_stats_many(
    object filesystem,
    list paths,
    dict file_sizes = None,
    ParquetFooterBytesCache footer_bytes_cache = None,
):
    """Planning-phase stats for MANY files in ONE signed, concurrent acquisition.

    Returns [(num_rows, row_group_count, FileColumnStats), ...] parallel to `paths`;
    FileColumnStats holds its values lazily — nothing is decoded until get_min/get_max
    is called.

    `row_group_count` is the file's row group total, read off the SAME footer this
    call already parsed (`FileStats.row_groups`) — it costs a vector size(), never a
    second footer read. It is returned because the row group, not the file, is the
    scan's unit of work, and a manifest that reports only the file count understates
    the work by the packing factor (see Manifest.get_row_group_count).

    This is the ONLY plan-time stats entry point, and it is batched because a
    per-file one CANNOT serve a private remote bucket (the per-file form that used
    to live here was removed for exactly that reason). The C++ libcurl footer
    fetches carry no Authorization header — filesystem.hpp's `gcs_to_https` only
    swaps the scheme — so a `gs://` path must be rewritten to a signed URL before
    it reaches C++, and it must NOT carry that signature when it is used as a
    cache key: signatures expire, so a persistent cache keyed by the fetch URL
    would miss on every query and grow without bound. `_acquire_remote_footers`
    already owns both halves of that split (fetch by URL, cache by ORIGINAL path),
    and brings the shared cross-instance tier and ONE concurrent GIL-released
    batch fetch in place of the serial, GIL-held, one-round-trip-per-file loop its
    own docstring forbids callers from writing.

    Stats are aggregated from the footers acquired HERE (via `footer_map`), never
    from a follow-up `_PARSED_FOOTER_CACHE` lookup: that cache evicts, and a miss
    would fall through to an UNSIGNED per-file fetch — the exact 403 this function
    exists to prevent.

    Local paths need no signing — `rewrite_to_signed_url` is absent on the local
    filesystem, so `_sign_paths` returns empty maps and every path reads through
    unchanged — and are footer-read directly below.

    A footer that fails to fetch or parse raises for the WHOLE call: the C++ batch
    (`FetchParquetFootersMany`) is all-or-nothing, so one unreadable file costs the
    caller every file's stats, not just its own.
    """
    cdef list out = []
    cdef dict orig_to_cpp
    cdef ParquetFooterMap footer_map
    cdef ParquetFooterRef footer
    cdef vector[AggColumnStat] agg_stats
    cdef str path

    if not paths:
        return out

    orig_to_cpp, _ = _sign_paths(filesystem, paths)
    versions = _object_versions(filesystem, paths)
    cdef uint64_t epoch = _PARSED_FOOTER_CACHE.new_epoch()
    _acquire_remote_footers(paths, orig_to_cpp, file_sizes, footer_bytes_cache,
                            &footer_map, None, epoch, _native_auth_header(filesystem), versions)

    for path in paths:
        footer = _footer_after_acquire(path, orig_to_cpp, file_sizes, footer_bytes_cache, &footer_map,
                                       epoch, _native_auth_header(filesystem), versions)
        agg_stats = AggregateColumnStats(deref(footer))
        out.append((
            deref(footer).num_rows,
            <int>deref(footer).row_groups.size(),
            file_column_stats_from_agg(agg_stats),
        ))

    return out


cpdef set typed_paths_proven(
    object filesystem,
    list paths,
    list names,
    dict file_sizes = None,
    ParquetFooterBytesCache footer_bytes_cache = None,
):
    """The `::INT64` path names (docs/parquet_variant_path_read_design.md §5) that every file
    in `paths` proves, by its footer statistics, can be read straight from a shredded integer
    leaf: in every row group the field's `value` chunk is empty. The compiler reads such a
    path typed and keeps `CAST(<path> AS INT64)` over the text for every other name.

    Footers come through the same signed, batched, cached acquisition as
    fetch_column_stats_many, so the footer gate that follows reads them from the cache."""
    cdef dict orig_to_cpp
    cdef ParquetFooterMap footer_map
    cdef ParquetFooterRef footer
    cdef str path
    cdef set proven = set(names)
    if not paths or not proven:
        return set()
    orig_to_cpp, _ = _sign_paths(filesystem, paths)
    versions = _object_versions(filesystem, paths)
    cdef uint64_t epoch = _PARSED_FOOTER_CACHE.new_epoch()
    _acquire_remote_footers(paths, orig_to_cpp, file_sizes, footer_bytes_cache,
                            &footer_map, None, epoch, _native_auth_header(filesystem), versions)
    for path in paths:
        if not proven:
            break
        footer = _footer_after_acquire(path, orig_to_cpp, file_sizes, footer_bytes_cache, &footer_map,
                                       epoch, _native_auth_header(filesystem), versions)
        proven = {name for name in proven
                  if typed_path_proven(deref(footer), (<str>name).encode('utf-8'))}
    return proven


cpdef list fetch_footer_key_values_many(
    object filesystem,
    list paths,
    list keys,
    dict file_sizes = None,
    ParquetFooterBytesCache footer_bytes_cache = None,
):
    """Footer key-value metadata entries, for MANY files in ONE signed, concurrent
    acquisition: [{key: value} for the requested `keys` a file's footer carries,
    ...] parallel to `paths`. A key the footer does not carry is absent from that
    file's dict.

    The same acquisition `fetch_column_stats_many` makes (it says why it must be
    one batch), for the facts a footer records about how the file was WRITTEN —
    compaction reads `rugo.narrow_chunk_bytes` here to find the files written
    without the current per-column layout (docs/PARQUET_WRITE_FOR_READ_SPEED.md
    §4.7.3). All-or-nothing like its sibling: one unreadable footer raises for
    the whole call."""
    cdef list out = []
    cdef dict orig_to_cpp
    cdef ParquetFooterMap footer_map
    cdef ParquetFooterRef footer
    cdef str path
    cdef dict found
    cdef list wanted = [k.encode("utf-8") for k in keys]
    cdef bytes key
    cdef string value

    if not paths:
        return out

    orig_to_cpp, _ = _sign_paths(filesystem, paths)
    versions = _object_versions(filesystem, paths)
    cdef uint64_t epoch = _PARSED_FOOTER_CACHE.new_epoch()
    _acquire_remote_footers(paths, orig_to_cpp, file_sizes, footer_bytes_cache,
                            &footer_map, None, epoch, _native_auth_header(filesystem), versions)

    for path in paths:
        footer = _footer_after_acquire(path, orig_to_cpp, file_sizes, footer_bytes_cache, &footer_map,
                                       epoch, _native_auth_header(filesystem), versions)
        found = {}
        for key in wanted:
            if deref(footer).key_value_metadata.count(key) != 0:
                value = deref(footer).key_value_metadata.at(key)
                found[key.decode("utf-8")] = value.decode("utf-8")
        out.append(found)

    return out


cpdef list row_group_sort_claims(
    object filesystem,
    list paths,
    str column,
    dict file_sizes = None,
    ParquetFooterBytesCache footer_bytes_cache = None,
):
    """What each file's footer claims about its order on top-level `column`, for the
    sort-aware OPTIMIZE's merge-or-sort choice (docs/COMPACTION_SORTED_MERGE_DESIGN.md).

    A list parallel to `paths` of (claim, max_row_group_bytes): `claim` is
    (descending, nulls_first) when EVERY row group claims sorting on `column` the same
    way, else None. A claim is read only from rugo-written files (ColumnStats.is_sorted's
    own gate), and it is a claim: the merge verifies it. `max_row_group_bytes` is the
    largest row group's uncompressed size, what one resident row group of the file
    costs. Same signed, batched, cached acquisition as `fetch_column_stats_many`."""
    cdef list out = []
    cdef dict orig_to_cpp
    cdef ParquetFooterMap footer_map
    cdef ParquetFooterRef footer
    cdef str path
    cdef bytes name = column.encode("utf-8")
    cdef size_t g, c
    cdef const RowGroupStats* rg
    cdef const ColumnStats* cs
    cdef object claim
    cdef object rg_claim
    cdef long long biggest

    if not paths:
        return out

    orig_to_cpp, _ = _sign_paths(filesystem, paths)
    versions = _object_versions(filesystem, paths)
    cdef uint64_t epoch = _PARSED_FOOTER_CACHE.new_epoch()
    _acquire_remote_footers(paths, orig_to_cpp, file_sizes, footer_bytes_cache,
                            &footer_map, None, epoch, _native_auth_header(filesystem), versions)

    for path in paths:
        footer = _footer_after_acquire(path, orig_to_cpp, file_sizes, footer_bytes_cache, &footer_map,
                                       epoch, _native_auth_header(filesystem), versions)
        claim = None
        biggest = 0
        for g in range(deref(footer).row_groups.size()):
            rg = &deref(footer).row_groups[g]
            if deref(rg).total_byte_size > biggest:
                biggest = deref(rg).total_byte_size
            rg_claim = None
            for c in range(deref(rg).columns.size()):
                cs = &deref(rg).columns[c]
                if deref(cs).name == name and deref(cs).is_sorted:
                    rg_claim = (bool(deref(cs).sort_descending), bool(deref(cs).sort_nulls_first))
                    break
            if rg_claim is None or (g > 0 and rg_claim != claim):
                claim = None
                break
            claim = rg_claim
        out.append((claim, biggest))

    return out


cdef extern from "metadata.hpp":
    bint StatsLogicalIsUnsigned(const string&)


cdef object _int_stat_value(const ColumnStats* cs, const string& raw):
    """One min/max statistic of a signed/unsigned 32/64-bit integer column as a
    Python int, or None when the column is any other type or the buffer is short
    (a malformed footer is not a value). Signedness is rugo's own predicate."""
    cdef bint is_unsigned = StatsLogicalIsUnsigned(deref(cs).logical_type)
    cdef size_t width
    if deref(cs).physical_type == b"int32":
        width = 4
    elif deref(cs).physical_type == b"int64":
        width = 8
    else:
        return None
    if raw.size() < width:
        return None
    return int.from_bytes(raw.substr(0, width), "little", signed=not is_unsigned)


cpdef list row_group_int_bounds(
    object filesystem,
    list paths,
    str column,
    dict file_sizes = None,
    ParquetFooterBytesCache footer_bytes_cache = None,
):
    """Per-row-group (min, max) Python ints of one top-level integer column, per file.

    Returns a list parallel to `paths`; each entry is a list of (min, max) in row
    group order, or None for a file whose row groups do not ALL carry integer
    statistics for the column (a partial list would let a caller reason about a
    subset of the file). Reads the same signed, concurrent, cached footers
    `fetch_column_stats_many` does, so a scan of these files finds them parsed.
    """
    cdef list out = []
    cdef dict orig_to_cpp
    cdef ParquetFooterMap footer_map
    cdef ParquetFooterRef footer
    cdef str path
    cdef bytes name = column.encode("utf-8")
    cdef size_t g, c
    cdef const RowGroupStats* rg
    cdef const ColumnStats* cs
    cdef list bounds
    cdef bint found

    if not paths:
        return out

    orig_to_cpp, _ = _sign_paths(filesystem, paths)
    versions = _object_versions(filesystem, paths)
    cdef uint64_t epoch = _PARSED_FOOTER_CACHE.new_epoch()
    _acquire_remote_footers(paths, orig_to_cpp, file_sizes, footer_bytes_cache,
                            &footer_map, None, epoch, _native_auth_header(filesystem), versions)

    for path in paths:
        footer = _footer_after_acquire(path, orig_to_cpp, file_sizes, footer_bytes_cache, &footer_map,
                                       epoch, _native_auth_header(filesystem), versions)
        bounds = []
        for g in range(deref(footer).row_groups.size()):
            rg = &deref(footer).row_groups[g]
            found = False
            for c in range(deref(rg).columns.size()):
                cs = &deref(rg).columns[c]
                if deref(cs).name != name:
                    continue
                found = True
                if not (deref(cs).has_min and deref(cs).has_max):
                    bounds = None
                    break
                lo = _int_stat_value(cs, deref(cs).min)
                hi = _int_stat_value(cs, deref(cs).max)
                if lo is None or hi is None:
                    bounds = None
                    break
                bounds.append((lo, hi))
                break
            if bounds is None or not found:
                bounds = None
                break
        out.append(bounds)

    return out


cpdef IpcRowGroupSource open_ipc_source(
    filesystem,
    paths,
    column_names,
    int decode_workers=4,
    predicates=None,
    file_sizes=None,
    connector=None,
    query_id=None,
    prefetched_footers=None,
    footer_bytes_cache=None,
    null_fillers=None,
    string_types=None,
    limit=None,
    http_tuning=None,
    int in_flight_limit_override=0,
    coalesce_tuning=None,
    int fetch_ahead=0,
    int fetch_ahead_min_blocks=0,
    int remote_decode_workers=0,
):
    """Plan a single-pass scan: fetch footers, prune row groups, size the pool,
    and create the C++ pipeline. Returns a started IpcRowGroupSource; the caller
    drives it with next_vectors() and releases it with close(). A source with
    n_items == 0 is returned for empty/fully-pruned scans (close() still safe).

    ``string_types``, when given, is a list of declared DrakenType tags (VARCHAR/
    NVARCHAR/VARBINARY) parallel to ``column_names`` — the schema's physical type
    for each projected column, used to tag decoded string columns instead of
    always defaulting to VARCHAR (all three share the same byte layout).

    ``limit``, when given with no predicates, stops row-group enumeration once
    the accumulated footer ``num_rows`` across selected row groups covers it —
    exact because with nothing filtering a kept row group, its footer row count
    IS its row contribution. Callers must pass None whenever the scan carries
    predicates: a row group's rows can still be filtered downstream even when
    stats-based pruning can't prove it's excluded, so footer row counts alone
    would overstate what a LIMIT has actually satisfied."""
    from opteryx.connectors.parquet_io.predicates import row_group_may_satisfy

    cdef IpcRowGroupSource src = IpcRowGroupSource()
    src.column_names = list(column_names)
    src.column_names_bytes = [c.encode('utf-8') for c in src.column_names]
    src.column_null_fillers = list(null_fillers) if null_fillers is not None else None
    src.column_string_types = (
        dict(zip(src.column_names_bytes, string_types)) if string_types is not None else None
    )
    src.prefetched_footers = prefetched_footers
    src.footer_map = new ParquetFooterMap()

    cdef dict orig_to_cpp
    cdef dict cpp_to_orig
    orig_to_cpp, cpp_to_orig = _sign_paths(filesystem, paths)
    src.orig_to_cpp = orig_to_cpp
    src.cpp_to_orig = cpp_to_orig
    cdef dict versions = _object_versions(filesystem, paths)

    cdef string path_bytes_cpp
    cdef const uint8_t* footer_buf_ptr
    cdef size_t footer_buf_size
    cdef size_t rg_i, ci
    cdef int64_t max_rg_bytes = 0
    cdef int64_t rg_bytes
    cdef int64_t est_rg, dyn_pool_size
    cdef int in_flight_limit
    cdef ParquetFooterRef footer
    cdef const FileStats* fsp
    cdef const RowGroupStats* rgp
    cdef double bloom_waste_ratio
    cdef int64_t bloom_max_bytes
    bloom_waste_ratio, bloom_max_bytes = _bloom_coalesce_policy(coalesce_tuning)
    cdef _PrunePredicates prune_preds = _prepare_prune_predicates(predicates or [])

    work_items = []

    # Remote-file footer acquisition — batched, shared-tier aware, and the ONLY place
    # a remote footer is read from origin. The per-path loop below never origin-fetches
    # a remote file: `_acquire_remote_footers` guarantees every non-prefetched remote
    # file already has a parsed footer in `_PARSED_FOOTER_CACHE` (and, since a non-NULL
    # footer_map is passed here, in `src.footer_map` too).
    cdef Py_ssize_t remote_files_seen, process_hits, disk_hits, tier_hits, tier_misses
    cdef uint64_t epoch = _PARSED_FOOTER_CACHE.new_epoch()
    remote_files_seen, process_hits, disk_hits, tier_hits, tier_misses = _acquire_remote_footers(
        paths, orig_to_cpp, file_sizes, footer_bytes_cache,
        src.footer_map, prefetched_footers, epoch, _native_auth_header(filesystem), versions,
    )
    # Reported whenever this scan considered a remote file, including when the in-process
    # caches served every one of them and the remote tier was never reached — that is
    # exactly the case where the remote counters go absent and need explaining.
    if remote_files_seen:
        src.footer_process_cache_hits = process_hits
    if footer_disk_cache() is not None and (disk_hits or tier_hits or tier_misses):
        src.footer_disk_cache_hits = disk_hits
    if tier_hits or tier_misses:
        src.footer_cache_hits = tier_hits
        src.footer_cache_misses = tier_misses

    # Sound only with zero predicates: a kept row group's footer num_rows IS its
    # exact row contribution when nothing filters it downstream. Running total is
    # across the whole scan (not reset per file) since the LIMIT applies to the
    # scan as a whole.
    cdef bint limit_gate = (limit is not None) and not predicates
    cdef int64_t limit_rows_seen = 0

    for path in paths:
        if limit_gate and limit_rows_seen >= limit:
            break
        if prefetched_footers and path in prefetched_footers:
            meta = prefetched_footers[path]
            for rg_idx, rg_meta in enumerate(meta.get("row_groups", [])):
                # Empty row group: nothing to decode (see _prune_row_groups).
                if rg_meta["num_rows"] == 0:
                    src.pruned_row_group_count += 1
                    continue
                if predicates and not row_group_may_satisfy(rg_meta, predicates):
                    src.pruned_row_group_count += 1
                    continue
                work_items.append((path, rg_idx))
                if limit_gate:
                    limit_rows_seen += rg_meta.get("num_rows", 0)
                    if limit_rows_seen >= limit:
                        break
        else:
            path_bytes_cpp = path.encode('utf-8')
            if src.footer_map[0].count(path_bytes_cpp) == 0:
                footer = _PARSED_FOOTER_CACHE.get(_vkey(path, versions, path), epoch)
                if footer.get() == NULL:
                    envelope, _ = _read_footer_payload(
                        orig_to_cpp.get(path, path),
                        file_sizes.get(path, -1) if file_sizes else -1,
                        footer_bytes_cache,
                        _native_auth_header(filesystem),
                        _vkey(orig_to_cpp.get(path, path), versions, path),
                    )
                    footer_buf_ptr = <const uint8_t*>envelope
                    footer_buf_size = len(envelope)
                    footer = _PARSED_FOOTER_CACHE.put(
                        _vkey(path, versions, path),
                        _parse_footer_nogil(footer_buf_ptr, footer_buf_size), epoch)
                src.footer_map[0][path_bytes_cpp] = footer
            fsp = src.footer_map[0][path_bytes_cpp].get()
            # Local file path for bloom probing (None for remote — blooms are read
            # with pread, which cannot read URLs).
            cpp_path_str = orig_to_cpp.get(path, path)
            bloom_path = cpp_path_str if _is_local_path(cpp_path_str) else None
            kept = _prune_row_groups(deref(fsp), prune_preds, bloom_path,
                                     bloom_waste_ratio, bloom_max_bytes)
            src.pruned_row_group_count += <int>fsp.row_groups.size() - len(kept)
            for rg_i in kept:
                work_items.append((path, rg_i))
                if limit_gate:
                    limit_rows_seen += fsp.row_groups[rg_i].num_rows
                    if limit_rows_seen >= limit:
                        break

    src.work_items = work_items
    src.n_items = len(work_items)
    if src.n_items == 0:
        return src
    src._assign_blocks()

    # ── Footer-derived pool sizing from the largest projected row group. ──
    proj_set = set(column_names)
    proj_set_bytes = {name.encode('utf-8') for name in column_names}
    max_rg_bytes = 0
    for path, rg_idx in work_items:
        rg_bytes = 0
        if prefetched_footers and path in prefetched_footers:
            rg_meta = prefetched_footers[path]["row_groups"][rg_idx]
            for col_meta in rg_meta["columns"]:
                if col_meta["name"] in proj_set:
                    cm_sz = col_meta.get("total_uncompressed_size", 0)
                    if cm_sz and cm_sz > 0:
                        rg_bytes += cm_sz
        else:
            path_bytes_cpp = path.encode('utf-8')
            rgp = &deref(src.footer_map[0][path_bytes_cpp]).row_groups[rg_idx]
            for ci in range(rgp.columns.size()):
                if rgp.columns[ci].total_uncompressed_size > 0 and \
                        bytes(rgp.columns[ci].name) in proj_set_bytes:
                    rg_bytes += rgp.columns[ci].total_uncompressed_size
        if rg_bytes > max_rg_bytes:
            max_rg_bytes = rg_bytes

    # Submission window. ABSOLUTE and SET-able (0 = auto = workers + 2, the value
    # this was hardcoded to) so submission depth can be varied independently of
    # the worker/thread count — the two used to move together, which is why the
    # worker sweep could not attribute its win to one or the other. Absolute
    # rather than a delta because the discriminating case (MANY threads, SHALLOW
    # window) needs in_flight < workers, unexpressible as a positive delta.
    # With fetch-ahead on, the auto window widens to cover the fetch pool —
    # see _submission_window for the two rejected (silently inert) combinations.
    # Validate what the SESSION set, then let the gate decide whether this scan is
    # big enough to arm it — in that order, so a mis-set depth raises on every scan
    # rather than only on the ones large enough to reach the fetch pool.
    _validate_fetch_ahead(remote_decode_workers, fetch_ahead, in_flight_limit_override)
    fetch_ahead = _gated_fetch_ahead(
        fetch_ahead, fetch_ahead_min_blocks,
        _count_remote_fetch_blocks(work_items, src.block_ids,
                                   [src._rg_num_rows(p, rg) for p, rg in work_items]),
    )
    in_flight_limit = _submission_window(
        decode_workers, remote_decode_workers, fetch_ahead, in_flight_limit_override)
    if in_flight_limit < 1:
        in_flight_limit = 1
    est_rg = max_rg_bytes * 2
    dyn_pool_size = est_rg * (in_flight_limit + 1)
    if dyn_pool_size < 256*1024*1024:
        dyn_pool_size = 256*1024*1024
    src.in_flight_limit = in_flight_limit
    src.pipeline = CppIOPipeline(
        decode_workers=decode_workers,
        queue_capacity=1024,
        pool_size=dyn_pool_size,
        http_tuning=http_tuning,
        coalesce_tuning=coalesce_tuning,
        auth_header=_native_auth_header(filesystem),
        # Armed only when something is remote: a local-only scan gets the
        # validated window but no idle fetch threads.
        fetch_ahead=fetch_ahead if _any_remote_path(paths) else 0,
        cache_versions=(None if versions is None else
                        {orig_to_cpp.get(p, p): versions[p] for p in paths}),
    )
    # Phase 2: pushed per-value predicates → worker dictionary decode-skip. Same
    # conjunct assumption as min/max row-group pruning above.
    if predicates:
        int_needles, str_preds, int_ranges, int_not_needles = _flatten_value_predicates(predicates)
        # Strings first: the page search takes the first registered column present
        # in a row group, and a string column is the costlier one to decode.
        for cname in str_preds:
            kind, pats, ci = str_preds[cname]
            if pats:
                src.pipeline.add_str_pred(cname, kind, pats, ci)
        for cname, needles in int_needles.items():
            if needles and cname not in str_preds:
                src.pipeline.add_int_needles(cname, needles)
        # A column with a membership/string predicate keeps that one.
        for cname, (lo, hi) in int_ranges.items():
            src.pipeline.add_int_range(cname, lo, hi)
        for cname, needles in int_not_needles.items():
            if needles:
                src.pipeline.add_int_not_needles(cname, needles)
    return src


cpdef IpcRowGroupSource open_pass2_source(
    filesystem,
    work_items,
    column_names,
    int decode_workers=0,
    file_sizes=None,
    connector=None,
    query_id=None,
    footer_bytes_cache=None,
    null_fillers=None,
    string_types=None,
    http_tuning=None,
    int in_flight_limit_override=0,
    coalesce_tuning=None,
    int fetch_ahead=0,
    int fetch_ahead_min_blocks=0,
    int remote_decode_workers=0,
):
    """Pass-2 late-materialization driver: decode only the surviving rows of the
    pre-determined ``work_items`` (``(path, rg_idx, mask_bytes)`` from pass-1).

    Returns an IpcRowGroupSource configured with explicit work items + per-row-group
    masks — no footer pruning (pass-1 already chose the row groups). The masked
    submit + the thread-safe next_vectors() consume are shared with the single-pass
    driver. Pass-1 already fetched the footers, so these are cache hits.

    ``string_types``: see `open_ipc_source`."""
    if decode_workers <= 0:
        raise ValueError(
            f"open_pass2_source needs a resolved decode width, got {decode_workers}; "
            "pass the scan's pass-1 width"
        )

    cdef IpcRowGroupSource src = IpcRowGroupSource()
    src.column_names = list(column_names)
    src.column_names_bytes = [c.encode('utf-8') for c in src.column_names]
    src.column_null_fillers = list(null_fillers) if null_fillers is not None else None
    src.column_string_types = (
        dict(zip(src.column_names_bytes, string_types)) if string_types is not None else None
    )
    src.prefetched_footers = None
    src.footer_map = new ParquetFooterMap()

    # Was an inlined copy of _sign_paths; folded back onto the shared helper so the
    # signs_urls check cannot be honoured in one place and missed in the other.
    cdef dict orig_to_cpp
    cdef dict cpp_to_orig
    orig_to_cpp, cpp_to_orig = _sign_paths(filesystem, [w[0] for w in work_items])
    src.orig_to_cpp = orig_to_cpp
    src.cpp_to_orig = cpp_to_orig
    cdef dict versions = _object_versions(filesystem, [w[0] for w in work_items])
    cdef uint64_t epoch = _PARSED_FOOTER_CACHE.new_epoch()

    cdef string path_bytes_cpp
    cdef const uint8_t* footer_buf_ptr
    cdef size_t footer_buf_size
    cdef list wi = []
    cdef list masks = []
    cdef ParquetFooterRef footer
    for path, rg_idx, mask_bytes in work_items:
        wi.append((path, rg_idx))
        masks.append(bytes(mask_bytes))
        path_bytes_cpp = path.encode('utf-8')
        if src.footer_map[0].count(path_bytes_cpp) == 0:
            footer = _PARSED_FOOTER_CACHE.get(_vkey(path, versions, path), epoch)
            if footer.get() == NULL:
                envelope, _ = _read_footer_payload(
                    orig_to_cpp.get(path, path),
                    file_sizes.get(path, -1) if file_sizes else -1,
                    footer_bytes_cache,
                    _native_auth_header(filesystem),
                    _vkey(orig_to_cpp.get(path, path), versions, path),
                )
                footer_buf_ptr = <const uint8_t*>envelope
                footer_buf_size = len(envelope)
                footer = _PARSED_FOOTER_CACHE.put(
                    _vkey(path, versions, path),
                    _parse_footer_nogil(footer_buf_ptr, footer_buf_size), epoch)
            src.footer_map[0][path_bytes_cpp] = footer
    src.work_items = wi
    src.masks = masks
    src.n_items = len(wi)
    if src.n_items == 0:
        return src
    src._assign_blocks()
    # Same order as the single-pass path: validate the configured depth, then gate.
    _validate_fetch_ahead(remote_decode_workers, fetch_ahead, in_flight_limit_override)
    fetch_ahead = _gated_fetch_ahead(
        fetch_ahead, fetch_ahead_min_blocks,
        _count_remote_fetch_blocks(wi, src.block_ids,
                                   [src._rg_num_rows(p, rg) for p, rg in wi]),
    )
    src.in_flight_limit = max(1, _submission_window(
        decode_workers, remote_decode_workers, fetch_ahead, in_flight_limit_override))
    src.pipeline = CppIOPipeline(
        decode_workers=decode_workers,
        queue_capacity=1024,
        pool_size=256*1024*1024,
        http_tuning=http_tuning,
        coalesce_tuning=coalesce_tuning,
        auth_header=_native_auth_header(filesystem),
        fetch_ahead=fetch_ahead if _any_remote_path([p for p, _, _ in work_items]) else 0,
        cache_versions=(None if versions is None else
                        {orig_to_cpp.get(p, p): versions[p] for p, _, _ in work_items}),
    )
    return src


cdef class NativeScanPlan:
    """Planning-time output for the fully-native (zero-Python) scan-pull path used
    by the pure C++ morsel-driven engine
    (src/cpp/engine/native_parquet_scan_source.hpp).

    Built ONCE, on the Python planning thread, by `open_native_scan_plan` — footer
    fetch, row-group pruning, and pool sizing are genuinely planning work (per
    CLAUDE.md's phase split: planning is Python, execution is native) and stay
    here. Everything this class exposes (`pipeline_ptr`, `footer_map`,
    `work_items`) is a raw C++ handle; the native engine's Source reads them
    directly and never calls back into this module — or any Python object —
    during its per-morsel pull loop.

    Scope (see `open_native_scan_plan`): local files, plus remote files whose paths
    the caller's filesystem rewrites to signed fetch URLs; no prefetched-footer dicts,
    no pass-2 masks. Remote row-group pruning is min/max-stats only — the C++ bloom
    probe reads via ifstream and cannot open a URL. The native
    Source itself further requires every decoded column to land on a supported
    fixed-width direct kind (INT64/FLOAT32/FLOAT64, dense or dict — the types
    NumericFilterOperator already supports); it fails loud on anything else
    (VARCHAR, BOOL, DECIMAL128, pool-path) rather than silently falling back.

    `close()` must be called exactly once when the scan is done."""
    # C attributes declared in pool_reader.pxd; only method bodies here.

    def __cinit__(self):
        self.pipeline_ptr = NULL
        self.footer_map = NULL
        self.in_flight_limit = 0
        self.window_bytes = 0
        self.n_items = 0
        self.pruned_items = 0
        # -1 = no runtime bound wired (see the pxd). Only the Source overwrites it.
        self.row_groups_pruned_runtime = -1
        # -1 = no bloom probe planned (see the pxd). Only the Source overwrites it.
        self.row_groups_pruned_bloom = -1
        self.remote_bloom_bytes = 0
        self.remote_bloom_files_over_budget = 0
        self.scan_identity = None
        self._closed = False
        self._drained = False
        self._pool = None
        self.footer_fetch_ns = 0
        self.fetch_paths = {}

    def __dealloc__(self):
        self.close()

    @property
    def row_group_count(self):
        """Number of row groups this scan will read (its surviving work-item
        count). With a pushed predicate (WP-02) this is post-pruning; see
        `pruned_row_group_count` for the number min/max + bloom pruning excluded."""
        return self.n_items

    @property
    def pruned_row_group_count(self):
        """Row groups excluded by pushed-predicate min/max + bloom pruning at plan
        time (WP-02). 0 when no predicates are pushed. `row_group_count +
        pruned_row_group_count` == every row group in the projected files."""
        return self.pruned_items

    @property
    def bloom_pruned_row_groups(self):
        """Row groups the run-time REMOTE bloom round excluded (units the scan walked
        past unsubmitted because a landed bloom proved them empty), or None when no
        probe was planned for this scan. None and 0 differ, as for the runtime
        bound: 0 means the round ran and excluded nothing (or landed after every
        unit had been submitted)."""
        if self.row_groups_pruned_bloom < 0:
            return None
        return int(self.row_groups_pruned_bloom)

    @property
    def row_groups_decoded(self):
        """RUN-TIME: row groups this plan's pipeline actually decoded (a submitted
        row group a cancel skipped is not counted). 0 for a plan with no pipeline
        (answered at plan time). Read after the drain, before close_scan_plans."""
        # A plan closed at plan time (answered from statistics) decoded nothing.
        if self._closed or self.pipeline_ptr == NULL:
            return 0
        return int(self.pipeline_ptr.row_groups_decoded())

    @property
    def rows_decoded(self):
        """RUN-TIME: footer rows of the row groups counted by `row_groups_decoded` —
        the rows the scan read, before any in-scan filtering (page index, dictionary
        skip, prefilter). Only the native Sources pass row counts to the pipeline."""
        # A plan closed at plan time (answered from statistics) decoded nothing.
        if self._closed or self.pipeline_ptr == NULL:
            return 0
        return int(self.pipeline_ptr.rows_decoded())

    @property
    def key_filter_rows(self):
        """RUN-TIME: (rows in, rows out) of the runtime join KEY filters tested in
        this scan's decode workers, or None when no row met one (none armed, or the
        scan decoded nothing)."""
        if self._closed or self.pipeline_ptr == NULL:
            return None
        cdef uint64_t rows_in = self.pipeline_ptr.key_filter_rows_in()
        if rows_in == 0:
            return None
        return (int(rows_in), int(self.pipeline_ptr.key_filter_rows_out()))

    @property
    def runtime_pruned_row_groups(self):
        """Row groups the RUNTIME min/max join bound excluded beyond what plan-time
        pruning had already dropped, or None when no bound was wired for this scan.

        None and 0 mean different things and any telemetry fold must keep them
        apart: None is "no eligible join fed this scan", 0 is "a bound was applied
        and the data layout did not support pruning". Reading a 0 as an absent
        feature is exactly the misreading docs/RUNTIME_MINMAX_FILTER_DESIGN.md
        §5.5 warns about."""
        if self.row_groups_pruned_runtime < 0:
            return None
        return int(self.row_groups_pruned_runtime)

    @property
    def surviving_row_count(self):
        """Total row count across the SURVIVING (non-pruned) work items — i.e. the
        rows this scan will actually decode/emit before any relocated residual
        filter runs downstream. Plan-time only (no runtime filter selectivity;
        that lives on the downstream ExprFilter operator's own records_in/out)."""
        cdef int64_t total = 0
        cdef Py_ssize_t i, n = self.work_items.size()
        cdef string path_bytes
        cdef int rg_idx
        for i in range(n):
            path_bytes = self.work_items[i].first
            rg_idx = self.work_items[i].second
            total += deref(self.footer_map[0][path_bytes]).row_groups[rg_idx].num_rows
        return total

    def diagnostics(self):
        """IO-pipeline counters for this native scan — the GCS/HTTP visibility the
        native path was previously missing (the trampoline path exposes the same via
        CppIOPipeline.diagnostics()). Must be called BEFORE close() tears the pipeline
        down. Returns {} once closed so the harvest is order-safe."""
        if self._closed or self.pipeline_ptr == NULL:
            return {}
        cdef int i
        cdef int n_buckets = self.pipeline_ptr.http_latency_bucket_count()
        # List of MAPS, not tuples — persisted to Firestore, which rejects
        # arrays-of-arrays (see CppIOPipeline.diagnostics()).
        cdef list latency_histogram = [
            {"le_ms": self.pipeline_ptr.http_latency_bucket_bound_ms(i),
             "count": self.pipeline_ptr.http_latency_bucket(i)}
            for i in range(n_buckets)
        ]
        cdef dict pool_stats = self._pool.py_get_stats()
        return {
            "http_request_count": self.pipeline_ptr.http_request_count(),
            "http_fetch_ops": self.pipeline_ptr.http_fetch_ops(),
            "http_retries": self.pipeline_ptr.http_retries(),
            "http_latency_histogram_ms": latency_histogram,
            "worker_blocked_ns": self.pipeline_ptr.worker_blocked_ns(),
            "spin_iterations": self.pipeline_ptr.spin_iterations(),
            "enqueue_count": self.pipeline_ptr.enqueue_count(),
            # The scan's real IO volume. The native engine's per-operator
            # bytes_in/bytes_out are a rows*cols*8 estimate of the morsel that
            # survived filtering and LIMIT, so they cannot report this.
            "bytes_fetched": self.pipeline_ptr.bytes_fetched(),
            # What the scan actually decoded (run time; see row_groups_decoded).
            "row_groups_decoded": self.pipeline_ptr.row_groups_decoded(),
            "rows_decoded": self.pipeline_ptr.rows_decoded(),
            # Fetch-ahead: see CppIOPipeline.diagnostics() — same two counters, so
            # the native path can prove the knob bound and see the waste.
            "fetch_ahead_depth": self.pipeline_ptr.fetch_ahead_depth(),
            "prefetch_discarded_bytes": self.pipeline_ptr.prefetch_discarded_bytes(),
            "gcs_transport": "grpc" if self.pipeline_ptr.gcs_grpc_connections() > 0 else "rest",
            "http_stalls": self.pipeline_ptr.http_stalls(),
            "http_ceiling_timeouts": self.pipeline_ptr.http_ceiling_timeouts(),
            "fetch_in_flight_peak": self.pipeline_ptr.fetch_in_flight_peak(),
            "request_cap": draken_io_requests_cap(),
            "request_cap_wait_ns": self.pipeline_ptr.request_cap_wait_ns(),
            "fetch_in_flight_avg": _in_flight_avg(self.pipeline_ptr.fetch_request_ns(),
                                                  self.pipeline_ptr.fetch_span_ns()),
            # Memory admission + PageIndex read-backs — see CppIOPipeline.diagnostics().
            "memory_budget_bytes": self.pipeline_ptr.memory_budget_bytes(),
            "memory_held_high_watermark": self.pipeline_ptr.memory_held_high_watermark(),
            "admission_blocked_ns": self.pipeline_ptr.admission_blocked_ns(),
            "admission_waits": self.pipeline_ptr.admission_waits(),
            "page_index_pages_pruned": self.pipeline_ptr.page_index_pages_pruned(),
            "decode": self.pipeline_ptr.decode_stats(),
            "whole_file_mapped_row_groups": self.pipeline_ptr.whole_file_mapped_row_groups(),
            "page_index_bytes_pruned": self.pipeline_ptr.page_index_bytes_pruned(),
            "page_index_row_groups_pruned": self.pipeline_ptr.page_index_row_groups_pruned(),
            "page_index_rows_all_pass": self.pipeline_ptr.page_index_rows_all_pass(),
            "page_index_fetches": self.pipeline_ptr.page_index_fetches(),
            "page_index_bytes_fetched": self.pipeline_ptr.page_index_bytes_fetched(),
            "page_index_gate_declines": self.pipeline_ptr.page_index_gate_declines(),
            # C7 chunk cache hits that cost no IO: remote chunks never requested
            # (compressed bytes) and local small chunks never pread.
            "chunk_cache_get_skipped_chunks": self.pipeline_ptr.cc_get_skipped_chunks(),
            "chunk_cache_get_skipped_bytes": self.pipeline_ptr.cc_get_skipped_bytes(),
            "chunk_cache_pread_skipped_chunks": self.pipeline_ptr.cc_pread_skipped_chunks(),
            "chunk_cache_pread_skipped_bytes": self.pipeline_ptr.cc_pread_skipped_bytes(),
            # Remote bloom round: probes answered by the process bloom cache vs
            # fetched, and the cache's bytes (bloom_bytes_cache.hpp).
            "bloom_cache_hits": self.pipeline_ptr.bloom_cache_hits(),
            "bloom_cache_misses": self.pipeline_ptr.bloom_cache_misses(),
            "bloom_cache_bytes": self.pipeline_ptr.bloom_cache_bytes(),
            # The bloom bytes this scan planned to read, and the remote files left
            # unprobed by REMOTE_BLOOM_ROUND_PERCENT.
            "remote_bloom_bytes": self.remote_bloom_bytes,
            "remote_bloom_files_over_budget": self.remote_bloom_files_over_budget,
            # Scan prefilter: rows reaching the worker-side predicate / surviving it.
            "prefilter_rows_in": self.pipeline_ptr.prefilter_rows_in(),
            "prefilter_rows_out": self.pipeline_ptr.prefilter_rows_out(),
            # Runtime join KEY filter: rows tested against a build side's key filter
            # in the decode workers / kept (docs/VELOX_BORROW_PLAN.md item 1).
            "key_filter_rows_in": self.pipeline_ptr.key_filter_rows_in(),
            "key_filter_rows_out": self.pipeline_ptr.key_filter_rows_out(),
            # Settlement: rows proven to pass without the predicate running — by
            # statistics (range) or by the page search alone (string).
            "settled_rows": self.pipeline_ptr.settled_rows(),
            # The submission window this scan actually ran — the read-back that
            # proves `parquet_io_in_flight_limit` reached the NATIVE path, which
            # it did not before 2026-09-16. 0 is not a valid window, so a reading
            # here is always the real number, auto (max(workers, fetch_ahead) + 2)
            # or the override.
            "in_flight_limit": self.in_flight_limit,
            # The scan's MemoryPool, sized at plan time for every projected column
            # (`dyn_pool_size`), against what the pool path actually held. Only
            # columns direct_kind_for() sends to DK_POOL are written into it.
            "scan_pool_reserved_bytes": pool_stats["total_size"],
            "scan_pool_peak_used_bytes": pool_stats["peak_used_size"],
            "scan_pool_commits": pool_stats["commits"],
            "scan_pool_failed_reservations": pool_stats["failed_commits"],
        }

    def set_chunk_cache_admit(self, bint admit):
        """C7: whether this scan may FILL the cross-query chunk cache (hits are
        always used). Must be called before execution submits any row group —
        `execute_native` sets it on every scan plan before the engine starts.
        A plan already closed (e.g. answered at plan time) submits nothing, so
        there is no pipeline to configure."""
        if self._closed or self.pipeline_ptr == NULL:
            return
        self.pipeline_ptr.set_chunk_cache_admit(admit)

    def set_pass1_predicate(self, size_t fn, size_t ctx, list columns):
        """R3 latmat: push the pass-1 predicate onto this plan's decode workers so the
        match runs there (nogil, in parallel) rather than serially on the consumer
        thread. `fn` is opteryx_pass1_predicate_eval's address (get_pass1_eval_fn_ptr),
        `ctx` a Pass1PredCtx* the CALLER must keep alive for the scan's life, `columns`
        the predicate's PHYSICAL column names in the ctx's col_idx order.

        rugo evaluates it only for column shapes it can view without a copy (the direct
        string and fixed-width kinds — see pass1_build_dv_view); anything else comes back
        with an empty survivor_mask and LatmatScanSource evaluates the identical program
        itself over the built columns. rugo tags those views from the decoded buffers,
        which is only the physical layout; the ctx carries the plan's DrakenType per
        column and the eval entry stamps it before running, so the worker sees the same
        operands the consumer's own fallback would. The CALLER must still have checked
        pass1_worker_predicate_admissible before pushing at all — a type whose meaning
        lives in a logical descriptor cannot be rebuilt from a view at any tag.
        An empty plan (every row group pruned) has no pipeline — nothing to push to."""
        cdef vector[string] v
        cdef bytes b
        if self.pipeline_ptr == NULL:
            return
        for c in columns:
            b = c if isinstance(c, bytes) else str(c).encode('utf-8')
            v.push_back(<string>b)
        self.pipeline_ptr.set_pass1_predicate(<void*>fn, <void*>ctx, v)

    def set_scan_prefilter(self, size_t fn, size_t ctx, list columns):
        """Make a pushed predicate THIS scan's filter, evaluated on the decode
        workers (docs/PARQUET_SELECTIVE_DECODE_DESIGN.md §2.1): each row group
        decodes its predicate columns, runs the predicate, and decodes the other
        columns for the survivors only; a row group with no survivor is dropped
        before they are decoded. Same `fn`/`ctx`/`columns` contract as
        set_pass1_predicate, and the CALLER must have checked
        pass1_worker_predicate_admissible. The Source gathers the predicate
        columns by the worker's survivor mask, and runs the same program itself
        for a row group the worker could not evaluate."""
        if self.pipeline_ptr == NULL:
            return
        self.set_pass1_predicate(fn, ctx, columns)
        self.pipeline_ptr.set_prefilter(True)

    def set_range_settle(self):
        """Arm range settlement (ParquetIOPipeline::set_range_settle): the
        prefilter's predicate is EXACTLY the AND of this scan's int range
        conjuncts, over predicate columns nothing downstream reads — the caller
        (compiler._arm_scan_prefilter) proved both. Row groups / pages the
        statistics prove ALL-PASS then skip decoding and evaluating those columns.
        Raises if the pipeline does not hold a range for every predicate column."""
        if self.pipeline_ptr == NULL:
            return
        self.pipeline_ptr.set_range_settle(True)

    def set_string_settle(self):
        """Arm string settlement (ParquetIOPipeline::set_string_settle): the
        prefilter's predicate is EXACTLY one contains / not-contains conjunct over
        one predicate column nothing downstream reads — the caller
        (compiler._arm_scan_prefilter) proved both. The page search then decides
        that column's rows without materialising it or re-running the predicate.
        Raises if the pipeline does not hold a searched kind 4/5 conjunct for it."""
        if self.pipeline_ptr == NULL:
            return
        self.pipeline_ptr.set_string_settle()

    cpdef void drain(self):
        """Cancel the IO pipeline and wait until nothing is in flight — including a
        remote bloom round that outlived its scan — without freeing it, so
        diagnostics() read afterwards count every request. close() drains first."""
        if self._closed or self._drained:
            return
        self._drained = True
        if self.pipeline_ptr != NULL:
            # GIL released: wait_shutdown blocks until in-flight fetch/decode work
            # drains, which on GCS took >5s at teardown - holding the GIL froze the
            # whole process and uvicorn killed the worker as hung (odata 503s).
            with nogil:
                self.pipeline_ptr.cancel()
                self.pipeline_ptr.wait_shutdown()

    cpdef void close(self):
        if self._closed:
            return
        self.drain()
        self._closed = True
        if self.pipeline_ptr != NULL:
            del self.pipeline_ptr
            self.pipeline_ptr = NULL
        if self.footer_map != NULL:
            del self.footer_map
            self.footer_map = NULL


cpdef NativeScanPlan open_native_scan_plan(
    paths,
    column_names,
    int decode_workers=4,
    predicates=None,
    file_sizes=None,
    string_types=None,
    decimal_columns=None,
    array_columns=None,
    logical_coerce=None,
    widen_types=None,
    declared_shapes=None,
    hash_key_columns=None,
    length_only_columns=None,
    pool=None,
    filesystem=None,
    footer_bytes_cache=None,
    int fetch_ahead=0,
    int fetch_ahead_min_blocks=0,
    int remote_decode_workers=0,
    int in_flight_limit_override=0,
    http_tuning=None,
    coalesce_tuning=None,
    coverage=None,
    ScanFooters footers=None,
):
    """Plan-time setup for the fully-native scan-pull path (see `NativeScanPlan`).

    ``footers``: the scan's footers as the gate (`native_scan_rejection`) acquired
    them; read before any cache, and filled with any this call acquires. None: a
    fresh holder, so this call's own walk still never relies on the evicting cache.

    ``coverage`` (P3/P4, docs/MANIFEST_SUM_STATISTIC_DESIGN.md §7):
    ``(terms, aggs, keys)`` asking which kept row groups the aggregate above this
    scan (ungrouped, or GROUP BY ``keys``) can be answered for from footer
    statistics alone. Those are left out of the work
    list and folded into ``plan.coverage_seed``; row groups the exact terms prove
    empty are left out too. None: no coverage, the work list is exactly the
    pruned one.
    Mirrors `open_ipc_source`'s footer-fetch + row-group pruning + pool sizing,
    reusing the same helpers, but returns raw C++ handles instead of a Cython
    `IpcRowGroupSource` — no prefetched-footer dicts, no pass-2 masks (see
    `NativeScanPlan`'s docstring for the rest of the scope boundary).

    ``filesystem`` supplies the signed-URL rewrite for remote (gs://) scans, the
    same hook `open_ipc_source` uses; pass None for a purely local scan. KEYING,
    which is the subtle part:

    * ``footer_map`` and ``work_items`` are keyed by the SIGNED FETCH URL, because
      the C++ Source uses `work_items[i].first` for BOTH the footer_map lookup and
      the `submit_row_group` fetch (native_parquet_scan_source.hpp) — one string,
      two jobs, so it has to be the one libcurl can resolve.
    * ``_PARSED_FOOTER_CACHE`` and the shared cross-instance tier stay keyed by the
      ORIGINAL path. A signed URL carries an expiring signature, so keying the
      persistent caches by it would miss on every query.

    Signing happens HERE, at plan time, rather than at first-morsel like the
    trampoline's `_ensure_scan_started`. That lengthens the window between signing
    and last use by the plan→execute gap; the signature lifetime must still cover
    the query, exactly as it must on the trampoline path.

    ``pool`` (Gap #3 Phase 2b): the query's exec ``CppThreadPool``, if the caller
    has one available (see ``execute_native``/``compile_to_native``). When given,
    the scan's decode work SHARES that pool (tagged high-priority internally by
    ``ParquetIOPipeline``) instead of constructing its own — one CPU budget instead
    of two uncoordinated ones. ``None`` (the default) is fully supported and
    unchanged from pre-Phase-2b behaviour: the pipeline self-constructs an
    exclusive pool sized to ``decode_workers``, e.g. EXPLAIN-only planning, tests
    that call this directly, or any caller outside the main query-execution path."""
    cdef NativeScanPlan plan = NativeScanPlan()
    plan.footer_map = new ParquetFooterMap()
    if footers is None:
        footers = ScanFooters()
    plan.column_names = [c.encode('utf-8') for c in column_names]
    # Per-column declared string DrakenType (0 = non-string). Kept parallel to
    # column_names so the native Source tags each string column and routes DK_POOL
    # string columns to the varchar decoder (WP-01).
    cdef Py_ssize_t _sti
    if string_types is not None:
        for _sti in range(len(column_names)):
            plan.string_types.push_back(<int>string_types[_sti])
    else:
        for _sti in range(len(column_names)):
            plan.string_types.push_back(0)
    # E37: per-column key flag (1 = this column is a GROUP BY/JOIN/DISTINCT key
    # downstream → carry its hash seed). Default all-zero → no sidecar built.
    if hash_key_columns is not None:
        for _sti in range(len(column_names)):
            plan.hash_key_columns.push_back(<uint8_t>hash_key_columns[_sti])
    else:
        for _sti in range(len(column_names)):
            plan.hash_key_columns.push_back(0)
    # Per-column length-only flag (1 = nothing in the plan reads this column's
    # bytes, only its length). Default all-zero → decode is byte-for-byte
    # unchanged for every caller that does not opt in.
    if length_only_columns is not None:
        for _sti in range(len(column_names)):
            plan.length_only_columns.push_back(<uint8_t>length_only_columns[_sti])
    else:
        for _sti in range(len(column_names)):
            plan.length_only_columns.push_back(0)
    # WP-11: parallel decimal-routing flags + packed logical-coercion plan. Both
    # default to all-zero (no coercion) so pre-WP-11 callers are unchanged.
    if decimal_columns is not None:
        for _sti in range(len(column_names)):
            plan.decimal_columns.push_back(<uint8_t>decimal_columns[_sti])
    else:
        for _sti in range(len(column_names)):
            plan.decimal_columns.push_back(0)
    if logical_coerce is not None:
        for _sti in range(len(column_names)):
            plan.logical_coerce.push_back(<int>logical_coerce[_sti])
    else:
        for _sti in range(len(column_names)):
            plan.logical_coerce.push_back(0)
    # Per-column declared numeric width (0 = no widening planned for it). Default
    # all-zero, so a caller that does not supply one decodes exactly as before.
    if widen_types is not None:
        for _sti in range(len(column_names)):
            plan.widen_types.push_back(<int>widen_types[_sti])
    else:
        for _sti in range(len(column_names)):
            plan.widen_types.push_back(0)
    # R6: per-column ARRAY (parquet LIST) flag. Defaults to all-zero so every
    # pre-R6 caller keeps the exact fail-loud behaviour on an unflagged DK_POOL.
    if array_columns is not None:
        for _sti in range(len(column_names)):
            plan.array_columns.push_back(<uint8_t>array_columns[_sti])
    else:
        for _sti in range(len(column_names)):
            plan.array_columns.push_back(0)
    # A catalog table's declared shape for each nested column ({name: NestedField.flatten()}), parallel
    # to column_names; an empty entry means none.
    cdef vector[DeclaredNode] _empty_declared
    for _sti in range(len(column_names)):
        _col = column_names[_sti]
        _col = _col.decode("utf-8") if isinstance(_col, bytes) else _col
        _flat = declared_shapes.get(_col) if declared_shapes is not None else None
        plan.declared_shapes.push_back(_declared_nodes(_flat) if _flat is not None else _empty_declared)

    cdef string path_bytes_cpp
    cdef const uint8_t* footer_buf_ptr
    cdef size_t footer_buf_size
    cdef const RowGroupStats* rgp
    cdef ParquetFooterRef footer
    cdef const FileStats* fsp
    cdef size_t rg_i, ci
    cdef int64_t max_rg_bytes = 0
    cdef int64_t rg_bytes
    cdef int64_t est_rg, dyn_pool_size
    cdef uint64_t _footer_t0
    cdef str fetch_url
    cdef dict orig_to_cpp
    # The reverse map is discarded: the native Source never reports a path back to
    # Python (work_items[i].first is consumed entirely inside C++ — footer lookup and
    # submit_row_group), so there is nothing to translate back for telemetry.
    orig_to_cpp, _ = _sign_paths(filesystem, paths)
    plan.fetch_paths = orig_to_cpp
    cdef dict versions = _object_versions(filesystem, paths)

    # Batched, shared-tier remote footer acquisition into `footers` (ORIGINAL-path
    # keyed; plan.footer_map is FETCH-url keyed), which the loop below reads first.
    # The parsed cache cannot be the hand-off: it evicts. Without this pre-pass the
    # loop would fall into the serial, GIL-held `_read_footer_payload` once per
    # remote file.
    _footer_t0 = time.perf_counter_ns()
    _acquire_remote_footers(paths, orig_to_cpp, file_sizes, footer_bytes_cache,
                            &footers.footers, None, footers.epoch, _native_auth_header(filesystem), versions)
    plan.footer_fetch_ns += time.perf_counter_ns() - _footer_t0

    # PROTOTYPE (2026-08-14, unratified) — H5: batch the LOCAL cold footers the
    # way the remote pre-pass above already batches remote ones. The serial
    # fallback in the loop below costs ~3ms per cold local footer (open + two
    # dependent tail preads at device latency), a fixed ~0.3s plan-time tax on
    # a 100-file cold scan. `_fetch_footers_many` fans the local reads across
    # threads in C++ (GIL released for the whole batch); parsing stays here,
    # serial — it is microseconds. A cache HIT here also fills the footer_map
    # slot (a shared reference, no copy), exactly as the loop below would.
    _local_miss_paths = []
    _local_miss_urls = []
    for path in paths:
        fetch_url = orig_to_cpp.get(path, path)
        if not _is_local_path(fetch_url):
            continue
        path_bytes_cpp = fetch_url.encode('utf-8')
        if plan.footer_map[0].count(path_bytes_cpp) != 0:
            continue
        if footers.footers.count(path.encode('utf-8')) != 0:
            plan.footer_map[0][path_bytes_cpp] = footers.footers[path.encode('utf-8')]
            continue
        footer = _PARSED_FOOTER_CACHE.get(_vkey(path, versions, path), footers.epoch)
        if footer.get() != NULL:
            plan.footer_map[0][path_bytes_cpp] = footer
        else:
            _local_miss_paths.append(path)
            _local_miss_urls.append(fetch_url)
    if len(_local_miss_paths) > 1:
        _footer_t0 = time.perf_counter_ns()
        _local_envs = _fetch_footers_many(
            _local_miss_urls,
            [file_sizes.get(p, -1) if file_sizes else -1 for p in _local_miss_paths],
        )
        for _lm_i in range(len(_local_miss_paths)):
            path = _local_miss_paths[_lm_i]
            envelope = _local_envs[_lm_i]
            path_bytes_cpp = _local_miss_urls[_lm_i].encode('utf-8')
            footer_buf_ptr = <const uint8_t*>envelope
            footer_buf_size = len(envelope)
            plan.footer_map[0][path_bytes_cpp] = _PARSED_FOOTER_CACHE.put(
                _vkey(path, versions, path), _parse_footer_nogil(footer_buf_ptr, footer_buf_size),
                footers.epoch)
        plan.footer_fetch_ns += time.perf_counter_ns() - _footer_t0

    cdef _CoverageRequest request = None if coverage is None else _CoverageRequest(coverage)
    cdef int verdict
    cdef double bloom_waste_ratio
    cdef int64_t bloom_max_bytes
    bloom_waste_ratio, bloom_max_bytes = _bloom_coalesce_policy(coalesce_tuning)
    # Remote bloom membership: the chunk names whose bytes a remote file's blooms
    # are weighed against (the projection plus the predicate columns, which the
    # scan reads too), and the probe being filled.
    cdef set bloom_projected = {c.encode('utf-8') for c in column_names}
    for pred in (predicates or []):
        bloom_projected.add(pred[0].encode('utf-8'))
    cdef ParquetBloomProbe bprobe
    cdef dict remote_probes
    cdef _PrunePredicates prune_preds = _prepare_prune_predicates(predicates or [])
    # ONE pass per file builds the C++ work list and everything sized from it — the
    # largest projected row group (pool sizing), whether anything is remote, the remote items the fetch-block count needs: the path is
    # encoded once, the footer looked up once, the projected chunk indices resolved
    # once, and the per-row-group loop touches C++ data only. It used to emit a
    # Python (path, rg) tuple per row group and walk that list three more times,
    # re-encoding the path and re-finding the footer per item (MEASURED 2026-10-25,
    # ClickBench Q01, 1,114 row groups: compile 1.16 ms of a 6.8 ms query).
    #
    # The projected chunk INDICES are resolved once per FILE — a parquet file's row
    # groups all list their chunks in the file's schema leaf order. Matching by name
    # per row group per column built a Python bytes object for every chunk in the
    # footer: at 64k row groups over 105 columns that was ~166k allocations and
    # ~20 ms of the plan time of EVERY query (measured 2026-09-24).
    cdef vector[string] proj_names
    for name in column_names:
        proj_names.push_back(name.encode('utf-8'))
    cdef vector[size_t] proj_idx
    cdef size_t pk
    cdef const RowGroupStats* rg0
    cdef bint scan_remote
    cdef bint _remote_scan = False
    cdef list remote_work_items = []
    for path in paths:
        # Per file: pruning and probe planning over a large table is minutes of plan time.
        raise_if_cancelled()
        fetch_url = orig_to_cpp.get(path, path)
        path_bytes_cpp = fetch_url.encode('utf-8')
        if plan.footer_map[0].count(path_bytes_cpp) == 0:
            # Cache key is the ORIGINAL path (stable); map key is the FETCH url.
            if footers.footers.count(path.encode('utf-8')) != 0:
                footer = footers.footers[path.encode('utf-8')]
            else:
                footer = _PARSED_FOOTER_CACHE.get(_vkey(path, versions, path), footers.epoch)
            if footer.get() == NULL:
                # Not "compile" — a real network round-trip (cold cache), timed on its
                # own so it cannot hide inside whatever span calls this function. Only
                # LOCAL files reach here: `_acquire_remote_footers` above has already
                # put every remote footer in `footers`.
                _footer_t0 = time.perf_counter_ns()
                envelope, _ = _read_footer_payload(
                    fetch_url, file_sizes.get(path, -1) if file_sizes else -1, None,
                    _native_auth_header(filesystem)
                )
                footer_buf_ptr = <const uint8_t*>envelope
                footer_buf_size = len(envelope)
                footer = _PARSED_FOOTER_CACHE.put(
                    _vkey(path, versions, path), _parse_footer_nogil(footer_buf_ptr, footer_buf_size),
                    footers.epoch)
                plan.footer_fetch_ns += time.perf_counter_ns() - _footer_t0
            plan.footer_map[0][path_bytes_cpp] = footer
        fsp = plan.footer_map[0][path_bytes_cpp].get()
        # None for remote — blooms are read with pread, which cannot read a URL, so
        # a remote scan prunes on min/max stats only.
        bloom_path = fetch_url if _is_local_path(fetch_url) else None
        kept = _prune_row_groups(deref(fsp), prune_preds, bloom_path,
                                 bloom_waste_ratio, bloom_max_bytes)
        plan.pruned_items += <int>fsp.row_groups.size() - len(kept)
        # A REMOTE file's blooms are not read here (that would be a serial round
        # trip before the data plan): the tests are attached to its work items and
        # the native scan issues them in its first fetch round.
        remote_probes = None
        if predicates and _is_remote_url(fetch_url):
            file_probes = _remote_bloom_probes(deref(fsp), kept, predicates, bloom_projected)
            # Every planned bloom is read in one round, on no memory account: a file
            # whose blooms would take the scan past the cap is scanned unprobed.
            file_bloom_bytes = 0
            for b_off, b_len in {(p[1], p[2]) for p in file_probes}:
                file_bloom_bytes += b_len
            if (file_probes and _REMOTE_BLOOM_ROUND_MAX_BYTES > 0 and
                    plan.remote_bloom_bytes + file_bloom_bytes > _REMOTE_BLOOM_ROUND_MAX_BYTES):
                plan.remote_bloom_files_over_budget += 1
                file_probes = []
            else:
                plan.remote_bloom_bytes += file_bloom_bytes
            for rg_b, b_off, b_len, b_needles in file_probes:
                if remote_probes is None:
                    remote_probes = {}
                remote_probes.setdefault(rg_b, []).append((b_off, b_len, b_needles))
        # Per file: the scan's remote flag (and the fetch-block count) is a
        # gs:// / http(s):// path.
        scan_remote = _any_remote_path((fetch_url,))
        proj_idx.clear()
        if fsp.row_groups.size() > 0:
            rg0 = &fsp.row_groups[0]
            for pk in range(proj_names.size()):
                for ci in range(rg0.columns.size()):
                    if rg0.columns[ci].name == proj_names[pk]:
                        proj_idx.push_back(ci)
                        break
        for rg_i in kept:
            if request is not None:
                verdict = parquet_cover_row_group(deref(fsp), <size_t>rg_i, request.req.spec,
                                                  request.req.acc)
                if verdict == 1:
                    plan.covered_items += 1
                    continue
                if verdict == 0:
                    plan.coverage_disjoint_items += 1
                    continue
            if remote_probes is not None and rg_i in remote_probes:
                for b_off, b_len, b_needles in remote_probes[rg_i]:
                    bprobe.item = <int32_t>plan.work_items.size()
                    bprobe.offset = b_off
                    bprobe.length = b_len
                    bprobe.needles.clear()
                    for b_needle in b_needles:
                        bprobe.needles.push_back(<bytes>b_needle)
                    plan.bloom_probes.push_back(bprobe)
            # The work item carries the FETCH url: it is what the Source fetches.
            plan.work_items.push_back(pair[string, int](path_bytes_cpp, <int>rg_i))
            rgp = &fsp.row_groups[rg_i]
            rg_bytes = 0
            for ci in proj_idx:
                if rgp.columns[ci].total_uncompressed_size > 0:
                    rg_bytes += rgp.columns[ci].total_uncompressed_size
            if rg_bytes > max_rg_bytes:
                max_rg_bytes = rg_bytes
            if scan_remote:
                _remote_scan = True
                remote_work_items.append((fetch_url, rg_i))

    if request is not None:
        plan.coverage_seed = coverage_seed(request.req, request.n_aggs, request.n_keys)

    plan.n_items = <int>plan.work_items.size()
    if plan.n_items == 0:
        return plan

    # No in-flight override reaches this path (see the parameter list); the
    # window is auto = workers + 2, widened to cover the fetch pool when
    # fetch-ahead is on — _submission_window also rejects an inert depth.
    # Same order as the trampoline paths: validate the configured depth, then gate.
    _validate_fetch_ahead(remote_decode_workers, fetch_ahead, 0)
    fetch_ahead = _gated_fetch_ahead(
        fetch_ahead, fetch_ahead_min_blocks,
        _count_remote_fetch_blocks_native(remote_work_items, plan.footer_map, list(column_names)),
    )
    plan.in_flight_limit = _submission_window(
        decode_workers, remote_decode_workers, fetch_ahead, in_flight_limit_override)
    est_rg = max_rg_bytes * 2
    dyn_pool_size = est_rg * (plan.in_flight_limit + 1)
    if dyn_pool_size < 256*1024*1024:
        dyn_pool_size = 256*1024*1024
    # Byte window (docs/PARQUET_WRITE_FOR_READ_SPEED.md §4.7.2): beside the
    # row-group window, admit a fetch block while the estimated bytes in flight
    # fit the arena this scan reserves, less one row group. Where the arena is
    # window × est_rg (a wide projection) the two windows agree; where it is the
    # 256 MiB floor (a narrow one) the byte window lets a long run of byte-small
    # row groups in without filling the row-group count. Remote scans only: the
    # window exists to keep fetches in flight.
    if remote_work_items and _config.PARQUET_IO_BYTE_WINDOW:
        plan.window_bytes = dyn_pool_size - est_rg
    cdef shared_ptr[PriorityPool] _shared_handle
    # LOCAL scans decode on a process-lifetime pool (`_local_decode_pool`), so no
    # query constructs or joins threads; a scan with fewer work items than threads
    # dispatches one ticket per item and the rest stay idle. This replaced a
    # per-query pool clamped to `n_items` (measured 2026-09-16: a 16-thread pool for
    # a 1-row-group scan cost 0.45 ms to join and 0.07 ms to build).
    #
    # REMOTE scans keep a pool of their own at the configured width: they are
    # latency-bound, so the fan-out is the point (the `parquet_gcs_io_workers`
    # sweep and the fetch-ahead gate rest on it), and a partially-remote scan
    # counts as remote, since one network item is enough to want the fan-out.
    #
    # `plan.in_flight_limit` above is the submission window at the configured
    # width; it stays >= n_items + 2 for a small scan, so the window never
    # serialises one.
    if pool is not None:
        _shared_handle = (<CppThreadPool>pool).pool_handle()
        plan.pipeline_ptr = new ParquetIOPipeline(_shared_handle, 1024)
    elif not _remote_scan:
        _shared_handle = _local_decode_pool(decode_workers).pool_handle()
        plan.pipeline_ptr = new ParquetIOPipeline(_shared_handle, 1024)
    else:
        plan.pipeline_ptr = new ParquetIOPipeline(decode_workers, 1024)
    # The bearer credential for remote paths that were not pre-signed (the gate
    # admitted them on it) - as every other pipeline constructor here sets it.
    _auth = _native_auth_header(filesystem)
    if _auth:
        plan.pipeline_ptr.set_auth_header(_auth.encode("utf-8"))
    # Versioned (customer) files: their version joins the chunk-cache key.
    if versions is not None:
        plan.pipeline_ptr.set_cache_versions(_cpp_cache_versions(versions, orig_to_cpp, paths))
    if _config.GCS_TRANSPORT == "grpc":
        plan.pipeline_ptr.set_gcs_transport_grpc(_config.GCS_GRPC_CONNECTIONS)
    # Armed only when something is remote (see _any_remote_path); the window
    # above was validated either way.
    if fetch_ahead > 0 and _remote_scan:
        plan.pipeline_ptr.set_fetch_ahead(fetch_ahead)
    # Per-scan IO shaping, resolved by the caller through
    # connectors/parquet_io/io_tuning (default -> env -> SET). Both are None
    # unless the caller resolved them, in which case the pipeline keeps its own
    # defaults / HttpClient::default_tuning() — the pre-2026-09-16 behaviour.
    # Set once here, at plan time, before any submit; HttpTuning travels BY
    # VALUE per request, so this never touches shared client state.
    if coalesce_tuning is not None:
        _waste_ratio, _max_bytes, _gap_bytes = coalesce_tuning
        plan.pipeline_ptr.set_coalesce_tuning(<double>_waste_ratio, <int64_t>_max_bytes,
                                              <int64_t>_gap_bytes)
    if http_tuning is not None:
        (_max_host_connections, _max_retries, _use_multiplexing, _use_pipewait,
         _force_http11, _stall_ms, _ceiling_ms, _connect_ms) = http_tuning
        plan.pipeline_ptr.set_http_tuning(
            <long>_max_host_connections, <int>_max_retries,
            <bint>_use_multiplexing, <bint>_use_pipewait, <bint>_force_http11,
            <long>_stall_ms, <long>_ceiling_ms, <long>_connect_ms,
        )
    # E37: hand the per-column key flags to the decoder so non-key string columns
    # skip the seed XXH3 entirely (the "hash only when a query needs it" gate).
    plan.pipeline_ptr.set_hash_key_columns(plan.hash_key_columns)
    plan.pipeline_ptr.set_length_only_columns(plan.length_only_columns)
    plan.pipeline_ptr.set_variant_leaf_passthrough(not _config.features.disable_variant_leaf_passthrough)
    # Phase 2: pushed per-value predicates → worker dictionary decode-skip, mirroring
    # `open_ipc_source`. Registration is what ARMS the mechanism: `dict_preds_` empty
    # leaves the guarded per-chunk dictionary probe in io_pipeline.hpp dead — so
    # without this the native path
    # decodes every data page even when no dictionary value can satisfy the
    # predicate. Plan-time row-group pruning above does NOT cover this: min/max
    # answers ranges and bloom answers equality, neither answers substring
    # containment (kinds 2..4), which only the dictionary probe can decide.
    # Same single-conjunct soundness assumption as that pruning.
    # Registered here, after construction and before the Source issues any
    # submit_row_group, per the C++ contract ("once per column before any submit").
    cdef vector[int64_t] _int_v
    cdef vector[string] _str_v
    cdef int64_t _needle
    cdef bytes _pat
    if predicates:
        int_needles, str_preds, int_ranges, int_not_needles = _flatten_value_predicates(predicates)
        # Strings first: the page search takes the first registered column present
        # in a row group, and a string column is the costlier one to decode.
        for cname in str_preds:
            kind, pats, ci = str_preds[cname]
            if pats:
                _str_v.clear()
                for p in pats:
                    _pat = p if isinstance(p, bytes) else str(p).encode('utf-8')
                    _str_v.push_back(<string>_pat)
                plan.pipeline_ptr.add_str_pred(cname.encode('utf-8'), <int>kind, _str_v, <bint>ci)
        for cname, needles in int_needles.items():
            if needles and cname not in str_preds:
                _int_v.clear()
                for _needle in needles:
                    _int_v.push_back(_needle)
                plan.pipeline_ptr.add_int_needles(cname.encode('utf-8'), _int_v)
        # A column with a membership/string predicate keeps that one.
        for cname, (lo, hi) in int_ranges.items():
            plan.pipeline_ptr.add_int_range(cname.encode('utf-8'), <int64_t>lo, <int64_t>hi)
        for cname, needles in int_not_needles.items():
            if needles:
                _int_v.clear()
                for _needle in needles:
                    _int_v.push_back(_needle)
                plan.pipeline_ptr.add_int_not_needles(cname.encode('utf-8'), _int_v)
    # A pool sink must be wired regardless — the decode worker's pool-path
    # (dk=0) branch expects one to exist even though this plan's Source never
    # routes a column there deliberately (it fails loud on dk=0 instead).
    plan._pool = MemoryPool(dyn_pool_size, name="native-scan-io", auto_resize=False)
    wire_pool_sink(plan.pipeline_ptr, plan._pool._pool)
    return plan


cdef str _footer_type_rejection(path, size_t rg_i, const string& name, str kind,
                                const string& physical, const string& logical):
    """The footer gate's refusal for one column chunk whose types do not decode as the
    requested kind."""
    return (f"column '{name.decode('utf-8', 'replace')}' (kind '{kind}') in {path} row group "
            f"{rg_i} has physical type '{physical.decode('utf-8', 'replace')}' and logical "
            f"type '{logical.decode('utf-8', 'replace')}', which do not decode as '{kind}'")


cdef str _footer_declared_mismatch(path, size_t rg_i, const string& name, str declared,
                                   const string& physical, const string& logical):
    """The footer gate's refusal for a column chunk that decodes, but not as the type
    the relation DECLARES — a file written at another integer width or decimal
    precision/scale than its schema. Reading it would misdecode it, not convert it."""
    return (f"column '{name.decode('utf-8', 'replace')}' is declared {declared.upper()} but "
            f"{path} row group {rg_i} stores it as physical type "
            f"'{physical.decode('utf-8', 'replace')}', logical type "
            f"'{logical.decode('utf-8', 'replace')}', which the scan cannot read as "
            f"{declared.upper()}")


cdef bint _int_ladder_position(const string& token, int* ladder, int* rank):
    """(ladder, rank) of an integer footer/declared token: ladder 0 signed, 1 unsigned;
    rank 0..3 by byte width. False for anything that is not a plain integer token."""
    if token == b"int8":
        ladder[0] = 0; rank[0] = 0
    elif token == b"int16":
        ladder[0] = 0; rank[0] = 1
    elif token == b"int32":
        ladder[0] = 0; rank[0] = 2
    elif token == b"int64":
        ladder[0] = 0; rank[0] = 3
    elif token == b"uint8":
        ladder[0] = 1; rank[0] = 0
    elif token == b"uint16":
        ladder[0] = 1; rank[0] = 1
    elif token == b"uint32":
        ladder[0] = 1; rank[0] = 2
    elif token == b"uint64":
        ladder[0] = 1; rank[0] = 3
    else:
        return False
    return True


cdef bint _int_file_reads_as_declared(const string& stored, const string& declared):
    """Whether a file integer of width `stored` reads as the `declared` width: equal,
    or a ladder widening the native Source applies (NativeParquetScanSource::
    is_ladder_widening, opteryx `is_legal_widen` — the ALTER COLUMN ... TYPE policy).
    A WIDER file is never admitted: nothing on the scan narrows, and the Source
    emits a column it cannot widen exactly as decoded."""
    cdef int fl, fr, tl, tr
    if not _int_ladder_position(stored, &fl, &fr) or not _int_ladder_position(declared, &tl, &tr):
        return False
    if fl == tl:
        return tr >= fr
    return fl == 1 and tl == 0 and tr > fr


cdef vector[DeclaredNode] _declared_nodes(list flat):
    """A NestedField.flatten() list as the nodes matches_declared_shape verifies against."""
    cdef vector[DeclaredNode] out
    cdef DeclaredNode node
    for kind, field_id, name, n_children in flat:
        node.kind = {"scalar": 0, "struct": 1, "list": 2, "map": 3}[kind]
        node.field_id = field_id
        node.name = (<str>name).encode("utf-8")
        node.n_children = n_children
        out.push_back(node)
    return out


cpdef str native_scan_rejection(paths, column_names, expected_kinds, file_sizes=None,
                                filesystem=None, footer_bytes_cache=None, dict absent=None,
                                declared_shapes=None, ScanFooters footers=None):
    """Plan-time gate for the zero-Python native scan Source (increment-1 scope).

    Returns None when the scan is admitted, otherwise a one-line reason naming what
    was refused — the column, its requested kind, the file, the row group and the
    footer's physical/logical types — which the compiler carries into the refusal,
    so a rejected scan says WHY instead of a bare "footer_gate".

    Proves, from parsed footers (cache-warmed — not wasted work when the answer
    is False, the trampoline path needs the same footers), that EVERY projected
    column in EVERY row group of EVERY file:
      - is present, and
      - has a footer physical/logical type that provably decodes to a shape the
        native Source can build (io_pipeline.hpp direct_kind_for + its Stage-4a
        logical gate, plus the Source's own pool-path decoders).

    ``declared_shapes`` ({column name: NestedField.flatten() list}) is the shape a TABLE declares for
    its nested columns. The scan renders those columns with the TABLE's member names, matching each
    file's fields by field id (a member the file lacks is JSON null); this gate raises
    NotImplementedError naming the field and the file for one that cannot be matched - no field ids,
    or a different kind of thing under an id (docs/UUID_AND_NESTED_COLUMNS_DESIGN.md §3.3, option (c)).

    Schema evolution: with ``absent`` (a dict the caller owns) a projected column a
    file does not hold is RECORDED instead of refused — ``absent[path]`` is the list
    of its projected indices, set only for a file lacking at least one — for a Source
    that fills it with NULL. Every row group of the file must agree on what it lacks.
    Without ``absent`` a missing column is refused, for the callers that cannot fill.

    A kind may be qualified with the type the relation DECLARES, ``family:declared``
    ("int:int8", "decimal64:decimal(3,1)"), and then a file that stores the column
    as anything else is refused, naming both types: a wider integer than declared
    (a narrower one is admitted — the Source widens it), or any other decimal
    precision/scale. DECIMAL kinds must be qualified; a bare "int" (TIME, IPv4)
    checks the integer family only.

    ``expected_kinds[i]`` pairs with ``column_names[i]`` and is one of "int"
    (every integer width and signedness, plus parquet TIME), "float32",
    "float64", "varchar", "bool", "date", "timestamp", "decimal64",
    "decimal128", "array" (R6 — a parquet LIST column, decoded natively from
    its TAG_ARRAY pool blob), "uuid" (FIXED_LEN_BYTE_ARRAY(16) annotated UUID),
    "interval" (FIXED_LEN_BYTE_ARRAY(12) annotated INTERVAL) or "path" (a pushed
    VARIANT path, named `data->'commit'->>'collection'`: admitted when the file
    holds its base column as a VARIANT rugo can read the path from or as a string
    of JSON text, absent when the file has no such base column, refused when it
    holds the base as anything else — docs/parquet_variant_design.md §4.3).
    Everything else — MAP, STRUCT/json, int96, other fixed_len_byte_array — has no
    `expected_kinds` spelling at all and so refuses
    at the first loop below; those scans stay on the trampoline Source.

    Encoding is deliberately NOT checked: for single-pass (mask-free) decode,
    plain, pure-dict (prefer_dict) and mixed dict+plain chunks all land on
    supported kinds — see decode_column.cpp's mixed-encoding transition. The
    footer encodings list cannot distinguish a dictionary page from a plain
    fallback data page anyway (measured: every numeric chunk in the test corpus
    lists dict+plain).

    REMOTE paths are admitted when ``filesystem`` authenticates them natively. A path
    is eligible if it is local (the C++ IO opens it via ifstream), OR it rewrites to a
    signed fetch URL, OR the filesystem supplies a bearer header the C++ fetches attach
    (`_native_auth_header`; GCS's default since bearer-token support landed in the
    pipeline - its rewrite of gs:// to storage.googleapis.com is native). A remote path
    with neither is rejected: its fetch would carry no credential and 401 at execution
    time. This gate is the
    FIRST thing to touch footers — it fills `footers` (keyed by original path), which
    the caller hands to `open_native_scan_plan` so that does no network — so it
    acquires remote footers through the batched, shared-tier `_acquire_remote_footers`
    rather than the serial per-file path. None: a fresh holder, which the gate's own
    walk still needs (the parsed cache evicts on a table whose footers outgrow it).
    """
    cdef ParquetFooterRef footer
    cdef const FileStats* fsp = NULL   # held alive by `footer` for the iteration
    cdef const RowGroupStats* rgp
    cdef const ColumnStats* csp
    cdef size_t rg_i, ci, n_rg_cols
    cdef Py_ssize_t k, ncols = len(column_names)
    cdef const uint8_t* buf_ptr
    cdef size_t buf_size
    cdef bint found
    cdef string s_int32 = b"int32"
    cdef string s_int64 = b"int64"
    # A1 (E33): narrow / unsigned integer logical annotations rugo's metadata.cpp
    # emits as "int8"/"int16"/"uint8"/"uint16"/"uint32"/"uint64" (signed int8/16
    # and every unsigned width). The physical stream is still parquet int32/int64,
    # so the physical check below is unchanged; only the logical annotation widens.
    # Every width preserves itself on decode — signed as DK_INT{8,16,32,64},
    # unsigned as DK_UINT{8,16,32,64} (see direct_kind_for in io_pipeline.hpp:
    # a bare physical int32 narrows to DK_INT32 rather than widening) — all
    # byte-identical to the trampoline (pool_reader _wrap_direct) and the
    # native Source (draken_type_for).
    cdef string group_err
    cdef string s_int8 = b"int8"
    cdef string s_int16 = b"int16"
    cdef string s_uint8 = b"uint8"
    cdef string s_uint16 = b"uint16"
    cdef string s_uint32 = b"uint32"
    cdef string s_uint64 = b"uint64"
    cdef string s_float32 = b"float32"
    cdef string s_float64 = b"float64"
    cdef string s_byte_array = b"byte_array"
    cdef string s_varchar = b"varchar"
    cdef string s_binary = b"binary"
    cdef string s_json = b"json"
    cdef string s_boolean = b"boolean"
    cdef string s_flba = b"fixed_len_byte_array"
    cdef string s_uuid = b"uuid"
    cdef string s_interval = b"interval"
    # WP-11 footer tokens: rugo's metadata.cpp emits "date32[day]", "timestamp[unit]",
    # "time[unit]" (optionally ",UTC"), "decimal(p,s)". We prefix-match the temporal /
    # decimal families and check the physical width to pin down 32- vs 64-bit forms.
    cdef string s_date32 = b"date32[day]"
    cdef string s_timestamp = b"timestamp["
    cdef string s_time = b"time["
    cdef string s_decimal = b"decimal"
    # R6: rugo's metadata.cpp emits "array<child>" for a LIST-annotated column
    # (ResolveArrayLogicalType); the ColumnStats physical_type is the LEAF's, and
    # max_repetition_level >= 1 is the structural proof it really is a list.
    cdef string s_array = b"array<"
    cdef vector[string] wanted
    cdef vector[string] path_base      # per column: a "path" kind's base column, else empty
    cdef VariantPath variant_path
    cdef bint base_held
    cdef vector[DeclaredNode] declared_nodes
    cdef list kinds = []
    cdef list declared_types = []
    cdef vector[string] declared
    cdef string stored_int
    cdef dict orig_to_cpp
    cdef str fetch_url
    cdef string request_sig
    cdef string admit_key
    cdef ParquetFooterRef admitted_footer
    cdef vector[int] admitted_missing

    # An EMPTY read set is admitted: a zero-projection scan reads no column, so the
    # per-column checks below are vacuous and only the path/footer checks apply —
    # NativeParquetScanSource answers it from the footer row counts.
    if len(expected_kinds) != ncols:
        return f"{len(expected_kinds)} kinds for {ncols} columns"
    for k in range(ncols):
        name = column_names[k]
        wanted.push_back(<string>(name if isinstance(name, bytes) else (<str>name).encode("utf-8")))
        kind, _, declared_type = expected_kinds[k].partition(":")
        if kind not in ("int", "float32", "float64", "varchar", "bool",
                        "decimal64", "decimal128", "date", "timestamp", "array", "uuid",
                        "interval", "path", "vector_fp16"):
            return f"column '{name}' has kind '{kind}', which the native scan has no decoder for"
        path_base.push_back(string())
        if kind == "path":
            if not parse_variant_path(wanted[<size_t>k], variant_path):
                return f"column '{name}' has kind 'path' but is not a VARIANT path"
            path_base[<size_t>k] = variant_path.base
        if declared_type and kind not in ("int", "decimal64", "decimal128", "vector_fp16"):
            return f"column '{name}' has kind '{expected_kinds[k]}', which cannot carry a declared type"
        if not declared_type and (kind == "decimal64" or kind == "decimal128"):
            return f"column '{name}' has kind '{kind}' with no declared precision and scale"
        if kind == "vector_fp16":
            if not declared_type.isdigit() or int(declared_type) <= 0:
                return f"column '{name}' has kind 'vector_fp16' with no declared dimension"
            declared_type = f"vector_fp16({declared_type})"
        kinds.append(kind)
        declared_types.append(declared_type)
        declared.push_back(<string>(<str>declared_type).encode("utf-8"))
        # Request signature for _ADMIT_CACHE: every input the per-file walk reads
        # besides the footer. NUL-separated — no column name or kind holds a NUL.
        request_sig.append(wanted[<size_t>k])
        request_sig.push_back(0)
        request_sig.append(<string>(<str>expected_kinds[k]).encode("utf-8"))
        request_sig.push_back(0)
    request_sig.append(<string>(b"A" if absent is not None else b"R"))
    if declared_shapes:
        # The table's declared shapes are inputs to the per-file walk too (a file that passed
        # against one declaration must not be waved through against another).
        request_sig.append(<string>(<str>repr(sorted(declared_shapes.items()))).encode("utf-8"))

    # Transport eligibility, before any footer work: local, or remote-and-signable.
    # An unsignable remote path fails the gate — the pipeline's libcurl fetches carry
    # no auth header, so admitting it would 401 at execution time instead of here.
    #
    # Admitting remote here depends on a BUILD invariant, not just this code:
    # `opteryx.operators._operators` must be compiled with RUGO_ENABLE_HTTP (setup.py),
    # because it holds NativeParquetScanSource and its own inline copy of
    # io_pipeline.hpp. Built without it, that copy's decode_row_group() calls
    # reject_remote_path() from outside its try block, the work item dies unqueued, and
    # a remote scan returns ZERO ROWS. If remote scans ever silently return nothing
    # again, check that macro before anything in this file.
    orig_to_cpp, _ = _sign_paths(filesystem, paths)
    auth_header = _native_auth_header(filesystem)
    versions = _object_versions(filesystem, paths)
    for path in paths:
        if not _is_local_path(path) and path not in orig_to_cpp and not auth_header:
            return (f"remote file {path} can be neither signed nor bearer-authenticated by "
                    f"filesystem {type(filesystem).__name__}")

    # Batched, shared-tier acquisition for every remote footer into `footers`, so the
    # per-path loop below only ever reads them from there. Skipping this would make
    # this gate — the first toucher of remote footers — pay one serial, GIL-held
    # round-trip per file.
    if footers is None:
        footers = ScanFooters()
    _acquire_remote_footers(paths, orig_to_cpp, file_sizes, footer_bytes_cache,
                            &footers.footers, None, footers.epoch, auth_header, versions)

    # PROTOTYPE (2026-08-14, unratified) — H5: batch the LOCAL cold footers.
    # This gate is the FIRST toucher of local footers on the native path (it
    # runs before open_native_scan_plan, whose own pre-pass therefore only ever
    # sees warm caches), and the serial loop below pays ~3ms per cold local
    # footer — a fixed ~0.3s plan-time tax on a 100-file cold scan.
    # `_fetch_footers_many` fans the local reads across threads in C++ with the
    # GIL released; parses land in `footers` (and the parsed cache) so the loop
    # below borrows them exactly as it would any warm footer.
    _local_miss_paths = []
    _local_miss_urls = []
    for path in paths:
        fetch_url = orig_to_cpp.get(path, path)
        if (_is_local_path(fetch_url) and footers.footers.count(path.encode('utf-8')) == 0
                and _PARSED_FOOTER_CACHE.get(_vkey(path, versions, path), footers.epoch).get() == NULL):
            _local_miss_paths.append(path)
            _local_miss_urls.append(fetch_url)
    if len(_local_miss_paths) > 1:
        _local_envs = _fetch_footers_many(
            _local_miss_urls,
            [file_sizes.get(p, -1) if file_sizes else -1 for p in _local_miss_paths],
        )
        for _lm_i in range(len(_local_miss_paths)):
            envelope = _local_envs[_lm_i]
            buf_ptr = <const uint8_t*>envelope
            buf_size = <size_t>len(envelope)
            footers.footers[_local_miss_paths[_lm_i].encode('utf-8')] = _PARSED_FOOTER_CACHE.put(
                _vkey(_local_miss_paths[_lm_i], versions, _local_miss_paths[_lm_i]),
                _parse_footer_nogil(buf_ptr, buf_size), footers.epoch)

    for path in paths:
        fetch_url = orig_to_cpp.get(path, path)
        # A shared reference to the parsed footer (no copy): from `footers`, else the
        # cache, else a cold read parsed into the cache — and held in `footers` for
        # the plan either way. Key is the ORIGINAL path — a signed URL's signature
        # expires, so it would never hit twice.
        if footers.footers.count(path.encode('utf-8')) != 0:
            footer = footers.footers[path.encode('utf-8')]
        else:
            footer = _PARSED_FOOTER_CACHE.get(_vkey(path, versions, path), footers.epoch)
        if footer.get() == NULL:
            envelope, _ = _read_footer_payload(
                fetch_url, file_sizes.get(path, -1) if file_sizes else -1, None, auth_header
            )
            buf_ptr = <const uint8_t*>envelope
            buf_size = <size_t>len(envelope)
            footer = _PARSED_FOOTER_CACHE.put(
                _vkey(path, versions, path), _parse_footer_nogil(buf_ptr, buf_size), footers.epoch)
        footers.footers[path.encode('utf-8')] = footer
        fsp = footer.get()
        # A file already proven against THIS parsed footer for THIS request is
        # admitted without the walk. `lock()` yields NULL once the footer is freed,
        # and a live object's address cannot be reused, so pointer equality is
        # object identity.
        admit_key = <string>(<str>path).encode("utf-8")
        admit_key.push_back(0)
        admit_key.append(request_sig)
        if _ADMIT_CACHE.count(admit_key):
            admitted_footer = _ADMIT_CACHE[admit_key].first.lock()
            if admitted_footer.get() == fsp:
                admitted_missing = _ADMIT_CACHE[admit_key].second
                if admitted_missing.size():
                    absent[path] = [m for m in admitted_missing]
                continue
            _ADMIT_CACHE.erase(admit_key)
        file_missing = None
        for rg_i in range(fsp.row_groups.size()):
            rgp = &fsp.row_groups[rg_i]
            n_rg_cols = rgp.columns.size()
            rg_missing = []
            for k in range(ncols):
                if kinds[k] == "path":
                    # Decided by how the file holds the path's BASE column: a VARIANT group
                    # (rugo reads the path out of its shredding), a string (JSON text, which
                    # rugo parses), not at all (NULL, as any column a file lacks), or as
                    # something a path cannot be read from. rugo's plan for it says which.
                    base_held = _has_group_chunks(rgp, path_base[<size_t>k])
                    for ci in range(n_rg_cols):
                        if rgp.columns[ci].name == path_base[<size_t>k]:
                            base_held = True
                            break
                    if base_held:
                        if rg_i == 0 and not group_renderable(fsp[0], wanted[<size_t>k], group_err, NULL):
                            return (f"the path '{wanted[<size_t>k].decode('utf-8', 'replace')}' cannot "
                                    f"be read from {path}: {group_err.decode('utf-8', 'replace')}")
                        continue
                    if absent is None:
                        return (f"column '{path_base[<size_t>k].decode('utf-8', 'replace')}' is not in "
                                f"{path} (row group {rg_i})")
                    rg_missing.append(k)
                    continue
                found = False
                for ci in range(n_rg_cols):
                    csp = &rgp.columns[ci]
                    if csp.name != wanted[<size_t>k]:
                        continue
                    kind = kinds[k]
                    if kind == "int":
                        if csp.physical_type != s_int32 and csp.physical_type != s_int64:
                            return _footer_type_rejection(path, rg_i, wanted[<size_t>k], kinds[k], csp.physical_type, csp.logical_type)
                        # WP-11: a "time[...]" annotation on an int column is admitted
                        # (INT32 for ms, INT64 for us/ns): it decodes through the
                        # ordinary int path and the native Source rescales it to the
                        # declared unit and attaches the TIME descriptor (LC_TIME).
                        # A1 (E33): admit the full integer logical family — bare
                        # (empty) / int8 / int16 / int32 / int64 / uint8 / uint16 /
                        # uint32 / uint64. Signed int8/16 widen to DK_INT64 on decode;
                        # unsigned widths decode to DK_UINT{8,16,32,64} (exact width).
                        # direct_kind_for drives the width from the IntType annotation
                        # itself, so accepting any of these here is sound.
                        if csp.logical_type.size() != 0 and \
                                csp.logical_type != s_int8 and csp.logical_type != s_int16 and \
                                csp.logical_type != s_int32 and csp.logical_type != s_int64 and \
                                csp.logical_type != s_uint8 and csp.logical_type != s_uint16 and \
                                csp.logical_type != s_uint32 and csp.logical_type != s_uint64 and \
                                csp.logical_type.find(s_time) != 0:
                            return _footer_type_rejection(path, rg_i, wanted[<size_t>k], kinds[k], csp.physical_type, csp.logical_type)
                        if declared[<size_t>k].size() != 0:
                            # The stored width: the IntType annotation, else the
                            # physical width (bare, or TIME — which decodes as it).
                            if csp.logical_type.size() != 0 and csp.logical_type.find(s_time) != 0:
                                stored_int = csp.logical_type
                            else:
                                stored_int = csp.physical_type
                            if not _int_file_reads_as_declared(stored_int, declared[<size_t>k]):
                                return _footer_declared_mismatch(path, rg_i, wanted[<size_t>k], declared_types[k], csp.physical_type, csp.logical_type)
                    elif kind == "float32":
                        if csp.physical_type != s_float32:
                            return _footer_type_rejection(path, rg_i, wanted[<size_t>k], kinds[k], csp.physical_type, csp.logical_type)
                        if csp.logical_type.size() != 0 and csp.logical_type != s_float32:
                            return _footer_type_rejection(path, rg_i, wanted[<size_t>k], kinds[k], csp.physical_type, csp.logical_type)
                    elif kind == "varchar":
                        # A plain string / raw-binary column: parquet byte_array whose
                        # rugo footer logical_type is "varchar" (UTF8 → VARCHAR/NVARCHAR)
                        # or "binary" (un-annotated byte_array → VARBINARY), or empty.
                        # A top-level JSON-annotated byte_array is admitted: it is UTF-8
                        # text in the same byte layout (DrakenType.VARIANT storage). A
                        # STRUCT/MAP is NOT this case — its chunks are flattened leaves,
                        # never a byte_array carrying "json".
                        # Reject fixed_len_byte_array, and MAP/DECIMAL/struct/ENUM
                        # annotations — those decode nested/decimal, not a string
                        # vector, so they stay on the trampoline (fail-closed). LIST
                        # is rejected HERE too, and that is not the R6 relaxation: an
                        # "array<...>"-annotated column is classified kind "array" by
                        # the compiler, never "varchar", so reaching this branch with
                        # one means the schema and the footer disagree.
                        if csp.physical_type != s_byte_array:
                            return _footer_type_rejection(path, rg_i, wanted[<size_t>k], kinds[k], csp.physical_type, csp.logical_type)
                        if csp.logical_type.size() != 0 and \
                                csp.logical_type != s_varchar and csp.logical_type != s_binary and \
                                csp.logical_type != s_json:
                            return _footer_type_rejection(path, rg_i, wanted[<size_t>k], kinds[k], csp.physical_type, csp.logical_type)
                    elif kind == "array":
                        # R6: a parquet LIST column. rugo's footer logical_type is
                        # "array<child>" and the column chunk is the flattened LEAF,
                        # so `physical_type` is the ELEMENT's physical type and
                        # max_repetition_level >= 1 proves the repetition structure
                        # that makes direct_kind_for route it to the pool.
                        #
                        # The admitted element physical types are exactly the ones
                        # rugo's serialize_list_column can emit (ipc_serialize.hpp);
                        # it THROWS on anything else, on both scan paths. So
                        # int96 (timestamp[ns] legacy) and fixed_len_byte_array
                        # (int128-backed DECIMAL, UUID) fail closed here rather than
                        # being admitted into a decode that cannot happen.
                        if csp.logical_type.find(s_array) != 0:
                            return _footer_type_rejection(path, rg_i, wanted[<size_t>k], kinds[k], csp.physical_type, csp.logical_type)
                        if csp.max_repetition_level < 1:
                            return _footer_type_rejection(path, rg_i, wanted[<size_t>k], kinds[k], csp.physical_type, csp.logical_type)
                        if csp.physical_type != s_int32 and csp.physical_type != s_int64 and \
                                csp.physical_type != s_float32 and csp.physical_type != s_float64 and \
                                csp.physical_type != s_boolean and \
                                csp.physical_type != s_byte_array:
                            return _footer_type_rejection(path, rg_i, wanted[<size_t>k], kinds[k], csp.physical_type, csp.logical_type)
                    elif kind == "vector_fp16":
                        # D-7: FINITE_VECTOR(n) of FLOAT16. rugo's footer names the leaf
                        # "vector_fp16(n)"; only the declared n is admitted (the decoder
                        # checks the same n again against the decoded rows).
                        if csp.physical_type != s_flba or csp.max_repetition_level < 1:
                            return _footer_type_rejection(path, rg_i, wanted[<size_t>k], kinds[k], csp.physical_type, csp.logical_type)
                        if csp.logical_type != declared[<size_t>k]:
                            return _footer_declared_mismatch(path, rg_i, wanted[<size_t>k], declared_types[k], csp.physical_type, csp.logical_type)
                    elif kind == "bool":
                        # WP-11: parquet BOOLEAN → DK_BOOL dense (1 byte/row). No
                        # logical annotation.
                        if csp.physical_type != s_boolean:
                            return _footer_type_rejection(path, rg_i, wanted[<size_t>k], kinds[k], csp.physical_type, csp.logical_type)
                    elif kind == "uuid":
                        # UUID: FIXED_LEN_BYTE_ARRAY(16) annotated UUID → DK_UUID /
                        # DK_UUID_DICT (the raw 16 bytes). Nothing else is a UUID.
                        if csp.physical_type != s_flba or csp.logical_type != s_uuid:
                            return _footer_type_rejection(path, rg_i, wanted[<size_t>k], kinds[k], csp.physical_type, csp.logical_type)
                    elif kind == "interval":
                        # INTERVAL: FIXED_LEN_BYTE_ARRAY(12) annotated INTERVAL →
                        # DK_INTERVAL / DK_INTERVAL_DICT. Nothing else is an INTERVAL.
                        if csp.physical_type != s_flba or csp.logical_type != s_interval:
                            return _footer_type_rejection(path, rg_i, wanted[<size_t>k], kinds[k], csp.physical_type, csp.logical_type)
                    elif kind == "date":
                        # WP-11: parquet DATE (int32 days) — footer "date32[day]".
                        if csp.physical_type != s_int32:
                            return _footer_type_rejection(path, rg_i, wanted[<size_t>k], kinds[k], csp.physical_type, csp.logical_type)
                        if csp.logical_type != s_date32:
                            return _footer_type_rejection(path, rg_i, wanted[<size_t>k], kinds[k], csp.physical_type, csp.logical_type)
                    elif kind == "timestamp":
                        # WP-11: TIMESTAMP → int64 with logical "timestamp[unit]".
                        if csp.physical_type != s_int64:
                            return _footer_type_rejection(path, rg_i, wanted[<size_t>k], kinds[k], csp.physical_type, csp.logical_type)
                        # R7b close-out: a CAST-driven retag (`EventTime::TIMESTAMP[ms]`)
                        # asks for a TIMESTAMP column whose FOOTER carries no temporal
                        # annotation at all — a bare int64 (empty or "int64" logical).
                        # The temporal-ness comes from SQL, not the file. Admit it: the
                        # cast is a pure bit-REINTERPRET (no epoch rescale — verified
                        # against the trampoline, where EventTime's Unix SECONDS read as
                        # `::TIMESTAMP[s]` → 2013, `[ms]` → 1970-01-16, `[us]` →
                        # 1970-01-01), and the native decode path is already
                        # unit-parametrized (`logical_coerce` → LC_TIMESTAMP + unit →
                        # build_temporal_column), byte-identically to the trampoline's
                        # `_coerce_vectors`. Anything OTHER than a temporal or bare-int64
                        # annotation still fails closed.
                        if csp.logical_type.size() != 0 and \
                                csp.logical_type != s_int64 and \
                                csp.logical_type.find(s_timestamp) != 0:
                            return _footer_type_rejection(path, rg_i, wanted[<size_t>k], kinds[k], csp.physical_type, csp.logical_type)
                    elif kind == "decimal64" or kind == "decimal128":
                        # WP-11: DECIMAL — rugo footer logical "decimal(p,s)". p≤18 is
                        # int64-backed (DK_POOL, decimal64); p>18 is int128 (DK_DECIMAL128,
                        # decimal128). The classifier already split them by the schema's
                        # physical type. Neither path rescales: the int64-backed one
                        # attaches the DECLARED precision/scale to whatever the file
                        # holds, and the int128 one attaches the FILE's, so a column
                        # across two files would carry two descriptors (and two
                        # widths, when one file is int64-backed) — garbage, including
                        # in rows of the files that do match. So the file's decimal
                        # must BE the declared one.
                        if csp.logical_type.find(s_decimal) != 0:
                            return _footer_type_rejection(path, rg_i, wanted[<size_t>k], kinds[k], csp.physical_type, csp.logical_type)
                        if csp.logical_type != declared[<size_t>k]:
                            return _footer_declared_mismatch(path, rg_i, wanted[<size_t>k], declared_types[k], csp.physical_type, csp.logical_type)
                    else:  # float64
                        # A float32 chunk is admitted too: the relation declares FLOAT64,
                        # the compiler sends that as the widen target, and the Source widens
                        # the decoded float32 column (NativeParquetScanSource ->
                        # engine/ladder_widening.hpp, float ladder). The reverse - a float64
                        # chunk under a FLOAT32 relation - stays refused by the float32
                        # branch above: nothing on the scan narrows.
                        if csp.physical_type != s_float64 and csp.physical_type != s_float32:
                            return _footer_type_rejection(path, rg_i, wanted[<size_t>k], kinds[k], csp.physical_type, csp.logical_type)
                        if csp.logical_type.size() != 0 and csp.logical_type != s_float64 \
                                and csp.logical_type != s_float32:
                            return _footer_type_rejection(path, rg_i, wanted[<size_t>k], kinds[k], csp.physical_type, csp.logical_type)
                    found = True
                    break
                if not found:
                    # A projected STRUCT/MAP has no chunk of its own name — its leaves are
                    # `<name>.<leaf>`. The native scan expands and renders it as JSON text
                    # (rugo/src/parquet/nested_json.hpp) when its leaves are renderable;
                    # otherwise the gate refuses and the trampoline raises loudly.
                    if kinds[k] == "varchar" and _has_group_chunks(rgp, wanted[<size_t>k]):
                        if rg_i == 0:
                            declared_nodes.clear()
                            if declared_shapes is not None:
                                flat = declared_shapes.get(wanted[<size_t>k].decode("utf-8"))
                                if flat is not None:
                                    declared_nodes = _declared_nodes(flat)
                            if not group_renderable(fsp[0], wanted[<size_t>k], group_err,
                                                    &declared_nodes if declared_nodes.size() != 0 else NULL):
                                # No other path can decode a STRUCT/MAP, so refuse HERE with the
                                # precise reason rather than fall to a trampoline that cannot. With a
                                # declared shape this is also where a file that cannot be matched to
                                # the table's fields (no field ids, a different kind under an id)
                                # is refused.
                                raise NotImplementedError(
                                    f"cannot read {path}: {group_err.decode('utf-8')}")
                        continue
                    if absent is None:
                        return (f"column '{wanted[<size_t>k].decode('utf-8', 'replace')}' is not in "
                                f"{path} (row group {rg_i})")
                    rg_missing.append(k)
            if rg_i == 0:
                file_missing = rg_missing
            elif rg_missing != file_missing:
                return (f"the row groups of {path} disagree on which projected columns they "
                        f"hold (row group 0 lacks {file_missing}, row group {rg_i} lacks "
                        f"{rg_missing})")
        if file_missing:
            absent[path] = file_missing
        if _ADMIT_CACHE.size() >= _ADMIT_CACHE_MAX_ENTRIES:
            _ADMIT_CACHE.clear()
        admitted_missing.clear()
        if file_missing:
            for k in file_missing:
                admitted_missing.push_back(k)
        _ADMIT_CACHE[admit_key] = _AdmitEntry(_WeakFooterRef(footer), admitted_missing)
    return None


def iter_row_groups_ipc(
    filesystem,
    paths,
    column_names,
    decode_workers=4,
    predicates=None,
    file_sizes=None,
    connector=None,
    query_id=None,
    prefetched_footers=None,
    footer_bytes_cache=None,
    int in_flight_limit_override=0,
    coalesce_tuning=None,
    int fetch_ahead=0,
    int fetch_ahead_min_blocks=0,
    int remote_decode_workers=0,
):
    """
    C++ Parquet IO pipeline: read + decode + serialize all in C++, no Python in hot path.
    Supports local files (POSIX), HTTP/HTTPS (libcurl), and GCS gs:// (rewritten to
    signed HTTPS URLs at submission time so C++ libcurl needs no auth headers).

    Thin generator wrapper over IpcRowGroupSource for callers that want the
    (ScanRowGroup, {col: Vector}) contract (latmat pass-1, tests). The single-pass
    scan operator drives IpcRowGroupSource directly with no generator frame.

    The signature is explicit — no **kwargs catch-all — so a keyword this wrapper
    does not forward raises TypeError instead of being silently dropped. The
    remaining `open_ipc_source` knobs (null_fillers, string_types, limit,
    http_tuning) are reachable only by driving `open_ipc_source` directly.
    """
    cdef IpcRowGroupSource src = open_ipc_source(
        filesystem, paths, column_names,
        decode_workers=decode_workers, predicates=predicates,
        file_sizes=file_sizes, connector=connector, query_id=query_id,
        prefetched_footers=prefetched_footers, footer_bytes_cache=footer_bytes_cache,
        in_flight_limit_override=in_flight_limit_override,
        coalesce_tuning=coalesce_tuning,
        fetch_ahead=fetch_ahead,
        fetch_ahead_min_blocks=fetch_ahead_min_blocks,
        remote_decode_workers=remote_decode_workers,
    )
    cdef list names = src.column_names_bytes
    cdef list vectors
    cdef tuple pulled
    cdef Py_ssize_t i, n
    if src.n_items == 0:
        src.close()
        return
    try:
        while True:
            pulled = src.next_vectors()
            if pulled is None:
                break
            vectors = pulled[0]
            if vectors is None:
                # Phase 2 empty row group (dictionary-membership skip): no columns.
                continue
            n = len(vectors)
            row_group = {names[i]: vectors[i] for i in range(n)}
            telemetry_dict = {
                '__bytes_fetched__': pulled[1],
                '__time_read_ranges_ns__': pulled[2],
                '__time_decode_columns_ns__': pulled[3],
            }
            scan_rg = _make_scan_row_group(pulled[4], pulled[5], 'cpp-pipeline', telemetry_dict)
            yield (scan_rg, row_group)
    finally:
        import os
        diag_json_path = os.environ.get("OPTERYX_IO_DIAG_JSON")
        if diag_json_path and src.pipeline is not None:
            # Machine-readable diag for the dev benchmark harness (one JSON line
            # per scan). The split native driver no longer measures the Python
            # per-phase timers, so those fields are reported as 0; the C++ counters
            # (the load-bearing ones) are preserved.
            import json
            record = src.pipeline.diagnostics()
            record.update({
                "paths": len(set(p for p, _ in src.work_items)) if src.work_items else 0,
                "row_groups": src.n_items,
            })
            with open(diag_json_path, "a") as diag_file:
                diag_file.write(json.dumps(record) + "\n")
        src.close()
