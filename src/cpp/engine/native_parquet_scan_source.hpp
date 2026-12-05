#pragma once
// src/cpp/engine/native_parquet_scan_source.hpp — a genuinely native (zero-Python)
// parquet scan Source for the morsel-driven engine.
//
// This is NOT a nogil-annotated wrapper around the existing Cython scan
// (opteryx/connectors/parquet_io/pool_reader.pyx's IpcRowGroupSource /
// opteryx/operators/parquet_read/parquet_read.pyx's next_morsel). Those stay
// exactly as they are, unmodified, for every query shape they already serve.
// This is new, parallel infrastructure: get_morsel() below never constructs a
// PyObject, never needs a Python thread state, and is safe to call concurrently
// from any number of native worker threads with no GIL/attach cost whatsoever —
// there is no Python to attach to.
//
// What makes this possible: the parquet decode itself (rugo::ParquetIOPipeline,
// rugo/src/parquet/io_pipeline.hpp) is already pure C++ and already thread-safe
// (submit/wait are nogil-capable, MorselRef/ColumnOut are plain structs). And the
// "sanctioned way to populate a DrakenVector" (draken_vector_from_dense /
// draken_vector_from_dict, draken/core/vector_alloc.h) is plain `extern "C"`, no
// nanobind/Python involvement — the PyObject-returning draken_vector_own_* family
// in draken_native.cpp builds the exact same VectorOwner via these, then does ONE
// extra nb::cast to box it for Python. We skip that box entirely and hand the
// VectorOwner straight to a CxxColumn, matching how every other native operator in
// this engine already carries columns.
//
// Scope (first landing — fail loud, not silently, outside it):
//   - Local files only: no GCS signed-URL rewrite, no prefetched-footer dicts.
//   - Single-pass only: no pass-2 late-materialization masks.
//   - No schema evolution: every projected column must be present in every
//     scanned row group (a NativeScanPlan built from a uniform file set).
//   - Fixed-width direct columns: DK_INT64/FLOAT32/FLOAT64/DK_BOOL (dense or
//     dict-shaped, DK_BOOL dense) plus DECIMAL128, dense (DK_DECIMAL128) or
//     dict-shaped (DK_DECIMAL128_DICT — pyarrow's default encoding for precision
//     > 18; __int128 dictionary + uint32 codes). A DK_POOL
//     column is decoded only when the plan flagged what it is (decimal / varchar /
//     array, below); an unflagged one sets ErrCtx and stops the scan rather than
//     guessing.
//   - WP-11: a projected DATE / TIMESTAMP / int64-backed DECIMAL column decodes
//     physically as int64 (DK_INT64/DICT) or DK_POOL; the plan flags it via
//     `logical_coerce` (parallel to column_names) and build_column retags it to
//     DRAKEN_DATE32 / TIMESTAMP64 / DECIMAL with the exact unit or precision/scale
//     descriptor, byte-identically to the trampoline scan's `_coerce_vectors`.
//     DECIMAL128 (DK_DECIMAL128) is self-describing via ColumnOut.dec_* and needs
//     no `logical_coerce` entry. BOOL is DK_BOOL dense. Parquet TIME is retagged
//     INT64 + LogicalKind::TIME (unit us) via LC_TIMEOFDAY: the binder declares every
//     TIME column TIME[us], so the stored integers are scaled from the FILE's unit
//     (ColumnOut::time_unit) to microseconds since midnight.
//   - Exception: DK_POOL columns explicitly flagged via `decimal_columns` (plan-
//     time known to be int64-backed DECIMAL — see native_decimal_pool_decode.hpp
//     for why these are ALWAYS DK_POOL regardless of parquet encoding) are read
//     directly from the wired MemoryPool and built as DRAKEN_DECIMAL.
//   - String columns (VARCHAR / NVARCHAR / VARBINARY) ARE handled, in every shape
//     rugo can emit for a projected byte_array column: DK_VARCHAR (plain dense),
//     DK_VARCHAR_DICT (dict-shaped direct), and DK_POOL (RLE-skip-dense / plain
//     pool fallback, both TAG_STR_DICT and TAG_STR_PLAIN — see
//     native_varchar_pool_decode.hpp). Each is tagged with its declared
//     DrakenType via `string_types` (parallel to column_names), so the general
//     scan path admits string projections (WP-01). A DK_POOL column reaches the
//     VARCHAR decoder when flagged by `string_types` (general scan) or the legacy
//     `varchar_columns` array (agg/join callers).
//   - Exception: DK_POOL columns explicitly flagged via `varchar_columns` (plan-
//     time known to be a GROUP BY VARCHAR key — see native_varchar_pool_decode.hpp
//     for why TPC-H's l_returnflag/l_linestatus land DK_POOL despite being
//     dict-encoded: rugo's "RLE skip-dense" decode path for non-nullable
//     dict-encoded byte_array columns, verified directly against real files)
//     are read from the wired MemoryPool and built as DRAKEN_VARCHAR. Any
//     other DK_POOL column (not flagged either way) still fails loud.
//   - Exception: DK_VARCHAR_DICT columns are supported, built directly via
//     draken_vector_from_dict (type-agnostic — see its .cpp: plain struct
//     population, no per-type branching, so it works for DrakenStringSlot data
//     exactly like it does for int64/float64). Long-string (arena-backed)
//     values ARE supported: DrakenVector itself has no arena field (see
//     draken/core/buffers.h — slots reference it via a byte OFFSET, never an
//     absolute pointer), so the arena transfers into VectorOwner.arena_buf
//     (draken/core/vector_owner.h) instead — any consumer reading a possibly-
//     long VARCHAR value must resolve the arena from the owning CxxColumn
//     (`.own->arena_buf.get()`), not assume inline-only.
//   - R6: ARRAY (parquet LIST) columns ARE handled. A list column always carries
//     repetition levels, so rugo's direct_kind_for classifies it DK_POOL
//     unconditionally (there is no direct list kind) and serializes it as
//     TAG_ARRAY; `array_columns[i]` (parallel to column_names, same convention as
//     decimal_columns / varchar_columns) is the plan-time flag that routes it to
//     native_array_pool_decode.hpp — a faithful port of the trampoline's Cython
//     `_build_array_vector*`. Nested list<list<...>> included. The parent is a
//     dense DRAKEN_ARRAY of int32 offsets whose VectorOwner::child_owner owns the
//     element vector. An ARRAY<TIMESTAMP> leaf is retagged via LC_ARRAY_TIMESTAMP
//     (the trampoline's `vector_retag_array_child_as_timestamp64`). MAP and STRUCT
//     stay fail-closed at the plan-time gate.
// Planning (opening files, fetching footers, pruning row groups, sizing the
// pool) stays exactly where the phase split puts it: Python, done once, before
// any of this runs — see NativeScanPlan / open_native_scan_plan in pool_reader.pyx.

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <memory>
#include <mutex>
#include <new>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "operator.hpp"
#include "trace.hpp"              // TC_IO_WAIT / trace_begin / trace_end
#include "scan_tel.hpp"           // scan_tel::str_* — shape the ENGINE receives
#include "io_pipeline.hpp"        // rugo::ParquetIOPipeline, MorselRef, ColumnOut, DK_*
#include "metadata.hpp"           // FileStats, RowGroupStats, ColumnStats
#include "engine/parquet_footer_map.hpp"  // ParquetFooterMap: shared, never-copied footers
#include "runtime_bound.hpp"       // RuntimeKeyBound — runtime min/max join filter
#include "runtime_key_filter.hpp"  // runtime join KEY filter, tested in the decode workers
#include "parquet_stat_ordinal.hpp"  // stat_bytes_to_ordinal — footer stats -> draken ordinal
#include "topn_boundary.hpp"         // TopNBoundary — Top-N runtime boundary
#include "parquet_bloom_probe.hpp"   // ParquetBloomProbe — remote bloom membership
#include "core/vector_alloc.h"    // draken_vector_from_dense / draken_vector_from_dict
#include "core/vector_owner.h"    // VectorOwner, OwnedBuffer
#include "memory_pool.hpp"        // opteryx::MemoryPool
#include "native_decimal_pool_decode.hpp"  // build_pool_decimal_column
#include "native_vector_pool_decode.hpp"   // build_pool_vector_fp16_column
#include "native_varchar_pool_decode.hpp"  // build_pool_varchar_dict_column
#include "native_array_pool_decode.hpp"    // build_pool_array_column (R6)
#include "engine/ladder_widening.hpp"     // is_ladder_widening / ladder_widen (declared-width coercion)
#include "ops/kernels/error_handling.h"    // draken_error_sentinel
#include "core/draken_capi.h"            // draken_vecresult_child_owner_new_c
#include "logical_type.h"                  // LogicalType / logical_type_intern (WP-11 descriptors)
#include "core/alloc.h"                    // draken_malloc / draken_free (WP-11 temporal narrow)
#include "native_expression.hpp"           // ExprProgram / ExprFilterFn — scan prefilter
#include "null_constant_column.hpp"         // null_constant_column — schema-evolution fill
#include "native_sort.hpp"                 // gather_rows / make_empty_col / kGatherNullRow — typed all-NULL ARRAY fill

// R2 (scan-pushed LIMIT) row truncation. Lives in draken next to the take/slice
// machinery; resolved at load time from draken_native, the same dynamic-lookup
// path native_unnest.hpp's cxx_unnest_c uses.
extern "C" CxxMorsel* cxx_slice_c(const CxxMorsel* m, uint32_t start, uint32_t length);
extern "C" CxxMorsel* cxx_mask_c(const CxxMorsel* m, const DrakenVector* mask);
extern "C" void cxx_morsel_delete(CxxMorsel* m);

namespace opteryx::engine {

// WP-11 per-column logical-coercion packing (parallel to column_names; 0 = none).
// Mirrors the trampoline scan's `_sp_coerce_ops` exactly, packed into one int so it
// threads through the existing `vector<int>`-style plan→native channel:
//   bits [0:4]  kind   0=none 1=decimal(int64-backed) 3=date32 4=timestamp64
//                       5=array-with-timestamp-element
//                       (decimal128 is self-describing via DK_DECIMAL128 +
//                       ColumnOut.dec_* and needs NO entry)
//                       6=ipv4 7=time (parquet TIME -> INT64 + TIME[unit], scaled
//                       from the file's unit to the packed unit)
//                       8=vector_fp16 (parquet FINITE_VECTOR of FLOAT16)
//   bits [4:8]  unit   0=s 1=ms 2=us 3=ns  (timestamp, array<timestamp>, time)
//   bits [8:16] precision  (int64-backed decimal only)
//   bits [16:24] scale      (int64-backed decimal only)
//   bits [8:31]  dimension  (vector_fp16 only; the declared VECTOR(n))
enum : int {
    LC_NONE = 0, LC_DECIMAL64 = 1, LC_DATE = 3, LC_TIMEOFDAYSTAMP = 4,
    // R6: ARRAY whose ELEMENT is a TIMESTAMP. The parquet list<timestamp> leaf
    // decodes as physical int64 and the IPC wire format carries no logical type,
    // so the child needs the same unit-carrying retag the scalar case gets —
    // mirroring the trampoline's `_sp_array_ts_unit_map` / op kind 4.
    LC_ARRAY_TIMESTAMP = 5,
    // IPV4 REFINES an already-complete physical type (UINT32) instead of
    // completing a parameterized one, so the column decodes through the ordinary
    // unsigned-int path and only the descriptor is attached — no width change, no
    // conversion. Without it a catalog-declared IPv4 column arrives as bare
    // UINT32: integer rendering instead of dotted-decimal, and a hard refusal from
    // CIDR_AGG, which requires the descriptor.
    LC_IPV4 = 6,
    // Parquet TIME. The binder declares a parquet TIME column TIME[us], the engine's
    // canonical TIME (INT64 + LogicalKind::TIME, microseconds since midnight, as
    // CAST produces it); a catalog may declare another unit. A file stores ms
    // (INT32), us or ns (INT64), per FILE, so the scan rescales from the file's
    // unit (ColumnOut::time_unit) to the DECLARED unit packed in bits [4:8] and
    // attaches the descriptor.
    LC_TIMEOFDAY = 7,
    // A FINITE_VECTOR(n) of FLOAT16 lands DK_POOL (it has repetition levels) as
    // TAG_VECTOR_FP16, already in VECTOR_FP16 layout; the declared n is checked
    // against the file's (native_vector_pool_decode.hpp).
    LC_VECTOR_FP16 = 8,
};
static inline int lc_kind(int packed)      { return packed & 0xF; }
static inline int lc_unit(int packed)      { return (packed >> 4) & 0xF; }
static inline int lc_precision(int packed) { return (packed >> 8) & 0xFF; }
static inline int lc_scale(int packed)     { return (packed >> 16) & 0xFF; }
static inline uint32_t lc_dimension(int packed) { return ((uint32_t)packed >> 8) & 0x7FFFFFu; }

// Rescale a TIME value between unit codes (0=s 1=ms 2=us 3=ns). Widening goes
// through unsigned arithmetic so a garbage value under a NULL slot cannot be signed
// overflow; narrowing truncates toward zero, which for a time of day (>= 0) is floor.
static inline int64_t time_rescale(int64_t raw, int from, int to) {
    if (from == to) return raw;
    if (to > from) {
        uint64_t f = 1;
        for (int k = from; k < to; ++k) f *= 1000u;
        return static_cast<int64_t>(static_cast<uint64_t>(raw) * f);
    }
    int64_t d = 1;
    for (int k = to; k < from; ++k) d *= 1000;
    return raw / d;
}

// ---- NativeScanColumnBuilder ------------------------------------------------------
// The decode half of the native scan: rugo ColumnOut -> CxxColumn, for every shape a
// projected parquet column can arrive in. Split out of NativeParquetScanSource (and
// otherwise unchanged) so the R3 two-pass late-materialization Source
// (native_latmat_scan_source.hpp) can build ITS pass-1 and pass-2 columns through the
// same code rather than a second copy of it — one decoder, two callers. The plan-time
// per-column flag arrays below are exactly the ones threaded from open_native_scan_plan;
// the latmat Source holds one builder per pass, each pointing at that pass's arrays.
struct NativeScanColumnBuilder {
    // Decimal pool-path support (see native_decimal_pool_decode.hpp): `pool` is
    // the same MemoryPool wired into the pipeline via wire_pool_sink at planning
    // time; `decimal_columns[i]` (parallel to column_names) marks which
    // projected columns are known (plan-time, from the query's schema) to be
    // int64-backed DECIMAL, and therefore expected to land as DK_POOL. Both
    // may be null/empty when this scan has no decimal columns — every existing
    // caller keeps working with the fixed-width-only direct path unchanged.
    MemoryPool* pool = nullptr;
    const std::vector<uint8_t>* decimal_columns = nullptr;
    // Same convention as `decimal_columns`, for VARCHAR pool-path columns (see
    // native_varchar_pool_decode.hpp): TPC-H's l_returnflag/l_linestatus are
    // non-nullable dict-encoded byte_array columns that decode via rugo's "RLE
    // skip-dense" path and so classify DK_POOL rather than DK_VARCHAR_DICT —
    // verified directly against real files, this is not a hypothetical case.
    const std::vector<uint8_t>* varchar_columns = nullptr;
    // Per-projected-column declared string DrakenType (parallel to column_names):
    // DRAKEN_VARCHAR / NVARCHAR / VARBINARY for string columns, 0 for non-string.
    // Threaded from the plan-time schema so every string column — direct
    // (DK_VARCHAR / DK_VARCHAR_DICT) or pool (DK_POOL) — is tagged with its exact
    // declared type, byte-identically to column_deserializer.pyx's want_string_type.
    // Also the general-scan signal that a DK_POOL column is a VARCHAR (the agg/join
    // callers instead pass varchar_columns and leave this null → DRAKEN_VARCHAR).
    const std::vector<int>* string_types = nullptr;
    // WP-11: per-column packed logical-coercion plan (see the LC_* packing above),
    // parallel to column_names. null/empty → no temporal/decimal coercion (the
    // original numeric+string behaviour). Threaded from the plan-time schema so a
    // projected DATE/TIMESTAMP/TIME/int64-DECIMAL column is retagged natively,
    // byte-identically to the trampoline scan's `_coerce_vectors`.
    const std::vector<int>* logical_coerce = nullptr;
    // Per-projected-column DECLARED numeric width (parallel to column_names), 0 =
    // no widening for this column. A file may store a column NARROWER than the
    // relation's schema declares -- a legal schema evolution, and what ALTER
    // COLUMN ... TYPE leaves behind since it rewrites no data. Left as decoded,
    // those files' vectors reach the engine at the stored width and the first
    // operation that puts two files' columns together fails ("concat: all inputs
    // must share one type"). The plan decides WHICH pairs are legal (opteryx's
    // `is_legal_widen`, the same predicate ALTER is checked against) and sends
    // only the declared target here; this file widens, it does not have a policy.
    const std::vector<int>* widen_types = nullptr;
    // E37: per-projected-column flag (parallel to column_names) — 1 iff this column
    // is consumed as a GROUP BY / JOIN / DISTINCT key downstream, so the scan should
    // carry its hash SEED (VectorOwner::keyhash_buf) for hash-once reuse. Default
    // null/empty → no column keyed → NO sidecar built (the pay-for-use gate; plain
    // SELECT / LIKE / standalone rugo build nothing). See E37 §7.2.
    const std::vector<uint8_t>* hash_key_columns = nullptr;
    // R6: same convention as `decimal_columns` / `varchar_columns`, for ARRAY
    // (parquet LIST) columns — `array_columns[i]` = 1 marks a projected column the
    // plan knows (from the schema) is an ARRAY, and which therefore ALWAYS lands
    // DK_POOL: rugo's direct_kind_for classifies any column with repetition levels
    // as pool-routed, regardless of encoding, and serializes it as TAG_ARRAY. The
    // flag is what tells this Source which decoder owns that blob; without it the
    // three pool shapes (decimal / varchar / array) are indistinguishable from the
    // DirectKind alone. null/empty for every scan with no array columns.
    const std::vector<uint8_t>* array_columns = nullptr;
    // A catalog table's declared shape for each nested (JSON-rendered) column, parallel to
    // column_names (an empty entry = none): the column is rendered with the TABLE's member names,
    // each file's fields matched by field id (rugo/src/parquet/nested_json.hpp). Null = none declared.
    const std::vector<std::vector<rugo::DeclaredNode>>* declared_shapes = nullptr;

    // R6: is projected column i a plan-flagged ARRAY column?
    bool is_array_column(size_t i) const {
        return array_columns != nullptr && i < array_columns->size()
            && (*array_columns)[i] != 0;
    }

    // E37: does projected column i want its hash seed carried? Default false.
    bool wants_keyhash(size_t i) const {
        return hash_key_columns != nullptr && i < hash_key_columns->size()
            && (*hash_key_columns)[i] != 0;
    }

    // Packed coercion plan for projected column i (0 = none).
    int coerce_for(size_t i) const {
        if (logical_coerce != nullptr && i < logical_coerce->size())
            return (*logical_coerce)[i];
        return 0;
    }

    // Declared string DrakenType for projected column i, defaulting to DRAKEN_VARCHAR
    // when no per-column type was threaded (agg/join callers) — matches the historic
    // hardcoded tag those paths relied on.
    // Declared numeric width for projected column i, 0 when none is planned.
    DrakenType widen_for(size_t i) const {
        if (widen_types == nullptr || i >= widen_types->size()) return static_cast<DrakenType>(0);
        return static_cast<DrakenType>((*widen_types)[i]);
    }

    DrakenType string_type_for(size_t i) const {
        if (string_types != nullptr && i < string_types->size() && (*string_types)[i] != 0)
            return static_cast<DrakenType>((*string_types)[i]);
        return DRAKEN_VARCHAR;
    }

    static bool direct_kind_supported(int dk) {
        switch (dk) {
            case rugo::DK_INT64: case rugo::DK_FLOAT32: case rugo::DK_FLOAT64:
            case rugo::DK_INT64_DICT: case rugo::DK_FLOAT64_DICT: case rugo::DK_FLOAT32_DICT:
            case rugo::DK_DECIMAL128: case rugo::DK_DECIMAL128_DICT: case rugo::DK_BOOL:
            case rugo::DK_UUID: case rugo::DK_UUID_DICT:
            case rugo::DK_INTERVAL: case rugo::DK_INTERVAL_DICT:
            // A1 (E33): exact-width integer direct kinds — dense
            // (DK_UINT8/16/32/64, DK_INT8/16/32) and dict-shaped (DK_*_DICT).
            // Signed narrow ints no longer widen to DK_INT64, so the signed
            // family needs the same tags as the unsigned one.
            case rugo::DK_UINT8:  case rugo::DK_UINT16:
            case rugo::DK_UINT32: case rugo::DK_UINT64:
            case rugo::DK_UINT8_DICT:  case rugo::DK_UINT16_DICT:
            case rugo::DK_UINT32_DICT: case rugo::DK_UINT64_DICT:
            case rugo::DK_INT8:  case rugo::DK_INT16: case rugo::DK_INT32:
            case rugo::DK_INT8_DICT:  case rugo::DK_INT16_DICT:
            case rugo::DK_INT32_DICT:
                return true;
            default:
                return false;
        }
    }

    static DrakenType draken_type_for(int dk) {
        switch (dk) {
            case rugo::DK_INT64:      case rugo::DK_INT64_DICT:   return DRAKEN_INT64;
            case rugo::DK_FLOAT32:    case rugo::DK_FLOAT32_DICT: return DRAKEN_FLOAT32;
            case rugo::DK_DECIMAL128: case rugo::DK_DECIMAL128_DICT: return DRAKEN_DECIMAL128;
            case rugo::DK_UUID:       case rugo::DK_UUID_DICT:    return DRAKEN_UUID;
            case rugo::DK_INTERVAL:   case rugo::DK_INTERVAL_DICT: return DRAKEN_INTERVAL;
            case rugo::DK_BOOL:                                   return DRAKEN_BOOL;
            // A1 (E33): preserve the exact declared width and signedness (dense + dict
            // share the tag), byte-identical to the trampoline's _wrap_direct /
            // _wrap_num_dict_direct.
            case rugo::DK_UINT8:      case rugo::DK_UINT8_DICT:   return DRAKEN_UINT8;
            case rugo::DK_UINT16:     case rugo::DK_UINT16_DICT:  return DRAKEN_UINT16;
            case rugo::DK_UINT32:     case rugo::DK_UINT32_DICT:  return DRAKEN_UINT32;
            case rugo::DK_UINT64:     case rugo::DK_UINT64_DICT:  return DRAKEN_UINT64;
            case rugo::DK_INT8:       case rugo::DK_INT8_DICT:    return DRAKEN_INT8;
            case rugo::DK_INT16:      case rugo::DK_INT16_DICT:   return DRAKEN_INT16;
            case rugo::DK_INT32:      case rugo::DK_INT32_DICT:   return DRAKEN_INT32;
            default:                                              return DRAKEN_FLOAT64;
        }
    }

    // A1 (E33): a numeric dict-shaped direct kind (dictionary values + per-row
    // uint32 codes). Parallel to the DK_INT64_DICT / DK_FLOAT*_DICT set.
    static bool is_numeric_dict_kind(int dk) {
        switch (dk) {
            case rugo::DK_INT64_DICT: case rugo::DK_FLOAT64_DICT: case rugo::DK_FLOAT32_DICT:
            case rugo::DK_UINT8_DICT:  case rugo::DK_UINT16_DICT:
            case rugo::DK_UINT32_DICT: case rugo::DK_UINT64_DICT:
            case rugo::DK_INT8_DICT:   case rugo::DK_INT16_DICT:
            case rugo::DK_INT32_DICT:
            case rugo::DK_DECIMAL128_DICT: case rugo::DK_UUID_DICT:
            case rugo::DK_INTERVAL_DICT:
                return true;
            default:
                return false;
        }
    }

    // WP-11: build a projected DATE / TIMESTAMP / TIME column from a direct/dict column.
    // TIME is the one that moves values: INT64 + LogicalKind::TIME, rescaled from
    // the file's unit (ColumnOut::time_unit) to the declared unit.
    // Mirrors the trampoline scan's reinterpret_as_date32 /
    // retag_int64_as_timestamp64 exactly:
    //   - DATE32 emits an int32 payload (per data_length, so dict-shaped columns
    //     convert the dictionary values and keep their codes) and carries no
    //     logical type,
    //   - TIMESTAMP64 keeps the int64 payload, only changes the tag, and attaches
    //     an interned LogicalType carrying the unit (mandatory: a
    //     DRAKEN_TIMESTAMP64 with a nullptr descriptor is a hard error in draken).
    //
    // The DATE carrier width is read from `dk`, never assumed: a DATE column is
    // physical int32 and now decodes at that width (DK_INT32), though it can also
    // arrive already widened (DK_INT64). Treating a 4-byte payload as int64 would
    // read past the end of the buffer, so this must follow `dk`.
    bool build_temporal_column(rugo::MorselRef& result, size_t i, int dk, int packed,
                               CxxColumn& out) {
        const int kind = lc_kind(packed);
        const bool is_dict = (dk == rugo::DK_INT64_DICT || dk == rugo::DK_INT32_DICT);
        const bool src_is_32 = (dk == rugo::DK_INT32 || dk == rugo::DK_INT32_DICT);
        const uint32_t length = result.columns[i].length;
        const uint32_t data_length = is_dict ? result.columns[i].data_length : length;
        uint8_t* validity = nullptr;
        void* data = rugo::morsel_take_direct(result, i, &validity);
        void* codes = nullptr;
        if (is_dict) {
            void* arena = nullptr;
            rugo::morsel_take_string(result, i, &arena, &codes);  // codes only (numeric dict)
        }

        const bool is_date = (kind == LC_DATE);
        const bool is_time = (kind == LC_TIMEOFDAY);
        const DrakenType dtype = is_date ? DRAKEN_DATE32
                                         : (is_time ? DRAKEN_INT64 : DRAKEN_TIMESTAMP64);

        void* payload = data;
        OwnedBuffer<void> data_buf;
        if (is_time) {
            // Rescale to the DECLARED unit, from THIS file's unit. An INT32 carrier is
            // parquet TIME(MILLIS) -- the only unit INT32 can hold -- so an
            // unrecorded unit on it means ms. Converted over the physical values
            // (data_length) so dict-shaped columns keep their codes. A value already
            // in the declared unit on an int64 carrier is kept as is: no copy.
            const int to_unit = lc_unit(packed);
            int from_unit = to_unit;
            switch (result.columns[i].time_unit) {
                case 1: from_unit = 1; break;
                case 2: from_unit = 2; break;
                case 3: from_unit = 3; break;
                default:
                    if (src_is_32) from_unit = 1;
            }
            if (src_is_32 || from_unit != to_unit) {
                int64_t* nd = static_cast<int64_t*>(
                    draken_malloc((data_length > 0u ? data_length : 1u) * sizeof(int64_t)));
                if (src_is_32) {
                    const int32_t* sd = static_cast<const int32_t*>(data);
                    for (uint32_t k = 0; k < data_length; ++k)
                        nd[k] = time_rescale(static_cast<int64_t>(sd[k]), from_unit, to_unit);
                } else {
                    const int64_t* sd = static_cast<const int64_t*>(data);
                    for (uint32_t k = 0; k < data_length; ++k)
                        nd[k] = time_rescale(sd[k], from_unit, to_unit);
                }
                draken_free(data);
                payload = nd;
                data_buf = OwnedBuffer<void>(nd);
            } else {
                data_buf = OwnedBuffer<void>(data);
            }
        } else if (is_date && !src_is_32) {
            // int64 → int32 over the physical values (data_length), preserving any
            // dict codes: byte-identical to draken's vector_reinterpret_as_date32.
            int32_t* nd = static_cast<int32_t*>(
                draken_malloc((data_length > 0u ? data_length : 1u) * sizeof(int32_t)));
            const int64_t* sd = static_cast<const int64_t*>(data);
            for (uint32_t k = 0; k < data_length; ++k)
                nd[k] = static_cast<int32_t>(sd[k]);
            draken_free(data);
            payload = nd;
            data_buf = OwnedBuffer<void>(nd);
        } else {
            // Already int32 (DATE at its physical width): retag only, no conversion.
            data_buf = OwnedBuffer<void>(data);
        }
        OwnedBuffer<uint8_t> val_buf(validity);
        OwnedBuffer<void> codes_buf(codes);

        DrakenVector v = is_dict
            ? draken_vector_from_dict(payload, data_length,
                                      static_cast<const uint32_t*>(codes), length, dtype, validity)
            : draken_vector_from_dense(payload, length, dtype, validity);
        // Clustering hint (rugo sorting_columns, trust-gated in metadata.cpp) — a
        // DATE/TIMESTAMP column is a very plausible clustering key. See the plain
        // numeric branch in build_column() for the same treatment.
        if (result.columns[i].row_sorted)
            v.flags |= DRAKEN_ROW_SORTED |
                       (result.columns[i].row_sorted_descending ? DRAKEN_ROW_SORTED_DESC : 0);
        out.own = std::make_shared<VectorOwner>(v, std::move(data_buf), std::move(val_buf),
                                                 std::move(codes_buf));
        if (kind == LC_TIMEOFDAYSTAMP) {
            LogicalType lt;
            lt.kind = LogicalKind::TIMESTAMP;
            lt.unit = static_cast<TimestampUnit>(lc_unit(packed));
            lt.offset_minutes = 0;
            out.own->logical_type = logical_type_intern(lt);
        } else if (is_time) {
            LogicalType lt;
            lt.kind = LogicalKind::TIME;
            lt.unit = static_cast<TimestampUnit>(lc_unit(packed));
            lt.offset_minutes = 0;
            out.own->logical_type = logical_type_intern(lt);
        }
        out.view = out.own->vec;
        return true;
    }

    // Build a CxxColumn straight from ColumnOut's owned buffers — no Vector, no
    // PyObject. morsel_take_direct/morsel_take_string transfer ownership out of
    // the MorselRef (nulling its slots so ~MorselRef won't double-free); the
    // OwnedBuffers below take that same ownership over to the VectorOwner.
    bool build_column(rugo::MorselRef& result, size_t i, CxxColumn& out, ErrCtx& err) {
        int dk = result.columns[i].direct_kind;
        // Diagnostic (scan_tel): the shape the ENGINE receives, recorded before any
        // of the branches below can transform it. Paired with rugo_tel's ba_*
        // counters — those say what the decoder emitted, these say what survived
        // direct_kind_for()'s classification to reach an operator. Counted here
        // rather than read back through Python because execute_to_morsels merges
        // and splits to an output row target, which changes the observed shape.
        {
            const bool is_str = (string_types != nullptr && i < string_types->size() &&
                                 (*string_types)[i] != 0);
            const long long nrows = static_cast<long long>(result.columns[i].length);
            if (!is_str) {
                scan_tel::other_cols.fetch_add(1, std::memory_order_relaxed);
            } else if (dk == rugo::DK_VARCHAR_DICT) {
                scan_tel::str_dict_cols.fetch_add(1, std::memory_order_relaxed);
                scan_tel::str_dict_rows.fetch_add(nrows, std::memory_order_relaxed);
                // data_length = unique-value slots, so entries/rows is the achieved
                // compression at the engine boundary — the number that says whether
                // a surviving dictionary is actually worth anything downstream.
                scan_tel::str_dict_entries.fetch_add(
                    static_cast<long long>(result.columns[i].data_length),
                    std::memory_order_relaxed);
            } else if (dk == rugo::DK_POOL) {
                scan_tel::str_pool_cols.fetch_add(1, std::memory_order_relaxed);
                scan_tel::str_pool_rows.fetch_add(nrows, std::memory_order_relaxed);
            } else {
                scan_tel::str_dense_cols.fetch_add(1, std::memory_order_relaxed);
                scan_tel::str_dense_rows.fetch_add(nrows, std::memory_order_relaxed);
            }
        }
        // R6: an ARRAY column has repetition levels, so direct_kind_for routes it
        // to the pool unconditionally. Anything else means the plan's schema and
        // the decoded data disagree — a direct-kind buffer read as a list would be
        // silent garbage, so fail loud instead.
        const bool is_vector = lc_kind(coerce_for(i)) == LC_VECTOR_FP16;
        if (is_vector && dk != rugo::DK_POOL) {
            err.code = 1;
            err.msg = "NativeParquetScanSource: column planned as VECTOR_FP16 did not "
                      "decode to the pool path";
            return false;
        }
        if (is_array_column(i) && dk != rugo::DK_POOL) {
            err.code = 1;
            err.msg = "NativeParquetScanSource: column planned as ARRAY did not decode "
                      "to the pool path";
            return false;
        }
        if (dk == rugo::DK_POOL) {
            if (is_vector) {
                if (pool == nullptr) {
                    err.code = 1;
                    err.msg = "NativeParquetScanSource: VECTOR_FP16 column with no wired MemoryPool";
                    return false;
                }
                return build_pool_vector_fp16_column(pool, result.columns[i].ref_id,
                                                     lc_dimension(coerce_for(i)), out, err);
            }
            if (is_array_column(i)) {
                if (pool == nullptr) {
                    err.code = 1;
                    err.msg = "NativeParquetScanSource: ARRAY column with no wired MemoryPool";
                    return false;
                }
                const int packed = coerce_for(i);
                return build_pool_array_column(
                    pool, result.columns[i].ref_id,
                    lc_kind(packed) == LC_ARRAY_TIMESTAMP ? 1 : 0,
                    lc_unit(packed), out, err);
            }
            bool is_decimal = pool != nullptr && decimal_columns != nullptr &&
                               i < decimal_columns->size() && (*decimal_columns)[i] != 0;
            if (is_decimal) {
                if (!build_pool_decimal_column(pool, result.columns[i].ref_id, out, err))
                    return false;
                // WP-11: int64-backed DECIMAL carries no scale on the wire; attach the
                // plan-time-known precision/scale so a projected decimal reaches output
                // byte-identically to the trampoline's `_int64_to_decimal(v, p, s)`.
                const int packed = coerce_for(i);
                if (lc_kind(packed) == LC_DECIMAL64) {
                    LogicalType lt;
                    lt.kind = LogicalKind::DECIMAL;
                    lt.precision = static_cast<uint8_t>(lc_precision(packed));
                    lt.scale = static_cast<uint8_t>(lc_scale(packed));
                    out.own->logical_type = logical_type_intern(lt);
                }
                return true;
            }
            // A DK_POOL string column (RLE skip-dense, or the plain/non-positional
            // pool fallback — see io_pipeline.hpp direct_kind_for) is flagged either
            // by the general-scan per-column string type or the agg/join
            // varchar_columns array; build_pool_varchar_column handles BOTH pool
            // string tags (6 dict / 7 plain).
            bool is_varchar = pool != nullptr &&
                ((varchar_columns != nullptr && i < varchar_columns->size() &&
                  (*varchar_columns)[i] != 0) ||
                 (string_types != nullptr && i < string_types->size() &&
                  (*string_types)[i] != 0));
            if (is_varchar)
                return build_pool_varchar_column(pool, result.columns[i].ref_id,
                                                 string_type_for(i), out, err);
            return false;
        }
        if (dk == rugo::DK_VARCHAR_DICT) {
            // Dict-shaped byte_array (build_direct_string_dict in io_pipeline.hpp):
            // data_length unique slots + a per-row uint32 codes selection, long
            // values in `arena`. emit_dict_string_column copies slots+arena into the
            // canonical [DrakenStringArena|slots|arena] consolidated block — a raw
            // slot pointer is NOT a valid string vector `data` (str kernels read it
            // as DrakenStringArena*). Arena offsets are relative, so the verbatim
            // copy needs no rebasing.
            uint32_t length = result.columns[i].length;
            uint32_t data_length = result.columns[i].data_length;
            size_t arena_len = result.columns[i].arena_len;
            uint8_t* validity = nullptr;
            void* slots = rugo::morsel_take_direct(result, i, &validity);
            void* arena = nullptr;
            void* codes = nullptr;
            rugo::morsel_take_string(result, i, &arena, &codes);
            // E37: take the carried seed ONLY if this column is a downstream key
            // (else leave it for ~MorselRef to free — no sidecar on non-key columns).
            uint64_t* kh = nullptr;
            if (wants_keyhash(i)) {
                kh = static_cast<uint64_t*>(result.columns[i].keyhash);
                result.columns[i].keyhash = nullptr;
            }
            emit_dict_string_column(static_cast<DrakenStringSlot*>(slots), data_length,
                                    static_cast<uint8_t*>(arena), arena_len,
                                    static_cast<uint32_t*>(codes), length,
                                    validity, string_type_for(i), out,
                                    result.columns[i].dict_sorted, kh,
                                    result.columns[i].row_sorted,
                                    result.columns[i].row_sorted_descending);
            return true;
        }
        if (dk == rugo::DK_VARCHAR) {
            // Plain (non-dict) byte_array → dense positional DrakenStringSlot array
            // (build_direct_string_plain in io_pipeline.hpp), one slot per row; long
            // values live in `arena`, inline values in the slot. No per-row codes.
            uint32_t length = result.columns[i].length;
            size_t arena_len = result.columns[i].arena_len;
            uint8_t* validity = nullptr;
            void* slots = rugo::morsel_take_direct(result, i, &validity);
            void* arena = nullptr;
            void* codes = nullptr;
            rugo::morsel_take_string(result, i, &arena, &codes);  // codes null for plain
            // E37: take the carried seed ONLY if this column is a downstream key
            // (else leave it for ~MorselRef to free — no sidecar on non-key columns).
            uint64_t* kh = nullptr;
            if (wants_keyhash(i)) {
                kh = static_cast<uint64_t*>(result.columns[i].keyhash);
                result.columns[i].keyhash = nullptr;
            }
            emit_dense_string_column(static_cast<DrakenStringSlot*>(slots), length,
                                     static_cast<uint8_t*>(arena), arena_len,
                                     validity, string_type_for(i), out, kh,
                                     result.columns[i].payloads_elided,
                                     result.columns[i].row_sorted,
                                     result.columns[i].row_sorted_descending);
            return true;
        }
        // WP-11: a projected int64 (or widened-int32) column the plan flags as
        // DATE / TIMESTAMP / TIME is retagged natively (narrow + unit descriptor)
        // rather than emitted as plain INT64.
        const int packed = coerce_for(i);
        // DATE decodes at its physical int32 width (E33 exact-width integers) while
        // TIMESTAMP stays int64, so both carriers reach the temporal builder.
        if ((dk == rugo::DK_INT64 || dk == rugo::DK_INT64_DICT ||
             dk == rugo::DK_INT32 || dk == rugo::DK_INT32_DICT) &&
            lc_kind(packed) != LC_NONE && lc_kind(packed) != LC_IPV4)
            return build_temporal_column(result, i, dk, packed, out);
        if (!direct_kind_supported(dk)) return false;
        DrakenType dtype = draken_type_for(dk);
        uint32_t length = result.columns[i].length;
        uint8_t* validity = nullptr;
        void* data = rugo::morsel_take_direct(result, i, &validity);
        DrakenVector v;
        OwnedBuffer<void> data_buf(data);
        OwnedBuffer<uint8_t> val_buf(validity);
        OwnedBuffer<void> codes_buf;
        if (is_numeric_dict_kind(dk)) {
            uint32_t data_length = result.columns[i].data_length;
            void* arena = nullptr;
            void* codes = nullptr;
            rugo::morsel_take_string(result, i, &arena, &codes);  // codes only; arena unused (numeric dict)
            v = draken_vector_from_dict(data, data_length, static_cast<const uint32_t*>(codes),
                                        length, dtype, validity);
            if (result.columns[i].dict_sorted && draken_is_dict(&v))
                v.flags |= DRAKEN_DICT_KEYS_SORTED;
            codes_buf = OwnedBuffer<void>(codes);
        } else {
            v = draken_vector_from_dense(data, length, dtype, validity);
        }
        // Clustering hint (rugo sorting_columns, trust-gated in metadata.cpp).
        // Applies to any shape, unlike DRAKEN_DICT_KEYS_SORTED above, so it is
        // unconditional here (not gated on is_numeric_dict_kind).
        if (result.columns[i].row_sorted)
            v.flags |= DRAKEN_ROW_SORTED |
                       (result.columns[i].row_sorted_descending ? DRAKEN_ROW_SORTED_DESC : 0);
        out.own = std::make_shared<VectorOwner>(v, std::move(data_buf), std::move(val_buf),
                                                 std::move(codes_buf));
        // Widen to the declared width when this file stored the column narrower.
        // Placed after the owner is built so the decoded buffers are already under
        // RAII: the kernel reads from them and the owner frees them when it is
        // replaced. A planned target that is NOT a legal widening of what actually
        // decoded is left exactly as decoded -- same posture as the IPv4 arm below.
        // Neither DECIMAL128 nor IPV4 can reach a widening: both carry a logical
        // descriptor, which the plan-side policy excludes outright.
        const DrakenType want = widen_for(i);
        if (want != static_cast<DrakenType>(0) && want != dtype &&
            is_ladder_widening(dtype, want)) {
            VecResult wr = ladder_widen(want, &out.own->vec);
            if (wr.data == nullptr) {
                err.code = 1;
                err.msg = wr.error_msg != nullptr
                              ? wr.error_msg
                              : "NativeParquetScanSource: widening cast failed";
                return false;
            }
            out.own = std::shared_ptr<VectorOwner>(draken_vecresult_child_owner_new_c(wr));
            dtype = want;
        }
        if (dk == rugo::DK_DECIMAL128 || dk == rugo::DK_DECIMAL128_DICT) {
            // WP-11: DECIMAL128 carries its precision/scale on the footer (rugo's
            // parse_decimal_ps fills ColumnOut.dec_*); attach it so a projected
            // decimal128 reaches output byte-identically to the trampoline's
            // `_wrap_direct` → set_decimal_descriptor(dec_precision, dec_scale).
            LogicalType lt;
            lt.kind = LogicalKind::DECIMAL;
            lt.precision = result.columns[i].dec_precision;
            lt.scale = result.columns[i].dec_scale;
            out.own->logical_type = logical_type_intern(lt);
        }
        if (lc_kind(packed) == LC_IPV4) {
            LogicalType lt;
            lt.kind = LogicalKind::IPV4;
            out.own->logical_type = logical_type_intern(lt);
        } else if (result.columns[i].draken_logical_kind ==
                       static_cast<int>(LogicalKind::IPV4) &&
                   dtype == DRAKEN_UINT32 && !out.own->logical_type) {
            // The FILE's own annotation, as a fill-in. rugo writes the draken
            // logical kind into the parquet key-value metadata for kinds
            // parquet cannot express (see write_draken_logical_kv), so a column
            // whose IPv4-ness the plan does not know about — the scan schema
            // was derived from the footer rather than a catalog declaration —
            // is still reconstructed as an address rather than a bare uint32.
            //
            // The plan WINS where it declares something (ratified 2026-08-19):
            // this arm runs only when `packed` asked for no IPV4 retag. Guarded
            // on UINT32 because IPV4 REFINES uint32 — attaching it to any other
            // physical type would reinterpret unrelated bytes as addresses —
            // and on logical_type still being unset so it can never overwrite a
            // descriptor the DECIMAL128 branch above just attached. Absent on
            // both sides attaches nothing: a file written before this side
            // channel existed reads exactly as it did.
            LogicalType lt;
            lt.kind = LogicalKind::IPV4;
            out.own->logical_type = logical_type_intern(lt);
        }
        out.view = out.own->vec;
        return true;
    }
};

// THE parquet row-group skip test for the Top-N runtime boundary
// (docs/TOPN_RUNTIME_BOUNDARY_DESIGN.md §2.2), shared by NativeParquetScanSource and
// LatmatScanSource so the two consumers cannot disagree. True iff no row of this row group can reach the
// top n, given boundary `boundary` on physical column `column`:
//
//   stats present  ∧  ord(min) > boundary  (ascending; ord(max) < boundary descending)
//                  ∧  (NULLS LAST  ∨  null_count is known and == 0)
//
// Strict on purpose: a row EQUAL to the boundary may tie for n-th place and is never
// skipped. Every reason we cannot decide — column absent from the footer, no
// statistic, an unconvertible type, an unknown null count under NULLS FIRST — keeps
// the row group. A test we cannot evaluate costs a read; one evaluated wrongly costs
// an answer.
inline bool topn_excludes_row_group(const RowGroupStats& rg, const std::string& column,
                                    bool ascending, bool nulls_first, int64_t boundary) {
    // Unpublished: the loosest ordinal, which the strict test below can never beat
    // anyway — this only saves the column lookup.
    if (ascending ? boundary == std::numeric_limits<int64_t>::max()
                  : boundary == std::numeric_limits<int64_t>::min())
        return false;
    for (const ColumnStats& cs : rg.columns) {
        if (cs.name != column) continue;
        // NULLS FIRST: a NULL beats every value, so the footer must PROVE there are
        // none (-1 = unknown keeps the row group, as does any real null).
        if (nulls_first && cs.null_count != 0) return false;
        int64_t ord = 0;
        if (ascending) {
            if (!cs.has_min) return false;
            if (!stat_bytes_to_ordinal(cs.physical_type, cs.logical_type, cs.min, &ord))
                return false;
            return ord > boundary;
        }
        if (!cs.has_max) return false;
        if (!stat_bytes_to_ordinal(cs.physical_type, cs.logical_type, cs.max, &ord))
            return false;
        return ord < boundary;
    }
    return false;
}

// Row admission: WHICH ROWS of each row group the scan may decode at all, decided once at
// execution start (make_global, on the driver thread, before any worker runs). Merge-on-read
// deletes (delete_admission.hpp) are the one admission: a file admits every row that is not
// deleted. Admitted rows are decoded through the pipeline's row masks
// (selective decode), and a row group with no admitted row is never submitted.
struct RowAdmission {
    virtual ~RowAdmission() = default;
    // Decide. `footers` are the scan's own (keyed by fetch path, as work items are).
    virtual bool prepare(const ParquetFooterMap& footers, std::string* err) = 0;
    // Row group `rg` of `path`: nullptr = every row; else one byte per row, 1 = admit.
    virtual const std::vector<uint8_t>* mask(const std::string& path, int rg) const = 0;
};

struct NativeParquetScanGlobal : GlobalSourceState {
    std::mutex mtx;
    int next_to_submit = 0;
    int results_received = 0;
    // R2 (scan-pushed LIMIT): rows already handed downstream, across ALL workers.
    // Guarded by `mtx` together with the submit/receive counters — the emit
    // decision and the submit decision must see one consistent view.
    int64_t rows_emitted = 0;
    // R2: work-item frontier beyond which no row group can contribute to the
    // LIMIT (computed once from the footer row counts; == kept.size()
    // when unlimited). Read-only after make_global.
    int submit_cap = 0;
    // Runtime min/max join filter: indices into `work_items` that survived the
    // bound, in work-item order. EMPTY means "no bound was applied" and the
    // scan indexes `work_items` directly — byte-for-byte the pre-feature path,
    // and distinct from "the bound pruned everything", which is a kept list of
    // size 0 with `pruned_applied` set. Read-only after make_global.
    std::vector<int> kept;
    bool pruned_applied = false;
    // Units excluded AS THEY ARE WALKED — by the Top-N runtime boundary
    // (docs/TOPN_RUNTIME_BOUNDARY_DESIGN.md §4.1) or by a landed bloom round
    // (bloom_drop below): one flag per submittable unit, and how many. EMPTY when
    // neither is armed. A skipped unit is walked past but never submitted, so it
    // produces no result: the in-flight window and the FINISHED test count
    // `next_to_submit - units_skipped`, never `next_to_submit` alone — counting a
    // skipped unit as outstanding would wait forever for a result that never comes.
    // Entries are written under `mtx` by the worker that walks that unit, and read
    // back (outside the lock) only by that same worker when it submits its range.
    std::vector<uint8_t> unit_skip;
    int units_skipped = 0;
    // Remote bloom membership (parquet_bloom_probe.hpp): the round issued at
    // make_global; once it lands, `bloom_drop` flags (per submittable unit) every
    // unit some bloom proved holds no match. A flag only becomes a skip when the
    // walk reaches that unit, so a unit already submitted is read as before and
    // the counters above stay exact. All under `mtx`.
    std::unique_ptr<ParquetBloomRound> bloom;
    std::vector<uint8_t> bloom_drop;
    int64_t bloom_skipped = 0;
    std::string bloom_error;
    // Fetch-block id of every work item (parallel to `work_items`), inferred per
    // file from the chunk offsets (rugo::ParquetIOPipeline::infer_fetch_blocks):
    // consecutive submittable units with the same path and block id are one
    // pipeline submission, fetched together. Computed once in make_global.
    std::vector<int32_t> block_id;
    // Row admission's failure, raised by the first get_morsel (make_global cannot).
    std::string admission_error;
    // Byte window (window_bytes > 0, docs/PARQUET_WRITE_FOR_READ_SPEED.md §4.7.2):
    // the estimated bytes of every SUBMITTED unit, in submission order (skipped
    // units cost nothing and are not recorded), and the running totals admitted
    // and released. A claimed result slot releases the next unit's estimate in
    // submission order — results complete out of order, but the window only
    // needs the outstanding TOTAL, and the units of one scan are near-uniform.
    std::vector<int64_t> unit_cost_seq;
    int64_t bytes_admitted = 0;
    int64_t bytes_released = 0;
    int64_t bytes_in_flight_peak = 0;

    // Work-item index for the i-th submittable unit.
    int item_index(int i) const {
        return pruned_applied ? kept[static_cast<size_t>(i)] : i;
    }
    int item_count(size_t n_work_items) const {
        return pruned_applied ? static_cast<int>(kept.size())
                              : static_cast<int>(n_work_items);
    }
};

struct NativeParquetScanSource : Source, NativeScanColumnBuilder {
    // All borrowed from the caller's NativeScanPlan, which outlives this Source for
    // the whole pipeline run (the Python planning frame holds it alive). The per-column
    // decode flags (pool / decimal_columns / varchar_columns / string_types /
    // logical_coerce / hash_key_columns / array_columns) live on the
    // NativeScanColumnBuilder base — same arrays, same meaning, shared with the R3
    // latmat Source.
    rugo::ParquetIOPipeline* pipeline;
    const ParquetFooterMap* footer_map;
    const std::vector<std::pair<std::string, int>>* work_items;
    const std::vector<std::string>* column_names;
    int in_flight_limit;
    // Byte window beside the row-group window (0 = off, the row-group window
    // alone). A fetch block is admitted while EITHER window has room: the
    // row-group window keeps today's behaviour wherever it binds, the byte
    // window lets a block of many byte-small row groups (a narrow column's run)
    // in without filling the row-group count. Off while a remote bloom round is
    // pending or a Top-N boundary is armed: their skips act only on units the walk
    // has not admitted yet. Set to the scan's own arena less
    // one row group's estimate (pool_reader.pyx, the same `est_rg` the arena is
    // sized from), so admitted bytes never outgrow what was reserved for them.
    int64_t window_bytes = 0;
    // R2: scan-pushed LIMIT — the maximum number of rows this scan may emit in
    // total, across every worker. -1 == unlimited (every pre-R2 caller).
    //
    // This is a CORRECTNESS obligation, not just an I/O optimization: when
    // LimitPushdownStrategy pushes a LIMIT into a scan it REMOVES the Limit node
    // from the plan (limit_pushdown.py::_apply_to_scan → remove_node(heal=True)),
    // so there is no downstream LimitOperator left to truncate. The scan is the
    // only thing enforcing it — exactly as the trampoline's `_records_to_read`
    // slice in `_commit_morsel_cxx` already does.
    //
    // Pushdown only happens for a scan with NO pushed predicate (limit_pushdown
    // refuses on `scan_node.predicates`) and no OFFSET, so "the first N rows in
    // whatever order the row groups complete" is a valid answer — the trampoline
    // is equally order-nondeterministic at dop>1 (concurrent `_single_pass_next`
    // pulls commit under `_scan_mtx` in completion order, not file order).
    int64_t row_limit;

    // Runtime min/max join filter — OWNED, appended at plan time by
    // add_runtime_bound below, AFTER this Source was constructed (the probe scan
    // is compiled before the join that supplies the bound is finished wiring).
    // Empty for every scan the compiler did not find eligible.
    RuntimeBoundSet runtime_;
    // Marginal row groups the runtime bound excluded that plan-time pruning had
    // not already dropped. Borrowed from the NativeScanPlan, which outlives the
    // run; written exactly once, in make_global, on the driver thread. Left at
    // its -1 sentinel when no bound was wired, so "the filter did not fire here"
    // stays distinguishable from "it fired and pruned nothing" — the design note
    // is explicit that an absent win must read as "the layout does not support
    // it", not as "the filter is broken".
    int64_t* row_groups_pruned_runtime_ = nullptr;

    // Plan-time only, on the compiler's thread, before run() is entered. `bound`
    // is an engine-owned RuntimeKeyBound slot whose address is stable for the
    // query; it may still be unfilled at this point (it is filled when the build
    // pipeline completes) and an unfilled bound contributes no term.
    void add_runtime_bound(std::string physical_column, const RuntimeKeyBound* bound) {
        runtime_.columns.push_back(std::move(physical_column));
        runtime_.bounds.push_back(bound);
    }

    void set_runtime_pruned_counter(int64_t* slot) { row_groups_pruned_runtime_ = slot; }

    // Runtime join KEY filter (runtime_key_filter.hpp; docs/VELOX_BORROW_PLAN.md item
    // 1). Plan-time only, on the compiler's thread: `slot` is an engine-owned
    // RuntimeKeyFilterSlot the build side's barrier publishes into, `want` the PLAN's
    // type of the key column (what this Source emits for it). Armed on the pipeline
    // per run in make_global, and only when a filter was actually published. The
    // decode workers test the key over the rows each result emits and hand back
    // MorselRef::key_mask, applied below before any operator sees a row.
    struct KeyFilterWire {
        std::string column;                       // physical (in-file) name
        const RuntimeKeyFilterSlot* slot = nullptr;
        DrakenType want = static_cast<DrakenType>(0);
        size_t position = 0;   // join probes between this scan and the filter's join
        bool costly_match = false;   // its join's match costs more than a hash miss
        std::unique_ptr<KeyAdmissionCtx> ctx;
    };
    std::vector<KeyFilterWire> key_filters_;

    void add_key_filter(std::string physical_column, const RuntimeKeyFilterSlot* slot,
                        DrakenType want, size_t position, bool costly_match) {
        KeyFilterWire w;
        w.column = std::move(physical_column);
        w.slot = slot;
        w.want = want;
        w.position = position;
        w.costly_match = costly_match;
        w.ctx = std::make_unique<KeyAdmissionCtx>();
        key_filters_.push_back(std::move(w));
    }

    // On the driver thread in make_global, after the build pipeline's barrier: arm
    // every wired key filter whose slot was published. Not under range settlement
    // (the pipeline refuses it), and not for a column outside the read set.
    void arm_key_filters() {
        if (key_filters_.empty() || pipeline == nullptr) return;
        std::vector<rugo::KeyAdmission> armed;
        // Join order over the scan's rows: the optimizer put the joins in this order,
        // so the first is usually the most selective, and every later filter then hashes
        // only the rows it kept — as a later join only probes an earlier one's survivors.
        std::vector<KeyFilterWire*> order;
        for (KeyFilterWire& w : key_filters_)
            if (w.slot != nullptr && w.slot->filter != nullptr) order.push_back(&w);
        std::stable_sort(order.begin(), order.end(),
                         [](const KeyFilterWire* a, const KeyFilterWire* b) {
                             return a->position < b->position;
                         });
        // A scan whose ONLY filter is the first join's arms nothing: a row that filter
        // rejects, the first join rejects itself at the same per-row price (a hash and a
        // miss), so alone it only duplicates the join. Its value is as the cheap first
        // stage in front of later filters (measured 2026-10-29: TPC-DS Q96 scan +12.6 ms
        // for join -12.8 ms alone; SSB Q2.3 1.02 -> 1.45 when dropped from in front of
        // the supplier filter).
        // Unless the join's per-row work is not that cheap after all:
        //  * its MATCH costs more than a hash miss (a SEMI join, or a residual
        //    condition) — TPC-H Q04;
        //  * its build is LARGE (RuntimeKeyFilter::kLargeBuildKeys), so its hash-table
        //    probe misses cache where the compact filter does not — TPC-H Q21, Q03.
        if (order.size() == 1 && order[0]->position == 0 && !order[0]->costly_match &&
            order[0]->slot->filter->keys < RuntimeKeyFilter::kLargeBuildKeys)
            order.clear();
        if (!pipeline->range_settle_armed()) {
            for (KeyFilterWire* wp : order) {
                KeyFilterWire& w = *wp;
                if (std::find(column_names->begin(), column_names->end(), w.column) ==
                    column_names->end())
                    continue;
                w.ctx->reset(w.slot->filter);
                w.ctx->want = w.want;
                rugo::KeyAdmission ka;
                ka.fn = &opteryx_key_admission_eval;
                ka.ctx = w.ctx.get();
                ka.col = w.column;
                armed.push_back(std::move(ka));
            }
        }
        pipeline->set_key_admissions(std::move(armed));
    }

    // Drop the rows a result's key_mask rejects (MorselRef::key_mask, one bit per row
    // of `m` as assembled). False = failed (err set). `m` is replaced by the
    // filtered morsel; an emptied one is the caller's to skip.
    bool apply_key_mask(const rugo::MorselRef& result, std::shared_ptr<CxxMorsel>& m,
                        ErrCtx& err) const {
        if (result.key_mask.empty()) return true;
        const uint32_t n = static_cast<uint32_t>(m->num_rows());
        bool lengths_agree = result.key_mask_rows == n;
        for (const CxxColumn& c : m->columns)
            if (c.view.length != n) lengths_agree = false;
        if (!lengths_agree) {
            // Exact, not byte-granular: a mask a few rows short of the morsel would
            // otherwise read padding bits as "drop" — a wrong answer, not an error.
            static thread_local std::string key_mask_err;
            key_mask_err = "NativeParquetScanSource: key mask covers " +
                           std::to_string(result.key_mask_rows) + " rows but the assembled "
                           "morsel holds " + std::to_string(n) + " (column lengths:";
            for (size_t ci = 0; ci < m->columns.size(); ++ci) {
                key_mask_err += " " + (ci < column_names->size() ? (*column_names)[ci] : std::string("?")) +
                                "=" + std::to_string(m->columns[ci].view.length);
                if (ci < prefilter_is_pred_.size() && prefilter_is_pred_[ci]) key_mask_err += "[pred]";
            }
            key_mask_err += "; key filters:";
            for (const KeyFilterWire& w : key_filters_) key_mask_err += " " + w.column;
            key_mask_err += ")";
            err.code = 1;
            err.msg = key_mask_err.c_str();
            return false;
        }
        DrakenVector mv = draken_vector_from_dense(
            const_cast<uint8_t*>(result.key_mask.data()), n, DRAKEN_BOOL, nullptr);
        CxxMorsel* masked = cxx_mask_c(m.get(), &mv);
        if (masked == nullptr) {
            err.code = 1;
            err.msg = "NativeParquetScanSource: key mask gather failed";
            return false;
        }
        m = std::shared_ptr<CxxMorsel>(masked, cxx_morsel_delete);
        return true;
    }

    // Remote bloom membership: the plan's probes (borrowed; the plan outlives the
    // run) and the plan's slot for how many units they excluded. Plan-time only,
    // on the compiler's thread, before run() is entered.
    const std::vector<ParquetBloomProbe>* bloom_probes_ = nullptr;
    int64_t* bloom_pruned_slot_ = nullptr;
    void set_bloom_probes(const std::vector<ParquetBloomProbe>* probes, int64_t* slot) {
        bloom_probes_ = probes;
        bloom_pruned_slot_ = slot;
    }

    // Under g.mtx: if the bloom round has landed and not been applied, flag every
    // unit it excludes. A failed fetch is the scan failing (the plan-time local
    // read raises the same way): the scan was going to read these files.
    void poll_bloom_round(NativeParquetScanGlobal& g) const {
        if (!g.bloom || g.bloom->applied) return;
        const int state = g.bloom->fetch->state.load(std::memory_order_acquire);
        if (state == 0) return;
        g.bloom->applied = true;
        if (state == 2) {
            g.bloom_error = "remote bloom filter read failed: " + g.bloom->fetch->error;
            return;
        }
        const std::vector<uint8_t> excluded =
            bloom_excluded_items(*g.bloom, *bloom_probes_, work_items->size());
        const int n = g.item_count(work_items->size());
        for (int u = 0; u < n; ++u)
            if (excluded[static_cast<size_t>(g.item_index(u))]) g.bloom_drop[static_cast<size_t>(u)] = 1u;
        g.bloom->fetch->bufs.clear();
        g.bloom->fetch->bufs.shrink_to_fit();
        g.bloom->cached.clear();
    }

    // Row admission (see RowAdmission). Borrowed; outlives the run. nullptr = admit all.
    RowAdmission* admission_ = nullptr;
    // Plan-time only, on the compiler's thread, before run() is entered.
    void set_row_admission(RowAdmission* admission) { admission_ = admission; }

    // Row identity (opteryx/constants/row_identity.py): columns appended after the read
    // set, one per entry of identity_kinds_ - kIdentityFile is the row's file as its
    // index in the TARGET's unpruned file list (the list the write sink maps it back
    // through - NOT this scan's position, which pruning shifts), kIdentityOrdinal its
    // zero-based physical row
    // number in that file (counted before deletes, page pruning and filtering). Numbered
    // from the footer's row-group row counts and the rows each result kept
    // (MorselRef::kept_rows), so every path that drops rows keeps the address exact.
    static constexpr uint8_t kIdentityFile = 0;
    static constexpr uint8_t kIdentityOrdinal = 1;
    std::vector<uint8_t> identity_kinds_;
    std::vector<std::string> identity_names_;
    // Fetch path -> (its file index, the first row of each of its row groups).
    std::unordered_map<std::string, std::pair<int64_t, std::vector<int64_t>>> identity_files_;

    // Plan-time only, on the compiler's thread, before run() is entered. `files` is
    // every file this scan reads, as fetch paths (the work items' keys); `file_index[f]`
    // is files[f]'s index in the target's unpruned file list.
    void set_row_identity(const std::vector<std::string>& files,
                          const std::vector<int64_t>& file_index, std::vector<uint8_t> kinds,
                          std::vector<std::string> names) {
        if (kinds.empty() || kinds.size() != names.size())
            throw std::runtime_error("set_row_identity: one name per identity column");
        if (file_index.size() != files.size())
            throw std::runtime_error("set_row_identity: one file index per scanned file");
        if (footer_map == nullptr)
            throw std::runtime_error("set_row_identity: row identity needs the scan's footers");
        for (size_t f = 0; f < files.size(); ++f) {
            auto fit = footer_map->find(files[f]);
            if (fit == footer_map->end())
                throw std::runtime_error("set_row_identity: a scanned file has no footer: " + files[f]);
            std::vector<int64_t> first_rows;
            first_rows.reserve(fit->second->row_groups.size());
            int64_t at = 0;
            for (const auto& rg : fit->second->row_groups) {
                first_rows.push_back(at);
                at += rg.num_rows;
            }
            if (!identity_files_.emplace(files[f], std::make_pair(file_index[f],
                                                                  std::move(first_rows))).second)
                throw std::runtime_error("set_row_identity: a file is listed twice: " + files[f]);
        }
        identity_kinds_ = std::move(kinds);
        identity_names_ = std::move(names);
        // No pipeline when pruning left nothing to read (and none decodes a zero-column scan).
        if (pipeline != nullptr) pipeline->set_report_kept_rows(true);
    }

    // Schema evolution: projected columns a file does not hold (a column added after
    // the file was written). The footer gate recorded them per file at plan time; the
    // file's row groups are read without them and each is emitted as an all-NULL
    // constant of the column's declared type — nothing read, nothing decoded.
    // Fetch path -> one flag per projected column (1 = the file lacks it). A file
    // absent from the map holds every projected column.
    std::unordered_map<std::string, std::vector<uint8_t>> absent_;
    // Parallel to column_names: a one-row all-NULL column of the declared type for
    // every column some file lacks (null `own` for the rest). Each emitted fill is a
    // constant view over it (null_constant_column), so its one slot is shared.
    std::vector<CxxColumn> null_templates_;

    // Parallel to column_names: for an ARRAY column some file lacks, a one-column
    // morsel holding a zero-row ARRAY typed with its element subtree (make_empty_col).
    // An ARRAY has no flat one-slot template to borrow (its `data` is offsets, its
    // payload a child vector), so its NULL fill is gathered from this schema instead
    // (kGatherNullRow), which is how a join emits a typed all-NULL ARRAY half. Null
    // for every other column.
    std::vector<MorselPtr> array_null_schema_;

    // The all-NULL fill of absent column `i`, `n` rows long: the shared constant view
    // for a flat type, a gathered typed all-NULL column for an ARRAY.
    CxxColumn absent_fill(size_t i, uint32_t n, ErrCtx& err) const {
        if (i >= array_null_schema_.size() || array_null_schema_[i] == nullptr)
            return null_constant_column(null_templates_[i], n);
        std::vector<uint32_t> order(n, kGatherNullRow);
        std::vector<uint32_t> row_m(n, 0), row_r(n, 0);
        const std::vector<MorselPtr> ms{array_null_schema_[i]};
        MorselPtr filled = gather_rows(ms, order, 0, n, row_m, row_r, {}, err);
        if (err.code == 0 && (filled == nullptr || filled->columns.size() != 1)) {
            err.code = 1;
            err.msg = "NativeParquetScanSource: the all-NULL ARRAY fill did not produce one column";
        }
        if (err.code != 0) return CxxColumn{};
        return filled->columns[0];
    }

    // One data slot of type `t`, zeroed, as the source of a constant all-NULL view.
    // Every type the scan can emit has a flat slot except ARRAY, which is filled from
    // `array_null_schema_` instead (see absent_fill).
    static CxxColumn make_null_template(DrakenType t, const LogicalType* lt) {
        OwnedBuffer<void> buf;
        if (draken_type_is_string_storage(t)) {
            // [DrakenStringArena | DrakenStringSlot[1]] — a zeroed slot is the NULL
            // sentinel (length 0), the same single-block layout a string constant uses.
            constexpr size_t kSlotAlign = alignof(DrakenStringSlot);
            const size_t struct_end =
                (sizeof(DrakenStringArena) + kSlotAlign - 1u) & ~(kSlotAlign - 1u);
            const size_t total = struct_end + sizeof(DrakenStringSlot);
            buf = OwnedBuffer<void>(draken_malloc(total));
            if (!buf) throw std::bad_alloc();
            std::memset(buf.get(), 0, total);
            auto* block = static_cast<uint8_t*>(buf.get());
            auto* sa = reinterpret_cast<DrakenStringArena*>(block);
            sa->slots = reinterpret_cast<DrakenStringSlot*>(block + struct_end);
            sa->length = 1u;
            sa->type = t;
        } else {
            // A VECTOR_FP16 slot is one whole vector: dimension halves.
            const size_t width = t == DRAKEN_BOOL ? 1u
                : t == DRAKEN_VECTOR_FP16 ? (lt != nullptr ? (size_t)lt->dimension * 2u : 0u)
                : draken_type_fixed_itemsize(t);
            if (width == 0u)
                throw std::invalid_argument(
                    "set_absent_columns: no all-NULL fill for draken type " +
                    std::to_string(static_cast<int>(t)));
            buf = OwnedBuffer<void>(draken_malloc(width));
            if (!buf) throw std::bad_alloc();
            std::memset(buf.get(), 0, width);
        }
        DrakenVector v = draken_vector_from_constant(buf.get(), 1u, t, nullptr);
        auto owner = std::make_shared<VectorOwner>(v, std::move(buf), OwnedBuffer<uint8_t>(nullptr));
        owner->logical_type = lt;
        CxxColumn c;
        c.view = owner->vec;
        c.own = std::move(owner);
        return c;
    }

    // Plan-time only, on the compiler's thread, before run() is entered. `files` are
    // fetch paths (the work items' keys); `absent[f]` holds one flag per projected
    // column for files[f]. `types`/`logical` are every projected column's declared
    // type — what this Source emits for it from a file that holds it.
    // `element[i]` is column i's ARRAY element subtree (empty for every other column);
    // an ARRAY column some file lacks must have one - its NULL fill is typed by it.
    void set_absent_columns(const std::vector<std::string>& files,
                            const std::vector<std::vector<uint8_t>>& absent,
                            const std::vector<DrakenType>& types,
                            const std::vector<const LogicalType*>& logical,
                            const std::vector<std::vector<EmptyColElem>>& element) {
        const size_t ncols = column_names->size();
        if (files.size() != absent.size())
            throw std::invalid_argument("set_absent_columns: one flag set per file");
        if (types.size() != ncols || logical.size() != ncols)
            throw std::invalid_argument("set_absent_columns: one declared type per projected column");
        null_templates_.assign(ncols, CxxColumn{});
        array_null_schema_.assign(ncols, nullptr);
        for (size_t f = 0; f < files.size(); ++f) {
            if (absent[f].size() != ncols)
                throw std::invalid_argument("set_absent_columns: one flag per projected column");
            for (size_t i = 0; i < ncols; ++i) {
                if (absent[f][i] == 0 || null_templates_[i].own || array_null_schema_[i] != nullptr)
                    continue;
                if (is_array_column(i)) {
                    if (i >= element.size() || element[i].empty())
                        throw std::invalid_argument(
                            "set_absent_columns: an ARRAY column has no resolved element type");
                    auto schema = std::make_shared<CxxMorsel>();
                    schema->columns.push_back(make_empty_col(DRAKEN_ARRAY, logical[i], element[i]));
                    array_null_schema_[i] = std::move(schema);
                    continue;
                }
                null_templates_[i] = make_null_template(types[i], logical[i]);
            }
            if (!absent_.emplace(files[f], absent[f]).second)
                throw std::invalid_argument("set_absent_columns: a file is listed twice: " + files[f]);
        }
    }

    // The projected columns `path` lacks, or nullptr when it holds them all.
    const std::vector<uint8_t>* absent_for(const std::string& path) const {
        if (absent_.empty()) return nullptr;
        auto it = absent_.find(path);
        return it == absent_.end() ? nullptr : &it->second;
    }

    // Append the identity columns for row group `rg` of `path` to `m`: its rows are the
    // row group's rows where `kept` is 1 (nullptr = every row), at most `limit` of them
    // (-1 = all). Fails loud when the count disagrees with the morsel's.
    bool append_row_identity(CxxMorsel& m, const std::string& path, int rg, const uint8_t* kept,
                             size_t kept_len, int64_t limit, ErrCtx& err) const {
        auto fit = identity_files_.find(path);
        auto fail = [&](const char* msg) { err.code = 1; err.msg = msg; return false; };
        if (fit == identity_files_.end())
            return fail("NativeParquetScanSource: row identity has no file index for a work item");
        const std::vector<int64_t>& first_rows = fit->second.second;
        if (rg < 0 || static_cast<size_t>(rg) >= first_rows.size())
            return fail("NativeParquetScanSource: row identity row group is outside its footer");
        const int64_t first = first_rows[static_cast<size_t>(rg)];
        const int64_t rg_rows = (*footer_map->find(path)->second).row_groups[static_cast<size_t>(rg)].num_rows;
        if (kept != nullptr && kept_len != static_cast<size_t>(rg_rows))
            return fail("NativeParquetScanSource: kept-row mask does not cover its row group");
        const size_t n = m.columns.empty() ? static_cast<size_t>(m.zero_col_rows) : m.num_rows();
        const size_t k = identity_kinds_.size();
        std::vector<OwnedBuffer<void>> bufs;
        bufs.reserve(k);
        for (size_t i = 0; i < k; ++i) {
            bufs.emplace_back(draken_malloc(sizeof(int64_t) * (n ? n : 1)));
            if (!bufs.back()) return fail("NativeParquetScanSource: out of memory building row identity");
        }
        size_t w = 0;
        for (int64_t r = 0; r < rg_rows && (limit < 0 || static_cast<int64_t>(w) < limit); ++r) {
            if (kept != nullptr && kept[r] == 0) continue;
            if (w == n)
                return fail("NativeParquetScanSource: row identity counts more rows than the morsel holds");
            for (size_t i = 0; i < k; ++i)
                static_cast<int64_t*>(bufs[i].get())[w] =
                    identity_kinds_[i] == kIdentityFile ? fit->second.first : first + r;
            ++w;
        }
        if (w != n)
            return fail("NativeParquetScanSource: row identity counts fewer rows than the morsel holds");
        m.zero_col_rows = 0;
        for (size_t i = 0; i < k; ++i) {
            DrakenVector v = draken_vector_from_dense(bufs[i].get(), static_cast<uint32_t>(n),
                                                      DRAKEN_INT64, nullptr);
            auto owner = std::make_shared<VectorOwner>(v, std::move(bufs[i]), OwnedBuffer<uint8_t>(nullptr));
            CxxColumn col;
            col.view = owner->vec;
            col.own = std::move(owner);
            m.columns.push_back(std::move(col));
            m.names.push_back(identity_names_[i]);
        }
        return true;
    }

    // Decide admission and drop every unit it admits nothing of. Runs after the runtime
    // bound, over what it kept, through the same `kept` list.
    void apply_row_admission(NativeParquetScanGlobal& g) const {
        if (admission_ == nullptr) return;
        if (footer_map == nullptr) { g.admission_error = "row admission needs the scan's footers"; return; }
        if (!admission_->prepare(*footer_map, &g.admission_error)) return;
        const int n = g.item_count(work_items->size());
        std::vector<int> kept;
        kept.reserve(static_cast<size_t>(n));
        for (int u = 0; u < n; ++u) {
            const int w = g.item_index(u);
            const auto& item = (*work_items)[static_cast<size_t>(w)];
            const std::vector<uint8_t>* m = admission_->mask(item.first, item.second);
            if (m == nullptr || std::find(m->begin(), m->end(), uint8_t{1}) != m->end()) kept.push_back(w);
        }
        g.kept = std::move(kept);
        g.pruned_applied = true;
    }

    // Top-N runtime boundary consumer (docs/TOPN_RUNTIME_BOUNDARY_DESIGN.md §4.1):
    // the engine-owned boundary the TopNSink fed by this scan publishes into, the
    // PHYSICAL (in-file) name of the Top-N's leading key, and its NULL placement.
    // nullptr = not armed, which is every scan the compiler did not find eligible.
    TopNBoundary* topn_boundary_ = nullptr;
    std::string topn_column_;
    bool topn_nulls_first_ = false;

    // Scan prefilter (docs/PARQUET_SELECTIVE_DECODE_DESIGN.md §2.1): the scan's
    // pushed predicate is evaluated on the rugo decode workers, which decode the
    // non-predicate columns for survivors only. This Source gathers the
    // predicate columns (flagged in prefilter_is_pred_, parallel to
    // column_names) by the worker's survivor mask; for a row group the worker
    // could not evaluate (empty survivor_mask — a shape its views decline) it
    // runs `prefilter_prog_` over the whole row group itself: the same program
    // the relocated ExprFilter would have run, so errors surface identically.
    bool prefilter_ = false;
    ExprProgram prefilter_prog_;
    ExprFilterFn prefilter_fn_ = nullptr;
    std::vector<uint8_t> prefilter_is_pred_;

    // Plan-time only, on the compiler's thread, before run() is entered.
    // The template a settled result's filter-only predicate columns are filled
    // from: an unowned all-NULL INT64 constant. Its type is never observed — the
    // Select after this Source drops those columns — it only has to be a valid
    // DrakenVector.
    static const CxxColumn& settled_placeholder() {
        static const int64_t zero = 0;
        static const CxxColumn tpl = [] {
            CxxColumn c;
            c.view.data = const_cast<int64_t*>(&zero);
            c.view.selection = draken_zero_sel(1);
            c.view.data_length = 1;
            c.view.length = 1;
            c.view.validity = const_cast<uint8_t*>(draken_zero_validity(1));
            c.view.type = DRAKEN_INT64;
            c.view.flags = 0;
            return c;
        }();
        return tpl;
    }

    void set_prefilter(ExprProgram prog, ExprFilterFn fn, std::vector<uint8_t> is_pred) {
        prefilter_prog_ = std::move(prog);
        prefilter_fn_ = fn;
        prefilter_is_pred_ = std::move(is_pred);
        prefilter_ = true;
    }

    // Plan-time only, on the compiler's thread, before run() is entered.
    void set_topn_boundary(TopNBoundary* boundary, std::string physical_column,
                           bool nulls_first) {
        topn_boundary_ = boundary;
        topn_column_ = std::move(physical_column);
        topn_nulls_first_ = nulls_first;
    }

    // Whether submittable unit `u` is excluded by boundary value `b`. A unit this
    // cannot resolve is kept — submit_block fails loud on it, which is the right
    // place for that error.
    bool topn_unit_excluded(const NativeParquetScanGlobal& g, int u, int64_t b) const {
        const size_t idx = static_cast<size_t>(g.item_index(u));
        auto fit = footer_map->find((*work_items)[idx].first);
        if (fit == footer_map->end()) return false;
        const size_t rg_idx = static_cast<size_t>((*work_items)[idx].second);
        if (rg_idx >= fit->second->row_groups.size()) return false;
        return topn_excludes_row_group(fit->second->row_groups[rg_idx], topn_column_,
                                       topn_boundary_->ascending, topn_nulls_first_, b);
    }

    NativeParquetScanSource(rugo::ParquetIOPipeline* pipeline_,
                            const ParquetFooterMap* footer_map_,
                            const std::vector<std::pair<std::string, int>>* work_items_,
                            const std::vector<std::string>* column_names_,
                            int in_flight_limit_,
                            MemoryPool* pool_ = nullptr,
                            const std::vector<uint8_t>* decimal_columns_ = nullptr,
                            const std::vector<uint8_t>* varchar_columns_ = nullptr,
                            const std::vector<int>* string_types_ = nullptr,
                            const std::vector<int>* logical_coerce_ = nullptr,
                            const std::vector<uint8_t>* hash_key_columns_ = nullptr,
                            const std::vector<uint8_t>* array_columns_ = nullptr,
                            const std::vector<int>* widen_types_ = nullptr,
                            int64_t row_limit_ = -1,
                            const std::vector<std::vector<rugo::DeclaredNode>>* declared_shapes_ = nullptr)
        : pipeline(pipeline_), footer_map(footer_map_), work_items(work_items_),
          column_names(column_names_), in_flight_limit(in_flight_limit_),
          row_limit(row_limit_) {
        pool = pool_;
        decimal_columns = decimal_columns_;
        varchar_columns = varchar_columns_;
        string_types = string_types_;
        logical_coerce = logical_coerce_;
        hash_key_columns = hash_key_columns_;
        array_columns = array_columns_;
        widen_types = widen_types_;
        declared_shapes = declared_shapes_;
    }

    // R2: how many row groups, taken in work-item order, are enough to satisfy
    // `row_limit`? The footer already carries every row group's exact row count
    // (RowGroupStats::num_rows), so this is an EXACT plan-time bound, not a
    // guess — no need to decode a row group to discover it was unnecessary.
    // Returns work_items->size() when unlimited or when the whole scan is needed.
    //
    // Without this, `LIMIT 5` still submits the full prefetch window
    // (`in_flight_limit`, == workers+2) plus one row group per worker that races
    // in before the first morsel is emitted — measured 31 row groups for a
    // LIMIT 5 over tpch_1.lineitem. Capping the frontier here reads exactly the
    // one row group that can actually contribute.
    // Runs AFTER the runtime bound has pruned, over the surviving units, because
    // the two interact: a row group the bound removed cannot contribute rows to
    // the LIMIT, so counting it here would cap the frontier too early and the
    // scan would return fewer rows than the LIMIT asked for.
    int limit_submit_cap(const NativeParquetScanGlobal& g) const {
        const int n_items = g.item_count(work_items->size());
        if (row_limit < 0 || footer_map == nullptr) return n_items;
        int64_t cumulative = 0;
        for (int i = 0; i < n_items; ++i) {
            const int w = g.item_index(i);
            auto fit = footer_map->find((*work_items)[w].first);
            // A path we cannot resolve here is not a place to guess — fall back to
            // the unbounded frontier and let submit_one fail loud on it.
            if (fit == footer_map->end()) return n_items;
            const size_t rg_idx = static_cast<size_t>((*work_items)[w].second);
            if (rg_idx >= fit->second->row_groups.size()) return n_items;
            // A row admission (merge-on-read deletes) shrinks what a row group can
            // contribute to its admitted rows; counting the footer's full row count
            // would cap the frontier too early and return fewer rows than the LIMIT.
            const std::vector<uint8_t>* am =
                admission_ != nullptr ? admission_->mask((*work_items)[w].first,
                                                         (*work_items)[w].second)
                                      : nullptr;
            cumulative += am != nullptr
                              ? static_cast<int64_t>(std::count(am->begin(), am->end(), uint8_t{1}))
                              : fit->second->row_groups[rg_idx].num_rows;
            if (cumulative >= row_limit) return i + 1;
        }
        return n_items;
    }

    std::unique_ptr<GlobalSourceState> make_global() override {
        auto g = std::make_unique<NativeParquetScanGlobal>();
        // Both computed once, before any worker runs (make_global is called on
        // the driver thread ahead of the fan-out), so get_morsel never re-walks
        // the work list under its lock.
        //
        // ORDER MATTERS: prune first, cap second — see limit_submit_cap.
        //
        // This is also the point the whole runtime-bound feature rests on: the
        // driver reaches make_global for the PROBE pipeline only after the build
        // pipeline has completed and Engine::run() has published the bound, so
        // every bound this reads is either filled or honestly invalid.
        apply_runtime_bounds(*g);
        arm_key_filters();
        apply_row_admission(*g);
        g->submit_cap = limit_submit_cap(*g);
        if (pipeline != nullptr) pipeline->set_scan_row_groups(g->submit_cap);
        assign_fetch_blocks(*g);
        // Each scanned file's whole PageIndex region, so the pipeline reads it once.
        if (footer_map != nullptr && pipeline != nullptr) {
            std::unordered_set<std::string> seen;
            for (const auto& wi : *work_items)
                if (seen.insert(wi.first).second) {
                    auto fit = footer_map->find(wi.first);
                    if (fit != footer_map->end()) pipeline->set_page_index_extent(wi.first, *fit->second);
                }
        }
        // The Top-N boundary is NOT applied here: it does not exist yet — the sink
        // this scan feeds produces it while the scan runs. It is tested per unit in
        // get_morsel's submit loop, over whatever the runtime bound kept.
        const bool bloom_armed = bloom_probes_ != nullptr && !bloom_probes_->empty() &&
                                 pipeline != nullptr;
        if (topn_boundary_ != nullptr || bloom_armed)
            g->unit_skip.assign(static_cast<size_t>(g->item_count(work_items->size())), 0u);
        // Remote bloom membership: issued NOW, on a pipeline worker, so its round
        // trip runs alongside the first fetch blocks rather than ahead of them.
        if (bloom_armed) {
            g->bloom_drop.assign(static_cast<size_t>(g->item_count(work_items->size())), 0u);
            g->bloom = start_bloom_round(*pipeline, *bloom_probes_, *work_items);
            if (bloom_pruned_slot_ != nullptr) *bloom_pruned_slot_ = 0;
        }
        return g;
    }

    // Fetch-block ids for every work item, per file, from the footer's chunk
    // offsets over THIS scan's projection. A file whose footer is missing here
    // gets one block per row group (submit_one fails loud on it anyway).
    void assign_fetch_blocks(NativeParquetScanGlobal& g) const {
        const size_t n = work_items->size();
        g.block_id.assign(n, 0);
        if (footer_map == nullptr) {
            for (size_t i = 0; i < n; ++i) g.block_id[i] = static_cast<int32_t>(i);
            return;
        }
        std::unordered_map<std::string, std::vector<int32_t>> per_file;
        for (size_t i = 0; i < n; ++i) {
            const std::string& path = (*work_items)[i].first;
            auto pit = per_file.find(path);
            if (pit == per_file.end()) {
                auto fit = footer_map->find(path);
                std::vector<int32_t> ids;
                if (fit != footer_map->end()) {
                    // Blocks are inferred over the columns the file HOLDS — a column it
                    // lacks has no chunk to be adjacent, and would split every block.
                    const std::vector<uint8_t>* absent = absent_for(path);
                    if (absent == nullptr) {
                        ids = rugo::ParquetIOPipeline::infer_fetch_blocks(*fit->second, *column_names);
                    } else {
                        std::vector<std::string> present;
                        for (size_t c = 0; c < column_names->size(); ++c)
                            if ((*absent)[c] == 0) present.push_back((*column_names)[c]);
                        ids = rugo::ParquetIOPipeline::infer_fetch_blocks(*fit->second, present);
                    }
                }
                pit = per_file.emplace(path, std::move(ids)).first;
            }
            const size_t rg = static_cast<size_t>((*work_items)[i].second);
            g.block_id[i] = rg < pit->second.size() ? pit->second[rg]
                                                    : static_cast<int32_t>(-1 - static_cast<int32_t>(i));
        }
    }

    // The arena estimate for submittable unit u: twice its projected
    // uncompressed bytes — per row group, the quantity pool_reader.pyx sizes the
    // arena from (`est_rg` = 2 × the largest). 0 when the footer cannot say.
    int64_t unit_cost(const NativeParquetScanGlobal& g, int u) const {
        if (footer_map == nullptr) return 0;
        const auto& wi = (*work_items)[static_cast<size_t>(g.item_index(u))];
        auto fit = footer_map->find(wi.first);
        if (fit == footer_map->end() || !fit->second) return 0;
        const auto& rgs = fit->second->row_groups;
        if (wi.second < 0 || static_cast<size_t>(wi.second) >= rgs.size()) return 0;
        int64_t n = 0;
        for (const auto& cs : rgs[static_cast<size_t>(wi.second)].columns) {
            if (cs.total_uncompressed_size <= 0) continue;
            for (const std::string& name : *column_names)
                if (cs.name == name) { n += cs.total_uncompressed_size; break; }
        }
        return 2 * n;
    }

    // Do submittable units a and b (a < b, consecutive) belong to one fetch block?
    bool same_block(const NativeParquetScanGlobal& g, int a, int b) const {
        const int ia = g.item_index(a), ib = g.item_index(b);
        return (*work_items)[static_cast<size_t>(ia)].first ==
                   (*work_items)[static_cast<size_t>(ib)].first &&
               g.block_id[static_cast<size_t>(ia)] == g.block_id[static_cast<size_t>(ib)];
    }

    // Drop work items whose row-group statistics prove the bound cannot match.
    //
    // Every step fails OPEN — an unresolvable path, a missing statistic, a type
    // outside stat_bytes_to_ordinal's set, or an unfilled bound all keep the row
    // group. `valid == 0` means PRUNES NOTHING (runtime_bound.hpp), never
    // "prunes everything", and the same posture applies to every other reason we
    // cannot decide. A bound we cannot evaluate costs a read; a bound we
    // evaluate wrongly costs an answer.
    void apply_runtime_bounds(NativeParquetScanGlobal& g) const {
        if (runtime_.empty() || footer_map == nullptr) return;
        // Resolve the usable bounds once, outside the row-group loop.
        std::vector<const std::string*> cols;
        std::vector<const RuntimeKeyBound*> bounds;
        for (size_t b = 0; b < runtime_.size(); ++b) {
            const RuntimeKeyBound* bound = runtime_.bounds[b];
            if (bound == nullptr || bound->valid == 0) continue;
            cols.push_back(&runtime_.columns[b]);
            bounds.push_back(bound);
        }
        if (cols.empty()) return;   // armed but nothing filled — pre-feature path

        const int n = static_cast<int>(work_items->size());
        std::vector<int> kept;
        kept.reserve(static_cast<size_t>(n));
        for (int i = 0; i < n; ++i) {
            auto fit = footer_map->find((*work_items)[i].first);
            if (fit == footer_map->end()) { kept.push_back(i); continue; }
            const size_t rg_idx = static_cast<size_t>((*work_items)[i].second);
            if (rg_idx >= fit->second->row_groups.size()) { kept.push_back(i); continue; }
            const RowGroupStats& rg = fit->second->row_groups[rg_idx];
            bool excluded = false;
            for (size_t b = 0; b < cols.size() && !excluded; ++b) {
                for (const ColumnStats& cs : rg.columns) {
                    if (cs.name != *cols[b]) continue;
                    if (!cs.has_min || !cs.has_max) break;   // no zone map -> keep
                    int64_t lo_ord = 0, hi_ord = 0;
                    if (!stat_bytes_to_ordinal(cs.physical_type, cs.logical_type,
                                               cs.min, &lo_ord)) break;
                    if (!stat_bytes_to_ordinal(cs.physical_type, cs.logical_type,
                                               cs.max, &hi_ord)) break;
                    // Disjoint ranges -> no row in this group can join. Note the
                    // row group's own [min,max] may be inverted only if the
                    // footer is corrupt; a corrupt footer that inverts the test
                    // keeps the group, which is the safe direction.
                    if (hi_ord < bounds[b]->lo || lo_ord > bounds[b]->hi) {
                        excluded = true;
                    }
                    break;
                }
            }
            if (!excluded) kept.push_back(i);
        }
        if (row_groups_pruned_runtime_ != nullptr)
            *row_groups_pruned_runtime_ = static_cast<int64_t>(n) -
                                          static_cast<int64_t>(kept.size());
        g.kept = std::move(kept);
        g.pruned_applied = true;
    }
    std::unique_ptr<LocalSourceState> make_local(GlobalSourceState&) override {
        return std::make_unique<LocalSourceState>();
    }

    // Submit the submittable units [first, last) — one fetch block of one file —
    // as ONE pipeline submission. Mirrors CppIOPipeline.submit_work_native
    // (pool_reader.pyx) over plain C++ containers — same parallel-arrays contract
    // (col_names_vec/col_stats_vec built strictly in lockstep so a column absent
    // from this row group's stats is simply skipped, not padded), per member.
    void submit_block(const NativeParquetScanGlobal& g, int first, int last, ErrCtx& err) {
        const size_t idx0 = static_cast<size_t>(g.item_index(first));
        const std::string& path = (*work_items)[idx0].first;
        auto fit = footer_map->find(path);
        if (fit == footer_map->end()) {
            err.code = 1;
            err.msg = "NativeParquetScanSource: work item path missing from footer_map";
            return;
        }
        std::vector<int> rg_idxs;
        rg_idxs.reserve(static_cast<size_t>(last - first));
        for (int u = first; u < last; ++u) {
            // Excluded (Top-N boundary or bloom) when this unit was walked: never
            // submitted, so it produces no result (see NativeParquetScanGlobal::
            // unit_skip for why the counters already exclude it).
            if (!g.unit_skip.empty() && g.unit_skip[static_cast<size_t>(u)] != 0u) continue;
            const size_t idx = static_cast<size_t>(g.item_index(u));
            rg_idxs.push_back((*work_items)[idx].second);
        }
        if (rg_idxs.empty()) return;   // every member skipped when walked
        // Row admission: one mask per member, parallel to rg_idxs (empty = every row).
        std::vector<std::vector<uint8_t>> masks;
        if (admission_ != nullptr) {
            masks.reserve(rg_idxs.size());
            for (int rg : rg_idxs) {
                const std::vector<uint8_t>* m = admission_->mask(path, rg);
                masks.push_back(m == nullptr ? std::vector<uint8_t>{} : *m);
            }
        }
        // Schema evolution: the file is read for the projected columns it HOLDS; the
        // ones it lacks are filled with NULL when the result is built (get_morsel).
        const std::vector<uint8_t>* absent = absent_for(path);
        std::vector<std::string> present;
        std::vector<uint32_t> present_to_projected;
        if (absent != nullptr) {
            for (size_t i = 0; i < column_names->size(); ++i) {
                if ((*absent)[i] != 0) continue;
                present.push_back((*column_names)[i]);
                present_to_projected.push_back(static_cast<uint32_t>(i));
            }
            if (present.empty()) {
                // Nothing to read: each row group's result is built whole, with no IO,
                // and queued like a decoded one so the result count stays one per row
                // group. get_morsel sizes its fill from the footer and the admission.
                for (int rg : rg_idxs) {
                    rugo::MorselRef r;
                    r.path = path;
                    r.rg_idx = rg;
                    r.success = true;
                    pipeline->post_result(std::move(r));
                }
                return;
            }
        }
        const std::vector<std::string>& read_names = absent != nullptr ? present : *column_names;
        // A projected STRUCT/MAP is expanded to its leaf chunks here (and folded back
        // by the pipeline's worker). A column the footer gate did not record as absent
        // and the row group lacks fails loud here.
        std::vector<std::string> names;
        std::vector<std::vector<ColumnStats>> stats;
        std::shared_ptr<const rugo::NestedSpec> nested;
        std::string rerr;
        // The declared shapes, parallel to the columns actually read.
        std::vector<std::vector<rugo::DeclaredNode>> present_declared;
        const std::vector<std::vector<rugo::DeclaredNode>>* read_declared = declared_shapes;
        if (absent != nullptr && declared_shapes != nullptr) {
            for (uint32_t pi : present_to_projected) present_declared.push_back((*declared_shapes)[pi]);
            read_declared = &present_declared;
        }
        // A proven VARIANT path is read as its leaf (alias_leaves), under the same switch as the
        // leaf pass-through it replaces (FEATURE_DISABLE_VARIANT_LEAF_PASSTHROUGH).
        if (!rugo::resolve_projection(*fit->second, rg_idxs, read_names, names, stats,
                                      nested, rerr, read_declared,
                                      pipeline->variant_leaf_passthrough())) {
            // ErrCtx::msg is a bare const char*: stash the text in a thread_local that
            // outlives this call (see the decode-error path in get_morsel).
            static thread_local std::string resolve_err_buf;
            resolve_err_buf = "NativeParquetScanSource: " + rerr;
            err.code = 1;
            err.msg = resolve_err_buf.c_str();
            return;
        }
        if (absent != nullptr) {
            // The pipeline's per-column flags (hash seed, length-only) are parallel to
            // the PROJECTION, and it addresses them through NestedSpec::orig. Re-point
            // each read column at its projected position, past the ones left out.
            auto spec = std::make_shared<rugo::NestedSpec>();
            if (nested) {
                spec->groups = nested->groups;
                spec->slot = nested->slot;
                for (uint32_t o : nested->orig) spec->orig.push_back(present_to_projected[o]);
            } else {
                spec->orig = present_to_projected;   // names == present, one leaf each
            }
            nested = std::move(spec);
        }
        // Footer row counts, parallel to rg_idxs: the pipeline's rows_decoded tally.
        std::vector<int64_t> rg_rows;
        rg_rows.reserve(rg_idxs.size());
        for (int rg : rg_idxs) rg_rows.push_back(fit->second->row_groups[static_cast<size_t>(rg)].num_rows);
        pipeline->submit_block(path, rg_idxs, names, stats, masks, nested, rg_rows);
    }

    // Zero-projection scan — no column is read and no predicate is pushed (a
    // COUNT(*)-shaped read whose count the optimizer could not answer from
    // statistics). Each row group's answer is its row count, which the footer
    // already carries exactly: one zero-column morsel per row group, the count
    // riding on `zero_col_rows`. No IO beyond the footers, no decode. Honours the
    // runtime bound and a row admission (merge-on-read deletes: a masked row group
    // counts its admitted rows) via item_index/kept, and a scan-pushed LIMIT,
    // exactly like the decoding path.
    SourceResult count_only_morsel(NativeParquetScanGlobal& g, MorselPtr& out, ErrCtx& err) {
        if (prefilter_ || topn_boundary_ != nullptr) {
            err.code = 1;
            err.msg = "NativeParquetScanSource: a zero-column scan cannot carry a "
                      "prefilter or top-N boundary";
            return SourceResult::FINISHED;
        }
        if (footer_map == nullptr) {
            err.code = 1;
            err.msg = "NativeParquetScanSource: a zero-column scan needs the scan's footers";
            return SourceResult::FINISHED;
        }
        std::lock_guard<std::mutex> lock(g.mtx);
        while (g.next_to_submit < g.submit_cap) {
            if (row_limit >= 0 && g.rows_emitted >= row_limit) break;
            const auto& item = (*work_items)[static_cast<size_t>(g.item_index(g.next_to_submit))];
            g.next_to_submit += 1;
            auto fit = footer_map->find(item.first);
            if (fit == footer_map->end()) {
                err.code = 1;
                err.msg = "NativeParquetScanSource: work item path missing from footer_map";
                return SourceResult::FINISHED;
            }
            const size_t rg_idx = static_cast<size_t>(item.second);
            if (rg_idx >= fit->second->row_groups.size()) {
                err.code = 1;
                err.msg = "NativeParquetScanSource: work item row group missing from its footer";
                return SourceResult::FINISHED;
            }
            int64_t nrows = fit->second->row_groups[rg_idx].num_rows;
            if (admission_ != nullptr) {
                const std::vector<uint8_t>* am = admission_->mask(item.first, item.second);
                if (am != nullptr)
                    nrows = static_cast<int64_t>(std::count(am->begin(), am->end(), uint8_t{1}));
            }
            if (row_limit >= 0 && nrows > row_limit - g.rows_emitted)
                nrows = row_limit - g.rows_emitted;
            if (nrows <= 0) continue;
            if (nrows > static_cast<int64_t>(UINT32_MAX)) {
                err.code = 1;
                err.msg = "NativeParquetScanSource: row group exceeds the 2^32-1 row morsel limit";
                return SourceResult::FINISHED;
            }
            g.rows_emitted += nrows;
            auto m = std::make_shared<CxxMorsel>();
            m->zero_col_rows = static_cast<uint32_t>(nrows);
            if (!identity_kinds_.empty()) {
                // Only row identity is read: numbered from the footer and the admission.
                const std::vector<uint8_t>* am =
                    admission_ != nullptr ? admission_->mask(item.first, item.second) : nullptr;
                if (!append_row_identity(*m, item.first, item.second,
                                         am != nullptr ? am->data() : nullptr,
                                         am != nullptr ? am->size() : 0, nrows, err))
                    return SourceResult::FINISHED;
            }
            out = std::move(m);
            return SourceResult::HAVE_MORE;
        }
        return SourceResult::FINISHED;
    }

    SourceResult get_morsel(GlobalSourceState& gs, LocalSourceState&, MorselPtr& out,
                            ErrCtx& err) override {
        auto& g = static_cast<NativeParquetScanGlobal&>(gs);
        if (!g.admission_error.empty()) {
            static thread_local std::string admission_err_buf;
            admission_err_buf = "NativeParquetScanSource: " + g.admission_error;
            err.code = 1;
            err.msg = admission_err_buf.c_str();
            return SourceResult::FINISHED;
        }
        if (column_names->empty()) return count_only_morsel(g, out, err);
        while (true) {
            int submit_start, submit_end;
            {
                std::lock_guard<std::mutex> lock(g.mtx);
                submit_start = g.next_to_submit;
                submit_end = submit_start;
                // R2: the frontier is the footer-derived cap (== work_items->size()
                // with no LIMIT), so row groups that provably cannot contribute to
                // the LIMIT are never submitted at all.
                int n_items = g.submit_cap;
                // R2: once a scan-pushed LIMIT is satisfied, stop submitting NEW
                // row-group work. Without this the prefetch window keeps running
                // ahead (`in_flight_limit` == workers+2 row groups) and decodes
                // data no one will ever read — on a large file that is the whole
                // scan, which is precisely what pushing the LIMIT down is for.
                // Already-submitted work is still drained below: we must not
                // abandon the pipeline with results outstanding, so the bounded
                // in-flight window is the (intended, small) overshoot.
                const bool limit_met = (row_limit >= 0 && g.rows_emitted >= row_limit);
                // The window advances a whole FETCH BLOCK at a time — the kept row
                // groups of one block are one pipeline submission, so a column's
                // chunks over the block coalesce into one range GET. A block that
                // straddles the window overshoots it by at most (block - 1) row
                // groups; the frontier (n_items) is never crossed, so a LIMIT-capped
                // or pruned block is submitted partially, still as one fetch.
                //
                // Top-N runtime boundary: every unit walked here is tested against
                // the boundary as it stands NOW (read once per walk — a value that
                // tightens meanwhile only means this walk skips a little less), and
                // an excluded unit is flagged and counted instead of submitted. The
                // window counts only what was actually submitted, so skipping never
                // consumes in-flight capacity.
                const bool topn_armed = topn_boundary_ != nullptr;
                const int64_t topn_b = topn_armed ? topn_boundary_->load() : 0;
                int64_t topn_skipped_now = 0;
                // Remote bloom membership: apply the round if it has landed. Its
                // flags become skips as the walk below reaches each unit.
                poll_bloom_round(g);
                if (!g.bloom_error.empty()) {
                    static thread_local std::string bloom_err_buf;
                    bloom_err_buf = "NativeParquetScanSource: " + g.bloom_error;
                    err.code = kErrCodeReadError;
                    err.msg = bloom_err_buf.c_str();
                    return SourceResult::FINISHED;
                }
                const bool bloom_landed = !g.bloom_drop.empty() && g.bloom && g.bloom->applied;
                int64_t bloom_skipped_now = 0;
                // Admission: the row-group window (today's) OR the byte window
                // (window_bytes > 0) — see `window_bytes`. A block's byte cost is
                // its units' estimates before skipping (conservative); only the
                // units actually submitted are charged.
                while (!limit_met && submit_end < n_items) {
                    int e = submit_end + 1;
                    while (e < n_items && same_block(g, e - 1, e)) ++e;
                    const bool rg_room =
                        (submit_end - g.units_skipped - g.results_received) < in_flight_limit;
                    // Not while a walk-time skip can still act: a pending bloom round
                    // or an armed Top-N boundary only skips units the walk has NOT
                    // yet admitted, so admitting hundreds ahead would read row groups
                    // those would have skipped. Such scans keep the row-group window.
                    bool byte_room = false;
                    const bool walk_skips_pending =
                        topn_armed || (g.bloom && !g.bloom->applied);
                    if (!rg_room && window_bytes > 0 && !walk_skips_pending) {
                        int64_t block_cost = 0;
                        for (int u = submit_end; u < e; ++u) block_cost += unit_cost(g, u);
                        byte_room = (g.bytes_admitted - g.bytes_released) + block_cost <= window_bytes;
                    }
                    if (!rg_room && !byte_room) break;
                    for (int u = submit_end; u < e; ++u) {
                        const size_t su = static_cast<size_t>(u);
                        if (bloom_landed && g.bloom_drop[su] != 0u) {
                            g.unit_skip[su] = 1u;
                            g.units_skipped += 1;
                            bloom_skipped_now += 1;
                            continue;
                        }
                        if (topn_armed && topn_unit_excluded(g, u, topn_b)) {
                            g.unit_skip[su] = 1u;
                            g.units_skipped += 1;
                            topn_skipped_now += 1;
                            continue;
                        }
                        if (window_bytes > 0) {
                            const int64_t c = unit_cost(g, u);
                            g.unit_cost_seq.push_back(c);
                            g.bytes_admitted += c;
                        }
                    }
                    if (window_bytes > 0)
                        g.bytes_in_flight_peak = std::max(g.bytes_in_flight_peak,
                                                          g.bytes_admitted - g.bytes_released);
                    submit_end = e;
                }
                if (bloom_skipped_now != 0) {
                    g.bloom_skipped += bloom_skipped_now;
                    if (bloom_pruned_slot_ != nullptr) *bloom_pruned_slot_ = g.bloom_skipped;
                }
                g.next_to_submit = submit_end;
                if (topn_skipped_now != 0)
                    topn_boundary_->row_groups_skipped.fetch_add(topn_skipped_now,
                                                                 std::memory_order_relaxed);
                // Done when every row group we actually submitted has been
                // accounted for. With no limit `next_to_submit` reaches `n_items`,
                // so this is identical to the pre-R2 `results_received >= n_items`;
                // with a limit it also terminates on the frozen submit frontier.
                // Units the Top-N boundary skipped were never submitted and are
                // excluded (units_skipped is 0 when neither is armed).
                if (g.results_received >= g.next_to_submit - g.units_skipped) {
                    return SourceResult::FINISHED;
                }
                if (window_bytes > 0 &&
                    static_cast<size_t>(g.results_received) < g.unit_cost_seq.size())
                    g.bytes_released += g.unit_cost_seq[static_cast<size_t>(g.results_received)];
                g.results_received += 1;
            }

            // Units count submittable row groups; the runtime bound may have
            // removed work items between them, so submit_block resolves each to
            // its real index. Consecutive units of one block go as one submission.
            int b = submit_start;
            while (b < submit_end) {
                int e = b + 1;
                while (e < submit_end && same_block(g, e - 1, e)) ++e;
                submit_block(g, b, e, err);
                if (err.code != 0) return SourceResult::FINISHED;
                b = e;
            }

            rugo::MorselRef result;
            // Splits TC_SOURCE_PULL (the whole get_morsel() call, timed by
            // executor.hpp around this Source) into "waiting on the pipeline"
            // vs. everything after — output-column materialization below.
            // Without this, a stall showing up as TC_SOURCE_PULL taking far
            // longer than every row group's own download+decode spans is
            // ambiguous: this pins it to one side or the other.
            const auto _tr_idx = BS::this_thread::get_index();
            const uint16_t _tr_worker =
                _tr_idx.has_value() ? static_cast<uint16_t>(*_tr_idx) : 0xFFFFu;
            TraceHandle _tr_wait = trace_begin(TC_IO_WAIT, pipeline->trace_node_id(), 0,
                                                0xFFFFFFFFu, _tr_worker);
            bool got = pipeline->wait_and_get_result(result);
            trace_end(_tr_wait, 0, 0);
            if (!got) {
                err.code = 1;
                err.msg = "NativeParquetScanSource: pipeline drained with result(s) missing";
                return SourceResult::FINISHED;
            }
            if (!result.success) {
                err.code = result.read_failed ? kErrCodeReadError : 1;
                if (result.error.empty()) {
                    err.msg = "NativeParquetScanSource: parquet pipeline decode error";
                } else {
                    // Surface the pipeline's specific reason (e.g. a decompression
                    // error) verbatim. ErrCtx::msg is a bare const char* that must
                    // outlive this call and `result` is local, so stash it in a
                    // thread_local (not a member: pull() runs on every dop worker
                    // concurrently — a member would race).
                    static thread_local std::string decode_err_buf;
                    decode_err_buf = "NativeParquetScanSource: " + result.error;
                    err.msg = decode_err_buf.c_str();
                }
                return SourceResult::FINISHED;
            }
            if (result.empty_filtered) continue;  // Phase 2 dict-skip; no rows — pull again

            const size_t ncols = column_names->size();
            // Schema evolution: the columns this file lacks were never read. Re-slot
            // the result to the projection — an empty placeholder where each one goes —
            // so `i` addresses the same column in the result and in every per-column
            // flag array; the placeholders are filled with NULL below, never built.
            const std::vector<uint8_t>* absent = absent_for(result.path);
            size_t n_present = ncols;
            if (absent != nullptr)
                n_present -= static_cast<size_t>(std::count(absent->begin(), absent->end(), uint8_t{1}));
            if (result.columns.size() != n_present) {
                err.code = 1;
                err.msg = "NativeParquetScanSource: decoded column count does not "
                          "match the columns the file holds";
                return SourceResult::FINISHED;
            }
            if (absent != nullptr) {
                std::vector<rugo::ColumnOut> slotted(ncols);
                size_t r = 0;
                for (size_t i = 0; i < ncols; ++i)
                    if ((*absent)[i] == 0) slotted[i] = result.columns[r++];
                result.columns = std::move(slotted);
            }
            auto is_absent = [&](size_t i) { return absent != nullptr && (*absent)[i] != 0; };
            // The rows a result kept, for row identity: the pipeline's record, or — for
            // a file holding no projected column, which the pipeline never read — the
            // row admission's mask (nullptr = every row of the row group).
            const uint8_t* kept_ptr = result.kept_rows.empty() ? nullptr : result.kept_rows.data();
            size_t kept_len = result.kept_rows.size();
            // Rows in a result with no column read: the row group's, less what the row
            // admission (merge-on-read deletes) excludes.
            int64_t unread_rows = -1;
            if (n_present == 0) {
                auto fit = footer_map->find(result.path);
                if (fit == footer_map->end() || result.rg_idx < 0 ||
                    static_cast<size_t>(result.rg_idx) >= fit->second->row_groups.size()) {
                    err.code = 1;
                    err.msg = "NativeParquetScanSource: an unread row group is missing from its footer";
                    return SourceResult::FINISHED;
                }
                unread_rows = fit->second->row_groups[static_cast<size_t>(result.rg_idx)].num_rows;
                const std::vector<uint8_t>* am =
                    admission_ != nullptr ? admission_->mask(result.path, result.rg_idx) : nullptr;
                if (am != nullptr) {
                    unread_rows = static_cast<int64_t>(std::count(am->begin(), am->end(), uint8_t{1}));
                    kept_ptr = am->data();
                    kept_len = am->size();
                }
                if (unread_rows > static_cast<int64_t>(UINT32_MAX)) {
                    err.code = 1;
                    err.msg = "NativeParquetScanSource: row group exceeds the 2^32-1 row morsel limit";
                    return SourceResult::FINISHED;
                }
                if (unread_rows == 0) continue;
            }

            auto m = std::make_shared<CxxMorsel>();
            m->names = *column_names;
            m->columns.reserve(ncols);
            auto build_err = [&]() {
                if (err.code == 0) {
                    err.code = 1;
                    err.msg = "NativeParquetScanSource: unsupported column encoding "
                              "(not a fixed-width numeric direct/dict column, and not "
                              "a decimal column recognized via decimal_columns)";
                }
            };
            if (result.settled) {
                // Range settlement (ParquetIOPipeline::set_range_settle): the worker
                // applied the whole predicate; every non-predicate column holds the
                // survivors and the predicate columns were never emitted. Those are
                // filter-only by the planner's proof (compiler._arm_scan_prefilter),
                // so the Select after this Source drops them: they ride as all-NULL
                // constant placeholders only to keep the read-set layout.
                if (!prefilter_ || prefilter_is_pred_.size() != ncols ||
                    result.settled_rows <= 0 ||
                    result.settled_rows > static_cast<int64_t>(UINT32_MAX)) {
                    err.code = 1;
                    err.msg = "NativeParquetScanSource: a settled result without an armed "
                              "prefilter, or with an impossible row count";
                    return SourceResult::FINISHED;
                }
                const uint32_t n = static_cast<uint32_t>(result.settled_rows);
                for (size_t i = 0; i < ncols; ++i) {
                    if (prefilter_is_pred_[i]) {
                        m->columns.push_back(null_constant_column(settled_placeholder(), n));
                        continue;
                    }
                    if (is_absent(i)) {
                        CxxColumn fill = absent_fill(i, n, err);
                        if (err.code != 0) return SourceResult::FINISHED;
                        m->columns.push_back(std::move(fill));
                        continue;
                    }
                    CxxColumn col;
                    if (!build_column(result, i, col, err)) { build_err(); return SourceResult::FINISHED; }
                    if (col.view.length != n) {
                        err.code = 1;
                        err.msg = "NativeParquetScanSource: a settled column's length does not "
                                  "match the settled row count";
                        return SourceResult::FINISHED;
                    }
                    m->columns.push_back(std::move(col));
                }
                if (!identity_kinds_.empty() &&
                    !append_row_identity(*m, result.path, result.rg_idx, kept_ptr, kept_len, -1, err))
                    return SourceResult::FINISHED;
            } else if (prefilter_ && !result.survivor_mask.empty()) {
                // The worker ran the predicate: the predicate columns are full
                // length, every other column already holds the survivors only.
                if (prefilter_is_pred_.size() != ncols) {
                    err.code = 1;
                    err.msg = "NativeParquetScanSource: prefilter column flags do not "
                              "match the read set";
                    return SourceResult::FINISHED;
                }
                auto pm = std::make_shared<CxxMorsel>();
                std::vector<int> p_pos(ncols, -1);
                for (size_t i = 0; i < ncols; ++i) {
                    if (!prefilter_is_pred_[i]) continue;
                    if (is_absent(i)) {
                        // The worker evaluates only over columns it decoded, so a
                        // survivor mask over a column the file lacks cannot exist.
                        err.code = 1;
                        err.msg = "NativeParquetScanSource: a survivor mask over a "
                                  "predicate column the file does not hold";
                        return SourceResult::FINISHED;
                    }
                    CxxColumn col;
                    if (!build_column(result, i, col, err)) { build_err(); return SourceResult::FINISHED; }
                    p_pos[i] = static_cast<int>(pm->columns.size());
                    pm->columns.push_back(std::move(col));
                }
                if (pm->columns.empty()) {
                    err.code = 1;
                    err.msg = "NativeParquetScanSource: prefilter has no predicate column "
                              "in the read set";
                    return SourceResult::FINISHED;
                }
                const uint32_t np = pm->columns[0].view.length;
                DrakenVector mv = draken_vector_from_dense(result.survivor_mask.data(), np,
                                                           DRAKEN_BOOL, nullptr);
                CxxMorsel* masked = cxx_mask_c(pm.get(), &mv);
                if (masked == nullptr) {
                    err.code = 1;
                    err.msg = "NativeParquetScanSource: prefilter gather failed";
                    return SourceResult::FINISHED;
                }
                std::unique_ptr<CxxMorsel, void (*)(CxxMorsel*)> masked_owner(masked,
                                                                             cxx_morsel_delete);
                const uint32_t n_survivors = static_cast<uint32_t>(masked->num_rows());
                for (size_t i = 0; i < ncols; ++i) {
                    if (p_pos[i] >= 0) {
                        m->columns.push_back(masked->columns[static_cast<size_t>(p_pos[i])]);
                        continue;
                    }
                    if (is_absent(i)) {
                        CxxColumn fill = absent_fill(i, n_survivors, err);
                        if (err.code != 0) return SourceResult::FINISHED;
                        m->columns.push_back(std::move(fill));
                        continue;
                    }
                    CxxColumn col;
                    if (!build_column(result, i, col, err)) { build_err(); return SourceResult::FINISHED; }
                    m->columns.push_back(std::move(col));
                }
                if (!identity_kinds_.empty() &&
                    !append_row_identity(*m, result.path, result.rg_idx, kept_ptr, kept_len, -1, err))
                    return SourceResult::FINISHED;
                if (!apply_key_mask(result, m, err)) return SourceResult::FINISHED;
                if (m->num_rows() == 0) continue;
            } else {
                m->columns.resize(ncols);
                // The fill's length: any column that was read, else the unread count.
                int64_t nrows = unread_rows;
                for (size_t i = 0; i < ncols; ++i) {
                    if (is_absent(i)) continue;
                    if (!build_column(result, i, m->columns[i], err)) { build_err(); return SourceResult::FINISHED; }
                    nrows = m->columns[i].view.length;
                }
                for (size_t i = 0; i < ncols; ++i) {
                    if (!is_absent(i)) continue;
                    m->columns[i] = absent_fill(i, static_cast<uint32_t>(nrows), err);
                    if (err.code != 0) return SourceResult::FINISHED;
                }
                // Before the Source's own prefilter, which filters them with the rest.
                if (!identity_kinds_.empty() &&
                    !append_row_identity(*m, result.path, result.rg_idx, kept_ptr, kept_len, -1, err))
                    return SourceResult::FINISHED;
                // The key mask is over the rows as assembled here, BEFORE the serial
                // prefilter below narrows them.
                if (!apply_key_mask(result, m, err)) return SourceResult::FINISHED;
                if (m->num_rows() == 0) continue;
                if (prefilter_) {
                    // The worker declined: run the program over the whole row group.
                    CxxMorsel* filtered = nullptr;
                    int err_op = 0;
                    const char* kernel_msg = nullptr;
                    const int rc = prefilter_fn_(
                        prefilter_prog_.instrs, prefilter_prog_.count, m.get(),
                        prefilter_prog_.col_idx.data(), prefilter_prog_.lit_dv.data(),
                        prefilter_prog_.const_col_idx.data(),
                        prefilter_prog_.const_scalar_dv.data(),
                        static_cast<int>(prefilter_prog_.const_col_idx.size()),
                        &filtered, &err_op, &kernel_msg);
                    if (rc != 0) {
                        set_span_error(err, "NativeParquetScanSource: prefilter evaluation failed",
                                       rc, err_op, kernel_msg);
                        return SourceResult::FINISHED;
                    }
                    std::shared_ptr<CxxMorsel> fm(filtered);
                    if (fm == nullptr || fm->num_rows() == 0) continue;
                    m = std::move(fm);
                }
            }
            // Every survivor dropped (a morsel with no rows is never emitted).
            if (prefilter_ && m->num_rows() == 0) continue;
            // R2: claim this morsel's share of the scan-pushed LIMIT. The claim and
            // the truncation must be one atomic decision across workers, otherwise
            // two workers each see "room for 5" and 10 rows escape.
            if (row_limit >= 0) {
                const int64_t nrows = static_cast<int64_t>(m->num_rows());
                int64_t take;
                {
                    std::lock_guard<std::mutex> lock(g.mtx);
                    const int64_t remaining = row_limit - g.rows_emitted;
                    if (remaining <= 0) continue;  // another worker filled the quota
                    take = (nrows < remaining) ? nrows : remaining;
                    g.rows_emitted += take;
                }
                if (take < nrows) {
                    // Keep the first `take` rows. cxx_slice_c resolves from
                    // draken_native at load time, the same dynamic-lookup path
                    // native_unnest.hpp's cxx_unnest_c uses.
                    CxxMorsel* sliced = cxx_slice_c(m.get(), 0u, static_cast<uint32_t>(take));
                    if (sliced == nullptr) {
                        err.code = 1;
                        err.msg = "NativeParquetScanSource: LIMIT slice failed";
                        return SourceResult::FINISHED;
                    }
                    auto sm = std::make_shared<CxxMorsel>(std::move(*sliced));
                    cxx_morsel_delete(sliced);
                    m = std::move(sm);
                }
            }
            out = std::move(m);
            return SourceResult::HAVE_MORE;
        }
    }
};

}  // namespace opteryx::engine
