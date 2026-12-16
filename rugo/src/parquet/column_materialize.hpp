#pragma once
// rugo/src/parquet/column_materialize.hpp — DecodedColumn -> owned Draken buffers.
//
// Pure C++ (rugo runs without Python). Each materializer scatters a decoded
// parquet column into draken_malloc'd buffers plus a validity bitmap and hands
// them back in a MaterializedColumn; turning that into a Vector handle is the
// only CPython step, done by the Python edge (parquet/_parquet_column_wrap.hpp,
// rugo_native only). One call per column; no per-row objects of any kind.
//
// Errors THROW, on the error path only: std::invalid_argument for a file that
// contradicts itself (corrupt dictionary code, RLE runs past the row count, a
// value stream shorter than the valid rows, DECIMAL precision/scale out of
// range), std::overflow_error for a value that does not fit its declared width
// or precision, std::bad_alloc when an allocation fails. Cython's `except +`
// maps these to ValueError / OverflowError / MemoryError. Nothing leaks on a throw.

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include "decode.hpp"           // DecodedColumn
#include "core/buffers.h"       // DrakenType

namespace rugo::_parquet {

// Owned column buffers ready for wrapping. Ownership passes to the Vector built
// from them (draken_vector_own_* consumes every buffer).
struct MaterializedColumn {
    DrakenType type      = DRAKEN_INT64;
    uint32_t   length    = 0;
    void*      data      = nullptr;  // values; DrakenStringSlot[length] for VARCHAR/VARBINARY
    uint8_t*   validity  = nullptr;  // nullptr = all valid
    uint8_t*   arena     = nullptr;  // VARCHAR/VARBINARY long-string bytes; nullptr when none
    size_t     arena_len = 0;
    uint8_t    precision = 0;        // DECIMAL / DECIMAL128 only
    uint8_t    scale     = 0;
    uint32_t   dimension = 0;        // VECTOR_FP16 only
};

// DECIMAL (p<=18, int64) or DECIMAL128 (p>18, int128) from a decoded DECIMAL column.
MaterializedColumn materialize_decimal(const DecodedColumn& col, int32_t num_rows);
MaterializedColumn materialize_uuid(const DecodedColumn& col, int32_t num_rows);
MaterializedColumn materialize_interval(const DecodedColumn& col, int32_t num_rows);

// Integer column at its DECLARED width and signedness (IntType annotation; an
// unannotated column takes its width from the physical type).
MaterializedColumn materialize_int(const DecodedColumn& col, int32_t num_rows, bool from_int32);

// FLOAT32 (parquet `float`) or FLOAT64 (parquet `double`), values canonicalised.
MaterializedColumn materialize_float(const DecodedColumn& col, int32_t num_rows, bool from_float32);

// Dense VARCHAR (is_text) or VARBINARY from a decoded BYTE_ARRAY column.
MaterializedColumn materialize_string(const DecodedColumn& col, int32_t num_rows, bool is_text);

// Bit-packed BOOL from a decoded BOOLEAN column.
MaterializedColumn materialize_bool(const DecodedColumn& col, int32_t num_rows);

// True when a BYTE_ARRAY column's logical-type annotation declares TEXT (VARCHAR), false
// for opaque binary. C++ twin of parquet_reader.pxi's `_logical_is_string`; keep the two
// in step (tests/rugo/test_parquet_parallel_read.py checks they agree). Inline so the
// IPC serializer (ipc_serialize.hpp, built into another extension) uses the same verdict.
inline bool logical_is_string(const std::string& lt) {
    if (lt == "varchar" || lt == "UTF8" || lt == "JSON" || lt == "BSON" || lt == "ENUM") return true;
    size_t leaf = 0;  // a list of lists names its leaf innermost: array<array<varchar>>
    while (lt.compare(leaf, 6, "array<") == 0) leaf += 6;
    return leaf > 0 && (lt.compare(leaf, 6, "string") == 0 || lt.compare(leaf, 7, "varchar") == 0);
}

// The scalar materializer the Python edge would pick for this column: the same type
// dispatch as `_morsel_from_row_group` (uuid, decimal, int64, int32, byte_array,
// boolean, float32, float64 — dictionary, constant and dense shapes all go through one
// materializer). Returns false, leaving `out` untouched, for a column that edge builds
// another way (repeated/LIST, absent, failed, or an unknown type). Throws as the
// materializers do; a caller on a worker thread catches and falls back to the edge so
// the error surfaces there with its Python type.
bool materialize_scalar(const DecodedColumn& col, int32_t num_rows, MaterializedColumn& out);

// VECTOR_FP16 from a decoded FINITE_VECTOR(n) of FLOAT16 (IsVectorFp16Leaf); the
// dimension n is read from its "vector_fp16(n)" logical type. Enforces the spec's shape: one nesting level, a REQUIRED
// element, and exactly `dimension` elements in every non-null row; a file that
// breaks it throws std::invalid_argument rather than being read some other way.
MaterializedColumn materialize_vector_fp16(const DecodedColumn& col);

// Free buffers that were materialized but never handed to wrap_parquet_column.
void release_materialized(MaterializedColumn& mc) noexcept;

// A LIST column (max_rep_level >= 1) as draken ARRAY buffers: per nesting depth
// k in 1..D an int32 offsets[length[k] + 1] and a validity bitmap (nullptr = all
// valid), plus the flat leaf at its declared width (BOOL bit-packed, strings as
// slots + arena, floats canonicalised as on every rugo float path). The level walk
// is list_levels.hpp's, shared with the IPC serializer. Throws as the scalar
// materializers do.
struct MaterializedArray {
    int32_t depth = 0;
    std::vector<int32_t*> offsets;    // [1..D]; index 0 unused
    std::vector<uint8_t*> validity;   // [1..D]
    std::vector<uint32_t> length;     // [1..D]
    MaterializedColumn leaf;
};
MaterializedArray materialize_array(const DecodedColumn& col);

// Free buffers of a MaterializedArray that were never handed to wrap_parquet_array.
void release_materialized_array(MaterializedArray& ma) noexcept;

}  // namespace rugo::_parquet
