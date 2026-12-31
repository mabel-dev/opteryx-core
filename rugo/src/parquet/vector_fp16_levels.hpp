#pragma once
// rugo/src/parquet/vector_fp16_levels.hpp — a decoded FINITE_VECTOR(n) of FLOAT16
// (IsVectorFp16Leaf) as draken VECTOR_FP16 storage: uint16 half bits, row-major,
// n per row, plus a 1-bit-per-row validity bitmap.
//
// ONE walk of the column's rep/def levels, shared by the two producers of that
// storage: column_materialize.cpp (rugo's own reader) and ipc_serialize.hpp (the
// pool hand-off the opteryx native scan reads). It enforces the spec's shape — one
// nesting level, a REQUIRED element, exactly n elements in every non-null row — and
// throws std::invalid_argument on a file that breaks it rather than reading it some
// other way. Pure C++, no Python.
//
// A LIST<FLOAT> that a table declares a vector (IsVectorFp32Leaf) is the same walk: the
// decoder has made its plain values halves. Its element may be OPTIONAL, as most writers
// declare it, but no element may be null.

#include <cstdint>
#include <cstdio>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <string>
#include <vector>

#include "decode.hpp"  // DecodedColumn
#include "half_floats.hpp"

namespace rugo::_parquet {

// The n of a "vector_fp16(n)" logical type; throws if it carries none.
inline uint32_t vector_fp16_dimension(const DecodedColumn& col) {
    unsigned dimension = 0;
    if (std::sscanf(col.logical_type.c_str(), "vector_fp16(%u)", &dimension) != 1 ||
        dimension == 0u)
        throw std::invalid_argument("parquet FINITE_VECTOR: logical type '" +
                                    col.logical_type + "' carries no dimension");
    return dimension;
}

// Rows in the column (a row begins where rep == 0), after checking the nesting.
inline uint32_t vector_fp16_rows(const DecodedColumn& col) {
    if (!col.vector_rows.empty()) return (uint32_t)col.vector_rows.size();
    if (col.max_rep_level != 1 || col.list_def_thresholds.size() != 2u ||
        (col.max_def_level != col.list_def_thresholds[1] + 1 &&
         !(col.type == "float32" && col.max_def_level == col.list_def_thresholds[1] + 2)))
        throw std::invalid_argument(
            "parquet FINITE_VECTOR: column is not the canonical 3-level list with a "
            "present element (max_rep_level " + std::to_string(col.max_rep_level) +
            ", max_def_level " + std::to_string(col.max_def_level) + ")");
    if (col.rep_levels.size() != col.def_levels.size())
        throw std::invalid_argument("parquet FINITE_VECTOR: rep/def level counts differ");
    size_t rows = 0;
    for (size_t i = 0; i < col.rep_levels.size(); ++i) rows += col.rep_levels[i] == 0;
    if (rows > std::numeric_limits<uint32_t>::max())
        throw std::invalid_argument("parquet FINITE_VECTOR: row count exceeds 2^32");
    return (uint32_t)rows;
}

// The present elements' half bits: plain (decode_column.cpp's fp16_values, raw
// little-endian), dictionary-indexed (dict_indices, present order) or
// dictionary-coded (dict_codes_array, one code per level). A dictionary entry
// arrives as the BE-sign-extended int64 of its two bytes; the low 16 bits
// byte-swapped are the half.
struct VectorFp16Source {
    const DecodedColumn& col;
    bool use_codes;
    bool use_indices;
    uint8_t cw;
    std::vector<uint16_t> dict;  // dictionary entries as halves

    explicit VectorFp16Source(const DecodedColumn& c)
        : col(c),
          use_codes(!c.dict_codes_array.empty() &&
                    (!c.dict_int64_values.empty() || !c.dict_float32_values.empty())),
          use_indices(!use_codes && !c.dict_indices.empty()),
          cw((c.code_width == 1 || c.code_width == 2 || c.code_width == 4) ? c.code_width : 1) {
        if ((use_codes || use_indices) && !c.dict_float32_values.empty()) {
            dict.resize(c.dict_float32_values.size());
            if (!floats_to_halves(c.dict_float32_values.data(), dict.size(), dict.data()))
                throw std::invalid_argument("parquet vector column: an element is not a finite half float");
        } else if (use_codes || use_indices) {
            dict.resize(c.dict_int64_values.size());
            for (size_t k = 0; k < dict.size(); ++k) {
                const uint16_t be = (uint16_t)c.dict_int64_values[k];
                dict[k] = (uint16_t)((be >> 8) | (be << 8));
            }
        }
    }
    uint32_t code_at_level(size_t i) const {
        const size_t off = i * cw;
        uint32_t code = col.dict_codes_array[off];
        if (cw >= 2) code |= (uint32_t)col.dict_codes_array[off + 1] << 8;
        if (cw == 4) code |= ((uint32_t)col.dict_codes_array[off + 2] << 16) |
                             ((uint32_t)col.dict_codes_array[off + 3] << 24);
        return code;
    }
    uint16_t entry(uint64_t code) const {
        if (code >= dict.size())
            throw std::invalid_argument("parquet FINITE_VECTOR: dictionary code out of range");
        return dict[code];
    }
};

inline void store_half(uint8_t* data, size_t index, uint16_t half) {
    std::memcpy(data + index * 2u, &half, 2u);
}

// One row's `n` halves from `n` consecutive little-endian codes of width sizeof(C).
template <typename C>
inline void gather_codes(const uint8_t* codes, uint32_t n, const uint16_t* dict,
                         size_t dict_size, uint8_t* out) {
    for (uint32_t k = 0; k < n; ++k) {
        C code;
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
        std::memcpy(&code, codes + (size_t)k * sizeof(C), sizeof(C));
#else
        code = 0;
        for (size_t b = 0; b < sizeof(C); ++b)
            code |= (C)((C)codes[(size_t)k * sizeof(C) + b] << (8 * b));
#endif
        if (code >= dict_size)
            throw std::invalid_argument("parquet FINITE_VECTOR: dictionary code out of range");
        store_half(out, k, dict[code]);
    }
}

// The fast path (docs/RAG_EMBEDDING_COLUMN_DESIGN.md §8). In a well-formed column a
// null row is one level and a non-null row exactly `dimension` present levels, so
// the row starts are found by jumping, and a row's elements are one contiguous run
// of `dimension` values: no per-element level work. Returns false, having written
// nothing, when the column is not shaped that way; the general walk then reports
// the precise fault. Its answer is the general walk's.
inline bool fill_vector_fp16_fast(const DecodedColumn& col, const VectorFp16Source& src,
                                  uint32_t dimension, uint32_t rows, uint8_t* data,
                                  uint8_t* validity, bool& has_nulls) {
    const int32_t null_below = col.list_def_thresholds[1];
    const int32_t present = col.max_def_level;
    const int32_t* rep = col.rep_levels.data();
    const int32_t* def = col.def_levels.data();
    const size_t n_levels = col.def_levels.size();

    // Every jump lands on a row start (rep 0) and the jumps end exactly at the last
    // level after `rows` rows. `rows` counts every rep 0, so no row starts inside a
    // non-null row's span: each such row holds exactly `dimension` levels.
    size_t i = 0;
    uint32_t r = 0, nulls = 0;
    while (i < n_levels && r < rows) {
        if (rep[i] != 0) return false;
        if (def[i] < null_below) { ++nulls; ++i; }
        else i += dimension;
        ++r;
    }
    if (i != n_levels || r != rows) return false;
    // Null rows' levels are below `present`, so all span levels are present
    // elements exactly when the present count fills every span.
    size_t n_present = 0;
    for (size_t k = 0; k < n_levels; ++k) n_present += def[k] == present;
    const size_t want = (size_t)(rows - nulls) * dimension;
    if (n_present != want) return false;
    if (src.use_codes ? col.dict_codes_array.size() < n_levels * src.cw
        : src.use_indices ? col.dict_indices.size() != want
        : col.fp16_values.size() != want)
        return false;

    const size_t row_bytes = (size_t)dimension * 2u;
    const uint16_t* plain = col.fp16_values.data();
    size_t vi = 0;  // present-order value index
    i = 0;
    for (uint32_t row = 0; row < rows; ++row) {
        uint8_t* out = data + (size_t)row * row_bytes;
        if (def[i] < null_below) {
            std::memset(out, 0, row_bytes);
            validity[row >> 3] &= (uint8_t)~(1u << (row & 7));
            ++i;
            continue;
        }
        if (src.use_codes) {
            const uint8_t* codes = col.dict_codes_array.data() + i * src.cw;
            if (src.cw == 1)
                gather_codes<uint8_t>(codes, dimension, src.dict.data(), src.dict.size(), out);
            else if (src.cw == 2)
                gather_codes<uint16_t>(codes, dimension, src.dict.data(), src.dict.size(), out);
            else
                gather_codes<uint32_t>(codes, dimension, src.dict.data(), src.dict.size(), out);
        } else if (src.use_indices) {
            for (uint32_t k = 0; k < dimension; ++k) {
                const int32_t code = col.dict_indices[vi + k];
                if (code < 0)
                    throw std::invalid_argument("parquet FINITE_VECTOR: dictionary code out of range");
                store_half(out, k, src.entry((uint64_t)code));
            }
        } else {
            std::memcpy(out, plain + vi, row_bytes);
        }
        vi += dimension;
        i += dimension;
    }
    has_nulls = nulls != 0u;
    return true;
}

// The rows of a column whose levels were never expanded (DecodedColumn::vector_rows):
// each stretch of vectors is one copy.
inline bool fill_vector_fp16_rows(const DecodedColumn& col, uint32_t dimension, uint32_t rows,
                                  uint8_t* data, uint8_t* validity) {
    const uint8_t* is_vector = col.vector_rows.data();
    size_t present = 0;
    for (uint32_t r = 0; r < rows; ++r) present += is_vector[r];
    if (col.fp16_values.size() != present * dimension)
        throw std::invalid_argument("parquet FINITE_VECTOR: value count is not the rows' element count");
    const size_t row_bytes = (size_t)dimension * 2u;
    const uint16_t* src = col.fp16_values.data();
    for (uint32_t r = 0; r < rows;) {
        uint32_t end = r + 1;
        while (end < rows && is_vector[end] == is_vector[r]) ++end;
        const size_t bytes = (size_t)(end - r) * row_bytes;
        if (is_vector[r]) {
            std::memcpy(data + (size_t)r * row_bytes, src, bytes);
            src += bytes / 2u;
        } else {
            std::memset(data + (size_t)r * row_bytes, 0, bytes);
            for (uint32_t k = r; k < end; ++k) validity[k >> 3] &= (uint8_t)~(1u << (k & 7));
        }
        r = end;
    }
    return present != rows;
}

// Fill `data` (rows * dimension halves, little-endian, any alignment) and clear null
// rows' bits in `validity` (which the caller presets all-valid, ceil(rows/8) bytes at
// least). Null rows' halves are zeroed. Returns whether any row is null. `rows` is
// vector_fp16_rows().
inline bool fill_vector_fp16(const DecodedColumn& col, uint32_t dimension, uint32_t rows,
                             uint8_t* data, uint8_t* validity) {
    if (!col.vector_rows.empty())
        return fill_vector_fp16_rows(col, dimension, rows, data, validity);
    const VectorFp16Source src(col);
    bool has_nulls = false;
    if (fill_vector_fp16_fast(col, src, dimension, rows, data, validity, has_nulls))
        return has_nulls;

    // General walk, element by element: reached only by a column the fast path's
    // shape check refuses, and it names the fault.
    const int32_t null_below = col.list_def_thresholds[1];  // def < this: null vector
    const int32_t present    = col.max_def_level;           // def == this: an element
    const size_t n_levels = col.def_levels.size();
    const size_t n_present = src.use_indices ? col.dict_indices.size()
                             : src.use_codes ? 0 : col.fp16_values.size();
    const std::string tag = "parquet FINITE_VECTOR(" + std::to_string(dimension) + "): row ";

    size_t vi = 0;        // present-order value index
    int64_t row = -1;     // current row
    uint32_t filled = 0;  // elements written to the current row
    auto close_row = [&]() {
        if (row >= 0 && filled != 0u && filled != dimension)
            throw std::invalid_argument(tag + std::to_string(row) + " holds " +
                                        std::to_string(filled) + " elements");
    };
    for (size_t i = 0; i < n_levels; ++i) {
        const int32_t d = col.def_levels[i];
        if (col.rep_levels[i] == 0) {
            close_row();
            ++row;
            filled = 0;
            if ((uint64_t)row >= rows)
                throw std::invalid_argument("parquet FINITE_VECTOR: more rows than counted");
            if (d < null_below) {
                std::memset(data + (size_t)row * dimension * 2u, 0, (size_t)dimension * 2u);
                validity[row >> 3] &= (uint8_t)~(1u << (row & 7));
                has_nulls = true;
                continue;
            }
        }
        if (row < 0)
            throw std::invalid_argument("parquet FINITE_VECTOR: first level continues a row");
        if (d != present)
            throw std::invalid_argument(tag + std::to_string(row) + " is an empty vector, or has a null element");
        if (filled == dimension)
            throw std::invalid_argument(tag + std::to_string(row) + " holds more than " +
                                        std::to_string(dimension) + " elements");
        uint16_t half;
        if (src.use_codes) {
            half = src.entry(src.code_at_level(i));
        } else {
            if (vi >= n_present)
                throw std::invalid_argument("parquet FINITE_VECTOR: fewer values than elements");
            if (src.use_indices) {
                const int32_t code = col.dict_indices[vi];
                if (code < 0)
                    throw std::invalid_argument("parquet FINITE_VECTOR: dictionary code out of range");
                half = src.entry((uint64_t)code);
            } else {
                half = col.fp16_values[vi];
            }
            ++vi;
        }
        store_half(data, (size_t)row * dimension + filled++, half);
    }
    close_row();
    if ((uint64_t)(row + 1) != rows)
        throw std::invalid_argument("parquet FINITE_VECTOR: fewer rows than counted");
    return has_nulls;
}

}  // namespace rugo::_parquet
