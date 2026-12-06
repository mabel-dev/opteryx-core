#pragma once
// rugo/src/parquet/list_levels.hpp — a decoded LIST column (max_rep_level >= 1) as
// per-depth offsets + validity plus a flat leaf: the structure of a draken ARRAY.
//
// ONE walk of the column's rep/def levels, shared by the two producers of that
// structure: column_materialize.cpp (rugo's own reader, which hands the buffers to
// draken without a copy) and ipc_serialize.hpp's serialize_list_column (the pool
// hand-off the opteryx scan reads). Pure C++, no Python.
//
// Definition levels per depth come from the schema (ColumnStats::list_def_thresholds,
// T[k] below), never from the all-OPTIONAL constants 2k-1 / 2k:
//   * list k is non-null       when def >= T[k]
//   * list k has a child entry when def >= T[k] + 1   (a REPEATED node is +1 def)
//   * the leaf element exists  when def == max_def_level; a def in
//     [T[D] + 1, max_def_level) is a NULL element
// Repetition level r means list levels 1..r continue the previous record; a fresh
// sub-structure begins at depth r+1.

#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <vector>

#include "core/append_buffer.h"
#include "core/buffers.h"  // DrakenType
#include "decode.hpp"      // DecodedColumn

namespace rugo::_parquet {

// Validity bitmaps here are bit i = 1 when entry i is non-null, LSB-first, zeroed
// past the entry count, allocated to a multiple of 8 bytes (min 8) like every
// other rugo-built draken bitmap.
inline size_t list_bitmap_alloc_bytes(size_t n) {
    const size_t b = (n + 7u) / 8u;
    const size_t padded = (b + 7u) & ~(size_t)7u;
    return padded > 0u ? padded : 8u;
}

struct ListLayout {
    int32_t depth = 0;  // D == max_rep_level
    // Leaf element type at its DECLARED width. DRAKEN_VARBINARY stands for the
    // whole byte-string family: whether it is text is the caller's to decide from
    // the logical type (the IPC wire does not carry it).
    DrakenType leaf_type = DRAKEN_INT64;
    uint32_t elem_size = 0;  // bytes per fixed-width leaf; 0 for BOOL and strings

    // Index k in 1..D (0 unused). offsets[k] holds count[k] + 1 entries: entry p's
    // children are [offsets[k][p], offsets[k][p+1]) of level k+1, or of the leaf
    // for k == D. A null or empty entry has an empty range.
    std::vector<draken::AppendBuffer<int32_t>> offsets;
    std::vector<draken::AppendBuffer<uint8_t>> validity;  // bitmap over count[k]
    std::vector<uint32_t> count;
    std::vector<uint8_t> has_nulls;

    uint32_t leaf_count = 0;
    // Fixed-width: leaf_count * elem_size bytes, native-endian, null slots zero.
    // BOOL: bit-packed, null slots 0. Strings: unused (see `strings`).
    draken::AppendBuffer<uint8_t> leaf_data;
    draken::AppendBuffer<uint8_t> leaf_validity;  // bitmap over leaf_count
    bool leaf_has_nulls = false;
    struct Str { const uint8_t* ptr; uint32_t len; };  // borrowed from the column
    draken::AppendBuffer<Str> strings;                  // per leaf slot; null = {nullptr, 0}
};

namespace list_levels_detail {

inline int32_t packed_code(const uint8_t* arr, size_t idx, uint8_t width) {
    if (width == 1) return (int32_t)arr[idx];
    if (width == 2) return (int32_t)(arr[2 * idx] | ((uint32_t)arr[2 * idx + 1] << 8));
    return (int32_t)(arr[4 * idx] | ((uint32_t)arr[4 * idx + 1] << 8) |
                     ((uint32_t)arr[4 * idx + 2] << 16) | ((uint32_t)arr[4 * idx + 3] << 24));
}

inline void set_bit(uint8_t* bits, size_t i) { bits[i >> 3] |= (uint8_t)(1u << (i & 7)); }

// Grow a bitmap so bit `i` is addressable; new bytes are zero.
inline uint8_t* bitmap_room(draken::AppendBuffer<uint8_t>& bm, size_t i) {
    if ((i >> 3) >= bm.size()) bm.resize_fill(list_bitmap_alloc_bytes(i * 2 + 64), 0);
    return bm.data();
}

// The structural walk. `leaf(i, present)` is called once per leaf slot, in order:
// present (def == max_def) or a null element under a present list.
template <typename Leaf>
void walk(const DecodedColumn& col, ListLayout& L, Leaf&& leaf) {
    const int32_t D = L.depth;
    const int32_t max_def = col.max_def_level;
    const int32_t* T = col.list_def_thresholds.data();
    const int32_t* rep = col.rep_levels.data();
    const int32_t* def = col.def_levels.data();
    const size_t n_levels = col.rep_levels.size();
    uint32_t leaf_n = 0;
    for (size_t i = 0; i < n_levels; ++i) {
        const int32_t r = rep[i];
        const int32_t d = def[i];
        bool has_leaf = true;
        for (int32_t k = r + 1; k <= D; ++k) {
            const uint32_t p = L.count[k]++;
            L.offsets[k].push_back(k < D ? (int32_t)L.count[k + 1] : (int32_t)leaf_n);
            uint8_t* bm = bitmap_room(L.validity[k], p);
            if (d >= T[k]) {                       // list k present
                set_bit(bm, p);
                if (d < T[k] + 1) { has_leaf = false; break; }  // present but empty
            } else {                               // list k null
                L.has_nulls[k] = 1;
                has_leaf = false;
                break;
            }
        }
        if (!has_leaf) continue;
        // has_leaf implies def >= T[D] + 1; when every level below the innermost list
        // is REQUIRED that equals max_def and the null branch is unreachable.
        leaf(i, d == max_def);
        ++leaf_n;
    }
    for (int32_t k = 1; k <= D; ++k)
        L.offsets[k].push_back(k < D ? (int32_t)L.count[k + 1] : (int32_t)leaf_n);
    L.leaf_count = leaf_n;
}

// An unsigned leaf on physical int32 zero-extends; everything else keeps its bits
// (int64 -> uint64) or truncates to the declared narrow width.
template <typename S, typename T>
inline T leaf_cast(S v) {
    if constexpr (std::is_same_v<S, int32_t> && sizeof(T) == 8) return (T)(uint32_t)v;
    else return (T)v;
}

// Set bits [s, s + len) of a bitmap (whole bytes by memset).
inline void set_bits_range(uint8_t* bits, size_t s, size_t len) {
    const size_t e = s + len;
    while (s < e && (s & 7u)) set_bit(bits, s++);
    const size_t full = (e - s) >> 3;
    std::memset(bits + (s >> 3), 0xFF, full);
    s += full * 8u;
    while (s < e) set_bit(bits, s++);
}

// The run-copy path for a one-level list (D == 1) — the shape of an embedding, a tag
// list or any array of values, null rows, empty rows and null elements included.
// The row pass only finds row starts. Consecutive present elements (across row
// boundaries too: null and empty rows hold no leaf slot) are consecutive values in
// the value stream, so each run of them is filled in one tight loop (one copy for
// plain fixed-width values); only a null element is handled singly. Each leaf path
// returns false, having written nothing to `L`, when the column is not shaped that
// way (or its streams disagree with its levels); the general walk then gives the
// answer. Its answer is the general walk's.
struct D1Rows {
    draken::AppendBuffer<int32_t> off;  // row offsets into the leaf
    draken::AppendBuffer<uint8_t> vb;   // row validity
    uint32_t rows = 0;
    bool row_nulls = false;
    size_t leaf_n = 0;     // leaf slots (present + null elements)
    size_t n_present = 0;  // present elements
};

inline bool d1_rows(const DecodedColumn& col, D1Rows& R) {
    const int32_t T1 = col.list_def_thresholds[1];
    const int32_t present = col.max_def_level;
    const int32_t* rep = col.rep_levels.data();
    const int32_t* def = col.def_levels.data();
    const size_t n_levels = col.rep_levels.size();
    R.vb.resize_fill(8, 0);
    size_t leaf_n = 0, elem_nulls = 0, i = 0;
    while (i < n_levels) {
        if (rep[i] != 0) return false;
        R.off.push_back((int32_t)leaf_n);
        const uint32_t r = R.rows++;
        uint8_t* bm = bitmap_room(R.vb, r);
        const int32_t d = def[i];
        if (d < T1) { R.row_nulls = true; ++i; continue; }  // null row
        set_bit(bm, r);
        if (d == T1) { ++i; continue; }                      // empty row
        elem_nulls += d != present;
        size_t j = i + 1;
        while (j < n_levels && rep[j] != 0) {
            if (def[j] != present) {                         // rare: a null element
                if (def[j] <= T1) return false;              // no slot inside a row
                ++elem_nulls;
            }
            ++j;
        }
        leaf_n += j - i;
        i = j;
    }
    R.off.push_back((int32_t)leaf_n);
    R.leaf_n = leaf_n;
    R.n_present = leaf_n - elem_nulls;
    return true;
}

inline void d1_commit(ListLayout& L, D1Rows& R) {
    L.offsets[1] = std::move(R.off);
    L.validity[1] = std::move(R.vb);
    L.count[1] = R.rows;
    L.has_nulls[1] = R.row_nulls ? 1 : 0;
    L.leaf_count = (uint32_t)R.leaf_n;
}

// Visit the leaf in slot order: `run(s, vi, k, len)` for `len` present elements at
// slot s, stream values [vi, vi + len), levels [k, k + len); `null(s)` for a null
// element. A level is a leaf slot when def > T1 (null and empty rows hold none).
template <typename Run, typename Null>
inline void d1_runs(const DecodedColumn& col, Run&& run, Null&& null) {
    const int32_t T1 = col.list_def_thresholds[1];
    const int32_t present = col.max_def_level;
    const int32_t* def = col.def_levels.data();
    const size_t n_levels = col.def_levels.size();
    size_t s = 0, vi = 0, k = 0;
    while (k < n_levels) {
        const int32_t d = def[k];
        if (d == present) {
            size_t e = k + 1;
            while (e < n_levels && def[e] == present) ++e;
            const size_t len = e - k;
            run(s, vi, k, len);
            s += len;
            vi += len;
            k = e;
        } else {
            if (d > T1) null(s++);
            ++k;
        }
    }
}

template <typename S, typename T>
bool numeric_leaf_d1_runs(const DecodedColumn& col, ListLayout& L,
                          const draken::AppendBuffer<S>& plain, const draken::AppendBuffer<S>& dict) {
    D1Rows R;
    if (!d1_rows(col, R)) return false;
    const size_t n_levels = col.rep_levels.size();
    const size_t leaf_n = R.leaf_n, n_present = R.n_present;
    const int32_t present = col.max_def_level;
    const int32_t* def = col.def_levels.data();

    const bool use_codes = !col.dict_codes_array.empty();
    const bool use_dix = !col.dict_indices.empty();
    if (use_codes ? col.dict_codes_array.size() < n_levels * col.code_width
        : use_dix ? col.dict_indices.size() != n_present
        : plain.size() != n_present)
        return false;
    L.leaf_data.resize_uninit(leaf_n * sizeof(T));
    T* out = reinterpret_cast<T*>(L.leaf_data.data());
    const S* dv = dict.data();
    const S* pv = plain.data();
    const int32_t* dix = col.dict_indices.data();
    const uint8_t* codes = col.dict_codes_array.data();
    const uint8_t cw = col.code_width;
    // `len` present values: stream values [vi, vi + len), or codes of levels [k, k + len).
    auto fill_run = [&](T* dst, size_t vi, size_t k, size_t len) {
        if (use_codes) {
            for (size_t m = 0; m < len; ++m)
                dst[m] = leaf_cast<S, T>(dv[packed_code(codes, k + m, cw)]);
        } else if (use_dix) {
            for (size_t m = 0; m < len; ++m) dst[m] = leaf_cast<S, T>(dv[dix[vi + m]]);
        } else if constexpr (std::is_same_v<S, T>) {
            if (len) std::memcpy(dst, pv + vi, len * sizeof(T));
        } else {
            for (size_t m = 0; m < len; ++m) dst[m] = leaf_cast<S, T>(pv[vi + m]);
        }
    };
    if (n_present == leaf_n && !use_codes) {
        fill_run(out, 0, 0, leaf_n);
        L.leaf_has_nulls = false;
    } else if (n_present == leaf_n) {
        // Codes are per level, and null and empty rows hold one too.
        size_t n = 0;
        for (size_t k = 0; k < n_levels; ++k)
            if (def[k] == present) out[n++] = leaf_cast<S, T>(dv[packed_code(codes, k, cw)]);
        L.leaf_has_nulls = false;
    } else {
        L.leaf_validity.resize_fill(list_bitmap_alloc_bytes(leaf_n), 0);
        uint8_t* lv = L.leaf_validity.data();
        d1_runs(col,
                [&](size_t s, size_t vi, size_t k, size_t len) {
                    fill_run(out + s, vi, k, len);
                    set_bits_range(lv, s, len);
                },
                [&](size_t s) { out[s] = (T)0; });
        L.leaf_has_nulls = true;
    }
    d1_commit(L, R);
    return true;
}

// BOOLEAN leaf: plain only (the decoder never dictionary-encodes booleans). Each
// run of present values is packed to bits in one loop.
inline bool bool_leaf_d1_runs(const DecodedColumn& col, ListLayout& L) {
    D1Rows R;
    if (!d1_rows(col, R)) return false;
    if (col.boolean_values.size() != R.n_present) return false;
    const size_t nb = list_bitmap_alloc_bytes(R.leaf_n);
    L.leaf_data.resize_fill(nb, 0);
    L.leaf_validity.resize_fill(nb, 0);
    uint8_t* db = L.leaf_data.data();
    uint8_t* lv = L.leaf_validity.data();
    const uint8_t* bv = col.boolean_values.data();
    auto pack = [&](size_t s, size_t vi, size_t len) {
        for (size_t m = 0; m < len; ++m)
            db[(s + m) >> 3] |= (uint8_t)((bv[vi + m] & 1u) << ((s + m) & 7));
    };
    if (R.n_present == R.leaf_n) {
        pack(0, 0, R.leaf_n);
        set_bits_range(lv, 0, R.leaf_n);
        L.leaf_has_nulls = false;
    } else {
        d1_runs(col,
                [&](size_t s, size_t vi, size_t, size_t len) {
                    pack(s, vi, len);
                    set_bits_range(lv, s, len);
                },
                [](size_t) {});
        L.leaf_has_nulls = true;
    }
    d1_commit(L, R);
    return true;
}

// Byte-string leaf: one {ptr, len} per slot, borrowed from the column. A run of
// present values is one loop specialised to its source (plain arena, dictionary
// indices, or per-level dictionary codes).
inline bool string_leaf_d1_runs(const DecodedColumn& col, ListLayout& L) {
    D1Rows R;
    if (!d1_rows(col, R)) return false;
    const bool use_codes = !col.dict_codes_array.empty();
    const bool use_dix = !col.dict_indices.empty();
    const bool use_arena = !col.string_dict_arena.empty();
    if (use_codes ? col.dict_codes_array.size() < col.rep_levels.size() * col.code_width
        : use_dix ? col.dict_indices.size() != R.n_present
        : col.string_lens.size() != R.n_present)
        return false;
    L.strings.resize_uninit(R.leaf_n);
    L.leaf_validity.resize_fill(list_bitmap_alloc_bytes(R.leaf_n), 0);
    ListLayout::Str* out = L.strings.data();
    uint8_t* lv = L.leaf_validity.data();
    // Dictionary entries live in the dictionary arena; dictionary indices without one
    // index the plain arena (the general walk's rule).
    const uint8_t* dbase = (use_codes || use_arena) ? col.string_dict_arena.data() : col.string_arena.data();
    const uint32_t* doffs = (use_codes || use_arena) ? col.string_dict_offsets.data() : col.string_offsets.data();
    const int32_t* dlens = (use_codes || use_arena) ? col.string_dict_lens.data() : col.string_lens.data();
    const uint8_t* pbase = col.string_arena.data();
    const uint32_t* poffs = col.string_offsets.data();
    const int32_t* plens = col.string_lens.data();
    const int32_t* dix = col.dict_indices.data();
    const uint8_t* codes = col.dict_codes_array.data();
    const uint8_t cw = col.code_width;
    auto fill = [&](size_t s, size_t vi, size_t k, size_t len) {
        ListLayout::Str* dst = out + s;
        if (use_codes) {
            for (size_t m = 0; m < len; ++m) {
                const int32_t c = packed_code(codes, k + m, cw);
                dst[m] = {dbase + doffs[c], (uint32_t)dlens[c]};
            }
        } else if (use_dix) {
            for (size_t m = 0; m < len; ++m) {
                const int32_t c = dix[vi + m];
                dst[m] = {dbase + doffs[c], (uint32_t)dlens[c]};
            }
        } else {
            for (size_t m = 0; m < len; ++m)
                dst[m] = {pbase + poffs[vi + m], (uint32_t)plens[vi + m]};
        }
        set_bits_range(lv, s, len);
    };
    if (R.n_present == R.leaf_n && !use_codes) {
        fill(0, 0, 0, R.leaf_n);
    } else {
        d1_runs(col, fill, [&](size_t s) { out[s] = {nullptr, 0}; });
    }
    L.leaf_has_nulls = R.n_present != R.leaf_n;
    d1_commit(L, R);
    return true;
}

// Fixed-width numeric leaf: source values of type S (plain stream or dictionary)
// stored as T. A null element has NO slot in any value stream — Parquet stores
// only defined values — so `vi` advances on present elements only.
template <typename S, typename T>
void numeric_leaf(const DecodedColumn& col, ListLayout& L,
                  const draken::AppendBuffer<S>& plain, const draken::AppendBuffer<S>& dict) {
    if (L.depth == 1 && numeric_leaf_d1_runs<S, T>(col, L, plain, dict)) return;
    const bool use_codes = !col.dict_codes_array.empty();
    const bool use_dix = !col.dict_indices.empty();
    const size_t n_levels = col.rep_levels.size();
    // At most one leaf slot per level.
    L.leaf_data.resize_uninit(n_levels * sizeof(T));
    L.leaf_validity.resize_fill(list_bitmap_alloc_bytes(n_levels), 0);
    T* out = reinterpret_cast<T*>(L.leaf_data.data());
    uint8_t* vb = L.leaf_validity.data();
    const S* pv = plain.data();
    const S* dv = dict.data();
    const int32_t* dix = col.dict_indices.data();
    const uint8_t* codes = col.dict_codes_array.data();
    const uint8_t cw = col.code_width;
    size_t vi = 0, n = 0;
    bool nulls = false;
    walk(col, L, [&](size_t i, bool present) {
        if (present) {
            out[n] = leaf_cast<S, T>(use_codes ? dv[packed_code(codes, i, cw)]
                                     : use_dix   ? dv[dix[vi++]]
                                                 : pv[vi++]);
            set_bit(vb, n);
        } else {
            out[n] = (T)0;
            nulls = true;
        }
        ++n;
    });
    L.leaf_data.resize_uninit(n * sizeof(T));
    L.leaf_has_nulls = nulls;
}

}  // namespace list_levels_detail

inline ListLayout build_list_layout(const DecodedColumn& col) {
    using namespace list_levels_detail;
    ListLayout L;
    const int32_t D = col.max_rep_level;
    L.depth = D;
    if (D < 1)
        throw std::runtime_error("ARRAY column has max_rep_level=" + std::to_string(D) +
                                 " (expected >= 1 for a list column)");
    // Not recoverable from max_def_level, so an absent vector is a decoder bug.
    if ((int32_t)col.list_def_thresholds.size() != D + 1)
        throw std::runtime_error(
            "ARRAY column is missing its per-depth list level thresholds (max_rep_level=" +
            std::to_string(D) + ", got " + std::to_string(col.list_def_thresholds.size()) +
            " entries, expected " + std::to_string(D + 1) + ") — the schema walk did not populate them");
    if (col.max_def_level < col.list_def_thresholds[D] + 1)
        throw std::runtime_error(
            "ARRAY column has an inconsistent list level scheme (max_rep_level=" +
            std::to_string(D) + ", max_def_level=" + std::to_string(col.max_def_level) +
            ", innermost list threshold=" + std::to_string(col.list_def_thresholds[D]) + ")");
    if (col.rep_levels.size() != col.def_levels.size())
        throw std::runtime_error("ARRAY column: rep/def level counts differ");

    L.offsets.resize(D + 1);
    L.validity.resize(D + 1);
    L.count.assign(D + 1, 0);
    L.has_nulls.assign(D + 1, 0);
    for (int32_t k = 1; k <= D; ++k) L.validity[k].resize_fill(8, 0);

    // Leaf type from the DECLARED type: the physical type plus the
    // INTEGER(bitWidth, isSigned) annotation. A bare physical int32/int64
    // (int_bit_width == 0) IS a 32/64-bit signed leaf and is never widened.
    const int32_t bits = col.int_bit_width;
    const std::string& t = col.type;
    const bool use_codes = !col.dict_codes_array.empty();
    const bool use_dix = !col.dict_indices.empty();
    if (t == "string" || t == "byte_array") {
        L.leaf_type = DRAKEN_VARBINARY;
        if (D == 1 && string_leaf_d1_runs(col, L)) return L;  // elem_size stays 0
        const bool use_arena = !col.string_dict_arena.empty();
        L.leaf_validity.resize_fill(list_bitmap_alloc_bytes(col.rep_levels.size()), 0);
        uint8_t* vb = L.leaf_validity.data();
        size_t vi = 0, n = 0;
        bool nulls = false;
        walk(col, L, [&](size_t i, bool present) {
            ListLayout::Str s{nullptr, 0};
            if (present) {
                if (use_codes) {
                    const int32_t c = packed_code(col.dict_codes_array.data(), i, col.code_width);
                    s = {col.string_dict_arena.data() + col.string_dict_offsets[c],
                         (uint32_t)col.string_dict_lens[c]};
                } else if (use_dix && use_arena) {
                    const int32_t c = col.dict_indices[vi++];
                    s = {col.string_dict_arena.data() + col.string_dict_offsets[c],
                         (uint32_t)col.string_dict_lens[c]};
                } else if (use_dix) {
                    const int32_t c = col.dict_indices[vi++];
                    s = {col.string_arena.data() + col.string_offsets[c], (uint32_t)col.string_lens[c]};
                } else {
                    s = {col.string_arena.data() + col.string_offsets[vi], (uint32_t)col.string_lens[vi]};
                    ++vi;
                }
                set_bit(vb, n);
            } else {
                nulls = true;
            }
            L.strings.push_back(s);
            ++n;
        });
        L.leaf_has_nulls = nulls;
    } else if (t == "boolean") {
        if (use_codes || use_dix)
            throw std::runtime_error("ARRAY<boolean> with dictionary-encoded child values is not supported");
        L.leaf_type = DRAKEN_BOOL;
        if (D == 1 && bool_leaf_d1_runs(col, L)) return L;  // elem_size stays 0
        const size_t nb = list_bitmap_alloc_bytes(col.rep_levels.size());
        L.leaf_data.resize_fill(nb, 0);
        L.leaf_validity.resize_fill(nb, 0);
        uint8_t* db = L.leaf_data.data();
        uint8_t* vb = L.leaf_validity.data();
        size_t vi = 0, n = 0;
        bool nulls = false;
        walk(col, L, [&](size_t, bool present) {
            if (present) {
                if (col.boolean_values[vi++] & 1) set_bit(db, n);
                set_bit(vb, n);
            } else {
                nulls = true;
            }
            ++n;
        });
        L.leaf_has_nulls = nulls;
    } else if ((t == "int64" || t == "int32") && col.is_unsigned) {
        if (bits == 8)       { L.leaf_type = DRAKEN_UINT8;  numeric_leaf<int32_t, uint8_t>(col, L, col.int32_values, col.dict_int32_values); }
        else if (bits == 16) { L.leaf_type = DRAKEN_UINT16; numeric_leaf<int32_t, uint16_t>(col, L, col.int32_values, col.dict_int32_values); }
        else if (bits == 32) { L.leaf_type = DRAKEN_UINT32; numeric_leaf<int32_t, uint32_t>(col, L, col.int32_values, col.dict_int32_values); }
        else if (t == "int64") { L.leaf_type = DRAKEN_UINT64; numeric_leaf<int64_t, uint64_t>(col, L, col.int64_values, col.dict_int64_values); }
        else                 { L.leaf_type = DRAKEN_UINT64; numeric_leaf<int32_t, uint64_t>(col, L, col.int32_values, col.dict_int32_values); }
    } else if (t == "int64") {
        L.leaf_type = DRAKEN_INT64;
        numeric_leaf<int64_t, int64_t>(col, L, col.int64_values, col.dict_int64_values);
    } else if (t == "int32") {
        if (bits == 8)       { L.leaf_type = DRAKEN_INT8;  numeric_leaf<int32_t, int8_t>(col, L, col.int32_values, col.dict_int32_values); }
        else if (bits == 16) { L.leaf_type = DRAKEN_INT16; numeric_leaf<int32_t, int16_t>(col, L, col.int32_values, col.dict_int32_values); }
        else                 { L.leaf_type = DRAKEN_INT32; numeric_leaf<int32_t, int32_t>(col, L, col.int32_values, col.dict_int32_values); }
    } else if (t == "float32") {
        L.leaf_type = DRAKEN_FLOAT32;
        numeric_leaf<float, float>(col, L, col.float32_values, col.dict_float32_values);
    } else if (t == "float64") {
        L.leaf_type = DRAKEN_FLOAT64;
        numeric_leaf<double, double>(col, L, col.float64_values, col.dict_float64_values);
    } else {
        throw std::runtime_error(
            "ARRAY column with element type '" + t +
            "' is not supported (only string / (u)int32 / (u)int64 / float32 / "
            "float64 / boolean list elements can be read)");
    }
    switch (L.leaf_type) {
        case DRAKEN_INT8: case DRAKEN_UINT8:   L.elem_size = 1; break;
        case DRAKEN_INT16: case DRAKEN_UINT16: L.elem_size = 2; break;
        case DRAKEN_INT32: case DRAKEN_UINT32: case DRAKEN_FLOAT32: L.elem_size = 4; break;
        case DRAKEN_INT64: case DRAKEN_UINT64: case DRAKEN_FLOAT64: L.elem_size = 8; break;
        default: L.elem_size = 0; break;
    }
    return L;
}

}  // namespace rugo::_parquet
