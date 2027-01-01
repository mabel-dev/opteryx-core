/**
 * C ABI Parity Test — direct coverage of the registered Draken kernels.
 * main() walks the registry and requires a test named for every registered kernel.
 */

#include "ops/kernels/cast_kernels.h"
#include "ops/kernels/binary_op_kernels.h"
#include "ops/kernels/extraction_kernels.h"
#include "ops/kernels/binop_kernels.h"
#include "ops/kernels/error_handling.h"
#include "ops/kernels/kernel_context.h"
#include "ops/kernels/kernel_registry.h"
#include "core/buffers.h"
#include "core/alloc.h"
#include "tyran/compile.h"
#include "tyran/program.h"
#include <cassert>
#include <algorithm>
#include <cstring>
#include <cstdint>
#include <cstdlib>
#include <cmath>
#include <iostream>
#include <set>
#include <vector>
#include <string>

DrakenVector* create_int64_vector(const int64_t* data, uint32_t length) {
    auto* vec = static_cast<DrakenVector*>(malloc(sizeof(DrakenVector)));
    auto* vec_data = static_cast<int64_t*>(malloc(length * sizeof(int64_t)));
    auto* selection = static_cast<uint32_t*>(malloc(length * sizeof(uint32_t)));
    memcpy(vec_data, data, length * sizeof(int64_t));
    for (uint32_t i = 0; i < length; ++i) selection[i] = i;
    vec->data = vec_data; vec->selection = selection; vec->data_length = length;
    vec->length = length; vec->validity = nullptr; vec->type = DRAKEN_INT64; vec->flags = 0;
    return vec;
}

DrakenVector* create_float64_vector(const double* data, uint32_t length) {
    auto* vec = static_cast<DrakenVector*>(malloc(sizeof(DrakenVector)));
    auto* vec_data = static_cast<double*>(malloc(length * sizeof(double)));
    auto* selection = static_cast<uint32_t*>(malloc(length * sizeof(uint32_t)));
    memcpy(vec_data, data, length * sizeof(double));
    for (uint32_t i = 0; i < length; ++i) selection[i] = i;
    vec->data = vec_data; vec->selection = selection; vec->data_length = length;
    vec->length = length; vec->validity = nullptr; vec->type = DRAKEN_FLOAT64; vec->flags = 0;
    return vec;
}

// draken BOOL is bit-packed (1 bit/row), not byte-per-row. `data` is a
// convenience array of 0/1 bytes; pack it into the real layout.
DrakenVector* create_bool_vector(const uint8_t* data, uint32_t length) {
    auto* vec = static_cast<DrakenVector*>(malloc(sizeof(DrakenVector)));
    const size_t nbytes = length > 0 ? (length + 7u) / 8u : 1u;
    auto* vec_data = static_cast<uint8_t*>(malloc(nbytes));
    memset(vec_data, 0, nbytes);
    auto* selection = static_cast<uint32_t*>(malloc(length * sizeof(uint32_t)));
    for (uint32_t i = 0; i < length; ++i) {
        if (data[i]) vec_data[i >> 3] |= static_cast<uint8_t>(1u << (i & 7u));
        selection[i] = i;
    }
    vec->data = vec_data; vec->selection = selection; vec->data_length = length;
    vec->length = length; vec->validity = nullptr; vec->type = DRAKEN_BOOL; vec->flags = 0;
    return vec;
}

void free_vector(DrakenVector* vec) {
    if (!vec) return;
    free(vec->data);
    free((void*)vec->selection);
    free(vec->validity);
    free(vec);
}

// Dict-shaped INT64 vector: `values` holds `data_length` unique entries,
// `codes` holds `length` indices into values (1 < data_length < length is the
// canonical dict shape). Logical row i is values[codes[i]].
DrakenVector* create_int64_dict_vector(const int64_t* values, uint32_t data_length,
                                       const uint32_t* codes, uint32_t length) {
    auto* vec = static_cast<DrakenVector*>(malloc(sizeof(DrakenVector)));
    auto* vec_data = static_cast<int64_t*>(malloc(data_length * sizeof(int64_t)));
    auto* selection = static_cast<uint32_t*>(malloc(length * sizeof(uint32_t)));
    memcpy(vec_data, values, data_length * sizeof(int64_t));
    memcpy(selection, codes, length * sizeof(uint32_t));
    vec->data = vec_data; vec->selection = selection; vec->data_length = data_length;
    vec->length = length; vec->validity = nullptr; vec->type = DRAKEN_INT64; vec->flags = 0;
    return vec;
}

// Constant-shaped INT64 vector: one value broadcast to `length` rows
// (data_length == 1, selection all zeros).
DrakenVector* create_int64_constant_vector(int64_t value, uint32_t length) {
    auto* vec = static_cast<DrakenVector*>(malloc(sizeof(DrakenVector)));
    auto* vec_data = static_cast<int64_t*>(malloc(sizeof(int64_t)));
    auto* selection = static_cast<uint32_t*>(malloc(length * sizeof(uint32_t)));
    vec_data[0] = value;
    for (uint32_t i = 0; i < length; ++i) selection[i] = 0;
    vec->data = vec_data; vec->selection = selection; vec->data_length = 1;
    vec->length = length; vec->validity = nullptr; vec->type = DRAKEN_INT64; vec->flags = 0;
    return vec;
}

// Narrow-int dense constructors (P9.1a binop tests).
DrakenVector* create_int8_vector(const int8_t* data, uint32_t length) {
    auto* vec = static_cast<DrakenVector*>(malloc(sizeof(DrakenVector)));
    auto* d = static_cast<int8_t*>(malloc((length ? length : 1) * sizeof(int8_t)));
    auto* sel = static_cast<uint32_t*>(malloc((length ? length : 1) * sizeof(uint32_t)));
    memcpy(d, data, length * sizeof(int8_t));
    for (uint32_t i = 0; i < length; ++i) sel[i] = i;
    vec->data = d; vec->selection = sel; vec->data_length = length;
    vec->length = length; vec->validity = nullptr; vec->type = DRAKEN_INT8; vec->flags = 0;
    return vec;
}
DrakenVector* create_int16_vector(const int16_t* data, uint32_t length) {
    auto* vec = static_cast<DrakenVector*>(malloc(sizeof(DrakenVector)));
    auto* d = static_cast<int16_t*>(malloc((length ? length : 1) * sizeof(int16_t)));
    auto* sel = static_cast<uint32_t*>(malloc((length ? length : 1) * sizeof(uint32_t)));
    memcpy(d, data, length * sizeof(int16_t));
    for (uint32_t i = 0; i < length; ++i) sel[i] = i;
    vec->data = d; vec->selection = sel; vec->data_length = length;
    vec->length = length; vec->validity = nullptr; vec->type = DRAKEN_INT16; vec->flags = 0;
    return vec;
}
DrakenVector* create_int32_vector(const int32_t* data, uint32_t length) {
    auto* vec = static_cast<DrakenVector*>(malloc(sizeof(DrakenVector)));
    auto* d = static_cast<int32_t*>(malloc((length ? length : 1) * sizeof(int32_t)));
    auto* sel = static_cast<uint32_t*>(malloc((length ? length : 1) * sizeof(uint32_t)));
    memcpy(d, data, length * sizeof(int32_t));
    for (uint32_t i = 0; i < length; ++i) sel[i] = i;
    vec->data = d; vec->selection = sel; vec->data_length = length;
    vec->length = length; vec->validity = nullptr; vec->type = DRAKEN_INT32; vec->flags = 0;
    return vec;
}
DrakenVector* create_float32_vector(const float* data, uint32_t length) {
    auto* vec = static_cast<DrakenVector*>(malloc(sizeof(DrakenVector)));
    auto* d = static_cast<float*>(malloc((length ? length : 1) * sizeof(float)));
    auto* sel = static_cast<uint32_t*>(malloc((length ? length : 1) * sizeof(uint32_t)));
    memcpy(d, data, length * sizeof(float));
    for (uint32_t i = 0; i < length; ++i) sel[i] = i;
    vec->data = d; vec->selection = sel; vec->data_length = length;
    vec->length = length; vec->validity = nullptr; vec->type = DRAKEN_FLOAT32; vec->flags = 0;
    return vec;
}

// DRAKEN_DECIMAL vector: int64 unscaled values (scale is out-of-band, passed via ctx).
DrakenVector* create_decimal_vector(const int64_t* data, uint32_t length) {
    DrakenVector* v = create_int64_vector(data, length);
    v->type = DRAKEN_DECIMAL;
    return v;
}

// DRAKEN_DECIMAL128 vector: __int128 unscaled values (built from int64 test inputs).
DrakenVector* create_decimal128_vector(const int64_t* data, uint32_t length) {
    auto* vec = static_cast<DrakenVector*>(malloc(sizeof(DrakenVector)));
    auto* d = static_cast<__int128*>(malloc((length ? length : 1) * sizeof(__int128)));
    auto* sel = static_cast<uint32_t*>(malloc((length ? length : 1) * sizeof(uint32_t)));
    for (uint32_t i = 0; i < length; ++i) { d[i] = static_cast<__int128>(data[i]); sel[i] = i; }
    vec->data = d; vec->selection = sel; vec->data_length = length;
    vec->length = length; vec->validity = nullptr; vec->type = DRAKEN_DECIMAL128; vec->flags = 0;
    return vec;
}

// Attach a validity bitmap (valid[i]!=0 → row i valid). Freed by free_vector.
void set_validity(DrakenVector* v, const uint8_t* valid, uint32_t n) {
    const uint32_t nb = (n + 7u) >> 3;
    auto* bm = static_cast<uint8_t*>(malloc(nb ? nb : 1));
    memset(bm, 0, nb ? nb : 1);
    for (uint32_t i = 0; i < n; ++i) if (valid[i]) bm[i >> 3] |= static_cast<uint8_t>(1u << (i & 7u));
    v->validity = bm;
}

bool is_error(const VecResult& result) {
    return result.data == nullptr && result.type == DRAKEN_NULL;
}

// Width-aware read of a (possibly narrow) integer result at logical row i.
int64_t binop_read(const VecResult& r, uint32_t i) {
    const uint32_t s = r.selection[i];
    switch (r.type) {
        case DRAKEN_INT8:  return static_cast<const int8_t*>(r.data)[s];
        case DRAKEN_INT16: return static_cast<const int16_t*>(r.data)[s];
        case DRAKEN_INT32: return static_cast<const int32_t*>(r.data)[s];
        case DRAKEN_INT64: return static_cast<const int64_t*>(r.data)[s];
        default: return INT64_MIN;
    }
}
bool binop_equal(const VecResult& r, const int64_t* exp, uint32_t n, DrakenType tag) {
    if (is_error(r) || r.length != n || r.type != tag) return false;
    for (uint32_t i = 0; i < n; ++i) if (binop_read(r, i) != exp[i]) return false;
    return true;
}
bool binop_row_null(const VecResult& r, uint32_t i) {
    if (r.validity == nullptr) return false;
    return ((r.validity[i >> 3] >> (i & 7u)) & 1u) == 0u;
}

bool vectors_equal_int64(const VecResult& result, const int64_t* expected, uint32_t length) {
    if (is_error(result) || result.length != length || result.type != DRAKEN_INT64) return false;
    auto* result_data = static_cast<int64_t*>(result.data);
    for (uint32_t i = 0; i < length; ++i) {
        if (result_data[result.selection[i]] != expected[i]) return false;
    }
    return true;
}

bool vectors_equal_float64(const VecResult& result, const double* expected, uint32_t length) {
    if (is_error(result) || result.length != length || result.type != DRAKEN_FLOAT64) return false;
    auto* result_data = static_cast<double*>(result.data);
    for (uint32_t i = 0; i < length; ++i) {
        double got = result_data[result.selection[i]];
        double exp = expected[i];
        if (!(got == exp || (got >= exp - 0.0001 && got <= exp + 0.0001))) return false;
    }
    return true;
}

bool vectors_equal_bool(const VecResult& result, const uint8_t* expected, uint32_t length) {
    if (is_error(result) || result.length != length || result.type != DRAKEN_BOOL) return false;
    auto* result_data = static_cast<uint8_t*>(result.data);
    for (uint32_t i = 0; i < length; ++i) {
        const uint32_t s = result.selection[i];
        const bool got = ((result_data[s >> 3] >> (s & 7u)) & 1u) != 0u;  // bit-packed
        if (got != (expected[i] != 0)) return false;
    }
    return true;
}

// ===========================================================================
// String-vector helpers + REPLACE / SOUNDEX value+shape parity (func_fn_t ABI).
// ===========================================================================
#include "core/string_slot.h"   // str_init_inline / str_init_extern / str_data / str_length

extern "C" {
VecResult draken_replace(void* ctx, const DrakenVector* const* args, uint32_t nargs);
VecResult draken_soundex(void* ctx, const DrakenVector* const* args, uint32_t nargs);
VecResult draken_reverse(void* ctx, const DrakenVector* const* args, uint32_t nargs);
VecResult draken_initcap(void* ctx, const DrakenVector* const* args, uint32_t nargs);
}

// Build a string DrakenVector from `k` unique values + `codes[length]` into them.
// Dense: pass codes = {0..length-1} with data_length == length and SEL_IDENTITY.
// Constant: k == 1, codes all 0. Dict: 1 < k < length. Long values (> 12 bytes)
// are packed into a heap arena; short values are inline (arena may stay unused).
// A negative-length sentinel is not needed — pass nullptr in `uniques[j]` for a
// NULL physical slot (only meaningful when a code points at it and validity clears
// the row; here we keep it simple and only use non-null uniques).
DrakenVector* make_string_vec(const char* const* uniques, uint32_t k,
                              const uint32_t* codes, uint32_t length,
                              uint8_t sel_identity, DrakenType type) {
    auto* sa = static_cast<DrakenStringArena*>(malloc(sizeof(DrakenStringArena)));
    memset(sa, 0, sizeof(DrakenStringArena));
    auto* slots = static_cast<DrakenStringSlot*>(malloc((k ? k : 1) * sizeof(DrakenStringSlot)));
    memset(slots, 0, (k ? k : 1) * sizeof(DrakenStringSlot));

    size_t arena_len = 0;
    for (uint32_t j = 0; j < k; ++j) {
        uint32_t len = static_cast<uint32_t>(strlen(uniques[j]));
        if (len > STR_INLINE_MAX) arena_len += len;
    }
    uint8_t* arena = arena_len ? static_cast<uint8_t*>(malloc(arena_len)) : nullptr;
    size_t pos = 0;
    for (uint32_t j = 0; j < k; ++j) {
        const auto* s = reinterpret_cast<const uint8_t*>(uniques[j]);
        uint32_t len = static_cast<uint32_t>(strlen(uniques[j]));
        if (len <= STR_INLINE_MAX) {
            str_init_inline(&slots[j], s, len);
        } else {
            memcpy(arena + pos, s, len);
            str_init_extern(&slots[j], arena + pos, len, static_cast<uint32_t>(pos));
            pos += len;
        }
    }
    sa->slots = slots; sa->arena = arena; sa->length = k;
    sa->arena_used = arena_len; sa->arena_cap = arena_len; sa->owns_buffers = 0; sa->type = type;
    sa->payloads_elided = 0;

    auto* vec = static_cast<DrakenVector*>(malloc(sizeof(DrakenVector)));
    auto* sel = static_cast<uint32_t*>(malloc((length ? length : 1) * sizeof(uint32_t)));
    memcpy(sel, codes, length * sizeof(uint32_t));
    vec->data = sa; vec->selection = sel; vec->data_length = k; vec->length = length;
    vec->validity = nullptr; vec->type = type;
    vec->flags = sel_identity ? DRAKEN_SEL_IDENTITY : 0u;
    return vec;
}

DrakenVector* make_string_dense(const char* const* vals, uint32_t n, DrakenType type) {
    std::vector<uint32_t> codes(n);
    for (uint32_t i = 0; i < n; ++i) codes[i] = i;
    return make_string_vec(vals, n, codes.data(), n, /*sel_identity=*/1, type);
}
DrakenVector* make_string_constant(const char* v, uint32_t n, DrakenType type) {
    const char* uniq[1] = {v};
    std::vector<uint32_t> codes(n, 0u);
    return make_string_vec(uniq, 1, codes.data(), n, /*sel_identity=*/0, type);
}

void free_string_vec(DrakenVector* v) {
    if (!v) return;
    auto* sa = static_cast<DrakenStringArena*>(v->data);
    free(sa->arena); free(sa->slots); free(sa);
    free((void*)v->selection); free(v->validity); free(v);
}

// Read result row i's bytes into std::string (uniform data[selection[i]] access).
std::string res_row(const VecResult& r, uint32_t i) {
    const auto* sa = static_cast<const DrakenStringArena*>(r.data);
    const DrakenStringSlot* slot = &sa->slots[r.selection[i]];
    return std::string(reinterpret_cast<const char*>(str_data(slot, sa->arena)), str_length(slot));
}
bool res_null(const VecResult& r, uint32_t i) {
    if (!r.validity) return false;
    return ((r.validity[i >> 3] >> (i & 7u)) & 1u) == 0u;
}

// --- SOUNDEX ---------------------------------------------------------------
void test_soundex_values() {
    const char* vals[] = {"Smith", "Robert", "Xi", "Wright", "Tymczak"};
    DrakenVector* v = make_string_dense(vals, 5, DRAKEN_VARCHAR);
    const DrakenVector* args[1] = {v};
    VecResult r = draken_soundex(nullptr, args, 1);
    assert(!is_error(r) && r.type == DRAKEN_VARCHAR && r.length == 5);
    assert(res_row(r, 0) == "S530" && res_row(r, 1) == "R163" && res_row(r, 2) == "X000"
           && res_row(r, 3) == "W623" && res_row(r, 4) == "T522");
    free_string_vec(v); draken_free(r.data); draken_free(r.validity);
    if (r.owns_selection) draken_free((void*)r.selection);
}
void test_soundex_empty_and_nonalpha_null() {
    const char* vals[] = {"Smith", "", "123", "Jones"};
    DrakenVector* v = make_string_dense(vals, 4, DRAKEN_VARCHAR);
    const DrakenVector* args[1] = {v};
    VecResult r = draken_soundex(nullptr, args, 1);
    assert(!is_error(r) && r.length == 4);
    assert(!res_null(r, 0) && res_null(r, 1) && res_null(r, 2) && !res_null(r, 3));
    assert(res_row(r, 0) == "S530" && res_row(r, 3) == "J520");
    free_string_vec(v); draken_free(r.data); draken_free(r.validity);
    if (r.owns_selection) draken_free((void*)r.selection);
}
void test_soundex_dict_shape_preserved() {
    // 2 uniques, 5 logical rows → dict shape must survive (data_length == 2).
    const char* uniq[] = {"Smith", "Jones"};
    uint32_t codes[] = {0, 1, 0, 1, 1};
    DrakenVector* v = make_string_vec(uniq, 2, codes, 5, /*sel_identity=*/0, DRAKEN_VARCHAR);
    const DrakenVector* args[1] = {v};
    VecResult r = draken_soundex(nullptr, args, 1);
    assert(!is_error(r) && r.length == 5 && r.data_length == 2);
    const char* exp[] = {"S530", "J520", "S530", "J520", "J520"};
    for (uint32_t i = 0; i < 5; ++i) assert(res_row(r, i) == exp[i]);
    free_string_vec(v); draken_free(r.data); draken_free(r.validity);
    if (r.owns_selection) draken_free((void*)r.selection);
}
void test_soundex_constant_shape_preserved() {
    DrakenVector* v = make_string_constant("Robert", 4, DRAKEN_VARCHAR);
    const DrakenVector* args[1] = {v};
    VecResult r = draken_soundex(nullptr, args, 1);
    assert(!is_error(r) && r.length == 4 && r.data_length == 1);
    for (uint32_t i = 0; i < 4; ++i) assert(res_row(r, i) == "R163");
    free_string_vec(v); draken_free(r.data); draken_free(r.validity);
    if (r.owns_selection) draken_free((void*)r.selection);
}

// --- REPLACE ---------------------------------------------------------------
void run_replace(const char* hay, const char* srch, const char* rep, const char* expect) {
    DrakenVector* h = make_string_dense(&hay, 1, DRAKEN_VARCHAR);
    DrakenVector* s = make_string_constant(srch, 1, DRAKEN_VARCHAR);
    DrakenVector* p = make_string_constant(rep, 1, DRAKEN_VARCHAR);
    const DrakenVector* args[3] = {h, s, p};
    VecResult r = draken_replace(nullptr, args, 3);
    assert(!is_error(r) && r.type == DRAKEN_VARCHAR && r.length == 1);
    assert(res_row(r, 0) == std::string(expect));
    free_string_vec(h); free_string_vec(s); free_string_vec(p);
    draken_free(r.data); draken_free(r.validity);
    if (r.owns_selection) draken_free((void*)r.selection);
}
void test_replace_multi_occurrence() { run_replace("hello world", "o", "0", "hell0 w0rld"); }
void test_replace_overlap_avoidance() { run_replace("aaaa", "aa", "b", "bb"); }       // non-overlapping
void test_replace_no_match() { run_replace("abc", "x", "yy", "abc"); }
void test_replace_empty_search() { run_replace("abc", "", "yy", "abc"); }              // no-op
void test_replace_shrink() { run_replace("mississippi", "ss", "S", "miSiSippi"); }     // 2->1 per hit
void test_replace_growth_over_inline() {
    // Output exceeds STR_INLINE_MAX (12) → exercises the result arena path.
    run_replace("grow", "o", "OOOOOOOOOOOO", "grOOOOOOOOOOOOw");   // 2 + 12 + 1 = 15 bytes
}
void test_replace_dict_shape_preserved() {
    const char* uniq[] = {"aXa", "bXb"};
    uint32_t codes[] = {0, 1, 0};
    DrakenVector* h = make_string_vec(uniq, 2, codes, 3, /*sel_identity=*/0, DRAKEN_VARCHAR);
    DrakenVector* s = make_string_constant("X", 3, DRAKEN_VARCHAR);
    DrakenVector* p = make_string_constant("--", 3, DRAKEN_VARCHAR);
    const DrakenVector* args[3] = {h, s, p};
    VecResult r = draken_replace(nullptr, args, 3);
    assert(!is_error(r) && r.length == 3 && r.data_length == 2);
    const char* exp[] = {"a--a", "b--b", "a--a"};
    for (uint32_t i = 0; i < 3; ++i) assert(res_row(r, i) == exp[i]);
    free_string_vec(h); free_string_vec(s); free_string_vec(p);
    draken_free(r.data); draken_free(r.validity);
    if (r.owns_selection) draken_free((void*)r.selection);
}
void test_replace_nonscalar_search_fails_loud() {
    // A per-row (dict) search must be rejected — REPLACE needs scalar literals.
    const char* uniq[] = {"aa", "bb"};
    uint32_t codes[] = {0, 1};
    const char* hvals[] = {"aabb", "aabb"};
    DrakenVector* h = make_string_dense(hvals, 2, DRAKEN_VARCHAR);
    DrakenVector* s = make_string_vec(uniq, 2, codes, 2, /*sel_identity=*/0, DRAKEN_VARCHAR);
    DrakenVector* p = make_string_constant("X", 2, DRAKEN_VARCHAR);
    const DrakenVector* args[3] = {h, s, p};
    VecResult r = draken_replace(nullptr, args, 3);
    assert(is_error(r));
    free_string_vec(h); free_string_vec(s); free_string_vec(p);
}

// --- REVERSE ---------------------------------------------------------------
// VARCHAR/VARBINARY reverse BYTES; NVARCHAR reverses CODEPOINTS (multibyte runs
// stay intact). Length-preserving and shape-preserving.
void test_reverse_ascii_bytes() {
    const char* vals[] = {"hello", "abc", "", "x", "Racecar"};
    DrakenVector* v = make_string_dense(vals, 5, DRAKEN_VARCHAR);
    const DrakenVector* args[1] = {v};
    VecResult r = draken_reverse(nullptr, args, 1);
    assert(!is_error(r) && r.type == DRAKEN_VARCHAR && r.length == 5);
    const char* exp[] = {"olleh", "cba", "", "x", "racecaR"};
    for (uint32_t i = 0; i < 5; ++i) assert(res_row(r, i) == exp[i]);
    free_string_vec(v); draken_free(r.data); draken_free(r.validity);
    if (r.owns_selection) draken_free((void*)r.selection);
}
void test_reverse_long_over_inline() {
    // > STR_INLINE_MAX (12) forces the result arena path; length is preserved.
    const char* vals[] = {"abcdefghijklmnop"};   // 16 bytes
    DrakenVector* v = make_string_dense(vals, 1, DRAKEN_VARCHAR);
    const DrakenVector* args[1] = {v};
    VecResult r = draken_reverse(nullptr, args, 1);
    assert(!is_error(r) && res_row(r, 0) == "ponmlkjihgfedcba");
    free_string_vec(v); draken_free(r.data); draken_free(r.validity);
    if (r.owns_selection) draken_free((void*)r.selection);
}
void test_reverse_nvarchar_codepoints() {
    // é = C3 A9 (2 bytes), 😀 = F0 9F 98 80 (4 bytes), 日本語 = 3×3 bytes. The
    // codepoint SEQUENCE reverses; each codepoint's bytes stay intact.
    const char* vals[] = {"h\xC3\xA9llo", "a\xF0\x9F\x98\x80""b", "\xE6\x97\xA5\xE6\x9C\xAC\xE8\xAA\x9E"};
    const char* exp[]  = {"oll\xC3\xA9h", "b\xF0\x9F\x98\x80""a", "\xE8\xAA\x9E\xE6\x9C\xAC\xE6\x97\xA5"};
    DrakenVector* v = make_string_dense(vals, 3, DRAKEN_NVARCHAR);
    const DrakenVector* args[1] = {v};
    VecResult r = draken_reverse(nullptr, args, 1);
    assert(!is_error(r) && r.type == DRAKEN_NVARCHAR && r.length == 3);
    for (uint32_t i = 0; i < 3; ++i) assert(res_row(r, i) == exp[i]);
    free_string_vec(v); draken_free(r.data); draken_free(r.validity);
    if (r.owns_selection) draken_free((void*)r.selection);
}
void test_reverse_varbinary() {
    const char* vals[] = {"\x00\x01\x02", "raw"};
    DrakenVector* v = make_string_dense(vals, 2, DRAKEN_VARBINARY);
    const DrakenVector* args[1] = {v};
    VecResult r = draken_reverse(nullptr, args, 1);
    assert(!is_error(r) && r.type == DRAKEN_VARBINARY);
    // NOTE: "\x00\x01\x02" as a C string literal is length 0 (leading NUL) to the
    // make helper's strlen — so it round-trips as empty; "raw" -> "war".
    assert(res_row(r, 1) == "war");
    free_string_vec(v); draken_free(r.data); draken_free(r.validity);
    if (r.owns_selection) draken_free((void*)r.selection);
}
void test_reverse_dict_shape_preserved() {
    const char* uniq[] = {"abc", "wxyz"};
    uint32_t codes[] = {0, 1, 0, 1, 1};
    DrakenVector* v = make_string_vec(uniq, 2, codes, 5, /*sel_identity=*/0, DRAKEN_VARCHAR);
    const DrakenVector* args[1] = {v};
    VecResult r = draken_reverse(nullptr, args, 1);
    assert(!is_error(r) && r.length == 5 && r.data_length == 2);
    const char* exp[] = {"cba", "zyxw", "cba", "zyxw", "zyxw"};
    for (uint32_t i = 0; i < 5; ++i) assert(res_row(r, i) == exp[i]);
    free_string_vec(v); draken_free(r.data); draken_free(r.validity);
    if (r.owns_selection) draken_free((void*)r.selection);
}
void test_reverse_constant_shape_preserved() {
    DrakenVector* v = make_string_constant("stressed", 4, DRAKEN_VARCHAR);
    const DrakenVector* args[1] = {v};
    VecResult r = draken_reverse(nullptr, args, 1);
    assert(!is_error(r) && r.length == 4 && r.data_length == 1);
    for (uint32_t i = 0; i < 4; ++i) assert(res_row(r, i) == "desserts");
    free_string_vec(v); draken_free(r.data); draken_free(r.validity);
    if (r.owns_selection) draken_free((void*)r.selection);
}

// --- INITCAP ---------------------------------------------------------------
// ASCII title-case: first alnum of each word upper, rest lower. Word boundary =
// any non-alphanumeric byte. VARCHAR/VARBINARY only; NVARCHAR fails loud.
void test_initcap_word_boundaries() {
    const char* vals[] = {
        "the quick-brown fox",   // spaces + hyphen boundaries
        "HELLO WORLD",           // downcase the tail of each word
        "MiXeD cAsE",
        "one,two;three",         // punctuation boundaries
        "9to5 foo",              // digit is word-interior: '9to5' -> first LETTER not capped
        "under_score",           // underscore is a boundary (non-alnum)
        ""                       // empty
    };
    const char* exp[] = {
        "The Quick-Brown Fox",
        "Hello World",
        "Mixed Case",
        "One,Two;Three",
        "9to5 Foo",
        "Under_Score",
        ""
    };
    DrakenVector* v = make_string_dense(vals, 7, DRAKEN_VARCHAR);
    const DrakenVector* args[1] = {v};
    VecResult r = draken_initcap(nullptr, args, 1);
    assert(!is_error(r) && r.type == DRAKEN_VARCHAR && r.length == 7);
    for (uint32_t i = 0; i < 7; ++i) assert(res_row(r, i) == exp[i]);
    free_string_vec(v); draken_free(r.data); draken_free(r.validity);
    if (r.owns_selection) draken_free((void*)r.selection);
}
void test_initcap_long_over_inline() {
    const char* vals[] = {"multiple longer words here"};   // > 12 bytes
    DrakenVector* v = make_string_dense(vals, 1, DRAKEN_VARCHAR);
    const DrakenVector* args[1] = {v};
    VecResult r = draken_initcap(nullptr, args, 1);
    assert(!is_error(r) && res_row(r, 0) == "Multiple Longer Words Here");
    free_string_vec(v); draken_free(r.data); draken_free(r.validity);
    if (r.owns_selection) draken_free((void*)r.selection);
}
void test_initcap_dict_shape_preserved() {
    const char* uniq[] = {"hello world", "FOO bar"};
    uint32_t codes[] = {0, 1, 0};
    DrakenVector* v = make_string_vec(uniq, 2, codes, 3, /*sel_identity=*/0, DRAKEN_VARCHAR);
    const DrakenVector* args[1] = {v};
    VecResult r = draken_initcap(nullptr, args, 1);
    assert(!is_error(r) && r.length == 3 && r.data_length == 2);
    const char* exp[] = {"Hello World", "Foo Bar", "Hello World"};
    for (uint32_t i = 0; i < 3; ++i) assert(res_row(r, i) == exp[i]);
    free_string_vec(v); draken_free(r.data); draken_free(r.validity);
    if (r.owns_selection) draken_free((void*)r.selection);
}
void test_initcap_nvarchar_fails_loud() {
    // NVARCHAR case mapping is not implemented natively — must return an error
    // sentinel, matching draken_upper/lower's NVARCHAR contract.
    const char* vals[] = {"h\xC3\xA9llo"};
    DrakenVector* v = make_string_dense(vals, 1, DRAKEN_NVARCHAR);
    const DrakenVector* args[1] = {v};
    VecResult r = draken_initcap(nullptr, args, 1);
    assert(is_error(r));
    free_string_vec(v);
}

// --- LPAD / RPAD -----------------------------------------------------------
// Pad a string to `width` units with a tiled `fill`, or truncate to the leftmost
// `width` units when longer. Width/tiling/truncation are BYTES for VARCHAR/
// VARBINARY, CODEPOINTS for NVARCHAR (multibyte never split). Shape-preserving.
extern "C" {
VecResult draken_lpad(void* ctx, const DrakenVector* const* args, uint32_t nargs);
VecResult draken_rpad(void* ctx, const DrakenVector* const* args, uint32_t nargs);
}

// Run LPAD/RPAD over a dense single-value string with scalar width/fill and check
// the padded output. `type` selects byte vs codepoint semantics.
void run_pad(bool is_lpad, const char* s, int64_t width, const char* fill,
             const char* expected, DrakenType type) {
    const char* sv[1] = {s};
    DrakenVector* v = make_string_dense(sv, 1, type);
    DrakenVector* w = create_int64_constant_vector(width, 1);
    DrakenVector* f = make_string_constant(fill, 1, type);
    const DrakenVector* args[3] = {v, w, f};
    VecResult r = is_lpad ? draken_lpad(nullptr, args, 3)
                          : draken_rpad(nullptr, args, 3);
    assert(!is_error(r) && r.type == type && r.length == 1);
    assert(res_row(r, 0) == std::string(expected));
    free_string_vec(v); free_vector(w); free_string_vec(f);
    draken_free(r.data); draken_free(r.validity);
    if (r.owns_selection) draken_free((void*)r.selection);
}

void test_lpad_basic()          { run_pad(true,  "abc", 5, "*",  "**abc",  DRAKEN_VARCHAR); }
void test_rpad_basic()          { run_pad(false, "abc", 5, "*",  "abc**",  DRAKEN_VARCHAR); }
void test_lpad_exact_noop()     { run_pad(true,  "abc", 3, "*",  "abc",    DRAKEN_VARCHAR); }
void test_lpad_truncate()       { run_pad(true,  "abcdef", 3, "*", "abc",  DRAKEN_VARCHAR); }  // keep leftmost
void test_rpad_truncate()       { run_pad(false, "abcdef", 3, "*", "abc",  DRAKEN_VARCHAR); }  // keep leftmost
void test_lpad_zero_width()     { run_pad(true,  "abc", 0, "*",  "",       DRAKEN_VARCHAR); }
void test_lpad_negative_width() { run_pad(true,  "abc", -4, "*", "",       DRAKEN_VARCHAR); }
void test_lpad_multichar_tile() { run_pad(true,  "x", 5, "ab",  "ababx",   DRAKEN_VARCHAR); }
void test_rpad_multichar_tile() { run_pad(false, "x", 5, "ab",  "xabab",   DRAKEN_VARCHAR); }
void test_lpad_partial_tile()   { run_pad(true,  "x", 6, "ab",  "ababax",  DRAKEN_VARCHAR); }  // partial 'a' tail
void test_lpad_empty_fill_pad() { run_pad(true,  "ab", 5, "",   "ab",      DRAKEN_VARCHAR); }  // no fill → unchanged
void test_lpad_empty_fill_trunc(){ run_pad(true, "abcdef", 3, "", "abc",   DRAKEN_VARCHAR); }  // truncate, empty fill fine
void test_lpad_long_over_inline() {
    // Output > STR_INLINE_MAX (12) forces the result arena path.
    run_pad(true, "abc", 20, "-", "-----------------abc", DRAKEN_VARCHAR);   // 17 pad + 3 = 20
}
void test_lpad_nvarchar_trunc_no_split() {
    // 'αβγδ' = 4 codepoints (2 bytes each). Truncate to 2 codepoints → 'αβ',
    // NEVER a mid-codepoint byte cut.
    run_pad(true, "\xCE\xB1\xCE\xB2\xCE\xB3\xCE\xB4", 2, "x",
            "\xCE\xB1\xCE\xB2", DRAKEN_NVARCHAR);
}
void test_lpad_nvarchar_multibyte_tile() {
    // 'α' (1 cp) padded left to 4 cp with fill 'βγ' (2 cp): tile 'βγβ' (partial
    // 'β' lands on a codepoint boundary) then the value → 'βγβα'.
    run_pad(true, "\xCE\xB1", 4, "\xCE\xB2\xCE\xB3",
            "\xCE\xB2\xCE\xB3\xCE\xB2\xCE\xB1", DRAKEN_NVARCHAR);
}
void test_rpad_nvarchar_multibyte_tile() {
    run_pad(false, "\xCE\xB1", 4, "\xCE\xB2\xCE\xB3",
            "\xCE\xB1\xCE\xB2\xCE\xB3\xCE\xB2", DRAKEN_NVARCHAR);
}
void test_lpad_varchar_byte_width() {
    // VARCHAR is byte-oriented: 'αβ' is 4 bytes, LPAD to width 5 bytes with 'z'
    // prepends exactly 1 byte → 'z' + 'αβ'.
    run_pad(true, "\xCE\xB1\xCE\xB2", 5, "z", "z\xCE\xB1\xCE\xB2", DRAKEN_VARCHAR);
}
void test_lpad_dict_shape_preserved() {
    const char* uniq[] = {"ab", "cdef"};
    uint32_t codes[] = {0, 1, 0, 1, 1};
    DrakenVector* v = make_string_vec(uniq, 2, codes, 5, /*sel_identity=*/0, DRAKEN_VARCHAR);
    DrakenVector* w = create_int64_constant_vector(5, 5);
    DrakenVector* f = make_string_constant("-", 5, DRAKEN_VARCHAR);
    const DrakenVector* args[3] = {v, w, f};
    VecResult r = draken_lpad(nullptr, args, 3);
    assert(!is_error(r) && r.length == 5 && r.data_length == 2);   // dict shape survives
    const char* exp[] = {"---ab", "-cdef", "---ab", "-cdef", "-cdef"};
    for (uint32_t i = 0; i < 5; ++i) assert(res_row(r, i) == exp[i]);
    free_string_vec(v); free_vector(w); free_string_vec(f);
    draken_free(r.data); draken_free(r.validity);
    if (r.owns_selection) draken_free((void*)r.selection);
}
void test_rpad_constant_shape_preserved() {
    DrakenVector* v = make_string_constant("hi", 4, DRAKEN_VARCHAR);
    DrakenVector* w = create_int64_constant_vector(4, 4);
    DrakenVector* f = make_string_constant(".", 4, DRAKEN_VARCHAR);
    const DrakenVector* args[3] = {v, w, f};
    VecResult r = draken_rpad(nullptr, args, 3);
    assert(!is_error(r) && r.length == 4 && r.data_length == 1);   // constant shape survives
    for (uint32_t i = 0; i < 4; ++i) assert(res_row(r, i) == "hi..");
    free_string_vec(v); free_vector(w); free_string_vec(f);
    draken_free(r.data); draken_free(r.validity);
    if (r.owns_selection) draken_free((void*)r.selection);
}
void test_lpad_null_row_preserved() {
    // A NULL string ROW must stay NULL (carried by preserve_shape), independent of
    // padding. Row 1 is null.
    const char* uniq[] = {"ab", "cd"};
    uint32_t codes[] = {0, 1};
    DrakenVector* v = make_string_vec(uniq, 2, codes, 2, /*sel_identity=*/0, DRAKEN_VARCHAR);
    uint8_t valid[] = {1, 0};
    set_validity(v, valid, 2);
    DrakenVector* w = create_int64_constant_vector(4, 2);
    DrakenVector* f = make_string_constant("*", 2, DRAKEN_VARCHAR);
    const DrakenVector* args[3] = {v, w, f};
    VecResult r = draken_lpad(nullptr, args, 3);
    assert(!is_error(r) && r.length == 2);
    assert(!res_null(r, 0) && res_row(r, 0) == "**ab");
    assert(res_null(r, 1));
    free_string_vec(v); free_vector(w); free_string_vec(f);
    draken_free(r.data); draken_free(r.validity);
    if (r.owns_selection) draken_free((void*)r.selection);
}
void test_lpad_bad_arity_fails_loud() {
    const char* sv[1] = {"abc"};
    DrakenVector* v = make_string_dense(sv, 1, DRAKEN_VARCHAR);
    const DrakenVector* args[1] = {v};
    VecResult r = draken_lpad(nullptr, args, 1);   // needs 3 args
    assert(is_error(r));
    free_string_vec(v);
}


void test_draken_bitwise_or() { int64_t l[] = {5}, r[] = {3}; DrakenVector* lv = create_int64_vector(l, 1); DrakenVector* rv = create_int64_vector(r, 1); VecResult res = draken_bitwise_or(nullptr, lv, rv); assert(is_error(res)); free_vector(lv); free_vector(rv); }
void test_draken_bitwise_and() { int64_t l[] = {7}, r[] = {3}; DrakenVector* lv = create_int64_vector(l, 1); DrakenVector* rv = create_int64_vector(r, 1); VecResult res = draken_bitwise_and(nullptr, lv, rv); assert(is_error(res)); free_vector(lv); free_vector(rv); }
void test_draken_bitwise_xor() { int64_t l[] = {5}, r[] = {3}; DrakenVector* lv = create_int64_vector(l, 1); DrakenVector* rv = create_int64_vector(r, 1); VecResult res = draken_bitwise_xor(nullptr, lv, rv); assert(is_error(res)); free_vector(lv); free_vector(rv); }
void test_draken_bitwise_shift_left() { int64_t l[] = {1}, r[] = {1}; DrakenVector* lv = create_int64_vector(l, 1); DrakenVector* rv = create_int64_vector(r, 1); VecResult res = draken_bitwise_shift_left(nullptr, lv, rv); assert(is_error(res)); free_vector(lv); free_vector(rv); }
void test_draken_bitwise_shift_right() { int64_t l[] = {2}, r[] = {1}; DrakenVector* lv = create_int64_vector(l, 1); DrakenVector* rv = create_int64_vector(r, 1); VecResult res = draken_bitwise_shift_right(nullptr, lv, rv); assert(is_error(res)); free_vector(lv); free_vector(rv); }

// Phase 9c: these casts are now REAL — value-checked, not is_error.
void test_draken_cast_int64_to_float64() { int64_t d[] = {1, 2, 3}; double e[] = {1.0, 2.0, 3.0}; DrakenVector* v = create_int64_vector(d, 3); VecResult r = draken_cast_int64_to_float64(nullptr, v); assert(!is_error(r) && vectors_equal_float64(r, e, 3)); free_vector(v); draken_free(r.data); draken_free(r.validity); }
void test_draken_cast_float64_to_int64() { double d[] = {1.5, 2.7, 3.2}; int64_t e[] = {1, 2, 3}; DrakenVector* v = create_float64_vector(d, 3); VecResult r = draken_cast_float64_to_int64(nullptr, v); assert(!is_error(r) && vectors_equal_int64(r, e, 3)); free_vector(v); draken_free(r.data); draken_free(r.validity); }
void test_draken_cast_int64_to_bool() { int64_t d[] = {0, 1, 5}; uint8_t e[] = {0, 1, 1}; DrakenVector* v = create_int64_vector(d, 3); VecResult r = draken_cast_int64_to_bool(nullptr, v); assert(!is_error(r) && vectors_equal_bool(r, e, 3)); free_vector(v); draken_free(r.data); draken_free(r.validity); }
void test_draken_cast_bool_to_int64() { uint8_t d[] = {0, 1, 1}; int64_t e[] = {0, 1, 1}; DrakenVector* v = create_bool_vector(d, 3); VecResult r = draken_cast_bool_to_int64(nullptr, v); assert(!is_error(r) && vectors_equal_int64(r, e, 3)); free_vector(v); draken_free(r.data); draken_free(r.validity); }
void test_draken_cast_float64_to_bool() { double d[] = {0.0, 1.5, 0.0}; uint8_t e[] = {0, 1, 0}; DrakenVector* v = create_float64_vector(d, 3); VecResult r = draken_cast_float64_to_bool(nullptr, v); assert(!is_error(r) && vectors_equal_bool(r, e, 3)); free_vector(v); draken_free(r.data); draken_free(r.validity); }
void test_draken_cast_bool_to_float64() { uint8_t d[] = {0, 1, 1}; double e[] = {0.0, 1.0, 1.0}; DrakenVector* v = create_bool_vector(d, 3); VecResult r = draken_cast_bool_to_float64(nullptr, v); assert(!is_error(r) && vectors_equal_float64(r, e, 3)); free_vector(v); draken_free(r.data); draken_free(r.validity); }

void test_draken_cast_to_float64() { int64_t d[] = {1, 2, 3}; double e[] = {1.0, 2.0, 3.0}; DrakenVector* v = create_int64_vector(d, 3); VecResult r = draken_cast_to_float64(nullptr, v); assert(!is_error(r) && vectors_equal_float64(r, e, 3)); free_vector(v); draken_free(r.data); draken_free(r.validity); }
void test_draken_cast_to_int64() { double d[] = {1.5, 2.7, 3.2}; int64_t e[] = {1, 2, 3}; DrakenVector* v = create_float64_vector(d, 3); VecResult r = draken_cast_to_int64(nullptr, v); assert(!is_error(r) && vectors_equal_int64(r, e, 3)); free_vector(v); draken_free(r.data); draken_free(r.validity); }
void test_draken_cast_to_bool() { int64_t d[] = {0, 1, 5}; uint8_t e[] = {0, 1, 1}; DrakenVector* v = create_int64_vector(d, 3); VecResult r = draken_cast_to_bool(nullptr, v); assert(!is_error(r) && vectors_equal_bool(r, e, 3)); free_vector(v); draken_free(r.data); draken_free(r.validity); }
// draken_cast_identity returns a BORROWED view of the input (result.data == v->data,
// owns_selection=false) — the caller wraps it; it does NOT own the buffers. So only
// free_vector(v) frees them; a separate draken_free(r.data) would double-free (aliases
// v->data). The double free was masked while mimalloc was linked; the system allocator
// aborts on it.
void test_draken_cast_identity() { double d[] = {1.5, 2.5, 3.5}; DrakenVector* v = create_float64_vector(d, 3); VecResult r = draken_cast_identity(nullptr, v); assert(!is_error(r) && r.data == v->data); free_vector(v); }

// Phase 9c: string-output casts are now REAL — assert VARCHAR result, free block.
void test_draken_cast_int64_to_string() { int64_t d[] = {1}; DrakenVector* v = create_int64_vector(d, 1); VecResult r = draken_cast_int64_to_string(nullptr, v); assert(!is_error(r) && r.type == DRAKEN_VARCHAR && r.length == 1); free_vector(v); draken_free(r.data); }
void test_draken_cast_int64_to_timestamp() { int64_t d[] = {1000000}; DrakenVector* v = create_int64_vector(d, 1); VecResult r = draken_cast_int64_to_timestamp(nullptr, v); assert(!is_error(r) && r.type == DRAKEN_TIMESTAMP64 && r.ts_unit == 2); free_vector(v); draken_free(r.data); draken_free(r.validity); }
void test_draken_cast_bool_to_string() { uint8_t d[] = {0}; DrakenVector* v = create_bool_vector(d, 1); VecResult r = draken_cast_bool_to_string(nullptr, v); assert(!is_error(r) && r.type == DRAKEN_VARCHAR && r.length == 1); free_vector(v); draken_free(r.data); }
// Phase 9c: float64→string is now REAL (Ryu) — assert VARCHAR result, free block.
void test_draken_cast_float64_to_string() { double d[] = {1.5}; DrakenVector* v = create_float64_vector(d, 1); VecResult r = draken_cast_float64_to_string(nullptr, v); assert(!is_error(r) && r.type == DRAKEN_VARCHAR && r.length == 1); free_vector(v); draken_free(r.data); }

// test_draken_cast_to_array: defined with the direct-coverage tests below (it needs
// those helpers).
void test_draken_string_concat() { DrakenVector* l = static_cast<DrakenVector*>(malloc(sizeof(DrakenVector))); DrakenVector* r = static_cast<DrakenVector*>(malloc(sizeof(DrakenVector))); memset(l, 0, sizeof(DrakenVector)); memset(r, 0, sizeof(DrakenVector)); VecResult res = draken_string_concat(nullptr, l, r); free(l); free(r); }
void test_draken_temporal_interval_op() { int64_t d[] = {0}; DrakenVector* l = create_int64_vector(d, 1); DrakenVector* r = create_int64_vector(d, 1); VecResult res = draken_temporal_interval_op(nullptr, l, r); free_vector(l); free_vector(r); }
void test_draken_date_minus_date() { DrakenVector* l = static_cast<DrakenVector*>(malloc(sizeof(DrakenVector))); DrakenVector* r = static_cast<DrakenVector*>(malloc(sizeof(DrakenVector))); memset(l, 0, sizeof(DrakenVector)); memset(r, 0, sizeof(DrakenVector)); l->type = r->type = DRAKEN_DATE32; VecResult res = draken_date_minus_date(nullptr, l, r); free(l); free(r); }
void test_draken_interval_interval_op() { int64_t d[] = {0}; DrakenVector* l = create_int64_vector(d, 1); DrakenVector* r = create_int64_vector(d, 1); VecResult res = draken_interval_interval_op(nullptr, l, r); free_vector(l); free_vector(r); }
// Extraction kernels take every bind-time parameter in extraction_ctx and ignore
// the ABI's `key` operand. An INT64 operand is not a document/string column, so
// each must FAIL LOUD (error sentinel), never silently produce a vector.
// Float -> integer casts judge only slots a valid row reads: a dictionary entry
// no row references (here NaN, left behind by a filter) must not raise.
static DrakenVector* create_float64_dict_vector(const double* values, uint32_t data_length,
                                                const uint32_t* codes, uint32_t length) {
    auto* vec = static_cast<DrakenVector*>(malloc(sizeof(DrakenVector)));
    auto* vec_data = static_cast<double*>(malloc(data_length * sizeof(double)));
    auto* selection = static_cast<uint32_t*>(malloc(length * sizeof(uint32_t)));
    memcpy(vec_data, values, data_length * sizeof(double));
    memcpy(selection, codes, length * sizeof(uint32_t));
    vec->data = vec_data; vec->selection = selection; vec->data_length = data_length;
    vec->length = length; vec->validity = nullptr; vec->type = DRAKEN_FLOAT64; vec->flags = 0;
    return vec;
}

void test_cast_float_to_int_skips_dead_slots() {
    const double vals[] = {1.5, NAN, 2.5};
    const uint32_t dead[] = {0, 2, 0, 2};   // NaN entry unreferenced
    const uint32_t live[] = {0, 1, 2, 0};   // NaN entry read by row 1
    VecResult (*casts[])(void*, const DrakenVector*) = {
        draken_cast_float64_to_int64, draken_cast_float_to_int32, draken_cast_float_to_uint16};
    for (auto cast : casts) {
        DrakenVector* v = create_float64_dict_vector(vals, 3, dead, 4);
        VecResult r = cast(nullptr, v);
        assert(!is_error(r));
        draken_free(r.data); draken_free(r.validity); free_vector(v);
        v = create_float64_dict_vector(vals, 3, live, 4);
        assert(is_error(cast(nullptr, v)));
        free_vector(v);
    }
}

// IP_TRUNC reads its scalar prefix from LOGICAL row 0; validity is per logical
// row, so a permuted prefix vector must test bit 0, not bit selection[0].
void test_ip_trunc_prefix_null_bit_is_logical() {
    const uint32_t addr_vals[] = {0xC0A80105u};   // 192.168.1.5
    auto* addr = static_cast<DrakenVector*>(malloc(sizeof(DrakenVector)));
    auto* ad = static_cast<uint32_t*>(malloc(sizeof(uint32_t)));
    auto* asel = static_cast<uint32_t*>(malloc(sizeof(uint32_t)));
    ad[0] = addr_vals[0]; asel[0] = 0;
    addr->data = ad; addr->selection = asel; addr->data_length = 1; addr->length = 1;
    addr->validity = nullptr; addr->type = DRAKEN_UINT32; addr->flags = 0;

    // Row 0 reads slot 2 (24). Old code tested validity bit 2 (= row 2) instead.
    const int64_t pvals[] = {0, 0, 24};
    const uint32_t psel[] = {2, 0, 1};
    DrakenVector* pfx = create_int64_dict_vector(pvals, 3, psel, 3);
    pfx->validity = static_cast<uint8_t*>(malloc(8));
    memset(pfx->validity, 0, 8);
    pfx->validity[0] = 0x03;   // rows 0,1 valid; row 2 NULL
    const DrakenVector* args[] = {addr, pfx};
    VecResult r = draken_ip_trunc(nullptr, args, 2);
    assert(!is_error(r));
    assert(static_cast<const uint32_t*>(r.data)[0] == 0xC0A80100u);
    draken_free(r.data); draken_free(r.validity);

    pfx->validity[0] = 0x06;   // row 0 NULL (row 2 valid): must refuse, not use 24
    assert(is_error(draken_ip_trunc(nullptr, args, 2)));
    free_vector(pfx); free_vector(addr);
}

// (double)UINT64_MAX rounds to 2^64: the cast must still refuse exactly 2^64.
void test_cast_float_to_uint64_rejects_two_pow_64() {
    const double d[] = {18446744073709551616.0};
    DrakenVector* v = create_float64_vector(d, 1);
    assert(is_error(draken_cast_float_to_uint64(nullptr, v)));
    free_vector(v);
}

static void assert_extr_rejects_int64(VecResult (*fn)(void*, const DrakenVector*, const DrakenVector*),
                                      int32_t sub_op) {
    int64_t d[] = {1};
    DrakenVector* v = create_int64_vector(d, 1);
    extraction_ctx* ctx = kernel_alloc_extraction_ctx(static_cast<uint16_t>(sub_op), "a", 1, 0);
    assert(ctx != nullptr && "extraction ctx allocation must succeed");
    VecResult r = fn(ctx, v, nullptr);
    assert(r.data == nullptr && "extraction kernel must reject a non-string operand");
    free(ctx);
    free_vector(v);
}
void test_draken_map_access_string() { assert_extr_rejects_int64(draken_map_access_string, 1); }
void test_draken_json_extract() { assert_extr_rejects_int64(draken_json_extract, 4); }
// draken_array_map_access is real, but it cannot be driven from here: it needs the
// ARRAY's child vector, which the VM resolves per morsel from the column owner
// (BC_C_NATIVE_CHILD). What IS checkable at the ABI is that it refuses rather than
// guesses when its preconditions are unmet — null ctx, wrong operand type, or a
// missing child are all loud failures, never a silent empty result.
void test_draken_array_map_access() {
    int64_t d[] = {1};
    DrakenVector* v = create_int64_vector(d, 1);
    VecResult r = draken_array_map_access(nullptr, v, nullptr);
    assert(r.data == nullptr && "ARRAY subscript must reject a null ctx");
    extraction_ctx* ctx = kernel_alloc_extraction_ctx(2 /* BC_EXTR_MAP_ARRAY */, nullptr, 0, 0);
    assert(ctx != nullptr && "extraction ctx allocation must succeed");
    r = draken_array_map_access(ctx, v, nullptr);
    assert(r.data == nullptr && "ARRAY subscript must reject a non-ARRAY operand");
    free(ctx);
    free_vector(v);
}

// P9.0 registry honesty: the kernel registry must contain ONLY real, nogil,
// byte-identical kernels. A registered stub is a trap — the binder marks it
// BC_INSTR_C_NATIVE and the executor dispatches an error sentinel. This guards
// against re-adding the stubs removed in P9.0, and confirms the real kernels stay.
void test_registry_honesty() {
    kernel_fn_t fn = nullptr; void* ctx = nullptr;
    // Removed in P9.0 — must NOT be registered until implemented real:
    const char* removed_stubs[] = {
        "draken_bitwise_or", "draken_bitwise_and", "draken_bitwise_xor",
        "draken_bitwise_shift_left", "draken_bitwise_shift_right",
        "draken_string_concat",
        "draken_temporal_interval_op", "draken_date_minus_date",
        "draken_interval_interval_op",
        // Removed 2026-12-24: bodies that only returned "not yet implemented".
        "draken_cast_to_decimal", "draken_cast_to_vector",
        "draken_cast_to_varchar_with_length", "draken_cast_to_date",
    };
    for (const char* name : removed_stubs) {
        fn = nullptr; ctx = nullptr;
        assert(!kernel_registry_lookup(name, &fn, &ctx)
               && "P9.0: stub kernel must not be registered");
    }
    // Real kernels must remain reachable by name:
    const char* real_kernels[] = {
        "draken_binop",
        "draken_cast_int64_to_float64", "draken_cast_int64_to_string",
        "draken_cast_float64_to_string", "draken_cast_string_to_float64",
        "draken_cast_date32_to_timestamp", "draken_cast_timestamp_to_date32",
    };
    for (const char* name : real_kernels) {
        fn = nullptr; ctx = nullptr;
        assert(kernel_registry_lookup(name, &fn, &ctx) && fn != nullptr
               && "P9.0: real kernel must stay registered");
    }
    // NOTE: all three extraction kernels — draken_map_access_string, _json_extract
    // and _array_map_access — are real and dispatched by the nogil VM.
    // draken_pointer_extract was removed 2026-08-05 as unreachable (see the
    // extraction block in kernel_registry.cpp).
}

// P9.1a — unified binop dispatch (draken_binop), integer arithmetic core.
// Verifies D.6 widen-to-next-power result types, proven div/mod-by-zero→0,
// per-row null propagation, all three vector shapes, and that not-yet-covered
// combinations fail loud (no silent fallback). NOT wired into the executor.
void test_draken_binop_int_arith() {
    binary_op_ctx c_plus{1}, c_minus{2}, c_mul{3}, c_div{4}, c_mod{5}, c_idiv{6};

    // int8 + int8 → int16 (D.6)
    { int8_t l[]={10,20,30}, r[]={1,2,3}; int64_t e[]={11,22,33};
      auto* lv=create_int8_vector(l,3); auto* rv=create_int8_vector(r,3);
      VecResult res=draken_binop(&c_plus,lv,rv);
      assert(binop_equal(res,e,3,DRAKEN_INT16));
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // int16 * int16 → int32 (D.6)
    { int16_t l[]={100,200}, r[]={3,4}; int64_t e[]={300,800};
      auto* lv=create_int16_vector(l,2); auto* rv=create_int16_vector(r,2);
      VecResult res=draken_binop(&c_mul,lv,rv);
      assert(binop_equal(res,e,2,DRAKEN_INT32));
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // int32 - int32 → int64 (D.6)
    { int32_t l[]={5,9}, r[]={2,3}; int64_t e[]={3,6};
      auto* lv=create_int32_vector(l,2); auto* rv=create_int32_vector(r,2);
      VecResult res=draken_binop(&c_minus,lv,rv);
      assert(binop_equal(res,e,2,DRAKEN_INT64));
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // int64 + int64 → int64
    { int64_t l[]={1,2}, r[]={10,20}, e[]={11,22};
      auto* lv=create_int64_vector(l,2); auto* rv=create_int64_vector(r,2);
      VecResult res=draken_binop(&c_plus,lv,rv);
      assert(binop_equal(res,e,2,DRAKEN_INT64));
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // cross-width int8 + int32 → int64 (wider rank wins → next-power)
    { int8_t l[]={7}; int32_t r[]={100}; int64_t e[]={107};
      auto* lv=create_int8_vector(l,1); auto* rv=create_int32_vector(r,1);
      VecResult res=draken_binop(&c_plus,lv,rv);
      assert(binop_equal(res,e,1,DRAKEN_INT64));
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // INT_DIVIDE / MODULO (int16/int16 → int32); a zero divisor fails loud, never a silent 0
    { int16_t l[]={10}, r[]={3}; int64_t ediv[]={3}, emod[]={1};
      auto* lv=create_int16_vector(l,1); auto* rv=create_int16_vector(r,1);
      VecResult rd=draken_binop(&c_idiv,lv,rv); assert(binop_equal(rd,ediv,1,DRAKEN_INT32));
      VecResult rm=draken_binop(&c_mod ,lv,rv); assert(binop_equal(rm,emod,1,DRAKEN_INT32));
      free_vector(lv); free_vector(rv);
      draken_free(rd.data); draken_free(rd.validity); draken_free(rm.data); draken_free(rm.validity); }
    { int16_t l[]={10}, r[]={0};
      auto* lv=create_int16_vector(l,1); auto* rv=create_int16_vector(r,1);
      assert(is_error(draken_binop(&c_idiv,lv,rv)));
      assert(is_error(draken_binop(&c_mod ,lv,rv)));
      free_vector(lv); free_vector(rv); }

    // null propagation: int8 + int8, left row 1 NULL → result row 1 NULL
    { int8_t l[]={10,20,30}, r[]={1,2,3}; uint8_t lvalid[]={1,0,1};
      auto* lv=create_int8_vector(l,3); set_validity(lv,lvalid,3);
      auto* rv=create_int8_vector(r,3);
      VecResult res=draken_binop(&c_plus,lv,rv);
      assert(res.type==DRAKEN_INT16 && res.length==3);
      assert(!binop_row_null(res,0) && binop_row_null(res,1) && !binop_row_null(res,2));
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // constant shape: int64 constant(5) + int64 → broadcast
    { int64_t r[]={1,2,3}, e[]={6,7,8};
      auto* lv=create_int64_constant_vector(5,3); auto* rv=create_int64_vector(r,3);
      VecResult res=draken_binop(&c_plus,lv,rv);
      assert(binop_equal(res,e,3,DRAKEN_INT64));
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // dict shape: int64 dict {values=[100,200], codes=[0,1,0]} + constant(1)
    { int64_t vals[]={100,200}; uint32_t codes[]={0,1,0}; int64_t e[]={101,201,101};
      auto* lv=create_int64_dict_vector(vals,2,codes,3); auto* rv=create_int64_constant_vector(1,3);
      VecResult res=draken_binop(&c_plus,lv,rv);
      assert(binop_equal(res,e,3,DRAKEN_INT64));
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // still-deferred → loud error (no silent fallback): string-concat op (7) on ints.
    { binary_op_ctx c_concat{7}; int64_t l[]={6}, r[]={2};
      auto* lv=create_int64_vector(l,1); auto* rv=create_int64_vector(r,1);
      VecResult res=draken_binop(&c_concat,lv,rv); assert(is_error(res));
      free_vector(lv); free_vector(rv); }
    // (true DIVIDE, float, and bitwise are now COVERED — see the float/bitwise tests.)
}

// P9.1a-rest — draken_binop float paths: TRUE DIVIDE (any numeric → FLOAT64,
// IEEE x/0 → ±inf, matching DuckDB) and non-divide arithmetic with a FLOAT64
// operand → FLOAT64. FLOAT32-without-FLOAT64 stays deferred (loud error).
static double f64_at(const VecResult& r, uint32_t i) {
    return static_cast<const double*>(r.data)[r.selection[i]];
}
static float f32_at(const VecResult& r, uint32_t i) {
    return static_cast<const float*>(r.data)[r.selection[i]];
}
void test_draken_binop_float() {
    binary_op_ctx c_plus{1}, c_minus{2}, c_mul{3}, c_div{4}, c_mod{5};

    // int64 / int64 → FLOAT64 (true division: 7/2 = 3.5)
    { int64_t l[]={7,9}, r[]={2,4}; double e[]={3.5,2.25};
      auto* lv=create_int64_vector(l,2); auto* rv=create_int64_vector(r,2);
      VecResult res=draken_binop(&c_div,lv,rv);
      assert(vectors_equal_float64(res,e,2));
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // int8 / int8 → FLOAT64 (3/2 = 1.5) — fixes the live narrow-int divide bug
    { int8_t l[]={3}, r[]={2}; double e[]={1.5};
      auto* lv=create_int8_vector(l,1); auto* rv=create_int8_vector(r,1);
      VecResult res=draken_binop(&c_div,lv,rv);
      assert(vectors_equal_float64(res,e,1));
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // divide by zero → +inf (IEEE, matches DuckDB)
    { int64_t l[]={7}, r[]={0};
      auto* lv=create_int64_vector(l,1); auto* rv=create_int64_vector(r,1);
      VecResult res=draken_binop(&c_div,lv,rv);
      assert(!is_error(res) && res.type==DRAKEN_FLOAT64 && std::isinf(f64_at(res,0)) && f64_at(res,0) > 0);
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // float64 + float64 → FLOAT64
    { double l[]={1.5,2.5}, r[]={0.25,0.5}, e[]={1.75,3.0};
      auto* lv=create_float64_vector(l,2); auto* rv=create_float64_vector(r,2);
      VecResult res=draken_binop(&c_plus,lv,rv);
      assert(vectors_equal_float64(res,e,2));
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // int64 + float64 → FLOAT64 (mixed promotion)
    { int64_t l[]={3}; double r[]={1.5}, e[]={4.5};
      auto* lv=create_int64_vector(l,1); auto* rv=create_float64_vector(r,1);
      VecResult res=draken_binop(&c_plus,lv,rv);
      assert(vectors_equal_float64(res,e,1));
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // float64 * int8 → FLOAT64
    { double l[]={2.5}; int8_t r[]={3}; double e[]={7.5};
      auto* lv=create_float64_vector(l,1); auto* rv=create_int8_vector(r,1);
      VecResult res=draken_binop(&c_mul,lv,rv);
      assert(vectors_equal_float64(res,e,1));
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // float64 % float64 → FLOAT64 (fmod: 7.5 % 2.0 = 1.5)
    { double l[]={7.5}, r[]={2.0}, e[]={1.5};
      auto* lv=create_float64_vector(l,1); auto* rv=create_float64_vector(r,1);
      VecResult res=draken_binop(&c_mod,lv,rv);
      assert(vectors_equal_float64(res,e,1));
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // null propagation in the float path: float64 / float64, right row 1 NULL
    { double l[]={6.0,8.0}, r[]={2.0,4.0}; uint8_t rvalid[]={1,0};
      auto* lv=create_float64_vector(l,2); auto* rv=create_float64_vector(r,2); set_validity(rv,rvalid,2);
      VecResult res=draken_binop(&c_div,lv,rv);
      assert(res.type==DRAKEN_FLOAT64 && !binop_row_null(res,0) && binop_row_null(res,1));
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // constant shape: float64 constant(2.0) * int64 → FLOAT64 broadcast
    { int64_t r[]={1,2,3}; double e[]={2.0,4.0,6.0};
      auto* lv=create_int64_constant_vector(0,3); /* placeholder, replaced below */
      free_vector(lv);
      // build a FLOAT64 constant by hand
      auto* fv=static_cast<DrakenVector*>(malloc(sizeof(DrakenVector)));
      auto* fd=static_cast<double*>(malloc(sizeof(double))); fd[0]=2.0;
      auto* fsel=static_cast<uint32_t*>(malloc(3*sizeof(uint32_t))); for(int i=0;i<3;++i) fsel[i]=0;
      fv->data=fd; fv->selection=fsel; fv->data_length=1; fv->length=3; fv->validity=nullptr; fv->type=DRAKEN_FLOAT64; fv->flags=0;
      auto* rv=create_int64_vector(r,3);
      VecResult res=draken_binop(&c_mul,fv,rv);
      assert(vectors_equal_float64(res,e,3));
      free_vector(fv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // P9.1a-rest-2 — FLOAT32-preserving non-divide (DuckDB: FLOAT+FLOAT→FLOAT,
    // int+FLOAT→FLOAT, single precision; only a DOUBLE operand promotes).

    // float32 + float32 → FLOAT32
    { float l[]={1.5f}, r[]={2.5f};
      auto* lv=create_float32_vector(l,1); auto* rv=create_float32_vector(r,1);
      VecResult res=draken_binop(&c_plus,lv,rv);
      assert(!is_error(res) && res.type==DRAKEN_FLOAT32 && f32_at(res,0)==4.0f);
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // int8 + float32 → FLOAT32
    { int8_t l[]={3}; float r[]={1.5f};
      auto* lv=create_int8_vector(l,1); auto* rv=create_float32_vector(r,1);
      VecResult res=draken_binop(&c_plus,lv,rv);
      assert(!is_error(res) && res.type==DRAKEN_FLOAT32 && f32_at(res,0)==4.5f);
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // int64 + float32 at SINGLE precision: 16777217 rounds to its float32 rep (16777216)
    { int64_t l[]={16777217}; float r[]={0.0f};
      auto* lv=create_int64_vector(l,1); auto* rv=create_float32_vector(r,1);
      VecResult res=draken_binop(&c_plus,lv,rv);
      assert(!is_error(res) && res.type==DRAKEN_FLOAT32 && f32_at(res,0)==16777216.0f);
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // float32 % float32 → FLOAT32 (7.5 % 2.0 = 1.5)
    { float l[]={7.5f}, r[]={2.0f};
      auto* lv=create_float32_vector(l,1); auto* rv=create_float32_vector(r,1);
      VecResult res=draken_binop(&c_mod,lv,rv);
      assert(!is_error(res) && res.type==DRAKEN_FLOAT32 && f32_at(res,0)==1.5f);
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // float32 + float64 → FLOAT64 (any DOUBLE operand promotes)
    { float l[]={1.5f}; double r[]={2.5}, e[]={4.0};
      auto* lv=create_float32_vector(l,1); auto* rv=create_float64_vector(r,1);
      VecResult res=draken_binop(&c_plus,lv,rv);
      assert(vectors_equal_float64(res,e,1));
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // null propagation in the float32 path
    { float l[]={1.0f,2.0f}, r[]={10.0f,20.0f}; uint8_t lvalid[]={0,1};
      auto* lv=create_float32_vector(l,2); set_validity(lv,lvalid,2); auto* rv=create_float32_vector(r,2);
      VecResult res=draken_binop(&c_plus,lv,rv);
      assert(res.type==DRAKEN_FLOAT32 && binop_row_null(res,0) && !binop_row_null(res,1));
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // DECIMAL(int64) op INT64 → DECIMAL (S-A.3): the INT64 operand is a scale-0
    // decimal, so DECIMAL(5,s0)+INT64(2,s0)=DECIMAL(7,s0). Formerly deferred (loud
    // error, P9.1b); now handled by the same dec_* kernels — assert the real result.
    { int64_t l[]={5}, r[]={2}; auto* lv=create_decimal_vector(l,1); auto* rv=create_int64_vector(r,1);
      VecResult res=draken_binop(&c_plus,lv,rv);
      assert(!is_error(res) && res.type==DRAKEN_DECIMAL
             && static_cast<const int64_t*>(res.data)[res.selection[0]]==7);
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }
}

// P9.1b-1 — draken_binop DECIMAL×DECIMAL (int64-backed), scale-aware via dec_*.
// Scales come through ctx (left_scale, right_scale, result_scale). PostgreSQL
// scale rules (E.32): add/sub → max(sa,sb); mul → sa+sb; div → result_scale;
// mod → sa. Values hand-computed; result type must be DRAKEN_DECIMAL.
static int64_t dec_at(const VecResult& r, uint32_t i) {
    return static_cast<const int64_t*>(r.data)[r.selection[i]];
}
static __int128 dec128_at(const VecResult& r, uint32_t i) {
    return static_cast<const __int128*>(r.data)[r.selection[i]];
}
void test_draken_binop_decimal() {
    // a = [1.50, 3.00] scale 2 (150,300);  b = [2.5, 1.0] scale 1 (25,10)
    int64_t a[]={150,300}, b[]={25,10};

    // ADD (result scale 2): 1.50+2.50=4.00 → 400 ; 3.00+1.00=4.00 → 400
    { binary_op_ctx c{1,2,1,2};
      auto* lv=create_decimal_vector(a,2); auto* rv=create_decimal_vector(b,2);
      VecResult res=draken_binop(&c,lv,rv);
      assert(!is_error(res) && res.type==DRAKEN_DECIMAL && res.length==2
             && dec_at(res,0)==400 && dec_at(res,1)==400);
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // SUB (result scale 2): 1.50-2.50=-1.00 → -100 ; 3.00-1.00=2.00 → 200
    { binary_op_ctx c{2,2,1,2};
      auto* lv=create_decimal_vector(a,2); auto* rv=create_decimal_vector(b,2);
      VecResult res=draken_binop(&c,lv,rv);
      assert(!is_error(res) && res.type==DRAKEN_DECIMAL && dec_at(res,0)==-100 && dec_at(res,1)==200);
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // MUL (result scale sa+sb=3): 1.50*2.5=3.750 → 3750 ; 3.00*1.0=3.000 → 3000
    { binary_op_ctx c{3,2,1,3};
      auto* lv=create_decimal_vector(a,2); auto* rv=create_decimal_vector(b,2);
      VecResult res=draken_binop(&c,lv,rv);
      assert(!is_error(res) && res.type==DRAKEN_DECIMAL && dec_at(res,0)==3750 && dec_at(res,1)==3000);
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // DIV (result scale max(sa+6,6)=8): 1.50/2.5=0.6 → 60000000 ; 3.00/1.0=3.0 → 300000000
    { binary_op_ctx c{4,2,1,8};
      auto* lv=create_decimal_vector(a,2); auto* rv=create_decimal_vector(b,2);
      VecResult res=draken_binop(&c,lv,rv);
      assert(!is_error(res) && res.type==DRAKEN_DECIMAL
             && dec_at(res,0)==60000000 && dec_at(res,1)==300000000);
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // MOD (result scale sa=2): 1.50 % 2.50 = 1.50 → 150 ; 3.00 % 1.00 = 0.00 → 0
    { binary_op_ctx c{5,2,1,2};
      auto* lv=create_decimal_vector(a,2); auto* rv=create_decimal_vector(b,2);
      VecResult res=draken_binop(&c,lv,rv);
      assert(!is_error(res) && res.type==DRAKEN_DECIMAL && dec_at(res,0)==150 && dec_at(res,1)==0);
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // --- DECIMAL128 × DECIMAL128 (int128-backed), via dec128_* ---
    // ADD scale2: [400,400]; MUL scale3: [3750,3000]; DIV scale8: [60000000,300000000]
    { binary_op_ctx c{1,2,1,2};
      auto* lv=create_decimal128_vector(a,2); auto* rv=create_decimal128_vector(b,2);
      VecResult res=draken_binop(&c,lv,rv);
      assert(!is_error(res) && res.type==DRAKEN_DECIMAL128 && dec128_at(res,0)==400 && dec128_at(res,1)==400);
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }
    { binary_op_ctx c{3,2,1,3};
      auto* lv=create_decimal128_vector(a,2); auto* rv=create_decimal128_vector(b,2);
      VecResult res=draken_binop(&c,lv,rv);
      assert(!is_error(res) && res.type==DRAKEN_DECIMAL128 && dec128_at(res,0)==3750 && dec128_at(res,1)==3000);
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }
    { binary_op_ctx c{4,2,1,8};
      auto* lv=create_decimal128_vector(a,2); auto* rv=create_decimal128_vector(b,2);
      VecResult res=draken_binop(&c,lv,rv);
      assert(!is_error(res) && res.type==DRAKEN_DECIMAL128
             && dec128_at(res,0)==(__int128)60000000 && dec128_at(res,1)==(__int128)300000000);
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // --- DECIMAL × FLOAT → FLOAT64 (decimal promoted via to_float64 = unscaled/10^scale) ---
    // DECIMAL 1.50 (150, scale2) + FLOAT64 0.5 → 2.0 ; DIV 1.50/0.5 → 3.0
    { binary_op_ctx c{1,2,0,0}; int64_t da[]={150}; double fb[]={0.5}; double e[]={2.0};
      auto* lv=create_decimal_vector(da,1); auto* rv=create_float64_vector(fb,1);
      VecResult res=draken_binop(&c,lv,rv);
      assert(vectors_equal_float64(res,e,1));
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }
    { binary_op_ctx c{4,2,0,0}; int64_t da[]={150}; double fb[]={0.5}; double e[]={3.0};
      auto* lv=create_decimal_vector(da,1); auto* rv=create_float64_vector(fb,1);
      VecResult res=draken_binop(&c,lv,rv);
      assert(vectors_equal_float64(res,e,1));
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }
    // FLOAT64 × DECIMAL128 (reversed order, scale on right): 0.5 * 1.50 → 0.75
    { binary_op_ctx c{3,0,2,0}; double fa[]={0.5}; int64_t db[]={150}; double e[]={0.75};
      auto* lv=create_float64_vector(fa,1); auto* rv=create_decimal128_vector(db,1);
      VecResult res=draken_binop(&c,lv,rv);
      assert(vectors_equal_float64(res,e,1));
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // DECIMAL × INTEGER (S-A.3): the INT64 operand is scale-0; DECIMAL 1.50 (150,s2)
    // + INT64 5 (s0) aligns to scale 2 → 150+500=650 (6.50). Formerly deferred (loud
    // error, P9.1b-rest); now handled by the shared dec_* kernels.
    { binary_op_ctx c{1,2,0,2}; int64_t r[]={5};
      auto* lv=create_decimal_vector(a,1); auto* rv=create_int64_vector(r,1);
      VecResult res=draken_binop(&c,lv,rv);
      assert(!is_error(res) && res.type==DRAKEN_DECIMAL && dec_at(res,0)==650);
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }
}

// P9.1c — draken_binop bitwise OR/AND/XOR/SHL/SHR (int_bitwise; result = input type,
// both operands same type; mismatch / out-of-range shift → loud error).
void test_draken_binop_bitwise() {
    binary_op_ctx c_or{8}, c_and{9}, c_xor{10}, c_shl{11}, c_shr{12};

    // int32 5 | 3 = 7 ; 5 & 3 = 1 ; 5 ^ 3 = 6  → INT32
    { int32_t l[]={5}, r[]={3}; int64_t eo[]={7}, ea[]={1}, ex[]={6};
      auto* lv=create_int32_vector(l,1); auto* rv=create_int32_vector(r,1);
      VecResult ro=draken_binop(&c_or,lv,rv);  assert(binop_equal(ro,eo,1,DRAKEN_INT32));
      VecResult ra=draken_binop(&c_and,lv,rv); assert(binop_equal(ra,ea,1,DRAKEN_INT32));
      VecResult rx=draken_binop(&c_xor,lv,rv); assert(binop_equal(rx,ex,1,DRAKEN_INT32));
      free_vector(lv); free_vector(rv);
      draken_free(ro.data); draken_free(ro.validity); draken_free(ra.data); draken_free(ra.validity);
      draken_free(rx.data); draken_free(rx.validity); }

    // int8 preserves width: 7 & 3 = 3 → INT8
    { int8_t l[]={7}, r[]={3}; int64_t e[]={3};
      auto* lv=create_int8_vector(l,1); auto* rv=create_int8_vector(r,1);
      VecResult res=draken_binop(&c_and,lv,rv);
      assert(binop_equal(res,e,1,DRAKEN_INT8));
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // int16 shifts: 1 << 4 = 16 ; 64 >> 2 = 16 → INT16
    { int16_t l[]={1,64}, r[]={4,2}; int64_t esl[]={16,256}, esr[]={0,16};
      auto* lv=create_int16_vector(l,2); auto* rv=create_int16_vector(r,2);
      VecResult rl=draken_binop(&c_shl,lv,rv); assert(binop_equal(rl,esl,2,DRAKEN_INT16));
      VecResult rr=draken_binop(&c_shr,lv,rv); assert(binop_equal(rr,esr,2,DRAKEN_INT16));
      free_vector(lv); free_vector(rv);
      draken_free(rl.data); draken_free(rl.validity); draken_free(rr.data); draken_free(rr.validity); }

    // null propagation: int32 OR, left row 0 NULL
    { int32_t l[]={5,6}, r[]={3,1}; uint8_t lvalid[]={0,1};
      auto* lv=create_int32_vector(l,2); set_validity(lv,lvalid,2); auto* rv=create_int32_vector(r,2);
      VecResult res=draken_binop(&c_or,lv,rv);
      assert(res.type==DRAKEN_INT32 && binop_row_null(res,0) && !binop_row_null(res,1));
      free_vector(lv); free_vector(rv); draken_free(res.data); draken_free(res.validity); }

    // type mismatch → loud error (int8 & int32)
    { int8_t l[]={5}; int32_t r[]={3};
      auto* lv=create_int8_vector(l,1); auto* rv=create_int32_vector(r,1);
      VecResult res=draken_binop(&c_and,lv,rv); assert(is_error(res));
      free_vector(lv); free_vector(rv); }

    // out-of-range shift → loud error (int8 1 << 100)
    { int8_t l[]={1}, r[]={100};
      auto* lv=create_int8_vector(l,1); auto* rv=create_int8_vector(r,1);
      VecResult res=draken_binop(&c_shl,lv,rv); assert(is_error(res));
      free_vector(lv); free_vector(rv); }
}

// ===========================================================================
// Direct C-ABI coverage, one test per registered kernel (2026-12-22).
//
// Expected values below are derived from each kernel's documented contract (the
// header/source comments), never copied from what the kernel returned. CHECK
// throws rather than aborts, so one failing kernel does not hide the rest.
// ===========================================================================
#include "core/interval_slot.h"
#include <initializer_list>
#include <optional>
#include <stdexcept>

#define CHECK(c) \
    do { if (!(c)) throw std::runtime_error("line " + std::to_string(__LINE__) + ": " #c); } while (0)

typedef VecResult (*cast_fn)(void*, const DrakenVector*);
typedef VecResult (*func_fn)(void*, const DrakenVector* const*, uint32_t);

static const uint32_t kIdent[8] = {0, 1, 2, 3, 4, 5, 6, 7};
static const uint32_t kDict[5]  = {0, 1, 0, 1, 1};   // 2 values read by 5 rows

// 16 raw bytes: one DRAKEN_UUID slot.
struct U16 {
    uint8_t b[16];
    bool operator==(const U16& o) const { return memcmp(b, o.b, 16) == 0; }
};

// Fixed-width vector: `vals` are the physical values, row i reads vals[codes[i]].
// DRAKEN_BOOL is bit-packed (vals are 0/1).
template <class T>
DrakenVector* make_vec(std::initializer_list<T> vals, DrakenType type,
                       const uint32_t* codes, uint32_t n) {
    const uint32_t k = static_cast<uint32_t>(vals.size());
    auto* vec = static_cast<DrakenVector*>(malloc(sizeof(DrakenVector)));
    auto* sel = static_cast<uint32_t*>(malloc((n ? n : 1) * sizeof(uint32_t)));
    memcpy(sel, codes, n * sizeof(uint32_t));
    if (type == DRAKEN_BOOL) {
        auto* bits = static_cast<uint8_t*>(calloc((k + 7u) / 8u + 1u, 1));
        uint32_t j = 0;
        const T zero{};
        for (const T& x : vals) { if (memcmp(&x, &zero, sizeof(T)) != 0) bits[j >> 3] |= static_cast<uint8_t>(1u << (j & 7u)); ++j; }
        vec->data = bits;
    } else {
        auto* d = static_cast<T*>(malloc((k ? k : 1) * sizeof(T)));
        uint32_t j = 0;
        for (const T& x : vals) d[j++] = x;
        vec->data = d;
    }
    vec->selection = sel; vec->data_length = k; vec->length = n;
    vec->validity = nullptr; vec->type = type; vec->flags = 0;
    return vec;
}
template <class T> DrakenVector* dense(std::initializer_list<T> vals, DrakenType type) {
    return make_vec<T>(vals, type, kIdent, static_cast<uint32_t>(vals.size()));
}
template <class T> DrakenVector* dict(std::initializer_list<T> vals, DrakenType type) {
    return make_vec<T>(vals, type, kDict, 5);
}
DrakenVector* str_dict(const char* a, const char* b, DrakenType type) {
    const char* u[2] = {a, b};
    return make_string_vec(u, 2, kDict, 5, /*sel_identity=*/0, type);
}
// Rows {valid, NULL, valid}.
DrakenVector* null_mid(DrakenVector* v) {
    const uint8_t valid[3] = {1, 0, 1};
    set_validity(v, valid, 3);
    return v;
}

template <class D> D val_at(const VecResult& r, uint32_t i) {
    return static_cast<const D*>(r.data)[r.selection[i]];
}
bool bool_at(const VecResult& r, uint32_t i) {
    const uint32_t s = r.selection[i];
    return ((static_cast<const uint8_t*>(r.data)[s >> 3] >> (s & 7u)) & 1u) != 0u;
}
void free_res(VecResult& r) {
    if (r.child) { free_res(*r.child); delete r.child; }
    if (r.owns_selection) draken_free((void*)r.selection);
    if (!r.validity_embedded) draken_free(r.validity);
    draken_free(r.arena);
    draken_free(r.data);
}
// A kernel that refuses must say why.
void expect_error(const VecResult& r) {
    CHECK(is_error(r));
    CHECK(draken_has_error());
    draken_error_message_clear();
}
// Row i is NULL (want == nullptr) or holds *want.
template <class D> void check_row(const VecResult& r, uint32_t i, const D* want) {
    if (!want) { CHECK(res_null(r, i)); return; }
    CHECK(!res_null(r, i));
    CHECK(val_at<D>(r, i) == *want);
}
void check_str_row(const VecResult& r, uint32_t i, const char* want) {
    if (!want) { CHECK(res_null(r, i)); return; }
    CHECK(!res_null(r, i));
    CHECK(res_row(r, i) == want);
}

// DECIMAL casts: source scale, target scale, target precision (the vector has none).
binary_op_ctx dctx(unsigned char left_scale, unsigned char result_scale,
                   unsigned char result_precision) {
    binary_op_ctx c{};
    c.left_scale = left_scale; c.result_scale = result_scale; c.result_precision = result_precision;
    return c;
}
// TIMESTAMP casts: TimestampUnit of source and target (0=s,1=ms,2=us,3=ns).
binary_op_ctx uctx(unsigned char left_unit, unsigned char right_unit) {
    binary_op_ctx c{};
    c.left_unit = left_unit; c.right_unit = right_unit;
    return c;
}
#define NOCTX binary_op_ctx{}
#define NOBAD std::nullopt

// fixed -> fixed cast. Rows {a, NULL, b} must give {ea, NULL, eb}; the NULL row's
// payload is `bad` (when `bad_under_null`), because a NULL row is never judged.
// With `bad`: a plain CAST of it raises, TRY_CAST (ctx.safe) NULLs just that row.
template <class S, class D>
void run_cast(cast_fn fn, binary_op_ctx ctx, DrakenType st, DrakenType dt,
              S a, D ea, S b, D eb, std::optional<S> bad, bool bad_under_null = true) {
    DrakenVector* v = null_mid(dense<S>({a, (bad && bad_under_null) ? *bad : a, b}, st));
    VecResult r = fn(&ctx, v);
    CHECK(!is_error(r)); CHECK(r.type == dt); CHECK(r.length == 3);
    check_row<D>(r, 0, &ea); check_row<D>(r, 1, nullptr); check_row<D>(r, 2, &eb);
    free_res(r); free_vector(v);
    if (!bad) return;
    v = dense<S>({a, *bad}, st);
    expect_error(fn(&ctx, v));
    ctx.safe = 1;
    r = fn(&ctx, v);
    CHECK(!is_error(r)); CHECK(r.type == dt); CHECK(r.length == 2);
    check_row<D>(r, 0, &ea); check_row<D>(r, 1, nullptr);
    free_res(r); free_vector(v);
}
// Dictionary input {a, b} over 5 rows: the cast converts 2 values and stays a dictionary.
template <class S, class D>
void run_cast_dict(cast_fn fn, binary_op_ctx ctx, DrakenType st, DrakenType dt,
                   S a, D ea, S b, D eb) {
    DrakenVector* v = dict<S>({a, b}, st);
    VecResult r = fn(&ctx, v);
    CHECK(!is_error(r)); CHECK(r.type == dt); CHECK(r.length == 5); CHECK(r.data_length == 2);
    const D exp[2] = {ea, eb};
    for (uint32_t i = 0; i < 5; ++i) CHECK(val_at<D>(r, i) == exp[kDict[i]]);
    free_res(r); free_vector(v);
}
// fixed -> string-family cast (cannot fail): rows {a, NULL, b}.
template <class S>
void run_cast_to_str(cast_fn fn, void* ctx, DrakenType st, DrakenType dt,
                     S a, const char* ea, S b, const char* eb) {
    DrakenVector* v = null_mid(dense<S>({a, a, b}, st));
    VecResult r = fn(ctx, v);
    CHECK(!is_error(r)); CHECK(r.type == dt); CHECK(r.length == 3);
    check_str_row(r, 0, ea); check_str_row(r, 1, nullptr); check_str_row(r, 2, eb);
    free_res(r); free_vector(v);
}
template <class S>
void run_cast_to_str_dict(cast_fn fn, void* ctx, DrakenType st, DrakenType dt,
                          S a, const char* ea, S b, const char* eb) {
    DrakenVector* v = dict<S>({a, b}, st);
    VecResult r = fn(ctx, v);
    CHECK(!is_error(r)); CHECK(r.type == dt); CHECK(r.length == 5); CHECK(r.data_length == 2);
    const char* exp[2] = {ea, eb};
    for (uint32_t i = 0; i < 5; ++i) CHECK(res_row(r, i) == exp[kDict[i]]);
    free_res(r); free_vector(v);
}
// string-family -> fixed cast: rows {a, NULL (holding `bad`), b}. `try_ctx` is the
// TRY_CAST twin of `ctx` (nullptr when the kernel has no TRY_CAST disposition).
template <class D>
void run_str_cast(cast_fn fn, void* ctx, void* try_ctx, DrakenType st, DrakenType dt,
                  const char* a, D ea, const char* b, D eb, const char* bad) {
    const char* rows[3] = {a, bad, b};
    DrakenVector* v = null_mid(make_string_dense(rows, 3, st));
    VecResult r = fn(ctx, v);
    CHECK(!is_error(r)); CHECK(r.type == dt); CHECK(r.length == 3);
    check_row<D>(r, 0, &ea); check_row<D>(r, 1, nullptr); check_row<D>(r, 2, &eb);
    free_res(r); free_string_vec(v);
    v = make_string_dense(rows, 2, st);
    expect_error(fn(ctx, v));
    if (try_ctx) {
        r = fn(try_ctx, v);
        CHECK(!is_error(r)); CHECK(r.type == dt); CHECK(r.length == 2);
        check_row<D>(r, 0, &ea); check_row<D>(r, 1, nullptr);
        free_res(r);
    }
    free_string_vec(v);
}
template <class D>
void run_str_cast_dict(cast_fn fn, void* ctx, DrakenType st, DrakenType dt,
                       const char* a, D ea, const char* b, D eb) {
    DrakenVector* v = str_dict(a, b, st);
    VecResult r = fn(ctx, v);
    CHECK(!is_error(r)); CHECK(r.type == dt); CHECK(r.length == 5); CHECK(r.data_length == 2);
    const D exp[2] = {ea, eb};
    for (uint32_t i = 0; i < 5; ++i) CHECK(val_at<D>(r, i) == exp[kDict[i]]);
    free_res(r); free_string_vec(v);
}

// One line per kernel: defines test_draken_cast_<kernel> (values, NULL row, raise,
// TRY_CAST) and test_cast_<kernel>_dict_shape_preserved.
#define CAST_TEST(kernel, S, ST, D, DT, CTX, A, EA, B, EB, BAD)                                   \
    void test_draken_cast_##kernel() {                                                            \
        run_cast<S, D>(draken_cast_##kernel, CTX, ST, DT, A, EA, B, EB, BAD); }                   \
    void test_cast_##kernel##_dict_shape_preserved() {                                            \
        run_cast_dict<S, D>(draken_cast_##kernel, CTX, ST, DT, A, EA, B, EB); }
// CTX is a binary_op_ctx (decimal scale) or NOCTX; CTXP below is a raw ctx pointer.
#define CAST_TO_STR_TEST(kernel, S, ST, DT, CTX, A, EA, B, EB)                                    \
    void test_draken_cast_##kernel() {                                                            \
        binary_op_ctx c = CTX; run_cast_to_str<S>(draken_cast_##kernel, &c, ST, DT, A, EA, B, EB); } \
    void test_cast_##kernel##_dict_shape_preserved() {                                            \
        binary_op_ctx c = CTX; run_cast_to_str_dict<S>(draken_cast_##kernel, &c, ST, DT, A, EA, B, EB); }
#define CAST_TO_STR_TEST_NULLCTX(kernel, S, ST, DT, A, EA, B, EB)                                 \
    void test_draken_cast_##kernel() {                                                            \
        run_cast_to_str<S>(draken_cast_##kernel, nullptr, ST, DT, A, EA, B, EB); }                \
    void test_cast_##kernel##_dict_shape_preserved() {                                            \
        run_cast_to_str_dict<S>(draken_cast_##kernel, nullptr, ST, DT, A, EA, B, EB); }
#define STR_CAST_TEST(kernel, ST, D, DT, CTX, A, EA, B, EB, BAD)                                  \
    void test_draken_cast_##kernel() {                                                            \
        binary_op_ctx c = CTX; binary_op_ctx t = CTX; t.safe = 1;                                 \
        run_str_cast<D>(draken_cast_##kernel, &c, &t, ST, DT, A, EA, B, EB, BAD); }               \
    void test_cast_##kernel##_dict_shape_preserved() {                                            \
        binary_op_ctx c = CTX; run_str_cast_dict<D>(draken_cast_##kernel, &c, ST, DT, A, EA, B, EB); }

static const __int128 kTwo63 = static_cast<__int128>(1) << 63;
static const __int128 kTwo64 = static_cast<__int128>(1) << 64;
static const __int128 kTenPow20 = static_cast<__int128>(10000000000LL) * 10000000000LL;

// --- signed integer source ---------------------------------------------------
CAST_TEST(integer_to_float64, int32_t, DRAKEN_INT32, double, DRAKEN_FLOAT64, NOCTX, -3, -3.0, 2147483647, 2147483647.0, NOBAD)
CAST_TEST(integer_to_int64, int8_t, DRAKEN_INT8, int64_t, DRAKEN_INT64, NOCTX, -128, -128, 127, 127, NOBAD)
CAST_TEST(integer_to_uint8,  int32_t, DRAKEN_INT32, uint8_t,  DRAKEN_UINT8,  NOCTX, 0, 0, 255, 255, 256)
CAST_TEST(integer_to_uint16, int32_t, DRAKEN_INT32, uint16_t, DRAKEN_UINT16, NOCTX, 1, 1, 65535, 65535, 65536)
CAST_TEST(integer_to_uint32, int64_t, DRAKEN_INT64, uint32_t, DRAKEN_UINT32, NOCTX, 1, 1u, 4294967295LL, 4294967295u, -1)
CAST_TEST(integer_to_uint64, int64_t, DRAKEN_INT64, uint64_t, DRAKEN_UINT64, NOCTX, 0, 0u, INT64_MAX, 9223372036854775807ull, -1)
CAST_TEST(integer_to_int8,  int64_t, DRAKEN_INT64, int8_t,  DRAKEN_INT8,  NOCTX, -128, -128, 127, 127, 128)
CAST_TEST(integer_to_int16, int32_t, DRAKEN_INT32, int16_t, DRAKEN_INT16, NOCTX, -32768, -32768, 32767, 32767, 32768)
CAST_TEST(integer_to_int32, int64_t, DRAKEN_INT64, int32_t, DRAKEN_INT32, NOCTX, INT32_MIN, INT32_MIN, INT32_MAX, INT32_MAX, 2147483648LL)
// The integer already holds days-since-epoch: same int32 narrowing, DATE32 tag.
CAST_TEST(integer_to_date32, int64_t, DRAKEN_INT64, int32_t, DRAKEN_DATE32, NOCTX, 0, 0, 19782, 19782, 2147483648LL)
CAST_TEST(integer_to_float32, int32_t, DRAKEN_INT32, float, DRAKEN_FLOAT32, NOCTX, -3, -3.0f, 16777216, 16777216.0f, NOBAD)
// value * 10^scale; DECIMAL(4,2) holds |x| <= 99.99, so 100 overflows.
CAST_TEST(integer_to_decimal, int16_t, DRAKEN_INT16, int64_t, DRAKEN_DECIMAL, dctx(0, 2, 4), 5, 500, -12, -1200, 100)
// precision 20 selects the int128 tier; DECIMAL(20,3) holds |x| < 10^17.
CAST_TEST(int64_to_decimal, int64_t, DRAKEN_INT64, __int128, DRAKEN_DECIMAL128, dctx(0, 3, 20), 7, 7000, -1, -1000, 100000000000000000LL)
CAST_TEST(uint_to_decimal, uint32_t, DRAKEN_UINT32, int64_t, DRAKEN_DECIMAL, dctx(0, 1, 10), 9u, 90, 999999999u, 9999999990LL, 1000000000u)

// --- unsigned integer source -------------------------------------------------
void test_draken_cast_uint_to_int64() {
    run_cast<uint64_t, int64_t>(draken_cast_uint_to_int64, NOCTX, DRAKEN_UINT64, DRAKEN_INT64,
                                0u, 0, 9223372036854775807ull, INT64_MAX,
                                9223372036854775808ull, /*bad_under_null=*/false);
}
void test_cast_uint_to_int64_dict_shape_preserved() {
    run_cast_dict<uint64_t, int64_t>(draken_cast_uint_to_int64, NOCTX, DRAKEN_UINT64, DRAKEN_INT64,
                                     0u, 0, 9223372036854775807ull, INT64_MAX);
}
CAST_TEST(uint_to_uint8,  uint32_t, DRAKEN_UINT32, uint8_t,  DRAKEN_UINT8,  NOCTX, 0u, 0, 255u, 255, 256u)
CAST_TEST(uint_to_uint16, uint64_t, DRAKEN_UINT64, uint16_t, DRAKEN_UINT16, NOCTX, 1u, 1, 65535u, 65535, 65536u)
CAST_TEST(uint_to_uint32, uint64_t, DRAKEN_UINT64, uint32_t, DRAKEN_UINT32, NOCTX, 1u, 1u, 4294967295ull, 4294967295u, 4294967296ull)
CAST_TEST(uint_to_uint64, uint8_t, DRAKEN_UINT8, uint64_t, DRAKEN_UINT64, NOCTX, 0, 0u, 255, 255u, NOBAD)
// No range check: UINT64_MAX rounds to 2^64 in double, which is floating point, not an error.
CAST_TEST(uint_to_float64, uint64_t, DRAKEN_UINT64, double, DRAKEN_FLOAT64, NOCTX, 0u, 0.0, 18446744073709551615ull, 18446744073709551616.0, NOBAD)
CAST_TEST(uint_to_int8,  uint16_t, DRAKEN_UINT16, int8_t,  DRAKEN_INT8,  NOCTX, 0, 0, 127, 127, 128)
CAST_TEST(uint_to_int16, uint16_t, DRAKEN_UINT16, int16_t, DRAKEN_INT16, NOCTX, 1, 1, 32767, 32767, 32768)
CAST_TEST(uint_to_int32, uint32_t, DRAKEN_UINT32, int32_t, DRAKEN_INT32, NOCTX, 1u, 1, 2147483647u, 2147483647, 2147483648u)
CAST_TEST(uint_to_date32, uint32_t, DRAKEN_UINT32, int32_t, DRAKEN_DATE32, NOCTX, 0u, 0, 15000u, 15000, 2147483648u)
CAST_TEST(uint_to_float32, uint8_t, DRAKEN_UINT8, float, DRAKEN_FLOAT32, NOCTX, 0, 0.0f, 255, 255.0f, NOBAD)

// --- float source ------------------------------------------------------------
// Unsigned targets: negative, NaN or over-width raises; otherwise truncate toward zero.
CAST_TEST(float_to_uint8,  double, DRAKEN_FLOAT64, uint8_t,  DRAKEN_UINT8,  NOCTX, 0.9, 0, 255.0, 255, -1.0)
CAST_TEST(float_to_uint16, float,  DRAKEN_FLOAT32, uint16_t, DRAKEN_UINT16, NOCTX, 1.5f, 1, 65535.0f, 65535, 65536.0f)
CAST_TEST(float_to_uint32, double, DRAKEN_FLOAT64, uint32_t, DRAKEN_UINT32, NOCTX, 7.99, 7u, 4294967295.0, 4294967295u, static_cast<double>(NAN))
CAST_TEST(float_to_uint64, double, DRAKEN_FLOAT64, uint64_t, DRAKEN_UINT64, NOCTX, 0.0, 0u, 9007199254740992.0, 9007199254740992ull, 18446744073709551616.0)
CAST_TEST(float_to_int8,  double, DRAKEN_FLOAT64, int8_t,  DRAKEN_INT8,  NOCTX, -1.9, -1, 127.0, 127, 128.0)
CAST_TEST(float_to_int16, float,  DRAKEN_FLOAT32, int16_t, DRAKEN_INT16, NOCTX, -32768.0f, -32768, 1.9f, 1, 40000.0f)
CAST_TEST(float_to_int32, double, DRAKEN_FLOAT64, int32_t, DRAKEN_INT32, NOCTX, -2147483648.0, INT32_MIN, 2147483647.0, INT32_MAX, static_cast<double>(NAN))
// Precision loss is the type's contract; a finite value with no float32 form raises.
void test_draken_cast_float_to_float32() {
    run_cast<double, float>(draken_cast_float_to_float32, NOCTX, DRAKEN_FLOAT64, DRAKEN_FLOAT32,
                            1.5, 1.5f, -0.25, -0.25f, 1e39, /*bad_under_null=*/false);
    // An input that is already +-Inf passes through.
    DrakenVector* v = dense<double>({static_cast<double>(INFINITY)}, DRAKEN_FLOAT64);
    VecResult r = draken_cast_float_to_float32(nullptr, v);
    CHECK(!is_error(r)); CHECK(std::isinf(val_at<float>(r, 0)));
    free_res(r); free_vector(v);
}
void test_cast_float_to_float32_dict_shape_preserved() {
    run_cast_dict<double, float>(draken_cast_float_to_float32, NOCTX, DRAKEN_FLOAT64, DRAKEN_FLOAT32,
                                 1.5, 1.5f, -0.25, -0.25f);
}
CAST_TEST(float_to_float64, float, DRAKEN_FLOAT32, double, DRAKEN_FLOAT64, NOCTX, 1.5f, 1.5, -0.25f, -0.25, NOBAD)
// Half away from zero at the target scale: 1.25 -> 12.5 -> 13; -0.34 -> -3.4 -> -3.
// DECIMAL(5,1) holds |unscaled| < 10^5, so 100000.0 overflows.
CAST_TEST(float_to_decimal, double, DRAKEN_FLOAT64, int64_t, DRAKEN_DECIMAL, dctx(0, 1, 5), 1.25, 13, -0.34, -3, 100000.0)

// --- BOOL source: true is 1, false is 0 in every numeric target ---------------
CAST_TEST(bool_to_uint8,  uint8_t, DRAKEN_BOOL, uint8_t,  DRAKEN_UINT8,  NOCTX, 1, 1, 0, 0, NOBAD)
CAST_TEST(bool_to_uint16, uint8_t, DRAKEN_BOOL, uint16_t, DRAKEN_UINT16, NOCTX, 1, 1, 0, 0, NOBAD)
CAST_TEST(bool_to_uint32, uint8_t, DRAKEN_BOOL, uint32_t, DRAKEN_UINT32, NOCTX, 1, 1u, 0, 0u, NOBAD)
CAST_TEST(bool_to_uint64, uint8_t, DRAKEN_BOOL, uint64_t, DRAKEN_UINT64, NOCTX, 1, 1u, 0, 0u, NOBAD)
CAST_TEST(bool_to_int8,  uint8_t, DRAKEN_BOOL, int8_t,  DRAKEN_INT8,  NOCTX, 1, 1, 0, 0, NOBAD)
CAST_TEST(bool_to_int16, uint8_t, DRAKEN_BOOL, int16_t, DRAKEN_INT16, NOCTX, 1, 1, 0, 0, NOBAD)
CAST_TEST(bool_to_int32, uint8_t, DRAKEN_BOOL, int32_t, DRAKEN_INT32, NOCTX, 1, 1, 0, 0, NOBAD)
CAST_TEST(bool_to_float32, uint8_t, DRAKEN_BOOL, float, DRAKEN_FLOAT32, NOCTX, 1, 1.0f, 0, 0.0f, NOBAD)
// true is the decimal 1, stored as 10^scale.
void test_draken_cast_bool_to_decimal() {
    run_cast<uint8_t, int64_t>(draken_cast_bool_to_decimal, dctx(0, 2, 5), DRAKEN_BOOL, DRAKEN_DECIMAL,
                               1, 100, 0, 0, NOBAD);
    // DECIMAL(1,1) spans -0.9..0.9 and cannot hold 1: `true` raises, TRY_CAST NULLs it.
    binary_op_ctx c = dctx(0, 1, 1);
    DrakenVector* v = dense<uint8_t>({0, 1}, DRAKEN_BOOL);
    expect_error(draken_cast_bool_to_decimal(&c, v));
    c.safe = 1;
    VecResult r = draken_cast_bool_to_decimal(&c, v);
    CHECK(!is_error(r)); CHECK(r.type == DRAKEN_DECIMAL);
    const int64_t zero = 0;
    check_row<int64_t>(r, 0, &zero); check_row<int64_t>(r, 1, nullptr);
    free_res(r);
    // precision > 18 selects the int128 tier.
    binary_op_ctx w = dctx(0, 2, 20);
    r = draken_cast_bool_to_decimal(&w, v);
    CHECK(!is_error(r)); CHECK(r.type == DRAKEN_DECIMAL128);
    CHECK(val_at<__int128>(r, 0) == 0); CHECK(val_at<__int128>(r, 1) == 100);
    free_res(r); free_vector(v);
}
void test_cast_bool_to_decimal_dict_shape_preserved() {
    run_cast_dict<uint8_t, int64_t>(draken_cast_bool_to_decimal, dctx(0, 2, 5), DRAKEN_BOOL,
                                    DRAKEN_DECIMAL, 1, 100, 0, 0);
}

// --- DECIMAL source (int64 tier) / DECIMAL128 source (int128 tier) ------------
// Rescale 2 -> 4 multiplies by 100; DECIMAL(8,4) holds |x| < 10^8, so 1000000 overflows.
void test_draken_cast_decimal_to_decimal() {
    run_cast<int64_t, int64_t>(draken_cast_decimal_to_decimal, dctx(2, 4, 8), DRAKEN_DECIMAL,
                               DRAKEN_DECIMAL, 150, 15000, -5, -500, 1000000);
    // Narrowing is exact-only: trailing zeros re-pad (1.500 -> 1.5), dropped digits raise.
    binary_op_ctx n = dctx(3, 1, 5);
    DrakenVector* v = dense<int64_t>({1500}, DRAKEN_DECIMAL);
    VecResult r = draken_cast_decimal_to_decimal(&n, v);
    CHECK(!is_error(r)); CHECK(r.type == DRAKEN_DECIMAL); CHECK(val_at<int64_t>(r, 0) == 15);
    CHECK(r.dec_precision == 5); CHECK(r.dec_scale == 1);
    free_res(r); free_vector(v);
    v = dense<int64_t>({1501}, DRAKEN_DECIMAL);
    expect_error(draken_cast_decimal_to_decimal(&n, v));
    // Target precision > 18 selects the int128 tier.
    binary_op_ctx w = dctx(3, 3, 20);
    r = draken_cast_decimal_to_decimal(&w, v);
    CHECK(!is_error(r)); CHECK(r.type == DRAKEN_DECIMAL128); CHECK(val_at<__int128>(r, 0) == 1501);
    free_res(r); free_vector(v);
}
void test_cast_decimal_to_decimal_dict_shape_preserved() {
    run_cast_dict<int64_t, int64_t>(draken_cast_decimal_to_decimal, dctx(2, 4, 8), DRAKEN_DECIMAL,
                                    DRAKEN_DECIMAL, 150, 15000, -5, -500);
}
CAST_TEST(decimal128_to_decimal, __int128, DRAKEN_DECIMAL128, int64_t, DRAKEN_DECIMAL, dctx(1, 1, 5), 123, 123, -99999, -99999, 100000)
// -> integer truncates toward zero: 1.9 -> 1, -1.5 -> -1.
CAST_TEST(decimal_to_int64, int64_t, DRAKEN_DECIMAL, int64_t, DRAKEN_INT64, dctx(1, 0, 0), 19, 1, -15, -1, NOBAD)
CAST_TEST(decimal128_to_int64, __int128, DRAKEN_DECIMAL128, int64_t, DRAKEN_INT64, dctx(0, 0, 0), 5, 5, -kTwo63, INT64_MIN, kTwo63)
CAST_TEST(decimal_to_float64, int64_t, DRAKEN_DECIMAL, double, DRAKEN_FLOAT64, dctx(2, 0, 0), 150, 1.5, -25, -0.25, NOBAD)
CAST_TEST(decimal128_to_float64, __int128, DRAKEN_DECIMAL128, double, DRAKEN_FLOAT64, dctx(1, 0, 0), 5, 0.5, -20, -2.0, NOBAD)
CAST_TEST(decimal_to_uint8,  int64_t, DRAKEN_DECIMAL, uint8_t,  DRAKEN_UINT8,  dctx(1, 0, 0), 2559, 255, 9, 0, 2560)
CAST_TEST(decimal_to_uint16, int64_t, DRAKEN_DECIMAL, uint16_t, DRAKEN_UINT16, dctx(1, 0, 0), 655359, 65535, 10, 1, 655360)
CAST_TEST(decimal_to_uint32, int64_t, DRAKEN_DECIMAL, uint32_t, DRAKEN_UINT32, dctx(1, 0, 0), 42949672959LL, 4294967295u, 10, 1u, 42949672960LL)
CAST_TEST(decimal_to_uint64, int64_t, DRAKEN_DECIMAL, uint64_t, DRAKEN_UINT64, dctx(0, 0, 0), INT64_MAX, 9223372036854775807ull, 0, 0u, -1)
CAST_TEST(decimal128_to_uint8,  __int128, DRAKEN_DECIMAL128, uint8_t,  DRAKEN_UINT8,  dctx(2, 0, 0), 25599, 255, 100, 1, 25600)
CAST_TEST(decimal128_to_uint16, __int128, DRAKEN_DECIMAL128, uint16_t, DRAKEN_UINT16, dctx(2, 0, 0), 6553599, 65535, 199, 1, -100)
CAST_TEST(decimal128_to_uint32, __int128, DRAKEN_DECIMAL128, uint32_t, DRAKEN_UINT32, dctx(2, 0, 0), 429496729599LL, 4294967295u, 0, 0u, 429496729600LL)
CAST_TEST(decimal128_to_uint64, __int128, DRAKEN_DECIMAL128, uint64_t, DRAKEN_UINT64, dctx(0, 0, 0), kTwo64 - 1, 18446744073709551615ull, 1, 1u, kTwo64)
CAST_TEST(decimal_to_int8,  int64_t, DRAKEN_DECIMAL, int8_t,  DRAKEN_INT8,  dctx(1, 0, 0), -1289, -128, 1279, 127, 1280)
CAST_TEST(decimal_to_int16, int64_t, DRAKEN_DECIMAL, int16_t, DRAKEN_INT16, dctx(1, 0, 0), -327689, -32768, 15, 1, 327680)
CAST_TEST(decimal_to_int32, int64_t, DRAKEN_DECIMAL, int32_t, DRAKEN_INT32, dctx(1, 0, 0), 21474836479LL, 2147483647, -19, -1, -21474836490LL)
CAST_TEST(decimal128_to_int8,  __int128, DRAKEN_DECIMAL128, int8_t,  DRAKEN_INT8,  dctx(2, 0, 0), -12899, -128, 12799, 127, -12900)
CAST_TEST(decimal128_to_int16, __int128, DRAKEN_DECIMAL128, int16_t, DRAKEN_INT16, dctx(2, 0, 0), 3276799, 32767, -199, -1, 3276800)
CAST_TEST(decimal128_to_int32, __int128, DRAKEN_DECIMAL128, int32_t, DRAKEN_INT32, dctx(2, 0, 0), -214748364899LL, INT32_MIN, 100, 1, 214748364800LL)
CAST_TEST(decimal_to_float32, int64_t, DRAKEN_DECIMAL, float, DRAKEN_FLOAT32, dctx(2, 0, 0), 150, 1.5f, -25, -0.25f, NOBAD)
CAST_TEST(decimal128_to_float32, __int128, DRAKEN_DECIMAL128, float, DRAKEN_FLOAT32, dctx(0, 0, 0), 3, 3.0f, -8, -8.0f, NOBAD)

// --- temporal fixed -> fixed --------------------------------------------------
CAST_TEST(time64_to_int64, int64_t, DRAKEN_TIME64, int64_t, DRAKEN_INT64, NOCTX, 3723000000LL, 3723000000LL, 0, 0, NOBAD)
// us -> s narrows by floor (toward -inf): -1us is second -1, not 0.
void test_draken_cast_timestamp_rescale() {
    run_cast<int64_t, int64_t>(draken_cast_timestamp_rescale, uctx(2, 0), DRAKEN_TIMESTAMP64,
                               DRAKEN_TIMESTAMP64, 1500000, 1, -1, -1, NOBAD);
    // s -> ms widens exactly, and the result carries the TARGET unit.
    binary_op_ctx w = uctx(0, 1);
    DrakenVector* v = dense<int64_t>({2}, DRAKEN_TIMESTAMP64);
    VecResult r = draken_cast_timestamp_rescale(&w, v);
    CHECK(!is_error(r)); CHECK(val_at<int64_t>(r, 0) == 2000); CHECK(r.ts_unit == 1);
    free_res(r);
    expect_error(draken_cast_timestamp_rescale(nullptr, v));   // units are mandatory
    free_vector(v);
    // An instant the finer unit cannot hold raises, at either end; the last that fits does not.
    binary_op_ctx ns = uctx(2, 3);
    const int64_t fits = INT64_MAX / 1000;
    for (int64_t bad : {fits + 1, -fits - 1, INT64_MIN}) {
        v = dense<int64_t>({0, bad}, DRAKEN_TIMESTAMP64);
        expect_error(draken_cast_timestamp_rescale(&ns, v));
        free_vector(v);
    }
    v = dense<int64_t>({fits, -fits}, DRAKEN_TIMESTAMP64);
    r = draken_cast_timestamp_rescale(&ns, v);
    CHECK(!is_error(r)); CHECK(val_at<int64_t>(r, 0) == fits * 1000); CHECK(val_at<int64_t>(r, 1) == -fits * 1000);
    free_res(r);
    // Garbage under a NULL is not an instant.
    uint8_t valid = 0x1;
    static_cast<int64_t*>(v->data)[1] = INT64_MAX;
    v->validity = &valid;
    r = draken_cast_timestamp_rescale(&ns, v);
    CHECK(!is_error(r));
    free_res(r);
    v->validity = nullptr;
    free_vector(v);
}
// A DATE is midnight of its day; one the unit cannot hold raises. 106751 days is the last in ns.
void test_cast_date32_to_timestamp_range() {
    cast_timestamp_ctx ns{};
    ns.unit = 1;
    DrakenVector* v = dense<int32_t>({106751, -106751}, DRAKEN_DATE32);
    VecResult r = draken_cast_date32_to_timestamp(&ns, v);
    CHECK(!is_error(r)); CHECK(val_at<int64_t>(r, 0) == 106751LL * 86400000000000LL); CHECK(r.ts_unit == 3);
    free_res(r);
    free_vector(v);
    for (int32_t bad : {106752, -106752}) {
        v = dense<int32_t>({0, bad}, DRAKEN_DATE32);
        expect_error(draken_cast_date32_to_timestamp(&ns, v));
        r = draken_cast_date32_to_timestamp(nullptr, v);   // microseconds hold it
        CHECK(!is_error(r)); CHECK(val_at<int64_t>(r, 1) == bad * 86400000000LL);
        free_res(r);
        free_vector(v);
    }
    // Garbage under a NULL is not a date.
    v = dense<int32_t>({0, INT32_MAX}, DRAKEN_DATE32);
    const uint8_t valid[] = {1, 0};
    set_validity(v, valid, 2);
    r = draken_cast_date32_to_timestamp(&ns, v);
    CHECK(!is_error(r)); CHECK(val_at<int64_t>(r, 0) == 0);
    free_res(r);
    free_vector(v);
}
void test_cast_timestamp_rescale_dict_shape_preserved() {
    run_cast_dict<int64_t, int64_t>(draken_cast_timestamp_rescale, uctx(2, 0), DRAKEN_TIMESTAMP64,
                                    DRAKEN_TIMESTAMP64, 1500000, 1, -1, -1);
}
// Time of day in microseconds; floor keeps a pre-epoch instant inside 0..day.
CAST_TEST(timestamp_to_time64, int64_t, DRAKEN_TIMESTAMP64, int64_t, DRAKEN_TIME64, uctx(0, 0), 3723, 3723000000LL, -1, 86399000000LL, NOBAD)

// --- fixed -> VARCHAR / VARBINARY ---------------------------------------------
CAST_TO_STR_TEST(integer_to_string, int16_t, DRAKEN_INT16, DRAKEN_VARCHAR, NOCTX, -7, "-7", 32767, "32767")
CAST_TO_STR_TEST(integer_to_blob, int32_t, DRAKEN_INT32, DRAKEN_VARBINARY, NOCTX, INT32_MIN, "-2147483648", 42, "42")
CAST_TO_STR_TEST(int64_to_blob, int64_t, DRAKEN_INT64, DRAKEN_VARBINARY, NOCTX, 1234567890123456LL, "1234567890123456", -5, "-5")
// A UINT64 above INT64_MAX must not print negative.
CAST_TO_STR_TEST(uint_to_string, uint64_t, DRAKEN_UINT64, DRAKEN_VARCHAR, NOCTX, 18446744073709551615ull, "18446744073709551615", 0u, "0")
CAST_TO_STR_TEST(uint_to_blob, uint8_t, DRAKEN_UINT8, DRAKEN_VARBINARY, NOCTX, 255, "255", 7, "7")
// Trailing zeros trimmed; a bare "x." gets one "0".
CAST_TO_STR_TEST(float64_to_blob, double, DRAKEN_FLOAT64, DRAKEN_VARBINARY, NOCTX, 1.5, "1.5", -2.0, "-2.0")
// EXACTLY `scale` fractional digits, trailing zeros kept.
CAST_TO_STR_TEST(decimal_to_string, int64_t, DRAKEN_DECIMAL, DRAKEN_VARCHAR, dctx(2, 0, 0), 150, "1.50", -5, "-0.05")
CAST_TO_STR_TEST(decimal128_to_string, __int128, DRAKEN_DECIMAL128, DRAKEN_VARCHAR, dctx(1, 0, 0), 30, "3.0", kTenPow20 * 10 + 5, "100000000000000000000.5")
CAST_TO_STR_TEST(decimal_to_blob, int64_t, DRAKEN_DECIMAL, DRAKEN_VARBINARY, dctx(0, 0, 0), 42, "42", -7, "-7")
CAST_TO_STR_TEST(decimal128_to_blob, __int128, DRAKEN_DECIMAL128, DRAKEN_VARBINARY, dctx(3, 0, 0), 1, "0.001", -1500, "-1.500")
CAST_TO_STR_TEST_NULLCTX(ipv4_to_string, uint32_t, DRAKEN_UINT32, DRAKEN_VARCHAR, 0xC0A80105u, "192.168.1.5", 0xFFFFFFFFu, "255.255.255.255")
CAST_TO_STR_TEST_NULLCTX(ipv4_to_blob, uint32_t, DRAKEN_UINT32, DRAKEN_VARBINARY, 0xC0A80105u, "192.168.1.5", 0u, "0.0.0.0")
// 19782 days = 2024-02-29 (19723 to 2024-01-01, +31 +28).
CAST_TO_STR_TEST_NULLCTX(date_to_string, int32_t, DRAKEN_DATE32, DRAKEN_VARCHAR, 0, "1970-01-01", 19782, "2024-02-29")
CAST_TO_STR_TEST_NULLCTX(date_to_blob, int32_t, DRAKEN_DATE32, DRAKEN_VARBINARY, 1, "1970-01-02", 19782, "2024-02-29")
CAST_TO_STR_TEST_NULLCTX(time_to_string, int64_t, DRAKEN_TIME64, DRAKEN_VARCHAR, 3723000000LL, "01:02:03.000000", 86399500000LL, "23:59:59.500000")
// A null ctx reads the payload as microseconds.
CAST_TO_STR_TEST_NULLCTX(timestamp_to_blob, int64_t, DRAKEN_TIMESTAMP64, DRAKEN_VARBINARY, 1000000LL, "1970-01-01T00:00:01.000000", -1, "1969-12-31T23:59:59.999999")
// 1d 2h 30m = 95,400,000,000 us; 14 months = 1 year 2 months.
static const DrakenIntervalSlot kIvDay{0, 95400000000LL};
static const DrakenIntervalSlot kIvMonths{14, 0};
CAST_TO_STR_TEST_NULLCTX(interval_to_string, DrakenIntervalSlot, DRAKEN_INTERVAL, DRAKEN_VARCHAR, kIvDay, "P1DT2H30M", kIvMonths, "P1Y2M")
CAST_TO_STR_TEST_NULLCTX(interval_to_blob, DrakenIntervalSlot, DRAKEN_INTERVAL, DRAKEN_VARBINARY, kIvDay, "P1DT2H30M", kIvMonths, "P1Y2M")
static const U16 kUuidSeq{{0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff}};
static const U16 kUuidAscii{{'A', 'B', 'C', 'D', 'E', 'F', 'G', 'H', 'I', 'J', 'K', 'L', 'M', 'N', 'O', 'P'}};
static const U16 kUuidLower{{'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 'k', 'l', 'm', 'n', 'o', 'p'}};
// Canonical text is lowercase 8-4-4-4-12; 'A'..'P' are bytes 0x41..0x50.
CAST_TO_STR_TEST_NULLCTX(uuid_to_string, U16, DRAKEN_UUID, DRAKEN_VARCHAR, kUuidSeq, "00112233-4455-6677-8899-aabbccddeeff", kUuidAscii, "41424344-4546-4748-494a-4b4c4d4e4f50")
// -> VARBINARY is the raw 16 bytes.
CAST_TO_STR_TEST_NULLCTX(uuid_to_blob, U16, DRAKEN_UUID, DRAKEN_VARBINARY, kUuidAscii, "ABCDEFGHIJKLMNOP", kUuidLower, "abcdefghijklmnop")
// BOOL -> VARBINARY: "true"/"false", always a 2-value dictionary whatever the input shape.
void test_draken_cast_bool_to_blob() {
    DrakenVector* v = null_mid(dense<uint8_t>({1, 1, 0}, DRAKEN_BOOL));
    VecResult r = draken_cast_bool_to_blob(nullptr, v);
    CHECK(!is_error(r)); CHECK(r.type == DRAKEN_VARBINARY); CHECK(r.length == 3);
    check_str_row(r, 0, "true"); check_str_row(r, 1, nullptr); check_str_row(r, 2, "false");
    free_res(r); free_vector(v);
}
void test_cast_bool_to_blob_dict_input() {
    DrakenVector* v = dict<uint8_t>({0, 1}, DRAKEN_BOOL);
    VecResult r = draken_cast_bool_to_blob(nullptr, v);
    CHECK(!is_error(r)); CHECK(r.length == 5); CHECK(r.data_length == 2);
    const char* exp[2] = {"false", "true"};
    for (uint32_t i = 0; i < 5; ++i) CHECK(res_row(r, i) == exp[kDict[i]]);
    free_res(r); free_vector(v);
}

// --- string-family -> fixed ---------------------------------------------------
// Surrounding ASCII whitespace and a leading '+' are tolerated.
STR_CAST_TEST(string_to_float64, DRAKEN_VARCHAR, double, DRAKEN_FLOAT64, NOCTX, " 1.5 ", 1.5, "+2e3", 2000.0, "abc")
STR_CAST_TEST(string_to_float32, DRAKEN_VARCHAR, float, DRAKEN_FLOAT32, NOCTX, "1.5", 1.5f, "-0.25", -0.25f, "abc")
STR_CAST_TEST(string_to_uint8,  DRAKEN_VARCHAR, uint8_t,  DRAKEN_UINT8,  NOCTX, "0", 0, "255", 255, "256")
STR_CAST_TEST(string_to_uint16, DRAKEN_VARCHAR, uint16_t, DRAKEN_UINT16, NOCTX, "1", 1, "65535", 65535, "-1")
STR_CAST_TEST(string_to_uint32, DRAKEN_VARCHAR, uint32_t, DRAKEN_UINT32, NOCTX, "7", 7u, "4294967295", 4294967295u, "4294967296")
STR_CAST_TEST(string_to_uint64, DRAKEN_VARCHAR, uint64_t, DRAKEN_UINT64, NOCTX, "0", 0u, "18446744073709551615", 18446744073709551615ull, "18446744073709551616")
STR_CAST_TEST(string_to_int8,  DRAKEN_VARCHAR, int8_t,  DRAKEN_INT8,  NOCTX, "-128", -128, "127", 127, "128")
STR_CAST_TEST(string_to_int16, DRAKEN_VARCHAR, int16_t, DRAKEN_INT16, NOCTX, "-32768", -32768, "32767", 32767, "x1")
STR_CAST_TEST(string_to_int32, DRAKEN_VARCHAR, int32_t, DRAKEN_INT32, NOCTX, "-2147483648", INT32_MIN, "2147483647", INT32_MAX, "2147483648")
// Strict dotted-decimal: a leading zero in an octet is refused.
STR_CAST_TEST(string_to_ipv4, DRAKEN_VARCHAR, uint32_t, DRAKEN_UINT32, NOCTX, "192.168.1.5", 0xC0A80105u, "0.0.0.0", 0u, "192.168.01.5")
// Strict 36-char form, either case; anything else is refused.
STR_CAST_TEST(string_to_uuid, DRAKEN_VARCHAR, U16, DRAKEN_UUID, NOCTX, "00112233-4455-6677-8899-aabbccddeeff", kUuidSeq, "00112233-4455-6677-8899-AABBCCDDEEFF", kUuidSeq, "0011")
// Exactly 16 raw bytes.
STR_CAST_TEST(blob_to_uuid, DRAKEN_VARBINARY, U16, DRAKEN_UUID, NOCTX, "ABCDEFGHIJKLMNOP", kUuidAscii, "abcdefghijklmnop", kUuidLower, "short")
// Exact text -> fixed-point at DECIMAL(6,2); a third fractional digit would be dropped, so it raises.
void test_draken_cast_string_to_decimal() {
    binary_op_ctx c = dctx(0, 2, 6); binary_op_ctx t = c; t.safe = 1;
    run_str_cast<int64_t>(draken_cast_string_to_decimal, &c, &t, DRAKEN_VARCHAR, DRAKEN_DECIMAL,
                          "1.5", 150, " -0.25 ", -25, "1.255");
    // Exponent notation and trailing-zero re-padding are accepted.
    const char* ok[2] = {"1e2", "1.250"};
    DrakenVector* v = make_string_dense(ok, 2, DRAKEN_VARCHAR);
    VecResult r = draken_cast_string_to_decimal(&c, v);
    CHECK(!is_error(r)); CHECK(val_at<int64_t>(r, 0) == 10000); CHECK(val_at<int64_t>(r, 1) == 125);
    free_res(r); free_string_vec(v);
    // Past the declared precision, and malformed text, both raise.
    const char* bads[2] = {"99999", "abc"};
    for (const char* b : bads) {
        v = make_string_dense(&b, 1, DRAKEN_VARCHAR);
        expect_error(draken_cast_string_to_decimal(&c, v));
        free_string_vec(v);
    }
}
void test_cast_string_to_decimal_dict_shape_preserved() {
    binary_op_ctx c = dctx(0, 2, 6);
    run_str_cast_dict<int64_t>(draken_cast_string_to_decimal, &c, DRAKEN_VARCHAR, DRAKEN_DECIMAL,
                               "1.5", 150, "-0.25", -25);
}
// ISO date; TRY_CAST rides format_ctx.safe (this kernel takes the FORMAT ctx).
void test_draken_cast_string_to_date32() {
    format_ctx* t = kernel_alloc_format_ctx(2, nullptr, 0, /*safe=*/1);
    CHECK(t != nullptr);
    run_str_cast<int32_t>(draken_cast_string_to_date32, nullptr, t, DRAKEN_VARCHAR, DRAKEN_DATE32,
                          "1970-01-02", 1, "2024-02-29", 19782, "2024-13-01");
    kernel_free_context(t);
    // CAST ... FORMAT: the pattern drives the parse.
    const char* pat = "DD/MM/YYYY";
    format_ctx* f = kernel_alloc_format_ctx(2, pat, strlen(pat), 0);
    CHECK(f != nullptr);
    const char* in[1] = {"29/02/2024"};
    DrakenVector* v = make_string_dense(in, 1, DRAKEN_VARCHAR);
    VecResult r = draken_cast_string_to_date32(f, v);
    CHECK(!is_error(r)); CHECK(r.type == DRAKEN_DATE32); CHECK(val_at<int32_t>(r, 0) == 19782);
    free_res(r); free_string_vec(v); kernel_free_context(f);
}
void test_cast_string_to_date32_dict_shape_preserved() {
    run_str_cast_dict<int32_t>(draken_cast_string_to_date32, nullptr, DRAKEN_VARCHAR, DRAKEN_DATE32,
                               "1970-01-02", 1, "2024-02-29", 19782);
}
// "HH:MM:SS[.ffffff]" -> microseconds since midnight. No TRY_CAST disposition.
void test_draken_cast_string_to_time64() {
    run_str_cast<int64_t>(draken_cast_string_to_time64, nullptr, nullptr, DRAKEN_VARCHAR, DRAKEN_TIME64,
                          "01:02:03", 3723000000LL, "23:59:59.5", 86399500000LL, "24:00:00");
}
void test_cast_string_to_time64_dict_shape_preserved() {
    run_str_cast_dict<int64_t>(draken_cast_string_to_time64, nullptr, DRAKEN_VARCHAR, DRAKEN_TIME64,
                               "01:02:03", 3723000000LL, "23:59:59.5", 86399500000LL);
}
// ISO-8601, 'T' or space separator; always microsecond TIMESTAMP64.
void test_draken_cast_string_to_timestamp() {
    format_ctx* t = kernel_alloc_format_ctx(2, nullptr, 0, /*safe=*/1);
    CHECK(t != nullptr);
    run_str_cast<int64_t>(draken_cast_string_to_timestamp, nullptr, t, DRAKEN_VARCHAR, DRAKEN_TIMESTAMP64,
                          "1970-01-01T00:00:01", 1000000LL, "1970-01-02 00:00:00.5", 86400500000LL, "nope");
    kernel_free_context(t);
    // A zone suffix is honoured by normalising to UTC: 01:00 at +01:00 is the epoch.
    const char* in[1] = {"1970-01-01T01:00:00+01:00"};
    DrakenVector* v = make_string_dense(in, 1, DRAKEN_VARCHAR);
    VecResult r = draken_cast_string_to_timestamp(nullptr, v);
    CHECK(!is_error(r)); CHECK(r.ts_unit == 2); CHECK(val_at<int64_t>(r, 0) == 0);
    free_res(r); free_string_vec(v);
}
void test_cast_string_to_timestamp_dict_shape_preserved() {
    run_str_cast_dict<int64_t>(draken_cast_string_to_timestamp, nullptr, DRAKEN_VARCHAR, DRAKEN_TIMESTAMP64,
                               "1970-01-01T00:00:01", 1000000LL, "1970-01-02 00:00:00.5", 86400500000LL);
}

// --- string-family retags: identical bytes, new tag ---------------------------
static void run_retag(cast_fn fn, DrakenType st, DrakenType dt) {
    const char* rows[3] = {"short", "", "longer than twelve bytes"};   // inline, NULL, arena
    DrakenVector* v = null_mid(make_string_dense(rows, 3, st));
    VecResult r = fn(nullptr, v);
    CHECK(!is_error(r)); CHECK(r.type == dt); CHECK(r.length == 3);
    check_str_row(r, 0, "short"); check_str_row(r, 1, nullptr);
    check_str_row(r, 2, "longer than twelve bytes");
    free_res(r); free_string_vec(v);
}
static void run_retag_dict(cast_fn fn, DrakenType st, DrakenType dt) {
    DrakenVector* v = str_dict("short", "longer than twelve bytes", st);
    VecResult r = fn(nullptr, v);
    CHECK(!is_error(r)); CHECK(r.type == dt); CHECK(r.length == 5); CHECK(r.data_length == 2);
    const char* exp[2] = {"short", "longer than twelve bytes"};
    for (uint32_t i = 0; i < 5; ++i) CHECK(res_row(r, i) == exp[kDict[i]]);
    free_res(r); free_string_vec(v);
}
void test_draken_cast_string_to_varchar() { run_retag(draken_cast_string_to_varchar, DRAKEN_NVARCHAR, DRAKEN_VARCHAR); }
void test_cast_string_to_varchar_dict_shape_preserved() { run_retag_dict(draken_cast_string_to_varchar, DRAKEN_VARBINARY, DRAKEN_VARCHAR); }
void test_draken_cast_string_to_blob() { run_retag(draken_cast_string_to_blob, DRAKEN_VARCHAR, DRAKEN_VARBINARY); }
void test_cast_string_to_blob_dict_shape_preserved() { run_retag_dict(draken_cast_string_to_blob, DRAKEN_NVARCHAR, DRAKEN_VARBINARY); }
// -> NVARCHAR validates UTF-8 on the rows that are read, and raises on the first bad one.
void test_draken_cast_string_to_nvarchar() {
    run_retag(draken_cast_string_to_nvarchar, DRAKEN_VARCHAR, DRAKEN_NVARCHAR);
    const char* rows[3] = {"h\xC3\xA9llo", "\xC3\x28", "ok"};   // row 1: invalid UTF-8
    DrakenVector* v = null_mid(make_string_dense(rows, 3, DRAKEN_VARBINARY));
    VecResult r = draken_cast_string_to_nvarchar(nullptr, v);   // invalid bytes sit under the NULL
    CHECK(!is_error(r)); CHECK(r.type == DRAKEN_NVARCHAR);
    check_str_row(r, 0, "h\xC3\xA9llo"); check_str_row(r, 1, nullptr); check_str_row(r, 2, "ok");
    free_res(r);
    free(v->validity); v->validity = nullptr;                   // now row 1 is read
    expect_error(draken_cast_string_to_nvarchar(nullptr, v));
    free_string_vec(v);
}
void test_cast_string_to_nvarchar_dict_shape_preserved() { run_retag_dict(draken_cast_string_to_nvarchar, DRAKEN_VARCHAR, DRAKEN_NVARCHAR); }

// -> VARIANT keeps the bytes; a value that is not JSON raises, or is NULL under TRY_CAST.
void test_draken_cast_string_to_variant() {
    const char* rows[3] = {"{\"b\":1, \"a\":1.10}", "{\"a\" 1}", " 7 "};   // row 1: not JSON
    DrakenVector* v = null_mid(make_string_dense(rows, 3, DRAKEN_VARCHAR));
    VecResult r = draken_cast_string_to_variant(nullptr, v);    // the bad text sits under the NULL
    CHECK(!is_error(r)); CHECK(r.type == DRAKEN_VARIANT); CHECK(r.length == 3);
    check_str_row(r, 0, rows[0]); check_str_row(r, 1, nullptr); check_str_row(r, 2, rows[2]);
    free_res(r);
    free(v->validity); v->validity = nullptr;                   // now row 1 is read
    expect_error(draken_cast_string_to_variant(nullptr, v));
    binary_op_ctx t{}; t.safe = 1;
    r = draken_cast_string_to_variant(&t, v);
    CHECK(!is_error(r)); CHECK(r.type == DRAKEN_VARIANT);
    check_str_row(r, 0, rows[0]); check_str_row(r, 1, nullptr); check_str_row(r, 2, rows[2]);
    free_res(r); free_string_vec(v);
}
void test_cast_string_to_variant_dict_shape_preserved() {
    DrakenVector* v = str_dict("[1]", "{\"long\":\"than twelve bytes\"}", DRAKEN_NVARCHAR);
    VecResult r = draken_cast_string_to_variant(nullptr, v);
    CHECK(!is_error(r)); CHECK(r.type == DRAKEN_VARIANT); CHECK(r.length == 5); CHECK(r.data_length == 2);
    const char* exp[2] = {"[1]", "{\"long\":\"than twelve bytes\"}"};
    for (uint32_t i = 0; i < 5; ++i) CHECK(res_row(r, i) == exp[kDict[i]]);
    free_res(r); free_string_vec(v);
}

// --- ARRAY <-> VARCHAR --------------------------------------------------------
// ARRAY parent: data is int32 offsets[k+1]; the elements are the child vector.
static DrakenVector* make_array_parent(std::initializer_list<int32_t> offsets,
                                       const uint32_t* codes, uint32_t n) {
    DrakenVector* p = make_vec<int32_t>(offsets, DRAKEN_ARRAY, codes, n);
    p->data_length = static_cast<uint32_t>(offsets.size()) - 1u;
    return p;
}
// Rows render as a bracketed literal; strings single-quoted with \ escaping of ' and \.
void test_draken_cast_array_to_varchar() {
    const char* elems[3] = {"Apollo 11", "it's", "x"};
    DrakenVector* child = make_string_dense(elems, 3, DRAKEN_VARCHAR);
    DrakenVector* parent = null_mid(make_array_parent({0, 2, 2, 3}, kIdent, 3));
    VecResult r = draken_cast_array_to_varchar(nullptr, parent, child);
    CHECK(!is_error(r)); CHECK(r.type == DRAKEN_VARCHAR); CHECK(r.length == 3);
    check_str_row(r, 0, "['Apollo 11', 'it\\'s']"); check_str_row(r, 1, nullptr);
    check_str_row(r, 2, "['x']");
    free_res(r); free_vector(parent); free_string_vec(child);
    // Integer elements; a NULL element renders as null; an empty list as [].
    DrakenVector* ichild = null_mid(dense<int64_t>({1, 0, -3}, DRAKEN_INT64));
    parent = make_array_parent({0, 3, 3}, kIdent, 2);
    r = draken_cast_array_to_varchar(nullptr, parent, ichild);
    CHECK(!is_error(r));
    check_str_row(r, 0, "[1, null, -3]"); check_str_row(r, 1, "[]");
    free_res(r);
    expect_error(draken_cast_array_to_varchar(nullptr, ichild, ichild));   // parent must be ARRAY
    free_vector(parent); free_vector(ichild);
}
void test_cast_array_to_varchar_dict_shape_preserved() {
    DrakenVector* child = dense<int64_t>({7, 8, 9}, DRAKEN_INT64);
    DrakenVector* parent = make_array_parent({0, 1, 3}, kDict, 5);   // 2 lists read by 5 rows
    VecResult r = draken_cast_array_to_varchar(nullptr, parent, child);
    CHECK(!is_error(r)); CHECK(r.length == 5); CHECK(r.data_length == 2);
    const char* exp[2] = {"[7]", "[8, 9]"};
    for (uint32_t i = 0; i < 5; ++i) CHECK(res_row(r, i) == exp[kDict[i]]);
    free_res(r); free_vector(parent); free_vector(child);
}

// CAST(<json text> AS ARRAY<INT64>): a JSON null element is a NULL element, a NULL
// row stays NULL, and a root that is not an array fails the row (TRY_CAST: NULL row).
void test_draken_cast_to_array() {
    cast_array_ctx c{DRAKEN_INT64, 0};
    const char* rows[3] = {"[1, 2, null]", "{\"a\": 1}", "[]"};   // row 1 sits under a NULL
    DrakenVector* v = null_mid(make_string_dense(rows, 3, DRAKEN_VARCHAR));
    VecResult r = draken_cast_to_array(&c, v);
    CHECK(!is_error(r)); CHECK(r.type == DRAKEN_ARRAY); CHECK(r.length == 3);
    CHECK(!res_null(r, 0)); CHECK(res_null(r, 1)); CHECK(!res_null(r, 2));
    const int32_t* off = static_cast<const int32_t*>(r.data);
    CHECK(off[0] == 0); CHECK(off[1] == 3); CHECK(off[2] == 3); CHECK(off[3] == 3);
    CHECK(r.child != nullptr); CHECK(r.child->type == DRAKEN_INT64); CHECK(r.child->length == 3);
    CHECK(val_at<int64_t>(*r.child, 0) == 1); CHECK(val_at<int64_t>(*r.child, 1) == 2);
    CHECK(!res_null(*r.child, 0)); CHECK(!res_null(*r.child, 1)); CHECK(res_null(*r.child, 2));
    free_res(r);
    free(v->validity); v->validity = nullptr;      // the JSON object row is now read
    expect_error(draken_cast_to_array(&c, v));
    c.safe = 1;
    r = draken_cast_to_array(&c, v);
    CHECK(!is_error(r)); CHECK(!res_null(r, 0)); CHECK(res_null(r, 1)); CHECK(!res_null(r, 2));
    free_res(r);
    expect_error(draken_cast_to_array(nullptr, v));   // the element type is mandatory
    free_string_vec(v);
}
// --- the ten tests that used to call their kernel and assert nothing -------------------

// Optional '-' then digits, nothing else; the int64 bounds are exact.
void test_draken_cast_string_to_int64() {
    binary_op_ctx c{}, t{};
    t.safe = 1;
    run_str_cast<int64_t>(draken_cast_string_to_int64, &c, &t, DRAKEN_VARCHAR, DRAKEN_INT64,
                          "42", 42, "-7", -7, "x1");
    run_str_cast<int64_t>(draken_cast_string_to_int64, &c, &t, DRAKEN_VARCHAR, DRAKEN_INT64,
                          "9223372036854775807", INT64_MAX, "-9223372036854775808", INT64_MIN,
                          "9223372036854775808");
    run_str_cast_dict<int64_t>(draken_cast_string_to_int64, &c, DRAKEN_VARCHAR, DRAKEN_INT64,
                               "0", 0, "-15", -15);
    for (const char* bad : {"", "-", "+5", " 5", "5 ", "1.0", "1e3", "-9223372036854775809"}) {
        const char* rows[1] = {bad};
        DrakenVector* v = make_string_dense(rows, 1, DRAKEN_VARCHAR);
        expect_error(draken_cast_string_to_int64(&c, v));
        free_string_vec(v);
    }
}

// true/false/1/0/yes/no/on/off, letters in either case; anything else raises (TRY_CAST: NULL).
void test_draken_cast_string_to_bool() {
    binary_op_ctx c{}, t{};
    t.safe = 1;
    const struct { const char* text; bool want; } tokens[] = {
        {"true", true}, {"TRUE", true}, {"1", true}, {"yes", true}, {"On", true},
        {"false", false}, {"False", false}, {"0", false}, {"NO", false}, {"off", false},
    };
    for (const auto& tok : tokens) {
        const char* rows[3] = {tok.text, "maybe", tok.text};
        DrakenVector* v = null_mid(make_string_dense(rows, 3, DRAKEN_VARCHAR));
        VecResult r = draken_cast_string_to_bool(&c, v);
        CHECK(!is_error(r)); CHECK(r.type == DRAKEN_BOOL); CHECK(r.length == 3);
        CHECK(!res_null(r, 0) && bool_at(r, 0) == tok.want);
        CHECK(res_null(r, 1));                       // the NULL row's "maybe" is never judged
        CHECK(!res_null(r, 2) && bool_at(r, 2) == tok.want);
        free_res(r); free_string_vec(v);
    }
    for (const char* bad : {"maybe", "", "t", "2", "true "}) {
        const char* rows[2] = {"yes", bad};
        DrakenVector* v = make_string_dense(rows, 2, DRAKEN_VARCHAR);
        expect_error(draken_cast_string_to_bool(&c, v));
        VecResult r = draken_cast_string_to_bool(&t, v);
        CHECK(!is_error(r)); CHECK(bool_at(r, 0)); CHECK(res_null(r, 1));
        free_res(r); free_string_vec(v);
    }
    DrakenVector* d = str_dict("on", "off", DRAKEN_VARCHAR);
    VecResult r = draken_cast_string_to_bool(&c, d);
    CHECK(!is_error(r)); CHECK(r.length == 5); CHECK(r.data_length == 2);
    for (uint32_t i = 0; i < 5; ++i) CHECK(bool_at(r, i) == (kDict[i] == 0));
    free_res(r); free_string_vec(d);
}

// DATE32 -> INT64: the day number, widened.
void test_draken_cast_date32_to_int64() {
    run_cast<int32_t, int64_t>(draken_cast_date32_to_int64, NOCTX, DRAKEN_DATE32, DRAKEN_INT64,
                               19000, 19000, -1, -1, NOBAD);
    run_cast_dict<int32_t, int64_t>(draken_cast_date32_to_int64, NOCTX, DRAKEN_DATE32, DRAKEN_INT64,
                                    0, 0, 365, 365);
}

// DATE32 -> TIMESTAMP64: midnight of the day in the ctx's unit (none: microseconds).
void test_draken_cast_date32_to_timestamp() {
    const struct { int unit; int64_t per_day; uint8_t ts_unit; } units[] = {
        {0, 86400000000LL, 2}, {2, 86400000000LL, 2}, {3, 86400000LL, 1}, {4, 86400LL, 0},
        {1, 86400000000000LL, 3},
    };
    for (const auto& u : units) {
        cast_timestamp_ctx c{};
        c.unit = u.unit;
        DrakenVector* v = null_mid(dense<int32_t>({2, 7, -1}, DRAKEN_DATE32));
        VecResult r = draken_cast_date32_to_timestamp(u.unit == 0 ? nullptr : &c, v);
        CHECK(!is_error(r)); CHECK(r.type == DRAKEN_TIMESTAMP64); CHECK(r.ts_unit == u.ts_unit);
        const int64_t first = 2 * u.per_day, last = -u.per_day;
        check_row<int64_t>(r, 0, &first); check_row<int64_t>(r, 1, nullptr); check_row<int64_t>(r, 2, &last);
        free_res(r); free_vector(v);
    }
    // A date the unit cannot hold: INT32_MAX days in nanoseconds.
    cast_timestamp_ctx ns{};
    ns.unit = 1;
    DrakenVector* far = dense<int32_t>({1, INT32_MAX}, DRAKEN_DATE32);
    expect_error(draken_cast_date32_to_timestamp(&ns, far));
    free_vector(far);
}

// TIMESTAMP64 -> INT64: the stored ticks, whatever their unit.
void test_draken_cast_timestamp_to_int64() {
    run_cast<int64_t, int64_t>(draken_cast_timestamp_to_int64, NOCTX, DRAKEN_TIMESTAMP64, DRAKEN_INT64,
                               1700000000000000LL, 1700000000000000LL, -9, -9, NOBAD);
    run_cast_dict<int64_t, int64_t>(draken_cast_timestamp_to_int64, NOCTX, DRAKEN_TIMESTAMP64,
                                    DRAKEN_INT64, 0, 0, 5, 5);
}

// TIMESTAMP64 -> VARCHAR: "YYYY-MM-DDTHH:MM:SS.ffffff"; no ctx reads the ticks as microseconds.
void test_draken_cast_timestamp_to_string() {
    run_cast_to_str<int64_t>(draken_cast_timestamp_to_string, nullptr, DRAKEN_TIMESTAMP64, DRAKEN_VARCHAR,
                             0, "1970-01-01T00:00:00.000000", 1000001, "1970-01-01T00:00:01.000001");
    run_cast_to_str<int64_t>(draken_cast_timestamp_to_string, nullptr, DRAKEN_TIMESTAMP64, DRAKEN_VARCHAR,
                             -1, "1969-12-31T23:59:59.999999", 86400000000LL, "1970-01-02T00:00:00.000000");
    run_cast_to_str_dict<int64_t>(draken_cast_timestamp_to_string, nullptr, DRAKEN_TIMESTAMP64, DRAKEN_VARCHAR,
                                  0, "1970-01-01T00:00:00.000000", 1, "1970-01-01T00:00:00.000001");
    format_ctx* seconds = kernel_alloc_format_ctx(0 /* s */, nullptr, 0, 0);
    run_cast_to_str<int64_t>(draken_cast_timestamp_to_string, seconds, DRAKEN_TIMESTAMP64, DRAKEN_VARCHAR,
                             86400, "1970-01-02T00:00:00.000000", -1, "1969-12-31T23:59:59.000000");
    kernel_free_context(seconds);
}

// TIMESTAMP64 -> DATE32: the day, floored (a pre-epoch instant is the day before).
void test_draken_cast_timestamp_to_date32() {
    run_cast<int64_t, int32_t>(draken_cast_timestamp_to_date32, uctx(2, 0), DRAKEN_TIMESTAMP64, DRAKEN_DATE32,
                               86400000000LL + 5, 1, -1, -1, NOBAD);
    run_cast<int64_t, int32_t>(draken_cast_timestamp_to_date32, uctx(0, 0), DRAKEN_TIMESTAMP64, DRAKEN_DATE32,
                               86400 * 3, 3, -86401, -2, NOBAD);
    run_cast_dict<int64_t, int32_t>(draken_cast_timestamp_to_date32, uctx(2, 0), DRAKEN_TIMESTAMP64,
                                    DRAKEN_DATE32, 0, 0, 86400000000LL, 1);
}

// The to-VARCHAR dispatcher: a string is handed back as it is, the rest go to their casts.
void test_draken_cast_to_varchar() {
    const char* rows[2] = {"a", "bc"};
    DrakenVector* s = make_string_dense(rows, 2, DRAKEN_VARCHAR);
    VecResult same = draken_cast_to_varchar(nullptr, s);
    CHECK(!is_error(same)); CHECK(same.data == s->data);    // borrowed: nothing of `same` to free
    free_string_vec(s);
    run_cast_to_str<int64_t>(draken_cast_to_varchar, nullptr, DRAKEN_INT64, DRAKEN_VARCHAR, 1, "1", -20, "-20");
    run_cast_to_str<int32_t>(draken_cast_to_varchar, nullptr, DRAKEN_INT32, DRAKEN_VARCHAR, 7, "7", -8, "-8");
    run_cast_to_str<int32_t>(draken_cast_to_varchar, nullptr, DRAKEN_DATE32, DRAKEN_VARCHAR,
                             0, "1970-01-01", 19000, "2022-01-08");
    DrakenVector* u = dense<uint64_t>({1u}, DRAKEN_UINT64);   // a type the dispatcher has no arm for
    expect_error(draken_cast_to_varchar(nullptr, u));
    free_vector(u);
}

// --- contract edges kept apart so one divergence does not fail a kernel's main test ---
// A finite double with no float32 form raises through the string path too; TRY_CAST NULLs it.
void test_cast_string_to_float32_out_of_range() {
    const char* rows[2] = {"1.5", "1e39"};
    DrakenVector* v = make_string_dense(rows, 2, DRAKEN_VARCHAR);
    binary_op_ctx c{};
    expect_error(draken_cast_string_to_float32(&c, v));
    c.safe = 1;
    VecResult r = draken_cast_string_to_float32(&c, v);
    CHECK(!is_error(r)); CHECK(r.type == DRAKEN_FLOAT32);
    const float want = 1.5f;
    check_row<float>(r, 0, &want); check_row<float>(r, 1, nullptr);
    free_res(r); free_string_vec(v);
}
// result_helpers.h (kernel_live_slots): a slot no valid row reads is never range-checked.
void test_cast_uint_to_int64_null_row_not_judged() {
    DrakenVector* v = null_mid(dense<uint64_t>({1u, 9223372036854775808ull, 2u}, DRAKEN_UINT64));
    VecResult r = draken_cast_uint_to_int64(nullptr, v);
    CHECK(!is_error(r)); CHECK(res_null(r, 1)); CHECK(val_at<int64_t>(r, 2) == 2);
    free_res(r); free_vector(v);
}
void test_cast_float_to_float32_null_row_not_judged() {
    DrakenVector* v = null_mid(dense<double>({1.5, 1e39, 2.5}, DRAKEN_FLOAT64));
    VecResult r = draken_cast_float_to_float32(nullptr, v);
    CHECK(!is_error(r)); CHECK(res_null(r, 1)); CHECK(val_at<float>(r, 2) == 2.5f);
    free_res(r); free_vector(v);
}
// cast_numeric.cpp, float -> narrow signed: "Truncates toward zero ..., then range
// checks" — so 127.9 is 127 and -128.9 is -128, both inside INT8.
void test_cast_float_to_int8_truncates_before_range_check() {
    DrakenVector* v = dense<double>({127.9, -128.9}, DRAKEN_FLOAT64);
    VecResult r = draken_cast_float_to_int8(nullptr, v);
    CHECK(!is_error(r));
    CHECK(val_at<int8_t>(r, 0) == 127); CHECK(val_at<int8_t>(r, 1) == -128);
    free_res(r); free_vector(v);
}

// ===========================================================================
// Function kernels (func_fn_t). Each is called through the registry — the name
// the binder resolves — so an alias is tested as the name it is registered under.
// ===========================================================================
#define NUL std::nullopt

static func_fn reg(const char* name) {
    kernel_fn_t fn = nullptr; void* ctx = nullptr;
    if (!kernel_registry_lookup(name, &fn, &ctx) || fn == nullptr)
        throw std::runtime_error(std::string("not registered: ") + name);
    return fn;
}
static VecResult call(func_fn fn, void* ctx, std::initializer_list<const DrakenVector*> args) {
    return fn(ctx, args.begin(), static_cast<uint32_t>(args.size()));
}
// Frees a test's input vectors when it leaves scope.
struct Pool {
    std::vector<DrakenVector*> fixed, str;
    DrakenVector* f(DrakenVector* v) { fixed.push_back(v); return v; }
    DrakenVector* s(DrakenVector* v) { str.push_back(v); return v; }
    ~Pool() { for (auto* v : fixed) free_vector(v); for (auto* v : str) free_string_vec(v); }
};
static DrakenVector* strs(std::initializer_list<const char*> rows, DrakenType type = DRAKEN_VARCHAR) {
    std::vector<const char*> a(rows);
    return make_string_dense(a.data(), static_cast<uint32_t>(a.size()), type);
}
static DrakenVector* with_nulls(DrakenVector* v, std::initializer_list<uint8_t> valid) {
    std::vector<uint8_t> a(valid);
    set_validity(v, a.data(), static_cast<uint32_t>(a.size()));
    return v;
}
template <class T> DrakenVector* konst(T value, uint32_t n, DrakenType type) {
    const std::vector<uint32_t> zeros(n ? n : 1, 0u);
    return make_vec<T>({value}, type, zeros.data(), n);
}

// Expected column: one entry per row, NUL for a NULL row. `want_k` >= 0 also pins
// the physical value count (a dictionary that must survive). Frees the result.
template <class D>
void expect_vals(VecResult r, DrakenType dt, std::initializer_list<std::optional<D>> rows, int want_k = -1) {
    CHECK(!is_error(r)); CHECK(r.type == dt); CHECK(r.length == rows.size());
    if (want_k >= 0) CHECK(r.data_length == static_cast<uint32_t>(want_k));
    uint32_t i = 0;
    for (const auto& w : rows) { check_row<D>(r, i, w ? &*w : nullptr); ++i; }
    free_res(r);
}
// FLOAT64 results compare within 1e-9 (the kernels compute in double).
void expect_f64(VecResult r, std::initializer_list<std::optional<double>> rows, int want_k = -1) {
    CHECK(!is_error(r)); CHECK(r.type == DRAKEN_FLOAT64); CHECK(r.length == rows.size());
    if (want_k >= 0) CHECK(r.data_length == static_cast<uint32_t>(want_k));
    uint32_t i = 0;
    for (const auto& w : rows) {
        if (!w) { CHECK(res_null(r, i)); }
        else { CHECK(!res_null(r, i)); CHECK(std::fabs(val_at<double>(r, i) - *w) <= 1e-9); }
        ++i;
    }
    free_res(r);
}
void expect_strs(VecResult r, DrakenType dt, std::initializer_list<const char*> rows, int want_k = -1) {
    CHECK(!is_error(r)); CHECK(r.type == dt); CHECK(r.length == rows.size());
    if (want_k >= 0) CHECK(r.data_length == static_cast<uint32_t>(want_k));
    uint32_t i = 0;
    for (const char* w : rows) { check_str_row(r, i, w); ++i; }
    free_res(r);
}
// rows: 1 / 0 / -1 for NULL.
void expect_bools(VecResult r, std::initializer_list<int> rows, int want_k = -1) {
    CHECK(!is_error(r)); CHECK(r.type == DRAKEN_BOOL); CHECK(r.length == rows.size());
    if (want_k >= 0) CHECK(r.data_length == static_cast<uint32_t>(want_k));
    uint32_t i = 0;
    for (int w : rows) {
        if (w < 0) { CHECK(res_null(r, i)); }
        else { CHECK(!res_null(r, i)); CHECK(bool_at(r, i) == (w != 0)); }
        ++i;
    }
    free_res(r);
}
static binary_op_ctx opctx(int op_code) { binary_op_ctx c{}; c.op_code = op_code; return c; }

// --- draken_is_* -------------------------------------------------------------
// col = '' / col <> '': a NULL operand is UNKNOWN (cleared validity), not false.
static void run_is_empty(const char* name, bool e) {
    func_fn fn = reg(name);
    Pool p;
    DrakenVector* v = p.s(with_nulls(strs({"", "", "abc"}), {1, 0, 1}));
    expect_bools(call(fn, nullptr, {v}), {e, -1, !e});
    DrakenVector* d = p.s(with_nulls(str_dict("", "abc", DRAKEN_VARCHAR), {1, 1, 0, 1, 1}));
    expect_bools(call(fn, nullptr, {d}), {e, !e, -1, !e, !e});
    DrakenVector* k = p.s(make_string_constant("", 3, DRAKEN_VARBINARY));
    expect_bools(call(fn, nullptr, {k}), {e, e, e});
    DrakenVector* i = p.f(dense<int64_t>({1}, DRAKEN_INT64));
    expect_error(call(fn, nullptr, {i}));
}
void test_draken_is_empty() { run_is_empty("draken_is_empty", true); }
void test_draken_is_not_empty() { run_is_empty("draken_is_not_empty", false); }

// SQL:2016 IS [NOT] JSON <shape>: a TOTAL predicate — no validity mask, and a NULL
// operand is not a document (IS JSON false, IS NOT JSON true). `yes` is the IS JSON
// answer for rows {array, NULL, object, scalar, malformed}.
static void run_is_json(const char* name, bool negated, std::initializer_list<int> yes) {
    func_fn fn = reg(name);
    Pool p;
    DrakenVector* v = p.s(with_nulls(strs({"[1,2]", "[1,2]", "{\"a\":1}", "7", "nope"}), {1, 0, 1, 1, 1}));
    VecResult r = call(fn, nullptr, {v});
    CHECK(!is_error(r)); CHECK(r.type == DRAKEN_BOOL); CHECK(r.length == 5);
    CHECK(r.validity == nullptr);
    uint32_t i = 0;
    for (int y : yes) { CHECK(bool_at(r, i) == ((y != 0) != negated)); ++i; }
    free_res(r);
    // Dictionary operand: same answers, the NULL row included.
    DrakenVector* dd = p.s(with_nulls(str_dict("[1,2]", "nope", DRAKEN_VARCHAR), {1, 1, 0, 1, 1}));
    r = call(fn, nullptr, {dd});
    CHECK(!is_error(r)); CHECK(r.length == 5); CHECK(r.validity == nullptr);
    const bool arr = *yes.begin() != 0;   // the IS JSON answer for "[1,2]"
    const bool exp[5] = {arr, false, false, false, false};   // row 1 "nope", row 2 NULL, rows 3-4 "nope"
    for (i = 0; i < 5; ++i) CHECK(bool_at(r, i) == (exp[i] != negated));
    free_res(r);
    DrakenVector* n = p.f(dense<int64_t>({1}, DRAKEN_INT64));
    expect_error(call(fn, nullptr, {n}));
}
void test_draken_is_json_value()      { run_is_json("draken_is_json_value", false, {1, 0, 1, 1, 0}); }
void test_draken_is_not_json_value()  { run_is_json("draken_is_not_json_value", true, {1, 0, 1, 1, 0}); }
void test_draken_is_json_scalar()     { run_is_json("draken_is_json_scalar", false, {0, 0, 0, 1, 0}); }
void test_draken_is_not_json_scalar() { run_is_json("draken_is_not_json_scalar", true, {0, 0, 0, 1, 0}); }
void test_draken_is_json_array()      { run_is_json("draken_is_json_array", false, {1, 0, 0, 0, 0}); }
void test_draken_is_not_json_array()  { run_is_json("draken_is_not_json_array", true, {1, 0, 0, 0, 0}); }
void test_draken_is_json_object()     { run_is_json("draken_is_json_object", false, {0, 0, 1, 0, 0}); }
void test_draken_is_not_json_object() { run_is_json("draken_is_not_json_object", true, {0, 0, 1, 0, 0}); }

// --- LENGTH / UPPER / LOWER --------------------------------------------------
// VARCHAR/VARBINARY count bytes; NVARCHAR counts codepoints.
static void run_length(const char* name) {
    func_fn fn = reg(name);
    Pool p;
    DrakenVector* v = p.s(with_nulls(strs({"hello", "zz", ""}), {1, 0, 1}));
    expect_vals<int64_t>(call(fn, nullptr, {v}), DRAKEN_INT64, {5, NUL, 0});
    DrakenVector* b = p.s(strs({"h\xC3\xA9llo"}, DRAKEN_VARCHAR));
    expect_vals<int64_t>(call(fn, nullptr, {b}), DRAKEN_INT64, {6});
    DrakenVector* u = p.s(strs({"h\xC3\xA9llo"}, DRAKEN_NVARCHAR));
    expect_vals<int64_t>(call(fn, nullptr, {u}), DRAKEN_INT64, {5});
    DrakenVector* i = p.f(dense<int64_t>({1}, DRAKEN_INT64));
    expect_error(call(fn, nullptr, {i}));
}
void test_draken_length() { run_length("draken_length"); }
void test_draken_length_string() { run_length("draken_length_string"); }

// ASCII fold; non-ASCII bytes pass through; the tag and the shape are kept. NVARCHAR fails loud.
static void run_case(const char* name, const char* e0, const char* e2) {
    func_fn fn = reg(name);
    Pool p;
    DrakenVector* v = p.s(with_nulls(strs({"Hello World 9", "x", "MiXeD and Longer than 12"}), {1, 0, 1}));
    expect_strs(call(fn, nullptr, {v}), DRAKEN_VARCHAR, {e0, nullptr, e2});
    DrakenVector* u = p.s(strs({"h\xC3\xA9llo"}, DRAKEN_NVARCHAR));
    expect_error(call(fn, nullptr, {u}));
}
void test_draken_upper() { run_case("draken_upper", "HELLO WORLD 9", "MIXED AND LONGER THAN 12"); }
void test_draken_lower() { run_case("draken_lower", "hello world 9", "mixed and longer than 12"); }

// --- numeric scalar functions ------------------------------------------------
// ABS keeps the operand's type family: ints -> INT64, floats -> FLOAT64, unsigned and
// DECIMAL unchanged. |INT64_MIN| fails loud; a NULL row holding it is never read.
void test_draken_abs() {
    func_fn fn = reg("draken_abs");
    Pool p;
    DrakenVector* v = p.f(with_nulls(dense<int64_t>({-5, INT64_MIN, 7}, DRAKEN_INT64), {1, 0, 1}));
    expect_vals<int64_t>(call(fn, nullptr, {v}), DRAKEN_INT64, {5, NUL, 7});
    DrakenVector* m = p.f(dense<int64_t>({INT64_MIN}, DRAKEN_INT64));
    expect_error(call(fn, nullptr, {m}));
    DrakenVector* i32 = p.f(dense<int32_t>({-3, 4}, DRAKEN_INT32));
    expect_vals<int64_t>(call(fn, nullptr, {i32}), DRAKEN_INT64, {3, 4});
    DrakenVector* f = p.f(dense<double>({-1.5, 2.5}, DRAKEN_FLOAT64));
    expect_f64(call(fn, nullptr, {f}), {1.5, 2.5});
    DrakenVector* u = p.f(dense<uint8_t>({200, 7}, DRAKEN_UINT8));
    expect_vals<uint8_t>(call(fn, nullptr, {u}), DRAKEN_UINT8, {200, 7});
    binary_op_ctx c = dctx(2, 2, 9);
    DrakenVector* dec = p.f(dense<int64_t>({-150, 25}, DRAKEN_DECIMAL));
    expect_vals<int64_t>(call(fn, &c, {dec}), DRAKEN_DECIMAL, {150, 25});
    expect_error(call(fn, nullptr, {dec}));   // DECIMAL needs its scale ctx
}
// SIGN -> INTEGER for every operand type.
void test_draken_sign() {
    func_fn fn = reg("draken_sign");
    Pool p;
    DrakenVector* v = p.f(with_nulls(dense<int64_t>({-5, 9, 0, 7}, DRAKEN_INT64), {1, 0, 1, 1}));
    expect_vals<int64_t>(call(fn, nullptr, {v}), DRAKEN_INT64, {-1, NUL, 0, 1});
    DrakenVector* f = p.f(dense<double>({-0.5, 2.5}, DRAKEN_FLOAT64));
    expect_vals<int64_t>(call(fn, nullptr, {f}), DRAKEN_INT64, {-1, 1});
    DrakenVector* u = p.f(dense<uint64_t>({0u, 18446744073709551615ull}, DRAKEN_UINT64));
    expect_vals<int64_t>(call(fn, nullptr, {u}), DRAKEN_INT64, {0, 1});   // never reads as negative
}
// SQRT -> FLOAT64; a DECIMAL operand is unscaled by its ctx scale first.
void test_draken_sqrt() {
    func_fn fn = reg("draken_sqrt");
    Pool p;
    DrakenVector* v = p.f(with_nulls(dense<double>({4.0, 1.0, 2.25}, DRAKEN_FLOAT64), {1, 0, 1}));
    expect_f64(call(fn, nullptr, {v}), {2.0, NUL, 1.5});
    DrakenVector* i = p.f(dense<int64_t>({9}, DRAKEN_INT64));
    expect_f64(call(fn, nullptr, {i}), {3.0});
    binary_op_ctx c = dctx(2, 0, 0);
    DrakenVector* dec = p.f(dense<int64_t>({225}, DRAKEN_DECIMAL));   // 2.25
    expect_f64(call(fn, &c, {dec}), {1.5});
    expect_error(call(fn, nullptr, {dec}));
    DrakenVector* s = p.s(strs({"x"}));
    expect_error(call(fn, nullptr, {s}));
}
// ROUND (half away from zero) / FLOOR / CEILING -> FLOAT64, optional digits operand.
static void run_round_family(const char* name, double pos, double neg, double digits1, double dec2) {
    func_fn fn = reg(name);
    Pool p;
    DrakenVector* v = p.f(with_nulls(dense<double>({2.5, 9.9, -2.5}, DRAKEN_FLOAT64), {1, 0, 1}));
    expect_f64(call(fn, nullptr, {v}), {pos, NUL, neg});
    DrakenVector* x = p.f(dense<double>({1.25}, DRAKEN_FLOAT64));
    DrakenVector* dg = p.f(konst<int64_t>(1, 1, DRAKEN_INT64));
    expect_f64(call(fn, nullptr, {x, dg}), {digits1});
    // DECIMAL rounds exactly in the unscaled domain: 2.675 at 2 digits.
    binary_op_ctx c = dctx(3, 0, 0);
    DrakenVector* dec = p.f(dense<int64_t>({2675}, DRAKEN_DECIMAL));
    DrakenVector* d2 = p.f(konst<int64_t>(2, 1, DRAKEN_INT64));
    expect_f64(call(fn, &c, {dec, d2}), {dec2});
    expect_error(call(fn, nullptr, {dec, d2}));
}
void test_draken_round()   { run_round_family("draken_round", 3.0, -3.0, 1.3, 2.68); }
void test_draken_floor()   { run_round_family("draken_floor", 2.0, -3.0, 1.2, 2.67); }
void test_draken_ceiling() { run_round_family("draken_ceiling", 3.0, -2.0, 1.3, 2.68); }
// The arity overloads of ROUND resolve to the same kernel.
void test_draken_round_1() {
    Pool p;
    DrakenVector* v = p.f(with_nulls(dense<double>({2.5, 0.0, -2.5}, DRAKEN_FLOAT64), {1, 0, 1}));
    expect_f64(call(reg("draken_round_1"), nullptr, {v}), {3.0, NUL, -3.0});
}
void test_draken_round_2() {
    Pool p;
    DrakenVector* v = p.f(with_nulls(dense<double>({1.25, 0.0, -1.25}, DRAKEN_FLOAT64), {1, 0, 1}));
    DrakenVector* dg = p.f(konst<int64_t>(1, 3, DRAKEN_INT64));
    expect_f64(call(reg("draken_round_2"), nullptr, {v, dg}), {1.3, NUL, -1.3});
}
// ~x over the signed integer family, widened to INT64.
void test_draken_bitwise_not() {
    func_fn fn = reg("draken_bitwise_not");
    Pool p;
    DrakenVector* v = p.f(with_nulls(dense<int32_t>({0, 1, 5}, DRAKEN_INT32), {1, 0, 1}));
    expect_vals<int64_t>(call(fn, nullptr, {v}), DRAKEN_INT64, {-1, NUL, -6});
    DrakenVector* f = p.f(dense<double>({1.0}, DRAKEN_FLOAT64));
    expect_error(call(fn, nullptr, {f}));
}

// --- EXTRACT / DATE_TRUNC ----------------------------------------------------
// 2024-02-29 01:02:03.250 UTC in microseconds; day 19782.
static const int64_t kTsUs = (19782LL * 86400 + 3723) * 1000000 + 250000;
void test_draken_date_part() {
    func_fn fn = reg("draken_date_part");
    Pool p;
    DrakenVector* ts = p.f(with_nulls(dense<int64_t>({kTsUs, 0, kTsUs}, DRAKEN_TIMESTAMP64), {1, 0, 1}));
    // part ids 1..9: year month day quarter hour minute second millisecond microsecond
    const int64_t want[9] = {2024, 2, 29, 1, 1, 2, 3, 250, 250000};
    for (int part = 1; part <= 9; ++part) {
        binary_op_ctx c = opctx(part); c.left_unit = 2;
        expect_vals<int64_t>(call(fn, &c, {ts}), DRAKEN_INT64, {want[part - 1], NUL, want[part - 1]});
    }
    DrakenVector* d = p.f(dense<int32_t>({19782}, DRAKEN_DATE32));
    binary_op_ctx h = opctx(5);
    expect_error(call(fn, &h, {d}));          // sub-day part of a DATE
    expect_error(call(fn, nullptr, {ts}));    // the part id is mandatory
    binary_op_ctx bad = opctx(10);
    expect_error(call(fn, &bad, {ts}));
}
// Floors to the unit boundary and keeps the operand's TimestampUnit.
void test_draken_date_trunc() {
    func_fn fn = reg("draken_date_trunc");
    Pool p;
    DrakenVector* ts = p.f(with_nulls(dense<int64_t>({kTsUs, 0, kTsUs}, DRAKEN_TIMESTAMP64), {1, 0, 1}));
    const int64_t day = 86400LL * 1000000;
    // trunc ids: 3 hour, 4 day, 6 month (2024-02-01 = day 19754), 8 year (day 19723)
    const int ids[4] = {3, 4, 6, 8};
    const int64_t want[4] = {19782 * day + 3600LL * 1000000, 19782 * day, 19754 * day, 19723 * day};
    for (int k = 0; k < 4; ++k) {
        binary_op_ctx c = opctx(ids[k]); c.left_unit = 2;
        VecResult r = call(fn, &c, {ts});
        CHECK(!is_error(r)); CHECK(r.ts_unit == 2);
        expect_vals<int64_t>(r, DRAKEN_TIMESTAMP64, {want[k], NUL, want[k]});
    }
    expect_error(call(fn, nullptr, {ts}));
    DrakenVector* t = p.f(dense<int64_t>({1}, DRAKEN_TIME64));
    binary_op_ctx dy = opctx(4);
    expect_error(call(fn, &dy, {t}));         // a TIME truncates to hour/minute/second only
}

// --- CASE blend --------------------------------------------------------------
// A NULL condition selects ELSE; the output row's validity is the chosen branch's.
void test_draken_if_then_else() {
    func_fn fn = reg("draken_if_then_else");
    Pool p;
    DrakenVector* m = p.f(with_nulls(dense<uint8_t>({1, 0, 1, 1}, DRAKEN_BOOL), {1, 1, 0, 1}));
    DrakenVector* a = p.f(with_nulls(dense<int64_t>({10, 20, 30, 40}, DRAKEN_INT64), {1, 1, 1, 0}));
    DrakenVector* b = p.f(dense<int64_t>({1, 2, 3, 4}, DRAKEN_INT64));
    expect_vals<int64_t>(call(fn, nullptr, {m, a, b}), DRAKEN_INT64, {10, 2, 3, NUL});
    DrakenVector* sm = p.f(dense<uint8_t>({1, 0}, DRAKEN_BOOL));
    DrakenVector* sa = p.s(strs({"then a", "then b"}));
    DrakenVector* sb = p.s(strs({"else x", "else y is longer than twelve"}));
    expect_strs(call(fn, nullptr, {sm, sa, sb}), DRAKEN_VARCHAR, {"then a", "else y is longer than twelve"});
    expect_error(call(fn, nullptr, {a, a, b}));      // condition must be BOOLEAN
    expect_error(call(fn, nullptr, {m, a}));
}

// --- LIKE family -------------------------------------------------------------
// ctx.op_code: 0 LIKE, 1 NOT LIKE, 2 ILIKE, 3 NOT ILIKE. '%' any run, '_' one character.
void test_draken_like() {
    func_fn fn = reg("draken_like");
    Pool p;
    DrakenVector* v = p.s(with_nulls(strs({"hello", "help", "x", "world"}), {1, 1, 0, 1}));
    DrakenVector* pat = p.s(make_string_constant("hel%", 4, DRAKEN_VARCHAR));
    binary_op_ctx like = opctx(0), nlike = opctx(1), ilike = opctx(2), nilike = opctx(3);
    expect_bools(call(fn, &like, {v, pat}), {1, 1, -1, 0});
    expect_bools(call(fn, &nlike, {v, pat}), {0, 0, -1, 1});
    DrakenVector* one = p.s(make_string_constant("hel_", 4, DRAKEN_VARCHAR));
    expect_bools(call(fn, &like, {v, one}), {0, 1, -1, 0});
    DrakenVector* up = p.s(make_string_constant("HEL%", 4, DRAKEN_VARCHAR));
    expect_bools(call(fn, &like, {v, up}), {0, 0, -1, 0});
    expect_bools(call(fn, &ilike, {v, up}), {1, 1, -1, 0});
    expect_bools(call(fn, &nilike, {v, up}), {0, 0, -1, 1});
    DrakenVector* d = p.s(str_dict("hello", "world", DRAKEN_VARCHAR));
    DrakenVector* dpat = p.s(make_string_constant("hel%", 5, DRAKEN_VARCHAR));
    expect_bools(call(fn, &like, {d, dpat}), {1, 0, 1, 0, 0});
    expect_error(call(fn, nullptr, {v, pat}));
    DrakenVector* i = p.f(dense<int64_t>({1, 2, 3, 4}, DRAKEN_INT64));
    expect_error(call(fn, &like, {i, pat}));
}
// LIKE 'x%' / '%x' rewrites; ctx.op_code bit1 = case-insensitive.
static void run_affix(const char* name, const char* affix, const char* affix_upper,
                      std::initializer_list<int> want, std::initializer_list<int> want_dict) {
    func_fn fn = reg(name);
    Pool p;
    DrakenVector* v = p.s(with_nulls(strs({"hello", "hello", "world"}), {1, 0, 1}));
    DrakenVector* a = p.s(make_string_constant(affix, 3, DRAKEN_VARCHAR));
    DrakenVector* au = p.s(make_string_constant(affix_upper, 3, DRAKEN_VARCHAR));
    expect_bools(call(fn, nullptr, {v, a}), want);
    expect_bools(call(fn, nullptr, {v, au}), {0, -1, 0});     // case-sensitive without the flag
    binary_op_ctx ci = opctx(2);
    expect_bools(call(fn, &ci, {v, au}), want);
    DrakenVector* d = p.s(str_dict("hello", "world", DRAKEN_VARCHAR));
    DrakenVector* da = p.s(make_string_constant(affix, 5, DRAKEN_VARCHAR));
    expect_bools(call(fn, nullptr, {d, da}), want_dict);
    DrakenVector* i = p.f(dense<int64_t>({1, 2, 3}, DRAKEN_INT64));
    expect_error(call(fn, nullptr, {i, a}));
    expect_error(call(fn, nullptr, {v}));
}
void test_draken_starts_with() {
    run_affix("draken_starts_with", "he", "HE", {1, -1, 0}, {1, 0, 1, 0, 0});
    // Prefixes of up to 8 bytes take the masked-load path: cross that edge (0..9 bytes), the
    // inline/arena edge (12/13 bytes) and the result-byte edge (19 rows), dense and dict.
    func_fn fn = reg("draken_starts_with");
    const char* subjects[9] = {"", "C", "CVE-200", "CVE-2009", "CVE-2009-", "CVE-2009-123",
                               "CVE-2009-1234", "CVE-2019-1234", "XVE-2009-1234"};
    const uint32_t rows = 19;
    const char* row_text[rows]; uint32_t codes[rows]; uint8_t valid[rows];
    for (uint32_t i = 0; i < rows; ++i) { codes[i] = (i * 4) % 9; row_text[i] = subjects[codes[i]]; valid[i] = i % 5 != 3; }
    for (size_t len = 0; len <= 9; ++len) {
        const std::string prefix = std::string("CVE-2009-1234").substr(0, len);
        for (int shape = 0; shape < 4; ++shape) {
            Pool p;
            DrakenVector* v = p.s((shape & 1) ? make_string_vec(subjects, 9, codes, rows, 0, DRAKEN_VARCHAR)
                                              : make_string_dense(row_text, rows, DRAKEN_VARCHAR));
            const bool nulls = (shape & 2) != 0;
            if (nulls) set_validity(v, valid, rows);
            VecResult r = call(fn, nullptr, {v, p.s(make_string_constant(prefix.c_str(), rows, DRAKEN_VARCHAR))});
            CHECK(!is_error(r)); CHECK(r.length == rows);
            for (uint32_t i = 0; i < rows; ++i) {
                const bool null = nulls && !valid[i];
                CHECK(res_null(r, i) == null);
                if (!null) CHECK(bool_at(r, i) == (std::string(row_text[i]).compare(0, len, prefix) == 0));
            }
            free_res(r);
        }
    }
}
void test_draken_ends_with()   { run_affix("draken_ends_with", "ld", "LD", {0, -1, 1}, {0, 1, 0, 1, 1}); }
// Plain substring test; ctx.op_code bit0 = negate, bit1 = case-insensitive.
void test_draken_contains() {
    func_fn fn = reg("draken_contains");
    Pool p;
    DrakenVector* v = p.s(with_nulls(strs({"hello", "world", "x"}), {1, 1, 0}));
    DrakenVector* n = p.s(make_string_constant("lo", 3, DRAKEN_VARCHAR));
    DrakenVector* nu = p.s(make_string_constant("LO", 3, DRAKEN_VARCHAR));
    binary_op_ctx plain = opctx(0), neg = opctx(1), ci = opctx(2);
    expect_bools(call(fn, &plain, {v, n}), {1, 0, -1});
    expect_bools(call(fn, &neg, {v, n}), {0, 1, -1});
    expect_bools(call(fn, &plain, {v, nu}), {0, 0, -1});
    expect_bools(call(fn, &ci, {v, nu}), {1, 0, -1});
    DrakenVector* d = p.s(str_dict("hello", "world", DRAKEN_VARCHAR));
    DrakenVector* dn = p.s(make_string_constant("lo", 5, DRAKEN_VARCHAR));
    expect_bools(call(fn, &plain, {d, dn}), {1, 0, 1, 0, 0});
    expect_error(call(fn, nullptr, {v, n}));
}

// --- IN list -----------------------------------------------------------------
// ctx blob: [u32 count][u8 kind][u8 negate][u8 op][u8 pad][payload].
static in_list_ctx* in_list_blob(uint8_t kind, uint8_t negate, uint32_t count, const void* payload, size_t bytes, uint8_t op = 0) {
    std::vector<uint8_t> blob(sizeof(in_list_ctx) + bytes, 0u);
    in_list_ctx h{count, kind, negate, op, 0};
    memcpy(blob.data(), &h, sizeof(h));
    memcpy(blob.data() + sizeof(h), payload, bytes);
    in_list_ctx* c = kernel_alloc_in_list_ctx(blob.data(), blob.size());
    if (!c) throw std::runtime_error("in_list ctx allocation failed");
    return c;
}
void test_draken_in_list() {
    func_fn fn = reg("draken_in_list");
    Pool p;
    const int64_t set[2] = {3, 7};   // kind 0: int64, sorted ascending
    in_list_ctx* in = in_list_blob(0, 0, 2, set, sizeof(set));
    in_list_ctx* not_in = in_list_blob(0, 1, 2, set, sizeof(set));
    DrakenVector* v = p.f(with_nulls(dense<int64_t>({3, 3, 5, 7}, DRAKEN_INT64), {1, 0, 1, 1}));
    expect_bools(call(fn, in, {v}), {1, -1, 0, 1});
    expect_bools(call(fn, not_in, {v}), {0, -1, 1, 0});
    DrakenVector* d = p.f(dict<int32_t>({7, 8}, DRAKEN_INT32));
    expect_bools(call(fn, in, {d}), {1, 0, 1, 0, 0});
    // kind 1: (u32 len + bytes) string entries "a", "bc".
    const uint8_t sset[] = {1, 0, 0, 0, 'a', 2, 0, 0, 0, 'b', 'c'};
    in_list_ctx* sin = in_list_blob(1, 0, 2, sset, sizeof(sset));
    DrakenVector* s = p.s(strs({"bc", "b", "a"}));
    expect_bools(call(fn, sin, {s}), {1, 0, 1});
    expect_error(call(fn, sin, {v}));               // a string set needs a string operand
    in_list_ctx* bad = in_list_blob(9, 0, 0, set, 0);
    expect_error(call(fn, bad, {v}));               // unknown kind
    expect_error(call(fn, nullptr, {v}));
    kernel_free_context(in); kernel_free_context(not_in); kernel_free_context(sin); kernel_free_context(bad);
}

// --- mixed-type comparisons ---------------------------------------------------
// op_code: 1 Eq, 2 NotEq, 3 Lt, 4 Gt, 5 LtEq, 6 GtEq. A NULL on either side is UNKNOWN.
void test_draken_numeric_cmp() {
    func_fn fn = reg("draken_numeric_cmp");
    Pool p;
    DrakenVector* l = p.f(with_nulls(dense<int64_t>({1, 5, 0, 2}, DRAKEN_INT64), {1, 1, 0, 1}));
    DrakenVector* r = p.f(dense<double>({1.5, 2.5, 0.0, 2.0}, DRAKEN_FLOAT64));
    const int want[6][4] = {{0, 0, -1, 1}, {1, 1, -1, 0}, {1, 0, -1, 0}, {0, 1, -1, 0}, {1, 0, -1, 1}, {0, 1, -1, 1}};
    for (int op = 1; op <= 6; ++op) {
        binary_op_ctx c = opctx(op);
        const int* w = want[op - 1];
        expect_bools(call(fn, &c, {l, r}), {w[0], w[1], w[2], w[3]});
    }
    // Cross-scale DECIMAL compares exactly: 1.50 (scale 2) = 1.5 (scale 1).
    binary_op_ctx eq = opctx(1); eq.left_scale = 2; eq.right_scale = 1;
    DrakenVector* a = p.f(dense<int64_t>({150, 151}, DRAKEN_DECIMAL));
    DrakenVector* b = p.f(dense<int64_t>({15, 15}, DRAKEN_DECIMAL));
    expect_bools(call(fn, &eq, {a, b}), {1, 0});
    // A UINT64 above INT64_MAX compares as itself, not as a negative.
    binary_op_ctx gt = opctx(4);
    DrakenVector* u = p.f(dense<uint64_t>({18446744073709551615ull}, DRAKEN_UINT64));
    DrakenVector* one = p.f(dense<int64_t>({1}, DRAKEN_INT64));
    expect_bools(call(fn, &gt, {u, one}), {1});
    binary_op_ctx bad = opctx(7);
    expect_error(call(fn, &bad, {l, r}));
    expect_error(call(fn, nullptr, {l, r}));
}
// DATE vs TIMESTAMP, or TIMESTAMPs at different units: both promote to nanoseconds.
void test_draken_temporal_cmp() {
    func_fn fn = reg("draken_temporal_cmp");
    Pool p;
    DrakenVector* d = p.f(with_nulls(dense<int32_t>({1, 1, 1}, DRAKEN_DATE32), {1, 1, 0}));
    DrakenVector* ts = p.f(dense<int64_t>({86400, 86401, 86400}, DRAKEN_TIMESTAMP64));   // seconds
    binary_op_ctx eq = opctx(1), lt = opctx(3);
    expect_bools(call(fn, &eq, {d, ts}), {1, 0, -1});
    expect_bools(call(fn, &lt, {d, ts}), {0, 1, -1});
    // 1 s (unit 0) = 1000 ms (unit 1).
    DrakenVector* s = p.f(dense<int64_t>({1, 1}, DRAKEN_TIMESTAMP64));
    DrakenVector* ms = p.f(dense<int64_t>({1000, 999}, DRAKEN_TIMESTAMP64));
    binary_op_ctx u = opctx(1); u.left_unit = 0; u.right_unit = 1;
    expect_bools(call(fn, &u, {s, ms}), {1, 0});
    DrakenVector* i = p.f(dense<int64_t>({1, 1, 1}, DRAKEN_INT64));
    expect_error(call(fn, &eq, {d, i}));
    expect_error(call(fn, nullptr, {d, ts}));
}

// --- SUBSTRING / LEFT / RIGHT -------------------------------------------------
// start is 1-based; VARCHAR slices bytes, NVARCHAR codepoints. Shape-preserving.
static void run_substring(const char* name, bool with_count) {
    func_fn fn = reg(name);
    Pool p;
    substring_ctx* c = kernel_alloc_substring_ctx(2, 3, with_count ? 1 : 0);
    CHECK(c != nullptr);
    DrakenVector* v = p.s(with_nulls(strs({"hello", "zz", "ab", "a value longer than twelve bytes"}), {1, 0, 1, 1}));
    if (with_count)
        expect_strs(call(fn, c, {v}), DRAKEN_VARCHAR, {"ell", nullptr, "b", " va"});
    else
        expect_strs(call(fn, c, {v}), DRAKEN_VARCHAR, {"ello", nullptr, "b", " value longer than twelve bytes"});
    // 'h é l l o': NVARCHAR counts codepoints; the same bytes as VARCHAR would be cut mid-character.
    DrakenVector* u = p.s(strs({"h\xC3\xA9llo"}, DRAKEN_NVARCHAR));
    expect_strs(call(fn, c, {u}), DRAKEN_NVARCHAR, {with_count ? "\xC3\xA9ll" : "\xC3\xA9llo"});
    substring_ctx* cut = kernel_alloc_substring_ctx(3, 1, 1);
    DrakenVector* b = p.s(strs({"h\xC3\xA9llo"}, DRAKEN_VARCHAR));
    expect_error(call(fn, cut, {b}));
    expect_error(call(fn, nullptr, {v}));
    DrakenVector* i = p.f(dense<int64_t>({1}, DRAKEN_INT64));
    expect_error(call(fn, c, {i}));
    kernel_free_context(c); kernel_free_context(cut);
}
void test_draken_substring()   { run_substring("draken_substring", true); }
void test_draken_substring_2() { run_substring("draken_substring_2", false); }
void test_draken_substring_3() { run_substring("draken_substring_3", true); }
// Column-valued start/count: resolved per row; a NULL in any operand is a NULL row.
void test_draken_substring_dynamic() {
    func_fn fn = reg("draken_substring_dynamic");
    Pool p;
    DrakenVector* s = p.s(strs({"hello", "world", "abc"}));
    DrakenVector* st = p.f(with_nulls(dense<int64_t>({2, 1, 1}, DRAKEN_INT64), {1, 1, 0}));
    DrakenVector* ct = p.f(dense<int64_t>({3, 2, 1}, DRAKEN_INT64));
    expect_strs(call(fn, nullptr, {s, st, ct}), DRAKEN_VARCHAR, {"ell", "wo", nullptr});
    expect_strs(call(fn, nullptr, {s, st}), DRAKEN_VARCHAR, {"ello", "world", nullptr});
    expect_error(call(fn, nullptr, {s}));
    expect_error(call(fn, nullptr, {st, st}));
}
void test_draken_left_dynamic() {
    func_fn fn = reg("draken_left_dynamic");
    Pool p;
    DrakenVector* s = p.s(with_nulls(strs({"hello", "world", "abc"}), {1, 1, 0}));
    DrakenVector* n = p.f(dense<int64_t>({2, 3, 1}, DRAKEN_INT64));
    expect_strs(call(fn, nullptr, {s, n}), DRAKEN_VARCHAR, {"he", "wor", nullptr});
    expect_error(call(fn, nullptr, {s, n, n}));
}
void test_draken_right_dynamic() {
    func_fn fn = reg("draken_right_dynamic");
    Pool p;
    DrakenVector* s = p.s(with_nulls(strs({"hello", "world", "abc"}), {1, 1, 0}));
    DrakenVector* n = p.f(dense<int64_t>({2, 3, 1}, DRAKEN_INT64));
    expect_strs(call(fn, nullptr, {s, n}), DRAKEN_VARCHAR, {"lo", "rld", nullptr});
    expect_error(call(fn, nullptr, {s, n, n}));
}

// --- dictionary inputs for the shape-preserving kernels above --------------------
// Two values read by five rows: the kernel computes two answers and the result stays
// a two-value dictionary.
void test_length_dict_shape_preserved() {
    Pool p;
    DrakenVector* d = p.s(str_dict("ab", "abcd", DRAKEN_VARCHAR));
    expect_vals<int64_t>(call(reg("draken_length"), nullptr, {d}), DRAKEN_INT64, {2, 4, 2, 4, 4}, 2);
}
static void run_case_dict(const char* name, const char* e0, const char* e1) {
    Pool p;
    DrakenVector* d = p.s(str_dict("aB", "Cd", DRAKEN_VARBINARY));
    expect_strs(call(reg(name), nullptr, {d}), DRAKEN_VARBINARY, {e0, e1, e0, e1, e1}, 2);
}
void test_upper_dict_shape_preserved() { run_case_dict("draken_upper", "AB", "CD"); }
void test_lower_dict_shape_preserved() { run_case_dict("draken_lower", "ab", "cd"); }
void test_abs_dict_shape_preserved() {
    Pool p;
    DrakenVector* d = p.f(dict<int64_t>({-5, 7}, DRAKEN_INT64));
    expect_vals<int64_t>(call(reg("draken_abs"), nullptr, {d}), DRAKEN_INT64, {5, 7, 5, 7, 7}, 2);
}
void test_sign_dict_shape_preserved() {
    Pool p;
    DrakenVector* d = p.f(dict<int64_t>({-5, 7}, DRAKEN_INT64));
    expect_vals<int64_t>(call(reg("draken_sign"), nullptr, {d}), DRAKEN_INT64, {-1, 1, -1, 1, 1}, 2);
}
void test_sqrt_dict_shape_preserved() {
    Pool p;
    DrakenVector* d = p.f(dict<double>({4.0, 9.0}, DRAKEN_FLOAT64));
    expect_f64(call(reg("draken_sqrt"), nullptr, {d}), {2.0, 3.0, 2.0, 3.0, 3.0}, 2);
}
static void run_round_dict(const char* name, double pos, double neg) {
    Pool p;
    DrakenVector* d = p.f(dict<double>({2.5, -2.5}, DRAKEN_FLOAT64));
    expect_f64(call(reg(name), nullptr, {d}), {pos, neg, pos, neg, neg}, 2);
}
void test_round_dict_shape_preserved()   { run_round_dict("draken_round", 3.0, -3.0); }
void test_floor_dict_shape_preserved()   { run_round_dict("draken_floor", 2.0, -3.0); }
void test_ceiling_dict_shape_preserved() { run_round_dict("draken_ceiling", 3.0, -2.0); }
void test_bitwise_not_dict_shape_preserved() {
    Pool p;
    DrakenVector* d = p.f(dict<int64_t>({0, -1}, DRAKEN_INT64));
    expect_vals<int64_t>(call(reg("draken_bitwise_not"), nullptr, {d}), DRAKEN_INT64, {-1, 0, -1, 0, 0}, 2);
}
void test_date_part_dict_shape_preserved() {
    Pool p;
    DrakenVector* d = p.f(dict<int32_t>({19782, 0}, DRAKEN_DATE32));
    binary_op_ctx y = opctx(1);
    expect_vals<int64_t>(call(reg("draken_date_part"), &y, {d}), DRAKEN_INT64, {2024, 1970, 2024, 1970, 1970}, 2);
}
// A DATE operand truncates as the TIMESTAMP at the start of its day, in left_unit (seconds here).
void test_date_trunc_dict_shape_preserved() {
    Pool p;
    DrakenVector* d = p.f(dict<int32_t>({19782, 0}, DRAKEN_DATE32));
    binary_op_ctx m = opctx(6); m.left_unit = 0;
    expect_vals<int64_t>(call(reg("draken_date_trunc"), &m, {d}), DRAKEN_TIMESTAMP64,
                         {19754LL * 86400, 0, 19754LL * 86400, 0, 0}, 2);
}
void test_substring_dict_shape_preserved() {
    Pool p;
    substring_ctx* c = kernel_alloc_substring_ctx(2, 3, 1);
    DrakenVector* d = p.s(str_dict("hello", "world", DRAKEN_VARCHAR));
    expect_strs(call(reg("draken_substring"), c, {d}), DRAKEN_VARCHAR, {"ell", "orl", "ell", "orl", "orl"}, 2);
    kernel_free_context(c);
}

// --- COALESCE / IFNULL / IFNOTNULL / IIF ---------------------------------------
// A typed-NULL branch (DRAKEN_NULL): every row null, buffers never read.
static DrakenVector* null_branch(uint32_t n) {
    return konst<int64_t>(0, n, DRAKEN_NULL);
}
// First non-null branch per row; narrow ints widen to INT64, an int/float mix to FLOAT64.
static void run_coalesce2(const char* name) {
    func_fn fn = reg(name);
    Pool p;
    DrakenVector* a = p.f(with_nulls(dense<int64_t>({1, 2, 3}, DRAKEN_INT64), {1, 0, 0}));
    DrakenVector* b = p.f(with_nulls(dense<int64_t>({10, 20, 30}, DRAKEN_INT64), {1, 1, 0}));
    expect_vals<int64_t>(call(fn, nullptr, {a, b}), DRAKEN_INT64, {1, 20, NUL});
    DrakenVector* n32 = p.f(with_nulls(dense<int32_t>({1, 2}, DRAKEN_INT32), {1, 0}));
    DrakenVector* m32 = p.f(dense<int32_t>({5, 6}, DRAKEN_INT32));
    expect_vals<int64_t>(call(fn, nullptr, {n32, m32}), DRAKEN_INT64, {1, 6});
    DrakenVector* i = p.f(with_nulls(dense<int64_t>({1, 2}, DRAKEN_INT64), {1, 0}));
    DrakenVector* f = p.f(dense<double>({0.5, 2.5}, DRAKEN_FLOAT64));
    expect_f64(call(fn, nullptr, {i, f}), {1.0, 2.5});
    DrakenVector* sa = p.s(with_nulls(strs({"a", "b"}), {1, 0}));
    DrakenVector* sb = p.s(strs({"x", "a default longer than twelve"}));
    expect_strs(call(fn, nullptr, {sa, sb}), DRAKEN_VARCHAR, {"a", "a default longer than twelve"});
    expect_error(call(fn, nullptr, {a}));
    expect_error(call(fn, nullptr, {a, m32}));   // branch length mismatch
}
void test_draken_coalesce() {
    run_coalesce2("draken_coalesce");
    Pool p;   // N-ary: the third branch supplies a row the first two leave null
    DrakenVector* a = p.f(with_nulls(dense<int64_t>({1, 2}, DRAKEN_INT64), {0, 0}));
    DrakenVector* b = p.f(with_nulls(dense<int64_t>({3, 4}, DRAKEN_INT64), {1, 0}));
    DrakenVector* c = p.f(dense<int64_t>({5, 6}, DRAKEN_INT64));
    expect_vals<int64_t>(call(reg("draken_coalesce"), nullptr, {a, b, c}), DRAKEN_INT64, {3, 6});
}
void test_draken_ifnull() {
    run_coalesce2("draken_ifnull");
    Pool p;
    DrakenVector* a = p.f(dense<int64_t>({1}, DRAKEN_INT64));
    expect_error(call(reg("draken_ifnull"), nullptr, {a, a, a}));
}
// When every value branch is compressed, a string blend stays a dictionary.
void test_coalesce_dict_branches_stay_compressed() {
    Pool p;
    DrakenVector* a = p.s(with_nulls(str_dict("aa", "bb", DRAKEN_VARCHAR), {1, 1, 0, 1, 0}));
    DrakenVector* z = p.s(make_string_constant("zz", 5, DRAKEN_VARCHAR));
    VecResult r = call(reg("draken_coalesce"), nullptr, {a, z});
    CHECK(!is_error(r)); CHECK(r.data_length < r.length);
    expect_strs(r, DRAKEN_VARCHAR, {"aa", "bb", "zz", "bb", "zz"});
}
// IFNOTNULL(v, result): NULL v -> NULL; otherwise result (which may itself be NULL).
void test_draken_ifnotnull() {
    func_fn fn = reg("draken_ifnotnull");
    Pool p;
    DrakenVector* v = p.f(with_nulls(dense<int64_t>({1, 2, 3}, DRAKEN_INT64), {1, 0, 1}));
    DrakenVector* r = p.f(with_nulls(dense<int64_t>({10, 20, 30}, DRAKEN_INT64), {1, 1, 0}));
    expect_vals<int64_t>(call(fn, nullptr, {v, r}), DRAKEN_INT64, {10, NUL, NUL});
    // Both operands decide the type: IFNOTNULL(float, int) is FLOAT64.
    DrakenVector* f = p.f(dense<double>({0.5, 0.5, 0.5}, DRAKEN_FLOAT64));
    DrakenVector* i = p.f(dense<int64_t>({7, 8, 9}, DRAKEN_INT64));
    expect_f64(call(fn, nullptr, {f, i}), {7.0, 8.0, 9.0});
    expect_error(call(fn, nullptr, {v}));
}
// IIF(cond, t, f): a NULL condition selects f. IIF(c, NULL, a) is how NULLIF arrives.
void test_draken_iif() {
    func_fn fn = reg("draken_iif");
    Pool p;
    DrakenVector* c = p.f(with_nulls(dense<uint8_t>({1, 0, 1}, DRAKEN_BOOL), {1, 1, 0}));
    DrakenVector* t = p.f(dense<int64_t>({10, 20, 30}, DRAKEN_INT64));
    DrakenVector* f = p.f(dense<int64_t>({1, 2, 3}, DRAKEN_INT64));
    expect_vals<int64_t>(call(fn, nullptr, {c, t, f}), DRAKEN_INT64, {10, 2, 3});
    DrakenVector* nb = p.f(null_branch(3));
    expect_vals<int64_t>(call(fn, nullptr, {c, nb, f}), DRAKEN_INT64, {NUL, 2, 3});
    expect_error(call(fn, nullptr, {t, t, f}));     // condition must be BOOLEAN
    expect_error(call(fn, nullptr, {c, t}));
    expect_error(call(fn, nullptr, {c, nb, nb}));   // every branch NULL: no result type
}

// --- string -> INT64 kernels ---------------------------------------------------
// OCTET_LENGTH is always bytes, even for NVARCHAR.
void test_draken_octet_length() {
    func_fn fn = reg("draken_octet_length");
    Pool p;
    DrakenVector* v = p.s(with_nulls(strs({"h\xC3\xA9llo", "x", ""}, DRAKEN_NVARCHAR), {1, 0, 1}));
    expect_vals<int64_t>(call(fn, nullptr, {v}), DRAKEN_INT64, {6, NUL, 0});
    DrakenVector* i = p.f(dense<int64_t>({1}, DRAKEN_INT64));
    expect_error(call(fn, nullptr, {i}));
}
void test_octet_length_dict_shape_preserved() {
    Pool p;
    DrakenVector* d = p.s(str_dict("ab", "abcd", DRAKEN_VARCHAR));
    expect_vals<int64_t>(call(reg("draken_octet_length"), nullptr, {d}), DRAKEN_INT64, {2, 4, 2, 4, 4}, 2);
}
// POSITION(sub IN string): args[0] is the NEEDLE. 1-based; 0 = not found; empty needle = 1.
void test_draken_position() {
    func_fn fn = reg("draken_position");
    Pool p;
    DrakenVector* hay = p.s(with_nulls(strs({"hello", "lo", "world", "lolo"}), {1, 0, 1, 1}));
    DrakenVector* ndl = p.s(make_string_constant("lo", 4, DRAKEN_VARCHAR));
    expect_vals<int64_t>(call(fn, nullptr, {ndl, hay}), DRAKEN_INT64, {4, NUL, 0, 1});
    DrakenVector* empty = p.s(make_string_constant("", 4, DRAKEN_VARCHAR));
    expect_vals<int64_t>(call(fn, nullptr, {empty, hay}), DRAKEN_INT64, {1, NUL, 1, 1});
    // 'llo' in 'héllo': byte 4 for VARCHAR, character 3 for NVARCHAR.
    DrakenVector* hb = p.s(strs({"h\xC3\xA9llo"}, DRAKEN_VARCHAR));
    DrakenVector* nb = p.s(strs({"llo"}, DRAKEN_VARCHAR));
    expect_vals<int64_t>(call(fn, nullptr, {nb, hb}), DRAKEN_INT64, {4});
    DrakenVector* hu = p.s(strs({"h\xC3\xA9llo"}, DRAKEN_NVARCHAR));
    DrakenVector* nu = p.s(strs({"llo"}, DRAKEN_NVARCHAR));
    expect_vals<int64_t>(call(fn, nullptr, {nu, hu}), DRAKEN_INT64, {3});
    expect_error(call(fn, nullptr, {nb, hay}));     // operands must have the same row count
    expect_error(call(fn, nullptr, {hay}));
}
void test_position_dict_shape_preserved() {
    Pool p;
    DrakenVector* hay = p.s(str_dict("hello", "world", DRAKEN_VARCHAR));
    DrakenVector* ndl = p.s(make_string_constant("o", 5, DRAKEN_VARCHAR));
    expect_vals<int64_t>(call(reg("draken_position"), nullptr, {ndl, hay}), DRAKEN_INT64, {5, 2, 5, 2, 2}, 2);
}
// Bytewise edit distance; a NULL on either side is a NULL row.
void test_draken_levenshtein() {
    func_fn fn = reg("draken_levenshtein");
    Pool p;
    DrakenVector* a = p.s(with_nulls(strs({"kitten", "flaw", "x", "same", ""}), {1, 1, 0, 1, 1}));
    DrakenVector* b = p.s(strs({"sitting", "lawn", "y", "same", "abc"}));
    expect_vals<int64_t>(call(fn, nullptr, {a, b}), DRAKEN_INT64, {3, 2, NUL, 0, 3});
    DrakenVector* i = p.f(dense<int64_t>({1, 2, 3, 4, 5}, DRAKEN_INT64));
    expect_error(call(fn, nullptr, {a, i}));
    expect_error(call(fn, nullptr, {a}));
}
void test_levenshtein_dict_shape_preserved() {
    Pool p;
    DrakenVector* d = p.s(str_dict("kitten", "sitting", DRAKEN_VARCHAR));
    DrakenVector* k = p.s(make_string_constant("sitting", 5, DRAKEN_VARCHAR));
    expect_vals<int64_t>(call(reg("draken_levenshtein"), nullptr, {d, k}), DRAKEN_INT64, {3, 0, 3, 0, 0}, 2);
}
// Codepoint of the FIRST character (first byte for VARCHAR/VARBINARY); '' -> 0.
void test_draken_to_ascii() {
    func_fn fn = reg("draken_to_ascii");
    Pool p;
    DrakenVector* v = p.s(with_nulls(strs({"A", "", "Mercury", "x"}), {1, 1, 1, 0}));
    expect_vals<int64_t>(call(fn, nullptr, {v}), DRAKEN_INT64, {65, 0, 77, NUL});
    DrakenVector* u = p.s(strs({"\xC3\xA9"}, DRAKEN_NVARCHAR));
    expect_vals<int64_t>(call(fn, nullptr, {u}), DRAKEN_INT64, {233});
    DrakenVector* b = p.s(strs({"\xC3\xA9"}, DRAKEN_VARCHAR));
    expect_vals<int64_t>(call(fn, nullptr, {b}), DRAKEN_INT64, {0xC3});
    // A malformed lead byte raises only when a valid row reads it.
    DrakenVector* bad = p.s(with_nulls(strs({"a", "\xFF"}, DRAKEN_NVARCHAR), {1, 0}));
    expect_vals<int64_t>(call(fn, nullptr, {bad}), DRAKEN_INT64, {97, NUL});
    DrakenVector* bad2 = p.s(strs({"a", "\xFF"}, DRAKEN_NVARCHAR));
    expect_error(call(fn, nullptr, {bad2}));
}
void test_to_ascii_dict_shape_preserved() {
    Pool p;
    DrakenVector* d = p.s(str_dict("A", "b", DRAKEN_VARCHAR));
    expect_vals<int64_t>(call(reg("draken_to_ascii"), nullptr, {d}), DRAKEN_INT64, {65, 98, 65, 98, 98}, 2);
}
// Codepoint -> its UTF-8 character; 0 -> ''; a non-scalar value fails loud.
void test_draken_to_char() {
    func_fn fn = reg("draken_to_char");
    Pool p;
    DrakenVector* v = p.f(with_nulls(dense<int64_t>({65, -1, 0, 233, 128512}, DRAKEN_INT64), {1, 0, 1, 1, 1}));
    expect_strs(call(fn, nullptr, {v}), DRAKEN_VARCHAR, {"A", nullptr, "", "\xC3\xA9", "\xF0\x9F\x98\x80"});
    for (int64_t bad : {int64_t{-1}, int64_t{0xD800}, int64_t{0x110000}}) {
        DrakenVector* b = p.f(dense<int64_t>({bad}, DRAKEN_INT64));
        expect_error(call(fn, nullptr, {b}));
    }
    DrakenVector* s = p.s(strs({"A"}));
    expect_error(call(fn, nullptr, {s}));
}
void test_to_char_dict_shape_preserved() {
    Pool p;
    DrakenVector* d = p.f(dict<int32_t>({65, 98}, DRAKEN_INT32));
    expect_strs(call(reg("draken_to_char"), nullptr, {d}), DRAKEN_VARCHAR, {"A", "b", "A", "b", "b"}, 2);
}
// n random BYTES per row as VARBINARY; VOLATILE, so rows draw independently.
void test_draken_random_string() {
    func_fn fn = reg("draken_random_string");
    Pool p;
    DrakenVector* v = p.f(with_nulls(dense<int64_t>({0, 3, 5, 20, 20}, DRAKEN_INT64), {1, 0, 1, 1, 1}));
    VecResult r = call(fn, nullptr, {v});
    CHECK(!is_error(r)); CHECK(r.type == DRAKEN_VARBINARY); CHECK(r.length == 5);
    CHECK(!res_null(r, 0)); CHECK(res_row(r, 0).size() == 0);
    CHECK(res_null(r, 1));
    CHECK(res_row(r, 2).size() == 5);
    CHECK(res_row(r, 3).size() == 20); CHECK(res_row(r, 4).size() == 20);
    CHECK(res_row(r, 3) != res_row(r, 4));   // same n, independent draws
    free_res(r);
    DrakenVector* neg = p.f(dense<int64_t>({-1}, DRAKEN_INT64));
    expect_error(call(fn, nullptr, {neg}));
    DrakenVector* s = p.s(strs({"3"}));
    expect_error(call(fn, nullptr, {s}));
}

// --- digests -------------------------------------------------------------------
// Lowercase hex of the digest of the raw bytes; "abc" and "" are the standard vectors.
static void run_digest(const char* name, DrakenType dt, const char* abc, const char* empty) {
    func_fn fn = reg(name);
    Pool p;
    DrakenVector* v = p.s(with_nulls(strs({"abc", "abc", ""}), {1, 0, 1}));
    expect_strs(call(fn, nullptr, {v}), dt, {abc, nullptr, empty});
    DrakenVector* i = p.f(dense<int64_t>({1}, DRAKEN_INT64));
    expect_error(call(fn, nullptr, {i}));
    expect_error(call(fn, nullptr, {v, v}));
}
static void run_digest_dict(const char* name, DrakenType dt, const char* abc, const char* empty) {
    Pool p;
    DrakenVector* d = p.s(str_dict("abc", "", DRAKEN_VARBINARY));
    expect_strs(call(reg(name), nullptr, {d}), dt, {abc, empty, abc, empty, empty}, 2);
}
#define DIGEST_TEST(kernel, DT, ABC, EMPTY)                                              \
    void test_draken_##kernel() { run_digest("draken_" #kernel, DT, ABC, EMPTY); }       \
    void test_##kernel##_dict_shape_preserved() { run_digest_dict("draken_" #kernel, DT, ABC, EMPTY); }
DIGEST_TEST(md5, DRAKEN_VARCHAR, "900150983cd24fb0d6963f7d28e17f72", "d41d8cd98f00b204e9800998ecf8427e")
DIGEST_TEST(sha1, DRAKEN_VARCHAR, "a9993e364706816aba3e25717850c26c9cd0d89d", "da39a3ee5e6b4b0d3255bfef95601890afd80709")
DIGEST_TEST(sha224, DRAKEN_VARCHAR, "23097d223405d8228642a477bda255b32aadbce4bda0b3f7e36c9da7",
            "d14a028c2a3a2bc9476102bb288234c415a2b01f828ea62ac5b3e42f")
DIGEST_TEST(sha256, DRAKEN_VARCHAR, "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")
DIGEST_TEST(sha384, DRAKEN_VARCHAR,
            "cb00753f45a35e8bb5a03d699ac65007272c32ab0eded1631a8b605a43ff5bed8086072ba1e7cc2358baeca134c825a7",
            "38b060a751ac96384cd9327eb1b1e36a21fdb71114be07434c0cc7bf63f6e1da274edebfe76f65fbd51ad2f14898b95b")
DIGEST_TEST(sha512, DRAKEN_VARCHAR,
            "ddaf35a193617abacc417349ae20413112e6fa4e89a97ea20a9eeee64b55d39a2192992a274fc1a836ba3c23a3feebbd454d4423643ce80e2a9ac94fa54ca49f",
            "cf83e1357eefb8bdf1542850d66d8007d620e4050b5715dc83f4a921d36ce9ce47d0d13c5d85f2b0ff8318d2877eec2f63b931bd47417a81a538327af927da3e")
// HASH: XXH3-64 as minimal lowercase hex, VARBINARY.
DIGEST_TEST(hash, DRAKEN_VARBINARY, "78af5f94892f3950", "2d06800538d394c2")

// --- HEX / BASE64 / BASE85 -----------------------------------------------------
// Encoders give VARCHAR, decoders VARBINARY; '' maps to ''. A decoder raises on
// malformed text, but only when a valid row reads it.
static void run_codec(const char* enc, const char* dec, const char* plain, const char* coded, const char* malformed) {
    Pool p;
    DrakenVector* v = p.s(with_nulls(strs({plain, plain, ""}), {1, 0, 1}));
    expect_strs(call(reg(enc), nullptr, {v}), DRAKEN_VARCHAR, {coded, nullptr, ""});
    DrakenVector* c = p.s(with_nulls(strs({coded, malformed, ""}), {1, 0, 1}));
    expect_strs(call(reg(dec), nullptr, {c}), DRAKEN_VARBINARY, {plain, nullptr, ""});
    DrakenVector* bad = p.s(strs({coded, malformed}));
    expect_error(call(reg(dec), nullptr, {bad}));
    DrakenVector* i = p.f(dense<int64_t>({1}, DRAKEN_INT64));
    expect_error(call(reg(enc), nullptr, {i}));
    expect_error(call(reg(dec), nullptr, {i}));
}
static void run_codec_dict(const char* name, DrakenType dt, const char* a, const char* ea, const char* b, const char* eb) {
    Pool p;
    DrakenVector* d = p.s(str_dict(a, b, DRAKEN_VARCHAR));
    expect_strs(call(reg(name), nullptr, {d}), dt, {ea, eb, ea, eb, eb}, 2);
}
// HEX_ENCODE uses the uppercase table.
void test_draken_hex_encode() { run_codec("draken_hex_encode", "draken_hex_decode", "Jo", "4A6F", "zz"); }
void test_draken_hex_decode() { run_codec("draken_hex_encode", "draken_hex_decode", "hello world!!", "68656C6C6F20776F726C642121", "4A6"); }
void test_draken_base64_encode() { run_codec("draken_base64_encode", "draken_base64_decode", "hello", "aGVsbG8=", "!!!!"); }
void test_draken_base64_decode() { run_codec("draken_base64_encode", "draken_base64_decode", "Man", "TWFu", "TW!u"); }
// Mercurial alphabet (Python's base64.b85encode).
void test_draken_base85_encode() { run_codec("draken_base85_encode", "draken_base85_decode", "hello", "Xk~0{Zv", ",,,,,"); }
void test_draken_base85_decode() { run_codec("draken_base85_encode", "draken_base85_decode", "hello", "Xk~0{Zv", "Xk~0 "); }
void test_hex_encode_dict_shape_preserved() { run_codec_dict("draken_hex_encode", DRAKEN_VARCHAR, "Jo", "4A6F", "", ""); }
void test_hex_decode_dict_shape_preserved() { run_codec_dict("draken_hex_decode", DRAKEN_VARBINARY, "4A6F", "Jo", "", ""); }
void test_base64_encode_dict_shape_preserved() { run_codec_dict("draken_base64_encode", DRAKEN_VARCHAR, "hello", "aGVsbG8=", "Man", "TWFu"); }
void test_base64_decode_dict_shape_preserved() { run_codec_dict("draken_base64_decode", DRAKEN_VARBINARY, "aGVsbG8=", "hello", "TWFu", "Man"); }
void test_base85_encode_dict_shape_preserved() { run_codec_dict("draken_base85_encode", DRAKEN_VARCHAR, "hello", "Xk~0{Zv", "", ""); }
void test_base85_decode_dict_shape_preserved() { run_codec_dict("draken_base85_decode", DRAKEN_VARBINARY, "Xk~0{Zv", "hello", "", ""); }

// --- TRIM / LTRIM / RTRIM ------------------------------------------------------
// One argument strips ASCII whitespace; two strips any character of a CONSTANT set.
static void run_trim(const char* name, bool left, bool right) {
    func_fn fn = reg(name);
    Pool p;
    DrakenVector* v = p.s(with_nulls(strs({"  hi \t", " x ", "x", " long value over twelve bytes  "}), {1, 0, 1, 1}));
    expect_strs(call(fn, nullptr, {v}), DRAKEN_VARCHAR,
                {left && right ? "hi" : left ? "hi \t" : "  hi", nullptr, "x",
                 left && right ? "long value over twelve bytes" : left ? "long value over twelve bytes  "
                                                                       : " long value over twelve bytes"});
    DrakenVector* s = p.s(strs({"baXab", "X"}));
    DrakenVector* set = p.s(make_string_constant("ab", 2, DRAKEN_VARCHAR));
    expect_strs(call(fn, nullptr, {s, set}), DRAKEN_VARCHAR, {left && right ? "X" : left ? "Xab" : "baX", "X"});
    DrakenVector* none = p.s(make_string_constant("", 2, DRAKEN_VARCHAR));
    expect_strs(call(fn, nullptr, {s, none}), DRAKEN_VARCHAR, {"baXab", "X"});   // empty set strips nothing
    // NVARCHAR with a non-ASCII set consumes whole characters only; the tag is kept.
    DrakenVector* u = p.s(strs({"\xC3\xA9x\xC3\xA9"}, DRAKEN_NVARCHAR));
    DrakenVector* uset = p.s(make_string_constant("\xC3\xA9", 1, DRAKEN_NVARCHAR));
    expect_strs(call(fn, nullptr, {u, uset}), DRAKEN_NVARCHAR,
                {left && right ? "x" : left ? "x\xC3\xA9" : "\xC3\xA9x"});
    DrakenVector* percol = p.s(strs({"a", "b"}));
    expect_error(call(fn, nullptr, {s, percol}));   // the set must be a constant
    DrakenVector* i = p.f(dense<int64_t>({1}, DRAKEN_INT64));
    expect_error(call(fn, nullptr, {i}));
}
static void run_trim_dict(const char* name, const char* e0, const char* e1) {
    Pool p;
    DrakenVector* d = p.s(str_dict(" ab ", " a value past twelve bytes ", DRAKEN_VARCHAR));
    expect_strs(call(reg(name), nullptr, {d}), DRAKEN_VARCHAR, {e0, e1, e0, e1, e1}, 2);
}
void test_draken_trim()  { run_trim("draken_trim", true, true); }
void test_draken_ltrim() { run_trim("draken_ltrim", true, false); }
void test_draken_rtrim() { run_trim("draken_rtrim", false, true); }
void test_trim_dict_shape_preserved()  { run_trim_dict("draken_trim", "ab", "a value past twelve bytes"); }
void test_ltrim_dict_shape_preserved() { run_trim_dict("draken_ltrim", "ab ", "a value past twelve bytes "); }
void test_rtrim_dict_shape_preserved() { run_trim_dict("draken_rtrim", " ab", " a value past twelve bytes"); }

// --- HUMANIZE ------------------------------------------------------------------
// ctx.op_code is the mode id: 0 words, 1 compact, 2 bytes, 3 si, 4 time, 5 clock,
// 6 percent, 7 odds. No ctx = words.
void test_draken_humanize() {
    func_fn fn = reg("draken_humanize");
    Pool p;
    DrakenVector* v = p.f(with_nulls(dense<int64_t>({1000000, 5, -1500, 0, -2500000000LL, 950}, DRAKEN_INT64),
                                     {1, 0, 1, 1, 1, 1}));
    expect_strs(call(fn, nullptr, {v}), DRAKEN_VARCHAR,
                {"1.0 million", nullptr, "-1.5 thousand", "0", "-2.5 billion", "950"});
    struct { int mode; int64_t in; const char* out; } ints[] = {
        {1, 1500000, "1.5M"}, {2, 1500000000, "1.4 GiB"}, {3, 1500, "1.5k"}, {5, 1000000, "277:46:40"}};
    for (const auto& t : ints) {
        binary_op_ctx c = opctx(t.mode);
        DrakenVector* x = p.f(dense<int64_t>({t.in}, DRAKEN_INT64));
        expect_strs(call(fn, &c, {x}), DRAKEN_VARCHAR, {t.out});
    }
    struct { int mode; double in; const char* out; } dbls[] = {
        {6, 0.4212, "42.1%"}, {7, 0.5, "1 in 2"}, {4, 0.0025, "2.5 milliseconds"}};
    for (const auto& t : dbls) {
        binary_op_ctx c = opctx(t.mode);
        DrakenVector* x = p.f(dense<double>({t.in}, DRAKEN_FLOAT64));
        expect_strs(call(fn, &c, {x}), DRAKEN_VARCHAR, {t.out});
    }
    // odds is defined on (0, 1] only: 0 is a NULL row, not a clamped answer.
    binary_op_ctx odds = opctx(7);
    DrakenVector* z = p.f(dense<double>({0.5, 0.0}, DRAKEN_FLOAT64));
    expect_strs(call(fn, &odds, {z}), DRAKEN_VARCHAR, {"1 in 2", nullptr});
    binary_op_ctx bad = opctx(8);
    expect_error(call(fn, &bad, {v}));
    DrakenVector* s = p.s(strs({"1"}));
    expect_error(call(fn, nullptr, {s}));
    DrakenVector* dec = p.f(dense<int64_t>({150}, DRAKEN_DECIMAL));
    expect_error(call(fn, nullptr, {dec}));         // DECIMAL needs its scale ctx
}
void test_humanize_dict_shape_preserved() {
    Pool p;
    DrakenVector* d = p.f(dict<int64_t>({1000000, 0}, DRAKEN_INT64));
    expect_strs(call(reg("draken_humanize"), nullptr, {d}), DRAKEN_VARCHAR,
                {"1.0 million", "0", "1.0 million", "0", "0"}, 2);
}

// --- IPv4 ----------------------------------------------------------------------
// AND with the /prefix netmask; the prefix is a scalar read from row 0.
void test_draken_ip_trunc() {
    func_fn fn = reg("draken_ip_trunc");
    Pool p;
    DrakenVector* a = p.f(with_nulls(dense<uint32_t>({0xC0A80105u, 1u, 0x0A0B0C0Du}, DRAKEN_UINT32), {1, 0, 1}));
    DrakenVector* p24 = p.f(konst<int64_t>(24, 3, DRAKEN_INT64));
    expect_vals<uint32_t>(call(fn, nullptr, {a, p24}), DRAKEN_UINT32, {0xC0A80100u, NUL, 0x0A0B0C00u});
    DrakenVector* p8 = p.f(konst<int64_t>(8, 3, DRAKEN_INT64));
    expect_vals<uint32_t>(call(fn, nullptr, {a, p8}), DRAKEN_UINT32, {0xC0000000u, NUL, 0x0A000000u});
    DrakenVector* p33 = p.f(konst<int64_t>(33, 3, DRAKEN_INT64));
    expect_error(call(fn, nullptr, {a, p33}));      // range-checked, never clamped
    expect_error(call(fn, nullptr, {a}));
}
void test_ip_trunc_dict_shape_preserved() {
    Pool p;
    DrakenVector* d = p.f(dict<uint32_t>({0xC0A80105u, 0x0A0B0C0Du}, DRAKEN_UINT32));
    DrakenVector* p16 = p.f(konst<int64_t>(16, 5, DRAKEN_INT64));
    expect_vals<uint32_t>(call(reg("draken_ip_trunc"), nullptr, {d, p16}), DRAKEN_UINT32,
                          {0xC0A80000u, 0x0A0B0000u, 0xC0A80000u, 0x0A0B0000u, 0x0A0B0000u}, 2);
}
// addr <<= cidr and cidr >>= addr are one predicate: the operand TYPES say which is which.
void test_draken_ipv4_in_cidr() {
    func_fn fn = reg("draken_ipv4_in_cidr");
    Pool p;
    DrakenVector* a = p.f(with_nulls(dense<uint32_t>({0xC0A80105u, 1u, 0x0A0B0C0Du}, DRAKEN_UINT32), {1, 0, 1}));
    DrakenVector* net = p.s(make_string_constant("192.168.0.0/16", 3, DRAKEN_VARCHAR));
    expect_bools(call(fn, nullptr, {a, net}), {1, -1, 0});
    expect_bools(call(fn, nullptr, {net, a}), {1, -1, 0});
    DrakenVector* junk = p.s(make_string_constant("not a cidr", 3, DRAKEN_VARCHAR));
    expect_error(call(fn, nullptr, {a, junk}));     // a malformed network is an error, never a non-match
    expect_error(call(fn, nullptr, {a}));
}

// --- kernels whose value/shape cases live in the shape table: the NULL row -------
void test_draken_soundex() {
    Pool p;
    DrakenVector* v = p.s(with_nulls(strs({"Robert", "x", "Rupert"}), {1, 0, 1}));
    expect_strs(call(reg("draken_soundex"), nullptr, {v}), DRAKEN_VARCHAR, {"R163", nullptr, "R163"});
}
void test_draken_reverse() {
    Pool p;
    DrakenVector* v = p.s(with_nulls(strs({"abc", "x", ""}), {1, 0, 1}));
    expect_strs(call(reg("draken_reverse"), nullptr, {v}), DRAKEN_VARCHAR, {"cba", nullptr, ""});
}
void test_draken_initcap() {
    Pool p;
    DrakenVector* v = p.s(with_nulls(strs({"hello world", "x", "ONE-two"}), {1, 0, 1}));
    expect_strs(call(reg("draken_initcap"), nullptr, {v}), DRAKEN_VARCHAR, {"Hello World", nullptr, "One-Two"});
}
void test_draken_replace() {
    Pool p;
    DrakenVector* v = p.s(with_nulls(strs({"a-b-c", "x", "none"}), {1, 0, 1}));
    DrakenVector* s = p.s(make_string_constant("-", 3, DRAKEN_VARCHAR));
    DrakenVector* r = p.s(make_string_constant("+", 3, DRAKEN_VARCHAR));
    expect_strs(call(reg("draken_replace"), nullptr, {v, s, r}), DRAKEN_VARCHAR, {"a+b+c", nullptr, "none"});
}
static void run_pad_null(const char* name, const char* e0, const char* e2) {
    Pool p;
    DrakenVector* v = p.s(with_nulls(strs({"ab", "x", "abcdef"}), {1, 0, 1}));
    DrakenVector* w = p.f(konst<int64_t>(4, 3, DRAKEN_INT64));
    DrakenVector* f = p.s(make_string_constant("*", 3, DRAKEN_VARCHAR));
    expect_strs(call(reg(name), nullptr, {v, w, f}), DRAKEN_VARCHAR, {e0, nullptr, e2});
}
void test_draken_lpad() { run_pad_null("draken_lpad", "**ab", "abcd"); }
void test_draken_rpad() { run_pad_null("draken_rpad", "ab**", "abcd"); }
// The registered draken_binop is the (ctx, left, right) dispatcher the four
// draken_binop_* group tests exercise; here it is reached by its registered name.
void test_draken_binop() {
    typedef VecResult (*binop_fn)(void*, const DrakenVector*, const DrakenVector*);
    binop_fn fn = reinterpret_cast<binop_fn>(reg("draken_binop"));
    Pool p;
    DrakenVector* l = p.f(with_nulls(dense<int64_t>({1, 2, 3}, DRAKEN_INT64), {1, 0, 1}));
    DrakenVector* r = p.f(dense<int64_t>({10, 20, 30}, DRAKEN_INT64));
    binary_op_ctx plus{1};
    expect_vals<int64_t>(fn(&plus, l, r), DRAKEN_INT64, {11, NUL, 33});
    binary_op_ctx bad{99};
    expect_error(fn(&bad, l, r));
}

// --- POWER / LOG / TRUNC / RANDOM / NORMAL -------------------------------------
// POWER(num, exp) -> FLOAT64; NULL on either side is a NULL row.
void test_draken_power() {
    func_fn fn = reg("draken_power");
    Pool p;
    DrakenVector* b = p.f(with_nulls(dense<double>({2.0, 5.0, 3.0}, DRAKEN_FLOAT64), {1, 0, 1}));
    DrakenVector* e = p.f(konst<int64_t>(2, 3, DRAKEN_INT64));
    expect_f64(call(fn, nullptr, {b, e}), {4.0, NUL, 9.0});
    DrakenVector* ib = p.f(dense<int64_t>({2}, DRAKEN_INT64));
    DrakenVector* ie = p.f(dense<int64_t>({10}, DRAKEN_INT64));
    expect_f64(call(fn, nullptr, {ib, ie}), {1024.0});
    // DECIMAL base 2.5 (scale 1) needs its scale ctx; without one it fails loud.
    binary_op_ctx c = dctx(1, 0, 0);
    DrakenVector* db = p.f(dense<int64_t>({25}, DRAKEN_DECIMAL));
    DrakenVector* e1 = p.f(konst<int64_t>(2, 1, DRAKEN_INT64));
    expect_f64(call(fn, &c, {db, e1}), {6.25});
    expect_error(call(fn, nullptr, {db, e1}));
    expect_error(call(fn, nullptr, {b, e1}));       // operand length mismatch
    expect_error(call(fn, nullptr, {b}));
}
void test_power_dict_shape_preserved() {
    Pool p;
    DrakenVector* d = p.f(dict<double>({2.0, 3.0}, DRAKEN_FLOAT64));
    DrakenVector* e = p.f(konst<int64_t>(2, 5, DRAKEN_INT64));
    expect_f64(call(reg("draken_power"), nullptr, {d, e}), {4.0, 9.0, 4.0, 9.0, 9.0}, 2);
}
// LOG(num, base) = ln(num) / ln(base), IEEE semantics: LOG(0, 10) is -inf.
void test_draken_log() {
    func_fn fn = reg("draken_log");
    Pool p;
    DrakenVector* v = p.f(with_nulls(dense<double>({8.0, 5.0, 1024.0}, DRAKEN_FLOAT64), {1, 0, 1}));
    DrakenVector* b2 = p.f(konst<double>(2.0, 3, DRAKEN_FLOAT64));
    expect_f64(call(fn, nullptr, {v, b2}), {3.0, NUL, 10.0});
    DrakenVector* t = p.f(dense<int64_t>({1000, 0}, DRAKEN_INT64));
    DrakenVector* b10 = p.f(konst<int64_t>(10, 2, DRAKEN_INT64));
    VecResult r = call(fn, nullptr, {t, b10});
    CHECK(!is_error(r)); CHECK(r.type == DRAKEN_FLOAT64);
    CHECK(std::fabs(val_at<double>(r, 0) - 3.0) <= 1e-9);
    CHECK(std::isinf(val_at<double>(r, 1))); CHECK(val_at<double>(r, 1) < 0);
    free_res(r);
    expect_error(call(fn, nullptr, {v, b10}));      // operand length mismatch
    expect_error(call(fn, nullptr, {v}));
}
void test_log_dict_shape_preserved() {
    Pool p;
    DrakenVector* d = p.f(dict<double>({8.0, 4.0}, DRAKEN_FLOAT64));
    DrakenVector* b = p.f(konst<double>(2.0, 5, DRAKEN_FLOAT64));
    expect_f64(call(reg("draken_log"), nullptr, {d, b}), {3.0, 2.0, 3.0, 2.0, 2.0}, 2);
}
// TRUNC(num[, scale]) -> FLOAT64, toward zero; DECIMAL truncates exactly.
static void run_trunc(const char* name) {
    func_fn fn = reg(name);
    Pool p;
    DrakenVector* v = p.f(with_nulls(dense<double>({3.789, 1.0, -3.789}, DRAKEN_FLOAT64), {1, 0, 1}));
    expect_f64(call(fn, nullptr, {v}), {3.0, NUL, -3.0});
    DrakenVector* d2 = p.f(konst<int64_t>(2, 3, DRAKEN_INT64));
    expect_f64(call(fn, nullptr, {v, d2}), {3.78, NUL, -3.78});
    binary_op_ctx c = dctx(3, 0, 0);
    DrakenVector* dec = p.f(dense<int64_t>({3789}, DRAKEN_DECIMAL));
    DrakenVector* d1 = p.f(konst<int64_t>(2, 1, DRAKEN_INT64));
    expect_f64(call(fn, &c, {dec, d1}), {3.78});
    expect_error(call(fn, nullptr, {dec, d1}));
    expect_error(call(fn, nullptr, {v, d1}));       // operand length mismatch
}
void test_draken_trunc() {
    run_trunc("draken_trunc");
    // The numeric kernel refuses a temporal operand rather than answer for it.
    Pool p;
    DrakenVector* d = p.f(dense<int32_t>({19782}, DRAKEN_DATE32));
    expect_error(call(reg("draken_trunc"), nullptr, {d}));
}
void test_draken_trunc_numeric() { run_trunc("draken_trunc_numeric"); }
void test_trunc_dict_shape_preserved() {
    Pool p;
    DrakenVector* d = p.f(dict<double>({3.789, -1.5}, DRAKEN_FLOAT64));
    expect_f64(call(reg("draken_trunc"), nullptr, {d}), {3.0, -1.0, 3.0, -1.0, -1.0}, 2);
}
// RANDOM / NORMAL: one value per row of the single operand (its VALUE is ignored),
// never NULL. Checked as distributions over 4096 rows.
static void run_rng(const char* name, bool uniform) {
    func_fn fn = reg(name);
    Pool p;
    const uint32_t n = 4096;
    DrakenVector* carrier = p.f(konst<int64_t>(0, n, DRAKEN_INT64));
    VecResult r = call(fn, nullptr, {carrier});
    CHECK(!is_error(r)); CHECK(r.type == DRAKEN_FLOAT64); CHECK(r.length == n); CHECK(r.validity == nullptr);
    double sum = 0.0, sumsq = 0.0;
    for (uint32_t i = 0; i < n; ++i) {
        const double x = val_at<double>(r, i);
        CHECK(std::isfinite(x));
        if (uniform) CHECK(x >= 0.0 && x < 1.0);
        sum += x; sumsq += x * x;
    }
    const double mean = sum / n, var = sumsq / n - mean * mean;
    if (uniform) {            // U[0,1): mean 1/2, variance 1/12
        CHECK(std::fabs(mean - 0.5) < 0.05); CHECK(std::fabs(var - 1.0 / 12.0) < 0.02);
    } else {                  // N(0,1)
        CHECK(std::fabs(mean) < 0.2); CHECK(std::fabs(var - 1.0) < 0.2);
    }
    free_res(r);
    expect_error(call(fn, nullptr, {carrier, carrier}));
}
void test_draken_random()         { run_rng("draken_random", true); }
void test_draken_random_0()       { run_rng("draken_random_0", true); }
void test_draken_random_default() { run_rng("draken_random_default", true); }
void test_draken_normal()         { run_rng("draken_normal", false); }
void test_draken_normal_0()       { run_rng("draken_normal_0", false); }
void test_draken_normal_default() { run_rng("draken_normal_default", false); }

// --- temporal functions --------------------------------------------------------
// Epoch SECONDS -> TIMESTAMP(us). Only live rows are range-checked.
void test_draken_from_unixtime() {
    func_fn fn = reg("draken_from_unixtime");
    Pool p;
    DrakenVector* v = p.f(with_nulls(dense<int64_t>({1, INT64_MAX, -1}, DRAKEN_INT64), {1, 0, 1}));
    VecResult r = call(fn, nullptr, {v});
    CHECK(!is_error(r)); CHECK(r.ts_unit == 2);
    expect_vals<int64_t>(r, DRAKEN_TIMESTAMP64, {1000000, NUL, -1000000});
    DrakenVector* f = p.f(dense<double>({1.5}, DRAKEN_FLOAT64));
    expect_vals<int64_t>(call(fn, nullptr, {f}), DRAKEN_TIMESTAMP64, {1500000});
    DrakenVector* big = p.f(dense<int64_t>({INT64_MAX}, DRAKEN_INT64));
    expect_error(call(fn, nullptr, {big}));
    DrakenVector* s = p.s(strs({"1"}));
    expect_error(call(fn, nullptr, {s}));
}
void test_from_unixtime_dict_shape_preserved() {
    Pool p;
    DrakenVector* d = p.f(dict<int64_t>({1, 2}, DRAKEN_INT64));
    expect_vals<int64_t>(call(reg("draken_from_unixtime"), nullptr, {d}), DRAKEN_TIMESTAMP64,
                         {1000000, 2000000, 1000000, 2000000, 2000000}, 2);
}
// TIMESTAMP|DATE -> INT64 unix seconds (floor); the TIMESTAMP's unit rides in ctx.left_unit.
void test_draken_unixtime() {
    func_fn fn = reg("draken_unixtime");
    Pool p;
    binary_op_ctx us = uctx(2, 0);
    DrakenVector* t = p.f(with_nulls(dense<int64_t>({1500000, 7, -1}, DRAKEN_TIMESTAMP64), {1, 0, 1}));
    expect_vals<int64_t>(call(fn, &us, {t}), DRAKEN_INT64, {1, NUL, -1});
    DrakenVector* d = p.f(dense<int32_t>({1, -1}, DRAKEN_DATE32));
    expect_vals<int64_t>(call(fn, nullptr, {d}), DRAKEN_INT64, {86400, -86400});
    expect_error(call(fn, nullptr, {t}));           // a TIMESTAMP needs its unit
    DrakenVector* i = p.f(dense<int64_t>({1}, DRAKEN_INT64));
    expect_error(call(fn, &us, {i}));
}
void test_unixtime_dict_shape_preserved() {
    Pool p;
    binary_op_ctx ms = uctx(1, 0);
    DrakenVector* d = p.f(dict<int64_t>({2500, -1}, DRAKEN_TIMESTAMP64));
    expect_vals<int64_t>(call(reg("draken_unixtime"), &ms, {d}), DRAKEN_INT64, {2, -1, 2, -1, -1}, 2);
}
// DATEDIFF(part, start, end) = end - start; ctx.op_code is the part:
// 0 us, 1 ms, 2 s, 3 min, 4 h, 5 days, 6 weeks, 7 months, 8 quarters, 9 years.
void test_draken_datediff() {
    func_fn fn = reg("draken_datediff");
    Pool p;
    DrakenVector* s = p.f(with_nulls(dense<int32_t>({0, 0, 10}, DRAKEN_DATE32), {1, 0, 1}));
    DrakenVector* e = p.f(dense<int32_t>({19782, 5, 3}, DRAKEN_DATE32));
    binary_op_ctx days = opctx(5), months = opctx(7), years = opctx(9);
    expect_vals<int64_t>(call(fn, &days, {s, e}), DRAKEN_INT64, {19782, NUL, -7});
    // 1970-01-01 -> 2024-02-29: 54 years and 1 month of calendar boundaries.
    DrakenVector* s1 = p.f(dense<int32_t>({0}, DRAKEN_DATE32));
    DrakenVector* e1 = p.f(dense<int32_t>({19782}, DRAKEN_DATE32));
    expect_vals<int64_t>(call(fn, &months, {s1, e1}), DRAKEN_INT64, {649});
    expect_vals<int64_t>(call(fn, &years, {s1, e1}), DRAKEN_INT64, {54});
    // TIMESTAMP operands at different units: 0 s -> 7,200,000 ms is 2 hours.
    binary_op_ctx hours = opctx(4); hours.left_unit = 0; hours.right_unit = 1;
    DrakenVector* ts = p.f(dense<int64_t>({0}, DRAKEN_TIMESTAMP64));
    DrakenVector* te = p.f(dense<int64_t>({7200000}, DRAKEN_TIMESTAMP64));
    expect_vals<int64_t>(call(fn, &hours, {ts, te}), DRAKEN_INT64, {2});
    expect_error(call(fn, nullptr, {s, e}));
    expect_error(call(fn, &days, {s}));
}
// TIMEDIFF(t1, t2): whole hours t2 - t1, truncated toward zero, so swapping only flips the sign.
void test_draken_timediff() {
    func_fn fn = reg("draken_timediff");
    Pool p;
    binary_op_ctx h = opctx(4);   // seconds on both sides
    DrakenVector* a = p.f(with_nulls(dense<int64_t>({0, 0}, DRAKEN_TIMESTAMP64), {1, 0}));
    DrakenVector* b = p.f(dense<int64_t>({5400, 5400}, DRAKEN_TIMESTAMP64));   // +1h30m
    expect_vals<int64_t>(call(fn, &h, {a, b}), DRAKEN_INT64, {1, NUL});
    expect_vals<int64_t>(call(fn, &h, {b, a}), DRAKEN_INT64, {-1, NUL});
    binary_op_ctx d = opctx(5);
    expect_error(call(fn, &d, {a, b}));             // the diff kind must be hours
    expect_error(call(fn, nullptr, {a, b}));
}
// TIME_BUCKET: floor to a magnitude-wide bucket. unit_kind 1 s, 2 min, 3 h, 4 day,
// 5 week (ISO Monday), 6 month, 7 quarter, 8 year. A TIMESTAMP keeps its unit; a DATE
// becomes TIMESTAMP(us).
void test_draken_time_bucket() {
    func_fn fn = reg("draken_time_bucket");
    Pool p;
    time_bucket_ctx* q15 = kernel_alloc_time_bucket_ctx(15, 2, 0);   // 15 minutes over seconds
    DrakenVector* t = p.f(with_nulls(dense<int64_t>({3723, 1, 899}, DRAKEN_TIMESTAMP64), {1, 0, 1}));
    VecResult r = call(fn, q15, {t});
    CHECK(!is_error(r)); CHECK(r.ts_unit == 0);
    expect_vals<int64_t>(r, DRAKEN_TIMESTAMP64, {3600, NUL, 0});
    const int64_t day = 86400LL * 1000000;
    DrakenVector* d = p.f(dense<int32_t>({19782}, DRAKEN_DATE32));   // Thursday 2024-02-29
    time_bucket_ctx* d1 = kernel_alloc_time_bucket_ctx(1, 4, 2);
    time_bucket_ctx* w1 = kernel_alloc_time_bucket_ctx(1, 5, 2);
    time_bucket_ctx* m1 = kernel_alloc_time_bucket_ctx(1, 6, 2);
    r = call(fn, d1, {d});
    CHECK(!is_error(r)); CHECK(r.ts_unit == 2);
    expect_vals<int64_t>(r, DRAKEN_TIMESTAMP64, {19782 * day});
    expect_vals<int64_t>(call(fn, w1, {d}), DRAKEN_TIMESTAMP64, {19779 * day});   // Monday 2024-02-26
    expect_vals<int64_t>(call(fn, m1, {d}), DRAKEN_TIMESTAMP64, {19754 * day});   // 2024-02-01
    time_bucket_ctx* bad = kernel_alloc_time_bucket_ctx(1, 9, 2);
    expect_error(call(fn, bad, {d}));
    expect_error(call(fn, nullptr, {t}));
    // A second operand first: one width per row, NULL where either is NULL.
    DrakenVector* days = p.f(dense<int32_t>({19782, 19782, 19782, 19782}, DRAKEN_DATE32));
    DrakenVector* widths = p.f(with_nulls(dense<int32_t>({1, 5, 0, 7}, DRAKEN_INT32), {1, 1, 0, 1}));
    r = call(fn, d1, {widths, days});
    CHECK(!is_error(r)); CHECK(r.ts_unit == 2);
    expect_vals<int64_t>(r, DRAKEN_TIMESTAMP64, {19782 * day, 19780 * day, NUL, 19782 * day});
    DrakenVector* zero = p.f(dense<int64_t>({1, 0, 1, 1}, DRAKEN_INT64));
    expect_error(call(fn, d1, {zero, days}));
    DrakenVector* wide = p.f(dense<uint64_t>({1, 1, 1, UINT64_MAX}, DRAKEN_UINT64));
    expect_error(call(fn, d1, {wide, days}));
    expect_error(call(fn, d1, {p.f(dense<double>({1, 1, 1, 1}, DRAKEN_FLOAT64)), days}));
    for (time_bucket_ctx* c : {q15, d1, w1, m1, bad}) kernel_free_context(c);
}
void test_time_bucket_dict_shape_preserved() {
    Pool p;
    time_bucket_ctx* h1 = kernel_alloc_time_bucket_ctx(1, 3, 0);
    DrakenVector* d = p.f(dict<int64_t>({3723, 7300}, DRAKEN_TIMESTAMP64));
    expect_vals<int64_t>(call(reg("draken_time_bucket"), h1, {d}), DRAKEN_TIMESTAMP64,
                         {3600, 7200, 3600, 7200, 7200}, 2);
    kernel_free_context(h1);
}
// FORMAT_TIMESTAMP: the strftime pattern is a bind-time literal in the ctx.
void test_draken_date_format() {
    func_fn fn = reg("draken_date_format");
    Pool p;
    format_ctx* ymd = kernel_alloc_format_ctx(2, "%Y-%m-%d", 8, 0);
    format_ctx* hms = kernel_alloc_format_ctx(2, "%H:%M:%S", 8, 0);
    DrakenVector* t = p.f(with_nulls(dense<int64_t>({kTsUs, 0, 0}, DRAKEN_TIMESTAMP64), {1, 0, 1}));
    expect_strs(call(fn, ymd, {t}), DRAKEN_VARCHAR, {"2024-02-29", nullptr, "1970-01-01"});
    expect_strs(call(fn, hms, {t}), DRAKEN_VARCHAR, {"01:02:03", nullptr, "00:00:00"});
    DrakenVector* d = p.f(dense<int32_t>({19782}, DRAKEN_DATE32));
    expect_strs(call(fn, ymd, {d}), DRAKEN_VARCHAR, {"2024-02-29"});
    expect_error(call(fn, nullptr, {t}));
    DrakenVector* i = p.f(dense<int64_t>({1}, DRAKEN_INT64));
    expect_error(call(fn, ymd, {i}));
    kernel_free_context(ymd); kernel_free_context(hms);
}
void test_date_format_dict_shape_preserved() {
    Pool p;
    format_ctx* ymd = kernel_alloc_format_ctx(2, "%Y-%m-%d", 8, 0);
    DrakenVector* d = p.f(dict<int32_t>({19782, 0}, DRAKEN_DATE32));
    expect_strs(call(reg("draken_date_format"), ymd, {d}), DRAKEN_VARCHAR,
                {"2024-02-29", "1970-01-01", "2024-02-29", "1970-01-01", "1970-01-01"}, 2);
    kernel_free_context(ymd);
}

// --- ARRAY / JSON kernels ------------------------------------------------------
// An ARRAY result: data = int32 offsets, elements on r.child. One entry per row:
// NUL for a NULL row, else the row's elements (NUL / nullptr = a NULL element).
// `elem` DRAKEN_NULL leaves the element tag unchecked (expect_array_strs only).
typedef std::optional<std::vector<std::optional<int64_t>>> IRow;
typedef std::optional<std::vector<const char*>> SRow;
static void array_span(const VecResult& r, uint32_t row, int32_t* start, int32_t* end) {
    const int32_t* off = static_cast<const int32_t*>(r.data);
    const uint32_t phys = r.selection[row];
    *start = off[phys]; *end = off[phys + 1];
}
static void expect_array_i64(VecResult r, DrakenType elem, std::vector<IRow> rows) {
    CHECK(!is_error(r)); CHECK(r.type == DRAKEN_ARRAY); CHECK(r.length == rows.size());
    for (uint32_t i = 0; i < rows.size(); ++i) {
        if (!rows[i]) { CHECK(res_null(r, i)); continue; }
        CHECK(!res_null(r, i));
        int32_t s, e; array_span(r, i, &s, &e);
        CHECK(static_cast<size_t>(e - s) == rows[i]->size());
        if (e > s) { CHECK(r.child != nullptr); CHECK(r.child->type == elem); }
        for (int32_t k = s; k < e; ++k) {
            const auto& w = (*rows[i])[k - s];
            check_row<int64_t>(*r.child, static_cast<uint32_t>(k), w ? &*w : nullptr);
        }
    }
    free_res(r);
}
static void expect_array_strs(VecResult r, DrakenType elem, std::vector<SRow> rows) {
    CHECK(!is_error(r)); CHECK(r.type == DRAKEN_ARRAY); CHECK(r.length == rows.size());
    for (uint32_t i = 0; i < rows.size(); ++i) {
        if (!rows[i]) { CHECK(res_null(r, i)); continue; }
        CHECK(!res_null(r, i));
        int32_t s, e; array_span(r, i, &s, &e);
        CHECK(static_cast<size_t>(e - s) == rows[i]->size());
        if (e > s) { CHECK(r.child != nullptr); if (elem != DRAKEN_NULL) CHECK(r.child->type == elem); }
        for (int32_t k = s; k < e; ++k) check_str_row(*r.child, static_cast<uint32_t>(k), (*rows[i])[k - s]);
    }
    free_res(r);
}
// Rows [3,1,2], NULL, [9,NULL], [] over an INT64 child (element 4 is NULL).
static DrakenVector* sample_array(Pool& p, DrakenVector** child) {
    *child = p.f(with_nulls(dense<int64_t>({3, 1, 2, 9, 7}, DRAKEN_INT64), {1, 1, 1, 1, 0}));
    return p.f(with_nulls(make_array_parent({0, 3, 3, 5, 5}, kIdent, 4), {1, 0, 1, 1}));
}
// LENGTH(arr): the element count from the offsets alone; a NULL row is NULL, not 0.
void test_draken_length_array() {
    func_fn fn = reg("draken_length_array");
    Pool p;
    DrakenVector* child;
    DrakenVector* a = sample_array(p, &child);
    expect_vals<int64_t>(call(fn, nullptr, {a}), DRAKEN_INT64, {3, NUL, 2, 0});
    expect_error(call(fn, nullptr, {child}));       // operand must be ARRAY
    expect_error(call(fn, nullptr, {a, child}));
}
// SORT(arr): ascending per row, NULL elements last; a NULL row stays NULL.
void test_draken_sort() {
    func_fn fn = reg("draken_sort");
    Pool p;
    DrakenVector* child;
    DrakenVector* a = sample_array(p, &child);
    expect_array_i64(call(fn, nullptr, {a, child}), DRAKEN_INT64,
                     {IRow{{1, 2, 3}}, NUL, IRow{{9, NUL}}, IRow{{}}});
    DrakenVector* sc = p.s(strs({"pear", "apple", "fig"}));
    DrakenVector* sa = p.f(make_array_parent({0, 3}, kIdent, 1));
    expect_array_strs(call(fn, nullptr, {sa, sc}), DRAKEN_VARCHAR, {SRow{{"apple", "fig", "pear"}}});
    expect_error(call(fn, nullptr, {a}));           // the child operand is mandatory
    expect_error(call(fn, nullptr, {child, child}));
}
// One term's BM25: idf * tf / (tf + 1.2 * (0.25 + 0.75 * length / average length)).
void test_draken__bm25_term() {
    func_fn fn = reg("draken__bm25_term");
    Pool p;
    DrakenVector* child = p.s(with_nulls(strs({"red", "planet", "red", "sky", "red"}), {1, 1, 1, 1, 0}));
    DrakenVector* a = p.f(with_nulls(make_array_parent({0, 3, 3, 3, 5}, kIdent, 4), {1, 0, 1, 1}));
    DrakenVector* term = p.s(make_string_constant("red", 4, DRAKEN_VARCHAR));
    DrakenVector* holding = p.f(konst<int64_t>(1, 4, DRAKEN_INT64));
    DrakenVector* rows = p.f(konst<int64_t>(3, 4, DRAKEN_INT64));
    DrakenVector* words = p.f(konst<int64_t>(6, 4, DRAKEN_INT64));
    const double first = std::log(1.0 + 2.5 / 1.5) * 2.0 / (2.0 + 1.2 * (0.25 + 0.75 * 3.0 / 2.0));
    // Twice in row 0; row 1 is a NULL list; row 2 is empty; a NULL element is no word.
    expect_f64(call(fn, nullptr, {a, term, holding, rows, words, child}), {first, NUL, 0.0, 0.0});
    // `re*` is the words starting `re`: the same two as `red`, and never the NULL element.
    DrakenVector* open = p.s(make_string_constant("re*", 4, DRAKEN_VARCHAR));
    expect_f64(call(fn, nullptr, {a, open, holding, rows, words, child}), {first, NUL, 0.0, 0.0});
    // The counts are read per row, and a NULL one makes the score NULL.
    DrakenVector* two = p.f(make_array_parent({0, 3, 6}, kIdent, 2));
    DrakenVector* twice = p.s(strs({"red", "planet", "red", "red", "planet", "red"}));
    DrakenVector* term2 = p.s(make_string_constant("red", 2, DRAKEN_VARCHAR));
    DrakenVector* rows2 = p.f(konst<int64_t>(3, 2, DRAKEN_INT64));
    DrakenVector* words2 = p.f(konst<int64_t>(6, 2, DRAKEN_INT64));
    DrakenVector* varied = p.f(dense<int64_t>({1, 3}, DRAKEN_INT64));
    const double second = first / std::log(1.0 + 2.5 / 1.5) * std::log(1.0 + 0.5 / 3.5);
    expect_f64(call(fn, nullptr, {two, term2, varied, rows2, words2, twice}), {first, second});
    DrakenVector* missing = p.f(with_nulls(dense<int64_t>({1, 1}, DRAKEN_INT64), {1, 0}));
    expect_f64(call(fn, nullptr, {two, term2, missing, rows2, words2, twice}), {first, NUL});
    expect_error(call(fn, nullptr, {a, term, holding, rows, words}));          // no elements
    expect_error(call(fn, nullptr, {a, term, holding, rows, words, holding})); // not strings
    expect_error(call(fn, nullptr, {two, term, varied, rows2, words2, twice})); // lengths differ
}
// `@>` any / `@>>` all against a bind-time needle set; a NULL array row is NULL.
void test_draken_array_contains_any() {
    func_fn fn = reg("draken_array_contains_any");
    Pool p;
    DrakenVector* child;
    DrakenVector* a = sample_array(p, &child);
    const int64_t set[2] = {2, 9};
    in_list_ctx* c = in_list_blob(0, 0, 2, set, sizeof(set));
    const int64_t miss[1] = {100};
    in_list_ctx* m = in_list_blob(0, 0, 1, miss, sizeof(miss));
    expect_bools(call(fn, c, {a, child}), {1, -1, 1, 0});
    expect_bools(call(fn, m, {a, child}), {0, -1, 0, 0});
    const uint8_t sset[] = {1, 0, 0, 0, 'a'};
    in_list_ctx* s = in_list_blob(1, 0, 1, sset, sizeof(sset));
    expect_error(call(fn, s, {a, child}));          // a string needle set against an integer array
    expect_error(call(fn, nullptr, {a, child}));
    expect_error(call(fn, c, {child, child}));
    kernel_free_context(c); kernel_free_context(m); kernel_free_context(s);
}
void test_draken_array_contains_all() {
    func_fn fn = reg("draken_array_contains_all");
    Pool p;
    DrakenVector* child;
    DrakenVector* a = sample_array(p, &child);
    const int64_t set[2] = {1, 3};
    in_list_ctx* c = in_list_blob(0, 0, 2, set, sizeof(set));
    const int64_t part[2] = {2, 9};
    in_list_ctx* pc = in_list_blob(0, 0, 2, part, sizeof(part));
    in_list_ctx* none = in_list_blob(0, 0, 0, set, 0);
    expect_bools(call(fn, c, {a, child}), {1, -1, 0, 0});    // needles must all be in the row
    expect_bools(call(fn, pc, {a, child}), {0, -1, 0, 0});
    expect_bools(call(fn, none, {a, child}), {1, -1, 1, 1}); // empty set: true for every non-NULL row
    expect_error(call(fn, nullptr, {a, child}));
    kernel_free_context(c); kernel_free_context(pc); kernel_free_context(none);
}
// item <op> ANY/ALL(arr): a NULL row is NULL, NULL elements are skipped, so an empty row
// is FALSE for ANY and TRUE for ALL (`negate`).
void test_draken_array_compare() {
    func_fn fn = reg("draken_array_compare");
    Pool p;
    DrakenVector* child;
    DrakenVector* a = sample_array(p, &child);          // [3,1,2], NULL, [9,NULL], []
    const auto run = [&](uint8_t kind, uint8_t op, uint8_t negate, const void* item, size_t bytes,
                         DrakenVector* arr, DrakenVector* elems, std::initializer_list<int> expected) {
        in_list_ctx* c = in_list_blob(kind, negate, bytes ? 1u : 0u, item, bytes, op);
        expect_bools(call(fn, c, {arr, elems}), expected);
        kernel_free_context(c);
    };
    const int64_t three = 3, seven = 7;
    run(0, 1, 0, &three, 8, a, child, {1, -1, 0, 0});   // =  ANY
    run(0, 1, 0, &seven, 8, a, child, {0, -1, 0, 0});   // 7 only sits under a NULL element
    run(0, 2, 0, &three, 8, a, child, {1, -1, 1, 0});   // <> ANY
    run(0, 3, 0, &three, 8, a, child, {0, -1, 1, 0});   // <  ANY
    run(0, 4, 0, &three, 8, a, child, {1, -1, 0, 0});   // >  ANY
    run(0, 5, 0, &three, 8, a, child, {1, -1, 1, 0});   // <= ANY
    run(0, 6, 0, &three, 8, a, child, {1, -1, 0, 0});   // >= ANY
    run(0, 1, 1, &three, 8, a, child, {0, -1, 1, 1});   // <> ALL
    run(0, 3, 1, &three, 8, a, child, {1, -1, 0, 1});   // >= ALL
    run(0, 1, 0, &three, 0, a, child, {0, -1, 0, 0});   // an item no element can equal
    run(0, 2, 0, &three, 0, a, child, {1, -1, 1, 0});
    run(5, 1, 0, &three, 0, a, child, {-1, -1, -1, 0}); // NULL item: only the empty row answers
    run(5, 1, 1, &three, 0, a, child, {-1, -1, -1, 1});
    const uint64_t huge = 18446744073709551615ull;      // must not read as -1
    run(3, 4, 0, &huge, 8, a, child, {1, -1, 1, 0});
    DrakenVector* uc = p.f(dense<uint64_t>({huge, 5}, DRAKEN_UINT64));
    DrakenVector* ua = p.f(make_array_parent({0, 1, 2}, kIdent, 2));
    const int64_t minus = -1;
    run(3, 1, 0, &huge, 8, ua, uc, {1, 0});
    run(0, 1, 0, &minus, 8, ua, uc, {0, 0});
    run(0, 3, 0, &minus, 8, ua, uc, {1, 1});
    // The ruled float order: NaN = NaN, and NaN is above every number.
    const double nan = static_cast<double>(NAN), one = 1.0;
    DrakenVector* fc = p.f(dense<double>({nan, 1.0}, DRAKEN_FLOAT64));
    run(2, 1, 0, &nan, 8, ua, fc, {1, 0});
    run(2, 3, 0, &one, 8, ua, fc, {1, 0});
    DrakenVector* sc = p.s(strs({"a", "b", "c"}));
    DrakenVector* sa = p.f(make_array_parent({0, 2, 3}, kIdent, 2));
    const uint8_t sb[] = {1, 0, 0, 0, 'b'};
    run(1, 1, 0, sb, sizeof(sb), sa, sc, {1, 0});
    run(1, 3, 0, sb, sizeof(sb), sa, sc, {0, 1});
    run(1, 4, 0, sb, sizeof(sb), sa, sc, {1, 0});
    in_list_ctx* ok = in_list_blob(0, 0, 1, &three, 8, 1);
    in_list_ctx* no_op = in_list_blob(0, 0, 1, &three, 8);
    in_list_ctx* unordered = in_list_blob(0, 0, 0, &three, 0, 3);
    expect_error(call(fn, nullptr, {a, child}));
    expect_error(call(fn, ok, {child, child}));
    expect_error(call(fn, no_op, {a, child}));
    expect_error(call(fn, unordered, {a, child}));
    kernel_free_context(ok); kernel_free_context(no_op); kernel_free_context(unordered);
}
// GREATEST / LEAST over an ARRAY column: NULL elements skipped; a NULL, empty or
// all-NULL row is NULL. For floats a NaN never wins either reduction.
static void run_array_reduce(const char* name, int64_t first, double with_nan) {
    func_fn fn = reg(name);
    Pool p;
    DrakenVector* child;
    DrakenVector* a = sample_array(p, &child);
    expect_vals<int64_t>(call(fn, nullptr, {a, child}), DRAKEN_INT64, {first, NUL, 9, NUL});
    DrakenVector* fc = p.f(dense<double>({static_cast<double>(NAN), 1.0, 2.0}, DRAKEN_FLOAT64));
    DrakenVector* fa = p.f(make_array_parent({0, 3}, kIdent, 1));
    expect_f64(call(fn, nullptr, {fa, fc}), {with_nan});
    expect_error(call(fn, nullptr, {a}));
    expect_error(call(fn, nullptr, {child, child}));
}
void test_draken_greatest() { run_array_reduce("draken_greatest", 3, 2.0); }
void test_draken_least()    { run_array_reduce("draken_least", 1, 1.0); }
// SPLIT: Python str.split(sep, maxsplit) — separators not collapsed, '' gives [''],
// and after `limit` splits the rest is one part. The element tag is pinned separately
// (test_split_elements_keep_the_input_string_type).
static void run_split(const char* name, bool with_limit) {
    func_fn fn = reg(name);
    Pool p;
    DrakenVector* s = p.s(with_nulls(strs({"a,b,,c", "x", ""}), {1, 0, 1}));
    DrakenVector* d = p.s(make_string_constant(",", 3, DRAKEN_VARCHAR));
    if (with_limit) {
        DrakenVector* lim = p.f(konst<int64_t>(1, 3, DRAKEN_INT64));
        expect_array_strs(call(fn, nullptr, {s, d, lim}), DRAKEN_NULL, {SRow{{"a", "b,,c"}}, NUL, SRow{{""}}});
        DrakenVector* zero = p.f(konst<int64_t>(0, 3, DRAKEN_INT64));
        expect_error(call(fn, nullptr, {s, d, zero}));   // limit must be greater than 0
    } else {
        expect_array_strs(call(fn, nullptr, {s, d}), DRAKEN_NULL, {SRow{{"a", "b", "", "c"}}, NUL, SRow{{""}}});
    }
    DrakenVector* empty = p.s(make_string_constant("", 3, DRAKEN_VARCHAR));
    expect_error(call(fn, nullptr, {s, empty}));
    DrakenVector* percol = p.s(strs({",", ";", ","}));
    expect_error(call(fn, nullptr, {s, percol}));        // the delimiter must be a scalar literal
    expect_error(call(fn, nullptr, {s}));
}
void test_draken_split()   { run_split("draken_split", false); run_split("draken_split", true); }
void test_draken_split_2() { run_split("draken_split_2", false); }
void test_draken_split_3() { run_split("draken_split_3", true); }
// Top-level keys in document order; a root that is not an object fails loud.
void test_draken_jsonb_object_keys() {
    func_fn fn = reg("draken_jsonb_object_keys");
    Pool p;
    DrakenVector* v = p.s(with_nulls(strs({"{\"a\":1,\"b\":{\"c\":2}}", "[1]", "{}"}), {1, 0, 1}));
    expect_array_strs(call(fn, nullptr, {v}), DRAKEN_NVARCHAR, {SRow{{"a", "b"}}, NUL, SRow{{}}});   // keys are text
    DrakenVector* arr = p.s(strs({"[1]"}));
    expect_error(call(fn, nullptr, {arr}));
    DrakenVector* junk = p.s(strs({"{not json"}));
    expect_error(call(fn, nullptr, {junk}));
    expect_error(call(fn, nullptr, {v, v}));
}
// `doc @? path`: TRUE when the node exists — including a JSON null value; a NULL
// document is NULL; invalid JSON is an error, never a silent false.
void test_draken_json_path_exists() {
    func_fn fn = reg("draken_json_path_exists");
    Pool p;
    extraction_ctx* key = kernel_alloc_extraction_ctx(3, "a", 1, 0);
    extraction_ctx* dotted = kernel_alloc_extraction_ctx(3, "$.a.x", 5, 0);
    extraction_ctx* text_mode = kernel_alloc_extraction_ctx(4, "a", 1, 0);
    CHECK(key && dotted && text_mode);
    DrakenVector* v = p.s(with_nulls(strs({"{\"a\":null}", "{\"a\":1}", "{\"b\":1}", "{\"a\":{\"x\":1}}"}), {1, 0, 1, 1}));
    expect_bools(call(fn, key, {v}), {1, -1, 0, 1});
    expect_bools(call(fn, dotted, {v}), {0, -1, 0, 1});
    DrakenVector* junk = p.s(strs({"{not json"}));
    expect_error(call(fn, key, {junk}));
    expect_error(call(fn, text_mode, {v}));         // only the `->` pointer sub-op is accepted
    expect_error(call(fn, nullptr, {v}));
    DrakenVector* i = p.f(dense<int64_t>({1}, DRAKEN_INT64));
    expect_error(call(fn, key, {i}));
    free(key); free(dotted); free(text_mode);
}
// Scalar GENERATE_SERIES -> one ARRAY<INT64> per row; start and step default to 1, stop inclusive.
static void run_generate_series(const char* name, uint32_t nargs) {
    func_fn fn = reg(name);
    Pool p;
    DrakenVector* one = p.f(konst<int64_t>(1, 2, DRAKEN_INT64));
    DrakenVector* two = p.f(konst<int64_t>(2, 2, DRAKEN_INT64));
    DrakenVector* three = p.f(konst<int64_t>(3, 2, DRAKEN_INT64));
    DrakenVector* five = p.f(konst<int64_t>(5, 2, DRAKEN_INT64));
    DrakenVector* neg2 = p.f(konst<int64_t>(-2, 2, DRAKEN_INT64));
    DrakenVector* zero = p.f(konst<int64_t>(0, 2, DRAKEN_INT64));
    DrakenVector* null_k = p.f(with_nulls(konst<int64_t>(3, 2, DRAKEN_INT64), {0, 0}));
    DrakenVector* col = p.f(dense<int64_t>({3, 4}, DRAKEN_INT64));
    if (nargs == 1) {
        expect_array_i64(call(fn, nullptr, {three}), DRAKEN_INT64, {IRow{{1, 2, 3}}, IRow{{1, 2, 3}}});
        expect_array_i64(call(fn, nullptr, {null_k}), DRAKEN_INT64, {NUL, NUL});   // a NULL bound has no series
        expect_error(call(fn, nullptr, {col}));     // bounds must be constants
    } else if (nargs == 2) {
        expect_array_i64(call(fn, nullptr, {two, five}), DRAKEN_INT64, {IRow{{2, 3, 4, 5}}, IRow{{2, 3, 4, 5}}});
        expect_array_i64(call(fn, nullptr, {five, two}), DRAKEN_INT64, {IRow{{}}, IRow{{}}});
        expect_error(call(fn, nullptr, {two, col}));
    } else {
        expect_array_i64(call(fn, nullptr, {five, one, neg2}), DRAKEN_INT64, {IRow{{5, 3, 1}}, IRow{{5, 3, 1}}});
        expect_array_i64(call(fn, nullptr, {one, five, two}), DRAKEN_INT64, {IRow{{1, 3, 5}}, IRow{{1, 3, 5}}});
        expect_array_i64(call(fn, nullptr, {one, five, neg2}), DRAKEN_INT64, {IRow{{}}, IRow{{}}});   // step points away
        expect_error(call(fn, nullptr, {one, five, zero}));
    }
    DrakenVector* s = p.s(make_string_constant("3", 2, DRAKEN_VARCHAR));
    expect_error(call(fn, nullptr, {s}));
}
void test_draken_generate_series() {
    run_generate_series("draken_generate_series", 1);
    run_generate_series("draken_generate_series", 2);
    run_generate_series("draken_generate_series", 3);
}
void test_draken_generate_series_1() { run_generate_series("draken_generate_series_1", 1); }
void test_draken_generate_series_2() { run_generate_series("draken_generate_series_2", 2); }
void test_draken_generate_series_3() { run_generate_series("draken_generate_series_3", 3); }
// DATE/TIMESTAMP bounds with an INTERVAL step -> ARRAY<TIMESTAMP(us)>, stop included.
void test_draken_generate_series_timestamp() {
    func_fn fn = reg("draken_generate_series_timestamp");
    Pool p;
    binary_op_ctx c = uctx(2, 2);
    const int64_t day = 86400LL * 1000000;
    DrakenVector* d0 = p.f(konst<int32_t>(0, 1, DRAKEN_DATE32));
    DrakenVector* d2 = p.f(konst<int32_t>(2, 1, DRAKEN_DATE32));
    DrakenVector* step = p.f(konst<DrakenIntervalSlot>(DrakenIntervalSlot{0, day}, 1, DRAKEN_INTERVAL));
    VecResult r = call(fn, &c, {d0, d2, step});
    CHECK(!is_error(r)); CHECK(r.child != nullptr); CHECK(r.child->ts_unit == 2);
    expect_array_i64(r, DRAKEN_TIMESTAMP64, {IRow{{0, day, 2 * day}}});
    // A month step clamps and carries the clamp forward: 31 Jan, 28 Feb, 28 Mar (1970).
    DrakenVector* jan31 = p.f(konst<int32_t>(30, 1, DRAKEN_DATE32));
    DrakenVector* mar31 = p.f(konst<int32_t>(89, 1, DRAKEN_DATE32));
    DrakenVector* month = p.f(konst<DrakenIntervalSlot>(DrakenIntervalSlot{1, 0}, 1, DRAKEN_INTERVAL));
    expect_array_i64(call(fn, &c, {jan31, mar31, month}), DRAKEN_TIMESTAMP64, {IRow{{30 * day, 58 * day, 86 * day}}});
    DrakenVector* zero = p.f(konst<DrakenIntervalSlot>(DrakenIntervalSlot{0, 0}, 1, DRAKEN_INTERVAL));
    expect_error(call(fn, &c, {d0, d2, zero}));     // a zero step is refused
    expect_error(call(fn, &c, {d0, d2, d2}));       // the step must be an INTERVAL
    expect_error(call(fn, nullptr, {d0, d2, step}));
}

// SPLIT's parts are substrings of its input, so the elements carry the input's own
// string type. The value tests above do not pin the element tag; this one does.
void test_split_elements_keep_the_input_string_type() {
    Pool p;
    DrakenVector* d = p.s(make_string_constant(",", 1, DRAKEN_VARCHAR));
    for (DrakenType type : {DRAKEN_VARCHAR, DRAKEN_NVARCHAR, DRAKEN_VARBINARY}) {
        DrakenVector* s = p.s(strs({"a,b"}, type));
        VecResult r = call(reg("draken_split"), nullptr, {s, d});
        CHECK(!is_error(r)); CHECK(r.child != nullptr);
        CHECK(r.child->type == type);
        free_res(r);
    }
}

// --- EMBED / COSINE / MATCH ----------------------------------------------------
// EMBED is the static hashed projection: total, deterministic, lowercasing, with the
// width taken from the ctx. Its scores are lexical: identical text is 1, unrelated ~0.
static const uint32_t kDim = 256;
static void run_embed(const char* name) {
    func_fn fn = reg(name);
    Pool p;
    vector_dim_ctx c{kDim};
    DrakenVector* v = p.s(with_nulls(strs({"earth planet", "x", "Earth Planet", "zebra quartz"}), {1, 0, 1, 1}));
    VecResult r = call(fn, &c, {v});
    CHECK(!is_error(r)); CHECK(r.type == DRAKEN_VECTOR_FP16); CHECK(r.length == 4);
    CHECK(!res_null(r, 0)); CHECK(res_null(r, 1)); CHECK(!res_null(r, 2)); CHECK(!res_null(r, 3));
    const uint16_t* cells = static_cast<const uint16_t*>(r.data);
    const uint16_t* r0 = cells + static_cast<size_t>(r.selection[0]) * kDim;
    const uint16_t* r2 = cells + static_cast<size_t>(r.selection[2]) * kDim;
    const uint16_t* r3 = cells + static_cast<size_t>(r.selection[3]) * kDim;
    CHECK(memcmp(r0, r2, kDim * sizeof(uint16_t)) == 0);   // same text, case folded
    CHECK(memcmp(r0, r3, kDim * sizeof(uint16_t)) != 0);
    bool any_nonzero = false;
    for (uint32_t k = 0; k < kDim; ++k) any_nonzero = any_nonzero || (r0[k] & 0x7FFFu) != 0;
    CHECK(any_nonzero);
    free_res(r);
    expect_error(call(fn, nullptr, {v}));           // the width is mandatory
    vector_dim_ctx zero{0};
    expect_error(call(fn, &zero, {v}));
    DrakenVector* i = p.f(dense<int64_t>({1}, DRAKEN_INT64));
    expect_error(call(fn, &c, {i}));
}
void test_draken_embed() { run_embed("draken_embed"); }
void test_draken_embed_query() { run_embed("draken_embed_query"); }
void test_embed_dict_shape_preserved() {
    Pool p;
    vector_dim_ctx c{kDim};
    DrakenVector* d = p.s(str_dict("earth planet", "zebra quartz", DRAKEN_VARCHAR));
    VecResult r = call(reg("draken_embed"), &c, {d});
    CHECK(!is_error(r)); CHECK(r.length == 5); CHECK(r.data_length == 2);
    const uint16_t* cells = static_cast<const uint16_t*>(r.data);
    for (uint32_t i = 0; i < 5; ++i)   // rows reading the same value read the same embedding
        CHECK(memcmp(cells + static_cast<size_t>(r.selection[i]) * kDim,
                     cells + static_cast<size_t>(r.selection[kDict[i]]) * kDim, kDim * sizeof(uint16_t)) == 0);
    free_res(r);
}
// ctx for the cosine kernels; `query` (when given) is operand 1, embedded once here.
static cosine_text_ctx* cosine_ctx(const char* query) {
    const char* err = nullptr;
    cosine_text_ctx* c = kernel_alloc_cosine_text_ctx(
        kDim, reinterpret_cast<void*>(reg("draken_embed")), reinterpret_cast<const uint8_t*>(query),
        query ? static_cast<uint32_t>(strlen(query)) : 0u, query != nullptr, &err);
    if (!c) throw std::runtime_error(err ? err : "cosine ctx allocation failed");
    return c;
}
// Rows {same text, NULL, unrelated text}: similarity {1, NULL, ~0}; distance = 1 - similarity.
static void check_cosine(VecResult r, bool distance) {
    CHECK(!is_error(r)); CHECK(r.type == DRAKEN_FLOAT64); CHECK(r.length == 3);
    CHECK(!res_null(r, 0)); CHECK(res_null(r, 1)); CHECK(!res_null(r, 2));
    const double same = val_at<double>(r, 0), other = val_at<double>(r, 2);
    if (distance) { CHECK(std::fabs(same) <= 1e-6); CHECK(other > 0.5); }
    else          { CHECK(std::fabs(same - 1.0) <= 1e-6); CHECK(std::fabs(other) < 0.5); }
    free_res(r);
}
static void run_cosine_text(const char* name, bool distance) {
    func_fn fn = reg(name);
    Pool p;
    cosine_text_ctx* c = cosine_ctx(nullptr);
    DrakenVector* a = p.s(with_nulls(strs({"earth planet", "earth planet", "earth planet"}), {1, 0, 1}));
    DrakenVector* b = p.s(strs({"Earth Planet", "earth planet", "zebra quartz"}));
    check_cosine(call(fn, c, {a, b}), distance);
    if (!distance) {   // a zero-magnitude embedding has no direction: NaN, not 0
        DrakenVector* e = p.s(strs({""}));
        DrakenVector* q = p.s(strs({"earth planet"}));
        VecResult r = call(fn, c, {e, q});
        CHECK(!is_error(r)); CHECK(std::isnan(val_at<double>(r, 0)));
        free_res(r);
    }
    DrakenVector* one = p.s(strs({"earth planet"}));
    expect_error(call(fn, c, {a, one}));            // operand lengths must match
    DrakenVector* i = p.f(dense<int64_t>({1, 2, 3}, DRAKEN_INT64));
    expect_error(call(fn, c, {i, b}));
    expect_error(call(fn, nullptr, {a, b}));
    kernel_free_context(c);
}
void test_draken_cosine_similarity_text() { run_cosine_text("draken_cosine_similarity_text", false); }
void test_draken_cosine_distance_text()   { run_cosine_text("draken_cosine_distance_text", true); }
// The embedding index column is EMBED's own output over the text column.
struct EmbeddedColumn {
    VecResult r;
    DrakenVector v;
    explicit EmbeddedColumn(DrakenVector* text) {
        vector_dim_ctx c{kDim};
        r = call(reg("draken_embed"), &c, {text});
        if (is_error(r)) throw std::runtime_error("embedding the column failed");
        v.data = r.data; v.selection = r.selection; v.data_length = r.data_length;
        v.length = r.length; v.validity = r.validity; v.type = r.type; v.flags = r.flags;
    }
    ~EmbeddedColumn() { free_res(r); }
};
static void run_cosine_index(const char* name, bool distance) {
    func_fn fn = reg(name);
    Pool p;
    DrakenVector* text = p.s(with_nulls(strs({"earth planet", "x", "zebra quartz"}), {1, 0, 1}));
    EmbeddedColumn col(text);
    cosine_text_ctx* c = cosine_ctx("Earth Planet");
    DrakenVector* q = p.s(make_string_constant("Earth Planet", 3, DRAKEN_VARCHAR));
    check_cosine(call(fn, c, {&col.v, q}), distance);
    DrakenVector* percol = p.s(strs({"a", "b", "c"}));
    expect_error(call(fn, c, {&col.v, percol}));    // operand 1 must be the plan-time constant
    expect_error(call(fn, c, {text, q}));           // operand 0 must be the embedding index
    expect_error(call(fn, nullptr, {&col.v, q}));
    kernel_free_context(c);
}
void test_draken_cosine_similarity_index() { run_cosine_index("draken_cosine_similarity_index", false); }
void test_draken_cosine_distance_index()   { run_cosine_index("draken_cosine_distance_index", true); }
// MATCH (col) AGAINST (str) is COSINE_SIMILARITY(col, str) >= threshold; an undefined
// (NaN) similarity is not a match.
void test_draken__match_against_index() {
    func_fn fn = reg("draken__match_against_index");
    Pool p;
    DrakenVector* text = p.s(with_nulls(strs({"earth planet", "x", "zebra quartz", ""}), {1, 0, 1, 1}));
    EmbeddedColumn col(text);
    const char* query = "Earth Planet";
    const char* err = nullptr;
    match_ctx* m = kernel_alloc_match_ctx(kDim, reinterpret_cast<void*>(reg("draken_embed")), 0.5,
                                          reinterpret_cast<const uint8_t*>(query),
                                          static_cast<uint32_t>(strlen(query)), 1, &err);
    CHECK(m != nullptr);
    DrakenVector* q = p.s(make_string_constant(query, 4, DRAKEN_VARCHAR));
    expect_bools(call(fn, m, {&col.v, q}), {1, -1, 0, 0});
    expect_error(call(fn, nullptr, {&col.v, q}));
    expect_error(call(fn, m, {text, q}));
    kernel_free_context(m);
}

// --- RLIKE / REGEXP_* / LIKE ANY -------------------------------------------------
// These five kernels take a PLAN-TIME compiled operand. The regex programs come from
// tyran's own compiler, linked into this test. The LIKE ANY compiler is Cython
// (vector_like_any_compile.pyx), so its blob is encoded here from the format that
// module documents.
static DrakenVector* program_vec(const std::string& blob, uint32_t n) {
    DrakenVector* v = make_string_constant(std::string(blob.size(), 'x').c_str(), n, DRAKEN_VARBINARY);
    auto* sa = static_cast<DrakenStringArena*>(v->data);
    CHECK(blob.size() > STR_INLINE_MAX);
    memcpy(sa->arena, blob.data(), blob.size());
    str_init_extern(&sa->slots[0], sa->arena, static_cast<uint32_t>(blob.size()), 0);
    return v;
}
static DrakenVector* regex(const char* pattern, uint32_t n, const char* replacement = nullptr) {
    std::string blob, error;
    const std::string_view text = replacement ? replacement : "";
    if (!tyran::compile(pattern, replacement ? &text : nullptr, blob, error)) throw std::runtime_error(error);
    return program_vec(blob, n);
}
static DrakenVector* match_regex(const char* pattern, uint32_t n, tyran::Tier tier) {
    std::string blob, error;
    if (!tyran::compile_for_match(pattern, blob, error)) throw std::runtime_error(error);
    tyran::Program program;
    CHECK(tyran::decode(reinterpret_cast<const uint8_t*>(blob.data()), blob.size(), program, error));
    CHECK(program.tier == tier);                      // the walk this pattern is here to cover
    return program_vec(blob, n);
}
void test_draken_rlike() {
    func_fn fn = reg("draken_rlike");
    Pool p;
    binary_op_ctx like = opctx(0), not_like = opctx(1);
    DrakenVector* s = p.s(with_nulls(strs({"hello", "x", "say hello to the world", ""}), {1, 0, 1, 1}));
    using tyran::Tier;
    expect_bools(call(fn, &like, {s, p.s(match_regex("hello.*world", 4, Tier::kLiteralProgram))}), {0, -1, 1, 0});
    expect_bools(call(fn, &like, {s, p.s(match_regex("^[a-h]el+o$", 4, Tier::kTable))}), {1, -1, 0, 0});
    expect_bools(call(fn, &like, {s, p.s(match_regex("\\bto\\b", 4, Tier::kTable))}), {0, -1, 1, 0});
    // The gap needs more states than a table may hold.
    expect_bools(call(fn, &like, {s, p.s(match_regex("o.{12}d", 4, Tier::kGeneral))}), {0, -1, 1, 0});
    expect_bools(call(fn, &not_like, {s, p.s(match_regex("^[a-h]el+o$", 4, Tier::kTable))}), {0, -1, 1, 1});
    DrakenVector* d = p.s(str_dict("cat", "a dog longer than twelve", DRAKEN_VARCHAR));
    expect_bools(call(fn, &like, {d, p.s(match_regex("d[aeiou]g", 5, Tier::kTable))}), {0, 1, 0, 1, 1});
    DrakenVector* none = p.s(with_nulls(make_string_constant("", 4, DRAKEN_VARBINARY), {0, 0, 0, 0}));
    expect_bools(call(fn, &like, {s, none}), {-1, -1, -1, -1});     // a NULL pattern
}
void test_draken__tyran_replace() {
    func_fn fn = reg("draken__tyran_replace");
    Pool p;
    DrakenVector* s = p.s(with_nulls(strs({"banana", "x", "no match in this long value", ""}), {1, 0, 1, 1}));
    expect_strs(call(fn, nullptr, {s, p.s(regex("an", 4, "<>"))}), DRAKEN_VARCHAR,
                {"b<><>a", nullptr, "no match in this long value", ""});
    expect_strs(call(fn, nullptr, {s, p.s(regex("(a)(n)", 4, "\\2\\1-a longer template"))}), DRAKEN_VARCHAR,
                {"bna-a longer templatena-a longer templatea", nullptr, "no match in this long value", ""});
    expect_strs(call(fn, nullptr, {s, p.s(regex("[aeiou]+", 4, ""))}), DRAKEN_VARCHAR,
                {"bnn", nullptr, "n mtch n ths lng vl", ""});
    // nothing long changed: the result borrows the input's arena; else it owns one
    DrakenVector* unmatched = p.s(regex("zz", 4, ""));
    DrakenVector* shorten = p.s(regex("^no match in this long.*", 4, "short"));
    DrakenVector* longer = p.s(regex("^banana$", 4, "\\0 is now a long value"));
    for (const auto& [program, borrows] : {std::pair{unmatched, true}, {shorten, false}, {longer, false}}) {
        VecResult r = call(fn, nullptr, {s, program});
        assert((r.arena_lender == 0) == borrows);
        assert((r.arena != nullptr) == (program == longer));
        free_res(r);
    }
    expect_strs(call(fn, nullptr, {s, shorten}), DRAKEN_VARCHAR, {"banana", nullptr, "short", ""});
    expect_strs(call(fn, nullptr, {s, longer}), DRAKEN_VARCHAR,
                {"banana is now a long value", nullptr, "no match in this long value", ""});
    // the whole value matches and the answer is one group: a slice of the input
    DrakenVector* url = p.s(str_dict("https://www.opteryx-engine.app/docs", "not a url at all", DRAKEN_VARCHAR));
    expect_strs(call(fn, nullptr, {url, p.s(regex("^https?://(?:www\\.)?([^/]+)/.*$", 5, "\\1"))}), DRAKEN_VARCHAR,
                {"opteryx-engine.app", "not a url at all", "opteryx-engine.app", "not a url at all", "not a url at all"}, 2);
    expect_error(call(fn, nullptr, {s, p.s(regex("an", 4))}));   // compiled without a template
    // the input's type is kept. An NVARCHAR answer may not hold part of a character, unless
    // no valid row reads it; VARBINARY may.
    DrakenVector* first = p.s(regex("^.", 2, ""));                      // runs the replacement
    DrakenVector* slice = p.s(regex("^([^\\xA9]+)\\xA9.*$", 2, "\\1"));  // borrows a group
    DrakenVector* whole = p.s(strs({"ab", "c"}, DRAKEN_NVARCHAR));
    expect_strs(call(fn, nullptr, {whole, first}), DRAKEN_NVARCHAR, {"b", ""});
    expect_strs(call(fn, nullptr, {whole, slice}), DRAKEN_NVARCHAR, {"ab", "c"});
    DrakenVector* split = p.s(strs({"ab", "\xC3\xA9"}, DRAKEN_NVARCHAR));
    DrakenVector* unread = p.s(with_nulls(strs({"ab", "\xC3\xA9"}, DRAKEN_NVARCHAR), {1, 0}));
    DrakenVector* bytes = p.s(strs({"ab", "\xC3\xA9"}, DRAKEN_VARBINARY));
    expect_error(call(fn, nullptr, {split, first}));
    expect_error(call(fn, nullptr, {split, slice}));
    expect_strs(call(fn, nullptr, {unread, first}), DRAKEN_NVARCHAR, {"b", nullptr});
    expect_strs(call(fn, nullptr, {unread, slice}), DRAKEN_NVARCHAR, {"ab", nullptr});
    expect_strs(call(fn, nullptr, {bytes, first}), DRAKEN_VARBINARY, {"b", "\xA9"});
    expect_strs(call(fn, nullptr, {bytes, slice}), DRAKEN_VARBINARY, {"ab", "\xC3"});
}
void test_draken__tyran_extract() {
    func_fn fn = reg("draken__tyran_extract");
    Pool p;
    DrakenVector* s = p.s(with_nulls(strs({"id=42", "x", "none", "key=a value longer than twelve"}), {1, 0, 1, 1}));
    DrakenVector* pattern = p.s(regex("([a-z]+)=(.*)", 4));
    DrakenVector* g0 = p.f(konst<int64_t>(0, 4, DRAKEN_INT64));
    DrakenVector* g2 = p.f(konst<int64_t>(2, 4, DRAKEN_INT64));
    DrakenVector* g3 = p.f(konst<int64_t>(3, 4, DRAKEN_INT64));
    expect_strs(call(fn, nullptr, {s, pattern, g0}), DRAKEN_VARCHAR,
                {"id=42", nullptr, nullptr, "key=a value longer than twelve"});
    expect_strs(call(fn, nullptr, {s, pattern, g2}), DRAKEN_VARCHAR,
                {"42", nullptr, nullptr, "a value longer than twelve"});
    expect_error(call(fn, nullptr, {s, pattern, g3}));           // the pattern has two groups
    // a group the match did not use is NULL
    DrakenVector* d = p.s(str_dict("ab", "a", DRAKEN_VARCHAR));
    DrakenVector* g1 = p.f(konst<int64_t>(1, 5, DRAKEN_INT64));
    expect_strs(call(fn, nullptr, {d, p.s(regex("a(b)?", 5)), g1}), DRAKEN_VARCHAR,
                {"b", nullptr, "b", nullptr, nullptr}, 2);
    // the input's type is kept; an NVARCHAR answer may not hold part of a character
    DrakenVector* u = p.s(strs({"\xC3\xA9-x"}, DRAKEN_NVARCHAR));
    DrakenVector* zero = p.f(konst<int64_t>(0, 1, DRAKEN_INT64));
    expect_strs(call(fn, nullptr, {u, p.s(regex("[^-]+", 1)), zero}), DRAKEN_NVARCHAR, {"\xC3\xA9"});
    expect_error(call(fn, nullptr, {u, p.s(regex("^.", 1)), zero}));
}
void test_draken__tyran_count() {
    func_fn fn = reg("draken__tyran_count");
    Pool p;
    DrakenVector* s = p.s(with_nulls(strs({"banana", "x", "a value with an a", ""}), {1, 0, 1, 1}));
    expect_vals<int64_t>(call(fn, nullptr, {s, p.s(regex("a", 4))}), DRAKEN_INT64, {3, NUL, 4, 0});
    expect_vals<int64_t>(call(fn, nullptr, {s, p.s(regex("ana", 4))}), DRAKEN_INT64, {1, NUL, 0, 0});  // no overlaps
    DrakenVector* d = p.s(str_dict("a1b22", "none", DRAKEN_VARCHAR));
    expect_vals<int64_t>(call(fn, nullptr, {d, p.s(regex("[0-9]+", 5))}), DRAKEN_INT64, {2, 0, 2, 0, 0}, 2);
}

// The compile_like_any blob; `contains` is one needle, whose automaton state is the
// number of its bytes matched so far.
struct LikeSet {
    uint8_t flags = 0;                                // 1 = ILIKE, 2 = NOT ... ALL, 4 = ALL
    bool has_null = false;
    std::vector<std::string> exact, prefix, suffix, glob;
    std::string contains;
};
static void* like_any_ctx_of(const LikeSet& set) {
    std::string b;
    auto u32 = [&b](uint32_t v) { for (int i = 0; i < 4; ++i) b.push_back(static_cast<char>(v >> (8 * i))); };
    b.push_back(1); b.push_back(static_cast<char>(set.flags)); b.push_back(0); b.push_back(set.has_null);
    for (const auto* bucket : {&set.exact, &set.prefix, &set.suffix, &set.glob}) {
        u32(static_cast<uint32_t>(bucket->size()));
        for (const std::string& x : *bucket) { u32(static_cast<uint32_t>(x.size())); b += x; }
    }
    const std::string& needle = set.contains;
    const uint32_t states = needle.empty() ? 0u : static_cast<uint32_t>(needle.size()) + 1u;
    u32(states);
    if (states) {
        std::string accept((states + 7u) / 8u, '\0');
        accept[(states - 1u) >> 3] |= static_cast<char>(1u << ((states - 1u) & 7u));
        b += accept;
        for (uint32_t st = 0; st < states; ++st)
            for (int c = 0; c < 256; ++c) {
                const std::string seen = needle.substr(0, st) + static_cast<char>(c);
                uint32_t next = std::min<uint32_t>(states - 1u, st + 1u);
                while (next && seen.compare(seen.size() - next, next, needle, 0, next) != 0) --next;
                u32(next);
            }
    }
    void* c = kernel_alloc_like_any_ctx(reinterpret_cast<const uint8_t*>(b.data()), static_cast<uint32_t>(b.size()));
    CHECK(c != nullptr);
    return c;
}
void test_draken_like_any() {
    func_fn fn = reg("draken_like_any");
    Pool p;
    DrakenVector* s = p.s(with_nulls(strs({"apple", "x", "a long banana sundae", "Cherry", "nab"}), {1, 0, 1, 1, 1}));
    auto run = [&](const LikeSet& set, std::initializer_list<int> want) {
        void* c = like_any_ctx_of(set);
        expect_bools(call(fn, c, {s}), want);
        kernel_free_context(c);
    };
    LikeSet set; set.exact = {"apple"};
    run(set, {1, -1, 0, 0, 0});
    set = {}; set.prefix = {"Che"}; set.suffix = {"ab"};
    run(set, {0, -1, 0, 1, 1});
    set = {}; set.contains = "nana";
    run(set, {0, -1, 1, 0, 0});
    set = {}; set.glob = {"a%e"};
    run(set, {1, -1, 1, 0, 0});
    set.flags = 2;                                    // NOT LIKE ALL
    run(set, {0, -1, 0, 1, 1});
    set.flags = 4; set.glob = {"a%e", "%pp%"};        // LIKE ALL
    run(set, {1, -1, 0, 0, 0});
    set = {}; set.flags = 1; set.prefix = {"cherry"}; // ILIKE
    run(set, {0, -1, 0, 1, 0});
    set = {}; set.exact = {"apple"}; set.has_null = true;
    run(set, {1, -1, -1, -1, -1});                    // a miss beside a NULL pattern is UNKNOWN
    set.flags = 4;
    run(set, {-1, -1, 0, 0, 0});                      // under ALL it is the hit that is UNKNOWN

    // ARRAY subject: any element matches; a NULL element never does
    DrakenVector* child = p.s(with_nulls(strs({"pear", "apple", "apple"}), {1, 1, 0}));
    DrakenVector* rows = p.f(with_nulls(make_array_parent({0, 2, 2, 3, 3}, kIdent, 4), {1, 1, 1, 0}));
    set = {}; set.exact = {"apple"};
    void* c = like_any_ctx_of(set);
    expect_bools(call(fn, c, {rows, child}), {1, 0, 0, -1});
    expect_error(call(fn, c, {rows}));
    kernel_free_context(c);
}

void test_rlike_refuses_what_it_cannot_decode() {
    func_fn fn = reg("draken_rlike");
    Pool p;
    binary_op_ctx c = opctx(0);
    DrakenVector* s = p.s(strs({"hello", "world"}));
    DrakenVector* junk = p.s(make_string_constant("junk", 2, DRAKEN_VARBINARY));
    expect_error(call(fn, &c, {s, junk}));          // not a compiled tyran program
    DrakenVector* percol = p.s(strs({"a", "b"}, DRAKEN_VARBINARY));
    expect_error(call(fn, &c, {s, percol}));        // the pattern must be one compiled value
    expect_error(call(fn, nullptr, {s, junk}));
    expect_error(call(fn, &c, {s}));
    DrakenVector* i = p.f(dense<int64_t>({1, 2}, DRAKEN_INT64));
    expect_error(call(fn, &c, {i, junk}));
}
void test_tyran_kernels_refuse_invalid_program() {
    Pool p;
    DrakenVector* s = p.s(strs({"hello", "world"}));
    DrakenVector* junk = p.s(make_string_constant("junk", 2, DRAKEN_VARBINARY));
    DrakenVector* g = p.f(konst<int64_t>(0, 2, DRAKEN_INT64));
    expect_error(call(reg("draken__tyran_replace"), nullptr, {s, junk}));
    expect_error(call(reg("draken__tyran_count"), nullptr, {s, junk}));
    expect_error(call(reg("draken__tyran_extract"), nullptr, {s, junk, g}));
    expect_error(call(reg("draken__tyran_replace"), nullptr, {s}));
    expect_error(call(reg("draken__tyran_count"), nullptr, {s}));
    expect_error(call(reg("draken__tyran_extract"), nullptr, {s, junk}));
    // a NULL program is a NULL pattern: every row answers NULL
    DrakenVector* none = p.s(with_nulls(strs({"", ""}, DRAKEN_VARBINARY), {0, 0}));
    expect_vals<int64_t>(call(reg("draken__tyran_count"), nullptr, {s, none}), DRAKEN_INT64,
                         {std::nullopt, std::nullopt});
}
void test_like_any_refuses_malformed_blob() {
    func_fn fn = reg("draken_like_any");
    Pool p;
    DrakenVector* s = p.s(strs({"hello", "world"}));
    const uint8_t junk[3] = {0xFF, 0xFF, 0xFF};
    void* c = kernel_alloc_like_any_ctx(junk, sizeof(junk));
    CHECK(c != nullptr);
    expect_error(call(fn, c, {s}));
    expect_error(call(fn, nullptr, {s}));
    kernel_free_context(c);
}

void test_error_handling() { draken_error_message_clear(); assert(!draken_has_error()); VecResult s = draken_error_sentinel("Test"); assert(is_error(s) && draken_has_error()); draken_error_message_clear(); }

int main() {
    std::cout << "=" << std::string(70, '=') << "\nC ABI Parity Tests — kernels + P9.1a binop dispatch\n" << std::string(70, '=') << "\n\n";

    const struct { const char* name; void (*fn)(); } tests[] = {
        {"draken_bitwise_or", test_draken_bitwise_or}, {"draken_bitwise_and", test_draken_bitwise_and}, {"draken_bitwise_xor", test_draken_bitwise_xor},
        {"draken_bitwise_shift_left", test_draken_bitwise_shift_left}, {"draken_bitwise_shift_right", test_draken_bitwise_shift_right},
        {"draken_cast_int64_to_float64", test_draken_cast_int64_to_float64}, {"draken_cast_float64_to_int64", test_draken_cast_float64_to_int64},
        {"draken_cast_int64_to_bool", test_draken_cast_int64_to_bool}, {"draken_cast_bool_to_int64", test_draken_cast_bool_to_int64},
        {"draken_cast_float64_to_bool", test_draken_cast_float64_to_bool}, {"draken_cast_bool_to_float64", test_draken_cast_bool_to_float64},
        {"draken_cast_identity", test_draken_cast_identity}, {"draken_cast_to_float64", test_draken_cast_to_float64}, {"draken_cast_to_int64", test_draken_cast_to_int64},
        {"draken_cast_to_bool", test_draken_cast_to_bool},
        {"draken_cast_int64_to_string", test_draken_cast_int64_to_string}, {"draken_cast_int64_to_timestamp", test_draken_cast_int64_to_timestamp},
        {"draken_cast_bool_to_string", test_draken_cast_bool_to_string}, {"draken_cast_float64_to_string", test_draken_cast_float64_to_string},
        {"draken_cast_string_to_int64", test_draken_cast_string_to_int64},
        {"draken_cast_string_to_bool", test_draken_cast_string_to_bool}, {"draken_cast_date32_to_int64", test_draken_cast_date32_to_int64},
        {"draken_cast_date32_to_timestamp", test_draken_cast_date32_to_timestamp}, {"draken_cast_timestamp_to_int64", test_draken_cast_timestamp_to_int64},
        {"draken_cast_timestamp_to_string", test_draken_cast_timestamp_to_string}, {"draken_cast_timestamp_to_date32", test_draken_cast_timestamp_to_date32},
        {"draken_cast_to_varchar", test_draken_cast_to_varchar},
        {"draken_cast_to_array", test_draken_cast_to_array},
        
        {"draken_string_concat", test_draken_string_concat}, {"draken_temporal_interval_op", test_draken_temporal_interval_op},
        {"draken_date_minus_date", test_draken_date_minus_date}, {"draken_interval_interval_op", test_draken_interval_interval_op},
        {"draken_map_access_string", test_draken_map_access_string}, {"draken_array_map_access", test_draken_array_map_access},
        {"draken_json_extract", test_draken_json_extract},
        {"error_handling", test_error_handling},
        {"registry_honesty", test_registry_honesty},
        {"draken_binop_int_arith", test_draken_binop_int_arith},
        {"draken_binop_float", test_draken_binop_float},
        {"draken_binop_decimal", test_draken_binop_decimal},
        {"draken_binop_bitwise", test_draken_binop_bitwise},
        {"draken_cast_uint_to_int64", test_draken_cast_uint_to_int64},
        {"draken_cast_float_to_float32", test_draken_cast_float_to_float32},
        {"draken_cast_bool_to_decimal", test_draken_cast_bool_to_decimal},
        {"draken_cast_decimal_to_decimal", test_draken_cast_decimal_to_decimal},
        {"draken_cast_timestamp_rescale", test_draken_cast_timestamp_rescale},
        {"draken_cast_bool_to_blob", test_draken_cast_bool_to_blob},
        {"draken_cast_string_to_decimal", test_draken_cast_string_to_decimal},
        {"draken_cast_string_to_date32", test_draken_cast_string_to_date32},
        {"draken_cast_string_to_time64", test_draken_cast_string_to_time64},
        {"draken_cast_string_to_timestamp", test_draken_cast_string_to_timestamp},
        {"draken_cast_string_to_varchar", test_draken_cast_string_to_varchar},
        {"draken_cast_string_to_blob", test_draken_cast_string_to_blob},
        {"draken_cast_string_to_nvarchar", test_draken_cast_string_to_nvarchar},
        {"draken_cast_string_to_variant", test_draken_cast_string_to_variant},
        {"draken_cast_array_to_varchar", test_draken_cast_array_to_varchar},
        {"draken_cast_integer_to_float64", test_draken_cast_integer_to_float64},
        {"draken_cast_integer_to_int64", test_draken_cast_integer_to_int64},
        {"draken_cast_integer_to_uint8", test_draken_cast_integer_to_uint8},
        {"draken_cast_integer_to_uint16", test_draken_cast_integer_to_uint16},
        {"draken_cast_integer_to_uint32", test_draken_cast_integer_to_uint32},
        {"draken_cast_integer_to_uint64", test_draken_cast_integer_to_uint64},
        {"draken_cast_integer_to_int8", test_draken_cast_integer_to_int8},
        {"draken_cast_integer_to_int16", test_draken_cast_integer_to_int16},
        {"draken_cast_integer_to_int32", test_draken_cast_integer_to_int32},
        {"draken_cast_integer_to_date32", test_draken_cast_integer_to_date32},
        {"draken_cast_integer_to_float32", test_draken_cast_integer_to_float32},
        {"draken_cast_integer_to_decimal", test_draken_cast_integer_to_decimal},
        {"draken_cast_int64_to_decimal", test_draken_cast_int64_to_decimal},
        {"draken_cast_uint_to_decimal", test_draken_cast_uint_to_decimal},
        {"draken_cast_uint_to_uint8", test_draken_cast_uint_to_uint8},
        {"draken_cast_uint_to_uint16", test_draken_cast_uint_to_uint16},
        {"draken_cast_uint_to_uint32", test_draken_cast_uint_to_uint32},
        {"draken_cast_uint_to_uint64", test_draken_cast_uint_to_uint64},
        {"draken_cast_uint_to_float64", test_draken_cast_uint_to_float64},
        {"draken_cast_uint_to_int8", test_draken_cast_uint_to_int8},
        {"draken_cast_uint_to_int16", test_draken_cast_uint_to_int16},
        {"draken_cast_uint_to_int32", test_draken_cast_uint_to_int32},
        {"draken_cast_uint_to_date32", test_draken_cast_uint_to_date32},
        {"draken_cast_uint_to_float32", test_draken_cast_uint_to_float32},
        {"draken_cast_float_to_uint8", test_draken_cast_float_to_uint8},
        {"draken_cast_float_to_uint16", test_draken_cast_float_to_uint16},
        {"draken_cast_float_to_uint32", test_draken_cast_float_to_uint32},
        {"draken_cast_float_to_uint64", test_draken_cast_float_to_uint64},
        {"draken_cast_float_to_int8", test_draken_cast_float_to_int8},
        {"draken_cast_float_to_int16", test_draken_cast_float_to_int16},
        {"draken_cast_float_to_int32", test_draken_cast_float_to_int32},
        {"draken_cast_float_to_float64", test_draken_cast_float_to_float64},
        {"draken_cast_float_to_decimal", test_draken_cast_float_to_decimal},
        {"draken_cast_bool_to_uint8", test_draken_cast_bool_to_uint8},
        {"draken_cast_bool_to_uint16", test_draken_cast_bool_to_uint16},
        {"draken_cast_bool_to_uint32", test_draken_cast_bool_to_uint32},
        {"draken_cast_bool_to_uint64", test_draken_cast_bool_to_uint64},
        {"draken_cast_bool_to_int8", test_draken_cast_bool_to_int8},
        {"draken_cast_bool_to_int16", test_draken_cast_bool_to_int16},
        {"draken_cast_bool_to_int32", test_draken_cast_bool_to_int32},
        {"draken_cast_bool_to_float32", test_draken_cast_bool_to_float32},
        {"draken_cast_decimal128_to_decimal", test_draken_cast_decimal128_to_decimal},
        {"draken_cast_decimal_to_int64", test_draken_cast_decimal_to_int64},
        {"draken_cast_decimal128_to_int64", test_draken_cast_decimal128_to_int64},
        {"draken_cast_decimal_to_float64", test_draken_cast_decimal_to_float64},
        {"draken_cast_decimal128_to_float64", test_draken_cast_decimal128_to_float64},
        {"draken_cast_decimal_to_uint8", test_draken_cast_decimal_to_uint8},
        {"draken_cast_decimal_to_uint16", test_draken_cast_decimal_to_uint16},
        {"draken_cast_decimal_to_uint32", test_draken_cast_decimal_to_uint32},
        {"draken_cast_decimal_to_uint64", test_draken_cast_decimal_to_uint64},
        {"draken_cast_decimal128_to_uint8", test_draken_cast_decimal128_to_uint8},
        {"draken_cast_decimal128_to_uint16", test_draken_cast_decimal128_to_uint16},
        {"draken_cast_decimal128_to_uint32", test_draken_cast_decimal128_to_uint32},
        {"draken_cast_decimal128_to_uint64", test_draken_cast_decimal128_to_uint64},
        {"draken_cast_decimal_to_int8", test_draken_cast_decimal_to_int8},
        {"draken_cast_decimal_to_int16", test_draken_cast_decimal_to_int16},
        {"draken_cast_decimal_to_int32", test_draken_cast_decimal_to_int32},
        {"draken_cast_decimal128_to_int8", test_draken_cast_decimal128_to_int8},
        {"draken_cast_decimal128_to_int16", test_draken_cast_decimal128_to_int16},
        {"draken_cast_decimal128_to_int32", test_draken_cast_decimal128_to_int32},
        {"draken_cast_decimal_to_float32", test_draken_cast_decimal_to_float32},
        {"draken_cast_decimal128_to_float32", test_draken_cast_decimal128_to_float32},
        {"draken_cast_time64_to_int64", test_draken_cast_time64_to_int64},
        {"draken_cast_timestamp_to_time64", test_draken_cast_timestamp_to_time64},
        {"draken_cast_integer_to_string", test_draken_cast_integer_to_string},
        {"draken_cast_integer_to_blob", test_draken_cast_integer_to_blob},
        {"draken_cast_int64_to_blob", test_draken_cast_int64_to_blob},
        {"draken_cast_uint_to_string", test_draken_cast_uint_to_string},
        {"draken_cast_uint_to_blob", test_draken_cast_uint_to_blob},
        {"draken_cast_float64_to_blob", test_draken_cast_float64_to_blob},
        {"draken_cast_decimal_to_string", test_draken_cast_decimal_to_string},
        {"draken_cast_decimal128_to_string", test_draken_cast_decimal128_to_string},
        {"draken_cast_decimal_to_blob", test_draken_cast_decimal_to_blob},
        {"draken_cast_decimal128_to_blob", test_draken_cast_decimal128_to_blob},
        {"draken_cast_ipv4_to_string", test_draken_cast_ipv4_to_string},
        {"draken_cast_ipv4_to_blob", test_draken_cast_ipv4_to_blob},
        {"draken_cast_date_to_string", test_draken_cast_date_to_string},
        {"draken_cast_date_to_blob", test_draken_cast_date_to_blob},
        {"draken_cast_time_to_string", test_draken_cast_time_to_string},
        {"draken_cast_timestamp_to_blob", test_draken_cast_timestamp_to_blob},
        {"draken_cast_interval_to_string", test_draken_cast_interval_to_string},
        {"draken_cast_interval_to_blob", test_draken_cast_interval_to_blob},
        {"draken_cast_uuid_to_string", test_draken_cast_uuid_to_string},
        {"draken_cast_uuid_to_blob", test_draken_cast_uuid_to_blob},
        {"draken_cast_string_to_float64", test_draken_cast_string_to_float64},
        {"draken_cast_string_to_float32", test_draken_cast_string_to_float32},
        {"draken_cast_string_to_uint8", test_draken_cast_string_to_uint8},
        {"draken_cast_string_to_uint16", test_draken_cast_string_to_uint16},
        {"draken_cast_string_to_uint32", test_draken_cast_string_to_uint32},
        {"draken_cast_string_to_uint64", test_draken_cast_string_to_uint64},
        {"draken_cast_string_to_int8", test_draken_cast_string_to_int8},
        {"draken_cast_string_to_int16", test_draken_cast_string_to_int16},
        {"draken_cast_string_to_int32", test_draken_cast_string_to_int32},
        {"draken_cast_string_to_ipv4", test_draken_cast_string_to_ipv4},
        {"draken_cast_string_to_uuid", test_draken_cast_string_to_uuid},
        {"draken_cast_blob_to_uuid", test_draken_cast_blob_to_uuid},
        {"draken_is_empty", test_draken_is_empty},
        {"draken_is_not_empty", test_draken_is_not_empty},
        {"draken_is_json_value", test_draken_is_json_value},
        {"draken_is_not_json_value", test_draken_is_not_json_value},
        {"draken_is_json_scalar", test_draken_is_json_scalar},
        {"draken_is_not_json_scalar", test_draken_is_not_json_scalar},
        {"draken_is_json_array", test_draken_is_json_array},
        {"draken_is_not_json_array", test_draken_is_not_json_array},
        {"draken_is_json_object", test_draken_is_json_object},
        {"draken_is_not_json_object", test_draken_is_not_json_object},
        {"draken_length", test_draken_length},
        {"draken_length_string", test_draken_length_string},
        {"draken_upper", test_draken_upper},
        {"draken_lower", test_draken_lower},
        {"draken_abs", test_draken_abs},
        {"draken_sign", test_draken_sign},
        {"draken_sqrt", test_draken_sqrt},
        {"draken_round", test_draken_round},
        {"draken_floor", test_draken_floor},
        {"draken_ceiling", test_draken_ceiling},
        {"draken_round_1", test_draken_round_1},
        {"draken_round_2", test_draken_round_2},
        {"draken_bitwise_not", test_draken_bitwise_not},
        {"draken_date_part", test_draken_date_part},
        {"draken_date_trunc", test_draken_date_trunc},
        {"draken_if_then_else", test_draken_if_then_else},
        {"draken_like", test_draken_like},
        {"draken_starts_with", test_draken_starts_with},
        {"draken_ends_with", test_draken_ends_with},
        {"draken_contains", test_draken_contains},
        {"draken_in_list", test_draken_in_list},
        {"draken_numeric_cmp", test_draken_numeric_cmp},
        {"draken_temporal_cmp", test_draken_temporal_cmp},
        {"draken_substring", test_draken_substring},
        {"draken_substring_2", test_draken_substring_2},
        {"draken_substring_3", test_draken_substring_3},
        {"draken_substring_dynamic", test_draken_substring_dynamic},
        {"draken_left_dynamic", test_draken_left_dynamic},
        {"draken_right_dynamic", test_draken_right_dynamic},
        {"draken_coalesce", test_draken_coalesce},
        {"draken_ifnull", test_draken_ifnull},
        {"draken_ifnotnull", test_draken_ifnotnull},
        {"draken_iif", test_draken_iif},
        {"draken_octet_length", test_draken_octet_length},
        {"draken_position", test_draken_position},
        {"draken_levenshtein", test_draken_levenshtein},
        {"draken_to_ascii", test_draken_to_ascii},
        {"draken_to_char", test_draken_to_char},
        {"draken_random_string", test_draken_random_string},
        {"draken_hex_encode", test_draken_hex_encode},
        {"draken_hex_decode", test_draken_hex_decode},
        {"draken_base64_encode", test_draken_base64_encode},
        {"draken_base64_decode", test_draken_base64_decode},
        {"draken_base85_encode", test_draken_base85_encode},
        {"draken_base85_decode", test_draken_base85_decode},
        {"draken_trim", test_draken_trim},
        {"draken_ltrim", test_draken_ltrim},
        {"draken_rtrim", test_draken_rtrim},
        {"draken_humanize", test_draken_humanize},
        {"draken_ip_trunc", test_draken_ip_trunc},
        {"draken_ipv4_in_cidr", test_draken_ipv4_in_cidr},
        {"draken_soundex", test_draken_soundex},
        {"draken_reverse", test_draken_reverse},
        {"draken_initcap", test_draken_initcap},
        {"draken_replace", test_draken_replace},
        {"draken_lpad", test_draken_lpad},
        {"draken_rpad", test_draken_rpad},
        {"draken_binop", test_draken_binop},
        {"draken_md5", test_draken_md5},
        {"draken_sha1", test_draken_sha1},
        {"draken_sha224", test_draken_sha224},
        {"draken_sha256", test_draken_sha256},
        {"draken_sha384", test_draken_sha384},
        {"draken_sha512", test_draken_sha512},
        {"draken_hash", test_draken_hash},
        {"draken_power", test_draken_power},
        {"draken_log", test_draken_log},
        {"draken_trunc", test_draken_trunc},
        {"draken_trunc_numeric", test_draken_trunc_numeric},
        {"draken_random", test_draken_random},
        {"draken_random_0", test_draken_random_0},
        {"draken_random_default", test_draken_random_default},
        {"draken_normal", test_draken_normal},
        {"draken_normal_0", test_draken_normal_0},
        {"draken_normal_default", test_draken_normal_default},
        {"draken_from_unixtime", test_draken_from_unixtime},
        {"draken_unixtime", test_draken_unixtime},
        {"draken_datediff", test_draken_datediff},
        {"draken_timediff", test_draken_timediff},
        {"draken_time_bucket", test_draken_time_bucket},
        {"draken_date_format", test_draken_date_format},
        {"draken_length_array", test_draken_length_array},
        {"draken_sort", test_draken_sort},
        {"draken__bm25_term", test_draken__bm25_term},
        {"draken_array_contains_any", test_draken_array_contains_any},
        {"draken_array_contains_all", test_draken_array_contains_all},
        {"draken_array_compare", test_draken_array_compare},
        {"draken_greatest", test_draken_greatest},
        {"draken_least", test_draken_least},
        {"draken_split", test_draken_split},
        {"draken_split_2", test_draken_split_2},
        {"draken_split_3", test_draken_split_3},
        {"draken_jsonb_object_keys", test_draken_jsonb_object_keys},
        {"draken_json_path_exists", test_draken_json_path_exists},
        {"draken_generate_series", test_draken_generate_series},
        {"draken_generate_series_1", test_draken_generate_series_1},
        {"draken_generate_series_2", test_draken_generate_series_2},
        {"draken_generate_series_3", test_draken_generate_series_3},
        {"draken_generate_series_timestamp", test_draken_generate_series_timestamp},
        {"draken_embed", test_draken_embed},
        {"draken_embed_query", test_draken_embed_query},
        {"draken_cosine_similarity_text", test_draken_cosine_similarity_text},
        {"draken_cosine_distance_text", test_draken_cosine_distance_text},
        {"draken_cosine_similarity_index", test_draken_cosine_similarity_index},
        {"draken_cosine_distance_index", test_draken_cosine_distance_index},
        {"draken__match_against_index", test_draken__match_against_index},
        {"draken_rlike", test_draken_rlike},
        {"draken__tyran_replace", test_draken__tyran_replace},
        {"draken__tyran_extract", test_draken__tyran_extract},
        {"draken__tyran_count", test_draken__tyran_count},
        {"draken_like_any", test_draken_like_any},
    };

    // Shape-parity tests (WP-03) — exercise existing kernels with dict/constant
    // inputs; they do NOT add to the registered-kernel count.
    const struct { const char* name; void (*fn)(); } shape_tests[] = {
        {"cast_float_to_int_skips_dead_slots", test_cast_float_to_int_skips_dead_slots},
        {"ip_trunc_prefix_null_bit_is_logical", test_ip_trunc_prefix_null_bit_is_logical},
        {"cast_float_to_uint64_rejects_two_pow_64", test_cast_float_to_uint64_rejects_two_pow_64},
        // REPLACE / SOUNDEX value + shape parity (func_fn_t string kernels).
        {"soundex_values", test_soundex_values},
        {"soundex_empty_nonalpha_null", test_soundex_empty_and_nonalpha_null},
        {"soundex_dict_shape_preserved", test_soundex_dict_shape_preserved},
        {"soundex_constant_shape_preserved", test_soundex_constant_shape_preserved},
        {"replace_multi_occurrence", test_replace_multi_occurrence},
        {"replace_overlap_avoidance", test_replace_overlap_avoidance},
        {"replace_no_match", test_replace_no_match},
        {"replace_empty_search", test_replace_empty_search},
        {"replace_shrink", test_replace_shrink},
        {"replace_growth_over_inline", test_replace_growth_over_inline},
        {"replace_dict_shape_preserved", test_replace_dict_shape_preserved},
        {"replace_nonscalar_search_fails_loud", test_replace_nonscalar_search_fails_loud},
        {"reverse_ascii_bytes", test_reverse_ascii_bytes},
        {"reverse_long_over_inline", test_reverse_long_over_inline},
        {"reverse_nvarchar_codepoints", test_reverse_nvarchar_codepoints},
        {"reverse_varbinary", test_reverse_varbinary},
        {"reverse_dict_shape_preserved", test_reverse_dict_shape_preserved},
        {"reverse_constant_shape_preserved", test_reverse_constant_shape_preserved},
        {"initcap_word_boundaries", test_initcap_word_boundaries},
        {"initcap_long_over_inline", test_initcap_long_over_inline},
        {"initcap_dict_shape_preserved", test_initcap_dict_shape_preserved},
        {"initcap_nvarchar_fails_loud", test_initcap_nvarchar_fails_loud},
        {"lpad_basic", test_lpad_basic},
        {"rpad_basic", test_rpad_basic},
        {"lpad_exact_noop", test_lpad_exact_noop},
        {"lpad_truncate", test_lpad_truncate},
        {"rpad_truncate", test_rpad_truncate},
        {"lpad_zero_width", test_lpad_zero_width},
        {"lpad_negative_width", test_lpad_negative_width},
        {"lpad_multichar_tile", test_lpad_multichar_tile},
        {"rpad_multichar_tile", test_rpad_multichar_tile},
        {"lpad_partial_tile", test_lpad_partial_tile},
        {"lpad_empty_fill_pad", test_lpad_empty_fill_pad},
        {"lpad_empty_fill_trunc", test_lpad_empty_fill_trunc},
        {"lpad_long_over_inline", test_lpad_long_over_inline},
        {"lpad_nvarchar_trunc_no_split", test_lpad_nvarchar_trunc_no_split},
        {"lpad_nvarchar_multibyte_tile", test_lpad_nvarchar_multibyte_tile},
        {"rpad_nvarchar_multibyte_tile", test_rpad_nvarchar_multibyte_tile},
        {"lpad_varchar_byte_width", test_lpad_varchar_byte_width},
        {"lpad_dict_shape_preserved", test_lpad_dict_shape_preserved},
        {"rpad_constant_shape_preserved", test_rpad_constant_shape_preserved},
        {"lpad_null_row_preserved", test_lpad_null_row_preserved},
        {"lpad_bad_arity_fails_loud", test_lpad_bad_arity_fails_loud},
        {"cast_uint_to_int64_dict_shape_preserved", test_cast_uint_to_int64_dict_shape_preserved},
        {"cast_float_to_float32_dict_shape_preserved", test_cast_float_to_float32_dict_shape_preserved},
        {"cast_bool_to_decimal_dict_shape_preserved", test_cast_bool_to_decimal_dict_shape_preserved},
        {"cast_decimal_to_decimal_dict_shape_preserved", test_cast_decimal_to_decimal_dict_shape_preserved},
        {"cast_timestamp_rescale_dict_shape_preserved", test_cast_timestamp_rescale_dict_shape_preserved},
        {"cast_date32_to_timestamp_range", test_cast_date32_to_timestamp_range},
        {"cast_bool_to_blob_dict_input", test_cast_bool_to_blob_dict_input},
        {"cast_string_to_decimal_dict_shape_preserved", test_cast_string_to_decimal_dict_shape_preserved},
        {"cast_string_to_date32_dict_shape_preserved", test_cast_string_to_date32_dict_shape_preserved},
        {"cast_string_to_time64_dict_shape_preserved", test_cast_string_to_time64_dict_shape_preserved},
        {"cast_string_to_timestamp_dict_shape_preserved", test_cast_string_to_timestamp_dict_shape_preserved},
        {"cast_string_to_varchar_dict_shape_preserved", test_cast_string_to_varchar_dict_shape_preserved},
        {"cast_string_to_blob_dict_shape_preserved", test_cast_string_to_blob_dict_shape_preserved},
        {"cast_string_to_nvarchar_dict_shape_preserved", test_cast_string_to_nvarchar_dict_shape_preserved},
        {"cast_string_to_variant_dict_shape_preserved", test_cast_string_to_variant_dict_shape_preserved},
        {"cast_array_to_varchar_dict_shape_preserved", test_cast_array_to_varchar_dict_shape_preserved},
        {"cast_string_to_float32_out_of_range", test_cast_string_to_float32_out_of_range},
        {"cast_uint_to_int64_null_row_not_judged", test_cast_uint_to_int64_null_row_not_judged},
        {"cast_float_to_float32_null_row_not_judged", test_cast_float_to_float32_null_row_not_judged},
        {"cast_float_to_int8_truncates_before_range_check", test_cast_float_to_int8_truncates_before_range_check},
        {"cast_integer_to_float64_dict_shape_preserved", test_cast_integer_to_float64_dict_shape_preserved},
        {"cast_integer_to_int64_dict_shape_preserved", test_cast_integer_to_int64_dict_shape_preserved},
        {"cast_integer_to_uint8_dict_shape_preserved", test_cast_integer_to_uint8_dict_shape_preserved},
        {"cast_integer_to_uint16_dict_shape_preserved", test_cast_integer_to_uint16_dict_shape_preserved},
        {"cast_integer_to_uint32_dict_shape_preserved", test_cast_integer_to_uint32_dict_shape_preserved},
        {"cast_integer_to_uint64_dict_shape_preserved", test_cast_integer_to_uint64_dict_shape_preserved},
        {"cast_integer_to_int8_dict_shape_preserved", test_cast_integer_to_int8_dict_shape_preserved},
        {"cast_integer_to_int16_dict_shape_preserved", test_cast_integer_to_int16_dict_shape_preserved},
        {"cast_integer_to_int32_dict_shape_preserved", test_cast_integer_to_int32_dict_shape_preserved},
        {"cast_integer_to_date32_dict_shape_preserved", test_cast_integer_to_date32_dict_shape_preserved},
        {"cast_integer_to_float32_dict_shape_preserved", test_cast_integer_to_float32_dict_shape_preserved},
        {"cast_integer_to_decimal_dict_shape_preserved", test_cast_integer_to_decimal_dict_shape_preserved},
        {"cast_int64_to_decimal_dict_shape_preserved", test_cast_int64_to_decimal_dict_shape_preserved},
        {"cast_uint_to_decimal_dict_shape_preserved", test_cast_uint_to_decimal_dict_shape_preserved},
        {"cast_uint_to_uint8_dict_shape_preserved", test_cast_uint_to_uint8_dict_shape_preserved},
        {"cast_uint_to_uint16_dict_shape_preserved", test_cast_uint_to_uint16_dict_shape_preserved},
        {"cast_uint_to_uint32_dict_shape_preserved", test_cast_uint_to_uint32_dict_shape_preserved},
        {"cast_uint_to_uint64_dict_shape_preserved", test_cast_uint_to_uint64_dict_shape_preserved},
        {"cast_uint_to_float64_dict_shape_preserved", test_cast_uint_to_float64_dict_shape_preserved},
        {"cast_uint_to_int8_dict_shape_preserved", test_cast_uint_to_int8_dict_shape_preserved},
        {"cast_uint_to_int16_dict_shape_preserved", test_cast_uint_to_int16_dict_shape_preserved},
        {"cast_uint_to_int32_dict_shape_preserved", test_cast_uint_to_int32_dict_shape_preserved},
        {"cast_uint_to_date32_dict_shape_preserved", test_cast_uint_to_date32_dict_shape_preserved},
        {"cast_uint_to_float32_dict_shape_preserved", test_cast_uint_to_float32_dict_shape_preserved},
        {"cast_float_to_uint8_dict_shape_preserved", test_cast_float_to_uint8_dict_shape_preserved},
        {"cast_float_to_uint16_dict_shape_preserved", test_cast_float_to_uint16_dict_shape_preserved},
        {"cast_float_to_uint32_dict_shape_preserved", test_cast_float_to_uint32_dict_shape_preserved},
        {"cast_float_to_uint64_dict_shape_preserved", test_cast_float_to_uint64_dict_shape_preserved},
        {"cast_float_to_int8_dict_shape_preserved", test_cast_float_to_int8_dict_shape_preserved},
        {"cast_float_to_int16_dict_shape_preserved", test_cast_float_to_int16_dict_shape_preserved},
        {"cast_float_to_int32_dict_shape_preserved", test_cast_float_to_int32_dict_shape_preserved},
        {"cast_float_to_float64_dict_shape_preserved", test_cast_float_to_float64_dict_shape_preserved},
        {"cast_float_to_decimal_dict_shape_preserved", test_cast_float_to_decimal_dict_shape_preserved},
        {"cast_bool_to_uint8_dict_shape_preserved", test_cast_bool_to_uint8_dict_shape_preserved},
        {"cast_bool_to_uint16_dict_shape_preserved", test_cast_bool_to_uint16_dict_shape_preserved},
        {"cast_bool_to_uint32_dict_shape_preserved", test_cast_bool_to_uint32_dict_shape_preserved},
        {"cast_bool_to_uint64_dict_shape_preserved", test_cast_bool_to_uint64_dict_shape_preserved},
        {"cast_bool_to_int8_dict_shape_preserved", test_cast_bool_to_int8_dict_shape_preserved},
        {"cast_bool_to_int16_dict_shape_preserved", test_cast_bool_to_int16_dict_shape_preserved},
        {"cast_bool_to_int32_dict_shape_preserved", test_cast_bool_to_int32_dict_shape_preserved},
        {"cast_bool_to_float32_dict_shape_preserved", test_cast_bool_to_float32_dict_shape_preserved},
        {"cast_decimal128_to_decimal_dict_shape_preserved", test_cast_decimal128_to_decimal_dict_shape_preserved},
        {"cast_decimal_to_int64_dict_shape_preserved", test_cast_decimal_to_int64_dict_shape_preserved},
        {"cast_decimal128_to_int64_dict_shape_preserved", test_cast_decimal128_to_int64_dict_shape_preserved},
        {"cast_decimal_to_float64_dict_shape_preserved", test_cast_decimal_to_float64_dict_shape_preserved},
        {"cast_decimal128_to_float64_dict_shape_preserved", test_cast_decimal128_to_float64_dict_shape_preserved},
        {"cast_decimal_to_uint8_dict_shape_preserved", test_cast_decimal_to_uint8_dict_shape_preserved},
        {"cast_decimal_to_uint16_dict_shape_preserved", test_cast_decimal_to_uint16_dict_shape_preserved},
        {"cast_decimal_to_uint32_dict_shape_preserved", test_cast_decimal_to_uint32_dict_shape_preserved},
        {"cast_decimal_to_uint64_dict_shape_preserved", test_cast_decimal_to_uint64_dict_shape_preserved},
        {"cast_decimal128_to_uint8_dict_shape_preserved", test_cast_decimal128_to_uint8_dict_shape_preserved},
        {"cast_decimal128_to_uint16_dict_shape_preserved", test_cast_decimal128_to_uint16_dict_shape_preserved},
        {"cast_decimal128_to_uint32_dict_shape_preserved", test_cast_decimal128_to_uint32_dict_shape_preserved},
        {"cast_decimal128_to_uint64_dict_shape_preserved", test_cast_decimal128_to_uint64_dict_shape_preserved},
        {"cast_decimal_to_int8_dict_shape_preserved", test_cast_decimal_to_int8_dict_shape_preserved},
        {"cast_decimal_to_int16_dict_shape_preserved", test_cast_decimal_to_int16_dict_shape_preserved},
        {"cast_decimal_to_int32_dict_shape_preserved", test_cast_decimal_to_int32_dict_shape_preserved},
        {"cast_decimal128_to_int8_dict_shape_preserved", test_cast_decimal128_to_int8_dict_shape_preserved},
        {"cast_decimal128_to_int16_dict_shape_preserved", test_cast_decimal128_to_int16_dict_shape_preserved},
        {"cast_decimal128_to_int32_dict_shape_preserved", test_cast_decimal128_to_int32_dict_shape_preserved},
        {"cast_decimal_to_float32_dict_shape_preserved", test_cast_decimal_to_float32_dict_shape_preserved},
        {"cast_decimal128_to_float32_dict_shape_preserved", test_cast_decimal128_to_float32_dict_shape_preserved},
        {"cast_time64_to_int64_dict_shape_preserved", test_cast_time64_to_int64_dict_shape_preserved},
        {"cast_timestamp_to_time64_dict_shape_preserved", test_cast_timestamp_to_time64_dict_shape_preserved},
        {"cast_integer_to_string_dict_shape_preserved", test_cast_integer_to_string_dict_shape_preserved},
        {"cast_integer_to_blob_dict_shape_preserved", test_cast_integer_to_blob_dict_shape_preserved},
        {"cast_int64_to_blob_dict_shape_preserved", test_cast_int64_to_blob_dict_shape_preserved},
        {"cast_uint_to_string_dict_shape_preserved", test_cast_uint_to_string_dict_shape_preserved},
        {"cast_uint_to_blob_dict_shape_preserved", test_cast_uint_to_blob_dict_shape_preserved},
        {"cast_float64_to_blob_dict_shape_preserved", test_cast_float64_to_blob_dict_shape_preserved},
        {"cast_decimal_to_string_dict_shape_preserved", test_cast_decimal_to_string_dict_shape_preserved},
        {"cast_decimal128_to_string_dict_shape_preserved", test_cast_decimal128_to_string_dict_shape_preserved},
        {"cast_decimal_to_blob_dict_shape_preserved", test_cast_decimal_to_blob_dict_shape_preserved},
        {"cast_decimal128_to_blob_dict_shape_preserved", test_cast_decimal128_to_blob_dict_shape_preserved},
        {"cast_ipv4_to_string_dict_shape_preserved", test_cast_ipv4_to_string_dict_shape_preserved},
        {"cast_ipv4_to_blob_dict_shape_preserved", test_cast_ipv4_to_blob_dict_shape_preserved},
        {"cast_date_to_string_dict_shape_preserved", test_cast_date_to_string_dict_shape_preserved},
        {"cast_date_to_blob_dict_shape_preserved", test_cast_date_to_blob_dict_shape_preserved},
        {"cast_time_to_string_dict_shape_preserved", test_cast_time_to_string_dict_shape_preserved},
        {"cast_timestamp_to_blob_dict_shape_preserved", test_cast_timestamp_to_blob_dict_shape_preserved},
        {"cast_interval_to_string_dict_shape_preserved", test_cast_interval_to_string_dict_shape_preserved},
        {"cast_interval_to_blob_dict_shape_preserved", test_cast_interval_to_blob_dict_shape_preserved},
        {"cast_uuid_to_string_dict_shape_preserved", test_cast_uuid_to_string_dict_shape_preserved},
        {"cast_uuid_to_blob_dict_shape_preserved", test_cast_uuid_to_blob_dict_shape_preserved},
        {"cast_string_to_float64_dict_shape_preserved", test_cast_string_to_float64_dict_shape_preserved},
        {"cast_string_to_float32_dict_shape_preserved", test_cast_string_to_float32_dict_shape_preserved},
        {"cast_string_to_uint8_dict_shape_preserved", test_cast_string_to_uint8_dict_shape_preserved},
        {"cast_string_to_uint16_dict_shape_preserved", test_cast_string_to_uint16_dict_shape_preserved},
        {"cast_string_to_uint32_dict_shape_preserved", test_cast_string_to_uint32_dict_shape_preserved},
        {"cast_string_to_uint64_dict_shape_preserved", test_cast_string_to_uint64_dict_shape_preserved},
        {"cast_string_to_int8_dict_shape_preserved", test_cast_string_to_int8_dict_shape_preserved},
        {"cast_string_to_int16_dict_shape_preserved", test_cast_string_to_int16_dict_shape_preserved},
        {"cast_string_to_int32_dict_shape_preserved", test_cast_string_to_int32_dict_shape_preserved},
        {"cast_string_to_ipv4_dict_shape_preserved", test_cast_string_to_ipv4_dict_shape_preserved},
        {"cast_string_to_uuid_dict_shape_preserved", test_cast_string_to_uuid_dict_shape_preserved},
        {"cast_blob_to_uuid_dict_shape_preserved", test_cast_blob_to_uuid_dict_shape_preserved},
        {"coalesce_dict_branches_stay_compressed", test_coalesce_dict_branches_stay_compressed},
        {"octet_length_dict_shape_preserved", test_octet_length_dict_shape_preserved},
        {"position_dict_shape_preserved", test_position_dict_shape_preserved},
        {"levenshtein_dict_shape_preserved", test_levenshtein_dict_shape_preserved},
        {"to_ascii_dict_shape_preserved", test_to_ascii_dict_shape_preserved},
        {"to_char_dict_shape_preserved", test_to_char_dict_shape_preserved},
        {"hex_encode_dict_shape_preserved", test_hex_encode_dict_shape_preserved},
        {"hex_decode_dict_shape_preserved", test_hex_decode_dict_shape_preserved},
        {"base64_encode_dict_shape_preserved", test_base64_encode_dict_shape_preserved},
        {"base64_decode_dict_shape_preserved", test_base64_decode_dict_shape_preserved},
        {"base85_encode_dict_shape_preserved", test_base85_encode_dict_shape_preserved},
        {"base85_decode_dict_shape_preserved", test_base85_decode_dict_shape_preserved},
        {"trim_dict_shape_preserved", test_trim_dict_shape_preserved},
        {"ltrim_dict_shape_preserved", test_ltrim_dict_shape_preserved},
        {"rtrim_dict_shape_preserved", test_rtrim_dict_shape_preserved},
        {"humanize_dict_shape_preserved", test_humanize_dict_shape_preserved},
        {"ip_trunc_dict_shape_preserved", test_ip_trunc_dict_shape_preserved},
        {"md5_dict_shape_preserved", test_md5_dict_shape_preserved},
        {"sha1_dict_shape_preserved", test_sha1_dict_shape_preserved},
        {"sha224_dict_shape_preserved", test_sha224_dict_shape_preserved},
        {"sha256_dict_shape_preserved", test_sha256_dict_shape_preserved},
        {"sha384_dict_shape_preserved", test_sha384_dict_shape_preserved},
        {"sha512_dict_shape_preserved", test_sha512_dict_shape_preserved},
        {"hash_dict_shape_preserved", test_hash_dict_shape_preserved},
        {"power_dict_shape_preserved", test_power_dict_shape_preserved},
        {"log_dict_shape_preserved", test_log_dict_shape_preserved},
        {"trunc_dict_shape_preserved", test_trunc_dict_shape_preserved},
        {"from_unixtime_dict_shape_preserved", test_from_unixtime_dict_shape_preserved},
        {"unixtime_dict_shape_preserved", test_unixtime_dict_shape_preserved},
        {"time_bucket_dict_shape_preserved", test_time_bucket_dict_shape_preserved},
        {"date_format_dict_shape_preserved", test_date_format_dict_shape_preserved},
        {"split_elements_keep_the_input_string_type", test_split_elements_keep_the_input_string_type},
        {"embed_dict_shape_preserved", test_embed_dict_shape_preserved},
        {"rlike_refuses_what_it_cannot_decode", test_rlike_refuses_what_it_cannot_decode},
        {"tyran_kernels_refuse_invalid_program", test_tyran_kernels_refuse_invalid_program},
        {"like_any_refuses_malformed_blob", test_like_any_refuses_malformed_blob},
        {"length_dict_shape_preserved", test_length_dict_shape_preserved},
        {"upper_dict_shape_preserved", test_upper_dict_shape_preserved},
        {"lower_dict_shape_preserved", test_lower_dict_shape_preserved},
        {"abs_dict_shape_preserved", test_abs_dict_shape_preserved},
        {"sign_dict_shape_preserved", test_sign_dict_shape_preserved},
        {"sqrt_dict_shape_preserved", test_sqrt_dict_shape_preserved},
        {"round_dict_shape_preserved", test_round_dict_shape_preserved},
        {"floor_dict_shape_preserved", test_floor_dict_shape_preserved},
        {"ceiling_dict_shape_preserved", test_ceiling_dict_shape_preserved},
        {"bitwise_not_dict_shape_preserved", test_bitwise_not_dict_shape_preserved},
        {"date_part_dict_shape_preserved", test_date_part_dict_shape_preserved},
        {"date_trunc_dict_shape_preserved", test_date_trunc_dict_shape_preserved},
        {"substring_dict_shape_preserved", test_substring_dict_shape_preserved},
    };

    const int TOTAL = sizeof(tests) / sizeof(tests[0]);
    const int SHAPE_TOTAL = sizeof(shape_tests) / sizeof(shape_tests[0]);
    // Coverage: every kernel in the registry needs a test in `tests` under its own name.
    struct Coverage {
        std::set<std::string> tested;
        std::vector<std::string> untested;
        int registered = 0;
    } coverage;
    for (int i = 0; i < TOTAL; ++i) coverage.tested.insert(tests[i].name);
    kernel_registry_each([](const char* name, void* arg) {
        Coverage& c = *static_cast<Coverage*>(arg);
        ++c.registered;
        if (c.tested.count(name) == 0) c.untested.push_back(name);
    }, &coverage);
    int passed = 0, failed = 0;

    for (int i = 0; i < TOTAL; ++i) {
        try {
            tests[i].fn();
            std::cout << "  ✓ " << tests[i].name << "\n";
            passed++;
        } catch (const std::exception& e) {
            std::cout << "  ✗ " << tests[i].name << ": " << e.what() << "\n";
            failed++;
        } catch (...) {
            std::cout << "  ✗ " << tests[i].name << "\n";
            failed++;
        }
    }

    std::cout << "\n  -- shape-parity (dict/constant inputs) --\n";
    for (int i = 0; i < SHAPE_TOTAL; ++i) {
        try {
            shape_tests[i].fn();
            std::cout << "  ✓ " << shape_tests[i].name << "\n";
            passed++;
        } catch (const std::exception& e) {
            std::cout << "  ✗ " << shape_tests[i].name << ": " << e.what() << "\n";
            failed++;
        } catch (...) {
            std::cout << "  ✗ " << shape_tests[i].name << "\n";
            failed++;
        }
    }

    std::cout << "\n" << std::string(70, '=') << "\n";
    std::cout << "Results: " << passed << "/" << (TOTAL + SHAPE_TOTAL) << " passed\n";
    std::cout << "Kernel coverage: " << (coverage.registered - static_cast<int>(coverage.untested.size()))
              << "/" << coverage.registered << " registered kernels have a test here\n";
    for (const std::string& name : coverage.untested) std::cout << "  no test: " << name << "\n";
    std::cout << std::string(70, '=') << "\n";
    return (failed > 0 || !coverage.untested.empty()) ? 1 : 0;
}
