// Bitmap utilities and the bytecode VM's Kleene boolean shims.
#include "bitmap_ops.h"
#include "alloc.h"
#include "buffers.h"
#include <cstring>
#include <cstdint>

#ifdef __cplusplus
extern "C" {
#endif

/* Count set bits in a bitmap using std::popcount (C++20).
 *
 * Accumulates over nbytes bytes (each byte contains 8 bits).
 * For performance on large bitmaps, this could use SIMD intrinsics (POPCNT,
 * AVX2 _mm256_sad_epu8, etc.), but the simple byte-loop is correct and sufficient.
 */
size_t simd_popcount(const uint8_t* data, size_t nbytes) {
    // Word-wide: __builtin_popcountll lowers to POPCNT / CNT+ADDV — 8 bytes
    // per iteration instead of one.
    const size_t nw = nbytes >> 3;
    size_t count = 0;
    for (size_t i = 0; i < nw; i++) {
        uint64_t w;
        std::memcpy(&w, data + i * 8, 8);
        count += (size_t)__builtin_popcountll(w);
    }
    for (size_t i = nw * 8; i < nbytes; i++) {
        count += (size_t)__builtin_popcount(data[i]);
    }
    return count;
}

/* In-place AND: dst &= src, word-wide. Shared by the filter-span validity
 * merge (evaluation.pyx) — one implementation, not a per-call-site byte loop. */
void c_bitmap_and_inplace(uint8_t* dst, const uint8_t* src, size_t nbytes) {
    const size_t nw = nbytes >> 3;
    for (size_t i = 0; i < nw; i++) {
        uint64_t d, s;
        std::memcpy(&d, dst + i * 8, 8);
        std::memcpy(&s, src + i * 8, 8);
        d &= s;
        std::memcpy(dst + i * 8, &d, 8);
    }
    for (size_t i = nw * 8; i < nbytes; i++) dst[i] &= src[i];
}

#ifdef __cplusplus
}
#endif

// ===========================================================================
// Kleene boolean ops for the bytecode VM.
//
// The bytecode VM's AND / OR / XOR / NOT route through these. A plain OR of the
// operand null masks cannot express three-valued logic — F∧N=F but T∧N=N
// depends on the DATA, not just the masks. The canonical, tested Kleene
// implementation lives in draken::ops::bool_{and,or,xor,not}; these thin C-ABI
// shims expose it to the nogil VM and normalize a bare NULL literal (DRAKEN_NULL:
// data==NULL, no validity) into a proper all-null BOOL operand first, so bool_*
// never dereferences a null data pointer.
// ===========================================================================

#include "ops/bool_logical.h"   // draken::ops::bool_{and,or,xor,not}

namespace {

// If `v` is a real BOOL vector, return it unchanged. If it is a DRAKEN_NULL
// literal (or otherwise carries no data), synthesize an all-null BOOL vector of
// `n` logical rows: zeroed data (values irrelevant — every row is null) and a
// zeroed, full-length validity bitmap (0 = null). The two scratch buffers are
// returned via out params for the caller to free after the Kleene op reads them.
// Throws std::bad_alloc on OOM (the outer wrapper catches).
inline DrakenVector vm_normalize_bool(const DrakenVector* v, uint32_t n,
                                      uint8_t*& scratch_data, uint8_t*& scratch_vld) {
    if (v->type != DRAKEN_NULL && v->data != nullptr)
        return *v;
    const uint32_t bm    = (n + 7u) >> 3;
    const size_t   alloc = bm > 0u ? bm : 1u;
    scratch_data = static_cast<uint8_t*>(draken_malloc(alloc));
    scratch_vld  = static_cast<uint8_t*>(draken_malloc(alloc));
    if (scratch_data == nullptr || scratch_vld == nullptr) throw std::bad_alloc();
    std::memset(scratch_data, 0, alloc);   // all bits 0 — value undefined under null
    std::memset(scratch_vld,  0, alloc);   // all rows null
    DrakenVector s{};
    s.data        = scratch_data;
    s.selection   = draken_identity_sel(n);
    s.data_length = n;
    s.length      = n;
    s.validity    = scratch_vld;
    s.type        = DRAKEN_BOOL;
    s.flags       = static_cast<uint8_t>(DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION);
    return s;
}

inline VecResult vm_bool_error() {
    VecResult r{};
    r.data      = nullptr;
    r.error_msg = "bool op: allocation failed";
    return r;
}

}  // namespace

extern "C" {

// op: 0 = AND, 1 = OR, 2 = XOR. Owned VecResult (draken_malloc buffers) for the
// VM to adopt into its frame arena. data == nullptr signals an error.
VecResult draken_vm_bool_binop(int op, const DrakenVector* a, const DrakenVector* b,
                               uint32_t num_rows) {
    uint8_t *sda = nullptr, *sva = nullptr, *sdb = nullptr, *svb = nullptr;
    VecResult r;
    try {
        const DrakenVector na = vm_normalize_bool(a, num_rows, sda, sva);
        const DrakenVector nb = vm_normalize_bool(b, num_rows, sdb, svb);
        if (op == 0)      r = draken::ops::bool_and(na, nb);
        else if (op == 1) r = draken::ops::bool_or(na, nb);
        else              r = draken::ops::bool_xor(na, nb);
    } catch (...) {
        r = vm_bool_error();
    }
    if (sda) draken_free(sda);
    if (sva) draken_free(sva);
    if (sdb) draken_free(sdb);
    if (svb) draken_free(svb);
    return r;
}

VecResult draken_vm_bool_not(const DrakenVector* a, uint32_t num_rows) {
    uint8_t *sda = nullptr, *sva = nullptr;
    VecResult r;
    try {
        const DrakenVector na = vm_normalize_bool(a, num_rows, sda, sva);
        r = draken::ops::bool_not(na);
    } catch (...) {
        r = vm_bool_error();
    }
    if (sda) draken_free(sda);
    if (sva) draken_free(sva);
    return r;
}

VecResult draken_vm_bool_truth_test(int op, const DrakenVector* a, uint32_t num_rows) {
    uint8_t *sda = nullptr, *sva = nullptr;
    VecResult r;
    try {
        const DrakenVector na = vm_normalize_bool(a, num_rows, sda, sva);
        r = draken::ops::bool_truth_test(na, op);
    } catch (...) {
        r = vm_bool_error();
    }
    if (sda) draken_free(sda);
    if (sva) draken_free(sva);
    return r;
}

}  // extern "C"
