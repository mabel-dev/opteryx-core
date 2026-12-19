#pragma once
// draken/morsels/cxx_hash.h — C++ declaration of the draken morsel-hash seam.
//
// `cxx_hash_c` is defined in draken/morsels/cxx_morsel_ops.cpp as a pure C++, extern "C",
// nogil-safe function (no PyObject / nanobind in its body). Until now it was
// declared ONLY in the Cython .pxd, so C++ translation units in src/cpp/engine/
// could not call it without a local forward declaration. This header is the one
// shared C++ declaration: it is the `morsel.hash(columns)` surface the execution
// operators (GROUP BY / DISTINCT / JOIN) key on.
//
// Contract (see cxx_morsel_ops.cpp:cxx_hash / hash_shaped_impl):
//   cxx_hash_c(m, col_idxs, n_cols) hashes the n_cols key columns of morsel `m`
//   (identified by column index) into a NEW single-column CxxMorsel whose
//   columns[0].view is a DRAKEN_INT64 hash vector — one hash per input row.
//     * single key  -> shape-preserving (a dict/compressed key yields a
//                       compressed hash vector: data_length distinct hashes
//                       addressed by the selection codes — the "hash each
//                       distinct value once" fast path).
//     * multi  key  -> dense per-row mix (draken_hash per column + simd_mix_hash),
//                       with the row's null mask folded into the last column's
//                       mix input (draken_fold_null_mask, ops/hash.h).
//   NULL rows are baked to the NULL_HASH sentinel; the hash vector itself is
//   always fully valid (a hash is never "absent"). Unsupported column types throw
//   at draken_hash's single choke point.
//   Returns nullptr on allocation failure. THE CALLER OWNS the result and MUST
//   free it with cxx_morsel_delete.

#include <cstdint>

#include "morsels/cxx_morsel.h"  // CxxMorsel

extern "C" CxxMorsel* cxx_hash_c(const CxxMorsel* m, const int32_t* col_idxs,
                                 uint32_t n_cols);
extern "C" void cxx_morsel_delete(CxxMorsel* m);

// E39 128-bit key identity (draken/ops/key_id128.h), defined beside cxx_hash_c.
//   draken_key_id128_rows: out[i] = row i's KeyId128 (a single string key's string
//     id, else the multi-column combine). 0 = done, 1 = a key value could not be
//     identified (elided string payloads).
//   draken_key_id128_shaped: a single string key, one id per distinct value plus the
//     NULL id at index data_length; codes[i] per row. 1 = not a string key, or elided.
#include "ops/key_id128.h"
extern "C" int draken_key_id128_rows(const CxxMorsel* m, const int32_t* col_idxs,
                                     uint32_t n_cols, draken::ops::KeyId128* out);
extern "C" int draken_key_id128_shaped(const CxxMorsel* m, int32_t col,
                                       draken::ops::KeyId128* ids, uint32_t* codes);
// E39 §10 packed ids (fixed-width key sets of 16 B or less).
//   draken_key_pack_layout: the block layout for the plan's key types; 1 = packs,
//     0 = not packable (a string or other type, or over 16 B): the caller folds.
//   draken_key_id128_rows_packed: out[i] = P4(row i's packed block); a row with a NULL
//     component takes the fold's id (§8.13 (a)). 0 = done, 1 = the fold failed,
//     2 = key column *bad_col's type is not the plan's (never repacked).
#define DRAKEN_KEY_PACK_MAX_COLS 16
extern "C" {
typedef struct {
    uint32_t n_cols;                              // 0 = not packed
    int32_t  types[DRAKEN_KEY_PACK_MAX_COLS];     // DrakenType per key column
    uint8_t  offset[DRAKEN_KEY_PACK_MAX_COLS];    // byte offset in the block
    uint8_t  width[DRAKEN_KEY_PACK_MAX_COLS];     // bytes
} DrakenKeyPack;
}
extern "C" int draken_key_pack_layout(const int32_t* types, uint32_t n_cols, DrakenKeyPack* out);
extern "C" int draken_key_id128_rows_packed(const CxxMorsel* m, const int32_t* col_idxs,
                                            const DrakenKeyPack* pack,
                                            draken::ops::KeyId128* out, uint32_t* bad_col);
//   draken_key_id128_view_lo: out[i] = the `lo` of row i's string id (a K128 join's
//     runtime key filter). 1 = not a string column, or elided payloads.
extern "C" int draken_key_id128_view_lo(const DrakenVector* v, uint64_t* out);
