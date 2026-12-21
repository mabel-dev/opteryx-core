#pragma once
// src/cpp/engine/native_key_hash.hpp — the shared equi-key hash.
//
// One function: compute_row_hashes. Draken owns the key hash (cxx_hash_c); every
// keyed operator — the joins (native_join2.hpp) and GROUP BY / DISTINCT
// (native_group_sinks.hpp) — derives its per-row 64-bit key from here so they
// cannot disagree about what "the same key" means. Equality is 64-bit hash
// identity, so no key bytes are stored or compared.
//
// This file was `native_hash_join.hpp` and held the v1 hash join plus the
// row-store that materialized a join's build-side payload. The v1 join was dead
// (superseded by native_join2.hpp) and is deleted; the row-store moved to
// native_group_sinks.hpp, its only remaining consumer, as the GROUP BY key store.

#include <cstdint>
#include <cstring>
#include <memory>
#include <type_traits>
#include <vector>

#include "executor.hpp"
#include "native_sort.hpp"     // sort_row_valid, string_arena_of, canonical string layout
#include "core/string_slot.h"  // DrakenStringSlot — string payload columns
#include "core/alloc.h"        // draken_malloc / draken_free
#include "core/vector_owner.h" // VectorOwner, OwnedBuffer
#include "morsels/cxx_hash.h"  // cxx_hash_c — draken owns the join-key hash
#include "core/type_width.h"  // draken_is_string_family
#include "core/tracked_allocator.h" // TrackedUninitAllocator
#include "core/vector_alloc.h" // draken_identity_sel

namespace opteryx::engine {

// Draken owns the join-key hash (shared by the single- and multi-column joins).
// cxx_hash_c hashes the given key columns of morsel `in` into a dense per-row
// uint64 hash. Equality is 64-bit hash identity (the sanctioned join contract) —
// no key bytes are stored or compared, and width-stability across integer tiers
// comes from draken's hash. NULL rows hash to the NULL_HASH sentinel; the caller
// still excludes them from build/probe by reading the KEY column validity.
// Shape-preserving variant: hands back draken's hash vector AS IT IS, without
// the densifying gather that compute_row_hashes performs.
//
// For a SINGLE key, cxx_hash_c is shape-preserving — a dict/compressed key
// yields `data_length` distinct hashes addressed by `selection` codes ("hash
// each distinct value once", see cxx_hash.h). compute_row_hashes then does
// `out[i] = khashes[codes[i]]`, which throws that structure away one line after
// draken produced it: the caller ends up probing once per ROW to rediscover
// groups that were already addressed once per DISTINCT VALUE. On a 65,536-row
// morsel of RegionID that is ~2-5k distinct hashes expanded to 65,536 probes.
//
// The caller owns the returned morsel and MUST free it with cxx_morsel_delete
// AFTER it has finished with `hashes`/`codes` — both point into it.
struct ShapedKeyHash {
    CxxMorsel*      owner = nullptr;   // free with cxx_morsel_delete
    const uint64_t* hashes = nullptr;  // data_length distinct hashes
    const uint32_t* codes = nullptr;   // one code per row (never NULL)
    uint32_t        data_length = 0;   // distinct hashes
    uint32_t        length = 0;        // rows
    bool compressed() const { return data_length < length; }
};

inline bool compute_row_hashes_shaped(const MorselPtr& in,
                                      const std::vector<size_t>& key_idx,
                                      ShapedKeyHash& out, ErrCtx& err) {
    std::vector<int32_t> col_idxs(key_idx.size());
    for (size_t k = 0; k < key_idx.size(); ++k)
        col_idxs[k] = static_cast<int32_t>(key_idx[k]);
    CxxMorsel* hm = cxx_hash_c(in.get(), col_idxs.data(),
                               static_cast<uint32_t>(key_idx.size()));
    if (hm == nullptr) {
        err.code = 1;
        err.msg = "native GROUP BY: cxx_hash_c allocation failed";
        return false;
    }
    const DrakenVector& hv = hm->columns[0].view;
    out.owner = hm;
    out.hashes = static_cast<const uint64_t*>(hv.data);
    out.codes = hv.selection;          // draken invariant: never NULL
    out.data_length = hv.data_length;
    out.length = hv.length;
    return true;
}

inline bool compute_row_hashes(const MorselPtr& in, const std::vector<size_t>& key_idx,
                               std::vector<uint64_t>& out, ErrCtx& err) {
    uint32_t n = in->num_rows();
    std::vector<int32_t> col_idxs(key_idx.size());
    for (size_t k = 0; k < key_idx.size(); ++k)
        col_idxs[k] = static_cast<int32_t>(key_idx[k]);
    CxxMorsel* hm = cxx_hash_c(in.get(), col_idxs.data(),
                               static_cast<uint32_t>(key_idx.size()));
    if (hm == nullptr) {
        err.code = 1;
        err.msg = "native JOIN: cxx_hash_c allocation failed";
        return false;
    }
    const DrakenVector& hv = hm->columns[0].view;
    const uint64_t* khashes = static_cast<const uint64_t*>(hv.data);
    const uint32_t* codes = hv.selection;   // never NULL (draken invariant)
    out.resize(n);
    for (uint32_t i = 0; i < n; ++i) out[i] = khashes[codes[i]];
    cxx_morsel_delete(hm);
    return true;
}

// ---- E39 key ids (draken/ops/key_id128.h) -------------------------------------------
// A keyed operator templated on its key id K calls these: K = uint64_t is the 64-bit
// draken hash above, K = KeyId128 the 128-bit id. Same contract either way.
using draken::ops::KeyId128;

// A key id's routing word — what picks a bucket or partition: the 64-bit hash itself,
// or a KeyId128's `lo`. Equality always compares the whole id.
inline uint64_t key_route(uint64_t h) { return h; }
inline uint64_t key_route(const KeyId128& h) { return h.lo; }

// The plan gives a 64-bit key id only to one fixed-width column of 8 B or less (E39); a
// string, 16 B (UUID, DECIMAL128) or multi-column key reaching it would key on a hash
// that collides, so it fails loud.
inline bool key_id64_admitted(const MorselPtr& in, const std::vector<size_t>& key_idx,
                              ErrCtx& err) {
    if (key_idx.empty()) return true;
    if (key_idx.size() == 1) {
        const DrakenType t = in->columns[key_idx[0]].view.type;
        if (!draken_is_string_family(t) && t != DRAKEN_UUID && t != DRAKEN_DECIMAL128)
            return true;
    }
    err.code = 1;
    err.msg = "the plan chose a 64-bit key identity for a string, UUID, DECIMAL128 or "
              "multi-column key (E39: those are 128-bit)";
    return false;
}
inline bool compute_key_ids(const MorselPtr& in, const std::vector<size_t>& key_idx,
                            std::vector<uint64_t>& out, ErrCtx& err) {
    return key_id64_admitted(in, key_idx, err) && compute_row_hashes(in, key_idx, out, err);
}
template <class Alloc>
inline bool compute_key_ids(const MorselPtr& in, const std::vector<size_t>& key_idx,
                            std::vector<KeyId128, Alloc>& out, ErrCtx& err) {
    std::vector<int32_t> col_idxs(key_idx.size());
    for (size_t k = 0; k < key_idx.size(); ++k)
        col_idxs[k] = static_cast<int32_t>(key_idx[k]);
    out.resize(in->num_rows());
    if (draken_key_id128_rows(in.get(), col_idxs.data(), static_cast<uint32_t>(key_idx.size()),
                              out.data()) != 0) {
        err.code = 1;
        err.msg = "native keyed operator: a string key's bytes were not materialized, so "
                  "it has no 128-bit key id";
        return false;
    }
    return true;
}

// E39 §10: a single-input sink's key ids under its plan-time pack (`pack.n_cols == 0`:
// not packable, the fold above). A 64-bit sink never packs.
inline bool compute_key_ids(const MorselPtr& in, const std::vector<size_t>& key_idx,
                            std::vector<uint64_t>& out, ErrCtx& err, const DrakenKeyPack&) {
    return compute_key_ids(in, key_idx, out, err);
}
template <class Alloc>
inline bool compute_key_ids(const MorselPtr& in, const std::vector<size_t>& key_idx,
                            std::vector<KeyId128, Alloc>& out, ErrCtx& err,
                            const DrakenKeyPack& pack) {
    if (pack.n_cols == 0) return compute_key_ids(in, key_idx, out, err);
    if (key_idx.size() != pack.n_cols) {
        err.code = 1;
        err.msg = "native keyed operator: the key has a different column count from its "
                  "plan-time pack (E39 §10)";
        return false;
    }
    std::vector<int32_t> col_idxs(key_idx.size());
    for (size_t k = 0; k < key_idx.size(); ++k)
        col_idxs[k] = static_cast<int32_t>(key_idx[k]);
    out.resize(in->num_rows());
    uint32_t bad = 0;
    const int rc = draken_key_id128_rows_packed(in.get(), col_idxs.data(), &pack, out.data(), &bad);
    if (rc == 0) return true;
    thread_local std::string t_msg;
    if (rc == 2) {
        const size_t col = key_idx[bad];
        t_msg = "native keyed operator: key column '"
                + (col < in->names.size() ? in->names[col] : std::string("?"))
                + "' arrived as DrakenType " + std::to_string(in->columns[col].view.type)
                + ", not the plan's type " + std::to_string(pack.types[bad])
                + " (E39 §10 packed key ids are never repacked)";
    } else {
        t_msg = "native keyed operator: a string key's bytes were not materialized, so "
                "it has no 128-bit key id";
    }
    err.code = 1;
    err.msg = t_msg.c_str();
    return false;
}

// The 128-bit ShapedKeyHash: a single dictionary-shaped string key gets one id per
// distinct value plus the NULL id at index data_length - 1 (draken_key_id128_shaped);
// any other key set one id per row, addressed through the identity codes.
// ankerl::unordered_dense hasher for a KeyId128: its lo word is already AES-mixed,
// so it is the table's hash as it stands.
struct KeyIdHash {
    using is_avalanching = void;
    uint64_t operator()(const KeyId128& k) const noexcept { return k.lo; }
};

struct ShapedKeyId128 {
    CxxMorsel*      owner = nullptr;   // always nullptr: the ids are owned below
    // Filled before read: no zero-fill per morsel.
    std::vector<KeyId128, draken::TrackedUninitAllocator<KeyId128>> ids;
    std::vector<uint32_t, draken::TrackedUninitAllocator<uint32_t>> codevec;
    const KeyId128* hashes = nullptr;
    const uint32_t* codes = nullptr;
    uint32_t        data_length = 0;
    uint32_t        length = 0;
    bool compressed() const { return data_length < length; }
};

inline bool compute_key_ids_shaped(const MorselPtr& in, const std::vector<size_t>& key_idx,
                                   ShapedKeyHash& out, ErrCtx& err) {
    return key_id64_admitted(in, key_idx, err)
           && compute_row_hashes_shaped(in, key_idx, out, err);
}
inline bool compute_key_ids_shaped(const MorselPtr& in, const std::vector<size_t>& key_idx,
                                   ShapedKeyId128& out, ErrCtx& err) {
    const uint32_t n = in->num_rows();
    out.length = n;
    if (key_idx.size() == 1) {
        const DrakenVector& v = in->columns[key_idx[0]].view;
        if (draken_is_string_family(v.type) && draken_is_compressed(&v)) {
            out.ids.resize(static_cast<size_t>(v.data_length) + 1u);
            // No NULL rows: the codes ARE the vector's selection.
            const bool alias = v.validity == nullptr;
            if (!alias) out.codevec.resize(n);
            if (draken_key_id128_shaped(in.get(), static_cast<int32_t>(key_idx[0]), out.ids.data(),
                                        alias ? nullptr : out.codevec.data()) != 0) {
                err.code = 1;
                err.msg = "native keyed operator: a string key's bytes were not materialized, "
                          "so it has no 128-bit key id";
                return false;
            }
            out.hashes = out.ids.data();
            out.codes = alias ? v.selection : out.codevec.data();
            out.data_length = v.data_length + 1u;
            return true;
        }
    }
    if (!compute_key_ids(in, key_idx, out.ids, err)) return false;
    out.hashes = out.ids.data();
    out.codes = draken_identity_sel(n);   // one id per row
    out.data_length = n;
    return true;
}

template <class K>
using ShapedKeyIdOf = std::conditional_t<std::is_integral_v<K>, ShapedKeyHash, ShapedKeyId128>;

// Byte width of one value of `t` in this engine's supported payload type set.
// DrakenStringSlot is a 16-byte POD (draken/core/string_slot.h) — treating it
// as "just another fixed-width element" lets the row-store be one generic
// byte-vector implementation instead of one per type.
// NOTE for DRAKEN_BOOL: this is the ROW-STORE stride, not the vector width. A
// BOOL vector's `data` is bit-packed (one bit per element, see buffers.h), but
// the row-store holds one unpacked 0/1 byte per row so the generic byte-vector
// append and local->global merge work unchanged. `append_row` unpacks on the way
// in and the emit paths re-pack on the way out; both go through
// `join_type_is_bool`. Never memcpy a BOOL payload by `elem_size`.

}  // namespace opteryx::engine
