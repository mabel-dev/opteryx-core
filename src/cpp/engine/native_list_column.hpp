#pragma once
// A parquet LIST column finished by the decode worker (rugo::ListColumn) built into a
// CxxColumn, taking every buffer it holds.

#include <memory>

#include "logical_type.h"
#include "core/vector_alloc.h"
#include "core/vector_owner.h"
#include "native_varchar_pool_decode.hpp"  // string_arena_block, CxxColumn, ErrCtx
#include "list_column.hpp"

namespace opteryx::engine {

inline std::unique_ptr<VectorOwner> list_leaf_owner(rugo::ListColumn& c) {
    auto& L = c.layout;
    OwnedBuffer<uint8_t> validity(L.leaf_has_nulls ? L.leaf_validity.release() : nullptr);
    if (c.leaf_type != DRAKEN_VARCHAR && c.leaf_type != DRAKEN_VARBINARY) {
        OwnedBuffer<void> data(L.leaf_data.release());
        DrakenVector v = draken_vector_from_dense(data.get(), L.leaf_count, c.leaf_type, validity.get());
        return std::make_unique<VectorOwner>(v, std::move(data), std::move(validity));
    }
    DrakenStringArena* sa = nullptr;
    const size_t arena_len = c.arena.size();
    OwnedBuffer<uint8_t> arena(c.arena.release());
    OwnedBuffer<void> block(string_arena_block(c.slots.data(), L.leaf_count, arena.get(), arena_len,
                                               c.leaf_type, &sa));
    sa->null_bitmap = validity.get();
    DrakenVector v = draken_vector_from_dense(sa, L.leaf_count, c.leaf_type, validity.get());
    return std::make_unique<VectorOwner>(v, std::move(block), std::move(validity),
                                         OwnedBuffer<void>(nullptr), std::move(arena));
}

inline std::unique_ptr<VectorOwner> list_level_owner(rugo::ListColumn& c, int32_t k) {
    auto& L = c.layout;
    OwnedBuffer<uint8_t> validity(L.has_nulls[k] ? L.validity[k].release() : nullptr);
    OwnedBuffer<void> offsets(L.offsets[k].release());
    DrakenVector v = draken_vector_from_dense(offsets.get(), L.count[k], DRAKEN_ARRAY, validity.get());
    auto owner = std::make_unique<VectorOwner>(v, std::move(offsets), std::move(validity));
    owner->child_owner = k < L.depth ? list_level_owner(c, k + 1) : list_leaf_owner(c);
    return owner;
}

inline bool build_list_column(rugo::ListColumn& c, int coerce_kind, int coerce_unit,
                              CxxColumn& out, ErrCtx& err) {
    std::unique_ptr<VectorOwner> owner = list_level_owner(c, 1);
    if (coerce_kind != 0) {
        // The only ARRAY coercion: an INT64 leaf retagged to TIMESTAMP64 with the
        // schema's unit. INT64 is the only shape the list decoder produces for a
        // timestamp leaf — anything else means the schema and the data disagree,
        // so fail loud rather than mislabel real values (the same contract as
        // draken's vector_retag_array_child_as_timestamp64).
        if (!owner->child_owner || owner->child_owner->vec.type != DRAKEN_INT64) {
            err.code = 1;
            err.msg = "build_list_column: ARRAY<TIMESTAMP> retag requires an INT64 child";
            return false;
        }
        owner->child_owner->vec.type = DRAKEN_TIMESTAMP64;
        LogicalType lt;
        lt.kind = LogicalKind::TIMESTAMP;
        lt.unit = static_cast<TimestampUnit>(coerce_unit);
        lt.offset_minutes = 0;
        // MANDATORY for TIMESTAMP64 (vector_owner.h): a timestamp vector with a
        // null descriptor is a hard error downstream.
        owner->child_owner->logical_type = logical_type_intern(lt);
    }
    out.own = std::shared_ptr<VectorOwner>(std::move(owner));
    out.view = out.own->vec;
    return true;
}

}  // namespace opteryx::engine
