// An ARRAY column decoded into rugo's array carrier (rugo::avro::AvroColumn, kind Array: offsets,
// row validity, and the elements - fixed-width values, string slots and arena, or a child Array
// for an array of arrays) built into a CxxColumn, taking every buffer it holds. The Avro and ORC
// readers produce this carrier, and the Vortex decoder for a list column.
#pragma once

#include <memory>

#include "morsels/cxx_morsel.h"
#include "core/alloc.h"                    // draken_free
#include "core/vector_alloc.h"             // draken_vector_from_dense
#include "core/vector_owner.h"             // VectorOwner, OwnedBuffer
#include "native_varchar_pool_decode.hpp"  // string_arena_block
#include "avro/avro_reader.hpp"

namespace opteryx::engine {

// The owner of an Array column's child: a scalar vector, or (an array of arrays) a whole Array vector with
// its own child, to any depth. Takes the buffers `c` holds for the child.
inline std::unique_ptr<VectorOwner> array_child_owner(rugo::avro::AvroColumn& c) {
    if (c.child_col) {
        rugo::avro::AvroColumn& inner = *c.child_col;
        DrakenVector pv = draken_vector_from_dense(inner.offsets, inner.length, DRAKEN_ARRAY, inner.validity);
        auto owner = std::make_unique<VectorOwner>(pv, OwnedBuffer<void>(inner.offsets),
                                                   OwnedBuffer<uint8_t>(inner.validity));
        owner->child_owner = array_child_owner(inner);
        inner.disown();
        return owner;
    }
    if (c.child_type == DRAKEN_VARCHAR || c.child_type == DRAKEN_VARBINARY) {
        DrakenStringArena* sa = nullptr;
        uint8_t* block = string_arena_block(c.slots, c.child_length, c.arena, c.arena_len, c.child_type, &sa);
        draken_free(c.slots);
        sa->null_bitmap = c.child_validity;
        DrakenVector cv = draken_vector_from_dense(sa, c.child_length, c.child_type, c.child_validity);
        return std::make_unique<VectorOwner>(cv, OwnedBuffer<void>(block), OwnedBuffer<uint8_t>(c.child_validity),
                                             OwnedBuffer<void>(nullptr), OwnedBuffer<uint8_t>(c.arena));
    }
    DrakenVector cv = draken_vector_from_dense(c.data, c.child_length, c.child_type, c.child_validity);
    return std::make_unique<VectorOwner>(cv, OwnedBuffer<void>(c.data), OwnedBuffer<uint8_t>(c.child_validity));
}

// The Array column `c` into `out`.
inline void build_array_column(rugo::avro::AvroColumn& c, CxxColumn& out) {
    DrakenVector pv = draken_vector_from_dense(c.offsets, c.length, DRAKEN_ARRAY, c.validity);
    out.own = std::make_shared<VectorOwner>(pv, OwnedBuffer<void>(c.offsets), OwnedBuffer<uint8_t>(c.validity));
    out.own->child_owner = array_child_owner(c);
    out.view = out.own->vec;
    c.disown();
}

}  // namespace opteryx::engine
