#pragma once
// rugo/src/parquet/list_column.hpp — a decoded LIST column finished on the decode worker:
// the per-depth offsets + validity of list_levels.hpp plus a leaf whose buffers a draken
// vector takes as they are. Header-only, so every extension that holds the pipeline can
// free one that was never consumed.

#include <memory>

#include "core/string_slot.h"
#include "list_levels.hpp"

namespace rugo {

struct ListColumn {
    _parquet::ListLayout layout;
    // String leaf: one slot per leaf element, long values addressed in `arena` — the
    // decoder's own arena, taken whole. No arena when every value is inline.
    draken::AppendBuffer<DrakenStringSlot> slots;
    draken::AppendBuffer<uint8_t> arena;
    DrakenType leaf_type = DRAKEN_INT64;
};

// Consumes `col`'s string arena when a long value needs it.
inline std::shared_ptr<ListColumn> build_list_column(DecodedColumn& col, bool leaf_is_text) {
    auto out = std::make_shared<ListColumn>();
    out->layout = _parquet::build_list_layout(col);
    _parquet::ListLayout& L = out->layout;
    out->leaf_type = L.leaf_type;
    if (L.leaf_type != DRAKEN_VARBINARY) return out;
    if (leaf_is_text) out->leaf_type = DRAKEN_VARCHAR;

    // The arena build_list_layout pointed the values into.
    const bool in_dict = !col.dict_codes_array.empty() ||
                         (!col.dict_indices.empty() && !col.string_dict_arena.empty());
    draken::AppendBuffer<uint8_t>& src = in_dict ? col.string_dict_arena : col.string_arena;
    const uint8_t* base = src.data();
    out->slots.resize_uninit(L.leaf_count);
    DrakenStringSlot* slots = out->slots.data();
    bool any_long = false;
    for (uint32_t i = 0; i < L.leaf_count; ++i) {
        const _parquet::ListLayout::Str s = L.strings[i];
        if (s.ptr == nullptr) { str_init_null(&slots[i]); continue; }
        any_long |= s.len > STR_INLINE_MAX;
        draken_build_string_slot(&slots[i], s.ptr, s.len, static_cast<uint32_t>(s.ptr - base));
    }
    if (any_long) out->arena = std::move(src);
    L.strings = {};   // pointed into the decoded column
    return out;
}

}  // namespace rugo
