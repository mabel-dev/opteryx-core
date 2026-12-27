#pragma once
// src/cpp/engine/native_variant_unnest.hpp — CROSS JOIN UNNEST over a VARIANT
// holding a JSON list: one output row per item, each item a VARIANT.
//
// ITEM RULE: item i is exactly what `list -> 'i'` yields — same reader, same
// value_text (draken/ops/json_extract.h). So a JSON null item is a NULL row, and a
// scalar item is its JSON text (a string keeps its quotes).
//
// ROW-COUNT RULE: draken's, stated above cxx_unnest (draken/morsels/cxx_morsel_ops.cpp).
// A NULL source and an empty list contribute zero rows. A value that is not a list is
// a data error, as it is for CAST(... AS ARRAY<...>), never a one-item list.
//
// RESUMABLE, like native_cidr_unnest.hpp: one row can hold a whole file of events, so
// output is cut into batches bounded by rows AND by item bytes. The cursor keeps the
// current row's parsed document, so a list spanning batches is parsed once.

#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

#include "core/alloc.h"
#include "core/string_slot.h"
#include "morsels/cxx_morsel.h"
#include "native_sort.hpp"                  // string_arena_of, sort_row_valid
#include "native_varchar_pool_decode.hpp"   // emit_dense_string_column
#include "operator.hpp"
#include "ops/json_extract.h"               // ReadPool, value_text — shared with `->`

extern "C" CxxMorsel* cxx_take_c(const CxxMorsel* m, const int32_t* idx, uint32_t n);
extern "C" void cxx_morsel_delete(CxxMorsel* m);

namespace opteryx::engine {

constexpr uint32_t kVariantUnnestBatchRows  = 65536;
constexpr size_t   kVariantUnnestBatchBytes = 16u * 1024u * 1024u;

struct VariantUnnestState : OperatorState {
    // `doc` is declared after `pool` so it is freed first: it can live inside it.
    std::unique_ptr<draken::ops::ReadPool>   pool;   // one per input morsel
    std::unique_ptr<draken::ops::JDocGuard>  doc;    // the row being expanded, if any
    yyjson_arr_iter                          items;  // position in that row's list
    uint32_t                                 row = 0;

    void reset() { doc.reset(); pool.reset(); row = 0; }
};

struct VariantUnnestOperator : Operator {
    uint32_t    source_idx;    // VARIANT column holding the lists
    std::string target_name;   // identity of the emitted VARIANT column
    bool        drop_source;   // replace the source column rather than append

    VariantUnnestOperator(uint32_t idx, std::string name, bool drop)
        : source_idx(idx), target_name(std::move(name)), drop_source(drop) {}

    std::unique_ptr<OperatorState> make_state() override {
        return std::make_unique<VariantUnnestState>();
    }

    OpResult execute(const MorselPtr& in, OperatorState& base_state,
                     MorselPtr& out, ErrCtx& err) override {
        VariantUnnestState& st = static_cast<VariantUnnestState&>(base_state);

        if (in->num_rows() == 0) return OpResult::NEED_INPUT;
        if (source_idx >= in->columns.size()) {
            err.code = 1;
            err.msg = "VariantUnnestOperator: source column index out of range — the "
                      "compiler's layout tracking disagrees with the stream";
            return OpResult::NEED_INPUT;
        }
        const DrakenVector& v = in->columns[source_idx].view;
        const uint32_t rows = in->num_rows();
        if (v.type == DRAKEN_NULL) return OpResult::NEED_INPUT;   // every row NULL
        if (v.type != DRAKEN_VARIANT) {
            err.code = 1;
            err.msg = "VariantUnnestOperator: source column is not a VARIANT";
            return OpResult::NEED_INPUT;
        }
        const DrakenStringArena* sa = string_arena_of(v);
        if (!st.pool)
            st.pool = std::make_unique<draken::ops::ReadPool>(draken::ops::max_slot_length(&v));

        std::vector<int32_t>          parent;   // parent row per output row
        std::vector<DrakenStringSlot> slots;
        std::vector<uint8_t>          bytes;    // items too long to be held in a slot
        std::vector<uint32_t>         nulls;    // output rows whose item is JSON null

        while (st.row < rows && parent.size() < kVariantUnnestBatchRows &&
               bytes.size() < kVariantUnnestBatchBytes) {
            if (!st.doc) {
                if (!sort_row_valid(v, st.row)) { ++st.row; continue; }
                if (!open_row(sa, v.selection[st.row], st, err)) return OpResult::NEED_INPUT;
            }
            yyjson_val* item = yyjson_arr_iter_next(&st.items);
            if (item == nullptr) { st.doc.reset(); ++st.row; continue; }

            DrakenStringSlot slot;
            if (yyjson_is_null(item)) {
                nulls.push_back(static_cast<uint32_t>(slots.size()));
                str_init_null(&slot);
            } else if (!append_item(item, slot, bytes, err)) {
                return OpResult::NEED_INPUT;
            }
            slots.push_back(slot);
            parent.push_back(static_cast<int32_t>(st.row));
        }

        const bool exhausted = st.row >= rows;
        if (exhausted) st.reset();
        if (parent.empty()) return OpResult::NEED_INPUT;   // only NULLs and empty lists

        const uint32_t n = static_cast<uint32_t>(parent.size());
        CxxColumn target = build_column(slots, bytes, nulls);
        MorselPtr result = replicate_parents(*in, parent, n);
        if (!result) {
            err.code = 1;
            err.msg = "VariantUnnestOperator: row replication failed";
            return OpResult::NEED_INPUT;
        }
        if (drop_source) {
            result->columns[source_idx] = std::move(target);
            result->names[source_idx] = target_name;
        } else {
            result->columns.push_back(std::move(target));
            result->names.push_back(target_name);
        }
        result->state = in->state;
        out = std::move(result);
        return exhausted ? OpResult::EMIT : OpResult::HAVE_MORE;
    }

private:
    // Parse one row's text and point the cursor at its first item.
    static bool open_row(const DrakenStringArena* sa, uint32_t code, VariantUnnestState& st,
                         ErrCtx& err) {
        const DrakenStringSlot* slot = &sa->slots[code];
        yyjson_read_err perr;
        yyjson_doc* raw = st.pool->read(reinterpret_cast<const char*>(str_data(slot, sa->arena)),
                                        str_length(slot), &perr);
        if (raw == nullptr) {
            return data_error(err, std::string("CROSS JOIN UNNEST: a VARIANT value is not valid "
                                               "JSON: ") + perr.msg);
        }
        st.doc = std::make_unique<draken::ops::JDocGuard>(raw);
        yyjson_val* root = yyjson_doc_get_root(raw);
        if (!yyjson_is_arr(root)) {
            // yyjson names a number read raw (kJsonReadFlags) "raw", and a boolean by its value.
            const char* kind = yyjson_is_raw(root)    ? "number"
                               : yyjson_is_bool(root) ? "boolean"
                                                      : yyjson_get_type_desc(root);
            return data_error(err, std::string("CROSS JOIN UNNEST: a VARIANT value is not a JSON "
                                               "list, it is a JSON ") + kind + ".");
        }
        yyjson_arr_iter_init(root, &st.items);
        return true;
    }

    static bool append_item(yyjson_val* item, DrakenStringSlot& slot,
                            std::vector<uint8_t>& bytes, ErrCtx& err) {
        struct MallocGuard {
            char* p = nullptr;
            ~MallocGuard() { std::free(p); }
        } owned;
        const char* text = nullptr;
        size_t len = 0;
        if (!draken::ops::value_text(item, false, text, len, owned.p)) {
            err.code = 1;
            err.msg = "VariantUnnestOperator: could not write a list item as JSON text";
            return false;
        }
        const uint8_t* src = reinterpret_cast<const uint8_t*>(text);
        if (len <= STR_INLINE_MAX) {
            str_init_inline(&slot, src, static_cast<uint32_t>(len));
        } else {
            const size_t off = bytes.size();
            bytes.insert(bytes.end(), src, src + len);
            draken_build_string_slot(&slot, src, static_cast<uint32_t>(len),
                                     static_cast<uint32_t>(off));
        }
        return true;
    }

    static CxxColumn build_column(const std::vector<DrakenStringSlot>& slots,
                                  const std::vector<uint8_t>& bytes,
                                  const std::vector<uint32_t>& nulls) {
        const uint32_t n = static_cast<uint32_t>(slots.size());
        auto* out_slots = static_cast<DrakenStringSlot*>(
            draken_malloc(slots.size() * sizeof(DrakenStringSlot)));
        std::memcpy(out_slots, slots.data(), slots.size() * sizeof(DrakenStringSlot));
        uint8_t* arena = nullptr;
        if (!bytes.empty()) {
            arena = static_cast<uint8_t*>(draken_malloc(bytes.size()));
            std::memcpy(arena, bytes.data(), bytes.size());
        }
        uint8_t* validity = nullptr;
        if (!nulls.empty()) {
            const size_t vbytes = (static_cast<size_t>(n) + 63u) / 64u * 8u;
            validity = static_cast<uint8_t*>(draken_malloc(vbytes));
            std::memset(validity, 0xFF, vbytes);
            for (uint32_t i : nulls) validity[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7u)));
        }
        CxxColumn c;
        emit_dense_string_column(out_slots, n, arena, bytes.size(), validity, DRAKEN_VARIANT, c);
        return c;
    }

    // Repeat the parent columns. A dropped source is taken out first: it holds the whole
    // list, and copying that into every batch only to discard it is quadratic.
    MorselPtr replicate_parents(const CxxMorsel& in, const std::vector<int32_t>& parent,
                                uint32_t n) const {
        CxxMorsel kept;
        for (uint32_t c = 0; c < in.columns.size(); ++c)
            if (!(drop_source && c == source_idx)) kept.columns.push_back(in.columns[c]);
        kept.zero_col_rows = in.num_rows();
        MorselPtr result(cxx_take_c(&kept, parent.data(), n), cxx_morsel_delete);
        if (!result) return result;
        if (drop_source) result->columns.insert(result->columns.begin() + source_idx, CxxColumn{});
        // `names` is decorative mid-pipeline and may arrive empty (see cxx_unnest).
        result->names = in.names;
        result->names.resize(in.columns.size());
        return result;
    }

    static bool data_error(ErrCtx& err, std::string message) {
        static thread_local std::string text;
        text = std::move(message);
        err.code = kErrCodeDataError;
        err.msg = text.c_str();
        return false;
    }
};

}  // namespace opteryx::engine
