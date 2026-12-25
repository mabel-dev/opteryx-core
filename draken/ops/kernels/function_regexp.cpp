// draken/ops/kernels/function_regexp.cpp — the regex functions on tyran.
//
//     draken__tyran_replace(strings, compiled_program)          REGEXP_REPLACE
//     draken__tyran_extract(strings, compiled_program, group)   REGEXP_EXTRACT
//     draken__tyran_count(strings, compiled_program)            REGEXP_COUNT
//
// The binder compiles the constant pattern (and replacement template) into a
// tyran program (a constant VARBINARY) and lowers each function to its
// _TYRAN_* form; a NULL program answers NULL for every row. Each answer is a pure function of a value's bytes, so it runs
// once per live PHYSICAL value and the result keeps the input's shape
// (kernel_preserve_shape) and, when it is a string, the input's type, as draken_replace
// does. No RE2: tyran's runtime half
// is plain C++.
#include <cstdint>
#include <cstring>
#include <string>
#include <vector>

#include "core/buffers.h"
#include "core/string_slot.h"
#include "core/alloc.h"
#include "ops/vec_result.h"
#include "ops/kernels/result_helpers.h"
#include "ops/kernels/error_handling.h"

#include "ops/kernels/tyran_thread_cache.h"

#include "utf8.h"            // utf8nvalid (vendored) — NVARCHAR answers must be text

namespace {

// tyran matches bytes (`.` is one byte), so an answer cut from an NVARCHAR value can
// hold part of a character: it is refused, not returned.
//
// A slice of the value, which is text: only its two ends can be inside a character.
bool slice_cuts_character(const DrakenVector* v, const uint8_t* value, uint32_t value_len,
                          size_t begin, size_t end) {
    if (v->type != DRAKEN_NVARCHAR || begin == end) return false;
    const auto inside = [&](size_t at) { return at < value_len && (value[at] & 0xC0u) == 0x80u; };
    return inside(begin) || inside(end);
}

// A value put together from pieces: ASCII is text, the rest is validated.
bool not_text(const DrakenVector* v, const uint8_t* bytes, size_t len) {
    if (v->type != DRAKEN_NVARCHAR) return false;
    uint8_t high = 0;
    for (size_t i = 0; i < len; ++i) high |= bytes[i];
    if (high < 0x80u) return false;
    const uint8_t* const end = bytes + len;
    while (bytes < end) { // utf8nvalid stops at a NUL
        const size_t left = static_cast<size_t>(end - bytes);
        if (utf8nvalid(reinterpret_cast<const utf8_int8_t*>(bytes), left) != nullptr) return true;
        const void* nul = std::memchr(bytes, 0, left);
        if (nul == nullptr) return false;
        bytes = static_cast<const uint8_t*>(nul) + 1;
    }
    return false;
}

VecResult cut_character_error() {
    return draken_error_sentinel(
        "REGEXP_REPLACE/REGEXP_EXTRACT patterns match bytes, and on this NVARCHAR value the "
        "result would hold part of a multi-byte character (`.` matches one byte). Change the "
        "pattern, or cast the value to VARBINARY to work on its bytes");
}

// A step-tier program's match is the whole value, so when the template is one
// group the answer is a byte range of the value (or the value, unmatched):
// every output slot points into the input's arena and no byte is copied.
VecResult replace_by_slicing(const DrakenVector* v, tyran::Matcher& matcher, uint32_t group) {
    const auto* sa = static_cast<const DrakenStringArena*>(v->data);
    const uint32_t k = v->data_length;
    std::vector<uint8_t> live_buf;
    const uint8_t* live = kernel_live_slots(v, live_buf);
    DrakenStringSlot* slots;
    uint8_t* arena_unused;
    uint8_t* validity_unused;
    uint8_t* block = vecresult_string_block_alloc(k, 0, /*want_validity=*/0,
                                                  &slots, &arena_unused, &validity_unused);
    if (block == nullptr) return draken_error_sentinel("draken__tyran_replace: allocation failed");
    size_t caps[2 * (tyran::kMaxSteps + 1)];
    const uint32_t slot_count = 2 * (group + 1);
    for (uint32_t j = 0u; j < k; ++j) {
        if (live != nullptr && !live[j]) {
            str_init_null(&slots[j]);   // no valid row reads it
            continue;
        }
        const DrakenStringSlot* slot = &sa->slots[j];
        const uint8_t* src = str_data(slot, sa->arena);
        const uint8_t* bytes = src;
        uint32_t len = str_length(slot);
        if (matcher.find(src, len, 0, caps, slot_count)) {
            bytes = src + caps[2 * group];
            if (slice_cuts_character(v, src, len, caps[2 * group], caps[2 * group + 1])) {
                draken_free(block);
                return cut_character_error();
            }
            len = static_cast<uint32_t>(caps[2 * group + 1] - caps[2 * group]);
        }
        if (len <= STR_INLINE_MAX)
            str_init_inline(&slots[j], bytes, len);
        else
            str_init_extern(&slots[j], bytes, len, kernel_lender_offset(v, bytes));
    }
    VecResult r = vecresult_from_string_block(block, k, 0, /*has_validity=*/0, v->type);
    kernel_borrow_input_arena(r, v, 0);
    try {
        kernel_preserve_shape(r, v);
    } catch (...) {
        draken_free(block);
        return draken_error_sentinel("draken__tyran_replace: allocation failed");
    }
    return r;
}

// The most scratch REGEXP_REPLACE keeps on a thread between batches.
constexpr size_t kScratchKept = size_t{16} << 20;

// The compiled program operand, as this thread keeps it decoded across calls
// (tyran_thread_cache.h). nullptr when it is missing or malformed (plan/kernel
// drift: the binder produced it), or compiled for matching only.
draken_tyran::Compiled* thread_program(const DrakenVector* pv) {
    if (pv->length == 0) return nullptr;
    const auto* pa = static_cast<const DrakenStringArena*>(pv->data);
    const DrakenStringSlot* pslot = &pa->slots[pv->selection[0]];
    draken_tyran::Compiled* c = draken_tyran::thread_program(
        reinterpret_cast<const uint8_t*>(str_data(pslot, pa->arena)), str_length(pslot));
    return c != nullptr && c->matcher != nullptr ? c : nullptr;
}

bool program_is_null(const DrakenVector* pv) {
    return pv->length != 0 && kernel_row_is_null(pv, 0);
}

// NULL for every row of `v`, in `v`'s shape.
VecResult all_null(const DrakenVector* v, DrakenType type) {
    const uint32_t k = v->data_length;
    VecResult r{};
    if (type == DRAKEN_INT64) {
        const size_t bytes = (k > 0u ? k : 1u) * sizeof(int64_t);
        r.data = draken_malloc(bytes);
        if (r.data == nullptr) return draken_error_sentinel("tyran kernel: allocation failed");
        std::memset(r.data, 0, bytes);
        r.type = type;
        r.ts_unit = 0xFFu;
    } else {
        DrakenStringSlot* slots;
        uint8_t* arena_unused;
        uint8_t* validity_unused;
        uint8_t* block = vecresult_string_block_alloc(k, 0, /*want_validity=*/0,
                                                      &slots, &arena_unused, &validity_unused);
        if (block == nullptr) return draken_error_sentinel("tyran kernel: allocation failed");
        for (uint32_t j = 0u; j < k; ++j) str_init_null(&slots[j]);
        r = vecresult_from_string_block(block, k, 0, /*has_validity=*/0, type);
    }
    try {
        kernel_preserve_shape(r, v);
        const std::vector<uint8_t> every(k > 0u ? k : 1u, 1u);
        kernel_null_bad_rows(r, v, every.data());
    } catch (...) {
        if (r.owns_selection) draken_free(const_cast<uint32_t*>(r.selection));
        if (r.validity != nullptr) draken_free(r.validity);
        draken_free(r.data);
        return draken_error_sentinel("tyran kernel: allocation failed");
    }
    return r;
}

} // namespace

extern "C" {

VecResult draken__tyran_replace(void* /*ctx*/, const DrakenVector* const* args, uint32_t nargs) {
    if (nargs != 2) return draken_error_sentinel("draken__tyran_replace: expected 2 arguments");
    const DrakenVector* v = args[0];
    if (program_is_null(args[1])) return all_null(v, v->type);
    uint8_t* block = nullptr;
    draken_tyran::Compiled* compiled = nullptr;
    try {
        compiled = thread_program(args[1]);
        if (compiled == nullptr || !compiled->program.has_template)
            return draken_error_sentinel("draken__tyran_replace: compiled program is invalid");
        const tyran::Program& program = compiled->program;
        tyran::Matcher& matcher = *compiled->matcher;
        if (program.tier == tyran::Tier::kSteps && program.segments.size() == 1 &&
            program.segments[0].group != tyran::kLiteralSegment)
            return replace_by_slicing(v, matcher, program.segments[0].group);

        const auto* sa = static_cast<const DrakenStringArena*>(v->data);
        const uint32_t k = v->data_length;
        std::vector<uint8_t> live_buf;
        const uint8_t* live = kernel_live_slots(v, live_buf);

        DrakenStringSlot* slots;
        uint8_t* arena_unused;
        uint8_t* validity_unused;
        block = vecresult_string_block_alloc(k, 0, /*want_validity=*/0,
                                             &slots, &arena_unused, &validity_unused);
        if (block == nullptr)
            return draken_error_sentinel("draken__tyran_replace: allocation failed");

        // `replaced` holds the long changed values, end to end. A long value with no
        // match keeps its place in the input's arena, and is listed in `kept`.
        static thread_local std::string replaced;   // reused, so a batch does not regrow it
        replaced.clear();
        std::vector<uint32_t> kept;
        size_t kept_len = 0;
        for (uint32_t j = 0u; j < k; ++j) {
            if (live != nullptr && !live[j]) {
                str_init_null(&slots[j]);   // no valid row reads it
                continue;
            }
            const uint8_t* bytes = str_data(&sa->slots[j], sa->arena);
            size_t len = str_length(&sa->slots[j]);
            const size_t before = replaced.size();
            if (!matcher.replace_all(bytes, len, replaced)) {
                if (len <= STR_INLINE_MAX) {
                    str_init_inline(&slots[j], bytes, static_cast<uint32_t>(len));
                } else {
                    str_init_extern(&slots[j], bytes, static_cast<uint32_t>(len),
                                    kernel_lender_offset(v, bytes));
                    kept.push_back(j);
                    kept_len += len;
                }
                continue;
            }
            bytes = reinterpret_cast<const uint8_t*>(replaced.data()) + before;
            len = replaced.size() - before;
            if (not_text(v, bytes, len)) {
                draken_free(block);
                return cut_character_error();
            }
            if (len <= STR_INLINE_MAX) {
                str_init_inline(&slots[j], bytes, static_cast<uint32_t>(len));
                replaced.resize(before);
            } else if (replaced.size() > 0xFFFFFFFFull) {
                draken_free(block);
                return draken_error_sentinel("draken__tyran_replace: results exceed 4 GiB in one batch");
            } else {
                str_init_extern(&slots[j], bytes, static_cast<uint32_t>(len),
                                static_cast<uint32_t>(before));
            }
        }

        // A result has one arena: the input's when nothing long changed, else its own,
        // which the kept values are copied into.
        uint8_t* arena = nullptr;
        const size_t arena_len = replaced.empty() ? 0 : replaced.size() + kept_len;
        if (arena_len > 0xFFFFFFFFull) {
            draken_free(block);
            return draken_error_sentinel("draken__tyran_replace: results exceed 4 GiB in one batch");
        }
        if (arena_len != 0) {
            arena = static_cast<uint8_t*>(draken_malloc(arena_len));
            if (arena == nullptr) throw std::bad_alloc();
            std::memcpy(arena, replaced.data(), replaced.size());
            size_t at = replaced.size();
            for (const uint32_t j : kept) {
                const uint32_t len = str_length(&slots[j]);
                std::memcpy(arena + at, sa->arena + slots[j].ext.arena_offset, len);
                slots[j].ext.arena_offset = static_cast<uint32_t>(at);
                at += len;
            }
        }
        if (replaced.capacity() > kScratchKept) std::string().swap(replaced);
        VecResult r = vecresult_from_string_block(block, k, 0, /*has_validity=*/0, v->type);
        if (arena != nullptr) {
            auto* out = static_cast<DrakenStringArena*>(r.data);
            out->arena = r.arena = arena;
            out->arena_used = out->arena_cap = arena_len;
        } else if (!kept.empty()) {
            kernel_borrow_input_arena(r, v, 0);
        }
        // carries the input's selection and per-row nulls
        try {
            kernel_preserve_shape(r, v);
        } catch (...) {
            if (r.validity != nullptr) draken_free(r.validity);
            if (arena != nullptr) draken_free(arena);
            throw;
        }
        return r;
    } catch (...) {
        if (compiled != nullptr) draken_tyran::forget(compiled);
        if (block != nullptr) draken_free(block);
        return draken_error_sentinel("draken__tyran_replace: allocation failed");
    }
}

// The first match's `group`, as a slice of the value (nothing is copied). NULL
// when there is no match, or when the match did not use the group.
VecResult draken__tyran_extract(void* /*ctx*/, const DrakenVector* const* args, uint32_t nargs) {
    if (nargs != 3) return draken_error_sentinel("draken__tyran_extract: expected 3 arguments");
    const DrakenVector* v = args[0];
    const DrakenVector* gv = args[2];
    if (gv->type != DRAKEN_INT64 || gv->length == 0 || !draken_is_constant(gv))
        return draken_error_sentinel("draken__tyran_extract: group must be a constant INT64");
    if (program_is_null(args[1])) return all_null(v, v->type);
    uint8_t* block = nullptr;
    draken_tyran::Compiled* compiled = nullptr;
    try {
        compiled = thread_program(args[1]);
        if (compiled == nullptr)
            return draken_error_sentinel("draken__tyran_extract: compiled program is invalid");
        const tyran::Program& program = compiled->program;
        const int64_t group = static_cast<const int64_t*>(gv->data)[gv->selection[0]];
        if (group < 0 || group > static_cast<int64_t>(program.group_count))
            return draken_error_sentinel("draken__tyran_extract: group out of range");
        tyran::Matcher& matcher = *compiled->matcher;
        const uint32_t g = static_cast<uint32_t>(group);
        const auto* sa = static_cast<const DrakenStringArena*>(v->data);
        const uint32_t k = v->data_length;
        std::vector<uint8_t> live_buf;
        const uint8_t* live = kernel_live_slots(v, live_buf);
        std::vector<uint8_t> missing(k > 0u ? k : 1u, 0u);
        std::vector<size_t> caps(2 * (static_cast<size_t>(g) + 1));
        bool any_missing = false;

        DrakenStringSlot* slots;
        uint8_t* arena_unused;
        uint8_t* validity_unused;
        block = vecresult_string_block_alloc(k, 0, /*want_validity=*/0,
                                             &slots, &arena_unused, &validity_unused);
        if (block == nullptr) return draken_error_sentinel("draken__tyran_extract: allocation failed");
        for (uint32_t j = 0u; j < k; ++j) {
            const DrakenStringSlot* slot = &sa->slots[j];
            const uint8_t* src = str_data(slot, sa->arena);
            if ((live != nullptr && !live[j]) ||
                !matcher.find(src, str_length(slot), 0, caps.data(), static_cast<uint32_t>(caps.size())) ||
                caps[2 * g] == tyran::kNoPosition) {
                str_init_null(&slots[j]);
                missing[j] = 1u;
                any_missing = true;
                continue;
            }
            const uint8_t* bytes = src + caps[2 * g];
            const uint32_t len = static_cast<uint32_t>(caps[2 * g + 1] - caps[2 * g]);
            if (slice_cuts_character(v, src, str_length(slot), caps[2 * g], caps[2 * g + 1])) {
                draken_free(block);
                return cut_character_error();
            }
            if (len <= STR_INLINE_MAX)
                str_init_inline(&slots[j], bytes, len);
            else
                str_init_extern(&slots[j], bytes, len, kernel_lender_offset(v, bytes));
        }
        VecResult r = vecresult_from_string_block(block, k, 0, /*has_validity=*/0, v->type);
        block = nullptr; // r owns it now
        kernel_borrow_input_arena(r, v, 0);
        try {
            kernel_preserve_shape(r, v);
            if (any_missing) kernel_null_bad_rows(r, v, missing.data());
        } catch (...) {
            if (r.validity != nullptr) draken_free(r.validity);
            draken_free(r.data);
            return draken_error_sentinel("draken__tyran_extract: allocation failed");
        }
        return r;
    } catch (...) {
        if (compiled != nullptr) draken_tyran::forget(compiled);
        if (block != nullptr) draken_free(block);
        return draken_error_sentinel("draken__tyran_extract: allocation failed");
    }
}

// The number of non-overlapping matches: the replacements REGEXP_REPLACE makes.
VecResult draken__tyran_count(void* /*ctx*/, const DrakenVector* const* args, uint32_t nargs) {
    if (nargs != 2) return draken_error_sentinel("draken__tyran_count: expected 2 arguments");
    const DrakenVector* v = args[0];
    if (program_is_null(args[1])) return all_null(v, DRAKEN_INT64);
    int64_t* out = nullptr;
    draken_tyran::Compiled* compiled = nullptr;
    try {
        compiled = thread_program(args[1]);
        if (compiled == nullptr)
            return draken_error_sentinel("draken__tyran_count: compiled program is invalid");
        tyran::Matcher& matcher = *compiled->matcher;
        const auto* sa = static_cast<const DrakenStringArena*>(v->data);
        const uint32_t k = v->data_length;
        std::vector<uint8_t> live_buf;
        const uint8_t* live = kernel_live_slots(v, live_buf);
        out = static_cast<int64_t*>(draken_malloc((k > 0u ? k : 1u) * sizeof(int64_t)));
        if (out == nullptr) return draken_error_sentinel("draken__tyran_count: allocation failed");
        for (uint32_t j = 0u; j < k; ++j) {
            const DrakenStringSlot* slot = &sa->slots[j];
            out[j] = (live != nullptr && !live[j])
                         ? 0 // no valid row reads it
                         : static_cast<int64_t>(matcher.count(str_data(slot, sa->arena), str_length(slot)));
        }
        VecResult r;
        r.data = out;
        r.type = DRAKEN_INT64;
        r.validity_embedded = 0u;
        r.ts_unit = 0xFFu;
        kernel_preserve_shape(r, v); // carries the input's selection and per-row nulls
        return r;
    } catch (...) {
        if (compiled != nullptr) draken_tyran::forget(compiled);
        if (out != nullptr) draken_free(out);
        return draken_error_sentinel("draken__tyran_count: allocation failed");
    }
}

}  // extern "C"
