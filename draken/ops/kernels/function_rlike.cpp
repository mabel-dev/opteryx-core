// draken/ops/kernels/function_rlike.cpp — RLIKE/NOT RLIKE as a genuine
// draken-native kernel.
//
// The pattern operand is ALWAYS a tyran program (tyran/include/tyran/program.h)
// compiled at plan time for matching only (tyran::compile_for_match). Its tier
// picks the walk: a literal program, a byte-DFA table, or tyran's matcher. This
// kernel never sees raw regex text and has zero RE2 dependency, so it compiles
// cleanly into both the opteryx_core and standalone rugo wheels, and runs
// with no Python involved at all, satisfying .claude/CLAUDE.md §1/§2's
// "Draken must be able to execute without Python" for this feature.
//
// Signature is the design's func_fn_t (Phase 9a-fn):
//     VecResult fn(void* ctx, const DrakenVector* const* args, uint32_t nargs)
// Dispatched directly from the nogil DV* VM (BC_FUNCTION's C-native arm) —
// no Python, no nanobind, no GIL. Ctx is a binary_op_ctx (kernel_context.h),
// reused from draken_like: op_code bit0 = negate (RLike vs NotRLike).

#include <cstdint>
#include <cstring>
#include <string>
#include <vector>

#include "core/buffers.h"
#include "core/string_slot.h"
#include "core/alloc.h"
#include "core/vector_alloc.h"     // draken_identity_sel
#include "ops/vec_result.h"
#include "ops/kernels/result_helpers.h"
#include "ops/kernels/kernel_context.h"  // binary_op_ctx
#include "ops/kernels/error_handling.h"
#include "tyran/table_walk.h"           // tyran::table::match_all — shared byte-DFA walk
#include "ops/kernels/compressed_helpers.h"   // kernel_pred_compressed, kernel_live_slots

#include "tyran/matcher.h"
#include "tyran/program.h"

namespace {

inline bool rk_row_valid(const DrakenVector* v, uint32_t row) {
    return v->validity == nullptr || ((v->validity[row >> 3] >> (row & 7)) & 1u);
}

// Every row through the matcher the blob selected: the table walk, the literal
// program, or tyran's matcher when `general` is set. Same row/emit contract as
// tyran::table::match_all.
template <class Row, class Emit>
inline void rk_match_all(const tyran::table::DfaProgram* dfa,
                         const tyran::literal_program::LikeProgram* literal,
                         tyran::Matcher* general, uint32_t n, Row&& row, Emit&& emit) {
    if (general == nullptr && literal == nullptr) {
        tyran::table::match_all(dfa, n, row, emit);
        return;
    }
    for (uint32_t i = 0; i < n; ++i) {
        const uint8_t* s;
        uint32_t len;
        if (!row(i, &s, &len)) continue;
        emit(i, literal != nullptr ? tyran::literal_program::match(literal, s, len)
                                   : (general->is_match(s, len) ? 1 : 0));
    }
}

}  // namespace

extern "C" {

VecResult draken_rlike(void* ctx, const DrakenVector* const* args, uint32_t nargs) {
    if (nargs != 2)
        return draken_error_sentinel("draken_rlike: expected 2 arguments");
    if (ctx == nullptr)
        return draken_error_sentinel("draken_rlike: missing bind-time ctx (mode)");
    const int mode = static_cast<const binary_op_ctx*>(ctx)->op_code;
    const bool negate = (mode & 1) != 0;

    const DrakenVector* v = args[0];
    const DrakenVector* p = args[1];
    if (v->type != DRAKEN_VARCHAR && v->type != DRAKEN_NVARCHAR && v->type != DRAKEN_VARBINARY &&
        v->type != DRAKEN_NULL)
        return draken_error_sentinel("draken_rlike: string operand required");
    if (p->type != DRAKEN_VARBINARY)
        return draken_error_sentinel("draken_rlike: pattern operand must be a compiled tyran program");
    if (!draken_is_constant(p))
        return draken_error_sentinel("draken_rlike: pattern must be a single compiled value");

    const uint32_t n = v->length;
    const size_t nb = (static_cast<size_t>(n) + 7) / 8;
    const size_t nb_alloc = nb > 0 ? nb : 1;

    // NULL subject or pattern -> every row NULL (SQL comparison-with-NULL semantics).
    if (v->type == DRAKEN_NULL || (p->validity != nullptr && !rk_row_valid(p, 0))) {
        auto* out = static_cast<uint8_t*>(draken_malloc(nb_alloc));
        if (out == nullptr) return draken_error_sentinel("allocation failed");
        std::memset(out, 0, nb_alloc);
        auto* validity = static_cast<uint8_t*>(draken_malloc(nb_alloc));
        if (validity == nullptr) { draken_free(out); return draken_error_sentinel("allocation failed"); }
        std::memset(validity, 0x00, nb_alloc);
        VecResult r{};
        r.data = out;
        r.validity = validity;
        r.selection = draken_identity_sel(n);
        r.owns_selection = false;
        r.data_length = n;
        r.length = n;
        r.type = DRAKEN_BOOL;
        r.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
        return r;
    }

    const auto* vsa = static_cast<const DrakenStringArena*>(v->data);
    const auto* psa = static_cast<const DrakenStringArena*>(p->data);
    const DrakenStringSlot* pslot = &psa->slots[p->selection[0]];
    const uint8_t* blob = reinterpret_cast<const uint8_t*>(str_data(pslot, psa->arena));
    const size_t blob_len = str_length(pslot);

    // The program is plan-time-produced; decode it ONCE —
    // a failure means compiler/kernel format drift, not bad user input, so fail
    // loud rather than guess — then walk the decoded program per value.
    tyran::table::DfaProgram dfa{};
    tyran::literal_program::LikeProgram literal_prog{};
    const tyran::literal_program::LikeProgram* literal = nullptr;
    tyran::Program program;
    std::vector<tyran::Matcher> matchers;   // empty, or the one tyran matcher
    try {
        std::string error;
        if (!tyran::decode(blob, blob_len, program, error))
            return draken_error_sentinel("draken_rlike: malformed compiled tyran program");
        // The match-only tiers run their walker directly, as LIKE does.
        const auto* walk = reinterpret_cast<const uint8_t*>(program.walk.data());
        if (program.tier == tyran::Tier::kTable) {
            if (!tyran::table::decode(walk, program.walk.size(), &dfa))
                return draken_error_sentinel("draken_rlike: malformed compiled tyran program");
        } else if (program.tier == tyran::Tier::kLiteralProgram) {
            if (!tyran::literal_program::decode(walk, program.walk.size(), &literal_prog))
                return draken_error_sentinel("draken_rlike: malformed compiled tyran program");
            literal = &literal_prog;
        } else {
            matchers.emplace_back(program);
        }
    } catch (...) {
        return draken_error_sentinel("allocation failed");
    }
    tyran::Matcher* general = matchers.empty() ? nullptr : matchers.data();

    // Compressed subject: match each live value once (one batch walk over the
    // live slots — match_all may interleave them), scatter the verdicts.
    if (draken_is_compressed(v)) {
        try {
            const uint32_t k = v->data_length;
            std::vector<uint8_t> live;
            const uint8_t* lv = kernel_live_slots(v, live);
            std::vector<uint8_t> hit(k > 0u ? k : 1u, 0);
            rk_match_all(&dfa, literal, general, k,
                [&](uint32_t j, const uint8_t** s, uint32_t* len) -> bool {
                    if (lv != nullptr && !lv[j]) return false;
                    const DrakenStringSlot* vs = &vsa->slots[j];
                    *s = reinterpret_cast<const uint8_t*>(str_data(vs, vsa->arena));
                    *len = str_length(vs);
                    return true;
                },
                [&](uint32_t j, int m) { hit[j] = static_cast<uint8_t>(m); });
            return kernel_pred_compressed(v, [&](uint32_t j) -> bool { return (hit[j] != 0) != negate; });
        } catch (...) {
            return draken_error_sentinel("allocation failed");
        }
    }

    auto* out = static_cast<uint8_t*>(draken_malloc(nb_alloc));
    if (out == nullptr) return draken_error_sentinel("allocation failed");
    std::memset(out, 0, nb_alloc);
    uint8_t* validity = nullptr;
    if (v->validity != nullptr) {
        validity = static_cast<uint8_t*>(draken_malloc(nb_alloc));
        if (validity == nullptr) { draken_free(out); return draken_error_sentinel("allocation failed"); }
        std::memset(validity, 0xFF, nb_alloc);
    }

    try {
    rk_match_all(&dfa, literal, general, n,
        [&](uint32_t i, const uint8_t** s, uint32_t* len) -> bool {
            if (!rk_row_valid(v, i)) {
                validity[i >> 3] &= static_cast<uint8_t>(~(1u << (i & 7)));
                return false;
            }
            const DrakenStringSlot* vs = &vsa->slots[v->selection[i]];
            *s = reinterpret_cast<const uint8_t*>(str_data(vs, vsa->arena));
            *len = str_length(vs);
            return true;
        },
        [&](uint32_t i, int m) {
            if ((m != 0) != negate) out[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
        });
    } catch (...) {   // tyran's matcher grows its scratch memory as it runs
        draken_free(out);
        if (validity != nullptr) draken_free(validity);
        return draken_error_sentinel("allocation failed");
    }

    VecResult r{};
    r.data = out;
    r.validity = validity;
    r.selection = draken_identity_sel(n);
    r.owns_selection = false;
    r.data_length = n;
    r.length = n;
    r.type = DRAKEN_BOOL;
    r.flags = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
    return r;
}

}  // extern "C"
