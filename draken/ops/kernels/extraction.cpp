#include "ops/kernels/extraction_kernels.h"
#include "ops/kernels/error_handling.h"
#include "ops/kernels/result_helpers.h"
#include "core/vector_alloc.h"                // draken_identity_sel
#include "ops/json_extract.h"
#include "ops/string_subscript.h"
#include "ops/array_subscript.h"

/**
 * BC_EXTRACTION kernels.
 *
 * The row loops live in draken/ops/{json_extract,string_subscript,array_subscript}.h
 * — these entry points only translate the C ABI (ctx in, VecResult out) and
 * consolidate the produced component buffers.
 *
 * All bind-time parameters (navigation path, subscript index) arrive in
 * extraction_ctx, so no kernel here pops a key operand. For JSON sub-ops the ctx
 * path is ALREADY an RFC 6901 pointer (converted once in
 * kernel_alloc_extraction_ctx).
 *
 * That leaves the ABI's second operand slot free, and BC_EXTR_MAP_ARRAY uses it to
 * receive the ARRAY's CHILD vector — which hangs off the VectorOwner and is not
 * reachable from the parent DrakenVector (BC_C_NATIVE_CHILD; see
 * draken_array_map_access). Every other sub-op is handed NULL there and ignores it.
 *
 * Errors — invalid JSON, unsupported operand type, OOM — surface as
 * draken_error_sentinel (data == nullptr). No silent nulls, no fallback.
 */

namespace {

// Sub-op codes; mirror BCExtractionOpCode in compiled_expression.pxd.
// Kept in sync with kernel_alloc_extraction_ctx's JSON test in kernel_registry.cpp.
constexpr int32_t kExtrMapArray = 2;
constexpr int32_t kExtrJsonPtr = 3;
constexpr int32_t kExtrJsonKey = 4;

inline bool is_string_family(DrakenType t) {
    return t == DRAKEN_VARCHAR || t == DRAKEN_NVARCHAR || t == DRAKEN_VARBINARY;
}

// Consolidate a produced StringRows into the single owned block a string
// DrakenVector requires. CONSUMES the buffers (freed inside, success or failure).
inline VecResult finalize(draken::ops::StringRows& r) {
    const VecResult v = vecresult_from_string_buffers(r.slots, r.arena, r.arena_len,
                                                      r.validity, r.length, r.type);
    r.slots = nullptr; r.arena = nullptr; r.validity = nullptr;   // consumed: sr_free is now a no-op
    return v;
}

// Free a string result this file built: its block, and the separate validity and
// codes a compressed result carries (finish_values).
inline void discard(VecResult& r) {
    if (r.data == nullptr) return;
    draken_free(r.data);
    if (!r.validity_embedded) draken_free(r.validity);
    if (r.owns_selection) draken_free(const_cast<uint32_t*>(r.selection));
    r = VecResult{};
}

// A COMPRESSED operand's value array as a vector of its own: identity selection over
// the data_length values, and a validity that marks only the LIVE values
// (kernel_live_slots), so a value no valid row reads is never parsed.
struct ValuesView {
    DrakenVector         view;
    std::vector<uint8_t> live;
    std::vector<uint8_t> live_bits;
    const uint8_t*       lv;

    explicit ValuesView(const DrakenVector* in) : view(*in), lv(kernel_live_slots(in, live)) {
        const uint32_t k = in->data_length;
        view.selection   = draken_identity_sel(k);
        view.length      = k;
        view.data_length = k;
        view.flags       = DRAKEN_SEL_IDENTITY | DRAKEN_SEL_PERMUTATION;
        view.validity    = nullptr;
        if (lv != nullptr) {
            live_bits.assign(draken::ops::sr_validity_bytes(k), 0u);
            for (uint32_t j = 0u; j < k; ++j)
                if (lv[j]) live_bits[j >> 3] |= static_cast<uint8_t>(1u << (j & 7u));
            view.validity = live_bits.data();
        }
    }
};

// Rows produced over a ValuesView -> a result that keeps the operand's encoding. A
// value the producer answered NULL (absent path, index past the end) nulls every row
// reading it (kernel_null_bad_rows). CONSUMES `rows`.
inline VecResult finish_values(const DrakenVector* in, const uint8_t* lv,
                               draken::ops::StringRows& rows) {
    const uint32_t k = in->data_length;
    // Values the producer answered NULL (dead values are never read by a valid row).
    std::vector<uint8_t> bad;
    if (rows.validity != nullptr) {
        bad.assign(k > 0u ? k : 1u, 0u);
        for (uint32_t j = 0u; j < k; ++j)
            if (((rows.validity[j >> 3] >> (j & 7u)) & 1u) == 0u && (lv == nullptr || lv[j]))
                bad[j] = 1u;
    }
    VecResult r = finalize(rows);
    if (r.data == nullptr) return r;
    try {
        r.validity = nullptr;           // per-row validity: a SEPARATE buffer, so a
        r.validity_embedded = 0u;       // throw below frees whatever was allocated
        kernel_preserve_shape(r, in);
        if (!bad.empty()) kernel_null_bad_rows(r, in, bad.data());
    } catch (...) {
        discard(r);
        throw;
    }
    return r;
}

// Run a row producer over a COMPRESSED operand's value array — once per value — and
// keep the operand's encoding. Returns false — and nothing is owned — if the producer
// throws: the caller then runs its row loop, which raises the same error with the
// failing ROW's number (the error contract).
template <typename Produce>
inline bool extract_compressed(const DrakenVector* in, Produce&& produce, VecResult* out) {
    const ValuesView vv(in);
    draken::ops::StringRows rows;
    try {
        rows = produce(&vv.view);
    } catch (...) {
        return false;
    }
    *out = finish_values(in, vv.lv, rows);
    return true;
}

}  // namespace

extern "C" {

// `str[i]` — character subscript. Index in ctx->index.
VecResult draken_map_access_string(void* ctx, const DrakenVector* vector, const DrakenVector*) {
    DRAKEN_KERNEL_TRY({
        auto* c = static_cast<const extraction_ctx*>(ctx);
        if (!c || !vector)
            return draken_error_sentinel("draken_map_access_string: null ctx or operand");
        if (!is_string_family(vector->type))
            return draken_error_sentinel(
                "draken_map_access_string: operand must be VARCHAR/NVARCHAR/VARBINARY");
        if (draken_is_compressed(vector)) {
            VecResult r;
            if (extract_compressed(vector, [c](const DrakenVector* view) {
                    return draken::ops::char_subscript_rows(view, c->index);
                }, &r))
                return r;
        }
        auto rows = draken::ops::char_subscript_rows(vector, c->index);
        return finalize(rows);
    });
}

// `arr[i]` — element subscript on DRAKEN_ARRAY. Index in ctx->index.
//
// The ARRAY child vector hangs off the VectorOwner (vector_owner.h), not off
// DrakenVector, so it cannot be reached from the parent operand alone. It arrives
// in the ABI's second slot instead: BC_EXTR_MAP_ARRAY binds no key operand (the
// index is a bind-time constant in ctx), so the VM reuses that slot to hand over
// the child it resolved from the morsel's column owner — the BC_C_NATIVE_CHILD
// mechanism the ARRAY→VARCHAR cast and SORT already use. Hence `child`, not `key`.
//
// The result's type is the CHILD's type, so unlike every other kernel in this file
// this one is not string-only; array_subscript.h dispatches the element type.
VecResult draken_array_map_access(void* ctx, const DrakenVector* vector,
                                  const DrakenVector* child) {
    DRAKEN_KERNEL_TRY({
        auto* c = static_cast<const extraction_ctx*>(ctx);
        if (!c || !vector)
            return draken_error_sentinel("draken_array_map_access: null ctx or operand");
        if (vector->type != DRAKEN_ARRAY)
            return draken_error_sentinel("draken_array_map_access: operand must be ARRAY");
        if (c->sub_op_code != kExtrMapArray)
            return draken_error_sentinel("draken_array_map_access: unexpected sub-op code");
        if (!child)
            return draken_error_sentinel(
                "draken_array_map_access: no child vector — the array operand must be a "
                "column the VM can resolve a child from (the compiler projects a computed "
                "array into one first)");

        const int64_t idx = c->index;
        switch (child->type) {
            case DRAKEN_BOOL:
                return draken::ops::array_subscript_bool(vector, child, idx);
            case DRAKEN_INT8:
                return draken::ops::array_subscript_fixed<int8_t>(vector, child, idx, DRAKEN_INT8);
            case DRAKEN_INT16:
                return draken::ops::array_subscript_fixed<int16_t>(vector, child, idx, DRAKEN_INT16);
            case DRAKEN_INT32:
                return draken::ops::array_subscript_fixed<int32_t>(vector, child, idx, DRAKEN_INT32);
            case DRAKEN_DATE32:
                return draken::ops::array_subscript_fixed<int32_t>(vector, child, idx, DRAKEN_DATE32);
            case DRAKEN_UINT8:
                return draken::ops::array_subscript_fixed<uint8_t>(vector, child, idx, DRAKEN_UINT8);
            case DRAKEN_UINT16:
                return draken::ops::array_subscript_fixed<uint16_t>(vector, child, idx, DRAKEN_UINT16);
            case DRAKEN_UINT32:
                return draken::ops::array_subscript_fixed<uint32_t>(vector, child, idx, DRAKEN_UINT32);
            case DRAKEN_UINT64:
                return draken::ops::array_subscript_fixed<uint64_t>(vector, child, idx, DRAKEN_UINT64);
            case DRAKEN_INT64:
                return draken::ops::array_subscript_fixed<int64_t>(vector, child, idx, DRAKEN_INT64);
            case DRAKEN_FLOAT32:
                return draken::ops::array_subscript_fixed<float>(vector, child, idx, DRAKEN_FLOAT32);
            case DRAKEN_FLOAT64:
                return draken::ops::array_subscript_fixed<double>(vector, child, idx, DRAKEN_FLOAT64);
            // Descriptor-carrying types. A subscript COPIES the element, it does not
            // interpret it, so the raw payload is the whole answer: the VM's model is
            // raw-domain for DECIMAL/TIMESTAMP/TIME, and the plan-declared scale/unit
            // is re-attached at the ExprProject boundary (compiler.py _add_computed),
            // never recovered from the vector. Passing the raw value through is
            // therefore correct — the same contract every other raw-domain kernel has.
            case DRAKEN_DECIMAL:
                return draken::ops::array_subscript_fixed<int64_t>(vector, child, idx, DRAKEN_DECIMAL);
            case DRAKEN_TIMESTAMP64:
                return draken::ops::array_subscript_fixed<int64_t>(vector, child, idx,
                                                                   DRAKEN_TIMESTAMP64);
            case DRAKEN_TIME64:
                return draken::ops::array_subscript_fixed<int64_t>(vector, child, idx, DRAKEN_TIME64);
            case DRAKEN_TIME32:
                return draken::ops::array_subscript_fixed<int32_t>(vector, child, idx, DRAKEN_TIME32);
            case DRAKEN_VARCHAR:
            case DRAKEN_NVARCHAR:
            case DRAKEN_VARBINARY:
            case DRAKEN_VARIANT: {
                // VARIANT is German-string storage too (JSON text), so it takes the
                // same row loop — this is what makes JSONB_OBJECT_KEYS(x)[0] work.
                auto rows = draken::ops::array_subscript_rows(vector, child, idx);
                return finalize(rows);
            }
            case DRAKEN_DECIMAL128:
                // int128-backed; mirrors the explicit refusal the other kernels give
                // it rather than silently truncating to 64 bits.
                return draken_error_sentinel(
                    "draken_array_map_access: DECIMAL128 (precision > 18) ARRAY elements "
                    "are not supported by this kernel");
            default:
                // VECTOR_FP16 elements are dimension-width, not fixed-width, so a
                // per-element copy has no single stride to use — fail loud rather
                // than answer with a stripped or misread value.
                return draken_error_sentinel_fmt(
                    "draken_array_map_access: unsupported ARRAY element type %d",
                    (int)child->type);
        }
    });
}

// `->` (VARIANT) and `->>` (NVARCHAR). Path in ctx, already an RFC 6901 pointer.
VecResult draken_json_extract(void* ctx, const DrakenVector* json_vec, const DrakenVector*) {
    DRAKEN_KERNEL_TRY({
        auto* c = static_cast<const extraction_ctx*>(ctx);
        if (!c || !json_vec)
            return draken_error_sentinel("draken_json_extract: null ctx or operand");
        // VARIANT is accepted so chains compose: (x -> 'a') -> 'b'.
        if (!is_string_family(json_vec->type) && json_vec->type != DRAKEN_VARIANT)
            return draken_error_sentinel(
                "draken_json_extract: operand must be a string-family or VARIANT vector");
        if (c->sub_op_code != kExtrJsonPtr && c->sub_op_code != kExtrJsonKey)
            return draken_error_sentinel("draken_json_extract: unexpected sub-op code");

        const bool text_mode = (c->sub_op_code == kExtrJsonKey);
        // The path arrives fully resolved (tokens, escapes applied, indices parsed)
        // from kernel_alloc_extraction_ctx — this only points the loop at it.
        draken::ops::JsonNav nav;
        nav.tokens  = reinterpret_cast<const draken::ops::JsonPtrToken*>(
                          extraction_ctx_tokens(c));
        nav.ntokens = c->ntokens;
        nav.blob    = extraction_ctx_blob(c);
        const char* const fn_name = text_mode ? "vector_json_extract_text" : "vector_json_extract";
        if (draken_is_compressed(json_vec)) {
            VecResult r;
            if (extract_compressed(json_vec, [&](const DrakenVector* view) {
                    return draken::ops::extract_rows(view, nav, text_mode, fn_name);
                }, &r))
                return r;
        }
        auto rows = draken::ops::extract_rows(json_vec, nav, text_mode, fn_name);
        return finalize(rows);
    });
}

// N `->`/`->>` extractions over ONE parse per row (sibling-extraction fusion).
//
// NOT a VM kernel — it does not take or return the kernel_fn_t shape and is not in
// the registry. It backs a physical operator (JsonExtractMultiOperator), because a
// VM instruction pops one operand and pushes one result, while this produces N
// columns from one. The compiler emits it when it finds 2+ extractions on the same
// operand at the same point in the plan; each consumer then reads a column.
//
// `ctxs` are ordinary extraction_ctx blocks — the SAME ones a single extraction
// binds, one per path, so no separate bind-time path machinery exists to drift.
//
// Returns nullptr on success, having filled out[0..n-1]. On failure returns the
// error message and fills nothing; the pointer is this thread's error buffer, valid
// only until the next kernel call on this thread (same contract as
// VecResult::error_msg — copy it before then).
const char* draken_json_extract_multi(const void* const* ctxs, uint32_t n,
                                      const DrakenVector* json_vec, VecResult* out) {
    try {
        if (!ctxs || !json_vec || !out || n == 0u)
            return draken_error_sentinel(
                "draken_json_extract_multi: null ctx array, operand or output").error_msg;
        if (!is_string_family(json_vec->type) && json_vec->type != DRAKEN_VARIANT)
            return draken_error_sentinel(
                "draken_json_extract_multi: operand must be a string-family or "
                "VARIANT vector").error_msg;

        std::vector<draken::ops::JsonNav> navs(n);
        std::vector<bool> text_modes(n);
        for (uint32_t k = 0u; k < n; ++k) {
            const auto* c = static_cast<const extraction_ctx*>(ctxs[k]);
            if (!c)
                return draken_error_sentinel(
                    "draken_json_extract_multi: null ctx entry").error_msg;
            if (c->sub_op_code != kExtrJsonPtr && c->sub_op_code != kExtrJsonKey)
                return draken_error_sentinel(
                    "draken_json_extract_multi: every path must be a `->` or `->>` "
                    "sub-op").error_msg;
            navs[k].tokens  = reinterpret_cast<const draken::ops::JsonPtrToken*>(
                                  extraction_ctx_tokens(c));
            navs[k].ntokens = c->ntokens;
            navs[k].blob    = extraction_ctx_blob(c);
            text_modes[k]   = (c->sub_op_code == kExtrJsonKey);
        }

        // std::vector<bool> is a bitfield, so it cannot hand out a `const bool*`.
        std::vector<char> tm_bytes(n);
        for (uint32_t k = 0u; k < n; ++k) tm_bytes[k] = text_modes[k] ? 1 : 0;

        std::vector<draken::ops::StringRows> rows(n);
        // A failure part-way fills nothing: the results already built and the rows not
        // yet consolidated are freed here, on a return or a throw alike.
        struct Unwind {
            VecResult* out; std::vector<draken::ops::StringRows>& rows; uint32_t built = 0u;
            bool keep = false;
            ~Unwind() {
                if (keep) return;
                for (uint32_t j = 0u; j < built; ++j) discard(out[j]);
                for (draken::ops::StringRows& r : rows) draken::ops::sr_free(r);
            }
        } unwind{out, rows};
        const bool* const tms = reinterpret_cast<const bool*>(tm_bytes.data());

        // Compressed: one parse per VALUE, and each output keeps the operand's encoding.
        // A value that fails falls to the row loop below, which names the failing ROW.
        if (draken_is_compressed(json_vec)) {
            const ValuesView vv(json_vec);
            bool on_values = true;
            try {
                draken::ops::extract_rows_multi(&vv.view, navs.data(), tms, n, rows.data(),
                                                "vector_json_extract_multi");
            } catch (...) {
                on_values = false;
            }
            if (on_values) {
                for (uint32_t k = 0u; k < n; ++k) {
                    out[k] = finish_values(json_vec, vv.lv, rows[k]);
                    if (out[k].data == nullptr)
                        return out[k].error_msg ? out[k].error_msg
                                                : "draken_json_extract_multi: consolidation failed";
                    unwind.built = k + 1u;
                }
                unwind.keep = true;
                return nullptr;
            }
        }

        draken::ops::extract_rows_multi(
            json_vec, navs.data(), tms, n, rows.data(), "vector_json_extract_multi");

        // Consolidate each path's buffers into the single owned block a string
        // DrakenVector requires. finalize() CONSUMES them, success or failure.
        for (uint32_t k = 0u; k < n; ++k) {
            out[k] = finalize(rows[k]);
            if (out[k].data == nullptr)
                return out[k].error_msg ? out[k].error_msg
                                        : "draken_json_extract_multi: consolidation failed";
            unwind.built = k + 1u;
        }
        unwind.keep = true;
        return nullptr;
    } catch (const std::exception& e) {
        return draken_error_sentinel(e.what()).error_msg;
    } catch (...) {
        return draken_error_sentinel("draken_json_extract_multi: unknown error").error_msg;
    }
}

}  // extern "C"
