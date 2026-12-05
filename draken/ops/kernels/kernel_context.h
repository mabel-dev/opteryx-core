#pragma once

/**
 * Kernel context structures for parameterized kernels in Phase 9.
 *
 * Context structs are passed as void* ctx to C ABI kernels. Each kernel family
 * that needs parameterization (cast unit, binary op code, etc.) has a context
 * struct defined here. Context lifetime ≥ CompiledBytecode; held in _held_refs.
 */

#include <cstdint>
#include <cstddef>

#ifdef __cplusplus
extern "C" {
#endif

/**
 * Context for BC_CAST with parameterized unit (TIMESTAMP[ns], TIMESTAMP[us], etc.).
 * Used by vector_cast_int64_to_timestamp when unit is specified.
 */
struct cast_timestamp_ctx {
    int unit;  // 0=none, 1=ns, 2=us, 3=ms, 4=s, 5=days
};

/**
 * Context for BC_CAST with DECIMAL(precision, scale) constraint.
 * Used by _decimal_cast kernels.
 */
struct cast_decimal_ctx {
    int32_t precision;  // e.g., 38
    int32_t scale;      // e.g., 6
};

/**
 * Context for BC_CAST to ARRAY(element_type).
 * Stores the target element type for array cast.
 *
 * `safe` distinguishes TRY_CAST from a plain cast. Both share one code path: a
 * row that is not a JSON array, or that holds an element which will not coerce
 * to `element_type`, FAILS. `safe == 0` (plain `::`) raises on that row;
 * `safe != 0` (TRY_CAST) yields a NULL row instead. The disposition is the only
 * difference — never the set of rows considered bad, so the two can't drift.
 */
struct cast_array_ctx {
    int element_type;  // DrakenType enum value
    int safe;          // 0 = raise on a bad row (`::`), 1 = NULL that row (TRY_CAST)
};

/**
 * Context for BC_CAST to VARCHAR(length).
 * Stores the max length constraint.
 */
struct cast_varchar_ctx {
    int32_t max_length;
};

/**
 * Context for BC_BINARY_OP arithmetic operations.
 * Stores the operation code (BOP_PLUS, BOP_MINUS, etc.) to dispatch.
 */
struct binary_op_ctx {
    int op_code;  // BOP_PLUS, BOP_MINUS, BOP_MULTIPLY, BOP_DIVIDE, BOP_MODULO
    // DECIMAL/DECIMAL128 only (P9.1b): operand + result scales, supplied by the
    // binder (DrakenVector carries no scale — it lives on the LogicalType
    // descriptor at bind time). Zero for non-decimal ops (aggregate init `{op}`).
    unsigned char left_scale;
    unsigned char right_scale;
    unsigned char result_scale;  // dec_div result scale = max(sa+6,6) capped 18
    unsigned char result_precision;  // DECIMAL/DECIMAL128 result precision (descriptor)
    // TIMESTAMP/TIME only (S-A.2): TimestampUnit (0=s,1=ms,2=us,3=ns) of each
    // temporal operand, supplied by the binder (the unit is a LogicalType detail,
    // not on the physical DrakenVector). Zero for non-temporal ops. date32 operands
    // ignore the unit (days); only the TIMESTAMP64 side's unit is read.
    unsigned char left_unit;
    unsigned char right_unit;
    // CAST only: 0 = raise on a row that cannot be converted (`::`, CAST),
    // 1 = NULL that row (TRY_CAST). Appended LAST so every existing positional
    // construction keeps its meaning; zero for every binary operator, which is
    // the correct disposition for one (an arithmetic overflow is not a value
    // the caller asked to null out).
    //
    // ONE kernel serves both dispositions, deliberately — the alternative, a
    // parallel draken_cast_try_* family, is two implementations of one
    // conversion, free to disagree about what "converts" means. Same reasoning
    // as cast_array_ctx.safe above, which this generalises.
    unsigned char safe;
};

/**
 * A resolved reference token of a JSON path. Mirrors draken::ops::JsonPtrToken
 * (draken/ops/json_path.h) — same layout, declared here so the C ABI header does
 * not depend on the C++ one.
 *
 * `off`/`len` address the trailing token blob; `index` is the parsed array
 * subscript, or JSON_PTR_NOT_INDEX when the token is not a valid RFC 6901 index.
 */
#define JSON_PTR_NOT_INDEX 0xFFFFFFFFu

struct json_ptr_token {
    uint32_t off;
    uint32_t len;
    uint32_t index;
};

/**
 * Context for BC_EXTRACTION operations.
 *
 * Carries everything the extraction kernels need that is known at bind time, so
 * the C ABI's `key` operand is unused: BC_EXTRACTION pops exactly one vector.
 *
 * Everything variable-length lives IMMEDIATELY AFTER this struct in the same
 * malloc block, which keeps the generic kernel_free_context() -> free(ctx)
 * correct. The tail differs by sub-op, because the two kinds of navigation have
 * nothing in common:
 *
 *   JSON sub-ops (BC_EXTR_JSON_PTR / BC_EXTR_JSON_KEY):
 *       [struct][blob_len bytes: token text][ntokens * struct json_ptr_token]
 *     The path is fully resolved at bind time — dot-notation converted to an RFC
 *     6901 pointer, the pointer split into tokens, ~0/~1 escapes applied, and
 *     array indices parsed. None of that depends on the document, so none of it
 *     runs per row; the kernel is left with container lookups only. nav_len is 0:
 *     the pointer STRING is not kept, because nothing reads it.
 *
 *   Non-JSON sub-ops (BC_EXTR_MAP_STRING / BC_EXTR_MAP_ARRAY):
 *       [struct][nav_len bytes: key verbatim]
 *     ntokens/blob_len are 0; these sub-ops navigate by `index`, not by path.
 */
struct extraction_ctx {
    int32_t  sub_op_code;  // BC_EXTR_MAP_STRING, BC_EXTR_MAP_ARRAY, BC_EXTR_JSON_PTR, BC_EXTR_JSON_KEY
    int32_t  nav_len;      // bytes of verbatim key following this struct (0 = none)
    int64_t  index;        // subscript for BC_EXTR_MAP_STRING / BC_EXTR_MAP_ARRAY
    uint32_t ntokens;      // resolved path tokens (JSON sub-ops; 0 = navigate to root)
    uint32_t blob_len;     // bytes of token text the tokens index into
};

/* Verbatim key bytes trailing the struct. NOT NUL-terminated — pair with nav_len. */
static inline const char* extraction_ctx_nav(const struct extraction_ctx* c) {
    return (const char*)((const unsigned char*)c + sizeof(struct extraction_ctx));
}

/* Token text blob (JSON sub-ops). NOT NUL-terminated — tokens carry their lengths. */
static inline const char* extraction_ctx_blob(const struct extraction_ctx* c) {
    return (const char*)((const unsigned char*)c + sizeof(struct extraction_ctx)
                         + (size_t)c->nav_len);
}

/* Resolved token array, 4-byte aligned after the blob (see kernel_alloc_extraction_ctx). */
static inline const struct json_ptr_token* extraction_ctx_tokens(
        const struct extraction_ctx* c) {
    size_t off = sizeof(struct extraction_ctx) + (size_t)c->nav_len + (size_t)c->blob_len;
    off = (off + 3u) & ~(size_t)3u;
    return (const struct json_ptr_token*)((const unsigned char*)c + off);
}

/**
 * Context for BC_CASE (not in 9a scope, but defined for completeness).
 * Stores compiled bytecode branches and condition arrays for case evaluation.
 */
struct case_ctx {
    void** cond_bcs;       // Array of CompiledBytecode* for conditions
    uint32_t n_conds;      // Number of condition branches
    void** result_bcs;     // Array of CompiledBytecode* for results
    void* else_bc;         // CompiledBytecode* for else branch (may be NULL)
    int assemble_kind;     // AssembleKind enum (how to assemble result)
};

/**
 * Context for draken_in_list — bind-time membership set, allocated by copying
 * a Python-built blob whose first bytes ARE this header:
 *   [u32 count][u8 kind][u8 negate][u16 pad][payload...]
 * kind 0: count x int64 SORTED ASCENDING (int family raw values; DECIMAL raw
 *         quantized to the column's scale at bind time).
 * kind 1: count x (u32 len + bytes) — UTF-8/ASCII string entries.
 * kind 2: count x float64 (IEEE754 double), any order, NaN allowed — no
 *         sortedness contract: draken_in_list (FLOAT64 operand only) splits
 *         NaN out and sorts its own copy per call; draken_array_contains
 *         (function_array_json.cpp) always packs a single entry. Equality is
 *         total-order (NaN = NaN, -0.0 = 0.0), the engine's float `=`.
 * kind 3: count x uint64 SORTED ASCENDING (UNSIGNED int family raw values).
 *         A separate kind from 0 on purpose: a UINT64 value above INT64_MAX
 *         has no int64 spelling, so packing it as kind 0 would reinterpret it
 *         as negative and silently mismatch. The bind-time packer drops any
 *         literal outside [0, UINT64_MAX] — such a literal can never equal an
 *         unsigned column value, so dropping it is exact, not a degradation.
 *         kind 0 accepts SIGNED operands only and kind 3 UNSIGNED only; a
 *         mismatched operand is a loud error, never a reinterpretation.
 * kind 4: count x int128 (16-byte little-endian two's complement) SORTED
 *         ASCENDING — DECIMAL128 raw values quantized to the column's scale at
 *         bind time. Accepts a DECIMAL128 operand only. The payload is not
 *         16-byte aligned (it follows this 8-byte header), so the kernel copies
 *         it to aligned storage before reading it as __int128.
 * Any other kind is a loud error in draken_in_list.
 * The list never contains NULL (the plan compiler rejects those lists).
 */
struct in_list_ctx {
    uint32_t count;
    uint8_t  kind;
    uint8_t  negate;
    uint16_t _pad;
    /* payload bytes follow the struct inline */
};

struct in_list_ctx* kernel_alloc_in_list_ctx(const uint8_t* blob, size_t blob_len);

/**
 * Context for draken_substring — SUBSTRING(str, start, count). `start` is 1-based
 * (SQL); Python-slice semantics apply after `start -= 1` (when start > 0). When
 * has_count is 0 the substring runs to the end of the string.
 */
struct substring_ctx {
    int32_t start;
    int32_t count;
    uint8_t has_count;
};

struct substring_ctx* kernel_alloc_substring_ctx(int32_t start, int32_t count,
                                                 uint8_t has_count);

/**
 * Context for the length-adaptive LIKE kernel (draken_like_adaptive). Carries
 * the op mode, a per-column avg-string-length threshold, and a plan-time
 * compiled LIKE-DFA blob (opteryx.compiled.vector_ops.compile_like_dfa). At run
 * time the kernel estimates the column's average string length (sampled slot
 * lengths) and walks the DFA when it is below the threshold — the DFA wins on
 * SHORT strings (measured ~2.2x), the glob matcher wins on long ones. Both
 * matchers are verified byte-for-byte equivalent, so the length dispatch changes
 * only SPEED, never the answer (§11: a shape discriminant must not change the
 * result). The DFA blob (blob_len bytes) trails this struct.
 */
struct like_dfa_ctx {
    uint16_t op_code;    // bit0 negate, bit1 ci
    uint16_t threshold;  // avg string length (bytes) below which to use the DFA
    uint32_t blob_len;   // trailing LIKE-DFA blob length
};

static inline const uint8_t* like_dfa_ctx_blob(const struct like_dfa_ctx* c) {
    return (const uint8_t*)((const unsigned char*)c + sizeof(struct like_dfa_ctx));
}

/**
 * Context for draken_time_bucket — TIME_BUCKET(magnitude, units, date).
 * magnitude/units are bind-time (literal) operands, consumed here rather than
 * pushed as vector operands; only the `date` operand is pushed. unit_kind
 * selects the bucket period: 1-4 are fixed-width (second/minute/hour/day),
 * 5 is week (7-day, ISO-Monday anchored), 6-8 are epoch-anchored calendar
 * buckets (month/quarter/year). ts_unit is a TIMESTAMP64 operand's TimestampUnit
 * (0=s,1=ms,2=us,3=ns), a LogicalType detail not carried on DrakenVector; a
 * DATE32 operand ignores it (the kernel works in microseconds).
 */
struct time_bucket_ctx {
    int64_t magnitude;
    uint8_t unit_kind;   // 1=second 2=minute 3=hour 4=day 5=week 6=month 7=quarter 8=year
    uint8_t ts_unit;
};

struct time_bucket_ctx* kernel_alloc_time_bucket_ctx(int64_t magnitude,
                                                      uint8_t unit_kind,
                                                      uint8_t ts_unit);

/**
 * Context for draken_date_format — FORMAT_TIMESTAMP(pattern, date). `pattern` is a
 * LITERAL, consumed here (not pushed); only the `date` operand is pushed.
 * ts_unit: TimestampUnit of a TIMESTAMP64 operand (0=s,1=ms,2=us,3=ns); DATE32
 * operands pass 2 (unused by the kernel, which switches on the operand's
 * DrakenType directly). fmt_len bytes of the pattern trail this struct
 * (same layout technique as extraction_ctx's nav bytes) — NOT NUL-terminated.
 */
struct format_ctx {
    uint8_t ts_unit;
    // CAST only: 1 = TRY_CAST (an unparseable row becomes NULL), 0 = raise. Same
    // meaning as binary_op_ctx.safe — the string->DATE/TIMESTAMP kernels take
    // THIS ctx (they need the format pattern), so the disposition has to be
    // reachable from here too.
    uint8_t safe;
    int32_t fmt_len;
};

static inline const char* format_ctx_fmt(const struct format_ctx* c) {
    return (const char*)((const unsigned char*)c + sizeof(struct format_ctx));
}

struct format_ctx* kernel_alloc_format_ctx(uint8_t ts_unit, const char* fmt,
                                           size_t fmt_len, uint8_t safe);

/**
 * Context for the VECTOR_FP16 cosine kernels (draken_cosine_{similarity,distance}_vector).
 *
 * dimension: width of both operands, supplied by the binder. A VECTOR's width is a
 * LogicalType detail and is NOT on the physical DrakenVector, so the kernel has no way
 * to recover it from its operands — exactly the wall binary_op_ctx's scale/unit fields
 * exist to cross. Deliberately its own struct rather than a reused binary_op_ctx field:
 * a dimension is neither a scale nor a TimestampUnit, and overloading one of those
 * would be a silent misread waiting to happen.
 */
struct vector_dim_ctx {
    uint32_t dimension;
};


/**
 * Context for the TEXT overloads (draken_cosine_{similarity,distance}_text).
 *
 * COSINE_SIMILARITY(a, b) over strings means "embed both, then compare" — the same
 * question as COSINE_SIMILARITY(EMBED(a), EMBED(b)). So it must use the SAME embedder,
 * and `embed_fn` is the bind-time-resolved `draken_embed` — whichever kernel the active
 * EMBED capability registered. The text kernel does not embed for itself: a second
 * embedding implementation here would be duplicated logic that silently disagrees the
 * moment a capability replaces the core one (observed: with MiniLM installed,
 * COSINE_SIMILARITY('dog','puppy') answered 0.0 lexically while the EMBED composition
 * answered 0.80).
 *
 * `dimension` is the active capability's width, passed to embed_fn in a stack-local
 * vector_dim_ctx — no nested ctx ownership, so kernel_free_context stays a single free().
 */
struct cosine_text_ctx {
    uint32_t dimension;
    void*    embed_fn;   /* func_fn_t: VecResult (*)(void*, const DrakenVector* const*, uint32_t) */
};

struct cosine_text_ctx* kernel_alloc_cosine_text_ctx(uint32_t dimension, void* embed_fn);

/**
 * Context for draken__match_against_index (SQL `MATCH (col) AGAINST (str)`).
 *
 * MATCH is defined as `cosine_similarity(col, str) >= threshold`, so the first two fields
 * are cosine_text_ctx's and carry the same meaning — the kernel builds a cosine_text_ctx
 * from them and calls the SAME body the text cosine overloads use. MATCH therefore cannot
 * disagree with COSINE_SIMILARITY on the same inputs: it is that function, thresholded.
 *
 * `threshold` is resolved at BIND time from the `match_threshold` session variable, not
 * read at execution time: a compiled plan must keep answering the question it was compiled
 * for. It is only meaningful relative to the ACTIVE embedder — two embedders' score
 * distributions are not comparable — which is why it is tunable rather than a constant.
 *
 * A NaN similarity (a zero-magnitude embedding: empty or stopword-only text) fails the
 * `>=` and yields false. That is intended: an undefined direction is not a match.
 */
struct match_ctx {
    uint32_t dimension;
    void*    embed_fn;   /* func_fn_t: VecResult (*)(void*, const DrakenVector* const*, uint32_t) */
    double   threshold;
};

struct match_ctx* kernel_alloc_match_ctx(uint32_t dimension, void* embed_fn, double threshold);

#ifdef __cplusplus
}
#endif
