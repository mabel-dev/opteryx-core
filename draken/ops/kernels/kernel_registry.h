/**
 * Kernel Registry Header — maps kernel names to C function pointers.
 * Phase 9b: Registry for bytecode builder to resolve C kernels at bind time.
 *
 * This header provides:
 * - Typedef for kernel function signatures
 * - Exported registry function to lookup kernels by name
 * - Context struct types for parameterized kernels
 *
 * The registry is populated by function declarations in individual phase files.
 * Bytecode builder calls kernel_registry_lookup(name, out_fn, out_ctx) to
 * resolve kernel names at bind time.
 */

#ifndef DRAKEN_OPS_KERNELS_KERNEL_REGISTRY_H_
#define DRAKEN_OPS_KERNELS_KERNEL_REGISTRY_H_

#include "ops/kernels/c_kernel_abi.h"
#include <cstddef>

#ifdef __cplusplus
extern "C" {
#endif

/**
 * Kernel function signature: all C kernels follow this pattern.
 * ctx: optional context struct (cast_timestamp_ctx, binary_op_ctx, etc.) or NULL
 * args: pointer array of DrakenVector pointers
 * nargs: argument count
 * Returns: VecResult with data/validity/selection/type/length set
 */
typedef VecResult (*kernel_fn_t)(void* ctx, const DrakenVector* const* args, uint32_t nargs);

/**
 * Lookup kernel by name.
 * Returns: true if found, false otherwise
 * out_fn: filled with kernel function pointer
 * out_ctx: filled with context struct pointer (NULL if no context needed)
 *
 * Name format: "FUNCTION_NAME" or "BC_OPERATION_NAME" (uppercase)
 * Examples: "ABS", "LENGTH", "ADD", "MAP_ACCESS_STRING", "CAST_INT64_TO_FLOAT64"
 *
 * Caller owns the returned context struct (if non-NULL) for the lifetime of bytecode execution.
 */
bool kernel_registry_lookup(const char* name, kernel_fn_t* out_fn, void** out_ctx);
// Call `fn(name, arg)` once per registered kernel, in name order (the parity test's
// "every kernel has a test" check).
void kernel_registry_each(void (*fn)(const char* name, void* arg), void* arg);
// Runtime registration for kernels compiled in OTHER modules (e.g. the bespoke
// DFA runner in opteryx's vector_ops) - called once at that module's import.
void kernel_registry_register(const char* name, kernel_fn_t fn);

/**
 * Allocate context struct for parameterized kernels.
 * Used by bytecode builder to create context structs (cast_timestamp_ctx with unit, etc.).
 * Context is stored in the CompiledBytecode._held_refs list for lifetime management.
 *
 * Context structs are defined in kernel_context.h
 */

cast_timestamp_ctx* kernel_alloc_cast_timestamp_ctx(int unit);
// Allocate a CAST-to-ARRAY context. `element_type` is a DrakenType tag; `safe`
// is 1 for TRY_CAST (bad row -> NULL) and 0 for a plain cast (bad row -> raise).
cast_array_ctx* kernel_alloc_cast_array_ctx(int element_type, int safe);
binary_op_ctx* kernel_alloc_binary_op_ctx(uint16_t op_code,
                                          unsigned char left_scale,
                                          unsigned char right_scale,
                                          unsigned char result_scale,
                                          unsigned char result_precision,
                                          unsigned char left_unit,
                                          unsigned char right_unit,
                                          // CAST only: 1 = TRY_CAST (bad row -> NULL).
                                          unsigned char safe);
// Allocate a BC_EXTRACTION context. `nav` (nav_len bytes, may be null) is the raw
// path/key from the binder; for JSON sub-ops it is converted to an RFC 6901 pointer
// here and the converted form is stored. `index` is the subscript for the MAP_*
// sub-ops. Throws std::invalid_argument on a malformed JSON path.
extraction_ctx* kernel_alloc_extraction_ctx(uint16_t sub_op_code, const char* nav,
                                            size_t nav_len, int64_t index);
// The same for a JSON sub-op whose path is a CHAIN: `x -> a -> b ->> c` binds as the
// `n` paths a, b, c in that order, resolved one by one (each by the single-path rules)
// and walked as one token list, so the document is parsed once.
// `doc_navs` is for `(x -> a -> b) @? c`: the first `doc_navs` paths select the DOCUMENT
// the last is tested in, and the ctx's `index` holds how many tokens they resolved to.
// 0 for `->` / `->>`, whose whole chain is the path.
extraction_ctx* kernel_alloc_extraction_ctx_chain(uint16_t sub_op_code, const char* const* navs,
                                                  const size_t* nav_lens, size_t n, size_t doc_navs);

// Allocate context for draken_time_bucket (magnitude/unit_kind/ts_unit — see
// kernel_context.h). Allocate context for draken_date_format (ts_unit + the
// pattern LITERAL's bytes, trailing the struct — see kernel_context.h).
time_bucket_ctx* kernel_alloc_time_bucket_ctx(int64_t magnitude, unsigned char unit_kind,
                                              unsigned char ts_unit);
format_ctx* kernel_alloc_format_ctx(unsigned char ts_unit, const char* fmt, size_t fmt_len,
                                    // CAST only: 1 = TRY_CAST (bad row -> NULL).
                                    unsigned char safe);

// Text-embedding kernels (function_vector_distance.cpp). The _text suffix is the
// catalog OVERLOAD id: compiled_expression.pyx probes draken_{overload_id} before the
// bare draken_{name}. draken_embed is not a SQL function — it is the active embedding
// capability, which the text kernels and the embedding-column fill delegate to.
VecResult draken_embed(void* ctx, const DrakenVector* const* args, uint32_t nargs);
VecResult draken_cosine_similarity_text(void* ctx, const DrakenVector* const* args,
                                        uint32_t nargs);
VecResult draken_cosine_distance_text(void* ctx, const DrakenVector* const* args,
                                      uint32_t nargs);
// The embedding-index overloads: operand 0 is a VECTOR_FP16 embedding index column, so
// only operand 1 (the literal) is embedded. ctx as for the text overloads above, except
// MATCH, whose ctx is a match_ctx: `COSINE_SIMILARITY(index, str) >= ctx->threshold`,
// running the same cosine body so the two cannot disagree.
VecResult draken_cosine_similarity_index(void* ctx, const DrakenVector* const* args,
                                         uint32_t nargs);
VecResult draken_cosine_distance_index(void* ctx, const DrakenVector* const* args,
                                       uint32_t nargs);
VecResult draken__match_against_index(void* ctx, const DrakenVector* const* args,
                                      uint32_t nargs);
// Allocate context for draken_like_any (LIKE ANY / ILIKE ANY). The matcher blob
// (opteryx.compiled.vector_ops.compile_like_any) is copied behind a u32 length
// prefix: [u32 blob_len][blob bytes]. Freed by the generic kernel_free_context.
void* kernel_alloc_like_any_ctx(const uint8_t* blob, size_t blob_len);

// Free allocated context (called during bytecode cleanup)
void kernel_free_context(void* ctx);

#ifdef __cplusplus
}
#endif

#endif  // DRAKEN_OPS_KERNELS_KERNEL_REGISTRY_H_
