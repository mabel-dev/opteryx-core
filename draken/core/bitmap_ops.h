#pragma once
#include <stdint.h>
#include <stddef.h>
#include <string.h>

#ifdef __cplusplus
extern "C" {
#endif

/* Bitmap operations for the bytecode VM evaluator.
 *
 * All functions operate on bit-level bitmaps where bit i represents row i.
 * nbytes = (num_rows + 7) >> 3.
 *
 * NULL semantics:
 *   - null_bitmap = NULL means "no nulls in this vector"
 *   - null_bitmap != NULL means 1-bit-per-row validity bitmap (1=valid, 0=NULL)
 *   - null_bitmap is bitwise OR'd into the result's null bitmap (row is NULL if EITHER operand is NULL)
 */

/* Count set bits in a bitmap. */
size_t simd_popcount(const uint8_t* data, size_t nbytes);

/* In-place AND: dst &= src over nbytes bytes (word-wide). */
void c_bitmap_and_inplace(uint8_t* dst, const uint8_t* src, size_t nbytes);

/* NOTE: bool_vector_from_bits (bitmap -> Python BoolVector) is NOT declared
 * here. It returns a PyObject* and lives in the shim/bridge layer at
 * draken/vectors/_bool_vector_bridge.h. This header must stay free of
 * <Python.h> so that every C++ consumer of the bitmap ops can compile without
 * CPython headers (CLAUDE.md §2/§5).
 */

#ifdef __cplusplus
}
#endif

#ifdef __cplusplus
// Kleene boolean ops for the bytecode VM — value-aware three-valued logic via
// draken::ops::bool_*. Unlike a value-blind null-mask OR (which cannot express
// Kleene logic), these produce correct SQL NULL semantics and safely accept a bare
// DRAKEN_NULL literal operand. op: 0 = AND, 1 = OR, 2 = XOR.
#include "ops/vec_result.h"
#include "buffers.h"
extern "C" {
VecResult draken_vm_bool_binop(int op, const DrakenVector* a, const DrakenVector* b,
                               uint32_t num_rows);
VecResult draken_vm_bool_not(const DrakenVector* a, uint32_t num_rows);

// IS TRUE / IS FALSE / IS NOT TRUE / IS NOT FALSE — never-null truth test
// (op: 0=IS_TRUE 1=IS_FALSE 2=IS_NOT_TRUE 3=IS_NOT_FALSE). See bool_logical.h
// bool_truth_test for the NULL-collapsing semantics (distinct from Kleene AND/OR/NOT).
VecResult draken_vm_bool_truth_test(int op, const DrakenVector* a, uint32_t num_rows);
}
#endif
