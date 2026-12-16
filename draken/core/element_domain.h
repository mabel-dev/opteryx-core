#pragma once
// draken/core/element_domain.h — evaluate a per-element expression over the
// elements of an ARRAY vector (docs/ARRAY_LAMBDA_DESIGN.md §7).
//
// The ELEMENT DOMAIN of an ARRAY vector of n rows is its rows' elements, in row
// order (a NULL row contributes none). Its columns are views, never copies of the
// data: the parameter (the elements) and one per capture (the capture's row value,
// repeated for each of that row's elements). Each view carries its own selection
// codes and, when the source has one, its own validity; `data` is the source's.
// The domain is run in CHUNKS — row ranges of at most one morsel's worth of
// elements, a larger row alone (§7.6) — each through `body_fn` in a frame arena of
// its own; the chunks' results are concatenated, and every arena destroyed, before
// the call returns.
//
// All access goes through the uniform data[selection[i]] path (CLAUDE.md §11),
// the parent ARRAY's offsets included. Errors come back as a VecResult with
// data == nullptr carrying error_msg (data_error set for a DATA error).

#include <stdint.h>
#include "core/buffers.h"
#include "core/frame_arena.h"
#include "ops/vec_result.h"

#ifdef __cplusplus
extern "C" {
#endif

// Runs a body over the element domain. `columns` are its `ncolumns` vectors, each of
// length `m`: [0] the parameter, [1..] the captures in order. Leaves the result in
// *out (its buffers may live in `arena`, or be one of `columns`) and returns 0, or
// the VM's rc with *err_msg set when the VM gave one (it may stay NULL) and
// *data_error set for a DATA error.
typedef int (*draken_ed_body_fn)(void* body, const DrakenVector* columns,
                                 uint32_t ncolumns, uint32_t m, DrakenFrameArena* arena,
                                 const DrakenVector** out, const char** err_msg,
                                 int* data_error);

// TRANSFORM: an ARRAY vector with `array`'s rows and validity whose elements are the
// body's results, concatenated out of the chunks' arenas. `elements` is `array`'s child;
// `captures` are `ncaptures` vectors of `array`'s length. The result child's
// descriptors (ts_unit 0xFF / dec_precision 0 when absent) are the plan's: the VM's
// values are raw. The result's `child` is a heap VecResult* (vec_result.h).
VecResult draken_ed_transform(const DrakenVector* array, const DrakenVector* elements,
                              const DrakenVector* const* captures, uint32_t ncaptures,
                              uint8_t ts_unit, uint8_t dec_precision, uint8_t dec_scale,
                              draken_ed_body_fn body_fn, void* body);

// FILTER: an ARRAY vector with `array`'s rows and validity holding the elements whose
// body result is TRUE (NULL drops the element, as WHERE does), in order. The body is
// a predicate: its result is BOOL, or NULL for an untyped NULL body. The result
// child is a copy of the kept elements; its descriptors are the input elements'.
VecResult draken_ed_filter(const DrakenVector* array, const DrakenVector* elements,
                           const DrakenVector* const* captures, uint32_t ncaptures,
                           uint8_t ts_unit, uint8_t dec_precision, uint8_t dec_scale,
                           draken_ed_body_fn body_fn, void* body);

// ANY_MATCH (all == 0) / ALL_MATCH (all != 0): a BOOL vector of `array`'s length,
// the Kleene OR / AND of each row's body results. An empty row gives FALSE / TRUE;
// a NULL row gives NULL. The body is a predicate, as for FILTER.
VecResult draken_ed_match(const DrakenVector* array, const DrakenVector* elements,
                          const DrakenVector* const* captures, uint32_t ncaptures,
                          int all, draken_ed_body_fn body_fn, void* body);

#ifdef __cplusplus
}
#endif
