#pragma once
// rugo/wasm/list_wire.hpp — the byte format rugo_decode_column hands a LIST column to
// JavaScript in; readList() in rugo_footer.mjs reads it.

#include "column_materialize.hpp"  // logical_is_string
#include "ipc_serialize.hpp"       // ByteSink, write_*
#include "list_levels.hpp"

namespace rugo {

// ── list (array) column serializer ─────────────────────────────────────────
// TAG_ARRAY = 11
//
// Layout:
//   uint8_t   tag = 11
//   uint32_t  num_rows          (outer row count, e.g. 357)
//   uint32_t  list_null_bmap_len
//   uint8_t[list_null_bmap_len] list_null_bmap  (bit i=1: row i has non-null list)
//   uint8_t   child_type_tag    (CHILD_INT64=1, CHILD_INT32=2, CHILD_FLOAT32=3,
//                                 CHILD_FLOAT64=4, CHILD_BOOL=5, CHILD_STRING=6,
//                                 CHILD_UINT64=7, CHILD_ARRAY=8, CHILD_INT8=9,
//                                 CHILD_INT16=10, CHILD_UINT8=11, CHILD_UINT16=12,
//                                 CHILD_UINT32=13, CHILD_BINARY=14)
//   uint32_t  child_count       (total child slots, e.g. 869)
//   int32_t[(num_rows+1)]       offsets         (Arrow-style child start indices)
//   uint32_t  child_null_bmap_len (0 if no null child elements)
//   uint8_t[child_null_bmap_len]  child_null_bmap
//   child body, shape depends on child_type_tag:
//     CHILD_STRING / CHILD_BINARY: for each child slot i in 0..child_count-1:
//                     uint32_t len; uint8_t[len] bytes (0 bytes for null elements)
//     CHILD_BOOL:   uint8_t[(child_count+7)/8]  bit-packed values, LSB-first
//                     (matches DRAKEN_BOOL's in-memory contract directly; null
//                      slots read as 0 but are masked out by child_null_bmap)
//     otherwise (fixed-width numeric): uint8_t[child_count * elem_size]
//                     packed native-endian values, one elem_size slot per child
//                     (null slots are zero-filled but still occupy a slot)

static const uint8_t CHILD_INT64   = 1;
static const uint8_t CHILD_INT32   = 2;
static const uint8_t CHILD_FLOAT32 = 3;
static const uint8_t CHILD_FLOAT64 = 4;
static const uint8_t CHILD_BOOL    = 5;
static const uint8_t CHILD_STRING  = 6;
static const uint8_t CHILD_UINT64  = 7;   // 64-bit unsigned leaf
static const uint8_t CHILD_ARRAY   = 8;   // nested list child (recursive block)
// Narrow integer leaves. Parquet carries these as physical int32 plus an
// INTEGER(bitWidth, isSigned) annotation, so the DECLARED width lives in
// `col.int_bit_width` / `col.is_unsigned`, not in `col.type`. Without a tag of
// their own every one of them arrived as INT32 (signed) or UINT64 (unsigned),
// which is the declared-vs-actual divergence one level down: the plan binds
// ARRAY<INT8> from the file's annotation while the vector carries INT32.
// Tags are appended, never renumbered — 1..8 keep their meaning.
static const uint8_t CHILD_INT8    = 9;
static const uint8_t CHILD_INT16   = 10;
static const uint8_t CHILD_UINT8   = 11;
static const uint8_t CHILD_UINT16  = 12;
static const uint8_t CHILD_UINT32  = 13;
// Opaque BYTE_ARRAY leaf (no String annotation): same body as CHILD_STRING, read
// back as VARBINARY. Without it list<binary> was read as VARCHAR and failed UTF-8.
static const uint8_t CHILD_BINARY  = 14;

// Write the first `n` entries of a list_levels.hpp validity bitmap as
// [u32 byte-length][bytes] (bit set = valid; bits past `n` are already clear).
static inline void write_validity_bmap(ByteSink& out, const draken::AppendBuffer<uint8_t>& bm, uint32_t n) {
    const uint32_t bytes = (n + 7) / 8;
    write_u32(out, bytes);
    if (bytes) write_bytes(out, bm.data(), bytes);
}

// Serialize a list column of arbitrary nesting depth D (= max_rep_level) into
// the recursive TAG_ARRAY wire format. Each nesting level is a block carrying
// its own validity + offsets; a level whose children are themselves lists uses
// CHILD_ARRAY and is followed by the child level's block (its num_rows equals
// this level's child_count). The innermost level uses a scalar child tag and
// carries the leaf body. The level walk is list_levels.hpp's, shared with rugo's
// own reader.
static void serialize_list_column(ByteSink& out, const DecodedColumn& col) {
    const _parquet::ListLayout L = _parquet::build_list_layout(col);
    const int32_t D = L.depth;
    uint8_t leaf_tag;
    switch (L.leaf_type) {
        case DRAKEN_VARBINARY:
            leaf_tag = _parquet::logical_is_string(col.logical_type) ? CHILD_STRING : CHILD_BINARY;
            break;
        case DRAKEN_BOOL:      leaf_tag = CHILD_BOOL;    break;
        case DRAKEN_INT8:      leaf_tag = CHILD_INT8;    break;
        case DRAKEN_INT16:     leaf_tag = CHILD_INT16;   break;
        case DRAKEN_INT32:     leaf_tag = CHILD_INT32;   break;
        case DRAKEN_INT64:     leaf_tag = CHILD_INT64;   break;
        case DRAKEN_UINT8:     leaf_tag = CHILD_UINT8;   break;
        case DRAKEN_UINT16:    leaf_tag = CHILD_UINT16;  break;
        case DRAKEN_UINT32:    leaf_tag = CHILD_UINT32;  break;
        case DRAKEN_UINT64:    leaf_tag = CHILD_UINT64;  break;
        case DRAKEN_FLOAT32:   leaf_tag = CHILD_FLOAT32; break;
        case DRAKEN_FLOAT64:   leaf_tag = CHILD_FLOAT64; break;
        default:
            throw std::runtime_error("ARRAY column: list_levels produced an unexpected leaf type");
    }
    const uint32_t leaf_count = L.leaf_count;

    // Emit: outer generic header, then one block per nesting level.
    write_u8(out, 11);  // TAG_ARRAY
    write_u32(out, L.count[1]);                          // num_rows
    write_validity_bmap(out, L.validity[1], L.count[1]); // list_null_bmap

    for (int32_t k = 1; k <= D; ++k) {
        if (k < D) {
            // This level's entries each hold a nested child list.
            write_u8(out, CHILD_ARRAY);
            write_u32(out, L.count[k + 1]);   // child_count
            write_bytes(out, L.offsets[k].data(), L.offsets[k].size() * sizeof(int32_t));
            // Inner block header (its num_rows == child_count, known to the reader).
            write_validity_bmap(out, L.validity[k + 1], L.count[k + 1]);
        } else {
            // Innermost (leaf) level.
            write_u8(out, leaf_tag);
            write_u32(out, leaf_count);       // child_count
            write_bytes(out, L.offsets[k].data(), L.offsets[k].size() * sizeof(int32_t));
            // Leaf child null bitmap only when there are null leaf elements.
            if (L.leaf_has_nulls) write_validity_bmap(out, L.leaf_validity, leaf_count);
            else write_u32(out, 0);
            if (leaf_tag == CHILD_STRING || leaf_tag == CHILD_BINARY) {
                for (uint32_t i = 0; i < leaf_count; ++i) {
                    write_u32(out, L.strings[i].len);
                    if (L.strings[i].len > 0) write_bytes(out, L.strings[i].ptr, L.strings[i].len);
                }
            } else if (leaf_tag == CHILD_BOOL) {
                write_bytes(out, L.leaf_data.data(), (leaf_count + 7) / 8);
            } else {
                write_bytes(out, L.leaf_data.data(), (size_t)leaf_count * L.elem_size);
            }
        }
    }
}

}  // namespace rugo
