#pragma once
// src/cpp/engine/native_vector_pool_decode.hpp — native (zero-Python) decoder for
// VECTOR_FP16 columns (a parquet FINITE_VECTOR(n) of FLOAT16) that rugo's
// ParquetIOPipeline routes through MemoryPool as TAG_VECTOR_FP16 (27).
//
// A FINITE_VECTOR has repetition levels, so direct_kind_for() lands it DK_POOL like
// any list; ipc_serialize.hpp's serialize_vector_fp16 then writes it already in draken
// VECTOR_FP16 layout (validity + row-major half bits, see the wire format there). This
// file only copies it into draken-owned buffers and attaches the VECTOR descriptor.
//
// Scope (fail loud, never guess): the caller routes a column here only when the plan
// declared it VECTOR_FP16 (LC_VECTOR_FP16). Any other tag, or a wire dimension other
// than the declared one, is an error. The vector built is DENSE (§11).

#include <cstdint>
#include <cstring>
#include <memory>
#include <new>

#include "operator.hpp"          // CxxColumn, ErrCtx
#include "memory_pool.hpp"       // opteryx::MemoryPool, ReadResult
#include "core/vector_alloc.h"   // draken_vector_from_dense
#include "core/vector_owner.h"   // VectorOwner, OwnedBuffer
#include "core/alloc.h"          // draken_malloc
#include "logical_type.h"        // LogicalType / logical_type_intern

namespace opteryx::engine {

inline bool build_vector_fp16_column_body(const uint8_t* p, const uint8_t* end,
                                          uint32_t declared_dim, CxxColumn& out,
                                          ErrCtx& err) {
    auto fail = [&](const char* msg) { err.code = 1; err.msg = msg; return false; };
    auto read_u32 = [&](uint32_t* v) {
        if (end - p < 4) return false;
        std::memcpy(v, p, 4);
        p += 4;
        return true;
    };
    if (end - p < 1 || p[0] != 27 /* TAG_VECTOR_FP16 */)
        return fail("build_pool_vector_fp16_column: pool-path tag is not TAG_VECTOR_FP16 "
                    "for a VECTOR_FP16 column");
    p += 1;
    uint32_t rows, vlen, dim;
    if (!read_u32(&rows) || !read_u32(&vlen))
        return fail("build_pool_vector_fp16_column: truncated TAG_VECTOR_FP16 payload");
    if (vlen != (rows + 7u) / 8u || (size_t)(end - p) < vlen)
        return fail("build_pool_vector_fp16_column: bad TAG_VECTOR_FP16 validity length");
    const uint8_t* vsrc = p;
    p += vlen;
    if (!read_u32(&dim))
        return fail("build_pool_vector_fp16_column: truncated TAG_VECTOR_FP16 payload");
    if (dim != declared_dim)
        return fail("build_pool_vector_fp16_column: the file's vector dimension is not the "
                    "declared one");
    const size_t data_bytes = (size_t)rows * dim * 2u;
    if ((size_t)(end - p) != data_bytes)
        return fail("build_pool_vector_fp16_column: TAG_VECTOR_FP16 data length mismatch");

    OwnedBuffer<void> data_buf(draken_malloc(data_bytes > 0u ? data_bytes : 2u));
    if (!data_buf) throw std::bad_alloc();
    if (data_bytes) std::memcpy(data_buf.get(), p, data_bytes);

    // Draken validity: padded to a multiple of 8 bytes; absent when no row is null.
    bool any_null = false;
    for (uint32_t r = 0; r < rows && !any_null; ++r)
        any_null = !((vsrc[r >> 3] >> (r & 7)) & 1u);
    OwnedBuffer<uint8_t> val_buf(nullptr);
    if (any_null) {
        const size_t padded = ((size_t)vlen + 7u) & ~(size_t)7u;
        val_buf = OwnedBuffer<uint8_t>(static_cast<uint8_t*>(draken_malloc(padded ? padded : 8u)));
        if (!val_buf) throw std::bad_alloc();
        std::memset(val_buf.get(), 0xFF, padded ? padded : 8u);
        std::memcpy(val_buf.get(), vsrc, vlen);
    }
    DrakenVector v = draken_vector_from_dense(data_buf.get(), rows, DRAKEN_VECTOR_FP16,
                                              val_buf.get());
    out.own = std::make_shared<VectorOwner>(v, std::move(data_buf), std::move(val_buf));
    LogicalType lt;
    lt.kind = LogicalKind::VECTOR;
    lt.dimension = dim;
    out.own->logical_type = logical_type_intern(lt);
    out.view = out.own->vec;
    return true;
}

// Read one TAG_VECTOR_FP16 blob out of the MemoryPool and build the CxxColumn.
inline bool build_pool_vector_fp16_column(MemoryPool* pool, int64_t ref_id,
                                          uint32_t declared_dim, CxxColumn& out,
                                          ErrCtx& err) {
    ReadResult res = pool->read(ref_id, true);
    if (res.length == 0 || res.ptr == nullptr) {
        pool->unlatch(ref_id);
        err.code = 1;
        err.msg = "build_pool_vector_fp16_column: MemoryPool read failed";
        return false;
    }
    const uint8_t* p = static_cast<const uint8_t*>(res.ptr);
    bool ok;
    try {
        ok = build_vector_fp16_column_body(p, p + res.length, declared_dim, out, err);
    } catch (...) {
        pool->unlatch(ref_id);
        pool->release(ref_id);
        throw;
    }
    pool->unlatch(ref_id);
    pool->release(ref_id);
    return ok;
}

}  // namespace opteryx::engine
