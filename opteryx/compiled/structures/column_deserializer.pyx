# cython: language_level=3
# cython: nonecheck=False
# cython: cdivision=True
# cython: initializedcheck=False
# cython: infer_types=True
# cython: wraparound=False
# cython: boundscheck=False
# cython: optimize.use_switch=True
# cython: optimize.unpack_method_calls=True

"""
Deserialize IPC blobs from MemoryPool into Draken vectors.

Reads the binary format produced by ipc_serialize.hpp using typed pointer
arithmetic — no struct module, no json, no Python objects in the hot path.

Fixed-width tags (1..5) are dispatched into the C++ deserialiser in
``src/cpp/ipc_deserialize.cpp`` so the malloc + memcpy of the destination
buffer happens with the GIL released. Dict tags (8..10) stay on the
existing Cython path.

All vectors end up with owned memory (draken_malloc-allocated, freed by the
Vector's dealloc via draken_free) so there are no lifetime dependencies on the
MemoryPool read buffer after this function returns.
"""

from libc.stdint cimport uint8_t, uint16_t, int64_t, uint32_t
from libc.stddef cimport size_t
from libc.stdlib cimport malloc, free
from libc.string cimport memcpy, memset
from libcpp.vector cimport vector
from cpython.object cimport PyObject

from opteryx.compiled.structures.memory_pool cimport MemoryPool, ReadResult, CppMemoryPool

from draken.core.buffers cimport DrakenType
from draken.core.buffers cimport DRAKEN_INT32, DRAKEN_INT64, DRAKEN_FLOAT32, DRAKEN_FLOAT64, DRAKEN_BOOL, DRAKEN_DECIMAL128
from draken.core.buffers cimport DRAKEN_UINT8, DRAKEN_UINT16, DRAKEN_UINT32, DRAKEN_UINT64
from draken.core.buffers cimport DRAKEN_INT8, DRAKEN_INT16
from draken.vectors.vector cimport Vector, from_decoded as _vector_from_decoded
from draken.vectors.vector cimport dict_int64_from_decoded as _dict_i64_from_decoded
from draken.vectors.vector cimport dict_from_decoded as _dict_from_decoded

cdef extern from "core/alloc.h" nogil:
    void* draken_malloc(size_t n) nogil
    void  draken_free(void* p) nogil

cdef extern from "vectors/_vector_bridge.h":
    int draken_vector_mark_dict_sorted(PyObject* obj)

cdef extern from "ipc_deserialize.hpp" namespace "opteryx":
    cdef enum IpcKind:
        IpcKind_Int64   "opteryx::IpcKind::Int64"
        IpcKind_Float32 "opteryx::IpcKind::Float32"
        IpcKind_Float64 "opteryx::IpcKind::Float64"
        IpcKind_Bool    "opteryx::IpcKind::Bool"
        IpcKind_Int128  "opteryx::IpcKind::Int128"

    cdef struct DecodedFixedColumn:
        IpcKind  kind
        uint32_t num_rows
        void*    data
        uint32_t data_len   # compact payload bytes (K * element_size, K <= num_rows)
        uint8_t* null_bitmap
        int      status
        uint8_t  tag
        uint8_t  decimal_precision   # DECIMAL128 only
        uint8_t  decimal_scale       # DECIMAL128 only

    void deserialize_fixed_column(const uint8_t* data, int64_t length,
                                  DecodedFixedColumn& out) nogil

    void deserialize_row_group_fixed(CppMemoryPool& pool,
                                     const int64_t* ref_ids,
                                     size_t n_cols,
                                     DecodedFixedColumn* out) nogil

# Status codes mirror DeserializeStatus in ipc_deserialize.hpp. Anything
# non-zero except kStatusNotHandled is a hard error; kStatusNotHandled means
# the C++ side identified a dict/string tag and we fall back to Cython.
DEF STATUS_OK           = 0
DEF STATUS_TRUNCATED    = 1
DEF STATUS_OOM          = 2
DEF STATUS_UNKNOWN_TAG  = 3
DEF STATUS_NOT_HANDLED  = 4

# Type tags — must match ipc_serialize.hpp
DEF TAG_INT64       = 1
DEF TAG_INT32       = 2
DEF TAG_FLOAT32     = 3
DEF TAG_FLOAT64     = 4
DEF TAG_BOOL        = 5
# 6 and 7 (strings) and 11 (lists) are retired.
DEF TAG_INT64_DICT  = 8
DEF TAG_FLOAT32_DICT = 9
DEF TAG_FLOAT64_DICT = 10
DEF TAG_INT128      = 12
# E33 — unsigned, plain (exact declared width, never widened) and dict.
DEF TAG_UINT8       = 13
DEF TAG_UINT16      = 14
DEF TAG_UINT32      = 15
DEF TAG_UINT64      = 16
DEF TAG_UINT8_DICT  = 17
DEF TAG_UINT16_DICT = 18
DEF TAG_UINT32_DICT = 19
DEF TAG_UINT64_DICT = 20
# E33 — signed narrow, plain (exact declared width, never widened) and dict.
# TAG_INT32_EXACT is distinct from TAG_INT32 (2), which is the legacy widening
# tag still used for int32-backed DECIMAL.
DEF TAG_INT8        = 21
DEF TAG_INT16       = 22
DEF TAG_INT32_EXACT = 23
DEF TAG_INT8_DICT   = 24
DEF TAG_INT16_DICT  = 25
DEF TAG_INT32_DICT  = 26


cdef inline const uint8_t* _read_u32(const uint8_t* p, uint32_t* out) noexcept nogil:
    out[0] = ((<uint32_t>p[0])       |
              (<uint32_t>p[1] <<  8)  |
              (<uint32_t>p[2] << 16)  |
              (<uint32_t>p[3] << 24))
    return p + 4


# ─── Fixed-column wrapper ─────────────────────────────────────────────────────

cdef inline Vector _wrap_decoded_bool(DecodedFixedColumn& dc):
    """Wrap a TAG_BOOL fixed column into a bit-packed DRAKEN_BOOL Vector.

    The IPC payload carries K present (non-null) values bit-packed 1 bit/value
    LSB-first (rugo's serialize_bool). DRAKEN_BOOL wants a POSITIONAL bit-packed
    buffer of (num_rows + 7) // 8 bytes with row i at bit i.

      Non-nullable: K == num_rows, so the compact payload is already positional —
                    wrap dc.data directly.
      Nullable:     K < num_rows; scatter the K present bits to their row
                    positions (null rows stay 0; the validity bitmap masks them).
    """
    cdef uint32_t num_rows = dc.num_rows
    cdef uint32_t pos_bytes = (num_rows + 7) >> 3
    cdef void*    pos_data
    cdef uint8_t* src
    cdef uint8_t* dst
    cdef uint32_t row_i
    cdef uint32_t compact_i

    if dc.null_bitmap == NULL or num_rows == 0:
        # Non-nullable (or empty): compact payload == positional payload.
        return _vector_from_decoded(dc.data, dc.null_bitmap, num_rows, DRAKEN_BOOL)

    pos_data = draken_malloc(<size_t>(pos_bytes if pos_bytes > 0 else 1))
    if pos_data == NULL:
        draken_free(dc.data)
        draken_free(dc.null_bitmap)
        raise MemoryError()
    memset(<uint8_t*>pos_data, 0, <size_t>(pos_bytes if pos_bytes > 0 else 1))

    src = <uint8_t*>dc.data   # may be NULL when every row is null (K == 0)
    dst = <uint8_t*>pos_data
    compact_i = 0
    if src != NULL:
        for row_i in range(num_rows):
            if (dc.null_bitmap[row_i >> 3] >> (row_i & 7)) & 1:
                if (src[compact_i >> 3] >> (compact_i & 7)) & 1:
                    dst[row_i >> 3] |= <uint8_t>(1 << (row_i & 7))
                compact_i += 1
    draken_free(dc.data)
    return _vector_from_decoded(pos_data, dc.null_bitmap, num_rows, DRAKEN_BOOL)


cdef inline Vector _wrap_decoded_fixed(DecodedFixedColumn& dc):
    """Transfer ownership of draken_malloc'd buffers in dc into a new Vector.

    Parquet omits null rows from the value stream, so dc.data may be a COMPACT
    buffer of K present values (K <= num_rows). The Draken model requires a
    POSITIONAL buffer of num_rows slots (row i at slot i), with null slots holding
    zero. When dc.null_bitmap is set and data_len < num_rows * element_size we
    scatter the compact values to their row positions here, at the Draken boundary.
    Bool columns are bit-packed (byte count doesn't map 1:1 to rows) and need a
    bit-granular scatter, so they are handled separately by _wrap_decoded_bool.
    """
    cdef DrakenType dtype
    cdef uint32_t elem_size
    cdef bint is_decimal128 = False
    cdef Vector v128s
    cdef Vector vout
    if dc.kind == IpcKind_Int64:
        dtype = DRAKEN_INT64
        elem_size = 8
    elif dc.kind == IpcKind_Float64:
        dtype = DRAKEN_FLOAT64
        elem_size = 8
    elif dc.kind == IpcKind_Float32:
        dtype = DRAKEN_FLOAT32
        elem_size = 4
    elif dc.kind == IpcKind_Bool:
        # Bit-packed; the byte count doesn't map 1:1 to rows, so the generic
        # byte-granular scatter below cannot serve it. Handle it bit-wise.
        return _wrap_decoded_bool(dc)
    elif dc.kind == IpcKind_Int128:
        # DECIMAL128: 16-byte __int128 per slot. Scatter (compact→positional) handled
        # below. After building the vector we attach the (precision, scale) descriptor
        # so it emerges as a properly-typed DRAKEN_DECIMAL128 with a LogicalType.
        dtype = DRAKEN_DECIMAL128
        elem_size = 16
        is_decimal128 = True
    else:
        draken_free(dc.data)
        draken_free(dc.null_bitmap)
        raise ValueError(f"Unexpected IpcKind from C++ deserialiser: {<int>dc.kind}")

    # Scatter compact → positional when the buffer is shorter than num_rows * elem_size.
    # This happens for nullable plain-encoded columns (Parquet stores K < N values).
    cdef uint32_t full_bytes = dc.num_rows * elem_size
    cdef void*    pos_data
    cdef uint8_t* src
    cdef uint8_t* dst
    cdef uint32_t row_i
    cdef uint32_t compact_i
    cdef uint8_t  bit

    if (elem_size > 0
            and dc.null_bitmap != NULL
            and dc.data_len < full_bytes
            and dc.num_rows > 0):
        # Allocate a full num_rows * elem_size positional buffer, zero-filled.
        pos_data = draken_malloc(<size_t>full_bytes)
        if pos_data == NULL:
            draken_free(dc.data)
            draken_free(dc.null_bitmap)
            raise MemoryError()
        memset(<uint8_t*>pos_data, 0, <size_t>full_bytes)
        # Scatter: walk every row, copy the next compact value when the row is valid.
        src = <uint8_t*>dc.data
        dst = <uint8_t*>pos_data
        compact_i = 0
        for row_i in range(dc.num_rows):
            bit = (dc.null_bitmap[row_i >> 3] >> (row_i & 7)) & 1
            if bit:
                memcpy(dst + row_i * elem_size,
                       src + compact_i * elem_size,
                       elem_size)
                compact_i += 1
        draken_free(dc.data)
        v128s = _vector_from_decoded(pos_data, dc.null_bitmap, dc.num_rows, dtype)
        if is_decimal128 and dc.num_rows > 0:
            v128s._nb.set_decimal_descriptor(dc.decimal_precision, dc.decimal_scale)
        return v128s

    vout = _vector_from_decoded(dc.data, dc.null_bitmap, dc.num_rows, dtype)
    if is_decimal128 and dc.num_rows > 0:
        vout._nb.set_decimal_descriptor(dc.decimal_precision, dc.decimal_scale)
    return vout


# ─── Numeric dict builders ────────────────────────────────────────────────────

cdef object _build_numeric_dict_int64(const uint8_t* p, uint32_t num_rows,
                                       const uint8_t* null_bitmap, uint32_t null_bitmap_len):
    """Deserialize TAG_INT64_DICT preserving dict encoding via dict_int64_from_decoded."""
    cdef uint32_t dict_size
    p = _read_u32(p, &dict_size)
    cdef uint8_t code_width = p[0]
    p += 1
    cdef uint8_t is_sorted = p[0]   # sorted-dictionary hint
    p += 1
    cdef uint32_t codes_len
    p = _read_u32(p, &codes_len)
    cdef const uint8_t* codes_ptr = p
    p += codes_len
    cdef uint32_t values_len
    p = _read_u32(p, &values_len)
    # Keep dict_src as uint8_t* — the buffer is byte-stream data with no
    # guaranteed 8-byte alignment.  Casting to int64_t* triggers UBSAN
    # "misaligned load"; memcpy handles alignment correctly regardless.
    cdef const uint8_t* dict_src = p

    # draken_malloc dict values — transferred to _dict_i64_from_decoded
    cdef void* dict_vals = draken_malloc(<size_t>dict_size * sizeof(int64_t))
    if dict_vals == NULL:
        raise MemoryError()
    memcpy(dict_vals, dict_src, <size_t>dict_size * sizeof(int64_t))

    # draken_malloc uint32_t codes (expand from variable-width packed) — transferred
    cdef uint32_t* codes_buf = <uint32_t*>draken_malloc(<size_t>num_rows * sizeof(uint32_t))
    if codes_buf == NULL:
        draken_free(dict_vals)
        raise MemoryError()

    # Codes are packed bytes with no alignment guarantee — use memcpy to read
    # each code to avoid UBSAN "misaligned load" on the uint16/uint32 casts.
    cdef uint32_t i
    cdef uint16_t tmp16
    cdef uint32_t tmp32
    if code_width == 1:
        for i in range(num_rows):
            codes_buf[i] = <uint32_t>codes_ptr[i]
    elif code_width == 2:
        for i in range(num_rows):
            memcpy(&tmp16, codes_ptr + i * 2, 2)
            codes_buf[i] = <uint32_t>tmp16
    else:  # code_width == 4
        for i in range(num_rows):
            memcpy(&tmp32, codes_ptr + i * 4, 4)
            codes_buf[i] = tmp32

    # draken_malloc validity — transferred to _dict_i64_from_decoded
    cdef uint8_t* validity_buf = NULL
    if null_bitmap_len > 0:
        validity_buf = <uint8_t*>draken_malloc(null_bitmap_len)
        if validity_buf == NULL:
            draken_free(codes_buf)
            draken_free(dict_vals)
            raise MemoryError()
        memcpy(validity_buf, null_bitmap, null_bitmap_len)

    # All three buffers are now draken_malloc'd; ownership transferred on call.
    cdef Vector _v = _dict_i64_from_decoded(dict_vals, dict_size, codes_buf, num_rows, validity_buf)
    if is_sorted:
        draken_vector_mark_dict_sorted(<PyObject*>_v._nb)
    return _v


cdef object _build_numeric_dict_float32(const uint8_t* p, uint32_t num_rows,
                                         const uint8_t* null_bitmap, uint32_t null_bitmap_len):
    """Deserialize TAG_FLOAT32_DICT — expand to dense."""
    cdef uint32_t dict_size
    p = _read_u32(p, &dict_size)
    cdef uint8_t code_width = p[0]
    p += 1
    p += 1   # is_sorted byte: float dicts densify, hint unused (skip to stay in sync)
    cdef uint32_t codes_len
    p = _read_u32(p, &codes_len)
    cdef const uint8_t* codes_ptr = p
    p += codes_len
    cdef uint32_t values_len
    p = _read_u32(p, &values_len)
    # Keep dict_src as uint8_t* — byte-stream with no guaranteed 4-byte alignment.
    # Use memcpy to extract each float value to avoid UBSAN misaligned load.
    cdef const uint8_t* dict_src = p

    cdef void* expanded = draken_malloc(<size_t>num_rows * sizeof(float))
    if expanded == NULL:
        raise MemoryError()
    cdef float* dst = <float*>expanded
    cdef uint32_t i
    cdef uint16_t tmp16
    cdef uint32_t tmp32
    cdef float ftmp
    if code_width == 1:
        for i in range(num_rows):
            memcpy(&ftmp, dict_src + <size_t>codes_ptr[i] * 4, 4)
            dst[i] = ftmp
    elif code_width == 2:
        for i in range(num_rows):
            memcpy(&tmp16, codes_ptr + i * 2, 2)
            memcpy(&ftmp, dict_src + <size_t>tmp16 * 4, 4)
            dst[i] = ftmp
    else:
        for i in range(num_rows):
            memcpy(&tmp32, codes_ptr + i * 4, 4)
            memcpy(&ftmp, dict_src + <size_t>tmp32 * 4, 4)
            dst[i] = ftmp

    cdef uint8_t* validity_buf = NULL
    if null_bitmap_len > 0:
        validity_buf = <uint8_t*>draken_malloc(null_bitmap_len)
        if validity_buf == NULL:
            draken_free(expanded)
            raise MemoryError()
        memcpy(validity_buf, null_bitmap, null_bitmap_len)

    return _vector_from_decoded(expanded, validity_buf, num_rows, DRAKEN_FLOAT32)


cdef object _build_numeric_dict_float64(const uint8_t* p, uint32_t num_rows,
                                         const uint8_t* null_bitmap, uint32_t null_bitmap_len):
    """Deserialize TAG_FLOAT64_DICT — expand to dense."""
    cdef uint32_t dict_size
    p = _read_u32(p, &dict_size)
    cdef uint8_t code_width = p[0]
    p += 1
    p += 1   # is_sorted byte: float dicts densify, hint unused (skip to stay in sync)
    cdef uint32_t codes_len
    p = _read_u32(p, &codes_len)
    cdef const uint8_t* codes_ptr = p
    p += codes_len
    cdef uint32_t values_len
    p = _read_u32(p, &values_len)
    # Keep dict_src as uint8_t* — byte-stream with no guaranteed 8-byte alignment.
    # Use memcpy to extract each double value to avoid UBSAN misaligned load.
    cdef const uint8_t* dict_src = p

    cdef void* expanded = draken_malloc(<size_t>num_rows * sizeof(double))
    if expanded == NULL:
        raise MemoryError()
    cdef double* dst = <double*>expanded
    cdef uint32_t i
    cdef uint16_t tmp16
    cdef uint32_t tmp32
    cdef double dtmp
    if code_width == 1:
        for i in range(num_rows):
            memcpy(&dtmp, dict_src + <size_t>codes_ptr[i] * 8, 8)
            dst[i] = dtmp
    elif code_width == 2:
        for i in range(num_rows):
            memcpy(&tmp16, codes_ptr + i * 2, 2)
            memcpy(&dtmp, dict_src + <size_t>tmp16 * 8, 8)
            dst[i] = dtmp
    else:
        for i in range(num_rows):
            memcpy(&tmp32, codes_ptr + i * 4, 4)
            memcpy(&dtmp, dict_src + <size_t>tmp32 * 8, 8)
            dst[i] = dtmp

    cdef uint8_t* validity_buf = NULL
    if null_bitmap_len > 0:
        validity_buf = <uint8_t*>draken_malloc(null_bitmap_len)
        if validity_buf == NULL:
            draken_free(expanded)
            raise MemoryError()
        memcpy(validity_buf, null_bitmap, null_bitmap_len)

    return _vector_from_decoded(expanded, validity_buf, num_rows, DRAKEN_FLOAT64)


# ─── E33: exact-width integer builders ───────────────────────────────────────
# Unsigned plain (13-16) / dict (17-20) and signed narrow plain (21-23) / dict
# (24-26) tags are not routed through the C++ fast path (ipc_deserialize.hpp only
# knows tags 1-5); they're new enough tags that adding them there is deferred,
# mirroring how dict tags 8-10 already stay on this Cython path.
# elem_bytes (1/2/4/8) always matches the declared width exactly — these never
# widen, unlike the int32->int64 convention the legacy builders above use.
#
# Both builders are parameterized by (elem_bytes, dtype) and are signedness-
# agnostic: the bytes on the wire are already the value at the declared width in
# whichever domain the column is, so only the DrakenType tag differs.

cdef object _build_numeric_plain_narrow(const uint8_t* p, uint32_t num_rows,
                                      const uint8_t* null_bitmap, uint32_t null_bitmap_len,
                                      int elem_bytes, DrakenType dtype):
    """Deserialize an exact-width plain column (uint8/16/32/64, int8/16/32),
    scattering compact->positional
    exactly like _wrap_decoded_fixed does for the C++ fast-path tags."""
    cdef uint32_t data_len
    p = _read_u32(p, &data_len)
    cdef uint32_t full_bytes = num_rows * <uint32_t>elem_bytes
    cdef void* pos_data = draken_malloc(<size_t>(full_bytes if full_bytes > 0 else 1))
    if pos_data == NULL:
        raise MemoryError()

    cdef uint8_t* dst = <uint8_t*>pos_data
    cdef uint32_t row_i
    cdef uint32_t compact_i
    cdef uint8_t bit
    if null_bitmap_len > 0 and data_len < full_bytes and num_rows > 0:
        memset(dst, 0, <size_t>full_bytes)
        compact_i = 0
        for row_i in range(num_rows):
            bit = (null_bitmap[row_i >> 3] >> (row_i & 7)) & 1
            if bit:
                memcpy(dst + row_i * elem_bytes, p + <size_t>compact_i * elem_bytes, elem_bytes)
                compact_i += 1
    elif full_bytes > 0:
        memcpy(dst, p, <size_t>full_bytes)

    cdef uint8_t* validity_buf = NULL
    if null_bitmap_len > 0:
        validity_buf = <uint8_t*>draken_malloc(null_bitmap_len)
        if validity_buf == NULL:
            draken_free(pos_data)
            raise MemoryError()
        memcpy(validity_buf, null_bitmap, null_bitmap_len)

    return _vector_from_decoded(pos_data, validity_buf, num_rows, dtype)


cdef object _build_numeric_dict_narrow(const uint8_t* p, uint32_t num_rows,
                                     const uint8_t* null_bitmap, uint32_t null_bitmap_len,
                                     int elem_bytes, DrakenType dtype):
    """Deserialize an exact-width dict column (uint8/16/32/64, int8/16/32),
    preserving dict encoding via
    dict_from_decoded (generic analogue of _build_numeric_dict_int64)."""
    cdef uint32_t dict_size
    p = _read_u32(p, &dict_size)
    cdef uint8_t code_width = p[0]
    p += 1
    cdef uint8_t is_sorted = p[0]
    p += 1
    cdef uint32_t codes_len
    p = _read_u32(p, &codes_len)
    cdef const uint8_t* codes_ptr = p
    p += codes_len
    cdef uint32_t values_len
    p = _read_u32(p, &values_len)
    cdef const uint8_t* dict_src = p

    cdef void* dict_vals = draken_malloc(<size_t>dict_size * <size_t>elem_bytes)
    if dict_vals == NULL:
        raise MemoryError()
    memcpy(dict_vals, dict_src, <size_t>dict_size * <size_t>elem_bytes)

    cdef uint32_t* codes_buf = <uint32_t*>draken_malloc(<size_t>num_rows * sizeof(uint32_t))
    if codes_buf == NULL:
        draken_free(dict_vals)
        raise MemoryError()

    cdef uint32_t i
    cdef uint16_t tmp16
    cdef uint32_t tmp32
    if code_width == 1:
        for i in range(num_rows):
            codes_buf[i] = <uint32_t>codes_ptr[i]
    elif code_width == 2:
        for i in range(num_rows):
            memcpy(&tmp16, codes_ptr + i * 2, 2)
            codes_buf[i] = <uint32_t>tmp16
    else:
        for i in range(num_rows):
            memcpy(&tmp32, codes_ptr + i * 4, 4)
            codes_buf[i] = tmp32

    cdef uint8_t* validity_buf = NULL
    if null_bitmap_len > 0:
        validity_buf = <uint8_t*>draken_malloc(null_bitmap_len)
        if validity_buf == NULL:
            draken_free(codes_buf)
            draken_free(dict_vals)
            raise MemoryError()
        memcpy(validity_buf, null_bitmap, null_bitmap_len)

    cdef Vector _v = _dict_from_decoded(dict_vals, dict_size, codes_buf, num_rows, validity_buf, dtype)
    if is_sorted:
        draken_vector_mark_dict_sorted(<PyObject*>_v._nb)
    return _v


# ─── Public deserialization entry points ──────────────────────────────────────

cpdef object deserialize_column(int64_t ref_id, MemoryPool pool):
    """Deserialize one IPC blob from MemoryPool into a Draken vector.

    Uses the Cython-native pool surface: reads the raw pointer under a latch
    (preventing concurrent compaction from moving the segment), parses
    directly from pool memory with no intermediate ``bytes`` copy, then
    unlatches in a finally block.

    Fixed-width tags (int64, int32→int64, float32, float64, bool) are
    dispatched into the C++ deserialiser, which performs the destination
    malloc + memcpy with the GIL released and returns owned buffers that
    `_wrap_decoded_fixed` slots into a Draken Vector.

    Dict tags (8..10) still parse in this Cython function.
    """
    cdef ReadResult r
    cdef const uint8_t* p
    cdef uint8_t tag
    cdef uint32_t num_rows
    cdef uint32_t null_bitmap_len
    cdef const uint8_t* null_bitmap
    cdef object result
    cdef DecodedFixedColumn dc

    with nogil:
        r = pool.read(ref_id, True)  # latch=True pins the segment

    if r.length == 0:
        with nogil:
            pool.unlatch(ref_id)
        raise ValueError(f"Failed to read ref_id {ref_id} from MemoryPool")

    try:
        p = <const uint8_t*>r.ptr

        # Peek the tag (one byte) so we know whether to dispatch to C++ or
        # take the Cython dict/string path. Reading one byte from latched pool
        # memory is essentially free.
        tag = p[0]

        if (tag == TAG_INT64 or tag == TAG_INT32 or tag == TAG_FLOAT32
                or tag == TAG_FLOAT64 or tag == TAG_BOOL):
            # Fixed-width: full IPC parse + malloc + memcpy happens in C++
            # with the GIL released. The destination buffers come back already
            # owned-by-draken_malloc; we transfer them into a Vector under the GIL.
            with nogil:
                deserialize_fixed_column(<const uint8_t*>r.ptr, r.length, dc)

            if dc.status != STATUS_OK:
                # All non-OK statuses on a fixed-width tag are hard errors —
                # the kStatusNotHandled path is unreachable here because we
                # only call C++ for tags in the fixed-width range.
                draken_free(dc.data)
                draken_free(dc.null_bitmap)
                if dc.status == STATUS_OOM:
                    raise MemoryError()
                raise ValueError(
                    f"C++ IPC deserialise failed: tag={tag} status={dc.status}"
                )
            result = _wrap_decoded_fixed(dc)
        else:
            # Dict / string tags — parse in Cython as before. Advance past the
            # IPC header to the type-specific body.
            p += 1
            p = _read_u32(p, &num_rows)
            p = _read_u32(p, &null_bitmap_len)
            null_bitmap = p
            p += null_bitmap_len

            if tag == TAG_INT64_DICT:
                result = _build_numeric_dict_int64(p, num_rows, null_bitmap, null_bitmap_len)
            elif tag == TAG_FLOAT32_DICT:
                result = _build_numeric_dict_float32(p, num_rows, null_bitmap, null_bitmap_len)
            elif tag == TAG_FLOAT64_DICT:
                result = _build_numeric_dict_float64(p, num_rows, null_bitmap, null_bitmap_len)
            elif tag == TAG_UINT8:
                result = _build_numeric_plain_narrow(p, num_rows, null_bitmap, null_bitmap_len, 1, DRAKEN_UINT8)
            elif tag == TAG_UINT16:
                result = _build_numeric_plain_narrow(p, num_rows, null_bitmap, null_bitmap_len, 2, DRAKEN_UINT16)
            elif tag == TAG_UINT32:
                result = _build_numeric_plain_narrow(p, num_rows, null_bitmap, null_bitmap_len, 4, DRAKEN_UINT32)
            elif tag == TAG_UINT64:
                result = _build_numeric_plain_narrow(p, num_rows, null_bitmap, null_bitmap_len, 8, DRAKEN_UINT64)
            elif tag == TAG_UINT8_DICT:
                result = _build_numeric_dict_narrow(p, num_rows, null_bitmap, null_bitmap_len, 1, DRAKEN_UINT8)
            elif tag == TAG_UINT16_DICT:
                result = _build_numeric_dict_narrow(p, num_rows, null_bitmap, null_bitmap_len, 2, DRAKEN_UINT16)
            elif tag == TAG_UINT32_DICT:
                result = _build_numeric_dict_narrow(p, num_rows, null_bitmap, null_bitmap_len, 4, DRAKEN_UINT32)
            elif tag == TAG_UINT64_DICT:
                result = _build_numeric_dict_narrow(p, num_rows, null_bitmap, null_bitmap_len, 8, DRAKEN_UINT64)
            elif tag == TAG_INT8:
                result = _build_numeric_plain_narrow(p, num_rows, null_bitmap, null_bitmap_len, 1, DRAKEN_INT8)
            elif tag == TAG_INT16:
                result = _build_numeric_plain_narrow(p, num_rows, null_bitmap, null_bitmap_len, 2, DRAKEN_INT16)
            elif tag == TAG_INT32_EXACT:
                result = _build_numeric_plain_narrow(p, num_rows, null_bitmap, null_bitmap_len, 4, DRAKEN_INT32)
            elif tag == TAG_INT8_DICT:
                result = _build_numeric_dict_narrow(p, num_rows, null_bitmap, null_bitmap_len, 1, DRAKEN_INT8)
            elif tag == TAG_INT16_DICT:
                result = _build_numeric_dict_narrow(p, num_rows, null_bitmap, null_bitmap_len, 2, DRAKEN_INT16)
            elif tag == TAG_INT32_DICT:
                result = _build_numeric_dict_narrow(p, num_rows, null_bitmap, null_bitmap_len, 4, DRAKEN_INT32)
            else:
                raise ValueError(f"Unknown IPC type tag: {tag}")
    finally:
        with nogil:
            pool.unlatch(ref_id)

    return result


cpdef dict deserialize_row_group(dict ref_ids, MemoryPool pool):
    """Deserialize all columns for a row group from MemoryPool into Draken vectors.

    Fixed-width columns (tags 1..5) are deserialised in a single batched C++
    call that performs pool.read/parse/malloc/memcpy/unlatch for every column
    in one nogil window — collapsing per-column GIL transitions from O(n) to
    O(1) per row group.

    Dict columns (tags 8..10) come back as ``kStatusNotHandled`` from
    the batched driver (which unlatches them) and are then routed through the
    existing single-column ``deserialize_column`` path, which re-latches under
    the pool's internal mutex and parses in Cython.
    """
    cdef Py_ssize_t n = len(ref_ids)
    cdef dict row_group = {}
    if n == 0:
        return row_group

    cdef list names = list(ref_ids.keys())
    cdef vector[int64_t] refs
    cdef DecodedFixedColumn* outs
    cdef Py_ssize_t i
    cdef bytes col_name
    cdef int64_t ref_id
    cdef int status
    cdef object vec

    refs.reserve(n)
    for r in ref_ids.values():
        refs.push_back(<int64_t>r)

    outs = <DecodedFixedColumn*>malloc(<size_t>n * sizeof(DecodedFixedColumn))
    if outs == NULL:
        raise MemoryError()

    i = 0
    try:
        with nogil:
            deserialize_row_group_fixed(
                pool._pool[0], refs.data(), <size_t>n, outs
            )

        for i in range(n):
            col_name = names[i]
            ref_id = refs[i]
            status = outs[i].status

            if status == STATUS_OK:
                vec = _wrap_decoded_fixed(outs[i])
            elif status == STATUS_NOT_HANDLED:
                # Dict / string tag — fall back to the Cython per-column path
                # which re-latches the (still-pinned-by-its-own-ref) segment.
                vec = deserialize_column(ref_id, pool)
            elif status == STATUS_OOM:
                raise MemoryError()
            else:
                raise ValueError(
                    f"C++ batched IPC deserialise failed: "
                    f"ref={ref_id} status={status} tag={outs[i].tag}"
                )

            row_group[col_name] = vec
            with nogil:
                pool.release(ref_id)
    except BaseException:
        # deserialize_row_group_fixed already read/unlatched every column in
        # the batch before returning (see ipc_deserialize.cpp), so a raise at
        # column i leaves refs[i:] committed-but-unreleased in the pool for
        # the rest of the query. Release them here or they sit pinned until
        # the whole MemoryPool is torn down at query end. Best-effort: a
        # ref_id that was never validly committed (e.g. the bad-ref-id status
        # path) will itself raise on release — swallow that so it can't mask
        # the original exception we're propagating.
        for j in range(i, n):
            try:
                with nogil:
                    pool.release(<int64_t>refs[j])
            except Exception:
                pass
        raise
    finally:
        free(outs)

    return row_group
