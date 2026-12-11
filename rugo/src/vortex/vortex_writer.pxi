# distutils: language = c++
#
# Python/Cython edge for the rugo Vortex writer (vortex/_vortex_writer.hpp,
# docs/VORTEX_FORMAT_PROPOSAL.md §9.12).
#
# write_vortex(morsel, posture="local") -> bytes
#
# Reads each column's DrakenVector in LOGICAL ROW ORDER (data[selection[i]]) into a
# contiguous buffer and hands plain typed buffers plus the (already logical-row-indexed)
# validity mask to the pure-C++ writer. As with the parquet writer, this is the only place
# vectors are touched.

from libc.stdint cimport uint8_t, uint16_t, uint32_t, uint64_t
from libcpp.string cimport string
from libcpp.vector cimport vector

from cpython.bytes cimport PyBytes_FromStringAndSize

cdef extern from "vortex/_vortex_writer.hpp":
    cdef enum class VxKind "rugo::vortex::writer::Kind":
        I8, I16, I32, I64, U8, U16, U32, U64, F32, F64, Bool, Utf8, Binary, Date, Timestamp, Decimal

    cdef cppclass VxStr "rugo::vortex::writer::Str":
        const uint8_t* ptr
        uint32_t len

    cdef cppclass VxColumnIn "rugo::vortex::writer::ColumnIn":
        VxColumnIn()
        string name
        VxKind kind
        const void* values
        const VxStr* strs
        const uint8_t* validity
        uint8_t time_unit
        uint8_t precision
        uint8_t scale

    cdef enum class VxPosture "rugo::vortex::writer::Posture":
        Local, Remote

    vector[uint8_t] vx_write_vortex "rugo::vortex::writer::write_vortex"(
        const vector[VxColumnIn]& cols, uint64_t nrows, VxPosture posture) except + nogil


cdef void _vx_gather(const uint8_t* src, const uint32_t* sel, uint64_t n, size_t width,
                     uint8_t* dst) noexcept nogil:
    cdef uint64_t j
    if width == 8:
        for j in range(n):
            (<uint64_t*>dst)[j] = (<const uint64_t*>src)[sel[j]]
    elif width == 4:
        for j in range(n):
            (<uint32_t*>dst)[j] = (<const uint32_t*>src)[sel[j]]
    elif width == 2:
        for j in range(n):
            (<uint16_t*>dst)[j] = (<const uint16_t*>src)[sel[j]]
    elif width == 16:
        for j in range(n):
            memcpy(dst + j * 16, src + <size_t>sel[j] * 16, 16)
    else:
        for j in range(n):
            dst[j] = src[sel[j]]


cdef uint8_t _vx_time_unit(str col, object unit) except 255:
    # Vortex TimeUnit byte; the stored int64 is kept in its own unit, never rescaled.
    if unit == "ns":
        return 0
    if unit == "us":
        return 1
    if unit == "ms":
        return 2
    if unit == "s":
        return 3
    raise ValueError("write_vortex: TIMESTAMP column %r has unit %r, which has no Vortex "
                     "TimeUnit" % (col, unit))


def write_vortex(Morsel morsel not None, str posture="local") -> bytes:
    """Encode a Morsel as a Vortex file (the core2025.10.0 edition floor) and return its bytes.

    Columns: INT8-64, UINT8-64, FLOAT32/64, BOOL, VARCHAR, VARBINARY, DATE32 and TIMESTAMP64
    (written as the vortex.date / vortex.timestamp extensions, the int64 kept in its own unit,
    no time zone). Any other type, and an IPv4-annotated UINT32, is refused by name. Every
    column is nullable.

    Layout: one chunk per 65 536 rows; a vortex.stats zone table per column (8 192-row zones);
    file statistics per column (min, max, null count, NaN count for floats, the integer sum,
    and sortedness when the column has no nulls).

    posture: where the file will be read from (§9.12.11 F1). "local" writes strings as dict or
    varbinview. "remote" also tries FSST, on string chunks and on dict values, and keeps it only
    when smaller. Any other value raises ValueError.
    """
    cdef VxPosture vx_posture
    if posture == "local":
        vx_posture = VxPosture.Local
    elif posture == "remote":
        vx_posture = VxPosture.Remote
    else:
        raise ValueError("write_vortex: posture must be 'local' or 'remote', not %r" % (posture,))
    cdef Py_ssize_t ncols = morsel._num_columns()
    cdef uint64_t nrows = morsel.num_rows
    cdef list names = morsel._col_names
    cdef vector[VxColumnIn] cols
    cdef vector[vector[uint8_t]] fixed_store
    cdef vector[vector[VxStr]] str_store
    fixed_store.reserve(ncols)  # the writer keeps pointers into these: never reallocate
    str_store.reserve(ncols)
    cdef list keepalive = []

    cdef Vector v
    cdef const DrakenVector* dv
    cdef const uint32_t* sel
    cdef DrakenType t
    cdef VxColumnIn ci
    cdef size_t width
    cdef uint64_t j
    cdef uint32_t p
    cdef const uint8_t* srcb
    cdef DrakenStringArena* arena
    cdef const DrakenStringSlot* slot
    cdef VxStr* strs
    cdef str col
    cdef object lk

    for i in range(ncols):
        v = morsel._get_column(i)
        keepalive.append(v)
        dv = v.unified()
        sel = dv.selection
        t = dv.type
        col = names[i].decode("utf-8") if type(names[i]) is bytes else names[i]

        ci = VxColumnIn()
        ci.name = col.encode("utf-8")
        ci.validity = dv.validity
        ci.values = NULL
        ci.strs = NULL
        ci.time_unit = 1

        width = 0
        if t == DRAKEN_INT8:
            ci.kind = VxKind.I8; width = 1
        elif t == DRAKEN_INT16:
            ci.kind = VxKind.I16; width = 2
        elif t == DRAKEN_INT32:
            ci.kind = VxKind.I32; width = 4
        elif t == DRAKEN_INT64:
            ci.kind = VxKind.I64; width = 8
        elif t == DRAKEN_UINT8:
            ci.kind = VxKind.U8; width = 1
        elif t == DRAKEN_UINT16:
            ci.kind = VxKind.U16; width = 2
        elif t == DRAKEN_UINT32:
            lk = v._nb.logical_type_kind
            if lk is not None and <int>lk.value == _DRAKEN_LK_IPV4:
                # A bare u32 would read back as an integer: well-formed, wrong type.
                raise ValueError("write_vortex: column %r is IPV4, which Vortex has no type for"
                                 % (col,))
            ci.kind = VxKind.U32; width = 4
        elif t == DRAKEN_UINT64:
            ci.kind = VxKind.U64; width = 8
        elif t == DRAKEN_FLOAT32:
            ci.kind = VxKind.F32; width = 4
        elif t == DRAKEN_FLOAT64:
            ci.kind = VxKind.F64; width = 8
        elif t == DRAKEN_DATE32:
            ci.kind = VxKind.Date; width = 4
        elif t == DRAKEN_TIMESTAMP64:
            ci.kind = VxKind.Timestamp; width = 8
            if v._nb.logical_type_unit is None:
                raise ValueError("write_vortex: TIMESTAMP column %r has no logical-type unit"
                                 % (col,))
            ci.time_unit = _vx_time_unit(col, v._nb.logical_type_unit)
        elif t == DRAKEN_DECIMAL or t == DRAKEN_DECIMAL128:
            if v._nb.logical_type_precision is None or v._nb.logical_type_scale is None:
                raise ValueError("write_vortex: DECIMAL column %r has no precision and scale" % (col,))
            ci.kind = VxKind.Decimal
            ci.precision = <uint8_t><int>v._nb.logical_type_precision
            ci.scale = <uint8_t><int>v._nb.logical_type_scale
            if (t == DRAKEN_DECIMAL) != (ci.precision <= 18):
                # the encoding is chosen by precision; the buffer's width is the type's
                raise ValueError("write_vortex: DECIMAL column %r has precision %d in a %d-byte type"
                                 % (col, ci.precision, 8 if t == DRAKEN_DECIMAL else 16))
            width = 8 if t == DRAKEN_DECIMAL else 16
        elif t == DRAKEN_BOOL:
            ci.kind = VxKind.Bool
            fixed_store.push_back(vector[uint8_t](nrows))
            srcb = <const uint8_t*>dv.data  # bit-packed, LSB-first, by physical index
            with nogil:
                for j in range(nrows):
                    p = sel[j]
                    fixed_store.back()[j] = (srcb[p >> 3] >> (p & 7)) & 1
            ci.values = fixed_store.back().data()
        elif t == DRAKEN_VARCHAR or t == DRAKEN_VARBINARY:
            ci.kind = VxKind.Utf8 if t == DRAKEN_VARCHAR else VxKind.Binary
            arena = <DrakenStringArena*>dv.data
            str_store.push_back(vector[VxStr](nrows))
            strs = str_store.back().data()
            with nogil:
                for j in range(nrows):
                    slot = &arena.slots[sel[j]]
                    strs[j].ptr = <const uint8_t*>str_data(slot, arena.arena)
                    strs[j].len = str_length(slot)
            ci.strs = strs
        else:
            raise ValueError("write_vortex: column %r has draken type %d, which write_vortex "
                             "does not write" % (col, <int>t))

        if width:
            fixed_store.push_back(vector[uint8_t](nrows * width))
            with nogil:
                _vx_gather(<const uint8_t*>dv.data, sel, nrows, width, fixed_store.back().data())
            ci.values = fixed_store.back().data()
        cols.push_back(ci)

    cdef vector[uint8_t] out
    with nogil:
        out = vx_write_vortex(cols, nrows, vx_posture)
    return PyBytes_FromStringAndSize(<const char*>out.data(), out.size())
