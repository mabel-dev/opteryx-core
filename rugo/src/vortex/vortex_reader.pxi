from libc.stdint cimport int8_t, uint8_t, uint16_t, uint32_t, uint64_t
from libcpp cimport bool as cbool
from libcpp.string cimport string
from libcpp.vector cimport vector


cdef extern from "vortex/envelope.hpp" namespace "rugo::vortex":
    # scoped enums: opaque here, read through an <int> cast
    cdef cppclass VxDTypeKind "rugo::vortex::DTypeKind":
        pass
    cdef cppclass VxPType "rugo::vortex::PType":
        pass

    cdef cppclass VxDType "rugo::vortex::DType":
        VxDTypeKind kind
        cbool nullable
        VxPType ptype
        uint8_t precision
        int8_t scale
        uint32_t size
        string ext_id
        string ext_metadata
        vector[string] names
        vector[VxDType] children

    cdef cppclass VxSegmentSpec "rugo::vortex::SegmentSpec":
        uint64_t offset
        uint32_t length
        uint8_t alignment_exponent

    cdef cppclass VxLayout "rugo::vortex::Layout":
        uint16_t encoding
        uint64_t row_count
        string metadata
        vector[VxLayout] children
        vector[uint32_t] segments

    cdef cppclass VxArrayNode "rugo::vortex::ArrayNode":
        uint16_t encoding
        string metadata
        vector[VxArrayNode] children
        vector[uint16_t] buffers

    cdef cppclass VxBufferSpec "rugo::vortex::BufferSpec":
        uint64_t offset
        uint32_t length
        uint8_t alignment_exponent
        uint8_t compression

    cdef cppclass VxFlatArray "rugo::vortex::FlatArray":
        VxArrayNode root
        vector[VxBufferSpec] buffers

    # except + : a malformed file or a refused construct throws std::runtime_error -> RuntimeError.
    cdef cppclass VxFileTail "rugo::vortex::FileTail":
        VxFileTail(const uint8_t* tail, size_t tail_len, uint64_t file_size) except +
        uint16_t version
        VxDType dtype
        VxLayout layout
        vector[string] array_specs
        vector[string] layout_specs
        vector[VxSegmentSpec] segments
        uint64_t row_count()

    VxFlatArray vx_parse_flat_segment "rugo::vortex::parse_flat_segment"(
        const uint8_t* segment, size_t length, size_t array_spec_count) except +


cdef extern from "vortex/decode.hpp" namespace "rugo::vortex":
    int vx_column_draken_type "rugo::vortex::column_draken_type"(const VxDType& dtype, string& refusal)
    AvroColumn vx_decode_column "rugo::vortex::decode_column"(
        const VxFileTail& tail, const uint8_t* file, size_t file_size, size_t field,
        uint64_t begin, uint64_t end) except + nogil


# dtype.fbs `union Type` and `enum PType`, by ordinal.
_VORTEX_DTYPE_KINDS = (None, "null", "bool", "primitive", "decimal", "utf8", "binary", "struct",
                       "list", "extension", "fixed_size_list", "variant", "union", "map",
                       "fixed_size_binary")
_VORTEX_PTYPES = ("u8", "u16", "u32", "u64", "i8", "i16", "i32", "i64", "f16", "f32", "f64")


cdef dict _vortex_dtype_dict(const VxDType& d):
    cdef size_t i
    kind = _VORTEX_DTYPE_KINDS[<int>d.kind]
    out = {"kind": kind, "nullable": bool(d.nullable)}
    if kind == "primitive":
        out["ptype"] = _VORTEX_PTYPES[<int>d.ptype]
    elif kind == "decimal":
        out["precision"] = d.precision
        out["scale"] = d.scale
    elif kind in ("fixed_size_list", "fixed_size_binary"):
        out["size"] = d.size
    elif kind == "extension":
        out["id"] = d.ext_id.decode("utf-8")
        out["metadata"] = <bytes>d.ext_metadata
    if d.names.size() > 0:
        out["names"] = [d.names[i].decode("utf-8") for i in range(d.names.size())]
    if d.children.size() > 0:
        out["children"] = [_vortex_dtype_dict(d.children[i]) for i in range(d.children.size())]
    return out


cdef dict _vortex_layout_dict(const VxFileTail* tail, const VxLayout& l):
    cdef size_t i
    return {
        "encoding": tail.layout_specs[l.encoding].decode("utf-8"),
        "row_count": l.row_count,
        "metadata": <bytes>l.metadata,
        "segments": [l.segments[i] for i in range(l.segments.size())],
        "children": [_vortex_layout_dict(tail, l.children[i]) for i in range(l.children.size())],
    }


cdef void _vortex_count_array(const VxFileTail* tail, const VxArrayNode& a, dict counts):
    cdef size_t i
    name = tail.array_specs[a.encoding].decode("utf-8")
    counts[name] = counts.get(name, 0) + 1
    for i in range(a.children.size()):
        _vortex_count_array(tail, a.children[i], counts)


cdef void _vortex_count_layout(const VxFileTail* tail, const VxLayout& l, const uint8_t* data,
                               dict counts, dict buffer_counts) except *:
    cdef size_t i
    cdef VxFlatArray flat
    cdef const VxSegmentSpec* seg
    if tail.layout_specs[l.encoding] == b"vortex.flat":
        if l.segments.size() != 1:
            raise RuntimeError(f"Vortex: a flat layout has {l.segments.size()} segments, not one")
        seg = &tail.segments[l.segments[0]]
        flat = vx_parse_flat_segment(data + seg.offset, seg.length, tail.array_specs.size())
        _vortex_count_array(tail, flat.root, counts)
        for i in range(flat.buffers.size()):
            name = "lz4" if flat.buffers[i].compression == 1 else "none"
            buffer_counts[name] = buffer_counts.get(name, 0) + 1
    for i in range(l.children.size()):
        _vortex_count_layout(tail, l.children[i], data, counts, buffer_counts)


def read_vortex_metadata(data, uint64_t file_size=0, bint encodings=False):
    """
    A Vortex file's metadata (docs/VORTEX_FORMAT_PROPOSAL.md §2), without decoding any column.

    Parameters:
      data: bytes-like — the whole file, or its last bytes when `file_size` is given. A read
        of the last 64 KiB always covers the postscript; a tail that stops short of the
        footer, dtype or layout segment raises, naming the offset to read from.
      file_size: the file's length when `data` is only its tail; 0 = `data` is the whole file.
      encodings: also walk every flat segment's array tree and count the array encodings
        and buffer compressions the file actually uses. Needs the whole file.

    Returns dict: 'version', 'num_rows', 'dtype' (nested dicts: 'kind', 'nullable', and per
    kind 'ptype' / 'precision' / 'scale' / 'size' / 'id' / 'metadata' / 'names' /
    'children'), 'array_specs' and 'layout_specs' (every id the writer registered, used or
    not), 'segments' ((offset, length, alignment_exponent) tuples), 'layout' (nested dicts:
    'encoding', 'row_count', 'metadata', 'segments', 'children'); with `encodings`, also
    'encodings' and 'buffer_compression' ({name: count}).
    """
    cdef const uint8_t[::1] buf = data
    cdef size_t n = buf.shape[0]
    cdef const uint8_t* ptr = &buf[0] if n > 0 else NULL
    cdef uint64_t size = file_size if file_size else n
    cdef size_t i
    cdef VxFileTail* tail
    if encodings and size != n:
        raise ValueError("read_vortex_metadata: encodings=True needs the whole file, not its tail")
    tail = new VxFileTail(ptr, n, size)
    try:
        result = {
            "version": tail.version,
            "num_rows": tail.row_count(),
            "dtype": _vortex_dtype_dict(tail.dtype),
            "array_specs": [tail.array_specs[i].decode("utf-8") for i in range(tail.array_specs.size())],
            "layout_specs": [tail.layout_specs[i].decode("utf-8") for i in range(tail.layout_specs.size())],
            "segments": [(tail.segments[i].offset, tail.segments[i].length, tail.segments[i].alignment_exponent)
                         for i in range(tail.segments.size())],
            "layout": _vortex_layout_dict(tail, tail.layout),
        }
        if encodings:
            counts = {}
            buffer_counts = {}
            _vortex_count_layout(tail, tail.layout, ptr, counts, buffer_counts)
            result["encodings"] = counts
            result["buffer_compression"] = buffer_counts
        return result
    finally:
        del tail


def read_vortex(data, columns=None, uint64_t rows_per_batch=65536):
    """
    Read a Vortex file into Draken vectors, `rows_per_batch` rows at a time
    (docs/VORTEX_FORMAT_PROPOSAL.md; the encodings implemented so far are listed in
    rugo/src/vortex/decode.hpp — any other is refused by name).

    Parameters:
      data: bytes-like — the whole file.
      columns: top-level column names to read; None = every column.
      rows_per_batch: rows per batch; every column of a batch covers the same rows.

    Returns dict: 'column_names', 'batches' (one list of Draken Vectors per batch),
    'batch_rows', 'num_rows'.
    """
    cdef const uint8_t[::1] buf = data
    cdef size_t n = buf.shape[0]
    cdef const uint8_t* ptr = &buf[0] if n > 0 else NULL
    cdef VxFileTail* tail
    cdef vector[size_t] fields
    cdef AvroColumn col
    cdef uint64_t begin, end, total
    cdef size_t i, fi
    if rows_per_batch == 0:
        raise ValueError("read_vortex: rows_per_batch must be at least 1")
    tail = new VxFileTail(ptr, n, n)
    try:
        if <int>tail.dtype.kind != 7:
            raise RuntimeError("Vortex: the file's dtype is not a struct")
        names = [tail.dtype.names[i].decode("utf-8") for i in range(tail.dtype.names.size())]
        position = {name: i for i, name in enumerate(names)}
        wanted = names if columns is None else list(columns)
        for name in wanted:
            if name not in position:
                raise ValueError(f"Vortex: the file has no column {name!r}")
            fields.push_back(position[name])
        total = tail.row_count()
        batches = []
        batch_rows = []
        begin = 0
        while begin < total:
            end = min(begin + rows_per_batch, total)
            vectors = []
            for fi in range(fields.size()):
                with nogil:
                    col = vx_decode_column(tail[0], ptr, n, fields[fi], begin, end)
                vectors.append(_rugo_steal(wrap_avro_column(col)))
            batches.append(vectors)
            batch_rows.append(end - begin)
            begin = end
        return {"column_names": wanted, "batches": batches, "batch_rows": batch_rows, "num_rows": total}
    finally:
        del tail


def read_vortex_columns(data, uint64_t file_size=0):
    """
    The top-level columns of a Vortex file as the reader decodes them, from its tail alone:
    a list of dicts, in file order - 'name', 'type' (a DrakenType ordinal, or None), 'refusal'
    (why the column is not decoded, or None). The decision is the decoder's own
    (rugo::vortex::column_draken_type), so planning and decoding cannot disagree.
    """
    cdef const uint8_t[::1] buf = data
    cdef size_t n = buf.shape[0]
    cdef const uint8_t* ptr = &buf[0] if n > 0 else NULL
    cdef uint64_t size = file_size if file_size else n
    cdef VxFileTail* tail = new VxFileTail(ptr, n, size)
    cdef string refusal
    cdef int t
    cdef size_t i
    try:
        if <int>tail.dtype.kind != 7:
            raise RuntimeError("Vortex: the file's dtype is not a struct")
        columns = []
        for i in range(tail.dtype.names.size()):
            t = vx_column_draken_type(tail.dtype.children[i], refusal)
            columns.append({
                "name": tail.dtype.names[i].decode("utf-8"),
                "type": t if t >= 0 else None,
                "refusal": refusal.decode("utf-8") if t < 0 else None,
            })
        return columns
    finally:
        del tail
