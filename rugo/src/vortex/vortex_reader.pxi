from libc.stdint cimport int8_t, int64_t, uint8_t, uint16_t, uint32_t, uint64_t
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

    cdef cppclass VxFieldStats "rugo::vortex::FieldStats":
        string min
        string max
        cbool min_exact
        cbool max_exact
        cbool has_null_count
        uint64_t null_count

    # except + : a malformed file or a refused construct throws std::runtime_error -> RuntimeError.
    cdef cppclass VxFileTail "rugo::vortex::FileTail":
        VxFileTail(const uint8_t* tail, size_t tail_len, uint64_t file_size) except +
        uint16_t version
        VxDType dtype
        VxLayout layout
        vector[string] array_specs
        vector[string] layout_specs
        vector[VxSegmentSpec] segments
        vector[VxFieldStats] field_stats
        uint64_t row_count()

    VxFlatArray vx_parse_flat_segment "rugo::vortex::parse_flat_segment"(
        const uint8_t* segment, size_t length, size_t array_spec_count) except +
    uint64_t vx_tail_read_start "rugo::vortex::tail_read_start"(
        const uint8_t* tail, size_t tail_len, uint64_t file_size) except +
    size_t VX_TAIL_READ "rugo::vortex::kTailRead"


cdef extern from "vortex/decode.hpp" namespace "rugo::vortex":
    cdef cppclass VxZoneBounds "rugo::vortex::ZoneBounds":
        uint64_t zone_len
        vector[int64_t] min
        vector[int64_t] max
        vector[uint8_t] has_value
        vector[uint64_t] null_count
    cdef cppclass VxFileColumnStats "rugo::vortex::FileColumnStats":
        cbool has_bounds
        int64_t min
        int64_t max
        cbool has_null_count
        uint64_t null_count
    cbool vx_column_file_stats "rugo::vortex::column_file_stats"(
        const VxFileTail& tail, size_t field, VxFileColumnStats& out) except +
    vector[const uint8_t*] vx_whole_file_segments "rugo::vortex::whole_file_segments"(
        const VxFileTail& tail, const uint8_t* file, size_t file_size) except +
    void vx_zone_segments "rugo::vortex::zone_segments"(
        const VxFileTail& tail, size_t field, vector[uint32_t]& out) except +
    cbool vx_column_zone_bounds "rugo::vortex::column_zone_bounds"(
        const VxFileTail& tail, const vector[const uint8_t*]& segments, size_t field, VxZoneBounds& out) except +
    cdef cppclass VxColumnInfo "rugo::vortex::ColumnInfo":
        uint8_t time_unit
        uint8_t precision
        uint8_t scale
        uint8_t array_depth
        int element_type
    int vx_column_draken_type "rugo::vortex::column_draken_type"(const VxDType& dtype, string& refusal,
                                                                 VxColumnInfo& info)
    void vx_column_segments "rugo::vortex::column_segments"(
        const VxFileTail& tail, size_t field, uint64_t begin, uint64_t end, vector[uint32_t]& out) except +
    AvroColumn vx_decode_column "rugo::vortex::decode_column"(
        const VxFileTail& tail, const vector[const uint8_t*]& segments, size_t field,
        uint64_t begin, uint64_t end) except + nogil


cdef vector[const uint8_t*] _vx_segment_table(VxFileTail* tail, const uint8_t* ptr, size_t n, uint64_t size,
                                              dict segments) except *:
    """The segment table for `data`: the whole file's when `data` is the whole file, else the
    segments in `segments` ({segment index: its bytes}) and every other one null."""
    cdef vector[const uint8_t*] table
    cdef const uint8_t[::1] seg
    cdef uint32_t i
    if n == size:
        return vx_whole_file_segments(tail[0], ptr, n)
    table.resize(tail.segments.size(), NULL)
    for key, value in (segments or {}).items():
        i = key
        if i >= tail.segments.size():
            raise ValueError(f"Vortex: no segment {i}")
        seg = value
        if <size_t>seg.shape[0] != tail.segments[i].length:
            raise ValueError(f"Vortex: segment {i} is {tail.segments[i].length} bytes, not {seg.shape[0]}")
        table[i] = &seg[0] if seg.shape[0] > 0 else <const uint8_t*>ptr
    return table


cdef cbool _vx_tail_covers(VxFileTail* tail, size_t i) except *:
    """Whether the tail's statistics give column i both bounds and a null count (else
    read_vortex_file_stats folds its zone tables)."""
    cdef VxFileColumnStats fs
    return vx_column_file_stats(tail[0], i, fs) and fs.has_bounds and fs.has_null_count


def vortex_tail_start(data, uint64_t file_size):
    """The offset a read of a Vortex file's tail must start at, from its last bytes `data`
    (VORTEX_TAIL_READ of them always hold what this needs): read [start, file_size) and pass it
    to the readers below with `file_size`."""
    cdef const uint8_t[::1] buf = data
    cdef size_t n = buf.shape[0]
    if n == 0:
        raise ValueError("vortex_tail_start: no bytes")
    return vx_tail_read_start(&buf[0], n, file_size)


VORTEX_TAIL_READ = VX_TAIL_READ


def vortex_stats_segments(data, uint64_t file_size):
    """The segments read_vortex_file_stats reads beyond the tail `data`: {segment index: (offset,
    length)}, the zone tables of the columns the tail's statistics do not cover."""
    cdef const uint8_t[::1] buf = data
    cdef size_t n = buf.shape[0]
    cdef VxFileTail* tail = new VxFileTail(&buf[0] if n > 0 else NULL, n, file_size)
    cdef vector[uint32_t] ids
    cdef size_t i
    try:
        if <int>tail.dtype.kind != 7:
            raise RuntimeError("Vortex: the file's dtype is not a struct")
        for i in range(tail.dtype.names.size()):
            if not _vx_tail_covers(tail, i):
                vx_zone_segments(tail[0], i, ids)
        return {ids[k]: (tail.segments[ids[k]].offset, tail.segments[ids[k]].length) for k in range(ids.size())}
    finally:
        del tail


def vortex_zone_segments(data, uint64_t file_size, str column):
    """The segments read_vortex_zone_key_bounds reads for `column` beyond the tail `data`:
    {segment index: (offset, length)}. A column the file lacks raises KeyError."""
    cdef const uint8_t[::1] buf = data
    cdef size_t n = buf.shape[0]
    cdef VxFileTail* tail = new VxFileTail(&buf[0] if n > 0 else NULL, n, file_size)
    cdef vector[uint32_t] ids
    cdef size_t i
    cdef string want = column.encode("utf-8")
    try:
        if <int>tail.dtype.kind != 7:
            raise RuntimeError("Vortex: the file's dtype is not a struct")
        for i in range(tail.dtype.names.size()):
            if tail.dtype.names[i] == want:
                vx_zone_segments(tail[0], i, ids)
                return {ids[k]: (tail.segments[ids[k]].offset, tail.segments[ids[k]].length) for k in range(ids.size())}
        raise KeyError(f"the Vortex file has no column {column!r}")
    finally:
        del tail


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
    'encoding', 'row_count', 'metadata', 'segments', 'children'), 'field_stats' (one dict per
    top-level field from the statistics segment - 'min' / 'max' (protobuf ScalarValue bytes or
    None), 'min_exact' / 'max_exact', 'null_count' (or None) - or None when the file has no
    statistics segment); with `encodings`, also 'encodings' and 'buffer_compression'
    ({name: count}).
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
            "field_stats": None if tail.field_stats.empty() else [
                {
                    "min": <bytes>tail.field_stats[i].min if tail.field_stats[i].min.size() else None,
                    "max": <bytes>tail.field_stats[i].max if tail.field_stats[i].max.size() else None,
                    "min_exact": bool(tail.field_stats[i].min_exact),
                    "max_exact": bool(tail.field_stats[i].max_exact),
                    "null_count": tail.field_stats[i].null_count if tail.field_stats[i].has_null_count else None,
                }
                for i in range(tail.field_stats.size())
            ],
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
    cdef vector[const uint8_t*] table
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
        table = vx_whole_file_segments(tail[0], ptr, n)
        batches = []
        batch_rows = []
        begin = 0
        while begin < total:
            end = min(begin + rows_per_batch, total)
            vectors = []
            for fi in range(fields.size()):
                with nogil:
                    col = vx_decode_column(tail[0], table, fields[fi], begin, end)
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
    (why the column is not decoded, or None), 'unit' (a TIMESTAMP64's stored unit, 'ns', 'us',
    'ms' or 's'; None for any other type), 'precision' and 'scale' (a DECIMAL or DECIMAL128's;
    None for any other type), 'array_depth' and 'element' (an ARRAY's levels of nesting and its
    innermost element's DrakenType ordinal; None for any other type). The decision is the decoder's own
    (rugo::vortex::column_draken_type), so planning and decoding cannot disagree.
    """
    cdef const uint8_t[::1] buf = data
    cdef size_t n = buf.shape[0]
    cdef const uint8_t* ptr = &buf[0] if n > 0 else NULL
    cdef uint64_t size = file_size if file_size else n
    cdef VxFileTail* tail = new VxFileTail(ptr, n, size)
    cdef string refusal
    cdef int t
    cdef VxColumnInfo info
    cdef size_t i
    try:
        if <int>tail.dtype.kind != 7:
            raise RuntimeError("Vortex: the file's dtype is not a struct")
        columns = []
        for i in range(tail.dtype.names.size()):
            t = vx_column_draken_type(tail.dtype.children[i], refusal, info)
            decimal = t == <int>DRAKEN_DECIMAL or t == <int>DRAKEN_DECIMAL128
            columns.append({
                "name": tail.dtype.names[i].decode("utf-8"),
                "type": t if t >= 0 else None,
                "refusal": refusal.decode("utf-8") if t < 0 else None,
                "unit": ("ns", "us", "ms", "s")[info.time_unit] if t == <int>DRAKEN_TIMESTAMP64 else None,
                "precision": info.precision if decimal else None,
                "scale": info.scale if decimal else None,
                "array_depth": info.array_depth if t == <int>DRAKEN_ARRAY else None,
                "element": info.element_type if t == <int>DRAKEN_ARRAY else None,
            })
        return columns
    finally:
        del tail


def read_vortex_file_stats(data, uint64_t file_size=0, dict segments=None):
    """
    A Vortex file's statistics (docs/VORTEX_FORMAT_PROPOSAL.md §9.13): a dict of 'row_count' and
    'columns', {name: (min, max, null_count)} for each top-level column rugo reads bounds for
    (integer other than u64, date, timestamp). min and max are stored integers (days, timestamp
    ticks), None when unknown or when the column holds no value; null_count is None when
    unknown. Each comes from the file's tail statistics (FileStatistics.field_stats; bounds only
    when recorded exact); a column the tail does not cover is folded from its vortex.zoned zone
    tables. A column with neither is not listed. `data` is the whole file, or its tail when
    `file_size` is given; then `segments` ({segment index: bytes}) holds the segments
    vortex_stats_segments names.
    """
    cdef const uint8_t[::1] buf = data
    cdef size_t n = buf.shape[0]
    cdef const uint8_t* ptr = &buf[0] if n > 0 else NULL
    cdef uint64_t size = file_size if file_size else n
    cdef VxFileTail* tail = new VxFileTail(ptr, n, size)
    cdef VxFileColumnStats fs
    cdef VxZoneBounds zb
    cdef vector[const uint8_t*] table
    cdef size_t i, z
    cdef int64_t lo = 0, hi = 0
    cdef uint64_t nulls
    cdef cbool any_value
    try:
        if <int>tail.dtype.kind != 7:
            raise RuntimeError("Vortex: the file's dtype is not a struct")
        table = _vx_segment_table(tail, ptr, n, size, segments)
        columns = {}
        for i in range(tail.dtype.names.size()):
            name = tail.dtype.names[i].decode("utf-8")
            vx_column_file_stats(tail[0], i, fs)
            if _vx_tail_covers(tail, i):
                columns[name] = (fs.min, fs.max, fs.null_count)
                continue
            # The tail does not give both (or the file has no statistics segment): fold the zones.
            if not vx_column_zone_bounds(tail[0], table, i, zb):
                if fs.has_bounds or fs.has_null_count:
                    columns[name] = (
                        fs.min if fs.has_bounds else None,
                        fs.max if fs.has_bounds else None,
                        fs.null_count if fs.has_null_count else None,
                    )
                continue
            any_value = False
            for z in range(zb.has_value.size()):
                if not zb.has_value[z]:
                    continue
                if not any_value or zb.min[z] < lo:
                    lo = zb.min[z]
                if not any_value or zb.max[z] > hi:
                    hi = zb.max[z]
                any_value = True
            nulls = 0
            for z in range(zb.null_count.size()):
                nulls += zb.null_count[z]
            columns[name] = (
                lo if any_value else None,
                hi if any_value else None,
                nulls if zb.null_count.size() > 0 else None,
            )
        return {"row_count": tail.row_count(), "columns": columns}
    finally:
        del tail


def read_vortex_zone_key_bounds(data, str column, uint64_t file_size=0, dict segments=None):
    """
    One top-level column's per-zone (min, max) as stored integers, in zone order, skipping zones
    that hold no value (they hold no key); None when rugo reads no zone bounds for it (see
    read_vortex_file_stats). `data` is the whole file, or its tail when `file_size` is given; then
    `segments` ({segment index: bytes}) holds the segments vortex_zone_segments names. A column
    the file lacks raises KeyError.
    """
    cdef const uint8_t[::1] buf = data
    cdef size_t n = buf.shape[0]
    cdef const uint8_t* ptr = &buf[0] if n > 0 else NULL
    cdef uint64_t size = file_size if file_size else n
    cdef VxFileTail* tail = new VxFileTail(ptr, n, size)
    cdef VxZoneBounds zb
    cdef vector[const uint8_t*] table
    cdef size_t i, z
    cdef string want = column.encode("utf-8")
    try:
        if <int>tail.dtype.kind != 7:
            raise RuntimeError("Vortex: the file's dtype is not a struct")
        table = _vx_segment_table(tail, ptr, n, size, segments)
        for i in range(tail.dtype.names.size()):
            if tail.dtype.names[i] == want:
                if not vx_column_zone_bounds(tail[0], table, i, zb):
                    return None
                return [(zb.min[z], zb.max[z]) for z in range(zb.has_value.size()) if zb.has_value[z]]
        raise KeyError(f"the Vortex file has no column {column!r}")
    finally:
        del tail


# Rows a size sample decodes: one chunk as Vortex writers cut them.
cdef uint64_t _VX_SAMPLE_ROWS = 65536


def vortex_sample_segments(data, uint64_t file_size, list columns):
    """The segments read_vortex_sample reads for `columns` beyond the tail `data`: {segment index:
    (offset, length)}."""
    cdef const uint8_t[::1] buf = data
    cdef size_t n = buf.shape[0]
    cdef VxFileTail* tail = new VxFileTail(&buf[0] if n > 0 else NULL, n, file_size)
    cdef vector[uint32_t] ids
    cdef size_t i, k
    out = {}
    try:
        for i in range(tail.dtype.names.size()):
            if tail.dtype.names[i].decode("utf-8") not in columns:
                continue
            ids.clear()
            try:
                vx_column_segments(tail[0], i, 0, min(tail.row_count(), _VX_SAMPLE_ROWS), ids)
            except RuntimeError:
                # A layout this reader refuses fails only a scan that reads the column.
                continue
            for k in range(ids.size()):
                out[ids[k]] = (tail.segments[ids[k]].offset, tail.segments[ids[k]].length)
        return out
    finally:
        del tail


def read_vortex_sample(data, uint64_t file_size, dict segments, list columns):
    """(rows, {column: bytes}): the file's row count and the value bytes each of the variable-width
    `columns` holds, from its first rows scaled up to every row. `data` is the file's tail and
    `segments` ({segment index: bytes}) the ones vortex_sample_segments names. A column that does
    not decode is left out: the scan that reads it says why."""
    cdef const uint8_t[::1] buf = data
    cdef size_t n = buf.shape[0]
    cdef const uint8_t* ptr = &buf[0] if n > 0 else NULL
    cdef VxFileTail* tail = new VxFileTail(ptr, n, file_size)
    cdef vector[const uint8_t*] table
    cdef AvroColumn col
    cdef uint64_t rows, sampled
    cdef int64_t size
    cdef size_t i
    sizes = {}
    try:
        rows = tail.row_count()
        sampled = min(rows, _VX_SAMPLE_ROWS)
        if sampled == 0:
            return 0, sizes
        table = _vx_segment_table(tail, ptr, n, file_size, segments)
        for i in range(tail.dtype.names.size()):
            name = tail.dtype.names[i].decode("utf-8")
            if name not in columns:
                continue
            try:
                with nogil:
                    col = vx_decode_column(tail[0], table, i, 0, sampled)
            except RuntimeError:
                continue
            size = avro_value_bytes(col)
            if size >= 0:
                sizes[name] = <object>size * rows // sampled
        return rows, sizes
    finally:
        del tail
