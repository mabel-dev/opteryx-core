
# distutils: language = c++
#
# Python/Cython edge for the rugo parquet writer.
#
# write_parquet(morsel) -> bytes
#
# The column conversion (DrakenVector -> the encoder's ColumnInputs, in logical
# row order) is native: _column_input_build.hpp. This edge resolves the Python
# options and each column's VectorOwner, calls it, and encodes the result with
# the pure-C++ encoder in _parquet_writer.hpp, which knows nothing about draken.

from libc.stdint cimport uint8_t, uint16_t, uint32_t, uint64_t, int8_t, int16_t, int32_t, int64_t
from libc.string cimport memcpy
from libcpp.pair cimport pair
from libcpp.string cimport string
from libcpp.vector cimport vector

from cpython.bytes cimport PyBytes_FromStringAndSize

from draken.core.buffers cimport (
    DrakenVector,
    DrakenType,
    DRAKEN_INT8,
    DRAKEN_INT16,
    DRAKEN_INT32,
    DRAKEN_INT64,
    DRAKEN_UINT8,
    DRAKEN_UINT16,
    DRAKEN_UINT32,
    DRAKEN_UINT64,
    DRAKEN_FLOAT32,
    DRAKEN_FLOAT64,
    DRAKEN_BOOL,
    DRAKEN_VARCHAR,
    DRAKEN_NVARCHAR,
    DRAKEN_VARBINARY,
    DRAKEN_VARIANT,
    DRAKEN_DATE32,
    DRAKEN_TIMESTAMP64,
    DRAKEN_INTERVAL,
    DRAKEN_DECIMAL,
    DRAKEN_DECIMAL128,
    DRAKEN_UUID,
    DRAKEN_ARRAY,
    DRAKEN_VECTOR_FP16,
    DrakenStringArena,
    DrakenStringSlot,
    str_data,
    str_length,
)
from draken.morsels.morsel cimport Morsel
from draken.vectors.vector cimport Vector

cimport parquet_writer
from parquet_writer cimport (
    ColumnInput,
    ColumnStats,
    WriteParquet,
    PatchParquetColumnsByName,
    AppendSegment,
    AppendParquetRowGroups,
    StreamingParquetWriter,
    VectorOwner,
    RowRange,
    BuildOptions,
    VariantShredState,
    BuiltColumns,
    build_column_inputs,
    PT_INT64,
    PT_FLOAT,
    PT_DOUBLE,
    PT_BOOLEAN,
    PT_BYTE_ARRAY,
    LK_NONE,
    CODEC_UNCOMPRESSED,
    CODEC_ZSTD,
    PROFILE_FAST,
    PROFILE_STORAGE,
)


# The footer key naming the write profile, and the version of the "storage" policy written now.
WRITE_PROFILE_KEY = (<bytes>parquet_writer.kWriteProfileKey).decode("ascii")
STORAGE_PROFILE_VERSION = parquet_writer.kStorageProfileVersion


cdef int _resolve_profile(str where, str compression, str profile) except -1:
    """Map a profile name to its enum, rejecting contradictions.

    The zstd level is policy, not a caller knob: it is chosen per column from
    the column's physical type (see zstd_level_for in _parquet_writer.hpp).
    "fast" is the default and is what CTAS and uploads want; "storage" raises
    only the BYTE_ARRAY level, for the defragmenter's rewrite of bytes that are
    then read many times. Asking for a profile with compression="none" is a
    contradiction and is rejected rather than silently ignored.
    """
    if profile == "fast":
        return PROFILE_FAST
    if profile == "storage":
        if compression != "zstd":
            raise ValueError(
                "%s: profile='storage' requires compression='zstd', got %r"
                % (where, compression))
        return PROFILE_STORAGE
    raise ValueError(
        "%s: profile must be 'fast' or 'storage', got %r" % (where, profile))


cdef inline string _to_std_string(object name):
    """Coerce a column name (bytes or str) to a std::string."""
    cdef bytes b
    if isinstance(name, bytes):
        b = name
    elif isinstance(name, str):
        b = (<str>name).encode("utf-8")
    else:
        b = bytes(name)
    return string(<const char*>b, len(b))


# The written layout's two shape parameters (docs/PARQUET_GROUPED_COLUMN_MAJOR_
# DESIGN.md §3, measured): row groups of 64k rows — the engine's best morsel
# size — written in blocks of 4, so the reader fetches a column over 256k rows
# as ONE range. Every writer entry point below defaults to these; the sinks
# size their batches from their product (DEFAULT_BLOCK_ROWS) so a batch is
# exactly one block.
DEFAULT_ROWS_PER_ROW_GROUP = 65536
DEFAULT_ROW_GROUPS_PER_BLOCK = 4
DEFAULT_BLOCK_ROWS = DEFAULT_ROWS_PER_ROW_GROUP * DEFAULT_ROW_GROUPS_PER_BLOCK


cdef _check_layout_params(str who, Py_ssize_t max_rows_per_row_group,
                          Py_ssize_t row_groups_per_block,
                          Py_ssize_t narrow_chunk_bytes=0,
                          Py_ssize_t narrow_run_blocks=0,
                          Py_ssize_t narrow_held_budget_bytes=0):
    if max_rows_per_row_group < 0:
        raise ValueError("%s: max_rows_per_row_group must be >= 0 (0 = one row group), got %d"
                         % (who, max_rows_per_row_group))
    if row_groups_per_block < 1:
        raise ValueError("%s: row_groups_per_block must be >= 1, got %d"
                         % (who, row_groups_per_block))
    if narrow_chunk_bytes < 0:
        raise ValueError("%s: narrow_chunk_bytes must be >= 0 (0 = off), got %d"
                         % (who, narrow_chunk_bytes))
    if narrow_run_blocks < 0:
        raise ValueError("%s: narrow_run_blocks must be >= 0 (0 = no fixed length), got %d"
                         % (who, narrow_run_blocks))
    if narrow_held_budget_bytes < 0:
        raise ValueError("%s: narrow_held_budget_bytes must be >= 0 (0 = no budget), got %d"
                         % (who, narrow_held_budget_bytes))


def write_parquet(Morsel morsel not None, str compression="zstd",
                  bloom_filters=True, bint dictionary=True,
                  Py_ssize_t max_rows_per_row_group=DEFAULT_ROWS_PER_ROW_GROUP,
                  Py_ssize_t max_page_bytes=0,
                  sorted_by=None, bint sorted_descending=False,
                  str profile="fast",
                  bint page_index=True,
                  Py_ssize_t row_groups_per_block=DEFAULT_ROW_GROUPS_PER_BLOCK,
                  alp=None, bint statistics=True,
                  Py_ssize_t narrow_chunk_bytes=0, Py_ssize_t narrow_run_blocks=0,
                  Py_ssize_t narrow_held_budget_bytes=0, dict field_ids=None):
    """Serialize a Morsel to a parquet file (bytes).

    compression: "zstd" (default) or "none". Anything else raises ValueError.
    profile: "fast" (default) or "storage" — selects the compression effort.
        The zstd level is never passed in; it is chosen per column from the
        column's physical type. "fast" is for CTAS/upload latency; "storage"
        raises only the BYTE_ARRAY level and tries ALP on float columns (see
        alp), for the defragmenter. Requires
        compression="zstd"; pairing it with "none" raises ValueError.
        Independently of the profile, a column chunk whose compressed form is
        not smaller than its raw form is stored raw and marked UNCOMPRESSED.
    bloom_filters: True (default) writes split-block bloom filters for all
        equality-friendly columns (ints, strings/binary, date, timestamp,
        decimal); False writes none; an iterable of column names limits it to
        those. Float and bool columns never get a bloom filter.
    dictionary: True (default) dictionary-encodes eligible columns
        (VARCHAR/NVARCHAR/VARBINARY/VARIANT, INT8/16/32/64, FLOAT32/64, DATE32,
        TIMESTAMP64). A column arriving dict/constant-shaped keeps its existing
        dictionary (zero re-hash), less the entries no row of the row group
        uses; a low-cardinality dense column is auto-dictionaried; otherwise
        not dictionary-encoded. False disables
        dictionary encoding. A chunk that is not dictionary-encoded is written
        DELTA_BINARY_PACKED when its parquet physical type is INT32/INT64
        (array leaves excepted), PLAIN otherwise.
    max_rows_per_row_group: maximum rows per row group (default 65 536, the
        engine's measured best morsel size). Pass 0 to write a single row
        group regardless of size. Array columns split the same as scalar
        columns.
    row_groups_per_block: how many row groups share one column-major BLOCK
        (default 4, so a block is 262 144 rows). Within a block every
        column's chunks are byte-adjacent (all row groups of column 1, then
        all of column 2, ...), so a reader projecting a column over the
        block fetches ONE range instead of one per row group; the last block
        of a file may be partial. 1 = conventional row-major placement. Bloom
        filters always go in the file tail, after the last block, column-
        major over the whole file. The row group stays the unit of decode,
        statistics and pruning. See docs/PARQUET_GROUPED_COLUMN_MAJOR_DESIGN.md.
    max_page_bytes: split each column chunk's PLAIN data into multiple pages
        once its estimated size exceeds this many bytes (default 0 = single
        page per chunk, unbounded). Independent per column — a narrow int
        column may need one page while a wide VARCHAR/ARRAY column in the same
        row group needs several. Dictionary-encoded chunks split too, on the
        same row grid: one shared dictionary page followed by several
        RLE_DICTIONARY data pages.
    page_index: True (default) writes a parquet PageIndex (ColumnIndex +
        OffsetIndex) in the file tail, letting a reader with a pushed
        predicate skip individual data pages. Only takes effect when
        max_page_bytes > 0 — over a single-page chunk the index would restate
        the footer statistics. Pass False to split pages without paying the
        index bytes (~0.2% of the file, measured on ClickBench hits).
    sorted_by: name of a column whose values the CALLER asserts are already
        ordered within every row group written from this morsel (e.g. a
        clustering key merged from pre-sorted runs). Written verbatim into
        each row group's parquet sorting_columns footer field — rugo does
        NOT verify it. A downstream reader only trusts this claim when the
        file's created_by identifies rugo as the writer (see metadata.cpp);
        an untrue hint is a correctness bug in the caller, not something
        this function catches.
    sorted_descending: sort direction for `sorted_by` (default ascending).
        nulls_first is implied: True for ascending, False for descending
        (matches draken's own null-ordering convention).
    alp: None (default) lets the profile decide: False for "fast", True for
        "storage". False writes FLOAT32/FLOAT64 data pages PLAIN. True encodes
        every FLOAT32/FLOAT64 column's data pages (ARRAY leaves included) with
        ALP, parquet encoding 10; an iterable of column names (str) limits it
        to those, and naming a column that is absent or not FLOAT32/FLOAT64
        raises ValueError. ALP is a Preview encoding in the parquet spec: a
        reader without ALP support cannot read those columns, so
        "fast" does not use it unasked. A chunk keeps ALP only when it is smaller
        than PLAIN (before compression for "fast", as stored for "storage");
        otherwise that chunk is written PLAIN. "storage"
        also takes ALP over a dictionary it built when ALP stores smaller. Any
        other dictionary-encoded chunk is unaffected (its data pages are codes
        and its dictionary page stays PLAIN).
    statistics: True (default) writes each column chunk's Statistics (null
        count, min/max, distinct count), its `rugo.sum`, its SizeStatistics and
        the file's `rugo.ndv.*` entries, which is what lets a reader prune row
        groups. False writes none of them and skips the passes that compute
        them (min/max/sum, and the value-hash pass unless a bloom filter or a
        dictionary still needs it) — for a file no query engine will prune.
        The file stays a valid parquet file; readers just see no statistics.
        Bloom filters, dictionaries and encoding_stats are separate switches
        and are unaffected. A page index is per-page min/max, so
        statistics=False with an active page index (page_index=True and
        max_page_bytes > 0) raises ValueError — pass page_index=False.

    field_ids: {column name: id} writing each column's parquet schema field_id
        (SchemaElement field 9; Iceberg matches columns by it). Every column must
        be named, and no other. A scalar column takes an int; an ARRAY column
        takes a sequence of 1 + depth ints: its own id, then each list level's
        element id (Iceberg's element-id). Ids are 0..2^31-1. None (default)
        writes no ids — the file is byte-identical to before.

    Supported column types: INT8/16/32/64, UINT8/16/32/64, FLOAT32/64, BOOL,
    VARCHAR, NVARCHAR, VARBINARY, DATE32, TIMESTAMP64, TIME32/64, INTERVAL,
    DECIMAL, DECIMAL128, UUID (FLBA(16) + UUID annotation), ARRAY, and all-null
    (NULL) columns. Any other physical
    type raises ValueError (fail loud).

    Integer widths are preserved. Parquet stores integers only as INT32 or
    INT64, so narrower widths and unsignedness ride the smallest physical type
    that holds them plus an INTEGER(bitWidth, isSigned) annotation:
    int8/int16/uint8/uint16/uint32 on INT32, uint64 on INT64. INT32 and INT64
    are written bare. ARRAY leaves still widen to INT64/UINT64.
    """
    _check_layout_params("write_parquet", max_rows_per_row_group, row_groups_per_block,
                         narrow_chunk_bytes, narrow_run_blocks, narrow_held_budget_bytes)
    return _encode([(morsel, 0, morsel.num_rows)], compression, False, bloom_filters, dictionary,
                   max_rows_per_row_group, max_page_bytes, None,
                   sorted_by, sorted_descending, profile, page_index,
                   row_groups_per_block, alp, statistics,
                   narrow_chunk_bytes, narrow_run_blocks, narrow_held_budget_bytes,
                   field_ids)[0]


def write_parquet_with_bounds(Morsel morsel not None, str compression="zstd",
                              bloom_filters=True, bint dictionary=True,
                              Py_ssize_t max_rows_per_row_group=DEFAULT_ROWS_PER_ROW_GROUP,
                              Py_ssize_t max_page_bytes=0,
                              sorted_by=None, bint sorted_descending=False,
                              str profile="fast",
                              bint page_index=True,
                              Py_ssize_t row_groups_per_block=DEFAULT_ROW_GROUPS_PER_BLOCK,
                              alp=None,
                              Py_ssize_t narrow_chunk_bytes=0, Py_ssize_t narrow_run_blocks=0,
                              Py_ssize_t narrow_held_budget_bytes=0):
    """Like write_parquet, but also returns per-column min/max bounds.

    Returns (data_bytes, bounds) where bounds is {col_index: (min, max)} of
    typed Python values for bound-eligible plain columns (INT64/FLOAT64/BOOL/
    UTF8 string). Logical-typed and VARBINARY columns are omitted. The bounds
    span the WHOLE file (every row group), computed over the full columns by
    the same statistics pass the chunks use.

    sorted_by / sorted_descending / row_groups_per_block / alp: see write_parquet.
    """
    _check_layout_params("write_parquet_with_bounds", max_rows_per_row_group,
                         row_groups_per_block, narrow_chunk_bytes, narrow_run_blocks,
                         narrow_held_budget_bytes)
    return _encode([(morsel, 0, morsel.num_rows)], compression, True, bloom_filters, dictionary,
                   max_rows_per_row_group, max_page_bytes, None,
                   sorted_by, sorted_descending, profile, page_index,
                   row_groups_per_block, alp, True,
                   narrow_chunk_bytes, narrow_run_blocks, narrow_held_budget_bytes)


cdef int32_t _field_id_value(str col, object v) except -1:
    if type(v) is not int or v < 0 or v > 2147483647:
        raise ValueError("write_parquet: field_ids[%r] must be an int in 0..2^31-1, got %r"
                         % (col, v))
    return <int32_t>v


cdef void _apply_field_ids(vector[ColumnInput]& cols, list names, list owners,
                           dict field_ids) except *:
    """Set each column's schema field_id (and an ARRAY's element ids) from
    {name: id}: every column must be named, and nothing else. `owners[i]` is the
    morsel column cols[i] was written from; a VARIANT is many leaves, and its id
    goes on its top-level group, at the leaf that opens it."""
    cdef size_t i
    cdef int k
    cdef str nm
    cdef set seen = set()
    cdef object v
    for i in range(cols.size()):
        v = names[owners[i]]
        nm = v.decode("utf-8") if type(v) is bytes else v
        if cols[i].path.size() > 0 and (cols[i].groups.size() == 0 or not cols[i].groups[0].top):
            continue
        if nm not in field_ids:
            raise ValueError("write_parquet: field_ids has no id for column %r" % (nm,))
        seen.add(nm)
        v = field_ids[nm]
        if cols[i].path.size() > 0:
            cols[i].groups[0].field_id = _field_id_value(nm, v)
            continue
        if not cols[i].is_array:
            cols[i].field_id = _field_id_value(nm, v)
            continue
        if type(v) is not list and type(v) is not tuple or len(v) != cols[i].array_depth + 1:
            raise ValueError(
                "write_parquet: column %r is an ARRAY of depth %d; field_ids[%r] must be "
                "a sequence of %d ids (the column's, then each list level's element id), got %r"
                % (nm, cols[i].array_depth, nm, cols[i].array_depth + 1, v))
        cols[i].field_id = _field_id_value(nm, v[0])
        cols[i].element_ids.clear()
        for k in range(cols[i].array_depth):
            cols[i].element_ids.push_back(_field_id_value(nm, v[k + 1]))
    for nm in field_ids:
        if nm not in seen:
            raise ValueError("write_parquet: field_ids names %r, which is not a column" % (nm,))


cdef extern from "vectors/_vector_bridge.h":
    const VectorOwner* draken_owner_unwrap(PyObject* obj) except NULL


cdef _encode(list ranges, str compression, bint want_bounds, object bloom_filters,
             bint use_dict=True, Py_ssize_t max_rows_per_row_group=DEFAULT_ROWS_PER_ROW_GROUP,
             Py_ssize_t max_page_bytes=0, object stream_writer=None,
             object sorted_by=None, bint sorted_descending=False,
             str profile="fast", bint page_index=True,
             Py_ssize_t row_groups_per_block=DEFAULT_ROW_GROUPS_PER_BLOCK,
             object alp=None, bint statistics=True,
             Py_ssize_t narrow_chunk_bytes=0, Py_ssize_t narrow_run_blocks=0,
             Py_ssize_t narrow_held_budget_bytes=0, dict field_ids=None,
             bint vectors_as_lists=False):
    # The Python edge of the column conversion: resolve the options and each
    # column's owner, then build the ColumnInputs natively
    # (_column_input_build.hpp) and encode them.
    cdef int codec
    cdef int profile_id = _resolve_profile("write_parquet", compression, profile)
    cdef BuildOptions opt
    opt.use_dict = use_dict
    # Bloom filters: all-eligible / none / a name set.
    opt.bloom_all = (bloom_filters is True)
    opt.bloom_by_name = False
    if not opt.bloom_all and bloom_filters and bloom_filters is not True:
        opt.bloom_by_name = True
        for _bn in bloom_filters:
            opt.bloom_names.insert(_to_std_string(_bn))
    # ALP: none / every FLOAT32-64 column / named columns. None = the profile decides.
    if alp is None:
        alp = profile == "storage"
    opt.alp_all = (alp is True)
    opt.alp_by_name = not opt.alp_all and alp is not False
    if opt.alp_by_name:
        for _an in alp:
            opt.alp_requested.push_back(_to_std_string(_an))
    # The sort-order hint (caller-asserted, not verified — see write_parquet).
    opt.has_sorted_by = sorted_by is not None
    if sorted_by is not None:
        opt.sorted_by = _to_std_string(sorted_by)
    opt.sorted_descending = sorted_descending
    opt.vectors_as_lists = vectors_as_lists
    opt.variant_sample_rows = <size_t>max_rows_per_row_group if max_rows_per_row_group > 0 else 0
    if compression == "zstd":
        codec = CODEC_ZSTD
    elif compression == "none" or compression == "uncompressed":
        codec = CODEC_UNCOMPRESSED
    else:
        raise ValueError(
            "write_parquet: compression must be 'zstd' or 'none', got %r"
            % (compression,)
        )

    # `ranges` is [(Morsel, start, length), ...]: the row group's rows, in order
    # (a whole morsel is one range). The schema is the first morsel's.
    if not ranges:
        raise ValueError("write_parquet: no row ranges to write")
    cdef Morsel morsel = <Morsel?>ranges[0][0]
    cdef Py_ssize_t ncols = morsel._num_columns()
    if ncols == 0:
        raise ValueError("write_parquet: morsel has no columns")
    cdef list names = morsel._col_names
    cdef vector[string] std_names
    cdef Py_ssize_t i
    for i in range(ncols):
        std_names.push_back(_to_std_string(names[i]))

    # `keepalive` holds every column Vector until the encode below returns: the
    # ColumnInputs point into their buffers (strings are never copied).
    cdef list keepalive = []
    cdef vector[RowRange] rows
    cdef RowRange rr
    cdef Vector v
    cdef Morsel m
    cdef Py_ssize_t start, length
    cdef Py_ssize_t nrows = 0
    for entry in ranges:
        m = <Morsel?>entry[0]
        start = entry[1]
        length = entry[2]
        if m._col_names != names:
            raise ValueError(
                "write_parquet: a row range's columns %r are not the row group's %r"
                % (m._col_names, names))
        if start < 0 or length < 0 or start + length > m.num_rows:
            raise ValueError(
                "write_parquet: row range (%d, %d) is outside a morsel of %d rows"
                % (start, length, m.num_rows))
        rr.columns.clear()
        for i in range(ncols):
            v = m._get_column(i)
            keepalive.append(v)
            rr.columns.push_back(draken_owner_unwrap(<PyObject*>v._nb))
        rr.start = <uint32_t>start
        rr.length = <uint32_t>length
        rows.push_back(rr)
        nrows += length

    cdef VariantShredState* shred = NULL
    if stream_writer is not None:
        shred = &(<_StreamingParquetWriter>stream_writer)._shred
    cdef BuiltColumns built
    with nogil:
        build_column_inputs(std_names, rows, opt, shred, built)

    cdef list owners = [<Py_ssize_t>built.owners[i] for i in range(<Py_ssize_t>built.owners.size())]
    if field_ids is not None:
        _apply_field_ids(built.cols, names, owners, field_ids)

    # Streaming path: hand this batch to the stateful writer as ONE row group
    # (every range); it places a block once it holds row_groups_per_block
    # of them, draining the bytes to the sink. `built` and `keepalive` stay alive
    # through the call, which is all add_row_group needs — it fully encodes the
    # batch. No full-file WriteParquet, no bounds.
    if stream_writer is not None:
        (<_StreamingParquetWriter>stream_writer)._add_batch(built.cols, nrows)
        return None, None

    # Whole-file column statistics are computed only for the caller that reads
    # them (write_parquet_with_bounds); write_parquet discards them, so it asks
    # for none. They are a full pass over every column.
    cdef vector[ColumnStats] stats
    cdef vector[ColumnStats]* stats_out = NULL
    if want_bounds:
        stats_out = &stats
    cdef vector[uint8_t] out
    with nogil:
        out = WriteParquet(built.cols, <size_t>nrows, codec, profile_id, stats_out,
                           <size_t>max_rows_per_row_group, <size_t>max_page_bytes,
                           page_index, <size_t>row_groups_per_block, statistics,
                           <size_t>narrow_chunk_bytes, <size_t>narrow_run_blocks,
                           <size_t>narrow_held_budget_bytes)
    cdef bytes data = PyBytes_FromStringAndSize(<const char*>out.data(), out.size())
    if not want_bounds:
        return data, None
    cdef list kinds = [
        (built.kinds[i].type, bool(built.kinds[i].is_utf8), built.kinds[i].logical,
         bool(built.kinds[i].is_unsigned))
        if built.kinds[i].has else None
        for i in range(<Py_ssize_t>built.kinds.size())
    ]
    return data, _decode_bounds(kinds, owners, stats)


cdef object _decode_bounds(list kinds, list owners, vector[ColumnStats]& stats):
    """Build {col_index: (min_value, max_value)} of typed Python values for
    bound-eligible plain columns (INT64/FLOAT64/BOOL/UTF8 string), keyed by the
    morsel's column index. Logical-typed columns (date/timestamp/decimal),
    VARBINARY, VARIANT and stat-less columns are skipped — matching the storage
    layer's bound contract."""
    import struct
    cdef dict bounds = {}
    cdef Py_ssize_t i
    cdef int ptype, logical
    cdef bint is_utf8, is_unsigned
    cdef bytes mn, mx
    for i in range(len(kinds)):
        if kinds[i] is None or not stats[i].has_minmax:
            continue
        ptype, is_utf8, logical, is_unsigned = kinds[i]
        if logical != <int>LK_NONE:
            continue
        mn = PyBytes_FromStringAndSize(<const char*>stats[i].min_bytes.data(),
                                       stats[i].min_bytes.size())
        mx = PyBytes_FromStringAndSize(<const char*>stats[i].max_bytes.data(),
                                       stats[i].max_bytes.size())
        if ptype == <int>PT_INT64:
            bounds[owners[i]] = (int.from_bytes(mn, "little", signed=not is_unsigned),
                         int.from_bytes(mx, "little", signed=not is_unsigned))
        elif ptype == <int>PT_FLOAT:
            bounds[owners[i]] = (struct.unpack("<f", mn)[0], struct.unpack("<f", mx)[0])
        elif ptype == <int>PT_DOUBLE:
            bounds[owners[i]] = (struct.unpack("<d", mn)[0], struct.unpack("<d", mx)[0])
        elif ptype == <int>PT_BOOLEAN:
            bounds[owners[i]] = (mn[0] != 0, mx[0] != 0)
        elif ptype == <int>PT_BYTE_ARRAY and is_utf8:
            bounds[owners[i]] = (mn.decode("utf-8"), mx.decode("utf-8"))
    return bounds


cdef class _StreamingParquetWriter:
    """Stateful, bounded-memory parquet writer over a byte-chunk sink.

    Each write_row_group(morsel) encodes the whole morsel as ONE parquet row
    group; every completed BLOCK of row_groups_per_block row groups (laid out
    column-major, see write_parquet) is pushed to `sink` (a callable taking
    bytes). Held in memory: one block of encoded chunks, the file's bloom
    filters (written in the tail on close), and the bounded footer metadata.
    close() writes the last block, the bloom tail, the page index and the
    footer + trailing PAR1. Use as a context manager (it closes on a clean
    __exit__).

    Every morsel must share the same column schema (names/types); the schema is
    captured from the first batch. compression / bloom_filters / dictionary /
    max_page_bytes mirror write_parquet and apply to every row group.
    narrow_chunk_bytes / narrow_run_blocks: the per-column block size (see
    write_parquet); the held narrow chunks are the writer's extra memory,
    reported by held_narrow_bytes.
    """
    cdef StreamingParquetWriter* _w
    cdef object _sink
    cdef str _compression
    cdef str _profile
    cdef object _bloom_filters
    cdef object _alp
    cdef bint _dictionary
    cdef Py_ssize_t _max_page_bytes
    cdef bint _page_index
    cdef object _sorted_by
    cdef bint _sorted_descending
    cdef bint _closed
    cdef bint _finished
    cdef dict _field_ids
    cdef bint _vectors_as_lists
    # Each VARIANT column's shredding, in column order, learnt from the first row
    # group and kept for every later one (the file has one schema).
    cdef VariantShredState _shred

    def __cinit__(self, object sink, str compression="zstd", object bloom_filters=True,
                  bint dictionary=True, Py_ssize_t max_page_bytes=0,
                  object sorted_by=None, bint sorted_descending=False,
                  str profile="fast", bint page_index=True,
                  Py_ssize_t row_groups_per_block=DEFAULT_ROW_GROUPS_PER_BLOCK,
                  object alp=None, bint statistics=True,
                  Py_ssize_t narrow_chunk_bytes=0, Py_ssize_t narrow_run_blocks=0,
                  Py_ssize_t narrow_held_budget_bytes=0, dict field_ids=None,
                  dict key_value_metadata=None, bint vectors_as_lists=False):
        if not callable(sink):
            raise TypeError("open_parquet_writer: sink must be a callable taking bytes")
        _check_layout_params("open_parquet_writer", 0, row_groups_per_block,
                             narrow_chunk_bytes, narrow_run_blocks,
                             narrow_held_budget_bytes)
        cdef int codec
        cdef int profile_id = _resolve_profile(
            "open_parquet_writer", compression, profile)
        if compression == "zstd":
            codec = CODEC_ZSTD
        elif compression == "none" or compression == "uncompressed":
            codec = CODEC_UNCOMPRESSED
        else:
            raise ValueError(
                "open_parquet_writer: compression must be 'zstd' or 'none', got %r"
                % (compression,))
        self._sink = sink
        self._compression = compression
        self._profile = profile
        self._bloom_filters = bloom_filters
        self._alp = alp
        self._dictionary = dictionary
        self._max_page_bytes = max_page_bytes
        self._page_index = page_index
        self._sorted_by = sorted_by
        self._sorted_descending = sorted_descending
        self._field_ids = field_ids
        self._vectors_as_lists = vectors_as_lists
        self._closed = False
        self._finished = False
        self._w = new StreamingParquetWriter(codec, profile_id, <size_t>max_page_bytes,
                                             page_index, <size_t>row_groups_per_block,
                                             statistics, <size_t>narrow_chunk_bytes,
                                             <size_t>narrow_run_blocks,
                                             <size_t>narrow_held_budget_bytes)
        cdef vector[pair[string, string]] kv
        if key_value_metadata:
            for key, value in key_value_metadata.items():
                kv.push_back(pair[string, string](
                    (<str>key).encode("utf-8"), (<str>value).encode("utf-8")))
            self._w.set_key_value_metadata(kv)

    def __dealloc__(self):
        if self._w != NULL:
            del self._w
            self._w = NULL

    cdef void _add_batch(self, vector[ColumnInput]& cols, Py_ssize_t nrows) except *:
        # Encode the batch as one row group (a completed block is placed), then
        # drain whatever bytes were produced to the sink. Called from _encode's
        # streaming branch (cols stays alive for the whole call).
        with nogil:
            self._w.add_row_group(cols, <size_t>nrows)
        self._drain()

    cdef void _drain(self) except *:
        cdef vector[uint8_t] pending
        with nogil:
            pending = self._w.take_pending()
        if pending.size() > 0:
            self._sink(PyBytes_FromStringAndSize(
                <const char*>pending.data(), <Py_ssize_t>pending.size()))

    def write_row_group(self, Morsel morsel not None):
        """Encode `morsel` as one parquet row group and stream the block it
        completes, if any."""
        if self._closed:
            raise ValueError("write_row_group: writer is closed")
        if morsel._num_columns() == 0:
            raise ValueError("write_row_group: morsel has no columns")
        self.write_row_group_ranges([(morsel, 0, morsel.num_rows)])

    def write_row_group_ranges(self, list ranges not None):
        """Encode one parquet row group from row ranges of held morsels, in
        order: `ranges` is [(morsel, start, length), ...], every morsel with the
        row group's columns. The rows are read where they are (no slice, no
        combine); the morsels must stay alive until this returns, which they do
        while `ranges` holds them. Streams the block it completes, if any."""
        if self._closed:
            raise ValueError("write_row_group: writer is closed")
        _encode(ranges, self._compression, False, self._bloom_filters,
                self._dictionary, 0, self._max_page_bytes, stream_writer=self,
                sorted_by=self._sorted_by, sorted_descending=self._sorted_descending,
                profile=self._profile, page_index=self._page_index,
                row_groups_per_block=DEFAULT_ROW_GROUPS_PER_BLOCK, alp=self._alp,
                statistics=True, narrow_chunk_bytes=0, narrow_run_blocks=0,
                narrow_held_budget_bytes=0, field_ids=self._field_ids,
                vectors_as_lists=self._vectors_as_lists)

    @property
    def held_narrow_bytes(self):
        """Bytes of narrow-column chunks currently held back for their run
        (0 unless narrow_chunk_bytes > 0): the per-column layout's memory."""
        if self._w == NULL:
            return 0
        return self._w.held_narrow_bytes()

    @property
    def peak_held_narrow_bytes(self):
        """The most narrow-column bytes held at once so far — the per-column
        layout's peak memory (bounded by narrow_held_budget_bytes plus one
        block's narrow chunks when a budget is set)."""
        if self._w == NULL:
            return 0
        return self._w.peak_held_narrow_bytes()

    @property
    def narrow_demoted_columns(self):
        """Columns classified narrow on the first block and later demoted to
        wide because a chunk grew past 4 x narrow_chunk_bytes."""
        if self._w == NULL:
            return 0
        return self._w.narrow_demoted_columns()

    @property
    def narrow_budget_closes(self):
        """Times the held-bytes budget closed every narrow run early."""
        if self._w == NULL:
            return 0
        return self._w.narrow_budget_closes()

    def close(self):
        """Write the footer + trailing PAR1 and finish. Idempotent."""
        if self._closed:
            return
        self._closed = True
        cdef vector[uint8_t] pending
        with nogil:
            pending = self._w.finish()
        self._finished = True
        if pending.size() > 0:
            self._sink(PyBytes_FromStringAndSize(
                <const char*>pending.data(), <Py_ssize_t>pending.size()))

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        # Only finalise (write the footer) on a clean exit; on an exception the
        # partial file is abandoned rather than capped with a footer over a
        # truncated last row group.
        if exc_type is None:
            self.close()
        else:
            self._closed = True
        return False


def open_parquet_writer(sink, str compression="zstd", bloom_filters=True,
                        bint dictionary=True, Py_ssize_t max_page_bytes=0,
                        sorted_by=None, bint sorted_descending=False,
                        str profile="fast", bint page_index=True,
                        Py_ssize_t row_groups_per_block=DEFAULT_ROW_GROUPS_PER_BLOCK,
                        alp=None, bint statistics=True,
                        Py_ssize_t narrow_chunk_bytes=0, Py_ssize_t narrow_run_blocks=0,
                        Py_ssize_t narrow_held_budget_bytes=0, dict field_ids=None,
                        dict key_value_metadata=None, bint vectors_as_lists=False):
    """Open a streaming, bounded-memory parquet writer.

    `sink` is a callable taking bytes; the writer calls it with each block of
    the file as it completes (and once more with the tail + footer on close).
    Use as a context manager:

        with open_parquet_writer(sink) as w:
            for batch in batches:
                w.write_row_group(batch)   # one row group per call

    One call == one row group: the caller controls row-group sizing by how
    much it passes (DEFAULT_ROWS_PER_ROW_GROUP is the measured best, and the
    sinks batch to it); row_groups_per_block of them form one column-major
    block (see write_parquet). compression ("zstd"/"none"), profile
    ("fast"/"storage"), bloom_filters, dictionary, max_page_bytes, page_index
    and alp match write_parquet and apply to every row group; the bloom
    filters and the PageIndex are written once, in the file tail, on close.
    Every batch must share the same column schema. sorted_by /
    sorted_descending: see write_parquet — the hint applies to every row
    group written by this writer. statistics: see write_parquet (False with an
    active page index raises ValueError). field_ids: see write_parquet; applied
    to every row group (checked against each batch's columns).
    key_value_metadata: the caller's own file-level footer entries (str -> str),
    written verbatim after rugo's; a key under rugo's own prefixes (rugo.,
    draken.) raises ValueError. vectors_as_lists: write a VECTOR column as a LIST of
    REQUIRED FLOAT, not a FINITE_VECTOR.
    """
    return _StreamingParquetWriter(sink, compression, bloom_filters, dictionary,
                                   max_page_bytes, sorted_by, sorted_descending,
                                   profile, page_index, row_groups_per_block, alp,
                                   statistics, narrow_chunk_bytes, narrow_run_blocks,
                                   narrow_held_budget_bytes, field_ids,
                                   key_value_metadata, vectors_as_lists)


def write_parquet_stream(morsel_iter, sink, str compression="zstd",
                         bloom_filters=True, bint dictionary=True,
                         Py_ssize_t max_page_bytes=0,
                         sorted_by=None, bint sorted_descending=False,
                         str profile="fast", bint page_index=True,
                         Py_ssize_t row_groups_per_block=DEFAULT_ROW_GROUPS_PER_BLOCK,
                         alp=None, bint statistics=True,
                         Py_ssize_t narrow_chunk_bytes=0, Py_ssize_t narrow_run_blocks=0,
                         Py_ssize_t narrow_held_budget_bytes=0):
    """Stream an iterable of Morsels to a byte-chunk `sink` as one parquet file.

    Thin wrapper over open_parquet_writer: one row group per yielded morsel,
    bounded memory. Empty morsels (no rows) are skipped. Returns the number of
    row groups written. sorted_by / sorted_descending / row_groups_per_block /
    alp / statistics: see write_parquet.
    """
    cdef Py_ssize_t n = 0
    writer = _StreamingParquetWriter(sink, compression, bloom_filters, dictionary,
                                     max_page_bytes, sorted_by, sorted_descending,
                                     profile, page_index, row_groups_per_block, alp,
                                     statistics, narrow_chunk_bytes, narrow_run_blocks,
                                     narrow_held_budget_bytes)
    with writer:
        for morsel in morsel_iter:
            if morsel is None or morsel.num_rows == 0:
                continue
            writer.write_row_group(morsel)
            n += 1
    return n


def patch_columns(bytes source not None, drop=None, rename=None, add=None,
                  retype=None):
    """Rewrite a parquet file's SHAPE without decoding the columns it keeps.

    Drops, renames, adds and/or retypes columns, returning the new file's bytes.
    Every untouched column's encoded pages are copied verbatim from `source` - not
    decoded and re-encoded - so the result's pages are byte-identical to the
    source's and the cost is proportional to file SIZE, not to the number of
    values in it.

    The source is never modified. Callers write the result to a new path and
    commit it in a new snapshot, so older snapshots keep pointing at the bytes
    they were written against.

    Args:
        source: the complete parquet file to patch
        drop: column names to remove
        rename: {old_name: new_name}
        add: donor files, one per column to append. A donor is a complete
            single-column, single-row parquet file - as produced by
            ``write_parquet(one_row_morsel, compression="none",
            dictionary=False, bloom_filters=False)`` - carrying the new
            column's name and type, and holding the value every existing row
            should be filled with. A null row means fill with NULL.

            The donor exists so the added column is annotated by exactly the
            code that writes that type normally; there is no second copy of the
            Draken-to-parquet type mapping here to drift from it. Its single
            value is repeated across the file as a one-entry dictionary (or, for
            BOOLEAN/DECIMAL, a constant run), so an added column costs a few
            bytes per row group however many rows the file holds.
        retype: {column_name: donor} - re-declare an existing column as the
            donor's type. Only the donor's ANNOTATION is used; its value is
            ignored. When the target's parquet physical type matches what is
            already stored (INT8/INT16/INT32 all ride physical int32) the
            pages are copied verbatim and this costs exactly what a rename
            costs. When it differs - only physical int32 to int64 is
            supported; FLOAT32 is stored as physical float, so a FLOAT32
            <-> FLOAT64 retype is a physical change and is refused - that ONE
            column is decoded and re-encoded and every other column is still
            copied byte for byte.

    Returns:
        bytes: the patched parquet file

    Raises:
        RuntimeError: if a named column is absent, an added name collides,
            dropping would leave no columns, a donor is not the single-column
            single-row PLAIN uncompressed shape described above, a retype asks
            for a physical change other than int32 to int64, or the source
            uses a shape this cannot reproduce exactly (a nested LIST/STRUCT
            column, or a logical type it would have to approximate). It refuses
            rather than relabelling real data.
    """
    cdef vector[string] c_drop
    cdef vector[pair[string, string]] c_rename
    cdef vector[string] c_add
    cdef vector[pair[string, string]] c_retype
    cdef const uint8_t* src_ptr
    cdef size_t src_len = len(source)
    cdef vector[uint8_t] out

    for name in (drop or ()):
        c_drop.push_back(_to_std_string(name))
    for old, new in dict(rename or {}).items():
        c_rename.push_back(pair[string, string](_to_std_string(old),
                                                _to_std_string(new)))
    for donor in (add or ()):
        if not isinstance(donor, bytes):
            raise TypeError("patch_columns: each `add` donor must be parquet bytes")
        c_add.push_back(string(<const char*><bytes>donor, len(<bytes>donor)))
    for name, donor in dict(retype or {}).items():
        if not isinstance(donor, bytes):
            raise TypeError("patch_columns: each `retype` donor must be parquet bytes")
        c_retype.push_back(pair[string, string](
            _to_std_string(name),
            string(<const char*><bytes>donor, len(<bytes>donor))))

    if src_len == 0:
        raise ValueError("patch_columns: source is empty")

    src_ptr = <const uint8_t*><const char*>source
    with nogil:
        out = PatchParquetColumnsByName(src_ptr, src_len, c_drop, c_rename, c_add,
                                        c_retype)

    return PyBytes_FromStringAndSize(<const char*>out.data(), out.size())


def append_row_groups(list segments not None):
    """Concatenate row groups of same-schema parquet files without decoding them.

    `segments` is a list of `(source_bytes, row_group_indices)`; the result holds
    those row groups in the order given, each chunk copied byte-for-byte. Every
    source must declare the first source's schema exactly. The result carries no
    PageIndex and no file-level NDV.

    Raises:
        RuntimeError: a source is not parquet, schemas differ, or an index names
            a row group the source does not have.
    """
    cdef vector[AppendSegment] c_segments
    cdef AppendSegment seg
    cdef vector[uint8_t] out
    cdef bytes data
    if not segments:
        raise ValueError("append_row_groups: there is nothing to append")
    for source, row_groups in segments:
        if type(source) is not bytes:
            raise TypeError("append_row_groups: each source must be parquet bytes")
        data = <bytes>source  # `segments` keeps it alive for the call
        seg.src = <const uint8_t*><const char*>data
        seg.len = len(data)
        seg.row_groups.clear()
        for rg in row_groups:
            seg.row_groups.push_back(<int64_t>rg)
        c_segments.push_back(seg)
    with nogil:
        out = AppendParquetRowGroups(c_segments)
    return PyBytes_FromStringAndSize(<const char*>out.data(), out.size())
