
# distutils: language = c++
#
# Python/Cython edge for the rugo parquet writer.
#
# write_parquet(morsel) -> bytes
#
# Reads each column's DrakenVector in LOGICAL ROW ORDER (data[selection[i]]),
# gathers it into a contiguous logical-order buffer, and hands plain typed
# buffers + the (already logical-row-indexed) validity mask to the pure-C++
# encoder in _parquet_writer.hpp. The encoder knows nothing about draken — this
# is the only place vectors are touched, mirroring how the reader keeps decode
# independent of vector construction.
#
# Phase 1 scope: INT64, FLOAT64, BOOL, VARCHAR/NVARCHAR/VARBINARY; PLAIN,
# UNCOMPRESSED, single row group. Other physical types fail loud.

cimport cython

from libc.stdint cimport uint8_t, uint16_t, uint32_t, uint64_t, int8_t, int16_t, int32_t, int64_t
from libc.string cimport memcpy
from libcpp.memory cimport shared_ptr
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
    DRAKEN_TIME32,
    DRAKEN_TIME64,
    DRAKEN_INTERVAL,
    DRAKEN_DECIMAL,
    DRAKEN_DECIMAL128,
    DRAKEN_UUID,
    DRAKEN_ARRAY,
    DRAKEN_NULL,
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
    StrSlice,
    WriteParquet,
    PatchParquetColumnsByName,
    AppendSegment,
    AppendParquetRowGroups,
    StreamingParquetWriter,
    ShredType,
    VariantColumn,
    infer_variant,
    PT_INT32,
    PT_INT64,
    PT_FLOAT,
    PT_DOUBLE,
    PT_BOOLEAN,
    PT_BYTE_ARRAY,
    PT_FLBA,
    LK_NONE,
    LK_DATE,
    LK_TIMESTAMP,
    LK_DECIMAL,
    LK_TIME,
    LK_INTERVAL,
    LK_UUID,
    LK_FLOAT16,
    TU_MILLIS,
    TU_MICROS,
    TU_NANOS,
    CODEC_UNCOMPRESSED,
    CODEC_ZSTD,
    PROFILE_FAST,
    PROFILE_STORAGE,
)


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


@cython.cdivision(True)
cdef inline int64_t _floordiv_pos(int64_t a, int64_t b) noexcept nogil:
    """Floor division for a positive divisor b (Python `//` semantics), in
    plain C arithmetic so it's usable inside `with nogil` blocks — Cython's
    default `//`/`%` on C ints requires the GIL for the zero-division check."""
    cdef int64_t q = a / b
    if a % b != 0 and a < 0:
        q -= 1
    return q


cdef inline void _put_u32le(uint8_t* dst, size_t off, uint32_t v) noexcept nogil:
    dst[off] = <uint8_t>(v & 0xFF)
    dst[off + 1] = <uint8_t>((v >> 8) & 0xFF)
    dst[off + 2] = <uint8_t>((v >> 16) & 0xFF)
    dst[off + 3] = <uint8_t>((v >> 24) & 0xFF)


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
                  alp=False, bint statistics=True,
                  Py_ssize_t narrow_chunk_bytes=0, Py_ssize_t narrow_run_blocks=0,
                  Py_ssize_t narrow_held_budget_bytes=0, dict field_ids=None):
    """Serialize a Morsel to a parquet file (bytes).

    compression: "zstd" (default) or "none". Anything else raises ValueError.
    profile: "fast" (default) or "storage" — selects the compression effort.
        The zstd level is never passed in; it is chosen per column from the
        column's physical type. "fast" is for CTAS/upload latency; "storage"
        raises only the BYTE_ARRAY level, for the defragmenter. Requires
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
        dictionary (zero re-hash); a low-cardinality dense column is
        auto-dictionaried; otherwise not dictionary-encoded. False disables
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
    alp: False (default) writes FLOAT32/FLOAT64 data pages PLAIN. True encodes
        every FLOAT32/FLOAT64 column's data pages (ARRAY leaves included) with
        ALP, parquet encoding 10; an iterable of column names (str) limits it
        to those, and naming a column that is absent or not FLOAT32/FLOAT64
        raises ValueError. ALP is a Preview encoding in the parquet spec: a
        reader without ALP support cannot read those columns, so it is opt-in.
        A chunk keeps ALP only when it is smaller than PLAIN (bytes before
        compression); otherwise that chunk is written PLAIN. A
        dictionary-encoded chunk is unaffected (its data pages are codes and
        its dictionary page stays PLAIN).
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
    return _encode(morsel, compression, False, bloom_filters, dictionary,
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
                              alp=False,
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
    return _encode(morsel, compression, True, bloom_filters, dictionary,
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


cdef _encode(Morsel morsel, str compression, bint want_bounds, object bloom_filters,
             bint use_dict=True, Py_ssize_t max_rows_per_row_group=DEFAULT_ROWS_PER_ROW_GROUP,
             Py_ssize_t max_page_bytes=0, object stream_writer=None,
             object sorted_by=None, bint sorted_descending=False,
             str profile="fast", bint page_index=True,
             Py_ssize_t row_groups_per_block=DEFAULT_ROW_GROUPS_PER_BLOCK,
             object alp=False, bint statistics=True,
             Py_ssize_t narrow_chunk_bytes=0, Py_ssize_t narrow_run_blocks=0,
             Py_ssize_t narrow_held_budget_bytes=0, dict field_ids=None):
    cdef int codec
    cdef int profile_id = _resolve_profile("write_parquet", compression, profile)
    # Resolve the bloom-filter request: all-eligible / none / a name set.
    cdef bint bloom_all = (bloom_filters is True)
    cdef set bloom_names
    cdef bint bloom_by_name = False
    if not bloom_all and bloom_filters and bloom_filters is not True:
        bloom_by_name = True
        bloom_names = set()
        for _bn in bloom_filters:
            bloom_names.add(_bn.decode("utf-8") if isinstance(_bn, bytes) else _bn)
    # Resolve the ALP request: none / every FLOAT32-64 column / named columns.
    # Each name is held as str AND utf-8 bytes, so it matches a morsel name of
    # either type without a type test.
    cdef bint alp_all = (alp is True)
    cdef bint alp_by_name = not alp_all and alp is not False and alp is not None
    cdef list alp_requested = []
    cdef set alp_names = set()
    if alp_by_name:
        for _an in alp:
            alp_requested.append(_an)
            alp_names.add(_an)
            alp_names.add(_an.encode("utf-8"))
    # Resolve the sort-order hint's column name once (caller-asserted, not
    # verified — see write_parquet's docstring).
    cdef str sorted_by_name = None
    if sorted_by is not None:
        sorted_by_name = sorted_by.decode("utf-8") if isinstance(sorted_by, bytes) else sorted_by
    if compression == "zstd":
        codec = CODEC_ZSTD
    elif compression == "none" or compression == "uncompressed":
        codec = CODEC_UNCOMPRESSED
    else:
        raise ValueError(
            "write_parquet: compression must be 'zstd' or 'none', got %r"
            % (compression,)
        )

    cdef Py_ssize_t ncols = morsel._num_columns()
    if ncols == 0:
        raise ValueError("write_parquet: morsel has no columns")
    cdef Py_ssize_t nrows = morsel.num_rows
    cdef list names = morsel._col_names

    cdef vector[ColumnInput] cols
    cols.reserve(ncols)

    # Owning logical-order buffers. Reserved to ncols so push_back never
    # reallocates — the .data() pointers handed to ColumnInput stay valid for
    # the lifetime of the WriteParquet call below.
    cdef vector[vector[int32_t]] i32_store
    cdef vector[vector[int64_t]] i64_store
    cdef vector[vector[float]] f32_store
    cdef vector[vector[double]] f64_store
    cdef vector[vector[uint8_t]] bool_store
    cdef vector[vector[StrSlice]] str_store
    cdef vector[vector[uint8_t]] dec_store   # raw native-endian unscaled bytes
    cdef vector[vector[uint8_t]] null_store  # synthesized all-null validity masks
    cdef vector[vector[uint8_t]] level_store # array rep/def level buffers
    cdef vector[vector[uint32_t]] codes_store # per-row dict codes (preserve path)
    cdef vector[vector[uint32_t]] row_offset_store # row->level / row->element offset indexes (array cols)
    codes_store.reserve(ncols)
    i32_store.reserve(ncols)
    i64_store.reserve(ncols)
    f32_store.reserve(ncols)
    f64_store.reserve(ncols)
    bool_store.reserve(ncols)
    str_store.reserve(ncols)
    dec_store.reserve(ncols)
    null_store.reserve(ncols)
    level_store.reserve(2 * ncols)

    # Per-ColumnInput (physical type, is_utf8, logical kind) for bound decoding,
    # None for a VARIANT leaf; `owners` is the morsel column each was written from.
    cdef list kinds = []
    cdef list owners = []
    # VARIANT columns, written as their shredded leaves: each owns the buffers its
    # leaves point into, so it lives until the write below returns.
    cdef vector[shared_ptr[VariantColumn]] variants
    cdef ShredType shred
    cdef size_t variant_k = 0
    cdef size_t first_leaf
    cdef Py_ssize_t sample
    cdef str vname

    cdef Vector v
    cdef const DrakenVector* dv
    cdef const uint32_t* sel
    cdef DrakenType t
    cdef Py_ssize_t i, j
    cdef uint32_t p
    cdef ColumnInput ci

    cdef const int32_t* src32
    cdef const int64_t* src64
    cdef const double* srcf
    cdef const uint8_t* srcb
    cdef DrakenStringArena* arena
    cdef const DrakenStringSlot* slot
    cdef vector[int32_t] tmp32
    cdef vector[int64_t] tmp64
    cdef vector[float] tmpf32
    # Narrowed ARRAY-leaf buffers. The per-element loops below stage every
    # integer leaf in `elem_i64` and every float leaf in `elem_f64` (one branch
    # per source width, already written and tested); a single nogil pass then
    # narrows the staged buffer to the leaf's OWN parquet width. Doing it here,
    # rather than threading two more element kinds through every push site in
    # those loops, keeps the change to one pass and one place. The pass is
    # sequential, nogil and trivially vectorizable — cheap next to the
    # push_back loop that just produced the buffer.
    cdef vector[int32_t] elem_i32
    cdef vector[float] elem_f32
    cdef DrakenType leaf_draken_t
    cdef Py_ssize_t e_n
    cdef vector[double] tmpf
    cdef vector[uint8_t] tmpb
    cdef vector[StrSlice] tmps
    cdef vector[uint8_t] tmpdec
    cdef vector[uint8_t] tmpnull
    cdef vector[uint32_t] tmpc
    cdef StrSlice ss
    cdef bint did_preserve
    cdef bint dict_shape
    cdef uint32_t dict_n
    cdef int dec_w
    cdef long mul
    cdef int64_t months, us, days, millis
    cdef int64_t bad_row
    cdef object unit, scale_obj, prec_obj, dim_obj, lk_obj
    cdef uint32_t dim
    cdef const uint16_t* fp16_data
    cdef vector[uint8_t] fp16_elems
    cdef size_t fp16_at
    cdef int64_t fp16_bad_row
    # ARRAY locals
    cdef Vector child
    cdef const DrakenVector* cdv
    cdef const uint32_t* child_sel
    cdef const uint8_t* child_val
    cdef const int32_t* offs
    cdef DrakenStringArena* child_arena
    cdef const DrakenStringSlot* child_slot
    cdef DrakenType ct
    cdef int elem_kind
    cdef int32_t a_start, a_end
    cdef Py_ssize_t k
    cdef uint32_t cp
    cdef uint8_t rlev
    cdef vector[uint8_t] rep_v, def_v
    cdef vector[int64_t] elem_i64
    cdef vector[double] elem_f64
    cdef vector[uint8_t] elem_b
    cdef vector[StrSlice] elem_s
    # depth-2 nested ARRAY (list<list<scalar>>) locals
    cdef Vector leafv
    cdef const DrakenVector* mid_dv
    cdef const DrakenVector* leaf_dv
    cdef const int32_t* offs_mid
    cdef const uint32_t* mid_sel
    cdef const uint8_t* mid_val
    cdef const uint32_t* leaf_sel
    cdef const uint8_t* leaf_val
    cdef DrakenType leaf_t
    cdef int32_t mstart, mend, lstart, lend
    cdef uint32_t mp, lp
    cdef Py_ssize_t mi, li
    cdef bint first_in_record, first_in_mid
    # Row-group splitting for arrays: row r's levels are
    # [row_lvl_off[r], row_lvl_off[r+1]) and its elements are
    # [row_elem_off[r], row_elem_off[r+1]) -- see ColumnInput comment.
    cdef vector[uint32_t] row_lvl_off, row_elem_off

    # Keep every column Vector (and ARRAY child Vector) referenced until after
    # WriteParquet: StrSlice pointers and preserved dict buffers point into
    # vector-owned memory, and a rebound loop-local would free a child arena
    # mid-build (zeroing already-captured string element bytes).
    cdef list keepalive = []

    for i in range(ncols):
        v = morsel._get_column(i)
        keepalive.append(v)
        dv = v.unified()
        sel = dv.selection
        t = dv.type

        ci = ColumnInput()
        ci.name = _to_std_string(names[i])
        ci.validity = dv.validity

        # Draken logical descriptor for kinds parquet CANNOT express. DATE /
        # TIME / TIMESTAMP / DECIMAL / INTERVAL all have a parquet logical type
        # to map onto and are annotated in the schema by the type branches
        # below, so they need nothing here. IPV4 has no parquet equivalent at
        # all — it is DRAKEN_UINT32 plus a descriptor the DrakenVector does not
        # carry — so without this side channel the column is written as a bare
        # unsigned integer and read back as one: well-formed, wrong type, no
        # error. See ColumnInput::draken_logical_kind in _parquet_writer.hpp
        # for the wire format and why only unexpressible kinds belong there.
        lk_obj = v._nb.logical_type_kind
        if lk_obj is not None and <int>lk_obj.value == _DRAKEN_LK_IPV4:
            ci.draken_logical_kind = _DRAKEN_LK_IPV4

        # A compressed-shape vector (constant or true dict) already carries a
        # dictionary: `data` holds dict_n unique values and `selection` the
        # per-row codes. Eligible-type branches preserve it (set did_preserve);
        # the codes are stamped centrally after the type dispatch.
        if t == DRAKEN_VARIANT:
            # Written as its shredded group, one ColumnInput per leaf
            # (docs/parquet_variant_design.md §5.4). The shredding is learnt from the
            # file's first row group and kept for the rest of the file.
            vname = names[i].decode("utf-8") if type(names[i]) is bytes else names[i]
            if sorted_by_name is not None and vname == sorted_by_name:
                raise ValueError("write_parquet: sorted_by names column %r, a VARIANT, "
                                 "which has no order" % (vname,))
            if bloom_by_name and vname in bloom_names:
                raise ValueError("write_parquet: bloom_filters names column %r, a VARIANT, "
                                 "which is written without a bloom filter" % (vname,))
            if alp_by_name and names[i] in alp_names:
                raise ValueError("write_parquet: alp names column %r, which is not "
                                 "FLOAT32/FLOAT64" % (vname,))
            arena = <DrakenStringArena*>dv.data
            tmps = vector[StrSlice]()
            tmps.resize(nrows)
            with nogil:
                for j in range(nrows):
                    slot = &arena.slots[sel[j]]
                    ss.ptr = str_data(slot, arena.arena)
                    ss.len = str_length(slot)
                    tmps[j] = ss
            str_store.push_back(tmps)
            if stream_writer is not None and (<_StreamingParquetWriter>stream_writer)._shred_known:
                if variant_k >= (<_StreamingParquetWriter>stream_writer)._shred.size():
                    raise ValueError("write_parquet: column %r is a VARIANT, and the first "
                                     "row group has fewer" % (vname,))
                shred = (<_StreamingParquetWriter>stream_writer)._shred[variant_k]
            else:
                sample = nrows
                if 0 < max_rows_per_row_group < nrows:
                    sample = max_rows_per_row_group
                with nogil:
                    shred = infer_variant(str_store.back().data(), dv.validity, <size_t>sample)
                if stream_writer is not None:
                    (<_StreamingParquetWriter>stream_writer)._shred.push_back(shred)
            variant_k += 1
            variants.push_back(shared_ptr[VariantColumn](new VariantColumn(ci.name, shred)))
            first_leaf = cols.size()
            with nogil:
                variants.back().get().append(str_store.back().data(), dv.validity,
                                             <size_t>nrows, use_dict, cols)
            for j in range(<Py_ssize_t>first_leaf, <Py_ssize_t>cols.size()):
                owners.append(i)
                kinds.append(None)
            continue

        did_preserve = False
        dict_n = dv.data_length
        dict_shape = use_dict and dict_n >= 1 and dict_n < <uint32_t>nrows

        # Below: per-column setup (Python attribute/name access, validation)
        # happens under the GIL; the O(nrows) materialization loop for each
        # branch runs `with nogil` — it only touches typed C/C++ locals.

        if t == DRAKEN_INT64:
            tmp64 = vector[int64_t]()
            src64 = <const int64_t*>dv.data
            with nogil:
                if dict_shape:
                    tmp64.resize(dict_n)
                    for j in range(dict_n):
                        tmp64[j] = src64[j]
                    did_preserve = True
                else:
                    tmp64.resize(nrows)
                    for j in range(nrows):
                        tmp64[j] = src64[sel[j]]
                    ci.dict_enabled = use_dict
            i64_store.push_back(tmp64)
            ci.type = PT_INT64
            ci.i64 = i64_store.back().data()

        elif t == DRAKEN_INT8 or t == DRAKEN_INT16 or t == DRAKEN_INT32:
            # Parquet's narrowest integer physical type is INT32, so int8/int16
            # sign-extend into it and carry an INTEGER(8|16, isSigned=true)
            # annotation to record the declared width. INT32 needs no annotation
            # — the physical type already says exactly that.
            tmp32 = vector[int32_t]()
            with nogil:
                if dict_shape:
                    tmp32.resize(dict_n)
                    if t == DRAKEN_INT32:
                        for j in range(dict_n):
                            tmp32[j] = (<const int32_t*>dv.data)[j]
                    elif t == DRAKEN_INT16:
                        for j in range(dict_n):
                            tmp32[j] = (<const int16_t*>dv.data)[j]
                    else:
                        for j in range(dict_n):
                            tmp32[j] = (<const int8_t*>dv.data)[j]
                    did_preserve = True
                else:
                    tmp32.resize(nrows)
                    if t == DRAKEN_INT32:
                        for j in range(nrows):
                            tmp32[j] = (<const int32_t*>dv.data)[sel[j]]
                    elif t == DRAKEN_INT16:
                        for j in range(nrows):
                            tmp32[j] = (<const int16_t*>dv.data)[sel[j]]
                    else:
                        for j in range(nrows):
                            tmp32[j] = (<const int8_t*>dv.data)[sel[j]]
                    ci.dict_enabled = use_dict
            i32_store.push_back(tmp32)
            ci.type = PT_INT32
            ci.i32 = i32_store.back().data()
            if t == DRAKEN_INT8:
                ci.int_bit_width = 8
            elif t == DRAKEN_INT16:
                ci.int_bit_width = 16

        elif t == DRAKEN_UINT8 or t == DRAKEN_UINT16 or t == DRAKEN_UINT32:
            # uint8/16/32 all fit physical INT32 as a lossless bit reinterpret;
            # the INTEGER(width, isSigned=false) annotation tells a reader to
            # read the slot back as unsigned. A uint32 >= 2**31 therefore lands
            # in a NEGATIVE int32 slot — correct on the wire, but it is why
            # compute_stats and the sorted-dictionary comparator must order
            # unsigned columns with an unsigned compare.
            tmp32 = vector[int32_t]()
            with nogil:
                if dict_shape:
                    tmp32.resize(dict_n)
                    if t == DRAKEN_UINT32:
                        for j in range(dict_n):
                            tmp32[j] = <int32_t>(<const uint32_t*>dv.data)[j]
                    elif t == DRAKEN_UINT16:
                        for j in range(dict_n):
                            tmp32[j] = <int32_t>(<const uint16_t*>dv.data)[j]
                    else:
                        for j in range(dict_n):
                            tmp32[j] = <int32_t>(<const uint8_t*>dv.data)[j]
                    did_preserve = True
                else:
                    tmp32.resize(nrows)
                    if t == DRAKEN_UINT32:
                        for j in range(nrows):
                            tmp32[j] = <int32_t>(<const uint32_t*>dv.data)[sel[j]]
                    elif t == DRAKEN_UINT16:
                        for j in range(nrows):
                            tmp32[j] = <int32_t>(<const uint16_t*>dv.data)[sel[j]]
                    else:
                        for j in range(nrows):
                            tmp32[j] = <int32_t>(<const uint8_t*>dv.data)[sel[j]]
                    ci.dict_enabled = use_dict
            i32_store.push_back(tmp32)
            ci.type = PT_INT32
            ci.i32 = i32_store.back().data()
            ci.is_unsigned = True
            if t == DRAKEN_UINT8:
                ci.int_bit_width = 8
            elif t == DRAKEN_UINT16:
                ci.int_bit_width = 16
            else:
                ci.int_bit_width = 32

        elif t == DRAKEN_UINT64:
            # uint64 needs the full INT64 slot; INTEGER(64, isSigned=false) makes
            # a value > INT64_MAX reinterpreted rather than truncated — the bit
            # pattern of the int64 slot IS the uint64 magnitude.
            tmp64 = vector[int64_t]()
            with nogil:
                if dict_shape:
                    tmp64.resize(dict_n)
                    for j in range(dict_n):
                        tmp64[j] = <int64_t>(<const uint64_t*>dv.data)[j]
                    did_preserve = True
                else:
                    tmp64.resize(nrows)
                    for j in range(nrows):
                        tmp64[j] = <int64_t>(<const uint64_t*>dv.data)[sel[j]]
                    ci.dict_enabled = use_dict
            i64_store.push_back(tmp64)
            ci.type = PT_INT64
            ci.i64 = i64_store.back().data()
            ci.is_unsigned = True
            ci.int_bit_width = 64

        elif t == DRAKEN_FLOAT64:
            tmpf = vector[double]()
            srcf = <const double*>dv.data
            with nogil:
                if dict_shape:
                    tmpf.resize(dict_n)
                    for j in range(dict_n):
                        tmpf[j] = srcf[j]
                    did_preserve = True
                else:
                    tmpf.resize(nrows)
                    for j in range(nrows):
                        tmpf[j] = srcf[sel[j]]
                    ci.dict_enabled = use_dict
            f64_store.push_back(tmpf)
            ci.type = PT_DOUBLE
            ci.f64 = f64_store.back().data()

        elif t == DRAKEN_BOOL:
            tmpb = vector[uint8_t]()
            tmpb.resize(nrows)
            srcb = <const uint8_t*>dv.data  # bit-packed, LSB-first, by physical idx
            with nogil:
                for j in range(nrows):
                    p = sel[j]
                    tmpb[j] = (srcb[p >> 3] >> (p & 7)) & 1
            bool_store.push_back(tmpb)
            ci.type = PT_BOOLEAN
            ci.boolean = bool_store.back().data()

        elif t == DRAKEN_VARCHAR or t == DRAKEN_NVARCHAR or t == DRAKEN_VARBINARY:
            arena = <DrakenStringArena*>dv.data
            tmps = vector[StrSlice]()
            with nogil:
                if dict_shape:
                    tmps.resize(dict_n)
                    for j in range(dict_n):
                        slot = &arena.slots[j]
                        ss.ptr = str_data(slot, arena.arena)
                        ss.len = str_length(slot)
                        tmps[j] = ss
                    did_preserve = True
                else:
                    tmps.resize(nrows)
                    for j in range(nrows):
                        slot = &arena.slots[sel[j]]
                        ss.ptr = str_data(slot, arena.arena)
                        ss.len = str_length(slot)
                        tmps[j] = ss
                    ci.dict_enabled = use_dict
            str_store.push_back(tmps)
            ci.type = PT_BYTE_ARRAY
            ci.is_utf8 = (t != DRAKEN_VARBINARY)  # VARCHAR/NVARCHAR -> UTF8
            ci.strs = str_store.back().data()

        elif t == DRAKEN_FLOAT32:
            # Written as parquet FLOAT, at its own width. This used to widen to
            # DOUBLE — lossless per VALUE, but the file then declared float64 and
            # every reader bound the column at 8 bytes, so a FLOAT32 column could
            # not survive a rugo write/read round trip as FLOAT32.
            tmpf32 = vector[float]()
            with nogil:
                if dict_shape:
                    tmpf32.resize(dict_n)
                    for j in range(dict_n):
                        tmpf32[j] = (<const float*>dv.data)[j]
                    did_preserve = True
                else:
                    tmpf32.resize(nrows)
                    for j in range(nrows):
                        tmpf32[j] = (<const float*>dv.data)[sel[j]]
                    ci.dict_enabled = use_dict
            f32_store.push_back(tmpf32)
            ci.type = PT_FLOAT
            ci.f32 = f32_store.back().data()

        elif t == DRAKEN_TIME32 or t == DRAKEN_TIME64:
            unit = v._nb.logical_type_unit
            if unit is None:
                raise ValueError(
                    "write_parquet: TIME column %r missing logical-type unit"
                    % (names[i],))
            ci.logical = LK_TIME
            if t == DRAKEN_TIME32:
                # parquet TIME(INT32) is MILLIS only; seconds -> millis.
                mul = 1000 if unit == "s" else 1
                ci.ts_unit = TU_MILLIS
                tmp32 = vector[int32_t]()
                tmp32.resize(nrows)
                with nogil:
                    for j in range(nrows):
                        tmp32[j] = (<const int32_t*>dv.data)[sel[j]] * mul
                i32_store.push_back(tmp32)
                ci.type = PT_INT32
                ci.i32 = i32_store.back().data()
            else:
                ci.ts_unit = TU_NANOS if unit == "ns" else TU_MICROS
                tmp64 = vector[int64_t]()
                tmp64.resize(nrows)
                with nogil:
                    for j in range(nrows):
                        tmp64[j] = (<const int64_t*>dv.data)[sel[j]]
                i64_store.push_back(tmp64)
                ci.type = PT_INT64
                ci.i64 = i64_store.back().data()

        elif t == DRAKEN_INTERVAL:
            # draken slot = [int64 months][int64 us]; parquet INTERVAL =
            # FLBA(12) of 3 LE uint32 (months, days, millis). Sub-ms is dropped
            # (parquet INTERVAL is millisecond resolution). The fields are
            # uint32, so a negative interval, or more than 4294967295 months, has
            # no representation: refused. (days cannot overflow: int64 us is
            # ~106.7 million days.)
            srcb = <const uint8_t*>dv.data  # reinterpret as int64 pairs below
            tmpdec = vector[uint8_t]()
            tmpdec.resize(<size_t>nrows * 12)
            bad_row = -1
            with nogil:
                for j in range(nrows):
                    p = sel[j]
                    months = (<const int64_t*>dv.data)[2 * p]
                    us = (<const int64_t*>dv.data)[2 * p + 1]
                    # months outside uint32 (negative or > 4294967295) has high bits set
                    if ((months >> 32) != 0 or us < 0) and (
                            dv.validity == NULL or (dv.validity[j >> 3] >> (j & 7)) & 1):
                        bad_row = j
                        break
                    days = _floordiv_pos(us, 86400000000)
                    millis = _floordiv_pos(us - days * <int64_t>86400000000, 1000)
                    _put_u32le(tmpdec.data(), <size_t>j * 12, <uint32_t>months)
                    _put_u32le(tmpdec.data(), <size_t>j * 12 + 4, <uint32_t>days)
                    _put_u32le(tmpdec.data(), <size_t>j * 12 + 8, <uint32_t>millis)
            if bad_row >= 0:
                raise ValueError(
                    "write_parquet: INTERVAL column %r has a value parquet cannot hold at "
                    "row %d; parquet INTERVAL stores months, days and milliseconds as "
                    "unsigned 32-bit numbers, so a negative interval or more than "
                    "4294967295 months is refused"
                    % (names[i], bad_row))
            dec_store.push_back(tmpdec)
            ci.type = PT_FLBA
            ci.logical = LK_INTERVAL
            ci.dec_width = 12
            ci.dec_raw = dec_store.back().data()

        elif t == DRAKEN_DATE32:
            tmp32 = vector[int32_t]()
            src32 = <const int32_t*>dv.data
            with nogil:
                if dict_shape:
                    tmp32.resize(dict_n)
                    for j in range(dict_n):
                        tmp32[j] = src32[j]
                    did_preserve = True
                else:
                    tmp32.resize(nrows)
                    for j in range(nrows):
                        tmp32[j] = src32[sel[j]]
                    ci.dict_enabled = use_dict
            i32_store.push_back(tmp32)
            ci.type = PT_INT32
            ci.logical = LK_DATE
            ci.i32 = i32_store.back().data()

        elif t == DRAKEN_TIMESTAMP64:
            # Stored int64 is in the descriptor's unit. Map us/ms/ns to the
            # matching parquet TimeUnit (lossless); convert seconds -> micros.
            unit = v._nb.logical_type_unit
            if unit is None:
                raise ValueError(
                    "write_parquet: TIMESTAMP column %r missing logical-type "
                    "descriptor (unit)" % (names[i],))
            mul = 1
            if unit == "us":
                ci.ts_unit = TU_MICROS
            elif unit == "ms":
                ci.ts_unit = TU_MILLIS
            elif unit == "ns":
                ci.ts_unit = TU_NANOS
            elif unit == "s":
                ci.ts_unit = TU_MICROS
                mul = 1000000
            else:
                raise ValueError(
                    "write_parquet: unsupported timestamp unit %r for %r"
                    % (unit, names[i]))
            tmp64 = vector[int64_t]()
            src64 = <const int64_t*>dv.data
            with nogil:
                if dict_shape:
                    tmp64.resize(dict_n)
                    for j in range(dict_n):
                        tmp64[j] = src64[j] * mul
                    did_preserve = True
                else:
                    tmp64.resize(nrows)
                    for j in range(nrows):
                        tmp64[j] = src64[sel[j]] * mul
                    ci.dict_enabled = use_dict
            i64_store.push_back(tmp64)
            ci.type = PT_INT64
            ci.logical = LK_TIMESTAMP
            ci.i64 = i64_store.back().data()

        elif t == DRAKEN_DECIMAL or t == DRAKEN_DECIMAL128:
            scale_obj = v._nb.logical_type_scale
            prec_obj = v._nb.logical_type_precision
            if scale_obj is None or prec_obj is None:
                raise ValueError(
                    "write_parquet: DECIMAL column %r missing logical-type "
                    "descriptor (scale/precision)" % (names[i],))
            dec_w = 8 if t == DRAKEN_DECIMAL else 16
            tmpdec = vector[uint8_t]()
            srcb = <const uint8_t*>dv.data
            with nogil:
                if dict_shape:
                    tmpdec.resize(<size_t>dict_n * dec_w)
                    memcpy(tmpdec.data(), srcb, <size_t>dict_n * dec_w)
                    did_preserve = True
                else:
                    tmpdec.resize(<size_t>nrows * dec_w)
                    for j in range(nrows):
                        memcpy(tmpdec.data() + <size_t>j * dec_w,
                               srcb + <size_t>sel[j] * dec_w, dec_w)
                    ci.dict_enabled = use_dict
            dec_store.push_back(tmpdec)
            ci.type = PT_FLBA
            ci.logical = LK_DECIMAL
            ci.dec_width = dec_w
            ci.dec_scale = <int>scale_obj
            ci.dec_precision = <int>prec_obj
            ci.dec_raw = dec_store.back().data()

        elif t == DRAKEN_UUID:
            # FLBA(16) annotated UUID: the 16 bytes verbatim (network order is the
            # storage order on both sides — docs/UUID_TYPE_DESIGN.md).
            tmpdec = vector[uint8_t]()
            tmpdec.resize(<size_t>nrows * 16)
            srcb = <const uint8_t*>dv.data
            with nogil:
                for j in range(nrows):
                    memcpy(tmpdec.data() + <size_t>j * 16, srcb + <size_t>sel[j] * 16, 16)
            dec_store.push_back(tmpdec)
            ci.type = PT_FLBA
            ci.logical = LK_UUID
            ci.dec_width = 16
            ci.dec_raw = dec_store.back().data()

        elif t == DRAKEN_NULL:
            # Typeless all-null column: emit INT32 with an all-null validity
            # mask (no values written). The INT32 buffer is never read.
            tmpnull = vector[uint8_t]()
            tmpnull.resize((nrows + 7) // 8)  # zero-initialized => all null
            null_store.push_back(tmpnull)
            tmp32 = vector[int32_t]()
            tmp32.resize(nrows)
            i32_store.push_back(tmp32)
            ci.type = PT_INT32
            ci.validity = null_store.back().data()  # override: all-null
            ci.i32 = i32_store.back().data()

        elif t == DRAKEN_ARRAY:
            # LIST: 3-level parquet encoding. data = int32 offsets[len+1];
            # child via array_child. def: 0=null list, 1=empty, 2=null elem,
            # 3=present; rep: 0=new row, 1=continuation.
            offs = <const int32_t*>dv.data

            rep_v = vector[uint8_t]()
            def_v = vector[uint8_t]()
            elem_i64 = vector[int64_t]()
            elem_f64 = vector[double]()
            elem_b = vector[uint8_t]()
            elem_s = vector[StrSlice]()
            row_lvl_off = vector[uint32_t]()
            row_elem_off = vector[uint32_t]()

            if v._nb.array_child_type is None:
                # Zero elements anywhere in this column (every row's list is
                # null or empty) -- array_child legitimately has no
                # child_owner to fetch here (draken_native.cpp raises rather
                # than return one). Every row can only encode def=0 (null
                # list) or def=1 (empty list); no element is ever written, so
                # the leaf physical type is arbitrary -- fall back to INT32,
                # the same convention as the DRAKEN_NULL column case above.
                elem_kind = 0
                leaf_draken_t = DRAKEN_INT32
                with nogil:
                    for j in range(nrows):
                        row_lvl_off.push_back(<uint32_t>rep_v.size())
                        row_elem_off.push_back(<uint32_t>elem_i64.size())
                        p = sel[j]
                        if dv.validity != NULL and not ((dv.validity[p >> 3] >> (p & 7)) & 1):
                            rep_v.push_back(0); def_v.push_back(0)   # null list
                        else:
                            rep_v.push_back(0); def_v.push_back(1)   # empty list
                    row_lvl_off.push_back(<uint32_t>rep_v.size())
                    row_elem_off.push_back(<uint32_t>elem_i64.size())
            else:
                child = Vector(v._nb.array_child)
                keepalive.append(child)
                cdv = child.unified()
                ct = cdv.type
                child_sel = cdv.selection
                child_val = cdv.validity

                if ct == DRAKEN_ARRAY:
                    # depth-2 nested list: list<list<scalar>>. `child` is the middle
                    # ARRAY vector; descend once more to the scalar leaf. All-nullable
                    # nesting scheme (max_rep=2, max_def=5); rep/def per the Dremel
                    # scheme the reader (_make_array_vector) inverts.
                    mid_dv = cdv
                    offs_mid = <const int32_t*>mid_dv.data
                    mid_sel = mid_dv.selection
                    mid_val = mid_dv.validity
                    leafv = Vector(child._nb.array_child)
                    keepalive.append(leafv)
                    leaf_dv = leafv.unified()
                    leaf_t = leaf_dv.type
                    leaf_sel = leaf_dv.selection
                    leaf_val = leaf_dv.validity
                    ci.array_depth = 2

                    leaf_draken_t = leaf_t
                    if leaf_t in (DRAKEN_INT8, DRAKEN_INT16, DRAKEN_INT32, DRAKEN_INT64,
                                  DRAKEN_UINT8, DRAKEN_UINT16, DRAKEN_UINT32,
                                  DRAKEN_UINT64):
                        elem_kind = 0
                    elif leaf_t == DRAKEN_FLOAT32 or leaf_t == DRAKEN_FLOAT64:
                        elem_kind = 1
                    elif leaf_t == DRAKEN_BOOL:
                        elem_kind = 2
                        ci.elem_type = PT_BOOLEAN
                    elif leaf_t in (DRAKEN_VARCHAR, DRAKEN_NVARCHAR, DRAKEN_VARBINARY,
                                    DRAKEN_VARIANT):
                        elem_kind = 3
                        ci.elem_type = PT_BYTE_ARRAY
                        ci.elem_is_utf8 = (leaf_t != DRAKEN_VARBINARY)
                        child_arena = <DrakenStringArena*>leaf_dv.data
                    else:
                        raise ValueError(
                            "write_parquet: unsupported nested ARRAY leaf type %d for "
                            "%r (supports int/uint/float/bool/string leaves)"
                            % (<int>leaf_t, names[i]))

                    with nogil:
                        for j in range(nrows):
                            row_lvl_off.push_back(<uint32_t>rep_v.size())
                            if elem_kind == 0:
                                row_elem_off.push_back(<uint32_t>elem_i64.size())
                            elif elem_kind == 1:
                                row_elem_off.push_back(<uint32_t>elem_f64.size())
                            elif elem_kind == 2:
                                row_elem_off.push_back(<uint32_t>elem_b.size())
                            else:
                                row_elem_off.push_back(<uint32_t>elem_s.size())
                            p = sel[j]
                            if dv.validity != NULL and not ((dv.validity[j >> 3] >> (j & 7)) & 1):
                                rep_v.push_back(0); def_v.push_back(0)   # null outer list
                                continue
                            mstart = offs[p]
                            mend = offs[p + 1]
                            if mstart == mend:
                                rep_v.push_back(0); def_v.push_back(1)   # empty outer list
                                continue
                            first_in_record = True
                            for mi in range(mstart, mend):
                                rlev = 0 if first_in_record else 1
                                if mid_val != NULL and not ((mid_val[mi >> 3] >> (mi & 7)) & 1):
                                    rep_v.push_back(rlev); def_v.push_back(2)  # null middle list
                                    first_in_record = False
                                    continue
                                mp = mid_sel[mi]
                                lstart = offs_mid[mp]
                                lend = offs_mid[mp + 1]
                                if lstart == lend:
                                    rep_v.push_back(rlev); def_v.push_back(3)  # empty middle list
                                    first_in_record = False
                                    continue
                                first_in_mid = True
                                for li in range(lstart, lend):
                                    if first_in_record:
                                        rlev = 0
                                    elif first_in_mid:
                                        rlev = 1
                                    else:
                                        rlev = 2
                                    rep_v.push_back(rlev)
                                    if leaf_val != NULL and not ((leaf_val[li >> 3] >> (li & 7)) & 1):
                                        def_v.push_back(4)                 # null leaf element
                                        first_in_record = False
                                        first_in_mid = False
                                        continue
                                    def_v.push_back(5)                     # present leaf element
                                    lp = leaf_sel[li]
                                    if elem_kind == 0:
                                        if leaf_t == DRAKEN_INT64:
                                            elem_i64.push_back((<const int64_t*>leaf_dv.data)[lp])
                                        elif leaf_t == DRAKEN_UINT64:
                                            elem_i64.push_back(<int64_t>(<const uint64_t*>leaf_dv.data)[lp])
                                        elif leaf_t == DRAKEN_INT32:
                                            elem_i64.push_back((<const int32_t*>leaf_dv.data)[lp])
                                        elif leaf_t == DRAKEN_UINT32:
                                            elem_i64.push_back(<int64_t>(<const uint32_t*>leaf_dv.data)[lp])
                                        elif leaf_t == DRAKEN_INT16:
                                            elem_i64.push_back((<const int16_t*>leaf_dv.data)[lp])
                                        elif leaf_t == DRAKEN_UINT16:
                                            elem_i64.push_back(<int64_t>(<const uint16_t*>leaf_dv.data)[lp])
                                        elif leaf_t == DRAKEN_INT8:
                                            elem_i64.push_back((<const int8_t*>leaf_dv.data)[lp])
                                        else:  # UINT8
                                            elem_i64.push_back(<int64_t>(<const uint8_t*>leaf_dv.data)[lp])
                                    elif elem_kind == 1:
                                        if leaf_t == DRAKEN_FLOAT64:
                                            elem_f64.push_back((<const double*>leaf_dv.data)[lp])
                                        else:
                                            elem_f64.push_back((<const float*>leaf_dv.data)[lp])
                                    elif elem_kind == 2:
                                        elem_b.push_back(((<const uint8_t*>leaf_dv.data)[lp >> 3] >> (lp & 7)) & 1)
                                    else:
                                        child_slot = &child_arena.slots[lp]
                                        ss.ptr = str_data(child_slot, child_arena.arena)
                                        ss.len = str_length(child_slot)
                                        elem_s.push_back(ss)
                                    first_in_record = False
                                    first_in_mid = False
                        # Sentinel: row_lvl_off[nrows]/row_elem_off[nrows] close the
                        # final row's [start, end) range.
                        row_lvl_off.push_back(<uint32_t>rep_v.size())
                        if elem_kind == 0:
                            row_elem_off.push_back(<uint32_t>elem_i64.size())
                        elif elem_kind == 1:
                            row_elem_off.push_back(<uint32_t>elem_f64.size())
                        elif elem_kind == 2:
                            row_elem_off.push_back(<uint32_t>elem_b.size())
                        else:
                            row_elem_off.push_back(<uint32_t>elem_s.size())
                else:
                    leaf_draken_t = ct
                    if ct in (DRAKEN_INT8, DRAKEN_INT16, DRAKEN_INT32, DRAKEN_INT64,
                              DRAKEN_UINT8, DRAKEN_UINT16, DRAKEN_UINT32, DRAKEN_UINT64):
                        elem_kind = 0
                    elif ct == DRAKEN_FLOAT32 or ct == DRAKEN_FLOAT64:
                        elem_kind = 1
                    elif ct == DRAKEN_BOOL:
                        elem_kind = 2
                        ci.elem_type = PT_BOOLEAN
                    elif ct in (DRAKEN_VARCHAR, DRAKEN_NVARCHAR, DRAKEN_VARBINARY,
                                DRAKEN_VARIANT):
                        elem_kind = 3
                        ci.elem_type = PT_BYTE_ARRAY
                        ci.elem_is_utf8 = (ct != DRAKEN_VARBINARY)
                        child_arena = <DrakenStringArena*>cdv.data
                    else:
                        raise ValueError(
                            "write_parquet: unsupported ARRAY element type %d for %r "
                            "(supports int/uint/float/bool/string elements)"
                            % (<int>ct, names[i]))
                    with nogil:
                        for j in range(nrows):
                            row_lvl_off.push_back(<uint32_t>rep_v.size())
                            if elem_kind == 0:
                                row_elem_off.push_back(<uint32_t>elem_i64.size())
                            elif elem_kind == 1:
                                row_elem_off.push_back(<uint32_t>elem_f64.size())
                            elif elem_kind == 2:
                                row_elem_off.push_back(<uint32_t>elem_b.size())
                            else:
                                row_elem_off.push_back(<uint32_t>elem_s.size())
                            p = sel[j]
                            if dv.validity != NULL and not ((dv.validity[p >> 3] >> (p & 7)) & 1):
                                rep_v.push_back(0); def_v.push_back(0)   # null list
                                continue
                            a_start = offs[p]
                            a_end = offs[p + 1]
                            if a_start == a_end:
                                rep_v.push_back(0); def_v.push_back(1)   # empty list
                                continue
                            for k in range(a_start, a_end):
                                rlev = 0 if k == a_start else 1  # ternary-in-push_back miscompiles
                                rep_v.push_back(rlev)
                                if child_val != NULL and not ((child_val[k >> 3] >> (k & 7)) & 1):
                                    def_v.push_back(2)                   # null element
                                    continue
                                def_v.push_back(3)                       # present element
                                cp = child_sel[k]
                                if elem_kind == 0:
                                    if ct == DRAKEN_INT64:
                                        elem_i64.push_back((<const int64_t*>cdv.data)[cp])
                                    elif ct == DRAKEN_UINT64:
                                        elem_i64.push_back(<int64_t>(<const uint64_t*>cdv.data)[cp])
                                    elif ct == DRAKEN_INT32:
                                        elem_i64.push_back((<const int32_t*>cdv.data)[cp])
                                    elif ct == DRAKEN_UINT32:
                                        elem_i64.push_back(<int64_t>(<const uint32_t*>cdv.data)[cp])
                                    elif ct == DRAKEN_INT16:
                                        elem_i64.push_back((<const int16_t*>cdv.data)[cp])
                                    elif ct == DRAKEN_UINT16:
                                        elem_i64.push_back(<int64_t>(<const uint16_t*>cdv.data)[cp])
                                    elif ct == DRAKEN_INT8:
                                        elem_i64.push_back((<const int8_t*>cdv.data)[cp])
                                    else:  # UINT8
                                        elem_i64.push_back(<int64_t>(<const uint8_t*>cdv.data)[cp])
                                elif elem_kind == 1:
                                    if ct == DRAKEN_FLOAT64:
                                        elem_f64.push_back((<const double*>cdv.data)[cp])
                                    else:
                                        elem_f64.push_back((<const float*>cdv.data)[cp])
                                elif elem_kind == 2:
                                    elem_b.push_back(((<const uint8_t*>cdv.data)[cp >> 3] >> (cp & 7)) & 1)
                                else:
                                    child_slot = &child_arena.slots[cp]
                                    ss.ptr = str_data(child_slot, child_arena.arena)
                                    ss.len = str_length(child_slot)
                                    elem_s.push_back(ss)
                        # Sentinel: row_lvl_off[nrows]/row_elem_off[nrows] close the
                        # final row's [start, end) range.
                        row_lvl_off.push_back(<uint32_t>rep_v.size())
                        if elem_kind == 0:
                            row_elem_off.push_back(<uint32_t>elem_i64.size())
                        elif elem_kind == 1:
                            row_elem_off.push_back(<uint32_t>elem_f64.size())
                        elif elem_kind == 2:
                            row_elem_off.push_back(<uint32_t>elem_b.size())
                        else:
                            row_elem_off.push_back(<uint32_t>elem_s.size())

            level_store.push_back(rep_v)
            ci.rep_levels = level_store.back().data()
            level_store.push_back(def_v)
            ci.def_levels = level_store.back().data()
            ci.num_levels = def_v.size()
            row_offset_store.push_back(row_lvl_off)
            ci.row_level_offsets = row_offset_store.back().data()
            row_offset_store.push_back(row_elem_off)
            ci.row_element_offsets = row_offset_store.back().data()
            ci.is_array = True
            ci.type = PT_BYTE_ARRAY  # placeholder; element type drives output
            if elem_kind == 0:
                # Same ruling as a scalar integer column: the leaf is stored at
                # the narrowest physical type that holds its DECLARED width, with
                # an INTEGER(bitWidth, isSigned) annotation where the physical
                # type does not already say it. Leaves used to widen to INT64
                # unconditionally (and every unsigned leaf claimed bitWidth 64),
                # so a list<int32> read back as a list<int64> and the declared
                # width was gone from the file.
                if leaf_draken_t in (DRAKEN_INT8, DRAKEN_INT16, DRAKEN_INT32,
                                     DRAKEN_UINT8, DRAKEN_UINT16, DRAKEN_UINT32):
                    # The staged int64 holds the value; the low 32 bits ARE the
                    # int32 slot, and for an unsigned value at or above 2**31
                    # that slot is negative — the on-wire convention the
                    # INTEGER(width, isSigned=false) annotation decodes.
                    e_n = <Py_ssize_t>elem_i64.size()
                    elem_i32 = vector[int32_t]()
                    elem_i32.resize(e_n)
                    with nogil:
                        for j in range(e_n):
                            elem_i32[j] = <int32_t>elem_i64[j]
                    i32_store.push_back(elem_i32)
                    ci.elem_type = PT_INT32
                    ci.i32 = i32_store.back().data()
                    ci.num_elements = i32_store.back().size()
                else:
                    i64_store.push_back(elem_i64); ci.i64 = i64_store.back().data()
                    ci.elem_type = PT_INT64
                    ci.num_elements = i64_store.back().size()
                if leaf_draken_t == DRAKEN_INT8:
                    ci.int_bit_width = 8
                elif leaf_draken_t == DRAKEN_INT16:
                    ci.int_bit_width = 16
                elif leaf_draken_t == DRAKEN_UINT8:
                    ci.is_unsigned = True; ci.int_bit_width = 8
                elif leaf_draken_t == DRAKEN_UINT16:
                    ci.is_unsigned = True; ci.int_bit_width = 16
                elif leaf_draken_t == DRAKEN_UINT32:
                    ci.is_unsigned = True; ci.int_bit_width = 32
                elif leaf_draken_t == DRAKEN_UINT64:
                    ci.is_unsigned = True; ci.int_bit_width = 64
                # INT32 / INT64 leaves stay bare: the physical type already says
                # exactly what they are (same rule as the scalar path).
            elif elem_kind == 1:
                if leaf_draken_t == DRAKEN_FLOAT32:
                    e_n = <Py_ssize_t>elem_f64.size()
                    elem_f32 = vector[float]()
                    elem_f32.resize(e_n)
                    with nogil:
                        for j in range(e_n):
                            elem_f32[j] = <float>elem_f64[j]
                    f32_store.push_back(elem_f32)
                    ci.elem_type = PT_FLOAT
                    ci.f32 = f32_store.back().data()
                    ci.num_elements = f32_store.back().size()
                else:
                    f64_store.push_back(elem_f64); ci.f64 = f64_store.back().data()
                    ci.elem_type = PT_DOUBLE
                    ci.num_elements = f64_store.back().size()
            elif elem_kind == 2:
                bool_store.push_back(elem_b); ci.boolean = bool_store.back().data()
                ci.num_elements = bool_store.back().size()
            else:
                str_store.push_back(elem_s); ci.strs = str_store.back().data()
                ci.num_elements = str_store.back().size()

        elif t == DRAKEN_VECTOR_FP16:
            # Parquet FINITE_VECTOR(dimension) over a REQUIRED FLBA(2) FLOAT16
            # element (ruling D-7; docs/RAG_EMBEDDING_COLUMN_DESIGN.md §4.1). The
            # half bits are copied verbatim: draken and parquet both store them
            # little-endian. A null row is a null vector (def 0); every other row
            # is exactly `dimension` present elements (def 2), and the spec
            # requires them finite, so a NaN or ±Inf is a hard write error.
            dim_obj = v._nb.logical_type_dimension
            if dim_obj is None:
                raise ValueError(
                    "write_parquet: VECTOR_FP16 column %r missing logical-type "
                    "descriptor (dimension)" % (names[i],))
            dim = <uint32_t><int>dim_obj
            fp16_data = <const uint16_t*>dv.data

            rep_v = vector[uint8_t]()
            def_v = vector[uint8_t]()
            fp16_elems = vector[uint8_t]()
            row_lvl_off = vector[uint32_t]()
            row_elem_off = vector[uint32_t]()
            fp16_bad_row = -1

            with nogil:
                for j in range(nrows):
                    row_lvl_off.push_back(<uint32_t>rep_v.size())
                    row_elem_off.push_back(<uint32_t>(fp16_elems.size() // 2))
                    p = sel[j]
                    if dv.validity != NULL and not ((dv.validity[p >> 3] >> (p & 7)) & 1):
                        rep_v.push_back(0); def_v.push_back(0)   # null vector
                        continue
                    for k in range(dim):
                        if (fp16_data[<size_t>p * dim + <size_t>k] & 0x7C00) == 0x7C00:
                            fp16_bad_row = j
                            break
                        rlev = 0 if k == 0 else 1  # ternary-in-push_back miscompiles
                        rep_v.push_back(rlev)
                        def_v.push_back(2)                       # present element
                    if fp16_bad_row >= 0:
                        break
                    fp16_at = fp16_elems.size()
                    fp16_elems.resize(fp16_at + <size_t>dim * 2)
                    memcpy(fp16_elems.data() + fp16_at,
                           fp16_data + <size_t>p * dim, <size_t>dim * 2)
                row_lvl_off.push_back(<uint32_t>rep_v.size())
                row_elem_off.push_back(<uint32_t>(fp16_elems.size() // 2))
            if fp16_bad_row >= 0:
                raise ValueError(
                    "write_parquet: VECTOR_FP16 column %r row %d holds a NaN or "
                    "infinite element; a parquet FINITE_VECTOR must be finite"
                    % (names[i], fp16_bad_row))

            level_store.push_back(rep_v)
            ci.rep_levels = level_store.back().data()
            level_store.push_back(def_v)
            ci.def_levels = level_store.back().data()
            ci.num_levels = def_v.size()
            row_offset_store.push_back(row_lvl_off)
            ci.row_level_offsets = row_offset_store.back().data()
            row_offset_store.push_back(row_elem_off)
            ci.row_element_offsets = row_offset_store.back().data()
            ci.is_array = True
            ci.vector_dim = <int32_t>dim
            ci.type = PT_FLBA
            ci.elem_type = PT_FLBA
            ci.dec_width = 2
            ci.logical = LK_FLOAT16
            dec_store.push_back(fp16_elems)
            ci.dec_raw = dec_store.back().data()
            ci.num_elements = dec_store.back().size() // 2

        else:
            raise ValueError(
                "write_parquet: unsupported column type %d for column %r "
                "(supports INT8/16/32/64, UINT8/16/32/64, FLOAT32/64, BOOL, VARCHAR/NVARCHAR/"
                "VARBINARY/VARIANT, DATE32, TIME32/64, TIMESTAMP64, INTERVAL, "
                "DECIMAL/DECIMAL128, UUID, ARRAY of those, NULL, VECTOR_FP16)"
                % (<int>t, names[i])
            )

        # PRESERVE path: stamp the per-row dict codes (= the vector's selection)
        # and dictionary entry count. The typed buffer above holds dict_n values.
        if did_preserve:
            tmpc = vector[uint32_t]()
            tmpc.resize(nrows)
            with nogil:
                for j in range(nrows):
                    tmpc[j] = sel[j]
            codes_store.push_back(tmpc)
            ci.codes = codes_store.back().data()
            ci.dict_count = dict_n

        # Bloom filter: equality-friendly types only (skip FLOAT/BOOL/INTERVAL).
        if t in (DRAKEN_INT8, DRAKEN_INT16, DRAKEN_INT32, DRAKEN_INT64,
                 DRAKEN_DATE32, DRAKEN_TIMESTAMP64, DRAKEN_TIME32, DRAKEN_TIME64,
                 DRAKEN_DECIMAL, DRAKEN_DECIMAL128, DRAKEN_UUID, DRAKEN_VARCHAR,
                 DRAKEN_NVARCHAR, DRAKEN_VARBINARY):
            if bloom_all:
                ci.bloom = True
            elif bloom_by_name:
                nm = names[i]
                nm = nm.decode("utf-8") if isinstance(nm, bytes) else nm
                ci.bloom = nm in bloom_names

        # ALP: FLOAT/DOUBLE data pages (scalar or ARRAY leaf).
        if alp_all or (alp_by_name and names[i] in alp_names):
            if (ci.type == PT_FLOAT or ci.type == PT_DOUBLE or
                    (ci.is_array and (ci.elem_type == PT_FLOAT or ci.elem_type == PT_DOUBLE))):
                ci.alp = True
            elif alp_by_name:
                raise ValueError(
                    "write_parquet: alp names column %r, which is not FLOAT32/FLOAT64"
                    % (names[i],))

        if sorted_by_name is not None:
            nm = names[i]
            nm = nm.decode("utf-8") if isinstance(nm, bytes) else nm
            if nm == sorted_by_name:
                ci.sorted_hint = True
                ci.sorted_descending = sorted_descending
                ci.sorted_nulls_first = not sorted_descending

        kinds.append((<int>ci.type, bool(ci.is_utf8), <int>ci.logical))
        owners.append(i)
        cols.push_back(ci)

    for _an in alp_requested:
        if _an not in names and _an.encode("utf-8") not in names:
            raise ValueError("write_parquet: alp names column %r, which is not in the morsel"
                             % (_an,))
    if field_ids is not None:
        _apply_field_ids(cols, names, owners, field_ids)
    if stream_writer is not None:
        (<_StreamingParquetWriter>stream_writer)._shred_known = True

    # Streaming path: hand this batch to the stateful writer as ONE row group
    # (the whole morsel); it places a block once it holds row_groups_per_block
    # of them, draining the bytes to the sink. `cols` and every keep-alive
    # *_store above stay alive through the call (they are locals), which is all
    # add_row_group needs — it fully encodes the batch. Returns here; no
    # full-file WriteParquet, no bounds.
    if stream_writer is not None:
        (<_StreamingParquetWriter>stream_writer)._add_batch(cols, nrows)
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
        out = WriteParquet(cols, <size_t>nrows, codec, profile_id, stats_out,
                           <size_t>max_rows_per_row_group, <size_t>max_page_bytes,
                           page_index, <size_t>row_groups_per_block, statistics,
                           <size_t>narrow_chunk_bytes, <size_t>narrow_run_blocks,
                           <size_t>narrow_held_budget_bytes)
    cdef bytes data = PyBytes_FromStringAndSize(<const char*>out.data(), out.size())
    if not want_bounds:
        return data, None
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
    cdef bint is_utf8
    cdef bytes mn, mx
    for i in range(len(kinds)):
        if kinds[i] is None or not stats[i].has_minmax:
            continue
        ptype, is_utf8, logical = kinds[i]
        if logical != <int>LK_NONE:
            continue
        mn = PyBytes_FromStringAndSize(<const char*>stats[i].min_bytes.data(),
                                       stats[i].min_bytes.size())
        mx = PyBytes_FromStringAndSize(<const char*>stats[i].max_bytes.data(),
                                       stats[i].max_bytes.size())
        if ptype == <int>PT_INT64:
            bounds[owners[i]] = (int.from_bytes(mn, "little", signed=True),
                         int.from_bytes(mx, "little", signed=True))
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
    # Each VARIANT column's shredding, in column order, learnt from the first row
    # group and kept for every later one (the file has one schema).
    cdef vector[ShredType] _shred
    cdef bint _shred_known

    def __cinit__(self, object sink, str compression="zstd", object bloom_filters=True,
                  bint dictionary=True, Py_ssize_t max_page_bytes=0,
                  object sorted_by=None, bint sorted_descending=False,
                  str profile="fast", bint page_index=True,
                  Py_ssize_t row_groups_per_block=DEFAULT_ROW_GROUPS_PER_BLOCK,
                  object alp=False, bint statistics=True,
                  Py_ssize_t narrow_chunk_bytes=0, Py_ssize_t narrow_run_blocks=0,
                  Py_ssize_t narrow_held_budget_bytes=0, dict field_ids=None,
                  dict key_value_metadata=None):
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
        self._closed = False
        self._finished = False
        self._shred_known = False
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
        _encode(morsel, self._compression, False, self._bloom_filters,
                self._dictionary, 0, self._max_page_bytes, stream_writer=self,
                sorted_by=self._sorted_by, sorted_descending=self._sorted_descending,
                profile=self._profile, page_index=self._page_index,
                row_groups_per_block=DEFAULT_ROW_GROUPS_PER_BLOCK, alp=self._alp,
                statistics=True, narrow_chunk_bytes=0, narrow_run_blocks=0,
                narrow_held_budget_bytes=0, field_ids=self._field_ids)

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
                        alp=False, bint statistics=True,
                        Py_ssize_t narrow_chunk_bytes=0, Py_ssize_t narrow_run_blocks=0,
                        Py_ssize_t narrow_held_budget_bytes=0, dict field_ids=None,
                        dict key_value_metadata=None):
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
    draken.) raises ValueError.
    """
    return _StreamingParquetWriter(sink, compression, bloom_filters, dictionary,
                                   max_page_bytes, sorted_by, sorted_descending,
                                   profile, page_index, row_groups_per_block, alp,
                                   statistics, narrow_chunk_bytes, narrow_run_blocks,
                                   narrow_held_budget_bytes, field_ids,
                                   key_value_metadata)


def write_parquet_stream(morsel_iter, sink, str compression="zstd",
                         bloom_filters=True, bint dictionary=True,
                         Py_ssize_t max_page_bytes=0,
                         sorted_by=None, bint sorted_descending=False,
                         str profile="fast", bint page_index=True,
                         Py_ssize_t row_groups_per_block=DEFAULT_ROW_GROUPS_PER_BLOCK,
                         alp=False, bint statistics=True,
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
