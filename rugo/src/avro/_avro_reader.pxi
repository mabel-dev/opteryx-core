from libc.stdint cimport int64_t, uint8_t, uint32_t
from draken.core.buffers cimport DrakenType
from libcpp cimport bool as cbool
from libcpp.string cimport string
from libcpp.utility cimport pair
from libcpp.vector cimport vector


cdef extern from "avro/avro_reader.hpp" namespace "rugo::avro":
    cppclass AvroColumn:
        pass

    cppclass AvroBatch:
        uint32_t rows
        vector[AvroColumn] columns

    cppclass AvroRead:
        string schema_json
        vector[pair[string, string]] metadata
        vector[string] column_names
        vector[AvroBatch] batches

    # except + : every malformed file, refused schema construct, or missing column
    # throws std::runtime_error -> RuntimeError.
    void read_avro_buffer(const uint8_t* data, size_t size, const vector[string]& columns,
                          cbool all_columns, const string& reader_schema_json,
                          size_t max_threads, AvroRead& out) except + nogil
    void read_avro_header(const uint8_t* data, size_t size, AvroRead& out) except + nogil

    cdef struct AvroColumnType:
        DrakenType type
        uint8_t logical_kind
        uint8_t precision
        uint8_t scale
        DrakenType child_type
        uint8_t array_depth

    cdef struct AvroBatchRange:
        uint32_t rows

    cppclass AvroFile:
        AvroFile(const uint8_t* data, size_t size, const vector[string]& columns,
                 cbool all_columns, const string& reader_schema_json) except +
        vector[string] column_names()
        vector[AvroColumnType] column_types()
        vector[AvroBatchRange] batches() except +

    cppclass AvroWorker "rugo::avro::AvroFile::Worker":
        AvroWorker(const AvroFile& file) except +
        AvroBatch decode(const AvroBatchRange& range) except + nogil

    int64_t avro_value_bytes "rugo::avro::value_bytes"(const AvroColumn& c)


# The Python edge: kept out of avro_reader.cpp so the reader compiles without Python.h.
# NEW reference or NULL+exception; the caller takes it with _rugo_steal (rugo_native.pyx).
cdef extern from "avro/_avro_column_wrap.hpp" namespace "rugo::avro":
    PyObject* wrap_avro_column(AvroColumn& col) except NULL


cdef dict _avro_metadata(AvroRead& res):
    cdef dict meta = {}
    cdef size_t i
    for i in range(res.metadata.size()):
        meta[res.metadata[i].first.decode("utf-8")] = <bytes>res.metadata[i].second
    return meta


def read_avro(data, columns=None, reader_schema=None, size_t max_threads=0):
    """
    Read an Avro object container file into Draken vectors.

    Design: docs/AVRO_READER_DESIGN.md (scope A).

    Parameters:
      data: bytes-like — the whole file.
      columns: list of column names; a dotted name selects a field inside a record
        (`data_file.file_path`). None = every top-level field.
      reader_schema: an Avro schema (JSON text) to read the file as: fields match by
        field-id when both sides carry one, else by name; a field the file lacks is
        its default (or NULL). None = the file's own schema.
      max_threads: the file's batches are decoded on up to this many threads (0 =
        every core); the result keeps the file's order.

    Returns:
      dict with keys:
        'column_names': list[str]
        'batches': list of batches, each a list of Draken Vectors (one per column);
          whole blocks are packed into a batch up to 65536 rows
        'batch_rows': list[int] — each batch's row count (the only carrier of it
          when no column is read, e.g. a record with no fields)
        'num_rows': int
        'schema': the file's writer schema (JSON text)
        'metadata': dict[str, bytes] — the file header's metadata map
    """
    cdef const uint8_t[::1] buf = data
    cdef vector[string] cols
    cdef string rschema
    cdef cbool all_columns = columns is None
    cdef AvroRead res
    cdef size_t bi, ci
    cdef size_t n = buf.shape[0]
    cdef const uint8_t* ptr = &buf[0] if n > 0 else NULL
    if columns is not None:
        for c in columns:
            cols.push_back(c.encode("utf-8"))
    if reader_schema is not None:
        rschema = reader_schema.encode("utf-8")
    with nogil:
        read_avro_buffer(ptr, n, cols, all_columns, rschema, max_threads, res)

    batches = []
    batch_rows = []
    num_rows = 0
    for bi in range(res.batches.size()):
        vectors = []
        for ci in range(res.batches[bi].columns.size()):
            vectors.append(_rugo_steal(wrap_avro_column(res.batches[bi].columns[ci])))
        batches.append(vectors)
        batch_rows.append(res.batches[bi].rows)
        num_rows += res.batches[bi].rows
    return {
        "column_names": [name.decode("utf-8") for name in res.column_names],
        "batches": batches,
        "batch_rows": batch_rows,
        "num_rows": num_rows,
        "schema": res.schema_json.decode("utf-8"),
        "metadata": _avro_metadata(res),
    }


def read_avro_metadata(data):
    """
    The header of an Avro object container file, without reading any block.

    Returns dict with 'schema' (the writer schema, JSON text) and 'metadata'
    (dict[str, bytes]).
    """
    cdef const uint8_t[::1] buf = data
    cdef AvroRead res
    cdef size_t n = buf.shape[0]
    cdef const uint8_t* ptr = &buf[0] if n > 0 else NULL
    with nogil:
        read_avro_header(ptr, n, res)
    return {"schema": res.schema_json.decode("utf-8"), "metadata": _avro_metadata(res)}


def read_avro_column_types(data, reader_schema=None):
    """
    What every top-level column decodes to, from the header alone (no block is read).

    Returns a list of dicts, one per column in schema order: 'name', 'type' (a
    DrakenType), 'logical_kind' (0 NONE, 1 TIMESTAMP, 2 TIME, 3 DECIMAL — TIMESTAMP
    and TIME are microseconds, UTC), 'precision', 'scale', and 'child_type' (an
    ARRAY's innermost element DrakenType, else None) and 'array_depth' (its levels of
    nesting, 1 for a plain array, else None). Types are DrakenType ordinals.
    """
    cdef const uint8_t[::1] buf = data
    cdef size_t n = buf.shape[0]
    cdef const uint8_t* ptr = &buf[0] if n > 0 else NULL
    cdef vector[string] no_columns
    cdef string rschema
    if reader_schema is not None:
        rschema = reader_schema.encode("utf-8")
    cdef AvroFile* avro_file = new AvroFile(ptr, n, no_columns, True, rschema)
    cdef vector[AvroColumnType] types = avro_file.column_types()
    names = [name.decode("utf-8") for name in avro_file.column_names()]
    del avro_file
    out = []
    cdef size_t i
    for i in range(types.size()):
        out.append({
            "name": names[i],
            "type": <int>types[i].type,
            "logical_kind": types[i].logical_kind,
            "precision": types[i].precision,
            "scale": types[i].scale,
            "child_type": <int>types[i].child_type if <int>types[i].type == 80 else None,
            "array_depth": types[i].array_depth if <int>types[i].type == 80 else None,
        })
    return out


def read_avro_sample(data, list columns):
    """(rows, {column: bytes}): the file's row count, from its block headers, and the value bytes
    each of the variable-width `columns` holds, from the first batch scaled up to every row (exact
    for a file of one batch)."""
    cdef const uint8_t[::1] buf = data
    cdef size_t n = buf.shape[0]
    cdef const uint8_t* ptr = &buf[0] if n > 0 else NULL
    cdef vector[string] cols
    cdef string no_schema
    cdef vector[AvroBatchRange] batches
    cdef AvroWorker* worker = NULL
    cdef AvroBatch batch
    cdef size_t i
    cdef int64_t size
    for name in columns:
        cols.push_back(name.encode("utf-8"))
    cdef AvroFile* avro_file = new AvroFile(ptr, n, cols, False, no_schema)
    rows = 0
    sizes = {}
    try:
        batches = avro_file.batches()
        for i in range(batches.size()):
            rows += batches[i].rows
        if rows == 0 or not columns:
            return rows, sizes
        worker = new AvroWorker(avro_file[0])
        with nogil:
            batch = worker.decode(batches[0])
        for i in range(batch.columns.size()):
            size = avro_value_bytes(batch.columns[i])
            if size >= 0:
                sizes[columns[i]] = size * rows // batch.rows
    finally:
        del worker
        del avro_file
    return rows, sizes
