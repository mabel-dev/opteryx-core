# Python surface of rugo/src/puffin (docs/ICEBERG_V3_DELETION_VECTORS_DESIGN.md §4).
# string, vector, pair, ByteBuffer and PyBytes_FromStringAndSize come from the .pxi
# files included before this one.

from libc.stdint cimport int32_t, int64_t


cdef extern from "puffin/puffin_reader.hpp" namespace "rugo::puffin":
    cppclass PuffinBlob "rugo::puffin::BlobMetadata":
        string type
        vector[int32_t] fields
        int64_t snapshot_id
        int64_t sequence_number
        int64_t offset
        int64_t length
        string compression_codec
        vector[pair[string, string]] properties

    cppclass PuffinFile "rugo::puffin::FileMetadata":
        vector[PuffinBlob] blobs
        vector[pair[string, string]] properties

    size_t puffin_read_footer "rugo::puffin::read_footer"(
        const uint8_t* tail, size_t size, int64_t file_size, PuffinFile& out) except + nogil
    void puffin_decompress_blob "rugo::puffin::decompress_blob"(
        const uint8_t* data, size_t size, const string& codec, ByteBuffer& out) except + nogil

cdef extern from "puffin/deletion_vector.hpp" namespace "rugo::puffin":
    void puffin_read_deletion_vector "rugo::puffin::read_deletion_vector"(
        const uint8_t* blob, size_t size, int64_t expected_cardinality,
        vector[uint32_t]& out) except + nogil


cdef dict _puffin_properties(vector[pair[string, string]]& props):
    cdef dict out = {}
    cdef size_t i
    for i in range(props.size()):
        out[props[i].first.decode("utf-8")] = props[i].second.decode("utf-8")
    return out


def read_puffin_footer(tail, int64_t file_size):
    """
    The footer of a Puffin file from `tail`, its last bytes.

    Returns (needed, blobs, properties). needed is 0 when the footer was read; otherwise
    it is how many trailing bytes to fetch, and the other two are None.
    """
    cdef const uint8_t[::1] buf = memoryview(tail).cast("B")
    cdef size_t n = buf.shape[0]
    cdef const uint8_t* ptr = &buf[0] if n > 0 else NULL
    cdef PuffinFile res
    cdef size_t needed
    with nogil:
        needed = puffin_read_footer(ptr, n, file_size, res)
    if needed:
        return needed, None, None
    cdef list blobs = []
    cdef size_t i, j
    for i in range(res.blobs.size()):
        blobs.append((
            res.blobs[i].type.decode("utf-8"),
            [res.blobs[i].fields[j] for j in range(res.blobs[i].fields.size())],
            res.blobs[i].snapshot_id,
            res.blobs[i].sequence_number,
            res.blobs[i].offset,
            res.blobs[i].length,
            res.blobs[i].compression_codec.decode("utf-8") or None,
            _puffin_properties(res.blobs[i].properties),
        ))
    return 0, blobs, _puffin_properties(res.properties)


def decompress_puffin_blob(data, str codec):
    """One blob's bytes, decompressed with the codec the footer names ('lz4' or 'zstd')."""
    cdef const uint8_t[::1] buf = memoryview(data).cast("B")
    cdef size_t n = buf.shape[0]
    cdef const uint8_t* ptr = &buf[0] if n > 0 else NULL
    cdef string c_codec = codec.encode("utf-8")
    cdef ByteBuffer out
    with nogil:
        puffin_decompress_blob(ptr, n, c_codec, out)
    return PyBytes_FromStringAndSize(<char*>out.data.get(), <Py_ssize_t>out.len)


def read_puffin_deletion_vector(blob, int64_t cardinality):
    """The positions in a deletion-vector-v1 blob: ascending native uint32, as bytes."""
    cdef const uint8_t[::1] buf = memoryview(blob).cast("B")
    cdef size_t n = buf.shape[0]
    cdef const uint8_t* ptr = &buf[0] if n > 0 else NULL
    cdef vector[uint32_t] out
    with nogil:
        puffin_read_deletion_vector(ptr, n, cardinality, out)
    return PyBytes_FromStringAndSize(<char*>out.data(), <Py_ssize_t>(out.size() * 4))
