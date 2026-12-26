"""
rugo.puffin — reader for Puffin files, Iceberg's container for statistics and deletion
vectors (docs/ICEBERG_V3_DELETION_VECTORS_DESIGN.md).

    from rugo import puffin

    meta = puffin.read_footer(tail, file_size)          # tail: the file's last bytes
    for blob in meta.blobs:
        data = puffin.read_blob(file[blob.offset:blob.offset + blob.length], blob)

    positions = puffin.read_deletion_vector(data, cardinality)   # memoryview of uint32

Bytes in, no IO: the caller fetches the ranges. A malformed file raises RuntimeError
naming what is wrong.
"""

from rugo.rugo_native import decompress_puffin_blob as _decompress_blob
from rugo.rugo_native import read_puffin_deletion_vector as _read_deletion_vector
from rugo.rugo_native import read_puffin_footer as _read_footer

__all__ = [
    "BlobMetadata",
    "FileMetadata",
    "TailTooShort",
    "read_blob",
    "read_deletion_vector",
    "read_footer",
]


class TailTooShort(ValueError):
    """`tail` does not hold the whole footer; `needed` is how many trailing bytes to fetch."""

    def __init__(self, needed: int):
        super().__init__(f"the Puffin footer needs the file's last {needed} bytes")
        self.needed = needed


class BlobMetadata:
    __slots__ = (
        "type",
        "fields",
        "snapshot_id",
        "sequence_number",
        "offset",
        "length",
        "compression_codec",
        "properties",
    )

    def __init__(
        self,
        type: str,
        fields: list,
        snapshot_id: int,
        sequence_number: int,
        offset: int,
        length: int,
        compression_codec: str | None,
        properties: dict,
    ):
        self.type = type
        self.fields = fields  # the field ids the blob was computed from
        self.snapshot_id = snapshot_id
        self.sequence_number = sequence_number
        self.offset = offset
        self.length = length  # as stored, so after compression
        self.compression_codec = compression_codec  # None / lz4 / zstd
        self.properties = properties

    def __repr__(self) -> str:
        return f"BlobMetadata(type={self.type!r}, offset={self.offset}, length={self.length})"


class FileMetadata:
    __slots__ = ("blobs", "properties")

    def __init__(self, blobs: list, properties: dict):
        self.blobs = blobs
        self.properties = properties


def read_footer(tail, file_size: int) -> FileMetadata:
    """Parse the footer from `tail`, any suffix of the file that contains all of it.

    Raises TailTooShort, with the size to fetch, when it does not. A tail under 12 bytes
    cannot say how long the footer is, so it asks for 12.
    """
    needed, blobs, properties = _read_footer(tail, file_size)
    if needed:
        raise TailTooShort(needed)
    return FileMetadata([BlobMetadata(*blob) for blob in blobs], properties)


def read_blob(data, blob: BlobMetadata):
    """`data`, exactly the blob's stored bytes, decompressed as the footer says."""
    if len(data) != blob.length:
        raise ValueError(f"{blob!r} was given {len(data)} bytes")
    if blob.compression_codec is None:
        return data
    return _decompress_blob(data, blob.compression_codec)


def read_deletion_vector(blob, cardinality: int) -> memoryview:
    """The deleted row positions in an uncompressed `deletion-vector-v1` blob, ascending.

    `cardinality` is how many the caller was told to expect (the manifest entry's
    record_count); a blob that holds any other number raises.
    """
    return memoryview(_read_deletion_vector(blob, cardinality)).cast("I")
