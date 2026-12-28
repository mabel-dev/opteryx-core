# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
rugo.puffin's file reader: footer, blob directory and compressed blobs
(docs/ICEBERG_V3_DELETION_VECTORS_DESIGN.md §4.1). Compressed inputs come from the lz4
and zstandard packages, PyIceberg reads the same files (all test-only).
"""

import json
import os
import struct
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

from rugo import puffin  # noqa: E402

MAGIC = b"PFA1"


def entry(offset, length, type="some-stats-v1", **extra):
    return {
        "type": type,
        "fields": [1, 2],
        "snapshot-id": 7,
        "sequence-number": 3,
        "offset": offset,
        "length": length,
        **extra,
    }


def puffin_file(footer, blobs=b"", flags=0, pack=lambda payload: payload):
    payload = pack(footer if type(footer) is bytes else json.dumps(footer).encode())
    return MAGIC + blobs + MAGIC + payload + struct.pack("<iI", len(payload), flags) + MAGIC


def read(data):
    return puffin.read_footer(data, len(data))


def lz4_frame(data, **options):
    lz4 = pytest.importorskip("lz4.frame")
    return lz4.compress(data, **{"store_size": True, "content_checksum": True, **options})


def zstd_frame(data, **options):
    zstandard = pytest.importorskip("zstandard")
    return zstandard.ZstdCompressor(**options).compress(data)


def test_empty_file():
    meta = read(puffin_file({"blobs": []}))
    assert (meta.blobs, meta.properties) == ([], {})


def test_every_field():
    footer = {
        "blobs": [
            entry(4, 3, properties={"ndv": "12"}),
            entry(7, 2, **{"compression-codec": "zstd", "a-later-addition": [1]}),
            entry(9, 0, **{"compression-codec": None}),
        ],
        "properties": {"created-by": "tést"},
        "another": 1,
    }
    data = puffin_file(footer, b"abcde")
    meta = read(data)
    assert meta.properties == {"created-by": "tést"}
    a, b, c = meta.blobs
    assert (a.type, a.fields, a.snapshot_id, a.sequence_number) == ("some-stats-v1", [1, 2], 7, 3)
    assert (a.offset, a.length, a.compression_codec, a.properties) == (4, 3, None, {"ndv": "12"})
    assert (b.compression_codec, b.properties, c.compression_codec) == ("zstd", {}, None)
    assert puffin.read_blob(data[4:7], a) == b"abc"  # an unknown type is the caller's business


def test_compressed_footer():
    data = puffin_file({"blobs": [entry(4, 1)]}, b"x", flags=1, pack=lz4_frame)
    assert read(data).blobs[0].length == 1


def test_large_compressed_footer():
    footer = {"blobs": [entry(4, 1, properties={"k": "v" * 50}) for _ in range(20_000)]}
    data = puffin_file(footer, b"x", flags=1, pack=lz4_frame)
    assert len(read(data).blobs) == 20_000


def test_short_tail_says_what_to_fetch():
    data = puffin_file({"blobs": [entry(4, 5)]}, b"abcde")
    footer = len(data) - 4 - 5
    for have, need in [(0, 12), (11, 12), (12, footer), (footer - 1, footer)]:
        with pytest.raises(puffin.TailTooShort) as e:
            puffin.read_footer(data[len(data) - have :], len(data))
        assert e.value.needed == need
    assert len(puffin.read_footer(data[-footer:], len(data)).blobs) == 1


@pytest.mark.parametrize(
    "codec, pack, size",
    [("lz4", lz4_frame, n) for n in (1, 1000, 5_000_000)]
    # no empty lz4 case: liblz4 cannot declare a content size of 0, which Puffin requires
    + [("zstd", zstd_frame, n) for n in (0, 1, 1000, 5_000_000)],
)
def test_compressed_blobs(codec, pack, size):
    plain = (b"0123456789abcdef" * (size // 16 + 1))[:size]
    stored = pack(plain)
    data = puffin_file({"blobs": [entry(4, len(stored), **{"compression-codec": codec})]}, stored)
    blob = read(data).blobs[0]
    assert puffin.read_blob(data[4 : 4 + blob.length], blob) == plain


def test_linked_lz4_blocks():
    plain = os.urandom(200_000) * 3
    stored = lz4_frame(plain, block_linked=True)
    blob = puffin.BlobMetadata("t", [], 1, 1, 4, len(stored), "lz4", {})
    assert puffin.read_blob(stored, blob) == plain


def test_malformed_blobs():
    def unpack(codec, data):
        return puffin.read_blob(data, puffin.BlobMetadata("t", [], 1, 1, 4, len(data), codec, {}))

    plain = b"hello" * 1000
    lz4, zstd = lz4_frame(plain), zstd_frame(plain)
    longer, shorter = bytearray(lz4), bytearray(lz4)
    longer[6:14], shorter[6:14] = struct.pack("<Q", 5001), struct.pack("<Q", 4999)
    xxhash = pytest.importorskip("xxhash")
    for frame in (longer, shorter):
        frame[14] = (xxhash.xxh32(bytes(frame[4:14])).intdigest() >> 8) & 0xFF
    for codec, data, reason in [
        ("lz4", lz4_frame(plain, store_size=False), "does not declare its content size"),
        ("lz4", bytes(longer), "declares 5001 bytes but holds 5000"),
        ("lz4", bytes(shorter), "declares 4999 bytes but holds more"),
        ("lz4", lz4[:-9], "truncated"),
        ("lz4", zstd, "not an lz4 frame"),
        ("lz4", b"", "not an lz4 frame"),
        ("zstd", zstd_frame(plain, write_content_size=False), "does not declare its content size"),
        ("zstd", zstd[:-1], "zstd: the data is cut short"),
        ("zstd", b"XYZW" + zstd[4:], "zstd: the data is corrupt"),
        ("zstd", zstd + b"x", "not a single frame"),
        ("zstd", zstd + zstd, "not a single frame"),
        ("zstd", b"", "zstd: the data is cut short"),
        ("gzip", b"abc", "codec 'gzip' is not supported"),
    ]:
        with pytest.raises(RuntimeError, match=reason):
            unpack(codec, data)
    with pytest.raises(ValueError, match="was given 2 bytes"):
        puffin.read_blob(b"ab", puffin.BlobMetadata("t", [], 1, 1, 4, 3, None, {}))


def without(key):
    e = entry(4, 1)
    del e[key]
    return e


@pytest.mark.parametrize(
    "footer, reason",
    [
        (b"{", "not valid JSON"),
        (b"", "not valid JSON"),
        (b"[]", "not a JSON object"),
        ({}, "'blobs' is missing"),
        ({"blobs": {}}, "'blobs' is not a list"),
        ({"blobs": [1]}, "a blob is not an object"),
        *[
            ({"blobs": [without(k)]}, f"'{k}' is missing")
            for k in ("type", "fields", "snapshot-id", "sequence-number", "offset", "length")
        ],
        ({"blobs": [entry(4, 1, type=5)]}, "'type' is not a string"),
        ({"blobs": [{**entry(4, 1), "fields": 1}]}, "'fields' is not a list"),
        ({"blobs": [{**entry(4, 1), "fields": [2**31]}]}, "not a 32-bit integer"),
        ({"blobs": [{**entry(4, 1), "snapshot-id": 1.5}]}, "'snapshot-id' is not a 64-bit"),
        ({"blobs": [{**entry(4, 1), "snapshot-id": 2**63}]}, "'snapshot-id' is not a 64-bit"),
        ({"blobs": [entry(3, 1)]}, "outside the file's blob area"),
        ({"blobs": [entry(4, 2)]}, "outside the file's blob area"),
        ({"blobs": [entry(4, -1)]}, "outside the file's blob area"),
        ({"blobs": [entry(2**63 - 1, 2**63 - 1)]}, "outside the file's blob area"),
        (
            {"blobs": [entry(4, 1, **{"compression-codec": "gzip"})]},
            "codec 'gzip' is not supported",
        ),
        (
            {"blobs": [entry(4, 1, **{"compression-codec": 4})]},
            "'compression-codec' is not a string",
        ),
        (
            {"blobs": [entry(4, 1, type="deletion-vector-v1", **{"compression-codec": "zstd"})]},
            "must not be compressed",
        ),
        ({"blobs": [entry(4, 1, properties=[])]}, "'properties' is not an object"),
        ({"blobs": [], "properties": {"a": 1}}, "property 'a' is not a string"),
    ],
)
def test_malformed_footers(footer, reason):
    with pytest.raises(RuntimeError, match=reason):
        read(puffin_file(footer, b"x"))


def test_malformed_files():
    good = puffin_file({"blobs": []})
    n = len(good)

    def trailer(size=None, flags=0):
        return good[:-12] + struct.pack("<iI", 13 if size is None else size, flags) + MAGIC

    for data, file_size, reason in [
        (good[:19], 19, "too short"),
        (good, n - 1, "longer than the file"),
        (good[:-1] + b"2", n, "end of the file"),
        (good[:4] + b"XXXX" + good[8:], n, "start of the footer"),
        (b"XXXX" + good[4:], n, "start of the file"),
        (trailer(size=-1), n, "negative size"),
        (trailer(size=n), n, "larger than the file"),
        (trailer(size=2**31 - 1), n, "larger than the file"),
        (trailer(flags=2), n, "unknown footer flags"),
        (trailer(flags=1 << 31), n, "unknown footer flags"),
        (trailer(flags=1), n, "not an lz4 frame"),
    ]:
        with pytest.raises(RuntimeError, match=reason):
            puffin.read_footer(data, file_size)


def test_pyiceberg_reads_the_same_deletion_vector():
    """One file, two readers: PyIceberg's and ours, footer and vector both."""
    theirs = pytest.importorskip("pyiceberg.table.puffin")
    pyroaring = pytest.importorskip("pyroaring")
    import zlib

    positions = sorted({*range(100, 9000), 70_001, 200_000})
    bitmap = pyroaring.BitMap(positions)
    bitmap.run_optimize()
    body = bytes([0xD1, 0xD3, 0x39, 0x64]) + struct.pack("<QI", 1, 0) + bitmap.serialize()
    stored = struct.pack(">I", len(body)) + body + struct.pack(">I", zlib.crc32(body))
    path = "s3://bucket/data.parquet"
    props = {"referenced-data-file": path, "cardinality": str(len(positions))}
    data = puffin_file(
        {"blobs": [entry(4, len(stored), type="deletion-vector-v1", properties=props)]}, stored
    )

    blob = read(data).blobs[0]
    ours = puffin.read_deletion_vector(
        puffin.read_blob(data[4 : 4 + blob.length], blob), int(blob.properties["cardinality"])
    )
    assert list(ours) == positions
    assert theirs.PuffinFile(data).to_vector()[path].to_pylist() == positions


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-q"])
