"""
Regression test: a column that fails to decode is never reported as absent.

The column decoder used one signal for two outcomes: success == false with an
empty error_message meant "this column is not in the row group", which the
standalone reader tolerates by leaving the column out. A decode failure that
recorded no reason looked the same, so rugo's read_parquet silently dropped a
corrupt column and returned the rest of the row group. Absence is now an
explicit flag; every other failure is an error.

Fixtures are written with PyArrow (allowed in tests/ only). Page bodies are
located with a minimal compact-thrift page-header parser, not a parquet reader.
"""

import io
import sys
import tempfile
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import rugo.parquet as rparquet
import rugo.rugo_native as rp

from opteryx.connectors.parquet_io.pool_reader import fetch_column_chunk_info

N_ROWS = 1000
DELTA_BYTE_ARRAY = 7


class _Thrift:
    """Just enough Thrift compact protocol to read a PageHeader."""

    def __init__(self, buf, pos):
        self.buf, self.pos = buf, pos

    def _byte(self):
        value = self.buf[self.pos]
        self.pos += 1
        return value

    def _varint(self):
        result = shift = 0
        while True:
            byte = self._byte()
            result |= (byte & 0x7F) << shift
            shift += 7
            if not byte & 0x80:
                return result

    def _zigzag(self):
        value = self._varint()
        return (value >> 1) ^ -(value & 1)

    def _value(self, ftype):
        if ftype in (1, 2):
            return ftype == 1
        if ftype == 3:
            return self._byte()
        if ftype in (4, 5, 6):
            return self._zigzag()
        if ftype == 7:
            self.pos += 8
            return None
        if ftype == 8:
            n = self._varint()
            value = self.buf[self.pos : self.pos + n]
            self.pos += n
            return value
        if ftype in (9, 10):
            header = self._byte()
            n, etype = header >> 4, header & 15
            if n == 15:
                n = self._varint()
            return [self._value(etype) for _ in range(n)]
        if ftype == 12:
            return self.struct()
        raise ValueError(f"unsupported thrift type {ftype}")

    def struct(self):
        fields, fid = {}, 0
        while True:
            header = self._byte()
            if header == 0:
                return fields
            ftype, delta = header & 15, header >> 4
            fid = fid + delta if delta else self._zigzag()
            fields[fid] = self._value(ftype)


def _file_with_corrupt_string_page():
    """(good bytes, corrupt bytes): column 's' has its DELTA_BYTE_ARRAY page body wiped."""
    table = pa.table(
        {
            "k": pa.array(range(N_ROWS), type=pa.int64()),
            "s": pa.array([f"name-{i:05d}" for i in range(N_ROWS)]),
        },
        schema=pa.schema(
            [pa.field("k", pa.int64(), nullable=False), pa.field("s", pa.string(), nullable=False)]
        ),
    )
    sink = io.BytesIO()
    pq.write_table(
        table,
        sink,
        use_dictionary=False,
        compression="none",
        column_encoding={"s": "DELTA_BYTE_ARRAY"},
        data_page_version="1.0",  # the walk below reads V1 page headers
    )
    good = sink.getvalue()
    raw = bytearray(good)
    pos = 4  # past the leading "PAR1"
    while True:
        reader = _Thrift(raw, pos)
        header = reader.struct()
        body, body_len = reader.pos, header[3]
        data_page_header = header.get(5)
        if data_page_header is not None and data_page_header[2] == DELTA_BYTE_ARRAY:
            break
        pos = body + body_len
    raw[body + 40 : body + body_len] = b"\x00" * (body_len - 40)
    return good, bytes(raw)


def test_corrupt_column_raises_instead_of_being_dropped():
    good, corrupt = _file_with_corrupt_string_page()
    assert [list(m.column_names) for m in rparquet.read_parquet(good)] == [[b"k", b"s"]]
    with pytest.raises(RuntimeError, match="column 's'"):
        for _ in rparquet.read_parquet(corrupt):
            pass


def test_absent_column_is_still_left_out():
    sink = io.BytesIO()
    pq.write_table(pa.table({"k": pa.array(range(10), type=pa.int64())}), sink)
    morsels = list(rparquet.read_parquet(sink.getvalue(), columns=["k", "nope"]))
    assert [list(m.column_names) for m in morsels] == [[b"k"]]
    assert [m.num_rows for m in morsels] == [10]


def test_decode_column_from_chunk_failure_raises():
    """A single-chunk decode has no 'absent' outcome: a failure raises, never None."""
    _, corrupt = _file_with_corrupt_string_page()
    with tempfile.NamedTemporaryFile(suffix=".parquet") as f:
        f.write(corrupt)
        f.flush()
        rg_stats = next(
            c for c in rp.read_rowgroup_stats(corrupt)[0]["columns"] if c["name"] == "s"
        )
        col_stats = {**rg_stats, **fetch_column_chunk_info(f.name, 0, ["s"])["s"]}
    base = col_stats["data_page_offset"]
    chunk = corrupt[base : base + col_stats["total_compressed_size"]]
    with pytest.raises(RuntimeError, match="column 's'"):
        rp.decode_column_from_chunk(chunk, col_stats)


def _sweep_files():
    """Small uncompressed files that between them reach every decode path's checks."""
    n = 40
    data = {
        "i32": pa.array([i % 5 for i in range(n)], type=pa.int32()),
        "i64": pa.array([i * 1_000_003 for i in range(n)], type=pa.int64()),
        "f32": pa.array([i % 7 / 2 for i in range(n)], type=pa.float32()),
        "f64": pa.array([i % 3 / 4 for i in range(n)], type=pa.float64()),
        "str": pa.array([f"value-{i % 6}" for i in range(n)]),
        "bool": pa.array([i % 3 == 0 for i in range(n)]),
        "dec": pa.array([Decimal(i % 4) for i in range(n)], type=pa.decimal128(30, 0)),
        "list": pa.array([[i, None][: i % 3] for i in range(n)], type=pa.list_(pa.int64())),
    }
    for name, values in data.items():
        nulls = pa.array([None if i % 4 == 1 else v for i, v in enumerate(values.to_pylist())],
                         type=values.type)
        for column, nullable in ((values, False), (nulls, True)):
            for version in ("1.0", "2.0"):
                for encoding in ("dict", "PLAIN", "spill"):
                    if encoding != "dict" and name in ("list", "dec"):
                        continue
                    if encoding == "spill" and name == "bool":
                        encoding = "RLE"
                    kw = {"use_dictionary": True}
                    if encoding == "spill":  # dictionary pages, then PLAIN ones
                        kw |= {"dictionary_pagesize_limit": 16, "write_batch_size": 8,
                               "data_page_size": 16}
                    elif encoding != "dict":
                        kw = {"use_dictionary": False, "column_encoding": {name: encoding}}
                    sink = io.BytesIO()
                    schema = pa.schema([pa.field(name, column.type, nullable=nullable)])
                    pq.write_table(pa.table({name: column}, schema=schema), sink,
                                   compression="none", data_page_version=version, **kw)
                    yield f"{name}-{encoding}-v{version}-{nullable}", sink.getvalue()


def _corrupt(values, pattern, at, value, **kw):
    """A one-column file with the byte `at` past the only match of `pattern` replaced."""
    sink = io.BytesIO()
    # V1 pages: the patterns are V1 page-header bytes, and pyarrow 27 writes V2 by default.
    pq.write_table(pa.table({"x": values}), sink, compression="none", data_page_version="1.0", **kw)
    raw = bytearray(sink.getvalue())
    assert raw.count(pattern) == 1
    raw[raw.index(pattern) + at] = value
    return bytes(raw)


@pytest.mark.parametrize(
    "corrupt, reason",
    [
        # Each of these used to read out of bounds, or return wrong values with no error.
        (
            # DictionaryPageHeader num_values 5 -> -3: a negative copy length.
            _corrupt(pa.array([1, 2, 3, 4, 5]), b"\x4c\x15\x0a\x15", 2, 0x05),
            "negative value count",
        ),
        (
            # PLAIN page after dictionary pages: a negative string length passed the bound.
            _corrupt(
                pa.array([f"value-{i % 6}" for i in range(39)] + ["last-one"]),
                b"last-one", -1, 0xFF, dictionary_pagesize_limit=16, write_batch_size=8,
                data_page_size=16, write_statistics=False,
            ),
            "PLAIN string runs past the end of its page",
        ),
        (
            # Dictionary codes relabelled PLAIN: too few bytes for 13-byte decimals -> all 0.
            _corrupt(
                pa.array([Decimal(i % 4) for i in range(40)], type=pa.decimal128(30, 0)),
                b"\x15\x10\x15\x06\x15\x06", 1, 0x00,
            ),
            "too few for 40 values of 13 bytes",
        ),
        (
            # Booleans: num_values 40 -> 60 at the same page size, in the page and the footer.
            _corrupt(
                pa.array([True] * 40), b"\x2c\x15\x50\x15\x00", 2, 0x78,
                use_dictionary=False, column_encoding={"x": "PLAIN"}, write_statistics=False,
            ).replace(b"\x15\x00\x16\x50\x16", b"\x15\x00\x16\x78\x16"),
            "PLAIN boolean page is too short|definition levels",
        ),
    ],
    ids=["negative_count", "negative_string_length", "short_decimal_page", "short_boolean_page"],
)
def test_corrupt_page_is_refused(corrupt, reason):
    with pytest.raises(RuntimeError, match=reason):
        for _ in rparquet.read_parquet(corrupt):
            pass


@pytest.mark.parametrize("num_values", [None, -40, 2**32 + 40], ids=["absent", "negative", "over_int32"])
def test_column_without_a_usable_value_count_is_refused(num_values):
    """The count proves the page walk complete: without it a short column read as whole."""
    sink = io.BytesIO()
    pq.write_table(pa.table({"x": pa.array(range(40), type=pa.int64())}), sink,
                   compression="none", use_dictionary=False, write_statistics=False)
    data = sink.getvalue()
    with tempfile.NamedTemporaryFile(suffix=".parquet") as f:
        f.write(data)
        f.flush()
        stats = {**rp.read_rowgroup_stats(data)[0]["columns"][0],
                 **fetch_column_chunk_info(f.name, 0, ["x"])["x"]}
    base = stats["data_page_offset"]
    chunk = data[base : base + stats["total_compressed_size"]]
    assert rp.decode_column_from_chunk(chunk, stats) is not None
    with pytest.raises(RuntimeError, match="no usable value count"):
        rp.decode_column_from_chunk(chunk, {**stats, "num_values": num_values})


def test_footer_with_a_negative_value_count_is_refused():
    corrupt = _corrupt(pa.array([True] * 40), b"\x15\x00\x16\x50\x16", 3, 0x4F,
                       use_dictionary=False, write_statistics=False)
    with pytest.raises(RuntimeError, match="no usable value count"):
        for _ in rparquet.read_parquet(corrupt):
            pass


def test_every_decode_failure_states_a_reason():
    failures = 0
    for label, good in _sweep_files():
        assert sum(m.num_rows for m in rparquet.read_parquet(good)) == 40, label
        footer = len(good) - 8 - int.from_bytes(good[-8:-4], "little")
        for at in range(4, footer):
            for value in (0x00, 0xFF, good[at] ^ 0x01, good[at] ^ 0x10):
                if value == good[at]:
                    continue
                bad = good[:at] + bytes([value]) + good[at + 1 :]
                try:
                    for _ in rparquet.read_parquet(bad):
                        pass
                except Exception as err:
                    failures += 1
                    assert "no reason recorded" not in str(err), (label, at, value)
    assert failures > 1000


if __name__ == "__main__":
    test_corrupt_column_raises_instead_of_being_dropped()
    test_absent_column_is_still_left_out()
    test_decode_column_from_chunk_failure_raises()
    test_every_decode_failure_states_a_reason()
    print("✅ okay")
