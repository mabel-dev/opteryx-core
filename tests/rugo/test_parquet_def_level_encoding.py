"""
The writer's definition levels (encode_def_levels, _parquet_writer.hpp): short
runs are bit-packed, long runs are RLE, and a page of one repeated level is a
single RLE run. Every null pattern must read back unchanged in rugo and PyArrow.
"""

import io
import os
import random
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import pyarrow.parquet as pq
import pytest

import rugo.parquet as rp
from draken.draken_native import DrakenType
from draken.interop.vector_sequence import vector_from_sequence
from draken.morsels.morsel import Morsel
from tests.rugo.test_parquet_def_level_fast_path import _THRIFT, TCompactProtocol

_rnd = random.Random(11)
PATTERNS = {
    "all_valid": lambda i: False,
    "all_null": lambda i: True,
    "alternating": lambda i: i % 2 == 0,
    "sparse": lambda i: i % 97 == 5,
    "random": lambda i: _rnd.random() < 0.5,
    "clustered": lambda i: (i // 100) % 2 == 0,
    # uniform stretches one group short of, at, and past the RLE threshold (64 rows)
    "threshold": lambda i: i % 200 < 57 or 64 <= i % 200 < 128,
    "nulls_at_end": lambda i: i >= 90,
    "last_row_null": lambda i: False,  # patched in _nulls
}
LENGTHS = [1, 7, 8, 9, 63, 64, 65, 100, 128, 1000, 4099]


def _nulls(pattern, n):
    nulls = [PATTERNS[pattern](i) for i in range(n)]
    if pattern == "last_row_null":
        nulls[-1] = True
    return nulls


def _write(values, dictionary=False):
    vector = vector_from_sequence(values, DrakenType.INT64)
    morsel = Morsel.from_vectors(["x"], [vector])
    return bytes(rp.write_parquet(morsel, compression="none", dictionary=dictionary))


def _def_stream(buf):
    """The first data page's definition-level bytes (uncompressed v1 page)."""
    stream = io.BytesIO(buf[pq.read_metadata(io.BytesIO(buf)).row_group(0).column(0).data_page_offset :])
    header = _THRIFT.PageHeader()
    TCompactProtocol(stream).read_struct(header)
    return stream.read(int.from_bytes(stream.read(4), "little"))


@pytest.mark.parametrize("dictionary", [False, True])
@pytest.mark.parametrize("n", LENGTHS)
@pytest.mark.parametrize("pattern", PATTERNS)
def test_null_patterns_round_trip(pattern, n, dictionary):
    values = [None if null else i % 50 for i, null in enumerate(_nulls(pattern, n))]
    buf = _write(values, dictionary)
    assert pq.read_table(io.BytesIO(buf)).column("x").to_pylist() == values
    back = [v for m in rp.read_parquet(buf) for v in m.column(b"x").to_pylist()]
    assert back == values


@pytest.mark.parametrize("n", LENGTHS)
def test_a_page_of_one_level_is_a_single_rle_run(n):
    for pattern, level in (("all_valid", 1), ("all_null", 0)):
        stream = _def_stream(_write([None if null else 1 for null in _nulls(pattern, n)]))
        run, shift, at = 0, 0, 0
        while True:
            byte = stream[at]
            run |= (byte & 0x7F) << shift
            at, shift = at + 1, shift + 7
            if not byte & 0x80:
                break
        assert run == n << 1  # low bit 0: RLE, covering every row
        assert stream[at:] == bytes([level])


def test_short_runs_cost_one_bit_a_row():
    n = 8000
    stream = _def_stream(_write([None if i % 2 else i for i in range(n)]))
    assert len(stream) == n // 8 + 2  # one bit-packed run: a two-byte header, then the bitmap


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-q"])
