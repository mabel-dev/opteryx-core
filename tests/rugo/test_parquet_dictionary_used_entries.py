"""A written dictionary page holds only the entries its row group's rows use.

A dictionary-shaped vector can be shared: every morsel a scan cuts from one
source row group carries that row group's whole dictionary. Until 2026-12-26 the
writer copied it whole into every row group it wrote. The files are written
uncompressed and unindexed, so an entry that was written is in the file's bytes.
"""

import decimal
import os
import struct
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import draken.draken_native as dn
from draken.morsels.morsel import Morsel
from draken.vectors.vector import Vector
from rugo.parquet import open_parquet_writer, read_parquet, write_parquet

PLAIN = {"compression": "none", "bloom_filters": False, "statistics": False, "page_index": False}
ROWS = 16
I64 = 0x1122334455667788
I32 = 0x11223344
DEC = 0x0112233445566778

# name -> (builder(values, codes, validity), used values, unused value, the unused value's stored bytes)
TYPES = {
    "int64": (dn.vector_from_dict, [5, -7], I64, struct.pack("<q", I64)),
    "int32": (dn.vector_int32_from_dict, [5, -7], I32, struct.pack("<i", I32)),
    "float32": (dn.vector_float32_from_dict, [2.5, -1.5], 1234.5, struct.pack("<f", 1234.5)),
    "float64": (dn.vector_float64_from_dict, [2.5, -1.5], 1234.5678, struct.pack("<d", 1234.5678)),
    "decimal": (
        lambda v, c, ok: dn.vector_decimal_from_dict(v, c, ok, precision=18, scale=2),
        [decimal.Decimal("9.25"), decimal.Decimal("-3.50")],
        decimal.Decimal(DEC).scaleb(-2),
        struct.pack(">q", DEC),
    ),
}


def _write(morsel, **options):
    return bytes(write_parquet(morsel, **{**PLAIN, **options}))


def _values(data):
    with read_parquet(data) as reader:
        return [row[0] for morsel in reader for row in morsel]


def _morsel(vector):
    return Morsel.from_vectors(["c"], [Vector(vector)])


@pytest.mark.parametrize("name", TYPES)
@pytest.mark.parametrize("position", [0, 1, 2])
def test_unused_entry_is_not_written(name, position):
    build, used, unused, stored = TYPES[name]
    entries = used[:position] + [unused] + used[position:]
    live = [k for k in range(3) if k != position]
    codes = [live[i % 2] for i in range(ROWS)]
    data = _write(_morsel(build(entries, codes, None)))
    assert stored not in data
    assert _values(data) == [entries[c] for c in codes]


@pytest.mark.parametrize("name", TYPES)
def test_entry_only_a_null_row_points_at_is_not_written(name):
    build, used, unused, stored = TYPES[name]
    codes = [2] + [i % 2 for i in range(1, ROWS)]
    data = _write(_morsel(build(used + [unused], codes, [False] + [True] * (ROWS - 1))))
    assert stored not in data
    assert _values(data) == [None] + [used[c] for c in codes[1:]]


def test_all_null_dictionary_column():
    data = _write(_morsel(dn.vector_from_dict([1, 2, 3], [2] * ROWS, [False] * ROWS)))
    assert _values(data) == [None] * ROWS


def _strings():
    """Two halves that share one string dictionary and use different entries of it."""
    head, tail = b"head-entry-" + b"h" * 20, b"tail-entry-" + b"t" * 20
    rows = [head, b"both", None, head] * 4 + [tail, b"both", tail, None] * 4
    return head, tail, rows, _morsel(dn.vector_from_string_dict_sequence(rows))


def test_slices_of_one_dictionary_write_their_own_entries():
    head, tail, rows, morsel = _strings()
    data = bytearray()
    with open_parquet_writer(data.extend, **PLAIN) as writer:
        for start in (0, ROWS):
            piece = morsel.slice(start, ROWS)
            assert piece._cxx_column(b"c").data_length == 3, "the slice must share the dictionary"
            writer.write_row_group(piece)
    data = bytes(data)
    assert (data.count(head), data.count(tail)) == (1, 1)
    assert [v and v.encode() for v in _values(data)] == rows


def test_row_groups_cut_from_one_morsel_write_their_own_entries():
    head, tail, rows, morsel = _strings()
    data = _write(morsel, max_rows_per_row_group=ROWS)
    assert (data.count(head), data.count(tail)) == (1, 1)
    assert [v and v.encode() for v in _values(data)] == rows


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
