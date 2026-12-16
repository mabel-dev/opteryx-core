"""One parquet row group built from row ranges of several held morsels.

`write_row_group_ranges([(morsel, start, length), ...])` reads the rows where
they are (docs/NATIVE_RESULT_WRITE_PROPOSAL.md §2.6). The oracle is the copy it
replaces: slice each range, `Morsel.combine` the slices, write that. Both files
are read back with rugo and must hold the same rows.
"""

import datetime
import decimal
import os
import sys
import uuid

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import draken.draken_native as dn
from draken.morsels.morsel import Morsel
from draken.vectors.vector import Vector
from rugo.parquet import open_parquet_writer, read_parquet

D = decimal.Decimal
T = [datetime.time(1, 0, 0), datetime.time(23, 59, 59), None, datetime.time(0, 0, 1), datetime.time(2, 2, 2)]
TS = [datetime.datetime(2020, 1, 1), None, datetime.datetime(2021, 6, 15, 1, 2, 3), datetime.datetime(1999, 1, 1), datetime.datetime(2000, 2, 2)]

# name -> builder(flip): five rows; flip=True gives the second morsel other
# values (and, for the dictionary shapes, another dictionary).
COLUMNS = {
    "i64": lambda f: dn.vector_int64_from_sequence([5, None, 7, 8, 9] if f else [1, 2, None, 4, -5]),
    "i64c": lambda f: dn.vector_from_constant(9 if f else 3, 5),
    "i8d": lambda f: dn.vector_int8_from_dict([4, -3] if f else [-3, 9], [0, 1, 1, 0, 1], None),
    "i32d": lambda f: dn.vector_int32_from_dict([5, 6], [1, 0, 1, 0, 0] if f else [0, 0, 1, 0, 1], [True, False, True, True, True]),
    "u16": lambda f: dn.vector_uint16_from_sequence([1, 2, None, 65535, 3] if f else [9, None, 8, 7, 6]),
    "u64": lambda f: dn.vector_uint64_from_sequence([2**64 - 1, 2, None, 0, 1] if f else [1, 2**63 + 5, None, 4, 5]),
    "f32d": lambda f: dn.vector_float32_from_dict([1.5, -2.5] if f else [0.25, 9.0], [1, 0, 1, 1, 0], None),
    "f64": lambda f: dn.vector_float64_from_sequence([1.5, None, -0.0, 2.25, 3.0] if f else [None, 1.0, 2.0, 3.0, 4.0]),
    "booldict": lambda f: dn.vector_from_bool_dict([True, False], [0, 1, 1, 0, 0] if f else [1, 1, 0, 0, 1], None),
    "b": lambda f: dn.vector_from_bool_sequence([True, None, False, True, False] if f else [False, False, None, True, True]),
    "s": lambda f: dn.vector_from_string_sequence([b"a", None, "bé".encode(), b"c" * 40, b""] if f else [b"x" * 30, b"y", None, b"z", b"w"]),
    "sdict": lambda f: dn.vector_from_string_dict_sequence([b"p", b"q", None, b"q", b"p"] if f else [b"r", b"t", b"u", None, b"r"]),
    "nv": lambda f: dn.vector_from_nvarchar_sequence([b"a", None, b"b", b"c", b"d"] if f else [b"e", b"f", b"g", None, b"h"]),
    "bin": lambda f: dn.vector_from_bytes_sequence([b"\x00\x01", None, b"", b"zz", b"q"] if f else [b"a", b"b", None, b"c", b"d"]),
    "t32": lambda f: dn.vector_time32_from_sequence(T[::-1] if f else T, "s"),
    "t64": lambda f: dn.vector_time64_from_sequence(T[::-1] if f else T, "ns"),
    "ts": lambda f: dn.vector_timestamp_from_sequence(TS[::-1] if f else TS, "ms"),
    "tsd": lambda f: dn.vector_timestamp_from_dict([TS[0], TS[2]], [0, 1, 1, 0, 1] if f else [1, 1, 0, 0, 0], None, "s"),
    "date": lambda f: dn.vector_date32_from_sequence([datetime.date(2020, 1, d) for d in ([1, 2, 3, 4, 5] if f else [9, 8, 7, 6, 5])]),
    "dec": lambda f: dn.vector_decimal_from_dict([D("1.25"), D("-3.50")], [1, 0, 0, 1, 1] if f else [0, 0, 1, 1, 0], None, precision=10, scale=2),
    "dec128": lambda f: dn.vector_decimal128_from_sequence([D("12345678901234567890.12"), None, D("-1.00"), D("0"), D("5.55")][:: -1 if f else 1], 24, 2),
    "uuid": lambda f: dn.vector_uuid_from_sequence([uuid.UUID(int=k) if k is not None else None for k in ([1, None, 2**127, 0, 7] if f else [3, 4, None, 5, 6])]),
    "ivl": lambda f: dn.vector_interval_from_sequence([(0, 86400000000), None, (14, 5400000000), (1, 1500), (2, 0)][:: -1 if f else 1]),
    "fp16": lambda f: dn.vector_fp16_from_sequence([[1.0, 2.0], None, [0.5, -0.5], [1.0, 1.0], [3.0, 4.0]][:: -1 if f else 1], 2),
    "arr": lambda f: dn.vector_array_from_sequence([[1, 2, 3], [], None, [4, None, 6], [7]] if f else [None, [8], [9, 10], [], [None]]),
    "arr_s": lambda f: dn.vector_array_from_sequence([["x", "yy"], None, ["z"], [], ["w"]] if f else [[], ["a"], None, ["b", None], ["c"]]),
    "arr2": lambda f: dn.vector_array_from_sequence([[[1, 2], [3]], [[]], None, [None, [6]], [[7]]] if f else [[[9]], None, [[]], [[8, None]], []]),
}


def _morsel(flip):
    names = list(COLUMNS)
    return Morsel.from_vectors(names, [Vector(COLUMNS[n](flip)) for n in names])


def _rows(data):
    with read_parquet(data) as reader:
        return [tuple(row) for morsel in reader for row in morsel]


def _stream(write):
    buf = bytearray()
    with open_parquet_writer(buf.extend) as w:
        write(w)
    return bytes(buf)


A, B = _morsel(False), _morsel(True)
RANGES = [
    [(A, 0, 5)],                          # one whole morsel: the write_row_group path
    [(A, 1, 3)],                          # one range not from row 0 (dictionaries kept)
    [(A, 1, 2), (B, 0, 3), (A, 3, 2)],    # three ranges, one morsel twice
    [(A, 4, 1), (B, 2, 0), (B, 1, 4)],    # with an empty range
]


@pytest.mark.parametrize("ranges", RANGES)
def test_ranges_hold_the_rows_of_the_combined_slices(ranges):
    combined = Morsel.combine([m.slice(start, length) for m, start, length in ranges if length])
    expected = _rows(_stream(lambda w: w.write_row_group(combined)))
    got = _rows(_stream(lambda w: w.write_row_group_ranges(ranges)))
    assert len(got) == sum(length for _, _, length in ranges)
    assert got == expected


def test_several_row_groups_of_ranges():
    data = _stream(lambda w: [w.write_row_group_ranges(r) for r in RANGES])
    expected = []
    for ranges in RANGES:
        for m, start, length in ranges:
            if length:
                expected.extend(_rows(_stream(lambda w, s=m.slice(start, length): w.write_row_group(s))))
    assert _rows(data) == expected


def test_a_list_column_with_no_elements_in_one_range():
    """A range whose lists are all null or empty may have no element vector."""
    empty = Morsel.from_vectors(["a"], [Vector(dn.vector_array_from_sequence([[], None, []]))])
    full = Morsel.from_vectors(["a"], [Vector(dn.vector_array_from_sequence([[1, None], [], [2]]))])
    ranges = [(empty, 0, 3), (full, 0, 3), (empty, 1, 1)]
    got = _rows(_stream(lambda w: w.write_row_group_ranges(ranges)))
    assert [r[0] for r in got] == [[], None, [], [1, None], [], [2], None]


def test_a_null_column_over_ranges():
    """DRAKEN_NULL has no Morsel.combine (draken concat refuses it), so it is
    checked on its own: every row of every range is NULL."""
    m = Morsel.from_vectors(["n", "x"], [Vector(dn.vector_null_from_length(5)),
                                         Vector(dn.vector_int64_from_sequence([1, 2, 3, 4, 5]))])
    got = _rows(_stream(lambda w: w.write_row_group_ranges([(m, 3, 2), (m, 0, 1)])))
    assert got == [(None, 4), (None, 5), (None, 1)]


def _refused(ranges):
    with pytest.raises(ValueError) as err:
        _stream(lambda w: w.write_row_group_ranges(ranges))
    return str(err.value)


def test_a_range_past_the_end_is_refused():
    assert "outside a morsel of 5 rows" in _refused([(A, 3, 3)])
    assert "outside a morsel of 5 rows" in _refused([(A, -1, 2)])


def test_other_columns_are_refused():
    other = Morsel.from_vectors(["x"], [Vector(dn.vector_int64_from_sequence([1]))])
    assert "are not the row group's" in _refused([(A, 0, 1), (other, 0, 1)])


def test_a_column_that_changes_type_is_refused():
    ints = Morsel.from_vectors(["x"], [Vector(dn.vector_int64_from_sequence([1, 2]))])
    floats = Morsel.from_vectors(["x"], [Vector(dn.vector_float64_from_sequence([1.0]))])
    assert "changes type between the row ranges" in _refused([(ints, 0, 2), (floats, 0, 1)])


def test_no_ranges_is_refused():
    assert "no row ranges" in _refused([])
