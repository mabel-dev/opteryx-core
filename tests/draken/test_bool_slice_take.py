"""BOOL slice and take at offsets that do not fall on byte boundaries, with and without nulls."""

import pytest

from draken import draken_native

DENSE = [None if i % 5 == 0 else i % 3 == 0 for i in range(200)]
CODES = [i % 2 for i in range(200)]
VECTORS = {
    "nulls": (lambda: draken_native.vector_from_bool_sequence(DENSE), DENSE),
    "no_nulls": (
        lambda: draken_native.vector_from_bool_sequence([v is True for v in DENSE]),
        [v is True for v in DENSE],
    ),
    "dict": (lambda: draken_native.vector_from_bool_dict([True, False], CODES), [c == 0 for c in CODES]),
}


@pytest.mark.parametrize("make, rows", VECTORS.values(), ids=VECTORS)
@pytest.mark.parametrize("start, length", [(0, 200), (3, 64), (7, 130), (199, 1), (50, 0)])
def test_slice(make, rows, start, length):
    assert make().slice(start, length).to_pylist() == rows[start : start + length]


@pytest.mark.parametrize("make, rows", VECTORS.values(), ids=VECTORS)
def test_take(make, rows):
    indices = [199, 0, 5, 5, 64, 63, -1]
    assert make().take(indices).to_pylist() == [rows[i] for i in indices]


def test_take_out_of_range_is_refused():
    with pytest.raises(IndexError):
        draken_native.vector_from_bool_sequence([True, False]).take([2])
