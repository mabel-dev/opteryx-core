"""Vector.to_arrow() must label and convert values exactly, or refuse."""

import datetime

import pytest

from draken import draken_native
from draken.vectors.vector import Vector

pa = pytest.importorskip("pyarrow")

INSTANT = datetime.datetime(2024, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc)
NAIVE = INSTANT.replace(tzinfo=None)


@pytest.mark.parametrize("unit", ["s", "ms", "us", "ns"])
def test_timestamp_carries_its_unit_in_every_shape(unit):
    expected = pa.array([NAIVE, NAIVE, NAIVE], type=pa.timestamp(unit))
    dense = Vector(draken_native.vector_timestamp_from_sequence([INSTANT] * 3, unit))
    constant = Vector(draken_native.vector_timestamp_from_constant(INSTANT, 3, unit))
    assert dense.to_arrow().equals(expected)
    assert constant.to_arrow().equals(expected)


def test_timestamp_nulls_survive():
    vector = Vector(draken_native.vector_timestamp_from_sequence([INSTANT, None], "s"))
    assert vector.to_arrow().to_pylist() == [NAIVE, None]


def test_interval_in_range_converts_to_nanoseconds():
    vector = Vector(draken_native.vector_interval_from_sequence([(2, 5), None]))
    assert vector.to_arrow().to_pylist() == [pa.MonthDayNano([2, 0, 5000]), None]


@pytest.mark.parametrize("us", [2**63 // 1000 + 1, -(2**63 // 1000) - 1])
def test_interval_past_arrow_nanoseconds_is_refused(us):
    vector = Vector(draken_native.vector_interval_from_sequence([(0, us)]))
    with pytest.raises(OverflowError):
        vector.to_arrow()
