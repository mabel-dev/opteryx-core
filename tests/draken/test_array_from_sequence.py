"""Tests for building ARRAY Draken Vectors from nested Python sequences.

vector_from_sequence() (the generic dispatcher in
draken.interop.vector_sequence) is documented to build scalar (INT64-default)
vectors — it has no nested-list auto-detection, by the same explicit-dispatch
design as DECIMAL/FP16 (see its own docstring). Nested lists must go through
the dedicated vector_array_from_sequence() native constructor instead.
"""

import draken.draken_native as dn
from draken.vectors.vector import Vector


def _array_vector(data):
    return Vector(dn.vector_array_from_sequence(data))


def test_simple_nested_lists_of_integers():
    data = [[1, 2, 3], [4, 5], [6, 7, 8, 9]]
    vec = _array_vector(data)
    assert vec.length == len(data)
    assert vec.to_arrow().to_pylist() == data


def test_nested_lists_with_none():
    data = [[1, 2], None, [3, 4, 5]]
    vec = _array_vector(data)
    assert vec.to_arrow().to_pylist() == data


def test_empty_nested_lists():
    data = [[], [1], [], [2, 3]]
    vec = _array_vector(data)
    assert vec.to_arrow().to_pylist() == data


def test_nested_lists_of_strings():
    data = [["a", "b"], ["c", "d", "e"], ["f"]]
    vec = _array_vector(data)
    result = vec.to_arrow().to_pylist()
    result = [
        [item.decode("utf-8") if isinstance(item, bytes) else item for item in row]
        if row
        else row
        for row in result
    ]
    assert result == data


def test_nested_lists_of_floats():
    data = [[1.1, 2.2], [3.3], [4.4, 5.5, 6.6]]
    vec = _array_vector(data)
    assert vec.to_arrow().to_pylist() == data


# --- declared parameterised leaves: DATE32, TIME, TIMESTAMP64, DECIMAL --------------
# Inference cannot type these (a date is not an int); the declared leaf and its
# descriptor decide the child, and the child's elements render as their scalars do.

import datetime
import decimal

import pytest

_T = dn.DrakenType


@pytest.mark.parametrize(
    "data, arguments",
    [
        (
            [[datetime.date(2020, 1, 2), None], None, []],
            {"element_type": _T.DATE32, "nesting_depth": 1},
        ),
        (
            [[datetime.time(1, 2, 3), None]],
            {"element_type": _T.TIME64, "nesting_depth": 1, "unit": "us"},
        ),
        ([[datetime.time(1, 2, 3)]], {"element_type": _T.TIME32, "nesting_depth": 1, "unit": "ms"}),
        (
            [[datetime.datetime(2020, 1, 2, 3, 4, 5, tzinfo=datetime.timezone.utc)], None],
            {"element_type": _T.TIMESTAMP64, "nesting_depth": 1, "unit": "ms"},
        ),
        (
            [[decimal.Decimal("1.25"), None]],
            {"element_type": _T.DECIMAL, "nesting_depth": 1, "precision": 10, "scale": 2},
        ),
        (
            [[decimal.Decimal("123456789012345678901.5")]],
            {"element_type": _T.DECIMAL128, "nesting_depth": 1, "precision": 30, "scale": 1},
        ),
        ([[[datetime.date(2021, 5, 6)], None]], {"element_type": _T.DATE32, "nesting_depth": 2}),
    ],
)
def test_parameterised_leaf_round_trips(data, arguments):
    assert Vector(dn.vector_array_from_sequence(data, **arguments)).to_pylist() == data


def test_null_row_child_carries_the_declared_leaf():
    """A row with no elements still types its child: a lambda reads the child's type."""
    vec = Vector(dn.vector_array_from_sequence([None], element_type=_T.DATE32, nesting_depth=1))
    assert vec.to_pylist() == [None]
    assert vec.array_child.type == _T.DATE32


@pytest.mark.parametrize(
    "arguments, message",
    [
        ({"element_type": _T.TIMESTAMP64, "nesting_depth": 1}, "requires `unit`"),
        ({"element_type": _T.TIME64, "nesting_depth": 1}, "requires `unit`"),
        ({"element_type": _T.DECIMAL, "nesting_depth": 1}, "requires `precision`"),
        (
            {"element_type": _T.DECIMAL, "nesting_depth": 1, "precision": 30, "scale": 1},
            r"precision must be in \[1, 18\]",
        ),
    ],
)
def test_parameterised_leaf_without_its_descriptor_is_refused(arguments, message):
    with pytest.raises(ValueError, match=message):
        dn.vector_array_from_sequence([[None]], **arguments)
