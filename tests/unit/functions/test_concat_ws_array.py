"""CONCAT_WS(separator, array) joins an array's elements into one string."""

import os
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import pytest

import opteryx
from opteryx.exceptions import IncompatibleTypesError


def _col(sql):
    values = []
    for morsel in opteryx.session(user="u").execute_to_morsels(sql):
        values.extend(morsel[i][0] for i in range(morsel.num_rows))
    return values


def test_joins_each_group():
    out = _col(
        "SELECT CONCAT_WS(',', ARRAY_AGG(name)) AS x FROM $planets GROUP BY gravity ORDER BY x"
    )
    assert "Mercury,Mars" in out
    assert "Earth" in out
    assert len(out) == 8


def test_null_elements_are_skipped_with_their_separator():
    sql = "SELECT CONCAT_WS('-', ARRAY_AGG(IIF(id > 3, name, NULL))) FROM $planets"
    assert _col(sql + " WHERE id IN (1, 4, 5) GROUP BY number_of_moons > 1000") == [
        "Mars-Jupiter"
    ]


@pytest.mark.parametrize(
    "sql,expected",
    [
        # Nothing to join: only NULLs, an empty array, a NULL array.
        ("SELECT CONCAT_WS(',', [NULL, NULL])", ""),
        ("SELECT CONCAT_WS(',', [])", ""),
        ("SELECT CONCAT_WS(',', NULL)", ""),
        ("SELECT CONCAT_WS(',', ARRAY_AGG(IIF(id > 99, name, NULL))) FROM $planets GROUP BY id > 0", ""),
        # A NULL separator makes the result NULL.
        ("SELECT CONCAT_WS(NULL, ['a', 'b'])", None),
        ("SELECT CONCAT_WS(NULL, SPLIT(name, 'a')) FROM $planets WHERE id = 1", None),
        ("SELECT CONCAT_WS('', ['a', 'b'])", "ab"),
        ("SELECT CONCAT_WS(', ', ['a', 'b'])", "a, b"),
        ("SELECT CONCAT_WS(name, SPLIT('a.b', '.')) FROM $planets WHERE id = 1", "aMercuryb"),
        ("SELECT CONCAT_WS('/', SPLIT('a.b', '.'))", "a/b"),
        ("SELECT CONCAT_WS('/', SORT(SPLIT('b.a', '.')))", "a/b"),
        ("SELECT CONCAT_WS('/', SPLIT('', '.'))", ""),
        # Longer than a string slot holds inline.
        ("SELECT CONCAT_WS('--', ['abcdefghij', 'klmnopqrst'])", "abcdefghij--klmnopqrst"),
        (
            "SELECT CONCAT_WS(CAST('é' AS NVARCHAR), SPLIT(CAST('a.b' AS NVARCHAR), '.'))",
            "aéb",
        ),
        ("SELECT CONCAT_WS(b',', SPLIT(b'a.b', b'.'))", b"a,b"),
    ],
)
def test_array_form(sql, expected):
    assert _col(sql) == [expected]


def test_filters_on_the_joined_string():
    out = _col("SELECT name FROM $planets WHERE CONCAT_WS('/', SPLIT(name, 'a')) = 'M/rs'")
    assert out == ["Mars"]


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT CONCAT_WS(',', [1, 2])",
        "SELECT CONCAT_WS(',', ARRAY_AGG(id)) FROM $planets GROUP BY gravity",
        # One string type at a time, as for the string form.
        "SELECT CONCAT_WS(',', SPLIT(b'a.b', b'.'))",
    ],
)
def test_other_element_types_are_refused_with_the_cast_to_write(sql):
    with pytest.raises(IncompatibleTypesError) as raised:
        _col(sql)
    assert "ARRAY_AGG(CAST(value AS VARCHAR))" in str(raised.value)


def test_an_array_is_not_mixed_with_other_values():
    with pytest.raises(IncompatibleTypesError) as raised:
        _col("SELECT CONCAT_WS(',', SPLIT('a.b', '.'), 'x')")
    assert "joined on its own" in str(raised.value)
