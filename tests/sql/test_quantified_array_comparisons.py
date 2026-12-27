"""
`value <op> ANY(array)` and `value <op> ALL(array)`.

Only `= ANY` ran over an array column. The rest were refused, or surfaced an internal
error. The expected answers are worked out here in Python from the column's own values:
a NULL array is NULL, and NULL elements are skipped, so ANY of nothing is FALSE and ALL
of nothing is TRUE.
"""

import operator
import os
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import pytest

import opteryx
from opteryx.exceptions import NotSupportedError
from opteryx.exceptions import UnsupportedSyntaxError

TABLE = "testdata.flat.array_types"
OPERATORS = {
    "=": operator.eq,
    "<>": operator.ne,
    "<": operator.lt,
    "<=": operator.le,
    ">": operator.gt,
    ">=": operator.ge,
}


def _rows(sql):
    return [tuple(m[i]) for m in opteryx.session().execute_to_morsels(sql) for i in range(len(m))]


def _expected(item, compare, quantifier, array):
    if array is None:
        return None
    return quantifier(compare(item, element) for element in array if element is not None)


@pytest.mark.parametrize("quantifier", ["ANY", "ALL"])
@pytest.mark.parametrize("symbol", OPERATORS)
@pytest.mark.parametrize(
    "column, literal, item",
    [
        ("strs", "'bb'", "bb"),
        ("strs", "'a string longer than twelve bytes'", "a string longer than twelve bytes"),
        ("ints", "2", 2),
        ("ints", "7", 7),
        ("smalls", "2", 2),
        ("smalls", "9999999999", 9999999999),
        ("uints", "2", 2),
        ("uints", "-1", -1),
        ("uints", "18446744073709551615", 18446744073709551615),
        ("ints", "18446744073709551615", 18446744073709551615),
        ("floats", "0.0", 0.0),
        ("floats", "1", 1),
        ("bools", "TRUE", True),
    ],
)
def test_every_comparison_over_an_array_column(column, literal, item, symbol, quantifier):
    test = f"{literal} {symbol} {quantifier}({column})"
    reduce = any if quantifier == "ANY" else all
    arrays = dict(_rows(f"SELECT id, {column} FROM {TABLE}"))
    expected = {k: _expected(item, OPERATORS[symbol], reduce, v) for k, v in arrays.items()}
    assert dict(_rows(f"SELECT id, {test} FROM {TABLE}")) == expected
    matching = {k for k, v in expected.items() if v}
    assert {k for (k,) in _rows(f"SELECT id FROM {TABLE} WHERE {test}")} == matching
    failing = {k for k, v in expected.items() if v is False}
    assert {k for (k,) in _rows(f"SELECT id FROM {TABLE} WHERE NOT ({test})")} == failing


def test_in_unnest_and_its_negation():
    within = {k for (k,) in _rows(f"SELECT id FROM {TABLE} WHERE 'a' IN UNNEST(strs)")}
    without = {k for (k,) in _rows(f"SELECT id FROM {TABLE} WHERE 'a' NOT IN UNNEST(strs)")}
    nulls = {k for (k,) in _rows(f"SELECT id FROM {TABLE} WHERE strs IS NULL")}
    everything = {k for (k,) in _rows(f"SELECT id FROM {TABLE}")}
    assert within and without and nulls
    assert within | without | nulls == everything
    assert not within & without


def test_column_in_unnest_of_a_literal_array():
    ranks = [r for (r,) in _rows("SELECT military_rank FROM testdata.astronauts")]
    test = "military_rank {} UNNEST(['Colonel', 'Captain'])"
    within = [r for (r,) in _rows(f"SELECT military_rank FROM testdata.astronauts WHERE {test.format('IN')}")]
    without = [r for (r,) in _rows(f"SELECT military_rank FROM testdata.astronauts WHERE {test.format('NOT IN')}")]
    listed = ("Colonel", "Captain")
    assert None in ranks
    assert sorted(within) == sorted(r for r in ranks if r in listed)
    assert sorted(without) == sorted(r for r in ranks if r is not None and r not in listed)


def test_computed_array():
    planets = {name for (name,) in _rows("SELECT name FROM $planets")}
    found = _rows("SELECT name FROM $planets WHERE 'M' <> ALL(SPLIT(name, 'a'))")
    assert {name for (name,) in found} == {n for n in planets if "M" not in n.split("a")}


@pytest.mark.parametrize("symbol", OPERATORS)
def test_empty_literal_array(symbol):
    assert _rows(f"SELECT 'a' {symbol} ANY([])") == [(False,)]
    assert _rows(f"SELECT 'a' {symbol} ALL([])") == [(True,)]
    assert _rows(f"SELECT COUNT(*) FROM $planets WHERE name {symbol} ANY([])") == [(0,)]
    assert _rows(f"SELECT COUNT(*) FROM $planets WHERE name {symbol} ALL([])") == [(9,)]


@pytest.mark.parametrize("symbol", OPERATORS)
def test_null_against_a_literal_array(symbol):
    assert _rows(f"SELECT NULL {symbol} ANY(['a', 'b'])") == [(None,)]
    assert _rows(f"SELECT NULL {symbol} ALL(['a', 'b'])") == [(None,)]


def test_not_equal_all_over_a_literal_array_is_not_in():
    assert _rows("SELECT id FROM $planets WHERE id <> ALL(ARRAY[1, 2, 3]) ORDER BY id") == [
        (i,) for i in range(4, 10)
    ]


@pytest.mark.parametrize("quantifier, only_empty", [("ANY", False), ("ALL", True)])
def test_null_item(quantifier, only_empty):
    arrays = dict(_rows(f"SELECT id, strs FROM {TABLE}"))
    answers = dict(_rows(f"SELECT id, NULL < {quantifier}(strs) FROM {TABLE}"))
    assert answers == {k: only_empty if v == [] else None for k, v in arrays.items()}


@pytest.mark.parametrize(
    "test, error, advice",
    [
        ("id = ANY(ints)", NotSupportedError, "CROSS JOIN UNNEST"),
        ("id < ALL(ints)", NotSupportedError, "CROSS JOIN UNNEST"),
        ("'a' = ANY(ints)", NotSupportedError, "the type of the array's elements"),
        ("1 <> ALL(strs)", NotSupportedError, "the type of the array's elements"),
        ("2.5 > ANY(ints)", NotSupportedError, "the type of the array's elements"),
        ("id < ANY(ARRAY[1, 2])", NotSupportedError, "joined with `OR`"),
        ("id = ALL(ARRAY[1, 2])", NotSupportedError, "joined with `AND`"),
        ("'a' LIKE ANY(strs)", UnsupportedSyntaxError, "CROSS JOIN UNNEST"),
        ("'a' NOT LIKE ALL(strs)", UnsupportedSyntaxError, "names a column"),
        ("'a' LIKE ANY(SPLIT('a,b', ','))", UnsupportedSyntaxError, "as literals"),
    ],
)
def test_refusals_say_what_to_write(test, error, advice):
    for sql in (f"SELECT {test} FROM {TABLE}", f"SELECT id FROM {TABLE} WHERE {test}"):
        with pytest.raises(error) as refused:
            _rows(sql)
        assert advice in str(refused.value)


def test_the_suggested_rewrites_run():
    arrays = dict(_rows(f"SELECT id, ints FROM {TABLE}"))
    found = _rows(f"SELECT t.id FROM {TABLE} AS t CROSS JOIN UNNEST(ints) AS element WHERE t.id = element")
    assert found == [(k,) for k, v in arrays.items() if k in (v or [])]
    assert _rows(
        f"SELECT t.id FROM {TABLE} AS t CROSS JOIN UNNEST(strs) AS pattern WHERE 'bb' LIKE pattern"
    ) == [(1,)]


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
