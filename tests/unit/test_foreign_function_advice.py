"""Functions from other databases are answered with what to write here instead."""

import os
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import pytest

import opteryx
from opteryx.exceptions import FunctionNotFoundError
from opteryx.planner.logical_planner.logical_planner_builders import _FOREIGN_FUNCTIONS
from opteryx.planner.logical_planner.logical_planner_builders import _RENAMED_FUNCTIONS


def _run(sql):
    for _ in opteryx.session(user="u").execute_to_morsels(sql):
        pass


@pytest.mark.parametrize("name", sorted(_FOREIGN_FUNCTIONS))
def test_each_name_is_answered_with_its_advice(name):
    with pytest.raises(FunctionNotFoundError) as raised:
        _run(f"SELECT {name}(name) FROM $planets")
    assert _FOREIGN_FUNCTIONS[name] in str(raised.value)
    assert "Did you mean" not in str(raised.value)


@pytest.mark.parametrize("name", sorted(_RENAMED_FUNCTIONS))
def test_a_renamed_function_is_offered_as_a_replacement(name):
    with pytest.raises(FunctionNotFoundError) as raised:
        _run(f"SELECT {name}(name) FROM $planets")
    assert raised.value.suggestion == _RENAMED_FUNCTIONS[name]
    assert f"Did you mean `{_RENAMED_FUNCTIONS[name]}`?" in str(raised.value)


# The forms the advice offers, with a column standing in for `value`.
@pytest.mark.parametrize(
    "sql",
    [
        "SELECT POSITION('a' IN name) FROM $planets",
        "SELECT USER()",
        "SELECT NOW()",
        "SELECT CURRENT_TIMESTAMP + INTERVAL '1' DAY",
        "SELECT EXTRACT(YEAR FROM CURRENT_TIMESTAMP)",
        "SELECT FORMAT_TIMESTAMP('%Y', CURRENT_TIMESTAMP)",
        "SELECT CURRENT_TIMESTAMP",
        "SELECT CONCAT_WS(', ', ARRAY_AGG(name)) FROM $planets GROUP BY gravity",
        "SELECT IFNULL(name, 'x') FROM $planets",
        """SELECT '{"key":1}'->'key'""",
        """SELECT '{"key":1}'->>'key'""",
        "SELECT LENGTH(name) FROM $planets",
        "SELECT IIF(name IS NOT NULL, 'a', 'b') FROM $planets",
        "SELECT name RLIKE '^E' FROM $planets",
        "SELECT name LIKE 'E%' FROM $planets",
        "SELECT CAST('2026-01-01' AS DATE)",
        "SELECT IFNULL(id, 0) FROM $planets",
    ],
)
def test_the_offered_forms_run(sql):
    _run(sql)


def test_a_short_name_is_not_guessed_from_two_edits():
    with pytest.raises(FunctionNotFoundError) as raised:
        _run("SELECT QVL(name) FROM $planets")
    assert "Did you mean" not in str(raised.value)


def test_a_near_miss_is_still_suggested():
    with pytest.raises(FunctionNotFoundError) as raised:
        _run("SELECT LENGHT(name) FROM $planets")
    assert "LENGTH" in str(raised.value)
