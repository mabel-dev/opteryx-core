"""
SPLIT's delimiter and limit are read once, as scalars, by draken_split. An empty or
per-row delimiter, and a per-row, non-whole or below-1 limit, used to reach the
kernel and come back as an internal RuntimeError from the projection operator; all
are now refused when the query is compiled, which constant folding also goes
through, so a value that only folds to a bad one is caught as well.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx
from opteryx.exceptions import InvalidFunctionParameterError


def _values(sql):
    rows = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        rows.extend(morsel.column(morsel.column_names[0]).to_pylist())
    return rows


@pytest.mark.parametrize(
    "sql, message",
    [
        ("SELECT SPLIT(name, '') FROM $planets", "must not be empty"),
        ("SELECT SPLIT('a,b', '')", "must not be empty"),
        ("SELECT SPLIT(name, '', 2) FROM $planets", "must not be empty"),
        ("SELECT SPLIT(name, CONCAT('', '')) FROM $planets", "must not be empty"),
        ("SELECT SPLIT(name, name) FROM $planets", "must be a constant"),
        ("SELECT SPLIT(name, 'a', id) FROM $planets", "must be a constant"),
        ("SELECT SPLIT('a,b,c', ',', 0)", r"must be a whole number above 0, but `0`"),
        ("SELECT SPLIT('a,b,c', ',', -1)", r"must be a whole number above 0, but `-1`"),
        ("SELECT SPLIT('a,b,c', ',', 1.5)", r"must be a whole number above 0, but `1.5`"),
        ("SELECT SPLIT(name, 'a', 3 - 3) FROM $planets", r"must be a whole number above 0, but `0`"),
    ],
)
def test_split_argument_is_refused_as_sql(sql, message):
    with pytest.raises(InvalidFunctionParameterError, match=message):
        _values(sql)


def test_split_with_a_folded_delimiter_still_splits():
    assert _values("SELECT SPLIT(name, 'a' || 'r') FROM $planets WHERE id = 3") == [["E", "th"]]


def test_split_limit_folded_or_null():
    assert _values("SELECT SPLIT('a,b,c', ',', 1)") == [["a", "b,c"]]
    assert _values("SELECT SPLIT('a,b,c', ',', 2 - 1)") == [["a", "b,c"]]
    assert _values("SELECT SPLIT('a,b,c', ',', CAST(NULL AS INTEGER))") == [["a", "b", "c"]]


def test_split_with_a_null_delimiter_is_null():
    assert _values("SELECT SPLIT(name, CAST(NULL AS VARCHAR)) FROM $planets WHERE id = 3") == [None]


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
