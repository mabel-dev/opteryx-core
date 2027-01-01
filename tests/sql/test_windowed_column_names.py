"""A window must not change what the other output columns are called."""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx

JOIN = "(VALUES (1, 10)) AS a(k, x) JOIN (VALUES (1, 100)) AS b(k, x) ON a.k = b.k"


@pytest.mark.parametrize(
    "select, tail",
    [
        ("SUM(a.x), SUM(b.x)", ""),
        ("a.k, MIN(a.x) + 1", "GROUP BY a.k"),
        ("a.k + 1, COUNT(*)", "GROUP BY a.k + 1"),
        ("ABS(SUM(b.x) - SUM(a.x))", ""),
    ],
)
def test_window_keeps_column_names(select, tail):
    def names(columns):
        morsels = opteryx.session().execute_to_morsels(f"SELECT {columns} FROM {JOIN} {tail}")
        return [name for morsel in morsels for name in morsel.column_names]

    assert names(f"{select}, COUNT(*) OVER () AS w")[:-1] == names(select)
