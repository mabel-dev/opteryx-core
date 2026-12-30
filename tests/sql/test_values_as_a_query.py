# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
VALUES was planned only as a FROM item. Anywhere else a query is allowed it failed with
`KeyError: 'Select'`, and as a FROM item its own ORDER BY / LIMIT / OFFSET / FETCH was ignored.

Every assertion is on row ORDER, so no result here may be sorted before comparing.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx
from opteryx.exceptions import SqlError
from opteryx.exceptions import UnsupportedSyntaxError


def run(sql):
    """(column names, rows in the order delivered)"""
    names, collected = None, []
    for morsel in opteryx.session().execute_to_morsels(sql):
        names = [name.decode() for name in morsel.column_names]
        collected.extend(zip(*[morsel.column(name).to_pylist() for name in morsel.column_names]))
    return names, collected


@pytest.mark.parametrize(
    "sql,names,expected",
    [
        ("VALUES (1, 'a'), (2, 'b')", ["column_1", "column_2"], [(1, "a"), (2, "b")]),
        ("VALUES (1), (3), (2) ORDER BY 1 DESC LIMIT 2", ["column_1"], [(3,), (2,)]),
        ("VALUES (1, 'b'), (2, 'a') ORDER BY column_2", ["column_1", "column_2"], [(2, "a"), (1, "b")]),
        ("VALUES (1), (2), (3) ORDER BY 1 LIMIT 1 OFFSET 1", ["column_1"], [(2,)]),
        ("((VALUES (1), (2))) ORDER BY 1 DESC LIMIT 1", ["column_1"], [(2,)]),
        # CTE bodies, subqueries and set operation legs
        ("WITH c AS (VALUES (1), (2)) SELECT * FROM c ORDER BY 1 DESC", ["column_1"], [(2,), (1,)]),
        ("WITH c(x) AS (VALUES (1), (2) ORDER BY 1 DESC LIMIT 1) SELECT x FROM c", ["x"], [(2,)]),
        ("WITH RECURSIVE t(n) AS (VALUES (1) UNION ALL SELECT n + 1 FROM t WHERE n < 3) SELECT n FROM t ORDER BY n", ["n"], [(1,), (2,), (3,)]),
        ("SELECT id FROM $planets WHERE id IN (VALUES (5), (2)) ORDER BY id", ["id"], [(2,), (5,)]),
        ("SELECT 1 AS n UNION ALL VALUES (3), (2) ORDER BY n DESC", ["n"], [(3,), (2,), (1,)]),
        ("VALUES (1), (2) EXCEPT VALUES (1)", ["column_1"], [(2,)]),
        # as a FROM item, with its own clauses, renamed or not
        ("SELECT * FROM (VALUES (1), (2) ORDER BY 1 DESC LIMIT 1) AS t(x)", ["x"], [(2,)]),
        ("SELECT t.x FROM (VALUES (1), (2) ORDER BY column_1 DESC LIMIT 1) AS t(x) WHERE t.x > 1", ["x"], [(2,)]),
        ("SELECT * FROM (VALUES (1), (2) ORDER BY 1 DESC LIMIT 1)", ["column_1"], [(2,)]),
        ("SELECT * FROM ((VALUES (1), (2))) AS t(x) ORDER BY x DESC", ["x"], [(2,), (1,)]),
        ("SELECT * FROM ((VALUES (1), (2)) ORDER BY 1 DESC LIMIT 1) AS t(x)", ["x"], [(2,)]),
    ],
)
def test_values_is_a_query(sql, names, expected):
    assert run(sql) == (names, expected)


@pytest.mark.parametrize(
    "sql",
    ["VALUES (1) FETCH FIRST ROW ONLY", "SELECT * FROM (VALUES (1), (2) FETCH FIRST ROW ONLY) AS t(x)", "SELECT * FROM ((VALUES (1)) FETCH FIRST ROW ONLY) AS t(x)"],
)
def test_fetch_on_values_is_refused_by_name(sql):
    with pytest.raises(UnsupportedSyntaxError, match="\\*\\*FETCH\\*\\*"):
        run(sql)


@pytest.mark.parametrize("sql", ["VALUES (1), (2, 3)", "VALUES (1, 2), (3) LIMIT 1"])
def test_rows_of_different_widths_are_refused(sql):
    with pytest.raises(SqlError, match="same number of values"):
        run(sql)


def test_a_column_list_of_the_wrong_length_is_refused():
    with pytest.raises(UnsupportedSyntaxError, match="column alias"):
        run("SELECT * FROM (VALUES (1), (2) LIMIT 1) AS t(x, y)")


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
