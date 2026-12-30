# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
`FROM (SELECT ...) AS t(x, y)`: the column list was ignored, so the body's own names were
returned and the declared ones could not be found. `WITH t(x, y) AS (...)` is the same rename,
so every body is run both ways.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx
from opteryx.exceptions import AmbiguousIdentifierError
from opteryx.exceptions import ColumnNotFoundError
from opteryx.exceptions import UnsupportedSyntaxError

P = "$planets"


def run(sql):
    """(column names, rows in the order delivered)"""
    names, collected = None, []
    for morsel in opteryx.session().execute_to_morsels(sql):
        names = [name.decode() for name in morsel.column_names]
        collected.extend(zip(*[morsel.column(name).to_pylist() for name in morsel.column_names]))
    return names, collected


def both_forms(body, columns, outer):
    return [outer.format(f"({body}) AS t({columns})"), f"WITH t({columns}) AS ({body}) " + outer.format("t")]


@pytest.mark.parametrize(
    "body,columns,outer,names,expected",
    [
        (f"SELECT id, name FROM {P} WHERE id < 3", "x, y", "SELECT * FROM {} ORDER BY x DESC", ["x", "y"], [(2, "Venus"), (1, "Mercury")]),
        # the list swaps the body's names: before, this answered with the wrong columns
        (f"SELECT name, id FROM {P} WHERE id < 3", "id, name", "SELECT id, name FROM {} ORDER BY name", ["id", "name"], [("Mercury", 1), ("Venus", 2)]),
        # two outputs over one source column
        (f"SELECT id AS a, id AS b FROM {P} WHERE id < 3", "x, y", "SELECT x, y FROM {} WHERE y > 1", ["x", "y"], [(2, 2)]),
        # the body's clauses still read the body's names
        (f"SELECT id FROM {P} ORDER BY name LIMIT 2", "x", "SELECT t.x FROM {} ORDER BY t.x", ["x"], [(3,), (5,)]),
        (f"SELECT COUNT(*), number_of_moons FROM {P} GROUP BY number_of_moons HAVING COUNT(*) > 1", "n, m", "SELECT n, m FROM {}", ["n", "m"], [(2, 0)]),
        (f"SELECT id, ROW_NUMBER() OVER (ORDER BY id DESC) FROM {P}", "x, r", "SELECT x, r FROM {} WHERE r = 1", ["x", "r"], [(9, 1)]),
        (f"SELECT id FROM {P} WHERE id < 3 UNION ALL SELECT id FROM {P} WHERE id < 2", "x", "SELECT x FROM {} ORDER BY x", ["x"], [(1,), (1,), (2,)]),
        (f"(SELECT id FROM {P}) ORDER BY id DESC LIMIT 2", "x", "SELECT x FROM {} ORDER BY x", ["x"], [(8,), (9,)]),
    ],
)
def test_the_column_list_renames_the_outputs(body, columns, outer, names, expected):
    for sql in both_forms(body, columns, outer):
        assert run(sql) == (names, expected), sql


@pytest.mark.parametrize(
    "sql,expected",
    [
        (f"SELECT a.x, b.y FROM (SELECT id FROM {P} WHERE id < 4) AS a(x) INNER JOIN (SELECT id FROM {P} WHERE id > 2) AS b(y) ON a.x = b.y", [(3, 3)]),
        (f"SELECT p.id, s.k FROM {P} AS p LEFT JOIN (SELECT id FROM {P} WHERE id = 1) AS s(k) ON p.id = s.k WHERE p.id < 3 ORDER BY p.id", [(1, 1), (2, None)]),
        (f"SELECT z FROM (SELECT x FROM (SELECT id FROM {P} WHERE id < 3) AS i(x)) AS o(z) ORDER BY z", [(1,), (2,)]),
    ],
)
def test_joined_and_nested(sql, expected):
    assert run(sql)[1] == expected


@pytest.mark.parametrize(
    "body,columns,outer,error,match",
    [
        (f"SELECT id FROM {P}", "x", "SELECT id FROM {}", ColumnNotFoundError, "id"),
        (f"SELECT id FROM {P}", "x, y", "SELECT x FROM {}", UnsupportedSyntaxError, "2 column alias"),
        (f"SELECT id, name FROM {P}", "x", "SELECT x FROM {}", UnsupportedSyntaxError, "1 column alias"),
        (f"SELECT * FROM {P}", "x", "SELECT x FROM {}", UnsupportedSyntaxError, "wildcard"),
        (f"SELECT id, name FROM {P}", "x, x", "SELECT x FROM {}", AmbiguousIdentifierError, "x"),
    ],
)
def test_lists_that_cannot_apply_are_refused(body, columns, outer, error, match):
    for sql in both_forms(body, columns, outer):
        with pytest.raises(error, match=match):
            run(sql)


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
