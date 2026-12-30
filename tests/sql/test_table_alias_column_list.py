# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
`FROM t AS p(a, b)`: the column list on a table's alias was ignored, so the table's own names
were returned and the declared ones could not be found.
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
NAMES = [f"c{i}" for i in range(1, 21)]  # $planets has 20 columns: c1 is id, c2 name, c20 number_of_moons
L = ", ".join(NAMES)
C = "WITH c AS (SELECT id, name FROM $planets WHERE id < 3)"


def run(sql):
    """(column names, rows in the order delivered)"""
    names, collected = None, []
    for morsel in opteryx.session().execute_to_morsels(sql):
        names = [name.decode() for name in morsel.column_names]
        collected.extend(zip(*[morsel.column(name).to_pylist() for name in morsel.column_names]))
    return names, collected


@pytest.mark.parametrize("star", ["*", "p.*"])
@pytest.mark.parametrize("alias", ["AS p", "p"])
def test_a_wildcard_returns_the_declared_names(star, alias):
    names, renamed = run(f"SELECT {star} FROM {P} {alias}({L}) ORDER BY p.c1")
    assert names == NAMES
    assert renamed == run(f"SELECT * FROM {P} ORDER BY id")[1]


@pytest.mark.parametrize(
    "sql,names,expected",
    [
        (f"SELECT c1, p.c2 FROM {P} AS p({L}) WHERE c1 < 3 ORDER BY p.c1 DESC", ["c1", "c2"], [(2, "Venus"), (1, "Mercury")]),
        (f"SELECT c20, COUNT(*) AS n FROM {P} AS p({L}) GROUP BY c20 ORDER BY c20 LIMIT 2", ["c20", "n"], [(0, 2), (1, 1)]),
        # joined to itself, one side renamed or both
        (f"SELECT a.c2, b.name FROM {P} AS a({L}) INNER JOIN {P} AS b ON a.c1 = b.id WHERE b.id < 3 ORDER BY b.id",
         ["c2", "name"], [("Mercury", "Mercury"), ("Venus", "Venus")]),
        (f"SELECT a.c1 AS x, b.c2 AS y FROM {P} AS a({L}) INNER JOIN {P} AS b({L}) ON a.c1 = b.c20 ORDER BY x LIMIT 2",
         ["x", "y"], [(1, "Earth"), (2, "Mars")]),
        # subqueries
        (f"SELECT id FROM {P} WHERE id IN (SELECT c1 FROM {P} AS p({L}) WHERE c1 > 7) ORDER BY id", ["id"], [(8,), (9,)]),
        (f"SELECT id FROM {P} AS o WHERE EXISTS (SELECT 1 FROM {P} AS p({L}) WHERE p.c1 = o.id AND p.c1 < 3) ORDER BY id", ["id"], [(1,), (2,)]),
        # a reference to a CTE is a table reference too, once or several times
        (f"{C} SELECT y, x FROM c AS t(x, y) ORDER BY x", ["y", "x"], [("Mercury", 1), ("Venus", 2)]),
        (f"{C} SELECT s.x, t.n FROM c AS s(x, y) INNER JOIN c AS t(m, n) ON s.x = t.m ORDER BY s.x", ["x", "n"], [(1, "Mercury"), (2, "Venus")]),
        # the list swaps the names
        (f"{C} SELECT id, name FROM c AS t(name, id) ORDER BY name", ["id", "name"], [("Mercury", 1), ("Venus", 2)]),
    ],
)
def test_the_column_list_renames_the_table(sql, names, expected):
    assert run(sql) == (names, expected)


@pytest.mark.parametrize(
    "sql,error,match",
    [
        (f"SELECT id FROM {P} AS p({L})", ColumnNotFoundError, "id"),
        (f"SELECT a FROM {P} AS p(a)", UnsupportedSyntaxError, "1 column alias.*20 column"),
        (f"{C} SELECT x FROM c AS t(x, y, z)", UnsupportedSyntaxError, "3 column alias.*2 column"),
        (f"{C} SELECT x FROM c AS t(x, x)", AmbiguousIdentifierError, "x"),
        # a write names the target's own columns
        ("DELETE FROM a.b AS n(x) WHERE x = 1", UnsupportedSyntaxError, "written to"),
        ("UPDATE a.b AS n(x) SET x = 1", UnsupportedSyntaxError, "written to"),
        (f"MERGE INTO a.b AS n(x) USING {P} AS q ON n.x = q.id WHEN MATCHED THEN DELETE", UnsupportedSyntaxError, "written to"),
    ],
)
def test_lists_that_cannot_apply_are_refused(sql, error, match):
    with pytest.raises(error, match=match):
        run(sql)


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
