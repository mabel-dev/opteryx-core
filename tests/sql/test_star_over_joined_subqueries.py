# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
`SELECT *` over a join qualifies the names its relations share. It did so for tables and
refused the query when they were subqueries, taking their columns for a USING join's.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx
from opteryx.exceptions import AmbiguousIdentifierError

P = "(SELECT id, name FROM $planets WHERE id < 4) AS p"  # 1 Mercury, 2 Venus, 3 Earth
Q = "(SELECT id, name AS nm FROM $planets WHERE id < 3) AS q"
N = "(SELECT id, name FROM $planets WHERE id < 3) AS n"
J = f"{P} INNER JOIN {Q} ON p.id = q.id"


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
        (f"SELECT * FROM {J} ORDER BY q.id DESC", ["p.id", "name", "q.id", "nm"], [(2, "Venus", 2, "Venus"), (1, "Mercury", 1, "Mercury")]),
        (f"SELECT * FROM {P} LEFT JOIN {Q} ON p.id = q.id WHERE p.id > 1 ORDER BY 1", ["p.id", "name", "q.id", "nm"], [(2, "Venus", 2, "Venus"), (3, "Earth", None, None)]),
        (f"SELECT * EXCEPT (nm) FROM {J} ORDER BY p.id", ["p.id", "name", "q.id"], [(1, "Mercury", 1), (2, "Venus", 2)]),
        (f"SELECT DISTINCT * FROM {J} ORDER BY nm", ["p.id", "name", "q.id", "nm"], [(1, "Mercury", 1, "Mercury"), (2, "Venus", 2, "Venus")]),
        # the merged column of a USING join is neither side's
        (f"SELECT * FROM {P} INNER JOIN {N} USING (id) ORDER BY id", ["p.name", "n.name", "id"], [("Mercury", "Mercury", 1), ("Venus", "Venus", 2)]),
        (f"SELECT * FROM {P} INNER JOIN {Q} USING (id) ORDER BY id", ["name", "nm", "id"], [("Mercury", "Mercury", 1), ("Venus", "Venus", 2)]),
        # an alias also used inside the other subquery
        ("SELECT * FROM (SELECT p.id FROM $planets AS p WHERE id < 2) AS o INNER JOIN (SELECT id FROM $planets) AS p ON o.id = p.id", ["o.id", "p.id"], [(1, 1)]),
        # both sides are qualified when only one is a subquery
        ("SELECT * EXCEPT (name) FROM (SELECT id FROM $planets WHERE id < 2) AS p INNER JOIN (VALUES (1, 'x')) AS v(id, name) ON p.id = v.id", ["p.id", "v.id"], [(1, 1)]),
        ("WITH c AS (SELECT id FROM $planets WHERE id < 2) SELECT * FROM c INNER JOIN (SELECT id FROM $planets) AS s ON c.id = s.id", ["c.id", "s.id"], [(1, 1)]),
        ("SELECT * FROM (VALUES (1)) AS t(x) CROSS JOIN (VALUES (2)) AS u(x)", ["t.x", "u.x"], [(1, 2)]),
    ],
)
def test_shared_names_are_qualified(sql, names, expected):
    assert run(sql) == (names, expected)


def test_subquery_joined_to_a_table_qualifies_both_sides():
    names, _ = run(f"SELECT * FROM {P} INNER JOIN $planets AS b ON p.id = b.id")
    assert names[:4] == ["p.id", "p.name", "b.id", "b.name"]


@pytest.mark.parametrize(
    "sql",
    [
        # inside a subquery the qualifier is lost, so `id` would mean either column
        f"SELECT id FROM (SELECT * FROM {J}) AS s",
        f"WITH s AS (SELECT * FROM {J}) SELECT id FROM s",
        # no name was written that could qualify them
        "SELECT * FROM (SELECT id FROM $planets) CROSS JOIN (SELECT id FROM $planets)",
    ],
)
def test_still_refused(sql):
    with pytest.raises(AmbiguousIdentifierError, match="id"):
        run(sql)


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
