# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
`SELECT t.* EXCEPT (id)`: the EXCEPT list was ignored and the excluded column was returned.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx
from opteryx.exceptions import ColumnNotFoundError
from opteryx.exceptions import UnsupportedSyntaxError

P = "(SELECT id, name FROM $planets WHERE id < 4) AS p"  # 1 Mercury, 2 Venus, 3 Earth
Q = "(SELECT id, name AS nm FROM $planets WHERE id < 3) AS q"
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
        (f"SELECT p.* EXCEPT (id) FROM {P} ORDER BY name", ["name"], [("Earth",), ("Mercury",), ("Venus",)]),
        # names fold case, for `*` as well
        (f"SELECT P.* EXCEPT (ID) FROM {P} ORDER BY name", ["name"], [("Earth",), ("Mercury",), ("Venus",)]),
        (f"SELECT * EXCEPT (ID) FROM {P} ORDER BY name", ["name"], [("Earth",), ("Mercury",), ("Venus",)]),
        # it applies to that relation's columns only
        (f"SELECT p.* EXCEPT (id), q.id FROM {J} ORDER BY q.id", ["name", "id"], [("Mercury", 1), ("Venus", 2)]),
        # an excluded column can still be named: returned, filtered on, sorted by
        (f"SELECT p.* EXCEPT (id), id AS z FROM {P} ORDER BY z", ["name", "z"], [("Mercury", 1), ("Venus", 2), ("Earth", 3)]),
        (f"SELECT p.* EXCEPT (id) FROM {P} WHERE id = 2", ["name"], [("Venus",)]),
        (f"SELECT p.* EXCEPT (id) FROM {P} ORDER BY id DESC", ["name"], [("Earth",), ("Venus",), ("Mercury",)]),
        (f"SELECT p.* EXCEPT (id) FROM {P} ORDER BY p.id DESC", ["name"], [("Earth",), ("Venus",), ("Mercury",)]),
        (f"SELECT p.* EXCEPT (id) FROM {J} ORDER BY nm DESC", ["name"], [("Venus",), ("Mercury",)]),
        # and does not leak out of a subquery or CTE it was sorted by in
        (f"SELECT * FROM (SELECT p.* EXCEPT (id) FROM {P} ORDER BY id DESC LIMIT 2) AS s ORDER BY name", ["name"], [("Earth",), ("Venus",)]),
        (f"WITH c AS (SELECT p.* EXCEPT (id) FROM {P} ORDER BY id DESC LIMIT 2) SELECT a.*, b.name AS n FROM c AS a INNER JOIN c AS b ON a.name = b.name ORDER BY n",
         ["name", "n"], [("Earth", "Earth"), ("Venus", "Venus")]),
        # positions and set operations count what is left
        (f"SELECT p.* EXCEPT (id) FROM {P} ORDER BY 1 DESC", ["name"], [("Venus",), ("Mercury",), ("Earth",)]),
        (f"SELECT p.* EXCEPT (id) FROM {P} WHERE id > 2 UNION ALL SELECT name FROM $planets WHERE id = 9 ORDER BY name", ["name"], [("Earth",), ("Pluto",)]),
    ],
)
def test_excluded_columns_are_not_returned(sql, names, expected):
    assert run(sql) == (names, expected)


@pytest.mark.parametrize(
    "sql,names,expected",
    [
        (f"SELECT * EXCEPT (id) FROM {P} ORDER BY LENGTH(name) DESC, name", ["name"], [("Mercury",), ("Earth",), ("Venus",)]),
        (f"SELECT * EXCEPT (id) FROM {P} ORDER BY LENGTH(p.name), p.name LIMIT 2", ["name"], [("Earth",), ("Venus",)]),
        (f"SELECT * EXCEPT (name) FROM {P} ORDER BY id * -1", ["id"], [(3,), (2,), (1,)]),
        ("SELECT * EXCEPT (id) FROM (SELECT id, id + 1 AS z FROM $planets WHERE id < 4) AS s ORDER BY z * -1", ["z"], [(4,), (3,), (2,)]),
        (f"SELECT * FROM (SELECT * EXCEPT (id) FROM {P} ORDER BY LENGTH(name) DESC LIMIT 1) AS s", ["name"], [("Mercury",)]),
        (f"WITH c AS (SELECT * EXCEPT (id) FROM {P} ORDER BY LENGTH(name) DESC LIMIT 1) SELECT * FROM c", ["name"], [("Mercury",)]),
        (f"SELECT name FROM $planets WHERE id = 9 UNION ALL (SELECT * EXCEPT (id) FROM {P} ORDER BY LENGTH(name) DESC LIMIT 1) ORDER BY name", ["name"], [("Mercury",), ("Pluto",)]),
    ],
)
def test_star_except_ordered_by_an_expression(sql, names, expected):
    """The expression sorts the rows and is not returned with them."""
    assert run(sql) == (names, expected)


R = "(SELECT id, id * 10 AS k FROM $planets WHERE id < 3) AS r"
S = "(SELECT id AS sid, name AS nm FROM $planets WHERE id < 3) AS s"


@pytest.mark.parametrize("excepted", [("id",), ("name",), ("id", "name")])
@pytest.mark.parametrize(
    "relations",
    [
        f"{P} INNER JOIN {S} ON p.id = s.sid",
        f"{P} LEFT JOIN {S} ON p.id = s.sid",
        f"{P} CROSS JOIN {S}",
        f"{P} INNER JOIN {R} USING (id)",
        f"{P} FULL OUTER JOIN {R} USING (id)",
        f"{P} NATURAL JOIN {R}",
        "$planets AS a INNER JOIN $planets AS b ON a.id = b.id",
        "$planets AS a INNER JOIN $planets AS b ON a.id = b.id INNER JOIN $planets AS c ON b.id = c.id",
    ],
)
def test_star_except_over_a_join_is_star_without_those_names(relations, excepted):
    """Every relation loses the name, and the rest keep the order `*` gives them."""
    all_names, all_rows = run(f"SELECT * FROM {relations}")
    bare = [name.rsplit(".", 1)[-1] for name in all_names]
    kept = [i for i, name in enumerate(bare) if name not in excepted]

    names, rows = run(f"SELECT * EXCEPT ({', '.join(excepted)}) FROM {relations}")
    assert [name.rsplit(".", 1)[-1] for name in names] == [bare[i] for i in kept]
    assert sorted(map(repr, rows)) == sorted(repr(tuple(row[i] for i in kept)) for row in all_rows)


@pytest.mark.parametrize(
    "sql,names,expected",
    [
        (f"SELECT * EXCEPT (id) FROM {J} ORDER BY nm DESC", ["name", "nm"], [("Venus", "Venus"), ("Mercury", "Mercury")]),
        (f"SELECT * EXCEPT (id, nm) FROM {J} ORDER BY LENGTH(name)", ["name"], [("Venus",), ("Mercury",)]),
        (f"SELECT * FROM (SELECT * EXCEPT (id) FROM {J}) AS s ORDER BY nm", ["name", "nm"], [("Mercury", "Mercury"), ("Venus", "Venus")]),
        (f"SELECT * EXCEPT (id) FROM {P} QUALIFY ROW_NUMBER() OVER (ORDER BY id) <= 2 ORDER BY LENGTH(name)", ["name"], [("Venus",), ("Mercury",)]),
        (f"SELECT * EXCEPT (id) FROM {J} QUALIFY ROW_NUMBER() OVER (ORDER BY nm DESC) = 1", ["name", "nm"], [("Venus", "Venus")]),
    ],
)
def test_star_except_over_joins_and_qualify(sql, names, expected):
    assert run(sql) == (names, expected)


def test_on_a_table():
    everything = run("SELECT * FROM $planets")[0]
    names, _ = run("SELECT p.* EXCEPT (id, mass) FROM $planets AS p")
    assert names == [name for name in everything if name not in ("id", "mass")]


@pytest.mark.parametrize(
    "sql,error,match",
    [
        (f"SELECT p.* EXCEPT (nope) FROM {P}", ColumnNotFoundError, "'nope'"),
        (f"SELECT p.* EXCEPT (nope, nada) FROM {P}", ColumnNotFoundError, "'nada', 'nope'"),
        (f"SELECT * EXCEPT (id, nope) FROM {J}", ColumnNotFoundError, "'nope'"),
        (f"SELECT p.* EXCEPT (nm) FROM {J}", ColumnNotFoundError, "'nm'"),
        (f"SELECT id FROM (SELECT p.* EXCEPT (id) FROM {P}) AS s", ColumnNotFoundError, "id"),
        (f"SELECT p.* EXCEPT (id, name) FROM {P}", UnsupportedSyntaxError, "removes every column"),
        (f"SELECT * EXCEPT (id, name) FROM {P}", UnsupportedSyntaxError, "removes every column"),
        (f"SELECT * EXCEPT (id) FROM {P} ORDER BY ID", UnsupportedSyntaxError, "excluded by"),
        (f"SELECT * EXCEPT (id) FROM {P} ORDER BY id + 1", UnsupportedSyntaxError, "excluded by"),
        (f"SELECT DISTINCT * EXCEPT (id) FROM {P} ORDER BY LENGTH(name)", UnsupportedSyntaxError, "SELECT DISTINCT"),
        (f"SELECT DISTINCT p.* EXCEPT (id) FROM {P} ORDER BY id", UnsupportedSyntaxError, "SELECT DISTINCT"),
    ],
)
def test_refused(sql, error, match):
    with pytest.raises(error, match=match):
        run(sql)


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
