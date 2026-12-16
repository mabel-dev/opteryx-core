"""A set operation whose FIRST leg names one source column twice (KAN-49), and a view
or CTE over INTERSECT/EXCEPT keeping its aliases.

`SELECT p.name AS asset, ..., p.name AS found_on` binds both outputs to one column:
in a plain SELECT that is one column named twice. A UNION's output columns are its
first leg's, so the two positions shared one identity, and identity is the engine's
column key. Rows from a later leg, where the positions hold DIFFERENT columns
(`s.name AS asset, ..., p.name AS found_on`), came back with `found_on` equal to
`asset` through a view or a CTE, and a derived table (`FROM (...) AS s`) dropped
`found_on` altogether. The query run bare was right.

Every form asserts the VALUES, not the row count: the bug never changed the count.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import opteryx
from opteryx.connectors import register_workspace
from opteryx.connectors.local_store_connector import LocalStoreConnector
from opteryx.exceptions import IncompatibleTypesError

_OWNER_POLICY = [{"pattern": "*", "role": "owner"}]

_BODY = """
SELECT p.name AS asset, p.id AS k, p.name AS found_on
FROM testdata.planets AS p WHERE p.id < 3
{op}
SELECT s.name AS asset, p.id AS k, p.name AS found_on
FROM testdata.satellites AS s INNER JOIN testdata.planets AS p ON p.id = s.planetId
WHERE s.id < 3
"""

# (asset, k, found_on): the satellites' `found_on` is their PLANET, not themselves.
_EXPECTED = [
    ("Mercury", 1, "Mercury"),
    ("Moon", 3, "Earth"),
    ("Phobos", 4, "Mars"),
    ("Venus", 2, "Venus"),
]


def _session():
    return opteryx.session(user="alice", access_policies=_OWNER_POLICY)


def _rows(sql):
    out = []
    for morsel in _session().execute_to_morsels(sql):
        out.extend(tuple(row.values()) for row in morsel.to_arrow().to_pylist())
    return sorted(out)


@pytest.fixture(scope="module")
def store(tmp_path_factory):
    register_workspace(
        "ws_setop", LocalStoreConnector, store_root=str(tmp_path_factory.mktemp("setop"))
    )
    for op, name in (("UNION ALL", "union_all_v"), ("UNION", "union_v")):
        for _ in _session().execute_to_morsels(
            f"CREATE VIEW ws_setop.{name} AS {_BODY.format(op=op)}"
        ):
            pass


@pytest.mark.parametrize("op", ["UNION ALL", "UNION"])
@pytest.mark.parametrize(
    "wrap",
    [
        "{body}",
        "SELECT * FROM ({body}) AS s",
        "WITH w AS ({body}) SELECT * FROM w",
    ],
    ids=["bare", "derived_table", "cte"],
)
def test_every_column_keeps_its_own_values(op, wrap):
    assert _rows(wrap.format(body=_BODY.format(op=op))) == _EXPECTED


@pytest.mark.parametrize("op", ["UNION ALL", "UNION"])
@pytest.mark.parametrize(
    "wrap",
    [
        "SELECT asset, found_on FROM ({body}) AS s",
        "WITH w AS ({body}) SELECT asset, found_on FROM w",
    ],
    ids=["derived_table", "cte"],
)
def test_naming_the_repeated_column_reads_its_own_values(op, wrap):
    expected = sorted((asset, found_on) for asset, _, found_on in _EXPECTED)
    assert _rows(wrap.format(body=_BODY.format(op=op))) == expected


@pytest.mark.parametrize("view", ["union_all_v", "union_v"])
def test_view(store, view):
    assert _rows(f"SELECT * FROM ws_setop.{view}") == _EXPECTED
    expected = sorted((asset, found_on) for asset, _, found_on in _EXPECTED)
    assert _rows(f"SELECT asset, found_on FROM ws_setop.{view}") == expected


def test_repeated_column_whose_type_the_union_coerces():
    """The repeat in the first leg is INT64; the second leg's column at that position is
    FLOAT64, so the union also retypes it. Both settle on their own column."""
    sql = """
    SELECT * FROM (
        SELECT id AS a, id AS b FROM testdata.planets WHERE id < 3
        UNION ALL
        SELECT id AS a, CAST(gravity AS FLOAT64) AS b FROM testdata.planets WHERE id < 3
    ) AS s
    """
    assert _rows(sql) == [(1, 1.0), (1, 3.7), (2, 2.0), (2, 8.9)]


# A view or CTE over INTERSECT/EXCEPT exposed the underlying column NAMES (`name`, `id`)
# instead of the projection's aliases, with or without a repeated column: the boundary
# took a wildcard because the relation resolver did not read a projection off these
# two set operations. The inline derived table was always right.
#
# The ALL forms also refused the repeated column outright: their plan rewrite
# (intersect_except_all_to_window_join) keyed everything on the left leg's column
# NAMES, so `name` appeared twice in the Project it inserts.
_LEFT = "SELECT name AS n, id AS k, name AS m FROM testdata.planets WHERE id < 3"
_RIGHT = {
    "INTERSECT": "SELECT name, id, name AS m FROM testdata.planets",
    "EXCEPT": "SELECT name, id, name AS m FROM testdata.satellites",
}


def _setop_body(op, all_):
    return f"{_LEFT} {op}{all_} {_RIGHT[op]}"


def _setop_expected(*names):
    rows = [{"n": "Mercury", "k": 1, "m": "Mercury"}, {"n": "Venus", "k": 2, "m": "Venus"}]
    names = names or ("n", "k", "m")
    return [tuple(row[c] for c in names) for row in rows]


@pytest.mark.parametrize("all_", ["", " ALL"], ids=["distinct", "all"])
@pytest.mark.parametrize("op", ["INTERSECT", "EXCEPT"])
@pytest.mark.parametrize(
    "wrap",
    [
        "{body}",
        "SELECT * FROM ({body}) AS s",
        "WITH w AS ({body}) SELECT * FROM w",
    ],
    ids=["bare", "derived_table", "cte"],
)
def test_intersect_except_keep_their_aliases(op, all_, wrap):
    assert _rows(wrap.format(body=_setop_body(op, all_))) == _setop_expected()


@pytest.mark.parametrize("all_", ["", " ALL"], ids=["distinct", "all"])
@pytest.mark.parametrize("op", ["INTERSECT", "EXCEPT"])
def test_intersect_except_cte_names_its_aliases(op, all_):
    sql = f"WITH w AS ({_setop_body(op, all_)}) SELECT n, k FROM w"
    assert _rows(sql) == _setop_expected("n", "k")


@pytest.mark.parametrize("all_", ["", " ALL"], ids=["distinct", "all"])
@pytest.mark.parametrize("op", ["INTERSECT", "EXCEPT"])
def test_intersect_except_view(store, op, all_):
    name = f"{op.lower()}{'_all' if all_ else ''}_v"
    for _ in _session().execute_to_morsels(
        f"CREATE OR REPLACE VIEW ws_setop.{name} AS {_setop_body(op, all_)}"
    ):
        pass
    assert _rows(f"SELECT * FROM ws_setop.{name}") == _setop_expected()
    assert _rows(f"SELECT n, k FROM ws_setop.{name}") == _setop_expected("n", "k")


@pytest.mark.parametrize("all_", ["", " ALL"], ids=["distinct", "all"])
def test_intersect_except_pair_legs_by_position(all_):
    """Column i of the left leg against column i of the right, whatever they are
    called. The ALL forms used to pair them by the LEFT leg's names."""
    assert _rows(
        f"SELECT id FROM testdata.planets INTERSECT{all_} SELECT planetId FROM testdata.satellites"
    ) == [(3,), (4,), (5,), (6,), (7,), (8,), (9,)]
    # name-vs-id is a type mismatch by position; by name it matched every row
    with pytest.raises(IncompatibleTypesError):
        _rows(
            f"SELECT name, id FROM testdata.planets INTERSECT{all_} SELECT id, name FROM testdata.planets"
        )


def test_except_all_counts_with_a_repeated_column():
    """EXCEPT ALL keeps count(left) - count(right) copies of each row. Satellites per
    planet: 3:1, 4:2, 5:67, 6:61, 7:27, 8:14, 9:5; each planet appears once."""
    got = _rows(
        "SELECT planetId AS a, planetId AS b FROM testdata.satellites "
        "EXCEPT ALL SELECT id, id AS b FROM testdata.planets"
    )
    expected = {4: 1, 5: 66, 6: 60, 7: 26, 8: 13, 9: 4}
    assert got == sorted((p, p) for p, n in expected.items() for _ in range(n))


def test_intersect_all_counts_with_a_repeated_column():
    """INTERSECT ALL keeps min(count(left), count(right)) copies of each row."""
    got = _rows(
        "SELECT planetId AS a, planetId AS b FROM testdata.satellites "
        "INTERSECT ALL SELECT planetId, planetId AS b FROM testdata.satellites WHERE id <= 70"
    )
    expected = {3: 1, 4: 2, 5: 67}
    assert got == sorted((p, p) for p, n in expected.items() for _ in range(n))


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
