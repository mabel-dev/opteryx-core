"""Four queries Opteryx got wrong or refused, found by comparing LLM-written SQL
against DuckDB: framed AVG over DECIMAL ignored the scale, NULLIF over a window
crashed, ORDER BY mistook `b.x` for the selected `a.x`, and a window inside a CTE
lost its relation or collided with a source column of its alias's name.

Also the three found while fixing those: a bare column name over a GROUP BY bound to
the one relation the grouping kept, QUALIFY could not name a window's alias, and a
window over VALUES was refused.
"""

import os
import sys
from decimal import Decimal

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx
from opteryx.exceptions import AmbiguousIdentifierError
from opteryx.exceptions import IncompatibleTypesError


def _rows(sql):
    return [
        tuple(morsel[i])
        for morsel in opteryx.session().execute_to_morsels(sql)
        for i in range(len(morsel))
    ]


# (id, grp, s) = (1, 1, ..), (2, 1, ..), (3, 2, ..), (4, 2, ..)
ROWS = "SELECT id, CASE WHEN id <= 2 THEN 1 ELSE 2 END AS grp, name AS s FROM $planets WHERE id <= 4"
T = f"({ROWS}) AS t"


@pytest.mark.parametrize("precision", [12, 30])
@pytest.mark.parametrize(
    "over,expected",
    [
        ("ORDER BY id", [0.5, 1.0, 1.5, 2.0]),
        ("ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING", [1.0, 1.5, 2.5, 3.0]),
    ],
)
def test_framed_avg_of_a_decimal_keeps_its_scale(precision, over, expected):
    sql = (
        f"SELECT id, AVG(d) OVER ({over}) FROM (SELECT id, "
        f"CAST(CAST(id - 0.5 AS VARCHAR) AS DECIMAL({precision}, 3)) AS d FROM {T}) AS p ORDER BY id"
    )
    assert [row[1] for row in _rows(sql)] == expected


@pytest.mark.parametrize(
    "expression,expected",
    [
        ("NULLIF(COUNT(id) OVER (), 0)", 4),
        ("NULLIF(COUNT(id) OVER (), 4)", None),
        ("SUM(id) OVER () / NULLIF(COUNT(id) OVER (), 0)", 2.5),
        ("COUNT(id) OVER () BETWEEN 1 AND 10", True),
    ],
)
def test_a_window_a_rewrite_uses_twice(expression, expected):
    assert _rows(f"SELECT {expression} FROM {T}") == [(expected,)] * 4


@pytest.mark.parametrize(
    "select",
    ["a.id", "a.id AS grp"],
)
def test_order_by_the_other_relations_column_of_a_selected_name(select):
    sql = (
        f"WITH c AS (SELECT * FROM {T}) SELECT {select} FROM c AS a "
        "JOIN c AS b ON a.grp = b.grp AND a.id <> b.id ORDER BY b.id, a.grp"
    )
    assert _rows(sql) == [(2,), (1,), (4,), (3,)]


@pytest.mark.parametrize("alias", ["total", "s"])  # `s` is also a column of T
@pytest.mark.parametrize(
    "window,expected",
    [
        ("SUM(a.id) OVER (ORDER BY a.grp)", [3, 3, 10, 10]),
        ("SUM(a.id) OVER (PARTITION BY a.grp)", [3, 3, 7, 7]),
        ("SUM(a.id) OVER ()", [10, 10, 10, 10]),
        ("LAG(a.id) OVER (ORDER BY a.id)", [None, 1, 2, 3]),
        ("ROW_NUMBER() OVER (ORDER BY a.id)", [1, 2, 3, 4]),
    ],
)
def test_a_window_inside_a_cte(window, expected, alias):
    sql = (
        f"WITH r AS (SELECT a.id, {window} AS {alias} FROM ({ROWS}) AS a) "
        f"SELECT r.id, r.{alias} FROM r ORDER BY r.id"
    )
    assert [row[1] for row in _rows(sql)] == expected


JOINED = f"FROM ({ROWS}) AS a JOIN ({ROWS}) AS b ON a.grp = b.grp"


@pytest.mark.parametrize(
    "sql",
    [
        f"SELECT grp, COUNT(*) {JOINED} GROUP BY a.grp",
        f"SELECT a.grp, COUNT(*) {JOINED} GROUP BY a.grp HAVING grp > 0",
        f"SELECT a.grp AS x, COUNT(*) {JOINED} GROUP BY a.grp ORDER BY grp",
        f"SELECT grp, SUM(COUNT(*)) OVER () {JOINED} GROUP BY a.grp",
        f"SELECT a.grp, SUM(COUNT(*)) OVER (ORDER BY grp) {JOINED} GROUP BY a.grp",
    ],
)
def test_a_bare_name_two_relations_hold_is_ambiguous_over_a_group_by(sql):
    with pytest.raises(AmbiguousIdentifierError):
        _rows(sql)


@pytest.mark.parametrize(
    "sql",
    [
        f"SELECT a.grp, COUNT(*) {JOINED} GROUP BY a.grp ORDER BY grp",
        f"SELECT a.grp AS grp, COUNT(*) {JOINED} GROUP BY a.grp HAVING COUNT(*) > 1 ORDER BY grp",
        f"SELECT grp, COUNT(*) FROM ({ROWS}) AS a JOIN ({ROWS}) AS b USING (grp) "
        "GROUP BY a.grp ORDER BY grp",
    ],
)
def test_a_bare_name_with_one_meaning_over_a_group_by(sql):
    assert _rows(sql) == [(1, 4), (2, 4)]


@pytest.mark.parametrize(
    "select,qualify,expected",
    [
        ("SUM(id) OVER (PARTITION BY grp) AS total", "total > 3", [3, 4]),
        ("SUM(id) OVER () + 1 AS total", "total > 0 AND id > 3", [4]),
        ("ROW_NUMBER() OVER (PARTITION BY grp ORDER BY id) AS n", "n = 1", [1, 3]),
        ("id + 1 AS y, COUNT(*) OVER () AS n", "y > 3 AND n > 1", [3, 4]),
    ],
)
def test_qualify_on_a_select_alias(select, qualify, expected):
    sql = f"SELECT id, {select} FROM {T} QUALIFY {qualify} ORDER BY id"
    assert [row[0] for row in _rows(sql)] == expected


def test_qualify_reads_a_column_before_an_alias_of_its_name():
    with pytest.raises(IncompatibleTypesError):  # `s` is the VARCHAR column, as in DuckDB
        _rows(f"SELECT id, SUM(id) OVER () AS s FROM {T} QUALIFY s > 1")


VALUES = "(VALUES (1), (2), (3)) AS v (x)"


@pytest.mark.parametrize(
    "window,relation,expected",
    [
        ("SUM(x) OVER (ORDER BY x)", VALUES, [1, 3, 6]),
        ("COUNT(*) OVER ()", VALUES, [3, 3, 3]),
        ("ROW_NUMBER() OVER (ORDER BY x DESC)", VALUES, [3, 2, 1]),
        ("AVG(x) OVER ()", "GENERATE_SERIES(1, 3) AS x", [2.0, 2.0, 2.0]),
    ],
)
def test_a_window_over_a_function_relation(window, relation, expected):
    assert [row[1] for row in _rows(f"SELECT x, {window} FROM {relation} ORDER BY x")] == expected


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-q"])
