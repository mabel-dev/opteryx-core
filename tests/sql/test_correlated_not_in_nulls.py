"""A correlated `NOT IN` judges NULLs per outer row, against that row's own group.

The join applied them to the whole subquery, so one NULL anywhere emptied the result.
Found by a fuzz trial against DuckDB.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx


def _nullable(expression, every):
    return f"CASE WHEN g % {every} = 0 THEN NULL ELSE {expression} END"


def _outer_rows():
    return [
        (g, None if g % 9 == 0 else g % 60, None if g % 13 == 0 else g % 17) for g in range(1, 601)
    ]


def _inner_rows(count):
    # Each group holds only a few values, and only groups below 25 hold a NULL, so
    # every verdict is still represented when the groups are full.
    return [
        (
            g,
            None if g % 7 == 0 else g % 50,
            None if g % 101 == 0 and g % 50 < 25 else g % 50 % 11 + g % 3,
        )
        for g in range(1, count + 1)
    ]


OUTER = (
    f"(SELECT g AS id, {_nullable('g % 60', 9)} AS c, {_nullable('g % 17', 13)} AS x "
    "FROM GENERATE_SERIES(1, 600) AS g) AS o"
)


def _inner(count):
    return (
        f"(SELECT g AS id, {_nullable('g % 50', 7)} AS c, "
        "CASE WHEN g % 101 = 0 AND g % 50 < 25 THEN NULL ELSE g % 50 % 11 + g % 3 END AS y "
        f"FROM GENERATE_SERIES(1, {count}) AS g) AS i"
    )


def _not_in(x, values):
    """SQL's three-valued `x NOT IN (values)` is TRUE."""
    return not values or (x is not None and x not in values and None not in values)


def _ids(sql):
    return sorted(m[i][0] for m in opteryx.session().execute_to_morsels(sql) for i in range(len(m)))


# 200,000 rows is past kRadixMinBuildRows, so it takes the radix probe.
@pytest.mark.parametrize("count", [0, 5, 400, 200_000])
def test_equality_correlation(count):
    groups = {}
    for _, c, y in _inner_rows(count):
        if c is not None:
            groups.setdefault(c, set()).add(y)
    expected = [o for o, c, x in _outer_rows() if _not_in(x, groups.get(c, set()))]
    sql = f"SELECT o.id FROM {OUTER} WHERE o.x NOT IN (SELECT i.y FROM {_inner(count)} WHERE i.c = o.c)"
    assert _ids(sql) == expected


@pytest.mark.parametrize(
    "predicate, matches",
    [
        ("i.c = o.c AND i.id < o.id", lambda o, c, i, d: c == d and c is not None and i < o),
        ("i.c < o.c", lambda o, c, i, d: c is not None and d is not None and d < c),
    ],
)
def test_non_equality_correlation(predicate, matches):
    inner = _inner_rows(400)
    expected = [
        o
        for o, c, x in _outer_rows()
        if _not_in(x, {y for i, d, y in inner if matches(o, c, i, d)})
    ]
    sql = f"SELECT o.id FROM {OUTER} WHERE o.x NOT IN (SELECT i.y FROM {_inner(400)} WHERE {predicate})"
    assert _ids(sql) == expected


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
