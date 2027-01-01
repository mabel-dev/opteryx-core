"""
Four defects found by comparing generated SQL against DuckDB (2026-12-31): a
null-safe correlation answered as plain equality, an outer column in a subquery's
SELECT list, set operations over literal columns, and OVER on a scalar function.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import opteryx
from opteryx.exceptions import UnsupportedSyntaxError

_L = "(VALUES (1, 'a'), (2, NULL), (3, 'c'), (NULL, NULL)) AS l(k, s)"
_R = "(VALUES (1, 'a'), (2, NULL), (3, 'x')) AS r(k, name)"
_NULL_SAFE = "(r.name = l.s OR (r.name IS NULL AND l.s IS NULL))"


def _rows(sql):
    rows = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        rows.extend(tuple(morsel[i]) for i in range(len(morsel)))
    return sorted(rows, key=repr)


@pytest.mark.parametrize(
    "predicate, keys",
    [
        # beside an ordinary key: NULL name matches NULL s, only for the same k
        (f"EXISTS (SELECT 1 FROM {_R} WHERE r.k = l.k AND {_NULL_SAFE})", [1, 2]),
        (f"NOT EXISTS (SELECT 1 FROM {_R} WHERE r.k = l.k AND {_NULL_SAFE})", [3, None]),
        # on its own: it is the whole key
        (f"EXISTS (SELECT 1 FROM {_R} WHERE {_NULL_SAFE})", [1, 2, None]),
        (f"NOT EXISTS (SELECT 1 FROM {_R} WHERE {_NULL_SAFE})", [3]),
    ],
)
def test_null_safe_correlation_matches_null_with_null(predicate, keys):
    assert _rows(f"SELECT l.k FROM {_L} WHERE {predicate}") == sorted(
        [(k,) for k in keys], key=repr
    )


def test_correlations_at_two_levels_of_a_subquery_all_apply():
    inner = f"(SELECT * FROM {_R} WHERE r.k >= l.k) AS x"
    sql = f"SELECT l.k FROM {_L} WHERE EXISTS (SELECT 1 FROM {inner} WHERE x.k = l.k AND x.name <> l.s)"
    # only k = 3 has a different, non-NULL name for its own k; and r.k >= l.k holds
    assert _rows(sql) == [(3,)]
    sql = sql.replace("r.k >= l.k", "r.k > l.k")
    assert _rows(sql) == []


@pytest.mark.parametrize(
    "predicate, keys",
    [
        # `s` is not a column of r, so the subquery returns the OUTER row's s
        ("'a' IN (SELECT s FROM {r} LIMIT 0)", []),
        ("'a' NOT IN (SELECT s FROM {r} LIMIT 0)", [1, 2, 3, None]),
        ("l.s IN (SELECT s FROM {r})", [1, 3]),
        ("l.s NOT IN (SELECT s FROM {r})", []),
        ("'a' IN (SELECT s FROM {r})", [1]),
        ("'a' NOT IN (SELECT s FROM {r})", [3]),
        ("l.k IN (SELECT l.k + r.k - 1 FROM {r})", [1, 2, 3]),
        ("l.k NOT IN (SELECT l.k + r.k FROM {r})", [1, 2, 3]),
        ("l.k IN (SELECT l.k FROM {r} WHERE r.k = l.k)", [1, 2, 3]),
        ("l.k NOT IN (SELECT l.k FROM {r} WHERE r.k = l.k)", [None]),
    ],
)
def test_in_a_subquery_returning_an_outer_value(predicate, keys):
    sql = f"SELECT l.k FROM {_L} WHERE {predicate.format(r=_R)}"
    assert _rows(sql) == sorted([(k,) for k in keys], key=repr)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT l.k FROM {l} WHERE l.s IN (SELECT s FROM {r} LIMIT 2)",
        "SELECT l.k FROM {l} WHERE l.s IN (SELECT s FROM {r}) OR l.k = 1",
        "SELECT l.s IN (SELECT s FROM {r}) FROM {l}",
        "SELECT (SELECT l.k FROM {r} WHERE r.k = 1) FROM {l}",
    ],
)
def test_other_uses_of_an_outer_value_are_refused(sql):
    with pytest.raises(UnsupportedSyntaxError):
        _rows(sql.format(l=_L, r=_R))


def test_exists_may_select_an_outer_column():
    sql = f"SELECT l.k FROM {_L} WHERE EXISTS (SELECT l.k FROM {_R} WHERE r.k = l.k)"
    assert _rows(sql) == [(1,), (2,), (3,)]


@pytest.mark.parametrize(
    "sql, expected",
    [
        (f"SELECT 1 AS x FROM {_L} INTERSECT SELECT 1 AS x FROM {_R}", [(1,)]),
        (f"SELECT 1 AS x FROM {_L} EXCEPT SELECT 1 AS x FROM {_R}", []),
        (f"SELECT 1 AS x FROM {_L} EXCEPT SELECT 2 AS x FROM {_R}", [(1,)]),
        ("SELECT 1 INTERSECT SELECT 1", [(1,)]),
        (
            f"SELECT 1 AS x FROM {_L} INTERSECT SELECT 1 FROM {_R} INTERSECT SELECT 1 FROM {_R}",
            [(1,)],
        ),
        (f"SELECT 'a' AS x, k FROM {_L} INTERSECT SELECT 'a', k FROM {_R}", [("a", 1), ("a", 2), ("a", 3)]),
    ],
)
def test_set_operation_over_literal_columns(sql, expected):
    assert _rows(sql) == expected


@pytest.mark.parametrize(
    "left, op, right, expected",
    [
        ("SELECT 1 AS x FROM {l}", "INTERSECT ALL", "SELECT 1 FROM {r}", [(1,)] * 3),
        ("SELECT 1 AS x FROM {l}", "EXCEPT ALL", "SELECT 1 FROM {r}", [(1,)]),
        ("SELECT 1 AS x FROM {l}", "EXCEPT ALL", "SELECT 2 FROM {r}", [(1,)] * 4),
        ("SELECT 1", "INTERSECT ALL", "SELECT 1", [(1,)]),
        ("SELECT k FROM {l}", "INTERSECT ALL", "SELECT 1", [(1,)]),
        ("SELECT 'a' AS x, k FROM {l}", "EXCEPT ALL", "SELECT 'a', k FROM {r}", [("a", None)]),
        ("SELECT k + 1 FROM {l}", "EXCEPT ALL", "SELECT k + 1 FROM {r}", [(None,)]),
        ("SELECT k AS z FROM {l}", "EXCEPT ALL", "SELECT k FROM {r}", [(None,)]),
        ("SELECT l.k FROM {l}, {r}", "EXCEPT ALL", "SELECT k FROM {r}", [(k,) for k in (1, 1, 2, 2, 3, 3, None, None, None)]),
        ("SELECT 1 AS x FROM {l}", "INTERSECT ALL", "SELECT 1 FROM {r} INTERSECT ALL SELECT 1", [(1,)]),
    ],
)
def test_multiset_set_operation_pairs_columns_by_position(left, op, right, expected):
    sql = f"{left} {op} {right}".format(l=_L, r=_R)
    assert _rows(sql) == sorted(expected, key=repr)


@pytest.mark.parametrize(
    "sql, expected",
    [
        ("SELECT z FROM (SELECT k AS z, 1 AS o FROM {l} EXCEPT ALL SELECT k, 1 FROM {r}) AS s", [(None,)]),
        ("WITH c AS (SELECT 1 AS o FROM {l} INTERSECT ALL SELECT 1 FROM {r}) SELECT COUNT(*) FROM c", [(3,)]),
        ("SELECT k AS z FROM {l} EXCEPT ALL SELECT k FROM {r} UNION ALL SELECT 9", [(9,), (None,)]),
    ],
)
def test_multiset_set_operation_output_is_readable_above(sql, expected):
    assert _rows(sql.format(l=_L, r=_R)) == sorted(expected, key=repr)


@pytest.mark.parametrize("call", ["COALESCE(SUM(k), 0)", "NULLIF(SUM(k), 0)", "UPPER(s)"])
def test_over_on_a_scalar_function_is_refused(call):
    with pytest.raises(UnsupportedSyntaxError, match="OVER"):
        _rows(f"SELECT {call} OVER () FROM {_L}")


if __name__ == "__main__":  # pragma: no cover
    sys.exit(pytest.main([__file__, "-q"]))
