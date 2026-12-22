"""
ASOF joins compare their match and ON columns by VALUE, whatever types the sides have.

The bisect orders, and the key hash reads, each side's raw representation, so two types
(or two DECIMAL scales) need one common type first. The compiler looked types up in a map
that never held a COMPUTED column and skipped the cast when it found none, and it took two
DECIMALs of one physical type as alike whatever their scales. Both answered silently: rows
that break the MATCH_CONDITION, or no match at all.
"""

import itertools
import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx

TYPES = ["INT32", "INT64", "UINT64", "FLOAT32", "FLOAT64",
         "DECIMAL(10,2)", "DECIMAL(10,4)", "DECIMAL(21,0)", "DECIMAL(30,6)"]
PAIRS = list(itertools.product(TYPES, TYPES))
OPS = {">=": lambda a, b: a >= b, ">": lambda a, b: a > b,
       "<=": lambda a, b: a <= b, "<": lambda a, b: a < b}
A, B = [-3, 1, 3, 5], [-4, 0, 3, 4]


def _rows(sql):
    out = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        out.extend(zip(*(morsel.column(name).to_pylist() for name in morsel.column_names)))
    return sorted(out, key=str)


def _leg(values, column_type, alias):
    if column_type == "UINT64":
        values = [v for v in values if v >= 0]
    listed = ", ".join(f"({v})" for v in values)
    return (f"(SELECT CAST(g AS {column_type}) AS k, g AS v FROM (VALUES {listed}) AS t(g)) AS {alias}",
            values)


@pytest.mark.parametrize("op", list(OPS))
@pytest.mark.parametrize("left,right", PAIRS)
def test_match_condition(left, right, op):
    (a, a_values), (b, b_values) = _leg(A, left, "a"), _leg(B, right, "b")
    nearest = max if op.startswith(">") else min
    want = [(x, nearest((y for y in b_values if OPS[op](x, y)), default=None)) for x in a_values]
    got = _rows(f"SELECT a.v, b.v AS w FROM {a} ASOF JOIN {b} MATCH_CONDITION (a.k {op} b.k)")
    assert got == sorted(want, key=str)


@pytest.mark.parametrize("left,right", PAIRS)
def test_on_key(left, right):
    (a, a_values), (b, b_values) = _leg(A, left, "a"), _leg(B, right, "b")
    # Equal keys carry equal `v`, so the condition holds whenever the key matches.
    got = _rows(f"SELECT a.v, b.v AS w FROM {a} ASOF JOIN {b} MATCH_CONDITION (a.v >= b.v) ON a.k = b.k")
    assert got == sorted(((x, x if x in b_values else None) for x in a_values), key=str)


@pytest.mark.parametrize("right", [
    "(SELECT k FROM (SELECT CAST(g AS DECIMAL(10,2)) AS k FROM (VALUES (0), (2), (4)) AS t(g)) AS s WHERE k > -1)",
    "(SELECT MAX(CAST(g AS DECIMAL(10,2))) AS k FROM (VALUES (0), (2), (4)) AS t(g) GROUP BY g)",
    "(SELECT CAST(g AS DECIMAL(10,2)) AS k FROM (VALUES (0), (2)) AS t(g) "
    "UNION ALL SELECT CAST(g AS FLOAT64) AS k FROM (VALUES (4)) AS u(g))",
])
def test_computed_below_another_step(right):
    # The leg's top step is a filter, an aggregate, a union that casts its legs.
    rows = _rows("SELECT a.g, b.k FROM (VALUES (1), (3), (5)) AS a(g) "
                 f"ASOF JOIN {right} AS b MATCH_CONDITION (a.g >= b.k)")
    assert [(g, float(k)) for g, k in rows] == [(1, 0.0), (3, 2.0), (5, 4.0)]


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
