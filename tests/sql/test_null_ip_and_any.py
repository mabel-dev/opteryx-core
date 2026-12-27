"""
`<<=`, `>>=` and `= ANY` with a NULL operand.

The IP operators are NULL on every row; a NULL address surfaced a kernel error and COUNT
refused the untyped result. `NULL = ANY(arr)` was refused: it is NULL against any element
and FALSE against an empty array, which holds nothing for the NULL to equal.
"""

import os
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import pytest

import opteryx

NETWORKS = """(SELECT CASE WHEN id > 0 THEN CAST('10.0.0.1' AS IPV4) END AS ip,
                      CASE WHEN id > 0 THEN '10.0.0.0/8' END AS net FROM $planets) AS t"""
# 331 empty arrays, 3 with an element, 23 NULL
ARRAYS = """(SELECT FILTER(missions, LAMBDA x : x = 'Apollo 11') AS arr
             FROM testdata.astronauts) AS t"""


def _rows(sql):
    return [tuple(m[i]) for m in opteryx.session().execute_to_morsels(sql) for i in range(len(m))]


@pytest.mark.parametrize(
    "expression",
    [
        "ip <<= NULL",
        "NULL <<= net",
        "NULL <<= '10.0.0.0/8'",
        "net >>= NULL",
        "NULL >>= ip",
        "'10.0.0.0/8' >>= NULL",
        "ip <<= CAST(NULL AS VARCHAR)",
        "CAST(NULL AS IPV4) <<= net",
    ],
)
def test_ip_operators_with_a_null_are_null(expression):
    assert _rows(f"SELECT DISTINCT {expression} AS x FROM {NETWORKS}") == [(None,)]
    assert _rows(f"SELECT COUNT({expression}), MAX({expression}) FROM {NETWORKS}") == [(0, None)]
    assert _rows(f"SELECT COUNT(*) FROM {NETWORKS} WHERE {expression}") == [(0,)]
    assert _rows(f"SELECT COUNT(*) FROM {NETWORKS} WHERE ({expression}) IS NULL") == [(9,)]


@pytest.mark.parametrize("item", ["NULL", "CAST(NULL AS VARCHAR)"])
def test_null_item_is_false_only_against_an_empty_array(item):
    test = f"{item} = ANY(arr)"
    counted = _rows(f"SELECT {test} AS x, COUNT(*) FROM {ARRAYS} GROUP BY {test}")
    assert sorted(counted, key=str) == [(False, 331), (None, 26)]
    assert _rows(f"SELECT COUNT({test}) FROM {ARRAYS}") == [(331,)]
    assert _rows(f"SELECT COUNT(*) FROM {ARRAYS} WHERE {test}") == [(0,)]


def test_null_item_against_a_literal_array():
    assert _rows("SELECT NULL = ANY(['a', 'b'])") == [(None,)]
    assert _rows("SELECT NULL = ANY([])") == [(False,)]


@pytest.mark.parametrize(
    "predicate, kept",
    [
        ("NULL = ANY(arr) OR 'Apollo 11' = ANY(arr)", 3),
        ("NULL = ANY(arr) OR 'x' = ANY(arr) OR 'Apollo 11' = ANY(arr)", 3),
        ("NULL = ANY(arr) AND 'Apollo 11' = ANY(arr)", 0),
    ],
)
def test_null_item_is_not_merged_into_a_containment_test(predicate, kept):
    assert _rows(f"SELECT COUNT(*) FROM {ARRAYS} WHERE {predicate}") == [(kept,)]


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
