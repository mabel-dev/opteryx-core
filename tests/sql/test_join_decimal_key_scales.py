"""
DECIMAL join keys compare by VALUE, whatever scale each side is stored at.

A key's hash reads the unscaled integer, so 1.25 at DECIMAL(10,2) is 125 and at
DECIMAL(10,4) is 12500: two scales never matched, and every join kind silently
answered as if the sides had nothing in common. INTEGER x wide DECIMAL failed the
same way, the integer being cast to scale 18 and the decimal left at its own.
"""

import decimal
import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import pyarrow as pa
import pyarrow.parquet as pq

import opteryx

A = ["1.25", "2.00", "-3.50", None]
B = ["2.00", "-3.50", "7.75", None]
SHARED = [("-3.50",), ("2.00",)]

SCALE_PAIRS = [
    ((10, 2), (10, 4)),    # both 64-bit, both stay 64-bit
    ((10, 4), (10, 2)),
    ((18, 2), (18, 9)),    # both 64-bit, common type is 128-bit
    ((10, 2), (30, 6)),    # one of each
    ((30, 2), (30, 6)),    # both 128-bit
    ((10, 2), (30, 2)),    # one scale, two physical types
]


@pytest.fixture(scope="module")
def legs(tmp_path_factory):
    root = tmp_path_factory.mktemp("decimal_keys")
    made = {}

    def leg(values, precision, scale):
        key = (tuple(values), precision, scale)
        if key not in made:
            path = root / f"t{len(made)}"
            path.mkdir()
            column = pa.array(
                [None if v is None else decimal.Decimal(v) for v in values],
                type=pa.decimal128(precision, scale),
            )
            pq.write_table(pa.table({"k": column}), path / "part.parquet")
            made[key] = f"'{path}'"
        return made[key]

    return leg


def _rows(sql):
    out = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        out.extend(zip(*(morsel.column(name).to_pylist() for name in morsel.column_names)))
    return out


def _keys(sql):
    """Every row, its decimals written at scale 2 so either side's scale compares."""
    return sorted(
        (tuple(None if v is None else str(decimal.Decimal(v).quantize(decimal.Decimal("0.01")))
               for v in row) for row in _rows(sql)),
        key=str,
    )


@pytest.mark.parametrize("left,right", SCALE_PAIRS)
def test_every_join_kind_matches_across_scales(legs, left, right):
    a, b = legs(A, *left), legs(B, *right)
    assert _keys(f"SELECT a.k FROM {a} AS a INNER JOIN {b} AS b ON a.k = b.k") == SHARED
    assert _keys(f"SELECT k FROM {a} AS a WHERE k IN (SELECT k FROM {b} AS b)") == SHARED
    assert _keys(
        f"SELECT k FROM {a} AS a WHERE NOT EXISTS (SELECT 1 FROM {b} AS b WHERE b.k = a.k)"
    ) == [("1.25",), (None,)]
    assert _keys(f"SELECT a.k, b.k AS bk FROM {a} AS a LEFT JOIN {b} AS b ON a.k = b.k") == [
        ("-3.50", "-3.50"), ("1.25", None), ("2.00", "2.00"), (None, None)]
    assert _keys(f"SELECT a.k, b.k AS bk FROM {a} AS a FULL OUTER JOIN {b} AS b ON a.k = b.k") == [
        ("-3.50", "-3.50"), ("1.25", None), ("2.00", "2.00"), (None, "7.75"), (None, None), (None, None)]


@pytest.mark.parametrize("left,right", SCALE_PAIRS)
def test_set_operations_match_across_scales(legs, left, right):
    a, b = legs(A, *left), legs(B, *right)
    assert _keys(f"SELECT k FROM {a} AS a INTERSECT SELECT k FROM {b} AS b") == SHARED + [(None,)]
    assert _keys(f"SELECT k FROM {a} AS a EXCEPT SELECT k FROM {b} AS b") == [("1.25",)]


@pytest.mark.parametrize("left,right", SCALE_PAIRS)
def test_asof_equality_key(legs, left, right):
    a, b = legs(A, *left), legs(B, *right)
    # `m` is constant, so the key alone decides whether a row finds its match.
    assert _keys(
        f"SELECT a.k, b.k AS bk FROM (SELECT k, 1 AS m FROM {a} AS x) AS a "
        f"ASOF JOIN (SELECT k, 1 AS m FROM {b} AS y) AS b MATCH_CONDITION (a.m >= b.m) ON a.k = b.k"
    ) == [("-3.50", "-3.50"), ("1.25", None), ("2.00", "2.00"), (None, None)]


@pytest.mark.parametrize("left,right", SCALE_PAIRS)
def test_group_by_the_join_key(legs, left, right):
    a, b = legs(A, *left), legs(B, *right)
    assert _keys(
        f"SELECT a.k FROM {a} AS a INNER JOIN {b} AS b ON a.k = b.k GROUP BY a.k") == SHARED


@pytest.mark.parametrize("integer", ["INT32", "INT64", "UINT64"])
@pytest.mark.parametrize("dec", ["DECIMAL(10,0)", "DECIMAL(10,2)", "DECIMAL(21,0)", "DECIMAL(38,2)", "DECIMAL(38,18)"])
def test_integer_against_decimal(integer, dec):
    v = "(VALUES (1), (2), (3)) AS t(g)"
    sql = (f"SELECT a.g FROM (SELECT CAST(g AS {integer}) AS k, g FROM {v}) AS a "
           f"INNER JOIN (SELECT CAST(g AS {dec}) AS k FROM {v}) AS b ON a.k = b.k")
    assert sorted(_rows(sql)) == [(1,), (2,), (3,)]


def test_uint64_expression_key():
    # UINT64 + literal is DECIMAL(21,0): an integer key reached the bug through arithmetic.
    leg = "(SELECT CAST(g AS {t}) AS k FROM (VALUES (1), (2), (3)) AS t(g)) AS {n}"
    sql = (f"SELECT b.k FROM {leg.format(t='UINT64', n='a')} "
           f"CROSS JOIN {leg.format(t='INT64', n='b')} WHERE a.k + 0 = b.k")
    assert sorted(_rows(sql)) == [(1,), (2,), (3,)]


def test_one_column_keyed_against_two_scales():
    # Each pair has its own common type, so `a.k` is cast twice, to two different types.
    v = "(VALUES (1), (2), (3)) AS t(g)"
    sql = (f"SELECT a.k FROM (SELECT CAST(g AS DECIMAL(10,2)) AS k FROM {v}) AS a INNER JOIN "
           f"(SELECT CAST(g AS DECIMAL(10,4)) AS x, CAST(g AS DECIMAL(10,6)) AS y FROM {v}) AS b "
           "ON a.k = b.x AND a.k = b.y")
    assert _keys(sql) == [("1.00",), ("2.00",), ("3.00",)]


def test_values_no_common_decimal_holds_fail_loud():
    # 38 integer digits and 18 decimal places need 56 digits. The cast raises; it must
    # never answer with the row missing.
    sql = ("SELECT a.k FROM (SELECT CAST(g AS DECIMAL(38,0)) * CAST(1000000000000000000000 AS DECIMAL(38,0)) AS k "
           "FROM (VALUES (1), (2)) AS t(g)) AS a INNER JOIN "
           "(SELECT CAST(g AS DECIMAL(38,18)) AS k FROM (VALUES (1), (2)) AS u(g)) AS b ON a.k = b.k")
    with pytest.raises(Exception, match="overflows DECIMAL"):
        _rows(sql)


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
