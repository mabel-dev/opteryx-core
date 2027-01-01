# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Set operations whose legs differ in type or are written as `SELECT *`, and a scalar
subquery read through a derived table. In `$planets`, `mass` is FLOAT64 and `gravity`
is DECIMAL; the table's own column order is id, name, mass, ..., gravity.
"""

import datetime
import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx


def rows(sql):
    collected = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        collected.extend(zip(*[morsel.column(n).to_pylist() for n in morsel.column_names]))
    return collected


FIRST_TWO = "FROM $planets WHERE id < 3"
AS_FLOAT = [(0.33, "Mercury"), (4.87, "Venus"), (3.7, "Mercury"), (8.9, "Venus")]
CTES = (
    f"WITH a AS (SELECT mass AS val {FIRST_TWO}), b AS (SELECT gravity AS val {FIRST_TWO}), "
    "u AS (SELECT * FROM a UNION SELECT * FROM b), "
    "e AS (SELECT * FROM b EXCEPT SELECT * FROM a)"
)


@pytest.mark.parametrize(
    "operator",
    ["UNION", "UNION ALL"],
)
def test_wildcard_legs_over_reordered_subqueries(operator):
    # the left leg's projection names the scan's own columns in another order
    sql = (
        f"SELECT * FROM (SELECT mass, name {FIRST_TWO}) AS a {operator} "
        f"SELECT * FROM (SELECT gravity, name {FIRST_TWO}) AS b"
    )
    assert sorted(rows(sql)) == sorted(AS_FLOAT)


def test_shared_cte_legs_are_coerced():
    sql = f"{CTES} SELECT 'u' AS src, val FROM u UNION ALL SELECT 'e', val FROM e"
    assert sorted(rows(sql)) == [
        ("e", 3.7),
        ("e", 8.9),
        ("u", 0.33),
        ("u", 3.7),
        ("u", 4.87),
        ("u", 8.9),
    ]


def test_date_with_timestamp_is_timestamp():
    sql = (
        "SELECT CAST('2020-01-02' AS DATE) "
        "UNION ALL SELECT CAST('2020-01-01 03:00:00' AS TIMESTAMP)"
    )
    utc = datetime.timezone.utc
    assert sorted(rows(sql)) == [
        (datetime.datetime(2020, 1, 1, 3, tzinfo=utc),),
        (datetime.datetime(2020, 1, 2, tzinfo=utc),),
    ]


def test_null_column_unioned_with_decimal():
    sql = (
        f"WITH a AS (SELECT NULL AS x {FIRST_TWO}) "
        f"SELECT x FROM a UNION ALL SELECT gravity {FIRST_TWO}"
    )
    assert sorted(float(x) for (x,) in rows(sql) if x is not None) == [3.7, 8.9]
    assert len(rows(sql)) == 4


@pytest.mark.parametrize("target", ["INTEGER", "FLOAT64", "VARCHAR", "BOOLEAN", "DECIMAL(10,2)", "TIMESTAMP"])
def test_cast_of_null_column(target):
    sql = f"WITH a AS (SELECT NULL AS x {FIRST_TWO}) SELECT CAST(x AS {target}) FROM a"
    assert rows(sql) == [(None,), (None,)]


def test_wildcard_legs_over_using_join():
    leg = f"SELECT * FROM (SELECT id, name {FIRST_TWO}) AS p JOIN (SELECT id, mass {FIRST_TWO}) AS q USING (id)"
    assert len(rows(f"{leg} UNION ALL {leg}")) == 4


SCALARS = "SELECT (SELECT COUNT(*) FROM $planets) AS a, (SELECT MAX(id) FROM $planets WHERE id < 3) AS b"


@pytest.mark.parametrize(
    "sql,expected",
    [
        (f"SELECT a, b FROM ({SCALARS}) AS s", [(9, 2)]),
        (f"SELECT * FROM ({SCALARS}) AS s", [(9, 2)]),
        (f"WITH c AS ({SCALARS}) SELECT b, a + 1 FROM c", [(2, 10)]),
        (f"WITH c AS ({SCALARS}) SELECT x.a, y.b FROM c AS x, c AS y", [(9, 2)]),
    ],
)
def test_scalar_subquery_through_a_derived_table(sql, expected):
    assert rows(sql) == expected


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
