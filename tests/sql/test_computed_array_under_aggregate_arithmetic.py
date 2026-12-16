"""
A computed ARRAY inside an aggregate that sits under arithmetic.

`SUM(LENGTH(SPLIT(x, '/'))) + 1` failed with "the compiled plan references a column
the stream does not carry" (x), while `SUM(LENGTH(SPLIT(x, '/')))` alone ran. The
post-aggregate projection hoists computed ARRAY operands into columns
(`_hoist_array_operands`), and it skipped a node that is already a stream column -
but only at the ROOT. Under `+` the root is not a column, so the walk descended
into the SUM and tried to project `SPLIT(x, '/')` after the aggregate had dropped x.

These tests assert answers, each against a form that never had the bug.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

from tests.helpers import execute_and_fetch_all


def _one(sql):
    rows = execute_and_fetch_all(sql)
    assert len(rows) == 1
    return rows[0]


@pytest.mark.parametrize(
    "combined, parts",
    [
        # aggregate + literal
        (
            "SELECT SUM(LENGTH(SPLIT(name, ' '))) + 1 AS v FROM $planets",
            "SELECT SUM(LENGTH(SPLIT(name, ' '))) AS a, 1 AS b FROM $planets",
        ),
        # aggregate + aggregate, each over its own computed array
        (
            "SELECT SUM(LENGTH(SPLIT(name, 'a'))) + MAX(LENGTH(SPLIT(name, 'r'))) AS v FROM $planets",
            "SELECT SUM(LENGTH(SPLIT(name, 'a'))) AS a, MAX(LENGTH(SPLIT(name, 'r'))) AS b FROM $planets",
        ),
        # the array under a CASE under the aggregate
        (
            "SELECT SUM(CASE WHEN LENGTH(SPLIT(name, 'a')) > 1 THEN 1 ELSE 0 END)"
            " + SUM(CASE WHEN LENGTH(SPLIT(name, 'a')) <= 1 THEN 1 ELSE 0 END) AS v FROM $planets",
            "SELECT SUM(CASE WHEN LENGTH(SPLIT(name, 'a')) > 1 THEN 1 ELSE 0 END) AS a,"
            " SUM(CASE WHEN LENGTH(SPLIT(name, 'a')) <= 1 THEN 1 ELSE 0 END) AS b FROM $planets",
        ),
        # an array lambda in the same position
        (
            "SELECT SUM(LENGTH(FILTER(SPLIT(name, 'a'), LAMBDA p : p <> ''))) * 2 AS v FROM $planets",
            "SELECT SUM(LENGTH(FILTER(SPLIT(name, 'a'), LAMBDA p : p <> ''))) AS a,"
            " SUM(LENGTH(FILTER(SPLIT(name, 'a'), LAMBDA p : p <> ''))) AS b FROM $planets",
        ),
    ],
)
def test_combined_aggregate_matches_its_parts(combined, parts):
    parts_row = _one(parts)
    assert _one(combined)["v"] == parts_row["a"] + parts_row["b"]


def test_grouped_aggregate_arithmetic_in_having():
    rows = execute_and_fetch_all(
        "SELECT name FROM $planets GROUP BY name"
        " HAVING MAX(LENGTH(SPLIT(name, 'a'))) - MIN(LENGTH(SPLIT(name, 'a'))) + 1 > 0"
        " AND MAX(LENGTH(SPLIT(name, 'a'))) > 1 ORDER BY name"
    )
    # the planets whose name contains an 'a'
    assert [row["name"] for row in rows] == ["Earth", "Mars", "Saturn", "Uranus"]


def test_group_by_all_over_a_computed_array_still_runs():
    rows = execute_and_fetch_all(
        "SELECT SPLIT(name, ' ')[0] AS f, COUNT(*) AS c FROM $planets GROUP BY ALL ORDER BY f"
    )
    assert [row["f"] for row in rows][:3] == ["Earth", "Jupiter", "Mars"]
    assert sum(row["c"] for row in rows) == 9
