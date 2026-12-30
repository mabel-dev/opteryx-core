# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
A statement-level ORDER BY over a UNION, INTERSECT or EXCEPT was silently dropped: the
rows came back unsorted, and with a LIMIT the wrong rows were kept.

Every assertion is on row ORDER, so no result here may be sorted before comparing.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx
from opteryx.connectors.capabilities.eidetic import ViewDefinition
from opteryx.exceptions import ColumnNotFoundError
from opteryx.exceptions import UnsupportedSyntaxError
from opteryx.managers import views as views_module

P = "$planets"


def rows(sql):
    """Every row, in the order delivered. Decimals as floats, single columns unwrapped."""
    collected = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        columns = [morsel.column(name).to_pylist() for name in morsel.column_names]
        collected.extend(zip(*columns))
    collected = [
        tuple(value if value is None or isinstance(value, (str, int)) else float(value) for value in row)
        for row in collected
    ]
    return [row[0] if len(row) == 1 else row for row in collected]


@pytest.mark.parametrize(
    "sql,expected",
    [
        # by name, on each operator
        (f"SELECT id FROM {P} UNION ALL SELECT id FROM {P} WHERE id < 6 ORDER BY id",
         [1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 6, 7, 8, 9]),
        (f"SELECT id FROM {P} UNION SELECT id FROM {P} WHERE id < 6 ORDER BY id DESC", [9, 8, 7, 6, 5, 4, 3, 2, 1]),
        (f"SELECT id FROM {P} INTERSECT SELECT id FROM {P} WHERE id < 6 ORDER BY id DESC", [5, 4, 3, 2, 1]),
        (f"SELECT id FROM {P} INTERSECT ALL SELECT id FROM {P} WHERE id < 6 ORDER BY id DESC", [5, 4, 3, 2, 1]),
        (f"SELECT id FROM {P} EXCEPT SELECT id FROM {P} WHERE id < 6 ORDER BY id DESC", [9, 8, 7, 6]),
        (f"SELECT id FROM {P} EXCEPT ALL SELECT id FROM {P} WHERE id < 6 ORDER BY id DESC", [9, 8, 7, 6]),
        # by alias, by position, case-insensitively, by several keys
        (f"SELECT id AS k FROM {P} UNION SELECT id FROM {P} WHERE id < 6 ORDER BY k DESC", [9, 8, 7, 6, 5, 4, 3, 2, 1]),
        (f"SELECT id AS k FROM {P} EXCEPT ALL SELECT id FROM {P} WHERE id < 6 ORDER BY K DESC", [9, 8, 7, 6]),
        (f"SELECT id AS k, name FROM {P} INTERSECT SELECT id, name FROM {P} WHERE id < 4 ORDER BY 2",
         [(3, "Earth"), (1, "Mercury"), (2, "Venus")]),
        (f"SELECT id > 2 AS big, id FROM {P} WHERE id < 5 UNION SELECT id > 2, id FROM {P} WHERE id < 3 ORDER BY big DESC, id",
         [(True, 3), (True, 4), (False, 1), (False, 2)]),
        # an output with no name of its own can still be counted to
        (f"SELECT id * 1.5 FROM {P} WHERE id < 3 UNION ALL SELECT id FROM {P} WHERE id < 3 ORDER BY 1 DESC", [3.0, 2.0, 1.5, 1.0]),
        # the sort is below the LIMIT and OFFSET
        (f"SELECT id FROM {P} UNION ALL SELECT id FROM {P} WHERE id < 6 ORDER BY id DESC LIMIT 5", [9, 8, 7, 6, 5]),
        (f"SELECT id FROM {P} UNION ALL SELECT id FROM {P} WHERE id < 6 ORDER BY id DESC LIMIT 5 OFFSET 2", [7, 6, 5, 5, 4]),
        (f"SELECT id FROM {P} EXCEPT SELECT id FROM {P} WHERE id = 9 ORDER BY id DESC LIMIT 2", [8, 7]),
        # NULL placement
        ("SELECT NULL AS a UNION ALL SELECT 1 UNION ALL SELECT 2 ORDER BY a DESC NULLS LAST", [2, 1, None]),
        ("SELECT NULL AS a UNION ALL SELECT 1 UNION ALL SELECT 2 ORDER BY a NULLS FIRST", [None, 1, 2]),
        # legs coerced to a common type: the sort reads the coerced values
        (f"SELECT id FROM {P} WHERE id < 3 UNION ALL SELECT gravity FROM {P} WHERE id < 3 ORDER BY id DESC", [8.9, 3.7, 2.0, 1.0]),
        # two outputs over ONE source column are two different columns of the union
        (f"SELECT id AS a, id AS b FROM {P} WHERE id < 4 UNION ALL SELECT id, gravity FROM {P} WHERE id < 4 ORDER BY b DESC",
         [(3, 9.8), (2, 8.9), (1, 3.7), (3, 3.0), (2, 2.0), (1, 1.0)]),
        # chained set operations
        (f"SELECT id FROM {P} WHERE id = 5 UNION SELECT id FROM {P} WHERE id = 2 UNION ALL SELECT id FROM {P} WHERE id = 7 ORDER BY id DESC",
         [7, 5, 2]),
        (f"SELECT id FROM {P} WHERE id > 5 EXCEPT SELECT id FROM {P} WHERE id = 7 UNION ALL SELECT id FROM {P} WHERE id = 2 ORDER BY id",
         [2, 6, 8, 9]),
        # a leg that is itself a sorted, limited set operation
        (f"(SELECT id FROM {P} UNION ALL SELECT id FROM {P} ORDER BY id DESC LIMIT 3) UNION ALL SELECT gravity FROM {P} WHERE id < 3 ORDER BY 1",
         [3.7, 8.0, 8.9, 9.0, 9.0]),
        (f"SELECT id FROM {P} WHERE id = 1 UNION ALL (SELECT id FROM {P} INTERSECT SELECT id FROM {P} ORDER BY id DESC LIMIT 3) ORDER BY id DESC",
         [9, 8, 7, 1]),
        (f"(SELECT id FROM {P} UNION ALL SELECT id FROM {P} ORDER BY id DESC LIMIT 3) INTERSECT ALL SELECT id FROM {P} ORDER BY id", [8, 9]),
        # clauses written outside the parentheses
        (f"(SELECT id FROM {P} UNION SELECT id FROM {P}) ORDER BY id DESC LIMIT 2", [9, 8]),
        (f"((SELECT id FROM {P} UNION SELECT id FROM {P} ORDER BY id DESC)) LIMIT 2", [9, 8]),
        # subqueries and CTE bodies
        (f"SELECT id FROM {P} WHERE id IN (SELECT id FROM {P} WHERE id < 4 UNION SELECT id FROM {P} WHERE id < 5 ORDER BY id DESC LIMIT 2) ORDER BY id",
         [3, 4]),
        (f"WITH v AS (SELECT id AS a, id AS b FROM {P} WHERE id < 5 UNION ALL SELECT id, gravity FROM {P} WHERE id < 5 ORDER BY b DESC LIMIT 3) SELECT b, a FROM v ORDER BY b",
         [(4.0, 4), (8.9, 2), (9.8, 3)]),
        (f"WITH v AS (SELECT id AS a, name AS b FROM {P} INTERSECT SELECT id, name FROM {P} ORDER BY b DESC LIMIT 2) SELECT b, a FROM v ORDER BY a",
         [("Venus", 2), ("Uranus", 7)]),
        (f"WITH v AS (SELECT * FROM {P} UNION ALL SELECT * FROM {P} ORDER BY id DESC LIMIT 3) SELECT id FROM v ORDER BY id", [8, 9, 9]),
        # a CTE's column list renames its result; the body's ORDER BY reads the body's names
        (f"WITH v(x, y) AS (SELECT id, gravity FROM {P} WHERE id < 5 UNION SELECT id, gravity FROM {P} WHERE id < 4 ORDER BY gravity DESC LIMIT 2) SELECT x FROM v ORDER BY x",
         [2, 3]),
    ],
)
def test_rows_come_back_in_order(sql, expected):
    assert rows(sql) == expected


@pytest.mark.parametrize("key", ["name", "2"])
@pytest.mark.parametrize(
    "sql,expected",
    [
        (f"SELECT * FROM {P} WHERE id < 3 UNION ALL SELECT * FROM {P} WHERE id < 4",
         ["Earth", "Mercury", "Mercury", "Venus", "Venus"]),
        (f"SELECT p.* FROM {P} AS p WHERE id < 3 UNION SELECT p.* FROM {P} AS p WHERE id < 4", ["Earth", "Mercury", "Venus"]),
        (f"SELECT * FROM {P} INTERSECT SELECT * FROM {P} WHERE id < 4", ["Earth", "Mercury", "Venus"]),
        (f"SELECT * FROM {P} EXCEPT SELECT * FROM {P} WHERE id < 7", ["Neptune", "Pluto", "Uranus"]),
    ],
)
def test_wildcard_legs(sql, key, expected):
    assert [row[1] for row in rows(f"{sql} ORDER BY {key}")] == expected
    assert [row[1] for row in rows(f"{sql} ORDER BY {key} DESC")] == expected[::-1]


def test_view_body(monkeypatch):
    view = ViewDefinition(
        name="top_planets",
        statement=f"SELECT id AS k FROM {P} UNION SELECT id FROM {P} ORDER BY k DESC LIMIT 3",
        last_row_count=None,
    )
    real_resolve = views_module.resolve_relation

    def resolve(relation, telemetry, catalog_cache=None, memo=None, *, plan_context):
        if relation == "top_planets":
            return "view", views_module._view_plan_from_definition(view, plan_context=plan_context)
        return real_resolve(relation, telemetry, catalog_cache, memo=memo, plan_context=plan_context)

    monkeypatch.setattr(views_module, "resolve_relation", resolve)
    assert rows("SELECT k FROM top_planets ORDER BY k") == [7, 8, 9]


@pytest.mark.parametrize("operator", ["UNION", "UNION ALL", "INTERSECT", "EXCEPT"])
@pytest.mark.parametrize(
    "key,error",
    [
        ("name", ColumnNotFoundError),  # a source column the result does not have
        ("id", ColumnNotFoundError),  # renamed to k by the first SELECT
        ("k + 1", UnsupportedSyntaxError),
        ("p.id", UnsupportedSyntaxError),
        ("'k'", UnsupportedSyntaxError),
        ("0", UnsupportedSyntaxError),
        ("2", UnsupportedSyntaxError),
    ],
)
def test_only_output_columns_can_be_sorted_by(operator, key, error):
    with pytest.raises(error, match="ORDER BY"):
        rows(f"SELECT p.id AS k FROM {P} AS p {operator} SELECT id FROM {P} ORDER BY {key}")


@pytest.mark.parametrize("key,error", [("nope", ColumnNotFoundError), ("21", UnsupportedSyntaxError)])
def test_wildcard_legs_refuse_what_they_do_not_return(key, error):
    with pytest.raises(error, match="ORDER BY"):
        rows(f"SELECT * FROM {P} UNION ALL SELECT * FROM {P} ORDER BY {key}")


def test_a_hidden_sort_key_of_a_leg_is_not_an_output_column():
    with pytest.raises(ColumnNotFoundError, match="ORDER BY"):
        rows(f"(SELECT name FROM {P} ORDER BY mass LIMIT 4) UNION ALL SELECT name FROM {P} ORDER BY mass")


def test_clauses_outside_a_limited_parenthesised_set_operation_are_refused():
    with pytest.raises(UnsupportedSyntaxError, match="own \\*\\*LIMIT"):
        rows(f"(SELECT id FROM {P} UNION SELECT id FROM {P} ORDER BY id LIMIT 3) ORDER BY id DESC")


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
