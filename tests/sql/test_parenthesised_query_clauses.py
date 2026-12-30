# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Two clauses the planner parsed and then ignored: ORDER BY / LIMIT / OFFSET written outside
a parenthesised SELECT, and FETCH anywhere. Both returned every row.

Every assertion is on row ORDER, so no result here may be sorted before comparing.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx
from opteryx.exceptions import UnsupportedSyntaxError

P = "$planets"


def rows(sql):
    """The first column of every row, in the order delivered."""
    collected = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        collected.extend(morsel.column(morsel.column_names[0]).to_pylist())
    return collected


@pytest.mark.parametrize(
    "sql,expected",
    [
        (f"(SELECT id FROM {P}) ORDER BY id DESC LIMIT 2", [9, 8]),
        (f"(SELECT id FROM {P}) ORDER BY id DESC", [9, 8, 7, 6, 5, 4, 3, 2, 1]),
        # nested parentheses, with the clauses at one level or spread over several
        (f"(((SELECT id FROM {P}))) ORDER BY id DESC LIMIT 2", [9, 8]),
        (f"((SELECT id FROM {P}) ORDER BY id DESC) LIMIT 2", [9, 8]),
        (f"((SELECT id FROM {P} ORDER BY id DESC)) LIMIT 2 OFFSET 1", [8, 7]),
        # the outer ORDER BY replaces the inner one
        (f"(SELECT id FROM {P} ORDER BY id) ORDER BY id DESC LIMIT 2", [9, 8]),
        # an inner LIMIT with nothing outside it
        (f"((SELECT id FROM {P} ORDER BY id DESC LIMIT 3))", [9, 8, 7]),
        # a sort key the SELECT does not return
        (f"(SELECT id FROM {P}) ORDER BY name LIMIT 2", [3, 5]),
        # a WITH inside the parentheses, outside them, and both
        (f"(WITH c AS (SELECT id FROM {P}) SELECT id FROM c) ORDER BY id DESC LIMIT 2", [9, 8]),
        (f"WITH c AS (SELECT id FROM {P}) (SELECT id FROM c) ORDER BY id DESC LIMIT 2", [9, 8]),
        (f"WITH c AS (SELECT id FROM {P}) (WITH d AS (SELECT id FROM c) SELECT id FROM d) ORDER BY id DESC LIMIT 2", [9, 8]),
        # as a derived table, a CTE body, an IN subquery and a set operation leg
        (f"SELECT id FROM ((SELECT id FROM {P}) ORDER BY id DESC LIMIT 2) AS s ORDER BY id", [8, 9]),
        (f"WITH c AS ((SELECT id FROM {P}) ORDER BY id DESC LIMIT 2) SELECT id FROM c ORDER BY id", [8, 9]),
        (f"SELECT id FROM {P} WHERE id IN ((SELECT id FROM {P}) ORDER BY id DESC LIMIT 2) ORDER BY id", [8, 9]),
        (f"((SELECT id FROM {P}) ORDER BY id DESC LIMIT 2) UNION ALL (SELECT id FROM {P} WHERE id = 1) ORDER BY id", [1, 8, 9]),
        # the way out the refusal below points to
        (f"SELECT * FROM (SELECT id FROM {P} ORDER BY id DESC LIMIT 3) AS s ORDER BY id LIMIT 2", [7, 8]),
    ],
)
def test_clauses_outside_the_parentheses_are_applied(sql, expected):
    assert rows(sql) == expected


@pytest.mark.parametrize("inner", ["LIMIT 5", "OFFSET 5", "LIMIT 5 OFFSET 1"])
@pytest.mark.parametrize("outer", ["ORDER BY id DESC", "LIMIT 2", "OFFSET 2"])
@pytest.mark.parametrize("body", ["(SELECT id FROM {P} ORDER BY id {inner}) {outer}", "((SELECT id FROM {P} ORDER BY id {inner})) {outer}"])
def test_clauses_outside_a_limited_query_are_refused(body, inner, outer):
    with pytest.raises(UnsupportedSyntaxError, match="own \\*\\*LIMIT"):
        rows(body.format(P=P, inner=inner, outer=outer))


@pytest.mark.parametrize(
    "sql",
    [
        f"SELECT id FROM {P} FETCH FIRST 2 ROWS ONLY",
        f"SELECT id FROM {P} FETCH FIRST ROW ONLY",
        f"SELECT id FROM {P} ORDER BY id OFFSET 3 ROWS FETCH NEXT 2 ROWS WITH TIES",
        f"SELECT id FROM {P} FETCH FIRST 10 PERCENT ROWS ONLY",
        f"SELECT id FROM {P} LIMIT 3 FETCH FIRST 2 ROWS ONLY",
        f"SELECT id FROM {P} UNION SELECT id FROM {P} FETCH FIRST 2 ROWS ONLY",
        # inside, between and outside parentheses
        f"(SELECT id FROM {P} FETCH FIRST 2 ROWS ONLY) LIMIT 1",
        f"((SELECT id FROM {P}) FETCH FIRST 2 ROWS ONLY) LIMIT 1",
        f"(SELECT id FROM {P}) FETCH FIRST 2 ROWS ONLY",
        f"(SELECT id FROM {P} FETCH FIRST 2 ROWS ONLY) UNION ALL SELECT id FROM {P}",
        # subqueries and CTE bodies
        f"SELECT * FROM (SELECT id FROM {P} FETCH FIRST 2 ROWS ONLY) AS s",
        f"SELECT id FROM {P} WHERE id IN (SELECT id FROM {P} FETCH FIRST 2 ROWS ONLY)",
        f"SELECT (SELECT id FROM {P} FETCH FIRST ROW ONLY)",
        f"WITH c AS (SELECT id FROM {P} FETCH FIRST 2 ROWS ONLY) SELECT * FROM c",
        "WITH RECURSIVE t AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM t WHERE n < 5 FETCH FIRST 2 ROWS ONLY) SELECT * FROM t",
        f"EXPLAIN SELECT id FROM {P} FETCH FIRST 2 ROWS ONLY",
    ],
)
def test_fetch_is_refused_by_name(sql):
    with pytest.raises(UnsupportedSyntaxError, match="\\*\\*FETCH\\*\\*.*\\*\\*LIMIT\\*\\*"):
        rows(sql)


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
