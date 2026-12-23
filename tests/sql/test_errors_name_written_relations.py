# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""An error names relations as the reader wrote them.

The planner renames the relations of a set operation's legs, a view and a CTE body, and
names the relations a reader left unnamed. A type mismatch in a UNION leg was reported
against `$union-Zt8Q.event_timestamp`, which the reader never wrote and cannot find.
`$planets` is the only `$` relation a message may show (architect ruling 2026-12-23).
"""

import os
import re
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx
from opteryx.exceptions import IncompatibleTypesError

A_LEG = (
    "SELECT ts FROM (SELECT CAST(x AS TIMESTAMP) AS ts "
    "FROM (VALUES ('2026-12-14')) AS v(x)) AS a"
)

# fmt: off
CASES = [
    # a set operation's legs
    (f"SELECT * FROM ({A_LEG} WHERE ts >= '2026-12-13' UNION ALL {A_LEG}) AS t", ["*a.ts*", "`CAST('2026-12-13' AS TIMESTAMP)`"]),
    (f"SELECT ts, COUNT(*) FROM ({A_LEG} UNION ALL {A_LEG} WHERE ts >= '2026-12-13') AS t GROUP BY ts", ["*a.ts*"]),
    ("SELECT id FROM $planets WHERE id = 'x' UNION ALL SELECT id FROM $planets", ["*$planets.id*"]),
    ("SELECT p.id FROM $planets AS p WHERE p.id = 'x' UNION ALL SELECT id FROM $planets UNION ALL SELECT id FROM $planets", ["*p.id*"]),
    ("SELECT id FROM $planets INTERSECT SELECT name FROM $planets", ["*$planets.id*", "*$planets.name*"]),
    ("SELECT id FROM $planets EXCEPT SELECT name FROM $planets", ["*$planets.id*", "*$planets.name*"]),
    # a CTE body, and one inside a leg
    ("WITH c AS (SELECT p.id FROM $planets AS p WHERE p.id = 'x') SELECT * FROM c", ["*p.id*"]),
    ("WITH c AS (SELECT p.id FROM $planets AS p WHERE p.id = 'x') SELECT * FROM c UNION ALL SELECT id FROM $planets", ["*p.id*"]),
    # relations the reader did not name
    ("SELECT * FROM (SELECT id FROM $planets) WHERE id = 'x'", ["column *id*"]),
    ("SELECT * FROM (SELECT id FROM $planets) WHERE id = 'x' UNION ALL SELECT id FROM $planets", ["column *id*"]),
    ("SELECT * FROM (SELECT id AS x, name AS x FROM $planets)", ["collision in a subquery"]),
    ("SELECT id FROM $planets WHERE id IN (SELECT name FROM $planets)", ["*subquery*"]),
    # a USING join's merged column
    ("SELECT name FROM $planets AS a INNER JOIN $planets AS b USING (name) WHERE name > 5", ["column *name*"]),
    # messages built elsewhere: joins, operators, CASE, functions
    ("SELECT a.id FROM $planets a JOIN $planets b ON a.id = b.name UNION ALL SELECT id FROM $planets", ["*a.id*", "*b.name*"]),
    ("SELECT a.id FROM $planets a JOIN $planets b ON a.id + b.id = b.id + a.id UNION ALL SELECT id FROM $planets", ["`a.id + b.id`"]),
    ("SELECT a.id FROM $planets a LEFT JOIN $planets b ON a.id = b.id AND a.name > b.name UNION ALL SELECT id FROM $planets", ["`a.name > b.name`"]),
    ("WITH c AS (SELECT a.id FROM $planets a JOIN $planets b ON a.id = b.id NATURAL JOIN $planets d) SELECT * FROM c", ["`a`", "`b`"]),
    ("SELECT b.name FROM $planets a LEFT SEMI JOIN $planets b ON a.id = b.id UNION ALL SELECT name FROM $planets", ["Dataset `b`"]),
    ("SELECT a.name * b.name FROM $planets a, $planets b UNION ALL SELECT id FROM $planets", ["`a.name * b.name`"]),
    ("SELECT CASE WHEN a.id = 1 THEN a.name ELSE a.id END FROM $planets a UNION ALL SELECT name FROM $planets", ["CASE WHEN a.id = 1"]),
    ("SELECT CONCAT(a.name, a.name = b.name) FROM $planets a, $planets b UNION ALL SELECT name FROM $planets", ["`a.name = b.name::VARCHAR`"]),
]
# fmt: on


def _names_only_planets(text: str) -> bool:
    return not re.search(r"\$(?!planets\b)|\^|SUBQUERY-", text)


@pytest.mark.parametrize("sql, expected", CASES)
def test_error_names_what_was_written(sql, expected):
    with pytest.raises(Exception) as raised:
        list(opteryx.session().execute_to_morsels(sql))
    message = str(raised.value)
    assert _names_only_planets(message), message
    for fragment in expected:
        assert fragment in message, message


def test_check_reports_written_names():
    """`Session.check` stops at the end of binding, on its own path."""
    check = opteryx.session().check(
        "SELECT p.id FROM $planets AS p WHERE p.id = 'x' UNION ALL SELECT id FROM $planets"
    )
    assert not check.ok
    assert "*p.id*" in str(check.error), str(check.error)


def test_literals_are_left_alone():
    """A `$` in the reader's own text is not a relation name."""
    with pytest.raises(IncompatibleTypesError) as raised:
        list(opteryx.session().execute_to_morsels("SELECT * FROM $planets WHERE id = '$store.book'"))
    assert "`$store.book`" in str(raised.value)


@pytest.mark.parametrize(
    "sql, expected",
    [
        ("SELECT birth_date FROM testdata.astronauts WHERE birth_date > '2020-01-01'", "`CAST('2020-01-01' AS DATE)`"),
        ("SELECT birth_date FROM testdata.astronauts WHERE '2020-01-01' < birth_date", "`CAST('2020-01-01' AS DATE)`"),
        # not a date, or not one value: the CAST that fixes it is not known
        ("SELECT birth_date FROM testdata.astronauts WHERE birth_date > 'soon'", "`CAST(column AS type)`"),
        ("SELECT birth_date FROM testdata.astronauts WHERE birth_date IN ('2020-01-01')", "`CAST(column AS type)`"),
        ("SELECT id FROM $planets WHERE id = '2020-01-01'", "`CAST(column AS type)`"),
    ],
)
def test_hint_casts_the_date_literal(sql, expected):
    with pytest.raises(IncompatibleTypesError) as raised:
        list(opteryx.session().execute_to_morsels(sql))
    assert expected in str(raised.value)


@pytest.mark.parametrize(
    "sql, expected",
    [
        ("SELECT a.id = b.id FROM $planets a, $planets b UNION ALL SELECT TRUE", [b"a.id = b.id"]),
        ("SELECT CASE WHEN a.id = 1 THEN 1 ELSE 2 END FROM $planets a UNION ALL SELECT id FROM $planets", [b"CASE WHEN a.id = 1 THEN 1 ELSE 2 END"]),
    ],
)
def test_output_columns_name_what_was_written(sql, expected):
    morsels = list(opteryx.session().execute_to_morsels(sql))
    assert morsels[0].column_names == expected


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
