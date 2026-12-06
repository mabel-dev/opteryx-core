# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""OuterJoinSimplification, and predicate pushdown through LEFT-family joins.

An outer join under a WHERE conjunct that rejects its null-extended rows is an inner
join (TPC-DS Q49, Q93). A conjunct that can be TRUE on NULL (`IS NULL`, `COALESCE`)
must leave it outer. Each case checks the rows, not just the plan.

The pushdown cases cover a CTE column (`p.id AS pid`): its identifier names the CTE,
and only its schema column's origin names the relation it comes from. Placing it by
source alone pinned the predicate above every LEFT OUTER/SEMI/ANTI join (TPC-DS Q78).
"""

import os
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import pytest

import opteryx

_JOIN = "testdata.planets p {kind} JOIN testdata.satellites s ON p.id = s.planetId"


def _rows(sql):
    out = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        columns = [list(morsel.column(c)) for c in morsel.column_names]
        out.extend(zip(*columns))
    return sorted(out)


def _plan_and_decisions(sql):
    session = opteryx.session()
    lines = []
    for morsel in session.execute_to_morsels("EXPLAIN " + sql):
        operators = morsel.column(morsel.column_names[0])
        details = morsel.column(morsel.column_names[1])
        for operator, detail in zip(operators, details):
            text = operator.decode()
            if text.startswith("OPTIMIZATIONS"):
                break
            lines.append(f"{text} {detail}")
    decisions = [
        d["detail"]
        for d in session.telemetry["optimizer_decisions"]
        if d["label"].startswith("outer join simplification")
    ]
    return lines, decisions


@pytest.mark.parametrize(
    "from_clause, predicate",
    [
        (_JOIN.format(kind="LEFT"), "s.radius > 100"),
        (_JOIN.format(kind="LEFT"), "s.planetId = p.id"),
        (_JOIN.format(kind="LEFT"), "s.radius IS NOT NULL"),
        ("testdata.satellites s RIGHT JOIN testdata.planets p ON p.id = s.planetId", "s.radius > 100"),
    ],
)
def test_null_rejecting_conjunct_makes_the_join_inner(from_clause, predicate):
    sql = f"SELECT p.name, s.name FROM {from_clause} WHERE {predicate}"
    inner = f"SELECT p.name, s.name FROM {_JOIN.format(kind='INNER')} WHERE {predicate}"
    lines, decisions = _plan_and_decisions(sql)
    assert len(decisions) == 1 and "-> inner" in decisions[0], decisions
    assert not any("OUTER JOIN" in line for line in lines), lines
    assert _rows(sql) == _rows(inner)


@pytest.mark.parametrize(
    "predicate, expected_rows",
    [
        ("s.radius IS NULL", 2),  # Mercury and Venus: the null-extended rows themselves
        ("COALESCE(s.radius, 0) >= 0", 179),  # TRUE on NULL: every row survives
    ],
)
def test_conjunct_true_on_null_keeps_the_outer_join(predicate, expected_rows):
    sql = f"SELECT p.name FROM {_JOIN.format(kind='LEFT')} WHERE {predicate}"
    lines, decisions = _plan_and_decisions(sql)
    assert decisions == []
    assert any("LEFT OUTER JOIN" in line for line in lines), lines
    assert len(_rows(sql)) == expected_rows


def test_preserved_side_conjunct_keeps_the_outer_join():
    sql = f"SELECT p.name FROM {_JOIN.format(kind='LEFT')} WHERE p.id < 3"
    _, decisions = _plan_and_decisions(sql)
    assert decisions == []
    assert len(_rows(sql)) == 2  # Mercury, Venus — both null-extended, both kept


@pytest.mark.parametrize(
    "cte_where, outer_where, expected",
    [
        ("", "pid = 3", [(3,)]),  # LEFT OUTER: Earth's one moon
        ("WHERE s.id IS NULL", "pid = 1", [(1,)]),  # left join + IS NULL: Mercury has none
    ],
)
def test_cte_column_predicate_sinks_below_a_left_join(cte_where, outer_where, expected):
    sql = (
        f"WITH x AS (SELECT p.id AS pid FROM {_JOIN.format(kind='LEFT')} {cte_where}) "
        f"SELECT pid FROM x WHERE {outer_where}"
    )
    lines, _ = _plan_and_decisions(sql)
    join_line = next(i for i, line in enumerate(lines) if "LEFT OUTER JOIN" in line)
    column = outer_where.split(" ")[0]
    assert not any("Filter" in line and column in line for line in lines[:join_line]), lines
    assert _rows(sql) == expected


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
