# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""An explicit INNER JOIN on the LEFT leg of a comma join is ordered WITH it.

`FROM ss JOIN sr ON .., reason` (TPC-DS Q93) is one explicit join — too short to lower
on its own — under one comma join. Left alone, JoinPlanning sees two leaves, the join
and `reason`, and the selective `reason` can only go last. Lowered together, with the
Filters above the comma join, it sees three relations and can join `reason` first.
"""

import os
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import opteryx

_PREDICATES = "p2.id = s.planetId AND p2.name = 'Earth'"
_LEFT_LEG = (
    "SELECT s.name FROM testdata.planets p JOIN testdata.satellites s ON p.id = s.planetId, "
    f"testdata.planets p2 WHERE {_PREDICATES}"
)
_RIGHT_LEG = (
    "SELECT s.name FROM testdata.planets p2, "
    f"testdata.planets p JOIN testdata.satellites s ON p.id = s.planetId WHERE {_PREDICATES}"
)
_ALL_COMMA = (
    "SELECT s.name FROM testdata.planets p, testdata.satellites s, testdata.planets p2 "
    f"WHERE p.id = s.planetId AND {_PREDICATES}"
)


def _run(sql):
    session = opteryx.session()
    rows = []
    for morsel in session.execute_to_morsels(sql):
        rows.extend(morsel.column(morsel.column_names[0]))
    decisions = {
        d["label"].split(" (")[0]: d["detail"] for d in session.telemetry["optimizer_decisions"]
    }
    return sorted(rows), decisions


def test_left_leg_join_is_lowered_with_the_comma_join():
    rows, decisions = _run(_LEFT_LEG)
    assert decisions["explicit join chain lowering"].endswith("merged with 1 comma join(s) above")
    assert decisions["cost-based join planning"].startswith(("reordered", "kept")), decisions
    assert "3 vertices" in decisions["cost-based join planning"], decisions
    assert rows == _run(_ALL_COMMA)[0] == ["Moon"]


def test_right_leg_join_is_not_lowered():
    rows, decisions = _run(_RIGHT_LEG)
    assert "explicit join chain lowering" not in decisions, decisions
    assert rows == ["Moon"]


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
