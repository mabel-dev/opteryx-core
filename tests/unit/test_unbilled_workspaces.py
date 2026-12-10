# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""`opteryx.session(unbilled_workspaces=...)`: scans of those workspaces bill zero.

Which workspaces are free is the calling service's decision; the engine only
applies it, in the same meter walk that computes every other charge. See the
UNBILLED WORKSPACES section of opteryx/planner/data_processed.py.

Only a catalog-backed connector carries a resolved workspace. The end-to-end
tests give the local test data's connector one, which is the property the meter
reads; the rest pin the rule on the meter's own helpers.
"""

import os
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import pytest

import opteryx
from opteryx.connectors.filesystem_connector import FileSystemTable
from opteryx.exceptions import ProgrammingError
from opteryx.planner import data_processed as dp
from opteryx.planner.data_processed import MINIMUM_BILLED_BYTES

ASTRONAUTS = "testdata.astronauts"


def _run(sql: str, **session_kwargs):
    session = opteryx.session(**session_kwargs)
    for _ in session.execute_to_morsels(sql):
        pass
    return session._telemetry


@pytest.fixture
def testdata_is_a_workspace(monkeypatch):
    """Give the test data's connector the resolved workspace a catalog connector carries."""
    monkeypatch.setattr(FileSystemTable, "workspace", "TestData", raising=False)


# --- end to end --------------------------------------------------------------


def test_without_the_option_every_scan_is_billed(testdata_is_a_workspace):
    telemetry = _run(f"SELECT name FROM {ASTRONAUTS}")
    assert telemetry.billing_bytes >= MINIMUM_BILLED_BYTES


def test_a_scan_of_an_unbilled_workspace_bills_nothing(testdata_is_a_workspace):
    billed = _run(f"SELECT name FROM {ASTRONAUTS}")
    free = _run(f"SELECT name FROM {ASTRONAUTS}", unbilled_workspaces=["testdata"])

    assert free.billing_bytes == 0
    # Read is a measurement, not a charge: unchanged.
    assert free.read_bytes == billed.read_bytes > 0
    assert set(free._reading["billing_bytes_by_scan"].values()) == {0}


def test_workspace_names_compare_case_insensitively(testdata_is_a_workspace):
    assert _run(f"SELECT name FROM {ASTRONAUTS}", unbilled_workspaces=["TESTDATA"]).billing_bytes == 0


def test_another_workspace_being_free_changes_nothing(testdata_is_a_workspace):
    billed = _run(f"SELECT name FROM {ASTRONAUTS}")
    other = _run(f"SELECT name FROM {ASTRONAUTS}", unbilled_workspaces=["public"])
    assert other.billing_bytes == billed.billing_bytes


def test_a_join_with_something_billed_still_bills_it(testdata_is_a_workspace):
    """The free side bills zero; `$planets` names no workspace and bills as ever,
    and the statement minimum still applies."""
    sql = f"SELECT a.name FROM {ASTRONAUTS} AS a CROSS JOIN $planets AS p"
    free = _run(sql, unbilled_workspaces=["testdata"])

    assert free.billing_bytes == MINIMUM_BILLED_BYTES
    assert sorted(free._reading["billing_bytes_by_scan"].values()) == [0, MINIMUM_BILLED_BYTES]


def test_a_statement_reading_no_workspace_is_unaffected():
    """`SELECT 1` and virtual datasets carry no workspace, so cannot be free."""
    assert _run("SELECT 1", unbilled_workspaces=["testdata"]).billing_bytes == MINIMUM_BILLED_BYTES
    assert (
        _run("SELECT id FROM $planets", unbilled_workspaces=["testdata"]).billing_bytes
        == MINIMUM_BILLED_BYTES
    )


def test_explain_still_bills_nothing(testdata_is_a_workspace):
    telemetry = _run(f"EXPLAIN SELECT name FROM {ASTRONAUTS}", unbilled_workspaces=["testdata"])
    assert telemetry.billing_bytes == 0


def test_the_option_is_not_a_variable_sql_can_set():
    """A caller must not be able to make their own reads free."""
    session = opteryx.session(unbilled_workspaces=["testdata"])
    assert "unbilled_workspaces" not in session.context.variables._variables
    assert session.context.unbilled_workspaces == frozenset({"testdata"})


# --- validation --------------------------------------------------------------


@pytest.mark.parametrize("bad", ["public", ["public", ""], ["public", 7], [None]])
def test_refuses_anything_but_a_collection_of_names(bad):
    with pytest.raises(ProgrammingError):
        opteryx.session(unbilled_workspaces=bad)


def test_accepts_any_iterable_of_names():
    workspaces = (name for name in ["public", "job"])
    assert opteryx.session(unbilled_workspaces=workspaces).context.unbilled_workspaces == frozenset(
        {"public", "job"}
    )


@pytest.mark.parametrize("empty", [None, [], ()])
def test_unset_or_empty_bills_everything(empty):
    assert opteryx.session(unbilled_workspaces=empty).context.unbilled_workspaces == frozenset()


# --- the meter's rule --------------------------------------------------------


class _Connector:
    def __init__(self, workspace):
        self.workspace = workspace


class _Node:
    def __init__(self, relation="ws.c.d", workspace="ws"):
        self.relation = relation
        self.connector = _Connector(workspace)


def test_scan_workspace():
    assert dp._scan_workspace(_Node(workspace="Public")) == "public"
    assert dp._scan_workspace(_Node(workspace=None)) is None
    assert dp._scan_workspace(_Node(workspace="")) is None
    assert dp._scan_workspace(_Node(relation="$one_row", workspace="public")) is None

    class _NoConnector:
        relation = "x"
        connector = None

    assert dp._scan_workspace(_NoConnector()) is None


def test_billed_bytes():
    free = frozenset({"public"})
    assert dp._billed_bytes(_Node(workspace="public"), 123, free) == 0
    assert dp._billed_bytes(_Node(workspace="private"), 123, free) == MINIMUM_BILLED_BYTES
    assert dp._billed_bytes(_Node(workspace="public"), 123) == MINIMUM_BILLED_BYTES
    big = MINIMUM_BILLED_BYTES * 3
    assert dp._billed_bytes(_Node(workspace="private"), big, free) == big


def test_normalise_workspaces():
    assert dp.normalise_workspaces(None) == frozenset()
    assert dp.normalise_workspaces(["Public", "public", "JOB"]) == frozenset({"public", "job"})


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
