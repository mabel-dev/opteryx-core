# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""`execute_logical_plan(max_read_bytes=...)` - a caller's ceiling on what a plan may read.

A service that builds its own logical plans (the OData service) has no SQL text to
estimate from, and a wide `SELECT *` over a large table can take its instance down. The
engine already knows, at plan time, how many bytes a plan will read; this lets the caller
refuse above a number it chooses. Refusal is before any physical plan or IO, and nothing
is refused unless the caller asks.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

from opteryx.compiled.structures.expressions import Wildcard
from opteryx.compiled.structures.plan_steps import ExitStep
from opteryx.compiled.structures.plan_steps import ScanStep
from opteryx.exceptions import QueryTooLargeError
from opteryx.exceptions import SqlError
from opteryx.models import QueryTelemetry
from opteryx.planner import execute_logical_plan
from opteryx.planner.plan_context import PlanContext
from opteryx.planner.logical_planner import LogicalPlan

PARQUET = "testdata.flat.formats.parquet"


def _scan_everything(relation=PARQUET):
    """Scan -> Exit(*), the plan an OData read with no $select builds."""
    plan_context = PlanContext()
    plan = LogicalPlan(plan_context)
    scan = ScanStep()
    scan.relation = relation
    scan.alias = "t"
    scan.hints = []
    scan_id = plan.add_node(scan)
    exit_node = ExitStep()
    exit_node.columns = [Wildcard(arena=plan_context.expressions)]
    exit_id = plan.add_node(exit_node)
    plan.add_edge(scan_id, exit_id)
    return plan


def _rows(plan, **kwargs):
    morsels, _ = execute_logical_plan(plan, **kwargs)
    return sum(m.num_rows for m in morsels)


def _planned_read_bytes():
    """The plan-time figure, read off the refusal a limit of zero provokes. Not off the
    telemetry after a run: execution replaces the plan's estimate with what it measured."""
    with pytest.raises(QueryTooLargeError) as caught:
        execute_logical_plan(_scan_everything(), max_read_bytes=0)
    return caught.value.read_bytes


def test_the_fixture_reads_something():
    # The tests below mean nothing over a plan that reads zero bytes.
    assert _planned_read_bytes() > 0


def test_no_limit_refuses_nothing():
    assert _rows(_scan_everything()) > 0


def test_a_plan_over_the_limit_is_refused_before_it_runs():
    planned = _planned_read_bytes()
    with pytest.raises(QueryTooLargeError) as caught:
        execute_logical_plan(_scan_everything(), max_read_bytes=planned - 1)
    assert caught.value.read_bytes == planned
    assert caught.value.limit == planned - 1
    assert "GB" in str(caught.value)


def test_a_plan_at_the_limit_runs():
    planned = _planned_read_bytes()
    assert _rows(_scan_everything(), max_read_bytes=planned) > 0


def test_it_is_an_sql_error_so_existing_handlers_still_catch_it():
    assert issubclass(QueryTooLargeError, SqlError)


def test_a_reused_telemetry_does_not_carry_earlier_plans_into_the_comparison():
    planned = _planned_read_bytes()
    telemetry = QueryTelemetry("reused")
    for _ in range(3):
        # A limit of exactly one plan's bytes: were the second plan compared on the
        # running total it would be over, and raise.
        morsels, _ = execute_logical_plan(_scan_everything(), telemetry=telemetry, max_read_bytes=planned)
        for _m in morsels:
            pass


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
