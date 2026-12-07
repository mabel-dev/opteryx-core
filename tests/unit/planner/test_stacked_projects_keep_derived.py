"""A Project stacked on another Project must keep the columns the first one computed.

`visit_project` moves the columns a Project computes from `$derived` to `$project`.
It used to ASSIGN `$project`, so a second Project replaced the first one's schema,
and every column the first one computed and the second one kept became unreachable
above it. Nothing could name it again: ORDER BY, the EXIT, a later Project.

SQL never stacks Projects in one scope. The OData service does:
`$apply=compute(id mod 3 as b)/groupby((b), aggregate($count as c))` + `$select=b,c`
is Project(*, id % 3 AS b) -> AggregateAndGroup(b) -> Project(b, c) -> Exit(b, c),
and the EXIT died with "Column *b* cannot be found".

Hand-built like ODataLogicalPlanBuilder, as in test_exit_binds_derived_columns.py,
because going through SQL does not reproduce it.
"""

import pytest

from opteryx.compiled.structures.expressions import Aggregator
from opteryx.compiled.structures.expressions import BinaryOperator
from opteryx.compiled.structures.expressions import Literal
from opteryx.compiled.structures.expressions import LogicalColumn
from opteryx.compiled.structures.expressions import Wildcard
from opteryx.compiled.structures.plan_steps import AggregateAndGroupStep
from opteryx.compiled.structures.plan_steps import ExitStep
from opteryx.compiled.structures.plan_steps import OrderStep
from opteryx.compiled.structures.plan_steps import ProjectStep
from opteryx.compiled.structures.plan_steps import ScanStep
from opteryx.expression import NodeType
from opteryx.planner import execute_logical_plan
from opteryx.planner.logical_planner import LogicalPlan
from opteryx.planner.plan_context import PlanContext
from opteryx.types.logical_type import INT64


def _ident(name, arena):
    column = LogicalColumn(node_type=NodeType.IDENTIFIER, source_column=name, source=None, alias=None, arena=arena)
    column.query_column = name
    return column


def _count(alias, arena):
    return Aggregator(value="COUNT", parameters=[Wildcard(arena=arena)], alias=alias, arena=arena)


def _plan(*, output_project: bool, order: bool, exit_names):
    plan_context = PlanContext()
    plan = LogicalPlan(plan_context)
    arena = plan_context.expressions

    def chain(step, previous):
        step_id = plan.add_node(step)
        if previous is not None:
            plan.add_edge(previous, step_id)
        return step_id

    scan = ScanStep()
    scan.relation = "$planets"
    scan.alias = "$planets"
    scan.hints = []
    last = chain(scan, None)

    bucket = BinaryOperator(
        value="Modulo",
        left=_ident("id", arena),
        right=Literal(value=3, type=INT64, arena=arena),
        alias="b",
        arena=arena,
    )
    last = chain(ProjectStep(columns=[Wildcard(arena=arena), bucket], passthrough_columns=[], except_columns=[]), last)

    groups = [_ident("b", arena)]
    aggregate = AggregateAndGroupStep()
    aggregate.groups = groups
    aggregate.aggregates = [_count("c", arena)]
    aggregate.projection = groups + list(aggregate.aggregates)
    last = chain(aggregate, last)

    if output_project:
        last = chain(
            ProjectStep(columns=[_ident("b", arena), _count("c", arena)], passthrough_columns=[], except_columns=[]),
            last,
        )
    if order:
        last = chain(OrderStep(order_by=[(_ident("b", arena), True, True)]), last)

    exit_node = ExitStep()
    exit_node.columns = [_ident(name, arena) for name in exit_names]
    chain(exit_node, last)
    return plan


def _rows(plan):
    morsels, _ = execute_logical_plan(plan)
    rows = []
    for morsel in morsels:
        morsel.materialize()
        names = [n.decode() if isinstance(n, bytes) else n for n in morsel.column_names]
        columns = [morsel.column(n).to_pylist() for n in names]
        rows += [dict(zip(names, values)) for values in zip(*columns)]
    return rows


EXPECTED = [{"b": 0, "c": 3}, {"b": 1, "c": 3}, {"b": 2, "c": 3}]


def test_exit_names_a_column_the_first_project_computed():
    rows = _rows(_plan(output_project=True, order=False, exit_names=["b", "c"]))
    assert sorted(rows, key=lambda r: r["b"]) == EXPECTED


def test_order_by_a_column_the_first_project_computed():
    assert _rows(_plan(output_project=True, order=True, exit_names=["b", "c"])) == EXPECTED


def test_single_project_unchanged():
    """No second Project: the shape that always worked."""
    assert _rows(_plan(output_project=False, order=True, exit_names=["b", "c"])) == EXPECTED


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
