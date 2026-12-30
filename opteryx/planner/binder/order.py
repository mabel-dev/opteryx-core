# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

from typing import Optional
from typing import Tuple

from opteryx.compiled.structures.expressions import Expression
from opteryx.compiled.structures.plan_steps import PlanStep
from opteryx.exceptions import UnsupportedSyntaxError
from opteryx.expression import NodeType
from opteryx.models import LogicalColumn
from opteryx.planner.binder.binder import inner_binder
from opteryx.planner.binder.binding_context import BindingContext
from opteryx.planner.binder.project import project_below
from opteryx.planner.logical_planner import LogicalPlanStepType
from opteryx.planner.logical_planner.logical_planner import set_operation_sort_position


def _resolve_wildcard_order_position(
    node: Expression, project: Optional[PlanStep], context: BindingContext
) -> Expression:
    """Resolve an ORDER BY position logical_planner deferred over a wildcard.

    `project` is the SELECT's Project, whose columns are the expanded SELECT list. A bare
    `SELECT *` has none, and the rest of this describes that case.

    `SELECT *` has no fixed column list at plan time -- it is one WILDCARD
    placeholder that only becomes real columns once the source schema is bound
    (see `visit_exit`'s bare-wildcard branch in `binder/project.py`) -- so
    `inner_query_planner` cannot validate or resolve `ORDER BY <position>`
    against it and leaves the integer literal in place, flagged
    `is_wildcard_order_position`. By the time this runs, the schema IS bound,
    so the position is resolved the same way `*` itself is: flatten every
    bound relation's columns in schema order, skipping `$derived` (binder
    scratch space, never part of a real `*`) and deduping on
    (identity, name) the same way a column reachable through more than one
    schema key (shared/view schemas) is deduped there.
    """
    position = int(node.value)
    if project is not None:
        if position <= len(project.columns):
            return project.columns[position - 1]
        raise UnsupportedSyntaxError(
            f"**ORDER BY** position {position} is out of range — **SELECT** has {len(project.columns)} column(s). "
            "Positions count the **SELECT** columns and start at 1."
        )
    seen_identities = set()
    ordinal = 0
    for name, schema in context.schemas.items():
        if name == "$derived":
            continue
        for schema_col in schema.columns:
            if (schema_col.identity, schema_col.name) in seen_identities:
                continue
            seen_identities.add((schema_col.identity, schema_col.name))
            ordinal += 1
            if ordinal == position:
                return LogicalColumn(
                    node_type=NodeType.IDENTIFIER,
                    source_column=schema_col.name,
                    source=None,
                    alias=schema_col.name,
                    schema_column=schema_col,
                    arena=context.plan_context.expressions,
                )
    raise UnsupportedSyntaxError(
        f"**ORDER BY** position {position} is out of range — **SELECT** has {ordinal} column(s). "
        "Positions count the **SELECT** columns and start at 1."
    )


def _set_operation_below(graph, node: PlanStep) -> PlanStep:
    """The bound step producing the result `node` sorts: the set operation, or what it was
    rewritten to. A DISTINCT between them carries no columns of its own."""
    nid = next(nid for nid, step in graph.nodes(True) if step is node)
    while True:
        nid = graph.ingoing_edges(nid)[0][0]
        if graph[nid].node_type != LogicalPlanStepType.Distinct:
            return graph[nid]


def visit_order(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    if node.set_operation_columns is not None:
        set_operation = _set_operation_below(self.graph, node)
        if set_operation.node_type == LogicalPlanStepType.Union:
            # Settled by visit_union: coerced types, one identity per output position.
            output = set_operation.columns
        else:
            # INTERSECT and EXCEPT are joins by now; expand the output as the EXIT will.
            from opteryx.planner.binder.project import visit_exit

            node.columns = node.set_operation_columns
            node, context = visit_exit(self, node, context)
            output = node.columns
        names = [column.alias for column in output]
        node.order_by = [
            (output[set_operation_sort_position(key, names) - 1], ascending, nulls_first)
            for key, ascending, nulls_first in node.order_by
        ]
        node.set_operation_columns = None

    order_by = []
    columns = []
    for column, ascending, nulls_first in node.order_by:
        if column.node_type == NodeType.LITERAL and column.is_wildcard_order_position:
            column = _resolve_wildcard_order_position(
                column, project_below(self.graph, node), context
            )
        bound_column, context = inner_binder(column, context)

        order_by.append((bound_column, bool(ascending), bool(nulls_first)))
        columns.append(bound_column)

    node.order_by = order_by
    node.columns = columns
    return node, context
