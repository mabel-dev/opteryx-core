# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

r"""
Plan Rewrite Rule - INTERSECT ALL / EXCEPT ALL To Window + Semi/Anti Join

Stage: Plan Rewriter (unbound plan, after the Relation Resolver, before the Binder)
Type: Correctness (no multiset set-operation operator exists; the DISTINCT forms
      lower in the Binder, these cannot because they insert a Window node)
Goal: Turn multiset INTERSECT ALL / EXCEPT ALL into ROW_NUMBER tagging plus a
      semi / anti join on (cols AND rn)

Order:
    After:  WindowToJoin (declaration order in the fixed-point loop; the ROW_NUMBER
            windows inserted here are ranking windows WindowToJoin does not match).
    Before: the Binder (binder/set_ops lowers the DISTINCT forms there, once the
            legs' output columns are positionally known).

Rewrite:
    L INTERSECT ALL R
    ->
    SELECT <cols> FROM
        (SELECT *, ROW_NUMBER() OVER (PARTITION BY <cols>) AS rn FROM L) l
        LEFT SEMI JOIN
        (SELECT *, ROW_NUMBER() OVER (PARTITION BY <cols>) AS rn FROM R) r
        ON l.<cols> = r.<cols> AND l.rn = r.rn
    (EXCEPT ALL: LEFT ANTI JOIN)

Multiset semantics need occurrence counts, which a plain semi/anti join (existence
only) cannot express. Tagging each row with its occurrence index within its
partition (all projected columns) and joining on (cols AND rn) turns the multiset
problem into an existence problem:

    INTERSECT ALL  ->  emit min(count_left, count_right) copies  (SEMI JOIN on rn)
    EXCEPT ALL     ->  emit max(count_left - count_right, 0)      (ANTI JOIN on rn)

The rn-th left copy matches a right row only if the right side has >= rn copies.

Plan transform for  L INTERSECT ALL R  (EXCEPT ALL is identical with anti join):

         SetOp(ALL)                       Project (drop $row_number)
        /          \                              |
       L            R          ==>          Join (semi/anti)
                                          ON  L.cols = R.cols AND L.rn = R.rn
                                          /                    \
                                  Window(rn over cols)   Window(rn over cols)
                                       |                       |
                                       L                       R

ROW_NUMBER here has NO ORDER BY — within a partition of identical rows any distinct
numbering is correct, which is exactly what the streaming WindowNode produces.

The legs are paired by POSITION, as SQL specifies and as the DISTINCT forms are
(binder/set_ops `_rewrite_setop_to_join`). Nothing here reads what a leg CALLS a
column: each leg is closed off as its own relation with its columns named
`$setop0, $setop1, ...` (what `(<leg>) AS x($setop0, ...)` would do), so literals,
computed columns and legs over several relations need nothing special:

    L  ->  Subquery $setop-a($setop0, ...)  ->  Window(rn)  ->  Join
    R  ->  Subquery $setop-b($setop0, ...)  ->  Window(rn)  ->  Join

The Project above the join gives the left leg's columns their names back, and is
published to the steps that restate them (`_publish_outputs`).

A wildcard leg is refused: its column count is not known until it is bound, so it
cannot be named by position here.
"""

from opteryx.compiled.structures.expressions import Expression
from opteryx.exceptions import UnsupportedSyntaxError
from opteryx.expression import NodeType
from opteryx.expression import format_expression
from opteryx.models import LogicalColumn
from opteryx.models import current_name_of
from opteryx.planner.logical_planner import LogicalPlan
from opteryx.planner.logical_planner import PlanStep
from opteryx.planner.logical_planner import LogicalPlanStepType
from opteryx.planner.plan_rewriter.strategies.rewrite_strategy import PlanRewriteContext
from opteryx.planner.plan_rewriter.strategies.rewrite_strategy import PlanRewriteStrategy
from opteryx.types import logical_type as _lt
from opteryx.utils import random_string
from opteryx.compiled.structures.expressions import And
from opteryx.compiled.structures.expressions import Comparison
from opteryx.compiled.structures.plan_steps import JoinStep
from opteryx.compiled.structures.plan_steps import ProjectStep
from opteryx.compiled.structures.plan_steps import SubqueryStep
from opteryx.compiled.structures.plan_steps import WindowStep

_ROW_NUMBER_NAME = "$row_number"


def _and(conditions: list) -> Expression:
    """Left-deep AND tree over a non-empty list of conditions."""
    node = conditions[0]
    for cond in conditions[1:]:
        and_node = And(do_not_create_column=True, arena=conditions[0].arena)
        and_node.left = node
        and_node.right = cond
        node = and_node
    return node


def _eq(left_rel: str, left_col: str, right_rel: str, right_col: str, *, arena) -> Expression:
    eq = Comparison(value="Eq", do_not_create_column=True, arena=arena)
    eq.left = LogicalColumn(
        node_type=NodeType.IDENTIFIER, source=left_rel, source_column=left_col, 
    arena=arena)
    eq.right = LogicalColumn(
        node_type=NodeType.IDENTIFIER, source=right_rel, source_column=right_col, 
    arena=arena)
    return eq


def _make_window(partition_relation: str, col_names: list, plan_context):
    """Build a ranking Window node that appends ROW_NUMBER over `col_names`."""
    rn_relation = f"$rownum-{random_string(6)}"
    rn_column = plan_context.columns.relation_column(
        rn_relation, _ROW_NUMBER_NAME, column_type=_lt.INT64
    )
    window = WindowStep()
    window.partition_by = [
        LogicalColumn(
            node_type=NodeType.IDENTIFIER, source=partition_relation, source_column=c, 
        arena=plan_context.expressions)
        for c in col_names
    ]
    window.order_by = []  # internal ROW_NUMBER has no ORDER BY
    # (kind, pre-minted SchemaColumn, params) — params is empty for ROW_NUMBER;
    # only LAG/LEAD carry argument expressions there.
    window.outputs = [("ROW_NUMBER", rn_column, [])]
    window.output_relation = rn_relation
    window.columns = []
    return window, rn_relation


def _insert_on_edge(plan: LogicalPlan, leg_nid: str, setop_nid: str, window) -> str:
    """Splice a node onto the edge leg_nid -> setop_nid."""
    leg = plan.relationship(leg_nid, setop_nid)
    window_nid = plan.add_node(window)
    plan.remove_edge(leg_nid, setop_nid, leg)
    plan.add_edge(leg_nid, window_nid)
    # The Window takes the leg's place, and its label.
    plan.add_edge(window_nid, setop_nid, leg)
    return window_nid


# The node types whose `columns` state a leg's output projection.
_LEG_PROJECTIONS = (
    LogicalPlanStepType.Project,
    LogicalPlanStepType.Union,
    LogicalPlanStepType.Intersect,
    LogicalPlanStepType.Except,
)


# Their `columns` are what they read, not an output list.
_PASSING_STEPS = (
    LogicalPlanStepType.Filter,
    LogicalPlanStepType.Order,
    LogicalPlanStepType.Limit,
    LogicalPlanStepType.Distinct,
)

_RESTATING_STEPS = (
    LogicalPlanStepType.Exit,
    LogicalPlanStepType.Subquery,
    LogicalPlanStepType.Union,
    LogicalPlanStepType.Intersect,
    LogicalPlanStepType.Except,
)


def _projection_node(plan: LogicalPlan, leg_nid: str):
    """The node stating a set-op leg's output projection.

    Above its projection a leg holds only column-less nodes (an ORDER BY, a LIMIT),
    so walk down through those. None when there is no single projection to find -
    the caller then leaves the set operation to fail loud later."""
    nid = leg_nid
    while True:
        node = plan[nid]
        if node.node_type in _LEG_PROJECTIONS and node.columns:
            return node
        below = plan.ingoing_edges(nid)
        if node.columns or len(below) != 1:
            return None
        nid = below[0][0]


def _is_wildcard(columns) -> bool:
    return any(column.node_type == NodeType.WILDCARD for column in columns)


def _spelling(columns) -> list:
    return [(format_expression(column), column.alias) for column in columns]


def _publish_outputs(plan: LogicalPlan, nid: str, declared: list, columns) -> None:
    """Hand `columns` to the steps above that restate the set operation's output.

    The planner gives the query's EXIT (or the derived table, or the set operation
    around it) the left leg's columns as written; those name relations that are now
    behind a boundary. A Project or anything else computing its own list ends the walk."""
    while consumers := plan.outgoing_edges(nid):
        nid = consumers[0][1]
        step = plan[nid]
        if (
            step.node_type == LogicalPlanStepType.Order
            and step.set_operation_columns is not None
            and _spelling(step.set_operation_columns) == declared
        ):
            # An ORDER BY over a set operation keeps its own copy of the output.
            step.set_operation_columns = columns
        if not step.columns or step.node_type in _PASSING_STEPS:
            continue
        if step.node_type not in _RESTATING_STEPS or _spelling(step.columns) != declared:
            return
        step.columns = columns
        if step.node_type in (LogicalPlanStepType.Exit, LogicalPlanStepType.Subquery):
            return


def _isolate_leg(plan: LogicalPlan, leg_nid: str, setop_nid: str, projection):
    """Close the leg off as its own relation, its columns named by position - the
    plan `(<leg>) AS $setop-x($setop0, $setop1, ...)` would give.

    Returns (relation name, column names, nid of the leg's new top)."""
    names = tuple(f"$setop{position}" for position in range(len(projection.columns)))
    boundary = SubqueryStep()
    boundary.alias = f"$setop-{random_string(6)}"
    # Shared with the leg, as a derived table's are with its subquery's.
    boundary.columns = projection.columns
    boundary.column_aliases = names
    return boundary.alias, list(names), _insert_on_edge(plan, leg_nid, setop_nid, boundary)


class IntersectExceptAllToWindowJoinStrategy(PlanRewriteStrategy):
    def should_i_run(self, plan: LogicalPlan) -> bool:
        return any(
            node.node_type in (LogicalPlanStepType.Intersect, LogicalPlanStepType.Except)
            and node.modifier == "All"
            for _, node in plan.nodes(True)
        )

    def visit(self, node: PlanStep, context: PlanRewriteContext) -> PlanRewriteContext:
        if not context.rewritten_plan:
            context.rewritten_plan = context.pre_rewrite_tree.copy()

        if (
            node.node_type in (LogicalPlanStepType.Intersect, LogicalPlanStepType.Except)
            and node.modifier == "All"
        ):
            context.bag.setdefault("all_nodes", []).append(context.node_id)

        return context

    def complete(self, plan: LogicalPlan, context: PlanRewriteContext) -> LogicalPlan:
        # Innermost first: an outer set operation reads the inner one's Project.
        for nid in reversed(context.bag.get("all_nodes", [])):
            setop = plan[nid]
            is_except = setop.node_type == LogicalPlanStepType.Except

            left_leg, right_leg = plan.legs(nid)

            left_node, right_node = _projection_node(plan, left_leg), _projection_node(plan, right_leg)
            if any(
                leg is not None and _is_wildcard(leg.columns)
                for leg in (setop, left_node, right_node)
            ):
                operator = "EXCEPT" if is_except else "INTERSECT"
                raise UnsupportedSyntaxError(
                    f"{operator} ALL does not support SELECT *; name the columns on both sides."
                )

            if left_node is None or right_node is None:
                # Not rewritable: the set op stays, and fails loud where nothing can
                # execute it. The planner has already refused unequal column counts.
                continue

            outputs = left_node.columns
            declared = _spelling(setop.columns)

            # Each leg becomes a relation of its own whose columns are named by
            # POSITION: the join and the windows then never depend on what a leg
            # happened to call a column, and a literal has no name to call it.
            left_rel, left_keys, left_top = _isolate_leg(plan, left_leg, nid, left_node)
            right_rel, right_keys, right_top = _isolate_leg(plan, right_leg, nid, right_node)

            left_window, left_rn_rel = _make_window(left_rel, left_keys, context.plan_context)
            right_window, right_rn_rel = _make_window(right_rel, right_keys, context.plan_context)
            _insert_on_edge(plan, left_top, nid, left_window)
            _insert_on_edge(plan, right_top, nid, right_window)

            # Join: cols equal across sides AND occurrence indices equal.
            arena = plan.plan_context.expressions
            conditions = [
                _eq(left_rel, left_key, right_rel, right_key, arena=arena)
                for left_key, right_key in zip(left_keys, right_keys)
            ]
            conditions.append(
                _eq(left_rn_rel, _ROW_NUMBER_NAME, right_rn_rel, _ROW_NUMBER_NAME, arena=arena)
            )

            join = JoinStep()
            # not-distinct on BOTH the value columns and $row_number: the ALL forms
            # compare rows the same way the DISTINCT forms do, they just count
            # occurrences as well. $row_number is never NULL, so the rule only ever
            # bites on the value columns — which is exactly where it is needed.
            join.type = ("left anti not-distinct" if is_except
                         else "left semi not-distinct")
            join.on = _and(conditions)
            join.using = None
            join.left_relation_names = [left_rel, left_rn_rel]
            join.right_relation_names = [right_rel, right_rn_rel]
            join.columns = []
            plan[nid] = join

            # Drop the row-number column and give the left leg's columns their names back.
            project = ProjectStep()
            project.columns = [
                LogicalColumn(
                    node_type=NodeType.IDENTIFIER,
                    source=left_rel,
                    source_column=key,
                    alias=column.alias or column.query_column or current_name_of(column),
                    arena=context.plan_context.expressions,
                )
                for key, column in zip(left_keys, outputs)
            ]
            project.passthrough_columns = []
            _publish_outputs(plan, plan.insert_node_after(project, nid), declared, project.columns)

        return plan
