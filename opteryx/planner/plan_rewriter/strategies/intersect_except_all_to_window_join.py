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
(binder/set_ops `_rewrite_setop_to_join`): column i of the left leg against column i
of the right, each leg's Window partitioned by its OWN columns. This used to key
everything on the LEFT leg's names, so `SELECT name, id ... INTERSECT ALL SELECT id,
name ...` compared name with name and answered every row, `SELECT id ... INTERSECT ALL
SELECT planetId ...` died looking for `id` on the right, and a left leg naming one
column twice (`SELECT name, ..., name AS m`) put that name in the dropping Project
twice and was refused as ambiguous.

INTERSECT ALL / EXCEPT ALL with wildcard or unresolvable column names are left for
a later stage (the column names are needed to build the partition / join keys).
"""

from opteryx.compiled.structures.expressions import Expression
from opteryx.expression import NodeType
from opteryx.models import LogicalColumn
from opteryx.planner.logical_planner import LogicalPlan
from opteryx.planner.logical_planner import PlanStep
from opteryx.planner.logical_planner import LogicalPlanStepType
from opteryx.planner.plan_rewriter.strategies._set_op_join_common import column_names as _column_names
from opteryx.planner.plan_rewriter.strategies._set_op_join_common import live_relations
from opteryx.planner.plan_rewriter.strategies.rewrite_strategy import PlanRewriteContext
from opteryx.planner.plan_rewriter.strategies.rewrite_strategy import PlanRewriteStrategy
from opteryx.types import logical_type as _lt
from opteryx.utils import random_string
from opteryx.compiled.structures.expressions import And
from opteryx.compiled.structures.expressions import Comparison
from opteryx.compiled.structures.plan_steps import JoinStep
from opteryx.compiled.structures.plan_steps import ProjectStep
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


def _subtree_scans(plan: LogicalPlan, start_nid: str) -> set:
    """Collect the scan aliases reachable upward from a node (its branch's relations)."""
    out: set = set()
    seen: set = set()
    stack = [start_nid]
    while stack:
        cur = stack.pop()
        if cur in seen:
            continue
        seen.add(cur)
        node = plan[cur]
        if node.node_type == LogicalPlanStepType.Scan and node.alias:
            out.add(node.alias)
        for upstream_nid, _, _ in plan.ingoing_edges(cur):
            stack.append(upstream_nid)
    return out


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


def _insert_window_on_edge(plan: LogicalPlan, leg_nid: str, setop_nid: str, window) -> str:
    """Splice a Window node onto the edge leg_nid -> setop_nid."""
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


def _leg_columns(plan: LogicalPlan, leg_nid: str):
    """The columns a set-op leg projects, read off the leg's top projection.

    The leg's EXIT, which declared them, was removed when the set operation was
    planned. Above its projection a leg holds only column-less nodes (an ORDER BY,
    a LIMIT), so walk down through those. None when there is no single projection
    to find - the caller then leaves the node to fail loud later."""
    nid = leg_nid
    while True:
        node = plan[nid]
        if node.node_type in _LEG_PROJECTIONS and node.columns:
            return node.columns
        below = plan.ingoing_edges(nid)
        if node.columns or len(below) != 1:
            return None
        nid = below[0][0]


class IntersectExceptAllToWindowJoinStrategy(PlanRewriteStrategy):
    def should_i_run(self, plan: LogicalPlan) -> bool:
        return any(
            node.node_type in (LogicalPlanStepType.Intersect, LogicalPlanStepType.Except)
            and node.modifier == "All"
            and _column_names(node.columns) is not None
            for _, node in plan.nodes(True)
        )

    def visit(self, node: PlanStep, context: PlanRewriteContext) -> PlanRewriteContext:
        if not context.rewritten_plan:
            context.rewritten_plan = context.pre_rewrite_tree.copy()

        if (
            node.node_type in (LogicalPlanStepType.Intersect, LogicalPlanStepType.Except)
            and node.modifier == "All"
            and _column_names(node.columns) is not None
        ):
            context.bag.setdefault("all_nodes", []).append(context.node_id)

        return context

    def complete(self, plan: LogicalPlan, context: PlanRewriteContext) -> LogicalPlan:
        for nid in context.bag.get("all_nodes", []):
            setop = plan[nid]
            is_except = setop.node_type == LogicalPlanStepType.Except
            left_names = _column_names(setop.columns)

            live_left = live_relations(plan, nid, setop.left_relation_names)
            live_right = live_relations(plan, nid, setop.right_relation_names)

            # Identify which incoming edge is the left leg and which is the right.
            left_set = set(setop.left_relation_names)
            left_leg = right_leg = None
            for child, _, _ in plan.ingoing_edges(nid):
                if _subtree_scans(plan, child) & left_set:
                    left_leg = child
                else:
                    right_leg = child

            right_columns = _leg_columns(plan, right_leg)
            right_names = None if right_columns is None else _column_names(right_columns)
            if right_names is None or len(right_names) != len(left_names):
                # Not rewritable: the set op stays, and fails loud where nothing can
                # execute it. The planner has already refused unequal column counts.
                continue

            # Column i of the left leg against column i of the right. A leg naming one
            # column at two positions (`name, ..., name AS m`) gives a repeated pair or
            # a repeated name; each is needed once.
            pairs = list(dict.fromkeys(zip(left_names, right_names)))
            left_keys = list(dict.fromkeys(left_names))
            right_keys = list(dict.fromkeys(right_names))

            # ROW_NUMBER over each leg's own projected columns.
            left_window, left_rn_rel = _make_window(live_left[0], left_keys, context.plan_context)
            right_window, right_rn_rel = _make_window(live_right[0], right_keys, context.plan_context)
            _insert_window_on_edge(plan, left_leg, nid, left_window)
            _insert_window_on_edge(plan, right_leg, nid, right_window)

            # Join: cols equal across sides AND occurrence indices equal.
            conditions = []
            for left_rel in live_left:
                for right_rel in live_right:
                    for left_col, right_col in pairs:
                        conditions.append(_eq(left_rel, left_col, right_rel, right_col, arena=plan.plan_context.expressions))
            conditions.append(
                _eq(left_rn_rel, _ROW_NUMBER_NAME, right_rn_rel, _ROW_NUMBER_NAME, arena=plan.plan_context.expressions)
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
            join.left_relation_names = list(live_left) + [left_rn_rel]
            join.right_relation_names = list(live_right) + [right_rn_rel]
            join.columns = []
            plan[nid] = join

            # Drop the row-number column from the output.
            project = ProjectStep()
            project.columns = [
                LogicalColumn(node_type=NodeType.IDENTIFIER, source=None, source_column=c, arena=context.plan_context.expressions)
                for c in left_keys
            ]
            project.passthrough_columns = []
            plan.insert_node_after(project, nid)

        return plan
