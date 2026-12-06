# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Optimization Rule - Outer Join Simplification

Type: Heuristic
Goal: An outer join whose null-extended rows a WHERE conjunct always rejects is an
      inner join; as one it can be reordered, have its legs swapped, and reach the
      join orderer

Order:
    After:  SplitConjunctivePredicates (each WHERE conjunct is its own Filter).
    Before: ExplicitJoinChainLowering and JoinPlanning, which only order inner/cross
            joins; PredicatePushdown, which may then push the now-legal conjuncts below.

Rewrite:
    FROM ss LEFT OUTER JOIN sr ON (sr.k = ss.k), reason
    WHERE sr.reason_sk = r.reason_sk AND ...
    ->
    FROM ss INNER JOIN sr ON (sr.k = ss.k), reason WHERE ...
        -- a null-extended row has sr.reason_sk NULL, `NULL = x` is never TRUE, so the
        -- Filter drops every row the outer join added (TPC-DS Q93, Q49)

A conjunct rejects the null-extended rows when it is a comparison (=, <>, <, <=, >,
>=) with a bare column of the null-supplying side as an operand, or `col IS NOT NULL`
on one. Nothing looser: an expression over the column (COALESCE, CASE, IS NULL) can be
TRUE on NULL.

The Filter must sit above the join on a path that cannot itself null-extend the join's
rows: other Filters, inner/cross joins, and the PRESERVED leg of an outer, semi or anti
join. Any other step (Project, Aggregate, Subquery, the null-supplying leg of another
outer join) ends the search for that join — a renamed or recomputed column is not
followed. Applied to a fixpoint, so a join converted above opens the path for one below.

LEFT OUTER and RIGHT OUTER only. FULL OUTER (which could become LEFT/RIGHT/INNER) and
USING joins (whose merged key column is a COALESCE of both legs) are left alone.
"""

from typing import Set

from opteryx.compiled.planner.plan_graph import EdgeRole
from opteryx.expression import NodeType
from opteryx.expression import get_all_nodes_of_type
from opteryx.planner.logical_planner.logical_planner import LogicalPlan
from opteryx.planner.logical_planner.logical_planner import LogicalPlanStepType
from opteryx.planner.logical_planner.logical_planner import PlanStep

from .optimization_strategy import OptimizationStrategy
from .optimization_strategy import OptimizerContext

_NULL_PROPAGATING_COMPARISONS = frozenset({"Eq", "NotEq", "Lt", "LtEq", "Gt", "GtEq"})

# Join types a Filter may look through, and the leg it must arrive by (None = either).
_PRESERVED_LEG = {
    "inner": None,
    "cross join": None,
    "left outer": EdgeRole.LEFT,
    "left semi": EdgeRole.LEFT,
    "left anti": EdgeRole.LEFT,
    "right outer": EdgeRole.RIGHT,
}


def _is_simplifiable(node: PlanStep) -> bool:
    return (
        node.node_type == LogicalPlanStepType.Join
        and node.type in ("left outer", "right outer")
        and not node.using
    )


def _null_side(node: PlanStep):
    """(null-supplying relations, preserved relations) of an outer join."""
    if node.type == "left outer":
        return set(node.right_relation_names or ()), set(node.left_relation_names or ())
    return set(node.left_relation_names or ()), set(node.right_relation_names or ())


def _flatten_and(condition):
    while condition.node_type == NodeType.NESTED:
        condition = condition.centre
    if condition.node_type == NodeType.AND:
        return _flatten_and(condition.left) + _flatten_and(condition.right)
    return [condition]


def _is_null_side_column(expression, null_side: Set[str], preserved: Set[str]) -> bool:
    """A bare column from the null-supplying leg — placed by its source and its schema
    column's origin, and by neither on the preserved leg."""
    if expression is None or expression.node_type != NodeType.IDENTIFIER:
        return False
    names = {expression.source}
    if expression.schema_column is not None:
        names.update(expression.schema_column.origin or ())
    return bool(names & null_side) and not names & preserved


def _rejects_nulls(conjunct, null_side: Set[str], preserved: Set[str]) -> bool:
    if conjunct.node_type == NodeType.COMPARISON_OPERATOR:
        return conjunct.value in _NULL_PROPAGATING_COMPARISONS and (
            _is_null_side_column(conjunct.left, null_side, preserved)
            or _is_null_side_column(conjunct.right, null_side, preserved)
        )
    if conjunct.node_type == NodeType.UNARY_OPERATOR and conjunct.value == "IsNotNull":
        return _is_null_side_column(conjunct.centre, null_side, preserved)
    return False


def _rejecting_filter_above(plan: LogicalPlan, join_id: str, join: PlanStep):
    """The id of a Filter above `join_id` holding a conjunct that rejects the join's
    null-extended rows, or None."""
    null_side, preserved = _null_side(join)
    frontier = [join_id]
    seen = set()
    while frontier:
        nid = frontier.pop()
        for _, parent_id, role in plan.outgoing_edges(nid):
            if parent_id in seen:
                continue
            seen.add(parent_id)
            parent = plan[parent_id]
            if parent.node_type == LogicalPlanStepType.Filter:
                if parent.condition is not None and any(
                    _rejects_nulls(c, null_side, preserved) for c in _flatten_and(parent.condition)
                ):
                    return parent_id
                frontier.append(parent_id)
            elif parent.node_type == LogicalPlanStepType.Join and parent.type in _PRESERVED_LEG:
                leg = _PRESERVED_LEG[parent.type]
                if leg is None or role == leg:
                    frontier.append(parent_id)
    return None


class OuterJoinSimplificationStrategy(OptimizationStrategy):
    optimization_technique = "heuristic"

    def visit(self, node: PlanStep, context: OptimizerContext) -> OptimizerContext:
        return context

    def complete(self, plan: LogicalPlan, context: OptimizerContext) -> LogicalPlan:
        changed = True
        while changed:
            changed = False
            for join_id, join in list(plan.steps_of((LogicalPlanStepType.Join,))):
                if not _is_simplifiable(join):
                    continue
                filter_id = _rejecting_filter_above(plan, join_id, join)
                if filter_id is None:
                    continue
                self.record_decision(
                    f"outer join simplification ({join_id})",
                    f"{join.type} -> inner: Filter {filter_id} rejects its null-extended rows",
                )
                join.type = "inner"
                plan[join_id] = join
                changed = True
        return plan

    def should_i_run(self, plan: LogicalPlan) -> bool:
        return any(_is_simplifiable(node) for _, node in plan.steps_of((LogicalPlanStepType.Join,)))
