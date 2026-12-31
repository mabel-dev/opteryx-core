# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Optimization Rule - Count First for Top Groups

Type: Cost-based (`optimization_technique = "cost"`)
Goal: Reduce state — a top-N by COUNT(*) over very many groups keeps its other
      aggregates for the N winners only

Order:
    After:  PredicatePushdown (requires predicates-pushed): a filter is on the scan or
            above it, and either declines. SemiJoinReducer, which would otherwise see
            the join made here.
    Before: ProjectionPushdown (each scan is pruned to its own columns), JoinAlgorithm.

Rewrite:
    SELECT k, j, COUNT(*) AS c, SUM(x) FROM t GROUP BY k, j ORDER BY c DESC LIMIT 10
    ->
    SELECT k, j, COUNT(*) AS c, SUM(x)
      FROM t LEFT SEMI JOIN (SELECT k, j, COUNT(*) AS c FROM t
                              GROUP BY k, j ORDER BY c DESC LIMIT 10) w ON t.k = w.k
     GROUP BY k, j ORDER BY c DESC LIMIT 10

SOUNDNESS. Every row of a winning group passes the join, so its aggregates are exact.
Joining on one key also passes groups that share it; they are complete too, and none
counts more than the winners, so the original ORDER BY / LIMIT above still answers. The
key must be proven free of NULLs: a semi join would lose a NULL winner. An aggregate that
can raise, or an expression over the groups, is refused: it would stop raising for the
groups that lose.

COST. The table is read twice, and both reads are billed (architect, 2026-12-30). It pays
only when the first pass drops a lot of aggregate state: many groups and no filter. Measured 2026-12-30 (Mac, 50M rows, one
integer key): 0.60x at 100,000 groups, 0.25-0.41x from 300,000, but 1.4x SLOWER at 10,000;
on ClickBench 1.6x slower over a filtered read (Q31).
Worst case seen, 1.3-1.5x slower: a two-key group whose winning join-key value holds half
the rows, so the second read skips only half.
"""

from opteryx.compiled.planner.plan_graph import EdgeRole
from opteryx.compiled.structures.expressions import Comparison
from opteryx.compiled.structures.plan_steps import JoinStep
from opteryx.expression import NodeType
from opteryx.planner.binder.join_helpers import extract_join_fields
from opteryx.planner.logical_planner import LogicalPlan
from opteryx.planner.logical_planner import LogicalPlanStepType
from opteryx.planner.logical_planner import PlanStep
from opteryx.types.logical_type import LogicalCategory
from opteryx.types.schema import RelationSchema

from draken.draken_native import DrakenType

from .optimization_strategy import OptimizationStrategy
from .optimization_strategy import OptimizerContext

# The most winners the second read filters for.
_MAX_LIMIT = 1000
# The fewest distinct values the join key must have. The rewrite pays from under 100,000,
# but a file that states no distinct count is estimated from its value range, which
# overstates (RegionID in ClickBench's own files: 131,070 for 9,040).
_MIN_KEY_VALUES = 500_000
# SUM / AVG of these cannot leave INT64 below 2^31 rows.
_NARROW = frozenset(
    {
        DrakenType.INT8,
        DrakenType.INT16,
        DrakenType.INT32,
        DrakenType.UINT8,
        DrakenType.UINT16,
        DrakenType.UINT32,
    }
)
_MAX_SUM_ROWS = 1 << 31


def _is_count_star(aggregate) -> bool:
    return (
        aggregate.value == "COUNT"
        and aggregate.duplicate_treatment != "Distinct"
        and len(aggregate.parameters or ()) == 1
        and aggregate.parameters[0].node_type == NodeType.WILDCARD
    )


def _cannot_raise(aggregate) -> bool:
    if aggregate.duplicate_treatment == "Distinct" or len(aggregate.parameters or ()) != 1:
        return False
    operand = aggregate.parameters[0]
    if operand.node_type != NodeType.IDENTIFIER or operand.schema_column is None:
        return False
    if aggregate.value in ("COUNT", "MIN", "MAX"):
        return True
    return (
        aggregate.value in ("SUM", "AVG")
        and operand.schema_column.column_type.physical in _NARROW
    )


class CountFirstTopGroupsStrategy(OptimizationStrategy):
    optimization_technique = "cost"
    requires = ("predicates-pushed",)

    def should_i_run(self, plan: LogicalPlan) -> bool:
        return all(
            plan.has_step(kind)
            for kind in (
                LogicalPlanStepType.Limit,
                LogicalPlanStepType.Order,
                LogicalPlanStepType.AggregateAndGroup,
            )
        )

    def visit(self, node: PlanStep, context: OptimizerContext) -> OptimizerContext:
        return context

    def complete(self, plan: LogicalPlan, context: OptimizerContext) -> LogicalPlan:
        # Graph inserts are deferred: mutating during the walk corrupts it.
        for limit_nid, _step in list(plan.steps_of((LogicalPlanStepType.Limit,))):
            plan = self._rewrite(plan, limit_nid, context.plan_context)
        return plan

    def _rewrite(self, plan: LogicalPlan, limit_nid, plan_context) -> LogicalPlan:
        from opteryx.planner.relation_resolver import copy_sub_plan
        from opteryx.planner.relation_resolver import rename_relations
        from opteryx.planner.relation_resolver import subplan_rooted_at

        limit = plan[limit_nid]
        if limit.offset or not limit.limit or limit.limit > _MAX_LIMIT:
            return plan

        # Limit <- Order <- Project* <- AggregateAndGroup <- Scan, nothing else.
        chain = {}
        nid = limit_nid
        while True:
            providers = plan.ingoing_edges(nid)
            if len(providers) != 1:
                return plan
            parent, (nid, _target, relation) = nid, providers[0]
            kind = plan[nid].node_type
            if kind == LogicalPlanStepType.Project and LogicalPlanStepType.Order in chain:
                # An expression here runs for every group, and may raise for a loser.
                if any(
                    column.node_type not in (NodeType.IDENTIFIER, NodeType.AGGREGATOR)
                    for column in plan[nid].columns
                ):
                    return plan
                continue
            if kind in chain:
                return plan
            chain[kind] = nid
            if kind == LogicalPlanStepType.Scan:
                break
            if kind not in (LogicalPlanStepType.Order, LogicalPlanStepType.AggregateAndGroup):
                return plan
        if len(chain) != 3:
            return plan
        scan_nid = chain[LogicalPlanStepType.Scan]
        aggregate_nid = chain[LogicalPlanStepType.AggregateAndGroup]
        if parent != aggregate_nid:
            return plan
        order = plan[chain[LogicalPlanStepType.Order]]
        aggregate = plan[aggregate_nid]
        scan = plan[scan_nid]

        if aggregate.having_condition is not None or aggregate.grouping_sets:
            return plan
        if len(order.order_by) != 1 or order.order_by[0][1]:
            return plan
        ordered = order.order_by[0][0].schema_column
        count = None
        for candidate in aggregate.aggregates:
            if _is_count_star(candidate):
                if ordered is not None and candidate.schema_column.identity == ordered.identity:
                    count = candidate
            elif not _cannot_raise(candidate):
                return plan
        if count is None or all(_is_count_star(a) for a in aggregate.aggregates):
            return plan

        key = self._join_key(scan_nid, scan, aggregate, plan_context.statistics)
        if key is None:
            return plan

        winners = copy_sub_plan(subplan_rooted_at(plan, limit_nid))
        rename_relations(winners, plan_context=plan_context)
        for copy_nid, step in list(winners.nodes(True)):
            if step.node_type == LogicalPlanStepType.Project:
                winners.remove_node(copy_nid, heal=True)
            elif step.node_type == LogicalPlanStepType.AggregateAndGroup:
                kept = next(
                    a
                    for a in step.aggregates
                    if a.schema_column.identity == count.schema_column.identity
                )
                step.aggregates = [kept]
                step.projection = list(step.groups) + [kept]
                step.columns = [kept] + list(step.groups)
                winners[copy_nid] = step
            elif step.node_type == LogicalPlanStepType.Scan:
                winners_alias = step.alias
                # The copy shares its column identities with the original scan, so
                # ProjectionPushdown would keep the aggregated columns on both.
                winners_schema = RelationSchema(
                    name=step.schema.name, columns=[g.schema_column for g in aggregate.groups]
                )
                step.schema = winners_schema
                winners[copy_nid] = step

        condition = Comparison(value="Eq", do_not_create_column=True, arena=plan_context.expressions)
        condition.left = key.copy()
        condition.right = key.replace(source=winners_alias)

        join = JoinStep()
        join.type = "left semi"
        join.reducer_applied = True
        join.on = condition
        join.columns = [condition.left, condition.right]
        join.left_relation_names = [scan.alias]
        join.right_relation_names = [winners_alias]
        join.all_relations = {scan.alias, winners_alias}
        join.schemas = {scan.alias: scan.schema, winners_alias: winners_schema}
        join.left_columns, join.right_columns, _unkeyed = extract_join_fields(
            condition, join.left_relation_names, join.right_relation_names
        )
        if len(join.left_columns) != 1 or len(join.right_columns) != 1:
            return plan

        winners_exit = winners.exit_point()
        plan.absorb(winners)
        join_nid = plan.add_node(join)
        plan.remove_edge(scan_nid, aggregate_nid, relation)
        plan.add_edge(scan_nid, join_nid, EdgeRole.LEFT)
        plan.add_edge(winners_exit, join_nid, EdgeRole.RIGHT)
        plan.add_edge(join_nid, aggregate_nid, relation)
        self.telemetry.optimization_count_first_top_groups += 1
        return plan

    def _join_key(self, scan_nid, scan, aggregate, statistics):
        """The group key with the most distinct values, or None when the rewrite would
        not pay or could lose a group."""
        manifest = scan.manifest
        if manifest is None or scan.predicates:
            return None
        rows = manifest.get_record_count()
        if not rows or rows >= _MAX_SUM_ROWS:
            return None
        best, most = None, 0
        for key in aggregate.groups:
            if key.node_type != NodeType.IDENTIFIER or key.schema_column is None:
                return None
            if key.schema_column.column_type.category != LogicalCategory.INTEGER:
                return None
            name = key.schema_column.name
            values = statistics.distinct_count(scan_nid, key.schema_column.identity)
            if values is not None and values > most and manifest.get_total_null_count(name) == 0:
                best, most = key, values
        chosen = most >= _MIN_KEY_VALUES
        self.record_decision(
            "count first top groups",
            f"{'applied' if chosen else 'declined'}: {rows:,} rows, "
            f"{most:,} distinct values of the join key",
        )
        return best if chosen else None
