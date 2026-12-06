# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Optimization Rule - Limit Pushdown

Type: Heuristic
Goal: Apply the LIMIT as close to the scan as it is sound to

A LIMIT with no OFFSET walks down through Project nodes and lands on a Scan whose
connector accepts a pushed limit (the scan then reads at most n rows and the Limit
node is removed); otherwise it stops directly above the first barrier. READ_PARQUET is
a FunctionDataset compiled to the same native parquet scan, so it is a scan target too;
every other FunctionDataset is a barrier. A barrier is
any node whose output is not a row-prefix of its input: Aggregate and
AggregateAndGroup, Distinct, Filter, FunctionDataset, HeapSort, another Limit,
Order, Set, Union, Unnest, Window, FramedWindow, and every Join (any join can
multiply rows, so capping one input never caps the output). A scan that has
absorbed a predicate takes the LIMIT only when its connector counts the limit
against rows that SURVIVED the predicate (`supports_filtered_limit_pushdown`).

Order:
    After:  PredicatePushdown (a Filter absorbed into a scan is no longer a barrier
            node, so the scan's own `predicates` are checked instead),
            ProjectionPushdown, RedundantSortElimination.
    Before: LimitFilesPruning (requires limits-pushed), OperatorFusion (Order is a
            barrier here, so the LIMIT the fusion reads is still above its sort).
    Declares: provides limits-pushed.

Telemetry:
    optimization_limit_pushdown  - the LIMIT reached a scan, which now enforces it.
    optimization_limit_relocated - the LIMIT was placed directly above a barrier (or a
                                   scan that refused it); the scan reads unbounded.

Rewrite:
    SELECT a, b FROM t LIMIT 10
    ->
    SELECT a, b FROM t        -- the scan itself stops after 10 rows
"""

from typing import Optional
from typing import Set

from opteryx.planner.logical_planner import LogicalPlan
from opteryx.planner.logical_planner import PlanStep
from opteryx.planner.logical_planner import LogicalPlanStepType

from .optimization_strategy import OptimizationStrategy
from .optimization_strategy import OptimizerContext


class LimitPushdownStrategy(OptimizationStrategy):
    """Push LIMIT operators towards scans when it is safe to do so."""

    provides = ("limits-pushed",)

    _BARRIER_TYPES = {
        LogicalPlanStepType.Aggregate,
        LogicalPlanStepType.AggregateAndGroup,
        LogicalPlanStepType.Distinct,
        LogicalPlanStepType.Filter,
        LogicalPlanStepType.FunctionDataset,
        LogicalPlanStepType.HeapSort,
        LogicalPlanStepType.Limit,
        LogicalPlanStepType.Order,
        LogicalPlanStepType.Set,
        LogicalPlanStepType.Union,
        # CROSS JOIN UNNEST compiles to an Unnest node, not a Join - it still
        # multiplies rows (one row in can become N rows out), so pushing a
        # LIMIT below it onto the scan caps the wrong side of the expansion.
        # Same reasoning as the Join case below, just a different node type.
        LogicalPlanStepType.Unnest,
        # A window function is evaluated over the whole (partitioned) input, and SQL
        # evaluates it BEFORE the LIMIT. Pushing a LIMIT below it changes what the
        # window sees: a ranking window then numbers an arbitrary N-row subset
        # (`ROW_NUMBER() OVER (ORDER BY x DESC) ... LIMIT 3` returned the numbering of
        # the first three rows read, not the top three), and an aggregate window
        # computes its per-partition value over a truncated partition. Both are wrong
        # answers, silently, so the LIMIT stays above the Window.
        LogicalPlanStepType.Window,
        # Same reasoning, framed aggregate windows (SUM/COUNT/AVG/MIN/MAX OVER
        # (... ROWS/RANGE BETWEEN ...)) — a running total over a truncated
        # partition is a different (wrong) running total.
        LogicalPlanStepType.FramedWindow,
    }

    def visit(self, node: PlanStep, context: OptimizerContext) -> OptimizerContext:
        if node.node_type == LogicalPlanStepType.Limit:
            if node.offset is not None or node.limit in (None, 0):
                return context
            context.collected_nids[id(node)] = context.node_id
            context.limit_targets[id(node)] = set(node.all_relations or [])
            context.collected_limits.append(node)
            return context

        remaining_limits = []
        for limit_node in context.collected_limits:
            if self._should_skip_branch(limit_node, node, context):
                remaining_limits.append(limit_node)
                continue

            if node.node_type == LogicalPlanStepType.Scan or (
                node.node_type == LogicalPlanStepType.FunctionDataset
                and node.function == "READ_PARQUET"
            ):
                outcome = self._apply_to_scan(limit_node, node, context)
                if outcome is True:
                    continue
                if outcome is None:
                    remaining_limits.append(limit_node)
                    continue
                self._place_before_node(limit_node, node, context)
                continue

            if node.node_type == LogicalPlanStepType.Join:
                # A LIMIT must never be pushed below a join. Every join type can
                # multiply rows relative to a single input: cross joins produce
                # |left| * |right|, and outer/inner equi-joins match a preserved
                # row against N rows on the other side (1:N). Limiting (or
                # relocating the LIMIT onto) one input therefore does not cap the
                # join's output, so the LIMIT stays directly above the join.
                self._place_before_node(limit_node, node, context)
                continue

            if node.node_type in self._BARRIER_TYPES:
                self._place_before_node(limit_node, node, context)
                continue

            remaining_limits.append(limit_node)

        context.collected_limits = remaining_limits
        return context

    def complete(self, plan: LogicalPlan, context: OptimizerContext) -> LogicalPlan:
        context.collected_limits.clear()
        return plan

    def should_i_run(self, plan: LogicalPlan) -> bool:
        return plan.has_step(LogicalPlanStepType.Limit)

    @staticmethod
    def _collect_relations(node: PlanStep) -> Set[str]:
        relations = node.all_relations
        if relations:
            return set(relations)
        return set()

    def _should_skip_branch(
        self, limit_node: PlanStep, node: PlanStep, context: OptimizerContext
    ) -> bool:
        targets: Set[str] = context.limit_targets[id(limit_node)]
        if not targets:
            return False
        node_relations = self._collect_relations(node)
        return bool(node_relations) and targets.isdisjoint(node_relations)

    def _apply_to_scan(
        self,
        limit_node: PlanStep,
        scan_node: PlanStep,
        context: OptimizerContext,
    ) -> Optional[bool]:
        targets: Set[str] = context.limit_targets[id(limit_node)]
        relation_names = {scan_node.relation, scan_node.alias}
        if targets and targets.isdisjoint({name for name in relation_names if name}):
            return None

        connector = scan_node.connector
        if scan_node.predicates and not (
            connector and connector.supports_filtered_limit_pushdown
        ):
            # A predicate has been pushed into this scan (predicate pushdown removes the
            # Filter node from the plan, so it no longer acts as a barrier here). A LIMIT
            # on top of it is only correct for a reader that counts the LIMIT against
            # rows that SURVIVED the predicate — a SQL server running `WHERE ... LIMIT`
            # in one statement, or the parquet reader whose decrement is on emitted
            # rows. Any other reader would cap rows before filtering and change which
            # rows survive, so the LIMIT stays above the scan.
            return False

        if connector and connector.supports_limit_pushdown:
            current_limit = scan_node.limit
            scan_node.limit = (
                limit_node.limit if current_limit is None else min(current_limit, limit_node.limit)
            )
            if context.collected_nids[id(limit_node)] in context.optimized_plan:
                context.optimized_plan.remove_node(context.collected_nids[id(limit_node)], heal=True)
            context.optimized_plan[context.node_id] = scan_node
            self.telemetry.optimization_limit_pushdown += 1
            return True

        return False

    def _place_before_node(
        self, limit_node: PlanStep, _: PlanStep, context: OptimizerContext
    ) -> None:
        if context.collected_nids[id(limit_node)] in context.optimized_plan:
            context.optimized_plan.remove_node(context.collected_nids[id(limit_node)], heal=True)
        context.optimized_plan.insert_node_after(limit_node, context.node_id, nid=context.collected_nids[id(limit_node)])
        limit_node.columns = []
        context.limit_targets[id(limit_node)] = set(limit_node.all_relations or [])
        # Its own counter: the LIMIT stays a plan node above a barrier (or a scan that
        # refused it) - the scan is NOT capped. `optimization_limit_pushdown` counts
        # only a LIMIT the scan took (`_apply_to_scan`).
        self.telemetry.optimization_limit_relocated += 1
