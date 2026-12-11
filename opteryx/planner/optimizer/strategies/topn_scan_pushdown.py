# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Optimization Rule - Top-N Scan Pushdown

Type: Heuristic
Goal: Reduce rows read for `ORDER BY ... LIMIT n`

Order:
    After:  OperatorFusion (requires heapsort-fused: it matches the HeapSort),
            RedundantOperations and ProjectFusion (requires project-fused: the
            Project a SELECT list leaves between HeapSort and Scan is gone — before
            them the HeapSort is adjacent to a Scan only for `SELECT *`),
            PredicatePushdown (a Filter left between them blocks the stamp).
    Before: TopNManifestPruning (requires topn-scan-pushdown).
    Declares: requires heapsort-fused, project-fused; provides topn-scan-pushdown.

Rewrite:
    SELECT * FROM t ORDER BY ts DESC LIMIT 10
    ->
    the same plan; the Scan carries `topn_order_by = [(ts, DESC)]`, `topn_limit = 10`
    and the reader (or a SQL server, as `ORDER BY ts DESC LIMIT 10`) returns a
    superset of the top 10 for the HeapSort above to make the final cut.

When a HeapSort (a fused Order+Limit) reads directly from a Scan whose
connector can honour the sort spec, the spec is stamped on the Scan:

    scan.topn_order_by = [(schema_column, ascending, nulls_first), ...]
    scan.topn_limit    = n

and, for a single key, the physical-name form the parquet reader consumes
(`topn_sort_name` / `topn_sort_identity` / `topn_descending` / `topn_nulls_first`). The parquet
reader uses it to cut pass-2 work to rows that can be in the top-n; a SQL
connector renders it as ORDER BY ... LIMIT on the server.

The downstream HeapSort is left in place and makes the final, canonical cut.
The reader may return a superset of the true top-n; the HeapSort result is
identical to the un-pushed plan regardless of what the reader did with the
spec. So the spec is an optimisation, never the answer.

Whether a scan can take the spec is the CONNECTOR's decision
(`supports_topn_pushdown` + `can_push_topn`, see TopNPushable): the parquet
reader sorts on one physical column, a SQL server takes any key list. A
READ_PARQUET FunctionDataset in the Scan's place gets the runtime boundary stamp
(`topn_boundary_key`) only. This
strategy only checks the plan shape — HeapSort directly over a single Scan
(no intervening node; a Filter or Join between them would make the spec
describe a different row set), positive LIMIT, no OFFSET (fusion already
excludes it).
"""

from opteryx.expression import NodeType
from opteryx.planner.logical_planner import LogicalPlan
from opteryx.planner.logical_planner import PlanStep
from opteryx.planner.logical_planner import LogicalPlanStepType

from .optimization_strategy import OptimizationStrategy
from .optimization_strategy import OptimizerContext


class TopNScanPushdownStrategy(OptimizationStrategy):
    """Attach a top-N sort spec to a scan feeding a HeapSort."""

    # the HeapSort it targets is created by OperatorFusionStrategy; the Project
    # between it and the Scan is removed by ProjectFusion (and RedundantOperations)
    requires = ("heapsort-fused", "project-fused")
    provides = ("topn-scan-pushdown",)

    def visit(self, node: PlanStep, context: OptimizerContext) -> OptimizerContext:
        if node.node_type != LogicalPlanStepType.HeapSort:
            return context

        limit = node.limit
        order_by = node.order_by
        if not limit or limit <= 0 or not order_by:
            return context

        # The HeapSort must read directly from a single Scan.
        ingoing = context.optimized_plan.ingoing_edges(context.node_id)
        if len(ingoing) != 1:
            return context
        source_nid = ingoing[0][0]
        source_node = context.optimized_plan[source_nid]
        if source_node is None:
            return context
        # READ_PARQUET compiles to the same native parquet scan: it takes the runtime
        # boundary stamp only — it has no connector to honour the reader's sort spec.
        if (source_node.node_type == LogicalPlanStepType.FunctionDataset
                and source_node.function == "READ_PARQUET"):
            leading, leading_ascending, leading_nulls_first = order_by[0]
            if leading.node_type == NodeType.IDENTIFIER and leading.schema_column is not None:
                source_node.topn_boundary_key = (
                    leading.schema_column, bool(leading_ascending), bool(leading_nulls_first))
                context.optimized_plan[source_nid] = source_node
            return context
        if source_node.node_type != LogicalPlanStepType.Scan:
            return context
        # A scan that already absorbed an aggregate or DISTINCT emits rows that
        # are not the relation's rows; its connector's `can_push_topn` reasons
        # about relation columns, so the spec is not offered.
        if source_node.pushed_aggregates is not None or source_node.pushed_distinct:
            return context

        # Top-N runtime boundary (docs/TOPN_RUNTIME_BOUNDARY_DESIGN.md): the LEADING
        # key alone, for ANY number of keys. It is stamped before — and independently
        # of — the connector's sort pushdown (`supports_topn_pushdown`, `can_push_topn`),
        # whose single-key rule is the parquet READER's need, not the boundary's: the
        # boundary argument uses only the leading key, strictly, so `ORDER BY a, b
        # LIMIT n` (ClickBench Q27) qualifies, and a scan that takes no sort (Vortex)
        # still tests its zone bounds against it. This stamp is also the record that
        # the HeapSort reads DIRECTLY from this scan, which the boundary's soundness
        # rests on; the compiler decides whether the scan can use it.
        leading, leading_ascending, leading_nulls_first = order_by[0]
        stamped_boundary = False
        if leading.node_type == NodeType.IDENTIFIER and leading.schema_column is not None:
            source_node.topn_boundary_key = (
                leading.schema_column, bool(leading_ascending), bool(leading_nulls_first))
            stamped_boundary = True

        connector = source_node.connector
        if connector is None or not connector.supports_topn_pushdown:
            if stamped_boundary:
                context.optimized_plan[source_nid] = source_node
            return context

        if not connector.can_push_topn(order_by):
            if stamped_boundary:
                context.optimized_plan[source_nid] = source_node
            return context

        source_node.topn_order_by = [
            (expression.schema_column, bool(ascending), bool(nulls_first))
            for expression, ascending, nulls_first in order_by
        ]
        source_node.topn_limit = int(limit)
        if len(order_by) == 1 and order_by[0][0].node_type == NodeType.IDENTIFIER:
            # The physical-name form the parquet reader and TopNManifestPruning
            # consume. Stamped only for the single-key shape they understand.
            schema_column = order_by[0][0].schema_column
            source_node.topn_sort_name = schema_column.name
            source_node.topn_sort_identity = schema_column.identity
            source_node.topn_descending = not order_by[0][1]
            source_node.topn_nulls_first = order_by[0][2]
        context.optimized_plan[source_nid] = source_node
        self.telemetry.optimization_topn_scan_pushdown += 1

        return context

    def complete(self, plan: LogicalPlan, context: OptimizerContext) -> LogicalPlan:
        return plan

    def should_i_run(self, plan: LogicalPlan) -> bool:
        return plan.has_step(LogicalPlanStepType.HeapSort)
