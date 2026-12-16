# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Optimization Rule - `$row_id` Paging

Type: Heuristic (from manifest record counts)
Goal: Read one page of a relation in its stored order without reading the rest

`$row_id` (constants/row_identity) is a row's position in the relation's stored
order. With no merge-on-read deletes it is dense - 0, 1, 2 ... - so the rows

    ORDER BY $row_id LIMIT n OFFSET k

returns are exactly the rows whose `$row_id` is in [k, k+n). When that sort reads a
bare Scan (only Projects between them, no predicate on the scan), the Scan is given
that range: the manifest is narrowed to the files holding it and the native scan
admits only those rows (row_range_admission.hpp), so a page reads the one or two row
groups it is in. The OFFSET is then already applied, so it is removed; the sort and
the LIMIT stay, over at most n rows.

Order:
    After:  PredicatePushdown (a filter absorbed into the scan shows as its
            predicates), LimitPushdown (it never pushes a LIMIT with an OFFSET, so a
            Limit here is still above the Order).
    Before: OperatorFusion (which folds the Order and the Limit into a HeapSort).

Rewrite:
    none in SQL. `SELECT * FROM job ORDER BY $row_id LIMIT 100 OFFSET 500000` reads
    the row group holding rows 500000..500099, not the whole result.
"""

from opteryx.constants.row_identity import ROW_ID
from opteryx.planner.logical_planner import LogicalPlanStepType

from .optimization_strategy import OptimizationStrategy
from .optimization_strategy import OptimizerContext


def _paged_scan(plan, order_nid):
    """The nid of the bare Scan `order_nid` sorts, through Projects only, or None."""
    current = order_nid
    while True:
        providers = plan.ingoing_edges(current)
        if len(providers) != 1:
            return None
        child = providers[0][0]
        child_type = plan[child].node_type
        if child_type == LogicalPlanStepType.Scan:
            return child
        if child_type != LogicalPlanStepType.Project:
            return None
        current = child


class RowIdPagingStrategy(OptimizationStrategy):
    """Give a Scan paged on `$row_id` the row range of its page."""

    def visit(self, node, context: OptimizerContext) -> OptimizerContext:
        # Decided in `complete`: the rewrite matches Limit -> Order -> Scan.
        return context

    def should_i_run(self, plan) -> bool:
        return plan.has_step(LogicalPlanStepType.Limit) and plan.has_step(LogicalPlanStepType.Order)

    def complete(self, plan, context: OptimizerContext) -> object:
        for limit_nid, limit in list(plan.steps_of((LogicalPlanStepType.Limit,))):
            if limit.limit is None:
                continue
            providers = plan.ingoing_edges(limit_nid)
            if len(providers) != 1:
                continue
            order_nid = providers[0][0]
            order = plan[order_nid]
            if order.node_type != LogicalPlanStepType.Order or not order.order_by:
                continue
            key, ascending, _nulls_first = order.order_by[0]
            # `$row_id` is unique, so a key after it orders nothing.
            if not ascending or key.schema_column is None or key.schema_column.name != ROW_ID:
                continue
            scan_nid = _paged_scan(plan, order_nid)
            if scan_nid is None:
                continue
            scan = plan[scan_nid]
            if (
                scan.row_id_bases is None
                or scan.predicates
                or scan.limit is not None
                or scan.manifest is None
                or scan.manifest.has_deletes()
                or key.schema_column.identity not in {c.identity for c in scan.schema.columns}
            ):
                continue

            lo = limit.offset or 0
            hi = lo + limit.limit
            base_of = dict(zip(scan.row_identity_files, scan.row_id_bases))
            counts = scan.manifest.record_counts()
            keep = [
                position
                for position, path in enumerate(scan.manifest.get_file_paths())
                if base_of[path] < hi and base_of[path] + counts[position] > lo
            ]
            scan.manifest = scan.manifest.subset(keep)
            scan.row_id_range = (lo, hi)
            plan[scan_nid] = scan
            limit.offset = None
            plan[limit_nid] = limit
            self.telemetry.optimization_row_id_paging += 1
        return plan
