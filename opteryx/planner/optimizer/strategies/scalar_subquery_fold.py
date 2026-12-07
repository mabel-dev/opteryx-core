# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Optimization Rule - Scalar Subquery Fold

Type: Heuristic (manifest statistics; exact values only, never estimates)
Goal: Work out an uncorrelated scalar subquery the manifest answers EXACTLY while
      planning, so the predicate holding it prunes at plan time and the plan-time
      meter (planner/data_processed.py) bills what the plan really reads.
      docs/WATERMARK_PLAN_TIME_FOLD_DESIGN.md (M1).

Order:
    After:  nothing - runs FIRST.
    Before: DecorrelateSubquery: a folded subquery never becomes a join; a refused
            one reaches it untouched and takes today's path (cross join, single-row
            build leg, runtime band bound).

Rewrite:
    WHERE ingest_ms > (SELECT COALESCE(MAX(ingest_ms), 0) FROM target)
    ->
    WHERE ingest_ms > 1765093212345

Folds only a subquery in a Filter's condition whose plan is
`[Project]* - Aggregate (ungrouped, one aggregate) - [Project]* - Scan`, whose
aggregate StatisticsOnlyResponse would answer (its gate and helpers, one
definition of "manifest-answerable"), and whose output folds to a literal. A
refusal is recorded in EXPLAIN with its reason and changes nothing.

PRECONDITION (not checked - the engine cannot know a statement is a watermark
task): the value is read from the target snapshot bound at planning, exactly as
the runtime path reads it. A watermark task is correct only while it is the single
writer of its target and its fires are serialised.
"""

from opteryx.expression import NodeType
from opteryx.expression import get_all_nodes_of_type
from opteryx.planner import build_literal_node
from opteryx.planner.logical_planner import LogicalPlan, LogicalPlanStepType
from opteryx.planner.optimizer.strategies.constant_folding import fold_constants
from opteryx.planner.optimizer.strategies.decorrelate_subquery import _emits_exactly_one_row
from opteryx.planner.optimizer.strategies.decorrelate_subquery import _find
from opteryx.planner.optimizer.strategies.decorrelate_subquery import _replace_every
from opteryx.planner.optimizer.strategies.optimization_strategy import (
    OptimizationStrategy,
    OptimizerContext,
    filter_referenced_columns,
)
from opteryx.planner.optimizer.strategies.statistics_only_response import get_count_from_manifest
from opteryx.planner.optimizer.strategies.statistics_only_response import get_sum_answer_from_manifest
from opteryx.planner.optimizer.strategies.statistics_only_response import is_simple_aggregate
from opteryx.compiled.structures.expressions import rewrite_children
from opteryx.types.logical_type import INT64

_ALLOWED_STEPS = (
    LogicalPlanStepType.Scan,
    LogicalPlanStepType.Aggregate,
    LogicalPlanStepType.Project,
)


def _aggregate_value(aggregate, manifest, scan):
    """((value, type), None) the manifest answers for the subquery's one
    aggregate, or (None, reason). `value` None is SQL NULL: MIN/MAX/SUM/AVG over
    no values."""
    agg = aggregate.aggregates[0]
    func = agg.value.upper()
    param = agg.parameters[0] if agg.parameters else None
    column = None
    if param is not None and param.node_type != NodeType.WILDCARD:
        scan_identities = {c.identity for c in scan.schema.columns}
        if (
            param.node_type != NodeType.IDENTIFIER
            or param.schema_column is None
            or param.schema_column.identity not in scan_identities
        ):
            return None, "the aggregate does not read a bare column of the scan"
        column = param.source_column
        # Bounds, null counts and sums describe the physical superset of the live
        # rows; COUNT(*) alone is exact (live rows).
        if manifest.has_deletes():
            return None, "the subquery's relation has merge-on-read deletes"

    if func == "COUNT":
        rows = get_count_from_manifest(manifest)
        if rows is None:
            return None, "row count unknown"
        if column is None:
            return (rows, INT64), None
        nulls = manifest.get_total_null_count(column)
        if nulls is None:
            return None, f"null count of {column} unknown"
        return (rows - nulls, INT64), None
    if func in ("MIN", "MAX"):
        if not manifest.stats_are_authoritative:
            return None, "statistics not authoritative"
        extremes = manifest.min_max(column)
        if extremes is None:
            return None, f"bounds of {column} unknown"
        return (extremes[0 if func == "MIN" else 1], param.schema_column.column_type), None
    answer = get_sum_answer_from_manifest(manifest, column, func, agg)
    if answer is None:
        return None, f"{func}({column}) not answerable from statistics"
    return answer, None


def _substitute(expression, values: dict):
    """`expression` with every AGGREGATOR/IDENTIFIER whose identity is in
    `values` replaced by that literal."""
    if expression.node_type in (NodeType.AGGREGATOR, NodeType.IDENTIFIER):
        identity = expression.schema_column.identity if expression.schema_column is not None else None
        return values.get(identity, expression)
    return rewrite_children(expression, lambda child: _substitute(child, values), share=True)


def _shape_refusal(inner: LogicalPlan):
    """Why the subquery's plan is not `[Project]* - Aggregate - [Project]* - Scan`,
    ungrouped, one aggregate, uncorrelated - or None when it is."""
    nodes = list(inner.nodes(True))
    for _nid, node in nodes:
        expressions = list(node.columns or [])
        if node.node_type == LogicalPlanStepType.Aggregate:
            expressions.extend(node.aggregates or [])
        if node.node_type == LogicalPlanStepType.Filter:
            expressions.append(node.condition)
        if any(i.is_outer_reference for i in get_all_nodes_of_type(expressions, (NodeType.IDENTIFIER,))):
            return "the subquery is correlated"
    for _nid, node in nodes:
        if node.node_type == LogicalPlanStepType.Filter:
            return "the subquery has a predicate"
        if node.node_type not in _ALLOWED_STEPS:
            return f"the subquery has a {node.node_type.name} step"
    scans = [node for _nid, node in nodes if node.node_type == LogicalPlanStepType.Scan]
    aggregates = [node for _nid, node in nodes if node.node_type == LogicalPlanStepType.Aggregate]
    if len(scans) != 1 or len(aggregates) != 1:
        return "the subquery is not one aggregate over one scan"
    if aggregates[0].groups or len(aggregates[0].aggregates or ()) != 1:
        return "the subquery is not one ungrouped aggregate"
    if not _emits_exactly_one_row(inner):
        return "the subquery is not provably one row"
    if not is_simple_aggregate(aggregates[0]):
        return f"{aggregates[0].aggregates[0].value} over this type is not answered from statistics"
    if scans[0].manifest is None:
        return "the subquery's relation has no manifest"
    return None


def _fold(subquery, telemetry, plan_context):
    """((literal, folded scan, the aggregate's text), None) for one scalar
    subquery, or (None, reason)."""
    inner: LogicalPlan = subquery.value
    refusal = _shape_refusal(inner)
    if refusal is not None:
        return None, refusal
    scan = next(node for _nid, node in inner.nodes(True) if node.node_type == LogicalPlanStepType.Scan)
    aggregate_nid, aggregate = next(
        (nid, node) for nid, node in inner.nodes(True) if node.node_type == LogicalPlanStepType.Aggregate
    )

    answer, refusal = _aggregate_value(aggregate, scan.manifest, scan)
    if refusal is not None:
        return None, refusal
    value, value_type = answer
    agg = aggregate.aggregates[0]
    result = build_literal_node(value, identity_of=agg, suggested_type=value_type, plan_context=plan_context)
    values = {agg.schema_column.identity: result}

    # Evaluate each Project above the aggregate, bottom up, to the subquery's value.
    nid = aggregate_nid
    while nid != inner.exit_point():
        consumers = [consumer for _p, consumer, _r in inner.outgoing_edges(nid)]
        if len(consumers) != 1:
            return None, "the subquery's plan branches"
        nid = consumers[0]
        project = inner[nid]
        if len(project.columns or ()) != 1:
            return None, "the subquery does not project one column"
        result = fold_constants(_substitute(project.columns[0], values), telemetry, plan_context=plan_context)
        if result.node_type != NodeType.LITERAL:
            return None, "the subquery's expression does not fold to a constant"
        values[project.columns[0].schema_column.identity] = result
    param = agg.parameters[0]
    text = "*" if param.node_type == NodeType.WILDCARD else param.source_column
    return (result, scan, f"{agg.value.upper()}({text})"), None


class ScalarSubqueryFoldStrategy(OptimizationStrategy):
    def should_i_run(self, plan: LogicalPlan) -> bool:
        if not plan.plan_context.expressions.has_kind(NodeType.SUBQUERY):
            return False
        return plan.has_step(LogicalPlanStepType.Filter)

    def visit(self, node, context: OptimizerContext) -> OptimizerContext:
        return context

    def complete(self, plan: LogicalPlan, context: OptimizerContext) -> LogicalPlan:
        plan_context = context.plan_context
        for nid, node in list(plan.nodes(True)):
            if node.node_type != LogicalPlanStepType.Filter:
                continue
            condition = node.condition
            seen: set = set()
            folded_any = False
            while True:
                subquery, _ = _find(
                    condition,
                    lambda n: n.node_type == NodeType.SUBQUERY and n.origin_id not in seen,
                    into_aggregates=False,
                )
                if subquery is None:
                    break
                seen.add(subquery.origin_id)
                folded, refusal = _fold(subquery, self.telemetry, plan_context)
                if refusal is not None:
                    self.record_decision("scalar subquery", f"not folded: {refusal}")
                    continue
                literal, scan, text = folded
                out_type = subquery.schema_column.column_type
                if literal.type != out_type:
                    self.record_decision(
                        "scalar subquery",
                        f"not folded: folded type {literal.type} is not the subquery's {out_type}",
                    )
                    continue
                condition = _replace_every(
                    condition,
                    subquery,
                    lambda: build_literal_node(
                        literal.value,
                        identity_of=subquery,
                        suggested_type=out_type,
                        plan_context=plan_context,
                    ),
                )
                plan_context.folded_scans.append(scan)
                self.record_decision(
                    "scalar subquery",
                    f"folded from manifest: {text} of {scan.relation} = {literal.value} "
                    f"over {scan.manifest.get_file_count()} files",
                )
                self.telemetry.optimization_scalar_subquery_folded += 1
                folded_any = True
            if folded_any:
                node.condition = condition
                node.columns = filter_referenced_columns(condition)
                plan[nid] = node
        return plan
