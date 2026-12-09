# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
LIKE compiled to a tyran program (predicate_rewriter.rewrite_like_to_tyran), after
predicate pushdown.

Compiling before pushdown offered connectors an RLIKE over an opaque program in
place of the LIKE the query wrote, so a connector that pushes LIKE as SQL
(PostgreSQL) declined it and read every row. Here a Filter's LIKE is compiled,
and a LIKE already inside a scan is swapped only when that scan's connector takes
the compiled form too (the native readers do; a SQL-rendering connector keeps the
LIKE it renders).
"""

from opteryx.compiled.structures.expressions import rewrite_children
from opteryx.compiled.structures.plan_steps import FilterStep
from opteryx.compiled.structures.plan_steps import steps_with
from opteryx.expression import NodeType
from opteryx.planner.logical_planner import LogicalPlan
from opteryx.planner.logical_planner import LogicalPlanStepType
from opteryx.planner.logical_planner import PlanStep

from .optimization_strategy import OptimizationStrategy
from .optimization_strategy import OptimizerContext
from .predicate_pushdown import connector_accepts
from .predicate_pushdown import scan_path_ids
from .predicate_rewriter import rewrite_like_to_tyran


def _compile_likes(expression, compiled: list, plan_context):
    """`expression` with every LIKE that runs on tyran compiled; one entry appended
    to `compiled` per LIKE rewritten."""
    expression = rewrite_children(
        expression, lambda child: _compile_likes(child, compiled, plan_context), share=True
    )
    if expression.node_type != NodeType.COMPARISON_OPERATOR:
        return expression
    rewritten = rewrite_like_to_tyran(expression, plan_context=plan_context)
    if rewritten is None:
        return expression
    compiled.append(rewritten)
    return rewritten


class LikeToTyranStrategy(OptimizationStrategy):
    requires = ("predicates-pushed",)

    def should_i_run(self, plan: LogicalPlan) -> bool:
        return True

    def visit(self, node: PlanStep, context: OptimizerContext) -> OptimizerContext:
        plan_context = context.plan_context
        if node.node_type == LogicalPlanStepType.Filter:
            compiled = []
            node.condition = _compile_likes(node.condition, compiled, plan_context)
            self.telemetry.optimization_predicate_rewriter_like_to_tyran += len(compiled)
            context.optimized_plan[context.node_id] = node
        elif (
            node.node_type in steps_with("predicates")
            and node.node_type in steps_with("connector")
            and node.connector
            and node.predicates
        ):
            path_ids = scan_path_ids(node)
            predicates = []
            for predicate in node.predicates:
                compiled = []
                rewritten = _compile_likes(predicate, compiled, plan_context)
                if compiled and connector_accepts(node, FilterStep(condition=rewritten), path_ids):
                    self.telemetry.optimization_predicate_rewriter_like_to_tyran += len(compiled)
                    predicate = rewritten
                predicates.append(predicate)
            node.predicates = tuple(predicates)
            context.optimized_plan[context.node_id] = node
        return context

    def complete(self, plan: LogicalPlan, context: OptimizerContext) -> LogicalPlan:
        return plan
