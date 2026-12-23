# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
The Plan Rewriter operates on the unbound logical plan — after the Logical Planner has
produced a plan tree from the AST, but before the Binder resolves column references against
relation schemas.

Because the plan is unbound at this stage, rewrites work on structure only: node types,
tree topology, raw identifiers, and CTE definitions. Column types and statistics are not
available. Strategies that require type information belong in the Optimizer.

The primary purpose is to eliminate query shapes that the Binder cannot process correctly,
or that are significantly cheaper to rewrite before schema resolution — today that is
aggregate Window nodes (rewritten to joins, which must happen before join planning) and
INTERSECT ALL / EXCEPT ALL. See `strategies/__init__.py` for the list and for what is
deliberately NOT done here: correlated and IN/EXISTS subqueries decorrelate in the
OPTIMIZER, because orientation needs schema, and the DISTINCT forms of INTERSECT/EXCEPT
lower in the BINDER, because their ON condition pairs the legs' output columns
positionally and that is knowable only once the legs are bound.

Traversal is top-down (exit node → scans), mirroring the Optimizer. Strategies that need
bottom-up processing should accumulate state in visit() and act in complete().

Strategies are applied in a fixed-point loop: each pass runs every strategy whose
should_i_run() returns True. The loop terminates when a complete pass produces no
eligible strategy, meaning all applicable rewrites have been exhausted.
"""

from opteryx.models import QueryTelemetry
from opteryx.planner.logical_planner import LogicalPlan
from opteryx.planner.plan_rewriter.rewriter import PlanRewriterVisitor
from opteryx.planner.reader_names import reports_written_names

__all__ = ["do_plan_rewrite"]


@reports_written_names
def do_plan_rewrite(
    plan: LogicalPlan,
    telemetry: QueryTelemetry,
    *,
    plan_context,
) -> LogicalPlan:
    """
    Apply structural rewrites to the unbound logical plan.

    ONE pass over ONE plan. The Relation Resolver has already expanded every CTE and
    view reference, so a subquery inside a CTE or view body is in the plan we are handed
    and is rewritten by the same strategies as the main query. Nothing downstream of
    here eliminates a NodeType.SUBQUERY node, so anything this pass cannot see reaches
    the expression compiler and fails there.

    Parameters:
        plan: The fully-expanded logical plan.
        telemetry: Query telemetry for timing and diagnostics.
        plan_context: The query's PlanContext; a rewrite that synthesizes a column
            mints it there.

    Returns:
        The rewritten logical plan, ready for the Binder.
    """
    rewriter = PlanRewriterVisitor(telemetry, plan_context)
    # Shared CTE bodies (see relation_resolver) live OUTSIDE the main plan and
    # execute once each — but they are query text like any other and carry the
    # same shapes this pass exists to eliminate (subquery expressions, windows).
    # Rewrite each body as a plan in its own right, then the main plan.
    #
    # A strategy can carve a NEW shared body out of the plan it is rewriting
    # (`plan_context.pending_shared_ctes`; window_to_join shares a window's input).
    # `shared_ctes` is dependencies-first, and a carved body depends on a subset of
    # what the plan it came out of depends on, so it goes immediately BEFORE that
    # plan's entry (before its anchor, for a recursive CTE's term leg — the pair stays
    # adjacent) or at the end when it came out of the main plan. A carved body is
    # rewritten like any other, and may carve in turn.
    shared_ctes = plan_context.shared_ctes
    term_to_anchor = {meta["term_key"]: meta["anchor_key"] for meta in plan_context.recursive_ctes.values()}

    def _place_pending(before_key):
        pending, plan_context.pending_shared_ctes = plan_context.pending_shared_ctes, []
        if not pending:
            return []
        anchor = term_to_anchor.get(before_key, before_key)
        entries = list(shared_ctes.items())
        shared_ctes.clear()
        placed = False
        for key, body in entries:
            if key == anchor:
                shared_ctes.update(pending)
                placed = True
            shared_ctes[key] = body
        if not placed:
            shared_ctes.update(pending)
        return [key for key, _ in pending]

    queue = list(shared_ctes)
    while queue:
        key = queue.pop(0)
        shared_ctes[key] = rewriter.rewrite(shared_ctes[key], {})
        queue.extend(_place_pending(key))
    rewritten = rewriter.rewrite(plan, {})
    queue = _place_pending(None)
    while queue:
        key = queue.pop(0)
        shared_ctes[key] = rewriter.rewrite(shared_ctes[key], {})
        queue.extend(_place_pending(key))
    return rewritten
