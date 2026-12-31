# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Plan Rewrite Rule - Text Ranking

Stage: Plan Rewriter (unbound plan, after the Relation Resolver, before the Binder)
Type: Correctness (BM25 cannot be bound without the counts this adds)
Goal: Give BM25(column, 'words') the counts it scores with, taken over its whole table

Order:
    After:  WindowToJoin, which copies the plan under a window: a join added first
            would be copied with it.
    Before: the Binder, which turns each BM25 into its score (binder/text_search.py).

Rewrite:
    SELECT bm25(body, 'red') FROM t WHERE x = 1
    ->
    SELECT bm25(body, 'red') FROM t CROSS JOIN (
        SELECT COUNT(words), SUM(LENGTH(words)), COUNT(* WHERE words @> ['red']) FROM t
    ) WHERE x = 1

A word's weight is how rare it is in the table, not among the rows the query keeps, so
the counts read the relation itself, below every filter. They are one row, joined on
below the lowest step that ranks.
"""

from opteryx.compiled.nanobind.vectors import search_words
from opteryx.compiled.structures.expressions import Aggregator, Comparison, Function, Literal
from opteryx.compiled.structures.plan_steps import WindowStep
from opteryx.exceptions import UnsupportedSyntaxError
from opteryx.expression import NodeType, get_all_nodes_of_type
from opteryx.models import LogicalColumn, is_expression
from opteryx.planner.logical_planner import LogicalPlan, LogicalPlanStepType, PlanStep
from opteryx.planner.plan_context import TextRanking
from opteryx.planner.plan_rewriter.strategies.rewrite_strategy import (
    PlanRewriteContext,
    PlanRewriteStrategy,
)
from opteryx.planner.plan_rewriter.strategies.window_to_join import WINDOW_RESULT_ALIAS_PREFIX
from opteryx.types.logical_type import ARRAY, INT64, NULL, NVARCHAR


def _rankings_in(step: PlanStep) -> list:
    """The BM25 calls in a step's expressions."""
    found = []

    def _walk(value):
        if isinstance(value, (list, tuple)):
            for item in value:
                _walk(item)
        elif is_expression(value):
            found.extend(
                node
                for node in get_all_nodes_of_type(value, (NodeType.FUNCTION,))
                if node.value == "BM25"
            )

    for value in step.field_values().values():
        _walk(value)
    return found


def _scope(plan: LogicalPlan, nid) -> list:
    """The steps below `nid` in its own SELECT, down to and including its relations."""
    from opteryx.planner.relation_resolver import RELATION_STEP_TYPES

    below, stack = [], [nid]
    while stack:
        for child, _, _ in plan.ingoing_edges(stack.pop()):
            below.append(child)
            if plan[child].node_type not in RELATION_STEP_TYPES:
                stack.append(child)
    return below


def _ranked_relation(plan: LogicalPlan, scope: list, column) -> int:
    """The relation of `scope` that BM25's column belongs to."""
    from opteryx.planner.relation_resolver import RELATION_STEP_TYPES

    relations = [
        nid
        for nid in scope
        if plan[nid].node_type in RELATION_STEP_TYPES
        # not the counts of another BM25, nor a window's results
        and not plan[nid].alias.startswith(WINDOW_RESULT_ALIAS_PREFIX)
    ]
    if column.source is not None:
        relations = [n for n in relations if plan[n].alias.lower() == column.source.lower()]
    if len(relations) != 1:
        raise UnsupportedSyntaxError(
            "BM25 ranks one table's column. Over several tables, write the column with its "
            "table's alias: `BM25(alias.column, 'words')`."
        )
    [relation] = relations
    if plan[relation].node_type == LogicalPlanStepType.MaterializedCteRef:
        raise UnsupportedSyntaxError(
            "BM25 cannot rank a CTE that is read more than once, or a subquery with a join or "
            "an aggregate beside a window function. Compute `BM25(column, 'words')` inside it, "
            "where the table is read."
        )
    return relation


def _counts(column_name: str, terms: tuple, arena) -> list:
    """The aggregates BM25 needs: indexed rows, words in all, and rows holding each term."""

    def words():
        column = LogicalColumn(NodeType.IDENTIFIER, column_name, arena=arena)
        return Function(value="_INDEX_WORDS", parameters=[column], arena=arena)

    def aggregate(name, parameter, alias):
        # `query_column` is the name the counts' relation exposes it by.
        return Aggregator(
            value=name, parameters=[parameter], alias=alias, query_column=alias, arena=arena
        )

    counts = [
        aggregate("COUNT", words(), "$rows"),
        aggregate("SUM", Function(value="LENGTH", parameters=[words()], arena=arena), "$words"),
    ]
    for i, term in enumerate(terms):
        holds = Comparison(
            "AtArrow",
            words(),
            Literal(type=ARRAY(NVARCHAR), value=(term,), arena=arena),
            arena=arena,
        )
        one = Literal(type=INT64, value=1, arena=arena)
        nothing = Literal(type=NULL, value=None, arena=arena)
        found = Function(value="IIF", parameters=[holds, one, nothing], arena=arena)
        counts.append(aggregate("COUNT", found, f"$rows_{i}"))
    return counts


def _add_counts(plan: LogicalPlan, consumer: int, ranking) -> None:
    """Join the counts `ranking` needs on below `consumer`, unless they are there."""
    from opteryx.planner.plan_rewriter.strategies.window_to_join import (
        _build_window_cte,
        _replace_window_with_join,
    )
    from opteryx.planner.relation_resolver import RELATION_STEP_TYPES, subplan_rooted_at

    plan_context = plan.plan_context
    column, query = ranking.parameters
    scope = _scope(plan, consumer)
    relation_nid = _ranked_relation(plan, scope, column)
    relation = plan[relation_nid].alias
    needed = (relation.lower(), column.source_column.lower(), query.value)
    if any(
        plan_context.text_rankings[plan[nid].alias].key == needed
        for nid in scope
        if plan[nid].node_type in RELATION_STEP_TYPES
        and plan[nid].alias in plan_context.text_rankings
    ):
        return

    words = search_words(query.value)
    # Nothing to find is one term no row holds, so every row scores 0.
    terms = tuple(dict.fromkeys(term for _, found, _ in words for term in found)) or (b"",)
    cut = [(word, found) for word, found, was_cut in words if was_cut]

    window = WindowStep(
        partition_by=[],
        aggregates=_counts(column.source_column, terms, plan_context.expressions),
    )
    aliases = [plan[nid].alias for nid in scope if plan[nid].node_type in RELATION_STEP_TYPES]
    counts_nid, alias = _build_window_cte(
        plan, subplan_rooted_at(plan, relation_nid), window, plan_context=plan_context
    )
    join_nid = plan.insert_node_before(window, consumer)
    [(below, _, _)] = plan.ingoing_edges(join_nid)
    _replace_window_with_join(plan, join_nid, window, below, counts_nid, alias, relation)
    plan[join_nid].left_relation_names = aliases
    plan_context.text_rankings[alias] = TextRanking(needed, terms, cut)


class TextRankingStrategy(PlanRewriteStrategy):
    def should_i_run(self, plan: LogicalPlan) -> bool:
        return plan.plan_context.ranks_text

    def visit(self, node: PlanStep, context: PlanRewriteContext) -> PlanRewriteContext:
        if not context.rewritten_plan:
            context.rewritten_plan = context.pre_rewrite_tree.copy()
        context.bag.setdefault("top_down", []).append(context.node_id)
        return context

    def complete(self, plan: LogicalPlan, context: PlanRewriteContext) -> LogicalPlan:
        # Lowest first: a step above one that ranks finds the counts already joined on.
        for nid in reversed(context.bag["top_down"]):
            rankings = _rankings_in(plan[nid])
            # A step above the SELECT list reads the score that list computed. A Project over
            # another IS the SELECT list: the lower one gathers window results.
            if plan[nid].node_type != LogicalPlanStepType.Project and any(
                plan[below].node_type == LogicalPlanStepType.Project for below in _scope(plan, nid)
            ):
                continue
            for ranking in rankings:
                if plan[nid].node_type == LogicalPlanStepType.Join:
                    raise UnsupportedSyntaxError(
                        "BM25 cannot be used in a **JOIN** condition. Use it in the "
                        "**SELECT**, **WHERE** or **ORDER BY** clause."
                    )
                _add_counts(plan, nid, ranking)
        return plan
