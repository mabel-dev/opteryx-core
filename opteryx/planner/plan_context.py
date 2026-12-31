# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Per-query planning state that DESCRIBES the plan but is not PART of any node.

Plan and expression nodes carry only what a node IS (architect ruling
2026-09-25: node attributes are fixed and enforced). Everything a pass computes
ABOUT nodes — estimated statistics, the scan base-statistics memo, the
estimates stamped onto shared-CTE references — lives here, owned by the query
and passed EXPLICITLY to every producer and consumer. There is no global and no
default instance: a function that reads estimates takes the context that holds
them.

The estimated statistics are native (`StatisticsStore`, native plan graph P5):
keyed by the plan's integer node ids, read through typed accessors.
"""

from typing import NamedTuple

from opteryx.compiled.planner.column_table import ColumnTable
from opteryx.compiled.planner.plan_graph import NodeIds
from opteryx.compiled.planner.statistics import StatisticsStore
from opteryx.compiled.structures.expressions import ExprArena


class TextRanking(NamedTuple):
    """The counts one BM25(column, 'words') scores with, joined on as a one-row relation."""

    key: tuple  # (relation, column, query), names folded
    terms: tuple  # the index terms searched for, one `$rows_<i>` count each
    cut: list  # (word, its terms) of each query word longer than the index holds


class PlanContext:
    __slots__ = (
        "statistics",
        "columns",
        "node_ids",
        "expressions",
        "constant_folded",
        "shared_ctes",
        "physical_shared_ctes",
        "recursive_ctes",
        "pending_shared_ctes",
        "statement_with",
        "nested_ctes",
        "variables",
        "execution_context",
        "statistics_estimated_by_optimizer",
        "collision_qualified_outputs",
        "folded_scans",
        "written_names",
        "ranks_text",
        "text_rankings",
        "search_index_columns",
        "case_variants",
        "case_folded_matches",
    )

    def __init__(self) -> None:
        # The query's bound columns — see ColumnTable. Created with the context at
        # the start of planning, before anything mints a column.
        self.columns = ColumnTable()
        # The query's plan node ids — every logical and physical plan of the query
        # draws from this one counter, so plans merge without colliding (native
        # plan graph P2, architect rulings 2026-09-27).
        self.node_ids = NodeIds()
        # The query's expressions - every expression is minted in this arena and
        # identified by the int id it mints (native plan graph P3, architect
        # rulings 2026-09-27).
        self.expressions = ExprArena()
        self.expressions.bind_columns(self.columns)
        # The query's estimated statistics: every node the last refresh of its
        # plan reached (by node id), each shared CTE's output, and the scan base
        # memo the refreshes and the billing meter share.
        self.statistics = StatisticsStore(self.expressions)
        # expr_ids of the trees constant folding has folded - its second pass skips
        # them. Pass state, so it is held here, not on the expressions.
        self.constant_folded: set = set()
        # The query's shared CTE bodies - CTEs referenced 2+ times, executed once
        # (relation_resolver) - keyed by cte_key, dependencies first. Each planning
        # phase (resolver, rewriter, binder, optimizer) replaces the bodies it
        # transforms; `physical_shared_ctes` holds their physical plans. Held here,
        # not on a plan object, because they belong to the query, not to one plan
        # (architect ruling 2026-09-27, native plan graph P2).
        self.shared_ctes: dict = {}
        self.physical_shared_ctes: dict = {}
        # Recursive CTE metadata: rcte_key -> its anchor/term leg keys (the legs
        # are shared_ctes entries). See docs/RECURSIVE_CTE_DESIGN.md.
        self.recursive_ctes: dict = {}
        # Shared bodies a Plan Rewriter strategy has carved out of the plan it is
        # rewriting (window_to_join shares a window's input relation), as
        # (cte_key, LogicalPlan) in the order made. do_plan_rewrite drains this after
        # each plan it rewrites and places them in `shared_ctes` dependencies-first.
        self.pending_shared_ctes: list = []
        # Logical planning of one statement (do_logical_planning_phase): the WITH
        # clause of the statement's own query, and the CTEs of every OTHER WITH clause
        # (a derived table's, a CTE body's, a CTAS source's) under scope-unique names -
        # see logical_planner._plan_scoped_query.
        self.statement_with = None
        self.nested_ctes: dict = {}
        # Whether the optimizer refreshed statistics - see
        # OptimizerVisitor.refreshed_statistics.
        self.statistics_estimated_by_optimizer: bool = False
        # The session's variables, for a planning read of a tunable through
        # opteryx.variables.resolve. Set by whoever plans a session's query; None = no session, and
        # resolve() then answers each variable's default.
        self.variables = None
        # Whose query this is - the session's execution context, set beside
        # `variables` by whoever plans it. Planning itself decides almost nothing
        # by identity (the binder does that), with one exception: a GRAPH_TABLE
        # reads a graph's DEFINITION while the plan is being built, and that read
        # is checked then (planner/graph_table.py). None = no session.
        self.execution_context = None
        # Output names the last bound Exit qualified (`a.id`) only because two outputs
        # shared the bare name (binder/project.py visit_exit). CTAS and CREATE VIEW
        # refuse to store them (binder relation.visit_insert, view._view_output_schema).
        self.collision_qualified_outputs: frozenset = frozenset()
        # Scans of scalar subqueries ScalarSubqueryFoldStrategy answered from the
        # manifest. Gone from the plan, still a dataset the query read: the meter
        # bills each the minimum and lists its relation (design D9).
        self.folded_scans: list = []
        # renamed relation -> the name the reader wrote, None if they wrote none. Filled by
        # relation_resolver.rename_relations, read by planner/reader_names.py.
        self.written_names: dict = {}
        # The statement calls BM25 (set as the call is built), and the counts the Plan
        # Rewriter joined on for it (strategies/text_ranking.py): relation alias ->
        # TextRanking, which the binder makes the score from.
        self.ranks_text: bool = False
        self.text_rankings: dict = {}
        # Each bound search index column's identity -> (the text column it describes, the
        # index column), which projection pushdown carries it up beside.
        self.search_index_columns: dict = {}
        # Column names that differ from another of their relation only in case (`Id`, `id`),
        # of the relations the query reads. Filled as the binder resolves names.
        self.case_variants: set = set()
        # (written, matched) renderings the logical planner took for one expression though
        # their case differs. It has no schema to ask, so the binder checks them.
        self.case_folded_matches: set = set()
