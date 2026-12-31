# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
This module implements a cost-based query optimizer using the Visitor pattern. Unlike the binder,
which processes the logical plan from the scanners up to the projection, this optimizer starts at
the projection and traverses down towards the scanners. This top-down approach is effective for
the primary activities involved in optimization, such as splitting nodes, performing individual
node rewrites, and pushing down predicates and projections.

The optimizer applies a series of strategies, each encapsulating a specific optimization rule.
These strategies are applied sequentially, allowing for incremental improvements to the logical
plan.

Key Concepts:
- Visitor Pattern: Used to traverse and modify the logical plan.
- Strategies: Encapsulate individual optimization rules, applied either per-node or per-plan.
- Context: Maintains the state during optimization, including the pre-optimized and optimized plans.

The `CostBasedOptimizerVisitor` class orchestrates the optimization process by applying each
strategy in sequence. The `do_optimizer` function serves as the entry point for optimizing a
logical plan.

Example Usage:
    optimized_plan = do_optimizer(logical_plan)

This module aims to enhance query performance through systematic and incremental optimization steps.
"""


from opteryx import config
from opteryx.exceptions import InvalidInternalStateError
from opteryx.models import QueryTelemetry
from opteryx.planner.logical_planner import LogicalPlan
from opteryx.planner.plan_context import PlanContext
from opteryx.planner.reader_names import reports_written_names
from opteryx.planner.optimizer.plan_validator import validate_plan
from opteryx.planner.optimizer.strategies import (
    BooleanSimplificationStrategy,
    CompactionPlanningStrategy,
    ConstantFoldingStrategy,
    CorrelatedFiltersStrategy,
    SemiJoinPushdownStrategy,
    SemiJoinReducerStrategy,
    CountFirstTopGroupsStrategy,
    DecorrelateSubqueryStrategy,
    CrossJoinFilterPushdownStrategy,
    DisjunctionSimplificationStrategy,
    DisjunctiveDomainPushdownStrategy,
    AggregateScanPushdownStrategy,
    DistinctPushdownStrategy,
    DistinctScanPushdownStrategy,
    FilterImpliedGroupKeyReductionStrategy,
    FunctionRewriteStrategy,
    GroupKeyReductionStrategy,
    GroupJoinStrategy,
    GroupLimitKeyBoundStrategy,
    JsonlNestedExtractionStrategy,
    ParquetVariantExtractionStrategy,
    JoinConditionHoistStrategy,
    JoinEliminationStrategy,
    JoinKeyMaterializationStrategy,
    JoinDisjunctTaggingStrategy,
    JoinAlgorithmStrategy,
    ExplicitJoinChainLoweringStrategy,
    OuterJoinSimplificationStrategy,
    JoinPlanningStrategy,
    JoinRewriteStrategy,
    LengthOnlyColumnStrategy,
    LimitEliminationStrategy,
    LimitFilesPruningStrategy,
    RowIdPagingStrategy,
    LimitPushdownStrategy,
    ManifestPruningStrategy,
    OperatorFusionStrategy,
    PredicateCompactionStrategy,
    LikeToTyranStrategy,
    PredicateOrderingStrategy,
    PredicatePushdownStrategy,
    PredicateRewriteStrategy,
    ProjectFusionStrategy,
    ProjectionPushdownStrategy,
    RedundantCastEliminationStrategy,
    RedundantOperationsStrategy,
    RedundantSortEliminationStrategy,
    ScalarSubqueryFoldStrategy,
    SplitConjunctivePredicatesStrategy,
    StatisticsOnlyResponseStrategy,
    TimestampCastSinkStrategy,
    TopNScanPushdownStrategy,
    WindowTopKFusionStrategy,
)

from .statistics_refresh import refresh_statistics
from .strategies.optimization_strategy import OptimizerContext

__all__ = ["do_optimizer"]


# Strategy class name -> a reader of its opteryx.config.features flag. Each reader
# names the flag as an attribute, read when called, so a flag set at runtime is seen
# and a misspelt flag raises instead of being looked up by string. One entry per strategy
# in OptimizerVisitor.strategies, checked centrally in optimize() so every strategy
# gets an A/B kill-switch without each one hand-rolling its own flag check. A few
# strategies (PredicateOrdering/PredicatePushdown/ManifestPruning) ALSO check their
# own flag inline in should_i_run from before this table existed — listing them here
# too is harmless (same flag, checked twice) and keeps this the complete registry.
_STRATEGY_DISABLE_FLAGS = {
    "AggregateScanPushdownStrategy": lambda: config.features.disable_aggregate_scan_pushdown,
    "BooleanSimplificationStrategy": lambda: config.features.disable_boolean_simplification,
    "CompactionPlanningStrategy": lambda: config.features.disable_compaction_planning,
    "ConstantFoldingStrategy": lambda: config.features.disable_constant_folding,
    "CorrelatedFiltersStrategy": lambda: config.features.disable_correlated_filters,
    "SemiJoinPushdownStrategy": lambda: config.features.disable_semi_join_pushdown,
    "SemiJoinReducerStrategy": lambda: config.features.disable_semi_join_reducer,
    "CountFirstTopGroupsStrategy": lambda: config.features.disable_count_first_top_groups,
    "DecorrelateSubqueryStrategy": lambda: config.features.disable_decorrelate_subquery,
    "CrossJoinFilterPushdownStrategy": lambda: config.features.disable_cross_join_filter_pushdown,
    "DisjunctionSimplificationStrategy": lambda: config.features.disable_disjunction_simplification,
    "DisjunctiveDomainPushdownStrategy": lambda: config.features.disable_disjunctive_domain_pushdown,
    "DistinctPushdownStrategy": lambda: config.features.disable_distinct_pushdown,
    "DistinctScanPushdownStrategy": lambda: config.features.disable_distinct_scan_pushdown,
    "FilterImpliedGroupKeyReductionStrategy": lambda: config.features.disable_filter_implied_group_key_reduction,
    "FunctionRewriteStrategy": lambda: config.features.disable_function_rewrite,
    "GroupKeyReductionStrategy": lambda: config.features.disable_group_key_reduction,
    "GroupJoinStrategy": lambda: config.features.disable_groupjoin,
    "GroupLimitKeyBoundStrategy": lambda: config.features.disable_group_limit_key_bound,
    "JsonlNestedExtractionStrategy": lambda: config.features.disable_jsonl_nested_extraction,
    "ParquetVariantExtractionStrategy": lambda: config.features.disable_parquet_variant_extraction,
    "JoinConditionHoistStrategy": lambda: config.features.disable_join_condition_hoist,
    "JoinEliminationStrategy": lambda: config.features.disable_join_elimination,
    "JoinKeyMaterializationStrategy": lambda: config.features.disable_join_key_materialization,
    "JoinDisjunctTaggingStrategy": lambda: config.features.disable_join_disjunct_tagging,
    "JoinAlgorithmStrategy": lambda: config.features.disable_join_algorithm,
    "ExplicitJoinChainLoweringStrategy": lambda: config.features.disable_explicit_join_chain_lowering,
    "OuterJoinSimplificationStrategy": lambda: config.features.disable_outer_join_simplification,
    "JoinPlanningStrategy": lambda: config.features.disable_join_planning,
    "JoinRewriteStrategy": lambda: config.features.disable_join_rewrite,
    "LengthOnlyColumnStrategy": lambda: config.features.disable_length_only_column,
    "LimitEliminationStrategy": lambda: config.features.disable_limit_elimination,
    "LimitFilesPruningStrategy": lambda: config.features.disable_limit_files_pruning,
    "RowIdPagingStrategy": lambda: config.features.disable_row_id_paging,
    "LimitPushdownStrategy": lambda: config.features.disable_limit_pushdown,
    "ManifestPruningStrategy": lambda: config.features.disable_manifest_pruning,
    "OperatorFusionStrategy": lambda: config.features.disable_operator_fusion,
    "PredicateCompactionStrategy": lambda: config.features.disable_predicate_compaction,
    "LikeToTyranStrategy": lambda: config.features.disable_predicate_rewrite,
    "PredicateOrderingStrategy": lambda: config.features.disable_predicate_ordering,
    "PredicatePushdownStrategy": lambda: config.features.disable_predicate_pushdown,
    "PredicateRewriteStrategy": lambda: config.features.disable_predicate_rewrite,
    "ProjectFusionStrategy": lambda: config.features.disable_project_fusion,
    "ProjectionPushdownStrategy": lambda: config.features.disable_projection_pushdown,
    "RedundantCastEliminationStrategy": lambda: config.features.disable_redundant_cast_elimination,
    "RedundantOperationsStrategy": lambda: config.features.disable_redundant_operations,
    "RedundantSortEliminationStrategy": lambda: config.features.disable_redundant_sort_elimination,
    "ScalarSubqueryFoldStrategy": lambda: config.features.disable_scalar_subquery_fold,
    "SplitConjunctivePredicatesStrategy": lambda: config.features.disable_split_conjunctive_predicates,
    "StatisticsOnlyResponseStrategy": lambda: config.features.disable_statistics_only_response,
    "TimestampCastSinkStrategy": lambda: config.features.disable_timestamp_cast_sink,
    "TopNScanPushdownStrategy": lambda: config.features.disable_topn_scan_pushdown,
    "WindowTopKFusionStrategy": lambda: config.features.disable_window_topk_fusion,
}



# ⛔ Strategies that MUST NOT run on an OPTIMIZE plan (D-10).
#
# A compaction plan is scan, sort, commit. It carries no user projection and no
# user predicate, so none of these has anything legitimate to do — and one of
# them, projection pushdown, is a DATA-LOSS bug here: compaction rewrites whole
# rows, so a scan narrowed to the sort column silently drops every other column
# from the rewritten files, and the row-count invariant does not catch it
# because the counts still match.
#
# Declining wholesale rather than carving an exemption into each strategy: a
# strategy that never runs cannot narrow anything by accident. Listed centrally
# rather than as N separate `should_i_run` edits so the set is auditable in one
# place, the way _STRATEGY_DISABLE_FLAGS is.
_STRATEGIES_SKIPPED_ON_COMPACTION = frozenset(
    {
        "ProjectionPushdownStrategy",
        "PredicatePushdownStrategy",
        "ManifestPruningStrategy",
        "LimitFilesPruningStrategy",
        "LimitPushdownStrategy",
        "TopNScanPushdownStrategy",
        "AggregateScanPushdownStrategy",
        "DistinctScanPushdownStrategy",
        "DistinctPushdownStrategy",
        "StatisticsOnlyResponseStrategy",
    }
)

def _validate_strategy_order(strategies) -> None:
    """Assert the declared ordering contract between strategies (WP-2).

    Each strategy may declare ``requires`` capability tokens that must be
    ``provides``-ed by a strategy ordered *earlier* in the pipeline (see the
    declarations on the strategy classes). This walks the list once and fails
    loudly if a requirement is unmet, so a careless reorder of
    ``OptimizerVisitor.strategies`` — or a typo in a token — is caught at
    construction time rather than surfacing as a wrong plan much later.

    Purely structural: it inspects the list order, never the plan, and runs
    once per OptimizerVisitor construction.
    """
    all_provided: set = set()
    for strategy in strategies:
        all_provided.update(strategy.provides)

    provided_so_far: set = set()
    for strategy in strategies:
        name = type(strategy).__name__
        for token in strategy.requires:
            if token not in all_provided:
                raise InvalidInternalStateError(
                    f"Optimizer strategy {name} requires capability '{token}', but no "
                    "strategy in the pipeline provides it (typo in a requires/provides "
                    "token, or a missing strategy)."
                )
            if token not in provided_so_far:
                providers = ", ".join(
                    type(s).__name__ for s in strategies if token in s.provides
                )
                raise InvalidInternalStateError(
                    f"Optimizer strategy {name} requires capability '{token}' (provided "
                    f"by {providers}) to run before it, but {name} is ordered earlier. "
                    "Fix the order of OptimizerVisitor.strategies."
                )
        provided_so_far.update(strategy.provides)


class OptimizerVisitor:
    def __init__(self, telemetry: QueryTelemetry, plan_context: PlanContext):
        """
        Initialize the OptimizerVisitor with a list of optimization strategies.
        Each strategy encapsulates a specific optimization rule.
        """
        self.telemetry = telemetry
        # The query's estimates and scan-statistics memo. Handed to every
        # strategy through OptimizerContext; never stored on plan nodes.
        self.plan_context = plan_context
        # Whether any optimize() run refreshed statistics. The refreshes here
        # record NO telemetry — every one is superseded by a later refresh or
        # describes a plan that no longer exists — so query_planner reads this
        # to know it owes one telemetry refresh of the FINAL plan (architect
        # ruling 2026-09-24: estimate telemetry describes the plan that runs).
        self.refreshed_statistics = False
        # Set per optimize() call — see its `required_outputs`.
        self._required_outputs = None
        self.strategies = [
            # Works out an uncorrelated scalar subquery the manifest answers exactly
            # and puts the literal in its predicate, so manifest pruning and the
            # plan-time meter see it. Before decorrelation: a folded subquery never
            # becomes a join, a refused one reaches decorrelation untouched.
            ScalarSubqueryFoldStrategy(telemetry),
            # Removes scalar subqueries by turning them into joins. Must run
            # before any strategy that reasons about joins or pushes predicates,
            # since it introduces a join and moves a predicate across it.
            DecorrelateSubqueryStrategy(telemetry),
            # Selects the files an OPTIMIZE rewrites, from manifest statistics.
            # Depends on no other strategy and provides nothing to any (D-11):
            # it constructs from the manifest rather than rewriting what others
            # produced, so its position here is arbitrary.
            CompactionPlanningStrategy(telemetry),
            # Moves an INNER join's single-leg ON conjuncts into a Filter above
            # the join, so every expression rewrite below (which visit Filter
            # nodes only) sees them exactly as it sees a WHERE predicate.
            JoinConditionHoistStrategy(telemetry),
            ConstantFoldingStrategy(telemetry),
            # Drops no-op LIMITs before StatisticsOnlyResponseStrategy runs, so
            # e.g. `SELECT COUNT(*) FROM t LIMIT n` is answered from the
            # manifest in this same pass instead of falling through to a scan.
            LimitEliminationStrategy(telemetry),
            StatisticsOnlyResponseStrategy(telemetry),
            BooleanSimplificationStrategy(telemetry),
            RedundantCastEliminationStrategy(telemetry),  # CAST(x AS T) where x is T -> x
            DisjunctionSimplificationStrategy(telemetry),
            # Derives implied-but-weaker per-column domain predicates (IN-list or
            # range) from an OR-of-AND filter that DisjunctionSimplification couldn't
            # factor (its branches share no identical predicate — e.g. TPC-H Q7's
            # bilateral trade filter). ANDs them onto the untouched OR so the split
            # below turns them into their own pushable Filter steps.
            DisjunctiveDomainPushdownStrategy(telemetry),
            SplitConjunctivePredicatesStrategy(telemetry),
            PredicateRewriteStrategy(telemetry),
            FunctionRewriteStrategy(telemetry),
            GroupKeyReductionStrategy(telemetry),
            PredicateCompactionStrategy(telemetry),
            # Projects an ON-clause expression operand as a real column on its own
            # leg, so `ON CAST(f.client AS VARCHAR) = l.client` becomes an ordinary
            # equi-join. Before every strategy that reasons about join keys (DPccp
            # edge classification, predicate pushdown, projection pushdown) and
            # after the expression simplifiers, so a cast or arithmetic that folds
            # away is never materialised as a column in the first place.
            JoinKeyMaterializationStrategy(telemetry),
            # LEFT/RIGHT OUTER joins whose null-extended rows a WHERE conjunct rejects become
            # INNER, so the join lowering and the orderer below can see them.
            OuterJoinSimplificationStrategy(telemetry),
            # Explicit INNER JOIN ... ON chains of 3+ relations become cross joins plus Filters,
            # the shape JoinPlanning orders. Before it, so the statistics refresh it triggers
            # sees the WHERE filters through the cross joins (inner joins are opaque to it).
            ExplicitJoinChainLoweringStrategy(telemetry),
            JoinPlanningStrategy(telemetry),  # Cost-based DPccp; no-op when flag off
            # `GROUP BY k` / `DISTINCT k` [ORDER BY k] LIMIT n: derive a key bound from manifest min/max so
            # the pushdown below turns it into file/row-group pruning. Before pushdown, and
            # quick to abandon - see its docstring.
            GroupLimitKeyBoundStrategy(telemetry),
            # `col ->> 'k'` over a READ_JSONL object column becomes a column the scan
            # reads directly (rugo's nested walk). Before pushdown, so the comparisons
            # on it push into the reader and the object itself drops out of the read.
            JsonlNestedExtractionStrategy(telemetry),
            # The same rewrite for a chain over a READ_PARQUET VARIANT column, which
            # the scan reads from the columns the file shredded the value into.
            ParquetVariantExtractionStrategy(telemetry),
            PredicatePushdownStrategy(telemetry),
            CrossJoinFilterPushdownStrategy(
                telemetry
            ),  # Convert CROSS JOIN + filters to INNER JOIN
            # An OR above an INNER join whose branches each read one leg: project
            # each branch as a bool on its leg so only bits cross the join. After
            # the two pushdowns above (the OR is what they could not place), before
            # ProjectionPushdown so the branch's source columns drop out of the scan.
            JoinDisjunctTaggingStrategy(telemetry),
            # Runs after pushdown so join-key ranges (from scan predicates) are
            # propagated; pushes the realized range onto the opposite scan.
            CorrelatedFiltersStrategy(telemetry),
            # Second compaction pass: CorrelatedFilters has just copied ranges
            # across equi-join keys onto the opposite leg, where they meet the
            # leg's own bounds for the first time. `p.id > 5 AND s.id < 3` over
            # `p.id = s.id` lands `id > 5 AND id < 3` on BOTH legs — a
            # contradiction the first pass ran too early to see.
            PredicateCompactionStrategy(telemetry),
            # Narrow a decorrelated subquery's leg to the keys the join can
            # consume. After pushdown, which is what makes the opposite leg
            # narrow enough to be worth copying.
            SemiJoinPushdownStrategy(telemetry),  # costed pair; before the reducer, see its docstring
            SemiJoinReducerStrategy(telemetry),
            # Top-N by COUNT(*) over very many groups: count first, then aggregate the
            # winners only. After pushdown (a filtered scan declines) and the reducer.
            CountFirstTopGroupsStrategy(telemetry),
            ManifestPruningStrategy(telemetry),  # Apply after predicate pushdown
            FilterImpliedGroupKeyReductionStrategy(telemetry),
            ProjectionPushdownStrategy(telemetry),
            # Sink pure-retag INT64::TIMESTAMP[unit] casts into the scan output
            # type (reader retags; cast resolves to identity). After projection
            # pushdown so scan.columns/scan.predicates are settled.
            TimestampCastSinkStrategy(telemetry),
            JoinEliminationStrategy(telemetry),
            JoinRewriteStrategy(telemetry),
            JoinAlgorithmStrategy(telemetry),
            DistinctPushdownStrategy(telemetry),
            # Drops a sort a later sort supersedes (a view's ORDER BY read by a
            # query that orders again). Before OperatorFusionStrategy so the sort
            # that SURVIVES is the one considered for Order+Limit fusion, and
            # before RedundantOperationsStrategy strips the Subquery boundary
            # nodes it walks through — it allows for them rather than needing
            # them gone.
            RedundantSortEliminationStrategy(telemetry),
            LimitPushdownStrategy(telemetry),
            LimitFilesPruningStrategy(telemetry),  # Prune files for LIMIT queries (after pushdown)
            RowIdPagingStrategy(telemetry),  # ORDER BY $row_id LIMIT/OFFSET reads one page; before fusion
            #            EmptyTableStrategy(telemetry),
            # LIKE compiled to tyran once every pushdown has offered the LIKE itself to
            # its connector (a SQL connector renders it); before ordering, which costs it.
            LikeToTyranStrategy(telemetry),
            PredicateOrderingStrategy(telemetry),
            # Strips no-op Subquery boundary nodes (among other redundant nodes) —
            # a `FROM (SELECT ...)` leaves a Subquery node between the two Project
            # nodes it wraps, so Project<->Project fusion must run AFTER this, once
            # the pair is directly adjacent, not before.
            RedundantOperationsStrategy(telemetry),
            # Fuses Order+Limit into a HeapSort. AFTER RedundantOperationsStrategy
            # for the same reason ProjectFusionStrategy is: the rule requires the
            # Order's single outgoing edge to land on the Limit, and a view or
            # derived table leaves a Subquery boundary node between them. Run any
            # earlier and `FROM (... ORDER BY ...) LIMIT n` never fuses — it kept
            # a full Sort and, because TopNScanPushdownStrategy matches a
            # HeapSort, never pushed the top-N into the scan either.
            # The strategies it now runs after are unaffected by the Limit still
            # being a node: LimitPushdownStrategy treats Order as a barrier, so
            # the LIMIT is anchored above the sort and cannot reach a scan (which
            # would be a wrong-rows bug), and LimitFilesPruningStrategy only ever
            # reads a scan's `limit`, which that barrier leaves unset.
            OperatorFusionStrategy(telemetry),
            # Fuses adjacent Project->Project pairs into one physical pass. After
            # ProjectionPushdownStrategy so it sees already-pruned column lists,
            # and after RedundantOperationsStrategy so Subquery boundary nodes
            # between two Projects are already gone.
            ProjectFusionStrategy(telemetry),
            # Fuses a join with the aggregate that consumes it (annotation only; the
            # compiler lowers the pair). After ProjectFusion so the join order and
            # build sides are final and no boundary node sits between the two.
            GroupJoinStrategy(telemetry),
            # The scan-absorbing pushdowns. All three need the operator to read
            # DIRECTLY from the Scan, and the Project a SELECT list leaves between
            # them and the Scan is only removed by RedundantOperations/ProjectFusion
            # above — before that point the HeapSort is adjacent to a Scan only for
            # `SELECT *`, and the top-N spec was never stamped on a real query.
            TopNScanPushdownStrategy(telemetry),  # WP-2: top-N spec onto scan feeding HeapSort
            AggregateScanPushdownStrategy(telemetry),  # remote GROUP BY / aggregate, node removed
            DistinctScanPushdownStrategy(telemetry),  # remote DISTINCT, node removed
            # After RedundantOperationsStrategy/ProjectFusionStrategy so the chain
            # between a ranking Window and its `WHERE rank <= K` filter is already
            # collapsed (no Subquery boundary, adjacent Projects fused) — fewer hops
            # for the search to walk through.
            WindowTopKFusionStrategy(telemetry),
            ConstantFoldingStrategy(telemetry),
            # (The execution estimates the native sinks size themselves from —
            # join output rows, GROUP BY / DISTINCT group counts — are computed by
            # the physical planner from the final plan: execution_estimates.py.)
            # Runs dead last: it enumerates every reference to a column, so
            # every strategy that can add, remove or rewrite one must already
            # have run. Annotates scans only — it rewrites nothing.
            LengthOnlyColumnStrategy(telemetry),
        ]
        _validate_strategy_order(self.strategies)

    def traverse(self, plan: LogicalPlan, strategy) -> LogicalPlan:
        """
        Traverse the logical plan tree and apply the given optimization strategy.

        Parameters:
            plan (LogicalPlan): The logical plan to optimize.
            strategy: The optimization strategy to apply.

        Returns:
            LogicalPlan: The optimized logical plan.
        """
        if not plan:
            # Empty plan, return as-is
            return plan

        root_nid = plan.exit_point()
        context = OptimizerContext(plan, self.plan_context)
        if self._required_outputs:
            context.collected_identities.update(self._required_outputs)
        if strategy.rebuilds_plan:
            # Rebuild-from-empty strategies re-add every surviving node and
            # edge themselves; they must start from nothing, not from a view
            # of the input plan — see OptimizationStrategy.rebuilds_plan.
            context.optimized_plan = LogicalPlan(context.plan_context)

        working_plan = context.optimized_plan
        # The walk is fixed up front, natively: top-down from the head, each node
        # before its producers, producers in ingoing order. Strategies mutate the
        # WORKING plan, never `plan`, so the order cannot change under the walk.
        pre_optimized_tree = context.pre_optimized_tree
        visit = strategy.visit
        for nid, parent_nid in plan.visit_order(root_nid):
            context.node_id = nid
            context.parent_nid = parent_nid
            context = visit(pre_optimized_tree[nid], context)

        # some strategies operate on the entire plan at once, or need to be told
        # there's no more nodes, we handle both with the .complete
        optimized_plan = strategy.complete(context.optimized_plan, context)
        if optimized_plan is working_plan:
            # The copy-on-write view (PlanGraph.cow_view): a pass that never
            # mutated hands the input plan back untouched (no copy was ever
            # taken); a pass that did hands back the materialized working copy.
            # A rebuild-from-empty plan is its own unwrap and lands below.
            optimized_plan = working_plan.unwrap()
        if not optimized_plan:
            # A rebuild-from-empty strategy whose every visit early-returned
            # (e.g. nothing in the plan concerned it) never added a node; an
            # empty plan is "no change", never a result.
            return plan
        return optimized_plan

    def optimize(self, plan: LogicalPlan, required_outputs=None) -> LogicalPlan:
        """
        Optimize the logical plan by applying all registered strategies in sequence.

        Parameters:
            plan (LogicalPlan): The logical plan to optimize.
            required_outputs: identities the plan must emit whatever its head node
                reads — a shared CTE body, whose boundary (the node that stated its
                width) is stripped before this pass. Seeds every strategy's
                `collected_identities`, i.e. projection pushdown's liveness.

        Returns:
            LogicalPlan: The fully optimized logical plan.
        """
        self._required_outputs = required_outputs
        current_plan = plan
        # Plans enter the optimizer with no propagated statistics, so treat them
        # as stale until refresh_statistics has populated per-node estimates.
        current_plan.statistics_are_stale = True
        from opteryx.planner.optimizer.strategies.compaction_planning import (
            plan_has_compaction,
        )

        is_compaction = plan_has_compaction(current_plan)
        for strategy in self.strategies:
            strategy_name = type(strategy).__name__
            is_disabled = _STRATEGY_DISABLE_FLAGS.get(strategy_name)
            if is_disabled is not None and is_disabled():
                continue
            if is_compaction and strategy_name in _STRATEGIES_SKIPPED_ON_COMPACTION:
                continue
            if strategy.should_i_run(current_plan):
                if (
                    strategy.optimization_technique == "cost"
                    and current_plan.statistics_are_stale
                ):
                    current_plan = refresh_statistics(current_plan, self.plan_context)
                    self.refreshed_statistics = True
                before = (len(current_plan), current_plan.edge_count())
                previous_plan = current_plan
                pre_epoch = current_plan.mutation_epoch
                pre_writes = current_plan.step_writes()
                current_plan = self.traverse(current_plan, strategy)
                # Did the strategy actually change anything? Every plan change
                # goes through a Graph mutator (node replace, add/remove of
                # nodes or edges), each of which bumps mutation_epoch. A copy
                # starts at epoch 0, so: same object back -> epoch moved; a
                # copy (or freshly built plan) back -> any mutation after the
                # copy was taken. A strategy handing back an untouched copy
                # counts as unchanged.
                #
                # A strategy can also change a step's FIELDS without touching the
                # graph; every field setter bumps the step's write_count, so a moved
                # sum of write counts is a changed plan too (architect ruling Q2:
                # typed-field writes mark statistics stale).
                step_written = current_plan.step_writes() != pre_writes
                if current_plan is previous_plan:
                    plan_changed = current_plan.mutation_epoch != pre_epoch or step_written
                else:
                    plan_changed = current_plan.mutation_epoch > 0 or step_written
                    # Graph.copy() does not carry instance attributes, so a
                    # strategy that hands back a copy drops the staleness flag.
                    # Carry it over; the plan_changed branch below re-marks it
                    # when warranted.
                    current_plan.statistics_are_stale = previous_plan.statistics_are_stale
                self.telemetry.add_plan_rewrite(
                    "optimizer",
                    strategy.__class__.__name__,
                    before,
                    (len(current_plan), current_plan.edge_count()),
                )
                if config.VALIDATE_OPTIMIZER_PLANS:
                    # Debug guardrail (WP-3): localise plan corruption to the
                    # strategy that produced it. Off by default; zero cost then.
                    validate_plan(current_plan, where=strategy.__class__.__name__)
                if plan_changed:
                    # The strategy rewrote the plan (heuristic or cost — either
                    # way the attached estimates now describe a plan shape that
                    # no longer exists), so the next cost-based strategy must
                    # refresh. An untouched plan keeps its statistics —
                    # refreshing them again would only recompute the same values.
                    current_plan.statistics_are_stale = True
                ## DEBUG: print(f"AFTER {strategy.__class__.__name__}")
                ## DEBUG: print(current_plan.draw())
        # DEBUG: print("AFTER OPTIMIZATION")
        # DEBUG: print(current_plan.draw())
        return current_plan



@reports_written_names
def do_optimizer(
    plan: LogicalPlan,
    telemetry: QueryTelemetry,
    plan_context: PlanContext,
) -> LogicalPlan:
    """
    Perform optimization on the given logical plan.

    Parameters:
        plan (LogicalPlan): The logical plan to optimize.
        telemetry (QueryTelemetry)
        plan_context: the query's PlanContext — estimates and the scan
            base-statistics memo, shared with the result-size guard, the
            billing meter and physical planning. Never stored on nodes. Its
            `shared_ctes` (materialize-once CTE bodies, dependencies first) are
            optimized too and replaced with their optimized plans - each body
            coordinated with its references and optimized in its own right (see
            opteryx/planner/optimizer/shared_cte.py).

    Returns:
        LogicalPlan: The optimized logical plan.
    """
    if config.DISABLE_OPTIMIZER:  # pragma: no cover
        message = "[OPTERYX] The optimizer has been disabled, 'DISABLE_OPTIMIZER' variable is TRUE."
        print(message)
        telemetry.add_message(message)
        plan.statistics_are_stale = True
        plan_context.statistics_estimated_by_optimizer = False
        for body in plan_context.shared_ctes.values():
            body.statistics_are_stale = True
        return plan
    optimizer = OptimizerVisitor(telemetry, plan_context)
    shared = dict(plan_context.shared_ctes)

    if shared:
        from opteryx.planner.optimizer.shared_cte import coordinate_shared_cte

        # Estimates first: a reference leaf carries no manifest, so the main
        # plan's cost-based strategies would otherwise see UNKNOWN where the
        # body's output estimate is derivable. Dependencies first, so a body
        # referencing another shared CTE already sees ITS estimate.
        for key, body in shared.items():
            body = refresh_statistics(body, plan_context)
            plan_context.statistics.set_cte(key, body.exit_point())

        # A recursive CTE's references carry its ANCHOR's estimate: the fixpoint's
        # true cardinality has no model yet (docs/RECURSIVE_CTE_DESIGN.md §5.4)
        # and the anchor is an honest lower bound — better than UNKNOWN for join
        # ordering, and still labelled an estimate.
        for rkey, meta in plan_context.recursive_ctes.items():
            anchor_body = shared.get(meta["anchor_key"])
            if anchor_body is None:
                continue
            plan_context.statistics.set_cte(rkey, anchor_body.exit_point())

    plan = optimizer.optimize(plan)

    if shared:
        # Dependents first (reverse topological order): when a body is
        # coordinated, every plan that references it — the main plan and any
        # shared body that reads it — has already been optimized, so the
        # filters and projections above its references have settled.
        optimized: dict = {}
        for key in reversed(list(shared.keys())):
            body, outputs = coordinate_shared_cte(
                shared[key], [plan] + list(optimized.values()), key, telemetry
            )
            optimized[key] = optimizer.optimize(body, required_outputs=outputs)
        # hand back in dependencies-first order — binding used it, compilation
        # relies on it (a producer pipeline must exist before its consumers)
        plan_context.shared_ctes = {key: optimized[key] for key in shared.keys()}

    # See OptimizerVisitor.refreshed_statistics.
    plan_context.statistics_estimated_by_optimizer = optimizer.refreshed_statistics

    return plan
