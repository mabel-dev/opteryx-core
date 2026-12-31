# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Optimization Rule - Projection Pushdown

Type: Heuristic
Goal: Read and carry only the columns some operator above actually uses

Walks the plan top-down collecting the identities each operator reads and narrows
every node's output — and, at the leaf, the Scan's column list — to what is
demanded above it. Unlike the other strategies it moves nothing; it only collects
and updates the used-column sets. Rebuilds the plan.

Order:
    After:  every strategy that adds or removes a column reference —
            PredicatePushdown (a predicate's columns are demanded where it landed),
            JoinKeyMaterialization, JsonlNestedExtraction, GroupKeyReduction,
            FilterImpliedGroupKeyReduction, SemiJoinReducer, ManifestPruning.
    Before: TimestampCastSink, DistinctPushdown, ProjectFusion, LengthOnlyColumn
            (all declare requires projection-pushed), OperatorFusion (the HeapSort
            takes the Order's active-column set), RedundantOperations (a Project is
            judged no-op against the pruned width beneath it), JoinElimination,
            AggregateScanPushdown, DistinctScanPushdown.
    Declares: provides projection-pushed.

Rewrite:
    SELECT a FROM t WHERE b > 1
    ->
    SELECT a FROM (SELECT a, b FROM t) WHERE b > 1      -- the scan reads a and b, not t.*

We bind from the scans, exposing the available columns to each operator
as we make our way to the top of the plan (usually the SELECT). The projection
pushdown is done as part of the optimizers, but isn't quite like the other
optimizations; this is collecting used column information as it goes from the
top of the plan down to the selects. The other optimizations tend to move or
remove operations, or update what a step does, this is just collecting and
updating the used columns.

A search index column (MATCH, COSINE, BM25 read it in place of the text it describes) is
in no SELECT list, so nothing between the table and the search passes it on. Where one is
read above a Project that outputs its text, it is added to that Project's passthrough.
"""

from typing import Set

from opteryx.exceptions import UnsupportedSyntaxError
from opteryx.expression import NodeType
from opteryx.expression import get_all_nodes_of_type
from opteryx.models import LogicalColumn
from opteryx.planner.logical_planner import LogicalPlan
from opteryx.planner.logical_planner import PlanStep
from opteryx.planner.logical_planner import LogicalPlanStepType

from .optimization_strategy import OptimizationStrategy
from .optimization_strategy import OptimizerContext
from opteryx.compiled.structures.plan_steps import steps_with


# Nodes that may sit between a bare `SELECT *` leg's relation and its Union without
# fixing the leg's width: a WHERE, an ORDER BY, a LIMIT.
_WIDTH_PRESERVING = (
    LogicalPlanStepType.Filter,
    LogicalPlanStepType.Order,
    LogicalPlanStepType.HeapSort,
    LogicalPlanStepType.Limit,
)


def _union_fed_by_leg_root(tree, nid):
    """The Union node whose leg is rooted at relation node `nid` with NO width-fixing
    node between them (no Project, Aggregate, Join, Window...), else None.

    Such a leg is a bare `SELECT * FROM t` (its Project pruned away), whose identities
    are independent of the union's, so the identity intersection under-matches and the
    leg must supply its first N columns, N being that union's width. A scan reached
    through its leg's Project, or buried under a join or an aggregate, gets its
    demand from the identities collected on the way down, and must not be widened.
    """
    while True:
        outgoing = tree.outgoing_edges(nid)
        if len(outgoing) != 1:
            return None
        consumer = outgoing[0][1]
        step = tree[consumer]
        if step.node_type == LogicalPlanStepType.Union:
            return step
        if step.node_type not in _WIDTH_PRESERVING:
            return None
        nid = consumer


_AGGREGATES = (LogicalPlanStepType.Aggregate, LogicalPlanStepType.AggregateAndGroup)


def _identifiers(value, inside_aggregates: bool):
    """The identities `value` reads; without `inside_aggregates`, not those an aggregate
    function reads, which an aggregation below has already computed."""
    if value.node_type == NodeType.AGGREGATOR and not inside_aggregates:
        return
    if value.node_type == NodeType.IDENTIFIER and value.schema_column:
        yield value.schema_column.identity
    for child in value.children():
        yield from _identifiers(child, inside_aggregates)


def _index_column(column, arena) -> LogicalColumn:
    return LogicalColumn(
        node_type=NodeType.IDENTIFIER,
        source_column=column.name,
        source=(column.origin[0] if column.origin else None),
        schema_column=column,
        arena=arena,
    )


def _indexes_passing(node: PlanStep, context: OptimizerContext) -> list:
    """The search index columns read above `node` whose text `node` outputs, as columns.

    Raises where the text's rows are merged on the way: the index of the merged row is
    not any one row's."""
    indexes = context.plan_context.search_index_columns
    wanted = above = context.bag.setdefault("search_indexes_read", set())
    merges = None
    if node.node_type == LogicalPlanStepType.Distinct:
        context.bag["search_indexes_read_above_distinct"] = set(wanted)
    if context.seen_distincts and node.node_type in (
        LogicalPlanStepType.Project,
        LogicalPlanStepType.Scan,
    ):
        merges, above = "DISTINCT", context.bag["search_indexes_read_above_distinct"]
    if node.node_type == LogicalPlanStepType.Project:
        outputs = [*node.columns, *(node.passthrough_columns or [])]
    elif node.node_type == LogicalPlanStepType.AggregateAndGroup:
        outputs, merges = node.groups, "GROUP BY"
    elif node.node_type == LogicalPlanStepType.Union:
        outputs, merges = node.columns or [], "UNION"
    else:
        outputs = []
    output = {c.schema_column.identity for c in outputs if c.schema_column}
    if node.node_type == LogicalPlanStepType.Join:
        output = {c.identity for schema in node.schemas.values() for c in schema.columns}
    elif node.node_type == LogicalPlanStepType.Scan and merges:
        output = {c.identity for c in node.schema.columns} - indexes.keys()
    passing = [
        index
        for identity, (source, index) in indexes.items()
        if identity in above and identity not in output and source.identity in output
    ]
    if passing and merges:
        raise UnsupportedSyntaxError(
            f"A search reads its column's index, which does not pass through **{merges}**. "
            f"Search inside the subquery, before the **{merges}**, where the table is read."
        )
    if node.node_type != LogicalPlanStepType.Scan:  # its columns are what it offers
        for column in node.columns or []:
            wanted.update(_identifiers(column, node.node_type in _AGGREGATES))
    return [_index_column(index, context.plan_context.expressions) for index in passing]


class ProjectionPushdownStrategy(OptimizationStrategy):
    rebuilds_plan = True  # rebuilds the whole plan into an empty working plan
    provides = ("projection-pushed",)

    def visit(self, node: PlanStep, context: OptimizerContext) -> OptimizerContext:
        """
        Optimize the given node by pushing projections down in the plan.

        Args:
            node: The current node in the logical plan to be optimized.
            context: The context carrying the state and information for optimization.

        Returns:
            The updated context, including updated node information.
        """
        # Everything BELOW an unclosed Distinct is read by that Distinct, so nothing
        # below it is dead. A Distinct with no ON dedups on EVERY column that reaches
        # it (compiler.py's DistinctNode branch: "empty on_idx == all columns"), and a
        # DISTINCT ON's key expressions are not in `node.columns`, so neither shape's
        # demand is visible in `collected_identities`. Recording the outer demand here
        # would understate it, and an operator that prunes on `pre_update_columns`
        # then deletes the dedup key: `SELECT COUNT(*) FROM (A EXCEPT B)` reduced the
        # anti-join's EMIT set to zero columns, leaving the Distinct to dedup on
        # nothing and collapse the whole set operation to a single row — 1 where the
        # answer was 6. Empty is the established UNKNOWN sentinel every consumer reads
        # as "keep every column" (see _live_positions in compiler.py), which is
        # exactly the claim being made.
        #
        # The region closes at the next Project, where `seen_distincts` resets below:
        # a Project fixes its own output width (and is itself protected from pruning
        # by the same counter), so operators beneath it can prune normally. Plain
        # `SELECT DISTINCT` sits directly on its Project and so closes the region
        # immediately — this costs nothing there. It stays open only where there is no
        # Project between the Distinct and the operator, which is the set-operation
        # shape: Distinct straight onto the semi/anti join the set op was rewritten to.
        #
        # The same holds for a sort inside a UNION leg. A UNION aligns its legs by
        # POSITION (compiler.py's UnionNode: each leg's first N columns), but the
        # demand collected from above is by IDENTITY — and it is the LEFT leg's
        # identities, the union's declared output. A sort in the RIGHT leg therefore
        # saw none of its own columns as live, emitted zero of them, and the union
        # refused the plan as "a UNION leg narrower than the union schema". (The left
        # leg survived only because its identities happen to be the declared ones.)
        # The leg's width is fixed by its own Project below the sort, so the sort has
        # nothing to prune: UNKNOWN, keep every column.
        if context.seen_distincts or (
            context.seen_unions
            and node.node_type in (LogicalPlanStepType.Order, LogicalPlanStepType.HeapSort)
        ):
            node.pre_update_columns = set()
        else:
            node.pre_update_columns = set(context.collected_identities)

        indexes = context.plan_context.search_index_columns
        passing = _indexes_passing(node, context) if indexes else []

        # If we're at a union, it changes what we think we know about the columns.
        if node.node_type == LogicalPlanStepType.Union:
            context.seen_unions += 1
        if node.node_type == LogicalPlanStepType.Distinct:
            context.seen_distincts += 1

        # If we're at the something other than the top project (e.g. in a subquery)
        # in a plan we may be able to remove some columns (and potentially some
        # evaluations) if the columns aren't referenced in the outer query.
        if node.node_type == LogicalPlanStepType.Project:
            if (
                context.seen_unions == 0
                and context.seen_projections > 0
                and context.seen_distincts == 0
            ):
                node.columns = [
                    n for n in node.columns if n.schema_column.identity in node.pre_update_columns
                ]
            if context.seen_unions == 0:
                context.seen_projections += 1
            context.seen_distincts = 0
            if passing:
                node.passthrough_columns = [*(node.passthrough_columns or []), *passing]

        # Subqueries act like all columns are referenced.
        #
        # Scans are excluded for a different reason: this pass ASSIGNS a Scan's
        # `.columns`, so reading it back as evidence of demand is circular. The binder
        # seeds every Scan with its full schema (see binder/dataset.py::visit_scan, so
        # the plan is runnable when this strategy's kill-switch is set), and collecting
        # that seed would put every column of the table into `collected_identities` —
        # the "push all the projections" block below would then match the full width
        # and prune nothing, silently turning this optimization into a no-op. The
        # identities that keep a scan's columns alive come from the Project/Filter/Join
        # nodes ABOVE it, which are visited first (traversal is top-down).
        if node.node_type not in (
            LogicalPlanStepType.Subquery,
            LogicalPlanStepType.Scan,
            # same circularity as Scan: this pass ASSIGNS a ref's `.columns`
            LogicalPlanStepType.MaterializedCteRef,
        ):
            if node.columns:  # Assumes node.columns is an iterable or None
                collected_columns = self.collect_columns(node)
                context.collected_identities.update(collected_columns)

        # READ_JSONL, READ_PARQUET, and READ_CSV are included narrowly (by function
        # name, not node type alone): unlike VALUES/UNNEST/GENERATE_SERIES -- the
        # other LogicalPlanStepType.FunctionDataset shapes -- they have a real
        # backing reader (rugo's JSONL/CSV decoders / the native ParquetReadNode)
        # that can honor a reduced column list, so pruning `node.columns` here is
        # safe and lets physical_planner push the surviving projection into the
        # scan. The other FunctionDataset kinds are deliberately left out: they
        # build a single in-memory Morsel from `node.columns` directly and pruning
        # their behavior hasn't been vetted against this pass.
        is_pushable_function_dataset = (
            node.node_type == LogicalPlanStepType.FunctionDataset
            and node.function in ("READ_JSONL", "READ_PARQUET", "READ_CSV", "READ_AVRO", "READ_ORC", "READ_VORTEX")
        )
        if (
            (
                node.node_type
                in (
                    LogicalPlanStepType.Scan,
                    LogicalPlanStepType.Subquery,
                    LogicalPlanStepType.Union,
                    LogicalPlanStepType.MaterializedCteRef,
                )
                or is_pushable_function_dataset
            )
            and node.node_type in steps_with("schema")
            and node.schema is not None
            and node.schema.columns is not None
        ):
            # Push all of the projections
            node_columns = [
                LogicalColumn(
                    node_type=NodeType.IDENTIFIER,
                    source_column=col.name,
                    source=(col.origin[0] if col.origin else None),
                    schema_column=col,
                    arena=context.plan_context.expressions,
                )
                for col in node.schema.columns
                # Inside an open Distinct region every column reaching the Distinct
                # is a dedup key, so the leaf must supply its full width.
                # `SELECT DISTINCT *` has no Project at all — the Distinct sits
                # straight on the Scan — so `collected_identities` holds only the
                # OUTER demand: nothing for `SELECT COUNT(*) FROM (SELECT DISTINCT *
                # FROM t)`, which pruned the scan to zero columns and collapsed the
                # dedup to one row (n = 1), and just `a` for `COUNT(a)`, which
                # deduped on `a` alone and undercounted silently.
                if col.identity in context.collected_identities
                # a search index column is no value of the row: DISTINCT does not compare it
                or (context.seen_distincts and col.identity not in indexes)
            ]
            if indexes:  # last: a UNION reads the first columns of a `SELECT *` leg, by position
                node_columns.sort(key=lambda column: column.schema_column.identity in indexes)

            # A Scan/Subquery leg of a UNION whose own Project was pruned away
            # (bare `SELECT *`, no Project node at all) has a schema with its OWN,
            # independently-minted column identities (mint_column_identity is
            # random per relation, by design). `context.collected_identities` at
            # this point may instead hold the SIBLING leg's identities: identity
            # collection resets only at a Project node, and this leg has none.
            # `node_columns` then comes back short even though the full width is
            # needed — the previous behaviour silently pushed too few columns onto
            # this leg while its sibling kept its correct width, and the physical
            # compiler's positional UNION alignment then rejected the plan with
            # "a UNION leg narrower than the union schema".
            #
            # The under-match is not always EMPTY: a `WHERE` clause on this same
            # leg has its own Filter node, which (unlike Scan) already carries
            # `.columns` at generic-collection time (line ~74 above) — one of
            # THIS leg's own genuinely-correct identities (e.g. the predicate's
            # `id`) gets folded into `collected_identities` in passing, so the
            # identity intersection below can return a small NON-empty result
            # that is still wrong (verified: 1-of-20 matched, silently, via the
            # filter's `id` alone) — checking for emptiness alone misses this.
            # The only inherently sound signal is width: a UNION requires equal
            # arity across every leg by construction (see compiler.py — one
            # width is chosen and applied positionally to all legs), so ANY
            # match narrower than the union's own resolved width is a bug,
            # never a legitimate result — there is no query for which a leg is
            # SUPPOSED to contribute fewer columns than its siblings.
            #
            # UNION output is positional, not identity-matched — see compiler.py's
            # UnionNode handling ("each leg's first N columns become the union's
            # column_ids"). So an under-matched leg must supply its own first N
            # schema columns, not an identity intersection against a possibly-
            # foreign identity set. N is the width the UNION node itself was
            # just pruned to (stashed below when node_type is Union).
            #
            # A Scan/Subquery reached via its OWN Project (which re-seeds
            # collected_identities correctly before reaching its Scan) already
            # matches the full width through the ordinary identity path above
            # and is unaffected — this only fires on an actual shortfall.
            #
            # Known gap: does not re-derive N as each nested union's own width if
            # a UNION leg itself contains a further UNION — context.bag holds one
            # slot, last-write-wins. No known query pattern in the current test
            # suite exercises that; flagged rather than solved speculatively.
            #
            # is_pushable_function_dataset (READ_JSONL/READ_PARQUET/READ_CSV) belongs
            # here too: the "push all" branch above (lines ~91-100) already treats it
            # identically to Scan/Subquery, so it hits the exact same identity-
            # collision shortfall this fallback exists for — `SELECT * FROM
            # READ_JSONL(...) AS s1 UNION ALL SELECT * FROM READ_JSONL(...) AS s2`
            # pruned s1 (or s2)'s columns to empty before this was added, and
            # JsonlReadNode.read_morsels then failed loud with "this file's columns
            # [...] do not match the expected []" — not a silent wrong answer, but
            # a real query this engine should run. Omitting it here while including
            # it above was the gap, not a deliberate narrower scope.
            if (
                node.node_type
                in (
                    LogicalPlanStepType.Scan,
                    LogicalPlanStepType.Subquery,
                    LogicalPlanStepType.MaterializedCteRef,
                )
                or is_pushable_function_dataset
            ) and context.seen_unions > 0 and node.schema.columns:
                # ONLY for a leg ROOT: the width is that of the Union this leg feeds. Every
                # Scan beneath a union used to get here with a "width" that defaulted to its
                # own full schema (nothing ever recorded the union's: the record sat in a
                # block Union is not eligible for), so `len(node_columns) < width` was always
                # true and every scan under a union, however deep in a leg, was reset to ALL
                # its columns: catalog_sales 34 for the 6 a leg uses, 3.5x the bytes.
                union = _union_fed_by_leg_root(context.pre_optimized_tree, context.node_id)
                width = len(union.columns or []) if union is not None else 0
                read = [c for c in node_columns if c.schema_column.identity in indexes]
                if len(node_columns) - len(read) < width:
                    node_columns = [
                        LogicalColumn(
                            node_type=NodeType.IDENTIFIER,
                            source_column=col.name,
                            source=(col.origin[0] if col.origin else None),
                            schema_column=col,
                            arena=context.plan_context.expressions,
                        )
                        for col in [c for c in node.schema.columns if c.identity not in indexes][:width]
                    ] + read

            # Update the node with the pushed columns
            node.columns = node_columns

        if node.node_type == LogicalPlanStepType.Join:
            node_columns = []

            # "$derived"/"$project" is the query-wide scratch registry every
            # computed expression is minted into while binding (see
            # binding_context.py's initial schemas and binder/project.py's
            # rename). A Join's `.schemas` is a REFERENCE to that same live
            # dict (binder/join.py: `node.schemas = context.schemas`), not a
            # snapshot - so by the time this optimizer pass runs, well after
            # binding has finished, it holds every derived column the WHOLE
            # query minted, including ones computed by nodes ABOVE this join
            # (e.g. the outer SELECT list's `a + b` over two single-column
            # cross-joined subqueries) that this join cannot possibly emit.
            # Treating membership there as "this join produces this column"
            # pulled `a + b`'s identity onto a bare cross join, which made
            # RedundantOperationsStrategy think the Project computing it was
            # a no-op reselection and delete it - the compiled plan then had
            # nothing left to actually compute `a + b`, and
            # compile_to_native's Exit-column resolution failed with
            # "an output column the engine could not resolve here".
            for schema_name, schema in node.schemas.items():
                if schema_name in ("$derived", "$project"):
                    continue
                node_columns.extend(
                    [
                        LogicalColumn(
                            node_type=NodeType.IDENTIFIER,
                            source_column=col.name,
                            source=(col.origin[0] if col.origin else None),
                            schema_column=col,
                            arena=context.plan_context.expressions,
                        )
                        for col in schema.columns
                        if col.identity in node.pre_update_columns
                    ]
                )

            # Update the node with the pushed columns
            node.columns = node_columns + passing

        context.optimized_plan.add_node(node.shallow_copy(), nid=context.node_id)
        if context.parent_nid:
            # Re-adding the edge must preserve its relationship: a join leg label
            # records which side of the parent join this branch feeds. Read it from
            # the pre-optimized tree — `optimized_plan` is rebuilt top-down from
            # empty, so the edge does not exist in it yet.
            context.optimized_plan.add_edge(
                context.node_id,
                context.parent_nid,
                context.pre_optimized_tree.relationship(context.node_id, context.parent_nid),
            )

        return context

    def complete(self, plan: LogicalPlan, context: OptimizerContext) -> LogicalPlan:
        # No finalization needed for this strategy
        return plan

    def collect_columns(self, node: PlanStep) -> Set[str]:
        """
        Collect and return the set of column identities from the given node.

        Args:
            node: The node from which to collect column identities.

        Returns:
            A set of column identities.
        """
        identities = set()
        columns = list(node.columns or [])  # Ensuring that node.columns is iterable
        # A Project emits `columns ∪ passthrough_columns` (see redundant_operators and
        # predicate_pushdown, which both union them): ORDER BY / HAVING expressions
        # absent from the SELECT list ride through the Project so the node ABOVE it can
        # read them. Collecting only from node.columns under-counts, and an
        # under-count is the one real hazard here — every node BELOW the Project then
        # records a `pre_update_columns` missing a column the Project will demand, and
        # an operator that prunes on that set (join payload, GROUP BY key store) drops
        # a live column.
        if node.node_type == LogicalPlanStepType.Project:
            columns += list(node.passthrough_columns or [])
        for column in columns:
            if column.node_type == NodeType.IDENTIFIER and column.schema_column:
                identities.add(column.schema_column.identity)
            else:
                # A COMPUTED column has TWO possible sources, and which one is used is
                # decided later, by the compiler: recompute it from its inputs, or read
                # it already-materialized off the stream (_add_computed skips an
                # identity the layout already carries). So BOTH the inputs and the
                # computed column's OWN identity are potentially live below this node,
                # and collecting only the inputs is the under-count this docstring
                # warns about.
                #
                # It bites where a computed column is materialized by the node below:
                # a GROUP BY key. `SELECT TRUNC(id,1) AS d, COUNT(*) ... GROUP BY ALL`
                # normally has its Project folded away by redundant_operators, so
                # nothing asked the question — but a UNION leg KEEPS its Project.
                # Missing the derived identity made _group_key_emit rule that key dead,
                # the groupby sink then dropped its value store, and the surviving
                # Project tried to recompute TRUNC over an `id` the aggregate no longer
                # carried: "expression references column ... which the stream does not
                # carry". The first leg escaped only by accident (union output identity
                # == first leg's identity); the second leg failed.
                #
                # The same holds for every computed SUB-expression, not just the root:
                # `SELECT LENGTH(UPPER(name)), COUNT(*) ... GROUP BY UPPER(name)` reads
                # the key `UPPER(name)` from inside `LENGTH(...)`. Collecting only the
                # root and the leaves saw `LENGTH(...)` and `name` — the key looked
                # dead, the sink dropped it, and the Project fell back to recomputing
                # it from a `name` the aggregate never emits. So walk every node.
                identities.update(
                    col.schema_column.identity
                    for col in get_all_nodes_of_type(column, ("*",))
                    if col.schema_column
                )

        # A Window node reads its PARTITION BY / ORDER BY columns — and a
        # navigation function's (LAG/LEAD) argument column — at execution time
        # even though none of them are in node.columns (which holds only the
        # emitted window outputs). They must not be pruned from the input.
        if node.node_type == LogicalPlanStepType.Window:
            # Every node of a key, not just its root: `ORDER BY COALESCE(epss, 0)`
            # reads `epss`, and collecting only the root's identity pruned it.
            for col in [*(node.partition_by or []), *(o[0] for o in node.order_by or [])]:
                identities.update(
                    n.schema_column.identity
                    for n in get_all_nodes_of_type(col, ("*",))
                    if n.schema_column
                )
            for _kind, _identity, arg_node, _offset in node.window_functions or []:
                if arg_node is None:
                    continue
                for col in get_all_nodes_of_type(arg_node, (NodeType.IDENTIFIER,)):
                    if col.schema_column:
                        identities.add(col.schema_column.identity)

        # A FramedWindow node's argument columns (SUM/COUNT/AVG/MIN/MAX's operand)
        # are read by the native sink at execution time even though they are not in
        # node.columns — same reasoning as the ranking Window node above, and the
        # same trap: harvest ONLY here misses them and the scan prunes them away.
        if node.node_type == LogicalPlanStepType.FramedWindow:
            for col in [*(node.partition_by or []), *(o[0] for o in node.order_by or [])]:
                identities.update(
                    n.schema_column.identity
                    for n in get_all_nodes_of_type(col, ("*",))
                    if n.schema_column
                )
            for _kind, _identity, arg_node, _frame in node.window_functions or []:
                if arg_node is None:
                    continue
                for col in get_all_nodes_of_type(arg_node, (NodeType.IDENTIFIER,)):
                    if col.schema_column:
                        identities.add(col.schema_column.identity)

        return identities
