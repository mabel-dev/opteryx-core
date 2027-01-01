# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Optimization Rule - Predicate Pushdown

Type: Heuristic
Goal: Filter rows as early as possible

Order:
    After:  DecorrelateSubquery, JoinConditionHoist, ConstantFolding,
            BooleanSimplification, RedundantCastElimination,
            DisjunctionSimplification, DisjunctiveDomainPushdown,
            SplitConjunctivePredicates, PredicateRewrite, PredicateCompaction (every
            predicate is a single, final-form conjunct), JoinKeyMaterialization,
            JoinPlanning (the join tree is settled), GroupLimitKeyBound and
            JsonlNestedExtraction (both add predicates for this to push).
    Before: everything that reads a scan's predicates or a Filter's final position —
            CrossJoinFilterPushdown, CorrelatedFilters, SemiJoinPushdown,
            SemiJoinReducer, ManifestPruning,
            AggregateScanPushdown, DistinctScanPushdown, GroupJoin (all declare
            requires predicates-pushed), LimitPushdown, JoinRewrite, JoinAlgorithm,
            PredicateOrdering, TimestampCastSink, ProjectionPushdown.
    Declares: provides predicates-pushed.

Rewrite:
    SELECT * FROM a JOIN b ON a.k = b.k WHERE a.x > 1 AND b.y = 'z' AND a.p < b.q
    ->
    SELECT * FROM (SELECT * FROM a WHERE a.x > 1) a
           JOIN (SELECT * FROM b WHERE b.y = 'z') b ON a.k = b.k AND a.p < b.q
        -- a single-leg predicate lands on its leg's scan (INTO the reader where the
        -- connector accepts it); a two-sided one joins the ON condition.
    ... GROUP BY k HAVING COUNT(*) > 1   ->   folded onto the aggregate as having_condition

Barriers a predicate never crosses: Limit, Union, Window, FramedWindow and the
ungrouped Aggregate.

One main heuristic strategy is to eliminate rows to be processed as early
as possible, to do that we try to push filter conditions to as close to the
read step as much as possible, including pushing to the system actually
performing the read.

This eliminates rows to be processed as early as possible to reduce the
number of steps and processes each row goes through.

We also push filters into JOIN conditions, the more restrictive and fewer
the number of rows returned from a JOIN the better, so rather than filter
after a join, we add conditions to the JOIN.
"""

from draken.draken_native import TimestampUnit

from opteryx import config
from opteryx.compiled.structures.expressions import Expression
from opteryx.exceptions import InvalidInternalStateError
from opteryx.exceptions import UnsupportedSyntaxError
from opteryx.expression import (
    BINARY_NODE_TYPES,
    NodeType,
    binary_operands,
    format_expression,
    get_all_nodes_of_type,
)
from opteryx.expression.formatter import ExpressionColumn
from opteryx.models import is_expression
from opteryx.planner.binder.common import extract_join_fields
from opteryx.planner.logical_planner import LogicalPlan, PlanStep, LogicalPlanStepType
from opteryx.types.logical_type import LogicalCategory, BOOLEAN as _CT_BOOLEAN

from .optimization_strategy import OptimizationStrategy, OptimizerContext
from opteryx.constants.row_identity import ROW_ID
from opteryx.constants.row_identity import ROW_IDENTITY_COLUMNS

_ROW_ADDRESS_COLUMNS = frozenset(ROW_IDENTITY_COLUMNS + (ROW_ID,))
from .predicate_rewriter import rewrite_date_trunc_to_range
from opteryx.compiled.structures.expressions import And
from opteryx.compiled.structures.expressions import Not
from opteryx.compiled.structures.expressions import Comparison
from opteryx.compiled.structures.expressions import Literal
from opteryx.compiled.structures.expressions import expressions_with
from opteryx.compiled.structures.expressions import rewrite_children
from opteryx.compiled.structures.plan_steps import steps_with
from opteryx.compiled.structures.plan_steps import FilterStep

# Comparison ops that rewrite_date_trunc_to_range (predicate_rewriter.py) knows how
# to turn into a raw-column range/literal — the set of ops the TRUNC-alias inline
# below is allowed to attempt.
_TRUNC_REWRITE_OPS: frozenset = frozenset({"Eq", "NotEq", "Lt", "LtEq", "Gt", "GtEq"})


def _emitted_identities(plan, nid, memo):
    """Column identities emitted by the subtree rooted at `nid`.

    A predicate may only be placed (as a Filter) above a node that emits every
    column it references — otherwise it would reference a column not present in
    that node's output. Scans/FunctionDatasets originate their schema columns;
    Project emits exactly its projected (+ order-by) columns; Aggregate emits its
    aggregates + group keys; everything else passes its children's columns through.
    Memoised per call; safe because emitted sets are determined by these
    column-defining nodes, which Filter removal/insertion doesn't change.
    """
    cached = memo.get(nid)
    if cached is not None:
        return cached
    memo[nid] = frozenset()  # cycle guard
    node = plan[nid]
    nt = node.node_type
    if nt in (
        LogicalPlanStepType.Scan,
        LogicalPlanStepType.FunctionDataset,
        # a shared-CTE reference originates its schema columns exactly as a Scan does
        LogicalPlanStepType.MaterializedCteRef,
    ):
        sch = node.schema
        ids = frozenset(c.identity for c in sch.columns) if sch is not None else frozenset()
    elif nt == LogicalPlanStepType.Project:
        cols = list(node.columns or []) + list(node.passthrough_columns or [])
        ids = frozenset(c.schema_column.identity for c in cols if c.schema_column is not None)
    elif nt in (LogicalPlanStepType.Aggregate, LogicalPlanStepType.AggregateAndGroup):
        cols = list(node.aggregates or []) + list(node.groups or [])
        ids = frozenset(c.schema_column.identity for c in cols if c.schema_column is not None)
    else:
        acc = set()
        for child, _, _ in plan.ingoing_edges(nid):
            acc |= _emitted_identities(plan, child, memo)
        ids = frozenset(acc)
    memo[nid] = ids
    return ids


def _bound_to_scan_columns(condition, scan_columns_by_identity):
    """`condition` with every identifier bound to the SCAN's own schema column.

    A predicate written against a rename (`SELECT COUNT(*) FROM (SELECT id AS k
    FROM t) WHERE k = 3`) reaches the scan carrying the alias row: the same
    identity as the scan's `id`, but named `k`. The readers resolve a pushed
    predicate's columns against the file BY NAME, so `k` read as an absent column —
    the all-NULL constant on parquet (`k IS NULL` matched every row, `k = 3`
    none), "requested column 'k' is not in this file" on skene. Once the predicate
    is the scan's, it must speak the scan's names. A copy: nodes other holders
    can see are not rewritten in place.
    """
    if condition.node_type == NodeType.IDENTIFIER:
        own = scan_columns_by_identity.get(condition.schema_column.identity)
        if own is None:
            raise InvalidInternalStateError(
                f"a predicate pushed into a scan reads column `{condition.schema_column.name}`, "
                "which the scanned relation does not have"
            )
        return condition.with_fields(schema_column=own, source_column=own.name)
    return rewrite_children(
        condition,
        lambda child: _bound_to_scan_columns(child, scan_columns_by_identity),
        share=True,
    )


def _predicate_column_ids(predicate):
    """The set of column identities a predicate references.

    An AGGREGATOR counts as the column it produces: a Filter reading `COUNT(*)`
    reads that aggregate's output from the stream. Counting identifiers alone left
    `COUNT(*)` invisible, so `HAVING COUNT(*) > (SELECT MIN(..) ..)` looked like it
    read only the subquery's value - the ungrouped aggregate on the subquery's leg
    emits that, and the HAVING filter was placed there, away from the COUNT.

    A LAMBDA's parameter is one element of an array, which no step emits."""
    cond = (
        predicate.condition
        if predicate.node_type in steps_with("condition") and predicate.condition is not None
        else predicate
    )
    out = set()
    for ident in get_all_nodes_of_type(cond, (NodeType.IDENTIFIER, NodeType.AGGREGATOR)):
        sc = ident.schema_column
        if sc is not None and sc.identity is not None:
            out.add(sc.identity)
    for lambda_node in get_all_nodes_of_type(cond, (NodeType.LAMBDA,)):
        out.discard(lambda_node.parameter_column.identity)
    return out


def _outside_aggregate_column_ids(predicate, emitted=None):
    """
    The column identities a predicate references OUTSIDE any aggregator.

    A HAVING predicate is folded onto an AggregateAndGroup node, so it is
    evaluated against that node's OUTPUT stream — group keys and aggregate
    results. The columns it reads through an aggregator (`SUM(mass) > 1`) are
    not in that stream and must not be: the aggregate computes them from its
    INPUT, and the fold appends the aggregator to `node.aggregates` precisely so
    it exists there. Everything the predicate reads directly, though, has to be
    emitted by this node or the folded condition names a column the stream does
    not carry.

    So this walks the expression exactly as `get_all_nodes_of_type` does but
    PRUNES aggregator subtrees rather than subtracting their identities
    afterwards: a column read both inside and outside one (`SUM(x) > x`) is
    still a direct read, and subtracting would lose it.

    `emitted` — the identities that stream DOES carry — prunes a second kind of
    subtree, for the same reason: a GROUP BY key. `GROUP BY UPPER(name) HAVING
    UPPER(name) > 'B' OR COUNT(*) > 1` reads `UPPER(name)`, and the aggregate emits
    exactly that, under the key's own identity. Descending into it anyway reported the
    LEAF `name` as a direct read — a column the aggregate does not emit — so the fold
    was refused and the predicate, aggregator and all, was left to flow BELOW the
    aggregate, where it referenced the COUNT the aggregate had not computed yet. A
    plain-column key hid this completely: there the key identity and the leaf identity
    are the same thing, so the two answers agreed.

    Omitting `emitted` keeps the old leaf-only behaviour, for callers asking the
    question of no particular stream.
    """
    cond = (
        predicate.condition
        if predicate.node_type in steps_with("condition") and predicate.condition is not None
        else predicate
    )
    out: set = set()
    stack = [cond] if cond is not None else []
    while stack:
        node = stack.pop()
        if node.node_type == NodeType.AGGREGATOR:
            continue
        if emitted:
            sc = node.schema_column
            if sc is not None and sc.identity is not None and sc.identity in emitted:
                out.add(sc.identity)
                continue
        if node.node_type == NodeType.IDENTIFIER:
            sc = node.schema_column
            if sc is not None and sc.identity is not None:
                out.add(sc.identity)
        stack.extend(node.children())
    return out


def _subtree_relation_names(plan, nid, memo):
    """Every relation name visible in the subtree rooted at `nid`.

    A SAFETY input for retaining a predicate past a barrier (see
    `_retainable_past_barrier`), never a routing input. Names are collected from
    every place a relation can be named — a Scan's relation/alias, a join's
    left/right relation names, an UNNEST's source and alias — because the sites
    that match on names read them from all of those. Over-collecting a name only
    ever makes retention MORE conservative, so err that way.
    """
    cached = memo.get(nid)
    if cached is not None:
        return cached
    memo[nid] = frozenset()  # cycle guard
    node = plan[nid]
    names = set()
    if node.node_type in steps_with("relation") and node.relation:
        names.add(node.relation)
    if node.node_type in steps_with("alias") and node.alias:
        names.add(node.alias)
    if node.node_type in steps_with("left_relation_names"):
        for name_list in (node.left_relation_names, node.right_relation_names):
            if name_list:
                names.update(name_list)
    if node.node_type == LogicalPlanStepType.Unnest and node.unnest_alias:
        names.add(node.unnest_alias)
    if (
        node.node_type == LogicalPlanStepType.Unnest
        and node.unnest_column is not None
        and node.unnest_column.node_type == NodeType.IDENTIFIER
        and node.unnest_column.source
    ):
        names.add(node.unnest_column.source)
    for child, _, _ in plan.ingoing_edges(nid):
        names |= _subtree_relation_names(plan, child, memo)
    result = frozenset(names)
    memo[nid] = result
    return result


def _retainable_past_barrier(predicate, emitted, subtree_names) -> bool:
    """True if `predicate` provably belongs to a leg OTHER than this barrier's
    subtree, and nothing inside that subtree can act on it while the traversal is
    in there.

    The optimizer walks children sequentially with ONE shared
    `collected_predicates` list (optimizer/__init__.py::_inner), so a predicate
    destined for one leg of a join rides into the other leg's subtree. Where that
    subtree is headed by a barrier, the arm below used to dispose of EVERY
    collected predicate: the ones the barrier emits are parked above it (correct,
    a filter must not cross a Union), and the rest were plan_path-restored to
    their original position ABOVE THE WHOLE JOIN STACK. That evicted a SIBLING
    leg's predicate before the traversal ever reached its own scan, so it ran as
    a post-join filter instead of at the scan — TPC-DS Q54 joined 22.6M rows and
    then filtered them to 93.

    Retention is only sound if the subtree cannot place, fold or mutate the
    predicate; otherwise it lands in a leg whose stream does not carry its
    columns. Three conditions make that a proof rather than a hope:

      1. the subtree does not emit every identity the predicate reads, so every
         IDENTITY-gated site declines it (_handle_predicates at a Scan,
         _dump_above at a join, the Project passthrough split, the Unnest arm,
         the implied-predicate derivation);
      2. none of the predicate's relation NAMES occur in the subtree, so every
         NAME-gated site declines it too (the cross-join both-sides fold, the
         two-relation Eq fold into a join condition, the Unnest pre-filter).
         Names — unlike identities — are not unique across a plan: the same table
         can be scanned inside and outside the barrier under the same name;
      3. the predicate carries no AGGREGATOR. This one is not about a site being
         unsafe, it is about the EVIDENCE: `COUNT(*) > 1` references no column at
         all, so (1) can say nothing about it, and the AggregateAndGroup arm folds
         an aggregator-bearing predicate into the first such node it meets as a
         HAVING clause without checking ownership. A HAVING predicate is collected
         directly above its own aggregate anyway, so it has nothing to gain here.

    A predicate carrying an inline rewrite is never retained: its condition is
    valid only at a `deep_restore_target` computed elsewhere, and the barrier's
    revert-first handling is what keeps that sound. Status quo for those.

    Declining retention hands the predicate back to the original disposal path,
    so the worst case is exactly the behaviour before this existed.
    """
    if predicate.pre_inline_condition is not None:
        return False
    predicate_ids = _predicate_column_ids(predicate)
    if not predicate_ids or predicate_ids <= emitted:
        return False
    if not predicate.relations or (predicate.relations & subtree_names):
        return False
    if get_all_nodes_of_type(predicate.condition, (NodeType.AGGREGATOR,)):
        return False
    return True


def _restore_at_original_position(plan, predicate, predicate_nid: str, plan_path: list) -> bool:
    """Put an unplaced predicate back where it was collected, via its plan_path.

    `plan_path[i]` is the chain of nodes that sat ABOVE the predicate's Filter;
    the first one still in the plan is the restore point, and the Filter goes back
    on the edge feeding it. For a single-input node that edge is unambiguous and
    `insert_node_before` finds it.

    For a MULTI-input node it is not. `insert_node_before` redirects EVERY edge
    into the node, so restoring above a join swallowed both legs into the Filter
    and left the join with one unlabelled input ("a join without labelled
    left/right legs"). A predicate's original position can be above a join:
    WindowToJoinStrategy rewrites an aggregate window as `input CROSS JOIN
    aggregate(copy of input)` and REUSES the Window's nid for the join, so a
    filter that sat below the window has the join as its restore point:

        SELECT MAX(v) OVER () FROM (SELECT i_null + 1 AS v FROM t) AS sub WHERE v > 3

    The Filter's original edge is the one from the leg that emits the columns it
    reads - identities are unique per relation instance, so exactly one leg can
    - and that edge keeps its leg label. No such single leg means the recorded
    position cannot be reconstructed, which is an optimizer defect, reported
    rather than turned into a malformed plan.

    Returns False when no node on the path survives.

    An EMPTY path means the Filter was the plan's HEAD - nothing sat above it. That is
    a shared CTE body whose Subquery boundary was stripped: a grouped relation keeps its
    HAVING filter inside the boundary, above the Project, so the stripped body is headed
    by that Filter. The predicate goes back on top of whatever heads the plan now. The
    loop below had nothing to iterate, returned False, and the caller dropped the
    predicate: the HAVING silently stopped applying.
    """
    if not plan_path:
        plan.insert_node_after(predicate, plan.exit_point(), nid=predicate_nid)
        return True
    for nid in plan_path:
        if nid not in plan:
            continue
        incoming = plan.ingoing_edges(nid)
        if len(incoming) <= 1:
            plan.insert_node_before(predicate, nid, nid=predicate_nid)
            return True

        needed = _predicate_column_ids(predicate)
        memo = {}
        legs = [
            (source, relationship)
            for source, _, relationship in incoming
            if needed and needed <= _emitted_identities(plan, source, memo)
        ]
        if len(legs) != 1:
            raise InvalidInternalStateError(
                f"a filter could not be restored to its original position above a "
                f"{plan[nid].node_type.name} node: {len(legs)} of its {len(incoming)} "
                f"inputs carry the columns the filter reads, and exactly one must."
            )
        source, relationship = legs[0]
        plan.add_node(predicate, nid=predicate_nid)
        plan.remove_edge(source, nid, relationship)
        plan.add_edge(source, predicate_nid)
        plan.add_edge(predicate_nid, nid, relationship)
        return True
    return False


def _detached(expression, *, plan_context):
    """An inlined copy of `expression`: no alias, no query column, and its OWN
    column, with no aliases.

    The inlined copy must not answer to the alias it was defined under. But
    `Node.copy` does not copy a node's schema_column (SchemaColumn has no `.copy`)
    and `LogicalColumn.copy` hands back the same plain SchemaColumn, so clearing
    `schema_column.aliases` on the copy cleared them on the alias-defining
    Project's own output column - for a plain rename, the base relation's column -
    and did so even when the rewrite was then declined. The copy takes an alias row
    with no aliases - same identity and kind, its own slot - and the original row
    is untouched.
    """
    schema_column = expression.schema_column
    return expression.replace(
        alias=None,
        query_column=None,
        schema_column=(
            None
            if schema_column is None
            else plan_context.columns.alias(
                schema_column, schema_column.name, aliases=[], origin=schema_column.origin
            )
        ),
    )


def _stamp_inlined_predicate(node, condition, identifiers, target) -> None:
    """Rewrite a Filter's condition in terms of an alias's defining expression,
    keeping the original so the rewrite can be UNDONE.

    An inlined condition is only valid at `target` — it reads raw columns the
    alias-defining Project does not emit. `complete()` places it there, but its
    placement is conditional (the target must still exist and still carry every
    column), and its fallback is to restore the predicate to where it came from.
    That position is, by construction, one where the rewritten condition is
    invalid: the plan then fails to compile with "expression references column ...
    which the stream does not carry".

    So the original travels with the node and `_revert_inlined_predicate` puts it
    back. An optimisation that cannot land is reverted rather than left half
    applied — the answer is identical either way, which is the only reason a
    rewrite of a user's predicate is allowed at all.
    """
    node.pre_inline_condition = node.condition
    node.pre_inline_columns = node.columns
    node.pre_inline_relations = node.relations
    node.condition = condition
    node.columns = identifiers
    node.relations = {
        identifier.source
        for identifier in identifiers
        if type(identifier) in expressions_with("source") and identifier.source
    }
    node.deep_restore_target = target


def _revert_inlined_predicate(node) -> bool:
    """Undo `_stamp_inlined_predicate`. True if there was a rewrite to undo."""
    if node.pre_inline_condition is None:
        return False
    node.condition = node.pre_inline_condition
    node.columns = node.pre_inline_columns
    node.relations = node.pre_inline_relations
    node.pre_inline_condition = None
    node.deep_restore_target = None
    return True


def _deep_pushdown_target(plan, start_nid, predicate_ids, group_key_identity, emit_memo):
    """Deepest node at/below `start_nid` whose OWN emitted identities cover
    `predicate_ids`, reachable by descending single-child hops that a filter
    may legally cross. Returns the target nid, or None if nothing reachable
    emits the predicate's columns.

    A filter placed directly above the returned node is valid (that node's
    output stream carries every column the filter references) and is reached
    by crossing only nodes it is sound to push a filter past:

      - Project nodes — row-count-preserving, so filtering above vs. below is
        equivalent.
      - the single Aggregate/AggregateAndGroup whose group keys include
        `group_key_identity`. Crossing an aggregate is sound ONLY because the
        caller guarantees the predicate is group-invariant for it: a
        unit-aligned range on the raw column that this group key is TRUNC()'d
        from is constant within every group (all rows of a group share one
        truncated bucket, and the range is exactly that bucket's boundaries),
        so filtering it pre-aggregation removes exactly the groups it would
        remove post-aggregation. A non-monotonic or non-unit-aligned predicate
        would NOT be group-invariant, which is why `group_key_identity` gates
        this to the one aggregate whose key generated the rewrite.

    The walk STOPS (never guesses) at any branching node (Join/Union — more
    than one child) and any other single-child node type (Limit/Distinct/
    Unnest/...), because pushing a filter past those can change the result.
    """
    current = start_nid
    best = None
    while current is not None:
        node = plan[current]
        if predicate_ids <= _emitted_identities(plan, current, emit_memo):
            best = current
        children = list(plan.ingoing_edges(current))
        if len(children) != 1:
            break
        nt = node.node_type
        if nt == LogicalPlanStepType.Project:
            pass  # row-count-preserving: always crossable by a filter
        elif nt in (LogicalPlanStepType.Aggregate, LogicalPlanStepType.AggregateAndGroup):
            group_ids = {
                g.schema_column.identity
                for g in (node.groups or [])
                if g.schema_column is not None
            }
            if group_key_identity is None or group_key_identity not in group_ids:
                break
        else:
            break
        current = children[0][0]
    return best


# The non-equality comparators. A join ON clause containing one of these has no
# hash key to build from for that conjunct, so JoinAlgorithmStrategy re-types the
# join to "nested loop" and the compiler applies the whole ON as a per-pair
# residual (see compiler.py's `zero_key`/`residual`).
_THETA_COMPARATORS = frozenset({"NotEq", "Gt", "GtEq", "Lt", "LtEq"})

# The expression node types an absorbed theta conjunct may be built from.
#
# This is deliberately an ALLOWLIST, and deliberately narrower than what a
# Filter node admits. A Filter is compiled by _compile_filter, which runs
# `_hoist_array_operands` and `_fuse_json_extractions` over the predicate before
# lowering it; the nested-loop residual path (`_lower_expression(residual, ...)`)
# does neither. A predicate needing either of those rewrites is compilable as a
# Filter and a HARD COMPILE FAILURE as a residual, so absorbing one would turn a
# working query into a broken one. Rather than mirror the compiler's internal
# array/JSON detection here, admit only the shapes that provably need neither:
# columns, literals, arithmetic, casts and nesting. Everything else DECLINES and
# stays a Filter above the join, which is exactly the behaviour before this
# absorption existed.
#
# Widening this set requires checking the candidate node type against those two
# compiler rewrites, not just against `_lower_expression`.
_THETA_ABSORBABLE_NODE_TYPES = frozenset(
    {
        NodeType.COMPARISON_OPERATOR,
        NodeType.IDENTIFIER,
        NodeType.LITERAL,
        NodeType.BINARY_OPERATOR,
        NodeType.CAST,
        NodeType.NESTED,
    }
)


def _is_absorbable_theta(condition) -> bool:
    """Can this cross-relation non-equality be evaluated as an INNER join's
    per-pair residual? See `_THETA_ABSORBABLE_NODE_TYPES` for why the shape test
    is an allowlist rather than the compiler's own admission gate."""
    if condition.node_type != NodeType.COMPARISON_OPERATOR:
        return False
    if condition.value not in _THETA_COMPARATORS:
        return False
    return all(
        n.node_type in _THETA_ABSORBABLE_NODE_TYPES
        for n in get_all_nodes_of_type(condition, ("*",))
    )


def _add_condition(existing_condition, new_condition):
    if not existing_condition:
        return new_condition
    _and = And(arena=new_condition.arena)
    _and.left = new_condition
    _and.right = existing_condition
    return _and


def _unwrap_nested(expression):
    """Peel NESTED wrappers off an alias-expression template.

    ProjectFusionStrategy inlines a bare-passthrough alias (e.g. `billing_date`
    re-exporting a lower Project's `TRUNC(x, 'day') AS billing_date`) by wrapping
    the inlined expression in a NESTED node so the original schema_column/alias/
    query_column survive on the wrapper (see project_fusion.py's
    `_substitute_column`). The TRUNC-alias detection below matches on
    `node_type == FUNCTION and value == "TRUNC"`, which a NESTED wrapper fails
    even though its `.centre` is exactly that FUNCTION node — unwrap first so
    fusion doesn't silently starve this rewrite."""
    while is_expression(expression) and expression.node_type == NodeType.NESTED:
        expression = expression.centre
    return expression


# The expression types with both a `left` and a `right` operand.
def _scan_category(schema_column, path_ids):
    """The category the scan's pushdown gate judges a predicate column by. A `->>` VARIANT path
    the scan itself reads is text the scan produces and compares as text
    (docs/parquet_variant_path_read_design.md §6): VARCHAR, not the NVARCHAR it binds as, so it
    is admitted where text is - and no plain NVARCHAR column's routing changes."""
    if schema_column.identity in path_ids and schema_column.category == LogicalCategory.NVARCHAR:
        return LogicalCategory.VARCHAR
    return schema_column.category


_LEFT_RIGHT_NODE_TYPES = frozenset(
    {
        NodeType.COMPARISON_OPERATOR,
        NodeType.BINARY_OPERATOR,
        NodeType.EXTRACTION_OPERATOR,
        NodeType.AND,
        NodeType.OR,
        NodeType.XOR,
        NodeType.BETWEEN,
    }
)


def scan_path_ids(node):
    """The `->>` VARIANT paths this scan itself reads (ParquetVariantExtractionStrategy)."""
    return (
        set(node.parquet_physical_by_identity or {})
        if node.node_type in steps_with("parquet_physical_by_identity")
        and not config.features.disable_variant_path_pushdown
        else set()
    )


def connector_accepts(node, predicate, path_ids) -> bool:
    """Whether scan `node`'s connector takes Filter step `predicate` into the scan: the
    pushdown gate, also asked by LikeToTyranStrategy of a pushed predicate's compiled form."""
    # A row address ($file, $ordinal, $row_id) is made by the scan, not read from the
    # file: no reader can test it, so the predicate stays a Filter above the scan.
    if any(
        ident.schema_column is not None and ident.schema_column.name in _ROW_ADDRESS_COLUMNS
        for ident in get_all_nodes_of_type(predicate.condition, (NodeType.IDENTIFIER,))
    ):
        return False
    types = set()
    if predicate.condition.node_type == NodeType.UNARY_OPERATOR:
        if predicate.condition.centre and predicate.condition.centre.schema_column:
            types.add(_scan_category(predicate.condition.centre.schema_column, path_ids))
    elif predicate.condition.node_type in _LEFT_RIGHT_NODE_TYPES:
        if predicate.condition.left and predicate.condition.left.schema_column:
            types.add(_scan_category(predicate.condition.left.schema_column, path_ids))
        # For InList/NotInList (and LIKE ANY / NOT LIKE ALL's pattern list) the right
        # side is always an ARRAY literal; its type is an implementation detail of the
        # operator, not a column type the connector needs to handle. Including it causes can_push to spuriously
        # return False (ARRAY not in PUSHABLE_TYPES), leaving the column out of
        # pass-1 and breaking two-pass late-materialization for downstream filters.
        if predicate.condition.right and predicate.condition.right.schema_column:
            if predicate.condition.value not in ("InList", "NotInList", "AnyOpLike", "AllOpNotLike"):
                types.add(_scan_category(predicate.condition.right.schema_column, path_ids))
    # Only a scan reading `->>` paths passes text_paths; no other connector sees it.
    return node.connector.supports_predicate_pushdown and (
        node.connector.can_push(predicate, types, text_paths=path_ids)
        if path_ids
        else node.connector.can_push(predicate, types)
    )


# The expression types with a `centre` operand.
_CENTRE_NODE_TYPES = frozenset(
    {NodeType.UNARY_OPERATOR, NodeType.NOT, NodeType.NESTED, NodeType.BETWEEN}
)

_DAYS_US = 86_400_000_000

# Microseconds per STORED unit of a TIMESTAMP64 carrying this unit tag. A
# TIMESTAMP[s] holds seconds verbatim, a TIMESTAMP[ms] milliseconds, and so on
# (see the retag note in timestamp_cast_sink.py). NANOSECONDS is deliberately
# absent: it is sub-µs, so no integral scale exists and the rewrite declines.
_TIMESTAMP_UNIT_SCALE_US: dict = {
    TimestampUnit.SECONDS:      1_000_000,
    TimestampUnit.MILLISECONDS: 1_000,
    TimestampUnit.MICROSECONDS: 1,
}

# For each CAST target type name (from cast_node.value): the LogicalCategory the
# cast produces, and the microseconds-per-unit of the value an INTEGER source is
# ASSERTED to already hold (see the type-assertion branch in
# _try_normalize_cast_predicate). _TIMESTAMP_NS is excluded for the reason above.
_CAST_TARGET_ASSERTED: dict = {
    "DATE":            (LogicalCategory.DATE,      _DAYS_US),
    "_TIMESTAMP_DAYS": (LogicalCategory.TIMESTAMP, _DAYS_US),
    "_TIMESTAMP_S":    (LogicalCategory.TIMESTAMP, 1_000_000),
    "_TIMESTAMP_MS":   (LogicalCategory.TIMESTAMP, 1_000),
    "_TIMESTAMP_US":   (LogicalCategory.TIMESTAMP, 1),
}


def _temporal_storage_scale_us(column_type):
    """Microseconds per unit ACTUALLY STORED by a value of this type, or None.

    This is the scale of the integer sitting in the buffer, not the scale the
    type's name suggests: a DATE stores days, a TIMESTAMP stores whatever its
    unit tag says. Deriving it from the value's own type — rather than from the
    CAST target's name — is what keeps the literal rescale in
    _try_normalize_cast_predicate honest; assuming a literal is expressed in the
    cast target's units silently multiplied µs literals by 10^6 for a
    ``::TIMESTAMP[s]`` target (a wrong-answer, not a missed optimisation).
    Returns None for anything with no exact integral µs scale, which makes the
    caller decline the rewrite.
    """
    if column_type is None:
        return None
    category = column_type.category
    if category is LogicalCategory.DATE:
        return _DAYS_US
    if category is LogicalCategory.TIMESTAMP:
        logical = column_type.logical
        if logical is None:
            return None
        return _TIMESTAMP_UNIT_SCALE_US.get(logical.unit)
    return None


# When l_scale > c_scale (the CAST truncates via floor division), LtEq and Gt
# need the literal bumped by one column-unit and the operator flipped so that
# the pushed predicate has the same row set as the original CAST predicate.
_FLOOR_CAST_OP_ADJUST: dict = {
    "LtEq": "Lt",
    "Gt":   "GtEq",
}

_INVERT_COMPARISON_OP: dict = {
    "Gt": "Lt", "GtEq": "LtEq", "Lt": "Gt", "LtEq": "GtEq",
    "Eq": "Eq", "NotEq": "NotEq",
}

_SIMPLE_COMPARISON_OPS: frozenset = frozenset({"Eq", "Lt", "LtEq", "Gt", "GtEq", "NotEq"})


def _get_equi_join_pairs(on_node):
    """Extract (left_col, right_col) IDENTIFIER pairs from an equi-join ON condition."""
    if on_node is None:
        return []
    if on_node.node_type == NodeType.AND:
        return _get_equi_join_pairs(on_node.left) + _get_equi_join_pairs(on_node.right)
    if (
        on_node.node_type == NodeType.COMPARISON_OPERATOR
        and on_node.value == "Eq"
        and on_node.left is not None
        and on_node.right is not None
        and on_node.left.node_type == NodeType.IDENTIFIER
        and on_node.right.node_type == NodeType.IDENTIFIER
    ):
        return [(on_node.left, on_node.right)]
    return []


def _is_pushable_condition_shape(condition) -> bool:
    """Can a Filter with this condition be COLLECTED and carried down the plan?

    Collecting a predicate only decides that it may move; where it lands is decided
    per node by column availability (`_predicate_column_ids` against what a node
    emits), and whether a SCAN absorbs it is the connector's `can_push` — which
    refuses anything but its own simple node types and operators, leaving the
    predicate as a Filter directly above the reader. So the shapes admitted here
    need not be reader-pushable; they need to be predicates whose placement the
    column-availability gates can reason about, which is any boolean tree over
    comparisons, unary tests and boolean functions.

    A NOT root and an OR/CNF root were previously refused outright. That left
    `NOT _STARTS_WITH(name, 'E')` (what `name NOT LIKE 'E%'` lowers to),
    `NOT (x IS NULL)` and every single-relation OR — `x IN (..) OR x IN (..)`,
    `x <= 3 OR x >= 7` — stranded above the join instead of on their leg, filtering
    the materialised join product.

    A NOT wrapping something this test rejects (e.g. a CASE) is still refused: the
    node types below it are not ones the gates or the connectors understand.
    """
    while condition is not None and condition.node_type == NodeType.NESTED:
        condition = condition.centre
    if condition is None:
        return False
    node_type = condition.node_type
    if node_type in (NodeType.COMPARISON_OPERATOR, NodeType.BETWEEN, NodeType.UNARY_OPERATOR):
        return True
    if node_type == NodeType.FUNCTION:
        return (
            condition.schema_column is not None
            and condition.schema_column.category == LogicalCategory.BOOLEAN
        )
    if node_type == NodeType.NOT:
        return _is_pushable_condition_shape(condition.centre)
    if node_type == NodeType.OR:
        return _is_pushable_condition_shape(condition.left) and _is_pushable_condition_shape(
            condition.right
        )
    if node_type == NodeType.CNF:
        parameters = condition.parameters or []
        return bool(parameters) and all(_is_pushable_condition_shape(p) for p in parameters)
    return False


def _normalize_col_op_lit(condition):
    """Return (ident, op, literal) for a simple col OP literal predicate, col on left.

    Returns (None, None, None) if the condition is not a plain col-vs-scalar comparison.
    """
    if condition.node_type != NodeType.COMPARISON_OPERATOR:
        return None, None, None
    if condition.value not in _SIMPLE_COMPARISON_OPS:
        return None, None, None
    left = condition.left
    right = condition.right
    if left is None or right is None:
        return None, None, None
    if get_all_nodes_of_type(condition, (NodeType.FUNCTION, NodeType.CAST, NodeType.AGGREGATOR)):
        return None, None, None
    if left.node_type == NodeType.IDENTIFIER and right.node_type == NodeType.LITERAL:
        return left, condition.value, right
    if right.node_type == NodeType.IDENTIFIER and left.node_type == NodeType.LITERAL:
        return right, _INVERT_COMPARISON_OP[condition.value], left
    return None, None, None


def _make_implied_filter(op, target_col, lit_node):
    """Build a Filter PlanStep applying op between target_col and lit_node."""
    new_cond = Comparison(value=op, left=target_col, right=lit_node, arena=target_col.arena)
    return FilterStep(
        condition=new_cond,
        columns=[target_col],
        relations={target_col.source},
        all_relations={target_col.source},
    )



def _try_normalize_cast_predicate(condition: Expression):
    """Strip CAST from CAST(IDENTIFIER) op LITERAL predicates and rescale the literal.

    Converts ``CAST(col, T) op literal`` into the equivalent cast-free
    ``col op' rescaled_literal``, so the comparison runs on the column's raw stored
    integers and needs no per-row CAST pass. Three scales are involved, all held in
    microseconds-per-stored-unit and all derived from the values' own types:

      c_scale  the column's           (or, for an INTEGER column, the unit the cast
                                       asserts it already holds)
      t_scale  the cast target's
      l_scale  the literal's

    Which way the rescale goes depends on whether the cast truncates
    (``t_scale > c_scale``) or is exact. Both directions are handled; anything that
    cannot be expressed EXACTLY as a single comparison returns None rather than an
    approximation — this rewrite must never change which rows match.

    Returns a new condition Node, or None if the predicate cannot be normalised.
    """
    if condition.node_type != NodeType.COMPARISON_OPERATOR:
        return None

    op = condition.value
    left, right = binary_operands(condition)

    if left.node_type == NodeType.CAST and right.node_type == NodeType.LITERAL:
        cast_node, literal_node = left, right
    elif right.node_type == NodeType.CAST and left.node_type == NodeType.LITERAL:
        cast_node, literal_node = right, left
        op = _INVERT_COMPARISON_OP.get(op, op)
    else:
        return None

    identifier = cast_node.left
    if identifier is None or identifier.node_type != NodeType.IDENTIFIER:
        return None

    col_sc = identifier.schema_column
    cast_sc = cast_node.schema_column
    if col_sc is None or cast_sc is None:
        return None

    target = _CAST_TARGET_ASSERTED.get(cast_node.value)
    if target is None:
        return None
    target_category, target_scale = target

    # The literal's scale comes from the LITERAL's own type. The comparison is only
    # modelled here when the literal is the same temporal category the cast produces —
    # a cross-category compare (a TIMESTAMP literal against a ::DATE cast) carries an
    # implicit coercion this rewrite does not reproduce, so it declines.
    literal_type = literal_node.type
    if literal_type is None or literal_type.category is not target_category:
        return None
    l_scale = _temporal_storage_scale_us(literal_type)
    if l_scale is None:
        return None

    c_scale = _temporal_storage_scale_us(col_sc.column_type)
    # An INTEGER column being cast to a temporal type is a type assertion — the integer
    # stores values in the cast target's units already (e.g. EventDate::DATE stores days).
    if c_scale is None and col_sc.category == LogicalCategory.INTEGER:
        c_scale = target_scale
    if c_scale is None:
        return None  # unknown column type

    literal_value = literal_node.value
    if not isinstance(literal_value, int):
        return None

    # Everything below reasons in canonical microseconds, where the three scales are
    # directly comparable: a stored value v of scale s is v*s µs. The literal is
    # `literal_us`; the CAST maps the column into the target's domain, which either
    # TRUNCATES (target coarser than the column) or is exact (a retag, or a widening
    # to a finer unit).
    literal_us = literal_value * l_scale

    if target_scale > c_scale:
        # Truncating cast: CAST(col) = floor(col*c_scale / target_scale), compared in
        # TARGET units. Only modelled when the literal is already expressed in those
        # units (a DATE literal against a ::DATE cast) — a finer-grained literal would
        # need a bucket index that is not the literal itself. target_scale must also be
        # a whole number of column units, or the rescale below is not exact.
        if l_scale != target_scale or target_scale % c_scale != 0:
            return None
        # Eq/NotEq against a truncating cast select a RANGE of column values, which is
        # not a single comparison.
        if op in ("Eq", "NotEq"):
            return None
        # LtEq / Gt need +1 on the literal and a flipped op:
        #   floor(col*c/t) <= lit  <=>  col*c < (lit+1)*t  <=>  col < (lit+1)*t/c
        #   floor(col*c/t) >  lit  <=>  col*c >= (lit+1)*t <=>  col >= (lit+1)*t/c
        adjusted_op = _FLOOR_CAST_OP_ADJUST.get(op, op)
        literal_adjust = 1 if op in _FLOOR_CAST_OP_ADJUST else 0
        rescaled = (literal_value + literal_adjust) * target_scale // c_scale
    else:
        # Exact cast — no information is lost, so the comparison is simply
        # `col * c_scale OP literal_us`, and dividing through by c_scale gives the
        # equivalent predicate on the raw column. The division is rounded per operator
        # so a literal that does not land exactly on a column unit still selects the
        # identical row set (floor division here, and Python's floor-toward-negative
        # divmod, are what make this correct for pre-epoch values too).
        #
        # This is the direction that used to decline outright. It is how
        # `int_seconds_col::TIMESTAMP[s] >= <µs literal>` becomes a plain integer
        # comparison instead of a full CAST pass over the column.
        quotient, remainder = divmod(literal_us, c_scale)
        if op in ("Eq", "NotEq"):
            # A literal between two column units matches no row (Eq) or every row
            # (NotEq). Neither is a comparison against a column value, so decline
            # rather than fabricate a constant predicate.
            if remainder != 0:
                return None
            adjusted_op, rescaled = op, quotient
        elif op == "GtEq":      # col*c >= L  <=>  col >= ceil(L/c)
            adjusted_op, rescaled = "GtEq", quotient + (1 if remainder else 0)
        elif op == "Gt":        # col*c >  L  <=>  col >= floor(L/c) + 1
            adjusted_op, rescaled = "GtEq", quotient + 1
        elif op == "LtEq":      # col*c <= L  <=>  col <= floor(L/c)
            adjusted_op, rescaled = "LtEq", quotient
        elif op == "Lt":        # col*c <  L  <=>  col <= ceil(L/c) - 1
            adjusted_op, rescaled = "LtEq", quotient + (1 if remainder else 0) - 1
        else:
            return None

    new_literal = Literal(arena=condition.arena)
    new_literal.value = rescaled
    new_literal.schema_column = col_sc
    # The rescaled value is expressed in the COLUMN's own units, so the column's
    # ColumnType is exactly its type — unit tag included. This must be stamped:
    # the expression compiler reads `literal.type.physical` to materialise the
    # native constant, and an untyped literal materialises as a bare INT64. That
    # was invisible while this rewrite only ever fed the connector's can_push (a
    # pushed predicate is consumed by the reader, never by the executor), but a
    # normalised predicate that STAYS in the Filter is compiled and run — and an
    # INT64 constant against a TIMESTAMP64 column is not a comparison the kernels
    # accept (err_op=11), it is a dead query.
    new_literal.type = col_sc.column_type

    new_condition = Comparison(arena=condition.arena)
    new_condition.value = adjusted_op
    new_condition.left = identifier
    new_condition.right = new_literal
    new_condition.schema_column = condition.schema_column
    return new_condition


class PredicatePushdownStrategy(OptimizationStrategy):
    provides = ("predicates-pushed",)

    def should_i_run(self, plan):
        return not config.features.disable_predicate_pushdown

    def visit(self, node: PlanStep, context: OptimizerContext) -> OptimizerContext:
        if node.node_type in (
            LogicalPlanStepType.Scan,
            LogicalPlanStepType.FunctionDataset,
            # A shared-CTE reference is a leaf like a Scan. It has no connector,
            # so _handle_predicates lands every predicate it can answer directly
            # ABOVE the reference — without this arm they fell through to
            # complete()'s plan_path restore, which put each reference's own
            # selective filter back at the TOP of the plan, above the reference
            # self-joins it should have pruned (TPC-DS Q31 went from 0.3s to
            # >180s on exactly that shape).
            LogicalPlanStepType.MaterializedCteRef,
        ):
            # Handle predicates specific to node types
            context = self._handle_predicates(node, context)
            context.optimized_plan[context.node_id] = node.shallow_copy()
            if context.last_nid:
                context.optimized_plan.add_edge(context.node_id, context.last_nid)

        elif node.node_type in (
            LogicalPlanStepType.Limit,
            LogicalPlanStepType.Union,
            LogicalPlanStepType.Window,
            LogicalPlanStepType.FramedWindow,
            LogicalPlanStepType.Aggregate,
        ):
            # A barrier: filters never cross a Limit (row-count semantics), a
            # Union (a filter placed inside one leg would not apply to the
            # others), or a ranking Window — removing rows below the window
            # changes which row ranks first in each partition, so a filter
            # pushed through it answers a different question. (A filter on the
            # partition keys alone would be safe, but no current producer needs
            # that distinction — barrier conservatively.)
            #
            # Aggregate is the UNGROUPED aggregate (`SELECT MAX(mass) FROM t`);
            # the grouped one is AggregateAndGroup and has its own arm below.
            # It collapses every input row into one output row and emits ONLY
            # its aggregate results, so nothing arriving from above can be
            # pushed below it: a HAVING predicate reads a value that does not
            # exist until the aggregate has run. Without this arm the node had
            # no arm at all, so `HAVING MAX(mass) > 1` kept flowing down and
            # landed above the Scan — where the condition's only resolvable
            # identity is the aggregate's OPERAND (`mass`), which is how the
            # predicate got there and why the compile then died on the
            # aggregate's own output identity ("stream does not carry").
            # `HAVING COUNT(*) > 1` escaped only because COUNT(*) references
            # no column at all, so there was nothing for the Scan to match.
            #
            # Unlike AggregateAndGroup, the condition is NOT folded onto the
            # node as `having_condition` — a Filter above an aggregate that
            # emits exactly one row costs nothing, and the ungrouped aggregate
            # operator has no HAVING support to fold onto.
            # Placement directly above the barrier is only valid for a
            # predicate whose every referenced column is carried by the
            # barrier's output stream. A predicate referencing a column defined
            # by a Project ABOVE this barrier (a computed alias the Project
            # handler let flow, expecting complete() to restore it) must NOT be
            # dumped here — that strands it below its defining projection and
            # the physical compile dies with "column not carried by stream".
            # Such predicates are restored to their recorded original position
            # now (same plan_path walk complete() uses).
            #
            # A predicate that belongs to a SIBLING leg is neither of those: it is
            # only here because the traversal shares one predicate list across all
            # of a join's children. Disposing of it strands it above the join stack
            # (see _retainable_past_barrier), so where it can be PROVED inert
            # inside this subtree it is retained and delivered when the traversal
            # reaches its own leg.
            _emit_memo = {}
            emitted = _emitted_identities(context.optimized_plan, context.node_id, _emit_memo)
            _guard_memo = {}
            subtree_names = _subtree_relation_names(
                context.optimized_plan, context.node_id, _guard_memo
            )
            retained_predicates = []
            for predicate in context.collected_predicates:
                if _retainable_past_barrier(predicate, emitted, subtree_names):
                    # Belongs to another leg and provably inert here — keep it
                    # collected. If the traversal never reaches its leg (it was
                    # visited BEFORE this barrier), complete() restores it via
                    # plan_path to exactly where the branch below would have put
                    # it, under the same _unplaced counter.
                    self.telemetry.optimization_predicate_pushdown_barrier_retained += 1
                    retained_predicates.append(predicate)
                    continue
                # A deep-restore target is always BELOW the point the predicate was
                # collected, and this node is a barrier a filter must not cross, so
                # the target is now unreachable — the inlined condition cannot be
                # honoured and has to come off. Reverting first also makes the
                # predicate placeable again: the alias it was written in terms of IS
                # carried by the barrier's output stream, whereas the raw columns the
                # rewrite reached for are not, so the same predicate goes from
                # "unplaced, strand it above its defining Project" to "declined, park
                # it here" — which is what it would have been without the rewrite.
                if _revert_inlined_predicate(predicate):
                    self.telemetry.optimization_predicate_pushdown_inline_reverted += 1
                if _predicate_column_ids(predicate) <= emitted:
                    # DECLINED: a filter must not cross a Limit/Union, so the
                    # predicate is put back above this node rather than pushed.
                    self.telemetry.optimization_predicate_pushdown_declined += 1
                    context.optimized_plan.insert_node_after(
                        predicate, context.node_id
                    )
                else:
                    self.telemetry.optimization_predicate_pushdown_unplaced += 1
                    if not _restore_at_original_position(
                        context.optimized_plan,
                        predicate,
                        context.collected_nids[id(predicate)],
                        context.predicate_paths[id(predicate)],
                    ):
                        raise InvalidInternalStateError(
                            "a collected predicate could not be placed or restored to its "
                            "original position: none of the nodes it sat below are still in the plan."
                        )
            context.collected_predicates = retained_predicates

        elif node.node_type == LogicalPlanStepType.Filter:
            self._inline_project_alias_predicates(node, context)
            # collect predicates we can probably push
            # A predicate is pushable if:
            # - It's a HAVING predicate (has aggregators), OR
            # - It references at least one relation, has no aggregations, and is a simple comparison
            has_agg = get_all_nodes_of_type(node.condition, (NodeType.AGGREGATOR,))
            identifiers = get_all_nodes_of_type(node.condition, (NodeType.IDENTIFIER,))

            # Allow pushdown if:
            # 1. Has aggregators (HAVING clause) - will be pushed into aggregate
            # 2. OR: references relations AND no aggregators AND a pushable shape
            #    (regular predicate) — see _is_pushable_condition_shape
            is_simple_comparison = len(identifiers) >= 1 and _is_pushable_condition_shape(
                node.condition
            )

            is_having_predicate = bool(has_agg)
            # A TRUNC-alias rewrite (_inline_project_alias_predicates) may have
            # produced an AND/OR/BETWEEN condition that isn't a "simple
            # comparison", but stamped an explicit, validated deep_restore_target
            # on the node. Such a predicate MUST be collected so complete() can
            # place it at that target -- leaving it in place (the `else` branch)
            # would strand it above the alias's Project, where the raw column it
            # now references isn't in the stream (a physical-plan compile crash).
            has_deep_target = node.deep_restore_target is not None
            is_regular_pushable = (
                len(node.relations) > 0
                and not has_agg
                and (is_simple_comparison or has_deep_target)
            )

            if is_having_predicate or is_regular_pushable:
                # record where the node was, so we can put it back
                context.collected_nids[id(node)] = context.node_id
                context.predicate_paths[id(node)] = context.optimized_plan.trace_to_root(
                    context.node_id
                )

                context.collected_predicates.append(node)
                context.optimized_plan.remove_node(context.node_id, heal=True)
            else:
                # Staying put. An inlined condition is only valid at its deep
                # target, so a predicate that is not going anywhere must not keep
                # one — leaving it here is how the rewrite ended up above the
                # Project that defines the alias, reading raw columns projection
                # pushdown had already pruned. `_inline_project_alias_predicates`
                # rewrites before pushability is decided, and this is the branch
                # where that decision comes back "no".
                if _revert_inlined_predicate(node):
                    self.telemetry.optimization_predicate_pushdown_inline_reverted += 1
                context.optimized_plan[context.node_id] = node

        elif node.node_type == LogicalPlanStepType.Project:
            # A predicate collected above this Project is expressed in terms of its
            # OUTPUT schema. Passthrough/renamed columns preserve their source
            # SchemaColumn's identity end-to-end (binder.locate_identifier reuses
            # the same object rather than minting a new one), so a predicate
            # referencing only such columns can safely keep flowing down through
            # collected_predicates unchanged -- it will still correctly match
            # further down (by identity) at a Scan, Join, or Aggregate boundary.
            #
            # A predicate that also needs an identity only this Project's OWN
            # output defines (a computed expression -- FUNCTION/CAST/etc mint a
            # fresh identity, see SchemaColumn.__post_init__) cannot be relocated
            # below this Project. It is deliberately left untouched rather than
            # eagerly materialised here with insert_node_after: doing so mutates
            # this node's CURRENT outgoing edge mid-traversal, which is unsafe
            # when that edge is shared/aliased with a not-yet-visited ancestor
            # (e.g. an outer GROUP BY ALL reusing the SELECT list's expression
            # node -- see `_copy_field` in
            # opteryx/compiled/structures/plan_steps.pyx) -- confirmed by a real
            # crash repro (a TRUNC() re-application above an aggregate lost its
            # function_ref) that reproduced ONLY with the eager insert_node_after,
            # not with the passive fallback below. complete() already restores
            # an unplaced predicate to its recorded original position via
            # plan_path, safely, at the end of the whole traversal instead.
            #
            # Expression substitution (rewriting a predicate on a computed alias
            # in terms of the underlying expression -- e.g. exploiting TRUNC's
            # monotonicity) is explicitly OUT OF SCOPE here; see
            # _inline_project_alias_predicates for the one existing special case
            # (boolean alias compared to a literal) and the TRUNC-alias case.
            _emit_memo = {}
            child_ids = frozenset()
            for child, _, _ in context.optimized_plan.ingoing_edges(context.node_id):
                child_ids |= _emitted_identities(context.optimized_plan, child, _emit_memo)

            passthrough_predicates = []
            remaining_predicates = []
            for predicate in context.collected_predicates:
                predicate_ids = _predicate_column_ids(predicate)
                if predicate_ids and predicate_ids <= child_ids:
                    passthrough_predicates.append(predicate)
                else:
                    remaining_predicates.append(predicate)

            context.collected_predicates = passthrough_predicates + remaining_predicates

        elif node.node_type == LogicalPlanStepType.Unnest:
            # if we're a CROSS JOIN UNNEST, we can push some filters into the UNNEST
            remaining_predicates = []
            # Every clause below MOVES the predicate — below the unnest, into it, or
            # above it — and each is only valid for a predicate this node can
            # actually answer. The traversal shares one predicate list across all of
            # a join's children, so predicates belonging to a SIBLING leg arrive here
            # too, and the column-vs-column clause (`query_columns == known_columns`)
            # is trivially true for ANY `a.x = b.y` predicate: it was placing a
            # sibling leg's predicate above this unnest, where the stream does not
            # carry its columns, and the physical compile died with "expression
            # references column ... which the stream does not carry" (repro: a
            # CROSS JOIN UNNEST leg joined to a relation carrying a column-vs-column
            # filter — it survived only when the DFS happened to reach the filter's
            # own leg first). Availability is the ground truth, as everywhere else in
            # this strategy: the unnest TARGET is minted by this node so it is not in
            # the subtree's emitted set, and is added explicitly.
            _emit_memo = {}
            available_identities = _emitted_identities(
                context.optimized_plan, context.node_id, _emit_memo
            ) | {node.unnest_target.schema_column.identity}
            for predicate in context.collected_predicates:
                # NOT conditions don't have a left/right so need special handling
                if (
                    predicate.condition.node_type in _CENTRE_NODE_TYPES
                    and predicate.condition.centre is not None
                ):
                    remaining_predicates.append(predicate)
                    continue
                known_columns = set(col.schema_column.identity for col in predicate.columns)
                if known_columns and not known_columns <= available_identities:
                    # Belongs to another leg — this node cannot place it. Keep it
                    # flowing so it reaches its own leg, or is restored by complete().
                    remaining_predicates.append(predicate)
                    continue
                # `query_columns` is the pair of DIRECT operands, used for exactly one
                # test below: `query_columns == known_columns` identifies a
                # column-vs-column predicate. A condition that is not a binary
                # comparator has no such pair. That is not hypothetical:
                # PredicateRewriteStrategy runs BEFORE this strategy and rewrites an
                # ANCHORED LIKE/ILIKE ("x LIKE '%foo'") into a bare FUNCTION node
                # (`_STARTS_WITH`/`_ENDS_WITH`/`_CI_*`), which carries `parameters` and
                # leaves left/right/centre all None -- reading `.left.schema_column`
                # raised AttributeError on every `UNNEST(...) ... WHERE col LIKE '%x'`.
                # None (not an empty set) so the equality test simply cannot fire: an
                # empty `known_columns` would otherwise compare equal and place a
                # column-less predicate above the unnest for the wrong reason.
                # Placement still works for these: `known_columns` is derived
                # generically from `predicate.columns`, so a FUNCTION predicate on the
                # unnest target is caught by the first disjunct below, and one on the
                # feeding relation is pushed below the unnest by the clause above it.
                if predicate.condition.node_type in BINARY_NODE_TYPES:
                    left, right = binary_operands(predicate.condition)
                    query_columns = {left.schema_column.identity, right.schema_column.identity}
                else:
                    query_columns = None

                # If the predicate only references columns the stream FEEDING the UNNEST
                # carries (and not the target this node mints), move the filter before
                # the UNNEST so we reduce the number of rows expanded.
                #
                # This is decided on column IDENTITY, not on the unnested column's
                # `.source`: `unnest_column` is whatever expression is being unnested,
                # and only an IDENTIFIER has a source. `UNNEST(SPLIT(e.cve_ids, ','))`
                # is a Function with none, so the relation test raised AttributeError
                # on every `CROSS JOIN UNNEST(<function>) ... WHERE <input column>`.
                # The identity test is also the actual safety condition — the columns
                # exist below the unnest — where the relation name was a proxy for it.
                # The guard above has already established `known_columns` is a subset
                # of the subtree's emitted set plus the target (the empty case passes
                # it, so non-emptiness is tested explicitly); excluding the target
                # leaves exactly "input columns only".
                if (
                    known_columns
                    and node.unnest_target.schema_column.identity not in known_columns
                ):
                    self.telemetry.optimization_predicate_pushdown += 1
                    context.optimized_plan.insert_node_before(
                        predicate, context.node_id,
                        nid=context.collected_nids[id(predicate)],
                    )
                    continue

                # Fold a predicate that references ONLY the unnest target INTO the
                # unnest, so the elements it rejects are never expanded. The native
                # UnnestOperator evaluates it over the array's CHILD vector before
                # the fan-out (src/cpp/engine/native_unnest.hpp::build_child_mask),
                # running the SAME compiled bytecode this predicate would have
                # compiled to as a standalone FilterNode — so the fold cannot change
                # an answer, only when the work happens.
                #
                # The restriction to target-ONLY predicates is not conservatism, it
                # is the boundary of what is answerable: a predicate touching a
                # parent column cannot be evaluated before the parent rows are
                # replicated, so it stays above the unnest. `known_columns` is the
                # full set of columns the predicate reads, which is exactly the test.
                #
                # The compiler refuses a folded predicate it cannot lower to a
                # c-native bool-final program, so an exotic predicate degrades to the
                # standalone filter rather than failing the query — but it degrades
                # LOUDLY at plan time, never silently at runtime.
                # CIDR_UNNEST is excluded on purpose: it is a different operator with
                # a different shape (RESUMABLE — one input row can expand to billions
                # of addresses, so it emits bounded batches and is re-driven). A
                # child-vector mask is meaningless there because there is no stored
                # child vector to mask; its elements are generated. Folding is an
                # UNNEST-over-ARRAY optimization and says so. A VARIANT source is excluded
                # for the same reason: its items are parsed out of text, not stored.
                if (
                    node.unnest_function == "UNNEST"
                    and node.unnest_column.schema_column.category != LogicalCategory.VARIANT
                    and node.unnest_target.schema_column.identity in known_columns
                    and known_columns == {node.unnest_target.schema_column.identity}
                    and predicate.condition is not None
                ):
                    folded = list(node.filter_conditions or [])
                    folded.append(predicate.condition)
                    node.filter_conditions = folded
                    context.optimized_plan[context.node_id] = node
                    self.telemetry.optimization_predicate_pushdown += 1
                    continue

                # A predicate that references the UNNEST TARGET must be placed directly
                # ABOVE the unnest: the target column does not exist below it, so
                # letting it stay in `remaining_predicates` pushes it past the unnest
                # (and any join) down onto the scan, where resolving the target's
                # identity dies with a KeyError. `unnest_target` is a LogicalColumn and
                # has NO `.identity` — the old `node.unnest_target.identity` was always
                # None, so this clause never fired and only column-vs-column predicates
                # (query_columns == known_columns) were correctly placed here.
                if (
                    node.unnest_target.schema_column.identity in known_columns
                    or query_columns == known_columns
                ):
                    self.telemetry.optimization_predicate_pushdown += 1
                    context.optimized_plan.insert_node_after(
                        predicate, context.node_id,
                        nid=context.collected_nids[id(predicate)],
                    )
                else:
                    remaining_predicates.append(predicate)
            context.collected_predicates = remaining_predicates

        elif node.node_type == LogicalPlanStepType.AggregateAndGroup:
            # Handle HAVING predicates (filters with aggregators) by attaching to the aggregate node
            remaining_predicates = []
            having_predicates = []
            # Folding puts the condition ON this node, so it is evaluated against
            # this node's OUTPUT stream. Carrying an aggregator is necessary but
            # NOT sufficient: everything the predicate reads directly (i.e. not
            # through an aggregator this fold will compute) must be emitted here
            # too. `HAVING COUNT(*) > (SELECT ...)` is the shape that proves it —
            # decorrelation turns the subquery into a value produced by a join
            # ABOVE this aggregate, so folding named a column the stream cannot
            # carry and the physical compile died on it. Every other arm in this
            # file already gates on `_emitted_identities`; this one did not.
            #
            # And the aggregators must be THIS node's. The binder attaches a HAVING's
            # aggregates to the Aggregate of its own query block, so ownership is
            # identity membership in `node.aggregates`. Without it the predicate
            # folded onto the first AggregateAndGroup whose OUTPUT covered its
            # direct reads - for `HAVING COUNT(*) >= (SELECT MAX(..) .. WHERE
            # p.id = s.planetId)` that was the decorrelated subquery's own aggregate,
            # which then counted PLANET rows as the outer COUNT(*): [3] where
            # [3, 4, 7, 8, 9] was right. A predicate not folded here stays
            # collected, and is restored above its own aggregate.
            _emit_memo: dict = {}
            emitted = _emitted_identities(context.optimized_plan, context.node_id, _emit_memo)
            owned = {
                aggregate.schema_column.identity
                for aggregate in (node.aggregates or [])
                if aggregate.schema_column is not None
            }
            for predicate in context.collected_predicates:
                has_agg = get_all_nodes_of_type(predicate.condition, (NodeType.AGGREGATOR,))
                if (
                    has_agg
                    and all(
                        aggregator.schema_column is not None
                        and aggregator.schema_column.identity in owned
                        for aggregator in has_agg
                    )
                    and _outside_aggregate_column_ids(predicate, emitted) <= emitted
                ):
                    # This is a HAVING predicate — push into the aggregate
                    having_predicates.append(predicate)
                else:
                    remaining_predicates.append(predicate)

            # Attach HAVING predicates to the aggregate node
            if having_predicates:
                conditions = [p.condition for p in having_predicates]

                # Combine multiple HAVING conditions with AND
                combined = conditions[0]
                for cond in conditions[1:]:

                    and_node = And(arena=context.plan_context.expressions)
                    and_node.left = combined
                    and_node.right = cond
                    combined = and_node

                # Every aggregator the condition reads is already one of this node's
                # (the ownership gate above), so there is nothing to add.
                with_having = node.shallow_copy()
                with_having.having_condition = combined

                context.optimized_plan[context.node_id] = with_having

                # Remove the Filter nodes from the plan. A predicate synthesized by
                # this pass (a join's ON filter, an implied filter) was never given a
                # Filter node — its id is pre-minted, not in the plan — so there is
                # nothing to remove for it.
                for predicate in having_predicates:
                    predicate_nid = context.collected_nids[id(predicate)]
                    if predicate_nid in context.optimized_plan:
                        context.optimized_plan.remove_node(predicate_nid, heal=True)
                    self.telemetry.optimization_predicate_pushdown += 1
            else:
                context.optimized_plan[context.node_id] = node.shallow_copy()

            # Non-HAVING predicates left in remaining_predicates are simply left
            # to keep flowing in collected_predicates, exactly as before this
            # optimizer touched this node type. A predicate on a GROUP BY key
            # (or anything else this aggregate's child emits) will keep being
            # validated by identity further down (Project boundaries, Scan) and
            # gets pushed as far as that allows.
            #
            # A predicate that instead needs an identity that only exists at
            # THIS aggregate's own output (e.g. a reference to an aggregate's
            # alias, bound by identity without literally embedding an
            # AGGREGATOR node in the condition -- so `has_agg` above missed it)
            # cannot be pushed below. It is deliberately NOT eagerly relocated
            # with insert_node_after here: that call mutates this node's CURRENT
            # outgoing edge mid-traversal, which is unsafe when the edge (or the
            # predicate's own expression tree) is shared/aliased with a
            # not-yet-visited ancestor (e.g. an outer GROUP BY ALL reusing the
            # SELECT list's expression node -- see `_copy_field` in
            # opteryx/compiled/structures/plan_steps.pyx). Confirmed by a real crash
            # repro (a TRUNC() re-applied above this aggregate lost its
            # function_ref) that reproduced ONLY with the eager
            # insert_node_after and disappeared entirely once removed --
            # complete()'s plan_path-based restoration produces the identical
            # final plan shape, safely, at the end of the whole traversal.
            context.collected_predicates = remaining_predicates
            if context.last_nid:
                context.optimized_plan.add_edge(context.node_id, context.last_nid)

        elif node.node_type == LogicalPlanStepType.Join:
            join_left_rels = set(node.left_relation_names or [])
            join_right_rels = set(node.right_relation_names or [])

            def _predicate_sides(predicate):
                """(touches_left, touches_right) for a predicate's identifiers."""
                touches_left = False
                touches_right = False
                for ident in get_all_nodes_of_type(predicate, (NodeType.IDENTIFIER,)):
                    src = ident.source
                    if src in join_left_rels:
                        touches_left = True
                    if src in join_right_rels:
                        touches_right = True
                return touches_left, touches_right

            def _flatten_and(node):
                """Flatten an AND tree into a list of leaf predicates."""
                if node is None:
                    return []
                # Parentheses are not semantic: `(a > b)` must split like `a > b`.
                while node.node_type == NodeType.NESTED:
                    node = node.centre
                if node.node_type == NodeType.AND:
                    return _flatten_and(node.left) + _flatten_and(node.right)
                return [node]

            def _and_chain(leaves):
                """Rebuild a left-leaning AND tree from leaves; None if empty."""
                if not leaves:
                    return None
                result = leaves[0]
                for leaf in leaves[1:]:
                    result = And(left=result, right=leaf, arena=context.plan_context.expressions)
                return result

            def _is_collectable(predicate):
                """True if this predicate should be pulled out of the ON clause."""
                # Literal-on-one-side predicates: collectable as filters. Leaves
                # with no left/right (NOT, IS NULL, Nested, CASE, functions) are
                # collectable too.
                predicate_type = type(predicate)
                left = predicate.left if predicate_type in expressions_with("left") else None
                right = predicate.right if predicate_type in expressions_with("right") else None
                if len(get_all_nodes_of_type(left, (NodeType.IDENTIFIER,))) == 0:
                    return True
                if len(get_all_nodes_of_type(right, (NodeType.IDENTIFIER,))) == 0:
                    return True
                # Single-side predicates in the ON clause (e.g.
                # `JOIN ... ON a.x = b.x AND a.y > a.z`) belong to that side
                # and are filters, not join keys. Pull them out so the join
                # stays a pure equi-join — DrakenInnerJoinNode only supports
                # Eq, and even when other comparators are supported the input
                # filter is cheaper.
                if join_left_rels or join_right_rels:
                    touches_left, touches_right = _predicate_sides(predicate)
                    if touches_left ^ touches_right:
                        return True
                return False

            def _inner(on_node):
                """Split the ON clause into (extracted_predicates, remaining_on)."""
                leaves = _flatten_and(on_node)
                extracted = []
                kept = []
                for leaf in leaves:
                    if leaf.node_type == NodeType.AND:
                        # nested AND that survived flattening — keep as-is
                        kept.append(leaf)
                        continue
                    if _is_collectable(leaf):
                        extracted.append(leaf)
                    else:
                        kept.append(leaf)
                return extracted, _and_chain(kept)

            if node.on:
                new_predicates, node.on = _inner(node.on)
                self.telemetry.optimization_predicate_pushdown_into_join += 1
                on_filters = [
                    FilterStep(
                        condition=node,
                        relations={
                            n.source for n in get_all_nodes_of_type(node, (NodeType.IDENTIFIER,))
                        },
                        # Marks this Filter as carved out of THIS join's own ON
                        # clause (as opposed to a genuine WHERE-clause predicate
                        # collected from above). OUTER-join handling below must
                        # tell the two apart: a WHERE predicate on the build side
                        # correctly applies post-join (SQL WHERE semantics — see
                        # the `problematic`/`_dump_above` handling), but an ON
                        # conjunct on the build side is a match-candidate filter
                        # and must apply BEFORE the join, or it wrongly collapses
                        # LEFT OUTER to INNER (NULL build columns on unmatched
                        # preserved rows fail the literal comparison).
                        from_join_on=True,
                    )
                    for node in new_predicates
                ]
                for on_filter in on_filters:
                    # Pre-minted: this predicate has no Filter node yet; the id is
                    # the one it gets if it is inserted.
                    context.collected_nids[id(on_filter)] = context.plan_context.node_ids.mint()
                    # Restore point if the leg cannot place it (a computed column, a
                    # Window barrier): this join, on the leg carrying its columns. With
                    # no path it was silently dropped (`ON k = k AND rn = 1` ignored).
                    # The join only: above it, a LEFT join's ON filter becomes a WHERE.
                    context.predicate_paths[id(on_filter)] = [context.node_id]
                context.collected_predicates.extend(on_filters)

            if context.collected_predicates:
                # push predicates which reference multiple relations here
                _emit_memo = {}

                def _dump_above(predicate):
                    """Materialise a predicate above this join — but only if the join
                    emits every column it references. Availability is ground truth: the
                    alias soup makes a leg-internal predicate (e.g. one consumed inside
                    an aggregate) look like it belongs here. Returns True if placed;
                    False means keep it collected so complete() restores it validly."""
                    if _predicate_column_ids(predicate) <= _emitted_identities(
                        context.optimized_plan, context.node_id, _emit_memo
                    ):
                        self.telemetry.optimization_predicate_pushdown += 1
                        context.optimized_plan.insert_node_after(
                            predicate, context.node_id,
                            nid=context.collected_nids[id(predicate)],
                        )
                        return True
                    return False

                if node.type.startswith("left"):
                    # An ON-clause conjunct that references only the build
                    # (right) side is a match-candidate filter, not a WHERE
                    # predicate — it must apply BEFORE the join (a pre-filter
                    # on the right leg), never via _dump_above (post-join),
                    # which would apply `NULL op literal` to every unmatched
                    # preserved row and silently turn LEFT OUTER into INNER.
                    # Leave it uncollected here so it keeps flowing down the
                    # traversal like any ordinary single-relation predicate,
                    # landing at the right relation's scan.
                    on_clause_build_filters = [
                        p
                        for p in context.collected_predicates
                        if p.from_join_on
                        and all(
                            i.source in node.right_relation_names
                            for i in get_all_nodes_of_type(p.condition, (NodeType.IDENTIFIER,))
                        )
                    ]
                    other_predicates = [
                        p
                        for p in context.collected_predicates
                        if p not in on_clause_build_filters
                    ]

                    def _needs_to_stay_above(predicate):
                        """A WHERE predicate that names the null-supplying side, or
                        anything outside this join, cannot move below it.

                        A column is placed by its source AND its schema column's
                        origin: a CTE/view column (`d_year AS yr`, read as `x.yr`) has
                        the CTE name as its source and the relation it really comes
                        from only in its origin. Source alone pinned `yr = 2000` above
                        every LEFT OUTER/SEMI/ANTI join, off its leg (TPC-DS Q78)."""
                        right = set(node.right_relation_names)
                        for i in get_all_nodes_of_type(predicate.condition, (NodeType.IDENTIFIER,)):
                            names = {i.source}
                            if i.schema_column is not None:
                                names.update(i.schema_column.origin or ())
                            if names & right or not names & node.all_relations:
                                return True
                        return False

                    # 1887 - a predicate that can't be pushed past this (outer) join stays
                    # above it if the join emits its columns, otherwise it falls through
                    # to be restored to its valid origin. Decided PER PREDICATE: a
                    # preserved-side-only conjunct keeps flowing down to the left leg
                    # even when a sibling conjunct (`a.k = 1 AND coalesce(b.v, 0) > 0`)
                    # names the right side. One shared verdict pinned the whole WHERE
                    # above the join (TPC-DS Q78).
                    other_predicates = [
                        p
                        for p in other_predicates
                        if not (_needs_to_stay_above(p) and _dump_above(p))
                    ]

                    # Derive a right-leg pre-filter from each flowing preserved-side
                    # predicate through the ON equality, as the INNER arm does below
                    # for both legs: `ON a.k = b.k` with `a.k = 2000` collected means
                    # no b row with another k can match a surviving a row, and an
                    # unmatched a row is null-filled whether or not b was filtered. One
                    # direction only (left -> right), and `from_join_on` so it applies
                    # as a pre-filter on the right leg and never above the join, where
                    # `NULL op literal` would turn LEFT OUTER into INNER.
                    # Never for NOT IN or an IN's three-valued flag: the pre-filter drops
                    # the right leg's NULL keys, and one NULL there makes every unmatched
                    # row UNKNOWN.
                    if (
                        node.on
                        and node.type != "left anti null-aware"
                        and not node.existence_three_valued
                    ):
                        equi_pairs = _get_equi_join_pairs(node.on)
                        if equi_pairs:
                            existing_keys = set()
                            for p in on_clause_build_filters + other_predicates:
                                ident, op, lit = _normalize_col_op_lit(p.condition)
                                if ident is not None and ident.schema_column is not None:
                                    existing_keys.add((ident.schema_column.identity, op, str(lit.value)))
                            derived = []
                            for predicate in other_predicates:
                                ident, op, lit = _normalize_col_op_lit(predicate.condition)
                                if ident is None or ident.schema_column is None:
                                    continue
                                for key_a, key_b in equi_pairs:
                                    asc = key_a.schema_column
                                    bsc = key_b.schema_column
                                    if asc is None or bsc is None:
                                        continue
                                    # The pair is in the ON clause's textual order, not
                                    # leg order: take whichever side the predicate names.
                                    if asc.identity == ident.schema_column.identity:
                                        target_col = key_b
                                    elif bsc.identity == ident.schema_column.identity:
                                        target_col = key_a
                                    else:
                                        continue
                                    if target_col.source not in node.right_relation_names:
                                        continue
                                    dedup_key = (target_col.schema_column.identity, op, str(lit.value))
                                    if dedup_key in existing_keys:
                                        continue
                                    existing_keys.add(dedup_key)
                                    implied = _make_implied_filter(op, target_col, lit)
                                    implied.from_join_on = True
                                    context.collected_nids[id(implied)] = context.plan_context.node_ids.mint()
                                    context.predicate_paths[id(implied)] = [context.node_id]
                                    derived.append(implied)
                                    self.telemetry.optimization_predicate_pullup_implied += 1
                            on_clause_build_filters = on_clause_build_filters + derived
                    context.collected_predicates = on_clause_build_filters + other_predicates
                elif node.type == "right outer":
                    # The mirror of LEFT OUTER's first rule: an ON conjunct naming only
                    # the LEFT (null-supplying) leg is a match-candidate pre-filter and
                    # keeps flowing down to that leg. Dumped above the join it dropped
                    # the unmatched right rows (`p.id = 4` answered 2 rows, not 177).
                    on_clause_build_filters = [
                        p
                        for p in context.collected_predicates
                        if p.from_join_on
                        and all(
                            i.source in node.left_relation_names
                            for i in get_all_nodes_of_type(p.condition, (NodeType.IDENTIFIER,))
                        )
                    ]
                    context.collected_predicates = on_clause_build_filters + [
                        p
                        for p in context.collected_predicates
                        if p not in on_clause_build_filters and not _dump_above(p)
                    ]
                elif node.type not in ("cross join", "inner", "inner not-distinct"):
                    # dump all the predicates
                    # IMPROVE: push past SEMI and ANTI joins
                    context.collected_predicates = [
                        p for p in context.collected_predicates if not _dump_above(p)
                    ]
                elif node.type in ("cross join",):  # , "inner"):
                    # IMPROVE: add predicates to INNER JOIN conditions
                    # we may be able to rewrite as an inner join or non-equi join
                    remaining_predicates = []

                    all_join_rels = set(node.left_relation_names) | set(node.right_relation_names)
                    for predicate in context.collected_predicates:
                        if (
                            predicate.relations.intersection(set(node.left_relation_names))
                            and predicate.relations.intersection(set(node.right_relation_names))
                            and predicate.relations.issubset(all_join_rels)
                        ):
                            # This predicate references both sides of the join
                            if (
                                predicate.condition.node_type == NodeType.COMPARISON_OPERATOR
                                and predicate.condition.value == "Eq"
                            ):
                                # Only convert when the predicate can be represented as join fields.
                                # Expressions like `s = e + INTERVAL '1' MONTH` must stay as filters.
                                _l, _r, unkeyed = extract_join_fields(
                                    predicate.condition,
                                    node.left_relation_names,
                                    node.right_relation_names,
                                )
                                if unkeyed:
                                    # DECLINED: not representable as join fields, so it
                                    # stays a Filter above the join. An operand that
                                    # JoinKeyMaterializationStrategy could project is
                                    # still declined here — that strategy reads ON
                                    # clauses, and this predicate is not one yet.
                                    self.telemetry.optimization_predicate_pushdown_declined += 1
                                    context.optimized_plan.insert_node_after(
                                        predicate, context.node_id,
                                        nid=context.collected_nids[id(predicate)],
                                    )
                                    continue
                                # Convert to inner join
                                node.type = "inner"
                                node.on = _add_condition(node.on, predicate.condition)
                                self.telemetry.optimization_predicate_pushdown_cross_join_to_inner_join += 1
                            elif _is_absorbable_theta(predicate.condition):
                                # A cross-relation NON-EQUALITY is a join condition
                                # too: `CROSS JOIN b WHERE a.x < b.y` IS
                                # `INNER JOIN b ON a.x < b.y`. Converting makes the
                                # theta an INNER join's per-pair residual instead of a
                                # Filter over a fully materialised cartesian product
                                # (see the INNER block below for the mechanism).
                                #
                                # It contributes no join key, so a theta-ONLY
                                # conversion leaves left_columns/right_columns empty
                                # and lands on the compiler's `zero_key` path -- the
                                # same build/probe shape CROSS already compiles to,
                                # now with the residual applied inside the join. An
                                # Eq conjunct absorbed alongside it keys the join
                                # properly and the cartesian product never forms.
                                #
                                # Counted as a theta absorption, not as a cross-join
                                # conversion: both counters are per-PREDICATE, so
                                # incrementing both would count this predicate twice.
                                node.type = "inner"
                                node.on = _add_condition(node.on, predicate.condition)
                                self.telemetry.optimization_predicate_pushdown_theta_to_inner_join += 1
                            else:
                                # DECLINED: unsupported comparison — insert predicate
                                # above the join rather than into it.
                                self.telemetry.optimization_predicate_pushdown_declined += 1
                                context.optimized_plan.insert_node_after(
                                    predicate, context.node_id,
                                    nid=context.collected_nids[id(predicate)],
                                )
                        elif predicate.relations.intersection(all_join_rels) and not predicate.relations.issubset(all_join_rels):
                            # Looks like it references something outside this join. But
                            # the alias soup (a relation known by several names — CTE
                            # name, subquery aliases) produces false positives: a
                            # leg-internal predicate (e.g. one consumed inside an
                            # aggregate) can look external. Availability is the ground
                            # truth — only materialise above the join if the join emits
                            # every column the predicate needs; otherwise keep it
                            # collected so complete() restores it to its valid origin.
                            if not _dump_above(predicate):
                                remaining_predicates.append(predicate)
                        else:
                            # Single-relation predicates can be pushed past the join
                            remaining_predicates.append(predicate)

                    if node.on:
                        node.left_columns, node.right_columns, _unkeyed = extract_join_fields(
                            node.on, node.left_relation_names, node.right_relation_names
                        )
                        node.columns = get_all_nodes_of_type(node.on, (NodeType.IDENTIFIER,))
                    context.collected_predicates = remaining_predicates

                if node.type == "inner":
                    # A WHERE-clause equality spanning exactly the two legs of an
                    # INNER JOIN is an additional equi-join key. Fold it into
                    # `node.on` -- the same field the ON-clause form writes -- so
                    # the join emits the filtered result directly instead of
                    # materialising the unfiltered product first (S12).
                    #
                    # This must write `node.on`, never `node.condition`: the
                    # execution compiler reads `on`/`residual` and nothing reads a
                    # Join's `condition`, so a predicate routed there is silently
                    # dropped and the query returns the answer to the unfiltered
                    # join.
                    #
                    # A cross-relation NON-EQUALITY over the same two legs is folded
                    # in as well, into a join that already has an `on`. It supplies no
                    # join key -- extract_join_fields reads Eq conjuncts only -- so the
                    # join stays KEYED on its equi conjuncts, JoinAlgorithmStrategy
                    # re-types it "nested loop", and the compiler applies the whole ON
                    # as a per-pair residual (compiler.py's `residual`). The temporal
                    # BAND JOIN is what this is for:
                    #
                    #   ON f.k = l.k WHERE l.t <= f.t AND l.t > f.t - INTERVAL '20' SECOND
                    #
                    # As a Filter above the join, the join first materialises the whole
                    # equi product (measured: 948M rows / 42.4GB for a 1.3M-row answer)
                    # for the Filter to discard >99% of. As ON conjuncts the product is
                    # never built.
                    #
                    # ONLY INNER. Every other join type has no residual channel and
                    # SILENTLY DROPS a theta conjunct, returning the equi-only answer --
                    # see the table in compiler.py's `_compile_join`. Do not widen this
                    # to outer/semi/anti.
                    remaining_predicates = []
                    left_names = set(node.left_relation_names)
                    right_names = set(node.right_relation_names)
                    join_relations = left_names | right_names
                    # A relation is known by SEVERAL names across a CTE or subquery
                    # boundary -- the user's alias AND the `$view-XXXX` the planner
                    # mints -- so demanding the predicate name EXACTLY the two the
                    # join names is wrong. It declined every CTE spelling of the
                    # very band shape this block exists for: measured on a $planets
                    # self-join, `predicate.relations` and `join_relations` were the
                    # SAME four-name set and only the `len(...) != 2` half rejected
                    # it, leaving a Filter above the join while the identical query
                    # written with plain aliases absorbed.
                    #
                    # Ground truth is what the CROSS arm above already asks: the
                    # predicate names one leg, names the other, and names nothing
                    # outside the join.
                    #
                    # ...EXCEPT when the two legs SHARE a name, where an intersection
                    # cannot attribute that name to a side and a single-leg predicate
                    # could satisfy both tests. There the strict two-name form is
                    # kept: it is the only form that is provably about both legs.
                    ambiguous_legs = bool(left_names & right_names)
                    for predicate in context.collected_predicates:
                        condition = predicate.condition
                        relations = set(predicate.relations)
                        if ambiguous_legs:
                            spans_join = (
                                len(relations) == 2 and join_relations == relations
                            )
                        else:
                            spans_join = (
                                bool(relations & left_names)
                                and bool(relations & right_names)
                                and relations.issubset(join_relations)
                            )
                        if not spans_join:
                            remaining_predicates.append(predicate)
                            continue
                        if condition.node_type == NodeType.COMPARISON_OPERATOR and condition.value == "Eq":
                            # Only fold when the equality is representable as join
                            # fields; expressions like `s = e + INTERVAL '1' MONTH`
                            # must stay as filters.
                            _l, _r, unkeyed = extract_join_fields(
                                condition,
                                node.left_relation_names,
                                node.right_relation_names,
                            )
                            if unkeyed:
                                # DECLINED: keep it collected so complete()
                                # restores it as a Filter above the join.
                                self.telemetry.optimization_predicate_pushdown_declined += 1
                                remaining_predicates.append(predicate)
                                continue
                            self.telemetry.optimization_predicate_pushdown_add_to_inner_join += 1
                            node.on = _add_condition(node.on, condition)
                        elif node.on is not None and _is_absorbable_theta(condition):
                            self.telemetry.optimization_predicate_pushdown_theta_to_inner_join += 1
                            node.on = _add_condition(node.on, condition)
                        elif (
                            condition.node_type == NodeType.COMPARISON_OPERATOR
                            and condition.value in _THETA_COMPARATORS
                        ):
                            # DECLINED: a cross-relation non-equality the residual path
                            # cannot be trusted to evaluate (see
                            # `_THETA_ABSORBABLE_NODE_TYPES`), or a join with no `on`
                            # to hang it off. Keep it collected so complete() restores
                            # it as a Filter above the join.
                            self.telemetry.optimization_predicate_pushdown_declined += 1
                            remaining_predicates.append(predicate)
                        else:
                            remaining_predicates.append(predicate)

                    if node.on:
                        node.left_columns, node.right_columns, _unkeyed = extract_join_fields(
                            node.on, node.left_relation_names, node.right_relation_names
                        )
                        node.columns = get_all_nodes_of_type(node.on, (NodeType.IDENTIFIER,))
                    context.collected_predicates = remaining_predicates

                # For INNER equi-joins, derive implied predicates: if col_A op literal
                # is collected for one join key, emit the same predicate for the partner key.
                # "inner not-distinct" (an aggregate window's partition join) passes
                # single-leg predicates down like INNER and transfers them across its
                # keys — matched keys are identical, NULL included, so any test on one
                # holds on the other. It is deliberately NOT given the INNER block above
                # that folds a spanning WHERE equality into `on`: that would make the
                # user's `=` null-safe.
                if node.on and node.type in ("inner", "inner not-distinct") and context.collected_predicates:
                    equi_pairs = _get_equi_join_pairs(node.on)
                    if equi_pairs:
                        existing_keys: set = set()
                        for p in context.collected_predicates:
                            ident, op, lit = _normalize_col_op_lit(p.condition)
                            if ident is not None and ident.schema_column is not None:
                                existing_keys.add((ident.schema_column.identity, op, str(lit.value)))

                        derived = []
                        for predicate in context.collected_predicates:
                            ident, op, lit = _normalize_col_op_lit(predicate.condition)
                            if ident is None or ident.schema_column is None:
                                continue
                            col_id = ident.schema_column.identity
                            for left_col, right_col in equi_pairs:
                                lsc = left_col.schema_column
                                rsc = right_col.schema_column
                                if lsc is None or rsc is None:
                                    continue
                                if lsc.identity == col_id:
                                    target_col = right_col
                                elif rsc.identity == col_id:
                                    target_col = left_col
                                else:
                                    continue
                                tsc = target_col.schema_column
                                if tsc is None:
                                    continue
                                dedup_key = (tsc.identity, op, str(lit.value))
                                if dedup_key in existing_keys:
                                    continue
                                existing_keys.add(dedup_key)
                                implied = _make_implied_filter(op, target_col, lit)
                                # Pre-minted, as for a join's ON filters above.
                                context.collected_nids[id(implied)] = context.plan_context.node_ids.mint()
                                context.predicate_paths[id(implied)] = [context.node_id]
                                derived.append(implied)
                                self.telemetry.optimization_predicate_pullup_implied += 1
                        context.collected_predicates.extend(derived)

                # No counter here: this is reached for EVERY join node visited,
                # whether or not a predicate moved, so it recorded plan traversal
                # rather than an optimization. The real join outcomes are counted
                # where they happen — _into_join, _add_to_inner_join,
                # _cross_join_to_inner_join, _pullup_implied, _declined.
                context.optimized_plan[context.node_id] = node

            if node.on is None and node.type == ("inner"):
                raise UnsupportedSyntaxError(
                    "**INNER JOIN** has no valid conditions, did you mean **CROSS JOIN**?"
                )

        return context

    def complete(self, plan: LogicalPlan, context: OptimizerContext) -> LogicalPlan:
        # anything we couldn't push, we need to put back
        _memo = {}
        for predicate in context.collected_predicates:
            # A predicate carrying an explicit deep-restore target was rewritten
            # (e.g. a TRUNC-alias range) into a form the ordinary top-down,
            # one-hop-at-a-time gates can't route, but which IS valid at a
            # specific node deeper in the plan. The rewriting site
            # (_inline_trunc_alias_*) computed and justified that target; place
            # the predicate directly above it. Guarded by a re-check that the
            # target still exists and still emits every column the predicate
            # needs, so a stale/invalid target can never produce a broken plan
            # -- it just falls through to the plan_path restore below.
            target = predicate.deep_restore_target
            if (
                target is not None
                and target in context.optimized_plan
                and _predicate_column_ids(predicate)
                <= _emitted_identities(context.optimized_plan, target, _memo)
            ):
                self.telemetry.optimization_predicate_pushdown_deep_restore += 1
                context.optimized_plan.insert_node_after(predicate, target, nid=context.collected_nids[id(predicate)])
                continue

            # The target was refused (gone, or no longer emitting what the
            # predicate reads — a target that was itself a collected Filter is
            # detached from the plan at exactly this moment). The predicate is
            # about to go back where it came from, so the rewrite that was only
            # valid at the target has to come off with it.
            if _revert_inlined_predicate(predicate):
                self.telemetry.optimization_predicate_pushdown_inline_reverted += 1

            # Every collected predicate records a restore point; a missing one used to
            # drop the predicate silently (a wrong answer), so a KeyError here is a defect.
            if not _restore_at_original_position(
                context.optimized_plan,
                predicate,
                context.collected_nids[id(predicate)],
                context.predicate_paths[id(predicate)],
            ):
                # A user's predicate that is neither placed nor restored is a
                # dropped WHERE/HAVING: a wrong answer, never a skipped optimization.
                raise InvalidInternalStateError(
                    "a collected predicate could not be placed or restored to its "
                    "original position: none of the nodes it sat below are still in the plan."
                )
            self.telemetry.optimization_predicate_pushdown_unplaced += 1
        return context.optimized_plan

    def _handle_predicates(
        self, node: PlanStep, context: OptimizerContext
    ) -> OptimizerContext:
        # Two-pass: classify pushable predicates as selective (comparison-style) vs.
        # metadata-only (UNARY_OPERATOR), then commit both unconditionally. Whether a
        # non-selective unary predicate (e.g. `col <> ''`) is worth two-pass /
        # late-materialization is no longer this strategy's call to make — the scan
        # plan computes its own per-predicate selectivity estimate and gates two-pass
        # on it directly (compiler.py `_latmat_scan_plan`), regardless of whether
        # the predicate is unary or comparison. Requiring a selective companion here
        # was a coarser stand-in for that check before it existed; it now just forces
        # a lone unary predicate into a redundant standalone Filter node after the scan.
        remaining_predicates = []
        selective_to_push = []  # (predicate, condition_to_push)
        metadata_to_push = []   # (predicate, condition_to_push)
        not_pushable = []       # predicate

        # Match by column identity, not by relation name. `predicate.relations`
        # is stamped with the relation/alias name in scope at the point the
        # Filter node was originally collected — when the predicate's origin is
        # an outer query against a VIEW that the planner has since inlined down
        # to this real Scan, that name has nothing to do with `node.relation`/
        # `node.alias` and the two can never match, even for a trivially
        # pushable passthrough predicate. Column identity survives inlining
        # (renames/aliases reuse the source SchemaColumn, see
        # binder.locate_identifier), so it's the correct — and already
        # established elsewhere in this file (_dump_above) — ground truth for
        # "does this scan actually emit every column this predicate needs".
        _emit_memo = {}
        emitted_ids = _emitted_identities(context.optimized_plan, context.node_id, _emit_memo)
        path_ids = scan_path_ids(node)

        for predicate in context.collected_predicates:
            predicate_ids = _predicate_column_ids(predicate)
            if not predicate_ids or not predicate_ids <= emitted_ids:
                remaining_predicates.append(predicate)
                continue

            if node.node_type not in steps_with("connector") or not node.connector:
                not_pushable.append(predicate)
                continue

            # Normalise CAST(col, T) op literal predicates into the equivalent
            # cast-free comparison against a rescaled literal. This is a strictly
            # cheaper, exactly equivalent form of the predicate (the rewrite
            # declines outright on every case it cannot express exactly), so it is
            # adopted whether or not it turns out to be pushable — gating it on
            # can_push left every connector that DECLINES pushdown (the skene
            # reader, by design) evaluating a CAST the optimizer had already
            # proved unnecessary: a full per-row pass to compute a value the
            # rewrite shows the comparison never needed. Normalisation only fires
            # for COMPARISON_OPERATOR, so an adopted rewrite is always selective.
            normalized = _try_normalize_cast_predicate(predicate.condition)
            if normalized is not None:
                predicate.condition = normalized

            pushable = connector_accepts(node, predicate, path_ids)
            if pushable:
                if predicate.condition.node_type == NodeType.UNARY_OPERATOR:
                    metadata_to_push.append((predicate, predicate.condition))
                else:
                    selective_to_push.append((predicate, predicate.condition))
            else:
                not_pushable.append(predicate)

        # Commit both selective and metadata-only predicates unconditionally — the
        # scan's own selectivity estimate decides whether two-pass pays off, not this
        # strategy (see comment above).
        scan_columns_by_identity = {sc.identity: sc for sc in node.schema.columns}
        for _predicate, condition in selective_to_push + metadata_to_push:
            condition = _bound_to_scan_columns(condition, scan_columns_by_identity)
            node.predicates = (*(node.predicates or ()), condition)
            # The predicate reached the READER — the outcome this whole strategy
            # exists to produce (CLAUDE.md §12.1: faster queries read less data) and,
            # until this counter, the only outcome with no telemetry at all. Its
            # absence read as "pushdown never fired" on exactly the plans where
            # pushdown worked best: a Parquet scan absorbs the predicate and the
            # Filter node disappears, while a connector that CANNOT push leaves a
            # Filter behind and incremented the counter below. The signal was
            # inverted for the case that matters most.
            self.telemetry.optimization_predicate_pushdown_into_scan += 1

        for predicate in not_pushable:
            # DECLINED: the connector cannot push this, so it stays a Filter above
            # the scan. Counted separately from a push — conflating the two makes the
            # telemetry unable to answer "did pushdown help?".
            self.telemetry.optimization_predicate_pushdown_declined += 1
            context.optimized_plan.insert_node_after(predicate, context.node_id, nid=context.collected_nids[id(predicate)])

        context.collected_predicates = remaining_predicates
        return context

    def _inline_project_alias_predicates(
        self, node: PlanStep, context: OptimizerContext
    ) -> None:
        """Inline simple project aliases referenced by a filter so the predicate can be
        pushed below the projection."""

        if node.condition is None:
            return

        alias_chain = set()
        parent_nid = context.node_id
        project_node = None

        while True:
            incoming = list(context.pre_optimized_tree.ingoing_edges(parent_nid))
            if len(incoming) != 1:
                return

            parent_nid = incoming[0][0]
            parent_node = context.pre_optimized_tree[parent_nid]

            node_alias = (
                parent_node.alias if parent_node.node_type in steps_with("alias") else None
            )
            if node_alias:
                alias_chain.add(node_alias)

            if parent_node.node_type == LogicalPlanStepType.Project:
                project_node = parent_node
                break
            if parent_node.node_type in (
                LogicalPlanStepType.Scan,
                LogicalPlanStepType.FunctionDataset,
            ):
                return

        if project_node is None:
            return

        # A TRUNC-alias substitution rewrites the predicate to reference the raw
        # column the alias's TRUNC()'d group key was computed from -- a column
        # the ordinary top-down, one-hop-at-a-time Project/AggregateAndGroup
        # gates in visit() can't route to (it lives below an aggregate, whose
        # one-hop emitted set doesn't include it). Instead of relying on those
        # gates, the substitution computes an explicit deep-restore target by
        # descending from the alias-defining Project (`parent_nid`) to the
        # deepest node that actually emits the rewritten column, crossing only
        # nodes a filter may soundly be pushed past (see _deep_pushdown_target).
        # complete() then places the predicate directly above that target. The
        # descent runs against pre_optimized_tree, whose Project/Aggregate/Scan
        # skeleton is stable through this strategy (only Filter nodes move), so
        # the target nid it returns is still valid at complete() time.
        _emit_memo = {}
        descent_start_nid = parent_nid

        alias_expressions = {}
        for column in project_node.columns or []:
            query_column = column.query_column if is_expression(column) else None
            if not query_column:
                continue

            # A bare column reference has no expression to substitute.
            if not is_expression(column) or column.node_type == NodeType.IDENTIFIER:
                continue
            expression = column

            alias_expressions[query_column] = (column, expression)

        if not alias_expressions:
            return

        condition = node.condition

        # PredicateCompactionStrategy (runs before this strategy) commonly fuses
        # a `col >= X AND col < Y` pair into a single BETWEEN node before this
        # code ever sees it — handle that shape directly rather than only the
        # single-comparison case, since it's the realistic shape a date-range
        # WHERE clause takes once compacted.
        if condition.node_type == NodeType.BETWEEN and self._inline_trunc_alias_between(
            node, condition, alias_expressions, alias_chain,
            context.pre_optimized_tree, descent_start_nid, _emit_memo,
            plan_context=context.plan_context,
        ):
            return

        if condition.node_type != NodeType.COMPARISON_OPERATOR:
            return

        if condition.value in _TRUNC_REWRITE_OPS and self._inline_trunc_alias_predicate(
            node, condition, alias_expressions, alias_chain,
            context.pre_optimized_tree, descent_start_nid, _emit_memo,
            plan_context=context.plan_context,
        ):
            return

        if condition.value not in {"Eq", "NotEq"}:
            return

        candidates = (
            (condition.left, condition.right),
            (condition.right, condition.left),
        )

        for alias_candidate, literal_candidate in candidates:
            if (
                alias_candidate
                and alias_candidate.node_type == NodeType.IDENTIFIER
                and alias_candidate.source_column in alias_expressions
                and literal_candidate
                and literal_candidate.node_type == NodeType.LITERAL
                # `b = NULL` is NULL, neither `b` nor `NOT b`: leave it as written
                and literal_candidate.value is not None
                and (
                    (literal_candidate.type is not None and literal_candidate.type.category == LogicalCategory.BOOLEAN)
                    or str(literal_candidate.type).upper() == "BOOLEAN"
                )
            ):
                if (
                    alias_candidate.source
                    and alias_chain
                    and alias_candidate.source not in alias_chain
                ):
                    continue

                _, expression_template = alias_expressions[alias_candidate.source_column]

                if is_expression(expression_template) and get_all_nodes_of_type(
                    expression_template, (NodeType.AGGREGATOR,)
                ):
                    continue

                # A new expression: the template's alias and columns must never be
                # cleared on the template itself.
                expression = _detached(expression_template, plan_context=context.plan_context)

                literal_value = literal_candidate.value
                if type(literal_value) is bytes:
                    # a string literal (UTF-8 bytes): its text decides
                    literal_is_true = literal_value.strip().lower() in {b"true", b"t", b"1"}
                else:
                    literal_is_true = bool(literal_value)

                negate = (not literal_is_true) if condition.value == "Eq" else literal_is_true

                if negate:
                    new_condition = Not(centre=expression, arena=context.plan_context.expressions)
                    expr_name = f"NOT {format_expression(expression)}"
                    new_condition.schema_column = context.plan_context.columns.computed(
                        ExpressionColumn,
                        expr_name,
                        column_type=_CT_BOOLEAN,
                    )
                else:
                    new_condition = expression

                identifiers = get_all_nodes_of_type(new_condition, (NodeType.IDENTIFIER,))
                # This rewrite only pays off if the predicate can then MOVE. The
                # alias it replaced was emitted by the Project above the descent
                # start; the expression it replaced it with reads raw columns that
                # Project does not emit, so a predicate left sitting where it is
                # now references columns that are not in its input stream —
                # projection pushdown prunes them, and the plan fails to compile
                # with "expression references column ... which the stream does not
                # carry". That is the stranding the TRUNC-alias path takes a
                # deep_restore_target to avoid; this path had neither the target
                # nor the check, and reached it whenever the rewrite produced a
                # shape visit()'s `is_simple_comparison` gate does not recognise —
                # a NOT, which is exactly what `WHERE NOT (bool_alias = TRUE)`
                # produces.
                #
                # group_key_identity is None deliberately: unlike the TRUNC range,
                # nothing here makes the predicate group-invariant, so
                # _deep_pushdown_target must refuse to cross an aggregate.
                rewritten_ids = {
                    sc.identity
                    for ident in identifiers
                    for sc in (ident.schema_column,)
                    if sc is not None and sc.identity is not None
                }
                target = (
                    _deep_pushdown_target(
                        context.pre_optimized_tree,
                        descent_start_nid,
                        rewritten_ids,
                        None,
                        _emit_memo,
                    )
                    if rewritten_ids
                    else None
                )
                if target is None:
                    self.telemetry.optimization_predicate_pushdown_inline_project_declined += 1
                    continue

                _stamp_inlined_predicate(node, new_condition, identifiers, target)

                self.telemetry.optimization_predicate_pushdown_inline_project += 1
                return

    def _inline_trunc_alias_between(
        self,
        node: PlanStep,
        condition: Expression,
        alias_expressions: dict,
        alias_chain: set,
        plan: LogicalPlan,
        descent_start_nid: str,
        emit_memo: dict,
        *,
        plan_context,
    ) -> bool:
        """BETWEEN-shaped counterpart to _inline_trunc_alias_predicate.

        PredicateCompactionStrategy's BETWEEN node always has the compared
        expression on `.left`, the lower bound on `.right`, the upper bound on
        `.centre`, and `.value == (lower_inclusive, upper_inclusive)` (see
        predicate_compaction.py's _build_range_node) — no left/right ambiguity
        to handle, unlike a plain comparison.

        Decomposes into two comparisons (lower/upper), rewrites each via
        rewrite_date_trunc_to_range, and recombines with AND. Same TRUNC-only
        allow-list and deep-restore-target validation as
        _inline_trunc_alias_predicate; see that method's docstring for the
        rationale on both.
        """
        alias_candidate = condition.left
        if not (
            alias_candidate
            and alias_candidate.node_type == NodeType.IDENTIFIER
            and alias_candidate.source_column in alias_expressions
        ):
            return False
        if alias_candidate.source and alias_chain and alias_candidate.source not in alias_chain:
            return False

        _, expression_template = alias_expressions[alias_candidate.source_column]
        expression_template = _unwrap_nested(expression_template)
        if (
            not is_expression(expression_template)
            or expression_template.node_type != NodeType.FUNCTION
            or expression_template.value != "TRUNC"
        ):
            return False
        if get_all_nodes_of_type(expression_template, (NodeType.AGGREGATOR,)):
            return False

        lower_literal, upper_literal = condition.right, condition.centre
        lower_inclusive, upper_inclusive = condition.value

        def _make_side(op, literal, *, plan_context):
            trunc_expression = _detached(expression_template, plan_context=plan_context)
            side_condition = Comparison(
                value=op,
                left=trunc_expression,
                right=literal,
                arena=plan_context.expressions,
            )
            side_condition.schema_column = plan_context.columns.computed(
                ExpressionColumn, format_expression(side_condition, True), column_type=_CT_BOOLEAN
            )
            return rewrite_date_trunc_to_range(
                side_condition, self.telemetry, plan_context=plan_context
            )

        rewritten_lower = _make_side(
            "GtEq" if lower_inclusive else "Gt", lower_literal, plan_context=plan_context
        )
        rewritten_upper = _make_side(
            "LtEq" if upper_inclusive else "Lt", upper_literal, plan_context=plan_context
        )

        # rewrite_date_trunc_to_range silently declines (returns its input
        # unchanged) for a literal it can't parse -- notably, parse_iso
        # misinterprets an already-folded TIMESTAMP literal (epoch
        # MICROSECONDS, Opteryx's native storage unit) as epoch SECONDS,
        # which is wildly out of range for any realistic date and returns
        # None. Committing a "rewrite" where one side silently kept its
        # original TRUNC(...) wrapper while the other got stripped produces a
        # malformed, half-rewritten predicate that crashes downstream at
        # physical-plan compile time ("FUNCTION 'TRUNC' has no function_ref").
        # Require BOTH sides to have actually lost their TRUNC wrapper before
        # committing either.
        def _still_wraps_trunc(side):
            return any(
                fn.value == "TRUNC" for fn in get_all_nodes_of_type(side, (NodeType.FUNCTION,))
            )

        if _still_wraps_trunc(rewritten_lower) or _still_wraps_trunc(rewritten_upper):
            self.telemetry.optimization_predicate_pushdown_trunc_alias_inline_declined += 1
            return False

        combined = And(left=rewritten_lower, right=rewritten_upper, arena=plan_context.expressions)

        identifiers = get_all_nodes_of_type(combined, (NodeType.IDENTIFIER,))
        rewritten_ids = {
            sc.identity
            for ident in identifiers
            for sc in (ident.schema_column,)
            if sc is not None and sc.identity is not None
        }
        group_key_identity = (
            alias_candidate.schema_column.identity
            if alias_candidate.schema_column is not None
            else None
        )
        target = (
            _deep_pushdown_target(plan, descent_start_nid, rewritten_ids, group_key_identity, emit_memo)
            if rewritten_ids
            else None
        )
        if target is None:
            self.telemetry.optimization_predicate_pushdown_trunc_alias_inline_declined += 1
            return False

        _stamp_inlined_predicate(node, combined, identifiers, target)

        self.telemetry.optimization_predicate_pushdown_trunc_alias_inline += 1
        return True

    def _inline_trunc_alias_predicate(
        self,
        node: PlanStep,
        condition: Expression,
        alias_expressions: dict,
        alias_chain: set,
        plan: LogicalPlan,
        descent_start_nid: str,
        emit_memo: dict,
        *,
        plan_context,
    ) -> bool:
        """Substitute a WHERE-clause alias for `TRUNC(col, unit)` with the TRUNC
        expression itself, then immediately fold it into a range predicate on the
        raw column via the existing (calendar-correct, all-units) rewrite already
        used by PredicateRewriteStrategy.

        Only TRUNC is allow-listed here — this is a monotonic function, so a
        range comparison against its result is equivalent to a range comparison
        against the raw input (exploited by rewrite_date_trunc_to_range). Other
        computed aliases are NOT safe to substitute this way (e.g. ABS/MOD are
        not monotonic, so the pre-image of a range under them isn't a simple
        range) and are deliberately left untouched.

        PredicateRewriteStrategy (which owns rewrite_date_trunc_to_range) already
        had its one pass over the plan by the time PredicatePushdownStrategy runs
        (see strategy ordering in opteryx/planner/optimizer/__init__.py), so a
        TRUNC expression that only becomes visible via this substitution would
        otherwise never get folded — we call the rewrite directly instead of
        duplicating its logic.

        The rewritten predicate is committed only if `_deep_pushdown_target`
        finds a node deeper in the plan that actually emits the raw column it
        now references, reachable by crossing only filter-transparent nodes
        (and the one aggregate whose group key it is provably group-invariant
        under). That target is stamped on the node as `deep_restore_target` and
        honored by complete(). If no valid target exists, the rewrite is
        declined and the predicate left untouched -- always safe, since it then
        restores to its original valid position via plan_path. Requiring a
        concrete valid target (rather than a looser "the identity exists
        somewhere" check) is what prevents committing a predicate the plan
        can't actually place, which crashes at physical-plan compile time
        ("expression references column ... which the stream does not carry").

        Returns True if the predicate was rewritten (node.condition/.columns/
        .relations/.deep_restore_target were updated), False if nothing
        matched or no valid deep target was found, and the predicate is
        unchanged.
        """
        candidates = (
            (condition.left, condition.right, condition.value),
            (condition.right, condition.left, _INVERT_COMPARISON_OP.get(condition.value)),
        )

        for alias_candidate, literal_candidate, op_with_alias_on_left in candidates:
            if op_with_alias_on_left is None:
                continue
            if not (
                alias_candidate
                and alias_candidate.node_type == NodeType.IDENTIFIER
                and alias_candidate.source_column in alias_expressions
                and literal_candidate
                and literal_candidate.node_type == NodeType.LITERAL
            ):
                continue

            if (
                alias_candidate.source
                and alias_chain
                and alias_candidate.source not in alias_chain
            ):
                continue

            _, expression_template = alias_expressions[alias_candidate.source_column]
            expression_template = _unwrap_nested(expression_template)
            if (
                not is_expression(expression_template)
                or expression_template.node_type != NodeType.FUNCTION
                or expression_template.value != "TRUNC"
            ):
                continue
            if get_all_nodes_of_type(expression_template, (NodeType.AGGREGATOR,)):
                continue

            trunc_expression = _detached(expression_template, plan_context=plan_context)

            new_condition = Comparison(
                value=op_with_alias_on_left,
                left=trunc_expression,
                right=literal_candidate,
                arena=plan_context.expressions,
            )
            new_condition.schema_column = plan_context.columns.computed(
                ExpressionColumn, format_expression(new_condition, True), column_type=_CT_BOOLEAN
            )

            rewritten = rewrite_date_trunc_to_range(
                new_condition, self.telemetry, plan_context=plan_context
            )

            # rewrite_date_trunc_to_range silently declines (returns its input
            # unchanged, still TRUNC-wrapped) for a literal it can't parse --
            # see _inline_trunc_alias_between's docstring/comment for the
            # concrete failure mode (an already-folded TIMESTAMP literal,
            # epoch microseconds, misread as epoch seconds). A predicate still
            # containing the TRUNC call is not a successful rewrite; committing
            # it crashes downstream at physical-plan compile time.
            if any(
                fn.value == "TRUNC"
                for fn in get_all_nodes_of_type(rewritten, (NodeType.FUNCTION,))
            ):
                self.telemetry.optimization_predicate_pushdown_trunc_alias_inline_declined += 1
                continue

            identifiers = get_all_nodes_of_type(rewritten, (NodeType.IDENTIFIER,))
            rewritten_ids = {
                sc.identity
                for ident in identifiers
                for sc in (ident.schema_column,)
                if sc is not None and sc.identity is not None
            }
            group_key_identity = (
                alias_candidate.schema_column.identity
                if alias_candidate.schema_column is not None
                else None
            )
            target = (
                _deep_pushdown_target(
                    plan, descent_start_nid, rewritten_ids, group_key_identity, emit_memo
                )
                if rewritten_ids
                else None
            )
            if target is None:
                self.telemetry.optimization_predicate_pushdown_trunc_alias_inline_declined += 1
                continue

            _stamp_inlined_predicate(node, rewritten, identifiers, target)

            self.telemetry.optimization_predicate_pushdown_trunc_alias_inline += 1
            return True

        return False
