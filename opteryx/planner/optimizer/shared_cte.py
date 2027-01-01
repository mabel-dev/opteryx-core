# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Cross-reference coordination for shared (materialize-once) CTE bodies.

A shared CTE body executes once; its references are leaves in the plans that read
it (see relation_resolver / MaterializedCteRef). Because references are leaves,
the main optimizer cannot push anything INTO the body — this module is the one
sanctioned crossing of that boundary, and it only moves work that is provably
shared by every reference:

- PROJECTIONS: the body's output is narrowed to the UNION of the columns any
  reference reads. A column no reference reads is never materialized; a column
  any reference reads must be (union, never intersection — dropping a column one
  consumer needs is a wrong answer, not an optimization).

- PREDICATES: a filter sitting directly above a reference is moved into the body
  only when an EQUIVALENT filter (equal after translating each reference's column
  identities to the body's) sits above EVERY reference. Filtering the body's
  output by P and then reading it is the same relation as reading it and then
  filtering by P, so when all readers filter by P the move is an identity — the
  per-reference copies are removed.

- DISJUNCTIONS: when the references filter DIFFERENTLY (TPC-DS Q39: `d_moy = 1`
  on one, `d_moy = 2` on the other), the body is filtered by the OR, over the
  references, of each one's remaining body-column filters (ANDed). Every row any
  reference keeps satisfies that OR, so the body loses only rows no reader wants;
  each reference keeps its own filters, which still select its rows. Skipped when
  any reference has no such filter — that reference reads every row.

Order matters: the MAIN plan (and any dependent shared body) is optimized first,
so filters and projections have already settled against the reference leaves;
then this coordination runs per body, dependents before dependencies; then each
body is optimized as a plan in its own right, which carries the moved predicates
and the narrowed projection down onto its scans.
"""

from typing import Dict
from typing import List
from typing import Tuple

from opteryx.expression import NodeType
from opteryx.expression import get_all_nodes_of_type
from opteryx.planner.logical_planner import LogicalPlan
from opteryx.planner.logical_planner import LogicalPlanStepType
from opteryx.planner.relation_resolver import iter_plan_forest
from opteryx.compiled.structures.expressions import rewrite_children
from opteryx.compiled.structures.plan_steps import FilterStep
from opteryx.planner.optimizer.strategies.disjunction_simplification import _build_and
from opteryx.planner.optimizer.strategies.disjunction_simplification import _build_or

__all__ = ["coordinate_shared_cte", "strip_body_boundary"]


def _refs_of(plans: List[LogicalPlan], cte_key: str):
    """(plan, nid, node) for every reference to `cte_key` across `plans`.

    Traverses the plan FOREST, not just each plan's own graph: an expression
    subquery holds a whole plan off to the side, and a reference living in one is
    a reference like any other. This is the resolver's own traversal
    (`iter_plan_forest`) deliberately — the resolver counts references to decide
    inline-vs-share, and if the two rules disagree this module coordinates a
    body against a subset of the references the resolver shared it for.

    The yielded plan is the FOREST MEMBER holding the reference, which is the
    graph `_push_common_predicates` must edit to remove a hoisted filter.
    """
    seen_members: set = set()
    for plan in plans:
        for member in iter_plan_forest(plan):
            # `plans` are distinct graphs, but one embedded plan can be reachable
            # from more than one of them; yielding a reference twice would have
            # `_push_common_predicates` try to remove the same filter node twice.
            if id(member) in seen_members:
                continue
            seen_members.add(id(member))
            for nid, node in list(member.nodes(True)):
                if (
                    node.node_type == LogicalPlanStepType.MaterializedCteRef
                    and node.cte_key == cte_key
                ):
                    yield member, nid, node


def strip_body_boundary(body: LogicalPlan):
    """Remove the body's Subquery boundary head, returning its bound schema.

    The boundary existed so the Binder could derive the body's output schema the
    same way it does for any derived table; the schema (and each reference's
    `cte_column_map` onto it) is settled now, and the physical planner has no
    Subquery operator — the boundary must not survive to compilation.
    """
    head_nid = body.exit_point()
    boundary = body[head_nid]
    if boundary.node_type != LogicalPlanStepType.Subquery:
        # already stripped (or never added — a body built by a future producer);
        # the caller needs a schema, so reconstruct it from the head's columns
        return None
    schema = boundary.schema
    body.remove_node(head_nid, heal=True)
    return schema


def _projection_head(body: LogicalPlan):
    """The body's projection node (nid, node): the first node from the head down
    that carries columns, provided it is a Project — Order/Limit heads carry no
    columns of their own and are walked through. Returns (None, None) when the
    head with columns is not a Project (an aggregate head prunes via its own
    optimization instead), or sits under a DISTINCT, whose row count depends on
    every column it was given."""
    nid = body.exit_point()
    while True:
        node = body[nid]
        if node.node_type == LogicalPlanStepType.Distinct:
            return None, None
        if node.columns:
            if node.node_type == LogicalPlanStepType.Project:
                return nid, node
            return None, None
        below = body.ingoing_edges(nid)
        if len(below) != 1:
            return None, None
        nid = below[0][0]


def _needed_body_identities(refs):
    """The body output identities its references read (union), or None when any
    reference's demand is unknown — an unpruned reference, an unmapped column, or a
    zero-column demand (the planner's UNKNOWN sentinel)."""
    needed: set = set()
    for _plan, _nid, ref in refs:
        columns = ref.columns
        if not columns:
            return None
        mapping = ref.cte_column_map or {}
        for column in columns:
            body_identity = mapping.get(column.schema_column.identity)
            if body_identity is None:
                return None
            needed.add(body_identity)
    return needed or None


def _narrow_body_projection(body: LogicalPlan, needed, telemetry) -> None:
    """Prune the body's output to the union of what its references read."""
    if needed is None:
        return
    project_nid, project = _projection_head(body)
    if project is None:
        return
    kept = [
        column
        for column in project.columns
        if column.schema_column is not None and column.schema_column.identity in needed
    ]
    if kept and len(kept) < len(project.columns):
        telemetry.optimization_shared_cte_projection_narrowed += len(project.columns) - len(kept)
        project.columns = kept
        body[project_nid] = project


# The expression types with no `value` of their own.
_VALUELESS_NODE_TYPES = frozenset(
    {NodeType.NOT, NodeType.DNF, NodeType.CNF, NodeType.CASE, NodeType.NESTED}
)


def _canonical_key(condition, mapping: Dict[bytes, bytes]):
    """A structural key for a predicate, with each reference-local column
    identity translated to the body identity it maps to. Two references' filters
    get the SAME key exactly when they apply the same test to the same body
    output columns. Returns None when the predicate reads anything that is not a
    mapped reference column (it then belongs to that reference alone)."""
    if condition is None:
        return None
    if condition.node_type in (
        NodeType.IDENTIFIER,
        NodeType.AGGREGATOR,
        NodeType.EVALUATED,
    ):
        schema_column = condition.schema_column
        identity = schema_column.identity if schema_column is not None else None
        body_identity = mapping.get(identity)
        if body_identity is None:
            return None
        return ("col", body_identity)
    if condition.node_type == NodeType.LITERAL:
        return ("lit", str(condition.type), repr(condition.value))
    # Every child, in the type's declared order: a key built from a hand-picked
    # field list gave two CASE predicates with different branches the SAME key.
    children = []
    for child in condition.children():
        child_key = _canonical_key(child, mapping)
        if child_key is None:
            return None
        children.append(child_key)
    return (
        str(condition.node_type),
        None if condition.node_type in _VALUELESS_NODE_TYPES else str(condition.value),
        tuple(children),
    )


def _filters_above(plan: LogicalPlan, nid: str):
    """The chain of Filter nodes sitting directly above `nid` (nearest first)."""
    chain = []
    current = nid
    while True:
        outgoing = plan.outgoing_edges(current)
        if len(outgoing) != 1:
            return chain
        parent_nid = outgoing[0][1]
        parent = plan[parent_nid]
        if parent.node_type != LogicalPlanStepType.Filter:
            return chain
        chain.append((parent_nid, parent))
        current = parent_nid


def _translate_condition(condition, mapping: Dict[bytes, bytes], body_columns_by_identity):
    """`condition` rebuilt with every identifier re-pointed at the body's own bound
    schema column (by mapped identity). The rebuilt tree is what gets inserted into
    the body — the original, still keyed by the reference's identities, stays with
    its reference until removal."""

    def _translate(node):
        node = rewrite_children(node, _translate, share=True)
        if node.node_type in (NodeType.IDENTIFIER, NodeType.AGGREGATOR, NodeType.EVALUATED):
            body_identity = mapping[node.schema_column.identity]
            changes = {"schema_column": body_columns_by_identity[body_identity]}
            if node.node_type == NodeType.IDENTIFIER:
                changes["source"] = None
            node = node.replace(**changes)
        return node

    return _translate(condition)


def _remove_hoisted_filter(plan: LogicalPlan, filter_nid) -> None:
    """Remove a filter whose copy now lives in the body, keeping the annotations that
    name it valid.

    GroupJoinStrategy annotates a join with the node ids of its outer leg and its
    stream, and runs BEFORE this coordination. A leg that is a Filter over a reference
    (a partition-key predicate pushed down both legs of a window join, TPC-DS Q47/Q57
    shaped) is such an id, and removing that Filter left the compiler holding a node
    that was not in the plan. `heal=True` joins the filter's producer to its consumers,
    so the annotation moves to that producer: the same rows once the body carries the
    predicate.
    """
    (producer,) = [source for source, _target, _role in plan.ingoing_edges(filter_nid)]
    for nid, node in plan.nodes(True):
        if node.node_type != LogicalPlanStepType.Join or node.groupjoin is None:
            continue
        annotation = dict(node.groupjoin)
        moved = False
        for key in ("outer_leg", "stream"):
            if annotation.get(key) == filter_nid:
                annotation[key] = producer
                moved = True
        if moved:
            node.groupjoin = annotation
            plan[nid] = node
    plan.remove_node(filter_nid, heal=True)


def _push_common_predicates(body: LogicalPlan, refs, body_schema, telemetry) -> None:
    """Move filters shared by EVERY reference into the body (and off the refs)."""
    from opteryx.utils import random_string

    per_ref: List[Dict[Tuple, Tuple]] = []  # key -> (plan, filter_nid, filter_node, mapping)
    for plan, nid, ref in refs:
        mapping = ref.cte_column_map or {}
        candidates: Dict[Tuple, Tuple] = {}
        for filter_nid, filter_node in _filters_above(plan, nid):
            key = _canonical_key(filter_node.condition, mapping)
            if key is not None and key not in candidates:
                candidates[key] = (plan, filter_nid, filter_node, mapping)
        per_ref.append(candidates)

    common = set(per_ref[0])
    for candidates in per_ref[1:]:
        common &= set(candidates)

    body_columns_by_identity = {c.identity: c for c in (body_schema.columns if body_schema else [])}
    head_nid = body.exit_point()

    def _add_body_filter(translated):
        nonlocal head_nid
        body_filter = FilterStep()
        body_filter.condition = translated
        body_filter.columns = get_all_nodes_of_type(
            translated, (NodeType.IDENTIFIER, NodeType.AGGREGATOR)
        )
        body_filter.relations = set()
        body_filter.all_relations = set()
        filter_nid = body.add_node(body_filter)
        body.add_edge(head_nid, filter_nid)
        head_nid = filter_nid

    # Disjunction over what is NOT common, built before the common filters are
    # removed from the references (removal does not touch the residual nodes).
    branches = {}
    for candidates in per_ref:
        residual = sorted((k for k in candidates if k not in common), key=repr)
        if not residual:
            branches = None  # this reference reads every row the common filters keep
            break
        branches.setdefault(tuple(residual), candidates)
    disjunction = None
    if branches is not None and len(branches) > 1:
        disjunction = _build_or([
            _build_and([
                _translate_condition(candidates[k][2].condition, candidates[k][3],
                                     body_columns_by_identity)
                for k in residual
            ])
            for residual, candidates in branches.items()
        ])

    for key in common:
        _donor_plan, _donor_nid, donor, donor_mapping = per_ref[0][key]
        # a KeyError here would mean a mapping onto a column the boundary schema
        # does not carry — impossible by construction (the mapping was minted
        # FROM that schema), so it fails loud rather than being smoothed over
        _add_body_filter(
            _translate_condition(donor.condition, donor_mapping, body_columns_by_identity)
        )

        # every reference carried an equivalent copy — remove each one
        for candidates in per_ref:
            ref_plan, ref_filter_nid, _node, _mapping = candidates[key]
            _remove_hoisted_filter(ref_plan, ref_filter_nid)
        telemetry.optimization_shared_cte_predicate_pushed += 1

    if disjunction is not None:
        _add_body_filter(disjunction)
        telemetry.optimization_shared_cte_disjunction_pushed += 1


def coordinate_shared_cte(
    body: LogicalPlan, consumer_plans: List[LogicalPlan], cte_key: str, telemetry
):
    """Run both coordinations for one shared body. `consumer_plans` must already
    be optimized (main plan plus any dependent shared bodies). Returns the body
    (boundary stripped), ready for its own optimization pass, and the identities it
    must OUTPUT — what its references read, else its whole boundary schema; None only
    when neither is known.

    Those outputs seed the body's own liveness (projection pushdown): with the
    boundary gone, nothing at the head of the body states its width. A filter hoisted
    onto the head declares only the columns IT reads, and a Sort below took that as
    the whole demand — `density` was pruned from a body whose reference read it
    ("a CTE reference column the shared body does not carry")."""
    refs = list(_refs_of(consumer_plans, cte_key))
    body_schema = strip_body_boundary(body)
    needed = _needed_body_identities(refs) if refs else None
    if refs:
        _push_common_predicates(body, refs, body_schema, telemetry)
        _narrow_body_projection(body, needed, telemetry)
    if needed is None and body_schema is not None:
        needed = {column.identity for column in body_schema.columns}
    return body, needed

