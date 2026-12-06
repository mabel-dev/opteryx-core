# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Optimization Rule - Join Planning (DPccp)

Type: Cost-based (`optimization_technique = "cost"`)
Goal: Choose the join tree — which relations pair, in what order, possibly bushy —
      for each chain of implicit cross joins

Order:
    After:  DecorrelateSubquery, JoinKeyMaterialization (expression keys are real
            columns, so they classify as equi edges), SplitConjunctivePredicates
            (the predicates above the chain are individual conjuncts).
    Before: PredicatePushdown and then CrossJoinFilterPushdown, which converts the
            cross-join shells this emits into inner joins keyed by their equi
            predicates; JoinAlgorithm (requires joins-planned) and SemiJoinReducer
            (needs the sibling conjuncts materialised below the join).
    Declares: provides joins-planned.

Rewrite:
    FROM part, supplier, partsupp
    WHERE p_partkey = ps_partkey AND s_suppkey = ps_suppkey
    ->
    FROM (part CROSS JOIN partsupp) CROSS JOIN supplier WHERE ...
        -- the chain is re-shaped to the costed tree; the shells stay cross joins
        -- until CrossJoinFilterPushdown keys them

For each chain of unconverted cross joins:
  1. Identify the chain (`_collect_chain_top_down` / `_gather_leaves` below).
  2. Build a JoinGraph from the leaves and the predicates above the chain.
  3. Run `enumerate_join_tree` (DPccp / greedy fallback) to pick a join tree.
  4. Rewrite the chain's internal nodes to match the chosen tree, which may
     be bushy (not just left-deep).

The rewritten internal nodes stay as ``cross join`` shells; the later
``CrossJoinFilterPushdownStrategy`` converts each one to an inner
join with the appropriate equi-key predicate from the upper Filter. Predicates
themselves are not moved by this strategy.

Outer joins are not rewritten: ``_collect_chain_top_down`` only walks
unconverted cross joins, so outer joins naturally bound the chain. No
explicit guard is needed.

Gated behind the ``enable_dpccp_join_planning`` feature flag — when off,
the strategy is a no-op.
"""

from typing import List
from typing import Optional
from typing import Set
from typing import Tuple

from opteryx.compiled.planner.plan_graph import EdgeRole
from opteryx.compiled.structures.expressions import Expression
from opteryx.compiled.structures.plan_steps import steps_with
from opteryx.config import features
from opteryx.expression import NodeType
from opteryx.planner.cost_estimation import JoinTree
from opteryx.planner.cost_estimation import JoinTreeLeaf
from opteryx.planner.cost_estimation import JoinTreeNode
from opteryx.planner.cost_estimation import enumerate_join_tree
from opteryx.planner.cost_estimation.plan_adapter import build_join_graph
from opteryx.planner.logical_planner import LogicalPlanStepType
from opteryx.planner.logical_planner.logical_planner import LogicalPlan
from opteryx.planner.logical_planner.logical_planner import PlanStep

from .optimization_strategy import OptimizationStrategy
from .optimization_strategy import OptimizerContext


# ---- chain collection -------------------------------------------------------
# Identify a chain of unconverted cross joins, its leaves in FROM order, and the
# predicates above it that supply the join graph's edges.


def _split_and_conditions(node: Optional[Expression]) -> List[Expression]:
    if node is None:
        return []
    if node.node_type != NodeType.AND:
        return [node]
    return _split_and_conditions(node.left) + _split_and_conditions(node.right)


def _is_unconverted_cross_join(node: PlanStep) -> bool:
    # A window join (`agg OVER ()`, window_to_join.py) is a cross join with no ON, so it
    # matches everything below — but it is not part of a `FROM a, b, c` chain and must not
    # be reordered into one. Its legs are labelled and its right leg is a synthetic one-row
    # aggregate that the Project above the chain reads by alias; moving it changes which
    # relation that Project is expanding. Excluded by intent, not by accident.
    return (
        node.node_type == LogicalPlanStepType.Join
        and node.type == "cross join"
        and not node.on
        and not node.using
        and not node.is_window_join
    )


def _subplan_relation_names(
    plan: LogicalPlan, root_id: str, visited: Optional[Set[str]] = None
) -> Set[str]:
    """
    Walk the subplan rooted at root_id and return the set of relation names it
    exposes. Subqueries are opaque — their alias is included but their interior
    is not descended into.
    """
    if visited is None:
        visited = set()
    if root_id in visited:
        return set()
    visited.add(root_id)

    node = plan[root_id]
    names: Set[str] = set()
    alias = node.alias if node.node_type in steps_with("alias") else None
    if alias:
        names.add(alias)

    if node.node_type == LogicalPlanStepType.Subquery:
        return names

    for child_id, _, _ in plan.ingoing_edges(root_id):
        names |= _subplan_relation_names(plan, child_id, visited)
    return names


def _collect_chain_top_down(
    plan: LogicalPlan, root_id: str
) -> List[Tuple[str, PlanStep]]:
    """
    Starting at root_id (the topmost cross join), walk down the chain of
    unconverted cross joins where each step has exactly one cross-join child.
    Returns the chain top-down. The bottom join in the returned list has both
    children as leaves.
    """
    chain: List[Tuple[str, PlanStep]] = []
    current_id = root_id
    while True:
        node = plan[current_id]
        if not _is_unconverted_cross_join(node):
            break
        chain.append((current_id, node))

        cross_children = [
            child_id
            for child_id, _, _ in plan.ingoing_edges(current_id)
            if _is_unconverted_cross_join(plan[child_id])
        ]
        # A well-formed left-deep chain has 0 or 1 cross-join children.
        # Anything else is an unusual shape we leave alone.
        if len(cross_children) != 1:
            break
        current_id = cross_children[0]

    return chain


class _Leaf:
    __slots__ = ("subplan_id", "rel_names", "readers", "original_index")

    def __init__(
        self,
        subplan_id: str,
        rel_names: List[str],
        readers: Optional[List[str]],
        original_index: int,
    ) -> None:
        self.subplan_id = subplan_id
        self.rel_names = list(rel_names)
        self.readers = list(readers) if readers else []
        self.original_index = original_index


def _gather_leaves(
    plan: LogicalPlan, chain: List[Tuple[str, PlanStep]]
) -> Optional[List[_Leaf]]:
    """
    Walk the chain bottom-up and collect every leaf relation in user-written
    FROM order. Returns None if the chain has any shape we don't recognise
    (defensive: the strategy must be a no-op rather than corrupt the plan).

    User-written order:
        FROM A, B, C, D  ->  ((A x B) x C) x D
        leaves[0] = A (bottom-left)
        leaves[1] = B (bottom-right)
        leaves[2] = C (J2's right)
        leaves[3] = D (J3's right)
    """
    if not chain:
        return None

    leaves: List[_Leaf] = []
    chain_ids = {jid for jid, _ in chain}

    bottom_id, bottom_node = chain[-1]

    # Bottom: both children must be non-chain leaves.
    bottom_children = [
        child_id
        for child_id, _, _ in plan.ingoing_edges(bottom_id)
        if child_id not in chain_ids
    ]
    if len(bottom_children) != 2:
        return None

    left_target = set(bottom_node.left_relation_names or [])
    right_target = set(bottom_node.right_relation_names or [])

    # Match each child to left/right by walking its subplan's relation names.
    bottom_left_id: Optional[str] = None
    bottom_right_id: Optional[str] = None
    for child_id in bottom_children:
        child_names = _subplan_relation_names(plan, child_id)
        if left_target and child_names == left_target and bottom_left_id is None:
            bottom_left_id = child_id
        elif right_target and child_names == right_target and bottom_right_id is None:
            bottom_right_id = child_id

    # If matching failed (e.g. metadata stale), fall back to original order.
    if bottom_left_id is None or bottom_right_id is None:
        # Defensive bail — don't reorder if we can't be sure of left/right.
        return None

    leaves.append(
        _Leaf(
            subplan_id=bottom_left_id,
            rel_names=list(bottom_node.left_relation_names or []),
            readers=bottom_node.left_readers,
            original_index=0,
        )
    )
    leaves.append(
        _Leaf(
            subplan_id=bottom_right_id,
            rel_names=list(bottom_node.right_relation_names or []),
            readers=bottom_node.right_readers,
            original_index=1,
        )
    )

    # Walk chain bottom-up (skip bottom, already handled).
    # chain is top-down, so reversed(chain[:-1]) goes bottom-up.
    next_index = 2
    for jid, jnode in reversed(chain[:-1]):
        leaf_children = [
            child_id
            for child_id, _, _ in plan.ingoing_edges(jid)
            if child_id not in chain_ids
        ]
        if len(leaf_children) != 1:
            return None
        leaves.append(
            _Leaf(
                subplan_id=leaf_children[0],
                rel_names=list(jnode.right_relation_names or []),
                readers=jnode.right_readers,
                original_index=next_index,
            )
        )
        next_index += 1

    return leaves


def _collect_predicates_above(plan: LogicalPlan, chain_top_id: str) -> List[Expression]:
    """
    Walk up from chain_top_id collecting predicates from every Filter node that
    sits above the chain, traversing THROUGH Join parents on the way. Stops at
    any other parent (Project, Aggregate, Subquery, ...) — predicates above
    those don't constrain operands of this chain.

    SplitConjunctivePredicatesStrategy runs before us and explodes one WHERE
    into many Filter nodes (one predicate each), so we must collect across all
    of them.

    Join parents are TRAVERSED but contribute NOTHING themselves: a join's own
    ON condition lives on the Join node, is already enforced there, and is not
    a constraint the caller may treat as a free-standing chain predicate.

    Why traversing joins is sound
    -----------------------------
    ``DecorrelateSubqueryStrategy`` is optimizer position 1 and lowers
    EXISTS / NOT EXISTS into semi/anti Join nodes, which land BETWEEN the cross
    join chain and the WHERE filters. Stopping at the first non-Filter parent
    therefore returned ZERO predicates for TPC-H Q21, and
    ``JoinPlanningStrategy`` declined (``no predicates above the chain``) so
    DPccp never ran — the chain kept FROM order and a 25-row filtered dimension
    was joined last, on top of a 379M-row intermediate.

    Three properties make traversal safe, and all three are load-bearing:

    1. **The result is a HINT, never an attachment.** Callers feed these
       predicates to a join-graph builder purely to decide an ORDER.
       ``build_join_graph`` (plan_adapter) never attaches, moves or consumes a
       predicate; every Filter node stays exactly
       where it was. A predicate collected from "too far up" can only produce a
       worse ordering decision, never a different answer.

    2. **Off-chain relations cannot fabricate edges.** The graph builder
       resolves each identifier's source through a ``rel_to_leaf`` map built from
       the chain leaves and skips the predicate when either endpoint is absent.
       A predicate referencing the quantified side of the semi join (Q21's
       ``l2`` / ``l3``) is dropped, not turned into an edge to a relation the
       chain does not contain.

    3. **We never see a predicate the attacher isn't already acting on.**
       ``CrossJoinFilterPushdownStrategy`` — the strategy that actually converts
       a cross join to an inner join by sinking a Filter equality into it — runs
       ``_collect_cross_joins`` DOWN from every Filter through any node type
       except ``Subquery``, semi/anti/outer joins included. So every Filter this
       upward walk reaches through Join parents is a Filter that strategy
       already descends from into this same chain. The predicate set here is a
       strict SUBSET of the set already in use by the code with the power to
       change the plan's semantics.

    Property 3 is why the traversal does not discriminate by join type. Ruled
    with the architect 2026-09-13: align with the pushdown rather than maintain
    a second, narrower notion of which joins are transparent — two strategies
    rewriting the same chain from different predicate views is its own trap.

    What this does NOT do: the rewrite the callers perform reuses the chain's
    own node ids and preserves the chain top's id as the new root, removing only
    the INGOING edges of chain joins. The Join parents walked through here are
    never re-parented, re-typed or moved — a semi/anti join above the chain
    stays exactly where it is.
    """
    predicates: List[Expression] = []
    seen: Set[str] = set()
    frontier = [chain_top_id]

    while frontier:
        nid = frontier.pop()
        for _, parent_id, _ in plan.outgoing_edges(nid):
            if parent_id in seen:
                continue
            seen.add(parent_id)
            parent = plan[parent_id]
            if parent.node_type == LogicalPlanStepType.Filter:
                if parent.condition is not None:
                    predicates.extend(_split_and_conditions(parent.condition))
                frontier.append(parent_id)
            elif parent.node_type == LogicalPlanStepType.Join:
                # Traversed, contributes nothing. See "Why traversing joins is
                # sound" above.
                frontier.append(parent_id)
    return predicates



def _tree_is_left_deep_in_leaf_order(
    tree: JoinTree, expected_leaf_ids: List[int]
) -> bool:
    """True iff ``tree`` is the left-deep chain matching ``expected_leaf_ids``.

    Used to skip rewriting when DPccp's chosen plan is structurally the same
    as the existing chain (a no-op rewrite still produces a different plan
    object; the cheapest equivalence is a tandem walk).
    """
    if len(expected_leaf_ids) == 1:
        return isinstance(tree, JoinTreeLeaf) and tree.vertex_id == expected_leaf_ids[0]
    if not isinstance(tree, JoinTreeNode):
        return False
    if not isinstance(tree.right, JoinTreeLeaf):
        return False
    if tree.right.vertex_id != expected_leaf_ids[-1]:
        return False
    return _tree_is_left_deep_in_leaf_order(tree.left, expected_leaf_ids[:-1])


def _apply_join_tree(
    plan: LogicalPlan,
    chain: List[Tuple[str, PlanStep]],
    leaves: List[_Leaf],
    tree: JoinTree,
) -> None:
    """Rewrite the chain to match ``tree``.

    Internal-node ids are reused from the existing chain so downstream
    strategies that key off node ids during the same pass keep working.
    The chain top's id is preserved as the new tree's root, so the parent
    connection above the chain is unchanged.

    Leaf subplans are opaque — their internal edges and nodes are not
    touched. Only the leaf-feeding edges of the chain's internal nodes are
    rewired.
    """
    chain_ids = [jid for jid, _ in chain]
    chain_id_set = set(chain_ids)

    # Master schema map sourced from the chain top — every join in the chain
    # was bound with the full set of relation schemas underneath, so binder
    # / projection follow-ups expect the same shape on every internal node.
    top_node = chain[0][1]
    master_schemas = dict(top_node.schemas or {})

    def _schemas_for(rel_names: List[str]) -> dict:
        out = {
            k: v
            for k, v in master_schemas.items()
            if not k or k.startswith("$") or k.startswith("$derived")
        }
        for name in rel_names:
            if name in master_schemas:
                out[name] = master_schemas[name]
        return out

    # Step 1: drop every incoming edge to every chain join — including
    # chain-internal edges. We rebuild them with proper "left"/"right"
    # labels in step 2; leaving stale labels in place would survive
    # ``add_edge`` (which updates by source+target) and confuse the
    # physical-plan builder.
    for jid in chain_ids:
        for child_id, target, relationship in list(plan.ingoing_edges(jid)):
            plan.remove_edge(child_id, target, relationship)

    # Step 2: materialize the new tree pre-order, consuming chain ids from
    # the top down. ``chain_ids`` is top-down, so chain_ids[0] is the tree
    # root, preserving the parent edge above the chain.
    id_pool = list(chain_ids)

    def _materialize(subtree: JoinTree) -> Tuple[str, List[str], List[str]]:
        """Return ``(subplan_id, accumulated_rel_names, accumulated_readers)``."""
        if isinstance(subtree, JoinTreeLeaf):
            leaf = leaves[subtree.vertex_id]
            return leaf.subplan_id, list(leaf.rel_names), list(leaf.readers)

        # Pop next id (pre-order: root before children).
        join_id = id_pool.pop(0)
        join_node = plan[join_id]

        left_id, left_rels, left_readers = _materialize(subtree.left)
        right_id, right_rels, right_readers = _materialize(subtree.right)

        join_node.type = "cross join"
        join_node.on = None
        join_node.using = None
        join_node.left_columns = None
        join_node.right_columns = None
        join_node.columns = None
        join_node.left_relation_names = list(left_rels)
        join_node.right_relation_names = list(right_rels)
        join_node.left_readers = list(left_readers)
        join_node.right_readers = list(right_readers)
        join_node.relation_names = [
            join_node.left_relation_names,
            join_node.right_relation_names,
        ]
        accumulated = list(left_rels) + list(right_rels)
        join_node.schemas = _schemas_for(accumulated)
        plan[join_id] = join_node

        plan.add_edge(left_id, join_id, EdgeRole.LEFT)
        plan.add_edge(right_id, join_id, EdgeRole.RIGHT)

        return join_id, accumulated, list(left_readers) + list(right_readers)

    _materialize(tree)


class JoinPlanningStrategy(OptimizationStrategy):
    optimization_technique = "cost"
    provides = ("joins-planned",)

    """Cost-based join enumeration via DPccp.

    Sits before ``CrossJoinFilterPushdownStrategy`` so the pushdown can
    convert each cross-join shell into an inner join with the appropriate
    equi-key predicate.
    """

    def visit(self, node: PlanStep, context: OptimizerContext) -> OptimizerContext:
        return context

    def complete(self, plan: LogicalPlan, context: OptimizerContext) -> LogicalPlan:
        # Outer-join refusal is implicit: _collect_chain_top_down only walks
        # unconverted cross joins, so any outer join naturally bounds the
        # chain. No explicit guard needed.
        chain_tops: List[str] = []
        for nid, node in plan.nodes(True):
            if not _is_unconverted_cross_join(node):
                continue
            parents = list(plan.outgoing_edges(nid))
            if any(_is_unconverted_cross_join(plan[p[1]]) for p in parents):
                continue
            chain_tops.append(nid)

        for top_id in chain_tops:
            # EVERY decline below is recorded. The six ways this strategy can walk
            # away point at six different pieces of work, and a plan that got no
            # join ordering at all is indistinguishable in optimizer_trace from one
            # that was considered and kept ({'changed': False} either way). TPC-H
            # Q21 at SF100 ran with NO join ordering for exactly that reason, and
            # finding out required monkeypatching this method.
            label = f"cost-based join planning ({top_id})"

            chain = _collect_chain_top_down(plan, top_id)
            if len(chain) < 1:
                self.record_decision(
                    label,
                    "declined, no cross-join chain collected below the chain top",
                )
                continue

            leaves = _gather_leaves(plan, chain)
            # Two distinct declines: an UNRECOGNISED chain shape is a gap in
            # _gather_leaves, a chain with one leaf is nothing to order.
            if leaves is None:
                self.record_decision(
                    label,
                    f"declined, chain shape not recognised by _gather_leaves:"
                    f" {len(chain)} join(s) in chain",
                )
                continue
            if len(leaves) < 2:
                self.record_decision(
                    label,
                    f"declined, fewer than 2 leaves to order: {len(leaves)} leaf"
                    f" ({len(chain)} join(s) in chain)",
                )
                continue

            predicates = _collect_predicates_above(plan, top_id)
            if not predicates:
                # NOT benign. _collect_predicates_above stops at nodes it does not
                # walk through, so anything it declines to traverse hides every join
                # predicate from this strategy and DPccp never runs. It DOES now walk
                # through Join parents (the decorrelated EXISTS/NOT EXISTS case that
                # cost Q21 a 1.9x); a decline here means a Project/Aggregate/Subquery
                # boundary, or a genuine cartesian. Named separately so the next such
                # blind spot is visible in telemetry instead of looking like
                # "nothing to do".
                self.record_decision(
                    label,
                    f"declined, no predicates above the chain: {len(leaves)} leaves,"
                    " DPccp did not run",
                )
                continue

            graph, refusal = build_join_graph(plan, leaves, predicates, context.plan_context)
            if graph is None:
                # build_join_graph names WHICH of its three refusals fired — no
                # cross-leaf equi predicate, a leaf with no real row count, or a
                # disconnected graph. Recorded verbatim: collapsing them into one
                # "no usable join graph" line is what made the 8-leaf Postgres Q8
                # decline unreadable without a monkeypatch.
                self.record_decision(
                    label,
                    f"declined, {refusal}: {len(leaves)} leaves,"
                    f" {len(predicates)} predicate(s) above the chain",
                )
                continue

            # No guard around the enumerator: build_join_graph has ALREADY enforced
            # every precondition it can refuse on (>= 1 vertex, connected), so a
            # raise here is an invariant violation, not a shape this strategy may
            # decline. It must fail loudly rather than silently cost nothing.
            tree = enumerate_join_tree(graph)

            # Skip when DPccp picks the same left-deep chain we already have.
            existing_order = [leaf.original_index for leaf in leaves]
            if _tree_is_left_deep_in_leaf_order(tree, existing_order):
                self.record_decision(
                    label,
                    f"kept, enumerator chose the existing left-deep order:"
                    f" {graph.n} vertices, {len(graph.edges)} edge(s)",
                )
                continue

            _apply_join_tree(plan, chain, leaves, tree)
            self.record_decision(
                label,
                f"reordered, enumerator chose a different tree:"
                f" {graph.n} vertices, {len(graph.edges)} edge(s)",
            )

        return plan

    def should_i_run(self, plan: LogicalPlan) -> bool:
        if not features.enable_dpccp_join_planning:
            return False
        for _nid, node in plan.steps_of((LogicalPlanStepType.Join,)):
            if _is_unconverted_cross_join(node):
                return True
        return False
