# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Optimization Rule - Decorrelate Subquery

Type: Correctness (the engine has no subquery operator: every subquery form in a
      predicate or SELECT list must become a join here, or the query fails to
      compile — never silently wrong)
Goal: Turn scalar, EXISTS and IN subqueries into joins, on the BOUND plan

Order:
    After:  ScalarSubqueryFold (position 1): a subquery it answered from the
            manifest is a literal by now; everything else reaches here untouched.
    Before: every strategy that reasons about joins or moves predicates
            (JoinConditionHoist, JoinKeyMaterialization, JoinPlanning,
            PredicatePushdown, SemiJoinPushdown, SemiJoinReducer, JoinAlgorithm):
            it mints joins and moves predicates across them.

Rewrite (the complete set, with the conditions on each, is in the detail below):
    WHERE outer.c < (SELECT AGG(x) FROM T WHERE T.k = outer.k)
    ->  INNER JOIN (SELECT k, AGG(x) FROM T GROUP BY k) ON outer.k = T.k
        WHERE outer.c < AGG(x)

    WHERE (SELECT COUNT(*) FROM T WHERE T.k = outer.k) = 0
    ->  LEFT OUTER JOIN (SELECT k, COUNT(*) FROM T GROUP BY k) ON outer.k = T.k
        WHERE CASE WHEN T.k IS NULL THEN 0 ELSE COUNT(*) END = 0

    WHERE EXISTS (SELECT 1 FROM T WHERE T.k = outer.k)
    ->  LEFT SEMI JOIN T ON outer.k = T.k          (NOT EXISTS -> LEFT ANTI JOIN)

    WHERE x IN (SELECT y FROM T)
    ->  LEFT SEMI JOIN T ON x = T.y                (NOT IN -> LEFT ANTI NULL-AWARE JOIN)

    SELECT ..., EXISTS (SELECT 1 FROM T WHERE T.k = outer.k) ...
    ->  outer LEFT EXISTENCE JOIN T ON outer.k = T.k, emitting the BOOL column

The join is INNER only when the predicate above provably rejects the value an outer
row with NO matching group must receive (`_unmatched_row_is_dropped`): the INNER join
drops that row, and so would SQL. That value is the aggregate's empty-input value
(`_empty_set_value`): 0 for COUNT, NULL for every other aggregate, taken through the
subquery's own expression and HAVING. Anything the analysis cannot prove keeps every
outer row instead:

    WHERE (SELECT COUNT(*) FROM T WHERE T.k = outer.k) = 0
->  LEFT OUTER JOIN (SELECT k, COUNT(*) FROM T GROUP BY k) ON outer.k = T.k
    WHERE CASE WHEN T.k IS NULL THEN 0 ELSE COUNT(*) END = 0

The CASE tests the inner KEY rather than COALESCE-ing the value, so a matched group
whose value is legitimately NULL stays NULL. It is only needed where the empty-set
value is not NULL; the LEFT join's own NULL is the answer otherwise. A correlation
that reaches a scope further out cannot be preserved across the ancestor join, so
that combination is refused.

This runs on the BOUND plan, which is what makes it correct rather than
heuristic. The binder resolves every name in the subquery against the
subquery's own scope first and the enclosing query second, tagging the latter
`is_outer_reference` (see binder.bind_correlated_subquery). So a correlation
predicate is identified by a fact — "exactly one side resolved to the outer
scope" — instead of by guessing from whether the query author happened to
write a table qualifier.

That is the whole reason this lives here and not in the plan rewriter. The
pre-bind rewriter had to infer orientation from syntax, which is undecidable
for canonical TPC-H Q17/Q20 (`WHERE l_partkey = p_partkey` — both sides bare,
no lexical signal at all).

Because the subquery's plan is already bound, its output columns carry real
schema columns and identities, so the decorrelated relation can simply be
joined to: no schema has to be synthesized and no re-binding is needed.

An UNCORRELATED scalar subquery is the same rewrite with no keys: it is one value
attached to every outer row, i.e. a cross join. "One value" is enforced, never
assumed: cross-joining a many-row result would multiply the outer rows instead of
raising SQL's "more than one row returned by a subquery", and an empty result
would drop every outer row where SQL says the subquery IS NULL. Unless the plan
proves EXACTLY one row statically (`_emits_exactly_one_row`: an ungrouped
aggregate under nothing but Projects), `_guard_scalar_cardinality` appends a
ScalarSubqueryGuard step at the subquery's exit and the ENGINE enforces the
semantics at the materialization boundary (native_scalar_guard.hpp): >1 row is
the SQL-standard cardinality violation raised as DataError, 0 rows yields one
NULL, 1 row passes through.

The runtime guard is what admits shapes whose single-row property is a fact
about the DATA rather than the plan — TPC-DS Q06/Q54 (`SELECT DISTINCT
d_month_seq FROM date_dim WHERE d_year = 2001 AND d_moy = 1`: the equality pins
`d_year`/`d_moy`, not the selected column, so one row needs a functional
dependency nothing declares) and Q58 (`SELECT d_week_seq FROM date_dim WHERE
d_date = DATE '2000-01-03'`: provable only if `d_date` were a declared unique
key). Widening the STATIC proof to accept these was rejected on principle: it
would trade an enforced property for a silent wrong answer the day the data
coincidence stops holding. The guard checks, the proof proves; neither lies.

NOT handled here (each raises, never silently wrong):
  - correlations that are not equalities

EXISTS is the same rewrite with a different join:

    WHERE EXISTS (SELECT 1 FROM T WHERE T.k = outer.k)
->  LEFT SEMI JOIN T ON outer.k = T.k        (NOT EXISTS -> LEFT ANTI JOIN)

It is a boolean test rather than a value, so nothing is substituted into the
predicate — the existence test IS the join, and the EXISTS node is removed. A
correlated NON-equality (`AND T.a <> outer.a`, canonical TPC-H Q21) cannot be a
join key and cannot be a post-join filter either, because SEMI/ANTI have already
collapsed the row to existence by then; it rides on the join as `residual` and is
evaluated per candidate pair inside the probe (SemiAntiProbeOperator).

`IN` is EXISTS with one more key — the membership test pairs the outer expression
with the subquery's single output column:

    WHERE x IN (SELECT y FROM T)
->  LEFT SEMI JOIN T ON x = T.y     (NOT IN -> LEFT ANTI NULL-AWARE JOIN)

`NOT IN` is null-aware and `NOT EXISTS` is not: `x NOT IN (SELECT y ...)` yields
nothing when any y is NULL, because `x <> NULL` is unknown rather than true. That
lives in the join TYPE, so it must not be "simplified" to a plain anti join.

Because a correlation simply contributes further keys, correlated `IN (SELECT ...)`
works here; the pre-bind rewrite it replaced had no correlation support at all.

A SELECT-list EXISTS / IN is the same existence test EMITTED rather than applied:

    SELECT ..., EXISTS (SELECT 1 FROM T WHERE T.k = outer.k) ...
->  outer LEFT EXISTENCE JOIN T ON outer.k = T.k
    SELECT ..., <the BOOL column the join emits> ...

A WHERE-clause verdict decides whether the row survives; a SELECT-list verdict is
a VALUE, so every outer row survives carrying its own answer. The engine expresses
that directly — SemiAntiProbeOperator already computes exactly this boolean per
probe row, so "left existence" is the same operator emitting it instead of
filtering on it (`emit_existence`, native_join2.hpp). The flag is emitted under the
EXISTS node's OWN bound identity, so the substitution is a plain reference and
anything above that named the expression keeps resolving.

Because the residual rides the same probe, a correlated NON-equality works here
too, unlike the LEFT JOIN + COUNT lowering `_materialize_boolean_value` uses for a
WHERE-clause EXISTS buried under OR/NOT (which refuses both residuals and NOT IN;
it predates the existence join and could now be built on it).

Scope note: this owns EVERY subquery form that appears in a predicate — scalar,
EXISTS, IN — and every one that appears in a SELECT list. The plan rewriter is now
purely syntactic (set operations, window rewrites) and no longer touches
subqueries.

SKIP-LEVEL correlations — a subquery nested two levels deep referencing its
GRANDPARENT scope — cannot be keys of the join built here, because the
grandparent's relation is on neither leg. They are bound on the ancestor join
that owns the relation instead (Neumann BTW2025's `Γ_{A ∪ A(D)}` rule, driven
as a walk UP the materialised plan rather than the paper's parent-pointer
recursion, because decorrelation runs outside-in and the ancestor already
exists as a node):
  - scalar: `_defer_correlation_to_ancestor` — grouping/projections on the path
    are widened by the carried column, the equality lands on the ancestor.
  - EXISTS/IN: this join is converted SEMI→INNER so the carried column can flow
    (SEMI emits left-side columns only); sound because existence absorbs the
    multiplicity (`EXISTS(o: P ∧ EXISTS(l: Q)) ≡ EXISTS((o,l): P ∧ Q)`), so it
    is only done when `_defer_existence_to_ancestor` verifies the ancestor is a
    SEMI/ANTI join with nothing multiplicity-sensitive between.

Known gaps (raise, never silently wrong):
  - UNCORRELATED `EXISTS` in a PREDICATE. Unlike the scalar case it cannot become
    a cross join — the answer is "any row at all", a zero-key semi/anti join, and
    the engine's join compiler admits zero-key only for CROSS and nested_loop. In
    the SELECT list the same shape IS supported, by a different lowering that a
    predicate cannot use: `COUNT(*) > 0` cross joined on
    (`_project_uncorrelated_exists`), which needs no key and no cardinality guard.
  - A CORRELATED `IN` in the SELECT list. Its flag is THREE-valued and the
    interaction of those NULL rules with correlation keys — an existence test, not
    a membership test — is not worked out. Uncorrelated `IN`/`NOT IN` is supported,
    three-valued flag and all.
  - An EXPRESSION on the left of `IN` (`x + 0 IN (...)`): join conditions are
    restricted to column comparisons.
  - Skip-level correlation inside NOT EXISTS / NOT IN (the inner negation blocks
    the SEMI→INNER conversion), combined with a correlated non-equality, or with
    an aggregate between it and the enclosing existence test.
  - A CORRELATED SCALAR subquery in the SELECT LIST. (The EXISTS/IN case is
    supported — see above; this is the one that produces a VALUE from the
    subquery rather than a verdict about it.) `_decorrelate_projection`
    handles the uncorrelated case (TPC-DS Q09: a SELECT list of CASE
    expressions, each branch its own uncorrelated scalar subquery) with the
    identical cross-join rewrite `_decorrelate` builds for the WHERE-clause
    case, since an uncorrelated subquery has no join key either way. A
    correlated one is NOT the same rewrite, though, and is refused, cleanly,
    rather than reusing the wrong join type: a WHERE-clause scalar subquery
    joins INNER when the predicate rejects the empty-group value, so dropping
    the row is correct — but a SELECT-list scalar subquery is a VALUE per
    outer row, so an outer row with no match must survive carrying NULL,
    which needs a LEFT OUTER join to the same grouped relation. The
    ORDER BY ... LIMIT 1 form would additionally need the
    `_rewrite_order_limit_to_row_number` rewrite (ROW_NUMBER() OVER
    (PARTITION BY correlation keys ORDER BY sort spec), filter rn = 1) already
    used for WHERE-clause subqueries — same rewrite, different join type on
    top. The one-row guarantee would still have to hold per partition, or the
    LEFT join multiplies outer rows instead of raising "more than one row
    returned".
The first two predate this strategy.
"""

from opteryx.compiled.planner.column_table import ExpressionColumn
from opteryx.compiled.planner.plan_graph import EdgeRole
from opteryx.exceptions import InvalidInternalStateError, UnsupportedSyntaxError
from opteryx.expression import NodeType, binary_operands, get_all_nodes_of_type
from opteryx.expression.formatter import format_expression
from opteryx.models import LogicalColumn
from opteryx.models import QueryTelemetry
from opteryx.models import is_expression
from opteryx.planner import build_literal_node
from opteryx.planner.binder.join_helpers import extract_join_fields
from opteryx.planner.binder.join_helpers import hoistable_operand_leg
from opteryx.planner.logical_planner import LogicalPlan, PlanStep, LogicalPlanStepType
from opteryx.planner.optimizer.strategies.join_key_materialization import (
    materialize_operand_as_column,
)
from opteryx.planner.optimizer.strategies.optimization_strategy import (
    FILTER_REFERENCED_NODE_TYPES,
    OptimizationStrategy,
    OptimizerContext,
)
from opteryx.planner.optimizer.strategies.constant_folding import fold_constants
from opteryx.types import logical_type as _lt
from opteryx.types.schema import RelationSchema
from opteryx.utils import random_string
from opteryx.compiled.structures.expressions import And
from opteryx.compiled.structures.expressions import Or
from opteryx.compiled.structures.expressions import UnaryOperator
from opteryx.compiled.structures.expressions import Wildcard
from opteryx.compiled.structures.expressions import Case
from opteryx.compiled.structures.expressions import Comparison
from opteryx.compiled.structures.expressions import Literal
from opteryx.compiled.structures.expressions import Aggregator
from opteryx.compiled.structures.expressions import rewrite_children
from opteryx.compiled.structures.plan_steps import steps_with
from opteryx.compiled.structures.plan_steps import AggregateAndGroupStep
from opteryx.compiled.structures.plan_steps import AggregateStep
from opteryx.compiled.structures.plan_steps import JoinStep
from opteryx.compiled.structures.plan_steps import ProjectStep
from opteryx.compiled.structures.plan_steps import ScalarSubqueryGuardStep
from opteryx.compiled.structures.plan_steps import WindowStep


def _is_exists(node) -> bool:
    """EXISTS / NOT EXISTS — `negated` distinguishes them."""
    return (
        node is not None
        and node.node_type == NodeType.UNARY_OPERATOR
        and node.value == "Exists"
    )


def _is_in_subquery(node) -> bool:
    """`x IN (SELECT ...)` / `NOT IN`."""
    return (
        node is not None
        and node.node_type == NodeType.COMPARISON_OPERATOR
        and node.value == "InSubQuery"
    )


def _find_exists(condition, into_aggregates: bool = True):
    """Locate the first EXISTS node, as (node, replace_fn)."""
    return _find(condition, _is_exists, into_aggregates)


def _find_in(condition, into_aggregates: bool = True):
    """Locate the first IN-subquery node, as (node, replace_fn)."""
    return _find(condition, _is_in_subquery, into_aggregates)


def _find_subquery(condition, into_aggregates: bool = True):
    """
    Locate the first SCALAR subquery node, as (node, replace_fn).

    EXISTS and IN also wrap a SUBQUERY node, but those are not scalar — they are
    a boolean test, not a value. Descending into them would treat the same node
    as both, so they are skipped here and matched by `_find_exists` instead.
    """
    return _find(condition, lambda n: n.node_type == NodeType.SUBQUERY, into_aggregates)


# The finders a FILTER's condition is searched with. A filter never searches inside
# an aggregate: see `_find`'s `into_aggregates`.
def _filter_find_exists(condition):
    return _find_exists(condition, into_aggregates=False)


def _filter_find_in(condition):
    return _find_in(condition, into_aggregates=False)


def _filter_find_subquery(condition):
    return _find_subquery(condition, into_aggregates=False)


def _find(condition, predicate, into_aggregates: bool = True):
    """
    First node satisfying `predicate`, with a callable that replaces it in place.

    Returns (node, replace_fn) or (None, None). `replace_fn(new)` returns the new
    root of the expression, which matters when the match IS the root.

    `into_aggregates=False` stops at an AGGREGATOR. That is how a FILTER searches:
    a subquery inside an aggregate is an input TO the aggregate, computed by the
    Aggregate step below, and HAVING's aggregate is the SAME object as that step's
    (the binder shares it). Claiming it from the HAVING filter put the join ABOVE
    the Aggregate, which then read a value produced above it - `HAVING SUM(CASE
    WHEN x > (SELECT AVG(x) ...) ...) > 1` died with "the stream does not carry".
    Left alone, the Aggregate step's own rewrite (`_SUBQUERY_BEARING_ATTRS`)
    replaces it in the shared node, which the filter then sees.
    """
    if condition is None:
        return None, None

    if predicate(condition):
        return condition, lambda new: new

    if not into_aggregates and condition.node_type == NodeType.AGGREGATOR:
        return None, None

    # An EXISTS/IN node owns the subquery beneath it; never look inside one while
    # searching for something else.
    if _is_exists(condition) or _is_in_subquery(condition):
        return None, None

    # `x = ANY (SELECT ...)` / `x > ALL (SELECT ...)`: the subquery is a SET here,
    # not a value, so the scalar rewrite must not claim it — treating it as a
    # scalar makes an EMPTY subquery yield NULL where ALL's answer is TRUE, a
    # silent wrong answer, not a slower one. Refused here, while the cause is
    # legible, rather than letting the SUBQUERY node ride through unresolved.
    # (`x = ANY (array_column)` never reaches this: its operand is not SUBQUERY.)
    if (
        condition.node_type == NodeType.COMPARISON_OPERATOR
        and isinstance(condition.value, str)
        and (condition.value.startswith("AnyOp") or condition.value.startswith("AllOp"))
        and any(operand.node_type == NodeType.SUBQUERY for operand in condition.children())
    ):
        raise UnsupportedSyntaxError(
            "**ANY**/**ALL** over a subquery is not supported. For `= ANY` use "
            "**IN** (SELECT ...); for other comparisons compare against an "
            "aggregate of the subquery instead."
        )

    for child in condition.children():
        found, replace_child = _find(child, predicate, into_aggregates)
        if found is not None:

            def _replace(new, _c=condition, _child=child, _rc=replace_child):
                replacement = _rc(new)
                return rewrite_children(
                    _c, lambda c: replacement if c is _child else c, share=True
                )

            return found, _replace

    return None, None


def _consumable(embedded_plan: LogicalPlan) -> LogicalPlan:
    """A copy of a subquery's embedded plan for this rewrite to consume.

    Decorrelation takes the embedded plan apart - lifts its correlations out of its
    filters, widens its aggregate, and grafts it into the outer plan. Doing that to
    the plan the SUBQUERY node carries left every other holder of that node with a
    plan that had already been consumed. `Graph.copy` deep-copies the steps while
    keeping their node ids, the same copy CTE and view expansion use; only graph
    structure is read from it here, so the instance attributes it does not carry
    are not needed.
    """
    return embedded_plan.copy()


def _replace_every(root, target, make_replacement):
    """`root` with EVERY position holding `target` (by identity) replaced.

    `_find` hands back a replacer for the FIRST position only, which is enough
    while each SUBQUERY node appears once. It does not always: `a IS [NOT] DISTINCT
    FROM b` expands to null tests plus a comparison and reuses its operand node in
    all three (logical_planner_builders.distinct_from), so a scalar-subquery operand
    is ONE node in three places. Replacing only the first left two positions
    holding a subquery whose embedded plan this rewrite had already consumed, and
    the next pass decorrelated it AGAIN - "A scalar subquery must return exactly one
    column, this one returns 2". Every position gets its own replacement node.

    A position can also hold a COPY of the subquery rather than the object itself.
    The binder's `post_bind` (compiled/planner/binder_core.pyx) swaps each repeat of an already
    bound calculated expression for a `.copy()` of the first one, and `Node.copy`
    deep-copies the embedded plan WITH ITS NODE IDS. Decorrelating that copy as a
    second subquery grafted a second plan whose nids collide with the first - one
    inner subtree with two Join consumers, which the optimizer's walk visits twice
    (`RedundantOperationsStrategy` then died on `None.alias`). A copy shares its
    `origin_id`, so a SUBQUERY node carrying the target's origin is the same written
    subquery; it is replaced by the same value, and its duplicate plan is dropped.

    Expressions are immutable once bound, so every parent on a path to a target is
    rebuilt (copy-on-write) and a subtree reached twice is rebuilt once.
    """

    def _is_target(node):
        return node is target or (
            is_expression(node)
            and node.node_type == NodeType.SUBQUERY
            and node.origin_id == target.origin_id
        )

    rebuilt: dict = {}

    def _rewrite(node):
        if _is_target(node):
            return make_replacement()
        if not is_expression(node) or node.node_type == NodeType.SUBQUERY:
            return node  # a different subquery's plan is not this rewrite's to touch
        done = rebuilt.get(id(node))
        if done is None:
            done = rewrite_children(node, _rewrite, share=True)
            rebuilt[id(node)] = done
        return done

    return _rewrite(root)


def _key_relation(key):
    """The relation a correlation key's column comes from; None for a key that is
    an expression, which names no relation."""
    if key.node_type == NodeType.IDENTIFIER:
        return key.source
    return None


def _source_column_or_expression(node) -> str:
    """How a refusal names a correlation key: its column, or the expression."""
    if node.node_type == NodeType.IDENTIFIER:
        return node.source_column
    return format_expression(node)


def _is_outer(node) -> bool:
    """A column reference that resolved to an ENCLOSING query's scope."""
    return bool(
        node is not None and node.node_type == NodeType.IDENTIFIER and node.is_outer_reference
    )


def _unwrap(node):
    """
    Strip NESTED wrappers.

    Parentheses survive into the expression tree as NESTED nodes, so a predicate
    the user bracketed looks structurally different from the identical unbracketed
    one. Every structural match here has to see through them — BI tools bracket
    heavily, and medicare1's correlations arrive as `((a = b) OR (a IS NULL AND
    b IS NULL))`, NESTED at all three levels.
    """
    while node is not None and node.node_type == NodeType.NESTED:
        node = node.centre
    return node


def _column_identity(node):
    if node is None:
        return None
    schema_column = node.schema_column
    return schema_column.identity if schema_column is not None else None


def _match_null_safe_eq(condition):
    """
    Recognise a null-safe equality spelled as an OR, and return its `Eq` part.

        (a = b) OR (a IS NULL AND b IS NULL)

    This is how Tableau (and several BI tools) emit `IS NOT DISTINCT FROM`, and it
    is the shape every correlated EXISTS in the medicare1 benchmark uses. Without
    this it reads as a bare OR, no correlation is found, and the query is rejected.

    Only matched when both branches name the SAME pair of columns, so an unrelated
    disjunction is never mistaken for one.

    The returned `Eq` alone is NOT the predicate: it only keys a join that compares
    NULL equal to NULL (see `_null_safe_correlations`).
    """
    condition = _unwrap(condition)
    if condition is None or condition.node_type != NodeType.OR:
        return None

    or_left, or_right = binary_operands(condition)
    equality, null_test = _unwrap(or_left), _unwrap(or_right)
    if equality is None or null_test is None:
        return None
    if equality.node_type != NodeType.COMPARISON_OPERATOR or equality.value != "Eq":
        equality, null_test = null_test, equality
    if equality.node_type != NodeType.COMPARISON_OPERATOR or equality.value != "Eq":
        return None
    if null_test.node_type != NodeType.AND:
        return None

    def _is_null_check(node):
        return (
            node is not None
            and node.node_type == NodeType.UNARY_OPERATOR
            and node.value == "IsNull"
        )

    left_null, right_null = _unwrap(null_test.left), _unwrap(null_test.right)
    if not (_is_null_check(left_null) and _is_null_check(right_null)):
        return None

    def _operand(node):
        operand = node.centre
        if operand is None:
            parameters = node.parameters or []
            operand = parameters[0] if parameters else None
        return _unwrap(operand)

    equality_columns = {_column_identity(equality.left), _column_identity(equality.right)}
    null_columns = {_column_identity(_operand(left_null)), _column_identity(_operand(right_null))}
    if None in equality_columns or equality_columns != null_columns:
        return None

    return equality


def _null_safe_correlations(condition):
    """
    The `Eq` parts when `condition` is nothing but null-safe correlations, else None.

    Only then can they be join keys: the not-distinct join modes apply NULL = NULL to
    EVERY key, so one ordinary equality beside them keeps them on the residual.
    """
    condition = _unwrap(condition)
    if condition is None:
        return None
    if condition.node_type == NodeType.AND:
        and_left, and_right = binary_operands(condition)
        left, right = _null_safe_correlations(and_left), _null_safe_correlations(and_right)
        return None if left is None or right is None else left + right
    equality = _match_null_safe_eq(condition)
    if equality is None or _is_outer(equality.left) == _is_outer(equality.right):
        return None
    return [equality]


def _split_correlations(condition):
    """
    Split a conjunction into (correlations, remaining).

    A correlation is an equality with exactly one side resolved to the enclosing
    scope. Everything else stays inside the subquery.
    """
    condition = _unwrap(condition)
    if condition is None:
        return [], None

    if condition.node_type == NodeType.AND:
        and_left, and_right = binary_operands(condition)
        left_corr, left_rest = _split_correlations(_unwrap(and_left))
        right_corr, right_rest = _split_correlations(_unwrap(and_right))
        if left_rest is None:
            remaining = right_rest
        elif right_rest is None:
            remaining = left_rest
        else:
            remaining = And(do_not_create_column=True, arena=condition.arena)
            remaining.left = left_rest
            remaining.right = right_rest
        return left_corr + right_corr, remaining

    if condition.node_type == NodeType.COMPARISON_OPERATOR and condition.value == "Eq":
        eq_left, eq_right = binary_operands(condition)
        if _is_outer(eq_left) != _is_outer(eq_right):
            return [condition], None

    if condition.node_type == NodeType.OR:
        factored = _factor_common_or_correlation(condition)
        if factored is not None:
            return factored

    return [], condition


def _flatten_or(condition):
    """Flatten a left/right-nested OR chain into its individual branches."""
    condition = _unwrap(condition)
    if condition is not None and condition.node_type == NodeType.OR:
        or_left, or_right = binary_operands(condition)
        return _flatten_or(or_left) + _flatten_or(or_right)
    return [condition]


def _correlation_key(node):
    """
    `(outer_identity, inner_identity)` for an equality correlation node, or None
    if either side has no schema identity to compare (e.g. a computed
    expression) — such a correlation can never be proven common to another
    branch, so callers must treat None as "cannot factor".
    """
    eq_left, eq_right = binary_operands(node)
    outer, inner = (eq_left, eq_right) if _is_outer(eq_left) else (eq_right, eq_left)
    outer_id, inner_id = _column_identity(outer), _column_identity(inner)
    if outer_id is None or inner_id is None:
        return None
    return (outer_id, inner_id)


def _factor_common_or_correlation(condition):
    """
    Factor an equality correlation common to every branch of a top-level OR out
    of the OR: `(k = outer.k AND X) OR (k = outer.k AND Y)` is the same
    predicate as `k = outer.k AND (X OR Y)`, and only the second form is
    reachable by the top-down AND walk `_split_correlations` otherwise does —
    a bare OR falls straight to its final `return [], condition`.

    TPC-DS Q41 correlates exactly this way: the same `i_manufact =
    i1.i_manufact` equality is ANDed into both arms of a top-level OR alongside
    unrelated local filters. Without this, the OR hides the correlation and the
    subquery is rejected as a "non-equality correlation" even though every
    occurrence of the outer column sits inside a plain equality.

    Returns (correlations, remaining) — the same shape `_split_correlations`
    returns — or None when no correlation is common to every branch, so the
    caller falls through to its existing behaviour (the OR is left as `remaining`,
    and rejected downstream if it still touches the outer scope).

    A correlation unique to one branch is never lifted: doing so would change
    which rows the OTHER branches match (they no longer depend on it at all),
    so it is left inside its own branch instead — and stays a residual
    non-equality correlation if that branch cannot resolve it another way.
    """
    branches = _flatten_or(condition)
    if len(branches) < 2:
        return None

    per_branch = [_split_correlations(branch) for branch in branches]
    if any(not corr for corr, _rest in per_branch):
        return None

    keyed_branches = []
    for corr, rest in per_branch:
        keyed = {}
        for node in corr:
            key = _correlation_key(node)
            if key is None:
                return None
            keyed[key] = node
        keyed_branches.append((keyed, rest))

    common_keys = set(keyed_branches[0][0])
    for keyed, _rest in keyed_branches[1:]:
        common_keys &= keyed.keys()
    if not common_keys:
        return None

    common = [keyed_branches[0][0][key] for key in common_keys]

    new_branches = []
    for keyed, rest in keyed_branches:
        branch_condition = rest
        for key, node in keyed.items():
            if key in common_keys:
                continue
            if branch_condition is None:
                branch_condition = node
            else:
                joined = And(do_not_create_column=True, arena=condition.arena)
                joined.left = node
                joined.right = branch_condition
                branch_condition = joined
        if branch_condition is None:
            # The branch was ENTIRELY the common correlation — lifting it out
            # would make this arm of the OR (and so the whole OR) vacuously
            # true, which is not what the written predicate means. Decline
            # rather than guess.
            return None
        new_branches.append(branch_condition)

    remaining = new_branches[0]
    for branch in new_branches[1:]:
        joined = Or(do_not_create_column=True, arena=condition.arena)
        joined.left = remaining
        joined.right = branch
        remaining = joined

    return common, remaining


def _find_outer_reference(node):
    """The first still-correlated column reference under `node`, or None."""
    if node is None:
        return None
    if _is_outer(node):
        return node
    for child in node.children():
        found = _find_outer_reference(child)
        if found is not None:
            return found
    return None


def _split_outer_referencing(condition):
    """
    Split a conjunction into (correlated, local).

    `correlated` is the conjunction of conjuncts that reference the enclosing
    scope; `local` is the conjunction of those that do not. Either may be None.

    A conjunct that reads only the subquery's own columns filters the inner
    relation and belongs INSIDE it, where predicate pushdown can reach the scan.
    Only what still points outwards has to ride on the join as a residual,
    because SEMI/ANTI evaluate it per candidate pair.
    """
    condition = _unwrap(condition)
    if condition is None:
        return None, None

    if condition.node_type == NodeType.AND:
        and_left, and_right = binary_operands(condition)
        left_corr, left_local = _split_outer_referencing(_unwrap(and_left))
        right_corr, right_local = _split_outer_referencing(_unwrap(and_right))

        def _conjoin(left, right):
            if left is None:
                return right
            if right is None:
                return left
            joined = And(do_not_create_column=True, arena=left.arena)
            joined.left = left
            joined.right = right
            return joined

        return _conjoin(left_corr, right_corr), _conjoin(left_local, right_local)

    if _find_outer_reference(condition) is None:
        return None, condition
    return condition, None


def _aggregate_node(plan: LogicalPlan):
    for nid, node in plan.nodes(True):
        if node.node_type in (
            LogicalPlanStepType.Aggregate,
            LogicalPlanStepType.AggregateAndGroup,
        ):
            return nid, node
    return None, None


def _emits_exactly_one_row(inner_plan: LogicalPlan) -> bool:
    """
    Does the subquery's plan prove — statically, from structure alone — that it
    emits EXACTLY one row? Only then can the ScalarSubqueryGuard be omitted.

    One shape qualifies: an ungrouped Aggregate at the plan's exit, seen through
    Project nodes only. An ungrouped aggregate yields exactly one row even over
    zero input, and a Project reshapes columns without touching row count.
    Anything else between the aggregate and the exit — a HAVING Filter, a LIMIT,
    a DISTINCT — can drop that row, and "exactly one" degrades to "at most one":
    the zero-row case must then yield NULL (SQL's answer for an empty scalar
    subquery), which is the guard's other job. Note this is deliberately about
    the path ABOVE the aggregate; the old at-most-one proofs (pinned GROUP BY
    keys, LIMIT 1) are not exactly-one and so still take the guard — cross-
    joining their empty result would silently DROP every outer row where SQL
    says the subquery IS NULL (visible on `WHERE (subq) IS NULL`).
    """
    nid = inner_plan.exit_point()
    while True:
        node = inner_plan[nid]
        if node.node_type == LogicalPlanStepType.Aggregate:
            return True
        if node.node_type != LogicalPlanStepType.Project:
            return False
        providers = [provider for provider, _t, _r in inner_plan.ingoing_edges(nid)]
        if len(providers) != 1:
            return False
        nid = providers[0]


def _guard_scalar_cardinality(inner_plan: LogicalPlan, telemetry) -> None:
    """
    Cap an uncorrelated scalar subquery to SQL's scalar semantics at RUNTIME:
    append a ScalarSubqueryGuard step at the plan's exit. The engine enforces it
    at the subquery's materialization boundary (native_scalar_guard.hpp) — more
    than one row raises the SQL-standard "more than one row returned by a
    subquery used as an expression" as a DataError; zero rows yields the NULL a
    scalar subquery is defined to be; exactly one row passes through untouched.

    Skipped only for the shape that needs neither half (`_emits_exactly_one_row`).
    Everything else takes the guard, INCLUDING statically at-most-one shapes
    (pinned GROUP BY, LIMIT 1) — for those the >1 check can never fire, but the
    zero-row NULL is load-bearing (see `_emits_exactly_one_row`). The guard is
    what lets DISTINCT and bare-projection subqueries (TPC-DS Q06/Q54/Q58) run
    at all: their single-row property is a fact about the DATA (an undeclared
    functional dependency), not the plan, so it can only ever be checked, never
    proven — checking it honestly at runtime is the SQL-mandated behaviour,
    where widening the static proof would instead multiply outer rows silently
    the day the coincidence stops holding.
    """
    if _emits_exactly_one_row(inner_plan):
        return
    exit_nid = inner_plan.exit_point()
    guard = ScalarSubqueryGuardStep()
    guard_nid = inner_plan.add_node(guard)
    inner_plan.add_edge(exit_nid, guard_nid)
    telemetry.optimization_scalar_subquery_guard += 1


def _is_restricted(plan: LogicalPlan) -> bool:
    """
    Is this subtree provably NARROWER than the relations it reads?

    The reducer's whole value is that the outer leg emits FEWER keys than the inner
    relation holds. With nothing narrowing it the key set is the full domain and the
    reducer is pure added cost — a scan, a hash build and a probe, to eliminate
    nothing.

    ⛔ A CROSS JOIN anywhere disqualifies the leg outright, and that is the load-bearing
    half of this test. This strategy runs FIRST (position 1): JoinPlanning is 15 and
    PredicatePushdown is 16, so at this point a multi-relation FROM is still a chain of
    unrestricted cross joins with every predicate sitting in the Filter node above.
    Copying that as a reducer duplicates a cartesian product to avoid a scan. TPC-H Q21
    is exactly this shape — nation × orders × lineitem × supplier, no predicates below
    the Filter at all — and it reached here with a `left semi` already grafted by an
    earlier round, so "contains a semi join" alone said yes to a cross-join tree.

    The restriction therefore has to be STRUCTURAL (a filter already below the join, or
    an existence test), because no statistics exist yet to measure a cost with.
    """
    narrowed = False
    for _nid, node in plan.nodes(True):
        if node.node_type == LogicalPlanStepType.Join:
            if node.type == "cross join":
                return False
            if node.type in ("left semi", "left anti", "right semi", "right anti"):
                narrowed = True
        elif node.node_type == LogicalPlanStepType.Filter:
            narrowed = True
    return narrowed


def _graft_key_reducer(
    plan: LogicalPlan, filter_nid, inner_plan, local_pairs, target_nid, *, plan_context
) -> bool:
    """
    Restrict a decorrelated subquery's input to keys the outer query can consume.

    Decorrelation WIDENS a correlated subquery. The original is evaluated once per
    outer binding, so it only ever sees keys the outer query holds; the rewrite reads
    the whole inner relation instead and lets the join above throw the excess away.
    On TPC-H Q20 that is 5,441,669 groups built to serve 58,782; on Q21 it is two full
    60M-row scans of `lineitem` hashed to answer EXISTS over 698,530 orderkeys.

    This grafts a SEMI join below `target_nid` against a fresh copy of the outer leg,
    so only reachable keys survive. The copy is what makes it possible: the outer leg
    is consumed by the join above and plans here are trees, not DAGs, so there is
    nothing to share.

    Sound for every join type this is called for. The reducer keeps exactly the inner
    rows whose key appears on the outer side, and an inner row whose key appears on
    neither side can match no outer row — so it can change no SEMI result, no ANTI
    result and no group the join above reads. It is a NECESSARY condition only; the
    join above still does the exact matching, including any residual.

    Returns True if a reducer was grafted.
    """
    from opteryx.planner.relation_resolver import copy_sub_plan
    from opteryx.planner.relation_resolver import rename_relations
    from opteryx.planner.relation_resolver import subplan_rooted_at

    providers = list(inner_plan.ingoing_edges(target_nid))
    if len(providers) != 1:
        return False

    outer_roots = [provider for provider, _t, _r in plan.ingoing_edges(filter_nid)]
    if len(outer_roots) != 1:
        return False

    outer_subplan = subplan_rooted_at(plan, outer_roots[0])
    if not _is_restricted(outer_subplan):
        return False

    # Fresh node ids AND fresh relation aliases/uuids. Without the rename both copies
    # claim the same relation names, and the join above — whose legs are resolved BY
    # NAME — can no longer tell which side a key belongs to.
    reducer_source = copy_sub_plan(outer_subplan)
    scans_before = {
        nid: node.alias
        for nid, node in reducer_source.nodes(True)
        if node.node_type in (LogicalPlanStepType.Scan, LogicalPlanStepType.FunctionDataset)
        and node.alias
    }
    rename_relations(reducer_source, plan_context=plan_context)
    alias_map = {
        old: reducer_source[nid].alias for nid, old in scans_before.items()
    }

    # Node ids survive the rename, so the pre/post alias pairing above is exact.
    # Column IDENTITIES are deliberately NOT re-minted: they are what lets the
    # copied key be located, and a LEFT SEMI join emits its LEFT side only, so no
    # copied column is ever visible above this join to collide with its original.
    on_condition = None
    join_columns: list = []
    for inner_key, outer_key in local_pairs:
        copied_key = _local_copy(outer_key)
        copied_key.source = alias_map.get(outer_key.source, outer_key.source)
        equals = Comparison(
            value="Eq", do_not_create_column=True, 
        arena=plan_context.expressions)
        equals.left = _local_copy(inner_key)
        equals.right = copied_key
        join_columns.extend((_local_copy(inner_key), copied_key))
        if on_condition is None:
            on_condition = equals
        else:
            conjunction = And(do_not_create_column=True, arena=plan_context.expressions)
            conjunction.left = on_condition
            conjunction.right = equals
            on_condition = conjunction

    if on_condition is None:
        return False

    left_relations, left_schemas = _collect_relations(inner_plan, providers[0][0])
    reducer_exit = reducer_source.exit_point()
    inner_plan.absorb(reducer_source)
    right_relations, right_schemas = _collect_relations(inner_plan, reducer_exit)

    reducer = JoinStep()
    reducer.type = "left semi"
    # A key reducer never changes an answer (see above); the stamp is what lets the
    # groupjoin rewrite drop it when it fuses the aggregate it protects.
    reducer.key_reducer = True
    reducer.on = on_condition
    reducer.using = None
    reducer.columns = join_columns
    reducer.left_relation_names = sorted(left_relations)
    reducer.right_relation_names = sorted(right_relations)
    reducer.all_relations = left_relations | right_relations
    reducer.schemas = {**left_schemas, **right_schemas}
    reducer.left_columns, reducer.right_columns, _unkeyed = extract_join_fields(
        on_condition, reducer.left_relation_names, reducer.right_relation_names
    )
    # Same guard as the decorrelating joins: a key naming neither leg is the
    # silent-wrong-answer case, not something to push on through.
    if len(reducer.left_columns) != len(local_pairs) or len(reducer.right_columns) != len(
        local_pairs
    ):
        return False

    reducer_nid = inner_plan.insert_node_before(reducer, target_nid)
    _label_inserted_join_legs(inner_plan, reducer_nid, reducer_exit)
    return True


def _reduce_aggregate_input(
    plan: LogicalPlan, filter_nid, inner_plan, local_pairs, *, plan_context
) -> bool:
    """Reduce a decorrelated scalar subquery — the aggregate is the thing to protect."""
    aggregate_nid, aggregate = _aggregate_node(inner_plan)
    if aggregate_nid is None or aggregate.node_type != LogicalPlanStepType.AggregateAndGroup:
        return False
    return _graft_key_reducer(
        plan, filter_nid, inner_plan, local_pairs, aggregate_nid, plan_context=plan_context
    )


# NOTE: there is deliberately no reducer for the EXISTS / IN (SEMI/ANTI) path here.
# Their build side is the expensive one — TPC-H Q21 hashes 60M `lineitem` rows twice to
# answer a question about 698,530 orderkeys — but the reducer cannot be BUILT at this
# position: the outer leg of an EXISTS is still an unrestricted chain of cross joins,
# with every predicate in the Filter node above (see `_is_restricted`). Reducing those
# needs a strategy that runs after PredicatePushdown (position 16), where the leg is
# actually narrow. Not attempted here rather than shipped as a path that cannot fire.


def _expose_key(plan: LogicalPlan, key_column) -> None:
    """
    Group the subquery's aggregate by `key_column` and project it, so the
    decorrelated relation emits one row per correlation key and the join can
    match on it.
    """
    aggregate_nid, aggregate = _aggregate_node(plan)
    if aggregate is None:
        raise UnsupportedSyntaxError(
            "Correlated scalar subquery could not be decorrelated: it has no aggregate "
            "and is not `ORDER BY ... LIMIT 1`. Rewrite using **EXISTS** or IN."
        )

    if aggregate.node_type == LogicalPlanStepType.Aggregate:
        # An ungrouped Aggregate becomes grouped. AggregateAndGroup additionally
        # requires `projection` (its output column list, aggregates + keys) — a
        # plain Aggregate carries no such attribute, so it has to be built here or
        # the physical node fails with KeyError('projection').
        aggregate = _grouped_by(aggregate, key_column)
        plan[aggregate_nid] = aggregate
    else:
        aggregate.groups = list(aggregate.groups or []) + [key_column]
        aggregate.projection = list(aggregate.projection or []) + [key_column]

    aggregate.columns = list(aggregate.columns or []) + [key_column]

    # The key has to survive every projection above the aggregate or it is not
    # visible to the join.
    for _nid, node in plan.nodes(True):
        if node.node_type == LogicalPlanStepType.Project:
            node.columns = list(node.columns or []) + [key_column]


def _grouped_by(aggregate, column):
    """A NEW AggregateAndGroup grouping an ungrouped Aggregate's aggregates by
    `column`. AggregateAndGroup also requires `projection` (its output column list,
    aggregates + keys), which a plain Aggregate has no field for."""
    return AggregateAndGroupStep(
        uuid=aggregate.uuid,
        aggregates=aggregate.aggregates,
        groups=[column],
        projection=list(aggregate.aggregates or []) + [column],
        columns=aggregate.columns,
        schema=aggregate.schema,
        all_relations=aggregate.all_relations,
        pre_update_columns=aggregate.pre_update_columns,
    )


def _carry_column_upward(plan, nid, column) -> None:
    """
    Make `column` survive one operator on the way to the ancestor join.

    Grouping and projection both drop whatever they do not name, so a correlation
    that can only be enforced further up has to be threaded through every one of
    them in between. Widening a GROUP BY is the `Γ_{A ∪ A(D)}` rule from Neumann
    BTW2025: the inner result is computed once per binding of the free variable
    instead of once overall.

    Widening alone is exactly the bug this fixes — it MULTIPLIES rows. It is only
    sound because the ancestor join then binds the column; the two changes are a
    pair and neither is correct without the other.
    """
    node = plan[nid]
    if node.node_type == LogicalPlanStepType.AggregateAndGroup:
        node.groups = list(node.groups or []) + [column]
        node.projection = list(node.projection or []) + [column]
        node.columns = list(node.columns or []) + [column]
    elif node.node_type == LogicalPlanStepType.Aggregate:
        # Same promotion `_expose_key` performs.
        node = _grouped_by(node, column)
        node.columns = list(node.columns or []) + [column]
        plan[nid] = node
    elif node.node_type == LogicalPlanStepType.Project:
        node.columns = list(node.columns or []) + [column]


def _attach_correlation(join, inner_key, outer_key, carried, outer_on_left: bool) -> None:
    """Bind a deferred correlation onto the ancestor join that owns its outer relation."""
    outer_reference = _local_copy(outer_key)
    equals = Comparison(value="Eq", do_not_create_column=True, arena=carried.arena)
    equals.left = outer_reference
    equals.right = carried

    if join.on is None:
        join.on = equals
    else:
        conjunction = And(do_not_create_column=True, arena=carried.arena)
        conjunction.left = join.on
        conjunction.right = equals
        join.on = conjunction

    # Appended directly rather than re-deriving with `extract_join_fields`: that
    # helper assumes the condition only names this join's two legs, and the whole
    # reason we are here is that the carried column's relation was not registered
    # on either of them until now.
    outer_identity = outer_key.schema_column.identity
    inner_identity = inner_key.schema_column.identity
    left_new, right_new = (
        (outer_identity, inner_identity) if outer_on_left else (inner_identity, outer_identity)
    )
    join.left_columns = list(join.left_columns or []) + [left_new]
    join.right_columns = list(join.right_columns or []) + [right_new]
    join.columns = list(join.columns or []) + [outer_reference, carried]

    carried_source = carried.source
    if carried_source:
        if outer_on_left:
            names = list(join.right_relation_names or [])
            if carried_source not in names:
                join.right_relation_names = sorted(names + [carried_source])
        else:
            names = list(join.left_relation_names or [])
            if carried_source not in names:
                join.left_relation_names = sorted(names + [carried_source])
        join.all_relations = set(join.all_relations or set()) | {carried_source}


def _defer_correlation_to_ancestor(plan: LogicalPlan, from_nid: str, inner_key, outer_key) -> bool:
    """
    Enforce a correlation whose outer column belongs to a scope further out than
    the subquery immediately enclosing it.

    Decorrelation runs outside-in over fixed-point rounds, so by the time an inner
    subquery is processed the join owning the grandparent relation already exists
    as a plan node. Rather than carrying a parent pointer down a recursion (the
    formulation in Neumann BTW2025 §3.2), we walk UP to that materialised join,
    widening each grouping and projection on the path so the inner column survives,
    and bind the equality there.

    Returns False if no such ancestor is reachable, leaving the caller to reject
    the query — a correlation that is carried but never bound is silently wrong.
    """
    carried = _local_copy(inner_key)
    target_relation = _key_relation(outer_key)
    if not target_relation:
        return False

    current = from_nid
    while True:
        consumers = plan.outgoing_edges(current)
        if not consumers:
            return False
        _source, consumer_nid, _relation = consumers[0]
        consumer = plan[consumer_nid]
        if consumer is None:
            return False

        if consumer.node_type == LogicalPlanStepType.Join:
            outer_on_left = target_relation in (consumer.left_relation_names or [])
            if outer_on_left or target_relation in (consumer.right_relation_names or []):
                _attach_correlation(consumer, inner_key, outer_key, carried, outer_on_left)
                return True
            # A different join sits between us and the owner. Threading a column
            # through it means registering the relation on the intervening legs
            # too; unverified, so refuse rather than guess.
            return False

        _carry_column_upward(plan, consumer_nid, carried)
        current = consumer_nid


def _rewrite_order_limit_to_row_number(inner_plan: LogicalPlan, key_pairs, *, plan_context) -> bool:
    """
    Turn a correlated `ORDER BY x LIMIT 1` subquery into a per-binding top-1.

    A global sort-and-limit is wrong once the subquery is decorrelated: the limit
    must apply per value of the correlation key, not once overall (Neumann BTW2025
    §4.4). The rewrite replaces Order with a ranking Window — ROW_NUMBER() OVER
    (PARTITION BY <correlation keys> ORDER BY <the sort spec>) — with the
    operator's native `top_k` set to 1, and simply deletes the Limit.

    `top_k` is used instead of the paper's `Filter rn <= 1` deliberately. A rank
    filter node is an ordinary comparison, so PredicatePushdownStrategy collects
    it, cannot place it below the Window barrier, and "restores" it with
    insert_node_before against the enclosing join — which moves BOTH of the
    join's legs under the filter and leaves the join one-legged (the engine
    refuses: "a join without labelled left/right legs"). Setting `top_k`
    directly emits the plan WindowTopKFusionStrategy would have fused to anyway,
    with nothing for other passes to pick up.

    Only `LIMIT 1` with no OFFSET qualifies — that is what makes the subquery
    provably one-row-per-binding, which is the scalar contract. Anything else
    returns False and the caller falls back to the aggregate requirement.

    The plan is bound but NOT yet optimized when this runs (decorrelation is the
    first strategy), so Order and Limit are still discrete nodes — LimitPushdown
    and the TopN fusions have not run.
    """
    limit_nid = None
    order_nid = None
    for nid, node in inner_plan.nodes(True):
        if node.node_type == LogicalPlanStepType.Limit:
            if limit_nid is not None:
                return False  # two limits — not the shape this handles
            limit_nid = nid
        elif node.node_type == LogicalPlanStepType.Order:
            if order_nid is not None:
                return False
            order_nid = nid

    if limit_nid is None or order_nid is None:
        return False
    limit_node = inner_plan[limit_nid]
    if limit_node.limit != 1 or limit_node.offset:
        return False
    # The Limit must consume the Order directly — anything between (an aggregate,
    # a distinct) means the limit is not a plain top-1 over the sort.
    providers = [source for source, _t, _r in inner_plan.ingoing_edges(limit_nid)]
    if providers != [order_nid]:
        return False

    order_by = inner_plan[order_nid].order_by or []

    # --- Order becomes the ranking window ------------------------------------
    # Post-bind construction, so this does the binder's work too (visit_window):
    # `outputs` pre-mints the row-number schema column, `window_functions` is the
    # (kind, identity) list the physical operator executes.
    rn_relation = f"$rownum-{random_string(6)}"
    rn_schema_column = plan_context.columns.relation_column(
        rn_relation,
        "$row_number",
        column_type=_lt.INT64,
    )
    rn_reference = LogicalColumn(
        node_type=NodeType.IDENTIFIER,
        source=rn_relation,
        source_column=rn_schema_column.name,
        schema_column=rn_schema_column,
        arena=plan_context.expressions,
    )

    window = WindowStep()
    window.partition_by = [_local_copy(inner_key) for inner_key, _outer_key in key_pairs]
    window.order_by = list(order_by)
    # Post-bind producer: the binder's window visitor never sees this node, so both
    # `outputs` (kind, SchemaColumn, params) and `window_functions`
    # (kind, identity, arg node, offset) are laid down here in their bound shapes.
    window.outputs = [("ROW_NUMBER", rn_schema_column, [])]
    window.output_relation = rn_relation
    window.window_functions = [("ROW_NUMBER", rn_schema_column.identity, None, 0)]
    window.top_k = 1  # the operator keeps only rank-1 rows per partition
    # Everything the window READS as well as what it emits: projection pushdown
    # harvests referenced identities from `columns`, and the sort key is typically
    # referenced by nothing else — omit it and the pass prunes it off the Project
    # below, leaving the window ordering by a column the stream does not carry.
    window.columns = (
        [rn_reference]
        + list(window.partition_by)
        + [_local_copy(column) for column, _ascending, _nulls_first in order_by]
    )
    inner_plan[order_nid] = window

    # The Limit's row-count job is done by top_k, per partition. Removing it with
    # heal makes the Window the subquery's exit.
    inner_plan.remove_node(limit_nid, heal=True)

    return True


def _expose_key_without_aggregate(plan: LogicalPlan, key_column) -> None:
    """
    The projection-widening half of `_expose_key`, for the window-rewritten shape:
    there is no aggregate to group, but the key still has to survive every Project
    above the scan or the join cannot see it.
    """
    for _nid, node in plan.nodes(True):
        if node.node_type == LogicalPlanStepType.Project:
            node.columns = list(node.columns or []) + [key_column]


def _defer_existence_to_ancestor(plan: LogicalPlan, from_nid: str, inner_key, outer_key) -> bool:
    """
    Bind a skip-level correlation from inside an EXISTS/IN subquery on the
    ancestor SEMI/ANTI join that owns its outer relation.

    The caller has already converted the subquery's own semi join to a plain
    inner join so the carried column can flow — SEMI emits left-side columns
    only. That conversion changes multiplicity, and it is only sound because
    existence absorbs it: `EXISTS(o: P ∧ EXISTS(l: Q))` ≡ `EXISTS((o,l): P ∧ Q)`,
    and likewise for NOT EXISTS around it. So this walk is STRICTER than the
    scalar `_defer_correlation_to_ancestor`: only Filter and Project may sit on
    the path — an Aggregate between would have its COUNT/SUM inflated by the
    conversion, and widening it (the scalar rule) cannot repair rows that were
    already duplicated below it — and the ancestor must itself be a SEMI or
    ANTI join, since only those collapse the multiplicity again. `left anti
    null-aware` is excluded: the engine's null-aware anti join is single-column.

    Returns False if the shape does not qualify; the caller must then refuse
    the query — the conversion has already happened, so continuing would be
    silently wrong.
    """
    carried = _local_copy(inner_key)
    target_relation = _key_relation(outer_key)
    if not target_relation:
        return False

    current = from_nid
    while True:
        consumers = plan.outgoing_edges(current)
        if not consumers:
            return False
        _source, consumer_nid, _relation = consumers[0]
        consumer = plan[consumer_nid]
        if consumer is None:
            return False

        if consumer.node_type == LogicalPlanStepType.Join:
            if consumer.type not in ("left semi", "left anti"):
                return False
            if target_relation not in (consumer.left_relation_names or []):
                return False
            _attach_correlation(consumer, inner_key, outer_key, carried, outer_on_left=True)
            return True

        if consumer.node_type == LogicalPlanStepType.Filter:
            pass
        elif consumer.node_type == LogicalPlanStepType.Project:
            consumer.columns = list(consumer.columns or []) + [carried]
        else:
            # Aggregate, Distinct, Limit, ... — multiplicity-sensitive. Refuse.
            return False
        current = consumer_nid


def _projecting_node(plan: LogicalPlan):
    """
    The node in `plan` that defines its output columns.

    Not necessarily the exit: DISTINCT, HAVING, LIMIT and ORDER BY all sit above the
    projection and pass it through. Returns None if nothing projects.
    """
    projecting = (
        LogicalPlanStepType.Project,
        LogicalPlanStepType.Aggregate,
        LogicalPlanStepType.AggregateAndGroup,
        LogicalPlanStepType.Union,
    )
    frontier = [plan.exit_point()]
    seen: set = set()
    while frontier:
        nid = frontier.pop(0)
        if nid in seen:
            continue
        seen.add(nid)
        candidate = plan[nid]
        if candidate is not None and candidate.node_type in projecting:
            return candidate
        frontier.extend(child for child, _t, _r in plan.ingoing_edges(nid))
    return None


def _label_inserted_join_legs(plan: LogicalPlan, join_nid, inner_exit) -> None:
    """Wire the decorrelated subquery in as a join's RIGHT leg, and label the
    join's existing input - the outer rows, which reached `join_nid` through
    `insert_node_before` or by the node being replaced in place - as its LEFT.

    Legs are labelled at creation (architect ruling 2026-09-27): nothing reads a
    leg from edge order."""
    outer = plan.ingoing_edges(join_nid)
    if len(outer) != 1:
        raise InvalidInternalStateError(
            f"a decorrelated join needs exactly one outer input, found {len(outer)}"
        )
    plan.add_edge(outer[0][0], join_nid, EdgeRole.LEFT)
    plan.add_edge(inner_exit, join_nid, EdgeRole.RIGHT)


def _output_column(plan: LogicalPlan):
    """
    The schema column a scalar subquery evaluates to.

    This is the column its TOP node emits, which is not necessarily the aggregate:
    `SELECT 0.2 * AVG(x)` projects an arithmetic expression over the aggregate, and
    substituting the bare AVG for it would silently drop the `0.2 *` and answer a
    different question. Canonical TPC-H Q17 and Q20 are both this shape.

    Must be read BEFORE the correlation key is appended to the projection.
    """
    # The exit is not always the node that DEFINES the output. `SELECT DISTINCT x`
    # exits through a Distinct, and `GROUP BY ... HAVING ...` exits through the
    # HAVING Filter (canonical TPC-H Q18). Those are row filters/reshapers that pass
    # their input's columns through.
    #
    # Crucially, `node.columns` does NOT mean the same thing on every node: on a
    # Project it is the OUTPUT list, but on a Filter it is the columns the predicate
    # READS. Trusting it anywhere would pick Q18's `l_quantity` (from
    # `HAVING SUM(l_quantity) > 300`) as the subquery's output instead of
    # `l_orderkey`. So only nodes that genuinely define a projection are consulted.
    node = _projecting_node(plan)

    if node is not None and node.node_type in (
        LogicalPlanStepType.Aggregate,
        LogicalPlanStepType.AggregateAndGroup,
    ):
        columns = list(node.projection or node.aggregates or [])
    else:
        columns = list(node.columns or []) if node is not None else []
    if not columns:
        _, aggregate = _aggregate_node(plan)
        if aggregate is None or not aggregate.aggregates:
            raise UnsupportedSyntaxError(
                "Correlated scalar subquery could not be decorrelated: it produces no column."
            )
        return aggregate.aggregates[0].schema_column
    if len(columns) != 1:
        raise UnsupportedSyntaxError(
            f"A scalar subquery must return exactly one column, this one returns {len(columns)}."
        )
    outer = _find_outer_reference(columns[0])
    if outer is not None:
        raise UnsupportedSyntaxError(
            f"A subquery cannot return a column of the outer query: `{outer.source_column}` in "
            "its **SELECT** list is not one of the subquery's own columns."
        )
    return columns[0].schema_column


# What an aggregate yields over an EMPTY input, which is what an outer row with no
# matching correlation group must receive. Read off the engine's own ungrouped
# aggregate over zero rows: COUNT-family is 0, everything else is NULL. An aggregate
# in neither set has no registered empty value, so the rewrite refuses rather than guess.
_EMPTY_IS_ZERO = frozenset({"COUNT", "COUNT_DISTINCT", "APPROX_COUNT_DISTINCT"})
_EMPTY_IS_NULL = frozenset(
    {
        "AVG",
        "MAX",
        "MIN",
        "SUM",
        "MEDIAN",
        "STDDEV",
        "STDDEV_POP",
        "STDDEV_SAMP",
        "VAR_POP",
        "VAR_SAMP",
        "CORR",
        "APPROX_PERCENTILE",
        "PERCENTILE_CONT",
    }
)

# Comparisons that yield NULL whenever either operand is NULL.
_NULL_PROPAGATING_COMPARISONS = frozenset({"Eq", "NotEq", "Lt", "LtEq", "Gt", "GtEq"})

# Nodes above the aggregate that pass its single row through unchanged.
_ROW_PASSING_STEPS = (
    LogicalPlanStepType.Project,
    LogicalPlanStepType.Distinct,
    LogicalPlanStepType.Order,
    LogicalPlanStepType.HeapSort,
    LogicalPlanStepType.Limit,
)


def _substitute(root, matches, make):
    """`root` with every node satisfying `matches` replaced by `make(node)`."""
    if matches(root):
        return make(root)
    return rewrite_children(root, lambda child: _substitute(child, matches, make), share=True)


def _reads_column(node, column) -> bool:
    return (
        node.node_type == NodeType.IDENTIFIER
        and node.schema_column is not None
        and node.schema_column.identity == column.identity
    )


def _null_propagates(node, column) -> bool:
    """Is `node` NULL whenever the column `column` is NULL — a bare reference to it, or
    arithmetic over one."""
    if _reads_column(node, column):
        return True
    if node.node_type == NodeType.BINARY_OPERATOR:
        return _null_propagates(node.left, column) or _null_propagates(node.right, column)
    return False


def _aggregate_empty_value(expression, *, plan_context):
    """`expression` evaluated with every aggregate at its empty-input value: a Literal
    (value None for NULL), or None if it cannot be derived."""
    aggregators = get_all_nodes_of_type(expression, (NodeType.AGGREGATOR,))
    if any(a.value not in _EMPTY_IS_ZERO and a.value not in _EMPTY_IS_NULL for a in aggregators):
        return None

    def empty_literal(aggregator):
        return build_literal_node(
            0 if aggregator.value in _EMPTY_IS_ZERO else None, plan_context=plan_context
        )

    if not any(a.value in _EMPTY_IS_ZERO for a in aggregators) and _is_null_shaped(expression):
        return build_literal_node(None, plan_context=plan_context)

    folded = fold_constants(
        _substitute(expression, lambda n: n.node_type == NodeType.AGGREGATOR, empty_literal),
        QueryTelemetry.detached(),
        plan_context=plan_context,
    )
    return folded if folded.node_type == NodeType.LITERAL else None


def _is_null_shaped(expression) -> bool:
    """Arithmetic over aggregates only: NULL in, NULL out."""
    if expression.node_type == NodeType.AGGREGATOR:
        return True
    if expression.node_type == NodeType.BINARY_OPERATOR:
        return _is_null_shaped(expression.left) or _is_null_shaped(expression.right)
    return False


def _empty_set_value(inner_plan: LogicalPlan, *, plan_context):
    """
    The value a correlated scalar subquery yields for an outer row whose correlation
    key matches nothing, as a Literal (value None = NULL), or None when the plan's
    shape does not let it be derived.

    Must be read BEFORE `_expose_key` groups the aggregate: it is the ungrouped
    aggregate that yields a row over an empty input.
      - no aggregate (the ORDER BY ... LIMIT 1 form) or an aggregate that already had
        a GROUP BY: no rows, so NULL;
      - an ungrouped aggregate: one row of empty-input aggregate values — COUNT is 0,
        not NULL — taken through the projection and any HAVING above it.
    """
    aggregate_nid, aggregate = _aggregate_node(inner_plan)
    if aggregate is None or aggregate.node_type == LogicalPlanStepType.AggregateAndGroup:
        return build_literal_node(None, plan_context=plan_context)

    projecting = _projecting_node(inner_plan)
    if projecting.node_type == LogicalPlanStepType.Project:
        expression = projecting.columns[0]
    else:
        expression = aggregate.aggregates[0]
    value = _aggregate_empty_value(expression, plan_context=plan_context)
    if value is None:
        return None

    nid = inner_plan.exit_point()
    while nid != aggregate_nid:
        node = inner_plan[nid]
        if node.node_type == LogicalPlanStepType.Filter:
            # HAVING: over the empty aggregate row it either keeps the row or drops it,
            # and a dropped row is a NULL value.
            having = _aggregate_empty_value(node.condition, plan_context=plan_context)
            if having is None:
                return None
            if not having.value:
                return build_literal_node(None, plan_context=plan_context)
        elif node.node_type not in _ROW_PASSING_STEPS:
            return None
        providers = inner_plan.ingoing_edges(nid)
        if len(providers) != 1:
            return None
        nid = providers[0][0]
    return value


def _unmatched_row_is_dropped(condition, value_column, empty_value, *, plan_context) -> bool:
    """
    Would `condition` reject an outer row whose subquery value is `empty_value`?

    True means the INNER join's silent drop of unmatched outer rows is exactly what
    SQL does anyway, so the cheaper join stays correct. Only a PROOF returns True —
    anything this cannot decide returns False and the caller keeps every outer row.
    """
    if condition.node_type == NodeType.AND:
        return _unmatched_row_is_dropped(
            condition.left, value_column, empty_value, plan_context=plan_context
        ) or _unmatched_row_is_dropped(
            condition.right, value_column, empty_value, plan_context=plan_context
        )
    if condition.node_type == NodeType.OR:
        return _unmatched_row_is_dropped(
            condition.left, value_column, empty_value, plan_context=plan_context
        ) and _unmatched_row_is_dropped(
            condition.right, value_column, empty_value, plan_context=plan_context
        )
    if empty_value is None:
        return False

    identifiers = get_all_nodes_of_type(condition, (NodeType.IDENTIFIER,))
    if not any(_reads_column(i, value_column) for i in identifiers):
        return False

    # NULL against anything is UNKNOWN, which WHERE drops.
    if (
        empty_value.value is None
        and condition.node_type == NodeType.COMPARISON_OPERATOR
        and condition.value in _NULL_PROPAGATING_COMPARISONS
    ):
        return _null_propagates(condition.left, value_column) or _null_propagates(
            condition.right, value_column
        )

    # Otherwise the predicate is decidable only if the value is all it reads.
    if get_all_nodes_of_type(condition, (NodeType.SUBQUERY, NodeType.AGGREGATOR)) or not all(
        _reads_column(i, value_column) for i in identifiers
    ):
        return False
    decided = fold_constants(
        _substitute(condition, lambda n: _reads_column(n, value_column), lambda _n: empty_value),
        QueryTelemetry.detached(),
        plan_context=plan_context,
    )
    return decided.node_type == NodeType.LITERAL and not decided.value


def _empty_value_case(value_column, inner_key, empty_value, *, plan_context):
    """
    `CASE WHEN inner_key IS NULL THEN empty_value ELSE value END`.

    The decorrelated relation has one row per matched key, so a NULL inner key means
    the outer row found no group. Testing the key, rather than COALESCE-ing the value,
    keeps a matched group whose value is legitimately NULL as NULL.
    """
    unmatched = UnaryOperator(arena=plan_context.expressions)
    unmatched.value = "IsNull"
    unmatched.centre = _local_copy(inner_key)
    unmatched.schema_column = plan_context.columns.computed(
        ExpressionColumn, "IsNull", column_type=_lt.BOOLEAN, nullable=False
    )
    return Case(
        conditions=[unmatched],
        results=[empty_value],
        else_result=_reference_to(value_column, plan_context.expressions),
        schema_column=plan_context.columns.computed(
            ExpressionColumn,
            value_column.name,
            column_type=value_column.column_type,
            nullable=True,
        ),
        arena=plan_context.expressions,
    )



def _collect_relations(plan: LogicalPlan, root_nid: str):
    """
    Walk a subtree and gather (relation names, {name: schema}) for the relations
    it exposes.

    A Join created after binding still has to look like a bound Join: downstream
    strategies read `schemas` / `left_relation_names` / `right_relation_names`
    off it. The binder builds those from its BindingContext, which does not exist
    here, so they are reconstructed from the already-bound nodes underneath.
    """
    relations: set = set()
    schemas: dict = {}
    stack = [root_nid]
    seen: set = set()
    while stack:
        nid = stack.pop()
        if nid in seen:
            continue
        seen.add(nid)
        node = plan[nid]
        schema = node.schema if node.node_type in steps_with("schema") else None
        if schema is not None:
            alias = node.alias if node.node_type in steps_with("alias") else None
            relation = node.relation if node.node_type in steps_with("relation") else None
            name = alias or relation or schema.name
            schemas[name] = schema
            relations.add(name)
        for child, _target, _relation in plan.ingoing_edges(nid):
            stack.append(child)
    return relations, schemas


def _reference_to(column, arena) -> LogicalColumn:
    """
    A bound IDENTIFIER referring to an already-bound schema column.

    `source` matters: predicate pushdown attributes a join condition to a leg by
    the column's relation, and a reference without one is treated as belonging to
    neither — the ON condition is then pulled apart and the join is left with
    `on = None`.
    """
    return LogicalColumn(
        node_type=NodeType.IDENTIFIER,
        source_column=column.name,
        source=(column.origin[0] if column.origin else None),
        schema_column=column,
        arena=arena,
    )


def _local_copy(column) -> LogicalColumn:
    """
    Copy a column reference, clearing the correlated marker.

    Once the subquery boundary is gone the reference is an ordinary column of one
    of the join's legs, so leaving it flagged would make a later pass treat it as
    still pointing out of scope.
    """
    if column.node_type == NodeType.IDENTIFIER:
        return column.replace(is_outer_reference=False, outer_relation=None)
    return column.copy()


def _has_work(condition) -> bool:
    return any(
        finder(condition)[0] is not None
        for finder in (_filter_find_subquery, _filter_find_exists, _filter_find_in)
    )


def _find_subquery_in_columns(node, attribute):
    """
    Locate the first scalar subquery across one of `node`'s expression lists
    (`attribute`, see `_SUBQUERY_BEARING_ATTRS`).

    The list-level analogue of `_find`, which locates a match WITHIN one
    expression tree; a Project has several top-level trees (one per SELECT-list
    entry), each of which may itself hide the match inside a CASE branch (TPC-DS
    Q09: each `bucket` column is a CASE whose WHEN/THEN/ELSE are three separate
    scalar subqueries).
    """
    for column in _owned_list(node, attribute) or ():
        found, _ = _find_subquery(column)
        if found is not None:
            return found
    return None


# The expression lists a node OWNS, per node type. A scalar subquery in the
# SELECT list can end up on either of two nodes, because the binder hands the
# SAME expression object to both: `SELECT SUM(CASE WHEN x > (SELECT ...) ...)
# ... GROUP BY g` puts that CASE inside an aggregate, and the Project above
# merely re-lists it. Only `columns` used to be searched, so the rewrite landed
# on the Project and the cross join went in ABOVE the aggregate — which then
# read a value produced above it, and the physical compile died with "the
# stream does not carry" on the scalar's identity.
#
# An aggregate's `columns` is a derived mirror of `aggregates` + `groups` +
# their operands, sharing the same expression objects; `_set_owned_list` hands a
# rewritten entry to every step holding it. It is deliberately NOT searched: a
# top-level match there that is in neither semantic list would be replaced in
# one list and left stale in the other. `_backstop` raises on anything that
# somehow reaches the compiler still holding a SUBQUERY.
_SUBQUERY_BEARING_ATTRS = {
    LogicalPlanStepType.Project: ("columns",),
    LogicalPlanStepType.Aggregate: ("aggregates", "groups"),
    LogicalPlanStepType.AggregateAndGroup: ("aggregates", "groups"),
}


def _owned_list(node, attribute):
    """The expression list a `_SUBQUERY_BEARING_ATTRS` entry names on `node`."""
    if attribute == "columns":
        return node.columns
    if attribute == "aggregates":
        return node.aggregates
    if attribute == "groups":
        return node.groups
    raise InvalidInternalStateError(f"'{attribute}' is not a subquery-bearing expression list")


def _substitute_everywhere(plan, replacements: dict) -> None:
    """Replace, in every step of `plan`, each expression keyed (by `id`) in
    `replacements` with its replacement, rebuilding the trees that hold it.

    The binder shares expression objects between steps - HAVING's aggregate IS the
    Aggregate step's, an aggregate's `columns` mirror shares its `aggregates` - and
    this strategy rewrites at the deepest holder. Expressions are immutable once
    bound (P3), so the other holders do not see that rewrite by themselves: each is
    handed the replacement here. A tree reached from several steps is rebuilt once.
    """
    if not replacements:
        return
    rebuilt: dict = {}

    def _substitute(expression):
        replacement = replacements.get(id(expression))
        if replacement is not None:
            return replacement
        done = rebuilt.get(id(expression))
        if done is None:
            done = rewrite_children(expression, _substitute, share=True)
            rebuilt[id(expression)] = done
        return done

    for _nid, step in plan.nodes(True):
        step.map_expressions(_substitute)


def _set_owned_list(plan, node, attribute, values):
    """Assign `values` as the expression list `attribute` names on `node`, and hand
    every replaced entry's replacement to the other steps holding it (see
    `_substitute_everywhere`). Step list fields are immutable (architect ruling Q3):
    a change is a new list assigned."""
    previous = _owned_list(node, attribute) or ()
    replacements = {
        id(old): new
        for old, new in zip(previous, values)
        if new is not old
    }
    if attribute == "columns":
        node.columns = values
    elif attribute == "aggregates":
        node.aggregates = values
    elif attribute == "groups":
        node.groups = values
    else:
        raise InvalidInternalStateError(f"'{attribute}' is not a subquery-bearing expression list")
    # `previous` stays referenced until here, so its ids cannot be reused
    _substitute_everywhere(plan, replacements)


def _list_replacer(plan, node, attribute, index, replace_child):
    """A callable replacing entry `index` of `node`'s `attribute` list with
    `replace_child(new)` - the list is rebuilt and assigned back."""

    def _replace(new):
        values = list(_owned_list(node, attribute))
        values[index] = replace_child(new)
        _set_owned_list(plan, node, attribute, values)
        return values[index]

    return _replace


def _find_subquery_in_node(node):
    """
    Locate the first scalar subquery this node owns.

    See `_SUBQUERY_BEARING_ATTRS` for which lists each node type owns.
    """
    for attribute in _SUBQUERY_BEARING_ATTRS.get(node.node_type, ()):
        found = _find_subquery_in_columns(node, attribute)
        if found is not None:
            return found
    return None


def _node_has_subquery(node) -> bool:
    return _find_subquery_in_node(node) is not None


def _subquery_target_depth(plan, nid) -> int:
    """
    How far `nid` sits from the plan's root.

    The rewrite must be applied at the DEEPEST node holding a given subquery,
    never the shallowest: the join it builds is inserted below that node, and a
    node further down the plan that reads the same (shared) expression would
    then be reading a value produced above it. Substituting at the deepest node
    fixes every shallower one for free, because they hold the same object.
    """
    return len(plan.trace_to_root(nid))


_SELECT_LIST_EXISTENCE_REFUSAL = (
    "**EXISTS** and **IN** subqueries are supported in the **WHERE** "
    "clause but not yet in the **SELECT** list."
)


def _find_existence(expression):
    """Locate the first EXISTS or IN-subquery node, as (node, replace_fn)."""
    return _find(expression, lambda n: _is_exists(n) or _is_in_subquery(n))


def _find_existence_in_node(plan, node):
    """
    Locate the first EXISTS / IN the step `node` of `plan` owns, as (node,
    replace_fn).

    The existence twin of `_find_subquery_in_node`, over the same expression
    lists and for the same reason — an existence test inside an aggregate
    (`SUM(CASE WHEN EXISTS (...) THEN 1 ELSE 0 END)`) is owned by the aggregate,
    and the join has to go BELOW it.
    """
    for attribute in _SUBQUERY_BEARING_ATTRS.get(node.node_type, ()):
        for index, column in enumerate(_owned_list(node, attribute) or ()):
            found, replace_child = _find_existence(column)
            if found is not None:
                return found, _list_replacer(plan, node, attribute, index, replace_child)
    return None, None


def _node_has_existence(node) -> bool:
    return any(
        _find_existence(column)[0] is not None
        for attribute in _SUBQUERY_BEARING_ATTRS.get(node.node_type, ())
        for column in _owned_list(node, attribute) or ()
    )


def _decorrelate_projection_existence(
    plan: LogicalPlan, project_nid: str, telemetry, *, plan_context
):
    """
    Rewrite one SELECT-list EXISTS / IN into an EXISTENCE JOIN plus a projected
    boolean.

        SELECT ..., EXISTS (SELECT 1 FROM T WHERE T.k = outer.k) ...
    ->  outer LEFT EXISTENCE JOIN T ON outer.k = T.k
        SELECT ..., <the flag the join emits> ...

    The WHERE-clause rewrite makes the existence test BE the join, because there
    a verdict of false means "drop this row". In the SELECT list a verdict is a
    VALUE: every outer row survives carrying its own answer. That is the whole
    difference, and it is one the engine expresses directly — the SEMI/ANTI probe
    already computes this exact boolean per probe row, so "left existence" is the
    same operator emitting it instead of filtering on it (native_join2.hpp's
    SemiAntiProbeOperator::emit_existence).

    The flag is emitted under the EXISTS node's OWN already-bound identity, so the
    substitution is a plain reference and anything above that named the expression
    (`AS flagged`, an enclosing CASE, an aggregate over it) keeps resolving to the
    same column it always did.

    Refused, under the one message the SELECT-list guard has always used:
      - a CORRELATED `IN`. The flag it needs is THREE-valued (`x IN (SELECT y)` is
        UNKNOWN when x is NULL, and when nothing matched while some y was NULL),
        and the interaction of those rules with correlation keys — which are an
        existence test, not a membership test — is not worked out. Uncorrelated
        `IN`/`NOT IN` carries the three-valued flag and is supported.
      - `NOT EXISTS` / `NOT IN` correlating past the immediate enclosing scope, for
        the same reason the WHERE-clause path refuses it: the SEMI->INNER
        absorption identity does not hold through a negation.
    """
    project_node = plan[project_nid]
    remove, replace_fn = _find_existence_in_node(plan, project_node)
    if remove is None:
        return plan

    negated = bool(remove.negated)
    if _is_in_subquery(remove):
        inner_plan = _consumable(remove.right.value)
        # The subquery's single output column is one side of the membership test —
        # also the "exactly one column" rule for an IN subquery.
        membership_column = _output_column(inner_plan)
        if not membership_column.origin:
            # Named as the decorrelated relation: an alias row, the subquery's own
            # column is not modified (architect ruling 2026-09-27).
            membership_column = plan_context.columns.alias(
                membership_column,
                membership_column.name,
                aliases=membership_column.aliases,
                origin=[f"$in-{random_string(6)}"],
            )
        key_pairs, residual = _lift_correlations(inner_plan)
        if key_pairs or residual is not None:
            raise UnsupportedSyntaxError(_SELECT_LIST_EXISTENCE_REFUSAL)
        key_pairs = [(_reference_to(membership_column, plan_context.expressions), remove.left)]
        three_valued = True
        replace_projection = False
    else:
        inner_plan = _consumable(remove.parameters[0].value)
        key_pairs, residual = _lift_correlations(inner_plan)
        if not key_pairs:
            # UNCORRELATED EXISTS is not this join: the test is "any row at all",
            # a zero-key existence join, and the join compiler admits zero-key
            # only for CROSS. It IS a count, though, and one that provably emits
            # a single row — so it lowers to `COUNT(*) > 0` cross joined on,
            # which needs no cardinality guard and no key.
            if residual is not None:
                raise UnsupportedSyntaxError(_SELECT_LIST_EXISTENCE_REFUSAL)
            return _project_uncorrelated_exists(
                plan, project_nid, inner_plan, remove, replace_fn, negated, telemetry,
                plan_context=plan_context,
            )
        three_valued = False
        replace_projection = True

    flag = _graft_existence_join(
        plan,
        project_nid,
        inner_plan,
        remove,
        key_pairs,
        residual,
        negated,
        three_valued,
        replace_projection,
        UnsupportedSyntaxError(_SELECT_LIST_EXISTENCE_REFUSAL),
    )
    replace_fn(flag)

    telemetry.optimization_decorrelate_select_list_existence += 1
    return plan


def _graft_existence_join(
    plan: LogicalPlan,
    anchor_nid: str,
    inner_plan: LogicalPlan,
    remove,
    key_pairs,
    residual,
    negated: bool,
    three_valued: bool,
    replace_projection: bool,
    refusal: UnsupportedSyntaxError,
):
    """
    Graft `inner_plan` in as a LEFT EXISTENCE join directly below `anchor_nid`, and
    return the reference to the flag it emits - under `remove`'s own bound identity,
    so the caller substitutes it wherever `remove` sat.

    The flag is a per-row VALUE, every outer row surviving with its own answer;
    `three_valued` makes it IN's (UNKNOWN when x is NULL, or when nothing matched
    and the subquery returned a NULL) rather than EXISTS's TRUE/FALSE. `refusal` is
    raised for a correlation this node's own inputs do not supply.
    """
    join_type = "left existence anti" if negated else "left existence"

    # The subquery must emit the join keys, and anything the residual reads — the
    # identical requirement `_build_filter_join` handles, for the identical reason
    # (EXISTS's `SELECT 1` is a real Project that narrows the stream).
    projection_node = _projecting_node(inner_plan)
    if projection_node is not None and projection_node.node_type == LogicalPlanStepType.Project:
        wanted = [_local_copy(inner_key) for inner_key, _ in key_pairs]
        seen = {column.schema_column.identity for column in wanted}
        for column in _inner_columns_of(residual):
            if column.schema_column is not None and column.schema_column.identity not in seen:
                seen.add(column.schema_column.identity)
                wanted.append(_local_copy(column))
        if replace_projection:
            projection_node.columns = wanted
        else:
            existing = {
                column.schema_column.identity
                for column in (projection_node.columns or [])
                if column.schema_column is not None
            }
            projection_node.columns = list(projection_node.columns or []) + [
                column
                for column in wanted
                if column.schema_column is not None
                and column.schema_column.identity not in existing
            ]

    outer_relations: set = set()
    outer_schemas: dict = {}
    for provider, _target, _relation in plan.ingoing_edges(anchor_nid):
        found_relations, found_schemas = _collect_relations(plan, provider)
        outer_relations |= found_relations
        outer_schemas.update(found_schemas)

    # Every correlation must name a relation this node's own inputs supply. A
    # skip-level one would have to be deferred to an ancestor join, and the
    # deferral argument (`EXISTS(o: P and EXISTS(l: Q)) == EXISTS((o,l): P and Q)`)
    # is proved for an ancestor that is itself an existence FILTER — it says
    # nothing about one that emits a per-row value.
    if any(_key_relation(outer_key) not in outer_relations for _inner_key, outer_key in key_pairs):
        raise refusal
    for column in _all_columns_of(residual):
        if _is_outer(column) and column.source not in outer_relations:
            raise refusal

    on_condition = None
    for inner_key, outer_key in key_pairs:
        equals = Comparison(
            value="Eq", do_not_create_column=True, 
        arena=plan.plan_context.expressions)
        equals.left = _local_copy(outer_key)
        equals.right = _local_copy(inner_key)
        if on_condition is None:
            on_condition = equals
        else:
            conjunction = And(do_not_create_column=True, arena=plan.plan_context.expressions)
            conjunction.left = on_condition
            conjunction.right = equals
            on_condition = conjunction

    # The flag is emitted under the EXISTS/IN node's own identity — already bound,
    # already BOOL — so nothing above has to be re-pointed. Same reuse, and the
    # same reason, as `_materialize_boolean_value`'s substituted IsNotNull.
    flag = _reference_to(remove.schema_column, plan.plan_context.expressions)
    # The reference REPLACES the expression wherever it sat, including as a whole
    # SELECT-list entry (`EXISTS (...) AS flagged`). The alias is the output NAME
    # there, so dropping it renames the column to the rendered expression text.
    flag.alias = remove.alias
    flag.query_column = remove.query_column

    inner_exit = inner_plan.exit_point()
    plan.absorb(inner_plan)
    inner_relations, inner_schemas = _collect_relations(plan, inner_exit)
    for inner_key, _outer_key in key_pairs:
        origin = inner_key.schema_column.origin if inner_key.schema_column is not None else None
        if origin:
            inner_relations.update(origin)

    join = JoinStep()
    join.type = join_type
    join.on = on_condition
    join.using = None
    join.existence_column = flag
    join.existence_three_valued = three_valued
    join.residual = _clear_outer_markers(residual) if residual is not None else None
    # Keys and residual columns, so projection pushdown does not prune them off
    # either leg — plus the flag itself, which is this join's whole product and
    # exists nowhere below it.
    join.columns = (
        [
            column
            for pair in key_pairs
            for column in (_local_copy(pair[1]), _local_copy(pair[0]))
        ]
        + [_local_copy(column) for column in _all_columns_of(residual)]
        + [flag]
    )
    join.left_relation_names = sorted(outer_relations)
    join.right_relation_names = sorted(inner_relations)
    join.all_relations = outer_relations | inner_relations
    join.schemas = {**outer_schemas, **inner_schemas}
    join.left_columns, join.right_columns, _unkeyed = extract_join_fields(
        on_condition, join.left_relation_names, join.right_relation_names
    )
    if len(join.left_columns) != len(key_pairs):
        raise InvalidInternalStateError(
            "decorrelation built a join key naming a relation that is on neither leg"
        )

    join_nid = plan.insert_node_before(join, anchor_nid)
    _label_inserted_join_legs(plan, join_nid, inner_exit)

    return flag


def _project_uncorrelated_exists(plan, project_nid, inner_plan, remove, replace_fn,
                                 negated, telemetry, *, plan_context):
    """
    `SELECT ..., EXISTS (SELECT ... )` where the subquery reads nothing from the
    outer query: one answer for every row.

        -> outer CROSS JOIN (SELECT COUNT(*) c FROM inner)
           SELECT ..., c > 0 ...          (`c = 0` for NOT EXISTS)

    A cross join and not an existence join because there is no key to probe on,
    and the engine admits a zero-key join only as CROSS. The count is an UNGROUPED
    aggregate, so it emits exactly one row structurally — no cardinality guard is
    needed, unlike the general uncorrelated scalar subquery.
    """
    agg_nid, count_relation, _count_reference = _synthesize_count_aggregate(
        inner_plan, [], plan_context=plan_context
    )

    # `> 0` / `= 0` rather than IsNotNull: a cross join to a one-row count always
    # matches, so there is no NULL to test — the count itself is the answer.
    comparison = Comparison(arena=plan_context.expressions)
    comparison.value = "Eq" if negated else "Gt"
    comparison.schema_column = remove.schema_column
    comparison.query_column = remove.query_column
    comparison.alias = remove.alias
    comparison.left = _count_reference()
    zero = Literal(type=_lt.INT64, value=0, arena=plan_context.expressions)
    zero.schema_column = plan_context.columns.relation_column(
        count_relation, "0", column_type=_lt.INT64
    )
    comparison.right = zero
    replace_fn(comparison)

    outer_relations: set = set()
    outer_schemas: dict = {}
    for provider, _target, _relation in plan.ingoing_edges(project_nid):
        found_relations, found_schemas = _collect_relations(plan, provider)
        outer_relations |= found_relations
        outer_schemas.update(found_schemas)

    plan.absorb(inner_plan)
    inner_relations, inner_schemas = _collect_relations(plan, agg_nid)
    inner_relations.add(count_relation)

    join = JoinStep()
    join.type = "cross join"
    join.on = None
    join.using = None
    join.columns = [_count_reference()]
    join.left_relation_names = sorted(outer_relations)
    join.right_relation_names = sorted(inner_relations)
    join.all_relations = outer_relations | inner_relations
    join.schemas = {**outer_schemas, **inner_schemas}
    join.left_columns, join.right_columns = [], []

    join_nid = plan.insert_node_before(join, project_nid)
    _label_inserted_join_legs(plan, join_nid, agg_nid)

    telemetry.optimization_decorrelate_select_list_existence += 1
    return plan



class DecorrelateSubqueryStrategy(OptimizationStrategy):
    def should_i_run(self, plan: LogicalPlan) -> bool:
        # Everything this strategy rewrites is a scalar subquery, an EXISTS or an
        # IN (SELECT ...), and each of the three holds a SUBQUERY expression node
        # (`exists` and `in_subquery` in the plan builders wrap one). So a query
        # that never minted a SUBQUERY expression has nothing for the precise
        # search below, which walks every expression with three finders per node.
        # The arena's kind mask is a superset of the kinds in any of the query's
        # plans (ExprArena.has_kind), so this can only let a plan through to that
        # search, never turn one away.
        if not plan.plan_context.expressions.has_kind(NodeType.SUBQUERY):
            return False
        return any(
            (node.node_type == LogicalPlanStepType.Filter and _has_work(node.condition))
            or _node_has_subquery(node)
            or _node_has_existence(node)
            for _, node in plan.nodes(True)
        )

    def visit(self, node: PlanStep, context: OptimizerContext) -> OptimizerContext:
        if (
            node.node_type == LogicalPlanStepType.Filter and _has_work(node.condition)
        ) or _node_has_subquery(node) or _node_has_existence(node):
            context.collected_decorrelations.append(context.node_id)

        return context

    # Each pass removes at least one subquery, so this only bounds a rewrite that
    # fails to make progress. Far above any real query's nesting depth.
    MAX_ROUNDS = 100

    def complete(self, plan: LogicalPlan, context: OptimizerContext) -> LogicalPlan:
        # Graph inserts are deferred to complete(): mutating during traversal
        # corrupts the walk.
        #
        # Re-scan rather than trusting what visit() collected. A subquery's own plan
        # can contain further subqueries (canonical TPC-H Q20 nests IN inside IN
        # inside a scalar subquery); grafting it in brings those Filter/Project nodes
        # into this plan AFTER the traversal that collected candidates, so they would
        # otherwise never be rewritten and a SUBQUERY node would reach the engine.
        for _round in range(self.MAX_ROUNDS):
            filter_targets = [
                nid
                for nid, node in plan.nodes(True)
                if node.node_type == LogicalPlanStepType.Filter and _has_work(node.condition)
            ]
            # Deepest first: see `_subquery_target_depth`. Rewriting the deepest
            # holder substitutes the shared expression for every shallower one
            # too, which is then simply found to have nothing left to do.
            project_targets = sorted(
                (
                    nid
                    for nid, node in plan.nodes(True)
                    if _node_has_subquery(node) or _node_has_existence(node)
                ),
                key=lambda nid: _subquery_target_depth(plan, nid),
                reverse=True,
            )
            if not filter_targets and not project_targets:
                break
            if filter_targets:
                plan = self._rewrite_filters(
                    plan, filter_targets, plan_context=context.plan_context
                )
            if project_targets:
                plan = self._rewrite_projects(
                    plan, project_targets, plan_context=context.plan_context
                )
        else:
            raise InvalidInternalStateError(
                f"subquery decorrelation did not converge after {self.MAX_ROUNDS} rounds"
            )

        # Safety net: a SUBQUERY node this pass did not rewrite must never ride into
        # the compiler, which has no SUBQUERY case and fails with an opaque internal
        # error rather than an explicit one. Every shape this pass CAN lower has
        # been lowered by now and every shape it cannot has raised on its own, so
        # reaching here means a shape neither path recognised — the loud version of
        # that is this message, not a compiler crash.
        for _nid, node in plan.nodes(True):
            # Checked across every list a node can hold an expression in — for an
            # aggregate that includes `columns`, the derived mirror the rewrite
            # deliberately does not search, so a match stranded there is caught
            # here rather than reaching the compiler.
            _expressions = [
                expression
                for expressions in (
                    node.columns,
                    node.aggregates if node.node_type in steps_with("aggregates") else None,
                    node.groups if node.node_type in steps_with("groups") else None,
                )
                for expression in (expressions or [])
            ]
            if node.node_type in _SUBQUERY_BEARING_ATTRS and get_all_nodes_of_type(
                _expressions, select_nodes=(NodeType.SUBQUERY,)
            ):
                raise UnsupportedSyntaxError(
                    "**EXISTS** and **IN** subqueries are supported in the **WHERE** "
                    "clause but not yet in the **SELECT** list."
                )

        context.collected_decorrelations = []
        return plan

    def _rewrite_filters(self, plan: LogicalPlan, filter_nids, *, plan_context) -> LogicalPlan:
        for filter_nid in filter_nids:
            # One predicate can hold several subqueries (`EXISTS (...) AND
            # x < (SELECT ...)`). Each pass removes exactly one, so keep going
            # until none remain — otherwise a SUBQUERY node survives into the
            # compiled expression and the engine fails on an unknown node type.
            #
            # EXISTS is drained first: it can delete the Filter outright (when the
            # existence test was the whole predicate), and a scalar pass would then
            # be looking at a node that is no longer in the plan.
            for finder, rewrite in (
                (_filter_find_exists, _decorrelate_exists),
                (_filter_find_in, _decorrelate_in),
                (_filter_find_subquery, _decorrelate),
            ):
                while (
                    filter_nid in plan
                    and plan[filter_nid].node_type == LogicalPlanStepType.Filter
                    and finder(plan[filter_nid].condition)[0] is not None
                ):
                    plan = rewrite(plan, filter_nid, self.telemetry, plan_context=plan_context)
        return plan

    def _rewrite_projects(self, plan: LogicalPlan, project_nids, *, plan_context) -> LogicalPlan:
        for project_nid in project_nids:
            # A SELECT list can hold several scalar subqueries — Q09's shape puts
            # three in a single CASE (WHEN/THEN/ELSE) and repeats that CASE five
            # times. Each pass removes exactly one; keep going until none remain.
            # Existence first, for the same reason `_rewrite_filters` drains EXISTS
            # before scalars: it can replace the whole expression it sits in, and a
            # scalar pass would then be looking at a tree that no longer exists.
            while project_nid in plan and _node_has_existence(plan[project_nid]):
                plan = _decorrelate_projection_existence(
                    plan, project_nid, self.telemetry,
                    plan_context=plan_context,
                )
            while project_nid in plan and _node_has_subquery(plan[project_nid]):
                plan = _decorrelate_projection(
                    plan, project_nid, self.telemetry, plan_context=plan_context
                )
        return plan


def _unkeyable_correlation_error(inner_key, inner_relations) -> UnsupportedSyntaxError:
    """
    Why this correlation expression cannot become a join key.

    Three different causes reach here and they need three different fixes, so
    they get three different messages — a single "not supported" would tell the
    author to rewrite the wrong half of their predicate.
    """
    rendered = format_expression(inner_key)
    identifiers = get_all_nodes_of_type(inner_key, (NodeType.IDENTIFIER,))
    inner_side = [
        identifier
        for identifier in identifiers
        if not _is_outer(identifier) and identifier.source in inner_relations
    ]
    if not inner_side:
        return UnsupportedSyntaxError(
            f"A correlated **EXISTS**/**IN** subquery correlates on `{rendered}`, which "
            "reads no column of the subquery. A correlation must link a column of the "
            "subquery to a column of the outer query."
        )
    if len(inner_side) != len(identifiers):
        return UnsupportedSyntaxError(
            f"A correlated **EXISTS**/**IN** subquery correlates on `{rendered}`, an "
            "expression over columns of BOTH the subquery and the outer query. Only an "
            "expression over the subquery's own columns can become a join key; write the "
            "outer part on the other side of the equality."
        )
    return UnsupportedSyntaxError(
        f"A correlated **EXISTS**/**IN** subquery correlates on `{rendered}`, which the "
        "subquery cannot supply as a column — it is an aggregate, or its value is not a "
        "function of its inputs. Compute it in a subquery of its own and correlate on "
        "that column instead."
    )


def _relation_node_supplying(inner_plan: LogicalPlan, expression):
    """
    The node of `inner_plan` nearest the leaves whose bound schema supplies every
    column `expression` reads, or None when no single node does.

    Nearest the leaves on purpose: the materialising Project goes directly above
    the relation that feeds the expression, so the computed column is an ordinary
    input to everything above it — a Filter can still be pushed past it, and an
    Aggregate can group by it. Projecting at the top of the subquery instead would
    put it above the aggregate that has to consume it.
    """
    identifiers = get_all_nodes_of_type(expression, (NodeType.IDENTIFIER,))
    if not identifiers or any(identifier.schema_column is None for identifier in identifiers):
        # Unbound: no identity to look for, so no node can be shown to supply it.
        return None
    identities = {identifier.schema_column.identity for identifier in identifiers}

    deepest = None
    stack = [inner_plan.exit_point()]
    seen: set = set()
    while stack:
        nid = stack.pop()
        if nid in seen:
            continue
        seen.add(nid)
        node = inner_plan[nid]
        schema = node.schema if node.node_type in steps_with("schema") else None
        if schema is not None and identities <= {column.identity for column in schema.columns}:
            deepest = nid
        # A Subquery is a NAMING boundary, not a pass-through: a column projected
        # below it is not one of the columns it exports, so a materialised key put
        # there resolves to nothing above it ("projecting a column the engine could
        # not resolve here"). Search stops at one and projects on top of it.
        if node.node_type == LogicalPlanStepType.Subquery:
            continue
        for child, _target, _relation in inner_plan.ingoing_edges(nid):
            stack.append(child)
    return deepest


def _materialize_inner_key(inner_plan: LogicalPlan, inner_key):
    """
    Turn a correlation key that is an EXPRESSION of the subquery's own columns
    into an ordinary column key, by projecting it on the inner leg.

        EXISTS (SELECT 1 FROM q WHERE CAST(q.id AS VARCHAR) = p.name)

    `extract_join_fields` attributes a key to a leg by its relation name, and an
    expression names none — every join built here would then come out with key
    lists shorter than its pair list and be refused as an internal-state error.
    Projecting the expression as a real column on the leg that computes it is the
    same rewrite `JoinKeyMaterializationStrategy` performs for an ON-clause
    operand, and it is that module's primitive doing the work here — one
    materialisation, not a second spelling of it.

    Done in `_lift_correlations` because that is the ONE producer of key pairs:
    every consumer (SEMI/ANTI, existence, the COUNT boolean, the scalar join)
    then sees an ordinary column and needs no expression-aware path of its own.

    Only the INNER side is materialised. An expression on the OUTER side is not
    recognised as a correlation by `_split_correlations` at all, and is refused
    there — deliberately out of scope here.
    """
    if inner_key is None or inner_key.node_type == NodeType.IDENTIFIER:
        return inner_key

    inner_relations, _schemas = _collect_relations(inner_plan, inner_plan.exit_point())
    # THE shared hoistability decision — an aggregate, a subquery, a volatile
    # function or an expression straddling the correlation boundary all come back
    # as "no" here, and none of them can key a join whatever we project.
    leg = hoistable_operand_leg(inner_key, [], sorted(inner_relations))
    child_nid = (
        _relation_node_supplying(inner_plan, inner_key) if leg == "right" else None
    )
    if child_nid is None:
        raise _unkeyable_correlation_error(inner_key, inner_relations)

    relation_names = sorted(
        {
            identifier.source
            for identifier in get_all_nodes_of_type(inner_key, (NodeType.IDENTIFIER,))
            if identifier.source is not None
        }
    )
    reference = materialize_operand_as_column(
        inner_plan, child_nid, inner_key, relation_names or sorted(inner_relations)
    )
    if reference is None:
        raise _unkeyable_correlation_error(inner_key, inner_relations)
    return reference


def _limit_above_correlation(inner_plan: LogicalPlan):
    """
    The nid of a Limit that consumes (directly or not) a filter referencing the
    outer query, else None.

    Lifting that filter into a join key moves the correlation ABOVE the Limit, so
    the Limit would count rows over every binding at once instead of per outer
    row (`EXISTS (... WHERE s.k = o.k LIMIT 1)` kept one outer row). A Limit
    below the correlated filter is unaffected and not reported.
    """
    frontier = [
        nid
        for nid, node in inner_plan.nodes(True)
        if node.node_type == LogicalPlanStepType.Filter
        and _find_outer_reference(node.condition) is not None
    ]
    seen = set()
    while frontier:
        nid = frontier.pop()
        if nid in seen:
            continue
        seen.add(nid)
        for _source, consumer_nid, _relation in inner_plan.outgoing_edges(nid):
            if inner_plan[consumer_nid].node_type == LogicalPlanStepType.Limit:
                return consumer_nid
            frontier.append(consumer_nid)
    return None


_CORRELATED_LIMIT_REFUSAL = (
    "A correlated subquery with **LIMIT** or **OFFSET** above its correlation is not "
    "supported: the limit would apply across all outer rows instead of per outer row. "
    "Remove the **LIMIT**/**OFFSET** (it does not change **EXISTS**/**IN** with "
    "**LIMIT** 1 or more), or for a scalar subquery use **ORDER BY** ... **LIMIT** 1."
)


def _key_pair(inner_plan: LogicalPlan, correlation):
    """`(inner_key, outer_key)` for a correlated equality."""
    if _is_outer(correlation.left):
        inner_key, outer_key = correlation.right, correlation.left
    else:
        inner_key, outer_key = correlation.left, correlation.right
    # An inner side that is an expression cannot name a leg; project it as a
    # real column of the subquery so every consumer sees an ordinary key.
    return _materialize_inner_key(inner_plan, inner_key), outer_key


def _lift_correlations(inner_plan: LogicalPlan, *, per_binding_limit_handled: bool = False):
    """
    Pull correlated equalities out of a subquery's own filters.

    Returns (key_pairs, residual) where key_pairs is [(inner_col, outer_col)] and
    residual is the conjunction of correlated NON-equality predicates that remain
    (or None). Uncorrelated predicates stay inside the subquery untouched.

    Orientation comes from the binder's resolution, not from the query text — see
    the module docstring.

    Refuses a Limit above a correlated filter (`_limit_above_correlation`) unless
    the caller sets `per_binding_limit_handled` — the scalar path, which rewrites
    `ORDER BY ... LIMIT 1` per binding and refuses any other Limit itself.
    """
    if not per_binding_limit_handled and _limit_above_correlation(inner_plan) is not None:
        raise UnsupportedSyntaxError(_CORRELATED_LIMIT_REFUSAL)

    correlations: list = []
    for inner_nid, inner_node in list(inner_plan.nodes(True)):
        if inner_node.node_type != LogicalPlanStepType.Filter:
            continue
        found, remaining = _split_correlations(inner_node.condition)
        if not found:
            continue
        correlations.extend(found)
        if remaining is None:
            inner_plan.remove_node(inner_nid, heal=True)
        else:
            inner_node.condition = remaining
            inner_node.columns = [
                column
                for column in (inner_node.columns or [])
                if not column.is_outer_reference
            ]

    key_pairs = [_key_pair(inner_plan, correlation) for correlation in correlations]

    # Whatever still points outwards is a correlated non-equality. Only that part
    # becomes the residual: a filter can mix a correlated conjunct with purely
    # local ones (`l3.l_suppkey <> l1.l_suppkey AND l3.l_receiptdate >
    # l3.l_commitdate`, canonical TPC-H Q21). Lifting the whole condition out
    # stranded the local conjuncts on the join, where predicate pushdown can no
    # longer reach the scan — Q21's `l3` scan read all 6.0M lineitem rows instead
    # of the 3.8M that satisfy the local test.
    residual = None
    for inner_nid, inner_node in list(inner_plan.nodes(True)):
        if inner_node.node_type != LogicalPlanStepType.Filter:
            continue
        if _find_outer_reference(inner_node.condition) is None:
            continue
        correlated, local = _split_outer_referencing(inner_node.condition)
        # Every filter's correlated part gates the match, not just the first one met.
        if residual is None:
            residual = correlated
        else:
            joined = And(do_not_create_column=True, arena=residual.arena)
            joined.left = residual
            joined.right = correlated
            residual = joined
        if local is None:
            inner_plan.remove_node(inner_nid, heal=True)
        else:
            inner_node.condition = local
            inner_node.columns = [
                column
                for column in (inner_node.columns or [])
                if not column.is_outer_reference
            ]

    return key_pairs, residual


def _decorrelate_in(plan: LogicalPlan, filter_nid: str, telemetry, *, plan_context) -> LogicalPlan:
    """
    Turn `x IN (subquery)` into a SEMI join and `x NOT IN` into a NULL-AWARE ANTI join.

    IN is EXISTS with one extra key: the membership test itself pairs the outer
    expression with the subquery's single output column. Any genuine correlation
    inside the subquery simply contributes further keys — which is why moving this
    here gains correlated `IN`, something the pre-bind rewrite never supported.

    NOT IN is null-aware and EXISTS is not: `x NOT IN (SELECT y ...)` yields nothing
    at all when any y is NULL, because `x <> NULL` is unknown rather than true. That
    is carried by the join TYPE (`left anti null-aware`), so it must not be
    "simplified" to a plain anti join.
    """
    filter_node = plan[filter_nid]
    in_node, replace_fn = _filter_find_in(filter_node.condition)
    if in_node is None:
        return plan

    negated = bool(in_node.negated)
    inner_plan = _consumable(in_node.right.value)

    if _returns_outer_value(inner_plan):
        return _decorrelate_in_of_outer_value(
            plan, filter_nid, inner_plan, in_node, replace_fn, telemetry,
            plan_context=plan_context,
        )

    # The subquery's single output column is one side of the membership test. This
    # is also the "exactly one column" rule for an IN subquery.
    membership_column = _output_column(inner_plan)
    # A computed output (`SELECT CASE ... END`) is minted into `$derived` and has no
    # origin, and a key reference with no source is attributed to neither leg — the
    # join then comes out with empty key lists and is rejected. Name the relation.
    if not membership_column.origin:
        # An alias row: the subquery's own column is not modified (architect
        # ruling 2026-09-27).
        membership_column = plan_context.columns.alias(
            membership_column,
            membership_column.name,
            aliases=membership_column.aliases,
            origin=[f"$in-{random_string(6)}"],
        )

    key_pairs, residual = _lift_correlations(inner_plan)
    membership = _reference_to(membership_column, plan_context.expressions)
    join_type = "left anti null-aware" if negated else "left semi"

    if negated and residual is not None:
        # The engine judges NULLs per group of equality keys, and a non-equality narrows
        # the group further. So the membership test joins the residual: an inner row
        # rules the outer row out unless `x = y` is known to be false.
        equals = Comparison(
            value="Eq", do_not_create_column=True, arena=plan_context.expressions)
        # Marked as outer so it is not asked of the subquery's projection.
        equals.left = _mark_outer(in_node.left)
        equals.right = _local_copy(membership)
        both = And(do_not_create_column=True, arena=plan_context.expressions)
        both.left = residual
        both.right = _unless_false(equals, plan_context)
        residual = both
        join_type = "left anti"
    else:
        # The membership pair is FIRST: the compiler reads it as such.
        key_pairs = [(membership, in_node.left)] + key_pairs

    return _build_filter_join(
        plan,
        filter_nid,
        inner_plan,
        remove=in_node,
        replace_fn=replace_fn,
        join_type=join_type,
        key_pairs=key_pairs,
        residual=residual,
        telemetry=telemetry,
        counter="optimization_decorrelate_in_subquery",
        replace_projection=False, plan_context=plan_context)


def _returns_outer_value(inner_plan: LogicalPlan) -> bool:
    """
    Is this a plain `SELECT <expression reading the outer row> FROM ...`?

    Grouped, aggregated, set-operation and `LIMIT n`/`OFFSET` subqueries are not: their
    rows depend on the value being returned, so `_output_column` refuses them.
    """
    projection = _projecting_node(inner_plan)
    if projection is None or projection.node_type != LogicalPlanStepType.Project:
        return False
    if len(projection.columns) != 1 or _find_outer_reference(projection.columns[0]) is None:
        return False
    if _aggregate_node(inner_plan)[1] is not None:
        return False
    # `LIMIT 0` is empty whatever the rows hold, so it alone is safe.
    return all(
        node.limit == 0 and not node.offset
        for _nid, node in inner_plan.nodes(True)
        if node.node_type == LogicalPlanStepType.Limit
    )


def _mark_outer(node):
    """Flag every column under `node` as the enclosing query's, for a join residual."""
    if node.node_type == NodeType.IDENTIFIER:
        return node.replace(is_outer_reference=True)
    return rewrite_children(node, _mark_outer, share=True)


def _decorrelate_in_of_outer_value(
    plan: LogicalPlan, filter_nid: str, inner_plan, in_node, replace_fn, telemetry, *, plan_context
) -> LogicalPlan:
    """
    `x IN (SELECT f(outer, inner) FROM ...)`: the returned value reads the outer row,
    so it cannot be a key of the subquery's relation. The membership test rides the
    join as a residual, checked per (outer row, inner row) pair:

        x IN (...)      ->  SEMI  JOIN ON <correlations> AND x = f
        x NOT IN (...)  ->  ANTI  JOIN ON <correlations> AND (x = f OR x IS NULL OR f IS NULL)

    The plain anti join is right for NOT IN: a pair matches exactly when `x <> f` is
    not TRUE. With no correlation there is no key, and every pair is compared.
    """
    arena = plan_context.expressions
    value = _projecting_node(inner_plan).columns[0]
    key_pairs, residual = _lift_correlations(inner_plan)

    membership = Comparison(value="Eq", do_not_create_column=True, arena=arena)
    membership.left = _mark_outer(in_node.left)
    membership.right = value
    if in_node.negated:
        membership = _unless_false(membership, plan_context)

    if residual is None:
        residual = membership
    else:
        joined = And(do_not_create_column=True, arena=arena)
        joined.left = residual
        joined.right = membership
        residual = joined

    # Nothing of the inner relation is read (`SELECT outer.x FROM t`): only whether
    # it has rows matters, and the returned value must not stay projected inside it.
    if not key_pairs and not _inner_columns_of(residual):
        for nid, node in list(inner_plan.nodes(True)):
            if node is _projecting_node(inner_plan):
                inner_plan.remove_node(nid, heal=True)
                break

    return _build_filter_join(
        plan,
        filter_nid,
        inner_plan,
        remove=in_node,
        replace_fn=replace_fn,
        join_type="left anti" if in_node.negated else "left semi",
        key_pairs=key_pairs,
        residual=residual,
        telemetry=telemetry,
        counter="optimization_decorrelate_in_subquery",
        replace_projection=True, plan_context=plan_context)


def _unless_false(membership, plan_context):
    """
    `x = y OR x IS NULL OR y IS NULL`: the pairs that rule an outer row out of a
    `NOT IN`, for a plain anti join whose residual carries the membership test.
    """
    arena = plan_context.expressions
    test = membership
    for operand in (membership.left, membership.right):
        is_null = UnaryOperator(arena=arena)
        is_null.value = "IsNull"
        is_null.centre = operand.copy()
        either = Or(do_not_create_column=True, arena=arena)
        either.left = test
        either.right = is_null
        test = either
    return test


def _decorrelate_exists(
    plan: LogicalPlan, filter_nid: str, telemetry, *, plan_context
) -> LogicalPlan:
    """
    Turn `EXISTS (subquery)` into a SEMI join and `NOT EXISTS` into an ANTI join.

    EXISTS is a boolean test, not a value: nothing from the subquery is read, so
    unlike the scalar case there is no output column to substitute and no
    aggregate to group. The existence test becomes the join itself, and the
    EXISTS node is simply removed from the predicate.
    """
    filter_node = plan[filter_nid]
    exists_node, replace_fn = _filter_find_exists(filter_node.condition)
    if exists_node is None:
        return plan

    negated = bool(exists_node.negated)
    subquery = exists_node.parameters[0]
    inner_plan = _consumable(subquery.value)

    key_pairs, residual = _lift_correlations(inner_plan)
    join_type = "left anti" if negated else "left semi"

    if not key_pairs:
        null_safe = _null_safe_correlations(residual)
        if null_safe is not None:
            key_pairs = [_key_pair(inner_plan, equality) for equality in null_safe]
            residual = None
            join_type += " not-distinct"

    if not key_pairs:
        raise UnsupportedSyntaxError(
            "**EXISTS** requires a correlated equality predicate linking the subquery to the "
            "outer query (e.g. **EXISTS** (**SELECT** 1 **FROM** T **WHERE** T.k = outer.k)). "
            "Uncorrelated **EXISTS** is not supported."
        )

    return _build_filter_join(
        plan,
        filter_nid,
        inner_plan,
        remove=exists_node,
        replace_fn=replace_fn,
        join_type=join_type,
        key_pairs=key_pairs,
        residual=residual,
        telemetry=telemetry,
        counter="optimization_decorrelate_exists_subquery",
        replace_projection=True, plan_context=plan_context)


def _not_top_level_error(remove) -> UnsupportedSyntaxError:
    """
    The shared refusal for an EXISTS/IN that neither the SEMI/ANTI top-level
    rewrite nor the boolean-value materialization (see
    `_materialize_boolean_value`) can express. Both callers surface the SAME
    message: from the query author's side these are one failure ("this shape
    is not supported"), and which of the two lowerings declined is an
    implementation detail, not something they can act on.
    """
    if _is_in_subquery(remove):
        keyword = "**IN**"
        # IN nested is lowered only uncorrelated - see `_materialize_in_membership`.
        nested = "provided it is not **NOT IN** and does not correlate with the outer query"
        example = (
            "**WHERE** x **NOT IN** (**SELECT** ...) rather than "
            "**WHERE** **NOT** (x **IN** (**SELECT** ...))"
        )
    else:
        keyword = "**EXISTS**"
        nested = (
            "provided it correlates only by equality to the immediately enclosing query "
            "(no non-equality correlation, no correlation reaching past the immediate "
            "enclosing scope)"
        )
        example = (
            "**WHERE** **NOT EXISTS** (**SELECT** ...) rather than "
            "**WHERE** **NOT** (**EXISTS** (**SELECT** ...))"
        )
    return UnsupportedSyntaxError(
        f"An {keyword} subquery is only supported as a top-level condition of the "
        f"**WHERE** clause, alone or **AND**ed with other conditions — or nested under "
        f"**OR**/**NOT**/a comparison, {nested}. Here it sits inside "
        f"another expression - under **NOT**, **OR**, **IS NULL**, or a comparison - and "
        f"neither decorrelation lowers that. Write it at the top level instead ({example})."
    )


def _build_filter_join(
    plan: LogicalPlan,
    filter_nid: str,
    inner_plan: LogicalPlan,
    remove,
    replace_fn,
    join_type: str,
    key_pairs,
    residual,
    telemetry,
    counter: str,
    replace_projection: bool,
    *,
    plan_context,
) -> LogicalPlan:
    """
    Replace a filtering subquery (EXISTS / IN) with a SEMI or ANTI join.

    Shared by both because they differ only in where the keys come from and which
    join type carries the semantics.
    """
    filter_node = plan[filter_nid]

    # The existence test BECOMES the join, so it has to come out of the predicate
    # — and `_split_out` can only take it out of a top-level AND chain. When it
    # cannot, the test is not gone from the tree — it is nested under NOT / OR /
    # IS NULL / a comparison — so the alternative lowering applies instead:
    # `_materialize_boolean_value` turns the SAME key pairs into a boolean VALUE
    # (a LEFT JOIN + COUNT, substituted in place) rather than a filtering join.
    # That function raises `_not_top_level_error` itself when its own, narrower
    # set of preconditions is not met.
    #
    # This is not a nicety. `_rewrite_filters` drives this rewrite with
    # `while finder(condition) is not None`, so a target that survives the
    # removal is found again on the next turn: the planner looped forever,
    # inserting another join node each time, with no error and no result. That
    # is what this guard replaces.
    if not _is_removable_conjunct(filter_node.condition, remove):
        return _materialize_boolean_value(
            plan,
            filter_nid,
            inner_plan,
            remove,
            replace_fn,
            join_type,
            key_pairs,
            residual,
            telemetry,
            counter,
            replace_projection, plan_context=plan_context)

    # The subquery must emit the join keys, and anything the residual reads (it is
    # evaluated per candidate pair). Target the node that defines the projection,
    # which is not always the exit — see _output_column.
    projection_node = _projecting_node(inner_plan)
    if projection_node is not None and projection_node.node_type == LogicalPlanStepType.Project:
        wanted = [_local_copy(inner_key) for inner_key, _ in key_pairs]
        seen = {column.schema_column.identity for column in wanted}
        for column in _inner_columns_of(residual):
            if column.schema_column is not None and column.schema_column.identity not in seen:
                seen.add(column.schema_column.identity)
                wanted.append(_local_copy(column))
        if replace_projection:
            # EXISTS projects `SELECT 1`; the literal is useless to match on, so the
            # projection is replaced outright by the keys.
            projection_node.columns = wanted
        else:
            # IN already projects the membership column, and its projection may be
            # feeding something above it (a HAVING filter reads columns the Project
            # passes through — canonical TPC-H Q18). Only ADD what is missing.
            existing = {
                column.schema_column.identity
                for column in (projection_node.columns or [])
                if column.schema_column is not None
            }
            projection_node.columns = list(projection_node.columns or []) + [
                column
                for column in wanted
                if column.schema_column is not None
                and column.schema_column.identity not in existing
            ]

    # --- graft the subquery in as the join's right-hand relation --------------
    outer_relations: set = set()
    outer_schemas: dict = {}
    for provider, _target, _relation in plan.ingoing_edges(filter_nid):
        found_relations, found_schemas = _collect_relations(plan, provider)
        outer_relations |= found_relations
        outer_schemas.update(found_schemas)

    # A correlation reaching past the immediate enclosing scope names a relation
    # that is on neither leg here, so it cannot be a key of THIS join. It is
    # bound on the ancestor SEMI/ANTI join that owns the relation instead —
    # sound because existence absorbs multiplicity:
    #     EXISTS(o: P ∧ EXISTS(l: Q))  ≡  EXISTS((o,l): P ∧ Q)
    # To let the carried inner column flow up, this join is converted from SEMI
    # to a plain INNER join (SEMI emits left-side columns only); the witness-pair
    # duplication that introduces is collapsed again by the ancestor's existence
    # test. `_defer_existence_to_ancestor` verifies the absorption argument holds
    # (only Filter/Project between, ancestor is SEMI/ANTI) and refuses otherwise.
    local_pairs = []
    deferred_pairs = []
    for inner_key, outer_key in key_pairs:
        if _key_relation(outer_key) in outer_relations:
            local_pairs.append((inner_key, outer_key))
        else:
            deferred_pairs.append((inner_key, outer_key))

    inner_exit = inner_plan.exit_point()
    plan.absorb(inner_plan)
    inner_relations, inner_schemas = _collect_relations(plan, inner_exit)
    # Any relation named by a key that this leg supplies must be known as one of
    # its names, or the key resolves to neither side (see the `$in-` stamp above).
    for inner_key, _outer_key in key_pairs:
        origin = inner_key.schema_column.origin if inner_key.schema_column is not None else None
        if origin:
            inner_relations.update(origin)

    def _skip_level_refusal(reason: str):
        names = ", ".join(
            f"`{_source_column_or_expression(outer_key)}`" for _, outer_key in deferred_pairs
        )
        return UnsupportedSyntaxError(
            f"A correlated EXISTS/IN subquery correlates on {names}, which belongs to a "
            f"scope further out than the subquery enclosing it; {reason}."
        )

    if deferred_pairs:
        # Only a positive existence test (SEMI) can be converted to INNER — the
        # flattening identity does not hold through this join's own negation.
        if join_type != "left semi":
            raise _skip_level_refusal("NOT EXISTS / NOT IN cannot carry such a correlation")
        # A residual is evaluated per candidate pair INSIDE the semi probe; after
        # the conversion there is no probe to ride on. Unbuilt, so refuse.
        if residual is not None:
            raise _skip_level_refusal(
                "combining it with a correlated non-equality is not supported"
            )

    # A skip-level reference can also hide in the residual, where the outer
    # markers are about to be cleared — it would then be evaluated against a
    # column no leg carries. Refuse while the cause is still legible.
    for column in _all_columns_of(residual):
        if _is_outer(column) and column.source not in outer_relations:
            raise UnsupportedSyntaxError(
                f"A correlated **EXISTS**/IN subquery correlates on `{column.source_column}` "
                "through a non-equality predicate, and that column belongs to a scope "
                "further out than the subquery enclosing it. This is not supported."
            )

    on_condition = None
    for inner_key, outer_key in local_pairs:
        equals = Comparison(
            value="Eq", do_not_create_column=True, 
        arena=plan_context.expressions)
        equals.left = _local_copy(outer_key)
        equals.right = _local_copy(inner_key)
        if on_condition is None:
            on_condition = equals
        else:
            conjunction = And(do_not_create_column=True, arena=plan_context.expressions)
            conjunction.left = on_condition
            conjunction.right = equals
            on_condition = conjunction

    join = JoinStep()
    # The SEMI→INNER conversion for deferred correlations (see above). With no
    # local key at all the converted join has nothing to hash on, and the engine
    # admits zero-key joins only as CROSS — which is the correct semantics here:
    # every (outer row, carried value) pair is a candidate witness.
    if deferred_pairs:
        join.type = "inner" if local_pairs else "cross join"
    else:
        join.type = join_type
    join.on = on_condition
    join.using = None
    # Every column the join reads, keys AND residual. The residual is evaluated
    # inside the existence test but lives on the node rather than in `on`, so
    # omitting its columns here hides them from projection pushdown, which then
    # prunes them off BOTH legs and the engine cannot evaluate the residual.
    # A deferred pair contributes its INNER column only — the outer one is not on
    # either leg here; it still has to be listed or projection pushdown prunes
    # the carried column off this leg before the ancestor join can bind it.
    join.columns = (
        [
            column
            for pair in local_pairs
            for column in (_local_copy(pair[1]), _local_copy(pair[0]))
        ]
        + [_local_copy(inner_key) for inner_key, _outer_key in deferred_pairs]
        + [_local_copy(column) for column in _all_columns_of(residual)]
    )
    join.left_relation_names = sorted(outer_relations)
    join.right_relation_names = sorted(inner_relations)
    join.all_relations = outer_relations | inner_relations
    join.schemas = {**outer_schemas, **inner_schemas}
    if local_pairs:
        join.left_columns, join.right_columns, _unkeyed = extract_join_fields(
            on_condition, join.left_relation_names, join.right_relation_names
        )
        # Every local pair names both legs by construction; a shortfall means a
        # key that cannot be a key here slipped through — the silent-wrong-answer
        # case this partition exists to prevent.
        if len(join.left_columns) != len(local_pairs):
            raise InvalidInternalStateError(
                "decorrelation built a join key naming a relation that is on neither leg"
            )
    else:
        join.left_columns, join.right_columns = [], []
    # A correlated NON-equality cannot be a join key, and it cannot be a post-join
    # filter either: SEMI/ANTI emit rows already collapsed to existence, so the
    # inner side is gone by then. It rides on the join and is evaluated per
    # candidate (build, probe) pair inside the existence test — see
    # SemiAntiProbeOperator in native_join2.hpp.
    join.residual = _clear_outer_markers(residual) if residual is not None else None

    # The existence test IS the join now, so drop it from the predicate. The
    # guard at the top of this function already established that this succeeds;
    # the flag is read rather than discarded because a silently-not-removed
    # target is precisely what made the driving loop non-terminating.
    removed, remaining = _split_out(filter_node.condition, remove)
    if not removed:
        raise InvalidInternalStateError(
            "decorrelation could not remove the subquery from the predicate it had already "
            "converted into a join"
        )

    if remaining is None:
        # Nothing left to filter: the Filter node BECOMES the join, in place.
        # Deleting it and healing instead leaves other passes holding a node id
        # that no longer resolves (redundant_operators then reads None.alias).
        plan[filter_nid] = join
        _label_inserted_join_legs(plan, filter_nid, inner_exit)
        join_nid = filter_nid
    else:
        filter_node.condition = remaining
        filter_node.columns = [
            column
            for column in (filter_node.columns or [])
            if column.node_type == NodeType.IDENTIFIER
        ]
        join_nid = plan.insert_node_before(join, filter_nid)
        _label_inserted_join_legs(plan, join_nid, inner_exit)

    # Bind deferred correlations on the ancestor existence join. Must run AFTER
    # insertion — the walk starts from this join's position in the plan. The
    # SEMI→INNER conversion is already committed, so an unbindable pair means the
    # plan is unsound and the query must be refused, not answered.
    for inner_key, outer_key in deferred_pairs:
        if not _defer_existence_to_ancestor(plan, join_nid, inner_key, outer_key):
            raise _skip_level_refusal(
                "no enclosing EXISTS/IN provides that relation through a path this "
                "rewrite can carry it (only filters and projections may sit between)"
            )

    telemetry.increase(counter, 1)
    return plan


def _synthesize_count_aggregate(inner_plan: LogicalPlan, groups: list, *, plan_context):
    """
    Append `COUNT(*) [GROUP BY <groups>]` to `inner_plan`; return
    (aggregate nid, relation name, a factory for references to the count).

    Post-bind construction: nothing re-runs the binder over a node built here, so
    `schema_column` / `.schema` are laid down in their already-bound shape.

    Shared by the two lowerings that answer existence with a count — the
    WHERE-clause boolean-value materialization (correlated: grouped by the
    correlation keys, reached by a LEFT JOIN) and the SELECT-list UNCORRELATED
    EXISTS (no groups: one row, cross joined). They differ in what they join the
    result with, not in what they count.
    """
    count_relation = f"$exists-{random_string(6)}"
    count_schema_column = plan_context.columns.relation_column(
        count_relation,
        "$count",
        column_type=_lt.INT64,
    )

    def _count_reference() -> LogicalColumn:
        return LogicalColumn(
            node_type=NodeType.IDENTIFIER,
            source_column=count_schema_column.name,
            source=count_relation,
            schema_column=count_schema_column,
            arena=plan_context.expressions,
        )

    count_node = Aggregator(
        value="COUNT",
        parameters=[Wildcard(arena=plan_context.expressions)],
        schema_column=count_schema_column,
        do_not_create_column=True,
        arena=plan_context.expressions,
    )

    # No groups is an UNGROUPED aggregate, a different node type — and the one
    # whose exactly-one-row property is structural, which is what lets the
    # SELECT-list caller cross join to it without a cardinality guard.
    aggregate = AggregateAndGroupStep() if groups else AggregateStep()
    aggregate.aggregates = [count_node]
    aggregate.groups = groups
    aggregate.projection = [count_node] + groups
    aggregate.columns = [count_node] + groups
    aggregate.schema = RelationSchema(name=count_relation, columns=[count_schema_column])

    inner_exit = inner_plan.exit_point()
    agg_nid = inner_plan.insert_node_after(aggregate, inner_exit)
    return agg_nid, count_relation, _count_reference


def _materialize_boolean_value(
    plan: LogicalPlan,
    filter_nid: str,
    inner_plan: LogicalPlan,
    remove,
    replace_fn,
    join_type: str,
    key_pairs,
    residual,
    telemetry,
    counter: str,
    replace_projection: bool,
    *,
    plan_context,
) -> LogicalPlan:
    """
    Turn a non-removable EXISTS/IN into a boolean VALUE, substituted in place.

    `_build_filter_join`'s SEMI/ANTI rewrite can only replace a TOP-LEVEL AND'd
    conjunct: the existence test IS the join, and a join filters rows, so it
    cannot sit under OR / NOT / a comparison. This is the lowering for exactly
    that remaining shape (TPC-DS Q10/Q35: `AND (EXISTS (...) OR EXISTS (...))`;
    Q45: `(x IN (...) OR y IN (subquery))`):

        outer WHERE ... (EXISTS (SELECT ... WHERE inner.k = outer.k) OR ...)
    ->  outer LEFT OUTER JOIN (SELECT k, COUNT(*) c FROM inner GROUP BY k)
          ON outer.k = k
        WHERE ... (c IS NOT NULL OR ...)

    The correlation key(s) are grouped and counted, then reached by a LEFT
    JOIN rather than the SEMI/ANTI join the top-level rewrite uses: a LEFT
    JOIN lets a non-matching outer row SURVIVE (with `c` NULL) so the rest of
    the boolean expression still gets to evaluate it, instead of the whole
    row silently vanishing the way an INNER or SEMI/ANTI join would drop it —
    which is exactly the mistake this path exists to avoid making. `c IS NOT
    NULL` is then substituted for the EXISTS/IN node, in place, via
    `replace_fn` (`c IS NULL` for NOT EXISTS). GROUP BY is what makes the
    join not multiply the outer row: without it, a correlation key matching N
    inner rows would duplicate the outer row N times, corrupting every OTHER
    clause of the surrounding query, not just this one boolean test.

    That lowering is for EXISTS only. `c IS NOT NULL` is TRUE or FALSE, and IN is
    three-valued - under NOT or IS NULL the difference is the answer - so an IN
    goes to `_materialize_in_membership` instead.

    Deliberately narrower than the SEMI/ANTI path, because none of it can be
    proven sound without support this rewrite does not build:
      - NOT IN (`join_type == "left anti null-aware"`) is refused. Its
        NULL-aware "any NULL in the list makes every row UNKNOWN" semantics
        has no equivalent expressed here — COUNT(*) cannot distinguish "zero
        matching rows" from "zero matching rows because one was NULL".
      - A correlated non-equality (`residual`) is refused. It used to ride
        the SEMI/ANTI probe as a per-candidate-pair test
        (`SemiAntiProbeOperator`); there is no such probe once this is a
        plain GROUP BY + JOIN.
      - A correlation reaching past the immediate enclosing scope (a key
        pair whose outer side names a relation this Filter's own inputs do
        not supply) is refused. `_defer_existence_to_ancestor`'s
        SEMI→INNER absorption argument
        (`EXISTS(o: P ∧ EXISTS(l: Q)) ≡ EXISTS((o,l): P ∧ Q)`) is proved for
        SEMI/ANTI only, not for a LEFT JOIN carrying a COUNT.
    Each refusal raises the SAME error `_build_filter_join` would have — from
    the query author's side this is one failure, and which lowering declined
    is not theirs to know.
    """
    filter_node = plan[filter_nid]

    # The LEFT JOIN below compares with `=`, so it cannot carry a null-safe key either.
    if join_type == "left anti null-aware" or join_type.endswith("not-distinct"):
        raise _not_top_level_error(remove)
    if residual is not None:
        raise _not_top_level_error(remove)

    if _is_in_subquery(remove):
        return _materialize_in_membership(
            plan, filter_nid, inner_plan, remove, replace_fn, key_pairs, telemetry, counter
        )

    negated = join_type == "left anti"

    outer_relations: set = set()
    outer_schemas: dict = {}
    for provider, _target, _relation in plan.ingoing_edges(filter_nid):
        found_relations, found_schemas = _collect_relations(plan, provider)
        outer_relations |= found_relations
        outer_schemas.update(found_schemas)

    if any(_key_relation(outer_key) not in outer_relations for _inner_key, outer_key in key_pairs):
        raise _not_top_level_error(remove)

    # The correlation key(s) have to survive the subquery's OWN projection to reach
    # the aggregate below — EXISTS's `SELECT 1` (or `SELECT *`) is a real Project
    # node that narrows the stream to whatever it lists, same as `_build_filter_join`
    # handles for the SEMI/ANTI path (see `replace_projection` there). Skipping this
    # is what "a GROUP BY key the engine could not resolve here" looks like: the key
    # is bound and correctly identified, but the physical Project already dropped it
    # before the (also physical) aggregate below ever saw it.
    projection_node = _projecting_node(inner_plan)
    if projection_node is not None and projection_node.node_type == LogicalPlanStepType.Project:
        wanted = [_local_copy(inner_key) for inner_key, _ in key_pairs]
        if replace_projection:
            # EXISTS projects `SELECT 1`/`SELECT *`; nothing above reads it (the
            # materialized value substitutes the whole EXISTS node), so the keys
            # replace the projection outright — same as the SEMI/ANTI path.
            projection_node.columns = wanted
        else:
            # IN already projects the membership column (`_output_column`, above);
            # only ADD what correlation contributes beyond it.
            existing = {
                column.schema_column.identity
                for column in (projection_node.columns or [])
                if column.schema_column is not None
            }
            projection_node.columns = list(projection_node.columns or []) + [
                column
                for column in wanted
                if column.schema_column is not None
                and column.schema_column.identity not in existing
            ]

    # --- synthesize COUNT(*) GROUP BY <correlation key(s)> ---------------------
    # This is post-bind construction, same as `_rewrite_order_limit_to_row_number`'s
    # ROW_NUMBER window above: nothing re-runs the binder over a node built here, so
    # `schema_column` / `.schema` have to be laid down in their already-bound shape.
    groups = []
    seen_identities = set()
    for inner_key, _outer_key in key_pairs:
        identity = inner_key.schema_column.identity
        if identity in seen_identities:
            continue
        seen_identities.add(identity)
        groups.append(inner_key)

    agg_nid, count_relation, _count_reference = _synthesize_count_aggregate(
        inner_plan, groups, plan_context=plan_context
    )

    # --- ON condition: every key pair is local by construction (checked above) -
    on_condition = None
    for inner_key, outer_key in key_pairs:
        equals = Comparison(
            value="Eq", do_not_create_column=True, 
        arena=plan_context.expressions)
        equals.left = _local_copy(outer_key)
        equals.right = _local_copy(inner_key)
        if on_condition is None:
            on_condition = equals
        else:
            conjunction = And(do_not_create_column=True, arena=plan_context.expressions)
            conjunction.left = on_condition
            conjunction.right = equals
            on_condition = conjunction

    # --- graft the subquery in as a LEFT OUTER join's right leg ---------------
    plan.absorb(inner_plan)
    inner_relations, inner_schemas = _collect_relations(plan, agg_nid)
    inner_relations.add(count_relation)
    # An IN's membership key can be a computed inner expression minted with a
    # synthetic `$in-...` origin (see `_decorrelate_in`) rather than a plain
    # column of a scanned relation — that origin has to be a known name of this
    # leg too, or the key resolves to neither side (mirrors `_build_filter_join`).
    for inner_key, _outer_key in key_pairs:
        origin = inner_key.schema_column.origin if inner_key.schema_column is not None else None
        if origin:
            inner_relations.update(origin)

    join = JoinStep()
    join.type = "left outer"
    join.on = on_condition
    join.using = None
    join.columns = [
        column
        for pair in key_pairs
        for column in (_local_copy(pair[1]), _local_copy(pair[0]))
    ] + [_count_reference()]
    join.left_relation_names = sorted(outer_relations)
    join.right_relation_names = sorted(inner_relations)
    join.all_relations = outer_relations | inner_relations
    join.schemas = {**outer_schemas, **inner_schemas}
    join.left_columns, join.right_columns, _unkeyed = extract_join_fields(
        on_condition, join.left_relation_names, join.right_relation_names
    )
    if len(join.left_columns) != len(key_pairs):
        raise InvalidInternalStateError(
            "decorrelation built a join key naming a relation that is on neither leg"
        )

    join_nid = plan.insert_node_before(join, filter_nid)
    _label_inserted_join_legs(plan, join_nid, agg_nid)

    # --- substitute the EXISTS/IN node with the boolean value, in place -------
    # A LEFT JOIN's own "no match" NULL already encodes non-existence, so the
    # count's value is never read — only its NULL-ness — and no separate
    # COALESCE is needed. Reuses `remove`'s own (already bound, already BOOL)
    # schema_column rather than minting one: this node slots into a general
    # boolean expression exactly where `remove` sat, and computes the same value.
    substituted = UnaryOperator(arena=plan_context.expressions)
    substituted.value = "IsNull" if negated else "IsNotNull"
    substituted.schema_column = remove.schema_column
    substituted.centre = _count_reference()
    substituted.query_column = remove.query_column
    substituted.alias = remove.alias

    filter_node.condition = replace_fn(substituted)
    filter_node.columns = [
        column
        for column in (filter_node.columns or [])
        if column.node_type in FILTER_REFERENCED_NODE_TYPES
    ] + [_count_reference()]

    telemetry.increase(f"{counter}_materialized", 1)
    return plan


def _materialize_in_membership(
    plan: LogicalPlan,
    filter_nid: str,
    inner_plan: LogicalPlan,
    remove,
    replace_fn,
    key_pairs,
    telemetry,
    counter: str,
) -> LogicalPlan:
    """
    A non-removable `x IN (subquery)` as a THREE-valued boolean, substituted in place.

        outer WHERE ... NOT (x IN (SELECT y FROM inner)) ...
    ->  outer LEFT EXISTENCE JOIN inner ON x = y      (emits the IN node's flag)
        WHERE ... NOT (<flag>) ...

    IN is UNKNOWN when x is NULL, and when nothing matched while some y was NULL.
    `_materialize_boolean_value`'s `c IS NOT NULL` said FALSE for both, which NOT
    and IS NULL then turned into wrong rows - `NOT (x IN S)` returned every
    unmatched row where the answer was none. The existence join's three-valued
    flag is the one the SELECT-list path already computes for this same test
    (`_decorrelate_projection_existence`); this reuses it.

    Uncorrelated only - the SELECT-list path's limit, for its reason: how IN's
    three-valued rules combine with correlation keys (an existence test, not a
    membership test) is not worked out. `key_pairs` is the membership pair alone
    exactly when nothing correlated. NOT IN is refused before this is reached.
    """
    if len(key_pairs) != 1:
        raise _not_top_level_error(remove)

    filter_node = plan[filter_nid]
    flag = _graft_existence_join(
        plan,
        filter_nid,
        inner_plan,
        remove,
        key_pairs,
        None,
        False,
        True,
        False,
        _not_top_level_error(remove),
    )
    filter_node.condition = replace_fn(flag)
    filter_node.columns = [
        column
        for column in (filter_node.columns or [])
        if column.node_type in FILTER_REFERENCED_NODE_TYPES
    ] + [_reference_to(remove.schema_column, plan.plan_context.expressions)]

    telemetry.increase(f"{counter}_materialized", 1)
    return plan

def _all_columns_of(node):
    """Every identifier under `node`, from either side of the correlation."""
    if node is None:
        return []
    if node.node_type == NodeType.IDENTIFIER:
        return [node]
    found: list = []
    for child in node.children():
        found.extend(_all_columns_of(child))
    return found


def _inner_columns_of(node):
    """Every non-correlated identifier under `node`."""
    if node is None:
        return []
    if node.node_type == NodeType.IDENTIFIER:
        return [] if _is_outer(node) else [node]
    found: list = []
    for child in node.children():
        found.extend(_inner_columns_of(child))
    return found


def _clear_outer_markers(node):
    """
    Strip the correlated marker from a residual before it rides on the join.

    Both legs are ordinary inputs of the join by then, so a reference left flagged
    would read as still pointing out of scope.
    """
    if node is None:
        return None
    if node.node_type == NodeType.IDENTIFIER:
        return _local_copy(node) if _is_outer(node) else node
    return rewrite_children(node, _clear_outer_markers, share=True)


def _is_removable_conjunct(condition, target) -> bool:
    """
    Can `_split_out` take `target` out of `condition`?

    Mirrors `_split_out`'s search exactly, but does not mutate — so it can be
    asked BEFORE any of the rewrite's graph surgery has happened. `_split_out`
    edits the conjunction in place as it removes, and cannot be used twice as a
    look-before-you-leap.

    Only the whole condition, or a conjunct of a top-level AND chain, qualifies.
    A subquery nested under NOT / OR / IS NULL / a comparison does not, because
    the rewrite it feeds turns the test into a JOIN, and a join cannot express a
    disjunct or a negation of a row-level test.

    `_unwrap` runs at every level of the recursion, not just the top: parentheses
    are purely presentational (`(A AND B)` is the same conjunction as `A AND B`),
    so a user-written `x AND (y AND EXISTS (...))` must be seen as one flat
    AND chain. Without this, TPC-DS Q69's `AND (NOT EXISTS (...) AND NOT EXISTS
    (...))` was refused as "nested under NOT/OR" — it is neither, it is AND'ed,
    just parenthesized — because the NESTED node sat between the outer AND and
    the inner one and neither function's node_type check saw through it.
    """
    condition = _unwrap(condition)
    if condition is None:
        return False
    if condition is target:
        return True
    if condition.node_type == NodeType.AND:
        and_left, and_right = binary_operands(condition)
        return _is_removable_conjunct(and_left, target) or _is_removable_conjunct(
            and_right, target
        )
    return False


def _split_out(condition, target):
    """
    Remove `target` from a conjunction, without modifying the input tree.

    Returns (found, remaining); remaining is None when `target` was the whole
    predicate. `_is_removable_conjunct` answers the `found` question without
    mutating, and `_build_filter_join` asks it up front — a caller that ignores
    `found` and loops until the target is gone will never terminate.

    Unwraps NESTED at every recursion level, same reasoning as
    `_is_removable_conjunct` above — a parenthesized AND-of-ANDs is one flat
    chain, and the returned tree drops the now-meaningless parens rather than
    preserving them (nothing downstream renders SQL text from this tree).
    """
    condition = _unwrap(condition)
    if condition is None:
        return False, None
    if condition is target:
        return True, None
    if condition.node_type == NodeType.AND:
        and_left, and_right = binary_operands(condition)
        found_left, left = _split_out(and_left, target)
        found_right, right = _split_out(and_right, target)
        if not (found_left or found_right):
            return False, condition
        if left is None:
            return True, right
        if right is None:
            return True, left
        # A NEW AND node: `condition` is the Filter's own condition tree, which the
        # pre-optimization plan holds too. Editing it in place removed the conjunct
        # for every holder, leaving a Filter that had silently lost its EXISTS/IN
        # test with no join to replace it.
        return True, condition.replace(left=left, right=right)
    return False, condition


def _decorrelate(plan: LogicalPlan, filter_nid: str, telemetry, *, plan_context) -> LogicalPlan:
    filter_node = plan[filter_nid]
    subquery, _ = _filter_find_subquery(filter_node.condition)
    if subquery is None:
        return plan

    inner_plan = _consumable(subquery.value)

    # --- pull the correlation out of the subquery -----------------------------
    correlated_limit = _limit_above_correlation(inner_plan)
    key_pairs, residual = _lift_correlations(inner_plan, per_binding_limit_handled=True)

    # A scalar subquery yields a VALUE, so a correlated non-equality has nowhere to
    # go: unlike SEMI/ANTI there is no per-pair existence test to fold it into.
    # Reject it here, while the cause is still legible.
    if residual is not None:
        found = _find_outer_reference(residual)
        raise UnsupportedSyntaxError(
            "A correlated scalar subquery can only be decorrelated on equality "
            f"correlations; `{found.source_column if found else '?'}` correlates to the "
            "outer query through a non-equality predicate, which is not supported."
        )

    if not key_pairs:
        # Uncorrelated: the subquery does not depend on the outer row, so it is a
        # single value joined to every row — a cross join against a one-row relation.
        #
        # "One row" has to be established, not assumed: cross-joining a many-row
        # result would silently MULTIPLY the outer rows rather than raise the
        # "more than one row returned by a subquery" that SQL requires, and an
        # empty result would silently DROP every outer row where SQL says the
        # subquery IS NULL. `_guard_scalar_cardinality` establishes both at
        # runtime, at the subquery's materialization boundary in the engine.
        _guard_scalar_cardinality(inner_plan, telemetry)

    # A correlated subquery with no aggregate can still be provably one-row-per-
    # binding: `ORDER BY x LIMIT 1` — the top-1-per-group idiom. Rewritten to a
    # ranking window partitioned by the correlation keys (BTW2025 §4.4) BEFORE the
    # value column is read, so the plan is in its final shape.
    window_rewritten = False
    if key_pairs:
        _, aggregate = _aggregate_node(inner_plan)
        if aggregate is None:
            window_rewritten = _rewrite_order_limit_to_row_number(
                inner_plan, key_pairs, plan_context=plan_context
            )
    # Only the per-binding top-1 rewrite consumes a Limit above the correlation.
    if correlated_limit is not None and not window_rewritten:
        raise UnsupportedSyntaxError(_CORRELATED_LIMIT_REFUSAL)

    # Read the subquery's value column before the key widens the projection.
    value_column = _output_column(inner_plan)

    # What an outer row that matches no group must receive. Derived here for the same
    # reason: `_expose_key` is about to group the aggregate, and it is the ungrouped
    # one whose empty-input value (COUNT = 0, the rest NULL) SQL defines.
    empty_value = _empty_set_value(inner_plan, plan_context=plan_context) if key_pairs else None

    # Once decorrelated the subquery IS a relation, so its output column needs to
    # name one. An aggregate's output column has no origin (it is minted into the
    # `$derived` pseudo-schema), and a reference with no source belongs to neither
    # leg as far as the join operator is concerned — `HashedInnerJoinNode.supports`
    # rejects the join outright. This bites specifically when the value column
    # reaches the ON condition, which happens once cross-join-filter pushdown folds
    # `CROSS JOIN + WHERE x = <value>` into an equi-join.
    scalar_alias = f"$scalar-{random_string(6)}"
    if not value_column.origin:
        # The value read as a column of the decorrelated relation: an alias row,
        # the subquery's own column is not modified (architect ruling 2026-09-27).
        value_column = plan_context.columns.alias(
            value_column,
            value_column.name,
            aliases=value_column.aliases,
            origin=[scalar_alias],
        )

    for inner_key, _outer_key in key_pairs:
        if window_rewritten:
            # No aggregate to widen — the window's rank filter already guarantees
            # one row per key; the key only has to survive the projections.
            _expose_key_without_aggregate(inner_plan, inner_key)
        else:
            _expose_key(inner_plan, inner_key)

    # --- the subquery's value becomes an ordinary column ----------------------
    filter_node.condition = _replace_every(
        filter_node.condition, subquery, lambda: _reference_to(value_column, plan_context.expressions)
    )
    filter_node.columns = [
        column
        for column in (filter_node.columns or [])
        if column.node_type in FILTER_REFERENCED_NODE_TYPES
    ] + [_reference_to(value_column, plan_context.expressions)]

    # --- graft the subquery in as a joined relation ---------------------------
    # Capture the outer leg BEFORE rewiring: insert_node_before moves every
    # provider of the filter onto the join, so this is the join's left input.
    outer_relations: set = set()
    outer_schemas: dict = {}
    # The provider's OWN declared output columns, for the narrow-back Project
    # below — `outer_schemas` walks the whole subtree beneath it
    # (`_collect_relations`), which is the wrong shape here: that would restore
    # every base relation's raw columns instead of exactly what fed the filter.
    # This runs before ProjectionPushdownStrategy (see optimizer/__init__.py's
    # ordering), so `provider.columns` is still whatever the binder declared —
    # a Project's own SELECT list, in its original order, before anything below
    # it has narrowed or reordered it.
    #
    # `.columns` ONLY means "declared output columns" on a Project. On a Join it
    # is the join KEY list, on a Filter the columns the predicate references —
    # neither describes the stream's shape. Reading it from those nodes builds a
    # narrow-back that DROPS columns the consumer asked for: TPC-H Q20's filter
    # sits directly on a LEFT SEMI JOIN, whose `.columns` is `[ps_partkey,
    # p_partkey]`, so the narrow-back deleted the `ps_suppkey` its parent
    # Project selects and the query died in the compiler ("projecting a column
    # the engine could not resolve here"). Nodes carrying a bound `.schema`
    # (Scan/Subquery/Aggregate) declare their shape there and are read below.
    # Anything else contributes nothing and is left un-narrowed — the shape the
    # rewrite had before the narrow-back existed.
    pre_decorrelation_columns: list = []
    for provider, _target, _relation in plan.ingoing_edges(filter_nid):
        found_relations, found_schemas = _collect_relations(plan, provider)
        outer_relations |= found_relations
        outer_schemas.update(found_schemas)
        provider_node = plan[provider]
        if provider_node.node_type == LogicalPlanStepType.Project:
            pre_decorrelation_columns.extend(provider_node.columns or [])
        provider_schema = (
            provider_node.schema if provider_node.node_type in steps_with("schema") else None
        )
        if provider_schema is not None:
            pre_decorrelation_columns.extend(
                _reference_to(col, plan_context.expressions) for col in provider_schema.columns
            )

    # A correlation whose outer column belongs to THIS join's left leg can be a key
    # here. One reaching further out — to a grandparent scope — cannot: that
    # relation is not below this join, so the equality names a leg that does not
    # exist and is quietly discarded from the key lists. Those are deferred to the
    # ancestor join that does own the relation, once this join is in the plan.
    local_pairs = []
    deferred_pairs = []
    for inner_key, outer_key in key_pairs:
        if _key_relation(outer_key) in outer_relations:
            local_pairs.append((inner_key, outer_key))
        else:
            deferred_pairs.append((inner_key, outer_key))

    # INNER drops an outer row with no matching group; SQL gives that row the
    # aggregate's empty-set value instead. The two agree exactly when the predicate
    # above rejects that value anyway (TPC-H Q2/Q17/Q20: MIN/AVG/SUM compared with
    # `=`/`<`, NULL is UNKNOWN and WHERE drops the row), which is the only case the
    # cheaper INNER join is kept for. Everything else, including anything this cannot
    # prove, keeps every outer row with a LEFT OUTER join.
    join_type = "inner"
    if local_pairs and not _unmatched_row_is_dropped(
        filter_node.condition, value_column, empty_value, plan_context=plan_context
    ):
        if deferred_pairs:
            raise UnsupportedSyntaxError(
                "A correlated scalar subquery that correlates to a scope further out than "
                "the subquery enclosing it cannot be combined with a predicate that "
                "accepts the empty-group value (COUNT = 0, IS NULL, COALESCE, ...): the "
                "outer rows with no match cannot be preserved across the ancestor join. "
                "This nesting is not supported."
            )
        if empty_value is None:
            raise UnsupportedSyntaxError(
                "A correlated scalar subquery's value for an outer row with no matching "
                "rows cannot be determined for this subquery, and the predicate on it "
                "accepts that value. Rewrite using **EXISTS** or a LEFT JOIN to a "
                "grouped subquery."
            )
        join_type = "left outer"
        if empty_value.value is not None:
            # A node per position: an expression node shared between positions is the
            # trap `_replace_every` documents.
            filter_node.condition = _substitute(
                filter_node.condition,
                lambda n: _reads_column(n, value_column),
                lambda _n: _empty_value_case(
                    value_column, local_pairs[0][0], empty_value, plan_context=plan_context
                ),
            )
            filter_node.columns = list(filter_node.columns or []) + [
                _local_copy(local_pairs[0][0])
            ]

    # Narrow the aggregate to the keys the join above can actually consume. Must run
    # while `inner_plan` is still separate — after the merge below there is no inner
    # plan left to graft into — and after `_expose_key`, which is what makes the
    # aggregate grouped in the first place.
    if local_pairs and _reduce_aggregate_input(
        plan, filter_nid, inner_plan, local_pairs, plan_context=plan_context
    ):
        telemetry.optimization_decorrelate_aggregate_reduced += 1

    inner_exit = inner_plan.exit_point()
    plan.absorb(inner_plan)
    inner_relations, inner_schemas = _collect_relations(plan, inner_exit)
    # The alias stamped onto the value column above has to be a known name of this
    # leg, or a reference carrying it still resolves to neither side.
    inner_relations.add(scalar_alias)

    on_condition = None
    for inner_key, outer_key in local_pairs:
        equals = Comparison(
            value="Eq", do_not_create_column=True, 
        arena=plan_context.expressions)
        equals.left = _local_copy(outer_key)
        equals.right = _local_copy(inner_key)
        if on_condition is None:
            on_condition = equals
        else:
            conjunction = And(do_not_create_column=True, arena=plan_context.expressions)
            conjunction.left = on_condition
            conjunction.right = equals
            on_condition = conjunction

    join = JoinStep()
    # No correlation means no key to join on: the subquery is one value attached
    # to every outer row, which is exactly a cross join.
    join.type = join_type if local_pairs else "cross join"
    join.on = on_condition
    join.using = None
    # The join's referenced columns. This must be populated: projection pushdown
    # only harvests a node's identities when `node.columns` is truthy, so leaving
    # it empty hides the join keys from that pass, which then prunes the key out
    # of the subquery's projection and leaves the build side unable to supply it.
    # A cross join has no keys, so the subquery's VALUE column takes that role —
    # it is the only thing the outer query needs from that leg.
    # A deferred pair contributes its INNER column only: the outer one is not on
    # either leg here. It still has to be listed or projection pushdown prunes the
    # carried column off this leg before the ancestor join can bind it.
    join.columns = (
        [
            column
            for pair in local_pairs
            for column in (_local_copy(pair[1]), _local_copy(pair[0]))
        ]
        + [_local_copy(inner_key) for inner_key, _outer_key in deferred_pairs]
    ) or [_reference_to(value_column, plan_context.expressions)]
    join.left_relation_names = sorted(outer_relations)
    join.right_relation_names = sorted(inner_relations)
    join.all_relations = outer_relations | inner_relations
    join.schemas = {**outer_schemas, **inner_schemas}

    # The binder derives a join's key lists from its ON condition, but it ran
    # before this join existed and nothing recomputes them later — so they are
    # derived here, with the same helper, or the engine rejects the join for
    # having unaligned keys.
    if local_pairs:
        join.left_columns, join.right_columns, _unkeyed = extract_join_fields(
            on_condition, join.left_relation_names, join.right_relation_names
        )
        # Every local pair names both legs by construction, so the helper must have
        # kept all of them. A shortfall means a pair reached this point that cannot
        # be a key here, which is the silent-wrong-answer case — refuse instead.
        if len(join.left_columns) != len(local_pairs):
            raise InvalidInternalStateError(
                "decorrelation built a join key naming a relation that is on neither leg"
            )
    else:
        join.left_columns, join.right_columns = [], []

    join_nid = plan.insert_node_before(join, filter_nid)
    _label_inserted_join_legs(plan, join_nid, inner_exit)

    # --- narrow back to the pre-decorrelation shape ---------------------------
    # The join above attached the subquery's value as an extra column purely so
    # the Filter can compare against it — nothing above the Filter asked for it.
    # Left riding past the Filter, it also breaks a hard positional contract: a
    # UNION leg's compiled layout must present its OWN declared columns, in
    # their OWN SELECT-list order, as the very first positions — compiler.py's
    # UnionNode aligns legs by raw position (`add_select(lp, range(len(ids)),
    # ids)`), never by identity. A CROSS JOIN's physical output is build-side
    # first (`_compile_join`: CROSS builds the right/inner leg), so the scalar
    # value lands BEFORE the leg's real columns, not after — silently
    # corrupting a "wide enough" leg's values, and for legs projection pushdown
    # cannot demand-match by identity (any leg but the union's own identity
    # donor, whose declared schema every other leg's identities are absent
    # from), under-collecting the leg outright ("a UNION leg narrower than the
    # union schema"). Found via TPC-DS Q14's `y` CTE — three `GROUP BY ...
    # HAVING sum(...) > (SELECT ... )` legs `UNION ALL`ed together — but the
    # defect has nothing to do with UNION, ROLLUP, or Q14 specifically: it is
    # decorrelation leaving a transparent rewrite non-transparent. Restoring
    # the exact pre-decorrelation columns, in their original order, immediately
    # above the Filter makes it transparent again — same shape in, same shape
    # out, just filtered.
    #
    # Placed here — after the join/filter wiring, before the deferred-pairs
    # walk below — so a DEFERRED correlation still reaches its ancestor join:
    # `_defer_correlation_to_ancestor` walks up from `join_nid` through every
    # consumer it finds, widening each Project's `.columns` on the way
    # (`_carry_column_upward`); this Project is an ordinary Project to that
    # walk and gets widened exactly like one that was already there.
    if pre_decorrelation_columns:
        narrow_back = ProjectStep()
        narrow_back.columns = [_local_copy(col) for col in pre_decorrelation_columns]
        narrow_back.passthrough_columns = []
        plan.insert_node_after(narrow_back, filter_nid)

    # Correlations reaching past the enclosing scope are bound on the ancestor join
    # that owns their relation. This has to run AFTER the join is in the plan, since
    # the walk starts from it. A carried column that never gets bound is silently
    # wrong — worse than the original correlated query — so refuse if it cannot be.
    for inner_key, outer_key in deferred_pairs:
        if not _defer_correlation_to_ancestor(plan, join_nid, inner_key, outer_key):
            raise UnsupportedSyntaxError(
                f"A correlated subquery correlates on `{_source_column_or_expression(outer_key)}`, which "
                "belongs to a scope further out than the subquery enclosing it, and no "
                "enclosing join provides that relation. This nesting is not supported."
            )

    telemetry.optimization_decorrelate_scalar_subquery += 1
    return plan


def _decorrelate_projection(
    plan: LogicalPlan, project_nid: str, telemetry, *, plan_context
) -> LogicalPlan:
    """
    Rewrite one scalar subquery out of a Project's SELECT list.

    Same UNCORRELATED cross-join rewrite as `_decorrelate` (the WHERE-clause
    scalar subquery case), applied to a value sitting inside a SELECT-list
    expression instead of a Filter condition — including one nested in a CASE
    branch (TPC-DS Q09: each `bucket` column is a CASE whose WHEN test and
    THEN/ELSE results are each their own uncorrelated scalar subquery).
    `_find_subquery_in_columns` is the list-of-trees analogue of `_find` that
    locates it and replaces it in place.

    CORRELATED SELECT-list subqueries are a different, LEFT OUTER, rewrite that
    is not built here — see the "Known gaps" note in this module's docstring: an
    outer row with no match must survive carrying NULL, where a WHERE-clause
    subquery's INNER join can validly drop it (the comparison the row would land
    in is simply unknown). Rejected here, cleanly, rather than silently reusing
    the wrong join type.

    Unlike `_decorrelate`, no "narrow back" Project is needed after the join: the
    Project node IS the narrowing step. Its own `.columns` already lists exactly
    the pre-existing SELECT-list expressions — one of them now has the SUBQUERY
    node inside it swapped for a reference to the cross-joined value — so the
    join's extra leg is dropped for free by the projection that was already
    there, rather than needing one inserted the way Filter (a pass-through node)
    does.
    """
    project_node = plan[project_nid]
    subquery = _find_subquery_in_node(project_node)
    if subquery is None:
        return plan

    inner_plan = _consumable(subquery.value)

    # --- pull the correlation out of the subquery -----------------------------
    key_pairs, residual = _lift_correlations(inner_plan)

    # Out of scope here (see the docstring above): a correlated SELECT-list
    # scalar subquery needs a LEFT OUTER join, not the cross/inner join this
    # rewrite builds. Refuse cleanly rather than silently misjoin.
    if residual is not None or key_pairs:
        raise UnsupportedSyntaxError(
            "A scalar subquery in the **SELECT** list must be uncorrelated; one "
            "that references the outer query is not yet supported here — only "
            "the **WHERE** clause supports correlated scalar subqueries."
        )

    # Uncorrelated: the subquery does not depend on the outer row, so it is a
    # single value joined to every row — a cross join against a one-row relation.
    # "One row" has to be established, not assumed — `_guard_scalar_cardinality`
    # establishes it at runtime (>1 row errors, 0 rows yields NULL). The NULL
    # half matters MORE here than in the WHERE-clause case: a SELECT-list scalar
    # subquery is a value per outer row, so an empty subquery must still hand
    # every outer row a NULL rather than empty the cross join.
    _guard_scalar_cardinality(inner_plan, telemetry)

    # Read the subquery's value column before it is grafted into `plan`.
    value_column = _output_column(inner_plan)

    # See the matching comment in `_decorrelate`: an aggregate's output column has
    # no origin, and a reference with no source belongs to neither leg as far as
    # the join operator is concerned.
    scalar_alias = f"$scalar-{random_string(6)}"
    if not value_column.origin:
        # The value read as a column of the decorrelated relation: an alias row,
        # the subquery's own column is not modified (architect ruling 2026-09-27).
        value_column = plan_context.columns.alias(
            value_column,
            value_column.name,
            aliases=value_column.aliases,
            origin=[scalar_alias],
        )

    # --- the subquery's value becomes an ordinary column ----------------------
    for attribute in _SUBQUERY_BEARING_ATTRS.get(project_node.node_type, ()):
        expressions = _owned_list(project_node, attribute)
        if expressions is not None:
            _set_owned_list(
                plan,
                project_node,
                attribute,
                [
                    _replace_every(expression, subquery, lambda: _reference_to(value_column, plan_context.expressions))
                    for expression in expressions
                ],
            )

    # --- graft the subquery in as a joined relation ---------------------------
    # Capture the outer leg BEFORE rewiring: insert_node_before moves every
    # provider of the project onto the join, so this is the join's left input.
    outer_relations: set = set()
    outer_schemas: dict = {}
    for provider, _target, _relation in plan.ingoing_edges(project_nid):
        found_relations, found_schemas = _collect_relations(plan, provider)
        outer_relations |= found_relations
        outer_schemas.update(found_schemas)

    inner_exit = inner_plan.exit_point()
    plan.absorb(inner_plan)
    inner_relations, inner_schemas = _collect_relations(plan, inner_exit)
    inner_relations.add(scalar_alias)

    join = JoinStep()
    # No correlation survives past the check above, so this is always a cross
    # join: one value attached to every outer row.
    join.type = "cross join"
    join.on = None
    join.using = None
    # The join's referenced columns — populated for the same reason as
    # `_decorrelate`'s: projection pushdown only harvests a node's identities
    # when `node.columns` is truthy, and the value column is the only thing the
    # outer query needs from this leg.
    join.columns = [_reference_to(value_column, plan_context.expressions)]
    join.left_relation_names = sorted(outer_relations)
    join.right_relation_names = sorted(inner_relations)
    join.all_relations = outer_relations | inner_relations
    join.schemas = {**outer_schemas, **inner_schemas}
    join.left_columns, join.right_columns = [], []

    join_nid = plan.insert_node_before(join, project_nid)
    _label_inserted_join_legs(plan, join_nid, inner_exit)

    telemetry.optimization_decorrelate_scalar_subquery += 1
    return plan
