# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Optimization Rule - Predicate Rewriter

Type: Heuristic
Goal: Choose more efficient predicate evaluations

Order:
    After:  SplitConjunctivePredicates (this visits ONE conjunct at a time; the
            same-operand NOT LIKE fusion that needs several together is done in the
            split, while LIKE is still spelled LIKE), BooleanSimplification,
            ConstantFolding, RedundantCastElimination (a bare identifier is what the
            rewrites key on).
    Before: PredicateCompaction and PredicatePushdown (the rewritten forms are the
            compactable and pushable ones), LengthOnlyColumn (consumes the
            IsEmpty / IsNotEmpty it produces). FunctionRewrite shares its table.

Rewrite:
    WHERE x LIKE 'abc' AND y IN (1) AND z LIKE '%needle%'
    ->
    WHERE x = 'abc' AND y = 1 AND z INSTR 'needle'
    (the full table is below)

We rewrite conditions to a more optimal form based on two objectives:
1) the execution of the condition is faster
2) the condition is more likely to be able to be pushed to the storage layer (where its faster)

Rewrites Implemented:

x IN (single_value)                         → x = single_value
x NOT IN (single_value)                     → x != single_value
x LIKE 'pattern'                            → x = 'pattern' (when no wildcards)
x NOT LIKE 'pattern'                        → x != 'pattern' (when no wildcards)
x LIKE '%pattern%'                          → x INSTR 'pattern' (for contains without underscores)
x NOT LIKE '%pattern%'                      → x NOT INSTR 'pattern' (for contains without underscores)
x ILIKE '%pattern%'                         → x IINSTR 'pattern' (case-insensitive version)
x NOT ILIKE '%pattern%'                     → x NOT IINSTR 'pattern' (case-insensitive version)
x LIKE '%%%pattern%%'                       → x LIKE '%pattern%' (removing adjacent wildcards)
x ANY_OP = value                            → x IN (value) (when right side is a literal)
end - start > interval                      → start + interval < end (for date comparisons)
CASE WHEN x IS NULL THEN y ELSE x END       → IFNULL(x, y)
CASE WHEN x THEN y ELSE z END               → IIF(x, y, z)
COALESCE(x, y)                              → IFNULL(x, y) (when only two parameters)
SUBSTRING(x, 1, n)                          → LEFT(x, n) (when starting at position 1)
x LIKE 'pattern1%' OR x LIKE '%pattern2'    → x REGEX '^pattern1.*|.*pattern2$' (for ORed LIKE conditions)
expr = v1 OR expr = v2 OR ... OR expr = vN  → expr IN (v1, ..., vN) (CNF branches with same LHS)
CONCAT(x, y, z)                             → x || y || z (CONCAT to operators)
CONCAT_WS(x, y, z)                          → y || x || z (CONCAT_WS to operators)
x = 'a' OR x = 'b' OR x = 'c'               → x IN ('a', 'b', 'c') (for ORed Equals conditions)
x IN (a, b) OR x IN (c) OR 'd' = x          → x IN (a, b, c, d) (IN-list members and literal-left merge too)
a = ANY(z) OR b = ANY(z) OR c = ANY(z)      → (a, b, c) @> z
addr <<= '10.0.0.0/8'                       → addr BETWEEN base AND broadcast (so it prunes)
addr <<= '1.2.3.4/32'                       → addr = 16909060 (a /32 is one host)

#### IN THE PREDICATE ORDERING STRATEGY
a = ANY(z) AND b = ANY(z) AND c = ANY(z)    → z @>> (a, b, c)
"""

import datetime
import math
import re
from typing import Callable, Dict, Optional

from draken.draken_native import DrakenType as _DrakenType

from opteryx.expression import ExpressionColumn, NodeType, format_expression, get_all_nodes_of_type
from opteryx.models import QueryTelemetry
from opteryx.planner import build_literal_node
from opteryx.planner.binder.operator_map import determine_type, _STRING_CATEGORIES
from opteryx.planner.binder.pattern_compile import fresh_literal
from opteryx.planner.binder.pattern_compile import like_to_regex
from opteryx.planner.logical_planner import LogicalPlan, PlanStep, LogicalPlanStepType
from opteryx.types.logical_type import LogicalCategory, ColumnType
from opteryx.types import logical_type as _lt
from opteryx.utils.dates import add_single_unit, parse_iso, truncate_single

from .optimization_strategy import OptimizationStrategy, OptimizerContext
from opteryx.compiled.structures.expressions import Between
from opteryx.types.literal_values import literal_order_key
from opteryx.compiled.structures.expressions import BinaryOperator
from opteryx.compiled.structures.expressions import Cnf
from opteryx.compiled.structures.expressions import Nested
from opteryx.compiled.structures.expressions import Not
from opteryx.compiled.structures.expressions import And
from opteryx.compiled.structures.expressions import Or
from opteryx.compiled.structures.expressions import UnaryOperator
from opteryx.compiled.structures.expressions import Cast
from opteryx.compiled.structures.expressions import Comparison
from opteryx.compiled.structures.expressions import Literal
from opteryx.compiled.structures.expressions import Function
from opteryx.compiled.structures.expressions import rewrite_children

# fmt: off
IN_REWRITES = {"InList": "Eq", "NotInList": "NotEq"}
LIKE_REWRITES = {"Like": "Eq", "NotLike": "NotEq"}


INSTR_REWRITES = {"Like": "InStr", "NotLike": "NotInStr", "ILike": "IInStr", "NotILike": "NotIInStr"}
# fmt: on


def rewrite_in_to_eq(predicate, *, plan_context):
    """
    Rewrite IN conditions with a single value to equality conditions.

    If the IN condition contains only one value, it is equivalent to an equality check.
    This optimization replaces the IN condition with a faster equality check.
    """
    # New nodes, not edits: the array literal (and its ConstantColumn) may be held
    # elsewhere, where it must stay an array.
    value = tuple(predicate.right.value)[0]
    # Phase 2: element is embedded in ARRAY ColumnType; sidecar element_type is gone.
    _arr_ct = predicate.right.type
    if isinstance(_arr_ct, ColumnType) and _arr_ct.element is not None:
        element_type = _arr_ct.element
    else:
        element_type = _lt.VARCHAR
    # schema_column is the single source of truth downstream (e.g. the bind-time
    # temporal-cast validator in compiled_expression.pyx reads
    # schema_column.column_type, not .type). Left describing the ORIGINAL ARRAY
    # literal, `col IN (cast(lit AS DATE))` folded to `col = cast(lit AS DATE)`
    # here but the stale ARRAY-typed schema_column still read as a DATE-vs-ARRAY
    # mismatch one stage later.
    _right_sc = predicate.right.schema_column
    literal = predicate.right.replace(
        value=value,
        type=element_type,
        schema_column=(
            None
            if _right_sc is None
            else plan_context.columns.constant(
                _right_sc.name, column_type=element_type, value=value
            )
        ),
    )
    return predicate.replace(value=IN_REWRITES[predicate.value], right=literal)


def reorder_interval_calc(predicate, *, plan_context):
    """
    rewrite:
        end - start > interval => start + interval > end

    This is because comparing a Date with a Date is faster than
    comparing in Interval with an Interval.
    """
    # Only `end - start <op> interval` reorders. Anything else is returned as it
    # is - this used to fall off the end and hand the caller None.
    if predicate.left.value != "Minus":
        return predicate

    date_start = predicate.left.right
    date_end = predicate.left.left
    interval = predicate.right

    # TIME + INTERVAL wraps round midnight but TIME - TIME does not, so for two
    # TIMEs `start + interval` is not the same bound: both are anchored on
    # 1970-01-01 first, which makes this the TIMESTAMP rewrite exactly.
    _start_ct = determine_type(date_start)
    if _start_ct is not None and _start_ct.category == LogicalCategory.TIME:

        def _on_epoch_day(time_node):
            epoch_day = Literal(value=0, type=_lt.DATE, arena=plan_context.expressions)
            epoch_day.schema_column = plan_context.columns.constant(
                "DATE '1970-01-01'", column_type=_lt.DATE, value=0
            )
            anchored = BinaryOperator(
                value="Plus", left=epoch_day, right=time_node, arena=plan_context.expressions
            )
            anchored.schema_column = plan_context.columns.computed(
                ExpressionColumn, format_expression(anchored, True), column_type=_lt.TIMESTAMP()
            )
            return anchored

        date_start = _on_epoch_day(date_start)
        date_end = _on_epoch_day(date_end)

    # Create a new binary operator node for date + interval
    new_binary_op = BinaryOperator(
        value="Plus",
        left=date_start,
        right=interval,
        arena=plan_context.expressions,
    )
    binary_op_column_name = format_expression(new_binary_op, True)
    new_binary_op.schema_column = plan_context.columns.computed(
        ExpressionColumn, binary_op_column_name, column_type=_lt.TIMESTAMP()
    )

    # A NEW comparison, date > date. It computes the same value as the input, so it
    # keeps the input's identity (schema_column/alias): this rewrite also runs over
    # SELECT lists, where a re-minted identity orphaned every reference to the
    # projected column. The input node is not modified.
    return predicate.replace(left=date_end, right=new_binary_op)


# Operand shapes eligible for LIKE-ANY / NOT-LIKE-ALL fusion. IDENTIFIER is the
# plain-column case. EXTRACTION_OPERATOR (`->`, `->>`, and the other extraction
# spellings) is admitted because the operand is what the patterns are matched
# against, not what produces it: the fused node evaluates its left operand ONCE
# and hands the resulting vector to draken_like_any exactly as a column load
# would. Grouping is keyed on the bound schema_column identity, which two
# occurrences of the same extraction already share (the binder mints one identity
# per distinct expression), so the fused node cannot straddle two different
# operands that merely render alike.
#
# Deliberately NOT widened to every computed operand. A general
# "anything with an identity" gate would also admit CASTs, arithmetic and
# function results, whose identities are minted in more places and whose
# equality carries more risk than this rewrite needs to take on.
_LIKE_FUSE_OPERAND_TYPES = frozenset({NodeType.IDENTIFIER, NodeType.EXTRACTION_OPERATOR})


def _like_as_function(predicate, fn_node, negated):
    """The LIKE comparison `predicate` as its anchored-function lowering: the bound
    `fn_node` (_STARTS_WITH / _ENDS_WITH and their case-insensitive twins), under a
    NOT for the negated forms. A NEW node carrying `predicate`'s identity (alias,
    query_column, schema_column, relations) — it computes what `predicate` did."""
    identity = {
        "alias": predicate.alias,
        "query_column": predicate.query_column,
        "schema_column": predicate.schema_column,
        "relations": predicate.relations,
        "arena": predicate.arena,
    }
    if negated:
        return Not(centre=fn_node, **identity)
    return Function(
        value=fn_node.value,
        parameters=fn_node.parameters,
        function_ref=fn_node.function_ref,
        **identity,
    )


def _connective_in_place_of(predicate, node_type, value, left, right):
    """A NEW AND/OR node that computes what `predicate` computed, so it carries
    `predicate`'s identity (alias, query_column, schema_column, relations): a SELECT
    list references the projected column by it. `predicate` is not modified."""
    connective = And if node_type == NodeType.AND else Or
    return connective(
        value=value,
        left=left,
        right=right,
        alias=predicate.alias,
        query_column=predicate.query_column,
        schema_column=predicate.schema_column,
        relations=predicate.relations,
        arena=predicate.arena,
    )


def _false_literal(arena):
    return Literal(value=False, type=_lt.BOOLEAN, arena=arena)


def _substitute_in_or(node, replacements):
    """`node` (an OR tree) with each branch in `replacements` (by id) swapped.

    Only the OR spine above a swapped branch is rebuilt; untouched subtrees are the
    original objects. `_prune_false_or_branches` then drops the FALSE placeholders.
    """
    replacement = replacements.get(id(node))
    if replacement is not None:
        return replacement
    if node.node_type != NodeType.OR:
        return node
    left = _substitute_in_or(node.left, replacements)
    right = _substitute_in_or(node.right, replacements)
    if left is node.left and right is node.right:
        return node
    return node.replace(left=left, right=right)


def _like_fuse_operand_identity(node):
    """Identity of a LIKE/NOT-LIKE left operand eligible for fusion, else None."""
    if node is None or node.node_type not in _LIKE_FUSE_OPERAND_TYPES:
        return None
    schema_column = node.schema_column
    if schema_column is None or schema_column.identity is None:
        return None
    return schema_column.identity


def _like_pattern_literal(node):
    """True when `node` is a plan-time constant string pattern."""
    return node is not None and node.node_type == NodeType.LITERAL and isinstance(
        node.value, (str, bytes)
    )


def rewrite_ored_like_to_any(predicate, telemetry):
    """
    Rewrite OR'd LIKE/ILIKE conditions on the same column into a single
    ``LIKE ANY`` node (AnyOpLike / AnyOpILike), routed to the native
    ``draken_like_any`` (Aho-Corasick) kernel — NOT a regex/DFA.

    Example:
        col LIKE 'a%' OR col LIKE '%b' OR col LIKE '%c%'
        -->  col LIKE ANY ('a%', '%b', '%c%')

    The raw glob patterns pass straight through — no ``sql_like_to_regex``
    middle translation — because ``draken_like_any`` buckets them itself
    (exact / prefix / suffix / contains-Aho-Corasick / residual glob) and stays
    O(1) in pattern count, whereas OR'd LIKEs execute as N independent passes
    (measured ~16× slower at N=50). Grouped by (column, case-sensitivity) so a
    single ANY node is uniformly case-sensitive or -insensitive; a column mixing
    LIKE and ILIKE yields one AnyOpLike and one AnyOpILike. Only positive
    LIKE/ILIKE with a string-literal pattern are fused, over the operand shapes
    `_LIKE_FUSE_OPERAND_TYPES` admits (a plain column or an extraction); NOT LIKE
    is handled by `rewrite_anded_not_like_to_all`, everything else is left
    untouched.
    """
    groups: dict = {}  # (col_id, is_ci) -> {"patterns": [...], "nodes": [...]}

    def collect(node):
        if node.node_type == NodeType.COMPARISON_OPERATOR and node.value in {"Like", "ILike"}:
            operand_identity = _like_fuse_operand_identity(node.left)
            if operand_identity is not None and _like_pattern_literal(node.right):
                key = (operand_identity, node.value == "ILike")
                group = groups.setdefault(key, {"patterns": [], "nodes": []})
                # One object reached twice counts once; the substitution below
                # replaces every place it sits.
                if all(member is not node for member in group["nodes"]):
                    group["patterns"].append(node.right.value)
                    group["nodes"].append(node)
            return
        if node.node_type == NodeType.OR:
            collect(node.left)
            collect(node.right)

    collect(predicate)

    replacements: dict = {}
    for (col_id, is_ci), group in groups.items():
        if len(group["nodes"]) > 1:
            telemetry.optimization_predicate_rewriter_like_to_any += 1
            replacements[id(group["nodes"][0])] = _fused_like(
                group["nodes"][0], group["patterns"], is_ci
            )
            # The now-redundant branches become FALSE (X OR False == X), pruned by
            # `_prune_false_or_branches`.
            for node in group["nodes"][1:]:
                replacements[id(node)] = _false_literal(node.arena)

    if not replacements:
        return predicate
    return _substitute_in_or(predicate, replacements)


def rewrite_anded_not_like_to_all(conjuncts, telemetry):
    """AND-side counterpart of `rewrite_ored_like_to_any`: fuse NOT LIKE / NOT ILIKE
    conjuncts on one operand into a single negated ``LIKE ANY``.

    Example:
        col NOT LIKE 'a%' AND col NOT LIKE '%b' AND col NOT LIKE '%c%'
        -->  NOT (col LIKE ANY ('a%', '%b', '%c%'))

    Same kernel and the same reason as the OR-side rewrite: `draken_like_any`
    buckets the pattern set itself and stays O(1) in pattern count, where N ANDed
    NOT LIKEs execute as N independent passes over the column. De Morgan makes the
    conjunction the exact negation of the disjunction the positive rewrite fuses,
    so one negated matcher answers all N terms.

    `conjuncts` is the flat conjunct list (NOT a tree) and a possibly shorter list
    is returned — absorbed terms are dropped rather than neutralised to TRUE,
    because the caller is about to turn each surviving conjunct into its own
    Filter node and a TRUE node would become a Filter that filters nothing.

    Grouped by (operand, case-sensitivity), so a mix of NOT LIKE and NOT ILIKE on
    one operand yields one node of each. Only NOT LIKE/NOT ILIKE with a
    string-literal pattern over an operand `_LIKE_FUSE_OPERAND_TYPES` admits are
    fused; positive LIKE and everything else is left for the OR-side rewrite and
    the per-conjunct rewrites downstream.
    """
    groups: dict = {}  # (operand_id, is_ci) -> {"patterns": [...], "positions": [...]}

    for position, conjunct in enumerate(conjuncts):
        if conjunct.node_type != NodeType.COMPARISON_OPERATOR:
            continue
        if conjunct.value not in {"NotLike", "NotILike"}:
            continue
        operand_identity = _like_fuse_operand_identity(conjunct.left)
        if operand_identity is None or not _like_pattern_literal(conjunct.right):
            continue
        key = (operand_identity, conjunct.value == "NotILike")
        group = groups.setdefault(key, {"patterns": [], "positions": []})
        group["patterns"].append(conjunct.right.value)
        group["positions"].append(position)

    absorbed: set = set()
    fused: dict = {}
    for (_operand_identity, is_ci), group in groups.items():
        if len(group["positions"]) < 2:
            continue
        telemetry.optimization_predicate_rewriter_not_like_to_all += 1
        # The fused node takes the FIRST member's position, so a conjunct order the
        # caller (or a later ordering pass) cares about is not reshuffled here.
        first = group["positions"][0]
        fused[first] = _fused_not_like(conjuncts[first], group["patterns"], is_ci)
        absorbed.update(group["positions"][1:])

    if not absorbed:
        return conjuncts
    return [
        fused.get(position, c) for position, c in enumerate(conjuncts) if position not in absorbed
    ]


def _fused_not_like(first_node, patterns, is_ci):
    """A NEW NOT LIKE ALL node built from a group's first NOT LIKE/NOT ILIKE node,
    mirroring `_fused_like`: the raw glob patterns become an
    ARRAY<VARCHAR> literal on the right and the op becomes AllOpNotLike /
    AllOpNotILike. The node's BOOLEAN schema_column is preserved.

    `x NOT LIKE a AND x NOT LIKE b` IS `x NOT LIKE ALL (a, b)` — the operator name
    now says what the fusion computes. It used to emit AnyOpNotLike, which mapped
    to the same kernel behaviour under a name that read as the opposite quantifier;
    that mismatch is what made the SQL spelling `NOT LIKE ANY` return the ALL
    answer. The emitted op is chosen for its meaning, and its meaning and its name
    now agree, so this no longer depends on a documented discrepancy.
    """
    return first_node.replace(
        value="AllOpNotILike" if is_ci else "AllOpNotLike",
        right=first_node.right.replace(value=tuple(patterns), type=_lt.ARRAY(_lt.VARCHAR)),
    )


def _fused_like(first_node, patterns, is_ci):
    """A NEW LIKE ANY node built from a group's first LIKE/ILIKE node: the raw glob
    patterns become an ARRAY<VARCHAR> literal on the right, and the op becomes
    AnyOpLike / AnyOpILike (native draken_like_any). The BOOLEAN schema_column is
    carried over. The input nodes are not modified - see `Expression.replace`."""
    return first_node.replace(
        value="AnyOpILike" if is_ci else "AnyOpLike",
        right=first_node.right.replace(value=tuple(patterns), type=_lt.ARRAY(_lt.VARCHAR)),
    )


# LIKE forms that run on tyran, and the RLIKE operator each becomes. Measured
# faster there (docs/TYRAN_REGEX_ENGINE_DESIGN.md, step 6). ILIKE stays on
# draken_like (tyran's case-insensitive literals are slower, non-ASCII refused);
# LIKE ALL has no single-regex form.
_TYRAN_LIKE_OPS = {
    "Like": "RLike",
    "NotLike": "NotRLike",
    "AnyOpLike": "RLike",
    "AllOpNotLike": "NotRLike",
}


def _anchored_affix(pattern):
    """True for an exact, prefix (`x%`) or suffix (`%x`) LIKE pattern."""
    pattern = re.sub(rb"%+", b"%", pattern)
    starts, ends = pattern.startswith(b"%"), pattern.endswith(b"%")
    if b"_" in pattern or (starts and ends):
        return False
    body = pattern[1:] if starts else pattern[:-1] if ends else pattern
    return b"%" not in body


def rewrite_like_to_tyran(predicate, *, plan_context):
    """A case-sensitive LIKE with a constant pattern over VARCHAR or VARBINARY
    (byte semantics: `_` is one byte; NVARCHAR's `_` is a character), as an RLIKE on
    a compiled tyran program; LIKE ANY and NOT LIKE ALL as one alternation. None
    when `predicate` is not one of those. Applied by LikeToTyranStrategy, after
    pushdown and after the LIKE rewrites above, so the exact/prefix/suffix/contains
    shapes keep their own kernels and a connector is offered the LIKE itself."""
    op = _TYRAN_LIKE_OPS.get(predicate.value)
    if op is None or predicate.right.node_type != NodeType.LITERAL:
        return None
    column = predicate.left.schema_column
    if column is None or column.column_type is None or column.column_type.physical not in (
        _DrakenType.VARCHAR,
        _DrakenType.VARBINARY,
    ):
        return None
    if predicate.value in ("Like", "NotLike"):
        if predicate.right.type not in (_lt.VARCHAR, _lt.VARBINARY):
            return None
        patterns = [predicate.right.value]
    else:
        if predicate.right.type not in (_lt.ARRAY(_lt.VARCHAR), _lt.ARRAY(_lt.VARBINARY)):
            return None
        patterns = list(predicate.right.value)
    if not patterns or None in patterns:
        return None
    if predicate.value not in ("Like", "NotLike") and any(_anchored_affix(p) for p in patterns):
        # draken_like_any tests exact/prefix/suffix patterns directly: an
        # alternation of them measured 1.7x slower on tyran
        return None
    import tyran

    regex = b"(?s)" + b"|".join(like_to_regex(p) for p in patterns)
    program = build_literal_node(
        tyran.compile(regex, match_only=True),
        identity_of=fresh_literal(predicate.right, plan_context=plan_context),
        suggested_type=_lt.VARBINARY,
        plan_context=plan_context,
    )
    program.rlike_compiled = True
    return predicate.with_fields(value=op, right=program)


def rewrite_cnf_like_to_any(condition, telemetry):
    """CNF counterpart of rewrite_ored_like_to_any: 3+ OR'd LIKE/ILIKE on one
    column are normalised to a CNF node whose `parameters` are the OR-terms, so
    the binary-OR walker never sees them. Fuse same-column same-case LIKE terms
    into one `LIKE ANY` (AnyOpLike/AnyOpILike) here too — this is the case that
    matters most (large N), where OR'd LIKEs otherwise run as N separate passes."""
    if condition.node_type != NodeType.CNF:
        return condition

    groups: dict = {}  # (col_id, is_ci) -> {"patterns": [...], "nodes": [...]}
    others = []
    for branch in condition.parameters:
        operand_identity = (
            _like_fuse_operand_identity(branch.left)
            if branch.node_type == NodeType.COMPARISON_OPERATOR
            and branch.value in {"Like", "ILike"}
            else None
        )
        if operand_identity is not None and _like_pattern_literal(branch.right):
            key = (operand_identity, branch.value == "ILike")
            group = groups.setdefault(key, {"patterns": [], "nodes": []})
            group["patterns"].append(branch.right.value)
            group["nodes"].append(branch)
        else:
            others.append(branch)

    new_params = list(others)
    rewrote = False
    for (col_id, is_ci), group in groups.items():
        if len(group["nodes"]) > 1:
            telemetry.optimization_predicate_rewriter_like_to_any += 1
            new_params.append(_fused_like(group["nodes"][0], group["patterns"], is_ci))
            rewrote = True
        else:
            new_params.extend(group["nodes"])

    if not rewrote:
        return condition
    if len(new_params) == 1:
        return new_params[0]
    result = Cnf(arena=condition.arena)
    result.parameters = new_params
    return result


def rewrite_ored_any_eq_to_contains(predicate, telemetry, *, plan_context):
    """
    Rewrite multiple OR'ed ANYOPEQ conditions on the same column to a single @> condition.

    Example:
    'a' = ANY(z) OR 'b' = ANY(z) OR 'c' = ANY(z)
    -->
    ('a', 'b', 'c') @> z

    This rewrite reduces many repeated ANY checks to a single containment operation.
    """
    anyeq_conditions = {}

    def collect_any_eq(node, grouped):
        if node.node_type == NodeType.COMPARISON_OPERATOR and node.value == "AnyOpEq":
            # Match only: literal = ANY(identifier)
            if (
                node.left.node_type == NodeType.LITERAL
                and node.right.node_type == NodeType.IDENTIFIER
            ):
                col_id = node.right.schema_column.identity
                if col_id not in grouped:
                    grouped[col_id] = {"values": [], "nodes": [], "column_node": node.right}
                if all(member is not node for member in grouped[col_id]["nodes"]):
                    grouped[col_id]["values"].append(node.left.value)
                    grouped[col_id]["nodes"].append(node)
            return

        if node.node_type == NodeType.OR:
            collect_any_eq(node.left, grouped)
            collect_any_eq(node.right, grouped)

    collect_any_eq(predicate, anyeq_conditions)

    replacements: dict = {}
    for data in anyeq_conditions.values():
        if len(data["values"]) > 1:
            telemetry.optimization_predicate_rewriter_anyeq_to_contains += 1
            # ('a', 'b', 'c') @> z, as a new node. Sorted, not `list(set(...))`: set
            # iteration order is not stable across runs, so the same query compiled
            # twice rendered its literals in different orders.
            replacements[id(data["nodes"][0])] = _contains_node(
                data["nodes"][0], data["column_node"], data["values"],
                plan_context=plan_context,
            )
            for node in data["nodes"][1:]:
                replacements[id(node)] = _false_literal(node.arena)

    if not replacements:
        return predicate
    return _substitute_in_or(predicate, replacements)


def _contains_node(first, column_node, values, *, plan_context):
    """A NEW `column @> [values]` node from a group's first `lit = ANY(column)`.

    Values are sorted by `literal_order_key` for a deterministic order across mixed literal
    types while keeping the actual typed values (VARCHAR literals are bytes by this
    point). AtArrow reads container-on-the-left: `alma_mater @> ['MIT', ...]`.
    """
    ordered = tuple(sorted(set(values), key=literal_order_key))
    element_type = first.left.type
    array_type = _lt.ARRAY(element_type if isinstance(element_type, ColumnType) else _lt.VARIANT)
    literal = first.left.replace(
        value=ordered,
        type=array_type,
        schema_column=plan_context.columns.constant(
            str(ordered), column_type=array_type, value=ordered
        ),
    )
    return first.replace(
        value="AtArrow",
        left=column_node,
        right=literal,
    )


def rewrite_cnf_any_eq_to_contains(condition, telemetry, *, plan_context):
    """CNF (n-ary OR) counterpart of `rewrite_ored_any_eq_to_contains`.

    'a' = ANY(z) OR 'b' = ANY(z) OR 'c' = ANY(z)  →  z @> ('a', 'b', 'c')

    Needed because DisjunctionSimplificationStrategy normalises a chain of THREE OR
    MORE OR-branches into a single n-ary CNF node, while two branches stay a binary
    OR. The OR-shaped rewrite above is reached only from the `node_type == OR` arm of
    `_rewrite_predicate`, so without this the fusion fired at two terms and silently
    stopped at three — losing the optimization exactly where more terms make it pay
    most (each surviving branch is another full ANY scan per row). Its Eq and LIKE
    siblings already had CNF counterparts (`rewrite_cnf_eq_to_inlist`,
    `rewrite_cnf_like_to_any`); this was the missing third.
    """
    if condition.node_type != NodeType.CNF:
        return condition

    groups: Dict[str, dict] = {}
    others = []

    for branch in condition.parameters:
        if (
            branch.node_type == NodeType.COMPARISON_OPERATOR
            and branch.value == "AnyOpEq"
            and branch.left.node_type == NodeType.LITERAL
            and branch.right.node_type == NodeType.IDENTIFIER
            and branch.right.schema_column is not None
        ):
            col_id = branch.right.schema_column.identity
            if col_id not in groups:
                groups[col_id] = {"values": [], "nodes": [], "column_node": branch.right}
            groups[col_id]["values"].append(branch.left.value)
            groups[col_id]["nodes"].append(branch)
        else:
            others.append(branch)

    new_params = list(others)
    rewrote = False

    for data in groups.values():
        if len(data["values"]) <= 1:
            new_params.extend(data["nodes"])
            continue

        telemetry.optimization_predicate_rewriter_anyeq_to_contains += 1
        rewrote = True

        new_params.append(
            _contains_node(
                data["nodes"][0], data["column_node"], data["values"], plan_context=plan_context
            ),
        )
        # The other branches are DROPPED rather than turned into LITERAL False
        # placeholders (what the OR-shaped twin produces before pruning) — a CNF node
        # owns a parameter list, so the absorbed branches simply do not come along.

    if not rewrote:
        return condition

    if len(new_params) == 1:
        return new_params[0]

    result = Cnf(arena=plan_context.expressions)
    result.parameters = new_params
    return result


def _point_membership_branch(node):
    """(column_node, values, element_type) for an OR-branch that is a point test on
    one column — `col = lit`, `lit = col` or `col IN (lits)` — else None.

    `col = NULL` is not a point test: it has three-valued (UNKNOWN) semantics
    distinct from a membership test, and a NULL-mixed literal array is rejected
    outright at parse time (ArrayWithMixedTypesError, logical_planner_builders
    .in_list) — the optimizer must not manufacture what the front door forbids.
    Such a branch is left untouched and compiles on its own via the native
    NULL-comparison short-circuit.
    """
    if node.node_type != NodeType.COMPARISON_OPERATOR or node.left is None or node.right is None:
        return None
    if node.value == "Eq":
        if node.left.node_type == NodeType.IDENTIFIER and node.right.node_type == NodeType.LITERAL:
            column, literal = node.left, node.right
        elif node.right.node_type == NodeType.IDENTIFIER and node.left.node_type == NodeType.LITERAL:
            column, literal = node.right, node.left
        else:
            return None
        if literal.value is None:
            return None
        return column, [literal.value], literal.type
    if node.value == "InList":
        if node.left.node_type != NodeType.IDENTIFIER or node.right.node_type != NodeType.LITERAL:
            return None
        values = node.right.value
        if not isinstance(values, (list, tuple, set, frozenset)) or any(v is None for v in values):
            return None
        array_type = node.right.type
        element_type = array_type.element if isinstance(array_type, ColumnType) else None
        return node.left, list(values), element_type
    return None


def _make_inlist_node(node, column, values, element_type, *, plan_context):
    """A NEW `column IN (values)` node built from `node` (an Eq or InList).

    `node` and its literal are not modified - see `Expression.replace`."""
    ordered = tuple(sorted(set(values), key=literal_order_key))
    if node.value == "Eq" and node.left is not column:
        # literal-left spelling: `'x' = col` — put the column where InList reads it
        column_side, literal = node.right, node.left
    else:
        column_side, literal = node.left, node.right
    array_type = _lt.ARRAY(element_type if isinstance(element_type, ColumnType) else _lt.VARIANT)
    new_literal = literal.replace(
        value=ordered,
        type=array_type,
        schema_column=plan_context.columns.constant(
            str(ordered), column_type=array_type, value=ordered
        ),
    )
    return node.replace(value="InList", left=column_side, right=new_literal)


def rewrite_ored_eq_to_inlist(predicate, telemetry, *, plan_context):
    """
    Rewrite multiple OR'ed point tests on the same column into a single IN-list.

    Example:
    name = 'Earth' OR name = 'Mars' OR name = 'Venus'
    -->
    name IN ('Earth', 'Mars', 'Venus')

    `col IN (..)` branches merge in the same way (`id IN (1, 2) OR id IN (3, 4)`
    and `id = 1 OR id IN (3, 4)` both become one IN-list), and the literal may be
    on either side of an equality. The OR spine is rebuilt with absorbed branches
    replaced by LITERAL False (`_substitute_in_or`; the input tree is not
    modified), and `_prune_false_or_branches` removes them once every OR rewrite
    has run.
    """
    groups: dict = {}  # (column identity, literal type) -> {"values", "nodes", "column", "element_type"}

    def collect(node):
        branch = _point_membership_branch(node)
        if branch is not None:
            column, values, element_type = branch
            if column.schema_column is None:
                return
            group = groups.setdefault(
                (column.schema_column.identity, _literal_type_key(element_type)),
                {"values": [], "nodes": [], "column": column, "element_type": None},
            )
            if any(member is node for member in group["nodes"]):
                return
            group["values"].extend(values)
            group["nodes"].append(node)
            if group["element_type"] is None:
                group["element_type"] = element_type
            return
        if node.node_type == NodeType.OR:
            collect(node.left)
            collect(node.right)

    collect(predicate)

    replacements: dict = {}
    for group in groups.values():
        if len(group["nodes"]) > 1:
            telemetry.optimization_predicate_rewriter_eqs_to_list += 1
            first = group["nodes"][0]
            first_column = _point_membership_branch(first)[0]
            replacements[id(first)] = _make_inlist_node(
                first, first_column, group["values"], group["element_type"],
                plan_context=plan_context,
            )
            for node in group["nodes"][1:]:
                replacements[id(node)] = _false_literal(node.arena)

    if not replacements:
        return predicate
    return _substitute_in_or(predicate, replacements)


def _prune_false_or_branches(predicate):
    """Drop the LITERAL False branches the OR rewrites leave behind.

    The three OR-side fusions (`rewrite_ored_like_to_any`, `rewrite_ored_eq_to_inlist`,
    `rewrite_ored_any_eq_to_contains`) replace absorbed branches with LITERAL False
    placeholders in a rebuilt OR spine. Left in, `x IN (..) OR False` reached execution as
    written whenever the second ConstantFolding pass skipped it — `_fold` skips a
    root the first pass stamped, and an in-place child swap keeps the root — and the
    duplicate the DisjunctiveDomainPushdown strategy had already pushed was evaluated
    a second time above the join. Pruning here means the rewrite hands back the
    shape it means, and no other pass has to notice.
    """
    branches = []
    pruned = 0

    def flatten(node):
        nonlocal pruned
        if node.node_type == NodeType.OR:
            flatten(node.left)
            flatten(node.right)
        elif node.node_type == NodeType.LITERAL and node.value is False:
            pruned += 1
        else:
            branches.append(node)

    flatten(predicate)
    if not pruned or not branches:
        # Nothing absorbed: hand back the tree AS IS. Rebuilding it would mint a
        # root without the original's schema_column — fatal in a SELECT list,
        # where the OR's root IS the projected column (`x NOT BETWEEN a AND b AS c`).
        return predicate

    # The root's identity (schema_column / alias / query_column) must survive the
    # rebuild for the same reason: this rewrite also runs over projections and
    # aggregates (FunctionRewriteStrategy). A single survivor is wrapped in the
    # planner's transparent NESTED node — it lowers to its centre at compile time
    # while carrying the OR's identity, the same mechanism constant folding uses
    # for `x OR False` — and the Filter visitor strips the wrapper again, where
    # the identity is not needed and a bare root is what pushdown keys on.
    if len(branches) == 1:
        result = Nested(arena=predicate.arena)
        result.centre = branches[0]
    else:
        result = branches[0]
        for branch in branches[1:]:
            result = Or(left=result, right=branch, arena=predicate.arena)
    result.schema_column = predicate.schema_column
    result.query_column = predicate.query_column
    result.alias = predicate.alias
    return result


def _literal_type_key(element_type):
    """The literal type a point test's values carry, as a grouping-key part. Point
    tests on one column fuse only when their literals share a type: the front door
    refuses a mixed-type IN list (ArrayWithMixedTypesError), and fusing `id = 0.0 OR
    id = 3` built exactly that list and crashed on it (TypeError: "Literal of type
    ARRAY<FLOAT64> holds a tuple")."""
    return None if element_type is None else element_type.physical


def _cnf_operand_key(operand):
    """Grouping key for a CNF point-test operand: its rendering PLUS the bound
    identity of every column it reads, or None when a column is unbound.

    The rendering alone names a column without its relation, so `p.id = 1` and
    `s.id IN (2, 3)` both keyed "id" and were fused into one `id IN (1, 2, 3)`
    applied to a single side — a silent wrong answer on any join of tables that
    share a column name."""
    identities = []
    for identifier in get_all_nodes_of_type(operand, (NodeType.IDENTIFIER,)):
        schema_column = identifier.schema_column
        if schema_column is None or schema_column.identity is None:
            return None
        identities.append(schema_column.identity)
    return format_expression(operand), tuple(identities)


def rewrite_cnf_eq_to_inlist(condition, telemetry, *, plan_context):
    """
    For a CNF (n-ary OR) node, group Eq branches that share the same left-hand
    expression and collect their literal values into a single InList node.

    expr = v1 OR expr = v2 OR ... OR expr = vN  →  expr IN (v1, v2, ..., vN)

    Unlike rewrite_ored_eq_to_inlist this works on any left-hand expression
    (identifiers, function calls, etc.) using the canonical string as the key.
    `expr IN (..)` branches on a plain column merge in too.
    """
    if condition.node_type != NodeType.CNF:
        return condition

    groups: Dict[tuple, dict] = {}
    non_eq = []

    for branch in condition.parameters:
        column = values = element_type = None
        if (
            branch.node_type == NodeType.COMPARISON_OPERATOR
            and branch.value == "Eq"
            and branch.left is not None
            and branch.right is not None
        ):
            # Any left-hand expression, literal on either side. `col = NULL` cannot be
            # folded into the same-column IN-list — see _point_membership_branch.
            if branch.right.node_type == NodeType.LITERAL and branch.left.node_type != NodeType.LITERAL:
                column, literal = branch.left, branch.right
            elif branch.left.node_type == NodeType.LITERAL and branch.right.node_type != NodeType.LITERAL:
                column, literal = branch.right, branch.left
            else:
                literal = None
            if literal is not None and literal.value is not None:
                values, element_type = [literal.value], literal.type
            else:
                column = None
        else:
            point = _point_membership_branch(branch)
            if point is not None and branch.value == "InList":
                column, values, element_type = point

        key = None if column is None else _cnf_operand_key(column)
        if key is None:
            non_eq.append(branch)
            continue
        key = (key, _literal_type_key(element_type))
        if key not in groups:
            groups[key] = {"values": [], "node": branch, "column": column, "element_type": None}
        groups[key]["values"].extend(values)
        groups[key]["count"] = groups[key].get("count", 0) + 1
        if groups[key]["element_type"] is None:
            groups[key]["element_type"] = element_type

    new_params = list(non_eq)
    rewrote = False

    for data in groups.values():
        if data["count"] > 1:
            node = data["node"]
            # Values arrive already typed/coerced by the binder (e.g. VARCHAR/
            # VARBINARY literals are bytes, not str) — `_make_inlist_node` sorts by
            # string repr for a deterministic order across mixed literal types, but
            # keeps the actual typed values. A prior version stringified and
            # re-coerced through str(v), which corrupted bytes literals into their
            # Python repr (b'x' -> "b'x'") instead of round-tripping them.
            new_params.append(
                _make_inlist_node(
                    node,
                    data["column"],
                    data["values"],
                    data["element_type"],
                    plan_context=plan_context,
                )
            )
            telemetry.optimization_predicate_rewriter_eqs_to_list += 1
            rewrote = True
        else:
            new_params.append(data["node"])

    if not rewrote:
        return condition

    if len(new_params) == 1:
        return new_params[0]

    result = Cnf(arena=plan_context.expressions)
    result.parameters = new_params
    return result


_LENGTH_FN_NAMES = frozenset({"LENGTH", "CHAR_LENGTH", "CHARACTER_LENGTH"})

# Map (operator, integer-literal-value) → unary-operator name.
# Each entry holds, for the form `LENGTH(c) <op> <lit>`, the rewrite that is
# logically equivalent given LENGTH never returns a negative value and NULLs
# propagate (NULL <op> N → NULL in both forms).
_LENGTH_COMPARE_REWRITES = {
    ("Eq", 0): "IsEmpty",
    ("NotEq", 0): "IsNotEmpty",
    ("Lt", 1): "IsEmpty",       # LENGTH(c) < 1  → empty (LENGTH >= 0 always)
    ("LtEq", 0): "IsEmpty",     # LENGTH(c) <= 0 → empty
    ("Gt", 0): "IsNotEmpty",    # LENGTH(c) > 0  → non-empty
    ("GtEq", 1): "IsNotEmpty",  # LENGTH(c) >= 1 → non-empty
}

# Operator flips for when the literal is on the left.
_FLIP_OP = {
    "Eq": "Eq",
    "NotEq": "NotEq",
    "Lt": "Gt",
    "LtEq": "GtEq",
    "Gt": "Lt",
    "GtEq": "LtEq",
}


def _build_emptiness_node(predicate, ident, op_name):
    """IsEmpty / IsNotEmpty over `ident`: a NEW node that computes what `predicate`
    computed, so it carries `predicate`'s identity (alias, query_column,
    schema_column, relations). This rewrite also runs over SELECT lists, which
    reference the projected comparison by that identity; a freshly minted column
    left `SELECT ('' = name) AS f` with an output the engine could not resolve."""
    return UnaryOperator(
        value=op_name,
        centre=ident,
        alias=predicate.alias,
        query_column=predicate.query_column,
        schema_column=predicate.schema_column,
        relations=predicate.relations,
        arena=predicate.arena,
    )


def rewrite_string_empty_compare(predicate, telemetry, *, plan_context):
    """
    Rewrite empty-string comparisons to `IsEmpty` / `IsNotEmpty` UNARY_OPERATOR
    nodes. Modelling these as unary operators (same shape as `IsNull`) lets
    later optimisations (e.g. metadata-only push-down to the IO layer) treat
    all metadata-answerable predicates uniformly.

    Forms recognised (sides may appear in either order):
      col = ''                         → IsEmpty(col)
      col != ''                        → IsNotEmpty(col)
      LENGTH(col) = 0                  → IsEmpty(col)
      LENGTH(col) <> 0                 → IsNotEmpty(col)
      LENGTH(col) < 1 / <= 0           → IsEmpty(col)
      LENGTH(col) > 0 / >= 1           → IsNotEmpty(col)

    Also matches the CHAR_LENGTH and CHARACTER_LENGTH aliases of LENGTH.
    LENGTH never returns a negative value and NULL-propagates, so the rewrites
    preserve SQL 3VL semantics.
    """
    if predicate.node_type != NodeType.COMPARISON_OPERATOR:
        return predicate

    # ------------------------------------------------------------------
    # Form 1: col {=, !=} ''
    # ------------------------------------------------------------------
    if predicate.value in {"Eq", "NotEq"}:
        if (
            predicate.left.node_type == NodeType.IDENTIFIER
            and predicate.right.node_type == NodeType.LITERAL
        ):
            ident, literal = predicate.left, predicate.right
        elif (
            predicate.right.node_type == NodeType.IDENTIFIER
            and predicate.left.node_type == NodeType.LITERAL
        ):
            ident, literal = predicate.right, predicate.left
        else:
            ident = literal = None

        if ident is not None:
            col_type = ident.schema_column.category if ident.schema_column is not None else None
            val = literal.value
            if (
                col_type in {LogicalCategory.VARCHAR, LogicalCategory.VARBINARY}
                and val is not None
                and val == b""
            ):
                op_name = "IsEmpty" if predicate.value == "Eq" else "IsNotEmpty"
                telemetry.optimization_predicate_rewriter_string_empty_compare += 1
                return _build_emptiness_node(predicate, ident, op_name)

    # ------------------------------------------------------------------
    # Form 2: LENGTH(col) <op> <int_literal>
    # ------------------------------------------------------------------
    if (
        predicate.left.node_type == NodeType.FUNCTION
        and predicate.left.value in _LENGTH_FN_NAMES
        and predicate.right.node_type == NodeType.LITERAL
    ):
        func_node, literal, operator = predicate.left, predicate.right, predicate.value
    elif (
        predicate.right.node_type == NodeType.FUNCTION
        and predicate.right.value in _LENGTH_FN_NAMES
        and predicate.left.node_type == NodeType.LITERAL
    ):
        func_node, literal = predicate.right, predicate.left
        operator = _FLIP_OP.get(predicate.value)
        if operator is None:
            return predicate
    else:
        return predicate

    if not func_node.parameters or len(func_node.parameters) != 1:
        return predicate
    inner = func_node.parameters[0]
    if inner.node_type != NodeType.IDENTIFIER:
        return predicate
    col_type = inner.schema_column.category if inner.schema_column is not None else None
    if col_type not in {LogicalCategory.VARCHAR, LogicalCategory.VARBINARY}:
        return predicate

    val = literal.value
    if val is None or not isinstance(val, int) or isinstance(val, bool):
        return predicate

    op_name = _LENGTH_COMPARE_REWRITES.get((operator, val))
    if op_name is None:
        return predicate

    telemetry.optimization_predicate_rewriter_string_empty_compare += 1
    return _build_emptiness_node(predicate, inner, op_name)


_EPOCH = datetime.datetime(1970, 1, 1)
#: Ticks per second for each TimestampUnit, indexed by the unit's own enum value.
_TICKS_PER_SECOND = (1, 10**3, 10**6, 10**9)


def _canonical_temporal_literal_value(dt: datetime.datetime, column_ct: ColumnType):
    """A temporal literal's value in the representation the engine stores it in.

    A TIMESTAMP literal is an epoch INTEGER in the column's own unit and a DATE
    literal is days since the epoch — the form every other producer of one emits,
    and the form this same function's own parsing step (above) goes out of its way
    to read. Handing back a `datetime` instead is a value/type-tag divergence: the
    node claims TIMESTAMP but carries something no consumer of a TIMESTAMP literal
    expects. It reached the cost model as
    `min(datetime.datetime(...), 946693884000000)` and killed
    `WHERE TRUNC(ts, 'hour') <= <literal>` with a bare Python TypeError, while the
    un-rewritten `WHERE ts <= <literal>` — whose literal is an int — was fine.

    Anything that is not TIMESTAMP or DATE is returned unchanged: the caller falls
    back to VARCHAR when the column has no schema_column, and inventing an integer
    for a type that does not store one would be a second divergence, not a fix.
    """
    category = column_ct.category
    if category == LogicalCategory.TIMESTAMP:
        unit = column_ct.logical.unit.value if column_ct.logical is not None else 2
        delta = dt - _EPOCH
        return (delta.days * 86400 + delta.seconds) * _TICKS_PER_SECOND[unit] + (
            delta.microseconds * _TICKS_PER_SECOND[unit] // 10**6
        )
    if category == LogicalCategory.DATE:
        return (dt - _EPOCH).days
    return dt


def rewrite_date_trunc_to_range(predicate, telemetry: QueryTelemetry, *, plan_context):
    """
    Rewrite temporal TRUNC comparisons to range comparisons for better pushdown eligibility.

    Examples:
    TRUNC(col, 'year') = '1970-01-01'  → col >= '1970-01-01' AND col < '1971-01-01'
    TRUNC(col, 'month') <= '2021-02-01' → col < '2021-03-01'
    TRUNC(col, 'day') > '2021-01-15'    → col >= '2021-01-16'
    """

    # Extract the TRUNC function and the comparison value
    # Determine which side is the function and which is the literal
    if predicate.left.node_type == NodeType.FUNCTION and predicate.left.value == "TRUNC":
        func_node = predicate.left
        literal_node = predicate.right
        operator = predicate.value
        is_left_func = True
    elif predicate.right.node_type == NodeType.FUNCTION and predicate.right.value == "TRUNC":
        func_node = predicate.right
        literal_node = predicate.left
        operator = predicate.value
        # Flip the operator if the function is on the right
        flip_ops = {
            "Lt": "Gt",
            "Gt": "Lt",
            "LtEq": "GtEq",
            "GtEq": "LtEq",
            "Eq": "Eq",
            "NotEq": "NotEq",
        }
        operator = flip_ops.get(operator, operator)
        is_left_func = False
    else:
        return predicate

    # Ensure the function has the right structure
    if len(func_node.parameters) != 2:
        return predicate

    column_node = func_node.parameters[0]
    unit_node = func_node.parameters[1]

    # Unit must be a literal string
    if unit_node.node_type != NodeType.LITERAL or type(unit_node.value) is not bytes:
        return predicate

    unit = unit_node.text().lower()

    # Literal must be a string or timestamp
    if literal_node.node_type != NodeType.LITERAL:
        return predicate

    # Parse the literal value. Once ConstantFolding has evaluated a
    # CAST('...' AS TIMESTAMP/DATE), the literal arrives as an INTEGER in the
    # column's native unit — TIMESTAMP: microseconds since epoch; DATE: days
    # since epoch. parse_iso would misread such an integer as epoch SECONDS
    # (e.g. a 2026 timestamp of ~1.78e15 µs read as seconds lands ~56 million
    # years out and overflows datetime), silently returning None and aborting
    # the whole rewrite. Convert an integer temporal literal by its own type
    # first, falling back to parse_iso for strings / datetimes.
    literal_value = literal_node.value
    literal_cat = None if literal_node.type is None else literal_node.type.category
    # A TIME bucket has no calendar range to rewrite to (the hour after 23:00 is no
    # TIME), and a TIME prunes nothing, so the comparison stays as written.
    if literal_cat == LogicalCategory.TIME:
        return predicate
    if (
        isinstance(literal_value, int)
        and not isinstance(literal_value, bool)
        and literal_cat in (LogicalCategory.TIMESTAMP, LogicalCategory.DATE)
    ):
        import datetime as _datetime

        if literal_cat == LogicalCategory.TIMESTAMP:
            parsed_literal = _datetime.datetime(1970, 1, 1) + _datetime.timedelta(
                microseconds=literal_value
            )
        else:  # DATE — integer days since epoch
            parsed_literal = _datetime.datetime(1970, 1, 1) + _datetime.timedelta(
                days=literal_value
            )
    else:
        parsed_literal = parse_iso(literal_value)
    if parsed_literal is None:
        return predicate

    # Compute floor and next boundary
    try:
        floor_val = truncate_single(parsed_literal, unit)
        next_floor = add_single_unit(floor_val, unit, 1)
    except ValueError:
        # Unsupported unit
        return predicate

    # Determine if the literal is aligned (already at the boundary)
    is_aligned = parsed_literal == floor_val

    telemetry.optimization_predicate_rewriter_date_trunc_to_range += 1

    # Get the column's actual type to match the literal type
    column_ct = _lt.VARCHAR  # ColumnType for the schema_column
    if column_node.schema_column:
        column_ct = column_node.schema_column.column_type or _lt.VARCHAR

    # Helper function to create a literal timestamp node with the column's type
    def make_timestamp_literal(dt, *, plan_context):
        lit = Literal(
            value=_canonical_temporal_literal_value(dt, column_ct),
            type=column_ct,
            arena=plan_context.expressions,
        )
        lit.schema_column = plan_context.columns.computed(
            ExpressionColumn, "", column_type=column_ct
        )
        return lit

    # Rewrite based on operator and alignment
    if operator == "Eq":
        if not is_aligned:
            # A truncated value is always aligned, so a non-aligned literal is never
            # equal to it - FALSE for every non-null input, but NULL for a NULL one,
            # which a SELECT list shows. See `_decided_unless_null`.
            return _decided_unless_null(predicate, column_node, False)

        # Aligned equality: col >= floor AND col < next
        floor_literal = make_timestamp_literal(floor_val, plan_context=plan_context)
        next_literal = make_timestamp_literal(next_floor, plan_context=plan_context)

        gte_pred = Comparison(
            value="GtEq",
            left=column_node,
            right=floor_literal,
            schema_column=plan_context.columns.computed(
                ExpressionColumn, "", column_type=_lt.BOOLEAN
            ),
            arena=plan_context.expressions,
        )

        lt_pred = Comparison(
            value="Lt",
            left=column_node,
            right=next_literal,
            schema_column=plan_context.columns.computed(
                ExpressionColumn, "", column_type=_lt.BOOLEAN
            ),
            arena=plan_context.expressions,
        )

        return _connective_in_place_of(predicate, NodeType.AND, "And", gte_pred, lt_pred)

    elif operator == "Lt":
        # col < floor
        return predicate.replace(
            value="Lt", left=column_node, right=make_timestamp_literal(
                floor_val, plan_context=plan_context
            )
        )

    elif operator == "LtEq":
        # col < next_floor
        return predicate.replace(
            value="Lt", left=column_node, right=make_timestamp_literal(
                next_floor, plan_context=plan_context
            )
        )

    elif operator == "Gt":
        # col >= next_floor
        return predicate.replace(
            value="GtEq", left=column_node, right=make_timestamp_literal(
                next_floor, plan_context=plan_context
            )
        )

    elif operator == "GtEq":
        # col >= floor (aligned) or col >= next_floor (non-aligned)
        bound = floor_val if is_aligned else next_floor
        return predicate.replace(
            value="GtEq", left=column_node, right=make_timestamp_literal(
                bound, plan_context=plan_context
            )
        )

    elif operator == "NotEq":
        if not is_aligned:
            # A truncated value is always aligned, so it differs from a non-aligned
            # literal for EVERY non-null row. The range below says "outside the
            # bucket containing the literal", which is only `!=` for an ALIGNED
            # literal: here it dropped every row of that bucket
            # (`TRUNC(ts, 'day') != '2012-04-28 12:00'` lost 2 of 2,000 rows).
            return _decided_unless_null(predicate, column_node, True)

        # col < floor OR col >= next_floor - create an OR node
        lt_pred = Comparison(
            value="Lt",
            left=column_node,
            right=make_timestamp_literal(floor_val, plan_context=plan_context),
            schema_column=plan_context.columns.computed(
                ExpressionColumn, "", column_type=_lt.BOOLEAN
            ),
            arena=plan_context.expressions,
        )

        gte_pred = Comparison(
            value="GtEq",
            left=column_node,
            right=make_timestamp_literal(next_floor, plan_context=plan_context),
            schema_column=plan_context.columns.computed(
                ExpressionColumn, "", column_type=_lt.BOOLEAN
            ),
            arena=plan_context.expressions,
        )

        return _connective_in_place_of(predicate, NodeType.OR, "Or", lt_pred, gte_pred)

    return predicate


# Operator flip for when the integer side appears on the right of the literal.
_INT_FRAC_FLIP = {
    "Eq": "Eq",
    "NotEq": "NotEq",
    "Lt": "Gt",
    "LtEq": "GtEq",
    "Gt": "Lt",
    "GtEq": "LtEq",
}
_INT64_MIN = -(2**63)
_INT64_MAX = 2**63 - 1


def _unwrap_ipv4_retag(addr_node):
    """Return the operand of a pure ``UINT32 -> IPV4`` CAST, or ``addr_node`` itself.

    IPv4 is ``DrakenType.UINT32`` refined by a ``LogicalKind.IPV4`` descriptor — the
    physical buffer is the same four bytes either way, every uint32 is a valid
    address, and the two orderings are the same ordering. So in the VALUE context of
    a comparison the cast is a pure retag: ``CAST(col, IPV4) >= n`` and ``col >= n``
    select identical rows, and neither can fail where the other did not.

    RedundantCastElimination does not fold it, correctly — ``ColumnType`` equality is
    physical AND descriptor, and dropping the descriptor in an IDENTITY context would
    render addresses as bare integers. Here nothing downstream reads the cast's
    identity: the node is being replaced by a range on the raw column.

    Stripping it is what lets the bounds reach the reader. Everything downstream of
    this rewrite — PredicateCompaction's range merge, PredicatePushdown's
    ``_normalize_col_op_lit`` (which refuses ANY condition containing a CAST) and the
    connector's own ``can_push`` — keys on a bare IDENTIFIER. With the cast left on,
    a CIDR predicate reached none of them and every row was read and materialised.

    Deliberately narrow: only UINT32, only IPV4. An INT64-stored address is NOT
    covered — that cast RAISES on a value outside [0, 2**32) rather than wrapping, so
    stripping it would turn a query that errors into one that quietly returns rows.
    """
    if addr_node.node_type != NodeType.CAST:
        return addr_node
    if addr_node.value != "IPV4":
        return addr_node

    operand = addr_node.left
    if operand is None:
        return addr_node

    operand_type = operand.schema_column.column_type if operand.schema_column is not None else None
    if operand_type is None or operand_type.physical != _DrakenType.UINT32:
        return addr_node

    return operand


def rewrite_cidr_to_range(predicate, telemetry: QueryTelemetry, *, plan_context):
    """
    Rewrite IPv4 CIDR containment against a LITERAL network into a range.

        addr <<= '10.0.0.0/8'   → addr BETWEEN 167772160 AND 184549375
        '10.0.0.0/8' >>= addr   → the same (the operands are order-agnostic)
        addr <<= '1.2.3.4/32'   → addr = 16909060

    Because the 32 bits ARE the address (draken/core/ipv4.h), a network is
    exactly the closed unsigned interval [base, broadcast]: `(ip & mask) == base`
    and `base <= ip <= broadcast` select precisely the same rows.

    This is the difference between a full scan and a pruned one. Containment is
    otherwise an opaque native kernel call, so it can only run AFTER every row
    has been read and materialised: it is not in `_SIMPLE_COMPARISON_OPS`, so it
    never reaches the connector, never prunes a manifest or a row group, and has
    no selectivity estimate beyond the flat default. A range on the underlying
    UINT32 gets all of that for free, which for a selective network over a large
    partitioned table decides how much data is read at all — the dominant cost.

    The bounds come from draken's own parser via `ipv4_parse_cidr`, never from a
    parser written here: the planner and the kernel disagreeing about which
    addresses '10.0.0.0/8' contains would be a silently-wrong ACL. An
    unparseable CIDR is left ALONE rather than raised on — this is an
    optimisation, and declining leaves the kernel to raise the error it always
    raised, at the point it always raised it.

    NULL: a NULL address gives NULL from both the kernel and the range.

    The result is a BETWEEN, not an `AND` of two comparisons, and that is
    load-bearing. This rewrite runs AFTER SplitConjunctivePredicates, so nothing
    re-splits what it emits, and PredicatePushdown only ever COLLECTS a Filter
    whose condition root is a comparison, a BETWEEN or a unary operator — an `AND`
    root is left exactly where it sits, which for this query meant stranded above
    a join, filtering a materialised 500k-row join result. An `AND` only ever
    reached a scan because PredicateCompaction happened to fold it back into a
    BETWEEN, and compaction requires a bare IDENTIFIER on the left — so the moment
    the address was a CAST (the normal shape, see below) the whole chain silently
    went away. Emitting the compacted form directly makes this rewrite carry its
    own pushability instead of borrowing another strategy's.
    """
    if predicate.node_type != NodeType.COMPARISON_OPERATOR:
        return predicate
    if predicate.value not in ("IPContainedBy", "IPContains"):
        return predicate

    # Identify the literal (network) side by NODE TYPE rather than by which
    # operator spelling was used — `<<=` and `>>=` are the same predicate with
    # the operands swapped, exactly as the kernel treats them.
    left, right = predicate.left, predicate.right
    if right.node_type == NodeType.LITERAL and left.node_type != NodeType.LITERAL:
        addr_node, cidr_node = left, right
    elif left.node_type == NodeType.LITERAL and right.node_type != NodeType.LITERAL:
        addr_node, cidr_node = right, left
    else:
        # Both literals (constant folding's job) or neither (a column of CIDRs):
        # the kernel remains the only thing that can evaluate this.
        return predicate

    if not isinstance(cidr_node.value, (str, bytes)):
        return predicate

    # The address must be what the kernel admits — physical UINT32 (an IPv4 rides
    # it). The binder admits any INTEGER, which the kernel then refuses; answering
    # an INT64 `<<=` here would make the rewrite change which queries fail.
    addr_ct = addr_node.schema_column.column_type if addr_node.schema_column is not None else None
    if addr_ct is None or addr_ct.physical != _DrakenType.UINT32:
        return predicate

    from draken.draken_native import ipv4_parse_cidr

    try:
        base, upper, prefix = ipv4_parse_cidr(cidr_node.value)
    except ValueError:
        # Not a CIDR we can bound. Leave the predicate for the kernel to reject
        # at runtime with its own message — see the docstring.
        return predicate

    telemetry.optimization_predicate_rewriter_cidr_to_range += 1

    # Only now that the CIDR has parsed and the rewrite is certain to happen:
    # unwrap a pure UINT32->IPV4 retag off the address, so the bounds land on the
    # raw stored column. Done HERE and not earlier because the decline paths above
    # must hand the kernel back byte-for-byte what it was given — an optimisation
    # does not get to change which queries fail.
    addr_node = _unwrap_ipv4_retag(addr_node)

    # A /32 is a single host: one equality prunes better than two bounds.
    # New nodes carrying the input's identity (it computes the same thing), never
    # edits of the input: it can be held elsewhere, and in a SELECT list its
    # identity is what the projected column is referenced by.
    #
    # The bounds are IPV4 literals, not bare integers: the rendering of an address
    # comes from the literal's descriptor (formatter._format_literal), and the cast
    # that carried it on the column was just unwrapped. An integer bound printed the
    # plan as `BETWEEN 3232236544 AND 3232236799`. Same physical UINT32, same value.
    if prefix == 32:
        return predicate.replace(value="Eq", left=addr_node, right=build_literal_node(
            int(base), suggested_type=_lt.IPV4, plan_context=plan_context
        )
        )

    # A network is a CLOSED interval, so both bounds are inclusive. This is the
    # same node PredicateCompaction builds for a merged range (_build_range_node),
    # which is what makes it pushable — see the docstring.
    return Between(
        value=(True, True),
        left=addr_node,
        right=build_literal_node(int(base), suggested_type=_lt.IPV4, plan_context=plan_context),
        centre=build_literal_node(int(upper), suggested_type=_lt.IPV4, plan_context=plan_context),
        alias=predicate.alias,
        query_column=predicate.query_column,
        schema_column=predicate.schema_column,
        relations=predicate.relations,
        arena=plan_context.expressions,
    )


def rewrite_int_vs_fractional_const(predicate, telemetry: QueryTelemetry, *, plan_context):
    """
    Rewrite `integer_expr <op> float_literal` to an equivalent integer comparison.

    An integer can never lie strictly between two consecutive integers, so a
    comparison against a float literal collapses to an exact integer bound:

        id >  4.5  → id >= 5        id <  4.5  → id <= 4
        id >= 4.5  → id >= 5        id <= 4.5  → id <= 4
        id =  4.5  → id <> id       id != 4.5  → id = id
                     (FALSE, or NULL for a NULL id)  (TRUE, or NULL for a NULL id)
        id =  4.0  → id =  4        id >  4.0  → id >  4   (whole float: exact)

    This keeps the comparison on the native integer fast path (no FLOAT64
    promotion of the column) and lets integer predicates push to storage for
    row-group pruning. The runtime float-promotion path remains the general
    fallback for the cases this rewrite declines (non-finite literals, or
    floor/ceil outside the INT64 range).
    """
    if predicate.node_type != NodeType.COMPARISON_OPERATOR:
        return predicate
    op = predicate.value
    if op not in _INT_FRAC_FLIP:
        return predicate

    # Identify the integer-expression side and the float-literal side. The
    # literal may sit on either side; normalise to `col <op> lit` order.
    left, right = predicate.left, predicate.right
    if right.node_type == NodeType.LITERAL and left.node_type != NodeType.LITERAL:
        col_node, lit_node = left, right
    elif left.node_type == NodeType.LITERAL and right.node_type != NodeType.LITERAL:
        col_node, lit_node = right, left
        op = _INT_FRAC_FLIP[op]
    else:
        return predicate

    col_cat = col_node.schema_column.category if col_node.schema_column is not None else None
    if col_cat != LogicalCategory.INTEGER:
        return predicate

    val = lit_node.value
    if not isinstance(val, float) or isinstance(val, bool):
        return predicate
    if not math.isfinite(val):
        return predicate

    lo = math.floor(val)
    hi = math.ceil(val)
    if lo < _INT64_MIN or hi > _INT64_MAX:
        return predicate

    telemetry.optimization_predicate_rewriter_int_fractional_const += 1

    # Fractional literal where equality can never hold. The answer is decided for
    # every NON-NULL row (FALSE for `=`, TRUE for `!=`) but is still NULL for a
    # NULL row, so it is NOT a constant: collapsing to one kept the NULL rows under
    # `WHERE id != 4.5` (2,000 rows where 1,589 are correct) and turned the NULLs of
    # `SELECT id = 4.5` into FALSE. See `_decided_unless_null`.
    if lo != hi and op in ("Eq", "NotEq"):
        return _decided_unless_null(predicate, col_node, op == "NotEq")

    if lo == hi:
        # Whole-valued float (e.g. 4.0): exact integer comparison, same operator.
        final_op, bound = op, lo
    elif op in ("Gt", "GtEq"):
        final_op, bound = "GtEq", hi
    else:  # Lt, LtEq
        final_op, bound = "LtEq", lo

    return predicate.with_fields(
        left=col_node,
        right=build_literal_node(int(bound), plan_context=plan_context),
        value=final_op,
    )


def _decided_unless_null(predicate, operand, value: bool):
    """A NEW predicate: `value` for every row where `operand` is not NULL, else NULL.

    A comparison whose answer is fixed for every non-null input (`int_col = 4.5`
    can never hold) is still NULL on a NULL row, and that NULL is visible in a
    SELECT list, under NOT, inside IS [NOT] NULL / IS TRUE, or as a CASE/IIF
    condition. So it is not a constant. It is written as the operand compared to
    ITSELF: `x = x` is TRUE, and `x <> x` FALSE, for every non-null x, and both
    are NULL for a null one - exact under three-valued logic, and still a plain
    comparison every filter kernel and pushdown accepts.

    The operand is evaluated twice, so this only fires when it is a column
    reference; any other expression could be volatile. Otherwise the predicate is
    returned unchanged and the kernel evaluates it, which is also exact.

    A new node rather than an edit of `predicate`: an expression node can be
    reachable from more than one place. It keeps `predicate`'s identity, because
    it computes the same value.
    """
    if operand is None or operand.node_type != NodeType.IDENTIFIER:
        return predicate
    return Comparison(
        value="Eq" if value else "NotEq",
        left=operand,
        right=operand.copy(),
        schema_column=predicate.schema_column,
        query_column=predicate.query_column,
        alias=predicate.alias,
        arena=predicate.arena,
    )


# LOWER and UPPER, as the fixed-point test each one implies.
_CASE_FOLDS = {"LOWER": str.lower, "UPPER": str.upper}


def _ascii_literal_text(value) -> Optional[str]:
    """`value` as an ASCII `str`, or None. A VARCHAR literal reaches here as
    `bytes` (the draken string edge is bytes-only) and an NVARCHAR one as `str`,
    so both spellings are accepted — but only while every byte is ASCII, which
    is what makes the reasoning below independent of which fold ran."""
    if isinstance(value, (bytes, bytearray)):
        return bytes(value).decode("ascii") if all(byte < 0x80 for byte in value) else None
    if isinstance(value, str):
        return value if all(ord(char) < 0x80 for char in value) else None
    return None


def rewrite_unsatisfiable_case_fold(predicate, telemetry: QueryTelemetry):
    """Collapse `LOWER(col) = 'Opteryx'` to FALSE for every non-null `col`.

    Written as `col <> col` (see `_decided_unless_null`), not as a constant FALSE:
    `LOWER(NULL)` is NULL, and that NULL must survive in a SELECT list, under NOT
    and inside IS NULL. Only fires when the fold's argument is a column.

    `LOWER` returns no value containing an uppercase ASCII letter — under EITHER
    of the engine's two folds, the ASCII byte fold VARCHAR takes and the Unicode
    codepoint fold NVARCHAR takes, because no Unicode lowercase mapping produces
    an ASCII capital. So a literal that is not its own lower-case cannot be
    equalled by the function's output for ANY input, and the comparison is false
    for every row. `UPPER` is the mirror.

    The literal is required to be pure ASCII, which is what lets one test stand
    for both folds: outside ASCII the two disagree (Kelvin sign U+212A folds to
    'k' under one and not the other), and a rewrite that depends on which one ran
    would be a wrong answer on the type it guessed wrong.

    Eq ONLY. `LOWER(col) != 'Opteryx'` is not the complement: it is NULL, not
    true, for a null row, so folding it to TRUE would admit rows a WHERE clause
    must drop. Eq has no such asymmetry — false and null are both dropped.

    This is a typo detector more than an optimisation. It is worth having
    because the alternative is a full scan that returns nothing and looks like a
    data problem.
    """
    if predicate.value != "Eq":
        return predicate

    for function_node, literal_node in (
        (predicate.left, predicate.right),
        (predicate.right, predicate.left),
    ):
        if (
            function_node is None
            or function_node.node_type != NodeType.FUNCTION
            or function_node.value not in _CASE_FOLDS
            or literal_node is None
            or literal_node.node_type != NodeType.LITERAL
        ):
            continue

        text = _ascii_literal_text(literal_node.value)
        if text is None or text == _CASE_FOLDS[function_node.value](text):
            return predicate

        # FALSE for every non-null row, and NULL for a null one - `UPPER(NULL)` is
        # NULL - so the fold's argument decides nullness. Collapsing to a constant
        # FALSE was only right at the top of a WHERE clause; in a SELECT list, under
        # NOT or inside IS NULL it answered FALSE where NULL is correct.
        (argument,) = function_node.parameters
        rewritten = _decided_unless_null(predicate, argument, False)
        if rewritten is not predicate:
            telemetry.optimization_predicate_rewriter_unsatisfiable_case_fold += 1
        return rewritten

    return predicate


# Define dispatcher conditions and actions
dispatcher: Dict[str, Callable] = {
    "rewrite_in_to_eq": rewrite_in_to_eq,
    "reorder_interval_calc": reorder_interval_calc,
    "rewrite_date_trunc_to_range": rewrite_date_trunc_to_range,
}


# Dispatcher conditions
def _rebind_function_node(function_node, origin: str = None):
    """Rebind a newly-created function node to its catalog entry.

    `origin` names the SQL construct this node was rewritten from (e.g.
    "CASE"). A branch-type mismatch (IncompatibleTypesError) only becomes
    visible once the catalog resolves this synthetic node — by which point
    the user's original syntax is gone, so the error would otherwise name a
    function (e.g. IFNULL) they never wrote. Re-raising with `origin` and the
    target column attached points back at what's actually in their query.
    """
    from opteryx.exceptions import IncompatibleTypesError
    from opteryx.expression.functions import get_catalog

    try:
        resolved = get_catalog().resolve(function_node.value, list(function_node.parameters))
    except IncompatibleTypesError as err:
        if origin is None:
            raise
        column = function_node.alias or (
            function_node.schema_column.name if function_node.schema_column is not None else None
        )
        where = f" (column '{column}')" if column else ""
        raise IncompatibleTypesError(
            message=f"{err} [the optimizer rewrote a {origin} expression{where} into {function_node.value}]"
        ) from err
    if resolved is None:
        raise ValueError(f"Unable to resolve function '{function_node.value}'")
    function_node.function_ref = resolved


def _is_safe(node) -> bool:
    """Return True iff node is safe to evaluate eagerly (no exceptions, no side effects)."""
    if node is None:
        return True
    nt = node.node_type
    if nt in (NodeType.LITERAL, NodeType.IDENTIFIER):
        return True
    if nt == NodeType.CAST:
        return False
    if nt == NodeType.BINARY_OPERATOR:
        if node.value in {"Divide", "Modulo"}:
            return False
        return _is_safe(node.left) and _is_safe(node.right)
    if nt == NodeType.FUNCTION:
        return all(_is_safe(p) for p in (node.parameters or []))
    return False


# Physical casts that can NEVER map a non-NULL input to NULL: identity, and
# value-preserving numeric widenings. Deliberately narrow — this is the exact family
# a CASE branch type-blend inserts, and nothing else earns the benefit of the doubt.
# Excluded on purpose: every narrowing (can overflow), string<->numeric (can fail to
# parse), DECIMAL/temporal/VARIANT, and every TRY_ cast (whose entire contract is to
# yield NULL on failure).
_NULL_PRESERVING_WIDENING: Dict[str, frozenset] = {
    "INT8":    frozenset({"INT8", "INT16", "INT32", "INT64", "FLOAT32", "FLOAT64"}),
    "INT16":   frozenset({"INT16", "INT32", "INT64", "FLOAT32", "FLOAT64"}),
    "INT32":   frozenset({"INT32", "INT64", "FLOAT64"}),  # not FLOAT32: 2^31 > 2^24
    "INT64":   frozenset({"INT64"}),
    "UINT8":   frozenset({"UINT8", "UINT16", "UINT32", "UINT64",
                          "INT16", "INT32", "INT64", "FLOAT32", "FLOAT64"}),
    "UINT16":  frozenset({"UINT16", "UINT32", "UINT64",
                          "INT32", "INT64", "FLOAT32", "FLOAT64"}),
    "UINT32":  frozenset({"UINT32", "UINT64", "INT64", "FLOAT64"}),
    "UINT64":  frozenset({"UINT64"}),
    "FLOAT32": frozenset({"FLOAT32", "FLOAT64"}),
    "FLOAT64": frozenset({"FLOAT64"}),
}


def _physical_name(expression) -> str:
    """Physical DrakenType name bound to an expression, or '' when untyped."""
    schema_column = expression.schema_column
    column_type = schema_column.column_type if schema_column is not None else None
    if column_type is None:
        return ""
    return column_type.physical.name


def _is_null_preserving_cast(cast_node) -> bool:
    """True iff this CAST cannot turn a non-NULL value into NULL."""
    target_name = (cast_node.value or "").upper()
    if target_name.startswith("TRY_"):
        return False  # TRY_ exists precisely to yield NULL on failure
    if cast_node.format is not None:
        return False  # a FORMAT-driven parse can fail on a non-NULL input
    source = cast_node.left
    if source is None:
        return False
    source_physical = _physical_name(source)
    target_physical = _physical_name(cast_node)
    if not source_physical or not target_physical:
        return False
    return target_physical in _NULL_PRESERVING_WIDENING.get(source_physical, frozenset())


def _identity_through_transparent(expression):
    """`schema_column.identity` of an expression, seeing through wrappers that change
    neither which value it denotes nor which rows are NULL.

    The IFNULL rewrite below matches `CASE WHEN x IS NULL THEN y ELSE x END` by
    comparing the identity of both mentions of `x`. Branch type-blending routinely
    wraps the ELSE mention in a CAST the user never wrote — `surface_pressure`
    (FLOAT32) against a FLOAT64 literal binds as `surface_pressure::FLOAT64` — and the
    wrapper carries its OWN identity, so the two stopped matching and the rewrite
    silently declined for every blended CASE. Looking through the wrapper restores it.

    The look-through is NOT unconditional. The rewrite re-points the null test at the
    wrapped expression (`IFNULL(CAST(x), y)` tests `CAST(x) IS NULL`, not `x IS NULL`),
    so an unwrapped cast that can produce NULL from a non-NULL input would change the
    answer: `CASE WHEN x IS NULL THEN y ELSE CAST(x AS INTEGER) END` over an
    unparseable string yields NULL, while `IFNULL(CAST(x AS INTEGER), y)` yields y.
    Only casts that provably cannot do that are crossed. NESTED is the sanctioned
    transparent wrapper (a parenthesis) and is always safe.
    """
    while expression is not None:
        node_type = expression.node_type
        if node_type == NodeType.NESTED:
            expression = expression.centre
            continue
        if node_type == NodeType.CAST and _is_null_preserving_cast(expression):
            expression = expression.left
            continue
        break
    if expression is None:
        return None
    schema_column = expression.schema_column
    return schema_column.identity if schema_column is not None else None


def _rewrite_case_node(node, telemetry: QueryTelemetry):
    """Rewrite a NodeType.CASE node to IFNULL or IIF when safe."""
    if len(node.conditions) != 1 or node.else_result is None:
        return node
    cond = node.conditions[0]
    then_ = node.results[0]
    else_ = node.else_result

    # CASE WHEN x IS NULL THEN y ELSE x END → IFNULL(x, y)
    if (
        cond.node_type == NodeType.UNARY_OPERATOR
        and cond.value == "IsNull"
        and _is_safe(then_)
    ):
        # `else_` itself (wrapper and all) stays the IFNULL argument — only the
        # identity MATCH looks through it. Unwrapping the argument would drop the
        # blend cast and hand back the narrower branch type.
        cond_identity = _identity_through_transparent(cond.centre)
        else_identity = _identity_through_transparent(else_)
        if cond_identity is not None and cond_identity == else_identity:
            telemetry.optimization_predicate_rewriter_case_to_ifnull += 1
            new_node = Function(
                value="IFNULL",
                parameters=[else_, then_],
                alias=node.alias,
                schema_column=node.schema_column,
                arena=node.arena,
            )
            _rebind_function_node(new_node, origin="CASE")
            return new_node

    # CASE WHEN c THEN y ELSE z END → IIF(c, y, z) when condition and both branches are safe
    if _is_safe(cond) and _is_safe(then_) and _is_safe(else_):
        telemetry.optimization_predicate_rewriter_case_to_iif += 1
        new_node = Function(
            value="IIF",
            parameters=[cond, then_, else_],
            alias=node.alias,
            schema_column=node.schema_column,
            arena=node.arena,
        )
        _rebind_function_node(new_node, origin="CASE")
        return new_node

    return node


def _rewrite_predicate(predicate, telemetry: QueryTelemetry, *, plan_context):
    if predicate.node_type == NodeType.CASE:
        # the conditions and branches first: a CONCAT in a branch has no kernel and
        # is only runnable once desugared to `||` here
        predicate = rewrite_children(
            predicate,
            lambda child: _rewrite_predicate(child, telemetry, plan_context=plan_context),
            share=True,
        )
        return _rewrite_case_node(predicate, telemetry)
    if predicate.node_type == NodeType.FUNCTION:
        # the arguments first: a call nested in another function's arguments
        # (LENGTH(REGEXP_EXTRACT(..)), CONCAT(CONCAT(a, b), c)) is rewritten too
        predicate = rewrite_children(
            predicate,
            lambda child: _rewrite_predicate(child, telemetry, plan_context=plan_context),
            share=True,
        )
        return _rewrite_function(predicate, telemetry, plan_context=plan_context)

    # Fuse OR'd LIKE/ILIKE on one column into a single native LIKE ANY, OR'd
    # point tests into one IN-list, OR'd `lit = ANY(col)` into one containment.
    # Each fusion neutralises the branches it absorbed to LITERAL False; prune
    # those here so the shape handed on IS the fused predicate, not `X OR False`.
    # A fully-collapsed OR is re-entered as whatever it became (an InList still
    # gets the single-member -> Eq rewrite below, and so on).
    if predicate.node_type == NodeType.OR:
        predicate = rewrite_ored_like_to_any(predicate, telemetry)
        predicate = rewrite_ored_eq_to_inlist(predicate, telemetry, plan_context=plan_context)
        predicate = rewrite_ored_any_eq_to_contains(predicate, telemetry, plan_context=plan_context)
        predicate = _prune_false_or_branches(predicate)
        if predicate.node_type == NodeType.NESTED:
            # one survivor: keep the identity-carrying wrapper, rewrite what is inside
            return predicate.with_fields(
                centre=_rewrite_predicate(predicate.centre, telemetry, plan_context=plan_context)
            )

    if predicate.node_type == NodeType.CNF:
        predicate = rewrite_cnf_eq_to_inlist(predicate, telemetry, plan_context=plan_context)
        predicate = rewrite_cnf_like_to_any(predicate, telemetry)
        predicate = rewrite_cnf_any_eq_to_contains(predicate, telemetry, plan_context=plan_context)

    predicate = rewrite_children(
        predicate,
        lambda child: _rewrite_predicate(child, telemetry, plan_context=plan_context),
        share=True,
    )

    if predicate.node_type not in {NodeType.BINARY_OPERATOR, NodeType.COMPARISON_OPERATOR}:
        # after rewrites, some filters aren't actually predicates
        return predicate

    # Rewrite temporal TRUNC comparisons to range comparisons
    if predicate.node_type == NodeType.COMPARISON_OPERATOR:
        if (predicate.left.node_type == NodeType.FUNCTION and predicate.left.value == "TRUNC") or (
            predicate.right.node_type == NodeType.FUNCTION and predicate.right.value == "TRUNC"
        ):
            predicate = rewrite_date_trunc_to_range(predicate, telemetry, plan_context=plan_context)
            # After rewrite, return early if it's no longer a comparison (e.g., became a literal or AND node)
            if predicate.node_type != NodeType.COMPARISON_OPERATOR:
                return predicate

    # Rewrite `col = ''` / `col != ''` to `IsEmpty(col)` / `IsNotEmpty(col)`.
    if predicate.node_type == NodeType.COMPARISON_OPERATOR:
        rewritten = rewrite_string_empty_compare(predicate, telemetry, plan_context=plan_context)
        if rewritten is not predicate:
            return rewritten

    # Rewrite `integer_expr <op> fractional_literal` to an exact integer bound.
    # May collapse the comparison to a boolean literal (e.g. `id = 4.5` → FALSE),
    # so return early when it is no longer a comparison.
    if predicate.node_type == NodeType.COMPARISON_OPERATOR:
        predicate = rewrite_int_vs_fractional_const(predicate, telemetry, plan_context=plan_context)
        if predicate.node_type != NodeType.COMPARISON_OPERATOR:
            return predicate

    # Collapse a case-fold equality that can never hold (`LOWER(col) = 'Mixed'`).
    # Becomes a boolean literal, so return early once it is no longer a comparison.
    if predicate.node_type == NodeType.COMPARISON_OPERATOR:
        predicate = rewrite_unsatisfiable_case_fold(predicate, telemetry)
        if predicate.node_type != NodeType.COMPARISON_OPERATOR:
            return predicate

    # Rewrite `addr <<= '10.0.0.0/8'` to the equivalent range on the underlying
    # UINT32, so the predicate can prune at the scan instead of being an opaque
    # kernel call over every materialised row. Becomes an AND of two bounds
    # (or an Eq for a /32), so return early once it is no longer a comparison.
    if predicate.node_type == NodeType.COMPARISON_OPERATOR:
        predicate = rewrite_cidr_to_range(predicate, telemetry, plan_context=plan_context)
        if predicate.node_type != NodeType.COMPARISON_OPERATOR:
            return predicate

    # String literals hold bytes (P3-c), so one branch serves VARCHAR and VARBINARY
    # patterns alike. A typed NULL pattern has no bytes to rewrite.
    if (
        predicate.right.node_type == NodeType.LITERAL
        and predicate.right.type in (_lt.VARCHAR, _lt.VARBINARY)
        and predicate.right.value is not None
    ):
        if predicate.value in {"Like", "ILike", "NotLike", "NotILike"}:
            if b"%%" in predicate.right.value:
                telemetry.optimization_predicate_rewriter_remove_adjacent_wildcards += 1
                predicate = predicate.with_fields(
                    right=predicate.right.replace(value=re.sub(b"%+", b"%", predicate.right.value))
                )

        if predicate.value in LIKE_REWRITES:
            if b"%" not in predicate.right.value and b"_" not in predicate.right.value:
                telemetry.optimization_predicate_rewriter_remove_redundant_like += 1
                predicate = predicate.with_fields(value=LIKE_REWRITES[predicate.value])

        if predicate.value in INSTR_REWRITES:
            if (
                b"_" not in predicate.right.value
                and predicate.right.value.endswith(b"%")
                and predicate.right.value.startswith(b"%")
                # An inner `%` is a wildcard, not text: without this `b'%a%b%'`
                # became a substring search for the three bytes `a%b`.
                and b"%" not in predicate.right.value[1:-1]
            ):
                telemetry.optimization_predicate_rewriter_replace_like_with_in_string += 1
                predicate = predicate.with_fields(
                    right=predicate.right.replace(value=predicate.right.value[1:-1]),
                    value=INSTR_REWRITES[predicate.value],
                )

        if predicate.value in {"Like", "ILike", "NotLike", "NotILike"}:
            if (
                predicate.right.value.endswith(b"%")
                and b"%" not in predicate.right.value[:-1]
                and b"_" not in predicate.right.value
            ):
                telemetry.optimization_predicate_rewriter_replace_like_with_starts_with += 1
                pattern_bytes = predicate.right.value[:-1]
                negated = predicate.value in {"NotLike", "NotILike"}
                func_name = "_CI_STARTS_WITH" if predicate.value in {"ILike", "NotILike"} else "_STARTS_WITH"
                fn_node = Function(
                    value=func_name,
                    parameters=[
                        predicate.left,
                        build_literal_node(pattern_bytes, plan_context=plan_context),
                    ],
                    schema_column=plan_context.columns.computed(
                        ExpressionColumn, "", column_type=_lt.BOOLEAN
                    ),
                    arena=plan_context.expressions,
                )
                _rebind_function_node(fn_node)
                predicate = _like_as_function(predicate, fn_node, negated)
            elif (
                predicate.right.value.startswith(b"%")
                and b"%" not in predicate.right.value[1:]
                and b"_" not in predicate.right.value
            ):
                telemetry.optimization_predicate_rewriter_replace_like_with_ends_with += 1
                pattern_bytes = predicate.right.value[1:]
                negated = predicate.value in {"NotLike", "NotILike"}
                func_name = "_CI_ENDS_WITH" if predicate.value in {"ILike", "NotILike"} else "_ENDS_WITH"
                fn_node = Function(
                    value=func_name,
                    parameters=[
                        predicate.left,
                        build_literal_node(pattern_bytes, plan_context=plan_context),
                    ],
                    schema_column=plan_context.columns.computed(
                        ExpressionColumn, "", column_type=_lt.BOOLEAN
                    ),
                    arena=plan_context.expressions,
                )
                _rebind_function_node(fn_node)
                predicate = _like_as_function(predicate, fn_node, negated)

        # Transformed to a FUNCTION or NOT node: nothing below applies to it.
        if predicate.node_type in {NodeType.FUNCTION, NodeType.NOT}:
            return predicate

    if predicate.value == "AnyOpEq":
        if predicate.right.node_type == NodeType.LITERAL:
            telemetry.optimization_predicate_rewriter_any_to_inlist += 1
            predicate = predicate.with_fields(value="InList")

    if predicate.value in IN_REWRITES:
        if (
            predicate.right.node_type == NodeType.LITERAL
            and isinstance(predicate.right.value, (list, tuple, set, frozenset))
            and len(predicate.right.value) == 1
        ):
            telemetry.optimization_predicate_rewriter_in_to_equals += 1
            predicate = dispatcher["rewrite_in_to_eq"](predicate, plan_context=plan_context)
            # The rewrite may hand back a plain numeric-vs-numeric Eq (e.g. an
            # INTEGER column against a FLOAT literal) that still needs the
            # cross-numeric-family handling (rewrite_int_vs_fractional_const)
            # a directly-written `col = 1.5` would have gone through above —
            # re-enter so it gets the same treatment instead of reaching the
            # native kernel as a raw, unnormalised Eq.
            return _rewrite_predicate(predicate, telemetry, plan_context=plan_context)

    # `INTERVAL '7' DAY < end - start` is `end - start > INTERVAL '7' DAY`. Put the
    # subtraction on the left so reorder_interval_calc below sees it: left unflipped
    # it compared INTERVAL with INTERVAL natively, which no kernel does, and died at
    # execution as "BC_COMPARE fast path declined".
    if (
        predicate.node_type == NodeType.COMPARISON_OPERATOR
        and predicate.value in _FLIP_OP
        and predicate.left.node_type == NodeType.LITERAL
        and predicate.right.node_type == NodeType.BINARY_OPERATOR
        and predicate.right.value == "Minus"
    ):
        _dt_left = determine_type(predicate.left)
        _dt_right = determine_type(predicate.right)
        if (
            _dt_left is not None and _dt_left.category == LogicalCategory.INTERVAL
            and _dt_right is not None and _dt_right.category == LogicalCategory.INTERVAL
        ):
            predicate = predicate.replace(
                value=_FLIP_OP[predicate.value],
                left=predicate.right,
                right=predicate.left,
            )

    if (
        predicate.node_type == NodeType.COMPARISON_OPERATOR
        and predicate.left.node_type == NodeType.BINARY_OPERATOR
    ):
        _dt_left = determine_type(predicate.left)
        _dt_right = determine_type(predicate.right)
        if (
            _dt_left is not None and _dt_left.category == LogicalCategory.INTERVAL
            and _dt_right is not None and _dt_right.category == LogicalCategory.INTERVAL
        ):
            telemetry.optimization_predicate_rewriter_date_ += 1
            predicate = dispatcher["reorder_interval_calc"](predicate, plan_context=plan_context)

    return predicate


def _stringify_for_concat(node, *, plan_context):
    """Coerce a CONCAT/CONCAT_WS operand to VARCHAR, unless it is already
    string-family (VARCHAR/NVARCHAR/VARBINARY) or NULL-typed.

    CONCAT/CONCAT_WS are rewritten to `||` (StringConcat) chains, and StringConcat
    is string-only natively (binop_string_concat, function_string_extra.cpp
    header), so an operand with no string type cannot be handed to it.

    The cast is now a BACKSTOP, not the main path. CONCAT/CONCAT_WS declare one
    overload per string type, so a genuinely non-string operand (`CONCAT(id,
    name)`) is refused by overload resolution at BIND and never reaches here —
    that coercion was deliberately removed (architect, 2026-08-09; see
    RATIFIED/string-concatenation-requires-homogeneous-string-types). What still
    arrives untyped is a node the binder could not type at all (determine_type
    returns None), and VARCHAR is the only thing to do with one.

    A NULL-typed operand is passed through unwrapped: StringConcat already
    short-circuits `x || NULL` to NULL via the dedicated NULL-operand rule in
    operator_map.determine_type, so no cast is needed to make it type-check.

    Built directly (a `Cast` with a synthesized
    schema_column) rather than through the binder — this rewrite runs POST-bind,
    so there is no second binder pass to fill one in. This is the same pattern
    the StringConcat wrapper nodes in this function already use for their own
    schema_column. An operand whose target CAST has no native kernel still
    fails — but loudly, naming the exact unsupported CAST, in place of the
    previous blanket refusal.
    """
    ct = determine_type(node)
    if ct is not None and (ct.category in _STRING_CATEGORIES or ct.category == LogicalCategory.NULL):
        return node
    return Cast(
        left=node,
        value="VARCHAR",
        parameters=[],
        alias=None,
        schema_column=plan_context.columns.computed(ExpressionColumn, "", column_type=_lt.VARCHAR),
        arena=plan_context.expressions,
    )


def _concat_chain_type(function):
    """Validate CONCAT/CONCAT_WS operand homogeneity; return the chain's ColumnType.

    CONCAT/CONCAT_WS require HOMOGENEOUS string operands.

    Architect ruling 2026-08-09: string concatenation takes one string type, and
    mixing VARCHAR/NVARCHAR/VARBINARY is an IncorrectTypeError the caller resolves
    with an explicit cast. `||` gets this from OPERATOR_MAP, which holds only the
    three matching pairs (see operator_map._STRING_CATEGORIES). CONCAT cannot: it
    binds through the catalog with `any` parameters and is desugared to a
    StringConcat chain HERE, post-bind, so the operator map never sees its operands
    until the chain is already built. Checking up front also lets the error name
    `CONCAT(...)` — the thing the caller actually wrote — rather than a `||` that
    never appeared in the query.

    This is the SECOND line of defence, and it is worth keeping. CONCAT/CONCAT_WS
    declare one overload per string type, so overload resolution already rejects a
    mixed call at bind with a message naming the offending argument — that is the
    error a caller normally sees. Resolution scores an argument the binder could
    not type as compatible with everything, though, so an untyped node can still
    reach the desugaring; this catches it there rather than letting it build a
    mixed `||` chain the plan compiler would refuse with "outside the c-native
    kernel set" — the opaque message this ruling exists to remove.

    NULL-typed operands carry no string type to disagree with and are skipped —
    `CONCAT(name, NULL)` stays legal, matching the StringConcat NULL-operand rule.

    The returned ColumnType types EVERY node of the desugared chain. The
    intermediate StringConcat nodes used to be hardcoded VARCHAR, which was
    invisible for a VARCHAR chain and wrong for any other: a three-operand
    VARBINARY concat declared `b'a' || b'b'` VARCHAR, so the next link read VARCHAR
    against VARBINARY and the plan compiler refused a chain whose operands were
    perfectly homogeneous. One resolved type for the whole chain removes that.
    """
    categories = set()
    for param in function.parameters:
        ct = determine_type(param)
        if ct is None or ct.category == LogicalCategory.NULL:
            continue
        categories.add(ct.category if ct.category in _STRING_CATEGORIES else LogicalCategory.VARCHAR)
    if len(categories) > 1:
        from opteryx.exceptions import IncorrectTypeError, compose, md_code

        names = sorted(category.name for category in categories)
        raise IncorrectTypeError(
            compose(
                f"{md_code(format_expression(function))} cannot be evaluated, because "
                f"{md_code(function.value)} concatenates one string type at a time and "
                f"{', '.join(md_code(name) for name in names)} were provided",
                f"Casting the operands to match with {md_code('CAST(column AS type)')} "
                f"usually resolves it",
            )
        )
    # All-NULL operands leave `categories` empty — VARCHAR is the type the
    # StringConcat NULL-operand rule already gives that shape.
    if categories == {LogicalCategory.VARBINARY}:
        return _lt.VARBINARY
    if categories == {LogicalCategory.NVARCHAR}:
        return _lt.NVARCHAR
    return _lt.VARCHAR


def _empty_string_literal(chain_ct, *, plan_context):
    """`''` in the chain's own string type - StringConcat and IFNULL are homogeneous."""
    if chain_ct is _lt.VARBINARY:
        return build_literal_node(b"", suggested_type=_lt.VARBINARY, plan_context=plan_context)
    if chain_ct is _lt.NVARCHAR:
        return build_literal_node("", suggested_type=_lt.NVARCHAR, plan_context=plan_context)
    return build_literal_node("", suggested_type=_lt.VARCHAR, plan_context=plan_context)


def _is_null_typed(node) -> bool:
    ct = determine_type(node)
    return ct is not None and ct.category == LogicalCategory.NULL


def _null_as_empty(node, chain_ct, *, plan_context):
    """`IFNULL(node, '')`: a NULL operand contributes nothing to CONCAT/CONCAT_WS.

    CONCAT and CONCAT_WS SKIP NULL arguments (Postgres, MySQL, DuckDB and
    Snowflake agree), unlike `||`, where any NULL operand makes the result NULL.
    They are desugared to `||` chains, so each operand that could be NULL is
    wrapped here; a NULL-typed literal is simply replaced by `''`.
    """
    if _is_null_typed(node):
        return _empty_string_literal(chain_ct, plan_context=plan_context)
    wrapped = Function(
        value="IFNULL",
        parameters=[node, _empty_string_literal(chain_ct, plan_context=plan_context)],
        alias=None,
        schema_column=plan_context.columns.computed(ExpressionColumn, "", column_type=chain_ct),
        arena=plan_context.expressions,
    )
    _rebind_function_node(wrapped, origin="CONCAT")
    return wrapped


def _string_concat(left, right, chain_ct, *, plan_context):
    return BinaryOperator(
        value="StringConcat",
        left=left,
        right=right,
        schema_column=plan_context.columns.computed(ExpressionColumn, "", column_type=chain_ct),
        arena=plan_context.expressions,
    )


def _desugar_concat_ws(function, chain_ct, *, plan_context):
    """CONCAT_WS(sep, x1, ..., xn) as `||`, skipping NULL values AND their separators.

    Each value becomes `IFNULL(sep || xi, '')` - the separator travels with its
    value, so a NULL value drops both - and the pieces are joined. That leaves a
    separator in FRONT of the first surviving value, which is cut off with
    SUBSTRING. The tree is linear in the number of arguments (no nested CASE whose
    size doubles with each one).

    A NULL separator makes the result NULL, as in Postgres: every piece is then
    `''`, and the SUBSTRING offset `LENGTH(NULL) + 1` is NULL. All values NULL
    gives `''`.

    SUBSTRING counts BYTES on VARCHAR/VARBINARY and characters on NVARCHAR; the
    offset is measured the same way - from the literal here when the separator is
    one (the common case), else with LENGTH, which follows the same rule.
    """
    separator = _stringify_for_concat(function.parameters[0], plan_context=plan_context)
    if _is_null_typed(separator):
        # `NULL || ''` - the StringConcat NULL-operand rule types and answers it.
        return _string_concat(
            separator, _empty_string_literal(chain_ct, plan_context=plan_context), chain_ct,
            plan_context=plan_context,
        )

    joined = None
    for param in function.parameters[1:]:
        value = _stringify_for_concat(param, plan_context=plan_context)
        if _is_null_typed(value):
            continue
        piece = _null_as_empty(
            _string_concat(separator, value, chain_ct, plan_context=plan_context),
            chain_ct, plan_context=plan_context,
        )
        joined = piece if joined is None else _string_concat(
            joined, piece, chain_ct, plan_context=plan_context
        )
    if joined is None:
        # Every value is a NULL literal.
        return _string_concat(
            _empty_string_literal(chain_ct, plan_context=plan_context),
            _empty_string_literal(chain_ct, plan_context=plan_context),
            chain_ct, plan_context=plan_context,
        )

    if separator.node_type == NodeType.LITERAL:
        sep_value = separator.value
        if isinstance(sep_value, str) and chain_ct is not _lt.NVARCHAR:
            sep_len = len(sep_value.encode("utf8"))
        else:
            sep_len = len(sep_value)
        if sep_len == 0:
            return joined
        offset = build_literal_node(sep_len + 1, suggested_type=_lt.INT64, plan_context=plan_context)
    else:
        length = Function(
            value="LENGTH",
            parameters=[separator],
            alias=None,
            schema_column=plan_context.columns.computed(ExpressionColumn, "", column_type=_lt.INT64),
            arena=plan_context.expressions,
        )
        _rebind_function_node(length, origin="CONCAT_WS")
        offset = BinaryOperator(
            value="Plus",
            left=length,
            right=build_literal_node(1, suggested_type=_lt.INT64, plan_context=plan_context),
            schema_column=plan_context.columns.computed(ExpressionColumn, "", column_type=_lt.INT64),
            arena=plan_context.expressions,
        )
    stripped = Function(
        value="SUBSTRING",
        parameters=[joined, offset],
        alias=None,
        schema_column=plan_context.columns.computed(ExpressionColumn, "", column_type=chain_ct),
        arena=plan_context.expressions,
    )
    _rebind_function_node(stripped, origin="CONCAT_WS")
    return stripped


def _rewrite_function(function, telemetry: QueryTelemetry, *, plan_context):
    def _rebound(rewritten):
        # `rewritten` with its function reference re-resolved: its name or parameters
        # changed. The binder runs before the optimizer, so the reference is resolved
        # here.
        from opteryx.expression.functions import get_catalog

        resolved = get_catalog().resolve(rewritten.value, list(rewritten.parameters))
        if resolved is None:
            raise ValueError(f"Unable to resolve rewritten function '{rewritten.value}'")
        schema_column = rewritten.schema_column
        if schema_column is not None and resolved.inferred_return_type:
            # Phase 5: inferred_return_type is ColumnType — use directly.
            schema_column = plan_context.columns.retype(
                schema_column, resolved.inferred_return_type
            )
        return rewritten.with_fields(function_ref=resolved, schema_column=schema_column)

    def _normalise_replacement(value):
        if isinstance(value, bytes):
            return re.sub(rb"\\\\([0-9])", rb"\\\1", value)
        if isinstance(value, str):
            return re.sub(r"\\\\([0-9])", r"\\\1", value)
        return value

    def _utf8_bytes(value):
        return value.encode("utf8") if isinstance(value, str) else value

    def _program_literal(compiled_program, *, plan_context):
        return build_literal_node(
            compiled_program,
            identity_of=fresh_literal(function.parameters[1], plan_context=plan_context),
            suggested_type=_lt.VARBINARY, plan_context=plan_context)

    def _rewrite_regexp_to_tyran(*, plan_context):
        # REGEXP_REPLACE / REGEXP_EXTRACT / REGEXP_COUNT with constant operands run
        # on a tyran program compiled here (docs/TYRAN_REGEX_ENGINE_DESIGN.md).
        name = function.value
        arity = len(function.parameters)
        if name in ("REGEXP_REPLACE", "REGEX_REPLACE"):
            if arity != 3:
                return None
            name = "REGEXP_REPLACE"
        elif name == "REGEXP_EXTRACT":
            if arity not in (2, 3):
                return None
        elif name == "REGEXP_COUNT":
            if arity != 2:
                return None
        else:
            return None
        if any(p.node_type != NodeType.LITERAL for p in function.parameters[1:]):
            return None
        pattern_value = function.parameters[1].value
        if pattern_value is None:
            return None
        replacement_value = None
        if name == "REGEXP_REPLACE":
            replacement_value = _normalise_replacement(function.parameters[2].value)
            if replacement_value is None:
                return None
            replacement_value = _utf8_bytes(replacement_value)
        import tyran
        from opteryx.exceptions import InvalidFunctionParameterError

        try:
            compiled_program = tyran.compile(_utf8_bytes(pattern_value), replacement_value)
        except ValueError as err:
            raise InvalidFunctionParameterError(str(err), function=name) from err
        regex = tyran.Regex(compiled_program)

        if name == "REGEXP_EXTRACT":
            group_count = regex.group_count
            if arity == 3:
                group = function.parameters[2].value
                if type(group) is not int or not 0 <= group <= group_count:
                    raise InvalidFunctionParameterError(
                        f"group must be an integer from 0 to {group_count}, the pattern's "
                        f"capture groups; got {group!r}",
                        function=name,
                    )
                group_node = build_literal_node(
                    group,
                    identity_of=fresh_literal(function.parameters[2], plan_context=plan_context),
                    suggested_type=_lt.INT64, plan_context=plan_context)
            else:
                # no group named: the first capture group, else the whole match
                group_node = build_literal_node(
                    1 if group_count > 0 else 0, suggested_type=_lt.INT64, plan_context=plan_context)
            telemetry.optimization_predicate_rewriter_regex_extract_to_tyran += 1
            return _rebound(
                function.with_fields(
                    value="_TYRAN_EXTRACT",
                    parameters=[
                        function.parameters[0],
                        _program_literal(compiled_program, plan_context=plan_context),
                        group_node,
                    ],
                )
            )
        if name == "REGEXP_COUNT":
            telemetry.optimization_predicate_rewriter_regex_count_to_tyran += 1
            return _rebound(
                function.with_fields(
                    value="_TYRAN_COUNT",
                    parameters=[
                        function.parameters[0],
                        _program_literal(compiled_program, plan_context=plan_context),
                    ],
                )
            )

        # one counter per tier, so EXPLAIN says when the slow path runs
        tier = regex.tier
        if tier == "literal":
            telemetry.optimization_predicate_rewriter_regex_replace_to_tyran_literal += 1
        elif tier == "class-run":
            telemetry.optimization_predicate_rewriter_regex_replace_to_tyran_class_run += 1
        elif tier == "steps":
            telemetry.optimization_predicate_rewriter_regex_replace_to_tyran_steps += 1
        else:
            telemetry.optimization_predicate_rewriter_regex_replace_to_tyran_general += 1
        return _rebound(
            function.with_fields(
                value="_TYRAN_REPLACE",
                parameters=[
                    function.parameters[0],
                    _program_literal(compiled_program, plan_context=plan_context),
                ],
            )
        )

    rewritten = _rewrite_regexp_to_tyran(plan_context=plan_context)
    if rewritten is not None:
        return rewritten

    # COALESCE(x, y) → IFNULL(x, y)
    if function.value == "COALESCE":
        if len(function.parameters) == 2:
            telemetry.optimization_predicate_rewriter_coalesce_to_ifnull += 1
            return _rebound(function.with_fields(value="IFNULL"))
    # SUBSTRING(x, 1, n) → LEFT(x, n). Arity-guarded: the two-argument form
    # SUBSTRING(x, 1) has no length to hand LEFT (it means "the whole string"),
    # and reading parameters[2] there is an IndexError.
    if (
        function.value == "SUBSTRING"
        and len(function.parameters) == 3
        and function.parameters[1].node_type == NodeType.LITERAL
        and function.parameters[1].value == 1
    ):
        telemetry.optimization_predicate_rewriter_substring_to_left += 1
        return _rebound(
            function.with_fields(
                value="LEFT", parameters=[function.parameters[0], function.parameters[2]]
            )
        )
    # CONCAT(x, y, z) → x || y || z. Each operand is stringified first
    # (_stringify_for_concat) — StringConcat is string-only natively, so a
    # non-string operand (CONCAT(id, name)) was refused family-wide before this.
    # The operands were already rewritten (_rewrite_predicate walks a function's
    # arguments first), so a nested CONCAT (the Q84 shape) is desugared too.
    if function.value == "CONCAT" and len(function.parameters) > 1:
        telemetry.optimization_predicate_rewriter_concat_to_double_pipe += 1
        _chain_ct = _concat_chain_type(function)
        # NULL operands are skipped (`_null_as_empty`), unlike `||`.
        pieces = [
            _null_as_empty(
                _stringify_for_concat(param, plan_context=plan_context),
                _chain_ct,
                plan_context=plan_context,
            )
            for param in function.parameters
        ]
        left_node = pieces[0]
        for piece in pieces[1:]:
            left_node = _string_concat(left_node, piece, _chain_ct, plan_context=plan_context)
        left_node.alias = function.alias
        left_node.schema_column = function.schema_column
        function = left_node
    # CONCAT_WS(sep, x1, ..., xn) → a `||` chain that skips NULL values and their
    # separators (_desugar_concat_ws). Every arity goes this way: there is no
    # draken_concat_ws kernel. NOTE: CONCAT/CONCAT_WS correctness depending on
    # this optimizer pass at all is a known smell — under DISABLE_OPTIMIZER=1
    # every arity fails (the architect's choice, rather than a kernel).
    if function.value == "CONCAT_WS" and len(function.parameters) >= 2:
        telemetry.optimization_predicate_rewriter_concatws_to_double_pipe += 1
        _chain_ct = _concat_chain_type(function)
        left_node = _desugar_concat_ws(function, _chain_ct, plan_context=plan_context)
        left_node.alias = function.alias
        left_node.schema_column = function.schema_column
        function = left_node

    return function


class PredicateRewriteStrategy(OptimizationStrategy):
    def should_i_run(self, plan: LogicalPlan) -> bool:
        # visit() rewrites Filter conditions only.
        return plan.has_step(LogicalPlanStepType.Filter)

    def visit(self, node: PlanStep, context: OptimizerContext) -> OptimizerContext:
        if node.node_type == LogicalPlanStepType.Filter:
            condition = _rewrite_predicate(
                node.condition, self.telemetry, plan_context=context.plan_context
            )
            # A Filter's root carries no identity anything reads, and pushdown /
            # compaction key on a BARE root — strip the transparent wrapper an OR
            # collapse leaves (see _prune_false_or_branches), exactly as boolean
            # simplification already peels a NESTED root.
            while condition is not None and condition.node_type == NodeType.NESTED:
                condition = condition.centre
            node.condition = condition
            context.optimized_plan[context.node_id] = node

        return context

    def complete(self, plan: LogicalPlan, context: OptimizerContext) -> LogicalPlan:
        return plan
