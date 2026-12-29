# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Optimization Rule - Constant Folding

Type: Heuristic
Goal: Evaluate once

Sub-expressions with no identifiers are evaluated at plan time and replaced by a
literal — in Filter conditions, Project columns, ORDER BY keys and GROUP BY keys. A
Filter whose whole condition folds to TRUE is removed; one that folds to NULL becomes
FALSE (a NULL condition keeps no rows). Identity rewrites such as `x * 1 -> x`
replace the expression with a transparent NESTED wrapper around its operand, the
same device RedundantCastElimination uses.

Order:
    Runs TWICE.
    First pass (position 4): after JoinConditionHoist, before every other expression
        rewrite, so BooleanSimplification, RedundantCastElimination, PredicateRewrite
        and the pushdowns see literals rather than constant arithmetic.
    Second pass (second to last): after every strategy that rewrites or synthesises an
        expression (PredicateRewrite, CorrelatedFilters, GroupKeyReduction, the
        fusions), so what they produced is folded too. Only LengthOnlyColumn runs
        after it.

Rewrite:
    WHERE a > 1 + 2 AND LENGTH('abc') = 3
    ->
    WHERE a > 3

We identify branches in expressions where there are no identifiers, these usually
mean we can evaluate them once, in the optimization phase, and replace them with a
constant for handling in the execution phase, reducing the amount of work done by
the execution engine.
"""

import math
import operator
from decimal import Decimal

from draken.draken_native import LogicalKind
from draken.draken_native import vector_attach_logical_type
from opteryx.compiled.structures.expressions import Expression
from opteryx.compiled.expression.compiled_expression import build_bytecode, lower
from opteryx.expression import NodeType, get_all_nodes_of_type
from opteryx.expression.evaluator._impl import evaluate_c_native
from opteryx.operators._operators import bytecode_constant_result, bytecode_folds_natively
from opteryx.managers.virtual_datasets import one_row_data
from opteryx.models import QueryTelemetry
from opteryx.planner import build_literal_node
from opteryx.planner.logical_planner import LogicalPlan, PlanStep, LogicalPlanStepType
from opteryx.types.logical_type import BOOLEAN, FLOAT64, LogicalCategory
from opteryx.types.logical_type import LogicalCategory as LC
from opteryx.types.literal_values import native_literal_value

from .optimization_strategy import OptimizationStrategy, OptimizerContext
from .redundant_cast import _eliminate_redundant_casts
from opteryx.compiled.structures.expressions import Nested
from opteryx.compiled.structures.expressions import UnaryOperator
from opteryx.compiled.structures.expressions import rewrite_children
from opteryx.compiled.structures.expressions import Function


def _build_if_not_null_node(root, value, value_if_not_null, *, plan_context) -> Expression | None:
    from opteryx.expression.functions import get_catalog

    parameters = [value, value_if_not_null]

    # The binder runs before the optimizer, so a node minted here is never bound.
    # Resolve the catalog entry directly — the executor requires function_ref.
    resolved = get_catalog().resolve("IFNOTNULL", parameters)
    if resolved is None:
        raise ValueError("Unable to resolve folded function 'IFNOTNULL'")

    # Mirror the binder's literal coercion for IFNOTNULL: both branches feed
    # vector_iif, which rejects mismatched fixed-width types. Coerce literal
    # parameters to the resolved return type so the constant matches the column.
    result_type = resolved.inferred_return_type
    # The fold must keep the product's type: DECIMAL(12,3) * 0 is DECIMAL(31,3) but
    # IFNOTNULL answers DECIMAL(12,3), a mislabel that died as "BC_COMPARE fast path
    # declined". None = don't fold.
    if root.schema_column is None or result_type != root.schema_column.column_type:
        return None
    result_lc = result_type.category if result_type is not None else None
    if result_lc not in (None, LogicalCategory.NULL):
        from opteryx.types.scalars.value_parsing import parse_value

        parameters = [
            param.replace(
                value=native_literal_value(parse_value(result_lc, param.value), result_type),
                type=result_type,
                schema_column=(
                    None
                    if param.schema_column is None
                    else plan_context.columns.retype(param.schema_column, result_type)
                ),
            )
            if (
                param.node_type == NodeType.LITERAL
                and param.value is not None
                and param.value != set()
            )
            else param
            for param in parameters
        ]
    return Function(
        value="IFNOTNULL",
        parameters=parameters,
        function_ref=resolved,
        schema_column=root.schema_column,
        query_column=root.query_column,
        arena=plan_context.expressions,
    )


def _keeps_result_type(root, operand) -> bool:
    """True when folding `root` to `operand` leaves its RESULT TYPE unchanged.

    An algebraic identity (`x * 1`, `x + 0`, `x / 1`) is only an identity of
    values; the operator also decides the result's type, and the folded node keeps
    `root`'s schema_column while reading the operand's data. `/` always yields a
    float, so `i_value / 1` folded to the INT64 column answered -937218 where
    `i_value / 2` answers -468609.0; DECIMAL `+ 0` widens the precision. Fold only
    when nothing but the value would change - unknown types are not evidence.
    """
    root_column = root.schema_column
    operand_column = operand.schema_column
    if root_column is None or operand_column is None:
        return False
    return (
        root_column.column_type is not None
        and root_column.column_type == operand_column.column_type
    )


def _zero_product_is_zero(operand) -> bool:
    """False for floats: Infinity * 0 and NaN * 0 are NaN, not 0."""
    operand_column = operand.schema_column
    return (
        operand_column is not None
        and operand_column.column_type is not None
        and operand_column.column_type.category != LogicalCategory.FLOAT
    )


def _build_transparent_node(root, value, telemetry, *, plan_context) -> Expression:
    # An algebraic reduction (x * 1 -> x, TRUE AND x -> x) must keep the folded
    # expression's output identity — downstream references root's schema_column,
    # not the operand's. NESTED is the planner's transparent wrapper: it lowers
    # to its centre at compile time and every predicate strategy sees through it,
    # so the identity survives with no runtime cost (same mechanism as
    # redundant_cast's identity-context rewrite).
    node = Nested(arena=plan_context.expressions)
    node.centre = value
    node.schema_column = root.schema_column
    node.query_column = root.query_column
    node.alias = root.alias
    # See if we can fold this further
    return fold_constants(node, telemetry, plan_context=plan_context)


# Operators whose operands may be swapped without changing meaning. Ordering
# comparisons are NOT here: `a < b` and `b < a` are different predicates (they are
# convertible, not equal), and treating them as interchangeable would merge two
# distinct conditions and silently drop one.
_COMMUTATIVE_OPERATORS = frozenset({"Eq", "NotEq"})


def _literal_key(value) -> str:
    """Order-insensitive key for a literal value.

    Collection literals are sorted: `col IN [a, b]` and `col IN [b, a]` are the same
    predicate, and the rewrites that build these lists do not all agree on an order.
    Making duplicate detection depend on them agreeing would tie correctness here to
    an invariant maintained somewhere else entirely.
    """
    if isinstance(value, (list, tuple, set, frozenset)):
        return "[" + ",".join(sorted(repr(v) for v in value)) + "]"
    return repr(value)


def _canonical_predicate_key(node):
    """A string equal for two conditions iff they are the same predicate, or None
    when this node cannot be canonicalised.

    None means "never treat as a duplicate". Every unrecognised shape returns None,
    so the failure mode is a missed dedup (harmless) rather than merging two
    predicates that merely look alike (a wrong answer).
    """
    if node is None:
        return "~none"
    node_type = node.node_type

    if node_type == NodeType.NESTED:  # parenthesis wrapper — transparent
        return _canonical_predicate_key(node.centre)

    if node_type == NodeType.LITERAL:
        type_name = "?" if node.type is None else node.type.physical.name
        return f"~lit[{type_name}]{_literal_key(node.value)}"

    if node_type == NodeType.IDENTIFIER:
        schema_column = node.schema_column
        identity = schema_column.identity if schema_column is not None else None
        # Identity, not name: two different columns can share a name across relations.
        return None if identity is None else f"~col[{identity!r}]"

    if node_type in (NodeType.AND, NodeType.OR, NodeType.XOR):
        keys = [_canonical_predicate_key(node.left), _canonical_predicate_key(node.right)]
        if any(k is None for k in keys):
            return None
        return f"{node_type.name}({','.join(sorted(keys))})"

    if node_type in (NodeType.DNF, NodeType.CNF):
        keys = [_canonical_predicate_key(p) for p in (node.parameters or [])]
        if any(k is None for k in keys):
            return None
        return f"{node_type.name}({','.join(sorted(keys))})"

    if node_type == NodeType.NOT:
        key = _canonical_predicate_key(node.centre)
        return None if key is None else f"NOT({key})"

    if node_type == NodeType.UNARY_OPERATOR:
        key = _canonical_predicate_key(node.centre)
        return None if key is None else f"{node.value}({key})"

    if node_type == NodeType.CAST:
        key = _canonical_predicate_key(node.left)
        return None if key is None else f"CAST[{node.value}]({key})"

    if node_type in (NodeType.COMPARISON_OPERATOR, NodeType.BINARY_OPERATOR):
        left_key = _canonical_predicate_key(node.left)
        right_key = _canonical_predicate_key(node.right)
        if left_key is None or right_key is None:
            return None
        if node.value in _COMMUTATIVE_OPERATORS:
            left_key, right_key = sorted((left_key, right_key))
        return f"{node.value}({left_key},{right_key})"

    # FUNCTION is deliberately absent: a volatile function (RANDOM(), NOW()) is not
    # idempotent — `RANDOM() > 0.5 AND RANDOM() > 0.5` is not `RANDOM() > 0.5` — and
    # this canonicaliser has no volatility information to tell those from pure ones.
    # Refusing them costs a missed dedup, never a wrong answer.
    return None


def _dedupe_branches(parameters: list, telemetry) -> list:
    """Drop repeated branches from a DNF/CNF node, preserving order.

    Both shapes are flat idempotent lists — DNF is an AND-list (see filter.pyx),
    CNF an OR-list — and `X AND X` is `X`, `X OR X` is `X`.

    This runs AFTER the branches themselves have been folded, which is the whole
    point: the duplicate is not visible before then. DisjunctiveDomainPushdown ANDs
    a weaker predicate derived from an OR onto that OR, then PredicateRewrite
    collapses the OR into exactly the derived predicate — but leaves `X OR False`
    litter behind, so the two only become textually equal once folding has reduced
    it. Neither strategy is wrong alone and neither can see the collision. Left in,
    every row was filtered twice by an identical condition.
    """
    seen: set = set()
    unique = []
    for parameter in parameters:
        key = _canonical_predicate_key(parameter)
        if key is not None:
            if key in seen:
                telemetry.optimization_duplicate_predicate_removed += 1
                continue
            seen.add(key)
        unique.append(parameter)
    return unique


# The expression types that carry a `parameters` list.
_PARAMETER_CARRIERS = frozenset(
    {NodeType.FUNCTION, NodeType.AGGREGATOR, NodeType.CAST, NodeType.DNF, NodeType.CNF}
)

_CENTRE_CARRIERS = frozenset({NodeType.UNARY_OPERATOR, NodeType.NOT, NodeType.NESTED})


_EXACT_ARITHMETIC = {
    "Plus": operator.add,
    "Minus": operator.sub,
    "Multiply": operator.mul,
    "Divide": operator.truediv,
}


def _fold_exact_literal_arithmetic(root, telemetry: QueryTelemetry, *, plan_context):
    """Fold `literal <op> literal` for float literals in exact decimal arithmetic.

    A numeric literal written with a decimal point ("0.06") is stored as a FLOAT64,
    so evaluating `0.06 + 0.01` in floating point gives 0.06999999999999999, not the
    0.07 the SQL text says. Folded into a filter bound that is wrong by one ulp in
    the direction that matters: TPC-H Q6's `l_discount between 0.06 - 0.01 and
    0.06 + 0.01` became `<= 0.06999999999999999`, which excludes every DECIMAL(15,2)
    row whose discount is 0.07 and returned 75,207,768 instead of 123,141,078.

    SQL defines a decimal-point literal as an exact numeric, so the constant is
    computed exactly (from each literal's shortest round-trip text) and rounded to
    the nearest FLOAT64 once. `0.06 + 0.01` therefore folds to the double nearest
    0.07, the same value the literal `0.07` parses to. Runs at plan time, once per
    constant expression; expressions involving a column are untouched.

    Returns None whenever the exact path does not apply, and the general
    evaluation below runs as before: not two literals, a bool/None/non-numeric
    operand, no float operand (integer arithmetic keeps its own semantics), a
    division by zero, a non-finite input or result, or a result type that is not
    FLOAT64.
    """
    if root.node_type != NodeType.BINARY_OPERATOR or root.value not in _EXACT_ARITHMETIC:
        return None
    if root.left.node_type != NodeType.LITERAL or root.right.node_type != NodeType.LITERAL:
        return None
    if root.schema_column is None or root.schema_column.column_type != FLOAT64:
        return None

    operands = []
    saw_float = False
    for side in (root.left, root.right):
        value = side.value
        if isinstance(value, bool) or value is None:
            return None
        if isinstance(value, float):
            if not math.isfinite(value):
                return None
            saw_float = True
            operands.append(Decimal(repr(value)))
        elif isinstance(value, int):
            operands.append(Decimal(value))
        else:
            return None
    if not saw_float:
        return None
    if root.value == "Divide" and operands[1] == 0:
        return None

    result = float(_EXACT_ARITHMETIC[root.value](operands[0], operands[1]))
    if not math.isfinite(result):
        return None
    telemetry.optimization_constant_fold_expression += 1
    return build_literal_node(
        result, identity_of=root, suggested_type=FLOAT64, plan_context=plan_context
    )


def fold_constants(root: Expression, telemetry: QueryTelemetry, *, plan_context) -> Expression:
    if root.node_type == NodeType.LITERAL:
        # if we're already a literal (constant), we can't fold
        return root

    if root.node_type == NodeType.EXPRESSION_LIST:
        # we currently don't fold CASE expressions
        return root

    if root.node_type == NodeType.SUBQUERY:
        # subqueries are opaque to constant folding; they have no schema_column
        # and any inner identifiers are not visible at this scope.
        return root

    if root.node_type == NodeType.LAMBDA:
        # A LAMBDA is not a value: its body is folded, never the LAMBDA itself.
        return root.with_fields(
            centre=fold_constants(root.centre, telemetry, plan_context=plan_context)
        )

    if root.node_type in (NodeType.DNF, NodeType.CNF):
        root = root.with_fields(
            parameters=_dedupe_branches(
                [fold_constants(p, telemetry, plan_context=plan_context) for p in root.parameters],
                telemetry,
            )
        )
        if len(root.parameters) == 1:
            # Don't leave a one-branch DNF/CNF behind — a bare condition is the shape
            # every single-predicate Filter already has.
            return root.parameters[0]
        return root

    if root.node_type in {
        NodeType.COMPARISON_OPERATOR,
        NodeType.BINARY_OPERATOR,
        NodeType.EXTRACTION_OPERATOR,
    }:
        # if we have a binary expression, try to fold each side
        root = root.with_fields(
            left=fold_constants(root.left, telemetry, plan_context=plan_context),
            right=fold_constants(root.right, telemetry, plan_context=plan_context),
        )

        # some expressions we can simplify to x or 0.
        if root.node_type == NodeType.BINARY_OPERATOR:
            if (
                root.value == "Multiply"
                and root.left.node_type == NodeType.LITERAL
                and root.right.node_type == NodeType.IDENTIFIER
                and root.left.value == 0
                and _zero_product_is_zero(root.right)
            ):
                # 0 * anything = 0 (except NULL)
                node = _build_if_not_null_node(
                    root,
                    root.right,
                    build_literal_node(0, plan_context=plan_context),
                    plan_context=plan_context,
                )
                if node is not None:
                    telemetry.optimization_constant_fold_reduce += 1
                    return node
            if (
                root.value == "Multiply"
                and root.right.node_type == NodeType.LITERAL
                and root.left.node_type == NodeType.IDENTIFIER
                and root.right.value == 0
                and _zero_product_is_zero(root.left)
            ):
                # anything * 0 = 0 (except NULL)
                node = _build_if_not_null_node(
                    root,
                    root.left,
                    build_literal_node(0, plan_context=plan_context),
                    plan_context=plan_context,
                )
                if node is not None:
                    telemetry.optimization_constant_fold_reduce += 1
                    return node
            if (
                root.value == "Multiply"
                and root.left.node_type == NodeType.LITERAL
                and root.right.node_type == NodeType.IDENTIFIER
                and root.left.value == 1
                and _keeps_result_type(root, root.right)
            ):
                # 1 * anything = anything (except NULL)
                node = _build_transparent_node(
                    root, root.right, telemetry, plan_context=plan_context
                )
                telemetry.optimization_constant_fold_reduce += 1
                return node
            if (
                root.value == "Multiply"
                and root.right.node_type == NodeType.LITERAL
                and root.left.node_type == NodeType.IDENTIFIER
                and root.right.value == 1
                and _keeps_result_type(root, root.left)
            ):
                # anything * 1 = anything (except NULL)
                node = _build_transparent_node(
                    root, root.left, telemetry, plan_context=plan_context
                )
                telemetry.optimization_constant_fold_reduce += 1
                return node
            if (
                root.value in "Plus"
                and root.left.node_type == NodeType.LITERAL
                and root.right.node_type == NodeType.IDENTIFIER
                and root.left.value == 0
                and _keeps_result_type(root, root.right)
            ):
                # 0 + anything = anything (except NULL)
                node = _build_transparent_node(
                    root, root.right, telemetry, plan_context=plan_context
                )
                telemetry.optimization_constant_fold_reduce += 1
                return node
            if (
                root.value in ("Plus", "Minus")
                and root.right.node_type == NodeType.LITERAL
                and root.left.node_type == NodeType.IDENTIFIER
                and root.right.value == 0
                and _keeps_result_type(root, root.left)
            ):
                # anything +/- 0 = anything (except NULL)
                node = _build_transparent_node(
                    root, root.left, telemetry, plan_context=plan_context
                )
                telemetry.optimization_constant_fold_reduce += 1
                return node
            if (
                root.value == "Divide"
                and root.right.node_type == NodeType.LITERAL
                and root.left.node_type == NodeType.IDENTIFIER
                and root.right.value == 1
                and _keeps_result_type(root, root.left)
            ):
                # anything / 1 = anything (except NULL)
                node = _build_transparent_node(
                    root, root.left, telemetry, plan_context=plan_context
                )
                telemetry.optimization_constant_fold_reduce += 1
                return node

        if root.node_type == NodeType.COMPARISON_OPERATOR:
            # `@>` / `@>>` / `<<=` / `>>=` with a NULL on either side, or `@?` with a NULL path, is NULL
            # for every row. A NULL document for `@?` is a type error, raised at lowering.
            null_left = root.left.node_type == NodeType.LITERAL and root.left.value is None
            null_right = root.right.node_type == NodeType.LITERAL and root.right.value is None
            if (
                root.value in ("AtArrow", "ArrayContainsAll", "IPContainedBy", "IPContains")
                and (null_left or null_right)
            ) or (root.value == "AtQuestion" and null_right and not null_left):
                telemetry.optimization_constant_fold_reduce += 1
                return build_literal_node(
                    None, identity_of=root, suggested_type=BOOLEAN, plan_context=plan_context
                )

    if root.node_type in {NodeType.AND, NodeType.OR, NodeType.XOR}:
        # try to fold each side of logical operators
        root = root.with_fields(
            left=(
                None
                if root.left is None
                else fold_constants(root.left, telemetry, plan_context=plan_context)
            ),
            right=(
                None
                if root.right is None
                else fold_constants(root.right, telemetry, plan_context=plan_context)
            ),
        )

        # If we have a logical expression and one side is a constant,
        # we can simplify further
        if root.node_type == NodeType.OR:
            if (
                root.left.node_type == NodeType.LITERAL
                and root.left.type == BOOLEAN
                and root.left.value
            ):
                # True OR anything is True (including NULL)
                node = _build_transparent_node(
                    root, root.left, telemetry, plan_context=plan_context
                )
                telemetry.optimization_constant_fold_boolean_reduce += 1
                return node
            if (
                root.right.node_type == NodeType.LITERAL
                and root.right.type == BOOLEAN
                and root.right.value
            ):
                # anything OR True is True (including NULL)
                node = _build_transparent_node(
                    root, root.right, telemetry, plan_context=plan_context
                )
                telemetry.optimization_constant_fold_boolean_reduce += 1
                return node
            if (
                root.left.node_type == NodeType.LITERAL
                and root.left.type == BOOLEAN
                and root.left.value is False  # a BOOL NULL is not FALSE
            ):
                # False OR anything is anything (except NULL)
                node = _build_transparent_node(
                    root, root.right, telemetry, plan_context=plan_context
                )
                telemetry.optimization_constant_fold_boolean_reduce += 1
                return node
            if (
                root.right.node_type == NodeType.LITERAL
                and root.right.type == BOOLEAN
                and root.right.value is False  # a BOOL NULL is not FALSE
            ):
                # anything OR False is anything (except NULL)
                node = _build_transparent_node(
                    root, root.left, telemetry, plan_context=plan_context
                )
                telemetry.optimization_constant_fold_boolean_reduce += 1
                return node

        elif root.node_type == NodeType.AND:
            if (
                root.left.node_type == NodeType.LITERAL
                and root.left.type == BOOLEAN
                and root.left.value is False  # a BOOL NULL is not FALSE
            ):
                # False AND anything is False (including NULL)
                node = _build_transparent_node(
                    root, root.left, telemetry, plan_context=plan_context
                )
                telemetry.optimization_constant_fold_boolean_reduce += 1
                return node
            if (
                root.right.node_type == NodeType.LITERAL
                and root.right.type == BOOLEAN
                and root.right.value is False  # a BOOL NULL is not FALSE
            ):
                # anything AND False is False (including NULL)
                node = _build_transparent_node(
                    root, root.right, telemetry, plan_context=plan_context
                )
                telemetry.optimization_constant_fold_boolean_reduce += 1
                return node
            if (
                root.left.node_type == NodeType.LITERAL
                and root.left.type == BOOLEAN
                and root.left.value
            ):
                # True AND anything is anything (except NULL)
                node = _build_transparent_node(
                    root, root.right, telemetry, plan_context=plan_context
                )
                telemetry.optimization_constant_fold_boolean_reduce += 1
                return node
            if (
                root.right.node_type == NodeType.LITERAL
                and root.right.type == BOOLEAN
                and root.right.value
            ):
                # anything AND True is anything (except NULL)
                node = _build_transparent_node(
                    root, root.left, telemetry, plan_context=plan_context
                )
                telemetry.optimization_constant_fold_boolean_reduce += 1
                return node

        return root

    identifiers = get_all_nodes_of_type(root, (NodeType.IDENTIFIER, NodeType.WILDCARD))
    functions = get_all_nodes_of_type(root, (NodeType.FUNCTION,))
    aggregators = get_all_nodes_of_type(root, (NodeType.AGGREGATOR,))
    # A higher-order call's array is hoisted to a column after this pass, and the
    # compiler needs that column: a body that reads no parameter still runs per row.
    lambdas = get_all_nodes_of_type(root, (NodeType.LAMBDA,))

    if any(func.value in ("RANDOM", "RAND", "NORMAL", "RANDOM_STRING") for func in functions):
        # Although they have no params, these are evaluated per row
        return root

    # `f(col, 2 + 3) IS NULL`: the constants inside the operand fold as they would bare.
    if root.node_type in _CENTRE_CARRIERS and root.centre is not None:
        centre = fold_constants(root.centre, telemetry, plan_context=plan_context)
        if centre is not root.centre:
            root = root.with_fields(centre=centre)

    # fold costants in function parameters - this is generally aggregations we're affecting here
    if root.node_type in _PARAMETER_CARRIERS and root.parameters:
        root = root.with_fields(
            parameters=[
                fold_constants(param, telemetry, plan_context=plan_context)
                for param in root.parameters
            ]
        )

    _root_ct = (
        root.schema_column.column_type if root.schema_column is not None else None
    )
    _root_cat = _root_ct.category if _root_ct is not None else None
    if (
        len(identifiers) == 0
        and len(aggregators) == 0
        and len(lambdas) == 0
        and _root_cat != LC.INTERVAL
        # NVARCHAR / VARIANT cannot be represented as a folded scalar literal yet
        # (literal materialisation produces a VARCHAR constant), so folding would
        # drop the type. Leave the runtime expression in place to preserve it.
        and _root_cat != LC.NVARCHAR
        and _root_cat != LC.VARIANT
        and _root_cat != LC.ARRAY
        # A VECTOR is a wide fp16 row, not a scalar — literal materialisation has no
        # form for it, so folding EMBED('literal') produced a constant the compiler
        # could not push and the whole expression fell out of the c-native set.
        # (EMBED was shielded by the VARIANT arm until its return type became the
        # real VECTOR(n) it always was.)
        and _root_cat != LC.VECTOR
    ):
        exact = _fold_exact_literal_arithmetic(root, telemetry, plan_context=plan_context)
        if exact is not None:
            return exact

        # A CAST to its operand's own type has no kernel — RedundantCastElimination
        # removes it, but runs after this pass, so a constant one (`CAST(ABS(1.5) AS
        # FLOAT)`) reached the evaluator and was refused. Evaluate the tree without
        # them; `root` still names and types the folded literal.
        bc = build_bytecode(lower(_eliminate_redundant_casts(root, telemetry, value_context=True)))
        # Folding runs the expression on the native evaluator, nothing else. A tree it
        # cannot run is left in the plan for the engine, which runs it natively or
        # refuses it — folding is never a second way for a query to be answered.
        is_constant, result = bytecode_constant_result(bc)
        if not is_constant and not bytecode_folds_natively(bc):
            return root
        # A boolean connective carries NO schema_column — AND/OR are structure, not
        # a projected column — and `_build_transparent_node` copies that None onto
        # the NESTED wrapper it folds through here. Dereferencing it unconditionally
        # crashed any always-false conjunct nested under an OR
        # (`WHERE id < 3 OR (id == -312.458 AND name < 'x')`) with
        # AttributeError: 'NoneType' object has no attribute 'column_type'.
        # No schema_column means no plan-known target descriptor, which is exactly
        # the `target_ct is None` case the re-attach below already handles.
        _target_sc = root.schema_column
        target_ct = _target_sc.column_type if _target_sc is not None else None
        _cast = root
        while _cast.node_type == NodeType.NESTED:
            _cast = _cast.centre
        if target_ct is None and _cast.node_type == NodeType.CAST:
            # An unbound CAST (an IN-list element folded before binding) names its
            # own target; its descriptor is needed to read the result back.
            from opteryx.planner.logical_planner.logical_planner_builders import _column_type_for

            target_ct = _column_type_for(
                _cast.value.replace("TRY_", ""), _cast.parameters or ()
            )
        if not is_constant:
            result = _evaluate_natively(bc, target_ct)
        telemetry.optimization_constant_fold_expression += 1
        return build_literal_node(
            result, identity_of=root, suggested_type=target_ct, plan_context=plan_context
        )

    return root


def _evaluate_natively(bc, target_ct):
    """Run `bc` on the native evaluator over one row and read the value back."""
    result_vector = evaluate_c_native(bc, one_row_data.read())
    if target_ct is not None and target_ct.logical is not None:
        # A C-ABI kernel's VecResult carries a descriptor-bearing result
        # (TIMESTAMP64 unit, DECIMAL precision/scale) in the raw domain —
        # the nogil VM's arena adoption has nowhere to hold it (a bare
        # DrakenVector* has no logical_type slot) and re-attaches only at
        # the runtime plan-known boundary, ExprProjectOperator (see
        # _dv_vecresult_adopt_c in evaluation.pyx). Constant folding is the
        # OTHER plan-known boundary: the target descriptor is already known
        # here (root.schema_column.column_type), so re-attach it before
        # to_pylist() reads the value back out, exactly like
        # ExprProjectOperator's `logical` param does at runtime.
        #
        # IPV4 is the one kind that must NOT be attached here. The attach
        # exists so the readback lands in the LITERAL's own domain, and for
        # every other kind it does: a TIMESTAMP64 reads back as a datetime
        # and DECIMAL as a Decimal, both of which build_literal_node stores
        # (converting the datetime back to int64 micros). An IPv4 reads back
        # as dotted-decimal TEXT (ipv4_to_py_str), but a folded IPv4 literal
        # is the raw uint32 — the form _cast_literal_value produces and
        # _materialise_constant_literal consumes. Attaching would hand
        # build_literal_node a str for a UINT32/IPV4 column, and its
        # isinstance(value, (str, bytes)) branch would build a VARCHAR
        # constant: value/type-tag divergence, wrong rows rather than a
        # crash. Left un-attached, the vector is already plain UINT32, the
        # readback is the int, and ExprProjectOperator re-attaches the
        # descriptor downstream from the schema exactly as it does for a
        # CAST-folded IPv4 literal.
        if target_ct.logical.kind != LogicalKind.IPV4:
            vector_attach_logical_type(result_vector._nb, target_ct.logical)
    return result_vector.to_pylist()[0]


def _fold(expression: Expression, telemetry: QueryTelemetry, *, plan_context) -> Expression:
    """fold_constants, skipping trees this strategy has already folded.

    The strategy deliberately runs TWICE (early, then after the rewrite
    strategies), and the second pass exists for expressions the rewrites
    CREATED — which are new expressions with new ids. Expressions are immutable
    once bound (P3), so a tree the first pass folded is unchanged and re-walking
    it is pure repeat work. The folded ids are pass state, kept on the
    PlanContext.
    """
    folded_ids = plan_context.constant_folded
    if expression.expr_id in folded_ids:
        return expression
    folded = fold_constants(expression, telemetry, plan_context=plan_context)
    folded_ids.add(folded.expr_id)
    return folded


def _match_all_like_to_not_null(node, telemetry: QueryTelemetry):
    """`col LIKE '%'` -> `col IS NOT NULL`, for a Filter's condition only.

    For a NULL `col` the LIKE is NULL and the IS NOT NULL is FALSE. A filter drops the
    row either way, and AND/OR cannot turn that difference into a TRUE, so the walk goes
    through those and stops at everything else: under a NOT, an IS test or a CASE, or as
    a SELECT value, the two give different answers.
    """
    if node.node_type in (NodeType.AND, NodeType.OR, NodeType.NESTED, NodeType.DNF, NodeType.CNF):
        return rewrite_children(
            node, lambda child: _match_all_like_to_not_null(child, telemetry), share=True
        )
    if (
        node.node_type == NodeType.COMPARISON_OPERATOR
        and node.value in ("Like", "ILike")
        and node.left.node_type == NodeType.IDENTIFIER
        and node.right.node_type == NodeType.LITERAL
        and node.right.value == b"%"
    ):
        telemetry.optimization_constant_fold_reduce += 1
        # no schema_column: it names the LIKE, and this computes something else
        return UnaryOperator(value="IsNotNull", centre=node.left, arena=node.arena)
    return node


class ConstantFoldingStrategy(OptimizationStrategy):
    def visit(self, node: PlanStep, context: OptimizerContext) -> OptimizerContext:
        """
        Constant Folding is when we precalculate expressions (or sub expressions)
        which contain only constant or literal values.
        """
        # fold constants when referenced in filter clauses (WHERE/HAVING)
        if node.node_type == LogicalPlanStepType.Filter:
            node.condition = _match_all_like_to_not_null(
                _fold(node.condition, self.telemetry, plan_context=context.plan_context),
                self.telemetry,
            )
            if (
                node.condition.node_type == NodeType.LITERAL
                and node.condition.value is None
                and node.condition.type.category in (LC.BOOLEAN, LC.NULL)
            ):
                # A filter keeps a row only when its condition is TRUE, so a condition
                # that folded to NULL (`CASE WHEN <false> THEN TRUE END`) keeps nothing
                # — exactly what FALSE does. Only the ROOT is rewritten: under a NOT,
                # NULL and FALSE differ, but the fold has already resolved those. A
                # NULL of any other type is left for the compiler to refuse.
                node.condition = build_literal_node(
                    False, identity_of=node.condition, plan_context=context.plan_context
                )
            if node.condition.node_type == NodeType.LITERAL and node.condition.value:
                context.optimized_plan.remove_node(context.node_id, heal=True)
            else:
                context.optimized_plan[context.node_id] = node
        # fold constants when referenced in the SELECT clause
        if node.node_type == LogicalPlanStepType.Project:
            node.columns = [
                _fold(c, self.telemetry, plan_context=context.plan_context)
                for c in node.columns
            ]
            context.optimized_plan[context.node_id] = node

        # remove nesting in order by and group by clauses
        if node.node_type == LogicalPlanStepType.Order:
            new_order_by = []
            for field, order, nulls_first in node.order_by:
                while field.node_type == NodeType.NESTED:
                    field = field.centre
                new_order_by.append((field, order, nulls_first))
            node.order_by = new_order_by
            context.optimized_plan[context.node_id] = node

        if node.node_type == LogicalPlanStepType.AggregateAndGroup:
            # A wrapper that carries an identity its centre does not have stays: a folded
            # key (`x OR FALSE` -> x) is read above under the identity it was written with.
            node.groups = [
                g.centre
                if g.node_type == NodeType.NESTED
                and g.centre.schema_column is not None
                and g.centre.schema_column.identity == g.schema_column.identity
                else g
                for g in node.groups
            ]
            node.groups = [
                _fold(g, self.telemetry, plan_context=context.plan_context)
                for g in node.groups
            ]
            context.optimized_plan[context.node_id] = node

        return context

    def complete(self, plan: LogicalPlan, context: OptimizerContext) -> LogicalPlan:
        # No finalization needed for this strategy
        return plan
