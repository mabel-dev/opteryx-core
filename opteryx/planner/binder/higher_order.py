"""
Binding for the higher-order array functions (docs/ARRAY_LAMBDA_DESIGN.md §6.2).

`TRANSFORM(arr, LAMBDA x : body)`, `FILTER`, `ANY_MATCH` and `ALL_MATCH` (whose
bodies are predicates): the array binds in the caller's scope; the body
binds in a lambda scope (BindingContext.open_lambda_scope) where `x` is a column
holding one element of the array. References to `x` are bound FIRST, before the
body is bound against the scope, so the parameter shadows an outer column of the
same name; a qualified name (`t.x`) is never the parameter.
"""

from draken.draken_native import DrakenType
from opteryx.compiled.planner.binder_core import _append_derived
from opteryx.compiled.planner.binder_core import _identifier_relations
from opteryx.compiled.planner.binder_core import inner_binder
from opteryx.exceptions import IncorrectTypeError
from opteryx.exceptions import NotSupportedError
from opteryx.exceptions import UnsupportedSyntaxError
from opteryx.expression import NodeType
from opteryx.expression import format_expression
from opteryx.expression import lambda_parameter_references_of
from opteryx.types.logical_type import ARRAY
from opteryx.types.logical_type import BOOLEAN
from opteryx.compiled.planner.column_table import ExpressionColumn
from opteryx.types.schema import FunctionColumn


def _refuse_inner_arrays(func: str, body) -> None:
    """An array computed inside a body and consumed there (`LENGTH(SPLIT(x, ' '))`)
    has no column for its elements to be reached through: the element domain has
    no hoist yet (docs/ARRAY_LAMBDA_DESIGN.md §8, Phase 3). Refused here, where
    every node is typed, rather than at execution. The body's own result is left
    to the compiler, which names that case separately."""
    pending = list(body.children())
    while pending:
        node = pending.pop()
        column = node.schema_column
        if (
            node.node_type != NodeType.IDENTIFIER
            # an IN-list's values are one array literal, not an array per element
            and node.node_type != NodeType.LITERAL
            and column is not None
            and column.column_type is not None
            and column.column_type.physical == DrakenType.ARRAY
        ):
            raise NotSupportedError(
                f"{func}: an array computed inside a LAMBDA body "
                f"(`{format_expression(node)}`) is not supported yet."
            )
        pending.extend(node.children())


def bind_higher_order(node, context, column_name: str, format_cache, relations_memo):
    """Bind a higher-order FUNCTION node (`node.value` in HIGHER_ORDER_FUNCTIONS).
    Called by the compiled core (binder_core.inner_binder) in place of the generic
    child traversal, which would bind the lambda's body in the caller's scope."""
    node, context = bind_higher_order_operands(node, context, format_cache, relations_memo)
    array_type = node.parameters[0].schema_column.column_type
    body_type = node.parameters[1].centre.schema_column.column_type
    if node.value == "TRANSFORM":
        result_type = ARRAY(body_type)
    else:
        # A predicate: BOOLEAN, or an untyped NULL (every element NULL).
        if body_type.physical not in (DrakenType.BOOL, DrakenType.NULL):
            raise IncorrectTypeError(
                f"{node.value} requires a BOOLEAN LAMBDA body, not `{body_type}`."
            )
        result_type = array_type if node.value == "FILTER" else BOOLEAN
    schema_column = context.plan_context.columns.computed(
        FunctionColumn,
        column_name,
        column_type=result_type,
        aliases=[node.alias] if node.alias else [],
    )
    _append_derived(context, context.schemas, schema_column)
    node.schema_column = schema_column
    node.query_column = node.alias or column_name
    node.relations = set(_identifier_relations(node, relations_memo))
    return node, context


def bind_higher_order_operands(node, context, format_cache, relations_memo):
    """Bind a higher-order call's array and lambda, minting nothing for the call
    itself — also the child bind of a repeat of one (binder._bind_reused)."""
    func = node.value
    parameters = node.parameters
    if len(parameters) != 2 or parameters[1].node_type != NodeType.LAMBDA:
        raise UnsupportedSyntaxError(
            f"{func} takes an array and a lambda: `{func}(arr, LAMBDA x : expression)`."
        )
    array_node, lambda_node = parameters

    array_node, context = inner_binder(array_node, context, format_cache, relations_memo)
    array_type = array_node.schema_column.column_type
    if array_type.physical != DrakenType.ARRAY:
        raise IncorrectTypeError(
            f"{func} requires an ARRAY as its first argument, not `{array_type}`."
        )
    if array_type.element is None:
        raise IncorrectTypeError(
            f"{func} requires an ARRAY with a known element type; CAST the array first."
        )

    parameter_column = context.plan_context.columns.computed(
        ExpressionColumn, lambda_node.value, column_type=array_type.element
    )
    for reference in lambda_parameter_references_of(lambda_node):
        reference.schema_column = parameter_column
    body, _ = inner_binder(
        lambda_node.centre, context.open_lambda_scope(parameter_column.identity), {}, {}
    )
    _refuse_inner_arrays(func, body)
    lambda_node.centre = body
    lambda_node.parameter_column = parameter_column
    node.parameters = [array_node, lambda_node]
    return node, context
