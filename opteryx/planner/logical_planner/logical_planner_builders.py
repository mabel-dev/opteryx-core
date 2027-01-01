# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
This module contains various converters for parts of the AST, this
helps to ensure new AST-based functionality can be added by adding
a function and a reference to it in the dictionary.
"""

import datetime
import uuid
import decimal
import re
from typing import List, Optional

from draken.draken_native import LogicalKind
from draken.draken_native import ipv4_format
from draken.draken_native import ipv4_parse

from opteryx.compiled.structures.expressions import Expression
from opteryx.exceptions import (
    ArrayWithMixedTypesError,
    FunctionNotFoundError,
    NotSupportedError,
    SqlError,
    UnsupportedSyntaxError,
    compose,
    did_you_mean,
    md_code,
    md_syntax,
)
from opteryx.expression import HIGHER_ORDER_FUNCTIONS, NodeType, format_expression
from opteryx.expression.functions import functions as _list_functions
from opteryx.expression.functions import is_function as _is_function
from opteryx.expression.intervals import (
    INTERVAL_UNITS,
    MICROSECONDS_PER_DAY,
    MICROSECONDS_PER_HOUR,
    MICROSECONDS_PER_MILLISECOND,
    MICROSECONDS_PER_MINUTE,
    MICROSECONDS_PER_SECOND,
    MICROSECONDS_PER_WEEK,
)
from opteryx.expression.operator_catalog import get_operator_for_sql_symbol
from opteryx.expression.operator_catalog import get_operator_node_type
from opteryx.models import LogicalColumn
from opteryx.operators.aggregate.helpers import DISTINCT_SPELLINGS, aggregator_names, is_aggregator
from opteryx.operators.aggregate.helpers import ORDERED_SET_AGGREGATES
from opteryx.operators.window.helpers import GATHERED_FUNCTIONS
from opteryx.operators.window.helpers import NAVIGATION_FUNCTIONS
from opteryx.operators.window.helpers import WINDOW_FUNCTIONS
from opteryx.third_party.mbleven import compare
from opteryx.types.logical_type import (
    ARRAY as _CT_ARRAY,
)
from opteryx.types.logical_type import integer_bounds
from opteryx.types.logical_type import (
    BOOLEAN as _CT_BOOLEAN,
)
from opteryx.types.logical_type import (
    DATE as _CT_DATE,
)
from opteryx.types.logical_type import (
    DECIMAL as _CT_DECIMAL,
)
from opteryx.types.logical_type import (
    FLOAT64 as _CT_FLOAT64,
)
from opteryx.types.logical_type import (
    INT64 as _CT_INT64,
)
from opteryx.types.logical_type import (
    INTERVAL as _CT_INTERVAL,
)
from opteryx.types.logical_type import (
    NULL as _CT_NULL,
)
from opteryx.types.logical_type import (
    NVARCHAR as _CT_NVARCHAR,
)
from opteryx.types.logical_type import (
    TIME as _CT_TIME,
)
from opteryx.types.logical_type import (
    UINT64 as _CT_UINT64,
)
from opteryx.types.logical_type import (
    TIMESTAMP as _CT_TIMESTAMP,
)
from opteryx.types.logical_type import (
    VARBINARY as _CT_VARBINARY,
)
from opteryx.types.logical_type import (
    VARCHAR as _CT_VARCHAR,
)
from opteryx.types.logical_type import (
    VARIANT as _CT_VARIANT,
)
from opteryx.types.logical_type import (
    ColumnType,
    LogicalCategory,
    TimestampUnit,
)
from opteryx.utils import dates, suggest_alternative
from opteryx.compiled.structures.expressions import Aggregator
from opteryx.compiled.structures.expressions import Function
from opteryx.compiled.structures.expressions import Lambda
from opteryx.compiled.structures.expressions import Xor
from opteryx.compiled.structures.expressions import And
from opteryx.compiled.structures.expressions import BinaryOperator
from opteryx.compiled.structures.expressions import Case
from opteryx.compiled.structures.expressions import ExtractionOperator
from opteryx.compiled.structures.expressions import Nested
from opteryx.compiled.structures.expressions import Not
from opteryx.compiled.structures.expressions import Or
from opteryx.compiled.structures.expressions import Subquery
from opteryx.compiled.structures.expressions import UnaryOperator
from opteryx.compiled.structures.expressions import Wildcard
from opteryx.compiled.structures.expressions import Cast
from opteryx.compiled.structures.expressions import Comparison
from opteryx.compiled.structures.expressions import Literal
from opteryx.types.literal_values import native_literal_value


def sort_is_ascending(options: dict) -> bool:
    """
    Decode the sort direction from an ORDER BY item's options.

    sqlparser models the direction as `sort`: absent (the SQL default, ASC),
    `Asc`, `Desc`, or `Using(<operator>)`. `USING` is a Postgres operator-class
    sort we do not implement; our dialect does not enable it, so it cannot be
    parsed - it is rejected rather than collapsed into a direction.
    """
    sort = options["sort"]
    if sort is None or sort == "Asc":
        return True
    if sort == "Desc":
        return False
    raise UnsupportedSyntaxError("ORDER BY ... USING is not supported.")


def sort_nulls_first(options: dict, ascending: bool) -> bool:
    """
    Resolve an ORDER BY item's null placement to an explicit bool.

    sqlparser models it as `nulls_first`: absent (None) when no NULLS clause was
    written, else True (NULLS FIRST) / False (NULLS LAST). The default - no clause -
    is "NULL is the lowest value": NULLS FIRST under ASC, NULLS LAST under DESC. It
    is resolved HERE, once, so nothing downstream ever sees an unresolved placement
    or re-derives the default from the direction.
    """
    nulls_first = options["nulls_first"]
    if nulls_first is None:
        return ascending
    return bool(nulls_first)


def refuse_non_default_nulls(options: dict, clause: str) -> None:
    """
    Refuse a NULLS FIRST/LAST that differs from the default placement in an ORDER BY
    that does not implement it (window and aggregate ORDER BY). Writing the default
    placement explicitly is accepted - it is what those sorts already do.
    """
    ascending = sort_is_ascending(options)
    if sort_nulls_first(options, ascending) != ascending:
        placement = "NULLS FIRST" if options["nulls_first"] else "NULLS LAST"
        direction = "ASC" if ascending else "DESC"
        raise UnsupportedSyntaxError(
            f"**{direction} {placement}** is not supported in {clause}. NULLs sort as the lowest value there "
            f"(first ascending, last descending); **{placement}** is only supported in a query's own **ORDER BY**."
        )


def _span_of(first: dict, last: Optional[dict] = None):
    """Flatten sqlparser's span onto an identifier we are building.

    sqlparser hangs `{"start": {"line", "column"}, "end": {...}}` off every `Ident`,
    indexing the text the parser was given. It is dropped for anything without one -
    an AST node the rewriter synthesized, or a parameter substituted after the parse -
    because a position we made up is worse than no position at all.

    Pass `last` to span a dotted name from its first part to its last.
    """
    start = first.get("span")
    if start is None:
        return None
    end = start if last is None else last.get("span")
    if end is None:
        end = start
    return (
        start["start"]["line"],
        start["start"]["column"],
        end["end"]["line"],
        end["end"]["column"],
    )


# Epoch constants for converting datetime literals to Draken-native integers.
# DATE literals are stored as int (days since epoch, fits int32).
# TIMESTAMP literals are stored as int (microseconds since epoch, int64).
_EPOCH_DATE = datetime.date(1970, 1, 1)
_EPOCH_DT = datetime.datetime(1970, 1, 1)

# Names people bring from other databases (and one abbreviation), each with what to
# write here instead. Checked before the typo match, which is not an intent guesser:
# it answers `NVL` with `AVG`. Add a name when it turns up in rejected queries; every
# form offered is run by tests/unit/test_foreign_function_advice.py.
_TIMESTAMP_ADD = "Add an interval instead, for example `CURRENT_TIMESTAMP + INTERVAL '1' DAY`"
_DATE_PARTS = "Use `EXTRACT(YEAR FROM value)`"
_FORMAT = "Use `FORMAT_TIMESTAMP(pattern, value)`, for example `FORMAT_TIMESTAMP('%Y', CURRENT_TIMESTAMP)`"
_FIND = "Use `POSITION('a' IN value)`"
_NO_JOINING = (
    "Use `CONCAT_WS(separator, ARRAY_AGG(value))` with a **GROUP BY**, for example "
    "`SELECT CONCAT_WS(', ', ARRAY_AGG(name)) FROM $planets GROUP BY gravity`"
)
# Same arguments under another name. These are answered "Did you mean `X`?", the one
# wording an editor turns into a replace-this-word action, so nothing belongs here
# whose arguments differ.
_RENAMED_FUNCTIONS = {
    "CURRENT_USER": "USER",
    "GETDATE": "NOW",
    "ISNULL": "IFNULL",
    "LEN": "LENGTH",
    "NVL": "IFNULL",
    "SYSDATE": "NOW",
}
_FOREIGN_FUNCTIONS = {
    "CHARINDEX": _FIND,
    "DATEADD": _TIMESTAMP_ADD,
    "DATE_ADD": _TIMESTAMP_ADD,
    "DATEPART": _DATE_PARTS,
    "DATE_PART": _DATE_PARTS,
    "DATE_FORMAT": _FORMAT,
    "GROUP_CONCAT": _NO_JOINING,
    "INSTR": _FIND,
    "JSON_EXTRACT": "Use `value->'key'` for JSON, or `value->>'key'` for text",
    "JSON_VALUE": "Use `value->>'key'`",
    "LISTAGG": _NO_JOINING,
    "NVL2": "Use `IIF(value IS NOT NULL, if_present, if_null)`",
    "REGEXP_LIKE": "Use `value RLIKE pattern`",
    "STARTS_WITH": "Use `value LIKE 'abc%'`",
    "STRFTIME": _FORMAT,
    "STRING_AGG": _NO_JOINING,
    "STRPOS": _FIND,
    "TO_DATE": "Use `CAST(value AS DATE)`",
    "ZEROIFNULL": "Use `IFNULL(value, 0)`",
}

# At or below this length two edits rewrite most of the name, so only one is a typo.
_SHORT_FUNCTION_NAME = 4


def _is_string_literal(node) -> bool:
    """True when `node` is a plain string literal - the shape a unit name has."""
    return node.node_type == NodeType.LITERAL and isinstance(node.value, (str, bytes))


def _literal_word(node) -> str:
    """A string literal's text, upper-cased; "" for anything that is not one.

    Unit and part names arrive as `str` or `bytes` depending on how the literal
    was built; both spellings mean the same word.
    """
    if not _is_string_literal(node):
        return ""
    value = node.value
    return (value.decode("utf-8") if isinstance(value, bytes) else value).upper()


def _unknown_function(func: str, span=None) -> FunctionNotFoundError:
    """The one Unknown Function error, with a suggestion when there is a near-miss.

    Returned rather than raised so call sites keep their `raise` visible. Built
    through the exception's own constructor: the message and the "did you mean"
    formatting live there, and the two call sites that hand-built their own string
    are how the product ended up with two different spellings of this error, one of
    which ended in a comma.

    `span` is where the name was written, so the planner boundary can put a caret
    under it - see `SqlError`. Pass it whenever it is to hand; a misspelled function
    is exactly the case a reader wants pointed at.
    """
    renamed = _RENAMED_FUNCTIONS.get(func.upper())
    if renamed:
        return FunctionNotFoundError(function=func, suggestion=renamed, span=span)
    advice = _FOREIGN_FUNCTIONS.get(func.upper())
    if advice:
        return FunctionNotFoundError(
            message=compose(f"Function {md_syntax(func)} cannot be found", advice),
            function=func,
            span=span,
        )
    likely = suggest_alternative(func, aggregator_names() + _list_functions())
    if likely and len(func) <= _SHORT_FUNCTION_NAME and compare(likely.lower(), func.lower()) > 1:
        likely = None
    return FunctionNotFoundError(function=func, suggestion=likely, span=span)


def _as_datetime(value):
    """Promote a bare ``date`` to midnight on that day.

    A time-travel value is an INSTANT, whatever the expression that produced it
    was typed as: `TIMESTAMP AS OF CURRENT_DATE` and `TIMESTAMP AS OF
    '2026-09-20'::DATE` name the same moment as `TIMESTAMP AS OF '2026-09-20'`,
    and a reader should not be able to tell which spelling was used. A `date`
    reaching a connector cannot be that moment: `opteryx_connector` calls
    `.timestamp()` on it, which `date` does not have, and `planet_data`
    orders it against a `datetime`, which raises. Both surfaced as a read
    error naming an attribute rather than a syntax the engine declined.

    `datetime` is a SUBCLASS of `date`, so the isinstance pair is load-bearing:
    testing for `date` alone would re-truncate every timestamp to midnight and
    silently move a point-in-time read backwards by up to a day.
    """
    if isinstance(value, datetime.date) and not isinstance(value, datetime.datetime):
        return datetime.datetime(value.year, value.month, value.day)
    return value


def _normalize_timetravel_value(value, value_type: Optional[ColumnType]):
    """Coerce a resolved time-travel scalar into a real ``datetime``.

    Literal DATE/TIMESTAMP values are constant-folded elsewhere into their
    Draken-native physical representation (int days/microseconds since
    epoch), and plain string literals are never parsed. Connectors need a
    real Python temporal object (they call ``.timestamp()`` on it), so
    normalize here based on the resolved ``ColumnType`` category.

    Always a ``datetime``, never a ``date`` - see `_as_datetime`.
    """
    if value is None or isinstance(value, (datetime.datetime, datetime.date)):
        return _as_datetime(value)

    cat = value_type.category if value_type is not None else None

    if cat == LogicalCategory.TIMESTAMP:
        if isinstance(value, str):
            dt = dates.parse_iso(value)
            if dt is None:
                raise UnsupportedSyntaxError(
                    "Unable to parse timestamp value in time-travel expression."
                )
            return dt
        if isinstance(value, (int, float)):
            return _EPOCH_DT + datetime.timedelta(microseconds=int(value))
        return value

    if cat == LogicalCategory.DATE:
        if isinstance(value, str):
            dt = dates.parse_iso(value)
            if dt is None:
                raise UnsupportedSyntaxError(
                    "Unable to parse date value in time-travel expression."
                )
            # Truncated to the day because the resolved type says DATE - a time
            # of day in the literal is not part of the value the user named -
            # then carried as the midnight INSTANT rather than a `date`.
            return datetime.datetime(dt.year, dt.month, dt.day)
        if isinstance(value, (int, float)):
            return _EPOCH_DT + datetime.timedelta(days=int(value))
        return _as_datetime(value)

    if isinstance(value, str):
        dt = dates.parse_iso(value)
        if dt is None:
            raise UnsupportedSyntaxError(
                "Unable to parse time-travel expression value. Time travel takes a value that can be worked out before the query runs, for example `TIMESTAMP AS OF '2024-01-01'` or `TIMESTAMP AS OF NOW() - INTERVAL '1' DAY`."
            )
        return dt

    return _as_datetime(value)


def _at_function_arguments(version_clause):
    """The named arguments of an `AT(...)` version clause, or None.

    `AT(<name> => <expr>)` parses as `TableVersion::Function`. Opteryx reaches it
    by ONE route: the sql_rewriter re-spells `VERSION AS OF <tag>` into
    `AT(TAG => '<tag>')`, because the grammar for VERSION AS OF reads a number and
    a tag name cannot travel in it. Nobody writes `AT(...)` by hand - it is not a
    spelling this dialect offers - so anything else arriving here is a mistake to
    name, not a form to support.

    Returns a {NAME: argument} map so the caller can say which names it accepts.
    """
    if "Function" not in version_clause:
        return None

    function_wrapper = version_clause["Function"]
    function_branch = function_wrapper.get("Function", function_wrapper)
    if "Function" in function_branch:
        function_branch = function_branch["Function"]
    if "name" not in function_branch:
        return None
    if function_branch["name"][0]["Identifier"]["value"].upper() != "AT":
        return None

    arguments = {}
    for argument in function_branch.get("args", {}).get("List", {}).get("args", []):
        named = argument.get("Named")
        if named is None:
            continue
        arguments[named["name"]["value"].upper()] = named.get("arg")
    return arguments


def is_tag_clause(version_clause) -> bool:
    """True for a tag read - `VERSION AS OF <tag>`, carried as `AT(TAG => '...')`.

    Checked before the timestamp and snapshot-id forms: a tag names a SNAPSHOT and
    resolves through the catalog, so it shares no machinery with either.
    """
    if version_clause is None:
        return False
    arguments = _at_function_arguments(version_clause)
    return arguments is not None and "TAG" in arguments


def extract_timetravel_tag(version_clause) -> str:
    """The tag name from `VERSION AS OF <tag>`.

    Returned as written. Tag names fold to lowercase, but that is the catalog's
    normalization to apply when it resolves the name - doing it here would put a
    second, silent copy of the rule in the planner.
    """
    argument = _at_function_arguments(version_clause)["TAG"]
    literal = (argument or {}).get("Expr", {}).get("Value", {}).get("value", {})
    tag = literal.get("SingleQuotedString")
    if not tag:
        # Not reachable from any spelling a reader can write - the rewriter only
        # ever emits a single-quoted string here - so this is an internal
        # inconsistency, and says so rather than blaming the reader's SQL.
        raise UnsupportedSyntaxError(
            "Invalid tag in VERSION AS OF: expected a tag name, which must be a valid "
            "identifier starting with a letter."
        )
    return tag


def _extract_version_expression(version_clause):
    if "ForSystemTimeAsOf" in version_clause:
        raise UnsupportedSyntaxError(
            "FOR SYSTEM_TIME AS OF is not supported. Use `TIMESTAMP AS OF <expression>`."
        )

    if "TimestampAsOf" in version_clause:
        # Legacy/alternate parser shape:
        # {"TimestampAsOf": <expr>}
        return version_clause["TimestampAsOf"]

    # An `AT(...)` clause that is not `AT(TAG => ...)`. `is_tag_clause` has already
    # been consulted by the caller, so reaching here means the argument was not a
    # tag. This used to walk the argument list and then raise unconditionally on
    # every path - the walking was unreachable work, and the docstring above
    # `extract_timetravel_timestamp` advertised `AT(TIMESTAMP => ...)` as supported
    # when no input could ever produce it. The claim is withdrawn rather than
    # implemented: there is one spelling for a point-in-time read.
    raise UnsupportedSyntaxError(
        "Unsupported table version syntax. Use `TIMESTAMP AS OF <expression>` for a "
        "point in time, `VERSION AS OF <snapshot id>` for a snapshot, or "
        "`VERSION AS OF <tag>` for a tag."
    )


def extract_timetravel_timestamp(version_clause, *, plan_context) -> Optional[object]:
    """
    Extract and evaluate a time-travel timestamp from the table version clause.

    Supported syntax:
        TIMESTAMP AS OF INTERVAL '1' DAY -- interpreted as current time minus 1 day
        TIMESTAMP AS OF '2024-12-15 00:00:00'
        TIMESTAMP AS OF CURRENT_DATE - INTERVAL '7' DAY
        TIMESTAMP AS OF TRUNC(CURRENT_DATE, 'month')

    The expression is planned like any other constant: bound, then folded by
    native constant folding. One that does not fold to a single value is refused —
    there is no second evaluator for time travel.

    Raises:
        UnsupportedSyntaxError: If syntax is unsupported or doesn't evaluate to one timestamp
    """
    if version_clause is None:
        return None

    expression_ast = _extract_version_expression(version_clause)
    if "Interval" in expression_ast:
        # A bare INTERVAL names how far back: `AS OF INTERVAL '1' DAY` is
        # `AS OF CURRENT_TIMESTAMP - INTERVAL '1' DAY`.
        expression_ast = {"BinaryOp": {"left": _CURRENT_TIMESTAMP_AST, "op": "Minus", "right": expression_ast}}
    value, value_type = _fold_constant_expression(
        build(expression_ast, plan_context=plan_context), plan_context
    )

    if value is None:
        raise UnsupportedSyntaxError(
            "Time-travel expression must be `TIMESTAMP AS OF <expression>`."
        )

    return _normalize_timetravel_value(value, value_type)


_CURRENT_TIMESTAMP_AST = {
    "Function": {
        "name": [{"Identifier": {"value": "CURRENT_TIMESTAMP", "quote_style": None}}],
        "uses_odbc_syntax": False, "parameters": "None", "args": "None",
        "within_group": [], "filter": None, "null_treatment": None, "over": None,
    }
}

_TIMETRAVEL_CONSTANT = (
    "Time travel takes a value that can be worked out before the query runs, for example "
    "`TIMESTAMP AS OF '2024-01-01'` or `TIMESTAMP AS OF NOW() - INTERVAL '1' DAY`."
)


def _bind_and_fold(node, plan_context, query_id):
    """A closed constant expression, bound with no relations in scope and then folded
    natively — the parse-time clauses (time travel, IN lists) have no binder pass of
    their own. NESTED wrappers are looked through."""
    from opteryx.compiled.planner.binder_core import inner_binder
    from opteryx.models import ExecutionContext, QueryTelemetry
    from opteryx.planner.binder.binding_context import BindingContext
    from opteryx.planner.optimizer.strategies.constant_folding import fold_constants

    # A fresh context: NOW() / CURRENT_DATE mean the moment this clause is planned.
    context = BindingContext.initialize(
        query_id=query_id, execution_context=ExecutionContext(query_id=query_id), plan_context=plan_context
    )
    bound, _ = inner_binder(node, context)
    folded = fold_constants(bound, QueryTelemetry.detached(), plan_context=plan_context)
    while folded.node_type == NodeType.NESTED:
        folded = folded.centre
    return folded


def _fold_constant_expression(node, plan_context):
    """(value, ColumnType) of a constant time-travel expression. Anything that does
    not fold to a DATE, a TIMESTAMP or a string to read as one is refused."""
    folded = _bind_and_fold(node, plan_context, "time-travel")
    category = folded.type.category if folded.node_type == NodeType.LITERAL and folded.type is not None else None
    if category not in (LogicalCategory.DATE, LogicalCategory.TIMESTAMP, LogicalCategory.VARCHAR):
        raise UnsupportedSyntaxError(
            f"Unable to evaluate time-travel expression `{format_expression(folded)}` to a "
            "point in time. " + _TIMETRAVEL_CONSTANT
        )
    # The engine holds a string literal as its bytes; the timestamp parser reads text.
    value = folded.text() if type(folded.value) is bytes else folded.value
    return value, folded.type


def is_version_as_of_clause(version_clause) -> bool:
    """True for `VERSION AS OF <n>`, which resolves to a snapshot id rather than a
    timestamp and so is extracted by `extract_timetravel_version`, not
    `extract_timetravel_timestamp`."""
    return version_clause is not None and "VersionAsOf" in version_clause


def extract_timetravel_version(version_clause, *, plan_context) -> int:
    """
    Extract the requested snapshot id from a `VERSION AS OF <n>` clause.

    The grammar only accepts a bare number literal here (`parse_number_value`, not
    `parse_expr` - see sqlparser's `maybe_parse_table_version`), so there is no
    expression to evaluate: the literal already is the answer.

    0 is reserved. The SQL rewriter turns `VERSION AS OF PREVIOUS` into
    `VERSION AS OF 0` and refuses a literal 0 from the reader before the parser ever
    sees it (`_rewrite_version_as_of_previous`), so a 0 reaching here always means
    "the previous version of the data" - never a snapshot the reader named.

    Raises:
        UnsupportedSyntaxError: If the literal is not a non-negative whole number.
    """
    literal_node = build(version_clause["VersionAsOf"], plan_context=plan_context)
    if (
        literal_node is None
        or literal_node.node_type != NodeType.LITERAL
        or not isinstance(literal_node.value, int)
        or literal_node.value < 0
    ):
        raise UnsupportedSyntaxError(
            "VERSION AS OF must be a non-negative whole number (a snapshot id), "
            "or `VERSION AS OF PREVIOUS`."
        )
    return literal_node.value


def any_op(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    return Comparison(
        value="AnyOp" + branch.get("compare_op", "Unsupported"),
        left=build(branch["left"], plan_context=plan_context),
        right=build(branch["right"], plan_context=plan_context),
        arena=plan_context.expressions,
    )


def all_op(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    return Comparison(
        value="AllOp" + branch.get("compare_op", "Unsupported"),
        left=build(branch["left"], plan_context=plan_context),
        right=build(branch["right"], plan_context=plan_context),
        arena=plan_context.expressions,
    )


def array(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    from opteryx.types import logical_type as _lt

    value_nodes = [build(elem, plan_context=plan_context) for elem in branch["elem"]]
    if any(v.node_type != NodeType.LITERAL for v in value_nodes):
        raise UnsupportedSyntaxError(
            "**ARRAY** elements must be literal values; columns and expressions are not supported."
        )
    value_list = [v.value for v in value_nodes]
    element_ct_set = {v.type for v in value_nodes}
    if len(element_ct_set) > 1:
        raise ArrayWithMixedTypesError("Literal ARRAY has values with mixed types. Every element has to share one type; cast them so they match.")
    # element_ct is ColumnType (Phase 2); extract its category for numeric check.
    element_ct = element_ct_set.pop() if len(element_ct_set) == 1 else _CT_VARCHAR
    elem_cat = element_ct.category if isinstance(element_ct, ColumnType) else element_ct
    # The array is typed by its elements (one type - mixed types are refused
    # above), and holds them as they are.
    literal_type = _CT_ARRAY(element_ct)

    return Literal(
        type=literal_type,
        value=tuple(value_list),
        arena=plan_context.expressions,
    )


def between(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    # BETWEEN is LOWERED to a pair of comparisons, so the node returned here renders
    # as the rewrite (`(id >= 1 AND id <= 2)`), not as the SQL the user wrote. The
    # alias must reach that outermost AND/OR node — without it the binder names the
    # column after the rewrite, and CREATE TABLE ... AS stores that name.
    expr = build(branch["expr"], plan_context=plan_context)
    low = build(branch["low"], plan_context=plan_context)
    high = build(branch["high"], plan_context=plan_context)
    inverted = branch["negated"]

    if inverted:
        # NOT BETWEEN: expr < low OR expr > high — the negation of the inclusive
        # form below, so the bounds are STRICT here and the connective is OR.
        left_node = Comparison(
            value="Lt",
            left=expr,
            right=low,
            arena=plan_context.expressions,
        )
        right_node = Comparison(
            value="Gt",
            left=expr,
            right=high,
            arena=plan_context.expressions,
        )

        return Or(left=left_node, right=right_node, alias=alias, arena=plan_context.expressions)
    else:
        # BETWEEN: expr >= low AND expr <= high — INCLUSIVE at both ends.
        left_node = Comparison(
            value="GtEq",
            left=expr,
            right=low,
            arena=plan_context.expressions,
        )
        right_node = Comparison(
            value="LtEq",
            left=expr,
            right=high,
            arena=plan_context.expressions,
        )

        return And(left=left_node, right=right_node, alias=alias, arena=plan_context.expressions)


# The typed class for each operator node kind get_operator_node_type answers.
_OPERATOR_CLASSES = {
    NodeType.BINARY_OPERATOR: BinaryOperator,
    NodeType.COMPARISON_OPERATOR: Comparison,
    NodeType.EXTRACTION_OPERATOR: ExtractionOperator,
    NodeType.AND: And,
    NodeType.OR: Or,
    NodeType.XOR: Xor,
}


def binary_op(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    left = build(branch["left"], plan_context=plan_context)
    operator = branch["op"]
    right = build(branch["right"], plan_context=plan_context)

    # Dialect-specific operator mapping. A custom operator arrives as its SQL
    # spelling (`<<=`), because that is what sqlparser writes when an AST is
    # serialised back to SQL to store a view; the canonical name is recovered
    # here. An unknown symbol is left as-is so the error below names the text
    # that was actually parsed.
    if isinstance(operator, dict):
        symbol = operator["Custom"]
        operator = get_operator_for_sql_symbol(symbol) or symbol

    if operator in ("SimilarTo", "NotSimilarTo"):
        raise UnsupportedSyntaxError(_SIMILAR_TO_REFUSAL)
    if operator in ("PGRegexMatch", "PGRegexNotMatch"):
        raise UnsupportedSyntaxError(_PG_REGEX_REFUSAL)

    operator_type = get_operator_node_type(operator)
    if operator_type is None:
        raise UnsupportedSyntaxError(f"Unsupported operator '{operator}'. Check the spelling against the operators the dialect accepts.")

    return _OPERATOR_CLASSES[operator_type](
        value=operator,
        left=left,
        right=right,
        alias=alias,
        arena=plan_context.expressions,
    )


def case_when(value, alias: Optional[List[str]] = None, key=None, *, plan_context):
    fixed_operand = build(value["operand"], plan_context=plan_context)
    else_result = build(value["else_result"], plan_context=plan_context)

    conditions = []
    results = []
    for condition in value["conditions"]:
        operand = build(condition["condition"], plan_context=plan_context)
        if fixed_operand is None:
            conditions.append(operand)
        else:
            conditions.append(
                Comparison(
                    value="Eq",
                    left=fixed_operand,
                    right=operand,
                    arena=plan_context.expressions,
                )
            )
        result = build(condition["result"], plan_context=plan_context)
        results.append(result)

    return Case(
        conditions=conditions,
        results=results,
        else_result=else_result,
        alias=alias,
        arena=plan_context.expressions,
    )


def cast(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    """
    Convert CAST(<expr> AS <type>) to a typed function call <type>(<expr>).
    Handles literal value casting at compile time when possible.
    """
    from opteryx.planner import build_literal_node

    source_expr = build(branch["expr"], plan_context=plan_context)
    kind = branch["kind"]
    raw_data_type = branch["data_type"]

    cast_parameters = []

    # Extract the base data type from the AST structure
    data_type = _extract_data_type(raw_data_type, branch, cast_parameters, build_literal_node, plan_context=plan_context)

    # Validate and normalize the data type
    normalized_type = _normalize_cast_type(
        data_type, refused_as=f"{md_syntax('CAST')} can produce"
    )

    if normalized_type == "DECIMAL" and len(cast_parameters) != 2:
        # Refused here, not in the binder: only the parse knows which spelling the
        # user wrote, so only here can the message show them their own cast fixed.
        operand = format_expression(source_expr)
        if kind == "DoubleColon":
            spell = lambda target: f"{operand}::{target}"  # noqa: E731
        else:
            keyword = {"TryCast": "TRY_CAST", "SafeCast": "SAFE_CAST"}.get(kind, "CAST")
            spell = lambda target: f"{keyword}({operand} AS {target})"  # noqa: E731
        raise _decimal_needs_precision_and_scale(cast_parameters, spell)

    # Apply TRY_CAST or SAFE_CAST prefix if needed
    if kind in {"TryCast", "SafeCast"}:
        normalized_type = "TRY_" + normalized_type

    # CAST ... FORMAT '<pattern>' — the sqlparser AST already parses this (BigQuery/
    # Snowflake syntax) into branch["format"]; only a literal string pattern is
    # supported (no `AT TIME ZONE`, no computed pattern — the native kernel bakes
    # the pattern into a bind-time context struct, see compiled_expression.pyx).
    raw_format = branch.get("format")
    format_literal_node = None
    if raw_format is not None:
        _stripped_type = normalized_type.replace("TRY_", "")
        if _stripped_type not in ("VARCHAR", "BLOB", "TIMESTAMP", "DATE"):
            raise UnsupportedSyntaxError(
                f"**CAST** ... FORMAT is only supported for VARCHAR/BLOB/TIMESTAMP/DATE targets, not {_stripped_type}."
            )
        if "Value" not in raw_format:
            raise UnsupportedSyntaxError("**CAST** ... FORMAT does not support `AT TIME ZONE`.")
        _fmt_value = raw_format["Value"]["value"]
        if "SingleQuotedString" in _fmt_value:
            _fmt_str = _fmt_value["SingleQuotedString"]
        elif "DoubleQuotedString" in _fmt_value:
            _fmt_str = _fmt_value["DoubleQuotedString"]
        else:
            raise UnsupportedSyntaxError("**CAST** ... FORMAT requires a string literal pattern.")
        format_literal_node = build_literal_node(_fmt_str, plan_context=plan_context)

    # Handle literal value casting at compile time.
    # NVARCHAR is routed through the runtime CAST node instead, so literals go
    # through the same UTF-8-validating kernel and materialise as a true
    # DRAKEN_NVARCHAR vector (constant-folding would yield a VARCHAR constant).
    # DECIMAL is likewise routed through the runtime CAST node: the literal-fold path
    # (_cast_literal_value) ignores the precision/scale parameters, so folding
    # CAST(<lit> AS DECIMAL(p,s)) would silently drop (p,s) and skip quantization.
    # The runtime CAST node carries `parameters=[precision, scale]` and threads them
    # through _build_decimal_closure (bare DECIMAL → DECIMAL(18,6), Decision F).
    # ARRAY splits on the SOURCE literal, because only some sources are readable by the
    # native kernel. `_extract_data_type` puts the `ARRAY<element>` element type in
    # `cast_parameters` (the type-parameter channel), so whichever way this goes the element
    # type is carried — `_cast_literal_value` folds it into the literal's ColumnType, and
    # the runtime CAST node hands it to the binder as `parameters=[element]`.
    #   - array literal / NULL source -> FOLD. draken_cast_to_array reads its elements
    #     from the column owner's CHILD vector, which only a real column has. Such a
    #     literal has no child, so the kernel cannot see its own input and silently
    #     yields empty arrays (it does not refuse). Folding is not an optimization here;
    #     it is the only way these shapes can run.
    #   - every other literal source (notably VARCHAR holding JSON array text) -> runtime
    #     CAST node. That input the kernel CAN read, and folding it would be a second,
    #     Python-side implementation of draken_cast_to_array (CLAUDE.md §3/§11).
    # A FORMAT-bearing cast is likewise never folded: the pattern semantics live
    # entirely in the native kernel (sql_temporal_format.h) — folding would mean a
    # second, Python-side implementation of the same token engine (CLAUDE.md §3/§11
    # bans duplicated logic between Python and native).
    _base_target = normalized_type.replace("TRY_", "")
    # Only a LITERAL carries a `type` here; the category matters only for the
    # literal-fold decision below.
    _source_category = (
        source_expr.type.category
        if source_expr.node_type == NodeType.LITERAL and source_expr.type is not None
        else None
    )
    if source_expr.node_type == NodeType.LITERAL and source_expr.value is None:
        _source_category = LogicalCategory.NULL  # a typed null is still a null
    if _base_target == "ARRAY":
        _fold_target = _source_category in (LogicalCategory.ARRAY, LogicalCategory.NULL)
    elif _base_target in ("NVARCHAR", "VARIANT"):
        # A NULL source has no bytes to validate and no runtime kernel (the CAST
        # node's NVARCHAR/VARIANT arms are string-sourced), so it folds to a typed
        # null — `_materialise_constant_literal` builds the null constant.
        _fold_target = _source_category == LogicalCategory.NULL
    elif _base_target == "DECIMAL":
        # Same as NVARCHAR: a NULL source folds to a typed null, which needs no kernel.
        _fold_target = _source_category == LogicalCategory.NULL
    else:
        _fold_target = _base_target != "NVARCHAR"

    if (
        source_expr.node_type == NodeType.LITERAL
        and _fold_target
        and format_literal_node is None
    ):
        return _cast_literal_value(source_expr, normalized_type, kind, alias, cast_parameters)

    # For non-literals, return a CAST node that will be evaluated at runtime
    # CAST nodes have the source in 'left', target type in 'value', and optional params in 'parameters'
    return Cast(
        left=source_expr,
        value=normalized_type.upper(),
        parameters=cast_parameters,
        format=format_literal_node,
        alias=alias,
        arena=plan_context.expressions,
    )


def _extract_data_type(raw_data_type, branch, args, build_literal_node, *, plan_context):
    """Extract and process the data type from the AST structure."""
    data_type = raw_data_type

    # Handle dictionary-wrapped types (e.g., Timestamp with timezone info)
    if isinstance(data_type, dict):
        type_key = next(iter(data_type))
        if type_key == "Timestamp" and data_type[type_key] not in (
            (None, "None"),
            (None, "WithoutTimeZone"),
        ):
            raise UnsupportedSyntaxError("TIMESTAMPS do not support `TIME ZONE`")
        # FLOAT(p) — the SQL standard's binary precision: p <= 24 is single
        # precision, above it double. Resolved HERE because the dict flattening
        # below keeps only the key, which would drop the argument silently — and a
        # dropped precision means `FLOAT(24)` quietly returning a double, i.e. the
        # opposite of what was asked for. Bare FLOAT (no precision) is not this
        # case and stays FLOAT64 (see _normalize_cast_type).
        if type_key == "Float" and isinstance(data_type[type_key], dict):
            _precision = data_type[type_key].get("Precision")
            if _precision is not None:
                return "FLOAT32" if int(_precision) <= 24 else "FLOAT64"
        data_type = type_key

    # Handle custom types
    if "Custom" in data_type:
        # Custom is [ObjectName, args]: `NAME(384)` parses as
        # [[{Identifier: NAME}], ["384"]]. Only the NAME was read, so every
        # parenthesised argument on a custom type was silently dropped. Carry the
        # args through the same channel DECIMAL's precision/scale use.
        _custom = branch["data_type"]["Custom"]
        data_type = _custom[0][0]["Identifier"]["value"].upper()
        for _param in (_custom[1] if len(_custom) > 1 else []):
            # sqlparser hands these back as strings; keep an integral one integral so
            # the binder can read a dimension without re-parsing.
            _p = str(_param)
            args.append(build_literal_node(int(_p) if _p.lstrip("-").isdigit() else _p, plan_context=plan_context))

    # Both parameter reads below key off the AST NODE, not off a substring of the
    # type's NAME. Asking `"array" in data_type.lower()` said yes to SUBARRAY and
    # MY_ARRAY — custom type names that have no `Array` node — and the very next
    # line indexed `["Array"]` unconditionally, so a name that merely CONTAINED
    # the word crashed with a raw `KeyError: 'Array'` instead of an SqlError.
    _raw_type = branch["data_type"]

    # Handle DECIMAL precision and scale. A lone precision (`DECIMAL(10)`) is carried
    # too, not dropped: the pair is required, and the refusal names what is missing.
    _decimal = _raw_type.get("Decimal") if isinstance(_raw_type, dict) else None
    if isinstance(_decimal, dict) and "PrecisionAndScale" in _decimal:
        precision = _decimal["PrecisionAndScale"][0]
        scale = _decimal["PrecisionAndScale"][1]
        args.append(build_literal_node(precision, plan_context=plan_context))
        args.append(build_literal_node(scale, plan_context=plan_context))
    elif isinstance(_decimal, dict) and "Precision" in _decimal:
        args.append(build_literal_node(_decimal["Precision"], plan_context=plan_context))

    # Handle ARRAY element types
    if isinstance(_raw_type, dict) and "Array" in _raw_type:
        element_key = _raw_type["Array"].get("AngleBracket", {"Varchar": None})
        if isinstance(element_key, dict):
            element_key = next(iter(element_key))
        if isinstance(element_key, str):
            element_key = build_literal_node(element_key.upper(), plan_context=plan_context)
            args.append(element_key)

    return data_type


# The candidate set the typo detector matches an unrecognized name against.
#
# CANONICAL names ONLY — these are the names `str(ColumnType)` renders and the
# catalog stores. A suggestion is an instruction to the user, so it must name the
# type they will see echoed back. That rules out the three implied aliases the
# dialect still ACCEPTS in CREATE and CAST (INTEGER, FLOAT, and the DOUBLE
# spelling of FLOAT64) — accepted is not the same as recommended, and showing
# INTEGER would teach a name the rest of the engine never uses. STRUCT and BLOB
# are absent for the same reason: they resolve to NVARCHAR and VARBINARY.
_CAST_TARGET_NAMES = (
    "TIMESTAMP",
    "TIME",
    "DATE",
    "VARCHAR",
    "NVARCHAR",
    "VARIANT",
    "DECIMAL",
    "BOOL",
    "ARRAY",
    "INTERVAL",
    "VARBINARY",
    "INT8",
    "INT16",
    "INT32",
    "INT64",
    "FLOAT32",
    "FLOAT64",
    "UINT8",
    "UINT16",
    "UINT32",
    "UINT64",
    "IPV4",
    "UUID",
)

# The THREE implied aliases the dialect ACCEPTS in CREATE and CAST, mapped to the
# canonical name they mean. They are typo-MATCHED (so `UINTEGER` is still
# recognized as a slip for the INTEGER spelling) but never RENDERED — the
# suggestion always names the canonical type, so we never teach a spelling the
# rest of the engine does not use. Anything not canonical and not one of these
# three is rejected outright, which is why DOUBLE, BLOB and STRUCT are absent.
_IMPLIED_ALIAS_CANONICAL = {
    "INTEGER": "INT64",
    "FLOAT": "FLOAT64",
    "BOOLEAN": "BOOL",
}


def _normalize_cast_type(data_type: str, *, refused_as: str) -> str:
    """Normalize and validate a type name written in SQL.

    `refused_as` completes "`X` is not a type ..." in the refusals, naming the
    surface the user wrote the type on — a CAST target or a column declaration —
    so a CREATE TABLE is never told about a CAST it does not contain.
    """
    lower_type = data_type.lower()
    upper_type = data_type.upper()

    # Preserve internal temporal type forms (from SQL rewriter)
    # These should pass through unchanged to the binder for unit extraction
    if upper_type in (
        "_TIMESTAMP_NS",
        "_TIMESTAMP_MS",
        "_TIMESTAMP_S",
        "_TIMESTAMP_US",
        "_TIMESTAMP_DAYS",
    ):
        return upper_type

    # VECTOR is not a type SQL can spell (architect ruling 2026-10-01): vectors are made by
    # the system - a table's embedding column is filled on every write. Refused on every
    # surface that spells a type — CAST, `::`, and column declarations — with the reason,
    # not a typo hint.
    if lower_type == "vector":
        raise SqlError(
            f"{md_code('VECTOR')} is not a type {refused_as} — vectors are made by the "
            "system, never typed. A table's embedding column is declared with an embedding index: "
            "`CREATE EMBEDDING INDEX <name> ON t (<text column>)`."
        )

    # NVARCHAR is its own name, matched exactly. It was `"nvarchar" in lower_type`,
    # which also claimed MYNVARCHAR and every other name ending in it — the same
    # silent-wrong-type the exact table below exists to prevent. It no longer needs
    # to precede VARCHAR either, now that VARCHAR is matched exactly too.
    if lower_type == "nvarchar":
        return "NVARCHAR"

    if lower_type == "variant":
        return "VARIANT"

    # Unsigned integer widths (E33) — exact match, ahead of the substring rules below
    # (sqlparser-rs parses UINT8/16/32/64 as a distinct DataType, e.g. "UInt32").
    if upper_type in ("UINT8", "UINT16", "UINT32", "UINT64"):
        return upper_type

    # Signed integer widths and FLOAT32 — exact match, and it MUST sit ahead of the
    # substring table below, which would otherwise never see them anyway but would
    # catch a future alias.
    #
    # ⚠ INT8 HERE MEANS EIGHT BITS, NOT EIGHT BYTES. Postgres spells BIGINT as
    # `int8` (8 BYTES) and sqlparser-rs's DataType is named after that spelling —
    # so this is a deliberate divergence from Postgres, not an oversight. It is
    # forced: this engine's own type vocabulary is INT8/INT16/INT32/INT64 by BIT
    # width (draken's DrakenType, `str(ColumnType)`, and the catalog's stored
    # names all agree), and INT8 meaning 8 bytes next to INT64 meaning 8 bytes
    # would be indefensible. Postgres's `int8` is spelled BIGINT/INTEGER here.
    #
    # INT64 is the CANONICAL name — it is what `str(ColumnType)` renders and what
    # the catalog stores, so a user must be able to type back the name the engine
    # showed them. It was the only widthed numeric spelling the dialect rejected
    # (INT8/16/32, UINT8..64, FLOAT32/64 all worked), which left `CAST(x AS INT64)`
    # failing with "did you mean 'UINT64'?" — a signed request pointed at the
    # UNSIGNED type. INTEGER remains accepted as an implied alias for it.
    if upper_type in ("INT8", "INT16", "INT32", "INT64", "FLOAT32"):
        return upper_type

    # FLOAT and FLOAT64 both normalize to FLOAT64 — one spelling reaches the tables
    # downstream, and it is the CANONICAL one.
    #
    # This used to normalize to "DOUBLE", and that name is USER-VISIBLE: it is what
    # the cast node carries, so it reached the reader as the auto-generated column
    # name (`id::DOUBLE`, and `name::TRY_DOUBLE`, which is not a type at all) and as
    # the target named in the literal-fold failure ("Error casting value '4.3s' to
    # type 'DOUBLE'"). DOUBLE is a spelling this dialect REJECTS — `CAST(x AS
    # DOUBLE)` answers "`DOUBLE` is not a type **CAST** can produce. Did you mean
    # `FLOAT64`?" — so the engine was reporting a type it refuses to accept back,
    # for a query that never mentioned it. The internal name and the canonical name
    # are now the same name, which is the only way they cannot drift again.
    #
    # FLOAT means DOUBLE PRECISION here, matching `_SQL_NAME_ALIASES` on the read
    # side: FLOAT is what the catalog persists for the FLOAT category, so pointing
    # it at FLOAT32 would narrow every stored float column. REAL is the single-
    # precision spelling per the standard, and FLOAT32 is the canonical name for
    # it. FLOAT(p) never reaches here — _extract_data_type resolves the precision
    # to an exact width first.
    #
    # A user-typed DOUBLE is unaffected: it is not in the tuple below, so it still
    # falls through to the rejection table that suggests FLOAT64.
    if upper_type in ("FLOAT", "FLOAT64"):
        return "FLOAT64"

    # IPv4 — exact match, and it MUST sit ahead of the substring rules below:
    # sqlparser hands this through as a custom type name, and "ipv4" contains no
    # mapped substring today, but the substring table is a trap waiting to catch
    # any future alias. Matched exactly so it cannot be shadowed.
    if upper_type == "IPV4":
        return "IPV4"
    # UUID — exact match for the same reason (sqlparser emits it as a unit DataType).
    if upper_type == "UUID":
        return "UUID"

    # Map of type spellings to normalized types, matched EXACTLY.
    #
    # ⚠ This was a SUBSTRING match, and a substring match on a type name silently
    # answers a question the user did not ask. `UINTEGER` contains "integer", so
    # `CAST(x AS UINTEGER)` returned a SIGNED INT64 — an unsigned cast quietly
    # became signed, with no error. The same trap caught any custom type name
    # ending in a mapped word. Nothing that reaches here needs a substring match:
    # `_extract_data_type` flattens the AST to a bare identifier token before we
    # see it (`TIMESTAMP(6)` -> "Timestamp", `ARRAY<VARCHAR>` -> "Array"), so the
    # parameterised forms the substring rule looked like it was for never arrive
    # carrying their parameters. The multi-word spellings sqlparser concatenates
    # are listed explicitly instead — there is no rule to infer them from.
    type_mappings = {
        "timestamp": "TIMESTAMP",
        "time": "TIME",
        "date": "DATE",
        "varchar": "VARCHAR",
        "decimal": "DECIMAL",
        # Only THREE implied aliases are accepted: INTEGER (INT64), FLOAT
        # (FLOAT64, handled above) and BOOLEAN (BOOL). Every other spelling must be
        # the canonical name or be rejected — so DOUBLE, DOUBLE PRECISION, BLOB and
        # STRUCT are gone from the dialect and now raise pointing at FLOAT64,
        # VARBINARY and NVARCHAR. The VALUES here are the engine's INTERNAL cast
        # target names, which are a separate vocabulary from the surface spellings
        # (casts.pyx translates VARBINARY to its own "BLOB" at the boundary) — so
        # removing a surface spelling never disturbs the dispatch below it.
        "integer": "INTEGER",
        "bool": "BOOLEAN",
        "boolean": "BOOLEAN",
        "array": "ARRAY",
        "interval": "INTERVAL",
    }

    normalized = type_mappings.get(lower_type)
    if normalized is not None:
        return normalized

    # Check binary types separately
    if lower_type in ("varbinary", "binary", "raw"):
        return "VARBINARY"

    # Handle unsupported type aliases with helpful error messages
    # The suggestion now points at the EXACT width where one exists — TINYINT means
    # INT8 and REAL means FLOAT32 in this engine's vocabulary (the same mapping
    # `_SQL_NAME_ALIASES` uses to read a stored schema), so suggesting INTEGER or
    # DOUBLE for them would send the reader to a wider type than they asked for.
    type_suggestions = {
        ("STRING", "CHAR", "TEXT"): "VARCHAR",
        # NUMERIC is the standard's exact-numeric spelling — DECIMAL, not DOUBLE.
        # Suggesting DOUBLE sent the reader to a type that cannot hold what they
        # asked for. The suggestion carries the parameters: a bare DECIMAL is itself
        # refused (_decimal_needs_precision_and_scale), so suggesting it would only
        # walk the user into a second error.
        ("NUMERIC",): "DECIMAL(precision, scale)",
        ("REAL",): "FLOAT32",
        ("TINYINT", "BYTE"): "INT8",
        ("SMALLINT",): "INT16",
        # INT64, never INTEGER. A suggestion must name the CANONICAL type — the
        # name `str(ColumnType)` renders and the catalog stores — so that what we
        # tell a user to type is the same name the engine will show them back.
        ("INT", "BIGINT"): "INT64",
        ("BIT",): "BOOL",
        # Accepted until the canonical-only ruling: these resolve to FLOAT64,
        # VARBINARY and NVARCHAR, and a spelling that is not the canonical name of
        # what you get is a second vocabulary waiting to drift from the first.
        ("DOUBLE", "DOUBLEPRECISION"): "FLOAT64",
        ("BLOB",): "VARBINARY",
        ("STRUCT",): "NVARCHAR",
    }

    rejected_alias_suggestion = {
        alias: suggestion for aliases, suggestion in type_suggestions.items() for alias in aliases
    }
    suggestion = rejected_alias_suggestion.get(upper_type)
    if suggestion is not None:
        raise SqlError(
            compose(
                f"{md_code(upper_type)} is not a type {refused_as}",
                did_you_mean(suggestion),
            )
        )

    # Anything still unrecognized gets the same treatment a mistyped column or
    # function name gets: a typo detector, not intent inference. It answers "did
    # you fat-finger a name we have?", so `UINTEGER` -> INTEGER (one inserted
    # character) but `UBIGINT`/`USMALLINT`/`UTINYINT` get no suggestion — they are
    # a different type system's vocabulary, not a slip, and guessing which of our
    # widths they meant is inference this does not do.
    # The spellings the canonical-only ruling REMOVED stay in the typo candidate
    # pool: they were accepted names until that ruling, so a typo of one
    # ('DOUBEL') is still a slip of a name a user plausibly knows, and it gets
    # the same canonical suggestion the exact spelling gets (FLOAT64) — mapped
    # through, never surfaced as the thing to type. The always-rejected aliases
    # (BIGINT, TINYINT, ...) are deliberately NOT in the pool: putting them there
    # made UBIGINT a near-miss of BIGINT, handing a suggestion to exactly the
    # foreign vocabulary the paragraph above refuses to guess about.
    formerly_accepted = ("DOUBLE", "DOUBLEPRECISION", "BLOB", "STRUCT")
    suggestion = suggest_alternative(
        upper_type,
        _CAST_TARGET_NAMES + tuple(_IMPLIED_ALIAS_CANONICAL) + formerly_accepted,
    )
    if suggestion is not None:
        suggestion = _IMPLIED_ALIAS_CANONICAL.get(
            suggestion, rejected_alias_suggestion.get(suggestion, suggestion)
        )
        raise SqlError(
            compose(
                f"{md_code(upper_type)} is not a type {refused_as}",
                did_you_mean(suggestion),
            )
        )

    # Report the name UPPERCASED, not sqlparser's internal spelling: the token we
    # are handed is its variant name ("UBigInt", "Datetime"), which is not what
    # the user typed and reads like the engine mangled their SQL.
    raise SqlError(
        compose(
            f"{md_code(upper_type)} is not a type {refused_as}",
            f"{md_syntax('SHOW COLUMNS FROM')} on any table lists the type names in use",
        )
    )


# The internal temporal forms the SQL rewriter produces for TIMESTAMP[unit], as
# the TimestampUnit a declared column type resolves to. `_TIMESTAMP_DAYS` is
# absent deliberately: TimestampUnit has no day resolution, so a column cannot be
# DECLARED at it (see the raise in column_type_from_ast). It remains valid on a
# CAST, where it is a scaling instruction and the result is canonical
# microseconds — a different thing from a storage width.
def _timestamp_unit_forms():
    from draken.draken_native import TimestampUnit as _TU

    return {
        "_TIMESTAMP_NS": _TU.NANOSECONDS,
        "_TIMESTAMP_MS": _TU.MILLISECONDS,
        "_TIMESTAMP_S": _TU.SECONDS,
        "_TIMESTAMP_US": _TU.MICROSECONDS,
    }


def _decimal_needs_precision_and_scale(params, spell) -> UnsupportedSyntaxError:
    """The refusal for a DECIMAL written without both its precision and its scale.

    There is no default to fall back on: a DECIMAL's precision and scale ARE its
    type, and picking a pair on the user's behalf would silently decide how their
    numbers round. So the message has to carry the fix. `spell(target)` renders the
    user's own construct with `target` as the type (`CAST(x AS <target>)`,
    `x::<target>`, or the bare type in a column declaration), so they are shown
    what they wrote and the same thing corrected.
    """
    if len(params) == 1:
        precision = int(params[0].value)
        written = f"DECIMAL({precision})"
        problem = f"{md_code(spell(written))} has a precision ({precision}) but no scale"
        example_precision, example_scale = precision, (2 if precision > 2 else 0)
        template = f"DECIMAL({precision}, scale)"
    else:
        problem = f"{md_code(spell('DECIMAL'))} has no precision or scale"
        example_precision, example_scale = 18, 4
        template = "DECIMAL(precision, scale)"
    example = f"DECIMAL({example_precision}, {example_scale})"
    digits = f"{example_precision} digit{'' if example_precision == 1 else 's'}"
    after = "none" if example_scale == 0 else str(example_scale)
    return UnsupportedSyntaxError(
        compose(
            problem,
            f"A {md_code('DECIMAL')} has no default: the precision is the total number "
            "of digits and the scale is how many of them come after the decimal point, "
            "and both are part of the type",
            f"Write it as {md_code(spell(template))}, for example "
            f"{md_code(spell(example))}, which holds up to {digits} with {after} after "
            "the decimal point",
        )
    )


def column_type_from_ast(branch, *, plan_context) -> "ColumnType":
    """Resolve a DECLARED column type (its AST `data_type` node) to a ColumnType.

    For anywhere a type is WRITTEN rather than cast to — CREATE TABLE today. It
    deliberately runs the same two steps a cast target does, `_extract_data_type`
    then `_normalize_cast_type`, so a type name means the same thing in a DDL
    column as it does in a CAST. DDL previously carried its own hand-written
    sqlparser-key → name map, which is how it ended up rejecting NVARCHAR,
    VARBINARY, DECIMAL, TIME, INTERVAL, IPV4, TIMESTAMP[unit] and every exact
    integer width, while quietly widening TINYINT and SMALLINT to INTEGER and
    REAL to DOUBLE — a second vocabulary, free to drift, and drifted (§14: there
    is ONE type object, from schema through AST to kernels).

    `branch` is the AST node holding a "data_type" key (a column definition).
    """
    from opteryx.planner import build_literal_node
    from opteryx.types.logical_type import try_parse_column_type

    params: list = []
    raw_name = _extract_data_type(branch["data_type"], branch, params, build_literal_node, plan_context=plan_context)
    try:
        normalized = _normalize_cast_type(raw_name, refused_as="a column can be declared as")
    except SqlError:
        # The cast surface deliberately REFUSES alias spellings (TINYINT, BIGINT,
        # TEXT, REAL) and points at the exact name instead. A DECLARED type is a
        # different question: it says what the catalog will STORE, so it accepts
        # everything a stored schema may say — `_SQL_NAME_ALIASES`, the same table
        # the schema reader resolves against. Rejecting BIGINT or TEXT in DDL
        # because a CAST rejects them would break working schemas for a rule that
        # is about cast targets.
        #
        # This is resolution ORDER, not a second vocabulary: canonical names
        # first, persisted-schema aliases second, and both tables already exist
        # and are already authoritative for their own surface.
        _aliased = try_parse_column_type(str(raw_name).upper())
        if _aliased is not None:
            return _aliased
        raise

    return _column_type_for(normalized, params)


def _column_type_for(normalized: str, params) -> "ColumnType":
    """The ColumnType a normalised type name plus its parenthesised `params` names —
    shared by declared column types and typed NULL casts, so both read a name alike."""
    from opteryx.types.logical_type import TIMESTAMP as _CT_TIMESTAMP_F
    from opteryx.types.logical_type import parse_column_type

    # TIMESTAMP[unit] — the unit is part of the type, not a parameter of it.
    _units = _timestamp_unit_forms()
    if normalized in _units:
        return _CT_TIMESTAMP_F(_units[normalized])
    if normalized == "_TIMESTAMP_DAYS":
        raise UnsupportedSyntaxError(
            "TIMESTAMP[d] cannot be a declared column type — there is no day "
            "resolution to store it at. Declare DATE, or TIMESTAMP[s]."
        )

    # Parameterized forms. `_extract_data_type` puts the parenthesised arguments
    # in `params` (the same channel the cast path reads), and parse_column_type
    # already understands the canonical string spelling of each — so rebuild that
    # spelling rather than growing a third construction path.
    if normalized == "DECIMAL":
        if len(params) != 2:
            # The DDL callers prefix the statement and the column name.
            raise _decimal_needs_precision_and_scale(params, lambda target: target)
        return parse_column_type(f"DECIMAL({int(params[0].value)}, {int(params[1].value)})")
    if normalized == "ARRAY":
        return parse_column_type(f"ARRAY<{_array_element_type(params)}>")

    return parse_column_type(normalized)


def _array_element_type(params):
    """The ARRAY<element> element type, read out of the cast's parameters channel.

    `_extract_data_type` flattens a dict-shaped AST data_type to its top-level key, so
    `ARRAY<VARCHAR>` would arrive as the bare name "ARRAY". The element type survives only
    because it is copied into the cast's parameters — the same channel
    DECIMAL's precision/scale use. This is the single place the fold path reads it back;
    the binder reads the same parameters for the runtime-CAST path.
    """
    from opteryx.types.logical_type import array_cast_element_type

    if not params or params[0].node_type != NodeType.LITERAL or params[0].value is None:
        raise UnsupportedSyntaxError(
            "**CAST** to ARRAY requires an element type, e.g. **CAST**(['a'] AS ARRAY<VARCHAR>)."
        )
    return array_cast_element_type(params[0].text())


def _cast_literal_value(literal_node, target_type: str, kind: str, alias, params=()):
    """Cast a literal value at compile time.

    `params` carries the TYPE's parenthesized arguments. Folding
    otherwise drops them, which for a parameterized target means folding to a constant
    that has lost its declared type — the reason NVARCHAR/DECIMAL are routed to the
    runtime CAST node instead.
    """
    from opteryx.expression.casts import parse_timestamp_value
    from opteryx.types.timestamps._datetime_conversion import (
        date_to_int64_days,
        timestamp_to_int64_us,
    )

    _node_cat = literal_node.type.category if literal_node.type is not None else None

    # NULL values stay NULL, but must carry the target type. An untyped NULL
    # literal loses the physical tag string kernels dispatch on: CAST(NULL AS
    # VARCHAR) folded to an untyped NULL is later materialised as a DRAKEN_NULL
    # vector (data==NULL, validity==NULL ⇒ all-valid) and read as a garbage
    # string arena by concat/LIKE, emitting non-null junk. Stamp the resolved
    # string-family ColumnType so the constant materialises as a typed null
    # string. DECIMAL and NVARCHAR reach here ONLY with a NULL source. NUMERIC targets are stamped too — see the branch below for why the
    # "kernels short-circuit on DRAKEN_NULL" reasoning did not hold for them.
    # A TYPED null (`CAST(CAST(NULL AS DATE) AS TIMESTAMP)`) is NULL too: casting it
    # yields NULL of the target type, never a value conversion of None.
    if _node_cat == LogicalCategory.NULL or literal_node.value is None:
        if target_type.replace("TRY_", "") == "VARCHAR":
            return Literal(value=None, type=_CT_VARCHAR, alias=alias, arena=literal_node.arena)
        if target_type.replace("TRY_", "") == "NVARCHAR":
            return Literal(value=None, type=_CT_NVARCHAR, alias=alias, arena=literal_node.arena)
        if target_type.replace("TRY_", "") == "ARRAY":
            # CAST(NULL AS ARRAY<E>) is NULL — but a *typed* NULL. The untyped NULL would
            # drop the declared element type, leaving a UNION arm or a projection with
            # nothing to recover ARRAY<E> from. The native kernel never sees this: it
            # takes VARIANT/VARCHAR sources only, so a NULL source has no runtime path
            # and folding is the only way the shape can run.
            from opteryx.types.logical_type import ARRAY as _CT_ARRAY_OF

            return Literal(
                value=None,
                type=_CT_ARRAY_OF(_array_element_type(params)),
                alias=alias,
                arena=literal_node.arena,
            )
        # Numeric targets: stamp the width. The untyped NULL was justified on the
        # grounds that "numeric kernels short-circuit on the DRAKEN_NULL tag" —
        # the ARITHMETIC kernels do not. `10 / CAST(NULL AS FLOAT)` reached the
        # binary op as INT64 / DRAKEN_NULL and died with "cross-type vector
        # arithmetic not supported", and `id + CAST(NULL AS INTEGER)` was refused
        # at the compiler gate for the same reason. A typed null constant is a
        # normal operand of its own type, so both become ordinary promotions.
        #
        # BOOLEAN is stamped for the same reason, and more sharply: BOOLEAN is where
        # a CONDITION comes from, and every path that consumes one type-checks it
        # rather than short-circuiting. `CAST(NULL AS BOOLEAN)` as a sort key was
        # refused ("ORDER BY on *null* (type `NULL`)"), as an IIF or FILTER
        # condition it was refused ("IIF arg1 (NULL): expected BOOLEAN"), as a CASE
        # condition it raised a raw Cython `TypeError: Argument 'bv' has incorrect
        # type`, `MAX(CAST(NULL AS BOOLEAN))` was refused over "type `NULL`", and
        # `CAST(NULL AS BOOLEAN) = TRUE` DECLARED NULL for a comparison that returns
        # BOOLEAN. Every one of those works for a BOOLEAN COLUMN, which is the test
        # of whether a typed null is behaving like its type.
        #
        # Consequence, and intended: `CONCAT(CAST(NULL AS BOOLEAN), 'x')` now fails
        # like `CONCAT(b_value, 'x')` already does ("expected VARCHAR") instead of
        # quietly returning VARCHAR nulls. The untyped null was passing a
        # type-invalid query, not supporting one.
        #
        # Pairs with the BOOL arm in `_materialise_constant_literal`
        # (compiled_expression.pyx): without it the stamp here would be undone at
        # materialization, which is where every BOOL null became DRAKEN_NULL again.
        #
        # DECIMAL, DATE/TIMESTAMP/TIME, VARBINARY, UUID, IPV4 and INTERVAL pass the
        # same test: `AVG(CAST(NULL AS DECIMAL(12,3)))`, `MAX(CAST(NULL AS UUID))`,
        # `LENGTH(CAST(NULL AS VARBINARY))` and `CAST(NULL AS IPV4) <<= '10.0.0.0/8'`
        # were refused while the column forms run. Every target is stamped; the
        # descriptor (precision/scale, unit, IPV4) is in the ColumnType, which
        # `_materialise_constant_literal` reads.
        _null_ct = _column_type_for(target_type.replace("TRY_", ""), params)
        return Literal(value=None, type=_null_ct, alias=alias, arena=literal_node.arena)

    # Strip TRY_ prefix for type lookup
    base_type = target_type.replace("TRY_", "")

    if base_type == "ARRAY":
        # CAST(<array literal> AS ARRAY<E>): folded because the
        # native kernel reads its elements from the column owner's CHILD vector, which
        # only a real column has. An array literal has no child, so the kernel cannot see
        # its own input; it does not refuse, it silently returns empty arrays. Folding is
        # not an optimization here; it is the only way this shape can run. `cast()` routes
        # every other literal source (VARCHAR holding JSON text) to the native kernel.
        #
        # This is a RETYPE, not a conversion. The declared element type must already match
        # the literal's own, because the native kernel's rule 3 — an element type mismatch
        # fails, never implicit stringification, never implicit parsing, never truncation —
        # has to hold identically here, or the folded and native paths would answer the
        # same question two different ways. Rule 4 likewise: plain `::` raises, TRY_ nulls.
        from opteryx.types.logical_type import ARRAY as _CT_ARRAY_OF

        _element_ct = _array_element_type(params)
        _vals = literal_node.value
        if not isinstance(_vals, (list, tuple)):
            raise UnsupportedSyntaxError("**CAST** to ARRAY expects an array literal.")
        _source_element = literal_node.type.element if literal_node.type is not None else None
        if _source_element != _element_ct:
            if target_type.startswith("TRY_"):
                return Literal(
                    value=None, type=_CT_ARRAY_OF(_element_ct), alias=alias, 
                arena=literal_node.arena)
            raise UnsupportedSyntaxError(
                f"**CAST** ARRAY<{_source_element}> → ARRAY<{_element_ct}>: element does not match "
                "the declared element type. An array literal is retyped, never converted "
                "element-by-element — cast the elements at the source, or use **TRY_CAST**."
            )
        return Literal(
            value=tuple(_vals), type=_CT_ARRAY_OF(_element_ct), alias=alias, 
        arena=literal_node.arena)

    # A cast to or from TIME answers exactly as the column does: a pair with no
    # column kernel is refused with the column's message, never parsed from the raw
    # integer (which gave "Cannot parse 1767288600000000 as time"). String sources
    # and the VARCHAR target fall through to the parsing/formatting below.
    if _node_cat == LogicalCategory.TIME or base_type == "TIME":
        from opteryx.expression.casts import _c_native_cast

        _src_phys = literal_node.type.physical.name
        if _node_cat == LogicalCategory.TIME and base_type == "TIME":
            return Literal(type=_CT_TIME(), value=literal_node.value, alias=alias, arena=literal_node.arena)
        if _c_native_cast(_src_phys, base_type) is None:
            raise NotSupportedError(f"CAST {_src_phys} → {base_type} is not supported")
        if _node_cat == LogicalCategory.TIMESTAMP:
            # The time of day in UTC, as draken_cast_timestamp_to_time64 computes it.
            _logical = literal_node.type.logical
            _tps = {
                TimestampUnit.SECONDS: 1,
                TimestampUnit.MILLISECONDS: 1_000,
                TimestampUnit.MICROSECONDS: 1_000_000,
                TimestampUnit.NANOSECONDS: 1_000_000_000,
            }[_logical.unit]
            _of_day = int(literal_node.value) % (_tps * 86_400)
            _micros = _of_day // (_tps // 1_000_000) if _tps >= 1_000_000 else _of_day * (1_000_000 // _tps)
            return Literal(type=_CT_TIME(), value=_micros, alias=alias, arena=literal_node.arena)
        if _node_cat == LogicalCategory.TIME and base_type in ("INTEGER", "BIGINT", "INT64"):
            return Literal(type=_CT_INT64, value=int(literal_node.value), alias=alias, arena=literal_node.arena)

    # Extract unit from internal temporal type forms
    unit = None
    if base_type == "_TIMESTAMP_NS":
        unit = "ns"
        base_type = "TIMESTAMP"
    elif base_type == "_TIMESTAMP_MS":
        unit = "ms"
        base_type = "TIMESTAMP"
    elif base_type == "_TIMESTAMP_S":
        unit = "s"
        base_type = "TIMESTAMP"
    elif base_type == "_TIMESTAMP_US":
        unit = "us"
        base_type = "TIMESTAMP"
    elif base_type == "_TIMESTAMP_DAYS":
        unit = "days"
        base_type = "TIMESTAMP"

    # Special case: VARBINARY maps to BLOB in Sql types
    if base_type == "VARBINARY":
        sql_type = _CT_VARBINARY
    elif base_type == "DATE" and _node_cat in (LogicalCategory.INTEGER, LogicalCategory.DATE):
        # An integer DATE literal is days-since-epoch — the same reading the column
        # kernel (draken_cast_integer_to_date32 / _uint_to_date32) uses, so the
        # folded and the executed form of CAST(<int> AS DATE) cannot disagree.
        # A day count with no representable date raises out of timedelta; this
        # branch returns BEFORE the try/except at the end of the function that
        # applies the two cast dispositions, so it has to apply them itself —
        # otherwise a plain CAST surfaced a bare OverflowError instead of the
        # SqlError every other target gives, and TRY_CAST raised instead of
        # yielding the NULL that is its entire contract.
        try:
            value = date_to_int64_days(
                _EPOCH_DATE + datetime.timedelta(days=int(literal_node.value))
            )
        except Exception as e:
            if kind in {"TryCast", "SafeCast"}:
                return Literal(value=None, type=_CT_NULL, alias=alias, arena=literal_node.arena)
            raise SqlError(
                f"Error casting value '{literal_node.value}' to type '{base_type}': {e}"
            )
        return Literal(type=_CT_DATE, value=value, alias=alias, arena=literal_node.arena)
    elif base_type == "DATE" and _node_cat == LogicalCategory.TIMESTAMP:
        # TIMESTAMP → DATE: truncate the time component, the same floor-divide by
        # the source unit's ticks-per-day that draken_cast_timestamp_to_date32
        # (draken/ops/kernels/cast_temporal.cpp) performs on a column. Without
        # this the literal fell through to the generic parser below, which was
        # handed the raw epoch tick count and rejected it — `CAST('2020-01-01
        # 00:00:00'::TIMESTAMP AS DATE)` raised "Cannot parse 1577836800000000
        # as date" while the identical cast on a COLUMN ran. Floor, not integer
        # division: a pre-epoch timestamp must truncate toward -inf so the two
        # forms agree there too.
        _ticks_per_day = {
            TimestampUnit.SECONDS: 86_400,
            TimestampUnit.MILLISECONDS: 86_400_000,
            TimestampUnit.MICROSECONDS: 86_400_000_000,
            TimestampUnit.NANOSECONDS: 86_400_000_000_000,
        }
        _logical = literal_node.type.logical if literal_node.type is not None else None
        _unit = _logical.unit if _logical is not None else TimestampUnit.MICROSECONDS
        return Literal(
            type=_CT_DATE,
            value=int(literal_node.value) // _ticks_per_day[_unit],
            alias=alias,
            arena=literal_node.arena,
        )
    elif base_type == "TIMESTAMP" and _node_cat == LogicalCategory.TIMESTAMP:
        # Already an instant: as on a column, a [unit] says how to read a bare number.
        return Literal(
            type=literal_node.type, value=literal_node.value, alias=alias, arena=literal_node.arena
        )
    # Special case: INTEGER to TIMESTAMP conversion
    elif base_type == "TIMESTAMP" and (
        _node_cat in (LogicalCategory.INTEGER, LogicalCategory.DATE)
        or isinstance(literal_node.value, int)
    ):
        # Require explicit unit for INTEGER to TIMESTAMP conversion
        if _node_cat == LogicalCategory.INTEGER and unit is None:
            raise UnsupportedSyntaxError(
                "Ambiguous cast: INTEGER → TIMESTAMP requires a unit. "
                "Use `expr::TIMESTAMP[ms]`, `expr::TIMESTAMP[s]`, or `expr::TIMESTAMP[us]`."
            )

        int_value = int(literal_node.value)
        # A DATE is a count of days whatever the unit.
        if unit and _node_cat != LogicalCategory.DATE:
            value = timestamp_to_int64_us(parse_timestamp_value(int_value, unit=unit))
        else:
            value = timestamp_to_int64_us(
                (_EPOCH_DT + datetime.timedelta(days=int_value)).replace(tzinfo=None)
            )
        return Literal(type=_CT_TIMESTAMP(), value=value, alias=alias, arena=literal_node.arena)
    else:
        from opteryx.types.logical_type import parse_column_type

        sql_type = parse_column_type(base_type)  # ColumnType

    # Temporal → VARCHAR: format as ISO string rather than calling str() on the raw int.
    # VARBINARY, not BLOB: the surface spelling BLOB was removed with the
    # canonical-only ruling, so the normalized name that arrives here is
    # VARBINARY. Gating on the dead spelling skipped this whole rendering block —
    # CAST(ip AS VARBINARY) on a literal folded to b'3232235777' where the column
    # kernel yields b'192.168.1.1'.
    if base_type in ("VARCHAR", "VARBINARY"):
        # IPV4 → string family renders dotted-decimal, matching the column path's
        # draken_cast_ipv4_to_string. The DESCRIPTOR is the discriminant, never the
        # category: IPv4's category is deliberately INTEGER (so ordering, grouping
        # and joins run on the raw uint32), so left to fall through this folds to
        # str(uint32) — '3232235777' where a column yields '192.168.1.1'. That is
        # the literal value/type-tag divergence class of bug: a wrong row, not an
        # error.
        #
        # Rendering routes through draken.ipv4_format → draken::ipv4::format, the
        # SAME writer the kernel (and to_pylist, and the text writers) use, so a
        # folded literal and a scanned column cannot print an address differently.
        # The rendered text then goes through the same parser_for the generic path
        # below uses, so VARCHAR keeps the str and BLOB gets its UTF-8 bytes from
        # one rendering rule rather than two.
        #
        # Sits OUTSIDE the try block below: a NULL-valued IPv4 literal is not an
        # int and must fall through to the generic path (which yields NULL), and
        # TRY_/SAFE_ must not be able to turn a rendering into a NULL.
        _lit_lt = literal_node.type.logical if literal_node.type is not None else None
        if (
            _lit_lt is not None
            and _lit_lt.kind == LogicalKind.IPV4
            and isinstance(literal_node.value, int)
        ):
            from opteryx.types.scalars.value_parsing import parser_for

            return Literal(
                type=sql_type,
                value=native_literal_value(
                    parser_for(sql_type.category)(ipv4_format(literal_node.value)), sql_type
                ),
                alias=alias,
                arena=literal_node.arena,
            )
        if _node_cat == LogicalCategory.TIMESTAMP and isinstance(literal_node.value, int):
            from opteryx.expression.formatter import _format_timestamp_micros

            parsed_value = _format_timestamp_micros(literal_node.value)
            return Literal(
                type=sql_type,
                value=native_literal_value(parsed_value, sql_type),
                alias=alias,
                arena=literal_node.arena,
            )
        if _node_cat == LogicalCategory.DATE and isinstance(literal_node.value, int):
            from opteryx.expression.formatter import _format_date_days

            parsed_value = _format_date_days(literal_node.value)
            return Literal(
                type=sql_type,
                value=native_literal_value(parsed_value, sql_type),
                alias=alias,
                arena=literal_node.arena,
            )
        if _node_cat == LogicalCategory.TIME and type(literal_node.value) is int:
            # Matches draken_cast_time_to_string's fixed "HH:MM:SS.ffffff" format
            # (the runtime kernel) rather than Python's str(time), which omits
            # the fractional part when microsecond == 0. A TIME literal holds its
            # physical value, microseconds since midnight.
            seconds, microsecond = divmod(literal_node.value, 1_000_000)
            minutes, second = divmod(seconds, 60)
            hour, minute = divmod(minutes, 60)
            parsed_value = f"{hour:02d}:{minute:02d}:{second:02d}.{microsecond:06d}"
            return Literal(
                type=sql_type,
                value=native_literal_value(parsed_value, sql_type),
                alias=alias,
                arena=literal_node.arena,
            )
        if _node_cat == LogicalCategory.INTERVAL and isinstance(literal_node.value, tuple):
            from opteryx.expression.formatter import _format_interval_iso8601

            parsed_value = _format_interval_iso8601(literal_node.value)
            return Literal(
                type=sql_type,
                value=native_literal_value(parsed_value, sql_type),
                alias=alias,
                arena=literal_node.arena,
            )

    # Attempt to parse and cast the literal value
    try:
        from opteryx.types.scalars.value_parsing import parser_for

        # IPv4 is UINT32 refined by a LogicalKind.IPV4 descriptor, and its category
        # is deliberately INTEGER (ordering, grouping, joins and comparison all run
        # on the raw uint32). So the DESCRIPTOR, never the category, is the
        # discriminant here — parser_for(category) would hand '192.168.1.1' to
        # int(). Parsing routes through draken::ipv4::parse, the same strict parser
        # draken_cast_string_to_ipv4 runs on a column, so a folded literal and a
        # scanned column can never disagree about what '010.1' means.
        if (
            isinstance(sql_type, ColumnType)
            and sql_type.logical is not None
            and sql_type.logical.kind == LogicalKind.IPV4
            and type(literal_node.value) is bytes
        ):
            # Value AND type together: an int tagged VARCHAR, or dotted-decimal
            # text tagged IPV4, is the literal value/type-tag divergence that
            # silently produces wrong rows downstream.
            return Literal(
                type=sql_type,
                value=ipv4_parse(literal_node.text()),
                alias=alias,
                arena=literal_node.arena,
            )

        _sql_type_lc = sql_type.category if isinstance(sql_type, ColumnType) else sql_type
        # parser_for(), not parse_value(): parse_value() silently swallows parse
        # failures and returns the value unchanged (fine for its other callers,
        # which reconcile already-compatible literal branches) — but CAST on a
        # literal must fail loud on bad input, matching the runtime CAST path.
        # VARBINARY -> UUID is the RAW 16 bytes (ruling U6), never text: a binary
        # literal's bytes are not UTF-8 and must not go through .text().
        if (
            _sql_type_lc == LogicalCategory.UUID
            and type(literal_node.value) is bytes
            and isinstance(literal_node.type, ColumnType)
            and literal_node.type.category == LogicalCategory.VARBINARY
        ):
            if len(literal_node.value) != 16:
                raise ValueError(
                    f"got {len(literal_node.value)} bytes, expected exactly 16"
                )
            return Literal(
                type=sql_type,
                value=uuid.UUID(bytes=literal_node.value),
                alias=alias,
                arena=literal_node.arena,
            )
        # A string literal's value is parsed from its text.
        source_value = (
            literal_node.text() if type(literal_node.value) is bytes else literal_node.value
        )
        parsed_value = (
            None if source_value is None else parser_for(_sql_type_lc)(source_value)
        )
        if isinstance(parsed_value, datetime.datetime):
            parsed_value = timestamp_to_int64_us(parsed_value)
        elif isinstance(parsed_value, datetime.date):
            parsed_value = date_to_int64_days(parsed_value)
        # A literal that does not FIT the declared width is a failed cast, and it
        # has to be caught HERE: parsing `300` succeeds, so without this the value
        # sailed through typed INT8 and only blew up later inside the vector
        # constructor — as a bare OverflowError for plain CAST, and for TRY_CAST
        # as an error at all, when the whole point of TRY_CAST is a NULL. Raising
        # inside this try hands both dispositions to the handler below, which
        # already knows which one applies.
        _bounds = integer_bounds(sql_type)
        if _bounds is not None and isinstance(parsed_value, int) and not isinstance(
            parsed_value, bool
        ):
            if parsed_value < _bounds[0] or parsed_value > _bounds[1]:
                raise ValueError(
                    f"value {parsed_value} is out of range for {sql_type}"
                )
        return Literal(
            type=sql_type,
            value=native_literal_value(parsed_value, sql_type),
            alias=alias,
            arena=literal_node.arena,
        )
    except Exception as e:
        # For TRY_CAST/SAFE_CAST, return NULL on failure
        if kind in {"TryCast", "SafeCast"}:
            return Literal(type=_CT_NULL, alias=alias, arena=literal_node.arena)
        # For regular CAST, raise an error
        # errors="replace": a VARBINARY literal's bytes need not be UTF-8, and the
        # message must not itself fail while reporting the cast failure.
        shown = (
            literal_node.value.decode("utf-8", errors="replace")
            if type(literal_node.value) is bytes
            else literal_node.value
        )
        raise SqlError(f"Error casting value '{shown}' to type '{base_type}': {e}")


def ceiling(value, alias: Optional[List[str]] = None, key=None, *, plan_context):
    data_value = build(value["expr"], plan_context=plan_context)
    scale = build(value["field"]["Scale"], plan_context=plan_context) if "Scale" in value["field"] else literal_number([0], plan_context=plan_context)
    return Function(value="CEILING", parameters=[data_value, scale], alias=alias, arena=plan_context.expressions)


def compound_identifier(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    column = LogicalColumn(
        node_type=NodeType.IDENTIFIER,  # column type
        alias=alias,  # type: ignore
        source_column=branch[-1]["value"],  # the source column
        source=".".join(p["value"] for p in branch[:-1]),  # the source relation
        # The whole dotted name, `t.col` and not just `col` - an error about it names
        # the qualified form, so that is what the caret should cover.
        span=_span_of(branch[0], branch[-1]),
        arena=plan_context.expressions,
    )
    alias_name = alias[0] if isinstance(alias, list) and alias else alias
    if alias_name:
        column.query_column = alias_name
    else:
        qualifier = column.source
        column.query_column = (
            f"{qualifier}.{column.source_column}" if qualifier else column.source_column
        )
    return column


def expression_with_alias(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    """an alias"""
    return build(branch["expr"], alias=branch["alias"]["value"], plan_context=plan_context)


def scalar_subquery(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    """
    Scalar subquery used as an expression value, e.g.:
        WHERE col = (SELECT MAX(x) FROM T WHERE T.k = outer.k)

    The inner plan is embedded as a NodeType.SUBQUERY expression node. It stays
    a subquery through the plan rewriter and is bound in place (binder's
    bind_correlated_subquery); DecorrelateSubqueryStrategy in the OPTIMIZER then
    removes it, using the binder's resolution of each name to tell a correlated
    reference from a local one.
    """
    from opteryx.planner.logical_planner.logical_planner import plan_query

    subquery_plan = plan_query(branch, plan_context=plan_context)
    exit_node = subquery_plan.exit_point()
    subquery_plan.remove_node(exit_node, heal=True)

    return Subquery(value=subquery_plan, alias=alias, arena=plan_context.expressions)


def exists(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    from opteryx.planner.logical_planner.logical_planner import plan_query

    ast = {"Query": branch["subquery"]}
    subquery_plan = plan_query(ast, plan_context=plan_context)
    exit_node = subquery_plan.exit_point()
    subquery_plan.remove_node(exit_node, heal=True)

    sub_query = Subquery(value=subquery_plan, arena=plan_context.expressions)
    node = UnaryOperator(value="Exists", alias=alias, arena=plan_context.expressions)
    node.parameters = [sub_query]
    node.negated = branch["negated"]
    return node


class GroupingConstruct:
    """One `GROUP BY` grouping construct — `ROLLUP (...)`, `CUBE (...)`, `GROUPING SETS (...)`.

    NOT an expression, and deliberately not a `Node`: it is a clause construct that
    describes WHICH SETS of keys to group by, and it only ever appears as a member of
    the GROUP BY list. `expand_grouping_elements` in the logical planner is its one
    consumer, which turns it into the flat key list plus the grouping-set index tuples
    the aggregate carries. Anything else that receives one has a bug — every other
    consumer of a GROUP BY member expects an expression and will fail on the attribute
    access, loudly, at the point of the mistake.

    `elements` is a list of grouping ELEMENTS, each itself a list of expressions, which
    is the shape sqlparser produces (`Vec<Vec<Expr>>`). The nesting is load-bearing:
    `ROLLUP((a, b), c)` has two elements, the first a composite of two columns, and
    rolls up to `(a,b,c)`, `(a,b)`, `()` — three sets, not four.
    """

    __slots__ = ("kind", "elements")

    def __init__(self, kind: str, elements: List[List]):
        self.kind = kind
        self.elements = elements

    def grouping_sets(self) -> List[List]:
        """The ordered list of grouping sets this construct denotes, each a list of
        expressions. Coarsest-last, matching the standard's presentation order."""
        if self.kind == "ROLLUP":
            # (e1..en), (e1..en-1), ..., (e1), ()
            return [
                [expr for element in self.elements[:depth] for expr in element]
                for depth in range(len(self.elements), -1, -1)
            ]
        raise SqlError(f"Unhandled grouping construct `{self.kind}`")


def rollup(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    return GroupingConstruct("ROLLUP", [[build(part, plan_context=plan_context) for part in element] for element in branch])


def unsupported_grouping_construct(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    """`CUBE` and `GROUPING SETS` parse — they are in the same family as `ROLLUP` and the
    dialect enables the whole production — but nothing lowers them yet. Refuse them here,
    named, rather than let a half-understood construct reach the aggregate: the internal
    representation (an explicit list of grouping sets) already accommodates both, so this
    is a lowering gap, not a design one."""
    spelling = {"Cube": "CUBE", "GroupingSets": "GROUPING SETS"}[key]
    raise UnsupportedSyntaxError(
        f"**{spelling}** is not implemented. **ROLLUP** is the supported "
        f"**GROUP BY** grouping construct."
    )


def expressions(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    return [build(part, plan_context=plan_context) for part in branch]


def extract(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    # EXTRACT(part FROM timestamp)
    datepart_value = branch["field"]
    if isinstance(datepart_value, dict):
        datepart_value = list(datepart_value)[0]
    datepart = Literal(
        type=_CT_VARCHAR, value=datepart_value.encode("utf-8"), arena=plan_context.expressions
    )
    identifier = build(branch["expr"], plan_context=plan_context)

    # EXTRACT(EPOCH FROM x) -> UNIXTIME(x). `epoch` is not one of the part ids
    # draken_date_part implements, so an EXTRACT node carrying it is refused at
    # bytecode-build time as "outside the c-native kernel set" - but UNIXTIME is
    # the same value (whole epoch SECONDS) and IS native.
    #
    # Normalised HERE, before binding, and not in the optimizer's function
    # rewriter: that pass reaches a Project/Aggregate expression's own root, and
    # never descends into a function's or an aggregate's parameters, so
    # `MAX(EXTRACT(EPOCH FROM ts))` and `ABS(EXTRACT(EPOCH FROM ts))` would still
    # be refused, as would an ORDER BY expression that is not also projected.
    if _literal_word(datepart) == "EPOCH":
        return Function(
            value="UNIXTIME",
            parameters=[identifier],
            alias=alias,
            arena=plan_context.expressions,
        )

    return Function(
        value="EXTRACT",
        parameters=[datepart, identifier],
        alias=alias,
        arena=plan_context.expressions,
    )


def floor(value, alias: Optional[List[str]] = None, key=None, *, plan_context):
    data_value = build(value["expr"], plan_context=plan_context)
    scale = build(value["field"]["Scale"], plan_context=plan_context) if "Scale" in value["field"] else literal_number([0], plan_context=plan_context)
    return Function(value="FLOOR", parameters=[data_value, scale], alias=alias, arena=plan_context.expressions)


def _validate_window_int_literal(func: str, node, role: str, minimum: int) -> None:
    """A window function's constant integer parameter — LAG/LEAD's row offset,
    NTILE's bucket count, NTH_VALUE's position.

    All three must be known BEFORE any row is read: the offset picks a row, and the
    bucket count and the position are resolved against the partition, so neither can
    vary per row. A column reference here is refused rather than being evaluated on
    some arbitrary row.

    `minimum` is the only thing that differs between them — LAG/LEAD accept 0 (the
    current row), while a bucket count or a 1-based position of 0 has no meaning.
    """
    if (
        node.node_type != NodeType.LITERAL
        or isinstance(node.value, bool)
        or not isinstance(node.value, int)
        or node.value < minimum
    ):
        bound = "non-negative integer literal" if minimum == 0 else (
            f"integer literal of {minimum} or more"
        )
        raise UnsupportedSyntaxError(f"{func}()'s {role} must be a {bound}.")


def _ordered_set_aggregate(
    func,
    args,
    branch,
    alias,
    name_span,
    *,
    duplicate_treatment,
    null_treatment,
    order_by,
    limit,
    inline_filter,
    plan_context,
):
    """`PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY expr [ASC|DESC])`.

    Lowered to the shape the rest of the planner already reads for a percentile:
    parameters `[expr, p]` - the operand first, as every aggregate carries it, then
    the fraction, as `APPROX_PERCENTILE(expr, p)` carries it - with the direction on
    `order`, the field the dedup key (logical_planner_rewriter._aggregate_key) and
    the column name (format_expression) already read. The operand is the same node
    in both places. The physical compiler lowers it to the exact-quantile aggregate
    MEDIAN uses.
    """
    if func == "PERCENTILE_DISC":
        # Not an oversight: the discrete form must return a value of the INPUT type,
        # and the exact-quantile buffer holds doubles, which cannot carry a 64-bit
        # integer above 2^53 exactly. It needs its own typed buffer.
        raise UnsupportedSyntaxError(
            compose(
                f"{md_syntax('PERCENTILE_DISC')} is not supported",
                f"{md_syntax('PERCENTILE_CONT')} computes the exact, interpolated percentile, "
                f"for example {md_code('PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY column)')}",
            )
        )
    if func not in ORDERED_SET_AGGREGATES:
        raise UnsupportedSyntaxError(
            compose(
                f"{md_syntax('WITHIN GROUP (ORDER BY ...)')} is only meaningful for an ordered-set "
                f"aggregate such as {md_syntax('PERCENTILE_CONT')}, and {func} is not one",
                f"Remove the {md_syntax('WITHIN GROUP')} clause",
            )
        )
    within_group = branch.get("within_group") or []
    example = md_code(f"{func}(0.5) WITHIN GROUP (ORDER BY column)")
    if not within_group:
        raise UnsupportedSyntaxError(
            f"{md_syntax(func)} takes the values it ranks from **WITHIN GROUP (ORDER BY ...)**, "
            f"and its only argument is the fraction: {example}."
        )
    if len(within_group) != 1:
        raise UnsupportedSyntaxError(
            f"{md_syntax(func)} ranks exactly one expression: **WITHIN GROUP (ORDER BY ...)** "
            f"takes a single item, as in {example}."
        )
    # Each of these shapes the input of an ordinary aggregate; none has a meaning
    # here that we implement, so each is refused rather than dropped.
    modifiers = [
        spelling
        for spelling, present in (
            ("DISTINCT", duplicate_treatment is not None),
            ("ORDER BY inside the arguments", bool(order_by)),
            ("LIMIT", limit is not None),
            ("IGNORE/RESPECT NULLS", null_treatment is not None or branch.get("null_treatment") is not None),
            ("WHERE inside the arguments", inline_filter is not None),
            ("FILTER (WHERE ...)", branch.get("filter") is not None),
            ("OVER (...)", branch.get("over") is not None),
        )
        if present
    ]
    if modifiers:
        raise UnsupportedSyntaxError(
            compose(
                f"**{' / '.join(modifiers)}** is not supported with {md_syntax(func)}",
                f"Filter rows in the query's **WHERE** clause instead, and write the aggregate as {example}",
            )
        )
    if len(args) != 1:
        raise UnsupportedSyntaxError(
            f"{md_syntax(func)} takes exactly one argument, the fraction to find: {example}."
        )
    fraction = args[0]
    if (
        fraction.node_type != NodeType.LITERAL
        or fraction.value is None
        or fraction.type.category not in (LogicalCategory.INTEGER, LogicalCategory.FLOAT)
        or not 0.0 <= float(fraction.value) <= 1.0
    ):
        raise UnsupportedSyntaxError(
            f"{md_syntax(func)}'s fraction must be a numeric literal between 0 and 1, as in {example}."
        )
    item = within_group[0]
    if item.get("with_fill") is not None:
        raise UnsupportedSyntaxError(f"**WITH FILL** is not supported in {func}'s **WITHIN GROUP (ORDER BY ...)**.")
    refuse_non_default_nulls(item["options"], f"{func}'s **WITHIN GROUP (ORDER BY ...)**")
    ascending = sort_is_ascending(item["options"])
    operand = build(item["expr"], plan_context=plan_context)
    node = Aggregator(
        value=func,
        parameters=[operand, fraction],
        alias=alias,
        order=[(operand, ascending)],
        span=name_span,
        arena=plan_context.expressions,
    )
    node.qualified_name = format_expression(node)
    return node


def function(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    func = ".".join(build(p, plan_context=plan_context).value for p in branch["name"]).upper()
    # `func` is rewritten below for some spellings; refusals name what was written.
    written_name = func
    # The whole dotted name, first part to last - that is what the error names.
    name_span = _span_of(branch["name"][0].get("Identifier", {}), branch["name"][-1].get("Identifier", {}))

    order_by = None
    limit = None
    duplicate_treatment = None
    null_treatment = None
    inline_filter = None
    args = []

    if branch["args"] != "None":
        args = [build(a, plan_context=plan_context) for a in branch["args"]["List"]["args"]]

        for clause in branch["args"]["List"]["clauses"]:
            if "OrderBy" in clause:
                for item in clause["OrderBy"]:
                    refuse_non_default_nulls(item["options"], "an aggregate's **ORDER BY**")
                order_by = [
                    (
                        build(item["expr"], plan_context=plan_context),
                        sort_is_ascending(item["options"]),
                    )
                    for item in clause["OrderBy"]
                ]
            elif "Limit" in clause:
                limit = build(clause["Limit"], plan_context=plan_context).value
            elif "Where" in clause:
                # AGG(expr WHERE cond) - the inline aggregate filter, and the ONLY
                # spelling of it we accept (the standard `FILTER (WHERE ...)` form
                # is refused below). It is put on the same `filter_condition`
                # channel the FILTER clause used to arrive on, unbuilt, so there is
                # exactly one representation from here down: the per-function
                # refusals and the IIF lowering both read this one variable.
                inline_filter = clause["Where"]
            else:
                # sqlparser carries every in-argument clause here - WHERE, SEPARATOR,
                # ON OVERFLOW, HAVING, the JSON clauses. Dropping one we do not read
                # answers a question nobody asked: `SUM(x WHERE y)` silently became
                # `SUM(x)`. Anything unrecognised is refused, not ignored.
                clause_name = sorted(clause)[0] if isinstance(clause, dict) else clause
                raise UnsupportedSyntaxError(
                    f"{func}() has a {md_code(clause_name)} clause in its arguments which is not supported."
                )

        duplicate_treatment = branch["args"]["List"].get("duplicate_treatment")
        null_treatment = branch["args"].get("null_treatment")

    # WITHIN GROUP (ORDER BY ...) is the ordered-set aggregates' input. Before the
    # FILTER refusal below, whose corrective spelling would put the condition among
    # the fraction's arguments. Anything else carrying the clause is refused there:
    # it used to be dropped without a word, so `SUM(x) WITHIN GROUP (ORDER BY y)`
    # answered SUM(x).
    if branch.get("within_group") or func in ORDERED_SET_AGGREGATES or func == "PERCENTILE_DISC":
        return _ordered_set_aggregate(
            func,
            args,
            branch,
            alias,
            name_span,
            duplicate_treatment=duplicate_treatment,
            null_treatment=null_treatment,
            order_by=order_by,
            limit=limit,
            inline_filter=inline_filter,
            plan_context=plan_context,
        )

    # `AGG(expr) FILTER (WHERE cond)` is REFUSED; `AGG(expr WHERE cond)` is the
    # spelling we accept. The two mean the same thing, and carrying both would
    # leave two representations of one feature - so the standard form is named
    # and redirected rather than supported in parallel.
    #
    # The dialect deliberately KEEPS `supports_filter_during_aggregation`
    # (src/opteryx_dialect.rs). Turning it off would stop sqlparser recognising
    # the clause at all, and `FILTER` would come back as a raw parse error or,
    # worse, be taken as a column alias. It has to keep parsing for us to be able
    # to refuse it here with the right syntax in hand.
    if branch.get("filter") is not None:
        if inline_filter is not None:
            # Both channels at once. The advice cannot be "write it inline" - it
            # ALREADY is inline - so this says which of the two to delete rather
            # than rendering a spelling that would quietly drop one of them.
            raise UnsupportedSyntaxError(
                compose(
                    f"{func}() has a filter in its arguments AND a "
                    f"{md_syntax('FILTER (WHERE ...)')} clause",
                    f"Remove the {md_syntax('FILTER')} clause and combine both "
                    f"conditions into the one inside the arguments with "
                    f"{md_code('AND')}",
                )
            )
        built_filter = build(branch["filter"], plan_context=plan_context)
        # With no arguments to put it among, there is no concrete spelling to
        # offer - name the shape instead of rendering `SUM( WHERE ...)`.
        corrected = (
            _inline_filter_spelling(func, args, duplicate_treatment, built_filter)
            if args
            else f"{func}(expr WHERE {format_expression(built_filter)})"
        )
        raise UnsupportedSyntaxError(
            compose(
                f"{md_syntax('FILTER (WHERE ...)')} is not supported",
                f"Write the condition inside the aggregate's arguments instead, as "
                f"{md_code(corrected)}",
            )
        )

    filter_condition = inline_filter
    if filter_condition is not None:
        filter_condition = build(filter_condition, plan_context=plan_context)

    # EXTRACT('epoch', x) -> UNIXTIME(x). EXTRACT is a registered function, so it
    # is also reachable as an ordinary call that never passes through `extract()`
    # above; the same normalisation has to happen on both spellings or the two
    # disagree about what EXTRACT accepts.
    if func == "EXTRACT" and len(args) == 2 and _literal_word(args[0]) == "EPOCH":
        func = "UNIXTIME"
        args = [args[1]]

    # DATE_TRUNC(unit, value) → TRUNC(value, unit).
    #
    # DATE_TRUNC is the spelling Postgres/Snowflake/DuckDB/Redshift/Spark users
    # reach for, and the capability already exists as TRUNC's temporal overloads
    # — the ONLY difference is argument order. It is normalised to TRUNC HERE,
    # before binding, rather than registered as a function in its own right, so
    # that every downstream arm keyed on `value == "TRUNC"` (the comparison →
    # range rewrite in predicate_rewriter, and the scan-level pruning guards in
    # predicate_pushdown) applies to it unchanged. A separate registration would
    # bind and execute, but would silently lose that pruning.
    #
    # The order is FIXED as (unit, value); it is not sniffed from the arguments.
    # BigQuery spells the same function the other way round (DATE_TRUNC(value,
    # unit)), so the swapped form is named and refused rather than guessed at —
    # guessing would make argument order depend on which operand happened to be
    # a literal.
    if func in ("DATE_TRUNC", "DATETRUNC"):
        if len(args) != 2:
            raise UnsupportedSyntaxError(
                f"{md_syntax(func)} takes exactly two arguments: "
                f"{md_code(func + '(unit, value)')}."
            )
        unit_node, value_node = args
        if not _is_string_literal(unit_node) and _is_string_literal(value_node):
            raise UnsupportedSyntaxError(
                compose(
                    f"{md_syntax(func)} takes the unit FIRST, as "
                    f"{md_code(func + '(unit, value)')}",
                    f"Swap the arguments, or write the value-first spelling as "
                    f"{md_code('TRUNC(value, unit)')}",
                )
            )
        func = "TRUNC"
        args = [value_node, unit_node]

    if func == "BM25":
        if (
            len(args) != 2
            or args[0].node_type != NodeType.IDENTIFIER
            or args[1].node_type != NodeType.LITERAL
            or type(args[1].value) is not bytes
        ):
            raise UnsupportedSyntaxError(
                "BM25 takes a column and the words to rank it by, as a string: "
                "`BM25(column, 'words')`."
            )
        plan_context.ranks_text = True

    if func == "MATCH_AGAINST" or func.startswith("_"):
        raise UnsupportedSyntaxError(f"`{func}` is internal. Use documented SQL syntax instead.")

    if func in WINDOW_FUNCTIONS:
        # Window functions. Parsed as AGGREGATOR so the window-function detection
        # in the logical planner picks them up; they are only valid with an
        # OVER (...) clause (enforced there).
        node_type = NodeType.AGGREGATOR
        if filter_condition is not None:
            raise UnsupportedSyntaxError(
                f"Filters are not supported with window function '{func}'. Filter in a subquery first, then apply the window to its result."
            )
        if func in GATHERED_FUNCTIONS:
            # The functions whose output is a VALUE read from another row:
            #   LAG(expr[, offset]) / LEAD(expr[, offset])
            #   FIRST_VALUE(expr) / LAST_VALUE(expr)
            #   NTH_VALUE(expr, n)
            # Null treatment is refused for all of them, never silently ignored:
            # IGNORE NULLS changes WHICH row is read, so accepting and dropping it
            # would be a wrong answer rather than a missing feature.
            if null_treatment is not None:
                raise UnsupportedSyntaxError(
                    f"**IGNORE NULLS** / **RESPECT NULLS** are not supported with {func}()."
                )
            if func in NAVIGATION_FUNCTIONS:
                if len(args) == 3:
                    raise UnsupportedSyntaxError(
                        f"{func}(expr, offset, default) — the 3-argument form is not supported. "
                        f"Wrap the result instead: `COALESCE({func}(expr, offset), default)`."
                    )
                if len(args) not in (1, 2):
                    raise UnsupportedSyntaxError(
                        f"{func}() takes 1 or 2 arguments: {func}(expr) or {func}(expr, offset)."
                    )
                if len(args) == 2:
                    _validate_window_int_literal(func, args[1], "offset", minimum=0)
            elif func == "NTH_VALUE":
                if len(args) != 2:
                    raise UnsupportedSyntaxError(
                        f"{func}() takes 2 arguments: {func}(expr, n) — the expression to read "
                        f"and the 1-based position within the partition."
                    )
                _validate_window_int_literal(func, args[1], "position", minimum=1)
            elif len(args) != 1:
                # FIRST_VALUE / LAST_VALUE
                raise UnsupportedSyntaxError(
                    f"{func}() takes exactly one argument: the expression to read."
                )
        elif func == "NTILE":
            # NTILE(buckets) — the argument is the bucket COUNT, not an expression
            # to evaluate per row, so it must be a constant known before any row is
            # read (the bucket sizes depend on it and on the partition size).
            if len(args) != 1:
                raise UnsupportedSyntaxError(
                    "NTILE() takes exactly one argument: the number of buckets to "
                    "divide each partition into, for example `NTILE(10)`."
                )
            _validate_window_int_literal(func, args[0], "bucket count", minimum=1)
        elif args:
            raise UnsupportedSyntaxError(
                f"{func}() takes no arguments — the window's **ORDER BY** is its input."
            )
    elif func == "GROUPING":
        # GROUPING(col) — GROUP BY ROLLUP's companion: 1 when `col` was rolled up
        # (NULL) to produce this row's subtotal, 0 when it is a real per-group
        # value. Parsed as AGGREGATOR, the same way window functions are above, so
        # the aggregate-hoist sweep in the logical planner pulls it up to the
        # AggregateAndGroup node alongside SUM/COUNT/etc — that hoist is what lets
        # it appear in ORDER BY and a window's PARTITION BY, where it is otherwise
        # bound as an ordinary column reference. It is NOT in AGGREGATORS
        # (opteryx/operators/aggregate/helpers.py): it is not a per-group
        # reduction — its value is a lookup against the grouping set that produced
        # the row — so it is deliberately routed around `_parse_aggregates` /
        # `_AGG_FNS` in the physical compiler instead of through them. Requiring
        # ROLLUP/CUBE/GROUPING SETS in scope, and that the argument is one of this
        # query's GROUP BY keys, is validated at bind time
        # (opteryx/planner/binder/aggregate.py), once the GROUP BY keys are known.
        node_type = NodeType.AGGREGATOR
        if filter_condition is not None:
            raise UnsupportedSyntaxError("Filters are not supported with GROUPING().")
        if len(args) != 1:
            raise UnsupportedSyntaxError(
                "GROUPING() takes exactly one argument: the GROUP BY column to test."
            )
    elif func in HIGHER_ORDER_FUNCTIONS or _is_function(func):
        node_type = NodeType.FUNCTION
        if filter_condition is not None:
            raise UnsupportedSyntaxError("Filters are not supported with function calls. Move the condition into a **WHERE** clause.")
    elif is_aggregator(func):
        node_type = NodeType.AGGREGATOR
        if filter_condition is not None:
            if func not in _NULL_IGNORING_AGGREGATES:
                raise UnsupportedSyntaxError(
                    f"Filters are not supported with aggregate function '{func}', because it does "
                    f"not ignore NULL input and so cannot be expressed as a filtered argument. "
                    f"Move the condition into a **WHERE** clause, or filter the grouped result "
                    f"with **HAVING**."
                )
    else:  # pragma: no cover
        # Rewrite type-names used as cast functions: VARCHAR(x) → CAST(x AS VARCHAR)
        # The VALUE is what we tell the user to type, so it must be the CANONICAL
        # name — this advice is executed verbatim. It used to say `::DOUBLE`,
        # `::BLOB` and `::INTEGER`; the first two are no longer accepted at all,
        # which would have made the error message itself a dead end.
        _TYPE_CAST_NAMES = {
            "VARCHAR": "VARCHAR",
            "INT": "INT64",
            "INT64": "INT64",
            "INTEGER": "INT64",
            "DOUBLE": "FLOAT64",
            "TIMESTAMP": "TIMESTAMP",
            "DATE": "DATE",
            "BOOLEAN": "BOOL",
            "BLOB": "VARBINARY",
            "VARBINARY": "VARBINARY",
            "FLOAT": "FLOAT64",
            "TIME": "TIME",
        }
        if func in _TYPE_CAST_NAMES and len(args) == 1:
            raise UnsupportedSyntaxError(
                compose(
                    f"{md_syntax(func)} is a type name, not a function, so "
                    f"{md_code(f'{func}({args[0].value})')} is not a cast",
                    f"Write the cast as "
                    f"{md_code(f'{args[0].value}::{_TYPE_CAST_NAMES[func]}')}",
                )
            )
        raise _unknown_function(func, name_span)

    # Refused before the folds below: `NULLIF(x, y) OVER ()` returned early and
    # dropped the OVER without a word.
    if node_type == NodeType.FUNCTION and branch.get("over") not in (None, "None"):
        raise UnsupportedSyntaxError(
            f"**OVER** applies to aggregate and window functions, and {written_name} is neither. "
            "Put the **OVER** on the aggregate inside it, for example "
            "`COALESCE(SUM(x) OVER (...), 0)`."
        )

    # rewrite the DISTINCT spellings (COUNT_DISTINCT() -> COUNT(DISTINCT)) — the
    # map is DISTINCT_SPELLINGS, next to the aggregate registry it rewrites into,
    # because the catalog reads it too.
    if func in DISTINCT_SPELLINGS:
        func = DISTINCT_SPELLINGS[func]
        duplicate_treatment = "Distinct"

    # AGG(x) FILTER (WHERE p) -> AGG(IIF(p, x, NULL))
    #
    # FILTER keeps only the rows where `p` is TRUE, and every aggregate reaching
    # here IGNORES NULL input (_NULL_IGNORING_AGGREGATES, verified against the
    # engine rather than assumed), so substituting the argument is exact:
    # a row `p` rejects contributes NULL, which the aggregate then skips.
    #
    # IIF is the right lowering rather than a convenience. FILTER admits a row
    # only when `p` is TRUE — UNKNOWN excludes, exactly like FALSE — and
    # `vector_iif` already treats an UNKNOWN condition as false, so the two agree
    # on three-valued logic without a special case. Placed after the
    # COUNT_DISTINCT rewrite so `COUNT_DISTINCT(x WHERE ...)` and
    # `COUNT(DISTINCT x WHERE ...)` lower identically, and DISTINCT then
    # applies to the IIF, which is what the standard requires.
    #
    # Until this existed the condition was parsed, bound, attached to the node as
    # `condition` — and read by nothing, so `COUNT(* WHERE id > 6)`
    # silently answered COUNT(*).
    if filter_condition is not None:
        original_argument = args[0]
        filtered_source = original_argument
        if filtered_source.node_type == NodeType.WILDCARD:
            # COUNT(*) counts ROWS, so there is no argument to filter; count a
            # constant instead and let the NULL branch remove the rejected rows.
            filtered_source = Literal(type=_CT_INT64, value=1, arena=plan_context.expressions)
        args = [
            Function(
                value="IIF",
                parameters=[
                    filter_condition,
                    filtered_source,
                    Literal(type=_CT_NULL, value=None, arena=plan_context.expressions),
                ],
                arena=plan_context.expressions,
            )
        ]
        # Name the output column after what the caller WROTE. Without this the
        # lowering renames the result to `COUNT(IIF(...))`, which leaks an
        # internal rewrite into the caller's schema. Spelled out rather than taken
        # from `format_expression`, which renders an aggregate's FILTER clause as
        # if it were not there (see logical_planner_rewriter._aggregate_key).
        alias = alias or _inline_filter_spelling(
            func, [original_argument], duplicate_treatment, filter_condition
        )
        filter_condition = None

    # COALESCE(a) → a. The catalog declares COALESCE's minimum arity as 1 and the
    # binder accepted one argument, but draken_coalesce requires two and raised a
    # raw `ValueError: draken_coalesce: expected at least 2 arguments` at execution.
    # The first non-null of a single argument IS that argument, so the one-argument
    # form folds exactly — which makes the catalog's claim true rather than
    # retreating from it, and matches what Postgres and DuckDB accept.
    if func == "COALESCE" and len(args) == 1:
        folded = args[0].copy()
        # As in the NULLIF fold below: without an explicit alias the folded node
        # would name the output column after itself, silently renaming the result.
        folded.alias = alias or format_expression(
            Function(value="COALESCE", parameters=[args[0]], arena=plan_context.expressions)
        )
        return folded

    # NULLIF(a, b) → IIF(a = b, NULL, a). Lowered to a native comparison + IIF at
    # plan-build time so it never touches a Python kernel. `a` is shared between the
    # equality and the else-branch — the evaluator CSEs by node identity, matching
    # the existing CASE→IIF / CASE→IFNULL rewrites. The NULL literal carries type
    # NULL; vector_iif adopts `a`'s type for the result (incl. DECIMAL/TIMESTAMP).
    if func == "NULLIF":
        if len(args) != 2:
            raise SqlError("NULLIF expects exactly two arguments. Write `NULLIF(value, value_to_treat_as_null)`.")
        value_node, compare_node = args[0], args[1]

        # A NULL operand is folded away rather than lowered, because the lowering
        # cannot express it: `a = NULL` is UNKNOWN, and constant-folding that
        # comparison yields a NULL scalar, which is not the BOOLEAN vector
        # `vector_iif` requires — every literal NULLIF against a NULL died as
        # `draken_iif: condition must be BOOLEAN`. (A NULL *column* was fine: the
        # comparison there produces a real all-NULL BOOLEAN vector.)
        #
        # Both folds are exact, from NULLIF(a, b) == CASE WHEN a = b THEN NULL ELSE a END:
        #   - `a` NULL  -> both branches are NULL, so the answer is NULL.
        #   - `b` NULL  -> `a = NULL` is never TRUE, so the answer is always `a`.
        def _is_null_literal(operand) -> bool:
            return operand.node_type == NodeType.LITERAL and operand.value is None

        if _is_null_literal(value_node) or _is_null_literal(compare_node):
            # `value_node` answers both folds. When IT is the NULL, returning it
            # keeps its own type — a typed NULL (CAST(NULL AS VARCHAR)) must stay
            # VARCHAR, since nothing downstream could recover the type.
            folded = value_node.copy()
            # Without an explicit alias the folded node would name the output
            # column after itself ("name"), silently renaming the result of a
            # NULLIF. Carry the original spelling so folding stays invisible.
            folded.alias = alias or format_expression(
                Function(
                    value="NULLIF",
                    parameters=[value_node, compare_node],
                    arena=plan_context.expressions,
                )
            )
            return folded

        equality = Comparison(
            value="Eq", left=value_node, right=compare_node, 
        arena=plan_context.expressions)
        null_literal = Literal(type=_CT_NULL, value=None, arena=plan_context.expressions)
        node = Function(
            value="IIF",
            parameters=[equality, null_literal, value_node],
            alias=alias,
            arena=plan_context.expressions,
        )
        node.qualified_name = format_expression(node)
        return node

    # `span`: where the name was written. Constant folding resolves this node again
    # later (`_evaluate_timetravel_expression`) and can reject it there, by which
    # point the AST branch is long gone - so the position travels with the node.
    if node_type == NodeType.AGGREGATOR:
        node = Aggregator(
            value=func,
            parameters=args,
            alias=alias,
            duplicate_treatment=duplicate_treatment,
            null_treatment=null_treatment,
            order=order_by,
            limit=limit,
            span=name_span,
            arena=plan_context.expressions,
        )
    else:
        # DISTINCT / ORDER BY / LIMIT / IGNORE NULLS shape an aggregate's input; a
        # scalar function has none to shape. They were accepted here and silently
        # dropped — `UPPER(DISTINCT name)` answered UPPER(name).
        _clauses = [
            spelling
            for spelling, present in (
                ("DISTINCT", duplicate_treatment is not None),
                ("ORDER BY", bool(order_by)),
                ("LIMIT", limit is not None),
                ("IGNORE/RESPECT NULLS", null_treatment is not None),
            )
            if present
        ]
        if _clauses:
            raise UnsupportedSyntaxError(
                f"**{' / '.join(_clauses)}** inside `{func}(...)` is only meaningful for an "
                f"aggregate function, and {func} is not one."
            )
        node = Function(value=func, parameters=args, alias=alias, span=name_span, arena=plan_context.expressions)
    node.qualified_name = format_expression(node)

    over = branch.get("over")
    if over and over != "None" and isinstance(over, dict) and "WindowSpec" in over:
        node.over = over["WindowSpec"]

    return node


#: Aggregates that IGNORE NULL input, and can therefore express
#: `AGG(x WHERE p)` exactly as `AGG(IIF(p, x, NULL))`. Verified against
#: the engine, not assumed: for each of these, `AGG(col)` over a column with
#: NULLs equals `AGG(col)` over the same column filtered to non-NULL.
#:
#: ARRAY_AGG is deliberately absent — it COLLECTS NULLs rather than skipping
#: them, so the substitution would turn rejected rows into NULL elements instead
#: of removing them. ANY_VALUE is absent for the same reason: it may return the
#: NULL the rewrite introduced. CORR takes two arguments and has no single
#: argument to substitute.
_NULL_IGNORING_AGGREGATES = frozenset(
    {
        "APPROX_COUNT_DISTINCT",
        "AVG",
        "COUNT",
        "COUNT_DISTINCT",
        "MAX",
        "MEDIAN",
        "MIN",
        "STDDEV",
        "STDDEV_POP",
        "STDDEV_SAMP",
        "SUM",
        "VAR_POP",
        "VAR_SAMP",
    }
)


def _inline_filter_spelling(func, args, duplicate_treatment, condition) -> str:
    """Render a filtered aggregate in the spelling we accept: `AGG(expr WHERE cond)`.

    Used for two things, and it has to be the same string for both: the output
    column's name, and the corrective syntax the `FILTER (WHERE ...)` refusal
    tells the user to write. If they diverged, the error would name a spelling
    that produces a differently-named column.

    It is spelled out here rather than taken from `format_expression`, which
    renders an aggregate's filter as if it were not there (see
    logical_planner_rewriter._aggregate_key).
    """
    distinct = "DISTINCT " if duplicate_treatment == "Distinct" else ""
    rendered = ", ".join(
        "*" if arg.node_type == NodeType.WILDCARD else format_expression(arg) for arg in args
    )
    return f"{func}({distinct}{rendered} WHERE {format_expression(condition)})"


def hex_literal(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    value = int(branch, 16)
    return Literal(
        type=_CT_INT64,
        value=value,
        #    alias=alias or f"0x{branch}"
    arena=plan_context.expressions,
        #    alias=alias or f"0x{branch}"
    )


def identifier(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    """idenitifier doesn't have a qualifier (recorded in source)"""
    if "Identifier" in branch:
        return build(branch["Identifier"], alias=alias, plan_context=plan_context)
    column = LogicalColumn(
        node_type=NodeType.IDENTIFIER,  # column type
        alias=alias,  # type: ignore
        source_column=branch["value"],  # the source column
        span=_span_of(branch),
        arena=plan_context.expressions,
    )
    alias_name = alias[0] if isinstance(alias, list) and alias else alias
    column.query_column = alias_name or column.source_column
    return column


def in_list(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    left_node = build(branch["expr"], plan_context=plan_context)
    value_nodes = [build(v, plan_context=plan_context) for v in branch["list"]]

    # A list element is usually already a LITERAL, but templates like TPC-DS
    # write adjacent values as arithmetic — `d_year IN (1999, 1999+1, 1999+2)`.
    # binary_op() builds that element as an untyped BINARY_OPERATOR (it sets
    # left/right/value but no `.type`), so the type/value reads below would
    # see `.type is None` and either crash building the array or read a false
    # "mixed types" mismatch against the literal beside it. Fold each
    # non-literal element to a concrete literal now: bound with no relations in
    # scope (native folding needs typed operands), then folded. Every element
    # here is a closed constant subtree by construction: the IN-list grammar
    # admits no column references (`x IN (SELECT ...)` is the separate
    # in_subquery() builder).
    if any(v.node_type != NodeType.LITERAL for v in value_nodes):
        value_nodes = [
            v if v.node_type == NodeType.LITERAL else _bind_and_fold(v, plan_context, "in-list")
            for v in value_nodes
        ]
        not_literal = [v for v in value_nodes if v.node_type != NodeType.LITERAL]
        if not_literal:
            raise UnsupportedSyntaxError(
                "IN-list values must be constant — every element has to fold to a literal, "
                f"but `{format_expression(not_literal[0])}` does not."
            )

    # A NULL member is the comparison IN expands to (ruled 2026-11-01): `x IN (a, NULL)`
    # is `x = a OR x = NULL`, `x NOT IN (a, NULL)` is `x != a AND x != NULL`. So the
    # NULLs leave the list and come back as ONE `x = NULL` / `x != NULL`, whose NULL
    # turns every non-match into NULL through the ordinary three-valued OR / AND.
    null_nodes = [v for v in value_nodes if v.value is None]
    value_nodes = [v for v in value_nodes if v.value is not None]

    element_ct_set = {v.type for v in value_nodes}
    if len(element_ct_set) > 1:
        raise ArrayWithMixedTypesError("Array in IN condition has values with mixed types. Every element has to share one type; cast them so they match.")
    element_ct = element_ct_set.pop() if element_ct_set else _CT_VARIANT
    negated = branch["negated"]
    # typed NULL members must share the members' type family too (untyped ones take
    # any); by category, as a folded DECIMAL member's precision is its value's own
    typed_null_set = {v.type.category for v in null_nodes if v.type is not None and v.type.category != LogicalCategory.NULL}
    if len(typed_null_set) > 1 or (value_nodes and typed_null_set and typed_null_set != {element_ct.category}):
        raise ArrayWithMixedTypesError("Array in IN condition has values with mixed types. Every element has to share one type; cast them so they match.")

    null_test = None
    if null_nodes:
        null_test = Comparison(
            value="NotEq" if negated else "Eq",
            left=build(branch["expr"], plan_context=plan_context) if value_nodes else left_node,
            # a typed NULL if there is one: it is the type-checked operand
            right=next((v for v in null_nodes if v.type is not None and v.type.category != LogicalCategory.NULL), null_nodes[0]),
            alias=None if value_nodes else alias,
            arena=plan_context.expressions,
        )
        if not value_nodes:
            return null_test

    list_test = Comparison(
        value="NotInList" if negated else "InList",
        left=left_node,
        right=Literal(
            type=_CT_ARRAY(element_ct),
            value=tuple(v.value for v in value_nodes),
            arena=plan_context.expressions,
        ),
        alias=None if null_test is not None else alias,
        arena=plan_context.expressions,
    )
    if null_test is None:
        return list_test
    combined = (And if negated else Or)(arena=plan_context.expressions)
    combined.left = list_test
    combined.right = null_test
    combined.alias = alias
    return combined


def in_subquery(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    from opteryx.planner.logical_planner.logical_planner import _strip_outer_nesting
    from opteryx.planner.logical_planner.logical_planner import plan_query

    # `(id) IN (...)` is `id IN (...)`: the IN delimits its operand, so the parentheses
    # disambiguate nothing. Left wrapped, decorrelation saw a NESTED, not the column.
    left = _strip_outer_nesting(build(branch["expr"], plan_context=plan_context))
    ast = {"Query": branch["subquery"]}
    subquery_plan = plan_query(ast, plan_context=plan_context)
    exit_node = subquery_plan.exit_point()
    subquery_plan.remove_node(exit_node, heal=True)

    sub_query = Subquery(value=subquery_plan, arena=plan_context.expressions)
    node = Comparison(
        value="InSubQuery",
        left=left,
        right=sub_query,
        # `AS x` on the IN itself. Every sibling builder carries this; this one
        # dropped it, which was invisible while an IN-subquery could only be a
        # WHERE-clause predicate (nothing names a predicate) and became a wrong
        # output column name the moment it could be a SELECT-list value.
        alias=alias,
        arena=plan_context.expressions,
    )
    node.negated = branch["negated"]
    return node


def in_unnest(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    left_node = build(branch["expr"], plan_context=plan_context)
    operator = "AllOpNotEq" if branch["negated"] else "AnyOpEq"
    right_node = build(branch["array_expr"], plan_context=plan_context)
    return Comparison(
        value=operator,
        left=left_node,
        right=right_node,
        arena=plan_context.expressions,
    )


def _null_test(operand, negated: bool = False):
    """`operand IS NULL` / `operand IS NOT NULL`, as a UNARY_OPERATOR node."""
    return UnaryOperator(
        value="IsNotNull" if negated else "IsNull", centre=operand, 
    arena=operand.arena)


# SQL:2016 `<expr> IS [NOT] JSON [VALUE|SCALAR|ARRAY|OBJECT]`. sqlparser 0.63
# parses this for every dialect (it is ungated in parse_infix), so it reaches us
# whether or not we asked for it. `kind` is None for the bare form, which the
# standard defines as VALUE.
_IS_JSON_KINDS = {
    None: "Value",
    "Value": "Value",
    "Scalar": "Scalar",
    "Array": "Array",
    "Object": "Object",
}


# The eight operator names `is_json` mints. Anything that needs to recognise an
# IS JSON test reads this rather than re-spelling the names.
IS_JSON_OPERATORS = frozenset(
    f"Is{neg}Json{kind}" for kind in ("Value", "Scalar", "Array", "Object")
    for neg in ("", "Not")
)


def is_json(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    """`operand IS [NOT] JSON [kind]`, as a UNARY_OPERATOR node.

    Same shape as `_null_test`: the operand rides on `.centre`, and the polarity
    is baked into the operator name rather than left on a `negated` flag, so
    INVERSIONS can flip `NOT (x IS JSON)` without a special case.
    """
    from opteryx.exceptions import UnsupportedSyntaxError

    unique_keys = branch.get("unique_keys")
    if unique_keys is not None:
        # Plain well-formedness is one non-allocating streaming pass. Duplicate-key
        # detection means tracking every key at every nesting level — a materially
        # more expensive kernel nobody has asked for yet. Refused explicitly rather
        # than accepted and ignored: silently answering the WITHOUT question when
        # WITH was asked would be a wrong answer, not a slow one. Ruled by the
        # architect 2026-09-22 as a deliberate first-cut partial.
        clause = "WITH UNIQUE KEYS" if unique_keys == "WithUniqueKeys" else "WITHOUT UNIQUE KEYS"
        raise UnsupportedSyntaxError(
            f"`IS JSON ... {clause}` is not supported. "
            "Unique-key checking is not implemented; remove the clause to test "
            "well-formedness only."
        )

    kind = branch.get("kind")
    if kind not in _IS_JSON_KINDS:
        raise UnsupportedSyntaxError(f"Unrecognized `IS JSON` kind: {kind}")

    operator = ("IsNotJson" if branch["negated"] else "IsJson") + _IS_JSON_KINDS[kind]
    return UnaryOperator(
        value=operator,
        centre=build(branch["expr"], plan_context=plan_context),
        alias=alias,
        arena=plan_context.expressions,
    )


def _all_of(*conditions):
    """Left-deep AND over `conditions`."""
    combined = conditions[0]
    for condition in conditions[1:]:
        combined = And(left=combined, right=condition, arena=conditions[0].arena)
    return combined


def _any_of(*conditions):
    """Left-deep OR over `conditions`."""
    combined = conditions[0]
    for condition in conditions[1:]:
        combined = Or(left=combined, right=condition, arena=conditions[0].arena)
    return combined


def distinct_from(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    """`a IS [NOT] DISTINCT FROM b` — null-safe comparison.

    Lowered to null tests, AND/OR and one ordinary comparison:

        a IS DISTINCT FROM b
          ->    (a IS NULL     AND b IS NOT NULL)
             OR (a IS NOT NULL AND b IS NULL)
             OR (a IS NOT NULL AND b IS NOT NULL AND a != b)

    TWO PROPERTIES MAKE THIS THE RIGHT SHAPE, and both are load-bearing.

    It is TOTAL — it can never answer UNKNOWN, which is the entire point of the
    operator. `IS NULL` is total by definition, and the comparison is GUARDED by
    both null tests, so the only branch that could be UNKNOWN is unreachable:
    with either side NULL the guard is FALSE, and `FALSE AND UNKNOWN` is FALSE in
    three-valued logic. Drop the guard and `NULL IS DISTINCT FROM NULL` answers
    UNKNOWN instead of FALSE.

    It is C-NATIVE — every operation is a comparison, boolean algebra or a null
    test, so the program's final opcode produces a mask and the native filter
    accepts it (`bytecode_is_c_native_predicate`). The obvious alternative,
    nesting IIFs, is equally total; it was rejected because `WHERE IIF(...)` did
    not run at all — the call compiles to a function whose result is a value
    vector, not a mask. A boolean-branched IIF is now marked bool-final
    (compiled_expression.pyx) and IS filterable, so that objection has lifted and
    an IIF lowering would be admissible. This shape is kept anyway: it is fewer
    instructions, and it stays on compare/boolean-algebra opcodes that every
    predicate consumer has always accepted, rather than depending on one kernel's
    result shape.

    Note this is NOT the `(a = b) OR (a IS NULL AND b IS NULL)` spelling that
    `decorrelate_subquery._match_null_safe_eq` recognises. That form is fine as a
    filter but not total — with exactly one side NULL it yields UNKNOWN where the
    standard requires FALSE — so it cannot be used for a projected value. If IS
    DISTINCT FROM ever needs to decorrelate, extend that matcher to this shape.
    """
    left, right = build(branch[0], plan_context=plan_context), build(branch[1], plan_context=plan_context)
    distinct = key == "IsDistinctFrom"

    # Every use of an operand gets its OWN node. Passing `left` and `right` into
    # each test made the tree a DAG - one operand object in three or four places -
    # so any rewrite that edits a node in place for one position edited it for all
    # of them. A copy, not a second `build()`: `Node.copy` keeps the uuid, which is
    # how decorrelation recognises the copies of one scalar-subquery operand as the
    # SAME subquery and joins it once (see decorrelate_subquery._replace_every),
    # where a rebuild would plan it again as an unrelated subquery per position.
    def _left():
        return left.copy()

    def _right():
        return right.copy()

    both_known = _all_of(_null_test(_left(), negated=True), _null_test(_right(), negated=True))
    comparison = Comparison(
        value="NotEq" if distinct else "Eq",
        left=left,
        right=right,
        arena=plan_context.expressions,
    )

    if distinct:
        node = _any_of(
            _all_of(_null_test(_left()), _null_test(_right(), negated=True)),
            _all_of(_null_test(_left(), negated=True), _null_test(_right())),
            _all_of(both_known, comparison),
        )
    else:
        node = _any_of(
            _all_of(_null_test(_left()), _null_test(_right())),
            _all_of(both_known, comparison),
        )

    node.alias = alias
    return node


def overlay_string(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    """`OVERLAY(s PLACING r FROM start [FOR length])` — splice `r` into `s`.

    Lowered to the definition, which is exactly what the standard gives:

        SUBSTRING(s, 1, start - 1) || r || SUBSTRING(s, start + length, LENGTH(s))

    `length` defaults to LENGTH(r) — the replacement covers as many characters as
    it brings. The trailing SUBSTRING is given an explicit third argument rather
    than using the two-argument form, because that overload is declared in the
    catalog but unbindable (single_table_known_gaps/
    two-argument-substring-is-unbindable); LENGTH(s) is an upper bound the kernel
    already clamps to, so it reads to the end.
    """
    source = build(branch["expr"], plan_context=plan_context)
    replacement = build(branch["overlay_what"], plan_context=plan_context)
    start = build(branch["overlay_from"], plan_context=plan_context)
    length = build(branch.get("overlay_for"), plan_context=plan_context)
    if length is None:
        length = Function(value="LENGTH", parameters=[replacement], arena=plan_context.expressions)

    def _function(name, *parameters):
        return Function(value=name, parameters=list(parameters), arena=plan_context.expressions)

    def _arithmetic(operator, left, right):
        return BinaryOperator(value=operator, left=left, right=right, arena=plan_context.expressions)

    one = Literal(type=_CT_INT64, value=1, arena=plan_context.expressions)
    head = _function(
        "SUBSTRING", source, one, _arithmetic("Minus", start, one)
    )
    tail = _function(
        "SUBSTRING",
        source,
        _arithmetic("Plus", start, length),
        _function("LENGTH", source),
    )
    spliced = BinaryOperator(
        value="StringConcat",
        left=BinaryOperator(
            value="StringConcat", left=head, right=replacement, 
        arena=plan_context.expressions),
        right=tail,
        arena=plan_context.expressions,
    )
    spliced.alias = alias
    return spliced


def is_compare(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    # The alias belongs to the UNARY node, not to its operand — the binder names a
    # projection from the OUTERMOST node (`node.alias or <rendered text>`), so
    # dropping it here named `x IS NOT NULL AS y` after its own SQL text.
    centre = build(branch, plan_context=plan_context)
    return UnaryOperator(value=key, centre=centre, alias=alias, arena=plan_context.expressions)


def json_access(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    identifier_node = build(branch["value"], plan_context=plan_context)
    key_node = build(branch["path"]["path"][0]["Bracket"]["key"], plan_context=plan_context)

    from opteryx.exceptions import IncorrectTypeError, UnsupportedSyntaxError

    if key_node.node_type == NodeType.IDENTIFIER:
        raise UnsupportedSyntaxError(
            "Subscript values must be integer literals, use `->` to access JSON fields."
        )

    _key_cat = key_node.type.category if key_node.type is not None else None
    if _key_cat != LogicalCategory.INTEGER:
        raise IncorrectTypeError(
            "Subscript values must be integer literals, use `->` to access JSON fields."
        )

    key_value = key_node.value
    identifier_name = format_expression(identifier_node)
    return ExtractionOperator(
        value="MapAccess",
        left=identifier_node,
        right=key_node,
        alias=alias or f"{identifier_name}[{key_value}]",
        arena=plan_context.expressions,
    )


def lambda_function(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    """`LAMBDA x : body` (docs/ARRAY_LAMBDA_DESIGN.md). Where it may appear - the
    second argument of a higher-order array function - is the binder's to enforce."""
    params = branch["params"]
    if "Many" in params:
        names = ", ".join(p["name"]["value"] for p in params["Many"])
        raise UnsupportedSyntaxError(
            f"A {md_syntax('LAMBDA')} takes exactly one parameter, this one has several "
            f"({md_code(names)})."
        )
    body = build(branch["body"], plan_context=plan_context)
    # Refused here, before the planner reads an aggregate in the body as making the
    # whole query an aggregation. A body is evaluated once per element: an aggregate
    # or window has no rows to range over there, and a subquery has no per-element plan.
    pending = [body]
    while pending:
        node = pending.pop()
        refused = _REFUSED_IN_LAMBDA_BODY.get(node.node_type)
        if refused is not None:
            raise UnsupportedSyntaxError(
                f"A {md_syntax('LAMBDA')} body cannot contain {refused}."
            )
        pending.extend(node.children())
    return Lambda(
        value=params["One"]["name"]["value"],
        centre=body,
        alias=alias,
        arena=plan_context.expressions,
    )


_REFUSED_IN_LAMBDA_BODY = {
    NodeType.AGGREGATOR: "an aggregate or window function",
    NodeType.SUBQUERY: "a subquery",
}


def literal_boolean(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    """create node for a literal boolean branch"""
    return Literal(type=_CT_BOOLEAN, value=branch, alias=alias, arena=plan_context.expressions)


_INT64_MIN = -(2**63)
_INT64_MAX = 2**63 - 1
_INTERVAL_MONTH_US = 30 * MICROSECONDS_PER_DAY  # draken INTERVAL_MONTH_US
_INTERVAL_VALUE = re.compile(r"[+-]?[0-9]+")


def literal_interval(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    """
    Create node for a time literal.

    This should look like this in the SQL:
        INTERVAL '1' YEAR
        INTERVAL '1 3' YEAR TO MONTH
    """
    # Descending ladder: a multi-value interval (`INTERVAL '1 3' YEAR TO MONTH`) walks
    # consecutive entries starting from the leading unit. Shared with the parse-error
    # path so a rejected unit and an unimplemented one quote the same valid list.
    parts = INTERVAL_UNITS
    # The parser hands the unit back as written — singular or plural, and for some units
    # as a single-key mapping (`WEEK` arrives as {"Week": None}) — so every accepted
    # spelling is resolved here. Anything the engine does not implement must raise
    # SqlError: `parts.index` on an unknown unit leaked a bare
    # `ValueError: tuple.index(x): x not in tuple` carrying no query context at all.
    units = {part.lower(): part for part in parts}
    units.update({part.lower() + "s": part for part in parts})
    valid_units = ", ".join(part.upper() for part in parts)

    if "Value" not in branch["value"]:
        raise SqlError("Invalid INTERVAL, expected format `INTERVAL '1' MONTH`")
    value_node = build(branch["value"]["Value"], plan_context=plan_context)
    if value_node.node_type != NodeType.LITERAL or type(value_node.value) is not bytes:
        raise SqlError("Invalid INTERVAL, values must be provided as a VARCHAR. Quote the value, for example `INTERVAL '1' MONTH`.")
    # Any run of whitespace separates values, and surrounding whitespace is padding:
    # `' 1'` and `'1  3'` split on a single space produced empty values, reported as
    # "`` is not a whole number" or as one value too many for the range.
    values = value_node.text().split()
    if not values:
        raise SqlError("Invalid INTERVAL, no value was given. Values must look like `INTERVAL '1' MONTH`.")
    leading_unit = branch["leading_field"]

    if isinstance(leading_unit, dict) and len(leading_unit) == 1:
        leading_unit = next(iter(leading_unit))

    if leading_unit is None or not isinstance(leading_unit, str):
        raise SqlError(f"Invalid INTERVAL, valid units are {valid_units}")

    if leading_unit.lower() not in units:
        raise SqlError(
            f"Invalid INTERVAL, `{leading_unit.upper()}` is not a supported unit. Valid units are {valid_units}."
        )

    leading = units[leading_unit.lower()]
    unit_index = parts.index(leading)

    # The `TO` unit bounds the walk. It used to be ignored, so `INTERVAL '1 3' MONTH TO
    # DAY` silently read as 1 month 3 WEEKS (WEEK is the rung after MONTH).
    last_unit = branch.get("last_field")
    if isinstance(last_unit, dict) and len(last_unit) == 1:
        last_unit = next(iter(last_unit))
    if last_unit is not None:
        if not isinstance(last_unit, str) or last_unit.lower() not in units:
            raise SqlError(
                f"Invalid INTERVAL, `{str(last_unit).upper()}` is not a supported unit. Valid units are {valid_units}."
            )
        last = units[last_unit.lower()]
        last_index = parts.index(last)
        if last_index <= unit_index:
            raise SqlError(
                f"Invalid INTERVAL, `{leading.upper()} TO {last.upper()}` must run from a larger unit to a smaller one, for example `INTERVAL '1 3' YEAR TO MONTH`."
            )
        ladder = parts[unit_index : last_index + 1]
    else:
        last = None
        ladder = parts[unit_index:]

    # WEEK is not a field of a multi-value interval in SQL — `MONTH TO DAY` means months
    # then days — so it is only a rung when the reader named it as an end of the range.
    ladder = [part for part in ladder if part != "Week" or part in (leading, last)]

    if len(values) > len(ladder):
        span = f"`{leading.upper()} TO {last.upper()}`" if last else f"`{leading.upper()}`"
        raise SqlError(
            f"Invalid INTERVAL, {span} covers only "
            f"{len(ladder)} unit(s) but {len(values)} values were given."
        )

    month, microseconds = (0, 0)

    for index, value in enumerate(values):
        # ASCII digits with at most one sign. `str.isdigit` also passes `²` and other
        # digits `int()` refuses, and `lstrip("+-")` let `--1` through to a raw ValueError.
        if not _INTERVAL_VALUE.fullmatch(value):
            raise SqlError(
                f"Invalid INTERVAL, `{value}` is not a whole number. Values must look like `INTERVAL '1' MONTH` or `INTERVAL '1 3' YEAR TO MONTH`."
            )
        value = int(value)
        unit = ladder[index]
        if unit == "Year":
            month += 12 * value
        if unit == "Month":
            month += value
        if unit == "Week":
            microseconds += value * MICROSECONDS_PER_WEEK
        if unit == "Day":
            microseconds += value * MICROSECONDS_PER_DAY
        if unit == "Hour":
            microseconds += value * MICROSECONDS_PER_HOUR
        if unit == "Minute":
            microseconds += value * MICROSECONDS_PER_MINUTE
        if unit == "Second":
            microseconds += value * MICROSECONDS_PER_SECOND
        if unit == "Millisecond":
            microseconds += value * MICROSECONDS_PER_MILLISECOND
        if unit == "Microsecond":
            microseconds += value

    # Draken stores an interval as ONE int64, months × 30 days + microseconds (see
    # draken/core/interval_slot.h). Past that, the literal escaped as a bare
    # `OverflowError` — "Python int too large to convert to C long", or draken's
    # "normalization overflow" — with no query context.
    if not _INT64_MIN <= month * _INTERVAL_MONTH_US + microseconds <= _INT64_MAX:
        raise SqlError(
            f"Invalid INTERVAL, `{value_node.text()}` {leading.upper()} is out of range; an interval holds at most "
            f"{_INT64_MAX:,} microseconds, counting a month as 30 days (about 292,000 years)."
        )

    interval = (month, microseconds)

    return Literal(type=_CT_INTERVAL, value=interval, alias=alias, arena=plan_context.expressions)


def literal_null(branch=None, alias: Optional[List[str]] = None, key=None, *, plan_context):
    """create node for a literal null branch"""
    return Literal(type=_CT_NULL, alias=alias, arena=plan_context.expressions)


def integer_literal_node(value: int, alias: Optional[List[str]] = None, *, arena) -> Expression:
    """Build a LITERAL node for an exact integer, choosing the narrowest native tier
    that holds it. The SINGLE place integer literal typing is decided, so the type tag
    and the value can never disagree — the failure mode that motivated it is a fold
    that rewrites `value` and leaves `type` describing the old one (see `unary_op`,
    and _coerce_literal's note in binder.py for the same bug in the binder).

    INT64 -> UINT64 -> DECIMAL(precision, 0). The UINT64 tier matters because it keeps
    a literal in (2^63-1, 2^64-1] in the INTEGER category, the same category as the
    unsigned columns it gets compared against; as a DECIMAL it reached the compare as
    a type no kernel handles and failed at RUN time (err_op=11). Above UINT64 the
    engine's only wider native numeric tier is DECIMAL128 (int128-backed, max 38
    digits) — e.g. CAST(123456789012345678901234567890 AS DECIMAL(38,3)) — and an
    exact DECIMAL(precision, 0) is used rather than letting the value reach
    _materialise_constant_literal's generic INT64 fallback, which nb::cast<int64_t>()s
    and throws std::bad_cast for out-of-range values.
    """
    if -(2**63) <= value <= 2**63 - 1:
        return Literal(type=_CT_INT64, value=value, alias=alias, arena=arena)
    if 0 <= value <= 2**64 - 1:
        return Literal(type=_CT_UINT64, value=value, alias=alias, arena=arena)
    decimal_value = decimal.Decimal(value)
    precision = len(decimal_value.as_tuple().digits)
    if precision > 38:
        raise SqlError(
            f"Integer literal {value} has {precision} digits; the maximum "
            "supported precision is 38. Split the value, or carry it as text if it does not need arithmetic."
        )
    return Literal(
        type=_CT_DECIMAL(precision, 0),
        value=decimal_value,
        alias=alias,
        arena=arena,
    )


def literal_number(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    """create node for a literal number branch"""
    # we have one internal numeric type

    value = branch[0]
    try:
        # Try converting to int first
        return integer_literal_node(int(value), alias, arena=plan_context.expressions)
    except ValueError:
        # If int conversion fails, try converting to float
        value = float(value)
        return Literal(
            type=_CT_FLOAT64,
            value=value,
            alias=alias,
            arena=plan_context.expressions,
        )


def literal_string(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    """create node for a string branch: a VARCHAR literal holds UTF-8 bytes"""
    return Literal(
        type=_CT_VARCHAR, value=branch.encode("utf-8"), alias=alias, arena=plan_context.expressions
    )


def match_against(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    # `columns` is a list of compound identifiers; only the first was ever read, so
    # `MATCH (a, b) AGAINST (...)` silently answered on `a` alone. The declared arity of
    # _MATCH_AGAINST is 2 (one column, one query), so a second column cannot reach the
    # kernel at all — refuse rather than drop it.
    if len(branch["columns"]) != 1:
        raise UnsupportedSyntaxError(
            "MATCH supports a single column: `MATCH (column) AGAINST (string)`. Match one column at a time."
        )
    modifier = branch["opt_search_modifier"]
    if modifier in ("WithQueryExpansion", "InNaturalLanguageModeWithQueryExpansion"):
        raise UnsupportedSyntaxError("MATCH does not support `WITH QUERY EXPANSION`.")
    # The one column is an ObjectName: its parts are the qualifier(s) then the column,
    # `p.name` -> [p, name], so it is one compound identifier, not one column per part.
    parts = [part["Identifier"] for part in branch["columns"][0]]
    if len(parts) == 1:
        column = identifier(parts[0], plan_context=plan_context)
    else:
        column = compound_identifier(parts, plan_context=plan_context)
    match_to = build(branch["match_value"], plan_context=plan_context)
    parameters = [column, match_to]
    mode = ""
    if modifier is not None:
        # A parameter, so two modes over the same words are two expressions. Only a text
        # index has modes; the binder, which knows the index, reads this or refuses it.
        mode = {
            "InBooleanMode": "IN BOOLEAN MODE",
            "InNaturalLanguageMode": "IN NATURAL LANGUAGE MODE",
        }[modifier]
        parameters.append(
            Literal(type=_CT_VARCHAR, value=mode.encode(), arena=plan_context.expressions)
        )
        mode = f" {mode}"

    # The parser takes only a literal here, NULL and numbers included.
    words = match_to.text() if type(match_to.value) is bytes else format_expression(match_to)
    return Function(
        value="_MATCH_AGAINST",
        parameters=parameters,
        alias=alias or f"MATCH ({column.value}) AGAINST ({words}{mode})",
        arena=plan_context.expressions,
    )


def nested(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    # The alias belongs on the wrapper, not the centre: the binder names the
    # projection from the outermost node (`query_column = alias or rendered
    # text`), and NESTED is that node for a parenthesised select item. Dropping
    # it here silently named `(<expr>) AS x` after the expression's SQL text —
    # a name containing quotes and parentheses, so the column was unaddressable
    # downstream, and CREATE TABLE/MATERIALIZED VIEW baked that text into the
    # stored schema.
    #
    # Stacked parentheses collapse to ONE wrapper. `((p))` means exactly `(p)`,
    # and generated SQL adds redundant pairs freely, but passes that look through
    # a NESTED look through one level: boolean simplification's NOT rules strip a
    # single wrapper, so `NOT ((x = ANY(arr)))` skipped the inversion that
    # `NOT (x = ANY(arr))` takes and planned differently. An inner wrapper never
    # carries an alias (aliases arrive on the outermost select item), but one that
    # did would be kept.
    centre = build(branch, plan_context=plan_context)
    while centre.node_type == NodeType.NESTED and centre.alias is None:
        centre = centre.centre
    return Nested(
        centre=centre,
        alias=alias,
        arena=plan_context.expressions,
    )


# SQL-standard `SIMILAR TO` is its own pattern language: `%` and `_` are the
# wildcards (as in LIKE), `.` is a LITERAL dot, and the metacharacters it does have
# (`|`, `*`, `+`, `()`, `[]`) mean something narrower than in POSIX. Opteryx used to
# accept the spelling and then apply POSIX regex to the pattern, which agrees with
# the standard only for patterns that happen to read the same in both languages —
# `name SIMILAR TO '^C.'` matched C-initial names here and would match nothing
# under the standard. That is a silent wrong answer dressed as a supported feature,
# so the spelling is refused outright rather than quietly re-interpreted.
# `~` and `!~` were undocumented alternate spellings of RLIKE / NOT RLIKE — same
# lowering, same kernel, no entry in the published operator catalog. One regular
# expression operator is enough; two spellings for one behaviour is a second
# vocabulary to keep in step, and `~` also reads as the unary bitwise-NOT operator
# (a genuinely different, still-supported node).
_PG_REGEX_REFUSAL = (
    "The **~** and **!~** operators are not supported. Use `RLIKE` and `NOT RLIKE` "
    "for regular expression matching."
)

_SIMILAR_TO_REFUSAL = (
    "**SIMILAR TO** is not supported. It is a distinct SQL pattern language, not a "
    "spelling of regular expressions, and Opteryx has no implementation of it. "
    "For regular expressions use `RLIKE`; for SQL wildcard matching use `LIKE`."
)


def _all_quantifier_patterns(pattern_branch):
    """Recover the pattern list from `LIKE ALL (...)`, or None if this is not one.

    The vendored parser models the LIKE quantifier with a single `any: bool` and
    has no `all` flag, so `x LIKE ALL ('a%','b%')` does not arrive as a quantified
    node at all: it parses as an UNQUANTIFIED `Like` whose *pattern* is a function
    call named ALL. The shape is fully recoverable, which is why this is handled
    here rather than by patching the parser — but it means the ALL spelling is
    recognised by pattern shape, so the match is kept deliberately narrow. Anything
    that is not exactly a bare `ALL(<expr>, ...)` call falls through unchanged and
    still fails as an unknown function, rather than being quietly reinterpreted.
    """
    if not isinstance(pattern_branch, dict):
        return None
    function = pattern_branch.get("Function")
    if not isinstance(function, dict):
        return None
    name = function.get("name")
    if not isinstance(name, list) or len(name) != 1:
        return None
    identifier = name[0].get("Identifier") if isinstance(name[0], dict) else None
    if not isinstance(identifier, dict) or identifier.get("value", "").upper() != "ALL":
        return None
    # A quantifier is a plain argument list: no DISTINCT, no window, no ORDER BY.
    if function.get("over") is not None or function.get("filter") is not None:
        return None
    args = function.get("args")
    if not isinstance(args, dict) or "List" not in args:
        return None
    arg_list = args["List"]
    if arg_list.get("duplicate_treatment") is not None:
        return None
    entries = arg_list.get("args")
    if not isinstance(entries, list) or not entries:
        return None
    patterns = []
    for entry in entries:
        unnamed = entry.get("Unnamed") if isinstance(entry, dict) else None
        if not isinstance(unnamed, dict) or "Expr" not in unnamed:
            return None
        patterns.append(unnamed["Expr"])
    return patterns


# The regular-expression operator each LIKE form becomes when an ESCAPE makes a `%`
# or `_` literal. `LIKE ALL` has no single-regex form.
_ESCAPED_LIKE_OPS = {
    "Like": "RLike",
    "ILike": "RLike",
    "NotLike": "NotRLike",
    "NotILike": "NotRLike",
    "AnyOpLike": "RLike",
    "AnyOpILike": "RLike",
    "AllOpNotLike": "NotRLike",
    "AllOpNotILike": "NotRLike",
}


def _apply_like_escape(key, right, escape_branch, *, plan_context):
    """The operator and pattern literal that `LIKE <right> ESCAPE <escape_branch>` means.

    The LIKE kernels have no escape character, so it is resolved here. A pattern
    left with no literal `%` or `_` is still a LIKE; any other is the regular
    expression that matches the same values. What neither can express is refused.
    """
    from opteryx.planner import build_literal_node
    from opteryx.planner.binder.pattern_compile import like_to_regex, unescape_like

    escape = build(escape_branch, plan_context=plan_context)
    escape_text = escape.value if escape.node_type == NodeType.LITERAL else None
    if isinstance(escape_text, bytes):
        escape_text = escape_text.decode("utf-8")
    if not isinstance(escape_text, str) or len(escape_text) != 1:
        raise UnsupportedSyntaxError("`ESCAPE` must be a single character, for example `ESCAPE '!'`.")
    if right.node_type != NodeType.LITERAL:
        raise UnsupportedSyntaxError("**LIKE** with `ESCAPE` needs a literal pattern.")
    if right.value is None:
        return key, right

    quantified = isinstance(right.value, tuple)
    patterns = right.value if quantified else (right.value,)
    if not all(p is None or isinstance(p, bytes) for p in patterns):
        raise UnsupportedSyntaxError("**LIKE** with `ESCAPE` needs a string pattern.")
    unescaped = [
        (None, frozenset()) if p is None else unescape_like(p, escape_text.encode("utf-8"))
        for p in patterns
    ]
    if not any(literal_at for _, literal_at in unescaped):
        values = tuple(p for p, _ in unescaped)
        return key, right.replace(value=values if quantified else values[0])

    if key not in _ESCAPED_LIKE_OPS or None in patterns:
        raise UnsupportedSyntaxError(
            "`ESCAPE` cannot make `%` or `_` literal in **LIKE ALL**, or in a list of patterns "
            "that holds a NULL. Write one **LIKE** per pattern, joined with `AND` or `OR`."
        )
    # `_` is one byte of a VARCHAR and is refused for an NVARCHAR, and the column's
    # type is not known until binding.
    if any(
        byte == 0x5F and offset not in literal_at
        for pattern, literal_at in unescaped
        for offset, byte in enumerate(pattern)
    ):
        raise UnsupportedSyntaxError(
            "A **LIKE** pattern cannot use `_` as a wildcard when `ESCAPE` makes a `%` or `_` "
            "literal. Use `RLIKE`, where `.` is the single-character wildcard."
        )
    case_insensitive = key.endswith("ILike")
    if case_insensitive and not all(pattern.isascii() for pattern, _ in unescaped):
        raise UnsupportedSyntaxError(
            "An **ILIKE** pattern with non-ASCII characters cannot use `ESCAPE` to make `%` or "
            "`_` literal."
        )
    regex = (b"(?is)" if case_insensitive else b"(?s)") + b"|".join(
        like_to_regex(pattern, literal_at) for pattern, literal_at in unescaped
    )
    return _ESCAPED_LIKE_OPS[key], build_literal_node(
        regex, suggested_type=_CT_VARCHAR, plan_context=plan_context
    )


def pattern_match(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    negated = branch["negated"]
    left = build(branch["expr"], plan_context=plan_context)
    is_any = branch.get("any", False)
    pattern_branch = branch["pattern"]
    is_all = False
    if not is_any and key in ("Like", "ILike"):
        all_patterns = _all_quantifier_patterns(pattern_branch)
        if all_patterns is not None:
            is_all = True
            # Re-present the recovered arguments as the Tuple the ANY spelling
            # produces, so both quantifiers share one operand-shaping path below
            # and cannot drift in how they build the pattern array.
            pattern_branch = {"Tuple": all_patterns}
    right = build(pattern_branch, plan_context=plan_context)
    if key == "SimilarTo":
        raise UnsupportedSyntaxError(_SIMILAR_TO_REFUSAL)
    if is_any and negated and key in ("Like", "ILike"):
        # `x NOT LIKE ANY (a, b)` decomposes to `(NOT x LIKE a) OR (NOT x LIKE b)`,
        # which is `NOT(a AND b)` — true for every subject unless EVERY pattern
        # matches. That is almost never what is meant, and the engine used to
        # answer the ALL reading instead: a silent wrong answer. Rather than pick
        # a reading for the user, refuse the ambiguous spelling and name both
        # unambiguous ones.
        _spelling = "ILIKE" if key == "ILike" else "LIKE"
        raise UnsupportedSyntaxError(
            f"**NOT {_spelling} ANY** is not supported because its meaning is ambiguous. "
            f"For rows matching NONE of the patterns write `NOT {_spelling} ALL (patterns)`. "
            f"For the literal reading — rows where the patterns do not ALL match — write "
            f"`NOT ({_spelling} ALL (patterns))`."
        )
    if negated:
        key = f"Not{key}"
    if is_any or is_all:
        key = f"{'AnyOp' if is_any else 'AllOp'}{key}"
        if right.node_type == NodeType.IDENTIFIER:
            _quantifier = "ANY" if is_any else "ALL"
            raise UnsupportedSyntaxError(
                f"**LIKE** {_quantifier} syntax incorrect, `column LIKE {_quantifier} (patterns)` expected. "
                f"The patterns go in brackets, for example `name LIKE {_quantifier} ('a%', 'b%')`."
            )
        if right.node_type == NodeType.NESTED:
            right = right.centre
        if right.node_type != NodeType.LITERAL:
            _quantifier = "ANY" if is_any else "ALL"
            raise UnsupportedSyntaxError(
                f"**LIKE** {_quantifier} needs its patterns written as literals, for example "
                f"`name LIKE {_quantifier} ('a%', 'b%')`. To use patterns held in an array column, "
                "use `CROSS JOIN UNNEST(array_column) AS pattern` and write `name LIKE pattern`."
            )
        _right_cat = right.type.category if isinstance(right.type, ColumnType) else right.type
        if _right_cat != LogicalCategory.ARRAY:
            right.value = (right.value,)
            right.type = _CT_ARRAY(
                right.type if isinstance(right.type, ColumnType) else _CT_VARCHAR
            )
    if branch.get("escape_char") is not None:
        key, right = _apply_like_escape(
            key, right, branch["escape_char"], plan_context=plan_context
        )
    return Comparison(
        value=key,
        left=left,
        right=right,
        alias=alias,
        arena=plan_context.expressions,
    )


def placeholder(value, alias: Optional[List[str]] = None, key=None, *, plan_context):
    from opteryx.exceptions import ParameterError

    raise ParameterError("Unresolved parameter in query. Supply a value for every placeholder in the statement.")


def position(value, alias: Optional[List[str]] = None, key=None, *, plan_context):
    sub = build(value["expr"], plan_context=plan_context)
    string = build(value["in"], plan_context=plan_context)
    return Function(value="POSITION", parameters=[sub, string], alias=alias, arena=plan_context.expressions)


def qualified_wildcard(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    parts = [build(part, plan_context=plan_context).value for part in branch[0]["ObjectName"]]
    qualifier = (".".join(parts),)
    return Wildcard(
        value=qualifier,
        except_columns=_wildcard_except_columns(branch[1], plan_context=plan_context),
        alias=alias,
        arena=plan_context.expressions,
    )


def substring(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    """SUBSTRING(s FROM a [FOR b]) — emit only the arguments that were written.

    Both slots used to be padded with an untyped NULL literal, so every call
    carried three parameters and only the SUBSTRING_3 overload was ever
    reachable. `SUBSTRING(name, 2)` then failed with "SUBSTRING arg3 (NULL):
    expected INTEGER" — the binder objecting to an argument the caller never
    wrote, and function_signatures.json's SUBSTRING_2 overload was unreachable.

    A missing FROM defaults to 1, which is what the SQL standard says
    `SUBSTRING(s FOR n)` means; a missing FOR is the real two-argument form and
    is passed through as such.
    """
    string = build(branch["expr"], plan_context=plan_context)
    substring_from = build(branch["substring_from"], plan_context=plan_context) or Literal(
        type=_CT_INT64, value=1, 
    arena=plan_context.expressions)
    substring_for = build(branch["substring_for"], plan_context=plan_context)
    parameters = [string, substring_from]
    if substring_for is not None:
        parameters.append(substring_for)
    return Function(
        value="SUBSTRING",
        parameters=parameters,
        alias=alias,
        arena=plan_context.expressions,
    )


def trim_string(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    """TRIM in all three of its spellings, onto TRIM / LTRIM / RTRIM.

    The direction picks the function; the characters, whichever spelling carried
    them, become the second argument:

        TRIM(str)                              -> TRIM(str)
        TRIM(LEADING 'x' FROM str)             -> LTRIM(str, 'x')      `trim_what`
        TRIM(str, 'x')                         -> TRIM(str, 'x')       `trim_characters`

    `trim_characters` is a LIST because the dialect's comma form parses a
    comma-separated tail. Only one element is meaningful — the argument is already
    a SET of characters — so the rest are passed through as further arguments and
    the binder refuses them by arity, which names the function and the count.
    A direction cannot reach this branch: parse_opteryx_trim (src/opteryx_dialect.rs)
    refuses `TRIM(LEADING str, 'x')` outright rather than dropping the LEADING.
    """
    who = build(branch["trim_what"], plan_context=plan_context)
    what = build(branch["expr"], plan_context=plan_context)
    where = branch["trim_where"] or "Both"

    function = "TRIM"
    if where == "Leading":
        function = "LTRIM"
    if where == "Trailing":
        function = "RTRIM"

    parameters = [what]
    if who is not None:
        parameters.append(who)
    for characters in branch["trim_characters"] or []:
        parameters.append(build(characters, plan_context=plan_context))

    return Function(
        value=function,
        parameters=parameters,
        alias=alias,
        arena=plan_context.expressions,
    )


def _tuple_element_value(node, plan_context):
    """A tuple element as a Literal: itself, or the constant expression folded natively.
    A column is not a value a literal list can hold - refused as before, not bound
    against an empty scope (which would misreport it as a column that does not exist)."""
    from opteryx.expression import get_all_nodes_of_type

    if node.node_type == NodeType.LITERAL:
        return node
    if get_all_nodes_of_type(node, (NodeType.IDENTIFIER, NodeType.WILDCARD)):
        raise UnsupportedSyntaxError(
            f"A literal list holds values, not columns - `{format_expression(node)}` "
            "names a column."
        )
    folded = _bind_and_fold(node, plan_context, "tuple-literal")
    if folded.node_type != NodeType.LITERAL:
        raise UnsupportedSyntaxError(
            f"A literal list holds values that can be worked out before the query runs, "
            f"but `{format_expression(node)}` does not reduce to a single value."
        )
    return folded


def tuple_literal(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    # Tuples can have values of different types
    # if they all are the same type, be explicit about it
    node_values = [build(t, plan_context=plan_context) for t in branch]
    # A tuple literal holds VALUES. An element that is an expression is folded to the
    # value it reduces to: reading `.value` off it took a CAST's TARGET TYPE NAME, so
    # `(CAST('1.25' AS DECIMAL(10,2)), ...)` became ('DECIMAL', ...) - a wrong value
    # typed ARRAY<VARIANT>. One that does not reduce to a single value is refused.
    node_values = [_tuple_element_value(t, plan_context) for t in node_values]
    values = [t.value for t in node_values]

    # Infer element ColumnType: homogeneous only. A NULL element belongs to any
    # element type, so it does not decide one.
    node_types = {
        t.type if t.node_type == NodeType.LITERAL else None
        for t in node_values
        if not (t.node_type == NodeType.LITERAL and t.value is None)
    }
    element_ct = node_types.pop() if len(node_types) == 1 else None

    # ALWAYS an ARRAY — a literal is never a VECTOR (architect, 2026-07-16).
    #
    # A numeric-homogeneous tuple previously became _CT_VECTOR(len(values)), which
    # made `(1,2)` and `('a','b')` bind to different type families for no reason the
    # rest of the system honours. It bought nothing and actively hurt: it let
    # COSINE_SIMILARITY((1.0,2.0),(1.0,2.0)) PASS the binder's NUMERIC_VECTOR check
    # and then die at run time inside draken_vector_unwrap ("expected Vector, got
    # tuple") — strictly worse than the bracket form `[1.0,2.0]`, which is an ARRAY
    # and fails cleanly at bind time. Nothing constructs a VECTOR_FP16 column, so no
    # reachable path consumed this. Both literal syntaxes now agree, and a numeric
    # tuple can reach the ARRAY-typed containment operators (`@>` / `@>>`) that a
    # VECTOR-typed one was rejected by.
    literal_type = _CT_ARRAY(element_ct if element_ct is not None else _CT_VARIANT)

    if values and isinstance(values[0], dict):
        values = [build(val["Identifier"], plan_context=plan_context).value for val in values]
    return Literal(
        type=literal_type,
        value=tuple(values),
        alias=alias,
        arena=plan_context.expressions,
    )


def typed_string(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    data_type = branch["data_type"]

    if isinstance(data_type, dict):
        type_key = next(iter(data_type))
        if type_key == "Timestamp" and data_type[type_key] not in (
            (None, "None"),
            (None, "WithoutTimeZone"),
        ):
            raise UnsupportedSyntaxError("TIMESTAMPS do not support `TIME ZONE`")
        data_type = type_key
    data_type = data_type.upper()

    raise UnsupportedSyntaxError(
        f"Type-prefixed string literals are no longer supported for {data_type}. "
        f"Use **CAST**(... AS {data_type}) instead. Only INTERVAL retains prefix literal syntax."
    )


def unary_op(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    if branch["op"] == "Not":
        # As in is_compare: the alias names the NOT node, never its operand.
        centre = build(branch["expr"], plan_context=plan_context)
        return Not(centre=centre, alias=alias, arena=plan_context.expressions)
    if branch["op"] == "Minus":
        centre = build(branch["expr"], alias=alias, plan_context=plan_context)
        # Fold `-INTERVAL '1' DAY` to the literal (-0, -1 day): an interval negates
        # component-wise. A non-literal interval falls to `0 - expr` below, which the
        # binder rewrites to `expr * -1` once it can see the operand is an INTERVAL.
        if centre.node_type == NodeType.LITERAL and centre.type == _CT_INTERVAL:
            months, microseconds = centre.value
            months, microseconds = -months, -microseconds
            if not _INT64_MIN <= months * _INTERVAL_MONTH_US + microseconds <= _INT64_MAX:
                raise SqlError("Invalid INTERVAL, negating it puts it out of range.")
            centre.value = (months, microseconds)
            return centre
        # Constant-fold numeric literals (e.g. `-5`). An INTEGER literal must be
        # RE-TYPED from the negated value, not just have its value flipped: the
        # parser hands us `-N` as unary minus over the POSITIVE literal N, so a wide
        # value lands here already tagged UINT64, and negating in place left a
        # negative int under an unsigned tag (std::bad_cast at materialisation).
        # integer_literal_node is the single typing rule — see its docstring.
        if centre.node_type == NodeType.LITERAL and isinstance(centre.value, (int, float)):
            if isinstance(centre.value, float):
                centre.value = 0 - centre.value
                return centre
            # int (and bool, its subclass — `-TRUE` folds to -1 as it always has,
            # now tagged INT64 rather than keeping the operand's BOOLEAN tag).
            return integer_literal_node(0 - centre.value, alias, arena=plan_context.expressions)
        # General case: lower unary minus on an expression to `0 - expr`.
        zero = Literal(type=_CT_INT64, value=0, arena=plan_context.expressions)
        return BinaryOperator(
            value="Minus",
            left=zero,
            right=centre,
            alias=alias,
            arena=plan_context.expressions,
        )
    if branch["op"] == "Plus":
        return build(branch["expr"], alias=alias, plan_context=plan_context)
    if branch["op"] == "BitwiseNot":
        centre = build(branch["expr"], plan_context=plan_context)
        return UnaryOperator(
            value="BitwiseNot", centre=centre, alias=alias, 
        arena=plan_context.expressions)


def _wildcard_except_columns(options, *, plan_context):
    """The columns in a wildcard's `EXCEPT (...)`, or None without one."""
    if not isinstance(options, dict) or options.get("opt_except") is None:
        return None
    excepted = options["opt_except"]
    return [
        build({"Identifier": element}, plan_context=plan_context)
        for element in (excepted["first_element"], *excepted["additional_elements"])
    ]


def wildcard_filter(branch, alias: Optional[List[str]] = None, key=None, *, plan_context):
    """a wildcard"""
    return Wildcard(
        except_columns=_wildcard_except_columns(branch, plan_context=plan_context),
        arena=plan_context.expressions,
    )


# ----------


def unsupported(branch, alias: Optional[List[str]] = None, key=None, *, plan_context=None):
    """raise an error"""
    if key == "Convert":
        raise UnsupportedSyntaxError(
            "**CONVERT** is not supported. Use `CAST(value AS type)` or `value::type`, "
            "for example `CAST(id AS VARCHAR)`."
        )
    raise SqlError(f"Unhandled token in Syntax Tree `{key}`")


def build(value, alias: Optional[List[str]] = None, key=None, *, plan_context):
    """
    Extract values from a value node in the AST and create a ExpressionNode for it

    More of the builders will be migrated to this approach to keep the code
    more succinct and easier to read.
    """
    ignored = ("filter",)

    if value in ("Null", "Wildcard"):
        # `Null` and `Wildcard` are BARE STRING ast nodes, not dicts, so they are
        # dispatched here rather than through the keyed branch below — but the
        # alias must still be threaded. Dropping it left `SELECT NULL AS a` named
        # `None` instead of `a`, and, because the projection's duplicate check
        # keys on (identity, alias-or-value), made every pair of NULL literals
        # look like the SAME output column: `SELECT NULL AS a, NULL AS b` died in
        # the binder. That also broke FULL OUTER JOIN, which
        # FullOuterToUnionStrategy rewrites into a union whose anti-join leg
        # synthesizes one NULL literal per column of the non-preserved side —
        # two such columns collided and the union concatenated mismatched types.
        # Both builders already accept and honour `alias`.
        return BUILDERS[value](value, alias, plan_context=plan_context)
    if isinstance(value, dict):
        key = next(iter(value))
        if key in ignored:
            return None
        return BUILDERS.get(key, unsupported)(value[key], alias, key, plan_context=plan_context)
    if isinstance(value, list):
        return [build(item, alias, plan_context=plan_context) for item in value]
    return None


# parts to build the literal parts of a query
BUILDERS = {
    "AnyOp": any_op,
    "All": lambda x, y, z, *, plan_context: [NodeType.WILDCARD],
    "AllOp": all_op,
    "Array": array,  # not actually implemented
    "Between": between,
    "BinaryOp": binary_op,
    "Boolean": literal_boolean,
    "Case": case_when,
    "Cast": cast,
    "Ceil": ceiling,
    "CompoundIdentifier": compound_identifier,
    "Cube": unsupported_grouping_construct,
    "GroupingSets": unsupported_grouping_construct,
    "Rollup": rollup,
    "DoubleQuotedString": literal_string,
    "Exists": exists,
    "Expr": build,
    "Expressions": expressions,
    "ExprWithAlias": expression_with_alias,
    "Extract": extract,
    "Floor": floor,
    "Function": function,
    "HexStringLiteral": hex_literal,
    "Identifier": identifier,
    "ILike": pattern_match,
    "InList": in_list,
    "InSubquery": in_subquery,
    "Interval": literal_interval,
    "InUnnest": in_unnest,
    "IsFalse": is_compare,
    "IsJson": is_json,
    "IsNotFalse": is_compare,
    "IsNotNull": is_compare,
    "IsNotTrue": is_compare,
    "IsNull": is_compare,
    "IsTrue": is_compare,
    "JsonAccess": json_access,
    "Lambda": lambda_function,
    "Like": pattern_match,
    "MatchAgainst": match_against,
    "Nested": nested,
    "Null": literal_null,
    "Number": literal_number,
    "Placeholder": placeholder,
    "Position": position,
    "QualifiedWildcard": qualified_wildcard,
    "RLike": pattern_match,
    "SingleQuotedString": literal_string,
    "SimilarTo": pattern_match,  # refused there — see _SIMILAR_TO_REFUSAL
    "Subquery": scalar_subquery,
    "Substring": substring,
    "Tuple": tuple_literal,
    "IsDistinctFrom": distinct_from,
    "IsNotDistinctFrom": distinct_from,
    "Overlay": overlay_string,
    "Trim": trim_string,
    "TypedString": typed_string,
    "UnaryOp": unary_op,
    "Unnamed": build,
    "Value": build,
    "value": build,
    "Wildcard": wildcard_filter,
    "UnnamedExpr": build,
}
