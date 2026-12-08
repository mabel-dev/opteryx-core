import datetime
from typing import List

# `_make` is the registrar package-level helper which constructs a
# FunctionDefinition with a single overload. Use the shorthand form where
# the second argument is the return type for zero-argument constants.
from opteryx.types.logical_type import (
    VARCHAR,
    DATE,
    INT64,
    FLOAT64,
    TIMESTAMP,
    TIME,
)


def get_builtin_constant_functions() -> List:
    """
    Return zero-argument plan-time constant function definitions.

    These functions are folded to literals by the binder at planning time
    (the binder rewrites them to LITERAL nodes). They remain present in the
    function catalog so `is_function()` and name-based validation succeed
    during AST construction.
    """
    return [
        _make("CURRENT_DATE", _CT_DATE, summary="Current date."),
        _make("CURRENT_TIME", _CT_TIME(), summary="Current time."),
        _make(
            "CURRENT_TIMESTAMP",
            _CT_TIMESTAMP(),
            aliases=("NOW",),
            summary="Current timestamp.",
        ),
        _make("UTC_TIMESTAMP", _CT_TIMESTAMP(), summary="Current UTC timestamp."),
        _make(
            "CONNECTION_ID",
            _CT_VARCHAR,
            summary="The session's query id.",
            documentation=(
                "The id of the session running the statement, as a VARCHAR: the `query_id` "
                "the caller gave the session, otherwise one the session generated. Stable for "
                "every statement the session runs, and never NULL."
            ),
        ),
        _make("DATABASE", _CT_VARCHAR, summary="Current database name."),
        _make("USER", _CT_VARCHAR, summary="Current user name."),
        _make("PI", _CT_FLOAT64, summary="Mathematical constant π."),
        _make("PHI", _CT_FLOAT64, summary="Golden ratio φ."),
        _make("E", _CT_FLOAT64, summary="Euler's number e."),
    ]


def fixed_value_function(function, context):
    """Get the fixed value for a compile-time constant function.

    Returns a (ColumnType, value) tuple so the binder can attach the type
    directly without a secondary LogicalCategory → ColumnType lookup.

    Used by the planner to fold constant function calls at planning time.
    """
    if function in ("NOW", "UTC_TIMESTAMP"):
        return TIMESTAMP(), context.execution_context.connected_at
    if function in ("CURRENT_TIME",):
        return TIME(), context.execution_context.connected_at.time()
    if function in ("CURRENT_TIMESTAMP",):
        return TIMESTAMP(), context.execution_context.connected_at
    if function in ("CURRENT_DATE", "TODAY"):
        return DATE, context.execution_context.connected_at.date()
    if function in ("YESTERDAY",):
        return DATE, context.execution_context.connected_at.date() - datetime.timedelta(days=1)
    if function == "CONNECTION_ID":
        return VARCHAR, context.execution_context.query_id
    if function == "DATABASE":
        return VARCHAR, context.execution_context.schema or "DEFAULT"
    if function == "USER":
        return VARCHAR, context.execution_context.user or "ANONYMOUS"
    if function == "PI":
        return FLOAT64, 3.14159265358979323846264338327950288419716939937510
    if function == "PHI":
        # the golden ratio
        return FLOAT64, 1.61803398874989484820458683436563811772030917980576
    if function == "E":
        # eulers number
        return FLOAT64, 2.71828182845904523536028747135266249775724709369995
    if function in ("UNIXTIME", "TO_UNIXTIME"):
        # We should only ever get here if the function is called without parameters.
        # Must be an int: an INT64 literal holding the float from .timestamp()
        # failed to plan. Floor-divide like UNIXTIME(NOW()) does.
        connected_at = context.execution_context.connected_at
        epoch = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
        if connected_at.tzinfo is None:
            epoch = epoch.replace(tzinfo=None)
        return INT64, (connected_at - epoch) // datetime.timedelta(seconds=1)
    return None, None
