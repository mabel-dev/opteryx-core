from typing import List

from opteryx.expression.functions import (
    FunctionDefinition,
    FunctionOverload,
    KernelSpec,
    LifecycleSpec,
    ParameterSpec,
    ReturnSpec,
)

# Use package-level helper to construct concise FunctionDefinition entries.
# LogicalCategory imported via __init__.pyx (textually included); canonical ColumnTypes also in scope.



def get_builtin_utility_functions() -> List[FunctionDefinition]:
    """Utility functions: array ops, subscript, element access, and array constructors.

    This module merges the previous array_misc group into utility as requested.
    """
    import draken.draken_native as _dn


    _greatest_kernel = _dn.vector_array_greatest
    _least_kernel    = _dn.vector_array_least

    def _sort_kernel(vec):
        from draken.vectors.vector import Vector as _V
        rows = vec.to_pylist()
        results = []
        for arr in rows:
            if not arr:
                results.append(arr)
                continue
            nones = [x for x in arr if x is None]
            valid = [x for x in arr if x is not None]
            try:
                results.append(sorted(valid) + nones)
            except TypeError:
                results.append(arr)
        return _V(_dn.vector_array_from_sequence(results))

    def _element_type_return(arg_nodes):
        """Return the element ColumnType of the first arg (for GREATEST/LEAST/SORT).

        Phase 5: returns ColumnType directly. NULL ColumnType when element is unknown.
        """
        sc = arg_nodes[0].schema_column
        if sc is None or sc.column_type is None or sc.column_type.element is None:
            return _CT_NULL
        return sc.column_type.element  # ColumnType

    _variadic_any = (
        ParameterSpec(name="arg0", type_family="any"),
        ParameterSpec(name="args", type_family="any", variadic=True, optional=True),
    )

    return [
        FunctionDefinition(
            name="IP_TRUNC",
            aliases=(),
            category="utility",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Network address of an IPv4 address for a given prefix length.",
            documentation=(
                "Applies a network mask to an IPv4 address, returning the network "
                "address: `IP_TRUNC(ip, 24)` on `192.168.1.1` returns `192.168.1.0`. "
                "The operation is a bitwise AND with the netmask for the prefix. "
                "Name and signature follow BigQuery's NET.IP_TRUNC — the prefix is an "
                "argument because an Opteryx IPv4 address carries no prefix length of "
                "its own, unlike a PostgreSQL `inet`."
            ),
            overloads=(
                FunctionOverload(
                    id="IP_TRUNC_2",
                    parameters=(
                        ParameterSpec(name="ip", type_family="integer"),
                        ParameterSpec(name="prefix", type_family="integer"),
                    ),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_IPV4),
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                    ),
                ),
            ),
        ),
        FunctionDefinition(
            name="GREATEST",
            aliases=(),
            category="utility",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Return maximum element of an array.",
            documentation="Returns the maximum element from an array column.",
            overloads=(
                FunctionOverload(
                    id="GREATEST_1",
                    parameters=(ParameterSpec(name="arr", type_family="array"),),
                    return_spec=ReturnSpec(mode="resolver", resolver=_element_type_return),
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=4482220.29,
                    ),
                ),
            ),
        ),
        FunctionDefinition(
            name="LEAST",
            aliases=(),
            category="utility",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Return minimum element of an array.",
            documentation="Returns the minimum element from an array column.",
            overloads=(
                FunctionOverload(
                    id="LEAST_1",
                    parameters=(ParameterSpec(name="arr", type_family="array"),),
                    return_spec=ReturnSpec(mode="resolver", resolver=_element_type_return),
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=4419443.37,
                    ),
                ),
            ),
        ),
        FunctionDefinition(
            name="SORT",
            aliases=(),
            category="utility",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Sort an array.",
            documentation="Returns a sorted version of an array column.",
            overloads=(
                FunctionOverload(
                    id="SORT_1",
                    parameters=(ParameterSpec(name="arr", type_family="array"),),
                    return_spec=ReturnSpec(mode="same_as_arg", arg_index=0),
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=4.92,
                    ),
                ),
            ),
        ),
        *_higher_order_functions(),
    ]


def _higher_order_functions() -> List[FunctionDefinition]:
    """TRANSFORM / FILTER / ANY_MATCH / ALL_MATCH (docs/ARRAY_LAMBDA_DESIGN.md).

    Registered so they are listed and documented like every other function. They
    are BOUND by the binder's higher-order arm (opteryx/planner/binder/higher_order.py),
    which runs before catalog resolution and types the result from the lambda's
    body - a lambda has no bound column for overload resolution to read. The return
    specs below state that same typing for the catalog's readers."""

    def _transform_return(arg_nodes):
        """ARRAY of the lambda body's type."""
        return _CT_ARRAY(arg_nodes[1].centre.schema_column.column_type)

    _arr = ParameterSpec(
        name="arr", type_family="array", documentation="The array whose elements the lambda reads."
    )

    def _lambda(what: str) -> ParameterSpec:
        return ParameterSpec(
            name="lambda",
            type_family="lambda",
            documentation=(
                f"`LAMBDA x : {what}` - `x` is one element of `arr`; the body may also read "
                "the row's other columns."
            ),
        )

    def _definition(name, summary, documentation, body, return_spec):
        return FunctionDefinition(
            name=name,
            aliases=(),
            category="array",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary=summary,
            documentation=documentation,
            overloads=(
                FunctionOverload(
                    id=f"{name}_1",
                    parameters=(_arr, _lambda(body)),
                    return_spec=return_spec,
                    kernel=KernelSpec(engine="draken", id="array_lambda"),
                ),
            ),
        )

    return [
        _definition(
            "TRANSFORM",
            "Apply a lambda to every element of an array.",
            "Builds an array of the same length as `arr`, each element replaced by the "
            "lambda's result for it. A NULL array gives NULL; a NULL element is passed to "
            "the lambda like any other.",
            "expression",
            ReturnSpec(mode="resolver", resolver=_transform_return),
        ),
        _definition(
            "FILTER",
            "Keep the elements of an array for which a lambda is true.",
            "Keeps the elements of `arr` for which the lambda is TRUE, in order. An "
            "element whose lambda result is NULL is dropped, as `WHERE` drops a row. A "
            "NULL array gives NULL.",
            "condition",
            ReturnSpec(mode="same_as_arg", arg_index=0),
        ),
        _definition(
            "ANY_MATCH",
            "True if a lambda is true for any element of an array.",
            "TRUE if the lambda is TRUE for any element; otherwise NULL if it is NULL for "
            "any element; otherwise FALSE. An empty array gives FALSE, a NULL array NULL.",
            "condition",
            ReturnSpec(mode="fixed", fixed_type=_CT_BOOLEAN),
        ),
        _definition(
            "ALL_MATCH",
            "True if a lambda is true for every element of an array.",
            "FALSE if the lambda is FALSE for any element; otherwise NULL if it is NULL "
            "for any element; otherwise TRUE. An empty array gives TRUE, a NULL array NULL.",
            "condition",
            ReturnSpec(mode="fixed", fixed_type=_CT_BOOLEAN),
        ),
    ]


def get_builtin_array_misc_functions() -> List[FunctionDefinition]:
    """Array membership tests and miscellaneous column-level functions.

    These functions are grouped with utility functions per the requested merge.
    """
    # Parameter short-hands
    _any = ParameterSpec(name="val", type_family="any")

    # ARRAY_CONTAINS / _ANY / _ALL were removed: the operator spellings
    # (`item = ANY(arr)`, `arr @> (…)`, `arr @>> (…)`) are the supported
    # surface and reach the very same draken kernels through their own
    # bind-time lowerings in compiled_expression.pyx. The function names were
    # pure duplicate surface area.
    # GENERATE_SERIES's three arities are three OVERLOADS, not one variadic
    # signature, because the single-argument form means something different from
    # the others: GENERATE_SERIES(10) is GENERATE_SERIES(1, 10) — the lone
    # argument is the END, not the start. A variadic `stop, [start], [step]`
    # could not say that.
    #
    # Overload ids are GENERATE_SERIES_1/_2/_3 so that each resolves to
    # `draken_generate_series_{n}` in kernel_registry.cpp — the arity-suffixed
    # names the bind-time resolver probes (draken_{overload_id.lower()}).
    #
    # Every parameter is `constant_only`. A per-row series would give each row an
    # array of a different length, driven by column values with no bound, which is
    # a different computation rather than this one relaxed. The declaration is
    # ENFORCED at lowering (compiled_expression.pyx), so a column argument is
    # refused by name rather than silently taking row 0's value.
    #
    # `integer`, not `numeric`: the TABLE spelling
    # (`FROM GENERATE_SERIES(...) AS g`, opteryx/utils/series.py) also accepts
    # floats, deciding the last element's membership by an accumulate-and-
    # tolerance rule. A second implementation of a fuzzy boundary is how two
    # spellings of one name start disagreeing at the edges, so the scalar form
    # takes integers and a float argument is refused at bind time.
    _gs_docs = (
        "Builds the series as an ARRAY in a single row. `GENERATE_SERIES(10)` "
        "starts at 1; `GENERATE_SERIES(1, 10)` and `GENERATE_SERIES(1, 10, 2)` "
        "start where they say. `stop` is included when it falls on a step "
        "boundary. A step pointing away from `stop` yields an EMPTY array; a step "
        "of zero is refused. Arguments must be CONSTANTS. With DATE or TIMESTAMP "
        "bounds and an INTERVAL step - `GENERATE_SERIES(CAST('2025-01-01' AS "
        "TIMESTAMP), CAST('2025-01-02' AS TIMESTAMP), INTERVAL '5' MINUTE)` - the "
        "result is an ARRAY<TIMESTAMP>; a DATE bound is midnight of its day and a "
        "month step clamps the day and carries the clamp forward (31 Jan, 28 Feb, "
        "28 Mar), as DuckDB does. A NULL integer bound gives a NULL array. The scalar "
        "form holds at most 1,000,000 elements. To get one ROW "
        "per value instead - which is what gap-filling and joining against a dense "
        "axis need - use the table spelling, `FROM GENERATE_SERIES(1, 10) AS g`, "
        "which also accepts floats and string dates. Without an alias the table "
        "spelling's column is named `generate_series`."
    )
    _gs_start = ParameterSpec(
        name="start", type_family="integer", constant_only=True,
        documentation="First value of the series.",
    )
    _gs_stop = ParameterSpec(
        name="stop", type_family="integer", constant_only=True,
        documentation="Last value of the series, included when it falls on a step boundary.",
    )
    _gs_step = ParameterSpec(
        name="step", type_family="integer", constant_only=True,
        documentation="Distance between consecutive values; may be negative, never zero.",
    )

    # The temporal spelling takes DATE or TIMESTAMP bounds (`datetime`) and an
    # INTERVAL step; the integer overloads above reject those families, so the
    # two sets never compete for the same call.
    _gs_ts_start = ParameterSpec(
        name="start", type_family="datetime", constant_only=True,
        documentation="First value of the series (a DATE is midnight of its day).",
    )
    _gs_ts_stop = ParameterSpec(
        name="stop", type_family="datetime", constant_only=True,
        documentation="Last value of the series, included when the step lands on it.",
    )
    _gs_ts_step = ParameterSpec(
        name="step", type_family="interval", constant_only=True,
        documentation="Distance between consecutive values; may be negative, never zero.",
    )

    def _generate_series_overload(overload_id, params, cost, element=_CT_INT64):
        return FunctionOverload(
            id=overload_id,
            parameters=params,
            return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_ARRAY(element)),
            kernel=KernelSpec(
                engine="draken",
                id="default",
                cost_us_per_million=cost,
            ),
        )

    return [
        FunctionDefinition(
            name="GENERATE_SERIES",
            aliases=(),
            category="utility",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Build an array of evenly spaced integers or timestamps.",
            documentation=_gs_docs,
            overloads=(
                _generate_series_overload("GENERATE_SERIES_1", (_gs_stop,), 120.0),
                _generate_series_overload("GENERATE_SERIES_2", (_gs_start, _gs_stop), 130.0),
                _generate_series_overload(
                    "GENERATE_SERIES_3", (_gs_start, _gs_stop, _gs_step), 140.0),
                # Id is the kernel name (draken_generate_series_timestamp), not an arity.
                _generate_series_overload(
                    "GENERATE_SERIES_TIMESTAMP", (_gs_ts_start, _gs_ts_stop, _gs_ts_step),
                    400.0, element=_CT_TIMESTAMP()),
            ),
        ),
        _make(
            "JSONB_OBJECT_KEYS",
            # A key is text, not a JSON value: NVARCHAR, as `->>` yields. (VARIANT is
            # JSON text, and a bare key such as `name` is not.)
            _CT_ARRAY(_CT_NVARCHAR),
            # "string", not "any": it parses its argument as a JSON document, so
            # a non-string never worked — it failed inside the native engine as
            # `ExprMultiProjectOperator: error code 1`, which names nothing the
            # caller can act on. JSON documents arrive as VARCHAR/VARBINARY.
            (
                ParameterSpec(
                    name="json",
                    type_family="string",
                    # And it must PARSE as JSON. `string` alone made every VARCHAR
                    # a legal argument, and most of them fail at execution with a
                    # raw `jsonb_object_keys: invalid JSON`.
                    value_format="json",
                    documentation=(
                        "Must be text that parses as a JSON object; other input is "
                        "rejected at execution."
                    ),
                ),
            ),
            cost=590.21,
            summary="Extract keys from JSON object.",
        ),
        _make(
            "HUMANIZE",
            _CT_VARCHAR,
            # `mode` names the scale system to render into — a CLOSED set
            # ('words' | 'compact' | 'bytes' | 'si' | 'time' | 'clock' |
            # 'percent' | 'odds'), consumed at bind time into the kernel's
            # binary_op_ctx.op_code and never pushed as an operand. The
            # authoritative spelling table is _HUMANIZE_MODES in
            # compiled_expression.pyx, which is also what rejects an unknown
            # mode — at PLAN time, before a row is touched.
            (
                ParameterSpec(name="val", type_family="numeric"),
                ParameterSpec(
                    name="mode",
                    type_family="string",
                    optional=True,
                    constant_only=True,
                    domain=(
                        "words", "compact", "bytes", "si",
                        "time", "clock", "percent", "odds",
                    ),
                    documentation=(
                        "Scale system to render into: 'words' (default), 'compact', "
                        "'bytes', 'si', 'time', 'clock', 'percent' or 'odds'."
                    ),
                ),
            ),
            cost=107778.29,
            summary="Format number in human-readable form.",
            documentation=(
                "Format number in human-readable form. The default 'words' mode "
                "spells out whole units: a number below 1,000 prints as itself, "
                "larger ones as thousand, million, billion or trillion to one "
                "decimal place, and a value that rounds to 1,000.0 of a unit moves "
                "to the next (999,999 is '1.0 million')."
            ),
        ),
        FunctionDefinition(
            "COSINE_SIMILARITY",
            aliases=(),
            category="array",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Cosine similarity between the embeddings of two texts.",
            documentation="Embeds both texts with the active embedding provider and returns their cosine similarity.",
            overloads=(
                FunctionOverload(
                    id="COSINE_SIMILARITY_TEXT",
                    parameters=(
                        ParameterSpec(name="arr", type_family="string"),
                        ParameterSpec(name="vec", type_family="string"),
                    ),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_FLOAT64),
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=893647.14,
                    ),
                ),
                # The text column's embedding index, put there by the binder (RAG design
                # §6.2): the stored vectors are read and only the query is embedded.
                FunctionOverload(
                    id="COSINE_SIMILARITY_INDEX",
                    parameters=(
                        ParameterSpec(name="index", type_family="vector"),
                        ParameterSpec(name="query", type_family="string"),
                    ),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_FLOAT64),
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=1_000.0,
                    ),
                ),
            ),
        ),
        FunctionDefinition(
            "COSINE_DISTANCE",
            aliases=(),
            category="array",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Cosine distance between the embeddings of two texts.",
            documentation=(
                "Embeds both texts with the active embedding provider and returns 1 - cosine "
                "similarity."
            ),
            overloads=(
                FunctionOverload(
                    id="COSINE_DISTANCE_TEXT",
                    parameters=(
                        ParameterSpec(name="arr", type_family="string"),
                        ParameterSpec(name="vec", type_family="string"),
                    ),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_FLOAT64),
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=884934.76,
                    ),
                ),
                FunctionOverload(
                    id="COSINE_DISTANCE_INDEX",
                    parameters=(
                        ParameterSpec(name="index", type_family="vector"),
                        ParameterSpec(name="query", type_family="string"),
                    ),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_FLOAT64),
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=1_000.0,
                    ),
                ),
            ),
        ),
    ]
