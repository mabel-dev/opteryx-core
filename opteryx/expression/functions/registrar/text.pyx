"""
Text registrar: combined core text + extended text function definitions.

This module provides two public getters:
- get_builtin_text_functions()
- get_builtin_text_extended_functions()

They return lists of FunctionDefinition objects wired to the implementation
callables in opteryx.expression.functions.implementations.text.
"""

from typing import List

from opteryx.expression.functions import (
    FunctionDefinition,
    FunctionOverload,
    KernelSpec,
    LifecycleSpec,
    ParameterSpec,
    ReturnSpec,
)
# LogicalCategory imported via __init__.pyx (textually included); canonical ColumnTypes also in scope.


# The string transforms (case, REVERSE, SUBSTRING/LEFT/RIGHT, REPLACE, REGEXP_REPLACE,
# REGEXP_EXTRACT, TRIM, PAD)
# keep their input's string type — their kernels preserve the tag, so an NVARCHAR
# in is an NVARCHAR out and a VARBINARY in is a VARBINARY out. Declaring a fixed
# VARCHAR made the bound type disagree with the vector: `REVERSE(nv) || nv` was
# refused as VARCHAR || NVARCHAR, and a constant-folded NVARCHAR result was
# rebuilt as a VARCHAR literal. Argument 0 is always a typed string (an untyped
# NULL is refused by the `string` family), so it is the result type.
_SAME_STRING_TYPE = ReturnSpec(mode="same_as_arg", arg_index=0)



def _native_only_affix(name, summary, cost):
    """`_STARTS_WITH` / `_ENDS_WITH` and their `_CI_` forms — the optimizer's
    `LIKE 'x%'` / `LIKE '%x'` rewrites. c-native only: compiled_expression lowers
    them to draken_starts_with / draken_ends_with (its `_affix_map`), so there is
    no Python kernel. The nanobind vector_starts_with /
    vector_ends_with this used to point at were never dispatched (traced
    2026-10-06 over the sql and battery suites) and are deleted."""
    return FunctionDefinition(
        name=name,
        aliases=(),
        category="misc",
        volatility="immutable",
        deterministic=True,
        lifecycle=LifecycleSpec(status="active"),
        summary=summary,
        documentation=summary,
        overloads=(
            FunctionOverload(
                id=f"{name}_default",
                parameters=(
                    ParameterSpec(name="haystack", type_family="string"),
                    ParameterSpec(name="needle", type_family="string", constant_only=True),
                ),
                return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_BOOLEAN),
                kernel=KernelSpec(
                    engine="draken",
                    id="default",
                    cost_us_per_million=cost,
                ),
            ),
        ),
    )

def get_builtin_text_functions() -> List[FunctionDefinition]:
    """
    Core text functions (UPPER, LOWER, LENGTH, CONCAT, SUBSTRING, ...).

    """

    # Parameter shortcuts
    _str = ParameterSpec(name="str", type_family="string")
    _string = ParameterSpec(name="string", type_family="string")

    return [
        _make(
            "UPPER",
            None,
            (_str,),
            aliases=("UCASE",),
            category="text",
            return_spec=_SAME_STRING_TYPE,
            engine="draken",
            summary="Convert string to uppercase.",
            cost=6551.57,
        ),
        _make(
            "LOWER",
            None,
            (_str,),
            aliases=("LCASE",),
            category="text",
            return_spec=_SAME_STRING_TYPE,
            engine="draken",
            summary="Convert string to lowercase.",
            cost=6415.14,
        ),
        FunctionDefinition(
            name="LENGTH",
            aliases=("CHAR_LENGTH", "CHARACTER_LENGTH"),
            category="text",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Return length of string or number of elements in an array.",
            documentation=None,
            overloads=(
                FunctionOverload(
                    id="LENGTH_string",
                    parameters=(_string,),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_INT64),
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=483.89,
                    ),
                ),
                FunctionOverload(
                    id="LENGTH_array",
                    parameters=(ParameterSpec(name="arr", type_family="array"),),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_INT64),
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=338.01,
                    ),
                ),
            ),
        ),
        FunctionDefinition(
            name="OCTET_LENGTH",
            aliases=("BYTE_LENGTH",),
            category="text",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Return the number of bytes in a string, regardless of string type.",
            documentation=None,
            overloads=(
                FunctionOverload(
                    id="OCTET_LENGTH_string",
                    parameters=(_string,),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_INT64),
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=414.54,
                    ),
                ),
            ),
        ),
        _make(
            "INITCAP",
            None,
            (_string,),
            aliases=("TITLE",),
            category="text",
            return_spec=_SAME_STRING_TYPE,
            engine="draken",
            summary="Capitalize first letter of each word.",
            cost=13268.63,
        ),
        _make(
            "REVERSE",
            None,
            (_string,),
            category="text",
            return_spec=_SAME_STRING_TYPE,
            engine="draken",
            summary="Reverse a string.",
            cost=6277.98,
        ),
        _make(
            "SOUNDEX",
            _CT_VARCHAR,
            (_string,),
            category="text",
            engine="draken",
            summary="Return Soundex code of string.",
            cost=21658.11,
        ),
        FunctionDefinition(
            name="CONCAT",
            aliases=(),
            category="text",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Concatenate strings.",
            documentation="Concatenates multiple string arguments into a single string. NULL arguments are skipped, unlike the `||` operator, where any NULL operand makes the result NULL.",
            # ONE OVERLOAD PER STRING TYPE. CONCAT concatenates a single string
            # type; VARCHAR, NVARCHAR and VARBINARY each get their own overload so
            # the catalog states two things the old single `any`-typed overload
            # could not. First, HOMOGENEITY: mixed operands match no overload and
            # are refused by resolution, rather than binding and then failing
            # further down. Second, the RETURN TYPE: it is the operand type, not a
            # hardcoded VARCHAR — `CONCAT(b'a', b'b')` is VARBINARY, the same
            # answer `b'a' || b'b'` gives, and the two spellings agreeing is the
            # whole point since one desugars into the other.
            #
            # The old overload typed every parameter `any`, which coerced
            # non-strings to VARCHAR — `CONCAT(id, name)` worked. That is
            # deliberately gone (architect, 2026-08-09): the cast is now the
            # caller's to write, `CONCAT(CAST(id AS VARCHAR), name)`, matching `||`,
            # which never coerced. See
            # RATIFIED/string-concatenation-requires-homogeneous-string-types.
            overloads=(
                FunctionOverload(
                    id="CONCAT_varchar",
                    parameters=(
                        ParameterSpec(name="str1", type_family="varchar"),
                        ParameterSpec(name="str2", type_family="varchar"),
                        ParameterSpec(name="strs", type_family="varchar", variadic=True, optional=True),
                    ),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_VARCHAR),
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        # No draken_concat kernel exists — the optimizer (predicate_rewriter.py)
                        # always rewrites CONCAT(a, b, ...) to a || b || ... (StringConcat) chains
                        # before execution. A stray CONCAT that reaches the executor (e.g.
                        # DISABLE_OPTIMIZER=1) has no kernel and is refused at plan time.
                        cost_us_per_million=523.0,
                    ),
                ),
                FunctionOverload(
                    id="CONCAT_nvarchar",
                    parameters=(
                        ParameterSpec(name="str1", type_family="nvarchar"),
                        ParameterSpec(name="str2", type_family="nvarchar"),
                        ParameterSpec(name="strs", type_family="nvarchar", variadic=True, optional=True),
                    ),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_NVARCHAR),
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=523.0,
                    ),
                ),
                FunctionOverload(
                    id="CONCAT_varbinary",
                    parameters=(
                        ParameterSpec(name="str1", type_family="varbinary"),
                        ParameterSpec(name="str2", type_family="varbinary"),
                        ParameterSpec(name="strs", type_family="varbinary", variadic=True, optional=True),
                    ),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_VARBINARY),
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=523.0,
                    ),
                ),
            ),
        ),
        FunctionDefinition(
            name="SUBSTRING",
            aliases=("SUBSTR",),
            category="text",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Extract substring.",
            documentation="Extracts a substring starting at the specified position with optional length.",
            overloads=(
                FunctionOverload(
                    id="SUBSTRING_2",
                    parameters=(
                        _string,
                        ParameterSpec(name="from_pos", type_family="integer"),
                    ),
                    return_spec=_SAME_STRING_TYPE,
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=9236.83,
                    ),
                ),
                FunctionOverload(
                    id="SUBSTRING_3",
                    parameters=(
                        _string,
                        ParameterSpec(name="from_pos", type_family="integer"),
                        ParameterSpec(name="count", type_family="integer"),
                    ),
                    return_spec=_SAME_STRING_TYPE,
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=8114.72,
                    ),
                ),
            ),
        ),
        _make(
            "LEFT",
            None,
            (
                _string,
                ParameterSpec(name="length", type_family="integer"),
            ),
            return_spec=_SAME_STRING_TYPE,
            engine="draken",
            summary="Extract leftmost characters.",
            cost=8227.49,
        ),
        _make(
            "RIGHT",
            None,
            (
                _string,
                ParameterSpec(name="length", type_family="integer"),
            ),
            return_spec=_SAME_STRING_TYPE,
            engine="draken",
            summary="Extract rightmost characters.",
            cost=8458.26,
        ),
        _native_only_affix("_STARTS_WITH", "Internal prefix match (case-sensitive).", 2862.78),
        _native_only_affix("_CI_STARTS_WITH", "Internal prefix match (case-insensitive).", 1746.19),
        _native_only_affix("_ENDS_WITH", "Internal suffix match (case-sensitive).", 2892.33),
        _native_only_affix("_CI_ENDS_WITH", "Internal suffix match (case-insensitive).", 1734.30),
    ]


def get_builtin_text_extended_functions() -> List[FunctionDefinition]:
    """
    Extended text functions (CONCAT_WS, POSITION, TRIM/LTRIM/RTRIM, REPLACE, REGEXP_REPLACE, etc.)
    Combined with the core group in one module for maintainability.
    """

    def _split_return_type(arg_nodes):
        """SPLIT(str, delim[, limit]): ARRAY<element> where element is the input's
        OWN string type.

        The parts are substrings of the input, so the element type is fixed and
        knowable — it is whatever string family went in. The draken_split kernel tags
        the child with `str->type` for exactly this reason; these two must agree.
        VARIANT would be a lie that also strands the result (VARIANT has no
        gather/compare path, so it could not survive an ORDER BY or join).
        """
        sc = arg_nodes[0].schema_column if arg_nodes else None
        elem = sc.column_type if sc is not None else None
        if elem is None:
            # Unbound/unknown operand — the kernel still emits the input's type, but
            # the binder cannot name it here. VARCHAR is the only string type a
            # SPLIT operand can be by default.
            elem = _CT_VARCHAR
        return (_CT_ARRAY(elem), elem)

    # Parameter shortcuts
    _string = ParameterSpec(name="string", type_family="string")
    # draken_split reads the delimiter once, as a scalar; an empty one is refused at
    # compile time (compiled_expression.pyx)
    _split_delimiter = ParameterSpec(
        name="delimiter",
        type_family="string",
        constant_only=True,
        documentation="The string to split on; must not be empty.",
    )
    # REGEXP_REPLACE runs on tyran (docs/TYRAN_REGEX_ENGINE_DESIGN.md): the binder
    # compiles the constant pattern and replacement and lowers the call to
    # _TYRAN_REPLACE.
    _pattern = ParameterSpec(
        name="pattern",
        type_family="string",
        constant_only=True,
        value_format="regex",
        documentation=(
            "A regular expression in RE2 syntax, matched over bytes: `.` and a class "
            "member are one byte. Flags are written inline, as `(?i)` (ASCII only). "
            "Unicode classes (`\\p{...}`) and non-ASCII characters inside `[...]` are refused."
        ),
    )
    _replacement = ParameterSpec(
        name="replacement",
        type_family="string",
        constant_only=True,
        documentation=(
            "The text each match is replaced with. `\\0` is the whole match and "
            "`\\1` to `\\9` are capture groups, `\\\\` is a backslash; any other backslash sequence is refused."
        ),
    )
    _compiled_program = ParameterSpec(
        name="compiled_program", type_family="binary", constant_only=True
    )
    _group = ParameterSpec(
        name="group",
        type_family="integer",
        constant_only=True,
        documentation="The capture group to return: 0 is the whole match, 1 the first group.",
    )
    _search = ParameterSpec(name="search", type_family="string")

    # SQL-92's `TRIM([LEADING|TRAILING|BOTH] <chars> FROM <str>)` — the dialect
    # parses it and logical_planner_builders.trim_string maps the three directions
    # onto TRIM/LTRIM/RTRIM with the characters as a second argument, so this
    # parameter is what makes that spelling reachable. It is also the call form,
    # `TRIM(s, 'ab')`, which is how Postgres and DuckDB spell the same thing.
    #
    # A SET OF CHARACTERS, not a substring: `TRIM(BOTH 'ab' FROM 'baXab')` is 'X'
    # (architect ruling, 2026-08-10). Empty set strips nothing.
    #
    # `constant_only` is load-bearing, not decoration. draken_trim is
    # SHAPE-PRESERVING — it computes the trimmed range ONCE per physical unique
    # value and carries the input's selection and validity onto the result — and
    # that is sound only while the trimmed range is a function of the value's bytes
    # alone. A per-ROW character set would make it a function of the row too.
    # `constant_only` is enforced at BIND (compiled_expression.pyx), which is where
    # a caller gets a message naming the argument; draken_trim refuses a non-constant
    # set as well, because it is a C ABI kernel with callers that never pass through
    # the binder.
    _trim_characters = ParameterSpec(
        name="characters",
        type_family="string",
        optional=True,
        constant_only=True,
        documentation=(
            "The SET of characters to strip, not a substring to match: "
            "`TRIM(BOTH 'ab' FROM 'baXab')` is `X`. Must be constant. Omitted, "
            "ASCII whitespace is stripped. Over an NVARCHAR operand the set is "
            "matched by codepoint, so a multibyte character can never be split."
        ),
    )

    return [
        FunctionDefinition(
            name="CONCAT_WS",
            aliases=(),
            category="text",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Concatenate strings with separator.",
            documentation=(
                "Concatenates strings, putting the separator between each pair. NULL values "
                "are skipped, along with the separator they would have brought; if every "
                "value is NULL the result is an empty string. A NULL separator makes the "
                "result NULL. `CONCAT_WS(separator, array)` joins the elements of an array of "
                "strings the same way, skipping NULL elements; a NULL or empty array gives "
                "an empty string. Numbers and other types must be cast to a string first."
            ),
            # One overload per string type, as CONCAT — and the SEPARATOR is bound
            # by the same rule, because it is concatenated into the result like any
            # other operand. `CONCAT_WS('-', b'a', b'b')` is refused: a VARCHAR
            # separator against VARBINARY values is exactly the mix the ruling
            # forbids, and it would desugar into a mixed `||` chain.
            overloads=(
                FunctionOverload(
                    id="CONCAT_WS_varchar",
                    parameters=(
                        ParameterSpec(name="separator", type_family="varchar"),
                        ParameterSpec(name="str1", type_family="varchar"),
                        ParameterSpec(name="strs", type_family="varchar", variadic=True, optional=True),
                    ),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_VARCHAR),
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        # No draken_concat_ws kernel exists — every arity is rewritten by the
                        # optimizer (predicate_rewriter.py) to a StringConcat chain before
                        # execution; see CONCAT's kernel comment above.
                        cost_us_per_million=587.0,
                    ),
                ),
                FunctionOverload(
                    id="CONCAT_WS_nvarchar",
                    parameters=(
                        ParameterSpec(name="separator", type_family="nvarchar"),
                        ParameterSpec(name="str1", type_family="nvarchar"),
                        ParameterSpec(name="strs", type_family="nvarchar", variadic=True, optional=True),
                    ),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_NVARCHAR),
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=587.0,
                    ),
                ),
                FunctionOverload(
                    id="CONCAT_WS_varbinary",
                    parameters=(
                        ParameterSpec(name="separator", type_family="varbinary"),
                        ParameterSpec(name="str1", type_family="varbinary"),
                        ParameterSpec(name="strs", type_family="varbinary", variadic=True, optional=True),
                    ),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_VARBINARY),
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=587.0,
                    ),
                ),
                FunctionOverload(
                    id="CONCAT_WS_array_varchar",
                    parameters=(
                        ParameterSpec(name="separator", type_family="varchar"),
                        ParameterSpec(name="array", type_family="array<varchar>"),
                    ),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_VARCHAR),
                    kernel=KernelSpec(
                        engine="draken",
                        id="array",
                        cost_us_per_million=587.0,
                    ),
                ),
                FunctionOverload(
                    id="CONCAT_WS_array_nvarchar",
                    parameters=(
                        ParameterSpec(name="separator", type_family="nvarchar"),
                        ParameterSpec(name="array", type_family="array<nvarchar>"),
                    ),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_NVARCHAR),
                    kernel=KernelSpec(
                        engine="draken",
                        id="array",
                        cost_us_per_million=587.0,
                    ),
                ),
                FunctionOverload(
                    id="CONCAT_WS_array_varbinary",
                    parameters=(
                        ParameterSpec(name="separator", type_family="varbinary"),
                        ParameterSpec(name="array", type_family="array<varbinary>"),
                    ),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_VARBINARY),
                    kernel=KernelSpec(
                        engine="draken",
                        id="array",
                        cost_us_per_million=587.0,
                    ),
                ),
            ),
        ),
        FunctionDefinition(
            name="SPLIT",
            aliases=(),
            category="text",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Split string into array.",
            documentation=(
                "Splits a string into an array using the specified delimiter. The "
                "resulting array is subscripted ZERO-based, with negative indexes "
                "counting back from the end: SPLIT('a.b.c.d','.')[0] is 'a', [1] is "
                "'b' and [-1] is 'd'. Most SQL dialects index from 1, so a query "
                "ported from one of those returns the wrong element rather than an "
                "error - an out-of-range index gives NULL, not a failure."
            ),
            overloads=(
                FunctionOverload(
                    id="SPLIT_2",
                    parameters=(
                        _string,
                        _split_delimiter,
                    ),
                    return_spec=ReturnSpec(mode="resolver", resolver=_split_return_type),
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=531.0,
                    ),
                ),
                FunctionOverload(
                    id="SPLIT_3",
                    parameters=(
                        _string,
                        _split_delimiter,
                        ParameterSpec(
                            name="limit",
                            type_family="integer",
                            constant_only=True,
                            minimum=1,
                            documentation="The most splits to make; at least 1. NULL means no limit.",
                        ),
                    ),
                    return_spec=ReturnSpec(mode="resolver", resolver=_split_return_type),
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=589.0,
                    ),
                ),
            ),
        ),
        FunctionDefinition(
            name="POSITION",
            aliases=(),
            category="text",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Find position of substring.",
            documentation="Returns the starting position (1-based) of substring in string, or 0 if not found.",
            overloads=(
                FunctionOverload(
                    id="POSITION_2",
                    parameters=(
                        ParameterSpec(name="sub", type_family="string"),
                        _string,
                    ),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_INT64),
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=3378.43,
                    ),
                ),
            ),
        ),
        _make(
            "REPLACE",
            None,
            (
                _string,
                _search,
                ParameterSpec(name="replace_val", type_family="string"),
            ),
            return_spec=_SAME_STRING_TYPE,
            engine="draken",
            summary="Replace all occurrences.",
            cost=9169.95,
        ),
        FunctionDefinition(
            name="REGEXP_REPLACE",
            aliases=("REGEX_REPLACE",),
            category="text",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Replace using regex pattern.",
            documentation="Replaces all matches of a regular expression pattern with a replacement string.",
            overloads=(
                FunctionOverload(
                    id="REGEXP_REPLACE_3",
                    parameters=(
                        _string,
                        _pattern,
                        _replacement,
                    ),
                    return_spec=_SAME_STRING_TYPE,
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=34846.04,
                    ),
                ),
            ),
        ),
        FunctionDefinition(
            name="_TYRAN_REPLACE",
            aliases=(),
            category="text",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Replace regex matches using a compiled tyran program.",
            documentation="Internal: REGEXP_REPLACE calls the binder compiled to a tyran program.",
            overloads=(
                FunctionOverload(
                    id="_TYRAN_REPLACE_2",
                    parameters=(
                        _string,
                        _compiled_program,
                    ),
                    return_spec=_SAME_STRING_TYPE,
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=34846.04,
                    ),
                ),
            ),
        ),
        FunctionDefinition(
            name="REGEXP_EXTRACT",
            aliases=(),
            category="text",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Extract the first regex match.",
            documentation=(
                "Returns a capture group of the first match of a regular expression: the "
                "first group when the pattern has groups, otherwise the whole match. NULL "
                "when nothing matches or the group took no part in the match."
            ),
            overloads=(
                FunctionOverload(
                    id="REGEXP_EXTRACT_2",
                    parameters=(_string, _pattern),
                    return_spec=_SAME_STRING_TYPE,
                    kernel=KernelSpec(engine="draken", id="default", cost_us_per_million=28760.05),
                ),
                FunctionOverload(
                    id="REGEXP_EXTRACT_3",
                    parameters=(_string, _pattern, _group),
                    return_spec=_SAME_STRING_TYPE,
                    kernel=KernelSpec(engine="draken", id="default", cost_us_per_million=28760.05),
                ),
            ),
        ),
        FunctionDefinition(
            name="_TYRAN_EXTRACT",
            aliases=(),
            category="text",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Extract a regex match using a compiled tyran program.",
            documentation="Internal: REGEXP_EXTRACT calls the binder compiled to a tyran program.",
            overloads=(
                FunctionOverload(
                    id="_TYRAN_EXTRACT_3",
                    parameters=(_string, _compiled_program, _group),
                    return_spec=_SAME_STRING_TYPE,
                    kernel=KernelSpec(engine="draken", id="default", cost_us_per_million=28760.05),
                ),
            ),
        ),
        FunctionDefinition(
            name="REGEXP_COUNT",
            aliases=(),
            category="text",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Count regex matches.",
            documentation=(
                "Returns the number of non-overlapping matches of a regular expression: "
                "the replacements REGEXP_REPLACE would make."
            ),
            overloads=(
                FunctionOverload(
                    id="REGEXP_COUNT_2",
                    parameters=(_string, _pattern),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_INT64),
                    kernel=KernelSpec(engine="draken", id="default", cost_us_per_million=25762.67),
                ),
            ),
        ),
        FunctionDefinition(
            name="_TYRAN_COUNT",
            aliases=(),
            category="text",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Count regex matches using a compiled tyran program.",
            documentation="Internal: REGEXP_COUNT calls the binder compiled to a tyran program.",
            overloads=(
                FunctionOverload(
                    id="_TYRAN_COUNT_2",
                    parameters=(_string, _compiled_program),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_INT64),
                    kernel=KernelSpec(engine="draken", id="default", cost_us_per_million=25762.67),
                ),
            ),
        ),
        FunctionDefinition(
            name="TRIM",
            aliases=(),
            category="text",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Remove leading and trailing whitespace.",
            documentation="Removes leading and trailing whitespace from string.",
            overloads=(
                FunctionOverload(
                    id="TRIM_1",
                    parameters=(_string, _trim_characters),
                    return_spec=_SAME_STRING_TYPE,
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=4610.05,
                    ),
                ),
            ),
        ),
        FunctionDefinition(
            name="LTRIM",
            aliases=(),
            category="text",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Remove leading whitespace.",
            documentation="Removes leading whitespace from string.",
            overloads=(
                FunctionOverload(
                    id="LTRIM_1",
                    parameters=(_string, _trim_characters),
                    return_spec=_SAME_STRING_TYPE,
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=3552.05,
                    ),
                ),
            ),
        ),
        FunctionDefinition(
            name="RTRIM",
            aliases=(),
            category="text",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Remove trailing whitespace.",
            documentation="Removes trailing whitespace from string.",
            overloads=(
                FunctionOverload(
                    id="RTRIM_1",
                    parameters=(_string, _trim_characters),
                    return_spec=_SAME_STRING_TYPE,
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=3764.16,
                    ),
                ),
            ),
        ),
        _make(
            "LEVENSHTEIN",
            _CT_INT64,
            (
                _string,
                ParameterSpec(name="str2", type_family="string"),
            ),
            engine="draken",
            category="text",
            summary="Compute Levenshtein distance.",
            cost=2276.09,
        ),
        FunctionDefinition(
            name="LPAD",
            aliases=(),
            category="text",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Left-pad string to width.",
            documentation="Pads string on the left with fill character to reach specified width.",
            overloads=(
                FunctionOverload(
                    id="LPAD_3",
                    parameters=(
                        _string,
                        # `width` and `fill` are CONSTANTS. left_pad/right_pad
                        # (implementations/text.pyx) read `width[0]` and
                        # `fill[0]` — the FIRST row's value — and apply it to
                        # every row, so a column-valued width or fill is a
                        # silent wrong answer, not an error. The catalog typed
                        # them as an ordinary `integer` and `varchar`, which is
                        # what let `RPAD('eta', 8, s_null)` be written at all.
                        ParameterSpec(name="width", type_family="integer", constant_only=True),
                        ParameterSpec(name="fill", type_family="string", constant_only=True),
                    ),
                    return_spec=_SAME_STRING_TYPE,
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=3554.95,
                    ),
                ),
            ),
        ),
        FunctionDefinition(
            name="RPAD",
            aliases=(),
            category="text",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Right-pad string to width.",
            documentation="Pads string on the right with fill character to reach specified width.",
            overloads=(
                FunctionOverload(
                    id="RPAD_3",
                    parameters=(
                        _string,
                        # `width` and `fill` are CONSTANTS. left_pad/right_pad
                        # (implementations/text.pyx) read `width[0]` and
                        # `fill[0]` — the FIRST row's value — and apply it to
                        # every row, so a column-valued width or fill is a
                        # silent wrong answer, not an error. The catalog typed
                        # them as an ordinary `integer` and `varchar`, which is
                        # what let `RPAD('eta', 8, s_null)` be written at all.
                        ParameterSpec(name="width", type_family="integer", constant_only=True),
                        ParameterSpec(name="fill", type_family="string", constant_only=True),
                    ),
                    return_spec=_SAME_STRING_TYPE,
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=3595.49,
                    ),
                ),
            ),
        ),
        FunctionDefinition(
            name="TO_CHAR",
            aliases=("CHR",),
            category="text",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Convert codepoint to character.",
            documentation="Converts an integer codepoint to its corresponding character.",
            overloads=(
                FunctionOverload(
                    id="TO_CHAR_1",
                    parameters=(
                        ParameterSpec(
                            name="num",
                            type_family="integer",
                            # A Unicode CODEPOINT, not an arbitrary integer. Typed
                            # as a plain `integer`, TO_CHAR(-303083) satisfied the
                            # signature and the kernel answered with a raw
                            # `ValueError: draken_to_char: codepoint -303083 is not
                            # a Unicode scalar value`.
                            minimum=0,
                            maximum=1114111,
                            documentation=(
                                "A Unicode codepoint in 0..1114111 (U+10FFFF). The surrogate "
                                "range 55296..57343 (U+D800..U+DFFF) is excluded as well — "
                                "those are not Unicode scalar values."
                            ),
                        ),
                    ),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_VARCHAR),
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=3475.73,
                    ),
                ),
            ),
        ),
        FunctionDefinition(
            name="TO_ASCII",
            aliases=("ASCII", "ORD"),
            category="text",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Convert character to codepoint.",
            documentation="Converts the first character of a string to its integer codepoint.",
            overloads=(
                FunctionOverload(
                    id="TO_ASCII_1",
                    parameters=(_string,),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_INT64),
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=493.54,
                    ),
                ),
            ),
        ),
        FunctionDefinition(
            name="BM25",
            aliases=(),
            category="text",
            volatility="stable",
            deterministic=False,
            lifecycle=LifecycleSpec(status="active"),
            summary="Rank rows by how well a column matches some words, by its text index.",
            documentation=(
                "Needs a text index (CREATE TEXT INDEX). A higher score is a better match: rare "
                "words count for more, and so does a word in a short text. `word*` scores every "
                "word that starts that way as one. No match scores 0, and no text is NULL. The "
                "whole table is measured, whatever the query filters. Only the first 16 "
                "characters of a word are searched."
            ),
            overloads=(
                # The binder makes it the sum of a `_BM25_TERM` for each word.
                FunctionOverload(
                    id="BM25",
                    parameters=(
                        _string,
                        ParameterSpec(name="words", type_family="string", constant_only=True),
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
            name="_BM25_TERM",
            aliases=(),
            category="text",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="One word's part of a BM25 score.",
            documentation=(
                "Internal. A row's words, the word, the rows holding it, the rows indexed and "
                "the words indexed."
            ),
            overloads=(
                FunctionOverload(
                    id="_BM25_TERM",
                    parameters=(
                        ParameterSpec(name="row_words", type_family="array"),
                        ParameterSpec(name="term", type_family="string"),
                        ParameterSpec(name="rows_with_term", type_family="integer"),
                        ParameterSpec(name="rows", type_family="integer"),
                        ParameterSpec(name="words", type_family="integer"),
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
            name="_MATCH_AGAINST",
            aliases=(),
            category="text",
            volatility="stable",
            deterministic=False,
            lifecycle=LifecycleSpec(status="active"),
            summary="Search a column by its text index or its embedding index.",
            documentation=(
                "The column must have a search index. Over a text index (CREATE TEXT INDEX), "
                "true when the row holds any of the words, and `word*` is any word that starts "
                "that way; IN BOOLEAN MODE takes `+word` (must be there) and `-word` (must not "
                "be). Only the first 16 characters of "
                "a word are indexed and searched. Over an embedding index (CREATE EMBEDDING "
                "INDEX), true when the cosine similarity of the stored embedding and the "
                "query's >= the `match_threshold` session variable (default 0.5); only the "
                "query is embedded, by the installed embedder, which must be the one the "
                "index was built with. A row with no text never matches."
            ),
            overloads=(
                # The binder puts the column's index in place of the column and refuses a
                # column without one (RAG design D-10).
                FunctionOverload(
                    id="_MATCH_AGAINST_INDEX",
                    parameters=(
                        ParameterSpec(name="index", type_family="vector"),
                        ParameterSpec(name="query", type_family="string"),
                    ),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_BOOLEAN),
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=1_000.0,
                    ),
                ),
                # Over a text index: the search as an expression, compiled in its place.
                FunctionOverload(
                    id="_MATCH_AGAINST_WORDS",
                    parameters=(ParameterSpec(name="found", type_family="boolean"),),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_BOOLEAN),
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=1_000.0,
                    ),
                ),
            ),
        ),
    ]


__all__ = [
    "get_builtin_text_functions",
    "get_builtin_text_extended_functions",
]
