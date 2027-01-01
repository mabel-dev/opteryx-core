"""Helpers for exporting IDE-style function signatures from the live catalog."""

from __future__ import annotations

import json
from collections import OrderedDict
from pathlib import Path
from typing import Any

from opteryx.expression.functions import FunctionDefinition
from opteryx.expression.functions import FunctionOverload
from opteryx.expression.functions import ParameterSpec
from opteryx.expression.functions import get_catalog
from opteryx.types.logical_type import serialize_column_type
from reference.function_examples import check_example_names
from reference.function_examples import examples_for

_TYPE_LABELS = {
    "any": "any",
    "array": "array",
    "boolean": "boolean",
    "integer": "integer",
    "numeric": "number",
    "string": "varchar",
    "temporal": "temporal",
    # DATE or TIMESTAMP. Exported under the existing `temporal` label so
    # consumers keyed on it keep working; `excludes` names TIME and INTERVAL.
    "datetime": "temporal",
    # The three string types as separate families (CONCAT/CONCAT_WS). `varchar`
    # deliberately shares the label the permissive `string` family already
    # exports — a consumer reading "varchar" gets the same answer either way.
    # `nvarchar` and `varbinary` are new labels, and they are the only way the
    # catalog can say that an overload takes ONE string type.
    "varchar": "varchar",
    "nvarchar": "nvarchar",
    "varbinary": "varbinary",
    # CONCAT_WS(separator, array): an array of one string type.
    "array<varchar>": "array<varchar>",
    "array<nvarchar>": "array<nvarchar>",
    "array<varbinary>": "array<varbinary>",
    # A `LAMBDA x : body` argument (TRANSFORM, FILTER, ANY_MATCH, ALL_MATCH).
    "lambda": "lambda",
}

_DOCUMENTATION_CATEGORIES = OrderedDict(
    [
        (
            "Conversion Functions",
            (
                "CAST",
                "TRY_CAST",
                "BOOLEAN",
                "VARBINARY",
                "INTEGER",
                "FLOAT",
                "VARCHAR",
                "TIMESTAMP",
                "HUMANIZE",
            ),
        ),
        (
            "Date & Time Functions",
            (
                "CURRENT_DATE",
                "CURRENT_TIME",
                "CURRENT_TIMESTAMP",
                "NOW",
                "DATE",
                "EXTRACT",
                "FORMAT_TIMESTAMP",
                "FORMAT_DATE",
                "TRUNC",
                "DATEDIFF",
                "TIMEDIFF",
                "TIME_BUCKET",
                "UNIXTIME",
                "FROM_UNIXTIME",
                "DATE_DIFF",
                "TIME_DIFF",
                "TO_UNIXTIME",
            ),
        ),
        (
            "Numeric Functions",
            (
                "ABS",
                "CEIL",
                "CEILING",
                "FLOOR",
                "ROUND",
                "TRUNC",
                "SIGN",
                "SQRT",
                "POWER",
                "LOG",
                "E",
                "PI",
                "PHI",
            ),
        ),
        (
            "String Functions",
            (
                "LENGTH",
                "UPPER",
                "LOWER",
                "TITLE",
                "INITCAP",
                "TRIM",
                "LTRIM",
                "RTRIM",
                "CONCAT",
                "CONCAT_WS",
                "SUBSTRING",
                "LEFT",
                "RIGHT",
                "REVERSE",
                "REPLACE",
                "REGEXP_REPLACE",
                "SPLIT",
                "POSITION",
                "LPAD",
                "RPAD",
                "ASCII",
                "CASE",
                "GET_STRING",
                "SOUNDEX",
                "LEVENSHTEIN",
                "MATCH",
            ),
        ),
        (
            "Array Functions",
            (
                "GREATEST",
                "LEAST",
                "SORT",
                "UNNEST",
                "TRANSFORM",
                "FILTER",
                "ANY_MATCH",
                "ALL_MATCH",
            ),
        ),
        (
            "Struct/JSON Functions",
            ("JSONB_OBJECT_KEYS",),
        ),
        (
            "Aggregate Functions",
            (
                "COUNT",
                "SUM",
                "AVG",
                "MIN",
                "MAX",
                "ARRAY_AGG",
                "ANY_VALUE",
                "APPROX_COUNT_DISTINCT",
                "APPROX_PERCENTILE",
            ),
        ),
        (
            "Hash & Encoding Functions",
            (
                "HASH",
                "MD5",
                "SHA1",
                "SHA224",
                "SHA256",
                "SHA384",
                "SHA512",
                "BASE64_ENCODE",
                "BASE64_DECODE",
                "BASE85_ENCODE",
                "BASE85_DECODE",
                "HEX_ENCODE",
                "HEX_DECODE",
            ),
        ),
        (
            "Text Similarity Functions",
            (
                "COSINE_SIMILARITY",
                "COSINE_DISTANCE",
            ),
        ),
        (
            "Utility Functions",
            (
                "COALESCE",
                "IFNULL",
                "IFNOTNULL",
                "NULLIF",
                "IIF",
                "RAND",
                "RANDOM",
                "NORMAL",
                "RANDOM_STRING",
                "GENERATE_SERIES",
                "CONNECTION_ID",
                "DATABASE",
                "USER",
                "GREATEST",
                "LEAST",
                "GET_STRING",
            ),
        ),
    ]
)

# _DOCUMENTATION_CATEGORIES groups names by SUBJECT, and a subject spans more
# than one callable namespace: a user reading "Date & Time Functions" expects
# CURRENT_DATE (a scalar function) and `x::TIMESTAMP` (a cast) in the same place.
# So some names above are deliberately NOT scalar functions, and the export
# machinery must not read their absence from the function catalog as a mistake.
#
# The danger this table exists to close is the opposite one. A name here that is
# callable in NO namespace is worse than an omission: it is a documented dead
# end. GENERATE_SERIES was reported as exactly that — listed under "Utility
# Functions", which reads as a scalar call, while the only spelling that ran was
# the TABLE function `FROM GENERATE_SERIES(...) AS g`. It now has both spellings
# and is an ordinary catalog entry; the eleven names that were callable NOWHERE
# (TODAY, YEAR, MONTH, DAY, HOUR, MINUTE, SECOND, WEEK, QUARTER, TITLECASE,
# CHAR — none of which was ever registered) have been removed.
#
# Every entry below is CHECKED against the live registry for its namespace by
# tests/unit/reference/test_documented_names_are_callable.py, which also fails on
# a name in _DOCUMENTATION_CATEGORIES that appears in neither the function
# catalog nor this table. Add a name here only with the namespace it really is
# reachable in — the test resolves it, so a wrong namespace fails too.
_NON_SCALAR_DOCUMENTED_NAMES: dict[str, tuple[str, ...]] = {
    # Reduce a group of rows; reachable only in a SELECT list with GROUP BY.
    # Checked against opteryx.operators.aggregate.helpers.AGGREGATORS.
    "aggregate": (
        "COUNT",
        "SUM",
        "AVG",
        "MIN",
        "MAX",
        "ARRAY_AGG",
        "ANY_VALUE",
        "APPROX_COUNT_DISTINCT",
        "APPROX_PERCENTILE",
    ),
    # Produce ROWS; reachable in a FROM clause. Checked against
    # opteryx.utils.query_parser._TABLE_FUNCTIONS. GENERATE_SERIES is NOT here:
    # it is a table function AND a scalar function, and the scalar catalog
    # already answers for it.
    "table_function": ("UNNEST",),
    # TYPE names, not functions. `INTEGER(x)` is refused with a message pointing
    # at `x::INT64`; they are documented because a caller looking for the
    # conversion looks under this subject. Checked against reference/types.json.
    "type_name": (
        "BOOLEAN",
        "VARBINARY",
        "INTEGER",
        "FLOAT",
        "VARCHAR",
        "TIMESTAMP",
        "DATE",
    ),
    # Grammar, not a catalog entry — there is no registry to check these against,
    # so the test asserts only that each one RUNS as the construct it claims to
    # be, which is the strongest check available for a syntax form.
    "syntax": ("CAST", "TRY_CAST"),
    # Internal spellings deliberately withheld from the published catalog
    # (_HIDDEN_FUNCTIONS below). They stay in the category table so the category
    # is complete, and the exporter filters them out of every published list.
    "hidden": ("CASE", "GET_STRING"),
}


_FALLBACK_CATEGORY_LABELS = {
    "arithmetic": "Numeric Functions",
    "array": "Array Functions",
    "constant": "Utility Functions",
    "hash_encoding": "Hash & Encoding Functions",
    "logical": "Utility Functions",
    "temporal": "Date & Time Functions",
    "text": "String Functions",
    "utility": "Utility Functions",
}

_HIDDEN_FUNCTIONS = {
    "CASE",
    "GET_STRING",
}

_PUBLIC_SYNTAX_EXPORTS = {
    "_MATCH_AGAINST": "MATCH",
}

_COMMON_PARAMETER_DOCUMENTATION = {
    "a": "First input value.",
    "arg0": "First input value.",
    "args": "Additional input values.",
    "arr": "Input array or vector value.",
    "b": "Second input value.",
    "blob": "Binary or text value to encode, decode, or transform.",
    "chars": "Characters to remove from the input string.",
    "compare": "Value to compare against the primary input.",
    "condition": "Boolean expression used to choose which result to return.",
    "date": "Date or timestamp value to evaluate.",
    "default": "Fallback value returned when the primary value is null.",
    "delimiter": "Separator used to split the input string.",
    "end": "Ending date or timestamp value.",
    "exp": "Exponent to raise the base value by.",
    "expr": "Value to place into the constructed result.",
    "false_value": "Value returned when `condition` evaluates to false.",
    "fill": "Padding text used when the input is shorter than the target width.",
    "haystack": "String to search within.",
    "item": "Single value to compare against the array.",
    "items": "Collection of values to compare against the array.",
    "json": "JSON object or document value to inspect.",
    "key": "Field name or key to extract.",
    "limit": "Maximum number of items or splits to return.",
    "magnitude": "Bucket size or interval width for the calculation.",
    "more": "Additional input values.",
    "n": "Integer control value used by the function.",
    "needle": "Substring or value to search for.",
    "num": "Numeric input value.",
    "part": "Named date or time part, such as `year`, `month`, or `day`.",
    "pattern": "Pattern string used to format, search, or match values.",
    "precision": "Number of decimal places to keep when rounding.",
    "replacement": "Replacement text used for matched content.",
    "result": "Value returned when the condition or null check succeeds.",
    "scale": "Scale that controls which digit position is affected.",
    "search": "Text or pattern to replace in the input.",
    "sep": "Separator inserted between concatenated values.",
    "start": "Starting position for the operation.",
    "str": "Input string value.",
    "str1": "First input string value.",
    "struct": "Structured value or object to read from.",
    "text": "Input text value.",
    "time1": "First date or timestamp value.",
    "time2": "Second date or timestamp value.",
    "true_value": "Value returned when `condition` evaluates to true.",
    "ts": "Unix timestamp expressed in seconds.",
    "type_name": "Name of the target type to use for the result.",
    "units": "Named unit for the calculation, such as `minute` or `day`.",
    "val": "Input value.",
    "value": "Primary input value.",
    "vec": "Second vector or text value to compare against.",
    "width": "Target width for the output.",
}

_PARAMETER_DOCUMENTATION_OVERRIDES = {
    "CEILING": {
        "num": "Numeric value to round upward.",
        "scale": "Decimal scale to apply before taking the ceiling. Negative values round to tens, hundreds, and larger positions.",
    },
    "CONCAT_WS": {
        "sep": "Separator inserted between each concatenated string.",
        "str1": "First string value to concatenate.",
        "more": "Additional string values to concatenate after `str1`.",
    },
    "COSINE_DISTANCE": {
        "arr": "First text input.",
        "vec": "Second text input.",
    },
    "COSINE_SIMILARITY": {
        "arr": "First text input.",
        "vec": "Second text input.",
    },
    "EXTRACT": {
        "part": "Date or time part to extract: `year`, `quarter`, `month`, `day`, `hour`, `minute`, `second` or `epoch`.",
    },
    "FORMAT_TIMESTAMP": {
        "pattern": "Format string used to render the temporal value as text.",
    },
    "DATEDIFF": {
        "part": "Unit to measure the difference in, such as `day`, `month`, or `year`.",
    },
    "FLOOR": {
        "num": "Numeric value to round downward.",
        "scale": "Decimal scale to apply before taking the floor. Negative values round to tens, hundreds, and larger positions.",
    },
    "NORMAL": {
        "n": "Number of random values to generate.",
    },
    "POSITION": {
        "needle": "Substring to search for.",
        "haystack": "String to search within.",
    },
    "RANDOM": {
        "n": "Number of random values to generate.",
    },
    "RANDOM_STRING": {
        "n": "Number of random bytes to generate for each row.",
    },
    "REGEXP_REPLACE": {
        "pattern": "Regular expression pattern to match in the input string.",
    },
    "ROUND": {
        "num": "Numeric value to round.",
        "precision": "Number of decimal places to keep. Negative values round to tens, hundreds, and larger positions.",
    },
    "SUBSTRING": {
        "str": "Input string to extract a substring from.",
        "start": "One-based starting position of the substring.",
    },
    "TIME_BUCKET": {
        "magnitude": "Bucket width for each interval.",
        "units": "Unit for the bucket width, such as `minute`, `hour`, or `day`.",
    },
    "TRUNC": {
        "num": "Numeric value to truncate.",
        "scale": "Decimal scale to keep before truncating toward zero.",
        "value": "Date or timestamp value to truncate.",
        "unit": "Granularity to truncate to, such as `day`, `month`, or `year`.",
    },
}

_RETURN_OVERRIDES = {
    "TRANSFORM": (
        "array<type of the lambda body>",
        "Returns an array with one element per element of `arr`: the lambda's result for it.",
    ),
    "CASE": (
        "compatible input type",
        "Returns the selected branch value using the first compatible result type from the CASE expression.",
    ),
    "COALESCE": (
        "compatible input type",
        "Returns the first non-null argument using a type compatible with the supplied values.",
    ),
    "EXTRACT": (
        "integer",
        "Returns the requested part as an `integer`; `epoch` returns whole Unix epoch seconds.",
    ),
    "GREATEST": (
        "element type of `arr`",
        "Returns a single element from `arr`, preserving the array's element type.",
    ),
    "IFNOTNULL": (
        "compatible input type",
        "Returns the result value using a type compatible with the supplied arguments when the first argument is not null.",
    ),
    "IFNULL": (
        "compatible input type",
        "Returns either the primary value or the fallback value using a type compatible with both arguments.",
    ),
    "LEAST": (
        "element type of `arr`",
        "Returns a single element from `arr`, preserving the array's element type.",
    ),
    "SORT": (
        "same as `arr`",
        "Returns a sorted array while preserving the input array type.",
    ),
    "SPLIT": (
        "array<element type of `string`>",
        "Returns an array whose element type is the string type of `string` — the parts are substrings of the input, so the element type is fixed and known.",
    ),
}

_FUNCTION_NOTES = {
    "CEILING": "When `scale` is provided, positive values affect digits to the right of the decimal point and negative values affect tens, hundreds, and larger positions.",
    "CURRENT_DATE": "Canonical SQL-92 form is `CURRENT_DATE`. Opteryx also accepts `CURRENT_DATE()`.",
    "CURRENT_TIME": "Canonical SQL-92 form is `CURRENT_TIME`. Opteryx also accepts `CURRENT_TIME()`.",
    "CURRENT_TIMESTAMP": "Canonical SQL-92 form is `CURRENT_TIMESTAMP`. Opteryx also accepts `CURRENT_TIMESTAMP()`.",
    "EXTRACT": "Canonical SQL-92 form is `EXTRACT(part FROM date)`. The supported parts are `year`, `quarter`, `month`, `day`, `hour`, `minute`, `second` and `epoch`; each returns an `integer`. `epoch` is whole Unix epoch seconds - `EXTRACT(EPOCH FROM ts)` is the same value as `TO_UNIXTIME(ts)`, and is planned as that call. Sub-day parts require a TIMESTAMP operand.",
    "FLOOR": "When `scale` is provided, positive values affect digits to the right of the decimal point and negative values affect tens, hundreds, and larger positions.",
    "_MATCH_AGAINST": "Canonical form is `MATCH(str) AGAINST(pattern)`. Opteryx normalizes this syntax to an internal helper.",
    "NORMAL": "This function is volatile. The integer argument controls how many values are generated, not a seed.",
    "POSITION": "Canonical SQL-92 form is `POSITION(needle IN haystack)`. Opteryx also accepts `POSITION(needle, haystack)`.",
    "ROUND": "Uses PyArrow's default half-to-even rule to break ties when a value falls exactly between two candidates.",
    "RANDOM": "This function is volatile. The integer argument controls how many values are generated, not a seed.",
    "RANDOM_STRING": "This function is volatile. It returns `n` random bytes as `VARBINARY` for each row; the integer argument is the byte length, not a seed.",
    "SUBSTRING": "Canonical SQL-92 form is `SUBSTRING(str FROM start FOR length)`. Opteryx also accepts `SUBSTRING(str[, start[, length]])`.",
    "TRIM": "Canonical SQL-92 form is `TRIM([BOTH|LEADING|TRAILING] chars FROM str)`. Opteryx also accepts `TRIM(str[, chars])` as well as `LTRIM` and `RTRIM`. `chars` is a SET of characters, matched in any order and repeated: `TRIM(BOTH 'ab' FROM 'baXab')` is `X`. It must be constant, and over an `NVARCHAR` operand it is matched by codepoint, so a multibyte character is never split. Omit it (`TRIM(str)`) to strip ASCII whitespace; the direction-only spelling `TRIM(BOTH FROM str)` is not accepted.",
}

_RELATED_HINTS = {
    "ASCII": ("CHAR", "LEFT", "RIGHT"),
    "BASE64_DECODE": ("BASE64_ENCODE", "BASE85_DECODE", "HEX_DECODE"),
    "BASE64_ENCODE": ("BASE64_DECODE", "BASE85_ENCODE", "HEX_ENCODE"),
    "BASE85_DECODE": ("BASE85_ENCODE", "BASE64_DECODE", "HEX_DECODE"),
    "BASE85_ENCODE": ("BASE85_DECODE", "BASE64_ENCODE", "HEX_ENCODE"),
    "CASE": ("COALESCE", "IFNULL", "IIF"),
    "CEILING": ("ROUND", "FLOOR", "TRUNC"),
    "CHAR": ("ASCII", "UPPER", "LOWER"),
    "COALESCE": ("IFNULL", "IFNOTNULL", "CASE"),
    "CONCAT": ("CONCAT_WS", "LEFT", "RIGHT"),
    "CONCAT_WS": ("CONCAT", "TRIM", "SUBSTRING"),
    "COSINE_DISTANCE": ("COSINE_SIMILARITY",),
    "COSINE_SIMILARITY": ("COSINE_DISTANCE",),
    "DATEDIFF": ("EXTRACT", "TRUNC", "TIME_BUCKET"),
    "EXTRACT": ("TRUNC", "DATEDIFF", "TIME_BUCKET"),
    "FLOOR": ("ROUND", "CEILING", "TRUNC"),
    "GREATEST": ("LEAST", "SORT", "UNNEST"),
    "IFNOTNULL": ("IFNULL", "COALESCE", "NULLIF"),
    "IFNULL": ("COALESCE", "IFNOTNULL", "NULLIF"),
    "LEAST": ("GREATEST", "SORT", "UNNEST"),
    "LOWER": ("UPPER", "TITLE", "INITCAP"),
    "LTRIM": ("TRIM", "RTRIM", "REPLACE"),
    "NULLIF": ("IFNULL", "IFNOTNULL", "COALESCE"),
    "POSITION": ("SUBSTRING", "REPLACE", "REGEXP_REPLACE"),
    "REPLACE": ("REGEXP_REPLACE", "SUBSTRING", "POSITION"),
    "ROUND": ("CEILING", "FLOOR", "TRUNC"),
    "RTRIM": ("TRIM", "LTRIM", "REPLACE"),
    "SORT": ("GREATEST", "LEAST", "UNNEST"),
    "SUBSTRING": ("LEFT", "RIGHT", "POSITION"),
    "TIME_BUCKET": ("TRUNC", "EXTRACT", "DATEDIFF"),
    "TITLE": ("INITCAP", "UPPER", "LOWER"),
    "TRIM": ("LTRIM", "RTRIM", "REPLACE"),
    "TRUNC": ("ROUND", "CEILING", "FLOOR"),
    "UPPER": ("LOWER", "TITLE", "INITCAP"),
}


def _parameter_type_label(parameter: ParameterSpec) -> str:
    return _TYPE_LABELS.get(parameter.type_family, parameter.type_family)


def _parameter_export_type_label(
    function: FunctionDefinition, overload: FunctionOverload, parameter: ParameterSpec
) -> str:
    if function.name == "TRUNC" and overload.id in ("TRUNC_date", "TRUNC_timestamp") and parameter.name == "value":
        return "temporal"
    return _parameter_type_label(parameter)


def _normalise_sentence(text: str) -> str:
    text = text.strip()
    if not text:
        return ""
    if text[-1] not in ".!?":
        return f"{text}."
    return text


_DRAKEN_TO_SQL: dict[str, str] = {
    "int8": "INTEGER", "int16": "INTEGER", "int32": "INTEGER", "int64": "INTEGER",
    "float32": "FLOAT", "float64": "FLOAT",
    "bool": "BOOLEAN",
    "varchar": "VARCHAR", "nvarchar": "NVARCHAR", "varbinary": "VARBINARY",
    "date32": "DATE", "timestamp64": "TIMESTAMP", "time32": "TIME", "time64": "TIME",
    "decimal": "DECIMAL", "decimal128": "DECIMAL",
    "boolean": "BOOLEAN",
}


def _type_label(column_type) -> str:
    """User-facing SQL type name for a ColumnType, or 'unknown'."""
    if column_type is None:
        return "unknown"
    raw = serialize_column_type(column_type).lower()
    return _DRAKEN_TO_SQL.get(raw, raw.upper() if raw != "unknown" else raw)


def _documentation_category(
    function: FunctionDefinition, display_name: str, overload: FunctionOverload
) -> str:
    if function.name == "TRUNC":
        if overload.id in ("TRUNC_date", "TRUNC_timestamp"):
            return "Date & Time Functions"
        return "Numeric Functions"

    for category_name, function_names in _DOCUMENTATION_CATEGORIES.items():
        if display_name in function_names or function.name in function_names:
            return category_name
    return _FALLBACK_CATEGORY_LABELS.get(
        function.category, function.category.replace("_", " ").title()
    )


def _parameter_signature_label(parameter: ParameterSpec) -> str:
    label = parameter.name
    if parameter.variadic:
        label = f"{label}..."
    if parameter.optional:
        label = f"[{label}]"
    return label


def _function_behavior_sentence(function: FunctionDefinition) -> str:
    if function.volatility == "volatile":
        return "Repeated calls can produce different results even when the arguments are the same."
    if function.volatility == "stable":
        return "Its value is derived from the current execution context and can change between statements."
    if function.deterministic:
        return "For the same inputs, it produces the same output."
    return ""


def _parameter_base_documentation(function_name: str, parameter: ParameterSpec) -> str:
    documentation = _PARAMETER_DOCUMENTATION_OVERRIDES.get(function_name, {}).get(parameter.name)
    if documentation:
        return documentation

    if parameter.documentation:
        return parameter.documentation

    documentation = _COMMON_PARAMETER_DOCUMENTATION.get(parameter.name)
    if documentation:
        return documentation

    type_label = _parameter_type_label(parameter)
    if type_label == "varchar":
        return "String input value."
    if type_label == "number":
        return "Numeric input value."
    if type_label == "integer":
        return "Integer input value."
    if type_label == "boolean":
        return "Boolean input value."
    if type_label == "array":
        return "Array input value."
    if type_label == "temporal":
        return "Date or timestamp input value."
    if type_label == "blob":
        return "Binary input value."
    return f"Input value of type `{type_label}`."


def _parameter_documentation(function_name: str, parameter: ParameterSpec) -> str:
    documentation = _normalise_sentence(_parameter_base_documentation(function_name, parameter))

    if parameter.constant_only:
        documentation = f"{documentation} Must be a constant expression."
    if parameter.variadic:
        if parameter.optional:
            documentation = f"{documentation} Optional. Can be repeated."
        else:
            documentation = f"{documentation} Can be repeated."
    elif parameter.optional:
        documentation = f"{documentation} Optional."

    return documentation


def _lifecycle_export(function: FunctionDefinition) -> dict[str, Any]:
    lifecycle = function.lifecycle
    return {
        "status": lifecycle.status,
        "introduced": lifecycle.introduced,
        "deprecated_in": lifecycle.deprecated_in,
        "remove_after": lifecycle.remove_after,
        "replacement": lifecycle.replacement,
    }


def _arity_export(overload: FunctionOverload) -> dict[str, Any]:
    parameters = overload.parameters
    minimum = sum(
        1 for parameter in parameters if not parameter.optional and not parameter.variadic
    )
    variadic = any(parameter.variadic for parameter in parameters)
    maximum: int | None = None if variadic else len(parameters)
    return {
        "minimum": minimum,
        "maximum": maximum,
        "variadic": variadic,
    }


def _signature_label(name: str, overload: FunctionOverload) -> str:
    if name in ("CURRENT_DATE", "CURRENT_TIME", "CURRENT_TIMESTAMP"):
        return name

    if name == "EXTRACT":
        return "EXTRACT(part FROM date)"

    if name == "MATCH":
        return "MATCH(str) AGAINST(pattern)"

    if name == "POSITION":
        return "POSITION(needle IN haystack)"

    if name == "TRANSFORM":
        return "TRANSFORM(arr, LAMBDA x : expression)"
    if name in ("FILTER", "ANY_MATCH", "ALL_MATCH"):
        return f"{name}(arr, LAMBDA x : condition)"

    if name == "SUBSTRING":
        if len(overload.parameters) == 2:
            return "SUBSTRING(str FROM start)"
        if len(overload.parameters) == 3:
            return "SUBSTRING(str FROM start FOR length)"

    if name == "TRIM":
        # `chars` is NOT bracketed: the direction-only spelling `TRIM(BOTH FROM str)`
        # does not parse, so an optional-looking `[chars]` here would advertise a
        # form the dialect refuses. Omitting the characters means the plain
        # `TRIM(str)` call, which the `notes` entry spells out.
        return "TRIM([BOTH|LEADING|TRAILING] chars FROM str)"

    if not overload.parameters:
        return f"{name}()"

    labels = [_parameter_signature_label(parameter) for parameter in overload.parameters]
    return f"{name}({', '.join(labels)})"


def _return_metadata(function: FunctionDefinition, overload: FunctionOverload) -> tuple[str, str]:
    override = _RETURN_OVERRIDES.get(function.name)
    if override is not None:
        return override

    return_spec = overload.return_spec
    if return_spec.mode == "fixed":
        type_label = _type_label(return_spec.fixed_type)
        if type_label == "boolean":
            return (
                type_label,
                "Returns `true` or `false` based on whether the function's condition is satisfied.",
            )
        return type_label, f"Returns the computed result as `{type_label}`."

    if return_spec.mode == "same_as_arg":
        index = return_spec.arg_index or 0
        parameter = overload.parameters[index] if index < len(overload.parameters) else None
        if parameter is None:
            return "same as input", "Returns a value with the same type as the selected input."
        type_label = f"same as `{parameter.name}`"
        return type_label, f"Returns a value with the same type as `{parameter.name}`."

    if function.name in {"COALESCE", "IFNULL", "IFNOTNULL", "_CASE"}:
        return _RETURN_OVERRIDES[function.name]

    return "dynamic", "Returns a value whose type depends on the supplied arguments."


def _function_documentation(
    display_name: str,
    function: FunctionDefinition,
    category_label: str,
    overload: FunctionOverload,
) -> str:
    del category_label  # category is exposed separately in the exported structure

    if function.name == "TRUNC":
        if overload.id in ("TRUNC_date", "TRUNC_timestamp"):
            return "Truncates a temporal value to the start of the specified unit."
        return "Truncates a numeric value toward zero at the requested scale."

    base = function.documentation or function.summary or display_name
    base = _normalise_sentence(base)

    replacements = (
        (
            "Returns input string with all characters in uppercase.",
            "Transforms the input string to uppercase.",
        ),
        (
            "Returns input string with all characters in lowercase.",
            "Transforms the input string to lowercase.",
        ),
        (
            "Returns the number of characters in the input string.",
            "Calculates the number of characters in the input string.",
        ),
        (
            "Returns concatenation of all input strings.",
            "Concatenates all input strings.",
        ),
        (
            "Returns substring starting at position with optional length.",
            "Extracts a substring starting at the given position, with an optional length.",
        ),
        (
            "Returns absolute value of input number.",
            "Calculates the absolute value of the input number.",
        ),
        (
            "Returns smallest integer greater than or equal to input.",
            "Calculates the smallest integer greater than or equal to the input.",
        ),
        (
            "Returns largest integer less than or equal to input.",
            "Calculates the largest integer less than or equal to the input.",
        ),
        (
            "Returns square root of input number.",
            "Calculates the square root of the input number.",
        ),
        (
            "Returns the first non-null value from the list of arguments.",
            "Selects the first non-null value from the list of arguments.",
        ),
        (
            "Returns first argument if not null, otherwise returns second argument.",
            "Selects the first argument when it is not null; otherwise uses the second argument.",
        ),
        (
            "Returns second argument if first argument is not null, otherwise null.",
            "Selects the second argument when the first argument is not null; otherwise yields null.",
        ),
        (
            "Returns null if arguments are equal, otherwise returns first argument.",
            "Compares the two arguments and yields null when they are equal; otherwise preserves the first argument.",
        ),
        (
            "Returns second argument if condition is true, otherwise third argument.",
            "Selects between the second and third arguments based on the condition.",
        ),
        (
            "Returns the input value unchanged. Used for testing and compatibility.",
            "Preserves the input value unchanged. Used for testing and compatibility.",
        ),
        (
            "Returns a value based on conditional expressions.",
            "Selects a value based on conditional expressions.",
        ),
        (
            "Returns the maximum element from an array column.",
            "Determines the maximum element in an array column.",
        ),
        (
            "Returns the minimum element from an array column.",
            "Determines the minimum element in an array column.",
        ),
        (
            "Returns a sorted version of an array column.",
            "Sorts an array column.",
        ),
    )

    for source, target in replacements:
        if base == source:
            return target

    if base.startswith("Returns "):
        return f"Computes {base[len('Returns ') :].lower()}"
    if base.startswith("Return "):
        return f"Computes {base[len('Return ') :].lower()}"

    return base


def _related_functions(
    function: FunctionDefinition,
    display_name: str,
    category_label: str,
    alias_names: set[str],
    overload: FunctionOverload,
) -> list[str]:
    related = []
    seen = {display_name, *function.aliases, *alias_names, *_HIDDEN_FUNCTIONS}

    def _add(name: str) -> None:
        if name in seen:
            return
        seen.add(name)
        related.append(name)

    if function.name == "TRUNC":
        if overload.id in ("TRUNC_date", "TRUNC_timestamp"):
            hint_names = ("EXTRACT", "TIME_BUCKET", "DATEDIFF")
        else:
            hint_names = ("ROUND", "CEILING", "FLOOR")
    else:
        hint_names = _RELATED_HINTS.get(function.name, ())

    for name in hint_names:
        _add(name)

    for candidate in _DOCUMENTATION_CATEGORIES.get(category_label, ()):
        _add(candidate)
        if len(related) >= 5:
            break

    return related[:5]


def _export_overload(
    display_name: str,
    function: FunctionDefinition,
    overload: FunctionOverload,
    alias_names: set[str],
) -> dict[str, Any]:
    return_type, return_documentation = _return_metadata(function, overload)
    category_label = _documentation_category(function, display_name, overload)

    exported = {
        "id": overload.id,
        "label": _signature_label(display_name, overload),
        "category": category_label,
        "documentation": _function_documentation(display_name, function, category_label, overload),
        "related_functions": _related_functions(
            function=function,
            display_name=display_name,
            category_label=category_label,
            alias_names=alias_names,
            overload=overload,
        ),
        "return_type": return_type,
        "returns": {
            "type": return_type,
            "documentation": return_documentation,
        },
        "arity": _arity_export(overload),
        "homogeneous": overload.homogeneous,
        "execution": {
            "kernel_id": overload.kernel.id,
            "engine": overload.kernel.engine,
            "cost_us_per_million": overload.kernel.cost_us_per_million,
        },
        "parameters": [
            {
                "label": parameter.name,
                "type": _parameter_export_type_label(function, overload, parameter),
                "documentation": _parameter_documentation(function.name, parameter),
                "optional": parameter.optional,
                "variadic": parameter.variadic,
                "constant_only": parameter.constant_only,
                "null_handling": parameter.null_handling,
                # Declarative value constraints — see ParameterSpec's docstring.
                # Always emitted, so a consumer reads "no constraint" from the
                # empty value rather than from a missing key.
                "domain": list(parameter.domain),
                "minimum": parameter.minimum,
                "maximum": parameter.maximum,
                "value_format": parameter.value_format,
                "element_of": parameter.element_of,
                "excludes": list(parameter.excludes),
            }
            for parameter in overload.parameters
        ],
    }

    notes = _FUNCTION_NOTES.get(function.name)
    if function.name == "TRUNC":
        if overload.id == "TRUNC_date":
            notes = (
                "Truncates to the start of the specified unit. The `unit` argument must be a "
                "constant expression. This overload is reachable only for a DATE LITERAL, which "
                "is constant-folded at plan time: over a DATE COLUMN there is no native kernel "
                "and the call is refused with \"outside the c-native kernel set\". Cast the "
                "column to TIMESTAMP to truncate it. Also spelled "
                "`DATE_TRUNC(unit, value)` - unit FIRST."
            )
        elif overload.id == "TRUNC_timestamp":
            notes = (
                "Truncates to the start of the specified unit. The `unit` argument must be a "
                "constant expression. Also spelled `DATE_TRUNC(unit, value)` - unit FIRST, the "
                "Postgres/Snowflake/DuckDB order - which is planned as this call."
            )
        else:
            notes = "Truncation is performed toward zero rather than toward negative infinity."
    if notes:
        exported["notes"] = notes

    return exported


def export_function_signatures(
    include_aliases: bool = True, include_internal: bool = False
) -> OrderedDict[str, dict[str, Any]]:
    catalog = get_catalog()
    exported: dict[str, dict[str, Any]] = {}

    functions = sorted(catalog.list_functions(), key=lambda item: item.name)
    alias_names = {
        alias
        for function in functions
        for alias in function.aliases
        if include_internal or not alias.startswith("_")
    }

    for function in functions:
        public_name = _PUBLIC_SYNTAX_EXPORTS.get(function.name, function.name)

        if (
            not include_internal
            and function.name.startswith("_")
            and function.name not in _PUBLIC_SYNTAX_EXPORTS
        ):
            continue
        if public_name in _HIDDEN_FUNCTIONS:
            continue
        aliases = []
        if include_aliases:
            aliases = [
                alias
                for alias in function.aliases
                if (include_internal or not alias.startswith("_"))
                and alias not in _HIDDEN_FUNCTIONS
            ]

        exported[public_name] = {
            "catalog_name": function.name,
            "aliases": aliases,
            "summary": _normalise_sentence(
                function.summary or function.documentation or public_name
            ),
            "volatility": function.volatility,
            "deterministic": function.deterministic,
            "foldable": function.foldable,
            "pushdown_safe": function.pushdown_safe,
            "lifecycle": _lifecycle_export(function),
            "overloads": [
                _export_overload(
                    display_name=public_name,
                    function=function,
                    overload=overload,
                    alias_names=alias_names,
                )
                for overload in function.overloads
            ],
            # Curated, executed examples (reference/function_examples.py). Each
            # carries the answer the engine gave; tests/unit/test_documentation.py
            # re-runs them, so the docs page cannot show a stale result.
            "examples": examples_for(public_name),
        }

    check_example_names(exported)
    ordered = OrderedDict()
    for name in sorted(exported):
        ordered[name] = exported[name]
    return ordered


def write_function_signatures(path: str | Path) -> None:
    output_path = Path(path)
    output_path.write_text(
        json.dumps(export_function_signatures(), indent=4) + "\n",
        encoding="utf8",
    )
