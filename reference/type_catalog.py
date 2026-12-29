"""Helpers for exporting a generated type catalog from runtime metadata."""

from __future__ import annotations

import json
from collections import OrderedDict
from collections import defaultdict
from pathlib import Path
from typing import Any

from opteryx.connectors._rugo_schema import JSONL_ARRAY_INNER_TYPE_ALIASES
from opteryx.connectors._rugo_schema import JSONL_TYPE_MAP
from opteryx.connectors._rugo_schema import PARQUET_LOGICAL_COMPLEX_PREFIXES
from opteryx.connectors._rugo_schema import PARQUET_LOGICAL_TYPE_MAP
from opteryx.connectors._rugo_schema import PARQUET_PHYSICAL_TYPE_MAP
from opteryx.types.logical_type import LogicalCategory
from opteryx.types.logical_type import _NUMERIC_TYPES
from opteryx.types.logical_type import _TEMPORAL_TYPES



def _cast_spellings() -> dict[str, list[str]]:
    """Type id -> every spelling CAST accepts for it, asked of the engine's own normaliser.

    The candidates are every type name the engine holds in a table; each is put
    through `_normalize_cast_type` and kept only if CAST accepts it, so a spelling the
    canonical-only ruling refuses (DOUBLE, BIGINT, TEXT, ...) can never be documented.
    shortcut: spellings that live only inside the normaliser's body (BINARY, RAW) are
    not enumerable and are not listed; hoist that table if they need documenting.
    """
    from opteryx.exceptions import SqlError
    from opteryx.planner.logical_planner.logical_planner_builders import _CAST_TARGET_NAMES
    from opteryx.planner.logical_planner.logical_planner_builders import _IMPLIED_ALIAS_CANONICAL
    from opteryx.planner.logical_planner.logical_planner_builders import _normalize_cast_type
    from opteryx.types.logical_type import _NAME_TO_PHYSICAL
    from opteryx.types.logical_type import _SQL_NAME_ALIASES
    from opteryx.types.logical_type import try_parse_column_type

    candidates = (
        set(_CAST_TARGET_NAMES)
        | set(_IMPLIED_ALIAS_CANONICAL)
        | set(_SQL_NAME_ALIASES)
        | set(_NAME_TO_PHYSICAL)
        | {cat.value for cat in LogicalCategory}
    )
    grouped: defaultdict[str, set[str]] = defaultdict(set)
    for spelling in candidates:
        try:
            normalized = _normalize_cast_type(spelling, refused_as="a CAST target")
        except SqlError:
            continue
        # IPV4 is an INTEGER category but documented as its own entry (see below);
        # DECIMAL and ARRAY carry parameters, so they parse only by their bare name.
        if normalized == "IPV4":
            type_id = "ipv4"
        else:
            column_type = try_parse_column_type(normalized)
            type_id = _type_id(column_type.category) if column_type is not None else normalized.lower()
        grouped[type_id].add(spelling.lower())
    return {type_id: sorted(spellings) for type_id, spellings in grouped.items()}

# Static metadata per canonical type name (lower-case).
# Keys:
#   description     — one-paragraph summary shown at the top of the page
#   example         — literal that can appear in SQL (shown in a code block)
#   min/max         — for numeric types with hard bounds
#   string_formats  — list of accepted string formats (for temporal types)
#   cast_to         — list of {type, example, note?} dicts: how to CAST TO this type
#   comparable_with — list of type names that can be compared with this type
#   arithmetic      — list of {expr, result, desc} showing arithmetic results
#   operators       — operator catalog NAMES (keys of OPERATOR_DEFINITIONS) worth
#                     reading beside this type. Names only: the symbol, summary and
#                     accepted types are read back out of the operator catalog when
#                     the page is rendered, so nothing is copied here. Needed where
#                     the operator's declared operand types do not name the type —
#                     IPV4's category is INTEGER, so `<<=` reads as an integer
#                     operator in the matrix and no derivation can find it.
#   limitations     — list of plain-text strings documenting known gaps
#   notes           — additional detail (shown as a Notes section)
_TYPE_METADATA: dict[str, dict[str, Any]] = {
    "ipv4": {
        "description": "An IPv4 address. Stored as an unsigned 32-bit integer and displayed in dotted-decimal notation. Because the storage is numeric, ordering, grouping, joining and comparison all operate on the underlying integer — and unsigned integer order is exactly IPv4 address order.",
        "example": "CAST('192.168.1.1' AS IPV4)",
        "notes": "Parquet has no IP type: an address column is stored as a plain uint32 and stays readable by tools that do not know about IPv4. The IPv4 typing comes from the Opteryx catalog, which records the column as IPV4 over that uint32.",
        "cast_to": [
            {"type": "varchar", "example": "CAST(ip AS VARCHAR)", "note": "Renders dotted-decimal."},
            {"type": "uint32", "example": "CAST(ip AS UINT32)", "note": "Exposes the raw address as an integer; no bits change."},
        ],
        "comparable_with": ["ipv4", "integer"],
        "operators": ["IPContainedBy", "IPContains"],
        "limitations": [
            "IPv4 only. There is no IPv6 type.",
            "Address text is parsed strictly: no shorthand forms such as `10.1` for `10.0.0.1`, and no leading zeros such as `010.0.0.1`. Both are rejected rather than guessed, because a parser and an access rule disagreeing about what an address means is a security bug.",
            "An address does not carry a prefix length (unlike a PostgreSQL `inet`). The prefix is always an operand of the operation that needs it — `ip <<= '10.0.0.0/8'`.",
        ],
    },
    "uuid": {
        "description": "A universally unique identifier (RFC 9562). Stored as its 16 bytes in network order, so ordering, grouping, joining and comparison work on the bytes and byte order is the same as the order of the canonical text.",
        "example": "CAST('550e8400-e29b-41d4-a716-446655440000' AS UUID)",
        "notes": "Rendered as lowercase 8-4-4-4-12 text. A string literal compared with a UUID column is parsed as a UUID when the query is planned, so `id = '550e8400-...'` compares 16 bytes; a string column compared with a UUID column needs an explicit CAST.",
        "cast_to": [
            {"type": "varchar", "example": "CAST(id AS VARCHAR)", "note": "Lowercase 8-4-4-4-12 text."},
            {"type": "varbinary", "example": "CAST(id AS VARBINARY)", "note": "The raw 16 bytes, not the text."},
            {"type": "from VARCHAR", "example": "CAST('550e8400-e29b-41d4-a716-446655440000' AS UUID)", "note": "Strict: exactly 8-4-4-4-12 hex digits, either case."},
            {"type": "from VARBINARY", "example": "CAST(raw AS UUID)", "note": "Exactly 16 bytes."},
        ],
        "comparable_with": ["uuid"],
        "limitations": [
            "UUID text is parsed strictly: braces, `urn:uuid:` prefixes and unhyphenated hex are rejected rather than guessed.",
            "No arithmetic, and no string functions without an explicit CAST to VARCHAR.",
            "MIN, MAX and ANY_VALUE work over UUID; SUM and AVG do not. MIN/MAX as window functions (with an OVER clause) are not supported yet.",
            "Read from Parquet (FIXED_LEN_BYTE_ARRAY(16) annotated UUID), Avro (`uuid` on string or fixed(16)) and PostgreSQL `uuid` columns. CSV and JSONL produce UUID only through a declared schema; a uuid-shaped string is otherwise VARCHAR.",
            "Filters on a PostgreSQL UUID column are evaluated by Opteryx, not pushed to the server.",
        ],
    },
    "null": {
        "description": "The absence of a value. NULL is not a type you declare — it appears when a column has no value or an expression produces no result.",
        "example": "NULL",
        "notes": "NULL is never equal to anything, including itself. Use `IS NULL` or `IS NOT NULL` to test for nulls. NULL propagates through arithmetic and most functions: `1 + NULL` is NULL.",
        "comparable_with": [],
        "limitations": [
            "You cannot CAST to NULL.",
            "`NULL = NULL` evaluates to NULL (unknown, per SQL three-valued logic) — not TRUE and not FALSE. It never matches in a WHERE clause, which looks like FALSE from the outside, but the value itself is NULL; use IS NULL instead.",
        ],
    },
    "boolean": {
        "description": "A logical TRUE or FALSE value.",
        "example": "TRUE",
        "cast_to": [
            {"type": "from INTEGER", "example": "1::BOOLEAN", "note": "0 → FALSE, any non-zero → TRUE"},
            {"type": "from FLOAT",   "example": "1.0::BOOLEAN", "note": "0.0 → FALSE, any non-zero → TRUE"},
            {"type": "from VARCHAR", "example": "'true'::BOOLEAN", "note": "Exact matches only (case-insensitive): `true`/`false`, `1`/`0`, `yes`/`no`, `on`/`off`. Any other value raises an error — including empty string, `'null'`, and `'none'`."},
        ],
        "comparable_with": ["BOOLEAN"],
        "limitations": [
            "BOOLEAN cannot be compared to numeric types directly. Cast first: `col::INTEGER = 1`.",
            "Plain `CAST(... AS BOOLEAN)` / `::BOOLEAN` raises on an unrecognised string — there is no silent fallback. However `TRY_CAST(... AS BOOLEAN)` and element parsing inside `CAST(... AS ARRAY<BOOLEAN>)` do NOT raise and do NOT return NULL for garbage input — they silently coerce any unrecognised string to FALSE.",
        ],
    },
    "integer": {
        "description": "Signed 64-bit integer. Write `INTEGER` or `INT64` in SQL — they are equivalent.",
        "example": "42",
        "min": -9223372036854775808,
        "max": 9223372036854775807,
        "cast_to": [
            {"type": "from FLOAT",     "example": "3.9::INTEGER",     "note": "Truncates toward zero — 3.9 becomes 3, -3.9 becomes -3"},
            {"type": "from BOOLEAN",   "example": "TRUE::INTEGER",    "note": "TRUE → 1, FALSE → 0"},
            {"type": "from VARCHAR",   "example": "'42'::INTEGER",    "note": "String must contain only digits with an optional leading minus sign — unlike FLOAT's VARCHAR cast, a leading '+' and surrounding whitespace are NOT tolerated"},
            {"type": "from TIMESTAMP", "example": "ts_col::INTEGER",  "note": "Returns microseconds since the Unix epoch (1970-01-01 00:00:00 UTC)"},
            {"type": "from DATE",      "example": "date_col::INTEGER","note": "Returns days since the Unix epoch"},
        ],
        "comparable_with": ["INTEGER", "FLOAT", "DECIMAL"],
        "limitations": [
            "Cannot compare INTEGER to VARCHAR or temporal types — cast first.",
            "Arithmetic overflow fails loudly: `+`, `-`, `*`, unary minus and `DIV` whose exact result is outside the result type's range raise an error rather than wrapping (as SUM does). For unsigned integers that includes a subtraction that would go below zero.",
            "Integer division (`DIV`) and modulo (`%`) by zero raise an error rather than returning 0. `/` is true division and follows IEEE, so `x / 0` is ±inf or NaN.",
        ],
    },
    "float": {
        "description": "64-bit IEEE 754 double-precision floating-point number. Write `FLOAT` or `FLOAT64` in SQL — they are equivalent.",
        "example": "3.14",
        "min": -1.7976931348623157e+308,
        "max": 1.7976931348623157e+308,
        "cast_to": [
            {"type": "from INTEGER", "example": "42::FLOAT",       "note": "Exact for values up to 2^53; larger integers lose precision"},
            {"type": "from BOOLEAN", "example": "TRUE::FLOAT",     "note": "TRUE → 1.0, FALSE → 0.0"},
            {"type": "from VARCHAR", "example": "'3.14'::FLOAT",   "note": "Accepts decimal notation and scientific notation (e.g. '1.5e3')"},
            {"type": "from DECIMAL", "example": "d_col::FLOAT",    "note": "May lose precision for high-scale decimals"},
        ],
        "comparable_with": ["FLOAT", "INTEGER", "DECIMAL"],
        "notes": "NaN sorts highest (appears after all real numbers). -0.0 and 0.0 compare as equal. Infinity is representable but not directly writable as a literal.",
        "limitations": [
            "Floating-point arithmetic is inexact. Use DECIMAL for financial calculations.",
            "NaN comparisons: NaN = NaN is FALSE in SQL; NaN appears at the top when sorting.",
            "GROUP BY SUM/AVG over FLOAT is computed by parallel workers whose summation order is not fixed, so re-running the identical query against unchanged data can return different low-order digits between runs. INTEGER SUM/COUNT are exact and unaffected.",
        ],
    },
    "decimal": {
        "description": (
            "Exact fixed-point number with declared precision and scale: `DECIMAL(precision, scale)`. "
            "Precision is the total number of significant digits (1–38); scale is the number of digits after the decimal point (0–precision). "
            "For example, `DECIMAL(10, 2)` holds values up to 99999999.99."
        ),
        "example": "1.23::DECIMAL(10,2)",
        "cast_to": [
            {"type": "from INTEGER", "example": "42::DECIMAL(10,2)",     "note": "Exact — no precision loss for integers within range"},
            {"type": "from FLOAT",   "example": "3.14::DECIMAL(10,4)",   "note": "Rounded to declared scale; floating-point representation may introduce noise"},
            {"type": "from VARCHAR", "example": "'1.23'::DECIMAL(10,2)", "note": "String must be a valid decimal literal"},
        ],
        "comparable_with": ["DECIMAL", "INTEGER", "FLOAT"],
        "notes": (
            "Precision 1–18 uses 64-bit integer storage. Precision 19–38 uses 128-bit integer storage. "
            "Precision above 38 is not supported. "
            "Arithmetic result precision follows SQL Server rules: "
            "addition/subtraction scales as `max(s1,s2)` with precision `max(p1-s1, p2-s2) + max(s1,s2) + 1`; "
            "multiplication gives `p1+p2` precision and `s1+s2` scale; "
            "division gives `p1+6` precision and `max(s1+6, 6)` scale. "
            "FLOAT → DECIMAL casts round half-away-from-zero, not banker's rounding. "
            "Unlike INTEGER, DECIMAL arithmetic overflow (result too wide for the storage tier) raises an error rather than wrapping silently."
        ),
        "limitations": [
            "MEDIAN does not support DECIMAL columns — cast to FLOAT first: `MEDIAN(col::FLOAT)`. SUM, AVG, MIN, and MAX all support DECIMAL natively and preserve exactness (SUM/MIN/MAX stay DECIMAL; AVG returns FLOAT64).",
        ],
    },
    "date": {
        "description": "A calendar date with no time component. Stored as the number of days since 1970-01-01.",
        "example": "'2024-01-01'::DATE",
        "string_formats": [
            {"format": "YYYY-MM-DD", "example": "'2024-01-15'::DATE", "note": "ISO 8601 date; components are not required to be zero-padded (e.g. '2024-1-5' is also accepted)"},
        ],
        "cast_to": [
            {"type": "from VARCHAR",    "example": "'2024-01-15'::DATE",        "note": "String must be in YYYY-MM-DD (or unpadded YYYY-M-D) format by default"},
            {"type": "from VARCHAR (FORMAT)", "example": "CAST('15-01-2024' AS DATE FORMAT 'DD-MM-YYYY')", "note": "Parses against an explicit SQL-style pattern (tokens: YYYY, YY, MM, DD, HH24, HH12/HH, MI, SS, FF) instead of the YYYY-MM-DD default"},
            {"type": "from TIMESTAMP",  "example": "ts_col::DATE",               "note": "Truncates the time component; returns the date portion only"},
            {"type": "from INTEGER (literal only)", "example": "1::DATE",        "note": "An integer *literal* is interpreted as days since the Unix epoch. This does NOT work for an integer column — casting a column raises NotImplementedError; convert via `FROM_UNIXTIME(n)::DATE` instead"},
            {"type": "to VARCHAR", "example": "date_col::VARCHAR", "note": "Renders as 'YYYY-MM-DD' (ISO 8601)"},
            {"type": "to VARCHAR (FORMAT)", "example": "CAST(date_col AS VARCHAR FORMAT 'DD/MM/YYYY')", "note": "Renders against an explicit SQL-style pattern, e.g. '15/01/2024'. Uses the same [format elements](../advanced/adv-working-with-timestamps#format-elements) as parsing (YYYY, YY, MM, DD, ...). `FORMAT` is only accepted inside `CAST()`, not with `::`"},
            {"type": "to VARCHAR (strftime)", "example": "FORMAT_TIMESTAMP('%d/%m/%Y', date_col)", "note": "Function alternative taking strftime codes (`%Y`, `%m`, `%d`) rather than SQL format elements — see [FORMAT_TIMESTAMP](../functions/format_timestamp)"},
        ],
        "comparable_with": ["DATE", "TIMESTAMP"],
        "arithmetic": [
            {"expr": "date_col + INTERVAL '7' DAY",   "result": "TIMESTAMP", "desc": "Add a duration to a date"},
            {"expr": "date_col - INTERVAL '1' MONTH",  "result": "TIMESTAMP", "desc": "Subtract a duration"},
            {"expr": "date_col - other_date",          "result": "INTERVAL",  "desc": "Difference between two dates"},
        ],
        "limitations": [
            "You cannot cast an integer COLUMN to DATE directly (only integer literals are accepted). To convert an epoch column, cast to TIMESTAMP first then to DATE: `FROM_UNIXTIME(n)::DATE`.",
            "MM/DD/YYYY or DD-MM-YYYY string formats fail against the default parser — use `CAST(... AS DATE FORMAT 'MM/DD/YYYY')` (or the matching pattern) instead.",
        ],
    },
    "time": {
        "description": "A time of day with no date component. Stored as microseconds since midnight (TIME64).",
        "example": "'09:30:45'::TIME",
        "string_formats": [
            {"format": "HH:MM:SS",          "example": "'09:30:45'::TIME",        "note": "Hours, minutes, seconds"},
            {"format": "HH:MM:SS.ffffff",   "example": "'09:30:45.123456'::TIME", "note": "With up to 6 fractional-second digits"},
        ],
        "cast_to": [
            {"type": "from VARCHAR", "example": "'09:30:45'::TIME", "note": "String must be in HH:MM:SS[.ffffff] format"},
            {"type": "to VARCHAR", "example": "time_col::VARCHAR", "note": "Renders as 'HH:MM:SS.ffffff', e.g. '09:30:45.000000'. `CAST ... FORMAT` and `FORMAT_TIMESTAMP` do not accept TIME yet"},
        ],
        "comparable_with": ["TIME"],
        "limitations": [
            "TIME literal-prefix syntax (`TIME '09:30:00'`) is not accepted — type-prefixed string literals are rejected for every type except INTERVAL; use `'09:30:00'::TIME` or `CAST('09:30:00' AS TIME)` instead.",
            "TIME cannot be compared to DATE or TIMESTAMP.",
            "No timezone support — TIME is always local/naive.",
            "There is no CAST from TIMESTAMP, DATE, or INTEGER to TIME yet — only VARCHAR sources are supported.",
        ],
    },
    "timestamp": {
        "description": (
            "A date and time value. The default scale is microseconds. "
            "Use `TIMESTAMP[s]`, `TIMESTAMP[ms]`, `TIMESTAMP[us]`, `TIMESTAMP[ns]`, or `TIMESTAMP[d]` "
            "to declare a specific scale — this matters when casting integer epoch columns."
        ),
        "example": "'2024-01-01 12:00:00'::TIMESTAMP",
        "string_formats": [
            {"format": "YYYY-MM-DD",                  "example": "'2024-01-15'::TIMESTAMP",              "note": "Date only — time defaults to 00:00:00"},
            {"format": "YYYY-MM-DD HH:MM:SS",         "example": "'2024-01-15 09:30:00'::TIMESTAMP",    "note": "Date and time separated by a space"},
            {"format": "YYYY-MM-DDTHH:MM:SS",         "example": "'2024-01-15T09:30:00'::TIMESTAMP",    "note": "ISO 8601 with T separator"},
            {"format": "YYYY-MM-DDTHH:MM:SS.ffffff",  "example": "'2024-01-15T09:30:00.123456'::TIMESTAMP", "note": "With microseconds"},
        ],
        "cast_to": [
            {"type": "from VARCHAR",  "example": "'2024-01-15 09:30:00'::TIMESTAMP",   "note": "Accepts the string formats listed above"},
            {"type": "from VARCHAR (FORMAT)", "example": "CAST('15-01-2024 09:30' AS TIMESTAMP FORMAT 'DD-MM-YYYY HH24:MI')", "note": "Parses against an explicit SQL-style pattern (tokens: YYYY, YY, MM, DD, HH24, HH12/HH, MI, SS, FF) instead of the ISO-8601 default"},
            {"type": "from DATE",     "example": "date_col::TIMESTAMP",                 "note": "Fills time as midnight (00:00:00)"},
            {"type": "from INTEGER (seconds)",      "example": "epoch_col::TIMESTAMP[s]",  "note": "Seconds since Unix epoch"},
            {"type": "from INTEGER (milliseconds)", "example": "epoch_col::TIMESTAMP[ms]", "note": "Milliseconds since Unix epoch"},
            {"type": "from INTEGER (microseconds)", "example": "epoch_col::TIMESTAMP[us]", "note": "Microseconds since Unix epoch (default scale)"},
            {"type": "from INTEGER (nanoseconds)",  "example": "epoch_col::TIMESTAMP[ns]", "note": "Nanoseconds since Unix epoch"},
            {"type": "to VARCHAR", "example": "ts_col::VARCHAR", "note": "Renders as 'YYYY-MM-DDTHH:MM:SS.ffffff' (ISO 8601, no offset — timestamps are naive)"},
            {"type": "to VARCHAR (FORMAT)", "example": "CAST(ts_col AS VARCHAR FORMAT 'DD/MM/YYYY HH24:MI')", "note": "Renders against an explicit SQL-style pattern, e.g. '15/01/2024 09:30'. Uses the same [format elements](../advanced/adv-working-with-timestamps#format-elements) as parsing (YYYY, MM, DD, HH24, MI, SS, FF, ...). `FORMAT` is only accepted inside `CAST()`, not with `::`"},
            {"type": "to VARCHAR (strftime)", "example": "FORMAT_TIMESTAMP('%d/%m/%Y %H:%M', ts_col)", "note": "Function alternative taking strftime codes (`%Y`, `%m`, `%d`, `%H`, `%M`) rather than SQL format elements — see [FORMAT_TIMESTAMP](../functions/format_timestamp)"},
        ],
        "comparable_with": ["TIMESTAMP", "DATE"],
        "arithmetic": [
            {"expr": "ts_col + INTERVAL '1' HOUR",      "result": "TIMESTAMP", "desc": "Add a duration"},
            {"expr": "ts_col - INTERVAL '30' MINUTE",   "result": "TIMESTAMP", "desc": "Subtract a duration"},
            {"expr": "ts_col - other_ts",               "result": "INTERVAL",  "desc": "Difference between two timestamps"},
        ],
        "notes": (
            "All scales are stored as INT64. "
            "The 1677-09-21 to 2262-04-11 range applies only to `TIMESTAMP[ns]`; the default microsecond scale "
            "covers a far wider range. "
            "EVERY scale is bounded by year 1..9999 — a value outside it cannot be materialised, and a "
            "computed one (a large `TIME_BUCKET` magnitude, a `FROM_UNIXTIME` past the window) surfaces as "
            "`ValueError: year must be in 1..9999`. In epoch seconds the inclusive endpoints are "
            "-62135596800 and 253402300799. "
            "Timezone information is not stored — all timestamps are naive (no offset). "
            "A trailing timezone suffix (`Z`, `+01:00`) in a string literal is accepted and discarded — "
            "the wall-clock date/time as written is kept, only the offset is dropped. "
            "String parsing accepts a space or T as the date/time separator."
        ),
        "limitations": [
            "`1::TIMESTAMP` is not valid — you must specify the scale: `1::TIMESTAMP[s]`.",
            "Timestamps outside 1677–2262 are not representable at `TIMESTAMP[ns]` scale (nanosecond storage overflows outside that range); the default microsecond scale does not have this restriction.",
            "No scale represents a year outside 1..9999. This bounds the RESULT of temporal arithmetic too, not just literals and casts: an expression whose value falls outside the window raises rather than saturating.",
        ],
    },
    "interval": {
        "description": (
            "A duration or period of time. Written as `INTERVAL 'value' UNIT` where UNIT is one of "
            "`YEAR`, `MONTH`, `WEEK`, `DAY`, `HOUR`, `MINUTE`, `SECOND`, `MILLISECOND` or `MICROSECOND` "
            "(plurals such as `DAYS` are accepted). A range such as `INTERVAL '1 3' MONTH TO DAY` takes "
            "one value per unit, filled from the leading unit."
        ),
        "example": "INTERVAL '7' DAY",
        "cast_to": [
            {"type": "to VARCHAR", "example": "(INTERVAL '1' DAY)::VARCHAR", "note": "Renders as an ISO-8601 duration by default, e.g. 'P1DT2H30M'"},
            {"type": "to VARCHAR (FORMAT)", "example": "CAST(INTERVAL '1' DAY AS VARCHAR FORMAT 'DD HH24:MI:SS')", "note": "Renders against an explicit SQL-style pattern; tokens (YYYY, MM, DD, HH24, MI, SS, FF) are reinterpreted as duration magnitudes (years/months-remainder/days/hours/minutes/seconds), not calendar fields"},
        ],
        "comparable_with": ["INTERVAL"],
        "arithmetic": [
            {"expr": "INTERVAL '1' DAY + INTERVAL '2' HOUR", "result": "INTERVAL", "desc": "Add two intervals"},
            {"expr": "date_col + INTERVAL '1' MONTH",        "result": "TIMESTAMP", "desc": "Shift a date forward"},
            {"expr": "ts_col - INTERVAL '30' MINUTE",        "result": "TIMESTAMP", "desc": "Shift a timestamp back"},
            {"expr": "ts_col - other_ts_col",                "result": "INTERVAL", "desc": "Elapsed time between two timestamps"},
            {"expr": "INTERVAL '1' MONTH * n",                "result": "INTERVAL", "desc": "Scale by a number (either side); `ts + INTERVAL '1' MONTH * n` steps n months"},
            {"expr": "INTERVAL '1' MONTH / 2",                "result": "INTERVAL", "desc": "Divide by a number: 15 days - a fractional month spills into days at 30 days per month"},
            {"expr": "-INTERVAL '1' DAY",                     "result": "INTERVAL", "desc": "Negate (same as `INTERVAL '-1' DAY`)"},
        ],
        "notes": (
            "An interval is a (months, microseconds) pair: years and months are stored as months and applied "
            "calendar-accurately (months first, clamped to the month's last day, so Jan 31 + 1 month is Feb 29 "
            "in a leap year), then everything from weeks down is applied as an exact microsecond count. "
            "In a range, WEEK only counts when it is named as an end: `MONTH TO DAY` is months then days. "
            "Multiplying or dividing by an integer is exact; by a float it goes through double precision, as in "
            "PostgreSQL, and can be off by a microsecond. Dividing by zero, or any result too large to hold, is an error. "
            "Comparisons between intervals count a month as 30 days, so `INTERVAL '1' MONTH = INTERVAL '30' DAY` is true."
        ),
        "limitations": [
            "The value takes numbers only: `INTERVAL '1 month 3 days'` and `INTERVAL '1-3' YEAR TO MONTH` are rejected. Write `INTERVAL '1 3' MONTH TO DAY` instead.",
            "The value must be quoted: `INTERVAL 1 DAY` is rejected.",
            "A number divided by an interval, an interval times an interval, and `%` on an interval are not operations.",
            "CAST(literal AS INTERVAL) is rejected. INTERVAL can only be cast TO VARCHAR (see cast_to above); it cannot be cast FROM another type.",
            "Written to Parquet - a saved table, or a query result returned by the jobs API - an interval keeps millisecond precision: anything below a millisecond is dropped. This is Parquet's own INTERVAL resolution; within a query intervals are exact to the microsecond.",
            "A negative interval, or one of more than 4,294,967,295 months, cannot be written to Parquet: Parquet stores an interval's months, days and milliseconds as unsigned 32-bit numbers, so writing one is an error. Negative intervals work within a query; to save or return one, negate it (`-x`) or cast it to VARCHAR, which keeps the sign: `(INTERVAL '-90' MINUTE)::VARCHAR` is '-PT1H30M'.",
        ],
    },
    "varchar": {
        "description": (
            "A variable-length ASCII text string. Use VARCHAR for columns that contain only ASCII characters. "
            "For text with accented characters, emoji, or any non-ASCII content, use NVARCHAR instead."
        ),
        "example": "'hello world'",
        "cast_to": [
            {"type": "from INTEGER",   "example": "42::VARCHAR",                    "note": "Decimal string representation"},
            {"type": "from FLOAT",     "example": "3.14::VARCHAR",                  "note": "Decimal notation"},
            {"type": "from BOOLEAN",   "example": "TRUE::VARCHAR",                  "note": "'true' or 'false'"},
            {"type": "from DATE",      "example": "date_col::VARCHAR",               "note": "'YYYY-MM-DD'"},
            {"type": "from TIMESTAMP", "example": "ts_col::VARCHAR",                 "note": "ISO 8601 string representation"},
            {"type": "from VARBINARY", "example": "bin_col::VARCHAR",                "note": "Reinterprets the raw bytes as ASCII text. UTF-8 is NOT validated, so bytes that are not ASCII produce an undefined VARCHAR that a client may be unable to decode — cast to NVARCHAR instead, which validates and fails on invalid sequences"},
        ],
        "comparable_with": ["VARCHAR", "NVARCHAR", "VARBINARY"],
        "notes": "Supports `LIKE` (case-sensitive), `ILIKE` (case-insensitive), and `RLIKE` (regular expression) pattern matching. Every VARCHAR operation works on BYTES: LENGTH counts bytes, SUBSTRING/LEFT/RIGHT take byte offsets, and REVERSE reverses bytes. On ASCII content — the only content VARCHAR defines — bytes and characters are the same thing. Use NVARCHAR for anything else; its equivalents count code points.",
        "limitations": [
            "Non-ASCII bytes stored in a VARCHAR column produce undefined behaviour — use NVARCHAR for Unicode. A byte-wise operation will happily split a multi-byte character: `REVERSE` over UTF-8 held in a VARCHAR returns an invalid sequence, and that is the type's contract, not a fault in the function.",
            "String values (VARCHAR/NVARCHAR/VARBINARY alike) are length-capped at just under 4 GiB per value (length is stored as uint32).",
        ],
    },
    "nvarchar": {
        "description": (
            "A variable-length UTF-8 encoded text string. Use NVARCHAR for any text that may contain "
            "non-ASCII characters. JSON columns are stored as NVARCHAR."
        ),
        "example": "'héllo wörld'",
        "cast_to": [
            {"type": "from VARCHAR",   "example": "ascii_col::NVARCHAR", "note": "Validates UTF-8; fails if the bytes are not valid UTF-8"},
            {"type": "from VARBINARY", "example": "bin_col::NVARCHAR",   "note": "Interprets raw bytes as UTF-8; fails on invalid sequences"},
        ],
        "comparable_with": ["NVARCHAR", "VARCHAR", "VARBINARY"],
        "notes": "Supports `LIKE`, `ILIKE`, and `RLIKE` pattern matching. String functions that operate on character positions (e.g. SUBSTRING, LEFT, RIGHT) count Unicode code points, not bytes, ONLY when the position/length argument is a literal — when it comes from a column expression, the same functions currently fall back to a byte-based kernel and give wrong offsets for non-ASCII text.",
        "limitations": [
            "Casting from VARBINARY will fail if the bytes are not valid UTF-8.",
            "There is no structured STRUCT or JSONB type. JSON data lands as NVARCHAR — use `->` and `->>` to navigate it.",
        ],
    },
    "varbinary": {
        "description": "Raw binary data (arbitrary bytes). Use for hashes, encoded payloads, or any non-text binary content.",
        "example": "HEX_DECODE('deadbeef')",
        "cast_to": [
            {"type": "from VARCHAR",  "example": "'hello'::VARBINARY", "note": "Treats the string bytes directly as binary"},
            {"type": "from NVARCHAR", "example": "utf8_col::VARBINARY","note": "Returns the raw UTF-8 byte sequence"},
        ],
        "comparable_with": ["VARBINARY", "VARCHAR", "NVARCHAR"],
        "notes": "LIKE and RLIKE work on VARBINARY. ILIKE does not — `col ILIKE pattern` on a VARBINARY column is rejected at bind time, since case-insensitive matching is not defined for raw bytes.",
        "limitations": [
            "There is no binary literal syntax. Use HEX_DECODE(), BASE64_DECODE(), or cast from a hex string.",
        ],
    },
    "variant": {
        "description": (
            "A semi-structured type holding a JSON value: made from JSON text with CAST, or by the `->` operator "
            "when extracting a JSON field. Use `->` to extract a field as VARIANT (a JSON value), "
            "or `->>` to extract the same field as NVARCHAR (JSON strings unquoted to plain text)."
        ),
        "example": "'{\"a\": 1}'::VARIANT",
        "cast_to": [
            {"type": "from VARCHAR/NVARCHAR/VARBINARY", "example": "CAST(payload AS VARIANT)", "note": "The text must be JSON, by the same rule as `IS JSON`, and is kept exactly as written. Text that is not JSON is an error; TRY_CAST gives NULL."},
            {"type": "to VARCHAR/NVARCHAR/VARBINARY", "example": "CAST(doc AS VARCHAR)", "note": "The JSON text. A JSON string keeps its quotes — use `->>` to get a field without them."},
        ],
        "comparable_with": [],
        "notes": (
            "VARIANT is NOT produced by reading JSON files/columns directly — file connectors map JSON object/struct columns to NVARCHAR. There is no PARSE_JSON()/TO_VARIANT() function: use `CAST(text AS VARIANT)`. "
            "To check JSON text before extracting from it, use `IS [NOT] JSON [VALUE | SCALAR | ARRAY | OBJECT]` — "
            "`WHERE payload IS NOT JSON` finds the malformed rows. It also accepts a VARIANT, so "
            "`(doc -> 'a') IS JSON ARRAY` tests what `->` returned."
        ),
        "limitations": [
            "Only text can be CAST to VARIANT — a number, boolean, date or array cannot.",
            "VARIANT values cannot be compared with = or <. Extract a field first.",
            "VARIANT columns cannot be used in GROUP BY, ORDER BY, or JOIN conditions directly — extract and cast first.",
        ],
    },
    "array": {
        "description": (
            "An ordered sequence of elements, all of the same type. "
            "Array columns appear when reading Parquet or JSONL files that contain repeated/array fields. "
            "The element type is declared as `ARRAY<type>` (e.g. `ARRAY<INTEGER>`, `ARRAY<VARCHAR>`)."
        ),
        "example": "'[1, 2, 3]'::ARRAY<INTEGER>",
        "cast_to": [],
        "comparable_with": [],
        "operators": ["AtArrow", "ArrayContainsAll", "InList", "NotInList", "MapAccess"],
        "notes": (
            "Individual elements are accessed with subscript notation: `arr[0]` returns the first element "
            "(zero-indexed, negative indices count from the end). Array literals (`[1, 2, 3]`) are valid as an "
            "operand of `IN`, `@>` or `@>>` — just not as a bare item in the SELECT list."
        ),
        "limitations": [
            "There is no standalone array literal syntax in the SELECT list. `SELECT [1, 2, 3]` is not valid, though `[1, 2, 3]` is valid as an operand elsewhere (see notes).",
            "Array EQUALITY is not supported (no `=` operator registered for ARRAY = ARRAY). Membership/containment checks (`col IN (...)`, `@>`, `@>>`) DO work directly in a WHERE clause — the array itself just can't be compared for equality.",
            "Only VARIANT and VARCHAR values holding JSON array text can be CAST to ARRAY (e.g. `(v -> 'items')::ARRAY<VARCHAR>`). No other scalar can: `1::ARRAY<INTEGER>` is an error, not the one-element array `[1]`.",
            "CAST to ARRAY is strict. A row whose JSON is not an array (an object, or a bare scalar), or which holds an element that is not already of the declared element type, fails the whole row — elements are never individually nulled, and a number is never stringified to satisfy `ARRAY<VARCHAR>`. Use TRY_CAST to turn such rows into NULL instead of an error. A JSON `null` element is not a failure; it becomes a NULL element.",
            "Element access (`arr[i]`) is unsupported for DECIMAL128 element types — it fails loud rather than returning a stripped or misread value.",
        ],
    },
}

_FAMILY: dict[LogicalCategory, str] = {
    LogicalCategory.INTEGER: "numeric",
    LogicalCategory.FLOAT: "numeric",
    LogicalCategory.DECIMAL: "numeric",
    LogicalCategory.DATE: "temporal",
    LogicalCategory.TIME: "temporal",
    LogicalCategory.TIMESTAMP: "temporal",
    LogicalCategory.INTERVAL: "interval",
    LogicalCategory.VARCHAR: "text",
    LogicalCategory.NVARCHAR: "text",
    LogicalCategory.VARBINARY: "binary",
    LogicalCategory.BOOLEAN: "boolean",
    LogicalCategory.ARRAY: "nested",
    LogicalCategory.VARIANT: "nested",
    LogicalCategory.NULL: "null",
    LogicalCategory.UUID: "identifier",
}


def _type_id(cat: LogicalCategory) -> str:
    return cat.value.lower()


def _storage_mapping_groups(
    mapping: dict[str, LogicalCategory],
) -> dict[str, list[str]]:
    grouped: defaultdict[str, set[str]] = defaultdict(set)
    for spelling, cat in mapping.items():
        type_id = _type_id(cat)
        grouped[type_id].add(spelling)
    return {key: sorted(values) for key, values in grouped.items()}


def export_type_catalog() -> OrderedDict[str, dict[str, Any]]:
    parquet_physical = _storage_mapping_groups(PARQUET_PHYSICAL_TYPE_MAP)
    parquet_logical = _storage_mapping_groups(PARQUET_LOGICAL_TYPE_MAP)
    jsonl = _storage_mapping_groups(JSONL_TYPE_MAP)

    cast_spellings = _cast_spellings()

    exported: dict[str, dict[str, Any]] = {}
    for cat in LogicalCategory:
        # VECTOR is not a SQL type (architect ruling 2026-10-01): it exists only inside
        # vector indexes, so it is not part of the documented type vocabulary.
        if cat == LogicalCategory.VECTOR:
            continue
        type_id = _type_id(cat)
        spellings = cast_spellings.get(type_id, [])
        aliases = [spelling for spelling in spellings if spelling != type_id]
        metadata = _TYPE_METADATA.get(type_id, {})

        entry: dict[str, Any] = {
            "canonical_name": cat.value,
            "aliases": aliases,
            "accepted_spellings": spellings,
            "family": _FAMILY.get(cat, "other"),
            "flags": {
                "numeric": cat in _NUMERIC_TYPES,
                "temporal": cat in _TEMPORAL_TYPES,
                "collection": cat in {LogicalCategory.ARRAY, LogicalCategory.VARIANT, LogicalCategory.NVARCHAR},
                "parameterized": cat in {LogicalCategory.DECIMAL, LogicalCategory.ARRAY},
            },
            "metadata": metadata,
            "parameterized_forms": ["DECIMAL(precision,scale)"] if cat == LogicalCategory.DECIMAL else (["ARRAY<type>"] if cat == LogicalCategory.ARRAY else []),
            "ingestion_mappings": {
                "parquet_physical": parquet_physical.get(type_id, []),
                "parquet_logical": parquet_logical.get(type_id, []),
                "jsonl": jsonl.get(type_id, []),
            },
        }

        if cat == LogicalCategory.ARRAY:
            entry["ingestion_mappings"]["parquet_logical_patterns"] = ["array<...>"]
            entry["ingestion_mappings"]["jsonl_patterns"] = ["array<...>"]
            entry["element_type_aliases"] = sorted(
                set(JSONL_ARRAY_INNER_TYPE_ALIASES.values())
                | {"integer", "float", "varbinary", "boolean", "nvarchar"}
            )
        elif cat == LogicalCategory.DECIMAL:
            entry["ingestion_mappings"]["parquet_logical_patterns"] = ["decimal(...)"]
        elif cat == LogicalCategory.TIME:
            entry["ingestion_mappings"]["parquet_logical_patterns"] = [
                pattern + "..."
                for pattern, mapped_cat in PARQUET_LOGICAL_COMPLEX_PREFIXES.items()
                if mapped_cat == LogicalCategory.TIME
            ]
        elif cat == LogicalCategory.TIMESTAMP:
            entry["ingestion_mappings"]["parquet_logical_patterns"] = [
                pattern + "..."
                for pattern, mapped_cat in PARQUET_LOGICAL_COMPLEX_PREFIXES.items()
                if mapped_cat == LogicalCategory.TIMESTAMP
            ]

        exported[type_id] = entry

    # IPv4 is deliberately NOT a LogicalCategory — its category is INTEGER, which
    # is what makes ordering, grouping and joins operate on the raw uint32. The
    # loop above enumerates categories, so it cannot reach IPv4; the entry is
    # emitted explicitly here rather than by inventing a category for the docs.
    exported["ipv4"] = {
        "canonical_name": "IPV4",
        "aliases": [],
        "accepted_spellings": cast_spellings["ipv4"],
        "family": "network",
        "flags": {
            "numeric": False,
            "temporal": False,
            "collection": False,
            "parameterized": False,
        },
        "metadata": _TYPE_METADATA.get("ipv4", {}),
        "parameterized_forms": [],
        "ingestion_mappings": {
            # Parquet carries no IP logical type — an address column arrives as a
            # plain uint32 and the catalog is what declares it IPV4.
            "parquet_physical": [],
            "parquet_logical": [],
            "jsonl": [],
        },
    }

    ordered = OrderedDict()
    for name in sorted(exported):
        ordered[name] = exported[name]
    return ordered


def write_type_catalog(path: str | Path) -> None:
    output_path = Path(path)
    output_path.write_text(
        json.dumps(export_type_catalog(), indent=4) + "\n",
        encoding="utf8",
    )
