#!/usr/bin/env python3
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""Generate the array-lambda battery: TRANSFORM / FILTER / ANY_MATCH / ALL_MATCH.

Every expected answer is computed by DuckDB over the same parquet files, never by
Opteryx: a test whose expectation came from the engine under test only proves the
engine agrees with itself. DuckDB's lambda syntax is `lambda x: body`, the same as
Opteryx's, so each case is written ONCE in a small template language and rendered
for both engines:

  {T}(arr, p : body)   TRANSFORM          -> list_transform(arr, lambda p: body)
  {F}(arr, p : body)   FILTER             -> list_filter(arr, lambda p: body)
  {ANY}/{ALL}          ANY_MATCH/ALL_MATCH -> a three-valued fold over list_transform
                       (`OR` / `AND` across the elements: TRUE/FALSE decide, then
                       NULL if any element's body was NULL), which DuckDB has no
                       single function for.
  {LEN}(arr)           LENGTH             -> len
  {SPLIT}(s, d)        SPLIT              -> string_split
  {INT} {F64}          INTEGER / FLOAT64  -> BIGINT / DOUBLE (Opteryx's INTEGER is 64-bit)
  {AT} {AS} {PL}       testdata.flat.array_types / testdata.astronauts / testdata.planets

When DuckDB raises an out-of-range or conversion error the case expects Opteryx to
raise too (`statement error`, any message): erroring is part of the answer. Any other
DuckDB error is a mistake in this file and stops generation.

Refusals Opteryx makes by design (docs/ARRAY_LAMBDA_DESIGN.md) have no DuckDB
counterpart; they are listed in REFUSALS with the message fragment they must carry.

Run from the repo root:  python3.14 dev/generate_array_lambda_battery.py
It writes tests/tools/sqllogictest/tests/results/array_lambda_battery_*.slt and prints
every case where Opteryx disagrees with DuckDB (it never writes Opteryx's answer).
"""

from __future__ import annotations

import os
import re
import sys

import duckdb

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "tests", "tools", "sqllogictest"))

from opteryx_driver import _format_cell  # noqa: E402  the driver's own cell rendering

OUT_DIR = os.path.join("tests", "tools", "sqllogictest", "tests", "results")

_TABLES = {
    # `smalls` is INT32 in the file; Opteryx's integers are 64-bit, DuckDB's INTEGER overflows
    "AT": (
        "testdata.flat.array_types",
        "(SELECT * REPLACE (CAST(smalls AS BIGINT[]) AS smalls) "
        "FROM read_parquet('testdata/flat/array_types/data.parquet'))",
    ),
    "AS": ("testdata.astronauts", "read_parquet('testdata/astronauts/astronauts.parquet')"),
    "PL": ("testdata.planets", "read_parquet('testdata/planets/planets.parquet')"),
}

# --- the template language ---------------------------------------------------------

_CALL = re.compile(r"\{(T|F|ANY|ALL|LEN|SPLIT)\}\(")


def _split_args(text: str, start: int) -> tuple[list[str], int]:
    """The comma-separated arguments of the call whose `(` is at `start - 1`, and the
    index just past its `)`. Strings and nested parentheses are respected."""
    depth, quote, args, current, i = 0, False, [], [], start
    while i < len(text):
        ch = text[i]
        if quote:
            current.append(ch)
            if ch == "'":
                quote = False
        elif ch == "'":
            quote = True
            current.append(ch)
        elif ch == "(":
            depth += 1
            current.append(ch)
        elif ch == ")":
            if depth == 0:
                args.append("".join(current).strip())
                return args, i + 1
            depth -= 1
            current.append(ch)
        elif ch == "," and depth == 0:
            args.append("".join(current).strip())
            current = []
        else:
            current.append(ch)
        i += 1
    raise ValueError(f"unbalanced call in {text!r}")


def _lambda_parts(arg: str) -> tuple[str, str]:
    name, _, body = arg.partition(":")
    return name.strip(), body.strip()


def render(template: str, engine: str) -> str:
    out, i = [], 0
    while True:
        match = _CALL.search(template, i)
        if match is None:
            out.append(template[i:])
            break
        out.append(template[i : match.start()])
        kind = match.group(1)
        args, end = _split_args(template, match.end())
        args = [render(a, engine) for a in args]
        out.append(_render_call(kind, args, engine))
        i = end
    text = "".join(out)
    for key, (opteryx_name, duck_name) in _TABLES.items():
        text = text.replace("{" + key + "}", opteryx_name if engine == "opteryx" else duck_name)
    if engine == "opteryx":
        return text.replace("{INT}", "INTEGER").replace("{F64}", "FLOAT64")
    return text.replace("{INT}", "BIGINT").replace("{F64}", "DOUBLE")


def _render_call(kind: str, args: list[str], engine: str) -> str:
    if kind == "LEN":
        return f"{'LENGTH' if engine == 'opteryx' else 'len'}({args[0]})"
    if kind == "SPLIT":
        return f"{'SPLIT' if engine == 'opteryx' else 'string_split'}({args[0]}, {args[1]})"
    array = args[0]
    name, body = _lambda_parts(args[1])
    if engine == "opteryx":
        function = {"T": "TRANSFORM", "F": "FILTER", "ANY": "ANY_MATCH", "ALL": "ALL_MATCH"}[kind]
        return f"{function}({array}, LAMBDA {name} : {body})"
    if kind == "T":
        return f"list_transform({array}, lambda {name}: {body})"
    if kind == "F":
        return f"list_filter({array}, lambda {name}: {body})"
    results = f"list_transform({array}, lambda {name}: {body})"
    if kind == "ANY":
        return (
            f"(CASE WHEN ({array}) IS NULL THEN NULL "
            f"WHEN list_aggregate({results}, 'bool_or') THEN TRUE "
            f"WHEN list_count({results}) < len({array}) THEN NULL ELSE FALSE END)"
        )
    return (
        f"(CASE WHEN ({array}) IS NULL THEN NULL "
        f"WHEN list_aggregate({results}, 'bool_and') = FALSE THEN FALSE "
        f"WHEN list_count({results}) < len({array}) THEN NULL ELSE TRUE END)"
    )


# --- element sources and bodies ----------------------------------------------------

INT_VALUES = [
    "p", "p + 1", "p * 2", "p - p", "CAST(p AS VARCHAR)", "COALESCE(p, -1)",
    "CASE WHEN p > 5 THEN 'big' ELSE 'small' END", "ABS(p)", "p % 3", "CAST(p AS {F64}) / 2",
    "p IS NULL", "-p",
]
INT_PREDICATES = [
    "p > 5", "p = 5", "p IS NULL", "p IS NOT NULL", "p BETWEEN 1 AND 10", "p IN (1, 7, 9)",
    "NOT (p > 5)", "p % 2 = 0", "p > 5 OR p IS NULL", "COALESCE(p, 0) >= 0", "p <> p",
    "p >= 0 AND p < 100",
]
STR_VALUES = [
    "p", "UPPER(p)", "LOWER(p)", "LENGTH(p)", "p || '!'", "COALESCE(p, '?')",
    "CASE WHEN LENGTH(p) > 3 THEN p ELSE 'short' END", "CAST(LENGTH(p) AS VARCHAR)",
    "TRY_CAST(p AS {INT})", "REPLACE(p, 'a', 'A')", "TRIM(p)", "p IS NULL",
]
STR_PREDICATES = [
    "p = 'a'", "p <> ''", "p LIKE 'r%'", "p LIKE '%e%'", "p IS NULL", "LENGTH(p) > 3",
    "p IN ('a', 'x', 'only')", "UPPER(p) = p", "p ILIKE 'A%'", "NOT (p LIKE '%a%')",
    "p > 'm'", "COALESCE(p, '') = ''",
]
FLOAT_VALUES = [
    "p", "p * 2", "p + 0.5", "-p", "ABS(p)", "COALESCE(p, 0)",
    "CASE WHEN p > 0 THEN 'pos' ELSE 'other' END", "p IS NULL",
]
FLOAT_PREDICATES = [
    "p > 0", "p = 0", "p < 0", "p IS NULL", "p BETWEEN -1 AND 1", "p > 1e300", "p <> p",
]
BOOL_VALUES = [
    "p", "NOT p", "p AND TRUE", "p OR FALSE", "CASE WHEN p THEN 1 ELSE 0 END", "p IS NULL",
    "COALESCE(p, FALSE)",
]
BOOL_PREDICATES = ["p", "NOT p", "p IS NULL", "p = TRUE", "COALESCE(p, TRUE)", "p OR p IS NULL"]
STAMP_VALUES = [
    "p IS NULL", "EXTRACT(year FROM p)", "p > CAST('2000-01-01' AS TIMESTAMP)",
]
STAMP_PREDICATES = [
    "p > CAST('2000-01-01' AS TIMESTAMP)", "p IS NULL", "EXTRACT(year FROM p) >= 2020",
    "p = CAST('2020-01-01 00:00:00' AS TIMESTAMP)", "EXTRACT(month FROM p) = 2",
]

# (label, array expression, FROM, ORDER BY, value bodies, predicate bodies, row cap)
SOURCES = [
    ("ints", "ints", "{AT}", "id", INT_VALUES, INT_PREDICATES),
    ("smalls", "smalls", "{AT}", "id", INT_VALUES, INT_PREDICATES),
    ("strs", "strs", "{AT}", "id", STR_VALUES, STR_PREDICATES),
    ("floats", "floats", "{AT}", "id", FLOAT_VALUES, FLOAT_PREDICATES),
    ("bools", "bools", "{AT}", "id", BOOL_VALUES, BOOL_PREDICATES),
    ("stamps", "stamps", "{AT}", "id", STAMP_VALUES, STAMP_PREDICATES),
    ("split", "{SPLIT}(name, 'a')", "{PL}", "id", STR_VALUES, STR_PREDICATES),
]


def element_cases():
    """Every body over every source, through every function, in the select list and
    (for the matches) as a WHERE predicate."""
    for label, array, table, order, values, predicates in SOURCES:
        for body in values:
            yield label, f"SELECT {order}, {{T}}({array}, p : {body}) FROM {table} ORDER BY {order}"
        for body in predicates:
            yield label, f"SELECT {order}, {{T}}({array}, p : {body}) FROM {table} ORDER BY {order}"
            yield label, f"SELECT {order}, {{F}}({array}, p : {body}) FROM {table} ORDER BY {order}"
            yield label, (
                f"SELECT {order}, {{ANY}}({array}, p : {body}), {{ALL}}({array}, p : {body}) "
                f"FROM {table} ORDER BY {order}"
            )
            yield label, f"SELECT COUNT(*) FROM {table} WHERE {{ANY}}({array}, p : {body})"
            yield label, f"SELECT COUNT(*) FROM {table} WHERE {{ALL}}({array}, p : {body})"
            yield label, f"SELECT COUNT(*) FROM {table} WHERE NOT {{ANY}}({array}, p : {body})"
            yield label, f"SELECT {order}, {{LEN}}({{F}}({array}, p : {body})) FROM {table} ORDER BY {order}"


def missions_cases():
    """357 rows: answered as aggregates, so a whole-table answer stays one row."""
    for body in STR_PREDICATES + ["p LIKE 'Apollo%'", "p LIKE '%STS%'", "p LIKE 'Gemini _'"]:
        yield "missions", f"SELECT COUNT(*) FROM {{AS}} WHERE {{ANY}}(missions, p : {body})"
        yield "missions", f"SELECT COUNT(*) FROM {{AS}} WHERE {{ALL}}(missions, p : {body})"
        yield "missions", f"SELECT SUM({{LEN}}({{F}}(missions, p : {body}))) FROM {{AS}}"
        yield "missions", (
            f"SELECT COUNT({{ANY}}(missions, p : {body})), COUNT({{ALL}}(missions, p : {body})) FROM {{AS}}"
        )
    for body in STR_VALUES:
        yield "missions", f"SELECT SUM({{LEN}}({{T}}(missions, p : {body}))) FROM {{AS}}"
        yield "missions", (
            f"SELECT name, {{T}}(missions, p : {body}) FROM {{AS}} "
            f"WHERE year = 1965 ORDER BY name"
        )


# --- syntax: one statement, many spellings -----------------------------------------
# (opteryx text, duckdb text). Each varies only the SPELLING of a lambda; the answer
# is DuckDB's.

_ARR = "{SPLIT}('a,bb,ccc', ',')"
SYNTAX = [
    "SELECT {T}(" + _ARR + ", x : UPPER(x))",
    "SELECT {T}(" + _ARR + ", element : UPPER(element))",
    "SELECT {T}(" + _ARR + ", _x1 : UPPER(_x1))",
    "SELECT {T}(" + _ARR + ", X : UPPER(X))",
    "SELECT {T}(" + _ARR + ", x : (UPPER(x)))",
    "SELECT {T}(" + _ARR + ", x : ((((x)))))",
    "SELECT {T}(" + _ARR + ", x : x || ':' || x)",
    "SELECT {T}(" + _ARR + ", x : 'lambda x : x' || x)",
    "SELECT {T}(" + _ARR + ", x : CASE WHEN x = 'a' THEN 'A' WHEN x = 'bb' THEN 'B' ELSE x END)",
    "SELECT {T}(" + _ARR + ", x : CAST(x AS VARCHAR))",
    "SELECT {T}(" + _ARR + ", x : LENGTH(x) * LENGTH(x) + 1)",
    "SELECT {T}(" + _ARR + ", x : COALESCE(NULLIF(x, 'bb'), '-'))",
    "SELECT {T}({SPLIT}('3,10,7', ','), x : CAST(x AS {INT}))",
    "SELECT {T}({SPLIT}('3,x,7', ','), x : TRY_CAST(x AS {INT}))",
    "SELECT {T}({SPLIT}('1.5,2.25', ','), x : CAST(x AS {F64}))",
    "SELECT {T}({SPLIT}('2020-01-02,2021-03-04', ','), x : CAST(x AS DATE))",
    "SELECT {T}({SPLIT}('true,false', ','), x : CAST(x AS BOOLEAN))",
    "SELECT {T}({SPLIT}('3,10,7', ','), x : CAST(x AS {INT}) > 5)",
    "SELECT {F}({SPLIT}('3,10,7', ','), x : CAST(x AS {INT}) > 5)",
    "SELECT {ANY}({SPLIT}('3,10,7', ','), x : CAST(x AS {INT}) > 9), {ALL}({SPLIT}('3,10,7', ','), x : CAST(x AS {INT}) > 2)",
    "SELECT {T}({F}(" + _ARR + ", x : x <> 'bb'), y : UPPER(y))",
    "SELECT {F}({T}(" + _ARR + ", x : UPPER(x)), y : y <> 'BB')",
    "SELECT {T}({T}(" + _ARR + ", x : LENGTH(x)), y : y * 10)",
    "SELECT {F}({F}(" + _ARR + ", x : x <> 'a'), y : y <> 'ccc')",
    "SELECT {ANY}({F}(" + _ARR + ", x : x <> 'a'), y : y = 'a')",
    "SELECT {ALL}({T}(" + _ARR + ", x : LENGTH(x)), y : y > 0)",
    "SELECT {LEN}({F}(" + _ARR + ", x : LENGTH(x) > 1))",
    "SELECT {LEN}({T}(" + _ARR + ", x : x))",
    "SELECT {T}({SPLIT}('', ','), x : LENGTH(x))",
    "SELECT {F}({SPLIT}(',,', ','), x : x <> '')",
    "SELECT {ANY}({F}(" + _ARR + ", x : FALSE), y : TRUE), {ALL}({F}(" + _ARR + ", x : FALSE), y : FALSE)",
    "SELECT {T}(" + _ARR + ", x : NULL IS NULL)",
    "SELECT {F}(" + _ARR + ", x : TRUE)",
    "SELECT {F}(" + _ARR + ", x : FALSE)",
    "SELECT {ANY}(" + _ARR + ", x : x = 'bb') AND {ALL}(" + _ARR + ", x : x <> '')",
    "SELECT NOT {ANY}(" + _ARR + ", x : x = 'zz')",
    "SELECT CASE WHEN {ALL}(" + _ARR + ", x : LENGTH(x) < 4) THEN 'short' ELSE 'long' END",
    "SELECT {ANY}(" + _ARR + ", x : x = 'a') = {ALL}(" + _ARR + ", x : x = 'a')",
    "SELECT {T}(" + _ARR + ", x : UPPER(x)) IS NULL",
    "SELECT {T}(" + _ARR + ", x : x LIKE '_b%')",
    "SELECT {T}(" + _ARR + ", x : x IN ('a', 'ccc'))",
    "SELECT {T}(" + _ARR + ", x : x NOT IN ('a', 'ccc'))",
    "SELECT {T}(" + _ARR + ", x : x BETWEEN 'aa' AND 'cc')",
]
# Keyword case and whitespace are Opteryx-side spellings only: DuckDB is given the
# canonical form, so the variation is purely in the text Opteryx parses.
SPELLINGS = [
    ("SELECT TRANSFORM(SPLIT('a,bb', ','), lambda x : UPPER(x))", "SELECT list_transform(string_split('a,bb', ','), lambda x: UPPER(x))"),
    ("SELECT TRANSFORM(SPLIT('a,bb', ','), Lambda x : UPPER(x))", "SELECT list_transform(string_split('a,bb', ','), lambda x: UPPER(x))"),
    ("SELECT TRANSFORM(SPLIT('a,bb', ','), LAMBDA x: UPPER(x))", "SELECT list_transform(string_split('a,bb', ','), lambda x: UPPER(x))"),
    ("SELECT TRANSFORM(SPLIT('a,bb', ','), LAMBDA x :UPPER(x))", "SELECT list_transform(string_split('a,bb', ','), lambda x: UPPER(x))"),
    ("SELECT TRANSFORM(SPLIT('a,bb', ','),LAMBDA x:UPPER(x))", "SELECT list_transform(string_split('a,bb', ','), lambda x: UPPER(x))"),
    ("SELECT TRANSFORM(  SPLIT('a,bb', ',')  ,   LAMBDA   x   :   UPPER(x)   )", "SELECT list_transform(string_split('a,bb', ','), lambda x: UPPER(x))"),
    ("SELECT TRANSFORM(SPLIT('a,bb', ','),\n  LAMBDA x :\n    UPPER(x)\n)", "SELECT list_transform(string_split('a,bb', ','), lambda x: UPPER(x))"),
    ("SELECT TRANSFORM(SPLIT('a,bb', ','), LAMBDA x : UPPER(x)) -- trailing comment", "SELECT list_transform(string_split('a,bb', ','), lambda x: UPPER(x))"),
    ("SELECT TRANSFORM(SPLIT('a,bb', ','), LAMBDA x : /* inline */ UPPER(x))", "SELECT list_transform(string_split('a,bb', ','), lambda x: UPPER(x))"),
    ("SELECT transform(split('a,bb', ','), lambda x : upper(x))", "SELECT list_transform(string_split('a,bb', ','), lambda x: UPPER(x))"),
    ("SELECT Filter(SPLIT('a,bb', ','), LAMBDA x : x = 'a')", "SELECT list_filter(string_split('a,bb', ','), lambda x: x = 'a')"),
    ("SELECT filter(SPLIT('a,bb', ','), lambda x : x = 'a')", "SELECT list_filter(string_split('a,bb', ','), lambda x: x = 'a')"),
    ("SELECT any_match(SPLIT('a,bb', ','), lambda x : x = 'a')", "SELECT TRUE"),
    ("SELECT All_Match(SPLIT('a,bb', ','), lambda x : x = 'a')", "SELECT FALSE"),
    ("SELECT TRANSFORM(SPLIT('a,bb', ','), LAMBDA x : UPPER(x)) AS upper_parts", "SELECT list_transform(string_split('a,bb', ','), lambda x: UPPER(x))"),
    ("SELECT TRANSFORM(SPLIT('a,bb', ','), LAMBDA lambda_x : UPPER(lambda_x))", "SELECT list_transform(string_split('a,bb', ','), lambda x: UPPER(x))"),
]


# --- contexts: where a lambda can stand ---------------------------------------------

CONTEXTS = [
    # captures: the row's other columns, qualified and unqualified
    "SELECT id, {T}({SPLIT}(name, 'a'), p : p || '-' || name) FROM {PL} ORDER BY id",
    "SELECT id, {T}({SPLIT}(name, 'a'), p : LENGTH(p) + id) FROM {PL} ORDER BY id",
    "SELECT pl.id, {T}({SPLIT}(pl.name, 'a'), p : CAST(pl.id AS VARCHAR) || p) FROM {PL} AS pl ORDER BY pl.id",
    "SELECT id, {F}({SPLIT}(name, 'a'), p : LENGTH(p) < id) FROM {PL} ORDER BY id",
    "SELECT id, {ANY}({SPLIT}(name, 'a'), p : LENGTH(p) * 2 > LENGTH(name)) FROM {PL} ORDER BY id",
    "SELECT id, {T}(ints, p : p + id) FROM {AT} ORDER BY id",
    "SELECT id, {F}(ints, p : p > id) FROM {AT} ORDER BY id",
    "SELECT id, {ANY}(strs, p : LENGTH(p) = id), {ALL}(ints, p : p <> id) FROM {AT} ORDER BY id",
    # the parameter shadows a column of the same name
    "SELECT id, {T}({SPLIT}('x,y', ','), name : UPPER(name)) FROM {PL} ORDER BY id",
    "SELECT id, {T}(ints, id : id * 2) FROM {AT} ORDER BY id",
    # WHERE / boolean composition
    "SELECT name FROM {PL} WHERE {ANY}({SPLIT}(name, 'r'), p : LENGTH(p) = 1) ORDER BY name",
    "SELECT name FROM {PL} WHERE {ALL}({SPLIT}(name, 'r'), p : LENGTH(p) > 1) ORDER BY name",
    "SELECT name FROM {PL} WHERE {ANY}({SPLIT}(name, 'r'), p : LENGTH(p) = 1) AND id > 3 ORDER BY name",
    "SELECT name FROM {PL} WHERE {ANY}({SPLIT}(name, 'r'), p : LENGTH(p) = 1) OR id = 3 ORDER BY name",
    "SELECT name FROM {PL} WHERE NOT {ALL}({SPLIT}(name, 'u'), p : p <> '') ORDER BY name",
    "SELECT name FROM {PL} WHERE {LEN}({F}({SPLIT}(name, 'a'), p : p IN ('M', 'J', 'S'))) > 0 ORDER BY name",
    "SELECT id FROM {AT} WHERE {ANY}(ints, p : p > 5) ORDER BY id",
    "SELECT id FROM {AT} WHERE {ALL}(ints, p : p > 0) ORDER BY id",
    "SELECT id FROM {AT} WHERE {ANY}(strs, p : p IS NULL) ORDER BY id",
    "SELECT id FROM {AT} WHERE {LEN}({F}(ints, p : p IS NOT NULL)) = {LEN}(ints) ORDER BY id",
    # CASE
    "SELECT id, CASE WHEN {ANY}(ints, p : p > 5) THEN 'some' WHEN {ALL}(ints, p : p <= 5) THEN 'none' ELSE 'unknown' END FROM {AT} ORDER BY id",
    "SELECT id, CASE WHEN {LEN}({F}(strs, p : LENGTH(p) > 2)) > 0 THEN 'long' ELSE 'short' END FROM {AT} ORDER BY id",
    # aggregates over lambda results
    "SELECT SUM({LEN}({F}(ints, p : p > 0))) FROM {AT}",
    "SELECT COUNT(*) FROM {AT} WHERE {ANY}(bools, p : p)",
    "SELECT MAX({LEN}({T}(strs, p : UPPER(p)))) FROM {AT}",
    "SELECT COUNT({ALL}(floats, p : p > 0)) FROM {AT}",
    "SELECT SUM(CASE WHEN {ANY}(missions, p : p LIKE 'Apollo%') THEN 1 ELSE 0 END) FROM {AS}",
    "SELECT year, COUNT(*) FROM {AS} WHERE {ANY}(missions, p : p LIKE 'Apollo%') GROUP BY year ORDER BY year",
    "SELECT gender, SUM({LEN}({F}(missions, p : p LIKE 'STS%'))) FROM {AS} GROUP BY gender ORDER BY gender",
    # GROUP BY / HAVING over an aggregated array (order-independent answers only)
    "SELECT LENGTH(name) AS n, {LEN}({F}(ARRAY_AGG(name), p : p LIKE 'M%')) FROM {PL} GROUP BY LENGTH(name) ORDER BY n",
    "SELECT LENGTH(name) AS n, {ANY}(ARRAY_AGG(name), p : p LIKE 'M%') FROM {PL} GROUP BY LENGTH(name) ORDER BY n",
    "SELECT LENGTH(name) AS n FROM {PL} GROUP BY LENGTH(name) HAVING {ANY}(ARRAY_AGG(name), p : p LIKE '%n%') ORDER BY n",
    "SELECT LENGTH(name) AS n FROM {PL} GROUP BY LENGTH(name) HAVING {ALL}(ARRAY_AGG(name), p : LENGTH(p) = LENGTH(name)) ORDER BY n",
    "SELECT LENGTH(name) AS n, {LEN}({F}(ARRAY_AGG(name), p : LENGTH(p) + 1 > LENGTH(name))) FROM {PL} GROUP BY LENGTH(name) ORDER BY n",
    "SELECT year, {LEN}({F}(ARRAY_AGG(name), p : p LIKE 'N%')) AS c FROM {AS} GROUP BY year ORDER BY year",
    "SELECT year FROM {AS} GROUP BY year HAVING {ANY}(ARRAY_AGG(name), p : p LIKE 'Neil%') ORDER BY year",
    "SELECT LENGTH(name) AS n FROM {PL} GROUP BY LENGTH(name) ORDER BY {ANY}(ARRAY_AGG(name), p : p LIKE 'M%'), n",
    # ORDER BY a lambda result
    "SELECT name FROM {PL} ORDER BY {LEN}({F}({SPLIT}(name, 'u'), p : LENGTH(p) > 1)), name",
    "SELECT id FROM {AT} ORDER BY {ANY}(ints, p : p > 5), id",
    # subqueries, CTEs, set operations, joins
    "SELECT n FROM (SELECT {LEN}({F}({SPLIT}(name, 'e'), p : p <> '')) AS n FROM {PL}) AS s ORDER BY n",
    "SELECT COUNT(*) FROM (SELECT {T}({SPLIT}(name, 'a'), p : UPPER(p)) AS u FROM {PL}) AS s WHERE {ANY}(u, q : q = 'S')",
    "WITH parts AS (SELECT id, {SPLIT}(name, 'a') AS a FROM {PL}) SELECT id, {T}(a, p : LENGTH(p)) FROM parts ORDER BY id",
    "WITH parts AS (SELECT id, {SPLIT}(name, 'a') AS a FROM {PL}) SELECT COUNT(*) FROM parts WHERE {ALL}(a, p : p <> '')",
    "SELECT id, {LEN}({F}(a, p : p <> '')) FROM (SELECT id, {SPLIT}(name, 'r') AS a FROM {PL}) AS s ORDER BY id",
    "SELECT name FROM {PL} WHERE id IN (SELECT id FROM {AT} WHERE {ANY}(ints, p : p > 5)) ORDER BY name",
    "SELECT u FROM (SELECT {LEN}({F}({SPLIT}(name, 'a'), p : p <> '')) AS u FROM {PL} UNION ALL SELECT {LEN}({F}(ints, p : p > 0)) FROM {AT}) AS s ORDER BY u",
    "SELECT pl.name, arr.id FROM {PL} AS pl INNER JOIN {AT} AS arr ON pl.id = arr.id WHERE {ANY}(arr.ints, p : p < pl.id) ORDER BY pl.name",
    "SELECT pl.id, {T}(arr.strs, p : p || pl.name) FROM {PL} AS pl INNER JOIN {AT} AS arr ON pl.id = arr.id ORDER BY pl.id",
    # lambdas next to the same row expression outside them
    "SELECT UPPER(name), {T}({SPLIT}('a,b', ','), p : p || UPPER(name)) FROM {PL} ORDER BY id",
    "SELECT {T}({SPLIT}('a,b', ','), p : p || UPPER(name)), UPPER(name) FROM {PL} ORDER BY id",
    "SELECT id + 1, {T}(ints, id : id + 1) FROM {AT} ORDER BY id",
    # an ARRAY of ARRAY: the element is itself an array, so only bodies that test it whole
    "SELECT id, {T}(nested, p : p IS NULL) FROM {AT} ORDER BY id",
    "SELECT id, {ANY}(nested, p : p IS NULL), {ALL}(nested, p : p IS NOT NULL) FROM {AT} ORDER BY id",
    "SELECT COUNT(*) FROM {AT} WHERE {ANY}(nested, p : p IS NULL)",
    # DISTINCT / LIMIT over lambda results
    "SELECT DISTINCT {ANY}(ints, p : p > 5) AS a FROM {AT} ORDER BY a",
    "SELECT id, {F}(ints, p : p > 0) FROM {AT} ORDER BY id LIMIT 3",
    "SELECT id, {F}(ints, p : p > 0) FROM {AT} ORDER BY id LIMIT 3 OFFSET 4",
]


# --- refusals (Opteryx by design; no DuckDB counterpart) ------------------------------

REFUSALS = [
    ("SELECT LAMBDA x : x", "only allowed as the second argument"),
    ("SELECT SPLIT('a', LAMBDA x : x)", "only allowed as the second argument"),
    ("SELECT UPPER(LAMBDA x : x)", "only allowed as the second argument"),
    ("SELECT TRANSFORM(LAMBDA x : x, SPLIT('a', ','))", "takes an array and a lambda"),
    ("SELECT TRANSFORM(SPLIT('a', ','))", "takes an array and a lambda"),
    ("SELECT TRANSFORM(SPLIT('a', ','), UPPER('a'))", "takes an array and a lambda"),
    ("SELECT TRANSFORM(SPLIT('a', ','), LAMBDA x : x, 1)", "takes an array and a lambda"),
    ("SELECT TRANSFORM(SPLIT('a', ','), LAMBDA x, y : x)", "exactly one parameter"),
    ("SELECT TRANSFORM(name, LAMBDA x : x) FROM $planets", "requires an ARRAY as its first argument"),
    ("SELECT FILTER(id, LAMBDA x : TRUE) FROM $planets", "requires an ARRAY as its first argument"),
    ("SELECT ANY_MATCH(1, LAMBDA x : TRUE)", "requires an ARRAY as its first argument"),
    ("SELECT FILTER(SPLIT('a,b', ','), LAMBDA x : LENGTH(x))", "requires a BOOLEAN LAMBDA body"),
    ("SELECT ANY_MATCH(SPLIT('a,b', ','), LAMBDA x : x)", "requires a BOOLEAN LAMBDA body"),
    ("SELECT ALL_MATCH(SPLIT('a,b', ','), LAMBDA x : 1)", "requires a BOOLEAN LAMBDA body"),
    ("SELECT TRANSFORM(SPLIT('a,b', ','), LAMBDA x : SUM(1))", "cannot contain an aggregate or window function"),
    ("SELECT TRANSFORM(SPLIT('a,b', ','), LAMBDA x : COUNT(*))", "cannot contain an aggregate or window function"),
    ("SELECT TRANSFORM(SPLIT('a,b', ','), LAMBDA x : ROW_NUMBER() OVER ())", "cannot contain an aggregate or window function"),
    ("SELECT TRANSFORM(SPLIT('a,b', ','), LAMBDA x : (SELECT 1))", "cannot contain a subquery"),
    ("SELECT ANY_MATCH(SPLIT('a,b', ','), LAMBDA x : EXISTS (SELECT 1))", "cannot contain a subquery"),
    ("SELECT TRANSFORM(SPLIT('a,b', ','), LAMBDA x : SPLIT(x, 'b'))", "returns ARRAY is not supported"),
    ("SELECT TRANSFORM(SPLIT('a,b', ','), LAMBDA x : LENGTH(SPLIT(x, 'b')))", "an array computed inside a LAMBDA body"),
    ("SELECT ANY_MATCH(SPLIT('a,b', ','), LAMBDA x : ANY_MATCH(SPLIT(x, ''), LAMBDA y : y = 'a'))", "an array computed inside a LAMBDA body"),
    ("SELECT TRANSFORM(SPLIT('a,b', ','), LAMBDA x : NULL)", "returns NULL is not supported"),
    ("SELECT FILTER(nested, LAMBDA x : TRUE) FROM testdata.flat.array_types", "FILTER: an ARRAY of ARRAY is not supported"),
    ("SELECT TRANSFORM(nested, LAMBDA x : x) FROM testdata.flat.array_types", "returns ARRAY is not supported"),
    ("SELECT nested[0] FROM testdata.flat.array_types", "subscripts an ARRAY of ARRAY"),
    ("SELECT ANY_MATCH(nested, LAMBDA x : x[0] = 1) FROM testdata.flat.array_types", "an array operation inside a LAMBDA body"),
    ("SELECT TRANSFORM(SPLIT('a', ','), LAMBDA x : y)", "cannot be found"),
    ("SELECT LENGTH(name) AS n, TRANSFORM(ARRAY_AGG(name), LAMBDA x : x || CAST(id AS VARCHAR)) FROM $planets GROUP BY LENGTH(name)", "Column `id`"),
    ("SELECT COUNT(*) FILTER (WHERE id > 1) FROM $planets", "is not supported"),
    ("SELECT TRANSFORM(SPLIT('3,x', ','), LAMBDA x : CAST(x AS INTEGER))", "is not a whole number"),
]


# --- generation ----------------------------------------------------------------------

_DUCK_RUNTIME_ERRORS = ("OutOfRangeException", "ConversionException", "InvalidInputException")


def duck_answer(connection, sql: str):
    """DuckDB's rows, rendered as the driver renders Opteryx's, or None when DuckDB
    raises a runtime (data) error - the case then expects Opteryx to raise."""
    try:
        rows = connection.sql(sql).fetchall()
    except duckdb.Error as err:
        if type(err).__name__ in _DUCK_RUNTIME_ERRORS:
            return None
        raise RuntimeError(f"DuckDB could not run a battery case - fix the template:\n{sql}\n{err}") from err
    return [[_format_cell(_normalise(value)) for value in row] for row in rows]


def _normalise(value):
    """DuckDB returns temporal values as Python objects; the driver prints Opteryx's
    the same way only after this (a timestamp is printed with its UTC offset)."""
    import datetime

    if isinstance(value, list):
        return [_normalise(v) for v in value]
    if isinstance(value, datetime.datetime) and value.tzinfo is None:
        return str(value.replace(tzinfo=datetime.timezone.utc))
    if isinstance(value, datetime.date):
        return str(value)
    if isinstance(value, float) and value == 0.0:
        # draken canonicalises -0.0 to +0.0 at ingestion (by design); DuckDB keeps the sign
        return 0.0
    return value


def opteryx_answer(session, sql: str):
    try:
        rows = []
        for morsel in session.execute_to_morsels(sql):
            columns = [morsel.column(name).to_pylist() for name in morsel.column_names]
            rows.extend([[_format_cell(_normalise(v)) for v in row] for row in zip(*columns)])
        return rows
    except Exception as err:  # noqa: BLE001 - a triage report, not control flow
        return f"ERROR {type(err).__name__}: {str(err)[:200]}"


def write(path: str, header: str, cases: list[tuple[str, object]]) -> None:
    lines = [header, ""]
    for sql, rows in cases:
        if rows is None:
            lines += ["statement error", sql, ""]
            continue
        width = len(rows[0]) if rows else 1
        lines += [f"query {'T' * width}", sql, "----"]
        lines += [" ".join(row) for row in rows]
        lines.append("")
    with open(path, "w", encoding="utf-8") as handle:
        handle.write("\n".join(lines))


_HEADER = (
    "# GENERATED by dev/generate_array_lambda_battery.py - DO NOT EDIT.\n"
    "# Expected answers are DuckDB's, over the same parquet files; Opteryx's are never\n"
    "# written here. Regenerate: python3.14 dev/generate_array_lambda_battery.py\n"
    "# {what}"
)


def main() -> int:
    import opteryx

    connection = duckdb.connect()
    connection.execute("SET default_null_order = 'nulls_first'")  # Opteryx's order
    session = opteryx.session()
    groups = {
        "elements": ("every body over every element type and source", list(element_cases()) + list(missions_cases())),
        "syntax": ("one statement, many spellings", [("syntax", s) for s in SYNTAX]),
        "contexts": ("where a lambda can stand: captures, WHERE, CASE, GROUP BY, HAVING, joins, set ops", [("contexts", s) for s in CONTEXTS]),
    }
    disagreements = []
    total = 0
    for group, (what, templates) in groups.items():
        cases = []
        for _label, template in templates:
            opteryx_sql = render(template, "opteryx")
            expected = duck_answer(connection, render(template, "duckdb"))
            cases.append((opteryx_sql, expected))
        if group == "syntax":
            for opteryx_sql, duck_sql in SPELLINGS:
                cases.append((opteryx_sql, duck_answer(connection, duck_sql)))
        for opteryx_sql, expected in cases:
            actual = opteryx_answer(session, opteryx_sql)
            agrees = (isinstance(actual, str) and expected is None) or actual == expected
            if not agrees:
                disagreements.append((group, opteryx_sql, expected, actual))
        total += len(cases)
        write(os.path.join(OUT_DIR, f"array_lambda_battery_{group}.slt"), _HEADER.format(what=what), cases)

    refusal_lines = [_HEADER.format(what="refusals by design (no DuckDB counterpart)"), ""]
    for sql, message in REFUSALS:
        refusal_lines += [f"statement error {re.escape(message)}", sql, ""]
        actual = opteryx_answer(session, sql)
        if not (isinstance(actual, str) and message in actual):
            disagreements.append(("refusals", sql, f"error containing {message!r}", actual))
    total += len(REFUSALS)
    with open(os.path.join(OUT_DIR, "array_lambda_battery_refusals.slt"), "w", encoding="utf-8") as handle:
        handle.write("\n".join(refusal_lines))

    print(f"{total} cases written; {len(disagreements)} where Opteryx disagrees with the expectation")
    for group, sql, expected, actual in disagreements:
        print(f"\n[{group}] {sql}\n  expected: {expected}\n  opteryx:  {actual}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
