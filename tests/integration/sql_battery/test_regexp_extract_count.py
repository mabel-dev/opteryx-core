"""
REGEXP_EXTRACT and REGEXP_COUNT run on tyran (docs/TYRAN_REGEX_ENGINE_DESIGN.md):
the binder compiles the constant pattern and lowers the calls to
_TYRAN_EXTRACT / _TYRAN_COUNT.

Oracle: Python `re`, on patterns whose meaning is the same in RE2 and `re`
(ASCII, no `$`, which differ on a trailing newline).
"""

import os
import random
import re
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import opteryx
from opteryx.exceptions import (
    IncompatibleTypesError,
    IncorrectTypeError,
    InvalidFunctionParameterError,
)

PATTERNS = [
    ("a", 0), ("ab", 0), ("a+", 0), ("[0-9]+", 0), ("(a)(b)?", 1), ("(a)(b)?", 2),
    ("(x)?a", 1), ("^ab", 0), ("b.c", 0), ("(?i)AB", 0), ("([^=]+)=([^&]*)", 2),
    ("", 0), ("x*", 0), ("(ab|a)c", 1), ("\\bab\\b", 0),
]

random.seed(5)
VALUES = ["", "a", "ab", "abc", "aab", "b=1&c=2", "x", "AB ab", "a\nb", "12 345 6", None]
for _ in range(60):
    VALUES.append("".join(random.choice("abcx=&1 \n") for _ in range(random.randint(0, 12))))


def _column(sql, values):
    rows = ", ".join("(?)" for _ in values)
    sql = sql % ("(VALUES %s) AS t(s)" % rows)
    return [list(row)[0] for m in opteryx.session().execute_to_morsels(sql, params=values) for row in m]


def _quote(pattern):
    return pattern.replace("'", "''")


@pytest.mark.parametrize("pattern,group", PATTERNS)
def test_extract_matches_re(pattern, group):
    got = _column("SELECT REGEXP_EXTRACT(s, '%s', %d) FROM %%s" % (_quote(pattern), group), VALUES)
    expected = []
    for value in VALUES:
        hit = None if value is None else re.search(pattern, value)
        expected.append(None if hit is None else hit.group(group))
    assert got == expected


@pytest.mark.parametrize("pattern,_", PATTERNS)
def test_count_matches_re(pattern, _):
    got = _column("SELECT REGEXP_COUNT(s, '%s') FROM %%s" % _quote(pattern), VALUES)
    assert got == [None if v is None else _re2_count(pattern, v) for v in VALUES]


def _re2_count(pattern, value):
    # RE2 (and REGEXP_REPLACE) skips an empty match where the last match ended;
    # Python's re keeps it: 'x*' on 'x' is 1 here, 2 in re.findall.
    count, last_end = 0, -1
    for hit in re.finditer(pattern, value):
        if hit.start() == hit.end() == last_end:
            continue
        count, last_end = count + 1, hit.end()
    return count


def test_extract_default_group():
    # the first group when the pattern has one, else the whole match
    assert _column("SELECT REGEXP_EXTRACT(s, 'a(b)') FROM %s", ["xab"]) == ["b"]
    assert _column("SELECT REGEXP_EXTRACT(s, 'ab') FROM %s", ["xab"]) == ["ab"]


@pytest.mark.parametrize("group", ["2", "-1"])
def test_extract_group_out_of_range_is_refused(group):
    with pytest.raises(InvalidFunctionParameterError):
        _column("SELECT REGEXP_EXTRACT(s, 'a(b)', %s) FROM %%s" % group, ["ab"])


def test_extract_group_must_be_an_integer():
    with pytest.raises(IncompatibleTypesError):
        _column("SELECT REGEXP_EXTRACT(s, 'a(b)', '1') FROM %s", ["ab"])


def test_unsupported_pattern_is_refused():
    with pytest.raises(InvalidFunctionParameterError):
        _column("SELECT REGEXP_COUNT(s, '(a)\\1') FROM %s", ["aa"])


@pytest.mark.parametrize(
    "sql,expected",
    [
        ("SELECT LENGTH(REGEXP_EXTRACT(s, 'a.')) FROM %s", [2, None]),
        ("SELECT UPPER(REGEXP_EXTRACT(s, 'a(.)')) FROM %s", ["B", None]),
        ("SELECT LENGTH(REGEXP_REPLACE(s, 'a', 'xyz')) FROM %s", [5, 2]),
        ("SELECT ABS(REGEXP_COUNT(s, '[a-z]')) FROM %s", [3, 2]),
        ("SELECT s FROM %s WHERE LENGTH(REGEXP_EXTRACT(s, 'a.')) = 2", ["abc"]),
    ],
)
def test_regex_call_nested_in_another_function(sql, expected):
    # the binder lowers a regex call inside another call's arguments too
    assert _column(sql, ["abc", "xy"]) == expected


@pytest.mark.parametrize(
    "call",
    [
        "REGEXP_REPLACE(s, CAST(NULL AS VARCHAR), 'b')",
        "REGEXP_REPLACE(s, 'a', CAST(NULL AS VARCHAR))",
        "REGEXP_EXTRACT(s, CAST(NULL AS VARCHAR))",
        "REGEXP_EXTRACT(s, CAST(NULL AS VARCHAR), 1)",
        "REGEXP_EXTRACT(s, 'a(.)', CAST(NULL AS INT64))",
        "REGEXP_COUNT(s, CAST(NULL AS VARCHAR))",
    ],
)
def test_null_operand_is_null_for_every_row(call):
    values = ["abc", "a value longer than twelve bytes", None, "abc"]
    assert _column("SELECT %s FROM %%s" % call, values) == [None] * 4


def test_constant_expression_operands():
    assert _column("SELECT REGEXP_REPLACE(s, 'a' || 'b', UPPER('x')) FROM %s", ["cab"]) == ["cX"]
    assert _column("SELECT REGEXP_EXTRACT(s, 'a(.)', 1 + 0) FROM %s", ["cab"]) == ["b"]


@pytest.mark.parametrize("call", ["REGEXP_COUNT(s, s)", "REGEXP_REPLACE(s, 'a', s)"])
def test_operand_that_varies_per_row_is_refused(call):
    with pytest.raises(InvalidFunctionParameterError, match="could not be reduced to a constant"):
        _column("SELECT %s FROM %%s" % call, ["ab"])


@pytest.mark.parametrize(
    "sql,expected",
    [
        ("SELECT s FROM %s ORDER BY REGEXP_COUNT(s, 'a') DESC", ["aaa", "aab", "abb"]),
        ("SELECT ROW_NUMBER() OVER (PARTITION BY REGEXP_REPLACE(s, 'b', '') ORDER BY s) FROM %s", [1, 1, 1]),
        (
            "SELECT t.s FROM %s INNER JOIN (VALUES ('xxb')) AS u(s) "
            "ON REGEXP_REPLACE(t.s, 'a', 'x') = REGEXP_REPLACE(u.s, 'a', 'x')",
            ["aab"],
        ),
    ],
)
def test_regex_call_outside_select_and_where(sql, expected):
    assert _column(sql, ["abb", "aaa", "aab"]) == expected


@pytest.mark.parametrize("flag", ["disable_predicate_rewrite", "disable_function_rewrite"])
def test_runs_without_the_rewrite_strategies(flag, monkeypatch):
    # compiling the pattern is a lowering, not an optimization
    from opteryx import config

    monkeypatch.setattr(config.features, flag, True)
    sql = "SELECT REGEXP_REPLACE(s, 'a', 'x') FROM %s WHERE REGEXP_COUNT(s, 'a') = 2"
    assert _column(sql, ["aab", "abb"]) == ["xxb"]


def _text(expression, value="héllo-Ω", string_type="NVARCHAR"):
    return _column(
        "SELECT " + expression + " FROM (SELECT CAST(s AS " + string_type + ") AS n FROM %s) AS u",
        [value],
    )[0]


@pytest.mark.parametrize(
    "expression,expected",
    [
        ("LENGTH(REGEXP_REPLACE(n, '-', ''))", 6),
        ("LENGTH(REGEXP_REPLACE(n, 'zz', ''))", 7),
        ("LENGTH(REGEXP_REPLACE(n, '^([^-]+)-.*$', '\\1'))", 5),
        ("LENGTH(REGEXP_EXTRACT(n, '^([^-]+)'))", 5),
        ("POSITION('-' IN REGEXP_REPLACE(n, 'x', 'x'))", 6),
        ("REGEXP_REPLACE(n, '-', '') ILIKE '%%ω'", True),
        ("REVERSE(REGEXP_REPLACE(n, '-', ''))", "Ωolléh"),
        ("SUBSTRING(REGEXP_REPLACE(n, '-', ''), 1, 2)", "hé"),
        ("REGEXP_REPLACE(n, '-', '') || n", "hélloΩhéllo-Ω"),
        ("REGEXP_REPLACE(n, '[^a-z-]', '')", "hllo-"),  # a character's every byte
    ],
)
def test_nvarchar_stays_nvarchar(expression, expected):
    assert _text(expression) == expected


@pytest.mark.parametrize(
    "replacement,expected",
    [
        (r"\1", "M"), (r"\\1", r"\1"), (r"\\\1", r"\M"), (r"\\\\1", r"\\1"),
        (r"\\", "\\"), (r"\\x", r"\x"),
    ],
)
@pytest.mark.parametrize("prefix", ["", "r"])
def test_two_backslashes_in_a_replacement_are_one(prefix, replacement, expected):
    assert _text(f"REGEXP_REPLACE(n, '^(M).*$', {prefix}'{replacement}')", "Mercury") == expected


def test_varbinary_stays_varbinary():
    assert _text("REGEXP_REPLACE(n, '^.', '')", "é", "VARBINARY") == b"\xa9"
    assert _text("REGEXP_EXTRACT(n, '^.')", "é", "VARBINARY") == b"\xc3"


@pytest.mark.parametrize(
    "expression",
    ["REGEXP_REPLACE(n, '^.', '')", "REGEXP_REPLACE(n, '^([^\\xA9]+)\\xA9.*$', '\\1')", "REGEXP_EXTRACT(n, '^.')"],
)
def test_nvarchar_is_not_cut_inside_a_character(expression):
    # `.` is one byte
    with pytest.raises(RuntimeError, match="part of a multi-byte character"):
        _text(expression, "éa")
    # a NUL does not hide what follows it
    with pytest.raises(RuntimeError, match="part of a multi-byte character"):
        _text("REGEXP_EXTRACT(n, '^...')", "a\x00é")


def _rows(sql):
    return [list(row) for m in opteryx.session().execute_to_morsels(sql) for row in m]


@pytest.mark.parametrize(
    "expression,shown",
    [
        ("REGEXP_REPLACE(name, 'a', 'it''s')", "REGEXP_REPLACE(name,'a','it''s')"),
        ("REGEXP_EXTRACT(name, '(a)(b)', 2)", "REGEXP_EXTRACT(name,'(a)(b)',2)"),
        ("REGEXP_COUNT(name, 'a')", "REGEXP_COUNT(name,'a')"),
        ("(name RLIKE 'a.b')", "name RLIKE 'a.b'"),
    ],
)
def test_errors_and_explain_show_the_pattern_not_the_program(expression, shown):
    with pytest.raises(IncorrectTypeError) as err:
        _rows("SELECT %s || id FROM $planets" % expression)
    assert shown in str(err.value)
    plan = str(_rows("EXPLAIN SELECT COUNT(*) FROM $planets GROUP BY %s" % expression))
    assert shown in plan.replace("\\'", "'")
    for text in (str(err.value), plan):
        assert "TYR" not in text


def test_explain_shows_a_rewritten_like_as_its_regex():
    plan = str(_rows("EXPLAIN SELECT name FROM $planets WHERE name LIKE '%a%e%'"))
    assert "RLIKE '(?s)a.*e'" in plan and "TYR" not in plan


def test_calls_that_differ_are_not_one_column():
    # an expression's text is its identity in the planner
    sql = (
        "SELECT REGEXP_REPLACE(name, 'a', '1'), REGEXP_REPLACE(name, 'a', '2'), "
        "REGEXP_EXTRACT(name, '(a)(r)', 1), REGEXP_EXTRACT(name, '(a)(r)', 2), "
        "REGEXP_EXTRACT(name, '(a)(r)', 0), REGEXP_EXTRACT(name, '(a)(r)', CAST(NULL AS INTEGER)), "
        "REGEXP_COUNT(name, 'a'), REGEXP_COUNT(name, '[ah]') "
        "FROM $planets WHERE id = 3"
    )
    assert _rows(sql) == [["E1rth", "E2rth", "a", "r", "ar", None, 1, 2]]
