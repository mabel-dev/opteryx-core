"""
REGEXP_EXTRACT and REGEXP_COUNT run on tyran (docs/TYRAN_REGEX_ENGINE_DESIGN.md):
the optimizer compiles the constant pattern and rewrites the calls to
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
from opteryx.exceptions import IncompatibleTypesError, InvalidFunctionParameterError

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
    # the optimizer rewrites a regex call inside another call's arguments too
    assert _column(sql, ["abc", "xy"]) == expected
