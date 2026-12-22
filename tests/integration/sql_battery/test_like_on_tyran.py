"""
A case-sensitive LIKE the optimizer does not turn into an affix or contains test,
LIKE ANY, and NOT LIKE ALL run as RLIKE on tyran
(predicate_rewriter.rewrite_like_to_tyran; docs/TYRAN_REGEX_ENGINE_DESIGN.md
step 6). `%` is any run of bytes, newlines included; `_` is one byte.

Oracle: Python `re` over the bytes, with the pattern translated independently.
"""

import os
import random
import re
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import opteryx
from opteryx.exceptions import NotSupportedError
from opteryx.planner.binder.pattern_compile import like_to_regex


def _reference(pattern, value):
    rx = b"".join(
        b".*" if c == b"%" else b"." if c == b"_" else re.escape(c)
        for c in (pattern[i : i + 1] for i in range(len(pattern)))
    )
    return re.fullmatch(rx, value, re.DOTALL) is not None


random.seed(6)
ALPHABET = ["a", "b", "c", ".", "*", "\\", "[", "(", "$", "^", "|", "+", "?", "é", " "]
VALUES = ["", "a", "ab", "abc", "a.c", "a\nb", "a\\b", "é", "aé", "[a]", "a*b", "$", None]
for _ in range(80):
    VALUES.append("".join(random.choice(ALPHABET + ["\n"]) for _ in range(random.randint(0, 9))))
PATTERNS = ["%", "", "_", "a_c", "%a_%", "a%b%c", "%.%", "%*%b", "%\\%", "_é%", "%[a]%", "^%", "%$"]
for _ in range(40):
    PATTERNS.append("".join(random.choice(ALPHABET + ["%", "_"]) for _ in range(random.randint(1, 6))))


def _rows(where, values):
    sql = "SELECT s FROM (VALUES %s) AS t(s) WHERE %s" % (", ".join("(?)" for _ in values), where)
    return sorted(
        list(row)[0] for m in opteryx.session().execute_to_morsels(sql, params=values) for row in m
    )


def _q(pattern):
    return pattern.replace("'", "''")


def _expected(values, keep):
    return sorted(v for v in values if v is not None and keep(v.encode()))


@pytest.mark.parametrize("pattern", PATTERNS)
def test_like_matches_reference(pattern):
    p = pattern.encode()
    assert _rows("s LIKE '%s'" % _q(pattern), VALUES) == _expected(VALUES, lambda v: _reference(p, v))
    assert _rows("s NOT LIKE '%s'" % _q(pattern), VALUES) == _expected(
        VALUES, lambda v: not _reference(p, v)
    )


@pytest.mark.parametrize("i", range(10))
def test_like_any_and_not_like_all_match_reference(i):
    group = PATTERNS[13 + 3 * i : 16 + 3 * i]
    ps = [p.encode() for p in group]
    ored = " OR ".join("s LIKE '%s'" % _q(p) for p in group)
    anded = " AND ".join("s NOT LIKE '%s'" % _q(p) for p in group)
    explicit = "s LIKE ANY (%s)" % ", ".join("'%s'" % _q(p) for p in group)
    hit = lambda v: any(_reference(p, v) for p in ps)
    assert _rows(ored, VALUES) == _expected(VALUES, hit)
    assert _rows(explicit, VALUES) == _expected(VALUES, hit)
    assert _rows(anded, VALUES) == _expected(VALUES, lambda v: not hit(v))


def test_translation():
    assert like_to_regex(b"%") == b""
    assert like_to_regex(b"") == b"^$"
    assert like_to_regex(b"a%%b_") == b"^a.*b.$"
    assert like_to_regex(b"%a.") == b"a\\x2e$"



@pytest.mark.parametrize("pattern", PATTERNS[:20])
def test_like_over_varbinary_matches_reference(pattern):
    # VARBINARY has the same byte semantics, and is rewritten the same way
    p = pattern.encode()
    got = _rows("CAST(s AS VARBINARY) LIKE '%s'" % _q(pattern), VALUES)
    assert got == _expected(VALUES, lambda v: _reference(p, v))


def test_pattern_too_large_is_a_sql_error():
    with pytest.raises(NotSupportedError, match="pattern too large"):
        _rows("s LIKE 'a%sb%%c'" % ("_" * 120_000), ["abc"])
