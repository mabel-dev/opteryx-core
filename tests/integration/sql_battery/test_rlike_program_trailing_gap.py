"""
Regression tests: RLIKE SIMD op-program (blob v2) support for a trailing
`.*$` gap — i.e. a pattern that ends in a non-dotall wildcard with nothing
between the last gap and `$` (e.g. `^http://.*catalog.*$`).

tyran compiles these to its literal program with the terminal op
LMOP_TAIL_NO_NEWLINE (tyran/include/tyran/literal_program.h):
accept iff there is no '\\n' between the cursor and the (already
newline-bounded) window end.

Oracle: NOT Python `re` — RE2's `$` is strict end-of-text, and does not share
Python re's "before a trailing newline" special case. The oracle is tyran's
general matcher (a program compiled without match_only), which the tyran unit
tests check against RE2.
"""

import os
import random
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import opteryx
import tyran


TRAILING_GAP_PATTERNS = [
    "^foo.*$",
    "^http://.*catalog.*$",
    "^http.*catalog.*$",
    "^a.*b.*$",
    "catalog.*$",
    "http.*catalog.*$",
]

EDGE_VALUES = [
    "foo", "foobar", "foo\n", "foo\nbar", "", "\n", "\n\n",
    "http://x.com/catalog", "catalogfoo\ncatalogbar",
    "acatalogb\ncatalog", "xcatalogx", "a\nb", "ab", "aXXXb",
    "http://catalog", "xhttp://catalogx", "http://x\ncatalog",
    "catalog", "catalog\n", "\ncatalog", "acatalog\nbcatalog",
]


def _match(pattern, value):
    """subject RLIKE pattern via a VALUES table + bind param (avoids SQL
    literal newline round-trip mangling — see test_rlike_dfa_regression.py's
    module comment on SUBJECTS)."""
    sql = "SELECT s RLIKE '%s' AS m FROM (VALUES (?)) AS t(s)" % pattern.replace("'", "''")
    for morsel in opteryx.session().execute_to_morsels(sql, params=[value]):
        for row in morsel:
            return list(row)[0]
    raise AssertionError("no row returned")


def _tier(pattern):
    return tyran.Regex(tyran.compile(pattern.encode(), match_only=True)).tier


@pytest.mark.parametrize("pattern", TRAILING_GAP_PATTERNS)
def test_trailing_gap_compiles_to_the_literal_program(pattern):
    assert _tier(pattern) == "literal-program", pattern


@pytest.mark.parametrize("pattern", TRAILING_GAP_PATTERNS)
def test_trailing_gap_matches_the_general_matcher(pattern):
    """RLIKE (on the literal program) must answer as tyran's general matcher —
    which tests/unit/tyran checks against RE2 — across newline-heavy cases."""
    random.seed(hash(pattern) & 0xFFFF)
    alphabet = "abcxyz\n"
    values = list(EDGE_VALUES)
    for _ in range(100):
        n = random.randint(0, 14)
        values.append("".join(random.choice(alphabet) for _ in range(n)))

    general = tyran.Regex(tyran.compile(pattern.encode()))
    for value in values:
        assert _match(pattern, value) == general.is_match(value.encode()), (pattern, value)


def test_unanchored_trailing_gap_is_not_a_literal_program():
    """A trailing gap with no `$` anchor stays out of the literal program
    (LMOP_TAIL_NO_NEWLINE relies on the line driver's newline-bounded window,
    which requires LFLAG_ANCHOR_END)."""
    assert _tier("^foo.*") == "table"
    assert _tier("foo.*") == "table"


if __name__ == "__main__":  # pragma: no cover
    import traceback

    tests = [v for k, v in dict(globals()).items() if k.startswith("test_")]
    passed = failed = 0
    for t in tests:
        params = None
        marks = getattr(t, "pytestmark", [])
        for m in marks:
            if m.name == "parametrize":
                params = m.args[1]
        cases = params if params is not None else [None]
        for case in cases:
            try:
                t(case) if case is not None else t()
                passed += 1
            except Exception:  # noqa: BLE001
                failed += 1
                print(f"FAILED {t.__name__}({case!r})")
                traceback.print_exc()
    print(f"\n{passed} passed, {failed} failed")
    if failed:
        sys.exit(1)
