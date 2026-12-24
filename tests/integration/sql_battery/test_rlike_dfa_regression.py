"""
Regression tests: RLIKE / NOT RLIKE / `~` backed by the native byte-DFA engine.

Before this work RLIKE had no native dispatch path at all — every RLIKE query
failed at plan time with NotSupportedError (the generic BC_COMPARE gate only
admits op codes 1-6, and there was no draken_rlike kernel or bind-time
lowering arm). Now:

  - binder/pattern_compile.compile_rlike_pattern compiles a *literal* pattern
    into a tyran program at bind time (RE2 parser only),
  - compiled_expression.pyx lowers RLike/NotRLike to the draken_rlike C-ABI
    kernel (BC_FUNCTION | BC_INSTR_C_NATIVE | BC_RESULT_WRAP_AS_BOOL),
  - draken_rlike (function_rlike.cpp) walks the blob per row — no RE2, no
    backtracking, works in both wheels.

Independent oracle: Python `re`. The DFA is byte-oriented and matches
partial (search, not fullmatch) semantics, so we compare against
`re.compile(pattern).search(subject)`.

Deliberate scope limits (assert they refuse cleanly, never crash / never wrong):
  - non-literal pattern (`col RLIKE col`)          -> NotSupportedError
  - lookaround / backreferences / case-fold `(?i)` -> NotSupportedError
"""

import os
import re
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import opteryx
from opteryx.exceptions import NotSupportedError
from opteryx.exceptions import UnsupportedSyntaxError


# Subjects deliberately span: empty, ASCII words, digits, punctuation,
# whitespace, a long run, and multi-byte UTF-8 (é, 😀) to prove byte-level
# matching of an ASCII pattern doesn't corrupt or false-match multi-byte
# sequences it isn't matching against.
SUBJECTS = [
    "abc", "xabc", "abcx", "xabcx", "ab", "ABC", "", "aabc",
    "Mercury", "Mars", "Jupiter", "Saturn",
    "colour", "color", "colouur", "colr",
    "a1b2c3", "   ", "x" * 40,
    "has-a-dash", "multi word phrase",
    "café", "naïve", "😀smile", "emoji😀here",
]

# Every pattern here is within the DFA compiler's supported dialect.
SUPPORTED_PATTERNS = [
    "abc", "^abc", "abc$", "^abc$",
    "a+", "a|b", "[a-z]+", "a{2,4}", "colou?r",
    r"\d+", ".", "a.c", "[^x]", "^$", "a*",
    "^M", "[JS]", "wor.", "^h", "sh$",
    "(a|b)c", "^(Mer|Sat)", "[0-9]{2,}", "a.*c",
]


def _rlike(subjects, pattern, negate=False):
    """Run `subject RLIKE pattern` (or NOT RLIKE) over a VALUES table and
    return the set of matching subjects."""
    op = "NOT RLIKE" if negate else "RLIKE"
    values = ", ".join("('" + s.replace("'", "''") + "')" for s in subjects)
    pat = pattern.replace("'", "''")
    sql = f"SELECT s FROM (VALUES {values}) AS t(s) WHERE s {op} '{pat}'"
    out = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        out.extend(morsel.column(b"s").to_pylist())
    return set(out)


@pytest.mark.parametrize("pattern", SUPPORTED_PATTERNS)
def test_rlike_matches_python_re(pattern):
    """DFA RLIKE result must equal Python re.search over the same inputs.

    A literal '\\n'-bearing subject is excluded from SUBJECTS because the SQL
    string literal round-trips newlines differently — an unrelated concern to
    regex matching."""
    rx = re.compile(pattern)
    expected = {s for s in SUBJECTS if rx.search(s)}
    assert _rlike(SUBJECTS, pattern) == expected, pattern


@pytest.mark.parametrize("pattern", SUPPORTED_PATTERNS)
def test_not_rlike_is_complement(pattern):
    """NOT RLIKE must be the exact complement of RLIKE over non-null rows."""
    matched = _rlike(SUBJECTS, pattern, negate=False)
    not_matched = _rlike(SUBJECTS, pattern, negate=True)
    # Every subject is non-null here, so the two sets partition SUBJECTS.
    assert matched.isdisjoint(not_matched), pattern
    assert matched | not_matched == set(SUBJECTS), pattern


def test_rlike_tilde_operator_is_refused():
    """`~` and `!~` USED to be synonyms for RLIKE / NOT RLIKE — same lowering, same
    DFA path, no entry in the published operator catalog. One spelling per behaviour:
    the synonyms were withdrawn, so the dialect has exactly one regular expression
    operator. Unary `~` (bitwise NOT) is a different node and is unaffected."""
    values = ", ".join("('" + s + "')" for s in ["Mercury", "Mars", "Venus"])
    for operator in ("~", "!~"):
        sql = f"SELECT s FROM (VALUES {values}) AS t(s) WHERE s {operator} '^M'"
        with pytest.raises(UnsupportedSyntaxError) as raised:
            list(opteryx.session().execute_to_morsels(sql))
        assert "RLIKE" in str(raised.value), operator


def test_rlike_over_real_column():
    """Not just VALUES — a real dataset column operand."""
    sql = "SELECT name FROM $planets WHERE name RLIKE '^[JS]'"
    out = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        out.extend(morsel.column(b"name").to_pylist())
    assert set(out) == {"Jupiter", "Saturn"}


def _planets_ending_in_u_s():
    # A parquet relation, so the predicate is pushed into the scan.
    sql = "SELECT name FROM testdata.planets WHERE name RLIKE 'u+s$'"
    out = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        out.extend(morsel[i][0] for i in range(len(morsel)))
    return sorted(out)


def test_rlike_does_not_depend_on_predicate_rewrite():
    """Pattern compilation is a lowering, done by the binder.

    It used to live in PredicateRewriteStrategy, so with that strategy switched
    off the raw regex reached the parquet scan's predicate kernel and EVERY RLIKE
    failed: `NativeParquetScanSource: pass-1 predicate eval failed (rc=4, kernel
    error)`.
    """
    from opteryx import config

    previous = config.features.disable_predicate_rewrite
    config.features.disable_predicate_rewrite = True
    try:
        assert _planets_ending_in_u_s() == ["Uranus", "Venus"]
    finally:
        config.features.disable_predicate_rewrite = previous


def test_rlike_does_not_depend_on_constant_folding():
    """ConstantFoldingStrategy carried its own copy of the compile step."""
    from opteryx import config

    previous = config.features.disable_constant_folding
    config.features.disable_constant_folding = True
    try:
        assert _planets_ending_in_u_s() == ["Uranus", "Venus"]
    finally:
        config.features.disable_constant_folding = previous


def test_rlike_as_a_projected_value():
    """RLIKE in the SELECT list, bare and inside CASE.

    The binder compiles the pattern on the node being bound. Replacing the node
    instead orphaned the projection's own reference to it ("an output column the
    engine could not resolve"); before the binder did it at all, the CASE form
    reached the kernel uncompiled (err_op=15).
    """
    sql = (
        "SELECT name, name RLIKE 'u' AS bare, "
        "CASE WHEN name RLIKE '^M' THEN 1 ELSE 0 END AS in_case FROM $planets"
    )
    out = {}
    for morsel in opteryx.session().execute_to_morsels(sql):
        for i in range(len(morsel)):
            name, bare, in_case = morsel[i]
            out[name] = (bare, in_case)
    assert out == {
        name: ("u" in name, 1 if name.startswith("M") else 0)
        for name in ("Mercury", "Venus", "Earth", "Mars", "Jupiter", "Saturn", "Uranus", "Neptune", "Pluto")
    }


def test_rlike_null_row_propagates():
    """A NULL subject row is neither matched nor anti-matched (NULL, dropped
    from a WHERE filter) — mirrors SQL comparison-with-NULL semantics."""
    sql = (
        "SELECT s FROM (VALUES ('abc'), (NULL), ('xyz')) AS t(s) "
        "WHERE s RLIKE 'b'"
    )
    out = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        out.extend(morsel.column(b"s").to_pylist())
    assert out == ["abc"]


def test_rlike_multibyte_not_falsematched():
    """An ASCII pattern must not spuriously match inside a multi-byte UTF-8
    sequence. 'é' is U+00E9 -> bytes C3 A9; pattern '[a-z]' (0x61-0x7A) must
    not match either byte."""
    assert _rlike(["é", "abc", " é"], "^[a-z]+$") == {"abc"}


def test_rlike_empty_pattern_matches_all():
    """An empty pattern matches every (non-null) subject, same as re.search('', s)."""
    subjects = ["", "a", "abc", "😀"]
    assert _rlike(subjects, "") == set(subjects)


# --- deliberate scope-limit refusals: clean plan-time error, never a crash ---


def test_rlike_non_literal_pattern_refused():
    with pytest.raises(NotSupportedError):
        for _ in opteryx.session().execute_to_morsels(
            "SELECT name FROM $planets WHERE name RLIKE name"
        ):
            pass


@pytest.mark.parametrize(
    "pattern",
    [
        "(?!x)abc",       # negative lookahead
        "(?=abc)",        # positive lookahead
        r"(a)\1",         # backreference
    ],
)
def test_rlike_unsupported_syntax_refused(pattern):
    pat = pattern.replace("'", "''")
    with pytest.raises(NotSupportedError):
        for _ in opteryx.session().execute_to_morsels(
            f"SELECT s FROM (VALUES ('abc')) AS t(s) WHERE s RLIKE '{pat}'"
        ):
            pass


def _matching(pattern):
    sql = (
        "SELECT s FROM (VALUES ('abcdefghij'), ('ABCDEFGHIJ'), ('xbcdefghij')) AS t(s) "
        f"WHERE s RLIKE '{pattern}'"
    )
    return sorted(
        s for m in opteryx.session().execute_to_morsels(sql) for s in m.column("s").to_pylist()
    )


def test_rlike_beyond_the_dfa_compiler_runs_on_tyran():
    """What the DFA compiler does not take runs on tyran's general matcher
    (docs/TYRAN_REGEX_ENGINE_DESIGN.md) instead of being refused."""
    assert _matching("a.{9}$") == ["abcdefghij"]
    # a.{12}b needs the DFA to remember the last 12 bytes -> 2^12 states > cap.
    assert _matching("a.{12}b") == []
    assert _matching("(?i)ABC") == ["ABCDEFGHIJ", "abcdefghij"]


def test_rlike_table_state_cap_boundary():
    """A small bounded window fits tyran's table tier; a large one is past its
    state cap and runs on the general matcher — a real, deterministic cap."""
    import tyran

    def tier(pattern):
        return tyran.Regex(tyran.compile(pattern, match_only=True)).tier

    assert tier(b"a.{3}$") == "table"
    assert tier(b"a.{12}$") == "table"  # walked from the end: one state per byte
    assert tier(b"a.{12}b") == "general"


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
