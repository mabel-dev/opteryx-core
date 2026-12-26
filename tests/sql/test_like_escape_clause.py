"""`LIKE ... ESCAPE 'c'`: the escape character makes the `%` or `_` after it literal.

The clause used to be parsed and ignored, so `'a_b' LIKE 'a!_b' ESCAPE '!'` was
false and `'a!xb'` matched. Expected rows come from `_like`, written here from the
definition, never from the engine.
"""

import os
import re
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx
from opteryx.exceptions import UnsupportedSyntaxError

VALUES = [
    "a_b", "A_B", "axb", "a!xb", "a!_b", "a!b", "a%b", "a\\b", "a\\_b", "ab",
    "100%", "100", "_", "%", "!", "", "xa_by", "a_b\n", "é_b", "É_b", None,
]  # fmt: skip


def _like(value, pattern, escape, fold):
    out, i = "", 0
    while i < len(pattern):
        if pattern[i] == escape:
            i += 1
            out += re.escape(pattern[i])
        else:
            out += {"%": ".*", "_": "."}.get(pattern[i], re.escape(pattern[i]))
        i += 1
    return re.fullmatch(out, value, re.DOTALL | (re.IGNORECASE if fold else 0)) is not None


def _rows(where, column_type="VARCHAR"):
    values = ", ".join("(NULL)" if v is None else f"('{v}')" for v in VALUES)
    sql = (
        f"SELECT v FROM (SELECT CAST(a AS {column_type}) AS v FROM (VALUES {values}) AS t(a)) AS q "
        f"WHERE {where}"
    )
    out = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        out.extend(morsel.column(b"v").to_pylist())
    return sorted(v.decode("utf-8") if isinstance(v, bytes) else v for v in out)


@pytest.mark.parametrize("column_type", ["VARCHAR", "NVARCHAR", "VARBINARY"])
@pytest.mark.parametrize("operator", ["LIKE", "NOT LIKE", "ILIKE", "NOT ILIKE"])
@pytest.mark.parametrize(
    "pattern, escape",
    [
        ("a!_b", "!"),
        ("%a!_b%", "!"),
        ("a!_%", "!"),
        ("%!_b", "!"),
        ("a!%b", "!"),
        ("%!%", "!"),
        ("%!%%", "!"),
        ("%%!_%%", "!"),
        ("!_", "!"),
        ("a!!%", "!"),
        ("%a\\_b%", "\\"),
        ("a\\\\%", "\\"),
        ("100%%", "%"),
        ("a__b", "_"),
        ("a%b", "!"),
        ("", "!"),
    ],
)
def test_escape(column_type, operator, pattern, escape):
    negated, fold = operator.startswith("NOT"), operator.endswith("ILIKE")
    expected = sorted(
        v for v in VALUES if v is not None and _like(v, pattern, escape, fold) != negated
    )
    assert _rows(f"v {operator} '{pattern}' ESCAPE '{escape}'", column_type) == expected


def test_case_sensitive_non_ascii():
    assert _rows("v LIKE 'é!_b' ESCAPE '!'") == ["é_b"]


def test_multibyte_escape_character():
    assert _rows("v LIKE 'aé_b' ESCAPE 'é'") == ["a_b"]


def test_unescaped_wildcard_still_works_beside_an_unused_escape():
    assert _rows("v LIKE 'a_b' ESCAPE '!'") == sorted(["a_b", "axb", "a!b", "a%b", "a\\b"])


def test_quantified():
    assert _rows("v LIKE ANY ('a!_b', '100!%') ESCAPE '!'") == ["100%", "a_b"]
    assert _rows("v LIKE ALL ('a!!%', '%b') ESCAPE '!'") == ["a!_b", "a!b", "a!xb"]
    matched = {"a_b", "100%"}
    assert _rows("v NOT LIKE ALL ('a!_b', '100!%') ESCAPE '!'") == sorted(
        v for v in VALUES if v is not None and v not in matched
    )


def test_constant_and_projected():
    morsels = opteryx.session().execute_to_morsels(
        "SELECT 'a_b' LIKE 'a!_b' ESCAPE '!' AS x, 'a!xb' LIKE 'a!_b' ESCAPE '!' AS y, "
        "'a_b' LIKE NULL ESCAPE '!' AS z"
    )
    rows = [tuple(m.column(c).to_pylist()[0] for c in (b"x", b"y", b"z")) for m in morsels]
    assert rows == [(True, False, None)]


@pytest.mark.parametrize(
    "predicate",
    [
        "v LIKE 'a!b' ESCAPE '!'",
        "v LIKE 'ab!' ESCAPE '!'",
        "v LIKE 'a!_b' ESCAPE ''",
        "v LIKE 'a!_b' ESCAPE '!!'",
        "v LIKE 'a!_b' ESCAPE NULL",
        "v LIKE v ESCAPE '!'",
        "v LIKE 'a!__' ESCAPE '!'",
        "v ILIKE 'é!_b' ESCAPE '!'",
        "v LIKE ALL ('a!_b', 'a%') ESCAPE '!'",
        "v LIKE ANY ('a!_b', NULL) ESCAPE '!'",
    ],
)
def test_refused(predicate):
    with pytest.raises(UnsupportedSyntaxError):
        _rows(predicate)


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
