"""BETWEEN over a computed operand evaluates that operand ONCE.

The planner expands `x BETWEEN lo AND hi` into `x >= lo AND x <= hi` over one shared
operand node. The compiler emits `x; DUP; lo; >=; SWAP; hi; <=; AND` for it, so x runs
once and the second compare needs no lazy region. NOT BETWEEN (`x < lo OR x > hi`) gets
the same form ending in OR. A column or literal operand keeps the two-load form
(loading it twice costs nothing).
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import opteryx
import opteryx.compiled.expression.compiled_expression as compiled_expression

X = "(CASE WHEN id % 3 = 0 THEN NULL ELSE id END) + LENGTH(name)"


def _rows(sql):
    out = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        columns = [morsel.column(name).to_pylist() for name in morsel.column_names]
        out.extend(zip(*columns))
    return out


def _program_lengths(monkeypatch, sql):
    lengths = []
    build = compiled_expression.build_bytecode

    def recording(handle):
        bc = build(handle)
        lengths.append(bc.length)
        return bc

    monkeypatch.setattr(compiled_expression, "build_bytecode", recording)
    _rows(sql)
    monkeypatch.setattr(compiled_expression, "build_bytecode", build)
    return lengths


@pytest.mark.parametrize(
    "between, expanded",
    [
        ("LENGTH(name) + id BETWEEN 10 AND 40", "LENGTH(name) + id >= 10 AND LENGTH(name) + id <= 40"),
        (f"{X} BETWEEN 10 AND 40", f"{X} >= 10 AND {X} <= 40"),
        (f"id > 5 AND {X} BETWEEN 10 AND 40 AND name LIKE '%a%'",
         f"id > 5 AND {X} >= 10 AND {X} <= 40 AND name LIKE '%a%'"),
        ("id < 3 OR LENGTH(name) + id BETWEEN 10 AND 40",
         "id < 3 OR (LENGTH(name) + id >= 10 AND LENGTH(name) + id <= 40)"),
        (f"{X} NOT BETWEEN 10 AND 40", f"{X} < 10 OR {X} > 40"),
        ("id = 3 OR LENGTH(name) + id NOT BETWEEN 10 AND 20",
         "id = 3 OR LENGTH(name) + id < 10 OR LENGTH(name) + id > 20"),
        ("id > 5 AND LENGTH(name) + id NOT BETWEEN 10 AND 20",
         "id > 5 AND (LENGTH(name) + id < 10 OR LENGTH(name) + id > 20)"),
        ("id <> 5 AND 10 / (id - 5) NOT BETWEEN 1 AND 3",
         "id <> 5 AND (10 / (id - 5) < 1 OR 10 / (id - 5) > 3)"),
        ("gm * 2 BETWEEN 1 AND 100", "gm * 2 >= 1 AND gm * 2 <= 100"),
        ("UPPER(name) BETWEEN 'C' AND 'M'", "UPPER(name) >= 'C' AND UPPER(name) <= 'M'"),
    ],
)
def test_between_matches_expanded_form(between, expanded):
    sql = "SELECT id FROM testdata.satellites WHERE {} ORDER BY id"
    assert _rows(sql.format(between)) == _rows(sql.format(expanded))


@pytest.mark.parametrize(
    "between, expanded",
    [
        ("LENGTH(name) + id BETWEEN 10 AND 40", "LENGTH(name) + id >= 10 AND LENGTH(name) + id <= 40"),
        (f"{X} NOT BETWEEN 10 AND 40", f"{X} < 10 OR {X} > 40"),
    ],
)
def test_projected_between_matches_expanded_form(between, expanded):
    sql = "SELECT id, {} FROM testdata.satellites ORDER BY id"
    assert _rows(sql.format(between)) == _rows(sql.format(expanded))


@pytest.mark.parametrize(
    "between, written, operand_instructions",
    [
        # the whole WHERE (one DNF pair)
        ("LENGTH(name) + id BETWEEN 10 AND 40",
         "LENGTH(name) + id >= 10 AND LENGTH(name) + id <= 40", 4),
        # inside an OR (an AND node)
        ("id < 3 OR LENGTH(name) + id BETWEEN 10 AND 40",
         "id < 3 OR (LENGTH(name) + id >= 10 AND LENGTH(name) + id <= 40)", 4),
        # operands the planner's rewrites rebuild (parentheses removed, CASE expanded)
        # — they must come out of those rewrites still shared
        (f"{X} BETWEEN 10 AND 40", f"{X} >= 10 AND {X} <= 40", 11),
        ("10 / (id - 5) BETWEEN 1 AND 3", "10 / (id - 5) >= 1 AND 10 / (id - 5) <= 3", 5),
        # NOT BETWEEN: the whole WHERE (an OR), inside an AND, and the rebuilt operands
        ("LENGTH(name) + id NOT BETWEEN 10 AND 20",
         "LENGTH(name) + id < 10 OR LENGTH(name) + id > 20", 4),
        ("id > 5 AND LENGTH(name) + id NOT BETWEEN 10 AND 20",
         "id > 5 AND (LENGTH(name) + id < 10 OR LENGTH(name) + id > 20)", 4),
        (f"{X} NOT BETWEEN 10 AND 40", f"{X} < 10 OR {X} > 40", 11),
        ("10 / (id - 5) NOT BETWEEN 1 AND 3", "10 / (id - 5) < 1 OR 10 / (id - 5) > 3", 5),
    ],
)
def test_computed_operand_is_emitted_once(monkeypatch, between, written, operand_instructions):
    """The written-out form carries the operand twice (and a lazy region for the second
    compare); the BETWEEN form carries it once, plus a DUP and a SWAP and no region."""
    sql = "SELECT id FROM testdata.satellites WHERE {}"
    shared = _program_lengths(monkeypatch, sql.format(between))
    repeated = _program_lengths(monkeypatch, sql.format(written))
    assert len(shared) == len(repeated)
    assert shared[-1] == repeated[-1] - operand_instructions


@pytest.mark.parametrize(
    "between, written",
    [("id BETWEEN 3 AND 9", "id >= 3 AND id <= 9"), ("id NOT BETWEEN 3 AND 9", "id < 3 OR id > 9")],
)
def test_column_operand_keeps_two_loads(monkeypatch, between, written):
    sql = "SELECT id FROM testdata.satellites WHERE {}"
    assert _program_lengths(monkeypatch, sql.format(between)) == _program_lengths(
        monkeypatch, sql.format(written))


def test_error_on_a_row_an_earlier_term_excludes_does_not_raise():
    """`a + 1` overflows only where a = INT64 MAX; `id <> 1` excludes that row first, so
    the shared operand — guarded as one unit — must not run on it."""
    base = (
        "(SELECT CAST(1 AS INT64) AS id, CAST(9223372036854775807 AS INT64) AS a "
        "UNION ALL SELECT CAST(2 AS INT64), CAST(5 AS INT64)) AS t"
    )
    assert _rows(f"SELECT id FROM {base} WHERE id <> 1 AND a + 1 BETWEEN 0 AND 10") == [(2,)]
    assert _rows(f"SELECT id FROM {base} WHERE id <> 1 AND a + 1 NOT BETWEEN 100 AND 200") == [(2,)]
    with pytest.raises(Exception, match="(?i)overflow"):
        _rows(f"SELECT id FROM {base} WHERE a + 1 BETWEEN 0 AND 10")


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
