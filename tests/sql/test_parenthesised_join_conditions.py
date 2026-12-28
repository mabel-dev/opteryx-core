"""Brackets around each condition of an ON clause change nothing, for any join type
(CORE-105): `(a = b) AND (c = d)` is `a = b AND c = d`."""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx

A = "(SELECT * FROM (VALUES (3,'A',1),(5,'B',2),(1,'B',1),(9,'C',1)) AS t(ts, sym, g)) AS e"
B = "(SELECT * FROM (VALUES (1,'A',10,1),(4,'B',20,1),(2,'A',30,2),(2,'B',40,2)) AS t(pt, sym, price, g)) AS p"
JOINS = ["INNER", "LEFT", "RIGHT", "FULL OUTER", "LEFT SEMI", "LEFT ANTI"]


def _rows(join, on):
    morsels = opteryx.session().execute_to_morsels(f"SELECT * FROM {A} {join} JOIN {B} ON {on}")
    return sorted(
        (row for m in morsels if m is not None
         for row in zip(*(m.column(name).to_pylist() for name in m.column_names))),
        key=str,
    )


@pytest.mark.parametrize("join", JOINS)
@pytest.mark.parametrize("bracketed", [
    "(e.sym = p.sym) AND (e.g = p.g)",
    "((e.sym = p.sym) AND ((e.g = p.g)))",
    "e.sym = p.sym AND (e.g = p.g)",
    "(e.sym = p.sym AND e.g = p.g) AND (e.g = p.g)",
])
def test_bracketed_equalities(join, bracketed):
    plain = _rows(join, "e.sym = p.sym AND e.g = p.g")
    assert plain or join == "LEFT ANTI"
    assert _rows(join, bracketed) == plain


@pytest.mark.parametrize("bracketed, plain", [
    ("(e.sym = p.sym) AND (e.ts > p.pt)", "e.sym = p.sym AND e.ts > p.pt"),
    ("(e.sym = p.sym) AND (p.price > 10)", "e.sym = p.sym AND p.price > 10"),
    ("(e.sym = p.sym) AND (p.price BETWEEN 10 AND 20)", "e.sym = p.sym AND p.price BETWEEN 10 AND 20"),
])
def test_bracketed_other_conditions(bracketed, plain):
    assert _rows("INNER", plain)
    assert _rows("INNER", bracketed) == _rows("INNER", plain)


def test_brackets_around_an_or_still_group_it():
    grouped = _rows("INNER", "(e.sym = p.sym) AND (p.price = 10 OR e.g = p.g)")
    assert [(r[0], r[5]) for r in grouped] == [(1, 20), (3, 10), (5, 40)]


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
