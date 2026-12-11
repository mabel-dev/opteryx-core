"""
The predicate rewriter walks a CASE's conditions and branches.

It used to return at a CASE node without visiting its children, so a rewrite a
branch NEEDS never ran there. CONCAT has no kernel — it only runs once desugared
to `||` by that pass — so `CASE ... ELSE CONCAT(...) END` was refused as "a
function call ... outside the c-native kernel set". Each case checks every row.
"""

import os
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx


def _values(sql: str) -> list:
    """The second column's values, in the order of the first (g) — morsel order is
    not row order."""
    rows = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        if morsel is None or morsel.num_rows == 0:
            continue
        g_name, x_name = morsel.column_names
        rows += zip(morsel.column(g_name).to_pylist(), morsel.column(x_name).to_pylist())
    rows.sort(key=lambda row: row[0])
    return [v.decode() if isinstance(v, bytes) else v for _, v in rows]


def test_concat_in_nested_case_branch():
    sql = (
        "SELECT g, CASE WHEN g % 7 = 0 THEN NULL WHEN g % 5 = 0 THEN '' "
        "ELSE CONCAT('https://www.example.com/category/item?id=', "
        "CAST(g * 7919 % 1000003 AS VARCHAR), '&ref=search') END AS x "
        "FROM generate_series(1, 100000) AS g"
    )
    expected = [
        None if g % 7 == 0
        else "" if g % 5 == 0
        else f"https://www.example.com/category/item?id={g * 7919 % 1000003}&ref=search"
        for g in range(1, 100001)
    ]
    assert _values(sql) == expected


def test_concat_in_two_branch_case():
    sql = (
        "SELECT g, CASE WHEN g % 3 = 0 THEN NULL ELSE CONCAT('a', CAST(g AS VARCHAR), NULL) END "
        "FROM generate_series(1, 30) AS g"
    )
    # CONCAT skips its NULL operand; the CASE's NULL branch stays NULL
    assert _values(sql) == [None if g % 3 == 0 else f"a{g}" for g in range(1, 31)]


def test_concat_in_case_condition():
    sql = (
        "SELECT g, CASE WHEN CONCAT('x', CAST(g AS VARCHAR)) = 'x2' THEN 'two' ELSE 'other' END "
        "FROM generate_series(1, 4) AS g"
    )
    assert _values(sql) == ["other", "two", "other", "other"]


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
