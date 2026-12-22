"""
Of the right-hand rows tied on an ASOF's match column, the LAST in stored order wins
(ruled 2026-12-22), for every operator: the row furthest on in the table's file order.

Row groups reach the join in whatever order they finish decoding, so without the stored
position the winner changed from run to run. Hence many row groups, and repeated runs.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import pyarrow as pa
import pyarrow.parquet as pq

import opteryx

FILES, ROWS = 8, 500
LAST = FILES * ROWS - 1


@pytest.fixture(scope="module")
def legs(tmp_path_factory):
    root = tmp_path_factory.mktemp("asof_ties")
    (root / "a").mkdir()
    (root / "b").mkdir()
    pq.write_table(pa.table({"k": pa.array([1]), "g": pa.array([3])}), root / "a" / "p.parquet")
    for f in range(FILES):
        v = range(f * ROWS, (f + 1) * ROWS)
        table = pa.table({"k": pa.array([1] * ROWS), "s": pa.array(["1"] * ROWS),
                          "g": pa.array([x % 7 for x in v]), "v": pa.array(v)})
        pq.write_table(table, root / "b" / f"p{f:02}.parquet", row_group_size=50)
    return f"'{root / 'a'}' AS a", f"'{root / 'b'}'"


def _always(sql):
    """The statement's rows, asserted the same on every one of ten runs."""
    runs = []
    for _ in range(10):
        out = []
        for morsel in opteryx.session().execute_to_morsels(sql):
            out.extend(zip(*(morsel.column(name).to_pylist() for name in morsel.column_names)))
        runs.append(out)
    assert all(run == runs[0] for run in runs), runs
    return runs[0]


@pytest.mark.parametrize("op,shift", [(">=", 0), (">", -1), ("<=", 0), ("<", 1)])
def test_the_last_stored_row_wins(legs, op, shift):
    a, b = legs
    assert _always(f"SELECT b.v FROM {a} ASOF JOIN (SELECT k + {shift} AS k, v FROM {b} AS q) AS b "
                   f"MATCH_CONDITION (a.k {op} b.k)") == [(LAST,)]


@pytest.mark.parametrize("right,winner", [
    ("SELECT k, v FROM {b} AS q", LAST),
    ("SELECT k, v FROM {b} AS q WHERE v < 1234", 1233),
    ("SELECT k, v FROM {b} AS q WHERE v % 500 = 7", LAST - 492),
    ("SELECT k, 0 - z AS v FROM (SELECT k, v * 2 AS z FROM {b} AS q WHERE v > 5) AS i WHERE z < 1000", -998),
])
def test_through_filters_and_projections(legs, right, winner):
    a, b = legs
    assert _always(f"SELECT b.v FROM {a} ASOF JOIN ({right.format(b=b)}) AS b "
                   "MATCH_CONDITION (a.k >= b.k)") == [(winner,)]


def test_within_the_equality_key(legs):
    a, b = legs
    want = max(v for v in range(LAST + 1) if v % 7 == 3)
    assert _always(f"SELECT b.v FROM {a} ASOF JOIN {b} AS b MATCH_CONDITION (a.k >= b.k) ON a.g = b.g") == [(want,)]


def test_a_string_match_column(legs):
    a, b = legs
    assert _always(f"SELECT b.v FROM (SELECT CAST(k AS VARCHAR) AS s FROM {a}) AS a ASOF JOIN {b} AS b "
                   "MATCH_CONDITION (a.s >= b.s)") == [(LAST,)]


def test_the_position_is_not_an_output_column(legs):
    a, b = legs
    assert _always(f"SELECT * FROM {a} ASOF JOIN {b} AS b MATCH_CONDITION (a.k >= b.k)") == [
        (1, 3, 1, "1", LAST % 7, LAST)]


def test_two_asof_joins_of_one_table(legs):
    a, b = legs
    assert _always(f"SELECT b.v, c.v AS w FROM {a} ASOF JOIN {b} AS b MATCH_CONDITION (a.k >= b.k) "
                   f"ASOF JOIN {b} AS c MATCH_CONDITION (a.k <= c.k)") == [(LAST, LAST)]


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
