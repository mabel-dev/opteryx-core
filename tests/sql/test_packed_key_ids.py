"""
E39 §10: packed key ids for fixed-width key sets of 16 B or less.

A K128 GROUP BY, DISTINCT or window PARTITION BY over fixed-width columns whose
widths sum to 16 B or less writes the values exactly into one block and mixes it
with gryp4's 4 rounds. A row with a NULL component takes the per-column fold
(§8.13 (a)). These tests pin the answers that packing must not change: groups
stay apart by value, by column order and by NULL position, for every packable
type.
"""

import os
import sys
from collections import Counter

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx


def _rows(sql):
    rows = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        columns = [morsel.column(name).to_pylist() for name in morsel.column_names]
        rows.extend(zip(*columns))
    return rows


def _sorted(rows):
    return sorted(rows, key=lambda r: tuple((v is not None, v) for v in r))


# (a, b) pairs as a two-column relation; 0 in the input is NULL.
def _pairs(pairs):
    encoded = ", ".join(str(a * 1000 + b) for a, b in pairs)
    return (
        "(SELECT CASE WHEN x DIV 1000 = 0 THEN NULL ELSE x DIV 1000 END AS a, "
        "CASE WHEN x % 1000 = 0 THEN NULL ELSE x % 1000 END AS b "
        f"FROM UNNEST(({encoded})) AS x)"
    )


NULL_ROWS = [(0, 1), (0, 2), (0, 1), (1, 0), (0, 0), (0, 0)]


def test_group_by_null_components():
    # §10.4 item 3: (NULL,1), (NULL,2), (NULL,1), (1,NULL), (NULL,NULL), (NULL,NULL)
    rows = _rows(f"SELECT a, b, COUNT(*) FROM {_pairs(NULL_ROWS)} AS t GROUP BY a, b")
    assert _sorted(rows) == [(None, None, 2), (None, 1, 2), (None, 2, 1), (1, None, 1)]


def test_distinct_null_components():
    rows = _rows(f"SELECT DISTINCT a, b FROM {_pairs(NULL_ROWS)} AS t")
    assert _sorted(rows) == [(None, None), (None, 1), (None, 2), (1, None)]


def test_count_distinct_star_null_components():
    rows = _rows(f"SELECT COUNT(DISTINCT *) FROM {_pairs(NULL_ROWS)} AS t")
    assert rows == [(4,)]


def test_mixed_null_and_value_rows_in_one_morsel():
    # packed rows and folded rows meet in one sink: equal keys must still meet
    pairs = [(1, 2), (1, 2), (1, 0), (2, 1), (1, 0), (0, 2), (1, 2)]
    rows = _rows(f"SELECT a, b, COUNT(*) FROM {_pairs(pairs)} AS t GROUP BY a, b")
    assert _sorted(rows) == [(None, 2, 1), (1, None, 2), (1, 2, 3), (2, 1, 1)]


def test_column_order_keeps_groups_apart():
    # §10.4 item 4: (a, b) and (b, a) of one type are two groups
    rows = _rows(f"SELECT a, b, COUNT(*) FROM {_pairs([(1, 2), (2, 1), (1, 2)])} AS t GROUP BY a, b")
    assert _sorted(rows) == [(1, 2, 2), (2, 1, 1)]


# (type, SQL for the first key from k = x % 37, Python for the same key's identity)
TYPES = [
    ("INT8", "CAST(k AS INT8)", lambda k: k),
    ("INT16", "CAST(k AS INT16)", lambda k: k),
    ("INT32", "CAST(k AS INT32)", lambda k: k),
    ("INT64", "CAST(k AS INT64)", lambda k: k),
    ("FLOAT32", "CAST(k AS FLOAT32)", lambda k: k),
    ("FLOAT64", "CAST(k AS FLOAT64) / 4", lambda k: k),
    ("BOOLEAN", "(k % 2 = 0)", lambda k: k % 2 == 0),
    ("DATE", "(k * 86400)::TIMESTAMP[s]::DATE", lambda k: k),
    ("TIMESTAMP", "k::TIMESTAMP[s]", lambda k: k),
    ("DECIMAL", "CAST(k AS DECIMAL(10, 2)) / 4", lambda k: k),
]


@pytest.mark.parametrize("name, sql, ident", TYPES, ids=[t[0] for t in TYPES])
def test_group_by_each_packable_type(name, sql, ident):
    # x in 1..400 grouped by (f(x mod 37), x mod 3): the expected groups come from
    # Python over the same values, so equal values meet and unequal stay apart.
    rows = _rows(
        f"SELECT f, m, COUNT(*) FROM (SELECT {sql} AS f, CAST(x % 3 AS INT32) AS m "
        "FROM (SELECT x, x % 37 AS k FROM generate_series(1, 400) AS x) AS s) AS t "
        "GROUP BY f, m"
    )
    expected = Counter((ident(x % 37), x % 3) for x in range(1, 401))
    assert len(rows) == len(expected), name
    assert sorted(r[2] for r in rows) == sorted(expected.values()), name


def test_many_groups_across_morsels():
    # (x mod 1000, x mod 7) over 300,000 rows: 7,000 groups of 42 or 43 rows
    rows = _rows(
        "SELECT a, b, COUNT(*) FROM (SELECT x % 1000 AS a, CAST(x % 7 AS INT32) AS b "
        "FROM generate_series(1, 300000) AS x) AS t GROUP BY a, b"
    )
    expected = Counter((x % 1000, x % 7) for x in range(1, 300001))
    assert len(rows) == len(expected)
    assert {(r[0], r[1]): r[2] for r in rows} == dict(expected)


def test_distinct_many_rows():
    rows = _rows(
        "SELECT DISTINCT a, b FROM (SELECT x % 500 AS a, x % 3 AS b "
        "FROM generate_series(1, 100000) AS x) AS t"
    )
    assert sorted(rows) == sorted({(x % 500, x % 3) for x in range(1, 100001)})


def test_window_partition_by_two_keys():
    rows = _rows(
        "SELECT a, b, x FROM (SELECT a, b, x, ROW_NUMBER() OVER (PARTITION BY a, b ORDER BY x) AS rn "
        "FROM (SELECT x % 5 AS a, x % 2 AS b, x FROM generate_series(1, 100) AS x) AS s) AS t "
        "WHERE rn = 1"
    )
    expected = {}
    for x in range(1, 101):
        expected.setdefault((x % 5, x % 2), x)
    assert sorted(rows) == sorted((a, b, x) for (a, b), x in expected.items())


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
