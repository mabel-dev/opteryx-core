"""
Two different strings of 12 bytes or fewer must never be treated as the same key.

The inline string seed in draken/ops/string_hash.h is raw.lo + raw.hi * C, where
raw.lo holds the length and bytes 0-3 and raw.hi holds bytes 4-11. For any change
dp to bytes 0-3 (as a u32) the change dq = -dp * C^-1 (mod 2^32) to bytes 8-11
gives the same seed, and the keyed operators (DISTINCT, GROUP BY, COUNT(DISTINCT),
JOIN, IN (subquery)) used that 64-bit hash as key identity with no key compare.
"""

import os
import random
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx

PAIRS = [
    ("nrttrpzcynnk", "fhuarpzcajms"),
    ("olvrjeakbawg", "wexqjeakzrhx"),
    ("gckftqemtwbp", "xivutqemgbap"),
]

_C_INV_32 = pow(0x9E3779B97F4A7C15 & 0xFFFFFFFF, -1, 1 << 32)
_ALPHABET = [c for c in range(0x20, 0x7F) if c not in (ord("'"), ord("\\"))]


def _derived_pairs(count, seed=20261216):
    """Pairs with equal bytes 4-7 whose bytes 0-3 and 8-11 differ by (dp, -dp * C^-1)."""
    rng = random.Random(seed)
    pairs = []
    while len(pairs) < count:
        a = bytes(rng.choice(_ALPHABET) for _ in range(12))
        p_new = bytes(rng.choice(_ALPHABET) for _ in range(4))
        dp = (int.from_bytes(p_new, "little") - int.from_bytes(a[0:4], "little")) % (1 << 32)
        q_new = (int.from_bytes(a[8:12], "little") - dp * _C_INV_32) % (1 << 32)
        tail = q_new.to_bytes(4, "little")
        if dp == 0 or any(c not in _ALPHABET for c in tail):
            continue
        pairs.append((a.decode(), (p_new + a[4:8] + tail).decode()))
    return pairs


def _rows(sql):
    rows = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        columns = [morsel.column(name).to_pylist() for name in morsel.column_names]
        rows.extend(zip(*columns))
    return rows


def _list(values):
    return "[" + ", ".join(f"'{v}'" for v in values) + "]"


@pytest.mark.parametrize("a, b", PAIRS)
def test_distinct_keeps_both(a, b):
    rows = _rows(f"SELECT DISTINCT x FROM UNNEST({_list([a, b])}) AS x")
    assert sorted(r[0] for r in rows) == sorted([a, b])


@pytest.mark.parametrize("a, b", PAIRS)
def test_group_by_keeps_both(a, b):
    rows = _rows(f"SELECT x, COUNT(*) FROM UNNEST({_list([a, b])}) AS x GROUP BY x")
    assert sorted(rows) == sorted([(a, 1), (b, 1)])


@pytest.mark.parametrize("a, b", PAIRS)
def test_count_distinct_counts_both(a, b):
    assert _rows(f"SELECT COUNT(DISTINCT x) FROM UNNEST({_list([a, b])}) AS x") == [(2,)]


@pytest.mark.parametrize("a, b", PAIRS)
def test_inner_join_does_not_match(a, b):
    rows = _rows(
        f"SELECT l.x, r.y FROM (SELECT x FROM UNNEST({_list([a])}) AS x) AS l "
        f"INNER JOIN (SELECT y FROM UNNEST({_list([b])}) AS y) AS r ON l.x = r.y"
    )
    assert rows == []


@pytest.mark.parametrize("a, b", PAIRS)
def test_in_subquery_does_not_match(a, b):
    rows = _rows(
        f"SELECT x FROM UNNEST({_list([a])}) AS x "
        f"WHERE x IN (SELECT y FROM UNNEST({_list([b])}) AS y)"
    )
    assert rows == []


@pytest.mark.parametrize("a, b", PAIRS)
def test_grouped_count_distinct_counts_both(a, b):
    rows = _rows(
        f"SELECT g, COUNT(DISTINCT x) FROM (VALUES (1, '{a}'), (1, '{b}')) AS t (g, x) GROUP BY g"
    )
    assert rows == [(1, 2)]


@pytest.mark.parametrize("a, b", PAIRS)
def test_count_distinct_star_over_two_columns(a, b):
    rows = _rows(f"SELECT COUNT(DISTINCT *) FROM (VALUES (1, '{a}'), (1, '{b}')) AS t (g, x)")
    assert rows == [(2,)]


@pytest.mark.parametrize("a, b", PAIRS)
def test_multi_column_group_by_keeps_both(a, b):
    rows = _rows(
        f"SELECT g, x, COUNT(*) FROM (VALUES (1, '{a}'), (1, '{b}')) AS t (g, x) GROUP BY g, x"
    )
    assert sorted(rows) == sorted([(1, a, 1), (1, b, 1)])


@pytest.mark.parametrize("a, b", PAIRS)
def test_window_top_k_keeps_both_partitions(a, b):
    rows = _rows(
        "SELECT x, n FROM (SELECT x, n, ROW_NUMBER() OVER (PARTITION BY x ORDER BY n) AS rn "
        f"FROM (VALUES ('{a}', 1), ('{b}', 2)) AS t (x, n)) AS u WHERE rn <= 1"
    )
    assert sorted(rows) == sorted([(a, 1), (b, 2)])


@pytest.mark.parametrize("a, b", PAIRS)
def test_recursive_union_keeps_both(a, b):
    rows = _rows(
        f"WITH RECURSIVE t(x) AS (SELECT '{a}' UNION SELECT '{b}' FROM t WHERE x = '{a}') "
        "SELECT x FROM t"
    )
    assert sorted(r[0] for r in rows) == sorted([a, b])


def test_derived_pairs_stay_distinct():
    pairs = _derived_pairs(50)
    values = [v for pair in pairs for v in pair]
    assert len(set(values)) == len(values)
    rows = _rows(f"SELECT COUNT(DISTINCT x) FROM UNNEST({_list(values)}) AS x")
    assert rows == [(len(values),)]


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
