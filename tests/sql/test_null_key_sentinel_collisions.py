"""
A NULL key must never be the same key as a value.

A NULL row hashes to the NULL_HASH seed (draken/simd/simd_hash.h), and the INT64
value 5494274599518006474 has the same seed, so the keyed operators (GROUP BY,
DISTINCT, UNION, INTERSECT, EXCEPT) merged NULL with that value. Multi-column
keys fold the null mask into the combined hash, so (2, NULL) and (2, SENTINEL)
differ. Single-column keys are fixed through E39's 128-bit key identity, whose
NULL id no value has (E39 acceptance item 1; nullable single 64-bit keys: §8.4).
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx

SENTINEL = 5494274599518006474
CONTROL = SENTINEL + 1


def _rows(sql):
    rows = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        columns = [morsel.column(name).to_pylist() for name in morsel.column_names]
        rows.extend(zip(*columns))
    return rows


def _key(values):
    """A BIGINT column with a NULL where values has 0."""
    return f"(SELECT CASE WHEN x = 0 THEN NULL ELSE x END AS v FROM UNNEST([{', '.join(map(str, values))}]) AS x)"


def _null_first(rows):
    return sorted(rows, key=lambda r: tuple((v is not None, v) for v in r))


@pytest.mark.parametrize("value", [SENTINEL, CONTROL])
def test_group_by_keeps_null_apart(value):
    rows = _rows(f"SELECT v, COUNT(*) FROM {_key([value, 0, 1])} AS t GROUP BY v")
    assert _null_first(rows) == [(None, 1), (1, 1), (value, 1)]


@pytest.mark.parametrize("value", [SENTINEL, CONTROL])
def test_distinct_keeps_null_apart(value):
    rows = _rows(f"SELECT DISTINCT v FROM {_key([value, 0, 1])} AS t")
    assert _null_first(rows) == [(None,), (1,), (value,)]


@pytest.mark.parametrize("value", [SENTINEL, CONTROL])
def test_union_keeps_null_apart(value):
    rows = _rows(f"SELECT v FROM {_key([value])} AS a UNION SELECT v FROM {_key([0])} AS b")
    assert _null_first(rows) == [(None,), (value,)]


@pytest.mark.parametrize("value", [SENTINEL, CONTROL])
def test_intersect_does_not_match_null(value):
    rows = _rows(f"SELECT v FROM {_key([0])} AS a INTERSECT SELECT v FROM {_key([value])} AS b")
    assert rows == []


@pytest.mark.parametrize("value", [SENTINEL, CONTROL])
def test_except_keeps_null(value):
    rows = _rows(f"SELECT v FROM {_key([0])} AS a EXCEPT SELECT v FROM {_key([value])} AS b")
    assert rows == [(None,)]


@pytest.mark.parametrize("value", [SENTINEL, CONTROL])
def test_group_by_aggregates_null_group_apart(value):
    rows = _rows(f"SELECT v, SUM(x) FROM (SELECT x, CASE WHEN x < 3 THEN NULL ELSE {value} END AS v FROM UNNEST([1, 2, 3, 4]) AS x) AS t GROUP BY v")
    assert _null_first(rows) == [(None, 3), (value, 7)]


@pytest.mark.parametrize("value", [SENTINEL, CONTROL])
def test_group_by_dictionary_key_keeps_null_apart(value, tmp_path):
    """A dictionary-encoded key takes GROUP BY's per-code path, not the per-row one."""
    import pyarrow
    import pyarrow.parquet

    keys = [value, None, 1] * 2000
    table = pyarrow.table({"v": pyarrow.array(keys, pyarrow.int64()), "x": list(range(len(keys)))})
    pyarrow.parquet.write_table(table, tmp_path / "data.parquet", use_dictionary=["v"])
    rows = _rows(f"SELECT v, COUNT(*), SUM(x) FROM '{tmp_path}' GROUP BY v")
    sums = [sum(range(offset, len(keys), 3)) for offset in range(3)]
    assert _null_first(rows) == [(None, 2000, sums[1]), (1, 2000, sums[2]), (value, 2000, sums[0])]


@pytest.mark.parametrize("value", [SENTINEL, CONTROL])
def test_count_distinct_star_counts_null_apart(value):
    rows = _rows(f"SELECT COUNT(DISTINCT *) FROM {_key([value, 0, 0])} AS t")
    assert rows == [(2,)]


@pytest.mark.parametrize("value", [SENTINEL, CONTROL])
def test_window_partition_keeps_null_apart(value):
    rows = _rows(f"SELECT v, COUNT(*) OVER (PARTITION BY v) AS c FROM {_key([value, 0])} AS t")
    assert _null_first(rows) == [(None, 1), (value, 1)]


@pytest.mark.parametrize("value", [SENTINEL, CONTROL])
def test_window_row_number_keeps_null_apart(value):
    rows = _rows(
        f"SELECT v FROM (SELECT v, ROW_NUMBER() OVER (PARTITION BY v ORDER BY v) AS rn "
        f"FROM {_key([value, 0])} AS t) AS w WHERE rn <= 1"
    )
    assert _null_first(rows) == [(None,), (value,)]


@pytest.mark.parametrize("value", [SENTINEL, CONTROL])
def test_multi_column_group_by_keeps_null_apart(value):
    key = f"(SELECT x % 1 + 2 AS k, CASE WHEN x = 0 THEN NULL ELSE x END AS v FROM UNNEST([{value}, 0]) AS x)"
    rows = _rows(f"SELECT k, v, COUNT(*) FROM {key} AS t GROUP BY k, v")
    assert _null_first(rows) == [(2, None, 1), (2, value, 1)]


@pytest.mark.parametrize("value", [SENTINEL, CONTROL])
def test_multi_column_distinct_keeps_null_apart(value):
    rows = _rows(f"SELECT DISTINCT v AS a, v + 0 AS b FROM {_key([value, 0])} AS t")
    assert _null_first(rows) == [(None, None), (value, value)]


def test_multi_column_null_position_matters():
    """(SENTINEL, NULL) and (NULL, SENTINEL) are different keys."""
    rows = _rows(
        f"SELECT a, b, COUNT(*) FROM (SELECT CASE WHEN x = 0 THEN NULL ELSE {SENTINEL} END AS a, "
        f"CASE WHEN x = 1 THEN NULL ELSE {SENTINEL} END AS b FROM UNNEST([0, 1]) AS x) AS t GROUP BY a, b"
    )
    assert _null_first(rows) == [(None, SENTINEL, 1), (SENTINEL, None, 1)]


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
