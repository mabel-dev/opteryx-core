"""
A multi-column key is the same key however its columns arrive.

draken_key_id128_rows folds a key a column at a time and reads a dictionary string
column through its codes. The same rows are given here as dictionary, plain, constant and
all-NULL columns, in each column position, and must group, dedup and join as one set of keys.
5,000 rows: several of its 1,024-row chunks and a part chunk.
"""

import collections
import os
import sys

import pytest

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "..", ".."))

import opteryx
from draken.interop import vector_from_sequence
from draken.morsels.morsel import Morsel
from rugo.parquet import write_parquet

ROWS = 5_000
# 12 bytes and under, just past that, past 64, and NULL: the string id's length tiers.
NAMES = ["a", "exactly12byt", "thirteen byte", "a string well past sixty-four bytes " * 2, None]
TAGS = ["x", None, "y"]
DATA = {
    "s": [NAMES[i % 5] for i in range(ROWS)],
    "t": [TAGS[i % 3] for i in range(ROWS)],
    "n": [None if i % 7 == 0 else i % 4 for i in range(ROWS)],
}
KEYS = [("s", "n"), ("n", "s"), ("s", "t"), ("t", "n", "s")]


@pytest.fixture(scope="module")
def files(tmp_path_factory):
    folder = tmp_path_factory.mktemp("key_shapes")
    vectors = [
        vector_from_sequence(DATA["s"], "VARCHAR"),
        vector_from_sequence(DATA["t"], "VARCHAR"),
        vector_from_sequence(DATA["n"], "INT64"),
    ]
    paths = {}
    for shape, dictionary in (("dict", True), ("plain", False)):
        paths[shape] = folder / f"{shape}.parquet"
        paths[shape].write_bytes(
            bytes(write_parquet(Morsel.from_vectors([b"s", b"t", b"n"], vectors), dictionary=dictionary))
        )
    return {shape: f"READ_PARQUET('{path}')" for shape, path in paths.items()}


def _rows(sql):
    return [tuple(m[i]) for m in opteryx.session().execute_to_morsels(sql) for i in range(m.num_rows)]


def _source(files):
    """Every row twice (dictionary, plain), then 2,000 rows of one key and 2,000 with a NULL string."""
    return (
        f"(SELECT s, t, n FROM {files['dict']} AS a UNION ALL SELECT s, t, n FROM {files['plain']} AS b "
        "UNION ALL SELECT 'a' AS s, 'x' AS t, 1 AS n FROM generate_series(1, 2000) AS g "
        "UNION ALL SELECT CAST(NULL AS VARCHAR) AS s, 'x' AS t, 1 AS n FROM generate_series(1, 2000) AS g) AS u"
    )


def _expected(key):
    counts = collections.Counter()
    for row in zip(*(DATA[c] for c in key)):
        counts[row] += 2
    for extra in ({"s": "a", "t": "x", "n": 1}, {"s": None, "t": "x", "n": 1}):
        counts[tuple(extra[c] for c in key)] += 2000
    return counts


@pytest.mark.parametrize("key", KEYS, ids="-".join)
def test_group_by(files, key):
    cols = ", ".join(key)
    # COUNT(*) alone and COUNT(*) beside a string MAX are grouped by different code.
    counted = _rows(f"SELECT {cols}, COUNT(*) FROM {_source(files)} GROUP BY {cols}")
    with_max = _rows(f"SELECT {cols}, COUNT(*), MAX(t) FROM {_source(files)} GROUP BY {cols}")
    expected = sorted(map(repr, ((*k, c) for k, c in _expected(key).items())))
    assert sorted(map(repr, counted)) == expected
    assert sorted(repr(r[:-1]) for r in with_max) == expected


@pytest.mark.parametrize("key", KEYS, ids="-".join)
def test_distinct(files, key):
    rows = _rows(f"SELECT DISTINCT {', '.join(key)} FROM {_source(files)}")
    assert sorted(map(repr, rows)) == sorted(map(repr, _expected(key)))


def test_count_distinct_star(files):
    source = _source(files)
    assert _rows(f"SELECT COUNT(DISTINCT *) FROM {source}") == [(len(_expected(("s", "t", "n"))),)]


@pytest.mark.parametrize("key", KEYS, ids="-".join)
@pytest.mark.parametrize("probe, build", [("dict", "plain"), ("plain", "dict")])
def test_join(files, key, probe, build):
    cols = ", ".join(key)
    on = " AND ".join(f"p.{c} = b.{c}" for c in key)
    sql = (
        f"SELECT COUNT(*) FROM {files[probe]} AS p "
        f"INNER JOIN (SELECT DISTINCT {cols} FROM {files[build]} AS d) AS b ON {on}"
    )
    # A NULL in any key column matches nothing.
    assert _rows(sql) == [(sum(None not in row for row in zip(*(DATA[c] for c in key))),)]


def test_the_files_arrive_in_two_shapes(files):
    """The tests above mean nothing if both files decode to the same shape."""
    lengths = {}
    for shape, source in files.items():
        (morsel, *_) = opteryx.session().execute_to_morsels(f"SELECT s, t, n FROM {source}")
        lengths[shape] = morsel._cxx_column(morsel.column_names[0]).data_length
    assert lengths["dict"] < ROWS <= lengths["plain"]


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
