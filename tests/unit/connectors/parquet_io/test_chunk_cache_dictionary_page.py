"""
String dictionary pages served from the chunk cache (docs/C7_PAGE_CACHE_DESIGN.md §32).

On a hit the decoder reads the dictionary page in place, under a pin held until the
column is built, and takes each entry's position from the cached image instead of walking
the page. The answers must be the ones a scan without the cache gives: whatever the value
lengths, with nulls, under filters that keep all, some or none of the dictionary, for a
length-only read, and when the entry is dropped while scans are reading it.
"""

import os
import sys
import threading

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../../.."))

import opteryx
from opteryx import config
from opteryx.compiled.platform import cgroup_memory_limit_bytes, physical_memory_total_bytes
from opteryx.compiled.structures.memory_pool import (
    chunk_cache_stats,
    configure_chunk_cache,
    flush_chunk_cache,
)

from draken.draken_native import DrakenType
from draken.interop.vector_sequence import vector_from_sequence
from draken.morsels.morsel import Morsel
from rugo import parquet as rp

pytestmark = pytest.mark.usefixtures("allow_local_reads")

GIB = 1 << 30
N = 40_000
# Empty, inline (<= 12 bytes), either side of the inline limit, and long.
VALUES = ["", "a", "elevenchars", "twelve_chars", "thirteenchars"] + [
    f"https://example.com/{'x' * (i % 90)}/{i}" for i in range(3_000)
]

QUERIES = [
    "SELECT s, COUNT(*) AS c FROM {f} GROUP BY s",
    "SELECT n, s FROM {f}",
    "SELECT a, SUM(LENGTH(s)) AS l FROM {f} WHERE s <> '' GROUP BY a",
    "SELECT s, n FROM {f} WHERE s LIKE '%/2999%'",
    "SELECT s, n FROM {f} WHERE s NOT LIKE '%/2999%' AND a = 3",
    "SELECT s FROM {f} WHERE s LIKE '%no such value%'",
    "SELECT n FROM {f} WHERE s = 'twelve_chars'",
    "SELECT MIN(s) AS lo, MAX(n) AS hi FROM {f} WHERE a = 5",
]


@pytest.fixture(scope="module")
def path(tmp_path_factory):
    strings = [VALUES[(i * 7) % len(VALUES)] for i in range(N)]
    morsel = Morsel.from_vectors(
        [b"a", b"s", b"n"],
        [
            vector_from_sequence([i % 11 for i in range(N)], DrakenType.INT64),
            vector_from_sequence(strings, DrakenType.VARCHAR),
            vector_from_sequence(
                [None if i % 13 == 0 else v for i, v in enumerate(strings)], DrakenType.VARCHAR
            ),
        ],
    )
    target = tmp_path_factory.mktemp("dict_page") / "part-0.parquet"
    target.write_bytes(rp.write_parquet(morsel, max_rows_per_row_group=10_000))
    return str(target.parent)


@pytest.fixture
def cache():
    container = cgroup_memory_limit_bytes() or physical_memory_total_bytes()
    yield lambda on: configure_chunk_cache(*((12 * GIB, 100, 4 * GIB) if on else (container, 0, 0)))
    flush_chunk_cache()
    configure_chunk_cache(
        container, config.CHUNK_CACHE_MEMORY_PERCENT, config.CHUNK_CACHE_RESERVE_BYTES
    )


def _rows(sql, path):
    rows = []
    for morsel in opteryx.session().execute_to_morsels(sql.format(f=f"'{path}'")):
        rows.extend(zip(*[morsel.column(c).to_pylist() for c in morsel.column_names]))
    return sorted(rows, key=repr)


@pytest.mark.parametrize("sql", QUERIES)
def test_hit_answers_like_no_cache(cache, path, sql):
    cache(False)
    expected = _rows(sql, path)
    cache(True)
    flush_chunk_cache()
    _rows("SELECT * FROM {f}", path)  # a whole decode fills every chunk
    before = chunk_cache_stats()
    assert before["entries"] > 0
    assert _rows(sql, path) == expected
    assert chunk_cache_stats()["hits"] > before["hits"], "the scan was not served from the cache"


def test_entries_dropped_while_read(cache, path):
    cache(True)
    flush_chunk_cache()
    sql = QUERIES[1]
    expected = _rows(sql, path)
    stop = threading.Event()

    def drop():
        while not stop.wait(0.001):
            flush_chunk_cache()

    dropper = threading.Thread(target=drop)
    dropper.start()
    try:
        for _ in range(30):
            assert _rows(sql, path) == expected
    finally:
        stop.set()
        dropper.join()


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
