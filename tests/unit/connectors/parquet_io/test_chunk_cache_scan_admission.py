# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""Chunk cache scan admission at fill time (C7 §31).

A scan fills while the bytes it has put in the cache fit the cache's limit; there
is no plan-time estimate. The old plan-time gate sized a `SELECT *` filter as the
whole table and compared it with the cache's free space, so such scans never
filled (#594 R4/R5: 0 hits on every warm run). The claim arithmetic itself
(capacity not headroom, refused claims count nothing) is pinned natively in
`make chunk-cache-test`; here: a filtered `SELECT *` fills and its repeat is
served from the cache with the same answer.
"""

import os
import sys
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq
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

pytestmark = pytest.mark.usefixtures("allow_local_reads")

GIB = 1 << 30
ROW_GROUP_SIZE = 4_000
N = ROW_GROUP_SIZE * 5


@pytest.fixture
def cache_on():
    container = cgroup_memory_limit_bytes() or physical_memory_total_bytes()
    configure_chunk_cache(12 * GIB, 100, 4 * GIB)
    flush_chunk_cache()
    yield
    flush_chunk_cache()
    configure_chunk_cache(container, config.CHUNK_CACHE_MEMORY_PERCENT, config.CHUNK_CACHE_RESERVE_BYTES)


def _rows(sql):
    out = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        out.extend(tuple(morsel[i]) for i in range(morsel.num_rows))
    return out


def test_filtered_select_star_fills_and_repeat_is_served_from_the_cache(cache_on):
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "admit_zstd.parquet")
        pq.write_table(
            pa.table({
                "x": pa.array(list(range(N)), type=pa.int64()),
                "s": pa.array([f"value-{i % 997:08d}" for i in range(N)]),
            }),
            path, row_group_size=ROW_GROUP_SIZE, compression="zstd",
        )
        sql = f"SELECT * FROM READ_PARQUET('{path}') WHERE s = 'value-00000007' ORDER BY x"
        before = chunk_cache_stats()
        first = _rows(sql)
        filled = chunk_cache_stats()
        assert filled["inserts"] > before["inserts"], "the filtered SELECT * filled nothing"
        second = _rows(sql)
        hit = chunk_cache_stats()
        assert hit["hits"] > filled["hits"], "the repeat was not served from the cache"
        assert first == second and len(first) > 0


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
