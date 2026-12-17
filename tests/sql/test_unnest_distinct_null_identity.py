"""
A NULL element and a value must stay apart in a DISTINCT pushed into CROSS JOIN UNNEST.

The pushed DISTINCT pre-reduces per worker in the UnnestOperator
(src/cpp/engine/native_unnest.hpp). Non-string elements used the 64-bit draken hash,
where a NULL row hashes as the value NULL_HASH (draken/simd/simd_hash.h): the integer
with those bits has the same hash as NULL, so one of the two was dropped. The
operator now uses the 128-bit key id (NULL is NULL_ID, E39 §2.4), the same identity
as the DistinctSink after it.
"""

import os
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx

NULL_HASH = 0x4C3F95A36AB8ECCA  # draken/simd/simd_hash.h: the 64-bit hash input of a NULL row

SOURCE = (
    "(SELECT g, ARRAY_AGG(v) AS a FROM (SELECT 1 AS g, "
    f"IIF(id % 2 = 0, {NULL_HASH}, NULL) AS v FROM $planets) AS s GROUP BY g) AS t"
)


def _rows(sql):
    rows = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        columns = [morsel.column(name).to_pylist() for name in morsel.column_names]
        rows.extend(zip(*columns))
    return rows


def test_pushed_unnest_distinct_keeps_null_and_the_null_hash_value():
    rows = _rows(f"SELECT DISTINCT x FROM {SOURCE} CROSS JOIN UNNEST(t.a) AS x")
    assert sorted(rows, key=lambda r: (r[0] is not None, r[0] or 0)) == [(None,), (NULL_HASH,)]


if __name__ == "__main__":  # pragma: no cover
    test_pushed_unnest_distinct_keeps_null_and_the_null_hash_value()
    print("okay")
