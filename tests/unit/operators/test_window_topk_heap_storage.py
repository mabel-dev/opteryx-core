"""ROW_NUMBER() <= k keeps the right rows at every heap storage size.

WindowTopKSink stores a partition's kept rows inside its map entry for k <= 2 and
k <= 4, and in a vector above that; each k here sits on or just past one of those sizes.
"""

import pytest

import opteryx

# (group, value), values unique within a group (1009 is prime), so the kept rows
# are fully determined.
_ROWS = "(SELECT id % 7 AS g, CASE WHEN id % 11 = 0 THEN NULL ELSE (id * 37) % 1009 END AS v FROM GENERATE_SERIES(1, 1000) AS id) AS t"


def _rows(sql):
    return [row for morsel in opteryx.session().execute_to_morsels(sql) for row in morsel]


@pytest.mark.parametrize("partition", ["g", "CAST(g AS VARCHAR)", "g, g % 2"])
@pytest.mark.parametrize("descending", [False, True])
@pytest.mark.parametrize("k", [1, 2, 3, 4, 5, 8, 9])
def test_kept_rows(k, descending, partition):
    groups = {}
    for i in range(1, 1001):
        if i % 11:
            groups.setdefault(i % 7, []).append((i * 37) % 1009)
    expected = sorted(
        (g, n, v)
        for g, values in groups.items()
        for n, v in enumerate(sorted(values, reverse=descending)[:k], 1)
    )
    direction = "DESC" if descending else "ASC"
    got = _rows(
        f"SELECT g, rn, v FROM (SELECT g, v, ROW_NUMBER() OVER (PARTITION BY {partition} "
        f"ORDER BY v {direction}) AS rn FROM {_ROWS} WHERE v IS NOT NULL) AS w WHERE rn <= {k}"
    )
    assert sorted(tuple(r) for r in got) == expected
