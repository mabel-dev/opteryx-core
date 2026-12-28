"""`x NOT IN (subquery holding a NULL)` returns nothing, whatever else filters x.

The optimizer copied the outer filter (`id > 3`) onto the subquery's key, which dropped
its NULLs, so the join no longer knew there had been one. Found by the subquery fuzzer.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx

NULL_KEY = "(SELECT NULLIF(planetId, 8) FROM testdata.satellites)"


def _ids(sql):
    return sorted(m[i][0] for m in opteryx.session().execute_to_morsels(sql) for i in range(len(m)))


@pytest.mark.parametrize("predicate", ["id > 3", "id = 8", "id <> 1", "8 = id", "id < 3"])
def test_not_in_a_set_holding_null_is_empty(predicate):
    assert _ids(f"SELECT id FROM testdata.planets WHERE id NOT IN {NULL_KEY} AND {predicate}") == []


@pytest.mark.parametrize("predicate, expected", [("id > 1", [2]), ("id < 3", [1, 2]), ("id = 4", [])])
def test_not_in_a_set_without_null_still_filters(predicate, expected):
    sql = f"SELECT id FROM testdata.planets WHERE id NOT IN (SELECT planetId FROM testdata.satellites) AND {predicate}"
    assert _ids(sql) == expected


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
