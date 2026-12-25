"""ORDER BY ... LIMIT drops incoming rows that sort after a worker's current n-th best row:
the answer must be the plain sort's, for every key type, NULL placement and tie."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

import pytest

import opteryx

ROWS = 300_000

# column -> (SQL over g, the same value in Python)
KEYS = {
    "text": ("CONCAT('key-', CAST(g * 7919 % 9973 AS VARCHAR))", lambda g: f"key-{g * 7919 % 9973}"),
    "short": ("CASE WHEN g % 3 = 0 THEN '' WHEN g % 3 = 1 THEN 'ab' ELSE 'abc' END",
              lambda g: ("", "ab", "abc")[g % 3]),
    "number": ("g * 7919 % 100003 - 50000", lambda g: g * 7919 % 100003 - 50000),
    "real": ("CAST(g * 7919 % 100003 - 50000 AS FLOAT64)", lambda g: float(g * 7919 % 100003 - 50000)),
    "wide": ("CAST(g * 7919 % 100003 - 50000 AS DECIMAL(30,2))", lambda g: g * 7919 % 100003 - 50000),
    "same": ("g * 0", lambda g: 0),
}


def _ordered(keys, directions, nulls_first, limit):
    """The expected g values: a stable sort per key, last key first."""
    rows = list(range(1, ROWS + 1))
    for key, descending, first in reversed(list(zip(keys, directions, nulls_first))):
        value = {g: None if g % 5 == 0 else KEYS[key][1](g) for g in rows}
        valid = sorted((g for g in rows if value[g] is not None), key=value.get, reverse=descending)
        nulls = [g for g in rows if value[g] is None]
        rows = nulls + valid if first else valid + nulls
    return rows[:limit]


@pytest.mark.parametrize("nulls", [(True, False), (False, True)])
@pytest.mark.parametrize("directions", [(False, True), (True, False)])
@pytest.mark.parametrize(
    "keys", [("text", "number"), ("short", "text"), ("number", "short"), ("real", "text"),
             ("wide", "short"), ("same", "text")]
)
def test_top_n_matches_a_full_sort(keys, directions, nulls):
    columns = ", ".join(
        f"CASE WHEN g % 5 = 0 THEN NULL ELSE {KEYS[k][0]} END AS k{i}" for i, k in enumerate(keys)
    )
    order = ", ".join(
        f"k{i} {'DESC' if descending else 'ASC'} NULLS {'FIRST' if first else 'LAST'}"
        for i, (descending, first) in enumerate(zip(directions, nulls))
    )
    for limit in (3, 5000):
        got = []
        for m in opteryx.session().execute_to_morsels(
            f"SELECT g FROM (SELECT g, {columns} FROM generate_series(1, {ROWS}) AS g) AS t "
            f"ORDER BY {order}, g LIMIT {limit}"
        ):
            got += m.column(m.column_names[0]).to_pylist()
        assert got == _ordered(keys, directions, nulls, limit), (order, limit)


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
