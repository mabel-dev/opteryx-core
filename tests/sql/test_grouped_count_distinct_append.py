"""
Grouped COUNT(DISTINCT col): append-then-dedup, over 128-bit (string) and 64-bit (integer) ids.

A worker probes its (group, value) set for one flush window; when nearly every probe found
a new pair it appends the next windows' pairs unprobed, repeats included, then probes a
window again. The merge dedups, so the answer must not depend on which windows appended.

One worker, so that a 3M-row input covers many windows. Every expected count is known from
the way the column is built.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "..", ".."))

_ROWS = 3_000_000
_SOURCE = (
    "("
    + " UNION ALL ".join(
        f"SELECT s FROM generate_series({lo + 1}, {lo + 500000}) AS s" for lo in range(0, _ROWS, 500_000)
    )
    + ") AS r"
)
# New at first, then 0..999 over and over, then new again: repeats land in appending windows.
_TURNS_TO_REPEATS = "CASE WHEN s <= 200000 OR s > 2900000 THEN s ELSE s % 1000 END"

# The INT64 whose hash is the one draken gives a NULL (draken/ops/hash.h).
_HASHES_LIKE_NULL = 5494274599518006474

def _run(sql, workers):
    import opteryx
    from opteryx import config

    saved = config.MAX_EXECUTION_WORKERS
    config.MAX_EXECUTION_WORKERS = workers
    try:
        session = opteryx.session()
        rows = [tuple(m[i]) for m in session.execute_to_morsels(sql) for i in range(m.num_rows)]
        assert session.telemetry.get("native_engine_dop") == workers
        return rows
    finally:
        config.MAX_EXECUTION_WORKERS = saved


@pytest.mark.parametrize("operand", ["VARCHAR", "INT64"])
@pytest.mark.parametrize("workers", [1, 4])
def test_few_groups(workers, operand):
    """Few groups, many pairs: the pairs are deduped by cd_repartition."""
    sql = (
        f"SELECT s % 4 AS g, COUNT(DISTINCT CAST(s AS {operand})), "
        f"COUNT(DISTINCT CAST(CASE WHEN s % 3 = 0 THEN NULL ELSE s END AS {operand})), "
        f"COUNT(DISTINCT CAST({_TURNS_TO_REPEATS} AS {operand})), "
        f"COUNT(DISTINCT CAST(s % 1000 AS {operand})) "
        f"FROM {_SOURCE} GROUP BY s % 4 ORDER BY g"
    )
    # 0 is a repeat value the unique stretches never hold, and it falls in group 0.
    assert _run(sql, workers) == [
        (g, 750_000, 500_000, 75_001 if g == 0 else 75_000, 250) for g in range(4)
    ]


@pytest.mark.parametrize("operand", ["VARCHAR", "INT64"])
@pytest.mark.parametrize("workers", [1, 4])
def test_many_groups(workers, operand):
    """More than 65,536 groups: the pairs are deduped by the partition merge."""
    sql = (
        "SELECT COUNT(*), MIN(u), MAX(u), MIN(r), MAX(r) FROM ("
        f"SELECT s % 100000 AS g, COUNT(DISTINCT CAST(s AS {operand})) AS u, "
        f"COUNT(DISTINCT CAST(s % 300000 AS {operand})) AS r "
        f"FROM {_SOURCE} GROUP BY s % 100000) AS t"
    )
    assert _run(sql, workers) == [(100_000, 30, 30, 3, 3)]


@pytest.mark.parametrize("operand", ["VARCHAR", "INT64"])
@pytest.mark.parametrize("workers", [1, 4])
def test_runs_of_one_value(workers, operand):
    """Rows repeating the row before are skipped; a NULL row never hides the value after it."""
    sql = (
        "SELECT s > 1500000 AS g, "
        f"COUNT(DISTINCT CAST(s - s % 8 AS {operand})), "
        f"COUNT(DISTINCT CAST(CASE WHEN s % 8 = 0 THEN NULL ELSE s - s % 8 END AS {operand})), "
        f"COUNT(DISTINCT CAST(CASE WHEN s % 2 = 0 THEN {_HASHES_LIKE_NULL} END AS {operand})) "
        f"FROM {_SOURCE} GROUP BY s > 1500000 ORDER BY g"
    )
    assert _run(sql, workers) == [(False, 187_501, 187_500, 1), (True, 187_501, 187_500, 1)]


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
