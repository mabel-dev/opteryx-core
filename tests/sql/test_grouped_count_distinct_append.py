"""
Grouped COUNT(DISTINCT string): append-then-dedup.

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


@pytest.mark.parametrize("workers", [1, 4])
def test_few_groups(workers):
    """Few groups, many pairs: the pairs are deduped by cd_repartition."""
    sql = (
        "SELECT s % 4 AS g, COUNT(DISTINCT CAST(s AS VARCHAR)), "
        "COUNT(DISTINCT CAST(CASE WHEN s % 3 = 0 THEN NULL ELSE s END AS VARCHAR)), "
        f"COUNT(DISTINCT CAST({_TURNS_TO_REPEATS} AS VARCHAR)), "
        "COUNT(DISTINCT CAST(s % 1000 AS VARCHAR)) "
        f"FROM {_SOURCE} GROUP BY s % 4 ORDER BY g"
    )
    # 0 is a repeat value the unique stretches never hold, and it falls in group 0.
    assert _run(sql, workers) == [
        (g, 750_000, 500_000, 75_001 if g == 0 else 75_000, 250) for g in range(4)
    ]


@pytest.mark.parametrize("workers", [1, 4])
def test_many_groups(workers):
    """More than 65,536 groups: the pairs are deduped by the partition merge."""
    sql = (
        "SELECT COUNT(*), MIN(u), MAX(u), MIN(r), MAX(r) FROM ("
        "SELECT s % 100000 AS g, COUNT(DISTINCT CAST(s AS VARCHAR)) AS u, "
        "COUNT(DISTINCT CAST(s % 300000 AS VARCHAR)) AS r "
        f"FROM {_SOURCE} GROUP BY s % 100000) AS t"
    )
    assert _run(sql, workers) == [(100_000, 30, 30, 3, 3)]


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
