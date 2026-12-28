"""NOT IN is estimated empty only while its subquery can still hold a NULL: a filter
that removes them leaves an ordinary anti join (CORE-101)."""

import os
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx


@pytest.fixture
def relations(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for name, column, values in (
        ("big", "k", list(range(50_000))),
        ("ex", "x", [None if i % 10 == 0 else i for i in range(1_000)]),
    ):
        (tmp_path / "ds" / name).mkdir(parents=True)
        pq.write_table(
            pa.table({column: pa.array(values, pa.int64())}), tmp_path / "ds" / name / "d.parquet"
        )


def _estimate_and_rows(sql, join_type):
    session = opteryx.session()
    rows = sum(m.num_rows for m in session.execute_to_morsels(sql) if m is not None)
    (note,) = [n for n in session.telemetry["join_estimates"] if n["join_type"] == join_type]
    return note["row_count"], rows


@pytest.mark.parametrize(
    "where, survivors",
    [
        ("x IS NOT NULL", 49_100),
        ("x > 5", 49_105),
        ("x <> 5", 49_101),
        ("x BETWEEN 0 AND 2000", 49_100),
        ("x IS NOT NULL AND x < 2000", 49_100),
    ],
)
def test_filtered_nulls_are_not_counted(relations, where, survivors):
    estimate, rows = _estimate_and_rows(
        f"SELECT k FROM ds.big WHERE k NOT IN (SELECT x FROM ds.ex WHERE {where})",
        "left anti null-aware",
    )
    assert rows == survivors
    assert estimate == pytest.approx(survivors, rel=0.05)


@pytest.mark.parametrize("where", ["", " WHERE x IS NULL OR x > 5"])
def test_a_null_that_survives_still_empties_it(relations, where):
    estimate, rows = _estimate_and_rows(
        f"SELECT k FROM ds.big WHERE k NOT IN (SELECT x FROM ds.ex{where})",
        "left anti null-aware",
    )
    assert rows == 0
    assert estimate == 1


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
