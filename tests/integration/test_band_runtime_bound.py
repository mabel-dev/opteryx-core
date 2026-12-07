# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
The ONE-SIDED band runtime bound: an uncorrelated scalar subquery compared with a
scan column (`id > (SELECT MAX(...))`) builds the band join, and its value prunes
the probe parquet scan's row groups. Results are covered by
tests/tools/sqllogictest/tests/results/scalar_subquery_watermark_01.slt; this file
asserts what a result cannot — that the bound ARMS, that it prunes from the right
END, and that the answer is identical with it off.
"""

import os
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import pytest

import opteryx

T = "testdata.flat.many_row_groups"  # id 1..64000, 1000 rows per row group


def _run(sql, enabled):
    session = opteryx.session()
    if not enabled:
        for _ in session.execute_to_morsels("SET disable_runtime_minmax_join_filter = true"):
            pass
    rows = []
    for morsel in session.execute_to_morsels(sql):
        columns = [morsel.column(name).to_pylist() for name in morsel.column_names]
        rows.extend(zip(*columns))
    telemetry = session.telemetry
    scan = next(
        reading
        for reading in telemetry.get("operations", {}).values()
        if reading.get("alias", "").endswith("many_row_groups")
    )
    return rows, telemetry.get("runtime_minmax_bounds_wired", 0), scan


@pytest.mark.parametrize(
    "sql,expected,read",
    [
        # lower watermark: keep [54000, +inf) -> groups 54..63 plus the edge group
        (f"SELECT COUNT(*) FROM {T} WHERE id > (SELECT MAX(id) * 6000 FROM $planets)", 10000, 11),
        # upper watermark, subquery on the left: keep (-inf, 1000] -> the first group
        (f"SELECT COUNT(*) FROM {T} WHERE (SELECT MIN(id) * 1000 FROM $planets) >= id", 1000, 1),
    ],
)
def test_band_bound_arms_and_prunes_from_the_right_end(sql, expected, read):
    on_rows, wired, on_scan = _run(sql, True)
    off_rows, off_wired, off_scan = _run(sql, False)
    assert on_rows == off_rows == [(expected,)]
    assert wired == 1 and off_wired == 0
    assert off_scan["row_groups_read"] == 64
    assert on_scan["row_groups_read"] == read
    assert on_scan["row_groups_pruned_runtime"] == 64 - read
    assert "row_groups_pruned_runtime" not in off_scan


def test_type_mismatch_does_not_arm():
    """A DOUBLE subquery against an INT64 column is not ordinal-comparable."""
    rows, wired, _ = _run(f"SELECT COUNT(*) FROM {T} WHERE id > (SELECT MAX(id) / 2 FROM $planets)", True)
    assert rows == [(64000 - 4,)]
    assert wired == 0
