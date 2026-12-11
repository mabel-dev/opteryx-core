"""Vortex timestamps in every unit and time zone read as the same instants.

A vortex.timestamp stores UTC ticks in its own unit (s, ms, us, ns); its zone only says how to
show them, as Parquet's isAdjustedToUTC. Files are written by vortex-data. Checked: the values,
and that a WHERE pruning zones by the column's bounds scales its literal into the column's unit
(a literal finer than the unit must not prune by a rounded bound).
"""

import datetime
import os
import sys

import pytest

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "..", "..", ".."))

import pyarrow as pa  # noqa: E402
import vortex as vx  # noqa: E402

import opteryx  # noqa: E402

pytestmark = pytest.mark.usefixtures("allow_local_reads")

ROWS = 200_000   # three 65,536-row zones and a tail, so pruning has zones to drop
BASE = datetime.datetime(2024, 1, 2, 3, 4, 5)
VALUES = [BASE + datetime.timedelta(seconds=i) for i in range(ROWS)]


def run(sql):
    rows = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        rows.extend(zip(*[morsel.column(n).to_pylist() for n in morsel.column_names]))
    return rows


@pytest.mark.parametrize("unit", ["s", "ms", "us", "ns"])
@pytest.mark.parametrize("tz", [None, "UTC", "Europe/London"])
def test_every_unit_and_zone_reads_the_same_instants(tmp_path, unit, tz):
    path = str(tmp_path / "f.vortex")
    vx.io.write(vx.array(pa.table({"ts": pa.array(VALUES, pa.timestamp(unit, tz=tz))})), path)

    lo, hi, n = run(f"SELECT MIN(ts), MAX(ts), COUNT(*) FROM READ_VORTEX('{path}')")[0]
    assert (lo.replace(tzinfo=None), hi.replace(tzinfo=None), n) == (VALUES[0], VALUES[-1], ROWS)

    for literal in ("2024-01-03 00:00:00", "2024-01-03 00:00:00.5"):
        bound = datetime.datetime.fromisoformat(literal)
        (count,), = run(
            f"SELECT COUNT(*) FROM READ_VORTEX('{path}') WHERE ts >= CAST('{literal}' AS TIMESTAMP)")
        assert count == sum(1 for v in VALUES if v >= bound), (unit, tz, literal)
