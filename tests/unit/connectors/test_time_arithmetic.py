# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""TIME arithmetic (docs/TIME_TYPE_PLAN.md P4, decision A), on a column and on a folded literal.

TIME ± INTERVAL -> TIME wraps round midnight (23:00 + 2h = 01:00); a day or month part, being whole days,
leaves the time unchanged. TIME - TIME -> INTERVAL does not wrap (01:00 - 23:00 = -22h). DATE + TIME (either
order) -> TIMESTAMP. A filter `t - u <op> interval` keeps the non-wrapping meaning after the optimizer moves
the subtraction (reorder_interval_calc)."""

import datetime
import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import pyarrow as pa
import pyarrow.parquet as pq

import opteryx
from opteryx.exceptions import IncorrectTypeError

pytestmark = pytest.mark.usefixtures("allow_local_reads")

UTC = datetime.timezone.utc
T23 = "CAST('23:00' AS TIME)"
T01 = "CAST('01:00' AS TIME)"
HOUR_US = 3_600_000_000


@pytest.fixture(scope="module")
def source(tmp_path_factory):
    root = tmp_path_factory.mktemp("time_arithmetic")
    table = pa.table(
        {
            "id": [1, 2, 3],
            "t": pa.array([datetime.time(23), datetime.time(1), None], pa.time64("us")),
            "u": pa.array([datetime.time(1), datetime.time(23), datetime.time(2)], pa.time64("us")),
            "tms": pa.array([datetime.time(23), datetime.time(0, 30), None], pa.time32("ms")),
            "d": pa.array([datetime.date(2026, 1, 1), datetime.date(1969, 12, 31), datetime.date(2026, 3, 1)]),
            "ts": pa.array([datetime.datetime(2026, 1, 1, 17, 30)] * 3, pa.timestamp("us")),
        }
    )
    pq.write_table(table, root / "x.parquet")
    return f"READ_PARQUET('{root}/x.parquet')"


def _column(sql):
    out = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        out.extend(morsel.column(b"r").to_pylist())
    return out


@pytest.mark.parametrize(
    "expression, expected",
    [
        (f"{T23} + INTERVAL '2' HOUR", datetime.time(1)),
        (f"{T01} - INTERVAL '2' HOUR", datetime.time(23)),
        (f"INTERVAL '90' MINUTE + {T23}", datetime.time(0, 30)),
        (f"{T23} + INTERVAL '25' HOUR", datetime.time(0)),
        (f"{T01} - INTERVAL '49' HOUR", datetime.time(0)),
        (f"{T23} + INTERVAL '1' DAY", datetime.time(23)),
        (f"{T23} + INTERVAL '1' MONTH", datetime.time(23)),
        ("CAST(NULL AS TIME) + INTERVAL '1' HOUR", None),
    ],
)
def test_time_plus_interval_wraps_round_midnight(expression, expected):
    assert _column(f"SELECT {expression} AS r") == [expected]


def test_time_plus_interval_on_a_column(source):
    assert _column(f"SELECT t + INTERVAL '2' HOUR AS r FROM {source} ORDER BY id") == [
        datetime.time(1), datetime.time(3), None,
    ]
    assert _column(f"SELECT tms + INTERVAL '90' MINUTE AS r FROM {source} ORDER BY id") == [
        datetime.time(0, 30), datetime.time(2), None,
    ]
    assert _column(
        f"SELECT id AS r FROM {source} WHERE t + INTERVAL '2' HOUR > CAST('02:00' AS TIME) ORDER BY id"
    ) == [2]


def test_time_minus_time_is_an_interval_that_does_not_wrap(source):
    assert _column(f"SELECT {T01} - {T23} AS r") == [(0, -22 * HOUR_US)]
    assert _column(f"SELECT t - u AS r FROM {source} ORDER BY id") == [
        (0, 22 * HOUR_US), (0, -22 * HOUR_US), None,
    ]


@pytest.mark.parametrize(
    "condition, ids",
    [
        ("t - u > INTERVAL '1' HOUR", [1]),
        ("t - u > INTERVAL '22' HOUR", []),
        ("t - u >= INTERVAL '22' HOUR", [1]),
        ("t - u < INTERVAL '22' HOUR", [2]),
        ("t - u = INTERVAL '22' HOUR", [1]),
        ("t - u <> INTERVAL '22' HOUR", [2]),
        ("t - u > INTERVAL '-23' HOUR", [1, 2]),
        ("INTERVAL '1' HOUR < t - u", [1]),
    ],
)
def test_a_time_difference_compared_with_an_interval(source, condition, ids):
    assert _column(f"SELECT id AS r FROM {source} WHERE {condition} ORDER BY id") == ids


def test_a_time_difference_comparison_in_a_select_list(source):
    assert _column(f"SELECT t - u > INTERVAL '1' HOUR AS r FROM {source} ORDER BY id") == [True, False, None]


def test_date_plus_time_is_a_timestamp(source):
    expected = datetime.datetime(2026, 1, 1, 23, tzinfo=UTC)
    assert _column(f"SELECT CAST('2026-01-01' AS DATE) + {T23} AS r") == [expected]
    assert _column(f"SELECT {T23} + CAST('2026-01-01' AS DATE) AS r") == [expected]
    assert _column(f"SELECT d + t AS r FROM {source} ORDER BY id") == [
        expected, datetime.datetime(1969, 12, 31, 1, tzinfo=UTC), None,
    ]
    assert _column(
        f"SELECT id AS r FROM {source} WHERE d + u > CAST('2026-01-01 00:30' AS TIMESTAMP) ORDER BY id"
    ) == [1, 3]


@pytest.mark.parametrize("expression", ["t + u", "t + ts", "t - ts", "ts - t", "t + 1", "t * 2"])
def test_arithmetic_with_no_meaning_for_a_time_is_refused(source, expression):
    with pytest.raises(IncorrectTypeError):
        _column(f"SELECT {expression} AS r FROM {source}")
