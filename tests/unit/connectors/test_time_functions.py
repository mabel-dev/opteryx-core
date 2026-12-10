# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""The calendar functions over TIME (docs/TIME_TYPE_PLAN.md P3), on a column and on a folded literal.

A TIME is microseconds since midnight and has no date, so each function takes only its time-of-day form:
EXTRACT hour/minute/second/millisecond/microsecond (the last two the fraction of the second, as a field);
TIMEDIFF between two TIMEs (whole hours, time2 - time1, toward zero, no wrap round midnight);
DATE_TRUNC to hour/minute/second, giving a TIME; FORMAT_TIMESTAMP with time-of-day specifiers only.
DATEDIFF between two TIMEs in parts up to hour (DATEDIFF's floor, so 23:00 -> 01:30 is -22 hours where TIMEDIFF
says -21); TIME_BUCKET by second/minute/hour, giving a TIME (decision C, RULED 2026-12-10). UNIXTIME still refuses
a TIME (tests/sql/test_calendar_functions_refuse_time.py)."""

import datetime
import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import pyarrow as pa
import pyarrow.parquet as pq

import opteryx
from opteryx.exceptions import IncompatibleTypesError
from opteryx.exceptions import InvalidFunctionParameterError

pytestmark = pytest.mark.usefixtures("allow_local_reads")

LIT = "CAST('17:30:05.250123' AS TIME)"


@pytest.fixture(scope="module")
def source(tmp_path_factory):
    root = tmp_path_factory.mktemp("time_functions")
    table = pa.table(
        {
            "id": [1, 2, 3],
            "t": pa.array([datetime.time(17, 30, 5, 250123), datetime.time(23, 0), None], pa.time64("us")),
            "u": pa.array([datetime.time(1, 0), datetime.time(9, 15, 30), datetime.time(2)], pa.time64("us")),
            "tms": pa.array([datetime.time(17, 30, 5, 250000), datetime.time(0, 0, 0, 1000), None], pa.time32("ms")),
            "ts": pa.array([datetime.datetime(2026, 1, 1, 17, 30, 5, 250123)] * 3, pa.timestamp("us")),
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
    "part, literal, column",
    [
        ("HOUR", 17, [17, 23, None]),
        ("MINUTE", 30, [30, 0, None]),
        ("SECOND", 5, [5, 0, None]),
        ("MILLISECOND", 250, [250, 0, None]),
        ("MICROSECOND", 250123, [250123, 0, None]),
    ],
)
def test_extract_a_time_of_day_part(source, part, literal, column):
    assert _column(f"SELECT EXTRACT({part} FROM {LIT}) AS r") == [literal]
    assert _column(f"SELECT EXTRACT({part} FROM t) AS r FROM {source} ORDER BY id") == column


def test_extract_from_a_millisecond_parquet_time(source):
    assert _column(f"SELECT EXTRACT(MILLISECOND FROM tms) AS r FROM {source} ORDER BY id") == [250, 1, None]
    assert _column("SELECT EXTRACT(HOUR FROM CAST(NULL AS TIME)) AS r") == [None]


@pytest.mark.parametrize("part", ["YEAR", "MONTH", "DAY", "QUARTER"])
def test_extract_a_calendar_part_of_a_time_is_refused(source, part):
    with pytest.raises(InvalidFunctionParameterError, match="hour, minute, second"):
        _column(f"SELECT EXTRACT({part} FROM t) AS r FROM {source}")
    # EPOCH is rewritten to UNIXTIME, which refuses a TIME by type
    with pytest.raises(IncompatibleTypesError):
        _column(f"SELECT EXTRACT(EPOCH FROM t) AS r FROM {source}")


def test_timediff_between_times_is_whole_hours_without_wrapping(source):
    # 23:00 -> 01:30 is -21.5 h: no day is assumed, the part hour drops toward zero
    assert _column("SELECT TIMEDIFF(CAST('23:00' AS TIME), CAST('01:30' AS TIME)) AS r") == [-21]
    assert _column(f"SELECT TIMEDIFF(t, u) AS r FROM {source} ORDER BY id") == [-16, -13, None]
    assert _column(f"SELECT TIMEDIFF(u, t) AS r FROM {source} ORDER BY id") == [16, 13, None]


def test_timediff_between_a_time_and_a_timestamp_is_refused(source):
    with pytest.raises(IncompatibleTypesError):
        _column(f"SELECT TIMEDIFF(t, ts) AS r FROM {source}")


@pytest.mark.parametrize(
    "unit, literal, column",
    [
        ("hour", datetime.time(17), [datetime.time(17), datetime.time(23), None]),
        ("minute", datetime.time(17, 30), [datetime.time(17, 30), datetime.time(23), None]),
        ("second", datetime.time(17, 30, 5), [datetime.time(17, 30, 5), datetime.time(23), None]),
    ],
)
def test_date_trunc_a_time_gives_a_time(source, unit, literal, column):
    assert _column(f"SELECT DATE_TRUNC('{unit}', {LIT}) AS r") == [literal]
    assert _column(f"SELECT DATE_TRUNC('{unit}', t) AS r FROM {source} ORDER BY id") == column
    assert _column(f"SELECT TRUNC(t, '{unit}') AS r FROM {source} ORDER BY id") == column


@pytest.mark.parametrize("unit", ["day", "week", "month", "year"])
def test_date_trunc_a_time_to_a_calendar_unit_is_refused(source, unit):
    with pytest.raises(InvalidFunctionParameterError, match="hour, hours, minute"):
        _column(f"SELECT DATE_TRUNC('{unit}', t) AS r FROM {source}")


@pytest.mark.parametrize(
    "op, ids", [("=", [1]), ("<>", [2]), ("<", []), ("<=", [1]), (">", [2]), (">=", [1, 2])]
)
def test_a_truncated_time_compares_with_a_time(source, op, ids):
    assert _column(
        f"SELECT id AS r FROM {source} WHERE DATE_TRUNC('hour', t) {op} CAST('17:00' AS TIME) ORDER BY id"
    ) == ids


def test_format_a_time_with_time_of_day_specifiers(source):
    assert _column(f"SELECT FORMAT_TIMESTAMP('%H:%M:%S.%f %p', {LIT}) AS r") == ["17:30:05.250123 PM"]
    assert _column(f"SELECT FORMAT_TIMESTAMP('%I:%M %p|%T|%f', t) AS r FROM {source} ORDER BY id") == [
        "05:30 PM|17:30:05|250123", "11:00 PM|23:00:00|000000", None,
    ]


def test_format_a_timestamp_with_microseconds(source):
    assert _column(f"SELECT FORMAT_TIMESTAMP('%Y-%m-%d %H:%M:%S.%f', ts) AS r FROM {source} ORDER BY id") == [
        "2026-01-01 17:30:05.250123"
    ] * 3


@pytest.mark.parametrize("pattern", ["%Y %H", "%d", "%F", "%a"])
def test_format_a_time_with_a_date_specifier_is_refused(source, pattern):
    with pytest.raises(Exception, match="a TIME has no date"):
        _column(f"SELECT FORMAT_TIMESTAMP('{pattern}', {LIT}) AS r")
    with pytest.raises(Exception, match="a TIME has no date"):
        _column(f"SELECT FORMAT_TIMESTAMP('{pattern}', t) AS r FROM {source}")


@pytest.mark.parametrize(
    "part, literal, column",
    [
        # row 1 is -59405.250123 s, row 2 is -49470 s; DATEDIFF floors toward -infinity
        ("hour", -22, [-17, -14, None]),
        ("minutes", -1290, [-991, -825, None]),
        ("second", -77400, [-59406, -49470, None]),
        ("millisecond", -77400000, [-59405251, -49470000, None]),
        ("microsecond", -77400000000, [-59405250123, -49470000000, None]),
    ],
)
def test_datediff_between_times(source, part, literal, column):
    assert _column(f"SELECT DATEDIFF('{part}', CAST('23:00' AS TIME), CAST('01:30' AS TIME)) AS r") == [literal]
    assert _column(f"SELECT DATEDIFF('{part}', t, u) AS r FROM {source} ORDER BY id") == column


def test_datediff_over_a_time_refuses_a_calendar_part_and_a_mixed_pair(source):
    with pytest.raises(InvalidFunctionParameterError, match="hour, hours, minute"):
        _column(f"SELECT DATEDIFF('day', t, u) AS r FROM {source}")
    with pytest.raises(IncompatibleTypesError):
        _column(f"SELECT DATEDIFF('hour', t, ts) AS r FROM {source}")


@pytest.mark.parametrize(
    "width, unit, literal, column",
    [
        (15, "minute", datetime.time(17, 30), [datetime.time(17, 30), datetime.time(23), None]),
        (5, "hours", datetime.time(15), [datetime.time(15), datetime.time(20), None]),
        (7, "second", datetime.time(17, 30), [datetime.time(17, 30), datetime.time(22, 59, 56), None]),  # 63005 s floors to 63000
    ],
)
def test_time_bucket_a_time_gives_a_time(source, width, unit, literal, column):
    assert _column(f"SELECT TIME_BUCKET({width}, '{unit}', {LIT}) AS r") == [literal]
    assert _column(f"SELECT TIME_BUCKET({width}, '{unit}', t) AS r FROM {source} ORDER BY id") == column


def test_time_bucket_a_time_by_a_calendar_unit_is_refused(source):
    with pytest.raises(InvalidFunctionParameterError, match="hour, hours, minute"):
        _column(f"SELECT TIME_BUCKET(1, 'day', t) AS r FROM {source}")
