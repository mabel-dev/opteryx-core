# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""Casts to and from TIME give the same answer on a folded literal and on a column.

TIMESTAMP -> TIME is the time of day in UTC (floor, so a pre-epoch instant still lands in 00:00..24:00;
a nanosecond source drops its sub-microsecond part). TIME -> INTEGER is microseconds since midnight.
TIME -> VARCHAR is HH:MM:SS.ffffff. Text -> TIME takes HH:MM[:SS[.f{1,6}]] and refuses more than six
fractional digits rather than truncating. Every other pair is refused with the same message either way."""

import datetime
import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import pyarrow as pa
import pyarrow.parquet as pq

import opteryx
from opteryx.exceptions import NotSupportedError

pytestmark = pytest.mark.usefixtures("allow_local_reads")

INSTANTS = [
    datetime.datetime(2026, 1, 1, 17, 30, 0, 250000),
    datetime.datetime(1969, 12, 31, 23, 59, 59, 999000),
    datetime.datetime(1970, 1, 1),
    None,
]
TIMES_OF_DAY = [datetime.time(17, 30, 0, 250000), datetime.time(23, 59, 59, 999000), datetime.time(0), None]


@pytest.fixture(scope="module")
def source(tmp_path_factory):
    root = tmp_path_factory.mktemp("time_casts")
    table = pa.table(
        {
            "id": [1, 2, 3, 4],
            "ts_s": pa.array([v.replace(microsecond=0) if v else None for v in INSTANTS], pa.timestamp("s")),
            "ts_ms": pa.array(INSTANTS, pa.timestamp("ms")),
            "ts_us": pa.array(INSTANTS, pa.timestamp("us")),
            "ts_ns": pa.array([1_767_288_600_250_000_999, -1_000_001, 0, None], pa.timestamp("ns")),
            "t": pa.array(TIMES_OF_DAY, pa.time64("us")),
            "s": pa.array(["17:30:00.25", "23:59:59.999", "0:0", None]),
            "s9": pa.array(["17:30:00.123456789", None, None, None]),
            "d": pa.array([datetime.date(2026, 1, 1)] * 4),
            "i": pa.array([1, 2, 3, 4], pa.int64()),
        }
    )
    pq.write_table(table, root / "x.parquet")
    return f"READ_PARQUET('{root}/x.parquet')"


def _column(sql):
    out = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        out.extend(morsel.column(b"r").to_pylist())
    return out


@pytest.mark.parametrize("column", ["ts_ms", "ts_us"])
def test_a_timestamp_column_casts_to_its_time_of_day(source, column):
    assert _column(f"SELECT CAST({column} AS TIME) AS r FROM {source} ORDER BY id") == TIMES_OF_DAY


def test_a_seconds_and_a_nanosecond_timestamp_cast_to_time(source):
    assert _column(f"SELECT CAST(ts_s AS TIME) AS r FROM {source} ORDER BY id") == [
        datetime.time(17, 30), datetime.time(23, 59, 59), datetime.time(0), None,
    ]
    # 1 ns past 17:30:00.250000 drops to the microsecond; -1_000_001 ns is 23:59:59.998999 (floor)
    assert _column(f"SELECT ts_ns::TIME AS r FROM {source} ORDER BY id") == [
        datetime.time(17, 30, 0, 250000), datetime.time(23, 59, 59, 998999), datetime.time(0), None,
    ]


@pytest.mark.parametrize(
    "literal, expected",
    [
        ("CAST(CAST('2026-01-01 17:30:00.25' AS TIMESTAMP) AS TIME)", datetime.time(17, 30, 0, 250000)),
        ("CAST(CAST('1969-12-31 23:59:59.999' AS TIMESTAMP) AS TIME)", datetime.time(23, 59, 59, 999000)),
        ("CAST(CAST('2026-01-01 17:30:00+05:00' AS TIMESTAMP) AS TIME)", datetime.time(12, 30)),
        ("CAST(CAST('17:30' AS TIME) AS TIME)", datetime.time(17, 30)),
        ("CAST(CAST('17:30:00.25' AS TIME) AS INTEGER)", 63_000_250_000),
        ("CAST(CAST('17:30:00.25' AS TIME) AS VARCHAR)", "17:30:00.250000"),
        ("CAST('0:0' AS TIME)", datetime.time(0)),
        ("CAST('17:30:00.123456' AS TIME)", datetime.time(17, 30, 0, 123456)),
    ],
)
def test_a_folded_literal_casts_as_the_column_does(literal, expected):
    assert _column(f"SELECT {literal} AS r") == [expected]


def test_time_to_integer_and_text_on_a_column(source):
    assert _column(f"SELECT CAST(t AS INTEGER) AS r FROM {source} ORDER BY id") == [
        63_000_250_000, 86_399_999_000, 0, None,
    ]
    assert _column(f"SELECT CAST(t AS VARCHAR) AS r FROM {source} ORDER BY id") == [
        "17:30:00.250000", "23:59:59.999000", "00:00:00.000000", None,
    ]
    assert _column(f"SELECT CAST(s AS TIME) AS r FROM {source} ORDER BY id") == TIMES_OF_DAY


@pytest.mark.parametrize(
    "literal, column, pair",
    [
        ("CAST('2026-01-01' AS DATE)", "d", "DATE32 → TIME"),
        ("CAST(5 AS INT64)", "i", "INT64 → TIME"),
    ],
)
def test_a_cast_to_time_with_no_meaning_is_refused_both_ways(source, literal, column, pair):
    with pytest.raises(NotSupportedError, match=pair):
        _column(f"SELECT CAST({literal} AS TIME) AS r")
    with pytest.raises(NotSupportedError, match=pair):
        _column(f"SELECT CAST({column} AS TIME) AS r FROM {source}")


@pytest.mark.parametrize("target", ["TIMESTAMP", "DATE", "FLOAT64", "BOOLEAN"])
def test_a_cast_from_time_with_no_meaning_is_refused_both_ways(source, target):
    with pytest.raises(NotSupportedError, match=f"TIME64 → {target}"):
        _column(f"SELECT CAST(CAST('17:30' AS TIME) AS {target}) AS r")
    with pytest.raises(NotSupportedError, match=f"TIME64 → {target}"):
        _column(f"SELECT CAST(t AS {target}) AS r FROM {source}")


@pytest.mark.parametrize("text", ["17:30:00.1234567", "17:30:00.123456789", " 17:30", "17:30\n", "24:00:00", "123:00"])
def test_text_a_time_cannot_hold_is_refused_not_truncated(source, text):
    with pytest.raises(Exception, match="TIME|time"):
        _column(f"SELECT CAST('{text}' AS TIME) AS r")
    assert _column(f"SELECT TRY_CAST('{text}' AS TIME) AS r") == [None]


def test_a_column_with_nanosecond_text_is_refused(source):
    with pytest.raises(Exception, match="Cannot cast string to TIME"):
        _column(f"SELECT CAST(s9 AS TIME) AS r FROM {source}")


def test_a_timestamp_with_an_offset_casts_to_its_utc_time_of_day(tmp_path):
    """Decision E (RULED 2026-12-10): a TIMESTAMP carrying a UTC offset gives the time of day EXTRACT reads -
    UTC, the stored instant - not the wall-clock time the offset displays."""
    import skene
    from draken.draken_native import DrakenType, vector_timestamp_from_sequence
    from draken.interop.vector_sequence import vector_from_sequence
    from draken.morsels.morsel import Morsel

    instant = datetime.datetime(2026, 1, 1, 17, 30, tzinfo=datetime.timezone.utc)
    morsel = Morsel.from_vectors(
        ["id", "ts"],
        [
            vector_from_sequence([1], DrakenType.INT64),
            vector_timestamp_from_sequence([instant], unit="us", offset_minutes=300),
        ],
    )
    (tmp_path / "x.skene").write_bytes(skene.write_morsel(morsel))
    src = f"'{tmp_path}'"

    assert _column(f"SELECT ts AS r FROM {src}")[0].hour == 22   # displayed at +05:00
    assert _column(f"SELECT EXTRACT(HOUR FROM ts) AS r FROM {src}") == [17]
    assert _column(f"SELECT CAST(ts AS TIME) AS r FROM {src}") == [datetime.time(17, 30)]
