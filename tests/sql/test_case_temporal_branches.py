"""
A DATE beside a TIMESTAMP in CASE, COALESCE, IFNULL, IIF or VALUES is a TIMESTAMP, the
DATE read as its midnight. TIME blends only with TIME.

The mix first resolved to text (`'20770'` and `'2209248000000000'`, days and
microseconds) and was then refused.
"""

import datetime
import os
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import pytest

import opteryx
from opteryx.exceptions import IncompatibleTypesError


def _values(sql):
    return [m[i][0] for m in opteryx.session().execute_to_morsels(sql) for i in range(len(m))]


@pytest.mark.parametrize(
    "then,otherwise",
    [
        ("CURRENT_TIME", "CURRENT_DATE"),
        ("CURRENT_TIMESTAMP", "CURRENT_TIME"),
    ],
)
def test_time_beside_a_date_or_timestamp_is_refused(then, otherwise):
    for a, b in ((then, otherwise), (otherwise, then)):
        with pytest.raises(IncompatibleTypesError, match="CASE"):
            _values(f"SELECT CASE WHEN id > 1 THEN {a} ELSE {b} END FROM $planets")


STAMP = "CAST('2040-01-04 03:00:00' AS TIMESTAMP)"
DAY = "CAST('2000-01-02' AS DATE)"
AS_STAMP = datetime.datetime(2040, 1, 4, 3, tzinfo=datetime.timezone.utc)
AS_MIDNIGHT = datetime.datetime(2000, 1, 2, tzinfo=datetime.timezone.utc)
# a DATE that is a column, not a literal
DAY_COLUMN = f"(SELECT {DAY} AS d, id FROM $planets WHERE id < 3) AS t"


@pytest.mark.parametrize(
    "sql,expected",
    [
        (f"SELECT CASE WHEN id > 1 THEN {STAMP} ELSE {DAY} END FROM $planets WHERE id < 3", [AS_MIDNIGHT, AS_STAMP]),
        (f"SELECT CASE WHEN id > 1 THEN {STAMP} ELSE d END FROM {DAY_COLUMN}", [AS_MIDNIGHT, AS_STAMP]),
        (f"SELECT IIF(id > 1, {STAMP}, {DAY}) FROM $planets WHERE id < 3", [AS_MIDNIGHT, AS_STAMP]),
        (f"SELECT COALESCE(NULL, d, {STAMP}) FROM {DAY_COLUMN}", [AS_MIDNIGHT, AS_MIDNIGHT]),
        (f"SELECT COALESCE({STAMP}, d) FROM {DAY_COLUMN}", [AS_STAMP, AS_STAMP]),
        (f"SELECT IFNULL(d, {STAMP}) FROM {DAY_COLUMN}", [AS_MIDNIGHT, AS_MIDNIGHT]),
        (f"SELECT * FROM (VALUES ({DAY}), ({STAMP})) AS v(x)", [AS_MIDNIGHT, AS_STAMP]),
        (f"SELECT * FROM (VALUES ({STAMP}), ({DAY})) AS v(x)", [AS_MIDNIGHT, AS_STAMP]),
    ],
)
def test_date_beside_timestamp_is_timestamp(sql, expected):
    assert sorted(_values(sql)) == expected


def test_same_temporal_type_still_blends():
    assert _values(
        "SELECT CASE WHEN id > 1 THEN '2040-01-04'::DATE ELSE '2000-01-01'::DATE END "
        "FROM $planets WHERE id < 3 ORDER BY id"
    ) == [datetime.date(2000, 1, 1), datetime.date(2040, 1, 4)]
    stamps = _values(
        "SELECT CASE WHEN id > 1 THEN TRUNC('2040-01-04'::DATE, 'month') "
        "ELSE '2000-01-01'::TIMESTAMP END FROM $planets WHERE id < 3 ORDER BY id"
    )
    assert [(s.year, s.month, s.day) for s in stamps] == [(2000, 1, 1), (2040, 1, 1)]


def test_a_cast_aligns_the_mix():
    stamps = _values(
        "SELECT CASE WHEN id > 1 THEN '2040-01-04'::TIMESTAMP "
        "ELSE CAST('2000-01-01'::DATE AS TIMESTAMP) END FROM $planets WHERE id < 3 ORDER BY id"
    )
    assert [(s.year, s.month, s.day) for s in stamps] == [(2000, 1, 1), (2040, 1, 4)]


def test_a_null_branch_beside_a_temporal_one():
    assert _values(
        "SELECT CASE WHEN id > 1 THEN '2040-01-04'::DATE ELSE NULL END "
        "FROM $planets WHERE id < 3 ORDER BY id"
    ) == [None, datetime.date(2040, 1, 4)]
