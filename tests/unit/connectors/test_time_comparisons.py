# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""TIME compares with TIME: =, <>, <, <=, >, >=, BETWEEN, IN, joins, GREATEST/LEAST.

Every engine TIME is TIME64 microseconds since midnight, so two TIMEs always share a unit and compare
as int64. A parquet file may store ms, us or ns; the scan rescales, so a predicate must give the same
rows whatever the file stored, across several row groups. TIME against DATE, TIMESTAMP, a string or an
integer stays refused."""

import datetime
import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import pyarrow as pa
import pyarrow.parquet as pq

import opteryx
from opteryx.exceptions import IncompatibleTypesError, IncorrectTypeError

pytestmark = pytest.mark.usefixtures("allow_local_reads")

HOURS = [datetime.time(h, 0) for h in range(24)]
NINE = "CAST('09:00' AS TIME)"


@pytest.fixture(scope="module")
def files(tmp_path_factory):
    root = tmp_path_factory.mktemp("time_cmp")
    for unit, typ in (("ms", pa.time32("ms")), ("us", pa.time64("us")), ("ns", pa.time64("ns"))):
        table = pa.table({"id": list(range(24)), "t": pa.array(HOURS, typ)})
        pq.write_table(table, root / f"{unit}.parquet", row_group_size=6)
    nulls = pa.table(
        {"id": [1, 2, 3], "t": pa.array([datetime.time(9), None, datetime.time(12, 30, 0, 1)], pa.time64("us"))}
    )
    pq.write_table(nulls, root / "nulls.parquet")
    return root


def _rows(sql):
    out = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        out.extend(zip(*[morsel.column(n).to_pylist() for n in morsel.column_names]))
    return sorted(out, key=repr)


def _ids(sql):
    return sorted(r[0] for r in _rows(sql))


@pytest.mark.parametrize("unit", ["ms", "us", "ns"])
@pytest.mark.parametrize(
    "predicate, expected",
    [
        (f"t = {NINE}", [9]),
        (f"t <> {NINE}", [h for h in range(24) if h != 9]),
        (f"t > CAST('20:00' AS TIME)", [21, 22, 23]),
        (f"t >= CAST('20:00' AS TIME)", [20, 21, 22, 23]),
        (f"t < CAST('03:00' AS TIME)", [0, 1, 2]),
        (f"t <= CAST('03:00' AS TIME)", [0, 1, 2, 3]),
        (f"{NINE} > t", list(range(9))),
        ("t BETWEEN CAST('10:00' AS TIME) AND CAST('11:00' AS TIME)", [10, 11]),
        ("t IN (CAST('05:00' AS TIME), CAST('22:00' AS TIME))", [5, 22]),
        ("t NOT IN (CAST('05:00' AS TIME), CAST('22:00' AS TIME))", [h for h in range(24) if h not in (5, 22)]),
        ("t > CAST('10:00' AS TIME) AND t < CAST('13:00' AS TIME)", [11, 12]),
        ("t = CAST('01:00' AS TIME) OR t = CAST('23:00' AS TIME)", [1, 23]),
        ("t > CAST(CONCAT('2', '1:00') AS TIME)", [22, 23]),
    ],
)
def test_predicates_give_the_same_rows_whatever_the_file_stored(files, unit, predicate, expected):
    assert _ids(f"SELECT id FROM READ_PARQUET('{files}/{unit}.parquet') WHERE {predicate}") == expected


def test_a_sub_second_bound_is_exact(files):
    # 12:30:00.000001 is above 12:30 by one microsecond, and must not be cut to the second.
    src = f"READ_PARQUET('{files}/nulls.parquet')"
    assert _ids(f"SELECT id FROM {src} WHERE t > CAST('12:30:00' AS TIME)") == [3]
    assert _ids(f"SELECT id FROM {src} WHERE t = CAST('12:30:00.000001' AS TIME)") == [3]


def test_a_null_time_matches_no_comparison(files):
    src = f"READ_PARQUET('{files}/nulls.parquet')"
    assert _ids(f"SELECT id FROM {src} WHERE t <> {NINE}") == [3]
    assert _rows(f"SELECT id, t > {NINE} FROM {src}") == [(1, False), (2, None), (3, True)]


def test_time_columns_join_and_compare_across_file_units(files):
    joined = _rows(
        f"SELECT a.id, b.id FROM READ_PARQUET('{files}/ms.parquet') AS a "
        f"INNER JOIN READ_PARQUET('{files}/ns.parquet') AS b ON a.t = b.t"
    )
    assert joined == sorted([(h, h) for h in range(24)], key=repr)
    later = _ids(
        f"SELECT a.id FROM READ_PARQUET('{files}/us.parquet') AS a, READ_PARQUET('{files}/nulls.parquet') AS b "
        "WHERE a.t > b.t AND b.id = 3"
    )
    assert later == list(range(13, 24))


@pytest.mark.parametrize("function, expected", [("GREATEST", datetime.time(12, 30, 0, 1)), ("LEAST", datetime.time(9))])
def test_greatest_and_least_over_an_array_of_time_skip_nulls(files, function, expected):
    got = _rows(f"SELECT {function}(ARRAY_AGG(t)) FROM READ_PARQUET('{files}/nulls.parquet') GROUP BY 1 = 1")
    assert got == [(expected,)]


@pytest.mark.parametrize(
    "other, error",
    [
        ("CAST('2020-01-01 09:00' AS TIMESTAMP)", IncorrectTypeError),
        ("CAST('2020-01-01' AS DATE)", IncorrectTypeError),
        ("5", IncorrectTypeError),
        ("'09:00'", IncompatibleTypesError),
    ],
)
def test_time_against_another_type_is_refused(files, other, error):
    with pytest.raises(error):
        _rows(f"SELECT id FROM READ_PARQUET('{files}/us.parquet') WHERE t > {other}")
