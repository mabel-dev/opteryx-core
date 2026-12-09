# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""A TIME is one thing in every format: a TIME64 vector of microseconds since midnight.

The engine keeps parquet's TIME values (architect ruling 2026-10-26) under its own TIME64 tag (ruling
2026-12-09), as DATE and TIMESTAMP keep parquet's values under DATE32 and TIMESTAMP64. READ_PARQUET
returns the time of day whatever unit the file stores (ms scaled up); READ_AVRO (time-micros,
time-millis) and READ_ORC (a long marked `iceberg.long-type=TIME`) return the same, as do an Avro and an
ORC folder, a CAST and a folded constant. Every expected value is the value the test wrote."""

import datetime
import io
import os
import sys
import time

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))
sys.path.insert(1, os.path.join(os.path.dirname(__file__), "../../rugo"))

os.environ["TZ"] = "UTC"
time.tzset()

import fastavro
import pyarrow as pa
import pyarrow.parquet as pq
from test_orc_uuid_fixed import _file as orc_file

import opteryx

pytestmark = pytest.mark.usefixtures("allow_local_reads")

TIMES = [datetime.time(0, 0, 1), datetime.time(12, 30, 45, 123456), datetime.time(23, 59, 59, 999999)]
MICROS = [((t.hour * 60 + t.minute) * 60 + t.second) * 1_000_000 + t.microsecond for t in TIMES]
MILLIS_TIMES = [datetime.time(0, 0, 1), datetime.time(12, 30, 45, 123000), datetime.time(23, 59, 59, 999000)]


@pytest.fixture(scope="module")
def files(tmp_path_factory):
    root = tmp_path_factory.mktemp("time")
    ids = pa.array([1, 2, 3], pa.int64())
    pq.write_table(pa.table({"id": ids, "t": pa.array(TIMES, pa.time64("us"))}), root / "us.parquet")
    pq.write_table(pa.table({"id": ids, "t": pa.array(MILLIS_TIMES, pa.time32("ms"))}), root / "ms.parquet")
    for name, logical, values in (("us", "time-micros", TIMES), ("ms", "time-millis", MILLIS_TIMES)):
        schema = {
            "type": "record",
            "name": "R",
            "fields": [{"name": "id", "type": "long"}, {"name": "t", "type": {"type": "long" if name == "us" else "int", "logicalType": logical}}],
        }
        with open(root / f"{name}.avro", "wb") as f:
            fastavro.writer(f, schema, [{"id": i + 1, "t": values[i]} for i in range(3)])
    data = orc_file(pa.table({"id": ids, "t": pa.array(MICROS, pa.int64())}), {"t": {"iceberg.long-type": "TIME"}})
    (root / "us.orc").write_bytes(data)
    for kind in ("avro", "orc"):
        (root / f"{kind}_dir").mkdir()
        os.link(root / f"us.{kind}", root / f"{kind}_dir" / f"us.{kind}")
    return root


def _read(sql):
    out = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        out.extend(zip(*[morsel.column(n).to_pylist() for n in morsel.column_names]))
    return sorted(out)


@pytest.mark.parametrize(
    "source, expected",
    [
        ("READ_PARQUET('{r}/us.parquet')", TIMES),
        ("READ_PARQUET('{r}/ms.parquet')", MILLIS_TIMES),
        ("READ_AVRO('{r}/us.avro')", TIMES),
        ("READ_AVRO('{r}/ms.avro')", MILLIS_TIMES),
        ("READ_ORC('{r}/us.orc')", TIMES),
        ("'{r}/avro_dir'", TIMES),
        ("'{r}/orc_dir'", TIMES),
    ],
)
def test_a_time_column_is_a_time_in_every_format(files, source, expected):
    got = _read(f"SELECT id, t FROM {source.format(r=files)}")
    assert got == [(i + 1, expected[i]) for i in range(3)]


def test_every_format_types_it_the_way_parquet_does(files):
    types = {}
    for name, source in (("parquet", "READ_PARQUET('{r}/us.parquet')"), ("avro", "READ_AVRO('{r}/us.avro')"), ("orc", "READ_ORC('{r}/us.orc')")):
        session = opteryx.session()
        for morsel in session.execute_to_morsels(f"SELECT t FROM {source.format(r=files)}"):
            types[name] = str(morsel.schema["t"])
    assert set(types.values()) == {"DrakenType.TIME64"}, types


def test_aggregates_work_on_a_time_column(files):
    for source in ("READ_PARQUET('{r}/us.parquet')", "READ_AVRO('{r}/us.avro')", "READ_ORC('{r}/us.orc')"):
        assert _read(f"SELECT MAX(t), MIN(t) FROM {source.format(r=files)}") == [(TIMES[2], TIMES[0])]


def test_a_time_column_casts_to_text_in_every_format(files):
    for source in ("READ_PARQUET('{r}/us.parquet')", "READ_AVRO('{r}/us.avro')", "READ_ORC('{r}/us.orc')"):
        assert _read(f"SELECT id, CAST(t AS VARCHAR) FROM {source.format(r=files)}") == [
            (1, "00:00:01.000000"),
            (2, "12:30:45.123456"),
            (3, "23:59:59.999999"),
        ]


def _vector_types(sql):
    types = set()
    for morsel in opteryx.session().execute_to_morsels(sql):
        types.add(str(morsel.column(b"t").type))
    return types


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT CAST('17:30:00' AS TIME) AS t",
        "SELECT CURRENT_TIME AS t",
        "SELECT CAST(NULL AS TIME) AS t",
        "SELECT CAST(CONCAT('0', CAST(id AS VARCHAR), ':00:00') AS TIME) AS t FROM $planets",
        "SELECT COALESCE(NULL, t) AS t FROM READ_PARQUET('{r}/us.parquet')",
        "SELECT CASE WHEN t IS NULL THEN CAST('01:00' AS TIME) ELSE t END AS t FROM READ_PARQUET('{r}/us.parquet')",
    ],
)
def test_every_producer_makes_a_time64(files, sql):
    # Scans, CAST at run time, folded constants and typed NULLs all produce the one TIME form.
    assert _vector_types(sql.format(r=files)) == {"DrakenType.TIME64"}


def test_a_folded_time_constant_reaches_python_as_a_time():
    assert _read("SELECT CAST('17:30:00.25' AS TIME) AS t") == [(datetime.time(17, 30, 0, 250000),)]


def test_a_scanned_time_and_a_cast_time_combine(files):
    got = _read(
        f"SELECT CASE WHEN id = 1 THEN CAST('01:00' AS TIME) ELSE t END AS t FROM READ_PARQUET('{files}/us.parquet')"
    )
    assert got == sorted([(datetime.time(1, 0),), (TIMES[1],), (TIMES[2],)])


def test_time_in_a_unit_other_than_microseconds_is_not_an_engine_type():
    from opteryx.types.logical_type import parse_column_type, try_parse_column_type

    assert str(parse_column_type("TIME[us]")) == "TIME[us]"
    for spelling in ("TIME[s]", "TIME[ms]", "TIME[ns]"):
        assert try_parse_column_type(spelling) is None
