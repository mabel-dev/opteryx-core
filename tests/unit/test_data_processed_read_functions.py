# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""READ_* functions are metered on the logical bytes of the files they read.

They used to read as zero and so bill the minimum whatever their size. The rules are in
opteryx/planner/data_processed.py ("READ_* FUNCTIONS").
"""

import gzip
import os
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import pytest

import opteryx
from opteryx.planner.data_processed import MINIMUM_BILLED_BYTES

PARQUET = "testdata/planets/planets.parquet"
ORC = "testdata/orc_tests/wasm_types.zstd.orc"
AVRO = "testdata/avro/space_missions.avro"


def _meter(sql: str):
    session = opteryx.session()
    for _ in session.execute_to_morsels(sql):
        pass
    return session._telemetry


def _read(sql: str) -> int:
    return _meter(sql).read_bytes


def _scalar(sql: str):
    morsel = next(iter(opteryx.session().execute_to_morsels(sql)))
    return morsel.column(morsel.column_names[0]).to_pylist()[0]


def _jsonl(rows: int, pad: int = 20) -> bytes:
    return b"".join(b'{"id": %d, "name": "%s"}\n' % (i, b"x" * pad) for i in range(rows))


def _csv(rows: int) -> bytes:
    return b"id,name\n" + b"".join(b"%d,name-%d\n" % (i, i) for i in range(rows))


@pytest.mark.parametrize("function,raw", [("READ_JSONL", _jsonl(500)), ("READ_CSV", _csv(500))])
@pytest.mark.parametrize("select", ["*", "id", "COUNT(*)"])
def test_text_bills_the_whole_uncompressed_file(tmp_path, function, raw, select):
    extension = function[5:].lower()
    (tmp_path / f"a.{extension}").write_bytes(raw)
    (tmp_path / f"b.{extension}.gz").write_bytes(gzip.compress(raw))

    assert _read(f"SELECT {select} FROM {function}('{tmp_path}/a.{extension}')") == len(raw)
    assert _read(f"SELECT {select} FROM {function}('{tmp_path}/b.{extension}.gz')") == len(raw)


def test_a_glob_of_plain_files_is_exact(tmp_path):
    first, second = _jsonl(10), _jsonl(700, pad=50)
    (tmp_path / "a.jsonl").write_bytes(first)
    (tmp_path / "b.jsonl").write_bytes(second)
    assert _read(f"SELECT id FROM READ_JSONL('{tmp_path}/*.jsonl')") == len(first) + len(second)


def test_plain_and_compressed_files_are_scaled_separately(tmp_path):
    """The compressed file's ratio must not be applied to the plain one, nor the reverse."""
    raw = _jsonl(500)
    (tmp_path / "a.jsonl").write_bytes(raw)
    (tmp_path / "b.jsonl.gz").write_bytes(gzip.compress(raw))
    assert _read(f"SELECT id FROM READ_JSONL('{tmp_path}/*')") == 2 * len(raw)


def test_later_compressed_files_are_scaled_by_the_first(tmp_path):
    first, second = gzip.compress(_jsonl(500)), gzip.compress(_jsonl(3000, pad=5))
    (tmp_path / "a.jsonl.gz").write_bytes(first)
    (tmp_path / "b.jsonl.gz").write_bytes(second)
    expected = len(_jsonl(500)) + len(second) * len(_jsonl(500)) // len(first)
    assert _read(f"SELECT id FROM READ_JSONL('{tmp_path}/*.gz')") == expected


def test_as_variant_is_measured_though_it_samples_no_schema(tmp_path):
    raw = _jsonl(500)
    (tmp_path / "a.jsonl.gz").write_bytes(gzip.compress(raw))
    sql = f"SELECT data FROM READ_JSONL('{tmp_path}/a.jsonl.gz', as_variant => 'data')"
    assert _read(sql) == len(raw)


def test_an_empty_file_reads_nothing(tmp_path):
    (tmp_path / "a.jsonl").write_bytes(b"")
    (tmp_path / "b.jsonl.gz").write_bytes(gzip.compress(b""))
    (tmp_path / "c.jsonl.gz").write_bytes(gzip.compress(_jsonl(50)))
    assert _read(f"SELECT COUNT(*) FROM READ_JSONL('{tmp_path}/a.jsonl')") == 0
    assert _read(f"SELECT COUNT(*) FROM READ_JSONL('{tmp_path}/b.jsonl.gz')") == 0
    assert _read(f"SELECT id FROM READ_JSONL('{tmp_path}/*')") >= len(_jsonl(50))


def test_the_bill_follows_the_bytes_read_above_the_minimum(tmp_path):
    raw = _jsonl(100_000, pad=120)
    assert len(raw) > MINIMUM_BILLED_BYTES
    (tmp_path / "a.jsonl.gz").write_bytes(gzip.compress(raw, 1))
    telemetry = _meter(f"SELECT COUNT(*) FROM READ_JSONL('{tmp_path}/a.jsonl.gz')")
    assert telemetry.read_bytes == telemetry.billing_bytes == len(raw)

    (tmp_path / "small.jsonl").write_bytes(_jsonl(1))
    small = _meter(f"SELECT COUNT(*) FROM READ_JSONL('{tmp_path}/small.jsonl')")
    assert small.billing_bytes == MINIMUM_BILLED_BYTES


@pytest.mark.parametrize(
    "select,where,expected",
    [
        ("id", "", 9 * 8),
        ("id, mass", "", 9 * 16),
        ("id", " WHERE mass > 0", 9 * 16),
        ("id AS renamed", "", 9 * 8),
        ("COUNT(*)", "", 0),
    ],
)
def test_parquet_bills_dense_bytes_of_the_referenced_columns(select, where, expected):
    assert _read(f"SELECT {select} FROM READ_PARQUET('{PARQUET}'){where}") == expected


def test_parquet_counts_every_file_of_a_glob(tmp_path):
    data = open(PARQUET, "rb").read()
    for name in ("a", "b", "c"):
        (tmp_path / f"{name}.parquet").write_bytes(data)
    assert _read(f"SELECT id FROM READ_PARQUET('{tmp_path}/*.parquet')") == 3 * 9 * 8
    one = _read(f"SELECT name FROM READ_PARQUET('{PARQUET}')")
    assert one > 0
    assert _read(f"SELECT name FROM READ_PARQUET('{tmp_path}/*.parquet')") == 3 * one


def test_orc_reads_strings_from_the_footer():
    from rugo.rugo_native import read_orc_metadata

    metadata = read_orc_metadata(open(ORC, "rb").read())
    strings = {c["name"]: c["value_bytes"] for c in metadata["columns"] if c["value_bytes"]}
    assert strings
    assert _read(f"SELECT id FROM READ_ORC('{ORC}')") == metadata["num_rows"] * 8
    for name, size in strings.items():
        column = f'"{name}"'
        assert _read(f"SELECT {column} FROM READ_ORC('{ORC}')") == size
        assert size == _scalar(f"SELECT SUM(OCTET_LENGTH({column})) FROM READ_ORC('{ORC}')")


def _write(function: str, sql: str) -> bytes:
    from rugo.avro import write_avro
    from rugo.rugo_native import write_vortex

    writer = {"READ_AVRO": write_avro, "READ_VORTEX": write_vortex}[function]
    morsels = list(opteryx.session().execute_to_morsels(sql))
    assert len(morsels) == 1
    return writer(morsels[0])


SAMPLED = pytest.mark.parametrize("function", ["READ_AVRO", "READ_VORTEX"])


@SAMPLED
def test_sampled_formats_bill_strings_at_their_real_size(tmp_path, function):
    extension = function[5:].lower()
    data = _write(function, "SELECT id, name, CASE WHEN id > 4 THEN name END AS gaps FROM $planets")
    for name in ("a", "b"):
        (tmp_path / f"{name}.{extension}").write_bytes(data)
    one, both = f"{function}('{tmp_path}/a.{extension}')", f"{function}('{tmp_path}/*.{extension}')"
    for column in ("name", "gaps"):
        actual = _scalar(f"SELECT SUM(OCTET_LENGTH({column})) FROM {one}")
        assert _read(f"SELECT {column} FROM {one}") == actual > 0
        assert _read(f"SELECT {column} FROM {both}") == 2 * actual
    ids = _read(f"SELECT id FROM {one}")
    assert ids > 0
    assert _read(f"SELECT id FROM {one} WHERE name = 'Mars'") == ids + _read(f"SELECT name FROM {one}")


@SAMPLED
def test_a_sample_is_scaled_to_every_row(tmp_path, function):
    from draken.draken_native import DrakenType
    from draken.interop.vector_sequence import vector_from_sequence
    from draken.morsels.morsel import Morsel
    from rugo.avro import write_avro
    from rugo.rugo_native import write_vortex

    rows = 200_000  # past the 65,536-row sample
    values = [b"%010d" % i for i in range(rows)]
    morsel = Morsel.from_vectors(["v"], [vector_from_sequence(values, DrakenType.VARCHAR)])
    extension = function[5:].lower()
    path = tmp_path / f"a.{extension}"
    path.write_bytes({"READ_AVRO": write_avro, "READ_VORTEX": write_vortex}[function](morsel))
    assert _read(f"SELECT v FROM {function}('{path}')") == rows * 10


def test_avro_sample_file():
    rows = _scalar(f"SELECT COUNT(*) FROM READ_AVRO('{AVRO}')")
    assert _read(f"SELECT Price FROM READ_AVRO('{AVRO}')") == rows * 8
    company = _scalar(f"SELECT SUM(OCTET_LENGTH(Company)) FROM READ_AVRO('{AVRO}')")
    assert _read(f"SELECT Company FROM READ_AVRO('{AVRO}')") == company > 0


def test_avro_array_bills_its_elements(tmp_path):
    fastavro = pytest.importorskip("fastavro")
    schema = {"type": "record", "name": "r", "fields": [
        {"name": "tags", "type": {"type": "array", "items": "string"}},
        {"name": "nums", "type": {"type": "array", "items": "long"}},
    ]}
    with open(tmp_path / "a.avro", "wb") as f:
        fastavro.writer(f, schema, [{"tags": ["ab", "cde"], "nums": [1, 2, 3]}] * 10)
    assert _read(f"SELECT tags FROM READ_AVRO('{tmp_path}/a.avro')") == 50
    assert _read(f"SELECT nums FROM READ_AVRO('{tmp_path}/a.avro')") == 240


def test_orc_arrays_and_nested_columns_are_sampled(tmp_path):
    pa = pytest.importorskip("pyarrow")
    from pyarrow import orc

    rows = 100_000  # past the 65,536-row sample
    table = pa.table({
        "tags": pa.array([["ab", "cde"]] * rows, pa.list_(pa.string())),
        "nums": pa.array([[1, 2, 3]] * rows, pa.list_(pa.int64())),
        "who": pa.array([{"name": "abc", "age": 42}] * rows),
        "few": pa.array(([["ab"]] + [None] * 9) * (rows // 10), pa.list_(pa.string())),
    })
    orc.write_table(table, str(tmp_path / "a.orc"))
    source = f"READ_ORC('{tmp_path}/a.orc')"
    assert _read(f"SELECT tags FROM {source}") == rows * 5
    assert _read(f"SELECT nums FROM {source}") == rows * 24
    who = _scalar(f"SELECT SUM(OCTET_LENGTH(who)) FROM {source}")
    assert _read(f"SELECT who FROM {source}") == who > 0
    assert _read(f"SELECT few FROM {source}") == pytest.approx(rows / 10 * 2, rel=0.001)


def test_a_generator_still_reads_nothing():
    assert _read("SELECT * FROM GENERATE_SERIES(1, 1000) AS g") == 0


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
