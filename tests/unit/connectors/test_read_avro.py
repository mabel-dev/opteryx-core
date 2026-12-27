# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""READ_AVRO executes only as the native Source (NativeAvroScanSource).

The binder reads the FIRST file's header for the relation schema; every file is then
read with that schema as its reader schema, so files whose schemas evolved resolve
onto it (docs/AVRO_READER_DESIGN.md §19.3) and one that cannot fails the query
mid-execution naming the file. Morsel order across files is not guaranteed, so every
assertion here is order-free.

Oracles: READ_PARQUET over the parquet file the Avro sample was built from
(dev/generate_avro_sample.py), and the values fastavro was given to write.
"""

import datetime
import decimal
import http.server
import os
import re
import sys
import threading
from functools import partial

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import fastavro

import opteryx
from opteryx.exceptions import DatasetReadError
from opteryx.exceptions import InvalidFunctionParameterError
from opteryx.exceptions import NotSupportedError

pytestmark = pytest.mark.usefixtures("allow_local_reads")

SAMPLE = "testdata/avro/space_missions.avro"
PARQUET = "testdata/missions/space_missions.parquet"
UTC = datetime.timezone.utc


def _rows(sql, source="NativeAvroScanSource"):
    session = opteryx.session()
    rows = []
    for morsel in session.execute_to_morsels(sql):
        columns = [morsel.column(name).to_pylist() for name in morsel.column_names]
        rows.extend(zip(*columns))
    if source is not None:
        assert source in set(session.telemetry["scan_sources"].values())
    return sorted(rows, key=repr)


def _write(path, schema, records, codec="null", sync_interval=16000):
    with open(path, "wb") as f:
        fastavro.writer(f, schema, records, codec=codec, sync_interval=sync_interval)
    return path


def _record(fields, name="r"):
    return {"type": "record", "name": name, "fields": fields}


# ── the sample against its parquet source ──

def test_sample_matches_its_parquet_source():
    avro = _rows(
        f"SELECT Company, Location, Price, Lauched_at, Rocket->>'Name', Rocket->>'Status', "
        f"Mission, Mission_Status FROM READ_AVRO('{SAMPLE}')"
    )
    parquet = _rows(
        f"SELECT Company, Location, Price, Lauched_at, Rocket, Rocket_Status, Mission, "
        f"Mission_Status FROM READ_PARQUET('{PARQUET}')",
        source=None,
    )
    assert len(avro) == 4630
    assert avro == parquet


def test_aggregates_match_parquet():
    sql = "SELECT Company, COUNT(*), MIN(Lauched_at), MAX(Price) FROM {} GROUP BY Company"
    assert _rows(sql.format(f"READ_AVRO('{SAMPLE}')")) == _rows(
        sql.format(f"READ_PARQUET('{PARQUET}')"), source=None
    )


def test_count_star_reads_no_column():
    assert _rows(f"SELECT COUNT(*) FROM READ_AVRO('{SAMPLE}')") == [(4630,)]


def test_where_and_alias():
    assert _rows(
        f"SELECT m.Mission FROM READ_AVRO('{SAMPLE}') AS m WHERE m.Price > 400"
    ) == _rows(f"SELECT Mission FROM READ_PARQUET('{PARQUET}') WHERE Price > 400", source=None)


# ── types, codecs, batches ──

TYPES = _record([
    {"name": "i", "type": "int"},
    {"name": "l", "type": ["null", "long"]},
    {"name": "f", "type": "float"},
    {"name": "d", "type": "double"},
    {"name": "b", "type": "boolean"},
    {"name": "s", "type": ["string", "null"]},
    {"name": "by", "type": "bytes"},
    {"name": "e", "type": {"type": "enum", "name": "E", "symbols": ["red", "green"]}},
    {"name": "dt", "type": {"type": "int", "logicalType": "date"}},
    {"name": "ts", "type": {"type": "long", "logicalType": "timestamp-millis"}},
    {"name": "dec", "type": {"type": "bytes", "logicalType": "decimal", "precision": 12, "scale": 2}},
    {"name": "tags", "type": {"type": "array", "items": "string"}},
    {"name": "nested", "type": ["null", _record([{"name": "x", "type": "long"}], "N")]},
])


def _typed_records(n):
    base = datetime.datetime(2020, 1, 1, tzinfo=UTC)
    return [{
        "i": i, "l": None if i % 3 == 0 else i * 10, "f": i / 4, "d": i / 3, "b": i % 2 == 0,
        "s": None if i % 5 == 0 else "s" * (i % 20), "by": bytes([i % 256]),
        "e": ["red", "green"][i % 2], "dt": datetime.date(2020, 1, 1) + datetime.timedelta(days=i % 400),
        "ts": base + datetime.timedelta(milliseconds=i), "dec": decimal.Decimal(i).scaleb(-2),
        "tags": ["t"] * (i % 3), "nested": None if i % 4 == 0 else {"x": i},
    } for i in range(n)]


@pytest.mark.parametrize("codec", ["null", "deflate", "snappy", "zstandard"])
def test_every_type_and_codec(tmp_path, codec):
    recs = _typed_records(70_000)  # more than one 65,536-row batch
    _write(tmp_path / "t.avro", TYPES, recs, codec=codec)
    got = _rows(f"SELECT i, l, f, d, b, s, by, e, dt, ts, dec, tags, nested->>'x' FROM READ_AVRO('{tmp_path}/t.avro')")
    want = sorted(
        [(r["i"], r["l"], r["f"], r["d"], r["b"], r["s"], r["by"], r["e"], r["dt"], r["ts"], r["dec"],
          r["tags"], None if r["nested"] is None else str(r["nested"]["x"])) for r in recs],
        key=repr,
    )
    assert got == want


def test_one_file_many_batches_across_the_pool(tmp_path):
    # One file of many batches: the Source's unit of work is a batch, so the whole
    # decode pool works on it; every row arrives exactly once.
    recs = [{"id": i, "s": f"v{i % 1000}"} for i in range(400_000)]
    _write(tmp_path / "big.avro", _record([{"name": "id", "type": "long"}, {"name": "s", "type": "string"}]),
           recs, codec="deflate", sync_interval=200_000)
    assert _rows(f"SELECT COUNT(*), SUM(id), COUNT(DISTINCT s) FROM READ_AVRO('{tmp_path}/big.avro')") == [
        (400_000, sum(range(400_000)), 1000)
    ]
    assert _rows(f"SELECT id FROM READ_AVRO('{tmp_path}/big.avro') WHERE id % 99_991 = 0") == sorted(
        [(i,) for i in range(0, 400_000, 99_991)], key=repr
    )


# ── a WHERE directly over READ_AVRO runs inside the scan, in two passes ──
#
# The scan decodes the predicate's columns for every record, evaluates the WHERE
# itself and decodes the other columns only for the survivors (docs §26). Every
# shape the two passes can take is checked against the records fastavro was given.

def _project(r):
    return (r["i"], r["l"], r["s"], r["tags"], None if r["nested"] is None else str(r["nested"]["x"]),
            r["dec"], r["ts"])


@pytest.mark.parametrize("codec", ["null", "deflate", "snappy", "zstandard"])
def test_where_decodes_the_rest_for_survivors_only(tmp_path, codec):
    recs = _typed_records(70_000)  # more than one batch
    _write(tmp_path / "t.avro", TYPES, recs, codec=codec)
    got = _rows(
        f"SELECT i, l, s, tags, nested->>'x', dec, ts FROM READ_AVRO('{tmp_path}/t.avro') "
        "WHERE i % 7 = 0 AND s IS NOT NULL AND b = TRUE"
    )
    want = sorted([_project(r) for r in recs if r["i"] % 7 == 0 and r["s"] is not None and r["b"]], key=repr)
    assert len(want) > 1000
    assert got == want


def _avro_modes(session):
    rows = [op for op in session.telemetry["operations"].values() if "avro_two_pass_batches" in op]
    assert len(rows) == 1
    return rows[0]["avro_two_pass_batches"], rows[0]["avro_single_pass_batches"]


def test_where_picks_two_pass_or_single_pass_per_batch(tmp_path):
    # ~35 batches, more than the decode pool: the first batches are single-pass until one
    # reports; then a selective predicate (survivors in few blocks) turns two-pass and a
    # weak one stays single-pass. Every batch gives the same rows either way.
    n = 34 * 65_536
    schema = _record([{"name": "id", "type": "long"}, {"name": "s", "type": "string"},
                      {"name": "pad", "type": "string"}])
    _write(tmp_path / "m.avro", schema, ({"id": i, "s": f"v{i % 97}", "pad": "x" * (i % 13)} for i in range(n)),
           codec="deflate", sync_interval=64_000)
    source = f"READ_AVRO('{tmp_path}/m.avro')"

    session = opteryx.session()
    got = sorted(
        row for morsel in session.execute_to_morsels(f"SELECT id, s, pad FROM {source} WHERE id % 500_000 = 7")
        for row in zip(*(morsel.column(c).to_pylist() for c in morsel.column_names))
    )
    assert got == [(i, f"v{i % 97}", "x" * (i % 13)) for i in range(7, n, 500_000)]
    two, single = _avro_modes(session)
    assert two > 0 and single > 0
    batches = two + single

    session = opteryx.session()
    count = sum(m.num_rows for m in session.execute_to_morsels(f"SELECT id, pad FROM {source} WHERE s <> 'v3'"))
    assert count == sum(1 for i in range(n) if i % 97 != 3)
    assert _avro_modes(session) == (0, batches)


def test_where_on_a_column_that_is_not_selected(tmp_path):
    recs = _typed_records(5_000)
    _write(tmp_path / "t.avro", TYPES, recs, codec="deflate")
    got = _rows(f"SELECT l, e FROM READ_AVRO('{tmp_path}/t.avro') WHERE dt >= '2020-06-01'::DATE AND i % 13 = 0")
    want = sorted(
        [(r["l"], r["e"]) for r in recs if r["dt"] >= datetime.date(2020, 6, 1) and r["i"] % 13 == 0],
        key=repr,
    )
    assert want
    assert got == want


def test_where_whose_columns_are_the_whole_projection(tmp_path):
    # Pass 2 has nothing to decode.
    recs = _typed_records(5_000)
    _write(tmp_path / "t.avro", TYPES, recs)
    got = _rows(f"SELECT i, s FROM READ_AVRO('{tmp_path}/t.avro') WHERE s LIKE 'sss%' AND i > 100")
    assert got == sorted([(r["i"], r["s"]) for r in recs if r["s"] and r["s"].startswith("sss") and r["i"] > 100],
                         key=repr)


def test_where_that_keeps_nothing(tmp_path):
    recs = _typed_records(70_000)
    _write(tmp_path / "t.avro", TYPES, recs, codec="deflate")
    assert _rows(f"SELECT i, s, tags FROM READ_AVRO('{tmp_path}/t.avro') WHERE i < 0") == []
    assert _rows(f"SELECT COUNT(*) FROM READ_AVRO('{tmp_path}/t.avro') WHERE i < 0") == [(0,)]


def test_where_over_a_glob_of_evolved_files(tmp_path):
    first = _record([{"name": "id", "type": "long"}, {"name": "s", "type": "string"}])
    later = _record([{"name": "s", "type": "string"}, {"name": "id", "type": "int"},
                     {"name": "extra", "type": "double"}])
    _write(tmp_path / "a.avro", first, [{"id": i, "s": f"a{i}"} for i in range(1000)])
    _write(tmp_path / "b.avro", later, [{"id": i, "s": f"b{i}", "extra": 0.5} for i in range(1000)])
    got = _rows(f"SELECT s FROM READ_AVRO('{tmp_path}/*.avro') WHERE id % 250 = 0")
    assert got == sorted([(f"{p}{i}",) for p in "ab" for i in range(0, 1000, 250)], key=repr)


def test_a_data_error_in_the_where_is_raised_as_the_filter_raises_it(tmp_path):
    from opteryx.exceptions import DataError

    _write(tmp_path / "t.avro", _record([{"name": "s", "type": "string"}, {"name": "n", "type": "long"}]),
           [{"s": "12", "n": 1}, {"s": "not a number", "n": 2}])
    with pytest.raises(DataError):
        _rows(f"SELECT n FROM READ_AVRO('{tmp_path}/t.avro') WHERE CAST(s AS INT64) > 0")


def test_empty_file_has_a_schema_and_no_rows(tmp_path):
    _write(tmp_path / "e.avro", TYPES, [])
    assert _rows(f"SELECT i, s FROM READ_AVRO('{tmp_path}/e.avro')") == []
    assert _rows(f"SELECT COUNT(*) FROM READ_AVRO('{tmp_path}/e.avro')") == [(0,)]


# ── a glob: the first file's schema, every file resolved onto it ──

def test_uuid_columns_are_uuid_typed(tmp_path):
    import uuid

    ids = [uuid.UUID("6b8c5d4e-0000-4000-8000-000000000001"), uuid.UUID("ffffffff-0000-4000-8000-000000000002")]
    path = _write(str(tmp_path / "ids.avro"), _record([
        {"name": "s", "type": {"type": "string", "logicalType": "uuid"}},
        {"name": "f", "type": {"type": "fixed", "name": "U16", "size": 16, "logicalType": "uuid"}},
    ]), [{"s": str(u), "f": u.bytes} for u in ids])
    assert _rows(f"SELECT s, f FROM READ_AVRO('{path}')") == sorted([(u, u) for u in ids], key=repr)
    assert _rows(f"SELECT COUNT(*) FROM READ_AVRO('{path}') WHERE s = f AND s > '{ids[0]}'") == [(1,)]


def test_non_record_file_is_one_value_column(tmp_path):
    path = _write(str(tmp_path / "bare.avro"), "string", ["a", "b", "b"])
    assert _rows(f"SELECT value, COUNT(*) FROM READ_AVRO('{path}') GROUP BY value") == [("a", 1), ("b", 2)]


def test_glob_resolves_evolved_files_onto_the_first(tmp_path):
    first = _record([
        {"name": "id", "type": "long"},
        {"name": "name", "type": ["null", "string"]},
        {"name": "added_at", "type": ["null", {"type": "long", "logicalType": "timestamp-micros"}]},
        {"name": "price", "type": ["null", {"type": "bytes", "logicalType": "decimal", "precision": 9, "scale": 2}]},
    ])
    _write(tmp_path / "a.avro", first, [
        {"id": 1, "name": "one", "added_at": datetime.datetime(2026, 1, 1, tzinfo=UTC), "price": decimal.Decimal("1.50")},
    ])
    # b: id written as int (promotes to long), an extra field (dropped), fields reordered
    _write(tmp_path / "b.avro", _record([
        {"name": "extra", "type": "string"},
        {"name": "name", "type": ["null", "string"]},
        {"name": "id", "type": "int"},
    ]), [{"extra": "x", "name": "two", "id": 2}])
    # c: lacks name, added_at and price — NULL, including the TIMESTAMP and DECIMAL
    # constants the engine builds natively with their logical types (docs §19.4).
    _write(tmp_path / "c.avro", _record([{"name": "id", "type": "long"}]), [{"id": 3}, {"id": 4}])
    rows = _rows(f"SELECT id, name, added_at, price FROM READ_AVRO('{tmp_path}/*.avro')")
    assert rows == sorted([
        (1, "one", datetime.datetime(2026, 1, 1, tzinfo=UTC), decimal.Decimal("1.50")),
        (2, "two", None, None),
        (3, None, None, None),
        (4, None, None, None),
    ], key=repr)


def test_glob_file_that_cannot_resolve_fails_naming_it(tmp_path, caplog):
    # A native scan read error is redacted for the user; the file and cause are logged.
    _write(tmp_path / "a.avro", _record([{"name": "id", "type": "long"}]), [{"id": 1}])
    _write(tmp_path / "b.avro", _record([{"name": "id", "type": "string"}]), [{"id": "x"}])
    with pytest.raises(DatasetReadError, match=r"the read did not complete\. The cause has been logged"):
        _rows(f"SELECT id FROM READ_AVRO('{tmp_path}/*.avro')")
    assert re.search(r"b\.avro.*the file's string cannot be read as long", caplog.text)


def test_corrupt_file_fails_naming_it(tmp_path, caplog):
    schema = _record([{"name": "id", "type": "long"}])
    _write(tmp_path / "a.avro", schema, [{"id": 1}])
    path = _write(tmp_path / "b.avro", schema, [{"id": i} for i in range(100)])
    data = bytearray(path.read_bytes())
    data[-1] ^= 0xFF  # the trailing sync marker
    path.write_bytes(bytes(data))
    # Planning frames the first file's blocks to count its rows, so it finds the fault itself.
    with pytest.raises(DatasetReadError, match=r"b\.avro.*could not be read.*sync marker"):
        _rows(f"SELECT id FROM READ_AVRO('{path}')")
    # Any later file is first read by the scan.
    with pytest.raises(DatasetReadError, match=r"the read did not complete\. The cause has been logged"):
        _rows(f"SELECT id FROM READ_AVRO('{tmp_path}/*.avro')")
    assert re.search(r"b\.avro.*sync marker", caplog.text)


def test_unreadable_header_fails_at_bind(tmp_path):
    path = tmp_path / "x.avro"
    path.write_bytes(b"not avro at all")
    with pytest.raises(DatasetReadError, match="could not be read"):
        _rows(f"SELECT * FROM READ_AVRO('{path}')")


def test_glob_with_no_match():
    from opteryx.exceptions import DatasetNotFoundError

    with pytest.raises(DatasetNotFoundError):
        _rows("SELECT * FROM READ_AVRO('testdata/avro/nothing_*.avro')")


# ── arguments and options ──

@pytest.mark.parametrize("sql, error, match", [
    ("SELECT * FROM READ_AVRO(1)", InvalidFunctionParameterError, "single string literal path"),
    (f"SELECT * FROM READ_AVRO('{SAMPLE}', ignore_errors => true)", InvalidFunctionParameterError,
     "unrecognized option 'ignore_errors'"),
    (f"SELECT * FROM READ_AVRO('{SAMPLE}', credentials => 'a.b')", InvalidFunctionParameterError,
     "applies to gs:// and s3:// paths only"),
    ("SELECT * FROM READ_AVRO('gcs://bucket/f.avro')", InvalidFunctionParameterError, "'gcs://' is not a supported scheme"),
    (f"SELECT * FROM READ_AVRO('file://{SAMPLE}')", InvalidFunctionParameterError, "'file://' is not a supported scheme"),
    (f"SELECT * FROM READ_AVRO('{SAMPLE}') AS t(a, b)", NotSupportedError, r"AS alias\(\.\.\.\) is not supported"),
])
def test_argument_refusals(sql, error, match):
    with pytest.raises(error, match=match):
        _rows(sql)


def test_explain_names_the_reader():
    session = opteryx.session()
    lines = []
    for morsel in session.execute_to_morsels(f"EXPLAIN SELECT Company FROM READ_AVRO('{SAMPLE}')"):
        for name in morsel.column_names:
            lines.extend(str(v) for v in morsel.column(name).to_pylist())
    assert any("READ_AVRO" in line or "AVRO" in line.upper() for line in lines)


# ── remote: http(s) is fetched whole by the native Source, with no credentials ──

@pytest.fixture
def http_dir(tmp_path):
    """A local HTTP server over `tmp_path` — the native Source GETs from it."""
    handler = partial(http.server.SimpleHTTPRequestHandler, directory=str(tmp_path))
    handler.log_message = lambda *args, **kwargs: None
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield tmp_path, f"http://127.0.0.1:{server.server_address[1]}"
    finally:
        server.shutdown()
        server.server_close()


def test_http_file_is_read_natively(http_dir):
    directory, base = http_dir
    _write(directory / "a.avro", _record([{"name": "id", "type": "long"}, {"name": "s", "type": "string"}]),
           [{"id": 1, "s": "x"}, {"id": 2, "s": "y"}], codec="deflate")
    assert _rows(f"SELECT id, s FROM READ_AVRO('{base}/a.avro')") == [(1, "x"), (2, "y")]
    assert _rows(f"SELECT COUNT(*) FROM READ_AVRO('{base}/a.avro')") == [(2,)]


def test_http_missing_file_fails_loud(http_dir):
    _, base = http_dir
    with pytest.raises(DatasetReadError):
        _rows(f"SELECT * FROM READ_AVRO('{base}/missing.avro')")


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
