"""Session.query_to_parquet: the engine writes the result as parquet and its
manifest natively (src/cpp/engine/native_parquet_chunk_sink.hpp); the caller
only forwards the chunks. The written rows are read back with rugo and checked
against execute_to_morsels of the same query."""

import os
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import pytest

import opteryx
from opteryx.compiled.planner.native_manifest import FileStats
from opteryx.compiled.planner.native_manifest import decode_manifest_parquet
from opteryx.exceptions import ParameterError
from opteryx.exceptions import UnsupportedSyntaxError
from opteryx.models.result_write import Chunk
from opteryx.models.result_write import Done
from opteryx.models.result_write import FileEnd
from opteryx.models.result_write import FileStart
from rugo.parquet import read_parquet


def _write(sql, template="out/part-{file_id:04d}.parquet", **sizes):
    """Every event, the files' bytes by path, and Done."""
    events = list(opteryx.session().query_to_parquet(sql, template, **sizes))
    files = {}
    paths = {}
    for event in events:
        if isinstance(event, FileStart):
            paths[event.file_id] = event.path
            files[event.path] = bytearray()
        elif isinstance(event, Chunk):
            files[paths[event.file_id]].extend(event.data)
    assert isinstance(events[-1], Done)
    return events, {path: bytes(data) for path, data in files.items()}, events[-1]


def _rows(data):
    with read_parquet(data) as reader:
        return [tuple(row) for morsel in reader for row in morsel]


def _expected(sql):
    return [tuple(row) for morsel in opteryx.session().execute_to_morsels(sql) for row in morsel]


def _manifest(done):
    columns = tuple(name for name, _ in done.schema)
    physical = tuple(column_type.physical for _, column_type in done.schema)
    return decode_manifest_parquet(bytes(done.manifest), columns, physical, {}, True, True)


QUERIES = [
    "SELECT * FROM $planets",
    "SELECT * FROM testdata.satellites",
    # one writer per worker, many workers: files interleave on the stream
    "SELECT * FROM testdata.flat.many_row_groups",
    "SELECT name, missions, birth_date FROM testdata.astronauts",
    "SELECT id, name, CAST(id AS FLOAT64) / 3 AS third, id > 4 AS big FROM $planets",
]


@pytest.mark.parametrize("sql", QUERIES)
def test_rows_round_trip(sql):
    """Small row groups, chunks and files: rows straddle row groups, row groups
    straddle chunks, and files roll."""
    _, files, done = _write(sql, row_group_rows=7, chunk_bytes=512, file_bytes=2048)
    written = [row for end in done.files for row in _rows(files[end.path])]
    # by repr: a NaN equals itself only as text
    assert sorted(map(repr, written)) == sorted(map(repr, _expected(sql)))
    assert done.rows == len(written)


def test_order_by_holds_across_files():
    """ORDER BY runs one writer: the manifest's file order is the result's order."""
    sql = "SELECT * FROM testdata.satellites ORDER BY name DESC"
    _, files, done = _write(sql, row_group_rows=5, chunk_bytes=256, file_bytes=1024)
    assert len(done.files) > 1
    written = [row for end in done.files for row in _rows(files[end.path])]
    assert list(map(repr, written)) == list(map(repr, _expected(sql)))


def test_events_and_chunk_sizes():
    events, files, done = _write("SELECT * FROM testdata.satellites", row_group_rows=11,
                                 chunk_bytes=300, file_bytes=1500)
    started, ended = set(), set()
    for event in events[:-1]:
        if isinstance(event, FileStart):
            assert event.file_id not in started
            started.add(event.file_id)
        elif isinstance(event, Chunk):
            assert event.file_id in started and event.file_id not in ended
        else:
            assert isinstance(event, FileEnd) and event.file_id in started
            ended.add(event.file_id)
    assert started == ended == {end.file_id for end in done.files}
    for file_id in started:
        sizes = [len(e.data) for e in events if isinstance(e, Chunk) and e.file_id == file_id]
        assert all(size == 300 for size in sizes[:-1]) and 0 < sizes[-1] <= 300
    for end in done.files:
        assert end.path == f"out/part-{end.file_id:04d}.parquet"
        assert end.bytes == len(files[end.path])
        assert end.rows == len(_rows(files[end.path]))
        with read_parquet(files[end.path]) as reader:
            assert end.row_groups == sum(1 for _ in reader)
        # 11-row row groups; only a worker's last one is short
        assert end.row_groups == -(-end.rows // 11)


@pytest.mark.parametrize("sql", ["SELECT * FROM testdata.satellites", "SELECT * FROM testdata.flat.many_row_groups"])
def test_manifest_lists_the_files(sql):
    _, files, done = _write(sql, row_group_rows=1300, file_bytes=20000)
    manifest = _manifest(done)
    assert manifest.file_paths() == [end.path for end in done.files]
    assert manifest.record_counts() == [end.rows for end in done.files]
    assert manifest.file_sizes() == [end.bytes for end in done.files]
    assert manifest.row_group_counts() == [end.row_groups for end in done.files]
    assert manifest.uncompressed_sizes() == [end.uncompressed_bytes for end in done.files]
    # the native encoder writes what the manifest's own encoder writes
    assert manifest.to_parquet() == bytes(done.manifest)


def test_manifest_statistics_match_file_stats():
    """Each file's exact statistics (null counts, bounds) are FileStats' over the
    file's own rows."""
    _, files, done = _write("SELECT * FROM testdata.astronauts", row_group_rows=50,
                            file_bytes=20000)
    manifest = _manifest(done)
    for row, end in enumerate(done.files):
        stats = FileStats()
        with read_parquet(files[end.path]) as reader:
            for morsel in reader:
                stats.add_row_group(morsel)
        one = stats.file_row(end.path, "PARQUET", end.rows, end.bytes, end.row_groups,
                             stats.uncompressed_size)
        for position in range(len(done.schema)):
            assert manifest.subset([row]).total_null_count(position) == one.total_null_count(position)
            assert manifest.subset([row]).extremes(position) == one.extremes(position)


def test_zero_rows_has_a_manifest_and_no_files():
    events, files, done = _write("SELECT * FROM $planets WHERE id > 100")
    assert events == [done]
    assert files == {} and done.files == [] and done.rows == 0
    session = opteryx.session()
    list(session.execute_to_morsels("SELECT * FROM $planets WHERE id > 100"))
    assert [name for name, _ in done.schema] == session.column_names
    assert len(_manifest(done)) == 0


def test_abandoned_stream_stops_cleanly():
    stream = opteryx.session().query_to_parquet(
        "SELECT * FROM testdata.satellites", "x/{file_id}.parquet", row_group_rows=3, chunk_bytes=64
    )
    assert isinstance(next(stream), FileStart)
    stream.close()


def test_engine_error_raises():
    with pytest.raises(Exception, match="(?i)cast|convert|integer"):
        list(opteryx.session().query_to_parquet(
            "SELECT CAST(name AS INTEGER) FROM $planets", "x/{file_id}.parquet"))


@pytest.mark.parametrize(
    "template",
    ["x/part.parquet", "x/{file_id}-{file_id}.parquet", "x/{part}.parquet", "x/{file_id:4d}.parquet",
     "x/{file_id!r}.parquet"],
)
def test_bad_path_template(template):
    with pytest.raises(ParameterError):
        opteryx.session().query_to_parquet("SELECT * FROM $planets", template)


def test_path_template_literals():
    _, files, done = _write("SELECT * FROM $planets", "gs://b/{{job}}/p{file_id:03d}.parquet")
    assert list(files) == ["gs://b/{job}/p000.parquet"]


def test_not_a_query():
    with pytest.raises(UnsupportedSyntaxError):
        list(opteryx.session().query_to_parquet("EXPLAIN SELECT * FROM $planets", "x/{file_id}.parquet"))
    with pytest.raises(UnsupportedSyntaxError):
        list(opteryx.session().query_to_parquet("SELECT 1; SELECT 2", "x/{file_id}.parquet"))


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
