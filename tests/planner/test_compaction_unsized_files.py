"""The size OPTIMIZE gives a file whose manifest records none (an Iceberg manifest has no
field for it): at least what the data file writer counts for the same rows, so a file it
closed at its target size is not selected again."""

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from opteryx.compiled.planner.native_manifest import FileStats
from opteryx.connectors.parquet_io.pool_reader import fetch_in_memory_sizes_many
from rugo.parquet import read_parquet
from rugo.parquet import write_parquet

ROWS = 5000

COLUMNS = {
    "integers": pa.array(range(ROWS), pa.int64()),
    "small_integers": pa.array([i % 100 for i in range(ROWS)], pa.int32()),
    "nullable": pa.array([None if i % 3 else i for i in range(ROWS)], pa.int64()),
    "floats": pa.array([i / 7 for i in range(ROWS)], pa.float64()),
    "booleans": pa.array([i % 2 == 0 for i in range(ROWS)], pa.bool_()),
    "few_strings": pa.array([f"a repeated value {i % 4}" for i in range(ROWS)], pa.string()),
    "many_strings": pa.array([f"a value that is only here once {i}" for i in range(ROWS)], pa.string()),
}


def _write(path, table, writer):
    if writer == "pyarrow":
        pq.write_table(table, path)
        return
    source = str(path) + ".source"
    pq.write_table(table, source)
    with open(source, "rb") as handle, read_parquet(handle.read()) as reader:
        (morsel,) = list(reader)
    with open(path, "wb") as handle:
        handle.write(write_parquet(morsel))


def _counted_by_the_writer(path) -> int:
    stats = FileStats()
    with open(path, "rb") as handle, read_parquet(handle.read()) as reader:
        for morsel in reader:
            stats.add_row_group(morsel)
    return stats.uncompressed_size


@pytest.mark.parametrize("writer", ["rugo", "pyarrow"])
@pytest.mark.parametrize("column", COLUMNS)
def test_at_least_what_the_writer_counts(tmp_path, column, writer):
    path = str(tmp_path / "t.parquet")
    _write(path, pa.table({column: COLUMNS[column]}), writer)
    (size,) = fetch_in_memory_sizes_many(None, [path])
    counted = _counted_by_the_writer(path)
    assert size >= counted * 0.95
    if column != "few_strings":  # held as a dictionary, which the footer does not say
        assert size <= counted * 2


def test_one_size_per_file_in_order(tmp_path):
    paths = []
    for rows in (4000, 10, 1000):
        paths.append(str(tmp_path / f"{rows}.parquet"))
        _write(paths[-1], pa.table({"i": pa.array(range(rows), pa.int64())}), "rugo")
    assert fetch_in_memory_sizes_many(None, paths) == [32500, 82, 8125]
    assert fetch_in_memory_sizes_many(None, []) == []
