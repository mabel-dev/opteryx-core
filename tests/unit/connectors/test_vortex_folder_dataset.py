# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""A folder of .vortex files is a dataset: `SELECT ... FROM '<folder>'`
(docs/VORTEX_FORMAT_PROPOSAL.md §9.8).

The relation is the FIRST file's schema, every file is read by name by the native source
(NativeVortexScanSource), and a predicate the optimizer pushes into the scan is applied there.
The files are written by vortex-data, the reference writer (test-only, pinned in
tests/requirements.txt). Each query's answer is checked against the same query over a Parquet
folder holding the same rows - the engine's own answer on its canonical format.
"""

import datetime
import os
import random
import sys
import time

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

os.environ["TZ"] = "UTC"
time.tzset()

import pyarrow as pa
import pyarrow.parquet as pq
import vortex as vx

import opteryx
from opteryx.exceptions import DataError
from opteryx.exceptions import NotSupportedError
from opteryx.models.dataset_format import MixedFormatDatasetError

ROWS = 30_000


def _table(seed=3, rows=ROWS, offset=0):
    rng = random.Random(seed)
    words = ["alpha", "beta", "gamma", "delta"]
    return pa.table({
        "id": pa.array(range(offset, offset + rows), pa.int64()),
        "small": pa.array([rng.randrange(0, 100) for _ in range(rows)], pa.int32()),
        "u": pa.array([rng.randrange(0, 60000) for _ in range(rows)], pa.uint16()),
        "price": pa.array([round(rng.uniform(0, 1000), 2) for _ in range(rows)], pa.float64()),
        "maybe": pa.array([None if i % 7 == 0 else rng.randrange(-500, 500) for i in range(rows)], pa.int64()),
        "word": pa.array([rng.choice(words) for _ in range(rows)], pa.string()),
        "url": pa.array([f"https://example.com/p/{rng.randrange(10**5)}?q={i}" for i in range(rows)], pa.string()),
        "flag": pa.array([rng.random() < 0.3 for _ in range(rows)], pa.bool_()),
        "day": pa.array([datetime.date(2026, 1, 1) + datetime.timedelta(days=i % 400) for i in range(rows)], pa.date32()),
        "sorted_day": pa.array([datetime.date(2026, 1, 1) + datetime.timedelta(days=i // 400) for i in range(rows)],
                               pa.date32()),
        "ts": pa.array([datetime.datetime(2026, 1, 1) + datetime.timedelta(seconds=i * 13) for i in range(rows)],
                       pa.timestamp("us")),
    })


@pytest.fixture(scope="module")
def folders(tmp_path_factory):
    vortex_dir = tmp_path_factory.mktemp("vx")
    parquet_dir = tmp_path_factory.mktemp("pq")
    for k, table in enumerate([_table(3), _table(4, offset=ROWS), _table(5, rows=777, offset=2 * ROWS)]):
        vx.io.write(table, str(vortex_dir / f"part{k}.vortex"))
        pq.write_table(table, str(parquet_dir / f"part{k}.parquet"))
    return str(vortex_dir), str(parquet_dir)


def _rows(sql, source):
    session = opteryx.session()
    rows = []
    for morsel in session.execute_to_morsels(sql):
        columns = [morsel.column(name).to_pylist() for name in morsel.column_names]
        rows.extend(zip(*columns))
    return sorted(rows, key=repr), set(session.telemetry["scan_sources"].values())


QUERIES = [
    "SELECT COUNT(*) FROM '{d}'",
    "SELECT id, small, u, price, maybe, word, url, flag, day, sorted_day, ts FROM '{d}'",
    "SELECT word FROM '{d}'",
    "SELECT COUNT(*) FROM '{d}' WHERE small < 10",
    "SELECT id, word FROM '{d}' WHERE small = 42",
    "SELECT SUM(price), MIN(id), MAX(id) FROM '{d}' WHERE price > 990 AND flag = TRUE",
    "SELECT word, COUNT(*) FROM '{d}' WHERE word <> 'beta' GROUP BY word",
    "SELECT id FROM '{d}' WHERE maybe IS NULL AND id < 1000",
    "SELECT id FROM '{d}' WHERE maybe > 490 OR u < 5",
    "SELECT url FROM '{d}' WHERE url LIKE '%q=1234%'",
    "SELECT day, COUNT(*) FROM '{d}' WHERE day >= CAST('2027-01-01' AS DATE) GROUP BY day",
    "SELECT id FROM '{d}' WHERE ts BETWEEN CAST('2026-01-02 00:00:00' AS TIMESTAMP)"
    " AND CAST('2026-01-02 01:00:00' AS TIMESTAMP)",
    "SELECT COUNT(*) FROM '{d}' WHERE word IN ('alpha', 'gamma') AND flag = FALSE",
    "SELECT id FROM '{d}' WHERE id = 60000",
]


@pytest.mark.parametrize("query", QUERIES)
def test_vortex_answers_as_parquet_does(folders, query):
    vortex_dir, parquet_dir = folders
    got, sources = _rows(query.format(d=vortex_dir), "vortex")
    want, _ = _rows(query.format(d=parquet_dir), "parquet")
    assert sources == {"NativeVortexScanSource"}
    assert got == want


def test_a_pushed_predicate_reaches_the_scan(folders):
    """The WHERE is pushed into the Vortex scan (the optimizer accepts it), not left as a
    Filter above it - and the answer still matches Parquet's."""
    vortex_dir, parquet_dir = folders
    session = opteryx.session()
    got = sorted((row for morsel in session.execute_to_morsels(f"SELECT id FROM '{vortex_dir}' WHERE small = 42")
                  for row in zip(morsel.column(morsel.column_names[0]).to_pylist())), key=repr)
    assert session.telemetry["optimization_predicate_pushdown_into_scan"] >= 1
    assert got == _rows(f"SELECT id FROM '{parquet_dir}' WHERE small = 42", "parquet")[0]


@pytest.mark.parametrize("where, zones", [
    ("id = 40000", 1),                                                      # int64, Eq
    ("id BETWEEN 8000 AND 8200", 2),                                        # straddles a zone edge
    ("id IN (5, 59999)", 2),                                                # InList, first and last zone
    ("sorted_day >= CAST('2026-03-01' AS DATE)", 4),                        # DATE32
    ("ts < CAST('2026-01-02 00:00:00' AS TIMESTAMP)", 3),                   # TIMESTAMP64 microseconds
])
def test_zone_bounds_drop_zones_no_row_can_pass(folders, where, zones):
    """The pushed WHERE is tested against each column's zone bounds (8192-row zones from the
    reference writer): zones it rules out are never decoded, and the answer matches Parquet's."""
    # id rises across the three files; ts and sorted_day rise within each. ts is before
    # 2026-01-02 in a file's first 6647 rows (zone 0; all of the 777-row file); sorted_day
    # reaches 2026-03-01 (day 59) at row 23600, zone 2 of a 30,000-row file, never in the small one.
    vortex_dir, parquet_dir = folders
    session = opteryx.session()
    got = sorted(row for morsel in session.execute_to_morsels(f"SELECT id FROM '{vortex_dir}' WHERE {where}")
                 for row in zip(morsel.column(morsel.column_names[0]).to_pylist()))
    assert got == sorted(_rows(f"SELECT id FROM '{parquet_dir}' WHERE {where}", "parquet")[0])
    scan = next(op for op in session.telemetry["operations"].values() if op["operator"] == "VORTEX SCAN")
    read = scan["parquet_rows_before_filter"]
    assert read < 2 * ROWS + 777
    assert read <= zones * 8192


def test_a_predicate_on_an_unzoned_kind_reads_every_row(folders):
    """A float column's bounds are not tested (no term): every row is read and filtered."""
    vortex_dir, _ = folders
    session = opteryx.session()
    list(session.execute_to_morsels(f"SELECT id FROM '{vortex_dir}' WHERE price > 999.5"))
    scan = next(op for op in session.telemetry["operations"].values() if op["operator"] == "VORTEX SCAN")
    assert scan["parquet_rows_before_filter"] == 2 * ROWS + 777


def test_non_vortex_files_in_the_folder_are_not_data(tmp_path):
    vx.io.write(_table(rows=10), str(tmp_path / "a.vortex"))
    (tmp_path / "README.md").write_text("not data")
    assert _rows(f"SELECT COUNT(*) FROM '{tmp_path}'", "vortex")[0] == [(10,)]


def test_vortex_and_another_format_in_one_folder_is_refused(tmp_path):
    vx.io.write(_table(rows=10), str(tmp_path / "a.vortex"))
    (tmp_path / "b.jsonl").write_text('{"id": 2}\n')
    with pytest.raises(MixedFormatDatasetError):
        _rows(f"SELECT id FROM '{tmp_path}'", "vortex")


def test_a_later_file_with_a_different_type_fails_naming_it(tmp_path):
    vx.io.write(pa.table({"x": pa.array([1], pa.int64())}), str(tmp_path / "a.vortex"))
    vx.io.write(pa.table({"x": pa.array(["s"], pa.string())}), str(tmp_path / "b.vortex"))
    with pytest.raises(DataError, match=r"b\.vortex.*column 'x' has a different type"):
        _rows(f"SELECT x FROM '{tmp_path}'", "vortex")


def test_a_column_the_decoder_does_not_read_names_itself_at_bind_time(tmp_path):
    table = pa.table({"ok": pa.array([1], pa.int64()),
                      "t": pa.array([datetime.datetime(2026, 1, 1)], pa.timestamp("ns"))})
    vx.io.write(table, str(tmp_path / "a.vortex"))
    with pytest.raises(NotSupportedError, match=r"column 't'.*other than microseconds"):
        _rows(f"SELECT ok FROM '{tmp_path}'", "vortex")


def test_a_corrupt_first_file_names_itself_at_bind_time(tmp_path):
    (tmp_path / "a.vortex").write_bytes(b"not a vortex file")
    with pytest.raises(DataError, match=r"a\.vortex.*could not be read"):
        _rows(f"SELECT id FROM '{tmp_path}'", "vortex")
