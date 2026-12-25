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
import decimal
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
    "SELECT id, small, u, price, maybe, word, url, flag, day, sorted_day, ts FROM '{d}'",
    "SELECT word FROM '{d}'",
    "SELECT COUNT(*) FROM '{d}' WHERE small < 10",
    "SELECT id, word FROM '{d}' WHERE small = 42",
    # rounded: a float sum's last digit depends on the order the workers' partials merge
    "SELECT ROUND(SUM(price), 2), MIN(id), MAX(id) FROM '{d}' WHERE price > 990 AND flag = TRUE",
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


def _run(sql):
    session = opteryx.session()
    rows = []
    for morsel in session.execute_to_morsels(sql):
        rows.extend(zip(*[morsel.column(name).to_pylist() for name in morsel.column_names]))
    return rows, session.telemetry


@pytest.mark.parametrize("query", [
    "SELECT COUNT(*) FROM '{d}'",
    "SELECT MIN(id), MAX(id), MIN(sorted_day), MAX(sorted_day), MIN(ts), MAX(ts) FROM '{d}'",
    "SELECT COUNT(maybe), COUNT(*) FROM '{d}'",
])
def test_the_manifest_answers_from_file_statistics(folders, query):
    """Each file's row count, and each integer, date and timestamp column's min, max and null
    count from its tail statistics, are in the dataset manifest (§9.13): these are answered
    without a scan, and as Parquet answers them."""
    vortex_dir, parquet_dir = folders
    got, telemetry = _run(query.format(d=vortex_dir))
    assert telemetry["optimization_statistics_only_response"] == 1
    assert got == _run(query.format(d=parquet_dir))[0]


TOPN_QUERIES = [
    # Q23's shape, survivors spread over every file
    "SELECT * FROM '{d}' WHERE url LIKE '%q=1%' ORDER BY id DESC LIMIT 10",
    "SELECT * FROM '{d}' WHERE url LIKE '%q=2%' ORDER BY id LIMIT 25",
    # a predicate column nobody projects
    "SELECT id, small, u, price, maybe, word, url, flag, day, ts FROM '{d}'"
    " WHERE sorted_day = CAST('2026-02-01' AS DATE) ORDER BY id DESC LIMIT 4",
    # two conjuncts, the sort key read by the predicate too
    "SELECT * FROM '{d}' WHERE small < 5 AND id > 20000 ORDER BY id LIMIT 6",
    # more LIMIT than survivors, and none
    "SELECT * FROM '{d}' WHERE id IN (7, 30007, 60007) ORDER BY id LIMIT 100",
    "SELECT * FROM '{d}' WHERE url LIKE '%nomatch%' ORDER BY id LIMIT 3",
]


@pytest.mark.parametrize("query", TOPN_QUERIES)
def test_where_order_by_limit_reads_late_and_answers_as_parquet_does(folders, query):
    """`SELECT <wide> WHERE <pred> ORDER BY <col> LIMIT n` takes the two-pass Source (§9.14):
    pass 1 reads the predicate's columns and the sort key, pass 2 the projection for the kept
    rows only. Over a unique key the answer is Parquet's, in order."""
    vortex_dir, parquet_dir = folders
    got, telemetry = _run(query.format(d=vortex_dir))
    assert set(telemetry["scan_sources"].values()) == {"NativeVortexLatmatScanSource"}
    assert got == _run(query.format(d=parquet_dir))[0]


@pytest.mark.parametrize("order", ["ts", "ts DESC", "maybe NULLS FIRST", "maybe DESC NULLS LAST", "word"])
def test_late_reads_keep_ties_and_nulls_where_the_sort_puts_them(folders, order):
    """Over a key with ties and NULLs the cut keeps every row not strictly worse than the n-th:
    the keys come out as Parquet's, and each row is one the predicate passes."""
    vortex_dir, parquet_dir = folders
    query = "SELECT * FROM '{d}' WHERE small = 3 ORDER BY " + order + " LIMIT 9"
    got, telemetry = _run(query.format(d=vortex_dir))
    assert set(telemetry["scan_sources"].values()) == {"NativeVortexLatmatScanSource"}
    want = _run(query.format(d=parquet_dir))[0]
    key = ["id", "small", "u", "price", "maybe", "word", "url", "flag", "day", "sorted_day", "ts"].index(
        order.split()[0])
    assert [row[key] for row in got] == [row[key] for row in want]
    passing = set(_run("SELECT * FROM '{d}' WHERE small = 3".format(d=parquet_dir))[0])
    assert all(row in passing for row in got)


@pytest.mark.parametrize("query", [
    # too few columns left for pass 2
    "SELECT id, url FROM '{d}' WHERE url LIKE '%q=1%' ORDER BY id LIMIT 5",
    # no predicate
    "SELECT * FROM '{d}' ORDER BY id LIMIT 5",
    # a sort key that is an expression
    "SELECT * FROM '{d}' WHERE small = 3 ORDER BY id + 1 LIMIT 5",
])
def test_other_shapes_take_the_one_pass_source(folders, query, monkeypatch):
    # the top-N key bound would give the no-predicate shape a real `id <= T`; off here
    from opteryx import config

    monkeypatch.setattr(config.features, "disable_group_limit_key_bound", True)
    vortex_dir, parquet_dir = folders
    got, telemetry = _run(query.format(d=vortex_dir))
    assert set(telemetry["scan_sources"].values()) == {"NativeVortexScanSource"}
    assert got == _run(query.format(d=parquet_dir))[0]


def test_order_by_limit_takes_the_late_source_through_its_derived_bound(folders):
    """No WHERE, but the top-N key bound (GroupLimitKeyBoundStrategy) derives a proven
    `id <= T` and pushes it, so the scan carries a predicate and takes the late reads.
    With the bound off the same query has no predicate and takes the one-pass source."""
    from opteryx import config

    vortex_dir, parquet_dir = folders
    query = "SELECT * FROM '{d}' ORDER BY id LIMIT 5"
    got, telemetry = _run(query.format(d=vortex_dir))
    assert telemetry["optimization_topn_key_bound"] == 1
    assert set(telemetry["scan_sources"].values()) == {"NativeVortexLatmatScanSource"}
    assert got == _run(query.format(d=parquet_dir))[0]
    original = config.features.disable_group_limit_key_bound
    try:
        config.features.disable_group_limit_key_bound = True
        unbounded, telemetry = _run(query.format(d=vortex_dir))
    finally:
        config.features.disable_group_limit_key_bound = original
    assert set(telemetry["scan_sources"].values()) == {"NativeVortexScanSource"}
    assert unbounded == got


CLUSTERED_ROWS = 200_000


@pytest.fixture(scope="module")
def clustered(tmp_path_factory):
    """Three files of 200,000 rows (four 65,536-row units each), clustered on `id` and `ts`;
    `k` is NULL for the first 70,000 ids; `c0`..`c7` widen it enough for the two-pass scan."""
    vortex_dir = tmp_path_factory.mktemp("vx_clustered")
    parquet_dir = tmp_path_factory.mktemp("pq_clustered")
    for f in range(3):
        ids = range(f * CLUSTERED_ROWS, (f + 1) * CLUSTERED_ROWS)
        columns = {
            "id": pa.array(ids, pa.int64()),
            "ts": pa.array([datetime.datetime(2026, 1, 1) + datetime.timedelta(seconds=i) for i in ids],
                           pa.timestamp("us")),
            "s": pa.array(["" if i % 3 else f"w{i % 97}" for i in ids], pa.string()),
            "k": pa.array([None if i < 70_000 else i for i in ids], pa.int64()),
            "x": pa.array([i / 7 for i in ids], pa.float64()),
        }
        for c in range(8):
            columns[f"c{c}"] = pa.array([(i * (c + 3)) % 1000 for i in ids], pa.int32())
        table = pa.table(columns)
        vx.io.write(table, str(vortex_dir / f"part{f}.vortex"))
        pq.write_table(table, str(parquet_dir / f"part{f}.parquet"))
    return str(vortex_dir), str(parquet_dir)


def _run_on_two_workers(sql):
    # Every worker claims a unit before the first boundary exists, so the skips are visible
    # only with fewer workers than units.
    from opteryx import config

    # The plan-time top-N key bound would prune these units before the scan starts;
    # off, so what is measured is the runtime boundary alone.
    saved = config.MAX_EXECUTION_WORKERS, config.features.disable_group_limit_key_bound
    config.MAX_EXECUTION_WORKERS = 2
    config.features.disable_group_limit_key_bound = True
    try:
        rows, telemetry = _run(sql)
    finally:
        config.MAX_EXECUTION_WORKERS, config.features.disable_group_limit_key_bound = saved
    scan = next(op for op in telemetry["operations"].values() if op["operator"] == "VORTEX SCAN")
    return rows, telemetry, scan


@pytest.mark.parametrize("query, key, skipped", [
    # Q24 and Q26's shape: a narrow projection, the leading key unique
    ("SELECT s FROM '{d}' WHERE s <> '' ORDER BY ts LIMIT 10", None, 8),
    ("SELECT s FROM '{d}' WHERE s <> '' ORDER BY ts, s LIMIT 10", None, 8),
    ("SELECT id, k FROM '{d}' ORDER BY k NULLS LAST LIMIT 5", None, 8),
    # descending over ascending data: the answer is in the last units, so nothing is skipped
    ("SELECT s, id FROM '{d}' WHERE s <> '' ORDER BY id DESC LIMIT 10", None, 0),
    # NULLS FIRST: a unit holding a NULL is never skipped; the NULLs tie, so only keys compare
    ("SELECT id, k FROM '{d}' ORDER BY k NULLS FIRST LIMIT 5", 1, 0),
    ("SELECT id, k FROM '{d}' ORDER BY k DESC NULLS FIRST LIMIT 5", 1, 0),
])
def test_top_n_skips_units_its_boundary_rules_out(clustered, query, key, skipped):
    """A Top-N reading straight from the scan arms the runtime boundary: the TopNSink publishes
    its n-th best leading key and the scan skips a unit whose zone bounds prove no row can beat
    it (docs/VORTEX_FORMAT_PROPOSAL.md §9.15). The answer is Parquet's."""
    vortex_dir, parquet_dir = clustered
    got, telemetry, scan = _run_on_two_workers(query.format(d=vortex_dir))
    want = _run(query.format(d=parquet_dir))[0]
    assert telemetry["topn_runtime_boundaries_armed"] == 1
    assert scan["row_groups_pruned_topn"] >= skipped
    if key is None:
        assert got == want
    else:
        assert [row[key] for row in got] == [row[key] for row in want]
        assert all(row[1] is None and row[0] < 70_000 for row in got)


@pytest.mark.parametrize("query, key, skipped", [
    # Q23's shape
    ("SELECT * FROM '{d}' WHERE s LIKE 'w1%' ORDER BY ts LIMIT 10", None, 8),
    ("SELECT * FROM '{d}' WHERE c0 < 10 ORDER BY k NULLS LAST LIMIT 5", None, 8),
    ("SELECT * FROM '{d}' WHERE s LIKE 'w1%' ORDER BY id DESC LIMIT 10", None, 0),
    # NULLS FIRST: the NULLs tie, so only keys compare
    ("SELECT * FROM '{d}' WHERE c0 < 10 ORDER BY k NULLS FIRST LIMIT 5", 3, 0),
])
def test_two_pass_scan_skips_pass_one_units_its_boundary_rules_out(clustered, query, key, skipped):
    """The two-pass scan's pass 1 is the boundary's producer and consumer: a unit whose sort-key
    zone bounds cannot beat the survivors' n-th best is never decoded (§9.16). The answer is
    Parquet's."""
    vortex_dir, parquet_dir = clustered
    got, telemetry, scan = _run_on_two_workers(query.format(d=vortex_dir))
    want = _run(query.format(d=parquet_dir))[0]
    assert set(telemetry["scan_sources"].values()) == {"NativeVortexLatmatScanSource"}
    assert telemetry["topn_runtime_boundaries_armed"] == 1
    assert scan["row_groups_pruned_topn"] >= skipped
    if key is None:
        assert got == want
    else:
        assert [row[key] for row in got] == [row[key] for row in want]
        assert all(row[key] is None and row[0] < 70_000 for row in got)


def test_a_float_sort_key_arms_no_boundary(clustered):
    """NaN sorts highest but sits outside min/max, so a float key is never tested (§6 of
    docs/TOPN_RUNTIME_BOUNDARY_DESIGN.md)."""
    vortex_dir, parquet_dir = clustered
    query = "SELECT id FROM '{d}' WHERE s <> '' ORDER BY x LIMIT 10"
    got, telemetry, scan = _run_on_two_workers(query.format(d=vortex_dir))
    assert "topn_runtime_boundaries_armed" not in telemetry
    assert "row_groups_pruned_topn" not in scan
    assert got == _run(query.format(d=parquet_dir))[0]


def test_group_by_limit_reads_only_the_zones_that_hold_its_groups(folders):
    """GroupLimitKeyBound takes its witnesses from the manifest's file bounds and the zones'
    bounds (row_group_key_bounds): `GROUP BY id LIMIT 10` reads only the zones at or below the
    bound (a zone gives two witnesses, its min and max, so ten keys need several zones), and
    every group it returns has its whole count."""
    vortex_dir, parquet_dir = folders
    got, telemetry = _run(f"SELECT id, COUNT(*) FROM '{vortex_dir}' GROUP BY id LIMIT 10")
    assert telemetry["optimization_group_limit_key_bound"] == 1
    assert len(got) == 10
    scan = next(op for op in telemetry["operations"].values() if op["operator"] == "VORTEX SCAN")
    assert scan["parquet_rows_before_filter"] < 2 * ROWS + 777
    counts = dict(_run(f"SELECT id, COUNT(*) FROM '{parquet_dir}' GROUP BY id")[0])
    assert all(counts[key] == count for key, count in got)


def test_file_statistics_come_from_the_tail_and_match_the_data(tmp_path):
    """The reference writer records each column's min, max (exact for integers) and null count
    in the file's statistics segment; rugo reads them from the tail, and they are the data's."""
    from rugo.rugo_native import read_vortex_file_stats
    from rugo.rugo_native import read_vortex_metadata

    table = _table(6, rows=20_000)
    path = str(tmp_path / "stats.vortex")
    vx.io.write(table, path)
    data = open(path, "rb").read()
    field_stats = read_vortex_metadata(data)["field_stats"]
    assert field_stats is not None and len(field_stats) == table.num_columns
    stats = read_vortex_file_stats(data)
    assert stats["row_count"] == 20_000
    assert set(stats["columns"]) == {"id", "small", "u", "maybe", "day", "sorted_day", "ts"}
    epoch = datetime.date(1970, 1, 1)
    for name, (low, high, nulls) in stats["columns"].items():
        k = table.column_names.index(name)
        assert field_stats[k]["min_exact"] and field_stats[k]["max_exact"]
        values = [v for v in table.column(name).to_pylist() if v is not None]
        if name in ("day", "sorted_day"):
            values = [(v - epoch).days for v in values]
        elif name == "ts":
            values = [(v - datetime.datetime(1970, 1, 1)) // datetime.timedelta(microseconds=1) for v in values]
        assert (low, high, nulls) == (min(values), max(values), table.column(name).null_count)


def test_zone_key_bounds_skip_zones_without_a_value(tmp_path):
    """A zone of nulls holds no key: it is no witness, and the file's null count includes it."""
    from rugo.rugo_native import read_vortex_file_stats
    from rugo.rugo_native import read_vortex_zone_key_bounds

    path = str(tmp_path / "nulls.vortex")
    values = [None] * 8192 + list(range(8192))
    vx.io.write(pa.table({"k": pa.array(values, pa.int64())}), path)
    data = open(path, "rb").read()
    assert read_vortex_zone_key_bounds(data, "k") == [(0, 8191)]
    assert read_vortex_file_stats(data) == {"row_count": 16384, "columns": {"k": (0, 8191, 8192)}}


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


@pytest.mark.parametrize("source", ["'{d}'", "READ_VORTEX('{d}/a.vortex')"], ids=["folder", "read_vortex"])
def test_a_column_the_decoder_does_not_read_fails_only_the_queries_that_read_it(tmp_path, source):
    """The file binds with the column untyped: a query not reading it answers, and one that
    reads it, however, fails naming the column and why."""
    table = pa.table({"ok": pa.array([1, 2, 3], pa.int64()),
                      "t": pa.array([decimal.Decimal(1)] * 3, pa.decimal256(40, 0))})
    vx.io.write(table, str(tmp_path / "a.vortex"))
    relation = source.format(d=tmp_path)
    assert _rows(f"SELECT ok FROM {relation} WHERE ok > 1", "vortex")[0] == [(2,), (3,)]
    assert _rows(f"SELECT COUNT(*) FROM {relation}", "vortex")[0] == [(3,)]
    for query in ("SELECT * FROM {r}", "SELECT t FROM {r}", "SELECT ok FROM {r} WHERE t IS NULL",
                  "SELECT COUNT(t) FROM {r}", "SELECT ok FROM {r} ORDER BY t LIMIT 1"):
        with pytest.raises(NotSupportedError, match=r"column 't'.*precision 40 has no Draken type"):
            _rows(query.format(r=relation), "vortex")


def test_a_corrupt_first_file_names_itself_at_bind_time(tmp_path):
    (tmp_path / "a.vortex").write_bytes(b"not a vortex file")
    with pytest.raises(DataError, match=r"a\.vortex.*could not be read"):
        _rows(f"SELECT id FROM '{tmp_path}'", "vortex")
