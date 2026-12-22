"""Vortex dictionaries reach the engine as dictionaries (docs/VORTEX_FORMAT_PROPOSAL.md §5.2).

A scan unit whose rows of a column all lie in one dictionary is emitted compressed (values and
codes); every other unit is gathered. Both are read row for row against vortex-data's reader, over
files written by rugo (a dictionary per 65,536-row chunk) and by vortex-data (a dictionary for the
column). The shape is asserted too: without it a silent fall back to the gather would pass.
"""

import datetime
import decimal
import functools
import os
import random
import sys

import pytest

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "..", "..", ".."))

import pyarrow as pa  # noqa: E402
import vortex as vx  # noqa: E402

import opteryx  # noqa: E402
from draken.morsels.morsel import Morsel  # noqa: E402
from rugo import vortex  # noqa: E402

pytestmark = pytest.mark.usefixtures("allow_local_reads")

ROWS = 150_000   # three 65,536-row chunks and units, the last partial
DAY = datetime.date(2020, 1, 1)


def _pick(rng, values, null_every=0):
    return [None if null_every and i % null_every == 0 else rng.choice(values) for i in range(ROWS)]


def _columns():
    rng = random.Random(7)
    long = [f"https://example.com/a/rather/long/path/{i}?q={'x' * (i % 40)}" for i in range(500)]
    return {
        "id": pa.array(range(ROWS), pa.int64()),
        "short": pa.array(_pick(rng, ["", "alpha", "beta", "twelve bytes"]), pa.string()),
        "long": pa.array(_pick(rng, long), pa.string()),
        "long_nulls": pa.array(_pick(rng, long + [""], 7), pa.string()),
        "bytes_nulls": pa.array(_pick(rng, [b"\x00\xff", b"\x01" * 30], 5), pa.binary()),
        "i32": pa.array(_pick(rng, [-(2**31), 0, 7, 2**31 - 1]), pa.int32()),
        "i64_nulls": pa.array(_pick(rng, [-(2**63), 12345678901234, 2**63 - 1], 3), pa.int64()),
        "u64": pa.array(_pick(rng, [0, 2**63, 2**64 - 1]), pa.uint64()),
        "day": pa.array(_pick(rng, [DAY + datetime.timedelta(days=900 * i) for i in range(9)], 11), pa.date32()),
        "ts": pa.array(_pick(rng, [datetime.datetime(1960 + 9 * i, 3, 4, 5, 6, 7, 89) for i in range(9)], 11),
                       pa.timestamp("us")),
        "f64": pa.array(_pick(rng, [1 / 3, -2.5e300, 0.1], 13), pa.float64()),
        "price": pa.array(_pick(rng, [decimal.Decimal("1.10"), decimal.Decimal("-99999999.99")], 9),
                          pa.decimal128(12, 2)),
        "one_value": pa.array(["the only value there is" if i % 2 else None for i in range(ROWS)], pa.string()),
        "all_null": pa.array([None] * ROWS, pa.string()),
        "all_different": pa.array([f"value number {i} is only here once" for i in range(ROWS)], pa.string()),
    }


# The columns rugo's writer leaves as a dictionary on every chunk.
DICTIONARIES = ["short", "long", "long_nulls", "bytes_nulls", "i32", "i64_nulls", "u64"]


@pytest.fixture(scope="module")
def files(tmp_path_factory):
    root = tmp_path_factory.mktemp("vortex_dictionaries")
    table = pa.table(_columns())
    out = {}
    for name, options in (("reference", {}), ("reference_floor", {"edition": "core2025.10.0"})):
        out[name] = str(root / f"{name}.vortex")
        vx.io.write(table, out[name], **options)
    morsel = Morsel.combine(list(_execute(f"SELECT * FROM READ_VORTEX('{out['reference']}')")))
    for posture in ("local", "remote"):
        out[posture] = str(root / f"{posture}.vortex")
        with open(out[posture], "wb") as f:
            f.write(vortex.write_vortex(morsel, posture=posture))
    return out


def _execute(sql):
    return opteryx.session().execute_to_morsels(sql)


def _rows(sql):
    rows = []
    for morsel in _execute(sql):
        rows.extend(zip(*[morsel.column(n).to_pylist() for n in morsel.column_names]))
    return rows


@functools.lru_cache(maxsize=1)
def _want():
    utc = datetime.timezone.utc
    columns = {name: column.to_pylist() for name, column in _columns().items()}
    columns["ts"] = [None if v is None else v.replace(tzinfo=utc) for v in columns["ts"]]
    return columns


WRITERS = ["reference", "reference_floor", "local", "remote"]


@pytest.mark.parametrize("writer", WRITERS)
def test_every_row_is_the_value_written(files, writer):
    want = _want()
    for name in want:   # a column at a time: a failure names it
        got = _rows(f"SELECT id, {name} AS v FROM READ_VORTEX('{files[writer]}')")
        assert len(got) == ROWS
        assert [v for _, v in sorted(got, key=lambda r: r[0])] == want[name], name


@pytest.mark.parametrize("writer", WRITERS)
def test_filters_and_groups_read_through_the_codes(files, writer):
    want = _want()
    # rows 60,000 to 140,000: pruned units, some short of a chunk
    span = f"FROM READ_VORTEX('{files[writer]}') WHERE id >= 60000 AND id < 140000"
    for name in ("short", "long_nulls", "i64_nulls", "day", "ts", "price", "one_value"):
        counts = {}
        for v in want[name][60_000:140_000]:
            counts[v] = counts.get(v, 0) + 1
        assert dict(_rows(f"SELECT {name}, COUNT(*) {span} GROUP BY {name}")) == counts, name
        nulls = counts.get(None, 0)
        assert _rows(f"SELECT COUNT(*) {span} AND {name} IS NULL") == [(nulls,)], name
    hits = sum(v == "beta" for v in want["short"][60_000:140_000])
    assert _rows(f"SELECT COUNT(*) {span} AND short = 'beta'") == [(hits,)]


def _shapes(path, column):
    """(values, rows) of each morsel the scan emits for `column`."""
    return [(m.column(column).data_length, m.num_rows) for m in _execute(f"SELECT {column} FROM READ_VORTEX('{path}')")]


@pytest.mark.parametrize("posture", ["local", "remote"])
def test_a_dictionary_leaves_the_scan_compressed(files, posture):
    for name in DICTIONARIES:
        shapes = _shapes(files[posture], name)
        assert sum(rows for _, rows in shapes) == ROWS
        assert all(values <= 501 for values, _ in shapes), (name, shapes)
    for name in ("all_different", "price"):   # no dictionary; a decimal's is gathered
        assert all(values == rows for values, rows in _shapes(files[posture], name)), name


def test_a_column_wide_dictionary_leaves_the_scan_compressed(files):
    shapes = _shapes(files["reference"], "long")
    assert sum(rows for _, rows in shapes) == ROWS
    assert any(values < rows for values, rows in shapes), shapes


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
