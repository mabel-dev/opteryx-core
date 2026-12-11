"""
rugo's Vortex column decoder against files written by the reference writer
(vortex-data, pinned in tests/requirements.txt; docs/VORTEX_FORMAT_PROPOSAL.md §7).

Each column's values are compared with what vortex-data itself reads back from the same
file. The writer picks encodings by sampling the data, so the table is shaped so the
columns in REQUIRED land on encodings rugo decodes; any other column must either match the
oracle or be refused by name.
"""

import datetime
import decimal
import random
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(REPO_ROOT))

import pyarrow as pa  # noqa: E402
import vortex as vx  # noqa: E402

from rugo import vortex  # noqa: E402
from rugo.rugo_native import read_vortex_metadata  # noqa: E402

ROWS = 50_000
EDITIONS = [None, "core2025.10.0"]

# Columns whose encodings are all implemented, so they must decode. Floats and strings have
# their own table in test_vortex_strings_floats.py.
REQUIRED = ["seq", "small", "wide", "offset", "neg", "const", "outlier", "wide_nulls",
            "flag", "flag_nulls", "day", "u8", "i16", "ts_us", "price", "f32", "nulls_dict", "name"]


def _table():
    rng = random.Random(11)
    n = ROWS
    return pa.table({
        "seq": pa.array(range(n), pa.int64()),
        "small": pa.array([rng.randrange(0, 100) for _ in range(n)], pa.int64()),
        "wide": pa.array([rng.randrange(-2**62, 2**62) for _ in range(n)], pa.int64()),
        "offset": pa.array([10**12 + rng.randrange(0, 5000) for _ in range(n)], pa.int64()),
        "neg": pa.array([rng.randrange(-500, 500) for _ in range(n)], pa.int32()),
        "const": pa.array([42] * n, pa.int64()),
        "outlier": pa.array([rng.randrange(0, 50) if i % 997 else 2**40 + i for i in range(n)], pa.int64()),
        "wide_nulls": pa.array([None if rng.random() < 0.1 else rng.randrange(-2**62, 2**62) for _ in range(n)],
                               pa.int64()),
        "flag": pa.array([rng.random() < 0.3 for _ in range(n)], pa.bool_()),
        "flag_nulls": pa.array([None if i % 7 == 0 else rng.random() < 0.5 for i in range(n)], pa.bool_()),
        "day": pa.array([datetime.date(2026, 1, 1) + datetime.timedelta(days=i % 300) for i in range(n)],
                        pa.date32()),
        "u8": pa.array([rng.randrange(0, 256) for _ in range(n)], pa.uint8()),
        "i16": pa.array([rng.randrange(-30000, 30000) for _ in range(n)], pa.int16()),
        "ts_us": pa.array([rng.randrange(0, 2**50) for _ in range(n)], pa.timestamp("us")),
        # whatever the writer picks for these, they must match the oracle or be refused by name
        "price": pa.array([round(rng.uniform(0, 1000), 2) for _ in range(n)], pa.float64()),
        "f32": pa.array([rng.random() for _ in range(n)], pa.float32()),
        "nulls_dict": pa.array([None if i % 3 == 0 else rng.randrange(0, 1000) for i in range(n)], pa.int64()),
        "ts_regular": pa.array([datetime.datetime(2026, 1, 1) + datetime.timedelta(seconds=i * 7) for i in range(n)],
                               pa.timestamp("us")),
        "name": pa.array([rng.choice(["alpha", "beta"]) for _ in range(n)], pa.string()),
        "dec": pa.array([decimal.Decimal(rng.randrange(0, 10**7)) / 100 for _ in range(n)], pa.decimal128(12, 2)),
    })


@pytest.fixture(scope="module", params=EDITIONS, ids=["default", "core2025.10.0"])
def written(request, tmp_path_factory):
    path = str(tmp_path_factory.mktemp("vortex") / "t.vortex")
    vx.io.write(_table(), path, **({"edition": request.param} if request.param else {}))
    with open(path, "rb") as f:
        raw = f.read()
    oracle = vx.open(path).scan().read_all().to_arrow_table()
    return raw, oracle


def _read(raw, column, rows_per_batch):
    result = vortex.read_vortex(raw, columns=[column], rows_per_batch=rows_per_batch)
    values = []
    for batch, rows in zip(result["batches"], result["batch_rows"]):
        assert len(batch[0]) == rows
        values.extend(batch[0].to_pylist())
    return values


def _expected(oracle, column):
    values = oracle.column(column).to_pylist()
    field_type = oracle.schema.field(column).type
    if pa.types.is_timestamp(field_type) and field_type.tz is None:
        # Draken reads a timestamp as aware UTC microseconds; the oracle reads a zone-less one naive
        return [None if v is None else v.replace(tzinfo=datetime.timezone.utc) for v in values]
    return values


@pytest.mark.parametrize("column", REQUIRED)
@pytest.mark.parametrize("rows_per_batch", [65536, 8192, 1000, 1023, 7])
def test_required_columns_match_the_reference(written, column, rows_per_batch):
    raw, oracle = written
    if rows_per_batch == 7 and column not in ("outlier", "flag_nulls", "wide_nulls"):
        pytest.skip("7-row batches are for the patch and validity edges only")
    assert _read(raw, column, rows_per_batch) == _expected(oracle, column)


def test_other_columns_match_or_are_refused_by_name(written):
    raw, oracle = written
    refused = {}
    for column in oracle.column_names:
        if column in REQUIRED:
            continue
        try:
            got = _read(raw, column, 8192)
        except RuntimeError as error:
            assert "is not implemented yet" in str(error), str(error)
            refused[column] = str(error)
            continue
        assert got == _expected(oracle, column), column
    # every column the reference writer emits here now decodes, decimals included
    assert refused == {}


def test_the_encodings_the_required_columns_exercise(written):
    """Guard against the writer silently moving REQUIRED columns off the encodings this test
    is meant to cover."""
    raw, _ = written
    used = set(read_vortex_metadata(raw, encodings=True)["encodings"])
    assert {"fastlanes.bitpacked", "fastlanes.for", "vortex.zigzag", "vortex.sequence",
            "vortex.constant", "vortex.bool", "vortex.primitive", "vortex.ext"} <= used


def test_all_columns_in_one_read(written):
    raw, oracle = written
    result = vortex.read_vortex(raw, columns=REQUIRED, rows_per_batch=20_000)
    assert result["column_names"] == REQUIRED
    assert result["num_rows"] == oracle.num_rows
    assert result["batch_rows"] == [20_000, 20_000, 10_000]
    for i, column in enumerate(REQUIRED):
        got = [v for batch in result["batches"] for v in batch[i].to_pylist()]
        assert got == _expected(oracle, column), column


def test_unknown_column_is_refused(written):
    raw, _ = written
    with pytest.raises(ValueError, match="has no column 'nope'"):
        vortex.read_vortex(raw, columns=["nope"])


def test_zero_rows_per_batch_is_refused(written):
    raw, _ = written
    with pytest.raises(ValueError, match="rows_per_batch must be at least 1"):
        vortex.read_vortex(raw, columns=["seq"], rows_per_batch=0)


@pytest.mark.parametrize("unit", ["s", "ms", "us", "ns"])
@pytest.mark.parametrize("tz", [None, "UTC", "Europe/London"])
def test_timestamps_in_every_unit_and_zone_decode_to_the_same_instants(tmp_path, unit, tz):
    # the stored ticks are UTC instants in the column's unit; a zone only says how to show them
    path = str(tmp_path / "ts.vortex")
    value = datetime.datetime(2026, 1, 1, 12, 30, 15)
    vx.io.write(pa.table({"t": pa.array([value] * 10 + [None], pa.timestamp(unit, tz=tz))}), path)
    got = vortex.read_vortex(path)["batches"][0][0].to_pylist()
    assert [None if g is None else g.replace(tzinfo=None) for g in got] == [value] * 10 + [None]


def test_utc_timestamps_decode(tmp_path):
    path = str(tmp_path / "ts.vortex")
    value = datetime.datetime(2026, 1, 1, 12, 30, tzinfo=datetime.timezone.utc)
    vx.io.write(pa.table({"t": pa.array([value] * 10 + [None], pa.timestamp("us", tz="UTC"))}), path)
    got = vortex.read_vortex(path)["batches"][0][0].to_pylist()
    assert got == [value] * 10 + [None]
