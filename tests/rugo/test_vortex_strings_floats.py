"""
rugo's Vortex float (ALP, ALP-RD) and string (varbinview, varbin, FSST, OnPair, dict, sparse,
run-end) decoders against files written by the reference writer (vortex-data, pinned in
tests/requirements.txt; docs/VORTEX_FORMAT_PROPOSAL.md §7).

Floats are compared bit for bit, so NaN, infinities and the sign of zero count. The writer
picks encodings by sampling the data; test_the_encodings_this_table_exercises guards that
this table still lands on the encodings it is meant to cover.
"""

import math
import random
import struct
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(REPO_ROOT))

import pyarrow as pa  # noqa: E402
import vortex as vx  # noqa: E402

from rugo import vortex  # noqa: E402
from rugo.rugo_native import read_vortex_metadata  # noqa: E402

ROWS = 60_000
EDITIONS = [None, "core2025.10.0"]


def _table():
    rng = random.Random(5)
    n = ROWS
    words = ["alpha", "beta", "gamma", "delta", "epsilon"]
    odd = [math.nan, math.inf, -math.inf, -0.0, 1e300]
    return pa.table({
        "price": pa.array([round(rng.uniform(0, 1000), 2) for _ in range(n)], pa.float64()),
        "price_nulls": pa.array([None if i % 11 == 0 else round(rng.uniform(-50, 50), 3) for i in range(n)], pa.float64()),
        "price_odd": pa.array([odd[i % 5] if i % 97 == 0 else round(rng.uniform(0, 100), 1) for i in range(n)], pa.float64()),
        "f32_price": pa.array([round(rng.uniform(0, 100), 2) for _ in range(n)], pa.float32()),
        "rand64": pa.array([rng.random() for _ in range(n)], pa.float64()),
        "rand32": pa.array([rng.random() for _ in range(n)], pa.float32()),
        "word": pa.array([rng.choice(words) for _ in range(n)], pa.string()),
        "word_nulls": pa.array([None if i % 4 == 0 else rng.choice(words) for i in range(n)], pa.string()),
        "url": pa.array([f"https://example.com/path/{rng.randrange(10**6)}/item?q={i}" for i in range(n)], pa.string()),
        "noise": pa.array(["".join(chr(rng.randrange(33, 127)) for _ in range(rng.randrange(0, 30))) for _ in range(n)],
                          pa.string()),
        "unicode": pa.array([("héllo wörld ✓ " * (i % 4)) + str(i) for i in range(n)], pa.string()),
        "mostly_null": pa.array([f"rare-{i}" if i % 1000 == 0 else None for i in range(n)], pa.string()),
        "all_null": pa.array([None] * n, pa.string()),
        "const_str": pa.array(["the same long string value every time"] * n, pa.string()),
        "empty_mix": pa.array(["" if i % 3 else "x" * (i % 20) for i in range(n)], pa.string()),
        "blob": pa.array([bytes([i % 256, (i * 7) % 256]) * (i % 9) for i in range(n)], pa.binary()),
    })


@pytest.fixture(scope="module", params=EDITIONS, ids=["default", "core2025.10.0"])
def written(request, tmp_path_factory):
    path = str(tmp_path_factory.mktemp("vortex") / "t.vortex")
    vx.io.write(_table(), path, **({"edition": request.param} if request.param else {}))
    with open(path, "rb") as f:
        raw = f.read()
    return request.param, raw, vx.open(path).scan().read_all().to_arrow_table()


def _comparable(values, field_type):
    """Floats as their IEEE bytes, so NaN equals NaN and -0.0 differs from 0.0."""
    if pa.types.is_float64(field_type):
        return [None if v is None else struct.pack("<d", v) for v in values]
    if pa.types.is_float32(field_type):
        return [None if v is None else struct.pack("<f", v) for v in values]
    return values


def _read(raw, column, rows_per_batch):
    result = vortex.read_vortex(raw, columns=[column], rows_per_batch=rows_per_batch)
    values = []
    for batch, rows in zip(result["batches"], result["batch_rows"]):
        assert len(batch[0]) == rows
        values.extend(batch[0].to_pylist())
    return values


COLUMNS = [f.name for f in _table().schema]


@pytest.mark.parametrize("column", COLUMNS)
@pytest.mark.parametrize("rows_per_batch", [65536, 8192, 1000, 7])
def test_columns_match_the_reference(written, column, rows_per_batch):
    _, raw, oracle = written
    if rows_per_batch == 7 and column not in ("price_odd", "word_nulls", "mostly_null", "url", "empty_mix"):
        pytest.skip("7-row batches are for the patch, dictionary, run and string-boundary edges only")
    field_type = oracle.schema.field(column).type
    got = _comparable(_read(raw, column, rows_per_batch), field_type)
    assert got == _comparable(oracle.column(column).to_pylist(), field_type)


def test_the_encodings_this_table_exercises(written):
    edition, raw, _ = written
    meta = read_vortex_metadata(raw, encodings=True)
    used = set(meta["encodings"])
    expected = {"vortex.alp", "vortex.alprd", "vortex.dict", "vortex.sparse", "vortex.runend",
                "vortex.varbin", "vortex.varbinview", "vortex.fsst"}
    if edition is None:
        expected.add("vortex.onpair")   # the default writer's high-cardinality string encoding
    assert expected <= used, expected - used
    layouts = {layout for layout in meta["layout_specs"]}
    assert "vortex.dict" in layouts


def test_strings_come_back_as_varchar_and_varbinary(written):
    _, raw, _ = written
    batch = vortex.read_vortex(raw, columns=["word", "blob"], rows_per_batch=10)["batches"][0]
    assert [type(v) for v in batch[0].to_pylist()[:1]] == [str]
    assert [type(v) for v in batch[1].to_pylist()[1:2]] == [bytes]
