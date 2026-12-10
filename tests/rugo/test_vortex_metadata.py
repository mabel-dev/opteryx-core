"""
rugo's Vortex metadata parser against files written by the reference writer
(vortex-data, pinned in tests/requirements.txt; docs/VORTEX_FORMAT_PROPOSAL.md §7).

The oracle is the reference package: every file here is written by it, and what rugo
reads from the file's tail is compared with what the package reports for the same file.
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

ROWS = 20_000  # three 8192-row zones
EDITIONS = [None, "core2025.10.0"]


def _table():
    rng = random.Random(7)
    n = ROWS
    return pa.table({
        "seq": pa.array(range(n), pa.int64()),
        "small": pa.array([rng.randrange(0, 100) for _ in range(n)], pa.int64()),
        "wide": pa.array([rng.randrange(-2**62, 2**62) for _ in range(n)], pa.int64()),
        "offset": pa.array([10**12 + rng.randrange(0, 5000) for _ in range(n)], pa.int64()),
        "neg": pa.array([rng.randrange(-500, 500) for _ in range(n)], pa.int32()),
        "const": pa.array([42] * n, pa.int64()),
        "nulls": pa.array([None if i % 3 == 0 else rng.randrange(0, 1000) for i in range(n)], pa.int64()),
        "price": pa.array([round(rng.uniform(0, 1000), 2) for _ in range(n)], pa.float64()),
        "lowcard": pa.array([rng.choice(["alpha", "beta", "gamma"]) for _ in range(n)], pa.string()),
        "url": pa.array([f"https://example.com/p/{rng.randrange(10**6)}?q={i}" for i in range(n)], pa.string()),
        "blob": pa.array([bytes([i % 251]) * 3 for i in range(n)], pa.binary()),
        "flag": pa.array([rng.random() < 0.3 for _ in range(n)], pa.bool_()),
        "ts": pa.array([datetime.datetime(2026, 1, 1) + datetime.timedelta(seconds=i * 7) for i in range(n)],
                       pa.timestamp("us")),
        "day": pa.array([datetime.date(2026, 1, 1) + datetime.timedelta(days=i % 300) for i in range(n)], pa.date32()),
        "dec": pa.array([decimal.Decimal(rng.randrange(0, 10**7)) / 100 for _ in range(n)], pa.decimal128(12, 2)),
        "tags": pa.array([[i % 5, i % 7] for i in range(n)], pa.list_(pa.int32())),
        "point": pa.array([{"x": i, "y": float(i)} for i in range(n)],
                          pa.struct([("x", pa.int64()), ("y", pa.float64())])),
    })


@pytest.fixture(scope="module", params=EDITIONS, ids=["default", "core2025.10.0"])
def written(request, tmp_path_factory):
    path = str(tmp_path_factory.mktemp("vortex") / "t.vortex")
    table = _table()
    vx.io.write(table, path, **({"edition": request.param} if request.param else {}))
    with open(path, "rb") as f:
        return request.param, table, path, f.read()


def _layouts(layout):
    yield layout
    for child in layout["children"]:
        yield from _layouts(child)


def test_row_count_and_columns_match_the_reference(written):
    _, table, path, raw = written
    meta = read_vortex_metadata(raw)
    assert meta["version"] == 1
    assert meta["num_rows"] == table.num_rows == len(vx.open(path).scan().read_all())
    assert meta["dtype"]["kind"] == "struct"
    assert meta["dtype"]["names"] == table.column_names


def test_dtypes(written):
    _, table, _, raw = written
    dtype = read_vortex_metadata(raw)["dtype"]
    by_name = dict(zip(dtype["names"], dtype["children"]))
    assert by_name["seq"] == {"kind": "primitive", "nullable": True, "ptype": "i64"}
    assert by_name["neg"]["ptype"] == "i32"
    assert by_name["price"]["ptype"] == "f64"
    assert by_name["lowcard"] == {"kind": "utf8", "nullable": True}
    assert by_name["blob"] == {"kind": "binary", "nullable": True}
    assert by_name["flag"] == {"kind": "bool", "nullable": True}
    assert (by_name["dec"]["kind"], by_name["dec"]["precision"], by_name["dec"]["scale"]) == ("decimal", 12, 2)
    assert (by_name["ts"]["kind"], by_name["ts"]["id"]) == ("extension", "vortex.timestamp")
    assert by_name["ts"]["children"][0]["ptype"] == "i64"
    assert (by_name["day"]["kind"], by_name["day"]["id"]) == ("extension", "vortex.date")
    assert by_name["day"]["children"][0]["ptype"] == "i32"
    assert by_name["tags"]["kind"] == "list"
    assert by_name["tags"]["children"][0]["ptype"] == "i32"
    assert by_name["point"]["kind"] == "struct"
    assert by_name["point"]["names"] == ["x", "y"]
    assert [c["ptype"] for c in by_name["point"]["children"]] == ["i64", "f64"]


def test_layout_tree_is_consistent(written):
    edition, table, _, raw = written
    meta = read_vortex_metadata(raw)
    root = meta["layout"]
    assert root["encoding"] == "vortex.struct"
    assert root["row_count"] == table.num_rows
    assert len(root["children"]) == table.num_columns
    for column in root["children"]:
        assert column["row_count"] == table.num_rows
    used = {layout["encoding"] for layout in _layouts(root)}
    assert used <= set(meta["layout_specs"])
    # the stats layout is the edition's: the old one under the old edition, never both
    assert ("vortex.stats" in used) == (edition is not None)
    assert ("vortex.zoned" in used) == (edition is None)
    for layout in _layouts(root):
        for segment in layout["segments"]:
            offset, length, _ = meta["segments"][segment]
            assert 4 <= offset and offset + length <= len(raw)
        if layout["encoding"] == "vortex.chunked":
            assert sum(child["row_count"] for child in layout["children"]) == layout["row_count"]


def test_encodings_are_a_subset_of_the_registry(written):
    edition, _, _, raw = written
    meta = read_vortex_metadata(raw, encodings=True)
    used = set(meta["encodings"])
    registry = set(meta["array_specs"])
    assert used and used <= registry
    # The registry is what the WRITER knows, not what the file uses (§9.1): refusing a file
    # for an unused id would refuse every file.
    assert registry - used
    assert {"vortex.primitive", "fastlanes.bitpacked"} <= used
    assert sum(meta["buffer_compression"].values()) > 0
    if edition is not None:
        assert "vortex.onpair" not in registry


def test_tail_read_is_enough(written):
    _, _, _, raw = written
    whole = read_vortex_metadata(raw)
    assert read_vortex_metadata(raw[-65536:], file_size=len(raw)) == whole


def test_tail_read_too_short_names_the_offset(written):
    _, _, _, raw = written
    with pytest.raises(RuntimeError, match="tail read is too short: the .* segment starts at byte"):
        # 200 bytes hold the EOF marker and the postscript, not the segments it points at
        read_vortex_metadata(raw[-200:], file_size=len(raw))


def test_encodings_need_the_whole_file(written):
    _, _, _, raw = written
    with pytest.raises(ValueError, match="needs the whole file"):
        read_vortex_metadata(raw[-65536:], file_size=len(raw), encodings=True)


def test_facade_reads_a_path(written):
    _, table, path, raw = written
    assert vortex.read_metadata(path) == read_vortex_metadata(raw)
    assert vortex.read_metadata(raw, encodings=True)["num_rows"] == table.num_rows


@pytest.mark.parametrize("damage, tail, message", [
    (lambda raw: raw[:-4] + b"XXXX", None, "last four bytes are not 'VTXF'"),
    (lambda raw: b"XXXX" + raw[4:], None, "first four bytes are not 'VTXF'"),
    (lambda raw: raw[:-8] + b"\x02\x00" + raw[-6:], None, "version 2 is not supported"),
    # a postscript cannot be longer than the bytes read: here 2 KiB of tail
    (lambda raw: raw[:-6] + b"\xff\xff" + raw[-4:], 2048, "postscript .* is longer than the tail read"),
    (lambda raw: raw[:7], None, "too short to be a Vortex file"),
    (lambda raw: b"", None, "too short to be a Vortex file"),
])
def test_damaged_files_are_refused_by_name(written, damage, tail, message):
    _, _, _, raw = written
    damaged = damage(raw)
    with pytest.raises(RuntimeError, match=message):
        if tail is None:
            read_vortex_metadata(damaged)
        else:
            read_vortex_metadata(damaged[-tail:], file_size=len(damaged))


def test_corrupt_tails_never_crash(written):
    """Every byte of the tail is untrusted: a flipped byte parses or raises, nothing else."""
    _, _, _, raw = written
    rng = random.Random(3)
    tail = min(len(raw), 8192)
    for _ in range(400):
        damaged = bytearray(raw)
        for _ in range(rng.choice([1, 1, 2, 8])):
            damaged[len(raw) - 1 - rng.randrange(tail)] = rng.randrange(256)
        try:
            read_vortex_metadata(bytes(damaged), encodings=True)
        except RuntimeError as error:
            assert str(error).startswith("Vortex: ")
        except UnicodeDecodeError:
            pass  # a damaged id is not UTF-8
