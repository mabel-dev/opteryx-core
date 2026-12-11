"""FSST conformance with fsst-rs (docs/VORTEX_FORMAT_PROPOSAL.md §9.12.11 F4).

vortex-data (edition core2025.10.0, whose string compressor is fsst-rs) writes the files. Every
chunk whose root array is `vortex.fsst` has its symbol table, its codes and its rows dumped. The
C++ driver (`make fsst-test`, rugo/src/fsst_test.cpp) then re-encodes each row with rugo's encoder
and that array's own table, and must reproduce fsst-rs's codes byte for byte. If it does, compares
on codes would also be sound for foreign files. Arming them for foreign files is the architect's
ruling, not this test's.

Not covered: FSST under dict values (finding a row's codes there needs its lengths child decoded).
"""

import os
import random
import shutil
import struct
import subprocess
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import pyarrow as pa  # noqa: E402
import vortex as vx  # noqa: E402

import rugo.vortex as rv  # noqa: E402

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
ROWS = 200_000


def _table(buf, pos):
    vt = pos - struct.unpack_from("<i", buf, pos)[0]
    vlen = struct.unpack_from("<H", buf, vt)[0]
    return struct.unpack_from("<" + "H" * ((vlen - 4) // 2), buf, vt + 4)


def _deref(buf, pos):
    return pos + struct.unpack_from("<I", buf, pos)[0]


def _flat_chunks(layout, row0, out):
    """(first row, rows, segment) of every flat layout under one column, in row order."""
    if layout["encoding"] == "vortex.flat":
        out.append((row0, layout["row_count"], layout["segments"][0]))
        return row0 + layout["row_count"]
    if layout["encoding"] == "vortex.stats":
        return _flat_chunks(layout["children"][0], row0, out)
    assert layout["encoding"] == "vortex.chunked", layout["encoding"]
    for child in layout["children"]:
        row0 = _flat_chunks(child, row0, out)
    return row0


def _root_fsst_arrays(path, rows):
    """(symbols, symbol lengths, codes, row bytes) of every chunk whose root array is vortex.fsst."""
    md = rv.read_metadata(path)
    data = open(path, "rb").read()
    chunks = []
    _flat_chunks(md["layout"]["children"][0], 0, chunks)
    out = []
    for row0, count, seg in chunks:
        off, length, _ = md["segments"][seg]
        s = data[off:off + length]
        fb_len = struct.unpack_from("<I", s, len(s) - 4)[0]
        fb = s[len(s) - 4 - fb_len:len(s) - 4]
        root = _deref(fb, 0)
        slots = _table(fb, root)
        node = _deref(fb, root + slots[0])
        descs = _deref(fb, root + slots[1])
        bufs, pos = [], 0
        for i in range(struct.unpack_from("<I", fb, descs)[0]):
            pad, _, compression, blen = struct.unpack_from("<HBBI", fb, descs + 4 + 8 * i)
            assert compression == 0
            pos += pad
            bufs.append(s[pos:pos + blen])
            pos += blen
        node_slots = _table(fb, node)
        encoding = md["array_specs"][struct.unpack_from("<H", fb, node + node_slots[0])[0] if node_slots[0] else 0]
        if encoding != "vortex.fsst":
            continue
        ids = _deref(fb, node + node_slots[3])
        first = [struct.unpack_from("<H", fb, ids + 4 + 2 * k)[0] for k in range(3)]
        symbols, lengths, codes = (bufs[i] for i in first)
        out.append((symbols, lengths, codes, [v for v in rows[row0:row0 + count] if v is not None]))
    return out


def _columns():
    rnd = random.Random(3)
    words = "search item product category news sport video watch auto moscow погода купить".split()

    def url():
        path = "/".join(rnd.choice(words) for _ in range(rnd.randint(1, 5)))
        host = rnd.choice(["example", "yandex", "mail", "avito"])
        return f"https://www.{host}.ru/{path}?id={rnd.randrange(10**7)}&q={rnd.random()}"

    return {
        "url": pa.array([url() for _ in range(ROWS)]),
        "url_nulls": pa.array([None if i % 9 == 0 else url() for i in range(ROWS)]),
        "hex": pa.array([rnd.randbytes(rnd.randint(0, 40)).hex() for _ in range(ROWS)]),
        "bytes": pa.array([bytes(rnd.choice(b"\x00\x01\xfe\xffAB") for _ in range(rnd.randint(0, 30)))
                           for _ in range(ROWS)], pa.binary()),
    }


@pytest.mark.skipif(shutil.which("make") is None, reason="make not available")
@pytest.mark.skipif(shutil.which("clang++") is None, reason="clang++ not available")
def test_rugo_fsst_encoder_reproduces_fsst_rs_codes(tmp_path):
    arrays_path = tmp_path / "arrays.bin"
    count = 0
    with open(arrays_path, "wb") as out:
        for name, column in _columns().items():
            path = str(tmp_path / f"{name}.vortex")
            vx.io.write(pa.table({name: column}), path, edition="core2025.10.0")
            rows = [v.encode() if type(v) is str else v for v in column.to_pylist()]
            arrays = _root_fsst_arrays(path, rows)
            assert arrays, f"vortex-data wrote no chunk-root vortex.fsst for {name}"
            count += len(arrays)
            for symbols, lengths, codes, strings in arrays:
                out.write(struct.pack("<III", len(lengths), len(strings), len(codes)))
                out.write(symbols + lengths + codes)
                out.write(struct.pack(f"<{len(strings)}I", *map(len, strings)))
                out.write(b"".join(strings))
    result = subprocess.run(
        ["make", "fsst-test", f"FSST_ARRAYS={arrays_path}"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=600,
    )
    assert result.returncode == 0, f"fsst-test failed\n{result.stdout}\n{result.stderr}"
    assert "ALL PASS" in result.stdout, result.stdout
    assert f"conformance: {count} fsst-rs arrays checked" in result.stdout, result.stdout
