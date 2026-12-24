"""
DATA_PAGE (V1) levels in the deprecated BIT_PACKED encoding (4).

No writer to hand still produces them, so each fixture is a rugo-written page whose RLE
levels are re-packed in place. The reader used to ignore the level encoding and read
BIT_PACKED bytes as RLE: usually a failure with no reason, and for
`test_levels_that_parse_as_rle` a silent column of NULLs.
"""

import os
import random
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import pytest

import draken.draken_native as dn
import opteryx
import rugo.parquet as rp
from draken.draken_native import DrakenType
from draken.interop.vector_sequence import vector_from_sequence
from draken.morsels.morsel import Morsel
from draken.vectors.vector import Vector
from opteryx.connectors import DiskConnector

# DataPageHeader fields 3 and 4 (definition, repetition level encoding) = RLE, then two stops.
_LEVEL_FIELDS = b"\x15\x06\x15\x06\x00\x00"


def _varint(buf, at):
    value = shift = 0
    while True:
        byte = buf[at]
        at += 1
        value |= (byte & 0x7F) << shift
        shift += 7
        if byte < 0x80:
            return value, at


def _rle_levels(buf, at, count, width):
    """`count` levels from the length-prefixed RLE hybrid at `at`, and where it ends."""
    end = at + 4 + int.from_bytes(buf[at : at + 4], "little")
    at += 4
    out = []
    while len(out) < count:
        header, at = _varint(buf, at)
        if header & 1:
            size = (header >> 1) * width
            bits = int.from_bytes(buf[at : at + size], "little")
            out += [(bits >> (i * width)) & ((1 << width) - 1) for i in range((header >> 1) * 8)]
            at += size
        else:
            out += [buf[at]] * (header >> 1)
            at += 1
    return out[:count], end


def _bit_packed(levels, width):
    bits = "".join(format(level, f"0{width}b") for level in levels)
    bits += "0" * (-len(bits) % 8)
    return bytes(int(bits[i : i + 8], 2) for i in range(0, len(bits), 8))


def _repack(buf, page=0, rep_width=0, def_width=1):
    """Re-encode one data page's levels as BIT_PACKED, keeping the page's size (zero padded)."""
    buf = bytearray(buf)
    fields = -1
    for _ in range(page + 1):
        fields = buf.index(_LEVEL_FIELDS, fields + 1)
    start = buf.rindex(b"\x15\x00\x15", 0, fields)  # PageHeader: type=DATA_PAGE, then its sizes
    size, at = _varint(buf, start + 3)
    _, at = _varint(buf, at + 1)
    assert buf[at : at + 2] == b"\x2c\x15"  # data_page_header { num_values
    count, _ = _varint(buf, at + 2)
    size, count = size // 2, count // 2  # zigzag

    body = at = fields + len(_LEVEL_FIELDS)
    levels = b""
    if rep_width:
        rep, at = _rle_levels(buf, at, count, rep_width)
        levels += _bit_packed(rep, rep_width)
        buf[fields + 3] = 0x08
    definition, at = _rle_levels(buf, at, count, def_width)
    levels += _bit_packed(definition, def_width)
    buf[fields + 1] = 0x08
    new = levels + bytes(buf[at : body + size])
    assert len(new) <= size, "BIT_PACKED levels do not fit this page"
    buf[body : body + size] = new.ljust(size, b"\0")
    return bytes(buf)


def _write(values, **kw):
    morsel = Morsel.from_vectors(["x"], [vector_from_sequence(values, dtype=DrakenType.FLOAT64)])
    return rp.write_parquet(
        morsel, compression="none", dictionary=False, bloom_filters=False, **kw
    )


def _read(buf):
    return [v for m in rp.read_parquet(buf) for v in m.column(b"x").to_pylist()]


def _masked(present):
    return [i + 0.5 if p else None for i, p in enumerate(present)]


def _bits(level_bytes):
    return [bool(byte >> (7 - i) & 1) for byte in level_bytes for i in range(8)]


_PARSES_AS_RLE = _bits([3, 0, 0, 0, 0x80, 1, 0, 0])


@pytest.mark.parametrize(
    "values",
    [
        _masked([True] * 48),
        _masked(_bits([0xA5] * 8)),
        _masked([(i * 7) % 10 < 6 for i in range(1001)]),
    ],
    ids=["all_present", "alternating", "partial_last_byte"],
)
def test_definition_levels(values):
    buf = _write(values)
    assert _read(buf) == values
    assert _read(_repack(buf)) == values


def test_levels_that_parse_as_rle():
    values = _masked(_PARSES_AS_RLE)
    assert _read(_repack(_write(values))) == values


def test_bit_packed_page_after_a_deferred_all_present_rle_page():
    values = _masked([True] * 512 + [i % 3 != 0 for i in range(512)])
    buf = _write(values, max_page_bytes=4096, page_index=False)
    assert buf.count(_LEVEL_FIELDS) > 1
    assert _read(_repack(buf, page=buf.count(_LEVEL_FIELDS) - 1)) == values


def test_nested_levels():
    rng = random.Random(3)
    rows = [
        None if rng.random() < 0.2
        else [None if rng.random() < 0.3 else rng.randrange(1 << 40) for _ in range(rng.randrange(4))]
        for _ in range(200)
    ]
    vector = Vector(dn.vector_array_from_sequence(rows, int(dn.INT64.value), 1))
    buf = rp.write_parquet(
        Morsel.from_vectors(["x"], [vector]), compression="none", dictionary=False,
        bloom_filters=False,
    )
    assert _read(buf) == rows
    assert _read(_repack(buf, rep_width=1, def_width=2)) == rows


def test_bit_packed_label_on_a_level_the_column_does_not_have():
    values = _masked(_bits([0xA5] * 8))
    buf = bytearray(_write(values))
    buf[buf.index(_LEVEL_FIELDS) + 3] = 0x08  # repetition levels of a flat column: no bytes
    assert _read(bytes(buf)) == values


def test_unknown_level_encoding_is_refused_by_name():
    buf = bytearray(_write(_masked(_bits([0xA5] * 8))))
    buf[buf.index(_LEVEL_FIELDS) + 1] = 0x0A
    with pytest.raises(RuntimeError, match=r"unsupported definition level encoding 5"):
        _read(bytes(buf))


def test_page_too_short_for_its_levels_is_refused():
    buf = bytearray(_write([None] * 10_000))
    buf[buf.index(_LEVEL_FIELDS) + 1] = 0x08
    with pytest.raises(RuntimeError, match=r"too few for 10000 BIT_PACKED definition levels"):
        _read(bytes(buf))


def test_through_engine(tmp_path, monkeypatch):
    values = _masked(_PARSES_AS_RLE)
    (tmp_path / "ws_bit_packed" / "t").mkdir(parents=True)
    (tmp_path / "ws_bit_packed" / "t" / "data.parquet").write_bytes(_repack(_write(values)))
    monkeypatch.chdir(tmp_path)
    opteryx.register_workspace("ws_bit_packed", DiskConnector)

    def rows(sql):
        return [
            row
            for m in opteryx.session().execute_to_morsels(sql)
            for row in zip(*(m.column(c).to_pylist() for c in m.column_names))
        ]

    present = [v for v in values if v is not None]
    assert rows("SELECT SUM(x) AS s FROM ws_bit_packed.t") == [(sum(present),)]
    assert sorted(rows("SELECT x FROM ws_bit_packed.t WHERE x > 7")) == [
        (v,) for v in present if v > 7
    ]


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-q"])
