"""
Parquet value encodings DELTA_LENGTH_BYTE_ARRAY (6), BYTE_STREAM_SPLIT (9) and
ALP (10), and the type-aware encoding admission rule.

Reader: 6 and 9 fixtures are written with PyArrow (allowed in tests/ only); ALP
fixtures come from rugo's own opt-in ALP writer (PyArrow 25 cannot write it).
Each round trip is checked on both page walks — the parallel walk (required
column, many pages) and the sequential walk (nullable column) — and on
DATA_PAGE v1 and v2.

Floats are compared by their IEEE bits, not by ==, so NaN payloads and -0.0
are held to the bit-exact contract ALP promises.
"""

import io
import math
import os
import random
import struct
import sys
import tempfile
from decimal import Decimal

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import thriftpy2
from thriftpy2.protocol import TCompactProtocolFactory
from thriftpy2.utils import deserialize

import draken.draken_native as dn
import opteryx
import rugo.parquet as rp
from draken.draken_native import DrakenType
from draken.interop.vector_sequence import vector_from_sequence
from draken.morsels.morsel import Morsel
from draken.vectors.vector import Vector
from opteryx.connectors import DiskConnector

N_ROWS = 20000
ENC_PLAIN = 0
ENC_RLE = 3
ENC_DELTA_BINARY_PACKED = 5
ENC_RLE_DICTIONARY = 8
ENC_ALP = 10

_SPEC = os.path.join(os.path.dirname(__file__), "../../rugo/src/parquet_spec/parquet.thrift")
_THRIFT = thriftpy2.load(_SPEC, module_name="parquet_value_encodings_thrift")


def _chunk_meta(buf, name="x"):
    """ColumnMetaData of column `name` in row group 0, parsed straight from the footer."""
    length = int.from_bytes(buf[-8:-4], "little")
    fmd = deserialize(_THRIFT.FileMetaData(), buf[-8 - length : -8], TCompactProtocolFactory())
    for col in fmd.row_groups[0].columns:
        if col.meta_data.path_in_schema[0] == name:
            return col.meta_data
    raise KeyError(name)


def _read(buf, col="x"):
    return [v for m in rp.read_parquet(buf) for v in m.column(col.encode()).to_pylist()]


def _float_bits(values, width):
    fmt = "<f" if width == 4 else "<d"
    return [None if v is None else struct.pack(fmt, v) for v in values]


def _pyarrow_write(table, **kw):
    sink = io.BytesIO()
    pq.write_table(table, sink, use_dictionary=False, data_page_size=4096,
                   compression="zstd", **kw)
    return sink.getvalue()


def _engine_rows(buf, sql_template):
    """Run `sql_template` (with {t}) against `buf` through the opteryx engine."""
    with tempfile.TemporaryDirectory() as tmp:
        workspace = f"ws_enc_{os.getpid()}_{random.randrange(1 << 30)}"
        data_dir = os.path.join(tmp, workspace, "t")
        os.makedirs(data_dir)
        with open(os.path.join(data_dir, "data.parquet"), "wb") as f:
            f.write(buf)
        cwd = os.getcwd()
        os.chdir(tmp)
        try:
            opteryx.register_workspace(workspace, DiskConnector)
            rows = []
            for morsel in opteryx.session().execute_to_morsels(
                sql_template.format(t=f"{workspace}.t")
            ):
                cols = [morsel.column(c).to_pylist() for c in morsel.column_names]
                rows.extend(zip(*cols))
            return rows
        finally:
            os.chdir(cwd)


# ---- BYTE_STREAM_SPLIT (9) ----------------------------------------------------------------------

_BSS_TYPES = [pa.int32(), pa.int64(), pa.float32(), pa.float64()]


def _bss_values(typ, nullable, rng):
    out = []
    for i in range(N_ROWS):
        if nullable and i % 7 == 0:
            out.append(None)
        elif pa.types.is_integer(typ):
            out.append(rng.randint(-(10**6), 10**6))
        else:
            out.append(rng.random() * 1000)
    return out


@pytest.mark.parametrize("page_version", ["1.0", "2.0"])
@pytest.mark.parametrize("nullable", [False, True])
@pytest.mark.parametrize("typ", _BSS_TYPES, ids=str)
def test_byte_stream_split_round_trip(typ, nullable, page_version):
    rng = random.Random(9)
    arr = pa.array(_bss_values(typ, nullable, rng), typ)
    schema = pa.schema([pa.field("x", typ, nullable=nullable)])
    buf = _pyarrow_write(pa.table({"x": arr}, schema=schema), use_byte_stream_split=["x"],
                         data_page_version=page_version)
    assert _read(buf) == arr.to_pylist()


@pytest.mark.parametrize("precision,scale", [(10, 2), (30, 4)])
def test_byte_stream_split_decimal_flba(precision, scale):
    rng = random.Random(3)
    q = Decimal(1).scaleb(-scale)
    values = [None if i % 11 == 0 else Decimal(rng.randint(-(10**7), 10**7)).scaleb(-scale).quantize(q)
              for i in range(N_ROWS)]
    arr = pa.array(values, pa.decimal128(precision, scale))
    buf = _pyarrow_write(pa.table({"x": arr}), use_byte_stream_split=["x"])
    assert _read(buf) == values


def test_byte_stream_split_through_engine():
    rng = random.Random(4)
    values = [rng.random() * 100 for _ in range(N_ROWS)]
    schema = pa.schema([pa.field("f", pa.float64(), nullable=False)])
    buf = _pyarrow_write(pa.table({"f": values}, schema=schema), use_byte_stream_split=["f"])
    [(total, top)] = _engine_rows(buf, "SELECT SUM(f), MAX(f) FROM {t}")
    assert top == max(values)
    assert math.isclose(total, math.fsum(values), rel_tol=1e-9)


# ---- DELTA_LENGTH_BYTE_ARRAY (6) ----------------------------------------------------------------


def _strings(nullable, rng):
    return [None if nullable and i % 5 == 0 else
            "".join(chr(97 + rng.randrange(26)) for _ in range(rng.randrange(0, 24)))
            for i in range(N_ROWS)]


@pytest.mark.parametrize("page_version", ["1.0", "2.0"])
@pytest.mark.parametrize("nullable", [False, True])
def test_delta_length_byte_array_round_trip(nullable, page_version):
    values = _strings(nullable, random.Random(6))
    schema = pa.schema([pa.field("x", pa.string(), nullable=nullable)])
    buf = _pyarrow_write(pa.table({"x": values}, schema=schema),
                         column_encoding={"x": "DELTA_LENGTH_BYTE_ARRAY"},
                         data_page_version=page_version)
    assert _read(buf) == values


def test_delta_length_byte_array_like_through_engine():
    """A LIKE over a DELTA_LENGTH_BYTE_ARRAY column (the page is searched as PLAIN)."""
    values = _strings(False, random.Random(7))
    buf = _pyarrow_write(pa.table({"s": values}), column_encoding={"s": "DELTA_LENGTH_BYTE_ARRAY"})
    [(n,)] = _engine_rows(buf, "SELECT COUNT(*) FROM {t} WHERE s LIKE '%qz%'")
    assert n == sum(1 for v in values if "qz" in v)


# ---- DELTA_BINARY_PACKED wide deltas ------------------------------------------------------------


@pytest.mark.parametrize("bits", [56, 60, 63])
def test_delta_binary_packed_wide_deltas(bits):
    """Deltas needing 57-64 bits straddle nine bytes; they once decoded wrong silently."""
    rng = random.Random(bits)
    values = [rng.getrandbits(bits) - (1 << (bits - 1)) for _ in range(5000)]
    buf = _pyarrow_write(pa.table({"x": pa.array(values, pa.int64())}),
                         column_encoding={"x": "DELTA_BINARY_PACKED"})
    assert _read(buf) == values


# ---- ALP (10) -----------------------------------------------------------------------------------


def _alp_cases(rng):
    yield "decimal", [round(rng.uniform(-1000, 1000), 2) for _ in range(N_ROWS)]
    yield "integral", [float(rng.randint(-(10**6), 10**6)) for _ in range(N_ROWS)]
    yield "random", [rng.random() for _ in range(N_ROWS)]
    yield "specials", [math.nan, math.inf, -math.inf, -0.0, 0.0, 1e300, -1e-300, 5e-324, 1.5] * 1000
    yield "constant", [3.25] * 5000
    yield "short", [1.1, 2.2, 3.3]
    yield "nulls", [None if i % 3 == 0 else round(rng.uniform(-50, 50), 3) for i in range(N_ROWS)]
    yield "all_null", [None] * 100


@pytest.mark.parametrize("max_page_bytes", [0, 4096])
@pytest.mark.parametrize("dtype,width", [(DrakenType.FLOAT64, 8), (DrakenType.FLOAT32, 4)],
                         ids=["float64", "float32"])
def test_alp_round_trip_is_bit_exact(dtype, width, max_page_bytes):
    for name, values in _alp_cases(random.Random(11)):
        morsel = Morsel.from_vectors(["x"], [vector_from_sequence(values, dtype=dtype)])
        expected = morsel.column(b"x").to_pylist()
        buf = rp.write_parquet(morsel, alp=True, dictionary=False, max_page_bytes=max_page_bytes)
        got = _read(buf)
        assert _float_bits(got, width) == _float_bits(expected, width), name


@pytest.mark.parametrize("max_page_bytes", [0, 4096])
@pytest.mark.parametrize("dtype,width", [(DrakenType.FLOAT64, 8), (DrakenType.FLOAT32, 4)],
                         ids=["float64", "float32"])
def test_alp_written_by_rugo_is_read_by_pyarrow(dtype, width, max_page_bytes):
    """An independent reader must agree with our ALP writer. Needs a PyArrow that reads ALP (27 does)."""
    for name, values in _alp_cases(random.Random(11)):
        morsel = _alp_morsel(values, dtype)
        buf = rp.write_parquet(morsel, alp=True, dictionary=False, max_page_bytes=max_page_bytes)
        if name in ("decimal", "integral", "nulls"):  # the size gate may write the others PLAIN
            assert ENC_ALP in _chunk_meta(buf).encodings, name
        got = pq.read_table(io.BytesIO(buf)).column("x").to_pylist()
        expected = morsel.column(b"x").to_pylist()
        assert _float_bits(got, width) == _float_bits(expected, width), name


def _alp_morsel(values, dtype=DrakenType.FLOAT64):
    return Morsel.from_vectors(["x"], [vector_from_sequence(values, dtype=dtype)])


def test_alp_footer_declares_the_encoding():
    buf = rp.write_parquet(_alp_morsel([1.25, 2.5, 3.75] * 100), alp=True, dictionary=False,
                           max_page_bytes=1024)
    meta = _chunk_meta(buf)
    assert ENC_ALP in meta.encodings and ENC_PLAIN not in meta.encodings
    assert [(s.page_type, s.encoding) for s in meta.encoding_stats] == [(0, ENC_ALP)]


@pytest.mark.parametrize("divisor", [8, 5, 16, 25])
def test_alp_sampling_does_not_alias_with_decimal_structure(divisor):
    """i / 8 sampled every 4th value holds only halves; the search must still find e = 3. The
    sampling stride shares no factor with 10 (_alp_encode.hpp alp_sample_stride)."""
    values = [i / divisor for i in range(65_536)]
    buf = rp.write_parquet(_alp_morsel(values), alp=True, dictionary=False, compression="none")
    assert len(buf) < len(values) * 8 / 2  # few exceptions: well under half the plain bytes
    assert _read(buf) == values


def _row_group_encodings(buf, name="x"):
    """Each row group's (encodings, data-page encoding_stats) for column `name`."""
    length = int.from_bytes(buf[-8:-4], "little")
    fmd = deserialize(_THRIFT.FileMetaData(), buf[-8 - length : -8], TCompactProtocolFactory())
    out = []
    for rg in fmd.row_groups:
        (meta,) = [c.meta_data for c in rg.columns if c.meta_data.path_in_schema[0] == name]
        out.append((sorted(meta.encodings), [s.encoding for s in meta.encoding_stats if s.page_type == 0]))
    return out


_NOISE = [struct.unpack("<d", struct.pack("<Q", (i * 0x9E3779B97F4A7C15) % (1 << 62)))[0]
          for i in range(1, 8_193)]
_PRICES = [round((i * 7919 % 100_003) / 100 - 500, 2) for i in range(8_192)]


def test_alp_gate_writes_plain_when_alp_is_not_smaller():
    """Full-mantissa doubles are larger as ALP: the chunk falls back to PLAIN, and says so."""
    buf = rp.write_parquet(_alp_morsel(_NOISE), alp=True, dictionary=False)
    assert _row_group_encodings(buf) == [(sorted([ENC_PLAIN, ENC_RLE]), [ENC_PLAIN])]
    assert _float_bits(_read(buf), 8) == _float_bits(_NOISE, 8)


@pytest.mark.parametrize("streaming", [False, True], ids=["file", "streaming"])
def test_alp_gate_is_decided_per_row_group(streaming):
    """Each row group's chunk is gated on its own values, and its footer entry matches its pages."""
    values = _PRICES + _NOISE + [None if i % 5 == 0 else v for i, v in enumerate(_PRICES)]
    if streaming:
        sink = io.BytesIO()
        with rp.open_parquet_writer(sink.write, dictionary=False, alp=True) as w:
            for k in range(3):
                w.write_row_group(_alp_morsel(values[k * 8_192:(k + 1) * 8_192]))
        buf = sink.getvalue()
    else:
        buf = rp.write_parquet(_alp_morsel(values), alp=True, dictionary=False,
                               max_rows_per_row_group=8_192)
    alp, plain = (sorted([ENC_ALP, ENC_RLE]), [ENC_ALP]), (sorted([ENC_PLAIN, ENC_RLE]), [ENC_PLAIN])
    assert _row_group_encodings(buf) == [alp, plain, alp]
    assert _float_bits(_read(buf), 8) == _float_bits(values, 8)


# Few distinct magnitudes: ALP's body is smaller than PLAIN's, but PLAIN compresses to less.
_ALP_LOSES_AFTER_ZSTD = [float(10 ** (i % 12)) for i in range(N_ROWS)]


@pytest.mark.parametrize("streaming", [False, True])
@pytest.mark.parametrize("name,values,chosen", [
    ("decimal", [round(random.Random(i).uniform(0, 1000), 2) for i in range(N_ROWS)], ENC_ALP),
    ("noise", _NOISE, ENC_PLAIN),
    ("loses_after_zstd", _ALP_LOSES_AFTER_ZSTD, ENC_PLAIN),
])
def test_storage_profile_keeps_whichever_stores_smaller(name, values, chosen, streaming):
    """profile="storage" tries ALP unasked and compares the bytes it would store."""
    morsel = _alp_morsel(values)

    def write(**kw):
        if not streaming:
            return rp.write_parquet(morsel, dictionary=False, **kw)
        sink = io.BytesIO()
        with rp.open_parquet_writer(sink.write, dictionary=False, **kw) as w:
            w.write_row_group(morsel)
        return sink.getvalue()

    storage, plain = write(profile="storage"), write(profile="storage", alp=False)
    assert chosen in _chunk_meta(storage).encodings
    assert ENC_ALP not in _chunk_meta(plain).encodings
    assert ENC_ALP not in _chunk_meta(write()).encodings  # "fast" never does it unasked
    if chosen == ENC_ALP:
        assert len(storage) < len(plain)
    else:
        assert storage == plain
    assert _read(storage) == values


def test_the_storage_gate_case_does_win_before_compression():
    """Guards the case above: the "fast" gate, which counts raw bytes, keeps ALP for it."""
    buf = rp.write_parquet(_alp_morsel(_ALP_LOSES_AFTER_ZSTD), alp=True, dictionary=False)
    assert ENC_ALP in _chunk_meta(buf).encodings


@pytest.mark.parametrize("name,values,alp_wins", [
    ("many_distinct", [round(random.Random(i).uniform(0, 1000), 2) for i in range(65536)], True),
    ("few_distinct", [random.Random(i).choice([1.5, 2.25, 9.75]) for i in range(65536)], False),
])
def test_storage_profile_keeps_the_smaller_of_dictionary_and_alp(name, values, alp_wins):
    morsel = _alp_morsel(values)
    storage = rp.write_parquet(morsel, profile="storage")
    dictionary = rp.write_parquet(morsel, profile="storage", alp=False)
    assert ENC_RLE_DICTIONARY in _chunk_meta(dictionary).encodings
    assert (ENC_ALP in _chunk_meta(storage).encodings) == alp_wins
    assert (len(storage) < len(dictionary)) == alp_wins
    assert _read(storage) == values
    assert pq.read_table(io.BytesIO(storage)).column("x").to_pylist() == values


def test_alp_dictionary_chunk_is_unchanged():
    """A low-cardinality column still dictionary-encodes; its dictionary page stays PLAIN."""
    buf = rp.write_parquet(_alp_morsel([1.5, 2.5] * 5000), alp=True, dictionary=True)
    meta = _chunk_meta(buf)
    assert ENC_ALP not in meta.encodings and ENC_RLE_DICTIONARY in meta.encodings
    assert _read(buf) == [1.5, 2.5] * 5000


def test_alp_array_leaves_round_trip():
    rows = [[1.25, 2.5], [], [math.inf, math.nan, 7.75]] * 500
    vector = Vector(dn.vector_array_from_sequence(rows, int(DrakenType.FLOAT64.value), 1))
    expected = vector.to_pylist()
    buf = rp.write_parquet(Morsel.from_vectors(["x"], [vector]), alp=True, dictionary=False)
    assert ENC_ALP in _chunk_meta(buf).encodings
    assert [_float_bits(r, 8) for r in _read(buf)] == [_float_bits(r, 8) for r in expected]


def test_alp_by_name_only_touches_named_columns():
    morsel = Morsel.from_vectors(
        ["a", "b"],
        [vector_from_sequence([0.5, 1.5] * 50, dtype=DrakenType.FLOAT64),
         vector_from_sequence([0.25, 0.75] * 50, dtype=DrakenType.FLOAT64)],
    )
    buf = rp.write_parquet(morsel, alp=["b"], dictionary=False)
    assert ENC_ALP not in _chunk_meta(buf, "a").encodings
    assert ENC_ALP in _chunk_meta(buf, "b").encodings


def test_alp_names_a_non_float_column():
    morsel = Morsel.from_vectors(["i"], [vector_from_sequence([1, 2, 3], dtype=DrakenType.INT64)])
    with pytest.raises(ValueError, match="not FLOAT32/FLOAT64"):
        rp.write_parquet(morsel, alp=["i"])


def test_alp_names_an_absent_column():
    with pytest.raises(ValueError, match="not in the morsel"):
        rp.write_parquet(_alp_morsel([1.0]), alp=["nope"])


def test_alp_through_engine():
    rng = random.Random(12)
    values = [round(rng.uniform(0, 500), 2) for _ in range(N_ROWS)]
    buf = rp.write_parquet(_alp_morsel(values), alp=True, dictionary=False, max_page_bytes=8192)
    [(total, top, low)] = _engine_rows(buf, "SELECT SUM(x), MAX(x), MIN(x) FROM {t}")
    assert (top, low) == (max(values), min(values))
    assert math.isclose(total, math.fsum(values), rel_tol=1e-9)


def test_alp_unknown_compression_mode_is_refused():
    """A future ALP mode (ALP-RD is reserved) is refused by name, never misread."""
    values = [round(0.01 * i, 2) for i in range(64)]
    buf = bytearray(rp.write_parquet(_alp_morsel(values), alp=True, dictionary=False,
                                     compression="none"))
    header = bytes([0, 0, 10]) + struct.pack("<i", len(values))
    at = buf.find(header)
    assert at > 0 and buf.find(header, at + 1) == -1
    buf[at] = 1
    with pytest.raises(RuntimeError, match="compression_mode 1 is not supported"):
        _read(bytes(buf))


# ---- type-aware admission -----------------------------------------------------------------------


def _patch_page_encoding(buf, encoding, written=ENC_PLAIN):
    """Rewrite the (single) `written`-encoded data page of a rugo-written file to `encoding`.

    rugo writes DataPageHeader fields 2..4 as encoding=<written>, RLE, RLE: compact
    thrift i32 fields with zigzag varints <2*written>, 0x06, 0x06.
    """
    pattern = b"\x15" + bytes([written * 2]) + b"\x15\x06\x15\x06"
    at = buf.find(pattern)
    assert at > 0 and buf.find(pattern, at + 1) == -1
    patched = bytearray(buf)
    patched[at + 1] = encoding * 2  # zigzag of a small non-negative int
    return bytes(patched)


def test_delta_binary_packed_page_on_a_float_column_is_refused():
    buf = rp.write_parquet(_alp_morsel([1.5, 2.5, 3.5]), dictionary=False, compression="none")
    with pytest.raises(RuntimeError, match=r"unsupported page encoding 5 \(DELTA_BINARY_PACKED\) for float64"):
        _read(_patch_page_encoding(buf, 5))


def test_alp_page_on_an_int_column_is_refused():
    morsel = Morsel.from_vectors(["x"], [vector_from_sequence([1, 2, 3], dtype=DrakenType.INT64)])
    buf = rp.write_parquet(morsel, dictionary=False, compression="none", bloom_filters=False)
    with pytest.raises(RuntimeError, match=r"unsupported page encoding 10 \(ALP\) for int64"):
        _read(_patch_page_encoding(buf, ENC_ALP, written=ENC_DELTA_BINARY_PACKED))


# ---- DELTA_BINARY_PACKED (5) writer: non-dictionary INT32/INT64 chunks ---------------------------


def _delta_cases():
    rng = random.Random(5)
    cases = []
    for dtype, lo, hi in ((DrakenType.INT16, -(1 << 15), (1 << 15) - 1),
                          (DrakenType.INT32, -(1 << 31), (1 << 31) - 1),
                          (DrakenType.INT64, -(1 << 63), (1 << 63) - 1)):
        for n in (1, 2, 31, 32, 33, 128, 129, 130, 70_001):  # block/miniblock edges; full range wraps
            cases.append((dtype, [rng.randint(lo, hi) for _ in range(n)]))
        cases.append((dtype, list(range(max(lo, -50_000), min(hi, 50_000)))))  # zero-width miniblocks
        cases.append((dtype, [lo, hi] * 300))                # widest possible swings
        cases.append((dtype, [None if i % 7 == 0 else rng.randint(-1000, 1000) for i in range(5_000)]))
        cases.append((dtype, [None] * 300))                  # all-null chunk
        cases.append((dtype, [None] * 64 + [5] + [None] * 64))
    return cases


@pytest.mark.parametrize("dtype,values", _delta_cases(),
                         ids=lambda v: v.name if isinstance(v, DrakenType) else str(len(v)))
def test_delta_binary_packed_writer_round_trip(dtype, values):
    morsel = Morsel.from_vectors(["x"], [vector_from_sequence(values, dtype=dtype)])
    buf = rp.write_parquet(morsel, dictionary=False, max_rows_per_row_group=40_000,
                           max_page_bytes=4096)
    meta = _chunk_meta(buf)
    assert ENC_DELTA_BINARY_PACKED in meta.encodings and ENC_PLAIN not in meta.encodings
    assert _read(buf) == values
    key = lambda v: (v is None, v)
    assert sorted((r[0] for r in _engine_rows(buf, "SELECT x FROM {t}")), key=key) == sorted(values, key=key)


def test_delta_binary_packed_not_used_for_dictionary_chunks():
    morsel = Morsel.from_vectors(["x"], [vector_from_sequence([1, 2] * 5_000, dtype=DrakenType.INT64)])
    meta = _chunk_meta(rp.write_parquet(morsel))
    assert ENC_RLE_DICTIONARY in meta.encodings and ENC_DELTA_BINARY_PACKED not in meta.encodings


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
