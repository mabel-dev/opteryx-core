"""
rugo's Vortex writer (rugo/src/vortex/_vortex_writer.hpp, docs/VORTEX_FORMAT_PROPOSAL.md §9.12)
against the reference reader (vortex-data, pinned in tests/requirements.txt) and rugo's own
reader.

The file must read back row for row in both. Its shape is the one §9.12 rules: one chunk per
65 536 rows (W5), data column-major in blocks of four chunks (W6), a vortex.stats zone table per
column with the stats ruled per type (W3), every zone table after the data (W4), and
field_stats with the integer sum and verified sortedness (W1, W2).
"""

import datetime
import math
import struct
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(REPO_ROOT))

import vortex as vx  # noqa: E402
import vortex.expr as ve  # noqa: E402

import opteryx  # noqa: E402
from draken.interop.vector_sequence import vector_from_sequence  # noqa: E402
from draken.morsels.morsel import Morsel  # noqa: E402
from rugo import vortex  # noqa: E402

ROWS = 300_000  # 5 chunks: two W6 blocks, the last chunk short
CHUNK = 65_536
ZONE = 8_192
LONG = "https://example.com/a/very/long/path/that/goes/well/past/sixty/four/bytes/"
ACCENTS = "é" * 40  # 80 bytes: a 64-byte cut lands inside a two-byte character

SQL = f"""
SELECT
  g AS seq,
  CASE WHEN g % 7 = 0 THEN NULL ELSE g * 37 % 100003 - 50000 END AS ints,
  CAST(g % 100 - 50 AS INT8) AS i8,
  CAST(g % 30000 AS INT16) AS i16,
  CAST(g * 13 % 1000003 AS INT32) AS i32,
  CAST(g % 200 AS UINT8) AS u8,
  CAST(g AS UINT64) AS u64,
  CAST(g AS FLOAT64) / 8 AS f64,
  CASE WHEN g % 11 = 0 THEN NULL WHEN g % 13 = 0 THEN CAST('nan' AS FLOAT64)
       ELSE CAST(g % 1000 AS FLOAT64) - 500.5 END AS f64n,
  CAST(g % 1000 AS FLOAT32) / 4 AS f32,
  CASE WHEN g % 5 = 0 THEN NULL ELSE g % 3 = 0 END AS flag,
  NULLIF(CONCAT('w', CAST(g % 40 AS VARCHAR)), 'w0') AS word,
  CONCAT('{LONG}', CAST(g * 7919 % 100003 AS VARCHAR)) AS url,
  CONCAT('{ACCENTS}', CAST(g % 10 AS VARCHAR)) AS accents,
  CAST(CONCAT('b', CAST(g % 9 AS VARCHAR)) AS VARBINARY) AS blob,
  CAST(FROM_UNIXTIME((g % 20000) * 86400) AS DATE) AS day,
  CASE WHEN g % 9 = 0 THEN NULL ELSE FROM_UNIXTIME(g * 61) END AS ts,
  7 AS const,
  CAST(NULL AS INT64) AS nothing
FROM generate_series(1, {ROWS}) AS g
"""

INT_COLUMNS = ["seq", "ints", "i8", "i16", "i32", "u8", "u64", "day", "ts", "const", "nothing"]


def _morsel(sql):
    return Morsel.combine(list(opteryx.session().execute_to_morsels(sql)))


@pytest.fixture(scope="module")
def written(tmp_path_factory):
    morsel = _morsel(SQL)
    data = vortex.write_vortex(morsel)
    path = tmp_path_factory.mktemp("vortex") / "w.vortex"
    path.write_bytes(data)
    return morsel.to_arrow(), data, str(path)


# --- a minimal reader of the file statistics, which read_metadata does not expose in full ---

def _table(buf, pos):
    vt = pos - struct.unpack_from("<i", buf, pos)[0]
    vlen = struct.unpack_from("<H", buf, vt)[0]
    return struct.unpack_from("<" + "H" * ((vlen - 4) // 2), buf, vt + 4)


def _deref(buf, pos):
    return pos + struct.unpack_from("<I", buf, pos)[0]


def _scalar(raw):
    tag, body = raw[0], raw[1:]
    if tag in (0x18, 0x20):
        v, shift = 0, 0
        for b in body:
            v |= (b & 0x7F) << shift
            shift += 7
        return (v >> 1) ^ -(v & 1) if tag == 0x18 else v
    if tag == 0x10:
        return bool(body[0])
    if tag == 0x31:
        return struct.unpack("<d", body)[0]
    if tag == 0x2D:
        return struct.unpack("<f", body)[0]
    if tag in (0x3A, 0x42):  # length-prefixed; every bound here is under 128 bytes
        return bytes(body[1:1 + body[0]])
    raise AssertionError(f"unexpected scalar tag {tag:#x}")


def _file_stats(data):
    ps_len = struct.unpack_from("<H", data, len(data) - 6)[0]
    ps = data[len(data) - 8 - ps_len:len(data) - 8]
    root = _deref(ps, 0)
    seg = _deref(ps, root + _table(ps, root)[2])
    slots = _table(ps, seg)
    off, length = struct.unpack_from("<Q", ps, seg + slots[0])[0], struct.unpack_from("<I", ps, seg + slots[1])[0]
    fb = data[off:off + length]
    root = _deref(fb, 0)
    vec = _deref(fb, root + _table(fb, root)[0])
    out = []
    for i in range(struct.unpack_from("<I", fb, vec)[0]):
        at = _deref(fb, vec + 4 + 4 * i)
        slots = _table(fb, at)
        get = lambda k: slots[k] if k < len(slots) else 0  # noqa: E731
        s = {}
        for k, name in ((0, "min"), (2, "max"), (4, "sum")):
            if get(k):
                v = _deref(fb, at + get(k))
                s[name] = _scalar(fb[v + 4:v + 4 + struct.unpack_from("<I", fb, v)[0]])
        for k, name in ((1, "min_exact"), (3, "max_exact"), (5, "is_sorted"), (6, "is_strict_sorted")):
            if get(k):
                s[name] = bool(fb[at + get(k)])
        for k, name in ((8, "null_count"), (10, "nan_count")):
            if get(k):
                s[name] = struct.unpack_from("<Q", fb, at + get(k))[0]
        out.append(s)
    return out


def _user_metadata(data):
    """Postscript user metadata {key: value bytes} (footer.fbs Postscript.metadata, slot 4)."""
    ps_len = struct.unpack_from("<H", data, len(data) - 6)[0]
    ps = data[len(data) - 8 - ps_len:len(data) - 8]
    root = _deref(ps, 0)
    slots = _table(ps, root)
    if len(slots) < 5 or not slots[4]:
        return {}
    vec = _deref(ps, root + slots[4])
    out = {}
    for i in range(struct.unpack_from("<I", ps, vec)[0]):
        entry = _deref(ps, vec + 4 + 4 * i)
        key_at = _deref(ps, entry + _table(ps, entry)[0])
        key = ps[key_at + 4:key_at + 4 + struct.unpack_from("<I", ps, key_at)[0]].decode()
        seg = _deref(ps, entry + _table(ps, entry)[1])
        seg_slots = _table(ps, seg)
        off = struct.unpack_from("<Q", ps, seg + seg_slots[0])[0]
        length = struct.unpack_from("<I", ps, seg + seg_slots[1])[0]
        out[key] = bytes(data[off:off + length])
    return out


def test_writer_identity_is_in_user_metadata(written):
    """§6: user metadata `writer` is this build's identity, the Parquet created_by trust key."""
    from rugo._build_identity import RUGO_WRITER_ID

    _, data, path = written
    assert _user_metadata(data) == {"writer": RUGO_WRITER_ID.encode()}
    assert "rugo" in RUGO_WRITER_ID
    vx.open(path)  # the reference validates postscript metadata entries on open


# --- round trips ---

def test_reference_reader_reads_every_row(written):
    source, _, path = written
    back = vx.open(path).scan().read_all().to_arrow_table()
    assert back.num_rows == ROWS
    assert back.column_names == source.column_names
    for name in source.column_names:
        want, got = source.column(name).to_pylist(), back.column(name).to_pylist()
        if name in ("f64n",):  # NaN != NaN
            want = ["nan" if w is not None and math.isnan(w) else w for w in want]
            got = ["nan" if g is not None and math.isnan(g) else g for g in got]
        assert got == want, name


def test_rugo_reader_reads_every_row(written):
    source, data, _ = written
    result = vortex.read_vortex(data)
    assert result["num_rows"] == ROWS
    for ci, name in enumerate(result["column_names"]):
        got = [v for batch in result["batches"] for v in batch[ci].to_pylist()]
        want = source.column(name).to_pylist()
        if name == "ts":  # rugo marks timestamps UTC; the file carries no zone
            got = [g.replace(tzinfo=None) if g is not None else None for g in got]
        if name in ("word", "url", "accents"):
            got = [g.decode() if type(g) is bytes else g for g in got]
        if name == "f64n":
            want = ["nan" if w is not None and math.isnan(w) else w for w in want]
            got = ["nan" if g is not None and math.isnan(g) else g for g in got]
        assert got == want, name


def test_reference_reader_types(written):
    _, _, path = written
    schema = vx.open(path).scan().read_all().to_arrow_table().schema
    assert str(schema.field("day").type) == "date32[day]"
    assert str(schema.field("ts").type) == "timestamp[us]"
    assert str(schema.field("u64").type) == "uint64"
    assert str(schema.field("blob").type) in ("binary", "binary_view")


@pytest.mark.parametrize("column, expr, keep", [
    ("seq", lambda: ve.column("seq") > 250_000, lambda v: v > 250_000),
    ("ints", lambda: ve.column("ints") == -3, lambda v: v == -3),
    ("i32", lambda: ve.column("i32") < ve.literal(vx.int_(32), 1000), lambda v: v < 1000),
    ("f64", lambda: ve.column("f64") <= 10.0, lambda v: v <= 10.0),
    ("word", lambda: ve.column("word") == "w7", lambda v: v == "w7"),
    ("url", lambda: ve.column("url") > LONG + "99", lambda v: v > LONG + "99"),
    ("accents", lambda: ve.column("accents") == ACCENTS + "3", lambda v: v == ACCENTS + "3"),
])
def test_reference_filters_over_rugo_zone_tables(written, column, expr, keep):
    """vortex-data prunes with the zone tables: a wrong bound loses rows here."""
    source, _, path = written
    got = vx.open(path).scan(expr=expr()).read_all().to_arrow_table().num_rows
    assert got == sum(1 for v in source.column(column).to_pylist() if v is not None and keep(v))


# --- shape (§9.12) ---

def test_layout_chunks_zones_and_segment_order(written):
    _, data, _ = written
    meta = vortex.read_metadata(data)
    root = meta["layout"]
    assert root["encoding"] == "vortex.struct"
    names = meta["dtype"]["names"]
    want_bits = {"flag": b"\x40\x00", "f64": b"\x58\x01", "f64n": b"\x58\x01", "f32": b"\x58\x01", "nothing": b"\x40\x00"}
    data_segs, zone_segs = [], []
    for name, field in zip(names, root["children"]):
        assert field["encoding"] == "vortex.stats", name
        assert field["metadata"][:4] == struct.pack("<I", ZONE)
        assert field["metadata"][4:] == want_bits.get(name, b"\x58\x00"), name
        chunked, zones = field["children"]
        assert chunked["encoding"] == "vortex.chunked"
        assert [c["row_count"] for c in chunked["children"]] == [CHUNK] * 4 + [ROWS - 4 * CHUNK]
        assert zones["encoding"] == "vortex.flat" and zones["row_count"] == math.ceil(ROWS / ZONE)
        data_segs.append([c["segments"][0] for c in chunked["children"]])
        zone_segs.append(zones["segments"][0])
    ncols = len(names)
    # W6: block 0 holds chunks 0-3 of every column in turn, block 1 the last chunk of each.
    assert [segs[:4] for segs in data_segs] == [list(range(4 * c, 4 * c + 4)) for c in range(ncols)]
    assert [segs[4] for segs in data_segs] == list(range(4 * ncols, 5 * ncols))
    # W4: the zone tables follow all the data, together, in schema order.
    assert zone_segs == list(range(5 * ncols, 6 * ncols))
    offsets = [s[0] for s in meta["segments"]]
    assert offsets == sorted(offsets)


def test_encodings_used(written):
    _, data, _ = written
    used = set(vortex.read_metadata(data, encodings=True)["encodings"])
    assert {"fastlanes.for", "fastlanes.bitpacked", "vortex.constant", "vortex.ext",
            "vortex.bool", "vortex.varbinview", "vortex.primitive", "vortex.struct"} <= used


def test_field_stats(written):
    source, data, _ = written
    stats = dict(zip(source.column_names, _file_stats(data)))
    for name in ("seq", "ints", "i8", "i16", "i32", "u8", "u64", "const"):
        values = [v for v in source.column(name).to_pylist() if v is not None]
        s = stats[name]
        assert (s["min"], s["max"]) == (min(values), max(values)), name
        assert s["min_exact"] and s["max_exact"]
        assert s["null_count"] == ROWS - len(values), name
        assert s["sum"] == sum(values), name  # W2
    # Sortedness is verified over the rows and only claimed without nulls (W1, W8).
    seq = source.column("seq").to_pylist()
    assert stats["seq"]["is_sorted"] == (seq == sorted(seq))
    assert stats["const"]["is_sorted"] and not stats["const"]["is_strict_sorted"]
    assert "is_sorted" not in stats["ints"]
    # Temporal columns carry no sum; floats carry a NaN count and min/max over the non-NaN rows.
    assert "sum" not in stats["day"] and "sum" not in stats["ts"]
    f64n = [v for v in source.column("f64n").to_pylist() if v is not None]
    assert stats["f64n"]["nan_count"] == sum(1 for v in f64n if math.isnan(v))
    assert stats["f64n"]["min"] == min(v for v in f64n if not math.isnan(v))
    assert stats["nothing"] == {"null_count": ROWS}


def test_string_bounds_are_cut_to_64_bytes(written):
    source, data, _ = written
    stats = dict(zip(source.column_names, _file_stats(data)))
    for name in ("url", "accents"):
        values = [v.encode() for v in source.column(name).to_pylist()]
        s = stats[name]
        assert len(s["min"]) <= 64 and len(s["max"]) <= 65
        assert not s["min_exact"] and not s["max_exact"]
        assert s["min"] <= min(values) and s["max"] > max(values)
        assert s["min"] == min(values)[:len(s["min"])]
        s["min"].decode(), s["max"].decode()  # the cut stays valid UTF-8
    words = [v.encode() for v in source.column("word").to_pylist() if v is not None]
    assert (stats["word"]["min"], stats["word"]["max"]) == (min(words), max(words))
    assert stats["word"]["min_exact"] and stats["word"]["max_exact"]


@pytest.mark.parametrize("dtype, width", [("INT64", w) for w in range(1, 64)] + [("INT32", w) for w in range(1, 32)])
def test_every_bitpacked_width(dtype, width, tmp_path):
    """Each FastLanes width packs and reads back: values spread over [base, base + 2^width)."""
    span = (1 << width) - 1
    base = -(1 << (62 if dtype == "INT64" else 30))
    values = [base + (i * 2654435761) % (span + 1) for i in range(3000)]
    values[0], values[1] = base, base + span
    data = vortex.write_vortex(Morsel.from_vectors(["x"], [vector_from_sequence(values, dtype=dtype)]))
    meta = vortex.read_metadata(data, encodings=True)
    assert "fastlanes.bitpacked" in meta["encodings"]
    path = tmp_path / "w.vortex"
    path.write_bytes(data)
    assert vx.open(str(path)).scan().read_all().to_arrow_table().column("x").to_pylist() == values
    assert [v for b in vortex.read_vortex(data)["batches"] for v in b[0].to_pylist()] == values


def test_full_width_range_is_written_primitive(tmp_path):
    values = [-(1 << 63), (1 << 63) - 1, 0]
    data = vortex.write_vortex(Morsel.from_vectors(["x"], [vector_from_sequence(values, dtype="INT64")]))
    assert "fastlanes.bitpacked" not in vortex.read_metadata(data, encodings=True)["encodings"]
    path = tmp_path / "p.vortex"
    path.write_bytes(data)
    assert vx.open(str(path)).scan().read_all().to_arrow_table().column("x").to_pylist() == values


def test_empty_morsel(tmp_path):
    data = vortex.write_vortex(_morsel("SELECT g AS i, CONCAT('x', CAST(g AS VARCHAR)) AS s "
                                       "FROM generate_series(1, 3) AS g WHERE g > 10"))
    path = tmp_path / "e.vortex"
    path.write_bytes(data)
    back = vx.open(str(path)).scan().read_all().to_arrow_table()
    assert back.num_rows == 0 and back.column_names == ["i", "s"]


# --- dictionary: per chunk, sorted values, kept only when it is smaller than the plain chunk ---

@pytest.mark.parametrize("expr, dict_expected", [
    ("NULLIF(CONCAT('w', CAST(g % 40 AS VARCHAR)), 'w0')", True),   # few strings, nulls in the codes
    ("CAST(CONCAT('b', CAST(g % 9 AS VARCHAR)) AS VARBINARY)", True),
    ("(g % 50) * 1000000007", True),                                 # few wide ints: 6-bit codes beat 36-bit FoR
    ("CAST(FROM_UNIXTIME((g % 30) * 8640000) AS DATE)", True),       # dict inside vortex.ext
    ("CASE WHEN g % 3 = 0 THEN NULL ELSE (g % 4) * 4000000000 END", True),
    ("CONCAT('u', CAST(g AS VARCHAR))", False),                      # every value distinct
    ("g", False),                                                    # sequential: FoR is smaller
    ("g % 16", False),                                               # 4-bit FoR already beats 4-bit codes + values
])
def test_dict_is_written_when_smaller(expr, dict_expected, tmp_path):
    morsel = _morsel(f"SELECT {expr} AS x FROM generate_series(1, 100000) AS g")
    want = morsel.to_arrow().column("x").to_pylist()
    data = vortex.write_vortex(morsel)
    path = tmp_path / "d.vortex"
    path.write_bytes(data)
    assert ("vortex.dict" in vortex.read_metadata(data, encodings=True)["encodings"]) == dict_expected
    reference = vx.open(str(path)).scan().read_all()
    assert reference.to_arrow_table().column("x").to_pylist() == want
    got = [v for b in vortex.read_vortex(data)["batches"] for v in b[0].to_pylist()]
    assert [g.decode() if type(g) is bytes and type(w) is str else g for g, w in zip(got, want)] == want
    if dict_expected:  # the values array of every dict chunk carries strict sortedness
        for chunk in reference.chunks():
            tree = chunk.display_tree()
            values = [line for line in tree.splitlines() if line.strip().startswith("values:")]
            assert values and all("strict]" in line for line in values), tree


# --- ALP: one (e, f) per chunk, patches for values that do not read back bit for bit (D13) ---

def _bits(values, fmt):
    return [None if v is None else struct.pack(fmt, v) for v in values]


_DECIMALS = [round((i * 7919 % 100_003) / 100 - 500, 2) for i in range(70_000)]
_SPECIALS = [float("nan"), float("inf"), float("-inf"), 1e300, 1 / 3, None]  # draken ingests -0.0 as +0.0


@pytest.mark.parametrize("dtype, values, alp_expected", [
    ("FLOAT64", _DECIMALS, True),
    ("FLOAT64", [v if i % 97 else _SPECIALS[i % 6] for i, v in enumerate(_DECIMALS)], True),  # patches + nulls
    ("FLOAT32", [round(v / 4, 1) for v in _DECIMALS], True),
    ("FLOAT64", [struct.unpack("<d", struct.pack("<Q", (i * 0x9E3779B97F4A7C15) % (1 << 62)))[0]
                 for i in range(1, 70_001)], False),                                          # full-mantissa noise
    ("FLOAT64", [i / 8 for i in range(70_000)], True),   # an aliasing sample stride would miss e = 3
    ("FLOAT64", [i / 5 for i in range(70_000)], True),
])
def test_alp_is_written_when_smaller(dtype, values, alp_expected, tmp_path):
    fmt = "<d" if dtype == "FLOAT64" else "<f"
    vector = vector_from_sequence(values, dtype=dtype)
    values = vector.to_pylist()  # what the column holds: float32 rounding, draken's canonical NaN
    data = vortex.write_vortex(Morsel.from_vectors(["x"], [vector]))
    assert ("vortex.alp" in vortex.read_metadata(data, encodings=True)["encodings"]) == alp_expected
    path = tmp_path / "a.vortex"
    path.write_bytes(data)
    assert _bits(vx.open(str(path)).scan().read_all().to_arrow_table().column("x").to_pylist(), fmt) == _bits(values, fmt)
    assert _bits([v for b in vortex.read_vortex(data)["batches"] for v in b[0].to_pylist()], fmt) == _bits(values, fmt)


# --- vortex.datetimeparts: days / seconds / subseconds, kept only when smaller than FoR ---

_EPOCH = datetime.datetime(1970, 1, 1)


def _micros(us):
    return [None if u is None else _EPOCH + datetime.timedelta(microseconds=u) for u in us]


@pytest.mark.parametrize("micros, parts_expected", [
    ([1_373_000_000_000_000 + i * 37_000_000 for i in range(70_000)], True),          # whole seconds, ~30 days
    ([None if i % 7 == 0 else -10**12 + i * 10**6 + 250_000 for i in range(70_000)], True),  # pre-1970: negative parts
    ([(i - 35_000) * 10**6 + 250_000 for i in range(70_000)], True),                  # crosses the epoch
    ([(i * 0x9E3779B97F4A7C15) % (35 * 365 * 86_400 * 10**6) for i in range(70_000)], False),  # random µs over 35 years
])
def test_datetimeparts_is_written_when_smaller(micros, parts_expected, tmp_path):
    vector = vector_from_sequence(_micros(micros), dtype="TIMESTAMP")
    want = [None if v is None else v.replace(tzinfo=None) for v in vector.to_pylist()]
    data = vortex.write_vortex(Morsel.from_vectors(["t"], [vector]))
    assert ("vortex.datetimeparts" in vortex.read_metadata(data, encodings=True)["encodings"]) == parts_expected
    path = tmp_path / "t.vortex"
    path.write_bytes(data)
    assert vx.open(str(path)).scan().read_all().to_arrow_table().column("t").to_pylist() == want
    got = [v for b in vortex.read_vortex(data)["batches"] for v in b[0].to_pylist()]
    assert [None if g is None else g.replace(tzinfo=None) for g in got] == want


def test_unsupported_type_is_refused_by_name():
    with pytest.raises(ValueError, match="column 'd' has draken type"):
        vortex.write_vortex(_morsel("SELECT CAST(1.5 AS DECIMAL(10,2)) AS d"))


# --- FSST: the remote posture only, on string chunks and dict values, kept only when smaller (D13) ---

_URL = "CONCAT('https://www.example.com/category/item?id=', CAST(g * 7919 % 1000003 AS VARCHAR), '&ref=search')"


@pytest.mark.parametrize("expr, shapes", [
    (_URL, {"x: vortex.fsst"}),                                                   # every value distinct
    ("NULLS_AND_EMPTIES", {"x: vortex.fsst"}),                                     # nulls and '' among them
    (f"CAST({_URL} AS VARBINARY)", {"x: vortex.fsst"}),
    ("CONCAT('https://www.example.com/category/', CAST(g % 3000 AS VARCHAR))",   # dict-shaped: FSST values
     {"x: vortex.dict", "values: vortex.fsst"}),
    ("CONCAT('w', CAST(g % 40 AS VARCHAR))", {"x: vortex.dict", "values: vortex.varbinview"}),  # too short
])
def test_fsst_is_written_when_smaller_on_the_remote_posture(expr, shapes, tmp_path):
    if expr == "NULLS_AND_EMPTIES":
        values = [None if g % 7 == 0 else "" if g % 5 == 0 else f"https://www.example.com/item?id={g * 7919 % 1000003}"
                  for g in range(1, 100001)]
        morsel = Morsel.from_vectors(["x"], [vector_from_sequence(values, dtype="VARCHAR")])
    else:
        morsel = _morsel(f"SELECT {expr} AS x FROM generate_series(1, 100000) AS g")
    want = morsel.to_arrow().column("x").to_pylist()
    local, remote = vortex.write_vortex(morsel), vortex.write_vortex(morsel, posture="remote")
    assert vortex.write_vortex(morsel, posture="local") == local
    assert "vortex.fsst" not in vortex.read_metadata(local, encodings=True)["encodings"]
    assert vortex.write_vortex(morsel, posture="remote") == remote  # training has no seed
    if "vortex.fsst" in str(shapes):
        assert len(remote) < len(local)
    path = tmp_path / "f.vortex"
    path.write_bytes(remote)
    reference = vx.open(str(path)).scan().read_all()
    assert reference.to_arrow_table().column("x").to_pylist() == want
    got = [v for b in vortex.read_vortex(remote)["batches"] for v in b[0].to_pylist()]
    assert [g.decode() if type(g) is bytes and type(w) is str else g for g, w in zip(got, want)] == want
    for chunk in reference.chunks():
        lines = {line.strip().split("(")[0] for line in chunk.display_tree().splitlines()}
        assert shapes <= lines, chunk.display_tree()


def test_posture_is_local_or_remote():
    morsel = _morsel("SELECT g AS x FROM generate_series(1, 10) AS g")
    with pytest.raises(ValueError, match="posture must be 'local' or 'remote'"):
        vortex.write_vortex(morsel, posture="storage")


# --- rugo's reader of vortex.stats zone tables (decode.cpp column_zone_bounds) ---

def _zone_bounds(values):
    out = []
    for z in range(0, len(values), ZONE):
        zone = [v for v in values[z:z + ZONE] if v is not None]
        if zone:
            out.append((min(zone), max(zone)))
    return out


def test_rugo_reads_the_zone_tables_it_writes(written):
    from rugo.rugo_native import read_vortex_zone_key_bounds

    source, data, _ = written
    for name in ("seq", "ints", "i8", "i16", "i32", "u8", "const"):
        assert read_vortex_zone_key_bounds(data, name) == _zone_bounds(source.column(name).to_pylist()), name
    assert read_vortex_zone_key_bounds(data, "nothing") is None  # no Min/Max recorded: no bounds
    assert read_vortex_zone_key_bounds(data, "word") is None  # strings: not read as integer bounds


def test_rugo_reads_reference_written_vortex_stats(tmp_path):
    """The reference writer's core2025.10.0 edition uses vortex.stats too."""
    import pyarrow as pa
    from rugo.rugo_native import read_vortex_zone_key_bounds

    values = [None if i % 9 == 0 else (i * 7919) % 100_003 - 50_000 for i in range(100_000)]
    path = tmp_path / "ref.vortex"
    vx.io.write(pa.table({"x": pa.array(values, pa.int64())}), str(path), edition="core2025.10.0")
    data = path.read_bytes()
    assert vortex.read_metadata(data)["layout"]["children"][0]["encoding"] == "vortex.stats"
    assert read_vortex_zone_key_bounds(data, "x") == _zone_bounds(values)
