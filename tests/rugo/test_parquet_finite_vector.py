"""
Parquet FINITE_VECTOR <-> draken VECTOR_FP16 (ruling D-7,
docs/RAG_EMBEDDING_COLUMN_DESIGN.md §4.1 / §8).

rugo writes VECTOR_FP16 as FINITE_VECTOR(dimension) over a REQUIRED
FIXED_LEN_BYTE_ARRAY(2) FLOAT16 element, and reads a FINITE_VECTOR(n) of FLOAT16
back as VECTOR_FP16 of dimension n. The foreign-file tests take a file pyarrow
wrote as `list<halffloat not null>` (the same 3-level structure) and re-annotate
its group FINITE_VECTOR(n) in the footer, so the reader is checked against bytes
rugo's writer did not produce. pyarrow is a test oracle only.
"""

import io
import struct
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(REPO_ROOT))

import pyarrow as pa  # test oracle only
import pyarrow.parquet as pq  # test oracle only

import draken  # noqa: F401 — must precede rugo native imports
import draken.draken_native as dn
from draken.morsels.morsel import Morsel

import rugo.parquet as rp

DrakenType = dn.DrakenType

# Every value is exact in fp16: 2**-24 is the smallest subnormal, 65504 the largest finite.
VALUES = [
    [1.0, -2.25, 0.5],
    None,
    [65504.0, -0.0, 2.0 ** -24],
    [3.0, 4.0, 5.0],
    None,
]


def _morsel(name, vec):
    return Morsel.from_vectors([name], [vec])


def _read_column(data, name="v"):
    return [m.column(name.encode()) for m in rp.read_parquet(data)]


def _assert_fp16_column(cols, values, dimension):
    got = []
    for col in cols:
        assert col.type == DrakenType.VECTOR_FP16
        assert col._nb.logical_type_dimension == dimension
        got.extend(col.to_pylist())
    assert got == values


@pytest.mark.parametrize("compression", ["none", "zstd"])
def test_vector_fp16_round_trips_as_vector_fp16(compression):
    data = rp.write_parquet(_morsel("v", dn.vector_fp16_from_sequence(VALUES, 3)),
                            compression=compression)
    _assert_fp16_column(_read_column(data), VALUES, 3)


def test_vector_fp16_round_trips_across_row_groups():
    # 8-row row groups slice the element buffer per row group.
    values = [[float(r), float(-r), 0.25] if r % 3 else None for r in range(37)]
    data = rp.write_parquet(_morsel("v", dn.vector_fp16_from_sequence(values, 3)),
                            max_rows_per_row_group=8)
    assert rp.read_metadata(data).num_row_groups == 5
    _assert_fp16_column(_read_column(data), values, 3)


def test_vector_fp16_round_trips_at_embedding_dimension():
    values = [[((r * 384 + k) % 2048) / 8.0 for k in range(384)] for r in range(20)]
    values[7] = None
    data = rp.write_parquet(_morsel("v", dn.vector_fp16_from_sequence(values, 384)))
    _assert_fp16_column(_read_column(data), values, 384)


def test_vector_fp16_schema_reports_the_dimension():
    data = rp.write_parquet(_morsel("v", dn.vector_fp16_from_sequence(VALUES, 3)))
    (col,) = rp.read_metadata(data).schema_columns
    assert col.logical_type == "vector_fp16(3)"
    assert col.nullable


@pytest.mark.parametrize("bad", [float("inf"), float("-inf"), float("nan")])
def test_non_finite_element_is_a_write_error(bad):
    vec = dn.vector_fp16_from_sequence([[1.0, 2.0], [3.0, bad]], 2)
    with pytest.raises(ValueError, match="row 1 holds a NaN or infinite element"):
        rp.write_parquet(_morsel("v", vec))


# ---------------------------------------------------------------------------
# Files rugo did not write
# ---------------------------------------------------------------------------

# pyarrow's schema element for the group `v`: repetition OPTIONAL, name "v",
# num_children 1, converted_type LIST, logicalType { LIST {} } (thrift compact).
_PA_LIST_GROUP = b"\x35\x02\x18\x01v\x15\x02\x15\x06\x4c\x3c\x00\x00"


def _zigzag_varint(n):
    n = (n << 1) ^ (n >> 31)
    out = bytearray()
    while n >= 0x80:
        out.append((n & 0x7F) | 0x80)
        n >>= 7
    out.append(n)
    return bytes(out)


def _fv_group(dimension):
    """The same group annotated FINITE_VECTOR(dimension): union member 20,
    FiniteVectorType{1: num_elements} — byte for byte what rugo's writer emits."""
    return (_PA_LIST_GROUP[:-3] + b"\x0c" + _zigzag_varint(20) + b"\x15"
            + _zigzag_varint(dimension) + b"\x00\x00")


def _swap_footer(data, old, new):
    """Replace one schema-element byte run in the footer. Pages are untouched:
    only the footer changes size, so its length is rewritten."""
    footer_len = struct.unpack("<I", data[-8:-4])[0]
    start = len(data) - 8 - footer_len
    footer = data[start:-8]
    assert footer.count(old) == 1, "footer layout is not the expected one"
    footer = footer.replace(old, new)
    return data[:start] + footer + struct.pack("<I", len(footer)) + b"PAR1"


def _as_finite_vector(data, dimension):
    return _swap_footer(data, _PA_LIST_GROUP, _fv_group(dimension))


def _pyarrow_fp16_lists(rows, use_dictionary):
    typ = pa.list_(pa.field("element", pa.float16(), nullable=False))
    arr = pa.array([None if r is None else [pa.scalar(x, pa.float16()) for x in r]
                    for r in rows], type=typ)
    buf = io.BytesIO()
    pq.write_table(pa.table({"v": arr}), buf, use_dictionary=use_dictionary,
                   compression="none")
    return buf.getvalue()


@pytest.mark.parametrize("use_dictionary", [False, True])
def test_reads_a_foreign_finite_vector_file(use_dictionary):
    data = _as_finite_vector(_pyarrow_fp16_lists(VALUES, use_dictionary), 3)
    (col,) = rp.read_metadata(data).schema_columns
    assert col.logical_type == "vector_fp16(3)"
    _assert_fp16_column(_read_column(data), VALUES, 3)


def _halves(rows):
    """Round each element to the fp16 value pyarrow will store, so the expected
    rows compare exactly."""
    return [None if r is None else [struct.unpack("<e", struct.pack("<e", x))[0] for x in r]
            for r in rows]


# 16-element rows over ~4000 distinct halves: a 256-byte dictionary page holds 128
# entries, so pyarrow falls back to PLAIN part way through the chunk, and 512-byte
# data pages split it into many pages.
_MANY = _halves([None if r % 7 == 3 else [((r * 16 + k) * 37 % 8000 - 4000) / 4096.0
                                          for k in range(16)] for r in range(400)])


@pytest.mark.parametrize("options", [
    dict(use_dictionary=True, dictionary_pagesize_limit=256, data_page_size=512),
    dict(use_dictionary=False, use_byte_stream_split=True, data_page_size=512),
    dict(use_dictionary=False, data_page_size=512),
], ids=["dictionary-then-plain", "byte-stream-split", "plain-many-pages"])
def test_reads_a_foreign_finite_vector_file_over_many_pages(options):
    typ = pa.list_(pa.field("element", pa.float16(), nullable=False))
    arr = pa.array([None if r is None else [pa.scalar(x, pa.float32()).cast(pa.float16())
                                            for x in r] for r in _MANY], type=typ)
    buf = io.BytesIO()
    pq.write_table(pa.table({"v": arr}), buf, compression="none", **options)
    data = _as_finite_vector(buf.getvalue(), 16)
    _assert_fp16_column(_read_column(data), _MANY, 16)


def test_vector_fp16_round_trips_over_many_pages():
    data = rp.write_parquet(_morsel("v", dn.vector_fp16_from_sequence(_MANY, 16)),
                            max_page_bytes=512)
    _assert_fp16_column(_read_column(data), _MANY, 16)


def test_finite_vector_row_of_wrong_length_is_an_error():
    data = _as_finite_vector(_pyarrow_fp16_lists([[1.0, 2.0, 3.0], [4.0, 5.0]], False), 3)
    with pytest.raises(ValueError, match=r"FINITE_VECTOR\(3\): row 1 holds 2 elements"):
        _read_column(data)


def test_finite_vector_empty_row_is_an_error():
    data = _as_finite_vector(_pyarrow_fp16_lists([[1.0, 2.0, 3.0], []], False), 3)
    with pytest.raises(ValueError, match=r"FINITE_VECTOR\(3\): row 1 is an empty vector"):
        _read_column(data)


# ---------------------------------------------------------------------------
# rugo's own pages, edited in place. rugo writes levels as RLE runs, which the reader
# decides without expanding (VectorRowsFromLevelRuns); these are pages it must not
# decide that way, and must read, or refuse, exactly as the level walk does.
# ---------------------------------------------------------------------------

_ROW_16_RLE = b"\x02\x00\x1e\x01"  # repetition levels of a 16-element row: 0, then 15 x 1
_ROW_16_PACKED = b"\x85\x00\xfe\xff"  # the same 16 levels bit-packed (a padded varint header)


@pytest.mark.parametrize("position", [0.0, 0.5, 1.0], ids=["first", "middle", "last"])
def test_bit_packed_levels_part_way_through_a_chunk(position):
    data = rp.write_parquet(_morsel("v", dn.vector_fp16_from_sequence(_MANY, 16)),
                            compression="none", max_page_bytes=512)
    found = [i for i in range(len(data)) if data.startswith(_ROW_16_RLE * 2, i)]
    assert len(found) > 100
    at = found[round(position * (len(found) - 1))]
    data = data[:at] + _ROW_16_PACKED + data[at + 4:]
    _assert_fp16_column(_read_column(data), _MANY, 16)


# One page holding [vector, null, vector, vector], and its two level streams.
_REP = b"\x0c\x00\x00\x00" + b"\x02\x00\x04\x01" + b"\x04\x00\x04\x01" + b"\x02\x00\x04\x01"
_DEF = b"\x06\x00\x00\x00" + b"\x06\x02" + b"\x02\x00" + b"\x0c\x02"


def _edited_page(rep=_REP, definition=_DEF):
    assert (len(rep), len(definition)) == (len(_REP), len(_DEF))
    rows = [[1.0, 2.0, 3.0], None, [4.0, 5.0, 6.0], [7.0, 8.0, 9.0]]
    data = rp.write_parquet(_morsel("v", dn.vector_fp16_from_sequence(rows, 3)),
                            compression="none")
    assert data.count(_REP + _DEF) == 1, "page layout is not the expected one"
    return data.replace(_REP + _DEF, rep + definition)


@pytest.mark.parametrize("rep, definition, message", [
    # Row 0 has one element, row 1 two.
    (_REP[:4] + b"\x04\x00\x02\x01" + _REP[8:], _DEF, "row 0 holds 1 elements"),
    # The last row starts late: row 2 has four elements, row 3 two.
    (_REP[:10] + b"\x06\x01\x02\x00\x02\x01", _DEF, "row 2 holds more than 3 elements"),
    # Row 0's elements are at the level of an empty list.
    (_REP, _DEF[:4] + b"\x06\x01" + _DEF[6:], "row 0 is an empty vector"),
    # A definition level above the column's maximum.
    (_REP, _DEF[:4] + b"\x06\x03" + _DEF[6:], "row 0 is an empty vector"),
])
def test_malformed_vector_levels_are_refused(rep, definition, message):
    with pytest.raises(ValueError, match=message):
        _read_column(_edited_page(rep, definition))


@pytest.mark.parametrize("rep, definition", [
    (b"\xff\xff\xff\xff" + _REP[4:], _DEF),
    (_REP, b"\xff\xff\xff\x7f" + _DEF[4:]),
    (_REP, _DEF[:8] + b"\x02\x02"),  # the runs stop short of the page
], ids=["repetition-length", "definition-length", "short-runs"])
def test_level_streams_that_do_not_cover_the_page_are_refused(rep, definition):
    with pytest.raises((ValueError, RuntimeError)):
        _read_column(_edited_page(rep, definition))


def test_a_smaller_declared_dimension_is_refused():
    data = _swap_footer(_edited_page(), _fv_group(3), _fv_group(2))
    with pytest.raises(ValueError, match=r"FINITE_VECTOR\(2\): row 0 holds more than 2 elements"):
        _read_column(data)


def test_finite_vector_of_other_element_type_reads_as_array():
    """Only FLOAT16 maps to VECTOR_FP16; any other element type is the ARRAY it is."""
    typ = pa.list_(pa.field("element", pa.float32(), nullable=False))
    buf = io.BytesIO()
    pq.write_table(pa.table({"v": pa.array([[1.0, 2.0], None], type=typ)}), buf,
                   compression="none")
    data = _as_finite_vector(buf.getvalue(), 2)
    (col,) = _read_column(data)
    assert col.type == DrakenType.ARRAY
    assert col.to_pylist() == [[1.0, 2.0], None]


# ---------------------------------------------------------------------------
# The column patcher (DROP / RENAME COLUMN) and row-group append carry it
# ---------------------------------------------------------------------------


def _two_columns(values, dimension=3):
    vec = dn.vector_fp16_from_sequence(values, dimension)
    ids = dn.vector_int64_from_sequence(list(range(len(values))))
    return rp.write_parquet(Morsel.from_vectors(["id", "v"], [ids, vec]))


def test_patch_rename_and_drop_keep_the_vector():
    data = rp.patch_columns(_two_columns(VALUES), drop=["id"], rename={"v": "emb"})
    (col,) = rp.read_metadata(data).schema_columns
    assert (col.name, col.logical_type) == ("emb", "vector_fp16(3)")
    _assert_fp16_column(_read_column(data, "emb"), VALUES, 3)


def test_patch_drop_beside_the_vector():
    data = rp.patch_columns(_two_columns(VALUES), drop=["v"])
    assert [c.name for c in rp.read_metadata(data).schema_columns] == ["id"]


def test_append_row_groups_carries_the_vector():
    more = [[7.0, 8.0, 9.0], None]
    data = rp.append_row_groups(_two_columns(VALUES), _two_columns(more))
    _assert_fp16_column(_read_column(data), VALUES + more, 3)


def test_append_refuses_a_different_dimension():
    with pytest.raises(RuntimeError, match="not declared the way the first source declares it"):
        rp.append_row_groups(_two_columns(VALUES), _two_columns([[1.0, 2.0]], 2))


def test_patch_refuses_finite_vector_of_another_element_type():
    typ = pa.list_(pa.field("element", pa.float32(), nullable=False))
    buf = io.BytesIO()
    pq.write_table(pa.table({"v": pa.array([[1.0, 2.0]], type=typ)}), buf, compression="none")
    data = _as_finite_vector(buf.getvalue(), 2)
    with pytest.raises(RuntimeError, match="only FLOAT16 elements can be re-declared"):
        rp.patch_columns(data, rename={"v": "w"})


# ---------------------------------------------------------------------------
# What rugo writes, as an outside reader sees it
# ---------------------------------------------------------------------------


def test_pyarrow_cannot_open_finite_vector():
    """Tripwire: pyarrow 25 doesn't know FINITE_VECTOR. It decodes it as Undefined
    and refuses the group instead of falling back to the ConvertedType LIST. The file
    is what the spec defines, so rugo doesn't work around it (D-7). When this fails,
    pyarrow reads FINITE_VECTOR: make it a direct oracle (read rugo's file straight
    into pyarrow) and delete the footer-swap tests."""
    data = rp.write_parquet(_morsel("v", dn.vector_fp16_from_sequence(VALUES, 3)))
    with pytest.raises(OSError, match="Logical type Undefined cannot be applied to group node"):
        pq.ParquetFile(io.BytesIO(data))


def test_written_bytes_are_a_float16_list_apart_from_the_annotation():
    """Swap rugo's FINITE_VECTOR(3) group back to LIST and pyarrow reads the rest:
    the leaf is a REQUIRED FLBA(2) FLOAT16 and the pages decode to the values."""
    written = rp.write_parquet(_morsel("v", dn.vector_fp16_from_sequence(VALUES, 3)),
                               compression="none")
    data = _swap_footer(written, _fv_group(3), _PA_LIST_GROUP)
    pf = pq.ParquetFile(io.BytesIO(data))
    leaf = pf.schema.column(0)
    assert leaf.path == "v.list.element"
    assert leaf.physical_type == "FIXED_LEN_BYTE_ARRAY"
    assert leaf.length == 2
    assert str(leaf.logical_type) == "Float16"
    assert leaf.max_definition_level == 2  # optional vector + repeated; element REQUIRED
    assert leaf.max_repetition_level == 1
    got = [None if r is None else [float(x) for x in r]
           for r in pf.read().column("v").to_pylist()]
    assert got == VALUES


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()


# ── vectors_as_lists: for a table format with no vector type ────────────────


def _as_lists(vec, **options):
    out = io.BytesIO()
    with rp.open_parquet_writer(out.write, vectors_as_lists=True, **options) as writer:
        writer.write_row_group(_morsel("v", vec))
    return out.getvalue()


@pytest.mark.parametrize("compression", ["none", "zstd"])
def test_vectors_as_lists_are_an_ordinary_list_of_floats(compression):
    data = _as_lists(dn.vector_fp16_from_sequence(VALUES, 3), compression=compression, field_ids={"v": (7, 8)})
    file = pq.ParquetFile(io.BytesIO(data))
    field = file.schema_arrow.field("v")
    assert field.type.value_type == pa.float32() and not field.type.value_field.nullable
    assert field.metadata[b"PARQUET:field_id"] == b"7"
    assert field.type.value_field.metadata[b"PARQUET:field_id"] == b"8"
    assert file.read()["v"].to_pylist() == VALUES
    assert [row for column in _read_column(data) for row in column.to_pylist()] == VALUES


@pytest.mark.parametrize("dimension", [1, 3, 8, 13])
def test_every_finite_half_is_exact_as_a_float(dimension):
    halves = [bits for bits in range(1 << 16) if bits & 0x7C00 != 0x7C00]
    halves += [0] * (-len(halves) % dimension)
    values = struct.unpack(f"<{len(halves)}e", struct.pack(f"<{len(halves)}H", *halves))
    rows = [list(values[i : i + dimension]) for i in range(0, len(values), dimension)]
    data = _as_lists(dn.vector_fp16_from_sequence(rows, dimension))
    read = [x for row in pq.read_table(io.BytesIO(data))["v"].to_pylist() for x in row]
    assert struct.pack(f"<{len(read)}e", *read) == struct.pack(f"<{len(halves)}H", *halves)
