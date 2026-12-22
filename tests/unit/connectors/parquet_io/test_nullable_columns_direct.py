"""Null placement for columns the parquet decoder hands over as present values only."""

import itertools

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import opteryx
from opteryx.connectors import DiskConnector

# Files are immutable to the engine and cached by path, so every case needs its own.
_TABLE = itertools.count()
ROWS = 1000
LONG = [f"a value too long to be stored inline {i}" for i in range(ROWS)]
# Row patterns that cross, fill and empty the 64-row validity words.
PATTERNS = {
    "sprinkled": lambda i: i % 7 == 3,
    "whole_words": lambda i: (i // 64) % 2 == 1,
    "runs": lambda i: (i // 50) % 3 == 0,
    "all_but_last": lambda i: i != ROWS - 1,
    "all": lambda i: True,
}


def _read(tmp_path, monkeypatch, values, arrow_type, where="", **write_options):
    name = f"t{next(_TABLE)}"
    data_dir = tmp_path / "ws_nullable_direct" / name
    data_dir.mkdir(parents=True)
    table = pa.table({"id": pa.array(range(len(values))), "v": pa.array(values, arrow_type)})
    pq.write_table(table, data_dir / "data.parquet", **write_options)
    monkeypatch.chdir(tmp_path)
    opteryx.register_workspace("ws_nullable_direct", DiskConnector)
    rows = []
    sql = f"SELECT id, v FROM ws_nullable_direct.{name} {where}"
    for morsel in opteryx.session().execute_to_morsels(sql):
        rows += zip(morsel.column(b"id").to_pylist(), morsel.column(b"v").to_pylist())
    return [v for _, v in sorted(rows, key=lambda row: row[0])]


@pytest.mark.parametrize("is_null", PATTERNS.values(), ids=PATTERNS)
@pytest.mark.parametrize(
    "arrow_type, make",
    [
        (pa.string(), lambda i: LONG[i]),
        (pa.string(), lambda i: str(i)),
        (pa.int8(), lambda i: i % 100),
        (pa.int16(), lambda i: i),
        (pa.int32(), lambda i: i),
        (pa.int64(), lambda i: i),
        (pa.bool_(), lambda i: i % 3 == 0),
    ],
    ids=["long", "short", "int8", "int16", "int32", "int64", "bool"],
)
def test_nulls_land_on_their_rows(tmp_path, monkeypatch, arrow_type, make, is_null):
    values = [None if is_null(i) else make(i) for i in range(ROWS)]
    got = _read(tmp_path, monkeypatch, values, arrow_type, use_dictionary=False, row_group_size=333)
    assert got == values


def test_filtered_nullable_strings(tmp_path, monkeypatch):
    values = [None if i % 5 == 0 else LONG[i] for i in range(ROWS)]
    got = _read(tmp_path, monkeypatch, values, pa.string(), "WHERE id > 501", use_dictionary=False)
    assert got == values[502:]


@pytest.mark.parametrize("dictionary", [True, False])
@pytest.mark.parametrize(
    "arrow_type, element",
    [
        (pa.string(), lambda i: LONG[i % 20]),
        (pa.string(), lambda i: str(i % 20)),
        (pa.binary(), lambda i: bytes([i % 256, 255])),
        (pa.int8(), lambda i: i % 100),
        (pa.float64(), lambda i: i / 4),
    ],
    ids=["long", "short", "binary", "int8", "float64"],
)
def test_lists(tmp_path, monkeypatch, arrow_type, element, dictionary):
    def row(i):
        if i % 11 == 0:
            return None
        return [None if (i + k) % 6 == 0 else element(i + k) for k in range(i % 4)]

    values = [row(i) for i in range(ROWS)]
    got = _read(tmp_path, monkeypatch, values, pa.list_(arrow_type),
                use_dictionary=dictionary, row_group_size=333)
    assert got == values


def test_nested_lists(tmp_path, monkeypatch):
    values = [None if i % 9 == 0 else [[LONG[i], None], None, []][: i % 4] for i in range(ROWS)]
    got = _read(tmp_path, monkeypatch, values, pa.list_(pa.list_(pa.string())), row_group_size=333)
    assert got == values


@pytest.mark.parametrize("dictionary", [True, False])
@pytest.mark.parametrize(
    "arrow_type, row",
    [(pa.string(), lambda i: ""), (pa.list_(pa.string()), lambda i: ["", None][: i % 3])],
    ids=["string", "list"],
)
def test_empty_strings_are_not_null(tmp_path, monkeypatch, arrow_type, row, dictionary):
    """No value has any bytes, so there is no arena to point into."""
    values = [None if i % 4 == 0 else row(i) for i in range(ROWS)]
    got = _read(tmp_path, monkeypatch, values, arrow_type, use_dictionary=dictionary)
    assert got == values


def test_empty_strings_in_lists_compare_equal(tmp_path, monkeypatch):
    got = _read(tmp_path, monkeypatch, [[""], ["x"], [None]], pa.list_(pa.string()),
                "WHERE '' = ANY(v)", use_dictionary=False)
    assert got == [[""]]
