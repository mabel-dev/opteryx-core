"""String columns the file declares REQUIRED: the decoder keeps the file's dictionary codes."""

import itertools
from collections import Counter

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import opteryx
from opteryx.connectors import DiskConnector
from rugo import rugo_native

# Files are immutable to the engine and cached by path, so every case needs its own.
_TABLE = itertools.count()
ROWS = 3000
LONG = [f"a value too long to be stored inline {i}" for i in range(ROWS)]
COLUMNS = {
    "shuffled": [LONG[i * 7919 % 50] for i in range(ROWS)],
    "sorted": [LONG[i // 100] for i in range(ROWS)],
    "short": ["ANR"[i % 3] for i in range(ROWS)],
    "with_empty": ["" if i % 4 == 0 else LONG[i % 5] for i in range(ROWS)],
    "only_empty": [""] * ROWS,
    "one_value": [LONG[0]] * ROWS,
}
# "spills" outgrows the writer's dictionary part way through the chunk, so plain pages follow
# dictionary pages.
SPILLS = {"dictionary_pagesize_limit": 2000, "data_page_size": 2000, "write_batch_size": 50}
COLUMNS["spills"] = [LONG[i % 10] if i < 500 else LONG[i] for i in range(ROWS)]
SPILLS_BACK = [LONG[i] if 500 < i < 700 else LONG[i % 10] for i in range(ROWS)]
COLUMNS["spills_repetitive"] = SPILLS_BACK


@pytest.fixture
def table(tmp_path, monkeypatch):
    def make(values, **options):
        name = f"t{next(_TABLE)}"
        path = tmp_path / "ws_required_strings" / name / "data.parquet"
        path.parent.mkdir(parents=True)
        schema = pa.schema([pa.field("id", pa.int64(), False), pa.field("v", pa.string(), False)])
        pq.write_table(
            pa.table([pa.array(range(len(values))), pa.array(values)], schema=schema), path, **options
        )
        monkeypatch.chdir(tmp_path)
        opteryx.register_workspace("ws_required_strings", DiskConnector)
        return f"ws_required_strings.{name}", path

    return make


def _rows(sql):
    return [
        tuple(morsel[i])
        for morsel in opteryx.session().execute_to_morsels(sql)
        for i in range(morsel.num_rows)
    ]


@pytest.mark.parametrize("page_version", ["1.0", "2.0"])
@pytest.mark.parametrize("name", COLUMNS)
def test_required_strings(table, name, page_version):
    values = COLUMNS[name]
    relation, path = table(values, row_group_size=1100, data_page_version=page_version,
                           **(SPILLS if "spills" in name else {}))
    if "spills" in name:
        encodings = pq.ParquetFile(path).metadata.row_group(0).column(1).encodings
        assert "PLAIN" in encodings and "RLE_DICTIONARY" in encodings

    assert [v for _, v in sorted(_rows(f"SELECT id, v FROM {relation}"))] == values
    # A masked read (the filter is on the other column).
    filtered = _rows(f"SELECT id, v FROM {relation} WHERE id > 1501")
    assert [v for _, v in sorted(filtered)] == values[1502:]
    # Two codes for one value would split its group.
    groups = _rows(f"SELECT v, COUNT(*) FROM {relation} GROUP BY v")
    assert sorted(groups) == sorted(Counter(values).items())
    wanted = values[7]
    assert _rows(f"SELECT COUNT(*) FROM {relation} WHERE v = '{wanted}'") == [(values.count(wanted),)]
    # Only the lengths are read.
    assert _rows(f"SELECT SUM(LENGTH(v)) FROM {relation}") == [(sum(map(len, values)),)]


@pytest.mark.parametrize("page_version", ["1.0", "2.0"])
@pytest.mark.parametrize("name", COLUMNS)
def test_required_strings_standalone_reader(table, name, page_version):
    values = COLUMNS[name]
    _, path = table(values, row_group_size=1100, data_page_version=page_version,
                           **(SPILLS if "spills" in name else {}))
    got = []
    for morsel in rugo_native.read_parquet(path.read_bytes(), ["id", "v"]):
        got += morsel.column("v").to_pylist()
    assert got == values
