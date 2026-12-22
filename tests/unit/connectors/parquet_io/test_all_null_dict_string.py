"""An all-null string column written with a dictionary: codes, but no dictionary entries."""

import pyarrow as pa
import pyarrow.parquet as pq

import opteryx
from opteryx.connectors import DiskConnector


def test_all_null_dictionary_string_reads_as_nulls(tmp_path, monkeypatch):
    data_dir = tmp_path / "ws_all_null_dict" / "t"
    data_dir.mkdir(parents=True)
    path = data_dir / "data.parquet"
    table = pa.table({"id": pa.array(range(6)), "s": pa.array([None] * 6, pa.string())})
    pq.write_table(table, path, use_dictionary=True)
    assert "RLE_DICTIONARY" in pq.ParquetFile(path).metadata.row_group(0).column(1).encodings

    monkeypatch.chdir(tmp_path)
    opteryx.register_workspace("ws_all_null_dict", DiskConnector)
    rows = []
    for morsel in opteryx.session().execute_to_morsels("SELECT id, s FROM ws_all_null_dict.t"):
        rows += zip(morsel.column(b"id").to_pylist(), morsel.column(b"s").to_pylist())
    assert sorted(rows) == [(i, None) for i in range(6)]
