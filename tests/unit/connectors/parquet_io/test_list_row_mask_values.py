"""A filtered engine read of a LIST column returns the selected rows' values.

The native scan decodes a LIST column under the row mask of a pushed filter;
decode_column.cpp's post-loop LIST filter keeps only the selected rows' levels
AND their values. It once compacted strings and dictionary indices but not the
fixed-width value buffers, so a selected row got values from the start of the
column (row 1501 read row 1's list) — silently.
"""

import io
import os
import sys

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "../../../.."))

import pytest

import pyarrow as pa  # test data only
import pyarrow.parquet as pq  # test data only

import draken  # noqa: F401 — must precede rugo native imports
import draken.draken_native as dn
from draken.morsels.morsel import Morsel

import opteryx
import rugo.parquet as rp

pytestmark = pytest.mark.usefixtures("allow_local_reads")

ROWS = 2000
LO, HI = 1500, 1510


def _rows(make):
    return [make(r) if r % 5 else None for r in range(ROWS)]


def _select(folder):
    got = []
    for morsel in opteryx.session().execute_to_morsels(
            f"SELECT id, v FROM '{folder}' WHERE id >= {LO} AND id < {HI}"):
        got.extend(zip(morsel.column("id").to_pylist(), morsel.column("v").to_pylist()))
    return sorted(got)


@pytest.mark.parametrize("element, make", [
    (pa.int64(), lambda r: [r, -r]),
    (pa.int32(), lambda r: [r, -r, r]),
    (pa.float64(), lambda r: [r / 4.0, -r / 4.0]),
    (pa.bool_(), lambda r: [r % 2 == 0, True]),
], ids=["int64", "int32", "float64", "bool"])
def test_filtered_list_column_keeps_the_selected_rows_values(tmp_path, element, make):
    values = _rows(make)
    buf = io.BytesIO()
    pq.write_table(pa.table({"id": list(range(ROWS)), "v": pa.array(values, pa.list_(element))}),
                   buf, data_page_size=1024, use_dictionary=False)
    (tmp_path / "a.parquet").write_bytes(buf.getvalue())
    assert _select(tmp_path) == [(i, values[i]) for i in range(LO, HI)]


@pytest.mark.parametrize("dictionary", [False, True])
def test_filtered_list_column_dictionary_and_plain(tmp_path, dictionary):
    values = _rows(lambda r: [r % 7, -(r % 7)])
    buf = io.BytesIO()
    pq.write_table(pa.table({"id": list(range(ROWS)), "v": pa.array(values, pa.list_(pa.int64()))}),
                   buf, data_page_size=1024, use_dictionary=dictionary)
    (tmp_path / "a.parquet").write_bytes(buf.getvalue())
    assert _select(tmp_path) == [(i, values[i]) for i in range(LO, HI)]


def test_filtered_vector_column_keeps_the_selected_rows_values(tmp_path):
    values = _rows(lambda r: [float(r), float(-r), 0.5])
    ids = dn.vector_int64_from_sequence(list(range(ROWS)))
    vec = dn.vector_fp16_from_sequence(values, 3)
    (tmp_path / "a.parquet").write_bytes(
        rp.write_parquet(Morsel.from_vectors(["id", "v"], [ids, vec]), max_page_bytes=1024))
    assert _select(tmp_path) == [(i, values[i]) for i in range(LO, HI)]


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
