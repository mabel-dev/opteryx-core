"""The engine reads a parquet FINITE_VECTOR(n) of FLOAT16 as VECTOR(n) (ruling D-7).

rugo names the leaf `vector_fp16(n)`; the schema declares VECTOR(n) (VECTOR_FP16),
the footer gate admits only that n, and the decode worker hands NativeParquetScanSource
finished VECTOR_FP16 buffers (DK_VECTOR_FP16). A file of the folder that
lacks the column reads it as NULL. rugo writes every file here.
"""

import os
import sys

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "../../../.."))

import pytest

import draken  # noqa: F401 — must precede rugo native imports
import draken.draken_native as dn
from draken.morsels.morsel import Morsel

import opteryx
import rugo.parquet as rp

pytestmark = pytest.mark.usefixtures("allow_local_reads")

# Every value is exact in fp16.
VALUES = [[1.0, -2.25, 0.5], None, [65504.0, -0.0, 2.0 ** -24], [3.0, 4.0, 5.0], None]


def _write(path, columns):
    names = list(columns)
    with open(path, "wb") as f:
        f.write(rp.write_parquet(Morsel.from_vectors(names, [columns[n] for n in names])))


def _vectors(values, dimension=3):
    return dn.vector_fp16_from_sequence(values, dimension)


def _ids(start, n):
    return dn.vector_int64_from_sequence(list(range(start, start + n)))


def _engine(sql):
    session = opteryx.session()
    rows, types = [], set()
    for morsel in session.execute_to_morsels(sql):
        if morsel.num_rows == 0:
            continue
        vec = morsel.column("v")
        types.add((vec.type, vec._nb.logical_type_dimension))
        rows.extend(zip(morsel.column("id").to_pylist(), vec.to_pylist()))
    assert set(session.telemetry["scan_sources"].values()) == {"NativeParquetScanSource"}
    return sorted(rows), types


def test_engine_reads_finite_vector_as_vector_fp16(tmp_path):
    _write(tmp_path / "a.parquet", {"id": _ids(0, len(VALUES)), "v": _vectors(VALUES)})
    rows, types = _engine(f"SELECT id, v FROM '{tmp_path}'")
    assert rows == list(enumerate(VALUES))
    assert types == {(dn.DrakenType.VECTOR_FP16, 3)}


@pytest.mark.parametrize("predicate, keep", [
    ("id % 7 = 0", lambda i: i % 7 == 0),
    ("id = 1234", lambda i: i == 1234),
    ("id >= 2990", lambda i: i >= 2990),
    ("id < 0", lambda i: False),
    ("id >= 0", lambda i: True),
])
@pytest.mark.parametrize("nulls", [True, False])
def test_engine_filters_the_vector_with_its_row(tmp_path, predicate, keep, nulls):
    # Rows kept and dropped, over many pages. With no nulls the decoded buffer itself
    # becomes the column, unless the filter left it mostly empty.
    values = [None if nulls and i % 5 == 2 else [float(i % 2000), 0.5, float(-(i % 100))]
              for i in range(3000)]
    morsel = Morsel.from_vectors(["id", "v"], [_ids(0, 3000), _vectors(values)])
    (tmp_path / "a.parquet").write_bytes(rp.write_parquet(morsel, max_page_bytes=1024))
    rows, _ = _engine(f"SELECT id, v FROM '{tmp_path}' WHERE {predicate}")
    assert rows == [(i, v) for i, v in enumerate(values) if keep(i)]


def test_engine_reads_null_from_a_file_without_the_column(tmp_path):
    # `a_new` names the folder's schema; `b_old` was written before `v` existed.
    _write(tmp_path / "a_new.parquet", {"id": _ids(0, len(VALUES)), "v": _vectors(VALUES)})
    _write(tmp_path / "b_old.parquet", {"id": _ids(100, 4)})
    rows, types = _engine(f"SELECT id, v FROM '{tmp_path}'")
    assert rows == list(enumerate(VALUES)) + [(i, None) for i in range(100, 104)]
    assert types == {(dn.DrakenType.VECTOR_FP16, 3)}


def test_engine_refuses_a_file_of_another_dimension(tmp_path):
    _write(tmp_path / "a.parquet", {"id": _ids(0, 2), "v": _vectors([[1.0, 2.0, 3.0], None])})
    _write(tmp_path / "b.parquet", {"id": _ids(10, 1), "v": _vectors([[1.0, 2.0]], 2)})
    with pytest.raises(Exception, match=r"vector_fp16\(2\)"):
        _engine(f"SELECT id, v FROM '{tmp_path}'")


def test_mostly_null_wide_vector_scans(tmp_path):
    # A null vector costs the file only its levels but decodes to n half-floats. When
    # vectors went through the scan's MemoryPool this shape exhausted it
    # (public.security.nvd_vulnerabilities.description_embedding, Dec 2026).
    # 200,000 rows x 1024 x 2 bytes is ~400 MB decoded.
    rows, dim = 200_000, 1024
    filled = [0.5] * dim
    values = [filled if i % 1000 == 0 else None for i in range(rows)]
    _write(tmp_path / "a.parquet", {"id": _ids(0, rows), "v": _vectors(values, dim)})
    session = opteryx.session()
    sql = f"SELECT COUNT(v IS NOT NULL) AS c, COUNT(v) AS n, COUNT(*) AS t FROM '{tmp_path}'"
    morsel = next(m for m in session.execute_to_morsels(sql) if m.num_rows)
    out = [{k: morsel.column(k).to_pylist()[0] for k in ("c", "n", "t")}]
    assert out[0]["c"] == rows
    assert out[0]["n"] == rows // 1000
    assert out[0]["t"] == rows


def test_pool_column_bytes_counts_vector_fp16_dense():
    from opteryx.connectors.parquet_io.pool_reader import _pool_column_bytes

    # Ordinary columns keep the footer's figure.
    assert _pool_column_bytes(b"STRING", 1234, 10_000) == 1234
    assert _pool_column_bytes("int64", -1, 10_000) == 0
    # vector_fp16(n): rows x n x 2 bytes plus a validity bitmap, whatever the footer says.
    assert _pool_column_bytes(b"vector_fp16(1024)", 4096, 100_000) == 100_000 * 1024 * 2 + 12_500
    assert _pool_column_bytes("vector_fp16(3)", 10**9, 10) == 10**9


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
