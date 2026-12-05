"""The engine reads a parquet FINITE_VECTOR(n) of FLOAT16 as VECTOR(n) (ruling D-7).

rugo names the leaf `vector_fp16(n)`; the schema declares VECTOR(n) (VECTOR_FP16),
the footer gate admits only that n, and NativeParquetScanSource decodes the pool's
TAG_VECTOR_FP16 straight into the VECTOR_FP16 layout. A file of the folder that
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


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
