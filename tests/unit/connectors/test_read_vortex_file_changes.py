"""A local Vortex file changed between queries is read as it is now.

The scan keeps local files mapped across queries (rugo's LocalFileTable). A cached mapping of a
file since rewritten in place read past its new end and killed the process (SIGBUS); one since
replaced by a rename read the old file. Each query here must see the file as it is.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "..", "..", ".."))

import pyarrow as pa  # noqa: E402
import vortex as vx  # noqa: E402

import opteryx  # noqa: E402

pytestmark = pytest.mark.usefixtures("allow_local_reads")


def _write(path, n):
    vx.io.write(vx.array(pa.table({"x": pa.array(range(n), pa.int64())})), str(path))


def _count_and_max(path):
    sql = f"SELECT COUNT(*), MAX(x) FROM READ_VORTEX('{path}')"
    rows = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        rows.extend(zip(*[morsel.column(n).to_pylist() for n in morsel.column_names]))
    return rows[0]


def test_a_file_rewritten_or_replaced_between_queries_is_read_as_it_is_now(tmp_path):
    path = tmp_path / "s.vortex"
    _write(path, 2_000_000)
    assert _count_and_max(path) == (2_000_000, 1_999_999)
    _write(path, 10)   # rewritten in place, smaller: the old mapping runs past the end
    assert _count_and_max(path) == (10, 9)
    _write(path, 300_000)   # rewritten in place, larger
    assert _count_and_max(path) == (300_000, 299_999)
    _write(tmp_path / "t.vortex", 7)
    os.replace(tmp_path / "t.vortex", path)   # replaced: a new inode under the same name
    assert _count_and_max(path) == (7, 6)
