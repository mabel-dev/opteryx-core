"""
The whole-file local mmap cache (rugo io_pipeline.hpp, LocalFileTable + MappingReaper).

With the cache on, a row group's chunks are read through its file's one whole-file mapping, held by the
process file table; a mapping the table evicts is unmapped by the native reaper thread, off the query path.
Each scan reports the row groups it read through that mapping (io_scan_diagnostics
`whole_file_mapped_row_groups`).

What is checked, in a fresh process per case (RUGO_LOCAL_MMAP_CACHE is read once per process):

  * the answers are unchanged, back to back;
  * a cache-off process maps no file whole;
  * a cache-on process does (small-chunk pread off, so these small files are read through the mapping).
"""

import os
import subprocess
import sys
import tempfile
import textwrap

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../../.."))
N_FILES = 6
ROWS = 20_000

_SCRIPT = textwrap.dedent(
    """
    import json, os, sys
    sys.path.insert(0, {repo!r})
    import opteryx
    from opteryx.connectors import DiskConnector
    os.chdir({tmp!r})
    opteryx.register_workspace("ws_reap", DiskConnector)
    sql = "SELECT COUNT(*), SUM(k), SUM(LENGTH(s)) FROM ws_reap.t"
    answers = []
    mapped = []
    for _ in range(3):  # back to back
        s = opteryx.session()
        rows = []
        for m in s.execute_to_morsels(sql):
            rows.extend(zip(*[m.column(c).to_pylist() for c in m.column_names]))
        answers.append(rows)
        mapped.append(sum(d["whole_file_mapped_row_groups"] for d in s.telemetry["io_scan_diagnostics"]))
    print(json.dumps(dict(answers=answers, mapped=mapped)))
    """
)


@pytest.fixture(scope="module")
def data_dir():
    tmp = tempfile.mkdtemp()
    d = os.path.join(tmp, "ws_reap", "t")
    os.makedirs(d)
    for i in range(N_FILES):
        tbl = pa.table(
            {
                "k": pa.array(range(i * ROWS, (i + 1) * ROWS), type=pa.int64()),
                "s": pa.array([("x" * (j % 40)) for j in range(ROWS)], type=pa.string()),
            }
        )
        pq.write_table(tbl, os.path.join(d, f"f{i}.parquet"), row_group_size=ROWS // 2, compression="snappy")
    return tmp


def _expected():
    total_rows = N_FILES * ROWS
    sum_k = sum(range(total_rows))
    sum_len = N_FILES * sum(j % 40 for j in range(ROWS))
    return [[total_rows, sum_k, sum_len]]


def _run(data_dir, env):
    import json

    # Chunk cache off: a cached chunk is decoded without reading, or mapping, its file.
    e = dict(os.environ, PYTHONDONTWRITEBYTECODE="1", CHUNK_CACHE_MEMORY_PERCENT="0", **env)
    out = subprocess.run(
        [sys.executable, "-c", _SCRIPT.format(repo=REPO, tmp=data_dir)],
        capture_output=True, text=True, env=e, timeout=300,
    )
    assert out.returncode == 0, out.stderr[-2000:]
    return json.loads(out.stdout.strip().splitlines()[-1])


def _assert_answers(res):
    want = [tuple(_expected()[0])]
    for a in res["answers"]:
        assert [tuple(r) for r in a] == want, res["answers"]


def test_cache_off_maps_nothing_per_pipeline(data_dir):
    res = _run(data_dir, {"RUGO_LOCAL_MMAP_CACHE": "0", "RUGO_PREAD_SMALL_CHUNKS": "0"})
    _assert_answers(res)
    assert res["mapped"] == [0, 0, 0], res


def test_cache_on_reads_through_the_whole_file_mapping(data_dir):
    res = _run(data_dir, {"RUGO_LOCAL_MMAP_CACHE": "1", "RUGO_PREAD_SMALL_CHUNKS": "0"})
    _assert_answers(res)
    assert all(n > 0 for n in res["mapped"]), res
