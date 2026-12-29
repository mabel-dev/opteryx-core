"""OPTIMIZE moves existing files to the current "storage" write profile (compaction rule D).

A file whose footer lacks the current `rugo.write_profile` is rewritten when no other rule has
work, in relations with a float column only. A rewrite that chose no ALP still counts as done.
"""

import os
import random
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import pyarrow.parquet as pq  # oracle only

import opteryx
from opteryx.connectors import register_workspace
from opteryx.connectors.local_store_connector import LocalStoreConnector
from opteryx.connectors.parquet_io.parquet_writer import storage_profile_is_current
from rugo.parquet import STORAGE_PROFILE_VERSION, WRITE_PROFILE_KEY


@pytest.fixture
def ws(tmp_path):
    name = f"sp{os.getpid()}"
    register_workspace(name, lambda **kw: LocalStoreConnector(store_root=str(tmp_path), **kw))
    return name, str(tmp_path)


def _q(sql):
    session = opteryx.session()
    rows = []
    for m in session.execute_to_morsels(sql):
        rows.extend(zip(*[m.column(n).to_pylist() for n in m.column_names]))
    session.close()
    return sorted(rows)


def _data_files(root):
    return sorted(os.path.join(d, f) for d, _, fs in os.walk(root) for f in fs
                  if f.startswith("data-") and f.endswith(".parquet"))


def _profile(path):
    return pq.ParquetFile(path).metadata.metadata[WRITE_PROFILE_KEY.encode()].decode()


@pytest.mark.parametrize("column,values,alp", [
    ("DOUBLE", [round(random.Random(i).uniform(0, 1000), 2) for i in range(3000)], True),
    ("DOUBLE", [1.5] * 3000, False),  # a dictionary stays smaller; still upgraded only once
    ("ARRAY<DOUBLE>", [[1.25], [2.5]], None),
])
def test_optimize_upgrades_a_fast_file_once(ws, column, values, alp):
    name, root = ws
    rel = f"{name}.t"
    _q(f"CREATE TABLE {rel} (a BIGINT, f {column})")
    _q(f"INSERT INTO {rel} VALUES " + ", ".join(f"({i}, {v})" for i, v in enumerate(values)))
    before, (fast,) = _q(f"SELECT a, f FROM {rel}"), _data_files(root)
    assert _profile(fast) == "fast:1"

    _q(f"OPTIMIZE TABLE {rel}")
    (storage,) = _data_files(root)
    assert storage != fast
    assert _profile(storage) == f"storage:{STORAGE_PROFILE_VERSION}"
    if alp is not None:
        encodings = pq.ParquetFile(storage).metadata.row_group(0).column(1).encodings
        assert ("UNKNOWN" in encodings or "ALP" in encodings) == alp  # PyArrow 27 names ALP UNKNOWN
    assert _q(f"SELECT a, f FROM {rel}") == before

    for final in ("", " FINAL"):
        _q(f"OPTIMIZE TABLE {rel}{final}")
        assert _data_files(root) == [storage]


def test_a_relation_without_floats_is_left_alone(ws):
    name, root = ws
    _q(f"CREATE TABLE {name}.t (a BIGINT, b VARCHAR)")
    _q(f"INSERT INTO {name}.t VALUES (1, 'x'), (2, 'y')")
    files = _data_files(root)
    _q(f"OPTIMIZE TABLE {name}.t")
    assert _data_files(root) == files


@pytest.mark.parametrize("stamp,current", [
    (None, False),
    ("fast:1", False),
    ("storage", False),
    (f"storage:{STORAGE_PROFILE_VERSION - 1}", False),
    (f"storage:{STORAGE_PROFILE_VERSION}", True),
    (f"storage:{STORAGE_PROFILE_VERSION + 1}", True),  # a newer engine's file is not downgraded
])
def test_which_stamps_are_current(stamp, current):
    footer = {} if stamp is None else {WRITE_PROFILE_KEY: stamp}
    assert storage_profile_is_current(footer) is current


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
