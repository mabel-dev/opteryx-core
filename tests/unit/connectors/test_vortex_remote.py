# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""A folder of remote .vortex files is read in ranges (docs/VORTEX_FORMAT_PROPOSAL.md §9.17):
planning reads each file's tail and the segments a reader names, the scan reads every file's
tail in one batch, then each unit fetches only the segments its columns read. Never the whole
object.

The folder is served over HTTP by a local recording object store as `gs://` objects, through a
filesystem that authenticates with a bearer header, as the platform GCS filesystem does. Every
answer is checked against the same query over the same files read locally.
"""

import datetime
import os
import random
import sys
import time
import urllib.request

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

os.environ["TZ"] = "UTC"
time.tzset()

import pyarrow as pa
import vortex as vx

import opteryx
from opteryx.compiled.http_client import RequestAuth
from opteryx.connectors.io_systems._file_info import FileInfoLike

from tests.unit.connectors._recording_object_store import Store

TOKEN = "Bearer vortex-remote-test"
ROWS = 200_000   # per file: four 65,536-row units


class StoreFileSystem:
    """gs://bucket/key objects served by the recording store: listed from its contents, read
    in ranges over HTTP, authenticated by a bearer header."""

    def __init__(self, store):
        self.store = store

    def request_auth(self):
        return RequestAuth.from_bearer(TOKEN)

    def fetch_url(self, path):
        return f"{self.store.base}/{path.split('://', 1)[1]}"

    def list_file_infos(self, prefix, recursive=True):
        key = prefix.split("://", 1)[-1].strip("/") + "/"
        return [
            FileInfoLike(path=f"gs://{name}", size=len(data))
            for name, data in sorted(self.store.objects.items())
            if name.startswith(key)
        ]

    def list_files(self, prefix, recursive=True):
        return [info.path for info in self.list_file_infos(prefix, recursive)]

    def get_file_info(self, paths):
        return [FileInfoLike(path=p, size=len(self.store.objects[p.split("://", 1)[1]])) for p in paths]

    def read_ranges(self, path, ranges, version=None):
        out = []
        for offset, length in ranges:
            request = urllib.request.Request(
                self.fetch_url(path),
                headers={"Range": f"bytes={offset}-{offset + length - 1}", "Authorization": TOKEN},
            )
            with urllib.request.urlopen(request) as response:
                out.append(response.read())
        return out


class UrlFileSystem(StoreFileSystem):
    """The dataset `vxhttp.vx`: the vxremote/vx/ objects listed as http:// URLs, which are read
    as they are, with no credential."""

    def list_file_infos(self, prefix, recursive=True):
        key = "vxremote/" + prefix.split("://", 1)[-1].strip("/").split("/", 1)[1] + "/"
        return [
            FileInfoLike(path=f"{self.store.base}/{name}", size=len(data))
            for name, data in sorted(self.store.objects.items())
            if name.startswith(key)
        ]

    def get_file_info(self, paths):
        return [FileInfoLike(path=p, size=len(self.store.objects[p[len(self.store.base) + 1:]])) for p in paths]

    def read_ranges(self, path, ranges, version=None):
        out = []
        for offset, length in ranges:
            request = urllib.request.Request(path, headers={"Range": f"bytes={offset}-{offset + length - 1}"})
            with urllib.request.urlopen(request) as response:
                out.append(response.read())
        return out


def _table(k):
    rng = random.Random(k)
    ids = range(k * ROWS, (k + 1) * ROWS)
    columns = {
        "id": pa.array(ids, pa.int64()),
        "ts": pa.array([datetime.datetime(2026, 1, 1) + datetime.timedelta(seconds=i) for i in ids],
                       pa.timestamp("us")),
        "small": pa.array([rng.randrange(0, 100) for _ in ids], pa.int32()),
        "price": pa.array([i / 7 for i in ids], pa.float64()),
        "word": pa.array([rng.choice(["alpha", "beta", "gamma"]) for _ in ids], pa.string()),
        "url": pa.array([f"https://example.com/{i % 977}" for i in ids], pa.string()),
        "k": pa.array([None if i < 70_000 else i for i in ids], pa.int64()),
    }
    for c in range(4):   # wide enough for the two-pass top-N scan
        columns[f"c{c}"] = pa.array([(i * (c + 3)) % 1000 for i in ids], pa.int32())
    return pa.table(columns)


@pytest.fixture(scope="module")
def folders(tmp_path_factory):
    """The same three files twice: in a local folder, and as gs://vxremote/vx/ objects (the dataset `vxremote.vx`)."""
    local = tmp_path_factory.mktemp("vortex_remote")
    store = Store()
    for k in range(3):
        path = local / f"p{k}.vortex"
        vx.io.write(_table(k), str(path))
        store.objects[f"vxremote/vx/p{k}.vortex"] = path.read_bytes()
    opteryx.register_workspace(
        "vxremote",
        lambda telemetry=None, **_: _connector(store),
    )
    opteryx.register_workspace(
        "vxhttp",
        lambda telemetry=None, **_: _connector(store, UrlFileSystem),
    )
    yield store, str(local)
    store.shutdown()


def _connector(store, filesystem=StoreFileSystem):
    from opteryx.connectors.filesystem_connector import FileSystemConnector

    return FileSystemConnector(filesystem=filesystem(store), storage_type="GCS")


def _run(sql):
    session = opteryx.session()
    rows = []
    for morsel in session.execute_to_morsels(sql):
        rows.extend(zip(*[morsel.column(n).to_pylist() for n in morsel.column_names]))
    return rows, session.telemetry


QUERIES = [
    "SELECT COUNT(*) FROM {d}",
    "SELECT id, ts, small, price, word, url, k FROM {d} ORDER BY id",
    "SELECT SUM(small), MIN(ts), MAX(k) FROM {d}",
    "SELECT word, COUNT(*) FROM {d} GROUP BY word ORDER BY word",
    "SELECT id, url FROM {d} WHERE id BETWEEN 150000 AND 260000 ORDER BY id",
    "SELECT * FROM {d} WHERE url LIKE '%/97%' ORDER BY ts LIMIT 10",
    "SELECT id, ts FROM {d} ORDER BY ts DESC LIMIT 5",
]


@pytest.mark.parametrize("query", QUERIES)
def test_a_remote_folder_answers_as_the_local_one(folders, query):
    store, local = folders
    got, telemetry = _run(query.format(d="vxremote.vx"))
    want, local_telemetry = _run(query.format(d=f"'{local}'"))
    assert got == want
    # the same Source as the local read (none when COUNT(*) is answered from the manifest)
    assert sorted(telemetry["scan_sources"].values()) == sorted(local_telemetry["scan_sources"].values())


@pytest.mark.parametrize("query", QUERIES)
def test_an_http_folder_answers_as_the_local_one(folders, query):
    """A folder whose files are http:// URLs: every object is read in ranges, with no credential."""
    store, local = folders
    store.requests.clear()
    got, telemetry = _run(query.format(d="vxhttp.vx"))
    want, local_telemetry = _run(query.format(d=f"'{local}'"))
    assert got == want
    assert sorted(telemetry["scan_sources"].values()) == sorted(local_telemetry["scan_sources"].values())
    objects = [r for r in store.requests if r[0].endswith(".vortex")]
    assert objects, "nothing was read"
    for path, _, headers in objects:
        assert headers.get("Range", "").startswith("bytes="), path
        assert "Authorization" not in headers, path


def test_the_two_pass_scan_reads_remotely(folders):
    _, local = folders
    query = "SELECT * FROM {d} WHERE url LIKE '%/97%' ORDER BY ts LIMIT 10"
    got, telemetry = _run(query.format(d="vxremote.vx"))
    assert set(telemetry["scan_sources"].values()) == {"NativeVortexLatmatScanSource"}
    assert telemetry["topn_runtime_boundaries_armed"] == 1
    assert got == _run(query.format(d=f"'{local}'"))[0]


def test_a_scan_reads_each_tail_once_and_each_unit_in_one_get(folders):
    """With planning's reads cached by a first run, the scan alone: one tail read per file
    (each tail fits the first 64 KiB read), then one coalesced GET per unit for all its
    columns' segments."""
    store, _ = folders
    for query in ("SELECT id FROM vxremote.vx", "SELECT word, url, price FROM vxremote.vx"):
        _run(query)
        store.requests.clear()
        rows, _ = _run(query)
        assert len(rows) == 3 * ROWS
        objects = [r for r in store.requests if r[0].endswith(".vortex")]
        assert len(objects) == 3 + 3 * 4, (query, len(objects))


def test_every_read_is_a_range_and_carries_the_header(folders):
    store, _ = folders
    store.requests.clear()
    _run("SELECT id, word FROM vxremote.vx WHERE id > 500000")
    objects = [r for r in store.requests if r[0].endswith(".vortex")]
    assert objects, "nothing was read"
    for path, _, headers in objects:
        assert headers.get("Range", "").startswith("bytes="), path
        assert headers.get("Authorization") == TOKEN, path


def test_a_pruned_scan_reads_only_what_it_keeps(folders):
    """`id > 500000` keeps the last file's last zones only: the scan fetches the tails, the
    `id` zone tables, and the kept units' segments, far fewer bytes than the files hold."""
    store, _ = folders
    store.requests.clear()
    rows, _ = _run("SELECT id, word FROM vxremote.vx WHERE id > 500000")
    assert len(rows) == 3 * ROWS - 500_001
    fetched = 0
    for path, _, headers in store.requests:
        if path.endswith(".vortex"):
            lo, _, hi = headers["Range"].split("=", 1)[1].partition("-")
            fetched += int(hi) + 1 - int(lo)
    total = sum(len(v) for v in store.objects.values())
    assert fetched < total / 2, (fetched, total)
