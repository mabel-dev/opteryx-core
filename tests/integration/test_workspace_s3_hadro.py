"""One workspace's S3 key is never used for another's data, end to end
(docs/HOSTED_AWS_ICEBERG_READS_DESIGN.md §3).

Workspaces whose catalogs name the SAME s3:// data files are queried through the engine
against hadro, which checks every signature; the key that signed each request is recorded.
This process also holds an AWS key of its own that hadro would accept, so a read that fell
back to it would succeed, and be seen.

Needs a hadro with `hadro.Key` (after 0.8.2).
"""

import os
import sys
import threading
import types
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "..", ".."))

_NEXTCLOUD = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
for _sibling in ("hadro/src", "opteryx-catalog"):
    _path = os.path.join(_NEXTCLOUD, _sibling)
    if os.path.isdir(_path) and _path not in sys.path:
        sys.path.insert(1, _path)

hadro = pytest.importorskip("hadro", reason="hadro (S3 test server) is not importable")
pytest.importorskip("opteryx_catalog")

import hadro.auth  # noqa: E402
import opteryx  # noqa: E402
import opteryx.connectors as connectors  # noqa: E402
from draken.interop.vector_sequence import vector_from_sequence  # noqa: E402
from draken.morsels.morsel import Morsel  # noqa: E402
from opteryx.connectors import OpteryxConnector  # noqa: E402
from opteryx.connectors.io_systems.s3_filesystem import reset_credential_cache  # noqa: E402
from opteryx.connectors.io_systems.workspace_s3_filesystem import WorkspaceS3FileSystem  # noqa: E402
from opteryx.exceptions import DatasetReadError  # noqa: E402
from opteryx_catalog.catalog.dataset import SimpleDataset  # noqa: E402
from opteryx_catalog.catalog.manifest import build_parquet_manifest_entry_from_bytes  # noqa: E402
from opteryx_catalog.catalog.metadata import DatasetMetadata, Snapshot  # noqa: E402
from opteryx_catalog.opteryx_catalog import OpteryxCatalog  # noqa: E402
from rugo.parquet import write_parquet  # noqa: E402

REGION = "eu-west-2"
PLATFORM = hadro.Key("PLATFORM", "platform-secret")
A = hadro.Key("AKIDALPHA", "alpha-secret", buckets=["lake"])
B = hadro.Key("ASIABETA", "beta-secret", session_token="beta/token+==", buckets=["lake"])
OUTSIDER = hadro.Key("AKIDOUTSIDER", "outsider-secret", buckets=["elsewhere"])


class _LocalFiles:
    """The catalog's own metadata, on local disk: only data files are at s3://."""

    def new_input(self, path):
        return types.SimpleNamespace(open=lambda: open(path, "rb"))

    def new_output(self, path):
        return types.SimpleNamespace(create=lambda: open(path, "wb"))


@pytest.fixture
def store(tmp_path, monkeypatch):
    """hadro, two data files no cache has seen, and one catalog per workspace over them."""
    signed = []
    lock = threading.Lock()
    verify = hadro.auth.verify

    def recording(**request):
        key = verify(**request)
        with lock:
            signed.append((key.access_key, request["headers"]["host"]))
        return key

    monkeypatch.setattr(hadro.auth, "verify", recording)

    # the caches outlive a test, so every test has paths of its own
    prefix = uuid.uuid4().hex
    (tmp_path / "s3" / "lake" / prefix).mkdir(parents=True)
    entries = []
    for name, values in {"f1": list(range(1, 9)), "f2": [100, 101, 102, 103]}.items():
        morsel = Morsel()
        morsel.append_vector("a", vector_from_sequence(values, dtype="INTEGER"))
        data = write_parquet(morsel, compression="zstd")
        key = f"lake/{prefix}/{name}.parquet"
        (tmp_path / "s3" / key).write_bytes(data)
        entries.append(
            build_parquet_manifest_entry_from_bytes(
                data, f"s3://{key}", len(data), field_id_by_name={"a": 1}
            ).to_dict()
        )
    (tmp_path / "metadata").mkdir()

    class _Writer:
        io = _LocalFiles()
        write_parquet_manifest = OpteryxCatalog.write_parquet_manifest
        write_manifest_bytes = OpteryxCatalog.write_manifest_bytes

    manifest = _Writer().write_parquet_manifest(1000, entries, str(tmp_path))
    filesystems = {}

    class _Catalog:
        serves_catalog_records = True

        def __init__(self, workspace=None, **kwargs):
            self.workspace = workspace
            self.io = _Writer.io

        def load_dataset(self, identifier):
            metadata = DatasetMetadata(
                dataset_identifier="col.ds",
                location=str(tmp_path),
                schema=None,
                properties={},
                schemas=[{"schema_id": "s1", "columns": [{"id": 1, "name": "a", "type": "INTEGER"}]}],
                current_schema_id="s1",
            )
            metadata.snapshots.append(
                Snapshot(
                    snapshot_id=1000,
                    timestamp_ms=1000,
                    author="seed",
                    sequence_number=1,
                    user_created=True,
                    operation_type="append",
                    manifest_list=manifest,
                    schema_id="s1",
                )
            )
            metadata.current_snapshot_id = 1000
            dataset = SimpleDataset(identifier="col.ds", _metadata=metadata)
            dataset.io = self.io
            if self.workspace in filesystems:
                # a filesystem per load, as a catalog makes one per table load
                dataset.data_filesystem = filesystems[self.workspace]()
            return dataset

        def get_relation(self, identifier):
            return "dataset", self.load_dataset(identifier)

    monkeypatch.setattr(connectors, "_default_connector", connectors._default_connector)
    monkeypatch.setattr(connectors, "_storage_prefixes", dict(connectors._storage_prefixes))
    monkeypatch.setattr(connectors, "_connector_cache", type(connectors._connector_cache)())
    opteryx.set_default_connector(OpteryxConnector, catalog=_Catalog)

    config = hadro.Config(
        data=str(tmp_path / "s3"), keys=[PLATFORM, A, B, OUTSIDER], refuse_presigned=True
    )
    with hadro.Server(config=config, port=0) as server:
        monkeypatch.setenv("AWS_S3_ENDPOINT", server.endpoint)
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", PLATFORM.access_key)
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", PLATFORM.secret_key)
        monkeypatch.setenv("AWS_REGION", REGION)
        monkeypatch.delenv("AWS_SESSION_TOKEN", raising=False)
        reset_credential_cache()

        def bind(workspace, key, endpoint=server.endpoint):
            def filesystem():
                fs = WorkspaceS3FileSystem(
                    REGION, key.access_key, key.secret_key, key.session_token
                )
                fs.endpoint = endpoint  # production has no way to set it
                return fs

            filesystems[workspace] = filesystem

        yield types.SimpleNamespace(bind=bind, signed=signed, server=server)
    reset_credential_cache()


def _values(workspace):
    return sorted(
        row["a"]
        for morsel in opteryx.session().execute_to_morsels(f"SELECT a FROM {workspace}.col.ds")
        for row in morsel.to_arrow().to_pylist()
    )


ALL = [1, 2, 3, 4, 5, 6, 7, 8, 100, 101, 102, 103]


def _signers(store):
    found = {key for key, _ in store.signed}
    store.signed.clear()
    return found


def test_each_workspace_signs_with_its_own_key_and_a_new_binding_takes_effect(store):
    store.bind("wsa", A)
    store.bind("wsb", B)
    assert _values("wsa") == ALL and _signers(store) == {A.access_key}
    assert _values("wsb") == ALL and _signers(store) == {B.access_key}

    # swapped
    store.bind("wsa", B)
    store.bind("wsb", A)
    assert _values("wsa") == ALL and _signers(store) == {B.access_key}
    assert _values("wsb") == ALL and _signers(store) == {A.access_key}


def test_cached_files_are_not_served_to_a_workspace_that_may_not_read_them(store):
    store.bind("wsa", A)
    store.bind("outsider", OUTSIDER)
    for _ in range(3):  # warm every cache with these files
        assert _values("wsa") == ALL
    store.signed.clear()
    with pytest.raises(DatasetReadError, match="S3 refused this workspace's AWS credential"):
        _values("outsider")
    assert _signers(store) == {OUTSIDER.access_key}


def test_a_withdrawn_key_stops_reading_what_it_has_cached(store):
    store.bind("wsa", A)
    assert _values("wsa") == ALL
    store.server.config.keys = [PLATFORM, B]
    with pytest.raises(DatasetReadError):
        _values("wsa")


def test_concurrent_queries_do_not_mix_keys(store):
    """The two workspaces reach the one server by different host names, so each request shows
    whose it is as well as who signed it."""
    port = store.server.config.port
    store.bind("wsa", A, f"http://127.0.0.1:{port}")
    store.bind("wsb", B, f"http://localhost:{port}")
    with ThreadPoolExecutor(12) as pool:
        assert list(pool.map(_values, ["wsa", "wsb"] * 60)) == [ALL] * 120
    assert len(store.signed) >= 120  # every query asked the store
    assert set(store.signed) == {
        (A.access_key, f"127.0.0.1:{port}"),
        (B.access_key, f"localhost:{port}"),
    }


def test_the_platforms_own_key_is_what_a_native_table_uses(store):
    """The recording and the fallback are both real: with no filesystem of its own, a table is
    read with this process's key."""
    assert _values("native") == ALL
    assert _signers(store) == {PLATFORM.access_key}
