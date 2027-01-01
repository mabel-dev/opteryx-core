"""Catalog tables read with a storage token their catalog vended (an Iceberg REST
catalog's `gcs.oauth2.token`): the token and nothing else reaches the store, and what it
opened is never served to another workspace from a process-wide cache.
"""

import copy
import os
import pickle
import sys
import time
import types

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

_exceptions = types.ModuleType("opteryx_catalog.exceptions")
setattr(_exceptions, "DatasetNotFound", type("DatasetNotFound", (Exception,), {}))
sys.modules.setdefault("opteryx_catalog", types.ModuleType("opteryx_catalog"))
sys.modules.setdefault("opteryx_catalog.exceptions", _exceptions)

from opteryx.compiled.http_client import RequestAuth
from opteryx.connectors import opteryx_connector
from opteryx.connectors.io_systems import vended_gcs_filesystem
from opteryx.connectors.io_systems.vended_gcs_filesystem import VendedGcsFileSystem
from opteryx.connectors.opteryx_connector import OpteryxTable
from opteryx.exceptions import DatasetReadError
from opteryx.operators._operators import resolve_scan_filesystem

TOKEN = "ya29.CANARY-51d0"
BEARER = RequestAuth.from_bearer(f"Bearer {TOKEN}")


class _Http:
    """Records the credential of every request."""

    def __init__(self):
        self.sent = []

    def get(self, url, headers=None, *, auth, version=None):
        self.sent.append(auth)
        return b"data"

    def head(self, url, headers=None, *, auth):
        self.sent.append(auth)
        return {"content-length": "4", "x-goog-generation": "7"}

    def get_many(self, requests, *, auth, version=None):
        self.sent.append(auth)
        return [b"data" for _ in requests]


@pytest.fixture
def http(monkeypatch):
    client = _Http()
    monkeypatch.setattr(vended_gcs_filesystem, "_shared_http_client", lambda: client)
    return client


@pytest.fixture(autouse=True)
def no_ambient_credentials(monkeypatch):
    import google.auth

    def refuse(*args, **kwargs):
        raise AssertionError("the process's own credentials were asked for")

    monkeypatch.setattr(google.auth, "default", refuse)
    from opteryx.connectors.io_systems import gcs_filesystem

    monkeypatch.setattr(gcs_filesystem, "get_storage_credentials", refuse)


def test_every_request_carries_the_vended_token(http):
    fs = VendedGcsFileSystem(TOKEN)
    assert bytes(fs.open_input_stream("gs://b/k").memoryview) == b"data"
    fs.open_input_file("gs://b/k")
    fs.read_ranges("gs://b/k", [(0, 4)])
    assert fs.get_file_info("gs://b/k").version == "g:7"
    assert http.sent == [BEARER] * 4
    assert fs.request_auth() == BEARER


def test_it_never_signs_a_url(http, monkeypatch):
    """Signing would use a service account's key, and the only one is the process's own."""
    monkeypatch.setenv("GCS_SIGN_URLS", "true")
    fs = VendedGcsFileSystem(TOKEN)
    assert fs.signs_urls is False
    assert fs.request_auth() == BEARER
    with pytest.raises(DatasetReadError, match="cannot sign"):
        fs.rewrite_to_signed_url("gs://b/k")


def test_a_token_about_to_expire_is_renewed_once(http):
    renewed = []

    def renew():
        renewed.append(1)
        return "second", time.time() + 3600

    fs = VendedGcsFileSystem(TOKEN, time.time() + 60, renew)
    assert [fs.request_auth() for _ in range(3)] == [RequestAuth.from_bearer("Bearer second")] * 3
    assert renewed == [1]
    fs = VendedGcsFileSystem(TOKEN, time.time() + 3600, renew)
    assert fs.request_auth() == BEARER
    assert renewed == [1]


def test_a_catalog_whose_tokens_are_short_lived_is_still_read(http):
    fs = VendedGcsFileSystem(TOKEN, time.time() + 30, lambda: ("short", time.time() + 30))
    assert fs.request_auth() == RequestAuth.from_bearer("Bearer short")


@pytest.mark.parametrize("renew", [None, lambda: ("stale", time.time() - 1)])
def test_an_expired_token_is_an_error_not_a_request(http, renew):
    fs = VendedGcsFileSystem(TOKEN, time.time() - 1, renew)
    with pytest.raises(DatasetReadError, match="expired"):
        fs.open_input_stream("gs://b/k")
    assert http.sent == []


@pytest.mark.parametrize("token", ["", "a b", "a\r\nX-Injected: 1", "a\n", "é", None, 7])
def test_a_token_that_is_not_one_header_value_is_refused(http, token):
    with pytest.raises(DatasetReadError, match="cannot be sent"):
        VendedGcsFileSystem(token)
    fs = VendedGcsFileSystem(TOKEN, time.time() - 1, lambda: (token, None))
    with pytest.raises(DatasetReadError, match="cannot be sent"):
        fs.request_auth()


def test_the_token_is_not_shown_or_serialised(http):
    fs = VendedGcsFileSystem(TOKEN)
    assert TOKEN not in repr(fs) + repr(fs.client_credentials)
    for held in (fs, fs.client_credentials):
        with pytest.raises(TypeError):
            pickle.dumps(held)
    assert copy.deepcopy(fs) is fs


# ── the table that carries it ─────────────────────────────────────────────────


class _Dataset:
    bounds_are_ordinal = True

    def __init__(self, data_filesystem=None, manifest=None):
        if data_filesystem is not None:
            self.data_filesystem = data_filesystem
        self._manifest = manifest
        self.manifest_reads = 0

    def snapshot(self, snapshot_id=None):
        return types.SimpleNamespace(snapshot_id=1, manifest_list="gs://lake/t/snap-1.avro")

    def manifest_bytes(self, snapshot_id=None):
        self.manifest_reads += 1
        if self._manifest is None:
            raise PermissionError("this workspace may not open that manifest")
        return self._manifest


def _table(dataset, workspace="ws"):
    return OpteryxTable("ns.t", catalog=None, workspace=workspace, prefetched_table=dataset)


def test_a_scan_uses_the_filesystem_the_dataset_supplies(http):
    fs = VendedGcsFileSystem(TOKEN)
    # "GCS", so the scan is given the remote IO workers
    assert resolve_scan_filesystem(_table(_Dataset(fs)), ["gs://b/k"]) == (fs, "GCS")


def test_a_table_with_no_filesystem_of_its_own_uses_the_platforms():
    table = _table(_Dataset())
    assert table.filesystem is None and table.storage_type is None
    _, connector_type = resolve_scan_filesystem(table, ["/tmp/x.parquet"])
    assert connector_type == "FILESYSTEM"


def test_parquet_caches_key_a_vended_read_by_object_version(http):
    """`pool_reader._object_versions` switches on the attribute; empty, so that each
    file is looked at with this token before any cache may answer for it."""
    assert VendedGcsFileSystem(TOKEN).object_versions == {}


def test_a_decoded_manifest_is_not_served_to_another_workspace(monkeypatch):
    """An external catalog says where its manifests are, so it can name one that only
    another workspace may open. Keyed by location alone, a cached one answered."""
    from opteryx.compiled.planner.native_manifest import NativeManifestBuilder
    from opteryx.types.logical_type import DrakenType

    monkeypatch.setattr(opteryx_connector, "_DECODED_MANIFESTS", opteryx_connector.OrderedDict())
    monkeypatch.setattr(opteryx_connector, "_DECODED_MANIFEST_COSTS", {})
    builder = NativeManifestBuilder(("v",), (DrakenType.INT32,), True, True)
    builder.add_file("gs://lake/t/secret.parquet", "PARQUET", 3, 10)
    data = builder.build({}).to_parquet()

    def table(dataset, workspace):
        made = _table(dataset, workspace)
        column = types.SimpleNamespace(
            name="v", field_id=None, column_type=types.SimpleNamespace(physical=DrakenType.INT32)
        )
        made.schema = types.SimpleNamespace(columns=[column])
        return made

    owner = _Dataset(manifest=data)
    for _ in range(2):
        native = table(owner, "owner")._decoded_manifest(True)
        assert list(native.file_paths()) == ["gs://lake/t/secret.parquet"]
    assert owner.manifest_reads == 1  # still cached for the workspace that read it

    with pytest.raises(PermissionError, match="may not open"):
        table(_Dataset(), "other")._decoded_manifest(True)
    # nor to the same workspace, once it is read with another credential
    rebound = _Dataset()
    rebound.read_as = object()
    with pytest.raises(PermissionError, match="may not open"):
        table(rebound, "owner")._decoded_manifest(True)
