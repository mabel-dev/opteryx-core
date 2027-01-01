"""Catalog tables on S3 read with one workspace's own key: that key and nothing else signs,
and only AWS is sent the request.
"""

import copy
import os
import pickle
import sys
import time

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

from opteryx.compiled.http_client import HttpStatusError
from opteryx.compiled.http_client import RequestAuth
from opteryx.connectors.io_systems import s3_filesystem
from opteryx.connectors.io_systems import workspace_s3_filesystem
from opteryx.connectors.io_systems.workspace_s3_filesystem import WorkspaceS3FileSystem
from opteryx.exceptions import DatasetReadError

REGION = "eu-west-2"
KEY = ("AKIDCANARY", "secret-canary", "token-canary")
AUTH = RequestAuth.from_aws_keys(REGION, *KEY)


class _Http:
    """Records the URL and credential of every request; answers `status`."""

    def __init__(self):
        self.sent = []
        self.status = 200

    def _answer(self, url, auth, value):
        self.sent.append((url, auth))
        if self.status != 200:
            raise HttpStatusError(f"HTTP {self.status}", self.status)
        return value

    def get(self, url, headers=None, *, auth, version=None):
        return self._answer(url, auth, b"data")

    def head(self, url, headers=None, *, auth):
        return self._answer(url, auth, {"content-length": "4", "etag": '"v1"'})

    def get_many(self, requests, *, auth, version=None):
        return [self._answer(url, auth, b"data") for url, _ in requests]

    def head_many(self, requests, *, auth):
        return [self._answer(url, auth, {"etag": '"v1"'}) for url, _ in requests]


@pytest.fixture(autouse=True)
def http(monkeypatch):
    client = _Http()
    monkeypatch.setattr(workspace_s3_filesystem, "_shared_http_client", lambda: client)
    return client


@pytest.fixture(autouse=True)
def no_ambient_settings(monkeypatch):
    def refuse(*args, **kwargs):
        raise AssertionError("the process's own AWS settings were asked for")

    monkeypatch.setenv("AWS_S3_ENDPOINT", "http://the-process-endpoint:9000")
    monkeypatch.setattr(s3_filesystem._CHAIN, "frozen", refuse)
    monkeypatch.setattr(s3_filesystem, "_resolve_region", refuse)


def test_every_request_is_signed_with_the_workspaces_key_and_sent_to_aws(http):
    fs = WorkspaceS3FileSystem(REGION, *KEY)
    assert bytes(fs.open_input_stream("s3://b/k").memoryview) == b"data"
    fs.open_input_file("s3://b/k")
    fs.read_ranges("s3://b/k", [(0, 4)])
    assert fs.get_file_info("s3://b/k").version == 'e:"v1"'
    fs.get_file_info(["s3://b/k", "s3://b/k"])
    assert http.sent == [("https://b.s3.eu-west-2.amazonaws.com/k", AUTH)] * 6
    assert fs.request_auth() == AUTH


@pytest.mark.parametrize("access_key, secret_key", [(None, None), ("", ""), ("A", None), (None, "s")])
def test_a_missing_key_is_refused_not_replaced(access_key, secret_key):
    with pytest.raises(DatasetReadError, match="no AWS access key"):
        WorkspaceS3FileSystem(REGION, access_key, secret_key)
    fs = WorkspaceS3FileSystem(REGION, *KEY, time.time() - 1, lambda: (access_key, secret_key, None, None))
    with pytest.raises(DatasetReadError, match="no AWS access key"):
        fs.request_auth()


@pytest.mark.parametrize(
    "region",
    [None, "", "eu-west-2.evil.com/", "evil.com#", "eu-west-2\n", "EU-WEST-2", "eu-west-2:s3",
     "cn-north-1", "us-gov-west-1", "us-iso-east-1", "eusc-de-east-1"],
)
def test_a_region_that_is_not_a_commercial_aws_region_is_refused(region):
    with pytest.raises(DatasetReadError, match="not an AWS region"):
        WorkspaceS3FileSystem(region, *KEY)


@pytest.mark.parametrize("bucket", ["localhost:9000#", "2130706433?", "u@internal", "a\\b", "a%23", "é"])
def test_a_bucket_name_cannot_send_the_request_to_another_host(http, bucket):
    """A catalog chooses its tables' locations, and the bucket is the start of the host name."""
    fs = WorkspaceS3FileSystem(REGION, *KEY)
    path = f"s3://{bucket}/k"
    for read in (
        fs.fetch_url,
        fs.open_input_stream,
        fs.open_input_file,
        fs.get_file_info,
        fs.list_files,
        lambda p: fs.get_file_info([p, p]),
        lambda p: fs.read_ranges(p, [(0, 1)]),
        lambda p: fs.stream_to(p, None),
    ):
        with pytest.raises(DatasetReadError, match="valid S3 bucket"):
            read(path)
    assert http.sent == []


def test_a_key_about_to_expire_is_renewed_once():
    renewed = []

    def renew():
        renewed.append(1)
        return "SECOND", "second", "t2", time.time() + 3600

    second = RequestAuth.from_aws_keys(REGION, "SECOND", "second", "t2")
    fs = WorkspaceS3FileSystem(REGION, *KEY, time.time() + 60, renew)
    assert [fs.request_auth() for _ in range(3)] == [second] * 3
    assert WorkspaceS3FileSystem(REGION, *KEY, time.time() + 3600, renew).request_auth() == AUTH
    assert renewed == [1]


def test_a_catalog_whose_keys_are_short_lived_is_still_read():
    fs = WorkspaceS3FileSystem(
        REGION, *KEY, time.time() + 30, lambda: ("SHORT", "s", None, time.time() + 30)
    )
    assert fs.request_auth() == RequestAuth.from_aws_keys(REGION, "SHORT", "s")


@pytest.mark.parametrize("renew", [None, lambda: ("STALE", "s", None, time.time() - 1)])
def test_an_expired_key_is_an_error_not_a_request(http, renew):
    fs = WorkspaceS3FileSystem(REGION, *KEY, time.time() - 1, renew)
    with pytest.raises(DatasetReadError, match="expired"):
        fs.open_input_stream("s3://b/k")
    assert http.sent == []


@pytest.mark.parametrize(
    "status, expected", [(301, "not in region 'eu-west-2'"), (403, "S3 refused this workspace's")]
)
def test_a_refusal_says_why_and_shows_no_key(http, status, expected):
    http.status = status
    fs = WorkspaceS3FileSystem(REGION, *KEY)
    for read in (
        fs.open_input_stream,
        fs.get_file_info,
        fs.list_files,
        lambda p: fs.get_file_info([p, p]),
    ):
        with pytest.raises(DatasetReadError, match=expected) as raised:
            read("s3://b/k")
        assert "canary" not in str(raised.value).lower()


def test_the_key_is_not_shown_or_serialised():
    fs = WorkspaceS3FileSystem(REGION, *KEY)
    assert "canary" not in (repr(fs) + repr(fs.credentials)).lower()
    for held in (fs, fs.credentials):
        with pytest.raises(TypeError):
            pickle.dumps(held)
    assert copy.deepcopy(fs) is fs


def test_parquet_caches_key_the_read_by_object_version():
    """`pool_reader._object_versions` switches on the attribute; empty, so that each file is
    looked at with this key before any cache may answer for it."""
    assert WorkspaceS3FileSystem(REGION, *KEY).object_versions == {}
