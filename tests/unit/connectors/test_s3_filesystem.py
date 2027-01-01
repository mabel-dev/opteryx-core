"""Unit tests for OpteryxS3FileSystem.

No network: the compiled HTTP client is replaced with a mock everywhere. The
signatures themselves are libcurl's, and are checked by a server that verifies
them in tests/integration/test_s3_hadro.py.
"""

import json
import os
import pickle
import socket
import subprocess
import sys
import time
import urllib.error
from datetime import datetime
from datetime import timedelta
from datetime import timezone
from unittest.mock import Mock

import pytest

import opteryx

from opteryx.compiled.http_client import HttpStatusError
from opteryx.compiled.http_client import RequestAuth
from opteryx.connectors.io_systems import create_filesystem
from opteryx.connectors.io_systems import s3_filesystem as s3_module
from opteryx.connectors.io_systems.s3_filesystem import FileType
from opteryx.connectors.io_systems.s3_filesystem import OpteryxS3FileSystem
from opteryx.connectors.io_systems.s3_filesystem import CredentialChain
from opteryx.connectors.io_systems.s3_filesystem import reset_credential_cache
from opteryx.connectors.io_systems.s3_filesystem import split_path
from opteryx.exceptions import DatasetReadError
from opteryx.operators._operators import resolve_scan_filesystem

REPO_ROOT = os.path.dirname(
    os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
)

ACCESS_KEY = "AKIAIOSFODNN7EXAMPLE"
SECRET_KEY = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
KEYS = RequestAuth.from_aws_keys("eu-west-2", ACCESS_KEY, SECRET_KEY)

_AWS_VARS = (
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_PROFILE",
    "AWS_ROLE_ARN",
    "AWS_ROLE_SESSION_NAME",
    "AWS_WEB_IDENTITY_TOKEN_FILE",
    "AWS_CONTAINER_CREDENTIALS_FULL_URI",
    "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
    "AWS_CONTAINER_AUTHORIZATION_TOKEN",
    "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
    "AWS_EC2_METADATA_DISABLED",
    "AWS_EC2_METADATA_SERVICE_ENDPOINT",
    "AWS_S3_ENDPOINT",
)


@pytest.fixture
def clean_env(monkeypatch, tmp_path):
    """No AWS anything - including the developer's own ~/.aws files."""
    for name in _AWS_VARS:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AWS_REGION", "eu-west-2")
    for name in ("AWS_SHARED_CREDENTIALS_FILE", "AWS_CONFIG_FILE"):
        empty = tmp_path / f"empty-{name}"
        empty.touch()
        monkeypatch.setenv(name, str(empty))
    reset_credential_cache()
    yield monkeypatch
    reset_credential_cache()


@pytest.fixture
def aws_env(clean_env, monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", ACCESS_KEY)
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", SECRET_KEY)
    return monkeypatch


@pytest.fixture
def fs(aws_env):
    filesystem = OpteryxS3FileSystem()
    filesystem.http_client = Mock()
    return filesystem


# ── paths ────────────────────────────────────────────────────────────────────


def test_split_path_with_scheme():
    assert split_path("s3://bucket/a/b.parquet") == ("bucket", "a/b.parquet")


def test_split_path_without_scheme():
    assert split_path("bucket/a/b.parquet") == ("bucket", "a/b.parquet")


def test_split_path_bucket_only():
    assert split_path("s3://bucket") == ("bucket", "")


def test_split_path_rejects_empty_bucket():
    with pytest.raises(ValueError, match="must include a bucket"):
        split_path("s3:///key")


# ── registration ─────────────────────────────────────────────────────────────


def test_create_filesystem_resolves_s3(aws_env):
    assert isinstance(create_filesystem("s3"), OpteryxS3FileSystem)


# ── the native scan-path contract ────────────────────────────────────────────


def test_request_auth_is_the_keys(fs):
    assert fs.request_auth() == KEYS


def test_request_auth_carries_the_session_token(aws_env):
    aws_env.setenv("AWS_SESSION_TOKEN", "session-token-value")
    assert OpteryxS3FileSystem().request_auth() == RequestAuth.from_aws_keys(
        "eu-west-2", ACCESS_KEY, SECRET_KEY, "session-token-value"
    )


def test_a_credential_that_cannot_be_a_header_is_refused_without_being_quoted():
    for args in [
        ("eu-west-2", ACCESS_KEY, "CANARY\r\nX-Injected: 1"),
        ("eu-west-2", ACCESS_KEY, SECRET_KEY, "CANARY\n"),
        ("eu-west-2", "", SECRET_KEY),
        ("eu:CANARY", ACCESS_KEY, SECRET_KEY),
    ]:
        with pytest.raises(ValueError) as refused:
            RequestAuth.from_aws_keys(*args)
        assert "CANARY" not in str(refused.value)


def test_the_keys_have_no_text_form_and_cannot_be_serialised():
    assert SECRET_KEY not in repr(KEYS) + str(KEYS) + f"{KEYS}"
    with pytest.raises(TypeError):
        pickle.dumps(KEYS)


# ── object URLs ──────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "path, url",
    [
        ("s3://bucket/data/file.parquet", "https://bucket.s3.eu-west-2.amazonaws.com/data/file.parquet"),
        ("s3://bucket/a folder/part=1/f", "https://bucket.s3.eu-west-2.amazonaws.com/a%20folder/part%3D1/f"),
        # A dotted bucket breaks the wildcard certificate, so it must not be a subdomain.
        ("s3://my.data.bucket/key", "https://s3.eu-west-2.amazonaws.com/my.data.bucket/key"),
    ],
)
def test_fetch_url_is_the_plain_object_url(fs, path, url):
    assert fs.fetch_url(path) == url


@pytest.mark.parametrize("endpoint", ["", "http://minio.internal:9000"])
@pytest.mark.parametrize("bucket", ["localhost:9000#", "h?", "u@h", "a\\b", "a%23", "é", "..", "a b"])
def test_a_name_that_is_not_a_buckets_gets_no_url(bucket, endpoint):
    """SQL text can give the bucket, and it is the start of the host name."""
    for build in (
        lambda: s3_module.object_url(f"s3://{bucket}/k", endpoint, "eu-west-2"),
        lambda: s3_module.listing_url(bucket, {}, endpoint, "eu-west-2"),
    ):
        with pytest.raises(DatasetReadError, match="not a valid S3 bucket name"):
            build()


@pytest.mark.parametrize("pattern", ["x.parquet", "d/*.parquet"])
def test_read_functions_make_no_request_for_a_name_that_is_not_a_buckets(pattern):
    with socket.create_server(("127.0.0.1", 0)) as server:
        server.settimeout(0.2)
        path = f"s3://localhost:{server.getsockname()[1]}#/{pattern}"
        with pytest.raises(DatasetReadError, match="not a valid S3 bucket name"):
            list(opteryx.session().execute_to_morsels(f"SELECT * FROM READ_PARQUET('{path}')"))
        with pytest.raises(TimeoutError):
            server.accept()


def test_endpoint_override_uses_path_style(aws_env):
    aws_env.setenv("AWS_S3_ENDPOINT", "http://minio.internal:9000")
    assert OpteryxS3FileSystem().fetch_url("s3://bucket/key") == "http://minio.internal:9000/bucket/key"


def test_region_defaults_when_unset(monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", ACCESS_KEY)
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", SECRET_KEY)
    monkeypatch.delenv("AWS_REGION", raising=False)
    monkeypatch.delenv("AWS_DEFAULT_REGION", raising=False)
    monkeypatch.setattr(s3_module, "_resolve_region", lambda: s3_module._DEFAULT_REGION)
    assert OpteryxS3FileSystem().region == "us-east-1"


# ── reads ────────────────────────────────────────────────────────────────────


def test_read_ranges_sends_the_keys_and_the_range_headers(fs):
    fs.http_client.get_many = Mock(return_value=[b"aaa", b"bbb"])

    result = fs.read_ranges("s3://bucket/file.parquet", [(0, 3), (10, 3)])

    assert result == [b"aaa", b"bbb"]
    requests = fs.http_client.get_many.call_args[0][0]
    assert [headers["Range"] for _, headers in requests] == ["bytes=0-2", "bytes=10-12"]
    assert {url for url, _ in requests} == {fs.fetch_url("s3://bucket/file.parquet")}
    assert fs.http_client.get_many.call_args.kwargs["auth"] == KEYS


def test_read_ranges_empty_is_a_no_op(fs):
    fs.http_client.get_many = Mock()
    assert fs.read_ranges("s3://bucket/file.parquet", []) == []
    fs.http_client.get_many.assert_not_called()


def test_read_ranges_wraps_transport_errors(fs):
    fs.http_client.get_many = Mock(side_effect=RuntimeError("403 Forbidden"))
    with pytest.raises(DatasetReadError):
        fs.read_ranges("s3://bucket/file.parquet", [(0, 3)])


def test_get_file_info_single(fs):
    fs.http_client.head = Mock(return_value={"content-length": "2048"})
    info = fs.get_file_info("s3://bucket/file.parquet")
    assert info.type == FileType.File
    assert info.size == 2048


def test_get_file_info_missing_object(fs):
    fs.http_client.head = Mock(side_effect=HttpStatusError("HTTP 404: ...", 404))
    info = fs.get_file_info("s3://bucket/missing.parquet")
    assert info.type == FileType.NotFound


def test_get_file_info_reports_non_404_failures(fs):
    """A failure that is not a 404 leaves the object's existence UNKNOWN.

    Folding it into NotFound is a lie the caller cannot see through - and it is
    what a wrong-region 301 produced for objects that were sitting right there.
    """
    fs.http_client.head = Mock(side_effect=HttpStatusError("HTTP 301: ...", 301))
    with pytest.raises(DatasetReadError):
        fs.get_file_info("s3://bucket/elsewhere.parquet")


def test_get_file_info_batches_multiple_paths(fs):
    fs.http_client.head_many = Mock(
        return_value=[{"content-length": "10"}, {"content-length": "20"}]
    )
    infos = fs.get_file_info(["s3://bucket/a.parquet", "s3://bucket/b.parquet"])
    assert [info.size for info in infos] == [10, 20]
    assert len(fs.http_client.head_many.call_args[0][0]) == 2


def test_stream_to_writes_every_chunk(fs):
    fs.http_client.get = Mock(return_value=b"0123456789")
    written = []

    class Sink:
        def write(self, chunk):
            written.append(bytes(chunk))
            return len(chunk)

    total = fs.stream_to("s3://bucket/file.parquet", Sink(), chunk_size=4)

    assert total == 10
    assert written == [b"0123", b"4567", b"89"]


def test_open_input_stream_exposes_memoryview(fs):
    fs.http_client.get = Mock(return_value=b"payload")
    handle = fs.open_input_stream("s3://bucket/file.parquet")
    assert bytes(handle.memoryview) == b"payload"
    handle.close()


def test_open_input_stream_rejects_projection(fs):
    with pytest.raises(NotImplementedError):
        fs.open_input_stream("s3://bucket/file.parquet", columns=["a"])


# ── listing ──────────────────────────────────────────────────────────────────


def _listing(keys, truncated=False, token=None):
    # Size and LastModified are on every object a ListObjectsV2 reply lists.
    entries = "".join(
        f"<Contents><Key>{key}</Key><Size>10</Size>"
        f"<LastModified>2026-09-26T01:02:03.000Z</LastModified></Contents>"
        for key in keys
    )
    next_token = f"<NextContinuationToken>{token}</NextContinuationToken>" if token else ""
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        f"<IsTruncated>{'true' if truncated else 'false'}</IsTruncated>"
        f"{entries}{next_token}</ListBucketResult>"
    ).encode("utf-8")


def test_list_files_returns_schemed_paths(fs):
    fs.http_client.get = Mock(return_value=_listing(["data/a.parquet", "data/b.parquet"]))
    assert fs.list_files("s3://bucket/data") == [
        "s3://bucket/data/a.parquet",
        "s3://bucket/data/b.parquet",
    ]


def test_list_files_terminates_the_prefix(fs):
    """Without the trailing slash, `data` would also match `data_backup/...`."""
    fs.http_client.get = Mock(return_value=_listing([]))
    fs.list_files("s3://bucket/data")
    assert "prefix=data%2F" in fs.http_client.get.call_args[0][0]


def test_list_files_skips_folder_placeholders(fs):
    fs.http_client.get = Mock(return_value=_listing(["data/", "data/a.parquet"]))
    assert fs.list_files("s3://bucket/data") == ["s3://bucket/data/a.parquet"]


def test_list_files_paginates(fs):
    pages = [
        _listing(["data/a.parquet"], truncated=True, token="TOKEN-2"),
        _listing(["data/b.parquet"]),
    ]
    fs.http_client.get = Mock(side_effect=pages)

    assert fs.list_files("s3://bucket/data") == [
        "s3://bucket/data/a.parquet",
        "s3://bucket/data/b.parquet",
    ]
    second_url = fs.http_client.get.call_args_list[1][0][0]
    assert "continuation-token=TOKEN-2" in second_url


def test_list_files_non_recursive_sets_delimiter(fs):
    fs.http_client.get = Mock(return_value=_listing([]))
    fs.list_files("s3://bucket/data", recursive=False)
    assert "delimiter=%2F" in fs.http_client.get.call_args[0][0]


def test_list_files_wraps_transport_errors(fs):
    fs.http_client.get = Mock(side_effect=RuntimeError("403 Forbidden"))
    with pytest.raises(DatasetReadError):
        fs.list_files("s3://bucket/data")


# ── credential chain ─────────────────────────────────────────────────────────


def _future(seconds=3600):
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")


def test_chain_prefers_the_environment(aws_env):
    resolved = CredentialChain().resolve()
    assert resolved.triple == (ACCESS_KEY, SECRET_KEY, None)
    assert resolved.expires_at is None


def test_chain_reads_the_shared_credentials_file(clean_env, tmp_path):
    credentials_file = tmp_path / "credentials"
    credentials_file.write_text(
        "[default]\n"
        f"aws_access_key_id = {ACCESS_KEY}\n"
        f"aws_secret_access_key = {SECRET_KEY}\n"
        "aws_session_token = file-token\n"
    )
    clean_env.setenv("AWS_SHARED_CREDENTIALS_FILE", str(credentials_file))

    assert CredentialChain().resolve().triple == (ACCESS_KEY, SECRET_KEY, "file-token")


def test_chain_honours_the_selected_profile(clean_env, tmp_path):
    credentials_file = tmp_path / "credentials"
    credentials_file.write_text(
        "[default]\naws_access_key_id = WRONG\naws_secret_access_key = WRONG\n"
        f"[work]\naws_access_key_id = {ACCESS_KEY}\naws_secret_access_key = {SECRET_KEY}\n"
    )
    clean_env.setenv("AWS_SHARED_CREDENTIALS_FILE", str(credentials_file))
    clean_env.setenv("AWS_PROFILE", "work")

    assert CredentialChain().resolve().access_key == ACCESS_KEY


def test_chain_reads_the_container_endpoint(clean_env):
    clean_env.setenv("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "/v2/credentials/abc")
    clean_env.setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN", "container-token")
    seen = {}

    def fake_http(url, headers=None, timeout=None, method="GET", data=None):
        seen["url"] = url
        seen["headers"] = headers
        return json.dumps(
            {
                "AccessKeyId": ACCESS_KEY,
                "SecretAccessKey": SECRET_KEY,
                "Token": "container-session",
                "Expiration": _future(),
            }
        ).encode("utf-8")

    clean_env.setattr(s3_module, "_http", fake_http)

    resolved = CredentialChain().resolve()
    assert resolved.triple == (ACCESS_KEY, SECRET_KEY, "container-session")
    assert seen["url"] == "http://169.254.170.2/v2/credentials/abc"
    assert seen["headers"]["Authorization"] == "container-token"
    assert resolved.expires_at is not None


def test_chain_reads_instance_metadata_over_imdsv2(clean_env):
    calls = []

    def fake_http(url, headers=None, timeout=None, method="GET", data=None):
        calls.append((method, url))
        if method == "PUT" and url.endswith("/latest/api/token"):
            return b"imds-token"
        # Every data call must present the token - IMDSv1 is not a fallback.
        assert headers["X-aws-ec2-metadata-token"] == "imds-token"
        if url.endswith("/security-credentials/"):
            return b"opteryx-worker-role\n"
        if url.endswith("/security-credentials/opteryx-worker-role"):
            return json.dumps(
                {
                    "AccessKeyId": ACCESS_KEY,
                    "SecretAccessKey": SECRET_KEY,
                    "Token": "imds-session",
                    "Expiration": _future(),
                }
            ).encode("utf-8")
        return None

    clean_env.setattr(s3_module, "_http", fake_http)

    assert CredentialChain().resolve().triple == (ACCESS_KEY, SECRET_KEY, "imds-session")
    assert calls[0][0] == "PUT"


def test_chain_exchanges_a_web_identity_token(clean_env, tmp_path):
    """The federated path - a foreign workload identity, no stored secret."""
    token_file = tmp_path / "token"
    token_file.write_text("oidc-token-value")
    clean_env.setenv("AWS_WEB_IDENTITY_TOKEN_FILE", str(token_file))
    clean_env.setenv("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/opteryx")
    posted = {}

    def fake_http(url, headers=None, timeout=None, method="GET", data=None):
        posted["url"] = url
        posted["method"] = method
        posted["body"] = data.decode("utf-8")
        return (
            "<AssumeRoleWithWebIdentityResponse "
            'xmlns="https://sts.amazonaws.com/doc/2011-06-15/">'
            "<AssumeRoleWithWebIdentityResult><Credentials>"
            f"<AccessKeyId>{ACCESS_KEY}</AccessKeyId>"
            f"<SecretAccessKey>{SECRET_KEY}</SecretAccessKey>"
            "<SessionToken>sts-session</SessionToken>"
            f"<Expiration>{_future()}</Expiration>"
            "</Credentials></AssumeRoleWithWebIdentityResult>"
            "</AssumeRoleWithWebIdentityResponse>"
        ).encode("utf-8")

    clean_env.setattr(s3_module, "_http", fake_http)

    assert CredentialChain().resolve().triple == (ACCESS_KEY, SECRET_KEY, "sts-session")
    assert posted["method"] == "POST"
    assert posted["url"] == "https://sts.eu-west-2.amazonaws.com/"
    # The token travels in the body, never the URL - it is long, and URLs are logged.
    assert "oidc-token-value" in posted["body"]
    assert "oidc-token-value" not in posted["url"]


def test_chain_caches_a_resolved_credential(clean_env):
    class CountingChain(CredentialChain):
        calls = 0

        def resolve(self):
            CountingChain.calls += 1
            return s3_module.AWSCredentials(ACCESS_KEY, SECRET_KEY)

    chain = CountingChain()
    chain.frozen()
    chain.frozen()
    assert CountingChain.calls == 1


def test_chain_refreshes_before_expiry(clean_env):
    """A credential inside the refresh margin is re-resolved, not reused."""

    class ExpiringChain(CredentialChain):
        calls = 0

        def resolve(self):
            ExpiringChain.calls += 1
            return s3_module.AWSCredentials(
                ACCESS_KEY,
                SECRET_KEY,
                "temp",
                expires_at=time.time() + (s3_module._REFRESH_MARGIN_SECONDS / 2),
            )

    chain = ExpiringChain()
    chain.frozen()
    chain.frozen()
    assert ExpiringChain.calls == 2


def test_chain_without_any_source_fails_the_read(clean_env):
    clean_env.setattr(s3_module, "_http", lambda *args, **kwargs: None)
    with pytest.raises(DatasetReadError, match="No AWS credentials"):
        CredentialChain().frozen()


# A source that is configured but unusable ends the chain. Falling through would read as
# another identity - the shared file's default key, or the instance's role.

_ROLE = "arn:aws:iam::123456789012:role/opteryx"
_KEYS = f"aws_access_key_id = {ACCESS_KEY}\naws_secret_access_key = {SECRET_KEY}\n"


@pytest.fixture
def other_identities(clean_env, tmp_path):
    """Every later source works, so only a refusal can stop a fall-through."""
    credentials_file = tmp_path / "credentials"
    credentials_file.write_text("[default]\naws_access_key_id = OTHER\naws_secret_access_key = OTHER\n")
    clean_env.setenv("AWS_SHARED_CREDENTIALS_FILE", str(credentials_file))
    clean_env.setattr(
        s3_module, "_from_instance_metadata", lambda: s3_module.AWSCredentials("ROLE", "ROLE")
    )
    return clean_env


def _refused(*named):
    with pytest.raises(DatasetReadError) as refusal:
        CredentialChain().frozen()
    message = str(refusal.value)
    for name in named:
        assert name in message, message
    assert SECRET_KEY not in message
    return message


@pytest.mark.parametrize(
    "settings,missing",
    [
        ({"AWS_ACCESS_KEY_ID": ACCESS_KEY}, "AWS_SECRET_ACCESS_KEY"),
        ({"AWS_SECRET_ACCESS_KEY": SECRET_KEY}, "AWS_ACCESS_KEY_ID"),
        ({"AWS_WEB_IDENTITY_TOKEN_FILE": "/some/token"}, "AWS_ROLE_ARN"),
        ({"AWS_ROLE_ARN": _ROLE}, "AWS_WEB_IDENTITY_TOKEN_FILE"),
    ],
)
def test_chain_refuses_half_a_credential(other_identities, settings, missing):
    for name, value in settings.items():
        other_identities.setenv(name, value)
    _refused(*settings, missing)


@pytest.mark.parametrize("content", [None, "", "\n"])
def test_chain_refuses_a_web_identity_without_a_token(other_identities, tmp_path, content):
    token_file = tmp_path / "token"
    if content is not None:
        token_file.write_text(content)
    other_identities.setenv("AWS_WEB_IDENTITY_TOKEN_FILE", str(token_file))
    other_identities.setenv("AWS_ROLE_ARN", _ROLE)
    _refused("AWS_WEB_IDENTITY_TOKEN_FILE")


def _http_error(code):
    def fail(url, **kwargs):
        raise urllib.error.HTTPError(url, code, "Forbidden", {}, None)

    return fail


@pytest.mark.parametrize(
    "answer", [_http_error(403), lambda *a, **k: b"not xml", lambda *a, **k: b"<Empty/>"]
)
def test_chain_refuses_a_rejected_web_identity(other_identities, tmp_path, answer):
    token_file = tmp_path / "token"
    token_file.write_text("oidc-token-value")
    other_identities.setenv("AWS_WEB_IDENTITY_TOKEN_FILE", str(token_file))
    other_identities.setenv("AWS_ROLE_ARN", _ROLE)
    other_identities.setattr(s3_module, "_http", answer)
    assert "oidc-token-value" not in _refused("AWS_ROLE_ARN", _ROLE)


@pytest.mark.parametrize("answer", [_http_error(500), lambda *a, **k: b"{}", lambda *a, **k: b"<"])
@pytest.mark.parametrize(
    "setting,value",
    [
        ("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "/v2/credentials/abc"),
        ("AWS_CONTAINER_CREDENTIALS_FULL_URI", "http://127.0.0.1:1/abc"),
    ],
)
def test_chain_refuses_a_failing_container_endpoint(other_identities, tmp_path, setting, value, answer):
    other_identities.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "empty-AWS_CONFIG_FILE"))
    other_identities.setenv(setting, value)
    other_identities.setattr(s3_module, "_http", answer)
    _refused(setting)


def test_chain_refuses_an_unusable_container_token(other_identities, tmp_path):
    other_identities.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "empty-AWS_CONFIG_FILE"))
    other_identities.setenv("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "/abc")
    # urllib's own refusal of this header quotes its value.
    other_identities.setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN", f"{SECRET_KEY}\nX: y")
    _refused("AWS_CONTAINER_AUTHORIZATION_TOKEN")
    other_identities.setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", str(tmp_path / "absent"))
    _refused("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE")


@pytest.mark.parametrize("profile", ["work", "default"])
@pytest.mark.parametrize(
    "setting", ["role_arn", "sso_session", "sso_start_url", "login_session", "credential_process"]
)
@pytest.mark.parametrize("where", ["AWS_SHARED_CREDENTIALS_FILE", "AWS_CONFIG_FILE"])
def test_chain_refuses_a_profile_kind_it_cannot_use(
    other_identities, tmp_path, where, setting, profile
):
    config_heading = "default" if profile == "default" else f"profile {profile}"
    for name, heading in (
        ("AWS_SHARED_CREDENTIALS_FILE", profile),
        ("AWS_CONFIG_FILE", config_heading),
    ):
        path = tmp_path / f"{name}-file"
        path.write_text(f"[{heading}]\n{setting} = {SECRET_KEY}\n" if name == where else "")
        other_identities.setenv(name, str(path))
    if profile != "default":
        other_identities.setenv("AWS_PROFILE", profile)
    _refused(setting, profile)


def test_chain_refuses_a_role_assumed_from_static_keys(other_identities, tmp_path):
    """AWS's own tools assume the role here; the base keys are a different identity."""
    credentials_file, config_file = tmp_path / "keys", tmp_path / "roles"
    credentials_file.write_text(f"[work]\n{_KEYS}")
    config_file.write_text(f"[profile work]\nrole_arn = {_ROLE}\nsource_profile = work\n")
    other_identities.setenv("AWS_SHARED_CREDENTIALS_FILE", str(credentials_file))
    other_identities.setenv("AWS_CONFIG_FILE", str(config_file))
    other_identities.setenv("AWS_PROFILE", "work")
    _refused("role_arn", "work")


@pytest.mark.parametrize(
    "section,named",
    [
        ("", "AWS_PROFILE"),
        ("[work]\nregion = eu-west-2\n", "aws_access_key_id"),
        (f"[work]\naws_access_key_id = {ACCESS_KEY}\n", "aws_secret_access_key"),
        (f"[work]\naws_secret_access_key = {SECRET_KEY}\n", "aws_access_key_id"),
    ],
)
def test_chain_refuses_a_named_profile_without_keys(other_identities, tmp_path, section, named):
    credentials_file = tmp_path / "work-credentials"
    credentials_file.write_text(section)
    other_identities.setenv("AWS_SHARED_CREDENTIALS_FILE", str(credentials_file))
    other_identities.setenv("AWS_PROFILE", "work")
    _refused("work", named)


def test_chain_refuses_half_a_default_profile(other_identities, tmp_path):
    credentials_file = tmp_path / "half"
    credentials_file.write_text(f"[default]\naws_access_key_id = {ACCESS_KEY}\n")
    other_identities.setenv("AWS_SHARED_CREDENTIALS_FILE", str(credentials_file))
    _refused("default", "aws_secret_access_key")


def test_chain_refuses_keys_in_the_config_file(other_identities, tmp_path):
    config_file = tmp_path / "config"
    config_file.write_text(f"[profile work]\n{_KEYS}")
    other_identities.setenv("AWS_CONFIG_FILE", str(config_file))
    other_identities.setenv("AWS_PROFILE", "work")
    _refused("work", "AWS_SHARED_CREDENTIALS_FILE")


@pytest.mark.parametrize("setting", ["AWS_SHARED_CREDENTIALS_FILE", "AWS_CONFIG_FILE"])
def test_chain_refuses_an_unreadable_shared_file(other_identities, tmp_path, setting):
    other_identities.setenv(setting, str(tmp_path / "absent"))
    _refused(setting)
    # configparser's own error quotes the line, which can be a secret.
    malformed = tmp_path / "malformed"
    malformed.write_text(f"aws_secret_access_key = {SECRET_KEY}\n")
    other_identities.setenv(setting, str(malformed))
    _refused(setting)


def test_chain_skips_a_default_profile_that_only_sets_a_region(other_identities, tmp_path):
    config_file = tmp_path / "config"
    config_file.write_text("[default]\nregion = eu-west-2\n")
    other_identities.setenv("AWS_CONFIG_FILE", str(config_file))
    assert CredentialChain().resolve().access_key == "OTHER"
    other_identities.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "empty-AWS_CONFIG_FILE"))
    assert CredentialChain().resolve().access_key == "ROLE"


def test_environment_keys_win_over_an_unusable_profile(other_identities):
    other_identities.setenv("AWS_ACCESS_KEY_ID", ACCESS_KEY)
    other_identities.setenv("AWS_SECRET_ACCESS_KEY", SECRET_KEY)
    other_identities.setenv("AWS_PROFILE", "absent")
    assert CredentialChain().resolve().access_key == ACCESS_KEY


def test_chain_skips_an_instance_without_a_metadata_service(clean_env):
    clean_env.setattr(s3_module, "_http", _http_error(404))
    with pytest.raises(DatasetReadError, match="No AWS credentials"):
        CredentialChain().frozen()


def test_no_sdk_is_imported_at_runtime():
    """The read path must not pull in boto3, botocore, s3fs or minio.

    Asserted in a subprocess because another test may have imported one.
    """
    program = (
        "import sys\n"
        "from opteryx.connectors.io_systems.s3_filesystem import OpteryxS3FileSystem\n"
        "fs = OpteryxS3FileSystem(region='eu-west-2')\n"
        "fs.request_auth()\n"
        "banned = {'boto3', 'botocore', 's3fs', 'minio', 'aiobotocore', 'boto'}\n"
        "print(','.join(sorted(m for m in sys.modules if m.split('.')[0] in banned)))\n"
    )
    environment = dict(os.environ)
    environment["AWS_ACCESS_KEY_ID"] = ACCESS_KEY
    environment["AWS_SECRET_ACCESS_KEY"] = SECRET_KEY

    result = subprocess.run(
        [sys.executable, "-c", program],
        capture_output=True,
        text=True,
        cwd=REPO_ROOT,
        env=environment,
    )

    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == ""


# ── the router ───────────────────────────────────────────────────────────────
#
# `resolve_scan_filesystem` is the dispatch the whole design rests on: it runs
# per SCAN, and picks the filesystem from the scheme of the paths that scan was
# handed. The single-protocol-per-dataset half of the constraint is enforced
# upstream, where the manifest is read (`OpteryxConnector`, "Mixed protocols in
# manifest"); these pin the routing half.


def test_router_dispatches_s3_by_scheme(aws_env):
    filesystem, connector_type = resolve_scan_filesystem(None, ["s3://bucket/a.parquet"])
    assert isinstance(filesystem, OpteryxS3FileSystem)
    assert connector_type == "S3"


def test_router_gives_each_dataset_its_own_filesystem(aws_env):
    """One query, two datasets, two schemes - two filesystems, no interference."""
    s3_fs, s3_type = resolve_scan_filesystem(None, ["s3://bucket/a.parquet"])
    local_fs, local_type = resolve_scan_filesystem(None, ["file:///tmp/b.parquet"])

    assert isinstance(s3_fs, OpteryxS3FileSystem)
    assert not isinstance(local_fs, OpteryxS3FileSystem)
    assert (s3_type, local_type) == ("S3", "FILE")


def test_router_prefers_a_connector_supplied_filesystem(aws_env):
    """A connector that owns its filesystem is not re-routed by path scheme."""

    class Connector:
        filesystem = "owned-by-the-connector"
        storage_type = "TEST"

    filesystem, connector_type = resolve_scan_filesystem(Connector(), ["s3://bucket/a.parquet"])
    assert filesystem == "owned-by-the-connector"
    assert connector_type == "TEST"


def test_router_rejects_an_unknown_scheme():
    with pytest.raises(ValueError, match="Unsupported storage protocol"):
        resolve_scan_filesystem(None, ["azure://container/a.parquet"])


@pytest.mark.parametrize(
    "url", ["file:///etc/passwd", "data:text/plain,creds", "169.254.170.2/creds"]
)
def test_credential_http_rejects_non_http_schemes(url):
    # A misconfigured endpoint must not reach urlopen, which would happily open
    # file:/ or data: and hand the result back as a credential document.
    with pytest.raises(ValueError, match="must use http or https"):
        s3_module._http(url)


def test_container_endpoint_with_bad_scheme_is_not_swallowed(clean_env, monkeypatch):
    # The chain turns absent sources into None; a misconfigured source is an
    # error and must surface, not fall through to the next source.
    monkeypatch.setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", "file:///tmp/creds.json")
    with pytest.raises(ValueError, match="must use http or https"):
        s3_module._from_container()
