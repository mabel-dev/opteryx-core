from unittest.mock import Mock
from unittest.mock import patch

import pytest

from opteryx.connectors.io_systems import gcs_filesystem
from opteryx.connectors.io_systems.gcs_filesystem import _GCP_AUTH_SCOPES
from opteryx.connectors.io_systems.gcs_filesystem import OpteryxGcsFileSystem
from opteryx.connectors.io_systems.gcs_filesystem import get_storage_credentials


class FakeBlob:
    def __init__(self, return_value="https://signed.example/url"):
        self.return_value = return_value
        self.calls = []

    def generate_signed_url(self, **kwargs):
        self.calls.append(kwargs)
        return self.return_value


class FakeBucket:
    def __init__(self, blob):
        self._blob = blob
        self.requested_blob_name = None

    def blob(self, blob_name):
        self.requested_blob_name = blob_name
        return self._blob


class FakeStorageClient:
    def __init__(self, blob):
        self._blob = blob
        self.credentials = None
        self.requested_bucket_name = None

    def bucket(self, bucket_name):
        self.requested_bucket_name = bucket_name
        return FakeBucket(self._blob)


class FakeWorkloadIdentityCredentials:
    def __init__(self, token="token", service_account_email="default", principal=None):
        self.token = token
        self.valid = True
        self.service_account_email = service_account_email
        self._principal = principal

    def get_cred_info(self):
        if self._principal is None:
            return {}
        return {"principal": self._principal}


def _make_filesystem(credentials):
    filesystem = OpteryxGcsFileSystem.__new__(OpteryxGcsFileSystem)
    filesystem.client_credentials = credentials
    filesystem._token_lock = None
    filesystem._Request = None
    return filesystem


def test_get_storage_credentials_requests_cloud_platform_scope(monkeypatch):
    fake_credentials = object()

    monkeypatch.delenv("STORAGE_EMULATOR_HOST", raising=False)
    monkeypatch.setattr(gcs_filesystem, "_AMBIENT_CREDENTIALS", None)
    with patch("google.auth.default", return_value=(fake_credentials, "project-id")) as auth_default:
        credentials = get_storage_credentials()

    assert credentials is fake_credentials
    auth_default.assert_called_once_with(scopes=_GCP_AUTH_SCOPES)


class _ExpiringCredentials:
    def __init__(self):
        self.valid = False
        self.token = None
        self.refreshes = 0

    def refresh(self, _request):
        self.refreshes += 1
        self.valid = True
        self.token = f"token-{self.refreshes}"


def test_ambient_credentials_are_resolved_once_and_refreshed_only_when_expired(monkeypatch):
    """Every filesystem shares the process's one credential: resolving it is a
    network round trip each new filesystem used to pay at plan time."""
    credentials = _ExpiringCredentials()
    monkeypatch.delenv("STORAGE_EMULATOR_HOST", raising=False)
    monkeypatch.setattr(gcs_filesystem, "_AMBIENT_CREDENTIALS", None)
    with patch("google.auth.default", return_value=(credentials, "project-id")) as auth_default:
        first = OpteryxGcsFileSystem()
        second = OpteryxGcsFileSystem()

    auth_default.assert_called_once()
    assert first.client_credentials is second.client_credentials is credentials
    assert credentials.refreshes == 1
    assert first._bearer == second._bearer == "Bearer token-1"
    credentials.valid = False  # expired
    assert second._bearer == "Bearer token-2"
    assert first._bearer == "Bearer token-2"
    assert credentials.refreshes == 2


def test_rewrite_to_signed_url_uses_resolved_workload_identity_principal():
    credentials = FakeWorkloadIdentityCredentials(
        token="signed-token",
        service_account_email="default",
        principal="cloud-run@mabeldev.iam.gserviceaccount.com",
    )
    filesystem = _make_filesystem(credentials)
    fake_blob = FakeBlob()
    fake_client = FakeStorageClient(fake_blob)

    with patch("google.cloud.storage.Client", return_value=fake_client) as storage_client:
        url = filesystem.rewrite_to_signed_url("gs://bucket/path/to/file.parquet", expiry_seconds=900)

    assert url == "https://signed.example/url"
    storage_client.assert_called_once_with(credentials=credentials)
    assert fake_client.requested_bucket_name == "bucket"
    assert fake_blob.calls[0]["service_account_email"] == "cloud-run@mabeldev.iam.gserviceaccount.com"
    assert fake_blob.calls[0]["access_token"] == "signed-token"
    assert fake_blob.calls[0]["method"] == "GET"
    assert fake_blob.calls[0]["version"] == "v4"


def test_rewrite_to_signed_url_fails_when_signer_identity_is_unresolved():
    credentials = FakeWorkloadIdentityCredentials(service_account_email="default", principal=None)
    filesystem = _make_filesystem(credentials)
    fake_blob = FakeBlob()
    fake_client = FakeStorageClient(fake_blob)

    with patch("google.cloud.storage.Client", return_value=fake_client):
        with pytest.raises(RuntimeError, match="Unable to determine the service account email"):
            filesystem.rewrite_to_signed_url("gs://bucket/path/to/file.parquet")


def test_rewrite_to_signed_url_keeps_service_account_key_path(monkeypatch):
    import google.oauth2.service_account as service_account_module

    class FakeServiceAccountCredentials:
        def __init__(self):
            self.token = "unused-token"
            self.valid = True

    credentials = FakeServiceAccountCredentials()
    filesystem = _make_filesystem(credentials)
    fake_blob = FakeBlob()
    fake_client = FakeStorageClient(fake_blob)

    monkeypatch.setattr(service_account_module, "Credentials", FakeServiceAccountCredentials)
    with patch("google.cloud.storage.Client", return_value=fake_client):
        filesystem.rewrite_to_signed_url("gs://bucket/path/to/file.parquet")

    assert "service_account_email" not in fake_blob.calls[0]
    assert "access_token" not in fake_blob.calls[0]


@pytest.mark.parametrize(
    "path, url",
    [
        ("gs://bucket/data/part-0.avro", "https://storage.googleapis.com/bucket/data%2Fpart-0.avro"),
        ("bucket/a/b/c.orc", "https://storage.googleapis.com/bucket/a%2Fb%2Fc.orc"),
        ("gs://bucket/dir with space/x.avro", "https://storage.googleapis.com/bucket/dir%20with%20space%2Fx.avro"),
    ],
)
def test_object_url_is_the_json_api_url_with_the_object_name_encoded_whole(path, url):
    assert OpteryxGcsFileSystem.object_url(path) == url


@pytest.mark.parametrize("sign", [False, True])
def test_a_read_authenticates_by_the_token_or_by_the_url_never_both(monkeypatch, sign):
    monkeypatch.setenv("GCS_SIGN_URLS", str(sign).lower())
    filesystem = _make_filesystem(FakeWorkloadIdentityCredentials(token="t"))
    monkeypatch.setattr(OpteryxGcsFileSystem, "rewrite_to_signed_url", lambda self, path: "https://signed.example/url")
    signed = filesystem.fetch_url("gs://b/k") == "https://signed.example/url"
    assert (signed, bool(filesystem.request_auth())) == (sign, not sign)
