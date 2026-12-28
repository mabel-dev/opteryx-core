"""READ_JSONL with `credentials =>` over a private bucket on REAL AWS S3.

hadro and MinIO check our signing against someone's reading of S3; only AWS checks it against
S3. The bucket holds five real CloudTrail log files, nothing writes to it, and the expected
numbers below were counted from the files themselves.

Needs a key that may only list and read that bucket:
S3_LIVE_BUCKET, S3_LIVE_ACCESS_KEY_ID, S3_LIVE_SECRET_ACCESS_KEY.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "..", ".."))

import opteryx  # noqa: E402  (loads .env, so import it before reading os.environ)
from opteryx.connectors.io_systems import s3_filesystem  # noqa: E402
from opteryx.exceptions import DatasetReadError  # noqa: E402
from opteryx.managers.secrets import ObjectStoreCredential  # noqa: E402
from opteryx.managers.secrets import register_secret_resolver  # noqa: E402

_REQUIRED_ENV = ("S3_LIVE_BUCKET", "S3_LIVE_ACCESS_KEY_ID", "S3_LIVE_SECRET_ACCESS_KEY")
_MISSING = [name for name in _REQUIRED_ENV if not os.environ.get(name)]

pytestmark = [
    pytest.mark.live,
    pytest.mark.skipif(bool(_MISSING), reason=f"live S3 not configured: {', '.join(_MISSING)}"),
]

SCOPE = f"s3://{os.environ.get('S3_LIVE_BUCKET')}/AWSLogs/"
ALL_FILES = SCOPE + "*.json.gz"
CREDENTIALS = ", credentials => 'test.cloudtrail'"


@pytest.fixture
def secret(monkeypatch):
    """Registers the bucket's key as the stored secret; call it to change a field."""
    # Real AWS, whatever lookalike .env or an earlier test points at.
    monkeypatch.setenv("AWS_S3_ENDPOINT", "")

    def _ambient(*args, **kwargs):
        raise AssertionError("ambient AWS credentials were requested")

    monkeypatch.setattr(s3_filesystem.CredentialChain, "frozen", _ambient)

    def _register(**changes):
        key = {
            "access_key_id": os.environ["S3_LIVE_ACCESS_KEY_ID"],
            "secret_access_key": os.environ["S3_LIVE_SECRET_ACCESS_KEY"],
            "region": "us-east-1",
            **changes,
        }
        register_secret_resolver(
            lambda context, reference, path: ObjectStoreCredential(
                kind="aws_access_key",
                reference=reference,
                secret=key,
                admits=lambda candidate: candidate.startswith(SCOPE),
            )
        )

    _register()
    yield _register
    register_secret_resolver(None)


def _events(path, select, credentials=CREDENTIALS, tail=""):
    sql = (
        f"SELECT {select} FROM READ_JSONL('{path}', as_variant => 'file'{credentials}) "
        f"CROSS JOIN UNNEST(file->'Records') AS event {tail}"
    )
    morsels = opteryx.session().execute_to_morsels(sql)
    return [tuple(m[i]) for m in morsels if m is not None for i in range(m.num_rows)]


def test_cloudtrail_query_reads_every_event(secret):
    rows = _events(
        ALL_FILES,
        "event->>'eventTime' AS at, event->>'eventName' AS action, "
        "event->'userIdentity'->>'arn' AS who",
    )
    assert len(rows) == 74
    assert all(at.startswith("2026-12-27T") for at, _, _ in rows)
    assert sum(action == "AssumeRole" for _, action, _ in rows) == 11
    assert sum(who is None for _, _, who in rows) == 13


@pytest.mark.parametrize("region, expected", [("us-east-1", 70), ("eu-west-2", 4)])
def test_a_glob_reads_only_the_files_it_matches(secret, region, expected):
    assert _events(f"{SCOPE}*/{region}/*.json.gz", "COUNT(*)") == [(expected,)]


def test_a_file_named_exactly(secret):
    from opteryx.connectors.io_systems.credentialed_filesystem import credentialed_filesystem
    from opteryx.managers.secrets import resolve_secret

    store = credentialed_filesystem(resolve_secret(None, "test.cloudtrail", SCOPE), "s3")
    (path,) = [p for p in store.list_files(SCOPE.rstrip("/")) if "_eu-west-2_" in p]
    assert _events(path, "COUNT(*)") == [(4,)]


def test_the_bucket_is_private(secret):
    with pytest.raises(DatasetReadError, match="does not allow anonymous listing"):
        _events(ALL_FILES, "COUNT(*)", credentials="")


def test_a_wrong_key_is_refused_without_quoting_the_signature(secret):
    secret(secret_access_key="x" * 40)
    with pytest.raises(DatasetReadError, match="S3 refused the access key in secret test.cloudtrail") as refused:
        _events(ALL_FILES, "COUNT(*)")
    assert "X-Amz-" not in str(refused.value)


def test_the_wrong_region_is_refused(secret):
    secret(region="eu-west-2")
    with pytest.raises(DatasetReadError, match="the bucket is not in region 'eu-west-2'"):
        _events(ALL_FILES, "COUNT(*)")


def test_a_missing_file_is_an_error(secret):
    with pytest.raises(DatasetReadError, match="HTTP 404"):
        _events(SCOPE + "nope.json.gz", "COUNT(*)")


def test_a_path_outside_the_scope_is_refused(secret):
    with pytest.raises(PermissionError, match="outside the SCOPE"):
        _events(SCOPE.replace("AWSLogs/", "other/*.json.gz"), "COUNT(*)")


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-q"])
