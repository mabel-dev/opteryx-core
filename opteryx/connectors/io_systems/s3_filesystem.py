"""
Amazon S3 filesystem implementation using Opteryx's optimized I/O.

Uses the same compiled libcurl client as the GCS and HTTP filesystems, so an
`s3://` scan takes the identical range-read path — the only S3-specific work
here is turning an object path into a URL the C++ fetcher can GET.

── How a request authenticates ──────────────────────────────────────────────
SigV4 signs the *request* - the method, the URI and the time - so no one header
authenticates reads of two objects. The filesystem therefore hands out plain
object URLs and the keys themselves (`request_auth`), and the native HTTP client
signs each request as it sends it (src/cpp/http_client.cpp, libcurl's own signer).
Nothing is presigned: Amazon S3 Tables refuses presigned URLs, and one expires
under a long scan (docs/S3_SIGNED_REQUEST_READS_DESIGN.md).

── No SDK, anywhere ─────────────────────────────────────────────────────────
Nothing here imports boto3, botocore, s3fs or minio. Object reads go through the same compiled
libcurl client the GCS and HTTP filesystems use; the credential chain below is
`urllib`, `json`, `configparser` and `xml`. An SDK on the read path would mean
a second HTTP stack with its own connection pool, its own buffering and its own
GIL behaviour sitting underneath a scan that the C++ pipeline is supposed to
own end to end.

── Credentials ──────────────────────────────────────────────────────────────
Resolved lazily, on the first signature rather than at construction: the
router builds a filesystem per scan (`resolve_scan_filesystem`), so
construction must stay free of network calls. The chain is the conventional
one - environment, web identity, shared credentials file, container endpoint,
instance metadata. A source that is not configured is skipped; one that is
configured and cannot be used fails the read, because the next source is a
different identity. The result is cached for the process, since every
source is process-wide. Temporary credentials carry their expiry and are
re-resolved a few minutes ahead of it, so a rotating role is picked up without
rebuilding anything.
"""

import re
import threading
import time
import urllib.parse
from dataclasses import dataclass
from datetime import datetime
from enum import Enum
from typing import Dict
from typing import List
from typing import Optional
from typing import Tuple
from typing import Union

from opteryx.connectors.io_systems._file_info import version_from_headers
from opteryx.exceptions import DatasetReadError
from opteryx.exceptions import md_cause
from opteryx.exceptions import md_code

_DEFAULT_REGION = "us-east-1"
# Wider than S3's own rule, which S3 applies: this keeps a name, which SQL text can give,
# from ending the host early (`localhost:9000#`) or climbing out of its path (`..`).
_BUCKET = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")
# Re-resolve a temporary credential this far ahead of its expiry - see
# `AWSCredentials.is_stale` for why the margin is not optional.
_REFRESH_MARGIN_SECONDS = 300
# Fast fail: a link-local metadata address that is not there should cost the
# chain no more than a moment before it moves on.
_METADATA_TIMEOUT_SECONDS = 2
_STS_TIMEOUT_SECONDS = 5
_IMDS_TOKEN_TTL_SECONDS = 21600
_DEFAULT_METADATA_ENDPOINT = "http://169.254.169.254"
_CONTAINER_METADATA_HOST = "http://169.254.170.2"
_STS_NAMESPACE = "{https://sts.amazonaws.com/doc/2011-06-15/}"


class FileType(Enum):
    """File type enumeration."""

    File = "file"
    Directory = "directory"
    NotFound = "not_found"


@dataclass
class FileInfo:
    """File metadata container (standalone)."""

    path: str
    type: FileType
    size: int = 0
    # The object's version token (_file_info.version_from_headers), or None.
    version: Optional[str] = None


def split_path(path: str) -> Tuple[str, str]:
    """Split ``s3://bucket/key`` (or a bare ``bucket/key``) into its two parts.

    The scheme is optional on the way IN — every method here accepts both, the
    way the GCS filesystem does — but paths handed BACK out of `list_files` are
    always fully schemed, because `pool_reader._is_local_path` classifies a
    path with no scheme as local and would have the C++ reader try to open an
    S3 key as an on-disk file.
    """
    if path.startswith("s3://"):
        path = path[5:]
    bucket, _, key = path.partition("/")
    if not bucket:
        raise ValueError(f"Invalid S3 path {path!r} - an S3 path must include a bucket")
    return bucket, key


def endpoint_parts(bucket: str, endpoint: str, region: str) -> Tuple[str, str, str]:
    """(scheme, host, path prefix) for a bucket.

    Virtual-hosted addressing (``bucket.s3.region.amazonaws.com``) is the
    default and the only style AWS still adds features to. Two cases fall
    back to path-style: an explicit endpoint override, and a bucket whose
    name contains a dot - the latter because the wildcard certificate
    covers one label only, so ``my.bucket.s3...`` fails TLS verification
    rather than returning data.

    Module-level so the signed filesystem and the anonymous one used by bare
    dataset functions (anonymous_s3_filesystem) address a bucket identically,
    and neither sends a request for a name that is not a bucket's.
    """
    if not _BUCKET.fullmatch(bucket):
        raise DatasetReadError(f"{md_code(bucket)} is not a valid S3 bucket name.")
    if endpoint:
        parts = urllib.parse.urlsplit(endpoint)
        scheme = parts.scheme or "https"
        host = parts.netloc or parts.path
        return scheme, host, f"/{bucket}"

    if "." in bucket:
        return "https", f"s3.{region}.amazonaws.com", f"/{bucket}"

    return "https", f"{bucket}.s3.{region}.amazonaws.com", ""


def _quote_key(key: str) -> str:
    """Percent-encode an object key as the canonical URI SigV4 signs has it.

    ``/`` stays literal because it is the path separator, and S3 - alone among
    AWS services - does NOT double-encode the canonical URI. Python leaves the
    RFC 3986 unreserved set (``A-Za-z0-9_.-~``) alone already, which is what
    SigV4 requires.
    """
    return urllib.parse.quote(key, safe="/")


def object_url(path: str, endpoint: str, region: str) -> str:
    """The plain HTTPS URL of an ``s3://`` object, addressed as `endpoint_parts` says."""
    bucket, key = split_path(path)
    scheme, host, path_prefix = endpoint_parts(bucket, endpoint, region)
    return f"{scheme}://{host}{path_prefix}/{_quote_key(key)}"


def listing_url(bucket: str, query: Dict[str, str], endpoint: str, region: str) -> str:
    """The plain URL of one ListObjectsV2 page."""
    scheme, host, path_prefix = endpoint_parts(bucket, endpoint, region)
    params = urllib.parse.urlencode(sorted(query.items()), quote_via=urllib.parse.quote, safe="")
    return f"{scheme}://{host}{path_prefix}/?{params}"


class AWSCredentials:
    """One resolved credential, with the expiry the source reported.

    `expires_at` is epoch seconds, or None for a credential that does not
    expire (environment variables, a key in the shared file). The chain uses it
    to decide when to go back to the source; nothing else reads it.
    """

    __slots__ = ("access_key", "secret_key", "token", "expires_at")

    def __init__(self, access_key, secret_key, token=None, expires_at=None):
        self.access_key = access_key
        self.secret_key = secret_key
        self.token = token
        self.expires_at = expires_at

    @property
    def triple(self) -> Tuple[str, str, Optional[str]]:
        return self.access_key, self.secret_key, self.token

    def is_stale(self, now: float) -> bool:
        """True when this credential should be re-resolved.

        The margin matters more than it looks: a scan is given its keys at
        planning and signs with them until its last read, so a credential
        that is merely *not yet* expired can still expire mid-scan. Refreshing
        early costs one metadata call; refreshing late costs the query.
        """
        if self.expires_at is None:
            return False
        return now >= (self.expires_at - _REFRESH_MARGIN_SECONDS)


def _parse_expiry(value) -> Optional[float]:
    """AWS's ISO-8601 expiry as epoch seconds; None when absent or unparsable.

    An unreadable expiry is deliberately treated as "no expiry known" rather
    than as an error - the credential itself is still usable, and the chain
    will find out the hard way at the next 403 rather than refusing to start.
    """
    if not value:
        return None
    try:
        text = str(value).replace("Z", "+00:00")
        return datetime.fromisoformat(text).timestamp()
    except ValueError:  # pragma: no cover - AWS has not changed this format
        return None


def _http(url: str, headers=None, timeout=_METADATA_TIMEOUT_SECONDS, method="GET", data=None):
    """One stdlib HTTP call for the credential chain. A failure raises `OSError`.

    Not the compiled client: that one speaks GET and HEAD only, and IMDSv2's
    token handshake is a PUT. These are rare control-plane calls on a
    link-local address, so `urllib` is the right size of tool - it keeps the
    chain dependency-free, which is the whole point.

    A URL that is not http(s) raises ValueError: AWS_CONTAINER_CREDENTIALS_FULL_URI
    and AWS_EC2_METADATA_SERVICE_ENDPOINT are operator-supplied.
    """
    import urllib.request

    # urllib would open file:/ or data: for a misconfigured endpoint and hand
    # the result back as a credential document. Only http(s) may reach urlopen.
    scheme = urllib.parse.urlsplit(url).scheme
    if scheme not in ("http", "https"):
        raise ValueError(
            f"Credential endpoint '{url}' must use http or https, got '{scheme or 'no scheme'}'."
        )

    request = urllib.request.Request(url, headers=headers or {}, data=data, method=method)
    # nosec B310 - scheme is restricted to http(s) above; the hosts are AWS's
    # link-local metadata addresses and STS, never user data.
    with urllib.request.urlopen(request, timeout=timeout) as response:  # nosec B310
        return response.read()


def _unusable(problem: str) -> DatasetReadError:
    """The refusal of a credential that is configured and cannot be used."""
    return DatasetReadError(
        f"The configured AWS credential can't be used. {problem} "
        "No other credential was tried, because it could belong to a different identity."
    )


def _read_token_file(setting: str, path: str) -> str:
    try:
        with open(path, "r", encoding="utf-8") as handle:
            token = handle.read().strip()
    except OSError as err:
        raise _unusable(
            f"The file {md_code(setting)} names can't be read: {md_cause(err)}."
        ) from err
    if not token:
        raise _unusable(f"The file {md_code(setting)} names, {md_code(path)}, is empty.")
    return token


def _from_environment() -> Optional[AWSCredentials]:
    """AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_SESSION_TOKEN."""
    from opteryx import config

    access_key = config.get("AWS_ACCESS_KEY_ID")
    secret_key = config.get("AWS_SECRET_ACCESS_KEY")
    if access_key and secret_key:
        return AWSCredentials(access_key, secret_key, config.get("AWS_SESSION_TOKEN"))
    if access_key:
        raise _unusable("`AWS_ACCESS_KEY_ID` is set and `AWS_SECRET_ACCESS_KEY` is not.")
    if secret_key:
        raise _unusable("`AWS_SECRET_ACCESS_KEY` is set and `AWS_ACCESS_KEY_ID` is not.")
    return None


def _from_web_identity(region: str) -> Optional[AWSCredentials]:
    """AssumeRoleWithWebIdentity, from a projected OIDC token on disk.

    This is the federated path: a workload identity from another cloud (or a
    Kubernetes service account) is exchanged for AWS credentials, so nothing
    long-lived is stored anywhere. The exchange is a plain form POST to STS -
    unsigned, because the identity token IS the proof - which is why it needs
    no SDK and no bootstrap credential.
    """
    # nosec B405 - no defusedxml: the engine has zero dependencies. The stdlib
    # expat bundled with every supported Python (>= 2.4.1) enforces entity
    # amplification limits, and ElementTree never resolves external entities
    # or fetches DTDs. The document is the reply to a request this module
    # addressed to an AWS endpoint; it is not user-supplied.
    import xml.etree.ElementTree as ElementTree  # nosec B405

    from opteryx import config

    token_file = config.get("AWS_WEB_IDENTITY_TOKEN_FILE")
    role_arn = config.get("AWS_ROLE_ARN")
    if not token_file and not role_arn:
        return None
    if not token_file:
        raise _unusable("`AWS_ROLE_ARN` is set and `AWS_WEB_IDENTITY_TOKEN_FILE` is not.")
    if not role_arn:
        raise _unusable("`AWS_WEB_IDENTITY_TOKEN_FILE` is set and `AWS_ROLE_ARN` is not.")
    web_identity_token = _read_token_file("AWS_WEB_IDENTITY_TOKEN_FILE", token_file)

    body = urllib.parse.urlencode(
        {
            "Action": "AssumeRoleWithWebIdentity",
            "Version": "2011-06-15",
            "RoleArn": role_arn,
            "RoleSessionName": config.get("AWS_ROLE_SESSION_NAME") or "opteryx",
            "WebIdentityToken": web_identity_token,
        }
    ).encode("utf-8")

    # POST, not GET: an OIDC token is comfortably long enough to run into URL
    # length limits, and the token would then sit in access logs besides.
    host = f"sts.{region}.amazonaws.com"
    exchange = f"{md_code(host)} did not exchange the web identity for the role `AWS_ROLE_ARN` names, {md_code(role_arn)}"
    try:
        raw = _http(
            f"https://{host}/",
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            timeout=_STS_TIMEOUT_SECONDS,
            method="POST",
            data=body,
        )
    except OSError as err:
        raise _unusable(f"{exchange}: {md_cause(err)}.") from err

    try:
        # nosec B314 - see the import above.
        root = ElementTree.fromstring(raw)  # nosec B314
    except ElementTree.ParseError:
        raise _unusable(f"{exchange}: the reply was not XML.") from None

    def _text(name):
        return root.findtext(f".//{_STS_NAMESPACE}Credentials/{_STS_NAMESPACE}{name}")

    access_key, secret_key = _text("AccessKeyId"), _text("SecretAccessKey")
    if not access_key or not secret_key:
        raise _unusable(f"{exchange}: the reply held no access key.")
    return AWSCredentials(
        access_key, secret_key, _text("SessionToken"), _parse_expiry(_text("Expiration"))
    )


# Profile settings that name a credential this chain does not implement.
_REFUSED_PROFILE_SETTINGS = ("role_arn", "sso_session", "sso_start_url", "login_session")


def _read_profile(setting: str, default: str, section: str) -> Optional[Dict[str, str]]:
    """One section of an AWS shared file; None when it, or the default file, is not there."""
    import configparser
    import os

    from opteryx import config

    path = config.get(setting)
    if not path:
        path = os.path.expanduser(default)
        if not os.path.exists(path):
            return None

    parser = configparser.RawConfigParser()
    try:
        with open(path, "r", encoding="utf-8") as handle:
            parser.read_file(handle)
    except OSError as err:
        raise _unusable(
            f"The shared file {md_code(path)} can't be read: {md_cause(err)}. "
            f"{md_code(setting)} sets where it is."
        ) from err
    except (configparser.Error, UnicodeDecodeError):
        # Not chained: the parser's error quotes the line, which can hold a secret.
        raise _unusable(
            f"The shared file {md_code(path)} is not a valid AWS profile file. "
            f"{md_code(setting)} sets where it is."
        ) from None
    return dict(parser[section]) if parser.has_section(section) else None


def _from_shared_file() -> Optional[AWSCredentials]:
    """The profile in ~/.aws/credentials - the developer-machine case.

    ~/.aws/config is read only to refuse a profile that gets its credential another way.
    """
    from opteryx import config

    named = config.get("AWS_PROFILE")
    profile = named or "default"
    keys = _read_profile("AWS_SHARED_CREDENTIALS_FILE", "~/.aws/credentials", profile)
    settings = _read_profile(
        "AWS_CONFIG_FILE",
        "~/.aws/config",
        "default" if profile == "default" else f"profile {profile}",
    )
    if keys is None and settings is None:
        if named:
            raise _unusable(
                f"`AWS_PROFILE` is {md_code(named)}, and neither shared file has that profile."
            )
        return None
    keys, settings = keys or {}, settings or {}

    access_key = keys.get("aws_access_key_id")
    secret_key = keys.get("aws_secret_access_key")
    for refused in _REFUSED_PROFILE_SETTINGS:
        if refused in keys or refused in settings:
            raise _unusable(
                f"Profile {md_code(profile)} uses {md_code(refused)}, which Opteryx doesn't support."
            )
    if access_key and secret_key:
        return AWSCredentials(access_key, secret_key, keys.get("aws_session_token"))
    # After the keys: AWS's own tools use a profile's keys ahead of its process.
    if "credential_process" in keys or "credential_process" in settings:
        raise _unusable(
            f"Profile {md_code(profile)} uses `credential_process`, which Opteryx doesn't support."
        )
    if "aws_access_key_id" in settings or "aws_secret_access_key" in settings:
        raise _unusable(
            f"Profile {md_code(profile)} has its keys in the shared config file. Opteryx reads "
            "them only from the credentials file, `AWS_SHARED_CREDENTIALS_FILE`."
        )
    if named or access_key or secret_key:
        missing = "aws_secret_access_key" if access_key else "aws_access_key_id"
        raise _unusable(
            f"Profile {md_code(profile)} has no {md_code(missing)} in the shared credentials file."
        )
    return None


def _from_container() -> Optional[AWSCredentials]:
    """ECS / EKS task role, served from the container credentials endpoint."""
    from opteryx import config

    full_uri = config.get("AWS_CONTAINER_CREDENTIALS_FULL_URI")
    relative_uri = config.get("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")
    url = full_uri or (f"{_CONTAINER_METADATA_HOST}{relative_uri}" if relative_uri else None)
    if not url:
        return None
    setting = md_code(
        "AWS_CONTAINER_CREDENTIALS_FULL_URI"
        if full_uri
        else "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI"
    )

    headers = {}
    token_file = config.get("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE")
    token = config.get("AWS_CONTAINER_AUTHORIZATION_TOKEN")
    token_setting = "AWS_CONTAINER_AUTHORIZATION_TOKEN"
    if token_file:
        token_setting = "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE"
        token = _read_token_file(token_setting, token_file)
    if token:
        # urllib refuses such a header with an error that quotes the token.
        if not (token.isascii() and token.isprintable()):
            raise _unusable(
                f"The token {md_code(token_setting)} gives holds a character a header can't carry."
            )
        headers["Authorization"] = token

    try:
        raw = _http(url, headers=headers)
    except OSError as err:
        raise _unusable(f"The endpoint {setting} names failed: {md_cause(err)}.") from err
    credentials = _credentials_from_json(raw)
    if credentials is None:
        raise _unusable(f"The endpoint {setting} names answered without an access key.")
    return credentials


def _from_instance_metadata() -> Optional[AWSCredentials]:
    """EC2 instance role, via IMDSv2.

    IMDSv2 only: the token handshake is what makes the endpoint unreachable to
    a confused-deputy request (a proxied fetch cannot set the PUT header), and
    falling back to IMDSv1 on failure would give that protection away for the
    convenience of an instance configuration nobody should still be running.
    """
    from opteryx import config

    disabled = str(config.get("AWS_EC2_METADATA_DISABLED") or "").lower()
    if disabled in ("1", "true", "yes", "on"):
        return None

    endpoint = config.get("AWS_EC2_METADATA_SERVICE_ENDPOINT") or _DEFAULT_METADATA_ENDPOINT
    endpoint = endpoint.rstrip("/")

    try:
        token = _http(
            f"{endpoint}/latest/api/token",
            headers={"X-aws-ec2-metadata-token-ttl-seconds": str(_IMDS_TOKEN_TTL_SECONDS)},
            method="PUT",
        )
        if not token:
            return None
        headers = {"X-aws-ec2-metadata-token": token.decode("utf-8")}

        role = _http(f"{endpoint}/latest/meta-data/iam/security-credentials/", headers=headers)
        if not role:
            return None
        # The listing can name more than one role; only the first is attached.
        role_name = role.decode("utf-8").splitlines()[0].strip()
        if not role_name:
            return None

        return _credentials_from_json(
            _http(
                f"{endpoint}/latest/meta-data/iam/security-credentials/{role_name}",
                headers=headers,
            )
        )
    except OSError:
        # Not an instance, or one with no role. This is the last source, so nothing is hidden:
        # the chain reports that it found no credential.
        return None


def _credentials_from_json(raw) -> Optional[AWSCredentials]:
    """Both metadata endpoints answer in the same JSON shape."""
    import json

    if not raw:
        return None
    try:
        payload = json.loads(raw)
    except ValueError:  # pragma: no cover - endpoint returned non-JSON
        return None

    access_key = payload.get("AccessKeyId")
    secret_key = payload.get("SecretAccessKey")
    if not access_key or not secret_key:
        return None
    return AWSCredentials(
        access_key,
        secret_key,
        payload.get("Token") or payload.get("SessionToken"),
        _parse_expiry(payload.get("Expiration")),
    )


class CredentialChain:
    """The credential sources, tried in order, with the answer cached.

    Order follows the convention every AWS client uses, and the reasoning is
    the same: the environment is an explicit instruction and wins; federation
    comes next because a workload configured for it has no other credential;
    the shared file is a developer's machine; the two metadata endpoints are
    the deployment's own identity and are last because they cost a network
    round trip to even ask.

    Cached at module scope because every source is process-wide - there is no
    per-bucket or per-caller credential here, which is a real limit of routing
    by protocol alone and is documented as one on `OpteryxS3FileSystem`.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._credentials: Optional[AWSCredentials] = None

    def frozen(self) -> Tuple[str, str, Optional[str]]:
        now = time.time()
        current = self._credentials
        if current is not None and not current.is_stale(now):
            return current.triple

        with self._lock:
            # Double-checked: a concurrent signer may have refreshed while we
            # waited, and each resolution can cost a metadata round trip.
            current = self._credentials
            if current is not None and not current.is_stale(time.time()):
                return current.triple

            resolved = self.resolve()
            if resolved is None:
                raise DatasetReadError(
                    "No AWS credentials found. Set AWS_ACCESS_KEY_ID and "
                    "AWS_SECRET_ACCESS_KEY, or run where a role is attached."
                )
            self._credentials = resolved
            return resolved.triple

    def resolve(self) -> Optional[AWSCredentials]:
        """Walk the chain once. Separated so tests can drive it directly."""
        return (
            _from_environment()
            or _from_web_identity(_resolve_region())
            or _from_shared_file()
            or _from_container()
            or _from_instance_metadata()
        )

    def reset(self) -> None:
        with self._lock:
            self._credentials = None


_CHAIN = CredentialChain()


def reset_credential_cache() -> None:
    """Drop the cached credential - for tests, and for a deliberate re-read."""
    _CHAIN.reset()


def _resolve_region() -> str:
    """The region used in the credential scope and the endpoint host.

    Explicit configuration wins, then the shared config file's profile. A wrong
    region is not silent: S3 answers a signed request sent to the wrong
    regional endpoint with a redirect, which surfaces as a read error naming
    the object.
    """
    import configparser
    import os

    from opteryx import config

    region = config.get("AWS_REGION") or config.get("AWS_DEFAULT_REGION")
    if region:
        return region

    path = config.get("AWS_CONFIG_FILE") or os.path.expanduser("~/.aws/config")
    if os.path.exists(path):
        profile = config.get("AWS_PROFILE") or "default"
        # ~/.aws/config names the default profile "default" and every other one
        # "profile <name>" - a quirk of the file format, not of this code.
        parser = configparser.RawConfigParser()
        try:
            parser.read(path)
            for section in (profile, f"profile {profile}"):
                if parser.has_section(section):
                    region = parser[section].get("region")
                    if region:
                        return region
        except configparser.Error:
            pass

    return _DEFAULT_REGION


class S3File:
    """
    File-like wrapper for S3 objects.

    Reads the entire object into memory on open. Holds the raw bytes directly
    rather than copying into a BytesIO buffer - callers only ever access
    `.memoryview`, so the copy would be waste.
    """

    __slots__ = ("_data",)

    def __init__(self, url: str, http_client, auth, refusal=None, version: Optional[str] = None):
        from opteryx.compiled.http_client import HttpStatusError

        try:
            self._data = http_client.get(
                url, headers={"Accept-Encoding": "identity"}, auth=auth, version=version
            )
        except HttpStatusError as err:
            reason = refusal(err.status) if refusal else None
            raise DatasetReadError(
                f"Unable to read {md_code(url)}{f': {reason}' if reason else f'. {md_cause(err)}'}"
            ) from err
        except RuntimeError as err:
            raise DatasetReadError(f"Unable to read {md_code(url)}. {md_cause(err)}") from err

    @property
    def memoryview(self) -> memoryview:
        """Return a zero-copy memoryview of the file content."""
        return memoryview(self._data)

    def close(self) -> None:
        self._data = b""


class OpteryxS3FileSystem:
    """
    S3 filesystem using signed, direct HTTP range requests.

    Every method resolves an object path to its HTTPS URL and hands it to the
    HTTP client with the keys to sign the request with.

    Scope of one instance: the router
    (`parquet_read.resolve_scan_filesystem`) builds a filesystem per scan from
    the scheme of the paths it was given, so a dataset gets exactly one of
    these and a query touching S3 and GCS datasets gets one of each. What an
    instance does NOT carry is a caller - credentials come from the process's
    own chain, so every `s3://` read in this process authenticates as the same
    identity. A table read with its workspace's own key brings its own filesystem
    (`workspace_s3_filesystem`), which the router uses as it is.
    """

    def __init__(self, bucket=None, region: Optional[str] = None, credentials=None, **kwargs):
        self.bucket = bucket

        try:
            from opteryx.compiled.http_client import HttpClient
        except (ImportError, AttributeError) as err:  # pragma: no cover
            raise RuntimeError(
                f"HTTP client extension import failed: {err}\n\n"
                "This should not happen - http_client is a required extension. "
                "The build system should have failed if it couldn't be built."
            ) from err

        from opteryx import config

        self.region = region or _resolve_region()
        # An endpoint override points the filesystem at an S3-compatible store
        # (MinIO, Ceph, a VPC endpoint). Those are addressed path-style, since
        # a bucket-as-subdomain host only exists for AWS itself.
        self.endpoint = (config.get("AWS_S3_ENDPOINT") or "").rstrip("/")
        # The chain, not a resolved credential: resolution is deferred to the
        # first signature so building a filesystem stays free of network calls.
        self.credentials = credentials or _CHAIN

        # max_connections caps per-host concurrency inside each get_many()
        # call's CURLM event loop and sets the connection cache size, matching
        # the GCS and HTTP filesystems so a wide projection is never queued.
        self.http_client = HttpClient(max_connections=128)

    def _refusal(self, status: int) -> Optional[str]:
        """Why S3 refused a request, when this filesystem can say more than the status."""
        return None

    # ── Native scan-path contract ───────────────────────────────────────────

    def request_auth(self):
        """The keys every request is signed with, in this filesystem's region."""
        from opteryx.compiled.http_client import RequestAuth

        return RequestAuth.from_aws_keys(self.region, *self.credentials.frozen())

    def fetch_url(self, path: str) -> str:
        """The URL a native fetch reads ``path`` from, with ``request_auth``'s keys."""
        return object_url(path, self.endpoint, self.region)

    # ── Reads ───────────────────────────────────────────────────────────────

    def list_files(self, base_dir: str, recursive: bool = True) -> List[str]:
        """The paths of `list_file_infos` — see it for the listing's semantics."""
        return [info.path for info in self.list_file_infos(base_dir, recursive)]

    def list_file_infos(self, base_dir: str, recursive: bool = True) -> list:
        """Return the objects under ``base_dir`` as ``s3://bucket/key`` paths, each
        with the size and last-modified time (nanoseconds) the listing itself
        carries — so a caller that needs them issues no per-object HEAD.

        The prefix is always terminated with ``/`` before listing: S3 prefix
        matching is a plain string match, so listing ``space_missions`` would
        also return ``space_missions_backup/...``, silently pulling a sibling
        dataset's objects into this one. This mirrors the local filesystem's
        directory semantics, and the GCS filesystem's.

        Paginates - a dataset can exceed the 1000-key page limit, and a
        truncated listing would silently under-read rather than fail.
        """
        from opteryx.connectors.io_systems.object_listing import list_s3_objects

        return list_s3_objects(
            lambda url: self.http_client.get(url, auth=self.request_auth()),
            lambda bucket, query: listing_url(bucket, query, self.endpoint, self.region),
            base_dir,
            recursive,
            refusal=self._refusal,
        )

    def get_file_info(self, paths: Union[str, List[str]]):
        """Get info about S3 objects via HEAD requests."""
        # Imported here rather than at module scope for the same reason the
        # client itself is: the extension import has a diagnostic wrapper in
        # __init__, and by the time any method runs it has already succeeded.
        from opteryx.compiled.http_client import HttpStatusError

        single_path = isinstance(paths, str)
        if single_path:
            paths = [paths]

        # Fast path: avoid batch overhead for the common single-path case.
        #
        # Only a 404 means "not found". Every other failure - a bad signature, a
        # wrong-region redirect, a refused credential - is reported, not folded
        # into NotFound: an object that exists being reported absent is a lie
        # the caller cannot see through.
        if len(paths) == 1:
            try:
                headers = self.http_client.head(self.fetch_url(paths[0]), auth=self.request_auth())
            except HttpStatusError as err:
                if err.status != 404:
                    reason = self._refusal(err.status)
                    raise DatasetReadError(
                        f"Unable to stat {md_code(paths[0])}{f': {reason}' if reason else f'. {md_cause(err)}'}"
                    ) from err
                info = FileInfo(path=paths[0], type=FileType.NotFound)
                return info if single_path else [info]
            size = int(headers.get("content-length", 0))
            info = FileInfo(
                path=paths[0], type=FileType.File, size=size, version=version_from_headers(headers)
            )
            return info if single_path else [info]

        # Fan out all HEAD requests in ONE native libcurl batch (a single C++
        # CURLM event loop, one GIL release for the whole call) rather than a
        # Python thread pool, matching the GCS filesystem.
        requests = [(self.fetch_url(path), {}) for path in paths]
        try:
            headers_list = self.http_client.head_many(requests, auth=self.request_auth())
        except HttpStatusError as err:
            reason = self._refusal(err.status)
            raise DatasetReadError(
                f"Unable to stat {len(paths)} S3 objects{f': {reason}' if reason else f'. {md_cause(err)}'}"
            ) from err
        return [
            FileInfo(
                path=path,
                type=FileType.File,
                size=int(headers.get("content-length", 0)),
                version=version_from_headers(headers),
            )
            for path, headers in zip(paths, headers_list)
        ]

    def read_ranges(
        self, path: str, ranges: List[Tuple[int, int]], version: Optional[str] = None
    ) -> List[bytes]:
        """Read multiple byte ranges from an S3 object using HTTP range requests.

        All ranges are fetched concurrently via a single get_many() call, so the
        C++ CURLM loop handles every transfer on one thread with the GIL
        released.

        Args:
            path: S3 object path, with or without the ``s3://`` prefix.
            ranges: List of (offset, length) tuples specifying byte ranges.
            version: The version the object must still be at (_file_info.pinned_version).

        Returns:
            List of byte buffers in the same order as ranges.
        """
        if not ranges:
            return []

        url = self.fetch_url(path)
        requests = [
            (url, {"Range": f"bytes={offset}-{offset + length - 1}"}) for offset, length in ranges
        ]

        try:
            return self.http_client.get_many(requests, auth=self.request_auth(), version=version)
        except RuntimeError as err:
            raise DatasetReadError(f"Unable to read {md_code(path)}. {md_cause(err)}") from err

    def stream_to(self, path: str, sink, chunk_size: int = 1 << 20) -> int:
        """Stream an S3 object directly into *sink* without an intermediate buffer.

        Calls ``sink.write(chunk)`` for each chunk, giving callers a zero-copy
        path when *sink* writes into a shared-memory slot.

        Returns:
            Total bytes written to *sink*.
        """
        try:
            data = self.http_client.get(
                self.fetch_url(path),
                headers={"Accept-Encoding": "identity"},
                auth=self.request_auth(),
            )
        except RuntimeError as err:
            raise DatasetReadError(f"Unable to read {md_code(path)}. {md_cause(err)}") from err

        view = memoryview(data)
        total = 0
        for start in range(0, len(data), chunk_size):
            sink.write(view[start : start + chunk_size])
            total += min(chunk_size, len(data) - start)
        return total

    def open_input_stream(self, path: str, columns=None, filters=None, version=None):
        """Open an S3 object for reading as a stream, at `version` if one is given."""
        if columns or filters:
            raise NotImplementedError(
                "Column projection and filtering are not supported for S3 open_input_stream/file. "
                "Column-selective reads go through the native Parquet scan path."
            )
        return S3File(
            self.fetch_url(path), self.http_client, self.request_auth(), self._refusal, version
        )

    def open_input_file(self, path: str, columns=None, filters=None):
        """Open an S3 object for random access reading."""
        if columns or filters:
            raise NotImplementedError(
                "Column projection and filtering are not supported for S3 open_input_stream/file. "
                "Column-selective reads go through the native Parquet scan path."
            )
        return S3File(self.fetch_url(path), self.http_client, self.request_auth(), self._refusal)
