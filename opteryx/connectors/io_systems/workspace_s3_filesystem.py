# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""S3 with the credential of one workspace's catalog: a key stored with it, or one it
vended for a table (docs/HOSTED_AWS_ICEBERG_READS_DESIGN.md).

The S3 sibling of `vended_gcs_filesystem`, with its rules:

- **No ambient fallback.** A key and a region are required. The process's own AWS
  credentials, region and `AWS_S3_ENDPOINT` are never consulted.
- **Only AWS is sent a signed request.** The region and the bucket become the host name
  and both can come from a catalog, so neither may hold anything that names another host
  (`s3_filesystem.endpoint_parts` checks the bucket).
- **Versioned cache keys.** `object_versions` is set, so a Parquet cache entry is served
  only for an object this key has itself been shown to open (`pool_reader._object_versions`).
"""

import re
import threading
import time
from typing import Callable
from typing import Optional
from typing import Tuple

from opteryx.connectors.io_systems.s3_filesystem import AWSCredentials
from opteryx.connectors.io_systems.s3_filesystem import OpteryxS3FileSystem
from opteryx.connectors.io_systems.vended_gcs_filesystem import _shared_http_client
from opteryx.exceptions import DatasetReadError

# AWS's commercial regions. China, GovCloud and the sovereign regions are separate clouds.
COMMERCIAL_REGION = re.compile(r"(?!cn-)[a-z]{2}-[a-z]+-[0-9]{1,2}")


class _WorkspaceKey:
    """The `frozen()` contract `OpteryxS3FileSystem` signs with, over one workspace's key."""

    def __init__(self, credentials: AWSCredentials, renew: Optional[Callable]):
        self._renew = renew
        self._lock = threading.Lock()
        self._set(credentials)

    def _set(self, credentials: AWSCredentials) -> None:
        if not credentials.access_key or not credentials.secret_key:
            raise DatasetReadError("This workspace has no AWS access key to read S3 with.")
        self._credentials = credentials

    def frozen(self) -> Tuple[str, str, Optional[str]]:
        with self._lock:
            if self._renew is not None and self._credentials.is_stale(time.time()):
                self._set(AWSCredentials(*self._renew()))
            # A catalog may vend keys shorter than the margin: one is used while it lasts.
            expires_at = self._credentials.expires_at
            if expires_at is not None and expires_at <= time.time():
                raise DatasetReadError("The AWS credential for this table has expired.")
            return self._credentials.triple

    def __repr__(self) -> str:
        return "<_WorkspaceKey>"

    def __reduce__(self):
        raise TypeError("a workspace's key cannot be serialised")


class WorkspaceS3FileSystem(OpteryxS3FileSystem):
    """S3, read with one workspace's key and nothing else."""

    # the connector type a scan sizes its IO workers by (`resolve_scan_filesystem`)
    storage_type = "S3"

    def __init__(
        self,
        region: str,
        access_key: str,
        secret_key: str,
        session_token: Optional[str] = None,
        expires_at: Optional[float] = None,
        renew: Optional[Callable[[], Tuple[str, str, Optional[str], Optional[float]]]] = None,
    ):
        """`expires_at` is in seconds since the epoch, None if not known. `renew` returns a
        new (access_key, secret_key, session_token, expires_at)."""
        if not COMMERCIAL_REGION.fullmatch(region or ""):
            raise DatasetReadError(f"'{region}' is not an AWS region Opteryx can read S3 in.")
        # not super().__init__, which reads the process's own settings
        self.bucket = None
        self.region = region
        self.endpoint = ""
        self.credentials = _WorkspaceKey(
            AWSCredentials(access_key, secret_key, session_token, expires_at), renew
        )
        self.http_client = _shared_http_client()
        self.object_versions: dict = {}

    def _refusal(self, status: int) -> Optional[str]:
        # S3 answers 301 only when the bucket is in another region.
        if status == 301:
            return f"the bucket is not in region '{self.region}', the region set for this catalog."
        if status == 403:
            return (
                "S3 refused this workspace's AWS credential (HTTP 403). Check that it is active "
                "and allows s3:GetObject (or s3tables:GetTableData) on the table's files."
            )
        return None

    def __repr__(self) -> str:
        return "<WorkspaceS3FileSystem>"

    def __reduce__(self):
        raise TypeError("a filesystem holding a workspace's key cannot be serialised")

    def __deepcopy__(self, memo):
        return self
