# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""GCS with an access token an external catalog vended for one table.

An Iceberg REST catalog may answer a table load with a short-lived storage token
and expect the table's files to be read with it (`gcs.oauth2.token`). The third
sibling of `anonymous_gcs_filesystem` and `credentialed_filesystem`, with their rule:

- **No ambient fallback.** Every request carries the vended token.
  `google.auth.default()` is never called, so a token the store refuses is a
  refused read, never one made as this process.
- **Nothing is signed.** A signed URL is made with a service account's key, and
  there is none here but the process's own.
- **Versioned cache keys.** `object_versions` is set, so a Parquet cache entry is
  served only for an object this token has itself been shown to open
  (`pool_reader._object_versions`). The token may open files this process cannot,
  and the caches are shared by every workspace.
"""

import re
import threading
import time
from typing import Callable
from typing import Optional
from typing import Tuple

from opteryx.connectors.io_systems.gcs_filesystem import OpteryxGcsFileSystem
from opteryx.exceptions import DatasetReadError

# A token this close to its end is renewed first: it has to outlive the requests
# about to be sent with it.
_RENEW_BEFORE_SECONDS = 300

# What an Authorization header can carry. The token is a remote catalog's to choose,
# so a line break in it would be that catalog writing headers of its own.
_TOKEN = re.compile(r"[!-~]+")

_http_client = None
_http_client_lock = threading.Lock()


def _shared_http_client():
    """One client for every vended read: a filesystem is built per statement, and the
    connections, which carry no identity, are worth keeping."""
    global _http_client
    with _http_client_lock:
        if _http_client is None:
            from opteryx.compiled.http_client import HttpClient

            _http_client = HttpClient(max_connections=128)
        return _http_client


class _VendedToken:
    """The part of a google-auth credential `OpteryxGcsFileSystem` uses."""

    def __init__(self, token: str, expires_at: Optional[float], renew: Optional[Callable]):
        self._renew = renew
        self._set(token, expires_at)

    def _set(self, token: str, expires_at: Optional[float]) -> None:
        if not isinstance(token, str) or not _TOKEN.fullmatch(token):
            raise DatasetReadError(
                "The catalog supplied a storage token that cannot be sent in an HTTP header."
            )
        self.token = token
        self._expires_at = expires_at

    def _seconds_left(self) -> float:
        return float("inf") if self._expires_at is None else self._expires_at - time.time()

    @property
    def valid(self) -> bool:
        # without a way to renew it, a token is good until the end
        margin = 0 if self._renew is None else _RENEW_BEFORE_SECONDS
        return self._seconds_left() > margin

    def refresh(self, _request) -> None:
        if self._renew is not None:
            self._set(*self._renew())
        # A catalog may vend tokens shorter than the margin: one is used while it lasts.
        if self._seconds_left() <= 0:
            raise DatasetReadError("The storage token the catalog supplied has expired.")

    def __repr__(self) -> str:
        return "<_VendedToken>"

    def __reduce__(self):
        raise TypeError("a vended token cannot be serialised")


class VendedGcsFileSystem(OpteryxGcsFileSystem):
    """GCS, read with a catalog's token and nothing else."""

    # the connector type a scan sizes its IO workers by (`resolve_scan_filesystem`)
    storage_type = "GCS"

    def __init__(
        self,
        token: str,
        expires_at: Optional[float] = None,
        renew: Optional[Callable[[], Tuple[str, Optional[float]]]] = None,
    ):
        """`expires_at` is in seconds since the epoch, None if the catalog did not say.
        `renew` asks the catalog again and returns a new (token, expires_at)."""
        self.bucket = None
        self.client_credentials = _VendedToken(token, expires_at, renew)
        self._Request = lambda: None
        self._token_lock = threading.Lock()
        self.http_client = _shared_http_client()
        self.object_versions: dict = {}

    @property
    def signs_urls(self) -> bool:
        return False

    def rewrite_to_signed_url(self, path: str, expiry_seconds: int = 3600) -> str:
        raise DatasetReadError(
            f"'{path}' is read with a token its catalog supplied, which cannot sign a URL."
        )

    def __repr__(self) -> str:
        return "<VendedGcsFileSystem>"

    def __reduce__(self):
        raise TypeError("a filesystem holding a vended token cannot be serialised")

    def __deepcopy__(self, memo):
        return self
