# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Where a native whole-file Source reads each of a scan's files from
(docs/REMOTE_AVRO_ORC_DATA_FILES_DESIGN.md).

The native Avro and ORC Sources map a local file or fetch a remote one whole with one GET;
the Vortex Source reads a remote one in ranges.
This resolves, once per scan and at compile time, the URL each remote file is fetched from and
the credential every fetch carries, as the FILESYSTEM declares them (`fetch_url`,
`request_auth`): a bearer token for GCS, AWS keys the native client signs each request with
for S3, none for a public object.
"""

from typing import List
from typing import Tuple

from opteryx.compiled.http_client import RequestAuth
from opteryx.exceptions import NotSupportedError
from opteryx.exceptions import md_code

# The schemes a catalog table's data files can be read from natively.
REMOTE_SCHEMES = ("gs", "s3")
# Data files at a plain URL: fetched as they are, with no credential, as Parquet's are.
URL_SCHEMES = ("http", "https")


def remote_files(files: List[str]) -> List[str]:
    """The files that need a remote filesystem to be read: those on a scheme the Sources
    read natively. (Other schemes are refused by `native_locations`, naming them.)"""
    return [file for file in files if file.partition("://")[0] in REMOTE_SCHEMES and "://" in file]


def function_scan_locations(
    function: str, path: str, files: List[str], credentialed_filesystem
) -> Tuple[List[str], RequestAuth]:
    """(urls, auth): where a READ_* FUNCTION scan reads each of `files` from, a list parallel to it
    holding "" for a local path (memory-mapped) or the URL to GET, and the credential to GET them
    with. THE RULE (docs/ANONYMOUS_REMOTE_READS_DESIGN.md
    §0): a READ_* function NEVER uses the platform's credentials. A user-supplied gs:// / s3:// path
    is rewritten to its public object URL by the anonymous filesystems and fetched with no
    credential at all; the store's own ACL decides. Only with `credentials =>` is a file fetched with
    a credential, the CUSTOMER's stored secret, through `credentialed_filesystem`, which checks
    every file against the secret's scope as the binder did. Raises NotSupportedError for anything
    else, before any byte is read."""
    if credentialed_filesystem is not None:
        return (
            [credentialed_filesystem.fetch_url(file) for file in files],
            credentialed_filesystem.request_auth(),
        )
    protocol = path.split("://")[0] if "://" in path else ""
    if protocol == "":
        return ["" for _ in files], RequestAuth()
    if protocol in ("http", "https"):
        return list(files), RequestAuth()
    if protocol == "gs":
        from opteryx.connectors.io_systems.anonymous_gcs_filesystem import anonymous_gcs_filesystem

        filesystem = anonymous_gcs_filesystem()
    elif protocol == "s3":
        from opteryx.connectors.io_systems.anonymous_s3_filesystem import anonymous_s3_filesystem

        filesystem = anonymous_s3_filesystem()
    else:
        raise NotSupportedError(
            f"{function}('{path}'): '{protocol}://' is not a supported scheme; "
            f"{function} reads local paths, http(s):// URLs and gs:// / s3:// objects."
        )
    return [filesystem.fetch_url(file) for file in files], RequestAuth()


def native_locations(filesystem, files: List[str], dataset: str) -> Tuple[List[str], RequestAuth]:
    """(urls, auth) for `files`, the dataset's data files.

    `urls` is parallel to `files`: "" for a local path (memory-mapped), else the URL to GET.
    `auth` is the one credential every remote GET carries, none for http(s):// URLs, which
    are fetched as they are.
    Raises NotSupportedError, naming the file, for a scheme the Sources do not read, for a
    dataset mixing local and remote files or http(s):// URLs and store objects."""
    schemes = [file.partition("://")[0] if "://" in file else "" for file in files]
    for file, scheme in zip(files, schemes):
        if scheme not in ("",) + REMOTE_SCHEMES + URL_SCHEMES:
            raise NotSupportedError(
                f"The data file {md_code(file)} of {dataset} uses the scheme '{scheme}://'; "
                f"Native data files are read from local paths and "
                f"{', '.join(s + '://' for s in REMOTE_SCHEMES + URL_SCHEMES)} only."
            )
    if all(scheme == "" for scheme in schemes):
        return ["" for _ in files], RequestAuth()
    if any(scheme == "" for scheme in schemes):
        raise NotSupportedError(
            f"{dataset} mixes local and remote data files, which is not supported."
        )
    if all(scheme in URL_SCHEMES for scheme in schemes):
        return list(files), RequestAuth()
    if any(scheme in URL_SCHEMES for scheme in schemes):
        raise NotSupportedError(
            f"{dataset} mixes http(s):// data files with store objects, which is not supported."
        )

    return [filesystem.fetch_url(file) for file in files], filesystem.request_auth()
