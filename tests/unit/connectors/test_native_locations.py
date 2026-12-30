# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""native_locations: where a native whole-file Source reads each file from, and how the read
authenticates - the filesystem's own declaration
(docs/REMOTE_AVRO_ORC_DATA_FILES_DESIGN.md §3, §4.1)."""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

from opteryx.compiled.http_client import RequestAuth
from opteryx.connectors.io_systems.native_locations import native_locations
from opteryx.exceptions import NotSupportedError


class StoreFilesystem:
    def request_auth(self):
        return RequestAuth.from_bearer("Bearer token-1")

    def fetch_url(self, path):
        return "https://objects.example/" + path.split("://", 1)[1]


FILES = ["gs://b/t/a.avro", "gs://b/t/b.avro"]


def test_local_paths_are_memory_mapped_and_need_no_filesystem_mechanism():
    assert native_locations(None, ["/data/a.avro", "rel/b.avro"], "t") == (["", ""], RequestAuth())


def test_a_store_gives_its_urls_and_one_credential():
    urls, auth = native_locations(StoreFilesystem(), FILES, "t")
    assert urls == ["https://objects.example/b/t/a.avro", "https://objects.example/b/t/b.avro"]
    assert auth == RequestAuth.from_bearer("Bearer token-1")


@pytest.mark.parametrize("path", ["s3a://b/a.avro", "gcs://b/a.avro", "ftp://h/a.avro", "abfs://c/a.avro"])
def test_a_scheme_the_sources_do_not_read_names_the_file(path):
    with pytest.raises(NotSupportedError, match=r"scheme '[a-z0-9]+://'"):
        native_locations(StoreFilesystem(), [path], "t")


def test_http_urls_are_fetched_as_they_are_with_no_credential():
    files = ["https://h/t/a.vortex", "http://h/t/b.vortex"]
    assert native_locations(None, files, "t") == (files, RequestAuth())


def test_a_dataset_mixing_urls_and_store_objects_is_refused():
    with pytest.raises(NotSupportedError, match="mixes http"):
        native_locations(StoreFilesystem(), ["https://h/a.avro", "gs://b/a.avro"], "t")


def test_a_dataset_mixing_local_and_remote_files_is_refused():
    with pytest.raises(NotSupportedError, match="mixes local and remote"):
        native_locations(StoreFilesystem(), ["/local/a.avro", "gs://b/a.avro"], "t")


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
