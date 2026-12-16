# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""ALTER TABLE ... UNSET TBLPROPERTIES [IF EXISTS] ('<property>').

The sibling of SET TBLPROPERTIES: removes one of the properties SET admits. Unsetting
one that is not set is an error unless IF EXISTS is given. `embedding_column` and
`embedding_identity` belong to the embedding index (DROP EMBEDDING INDEX removes them).
"""

import json
import os
from types import SimpleNamespace

import pytest

import opteryx
from draken.morsels.morsel import Morsel
from draken.ops.kernels._kernel_registry import lookup_kernel
from opteryx.connectors import register_workspace
from opteryx.connectors.local_store_connector import LocalStoreConnector
from opteryx.connectors.opteryx_connector import OpteryxConnector
from opteryx.types.vectors.embedding_capability import CORE_EMBEDDING_IDENTITY
from opteryx.types.vectors.embedding_capability import register_embedding_capability

_OWNER_POLICY = [{"pattern": "*", "role": "owner"}]


@pytest.fixture
def embedder():
    register_embedding_capability(
        "test", 256, lookup_kernel("draken_embed")[0], "test-hash:256",
        query_kernel_ptr=lookup_kernel("draken_embed_query")[0],
    )
    yield
    register_embedding_capability(
        "static-hash", 256, lookup_kernel("draken_embed")[0], CORE_EMBEDDING_IDENTITY,
        query_kernel_ptr=lookup_kernel("draken_embed_query")[0],
    )


def _session(tmp_path):
    register_workspace("ws", LocalStoreConnector, store_root=str(tmp_path))
    session = opteryx.session(user="alice", access_policies=_OWNER_POLICY)
    _run(session, "CREATE TABLE ws.docs (id BIGINT, body VARCHAR)")
    return session


def _run(session, sql):
    return Morsel.combine(list(session.execute_to_morsels(sql)))


def _properties(tmp_path):
    with open(os.path.join(str(tmp_path), "ws", "docs", "dataset.json")) as f:
        return json.load(f).get("properties", {})


def test_unset_removes_the_property(tmp_path):
    session = _session(tmp_path)
    _run(session, "ALTER TABLE ws.docs SET TBLPROPERTIES ('search_column'='body')")
    assert _properties(tmp_path) == {"search_column": "body"}
    _run(session, "ALTER TABLE ws.docs UNSET TBLPROPERTIES ('search_column')")
    assert _properties(tmp_path) == {}


def test_unset_of_a_missing_property_needs_if_exists(tmp_path):
    session = _session(tmp_path)
    with pytest.raises(Exception, match="no `search_column` property"):
        _run(session, "ALTER TABLE ws.docs UNSET TBLPROPERTIES ('search_column')")
    _run(session, "ALTER TABLE ws.docs UNSET TBLPROPERTIES IF EXISTS ('search_column')")
    assert _properties(tmp_path) == {}


@pytest.mark.parametrize(
    "sql, message",
    [
        ("ALTER TABLE ws.docs UNSET TBLPROPERTIES ('colour')", "not a property"),
        ("ALTER TABLE ws.docs UNSET TBLPROPERTIES ('embedding_identity')", "DROP EMBEDDING INDEX"),
        (
            "ALTER TABLE ws.docs UNSET TBLPROPERTIES ('search_column', 'embedding_column')",
            "one property per statement",
        ),
    ],
)
def test_refusals(tmp_path, sql, message):
    session = _session(tmp_path)
    _run(session, "ALTER TABLE ws.docs SET TBLPROPERTIES ('search_column'='body')")
    with pytest.raises(Exception, match=message):
        _run(session, sql)
    assert _properties(tmp_path) == {"search_column": "body"}


def test_unset_on_a_missing_table(tmp_path):
    session = _session(tmp_path)
    with pytest.raises(Exception, match="ws.nope"):
        _run(session, "ALTER TABLE ws.nope UNSET TBLPROPERTIES ('search_column')")
    _run(session, "ALTER TABLE IF EXISTS ws.nope UNSET TBLPROPERTIES ('search_column')")


def test_embedding_properties_go_only_with_their_index(tmp_path, embedder):
    session = _session(tmp_path)
    _run(session, "CREATE EMBEDDING INDEX body_embedding ON ws.docs (body)")
    with pytest.raises(Exception, match="DROP EMBEDDING INDEX"):
        _run(session, "ALTER TABLE ws.docs UNSET TBLPROPERTIES ('embedding_column')")
    assert set(_properties(tmp_path)) == {"embedding_column", "embedding_identity"}
    _run(session, "DROP EMBEDDING INDEX body_embedding ON ws.docs")
    assert _properties(tmp_path) == {}


class _FakeCatalog:
    calls = []
    properties = {}

    def __init__(self, workspace=None, **kwargs):
        pass

    def dataset_exists(self, identifier):
        return True

    def get_relation(self, identifier):
        return (None, None)

    def load_dataset(self, identifier):
        columns = [{"name": "id", "type": "INTEGER"}, {"name": "body", "type": "VARCHAR"}]
        return SimpleNamespace(
            schema=lambda: SimpleNamespace(name=identifier, columns=columns),
            metadata=SimpleNamespace(properties=_FakeCatalog.properties),
        )

    def unset_dataset_property(self, identifier, name, author=None):
        _FakeCatalog.calls.append((identifier, name, author))
        return _FakeCatalog.properties.pop(name, None) is not None


def test_the_catalog_is_reached_with_the_user():
    _FakeCatalog.calls = []
    _FakeCatalog.properties = {"search_column": "body"}
    register_workspace("cat", OpteryxConnector, catalog=_FakeCatalog)
    session = opteryx.session(user="alice", access_policies=_OWNER_POLICY)
    list(session.execute_to_morsels("ALTER TABLE cat.coll.tbl UNSET TBLPROPERTIES ('search_column')"))
    assert _FakeCatalog.calls == [("coll.tbl", "search_column", "alice")]
    assert _FakeCatalog.properties == {}
