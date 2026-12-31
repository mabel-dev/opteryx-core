# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""DDL against a catalog-backed connector delegates to the catalog, carrying the
session user. The catalog records that user as the dropper on its tombstone, so
losing it here would leave every drop unattributed."""

import os
import sys

_CATALOG_REPO = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..", "..", "..", "opteryx-catalog")
)
if os.path.isdir(_CATALOG_REPO) and _CATALOG_REPO not in sys.path:
    sys.path.insert(1, _CATALOG_REPO)

import pytest

import opteryx
from opteryx.connectors import register_workspace
from opteryx.connectors.opteryx_connector import OpteryxConnector
from opteryx.exceptions import CollectionNotEmptyError

_OWNER_POLICY = [{"pattern": "*", "role": "owner"}]


class _FakeCatalog:
    """Records the calls the connector makes, standing in for the real catalog."""

    calls = []
    collection_is_empty = True
    # Datasets the catalog should report as absent; everything else exists.
    # RENAME needs both answers - the source present, the target not.
    missing_datasets = set()

    def __init__(self, workspace=None, **kwargs):
        pass

    def dataset_exists(self, identifier):
        return identifier not in _FakeCatalog.missing_datasets

    def drop_dataset(self, identifier, author=None):
        _FakeCatalog.calls.append(("drop_dataset", identifier, author))

    def drop_view(self, identifier, author=None):
        _FakeCatalog.calls.append(("drop_view", identifier, author))

    def create_dataset(self, identifier, schema, properties=None, author=None):
        _FakeCatalog.calls.append(("create_dataset", identifier, author))

    def update_dataset_sort_order(self, identifier, columns, author=None):
        _FakeCatalog.calls.append(("update_dataset_sort_order", identifier, columns, author))

    def get_relation(self, identifier):
        return (None, None)

    def rename_dataset(self, identifier, new_identifier, author=None):
        _FakeCatalog.calls.append(("rename_dataset", identifier, new_identifier, author))

    def set_workspace_properties(self, properties, author=None):
        _FakeCatalog.calls.append(("set_workspace_properties", properties, author))

    def drop_workspace(self, author=None):
        _FakeCatalog.calls.append(("drop_workspace", author))

    def collection_exists(self, collection):
        return True

    def create_collection(self, collection, properties=None, exists_ok=False, author=None):
        _FakeCatalog.calls.append(("create_collection", collection, exists_ok, author))

    def drop_collection(self, collection, author=None):
        from opteryx_catalog.exceptions import CollectionNotEmpty

        if not _FakeCatalog.collection_is_empty:
            raise CollectionNotEmpty(f"Collection is not empty: {collection}")
        _FakeCatalog.calls.append(("drop_collection", collection, author))


@pytest.fixture
def catalog_workspace():
    _FakeCatalog.calls = []
    _FakeCatalog.collection_is_empty = True
    _FakeCatalog.missing_datasets = set()
    register_workspace("cat", OpteryxConnector, catalog=_FakeCatalog)
    return _FakeCatalog


def test_drop_table_delegates_to_catalog_with_user(catalog_workspace):
    """DROP TABLE reaches the catalog carrying the session user as the dropper."""
    session = opteryx.session(user="alice", access_policies=_OWNER_POLICY)
    list(session.execute_to_morsels("DROP TABLE cat.coll.tbl"))

    assert catalog_workspace.calls == [("drop_dataset", "coll.tbl", "alice")]


def test_drop_table_unauthenticated_passes_none(catalog_workspace):
    """No session user means no dropper - not an invented one."""
    session = opteryx.session(access_policies=_OWNER_POLICY)
    list(session.execute_to_morsels("DROP TABLE cat.coll.tbl"))

    assert catalog_workspace.calls == [("drop_dataset", "coll.tbl", None)]


def test_catalog_connector_is_writable():
    """The binder gates table DDL on this; without it DROP TABLE cannot bind."""
    from opteryx.connectors.capabilities import Writable

    assert issubclass(OpteryxConnector, Writable)


def test_cluster_by_delegates_to_catalog_with_user(catalog_workspace):
    """ALTER TABLE ... CLUSTER BY reaches the catalog carrying the session user."""
    session = opteryx.session(user="alice", access_policies=_OWNER_POLICY)
    list(session.execute_to_morsels("ALTER TABLE cat.coll.tbl CLUSTER BY (name)"))

    assert catalog_workspace.calls == [
        ("update_dataset_sort_order", "coll.tbl", ["name"], "alice")
    ]


def test_cluster_by_multi_column_preserves_order(catalog_workspace):
    session = opteryx.session(user="alice", access_policies=_OWNER_POLICY)
    list(session.execute_to_morsels("ALTER TABLE cat.coll.tbl CLUSTER BY (region, name)"))

    assert catalog_workspace.calls == [
        ("update_dataset_sort_order", "coll.tbl", ["region", "name"], "alice")
    ]


def test_cluster_by_unauthenticated_passes_none(catalog_workspace):
    """No session user means no author - not an invented one."""
    session = opteryx.session(access_policies=_OWNER_POLICY)
    list(session.execute_to_morsels("ALTER TABLE cat.coll.tbl CLUSTER BY (name)"))

    assert catalog_workspace.calls == [
        ("update_dataset_sort_order", "coll.tbl", ["name"], None)
    ]


def test_drop_collection_delegates_to_catalog_with_user(catalog_workspace):
    """DROP COLLECTION reaches the catalog carrying the session user."""
    session = opteryx.session(user="alice", access_policies=_OWNER_POLICY)
    list(session.execute_to_morsels("DROP COLLECTION cat.coll"))

    assert catalog_workspace.calls == [("drop_collection", "coll", "alice")]


def test_drop_collection_unauthenticated_passes_none(catalog_workspace):
    """No session user means no dropper - not an invented one."""
    session = opteryx.session(access_policies=_OWNER_POLICY)
    list(session.execute_to_morsels("DROP COLLECTION cat.coll"))

    assert catalog_workspace.calls == [("drop_collection", "coll", None)]


def test_drop_collection_rejects_non_empty(catalog_workspace):
    """A non-empty collection is rejected rather than cascade-dropped."""
    catalog_workspace.collection_is_empty = False
    session = opteryx.session(user="alice", access_policies=_OWNER_POLICY)

    with pytest.raises(CollectionNotEmptyError):
        list(session.execute_to_morsels("DROP COLLECTION cat.coll"))

    assert catalog_workspace.calls == []


def test_rename_delegates_to_catalog_with_user(catalog_workspace):
    """ALTER TABLE ... RENAME TO reaches the catalog carrying the session user,
    with the workspace stripped from both names."""
    catalog_workspace.missing_datasets = {"coll.renamed"}
    session = opteryx.session(user="alice", access_policies=_OWNER_POLICY)
    list(session.execute_to_morsels("ALTER TABLE cat.coll.tbl RENAME TO cat.coll.renamed"))

    assert catalog_workspace.calls == [("rename_dataset", "coll.tbl", "coll.renamed", "alice")]


def test_rename_moves_between_collections(catalog_workspace):
    """A rename may change the collection as well as the dataset name."""
    catalog_workspace.missing_datasets = {"newcoll.newtbl"}
    session = opteryx.session(user="alice", access_policies=_OWNER_POLICY)
    list(session.execute_to_morsels("ALTER TABLE cat.coll.tbl RENAME TO cat.newcoll.newtbl"))

    assert catalog_workspace.calls == [("rename_dataset", "coll.tbl", "newcoll.newtbl", "alice")]


def test_rename_unauthenticated_passes_none(catalog_workspace):
    """No session user means no author - not an invented one."""
    catalog_workspace.missing_datasets = {"coll.renamed"}
    session = opteryx.session(access_policies=_OWNER_POLICY)
    list(session.execute_to_morsels("ALTER TABLE cat.coll.tbl RENAME TO cat.coll.renamed"))

    assert catalog_workspace.calls == [("rename_dataset", "coll.tbl", "coll.renamed", None)]


def test_alter_workspace_delegates_to_catalog_with_user(catalog_workspace):
    """ALTER WORKSPACE reaches the catalog with the property already typed."""
    session = opteryx.session(user="alice", access_policies=_OWNER_POLICY)
    list(session.execute_to_morsels("ALTER WORKSPACE cat SET deletion_protection TO OFF"))

    assert catalog_workspace.calls == [
        ("set_workspace_properties", {"deletion_protection": False}, "alice")
    ]


def test_alter_workspace_on_maps_to_true(catalog_workspace):
    session = opteryx.session(user="alice", access_policies=_OWNER_POLICY)
    list(session.execute_to_morsels("ALTER WORKSPACE cat SET deletion_protection TO ON"))

    assert catalog_workspace.calls == [
        ("set_workspace_properties", {"deletion_protection": True}, "alice")
    ]


def test_alter_workspace_accepts_boolean_literals(catalog_workspace):
    session = opteryx.session(user="alice", access_policies=_OWNER_POLICY)
    list(session.execute_to_morsels("ALTER WORKSPACE cat SET deletion_protection TO TRUE"))

    assert catalog_workspace.calls == [
        ("set_workspace_properties", {"deletion_protection": True}, "alice")
    ]


def test_alter_workspace_unauthenticated_passes_none(catalog_workspace):
    """No session user means no author - not an invented one."""
    session = opteryx.session(access_policies=_OWNER_POLICY)
    list(session.execute_to_morsels("ALTER WORKSPACE cat SET deletion_protection TO OFF"))

    assert catalog_workspace.calls == [
        ("set_workspace_properties", {"deletion_protection": False}, None)
    ]


def test_drop_workspace_delegates_to_catalog_with_user(catalog_workspace):
    """DROP WORKSPACE reaches the catalog carrying the session user as author."""
    session = opteryx.session(user="alice", access_policies=_OWNER_POLICY)
    list(session.execute_to_morsels("DROP WORKSPACE cat"))

    assert catalog_workspace.calls == [("drop_workspace", "alice")]


def test_drop_workspace_unauthenticated_passes_none(catalog_workspace):
    session = opteryx.session(access_policies=_OWNER_POLICY)
    list(session.execute_to_morsels("DROP WORKSPACE cat"))

    assert catalog_workspace.calls == [("drop_workspace", None)]


def test_create_collection_delegates_to_catalog_with_user(catalog_workspace):
    """CREATE COLLECTION reaches the catalog carrying the session user."""
    session = opteryx.session(user="alice", access_policies=_OWNER_POLICY)
    list(session.execute_to_morsels("CREATE COLLECTION cat.coll"))

    assert catalog_workspace.calls == [("create_collection", "coll", False, "alice")]


def test_create_collection_if_not_exists_passes_exists_ok(catalog_workspace):
    """IF NOT EXISTS is settled by the catalog in one atomic call, not by an
    exists-check here - the connector must forward it, not pre-check."""
    session = opteryx.session(user="alice", access_policies=_OWNER_POLICY)
    list(session.execute_to_morsels("CREATE COLLECTION IF NOT EXISTS cat.coll"))

    assert catalog_workspace.calls == [("create_collection", "coll", True, "alice")]


def test_create_collection_unauthenticated_passes_none(catalog_workspace):
    """No session user means no author - not an invented one."""
    session = opteryx.session(access_policies=_OWNER_POLICY)
    list(session.execute_to_morsels("CREATE COLLECTION cat.coll"))

    assert catalog_workspace.calls == [("create_collection", "coll", False, None)]


def test_create_schema_is_an_alias_for_create_collection(catalog_workspace):
    """DROP SCHEMA already aliases DROP COLLECTION; CREATE matches it."""
    session = opteryx.session(user="alice", access_policies=_OWNER_POLICY)
    list(session.execute_to_morsels("CREATE SCHEMA cat.coll"))

    assert catalog_workspace.calls == [("create_collection", "coll", False, "alice")]


# ---------------------------------------------------------------------------
# ALTER WORKSPACE ... SET writes, and the read-only workspace it describes
# ---------------------------------------------------------------------------


class _BoundCatalog(_FakeCatalog):
    """The Opteryx catalog entry of a workspace connected to another catalog."""

    kind = "iceberg"

    def get_workspace_properties(self):
        return {"catalog": {"kind": self.kind}} if self.kind else {}


class _ReadOnlyCatalog(_FakeCatalog):
    """A connected catalog nobody has allowed writes to."""

    def require_writes(self):
        from opteryx.exceptions import ReadOnlyConnectorError

        raise ReadOnlyConnectorError("read-only: ALTER WORKSPACE ro SET writes TO ON")


@pytest.fixture
def bound_workspace(monkeypatch):
    def _bind(kind):
        _FakeCatalog.calls = []
        monkeypatch.setattr(_BoundCatalog, "kind", kind)
        register_workspace("lake", OpteryxConnector, catalog=_BoundCatalog)

    return _bind


@pytest.mark.parametrize(
    "value, stored", [("ON", True), ("OFF", False), ("TRUE", True), ("FALSE", False)]
)
@pytest.mark.parametrize("name", ["writes", "expire_snapshots"])
def test_alter_workspace_writes_is_stored_on_the_workspace(bound_workspace, name, value, stored):
    bound_workspace("iceberg")
    session = opteryx.session(user="alice", access_policies=_OWNER_POLICY)
    list(session.execute_to_morsels(f"ALTER WORKSPACE lake SET {name} TO {value}"))

    assert _FakeCatalog.calls == [("set_workspace_properties", {name: stored}, "alice")]


@pytest.fixture
def not_an_owner(monkeypatch):
    """A capability that refuses everything, as this one is not an owner; records what
    it was asked. The engine alone permits everybody."""
    from opteryx.managers import permissions

    asked = []

    class Refuses(permissions.PermitAll):
        def can_perform_action(self, execution_context, table, action):
            return False

        def can_perform_workspace_action(self, execution_context, workspace, action):
            asked.append((workspace, action))
            return False

    monkeypatch.setattr(permissions, "_capability", Refuses)
    return asked


@pytest.mark.parametrize("kind", ["iceberg", None])
def test_only_an_owner_may_set_writes(bound_workspace, not_an_owner, kind):
    """The owner check comes first, so nobody else learns what the workspace is
    connected to."""
    bound_workspace(kind)
    session = opteryx.session(user="bob")
    with pytest.raises(PermissionError, match="permission to alter workspace lake"):
        list(session.execute_to_morsels("ALTER WORKSPACE lake SET writes TO ON"))
    assert not_an_owner == [("lake", "ALTER")]
    assert _FakeCatalog.calls == []


@pytest.mark.parametrize("kind", [None, "postgres"])
def test_writes_is_refused_where_there_is_no_iceberg_catalog(bound_workspace, kind):
    from opteryx.exceptions import UnsupportedSyntaxError

    bound_workspace(kind)
    session = opteryx.session(user="alice", access_policies=_OWNER_POLICY)
    with pytest.raises(UnsupportedSyntaxError, match="connected to an Iceberg catalog"):
        list(session.execute_to_morsels("ALTER WORKSPACE lake SET writes TO ON"))
    assert _FakeCatalog.calls == []


def test_writes_is_refused_by_a_catalog_with_no_workspace_properties(catalog_workspace):
    """A catalog registered in code has nowhere to keep the setting."""
    from opteryx.exceptions import UnsupportedSyntaxError

    session = opteryx.session(user="alice", access_policies=_OWNER_POLICY)
    with pytest.raises(UnsupportedSyntaxError, match="connected to an Iceberg catalog"):
        list(session.execute_to_morsels("ALTER WORKSPACE cat SET writes TO ON"))
    assert catalog_workspace.calls == []


@pytest.mark.parametrize(
    "statement",
    [
        "CREATE TABLE ro.coll.fresh (id BIGINT)",
        "CREATE TABLE ro.coll.fresh AS SELECT id FROM $planets",
        "CREATE COLLECTION ro.other",
        "DROP TABLE ro.coll.tbl",
        "DROP COLLECTION ro.coll",
        "ALTER TABLE ro.coll.tbl CLUSTER BY (name)",
        "ALTER TABLE ro.coll.tbl RENAME TO ro.coll.fresh",
        "EXPLAIN CREATE TABLE ro.coll.fresh AS SELECT id FROM $planets",
    ],
)
def test_a_read_only_workspace_refuses_writes_while_planning(statement):
    """EXPLAIN plans and never executes, so its refusal shows where the check is."""
    from opteryx.exceptions import ReadOnlyConnectorError

    _FakeCatalog.calls = []
    _FakeCatalog.missing_datasets = {"coll.fresh"}
    register_workspace("ro", OpteryxConnector, catalog=_ReadOnlyCatalog)
    session = opteryx.session(user="alice", access_policies=_OWNER_POLICY)
    with pytest.raises(ReadOnlyConnectorError, match="ALTER WORKSPACE ro SET writes TO ON"):
        list(session.execute_to_morsels(statement))
    assert _FakeCatalog.calls == []


def test_permission_is_checked_before_the_read_only_state(not_an_owner):
    register_workspace("ro", OpteryxConnector, catalog=_ReadOnlyCatalog)
    session = opteryx.session(user="bob")
    with pytest.raises(Exception, match="permission"):
        list(session.execute_to_morsels("DROP TABLE ro.coll.tbl"))
