"""
Where tasks, triggers and materialized-view registrations are kept.

They are catalog TEXT, so they follow views (test_view_store_routing.py): into the
workspace's own Opteryx catalog entry, wherever its tables are. A catalog that is not
Opteryx's says so with `serves_catalog_records = False`, and has no trigger code of its
own, so the connector also tells the entry about each commit made there.
"""

import os
import sys
from collections import namedtuple
from types import SimpleNamespace

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import pytest

from opteryx import connectors
from opteryx.connectors import Resolution
from opteryx.connectors import connector_factory
from opteryx.connectors.opteryx_connector import OpteryxConnector
from opteryx.exceptions import CollectionNotEmptyError
from opteryx.exceptions import DatasetNotFoundError
from opteryx.exceptions import UnsupportedSyntaxError

Version = namedtuple("Version", "snapshot_id order sequence")
NEW, OLD = Version(5, 2, "t"), Version(9, 1, "t")


class Dataset:
    committed_version = None
    committed_parent = None
    current_version = OLD

    def __init__(self, commits):
        self.commits = commits

    def _commit(self, *_args, **_kwargs):
        if self.commits:
            self.committed_version, self.committed_parent = NEW, OLD

    add_files = truncate = truncate_and_add_files = merge_commit = compaction_commit = _commit


class External:
    """A bound catalog: it has tables, and nothing to keep a definition in."""

    serves_catalog_records = False
    commits = True

    def __init__(self, log):
        self.log = log
        self.tables = {"ns.t", "ns.mv"}

    def dataset_exists(self, name):
        return name in self.tables

    def collection_exists(self, _name):
        return True

    def load_dataset(self, _name):
        return Dataset(self.commits)

    def create_dataset_with_files(self, *_args, **_kwargs):
        return self.load_dataset(None)

    def drop_dataset(self, name, author=None):
        self.log.append(("external", "drop_dataset", name))
        self.tables.discard(name)

    def drop_collection(self, name, author=None):
        self.log.append(("external", "drop_collection", name))


class Entry:
    """The workspace's own Opteryx catalog entry; whatever it is asked is logged."""

    serves_catalog_records = True
    views = ("ns.mv",)
    holds = False
    refuses_drop = False

    def __init__(self, log):
        self.log = log

    def get_workspace_properties(self):
        return {"owner": "me"}

    def get_materialized_view(self, name):
        from opteryx_catalog.exceptions import MaterializedViewError

        if name not in self.views:
            raise MaterializedViewError(name)
        return {"sql": "SELECT 1", "source-tables": ["ws.ns.t"]}

    def collection_holds_definitions(self, _name):
        return self.holds

    def refuse_drop_of_external_table(self, name):
        if self.refuses_drop:
            raise ValueError(f"a view reads {name}")

    def __getattr__(self, method):
        if method.startswith("_"):
            raise AttributeError(method)

        def call(*args, **kwargs):
            self.log.append(("entry", method, *args, *([kwargs] if kwargs else [])))

        return call


@pytest.fixture(autouse=True)
def no_other_workspaces(monkeypatch):
    """Whatever another module registered must not answer for `ws`."""
    monkeypatch.setattr(connectors, "_storage_prefixes", {})
    monkeypatch.setattr(connectors, "_default_connector", None)
    monkeypatch.setattr(connectors, "_connector_cache", {})
    monkeypatch.setattr(connectors, "_connector_versions", {})


@pytest.fixture
def bound(monkeypatch):
    """(connector for the data, the entry, the external catalog, the log of calls)"""
    log = []
    entry, external = Entry(log), External(log)

    def resolver(catalog):
        config = {"catalog": lambda *_args, **_kwargs: catalog}
        return lambda name: Resolution(connector=OpteryxConnector, config=config, version="1")

    monkeypatch.setattr(connectors, "_workspace_resolver", resolver(external))
    monkeypatch.setattr(connectors, "_workspace_settings_resolver", resolver(entry))
    monkeypatch.setattr(OpteryxConnector, "_catalog_manifest_bytes", lambda *_: b"")
    return connector_factory("ws.ns.t", telemetry=None), entry, external, log


COMMITS = {
    "insert": lambda c: c.insert("ws.ns.t", [], author="me"),
    "truncate": lambda c: c.truncate_relation("ws.ns.t", author="me"),
    "merge": lambda c: c.merge_commit("ws.ns.t", [], {}, author="me", baseline_snapshot_id=1),
    "optimize": lambda c: c.compaction_commit("ws.ns.t", [], [], author="me"),
}


@pytest.mark.parametrize("statement", COMMITS)
def test_the_entry_is_told_of_a_commit_to_the_bound_catalog(bound, statement):
    connector, _entry, _external, log = bound
    COMMITS[statement](connector)
    told = {"parent": OLD, "author": "me", "user_created": statement != "optimize"}
    assert log == [("entry", "external_table_committed", "ns.t", NEW, told)]


@pytest.mark.parametrize("statement", COMMITS)
def test_a_statement_that_committed_nothing_tells_it_nothing(bound, statement):
    connector, _entry, external, log = bound
    external.commits = False
    COMMITS[statement](connector)
    assert log == []


def test_an_older_dataset_that_reports_no_version_still_commits(bound, monkeypatch):
    connector, _entry, external, log = bound
    monkeypatch.setattr(
        external,
        "load_dataset",
        lambda _name: SimpleNamespace(truncate=lambda **_kwargs: log.append("committed")),
    )
    connector.truncate_relation("ws.ns.t", author="me")
    assert log == ["committed"]


def test_an_entry_that_cannot_be_found_stops_the_write_before_it_commits(bound, monkeypatch):
    connector, _entry, external, _log = bound
    loaded = []
    external.load_dataset = lambda name: loaded.append(name) or Dataset(True)
    monkeypatch.setattr(connectors, "_workspace_settings_resolver", None)
    monkeypatch.setattr(connectors, "_connector_cache", {})
    with pytest.raises(ValueError, match="settings resolver"):
        connector.truncate_relation("ws.ns.t", author="me")
    assert loaded == []


@pytest.mark.parametrize(
    "call, method",
    [
        (lambda c: c.alter_task_statement("ws.ns.k", "SELECT 1"), "alter_task_statement"),
        (lambda c: c.drop_task("ws.ns.k", if_exists=True), "drop_task"),
        (lambda c: c.add_listener("ws.ns.k", user="u", outcome="error"), "add_listener"),
        (lambda c: c.drop_listener("ws.ns.k", user="u"), "drop_listener"),
        (lambda c: c.set_trigger_owner("ws.ns.t", "g", "you"), "set_trigger_owner"),
        (lambda c: c.set_trigger_suspended("ws.ns.t", "g", True), "set_trigger_suspended"),
        (
            lambda c: c.set_trigger_minimum_interval("ws.ns.t", "g", 5),
            "set_trigger_minimum_interval",
        ),
        (lambda c: c.drop_trigger("ws.ns.t", "g"), "drop_trigger"),
        (lambda c: c.set_materialized_view_owner("ws.ns.mv", "you"), "set_materialized_view_owner"),
        (
            lambda c: c.set_materialized_view_suspended("ws.ns.mv", True),
            "set_materialized_view_suspended",
        ),
        (
            lambda c: c.mark_materialized_view_refreshed("ws.ns.mv", "succeeded"),
            "mark_materialized_view_refreshed",
        ),
        (
            lambda c: c.register_materialized_view("ws.ns.mv", "SELECT 1", ["ws.ns.t"]),
            "create_materialized_view",
        ),
    ],
)
def test_a_definition_is_changed_in_the_entry(bound, call, method):
    connector, _entry, _external, log = bound
    call(connector)
    assert ("entry", method) in [line[:2] for line in log]


def test_the_view_marker_is_the_entrys(bound):
    connector, *_ = bound
    assert connector.is_materialized_view("ws.ns.mv")
    assert not connector.is_materialized_view("ws.ns.t")
    assert connector.materialized_view_sources("ws.ns.mv") == ["ws.ns.t"]


def test_a_trigger_records_the_tables_version_first(bound):
    connector, _entry, _external, log = bound
    connector.create_trigger("ws.ns.t", "g", "ws.ns.k", author="me")
    assert [line[1] for line in log] == ["note_external_head", "create_trigger"]
    assert log[0][2:] == ("ns.t", OLD)


def test_a_task_cannot_take_a_bound_tables_name(bound):
    connector, _entry, _external, log = bound
    with pytest.raises(ValueError, match="already the name of a table"):
        connector.create_task("ws.ns.t", "SELECT 1", author="me")
    connector.create_task("ws.ns.k", "SELECT 1", author="me")
    assert [line[1] for line in log] == ["create_task"]


# ── drops ─────────────────────────────────────────────────────────────────────


def test_a_dropped_table_takes_its_records_with_it(bound):
    connector, _entry, _external, log = bound
    connector.drop_relation("ws.ns.t", author="me")
    assert [line[1] for line in log] == ["drop_dataset", "external_table_dropped"]


@pytest.mark.parametrize("drop", ["drop_relation", "drop_materialized_view"])
def test_a_table_a_view_reads_is_not_dropped(bound, drop):
    connector, entry, _external, log = bound
    entry.refuses_drop = True
    with pytest.raises(ValueError, match="a view reads"):
        getattr(connector, drop)("ws.ns.mv", author="me")
    assert log == []


def test_a_views_rows_are_dropped_before_its_registration(bound):
    connector, _entry, external, log = bound
    connector.drop_materialized_view("ws.ns.mv", author="me")
    assert [line[1] for line in log] == ["drop_dataset", "drop_materialized_view"]

    log.clear()  # another engine had dropped the rows
    connector.drop_materialized_view("ws.ns.mv", author="me")
    assert [line[1] for line in log] == ["drop_materialized_view"]


def test_dropping_a_view_that_is_not_there(bound):
    connector, _entry, _external, log = bound
    connector.drop_materialized_view("ws.ns.none", if_exists=True)
    with pytest.raises(DatasetNotFoundError):
        connector.drop_materialized_view("ws.ns.none")
    assert log == []


def test_a_collection_holding_a_definition_is_not_dropped(bound):
    connector, entry, _external, log = bound
    entry.holds = True
    with pytest.raises(CollectionNotEmptyError):
        connector.drop_collection("ws.ns")
    entry.holds = False
    connector.drop_collection("ws.ns")
    assert [line[1] for line in log] == ["drop_collection"]


# ── one catalog, or none ──────────────────────────────────────────────────────


def test_an_external_catalog_with_no_entry_beside_it_refuses_definitions(monkeypatch):
    external = External([])
    monkeypatch.setattr(connectors, "_workspace_resolver", None)
    monkeypatch.setattr(connectors, "_workspace_settings_resolver", None)
    monkeypatch.setattr(
        connectors,
        "connector_factory",
        lambda *_args, **_kwargs: OpteryxConnector(catalog=lambda *_a, **_k: external),
    )
    connector = OpteryxConnector(catalog=lambda *_args, **_kwargs: external)
    for call in (
        lambda: connector.create_task("ws.ns.k", "SELECT 1"),
        lambda: connector.create_trigger("ws.ns.t", "g", "ws.ns.k"),
        lambda: connector.validate_materialized_view("ws.ns.mv", ["ws.ns.t"]),
    ):
        with pytest.raises(UnsupportedSyntaxError, match="needs an Opteryx catalog"):
            call()
    assert not connector.is_task("ws.ns.k")
    assert not connector.is_materialized_view("ws.ns.t")
    connector.truncate_relation("ws.ns.t")


def test_an_opteryx_workspace_is_never_looked_up_twice(bound, monkeypatch):
    """Both resolvers give a connector each for one catalog; that is not two places."""
    connector, entry, external, _log = bound
    external.serves_catalog_records = True
    monkeypatch.setattr(
        connectors, "_workspace_settings_resolver", lambda _name: pytest.fail("looked up")
    )
    assert connector._external_definitions("ws") is None
    connector.truncate_relation("ws.ns.t")


def test_a_graph_is_read_from_the_entry(bound, monkeypatch):
    from opteryx.planner import graph_table

    _connector, entry, _external, _log = bound
    monkeypatch.setattr(
        OpteryxConnector,
        "get_property_graph",
        lambda self, _name: SimpleNamespace(statement=self._get_catalog("ws")),
    )
    assert graph_table._definition("ws.ns.g") is entry
