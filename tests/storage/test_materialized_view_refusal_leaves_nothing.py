# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""A refused CREATE MATERIALIZED VIEW leaves nothing behind.

The statement is a CTAS followed by registration, and registration used to be the
only place its rules were enforced, so a refusal arrived after the backing table was
committed. The table stayed: a BASE TABLE under the view's name with no registration
(personal.ginny.fix_first, 2026-12-16, refused for reading across workspaces), which
the next CREATE MATERIALIZED VIEW then refused as an existing relation.

Two defences, both tested here:

* rules that can be judged from the names alone (`validate_materialized_view`) are
  checked before the commit, so nothing is ever published;
* a refusal only registration can make drops the table this statement created.
"""

import pytest

import opteryx
from opteryx.connectors import connector_factory
from opteryx.connectors import register_workspace
from opteryx.connectors.local_store_connector import LocalStoreConnector
from opteryx.connectors.opteryx_connector import OpteryxConnector

_OWNER_POLICY = [{"pattern": "*", "role": "owner"}]


def _run(session, sql):
    return list(session.execute_to_morsels(sql))


def _exists(relation):
    return connector_factory(relation, telemetry=None).relation_exists(relation)


class _FakeMvCatalog:
    """Just enough opteryx_catalog for OpteryxConnector's materialized view rules."""

    registered = []

    def __init__(self, workspace=None, **kwargs):
        pass

    def create_materialized_view(self, name, sql, sources, author=None, update_if_exists=False):
        _FakeMvCatalog.registered.append((name, list(sources)))


def _route_through_catalog_rules(monkeypatch, *, validate=True):
    """Give the local store the real OpteryxConnector rules (it has none of its own)."""
    register_workspace("mvcat", OpteryxConnector, catalog=_FakeMvCatalog)
    catalog_rules = connector_factory("mvcat.any.thing", telemetry=None)
    _FakeMvCatalog.registered = []

    def register(self, relation_name, sql, source_tables, author=None):
        catalog_rules.register_materialized_view(relation_name, sql, source_tables, author=author)

    monkeypatch.setattr(LocalStoreConnector, "register_materialized_view", register)
    if validate:
        monkeypatch.setattr(
            LocalStoreConnector,
            "validate_materialized_view",
            lambda self, relation_name, source_tables: catalog_rules.validate_materialized_view(
                relation_name, source_tables
            ),
        )


@pytest.fixture
def two_workspaces(tmp_path):
    register_workspace("mine", LocalStoreConnector, store_root=str(tmp_path / "mine_root"))
    register_workspace("feeds", LocalStoreConnector, store_root=str(tmp_path / "feeds_root"))
    owner = opteryx.session(user="olive", access_policies=_OWNER_POLICY)
    _run(owner, "CREATE TABLE feeds.nvd (cve_id VARCHAR, cvss DOUBLE)")
    _run(owner, "INSERT INTO feeds.nvd VALUES ('CVE-1', 9.8)")
    _run(owner, "CREATE TABLE mine.findings (cve_id VARCHAR)")
    _run(owner, "INSERT INTO mine.findings VALUES ('CVE-1')")
    return owner


_CROSS_WORKSPACE_MV = (
    "CREATE MATERIALIZED VIEW mine.fix_first AS "
    "SELECT f.cve_id, n.cvss FROM mine.findings AS f JOIN feeds.nvd AS n ON f.cve_id = n.cve_id"
)


def test_cross_workspace_refusal_publishes_no_table(two_workspaces, monkeypatch):
    """The names-only rule fires before the commit: nothing is published at all."""
    _route_through_catalog_rules(monkeypatch)
    dropped = []
    monkeypatch.setattr(
        LocalStoreConnector,
        "drop_relation",
        lambda self, *a, **k: dropped.append(a),
    )

    with pytest.raises(ValueError, match="cannot read across workspaces"):
        _run(two_workspaces, _CROSS_WORKSPACE_MV)

    assert not _exists("mine.fix_first")
    assert _FakeMvCatalog.registered == []
    assert dropped == []  # refused before the commit, so there was nothing to roll back


def test_refusal_at_registration_drops_the_created_table(two_workspaces, monkeypatch):
    """A store that only refuses at registration: the CTAS is rolled back."""
    _route_through_catalog_rules(monkeypatch, validate=False)

    with pytest.raises(ValueError, match="cannot read across workspaces"):
        _run(two_workspaces, _CROSS_WORKSPACE_MV)

    assert not _exists("mine.fix_first")
    assert _FakeMvCatalog.registered == []
    # And the name is free again: the corrected statement now succeeds.
    monkeypatch.undo()
    _run(
        two_workspaces,
        "CREATE MATERIALIZED VIEW mine.fix_first AS SELECT cve_id FROM mine.findings",
    )
    assert _exists("mine.fix_first")
    assert connector_factory("mine.fix_first", telemetry=None).is_materialized_view(
        "mine.fix_first"
    )


def test_catalog_refusal_drops_the_created_table(two_workspaces, monkeypatch):
    """Any registration refusal, not only the workspace rule."""

    def refuse(self, relation_name, sql, source_tables, author=None):
        raise ValueError(f"CREATE MATERIALIZED VIEW {relation_name}: refused by the catalog")

    monkeypatch.setattr(LocalStoreConnector, "register_materialized_view", refuse)

    with pytest.raises(ValueError, match="refused by the catalog"):
        _run(
            two_workspaces,
            "CREATE MATERIALIZED VIEW mine.mv AS SELECT cve_id FROM mine.findings",
        )
    assert not _exists("mine.mv")


def test_refusal_is_raised_even_when_cleanup_fails(two_workspaces, monkeypatch):
    """The caller sees the refusal, with the leftover named beside it."""

    def refuse(self, relation_name, sql, source_tables, author=None):
        raise ValueError("refused by the catalog")

    def cannot_drop(self, *args, **kwargs):
        raise RuntimeError("store unavailable")

    monkeypatch.setattr(LocalStoreConnector, "register_materialized_view", refuse)
    monkeypatch.setattr(LocalStoreConnector, "drop_relation", cannot_drop)

    with pytest.raises(ValueError, match="refused by the catalog") as raised:
        _run(
            two_workspaces,
            "CREATE MATERIALIZED VIEW mine.mv AS SELECT cve_id FROM mine.findings",
        )
    assert any("could not be removed" in note for note in raised.value.__notes__)


def test_refused_replace_keeps_the_existing_view(two_workspaces, monkeypatch):
    """CREATE OR REPLACE over an existing view is not dropped on refusal: the view the
    caller had is still there, still registered."""
    _run(
        two_workspaces,
        "CREATE MATERIALIZED VIEW mine.mv AS SELECT cve_id FROM mine.findings",
    )

    def refuse(self, relation_name, sql, source_tables, author=None):
        raise ValueError("refused by the catalog")

    monkeypatch.setattr(LocalStoreConnector, "register_materialized_view", refuse)
    with pytest.raises(ValueError, match="refused by the catalog"):
        _run(
            two_workspaces,
            "CREATE OR REPLACE MATERIALIZED VIEW mine.mv AS SELECT cve_id FROM mine.findings",
        )
    assert _exists("mine.mv")
    assert connector_factory("mine.mv", telemetry=None).is_materialized_view("mine.mv")


def test_replace_refused_by_the_workspace_rule_keeps_the_old_contents(two_workspaces, monkeypatch):
    """Validated before the commit, so a refused replace does not replace anything."""
    _run(
        two_workspaces,
        "CREATE MATERIALIZED VIEW mine.mv AS SELECT cve_id FROM mine.findings",
    )
    _route_through_catalog_rules(monkeypatch)
    with pytest.raises(ValueError, match="cannot read across workspaces"):
        _run(
            two_workspaces,
            "CREATE OR REPLACE MATERIALIZED VIEW mine.mv AS "
            "SELECT f.cve_id, n.cvss FROM mine.findings AS f "
            "JOIN feeds.nvd AS n ON f.cve_id = n.cve_id",
        )
    monkeypatch.undo()
    columns = [
        name.decode() if isinstance(name, bytes) else name
        for morsel in two_workspaces.execute_to_morsels("SELECT * FROM mine.mv")
        if morsel is not None
        for name in morsel.column_names
    ]
    assert columns == ["cve_id"]
