# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""ALTER TABLE ... SET / UNSET TBLPROPERTIES ('snapshot_retention_days' = '<days>').

How many days of snapshots the catalog keeps for time travel, settable in SQL so a
workspace template run through the Jobs API can set it. It is not a property-map entry:
the Opteryx connector writes the catalog's maintenance-policy key
`retained-snapshot-age-days` (what snapshot expiry reads), reports it back through
`relation_properties`, and SHOW CREATE TABLE re-issues it. Unset, the catalog's default
(None) keeps only the current snapshot. Runs against a stand-in catalog, offline.
"""

import os
import sys
from types import SimpleNamespace

_CATALOG_REPO = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..", "..", "..", "opteryx-catalog")
)
if os.path.isdir(_CATALOG_REPO) and _CATALOG_REPO not in sys.path:
    sys.path.insert(1, _CATALOG_REPO)

import pytest

import opteryx
from draken.morsels.morsel import Morsel
from opteryx.connectors import register_workspace
from opteryx.connectors.local_store_connector import LocalStoreConnector
from opteryx.connectors.opteryx_connector import OpteryxConnector
from opteryx.exceptions import UnsupportedSyntaxError
from opteryx.models.create_statement import render_create_table

_OWNER_POLICY = [{"pattern": "*", "role": "owner"}]


class _FakeCatalog:
    calls = []
    policy = {}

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
            metadata=SimpleNamespace(
                properties={"search_column": "body"},
                maintenance_policy=dict(_FakeCatalog.policy),
            ),
        )

    def update_dataset_maintenance_policy(self, identifier, policy, author=None):
        _FakeCatalog.calls.append(("policy", identifier, policy, author))
        _FakeCatalog.policy.update(policy)
        return dict(_FakeCatalog.policy)

    def set_dataset_property(self, identifier, name, value, author=None):
        _FakeCatalog.calls.append(("property", identifier, name, value, author))

    def unset_dataset_property(self, identifier, name, author=None):
        _FakeCatalog.calls.append(("unset", identifier, name, author))
        return True


@pytest.fixture
def catalog():
    _FakeCatalog.calls = []
    _FakeCatalog.policy = {"retained-snapshot-age-days": None, "compaction-policy": "performance"}
    register_workspace("cat", OpteryxConnector, catalog=_FakeCatalog)
    return _FakeCatalog


def _run(sql, user="alice"):
    session = opteryx.session(user=user, access_policies=_OWNER_POLICY)
    return list(session.execute_to_morsels(sql))


# --- SET writes the maintenance policy, not the property map ---------------------


@pytest.mark.parametrize("value", ["'60'", "60", "'060'", "' 60 '"])
def test_sets_the_maintenance_policy_with_the_user(catalog, value):
    _run(f"ALTER TABLE cat.coll.tbl SET TBLPROPERTIES ('snapshot_retention_days' = {value})")
    assert catalog.calls == [("policy", "coll.tbl", {"retained-snapshot-age-days": 60}, "alice")]


def test_unquoted_key_is_the_same_property(catalog):
    _run("ALTER TABLE cat.coll.tbl SET TBLPROPERTIES (snapshot_retention_days = '7')")
    assert catalog.calls == [("policy", "coll.tbl", {"retained-snapshot-age-days": 7}, "alice")]


def test_the_cap_is_accepted(catalog):
    _run("ALTER TABLE cat.coll.tbl SET TBLPROPERTIES ('snapshot_retention_days' = '3650')")
    assert catalog.calls[0][2] == {"retained-snapshot-age-days": 3650}


@pytest.mark.parametrize(
    "value",
    ["'0'", "'-1'", "'3651'", "'60.5'", "'sixty'", "''", "0", "1e3"],
)
def test_a_value_that_is_not_1_to_3650_days_reaches_no_catalog(catalog, value):
    with pytest.raises(UnsupportedSyntaxError, match="whole number of days from 1 to 3650"):
        _run(f"ALTER TABLE cat.coll.tbl SET TBLPROPERTIES ('snapshot_retention_days' = {value})")
    assert catalog.calls == []


def test_it_asks_for_alter_and_a_refusal_reaches_no_catalog(catalog, monkeypatch):
    # The engine names the action; the deployment's capability decides who holds it
    # (opteryx-access gives ALTER to `owner` only). Shortening retention gives history
    # away for good, so it is the same ALTER as CLUSTER BY, not a writer's WRITE.
    from opteryx import managers

    asked = []

    def refuse_alter(execution_context, table, action="READ"):
        asked.append((table, action))
        return action != "ALTER"

    monkeypatch.setattr(managers.permissions, "can_perform_action", refuse_alter)
    with pytest.raises(PermissionError):
        _run("ALTER TABLE cat.coll.tbl SET TBLPROPERTIES ('snapshot_retention_days' = '60')")
    assert ("cat.coll.tbl", "ALTER") in asked
    assert catalog.calls == []


def test_search_column_still_goes_to_the_property_map(catalog):
    _run("ALTER TABLE cat.coll.tbl SET TBLPROPERTIES ('search_column' = 'body')")
    assert catalog.calls == [("property", "coll.tbl", "search_column", "body", "alice")]


# --- read back --------------------------------------------------------------------


def test_relation_properties_reports_the_retention(catalog):
    connector = OpteryxConnector(dataset="cat.coll.tbl", catalog=_FakeCatalog)
    assert "snapshot_retention_days" not in connector.relation_properties("cat.coll.tbl")
    catalog.policy["retained-snapshot-age-days"] = 60
    assert connector.relation_properties("cat.coll.tbl") == {
        "search_column": "body",
        "snapshot_retention_days": "60",
    }


@pytest.mark.parametrize("stored", [None, 0])
def test_current_only_is_not_reported(catalog, stored):
    # Expiry reads None and 0 alike as "keep only the current snapshot".
    catalog.policy["retained-snapshot-age-days"] = stored
    connector = OpteryxConnector(dataset="cat.coll.tbl", catalog=_FakeCatalog)
    assert "snapshot_retention_days" not in connector.relation_properties("cat.coll.tbl")


def test_show_create_table_reissues_the_retention():
    schema = SimpleNamespace(columns=[])
    script = render_create_table(
        "cat.coll.tbl",
        schema,
        properties={"snapshot_retention_days": "60", "search_column": "body", "other": "x"},
    )
    assert script.endswith(
        "ALTER TABLE cat.coll.tbl SET TBLPROPERTIES ('search_column' = 'body');\n\n"
        "ALTER TABLE cat.coll.tbl SET TBLPROPERTIES ('snapshot_retention_days' = '60');"
    )
    assert "'other'" not in script


# --- UNSET puts the default back ---------------------------------------------------


def test_unset_restores_current_only(catalog):
    catalog.policy["retained-snapshot-age-days"] = 60
    _run("ALTER TABLE cat.coll.tbl UNSET TBLPROPERTIES ('snapshot_retention_days')")
    assert catalog.calls == [("policy", "coll.tbl", {"retained-snapshot-age-days": None}, "alice")]


def test_unset_when_not_set_needs_if_exists(catalog):
    with pytest.raises(UnsupportedSyntaxError, match="no `snapshot_retention_days` property"):
        _run("ALTER TABLE cat.coll.tbl UNSET TBLPROPERTIES ('snapshot_retention_days')")
    _run("ALTER TABLE cat.coll.tbl UNSET TBLPROPERTIES IF EXISTS ('snapshot_retention_days')")
    assert catalog.calls == []


# --- a local store records it as a property ---------------------------------------


def test_local_store_keeps_it_and_shows_it(tmp_path):
    register_workspace("ws", LocalStoreConnector, store_root=str(tmp_path))
    session = opteryx.session(user="alice", access_policies=_OWNER_POLICY)
    list(session.execute_to_morsels("CREATE TABLE ws.docs (id BIGINT, body VARCHAR)"))
    list(
        session.execute_to_morsels(
            "ALTER TABLE ws.docs SET TBLPROPERTIES ('snapshot_retention_days' = '60')"
        )
    )
    connector = LocalStoreConnector(dataset="ws.docs", store_root=str(tmp_path))
    assert connector.relation_properties("ws.docs") == {"snapshot_retention_days": "60"}

    result = Morsel.combine(list(session.execute_to_morsels("SHOW CREATE TABLE ws.docs")))
    [script] = result.column(b"create_statement").to_pylist()
    assert "SET TBLPROPERTIES ('snapshot_retention_days' = '60')" in script
