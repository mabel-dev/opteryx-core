# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""`information_schema.unique_keys`: one row per declared key, to who can read its table."""

import pytest
from tests.storage.test_information_schema_column_relationships import _install
from tests.storage.test_information_schema_column_relationships import _morsels_to_rows
from tests.storage.test_information_schema_column_relationships import _NOW_MS
from tests.storage.test_information_schema_column_relationships import _OWNER_POLICY
from tests.storage.test_information_schema_column_relationships import permissions_state  # noqa: F401 - a fixture

import opteryx
from opteryx.connectors import register_workspace
from opteryx.connectors.opteryx_connector import OpteryxConnector


def _key(collection, dataset):
    return {
        "name": f"{dataset}_uk", "workspace": "uniq", "collection": collection, "dataset": dataset,
        "column": "id", "asserted-by": "olive", "asserted-at-ms": _NOW_MS,
    }  # fmt: skip


KEYS = [_key("helpdesk", "tickets"), _key("crm", "customers")]


class _Older:
    """A catalog from before unique keys."""

    def __init__(self, workspace=None, **kwargs):
        self.calls = []


class _Catalog(_Older):
    asked = []

    def list_unique_keys(self, identifier):
        self.asked.append(identifier)
        return [key for key in KEYS if f"{key['collection']}.{key['dataset']}" == identifier]

    def list_workspace_unique_keys(self):
        self.asked.append("*")
        return KEYS


@pytest.fixture
def select(permissions_state):
    def select(where="", catalog=_Catalog, readable=("helpdesk.tickets", "crm.customers")):
        _Catalog.asked.clear()
        register_workspace("uniq", OpteryxConnector, catalog=catalog)
        _install(permissions_state, readable={f"uniq.{table}" for table in readable})
        session = opteryx.session(user="alice", access_policies=_OWNER_POLICY)
        return _morsels_to_rows(
            session.execute_to_morsels(f"SELECT * FROM uniq.information_schema.unique_keys {where}")
        )

    return select


def test_every_key_is_listed(select):
    rows = select()
    assert {row["table_name"]: row["constraint_name"] for row in rows} == {
        "helpdesk.tickets": "tickets_uk",
        "crm.customers": "customers_uk",
    }
    assert (rows[0]["column_name"], rows[0]["asserted_by"]) == ("id", "olive")
    assert rows[0]["asserted_at"] is not None


def test_a_key_on_a_table_the_caller_cannot_read_is_not_listed(select):
    assert [row["table_name"] for row in select(readable=("helpdesk.tickets",))] == ["helpdesk.tickets"]
    assert select(readable=()) == []


def test_one_table_is_one_read(select):
    rows = select("WHERE table_name = 'crm.customers'")
    assert [row["constraint_name"] for row in rows] == ["customers_uk"]
    assert set(_Catalog.asked) == {"crm.customers"}
    assert select("WHERE constraint_name = 'nothing'") == []


def test_an_older_catalog_has_none(select):
    assert select(catalog=_Older) == []
