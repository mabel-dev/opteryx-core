# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""ALTER TABLE ... SET TBLPROPERTIES ('search_column' = '<column>').

The only settable table property: it names the text column OData `$search` matches.
The binder checks the column exists and is text and stores its canonical spelling;
the catalog is reached with the session user. Runs against a stand-in catalog, offline.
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
from opteryx.connectors import register_workspace
from opteryx.connectors.opteryx_connector import OpteryxConnector
from opteryx.exceptions import UnsupportedSyntaxError

_OWNER_POLICY = [{"pattern": "*", "role": "owner"}]


class _FakeCatalog:
    calls = []

    def __init__(self, workspace=None, **kwargs):
        pass

    def dataset_exists(self, identifier):
        return True

    def get_relation(self, identifier):
        return (None, None)

    def load_dataset(self, identifier):
        columns = [{"name": "id", "type": "INTEGER"}, {"name": "Body", "type": "VARCHAR"}]
        return SimpleNamespace(schema=lambda: SimpleNamespace(name=identifier, columns=columns))

    def set_dataset_property(self, identifier, name, value, author=None):
        _FakeCatalog.calls.append((identifier, name, value, author))


@pytest.fixture
def catalog_workspace():
    _FakeCatalog.calls = []
    register_workspace("cat", OpteryxConnector, catalog=_FakeCatalog)
    return _FakeCatalog


def _run(sql, user="alice"):
    session = opteryx.session(user=user, access_policies=_OWNER_POLICY)
    return list(session.execute_to_morsels(sql))


def test_sets_the_canonical_column_name_with_the_user(catalog_workspace):
    _run("ALTER TABLE cat.coll.tbl SET TBLPROPERTIES ('search_column' = 'body')")
    assert catalog_workspace.calls == [("coll.tbl", "search_column", "Body", "alice")]


def test_unquoted_key_is_the_same_property(catalog_workspace):
    _run("ALTER TABLE cat.coll.tbl SET TBLPROPERTIES (search_column = 'Body')")
    assert catalog_workspace.calls == [("coll.tbl", "search_column", "Body", "alice")]


@pytest.mark.parametrize(
    "sql, message",
    [
        ("ALTER TABLE cat.coll.tbl SET TBLPROPERTIES ('search_column' = 'missing')", "no column `missing`"),
        ("ALTER TABLE cat.coll.tbl SET TBLPROPERTIES ('search_column' = 'id')", "not VARCHAR"),
        ("ALTER TABLE cat.coll.tbl SET TBLPROPERTIES ('colour' = 'red')", "not a property"),
        ("ALTER TABLE cat.coll.tbl SET TBLPROPERTIES ('search_column' = 1)", "quoted string"),
        (
            "ALTER TABLE cat.coll.tbl SET TBLPROPERTIES ('search_column' = 'body', 'search_column' = 'id')",
            "one property per statement",
        ),
    ],
)
def test_refusals_reach_no_catalog(catalog_workspace, sql, message):
    with pytest.raises(UnsupportedSyntaxError, match=message):
        _run(sql)
    assert catalog_workspace.calls == []


class _MaterializedViewCatalog(_FakeCatalog):
    def get_materialized_view(self, identifier):
        return {}


def test_a_materialized_view_takes_the_property():
    # Changes how the view is served, not its rows - the one ALTER a materialized view allows.
    _FakeCatalog.calls = []
    register_workspace("mv", OpteryxConnector, catalog=_MaterializedViewCatalog)
    _run("ALTER TABLE mv.coll.tbl SET TBLPROPERTIES ('search_column' = 'body')")
    assert _FakeCatalog.calls == [("coll.tbl", "search_column", "Body", "alice")]


def test_a_connector_without_a_catalog_says_so():
    # $planets is virtual, so not Writable at all.
    with pytest.raises(Exception, match="does not support"):
        _run("ALTER TABLE $planets SET TBLPROPERTIES ('search_column' = 'name')")
