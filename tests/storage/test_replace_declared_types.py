# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""A replace of a relation that keeps its schema writes the types that schema declares.

A catalog replaces a relation's files and leaves its schema alone. On 2027-01-01 a release
settled one expression of a materialized view as INT64 where the view had been created
FLOAT64, and every refresh after it wrote a file that the view's own schema could not read.
"""

import pytest

import opteryx
from opteryx.connectors import register_workspace
from opteryx.connectors.local_store_connector import LocalStoreConnector
from opteryx.exceptions import UnsupportedSyntaxError

_OWNER_POLICY = [{"pattern": "*", "role": "owner"}]


class _KeepsItsSchema(LocalStoreConnector):
    """A local store that replaces as the catalog connector does: the schema stays."""

    supports_schema_evolution_on_replace = False

    def replace_relation(self, relation_name, schema, rows, **kwargs):
        super().replace_relation(
            relation_name, self.relation_schema(relation_name), rows, **kwargs
        )


def _session(tmp_path):
    register_workspace("ws", _KeepsItsSchema, store_root=str(tmp_path))
    return opteryx.session(user="alice", access_policies=_OWNER_POLICY)


def _run(session, sql):
    out = {}
    for morsel in session.execute_to_morsels(sql):
        if morsel is not None:
            for name, values in morsel.to_arrow().to_pydict().items():
                out.setdefault(name, []).extend(values)
    return out


def _view_created_as(session, created, now):
    """A view made when its definition gave `created`, whose definition gives `now`."""
    import json

    from opteryx.connectors import connector_factory

    _run(session, f"CREATE MATERIALIZED VIEW ws.mv AS SELECT {created} AS v, a FROM ws.src")
    store = connector_factory("ws.mv", telemetry=None)
    path = f"{store._relation_dir('ws.mv')}/materialized_view.json"
    with open(path) as file:
        text = file.read()
    record = json.loads(text)
    key = next(k for k, v in record.items() if isinstance(v, str) and "SELECT" in v)
    record[key] = f"SELECT {now} AS v, a FROM ws.src"
    with open(path, "w") as file:
        json.dump(record, file)


def _source(session):
    _run(session, "CREATE TABLE ws.src (a BIGINT)")
    _run(session, "INSERT INTO ws.src VALUES (1), (2)")


def test_a_refresh_writes_the_type_the_view_declares(tmp_path):
    session = _session(tmp_path)
    _source(session)
    _view_created_as(session, "CAST(a AS FLOAT64)", "a")

    _run(session, "REFRESH MATERIALIZED VIEW ws.mv")

    values = _run(session, "SELECT v FROM ws.mv WHERE v > 0")["v"]
    assert sorted(values) == [1.0, 2.0]
    assert all(isinstance(value, float) for value in values)


def test_a_refresh_that_cannot_keep_the_type_changes_nothing(tmp_path):
    session = _session(tmp_path)
    _source(session)
    _view_created_as(session, "a", "CAST(a AS VARCHAR)")

    with pytest.raises(UnsupportedSyntaxError, match="column `v` is INT64"):
        _run(session, "REFRESH MATERIALIZED VIEW ws.mv")

    assert sorted(_run(session, "SELECT v FROM ws.mv")["v"]) == [1, 2]


def test_create_or_replace_table_writes_the_declared_type(tmp_path):
    session = _session(tmp_path)
    _source(session)
    _run(session, "CREATE TABLE ws.t AS SELECT CAST(a AS FLOAT64) AS v, 'x' AS s FROM ws.src")

    # The columns in another order too: each is matched to its own declaration.
    _run(session, "CREATE OR REPLACE TABLE ws.t AS SELECT 'y' AS s, a + 1 AS v FROM ws.src")

    rows = _run(session, "SELECT v, s FROM ws.t WHERE v > 0")
    assert sorted(rows["v"]) == [2.0, 3.0]
    assert all(isinstance(value, float) for value in rows["v"])
    assert rows["s"] == ["y", "y"]


def test_one_string_type_replaces_the_other(tmp_path):
    session = _session(tmp_path)
    _source(session)
    _run(session, "CREATE TABLE ws.t AS SELECT CAST('x' AS VARCHAR) AS s FROM ws.src")
    _run(session, "CREATE OR REPLACE TABLE ws.t AS SELECT CAST('é' AS NVARCHAR) AS s FROM ws.src")
    assert _run(session, "SELECT s FROM ws.t")["s"] == ["é", "é"]


def test_a_literal_keeps_its_type_beside_the_same_literal_in_a_decimal_case(tmp_path):
    """What changed the type: one constant was shared by both zeros, and the CASE retyped it."""
    session = _session(tmp_path)
    _source(session)
    row = _run(
        session,
        "SELECT CASE WHEN a > 1 THEN 0.5 ELSE 0 END AS f, COALESCE(a, 0) AS n FROM ws.src",
    )
    assert all(isinstance(value, int) for value in row["n"])
