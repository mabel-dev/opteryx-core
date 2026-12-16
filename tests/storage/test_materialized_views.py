# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""CREATE MATERIALIZED VIEW / DROP MATERIALIZED VIEW.

An MV is CTAS plus registration: the SELECT executes now and its result is
written as an ordinary backing table; the defining SQL and the extracted
source tables are then registered through the connector. On the local store
the registration record is `materialized_view.json` next to `dataset.json`.
"""

import json

import pytest

import opteryx
from opteryx.connectors import register_workspace
from opteryx.connectors.local_store_connector import LocalStoreConnector
from opteryx.exceptions import UnsupportedSyntaxError


def _setup_workspace(tmp_path):
    register_workspace("ws", LocalStoreConnector, store_root=str(tmp_path))


def _morsels_to_rows(morsels):
    rows = []
    for morsel in morsels:
        if morsel is None:
            continue
        pydict = morsel.to_arrow().to_pydict()
        n = len(next(iter(pydict.values()))) if pydict else 0
        for i in range(n):
            row = {}
            for k, vs in pydict.items():
                v = vs[i]
                if isinstance(v, bytes):
                    v = v.decode()
                row[k] = v
            rows.append(row)
    return rows


def _mv_record(tmp_path, relation):
    p = tmp_path
    for part in relation.split("."):
        p = p / part
    with open(p / "materialized_view.json") as f:
        return json.load(f)


_OWNER_POLICY = [{"pattern": "*", "role": "owner"}]


def _seed_source(session, name="ws.src"):
    list(session.execute_to_morsels(f"CREATE TABLE {name} (a BIGINT)"))
    list(session.execute_to_morsels(f"INSERT INTO {name} VALUES (-1), (1), (2), (3)"))


# --- creation


def test_create_mv_executes_and_registers(tmp_path):
    _setup_workspace(tmp_path)
    owner = opteryx.session(user="olive", access_policies=_OWNER_POLICY)
    _seed_source(owner)

    list(
        owner.execute_to_morsels(
            "CREATE MATERIALIZED VIEW ws.mv AS SELECT * FROM ws.src WHERE a > 0"
        )
    )

    # The backing table is real and queryable.
    rows = _morsels_to_rows(owner.execute_to_morsels("SELECT * FROM ws.mv"))
    assert sorted(r["a"] for r in rows) == [1, 2, 3]

    # The registration carries the defining SQL and the extracted sources.
    record = _mv_record(tmp_path / "ws", "mv")
    assert record["source_tables"] == ["ws.src"]
    assert "SELECT" in record["sql"].upper()
    assert "ws.src" in record["sql"]
    assert record["author"] == "olive"


def test_create_mv_multiple_sources_deduplicated(tmp_path):
    _setup_workspace(tmp_path)
    owner = opteryx.session(user="olive", access_policies=_OWNER_POLICY)
    _seed_source(owner, "ws.left_t")
    _seed_source(owner, "ws.right_t")

    list(
        owner.execute_to_morsels(
            "CREATE MATERIALIZED VIEW ws.mv AS "
            "SELECT l.a AS la, r.a AS ra FROM ws.left_t AS l "
            "JOIN ws.right_t AS r ON l.a = r.a "
            "WHERE l.a IN (SELECT a FROM ws.left_t)"
        )
    )

    record = _mv_record(tmp_path / "ws", "mv")
    assert sorted(record["source_tables"]) == ["ws.left_t", "ws.right_t"]


def test_create_mv_subquery_only_source_is_captured(tmp_path):
    # A table referenced *only* inside a WHERE-clause subquery must still be
    # captured: decorrelation hasn't spliced it into the graph yet at bind
    # time, so it lives solely as a NodeType.SUBQUERY expression node until
    # the optimizer runs, well after source_tables is extracted.
    _setup_workspace(tmp_path)
    owner = opteryx.session(user="olive", access_policies=_OWNER_POLICY)
    _seed_source(owner, "ws.left_t")
    _seed_source(owner, "ws.right_t")

    list(
        owner.execute_to_morsels(
            "CREATE MATERIALIZED VIEW ws.mv AS "
            "SELECT l.a AS la FROM ws.left_t AS l "
            "WHERE l.a IN (SELECT a FROM ws.right_t)"
        )
    )

    record = _mv_record(tmp_path / "ws", "mv")
    assert sorted(record["source_tables"]) == ["ws.left_t", "ws.right_t"]


def test_create_or_replace_mv_re_registers(tmp_path):
    _setup_workspace(tmp_path)
    owner = opteryx.session(user="olive", access_policies=_OWNER_POLICY)
    _seed_source(owner)

    list(
        owner.execute_to_morsels(
            "CREATE MATERIALIZED VIEW ws.mv AS SELECT a FROM ws.src WHERE a > 0"
        )
    )
    list(
        owner.execute_to_morsels(
            "CREATE OR REPLACE MATERIALIZED VIEW ws.mv AS SELECT a FROM ws.src WHERE a > 1"
        )
    )

    rows = _morsels_to_rows(owner.execute_to_morsels("SELECT * FROM ws.mv"))
    assert sorted(r["a"] for r in rows) == [2, 3]
    record = _mv_record(tmp_path / "ws", "mv")
    assert "> 1" in record["sql"]


def test_create_mv_existing_relation_rejected(tmp_path):
    """Without OR REPLACE, an existing relation is an error (CTAS semantics)."""
    _setup_workspace(tmp_path)
    owner = opteryx.session(user="olive", access_policies=_OWNER_POLICY)
    _seed_source(owner)
    list(owner.execute_to_morsels("CREATE TABLE ws.mv (a BIGINT)"))

    with pytest.raises(ValueError, match="already exists"):
        list(
            owner.execute_to_morsels(
                "CREATE MATERIALIZED VIEW ws.mv AS SELECT * FROM ws.src"
            )
        )


def test_create_mv_if_not_exists_rejected(tmp_path):
    _setup_workspace(tmp_path)
    owner = opteryx.session(user="olive", access_policies=_OWNER_POLICY)

    # The message carries markdown emphasis, so match around the styling.
    with pytest.raises(UnsupportedSyntaxError, match="does not support IF NOT"):
        list(
            owner.execute_to_morsels(
                "CREATE MATERIALIZED VIEW IF NOT EXISTS ws.mv AS SELECT * FROM ws.src"
            )
        )


# --- source validation


def test_create_mv_virtual_source_rejected(tmp_path):
    """$planets can never fire a refresh - not a catalog table."""
    _setup_workspace(tmp_path)
    owner = opteryx.session(user="olive", access_policies=_OWNER_POLICY)

    with pytest.raises(UnsupportedSyntaxError, match="not a catalog table"):
        list(
            owner.execute_to_morsels(
                "CREATE MATERIALIZED VIEW ws.mv AS SELECT * FROM $planets"
            )
        )


def test_create_mv_no_catalog_source_rejected(tmp_path):
    """A VALUES-only SELECT has zero catalog sources - nothing fires a refresh."""
    _setup_workspace(tmp_path)
    owner = opteryx.session(user="olive", access_policies=_OWNER_POLICY)

    with pytest.raises(UnsupportedSyntaxError, match="at least one catalog table"):
        list(
            owner.execute_to_morsels(
                "CREATE MATERIALIZED VIEW ws.mv AS "
                "SELECT * FROM (VALUES (1, 'a'), (2, 'b')) AS v(x, y)"
            )
        )


def test_create_mv_mixed_virtual_source_rejected(tmp_path):
    """A single non-catalog scan poisons the MV even next to a catalog table."""
    _setup_workspace(tmp_path)
    owner = opteryx.session(user="olive", access_policies=_OWNER_POLICY)
    _seed_source(owner)

    with pytest.raises(UnsupportedSyntaxError, match="not a catalog table"):
        list(
            owner.execute_to_morsels(
                "CREATE MATERIALIZED VIEW ws.mv AS "
                "SELECT s.a FROM ws.src AS s CROSS JOIN $planets AS p"
            )
        )


# --- drops


def test_drop_materialized_view(tmp_path):
    _setup_workspace(tmp_path)
    owner = opteryx.session(user="olive", access_policies=_OWNER_POLICY)
    _seed_source(owner)
    list(
        owner.execute_to_morsels(
            "CREATE MATERIALIZED VIEW ws.mv AS SELECT * FROM ws.src"
        )
    )

    list(owner.execute_to_morsels("DROP MATERIALIZED VIEW ws.mv"))
    assert not (tmp_path / "ws" / "mv").exists()


def test_drop_table_on_mv_rejected(tmp_path):
    """DROP TABLE against an MV must point at DROP MATERIALIZED VIEW."""
    _setup_workspace(tmp_path)
    owner = opteryx.session(user="olive", access_policies=_OWNER_POLICY)
    _seed_source(owner)
    list(
        owner.execute_to_morsels(
            "CREATE MATERIALIZED VIEW ws.mv AS SELECT * FROM ws.src"
        )
    )

    with pytest.raises(ValueError, match="DROP MATERIALIZED VIEW"):
        list(owner.execute_to_morsels("DROP TABLE ws.mv"))
    assert (tmp_path / "ws" / "mv").exists()


def test_drop_materialized_view_on_plain_table_rejected(tmp_path):
    _setup_workspace(tmp_path)
    owner = opteryx.session(user="olive", access_policies=_OWNER_POLICY)
    _seed_source(owner)

    with pytest.raises(ValueError, match="not a materialized view"):
        list(owner.execute_to_morsels("DROP MATERIALIZED VIEW ws.src"))
    assert (tmp_path / "ws" / "src").exists()


def test_drop_materialized_view_if_exists_missing_ok(tmp_path):
    _setup_workspace(tmp_path)
    owner = opteryx.session(user="olive", access_policies=_OWNER_POLICY)

    list(owner.execute_to_morsels("DROP MATERIALIZED VIEW IF EXISTS ws.mv"))


# --- sources read through CTEs
#
# A CTE referenced more than once, and every recursive CTE, is planned as a
# shared body held beside the main plan (relation_resolver
# `_finalize_cte_sharing`), not spliced into it. A table read only there got
# no refresh trigger and escaped the workspace check (KAN-50).


def _seed_tables(session, *names):
    for name in names:
        list(session.execute_to_morsels(f"CREATE TABLE {name} (x BIGINT, y BIGINT)"))
        list(session.execute_to_morsels(f"INSERT INTO {name} VALUES (1, 2), (2, 3)"))


def _triggered_sources(tmp_path, view):
    """The sources holding a refresh trigger for `view`, off the local store."""
    connector = LocalStoreConnector(store_root=str(tmp_path))
    return sorted(
        source
        for source in connector.materialized_view_sources(view)
        if any(t["target-view"] == view for t in connector.list_triggers(source))
    )


@pytest.mark.parametrize(
    "select, expected",
    [
        # inlined: a CTE read once
        (
            "WITH c AS (SELECT x FROM ws.b) SELECT a.x FROM ws.a AS a JOIN c ON a.x = c.x",
            ["ws.a", "ws.b"],
        ),
        # shared: a CTE read twice, and nothing else
        (
            "WITH c AS (SELECT x FROM ws.b) SELECT c1.x FROM c AS c1 JOIN c AS c2 ON c1.x = c2.x",
            ["ws.b"],
        ),
        # a CTE read only from another CTE, which is itself shared
        (
            "WITH c AS (SELECT x FROM ws.b), e AS (SELECT x FROM c) "
            "SELECT e1.x FROM e AS e1 JOIN e AS e2 ON e1.x = e2.x",
            ["ws.b"],
        ),
        # shared CTE over UNION ALL, and over UNION
        (
            "WITH c AS (SELECT x FROM ws.b UNION ALL SELECT x FROM ws.c) "
            "SELECT c1.x FROM c AS c1 JOIN c AS c2 ON c1.x = c2.x",
            ["ws.b", "ws.c"],
        ),
        (
            "WITH c AS (SELECT x FROM ws.b UNION SELECT x FROM ws.c) "
            "SELECT c1.x FROM c AS c1 JOIN c AS c2 ON c1.x = c2.x",
            ["ws.b", "ws.c"],
        ),
        # recursive: anchor and term are both shared bodies
        (
            "WITH RECURSIVE w (x) AS (SELECT x FROM ws.a UNION ALL "
            "SELECT b.y FROM w JOIN ws.b AS b ON w.x = b.x) SELECT x FROM w",
            ["ws.a", "ws.b"],
        ),
        # a shared CTE declared inside a derived table, and inside a subquery
        (
            "SELECT q.x FROM (WITH c AS (SELECT x FROM ws.b) "
            "SELECT c1.x FROM c AS c1 JOIN c AS c2 ON c1.x = c2.x) AS q",
            ["ws.b"],
        ),
        (
            "SELECT x FROM ws.a WHERE x IN (WITH c AS (SELECT x FROM ws.b) "
            "SELECT c1.x FROM c AS c1 JOIN c AS c2 ON c1.x = c2.x)",
            ["ws.a", "ws.b"],
        ),
        # a view over a view, read directly and through a shared CTE
        ("SELECT x FROM ws.v2", ["ws.c", "ws.d"]),
        (
            "WITH c AS (SELECT x FROM ws.v2) SELECT c1.x FROM c AS c1 JOIN c AS c2 ON c1.x = c2.x",
            ["ws.c", "ws.d"],
        ),
    ],
)
def test_mv_sources_read_through_ctes_are_captured(tmp_path, select, expected):
    _setup_workspace(tmp_path)
    owner = opteryx.session(user="olive", access_policies=_OWNER_POLICY)
    _seed_tables(owner, "ws.a", "ws.b", "ws.c", "ws.d")
    list(owner.execute_to_morsels("CREATE VIEW ws.v1 AS SELECT x FROM ws.c"))
    list(
        owner.execute_to_morsels(
            "CREATE VIEW ws.v2 AS SELECT v1.x FROM ws.v1 AS v1 JOIN ws.d AS d ON v1.x = d.x"
        )
    )

    list(owner.execute_to_morsels(f"CREATE MATERIALIZED VIEW ws.mv AS {select}"))

    assert sorted(_mv_record(tmp_path / "ws", "mv")["source_tables"]) == expected
    assert _triggered_sources(tmp_path, "ws.mv") == expected


# The shape of Optyk's path_ratings (template/v1/04_ratings.sql): a recursive
# walk, a CTE over UNION ALL read only from another CTE, and that CTE read twice
# - with the public feeds reached only through the shared `scored`. Its
# `findings` and both feeds got no trigger on opteryx.app on 2026-12-16.
_PATH_RATINGS = """
CREATE MATERIALIZED VIEW mine.path_ratings AS
WITH RECURSIVE walk (way_in, asset_id, hops) AS (
  SELECT m.dst AS way_in, CAST(m.dst AS VARCHAR) AS asset_id, 0 AS hops
  FROM mine.moves AS m INNER JOIN mine.assets AS i ON i.asset_id = m.src
  WHERE i.kind = 'internet'
  UNION
  SELECT w.way_in, m.dst AS asset_id, w.hops + 1 AS hops
  FROM walk AS w INNER JOIN mine.moves AS m ON m.src = w.asset_id
  WHERE w.hops < 8
),
reached AS (
  SELECT w.way_in, COUNT(DISTINCT a.asset_id) AS assets_reached
  FROM walk AS w INNER JOIN mine.assets AS a ON a.asset_id = w.asset_id
  GROUP BY w.way_in
),
on_workload AS (
  SELECT f.asset_id, f.cve_id FROM mine.findings AS f
  UNION ALL
  SELECT a.asset_id, f.cve_id
  FROM mine.assets AS a INNER JOIN mine.findings AS f ON f.asset_id = a.image
),
scored AS (
  SELECT o.asset_id, o.cve_id, COALESCE(n.cvss, 0) AS cvss, COALESCE(e.epss, 0) AS epss
  FROM on_workload AS o
  LEFT JOIN {feeds}.nvd AS n ON n.cve_id = o.cve_id
  LEFT JOIN {feeds}.epss AS e ON e.cve_id = o.cve_id
),
ranked AS (
  SELECT asset_id, cve_id,
    ROW_NUMBER() OVER (PARTITION BY asset_id ORDER BY epss DESC, cvss DESC, cve_id) AS rn
  FROM scored
),
flaw AS (
  SELECT asset_id, COUNT(*) AS flaw_count FROM scored GROUP BY asset_id
),
ways_in AS (
  SELECT DISTINCT m.dst AS asset_id
  FROM mine.moves AS m INNER JOIN mine.assets AS i ON i.asset_id = m.src
  WHERE i.kind = 'internet'
)
SELECT w.asset_id AS way_in, a.name, rf.cve_id AS worst_cve,
  COALESCE(f.flaw_count, 0) AS flaw_count, COALESCE(r.assets_reached, 0) AS assets_reached
FROM ways_in AS w
INNER JOIN mine.assets AS a ON a.asset_id = w.asset_id
LEFT JOIN flaw AS f ON f.asset_id = w.asset_id
LEFT JOIN reached AS r ON r.way_in = w.asset_id
LEFT JOIN ranked AS rf ON rf.asset_id = w.asset_id AND rf.rn = 1
"""


def _seed_path_ratings(session, feeds):
    for ddl in (
        "CREATE TABLE mine.assets (asset_id VARCHAR, name VARCHAR, kind VARCHAR, image VARCHAR)",
        "INSERT INTO mine.assets VALUES ('net', 'internet', 'internet', NULL), "
        "('lb', 'lb', 'service', 'img'), ('db', 'db', 'vm', NULL)",
        "CREATE TABLE mine.moves (src VARCHAR, dst VARCHAR)",
        "INSERT INTO mine.moves VALUES ('net', 'lb'), ('lb', 'db')",
        "CREATE TABLE mine.findings (asset_id VARCHAR, cve_id VARCHAR)",
        "INSERT INTO mine.findings VALUES ('lb', 'CVE-1'), ('img', 'CVE-2')",
        f"CREATE TABLE {feeds}.nvd (cve_id VARCHAR, cvss DOUBLE)",
        f"INSERT INTO {feeds}.nvd VALUES ('CVE-1', 9.8)",
        f"CREATE TABLE {feeds}.epss (cve_id VARCHAR, epss DOUBLE)",
        f"INSERT INTO {feeds}.epss VALUES ('CVE-2', 0.5)",
    ):
        list(session.execute_to_morsels(ddl))


def test_path_ratings_shape_captures_every_source(tmp_path):
    register_workspace("mine", LocalStoreConnector, store_root=str(tmp_path))
    owner = opteryx.session(user="olive", access_policies=_OWNER_POLICY)
    _seed_path_ratings(owner, "mine")

    list(owner.execute_to_morsels(_PATH_RATINGS.format(feeds="mine")))

    expected = ["mine.assets", "mine.epss", "mine.findings", "mine.moves", "mine.nvd"]
    assert sorted(_mv_record(tmp_path / "mine", "path_ratings")["source_tables"]) == expected
    assert _triggered_sources(tmp_path, "mine.path_ratings") == expected


class _FakeMvCatalog:
    """Just enough opteryx_catalog for OpteryxConnector.register_materialized_view."""

    registered = []

    def __init__(self, workspace=None, **kwargs):
        pass

    def create_materialized_view(self, name, sql, sources, author=None, update_if_exists=False):
        _FakeMvCatalog.registered.append((name, list(sources)))


def test_cross_workspace_source_inside_a_shared_cte_is_refused(tmp_path, monkeypatch):
    """The workspace rule is the catalog connector's (`OpteryxConnector.
    register_materialized_view`); the local store has none. Registration on the
    local store is routed through that real rule, so what is tested is the rule
    against the source list the binder actually produced."""
    from opteryx.connectors import connector_factory
    from opteryx.connectors.opteryx_connector import OpteryxConnector

    register_workspace("mine", LocalStoreConnector, store_root=str(tmp_path / "mine_root"))
    register_workspace("feeds", LocalStoreConnector, store_root=str(tmp_path / "feeds_root"))
    register_workspace("mvcat", OpteryxConnector, catalog=_FakeMvCatalog)
    catalog_rule = connector_factory("mvcat.any.thing", telemetry=None)
    _FakeMvCatalog.registered = []

    def register_through_the_catalog_rule(self, relation_name, sql, source_tables, author=None):
        catalog_rule.register_materialized_view(relation_name, sql, source_tables, author=author)

    monkeypatch.setattr(
        LocalStoreConnector, "register_materialized_view", register_through_the_catalog_rule
    )
    owner = opteryx.session(user="olive", access_policies=_OWNER_POLICY)
    _seed_path_ratings(owner, "feeds")

    with pytest.raises(ValueError, match="cannot read across workspaces"):
        list(owner.execute_to_morsels(_PATH_RATINGS.format(feeds="feeds")))
    assert _FakeMvCatalog.registered == []
