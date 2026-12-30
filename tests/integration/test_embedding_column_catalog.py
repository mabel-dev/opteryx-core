"""The embedding column on the CATALOG connector, end to end on the local-disk catalog stack.

tests/storage/test_embedding_column.py covers the column on the local store; this covers
what only the catalog can do: the declaration through opteryx-catalog (which must keep the
column's `purpose`, or the column reads back as an ordinary visible VECTOR), and MERGE /
UPDATE / DELETE, which commit through `merge_commit` - a catalog-only operation.

The test embedder is the core static-hash kernel under a non-core identity: the plumbing
is under test, not the vectors' meaning.
"""

import pytest

import opteryx
from draken.ops.kernels._kernel_registry import lookup_kernel
from opteryx.types.vectors.embedding_capability import CORE_EMBEDDING_IDENTITY
from opteryx.types.vectors.embedding_capability import register_embedding_capability
from tests.integration.test_merge_into_local import SOURCE
from tests.integration.test_merge_into_local import WORKSPACE
from tests.integration.test_merge_into_local import _HAVE_CATALOG
from tests.integration.test_merge_into_local import merge_env  # noqa: F401 - fixture

pytestmark = pytest.mark.skipif(not _HAVE_CATALOG, reason="opteryx_catalog not importable")

DOCS = f"{WORKSPACE}.col.docs"
_TEST_IDENTITY = "test-hash:256"


def _install(name, identity):
    register_embedding_capability(
        name, 256, lookup_kernel("draken_embed")[0], identity,
        query_kernel_ptr=lookup_kernel("draken_embed_query")[0],
    )


@pytest.fixture
def embedder():
    _install("test", _TEST_IDENTITY)
    yield
    _install("static-hash", CORE_EMBEDDING_IDENTITY)


def _run(sql):
    from opteryx_catalog.catalog.manifest import clear_parsed_manifest_cache

    clear_parsed_manifest_cache()
    return list(opteryx.session(user="tester").execute_to_morsels(sql))


def _docs():
    """{id: (body, vector)}."""
    out = {}
    for morsel in _run(f"SELECT id, body, body_embedding FROM {DOCS}"):
        for i, body, vector in zip(*(morsel.column(n).to_pylist() for n in morsel.column_names)):
            out[i] = (body, vector)
    return out


def _declared():
    _run(f"CREATE TABLE {DOCS} AS SELECT cve AS id, CAST(details AS VARCHAR) AS body FROM {SOURCE}")
    _run(f"CREATE EMBEDDING INDEX body_embedding ON {DOCS} (body)")


def test_declaring_through_the_catalog(merge_env, embedder):
    _declared()
    # The declaration takes a snapshot (same files, new schema), so the column is
    # readable at once: NULL for every row, since no file was rewritten.
    assert {v for _, v in _docs().values()} == {None}
    [morsel] = _run(f"SELECT * FROM {DOCS} LIMIT 1")
    assert morsel.column_names == [b"id", b"body"]
    _run(f"INSERT INTO {DOCS} VALUES (10, 'alpha')")
    docs = _docs()
    assert docs[2][1] is None and docs[10][1] is not None

    from opteryx.connectors import connector_factory

    properties = connector_factory(DOCS, telemetry=None).relation_properties(DOCS)
    assert properties["embedding_column"] == "body"
    assert properties["embedding_identity"] == _TEST_IDENTITY


def test_insert_update_merge_delete_fill_the_column(merge_env, embedder):
    _declared()
    _run(f"INSERT INTO {DOCS} VALUES (10, 'alpha'), (11, 'beta')")
    inserted = _docs()
    assert inserted[10][1] is not None and len(inserted[10][1]) == 256

    _run(f"UPDATE {DOCS} SET body = 'gamma' WHERE id = 11")
    updated = _docs()
    assert updated[10] == inserted[10]
    assert updated[11][0] == "gamma" and updated[11][1] not in (None, inserted[11][1])
    # The rows written before the declaration got text-unchanged UPDATEs? No: untouched.
    assert updated[2][1] is None

    _run(
        f"MERGE INTO {DOCS} AS d USING (SELECT 2 AS id, 'beta' AS body) AS s ON d.id = s.id "
        "WHEN MATCHED THEN UPDATE SET body = s.body"
    )
    merged = _docs()
    assert merged[2] == ("beta", inserted[11][1])  # same text as row 11 had: same vector

    _install("static-hash", CORE_EMBEDDING_IDENTITY)  # DELETE needs no embedder
    _run(f"DELETE FROM {DOCS} WHERE id = 10")
    assert 10 not in _docs()



def test_drop_index_removes_column_and_properties_in_one_step(merge_env, embedder):
    """Needs opteryx-catalog `drop_embedding_column` (not in 0.4.206): fails until it ships."""
    _declared()
    with pytest.raises(Exception, match="DROP EMBEDDING INDEX"):
        _run(f"ALTER TABLE {DOCS} UNSET TBLPROPERTIES ('embedding_column')")
    _run(f"DROP EMBEDDING INDEX body_embedding ON {DOCS}")

    from opteryx.connectors import connector_factory

    connector = connector_factory(DOCS, telemetry=None)
    properties = connector.relation_properties(DOCS)
    assert "embedding_column" not in properties and "embedding_identity" not in properties
    assert [c.name for c in connector.relation_schema(DOCS).columns] == ["id", "body"]


def test_a_text_index_through_the_catalog(merge_env, embedder):
    _declared()
    with pytest.raises(Exception, match="one search index"):
        _run(f"CREATE TEXT INDEX body_words ON {DOCS} (body)")
    _run(f"DROP EMBEDDING INDEX body_embedding ON {DOCS}")
    _run(f"CREATE TEXT INDEX body_words ON {DOCS} (body)")

    from opteryx.connectors import connector_factory

    def _column():
        schema = connector_factory(DOCS, telemetry=None).relation_schema(DOCS)
        return next((c for c in schema.columns if c.name == "body_words"), None)

    assert _column().purpose == {"type": "text_index", "describes": "body"}
    assert str(_column().column_type) == "ARRAY<NVARCHAR>"
    [morsel] = _run(f"SELECT * FROM {DOCS} LIMIT 1")
    assert morsel.column_names == [b"id", b"body"]

    def _words():
        out = {}
        for morsel in _run(f"SELECT id, body_words FROM {DOCS}"):
            out.update(zip(*(morsel.column(n).to_pylist() for n in morsel.column_names)))
        return out

    assert set(_words().values()) == {None}
    _run(f"INSERT INTO {DOCS} VALUES (10, 'Alpha one'), (11, 'beta')")
    _run(f"UPDATE {DOCS} SET body = 'Gamma two' WHERE id = 10")
    _run(f"UPDATE {DOCS} SET id = 12 WHERE id = 11")
    _run(
        f"MERGE INTO {DOCS} AS d USING (SELECT 2 AS id, 'CVE-1' AS body UNION ALL "
        "SELECT 20 AS id, 'new row' AS body) AS s ON d.id = s.id "
        "WHEN MATCHED THEN UPDATE SET body = s.body "
        "WHEN NOT MATCHED THEN INSERT (id, body) VALUES (s.id, s.body)"
    )
    words = _words()
    assert words[10] == ["gamma", "two"]
    assert words[12] == ["beta"]  # its text did not change
    assert words[2] == ["cve-1", "cve", "1"]
    assert words[20] == ["new", "row"]
    [morsel] = _run(f"SELECT id FROM {DOCS} WHERE MATCH (body) AGAINST ('cve-1 GAMMA') ORDER BY id")
    assert morsel.column(b"id").to_pylist() == [2, 10]
    _run(f"DELETE FROM {DOCS} WHERE MATCH (body) AGAINST ('+new +row' IN BOOLEAN MODE)")
    assert 20 not in _words()
    with pytest.raises(Exception, match="text index column of `body`"):
        _run(f"UPDATE {DOCS} SET body_words = NULL WHERE id = 2")
    _run(f"DELETE FROM {DOCS} WHERE id = 2")
    assert 2 not in _words()
    _run(f"DROP TEXT INDEX body_words ON {DOCS}")
    assert _column() is None


def test_optimize_fills_a_text_index_in_a_clustered_table(merge_env):
    """The rows are sorted on their way to the file, and each gets its own words, beside
    rows that already had them. The next OPTIMIZE finds nothing to do."""
    _run(f"CREATE TABLE {DOCS} AS SELECT 5 AS id, 'five' AS body UNION ALL SELECT 1 AS id, 'one' AS body")
    _metadata().sort_orders = ["id"]  # CLUSTER BY: the local catalog has no DDL for it
    _run(f"CREATE TEXT INDEX body_words ON {DOCS} (body)")
    _run(f"INSERT INTO {DOCS} VALUES (3, 'three')")
    plan = "\n".join(str(row) for m in _run(f"EXPLAIN OPTIMIZE TABLE {DOCS} FINAL") for row in m)
    assert "Sort" in plan, plan
    _run(f"OPTIMIZE TABLE {DOCS} FINAL")

    def _rows():
        [morsel] = _run(f"SELECT id, body_words FROM {DOCS}")
        return list(zip(*(morsel.column(n).to_pylist() for n in morsel.column_names)))

    assert _rows() == [(1, ["one"]), (3, ["three"]), (5, ["five"])]
    snapshot = _metadata().current_snapshot_id
    _run(f"OPTIMIZE TABLE {DOCS}")
    assert _metadata().current_snapshot_id == snapshot


def _metadata():
    from opteryx.connectors import connector_factory

    return connector_factory(DOCS, telemetry=None)._get_catalog(WORKSPACE).load_dataset(
        DOCS.split(".", 1)[1]
    ).metadata
