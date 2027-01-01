# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""The embedding column (docs/RAG_EMBEDDING_COLUMN_DESIGN.md stage 2), on the local store.

A table declares `CREATE EMBEDDING INDEX body_embedding ON t (body)`; it gains the column
`body_embedding`, VECTOR(n) FLOAT16, invisible to `SELECT *` but selectable by name, and
every write fills it natively: carried forward where the text is unchanged, embedded where
it is not. The embedder's identity is pinned on the table; a write under another refuses.

The real embedder (MiniLM) needs weights these tests do not ship, so they install a test
capability: the core static-hash kernel under a non-core identity. What is under test is
the plumbing, not the vectors' meaning.
"""

import glob
import json
import os

import pytest

import opteryx
from draken.draken_native import DrakenType
from draken.interop.vector_sequence import vector_from_sequence
from draken.morsels.morsel import Morsel
from draken.vectors.vector import Vector
from draken.ops.kernels._kernel_registry import lookup_kernel
from opteryx.connectors import register_workspace
from opteryx.connectors.local_store_connector import LocalStoreConnector
from opteryx.types.vectors.embedding_capability import CORE_EMBEDDING_IDENTITY
from opteryx.types.vectors.embedding_capability import active_embedding_capability
from opteryx.types.vectors.embedding_capability import register_embedding_capability

_TEST_IDENTITY = "test-hash:256"
_OWNER_POLICY = [{"pattern": "*", "role": "owner"}]


def _install(identity):
    register_embedding_capability(
        "test" if identity == _TEST_IDENTITY else "static-hash",
        256,
        lookup_kernel("draken_embed")[0],
        identity,
        query_kernel_ptr=lookup_kernel("draken_embed_query")[0],
    )


@pytest.fixture
def embedder():
    _install(_TEST_IDENTITY)
    yield
    _install(CORE_EMBEDDING_IDENTITY)


def _session(tmp_path):
    register_workspace("ws", LocalStoreConnector, store_root=str(tmp_path))
    return opteryx.session(user="alice", access_policies=_OWNER_POLICY)


def _run(session, sql):
    return Morsel.combine(list(session.execute_to_morsels(sql)))


def _rows(session, sql):
    morsel = _run(session, sql)
    return [
        dict(zip([n.decode() for n in morsel.column_names], row))
        for row in zip(*(morsel.column(n).to_pylist() for n in morsel.column_names))
    ]


def _dataset(tmp_path, name="docs"):
    with open(os.path.join(str(tmp_path), "ws", name, "dataset.json")) as f:
        return json.load(f)


_CREATE_INDEX = "CREATE EMBEDDING INDEX body_embedding ON ws.docs (body)"


def _seed(session, declare=True):
    _run(session, "CREATE TABLE ws.docs (id BIGINT, body VARCHAR)")
    if declare:
        _run(session, _CREATE_INDEX)


def test_declaring_adds_the_column_and_pins_the_identity(tmp_path, embedder):
    session = _session(tmp_path)
    _seed(session)
    dataset = _dataset(tmp_path)
    [column] = [c for c in dataset["schema"]["columns"] if c["name"] == "body_embedding"]
    assert column["purpose"] == {"type": "vector_index", "describes": "body"}
    assert dataset["properties"]["embedding_column"] == "body"
    assert dataset["properties"]["embedding_identity"] == _TEST_IDENTITY


def test_declaring_refuses_the_static_hash(tmp_path):
    session = _session(tmp_path)
    _seed(session, declare=False)
    assert active_embedding_capability().identity == CORE_EMBEDDING_IDENTITY
    with pytest.raises(Exception, match="embed"):
        _run(session, _CREATE_INDEX)


def test_insert_fills_it_and_star_leaves_it_out(tmp_path, embedder):
    session = _session(tmp_path)
    _seed(session)
    _run(session, "INSERT INTO ws.docs VALUES (1, 'red planet'), (2, NULL), (3, '')")

    assert _run(session, "SELECT * FROM ws.docs").column_names == [b"id", b"body"]
    rows = _rows(session, "SELECT id, body_embedding FROM ws.docs ORDER BY id")
    assert len(rows[0]["body_embedding"]) == 256
    # NULL or empty text gives a NULL vector, never a zero vector.
    assert rows[1]["body_embedding"] is None
    assert rows[2]["body_embedding"] is None
    # Named through a subquery, it is visible to the outer `*`.
    names = _run(session, "SELECT * FROM (SELECT id, body_embedding FROM ws.docs) AS s").column_names
    assert names == [b"id", b"body_embedding"]
    # The footer says which embedder made the vectors.
    files = glob.glob(os.path.join(str(tmp_path), "ws", "docs", "**", "data-*.parquet"), recursive=True)
    stamped = []
    for path in files:
        with open(path, "rb") as f:
            raw = f.read()
        if b"opteryx.embedding.identity" in raw and _TEST_IDENTITY.encode() in raw:
            stamped.append(path)
    assert len(stamped) == 1, files


def test_insert_naming_the_column_is_refused(tmp_path, embedder):
    session = _session(tmp_path)
    _seed(session)
    with pytest.raises(Exception, match="body_embedding"):
        _run(session, "INSERT INTO ws.docs (id, body, body_embedding) VALUES (1, 'a', NULL)")


def test_replace_carries_the_vectors_forward(tmp_path, embedder):
    session = _session(tmp_path)
    _seed(session)
    _run(session, "INSERT INTO ws.docs VALUES (1, 'alpha'), (2, 'beta')")
    before = _rows(session, "SELECT id, body_embedding FROM ws.docs ORDER BY id")

    _run(session, "CREATE OR REPLACE TABLE ws.docs AS SELECT id, body FROM ws.docs")

    assert _rows(session, "SELECT id, body_embedding FROM ws.docs ORDER BY id") == before
    assert _run(session, "SELECT * FROM ws.docs").column_names == [b"id", b"body"]


def test_optimize_keeps_vectors_and_writes_nulls_for_older_rows(tmp_path, embedder):
    session = _session(tmp_path)
    _seed(session, declare=False)
    _run(session, "INSERT INTO ws.docs VALUES (1, 'before')")
    _run(session, _CREATE_INDEX)
    _run(session, "INSERT INTO ws.docs VALUES (2, 'after')")
    before = _rows(session, "SELECT id, body_embedding FROM ws.docs ORDER BY id")
    assert before[0]["body_embedding"] is None and before[1]["body_embedding"] is not None

    _run(session, "OPTIMIZE TABLE ws.docs")

    assert _rows(session, "SELECT id, body_embedding FROM ws.docs ORDER BY id") == before


def test_a_write_under_another_identity_is_refused(tmp_path, embedder):
    session = _session(tmp_path)
    _seed(session)
    _install(CORE_EMBEDDING_IDENTITY)
    with pytest.raises(Exception, match=_TEST_IDENTITY):
        _run(session, "INSERT INTO ws.docs VALUES (1, 'a')")


def test_a_write_plans_without_the_embedder_but_does_not_run(tmp_path, embedder):
    """Planning only (`Session.plan`) never embeds, so it needs the table's identity, not
    its model: a service can estimate a write a worker will run without loading MiniLM.
    The process that RUNS the write still has to have the embedder."""
    session = _session(tmp_path)
    _seed(session)
    _install(CORE_EMBEDDING_IDENTITY)

    plan = session.plan("INSERT INTO ws.docs VALUES (1, 'a')")
    assert plan["nodes"]

    with pytest.raises(Exception, match=_TEST_IDENTITY):
        _run(session, "INSERT INTO ws.docs VALUES (1, 'a')")


def test_a_write_checks_without_the_embedder(tmp_path, embedder):
    session = _session(tmp_path)
    _seed(session)
    _install(CORE_EMBEDDING_IDENTITY)

    assert session.check("INSERT INTO ws.docs VALUES (1, 'a')").ok


def test_planning_only_does_not_outlive_the_plan(tmp_path, embedder):
    from opteryx.types.vectors.embedding_capability import is_planning_only

    session = _session(tmp_path)
    _seed(session)
    _install(CORE_EMBEDDING_IDENTITY)
    session.plan("INSERT INTO ws.docs VALUES (1, 'a')")

    assert not is_planning_only()
    with pytest.raises(Exception, match=_TEST_IDENTITY):
        _run(session, "INSERT INTO ws.docs VALUES (1, 'a')")


def _vectors(session):
    return {r["id"]: r["body_embedding"] for r in _rows(session, "SELECT id, body_embedding FROM ws.docs")}


def test_fill_embeds_only_what_the_carry_map_lacks():
    from opteryx.compiled.vector_ops.vector_ops import EmbeddingFill

    embed_fn = lookup_kernel("draken_embed")[0]
    seed = Vector(vector_from_sequence(["alpha", "beta"], DrakenType.VARCHAR))
    first = EmbeddingFill(16, embed_fn)
    carried = first.fill(seed)
    assert first.embedded == 2

    second = EmbeddingFill(16, embed_fn)
    second.carry(seed, Vector(carried))
    assert second.carried == 2
    text = Vector(vector_from_sequence(["alpha", "gamma", "alpha", None, "gamma"], DrakenType.VARCHAR))
    filled = second.fill(text).to_pylist()
    assert second.embedded == 1  # gamma, once
    assert filled[0] == carried.to_pylist()[0] == filled[2]
    assert filled[3] is None
    assert filled[1] == filled[4]


def test_rugo_refuses_footer_keys_it_owns():
    from rugo.parquet import open_parquet_writer

    with pytest.raises(ValueError):
        open_parquet_writer(lambda b: None, key_value_metadata={"rugo.x": "1"})


@pytest.mark.parametrize(
    "sql",
    [
        "ALTER TABLE ws.docs DROP COLUMN body",
        "ALTER TABLE ws.docs RENAME COLUMN body TO text",
        "ALTER TABLE ws.docs DROP COLUMN BODY",
        "ALTER TABLE ws.docs ALTER COLUMN body TYPE BLOB",
    ],
)
def test_the_source_column_cannot_be_dropped_or_renamed(tmp_path, embedder, sql):
    session = _session(tmp_path)
    _seed(session)
    with pytest.raises(Exception, match="DROP EMBEDDING INDEX body_embedding"):
        _run(session, sql)
    assert [c["name"] for c in _dataset(tmp_path)["schema"]["columns"]] == ["id", "body", "body_embedding"]


@pytest.mark.parametrize(
    "sql",
    [
        "ALTER TABLE ws.docs DROP COLUMN body_embedding",
        "ALTER TABLE ws.docs RENAME COLUMN body_embedding TO v",
    ],
)
def test_the_index_column_goes_only_by_drop_index(tmp_path, embedder, sql):
    session = _session(tmp_path)
    _seed(session)
    with pytest.raises(Exception, match="DROP EMBEDDING INDEX body_embedding"):
        _run(session, sql)


@pytest.mark.parametrize(
    "sql",
    [
        "DROP EMBEDDING INDEX body_embedding ON ws.docs",
        "DROP INDEX body_embedding ON ws.docs",
        "DROP INDEX BODY_EMBEDDING ON ws.docs",
    ],
)
def test_drop_index_removes_the_column_and_both_properties_in_one_snapshot(tmp_path, embedder, sql):
    session = _session(tmp_path)
    _seed(session)
    _run(session, "INSERT INTO ws.docs VALUES (1, 'alpha')")
    snapshot = _dataset(tmp_path)["current_snapshot"]

    _run(session, sql)

    dataset = _dataset(tmp_path)
    assert [c["name"] for c in dataset["schema"]["columns"]] == ["id", "body"]
    assert "embedding_column" not in dataset["properties"]
    assert "embedding_identity" not in dataset["properties"]
    assert dataset["current_snapshot"] != snapshot
    assert _rows(session, "SELECT id, body FROM ws.docs") == [{"id": 1, "body": "alpha"}]
    # The source column is free again, and a new index may be made.
    _run(session, "ALTER TABLE ws.docs RENAME COLUMN body TO text")
    _run(session, "CREATE EMBEDDING INDEX text_vec ON ws.docs (text)")
    assert _dataset(tmp_path)["properties"]["embedding_column"] == "text"


def test_drop_index_when_the_files_predate_it(tmp_path, embedder):
    session = _session(tmp_path)
    _seed(session, declare=False)
    _run(session, "INSERT INTO ws.docs VALUES (1, 'alpha')")
    _run(session, _CREATE_INDEX)
    _run(session, "DROP INDEX body_embedding ON ws.docs")
    assert _rows(session, "SELECT * FROM ws.docs") == [{"id": 1, "body": "alpha"}]


def test_the_column_takes_the_index_name(tmp_path, embedder):
    session = _session(tmp_path)
    _seed(session, declare=False)
    _run(session, "CREATE EMBEDDING INDEX body_vec ON ws.docs (BODY)")
    [column] = [c for c in _dataset(tmp_path)["schema"]["columns"] if c.get("purpose")]
    assert column["name"] == "body_vec"
    assert column["purpose"] == {"type": "vector_index", "describes": "body"}
    _run(session, "INSERT INTO ws.docs VALUES (1, 'alpha')")
    assert len(_rows(session, "SELECT body_vec FROM ws.docs")[0]["body_vec"]) == 256


@pytest.mark.parametrize(
    "sql, match",
    [
        ("CREATE EMBEDDING INDEX body_vec ON ws.docs (body)", "already has an embedding index"),
        ("DROP INDEX nothing ON ws.docs", "no index `nothing`"),
        ("DROP INDEX id ON ws.docs", "no index `id`"),
    ],
)
def test_index_ddl_refusals(tmp_path, embedder, sql, match):
    session = _session(tmp_path)
    _seed(session)
    with pytest.raises(Exception, match=match):
        _run(session, sql)


@pytest.mark.parametrize(
    "sql, match",
    [
        ("CREATE EMBEDDING INDEX id ON ws.docs (body)", "already has a column `id`"),
        ("CREATE EMBEDDING INDEX v ON ws.docs (id)", "not VARCHAR"),
        ("CREATE EMBEDDING INDEX v ON ws.docs (missing)", "no column `missing`"),
        ("CREATE EMBEDDING INDEX v ON ws.nope (body)", "nope"),
    ],
)
def test_create_index_refusals(tmp_path, embedder, sql, match):
    session = _session(tmp_path)
    _seed(session, declare=False)
    with pytest.raises(Exception, match=match):
        _run(session, sql)


@pytest.mark.parametrize(
    "sql",
    [
        "ALTER TABLE ws.docs SET TBLPROPERTIES ('embedding_column'='body')",
        "ALTER TABLE ws.docs SET TBLPROPERTIES ('embedding_identity'='x')",
        "ALTER TABLE ws.docs UNSET TBLPROPERTIES ('embedding_column')",
        "ALTER TABLE ws.docs UNSET TBLPROPERTIES IF EXISTS ('embedding_identity')",
    ],
)
def test_the_properties_are_the_index_s_alone(tmp_path, embedder, sql):
    session = _session(tmp_path)
    _seed(session)
    with pytest.raises(Exception, match="CREATE EMBEDDING INDEX"):
        _run(session, sql)
    assert _dataset(tmp_path)["properties"]["embedding_column"] == "body"


def test_show_create_emits_the_index_not_the_column(tmp_path, embedder):
    session = _session(tmp_path)
    _seed(session)
    [statement] = _run(session, "SHOW CREATE TABLE ws.docs").column(b"create_statement").to_pylist()
    table, index = statement.split(";\n\n")
    assert "body_embedding" not in table
    assert index == "CREATE EMBEDDING INDEX body_embedding ON ws.docs (body);"


def test_show_create_materialized_view_emits_its_index(tmp_path, embedder):
    session = _session(tmp_path)
    _seed(session, declare=False)
    _run(session, "CREATE MATERIALIZED VIEW ws.mv AS SELECT id, body FROM ws.docs")
    _run(session, "CREATE EMBEDDING INDEX body_embedding ON ws.mv (body)")
    [statement] = (
        _run(session, "SHOW CREATE MATERIALIZED VIEW ws.mv").column(b"create_statement").to_pylist()
    )
    view, index = statement.split(";\n\n")
    assert view.startswith("CREATE MATERIALIZED VIEW ws.mv AS")
    assert "body_embedding" not in view
    assert index == "CREATE EMBEDDING INDEX body_embedding ON ws.mv (body);"


# ── MERGE / UPDATE / DELETE ─────────────────────────────────────────────────
# The local store has no `merge_commit` (MERGE commits through the catalog, whose
# connector cannot declare an embedding column yet - see the hand-over note). So these
# drive the statements against a local store that records the commit instead of making
# it, and read the rewritten rows from the files the statement wrote.


class _RecordingStore(LocalStoreConnector):
    commits = []

    def merge_commit(self, relation_name, rows, delete_positions, **kwargs):
        _RecordingStore.commits.append((relation_name, delete_positions, kwargs["operation"]))


def _merge_session(tmp_path):
    _RecordingStore.commits = []
    register_workspace("ws", _RecordingStore, store_root=str(tmp_path))
    return opteryx.session(user="alice", access_policies=_OWNER_POLICY)


def _data_files(tmp_path):
    return set(glob.glob(os.path.join(str(tmp_path), "ws", "docs", "**", "data-*.parquet"), recursive=True))


def _written(tmp_path, before):
    """{id: (body, vector)} of the rows a MERGE / UPDATE appended."""
    from rugo.parquet import read_parquet

    out = {}
    for path in sorted(_data_files(tmp_path) - before):
        with read_parquet(path) as reader:
            for morsel in reader:
                names = [n.decode() if isinstance(n, bytes) else n for n in morsel.column_names]
                assert names == ["id", "body", "body_embedding"], names
                columns = [morsel.column(n).to_pylist() for n in morsel.column_names]
                for i, body, vector in zip(*columns):
                    out[i] = (body, vector)
    return out


def test_update_keeps_vectors_of_unchanged_text_and_embeds_changed_text(tmp_path, embedder):
    session = _merge_session(tmp_path)
    _seed(session)
    _run(session, "INSERT INTO ws.docs VALUES (1, 'alpha'), (2, 'beta'), (3, NULL)")
    before = _vectors(session)
    files = _data_files(tmp_path)

    _run(session, "UPDATE ws.docs SET body = CASE WHEN id = 2 THEN 'gamma' WHEN id = 3 THEN 'beta' ELSE body END")

    written = _written(tmp_path, files)
    assert written[1] == ("alpha", before[1])  # text unchanged: vector kept
    assert written[2][1] is not None and written[2][1] != before[2]  # changed: embedded
    assert written[3] == ("beta", before[2])  # NULL gained text: embedded, same as 'beta'
    assert _RecordingStore.commits[-1][2] == "update"


def test_merge_fills_inserted_and_updated_rows(tmp_path, embedder):
    session = _merge_session(tmp_path)
    _seed(session)
    _run(session, "INSERT INTO ws.docs VALUES (1, 'alpha'), (2, 'beta')")
    before = _vectors(session)
    _run(session, "CREATE TABLE ws.src (id BIGINT, body VARCHAR)")
    _run(session, "INSERT INTO ws.src VALUES (1, 'alpha'), (2, 'gamma'), (3, 'beta')")
    files = _data_files(tmp_path)

    _run(
        session,
        "MERGE INTO ws.docs t USING ws.src s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET body = s.body "
        "WHEN NOT MATCHED THEN INSERT (id, body) VALUES (s.id, s.body)",
    )
    written = _written(tmp_path, files)
    assert written[1] == ("alpha", before[1])
    assert written[2][1] is not None and written[2][1] != before[2]
    assert written[3] == ("beta", before[2])  # inserted: embedded, same text as row 2 had


def test_delete_on_a_declaring_table_needs_no_embedder(tmp_path, embedder):
    session = _merge_session(tmp_path)
    _seed(session)
    _run(session, "INSERT INTO ws.docs VALUES (1, 'alpha'), (2, 'beta')")
    _install(CORE_EMBEDDING_IDENTITY)
    files = _data_files(tmp_path)
    _run(session, "DELETE FROM ws.docs WHERE id = 1")
    assert _data_files(tmp_path) == files
    assert _RecordingStore.commits[-1][2] == "delete"


@pytest.mark.parametrize(
    "sql",
    [
        "UPDATE ws.docs SET body_embedding = NULL",
        "MERGE INTO ws.docs t USING ws.docs s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET body_embedding = NULL",
        "MERGE INTO ws.docs t USING ws.docs s ON t.id = s.id "
        "WHEN NOT MATCHED THEN INSERT (id, body, body_embedding) VALUES (s.id, s.body, NULL)",
    ],
)
def test_setting_the_embedding_column_is_refused(tmp_path, embedder, sql):
    session = _session(tmp_path)
    _seed(session)
    with pytest.raises(Exception, match="embedding column"):
        _run(session, sql)


def test_the_embedding_reaches_a_search_above_a_select_list(tmp_path, embedder):
    session = _session(tmp_path)
    for sql in (
        "CREATE TABLE ws.docs (id BIGINT, body VARCHAR)",
        "CREATE EMBEDDING INDEX body_embedding ON ws.docs (body)",
        "INSERT INTO ws.docs VALUES (1, 'alpha'), (2, 'zebra crossing')",
    ):
        list(session.execute_to_morsels(sql))
    search = "MATCH (body) AGAINST ('alpha') AS m, COSINE_SIMILARITY(body, 'alpha') > 0.9 AS near"
    expected = [{"id": 1, "m": True, "near": True}, {"id": 2, "m": False, "near": False}]
    inner = "(SELECT id, body FROM ws.docs) AS s"
    assert _rows(session, f"SELECT id, {search} FROM {inner} ORDER BY id") == expected
    rows = _rows(session, f"SELECT id, {search}, COUNT(*) OVER () AS n FROM ws.docs ORDER BY id")
    assert rows == [{**row, "n": 2} for row in expected]
    rows = _rows(session, "SELECT * FROM ws.docs UNION SELECT * FROM ws.docs")
    assert sorted(row["id"] for row in rows) == [1, 2] and set(rows[0]) == {"id", "body"}


# ── INSERT ... SELECT that copies a table: its vectors come with it ──────────


@pytest.fixture
def fills(monkeypatch):
    """Every EmbeddingFill made from here on, which says how many texts it embedded."""
    from opteryx.compiled.vector_ops import vector_ops

    made = []

    class Recorded(vector_ops.EmbeddingFill):
        def __init__(self, *_):
            made.append(self)

    monkeypatch.setattr(vector_ops, "EmbeddingFill", Recorded)
    return made


@pytest.fixture
def copied(tmp_path, embedder):
    """ws.docs, with rows from before its index, and ws.copy, empty and indexed."""
    session = _session(tmp_path)
    _seed(session, declare=False)
    _run(session, "INSERT INTO ws.docs VALUES (1, 'before')")
    _run(session, _CREATE_INDEX)
    _run(session, "INSERT INTO ws.docs VALUES (2, 'alpha'), (3, 'beta'), (4, 'alpha'), (5, NULL)")
    _run(session, "CREATE TABLE ws.copy (id BIGINT, body VARCHAR)")
    _run(session, "CREATE EMBEDDING INDEX vec ON ws.copy (body)")
    return session


def _by_id(session, column, table):
    return {r["id"]: r[column] for r in _rows(session, f"SELECT id, {column} FROM {table}")}


@pytest.mark.parametrize(
    "select",
    [
        "SELECT * FROM ws.docs",
        "SELECT id, body FROM ws.docs",
        "SELECT id + 0 AS id, body AS words FROM ws.docs AS d",
    ],
)
def test_a_copied_table_keeps_its_vectors(copied, fills, select):
    _run(copied, f"INSERT INTO ws.copy {select}")
    # Only the text that had no vector is embedded.
    assert [(f.carried, f.embedded) for f in fills] == [(3, 1)]
    ours, theirs = _by_id(copied, "vec", "ws.copy"), _by_id(copied, "body_embedding", "ws.docs")
    assert theirs.pop(1) is None and ours.pop(1) is not None
    assert ours == theirs


@pytest.mark.parametrize(
    "select, embedded",
    [
        ("SELECT id, body FROM ws.docs WHERE id > 1", 2),
        ("SELECT id, body FROM ws.docs ORDER BY id LIMIT 2", 2),
        ("SELECT DISTINCT id, body FROM ws.docs", 3),
        ("SELECT id, body FROM ws.docs UNION ALL SELECT id, body FROM ws.docs", 3),
        ("SELECT a.id, a.body FROM ws.docs AS a INNER JOIN ws.docs AS b ON a.id = b.id", 3),
        ("SELECT id, UPPER(body) FROM ws.docs", 3),
    ],
)
def test_anything_but_a_copy_embeds(copied, fills, select, embedded):
    _run(copied, f"INSERT INTO ws.copy (id, body) {select}")
    assert [f.embedded for f in fills] == [embedded]
    vectors = _by_id(copied, "vec", "ws.copy")
    texts = _by_id(copied, "body", "ws.copy")
    assert all((vectors[i] is None) == (texts[i] is None) for i in texts)


def test_another_column_s_vectors_are_not_taken(tmp_path, embedder, fills):
    session = _session(tmp_path)
    _run(session, "CREATE TABLE ws.docs (id BIGINT, body VARCHAR, title VARCHAR)")
    _run(session, _CREATE_INDEX)
    _run(session, "INSERT INTO ws.docs VALUES (1, 'alpha', 'beta')")
    _run(session, "CREATE TABLE ws.copy (id BIGINT, title VARCHAR, body VARCHAR)")
    _run(session, "CREATE EMBEDDING INDEX vec ON ws.copy (title)")
    fills.clear()
    _run(session, "INSERT INTO ws.copy (id, body, title) SELECT id, body, title FROM ws.docs")
    # By position: here the indexed column is the target's `title`, given `body`.
    _run(session, "INSERT INTO ws.copy SELECT id + 1 AS id, body, title FROM ws.docs")
    assert [f.embedded for f in fills] == [1, 0]
    assert _by_id(session, "title", "ws.copy") == {1: "beta", 2: "alpha"}
    vectors = _by_id(session, "vec", "ws.copy")
    assert vectors[2] == _by_id(session, "body_embedding", "ws.docs")[1] != vectors[1]


def test_vectors_another_embedder_made_are_not_taken(copied, fills):
    other = "test-other:256"
    register_embedding_capability(
        "test", 256, lookup_kernel("draken_embed")[0], other,
        query_kernel_ptr=lookup_kernel("draken_embed_query")[0],
    )
    _run(copied, "CREATE TABLE ws.other (id BIGINT, body VARCHAR)")
    _run(copied, "CREATE EMBEDDING INDEX vec ON ws.other (body)")
    _run(copied, "INSERT INTO ws.other SELECT * FROM ws.docs")
    assert [(f.carried, f.embedded) for f in fills] == [(3, 3)]


def test_a_copied_table_that_has_no_index_embeds(tmp_path, embedder, fills):
    session = _session(tmp_path)
    _seed(session, declare=False)
    _run(session, "INSERT INTO ws.docs VALUES (1, 'alpha')")
    _run(session, "CREATE TABLE ws.copy (id BIGINT, body VARCHAR)")
    _run(session, "CREATE EMBEDDING INDEX vec ON ws.copy (body)")
    _run(session, "INSERT INTO ws.copy SELECT * FROM ws.docs")
    assert [f.embedded for f in fills] == [1]


# ── CREATE TABLE ... AS SELECT that copies a table: its index comes with it ───


@pytest.fixture
def source(tmp_path, embedder):
    """ws.docs, indexed, with one row from before its index."""
    session = _session(tmp_path)
    _seed(session, declare=False)
    _run(session, "INSERT INTO ws.docs VALUES (1, 'before')")
    _run(session, _CREATE_INDEX)
    _run(session, "INSERT INTO ws.docs VALUES (2, 'alpha'), (3, 'beta'), (4, 'alpha'), (5, NULL)")
    return session


def _messages(session, sql):
    _run(session, sql)
    return " ".join(session.messages)


def _indexes(tmp_path, name):
    columns = _dataset(tmp_path, name)["schema"]["columns"]
    return {c["name"]: c["purpose"]["describes"] for c in columns if c.get("purpose")}


@pytest.mark.parametrize(
    "select, text",
    [
        ("SELECT * FROM ws.docs", "body"),
        ("SELECT id, body FROM ws.docs", "body"),
        ("SELECT id + 0 AS id, body AS words FROM ws.docs AS d", "words"),
        ("SELECT * FROM ws.docs ORDER BY id DESC", "body"),
    ],
)
def test_a_table_created_as_a_copy_keeps_the_index_and_its_vectors(
    source, tmp_path, fills, select, text
):
    _run(source, f"CREATE TABLE ws.copy AS {select}")
    # Only the text that had no vector is embedded.
    assert [(f.carried, f.embedded) for f in fills] == [(3, 1)]
    assert _indexes(tmp_path, "copy") == {"body_embedding": text}
    properties = _dataset(tmp_path, "copy")["properties"]
    assert properties["embedding_column"] == text
    assert properties["embedding_identity"] == _TEST_IDENTITY
    ours, theirs = (_by_id(source, "body_embedding", t) for t in ("ws.copy", "ws.docs"))
    assert theirs.pop(1) is None and ours.pop(1) is not None
    assert ours == theirs
    # It is an index like any other: hidden, searched, and filled by the next write.
    assert set(_rows(source, "SELECT * FROM ws.copy")[0]) == {"id", text}
    _run(source, "INSERT INTO ws.copy VALUES (6, 'gamma')")
    found = _rows(source, f"SELECT id FROM ws.copy WHERE MATCH ({text}) AGAINST ('gamma')")
    assert 6 in [r["id"] for r in found]


def test_a_copy_of_an_empty_table_keeps_the_index(tmp_path, embedder):
    session = _session(tmp_path)
    _seed(session)
    _run(session, "CREATE TABLE ws.copy AS SELECT * FROM ws.docs")
    assert _indexes(tmp_path, "copy") == {"body_embedding": "body"}
    _run(session, "INSERT INTO ws.copy VALUES (1, 'alpha')")
    assert _by_id(session, "body_embedding", "ws.copy")[1] is not None


@pytest.mark.parametrize(
    "select",
    [
        "SELECT * FROM ws.docs WHERE id > 1",
        "SELECT * FROM ws.docs LIMIT 2",
        "SELECT DISTINCT id, body FROM ws.docs",
        "SELECT id, body, body_embedding FROM ws.docs",
    ],
)
def test_a_table_created_from_anything_else_says_it_has_no_index(source, tmp_path, fills, select):
    said = _messages(source, f"CREATE TABLE ws.part AS {select}")
    assert "body_embedding" in said and "not copied" in said
    assert _indexes(tmp_path, "part") == {} and fills == []


@pytest.mark.parametrize("select", ["SELECT id FROM ws.docs", "SELECT id, UPPER(body) AS b FROM ws.docs"])
def test_nothing_is_said_when_the_text_is_not_copied(source, tmp_path, select):
    assert "not copied" not in _messages(source, f"CREATE TABLE ws.part AS {select}")
    assert _indexes(tmp_path, "part") == {}


def test_a_copy_made_without_the_embedder_is_made_and_says_so(source, tmp_path):
    _install(CORE_EMBEDDING_IDENTITY)
    said = _messages(source, "CREATE TABLE ws.copy AS SELECT * FROM ws.docs")
    assert "not copied" in said and _TEST_IDENTITY in said
    assert _indexes(tmp_path, "copy") == {}
    assert len(_rows(source, "SELECT * FROM ws.copy")) == 5


def test_a_materialized_view_of_an_indexed_table_has_no_index(source, tmp_path):
    _run(source, "CREATE MATERIALIZED VIEW ws.seen AS SELECT * FROM ws.docs")
    assert _indexes(tmp_path, "seen") == {}


def test_replacing_an_indexed_table_with_a_copy_takes_the_copied_vectors(source, fills):
    _run(source, "CREATE TABLE ws.copy (id BIGINT, body VARCHAR)")
    _run(source, "CREATE EMBEDDING INDEX vec ON ws.copy (body)")
    _run(source, "CREATE OR REPLACE TABLE ws.copy AS SELECT * FROM ws.docs")
    assert [(f.carried, f.embedded) for f in fills] == [(3, 1)]
