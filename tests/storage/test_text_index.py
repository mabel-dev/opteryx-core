"""CREATE TEXT INDEX / DROP TEXT INDEX on the local store: the index is an invisible
list-of-words column, filled on every write. MERGE and UPDATE, which need the catalog, are in
tests/integration/test_embedding_column_catalog.py."""

import json
import os
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import pytest

import opteryx
from draken.morsels.morsel import Morsel
from opteryx.connectors import register_workspace
from opteryx.connectors.local_store_connector import LocalStoreConnector

_CREATE = "CREATE TEXT INDEX body_words ON ws.docs (body)"


@pytest.fixture
def run(tmp_path):
    register_workspace("ws", LocalStoreConnector, store_root=str(tmp_path))
    session = opteryx.session(user="alice", access_policies=[{"pattern": "*", "role": "owner"}])

    def _run(sql):
        return Morsel.combine(list(session.execute_to_morsels(sql)))

    _run("CREATE TABLE ws.docs (id BIGINT, body VARCHAR, title VARCHAR)")
    _run("INSERT INTO ws.docs VALUES (1, 'red planet', 'mars')")
    return _run


def _columns(tmp_path):
    with open(os.path.join(str(tmp_path), "ws", "docs", "dataset.json")) as f:
        return {c["name"]: c for c in json.load(f)["schema"]["columns"]}


def test_create_adds_an_invisible_list_of_words(run, tmp_path):
    run(_CREATE)
    column = _columns(tmp_path)["body_words"]
    assert column["purpose"] == {"type": "text_index", "describes": "body"}
    assert "ARRAY<NVARCHAR>" in json.dumps(column)
    assert run("SELECT * FROM ws.docs").column_names == [b"id", b"body", b"title"]
    # Rows written before the index have no words.
    assert run("SELECT body_words FROM ws.docs").column(b"body_words").to_pylist() == [None]


@pytest.mark.parametrize(
    "sql", ["DROP TEXT INDEX body_words ON ws.docs", "drop index BODY_WORDS on ws.docs"]
)
def test_drop_removes_it_and_writes_work_again(run, tmp_path, sql):
    run(_CREATE)
    run(sql)
    assert list(_columns(tmp_path)) == ["id", "body", "title"]
    run("INSERT INTO ws.docs VALUES (2, 'blue planet', 'earth')")
    assert run("SELECT id FROM ws.docs ORDER BY id").column(b"id").to_pylist() == [1, 2]
    run(_CREATE)


def test_each_text_column_may_have_one(run, tmp_path):
    run(_CREATE)
    run("CREATE TEXT INDEX title_words ON ws.docs (title)")
    assert _columns(tmp_path)["title_words"]["purpose"]["describes"] == "title"


@pytest.mark.parametrize(
    "sql, match",
    [
        ("CREATE TEXT INDEX again ON ws.docs (body)", "one search index"),
        ("CREATE EMBEDDING INDEX vec ON ws.docs (body)", "one search index"),
        ("CREATE TEXT INDEX id ON ws.docs (title)", "already has a column `id`"),
        ("CREATE TEXT INDEX w ON ws.docs (id)", "not VARCHAR"),
        ("CREATE TEXT INDEX w ON ws.docs (missing)", "no column `missing`"),
        ("DROP EMBEDDING INDEX body_words ON ws.docs", "no embedding index `body_words`"),
        ("DROP TEXT INDEX title ON ws.docs", "no text index `title`"),
        ("ALTER TABLE ws.docs DROP COLUMN body", "DROP TEXT INDEX body_words"),
        ("ALTER TABLE ws.docs RENAME COLUMN body_words TO w", "DROP TEXT INDEX body_words"),
        ("INSERT INTO ws.docs (id, body, title, body_words) VALUES (2, 'a', 'b', NULL)", "text index of `body`"),
    ],
)
def test_refusals(run, tmp_path, sql, match):
    run(_CREATE)
    before = _columns(tmp_path)
    with pytest.raises(Exception, match=match):
        run(sql)
    assert _columns(tmp_path) == before


def test_show_create_table_declares_the_index_not_the_column(run):
    run(_CREATE)
    [ddl] = run("SHOW CREATE TABLE ws.docs").column(b"create_statement").to_pylist()
    assert "CREATE TEXT INDEX body_words ON ws.docs (body)" in ddl.replace('"', "")
    assert "ARRAY" not in ddl


def _words(run, column="body_words"):
    morsel = run(f"SELECT id, {column} FROM ws.docs ORDER BY id")
    return dict(zip(morsel.column(b"id").to_pylist(), morsel.column(column.encode()).to_pylist()))


def test_insert_fills_each_index(run):
    run(_CREATE)
    run("CREATE TEXT INDEX title_words ON ws.docs (title)")
    run(
        "INSERT INTO ws.docs (title, id, body) VALUES ('Été', 2, 'Fix CVE-2026-10039 now'), "
        "('x', 3, NULL), (NULL, 4, ''), ('y', 5, '!?'), ('z', 6, 'authentication-bypass')"
    )
    assert _words(run) == {
        1: None,  # written before the index
        2: ["fix", "cve-2026-10039", "cve", "2026", "10039", "now"],
        3: None,
        4: [],
        5: [],
        6: ["authentication-b", "authentication", "bypass"],
    }
    assert _words(run, "title_words") == {1: None, 2: ["été"], 3: ["x"], 4: None, 5: ["y"], 6: ["z"]}
    assert run("SELECT body FROM ws.docs WHERE id = 2").column(b"body").to_pylist() == ["Fix CVE-2026-10039 now"]


def test_insert_select_fills_more_than_one_row_group(run):
    run(_CREATE)
    run(
        "INSERT INTO ws.docs SELECT s, 'Row ' || CAST(s AS VARCHAR), 't' "
        "FROM GENERATE_SERIES(10, 150009) AS s"
    )
    words = _words(run)
    assert len(words) == 150001
    assert all(words[i] == ["row", str(i)] for i in range(10, 150010))


def test_replace_fills_the_rows_written_before_the_index(run):
    run(_CREATE)
    run("CREATE OR REPLACE TABLE ws.docs AS SELECT id, body, title FROM ws.docs")
    assert _words(run) == {1: ["red", "planet"]}
    assert run("SELECT * FROM ws.docs").column_names == [b"id", b"body", b"title"]


def _files(tmp_path):
    return {f for _, _, names in os.walk(tmp_path) for f in names if f.endswith(".parquet")}


@pytest.mark.parametrize("final", ["", " FINAL"])
def test_optimize_fills_the_rows_written_before_the_index(run, tmp_path, final):
    run("INSERT INTO ws.docs VALUES (3, NULL, 'none')")
    run(_CREATE)
    run("INSERT INTO ws.docs VALUES (2, 'blue planet', 'earth')")
    run(f"OPTIMIZE TABLE ws.docs{final}")
    assert _words(run) == {1: ["red", "planet"], 2: ["blue", "planet"], 3: None}
    assert run("SELECT * FROM ws.docs").column_names == [b"id", b"body", b"title"]
    assert run("SELECT title FROM ws.docs ORDER BY id").column(b"title").to_pylist() == ["mars", "earth", "none"]


def test_optimize_rewrites_a_lone_file_that_lacks_an_index_once(run, tmp_path):
    """Nothing else selects one file: missing the index is reason enough, and only once."""
    run(_CREATE)
    run("OPTIMIZE TABLE ws.docs")
    assert _words(run) == {1: ["red", "planet"]}
    # A second index, on another column, is missing from the file that has the first.
    run("CREATE TEXT INDEX title_words ON ws.docs (title)")
    run("OPTIMIZE TABLE ws.docs")
    assert _words(run, "title_words") == {1: ["mars"]}
    assert _words(run) == {1: ["red", "planet"]}
    files = _files(tmp_path)
    for final in ("", " FINAL"):
        run(f"OPTIMIZE TABLE ws.docs{final}")
        assert _files(tmp_path) == files


def test_a_materialized_view_refresh_fills_it(run):
    run("CREATE MATERIALIZED VIEW ws.mv AS SELECT id, body FROM ws.docs")
    run("CREATE TEXT INDEX mv_words ON ws.mv (body)")
    run("REFRESH MATERIALIZED VIEW ws.mv")
    assert run("SELECT mv_words FROM ws.mv").column(b"mv_words").to_pylist() == [["red", "planet"]]


def test_an_embedding_index_and_a_text_index_on_different_columns(run):
    from draken.ops.kernels._kernel_registry import lookup_kernel
    from opteryx.types.vectors.embedding_capability import CORE_EMBEDDING_IDENTITY
    from opteryx.types.vectors.embedding_capability import register_embedding_capability

    def install(name, identity):
        register_embedding_capability(
            name, 256, lookup_kernel("draken_embed")[0], identity,
            query_kernel_ptr=lookup_kernel("draken_embed_query")[0],
        )

    install("test", "test-hash:256")
    try:
        run("CREATE EMBEDDING INDEX title_vec ON ws.docs (title)")
        run(_CREATE)
        run("INSERT INTO ws.docs VALUES (2, 'blue planet', 'earth')")
    finally:
        install("static-hash", CORE_EMBEDDING_IDENTITY)
    assert _words(run) == {1: None, 2: ["blue", "planet"]}
    assert len(_words(run, "title_vec")[2]) == 256
