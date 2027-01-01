"""MATCH ... AGAINST over a text index, on the local store: which rows each mode finds."""

import os
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import pytest

import opteryx
from opteryx.connectors import register_workspace
from opteryx.connectors.local_store_connector import LocalStoreConnector
from opteryx.exceptions import UnsupportedSyntaxError

_ROWS = {
    1: "The RED planet",
    2: "a blue planet",
    3: "Fixed CVE-2026-10039 in 2026",
    4: "authentication-bypass found",
    5: "authentication-based login",
    6: "I don't know",
    7: "...",
    8: None,
    9: "it fails, a failure: gate_7a",
    10: "failed gate-7b",
}


@pytest.fixture(scope="module")
def session(tmp_path_factory):
    register_workspace("ws", LocalStoreConnector, store_root=str(tmp_path_factory.mktemp("text")))
    session = opteryx.session(user="alice", access_policies=[{"pattern": "*", "role": "owner"}])
    _rows(session, "CREATE TABLE ws.docs (id BIGINT, body VARCHAR, title VARCHAR)")
    _rows(session, "CREATE TEXT INDEX body_words ON ws.docs (body)")
    values = ", ".join(
        "({}, {}, 'x')".format(i, "NULL" if t is None else "'" + t.replace("'", "''") + "'")
        for i, t in _ROWS.items()
    )
    _rows(session, f"INSERT INTO ws.docs VALUES {values}")
    return session


def _rows(session, sql):
    return [tuple(row) for morsel in session.execute_to_morsels(sql) for row in morsel]


def _found(session, against):
    sql = f"SELECT id FROM ws.docs WHERE MATCH (body) AGAINST ({against}) ORDER BY id"
    return [row[0] for row in _rows(session, sql)]


@pytest.mark.parametrize(
    "against, ids",
    [
        ("'red'", [1]),
        ("'Red BLUE'", [1, 2]),
        ("'red blue' IN NATURAL LANGUAGE MODE", [1, 2]),
        ("'2026'", [3]),
        ("'cve-2026-10039'", [3]),
        ("'CVE-2026-10040'", []),  # the segments alone do not find it
        ("'authentication-bypass'", [4]),  # cut to the same 16 characters as row 5's
        ("'authentication-bypass red'", [1, 4]),
        ("'authentication'", [4, 5]),
        ("'plane'", []),
        ("'...'", []),
        ("''", []),
        ("'red blue' IN BOOLEAN MODE", [1, 2]),
        ("'+planet +red' IN BOOLEAN MODE", [1]),
        ("'+planet red' IN BOOLEAN MODE", [1, 2]),  # beside a `+`, a plain word is optional
        ("'planet -blue' IN BOOLEAN MODE", [1]),
        ("'+planet -blue -red' IN BOOLEAN MODE", []),
        ("'authentication -authentication-bypass' IN BOOLEAN MODE", [5]),
        ("'don''t' IN BOOLEAN MODE", [6]),
        ("'+cve-2026-10039 +fixed' IN BOOLEAN MODE", [3]),
        ("'' IN BOOLEAN MODE", []),
        ("'fail*'", [9, 10]),
        ("'FAIL* red'", [1, 9, 10]),
        ("'fails* authentication-by*'", [4, 9]),  # cut: `authentication-b`, `authentication`, `by*`
        ("'cve-2026-1*'", [3]),
        ("'cve-*'", [3]),
        ("'gate_7*'", [9]),  # the `_` is itself, not LIKE's any character
        ("'gate-7*'", [10]),
        ("'gate*'", [9, 10]),
        ("'don''t*' IN BOOLEAN MODE", [6]),
        ("'fail *'", []),
        ("'*'", []),
        ("'fail*' IN BOOLEAN MODE", [9, 10]),
        ("'+fail* -failure' IN BOOLEAN MODE", [10]),
        ("'+fail* +gate_7a' IN BOOLEAN MODE", [9]),
        ("'+gate -fail*' IN BOOLEAN MODE", []),
    ],
)
def test_rows_found(session, against, ids):
    assert _found(session, against) == ids


@pytest.mark.parametrize(
    "against, message",
    [
        ("'\"red planet\"' IN BOOLEAN MODE", "does not support phrases"),
        ("'*' IN BOOLEAN MODE", "does not support phrases"),
        ("'pl*an' IN BOOLEAN MODE", "does not support phrases"),
        ("'+(red blue)' IN BOOLEAN MODE", "does not support phrases"),
        ("'+ red' IN BOOLEAN MODE", "does not support phrases"),
        ("'-red' IN BOOLEAN MODE", "not only words to leave out"),
        ("'red' WITH QUERY EXPANSION", "WITH QUERY EXPANSION"),
        ("'red' IN NATURAL LANGUAGE MODE WITH QUERY EXPANSION", "WITH QUERY EXPANSION"),
        ("7", "as a string"),
        ("NULL", "as a string"),
    ],
)
def test_refusals(session, against, message):
    with pytest.raises(UnsupportedSyntaxError, match=message):
        _found(session, against)


def test_it_is_a_yes_or_no_value_anywhere_an_expression_goes(session):
    match = "MATCH (body) AGAINST ('red blue')"
    assert _rows(session, f"SELECT id, {match} FROM ws.docs WHERE id IN (1, 3, 7, 8) ORDER BY id") == [
        (1, True), (3, False), (7, False), (8, None),
    ]
    assert _rows(session, f"SELECT id, {match} AS m FROM ws.docs WHERE {match} ORDER BY m, id") == [
        (1, True), (2, True),
    ]
    assert _rows(session, f"SELECT COUNT(*) FROM ws.docs WHERE id < 4 GROUP BY {match} ORDER BY 1") == [(1,), (2,)]
    assert _rows(session, f"SELECT id FROM ws.docs WHERE id < 5 AND NOT {match} ORDER BY id") == [(3,), (4,)]
    assert _rows(session, f"SELECT id FROM ws.docs WHERE id = 3 OR {match} ORDER BY {match}, id") == [(3,), (1,), (2,)]
    assert _rows(
        session,
        "SELECT b.id FROM ws.docs a JOIN ws.docs b ON a.id = b.id "
        "WHERE MATCH (b.body) AGAINST ('red') AND MATCH (a.body) AGAINST ('planet')",
    ) == [(1,)]


def test_a_prefix_search_goes_where_any_expression_does(session):
    match = "MATCH (body) AGAINST ('fail* red')"
    assert _rows(session, f"SELECT id, {match} AS m FROM ws.docs WHERE {match} ORDER BY m, id") == [
        (1, True), (9, True), (10, True),
    ]
    assert _rows(session, f"SELECT COUNT(*) FROM ws.docs GROUP BY {match} ORDER BY 1") == [(1,), (3,), (6,)]
    assert _rows(session, f"SELECT id FROM ws.docs WHERE id > 7 AND NOT {match}") == []
    assert _rows(
        session,
        "SELECT id FROM ws.docs WHERE MATCH (body) AGAINST ('fail*') ORDER BY BM25(body, 'fail*') DESC",
    ) == [(9,), (10,)]


def test_two_modes_over_the_same_words_are_two_searches(session):
    rows = _rows(
        session,
        "SELECT MATCH (body) AGAINST ('planet -blue'), "
        "MATCH (body) AGAINST ('planet -blue' IN BOOLEAN MODE) FROM ws.docs WHERE id = 2",
    )
    assert rows == [(True, False)]


def test_a_cut_word_is_said_once(session):
    fresh = opteryx.session(user="alice", access_policies=[{"pattern": "*", "role": "owner"}])
    match = "MATCH (body) AGAINST ('Authentication-Bypass')"
    _rows(fresh, f"SELECT {match} FROM ws.docs WHERE {match}")
    notes = [m for m in fresh.messages if "first 16 characters" in m]
    assert len(notes) == 1
    assert "`authentication-b` and `authentication` and `bypass`" in notes[0]
    _rows(fresh, "SELECT id FROM ws.docs WHERE MATCH (body) AGAINST ('red')")
    assert not [m for m in fresh.messages if "first 16 characters" in m]


def test_a_column_without_an_index_is_refused_naming_both(session):
    with pytest.raises(UnsupportedSyntaxError, match="CREATE TEXT INDEX.*CREATE EMBEDDING INDEX"):
        _rows(session, "SELECT id FROM ws.docs WHERE MATCH (title) AGAINST ('x')")


def test_cosine_over_a_text_indexed_column_still_reads_the_text(session):
    rows = _rows(session, "SELECT id FROM ws.docs WHERE id < 3 ORDER BY COSINE_DISTANCE(body, 'a blue planet') LIMIT 1")
    assert rows == [(2,)]


def test_rows_written_before_the_index_are_warned_about(session):
    _rows(session, "CREATE TABLE ws.old (body VARCHAR)")
    _rows(session, "INSERT INTO ws.old VALUES ('red one')")
    _rows(session, "CREATE TEXT INDEX w ON ws.old (body)")
    _rows(session, "INSERT INTO ws.old VALUES ('red two')")
    fresh = opteryx.session(user="alice", access_policies=[{"pattern": "*", "role": "owner"}])
    assert _rows(fresh, "SELECT body FROM ws.old WHERE MATCH (body) AGAINST ('red')") == [("red two",)]
    warnings = [m for m in fresh.messages if "`w` text index (1 of 2 file(s)" in m]
    assert len(warnings) == 1, fresh.messages
    assert "`OPTIMIZE TABLE` indexes them" in warnings[0]
    _rows(fresh, "OPTIMIZE TABLE ws.old")
    assert sorted(_rows(fresh, "SELECT body FROM ws.old WHERE MATCH (body) AGAINST ('red')")) == [
        ("red one",), ("red two",)
    ]
    assert not [m for m in fresh.messages if "text index" in m]


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()


@pytest.fixture(scope="module")
def shapes(tmp_path_factory):
    """`shapes.d`: two equal rows, one of them written before the index, and a column added
    after it. `shapes.p` is the same rows with no index."""
    register_workspace("shapes", LocalStoreConnector, store_root=str(tmp_path_factory.mktemp("shapes")))
    session = opteryx.session(user="alice", access_policies=[{"pattern": "*", "role": "owner"}])
    for sql in (
        "CREATE TABLE shapes.d (id BIGINT, body VARCHAR)",
        "INSERT INTO shapes.d VALUES (1, 'red')",
        "CREATE TEXT INDEX words ON shapes.d (body)",
        "ALTER TABLE shapes.d ADD COLUMN n BIGINT",
        "INSERT INTO shapes.d VALUES (1, 'red', NULL), (2, 'blue', 20)",
        "CREATE TABLE shapes.p (id BIGINT, body VARCHAR, n BIGINT)",
        "INSERT INTO shapes.p VALUES (1, 'red', NULL), (1, 'red', NULL), (2, 'blue', 20)",
        "CREATE VIEW shapes.v AS SELECT id, body AS words_of FROM shapes.d",
    ):
        list(session.execute_to_morsels(sql))
    return lambda sql: sorted(
        (tuple(row) for morsel in session.execute_to_morsels(sql) for row in morsel), key=repr
    )


_RED = "MATCH (body) AGAINST ('red')"
_INNER = "(SELECT id, body FROM shapes.d) AS x"


@pytest.mark.parametrize(
    "sql",
    [
        f"SELECT id, {_RED} FROM {_INNER}",
        "SELECT id, MATCH (words_of) AGAINST ('red') FROM shapes.v",
        "SELECT id, MATCH (b) AGAINST ('red') FROM (SELECT id, body AS b FROM (SELECT body, id, n FROM shapes.d) AS y) AS x",
        f"WITH c AS (SELECT id, body FROM shapes.d) SELECT id, {_RED} FROM c",
        f"SELECT id, {_RED} FROM (SELECT id, body FROM shapes.d ORDER BY id LIMIT 9) AS x",
        f"SELECT x.id, MATCH (x.body) AGAINST ('red') FROM {_INNER} INNER JOIN (SELECT DISTINCT id FROM shapes.p) AS p ON x.id = p.id",
        f"SELECT id, m FROM (SELECT id, {_RED} AS m, COUNT(*) OVER () AS c FROM shapes.d) AS x WHERE c = 3",
        f"SELECT id, m FROM (SELECT id, {_RED} AS m, COUNT(*) OVER (PARTITION BY id) AS c FROM shapes.d) AS x",
    ],
)
def test_the_index_reaches_a_search_above_a_select_list(shapes, sql):
    assert shapes(sql) == [(1, None), (1, True), (2, False)]


@pytest.mark.parametrize(
    "sql, through",
    [
        (f"SELECT {_RED} FROM (SELECT DISTINCT body FROM shapes.d) AS x", "DISTINCT"),
        (f"SELECT {_RED} FROM (SELECT DISTINCT * FROM shapes.d) AS x", "DISTINCT"),
        (f"SELECT {_RED} FROM (SELECT body FROM shapes.d GROUP BY body) AS x", "GROUP BY"),
        (f"SELECT {_RED} FROM (SELECT body FROM shapes.d UNION ALL SELECT body FROM shapes.p) AS x", "UNION"),
        (
            "WITH c AS (SELECT id, body FROM shapes.d) SELECT MATCH (a.body) AGAINST ('red') "
            "FROM c AS a INNER JOIN c AS b ON a.id = b.id",
            "read more than once",
        ),
    ],
)
def test_a_search_the_index_cannot_reach_is_refused(shapes, sql, through):
    with pytest.raises(UnsupportedSyntaxError, match=through):
        shapes(sql)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT DISTINCT * FROM {0}",
        "SELECT * FROM (SELECT DISTINCT * FROM {0}) AS x",
        "SELECT * FROM {0} UNION ALL SELECT * FROM {0}",
        "SELECT * FROM {0} UNION ALL SELECT * FROM shapes.p",
        "SELECT * FROM shapes.p UNION ALL SELECT * FROM {0}",
        "SELECT * FROM {0} UNION SELECT * FROM {0}",
        "SELECT * FROM {0} INTERSECT SELECT * FROM shapes.p",
        "SELECT * FROM {0} EXCEPT SELECT * FROM {0} WHERE id = 1",
    ],
)
def test_an_index_does_not_change_what_a_star_compares(shapes, sql):
    assert shapes(sql.format("shapes.d")) == shapes(sql.format("shapes.p"))


def test_a_star_filtered_by_a_search(shapes):
    red, blue = (1, "red", None), (2, "blue", 20)
    either = f"SELECT * FROM shapes.d WHERE {_RED} OR id = 2"
    assert shapes(f"SELECT DISTINCT * FROM shapes.d WHERE {_RED}") == [red]
    assert shapes(f"{either} UNION ALL {either}") == [red, red, blue, blue]
    assert shapes(f"{either} UNION {either}") == [red, blue]
    assert shapes(f"SELECT * FROM shapes.p WHERE id = 2 UNION ALL {either}") == [red, blue, blue]
