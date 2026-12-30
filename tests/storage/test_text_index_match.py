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
    ],
)
def test_rows_found(session, against, ids):
    assert _found(session, against) == ids


@pytest.mark.parametrize(
    "against, message",
    [
        ("'\"red planet\"' IN BOOLEAN MODE", "does not support phrases"),
        ("'plan*' IN BOOLEAN MODE", "does not support phrases"),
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
