"""BM25(column, 'words') over a text index, on the local store: the score, and where it can go."""

import math
import os
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import pytest

import opteryx
from opteryx.compiled.nanobind.vectors import split_words
from opteryx.connectors import register_workspace
from opteryx.connectors.local_store_connector import LocalStoreConnector
from opteryx.exceptions import UnsupportedSyntaxError

_ROWS = {
    1: "red planet",
    2: "a blue planet and another planet, and a third planet",
    3: "Fixed CVE-2026-10039 in 2026",
    4: "authentication-bypass found on the red planet",
    5: "...",
    6: None,
}
_SCORE = "BM25(body, 'red planet')"


@pytest.fixture(scope="module")
def session(tmp_path_factory):
    register_workspace("ws", LocalStoreConnector, store_root=str(tmp_path_factory.mktemp("bm25")))
    session = _session()
    _rows(session, "CREATE TABLE ws.docs (id BIGINT, body VARCHAR, title VARCHAR)")
    _rows(session, "CREATE TEXT INDEX body_words ON ws.docs (body)")
    for i, text in _ROWS.items():  # a file each: the counts are the table's, not a file's
        _rows(session, f"INSERT INTO ws.docs VALUES ({i}, {'NULL' if text is None else repr(text)}, 'x')")
    return session


def _session():
    return opteryx.session(user="alice", access_policies=[{"pattern": "*", "role": "owner"}])


def _rows(session, sql, **options):
    return [tuple(row) for m in session.execute_to_morsels(sql, **options) for row in m]


def _reference(terms, rows=_ROWS):
    """{id: score} by the textbook formula (k1 = 1.2, b = 0.75), as Lucene writes it."""
    words = {i: split_words(t.encode()) for i, t in rows.items() if t is not None}
    average = sum(map(len, words.values())) / len(words)
    scores = {i: None for i in rows}
    for i, row in words.items():
        scores[i] = 0.0
        for term in terms:
            if term.endswith(b"*"):
                times = {j: sum(w.startswith(term[:-1]) for w in other) for j, other in words.items()}
            else:
                times = {j: other.count(term) for j, other in words.items()}
            holding = sum(count > 0 for count in times.values())
            idf = math.log(1 + (len(words) - holding + 0.5) / (holding + 0.5))
            scores[i] += idf * times[i] / (times[i] + 1.2 * (0.25 + 0.75 * len(row) / average))
    return scores


def _same(found, expected):
    assert found.keys() == expected.keys()
    for i, score in expected.items():
        assert found[i] == (None if score is None else pytest.approx(score, rel=1e-12)), i


@pytest.mark.parametrize(
    "query, terms",
    [
        ("red planet", [b"red", b"planet"]),
        ("Planet PLANET", [b"planet"]),
        ("2026", [b"2026"]),
        ("cve-2026-10039", [b"cve-2026-10039"]),
        ("authentication-bypass", [b"authentication-b", b"authentication", b"bypass"]),
        ("zebra", [b"zebra"]),
        ("plan*", [b"plan*"]),
        ("a* red", [b"a*", b"red"]),
        ("cve-*", [b"cve-*"]),
        ("authentication-byp*", [b"authentication-b", b"authentication", b"byp*"]),
        ("...", []),
    ],
)
def test_the_score_is_the_reference_score(session, query, terms):
    _same(dict(_rows(session, f"SELECT id, BM25(body, '{query}') FROM ws.docs")), _reference(terms))


def test_a_filter_does_not_change_the_score(session):
    expected = _reference([b"red", b"planet"])
    found = dict(_rows(session, f"SELECT id, {_SCORE} FROM ws.docs WHERE MATCH (body) AGAINST ('red')"))
    _same(found, {i: expected[i] for i in (1, 4)})


def test_hidden_rows_are_not_counted(session):
    """A reader's row filter applies to the counts as well: a score must not tell of rows
    the reader cannot see."""
    kept = {i: t for i, t in _ROWS.items() if i != 1}
    seen = _rows(
        session,
        f"SELECT id, {_SCORE} FROM ws.docs",
        visibility_filters={"ws.docs": [("id", "NotEq", 1)]},
    )
    _same(dict(seen), _reference([b"red", b"planet"], kept))


@pytest.mark.parametrize(
    "source",
    [
        "(SELECT id, body FROM ws.docs) AS s",
        "(SELECT body, id FROM (SELECT id, title, body FROM ws.docs) AS i) AS s",
        "(SELECT id, body, COUNT(*) OVER () AS n FROM ws.docs) AS s",
        "(SELECT d.id, d.body FROM ws.docs AS d INNER JOIN (SELECT DISTINCT id FROM ws.docs) AS e ON d.id = e.id) AS s",
    ],
)
def test_it_ranks_through_a_select_list(session, source):
    """The counts are the ranked relation's, so what hides rows inside it hides them there."""
    expected = _reference([b"red", b"planet"])
    _same(dict(_rows(session, f"SELECT id, {_SCORE} FROM {source}")), expected)
    kept = {i: t for i, t in _ROWS.items() if i != 1}
    hidden = {"ws.docs": [("id", "NotEq", 1)]}
    seen = _rows(session, f"SELECT id, {_SCORE} FROM {source}", visibility_filters=hidden)
    _same(dict(seen), _reference([b"red", b"planet"], kept))


@pytest.mark.parametrize("over", ["", "PARTITION BY title"])
def test_beside_an_aggregate_window(session, over):
    rows = _rows(session, f"SELECT id, {_SCORE}, COUNT(*) OVER ({over}) FROM ws.docs WHERE id < 5")
    expected = _reference([b"red", b"planet"])
    _same({i: score for i, score, _ in rows}, {i: expected[i] for i in range(1, 5)})
    assert {count for _, _, count in rows} == {4}


def test_two_tables_are_each_scored_by_their_own_counts(session):
    rows = _rows(
        session,
        "SELECT a.id, BM25(a.body, 'red planet') + BM25(b.body, 'blue') FROM ws.docs AS a "
        "INNER JOIN (SELECT * FROM ws.docs WHERE id <> 1) AS b ON a.id = b.id",
    )
    first = _reference([b"red", b"planet"])
    second = _reference([b"blue"], {i: t for i, t in _ROWS.items() if i != 1})
    _same(dict(rows), {i: None if s is None else first[i] + s for i, s in second.items()})


@pytest.mark.parametrize(
    "sql, expected",
    [
        (f"SELECT id FROM ws.docs ORDER BY {_SCORE} DESC LIMIT 3", [(1,), (4,), (2,)]),
        (f"SELECT id, {_SCORE} AS s FROM ws.docs ORDER BY s DESC LIMIT 1", None),
        (f"SELECT id FROM ws.docs WHERE {_SCORE} > 0 AND id < 4 ORDER BY id", [(1,), (2,)]),
        (f"SELECT s.id FROM (SELECT id, {_SCORE} AS r FROM ws.docs) AS s WHERE s.r > 0 ORDER BY s.r DESC", [(1,), (4,), (2,)]),
        (f"SELECT title, COUNT(*) FROM ws.docs WHERE {_SCORE} > 0 GROUP BY title", [("x", 3)]),
        (
            f"SELECT id FROM (SELECT id FROM ws.docs WHERE {_SCORE} > 0 AND id = 1 UNION ALL "
            "SELECT id FROM ws.docs WHERE BM25(body, 'blue') > 0) AS u ORDER BY id",
            [(1,), (2,)],
        ),
        (f"SELECT id, ROW_NUMBER() OVER (ORDER BY {_SCORE} DESC) AS n FROM ws.docs ORDER BY n LIMIT 2", [(1, 1), (4, 2)]),
    ],
)
def test_where_it_can_be_used(session, sql, expected):
    rows = _rows(session, sql)
    if expected is None:
        expected = [(1, pytest.approx(_reference([b"red", b"planet"])[1]))]
    assert rows == expected


def test_select_star_does_not_show_the_counts(session):
    [morsel, *_] = session.execute_to_morsels(f"SELECT * FROM ws.docs ORDER BY {_SCORE} DESC LIMIT 1")
    assert morsel.column_names == [b"id", b"body", b"title"]


@pytest.mark.parametrize(
    "sql, why",
    [
        ("SELECT BM25(title, 'x') FROM ws.docs", "CREATE TEXT INDEX <name> ON <table> \\(title\\)"),
        ("SELECT BM25(body) FROM ws.docs", "takes a column and the words"),
        ("SELECT BM25(body, title) FROM ws.docs", "takes a column and the words"),
        ("SELECT BM25(body, NULL) FROM ws.docs", "takes a column and the words"),
        ("SELECT BM25(body, 'x') FROM ws.docs AS a, ws.docs AS b", "table's alias"),
        ("SELECT a.id FROM ws.docs AS a INNER JOIN ws.docs AS b ON BM25(a.body, 'x') = b.id", "JOIN"),
        (
            "WITH c AS (SELECT id, body FROM ws.docs) SELECT BM25(a.body, 'x') FROM c AS a, c AS b",
            "Compute .* inside it",
        ),
        ("SELECT BM25(body, 'x') FROM (SELECT DISTINCT body FROM ws.docs) AS s", "through .*DISTINCT"),
        ("SELECT id, (SELECT MAX(BM25(body, 'x')) FROM ws.docs) FROM ws.docs", "Compute it in a subquery"),
    ],
)
def test_what_is_refused(session, sql, why):
    with pytest.raises(UnsupportedSyntaxError, match=why):
        _rows(session, sql)


def test_messages_are_given_once(session):
    fresh = _session()
    _rows(fresh, "SELECT BM25(body, 'authentication-bypass') AS s FROM ws.docs WHERE id > 1 ORDER BY s")
    assert len([m for m in fresh.messages if "first 16 characters" in m]) == 1
    _rows(session, "CREATE TABLE ws.old (body VARCHAR)")
    _rows(session, "INSERT INTO ws.old VALUES ('red one')")
    _rows(session, "CREATE TEXT INDEX w ON ws.old (body)")
    _rows(session, "INSERT INTO ws.old VALUES ('red two')")
    fresh = _session()
    assert len(_rows(fresh, "SELECT BM25(body, 'red') FROM ws.old")) == 2
    assert len([m for m in fresh.messages if "`w` text index" in m]) == 1, fresh.messages


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
