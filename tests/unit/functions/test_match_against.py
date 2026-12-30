"""Tests for `MATCH (column) AGAINST (string)` and COSINE over an embedding index.

MATCH searches a column's embedding index (RAG design D-10): the binder puts the index
column in place of the text column, and `draken__match_against_index`
(draken/ops/kernels/function_vector_distance.cpp) reads the stored vectors and embeds only
the query::

    COSINE_SIMILARITY(column, string) >= @@match_threshold

COSINE_SIMILARITY / COSINE_DISTANCE over an indexed column read the index the same way, so
MATCH and COSINE_SIMILARITY run the same cosine body and cannot drift apart
(`test_match_agrees_with_cosine_similarity`). A column without an index is refused by MATCH;
COSINE over it still embeds both texts.

The tables are on the local store with a test embedding capability: the core static-hash
kernel under a non-core identity (an index cannot pin the core identity). Its scores are
lexical and bimodal - against 'Earth' over the planets: Earth 1.0, Mars 0.043, the rest
<= 0.018 - so at the 0.5 default MATCH is a case-insensitive exact match. What is under
test is the plumbing and the relationship to the threshold, not the vectors' meaning.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import opteryx
from draken.ops.kernels._kernel_registry import lookup_kernel
from opteryx.connectors import register_workspace
from opteryx.connectors.local_store_connector import LocalStoreConnector
from opteryx.exceptions import IncompatibleTypesError
from opteryx.exceptions import MissingDependencyError
from opteryx.exceptions import UnsupportedSyntaxError
from opteryx.types.vectors.embedding_capability import CORE_EMBEDDING_IDENTITY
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


@pytest.fixture(scope="module")
def store(tmp_path_factory):
    """Local-store tables with an embedding index on `name`."""
    root = tmp_path_factory.mktemp("match")
    _install(_TEST_IDENTITY)
    register_workspace("ws", LocalStoreConnector, store_root=str(root))
    session = _session()
    for sql in (
        # Data first, index after: its file holds no vectors (the §6.3 error case).
        "CREATE TABLE ws.planets AS SELECT id, name FROM $planets",
        "CREATE EMBEDDING INDEX name_embedding ON ws.planets (name)",
        # Index first, data after: every file carries vectors.
        "CREATE TABLE ws.planets_v (id BIGINT, name VARCHAR)",
        "CREATE EMBEDDING INDEX name_embedding ON ws.planets_v (name)",
        "INSERT INTO ws.planets_v (id, name) SELECT id, name FROM $planets",
        "CREATE TABLE ws.astronauts_v (name VARCHAR)",
        "CREATE EMBEDDING INDEX name_embedding ON ws.astronauts_v (name)",
        "INSERT INTO ws.astronauts_v (name) SELECT name FROM testdata.astronauts",
    ):
        for _ in session.execute_to_morsels(sql):
            pass
    yield root
    _install(CORE_EMBEDDING_IDENTITY)


def _session():
    return opteryx.session(user="alice", access_policies=_OWNER_POLICY)


def _rows(sql):
    out = []
    for morsel in _session().execute_to_morsels(sql):
        for row in morsel:
            out.append(tuple(row))
    return out


def _threshold():
    """The live default threshold: MATCH is defined RELATIVE to it, so never hardcode it."""
    from opteryx.variables import SystemVariables

    return SystemVariables["match_threshold"]


def test_match_runs_over_an_indexed_column(store):
    rows = _rows("SELECT name FROM ws.planets_v WHERE MATCH (name) AGAINST ('Earth')")
    assert [r[0] for r in rows] == ["Earth"], rows


def test_match_is_case_insensitive_under_the_lexical_embedder(store):
    rows = _rows("SELECT name FROM ws.planets_v WHERE MATCH (name) AGAINST ('earth')")
    assert [r[0] for r in rows] == ["Earth"], rows


@pytest.mark.parametrize(
    "where",
    [
        "id <> 3 AND MATCH (name) AGAINST ('Earth')",
        "MATCH (name) AGAINST ('Earth') AND id <> 3",
        "id = 3 OR MATCH (name) AGAINST ('Earth')",
    ],
)
def test_match_beside_another_predicate_reads_the_index_for_the_rows_it_guards(store, where):
    """AND/OR evaluate MATCH lazily, on a narrowed view of the index column."""
    rows = _rows(f"SET match_threshold = 0.04; SELECT name FROM ws.planets_v WHERE {where}")
    expected = {"Mars"} if "<>" in where else {"Earth", "Mars"}
    assert set(r[0] for r in rows) == expected, rows


def test_match_returns_no_rows_when_nothing_clears_the_threshold(store):
    assert _rows("SELECT name FROM ws.planets_v WHERE MATCH (name) AGAINST ('Vulcan')") == []


def test_match_is_a_boolean_expression_not_only_a_predicate(store):
    rows = _rows("SELECT name, MATCH (name) AGAINST ('Earth') AS m FROM ws.planets_v")
    matched = {name: m for name, m in rows}
    assert matched["Earth"] is True
    assert matched["Mars"] is False
    assert len(matched) == 9


def test_match_agrees_with_cosine_similarity(store):
    """MATCH must BE `COSINE_SIMILARITY >= threshold`, both over the index."""
    threshold = _threshold()
    rows = _rows(
        """
        SELECT MATCH (name) AGAINST ('Earth')   AS matched,
               COSINE_SIMILARITY(name, 'Earth') AS score
          FROM ws.planets_v
        """
    )
    assert len(rows) == 9
    for matched, score in rows:
        assert matched == (score >= threshold), (matched, score, threshold)


def test_cosine_over_the_index_matches_cosine_over_the_text(store):
    """Reading the stored vectors answers what embedding the text at query time would."""
    indexed = dict(_rows("SELECT name, COSINE_SIMILARITY(name, 'Earth') FROM ws.planets_v"))
    text = dict(_rows("SELECT name, COSINE_SIMILARITY(name, 'Earth') FROM $planets"))
    assert indexed.keys() == text.keys()
    for name, score in text.items():
        assert indexed[name] == pytest.approx(score, abs=1e-3), name


def test_cosine_distance_ranks_over_the_index(store):
    rows = _rows(
        "SELECT name FROM ws.planets_v ORDER BY COSINE_DISTANCE(name, 'Earth') ASC LIMIT 1"
    )
    assert rows == [("Earth",)], rows


def test_match_honours_the_match_threshold_variable(store):
    high = _rows(
        "SET match_threshold = 0.9;"
        "SELECT name FROM ws.planets_v WHERE MATCH (name) AGAINST ('Earth')"
    )
    assert [r[0] for r in high] == ["Earth"]
    # Below Mars' 0.043 lexical score against 'Earth', so Mars joins the result.
    low = _rows(
        "SET match_threshold = 0.04;"
        "SELECT name FROM ws.planets_v WHERE MATCH (name) AGAINST ('Earth')"
    )
    assert set(r[0] for r in low) == {"Earth", "Mars"}, low


def test_match_threshold_defaults():
    from opteryx.variables import SystemVariables

    assert SystemVariables["match_threshold"] == 0.5


def test_match_threshold_rejects_a_non_float():
    with pytest.raises(Exception):
        _rows("SET match_threshold = 1; SELECT 1")


def test_zero_magnitude_query_does_not_match(store):
    """Empty text embeds to a zero vector -> NaN similarity, which never matches."""
    assert _rows("SELECT name FROM ws.planets_v WHERE MATCH (name) AGAINST ('')") == []


def test_match_over_a_larger_string_column(store):
    rows = _rows(
        "SELECT name FROM ws.astronauts_v WHERE MATCH (name) AGAINST ('Neil A. Armstrong')"
    )
    assert [r[0] for r in rows] == ["Neil A. Armstrong"], rows


def test_match_agrees_with_cosine_similarity_over_a_larger_column(store):
    threshold = _threshold()
    rows = _rows(
        """
        SELECT MATCH (name) AGAINST ('Neil A. Armstrong')   AS matched,
               COSINE_SIMILARITY(name, 'Neil A. Armstrong') AS score
          FROM ws.astronauts_v
        """
    )
    assert len(rows) == 357
    seen_match = seen_miss = False
    for matched, score in rows:
        assert matched == (score >= threshold), (matched, score, threshold)
        seen_match |= matched
        seen_miss |= not matched
    assert seen_match and seen_miss


def test_match_over_a_qualified_column(store):
    rows = _rows("SELECT p.name FROM ws.planets_v AS p WHERE MATCH (p.name) AGAINST ('Earth')")
    assert [r[0] for r in rows] == ["Earth"], rows


def test_match_qualifier_disambiguates_a_join(store):
    """Both sides have `name` and an index on it; the qualifier picks which one is read."""
    join = (
        "SELECT p.name, q.name FROM ws.planets_v AS p "
        "INNER JOIN ws.planets_v AS q ON q.id = p.id + 1"
    )
    assert _rows(f"{join} WHERE MATCH (p.name) AGAINST ('Earth')") == [("Earth", "Mars")]
    assert _rows(f"{join} WHERE MATCH (q.name) AGAINST ('Earth')") == [("Venus", "Earth")]


def test_match_without_an_index_is_refused():
    with pytest.raises(UnsupportedSyntaxError, match="CREATE EMBEDDING INDEX"):
        _rows("SELECT name FROM $planets WHERE MATCH (name) AGAINST ('Earth')")


def test_match_on_an_unindexed_column_of_an_indexed_table_is_refused(store):
    with pytest.raises(UnsupportedSyntaxError, match="search index on `id`"):
        _rows("SELECT name FROM ws.planets_v WHERE MATCH (id) AGAINST ('Earth')")


def test_cosine_over_text_without_an_index_still_embeds_both_sides():
    rows = _rows("SELECT name FROM $planets ORDER BY COSINE_DISTANCE(name, 'Earth') LIMIT 1")
    assert rows == [("Earth",)], rows


def test_cosine_against_a_non_string_column_is_refused():
    with pytest.raises(IncompatibleTypesError):
        _rows("SELECT COSINE_SIMILARITY(id, 'Earth') FROM $planets")


def test_another_installed_embedder_is_refused(store):
    """The query must be embedded by the embedder that made the index."""
    _install("other-hash:256")
    try:
        with pytest.raises(MissingDependencyError, match="test-hash:256"):
            _rows("SELECT name FROM ws.planets_v WHERE MATCH (name) AGAINST ('Earth')")
    finally:
        _install(_TEST_IDENTITY)


def test_binding_a_search_needs_no_embedder(store):
    """Only the process that runs a search embeds, so binding (jobs' check) passes under
    another embedder; the refusal comes when the scan is compiled."""
    _install("other-hash:256")
    try:
        result = _session().check(
            "SELECT name FROM ws.planets_v WHERE MATCH (name) AGAINST ('Earth')"
        )
        assert result.ok, result.error
    finally:
        _install(_TEST_IDENTITY)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT name FROM ws.planets WHERE MATCH (name) AGAINST ('Earth')",
        "SELECT name FROM ws.planets ORDER BY COSINE_DISTANCE(name, 'Earth') LIMIT 1",
        "SELECT COSINE_SIMILARITY(name, 'Earth') FROM ws.planets",
    ],
)
def test_a_file_written_before_the_index_warns_it_does_not_fail(store, sql):
    """ws.planets got its index after its first file was written: the search runs, the
    file's rows read as NULL (never match, rank last), and the reader is told results may
    be incomplete - without the file's path, which is the engine's business, not theirs."""
    session = _session()
    for morsel in session.execute_to_morsels(sql):
        list(morsel)
    warnings = [m for m in session.messages if "embedding index" in m]
    assert len(warnings) == 1, session.messages
    assert "results may be incomplete" in warnings[0]
    assert ".parquet" not in warnings[0] and "gs://" not in warnings[0]


def test_selecting_the_index_of_a_file_written_before_it_reads_null(store):
    """Only a search is refused: naming the index column reads the file's rows as NULL."""
    rows = _rows("SELECT name_embedding FROM ws.planets")
    assert len(rows) == 9 and all(r[0] is None for r in rows)


def test_multi_column_match_is_refused_not_silently_dropped():
    with pytest.raises(UnsupportedSyntaxError):
        _rows("SELECT name FROM $planets WHERE MATCH (name, id) AGAINST ('Earth')")


@pytest.mark.parametrize("modifier", ["IN BOOLEAN MODE", "IN NATURAL LANGUAGE MODE"])
def test_search_modifiers_are_refused_not_silently_dropped(store, modifier):
    """They choose how a TEXT index is searched (tests/storage/test_text_index_match.py)."""
    with pytest.raises(UnsupportedSyntaxError, match=f"`{modifier}` needs a text index"):
        _rows(f"SELECT name FROM ws.planets_v WHERE MATCH (name) AGAINST ('Earth' {modifier})")


def test_internal_name_is_not_callable_directly():
    with pytest.raises(UnsupportedSyntaxError):
        _rows("SELECT _MATCH_AGAINST(name, 'Earth') FROM $planets")


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
