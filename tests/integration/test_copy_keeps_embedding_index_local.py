"""CREATE TABLE ... AS SELECT of an indexed table, through the production catalog stack:
the new dataset has the embedding index, pinned to the embedder that made its vectors,
and the vectors (docs/RAG_EMBEDDING_COLUMN_DESIGN.md §5.2)."""

import pytest

import opteryx
from draken.morsels.morsel import Morsel
from draken.ops.kernels._kernel_registry import lookup_kernel
from opteryx.compiled.vector_ops import vector_ops
from opteryx.connectors import OpteryxConnector
from opteryx.connectors import register_workspace
from opteryx.types.vectors.embedding_capability import CORE_EMBEDDING_IDENTITY
from opteryx.types.vectors.embedding_capability import register_embedding_capability
from tests.tools.local_catalog import local_catalog_class

pytest.importorskip("opteryx_catalog")

_IDENTITY = "test-hash:256"


def _install(identity):
    register_embedding_capability(
        "test" if identity == _IDENTITY else "static-hash",
        256,
        lookup_kernel("draken_embed")[0],
        identity,
        query_kernel_ptr=lookup_kernel("draken_embed_query")[0],
    )


@pytest.fixture
def run(tmp_path):
    _install(_IDENTITY)
    register_workspace("cat", OpteryxConnector, catalog=local_catalog_class(str(tmp_path)))
    session = opteryx.session(user="alice", access_policies=[{"pattern": "*", "role": "owner"}])

    def rows(sql):
        morsel = Morsel.combine(list(session.execute_to_morsels(sql)))
        return list(zip(*(morsel.column(n).to_pylist() for n in morsel.column_names)))

    yield rows
    _install(CORE_EMBEDDING_IDENTITY)


def test_a_copy_has_the_index_and_the_vectors(run, monkeypatch):
    run("CREATE TABLE cat.c.docs (id BIGINT, body VARCHAR)")
    run("CREATE EMBEDDING INDEX vec ON cat.c.docs (body)")
    run("INSERT INTO cat.c.docs VALUES (1, 'alpha'), (2, 'beta'), (3, NULL)")
    made = []

    class Recorded(vector_ops.EmbeddingFill):
        def __init__(self, *_):
            made.append(self)

    monkeypatch.setattr(vector_ops, "EmbeddingFill", Recorded)
    run("CREATE TABLE cat.c.copy AS SELECT * FROM cat.c.docs")
    assert [(f.carried, f.embedded) for f in made] == [(2, 0)]
    vectors = "SELECT id, vec FROM cat.c.{} ORDER BY id"
    assert run(vectors.format("copy")) == run(vectors.format("docs"))
    run("INSERT INTO cat.c.copy VALUES (4, 'gamma')")
    assert (4,) in run("SELECT id FROM cat.c.copy WHERE MATCH (body) AGAINST ('gamma')")
    run("DROP EMBEDDING INDEX vec ON cat.c.copy")
    assert run("SELECT * FROM cat.c.copy WHERE id = 1") == [(1, "alpha")]
