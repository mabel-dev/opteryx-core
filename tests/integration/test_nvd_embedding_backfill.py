"""dev/nvd_embedding_backfill.py on the local-disk catalog: fills only what is missing, and
stops when another writer commits while a slice is embedding, with no row there twice."""

import pytest

from dev import nvd_embedding_backfill as backfill
from opteryx.connectors import OpteryxConnector
from opteryx.connectors import connector_factory
from tests.integration.test_embedding_column_catalog import _run
from tests.integration.test_embedding_column_catalog import embedder  # noqa: F401 - fixture
from tests.integration.test_merge_into_local import _HAVE_CATALOG
from tests.integration.test_merge_into_local import WORKSPACE
from tests.integration.test_merge_into_local import merge_env  # noqa: F401 - fixture

pytestmark = pytest.mark.skipif(not _HAVE_CATALOG, reason="opteryx_catalog not importable")

TABLE = f"{WORKSPACE}.col.nvd"


def _values(ids):
    return ", ".join(f"('CVE-2024-{i:04d}', 'flaw number {i}')" for i in ids)


def _head():
    from opteryx_catalog.catalog.manifest import clear_parsed_manifest_cache

    clear_parsed_manifest_cache()
    catalog = connector_factory(TABLE, telemetry=None)._get_catalog(WORKSPACE)
    snapshot = catalog.load_dataset("col.nvd").snapshot(None)
    return snapshot.snapshot_id, snapshot.parent_snapshot_id


@pytest.fixture
def table(merge_env, embedder):  # noqa: F811
    """50 rows written before the index (no vector), 10 after it."""
    _run(f"CREATE TABLE {TABLE} (cve_id VARCHAR, description VARCHAR)")
    _run(f"INSERT INTO {TABLE} VALUES {_values(range(50))}")
    _run(f"CREATE EMBEDDING INDEX description_embedding ON {TABLE} (description)")
    _run(f"INSERT INTO {TABLE} VALUES {_values(range(50, 60))}")
    return TABLE


def test_fills_only_the_missing_rows(table):
    assert backfill.counts(table) == (60, 60, 10)
    slices = backfill.plan_slices(table, 20)
    assert [n for _, _, n in slices] == [20, 20, 10]
    assert slices[0][:2] == ("CVE-2024-0030", "CVE-2024-0049")  # newest first

    backfill.run(table, slices, "tester", _head, lambda: None)

    assert backfill.counts(table) == (60, 60, 60)
    assert backfill.plan_slices(table, 20) == []
    assert sorted(backfill.rows(f"SELECT cve_id, description FROM {table}")) == [
        (f"CVE-2024-{i:04d}", f"flaw number {i}") for i in range(60)
    ]


def test_stops_when_another_writer_lands_mid_slice(table, monkeypatch):
    commit = OpteryxConnector.merge_commit

    def rival_commits_first(self, *args, **kwargs):
        monkeypatch.setattr(OpteryxConnector, "merge_commit", commit)
        _run(f"UPDATE {table} SET description = 'rival' WHERE cve_id = 'CVE-2024-0049'")
        return commit(self, *args, **kwargs)

    slices = backfill.plan_slices(table, 20)
    monkeypatch.setattr(OpteryxConnector, "merge_commit", rival_commits_first)
    with pytest.raises(SystemExit, match="STOPPED after CVE-2024-0030"):
        backfill.run(table, slices, "tester", _head, lambda: None)
    # The slice was refused and run again: 19 rows, as the rival's UPDATE filled the twentieth.
    assert backfill.counts(table) == (60, 60, 30)
