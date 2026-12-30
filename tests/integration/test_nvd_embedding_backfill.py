"""dev/nvd_embedding_backfill.py on the local-disk catalog: fills only what is missing, runs
a slice again when a compaction lands while it is embedding, and stops when another writer does."""

import pytest

from dev import nvd_embedding_backfill as backfill
from opteryx.connectors import OpteryxConnector
from opteryx.connectors import connector_factory
from opteryx.exceptions import ConcurrentModificationError
from tests.integration.test_embedding_column_catalog import _run
from tests.integration.test_embedding_column_catalog import embedder  # noqa: F401 - fixture
from tests.integration.test_merge_into_local import _HAVE_CATALOG
from tests.integration.test_merge_into_local import WORKSPACE
from tests.integration.test_merge_into_local import merge_env  # noqa: F401 - fixture

pytestmark = pytest.mark.skipif(not _HAVE_CATALOG, reason="opteryx_catalog not importable")

TABLE = f"{WORKSPACE}.col.nvd"


def _values(ids):
    return ", ".join(f"('CVE-2024-{i:04d}', 'flaw number {i}')" for i in ids)


def _load():
    from opteryx_catalog.catalog.manifest import clear_parsed_manifest_cache

    clear_parsed_manifest_cache()
    catalog = connector_factory(TABLE, telemetry=None)._get_catalog(WORKSPACE)
    return catalog.load_dataset("col.nvd")


@pytest.fixture
def table(merge_env, embedder):  # noqa: F811
    """50 rows written before the index (no vector), 10 after it."""
    _run(f"CREATE TABLE {TABLE} (cve_id VARCHAR, description VARCHAR)")
    _run(f"INSERT INTO {TABLE} VALUES {_values(range(50))}")
    _run(f"CREATE EMBEDDING INDEX description_embedding ON {TABLE} (description)")
    _run(f"INSERT INTO {TABLE} VALUES {_values(range(50, 60))}")
    return TABLE


def _slices(table):
    """20 rows, 20 rows, 10 rows: each description is 14 or 15 characters."""
    return backfill.plan_slices(table, 20 * len("flaw number 49"))


def _before_the_next_commit(monkeypatch, action):
    commit = OpteryxConnector.merge_commit
    actions = [action]

    def act_first(self, *args, **kwargs):
        if actions:
            actions.pop()()
        return commit(self, *args, **kwargs)

    monkeypatch.setattr(OpteryxConnector, "merge_commit", act_first)


def test_slices_hold_equal_text_newest_first(merge_env, embedder):  # noqa: F811
    lengths = {"CVE-4": 100, "CVE-3": 30, "CVE-2": 30, "CVE-1": 30, "CVE-0": 10}
    values = ", ".join(f"('{cve}', '{'x' * n}')" for cve, n in lengths.items())
    _run(f"CREATE TABLE {TABLE} (cve_id VARCHAR, description VARCHAR)")
    _run(f"INSERT INTO {TABLE} VALUES {values}")
    _run(f"CREATE EMBEDDING INDEX description_embedding ON {TABLE} (description)")
    assert backfill.plan_slices(TABLE, 90) == [
        ("CVE-4", "CVE-4", 1),
        ("CVE-1", "CVE-3", 3),
        ("CVE-0", "CVE-0", 1),
    ]
    assert backfill.plan_slices(TABLE, 90, 2) == [("CVE-4", "CVE-4", 1), ("CVE-3", "CVE-3", 1)]


def test_fills_only_the_missing_rows(table):
    assert backfill.counts(table) == (60, 60, 10)
    slices = _slices(table)
    assert [n for _, _, n in slices][:2] == [20, 20]

    backfill.run(table, slices, "tester", _load, lambda: None)

    assert backfill.counts(table) == (60, 60, 60)
    assert _slices(table) == []
    assert sorted(backfill.rows(f"SELECT cve_id, description FROM {table}")) == [
        (f"CVE-2024-{i:04d}", f"flaw number {i}") for i in range(60)
    ]


def test_runs_a_slice_again_after_a_compaction(table, monkeypatch, capsys):
    _before_the_next_commit(monkeypatch, lambda: _run(f"OPTIMIZE TABLE {table}"))
    backfill.run(table, _slices(table), "tester", _load, lambda: None)
    assert capsys.readouterr().out.count("lost to") == 1
    assert backfill.counts(table) == (60, 60, 60)


def test_released_catalog_refusal_is_retried_only_after_a_compaction(table, monkeypatch, capsys):
    def refuse():
        raise ValueError("merge_commit: file(s) not in the current manifest")

    def compact_then_refuse():
        _run(f"OPTIMIZE TABLE {table}")
        refuse()

    _before_the_next_commit(monkeypatch, refuse)
    with pytest.raises(ValueError, match="not in the current manifest"):
        backfill.run(table, _slices(table), "tester", _load, lambda: None)
    assert backfill.counts(table) == (60, 60, 10)

    _before_the_next_commit(monkeypatch, compact_then_refuse)
    backfill.run(table, _slices(table), "tester", _load, lambda: None)
    assert capsys.readouterr().out.count("lost to") == 1
    assert backfill.counts(table) == (60, 60, 60)


def _rival_before_the_first_fill(monkeypatch, sql):
    """The rival commits before the slice's scan, so only the runner's own check sees it."""
    fill = backfill.fill_slice

    def rival_first(*args):
        monkeypatch.setattr(backfill, "fill_slice", fill)
        _run(sql)
        return fill(*args)

    monkeypatch.setattr(backfill, "fill_slice", rival_first)


def test_runs_a_slice_again_after_a_late_merge(table, monkeypatch, capsys):
    _rival_before_the_first_fill(
        monkeypatch,
        f"MERGE INTO {table} AS t USING (SELECT 'CVE-2024-0049' AS cve_id, 'merged' AS d) AS s "
        "ON t.cve_id = s.cve_id WHEN MATCHED THEN UPDATE SET description = s.d",
    )
    backfill.run(table, _slices(table), "tester", _load, lambda: None)
    assert capsys.readouterr().out.count("lost to {'merge'}") == 1
    assert backfill.counts(table) == (60, 60, 60)


def test_stops_when_another_writer_lands_mid_slice(table, monkeypatch):
    _rival_before_the_first_fill(
        monkeypatch, f"UPDATE {table} SET description = 'rival' WHERE cve_id = 'CVE-2024-0049'"
    )
    with pytest.raises(ConcurrentModificationError):
        backfill.run(table, _slices(table), "tester", _load, lambda: None)
    assert backfill.counts(table) == (60, 60, 11)  # only the rival's row was filled


@pytest.mark.parametrize("minute, waits", [(0, 12), (9, 3), (12, 0), (54, 0), (55, 17), (59, 13)])
def test_slices_start_clear_of_the_hourly_merge(minute, waits):
    slept = []
    backfill.wait_for_the_merge(now=lambda: 7200 + minute * 60, sleep=slept.append)
    assert sum(slept) == pytest.approx(waits * 60)
