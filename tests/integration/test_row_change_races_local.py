"""UPDATE, MERGE and DELETE on the local-disk catalog when another writer commits between the
statement's scan and its commit: refused if that commit may have changed rows, else kept."""

import os

import pytest

import opteryx
from opteryx.connectors import OpteryxConnector
from opteryx.exceptions import ConcurrentModificationError
from tests.integration.test_merge_into_local import _HAVE_CATALOG
from tests.integration.test_merge_into_local import WORKSPACE
from tests.integration.test_merge_into_local import merge_env  # noqa: F401 - fixture

pytestmark = pytest.mark.skipif(not _HAVE_CATALOG, reason="opteryx_catalog not importable")

TABLE = f"{WORKSPACE}.col.race"
UPDATE = f"UPDATE {TABLE} SET v = 'mine' WHERE k = 1"
DELETE = f"DELETE FROM {TABLE} WHERE k = 1"
MERGE = (
    f"MERGE INTO {TABLE} AS t USING (SELECT * FROM (VALUES (1, 'mine'), (9, 'mine')) AS x(k, v)) "
    "AS s ON t.k = s.k WHEN MATCHED THEN UPDATE SET v = s.v "
    "WHEN NOT MATCHED THEN INSERT (k, v) VALUES (s.k, s.v)"
)
MERGE_NEW_ROW = MERGE.replace("(1, 'mine'), ", "")


def _run(sql):
    from opteryx_catalog.catalog.manifest import clear_parsed_manifest_cache

    clear_parsed_manifest_cache()
    session = opteryx.session(user="tester")
    return [tuple(row) for morsel in session.execute_to_morsels(sql) for row in morsel]


def _rows():
    return sorted(_run(f"SELECT k, v FROM {TABLE}"))


@pytest.fixture
def race(merge_env, monkeypatch):  # noqa: F811
    """`race(statement, rival)` runs `statement`, with `rival` committing just before it does;
    `race.after_rival` is then the (head snapshot, data files) the rival left."""
    _run(f"CREATE TABLE {TABLE} (k BIGINT, v VARCHAR)")
    _run(f"INSERT INTO {TABLE} VALUES (1, 'a'), (2, 'b')")
    commit = OpteryxConnector.merge_commit

    class Race:
        after_rival = None

        def state(self):
            from opteryx.connectors import connector_factory

            catalog = connector_factory(TABLE, telemetry=None)._get_catalog(WORKSPACE)
            loaded = catalog.load_dataset("col.race")
            data = os.path.join(loaded.metadata.location, "data")
            return loaded.metadata.current_snapshot_id, sorted(os.listdir(data))

        def __call__(self, statement, rival):
            def rival_commits_first(connector, relation_name, rows, *args, **kwargs):
                monkeypatch.setattr(OpteryxConnector, "merge_commit", commit)
                ours = {os.path.basename(path) for path in rows.file_paths()}
                _run(rival)
                head, files = self.state()
                self.after_rival = head, [name for name in files if name not in ours]
                return commit(connector, relation_name, rows, *args, **kwargs)

            monkeypatch.setattr(OpteryxConnector, "merge_commit", rival_commits_first)
            _run(statement)

    return Race()


@pytest.mark.parametrize(
    "rival, left",
    [
        (f"UPDATE {TABLE} SET v = 'rival' WHERE k = 1", [(1, "rival"), (2, "b")]),
        (f"UPDATE {TABLE} SET v = 'rival' WHERE k = 2", [(1, "a"), (2, "rival")]),
        (f"DELETE FROM {TABLE} WHERE k = 1", [(2, "b")]),
        (MERGE_NEW_ROW, [(1, "a"), (2, "b"), (9, "mine")]),
        (f"TRUNCATE TABLE {TABLE}", []),
    ],
    ids=["update-same-row", "update-other-row", "delete", "merge-insert", "truncate"],
)
@pytest.mark.parametrize(
    "statement", [UPDATE, DELETE, MERGE, MERGE_NEW_ROW], ids=["update", "delete", "merge", "merge-insert"]
)
def test_a_rival_that_changes_rows_refuses_the_statement(race, statement, rival, left):
    with pytest.raises(ConcurrentModificationError, match="Another writer committed"):
        race(statement, rival)
    assert race.state() == race.after_rival  # no commit, and none of its files left behind
    assert _rows() == left


@pytest.mark.parametrize(
    "statement, left",
    [
        (UPDATE, [(1, "mine"), (2, "b"), (7, "rival")]),
        (DELETE, [(2, "b"), (7, "rival")]),
        (MERGE, [(1, "mine"), (2, "b"), (7, "rival"), (9, "mine")]),
    ],
    ids=["update", "delete", "merge"],
)
def test_a_rival_that_only_adds_rows_does_not(race, statement, left):
    race(statement, f"INSERT INTO {TABLE} VALUES (7, 'rival')")
    assert _rows() == left


def test_a_refused_statement_succeeds_when_run_again(race):
    with pytest.raises(ConcurrentModificationError):
        race(MERGE, MERGE)
    _run(MERGE)
    assert _rows() == [(1, "mine"), (2, "b"), (9, "mine")]
