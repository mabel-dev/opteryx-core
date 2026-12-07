"""ALTER TABLE ... ADD COLUMN on a catalog dataset is a SCHEMA UPDATE - local disk, no GCS.

Architect ruling 2026-12-07 (docs/ADD_COLUMN_METADATA_ONLY_DESIGN.md): ADD COLUMN with
no DEFAULT writes no data file and no manifest. It publishes a new schema by a snapshot
over the same files. Files written before it lack the column and read it as NULL. Their
manifest rows carry no statistics for the new field id, so pruning keeps those files
and a statistics-served aggregate either declines (COUNT, SUM) or is unaffected by them
(MIN/MAX over all-NULL files). Every answer below must equal the scan's.
"""

import hashlib
import os
import sys

import pytest

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "..", ".."))

_CATALOG_REPO = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..", "..", "..", "opteryx-catalog")
)
if os.path.isdir(_CATALOG_REPO) and _CATALOG_REPO not in sys.path:
    sys.path.insert(1, _CATALOG_REPO)

import opteryx  # noqa: E402
from opteryx.connectors import OpteryxConnector  # noqa: E402

try:
    import opteryx_catalog  # noqa: F401

    _HAVE_CATALOG = True
except ImportError:
    _HAVE_CATALOG = False

pytestmark = pytest.mark.skipif(
    not _HAVE_CATALOG,
    reason=f"opteryx_catalog not importable (expected sibling repo at {_CATALOG_REPO})",
)

from tests.tools.local_catalog import LocalDiskIO  # noqa: E402
from tests.tools.local_catalog import local_catalog_class  # noqa: E402

WORKSPACE = "addws"
TABLE = f"{WORKSPACE}.col.t"
ROWS_PER_FILE = 1_000
FILES = 3
TOTAL = ROWS_PER_FILE * FILES


def _seed(catalog):
    from draken.interop.vector_sequence import vector_from_sequence
    from draken.morsels.morsel import Morsel
    from rugo.parquet import write_parquet

    schema = {"columns": [{"name": "k", "type": "INTEGER"}]}
    ds = catalog.create_dataset("col.t", schema, author="seed")
    paths = []
    for n in range(FILES):
        morsel = Morsel()
        ks = list(range(n * ROWS_PER_FILE, (n + 1) * ROWS_PER_FILE))
        morsel.append_vector("k", vector_from_sequence(ks, dtype="INTEGER"))
        path = os.path.join(ds.metadata.location, "data", f"seed_{n}.parquet")
        with open(path, "wb") as f:
            f.write(write_parquet(morsel, compression="zstd"))
        paths.append(path)
    ds.add_files(paths, author="seed", read_sources=[])


@pytest.fixture
def store(tmp_path):
    from opteryx_catalog.catalog.manifest import clear_parsed_manifest_cache

    import opteryx.connectors as connectors

    clear_parsed_manifest_cache()
    catalog_cls = local_catalog_class(str(tmp_path), LocalDiskIO())
    _seed(catalog_cls(workspace=WORKSPACE))

    saved_default = connectors._default_connector
    saved_prefixes = dict(connectors._storage_prefixes)
    saved_cache = dict(connectors._connector_cache)
    connectors._storage_prefixes.pop(WORKSPACE, None)
    connectors._connector_cache.clear()
    opteryx.set_default_connector(OpteryxConnector, catalog=catalog_cls)
    try:
        yield catalog_cls.store
    finally:
        connectors._default_connector = saved_default
        connectors._storage_prefixes.clear()
        connectors._storage_prefixes.update(saved_prefixes)
        connectors._connector_cache.clear()
        connectors._connector_cache.update(saved_cache)


def _run(sql):
    from opteryx_catalog.catalog.manifest import clear_parsed_manifest_cache

    clear_parsed_manifest_cache()
    return list(opteryx.session(user="tester").execute_to_morsels(sql))


def _rows(sql):
    return [tuple(row) for morsel in _run(sql) for row in morsel]


def _one(sql):
    (row,) = _rows(sql)
    return row


def _checksums(location):
    out = {}
    for directory, _, names in os.walk(os.path.join(location, "data")):
        for name in names:
            with open(os.path.join(directory, name), "rb") as f:
                out[name] = hashlib.sha256(f.read()).hexdigest()
    return out


def test_add_column_writes_no_file_and_publishes_a_schema_snapshot(store):
    ds = store[TABLE]
    before_files = _checksums(ds.metadata.location)
    before_snapshot = ds.snapshot(None)

    _run(f"ALTER TABLE {TABLE} ADD COLUMN x BIGINT")

    ds = store[TABLE]
    head = ds.snapshot(None)
    assert _checksums(ds.metadata.location) == before_files
    assert head.operation_type == "schema"
    assert head.manifest_list == before_snapshot.manifest_list
    assert head.schema_id != before_snapshot.schema_id
    assert [c.name for c in ds.schema().columns] == ["k", "x"]


def test_pre_alter_files_read_the_added_column_as_null(store):
    _run(f"ALTER TABLE {TABLE} ADD COLUMN x BIGINT")

    rows = _rows(f"SELECT k, x FROM {TABLE}")
    assert len(rows) == TOTAL
    assert all(x is None for _, x in rows)
    # A predicate on the absent column: no old file may be pruned for IS NULL, and
    # none of them can match an equality.
    assert _one(f"SELECT COUNT(*) FROM {TABLE} WHERE x = 1") == (0,)
    assert _one(f"SELECT COUNT(*) FROM {TABLE} WHERE x IS NULL") == (TOTAL,)
    assert _one(f"SELECT COUNT(*) FROM {TABLE} WHERE x IS NOT NULL") == (0,)
    assert _one(f"SELECT COUNT(x), MIN(x), MAX(x), COUNT(*) FROM {TABLE}") == (0, None, None, TOTAL)


def test_aggregates_over_old_and_new_files_match_the_scan(store):
    _run(f"ALTER TABLE {TABLE} ADD COLUMN x BIGINT")
    _run(
        f"INSERT INTO {TABLE} SELECT CAST(-1 AS INTEGER) AS k, CAST(5 AS INT64) AS x "
        "FROM $planets WHERE id <= 2"
    )

    assert _one(f"SELECT COUNT(x), MIN(x), MAX(x), SUM(x), COUNT(*) FROM {TABLE}") == (
        2, 5, 5, 10, TOTAL + 2,
    )
    assert _one(f"SELECT COUNT(*) FROM {TABLE} WHERE x = 5") == (2,)
    assert _one(f"SELECT COUNT(*) FROM {TABLE} WHERE x IS NULL") == (TOTAL,)


def test_the_snapshot_before_the_alter_keeps_its_own_schema(store):
    before = store[TABLE].snapshot(None).snapshot_id
    _run(f"ALTER TABLE {TABLE} ADD COLUMN x BIGINT")

    morsel, *_ = _run(f"SELECT * FROM {TABLE} VERSION AS OF {before}")
    assert [n.decode() if type(n) is bytes else n for n in morsel.column_names] == ["k"]


def test_a_second_add_takes_a_fresh_field_id(store):
    _run(f"ALTER TABLE {TABLE} ADD COLUMN x BIGINT")
    _run(f"ALTER TABLE {TABLE} ADD COLUMN y VARCHAR")

    ids = [c.id for c in store[TABLE].schema().columns]
    assert len(set(ids)) == len(ids) == 3
    assert _one(f"SELECT COUNT(x), COUNT(y), COUNT(*) FROM {TABLE}") == (0, 0, TOTAL)


def test_an_added_time_column_reads_null_from_old_files(store):
    _run(f"ALTER TABLE {TABLE} ADD COLUMN t TIME")

    rows = _rows(f"SELECT t FROM {TABLE}")
    assert len(rows) == TOTAL
    assert all(t is None for (t,) in rows)

