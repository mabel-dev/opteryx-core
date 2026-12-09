"""OPTIMIZE over input files each already sorted on the clustering key MERGES them
instead of sorting them (docs/COMPACTION_SORTED_MERGE_DESIGN.md) — local disk, no GCS.

The seed files interleave over the whole key range (file n holds k = n, n+3, ...,
with each key twice), so the merge must interleave all of them row by row and keep
ties together. A file whose footer CLAIMS sorting but is not sorted fails the
statement and commits nothing (D-2: no fallback to the sort).
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "..", ".."))

from tests.integration.test_optimize_local import _HAVE_CATALOG  # noqa: E402
from tests.integration.test_optimize_local import _CATALOG_REPO  # noqa: E402

import opteryx  # noqa: E402
from opteryx.connectors import OpteryxConnector  # noqa: E402

pytestmark = pytest.mark.skipif(
    not _HAVE_CATALOG,
    reason=f"opteryx_catalog not importable (expected sibling repo at {_CATALOG_REPO})",
)

WORKSPACE = "smws"
TARGET = f"{WORKSPACE}.col.tgt"
SEED_FILES = 3
KEYS_PER_FILE = 50_000   # each twice: 100,000 rows a file, two row groups of 65,536


def _seed_keys(n):
    """File n's keys, ascending: every third key from n, each twice."""
    return [k for k in range(n, SEED_FILES * KEYS_PER_FILE, SEED_FILES) for _ in (0, 1)]


def _build_dataset(location, identifier, disk_io, keys_per_file, unclaimed):
    from draken.interop.vector_sequence import vector_from_sequence
    from draken.morsels.morsel import Morsel
    from rugo.parquet import write_parquet

    from opteryx_catalog.catalog.dataset import SimpleDataset
    from opteryx_catalog.catalog.manifest import build_parquet_manifest_entry_from_bytes
    from opteryx_catalog.catalog.metadata import DatasetMetadata
    from opteryx_catalog.catalog.metadata import Snapshot

    from tests.tools.local_catalog import local_catalog_class

    os.makedirs(f"{location}/data", exist_ok=True)
    os.makedirs(f"{location}/metadata", exist_ok=True)
    entries = []
    for n, keys in enumerate(keys_per_file):
        morsel = Morsel()
        morsel.append_vector("k", vector_from_sequence(keys, dtype="INTEGER"))
        morsel.append_vector("v", vector_from_sequence([f"v{k}" for k in keys], dtype="VARCHAR"))
        # The claim is written whether or not it is true: rugo never verifies it.
        data = write_parquet(morsel, compression="zstd",
                             sorted_by=None if n in unclaimed else "k")
        path = f"{location}/data/seed_{n}.parquet"
        with open(path, "wb") as f:
            f.write(data)
        entries.append(
            build_parquet_manifest_entry_from_bytes(
                data, path, len(data), field_id_by_name={"k": 1, "v": 2}
            ).to_dict()
        )
    writer_catalog = local_catalog_class(location, disk_io)(workspace=WORKSPACE)
    snapshot_id = 1000
    manifest_path = writer_catalog.write_parquet_manifest(snapshot_id, entries, location)
    meta = DatasetMetadata(
        dataset_identifier=identifier,
        location=location,
        schema=None,
        properties={},
        schemas=[{"schema_id": "s1", "columns": [
            {"id": 1, "name": "k", "type": "INTEGER"},
            {"id": 2, "name": "v", "type": "VARCHAR"},
        ]}],
        current_schema_id="s1",
    )
    meta.snapshots.append(Snapshot(
        snapshot_id=snapshot_id, timestamp_ms=snapshot_id, author="seed", sequence_number=1,
        user_created=True, operation_type="append", manifest_list=manifest_path, schema_id="s1",
    ))
    meta.current_snapshot_id = snapshot_id
    meta.sort_orders = ["k"]
    ds = SimpleDataset(identifier=identifier, _metadata=meta)
    ds.io = disk_io
    ds.catalog = writer_catalog
    return ds


@pytest.fixture
def make_env(tmp_path):
    from opteryx_catalog.catalog.manifest import clear_parsed_manifest_cache

    import opteryx.connectors as connectors
    from tests.tools.local_catalog import LocalDiskIO
    from tests.tools.local_catalog import local_catalog_class

    saved_default = connectors._default_connector
    saved_prefixes = dict(connectors._storage_prefixes)
    saved_cache = dict(connectors._connector_cache)

    def make(keys_per_file, unclaimed=()):
        clear_parsed_manifest_cache()
        disk_io = LocalDiskIO()
        target = _build_dataset(str(tmp_path / "tgt"), "col.tgt", disk_io, keys_per_file,
                                set(unclaimed))
        catalog = local_catalog_class(str(tmp_path), disk_io)
        catalog.store[f"{WORKSPACE}.col.tgt"] = target
        connectors._storage_prefixes.pop(WORKSPACE, None)
        connectors._connector_cache.clear()
        opteryx.set_default_connector(OpteryxConnector, catalog=catalog)
        return target

    try:
        yield make
    finally:
        connectors._default_connector = saved_default
        connectors._storage_prefixes.clear()
        connectors._storage_prefixes.update(saved_prefixes)
        connectors._connector_cache.clear()
        connectors._connector_cache.update(saved_cache)


def _rows(sql):
    from opteryx_catalog.catalog.manifest import clear_parsed_manifest_cache

    clear_parsed_manifest_cache()
    out = []
    for morsel in opteryx.session(user="tester").execute_to_morsels(sql):
        out.extend(zip(*[list(morsel.column(name)) for name in morsel.column_names]))
    return out


def _explain_optimize():
    return "\n".join(str(row) for row in _rows(f"EXPLAIN OPTIMIZE TABLE {TARGET} FINAL"))


def test_optimize_merges_files_each_sorted_on_the_key(make_env):
    target = make_env([_seed_keys(n) for n in range(SEED_FILES)])
    plan = _explain_optimize()
    assert "Sorted Merge" in plan, plan

    list(opteryx.session(user="tester").execute_to_morsels(f"OPTIMIZE TABLE {TARGET} FINAL"))

    snap = target.snapshot(None)
    assert snap.operation_type == "compact"
    assert snap.summary["deleted-data-files"] == SEED_FILES
    expected = sorted(k for n in range(SEED_FILES) for k in _seed_keys(n))
    assert snap.summary["added-records"] == len(expected)

    # The file's own row order, as written: read it with rugo, not through a query
    # that could reorder it.
    from rugo.parquet import read_parquet

    from opteryx_catalog.catalog.manifest import read_manifest_rows

    with target.io.new_input(snap.manifest_list).open() as f:
        (out,) = read_manifest_rows(f.read())
    with open(out["file_path"], "rb") as f:
        data = f.read()
    keys, values = [], []
    with read_parquet(data) as reader:
        for morsel in reader:
            keys.extend(morsel.column("k"))
            values.extend(morsel.column("v"))
    assert keys == expected
    assert values == [f"v{k}" for k in keys]


def test_optimize_sorts_when_a_file_does_not_claim_the_order(make_env):
    """Only files whose footers all claim the order are merged; otherwise the pass sorts."""
    target = make_env([_seed_keys(n) for n in range(SEED_FILES)], unclaimed={2})
    plan = _explain_optimize()
    assert "Sorted Merge" not in plan and "Sort" in plan, plan
    list(opteryx.session(user="tester").execute_to_morsels(f"OPTIMIZE TABLE {TARGET} FINAL"))
    assert target.snapshot(None).operation_type == "compact"


def test_optimize_fails_loud_on_a_false_sorting_claim(make_env):
    """A footer that claims sorting on k over rows that are not sorted: the merge finds
    it, names the file, and the statement fails — nothing is committed."""
    keys = [_seed_keys(n) for n in range(SEED_FILES)]
    keys[1] = list(reversed(keys[1]))   # claimed ascending, written descending
    target = make_env(keys)
    before = target.metadata.current_snapshot_id
    assert "Sorted Merge" in _explain_optimize()

    with pytest.raises(Exception, match="seed_1.parquet.*claims to be sorted"):
        list(opteryx.session(user="tester").execute_to_morsels(f"OPTIMIZE TABLE {TARGET} FINAL"))
    assert target.metadata.current_snapshot_id == before


def test_optimize_merge_drops_deleted_rows(make_env):
    """Rows deleted since the files were written are admitted away by the scan the
    merge reads through; whole row groups may end up empty."""
    target = make_env([_seed_keys(n) for n in range(SEED_FILES)])
    list(opteryx.session(user="tester").execute_to_morsels(
        f"DELETE FROM {TARGET} WHERE k % 5 = 0 OR k < 40000"))
    plan = _explain_optimize()

    list(opteryx.session(user="tester").execute_to_morsels(f"OPTIMIZE TABLE {TARGET} FINAL"))

    expected = sorted(k for n in range(SEED_FILES) for k in _seed_keys(n)
                      if not (k % 5 == 0 or k < 40000))
    keys = [row[0] for row in _rows(f"SELECT k FROM {TARGET}")]
    assert sorted(keys) == expected
    assert "Sorted Merge" in plan, plan
    assert target.snapshot(None).operation_type == "compact"
