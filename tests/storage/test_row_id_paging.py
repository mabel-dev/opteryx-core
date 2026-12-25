"""`$row_id` and `$row_id` paging over a job result's layout.

The result is written by `Session.query_to_parquet` (several files, small row groups,
the native manifest) and read back as a catalog dataset through the local-disk catalog
stack, the way odata reads a job's result. `$row_id` is the row's position in the
result; `ORDER BY $row_id LIMIT n OFFSET k` reads only the row groups holding the page.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx  # noqa: E402
from opteryx.connectors import OpteryxConnector  # noqa: E402
from opteryx.exceptions import ColumnNotFoundError  # noqa: E402
from opteryx.exceptions import ProgrammingError  # noqa: E402
from opteryx.models.result_write import Chunk  # noqa: E402
from opteryx.models.result_write import Done  # noqa: E402
from opteryx.models.result_write import FileEnd  # noqa: E402
from tests.tools.local_catalog import _CATALOG_REPO  # noqa: E402
from tests.tools.local_catalog import LocalDiskIO  # noqa: E402
from tests.tools.local_catalog import local_catalog_class  # noqa: E402

try:
    import opteryx_catalog  # noqa: F401
except ImportError:  # pragma: no cover - CI installs it; a dev machine has the sibling
    pytestmark = pytest.mark.skip(
        reason=f"opteryx_catalog not importable (expected sibling repo at {_CATALOG_REPO})"
    )

WORKSPACE = "rowidws"
RELATION = f"{WORKSPACE}.col.job"
SOURCE_SQL = "SELECT id, label FROM testdata.flat.many_row_groups ORDER BY id DESC"


def _rows(session, sql):
    return [tuple(row) for morsel in session.execute_to_morsels(sql) for row in morsel]


def _flat(value, prefix=""):
    if isinstance(value, dict):
        for k, v in value.items():
            yield from _flat(v, f"{prefix}{k}.")
    elif isinstance(value, list):
        for i, v in enumerate(value):
            yield from _flat(v, f"{prefix}{i}.")
    else:
        yield prefix, value


def _row_groups_read(session):
    return sum(v for k, v in _flat(session.telemetry) if k.endswith("row_groups_read."))


@pytest.fixture(scope="module")
def job_result(tmp_path_factory):
    """The result of SOURCE_SQL as a catalog dataset: its files, in the order the
    manifest lists them, and the rows in result order."""
    from opteryx_catalog.catalog.dataset import SimpleDataset
    from opteryx_catalog.catalog.manifest import clear_parsed_manifest_cache
    from opteryx_catalog.catalog.metadata import DatasetMetadata
    from opteryx_catalog.catalog.metadata import Snapshot

    import opteryx.connectors as connectors

    root = str(tmp_path_factory.mktemp("job"))
    location = f"{root}/col/job"
    os.makedirs(f"{location}/metadata")
    chunks, done = {}, None
    for event in opteryx.session().query_to_parquet(
        SOURCE_SQL,
        f"{location}/data/part-{{file_id:04d}}.parquet",
        row_group_rows=1000,
        file_bytes=3_000,
    ):
        if isinstance(event, Chunk):
            chunks.setdefault(event.file_id, bytearray()).extend(event.data)
        elif isinstance(event, FileEnd):
            os.makedirs(os.path.dirname(event.path), exist_ok=True)
            with open(event.path, "wb") as f:
                f.write(chunks.pop(event.file_id))
        elif isinstance(event, Done):
            done = event
    assert done is not None and len(done.files) > 2, "the result must span several files"
    manifest_path = f"{location}/metadata/manifest.parquet"
    with open(manifest_path, "wb") as f:
        f.write(bytes(done.manifest))

    snapshot_id = 1000
    meta = DatasetMetadata(
        dataset_identifier="col.job",
        location=location,
        schema=None,
        properties={},
        schemas=[{
            "schema_id": "s1",
            "columns": [
                {"id": 1, "name": "id", "type": "INTEGER"},
                {"id": 2, "name": "label", "type": "VARCHAR"},
            ],
        }],
        current_schema_id="s1",
    )
    meta.snapshots.append(Snapshot(
        snapshot_id=snapshot_id, timestamp_ms=snapshot_id, author="job", sequence_number=1,
        user_created=True, operation_type="append", manifest_list=manifest_path, schema_id="s1",
    ))
    meta.current_snapshot_id = snapshot_id
    disk_io = LocalDiskIO()
    dataset = SimpleDataset(identifier="col.job", _metadata=meta)
    dataset.io = disk_io
    catalog = local_catalog_class(root, disk_io)
    catalog.store[f"{WORKSPACE}.col.job"] = dataset

    expected = _rows(opteryx.session(), SOURCE_SQL)
    clear_parsed_manifest_cache()
    saved_default = connectors._default_connector
    saved_prefixes = dict(connectors._storage_prefixes)
    saved_cache = dict(connectors._connector_cache)
    connectors._storage_prefixes.pop(WORKSPACE, None)
    connectors._connector_cache.clear()
    opteryx.set_default_connector(OpteryxConnector, catalog=catalog)
    try:
        yield expected
    finally:
        connectors._default_connector = saved_default
        connectors._storage_prefixes.clear()
        connectors._storage_prefixes.update(saved_prefixes)
        connectors._connector_cache.clear()
        connectors._connector_cache.update(saved_cache)


def test_row_id_is_the_position_in_the_result(job_result):
    rows = _rows(opteryx.session(row_id=True), f"SELECT $row_id, id, label FROM {RELATION} ORDER BY $row_id")
    assert [r[0] for r in rows] == list(range(len(job_result)))
    assert [r[1:] for r in rows] == job_result


@pytest.mark.parametrize(
    "offset, limit",
    [(0, 10), (995, 10), (12_345, 100), (63_993, 50), (64_000, 10), (0, 1)],
)
def test_a_page_is_the_result_slice_and_reads_only_its_row_groups(job_result, offset, limit):
    session = opteryx.session(row_id=True)
    page = _rows(session, f"SELECT id, label FROM {RELATION} ORDER BY $row_id LIMIT {limit} OFFSET {offset}")
    assert page == job_result[offset:offset + limit]
    # 1000-row row groups: a page of up to 100 rows lies in at most two.
    assert _row_groups_read(session) <= 2


def test_row_id_breaks_ties_in_the_result_order(job_result):
    # Labels repeat, so ORDER BY label alone pages unstably; $row_id keeps the
    # result's order within a label, which is a stable sort of the result.
    expected = sorted(job_result, key=lambda r: r[1])
    session = opteryx.session(row_id=True)
    got = _rows(session, f"SELECT id, label FROM {RELATION} ORDER BY label, $row_id LIMIT 500 OFFSET 20000")
    assert got == expected[20000:20500]


def test_a_filter_disables_paging_and_stays_correct(job_result):
    session = opteryx.session(row_id=True)
    got = _rows(session, f"SELECT id FROM {RELATION} WHERE id % 7 = 0 ORDER BY $row_id LIMIT 20 OFFSET 100")
    assert got == [(r[0],) for r in job_result if r[0] % 7 == 0][100:120]
    got = _rows(session, f"SELECT $row_id FROM {RELATION} WHERE $row_id >= 63990 ORDER BY $row_id")
    assert got == [(i,) for i in range(63990, len(job_result))]


def test_row_id_is_not_in_star_and_needs_the_flag(job_result):
    rows = _rows(opteryx.session(row_id=True), f"SELECT * FROM {RELATION} LIMIT 1")
    assert len(rows[0]) == 2
    with pytest.raises(ColumnNotFoundError):
        _rows(opteryx.session(), f"SELECT $row_id FROM {RELATION}")


def test_asof_ties_go_to_the_last_stored_row_with_or_without_the_flag(job_result):
    # The join asks the scan for its own row position; a statement reading $row_id too
    # still gets its column.
    last = len(job_result) - 1
    asof = ("SELECT b.id{more} FROM (SELECT 1 AS one) AS a ASOF JOIN "
            f"(SELECT 1 AS one, id{{inner}} FROM {RELATION}) AS b MATCH_CONDITION (a.one >= b.one)")
    for _ in range(5):
        assert _rows(opteryx.session(), asof.format(more="", inner="")) == [(job_result[last][0],)]
        assert _rows(opteryx.session(row_id=True), asof.format(more=", b.p", inner=", $row_id AS p")) == [
            (job_result[last][0], last)]


def _metered(sql):
    session = opteryx.session(row_id=True)
    _rows(session, sql)
    telemetry = session._telemetry
    return telemetry.read_bytes, telemetry.billing_bytes


@pytest.mark.parametrize(
    "where",
    ["", "WHERE id <> 9", "WHERE id % 7 = 0", "WHERE label <> 'x'"],
    ids=["unfiltered", "pushed", "residual", "string"],
)
@pytest.mark.parametrize("columns", ["id", "id, label"])
def test_sorting_on_row_id_meters_what_the_same_scan_meters(job_result, monkeypatch, columns, where):
    # $row_id is computed by the scan, so it is not data read from storage. The minimum
    # is lifted out of the way: this result is small enough for it to hide the billed
    # figure.
    monkeypatch.setattr("opteryx.planner.data_processed.MINIMUM_BILLED_BYTES", 1)
    plain = _metered(f"SELECT {columns} FROM {RELATION} {where}")
    assert plain[0] >= len(job_result), "the scan metered nothing"
    assert plain[0] == plain[1]
    assert _metered(f"SELECT {columns} FROM {RELATION} {where} ORDER BY $row_id") == plain
    assert _metered(f"SELECT $row_id, {columns} FROM {RELATION} {where}") == plain


def test_a_filtered_page_on_row_id_meters_what_the_unordered_page_meters(job_result):
    # odata's `$filter=... &$top=100`: a filter that keeps the whole file list.
    page = f"SELECT id, label FROM {RELATION} WHERE id % 7 <> 9 {{order}} LIMIT 100"
    assert _metered(page.format(order="ORDER BY $row_id")) == _metered(page.format(order=""))


def test_an_unfiltered_page_on_row_id_meters_only_the_stored_columns_of_its_files(job_result):
    # Paging narrows the manifest to the page's files, so this reads less than the whole
    # relation - and nothing for $row_id itself.
    with_row_id = _metered(f"SELECT $row_id, id FROM {RELATION} ORDER BY $row_id LIMIT 100")
    without = _metered(f"SELECT id FROM {RELATION} ORDER BY $row_id LIMIT 100")
    assert with_row_id == without
    assert 0 < without[0] < _metered(f"SELECT id FROM {RELATION}")[0]


def test_reading_only_row_id_reads_nothing(job_result):
    assert _metered(f"SELECT $row_id FROM {RELATION}")[0] == 0
    # A filter on it reads nothing more either.
    assert _metered(f"SELECT id FROM {RELATION} WHERE $row_id >= 10") == _metered(f"SELECT id FROM {RELATION}")


def test_row_id_flag_must_be_a_bool():
    with pytest.raises(ProgrammingError):
        opteryx.session(row_id=1)


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
