"""S3 support, end to end, against a real S3-compatible server (hadro).

The unit tests in tests/unit/connectors/test_s3_filesystem.py mock the HTTP
client, so they prove the URLs, the credential chain and the XML parsing
are right in isolation. Nothing there proves that a query naming s3:// data actually comes
back with the right rows. This module does: every test runs SQL through the
engine against hadro (mabel-dev/hadro), a read-only S3 server that serves a
local directory and, with keys set, checks SigV4 signatures on every request -
so a request that is mis-signed, mis-addressed or mis-parsed fails here the
same way it would against AWS.

Each s3:// answer is checked against the same query over the same bytes on
local disk, so the local reader is the oracle and the only variable is the
transport.

Both routes an s3:// read can take are covered:

* READ_PARQUET / READ_JSONL / READ_CSV('s3://bucket/key') - bare dataset
  functions, which must read ANONYMOUSLY (never with this process's AWS
  credentials - see anonymous_s3_filesystem), so they are run against a second,
  open hadro, and checked to be refused by the signature-checking one;
* a catalog (OpteryxConnector) table whose data files live at s3:// paths -
  the production route, and the one GCS-backed tables use today.

hadro is found as an installed package, else as the sibling checkout
../hadro/src, else the module is skipped.
"""

import http.server
import os
import shutil
import sys
import threading

import pytest

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "..", ".."))

_NEXTCLOUD = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
for _sibling in ("hadro/src", "opteryx-catalog"):
    _path = os.path.join(_NEXTCLOUD, _sibling)
    if os.path.isdir(_path) and _path not in sys.path:
        sys.path.insert(1, _path)

hadro = pytest.importorskip("hadro", reason="hadro (S3 test server) is not importable")

import opteryx  # noqa: E402
from opteryx.compiled.http_client import HttpClient  # noqa: E402
from opteryx.compiled.http_client import HttpStatusError  # noqa: E402
from opteryx.compiled.http_client import RequestAuth  # noqa: E402
from opteryx.connectors.io_systems.s3_filesystem import FileType  # noqa: E402
from opteryx.connectors.io_systems.s3_filesystem import OpteryxS3FileSystem  # noqa: E402
from opteryx.connectors.io_systems.s3_filesystem import reset_credential_cache  # noqa: E402
from opteryx.exceptions import DatasetDataReadError  # noqa: E402
from opteryx.exceptions import DatasetReadError  # noqa: E402
from opteryx.exceptions import NotSupportedError  # noqa: E402
from opteryx.managers.secrets import ObjectStoreCredential  # noqa: E402
from opteryx.managers.secrets import register_secret_resolver  # noqa: E402

TESTDATA = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "testdata"))

ACCESS_KEY = "hadro-access"
SECRET_KEY = "hadro-secret"

_AWS_VARS = (
    "AWS_S3_ENDPOINT",
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
    "AWS_PROFILE",
    "AWS_REGION",
    "AWS_DEFAULT_REGION",
    "AWS_SHARED_CREDENTIALS_FILE",
    "AWS_CONFIG_FILE",
    "AWS_EC2_METADATA_DISABLED",
)

# bucket -> {key: source file under testdata/}
_BUCKETS = {
    "planets": {"planets.parquet": "planets/planets.parquet"},
    # Keys with spaces: the canonical-request quoting has to match what the
    # server reconstructs, or every one of these is a signature mismatch.
    "tweets": {
        f"ten_files/tweets-0000 copy {i}.parquet": f"flat/ten_files/tweets-0000 copy {i}.parquet"
        for i in range(1, 11)
    },
    "text": {
        "customers.csv": "generated/customers.csv",
        "users.jsonl": "jsonl_perf/data.jsonl",
    },
}


@pytest.fixture(scope="module")
def s3_root(tmp_path_factory):
    root = tmp_path_factory.mktemp("hadro")
    for bucket, objects in _BUCKETS.items():
        for key, source in objects.items():
            target = root / bucket / key
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(os.path.join(TESTDATA, source), target)
    (root / "lake").mkdir()
    return root


@pytest.fixture(scope="module")
def s3(s3_root):
    """A signature-checking hadro, and an environment that points Opteryx at it."""
    saved = {name: os.environ.get(name) for name in _AWS_VARS}
    for name in _AWS_VARS:
        os.environ.pop(name, None)
    config = hadro.Config(
        data=str(s3_root), access_key=ACCESS_KEY, secret_key=SECRET_KEY, refuse_presigned=True
    )
    with hadro.Server(config=config, port=0) as server, hadro.Server(data=str(s3_root)) as open_server:
        server.open_endpoint = open_server.endpoint
        os.environ.update(
            AWS_S3_ENDPOINT=server.endpoint,
            AWS_ACCESS_KEY_ID=ACCESS_KEY,
            AWS_SECRET_ACCESS_KEY=SECRET_KEY,
            AWS_REGION="eu-west-2",
            # Never let a missing credential fall through to a real metadata
            # endpoint from a developer laptop or a CI runner.
            AWS_EC2_METADATA_DISABLED="true",
            AWS_SHARED_CREDENTIALS_FILE=str(s3_root / "absent-credentials"),
            AWS_CONFIG_FILE=str(s3_root / "absent-config"),
        )
        reset_credential_cache()
        try:
            yield server
        finally:
            for name, value in saved.items():
                if value is None:
                    os.environ.pop(name, None)
                else:
                    os.environ[name] = value
            reset_credential_cache()


def _rows(sql):
    rows = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        rows.extend(morsel.to_arrow().to_pylist())
    return rows


def _sorted(rows):
    return sorted(rows, key=repr)


# ── Bare dataset functions ──────────────────────────────────────────────────


@pytest.fixture
def s3_public(s3, monkeypatch):
    """The open hadro: an anonymous request is answered, as for a public bucket.

    The platform credentials stay in the environment, so a bare function that
    wrongly signed with them would still succeed here - which is why
    test_read_functions_never_sign exists alongside.
    """
    monkeypatch.setenv("AWS_S3_ENDPOINT", s3.open_endpoint)
    return s3


def test_read_parquet_single_object(s3_public):
    remote = _rows("SELECT * FROM READ_PARQUET('s3://planets/planets.parquet')")
    local = _rows(f"SELECT * FROM READ_PARQUET('{TESTDATA}/planets/planets.parquet')")
    assert len(remote) == 9
    assert _sorted(remote) == _sorted(local)


def test_read_parquet_pushed_predicate_and_projection(s3_public):
    sql = "SELECT name FROM READ_PARQUET('{}') WHERE id > 7 ORDER BY name"
    remote = _rows(sql.format("s3://planets/planets.parquet"))
    assert remote == [{"name": "Neptune"}, {"name": "Pluto"}]
    assert remote == _rows(sql.format(f"{TESTDATA}/planets/planets.parquet"))


def test_read_parquet_key_with_spaces(s3_public):
    sql = "SELECT COUNT(*) AS n, MAX(followers) AS m FROM READ_PARQUET('{}')"
    remote = _rows(sql.format("s3://tweets/ten_files/tweets-0000 copy 3.parquet"))
    local = _rows(sql.format(f"{TESTDATA}/flat/ten_files/tweets-0000 copy 3.parquet"))
    assert remote[0]["n"] == 25
    assert remote == local


def test_read_jsonl(s3_public):
    sql = "SELECT COUNT(*) AS n, SUM(age) AS s FROM READ_JSONL('{}') WHERE active IS TRUE"
    remote = _rows(sql.format("s3://text/users.jsonl"))
    assert remote == _rows(sql.format(f"{TESTDATA}/jsonl_perf/data.jsonl"))
    assert remote[0]["n"] > 0


def test_read_csv(s3_public):
    sql = "SELECT country, COUNT(*) AS n FROM READ_CSV('{}') GROUP BY country"
    remote = _rows(sql.format("s3://text/customers.csv"))
    assert _sorted(remote) == _sorted(_rows(sql.format(f"{TESTDATA}/generated/customers.csv")))
    assert remote


@pytest.fixture(scope="module")
def gap_file(s3_root):
    """One row group, one page index, and a gap: the first pages hold ids 0-1999 and names
    a..., the last ids 8000-9999 and names z.... A value in the gap is inside the row group's
    min/max, so only the page index can prove the row group holds no match."""
    pa = pytest.importorskip("pyarrow")
    import pyarrow.parquet as pq

    ids = [*range(2000), *range(8000, 10000)]
    path = s3_root / "gap" / "gap.parquet"
    path.parent.mkdir(exist_ok=True)
    pq.write_table(
        pa.table({
            "id": pa.array(ids, pa.int64()),
            "name": [f"{'a' if i < 5000 else 'z'}{i:06d}" for i in ids],
            "v": pa.array([i * 7919 % 10007 for i in ids], pa.int64()),
        }),
        path,
        write_page_index=True,
        use_dictionary=False,
        compression="none",
        # A page ends only on a batch boundary, so no page spans the gap.
        write_batch_size=1000,
        data_page_size=1,
    )
    return path


@pytest.mark.parametrize("select", ["COUNT(*)", "id", "name", "v", "*"])
@pytest.mark.parametrize(
    "where, matches, all_pruned",
    [
        ("name IN ('m', 'u')", 0, True),
        ("name = 'm' OR name = 'u'", 0, True),
        ("name = 'm'", 0, True),
        ("id IN (4000, 5000)", 0, True),
        ("id = 4000", 0, True),
        ("id > 3000 AND id < 7000", 0, True),
        ("name IN ('m', 'u') AND v > 10", 0, True),
        # Each conjunct keeps a page, but no page of both: the masks AND to nothing.
        ("name = 'a000001' AND id = 9000", 0, True),
        ("name IN ('m', 'a000001')", 1, False),
        ("id IN (4000, 9000)", 1, False),
        ("name IN ('m', 'u') OR id = 3", 1, False),
        ("name NOT IN ('m', 'u')", 4000, False),
    ],
)
def test_page_index_proves_a_row_group_empty(s3_public, gap_file, select, where, matches, all_pruned):
    """A row group whose every page the index rules out is never fetched, so it must
    not be decoded either: it failed with "coalesced range fetch did not cover column"."""
    sql = f"SELECT {select} FROM READ_PARQUET('{{}}') WHERE {where}"
    session = opteryx.session()
    remote = []
    for morsel in session.execute_to_morsels(sql.format("s3://gap/gap.parquet")):
        remote.extend(morsel.to_arrow().to_pylist())
    assert _sorted(remote) == _sorted(_rows(sql.format(gap_file)))
    if select == "COUNT(*)":
        assert list(remote[0].values()) == [matches]
    else:
        assert len(remote) == matches
    diags = session.telemetry.get("io_scan_diagnostics") or []
    assert sum(d["page_index_row_groups_pruned"] for d in diags) == all_pruned


def test_missing_object_is_a_read_error(s3_public):
    with pytest.raises(DatasetReadError):
        _rows("SELECT * FROM READ_PARQUET('s3://planets/no-such-file.parquet')")


@pytest.mark.parametrize(
    "sql, local_sql",
    [
        (
            "SELECT COUNT(*) AS n FROM READ_PARQUET('s3://tweets/ten_files/*.parquet')",
            f"SELECT COUNT(*) AS n FROM READ_PARQUET('{TESTDATA}/flat/ten_files/*.parquet')",
        ),
        (
            "SELECT COUNT(*) AS n FROM READ_JSONL('s3://text/*.jsonl')",
            f"SELECT COUNT(*) AS n FROM READ_JSONL('{TESTDATA}/jsonl_perf/data.jsonl')",
        ),
        (
            "SELECT COUNT(*) AS n FROM READ_CSV('s3://text/*.csv')",
            f"SELECT COUNT(*) AS n FROM READ_CSV('{TESTDATA}/generated/customers.csv')",
        ),
    ],
)
def test_read_functions_list_a_glob_anonymously(s3_public, sql, local_sql):
    """A glob LISTS the prefix, tried ANONYMOUSLY (docs/ANONYMOUS_REMOTE_READS_DESIGN.md): against the
    open hadro it lists and reads, and the answer equals the same files on local disk."""
    remote = _rows(sql)
    assert remote == _rows(local_sql)
    assert remote[0]["n"] > 0


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM READ_PARQUET('s3://tweets/ten_files/*.parquet')",
        "SELECT * FROM READ_JSONL('s3://text/*.jsonl')",
        "SELECT * FROM READ_CSV('s3://text/*.csv')",
    ],
)
def test_a_denied_anonymous_listing_is_never_retried_with_the_platforms_credentials(s3, sql):
    """SECURITY: against the signature-checking hadro, with valid platform credentials in the
    environment, an anonymous listing is DENIED - and the query FAILS saying so. It is not
    retried with a signed request, which would have succeeded."""
    assert os.environ["AWS_SECRET_ACCESS_KEY"] == SECRET_KEY
    with pytest.raises(DatasetReadError, match="does not allow anonymous listing"):
        _rows(sql)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM READ_PARQUET('s3://planets/planets.parquet')",
        "SELECT * FROM READ_JSONL('s3://text/users.jsonl')",
        "SELECT * FROM READ_CSV('s3://text/customers.csv')",
    ],
)
def test_read_functions_never_sign(s3, sql):
    """SECURITY: against the signature-checking hadro, with valid platform
    credentials in the environment, a bare dataset function is REFUSED - it
    made an anonymous request instead of signing a user-supplied path with
    this process's AWS credentials."""
    assert os.environ["AWS_S3_ENDPOINT"] == s3.endpoint
    assert os.environ["AWS_SECRET_ACCESS_KEY"] == SECRET_KEY
    with pytest.raises(DatasetReadError):
        _rows(sql)


@pytest.mark.parametrize(
    "function, path, local",
    [
        ("READ_PARQUET", "s3://planets/planets.parquet", "planets/planets.parquet"),
        ("READ_PARQUET", "s3://tweets/ten_files/*.parquet", "flat/ten_files/*.parquet"),
        ("READ_CSV", "s3://text/customers.csv", "generated/customers.csv"),
        ("READ_JSONL", "s3://text/users.jsonl", "jsonl_perf/data.jsonl"),
        ("READ_JSONL", "s3://text/*.jsonl", "jsonl_perf/data.jsonl"),
    ],
)
def test_a_read_with_a_stored_secret_is_signed_with_that_secret(s3, monkeypatch, function, path, local):
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "not-the-secret")  # the platform's own must not be used
    reset_credential_cache()
    register_secret_resolver(
        lambda context, reference, path: ObjectStoreCredential(
            kind="aws_access_key",
            reference=reference,
            secret={"access_key_id": ACCESS_KEY, "secret_access_key": SECRET_KEY, "region": "eu-west-2"},
            admits=lambda path: True,
        )
    )
    try:
        got = _rows(f"SELECT * FROM {function}('{path}', credentials => 'lake.reader')")
    finally:
        register_secret_resolver(None)
        monkeypatch.undo()
        reset_credential_cache()
    assert got and _sorted(got) == _sorted(_rows(f"SELECT * FROM {function}('{TESTDATA}/{local}')"))


def test_a_signed_read_fails_when_the_object_is_replaced_during_the_query(
    s3, s3_root, monkeypatch
):
    """Replaced straight after the HEAD that records which object the query reads."""
    from opteryx.connectors.io_systems import credentialed_filesystem

    target = s3_root / "planets" / "planets.parquet"
    original = target.read_bytes()
    filesystem = credentialed_filesystem.CredentialedS3FileSystem
    real = filesystem.get_file_info

    def replaced_afterwards(self, paths):
        infos = real(self, paths)
        target.write_bytes(original)
        os.utime(target, (1, 1))
        return infos

    register_secret_resolver(
        lambda context, reference, path: ObjectStoreCredential(
            kind="aws_access_key",
            reference=reference,
            secret={"access_key_id": ACCESS_KEY, "secret_access_key": SECRET_KEY, "region": "eu-west-2"},
            admits=lambda path: True,
        )
    )
    sql = "SELECT * FROM READ_PARQUET('s3://planets/planets.parquet', credentials => 'lake.reader')"
    try:
        with monkeypatch.context() as patch:
            patch.setattr(filesystem, "get_file_info", replaced_afterwards)
            with pytest.raises(DatasetReadError, match="changed while") as refusal:
                _rows(sql)
        assert "planets.parquet" in str(refusal.value)
        assert SECRET_KEY not in str(refusal.value)
        assert _sorted(_rows(sql)) == _sorted(_rows(f"SELECT * FROM READ_PARQUET('{TESTDATA}/planets/planets.parquet')"))
    finally:
        register_secret_resolver(None)


# ── Catalog table with s3:// data files (the production route) ──────────────


def _catalog_table(s3, s3_root, tmp_path_factory):
    """A real SimpleDataset whose manifest points at s3:// data files.

    The catalog's own metadata stays on local disk: this is testing the
    engine's reads of data files, which is the part that differs by store.

    Every call writes its data files under a key prefix of its own. The
    cross-query chunk cache is keyed by object path, so two tables sharing paths
    share cached bytes.
    """
    opteryx_catalog = pytest.importorskip("opteryx_catalog")  # noqa: F841
    from draken.interop.vector_sequence import vector_from_sequence
    from draken.morsels.morsel import Morsel
    from rugo.parquet import write_parquet

    import opteryx.connectors as connectors
    from opteryx.connectors import OpteryxConnector
    from opteryx_catalog.catalog.dataset import SimpleDataset
    from opteryx_catalog.catalog.manifest import build_parquet_manifest_entry_from_bytes
    from opteryx_catalog.catalog.manifest import clear_parsed_manifest_cache
    from opteryx_catalog.catalog.metadata import DatasetMetadata
    from opteryx_catalog.catalog.metadata import Snapshot
    from opteryx_catalog.opteryx_catalog import OpteryxCatalog

    class _LocalDiskIO:
        class _In:
            def __init__(self, path):
                self._path = path

            def open(self):
                return open(self._path, "rb")

        class _Out:
            def __init__(self, path):
                self._path = path
                self._chunks = []

            def create(self):
                return self

            def write(self, data):
                self._chunks.append(data)

            def close(self):
                with open(self._path, "wb") as f:
                    f.write(b"".join(self._chunks))

        def new_input(self, path):
            return self._In(path)

        def new_output(self, path):
            return self._Out(path)

    clear_parsed_manifest_cache()
    location = str(tmp_path_factory.mktemp("s3ws"))
    os.makedirs(f"{location}/metadata", exist_ok=True)

    prefix = os.path.basename(location)
    files = {
        f"{prefix}/f1.parquet": [1, 2, 3, 4, 5, 6, 7, 8],
        f"{prefix}/f2.parquet": [100, 101, 102, 103],
    }
    entries = []
    for key, values in files.items():
        morsel = Morsel()
        morsel.append_vector("a", vector_from_sequence(values, dtype="INTEGER"))
        data = write_parquet(morsel, compression="zstd")
        target = s3_root / "lake" / key
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)
        entries.append(
            build_parquet_manifest_entry_from_bytes(
                data, f"s3://lake/{key}", len(data), field_id_by_name={"a": 1}
            ).to_dict()
        )

    class _ManifestWriterCatalog:
        io = _LocalDiskIO()
        write_parquet_manifest = OpteryxCatalog.write_parquet_manifest
        write_manifest_bytes = OpteryxCatalog.write_manifest_bytes

    snapshot_id = 1000
    manifest_path = _ManifestWriterCatalog().write_parquet_manifest(snapshot_id, entries, location)
    meta = DatasetMetadata(
        dataset_identifier="col.ds",
        location=location,
        schema=None,
        properties={},
        schemas=[{"schema_id": "s1", "columns": [{"id": 1, "name": "a", "type": "INTEGER"}]}],
        current_schema_id="s1",
    )
    meta.snapshots.append(
        Snapshot(
            snapshot_id=snapshot_id,
            timestamp_ms=snapshot_id,
            author="seed",
            sequence_number=1,
            user_created=True,
            operation_type="append",
            manifest_list=manifest_path,
            schema_id="s1",
        )
    )
    meta.current_snapshot_id = snapshot_id
    dataset = SimpleDataset(identifier="col.ds", _metadata=meta)
    dataset.io = _ManifestWriterCatalog.io

    class _FakeCatalog:
        # Serves its catalog records as the relation, like the native store.
        serves_catalog_records = True

        def __init__(self, workspace=None, **kwargs):
            self.workspace = workspace
            self.io = dataset.io

        def load_dataset(self, identifier):
            if identifier != "col.ds":
                raise KeyError(identifier)
            return dataset

        def get_relation(self, identifier):
            if identifier == "col.ds":
                return "dataset", dataset
            return None, None

    saved_default = connectors._default_connector
    saved_prefixes = dict(connectors._storage_prefixes)
    saved_cache = dict(connectors._connector_cache)
    connectors._storage_prefixes.pop("s3ws", None)
    connectors._connector_cache.clear()
    opteryx.set_default_connector(OpteryxConnector, catalog=_FakeCatalog)
    try:
        yield "s3ws.col.ds"
    finally:
        connectors._default_connector = saved_default
        connectors._storage_prefixes.clear()
        connectors._storage_prefixes.update(saved_prefixes)
        connectors._connector_cache.clear()
        connectors._connector_cache.update(saved_cache)


@pytest.fixture(scope="module")
def s3_catalog_table(s3, s3_root, tmp_path_factory):
    yield from _catalog_table(s3, s3_root, tmp_path_factory)


@pytest.fixture
def s3_cold_catalog_table(s3, s3_root, tmp_path_factory):
    """A table no earlier test has read, so nothing of it is in the chunk cache."""
    yield from _catalog_table(s3, s3_root, tmp_path_factory)


def test_catalog_scan_reads_s3_data_files(s3_catalog_table):
    values = sorted(r["a"] for r in _rows(f"SELECT a FROM {s3_catalog_table}"))
    assert values == [1, 2, 3, 4, 5, 6, 7, 8, 100, 101, 102, 103]


def test_catalog_scan_with_predicate(s3_catalog_table):
    values = sorted(r["a"] for r in _rows(f"SELECT a FROM {s3_catalog_table} WHERE a BETWEEN 4 AND 101"))
    assert values == [4, 5, 6, 7, 8, 100, 101]


def test_catalog_aggregate_forces_a_read(s3_catalog_table):
    """SUM(a) is answered from the manifest's exact sums; SUM(a * a) is not, so the
    bytes must come off S3."""
    assert _rows(f"SELECT SUM(a * a) AS s FROM {s3_catalog_table}") == [{"s": 204 + 41214}]


def test_catalog_scan_signs_with_platform_credentials(s3_cold_catalog_table, caplog):
    """The catalog route DOES sign - and the server really is checking: with
    the wrong secret, the same scan is refused. The table is one no earlier test
    has read: bytes already in the chunk cache are served without a request, and
    a request is the only thing the signature can fail."""
    os.environ["AWS_SECRET_ACCESS_KEY"] = "not-the-secret"
    reset_credential_cache()
    try:
        with pytest.raises(DatasetDataReadError) as refused:
            # A plain scan: SUM(a) is answered from the manifest's exact sums and
            # never makes a request, so it could not be refused.
            _rows(f"SELECT a FROM {s3_cold_catalog_table}")
        # The refusal says what the status means; the status and the object are
        # logged. Neither carries anything of the credential.
        assert "access to the data file was denied" in str(refused.value)
        assert "HTTP 403" in caplog.text
        for text in (str(refused.value), caplog.text):
            assert ACCESS_KEY not in text
            assert "not-the-secret" not in text
    finally:
        os.environ["AWS_SECRET_ACCESS_KEY"] = SECRET_KEY
        reset_credential_cache()


# ── The signature itself, verified by a server ──────────────────────────────


AWKWARD_KEYS = [
    "a b.txt",
    "p=1/q&r.txt",
    "plus+.txt",
    "at@,;:$!*'().txt",
    "~tilde_under-dash.txt",
    "caf\u00e9/\u65e5\u672c.txt",
    "percent%20literal.txt",
    "hash#query?.txt",
    "double//slash.txt",
]


@pytest.mark.parametrize("key", AWKWARD_KEYS)
def test_a_signed_read_of_an_awkward_name(s3, s3_root, key):
    if "//" not in key:  # hadro keeps objects as files, which cannot hold an empty path segment
        target = s3_root / "lake" / "awkward" / key
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"0123456789")
    fs = OpteryxS3FileSystem()
    path = f"s3://lake/awkward/{key}"
    if "//" in key:
        # Reaching "not found" is the proof: a bad signature is a 403.
        assert fs.get_file_info(path).type == FileType.NotFound
        return
    assert fs.get_file_info(path).size == 10
    assert bytes(fs.open_input_stream(path).memoryview) == b"0123456789"
    assert [bytes(part) for part in fs.read_ranges(path, [(0, 2), (4, 3)])] == [b"01", b"456"]
    assert path in fs.list_files("s3://lake/awkward")


class _RecordingStore(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.server.seen.append((self.path, dict(self.headers)))
        self.send_response(self.server.status)
        if self.server.status == 302:
            self.send_header("Location", f"http://127.0.0.1:{self.server.server_port}/elsewhere")
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, *args):
        pass


@pytest.fixture
def recorder():
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _RecordingStore)
    server.seen, server.status = [], 200
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server
    server.shutdown()
    server.server_close()


def _signed_get(server, path="/b/k"):
    auth = RequestAuth.from_aws_keys("eu-west-2", ACCESS_KEY, SECRET_KEY, "the-session-token")
    HttpClient(max_connections=1).get(f"http://127.0.0.1:{server.server_port}{path}", auth=auth)


def test_a_signed_request_carries_a_signed_session_token_and_never_the_secret(recorder):
    _signed_get(recorder)
    [(_, headers)] = recorder.seen
    lowered = {name.lower(): value for name, value in headers.items()}
    assert lowered["x-amz-security-token"] == "the-session-token"
    assert "x-amz-security-token" in lowered["authorization"].split("SignedHeaders=")[1]
    assert f"Credential={ACCESS_KEY}/" in lowered["authorization"]
    assert SECRET_KEY not in repr(headers)


def test_dot_segments_in_a_key_reach_the_store_unresolved(recorder):
    """SECURITY: libcurl resolves "../" by default, which would sign and fetch an object
    that a stored secret's SCOPE check never saw."""
    _signed_get(recorder, "/b/exports/../private/k")
    assert recorder.seen[0][0] == "/b/exports/../private/k"


def test_a_signed_request_follows_no_redirect(recorder):
    recorder.status = 302
    with pytest.raises(HttpStatusError, match="signed for region 'eu-west-2'") as refused:
        _signed_get(recorder)
    assert refused.value.status == 302
    assert len(recorder.seen) == 1
    assert SECRET_KEY not in str(refused.value) and "the-session-token" not in str(refused.value)
