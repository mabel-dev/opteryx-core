"""A folder of Vortex files on s3://, read in ranges (docs/VORTEX_FORMAT_PROPOSAL.md §9.17),
against a real S3-compatible server (hadro, mabel-dev/hadro) that checks SigV4 on every request.

The folder is served through the platform S3 filesystem (OpteryxS3FileSystem): planning lists it
and reads each file's tail and zone tables with signed ranged reads, and the scan reads through
the URLs and keys `native_locations` gives it. A request that is mis-signed, mis-addressed or
mis-ranged fails here as it would on AWS. The files are written locally by the reference writer;
nothing is fetched from a cloud store. Every answer is checked against the same query over the
same files on local disk.

hadro is found as an installed package, else as the sibling checkout ../hadro/src, else the
module is skipped.
"""

import datetime
import os
import random
import sys

import pytest

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "..", ".."))

_NEXTCLOUD = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
_HADRO_SRC = os.path.join(_NEXTCLOUD, "hadro", "src")
if os.path.isdir(_HADRO_SRC) and _HADRO_SRC not in sys.path:
    sys.path.insert(1, _HADRO_SRC)

hadro = pytest.importorskip("hadro", reason="hadro (S3 test server) is not importable")

import pyarrow as pa  # noqa: E402
import vortex as vx  # noqa: E402

import opteryx  # noqa: E402
from opteryx.connectors.io_systems.s3_filesystem import reset_credential_cache  # noqa: E402

ACCESS_KEY = "hadro-access"
SECRET_KEY = "hadro-secret"
ROWS = 200_000   # per file: four 65,536-row units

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


def _table(k):
    rng = random.Random(k)
    ids = range(k * ROWS, (k + 1) * ROWS)
    columns = {
        "id": pa.array(ids, pa.int64()),
        "ts": pa.array([datetime.datetime(2026, 1, 1) + datetime.timedelta(seconds=i) for i in ids],
                       pa.timestamp("us")),
        "small": pa.array([rng.randrange(0, 100) for _ in ids], pa.int32()),
        "price": pa.array([i / 7 for i in ids], pa.float64()),
        "word": pa.array([rng.choice(["alpha", "beta", "gamma"]) for _ in ids], pa.string()),
        "url": pa.array([f"https://example.com/{i % 977}" for i in ids], pa.string()),
        "k": pa.array([None if i < 70_000 else i for i in ids], pa.int64()),
    }
    for c in range(4):   # wide enough for the two-pass top-N scan
        columns[f"c{c}"] = pa.array([(i * (c + 3)) % 1000 for i in ids], pa.int32())
    return pa.table(columns)


@pytest.fixture(scope="module")
def bucket(tmp_path_factory):
    """Three files in a local folder, and the same files as s3://vxs3/vx/ (the dataset
    `vxs3.vx`) behind a signature-checking hadro."""
    local = tmp_path_factory.mktemp("vortex_local")
    root = tmp_path_factory.mktemp("hadro_vortex")
    (root / "vxs3" / "vx").mkdir(parents=True)
    for k in range(3):
        path = local / f"p{k}.vortex"
        vx.io.write(_table(k), str(path))
        (root / "vxs3" / "vx" / f"p{k}.vortex").write_bytes(path.read_bytes())

    saved = {name: os.environ.get(name) for name in _AWS_VARS}
    for name in _AWS_VARS:
        os.environ.pop(name, None)
    config = hadro.Config(data=str(root), access_key=ACCESS_KEY, secret_key=SECRET_KEY, refuse_presigned=True)
    with hadro.Server(config=config, port=0) as server:
        os.environ.update(
            AWS_S3_ENDPOINT=server.endpoint,
            AWS_ACCESS_KEY_ID=ACCESS_KEY,
            AWS_SECRET_ACCESS_KEY=SECRET_KEY,
            AWS_REGION="eu-west-2",
            # Never let a missing credential fall through to a real metadata endpoint.
            AWS_EC2_METADATA_DISABLED="true",
            AWS_SHARED_CREDENTIALS_FILE=str(root / "absent-credentials"),
            AWS_CONFIG_FILE=str(root / "absent-config"),
        )
        reset_credential_cache()
        opteryx.register_workspace("vxs3", _s3_connector)
        try:
            yield str(local)
        finally:
            for name, value in saved.items():
                if value is None:
                    os.environ.pop(name, None)
                else:
                    os.environ[name] = value
            reset_credential_cache()


def _s3_connector(telemetry=None, **_):
    from opteryx.connectors.filesystem_connector import FileSystemConnector
    from opteryx.connectors.io_systems.s3_filesystem import OpteryxS3FileSystem

    return FileSystemConnector(filesystem=OpteryxS3FileSystem(), storage_type="S3")


def _run(sql):
    session = opteryx.session()
    rows = []
    for morsel in session.execute_to_morsels(sql):
        rows.extend(zip(*[morsel.column(n).to_pylist() for n in morsel.column_names]))
    return rows, session.telemetry


QUERIES = [
    "SELECT COUNT(*) FROM {d}",
    "SELECT id, ts, small, price, word, url, k FROM {d} ORDER BY id",
    "SELECT SUM(small), MIN(ts), MAX(k) FROM {d}",
    "SELECT word, COUNT(*) FROM {d} GROUP BY word ORDER BY word",
    "SELECT id, url FROM {d} WHERE id BETWEEN 150000 AND 260000 ORDER BY id",
    "SELECT * FROM {d} WHERE url LIKE '%/97%' ORDER BY ts LIMIT 10",
    "SELECT id, ts FROM {d} ORDER BY ts DESC LIMIT 5",
]


@pytest.mark.parametrize("query", QUERIES)
def test_an_s3_folder_answers_as_the_local_one(bucket, query):
    got, telemetry = _run(query.format(d="vxs3.vx"))
    want, local_telemetry = _run(query.format(d=f"'{bucket}'"))
    assert got == want
    # the same Source as the local read (none when COUNT(*) is answered from the manifest)
    assert sorted(telemetry["scan_sources"].values()) == sorted(local_telemetry["scan_sources"].values())
