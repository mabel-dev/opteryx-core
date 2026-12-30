"""READ_VORTEX over s3:// against hadro (mabel-dev/hadro), a real S3-compatible server.

Two servers hold the same files, which are written locally by vortex-data's writer (nothing comes
from a cloud store):
- an OPEN hadro, which answers anonymous requests as a public bucket does. READ_VORTEX('s3://...')
  reads it with no credential at all (docs/ANONYMOUS_REMOTE_READS_DESIGN.md §0);
- a hadro that checks SigV4 on every request. With `credentials => 'ws.name'`, READ_VORTEX reads
  it through URLs signed with the CUSTOMER's secret. The platform credentials in the environment
  are wrong on purpose: a read signed with them would be refused.

Every answer is checked row for row against vortex-data's reader over the local copies.

hadro is found as an installed package, else as the sibling checkout ../hadro/src, else the
module is skipped.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "..", ".."))

_NEXTCLOUD = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
_HADRO_SRC = os.path.join(_NEXTCLOUD, "hadro", "src")
if os.path.isdir(_HADRO_SRC) and _HADRO_SRC not in sys.path:
    sys.path.insert(1, _HADRO_SRC)

hadro = pytest.importorskip("hadro", reason="hadro (S3 test server) is not importable")

import vortex as vx  # noqa: E402

from opteryx.connectors.io_systems.s3_filesystem import reset_credential_cache  # noqa: E402
from opteryx.exceptions import DatasetReadError  # noqa: E402
from opteryx.managers.secrets import ObjectStoreCredential  # noqa: E402
from opteryx.managers.secrets import register_secret_resolver  # noqa: E402
from tests.unit.connectors.test_read_vortex import _table  # noqa: E402
from tests.unit.connectors.test_read_vortex import oracle_rows  # noqa: E402
from tests.unit.connectors.test_read_vortex import run  # noqa: E402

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


@pytest.fixture(scope="module")
def servers(tmp_path_factory):
    """(local files, open hadro, signing hadro), both serving the files as s3://vxpub/vx/."""
    local = tmp_path_factory.mktemp("read_vortex_local")
    root = tmp_path_factory.mktemp("read_vortex_hadro")
    (root / "vxpub" / "vx").mkdir(parents=True)
    files = []
    for k in range(3):
        path = local / f"p{k}.vortex"
        vx.io.write(_table(k), str(path))
        (root / "vxpub" / "vx" / path.name).write_bytes(path.read_bytes())
        files.append(str(path))

    saved = {name: os.environ.get(name) for name in _AWS_VARS}
    for name in _AWS_VARS:
        os.environ.pop(name, None)
    config = hadro.Config(data=str(root), access_key=ACCESS_KEY, secret_key=SECRET_KEY, refuse_presigned=True)
    with hadro.Server(config=config, port=0) as signing, hadro.Server(data=str(root)) as open_server:
        os.environ.update(
            AWS_REGION="eu-west-2",
            # The PLATFORM's credentials: present, and wrong - a READ_* must never use them.
            AWS_ACCESS_KEY_ID="platform-access",
            AWS_SECRET_ACCESS_KEY="platform-secret",
            AWS_EC2_METADATA_DISABLED="true",
            AWS_SHARED_CREDENTIALS_FILE=str(root / "absent-credentials"),
            AWS_CONFIG_FILE=str(root / "absent-config"),
        )
        reset_credential_cache()
        try:
            yield files, open_server.endpoint, signing.endpoint
        finally:
            for name, value in saved.items():
                if value is None:
                    os.environ.pop(name, None)
                else:
                    os.environ[name] = value
            reset_credential_cache()


@pytest.fixture
def anonymous(servers, monkeypatch):
    files, open_endpoint, _ = servers
    monkeypatch.setenv("AWS_S3_ENDPOINT", open_endpoint)
    return files


@pytest.fixture
def signed(servers, monkeypatch):
    """The signing hadro, and a resolver handing out the customer's secret for `lake.reader`."""
    files, _, signing_endpoint = servers
    monkeypatch.setenv("AWS_S3_ENDPOINT", signing_endpoint)
    resolved = []

    def _resolve(execution_context, reference, path):
        resolved.append(reference)
        return ObjectStoreCredential(
            kind="aws_access_key",
            reference=reference,
            secret={"access_key_id": ACCESS_KEY, "secret_access_key": SECRET_KEY, "region": "eu-west-2"},
            admits=lambda p: p.startswith("s3://vxpub/vx/"),
        )

    register_secret_resolver(_resolve)
    yield files, resolved
    register_secret_resolver(None)


@pytest.mark.parametrize("glob", [False, True])
def test_an_anonymous_s3_read_matches_the_reference_reader(anonymous, glob):
    files = anonymous
    path = "s3://vxpub/vx/p*.vortex" if glob else "s3://vxpub/vx/p1.vortex"
    got, telemetry = run(f"SELECT * FROM READ_VORTEX('{path}') ORDER BY id")
    assert got == oracle_rows(files if glob else files[1:2])
    assert list(telemetry["scan_sources"].values()) == ["NativeVortexScanSource"]


@pytest.mark.parametrize("glob", [False, True])
def test_a_credentialed_s3_read_matches_the_reference_reader(signed, glob):
    files, resolved = signed
    path = "s3://vxpub/vx/p*.vortex" if glob else "s3://vxpub/vx/p0.vortex"
    got, _ = run(f"SELECT * FROM READ_VORTEX('{path}', credentials => 'lake.reader') ORDER BY id")
    assert got == oracle_rows(files if glob else files[:1])
    assert resolved == ["lake.reader"]


def test_an_anonymous_read_of_a_signing_server_is_refused_not_signed(servers, monkeypatch):
    """Without `credentials`, the platform's (wrong) keys are never tried: the signing server
    refuses the anonymous request and the query fails."""
    _, _, signing_endpoint = servers
    monkeypatch.setenv("AWS_S3_ENDPOINT", signing_endpoint)
    with pytest.raises(DatasetReadError):
        run("SELECT * FROM READ_VORTEX('s3://vxpub/vx/p0.vortex')")


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
