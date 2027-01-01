"""READ_VORTEX('path' [, credentials => ...]): a Vortex file, or a glob of them, as a relation.

The files are written locally by vortex-data's writer, and every answer is checked row for row
against vortex-data's own reader (`vx.open(path).scan().read_all()`). Executed by the native
Vortex scan (NativeVortexScanSource); the schema is bound from the first file's tail.

Path forms here: a local file, a local glob, and an http:// URL served by dev/throttle_server.py
(ranged GETs; a glob over http is refused). gs:// / s3:// anonymous reads are covered by
test_read_functions_never_use_system_credentials.py; s3:// against hadro, anonymous and with
`credentials =>`, by tests/integration/test_read_vortex_s3_hadro.py.
"""

import datetime
import os
import random
import subprocess
import sys

import pytest

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "..", "..", ".."))

import pyarrow as pa  # noqa: E402
import vortex as vx  # noqa: E402

import opteryx  # noqa: E402
from opteryx.exceptions import DatasetReadError  # noqa: E402
from opteryx.exceptions import InvalidFunctionParameterError  # noqa: E402
from opteryx.exceptions import NotSupportedError  # noqa: E402

pytestmark = pytest.mark.usefixtures("allow_local_reads")

ROWS = 100_000   # per file: two 65,536-row units
COLUMNS = ["id", "ts", "small", "price", "word", "k"]
SERVER = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..", "..", "..", "dev", "throttle_server.py"))


def _table(k):
    rng = random.Random(k)
    ids = range(k * ROWS, (k + 1) * ROWS)
    return pa.table({
        "id": pa.array(ids, pa.int64()),
        "ts": pa.array([datetime.datetime(2026, 1, 1) + datetime.timedelta(seconds=i) for i in ids],
                       pa.timestamp("us")),
        "small": pa.array([rng.randrange(0, 100) for _ in ids], pa.int32()),
        "price": pa.array([i / 7 for i in ids], pa.float64()),
        "word": pa.array([rng.choice(["alpha", "beta", "gamma"]) for _ in ids], pa.string()),
        "k": pa.array([None if i % 5 == 0 else i for i in ids], pa.int64()),
    })


def oracle_rows(paths):
    """Every row of `paths`, in order, as vortex-data's reader reads them, as Opteryx spells the
    values (a zone-less timestamp is read by Draken as UTC)."""
    rows = []
    for path in paths:
        table = vx.open(path).scan().read_all().to_arrow_table()
        columns = []
        for name in table.column_names:
            values = table.column(name).to_pylist()
            field_type = table.schema.field(name).type
            if pa.types.is_timestamp(field_type) and field_type.tz is None:
                values = [None if v is None else v.replace(tzinfo=datetime.timezone.utc) for v in values]
            columns.append(values)
        rows.extend(zip(*columns))
    return rows


def run(sql):
    session = opteryx.session()
    rows = []
    for morsel in session.execute_to_morsels(sql):
        rows.extend(zip(*[morsel.column(n).to_pylist() for n in morsel.column_names]))
    return rows, session.telemetry


@pytest.fixture(scope="module")
def folder(tmp_path_factory):
    root = tmp_path_factory.mktemp("read_vortex")
    for k in range(3):
        vx.io.write(_table(k), str(root / f"p{k}.vortex"))
    (root / "not_vortex.vortex.txt").write_bytes(b"this is not a vortex file")
    return root


@pytest.fixture(scope="module")
def http_base(folder):
    proc = subprocess.Popen(
        [sys.executable, SERVER, "--root", str(folder), "--port", "0"], stdout=subprocess.PIPE, text=True)
    port = int(proc.stdout.readline().strip().split("port=")[1])
    yield f"http://127.0.0.1:{port}"
    proc.terminate()
    proc.wait()


def _sources(folder):
    return {
        "local": (f"{folder}/p1.vortex", [str(folder / "p1.vortex")]),
        "glob": (f"{folder}/p*.vortex", [str(folder / f"p{k}.vortex") for k in range(3)]),
    }


@pytest.mark.parametrize("form", ["local", "glob", "http"])
def test_every_row_matches_the_reference_reader(folder, http_base, form):
    if form == "http":
        path, files = f"{http_base}/p2.vortex", [str(folder / "p2.vortex")]
    else:
        path, files = _sources(folder)[form]
    got, telemetry = run(f"SELECT * FROM READ_VORTEX('{path}') ORDER BY id")
    assert got == oracle_rows(files)
    assert list(telemetry["scan_sources"].values()) == ["NativeVortexScanSource"]


@pytest.mark.parametrize("form", ["local", "glob", "http"])
def test_projection_filter_and_aggregates_match_the_reference_reader(folder, http_base, form):
    if form == "http":
        path, files = f"{http_base}/p0.vortex", [str(folder / "p0.vortex")]
    else:
        path, files = _sources(folder)[form]
    want = oracle_rows(files)
    i_id, i_small, i_word, i_k = (COLUMNS.index(c) for c in ("id", "small", "word", "k"))

    got, _ = run(f"SELECT word, id FROM READ_VORTEX('{path}') WHERE small < 10 ORDER BY id")
    assert got == [(r[i_word], r[i_id]) for r in want if r[i_small] < 10]

    got, _ = run(f"SELECT COUNT(*), COUNT(k), SUM(small), MAX(k) FROM READ_VORTEX('{path}')")
    ks = [r[i_k] for r in want if r[i_k] is not None]
    assert got == [(len(want), len(ks), sum(r[i_small] for r in want), max(ks))]


def test_a_where_is_pushed_into_the_vortex_scan(folder):
    """Predicates push as they do for a folder of .vortex files: the native scan applies them."""
    got, telemetry = run(f"SELECT id FROM READ_VORTEX('{folder}/p0.vortex') WHERE id < 10 AND small >= 0")
    assert sorted(got) == [(i,) for i in range(10)]
    assert telemetry["optimization_predicate_pushdown_into_scan"] == 2   # one per conjunct
    assert list(telemetry["scan_sources"].values()) == ["NativeVortexScanSource"]


def test_the_relation_alias_names_the_columns(folder):
    got, _ = run(f"SELECT v.id FROM READ_VORTEX('{folder}/p0.vortex') AS v WHERE v.id < 3 ORDER BY v.id")
    assert got == [(0,), (1,), (2,)]


def test_a_glob_over_http_is_refused(http_base):
    with pytest.raises(NotSupportedError, match="glob patterns are not supported for http://"):
        run(f"SELECT * FROM READ_VORTEX('{http_base}/p*.vortex')")


def test_column_aliases_are_refused(folder):
    with pytest.raises(NotSupportedError, match="AS alias"):
        run(f"SELECT * FROM READ_VORTEX('{folder}/p0.vortex') AS v(a, b, c, d, e, f)")


def test_an_unknown_option_is_refused(folder):
    with pytest.raises(InvalidFunctionParameterError):
        run(f"SELECT * FROM READ_VORTEX('{folder}/p0.vortex', ignore_errors => true)")


def test_a_file_that_is_not_vortex_fails_naming_it(folder):
    with pytest.raises(DatasetReadError, match="not_vortex"):
        run(f"SELECT * FROM READ_VORTEX('{folder}/not_vortex.vortex.txt')")


def test_pruned_units_are_cut_on_the_chunk_grid(tmp_path):
    # Rows [57344, 122880) survive (zones 7 to 14): 65,536 rows lying across two chunks, so
    # two units, one per chunk. Cut from the first kept row they would be one, straddling both.
    from draken.interop.vector_sequence import vector_from_sequence
    from draken.morsels.morsel import Morsel
    from opteryx.compiled.http_client import RequestAuth
    from opteryx.operators._operators import VortexScanPlan
    from rugo import vortex

    path = tmp_path / "t.vortex"
    ids = vector_from_sequence(range(200_000), dtype="INT64")
    path.write_bytes(vortex.write_vortex(Morsel.from_vectors(["id"], [ids])))
    at_least, below = 3, 4   # rugo::vortex::PruneOp GtEq, Lt
    plan = VortexScanPlan(
        [str(path)], [""], [0], [""], RequestAuth(), (0.0, 0, 0), ["id"], ["id"], [0], [0], [0], False, 65_536,
        [(0, at_least, [57_344]), (0, below, [122_880])])
    assert plan.total_rows - plan.rows_pruned == 65_536
    assert plan.unit_count == 2


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
