"""
GROUP BY one non-null integer key with only COUNT(*): the packed path (native_group_sinks.hpp,
GBPack).

A worker starts with hash tables. Once a window of them was mostly new keys it appends
{key hash, count} entries instead, and finalize sums them and rebuilds the keys from the
hashes. At 1M entries it samples them: mostly repeats sends it back to the tables for good.
The answer must not depend on which of these a worker went through, nor on a spill part-way.

One worker, so that a 3M-row input reaches every switch. Each test also checks the
`pack_switches` / `pack_returns` counters, so it cannot pass by silently taking the tables.
"""

import os
import subprocess
import sys
import tempfile
import textwrap
from collections import Counter

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "..", ".."))

import pytest

REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))

FILES = 3
ROWS = 1_000_000
TOTAL = FILES * ROWS

# The key columns; _key() mirrors them. repeating_key is spread out so that its range is too
# wide for the direct-array path.
_SQL = """SELECT
 g - 1500000 AS signed_key,
 CAST(g * 1000 + 1000000000 AS UINT32) AS unsigned_key,
 (CASE WHEN g <= 200000 THEN g ELSE g % 40000 END) * 1000003 AS repeating_key,
 CASE WHEN g % 3 = 0 THEN NULL ELSE g END AS nullable_key,
 CASE WHEN g % 100 = 0 THEN g % 700 ELSE g END AS skewed_key
 FROM generate_series({lo}, {hi}) AS g"""


def _key(column, g):
    return {
        "signed_key": g - 1_500_000,
        "unsigned_key": g * 1000 + 1_000_000_000,
        "repeating_key": (g if g <= 200_000 else g % 40_000) * 1_000_003,
        "nullable_key": None if g % 3 == 0 else g,
        "skewed_key": g % 700 if g % 100 == 0 else g,
    }[column]


def _expected(column):
    return Counter(_key(column, g) for g in range(1, TOTAL + 1))


@pytest.fixture(scope="module")
def dataset():
    import opteryx
    import rugo.parquet as rp
    from opteryx.connectors import DiskConnector

    cwd = os.getcwd()
    with tempfile.TemporaryDirectory() as tmp:
        os.chdir(tmp)
        try:
            data_dir = os.path.join(tmp, "ws_packed_count", "t")
            os.makedirs(data_dir)
            for i in range(FILES):
                lo = i * ROWS + 1
                morsels = opteryx.session().execute_to_morsels(_SQL.format(lo=lo, hi=lo + ROWS - 1))
                with open(os.path.join(data_dir, f"part_{i}.parquet"), "wb") as fh:
                    rp.write_parquet_stream(morsels, fh.write)
            opteryx.register_workspace("ws_packed_count", DiskConnector)
            yield "ws_packed_count.t"
        finally:
            os.chdir(cwd)


def _query(sql, workers=1):
    """The rows of `sql`, and how often workers switched to packing and back."""
    import opteryx
    from opteryx import config

    saved = config.MAX_EXECUTION_WORKERS
    config.MAX_EXECUTION_WORKERS = workers
    try:
        session = opteryx.session()
        rows = []
        for m in session.execute_to_morsels(sql):
            rows.extend(zip(*(m.column(name).to_pylist() for name in m.column_names)))
        (gb,) = session.telemetry["groupby_diagnostics"]
        return rows, gb["pack_switches"], gb["pack_returns"]
    finally:
        config.MAX_EXECUTION_WORKERS = saved


def _group_all(dataset, column, workers=1):
    rows, switches, returns = _query(f"SELECT {column}, COUNT(*) FROM {dataset} GROUP BY {column}", workers)
    assert len(rows) == len({k for k, _ in rows}), "a key was emitted twice"
    return dict(rows), switches, returns


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("column", ["signed_key", "unsigned_key", "skewed_key"])
def test_mostly_new_keys_are_packed(dataset, column, workers):
    got, switches, returns = _group_all(dataset, column, workers)
    assert got == _expected(column)
    assert switches >= 1
    assert returns == 0


def test_keys_that_start_repeating_go_back_to_tables(dataset):
    got, switches, returns = _group_all(dataset, "repeating_key")
    assert got == _expected("repeating_key")
    assert (switches, returns) == (1, 1)


def test_a_nullable_key_is_never_packed(dataset):
    got, switches, _ = _group_all(dataset, "nullable_key")
    assert got == _expected("nullable_key")
    assert switches == 0


def test_top_k_by_count(dataset):
    """Seven keys hold every hundredth row; every other key holds one row."""
    expected = _expected("skewed_key")
    sql = f"SELECT skewed_key, COUNT(*) AS c FROM {dataset} GROUP BY skewed_key ORDER BY c DESC"
    rows, switches, _ = _query(f"{sql} LIMIT 7")
    assert switches == 1
    assert sorted(rows) == sorted(expected.most_common(7))
    # The key breaks the tie among the ~3M keys counted once.
    rows, switches, _ = _query(f"{sql}, skewed_key LIMIT 5000")
    assert switches == 1
    assert rows == sorted(expected.items(), key=lambda kv: (-kv[1], kv[0]))[:5000]


def test_least_common_and_having(dataset):
    expected = _expected("skewed_key")
    sql = f"SELECT skewed_key, COUNT(*) AS c FROM {dataset} GROUP BY skewed_key"
    rows, switches, _ = _query(f"{sql} ORDER BY c LIMIT 10")
    assert switches == 1
    assert len(rows) == 10 and all(expected[k] == c == 1 for k, c in rows)
    rows, switches, _ = _query(f"{sql} HAVING COUNT(*) > 1")
    assert switches == 1
    assert sorted(rows) == sorted((k, c) for k, c in expected.items() if c > 1)


def test_spill_while_packing(dataset):
    """A budget the packed entries pass part-way: they become ordinary spilled windows."""
    with tempfile.TemporaryDirectory() as root:
        script = textwrap.dedent(
            f"""
            import os, sys
            os.environ["KVSTORE_LOCATION"] = {root!r}
            sys.path.insert(1, {REPO!r})
            import opteryx
            from opteryx import config
            from opteryx.connectors import DiskConnector

            opteryx.register_workspace("ws_packed_count", DiskConnector)
            config.MAX_EXECUTION_WORKERS = 1
            config.GROUPBY_SPILL_BYTES = 16 * 1024 * 1024
            session = opteryx.session()
            sql = "SELECT signed_key, COUNT(*) FROM {dataset} GROUP BY signed_key"
            keys = []
            for m in session.execute_to_morsels(sql):
                key, count = (m.column(name).to_pylist() for name in m.column_names)
                assert set(count) == {{1}}
                keys.extend(key)
            print("same", sorted(keys) == list(range(1 - 1500000, {TOTAL} + 1 - 1500000)))
            print("units", session.telemetry.get("spill", {{"units_written": 0}})["units_written"])
            print("switches", session.telemetry["groupby_diagnostics"][0]["pack_switches"])
            """
        )
        result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=600)
        assert result.returncode == 0, result.stderr
        got = dict(line.split(" ", 1) for line in result.stdout.strip().splitlines())
        assert got["same"] == "True", result.stdout
        assert int(got["units"]) >= 1, result.stdout
        assert got["switches"] == "1", result.stdout
        leftovers = [f for _, _, files in os.walk(root) for f in files]
        assert leftovers == [], leftovers


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
