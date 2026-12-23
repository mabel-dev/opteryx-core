"""
GROUP BY with only COUNT(*): the packed paths (native_group_sinks.hpp) - GBPack for one
non-null integer key, GBWide for string, nullable and multi-column keys.

A worker starts with hash tables. Once a window of them was mostly new keys it appends
{key hash, count} entries instead, and finalize sums them. GBPack rebuilds the keys from the
hashes; GBWide reads them from rows it kept. At 1M entries a worker samples them: mostly
repeats sends it back to the tables for good.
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

# The key columns; _key() mirrors them. repeating_key and few_key are cycles: morsels arrive in
# any order, and any first two fill a window with mostly new keys while the whole input is
# mostly repeats. They are spread out so that their range is too wide for the direct array.
_SQL = """SELECT
 g - 1500000 AS signed_key,
 CAST(g * 1000 + 1000000000 AS UINT32) AS unsigned_key,
 g % 150000 * 1000003 AS repeating_key,
 CASE WHEN g % 3 = 0 THEN NULL ELSE g END AS nullable_key,
 CASE WHEN g % 100 = 0 THEN g % 700 ELSE g END AS skewed_key,
 CASE WHEN g % 80000 = 0 THEN NULL ELSE g % 80000 * 1000003 END AS few_key,
 CONCAT('https://example.com/a/long/path/', CAST(g AS VARCHAR)) AS long_text,
 CASE WHEN g % 3 = 0 THEN NULL ELSE CAST(g AS VARCHAR) END AS short_text,
 CONCAT('a phrase held by many rows ', CAST(g % 7 AS VARCHAR)) AS common_text,
 CASE WHEN g % 100 = 0 THEN 'the most common phrase of all' ELSE CAST(g AS VARCHAR) END AS skewed_text,
 CAST(g AS DECIMAL(38, 2)) AS decimal_key,
 CONCAT('https://example.com/a/long/path/', CAST(g - CASE WHEN g % 5 = 0 THEN 1 ELSE 0 END AS VARCHAR)) AS paired_text
 FROM generate_series({lo}, {hi}) AS g"""


def _key(column, g):
    return {
        "signed_key": g - 1_500_000,
        "unsigned_key": g * 1000 + 1_000_000_000,
        "repeating_key": g % 150_000 * 1_000_003,
        "nullable_key": None if g % 3 == 0 else g,
        "skewed_key": g % 700 if g % 100 == 0 else g,
        "few_key": None if g % 80_000 == 0 else g % 80_000 * 1_000_003,
        "long_text": f"https://example.com/a/long/path/{g}",
        "short_text": None if g % 3 == 0 else str(g),
        "common_text": f"a phrase held by many rows {g % 7}",
        "skewed_text": "the most common phrase of all" if g % 100 == 0 else str(g),
        "decimal_key": g,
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


def _check_wide(dataset, columns, workers=1):
    """Every group of a string, nullable or multi-column key against the source rows."""
    keys = ", ".join(columns)
    rows, switches, returns = _query(f"SELECT {keys}, COUNT(*) FROM {dataset} GROUP BY {keys}", workers)
    text = [i for i, c in enumerate(columns) if c.endswith("_text")]
    got = {}
    for row in rows:
        key = list(row[:-1])
        for i in text:
            key[i] = key[i].decode() if isinstance(key[i], bytes) else key[i]
        assert tuple(key) not in got, "a key was emitted twice"
        got[tuple(key)] = row[-1]
    assert got == Counter(tuple(_key(c, g) for c in columns) for g in range(1, TOTAL + 1))
    return switches, returns


@pytest.mark.parametrize("workers", [1, 4])
@pytest.mark.parametrize("column", ["signed_key", "unsigned_key", "skewed_key"])
def test_mostly_new_keys_are_packed(dataset, column, workers):
    got, switches, returns = _group_all(dataset, column, workers)
    assert got == _expected(column)
    assert switches >= 1
    assert returns == 0


def test_keys_that_mostly_repeat_go_back_to_tables(dataset):
    got, switches, returns = _group_all(dataset, "repeating_key")
    assert got == _expected("repeating_key")
    assert (switches, returns) == (1, 1)


@pytest.mark.parametrize(
    "columns",
    [
        ["nullable_key"],  # the 128-bit id: GBPack never sees a NULL
        ["long_text"],
        ["short_text"],
        ["decimal_key"],
        ["signed_key", "common_text"],
        ["common_text", "short_text", "nullable_key"],
        ["signed_key", "few_key"],
    ],
    ids="-".join,
)
def test_wide_keys_are_packed(dataset, columns):
    switches, returns = _check_wide(dataset, columns)
    assert (switches, returns) == (1, 0)


def test_wide_keys_with_four_workers(dataset):
    switches, returns = _check_wide(dataset, ["signed_key", "short_text"], workers=4)
    assert switches >= 1
    assert returns == 0


def test_wide_keys_that_mostly_repeat_go_back_to_tables(dataset):
    assert _check_wide(dataset, ["few_key"]) == (1, 1)


def test_wide_top_k_and_having(dataset):
    sql = f"SELECT skewed_text, COUNT(*) AS c FROM {dataset} GROUP BY skewed_text"
    expected = Counter(_key("skewed_text", g) for g in range(1, TOTAL + 1))
    top = ("the most common phrase of all", TOTAL // 100)
    for tail in ("ORDER BY c DESC LIMIT 1", "HAVING COUNT(*) > 1"):
        rows, switches, _ = _query(f"{sql} {tail}")
        assert switches == 1
        assert rows == [top]
    # The key breaks the tie among the ~3M keys counted once.
    rows, switches, _ = _query(f"{sql} ORDER BY c DESC, skewed_text LIMIT 5000")
    assert switches == 1
    assert rows == sorted(expected.items(), key=lambda kv: (-kv[1], kv[0]))[:5000]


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


@pytest.mark.parametrize("keys", ["signed_key", "signed_key, short_text"])
def test_spill_while_packing(dataset, keys):
    """A budget the packed entries pass part-way: later rows go to disk."""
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
            sql = "SELECT {keys}, COUNT(*) FROM {dataset} GROUP BY {keys}"
            keys = []
            for m in session.execute_to_morsels(sql):
                key, *text, count = (m.column(name).to_pylist() for name in m.column_names)
                assert set(count) == {{1}}
                for column in text:
                    for k, t in zip(key, column):
                        g = k + 1500000
                        assert t == (None if g % 3 == 0 else str(g)), (k, t)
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


def test_spill_keeps_only_the_entries_rows(dataset):
    """Every fifth row repeats the key before it, so an entry's rows are ~80% of a morsel's: copied
    out only once half the budget is held."""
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
            config.GROUPBY_SPILL_BYTES = 64 * 1024 * 1024
            session = opteryx.session()
            got = []
            for m in session.execute_to_morsels("SELECT paired_text, COUNT(*) FROM {dataset} GROUP BY paired_text"):
                got.extend(zip(*(m.column(name).to_pylist() for name in m.column_names)))
            want = [(f"https://example.com/a/long/path/{{g}}", 2 if g % 5 == 4 else 1)
                    for g in range(1, {TOTAL} + 1) if g % 5 != 0]
            print("same", sorted(got) == sorted(want))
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


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
