"""DISTINCT over one dictionary-encoded key, probed once per code.

When the only DISTINCT key arrives compressed with at least two rows per distinct value,
DistinctSink probes each dictionary code once, at its first row, instead of every row
(native_group_sinks.hpp, `dict_path`). Every test checks the answer against plain-Python
ground truth AND the `distinct_dict_morsels` counter, so a test cannot pass by silently
taking the per-row path.
"""
import os
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

import pytest

import opteryx
import rugo.parquet as rp
from opteryx.connectors import DiskConnector

FILES = 3
ROWS = 20_000

# k: 37 inline strings, '' for one residue, NULL every 17th row. nn: k's shape, no NULLs.
# w: 5,000 strings over 12 bytes (ids from the arena). u: unique per row (per-row path).
# n: 37 integers (64-bit ids). k is built with || because the writer stores a CASE result
# plain, which arrives dense. Formulas are mirrored by _row().
_SQL = """SELECT
 REPLACE('k' || CAST(CASE WHEN g % 17 = 0 THEN NULL ELSE (g * 69069) % 37 END AS VARCHAR), 'k0', '') AS k,
 CONCAT('n', CAST((g * 69069) % 37 AS VARCHAR)) AS nn,
 CONCAT('a-long-dictionary-value-', CAST((g * 7919) % 5000 AS VARCHAR)) AS w,
 CONCAT('unique-', CAST(g AS VARCHAR)) AS u,
 (g * 69069) % 37 AS n,
 g AS g
 FROM generate_series({lo}, {hi}) AS g"""


def _row(g):
    r = (g * 69069) % 37
    return {
        "k": None if g % 17 == 0 else ("" if r == 0 else f"k{r}"),
        "nn": f"n{r}",
        "w": f"a-long-dictionary-value-{(g * 7919) % 5000}",
        "u": f"unique-{g}",
        "n": r,
    }


@pytest.fixture(scope="module")
def dataset():
    cwd = os.getcwd()
    with tempfile.TemporaryDirectory() as tmp:
        os.chdir(tmp)
        try:
            data_dir = os.path.join(tmp, "ws_distinct_dict", "t")
            os.makedirs(data_dir)
            for i in range(FILES):
                lo = i * ROWS + 1
                morsels = opteryx.session().execute_to_morsels(_SQL.format(lo=lo, hi=lo + ROWS - 1))
                with open(os.path.join(data_dir, f"part_{i}.parquet"), "wb") as fh:
                    rp.write_parquet_stream(morsels, fh.write)
            opteryx.register_workspace("ws_distinct_dict", DiskConnector)
            yield "ws_distinct_dict.t"
        finally:
            os.chdir(cwd)


def _query(sql):
    """The rows of `sql`, and how many morsels DISTINCT probed once per code."""
    session = opteryx.session()
    rows = [m[i] for m in session.execute_to_morsels(sql) for i in range(m.num_rows)]
    return rows, sum(g["distinct_dict_morsels"] for g in session.telemetry["groupby_diagnostics"])


def _assert_distinct(rows, want):
    got = [r[0] for r in rows]
    assert len(got) == len(set(got)), "a value was emitted twice"
    assert set(got) == want


@pytest.mark.parametrize("column", ["k", "nn", "w"])
def test_distinct_dictionary_strings(dataset, column):
    rows, fired = _query(f"SELECT DISTINCT {column} FROM {dataset}")
    assert fired > 0, "the per-code probe never ran - the test proves nothing"
    _assert_distinct(rows, {_row(g)[column] for g in range(1, FILES * ROWS + 1)})


def test_distinct_group_by_without_aggregates(dataset):
    rows, fired = _query(f"SELECT k FROM {dataset} GROUP BY k")
    assert fired > 0
    _assert_distinct(rows, {_row(g)["k"] for g in range(1, FILES * ROWS + 1)})


def test_distinct_filter_leaves_unused_codes(dataset):
    """A filter keeps the whole dictionary: values with no surviving row must not appear."""
    rows, fired = _query(f"SELECT DISTINCT nn FROM {dataset} WHERE n < 5")
    assert fired > 0
    _assert_distinct(rows, {f"n{r}" for r in range(5)})


def test_distinct_dictionary_integers(dataset):
    rows, fired = _query(f"SELECT DISTINCT n FROM {dataset}")
    assert fired > 0
    _assert_distinct(rows, set(range(37)))


def test_distinct_on_keeps_a_whole_source_row(dataset):
    """The kept row's other columns come from the row its key was probed at."""
    rows, fired = _query(f"SELECT DISTINCT ON (k) k, nn, w, u FROM {dataset}")
    assert fired > 0
    _assert_distinct(rows, {_row(g)["k"] for g in range(1, FILES * ROWS + 1)})
    for k, nn, w, u in rows:
        source = _row(int(u.removeprefix("unique-")))
        assert (k, nn, w) == (source["k"], source["nn"], source["w"])


def test_distinct_unique_strings_stay_per_row(dataset):
    rows, fired = _query(f"SELECT DISTINCT u FROM {dataset}")
    assert fired == 0
    _assert_distinct(rows, {_row(g)["u"] for g in range(1, FILES * ROWS + 1)})


def test_distinct_two_keys_stay_per_row(dataset):
    rows, fired = _query(f"SELECT DISTINCT k, nn FROM {dataset}")
    assert fired == 0
    got = [tuple(r) for r in rows]
    assert len(got) == len(set(got))
    assert set(got) == {(_row(g)["k"], _row(g)["nn"]) for g in range(1, FILES * ROWS + 1)}


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
