"""
Ungrouped COUNT(DISTINCT) append-then-dedup (docs/UNGROUPED_COUNT_DISTINCT_APPEND_DEDUP_DESIGN.md).

A worker starts with hash sets. Once they hold 65,536 ids that were mostly new it appends
ids to buffers instead, and finalize dedups them. At 1M buffered ids it samples the
buffers: mostly repeats sends it back to the sets for good. The answer must not depend on
which of these a worker went through, nor on a spill part-way.

One worker, so that a 3M-row input is enough to reach every switch. Every expected count is
known from the way the column is built.
"""

import os
import subprocess
import sys
import tempfile
import textwrap

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "..", ".."))

REPO = os.path.join(os.path.dirname(__file__), "..", "..")

_ROWS = 3_000_000
_SOURCE = (
    "("
    + " UNION ALL ".join(
        f"SELECT s FROM generate_series({lo + 1}, {lo + 500000}) AS s" for lo in range(0, _ROWS, 500_000)
    )
    + ") AS r"
)

# operand -> distinct values
_UNIQUE = "s"
_WITH_NULLS = "CASE WHEN s % 3 = 0 THEN NULL ELSE s END"
# New at first, then 0..999 over and over, then new again: append, back to the sets, stay.
_TURNS_TO_REPEATS = "CASE WHEN s <= 200000 OR s > 2900000 THEN s ELSE s % 1000 END"
_OPERANDS = {
    _UNIQUE: _ROWS,
    _WITH_NULLS: 2_000_000,
    _TURNS_TO_REPEATS: 300_001,
    # String ids are 128-bit.
    f"CAST({_UNIQUE} AS VARCHAR)": _ROWS,
    f"CAST({_WITH_NULLS} AS VARCHAR)": 2_000_000,
    f"CAST({_TURNS_TO_REPEATS} AS VARCHAR)": 300_001,
    # Never mostly new: the sets throughout.
    "s % 1000": 1_000,
}
_SQL = "SELECT " + ", ".join(f"COUNT(DISTINCT {operand})" for operand in _OPERANDS) + f" FROM {_SOURCE}"
_EXPECTED = tuple(_OPERANDS.values())


def _run(workers):
    import opteryx
    from opteryx import config

    saved = config.MAX_EXECUTION_WORKERS
    config.MAX_EXECUTION_WORKERS = workers
    try:
        session = opteryx.session()
        rows = [tuple(m[i]) for m in session.execute_to_morsels(_SQL) for i in range(m.num_rows)]
        assert session.telemetry.get("native_engine_dop") == workers
        return rows
    finally:
        config.MAX_EXECUTION_WORKERS = saved


def test_one_worker_through_every_switch():
    assert _run(1) == [_EXPECTED]


def test_several_workers_mix_sets_and_buffers():
    assert _run(4) == [_EXPECTED]


def test_spill_while_appending():
    """A budget the sets alone stay under and the buffers pass: ids are spilled from buffers."""
    with tempfile.TemporaryDirectory() as root:
        script = textwrap.dedent(
            f"""
            import os, sys
            os.environ["KVSTORE_LOCATION"] = {root!r}
            sys.path.insert(1, {REPO!r})
            import opteryx
            from opteryx import config

            config.MAX_EXECUTION_WORKERS = 1
            config.GROUPBY_SPILL_BYTES = 48 * 1024 * 1024
            session = opteryx.session()
            rows = [tuple(m[i]) for m in session.execute_to_morsels({_SQL!r}) for i in range(m.num_rows)]
            print("same", rows == [{_EXPECTED!r}])
            print("units", session.telemetry.get("spill", {{"units_written": 0}})["units_written"])
            """
        )
        result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=600)
        assert result.returncode == 0, result.stderr
        got = dict(line.split(" ", 1) for line in result.stdout.strip().splitlines())
        assert got["same"] == "True", result.stdout
        assert int(got["units"]) >= 1, result.stdout
        leftovers = [f for _, _, files in os.walk(root) for f in files]
        assert leftovers == [], leftovers


if __name__ == "__main__":  # pragma: no cover
    test_one_worker_through_every_switch()
    test_several_workers_mix_sets_and_buffers()
    test_spill_while_appending()
    print("okay")
