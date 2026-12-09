"""
Ungrouped COUNT(DISTINCT) under GROUPBY_SPILL_BYTES (fleet OOM, 2026-12-09).

An ungrouped COUNT(DISTINCT) holds one value-hash set per worker per aggregate,
~42 B per distinct value; an 18-column profile of a 397M-row table needed ~39 GB and
OOM-killed every fleet node it ran on. Past the budget the workers now write their sets
to spill and finalize unions them one hash partition at a time — the answer must be the
in-memory answer exactly. With spill unconfigured, passing the budget fails loud.

KVSTORE_LOCATION is read at import, so the spilling case runs in a subprocess.
"""

import os
import subprocess
import sys
import tempfile
import textwrap

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "..", ".."))

REPO = os.path.join(os.path.dirname(__file__), "..", "..")

# 2M rows: s is unique (2M distinct), k has 100,003 distinct values plus NULLs, and
# s % 7 has 7 — high, middle and low cardinality in one statement, with NULLs.
_SOURCE = (
    "(SELECT s, CASE WHEN s % 97 = 0 THEN NULL "
    "ELSE CAST((s * 7919) % 100003 AS VARCHAR) END AS k FROM ("
    + " UNION ALL ".join(
        f"SELECT s FROM generate_series({lo + 1}, {lo + 400000}) AS s"
        for lo in range(0, 2_000_000, 400_000)
    )
    + ") AS r) AS u"
)
_SQL = (
    "SELECT COUNT(*), COUNT(DISTINCT s), COUNT(DISTINCT k), COUNT(DISTINCT s % 7), "
    "COUNT(DISTINCT *), SUM(DISTINCT s % 7) FROM " + _SOURCE
)


def test_spilled_count_distinct_matches_in_memory():
    with tempfile.TemporaryDirectory() as root:
        script = textwrap.dedent(
            f"""
            import os, sys
            os.environ["KVSTORE_LOCATION"] = {root!r}
            sys.path.insert(1, {REPO!r})
            import opteryx
            from opteryx import config

            def run(budget):
                config.GROUPBY_SPILL_BYTES = budget
                session = opteryx.session()
                rows = []
                for m in session.execute_to_morsels({_SQL!r}):
                    rows.extend(repr(m[i]) for i in range(m.num_rows))
                spill = session.telemetry.get("spill", {{"units_written": 0}})
                return rows, spill["units_written"]

            expected, ref_units = run(1 << 40)
            got, units = run(1024 * 1024)
            print("ref_units", ref_units)
            print("units", units)
            print("same", got == expected)
            print("answer", expected[0])
            """
        )
        result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=600)
        assert result.returncode == 0, result.stderr
        got = dict(line.split(" ", 1) for line in result.stdout.strip().splitlines())
        assert got["ref_units"] == "0", result.stdout
        # The point of the test: the distinct sets actually went to disk.
        assert int(got["units"]) >= 1, result.stdout
        assert got["same"] == "True", result.stdout
        # COUNT(*), s unique, k (NULL excluded), s % 7, whole rows, SUM over 0..6.
        assert "2000000" in got["answer"] and "100003" in got["answer"], result.stdout
        leftovers = [f for _, _, files in os.walk(root) for f in files]
        assert leftovers == [], leftovers


def test_count_distinct_past_budget_without_spill_fails_loud():
    import opteryx
    from opteryx import config

    saved_budget, saved_root = config.GROUPBY_SPILL_BYTES, config.KVSTORE_LOCATION
    config.GROUPBY_SPILL_BYTES = 1024 * 1024
    config.KVSTORE_LOCATION = ""
    try:
        raised = None
        try:
            for _ in opteryx.session().execute_to_morsels(_SQL):
                pass
        except Exception as err:  # the engine's error type is not the contract here
            raised = str(err)
        assert raised is not None and "COUNT(DISTINCT)" in raised and "GROUPBY_SPILL_BYTES" in raised, raised
    finally:
        config.GROUPBY_SPILL_BYTES, config.KVSTORE_LOCATION = saved_budget, saved_root


if __name__ == "__main__":  # pragma: no cover
    test_spilled_count_distinct_matches_in_memory()
    test_count_distinct_past_budget_without_spill_fails_loud()
    print("okay")
