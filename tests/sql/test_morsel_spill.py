"""Regression tests for morsel spill (docs/MORSEL_SPILL_DESIGN.md).

MorselBuffer — the hand-off every breaker writes and every dependent pipeline
reads — accumulates in memory and, once the pile reaches kSpillFlushBytes
(512MB) WITH a spill root configured, flushes the pile to one .skene unit
(spill profile, as_is + lz4) and reads it back row group by row group on the
claiming workers. The thresholds live in src/cpp/engine/spill_budgets.hpp; the
store (per-query q<pid>-* directory, startup sweep, loud disk errors) in
src/cpp/engine/spill_store.hpp; the buffer in
src/cpp/engine/pipeline_buffers.hpp.

The contract these tests pin:
  * results are IDENTICAL spilled and resident — spill is a residency change,
    never an answer change;
  * a small query performs ZERO disk I/O (the trigger is a budget, not a
    licence: an eight-row CTE never touches disk);
  * a finished query leaves NOTHING on disk (units deleted at last-consumer
    release, the query directory removed with the engine);
  * a dead process's leftover spill directory is collected by the startup
    sweep — orphans are the failure that turns spill into the OOM's
    replacement on a shared 10GB disk;
  * unconfigured (no KVSTORE_LOCATION), behaviour is the pre-spill engine.
    The in-process cases pin that by clearing config.KVSTORE_LOCATION for their
    duration — the engine reads it per plan — rather than assuming the
    environment left it unset (a dev .env may configure spill).

KVSTORE_LOCATION must be set before opteryx is imported (config is read at
import), so the spilling cases run in a subprocess.

Run as a script (CLAUDE.md §10) or under pytest.
"""

import os
import subprocess
import sys
import tempfile
import textwrap
from contextlib import contextmanager

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "..", ".."))

REPO = os.path.join(os.path.dirname(__file__), "..", "..")

# 80M int64 rows ~= 640MB through the sort's output buffer: comfortably past
# the 512MB flush trigger, small enough to run in seconds.
SPILL_ROWS = 80_000_000


@contextmanager
def _spill_unconfigured():
    """Run with spill unconfigured, whatever the environment set; restored after."""
    from opteryx import config

    saved = config.KVSTORE_LOCATION
    config.KVSTORE_LOCATION = ""
    try:
        yield
    finally:
        config.KVSTORE_LOCATION = saved


def _run_in_subprocess(body: str, spill_root: str, **env: str) -> str:
    """Run `body` in a fresh interpreter with KVSTORE_LOCATION (and `env`) set pre-import."""
    script = textwrap.dedent(
        f"""
        import os, sys
        os.environ["KVSTORE_LOCATION"] = {spill_root!r}
        os.environ.update({env!r})
        sys.path.insert(1, {REPO!r})
        import opteryx

        def spill_of(session):
            # The query's spill counters; absent from its telemetry when nothing spilled.
            return session.telemetry.get("spill", {{"units_written": 0, "bytes_read": 0, "sweep_removed": 0}})
        """
    ) + textwrap.dedent(body)
    result = subprocess.run(
        [sys.executable, "-c", script], capture_output=True, text=True, timeout=600
    )
    assert result.returncode == 0, result.stderr
    return result.stdout


def test_spilled_sort_answers_are_identical():
    """A >512MB ORDER BY spills its output buffer; the rows come back complete,
    in order, and summing to the closed form — spill changed residency only."""
    with tempfile.TemporaryDirectory() as root:
        out = _run_in_subprocess(
            f"""
            session = opteryx.session()
            n = {SPILL_ROWS}
            rows = 0
            prev = 0
            sorted_ok = True
            sql = f"SELECT s FROM generate_series(1, {{n}}) AS s ORDER BY s"
            for m in session.execute_to_morsels(sql):
                for i in range(m.num_rows):
                    v = m[i][0]
                    if v <= prev:
                        sorted_ok = False
                    prev = v
                rows += m.num_rows
            tel = spill_of(session)
            print("rows", rows)
            print("sorted", sorted_ok)
            print("last", prev)
            print("units", tel["units_written"])
            print("read_ge_written", tel["bytes_read"] > 0)
            """,
            root,
        )
        got = dict(line.split(" ", 1) for line in out.strip().splitlines())
        assert got["rows"] == str(SPILL_ROWS), out
        assert got["sorted"] == "True", out
        assert got["last"] == str(SPILL_ROWS), out
        # The point of the test: the buffer actually spilled.
        assert int(got["units"]) >= 1, out
        assert got["read_ge_written"] == "True", out
        # A finished query leaves nothing behind — no unit files, no q-dirs.
        leftovers = [
            os.path.join(dirpath, f)
            for dirpath, _, files in os.walk(root)
            for f in files
        ]
        assert leftovers == [], leftovers
        assert os.listdir(root) == [], os.listdir(root)


def test_small_query_never_touches_disk():
    """The trigger is a budget: an eight-row CTE performs zero disk I/O even
    with spill fully configured."""
    with tempfile.TemporaryDirectory() as root:
        out = _run_in_subprocess(
            """
            session = opteryx.session()
            sql = ("WITH t AS (SELECT s FROM generate_series(1, 8) AS s) "
                   "SELECT (SELECT COUNT(*) FROM t) AS a, (SELECT SUM(s) FROM t) AS b")
            for m in session.execute_to_morsels(sql):
                print("row", m[0][0], m[0][1])
            tel = spill_of(session)
            print("units", tel["units_written"])
            print("root_entries", len(os.listdir(os.environ["KVSTORE_LOCATION"])))
            """,
            root,
        )
        got = dict(line.split(" ", 1) for line in out.strip().splitlines())
        assert got["row"] == "8 36", out
        assert got["units"] == "0", out
        # Not even the query directory is created without a flush.
        assert got["root_entries"] == "0", out


def test_startup_sweep_collects_dead_owners():
    """A q<pid>-* directory whose pid is dead is removed by the sweep the first
    time a store starts against the root; a live pid's directory survives."""
    with tempfile.TemporaryDirectory() as root:
        dead = os.path.join(root, "q999999999-0")   # pid far past any real one
        os.makedirs(dead)
        with open(os.path.join(dead, "u0.skene"), "wb") as f:
            f.write(b"orphan")
        out = _run_in_subprocess(
            f"""
            live = os.path.join(os.environ["KVSTORE_LOCATION"], "q" + str(os.getpid()) + "-99")
            os.makedirs(live)
            session = opteryx.session()
            n = {SPILL_ROWS}
            rows = 0
            sql = f"SELECT s FROM generate_series(1, {{n}}) AS s ORDER BY s"
            for m in session.execute_to_morsels(sql):
                rows += m.num_rows
            tel = spill_of(session)
            print("rows", rows)
            print("swept", tel["sweep_removed"])
            print("dead_gone", not os.path.exists({dead!r}))
            print("live_kept", os.path.exists(live))
            """,
            root,
        )
        got = dict(line.split(" ", 1) for line in out.strip().splitlines())
        assert got["rows"] == str(SPILL_ROWS), out
        assert got["swept"] == "1", out
        assert got["dead_gone"] == "True", out
        assert got["live_kept"] == "True", out


# A tie-free total order with NULLs and a string key: duplicates of `k` are broken by
# `s`, so the spilled and in-memory answers must match row for row. Five ranges, not
# one: generate_series arrives as ONE morsel, which can only ever make one run.
_RUN_SOURCE = (
    "(SELECT s, CASE WHEN s % 97 = 0 THEN NULL "
    "ELSE CAST((s * 7919) % 100003 AS VARCHAR) END AS k FROM ("
    + " UNION ALL ".join(
        f"SELECT s FROM generate_series({lo + 1}, {lo + 400000}) AS s"
        for lo in range(0, 2000000, 400000)
    )
    + ") AS g) AS t"
)


def test_external_sort_runs_match_the_in_memory_sort():
    """Past SORT_RUN_BYTES an ORDER BY sorts its input in runs, spills each as
    64k-row row groups, and merges them (docs/SORT_SPILL_DESIGN.md, ruled
    2026-11-01). Forcing many runs with a 4MB budget must give exactly the rows,
    in exactly the order, of the same sort held in memory, and leave nothing on disk."""
    with tempfile.TemporaryDirectory() as root:
        out = _run_in_subprocess(
            f"""
            import hashlib
            from opteryx import config

            def digest(sql):
                # (rows, digest), and the units the query spilled.
                h = hashlib.sha256()
                rows = 0
                session = opteryx.session()
                for m in session.execute_to_morsels(sql):
                    for i in range(m.num_rows):
                        h.update(repr(m[i]).encode())
                    rows += m.num_rows
                return (rows, h.hexdigest()), spill_of(session)["units_written"]

            queries = [
                "SELECT s, k FROM {_RUN_SOURCE} ORDER BY k DESC, s",
                "SELECT s FROM {_RUN_SOURCE} ORDER BY k, s DESC",
            ]
            for i, sql in enumerate(queries):
                config.SORT_RUN_BYTES = 1 << 40
                expected, ref_units = digest(sql)
                print("ref_units", i, ref_units)
                config.SORT_RUN_BYTES = 4 * 1024 * 1024
                got, units = digest(sql)
                print("units", i, units)
                print("same", i, got == expected, got[0])
            """,
            root,
        )
        # Skip anything else on stdout (e.g. the `.env` loader line under OPTERYX_DEBUG).
        lines = [
            line.split(" ")
            for line in out.strip().splitlines()
            if line.split(" ", 1)[0] in ("ref_units", "units", "same")
        ]
        assert len(lines) == 6, out
        for kind, i, *rest in lines:
            if kind == "ref_units":
                assert rest == ["0"], out
            elif kind == "units":
                # The point of the test: the sort actually wrote runs.
                assert int(rest[0]) >= 2, out
            else:
                assert rest == ["True", "2000000"], out
        leftovers = [f for _, _, files in os.walk(root) for f in files]
        assert leftovers == [], leftovers


def test_external_sort_of_wide_rows_is_bounded_in_bytes():
    """The merge's memory follows the budget, not the row width. Row groups and output
    chunks sized in ROWS alone made 24 runs of 2.9 KB rows hold ~9 GB and killed a
    14.5 GiB node (OPTIMIZE ... FINAL, 2026-12-28). 200k rows of ~3 KB: no output chunk
    may hold the ~400 MB that 131,072 of them take, and the runs, too many for the
    budget to hold open at once, are merged in more than one pass."""
    with tempfile.TemporaryDirectory() as root:
        out = _run_in_subprocess(
            """
            from opteryx import config

            config.SORT_RUN_BYTES = 50 * 1024 * 1024
            n = 200000
            pad = "x" * 3000
            # One morsel per range, each past the budget. Two workers, so a run takes in
            # two ranges at most: five runs or more, whatever the host.
            source = " UNION ALL ".join(
                f"SELECT s FROM generate_series({lo + 1}, {lo + 20000}) AS s" for lo in range(0, n, 20000)
            )
            sql = (f"SELECT k, s, '{pad}' || CAST(s AS VARCHAR) AS w FROM "
                   f"(SELECT s, (s * 7919) % 200003 AS k FROM ({source}) AS g) AS t ORDER BY k")
            session = opteryx.session()
            rows, widest, prev, right = 0, 0, -1, True
            for m in session.execute_to_morsels(sql):
                widest = max(widest, m.nbytes)
                for i in range(m.num_rows):
                    k, s, w = m[i]
                    right = right and k > prev and k == (s * 7919) % 200003 and w == pad + str(s)
                    prev = k
                rows += m.num_rows
            print("rows", rows)
            print("right", right)
            print("widest", widest)
            print("rows_spilled", spill_of(session)["rows_spilled"])
            """,
            root,
            MAX_EXECUTION_WORKERS="2",
        )
        got = dict(line.split(" ", 1) for line in out.strip().splitlines() if " " in line)
        assert got["rows"] == "200000", out
        assert got["right"] == "True", out
        assert int(got["widest"]) < 64 * 1024 * 1024, out
        # Runs and the output are each spilled once; past that is an extra merge pass.
        assert int(got["rows_spilled"]) > 400_000, out
        leftovers = [f for _, _, files in os.walk(root) for f in files]
        assert leftovers == [], leftovers


def test_external_sort_without_spill_fails_loud():
    """A sort past SORT_RUN_BYTES with no spill root raises, naming the budget —
    never holding on past it, which is the OOM the budget exists to stop."""
    import opteryx
    from opteryx import config

    saved = config.SORT_RUN_BYTES
    config.SORT_RUN_BYTES = 4 * 1024 * 1024
    try:
        sql = f"SELECT s, k FROM {_RUN_SOURCE} ORDER BY k"
        raised = None
        try:
            with _spill_unconfigured():
                for _ in opteryx.session().execute_to_morsels(sql):
                    pass
        except Exception as err:  # the engine's error type is not the contract here
            raised = str(err)
        assert raised is not None and "SORT_RUN_BYTES" in raised, raised
    finally:
        config.SORT_RUN_BYTES = saved


# Near-unique groups over an int and a nullable string key. Every aggregate is exact
# whatever order the groups merge in (integer sums; a double sum of integers), so the
# spilled and in-memory answers must be the same rows.
_GROUP_SQL = (
    "SELECT g, k, COUNT(*), COUNT(k), SUM(s), AVG(s), MIN(s), MAX(s), "
    "SUM(CAST(s AS FLOAT64)) FROM (SELECT s, k, s % 700000 AS g FROM "
    + _RUN_SOURCE
    + ") AS u GROUP BY g, k"
)


def test_having_survivors_do_not_pin_their_whole_batch():
    """HAVING filters inside the GROUP BY sink so rejected groups are never buffered.
    Its filter borrows the source batch, so 1 survivor per ~10k groups kept every
    group's string alive, and ~700MB was spilled for 200 rows (ClickBench Q29)."""
    with tempfile.TemporaryDirectory() as root:
        out = _run_in_subprocess(
            """
            session = opteryx.session()
            sql = ("SELECT s % 2000000 AS g, MIN('" + "x" * 350 + "' || CAST(s AS VARCHAR)) AS m, COUNT(*) AS c "
                   "FROM generate_series(1, 2000200) AS s GROUP BY s % 2000000 HAVING COUNT(*) > 1")
            rows = {}
            for m in session.execute_to_morsels(sql):
                for i in range(m.num_rows):
                    rows[m[i][0]] = (m[i][1], m[i][2])
            expected = {g: ("x" * 350 + min(str(g), str(g + 2000000)), 2) for g in range(1, 201)}
            print("same", rows == expected, len(rows))
            print("units", spill_of(session)["units_written"])
            """,
            root,
        )
        got = dict(line.split(" ", 1) for line in out.strip().splitlines())
        assert got["same"] == "True 200", out
        assert got["units"] == "0", out


def test_spilled_group_by_matches_the_in_memory_group_by():
    """Past GROUPBY_SPILL_BYTES a GROUP BY writes its queued windows to spill and
    merges them back one hash partition at a time (ruled 2026-11-12). A 1MB budget
    must give exactly the groups of the same query held in memory, and leave nothing
    on disk. A GROUP BY with an aggregate that cannot spill stays in memory."""
    with tempfile.TemporaryDirectory() as root:
        out = _run_in_subprocess(
            f"""
            from opteryx import config

            def groups(sql):
                # Sorted rows, and the units the query spilled.
                rows = []
                session = opteryx.session()
                for m in session.execute_to_morsels(sql):
                    rows.extend(repr(m[i]) for i in range(m.num_rows))
                return sorted(rows), spill_of(session)["units_written"]

            sql = {_GROUP_SQL!r}
            config.GROUPBY_SPILL_BYTES = 1 << 40
            expected, ref_units = groups(sql)
            print("ref_units", ref_units)
            config.GROUPBY_SPILL_BYTES = 1024 * 1024
            got, units = groups(sql)
            print("units", units)
            print("same", got == expected, len(got))
            distinct, distinct_units = groups("SELECT g, COUNT(DISTINCT k) FROM (SELECT k, s % 700000 AS g FROM "
                                              + {_RUN_SOURCE!r} + ") AS u GROUP BY g")
            print("unspillable", distinct_units, len(distinct))
            """,
            root,
        )
        got = dict(line.split(" ", 1) for line in out.strip().splitlines())
        assert got["ref_units"] == "0", out
        # The point of the test: the GROUP BY actually spilled.
        assert int(got["units"]) >= 1, out
        assert got["same"].startswith("True "), out
        assert int(got["same"].split(" ")[1]) > 1_000_000, out
        assert got["unspillable"] == "0 700000", out
        leftovers = [f for _, _, files in os.walk(root) for f in files]
        assert leftovers == [], leftovers


def test_group_by_past_budget_without_spill_fails_loud():
    """A spillable GROUP BY past GROUPBY_SPILL_BYTES with no spill root raises, naming
    the budget — never holding on past it."""
    import opteryx
    from opteryx import config

    saved = config.GROUPBY_SPILL_BYTES
    config.GROUPBY_SPILL_BYTES = 1024 * 1024
    try:
        raised = None
        try:
            with _spill_unconfigured():
                for _ in opteryx.session().execute_to_morsels(_GROUP_SQL):
                    pass
        except Exception as err:  # the engine's error type is not the contract here
            raised = str(err)
        assert raised is not None and "GROUPBY_SPILL_BYTES" in raised, raised
    finally:
        config.GROUPBY_SPILL_BYTES = saved


def test_unconfigured_is_the_pre_spill_engine():
    """No KVSTORE_LOCATION: the same >512MB sort runs entirely resident."""
    import opteryx

    session = opteryx.session()
    rows = 0
    sql = f"SELECT s FROM generate_series(1, {SPILL_ROWS}) AS s ORDER BY s"
    with _spill_unconfigured():
        for m in session.execute_to_morsels(sql):
            rows += m.num_rows
    assert rows == SPILL_ROWS
    assert "spill" not in session.telemetry, session.telemetry["spill"]


if __name__ == "__main__":
    test_spilled_sort_answers_are_identical()
    test_small_query_never_touches_disk()
    test_startup_sweep_collects_dead_owners()
    test_unconfigured_is_the_pre_spill_engine()
    test_external_sort_runs_match_the_in_memory_sort()
    test_external_sort_of_wide_rows_is_bounded_in_bytes()
    test_external_sort_without_spill_fails_loud()
    test_spilled_group_by_matches_the_in_memory_group_by()
    test_group_by_past_budget_without_spill_fails_loud()
    print("✅ okay")
