"""dev/gui: the write guard, the history, and choosing what a benchmark run is compared with."""

import http.client
import os
import sys
import threading
import time
from http.server import ThreadingHTTPServer

import pytest

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "..", "..", "..", "dev", "gui"))

import bench
import core


@pytest.fixture(autouse=True)
def engine(monkeypatch, tmp_path):
    import opteryx

    # The real binding points at the live catalog; $planets and local files need none of it.
    monkeypatch.setattr(core, "engine", lambda: opteryx)
    monkeypatch.setattr(core, "HISTORY", str(tmp_path / "history.db"))


@pytest.mark.parametrize(
    "sql, change",
    [
        ("SELECT 1", None),
        ("SHOW COLUMNS FROM $planets", None),
        ("SHOW FUNCTIONS", None),
        ("EXPLAIN SELECT 1", None),
        ("SET @x = 1; SELECT @x", None),
        ("SELECT 'DELETE FROM a.b.c'", None),
        ("DELETE FROM a.b.c", "DELETE"),
        ("/* tidy */ DROP TABLE a.b.c", "DROP"),
        ("SELECT 1; DROP TABLE a.b.c", "DROP"),
        ("EXPLAIN ANALYZE DELETE FROM a.b.c", "DELETE"),
        ("CREATE TABLE a.b.c AS SELECT 1", "CREATE"),
        ("OPTIMIZE TABLE a.b.c", "OPTIMIZE"),
    ],
)
def test_only_statements_that_change_something_need_agreement(sql, change):
    assert core.changes(sql) == change


def test_a_change_does_not_run_or_reach_history_without_agreement():
    with pytest.raises(core.NeedsConfirmation):
        core.run("DROP TABLE a.b.c", "window")
    assert core.past() == []


def test_rows_stop_at_the_limit(monkeypatch):
    monkeypatch.setattr(core, "MAX_ROWS", 3)
    cut = core.run("SELECT id FROM $planets", "window")
    assert (len(cut["rows"]), cut["more"], cut["status"]) == (3, True, "ok")
    whole = core.run("SELECT id FROM $planets LIMIT 3", "window")
    assert (len(whole["rows"]), whole["more"]) == (3, False)


def test_history_holds_each_sql_once_with_its_latest_outcome():
    core.run("SELECT id FROM $planets", "window")
    core.run("SELECT nme FROM $planets", "terminal")
    core.run("SELECT id FROM $planets", "terminal")
    latest, failed = core.past()
    assert (latest["sql"], latest["times"], latest["row_count"]) == ("SELECT id FROM $planets", 2, 9)
    assert (failed["status"], failed["outcome"]) == ("failed", "Failed")
    assert [entry["id"] for entry in core.past("NME")] == [failed["id"]]
    assert core.past_sql(latest["id"]) == "SELECT id FROM $planets"


def test_a_cancelled_query_is_recorded_as_stopped():
    result = core.run("SELECT id FROM $planets", "window", on_start=lambda session: session.cancel())
    assert result["status"] == "stopped"
    assert core.past()[0]["outcome"] == "Stopped"


def write_run(root, commit, time, rows):
    folder = root / "ssb" / "results"
    folder.mkdir(parents=True, exist_ok=True)
    lines = ["scale,query,status,elapsed_ms,duckdb_min_ms"] + [f"1,{row}" for row in rows]
    (folder / f"{commit}-{time}.csv").write_text("\n".join(lines))


def test_a_run_is_compared_with_the_last_complete_run_of_another_commit(monkeypatch, tmp_path):
    monkeypatch.setattr(bench, "ROOT", str(tmp_path))
    monkeypatch.setitem(bench.SUITES, "ssb", ("SSB", 2))
    write_run(tmp_path, "aaa", "20260101T000000", ["Q1,ok,100,50", "Q2,ok,10,20"])
    write_run(tmp_path, "bbb", "20260102T000000", ["Q1,ok,1,50"])
    write_run(tmp_path, "ccc", "20260103T000000", ["Q1,ok,1,50", "Q2,error,1,20"])
    write_run(tmp_path, "ddd", "20260104T000000", ["Q1,ok,90,50", "Q2,ok,30,20"])
    write_run(tmp_path, "ddd", "20260105T000000", ["Q1,ok,80,50", "Q1,ok,70,50", "Q2,ok,30,20"])

    run, base, others = bench.compare(5)
    assert (run["total"], base["commit"], [o["number"] for o in others]) == (100, "aaa", [4, 1])
    assert [(r[0], round(r[3])) for r in bench.differences(run, base)] == [("Q1", -30), ("Q2", 200)]
    assert [r["note"] for r in bench.runs()][2:4] == ["1 failed", "1 of 2 queries"]
    assert bench.compare(5, 4)[1]["number"] == 4
    with pytest.raises(LookupError):
        bench.compare(5, 2)


@pytest.mark.parametrize(
    "headers",
    [
        {"Host": "evil.example", "Content-Type": "application/json"},
        {"Origin": "http://evil.example", "Content-Type": "application/json"},
        {"Content-Type": "text/plain"},
    ],
)
def test_another_site_cannot_run_sql(headers):
    import server

    httpd = ThreadingHTTPServer((server.HOST, 0), server.Handler)
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    try:
        connection = http.client.HTTPConnection(server.HOST, httpd.server_address[1])
        connection.request("POST", "/run", '{"sql": "SELECT 1", "confirmed": true}', headers)
        assert connection.getresponse().status == 403
        assert server.RUNNER.now() == {"status": "idle"}
    finally:
        httpd.shutdown()
        httpd.server_close()


def test_the_fastest_and_the_chart_leave_out_incomplete_runs(monkeypatch, tmp_path):
    monkeypatch.setattr(bench, "ROOT", str(tmp_path))
    monkeypatch.setitem(bench.SUITES, "ssb", ("SSB", 2))
    write_run(tmp_path, "aaa", "20260101T000000", ["Q1,ok,40,50", "Q2,ok,10,20"])
    write_run(tmp_path, "bbb", "20260102T000000", ["Q1,ok,1,50"])
    write_run(tmp_path, "ccc", "20260103T000000", ["Q1,ok,30,50", "Q2,ok,15,20"])

    run, _, others = bench.compare(3)
    assert bench.fastest(run, others)["commit"] == "ccc"
    assert [(r["commit"], ms) for r, ms in bench.series(run, others)] == [("aaa", 50), ("ccc", 45)]
    assert [ms for _, ms in bench.series(run, others, "Q2")] == [10, 15]


def finish(benchmark):
    for _ in range(200):
        if benchmark.now()["status"] != "running":
            return benchmark.now()
        time.sleep(0.05)
    raise AssertionError("the benchmark did not end")


def test_a_benchmark_runs_alone_reports_its_run_and_can_be_stopped(monkeypatch, tmp_path):
    import server

    monkeypatch.setattr(bench, "ROOT", str(tmp_path))
    write_run(tmp_path, "aaa", "20260101T000000", ["Q1,ok,40,50"])
    result = tmp_path / "ssb" / "results" / "bbb-20260102T000000.csv"
    make = tmp_path / "make"
    # The runner redraws its line in colour, and stopping has to reach make's own children.
    make.write_text(
        "#!/bin/sh\nprintf 'one\\r\\033[31m%s\\033[0m\\n' \"$1\"\n"
        'if [ "$1" = ssb-sf10 ]; then sleep 60; fi\n'
        f"printf 'scale,query,status,elapsed_ms,variant\\n1,Q1,ok,5,rugo\\n' > {result}\n"
    )
    make.chmod(0o755)
    monkeypatch.setitem(core.ENVIRONMENT, "PATH", f"{tmp_path}:{os.environ['PATH']}")

    assert server.BENCHMARK.start("ssb-sf1")
    done = finish(server.BENCHMARK)
    assert (done["status"], done["number"], done["output"]) == ("ok", 2, "ssb-sf1")

    assert server.BENCHMARK.start("ssb-sf10")
    assert not server.BENCHMARK.start("ssb-sf1")
    assert not server.RUNNER.start("SELECT 1", False)
    server.BENCHMARK.stop()
    stopped = finish(server.BENCHMARK)
    assert (stopped["status"], stopped["number"]) == ("stopped", None)
    with pytest.raises(LookupError):
        server.BENCHMARK.start("clean")


def test_every_benchmark_that_can_be_run_is_a_make_target():
    with open(os.path.join(core.REPO, "Makefile")) as file:
        makefile = file.read()
    missing = [target for target in bench.TARGETS.values() if f"\n{target}:" not in makefile]
    assert missing == []
