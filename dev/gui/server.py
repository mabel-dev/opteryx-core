"""
The window: one page and the few calls it makes, for this machine only.

Queries and benchmarks run apart from the request that started them and the page asks how
they are going, so they outlive a reload. Only one thing runs at a time; two would spoil
each other's timing.
"""

import collections
import json
import os
import re
import signal
import subprocess
import threading
import time
import webbrowser
from http.server import BaseHTTPRequestHandler
from http.server import ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs
from urllib.parse import urlsplit

import bench
import core

HOST = "127.0.0.1"
PORT = 8425
HERE = os.path.dirname(os.path.abspath(__file__))
# Read once: a page newer than this process would make calls it does not know.
FILES = {"/": (Path(HERE, "index.html").read_bytes(), "text/html; charset=utf-8")} | {
    f"/fonts/{font.name}": (font.read_bytes(), "font/woff2") for font in Path(HERE, "fonts").iterdir()
}
STARTED = time.time()
BUSY = "A query or a benchmark is already running. Stop it, or let it finish first."


def _rebuilt():
    """Whether the engine on disk is newer than the one this process has loaded."""
    return any(
        entry.stat().st_mtime > STARTED
        for package in ("opteryx", "rugo", "draken", "skene")
        for entry in Path(core.REPO, package).rglob("*")
        if entry.suffix in (".so", ".py")
    )


class Runner:
    """The query running now, or the outcome of the last one."""

    def __init__(self):
        self.lock = threading.Lock()
        self.state = {"status": "idle"}
        self.started = 0.0
        self.session = None
        self.stopping = False

    def start(self, sql, confirmed):
        """Start `sql`; False if something is already running."""
        with self.lock:
            if self.busy():
                return False
            self.state = {"status": "running", "sql": sql}
            self.started = time.monotonic()
            self.session = None
            self.stopping = False
        threading.Thread(target=self._run, args=(sql, confirmed), daemon=True).start()
        return True

    def busy(self):
        return "running" in (self.state["status"], BENCHMARK.state["status"])

    def _run(self, sql, confirmed):
        try:
            result = _presentable(core.run(sql, "window", confirmed, self._attach))
        except core.NeedsConfirmation as change:
            result = {"sql": sql, "status": "confirm", "verb": str(change)}
        except Exception as error:  # the page must hear about it, or it waits forever
            result = {"sql": sql, "status": "failed", "error": f"{type(error).__name__}: {error}"}
            result["position"] = None
        with self.lock:
            self.state = result
            self.session = None

    def _attach(self, session):
        with self.lock:
            self.session = session
            if self.stopping:
                session.cancel()

    def stop(self):
        with self.lock:
            self.stopping = True
            if self.session is not None:
                self.session.cancel()

    def now(self):
        with self.lock:
            if self.state["status"] == "running":
                return self.state | {"seconds": int(time.monotonic() - self.started)}
            return self.state


def _presentable(result):
    from opteryx.utils.display import _cell

    position = result["position"]
    return {
        "sql": result["sql"],
        "status": result["status"],
        "error": result["error"],
        "position": position and position._asdict(),
        "took": core.duration(result["ms"]),
        "affected": result["affected"],
        "more": result["more"],
        "columns": [
            {"name": name, "type": kind, "number": kind.startswith(("INT", "UINT", "FLOAT", "DECIMAL"))}
            for name, kind in result["columns"]
        ],
        "rows": [[None if v is None else _cell(v)[0] for v in row] for row in result["rows"]],
    }


class Benchmark:
    """The `make` target running now, or how the last one ended."""

    def __init__(self):
        self.state = {"status": "idle"}
        self.output = collections.deque(maxlen=200)
        self.started = 0.0
        self.process = None

    def start(self, target):
        """Start `make target`; False if something is already running."""
        if target not in bench.TARGETS.values():
            raise LookupError(f"There is no benchmark called {target}.")
        with RUNNER.lock:
            if RUNNER.busy():
                return False
            before = bench.run_count()
            self.output.clear()
            self.started = time.monotonic()
            self.process = subprocess.Popen(
                ["make", target],
                cwd=core.REPO,
                env=core.ENVIRONMENT | {"PYTHONUNBUFFERED": "1"},
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                # Its own group, so that stopping reaches the runner and not only make.
                start_new_session=True,
            )
            self.state = {"status": "running", "target": target}
        threading.Thread(target=self._follow, args=(target, before), daemon=True).start()
        return True

    def _follow(self, target, before):
        for line in self.process.stdout:
            text = re.sub(r"\x1b\[[0-9;?]*[A-Za-z]", "", line.decode(errors="replace"))
            # A runner redraws a line by returning to its start; keep what was left showing.
            self.output.append(text.rstrip().rsplit("\r", 1)[-1])
        code = self.process.wait()
        result = {"target": target, "seconds": int(time.monotonic() - self.started)}
        result["number"] = bench.made_since(target, before)
        if code == -signal.SIGTERM:
            result["status"] = "stopped"
        else:
            result["status"] = "failed" if code else "ok"
        with RUNNER.lock:
            self.state = result

    def stop(self):
        with RUNNER.lock:
            if self.state["status"] == "running" and self.process.poll() is None:
                os.killpg(self.process.pid, signal.SIGTERM)

    def now(self):
        with RUNNER.lock:
            state = self.state | {"output": "\n".join(self.output)}
            if state["status"] == "running":
                state["seconds"] = int(time.monotonic() - self.started)
            return state


RUNNER = Runner()
BENCHMARK = Benchmark()


def _summary(run):
    return {key: value for key, value in run.items() if key != "queries"} | {
        "total": core.duration(run["total"]),
        "count": f"{len(run['queries'])} queries",
    }


def _benchmark(query):
    base = query.get("base")
    run, base, others = bench.compare(int(query["number"]), int(base) if base else None)
    best = bench.fastest(run, others)
    queries = best["queries"] if best else {}
    names = ("query", "ms", "was", "change", "duck", "failed")
    # The best run is always offered, however long ago it was.
    offered = [o for i, o in enumerate(others) if i < 50 or o is best or o is base]
    return {
        "run": _summary(run),
        "base": base and base["number"],
        "best": best and _summary(best),
        "others": [_summary(other) for other in offered],
        "rows": [
            dict(zip(names, row)) | {"best": queries.get(row[0], [None])[0]}
            for row in bench.differences(run, base)
        ],
    }


def _chart(query):
    run, _, others = bench.compare(int(query["number"]))
    name = query.get("query")
    best = bench.fastest(run, others)
    if best:
        best = best["queries"][name][0] if name else best["total"]
    return {
        "best": best,
        "points": [
            {"number": r["number"], "commit": r["commit"], "day": r["day"], "at": r["at"], "ms": ms}
            for r, ms in bench.series(run, others, name)
        ],
    }


def _benchmark_sql(query):
    run, _, _ = bench.compare(int(query["number"]))
    return {"sql": bench.query_sql(run, query["query"])}


READS = {
    "/state": lambda query: RUNNER.now() | {"live": os.environ["GCP_PROJECT_ID"]},
    "/history": lambda query: core.past(query.get("text", "")),
    "/bench": lambda query: [_summary(run) for run in bench.runs(query.get("text", ""))],
    "/bench/run": _benchmark,
    "/bench/sql": _benchmark_sql,
    "/bench/chart": _chart,
    "/bench/state": lambda query: BENCHMARK.now(),
}


class Handler(BaseHTTPRequestHandler):
    def _here(self):
        """Whether the request came from this page and not from another site.

        A web page elsewhere can point its own name at 127.0.0.1, or post a form here,
        and this server runs SQL against production.
        """
        port = self.server.server_address[1]
        hosts = (f"{HOST}:{port}", f"localhost:{port}")
        origin = self.headers.get("Origin")
        return self.headers.get("Host") in hosts and (
            origin is None or origin in [f"http://{host}" for host in hosts]
        )

    def _send(self, status, body, kind="application/json"):
        body = json.dumps(body).encode() if kind == "application/json" else body
        self.send_response(status)
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Frame-Options", "DENY")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        url = urlsplit(self.path)
        if not self._here():
            self._send(403, {"error": "This only answers its own page."})
        elif url.path in FILES:
            self._send(200, *FILES[url.path])
        elif url.path in READS:
            query = {name: values[0] for name, values in parse_qs(url.query).items()}
            try:
                self._send(200, READS[url.path](query))
            except Exception as error:
                self._send(400, {"error": str(error)})
        else:
            self._send(404, {"error": "There is nothing here."})

    def do_POST(self):
        # Another site cannot send this content type without asking first, and is refused.
        if not self._here() or self.headers.get("Content-Type") != "application/json":
            self._send(403, {"error": "This only answers its own page."})
            return
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path == "/run":
            if _rebuilt():
                self._send(409, {"error": "The engine has changed since this window started, and "
                                          "it still has the old one. Start gui again in the terminal."})
            elif RUNNER.start(body["sql"], body["confirmed"] is True):
                self._send(202, {})
            else:
                self._send(409, {"error": BUSY})
        elif self.path == "/bench/start":
            try:
                started = BENCHMARK.start(body["target"])
            except LookupError as error:
                self._send(400, {"error": str(error)})
                return
            self._send(*((202, {}) if started else (409, {"error": BUSY})))
        elif self.path == "/bench/stop":
            BENCHMARK.stop()
            self._send(202, {})
        elif self.path == "/stop":
            RUNNER.stop()
            self._send(202, {})
        else:
            self._send(404, {"error": "There is nothing here."})

    def log_message(self, *_):
        pass


def serve(port=PORT, open_browser=True):
    address = f"http://{HOST}:{port}"
    try:
        httpd = ThreadingHTTPServer((HOST, port), Handler)
    except OSError as error:
        print(f"Cannot listen on {address}: {error.strerror}. Is the window already open?")
        return 1
    core.engine()
    print(f"Opteryx bench is at {address}\nPress Ctrl+C to close it.")
    if open_browser:
        webbrowser.open(address)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print()
    BENCHMARK.stop()
    return 0
