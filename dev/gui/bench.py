"""
Read the CSVs the benchmark runners under tests/performance already write.

Every runner names its file `<commit>-<utc time>.csv` and gives each row a query, a
status and an elapsed time. That is all this relies on. Interleaved A/B files hold two
engines' timings and have no commit in the name, so they are not picked up.
"""

import csv
import datetime
import functools
import glob
import importlib.util
import os
import re

import core

ROOT = os.path.join(core.REPO, "tests", "performance")
_FILE = re.compile(r"^([0-9a-z]+)-(\d{8}T\d{6})\.csv$")

SUITES = {
    # directory: (name, queries in a complete run)
    "clickbench": ("ClickBench", 43),
    "h2o": ("H2O", 15),
    "job": ("JOB", 113),
    "jsonbench": ("JSONBench", 5),
    "medicare1": ("Medicare1", 10),
    "odata_dashboard": ("OData dashboard", 37),
    "signals": ("Signals", 2),
    "ssb": ("SSB", 13),
    "tpcds": ("TPC-DS", 99),
    "tpch": ("TPC-H", 22),
}

# What to `make` for another run of the same thing. Runs whose target has since been
# removed, such as the skene TPC ones, are not here and cannot be repeated.
TARGETS = {
    "ClickBench, split rugo 262k": "clickbench-rugo",
    "ClickBench, split rugo 262k extended": "clickbench-rugo-extended",
    "ClickBench, split": "clickbench-canon",
    "ClickBench, single": "clickbench-canon-single",
    "ClickBench, split skene": "clickbench-skene",
    "ClickBench, split json": "clickbench-json",
    "ClickBench, split avro": "clickbench-avro",
    "ClickBench, split orc": "clickbench-orc",
    "ClickBench, split vortex": "clickbench-vortex",
    "ClickBench, local iceberg": "clickbench-iceberg",
    "ClickBench, aistor canon split": "clickbench-aistor-canon-split",
    "ClickBench, aistor canon single": "clickbench-aistor-canon-single",
    "ClickBench, aistor rugo split": "clickbench-aistor-rugo-split",
    "ClickBench, aistor canon split 10": "clickbench-aistor-canon-split-10",
    "ClickBench, aistor rugo split 10": "clickbench-aistor-rugo-split-10",
    "H2O, medium": "h2o",
    "H2O, medium aistor": "h2o-aistor",
    "H2O, small aistor": "h2o-small-aistor",
    "JOB": "job",
    "JOB, aistor": "job-aistor",
    "JSONBench, zstd": "jsonbench",
    "JSONBench, jsonl": "jsonbench-10-jsonl",
    "JSONBench, variant": "jsonbench-10-variant",
    "Medicare1": "medicare1",
    "OData dashboard": "dash",
    "SSB, SF1 rugo": "ssb-sf1",
    "SSB, SF10 rugo": "ssb-sf10",
    "SSB, SF100 rugo": "ssb-sf100",
    "Signals": "signals",
    "TPC-DS, SF001 rugo": "tpcds-sf001",
    "TPC-DS, SF1 rugo": "tpcds-sf1",
    "TPC-DS, SF01 aistor": "tpcds-sf01-aistor",
    "TPC-DS, SF10 aistor": "tpcds-sf10-aistor",
    "TPC-H, SF1 rugo": "tpch-sf1",
    "TPC-H, SF10 rugo": "tpch-sf10",
    "TPC-H, SF100 rugo": "tpch-sf100",
    "TPC-H, SF01 aistor": "tpch-sf01-aistor",
    "TPC-H, SF10 aistor": "tpch-sf10-aistor",
}


def _files():
    """[(time, commit, path)], oldest first; a run's number is its place in this list."""
    found = []
    for path in glob.glob(os.path.join(ROOT, "**", "results", "**", "*.csv"), recursive=True):
        name = _FILE.match(os.path.basename(path))
        if name:
            found.append((name.group(2), name.group(1), path))
    return sorted(found)


@functools.lru_cache(maxsize=None)
def _read(path, _modified):
    """(the first row, {query: [best ms or None, duckdb ms or None, failed]})."""
    first, queries = {}, {}
    with open(path, newline="") as file:
        for row in csv.DictReader(file):
            first = first or row
            query = queries.setdefault(row["query"], [None, None, False])
            if row["status"] == "ok":
                ms = float(row["elapsed_ms"])
                query[0] = ms if query[0] is None else min(query[0], ms)
            else:
                query[2] = True
            if row.get("duckdb_min_ms"):
                query[1] = float(row["duckdb_min_ms"])
    return first, queries


def _load(number, file):
    time, commit, path = file
    first, queries = _read(path, os.stat(path).st_mtime_ns)
    suite = os.path.relpath(path, ROOT).split(os.sep)[0]
    name, full = SUITES.get(suite, (suite, len(queries)))
    dataset = os.path.basename(os.path.dirname(path))
    if dataset != "results":
        variant = dataset
        full = 58 if dataset.endswith("_EXTENDED") else full
        label = dataset.removeprefix("FULL_").replace("_", " ").lower()
    else:
        variant = first.get("variant") or ""
        # JOB and H2O record the network but not the variant; only AIStor runs use one.
        if not variant and first.get("network", "local") not in ("", "local"):
            variant = "aistor"
        scale = f"SF{first['scale']}" if first.get("scale") else first.get("size", "")
        label = " ".join(part for part in (scale, variant) if part)
    stamp = datetime.datetime.strptime(time, "%Y%m%dT%H%M%S").replace(tzinfo=datetime.timezone.utc)
    day, at = core.when(stamp)
    failed = sum(1 for query in queries.values() if query[2])
    both = [q for q in queries.values() if q[0] is not None and q[1]]
    notes = []
    if len(queries) < full:
        notes.append(f"{len(queries)} of {full} queries")
    if failed:
        notes.append(f"{failed} failed")
    name = f"{name}, {label}" if label else name
    return {
        "number": number,
        "suite": suite,
        "variant": variant,
        "scale": first.get("scale") or first.get("size") or "",
        "name": name,
        "target": TARGETS.get(name),
        "commit": commit,
        "day": day,
        "at": at,
        "queries": queries,
        "complete": not notes,
        "note": ", ".join(notes),
        "total": sum(query[0] or 0 for query in queries.values()),
        "ratio": sum(q[0] for q in both) / sum(q[1] for q in both) if both else None,
    }


def runs(text="", limit=200):
    """Benchmark runs whose name, commit or day contains `text`, newest first."""
    found = []
    files = _files()
    for number in range(len(files), 0, -1):
        run = _load(number, files[number - 1])
        if text.lower() in f"{run['name']} {run['commit']} {run['day']}".lower():
            found.append(run)
            if len(found) == limit:
                break
    return found


def compare(number, base_number=None):
    """(run, base or None, the runs it can be compared with).

    Only complete runs of the same thing are offered. Left to itself this takes the latest
    earlier one from a different commit: the one just before is often a rerun of the same.
    """
    files = _files()
    if not 1 <= number <= len(files):
        raise LookupError(f"There is no benchmark run number {number}.")
    run = _load(number, files[number - 1])
    folder = os.path.dirname(files[number - 1][2])
    others = []
    for other in range(len(files), 0, -1):
        if other == number or os.path.dirname(files[other - 1][2]) != folder:
            continue
        candidate = _load(other, files[other - 1])
        if candidate["name"] == run["name"] and candidate["complete"]:
            others.append(candidate)
    if base_number:
        base = next((o for o in others if o["number"] == base_number), None)
        if base is None:
            raise LookupError(f"Run {base_number} cannot be compared with run {number}.")
    else:
        earlier = (o for o in others if o["number"] < number and o["commit"] != run["commit"])
        base = next(earlier, None)
    return run, base, others


def run_count():
    return len(_files())


def made_since(target, before):
    """The number of the run `make target` has written since there were `before` runs, or None."""
    files = _files()
    for number in range(len(files), before, -1):
        if _load(number, files[number - 1])["target"] == target:
            return number
    return None


def fastest(run, others):
    """The complete run with the lowest total, or None.

    Queries are held to their time in this run, not to the lowest each has ever had: some
    runs of early October 2026 have times no scan could reach (100M rows distinct in 1 ms).
    """
    complete = others + [run] if run["complete"] else others
    return min(complete, key=lambda each: each["total"], default=None)


def series(run, others, query=None, limit=100):
    """[(run, ms)] of the latest complete runs, oldest first: their totals, or one query."""
    complete = sorted(others + [run] if run["complete"] else others, key=lambda each: each["number"])
    if query is None:
        points = [(each, each["total"]) for each in complete]
    else:
        points = [(each, each["queries"][query][0]) for each in complete if query in each["queries"]]
    return points[-limit:]


def differences(run, base):
    """[(query, ms, base ms, percent change, duckdb ms, failed)], biggest change first."""
    rows = []
    for query, (ms, duck, failed) in run["queries"].items():
        was = base["queries"].get(query, [None])[0] if base else None
        change = (ms / was - 1) * 100 if ms is not None and was else None
        rows.append((query, ms, was, change, duck, failed))
    # Failures lead, then the most milliseconds moved.
    return sorted(rows, key=lambda r: (not r[5], -abs(r[1] - r[2]) if r[3] is not None else 0))


def _module(*path):
    """A runner, loaded by path: its folder's `opteryx/` would shadow the engine."""
    core.engine()
    name = "_gui_" + "_".join(path).replace(".", "_")
    spec = importlib.util.spec_from_file_location(name, os.path.join(ROOT, *path))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def query_sql(run, query):
    """The SQL behind one query of a run, as the suite's own runner writes it today."""
    suite, scale, variant = run["suite"], run["scale"], run["variant"]
    folder = os.path.join(ROOT, suite, "queries")

    def read(name):
        with open(os.path.join(folder, f"{name}.sql")) as file:
            return file.read()

    if suite == "clickbench":
        runner = _module(suite, "opteryx", "runner.py")
        dataset = runner.Dataset[variant.removesuffix("_EXTENDED")]
        relation = runner.relation_sql(dataset, dataset.value.replace(".", "/"))
        statements = runner.STATEMENTS + runner.EXTENDED_STATEMENTS
        sql = statements[int(query[1:])][0].replace("{DATASET}", relation)
    elif suite in ("tpch", "ssb", "tpcds"):
        sql = dict(_module(suite, "runner.py")._load_queries(scale, variant=variant))[query]
    elif suite == "job":
        runner = _module(suite, "runner.py")
        sql = runner._rewrite_query(read(query), runner._dataset_prefix(variant or "rugo"))
    elif suite == "h2o":
        workload = "groupby" if query.startswith("g") else "join"
        runner = _module(suite, "runner.py")
        sql = runner._rewrite_query(read(query), scale, workload, variant or "rugo")
    elif suite == "medicare1":
        sql = _module(suite, "run.py").rewrite_query(read(query))
    elif suite == "signals":
        runner = _module(suite, "runner.py")
        sql = read(query).replace("{DATASET}", f"'{runner.DEFAULT_DATASET}'")
    elif suite == "odata_dashboard":
        runner = _module(suite, "runner.py")
        sql = dict(runner.QUERIES)[query].format(**runner._TABLES)
    else:
        raise LookupError(f"{run['name']} builds its SQL as it runs, so there is none to open.")
    return sql.strip().removesuffix(";")
