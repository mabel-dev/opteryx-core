"""Turn a `make native-coverage` run into rows for `opteryx.coverage.*`.

Two Parquet files, written through rugo's writer:
  --out        one row per component (draken, rugo, skene, src, opteryx) plus a TOTAL
               row, from the merged profile (`opteryx.coverage.native`); printed as a table.
  --files-out  one row per source file per suite: suite ALL from the merged profile, then
               one suite per <suite>.profdata in --suite-profdata (`opteryx.coverage.native_files`).
Must run while the instrumented objects are still in place: llvm-cov reads the coverage
mapping from them. Its own draken/rugo imports are instrumented too, so the caller sets
LLVM_PROFILE_FILE=/dev/null; opteryx is not imported (version read as text).

Usage (from the repo root, see the Makefile target):
    python dev/native_coverage_rows.py --llvm-cov "xcrun llvm-cov" \
        --profdata .native-coverage/merged.profdata --suite-profdata .native-coverage/profdata \
        --objects .native-coverage/objects.list --sources .native-coverage/sources.list \
        --suites q,slt,dt,rt,st --suites-passed 1 --out .native-coverage/coverage_components.parquet \
        --files-out .native-coverage/coverage_files.parquet
"""

import argparse
import datetime
import json
import os
import platform
import re
import subprocess
import sys
import uuid

sys.path.insert(1, os.path.join(sys.path[0], ".."))

from draken.draken_native import DrakenType  # noqa: E402
from draken.interop.vector_sequence import vector_from_sequence  # noqa: E402
from draken.morsels.morsel import Morsel  # noqa: E402
from rugo.parquet import write_parquet  # noqa: E402

COMPONENTS = ("draken", "rugo", "skene", "src", "opteryx")
METRICS = ("lines", "branches", "functions", "regions")
MISMATCH = re.compile(r"warning: (\d+) functions have mismatched data")


def read_lines(path: str) -> list[str]:
    with open(path) as handle:
        return [line.strip() for line in handle if line.strip()]


def engine_version() -> tuple[str, int]:
    with open("opteryx/__version__.py") as handle:
        text = handle.read()
    version = re.search(r'^__version__ = "([^"]+)"', text, re.M)
    build = re.search(r"^__build__ = (\d+)", text, re.M)
    if version is None or build is None:
        raise ValueError("opteryx/__version__.py has no __version__ / __build__ line")
    return version.group(1), int(build.group(1))


def compiler() -> str:
    cc = os.environ.get("CC") or "clang"
    return subprocess.run([cc, "--version"], capture_output=True, text=True, check=True).stdout.splitlines()[0]


def export(llvm_cov: list[str], profdata: str, objects: list[str], sources: list[str]) -> tuple[dict, int]:
    if not objects:
        raise ValueError("no instrumented objects: run this before the normal rebuild")
    args = llvm_cov + ["export", "-summary-only", f"-instr-profile={profdata}", objects[0]]
    args += [f"-object={o}" for o in objects[1:]] + sources
    done = subprocess.run(args, capture_output=True, text=True, check=True)
    mismatch = MISMATCH.search(done.stderr)
    return json.loads(done.stdout)["data"][0], int(mismatch.group(1)) if mismatch else 0


def summarise(data: dict) -> dict[str, dict]:
    root = os.getcwd()
    rows = {c: {"files": 0, **{f"{m}_{k}": 0 for m in METRICS for k in ("total", "hit")}} for c in COMPONENTS}
    for entry in data["files"]:
        component = os.path.relpath(entry["filename"], root).split(os.sep)[0]
        if component not in rows:
            raise ValueError(f"{entry['filename']} is outside {COMPONENTS}")
        row = rows[component]
        row["files"] += 1
        for metric in METRICS:
            row[f"{metric}_total"] += entry["summary"][metric]["count"]
            row[f"{metric}_hit"] += entry["summary"][metric]["covered"]
    totals = data["totals"]
    rows["TOTAL"] = {"files": len(data["files"])}
    for metric in METRICS:
        rows["TOTAL"][f"{metric}_total"] = totals[metric]["count"]
        rows["TOTAL"][f"{metric}_hit"] = totals[metric]["covered"]
        # Self-check: the components must partition the totals, or a source was lost.
        assert sum(rows[c][f"{metric}_total"] for c in COMPONENTS) == totals[metric]["count"], metric
    return rows


def file_rows(suite: str, data: dict) -> list[dict]:
    root = os.getcwd()
    rows = []
    for entry in data["files"]:
        path = os.path.relpath(entry["filename"], root)
        row = {"suite": suite, "component": path.split(os.sep)[0], "file": path}
        for metric in METRICS:
            row[f"{metric}_total"] = entry["summary"][metric]["count"]
            row[f"{metric}_hit"] = entry["summary"][metric]["covered"]
        rows.append(row)
    return rows


def write_rows(path: str, run_columns: dict, rows: list[dict], kinds: dict) -> None:
    """One Parquet file: the run's columns repeated on every row, then each row's own fields."""
    columns = {key: ([value] * len(rows), kind) for key, (value, kind) in run_columns.items()}
    for field in rows[0]:
        columns[field] = ([row[field] for row in rows], kinds.get(field, DrakenType.INT64))
    morsel = Morsel.from_vectors(
        [name.encode() for name in columns],
        [vector_from_sequence(values, kind) for values, kind in columns.values()],
    )
    with open(path, "wb") as handle:
        handle.write(write_parquet(morsel))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--llvm-cov", required=True)
    parser.add_argument("--profdata", required=True)
    parser.add_argument("--suite-profdata", required=True, help="directory of <suite>.profdata, one per suite")
    parser.add_argument("--objects", required=True)
    parser.add_argument("--sources", required=True)
    parser.add_argument("--suites", required=True)
    parser.add_argument("--suites-passed", required=True, choices=("0", "1"))
    parser.add_argument("--out", required=True)
    parser.add_argument("--files-out", required=True)
    args = parser.parse_args()

    llvm_cov, objects, sources = args.llvm_cov.split(), read_lines(args.objects), read_lines(args.sources)
    data, mismatched = export(llvm_cov, args.profdata, objects, sources)
    rows = summarise(data)
    per_file = file_rows("ALL", data)
    suites = sorted(name[: -len(".profdata")] for name in os.listdir(args.suite_profdata) if name.endswith(".profdata"))
    if not suites:
        raise ValueError(f"no <suite>.profdata in {args.suite_profdata}")
    for suite in suites:
        per_file += file_rows(suite, export(llvm_cov, os.path.join(args.suite_profdata, f"{suite}.profdata"), objects, sources)[0])
    version, build = engine_version()
    run_columns = {
        "run_id": (uuid.uuid4().hex, DrakenType.VARCHAR),
        "run_date": (datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"), DrakenType.VARCHAR),
        "engine_version": (version, DrakenType.VARCHAR),
        "engine_build": (build, DrakenType.INT64),
        # Set by GitHub Actions; NULL for a local run, which has no CI commit to name.
        "git_sha": (os.environ.get("GITHUB_SHA") or None, DrakenType.VARCHAR),
        "arch": (platform.machine(), DrakenType.VARCHAR),
        "os": (platform.system(), DrakenType.VARCHAR),
        "compiler": (compiler(), DrakenType.VARCHAR),
        "suites": (args.suites, DrakenType.VARCHAR),
        "suites_passed": (args.suites_passed == "1", DrakenType.BOOL),
        "mismatched_functions": (mismatched, DrakenType.INT64),
    }
    names = list(rows)
    write_rows(args.out, run_columns, [{"component": n, **rows[n]} for n in names], {"component": DrakenType.VARCHAR})
    text = {"suite": DrakenType.VARCHAR, "component": DrakenType.VARCHAR, "file": DrakenType.VARCHAR}
    write_rows(args.files_out, run_columns, per_file, text)

    print(f"{'component':<10}{'lines':>9}{'branches':>10}{'functions':>11}   files")
    for name in names:
        row = rows[name]
        pct = [100 * row[f"{m}_hit"] / row[f"{m}_total"] if row[f"{m}_total"] else 0.0 for m in ("lines", "branches", "functions")]
        print(f"{name:<10}{pct[0]:>8.1f}%{pct[1]:>9.1f}%{pct[2]:>10.1f}%   {row['files']}")
    print(f"{mismatched} functions had mismatched data (dropped by llvm-cov; figures are a slight undercount)")
    print(f"Rows: {args.out} ({len(names)}), {args.files_out} ({len(per_file)}: ALL + {', '.join(suites)})")


if __name__ == "__main__":
    main()
