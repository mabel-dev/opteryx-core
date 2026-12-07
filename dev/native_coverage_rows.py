"""Turn a `make native-coverage` run into rows for `opteryx.coverage.*`.

llvm-cov is given one object at a time and the results are merged here, taking the highest
count at each source location. Loaded together, llvm-cov keeps only the first record of an
inline/header function, and an extension that includes the header but never calls the function
carries a record whose counts are fixed at zero: loaded first, it hides the real counts. Every
copy that ran reads the same profile record, so the highest count is the true one.

Lines are counted as `llvm-cov show` draws the file (llvm's LineCoverageStats over the file's
segments); `llvm-cov report` adds lines up per function instead, counting a lambda's lines again
in its enclosing function. Functions, branches and code regions are counted as llvm-cov
counts them, each function's in its own file, macro expansions included; their totals are
checked against llvm-cov for every object. A template's branch outcome or region counts as hit
if any instantiation reached it, where llvm-cov takes the best single instantiation.

Three outputs, the Parquet files written through rugo's writer:
  --out        one row per component (draken, rugo, skene, src, opteryx) plus a TOTAL
               row, from the merged profile (`opteryx.coverage.native`); printed as a table.
  --files-out  one row per source file per suite: suite ALL from the merged profile, then
               one suite per <suite>.profdata in --suite-profdata (`opteryx.coverage.native_files`).
  --report     the per-file text table of suite ALL (replaces `llvm-cov report`, which undercounts).
Must run while the instrumented objects are still in place: llvm-cov reads the coverage
mapping from them. Its own draken/rugo imports are instrumented too, so the caller sets
LLVM_PROFILE_FILE=/dev/null; opteryx is not imported (version read as text).

Usage (from the repo root, see the Makefile target):
    python dev/native_coverage_rows.py --llvm-cov "xcrun llvm-cov" \
        --profdata .native-coverage/merged.profdata --suite-profdata .native-coverage/profdata \
        --objects .native-coverage/objects.list --sources .native-coverage/sources.list \
        --suites q,slt,dt,rt,st --suites-passed 1 --out .native-coverage/coverage_components.parquet \
        --files-out .native-coverage/coverage_files.parquet --report .native-coverage/report.txt
"""

import argparse
import concurrent.futures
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


def line_counts(segments: list) -> dict[int, int]:
    """Count per mapped line, as llvm's LineCoverageStats does (llvm-cov show / lcov DA)."""
    counts: dict[int, int] = {}
    wrapped, i = None, 0
    for line in range(segments[0][0], segments[-1][0] + 1) if segments else ():
        starts = []
        while i < len(segments) and segments[i][0] == line:
            starts.append(segments[i])
            i += 1
        # segment = [line, col, count, has_count, is_region_entry, is_gap_region]
        regions = [s[2] for s in starts if s[3] and s[4] and not s[5]]
        skipped = bool(starts) and not starts[0][3] and starts[0][4]
        mapped = (not skipped and ((wrapped is not None and wrapped[3]) or bool(regions))) or any(s[3] and s[4] for s in starts)
        if mapped:
            counts[line] = max([wrapped[2] if wrapped is not None else 0, *regions])
        if starts:
            wrapped = starts[-1]
    return counts


def object_counts(llvm_cov: list[str], profdata: str, obj: str, sources: list[str]) -> tuple[dict, int]:
    """Per source file, the counts one object's coverage mapping gives under the profile."""
    args = llvm_cov + ["export", f"-instr-profile={profdata}", obj] + sources
    done = subprocess.run(args, capture_output=True, text=True, check=True)
    mismatch = MISMATCH.search(done.stderr)
    data = json.loads(done.stdout)["data"][0]
    wanted = set(sources)
    files = {f["filename"]: {"lines": line_counts(f["segments"]), "branches": {}, "functions": {}, "regions": {}} for f in data["files"]}
    for fn in data["functions"]:
        if fn["filenames"][0] not in wanted:
            continue
        # As llvm-cov does, a function's branches and regions (those in macro expansions too)
        # belong to its own file, and instantiations sharing a start location are one function.
        counts = files[fn["filenames"][0]]
        start = tuple(fn["regions"][0][:2])
        counts["functions"][start] = max(counts["functions"].get(start, 0), fn["count"])
        # region = [line_start, col_start, line_end, col_end, count, file_id, expanded_file_id, kind]
        for r in fn["regions"]:
            if r[7] == 0:
                key = (start, r[5], *r[:4])
                counts["regions"][key] = max(counts["regions"].get(key, 0), r[4])
        # branch = [line_start, col_start, line_end, col_end, true_count, false_count, file_id, ...]
        for b in fn["branches"]:
            key = (start, b[6], *b[:4])
            true, false = counts["branches"].get(key, (0, 0))
            counts["branches"][key] = (max(true, b[4]), max(false, b[5]))
    for entry in data["files"]:
        # Self-check against llvm-cov's own count for this object: same totals, and never fewer
        # hits (llvm-cov takes a template's best instantiation; here an outcome or region is hit if
        # any instantiation reached it).
        got = summary(files[entry["filename"]])
        for metric in ("branches", "functions", "regions"):
            total, hit = entry["summary"][metric]["count"], entry["summary"][metric]["covered"]
            if got[metric][0] != total or got[metric][1] < hit:
                raise AssertionError(f"{obj}: {entry['filename']} {metric} {got[metric]} vs llvm-cov {(total, hit)}")
    return files, int(mismatch.group(1)) if mismatch else 0


def summary(counts: dict) -> dict[str, tuple[int, int]]:
    """(total, hit) per metric; a branch is two outcomes, as llvm-cov counts it."""
    branches = counts["branches"].values()
    return {
        "lines": (len(counts["lines"]), sum(1 for c in counts["lines"].values() if c)),
        "branches": (2 * len(branches), sum((t > 0) + (f > 0) for t, f in branches)),
        "functions": (len(counts["functions"]), sum(1 for c in counts["functions"].values() if c)),
        "regions": (len(counts["regions"]), sum(1 for c in counts["regions"].values() if c)),
    }


def merge(into: dict, files: dict) -> None:
    for name, counts in files.items():
        target = into.setdefault(name, {m: {} for m in METRICS})
        for metric in ("lines", "functions", "regions"):
            mine = target[metric]
            for key, count in counts[metric].items():
                mine[key] = max(mine.get(key, 0), count)
        mine = target["branches"]
        for key, (true, false) in counts["branches"].items():
            have = mine.get(key, (0, 0))
            mine[key] = (max(have[0], true), max(have[1], false))


def export(pool, llvm_cov: list[str], profdata: str, objects: list[str], sources: list[str]) -> tuple[dict, int]:
    """Per source file (relative path), the (total, hit) of each metric across all objects."""
    if not objects:
        raise ValueError("no instrumented objects: run this before the normal rebuild")
    merged: dict = {}
    mismatched = 0
    for files, mismatch in pool.map(object_counts, *zip(*[(llvm_cov, profdata, o, sources) for o in objects])):
        merge(merged, files)
        # shortcut: summed per object, so a header function compiled differently in N objects counts N times.
        mismatched += mismatch
    root = os.getcwd()
    return {os.path.relpath(name, root): summary(counts) for name, counts in sorted(merged.items())}, mismatched


def summarise(files: dict) -> dict[str, dict]:
    rows = {c: {"files": 0, **{f"{m}_{k}": 0 for m in METRICS for k in ("total", "hit")}} for c in COMPONENTS}
    for path, metrics in files.items():
        component = path.split(os.sep)[0]
        if component not in rows:
            raise ValueError(f"{path} is outside {COMPONENTS}")
        row = rows[component]
        row["files"] += 1
        for metric in METRICS:
            row[f"{metric}_total"] += metrics[metric][0]
            row[f"{metric}_hit"] += metrics[metric][1]
    rows["TOTAL"] = {"files": len(files)}
    for metric in METRICS:
        for k in ("total", "hit"):
            rows["TOTAL"][f"{metric}_{k}"] = sum(rows[c][f"{metric}_{k}"] for c in COMPONENTS)
    return rows


def file_rows(suite: str, files: dict) -> list[dict]:
    rows = []
    for path, metrics in files.items():
        row = {"suite": suite, "component": path.split(os.sep)[0], "file": path}
        for metric in METRICS:
            row[f"{metric}_total"], row[f"{metric}_hit"] = metrics[metric]
        rows.append(row)
    return rows


def write_report(path: str, files: dict, rows: dict) -> None:
    def cells(metrics: dict) -> str:
        out = ""
        for total, hit in (metrics[m] for m in METRICS):
            out += f"{total:>10}{total - hit:>10}{(100 * hit / total if total else 0.0):>8.2f}%"
        return out

    width = max(len(p) for p in files)
    head = "".join(f"{m.capitalize():>10}{'Missed':>10}{'Cover':>9}" for m in METRICS)
    with open(path, "w") as handle:
        handle.write(f"{'Filename':<{width}}{head}\n{'-' * (width + len(head))}\n")
        for p, metrics in files.items():
            handle.write(f"{p:<{width}}{cells(metrics)}\n")
        total = {m: (rows["TOTAL"][f"{m}_total"], rows["TOTAL"][f"{m}_hit"]) for m in METRICS}
        handle.write(f"{'-' * (width + len(head))}\n{'TOTAL':<{width}}{cells(total)}\n")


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
    parser.add_argument("--report", required=True)
    args = parser.parse_args()

    llvm_cov, objects = args.llvm_cov.split(), read_lines(args.objects)
    # Absolute, as llvm-cov names the files in its export.
    sources = [os.path.abspath(s) for s in read_lines(args.sources)]
    suites = sorted(name[: -len(".profdata")] for name in os.listdir(args.suite_profdata) if name.endswith(".profdata"))
    if not suites:
        raise ValueError(f"no <suite>.profdata in {args.suite_profdata}")
    with concurrent.futures.ProcessPoolExecutor(max_workers=os.cpu_count()) as pool:
        data, mismatched = export(pool, llvm_cov, args.profdata, objects, sources)
        per_file = file_rows("ALL", data)
        for suite in suites:
            per_file += file_rows(suite, export(pool, llvm_cov, os.path.join(args.suite_profdata, f"{suite}.profdata"), objects, sources)[0])
    rows = summarise(data)
    write_report(args.report, data, rows)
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
    print(f"{mismatched} function records had mismatched data, summed over the objects (dropped by llvm-cov; a slight undercount)")
    print(f"Rows: {args.out} ({len(names)}), {args.files_out} ({len(per_file)}: ALL + {', '.join(suites)}); per-file: {args.report}")


if __name__ == "__main__":
    main()
