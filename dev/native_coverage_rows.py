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
checked against llvm-cov for every object. A template counts every branch and region any of its
instantiations holds, hit if any reached it; llvm-cov counts it from one instantiation.

Three outputs, the Parquet files written through rugo's writer:
  --out        one row per component (draken, rugo, skene, tyran, src, opteryx) plus a TOTAL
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

COMPONENTS = ("draken", "rugo", "skene", "tyran", "src", "opteryx")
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


BRANCH = re.compile(r"Branch \((\d+):(\d+)\): \[(.*?), (.*?)\]")


def object_folds(llvm_cov: list[str], profdata: str, obj: str, sources: list[str]) -> set | None:
    """(file, line, col, outcome) of the branch outcomes the compiler folded in every appearance,
    or None when the object maps none of `sources` (`show` then prints nothing).

    llvm-cov leaves a folded outcome (a constant condition) out of its branch counts, and only
    `show` marks it; folding is fixed at compile time, so any profile will do. A branch in a
    macro expansion is listed under the file of the function using it, as the export counts it.
    """
    args = llvm_cov + ["show", "-show-branches=count", "-show-expansions", f"-instr-profile={profdata}", obj] + sources
    done = subprocess.run(args, capture_output=True, text=True, check=True)
    if not done.stdout:
        return None
    seen: dict = {}
    name = sources[0] if len(sources) == 1 else None
    for line in done.stdout.splitlines():
        if line.startswith("/") and line.endswith(":"):
            name = line[:-1]
            continue
        found = BRANCH.search(line)
        if found:
            for outcome, text in enumerate(found.groups()[2:]):
                key = (name, int(found[1]), int(found[2]), outcome)
                seen[key] = seen.get(key, True) and text == "Folded"
    return {key for key, folded in seen.items() if folded}


def object_counts(llvm_cov: list[str], profdata: str, obj: str, sources: list[str], folds: set) -> tuple[dict, int]:
    """Per source file, the counts one object's coverage mapping gives under the profile.

    A branch is (true count, false count); a folded outcome is -1, so the max of a merge keeps
    any copy that was not folded.
    """
    args = llvm_cov + ["export", f"-instr-profile={profdata}", obj] + sources
    done = subprocess.run(args, capture_output=True, text=True, check=True)
    mismatch = MISMATCH.search(done.stderr)
    data = json.loads(done.stdout)["data"][0]
    wanted = set(sources)
    # llvm-cov also lists files outside `sources` (e.g. Python's headers) that the sources expand.
    entries = [f for f in data["files"] if f["filename"] in wanted]
    files = {f["filename"]: {"lines": line_counts(f["segments"]), "branches": {}, "functions": {}, "regions": {}} for f in entries}
    for fn in data["functions"]:
        if fn["filenames"][0] not in wanted:
            continue
        # As llvm-cov does, a function's branches and regions (those in macro expansions too)
        # belong to its own file, and instantiations sharing a start location are one function.
        counts = files[fn["filenames"][0]]
        start = tuple(fn["regions"][0][:2])
        counts["functions"][start] = max(counts["functions"].get(start, 0), fn["count"])
        # A function can hold two regions or branches at one position; the occurrence number
        # keeps them apart. region = [line_start, col_start, line_end, col_end, count, file_id,
        # expanded_file_id, kind]; branch = [..., true_count, false_count, file_id, ...]
        seen: dict = {}
        for r in fn["regions"]:
            if r[7] == 0:
                at = (start, r[5], *r[:4])
                key = (*at, seen.setdefault(at, [0])[0])
                seen[at][0] += 1
                counts["regions"][key] = max(counts["regions"].get(key, 0), r[4])
        seen = {}
        for b in fn["branches"]:
            at = (start, b[6], *b[:4])
            key = (*at, seen.setdefault(at, [0])[0])
            seen[at][0] += 1
            name = fn["filenames"][0]
            true = -1 if (name, b[0], b[1], 0) in folds else b[4]
            false = -1 if (name, b[0], b[1], 1) in folds else b[5]
            have = counts["branches"].get(key, (-1, -1))
            counts["branches"][key] = (max(have[0], true), max(have[1], false))
    for entry in entries:
        # Self-check against llvm-cov's own count for this object. With one instantiation per
        # function the counts must be equal. llvm-cov counts a template from one instantiation
        # (totals from the first, hits from the best), and `if constexpr` can give instantiations
        # different branches and regions: here everything any instantiation holds or reached is
        # counted, so totals and hits may only be higher.
        got = summary(files[entry["filename"]])
        single = entry["summary"]["instantiations"]["count"] == entry["summary"]["functions"]["count"]
        for metric in ("branches", "functions", "regions"):
            want = (entry["summary"][metric]["count"], entry["summary"][metric]["covered"])
            if got[metric] != want if single else (got[metric][0] < want[0] or got[metric][1] < want[1]):
                raise AssertionError(f"{obj}: {entry['filename']} {metric} {got[metric]} vs llvm-cov {want}")
    return files, int(mismatch.group(1)) if mismatch else 0


def summary(counts: dict) -> dict[str, tuple[int, int]]:
    """(total, hit) per metric; a branch is two outcomes, less any folded (-1), as llvm-cov counts it."""
    outcomes = [c for pair in counts["branches"].values() for c in pair if c >= 0]
    return {
        "lines": (len(counts["lines"]), sum(1 for c in counts["lines"].values() if c)),
        "branches": (len(outcomes), sum(1 for c in outcomes if c)),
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
            have = mine.get(key, (-1, -1))
            mine[key] = (max(have[0], true), max(have[1], false))


def export(pool, llvm_cov: list[str], profdata: str, objects: list[str], sources: list[str], folds: list[set]) -> tuple[dict, int]:
    """Per source file (relative path), the (total, hit) of each metric across all objects."""
    merged: dict = {}
    mismatched = 0
    for files, mismatch in pool.map(object_counts, *zip(*[(llvm_cov, profdata, o, sources, f) for o, f in zip(objects, folds)])):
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
    if not objects:
        raise ValueError("no instrumented objects")
    with concurrent.futures.ProcessPoolExecutor(max_workers=os.cpu_count()) as pool:
        folds = list(pool.map(object_folds, *zip(*[(llvm_cov, args.profdata, o, sources) for o in objects])))
        # `export` ignores the source filter for an object that maps none of the sources and
        # dumps every file it has (GBs of JSON for a large Cython-only extension), so those go.
        objects, folds = zip(*[(o, f) for o, f in zip(objects, folds) if f is not None])
        data, mismatched = export(pool, llvm_cov, args.profdata, objects, sources, folds)
        per_file = file_rows("ALL", data)
        for suite in suites:
            per_file += file_rows(suite, export(pool, llvm_cov, os.path.join(args.suite_profdata, f"{suite}.profdata"), objects, sources, folds)[0])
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
