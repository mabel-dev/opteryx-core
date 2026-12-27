#!/usr/bin/env python3
"""
JSONBench benchmark + DuckDB comparison runner.

Runs the 5 upstream JSONBench queries (github.com/ClickHouse/JSONBench)
as real Opteryx SQL against READ_JSONL(path) over the zstd level-1 shards
(`file_NNNN.json.zst`, JSONBench's `_files_zstd` form; warm, multi-iteration; see
./opteryx/runner.py) and compares each query's best time to the DuckDB
baseline, writing per-iteration results to `results/<sha>-<ts>.csv`.

This used to run a hand-written Python scan-and-aggregate over rugo's JSONL
reader instead (see ./rugo/runner.py, kept for its own test coverage of
rugo's raw kernels) — READ_JSONL had no support for the nested-object
(VARIANT) and array columns this dataset needs. That gap is closed now (see
docs/json_variant_type_plan.md), so this runs the actual SQL queries.

This is NOT an apples-to-apples engine comparison like ClickBench/TPC-H: the
DuckDB baseline times query execution against an already-loaded native-
storage table (load time excluded), while the Opteryx numbers are a full
scan-and-parse of the raw NDJSON on every iteration (there is no persisted
storage to query against). See README.md for the full set of caveats.

Usage:
    make jsonbench                              # default: 10m rows, 2 warm iterations
    python tests/performance/jsonbench/runner.py
    python tests/performance/jsonbench/runner.py --size 100 --iterations 1
"""

from __future__ import annotations

import argparse
import gc
import glob
import os
import sys
import time

_HERE = os.path.dirname(os.path.abspath(__file__))
_REPO_ROOT = os.path.abspath(os.path.join(_HERE, "..", "..", ".."))
sys.path.insert(0, _REPO_ROOT)
sys.path.insert(0, os.path.join(_REPO_ROOT, "tests", "performance"))

# Load fetch_data.py + opteryx/runner.py by explicit file path rather than putting this
# directory on sys.path — this dir's `opteryx/` subpackage would otherwise shadow the
# real installed `opteryx` package that opteryx/runner.py itself needs to import (same
# trap as clickbench/runner.py's comment on its own opteryx/runner.py).
import importlib.util  # noqa: E402


def _load_module(name: str, rel_path: str):
    path = os.path.join(_HERE, rel_path)
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


_fetch_data = _load_module("_jsonbench_fetch_data", "fetch_data.py")
_opteryx_runner = _load_module("_jsonbench_opteryx_runner", os.path.join("opteryx", "runner.py"))
QUERIES = _opteryx_runner.QUERIES
shard_glob = _opteryx_runner.shard_glob

from _common import (  # noqa: E402
    open_results_csv,
    print_banner,
    print_error_row,
    print_header,
    print_row,
    print_total_row,
)

_DUCKDB_DIR = os.path.join(_HERE, "duckdb")
_RESULTS_DIR = os.path.join(_HERE, "results")
_DATA_DIR = os.path.join(_REPO_ROOT, "testdata", "_downloads", "jsonbench")

# --format -> (fetcher, shard directory, shard glob, banner label). `zstd` is the
# zstd level-1 shards (JSONBench's `_files_zstd` form, decompressed by READ_JSONL as
# it streams); `jsonl` is the same shards decompressed.
_FORMATS = {
    "zstd": (_fetch_data.fetch_zstd, os.path.join(_DATA_DIR, "zstd"), "file_*.json.zst", "zstd -1"),
    "jsonl": (_fetch_data.fetch, os.path.join(_DATA_DIR, "decompressed"), "file_*.jsonl", "decompressed"),
}


def _load_jsonbench_baseline(path: str) -> tuple[dict[str, float], str | None]:
    """Load our local DuckDB JSONBench baseline: positional `result: [[t1,t2,t3], ...]`
    (matching the upstream JSONBench/ClickBench convention), mapped to `Q1`.. by index."""
    if not os.path.exists(path):
        return {}, None
    import json

    with open(path) as f:
        data = json.load(f)
    by_name: dict[str, float] = {}
    for ix, runs in enumerate(data.get("result", []), start=1):
        valid = [t for t in runs if t is not None]
        if valid:
            by_name[f"Q{ix}"] = min(valid) * 1000.0
    return by_name, data.get("machine")


def _run_query(fn, glob_path) -> tuple[float, int]:
    gc.collect()
    t0 = time.monotonic_ns()
    rows = fn(glob_path)
    elapsed_ms = (time.monotonic_ns() - t0) / 1e6
    return elapsed_ms, len(rows)


def main() -> int:
    parser = argparse.ArgumentParser(description="JSONBench benchmark vs DuckDB (Opteryx SQL via READ_JSONL)")
    parser.add_argument("--size", type=int, default=10, choices=(1, 10, 100), help="Dataset size in millions of rows (default: 10)")
    parser.add_argument("--iterations", type=int, default=2, help="Warm iterations per query (default: 2)")
    parser.add_argument(
        "--format",
        default="zstd",
        choices=sorted(_FORMATS),
        help="Shard format READ_JSONL scans: zstd level-1 (default) or decompressed jsonl",
    )
    parser.add_argument("--skip-fetch", action="store_true", help="Don't fetch/recompress data; fail if missing")
    parser.add_argument(
        "--duckdb-baseline",
        type=str,
        default=None,
        help="Path to DuckDB baseline JSON (default: duckdb/results.local.<size>m.json)",
    )
    args = parser.parse_args()

    fetcher, shard_dir, shard_pattern, format_label = _FORMATS[args.format]
    if args.skip_fetch:
        paths = sorted(glob.glob(os.path.join(shard_dir, shard_pattern)))[: args.size]
        if len(paths) < args.size:
            print(f"ERROR: expected {args.size} {args.format} shard(s) in {shard_dir}, found {len(paths)}")
            return 1
    else:
        paths = fetcher(args.size)

    baseline_path = args.duckdb_baseline or os.path.join(_DUCKDB_DIR, f"results.local.{args.size}m.json")
    duckdb_min, duckdb_machine = _load_jsonbench_baseline(baseline_path)

    import opteryx as _opteryx

    data_size = sum(os.path.getsize(p) for p in paths)
    print_banner(
        title="JSONBENCH BENCHMARK",
        opteryx_version=_opteryx.__version__,
        metadata=[
            ("Dataset", f"Bluesky NDJSON, {args.size}m rows ({data_size / 1e9:.2f}GB {format_label})"),
            ("Queries", str(len(QUERIES))),
            ("Iterations", f"{args.iterations} warm runs per query"),
        ],
        duckdb_machine=duckdb_machine if duckdb_min else None,
        duckdb_query_count=len(duckdb_min) if duckdb_min else None,
    )

    # Scope a glob to exactly this run's shards (see opteryx/runner.py's
    # shard_glob). Done here, before the timed loop, so the symlink-directory
    # setup is never absorbed into whichever query happens to run first. The
    # shards themselves are read unmodified — nothing rewrites the dataset.
    glob_path = shard_glob(paths)

    print_header("Query", args.iterations, has_baseline=bool(duckdb_min))

    csv_writer, csv_path, csv_handle = open_results_csv(
        _RESULTS_DIR,
        fieldnames=["variant", "query", "run", "status", "elapsed_ms", "row_count", "duckdb_min_ms", "error"],
    )

    passed = 0
    failed = 0
    failures: list[tuple[str, str]] = []
    suite_start = time.monotonic_ns()
    opteryx_total_min = 0.0
    duckdb_total_min = 0.0
    compared = 0

    try:
        for name, fn in QUERIES:
            d_ms = duckdb_min.get(name) if duckdb_min else None
            times: list[float] = []
            had_failure = False
            for run_ix in range(1, args.iterations + 1):
                try:
                    elapsed_ms, rows = _run_query(fn, glob_path)
                except Exception as err:
                    msg = f"{type(err).__name__}: {err}"
                    failures.append((name, msg))
                    failed += 1
                    had_failure = True
                    csv_writer.writerow(
                        {
                            "variant": args.format,
                            "query": name,
                            "run": run_ix,
                            "status": "error",
                            "elapsed_ms": "",
                            "row_count": 0,
                            "duckdb_min_ms": f"{d_ms:.3f}" if d_ms is not None else "",
                            "error": msg,
                        }
                    )
                    csv_handle.flush()
                    print_error_row(name, msg)
                    break
                times.append(elapsed_ms)
                csv_writer.writerow(
                    {
                        "variant": args.format,
                        "query": name,
                        "run": run_ix,
                        "status": "ok",
                        "elapsed_ms": f"{elapsed_ms:.3f}",
                        "row_count": rows,
                        "duckdb_min_ms": f"{d_ms:.3f}" if d_ms is not None else "",
                        "error": "",
                    }
                )
                csv_handle.flush()
            if had_failure or not times:
                continue
            passed += 1
            print_row(name, times, args.iterations, d_ms)
            if d_ms is not None:
                opteryx_total_min += min(times)
                duckdb_total_min += d_ms
                compared += 1
    finally:
        csv_handle.close()

    print("─" * 100)
    if compared:
        print_total_row(opteryx_total_min, duckdb_total_min, compared, args.iterations)
    print()

    elapsed_s = (time.monotonic_ns() - suite_start) / 1e9
    print(
        f"\033[38;2;26;185;67m{passed} passed\033[0m, "
        f"\033[38;2;255;121;198m{failed} failed\033[0m   "
        f"({elapsed_s:.1f}s)"
    )
    print(f"  results: {os.path.relpath(csv_path, _REPO_ROOT)}")
    if duckdb_min:
        print(f"  baseline: {os.path.relpath(baseline_path, _REPO_ROOT)}")
    else:
        print(f"  baseline: none found at {os.path.relpath(baseline_path, _REPO_ROOT)} (run `make jsonbench-duckdb`)")

    if failures:
        print()
        print("\033[38;2;139;233;253m\033[3mFAILURES\033[0m")
        for name, err in failures:
            print(f"  {name}: {err}")

    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
