#!/usr/bin/env python
"""
Test the engine directly: run SQL, find past SQL, and read benchmark runs.

    gui                      open the window
    gui sql "SELECT ..."     run SQL; `gui sql -` reads it from stdin
    gui history [text]       list past SQL containing text
    gui rerun <number>       run one of those again
    gui bench [text]         list benchmark runs by suite, commit or day
    gui bench <number>       show one run against an earlier one
    gui bench run [target]   run a benchmark, or list the ones that can be run

`gui` is an alias for `python <checkout>/dev/gui`. See dev/README.md.
"""

import argparse
import shutil
import subprocess
import sys

import bench
import core

RED, GREEN, RESET = "\033[31m", "\033[32m", "\033[0m"


def paint(text, color):
    return f"{color}{text}{RESET}" if sys.stdout.isatty() else text


def main(arguments=None):
    parser = argparse.ArgumentParser(
        prog="gui", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    actions = parser.add_subparsers(dest="action", metavar="action")
    yes = {"action": "store_true", "help": "run statements that change something without asking"}

    action = actions.add_parser("sql", help="run SQL")
    action.add_argument("sql", help="the SQL, or - to read it from stdin")
    action.add_argument("--yes", **yes)
    action = actions.add_parser("history", help="list past SQL")
    action.add_argument("text", nargs="*")
    action = actions.add_parser("rerun", help="run past SQL again")
    action.add_argument("number", type=int)
    action.add_argument("--yes", **yes)
    action = actions.add_parser("bench", help="list or show benchmark runs")
    action.add_argument("text", nargs="*")

    args = parser.parse_args(arguments)
    try:
        if args.action == "sql":
            return run(sys.stdin.read() if args.sql == "-" else args.sql, args.yes)
        if args.action == "rerun":
            sql = core.past_sql(args.number)
            print(sql + "\n")
            return run(sql, args.yes)
        if args.action == "history":
            return history(" ".join(args.text))
        if args.action == "bench" and args.text[:1] == ["run"]:
            return run_benchmark(args.text[1:])
        if args.action == "bench":
            return benchmarks(" ".join(args.text))
        import server

        return server.serve()
    # The engine refuses to load, saying what to do, when its source is newer than its build.
    except (LookupError, ImportError) as error:
        print(paint(error, RED), file=sys.stderr)
        return 1


def run(sql, yes):
    try:
        result = core.run(sql, "terminal", confirmed=yes)
    except core.NeedsConfirmation as change:
        if not sys.stdin.isatty():
            print(f"{change} changes data. Nothing has run; add --yes to run it.", file=sys.stderr)
            return 1
        if input(f"{change} changes data. Type yes to run it: ").strip().lower() != "yes":
            print("Nothing has run.")
            return 1
        result = core.run(sql, "terminal", confirmed=True)

    if result["status"] == "stopped":
        print("Stopped.", file=sys.stderr)
        return 130
    if result["status"] == "failed":
        from opteryx.utils.sql import underline

        print(f"{paint('Failed', RED)}: {result['error']}", file=sys.stderr)
        marked = underline(sql, result["position"])
        if marked:
            print(f"\n{marked}", file=sys.stderr)
        return 1

    if result["affected"] is not None:
        print(f"{core.count(result['affected'], 'row')} changed in {core.duration(result['ms'])}")
        return 0
    from opteryx.utils.display import format_table

    names, types = zip(*result["columns"])
    terminal = sys.stdout.isatty()
    width = shutil.get_terminal_size().columns if terminal else None
    print(format_table(names, types, result["rows"], display_width=width, colorize=terminal))
    if result["more"]:
        shown = core.count(len(result["rows"]), "row")
        print(f"First {shown} in {core.duration(result['ms'])}. There are more.")
    else:
        print(f"{core.count(len(result['rows']), 'row')} in {core.duration(result['ms'])}")
    return 0


def history(text):
    entries = core.past(text, limit=30)
    if not entries:
        print("No past query matches.")
    for entry in reversed(entries):
        times = f", run {entry['times']} times" if entry["times"] > 1 else ""
        line = " ".join(entry["sql"].split())
        width = max(20, shutil.get_terminal_size().columns - 8)
        print(f"{entry['id']:>6}  {line if len(line) <= width else line[: width - 1] + '…'}")
        print(f"        {entry['day']} {entry['at']}, {entry['outcome']}, {entry['source']}{times}")
    return 0


def benchmarks(text):
    # A commit can be all digits too, but is longer than any run number.
    if text.isdigit() and len(text) < 7:
        return benchmark(int(text))
    found = bench.runs(text, limit=30)
    if not found:
        print("No benchmark run matches.")
    for item in reversed(found):
        ratio = f"{item['ratio']:.2f}x DuckDB" if item["ratio"] else ""
        print(
            f"{item['number']:>6}  {item['day']:>12} {item['at']}  {item['commit']}  "
            f"{core.duration(item['total']):>12}  {ratio:<12}  {item['name']}"
            + (f"  {paint(item['note'], RED)}" if item["note"] else "")
        )
    return 0


def run_benchmark(words):
    targets = sorted(bench.TARGETS.values())
    if len(words) != 1 or words[0] not in targets:
        print("Choose one to run, for example: gui bench run clickbench-rugo\n\n  " + "\n  ".join(targets))
        return 1 if words else 0
    before = bench.run_count()
    code = subprocess.run(["make", words[0]], cwd=core.REPO, env=core.ENVIRONMENT).returncode
    number = bench.made_since(words[0], before)
    if number:
        print()
        benchmark(number)
    return code


def benchmark(number):
    item, base, others = bench.compare(number)
    best = bench.fastest(item, others)
    best_queries = best["queries"] if best else {}
    print(f"{item['name']}, {item['day']} {item['at']}, commit {item['commit']}")
    print(f"Total of best times {core.duration(item['total'])}" + (f", {item['note']}" if item["note"] else ""))
    if best and best["number"] == number:
        print("This is the best run so far.")
    elif best:
        print(
            f"Best run {core.duration(best['total'])}, {best['day']} {best['at']}, "
            f"commit {best['commit']}, number {best['number']}"
        )
    if base:
        print(
            f"Compared with {base['day']} {base['at']}, commit {base['commit']}, "
            f"{core.duration(base['total'])}"
        )
    else:
        print("There is no earlier complete run from another commit to compare with.")
    rows = bench.differences(item, base)
    wide = max(len("query"), *(len(row[0]) for row in rows))
    print(f"\n{'query':<{wide}} {'this ms':>10} {'was ms':>10} {'change':>8} {'best ms':>10} {'duckdb':>10} {'ratio':>7}")

    def cell(value, form):
        return "-" if value is None else format(value, form)

    for query, ms, was, change, duck, failed in rows:
        ratio = ms / duck if ms is not None and duck else None
        moved = f"{cell(change, '+.0f') + ('%' if change is not None else ''):>8}"
        if change is not None and abs(change) >= 10:
            moved = paint(moved, RED if change > 0 else GREEN)
        print(
            f"{query:<{wide}} {cell(ms, ',.1f'):>10} {cell(was, ',.1f'):>10} {moved} "
            f"{cell(best_queries.get(query, [None])[0], ',.1f'):>10} {cell(duck, ',.1f'):>10} {cell(ratio, '.2f'):>7}"
            + (f"  {paint('failed', RED)}" if failed else "")
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
