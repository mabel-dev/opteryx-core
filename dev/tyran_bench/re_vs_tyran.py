"""Python `re` vs tyran at real fleet call sites, through the Python API.

Each case is one site's pattern on real input. Timed per call, interleaved
re / tyran each round (min of the rounds):

  re           pattern.findall(str)                              — the site today
  tyran        encode, Regex.findall(bytes), rebuild re.findall's
               output (strings / tuples) and decode              — a drop-in swap
  tyran raw    Regex.findall(bytes) only, spans out              — the engine plus
                                                                   the boundary
  compile      re.compile after re.purge() vs tyran.compile + Regex

Every case first checks the drop-in output equals re's on every input, and
stops on a disagreement. Not covered: tarchia/memory.py INDEX_LINK — tyran
refuses it (non-ASCII inside a character class).

    python dev/tyran_bench/re_vs_tyran.py [--rounds 7] [--fleet ~/Nextcloud]
"""

import argparse
import os
import re
import sys
import time
from pathlib import Path

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "..", ".."))

import tyran

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent


def sql_queries():
    return [
        q
        for q in (ROOT / "scratch/ClickBench/umbra-parquet/queries.sql").read_text().splitlines()
        if q.strip()
    ]


def class_names():
    # The names query_session.py:563 splits: classes defined under opteryx/.
    names = set()
    for path in (ROOT / "opteryx").rglob("*.py"):
        names.update(re.findall(r"^class ([A-Z]\w*)", path.read_text(), re.M))
    return sorted(names)


def texts(paths):
    return [path.read_text() for path in paths]


def cases(fleet):
    from opteryx.utils.formatter import _TOKEN_PATTERN

    docs = texts(sorted((ROOT / "docs").glob("*.md")))
    xb500 = texts(sorted((fleet / "xb500.opteryx/docs").glob("*.md"))) + texts(
        [fleet / "xb500.opteryx/.github/workflows/deploy.yaml"]
    )
    return [
        # short inputs
        ("formatter.py:187 tokens", _TOKEN_PATTERN.pattern, sql_queries()),
        ("query_session.py:563 camel", r"[A-Z][a-z]*|[0-9]+", class_names()),
        # long text
        ("tarchia memory.py BACKTICK", r"`([^`\n]+)`", docs),
        ("tarchia memory.py WIKI_LINK", r"\[\[([^\]]+)\]\]", docs),
        ("tarchia memory.py MD_LINK", r"\]\(([^)\s/]+\.md)\)", docs),
        (
            "xb500 inventory _SA_RE",
            r"[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]*\.?(?:iam\.)?gserviceaccount\.com",
            xb500,
        ),
        (
            "xb500 inventory _IMAGE_RE",
            r"((?:[a-z0-9-]+-)?docker\.pkg\.dev/[^\s\"',]+|gcr\.io/[^\s\"',]+)",
            xb500,
        ),
        ("xb500 inventory _GS_RE", r"gs://[a-zA-Z0-9._-]+", xb500),
        ("xb500 inventory _SECRET_RE", r"projects/[^/]+/secrets/([A-Za-z0-9_-]+)", xb500),
        (
            "xb500 inventory _URL_RE",
            r"https://[a-zA-Z0-9._-]+(?:\.run\.app|\.opteryx\.app|\.joocer\.com)[^\s\"',]*",
            xb500,
        ),
    ]


def drop_in(regex, subject):
    # re.findall's shape: whole match with no group, the group with one, a tuple
    # with several; a group the match did not use is "".
    data = subject.encode()
    groups = regex.group_count

    def text(span):
        return "" if span is None else data[span[0] : span[1]].decode()

    matches = regex.findall(data)
    if groups == 0:
        return [text(m[0]) for m in matches]
    if groups == 1:
        return [text(m[1]) for m in matches]
    return [tuple(text(span) for span in m[1:]) for m in matches]


def per_call(fn, inputs, budget=0.05):
    # Seconds per input: loop the inputs until `budget` has passed.
    loops = 0
    start = time.perf_counter()
    while True:
        for subject in inputs:
            fn(subject)
        loops += 1
        elapsed = time.perf_counter() - start
        if elapsed >= budget:
            return elapsed / (loops * len(inputs))


def compile_cost(pattern, budget=0.05):
    encoded = pattern.encode()

    def with_re():
        re.purge()
        re.compile(pattern)

    def with_tyran():
        tyran.Regex(tyran.compile(encoded))

    return [per_call(lambda _: fn(), [None], budget) for fn in (with_re, with_tyran)]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=7)
    parser.add_argument("--fleet", type=Path, default=ROOT.parent)
    args = parser.parse_args()

    print(f"{'case':32} {'inputs':>6} {'avg len':>8} {'re µs':>9} {'tyran µs':>9} "
          f"{'raw µs':>9} {'swap ×':>7} {'raw ×':>7} {'re cmp µs':>10} {'ty cmp µs':>10}")
    for name, pattern, inputs in cases(args.fleet):
        compiled = re.compile(pattern)
        regex = tyran.Regex(tyran.compile(pattern.encode()))
        for subject in inputs:
            expected = compiled.findall(subject)
            actual = drop_in(regex, subject)
            if actual != expected:
                raise SystemExit(f"{name}: tyran disagrees with re on {subject[:80]!r}\n"
                                 f"  re:    {expected[:5]}\n  tyran: {actual[:5]}")
        encoded = [s.encode() for s in inputs]
        best = [float("inf")] * 3
        arms = (
            (compiled.findall, inputs),
            (lambda s: drop_in(regex, s), inputs),
            (regex.findall, encoded),
        )
        for round_ in range(args.rounds):
            # Rotate which arm goes first, so no arm always runs in the same slot.
            for k in range(3):
                arm = (round_ + k) % 3
                best[arm] = min(best[arm], per_call(*arms[arm]))
        re_cmp, ty_cmp = (
            min(c) for c in zip(*(compile_cost(pattern) for _ in range(args.rounds)))
        )
        avg_len = sum(map(len, inputs)) / len(inputs)
        re_t, ty_t, raw_t = (t * 1e6 for t in best)
        print(f"{name:32} {len(inputs):6} {avg_len:8.0f} {re_t:9.2f} {ty_t:9.2f} {raw_t:9.2f} "
              f"{re_t / ty_t:7.2f} {re_t / raw_t:7.2f} {re_cmp * 1e6:10.1f} {ty_cmp * 1e6:10.1f}")
    print("× = re time / tyran time: above 1 means tyran is faster.")


if __name__ == "__main__":
    main()
