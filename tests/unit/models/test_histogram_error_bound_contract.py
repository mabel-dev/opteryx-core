# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
The native writer's bounded histogram (src/cpp/planner/file_stats.hpp
`redistribute`, the port of opteryx_catalog `_redistribute_histograms`) meets the
catalog's error-bound CONTRACT, which the top-N key bound uses as a PROOF
(manifest_prune.hpp topn_row_bound; docs/TOPN_KEY_BOUND_PREDICATE_DESIGN.md §4).

With B bins, F fine bins, span = max - min, edge(b) = min + b * span / (B - 1) and
m = span / (F - 1) + max(|min|, |max|) / 2**50 + 1, for every bin b:
  values >= edge(b) - m      number at least sum(hist[b:]) - (B - b)
  values <= edge(b + 1) + m  number at least sum(hist[:b + 1]) - (b + 1)
"""

import os
import random
import sys
from fractions import Fraction

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import pytest

from draken.draken_native import DrakenType
from draken.interop.vector_sequence import vector_from_sequence
from draken.morsels.morsel import Morsel
from opteryx.compiled.planner.native_manifest import FileStats

BINS = 32
FINE_BINS = BINS * 8


def _violations(values, hist, vmin, vmax):
    span = vmax - vmin
    margin = Fraction(span, FINE_BINS - 1) + Fraction(max(abs(vmin), abs(vmax)), 2**50) + 1
    bad = []
    for b in range(BINS):
        low = vmin + Fraction(b * span, BINS - 1) - margin
        high = vmin + Fraction((b + 1) * span, BINS - 1) + margin
        if sum(1 for v in values if v >= low) < sum(hist[b:]) - (BINS - b):
            bad.append(("tail", b))
        if sum(1 for v in values if v <= high) < sum(hist[: b + 1]) - (b + 1):
            bad.append(("head", b))
    return bad


@pytest.mark.parametrize("seed", range(40))
def test_native_bounded_histogram_meets_the_contract(seed):
    rng = random.Random(seed)
    base = rng.choice([0, -(10**6), 2**62 - 10**9, 1_372_708_800_000_000])
    width = rng.choice([97, 10**4, 10**9])
    stats = FileStats()
    values = []
    groups = 0
    for _ in range(rng.randint(1, 9)):
        lo = base + rng.randint(0, width)
        if rng.random() < 0.15:
            group = [lo] * rng.randint(1, 50)
        else:
            hi = lo + rng.randint(1, width)
            group = [rng.choice([lo, hi, rng.randint(lo, hi)]) for _ in range(rng.randint(2, 600))]
        group[rng.randrange(len(group))] = None
        morsel = Morsel()
        morsel.append_vector("k", vector_from_sequence(group, dtype=DrakenType.INT64))
        stats.add_row_group(morsel)
        values.extend(v for v in group if v is not None)
        groups += 1
    rows = len(values) + groups
    manifest = stats.file_row("f.parquet", "PARQUET", rows, 1, groups, stats.uncompressed_size)
    vmin, vmax = min(values), max(values)
    if vmin == vmax:
        return
    hist = manifest.histogram(0, 0)
    assert hist is not None and len(hist) == BINS and sum(hist) == len(values)
    assert _violations(values, hist, vmin, vmax) == [], seed
