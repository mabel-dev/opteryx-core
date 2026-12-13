# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Manifest.topn_row_bound - the proven bound T of `ORDER BY <col> [DESC] LIMIT n`.

At least `limit` NON-NULL rows lie at or beyond T, so `col >= T` (DESC) /
`col <= T` (ASC) keeps the whole answer (native topn_row_bound in
src/cpp/planner/manifest_prune.hpp; docs/TOPN_KEY_BOUND_PREDICATE_DESIGN.md §3).
A file's non-null rows all lie within its bounds; a histogram bin's rows lie
within opteryx_catalog `_redistribute_histograms`' CONTRACT margin of it.
"""

from __future__ import annotations

import os
import random
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import pytest

from opteryx.models import QueryTelemetry
from opteryx.planner.optimizer.strategies.group_limit_key_bound import GroupLimitKeyBoundStrategy
from opteryx.planner.plan_context import PlanContext
from opteryx.types.logical_type import INT64
from opteryx.types.logical_type import VARBINARY
from opteryx.types.logical_type import VARCHAR
from opteryx.types.schema import RelationSchema
from tests.manifests import FileSpec
from tests.manifests import build_manifest

# Bound columns are minted by a query's ColumnTable; these tests share one.
_PLAN_CONTEXT = PlanContext()
BINS = 32


def _schema(column_type=INT64):
    return RelationSchema(
        name="t",
        columns=[_PLAN_CONTEXT.columns.relation_column("t", "k", column_type=column_type)],
    )


def _file(path, lo, hi, rows, nulls=0, histogram=False):
    return FileSpec(
        file_path=path,
        record_count=rows,
        lower_bounds={0: lo},
        upper_bounds={0: hi},
        null_value_counts={} if nulls is None else {0: nulls},
        histogram_bins=BINS if histogram else None,
    )


def _exact_histogram(values):
    """The exact kernel's bins over [min, max]: value -> int(frac * (BINS - 1))."""
    lo, hi = min(values), max(values)
    counts = [0] * BINS
    for v in values:
        counts[min(BINS - 1, int((v - lo) / (hi - lo) * (BINS - 1)))] += 1
    return counts


def _histograms(per_file):
    from draken import draken_native as _dn

    return {
        "histogram_counts": _dn.vector_array_from_sequence(
            [[counts] for counts in per_file], element_type=_dn.DrakenType.INT64.value, nesting_depth=2
        )
    }


def _bound(files, descending, limit, sketches=None, column_type=INT64):
    return build_manifest(_schema(column_type), files, sketches=sketches).topn_row_bound("k", descending, limit)


def test_desc_bound_is_the_top_file_min_once_it_holds_the_limit():
    files = [_file("a", 1, 20, 10), _file("b", 21, 40, 10), _file("c", 41, 60, 10), _file("d", 61, 80, 10)]
    assert _bound(files, True, 5) == ("value", 61)


def test_asc_is_the_mirror():
    files = [_file("a", 1, 20, 10), _file("b", 21, 40, 10), _file("c", 41, 60, 10), _file("d", 61, 80, 10)]
    assert _bound(files, False, 5) == ("value", 20)


def test_files_are_taken_by_their_near_bound_not_their_far_one():
    # A(lo 50), B(lo 10), C(lo 5): 3 rows each. Rows >= 10 are A's and B's - 6 >= 5 -
    # so T = 10, which excludes D (max 8). Taking files by their max instead would
    # fold C in first and settle for T = 5.
    files = [_file("A", 50, 100, 3), _file("C", 5, 95, 3), _file("B", 10, 90, 3), _file("D", 7, 8, 1)]
    assert _bound(files, True, 5) == ("value", 10)


def test_a_tie_at_the_bound_is_inclusive():
    files = [_file("winner", 100, 100, 5), _file("tied", 100, 100, 5), _file("loser", 1, 99, 100)]
    # `k >= 100` keeps "tied": T is never past a value that holds answer rows
    assert _bound(files, True, 5) == ("value", 100)


def test_nulls_are_not_counted_and_an_unknown_null_count_proves_nothing():
    # 10 records but 8 NULLs: 2 non-null rows at or above 90, short of 5, so T falls to 40
    low = _file("low", 0, 10, 10)
    assert _bound([_file("top", 90, 100, 10, nulls=0), _file("mid", 40, 50, 10), low], True, 5) == ("value", 90)
    assert _bound([_file("top", 90, 100, 10, nulls=8), _file("mid", 40, 50, 10), low], True, 5) == ("value", 40)
    assert _bound([_file("top", 90, 100, 10, nulls=None), _file("mid", 40, 50, 10), low], True, 5) == ("value", 40)


def test_a_file_without_bounds_proves_nothing():
    files = [_file("high", 90, 100, 5), FileSpec(file_path="no_stats", record_count=1000), _file("low", 0, 10, 5)]
    assert _bound(files, True, 5) == ("value", 90)


def test_nothing_is_proven_past_the_rows_there_are():
    assert _bound([_file("a", 1, 10, 5), _file("b", 11, 20, 5)], True, 1000) is None


def test_a_bound_that_excludes_nothing_is_none():
    # every row is >= 1, the near extreme: `k >= 1` would keep every file
    assert _bound([_file("a", 1, 10, 5), _file("b", 1, 20, 5)], True, 10) is None


def test_unresolvable_column_and_non_positive_limit_are_none():
    manifest = build_manifest(_schema(), [_file("a", 1, 10, 5)])
    assert manifest.topn_row_bound("missing", True, 1) is None
    assert manifest.topn_row_bound("k", True, 0) is None


def test_histogram_proves_a_bound_the_file_bounds_cannot():
    # both files start at 0; only file one's histogram shows its top rows sit above 900
    one, two = list(range(1000)), list(range(901))
    files = [_file("one", 0, 999, 1000, histogram=True), _file("two", 0, 900, 901, histogram=True)]
    kind, threshold = _bound(files, True, 5, _histograms([_exact_histogram(one), _exact_histogram(two)]))
    assert kind == "value" and 900 < threshold <= 995
    assert sum(1 for v in one + two if v >= threshold) >= 5
    kind, threshold = _bound(files, False, 5, _histograms([_exact_histogram(one), _exact_histogram(two)]))
    assert kind == "value" and 0 <= threshold < 100
    assert sum(1 for v in one + two if v <= threshold) >= 5


def test_a_histogram_of_another_width_or_total_is_not_used():
    one = list(range(1000))
    good = _exact_histogram(one)
    files = [_file("one", 0, 999, 1000, histogram=True), _file("two", 0, 900, 901)]
    wrong_total = good[:-1] + [good[-1] + 7]
    assert _bound(files, True, 5, _histograms([wrong_total, [0] * BINS])) is None
    files = [_file("one", 0, 999, 1000), _file("two", 0, 900, 901)]  # histogram_bins unknown
    assert _bound(files, True, 5, _histograms([good, [0] * BINS])) is None


def test_string_keys_bound_by_file():
    files = [_file("low", "apple", "banana", 3), _file("high", "kiwi", "melon", 3)]
    assert _bound(files, True, 3, column_type=VARCHAR) == ("file", 1)


@pytest.mark.parametrize("seed", range(40))
def test_every_bound_is_sound_against_the_true_values(seed):
    """Random files with exact histograms: whatever T comes back, at least `limit`
    non-null true values lie at or beyond it."""
    rng = random.Random(seed)
    files, histograms, values = [], [], []
    for i in range(rng.randint(1, 6)):
        lo = rng.randint(-10**6, 10**6)
        file_values = [rng.randint(lo, lo + rng.randint(1, 10**5)) for _ in range(rng.randint(2, 400))]
        if min(file_values) == max(file_values):
            file_values.append(min(file_values) + 1)
        nulls = rng.randint(0, 5)
        files.append(_file(f"f{i}", min(file_values), max(file_values), len(file_values) + nulls, nulls, True))
        histograms.append(_exact_histogram(file_values))
        values.extend(file_values)
    for descending in (True, False):
        for limit in (1, 5, 50, len(values) // 2, len(values)):
            found = _bound(files, descending, limit, _histograms(histograms))
            if found is None:
                continue
            kind, threshold = found
            assert kind == "value"
            beyond = sum(1 for v in values if (v >= threshold if descending else v <= threshold))
            assert beyond >= limit, (descending, limit, threshold, beyond)


def _asc_string_threshold(files, limit):
    manifest = build_manifest(_schema(VARCHAR), files)
    found = GroupLimitKeyBoundStrategy(QueryTelemetry.detached())._row_bound(None, manifest, "k", VARCHAR, limit, False)
    return None if found is None else found[0]


def _string_file(path, lo, hi, rows):
    return _file(path, lo, hi, rows)


def test_asc_string_bound_is_above_every_truncated_max_it_relies_on():
    # Stored maxes "ab" and "abc" may be prefixes of the true maxes. Ranked by stored
    # max, "ab" comes first; inc("abc") = "abd" is BELOW inc("ab") = "ac", so a T from
    # the proving file alone would drop the "ab" file's rows in ["abd", "ac").
    files = [
        _string_file("short", "aa", "ab", 3),
        _string_file("long", "aa", "abc", 3),
        _string_file("far", "zz", "zzz", 3),
    ]
    threshold = _asc_string_threshold(files, 6)
    assert threshold == b"ac", threshold


def test_asc_string_bound_with_no_successor_is_not_used():
    # a stored max of all-0xFF bytes has no inc, so nothing above it is proven
    files = [_string_file("top", b"\x00", b"\xff\xff", 3), _string_file("far", b"\xff\xff", b"\xff\xff", 3)]
    manifest = build_manifest(_schema(VARBINARY), files)
    assert GroupLimitKeyBoundStrategy(QueryTelemetry.detached())._row_bound(
        None, manifest, "k", VARBINARY, 3, False) is None
