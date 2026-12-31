"""Selection on a sorted table whose manifest does not give every file's extent on the sort
key, as an Iceberg manifest may not for a string column."""

import pytest

from opteryx.planner.compaction import CompactionFile
from opteryx.planner.compaction import MIN_SIZE_BYTES
from opteryx.planner.compaction import SelectionOutcome
from opteryx.planner.compaction import select_compaction_plan
from opteryx.planner.compaction import select_final_compaction_plan

MB = 1024 * 1024
SETTLED = MIN_SIZE_BYTES + MB


def _files(*sizes, deleted=0):
    return [CompactionFile(row, f"f{row}", 100, size, deleted) for row, size in enumerate(sizes)]


def _regular(entries, ranges):
    return select_compaction_plan(entries, "k", ranges)


def _final(entries, ranges):
    return select_final_compaction_plan(entries, "k", ranges, disk_budget=100 * 1024 * MB)


@pytest.mark.parametrize("select", [_regular, _final])
def test_unsettled_files_are_merged_and_sorted(select):
    entries = _files(900 * MB, SETTLED, 800 * MB)
    result = select(entries, [])
    assert result.outcome is SelectionOutcome.PLANNED
    assert sorted(entry.row for entry in result.plan.files) == [0, 2]
    assert (result.plan.mode, result.plan.sort_column) == ("sort-aware", "k")


@pytest.mark.parametrize("select", [_regular, _final])
@pytest.mark.parametrize("sizes", [(SETTLED, SETTLED), (SETTLED, 900 * MB), (900 * MB,)])
def test_a_table_with_nothing_to_merge_is_left_alone(select, sizes):
    assert select(_files(*sizes), []).plan is None


@pytest.mark.parametrize("select", [_regular, _final])
def test_files_with_an_extent_go_first(select):
    entries = _files(900 * MB, 800 * MB, 900 * MB, 800 * MB)
    ranges = [(entries[0], 0, 10), (entries[1], 5, 15)]
    assert sorted(entry.row for entry in select(entries, ranges).plan.files) == [0, 1]


def test_a_final_pass_joins_the_smallest_files():
    result = _final(_files(MB, 2 * MB, SETTLED), [])
    assert sorted(entry.row for entry in result.plan.files) == [0, 1]
