"""`native_manifest.iceberg_position_deletes` (src/cpp/planner/iceberg_position_deletes.hpp):
Iceberg v2 position delete rows gathered per data file, ascending and distinct."""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

from draken import vector_from_sequence  # noqa: E402
from draken.draken_native import DrakenType  # noqa: E402
from draken.morsels.morsel import Morsel  # noqa: E402

from opteryx.compiled.planner.native_manifest import iceberg_position_deletes  # noqa: E402

A, B = "s3://bucket/data/a-long-enough-name.parquet", "s3://bucket/data/b.parquet"


def _morsel(rows, pos_type=DrakenType.INT64):
    return Morsel.from_vectors(
        [b"file_path", b"pos"],
        [
            vector_from_sequence([path for path, _ in rows], DrakenType.VARCHAR),
            vector_from_sequence([pos for _, pos in rows], pos_type),
        ],
    )


def _run(*delete_files):
    return [(list(rows), names) for rows, names in iceberg_position_deletes([A, B], delete_files)]


def test_rows_are_merged_sorted_and_distinct_across_delete_files():
    got = _run(
        ("d1", [0, 1], [_morsel([(A, 9), (B, 4)]), _morsel([(A, 2)])]),
        ("d2", [0], [_morsel([(A, 5), (A, 9), (A, 2**32 - 1)])]),
    )
    assert got == [([2, 5, 9, 2**32 - 1], ["d1", "d2"]), ([4], ["d1"])]


def test_rows_of_a_data_file_the_delete_file_is_not_in_force_for_are_dropped():
    got = _run(("d1", [1], [_morsel([(A, 1), (B, 2), ("s3://bucket/gone", 3)])]), ("d2", [0], []))
    assert got == [([], []), ([2], ["d1"])]


def test_repeated_rows_of_one_delete_file_count_once():
    rows = [(A, 3), (B, 1), (A, 1), (A, 3)]
    morsel = _morsel(rows * 50)
    assert _run(("d", [0, 1], [morsel])) == [([1, 3], ["d"]), ([1], ["d"])]
    assert _run(("d", [0, 1], [_morsel([(A, 7)] * 100)])) == [([7], ["d"]), ([], [])]


@pytest.mark.parametrize(
    "rows, pos_type, reason",
    [
        ([(A, -1)], "INT64", "deletes row -1"),
        ([(A, 2**32)], "INT64", "deletes row 4294967296"),
        ([(A, None)], "INT64", "null file_path or pos"),
        ([(None, 1)], "INT64", "null file_path or pos"),
        ([(A, 1)], "INT32", "not \\(file_path string, pos long\\)"),
    ],
)
def test_a_malformed_delete_file_is_refused_by_name(rows, pos_type, reason):
    # built here: pytest keeps parametrize values to exit, which nanobind reports as a leak
    morsel = _morsel(rows, getattr(DrakenType, pos_type))
    with pytest.raises(ValueError, match=f"d1 cannot be read: .*{reason}"):
        _run(("d1", [0], [morsel]))


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-q"])
