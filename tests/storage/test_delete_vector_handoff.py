# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Merge-on-read deletes from a manifest to the scan
(docs/ICEBERG_V3_DELETION_VECTORS_DESIGN.md §5): where a file's delete vector is, and
its positions, handed over as one native buffer.
"""

import array
import io
import os
import sys

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

from opteryx.compiled.planner.native_manifest import NativeManifestBuilder  # noqa: E402
from opteryx.compiled.planner.native_manifest import decode_manifest_parquet  # noqa: E402
from opteryx.operators._operators import DeleteAdmissionHandle  # noqa: E402
from opteryx.types.logical_type import DrakenType  # noqa: E402


def _builder():
    return NativeManifestBuilder(("v",), (DrakenType.INT32,), True, True)


def _decode(rows):
    """A manifest of (path, deleted count, delete file, offset, size) rows, written by
    the catalog's encoder and read back."""
    from opteryx_catalog.catalog.manifest import encode_parquet_manifest

    entries = [
        {
            "file_path": path,
            "file_format": "parquet",
            "record_count": 100,
            "file_size_in_bytes": 1,
            "deleted_record_count": deleted,
            "delete_file_path": where,
        }
        for path, deleted, where, _, _ in rows
    ]
    # The catalog release installed here may predate these two columns.
    table = pq.read_table(io.BytesIO(encode_parquet_manifest(entries)))
    for name, at in (("delete_content_offset", 3), ("delete_content_size", 4)):
        if name in table.column_names:
            table = table.drop([name])
        table = table.append_column(name, pa.array([row[at] for row in rows], pa.int64()))
    sink = io.BytesIO()
    pq.write_table(table, sink)
    return _redecode(sink.getvalue())


def _redecode(data):
    return decode_manifest_parquet(data, ("v",), (DrakenType.INT32,), {}, True, True)


ROWS = [
    ("a", 2, "d.puffin", 4, 60),
    ("b", 3, "deletes-1.parquet", None, None),
    ("c", 0, None, None, None),
    ("d", 1, "d.puffin", 5_000_000_000, 7),
]


def test_where_a_delete_vector_is_survives_both_encoders():
    manifest = _decode(ROWS)
    for m in (manifest, _redecode(manifest.to_parquet())):
        assert [
            (
                r["file_path"],
                r["deleted_record_count"],
                r["delete_file_path"],
                r["delete_content_offset"],
                r["delete_content_size"],
            )
            for r in map(m.file_row, range(4))
        ] == ROWS
        assert [tuple(d.values()) for d in m.unresolved_deletes()] == [
            (path, where, deleted, offset, size)
            for path, deleted, where, offset, size in ROWS
            if deleted
        ]


def test_a_manifest_without_the_columns_means_the_whole_delete_file():
    table = pq.read_table(io.BytesIO(_decode(ROWS[1:3]).to_parquet()))
    sink = io.BytesIO()
    pq.write_table(table.drop(["delete_content_offset", "delete_content_size"]), sink)
    (pending,) = _redecode(sink.getvalue()).unresolved_deletes()
    assert pending["delete_content_offset"] is None and pending["delete_content_size"] is None


@pytest.mark.parametrize("hold", [list, tuple, lambda p: memoryview(array.array("I", p))])
def test_positions_resolve_from_ints_or_a_uint32_buffer(hold):
    manifest = _decode(ROWS)
    manifest.resolve_deletes({"a": hold([0, 2**32 - 1]), "b": hold([1, 2, 3]), "d": hold([])})
    assert manifest.unresolved_deletes() == []
    assert DeleteAdmissionHandle(manifest.borrowed_address(), {"a": "fetch/a"}).address()


@pytest.mark.parametrize(
    "positions, error",
    [
        ([-1], OverflowError),
        ([2**32], OverflowError),
        (["1"], TypeError),
        (memoryview(array.array("q", [1])), ValueError),  # not uint32
    ],
)
def test_positions_that_are_not_uint32_are_refused(positions, error):
    with pytest.raises(error):
        _decode(ROWS[:1]).resolve_deletes({"a": positions})


def test_a_file_left_unresolved_is_never_scanned():
    manifest = _decode(ROWS)
    with pytest.raises(ValueError, match="holds no vector for it"):
        manifest.resolve_deletes({"a": [1, 2]})
    with pytest.raises(ValueError, match="no delete vector was resolved"):
        DeleteAdmissionHandle(manifest.borrowed_address(), {})


def test_the_admission_outlives_the_manifest_it_was_built_from():
    manifest = _decode(ROWS[:1])
    manifest.resolve_deletes({"a": [1, 2]})
    pruned = manifest.subset([0])
    del manifest
    handle = DeleteAdmissionHandle(pruned.borrowed_address(), {})
    del pruned
    assert handle.address()


def test_a_built_manifest_takes_resolved_positions():
    builder = _builder()
    builder.add_file("a", "PARQUET", 10, 1, deleted_record_count=2, delete_positions=(1, 2))
    manifest = builder.build({})
    assert manifest.has_deletes() and manifest.unresolved_deletes() == []


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-q"])
