"""A parquet file's columns are found by the field ids a table gives them, whatever the
file calls them (src/cpp/engine/parquet_field_names.hpp)."""

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from opteryx.connectors.io_systems.local_filesystem import OpteryxLocalFileSystem
from opteryx.connectors.parquet_io.pool_reader import FieldNames
from opteryx.connectors.parquet_io.pool_reader import row_group_int_bounds


def _write(path, *columns):
    """A file of one-row columns, each (name, field id or None, value)."""
    fields = [
        pa.field(name, pa.int64(), metadata=None if i is None else {"PARQUET:field_id": str(i)})
        for name, i, _ in columns
    ]
    pq.write_table(pa.table([[v] for _, _, v in columns], schema=pa.schema(fields)), path)
    return str(path)


def _value(path, column, names, mapping=None):
    """The value of `column` in the file, or None when the file does not hold it."""
    (groups,) = row_group_int_bounds(
        OpteryxLocalFileSystem(), [path], column, None, None, FieldNames(names, mapping)
    )
    return None if groups is None else groups[0][1]


def test_a_column_is_the_one_with_its_id(tmp_path):
    path = _write(tmp_path / "f", ("a", 1, 10), ("b", 2, 20))
    assert _value(path, "a", {1: "a", 2: "b"}) == 10
    assert _value(path, "x", {1: "x", 2: "b"}) == 10
    assert (_value(path, "b", {1: "b", 2: "a"}), _value(path, "a", {1: "b", 2: "a"})) == (10, 20)
    assert _value(path, "a", {1: "a", 2: "b"}) == 10, "another schema of the table left no trace"


def test_a_name_used_again_is_another_column(tmp_path):
    path = _write(tmp_path / "f", ("a", 1, 10), ("b", 2, 20))
    assert _value(path, "a", {2: "b", 3: "a"}) is None
    assert _value(path, "b", {2: "b", 3: "a"}) == 20


def test_a_column_the_table_does_not_know_keeps_its_name(tmp_path):
    """The row ids OPTIMIZE carries are in the file and not among the table's columns."""
    path = _write(tmp_path / "f", ("a", 1, 10), ("_row_id", 2147483540, 7))
    assert _value(path, "_row_id", {1: "x"}) == 7


def test_a_file_without_ids_goes_by_name_or_by_the_mapping(tmp_path):
    path = _write(tmp_path / "f", ("a", None, 10), ("b", None, 20))
    assert _value(path, "a", {1: "a", 2: "x"}) == 10
    assert _value(path, "x", {1: "a", 2: "x"}, {"a": 1, "b": 2}) == 20
    assert _value(path, "b", {1: "a", 3: "b"}, {"a": 1, "b": 2}) is None


def test_two_columns_with_one_id_are_refused(tmp_path):
    path = _write(tmp_path / "f", ("a", 1, 10), ("b", 1, 20))
    with pytest.raises(RuntimeError, match="field id 1"):
        _value(path, "x", {1: "x"})
