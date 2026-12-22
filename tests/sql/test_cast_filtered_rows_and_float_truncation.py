"""
Range-checked casts judge only the rows that are read, and truncate before they judge.

1. `CAST(u AS INT64) ... WHERE u < 100` raised on a value the WHERE had removed: a filter
   on the cast column leaves the removed values in the column's buffer, and UINT64 -> INT64
   and FLOAT64 -> FLOAT32 range-checked every stored value instead of the ones a row reads.
2. A float cast to a narrow integer truncates toward zero and THEN range-checks, as the
   INT64 cast and the constant folder do. The column kernels checked the un-truncated
   value, so 127.9 was refused for INT8 where the literal `CAST(127.9 AS INT8)` gave 127.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx


def _values(sql):
    values = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        values.extend(morsel.column(morsel.column_names[0]).to_pylist())
    return values


@pytest.fixture(scope="module")
def source(tmp_path_factory):
    import pyarrow
    import pyarrow.parquet

    path = str(tmp_path_factory.mktemp("casts") / "casts.parquet")
    pyarrow.parquet.write_table(
        pyarrow.table(
            {
                "u": pyarrow.array([5, 2**63, 7], pyarrow.uint64()),
                "d": pyarrow.array([1.5, 1e39, 2.5], pyarrow.float64()),
                "f": pyarrow.array([127.9, -0.5, -128.9], pyarrow.float64()),
                "g": pyarrow.array([255.9, -0.5, 0.9], pyarrow.float64()),
                "h": pyarrow.array([128.0, 5.0, 5.0], pyarrow.float64()),
            }
        ),
        path,
        use_dictionary=False,
    )
    return f"READ_PARQUET('{path}')"


def test_uint64_to_int64_ignores_filtered_rows(source):
    assert _values(f"SELECT CAST(u AS INT64) FROM {source} WHERE u < 100") == [5, 7]


def test_float64_to_float32_ignores_filtered_rows(source):
    assert _values(f"SELECT CAST(d AS FLOAT32) FROM {source} WHERE d < 10") == [1.5, 2.5]


def test_a_row_that_is_read_still_fails(source):
    with pytest.raises(Exception, match="out of range for INT64"):
        _values(f"SELECT CAST(u AS INT64) FROM {source}")
    with pytest.raises(Exception, match="out of range for FLOAT32"):
        _values(f"SELECT CAST(d AS FLOAT32) FROM {source}")


@pytest.mark.parametrize("target", ["INT8", "INT16", "INT32", "INT64"])
def test_float_to_signed_truncates_then_checks(source, target):
    assert _values(f"SELECT CAST(f AS {target}) FROM {source}") == [127, 0, -128]


@pytest.mark.parametrize("target", ["UINT8", "UINT16", "UINT32", "UINT64"])
def test_float_to_unsigned_truncates_then_checks(source, target):
    assert _values(f"SELECT CAST(g AS {target}) FROM {source}") == [255, 0, 0]


def test_a_float_past_the_range_still_fails(source):
    with pytest.raises(Exception, match="out of range"):
        _values(f"SELECT CAST(h AS INT8) FROM {source}")
    with pytest.raises(Exception, match="out of range"):
        _values(f"SELECT CAST(f AS UINT8) FROM {source}")   # -128.9 truncates to -128


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
