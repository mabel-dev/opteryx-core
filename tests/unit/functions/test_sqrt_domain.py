"""
SQRT of a negative number is NaN, not an error: the engine's float math follows
IEEE 754 (see draken_power in draken/ops/kernels/function_numeric.cpp). The
literal form is constant-folded and the column form runs the kernel, so both are
checked to give the same answer for every numeric operand type.
"""

import math
import os
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import opteryx


def _col(sql):
    rows = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        if morsel is not None:
            rows.extend(morsel.column("x").to_pylist())
    return rows


def test_sqrt_negative_literal_is_nan():
    for literal in ("-1", "-1.5", "CAST(-4 AS DECIMAL(5,2))"):
        (value,) = _col(f"SELECT SQRT({literal}) AS x")
        assert math.isnan(value), (literal, value)


def test_sqrt_negative_column_is_nan():
    # $planets ids 1..3: 2 - id gives 1, 0, -1 over an INT64 column.
    out = _col("SELECT SQRT(2 - id) AS x FROM $planets WHERE id <= 3 ORDER BY id")
    assert out[:2] == [1.0, 0.0], out
    assert math.isnan(out[2]), out
    out = _col("SELECT SQRT(CAST(2 - id AS FLOAT64)) AS x FROM $planets WHERE id = 3")
    assert math.isnan(out[0]), out


def test_sqrt_null_is_null():
    assert _col("SELECT SQRT(CAST(NULL AS FLOAT64)) AS x") == [None]


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
