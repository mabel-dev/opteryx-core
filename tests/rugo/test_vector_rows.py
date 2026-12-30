"""Run the VectorRowsFromLevelRuns test (rugo/src/parquet/vector_rows_test.cpp) under pytest.

It proves which FINITE_VECTOR pages skip level expansion. `make vector-rows-test` owns the
compile flags.
"""

import os
import shutil
import subprocess

import pytest

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))


@pytest.mark.skipif(shutil.which("make") is None, reason="make not available")
@pytest.mark.skipif(shutil.which("clang++") is None, reason="clang++ not available")
def test_vector_rows_from_level_runs():
    result = subprocess.run(["make", "vector-rows-test"], cwd=REPO_ROOT, capture_output=True,
                            text=True, timeout=600)
    assert result.returncode == 0 and "ALL PASS" in result.stdout, result.stdout + result.stderr


if __name__ == "__main__":  # pragma: no cover
    test_vector_rows_from_level_runs()
