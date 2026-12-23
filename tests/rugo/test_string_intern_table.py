"""Run the parquet string intern table's lookup-length test under pytest.

A clustered table still returns right answers, only slowly, so nothing at this layer can
see the bug `rugo/src/parquet/string_intern_table_test.cpp` is for.
"""

import os
import shutil
import subprocess

import pytest

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))


@pytest.mark.skipif(shutil.which("make") is None, reason="make not available")
@pytest.mark.skipif(shutil.which("clang++") is None, reason="clang++ not available")
def test_string_intern_table_does_not_cluster():
    result = subprocess.run(
        ["make", "string-intern-table-test"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=600,
    )
    assert result.returncode == 0, f"{result.stdout}\n{result.stderr}"
    assert "ALL PASS" in result.stdout, result.stdout
