"""Run the decompression-context thread-exit test under pytest.

A leaked context changes no answer, only the process's memory, so nothing at this layer can
see the bug `rugo/src/parquet/compression_thread_exit_test.cpp` is for.
"""

import os
import shutil
import subprocess

import pytest

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))


@pytest.mark.skipif(shutil.which("make") is None, reason="make not available")
@pytest.mark.skipif(shutil.which("clang++") is None, reason="clang++ not available")
def test_decompression_contexts_die_with_their_thread():
    result = subprocess.run(
        ["make", "compression-thread-exit-test"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=600,
    )
    assert result.returncode == 0, f"{result.stdout}\n{result.stderr}"
    assert "ALL PASS" in result.stdout, result.stdout
