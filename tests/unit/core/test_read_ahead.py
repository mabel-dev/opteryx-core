"""The import-time read-ahead (opteryx/_read_ahead.pyx) puts engine files in the page cache."""

import os
import sys
import tempfile
import time

import pytest

from opteryx import _read_ahead


def _cached(path):
    """True when the last page of `path` can be read without touching the disk."""
    fd = os.open(path, os.O_RDONLY)
    try:
        return os.preadv(fd, [bytearray(1)], os.fstat(fd).st_size - 1, os.RWF_NOWAIT) == 1
    except BlockingIOError:
        return False
    finally:
        os.close(fd)


@pytest.mark.skipif(sys.platform != "linux", reason="read-ahead is Linux only")
def test_engine_files_are_read_ahead_and_others_are_not():
    # Not tmp_path: /tmp is often tmpfs, which has no page cache to drop.
    with tempfile.TemporaryDirectory(dir=os.path.dirname(__file__)) as folder:
        os.mkdir(os.path.join(folder, "sub"))
        wanted = [os.path.join(folder, n) for n in ("a.so", "lib.so.1", "sub/b.cpython-314.pyc")]
        unwanted = [os.path.join(folder, n) for n in ("a.py", "b.cpython-314.opt-1.pyc")]
        for path in wanted + unwanted:
            fd = os.open(path, os.O_CREAT | os.O_WRONLY)
            os.write(fd, b"x" * 1_000_000)
            os.fsync(fd)
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
            os.close(fd)
        if any(_cached(path) for path in wanted + unwanted):
            pytest.skip("this filesystem does not drop cached pages on request")

        _read_ahead.start([os.path.join(folder, "missing"), folder])

        deadline = time.monotonic() + 10
        while not all(_cached(path) for path in wanted) and time.monotonic() < deadline:
            time.sleep(0.01)
        assert [path for path in wanted if not _cached(path)] == []
        assert [path for path in unwanted if _cached(path)] == []


def test_start_returns_without_error_for_a_missing_folder():
    _read_ahead.start(["/no/such/folder"])


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
