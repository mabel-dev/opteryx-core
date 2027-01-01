"""
Local filesystem implementation using Opteryx's optimized I/O.

Uses memory-mapped files and stream wrappers for high-performance local file access.
"""

import os
from typing import List
from typing import Optional
from typing import Tuple

# Compiled disk IO (in the vectors module) is required — fail fast if unavailable
from opteryx.compiled.nanobind.vectors import list_directory
from opteryx.compiled.nanobind.vectors import list_files_info
from opteryx.compiled.nanobind.vectors import unmap_memory
from opteryx.exceptions import DatasetReadError
from opteryx.exceptions import md_code


class MemoryMappedFile:
    """
    Wrapper providing file-like interface over memory-mapped files.

    Provides standard file object semantics while maintaining zero-copy
    semantics through direct memoryview access.
    """

    def __init__(self, path: str):
        """Initialize memory-mapped file."""
        from opteryx.compiled.nanobind.vectors import read_file_mmap

        # Valid state FIRST: Python runs __del__ (-> close) even when __init__
        # raises, and the mapping below can fail (a missing path). With no
        # mapping yet the object is closed and close() has nothing to release;
        # it used to read a `closed` that was never set and raise a second,
        # unrelated AttributeError on top of the real FileNotFoundError.
        self.path = path
        self.closed = True
        self.mmap_obj = None
        self.pos = 0
        self.mmap_obj = read_file_mmap(path)
        # A mapping now exists, so close() must release it from here on —
        # including if building the view below were to fail.
        self.closed = False
        self.memoryview = memoryview(self.mmap_obj)

    def read(self, size: int = -1) -> bytes:
        """Read bytes from the file."""
        if self.closed:
            raise ValueError("I/O operation on closed file")

        if size == -1:
            # Read all remaining bytes
            data = bytes(self.memoryview[self.pos :])
            self.pos = len(self.memoryview)
        else:
            end_pos = min(self.pos + size, len(self.memoryview))
            data = bytes(self.memoryview[self.pos : end_pos])
            self.pos = end_pos

        return data

    def seek(self, offset: int, whence: int = 0) -> int:
        """Seek to a position in the file."""
        if self.closed:
            raise ValueError("I/O operation on closed file")

        if whence == 0:  # SEEK_SET
            self.pos = offset
        elif whence == 1:  # SEEK_CUR
            self.pos += offset
        elif whence == 2:  # SEEK_END
            self.pos = len(self.memoryview) + offset

        self.pos = max(0, min(self.pos, len(self.memoryview)))
        return self.pos

    def tell(self) -> int:
        """Return current position."""
        if self.closed:
            raise ValueError("I/O operation on closed file")
        return self.pos

    def close(self):
        """Close and cleanup the memory mapping."""
        if self.closed:
            return
        # `unmap_memory` is imported at module scope, so the name is already bound
        # and no import machinery is needed here — teardown cannot make this fail.
        # `closed` is set BEFORE the unmap so a failed unmap is never retried by
        # __del__ (that would be a double-free); the failure itself still raises.
        self.closed = True
        if self.mmap_obj is not None:
            unmap_memory(self.mmap_obj)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def __del__(self):
        # Unguarded: an exception escaping __del__ is reported by the interpreter
        # on stderr rather than propagating, so a failed unmap stays visible. A
        # handler here would hide a leaked mapping.
        self.close()


class OpteryxLocalFileSystem:
    """
    Custom local filesystem using Opteryx's optimized I/O.

    This provides an Arrow-compatible filesystem interface (duck-typed) while using
    Opteryx's memory-view-based readers for optimal performance.
    """

    def __init__(self):
        pass  # No initialization needed

    def list_files(self, base_dir: str, recursive: bool = True) -> list:
        """
        Return a list of file paths under base_dir using the compiled directory lister (nanobind vectors module).
        """
        return [info.path for info in self.list_file_infos(base_dir, recursive)]

    def list_file_infos(self, base_dir: str, recursive: bool = True) -> list:
        """
        Every file under base_dir with its size and modification time (nanoseconds),
        from ONE directory walk — the stat the walk already does, so a caller that
        needs sizes/mtimes never stats the files a second time.
        """
        from opteryx.connectors.io_systems._file_info import FileInfoLike

        infos = []
        if not os.path.isdir(base_dir):
            return infos

        if recursive:
            for path, is_dir, is_file, size, mtime_ns in list_files_info(base_dir, ()):
                if is_file:
                    infos.append(FileInfoLike(path=path, size=size, mtime=mtime_ns))
        else:
            for name, is_dir, is_file, size, mtime_ns in list_directory(base_dir):
                if is_file:
                    infos.append(
                        FileInfoLike(path=os.path.join(base_dir, name), size=size, mtime=mtime_ns)
                    )
        return infos

    def get_file_info(self, paths):
        """
        Get info about files/directories. Returns lightweight FileInfo-like objects.

        Args:
            paths: Single path, list of paths, or object with .base_dir/.recursive

        Returns:
            FileInfo-like object or list thereof (each has .path and .size).
        """
        from opteryx.connectors.io_systems._file_info import FileInfoLike

        # Handle FileSelector-like object (duck-typed: has base_dir + recursive)
        if getattr(paths, "base_dir", None) is not None:
            return [
                FileInfoLike(path=p, size=os.path.getsize(p))
                for p in self.list_files(
                    paths.base_dir, recursive=getattr(paths, "recursive", True)
                )
            ]

        # Handle single path or list of paths
        single_path = isinstance(paths, str)
        if single_path:
            paths = [paths]

        infos = []
        for path in paths:
            if not os.path.isfile(path):
                raise FileNotFoundError(f"get_file_info: '{path}' is not a file")
            stat = os.stat(path)
            # The version token (see _file_info.version_from_headers): a local file is
            # rewritten in place, so its identity is its inode, mtime and size.
            infos.append(
                FileInfoLike(
                    path=path,
                    size=stat.st_size,
                    mtime=stat.st_mtime,
                    version=f"m:{stat.st_ino}:{stat.st_mtime_ns}:{stat.st_size}",
                )
            )

        return infos[0] if single_path else infos

    def _check_version(self, path: str, version: Optional[str]) -> None:
        if version is not None and self.get_file_info(path).version != version:
            raise DatasetReadError(f"The file {md_code(path)} changed while the query was reading it.")

    def read_ranges(
        self, path: str, ranges: List[Tuple[int, int]], version: Optional[str] = None
    ) -> List[memoryview]:
        """Read multiple byte ranges from a local file.

        Delegates to the C++ batched reader, which opens the file once, fans
        pread() across native worker threads, and returns one memoryview per
        range. The GIL is released for the duration of the I/O.

        Args:
            path: Absolute or relative path to the local file.
            ranges: List of (offset, length) tuples specifying byte ranges to read.
            version: The version the file must still be at (_file_info.pinned_version).

        Returns:
            List of memoryview buffers in the same order as ranges. A buffer
            shorter than the requested length indicates EOF was reached.
        """
        if not ranges:
            return []
        from opteryx.compiled.nanobind.vectors import read_file_ranges
        data = read_file_ranges(path, ranges)
        self._check_version(path, version)
        return data

    def stream_to(self, path: str, sink, chunk_size: int = 1 << 20) -> int:
        """Stream a local file directly into *sink* without an intermediate buffer.

        Calls ``sink.write(chunk)`` for each chunk read from the file, giving
        callers a zero-copy path when *sink* writes directly into a shared-memory
        slot.

        Args:
            path:       Absolute or relative path to the local file.
            sink:       Any object with a ``write(bytes) -> int`` method.
            chunk_size: Read chunk size in bytes (default 1 MiB).

        Returns:
            Total bytes written to *sink*.
        """
        total = 0
        with open(path, "rb") as f:
            while True:
                chunk = f.read(chunk_size)
                if not chunk:
                    break
                sink.write(chunk)
                total += len(chunk)
        return total

    def open_input_stream(self, path: str, columns=None, filters=None, version=None):
        """
        Open a file for reading as a stream.

        Args:
            path: Path to the file
            columns: Not supported on local filesystem
            filters: Not supported on local filesystem
            version: The version the file must still be at (_file_info.pinned_version)

        Returns:
            Stream wrapper backed by memory views
        """
        if columns or filters:
            raise NotImplementedError(
                "Column projection and filtering are not supported for local filesystem reads."
            )
        stream = MemoryMappedFile(path)
        self._check_version(path, version)
        return stream

    def open_input_file(self, path: str, columns=None, filters=None):
        """
        Open a file for random access reading.

        Args:
            path: Path to the file
            columns: Not supported on local filesystem
            filters: Not supported on local filesystem

        Returns:
            Random access file object (same as stream for our implementation)
        """
        if columns or filters:
            raise NotImplementedError(
                "Column projection and filtering are not supported for local filesystem reads."
            )
        return MemoryMappedFile(path)
