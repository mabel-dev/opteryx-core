"""Session.query_to_parquet's write spec and the events it yields
(docs/NATIVE_RESULT_WRITE_PROPOSAL.md §2.1). The engine writes the result's
parquet files and their manifest natively; the caller only moves the bytes:

    for event in session.query_to_parquet(sql, "gs://b/job/data/part-{file_id:04d}.parquet"):
        FileStart  -> open an upload at event.path
        Chunk      -> write event.data (a memoryview; every chunk of a file but its last
                      is exactly chunk_bytes long)
        FileEnd    -> close the upload
        Done       -> write event.manifest (manifest.parquet), the last event

One file's events arrive in order; files written by different workers interleave.
The manifest lists the files in the order they closed (R8)."""

from dataclasses import dataclass
from string import Formatter
from typing import Any
from typing import List
from typing import Tuple

from opteryx.exceptions import ParameterError

_MIB = 1 << 20


@dataclass(frozen=True)
class ResultWriteSpec:
    path_prefix: str
    path_suffix: str
    id_width: int
    row_group_rows: int
    row_group_bytes: int
    file_bytes: int
    chunk_bytes: int

    @staticmethod
    def from_template(path_template: str, row_group_rows: int = 65_536,
                      row_group_bytes: int = 64 * _MIB, file_bytes: int = 256 * _MIB,
                      chunk_bytes: int = 16 * _MIB) -> "ResultWriteSpec":
        """`path_template` names file `i` by its one `{file_id}` field, as
        `str.format` would: `{file_id}` or zero-padded, `{file_id:04d}`."""
        parts = list(Formatter().parse(path_template))
        fields = [i for i, part in enumerate(parts) if part[1] is not None]
        if len(fields) != 1 or parts[fields[0]][1] != "file_id" or parts[fields[0]][3] is not None:
            raise ParameterError(
                f"path_template must name the file by exactly one {{file_id}} field, got {path_template!r}"
            )
        at = fields[0]
        spec = parts[at][2]
        if spec == "":
            width = 0
        elif len(spec) >= 3 and spec[0] == "0" and spec[-1] == "d" and spec[1:-1].isdigit():
            width = int(spec[1:-1])
        else:
            raise ParameterError(
                f"path_template's {{file_id}} takes no format or a zero pad ('04d'), got {spec!r}"
            )
        prefix = "".join(part[0] for part in parts[: at + 1])
        suffix = "".join(part[0] for part in parts[at + 1 :])
        for name, value in (("row_group_rows", row_group_rows), ("row_group_bytes", row_group_bytes),
                            ("file_bytes", file_bytes), ("chunk_bytes", chunk_bytes)):
            if value <= 0:
                raise ParameterError(f"{name} must be positive, got {value}")
        if row_group_rows > 0xFFFFFFFF:
            raise ParameterError(f"row_group_rows must fit 32 bits, got {row_group_rows}")
        return ResultWriteSpec(prefix, suffix, width, row_group_rows, row_group_bytes, file_bytes, chunk_bytes)


@dataclass(frozen=True)
class FileStart:
    file_id: int
    path: str


@dataclass(frozen=True)
class Chunk:
    file_id: int
    data: memoryview


@dataclass(frozen=True)
class FileEnd:
    file_id: int
    path: str
    rows: int
    bytes: int
    row_groups: int
    uncompressed_bytes: int       # the rows' in-memory size, as the manifest records it


@dataclass(frozen=True)
class Done:
    manifest: memoryview          # manifest.parquet: one row per file, in close order
    files: List[FileEnd]          # in the order they closed
    schema: List[Tuple[str, Any]]  # (column name, ColumnType)
    rows: int
    telemetry: dict
