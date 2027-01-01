# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Vortex IO - the planning-side pieces of a Vortex scan (docs/VORTEX_FORMAT_PROPOSAL.md §9.8).

Execution is native (src/cpp/engine/native_vortex_scan_source.hpp). Planning needs the
relation schema of a folder of .vortex files, which the first file's tail states
(`header_schema`). The Vortex-to-Draken type mapping lives in rugo alone
(rugo::vortex::column_draken_type, the decoder's own decision); this module only spells it as
ColumnType.

Planning reads a file in ranges, local or remote alike (§9.17 R6): its tail (`read_tail`), and
the segments a reader names beyond it (`read_segments`), never the whole object.
"""

from typing import Dict
from typing import List
from typing import Optional
from typing import Tuple

from draken.draken_native import DrakenType

from opteryx.connectors.capabilities import PredicatePushable
from opteryx.connectors.filesystem_connector import FileSystemTable
from opteryx.types import logical_type as _lt
from opteryx.types.logical_type import ColumnType


class VortexPredicatePushable(PredicatePushable):
    """READ_VORTEX's predicate pushdown: the gate a folder of .vortex files takes
    (FileSystemTable.can_push for VORTEX), over the same operator and type sets, so a dataset
    scan and READ_VORTEX over the same files push identically. The native Vortex scan applies
    every pushed predicate and prunes zones by it (compiler `_compile_vortex_scan`)."""

    supports_predicate_pushdown = True
    PUSHABLE_OPS = FileSystemTable.PUSHABLE_OPS
    PUSHABLE_TYPES = FileSystemTable.PUSHABLE_TYPES


_UNITS = {
    "s": _lt.TimestampUnit.SECONDS,
    "ms": _lt.TimestampUnit.MILLISECONDS,
    "us": _lt.TimestampUnit.MICROSECONDS,
    "ns": _lt.TimestampUnit.NANOSECONDS,
}


def _column_type(column: dict) -> ColumnType:
    physical = DrakenType(column["type"])
    # A timestamp keeps the file's own unit: its ticks read as another unit are wrong dates.
    if physical == DrakenType.TIMESTAMP64:
        return _lt.TIMESTAMP(_UNITS[column["unit"]])
    if physical in (DrakenType.DECIMAL, DrakenType.DECIMAL128):
        return _lt.DECIMAL(column["precision"], column["scale"])
    if physical == DrakenType.ARRAY:
        element = ColumnType(DrakenType(column["element"]))
        for _ in range(column["array_depth"]):
            element = _lt.ARRAY(element)
        return element
    return ColumnType(physical)


def read_tail(filesystem, path: str, size: int, version: Optional[str] = None) -> bytes:
    """The tail of the Vortex file at `path` (`size` bytes) - what the rugo readers take with
    `file_size` - in at most two ranged reads. `version` is the one the file must still be at
    (_file_info.pinned_version), None for a write-once file."""
    from rugo.rugo_native import VORTEX_TAIL_READ
    from rugo.rugo_native import vortex_tail_start

    if size <= 0:
        raise RuntimeError(f"its size is not known ({size} bytes)")
    first = min(size, VORTEX_TAIL_READ)
    tail = bytes(filesystem.read_ranges(path, [(size - first, first)], version=version)[0])
    start = vortex_tail_start(tail, size)
    if start < size - first:
        tail = bytes(filesystem.read_ranges(path, [(start, size - start)], version=version)[0])
    return tail


def read_segments(
    filesystem, path: str, wanted: Dict[int, Tuple[int, int]], version: Optional[str] = None
) -> Dict[int, bytes]:
    """The segments `wanted` ({segment index: (offset, length)}, as rugo names them) of the file
    at `path`, in one batch of ranged reads. `version`: as `read_tail`."""
    ids = [i for i, (_, length) in wanted.items() if length > 0]
    got = filesystem.read_ranges(path, [wanted[i] for i in ids], version=version) if ids else []
    segments = {i: b"" for i, (_, length) in wanted.items() if length == 0}
    segments.update({i: bytes(data) for i, data in zip(ids, got, strict=True)})
    return segments


def header_schema(data, size: int) -> List[Tuple[str, Optional[ColumnType]]]:
    """The file's top-level columns, (name, ColumnType) in file order, from its tail `data` (of a
    `size`-byte file) alone. A column the decoder does not decode is typed None: it binds, so a
    query that does not read it runs, and a scan that reads it is refused with rugo's reason
    (compiler `_vortex_scan_plan_for`). Raises RuntimeError for a file rugo refuses (not
    Vortex, corrupt, an unsupported container feature)."""
    from rugo.rugo_native import read_vortex_columns

    return [
        (column["name"], None if column["type"] is None else _column_type(column))
        for column in read_vortex_columns(data, size)
    ]
