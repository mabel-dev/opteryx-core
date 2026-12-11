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
from typing import Tuple

from draken.draken_native import DrakenType

from opteryx.exceptions import NotSupportedError
from opteryx.types import logical_type as _lt
from opteryx.types.logical_type import ColumnType


def _column_type(physical: DrakenType) -> ColumnType:
    if physical == DrakenType.TIMESTAMP64:
        return _lt.TIMESTAMP(_lt.TimestampUnit.MICROSECONDS)
    return ColumnType(physical)


def read_tail(filesystem, path: str, size: int) -> bytes:
    """The tail of the Vortex file at `path` (`size` bytes) - what the rugo readers take with
    `file_size` - in at most two ranged reads."""
    from rugo.rugo_native import VORTEX_TAIL_READ
    from rugo.rugo_native import vortex_tail_start

    if size <= 0:
        raise RuntimeError(f"its size is not known ({size} bytes)")
    first = min(size, VORTEX_TAIL_READ)
    tail = bytes(filesystem.read_ranges(path, [(size - first, first)])[0])
    start = vortex_tail_start(tail, size)
    if start < size - first:
        tail = bytes(filesystem.read_ranges(path, [(start, size - start)])[0])
    return tail


def read_segments(filesystem, path: str, wanted: Dict[int, Tuple[int, int]]) -> Dict[int, bytes]:
    """The segments `wanted` ({segment index: (offset, length)}, as rugo names them) of the file
    at `path`, in one batch of ranged reads."""
    ids = [i for i, (_, length) in wanted.items() if length > 0]
    got = filesystem.read_ranges(path, [wanted[i] for i in ids]) if ids else []
    segments = {i: b"" for i, (_, length) in wanted.items() if length == 0}
    segments.update({i: bytes(data) for i, data in zip(ids, got, strict=True)})
    return segments


def header_schema(data, path: str, size: int) -> List[Tuple[str, ColumnType]]:
    """The file's top-level columns, (name, ColumnType) in file order, from its tail `data` (of a
    `size`-byte file) alone.
    Raises RuntimeError for a file rugo refuses (not Vortex, corrupt, an unsupported
    container feature) and NotSupportedError, naming the column, for one the decoder does not
    decode."""
    from rugo.rugo_native import read_vortex_columns

    columns = []
    for column in read_vortex_columns(data, size):
        if column["type"] is None:
            raise NotSupportedError(
                f"Cannot read column '{column['name']}' of the Vortex file {path}: {column['refusal']}."
            )
        columns.append((column["name"], _column_type(DrakenType(column["type"]))))
    return columns
