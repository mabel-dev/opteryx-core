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
"""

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


def header_schema(data, path: str) -> List[Tuple[str, ColumnType]]:
    """The file's top-level columns, (name, ColumnType) in file order, from its tail alone.
    Raises RuntimeError for a file rugo refuses (not Vortex, corrupt, an unsupported
    container feature) and NotSupportedError, naming the column, for one the decoder does not
    decode."""
    from rugo.rugo_native import read_vortex_columns

    columns = []
    for column in read_vortex_columns(data):
        if column["type"] is None:
            raise NotSupportedError(
                f"Cannot read column '{column['name']}' of the Vortex file {path}: {column['refusal']}."
            )
        columns.append((column["name"], _column_type(DrakenType(column["type"]))))
    return columns
