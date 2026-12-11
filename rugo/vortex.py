# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
rugo.vortex — facade for Vortex files (docs/VORTEX_FORMAT_PROPOSAL.md).

Integer, float, bool, date and timestamp columns in the encodings listed in
rugo/src/vortex/decode.hpp; anything else is refused by name.

    from rugo import vortex

    meta = vortex.read_metadata("events.vortex")
    print(meta["num_rows"], meta["dtype"]["names"])

    # which array encodings the file really uses (walks every flat segment)
    print(vortex.read_metadata("events.vortex", encodings=True)["encodings"])

    for batch in vortex.read_vortex("events.vortex", columns=["id"])["batches"]:
        ...

    # write a Morsel (rugo's own writer, docs/VORTEX_FORMAT_PROPOSAL.md §9.12)
    data = vortex.write_vortex(morsel)
"""

from typing import Optional, Sequence, Union

from rugo.rugo_native import read_vortex as _read_vortex
from rugo.rugo_native import read_vortex_metadata as _read_vortex_metadata
from rugo.rugo_native import write_vortex

__all__ = ["read_metadata", "read_vortex", "write_vortex"]

Source = Union[str, bytes, bytearray, memoryview]


def _load(source: Source):
    if type(source) is str:
        with open(source, "rb") as f:
            return f.read()
    return source


def read_metadata(source: Source, encodings: bool = False) -> dict:
    """The file's metadata — version, row count, dtype, registries, segments and layout
    tree — without decoding any column. See `rugo.rugo_native.read_vortex_metadata`."""
    return _read_vortex_metadata(_load(source), encodings=encodings)


def read_vortex(source: Source, columns: Optional[Sequence[str]] = None, rows_per_batch: int = 65536) -> dict:
    """The file's rows as Draken vectors, batch by batch. See `rugo.rugo_native.read_vortex`."""
    return _read_vortex(_load(source), columns=columns, rows_per_batch=rows_per_batch)
