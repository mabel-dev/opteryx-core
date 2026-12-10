# cython: language_level=3
# cython: nonecheck=False
# cython: cdivision=True
# cython: initializedcheck=False
# cython: infer_types=True
# cython: wraparound=False
# cython: boundscheck=False
# cython: optimize.use_switch=True
# cython: optimize.unpack_method_calls=True

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Vortex Read Node

SQL Query Execution Plan Node for a manifest-backed Scan of Vortex data files: a folder of
.vortex files (docs/VORTEX_FORMAT_PROPOSAL.md §9.8).

This node is PLANNING ONLY. Execution is the native Source
(src/cpp/engine/native_vortex_scan_source.hpp, compiled by
opteryx.managers.execution.compiler._Compiler._compile_vortex_scan): execution's workers claim
row-range units and decode them through rugo's C++ Vortex decoders. There is no Python read
path - `read_morsels` raises.

What this node fixes at plan time:
- `vortex_files`: the manifest's file list, local paths.
- `vortex_physical_columns`: the projection, as the files' column names (parallel to the
  step's columns).
Predicates the optimizer pushed into the scan arrive on `predicates` (ReaderNode), as for
Parquet; the compiler arms every one of them in the Source.
"""

from opteryx.connectors.io_systems.native_locations import remote_files
from opteryx.exceptions import NotSupportedError
from opteryx.models import QueryProperties

# BasePlanNode/ReaderNode/Morsel in scope via _operators.pyx include.


cdef class VortexReadNode(ReaderNode):
    """Read node for a manifest-backed Scan of Vortex files, backed by rugo's Vortex decoders."""

    cdef public list vortex_files
    cdef public list vortex_physical_columns

    def __init__(
        self,
        properties: QueryProperties,
        step,
        list vortex_physical_columns,
        list vortex_files,
    ) -> None:
        ReaderNode.__init__(self, properties, step)
        remote = remote_files(vortex_files)
        if remote:
            # shortcut: local files only in the first landing; remote reads come with the
            # ranged-read pipeline (docs/VORTEX_FORMAT_PROPOSAL.md §9.8).
            raise NotSupportedError(
                f"The Vortex data file '{remote[0]}' of {self.relation} is remote; Vortex data "
                "files are read from local paths only for now."
            )
        self.vortex_files = vortex_files
        self.vortex_physical_columns = vortex_physical_columns

    @property
    def name(self) -> str:  # pragma: no cover
        return "Vortex Reader"

    def read_morsels(self):
        from opteryx.exceptions import InvalidInternalStateError

        raise InvalidInternalStateError(
            "VortexReadNode executes only as a native engine source "
            "(NativeVortexScanSource); it has no Python read path."
        )
