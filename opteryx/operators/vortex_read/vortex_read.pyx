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
- `vortex_files`: the manifest's file list: local paths, or gs:// / s3:// objects read in
  ranges (§9.17), authenticated as `native_scan_locations` says.
- `vortex_file_sizes`: each file's size in bytes, parallel to `vortex_files` (a remote file's
  tail is read from its end).
- `vortex_physical_columns`: the projection, as the files' column names (parallel to the
  step's columns).
Predicates the optimizer pushed into the scan arrive on `predicates` (ReaderNode), as for
Parquet; the compiler arms every one of them in the Source.
"""

from opteryx.connectors.io_systems.native_locations import native_locations
from opteryx.connectors.io_systems.native_locations import remote_files
from opteryx.models import QueryProperties

# BasePlanNode/ReaderNode/Morsel in scope via _operators.pyx include.


cdef class VortexReadNode(ReaderNode):
    """Read node for a manifest-backed Scan of Vortex files, backed by rugo's Vortex decoders."""

    cdef public list vortex_files
    cdef public list vortex_file_sizes
    cdef public list vortex_physical_columns

    def __init__(
        self,
        properties: QueryProperties,
        step,
        list vortex_physical_columns,
        list vortex_files,
        list vortex_file_sizes,
    ) -> None:
        ReaderNode.__init__(self, properties, step)
        if len(vortex_file_sizes) != len(vortex_files):
            raise ValueError("VortexReadNode: vortex_file_sizes must be parallel to vortex_files")
        self.vortex_files = vortex_files
        self.vortex_file_sizes = vortex_file_sizes
        self.vortex_physical_columns = vortex_physical_columns

    @property
    def name(self) -> str:  # pragma: no cover
        return "Vortex Reader"

    def native_scan_locations(self) -> tuple:
        """(urls, auth_header) for the native Source: "" for a local file, else the URL its
        ranges are read from, and the one Authorization value every GET carries ("" when the
        URLs are signed) - the filesystem's own declaration, via `native_locations`."""
        remote = remote_files(self.vortex_files)
        filesystem = resolve_scan_filesystem(self.connector, self.vortex_files)[0] if remote else None
        return native_locations(filesystem, self.vortex_files, str(self.relation))

    def read_morsels(self):
        from opteryx.exceptions import InvalidInternalStateError

        raise InvalidInternalStateError(
            "VortexReadNode executes only as a native engine source "
            "(NativeVortexScanSource); it has no Python read path."
        )
