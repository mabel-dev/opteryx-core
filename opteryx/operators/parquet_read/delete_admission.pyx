# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Merge-on-read deletes on the native parquet scan.

The handle that owns one scan's DeleteAdmission (src/cpp/engine/delete_admission.hpp)
for the run: built by the compiler from the manifest's resolved delete vectors and
handed to the native scan by address. The scan decides, per row group, at execution
start, which rows it may decode.
"""

from libcpp.unordered_map cimport unordered_map


cdef extern from "planner/native_manifest.hpp" namespace "opteryx::planner":
    cdef cppclass _DeleteManifest "opteryx::planner::NativeManifest":
        pass


cdef extern from "engine/delete_admission.hpp" namespace "opteryx::engine":
    cdef cppclass DeleteAdmission:
        void take(const _DeleteManifest& manifest, const unordered_map[string, string]& fetch_paths) except +


cdef class DeleteAdmissionHandle:
    """Owns one scan's DeleteAdmission for the run."""

    cdef DeleteAdmission* admission

    def __cinit__(self, size_t manifest_address, dict fetch_paths):
        """`manifest_address`: the scan's NativeManifest (`borrowed_address`), read only
        within this call - the delete vectors taken from it are shared, not borrowed.
        `fetch_paths`: manifest path -> the path the scan fetches it by, where they differ."""
        cdef unordered_map[string, string] fetch
        for path, fetch_path in fetch_paths.items():
            fetch[(<str?>path).encode("utf-8")] = (<str?>fetch_path).encode("utf-8")
        self.admission = new DeleteAdmission()
        self.admission.take((<const _DeleteManifest*><void*>manifest_address)[0], fetch)

    def __dealloc__(self):
        if self.admission != NULL:
            del self.admission
            self.admission = NULL

    def address(self) -> int:
        return <size_t><void*>self.admission
