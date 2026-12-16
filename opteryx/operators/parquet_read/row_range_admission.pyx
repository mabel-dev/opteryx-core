# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
`$row_id` paging on the native parquet scan.

The handle that owns one scan's RowRangeAdmission (src/cpp/engine/row_range_admission.hpp)
for the run: built by the compiler for a Scan RowIdPagingStrategy gave a `row_id_range`,
and handed to the native scan by address.
"""

cdef extern from "engine/row_range_admission.hpp" namespace "opteryx::engine" nogil:
    cdef cppclass RowRangeAdmission:
        cppclass File:
            string path
            int64_t base
        cppvector[File] files
        int64_t lo
        int64_t hi


cdef class RowRangeAdmissionHandle:
    """Owns one scan's RowRangeAdmission for the run."""

    cdef RowRangeAdmission* admission

    def __cinit__(self, list files, int64_t lo, int64_t hi):
        """`files`: (fetch path, first row's `$row_id`) for every file the scan reads;
        the scan admits the rows whose `$row_id` is in [lo, hi)."""
        cdef size_t i = 0
        cdef tuple entry
        self.admission = new RowRangeAdmission()
        self.admission.lo = lo
        self.admission.hi = hi
        self.admission.files.resize(len(files))
        for entry in files:
            self.admission.files[i].path = (<str>entry[0]).encode("utf-8")
            self.admission.files[i].base = <int64_t>entry[1]
            i += 1

    def __dealloc__(self):
        if self.admission != NULL:
            del self.admission
            self.admission = NULL

    def address(self) -> int:
        return <size_t><void*>self.admission
