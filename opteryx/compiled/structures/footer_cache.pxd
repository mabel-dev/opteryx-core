# footer_cache.pxd — typed Cython interface for ParquetFooterBytesCache / ParquetParsedFooterCache
from libc.stdint cimport int64_t, uint8_t, uint64_t
from libcpp.memory cimport shared_ptr
from libcpp.unordered_map cimport unordered_map
from libcpp.string cimport string

from opteryx.compiled.structures.lru_k cimport LRU_K
from opteryx.compiled.structures.memory_pool cimport MemoryPool
from rugo.parquet_reader cimport FileStats


cdef extern from "<mutex>" namespace "std" nogil:
    cppclass cpp_mutex "std::mutex":
        cpp_mutex()
        void lock()
        void unlock()


cdef class ParquetFooterBytesCache:
    cdef MemoryPool pool
    cdef LRU_K lru
    cdef dict _path_to_ref
    cdef object _lock

    cpdef object get(self, str path)
    cpdef bint put(self, str path, const uint8_t[::1] envelope)
    cpdef void clear(self)
    cpdef dict stats(self)


# The shared footer-map vocabulary (src/cpp/engine/parquet_footer_map.hpp): a parsed
# footer is immutable and held by shared_ptr, so scans pin it instead of copying it.
cdef extern from "engine/parquet_footer_map.hpp" nogil:
    ctypedef shared_ptr[const FileStats] ParquetFooterRef
    ctypedef unordered_map[string, ParquetFooterRef] ParquetFooterMap
    int64_t parquet_footer_bytes(const FileStats& fs)


cdef class ParquetParsedFooterCache:
    cdef unordered_map[string, ParquetFooterRef] _map
    cdef unordered_map[string, int64_t] _entry_bytes
    # Scan epoch that last touched each entry, and resident bytes per epoch: a put that
    # needs more room than OTHER epochs hold is refused (see the class docstring).
    cdef unordered_map[string, uint64_t] _entry_epoch
    cdef unordered_map[uint64_t, int64_t] _epoch_bytes
    cdef uint64_t _next_epoch
    cdef LRU_K lru
    cdef int64_t _budget_bytes
    cdef int64_t _resident_bytes
    cdef int64_t _over_budget
    cdef int64_t _scan_refused
    cdef cpp_mutex* _mutex

    cdef uint64_t new_epoch(self)
    cdef void _restamp(self, const string& key, uint64_t epoch) noexcept nogil
    cdef void _drop(self, const string& key) noexcept nogil
    cdef ParquetFooterRef get(self, str path, uint64_t epoch)
    cdef ParquetFooterRef put(self, str path, FileStats fs, uint64_t epoch)
    cpdef void clear(self)
    cpdef dict stats(self)
