# cython: language_level=3
"""Shared cdef interface for PyMorselQueue/MorselQueue — lets native execution code
(e.g. the C++ morsel-driven engine bridges) cimport the raw C++ queue pointer and call
into it directly (the real, production output edge), instead of only the Python-callable
``put``/``get`` wrappers. Mirrors ``thread_pool.pxd``'s split (extern + cdef class decl
in the .pxd, method bodies in the .pyx)."""

from libc.stdint cimport int64_t, uint8_t, uint32_t
from libcpp cimport bool as cbool
from libcpp.memory cimport shared_ptr
from libcpp.string cimport string
from libcpp.vector cimport vector

from draken.morsels.cxx_morsel cimport CxxMorsel


cdef extern from "morsel_queue.hpp" nogil:
    cdef enum class MorselQueueStatus "HandoffStatus":
        DATA
        FINISHED
        ABANDONED

    cdef cppclass MorselQueue:
        MorselQueue(size_t capacity) except +
        cbool put(shared_ptr[CxxMorsel] m)
        MorselQueueStatus get(shared_ptr[CxxMorsel]& out)
        void finish()
        void wait_finished()
        void close()
        cbool closed()
        size_t capacity()
        size_t size_approx()


cdef class PyMorselQueue:
    # Shared ownership, NOT a raw pointer. The C++ sinks and the engine each hold their
    # own shared_ptr, so a Python refcount hitting zero can no longer free the queue out
    # from under a producer inside enqueue() or the consumer inside wait_dequeue_timed().
    # See the ownership note in native_queue_sink.hpp.
    cdef shared_ptr[MorselQueue] _q

    cdef cbool _put_cxx(self, shared_ptr[CxxMorsel] m) noexcept nogil
    cdef MorselQueueStatus _get_cxx(self, shared_ptr[CxxMorsel]& out) noexcept nogil

cdef extern from "chunk_event.hpp" nogil:
    cdef enum ChunkEventKind "ChunkEvent::Kind":
        CE_FILE_START "ChunkEvent::FILE_START"
        CE_CHUNK "ChunkEvent::CHUNK"
        CE_FILE_END "ChunkEvent::FILE_END"
        CE_DONE "ChunkEvent::DONE"

    cdef cppclass ChunkEvent:
        ChunkEventKind kind
        uint32_t file_id
        string path
        vector[uint8_t] bytes
        int64_t rows
        int64_t size
        int64_t row_groups
        int64_t uncompressed
        vector[uint32_t] files

    cdef cppclass ChunkQueue:
        ChunkQueue(size_t capacity) except +
        MorselQueueStatus get(shared_ptr[ChunkEvent]& out)
        void finish()
        void wait_finished()
        void close()
        cbool closed()


cdef class PyChunkQueue:
    # Shared ownership, as PyMorselQueue: the engine's ParquetChunkSink holds its own.
    cdef shared_ptr[ChunkQueue] _q
