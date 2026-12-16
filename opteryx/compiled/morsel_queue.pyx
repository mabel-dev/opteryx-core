# cython: language_level=3
# cython: nonecheck=False
# cython: cdivision=True
# cython: initializedcheck=False
# cython: infer_types=True
# cython: wraparound=False
# cython: boundscheck=False

"""Cython wrapper for MorselQueue (src/cpp/morsel_queue.hpp).

Slice 1 of the native execution scheduler rewrite. The queue carries the C++
substrate carrier `shared_ptr[CxxMorsel]` — no PyObject ever sits on it. The
`put`/`get`/`close` C++ methods are `nogil`; this turn exposes a Python-callable
edge (`PyMorselQueue`) for isolation testing — the scheduler will later call the
`cdef` surface directly, also `nogil`, with no shim materialisation.
"""

from libcpp cimport bool as cbool
from libcpp.memory cimport shared_ptr
from libcpp.memory cimport make_shared
from cython.operator cimport dereference as deref
from libc.stddef cimport size_t
from cpython.buffer cimport PyBuffer_FillInfo

from draken.morsels.cxx_morsel cimport CxxMorsel
from draken.morsels.morsel cimport Morsel, morsel_to_cxx, cxx_to_morsel


# Returned by PyMorselQueue.get() when the producer has gracefully FINISHED (all
# data drained, no more coming) — distinct from None, which means the consumer
# ABANDONED the queue (close() dropped the remainder). Reported via an out-of-band
# atomic counter on the C++ side (MorselQueue::finish()/Status::FINISHED), not an
# in-band sentinel — see src/cpp/morsel_queue.hpp's class doc for why the old
# null-shared_ptr sentinel could be dequeued ahead of real data still sitting in a
# different producer thread's sub-queue (a genuine, reproduced production bug).
MQ_FINISHED = object()


cdef class PyMorselQueue:
    """Python-callable edge over MorselQueue — TEST/boundary use only.

    The engine drives the `cdef` surface (`_put_cxx`/`_get_cxx`) directly with the
    GIL released; this class adds the Morsel↔CxxMorsel conversion only so tests can
    round-trip draken Morsels through the native queue.
    """

    def __cinit__(self, size_t capacity=8):
        self._q = make_shared[MorselQueue](capacity)

    def __dealloc__(self):
        # NO delete here. This used to `del self._q`, which freed the C++ queue the
        # moment Python's refcount hit zero — while producer threads inside enqueue()
        # and the consumer inside wait_dequeue_timed() were still using it, neither of
        # them visible to that refcount. close() is still called so blocked producers
        # wake and observe the closure promptly; the memory is released when the LAST
        # shared_ptr drops, which may be a sink or the engine rather than this wrapper.
        if self._q.get() != NULL:   # shared_ptr::get (null check), NOT MorselQueue::get
            deref(self._q).close()
            self._q.reset()

    # ---- cdef surface the scheduler will use (no Python, GIL-released) ----------

    cdef cbool _put_cxx(self, shared_ptr[CxxMorsel] m) noexcept nogil:
        return deref(self._q).put(m)

    cdef MorselQueueStatus _get_cxx(self, shared_ptr[CxxMorsel]& out) noexcept nogil:
        return deref(self._q).get(out)

    # ---- Python test edge -------------------------------------------------------

    def put(self, Morsel m):
        """Enqueue one Morsel. Returns False if the queue is closed."""
        cdef shared_ptr[CxxMorsel] cxm = morsel_to_cxx(m)
        cdef cbool ok
        with nogil:
            ok = deref(self._q).put(cxm)
        return bool(ok)

    def finish(self):
        """Signal graceful end-of-data (producer side). Returns True (the signal is
        unconditional — unlike put(), finish() cannot be refused)."""
        with nogil:
            deref(self._q).finish()
        return True

    def wait_finished(self):
        """Block (GIL released) until the producer has signalled finish() at least
        once — the consumer's teardown gate on the early-abandon path, AFTER close().
        No-op if finish() already happened. On the normal path the consumer observes
        FINISHED from get() instead and never calls this."""
        with nogil:
            deref(self._q).wait_finished()

    def get(self):
        """Dequeue one item: a Morsel (data), `MQ_FINISHED` (producer finished, all
        data drained), or None (consumer abandoned via close(), remainder dropped)."""
        cdef shared_ptr[CxxMorsel] out
        cdef MorselQueueStatus status
        with nogil:
            status = deref(self._q).get(out)
        if status == MorselQueueStatus.ABANDONED:
            return None
        if status == MorselQueueStatus.FINISHED:
            return MQ_FINISHED
        return cxx_to_morsel(out)

    def close(self):
        with nogil:
            deref(self._q).close()

    @property
    def is_closed(self):
        return bool(deref(self._q).closed())

    @property
    def capacity(self):
        return deref(self._q).capacity()

    def __len__(self):
        return deref(self._q).size_approx()



cdef class ChunkBuffer:
    """Bytes the parquet result writer produced (a chunk of a file, or the
    manifest), owned natively and exposed through the buffer protocol - read with
    memoryview(buffer), no copy. Valid while any view of it is alive."""

    cdef shared_ptr[ChunkEvent] _event

    def __getbuffer__(self, Py_buffer* view, int flags):
        cdef vector[uint8_t]* data = &deref(self._event).bytes
        PyBuffer_FillInfo(view, self, <void*>data.data(), <Py_ssize_t>data.size(), 1, flags)

    def __releasebuffer__(self, Py_buffer* view):
        pass

    def __len__(self):
        return deref(self._event).bytes.size()


cdef ChunkBuffer _chunk_buffer(shared_ptr[ChunkEvent] event):
    cdef ChunkBuffer out = ChunkBuffer.__new__(ChunkBuffer)
    out._event = event
    return out


cdef class PyChunkQueue:
    """The parquet result writer's output edge (src/cpp/chunk_event.hpp): the
    consumer's side of the ChunkQueue the engine's ParquetChunkSink fills. The
    same contract as PyMorselQueue: get() returns an item, MQ_FINISHED, or None
    once the consumer closed it. An item is a tuple:
        (0, file_id, path)                         FILE_START
        (1, file_id, ChunkBuffer)                  CHUNK
        (2, file_id, rows, size, row_groups, uncompressed)   FILE_END
        (3, ChunkBuffer manifest, rows, [file_id, ...])   DONE (files in the manifest's order)"""

    def __cinit__(self, size_t capacity=8):
        self._q = make_shared[ChunkQueue](capacity)

    def __dealloc__(self):
        if self._q.get() != NULL:   # shared_ptr::get, as PyMorselQueue
            deref(self._q).close()
            self._q.reset()

    def get(self):
        cdef shared_ptr[ChunkEvent] out
        cdef MorselQueueStatus status
        with nogil:
            status = deref(self._q).get(out)
        if status == MorselQueueStatus.ABANDONED:
            return None
        if status == MorselQueueStatus.FINISHED:
            return MQ_FINISHED
        cdef ChunkEvent* e = out.get()
        if e.kind == CE_CHUNK:
            return (1, e.file_id, _chunk_buffer(out))
        if e.kind == CE_FILE_START:
            return (0, e.file_id, e.path.decode("utf-8"))
        if e.kind == CE_FILE_END:
            return (2, e.file_id, e.rows, e.size, e.row_groups, e.uncompressed)
        return (3, _chunk_buffer(out), e.rows, list(e.files))

    def wait_finished(self):
        with nogil:
            deref(self._q).wait_finished()

    def close(self):
        with nogil:
            deref(self._q).close()
