# cython: language_level=3
# cython: nonecheck=False
# cython: cdivision=True
# cython: initializedcheck=False
# cython: infer_types=True
# cython: wraparound=False
# cython: boundscheck=False

"""
Embedding column fill (docs/RAG_EMBEDDING_COLUMN_DESIGN.md §5.2): the native half.

`EmbeddingFill(dims, embed_fn)` holds the carry-forward map. `carry(text, vectors)` adds
the (text, vector) pairs of a file the write replaces; `fill(text)` returns the VECTOR(dims)
column for a row group, embedding only the texts the map does not hold, through the
`draken_embed` kernel at `embed_fn` (its address, resolved by the caller from the kernel
registry). See _embedding_fill.hpp.

This file is designed to be included from `vector_ops.pyx`.
"""

from libc.stdint cimport uint8_t, uint16_t, uint32_t, uint64_t, uintptr_t
from libc.string cimport memset

from draken.core.buffers cimport DrakenVector, DrakenType, DRAKEN_VECTOR_FP16
from draken.vectors.vector cimport Vector

cdef extern from "core/alloc.h":
    void* draken_malloc(size_t n) nogil
    void  draken_free(void* p) nogil

cdef extern from "vectors/_vector_bridge.h":
    object draken_vector_own_raw_logical(
        void* data, uint8_t* validity, uint32_t length, DrakenType type,
        uint8_t logical_kind, uint8_t unit, short offset_minutes,
        uint8_t precision, uint8_t scale, uint32_t dimension)

cdef extern from "_embedding_fill.hpp" namespace "opteryx_embedding" nogil:
    cdef cppclass EmbeddingCarry:
        EmbeddingCarry(uint32_t dims) except +
        size_t size()
        void add_carried(const DrakenVector* text, const DrakenVector* vectors) except +
        uint32_t fill(const DrakenVector* text, uintptr_t embed_fn, uint16_t* out,
                      uint8_t* validity, uint32_t* embedded) except +

# draken/logical_type.h LogicalKind::VECTOR
cdef uint8_t _LOGICAL_KIND_VECTOR = 4


cdef class EmbeddingFill:
    cdef EmbeddingCarry* _carry
    cdef uint32_t _dims
    cdef uintptr_t _embed_fn
    # Distinct texts embedded, and rows filled, over this fill's life.
    cdef public uint64_t embedded
    cdef public uint64_t rows

    def __cinit__(self, uint32_t dims, uintptr_t embed_fn):
        if embed_fn == 0:
            raise ValueError("EmbeddingFill needs the draken_embed kernel's address")
        self._carry = new EmbeddingCarry(dims)
        self._dims = dims
        self._embed_fn = embed_fn
        self.embedded = 0
        self.rows = 0

    def __dealloc__(self):
        del self._carry

    @property
    def carried(self):
        """Distinct texts the carry-forward map holds."""
        return self._carry.size()

    def carry(self, Vector text, Vector vectors):
        """Remember the (text, vector) pairs of rows the write replaces."""
        with nogil:
            self._carry.add_carried(text._dv, vectors._dv)

    def fill(self, Vector text):
        """The VECTOR(dims) column for `text`: carried where the text is known, embedded
        where it is not, NULL where the text is NULL or empty."""
        cdef uint32_t n = text._dv.length
        cdef size_t row_bytes = <size_t>self._dims * sizeof(uint16_t)
        cdef size_t bitmap = (((n + 7) >> 3) + 7) & ~(<size_t>7)
        cdef uint16_t* out = <uint16_t*>draken_malloc((n if n > 0 else 1) * row_bytes)
        cdef uint8_t* validity = <uint8_t*>draken_malloc(bitmap if bitmap > 0 else 8)
        cdef uint32_t nulls = 0
        cdef uint32_t embedded = 0
        if out == NULL or validity == NULL:
            draken_free(out)
            draken_free(validity)
            raise MemoryError("embedding fill: allocation failed")
        memset(validity, 0, bitmap if bitmap > 0 else 8)
        try:
            with nogil:
                nulls = self._carry.fill(text._dv, self._embed_fn, out, validity, &embedded)
        except BaseException:
            draken_free(out)
            draken_free(validity)
            raise
        self.embedded += embedded
        self.rows += n
        if nulls == 0:
            draken_free(validity)
            validity = NULL
        return draken_vector_own_raw_logical(
            out, validity, n, DRAKEN_VECTOR_FP16, _LOGICAL_KIND_VECTOR, 0, 0, 0, 0, self._dims
        )
