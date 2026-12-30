# cython: language_level=3
# cython: nonecheck=False
# cython: cdivision=True
# cython: initializedcheck=False
# cython: infer_types=True
# cython: wraparound=False
# cython: boundscheck=False

"""
Text index fill: `index_terms(text)` is the list-of-words column of a text column.
See _index_terms.hpp. This file is designed to be included from `vector_ops.pyx`.
"""

from libc.stdint cimport int32_t, uint8_t, uint32_t

from draken.core.buffers cimport DrakenStringSlot, DrakenVector, DrakenType, DRAKEN_NVARCHAR
from draken.vectors.vector cimport Vector

cdef extern from "vectors/_vector_bridge.h":
    object draken_vector_own_array(
        int32_t* parent_offsets, DrakenStringSlot* child_slots, uint8_t* child_arena,
        size_t child_arena_len, uint32_t child_length, DrakenType child_type,
        uint8_t* child_validity, uint8_t* parent_validity, uint32_t length)

cdef extern from "_index_terms.hpp" namespace "opteryx_text_index" nogil:
    cdef cppclass _I32Buffer "opteryx_text_index::GrowingBuffer<int32_t>":
        int32_t* release()
    cdef cppclass _SlotBuffer "opteryx_text_index::GrowingBuffer<DrakenStringSlot>":
        size_t size
        DrakenStringSlot* release()
    cdef cppclass _ByteBuffer "opteryx_text_index::GrowingBuffer<uint8_t>":
        size_t size
        uint8_t* release()
    cdef cppclass TermLists:
        _I32Buffer offsets
        _SlotBuffer slots
        _ByteBuffer arena
        _ByteBuffer validity
        void fill(const DrakenVector* text) except +


def index_terms(Vector text):
    """The ARRAY<NVARCHAR> column of the terms of each row of `text`."""
    cdef TermLists terms
    with nogil:
        terms.fill(text._dv)
    cdef uint32_t n_terms = <uint32_t>terms.slots.size
    cdef size_t arena_length = terms.arena.size
    return draken_vector_own_array(
        terms.offsets.release(), terms.slots.release(), terms.arena.release(), arena_length,
        n_terms, DRAKEN_NVARCHAR, NULL, terms.validity.release(), text._dv.length)
