# cython: language_level=3
# cython: boundscheck=False
# cython: wraparound=False
#
# tyran/src/tyran_native.pyx — Python boundary for the tyran regex engine.
#
# The engine is C++ (tyran/src/*.cpp). No logic lives here — it marshals bytes
# in and results out, and turns a refusal into a ValueError.

from libc.stdint cimport uint8_t, uint16_t, uint32_t
from libcpp cimport bool as cbool
from libcpp.string cimport string
from libcpp.vector cimport vector

from cpython.bytes cimport PyBytes_FromStringAndSize


cdef extern from "<string_view>" namespace "std" nogil:
    cdef cppclass string_view:
        string_view()
        string_view(const char*, size_t)


cdef extern from "tyran/compile.h" namespace "tyran" nogil:
    cbool c_compile "tyran::compile"(string_view pattern, const string_view* replacement,
                                     string& blob, string& error)
    cbool c_compile_for_match "tyran::compile_for_match"(string_view pattern, string& blob,
                                                         string& error)
    cbool c_compile_set "tyran::compile_set"(const vector[string_view]& patterns, string& blob,
                                             string& error)


cdef extern from "tyran/set_walk.h" nogil:
    cdef cppclass SetProgram "tyran::set::SetProgram":
        uint16_t num_states
        uint8_t pattern_count

    int set_decode "tyran::set::decode"(const uint8_t* blob, size_t blob_len, SetProgram* p)
    uint32_t set_match_mask "tyran::set::match_mask"(const SetProgram& p, const uint8_t* subject,
                                                     size_t length)


cdef extern from "tyran/program.h" namespace "tyran" nogil:
    cdef cppclass Program:
        uint8_t tier
        uint32_t group_count
        cbool has_template

    cbool decode(const uint8_t* blob, size_t size, Program& out, string& error)


cdef extern from "tyran/matcher.h" namespace "tyran" nogil:
    size_t kNoPosition

    cdef cppclass Matcher:
        Matcher(const Program& program) except +
        # These throw for a program they cannot run (a match-only tier, impossible
        # match bounds in a hand-made blob); `except +` raises it in Python.
        cbool is_match(const uint8_t* subject, size_t length) except +
        size_t count(const uint8_t* subject, size_t length) except +
        cbool replace_all(const uint8_t* subject, size_t length, string& out) except +
        cbool extract(const uint8_t* subject, size_t length, uint32_t group, size_t& begin,
                      size_t& size) except +
        cbool search(const uint8_t* subject, size_t length, vector[size_t]& caps) except +
        size_t find_all(const uint8_t* subject, size_t length, vector[size_t]& spans) except +


def compile(bytes pattern not None, bytes replacement=None, *, cbool match_only=False):
    """Compile `pattern` (and a REGEXP_REPLACE template) to a tyran program blob.
    `match_only` (no replacement) allows the tiers that only answer is_match."""
    cdef string blob
    cdef string error
    cdef string_view pattern_view = string_view(<const char*>pattern, len(pattern))
    cdef string_view replacement_view
    cdef const string_view* replacement_ptr = NULL
    cdef cbool ok
    if match_only:
        if replacement is not None:
            raise ValueError("tyran: a match-only program has no replacement")
        ok = c_compile_for_match(pattern_view, blob, error)
    else:
        if replacement is not None:
            replacement_view = string_view(<const char*>replacement, len(replacement))
            replacement_ptr = &replacement_view
        ok = c_compile(pattern_view, replacement_ptr, blob, error)
    if not ok:
        raise ValueError(error.decode("utf8", "replace"))
    return PyBytes_FromStringAndSize(blob.data(), blob.size())


cdef class Regex:
    """A decoded program and a matcher for it. Not thread-safe: one per thread."""

    cdef Program _program
    cdef Matcher* _matcher

    def __cinit__(self, bytes blob not None):
        cdef string error
        self._matcher = NULL
        if not decode(<const uint8_t*><const char*>blob, len(blob), self._program, error):
            raise ValueError(error.decode("utf8", "replace"))
        self._matcher = new Matcher(self._program)

    def __dealloc__(self):
        del self._matcher

    @property
    def group_count(self):
        return self._program.group_count

    @property
    def tier(self):
        """The execution tier the compiler chose."""
        return ("general", "literal", "class-run", "steps", "table", "literal-program")[
            (<int>self._program.tier) - 1
        ]

    cdef _require_positions(self):
        if (<int>self._program.tier) >= 5:  # Tier::kTable, Tier::kLiteralProgram
            raise ValueError("tyran: this program was compiled for matching only")

    def is_match(self, bytes subject not None):
        return self._matcher.is_match(<const uint8_t*><const char*>subject, len(subject))

    def count(self, bytes subject not None):
        self._require_positions()
        return self._matcher.count(<const uint8_t*><const char*>subject, len(subject))

    def replace(self, bytes subject not None):
        cdef string out
        self._require_positions()
        if not self._program.has_template:
            raise ValueError("tyran: this program was compiled without a replacement")
        if not self._matcher.replace_all(<const uint8_t*><const char*>subject, len(subject), out):
            return subject
        return PyBytes_FromStringAndSize(out.data(), out.size())

    def extract(self, bytes subject not None, uint32_t group=0):
        """The first match's `group`, or None when there is no match or the
        match did not use that group."""
        cdef size_t begin = 0
        cdef size_t size = 0
        self._require_positions()
        if group > self._program.group_count:
            raise ValueError(f"tyran: the pattern has no group {group}")
        if not self._matcher.extract(
            <const uint8_t*><const char*>subject, len(subject), group, begin, size
        ):
            return None
        if begin == kNoPosition:
            return None
        return subject[begin:begin + size]

    cdef tuple _spans(self, const size_t* caps):
        cdef uint32_t g
        cdef list out = []
        for g in range(self._program.group_count + 1):
            out.append(None if caps[2 * g] == kNoPosition else (caps[2 * g], caps[2 * g + 1]))
        return tuple(out)

    def search(self, bytes subject not None):
        """The first match as a tuple of (begin, end) per group, group 0 being the
        whole match and None for a group the match did not use; None when there
        is no match."""
        cdef vector[size_t] caps
        self._require_positions()
        if not self._matcher.search(<const uint8_t*><const char*>subject, len(subject), caps):
            return None
        return self._spans(caps.data())

    def findall(self, bytes subject not None):
        """Every non-overlapping match, the ones `count` counts, each as `search`
        gives it."""
        cdef vector[size_t] spans
        cdef size_t slots = 2 * (self._program.group_count + 1)
        cdef size_t i
        self._require_positions()
        self._matcher.find_all(<const uint8_t*><const char*>subject, len(subject), spans)
        return [self._spans(spans.data() + i) for i in range(0, spans.size(), slots)]


def compile_set(patterns):
    """Compile up to 31 patterns into one set program blob (blob version 4).

    A walk of a subject answers which patterns match the WHOLE subject, as a
    bitmask: bit i is patterns[i]. Patterns are bytes and ASCII-only, and take
    no assertions other than an outer ^ and $ (which change nothing) and no
    case-insensitive matching. Raises ValueError, naming the pattern, when one
    is refused or the set needs too many states."""
    cdef list held = [bytes(p) for p in patterns]
    cdef vector[string_view] views
    cdef bytes p
    cdef string blob
    cdef string error
    for p in held:
        views.push_back(string_view(<const char*>p, len(p)))
    if not c_compile_set(views, blob, error):
        raise ValueError(error.decode("utf8", "replace"))
    return PyBytes_FromStringAndSize(blob.data(), blob.size())


cdef class RegexSet:
    """A decoded set program. Read-only after construction, so shareable."""

    cdef bytes _blob
    cdef SetProgram _program

    def __cinit__(self, bytes blob not None):
        self._blob = blob  # the program points into it
        if not set_decode(<const uint8_t*><const char*>self._blob, len(self._blob), &self._program):
            raise ValueError("tyran: not a pattern set program")

    @property
    def pattern_count(self):
        return self._program.pattern_count

    @property
    def state_count(self):
        return self._program.num_states

    def match_mask(self, bytes subject not None):
        """Bitmask of the patterns that match the whole of `subject`."""
        return set_match_mask(self._program, <const uint8_t*><const char*>subject, len(subject))
