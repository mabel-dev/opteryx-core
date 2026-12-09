"""Vector.pattern_profile: one tyran pattern-set walk per string value, counted.

Each valid value gets a value mask (which patterns match it whole) and, when it
is a list (its mask has a split bit and no no-split bit), an element mask: the
AND of its elements' masks after splitting on the delimiter and trimming
spaces. Values are counted by `(value_mask << 32) | element_mask`. Every
element (a non-list value is one element) is hashed into a sketch of the 32
smallest distinct hashes. These tests check the kernel against tyran's own
per-value answer and the documented hash, computed in Python.
"""

import pytest

tyran = pytest.importorskip("tyran")
if not hasattr(tyran, "compile_set"):
    pytest.skip("tyran without pattern sets", allow_module_level=True)

from draken.interop.vector_sequence import vector_from_sequence

PATTERNS = [
    rb"CWE-\d+",  # 0
    rb"https?://\S+",  # 1
    rb"(?s)\s*(?:\{.*\}|\[.*\])\s*",  # 2 json: never split
    rb"[^\s,]+(?:, ?[^\s,]+)+",  # 3 comma list
    rb"[^\t]+(?:\t[^\t]+)+",  # 4 tab list
]
SPLITS = [(3, ord(",")), (4, ord("\t"))]
NO_SPLIT = 1 << 2

_U64 = (1 << 64) - 1


def _hash(raw: bytes) -> int:
    """FNV-1a 64, the splitmix64 finalizer, >> 1 (draken/ops/pattern_profile.h)."""
    h = 0xCBF29CE484222325
    for b in raw:
        h = ((h ^ b) * 0x100000001B3) & _U64
    h ^= h >> 30
    h = (h * 0xBF58476D1CE4E5B9) & _U64
    h ^= h >> 27
    h = (h * 0x94D049BB133111EB) & _U64
    h ^= h >> 31
    return h >> 1


BLOB = tyran.compile_set(PATTERNS)
SET = tyran.RegexSet(BLOB)


def _expected(values):
    counts = {}
    list_values = list_elements = element_bytes = 0
    hashes = set()
    for value in values:
        if value is None:
            continue
        raw = value.encode()
        value_mask = SET.match_mask(raw)
        elements = value_mask
        split = False
        if not value_mask & NO_SPLIT:
            for bit, delim in SPLITS:
                if value_mask & (1 << bit):
                    elements = 0xFFFFFFFF
                    for part in raw.split(bytes([delim])):
                        part = part.strip(b" ")
                        elements &= SET.match_mask(part) if part else 0
                        hashes.add(_hash(part))
                        list_elements += 1
                        element_bytes += len(part)
                    list_values += 1
                    split = True
                    break
        if not split:
            hashes.add(_hash(raw.strip(b" ")))
        key = (value_mask << 32) | elements
        counts[key] = counts.get(key, 0) + 1
    return counts, list_values, list_elements, element_bytes, sorted(hashes)[:32]


VALUES = [
    "CWE-79",
    "CWE-79,CWE-89",
    "CWE-787, CWE-125, CWE-20",
    "https://a.org/x,https://b.org/y",
    "https://a.org/x",
    "[1, 2, 3]",
    '{"a": [1, 2]}',
    "a\tb\tc",
    "Smith, John",
    "a,,b",
    "",
    None,
    "plain text",
    None,
]


def test_profile_matches_tyran_value_by_value():
    vec = vector_from_sequence(VALUES, dtype="VARCHAR")
    assert vec.pattern_profile(BLOB, SPLITS, NO_SPLIT) == _expected(VALUES)


def test_list_elements_carry_their_own_type():
    vec = vector_from_sequence(["CWE-79,CWE-89", "CWE-1, x"], dtype="VARCHAR")
    counts, list_values, list_elements, _, _ = vec.pattern_profile(BLOB, SPLITS, NO_SPLIT)
    every_cwe = ((1 << 3) << 32) | (1 << 0)
    mixed = ((1 << 3) << 32) | 0
    assert counts == {every_cwe: 1, mixed: 1}
    assert (list_values, list_elements) == (2, 4)


def test_nulls_are_skipped_and_an_all_null_vector_is_empty():
    vec = vector_from_sequence([None, None], dtype="VARCHAR")
    assert vec.pattern_profile(BLOB, SPLITS, NO_SPLIT) == ({}, 0, 0, 0, [])


def test_without_splits_every_element_mask_is_the_value_mask():
    vec = vector_from_sequence(["CWE-79,CWE-89"], dtype="VARCHAR")
    counts, list_values, _, _, sketch = vec.pattern_profile(BLOB, [], 0)
    mask = SET.match_mask(b"CWE-79,CWE-89")
    assert counts == {(mask << 32) | mask: 1}
    assert list_values == 0
    assert sketch == [_hash(b"CWE-79,CWE-89")]


def test_a_large_vector_matches_the_python_answer():
    values = [VALUES[i % len(VALUES)] for i in range(5000)]
    vec = vector_from_sequence(values, dtype="VARCHAR")
    assert vec.pattern_profile(BLOB, SPLITS, NO_SPLIT) == _expected(values)


def test_the_sketch_keeps_the_smallest_distinct_element_hashes():
    values = [f"CWE-{i}, CWE-{i + 1}" for i in range(2000)] + [" solo  "] * 3
    vec = vector_from_sequence(values, dtype="VARCHAR")
    sketch = vec.pattern_profile(BLOB, SPLITS, NO_SPLIT)[4]
    distinct = {_hash(f"CWE-{i}".encode()) for i in range(2001)} | {_hash(b"solo")}
    assert sketch == sorted(distinct)[:32]


def test_refusals():
    strings = vector_from_sequence(["x"], dtype="VARCHAR")
    with pytest.raises(ValueError):
        strings.pattern_profile(b"not a set", SPLITS, NO_SPLIT)
    with pytest.raises(ValueError):
        strings.pattern_profile(BLOB, [(len(PATTERNS), ord(","))], 0)
    with pytest.raises(ValueError):
        vector_from_sequence([1, 2], dtype="INTEGER").pattern_profile(BLOB, SPLITS, NO_SPLIT)
