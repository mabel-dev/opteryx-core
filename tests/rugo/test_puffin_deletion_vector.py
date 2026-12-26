# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
rugo.puffin.read_deletion_vector: Iceberg's `deletion-vector-v1` blobs
(docs/ICEBERG_V3_DELETION_VECTORS_DESIGN.md §4).

Two independent oracles: blobs laid out by hand from RoaringFormatSpec, and bitmaps
serialised by CRoaring itself (pyroaring, test-only).
"""

import os
import random
import struct
import sys
import zlib

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

from rugo import puffin  # noqa: E402

MAGIC = bytes([0xD1, 0xD3, 0x39, 0x64])


def blob(vector: bytes) -> bytes:
    body = MAGIC + vector
    return struct.pack(">I", len(body)) + body + struct.pack(">I", zlib.crc32(body))


def vector(*bitmaps) -> bytes:
    """64-bit portable layout over (key, 32-bit bitmap bytes) pairs."""
    return struct.pack("<Q", len(bitmaps)) + b"".join(struct.pack("<I", k) + b for k, b in bitmaps)


def array(values):
    return ("array", len(values), struct.pack(f"<{len(values)}H", *values))


def bitset(values, declared=None):
    bits = bytearray(8192)
    for v in values:
        bits[v // 8] |= 1 << (v % 8)
    return ("bitset", declared or len(values), bytes(bits))


def runs(pairs, declared=None):
    body = struct.pack("<H", len(pairs)) + b"".join(struct.pack("<HH", s, n - 1) for s, n in pairs)
    return ("run", declared or sum(n for _, n in pairs), body)


def bitmap(*containers) -> bytes:
    """32-bit portable layout over (key, container) pairs."""
    n = len(containers)
    has_runs = any(c[0] == "run" for _, c in containers)
    if has_runs:
        flags = bytearray((n + 7) // 8)
        for i, (_, c) in enumerate(containers):
            if c[0] == "run":
                flags[i // 8] |= 1 << (i % 8)
        out = struct.pack("<I", 12347 | ((n - 1) << 16)) + bytes(flags)
    else:
        out = struct.pack("<II", 12346, n)
    out += b"".join(struct.pack("<HH", k, c[1] - 1) for k, c in containers)
    if not has_runs or n >= 4:
        at = len(out) + 4 * n
        for _, c in containers:
            out += struct.pack("<I", at)
            at += len(c[2])
    return out + b"".join(c[2] for _, c in containers)


def read(vec: bytes, cardinality: int) -> list:
    return list(puffin.read_deletion_vector(blob(vec), cardinality))


BIG = list(range(0, 65536, 3))  # 21,846 values: a bitset container


@pytest.mark.parametrize(
    "containers, expected",
    [
        ([(0, array([0]))], [0]),
        ([(0, array([1, 5, 65535]))], [1, 5, 65535]),
        ([(0, array(list(range(0, 8192, 2))))], list(range(0, 8192, 2))),  # 4096, the array limit
        ([(0, bitset(list(range(4097))))], list(range(4097))),  # one past it
        ([(0, bitset(BIG))], BIG),
        ([(0, bitset(list(range(65536))))], list(range(65536))),  # cardinality - 1 == 0xFFFF
        ([(0, runs([(0, 65536)]))], list(range(65536))),
        ([(0, runs([(3, 2), (9, 1), (65535, 1)]))], [3, 4, 9, 65535]),
        ([(0, runs([(3, 2), (5, 2)]))], [3, 4, 5, 6]),  # adjacent runs are valid
        ([(2, array([7]))], [2 * 65536 + 7]),
        ([(65535, array([65535]))], [2**32 - 1]),
        # the run cookie carries no offset header below 4 containers, and does from 4
        (
            [(k, runs([(k, 3)])) for k in range(3)],
            [k * 65536 + k + i for k in range(3) for i in range(3)],
        ),
        (
            [(k, runs([(k, 3)])) for k in range(4)],
            [k * 65536 + k + i for k in range(4) for i in range(3)],
        ),
        # nine containers: run flags take two bytes
        (
            [(k, runs([(1, 1)]) if k % 2 else array([2])) for k in range(9)],
            [k * 65536 + (1 if k % 2 else 2) for k in range(9)],
        ),
        (
            [(0, array([9])), (1, bitset(BIG)), (5, runs([(10, 5000)]))],
            [9] + [65536 + v for v in BIG] + [5 * 65536 + v for v in range(10, 5010)],
        ),
    ],
)
def test_containers(containers, expected):
    assert read(vector((0, bitmap(*containers))), len(expected)) == expected


def test_empty_vectors():
    assert read(vector(), 0) == []
    assert read(vector((0, bitmap())), 0) == []


def test_result_is_a_uint32_buffer():
    out = puffin.read_deletion_vector(blob(vector((0, bitmap((0, array([1, 2])))))), 2)
    assert (out.format, out.itemsize, len(out)) == ("I", 4, 2)


@pytest.mark.parametrize("wrap", [bytes, bytearray, memoryview])
def test_accepts_any_buffer(wrap):
    assert list(
        puffin.read_deletion_vector(wrap(blob(vector((0, bitmap((0, array([4]))))))), 1)
    ) == [4]


@pytest.mark.parametrize("optimise", [False, True])
@pytest.mark.parametrize("seed", range(12))
def test_matches_croaring(seed, optimise):
    pyroaring = pytest.importorskip("pyroaring")
    rng = random.Random(seed)
    positions = set()
    for _ in range(rng.randint(1, 8)):  # clusters of varied density, so every container type occurs
        base, width = rng.randrange(0, 40) * 65536, rng.choice([50, 5_000, 65_536, 200_000])
        if rng.random() < 0.4:
            positions.update(range(base, base + width))
        else:
            positions.update(
                rng.randrange(base, base + width) for _ in range(width // rng.choice([2, 9, 90]))
            )
    bm = pyroaring.BitMap(positions)
    if optimise:
        bm.run_optimize()
    assert read(vector((0, bm.serialize())), len(positions)) == sorted(positions)


def test_matches_croaring_64_bit():
    pyroaring = pytest.importorskip("pyroaring")
    positions = [0, 3, 70_000, 2**32 - 1]
    assert read(pyroaring.BitMap64(positions).serialize(), 4) == positions
    with pytest.raises(RuntimeError, match=r"position >= 2\^32"):
        read(pyroaring.BitMap64([1, 2**32]).serialize(), 2)


ONE = vector((0, bitmap((0, array([1, 2, 3])))))


@pytest.mark.parametrize(
    "vec, cardinality, reason",
    [
        (ONE, 2, "more positions than the expected"),
        (ONE, 4, "holds 3 positions but 4 were expected"),
        (ONE, -1, "negative"),
        (ONE + b"\0", 3, "1 trailing bytes"),
        (ONE[:-1], 3, "truncated in the array container"),
        (b"\0" * 4, 0, "truncated in the bitmap count"),
        (struct.pack("<Q", 2**63), 0, "truncated in the bitmap key"),
        (vector((1, bitmap((0, array([1]))))), 1, r"position >= 2\^32"),
        (vector((0x80000000, bitmap((0, array([1]))))), 1, "bitmap key is negative"),
        (
            vector((0, bitmap((0, array([1])))), (0, bitmap((0, array([1]))))),
            2,
            "bitmap keys are not",
        ),
        (vector((0, struct.pack("<II", 12345, 0))), 0, "portable format"),
        (vector((0, struct.pack("<II", 12346, 65537))), 0, "the most is 65536"),
        (vector((0, bitmap((1, array([1])), (1, array([2]))))), 2, "container keys are not"),
        (vector((0, bitmap((0, array([2, 1]))))), 2, "array container values"),
        (vector((0, bitmap((0, array([1, 1]))))), 2, "array container values"),
        (vector((0, bitmap((0, bitset(BIG, declared=5000))))), 5000, "bitset container holds"),
        (vector((0, bitmap((0, runs([(5, 3), (7, 2)]))))), 5, "runs overlap"),
        (vector((0, bitmap((0, runs([(9, 1), (2, 1)]))))), 2, "runs overlap"),
        (vector((0, bitmap((0, runs([(65535, 2)]))))), 2, "past its container"),
        (
            vector((0, bitmap((0, runs([(1, 5)], declared=3))))),
            3,
            "more positions than it declares",
        ),
        (
            vector((0, bitmap((0, runs([(1, 2)], declared=3))))),
            3,
            "holds 2 positions but declares 3",
        ),
    ],
)
def test_malformed_vectors(vec, cardinality, reason):
    with pytest.raises(RuntimeError, match=reason):
        read(vec, cardinality)


def test_malformed_envelopes():
    good = blob(ONE)
    flipped = bytearray(good)
    flipped[-5] ^= 1
    body = b"\0\0\0\0" + ONE
    for data, reason in [
        (b"", "too short"),
        (good[:11], "too short"),
        (good[:-1], "declares"),
        (good + b"\0", "declares"),
        (bytes(flipped), "CRC-32 mismatch"),
        (struct.pack(">I", len(body)) + body + struct.pack(">I", zlib.crc32(body)), "bad magic"),
    ]:
        with pytest.raises(RuntimeError, match=reason):
            puffin.read_deletion_vector(data, 3)


def test_damaged_vectors_never_return_wrong_shapes():
    """Damage under a valid CRC: it either raises or still yields what was asked for."""
    rng = random.Random(7)
    base = vector(
        (
            0,
            bitmap(
                (0, array([1, 9, 300])),
                (1, bitset(BIG)),
                (2, runs([(4, 9), (99, 1000)])),
                (3, array([5])),
            ),
        )
    )
    cardinality = 3 + len(BIG) + 1009 + 1
    for _ in range(4000):
        damaged = bytearray(base)
        for _ in range(rng.randint(1, 3)):
            # mostly the headers, where the lengths live
            damaged[rng.randrange(64 if rng.random() < 0.7 else len(damaged))] = rng.randrange(256)
        if rng.random() < 0.3:
            del damaged[rng.randrange(len(damaged)) :]
        try:
            out = list(puffin.read_deletion_vector(blob(bytes(damaged)), cardinality))
        except RuntimeError:
            continue
        assert len(out) == cardinality
        assert all(a < b for a, b in zip(out, out[1:]))


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-q"])
