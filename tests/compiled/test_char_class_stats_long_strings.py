"""
``char_class_stats`` counts bytes four at a time into interleaved per-byte
tables and folds them into the 8 classes once per vector
(draken/ops/column_profile.h). The single-byte parity tests only reach the
1-3 byte tail; this checks every length class (0, tails, 4-byte blocks) with
nulls and every byte value against a plain per-byte count.
"""

import os
import random
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

from draken.interop.vector_sequence import vector_from_sequence

import opteryx.planner.optimizer  # noqa: F401  (resolves the compiled planner import cycle)
from opteryx.compiled.planner.statistics import BYTE_CLASS


def test_counts_match_a_per_byte_count_at_every_length():
    rng = random.Random(11)
    values = []
    for i in range(4000):
        if i % 13 == 0:
            values.append(None)
            continue
        values.append(bytes(rng.randrange(256) for _ in range(rng.randrange(40))))
    counts, total_bytes, length_range = vector_from_sequence(values, dtype="VARBINARY").char_class_stats()

    present = [v for v in values if v is not None]
    expected = [0] * 8
    for value in present:
        for byte in value:
            expected[BYTE_CLASS[byte]] += 1
    assert counts == expected
    assert total_bytes == sum(len(v) for v in present)
    assert length_range == (min(map(len, present)), max(map(len, present)))


if __name__ == "__main__":  # pragma: no cover
    import pytest

    pytest.main([__file__, "-v"])
