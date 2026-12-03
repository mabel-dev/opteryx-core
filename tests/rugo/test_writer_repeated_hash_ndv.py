"""
The writer's per-chunk NDV sketch (draken/core/kmv_sketch.h ``add_many``)
drops repeated hashes through a direct-mapped cache before keeping them. A
chunk with fewer distinct values than the sketch holds is checked by the writer
itself (sketch size must equal the exact distinct count, else it raises), so
writing these columns and reading back each chunk's distinct_count proves the
filter loses no distinct value: below, at and above the sketch's K=1024.
"""

import os
import random
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import rugo.rugo_native as _native
from draken.draken_native import DrakenType
from draken.interop.vector_sequence import vector_from_sequence
from draken.morsels.morsel import Morsel
from rugo.parquet import write_parquet

ROWS = 60_000
ROWS_PER_GROUP = 20_000
CARDINALITIES = (1, 200, 1023, 1024, 5000)


def test_chunk_distinct_counts_are_exact_for_repeated_values():
    rng = random.Random(3)
    columns = {f"i{c}": [rng.randrange(c) for _ in range(ROWS)] for c in CARDINALITIES}
    columns.update({f"s{c}": [f"value-{v}" for v in columns[f"i{c}"]] for c in CARDINALITIES})
    morsel = Morsel.from_vectors(
        list(columns),
        [
            vector_from_sequence(values, DrakenType.INT64 if name[0] == "i" else DrakenType.VARCHAR)
            for name, values in columns.items()
        ],
    )
    groups = _native.read_rowgroup_stats(write_parquet(morsel, max_rows_per_row_group=ROWS_PER_GROUP))
    assert len(groups) == ROWS // ROWS_PER_GROUP
    for g, group in enumerate(groups):
        for column in group["columns"]:
            chunk = columns[column["name"]][g * ROWS_PER_GROUP : (g + 1) * ROWS_PER_GROUP]
            assert column["distinct_count"] == len(set(chunk)), (g, column["name"])


if __name__ == "__main__":  # pragma: no cover
    import pytest

    pytest.main([__file__, "-v"])
