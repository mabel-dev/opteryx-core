"""JSONL: a projected read answers the same wherever the wanted key sits in the record.

A projected read indexes each line in steps and stops once its columns are found. The
first step's size follows what earlier lines needed, so these lines vary in length, put
the wanted key last, first, or leave it out, and the answer must not depend on any of it.
"""

import json
import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

from rugo import jsonl

ROWS = []
for i in range(600):
    row = {"a": i, "pad": "x" * ((i * 37) % 500)}
    if i % 7 != 3:  # some lines lack the late key
        row["z"] = f"v{i}"
    if i % 11 == 5:  # some carry it first
        row = {"z": row.pop("z", None) or f"v{i}", **row}
    ROWS.append(row)
DATA = "".join(json.dumps(r, separators=(",", ":")) + "\n" for r in ROWS).encode()


def _text(value):
    return value.decode() if type(value) is bytes else value


@pytest.mark.parametrize("columns", [["z"], ["a"], ["a", "z"], ["z", "a"]])
def test_projected_read_matches_the_records(columns):
    got = {c: [] for c in columns}
    for m in jsonl.read_jsonl(DATA, columns=columns):
        for c in columns:
            got[c].extend(_text(v) for v in m.column(c.encode()).to_pylist())
    for c in columns:
        assert got[c] == [r.get(c) for r in ROWS]
