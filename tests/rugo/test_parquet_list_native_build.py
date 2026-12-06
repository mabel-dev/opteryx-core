"""LIST columns read by rugo are built natively (column_materialize.cpp's
materialize_array over list_levels.hpp's walk). Each shape here is written by
pyarrow (test oracle only) and must read back with the same values and the
declared element type, through both the serial and the parallel read paths.
"""

import io
import math
import random
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

import pyarrow as pa  # test oracle only
import pyarrow.parquet as pq  # test oracle only
import pytest

import rugo.parquet as rp
import rugo.rugo_native as rn

_R = random.Random(5)


def _rows(gen, n=400, p_null=0.1, p_empty=0.1, p_elem_null=0.15, max_len=5):
    out = []
    for _ in range(n):
        x = _R.random()
        if x < p_null:
            out.append(None)
        elif x < p_null + p_empty:
            out.append([])
        else:
            out.append([None if _R.random() < p_elem_null else gen() for _ in range(_R.randint(1, max_len))])
    return out


def _canon(v):
    if isinstance(v, float) and math.isnan(v):
        return "nan"
    if isinstance(v, list):
        return [_canon(x) for x in v]
    return v


_CASES = {
    "int8": (pa.list_(pa.int8()), _rows(lambda: _R.randint(-128, 127)), "INT8"),
    "uint16": (pa.list_(pa.uint16()), _rows(lambda: _R.randint(0, 65535)), "UINT16"),
    "uint64": (pa.list_(pa.uint64()), _rows(lambda: _R.randint(0, 2**64 - 1)), "UINT64"),
    "float32": (pa.list_(pa.float32()), _rows(lambda: _R.choice([1.5, -2.25, float("nan"), 0.0])), "FLOAT32"),
    "bool": (pa.list_(pa.bool_()), _rows(lambda: _R.random() < 0.5), "BOOL"),
    "string": (pa.list_(pa.string()), _rows(lambda: _R.choice(["", "a", "x" * 40])), "VARCHAR"),
    "binary": (pa.list_(pa.binary()), _rows(lambda: bytes([_R.randint(0, 255)] * _R.randint(0, 20))), "VARBINARY"),
    "required_elem": (pa.list_(pa.field("item", pa.int64(), nullable=False)),
                      _rows(lambda: _R.randint(-9, 9), p_elem_null=0), "INT64"),
    "nested3": (pa.list_(pa.list_(pa.list_(pa.int32()))),
                _rows(lambda: [[_R.randint(0, 9) for _ in range(_R.randint(0, 2))] if _R.random() > 0.2 else None
                               for _ in range(_R.randint(0, 2))]), "INT32"),
}


@pytest.mark.parametrize("dictionary", [False, True])
@pytest.mark.parametrize("name", sorted(_CASES))
def test_list_reads_back_like_pyarrow(name, dictionary):
    typ, data, leaf = _CASES[name]
    buf = io.BytesIO()
    pq.write_table(pa.table({"v": pa.array(data, type=typ)}), buf,
                   use_dictionary=dictionary, data_page_size=1024)
    raw = buf.getvalue()
    for morsels in (rp.read_parquet(raw), rn.stream_parquet(raw, threads=2)):
        got, kinds = [], set()
        for m in morsels:
            col = m.column(b"v")
            got.extend(col.to_pylist())
            while "ARRAY" in str(col.type):
                col = col.array_child
            kinds.add(str(col.type).rsplit(".", 1)[-1])
        assert _canon(got) == _canon(data)
        assert kinds == {leaf}
