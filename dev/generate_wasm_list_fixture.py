# Writes testdata/parquet_tests/wasm_lists.parquet: LIST columns in the shapes the
# list builder (rugo/wasm/list_wire.hpp serialize_list_column) distinguishes — null list,
# empty list, null element, REQUIRED element, nesting depth 2 and 3, every leaf type,
# dictionary and plain encodings, and small pages so lists straddle page boundaries.
# Read by rugo/wasm/test_footer.mjs (CI) and rugo/wasm/crosscheck_values.py.
# Usage: python dev/generate_wasm_list_fixture.py
import os

import pyarrow as pa
import pyarrow.parquet as pq

OUT = os.path.join(os.path.dirname(__file__), "..", "testdata", "parquet_tests", "wasm_lists.parquet")
N = 3000


def cycle(i, *shapes):
    return shapes[i % len(shapes)]


rows = range(N)
table = pa.table(
    {
        "id": pa.array(rows, pa.int32()),
        "ints": pa.array([cycle(i, [i, None, -i], None, [], [i]) for i in rows], pa.list_(pa.int32())),
        "i8": pa.array([cycle(i, [-128, 127, None], [], None) for i in rows], pa.list_(pa.int8())),
        "u16": pa.array([cycle(i, [65535, 0], None, [i % 65536]) for i in rows], pa.list_(pa.uint16())),
        "u64": pa.array([cycle(i, [2**64 - 1, i], [], None) for i in rows], pa.list_(pa.uint64())),
        "i64": pa.array([cycle(i, [-(2**63), i * 10**12], [None], None) for i in rows], pa.list_(pa.int64())),
        "f64": pa.array([cycle(i, [1.5, None, float(i)], [], None) for i in rows], pa.list_(pa.float64())),
        "f32": pa.array([cycle(i, [0.25, float(i)], None) for i in rows], pa.list_(pa.float32())),
        "bools": pa.array([cycle(i, [True, None, False], [], None, [False]) for i in rows], pa.list_(pa.bool_())),
        "tags": pa.array([cycle(i, ["a", None, f"t{i % 7}"], [], None, ["a long tag value over twelve"]) for i in rows],
                         pa.list_(pa.string())),
        "tags_req": pa.array([cycle(i, ["x", f"y{i % 5}"], [], None) for i in rows],
                             pa.list_(pa.field("item", pa.string(), nullable=False))),
        "blobs": pa.array([cycle(i, [b"\x00\xff", None], None, []) for i in rows], pa.list_(pa.binary())),
        "nested": pa.array([cycle(i, [[i, None], None, []], None, [], [[1], [2, 3]]) for i in rows],
                           pa.list_(pa.list_(pa.int64()))),
        "deep": pa.array([cycle(i, [[["p", None]], [None, []]], None, [[[]]]) for i in rows],
                         pa.list_(pa.list_(pa.list_(pa.string())))),
    }
)
pq.write_table(
    table, OUT, row_group_size=1000, data_page_size=512, compression="zstd",
    use_dictionary=["ints", "tags", "tags_req", "nested", "deep", "i64"],
)
print(OUT, os.path.getsize(OUT), "bytes")
