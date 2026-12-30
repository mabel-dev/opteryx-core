# Writes testdata/orc_tests/wasm_types.<compression>.orc: every column kind the ORC
# reader decodes (narrow/wide ints, floats, bool, string, binary, date, timestamp,
# decimal p<=18 and p>18, LIST of a scalar and of lists, STRUCT and MAP as JSON text),
# with nulls, once per supported compression (uncompressed: over 5 stripes).
# Read by rugo/wasm/test_footer.mjs (CI) and rugo/wasm/crosscheck_values.py.
# Usage: python dev/generate_wasm_orc_fixture.py
import datetime
import decimal
import os

import pyarrow as pa
import pyarrow.orc as orc

OUT = os.path.join(os.path.dirname(__file__), "..", "testdata", "orc_tests")
N = 5000


def maybe(i, v, every=7):
    return None if i % every == 3 else v


rows = range(N)
table = pa.table(
    {
        "id": pa.array(rows, pa.int64()),
        "i8": pa.array([maybe(i, (i % 256) - 128) for i in rows], pa.int8()),
        "i16": pa.array([maybe(i, i - 2500) for i in rows], pa.int16()),
        "i32": pa.array([maybe(i, i * 100_003 - 2**30) for i in rows], pa.int32()),
        "i64": pa.array([maybe(i, i * 10**15 - 2**62) for i in rows], pa.int64()),
        "f32": pa.array([maybe(i, i / 8) for i in rows], pa.float32()),
        "f64": pa.array([maybe(i, i * 1.000001) for i in rows], pa.float64()),
        "flag": pa.array([maybe(i, i % 3 == 0) for i in rows], pa.bool_()),
        "name": pa.array([maybe(i, f"name-{i % 97}" + ("-long-tail-text" if i % 5 == 0 else "")) for i in rows], pa.string()),
        "blob": pa.array([maybe(i, bytes([i % 256, 255 - i % 256])) for i in rows], pa.binary()),
        "day": pa.array([maybe(i, datetime.date(1970, 1, 1) + datetime.timedelta(days=i * 3 - 4000)) for i in rows], pa.date32()),
        "ts": pa.array([maybe(i, datetime.datetime(2001, 2, 3) + datetime.timedelta(seconds=i * 7919, microseconds=i)) for i in rows],
                       pa.timestamp("us")),
        "dec": pa.array([maybe(i, decimal.Decimal(i * 37 - 90000).scaleb(-2)) for i in rows], pa.decimal128(12, 2)),
        "dec38": pa.array([maybe(i, decimal.Decimal(i * 10**25 + 7).scaleb(-5)) for i in rows], pa.decimal128(38, 5)),
        "ints": pa.array([maybe(i, [i, i + 1] if i % 4 else [], 11) for i in rows], pa.list_(pa.int32())),
        "tags": pa.array([maybe(i, [[f"t{i % 3}"], []] if i % 2 else [[]], 13) for i in rows], pa.list_(pa.list_(pa.string()))),
        "pt": pa.array([maybe(i, {"x": i, "y": f"y{i % 4}"}) for i in rows], pa.struct([("x", pa.int32()), ("y", pa.string())])),
        "kv": pa.array([maybe(i, [("a", i), ("b", -i)]) for i in rows], pa.map_(pa.string(), pa.int64())),
    }
)
os.makedirs(OUT, exist_ok=True)
for compression in ["uncompressed", "zlib", "snappy", "lz4", "zstd"]:
    path = os.path.join(OUT, f"wasm_types.{compression}.orc")
    # The writer checks the stripe size per 1,000-row batch, so the uncompressed file has
    # one stripe per 1,000 rows; a compressed one counts its 64 KB compression blocks and
    # stays one stripe at this size. Multi-stripe and codec coverage come from different files.
    with orc.ORCWriter(path, compression=compression, stripe_size=4096, batch_size=1000,
                       row_index_stride=1000) as w:
        w.write(table)  # whole: pyarrow's ORC writer mis-writes a sliced STRUCT's children
    print(path, os.path.getsize(path), "bytes")
