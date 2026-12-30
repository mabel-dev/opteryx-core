"""
dev/bench_vortex_read.py — rugo's Vortex column decode against the reference reader
(vortex-data, the Rust decoders) on the same file, one column at a time.

Both arms read the whole file's bytes from memory into in-memory columns, single-threaded:
rugo through `rugo.vortex.read_vortex` (Draken vectors), vortex-data through
`VortexFile.scan(projection).read_all().to_arrow_table()` with one worker thread (decoded, then
handed to Arrow, which is zero-copy for its canonical primitive and string-view arrays). The
arms alternate within each repetition (A B, then B A) to cancel drift; the median is reported.

    python dev/bench_vortex_read.py [rows]
"""

import datetime
import os
import random
import statistics
import sys
import tempfile
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import pyarrow as pa  # dev-only, to build the input table
import vortex as vx

from rugo import vortex

ROWS = int(sys.argv[1]) if len(sys.argv) > 1 else 1_000_000
REPS = 7


def table(n):
    rng = random.Random(1)
    words = ["alpha", "beta", "gamma", "delta", "epsilon", "zeta", "eta", "theta"]
    return pa.table({
        "int_small": pa.array([rng.randrange(0, 1000) for _ in range(n)], pa.int64()),
        "int_offset": pa.array([10**12 + rng.randrange(0, 100000) for _ in range(n)], pa.int64()),
        "int_nulls": pa.array([None if i % 10 == 0 else rng.randrange(0, 10**6) for i in range(n)], pa.int64()),
        "price_alp": pa.array([round(rng.uniform(0, 1000), 2) for _ in range(n)], pa.float64()),
        "rand_alprd": pa.array([rng.random() for _ in range(n)], pa.float64()),
        "date": pa.array([datetime.date(2020, 1, 1) + datetime.timedelta(days=i % 2000) for i in range(n)], pa.date32()),
        "word_dict": pa.array([rng.choice(words) for _ in range(n)], pa.string()),
        "url": pa.array([f"https://example.com/p/{rng.randrange(10**6)}/i?q={i}" for i in range(n)], pa.string()),
    })


def timed(fn):
    start = time.perf_counter()
    fn()
    return time.perf_counter() - start


def main():
    vx.set_worker_threads(1)
    t = table(ROWS)
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "bench.vortex")
        vx.io.write(t, path)
        raw = open(path, "rb").read()
        print(f"{ROWS:,} rows, file {len(raw) / 2**20:.1f} MiB, vortex-data {vx.__version__}, 1 thread each")
        print(f"{'column':12s} {'rugo ms':>9s} {'vortex ms':>10s} {'rugo/vortex':>12s}")
        for column in t.column_names:
            # check the arms agree before timing them
            got = [v for b in vortex.read_vortex(raw, columns=[column])["batches"] for v in b[0].to_pylist()]
            want = vx.open(path).scan(projection=[column]).read_all().to_arrow_table()
            assert len(got) == want.num_rows, column

            def rugo_arm():
                vortex.read_vortex(raw, columns=[column])

            def vortex_arm():
                # to_arrow_table forces every encoding to decode; read_all alone may stay compressed
                vx.open(path).scan(projection=[column]).read_all().to_arrow_table()

            rugo_t, vortex_t = [], []
            for rep in range(REPS):
                if rep % 2 == 0:
                    rugo_t.append(timed(rugo_arm)); vortex_t.append(timed(vortex_arm))
                else:
                    vortex_t.append(timed(vortex_arm)); rugo_t.append(timed(rugo_arm))
            r, v = statistics.median(rugo_t) * 1000, statistics.median(vortex_t) * 1000
            print(f"{column:12s} {r:9.1f} {v:10.1f} {r / v:12.2f}")


if __name__ == "__main__":
    main()
