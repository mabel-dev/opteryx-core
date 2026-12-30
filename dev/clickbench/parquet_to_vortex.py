"""
Convert a parquet hits split into Vortex files for `make clickbench-vortex`.

    python dev/clickbench/parquet_to_vortex.py <parquet_dir> <out_dir>

Reads with rugo and writes with vortex-data (the reference Rust writer, pinned in
tests/requirements.txt) at its DEFAULT settings and edition - the files ClickBench's
DataFusion / DuckDB / ClickHouse Vortex entries read, not our own idea of Vortex. vortex-data and
pyarrow are development tools here: this script is under dev/, never imported by the engine.
One Vortex file per source file, <out_dir>/hits_<file>.vortex, as ClickBench's partitioned
Vortex entries do; the writer chunks and zones each file itself.

Writer settings are the stamp `make clickbench-vortex` gates on (vortex-data version, default
strategy); change either and bump it.

Types are the source's: INT16 / UINT16 / INT32 / INT64 / FLOAT64 as themselves, DATE32 -> date,
TIMESTAMP64 -> timestamp (microseconds, UTC), VARBINARY -> binary, VARCHAR -> utf8. Any other type
is refused, naming the column. hits has no NULLs.

Written into <out_dir>.partial and renamed only when every source row is accounted for (and read
back by row count), so an interrupted run never leaves a short tree that looks complete.
"""

import os
import shutil
import sys
from concurrent.futures import ProcessPoolExecutor

import pyarrow as pa
import vortex as vx

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../.."))

ARROW_TYPES = {
    "INT16": pa.int16(),
    "UINT16": pa.uint16(),
    "INT32": pa.int32(),
    "INT64": pa.int64(),
    "FLOAT64": pa.float64(),
    "DATE32": pa.date32(),
    "TIMESTAMP64": pa.timestamp("us", tz="UTC"),
    "VARBINARY": pa.binary(),
    "VARCHAR": pa.string(),
}


def arrow_schema(names, types):
    fields = []
    for name, draken_type in zip(names, types):
        if draken_type.name not in ARROW_TYPES:
            raise ValueError(f"column {name!r}: {draken_type.name} has no Vortex mapping here")
        fields.append(pa.field(name, ARROW_TYPES[draken_type.name], nullable=True))
    return pa.schema(fields)


def convert(job):
    """One source file -> one Vortex file. Returns (source, rows read, rows in the written file)."""
    from rugo import parquet

    file_index, source, out_dir = job
    path = os.path.join(out_dir, f"hits_{file_index:03d}.vortex")
    rows_read = 0
    with parquet.read_parquet(source) as reader:
        morsels = iter(reader)
        first = next(morsels)
        names = [n.decode() if type(n) is bytes else n for n in first.column_names]
        schema = arrow_schema(names, first.column_types)

        def batches():
            nonlocal rows_read
            for morsel in _with_first(first, morsels):
                batch = pa.record_batch(
                    [morsel.column(name).to_arrow().cast(schema.field(name).type) for name in names], schema=schema
                )
                rows_read += batch.num_rows
                yield batch

        vx.io.write(pa.RecordBatchReader.from_batches(schema, batches()), path)
    rows_written = len(vx.open(path).scan().read_all())
    return source, rows_read, rows_written


def _with_first(first, rest):
    yield first
    yield from rest


def main():
    if len(sys.argv) != 3:
        print(__doc__, file=sys.stderr)
        sys.exit(2)
    source_dir, out_dir = sys.argv[1:3]
    if os.path.exists(out_dir):
        sys.exit(f"{out_dir} already exists - remove it first")
    sources = sorted(
        os.path.join(source_dir, name) for name in os.listdir(source_dir) if name.endswith(".parquet")
    )
    if not sources:
        sys.exit(f"no parquet files in {source_dir}")

    partial = out_dir + ".partial"
    shutil.rmtree(partial, ignore_errors=True)
    os.makedirs(partial)

    jobs = [(index, source, partial) for index, source in enumerate(sources)]
    total = 0
    with ProcessPoolExecutor(max_workers=min(len(jobs), os.cpu_count() or 1)) as pool:
        for source, rows_read, rows_written in pool.map(convert, jobs):
            print(f"{os.path.basename(source)}: {rows_written:,} rows", flush=True)
            if rows_read != rows_written or rows_read == 0:
                sys.exit(f"{source}: read {rows_read} rows, the written file holds {rows_written}")
            total += rows_written

    os.rename(partial, out_dir)
    files = len(os.listdir(out_dir))
    size = sum(os.path.getsize(os.path.join(out_dir, f)) for f in os.listdir(out_dir))
    print(f"{total:,} rows -> {files} files, {size / 2**30:.2f} GiB in {out_dir} (vortex-data {vx.__version__}, default writer)")


if __name__ == "__main__":
    main()
