"""Writes the subject files dev/tyran_bench/tyran_vs_re2 reads.

    python dev/tyran_bench/dump_subjects.py [--rows 1000000] [--out scratch/tyran_bench]

urls.bin  - the first --rows ClickBench URLs (short rows, as SQL sees them).
long.bin  - the same URLs joined by newlines into 64 KiB rows (long subjects).
md.bin    - markdown, one file per row: docs/*.md (what re_vs_tyran.py's tarchia cases read).

Format: u32 row count, then per row u32 length + bytes (little endian).
"""

import argparse
import os
import struct
import sys
from pathlib import Path

sys.path.insert(1, os.path.join(sys.path[0], "..", ".."))

import rugo.parquet as rp  # noqa: E402

SOURCE = "scratch/hits_rugo_262k/part-000.parquet"
LONG_ROW = 64 * 1024
DOCS = Path(__file__).resolve().parents[2] / "docs"


def write(path, rows):
    with open(path, "wb") as f:
        f.write(struct.pack("<I", len(rows)))
        for row in rows:
            f.write(struct.pack("<I", len(row)))
            f.write(row)
    print(f"{path}: {len(rows)} rows, {sum(map(len, rows))} bytes")


def markdown():
    paths = sorted(DOCS.glob("*.md"))
    if not paths:
        raise SystemExit(f"no markdown under {DOCS}")
    return [path.read_bytes() for path in paths]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=1_000_000)
    parser.add_argument("--out", default="scratch/tyran_bench")
    args = parser.parse_args()

    urls = []
    for morsel in rp.read_parquet(SOURCE, columns=["URL"]):
        for value in morsel.column("URL").to_pylist():
            urls.append(value if isinstance(value, bytes) else value.encode())
        if len(urls) >= args.rows:
            break
    if len(urls) < args.rows:
        raise SystemExit(f"{SOURCE} holds {len(urls)} rows, fewer than --rows {args.rows}")
    urls = urls[: args.rows]

    long_rows, current = [], bytearray()
    for url in urls:
        current += url + b"\n"
        if len(current) >= LONG_ROW:
            long_rows.append(bytes(current))
            current = bytearray()

    os.makedirs(args.out, exist_ok=True)
    write(os.path.join(args.out, "urls.bin"), urls)
    write(os.path.join(args.out, "long.bin"), long_rows)
    write(os.path.join(args.out, "md.bin"), markdown())


if __name__ == "__main__":
    main()
