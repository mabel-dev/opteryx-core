"""Seed corpus for tests/fuzzing/native/fuzz_zstd.cpp (dev tooling, never imported).

Writes the frames libzstd (the standard library's) and a few hand-written bytes can make.
The other seeds in that directory are kept as files: asm_* came from the frame assembler in
third_party/mabel/zstd/mabel_zstd_test.cpp, which makes the modes libzstd's compressor can't be
told to emit, and rare_* are real frames using the "last offset minus one" repeat code.

    python dev/generate_zstd_fuzz_corpus.py    # Python 3.14 or later
"""

import random
import struct
from compression import zstd
from pathlib import Path

OUT = Path(__file__).resolve().parent.parent / "tests" / "fuzzing" / "native" / "corpus" / "zstd"

P = zstd.CompressionParameter
MAGIC = struct.pack("<I", 0xFD2FB528)


def text(n, seed):
    rng = random.Random(seed)
    words = [b"select ", b"from ", b"planet", b"opteryx ", b"2024-01-01,", b"null,", b"\n"]
    out = bytearray()
    while len(out) < n:
        out += rng.choice(words)
        if rng.randrange(5) == 0:
            out += bytes([48 + rng.randrange(10)])
    return bytes(out[:n])


def one_shot(data, **options):
    return zstd.compress(data, options={getattr(P, k): v for k, v in options.items()})


def blocks(parts, **options):
    """A frame of unknown size with a block boundary after each part."""
    c = zstd.ZstdCompressor(options={getattr(P, k): v for k, v in options.items()})
    out = b"".join(c.compress(part, c.FLUSH_BLOCK) for part in parts)
    return out + c.flush()


def block(kind, size, last=True):
    return struct.pack("<I", size << 3 | kind << 1 | last)[:3]


def skippable(data, variant=0):
    return struct.pack("<II", 0x184D2A50 + variant, len(data)) + data


def main():
    rng = random.Random(1)
    noise = rng.randbytes(3000)
    checked = one_shot(text(2000, 2), checksum_flag=1)
    plain = one_shot(text(600, 3))
    kb = MAGIC + b"\x00\x00"  # unknown size, 1 KB window
    seeds = {
        "empty": one_shot(b""),
        "text_fast": one_shot(text(4000, 4), compression_level=-5),
        "text_default": one_shot(text(4000, 5)),
        "text_19": one_shot(text(20000, 6), compression_level=19),
        "noise": one_shot(noise),
        "one_byte_run": one_shot(b"a" * 300000),
        "checksum": checked,
        "bad_checksum": checked[:-1] + bytes([checked[-1] ^ 1]),
        "truncated": checked[: len(checked) // 2],
        "unknown_size_blocks": blocks([text(3000, 7), text(3000, 8), text(3000, 7)], checksum_flag=1),
        "windowed_blocks": blocks([text(1000, 9 + i) for i in range(12)], window_log=10),
        "several_blocks": one_shot(text(300000, 30), compression_level=1),
        "multi_frame": plain + checked + one_shot(b""),
        "skippable": skippable(b"abc") + plain + skippable(b"", 15),
        "raw_and_rle_blocks": MAGIC + b"\x20\x15" + block(0, 5, False) + b"hello" + block(1, 16) + b"z",
        # ours refuses, libzstd accepts: blocks over the window
        "raw_block_over_window": kb + block(0, 1025) + noise[:1025],
        "rle_block_over_window": kb + block(1, 1025) + b"a",
        # StreamReader refuses, decompress accepts: a 256 MB window
        "window_256mb": MAGIC + b"\x00\x90" + block(0, 5) + b"hello",
    }
    OUT.mkdir(parents=True, exist_ok=True)
    for name, data in seeds.items():
        (OUT / f"{name}.zst").write_bytes(data)


if __name__ == "__main__":
    main()
