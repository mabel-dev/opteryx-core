#!/usr/bin/env python3
"""
Verify every built macOS library has an 8-byte aligned string table.

macOS 27 refuses to load a library that does not ("mis-aligned LINKEDIT string pool").

Usage: python dev/check_macho_alignment.py DIR [DIR ...]
Exit code 0 = all aligned (or not macOS), 1 = misaligned libraries, or none found
"""

import struct
import sys
from pathlib import Path

MH_MAGIC_64 = 0xFEEDFACF
MACH_HEADER_64_SIZE = 32
LC_SYMTAB = 0x2


def string_table_offset(library: bytes) -> int:
    """The file offset of a thin 64-bit Mach-O library's string table."""
    if struct.unpack_from("<I", library)[0] != MH_MAGIC_64:
        raise ValueError("not a thin 64-bit Mach-O file")
    (command_count,) = struct.unpack_from("<I", library, 16)
    position = MACH_HEADER_64_SIZE
    for _ in range(command_count):
        command, size = struct.unpack_from("<II", library, position)
        if command == LC_SYMTAB:
            return struct.unpack_from("<I", library, position + 16)[0]
        position += size
    raise ValueError("no LC_SYMTAB load command")


def main(roots) -> int:
    libraries = [
        path for root in roots for suffix in ("so", "dylib") for path in Path(root).rglob(f"*.{suffix}")
    ]
    if not libraries:
        print(f"No libraries found under {' '.join(roots)}")
        return 1
    failed = 0
    for path in sorted(libraries):
        try:
            offset = string_table_offset(path.read_bytes())
        except ValueError as error:
            print(f"{path}: {error}")
            failed += 1
            continue
        if offset % 8:
            print(f"{path}: string table at {offset:#x} is not 8-byte aligned; macOS 27 will not load it")
            failed += 1
    print(f"{len(libraries) - failed} of {len(libraries)} macOS libraries aligned")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]) if sys.platform == "darwin" else 0)
