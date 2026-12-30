"""dev/check_macho_alignment.py: a misaligned, unreadable or missing library fails the check."""

import os
import struct
import sys

import pytest

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "..", "..", "..", "dev"))

import check_macho_alignment


def _library(string_table_offset):
    header = struct.pack("<8I", 0xFEEDFACF, 0, 0, 6, 2, 0, 0, 0)
    uuid = struct.pack("<II16x", 0x1B, 24)
    return header + uuid + struct.pack("<6I", 0x2, 24, 0, 0, string_table_offset, 0)


@pytest.mark.parametrize(
    "content, result",
    [(_library(0x82CFE8), 0), (_library(0x82CFE4), 1), (b"\x7fELF" + bytes(60), 1), (None, 1)],
)
def test_result(tmp_path, content, result):
    if content is not None:
        (tmp_path / "lib.so").write_bytes(content)
    assert check_macho_alignment.main([str(tmp_path)]) == result
