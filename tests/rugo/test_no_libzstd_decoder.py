"""
Native extensions decode zstd with third_party/mabel/zstd. libzstd's own decoder is linked
only into rugo's WebAssembly build (docs/NATIVE_ZSTD_DESIGN.md, D5), so no built extension
may define it or refer to it.

The names are looked for in the file's bytes: a symbol table holds them as text on every
platform, whether the symbol is defined, undefined or, once mangled, a C++ one.
"""

from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
DECODER_NAMES = (b"ZSTD_decompress", b"ZSTD_createDCtx", b"HUF_decompress")
EXTENSIONS = sorted(
    path for package in ("draken", "opteryx", "rugo", "skene", "tyran") for path in (REPO_ROOT / package).rglob("*.so")
)


def decoder_names_in(path):
    data = path.read_bytes()
    return [name.decode() for name in DECODER_NAMES if name in data]


def test_the_extensions_that_use_zstd_are_checked():
    # They link libzstd's compressor, so this also shows that its names are visible in the file.
    compressors = {path.name.split(".")[0] for path in EXTENSIONS if b"ZSTD_compressBound" in path.read_bytes()}
    assert compressors >= {"rugo_native", "skene_native", "_operators", "native_manifest"}


@pytest.mark.parametrize("path", EXTENSIONS, ids=lambda path: str(path.relative_to(REPO_ROOT)))
def test_extension_holds_no_libzstd_decoder(path):
    assert decoder_names_in(path) == []


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
