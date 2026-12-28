# libzstd's decoder: not used by native builds

Native extensions decode zstd with `third_party/mabel/zstd`. This folder stays for:

- rugo's WebAssembly build (`rugo/wasm/build.sh`), which is 32-bit; ours is 64-bit only
- the tests and fuzzing of our decoder, which compare it with this one

`tests/rugo/test_no_libzstd_decoder.py` fails if a native extension links it.
Ruled 2026-12-26: `docs/NATIVE_ZSTD_DESIGN.md`, D5.
