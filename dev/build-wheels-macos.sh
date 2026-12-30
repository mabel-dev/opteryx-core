#!/bin/bash
# Build a macOS wheel for the `opteryx_core` distribution.
#
# Runs natively on a macOS runner (no docker, arm64 only — see release.yaml).
# The interpreter is whatever `python` resolves to (set up by actions/setup-python).
# Unlike rugo, opteryx_core needs Rust (opteryx.compute) and libcurl (http_client).
# On darwin setup.py ALWAYS builds the vendored static libcurl with select()
# unbounded (see setup.py _DARWIN_CURL_FD_SETSIZE): every darwin libcurl —
# Apple's and Homebrew's — is select()-only and fails connections on fd >= 1024.
# It needs OpenSSL and nghttp2 via pkg-config: setup.py configures curl
# --with-nghttp2 and fails the build if what was built lacks HTTP/2, and
# --without-nghttp3 (no QUIC backend, so HTTP/3 was never usable). delocate
# bundles libnghttp2 with the OpenSSL dylibs.
set -ex

# repo root = parent of this script's dir (dev/). setup.py self-roots here.
cd "$(dirname "$0")/.."

brew install curl pkg-config openssl libnghttp2

# Install Rust (pinned to match the Linux release build for consistency).
curl https://sh.rustup.rs -sSf | sh -s -- --default-toolchain 1.83.0 -y
export PATH="$HOME/.cargo/bin:$PATH"

python -m pip install -U setuptools wheel cython setuptools-rust delocate

# Confirm the ABI we were handed (must be GIL-enabled — no free-threaded macOS build).
abiflags="$(python -c 'import sys; print(sys.abiflags)')"
echo "macOS build interpreter abiflags='${abiflags}', version=$(python -c 'import sys;print(sys.version)')"
if [[ "$abiflags" == *t* ]]; then
  echo "ABI MISMATCH: macOS release build must be the GIL interpreter, got free-threaded (abiflags='${abiflags}')"
  exit 1
fi

# Force a NATIVE arm64 build. A universal2 CPython otherwise makes setuptools emit
# `-arch arm64 -arch x86_64`, but draken/rugo/opteryx carry arch-specific SIMD
# (NEON on arm) and no x86_64 objects on an arm host, so the x86_64 slice fails to
# link. ARCHFLAGS pins the compile/link to arm64; _PYTHON_HOST_PLATFORM pins the
# wheel tag to macosx_*_arm64 (not universal2) so the tag matches the binary.
export ARCHFLAGS="-arch arm64"
# The fallback floor is 15.0, matching release.yaml: this wheel links OpenSSL
# directly (the native Postgres client) and delocate bundles Homebrew's
# openssl@3 dylibs, whose own minimum target is 15.0 on the macos-15 runner.
# A lower floor here just produces a wheel delocate refuses to tag.
export _PYTHON_HOST_PLATFORM="macosx-${MACOSX_DEPLOYMENT_TARGET:-15.0}-arm64"
export MACOSX_DEPLOYMENT_TARGET="${MACOSX_DEPLOYMENT_TARGET:-15.0}"

NPROC=$(sysctl -n hw.ncpu 2>/dev/null || echo 1)
python setup.py build_ext --parallel "$NPROC" bdist_wheel

mkdir -p dist/delocated
for whl in dist/*.whl; do
  [ -f "$whl" ] || continue
  echo "delocate-wheel: $whl"
  delocate-wheel -w dist/delocated -v "$whl"
done

unpacked="$(mktemp -d)"
for whl in dist/delocated/*.whl; do
  unzip -q "$whl" -d "$unpacked/$(basename "$whl" .whl)"
done
python dev/check_macho_alignment.py "$unpacked"

echo "=== opteryx_core macOS wheels ==="
ls -lh dist/delocated/*.whl || { echo "No macOS wheels produced"; exit 1; }
