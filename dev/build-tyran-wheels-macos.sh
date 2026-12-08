#!/bin/bash
# Build and gate a macOS wheel for the standalone `tyran` distribution.
#
# Runs natively on a macOS arm64 runner; the interpreter is whatever `python`
# resolves to (actions/setup-python). Produces a delocated wheel in
# dist/delocated/.
set -ex

# repo root = parent of this script's dir (dev/). tyran/setup.py self-roots here.
cd "$(dirname "$0")/.."

python -m pip install -U setuptools wheel cython delocate

# Force a native arm64 build and wheel tag: a universal2 CPython otherwise makes
# setuptools emit `-arch arm64 -arch x86_64` (same as dev/build-rugo-wheels-macos.sh).
export ARCHFLAGS="-arch arm64"
export MACOSX_DEPLOYMENT_TARGET="${MACOSX_DEPLOYMENT_TARGET:-11.0}"
export _PYTHON_HOST_PLATFORM="macosx-${MACOSX_DEPLOYMENT_TARGET}-arm64"

python tyran/setup.py bdist_wheel

mkdir -p dist/delocated
for whl in dist/tyran-*.whl; do
  delocate-wheel -w dist/delocated -v "$whl"
done

echo "=== tyran macOS wheels ==="
ls -lh dist/delocated/tyran-*.whl || { echo "No macOS wheels produced"; exit 1; }

for whl in dist/delocated/tyran-*.whl; do
  dev/verify-tyran-wheel.sh python "$whl"
done
