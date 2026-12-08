#!/bin/bash
# Build and gate a manylinux wheel for the standalone `tyran` distribution.
#
# Needs no Rust, libcurl or OpenSSL: tyran is its own C++ plus RE2's parser.
# Invoked inside a manylinux container with PYTHON_VERSION set (e.g. "3.14").
# Produces a repaired manylinux wheel in dist/.
set -ex

# repo root = parent of this script's dir (dev/). tyran/setup.py self-roots here.
cd "$(dirname "$0")/.."

py_tag="${PYTHON_VERSION//./}"
PYBIN="/opt/python/cp${py_tag}-cp${py_tag}/bin"
if [ ! -x "${PYBIN}/python" ]; then
  echo "No /opt/python interpreter for PYTHON_VERSION=${PYTHON_VERSION}"
  ls -1 /opt/python || true
  exit 1
fi

"${PYBIN}/python" -m pip install -U setuptools wheel cython auditwheel

"${PYBIN}/python" tyran/setup.py bdist_wheel

for whl in dist/tyran-*.whl; do
  auditwheel repair "$whl" -w dist/
done

echo "=== tyran manylinux wheels ==="
ls -lh dist/tyran-*manylinux*.whl || { echo "No manylinux wheels produced"; exit 1; }

for whl in dist/tyran-*manylinux*.whl; do
  dev/verify-tyran-wheel.sh "${PYBIN}/python" "$whl"
done
