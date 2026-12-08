#!/bin/bash
# Release gate for the standalone `tyran` wheel: check what the wheel CONTAINS,
# then install it and run it. Fails the build on any miss.
#
# Usage: dev/verify-tyran-wheel.sh <python> <wheel>
set -euo pipefail

PY="$1"
WHEEL="$(cd "$(dirname "$2")" && pwd)/$(basename "$2")"

# Run from a neutral cwd: from the repo root the SOURCE tyran/ shadows the
# installed wheel and the gate would test the tree, not the artifact.
GATE_DIR="$(mktemp -d)"
trap 'rm -rf "${GATE_DIR}"' EXIT
cd "${GATE_DIR}"

echo "=== tyran wheel gate: ${WHEEL} ==="

# 1. Contents: the tyran package and its metadata, nothing else (no draken,
#    rugo, opteryx, setup.py or vendored shared libraries).
"${PY}" - "${WHEEL}" <<'PY'
import sys
import zipfile

# auditwheel repair writes directory entries ("tyran/"); they are not files.
names = [n for n in zipfile.ZipFile(sys.argv[1]).namelist() if not n.endswith("/")]
stray = [n for n in names if not (n.startswith("tyran/") or ".dist-info/" in n)]
assert not stray, f"files outside the tyran package: {stray}"
package = sorted(n for n in names if n.startswith("tyran/"))
python_files = [n for n in package if n.endswith(".py")]
assert python_files == ["tyran/__init__.py", "tyran/__version__.py"], python_files
extensions = [n for n in package if not n.endswith(".py")]
assert len(extensions) == 1 and extensions[0].startswith("tyran/tyran_native."), extensions
for notice in ("LICENSE", "tyran/NOTICE", "third_party/re2/LICENSE"):
    assert any(n.endswith(".dist-info/licenses/" + notice) for n in names), f"missing {notice}"
print("  [1/2] contents ok:", len(names), "files")
PY

# 2. Install into a fresh venv (no dependencies allowed) and run it.
"${PY}" -m venv "${GATE_DIR}/venv"
"${GATE_DIR}/venv/bin/python" -m pip install --quiet --no-deps --no-index "${WHEEL}"
"${GATE_DIR}/venv/bin/python" - <<'PY'
import sys

import tyran

swap = tyran.Regex(tyran.compile(rb"(\d{4})-(\d{2})-(\d{2})", rb"\3/\2/\1"))
assert swap.replace(b"on 2026-12-08.") == b"on 08/12/2026."
assert tyran.Regex(tyran.compile(rb"\d+")).count(b"1, 22, 333") == 3
assert tyran.Regex(tyran.compile(b"abc")).tier == "literal"
loaded = [m for m in ("opteryx", "draken", "rugo", "pyarrow", "numpy") if m in sys.modules]
assert not loaded, f"tyran imported {loaded}"
print("  [2/2] installed wheel runs:", tyran.__file__)
PY
