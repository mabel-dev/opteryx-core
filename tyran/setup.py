"""
Standalone build for the ``tyran`` wheel — the regex engine, packaged from this
same source tree *without* opteryx, draken or rugo.

This file lives in ``tyran/`` for orientation, but its build *base* is the repo
root: every extension source path in ``build_common`` is relative to the repo
root, and tyran's compiler uses the RE2 parser vendored in ``third_party/re2``.
So this script re-roots to the repo top before doing anything.

The extension definition is ``tyran_extensions()`` in ``build_common.py`` at the
repo root — imported, never duplicated, so this wheel and ``opteryx_core`` can
never drift apart.

Run from the repo root:

    python tyran/setup.py bdist_wheel
"""

import os
import sys
from pathlib import Path

# tyran lives at <repo>/tyran; re-root to <repo> so relative source paths in
# build_common resolve and `build_common` itself is importable (sys.path[0] is
# this script's directory, tyran/, which holds nothing the build imports).
ROOT = Path(__file__).resolve().parents[1]
os.chdir(ROOT)
sys.path[0] = str(ROOT)

from Cython.Build import cythonize  # noqa: E402
from setuptools import setup  # noqa: E402
import setuptools.config.pyprojecttoml as _pyprojecttoml  # noqa: E402

# Building from the repo root, setuptools would otherwise read the repo-root
# pyproject.toml's [project] table (opteryx_core) and apply it to THIS
# distribution. `tyran` is defined entirely by this setup.py, so neutralise that
# foreign pyproject application for this build only (same as rugo/setup.py).
_pyprojecttoml.apply_configuration = (
    lambda dist, filepath, ignore_option_errors=False: dist
)

from build_common import FREE_THREADED_BUILD, tyran_extensions  # noqa: E402

# tyran's own version — single source of truth in tyran/__version__.py.
_version_ns = {}
with open(os.path.join(ROOT, "tyran", "__version__.py")) as _vf:
    exec(_vf.read(), _version_ns)
__version__ = _version_ns["__version__"]

with open("tyran/README.md", "r", encoding="UTF8") as f:
    long_description = f.read()


setup(
    name="tyran",
    version=__version__,
    description="A linear-time, byte-oriented regex engine with RE2 syntax and RE2 answers.",
    long_description=long_description,
    long_description_content_type="text/markdown",
    author="Justin Joyce",
    author_email="justin.joyce@joocer.com",
    url="https://github.com/mabel-dev/opteryx-core",
    project_urls={
        "Source": "https://github.com/mabel-dev/opteryx-core/tree/main/tyran",
        "Bug Tracker": "https://github.com/mabel-dev/opteryx-core/issues",
        "Documentation": "https://github.com/mabel-dev/opteryx-core/blob/main/tyran/README.md",
    },
    classifiers=[
        "License :: OSI Approved :: Apache Software License",
        "Operating System :: OS Independent",
        "Programming Language :: Python :: 3",
        "Programming Language :: Python :: 3.11",
        "Programming Language :: Python :: 3.12",
        "Programming Language :: Python :: 3.13",
        "Programming Language :: Python :: 3.14",
        "Programming Language :: Cython",
        "Programming Language :: C++",
        "Topic :: Text Processing",
        "Topic :: Software Development :: Libraries :: Python Modules",
        "Intended Audience :: Developers",
        "Development Status :: 3 - Alpha",
    ],
    # The repo's Apache licence, plus RE2's: the wheel links RE2's parser.
    # NOTICE carries the Lucent notice from RE2's util/rune.cc and util/utf.h.
    license_files=["LICENSE", "tyran/NOTICE", "third_party/re2/LICENSE"],
    # Named modules, not `packages=["tyran"]`: the package directory also holds
    # this setup.py, which must not ship.
    py_modules=["tyran.__init__", "tyran.__version__"],
    python_requires=">=3.11",
    ext_modules=cythonize(
        tyran_extensions(),
        compiler_directives={
            "language_level": "3",
            "freethreading_compatible": FREE_THREADED_BUILD,
        },
    ),
    # Isolate tyran's build artifacts from opteryx_core's shared ./build dir,
    # whose build/lib holds opteryx .so that bdist_wheel would sweep in.
    options={"build": {"build_base": "build/_tyran_wheel"}},
    zip_safe=False,
)
