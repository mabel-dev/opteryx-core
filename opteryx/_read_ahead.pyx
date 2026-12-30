# cython: language_level=3
"""
Ask the kernel to read the engine's files before the imports need them.

A process started with nothing cached otherwise loads the engine in ~1,800 small reads, one
after another (CORE-23). Native because the hints must not take the GIL: from Python threads
they kept interrupting the main thread and slowed the first query of a warm start.

Runs first in `import opteryx`, ahead of the CPU check: built for the baseline ISA.
"""

import os

from libcpp.string cimport string
from libcpp.vector cimport vector


cdef extern from "read_ahead.h" namespace "opteryx":
    void start_read_ahead(vector[string] roots) except +


def start(list folders) -> None:
    """Read ahead the compiled modules, libraries and bytecode under `folders`."""
    cdef vector[string] roots
    for folder in folders:
        roots.push_back(os.fsencode(folder))
    start_read_ahead(roots)


def start_engine() -> None:
    """Read ahead this install's packages, and the standard library modules they import."""
    install = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    start(
        [os.path.join(os.path.dirname(os.__file__), "__pycache__")]
        + [os.path.join(install, name) for name in ("opteryx", "draken", "rugo", "opteryx_core.libs")]
    )
