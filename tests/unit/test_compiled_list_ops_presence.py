"""Presence checks for the compiled extension symbols the engine depends on.

These exist to fail loudly and early when a symbol moves module or a build is
partial, rather than letting the failure surface deep in query execution.

Symbols are asserted at their REAL homes. `opteryx.compiled.vector_ops` is an
auto-generated consolidation of the regex/DFA pyx sources only (see the
generated header in vector_ops.pyx).

Imports here are direct rather than attribute probes: a missing symbol raises
ImportError at collection, which names the symbol and the module.
"""

import os
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import pytest


def test_vector_ops_exposes_the_like_kernels():
    """vector_ops holds the LIKE ANY compiler and the LIKE matcher — these are its symbols."""
    from opteryx.compiled.vector_ops import (  # noqa: F401
        compile_like_any,
        vector_like,
    )

    assert callable(vector_like)


def test_hash_kernels_are_not_on_vector_ops():
    """Pins where these DON'T live, so the old wrong import cannot creep back."""
    import opteryx.compiled.vector_ops as vector_ops

    with pytest.raises(AttributeError):
        vector_ops.vector_md5  # noqa: B018


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(pytest.main([__file__, "-v"]))
