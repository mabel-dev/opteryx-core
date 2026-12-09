"""tyran — Opteryx's regex engine.

A small regex engine for SQL engines: byte semantics, RE2's answers, linear
time. `compile` turns a pattern (and a REGEXP_REPLACE template) into a program
blob at plan time; `Regex` runs a blob.

Design: docs/TYRAN_REGEX_ENGINE_DESIGN.md. The engine is C++ (tyran/src); this
package is the Python boundary only.
"""

from tyran.tyran_native import Regex
from tyran.tyran_native import RegexSet
from tyran.tyran_native import compile
from tyran.tyran_native import compile_set

__all__ = ("Regex", "RegexSet", "compile", "compile_set")
