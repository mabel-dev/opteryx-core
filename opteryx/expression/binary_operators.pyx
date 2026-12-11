"""Operator sets for binder use.

Phase 3: EXTRACTION_OPERATOR (MapAccess, Arrow, LongArrow) moved to bind-time
resolution in compiled_expression.pyx with direct native kernel calls.
"""


# Phase 3: EXTRACTION_OPERATORS entries (Arrow, LongArrow, MapAccess) moved to
# bind-time resolution in compiled_expression.pyx; this set remains for binder use only.
EXTRACTION_OPERATORS = {"Arrow", "LongArrow", "MapAccess"}
