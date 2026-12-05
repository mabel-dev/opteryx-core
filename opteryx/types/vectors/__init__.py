"""Embedding capability registry (see embedding_capability.py).

VECTOR is not a type SQL can spell: vectors are made by the system, never typed - a
table's embedding column (docs/RAG_EMBEDDING_COLUMN_DESIGN.md), filled on every write, and
the text similarity functions, all through the active embedding capability.
"""
