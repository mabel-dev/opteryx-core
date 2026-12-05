"""JSONL: the STRING "null" is text, not JSON null.

A string's span is the bytes between its quotes, so `"null"` and `null` have the
same four value bytes; `is_null` compared only the bytes and read the string as a
NULL cell. The upload service reads NDJSON through `read_jsonl`, so every string
value that was exactly "null" was stored as NULL (found as the one NULL in
tarchia's `tokens` table, whose token `null` vanished).
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

from rugo import jsonl

DATA = (
    b'{"s":"null","n":1}\n'
    b'{"s":null,"n":2}\n'
    b'{"s":"x","n":3}\n'
    b'{"s":"None","n":4}\n'
)


def _read(columns=None, predicates=None):
    kwargs = {}
    if columns is not None:
        kwargs["columns"] = columns
    if predicates is not None:
        kwargs["predicates"] = predicates
    values = []
    for m in jsonl.read_jsonl(DATA, **kwargs):
        values.extend(m.column(b"s").to_pylist())
    return values


@pytest.mark.parametrize("columns", [None, ["s"], ["s", "n"]])
def test_string_null_is_text(columns):
    assert _read(columns=columns) == ["null", None, "x", "None"]


def test_is_null_predicate_keeps_only_json_null():
    assert _read(columns=["s"], predicates=[("s", "is null", None)]) == [None]


def test_is_not_null_predicate_keeps_string_null():
    assert _read(columns=["s"], predicates=[("s", "is not null", None)]) == ["null", "x", "None"]


def test_equality_finds_string_null():
    assert _read(columns=["s"], predicates=[("s", "==", "null")]) == ["null"]


def test_string_null_first_does_not_hide_the_column_type():
    # The head sample skips null values when typing a column; a leading "null"
    # string must type the column as a string, not be skipped as a null.
    data = b'{"s":"null"}\n{"s":"y"}\n'
    values = []
    for m in jsonl.read_jsonl(data):
        values.extend(m.column(b"s").to_pylist())
    assert values == ["null", "y"]
