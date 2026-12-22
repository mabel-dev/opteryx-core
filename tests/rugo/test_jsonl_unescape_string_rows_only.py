"""JSONL: unescaping applies to string rows only.

A string column unescapes its values once any of them holds a backslash. That was
decided per column and applied to every row, so an object or array row in the same
column had its JSON text unescaped too: `{"p":"q\\"r"}` was stored as `{"p":"q"r"}`.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

from rugo import jsonl

DATA = (
    b'{"v":"a\\\\b"}\n'  # the string a\\b: makes the column unescape
    b'{"v":{"p":"q\\"r"}}\n'
    b'{"v":["x\\ny"]}\n'
    b'{"v":"t\\tu"}\n'
)

EXPECTED = ["a\\b", '{"p":"q\\"r"}', '["x\\ny"]', "t\tu"]


def _text(value):
    return value.decode() if type(value) is bytes else value


@pytest.mark.parametrize("schema", [None, {"v": "VARCHAR"}])
def test_container_rows_keep_their_bytes(schema):
    kwargs = {} if schema is None else {"explicit_schema": schema}
    values = []
    for m in jsonl.read_jsonl(DATA, **kwargs):
        values.extend(m.column(b"v").to_pylist())
    assert [_text(v) for v in values] == EXPECTED
