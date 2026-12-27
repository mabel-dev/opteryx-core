"""JSONL: integers past INT64_MAX stay exact, and a VARIANT is written as the JSON it holds.

1. A column of non-negative integers with one past INT64_MAX was typed FLOAT64, so
   18446744073709551615 read back as 1.8446744073709552e19 with nothing said. It is
   UINT64 now, the rung an array's elements already had. A column that also holds a
   negative value has no integer width to take and is still FLOAT64.
2. The writer rendered a VARIANT cell as a quoted string of its JSON text, so a file
   written and read back held strings where it had held objects. It writes the JSON.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

from draken.draken_native import DrakenType
from draken.morsels.morsel import Morsel
from rugo import jsonl


def _read(data, **kwargs):
    morsels = list(jsonl.read_jsonl(data, **kwargs))
    assert len(morsels) == 1
    return morsels[0]


def test_integers_past_int64_are_uint64():
    m = _read(b'{"u":5}\n{"u":18446744073709551615}\n{"u":null}\n{"u":9223372036854775808}\n')
    column = m.column(b"u")
    assert column.type == DrakenType.UINT64
    assert column.to_pylist() == [5, 18446744073709551615, None, 9223372036854775808]


def test_a_column_in_int64_range_is_still_int64():
    column = _read(b'{"u":5}\n{"u":-9223372036854775808}\n{"u":9223372036854775807}\n').column(b"u")
    assert column.type == DrakenType.INT64
    assert column.to_pylist() == [5, -9223372036854775808, 9223372036854775807]


@pytest.mark.parametrize(
    "data",
    [
        b'{"u":-5}\n{"u":18446744073709551615}\n',      # no integer width holds both
        b'{"u":5}\n{"u":18446744073709551616}\n',       # past UINT64_MAX
        b'{"u":5}\n{"u":1.5}\n',
    ],
)
def test_what_no_integer_holds_is_float64(data):
    assert _read(data).column(b"u").type == DrakenType.FLOAT64


def test_a_declared_uint64_reads_the_same_values():
    m = _read(b'{"u":18446744073709551615}\n{"u":7}\n', explicit_schema={"u": "UINT64"})
    assert m.column(b"u").to_pylist() == [18446744073709551615, 7]


LINES = [
    b'{"id":1,"data":{"a":1.10,"b":[1,"x",null],"c":{"d":"q\\"r"}}}',
    b'{"id":2,"data":{}}',
    b'{"id":3,"data":null}',
    b'{"id":4,"data":[1,2]}',
]


def test_a_variant_is_written_as_json_and_reads_back():
    source = _read(b"\n".join(LINES) + b"\n", explicit_schema={"id": "INT64", "data": "VARIANT"})
    assert source.column(b"data").type == DrakenType.VARIANT
    written = jsonl.write_jsonl(source)
    assert written.splitlines() == LINES            # objects, not strings of them
    again = _read(written, explicit_schema={"id": "INT64", "data": "VARIANT"})
    assert again.column(b"data").to_pylist() == source.column(b"data").to_pylist()


def test_a_variant_written_on_one_line_whatever_its_spacing():
    source = _read(b'{"data": { "a" : 1 ,\t"b" : [ 1 , 2 ] }}\n', explicit_schema={"data": "VARIANT"})
    assert jsonl.write_jsonl(source) == b'{"data":{"a":1,"b":[1,2]}}\n'


def test_a_variant_that_is_not_json_is_refused():
    # The reader bounds an object by its brackets, so this loads; written raw it would
    # put invalid JSON in the file.
    source = _read(b'{"data":{"a":tru}}\n', explicit_schema={"data": "VARIANT"})
    with pytest.raises(ValueError, match="a VARIANT holds invalid JSON"):
        jsonl.write_jsonl(source)


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
