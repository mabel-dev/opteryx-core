"""
HUMANIZE's default `words` mode at its unit boundaries (draken/ops/kernels/string_humanize.cpp).

Whole units, like Python humanize's `intword`: below 1,000 a number prints as
itself, and a value that rounds to 1,000.0 of one unit moves to the next unit.
The ladder used to take a unit once the value rounded to 0.9 of it, so 950 read
"0.9 thousand" and 999 read "1.0 thousand".
"""

import os
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import pytest

import opteryx

CASES = [
    ("0", "0"),
    ("12", "12"),
    ("950", "950"),
    ("999", "999"),
    ("1000", "1.0 thousand"),
    ("1049", "1.0 thousand"),
    ("143000", "143.0 thousand"),
    ("999499", "999.5 thousand"),
    ("999949", "999.9 thousand"),
    ("999999", "1.0 million"),
    ("1000000", "1.0 million"),
    ("999999999", "1.0 billion"),
    ("-950", "-950"),
    ("-999", "-999"),
    ("-1000", "-1.0 thousand"),
    ("-999499", "-999.5 thousand"),
    ("-999999", "-1.0 million"),
    # a float below 1,000 that rounds to 1,000.0 moves up too
    ("CAST(999.96 AS FLOAT64)", "1.0 thousand"),
    ("CAST(999.94 AS FLOAT64)", "999.9"),
    # past the top unit the count simply grows
    ("1000000000000000", "1,000.0 trillion"),
]


@pytest.mark.parametrize("value, expected", CASES)
def test_humanize_words_boundaries(value, expected):
    session = opteryx.session()
    values = []
    for morsel in session.execute_to_morsels(f"SELECT HUMANIZE({value})"):
        morsel.materialize()
        values.extend(morsel.column(morsel.column_names[0]).to_pylist())
    assert values == [expected], f"HUMANIZE({value}) -> {values!r}"


if __name__ == "__main__":  # pragma: no cover
    for value, expected in CASES:
        test_humanize_words_boundaries(value, expected)
    print("okay")
