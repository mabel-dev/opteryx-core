"""TIMEDIFF(time1, time2) gives whole hours from time1 to time2, truncated toward zero.

It used to floor, so the answer depended on argument order beyond its sign:
09:15 -> 17:30 gave 8 but 17:30 -> 09:15 gave -9, and two timestamps 42 s apart
gave 0 one way and -1 the other. Swapping the arguments must only flip the sign.

Run as a script (CLAUDE.md §10) or under pytest.
"""

import os
import sys

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "..", ".."))

import pytest

import opteryx


def _run(expression: str) -> list:
    rows = []
    for morsel in opteryx.session().execute_to_morsels(f"SELECT {expression} AS a"):
        if morsel is not None:
            rows.extend(morsel.column(b"a").to_pylist())
    return rows


def _ts(value: str) -> str:
    return f"CAST('{value}' AS TIMESTAMP)"


@pytest.mark.parametrize(
    "start, end, hours",
    [
        ("2026-12-08 09:15:00", "2026-12-08 17:30:00", 8),
        ("2026-12-08 09:00:00", "2026-12-09 09:00:00", 24),
        ("2026-12-08 09:00:00", "2026-12-08 09:00:42", 0),
        ("2026-12-08 09:00:00", "2026-12-08 09:59:59.999999", 0),
        ("2026-12-08 09:00:00", "2026-12-08 10:00:00", 1),
        ("2026-12-08 09:00:00", "2026-12-08 09:00:00", 0),
        # either side of the epoch, where floor and truncation differ most visibly
        ("1969-12-31 23:30:00", "1970-01-01 01:00:00", 1),
    ],
)
def test_timediff_is_symmetric(start, end, hours):
    assert _run(f"TIMEDIFF({_ts(start)}, {_ts(end)})") == [hours]
    assert _run(f"TIMEDIFF({_ts(end)}, {_ts(start)})") == [-hours]


def test_timediff_dates():
    assert _run("TIMEDIFF(CAST('2026-12-08' AS DATE), CAST('2026-12-10' AS DATE))") == [48]
    assert _run("TIMEDIFF(CAST('2026-12-10' AS DATE), CAST('2026-12-08' AS DATE))") == [-48]


def test_timediff_column_against_constant():
    # one side a column, the other a constant: the kernel's compressed-operand path
    sql = (
        "SELECT TIMEDIFF(t, CAST('2026-12-08 12:00:00' AS TIMESTAMP)) AS a, "
        "TIMEDIFF(CAST('2026-12-08 12:00:00' AS TIMESTAMP), t) AS b "
        "FROM (SELECT CAST(s AS TIMESTAMP) AS t FROM UNNEST(("
        "'2026-12-08 10:30:00', '2026-12-08 13:30:00', '2026-12-08 12:00:01')) AS s)"
    )
    a, b = [], []
    for morsel in opteryx.session().execute_to_morsels(sql):
        if morsel is not None:
            a.extend(morsel.column(b"a").to_pylist())
            b.extend(morsel.column(b"b").to_pylist())
    assert a == [1, -1, 0], a
    assert b == [-1, 1, 0], b


if __name__ == "__main__":  # pragma: no cover
    sys.exit(pytest.main([__file__, "-q"]))
