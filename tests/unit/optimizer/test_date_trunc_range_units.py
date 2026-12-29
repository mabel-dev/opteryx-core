# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Regression: rewrite_date_trunc_to_range (predicate_rewriter.py) must correctly
interpret a folded temporal literal.

Once ConstantFolding evaluates `CAST('...' AS TIMESTAMP)`, the literal is an
INTEGER in the column's native unit (microseconds since epoch). parse_iso would
misread such an integer as epoch SECONDS -- fine near 1970 by coincidence, but
for any realistic (post-2000) date the value is ~1e15+, read-as-seconds lands
tens of millions of years out and overflows datetime, so parse_iso returned
None and the whole TRUNC->range rewrite silently aborted. These tests exercise a
~2023 date, where the seconds/microseconds distinction actually bites.
"""

import datetime
import operator
import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import opteryx


def _rows(sql):
    session = opteryx.session()
    try:
        out = []
        for morsel in session.execute_to_morsels(sql):
            for i in range(morsel.num_rows):
                out.append(tuple(str(morsel.column(n)[i]) for n in morsel.column_names))
        return sorted(out), session._telemetry
    finally:
        session.close()


# Synthesize distinct days in ~2023 (large microsecond literals after folding):
# FROM_UNIXTIME(1700000000 + id*86400), id 1..9 -> 2023-11-14 .. 2023-11-22.
_RANGE_SQL = """
SELECT TRUNC(ts, 'day') AS d, COUNT(*) AS c
FROM (SELECT FROM_UNIXTIME(1700000000 + id * 86400) AS ts FROM $planets) AS t
WHERE TRUNC(ts, 'day') >= CAST('2023-11-16' AS TIMESTAMP)
  AND TRUNC(ts, 'day') <  CAST('2023-11-19' AS TIMESTAMP)
GROUP BY TRUNC(ts, 'day')
"""

# Same rows, but filtering the raw column directly (no TRUNC on the bound).
_REFERENCE_SQL = """
SELECT TRUNC(ts, 'day') AS d, COUNT(*) AS c
FROM (SELECT FROM_UNIXTIME(1700000000 + id * 86400) AS ts FROM $planets) AS t
WHERE ts >= CAST('2023-11-16' AS TIMESTAMP) AND ts < CAST('2023-11-19' AS TIMESTAMP)
GROUP BY TRUNC(ts, 'day')
"""


def test_date_trunc_range_rewrite_fires_for_realistic_timestamp():
    """The rewrite must actually fire (not silently decline) on a large,
    already-folded microsecond literal."""
    _, telemetry = _rows(_RANGE_SQL)
    # one increment per rewritten bound (>= and <)
    assert telemetry.optimization_predicate_rewriter_date_trunc_to_range >= 2


def test_date_trunc_range_rewrite_correctness_for_realistic_timestamp():
    """TRUNC(col,'day') in [a, b) must select exactly the days a raw-column
    range on the same bounds selects."""
    range_rows, _ = _rows(_RANGE_SQL)
    reference_rows, _ = _rows(_REFERENCE_SQL)
    assert range_rows == reference_rows
    assert len(range_rows) == 3  # 2023-11-16, -17, -18


_STAMPS = [
    datetime.datetime(*parts)
    for parts in (
        (2023, 9, 30, 23, 59, 59), (2023, 12, 31, 23, 59, 59), (2024, 1, 1), (2024, 1, 1, 0, 30),
        (2024, 1, 1, 1), (2024, 1, 1, 12), (2024, 1, 2), (2024, 1, 7, 23, 59, 59), (2024, 1, 8),
        (2024, 1, 31, 23, 59, 59), (2024, 2, 1), (2024, 3, 31, 23, 59, 59), (2024, 4, 1),
        (2024, 12, 31, 23, 59, 59), (2025, 1, 1),
    )
]
_STAMP_SOURCE = "(SELECT CAST(a AS TIMESTAMP) AS ts, n FROM (VALUES {}) AS v(a, n)) AS t".format(
    ", ".join(f"('{stamp}', {n})" for n, stamp in enumerate(_STAMPS))
)
_FLOORS = {
    "hour": lambda t: t.replace(minute=0, second=0),
    "day": lambda t: t.replace(hour=0, minute=0, second=0),
    "week": lambda t: _FLOORS["day"](t) - datetime.timedelta(days=t.weekday()),
    "month": lambda t: _FLOORS["day"](t).replace(day=1),
    "quarter": lambda t: _FLOORS["month"](t).replace(month=(t.month - 1) // 3 * 3 + 1),
    "year": lambda t: _FLOORS["month"](t).replace(month=1),
}
_OPERATORS = {
    "=": operator.eq, "!=": operator.ne, "<": operator.lt,
    "<=": operator.le, ">": operator.gt, ">=": operator.ge,
}
# 2024-01-01 starts a bucket of every unit; the other falls inside a bucket of every unit.
_BOUNDS = {
    "aligned": datetime.datetime(2024, 1, 1), "unaligned": datetime.datetime(2024, 1, 1, 0, 30)
}


@pytest.mark.parametrize("bound", _BOUNDS)
@pytest.mark.parametrize("op", _OPERATORS)
@pytest.mark.parametrize("unit", _FLOORS)
def test_trunc_comparison_keeps_the_rows_the_truncated_value_does(unit, op, bound):
    """`TRUNC(ts, unit) < '<mid-bucket>'` dropped the bucket holding the literal: its
    truncated value is below the literal, so the whole bucket qualifies."""
    limit, compare, floor = _BOUNDS[bound], _OPERATORS[op], _FLOORS[unit]
    kept = [n for n, stamp in enumerate(_STAMPS) if compare(floor(stamp), limit)]
    dropped = [n for n in range(len(_STAMPS)) if n not in kept]
    flipped = [n for n, stamp in enumerate(_STAMPS) if compare(limit, floor(stamp))]
    trunc, literal = f"TRUNC(ts, '{unit}')", f"CAST('{limit}' AS TIMESTAMP)"

    def matching(condition):
        rows, _ = _rows(f"SELECT n FROM {_STAMP_SOURCE} WHERE {condition}")
        return sorted(int(n) for (n,) in rows)

    assert matching(f"{trunc} {op} {literal}") == kept
    assert matching(f"NOT ({trunc} {op} {literal})") == dropped
    assert matching(f"{literal} {op} {trunc}") == flipped

    # the same comparison through a grouped alias, which pushdown inlines below the aggregate
    grouped, _ = _rows(
        f"SELECT COUNT(*) AS c FROM (SELECT {trunc} AS d, n FROM {_STAMP_SOURCE} "
        f"GROUP BY {trunc}, n) AS g WHERE d {op} {literal}"
    )
    assert grouped == [(str(len(kept)),)]


if __name__ == "__main__":  # pragma: no cover
    test_date_trunc_range_rewrite_fires_for_realistic_timestamp()
    test_date_trunc_range_rewrite_correctness_for_realistic_timestamp()
    print("date-trunc range unit tests passed.")
