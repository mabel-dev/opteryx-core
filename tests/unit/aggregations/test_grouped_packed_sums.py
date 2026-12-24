"""SUM/AVG over 8/16/32-bit integers beside COUNT(*) take the packed path for near-unique
128-bit keys: sums travel in the packed entries, and finalize cuts to the ORDER BY's leaders."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

import pytest

import opteryx

ROWS = 6_000_000
KEYS = 4_000_000  # a third of the rows repeat a key


def _operand(name, g):
    if name == "small":
        return g % 2001 - 1000
    if name == "wide":  # two rows' sum passes 32 bits
        return g * 350
    return None if g % 3 == 0 else g % 2001 - 1000


OPERANDS = {
    "small": "CAST(g % 2001 - 1000 AS INT16)",
    "wide": "CAST(g * 350 AS INT32)",
    "nulls": "CASE WHEN g % 3 = 0 THEN NULL ELSE CAST(g % 2001 - 1000 AS INT16) END",
}


@pytest.mark.parametrize("operand", OPERANDS)
def test_packed_sums_match_a_plain_python_aggregate(operand):
    expected = {}
    for k in range(KEYS):
        values = [_operand(operand, g) for g in (k, k + KEYS) if 1 <= g <= ROWS]
        valid = [v for v in values if v is not None]
        total = sum(valid) if valid else None
        expected[k] = (len(values), total, total / len(valid) if valid else None)

    for lead, at in (("s", 1), ("a", 2)):
        for direction, sign in (("DESC", -1), ("ASC", 1)):
            session = opteryx.session()
            sql = f"""
                SELECT k, COUNT(*) AS c, SUM(v) AS s, AVG(v) AS a
                  FROM (SELECT g % {KEYS} AS k, g % {KEYS} % 7 AS j, {OPERANDS[operand]} AS v
                          FROM generate_series(1, {ROWS}) AS g) AS t
                 GROUP BY k, j
                 ORDER BY {lead} {direction} NULLS LAST, k
                 LIMIT 500"""
            rows = []
            for m in session.execute_to_morsels(sql):
                rows += zip(*(m.column(n).to_pylist() for n in m.column_names))
            leaders = sorted(
                (k for k, e in expected.items() if e[at] is not None),
                key=lambda k: (sign * expected[k][at], k),
            )[:500]
            assert rows == [(k, *expected[k]) for k in leaders], (lead, direction)
            (gb,) = session.telemetry["groupby_diagnostics"]
            if operand != "nulls":  # a NULL operand sends the worker to its tables
                assert gb["pack_switches"] > 0, gb


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
