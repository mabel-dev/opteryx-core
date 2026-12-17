"""Two planner defects found by Optyk's `path_ratings` view (worst finding per asset).

1. An ON conjunct naming only the null-supplying leg of a LEFT JOIN was dropped when
   that leg could not place it: a column computed by a derived table (`rn` from
   ROW_NUMBER, or any expression) sits above a Project or a Window barrier, so the
   filter never reached a scan. ON-carved filters had no restore point, and the
   predicate pushdown silently discarded them: `ON r.k = p.k AND r.rn = 1` returned
   every right row for the key. The filter must limit which right rows match, never
   drop an unmatched left row.

2. Projection pushdown kept only the ROOT identity of a Window's PARTITION BY /
   ORDER BY key, so `ORDER BY COALESCE(density, 0.0)` pruned `density` from the scan
   and the compile failed: "references a column the stream does not carry".

Expected values are computed in Python from plain scans.
"""

import math
import os
import sys

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "..", ".."))

import pytest

import opteryx


def rows(statement):
    out = []
    for morsel in opteryx.session().execute_to_morsels(statement):
        morsel.materialize()
        out.extend(zip(*(morsel.column(name).to_pylist() for name in morsel.column_names)))
    return out


PLANETS = sorted(i for (i,) in rows("SELECT id FROM testdata.planets"))
SATELLITES = rows("SELECT id, planetId, density, name FROM testdata.satellites")


def _first_satellite_per_planet():
    first = {}
    for sid, pid, _, _ in SATELLITES:
        if pid not in first or sid < first[pid]:
            first[pid] = sid
    return sorted((p, first.get(p)) for p in PLANETS)


@pytest.mark.parametrize(
    "right",
    [
        "SELECT planetId, id, ROW_NUMBER() OVER (PARTITION BY planetId ORDER BY id) AS rn "
        "FROM testdata.satellites",
        # not window-specific: any column the derived table computes
        "SELECT planetId, id, id - 0 AS rn FROM testdata.satellites",
    ],
)
def test_left_join_on_filter_over_a_derived_column_limits_the_match(right):
    statement = (
        f"WITH r AS ({right}) "
        "SELECT p.id, r.id FROM testdata.planets AS p "
        "LEFT JOIN r ON r.planetId = p.id AND r.rn = 1"
    )
    if "ROW_NUMBER" in right:
        expected = _first_satellite_per_planet()
    else:
        owner = {s[0]: s[1] for s in SATELLITES}[1]
        expected = sorted((p, 1 if p == owner else None) for p in PLANETS)
    assert sorted(rows(statement), key=lambda r: (r[0], r[1] or 0)) == expected


def test_left_join_on_filter_matching_nothing_keeps_every_left_row():
    statement = (
        "WITH r AS (SELECT planetId, id, ROW_NUMBER() OVER (PARTITION BY planetId ORDER BY id) AS rn "
        "FROM testdata.satellites) "
        "SELECT p.id, r.id FROM testdata.planets AS p "
        "LEFT JOIN r ON r.planetId = p.id AND r.rn = -1"
    )
    assert sorted(rows(statement)) == [(p, None) for p in PLANETS]


def test_window_order_by_expression_keeps_its_input_columns():
    statement = (
        "SELECT planetId, name FROM ("
        "SELECT s.planetId, s.name, ROW_NUMBER() OVER (PARTITION BY s.planetId "
        "ORDER BY COALESCE(s.density, 0.0) DESC, s.name) AS rn "
        "FROM testdata.satellites AS s) AS x WHERE rn = 1"
    )
    best = {}
    for _, pid, density, name in SATELLITES:
        # NaN sorts above every number (Styx), so DESC puts it first
        d = density or 0.0
        key = (-math.inf if math.isnan(d) else -d, name)
        if pid not in best or key < best[pid][0]:
            best[pid] = (key, name)
    assert sorted(rows(statement)) == sorted((p, v[1]) for p, v in best.items())


def test_window_filtered_then_grouped():
    statement = (
        "SELECT planetId, COUNT(*) AS n FROM ("
        "SELECT s.planetId, ROW_NUMBER() OVER (PARTITION BY s.planetId "
        "ORDER BY s.radius DESC, COALESCE(s.density, 0.0) DESC, s.name) AS rn "
        "FROM testdata.satellites AS s) AS x WHERE rn = 1 GROUP BY planetId"
    )
    assert sorted(rows(statement)) == sorted((p, 1) for p in {s[1] for s in SATELLITES})


if __name__ == "__main__":  # pragma: no cover
    sys.exit(pytest.main([__file__, "-v"]))
