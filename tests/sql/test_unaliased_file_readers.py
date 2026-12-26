"""
A file read without an alias can be a leg of a set operation or a join.

Both collect the names of their legs' relations while the plan is being built, so the
reader has to have a name by then: named at bind, UNION raised `KeyError: ()` and
JOIN ... USING said the column was missing.
"""

import pytest

import opteryx

PLANETS = "READ_PARQUET('testdata/planets/planets.parquet')"


def _rows(sql):
    rows = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        rows.extend(zip(*[morsel.column(name).to_pylist() for name in morsel.column_names]))
    return sorted(rows)


IDS = [(i,) for i in range(1, 10)]


@pytest.mark.parametrize("left", [PLANETS, f"{PLANETS} AS a", "$planets"])
@pytest.mark.parametrize("right", [PLANETS, f"{PLANETS} AS b", "$planets"])
@pytest.mark.parametrize(
    "operator, expected",
    [("UNION ALL", sorted(IDS * 2)), ("UNION", IDS), ("INTERSECT", IDS), ("EXCEPT", [])],
)
def test_set_operation(left, right, operator, expected):
    assert _rows(f"SELECT id FROM {left} {operator} SELECT id FROM {right}") == expected


@pytest.mark.parametrize(
    "sql, expected",
    [
        (f"SELECT id FROM {PLANETS} UNION ALL SELECT id FROM {PLANETS} UNION ALL SELECT id FROM {PLANETS}", 27),
        (f"SELECT * FROM {PLANETS} UNION ALL SELECT * FROM {PLANETS}", 18),
        (f"SELECT * FROM (SELECT id FROM {PLANETS} UNION ALL SELECT id FROM {PLANETS}) AS t", 18),
        (f"WITH c AS (SELECT id FROM {PLANETS}) SELECT id FROM c UNION ALL SELECT id FROM c", 18),
        (f"WITH c AS (SELECT id FROM {PLANETS}) SELECT x.id FROM c AS x INNER JOIN c AS y ON x.id = y.id", 9),
        (f"SELECT id FROM {PLANETS} INNER JOIN {PLANETS} USING (id)", 9),
    ],
)
def test_row_counts(sql, expected):
    assert len(_rows(sql)) == expected


@pytest.mark.parametrize(
    "function, name, content",
    [("READ_CSV", "f.csv", "id\n1\n2\n"), ("READ_JSONL", "f.jsonl", '{"id": 1}\n{"id": 2}\n')],
)
def test_other_readers(tmp_path, function, name, content):
    (tmp_path / name).write_text(content)
    leg = f"SELECT id FROM {function}('{tmp_path / name}')"
    assert _rows(f"{leg} UNION ALL {leg}") == [(1,), (1,), (2,), (2,)]
