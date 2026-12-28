"""A step that produced no rows still hands on each column's full type: a DECIMAL's
scale, a TIMESTAMP's unit, an ARRAY's element (CORE-100, CORE-102)."""

import os
import sys

import pyarrow as pa
import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx

COMPUTED = {
    "decimal": "CAST(id AS DECIMAL(9,2))",
    "timestamp": "CAST('2024-01-01' AS TIMESTAMP)",
    "array": "SPLIT(name, 'a')",
}


def _table(sql):
    morsels = [m for m in opteryx.session().execute_to_morsels(sql) if m is not None]
    return pa.concat_tables([m.to_arrow() for m in morsels])


@pytest.mark.parametrize("join", ["LEFT", "RIGHT", "FULL OUTER"])
@pytest.mark.parametrize(
    "kind, shape",
    # no ("array", "distinct"): the engine refuses DISTINCT over an ARRAY
    [("decimal", "distinct"), ("timestamp", "distinct")] + [(k, "top_n") for k in COMPUTED],
)
def test_outer_join_to_an_empty_subquery(kind, shape, join):
    distinct, tail = ("DISTINCT ", "") if shape == "distinct" else ("", " ORDER BY id LIMIT 5")
    empty = (
        f"(SELECT {distinct}id AS k, {COMPUTED[kind]} AS v FROM $planets WHERE id > 999{tail}) AS b"
    )
    planets = "$planets AS p"
    left, right = (empty, planets) if join == "RIGHT" else (planets, empty)
    table = _table(f"SELECT p.id, b.v FROM {left} {join} JOIN {right} ON p.id = b.k")
    assert table.num_rows == 9
    assert table.column("v").null_count == 9


@pytest.mark.parametrize(
    "sql, element",
    [
        ("SELECT SPLIT(name, 'a') AS v FROM $planets WHERE id > 999", "string"),
        ("SELECT id, ARRAY_AGG(id) AS v FROM $planets WHERE id > 999 GROUP BY id", "int8"),
        ("SELECT missions AS v FROM testdata.astronauts WHERE year > 9999", "string"),
    ],
)
def test_no_rows_array_column_converts_to_arrow(sql, element):
    table = _table(sql)
    assert table.num_rows == 0
    populated = _table(sql.replace("> 9999", "> 0").replace("> 999", "> 0"))
    assert table.schema.field("v").type == populated.schema.field("v").type
    assert element in str(table.schema.field("v").type)


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
