"""
`@>`, `@>>` and `@?` with a NULL operand answer a BOOLEAN NULL on every row, wherever
the expression is used. The result had no type, so COUNT and MAX refused it; a WHERE
refused it as "does not produce a true/false result"; and a NULL on the left of `@>` or
`@>>` was refused everywhere.
"""

import os
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import pytest

import opteryx
from opteryx.exceptions import IncorrectTypeError

RELATION = "testdata.astronauts"


def _rows(sql):
    return [tuple(m[i]) for m in opteryx.session().execute_to_morsels(sql) for i in range(len(m))]


@pytest.mark.parametrize(
    "expression",
    [
        "missions @> NULL",
        "missions @>> NULL",
        "missions @> CAST(NULL AS ARRAY<VARCHAR>)",
        "NULL @> missions",
        "NULL @>> missions",
        "CAST(NULL AS ARRAY<VARCHAR>) @> missions",
        "NULL @> ('a', 'b')",
        "NULL @> NULL",
        "name @? NULL",
        "name @? CAST(NULL AS VARCHAR)",
    ],
)
def test_null_operand_is_a_boolean_null(expression):
    total = _rows(f"SELECT COUNT(*) FROM {RELATION}")
    assert _rows(f"SELECT DISTINCT {expression} AS x FROM {RELATION}") == [(None,)]
    assert _rows(f"SELECT COUNT({expression}), MAX({expression}) FROM {RELATION}") == [(0, None)]
    assert _rows(f"SELECT COUNT(x) FROM (SELECT {expression} AS x FROM {RELATION}) AS t") == [(0,)]
    assert _rows(f"SELECT DISTINCT CASE WHEN {expression} THEN 1 ELSE 2 END AS x FROM {RELATION}") == [(2,)]
    assert len(_rows(f"SELECT name FROM {RELATION} ORDER BY {expression}, name LIMIT 3")) == 3
    # a WHERE keeps no row, nor does its negation
    assert _rows(f"SELECT COUNT(*) FROM {RELATION} WHERE {expression}") == [(0,)]
    assert _rows(f"SELECT COUNT(*) FROM {RELATION} WHERE NOT ({expression})") == [(0,)]
    assert _rows(f"SELECT COUNT(*) FROM {RELATION} WHERE ({expression}) IS NULL") == total


APOLLO, GEMINI = "'Apollo 11'", "'Gemini 3'"


@pytest.mark.parametrize(
    "expression, matches",
    [
        (f"missions @> ({APOLLO}, {GEMINI})", 5),
        (f"missions @>> ({APOLLO}, {GEMINI})", 0),
        ("missions @> []", 0),
        ("missions @>> []", 334),
        # merged by the optimizer into `@>`: the answer must not depend on it
        (f"{APOLLO} = ANY(missions) OR {GEMINI} = ANY(missions)", 5),
        (f"{APOLLO} = ANY(missions) OR {GEMINI} = ANY(missions) OR 'z' = ANY(missions)", 5),
        (f"{APOLLO} = ANY(missions) AND {GEMINI} = ANY(missions)", 0),
    ],
)
def test_a_null_array_row_is_null(expression, matches):
    # 357 rows, 23 of them with NULL missions
    assert _rows(f"SELECT COUNT({expression}) FROM {RELATION}") == [(334,)]
    assert _rows(f"SELECT COUNT(*) FROM {RELATION} WHERE {expression}") == [(matches,)]
    assert _rows(f"SELECT COUNT(*) FROM {RELATION} WHERE ({expression}) IS NULL") == [(23,)]


@pytest.mark.parametrize("operator, others", [("@>", 329), ("@>>", 334)])
def test_not_containment_leaves_out_null_arrays(operator, others):
    test = f"missions {operator} ({APOLLO}, {GEMINI})"
    assert _rows(f"SELECT COUNT(*) FROM {RELATION} WHERE NOT ({test})") == [(others,)]


def test_null_operand_beside_other_predicates():
    expected = _rows(f"SELECT COUNT(*) FROM {RELATION} WHERE year = 1962")
    assert expected != [(0,)]
    assert _rows(f"SELECT COUNT(*) FROM {RELATION} WHERE NULL @> missions OR year = 1962") == expected
    assert _rows(f"SELECT COUNT(*) FROM {RELATION} WHERE NULL @> missions AND year = 1962") == [(0,)]


def test_untyped_null_document_is_still_a_type_error():
    with pytest.raises(IncorrectTypeError):
        _rows(f"SELECT NULL @? '$.a' FROM {RELATION}")


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
