"""CAST(<text> AS VARIANT): JSON text becomes a VARIANT, kept as written."""

import pytest

import opteryx
from opteryx.exceptions import SqlError

_ROWS = (
    "(VALUES (1, '{\"k\":\"a\",\"n\":1.10}'), (2, '{\"k\" 1}'), (3, NULL), (4, '[1, 2]'), (5, '')) "
    "AS t(id, doc)"
)


def _column(sql):
    morsels = opteryx.session().execute_to_morsels(sql)
    values = [m[i][0] for m in morsels for i in range(m.num_rows)]
    return [v.decode() if isinstance(v, bytes) else v for v in values]


def test_text_is_kept_as_written():
    sql = f"SELECT CAST(doc AS VARIANT) AS v FROM {_ROWS} WHERE id IN (1, 3, 4) ORDER BY id"
    assert _column(sql) == ['{"k":"a","n":1.10}', None, "[1, 2]"]


def test_text_that_is_not_json_fails_the_cast():
    with pytest.raises(Exception, match="not valid JSON"):
        _column(f"SELECT doc::VARIANT AS v FROM {_ROWS}")


def test_try_cast_gives_null_exactly_where_is_json_is_false():
    cast = _column(f"SELECT TRY_CAST(doc AS VARIANT) AS v FROM {_ROWS} ORDER BY id")
    is_json = _column(f"SELECT doc IS JSON AS v FROM {_ROWS} ORDER BY id")
    assert cast == ['{"k":"a","n":1.10}', None, None, "[1, 2]", None]
    assert [v is not None for v in cast] == is_json


@pytest.mark.parametrize("source", ["VARCHAR", "NVARCHAR", "VARBINARY"])
def test_every_text_type_can_be_cast_and_read(source):
    sql = f"SELECT CAST(CAST(doc AS {source}) AS VARIANT) ->> 'k' AS v FROM {_ROWS} WHERE id = 1"
    assert _column(sql) == ["a"]


@pytest.mark.parametrize(
    "sql, expected",
    [
        ("SELECT '{\"a\":{\"b\":2}}'::VARIANT -> 'a' ->> 'b' AS v", ["2"]),
        ("SELECT CAST('7' AS VARIANT) AS v", ["7"]),
        ("SELECT CAST(NULL AS VARIANT) AS v", [None]),
        ("SELECT CAST(NULL AS VARIANT) ->> 'a' AS v", [None]),
        ("SELECT TRY_CAST('nope' AS VARIANT) AS v", [None]),
        ("SELECT ('{\"a\":1}'::VARIANT)::VARIANT AS v", ['{"a":1}']),
        ("SELECT CAST('{\"a\":1}'::VARIANT AS VARCHAR) AS v", ['{"a":1}']),
        ("SELECT COUNT(*) AS v FROM $planets WHERE ('{\"a\":\"' || name || '\"}')::VARIANT ->> 'a' = 'Mars'", [1]),
        ("SELECT COUNT(v) AS n FROM (SELECT '1'::VARIANT AS v UNION ALL SELECT CAST(NULL AS VARIANT) AS v) AS u", [1]),
    ],
)
def test_literals_nulls_and_chains(sql, expected):
    assert _column(sql) == expected


@pytest.mark.parametrize("operand", ["id", "gravity", "id = 1", "'2024-01-01'::DATE", "[1, 2]"])
def test_only_text_can_be_cast(operand):
    with pytest.raises(Exception, match="VARIANT"):
        _column(f"SELECT CAST({operand} AS VARIANT) AS v FROM $planets")


def test_json_is_still_not_a_cast_target():
    with pytest.raises(SqlError, match="is not a type"):
        _column("SELECT CAST('1' AS JSON) AS v")


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
