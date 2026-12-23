"""JsonlNestedExtractionStrategy: `col ->> 'k'` / `col -> 'k'` over a READ_JSONL object
column is read by the scan (rugo's nested walk) instead of materialising the object and
re-parsing it per row.

The strategy may only ever change HOW a value is read, never WHAT it is: every query
here runs with the strategy on and off and must return the same rows. A spy on the rugo
call asserts what was pushed — and, for the shapes that must not be, that it wasn't.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import opteryx
import rugo.rugo_native as rugo_native
from opteryx import config

ROWS = [
    r'{"id":1,"c":{"col":"post","op":"create","x":"plain","n":1},"s":"{\"k\":1}"}',
    r'{"id":2,"c":{"col":"like","op":"create","x":"esc \"q\" \/ \n","n":1.10},"s":"{\"k\":2}"}',
    r'{"id":3,"c":{"col":"post","op":"delete","x":"é","n":1e3},"s":"{}"}',
    r'{"id":4,"c":{"col":"post","op":"create","x":"null","n":-0},"s":"{}"}',
    r'{"id":5,"c":{"col":"repost","op":"update","x":null,"n":true},"s":"{}"}',
    r'{"id":6,"c":{"op":"create","n":false},"s":"{}"}',
    r'{"id":7,"c":{"col":"like","x":{ "a" : 1 , "b":[1,"s"] },"n":0,"o":{"z":"deep"}},"s":"{}"}',
    r'{"id":8,"c":["post","create"],"s":"{}"}',
    r'{"id":9,"c":{"col":"post","op":"create","a.b":"dotted","0":"zero"},"s":"{}"}',
    r'{"id":10,"c":{"col":"post","op":"create","x":"5","n":"5"},"s":"{}"}',
]


@pytest.fixture
def data(tmp_path):
    path = tmp_path / "nested.jsonl"
    path.write_text("\n".join(ROWS) + "\n")
    return f"READ_JSONL('{path}')"


def _run(sql, pushed):
    """Rows of `sql` (sorted by repr) with the strategy on/off, plus what rugo was asked."""
    original_flag = config.features.disable_jsonl_nested_extraction
    # The native JSONL scan's plan-time ParseContext is built by this one call
    # (compiler._compile_jsonl_scan), with exactly the columns/predicates rugo decodes.
    original_prepare = rugo_native.prepare_jsonl_context
    asked = {"columns": set(), "predicates": set()}

    def spy(columns=None, predicates=None, **kwargs):
        asked["columns"].update(columns or [])
        asked["predicates"].update(p[0] for p in predicates or [])
        return original_prepare(columns=columns, predicates=predicates, **kwargs)

    config.features.disable_jsonl_nested_extraction = not pushed
    rugo_native.prepare_jsonl_context = spy
    try:
        rows = []
        for morsel in opteryx.session().execute_to_morsels(sql):
            rows.extend(zip(*[morsel.column(name).to_pylist() for name in morsel.column_names]))
    finally:
        config.features.disable_jsonl_nested_extraction = original_flag
        rugo_native.prepare_jsonl_context = original_prepare
    return sorted(rows, key=repr), asked


def _same_both_ways(sql):
    on, asked = _run(sql, pushed=True)
    off, _ = _run(sql, pushed=False)
    assert on == off
    return on, asked


def test_projection_is_read_by_the_scan(data):
    rows, asked = _same_both_ways(
        f"SELECT id, c ->> 'x' AS tx, c -> 'x' AS jx, c ->> 'n' AS tn, c -> 'n' AS jn FROM {data}"
    )
    assert {"c->>'x'", "c->'x'", "c->>'n'", "c->'n'"} <= asked["columns"]
    assert "c" not in asked["columns"]
    by_id = {row[0]: row[1:] for row in rows}
    assert by_id[4][0] == "null"              # the string "null", not NULL
    assert by_id[5][0] is None                # JSON null
    assert by_id[8] == (None, None, None, None)  # an array has no keys
    assert by_id[2][3] == "1.10"              # numbers keep their source token


def test_filters_on_pushed_columns_push_into_the_reader(data):
    rows, asked = _same_both_ways(
        f"SELECT c ->> 'col' AS col, COUNT(*) AS n FROM {data} "
        "WHERE c ->> 'op' = 'create' GROUP BY col ORDER BY n DESC"
    )
    assert "c->>'op'" in asked["predicates"]
    assert "c" not in asked["columns"]
    assert dict(rows) == {"post": 4, "like": 1, None: 1}  # id 9's key is escaped: still `col`


@pytest.mark.parametrize(
    "condition",
    [
        "c ->> 'x' <> 'plain'",
        "c ->> 'x' < 'm'",
        "c ->> 'x' IN ('plain', 'null', '5')",
        "c ->> 'x' IS NULL",
        "c ->> 'x' IS NOT NULL",
        "c ->> 'n' = '5'",   # the JSON string "5" and nothing else
        "c ->> 'n' = '1.10'",
    ],
)
def test_comparisons_mean_the_same_text(data, condition):
    _same_both_ways(f"SELECT id FROM {data} WHERE {condition}")


def test_one_expression_bound_in_select_and_where(data):
    _same_both_ways(f"SELECT c ->> 'col' AS col FROM {data} WHERE c ->> 'col' IN ('post', 'like')")


def test_raw_object_still_read_when_also_used_whole(data):
    rows, asked = _same_both_ways(f"SELECT id, c, c ->> 'col' AS col FROM {data}")
    assert {"c", "c->>'col'"} <= asked["columns"]


@pytest.mark.parametrize("path", ["a.b", "0", "$.col", "/col", ""])
def test_paths_that_are_not_one_object_key_are_not_pushed(data, path):
    rows, asked = _same_both_ways(f"SELECT id, c ->> '{path}' AS v FROM {data}")
    assert "c" in asked["columns"]
    assert not any("->" in column for column in asked["columns"])


def test_json_text_in_a_varchar_column_is_not_pushed(data):
    # `s` is a STRING holding JSON text: rugo sees a string, not an object.
    rows, asked = _same_both_ways(f"SELECT id, s ->> 'k' AS k FROM {data}")
    assert "s" in asked["columns"]


def test_chained_extraction(data):
    _same_both_ways(f"SELECT id, (c -> 'o') ->> 'z' AS z FROM {data}")


DEEP = [
    r'{"id":1,"c":{"o":{"z":"deep","n":7,"p":{"q":[1,2],"t":"x"}}}}',
    r'{"id":2,"c":{"o":"scalar"}}',
    r'{"id":3,"c":{"o":null}}',
    r'{"id":4,"c":{"o":[{"z":1}]}}',
    r'{"id":5,"c":{}}',
    r'{"id":6,"c":{"o":{"z":null,"p":{"t":"esc \"q\" \/ \n"}}}}',
    r'{"id":7,"c":{"o":"first","o":{"z":"second o"}}}',
    r'{"id":8,"c":{"o":{"z":"a","z":"b"}}}',
    r'{"id":9,"c":{"o":{"p":{"t":{"deep":{"er":true}}}}}}',
    r'{"id":10,"c":{"x":1,"o":{"z":"member after"}}}',
    r'{"id":11,"c":{"o":{"n":5}}}',
    r'{"id":12,"c":{"\u006f":{"z":"escaped key"}}}',
    r'{"id":13,"c":{"o":{"p":{"t":1.10},"n":1e3}}}',
]


@pytest.fixture
def deep(tmp_path):
    path = tmp_path / "deep.jsonl"
    path.write_text("\n".join(DEEP) + "\n")
    return f"READ_JSONL('{path}')"


def test_chains_are_read_by_the_scan(deep):
    """`c -> 'o' ->> 'z'` is one column of the scan: neither `c` nor `c -> 'o'` is read."""
    rows, asked = _same_both_ways(
        f"SELECT id, c->'o'->>'z' AS z, c->'o'->'p'->>'t' AS t, c->'o'->'p'->'q' AS q, "
        f"c->'o'->>'n' AS n, c->'o'->'p'->'t'->'deep'->>'er' AS er FROM {deep}"
    )
    assert {
        "c->'o'->>'z'", "c->'o'->'p'->>'t'", "c->'o'->'p'->'q'", "c->'o'->>'n'",
        "c->'o'->'p'->'t'->'deep'->>'er'",
    } <= asked["columns"]
    assert not {"c", "c->'o'", "c->'o'->'p'"} & asked["columns"]
    by_id = {row[0]: row[1:] for row in rows}
    assert by_id[1] == ("deep", "x", "[1,2]", "7", None)
    for row in (2, 3, 4, 5):                      # a scalar, null, an array, nothing: no keys
        assert by_id[row] == (None,) * 5
    assert by_id[6][:2] == (None, 'esc "q" / \n')
    assert by_id[7][0] is None                    # the FIRST `o` is the one `->` selects
    assert by_id[8][0] == "a"
    assert by_id[9][4] == "true"
    assert by_id[10][0] == "member after"
    assert by_id[11][3] == "5"
    assert by_id[12][0] == "escaped key"
    assert by_id[13][1] == "1.10" and by_id[13][3] == "1e3"   # numbers keep their source token


def test_filters_and_groups_on_chains(deep):
    rows, asked = _same_both_ways(f"SELECT id FROM {deep} WHERE c->'o'->>'z' = 'deep'")
    assert rows == [(1,)]
    assert "c->'o'->>'z'" in asked["predicates"]
    rows, _ = _same_both_ways(f"SELECT id FROM {deep} WHERE c->'o'->'p'->>'t' IS NOT NULL")
    assert [r[0] for r in rows] == [1, 13, 6, 9]   # sorted by repr
    rows, _ = _same_both_ways(
        f"SELECT c->'o'->>'z' AS z, COUNT(*) FROM {deep} GROUP BY c->'o'->>'z'"
    )
    assert dict(rows)[None] == 9   # every row but 1, 8, 10 and 12


def test_text_then_text_is_not_a_chain(data):
    """`(c ->> 'o') ->> 'z'` parses the string `c ->> 'o'` yields: only that is pushed."""
    rows, asked = _same_both_ways(f"SELECT id, (c->>'o')->>'z' AS z FROM {data}")
    assert "c->>'o'" in asked["columns"]
    assert not any(name.startswith("c->>'o'->") for name in asked["columns"])
    assert dict(rows)[7] == "deep"                # the text of an object is JSON, which parses


@pytest.mark.parametrize("spec", ["c->''->>'z'", "c->'o'->>''", "->'o'->>'z'"])
def test_a_chain_with_an_empty_step_is_refused(tmp_path, spec):
    from rugo import jsonl

    with pytest.raises(ValueError, match="non-empty key and sub-key"):
        list(jsonl.read_jsonl(b'{"c":{"o":{"z":1}}}\n', columns=[spec]))


WHOLE = [
    r'{"id":1,"kind":"commit","n":1.10,"flag":true,"c":{"col":"post","o":{"z":"deep"}},"nothing":null,"txt":"null","arr":[1,2]}',
    r'{"id":2,"kind":"identity","c":"scalar"}',
    r'{"id":3,"kind":"esc \"q\" \/ \n","c":null}',
    r'{"id":4}',
    r'{"id":5,"kind":"commit","kind":"second kind","c":{"col":"like"}}',
    r'{"id":6,"k\u0069nd":"escaped key","c":{"col":"post","o":[1]}}',
]


@pytest.fixture
def whole(tmp_path):
    path = tmp_path / "whole.jsonl"
    path.write_text("\n".join(WHOLE) + "\n")
    return f"READ_JSONL('{path}', as_variant => 'data')"


def test_paths_into_the_whole_record_are_read_by_the_scan(whole):
    """`data ->> 'kind'` is a top-level key of the record; `data` itself is not read."""
    rows, asked = _same_both_ways(
        f"SELECT data->>'id' AS id, data->>'kind' AS kind, data->>'n' AS n, data->'flag' AS flag, "
        f"data->'c'->>'col' AS col, data->'c'->'o'->>'z' AS z, data->'c' AS c, "
        f"data->>'nothing' AS nothing, data->>'txt' AS txt, data->'arr' AS arr FROM {whole}"
    )
    assert {"data->>'kind'", "data->'c'->>'col'", "data->'c'->'o'->>'z'", "data->'c'"} <= asked["columns"]
    assert "data" not in asked["columns"]
    by_id = {row[0]: row[1:] for row in rows}
    assert by_id["1"] == ("commit", "1.10", "true", "post", "deep", '{"col":"post","o":{"z":"deep"}}',
                          None, "null", "[1,2]")
    assert by_id["2"][3:6] == (None, None, '"scalar"')      # a string has no keys
    assert by_id["3"][0] == 'esc "q" / \n' and by_id["3"][5] is None
    assert by_id["4"] == (None,) * 9
    assert by_id["5"][0] == "commit"                         # the FIRST `kind`
    assert by_id["6"][0] == "escaped key" and by_id["6"][4] is None


def test_filters_on_whole_record_paths_push_into_the_reader(whole):
    rows, asked = _same_both_ways(f"SELECT data->>'id' AS id FROM {whole} WHERE data->>'kind' = 'commit'")
    assert rows == [("1",), ("5",)]
    assert "data->>'kind'" in asked["predicates"]
    rows, asked = _same_both_ways(
        f"SELECT data->>'id' AS id FROM {whole} WHERE data->'c'->>'col' = 'post' AND data->>'kind' IS NOT NULL"
    )
    assert rows == [("1",), ("6",)]
    rows, _ = _same_both_ways(f"SELECT data->>'kind' AS k, COUNT(*) FROM {whole} GROUP BY data->>'kind'")
    assert dict(rows)["commit"] == 2 and dict(rows)[None] == 1


def test_the_whole_record_beside_a_path_into_it(whole):
    rows, asked = _same_both_ways(f"SELECT data, data->>'kind' AS kind FROM {whole} WHERE data->>'id' = '2'")
    assert rows == [('{"id":2,"kind":"identity","c":"scalar"}', "identity")]
    assert {"data", "data->>'kind'"} <= asked["columns"]


def test_subquery_and_order_and_aggregates(data):
    _same_both_ways(
        f"SELECT col FROM (SELECT c ->> 'col' AS col FROM {data}) AS t WHERE col = 'post'"
    )
    _same_both_ways(f"SELECT id FROM {data} ORDER BY c ->> 'x', id LIMIT 4")
    _same_both_ways(f"SELECT MAX(c ->> 'x'), MIN(c ->> 'col'), COUNT(c ->> 'op') FROM {data}")


def test_count_distinct_star_keeps_every_column(data):
    # `COUNT(DISTINCT *)` dedups on every column in scope — `c` (VARIANT) included, which
    # the engine refuses as a key. Pushed or not, the answer must be that same refusal: had
    # the strategy dropped `c` from the aggregate's columns, the query would silently run.
    from opteryx.exceptions import VariantKeyError

    sql = f"SELECT c ->> 'col' AS col, COUNT(DISTINCT *) FROM {data} GROUP BY col"
    for pushed in (True, False):
        with pytest.raises(VariantKeyError):
            _run(sql, pushed=pushed)
