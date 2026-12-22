"""
`x -> a -> b ->> c` is one walk over one parse of `x` (collapse_json_chains).

Each `->` used to render its value to JSON text for the next step to parse again. The
chain now binds as one path, so the answers here must be exactly what stepping gave:
a missing key, a JSON null or a scalar met part-way is NULL, an array index step selects
an element, and a dotted step is its own several tokens. `(x ->> a) ->> b` is NOT a
chain - it parses the string `x ->> a` yields - and must keep doing that.
"""

import json
import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx

DOCS = [
    {"id": 0, "a": {"b": {"c": "deep", "n": 7}, "k": "x", "list": [{"v": 10}, {"v": 20}]}},
    {"id": 1, "a": {"b": None, "k": "y"}},
    {"id": 2, "a": {"b": "scalar"}},
    {"id": 3, "a": None},
    {"id": 4},
    {"id": 5, "a": {"b": {"c": None, "n": 1.50}, "k": "x"}, "s": '{"b": "inside a string"}'},
    {"id": 6, "a": {"b.c": "dotted key", "b": {"c": "real"}}, "0": {"1": "digits"}},
]


def _step(value, key):
    """One `->` step over a parsed value: an object key, or an array index."""
    if type(value) is dict:
        return value.get(key)
    if type(value) is list and key.isdigit() and int(key) < len(value):
        return value[int(key)]
    return None


def _walk(doc, keys):
    for key in keys:
        doc = _step(doc, key)
    return doc


def _text(value):
    """What `->>` yields: a string unquoted, anything else as JSON text, null as NULL."""
    if value is None:
        return None
    return value if type(value) is str else json.dumps(value, separators=(",", ":"))


@pytest.fixture(scope="module")
def source(tmp_path_factory):
    import pyarrow
    import pyarrow.parquet

    path = str(tmp_path_factory.mktemp("chains") / "docs.parquet")
    rows = [json.dumps(d, separators=(",", ":")) for d in DOCS]
    pyarrow.parquet.write_table(
        pyarrow.table({"id": pyarrow.array(range(len(DOCS)), pyarrow.int64()),
                       "j": pyarrow.array(rows, pyarrow.string())}),
        path, use_dictionary=False,
    )
    return f"READ_PARQUET('{path}')"


def _by_id(sql):
    out = {}
    for morsel in opteryx.session().execute_to_morsels(sql):
        names = morsel.column_names
        for row in zip(*[morsel.column(n).to_pylist() for n in names]):
            out[row[0]] = row[1] if len(row) == 2 else row[1:]
    return out


CHAINS = [
    ("j->'a'->>'k'", ["a", "k"]),
    ("j->'a'->'b'->>'c'", ["a", "b", "c"]),
    ("j->'a'->'b'->>'n'", ["a", "b", "n"]),
    ("j->'a'->'list'->'1'->>'v'", ["a", "list", "1", "v"]),
    ("j->'0'->>'1'", ["0", "1"]),
    ("j->'a'->>'zz'", ["a", "zz"]),
]


@pytest.mark.parametrize("sql,keys", CHAINS)
def test_projected_chain(source, sql, keys):
    expected = {d["id"]: _text(_walk(d, keys)) for d in DOCS}
    assert _by_id(f"SELECT id, {sql} AS v FROM {source}") == expected


def test_a_chain_ending_in_json(source):
    got = _by_id(f"SELECT id, j->'a'->'b' AS v FROM {source}")
    assert json.loads(got[0]) == DOCS[0]["a"]["b"]
    assert got[1] is None and got[3] is None and got[4] is None
    assert got[2] == '"scalar"'


def test_a_dotted_step_is_several_tokens(source):
    """`'a.b'` is the path a, then b - so the chain reads a.b.c, not the key "b.c"."""
    assert _by_id(f"SELECT id, j->'a.b'->>'c' AS v FROM {source}")[6] == "real"
    assert _by_id(f"SELECT id, j->'a'->>'b.c' AS v FROM {source}")[6] == "real"


def test_text_then_text_is_not_a_chain(source):
    """`(j ->> 's') ->> 'b'` parses the string; `j -> 's' ->> 'b'` finds a scalar."""
    assert _by_id(f"SELECT id, (j->>'s')->>'b' AS v FROM {source}")[5] == "inside a string"
    assert _by_id(f"SELECT id, j->'s'->>'b' AS v FROM {source}")[5] is None


def test_chain_in_a_filter(source):
    assert sorted(_by_id(f"SELECT id, 1 AS v FROM {source} WHERE j->'a'->>'k' = 'x'")) == [0, 5]
    assert sorted(_by_id(f"SELECT id, 1 AS v FROM {source} WHERE j->'a'->'b'->>'c' IS NULL")) == [1, 2, 3, 4, 5]


def test_two_chains_in_a_filter_share_a_parse(source):
    """Two chains over one column fuse; a mixed plain path and chain do too."""
    where = "j->'a'->>'k' = 'x' AND j->'a'->'b'->>'n' = '7'"
    assert sorted(_by_id(f"SELECT id, 1 AS v FROM {source} WHERE {where}")) == [0]
    where = "j->>'id' = '6' OR j->'a'->'b'->>'c' = 'deep'"
    assert sorted(_by_id(f"SELECT id, 1 AS v FROM {source} WHERE {where}")) == [0, 6]


def test_a_step_the_stream_already_carries_is_loaded(source):
    """The inner step is a column of the subquery and `j` is gone above it."""
    sql = f"SELECT id, a->'b'->>'c' AS v FROM (SELECT id, j->'a' AS a FROM {source}) AS t"
    assert _by_id(sql) == {d["id"]: _text(_walk(d, ["a", "b", "c"])) for d in DOCS}
    sql = f"SELECT id, 1 AS v FROM (SELECT id, j->'a' AS a FROM {source}) AS t WHERE a->>'k' = 'y'"
    assert sorted(_by_id(sql)) == [1]


def test_an_invalid_document_still_fails(tmp_path):
    import pyarrow
    import pyarrow.parquet

    path = str(tmp_path / "bad.parquet")
    pyarrow.parquet.write_table(pyarrow.table({"j": pyarrow.array(['{"a":{"b":1}}', "{nope"])}), path)
    with pytest.raises(Exception, match="invalid JSON at row 1"):
        for _ in opteryx.session().execute_to_morsels(f"SELECT j->'a'->>'b' FROM READ_PARQUET('{path}')"):
            pass


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
