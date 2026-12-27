"""
Two JSON fixes.

1. JSONB_OBJECT_KEYS returns ARRAY<NVARCHAR>. Its elements were tagged VARIANT (JSON
   text) while holding bare keys, so a key could be neither compared, ordered by, nor
   read: `keys[0] = 'name'` was refused and `keys[0] -> 'x'` raised "invalid JSON".
2. `(doc -> 'a') @? 'b'` parses `doc` once. The `->` steps ride with the path, and where
   they select nothing (or JSON null) the answer is still NULL, as `NULL @? 'b'` is - not
   FALSE, which only an existing document without the key gives.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx


def _rows(sql):
    rows = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        rows.extend(zip(*[morsel.column(name).to_pylist() for name in morsel.column_names]))
    return rows


def test_a_key_compares_orders_and_groups_as_text():
    doc = """'{"name": 1, "b": 2, "name2": 3}'"""
    assert _rows(f"SELECT JSONB_OBJECT_KEYS({doc})[0] = 'name' AS same") == [(True,)]
    assert _rows(f"SELECT k FROM (SELECT JSONB_OBJECT_KEYS({doc})[1] AS k) AS t ORDER BY k") == [("b",)]
    assert _rows(f"SELECT k, COUNT(*) FROM (SELECT JSONB_OBJECT_KEYS({doc})[0] AS k) AS t GROUP BY k") == [
        ("name", 1)]
    assert _rows(f"SELECT JSONB_OBJECT_KEYS({doc}) AS ks") == [(["name", "b", "name2"],)]


DOCS = [
    (1, '{"a":{"b":1,"c":{"d":2}}}'),
    (2, '{"a":null}'),
    (3, '{"x":1}'),
    (4, '{"a":"text"}'),
    (5, '{"a":{"b":null}}'),
    (6, None),
    (7, '{"a":[{"b":1}]}'),
]


@pytest.fixture(scope="module", params=[False, True], ids=["plain", "dictionary"])
def docs(request, tmp_path_factory):
    import pyarrow
    import pyarrow.parquet

    path = str(tmp_path_factory.mktemp("exists") / "docs.parquet")
    repeat = 50 if request.param else 1   # few distinct documents: the scan keeps them compressed
    pyarrow.parquet.write_table(
        pyarrow.table({"id": pyarrow.array([i for i, _ in DOCS] * repeat, pyarrow.int64()),
                       "j": pyarrow.array([d for _, d in DOCS] * repeat, pyarrow.string())}),
        path, use_dictionary=request.param,
    )
    return f"READ_PARQUET('{path}')"


def _by_id(sql):
    return dict(set(_rows(sql)))


def test_exists_over_a_chain_keeps_null_apart_from_false(docs):
    got = _by_id(f"SELECT id, (j -> 'a') @? 'b' AS e FROM {docs}")
    assert got == {1: True, 2: None, 3: None, 4: False, 5: True, 6: None, 7: False}


def test_exists_over_a_longer_chain(docs):
    got = _by_id(f"SELECT id, (j -> 'a' -> 'c') @? 'd' AS e FROM {docs}")
    assert got == {1: True, 2: None, 3: None, 4: None, 5: None, 6: None, 7: None}
    got = _by_id(f"SELECT id, (j -> 'a') @? '$.c.d' AS e FROM {docs}")
    assert got == {1: True, 2: None, 3: None, 4: False, 5: False, 6: None, 7: False}


def test_not_exists_over_a_chain(docs):
    """NULL is not TRUE under NOT either: only a document without the key passes."""
    assert sorted(set(_rows(f"SELECT id FROM {docs} WHERE NOT ((j -> 'a') @? 'b')"))) == [(4,), (7,)]
    assert sorted(set(_rows(f"SELECT id FROM {docs} WHERE (j -> 'a') @? 'b'"))) == [(1,), (5,)]
    assert sorted(set(_rows(f"SELECT id FROM {docs} WHERE ((j -> 'a') @? 'b') IS NULL"))) == [
        (2,), (3,), (6,)]


def test_exists_with_no_chain_is_unchanged(docs):
    got = _by_id(f"SELECT id, j @? 'a' AS e FROM {docs}")
    assert got == {1: True, 2: True, 3: False, 4: True, 5: True, 6: None, 7: True}


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
