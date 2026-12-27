"""CROSS JOIN UNNEST over a VARIANT holding a JSON list - one VARIANT row per item.

The shape is an AWS CloudTrail file: one gzipped JSON document, `{"Records":[{...},...]}`,
read whole by READ_JSONL(..., as_variant => 'file'). The operator
(src/cpp/engine/native_variant_unnest.hpp) is resumable, because one row can hold a whole
file of events. Item i is what `list -> 'i'` yields.
"""

import gzip
import json
import os
import subprocess
import sys

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "..", ".."))

import pytest

import opteryx
from opteryx.exceptions import DataError
from opteryx.exceptions import IncorrectTypeError

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))


def _rows(sql):
    return [m[i] for m in opteryx.session().execute_to_morsels(sql) for i in range(m.num_rows)]


def _event(i, **extra):
    return {
        "eventTime": f"2026-01-01T00:00:{i % 60:02d}Z",
        "eventName": "GetObject" if i % 2 else "PutObject",
        "userIdentity": {"type": "IAMUser", "arn": f"arn:aws:iam::000000000000:user/u{i}"},
        **extra,
    }


@pytest.fixture
def logs(tmp_path):
    """logs(document, ...) writes one .json.gz file per document and returns the relation."""

    def write(*documents):
        for n, document in enumerate(documents):
            text = document if type(document) is str else json.dumps(document, ensure_ascii=False)
            with gzip.open(tmp_path / f"{n}.json.gz", "wt", encoding="utf-8") as f:
                f.write(text)
        return f"READ_JSONL('{tmp_path}/*.json.gz', as_variant => 'file')"

    return write


def _items(relation, select="item", tail=""):
    return _rows(f"SELECT {select} FROM {relation} CROSS JOIN UNNEST(file->'Records') AS item {tail}")


def test_one_row_per_event_across_files(logs):
    src = logs({"Records": [_event(0), _event(1)]}, {"Records": [_event(2)]})
    rows = _rows(
        "SELECT event->>'eventTime' AS at, event->>'eventName' AS action, "
        f"event->'userIdentity'->>'arn' AS who FROM {src} "
        "CROSS JOIN UNNEST(file->'Records') AS event"
    )
    assert sorted(rows) == [
        ("2026-01-01T00:00:00Z", "PutObject", "arn:aws:iam::000000000000:user/u0"),
        ("2026-01-01T00:00:01Z", "GetObject", "arn:aws:iam::000000000000:user/u1"),
        ("2026-01-01T00:00:02Z", "PutObject", "arn:aws:iam::000000000000:user/u2"),
    ]


def test_empty_list_null_and_missing_source_give_no_rows(logs):
    src = logs({"Records": []}, {"Records": None}, {"Other": 1}, {"Records": [{"a": 1}]})
    assert _items(src) == [('{"a":1}',)]


def test_only_empty_lists_give_no_rows(logs):
    src = logs({"Records": []}, {"Records": None})
    assert _items(src) == []
    assert _items(src, "COUNT(*)") == [(0,)]


def test_items_keep_nesting_and_text(logs):
    items = [
        {"o": {"l": [1, [2, {"x": []}]], "e": {}}, "n": None},
        [1, [2, 3], []],
        {"s": 'a "quoted" ],[ }{ , \\ back\\\\slash \n tab\t'},
        {"é": "naïve 日本語 🚀", "k": "]"},
    ]
    got = _items(logs({"Records": items}))
    assert [json.loads(row[0]) for row in got] == items


def test_whitespace_and_escapes_in_the_file(logs):
    src = logs('{ "Records" : [ { "a" : "\\u00e9\\"]" } , { "a" : "\\/" } ] }')
    assert _items(src, "item->>'a'") == [('é"]',), ("/",)]


def test_items_are_what_a_subscript_reads(logs):
    """A null item is a NULL row; a scalar item is its JSON text."""
    src = logs({"Records": [None, 5, 1.50, "x", True, "a string longer than a slot"]})
    subscripts = ", ".join(f"file->'Records'->'{i}'" for i in range(6))
    ((*by_subscript,),) = _rows(f"SELECT {subscripts} FROM {src}")
    assert [row[0] for row in _items(src)] == by_subscript
    assert by_subscript[:4] == [None, "5", "1.5", '"x"']
    assert _items(src, "COUNT(*), COUNT(item)") == [(6, 5)]


@pytest.mark.parametrize(
    "value, kind",
    [('{"a":1}', "object"), ("5", "number"), ('"[1]"', "string"), ("true", "boolean")],
)
def test_a_value_that_is_not_a_list_fails(logs, value, kind):
    src = logs({"Records": [1]}, '{"Records":%s}' % value)
    with pytest.raises(DataError, match="not a JSON list, it is a JSON " + kind):
        _items(src)


def test_a_non_list_type_is_still_refused():
    with pytest.raises(IncorrectTypeError, match="ARRAY, VECTOR or VARIANT"):
        _rows("SELECT x FROM $planets CROSS JOIN UNNEST(name) AS x")


def test_the_source_and_other_columns_repeat(logs):
    src = logs({"Records": [1, 2], "id": "a"}, {"Records": [3], "id": "b"})
    rows = _items(src, "file, file->>'id', file->'Records', item")
    assert sorted((json.loads(f)["id"], i, r, x) for f, i, r, x in rows) == [
        ("a", "a", "[1,2]", "1"), ("a", "a", "[1,2]", "2"), ("b", "b", "[3]", "3"),
    ]
    assert len(_rows(f"SELECT * FROM {src} CROSS JOIN UNNEST(file->'Records') AS item")) == 3


def test_filters_on_the_item_the_source_and_both(logs):
    src = logs({"Records": [_event(i) for i in range(10)], "id": "a"},
               {"Records": [_event(1)], "id": "b"})
    assert _items(src, "COUNT(*)", "WHERE item->>'eventName' = 'GetObject'") == [(6,)]
    assert _items(src, "COUNT(*)", "WHERE file->>'id' = 'a'") == [(10,)]
    assert _items(src, "COUNT(*)", "WHERE item->>'eventName' LIKE 'Get%' "
                                   "AND file->>'id' = 'b'") == [(1,)]
    assert _items(src, "COUNT(*)", "WHERE item IS NULL") == [(0,)]


def test_grouping_distinct_and_limit(logs):
    src = logs({"Records": [_event(i % 4) for i in range(40)]})
    assert sorted(_items(src, "item->>'eventName', COUNT(*)", "GROUP BY item->>'eventName'")) == [
        ("GetObject", 20), ("PutObject", 20),
    ]
    assert len(_items(src, "DISTINCT item->>'eventTime'")) == 4
    assert len(_items(src, tail="LIMIT 7")) == 7


def test_a_list_inside_an_item_unnests_again(logs):
    src = logs({"Records": [{"r": [1, 2]}, {"r": []}, {"r": [3]}]})
    assert _rows(
        f"SELECT r FROM {src} CROSS JOIN UNNEST(file->'Records') AS event "
        "CROSS JOIN UNNEST(event->'r') AS r"
    ) == [("1",), ("2",), ("3",)]


def test_a_literal_list():
    sql = """SELECT x FROM $no_table CROSS JOIN UNNEST('{"r":[1, {"a":2}]}'->'r') AS x"""
    assert _rows(sql) == [("1",), ('{"a":2}',)]


def test_lists_longer_than_one_batch(logs):
    """Every item once, in order, over the batch bound (65,536 rows) and across parents."""
    src = logs({"Records": list(range(150_000))}, {"Records": list(range(150_000, 200_000))})
    assert sorted(int(row[0]) for row in _items(src)) == list(range(200_000))
    assert _items(src, "COUNT(*)") == [(200_000,)]


_PEAK = """
import resource, sys
sys.path.insert(1, sys.argv[1])
import opteryx
rows = 0
for m in opteryx.session().execute_to_morsels(sys.argv[2]):
    rows += m[0][0]
peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
print(rows, peak if sys.platform == "darwin" else peak * 1024)
"""


def _peak(sql):
    done = subprocess.run([sys.executable, "-c", _PEAK, ROOT, sql], cwd=ROOT,
                          capture_output=True, text=True, timeout=120)
    assert done.returncode == 0, done.stderr[-2000:]
    rows, peak = done.stdout.split()
    return int(rows), int(peak)


def test_one_large_list_is_not_copied_per_item(logs):
    """One row holding 40,000 events (~20 MB of text): peak memory is a multiple of the text,
    not of items x text - without the source column and with it. `$.Records` rather than
    `Records` keeps the extraction in the engine, so what is measured is the unnest."""
    src = logs({"Records": [_event(i, pad="x" * 350) for i in range(40_000)]})
    _, base = _peak(f"SELECT COUNT(*) FROM {src} WHERE file->'$.Records' IS NOT NULL")
    for select in ("COUNT(event)", "COUNT(event) + COUNT(file) - COUNT(*)"):
        rows, peak = _peak(
            f"SELECT {select} FROM {src} CROSS JOIN UNNEST(file->'$.Records') AS event"
        )
        assert rows == 40_000
        assert peak - base < 300 << 20, (select, base >> 20, peak >> 20)


if __name__ == "__main__":
    sys.exit(pytest.main([__file__, "-q"]))
