# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
A file can hold both `Id` and `id`. A reference means the one spelled exactly so; every
one of them used to read whichever came first. Without such a clash, case is ignored.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx
from opteryx.exceptions import SqlError

ROWS = '{"Id":3,"id":10,"v":"a"}\n{"Id":1,"id":30,"v":"b"}\n{"Id":2,"id":20,"v":"b"}\n'


@pytest.fixture(scope="module")
def run(tmp_path_factory):
    path = tmp_path_factory.mktemp("case") / "both.jsonl"
    path.write_text(ROWS)

    def _run(sql):
        collected = []
        for relation in ("f", "g"):
            sql = sql.replace(f"<{relation}>", f"READ_JSONL('{path}') AS {relation}")
        for morsel in opteryx.session().execute_to_morsels(sql):
            collected.extend(zip(*[morsel.column(n).to_pylist() for n in morsel.column_names]))
        return collected

    return _run


@pytest.mark.parametrize(
    "sql, expected",
    [
        ("SELECT id FROM <f> ORDER BY id", [(10,), (20,), (30,)]),
        ("SELECT Id FROM <f> ORDER BY Id", [(1,), (2,), (3,)]),
        ("SELECT ID FROM <f> ORDER BY ID", [(1,), (2,), (3,)]),  # neither: the first
        ("SELECT id, Id FROM <f> ORDER BY id", [(10, 3), (20, 2), (30, 1)]),
        ("SELECT Id FROM <f> ORDER BY id", [(3,), (2,), (1,)]),
        ("SELECT v FROM <f> ORDER BY id DESC", [("b",), ("b",), ("a",)]),
        ("SELECT Id + 1 AS b FROM <f> ORDER BY id + 1", [(4,), (3,), (2,)]),
        ("SELECT id + 1, Id + 1 FROM <f> ORDER BY id", [(11, 4), (21, 3), (31, 2)]),
        ("SELECT Id FROM <f> WHERE id = 30", [(1,)]),
        ("SELECT id FROM <f> WHERE Id = 1", [(30,)]),
        ("SELECT SUM(id), SUM(Id) FROM <f>", [(60, 6)]),
        ("SELECT v, SUM(Id) FROM <f> GROUP BY v ORDER BY SUM(id) DESC", [("b", 3), ("a", 3)]),
        ("SELECT id, Id, COUNT(*) FROM <f> GROUP BY id, Id ORDER BY id", [(10, 3, 1), (20, 2, 1), (30, 1, 1)]),
        ("SELECT Id, MAX(id) AS m FROM <f> GROUP BY Id HAVING MAX(id) < 15", [(3, 10)]),
        (
            "SELECT v, SUM(id) AS a, SUM(Id) AS b, SUM(SUM(id)) OVER () AS c, "
            "SUM(SUM(Id)) OVER () AS d FROM <f> GROUP BY v ORDER BY v",
            [("a", 10, 3, 60, 6), ("b", 50, 3, 60, 6)],
        ),
        ("SELECT * EXCEPT (id) FROM <f>", [(3, "a"), (1, "b"), (2, "b")]),
        ("SELECT f.* EXCEPT (id) FROM <f> ORDER BY Id", [(1, "b"), (2, "b"), (3, "a")]),
        ("SELECT f.* EXCEPT (Id) FROM <f> ORDER BY id", [(10, "a"), (20, "b"), (30, "b")]),
        ("SELECT f.id, g.Id FROM <f> INNER JOIN <g> ON f.id = g.id ORDER BY f.id", [(10, 3), (20, 2), (30, 1)]),
        ("SELECT id, f.Id, g.Id FROM <f> INNER JOIN <g> USING (id) ORDER BY id", [(10, 3, 3), (20, 2, 2), (30, 1, 1)]),
        ("SELECT id FROM (SELECT * FROM <f>) AS s ORDER BY id", [(10,), (20,), (30,)]),
        ("SELECT Id FROM (SELECT * FROM <f>) AS s ORDER BY id", [(3,), (2,), (1,)]),
    ],
)
def test_the_exact_spelling_wins(run, sql, expected):
    assert run(sql) == expected


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT Id FROM <f> GROUP BY id",
        "SELECT v FROM <f> GROUP BY v, id + 1 HAVING Id + 1 > 2",
        "SELECT id, SUM(SUM(id)) OVER () AS d FROM <f> GROUP BY Id",
        "SELECT DISTINCT Id FROM <f> ORDER BY id",
        "SELECT Id FROM (SELECT Id, id FROM <f>) AS s GROUP BY id",
        "SELECT ID FROM (SELECT * FROM <f>) AS s",
    ],
)
def test_the_other_column_is_never_read_instead(run, sql):
    with pytest.raises(SqlError):
        run(sql)


@pytest.mark.parametrize(
    "sql, expected",
    [
        ("SELECT V FROM <f> GROUP BY v HAVING V = 'a'", [("a",)]),
        ("SELECT DISTINCT V FROM <f> ORDER BY v", [("a",), ("b",)]),
        ("SELECT DISTINCT UPPER(V) FROM <f> ORDER BY UPPER(v)", [("A",), ("B",)]),
        ("SELECT UPPER(v) AS u FROM <f> GROUP BY UPPER(V) HAVING UPPER(v) = 'A'", [("A",)]),
        (
            "SELECT V, COUNT(*) AS n, SUM(COUNT(*)) OVER () AS t FROM <f> GROUP BY v ORDER BY v",
            [("a", 1, 3), ("b", 2, 3)],
        ),
        ("SELECT MAX(V), MAX(v) AS m FROM <f>", [("b", "b")]),
    ],
)
def test_case_is_ignored_without_a_clash(run, sql, expected):
    assert run(sql) == expected


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
