# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
A name two columns of a subquery share is ambiguous to the query reading it. It used to
mean the first of them, without a word.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx
from opteryx.exceptions import AmbiguousIdentifierError

# a.id is 1..9; b.id is NULL but for the last two rows, so the two are never equal
T = "$planets AS a LEFT JOIN $planets AS b ON a.id = b.id + 7"
S = f"(SELECT a.id, b.id, a.name AS n FROM {T})"


def run(sql):
    collected = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        collected.extend(zip(*[morsel.column(name).to_pylist() for name in morsel.column_names]))
    return collected


@pytest.mark.parametrize(
    "sql",
    [
        f"SELECT id FROM {S} AS s",
        f"SELECT s.ID FROM {S} AS s",
        f"SELECT id FROM {S}",
        f"SELECT id FROM (SELECT a.id, b.ID FROM {T}) AS s",
        f"SELECT id FROM (SELECT * FROM {T}) AS s",
        f"SELECT n FROM {S} AS s WHERE id > 1",
        f"SELECT n FROM {S} AS s ORDER BY id",
        f"SELECT COUNT(*) FROM {S} AS s GROUP BY id",
        f"SELECT MAX(id) FROM {S} AS s",
        f"SELECT id FROM (SELECT a.id, b.id FROM {T} UNION ALL SELECT a.id, b.id FROM {T}) AS s",
        f"WITH s AS {S} SELECT id FROM s",
        f"WITH s AS {S} SELECT x.n FROM s AS x INNER JOIN s AS y ON x.id = y.id",
        f"SELECT s.n FROM $planets AS p INNER JOIN {S} AS s ON p.id = s.id",
        f"SELECT s.n FROM $planets AS p INNER JOIN {S} AS s USING (id)",
        f"SELECT s.n FROM (SELECT id FROM $planets) AS p NATURAL JOIN {S} AS s",
        f"SELECT name FROM $planets AS p WHERE EXISTS (SELECT 1 FROM {S} AS s WHERE s.id = p.id)",
        f"SELECT n FROM {S} AS s WHERE EXISTS (SELECT 1 FROM $planets AS p WHERE p.id = s.id)",
    ],
)
def test_reading_the_shared_name_is_refused(sql):
    with pytest.raises(AmbiguousIdentifierError, match="'id' is ambiguous.*distinct name"):
        run(sql)


@pytest.mark.parametrize(
    "sql,expected",
    [
        # the shared name is there but not read
        (f"SELECT COUNT(*) FROM {S} AS s", [(9,)]),
        (f"SELECT n FROM {S} AS s WHERE n = 'Pluto'", [("Pluto",)]),
        # an output takes the name once the subquery's own columns are gone
        (f"SELECT n AS id FROM {S} AS s ORDER BY id LIMIT 1", [("Earth",)]),
        # distinct names given inside, or by the alias
        (f"SELECT x, id FROM (SELECT a.id AS x, b.id FROM {T}) AS s WHERE x = 8", [(8, 1)]),
        (f"SELECT u, v FROM (SELECT a.id, b.id FROM {T}) AS s(u, v) WHERE u = 8", [(8, 1)]),
        # one column under two names, and the one merged column of a USING join
        ("SELECT id, x FROM (SELECT id, id AS x FROM $planets) AS s WHERE id = 3", [(3, 3)]),
        ("SELECT id FROM (SELECT * FROM $planets AS a INNER JOIN $planets AS b USING (id)) AS s WHERE id = 3", [(3,)]),
    ],
)
def test_unambiguous_queries_still_run(sql, expected):
    assert run(sql) == expected


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
