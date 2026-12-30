# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
ORDER BY over `SELECT t.*`. An unqualified name was refused as a duplicate column, and a
position counted `t.*` as one column: `SELECT t.*, z ... ORDER BY 2` sorted by z.

Every assertion is on row ORDER, so no result here may be sorted before comparing.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx
from opteryx.exceptions import AmbiguousIdentifierError
from opteryx.exceptions import UnsupportedSyntaxError

P = "(SELECT id, name FROM $planets WHERE id < 4) AS p"  # 1 Mercury, 2 Venus, 3 Earth
Q = "(SELECT id, name AS nm FROM $planets WHERE id < 3) AS q"


def run(sql):
    """(column names, the first column of every row, in the order delivered)"""
    names, first = None, []
    for morsel in opteryx.session().execute_to_morsels(sql):
        names = [name.decode() for name in morsel.column_names]
        first.extend(morsel.column(morsel.column_names[0]).to_pylist())
    return names, first


@pytest.mark.parametrize(
    "sql,names,expected",
    [
        # by name
        (f"SELECT p.* FROM {P} ORDER BY id DESC", ["id", "name"], [3, 2, 1]),
        (f"SELECT p.* FROM {P} ORDER BY name, id", ["id", "name"], [3, 1, 2]),
        (f"SELECT DISTINCT p.* FROM {P} ORDER BY id DESC", ["id", "name"], [3, 2, 1]),
        (f"SELECT s.* FROM (SELECT p.* FROM {P} ORDER BY id DESC LIMIT 2) AS s ORDER BY id", ["id", "name"], [2, 3]),
        (f"SELECT p.* FROM {P} QUALIFY ROW_NUMBER() OVER (ORDER BY id DESC) < 3 ORDER BY id", ["id", "name"], [2, 3]),
        (f"SELECT p.*, q.nm FROM {P} INNER JOIN {Q} ON p.id = q.id ORDER BY name DESC", ["id", "name", "nm"], [2, 1]),
        # a sort key the wildcard does not include is still carried, and not returned
        (f"SELECT p.* FROM {P} INNER JOIN {Q} ON p.id = q.id ORDER BY nm DESC", ["id", "name"], [2, 1]),
        # by position, counting the columns the wildcard expands to
        (f"SELECT p.* FROM {P} ORDER BY 1 DESC", ["id", "name"], [3, 2, 1]),
        (f"SELECT p.* FROM {P} ORDER BY 2", ["id", "name"], [3, 1, 2]),
        (f"SELECT p.*, 0 - id AS z FROM {P} ORDER BY 2", ["id", "name", "z"], [3, 1, 2]),
        (f"SELECT p.*, 0 - id AS z FROM {P} ORDER BY 3 DESC", ["id", "name", "z"], [1, 2, 3]),
        (f"SELECT DISTINCT p.* FROM {P} ORDER BY 2", ["id", "name"], [3, 1, 2]),
        (f"SELECT p.* FROM {P} INNER JOIN {Q} ON p.id = q.id ORDER BY 2 DESC", ["id", "name"], [2, 1]),
        (f"SELECT * EXCEPT (id) FROM {P} ORDER BY 1 DESC", ["name"], ["Venus", "Mercury", "Earth"]),
    ],
)
def test_order(sql, names, expected):
    assert run(sql) == (names, expected)


@pytest.mark.parametrize(
    "sql,error,match",
    [
        (f"SELECT p.* FROM {P} ORDER BY 3", UnsupportedSyntaxError, "position 3 is out of range.*has 2 column"),
        (f"SELECT p.*, id AS z FROM {P} ORDER BY 4", UnsupportedSyntaxError, "position 4 is out of range.*has 3 column"),
        (f"SELECT p.* FROM {P} ORDER BY 0", UnsupportedSyntaxError, "position 0 is out of range"),
        (f"SELECT p.* FROM {P} INNER JOIN {Q} ON p.id = q.id ORDER BY id", AmbiguousIdentifierError, "ambiguous"),
        (f"SELECT DISTINCT p.* FROM {P} INNER JOIN {Q} ON p.id = q.id ORDER BY nm", UnsupportedSyntaxError, "SELECT DISTINCT"),
        ("SELECT DISTINCT name FROM $planets ORDER BY id", UnsupportedSyntaxError, "SELECT DISTINCT"),
    ],
)
def test_refused(sql, error, match):
    with pytest.raises(error, match=match):
        run(sql)


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
