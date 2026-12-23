# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""Two FROM / SELECT shapes that died on a raw Python error.

`FROM (VALUES ...)` with no alias raised a TypeError. `z.*` naming no relation in the
query raised a ValueError on its own and, beside another column, was silently dropped.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import opteryx
from opteryx.exceptions import ColumnNotFoundError
from opteryx.exceptions import IncompatibleTypesError
from opteryx.exceptions import UnexpectedDatasetReferenceError


def _run(sql):
    return list(opteryx.session().execute_to_morsels(sql))


@pytest.mark.parametrize(
    "sql, columns, rows",
    [
        ("SELECT * FROM (VALUES ('a', 1), ('b', 2))", [b"column_1", b"column_2"], 2),
        ("SELECT column_2 FROM (VALUES ('a', 1), ('b', 2)) WHERE column_1 = 'b'", [b"column_2"], 1),
        ("SELECT * FROM (VALUES (1)) UNION ALL SELECT * FROM (VALUES (2))", [b"column_1"], 2),
        ("SELECT v.x, column_1 FROM (VALUES (1)) CROSS JOIN (VALUES (2)) AS v(x)", [b"x", b"column_1"], 1),
    ],
)
def test_values_needs_no_alias(sql, columns, rows):
    morsels = _run(sql)
    assert morsels[0].column_names == columns
    assert sum(m.num_rows for m in morsels) == rows


def test_unnamed_values_errors_show_no_generated_name():
    with pytest.raises(ColumnNotFoundError, match="column0"):
        _run("SELECT * FROM (VALUES ('a')) WHERE column0 > 5")
    with pytest.raises(IncompatibleTypesError) as raised:
        _run("SELECT * FROM (VALUES ('a')) WHERE column_1 > 5")
    assert "column *column_1*" in str(raised.value)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT z.* FROM $planets",
        "SELECT z.*, id FROM $planets AS a",
        "SELECT z.* FROM $planets AS a UNION ALL SELECT id FROM $planets",
        "SELECT id FROM $planets UNION ALL SELECT z.* FROM $planets AS a",
        "SELECT z.* FROM $planets AS a JOIN $planets AS b USING (id)",
        "WITH c AS (SELECT z.* FROM $planets) SELECT * FROM c",
        "SELECT * FROM (SELECT z.* FROM $planets AS a) AS t",
    ],
)
def test_wildcard_over_an_unknown_relation_is_refused(sql):
    with pytest.raises(UnexpectedDatasetReferenceError, match="Dataset `z` is referenced"):
        _run(sql)


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
