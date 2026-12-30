"""`INSERT INTO t VALUES ... ORDER BY / LIMIT / OFFSET / FETCH`: the clauses after the VALUES
list were ignored, so every row was written. Local disk, no GCS.

The environment is the OPTIMIZE suite's, imported rather than copied so the two cannot drift.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "..", ".."))

import opteryx  # noqa: E402
from opteryx.exceptions import UnsupportedSyntaxError  # noqa: E402

# The package spelling, for the reason given in test_update_delete_local.py.
from tests.integration.test_optimize_local import TARGET  # noqa: E402
from tests.integration.test_optimize_local import optimize_env  # noqa: E402,F401
from tests.integration.test_optimize_local import pytestmark  # noqa: E402,F401


def _run(statement):
    rows = []
    for morsel in opteryx.session(user="tester").execute_to_morsels(statement):
        rows.extend(morsel.column(morsel.column_names[0]).to_pylist())
    return rows


# The seeded keys are all >= 0, so a negative key is one the statement wrote.
@pytest.mark.parametrize(
    "source,written",
    [
        ("VALUES (-1), (-2), (-3)", [-3, -2, -1]),
        ("VALUES (-1), (-2), (-3) ORDER BY 1 LIMIT 2", [-3, -2]),
        ("VALUES (-1), (-2), (-3) ORDER BY 1 LIMIT 1 OFFSET 1", [-2]),
    ],
)
def test_clauses_on_the_values_are_applied(optimize_env, source, written):
    _run(f"INSERT INTO {TARGET} {source}")
    assert _run(f"SELECT k FROM {TARGET} WHERE k < 0 ORDER BY k") == written


def test_fetch_is_refused_and_nothing_is_written(optimize_env):
    with pytest.raises(UnsupportedSyntaxError, match="\\*\\*FETCH\\*\\*"):
        _run(f"INSERT INTO {TARGET} VALUES (-1), (-2) FETCH FIRST ROW ONLY")
    assert _run(f"SELECT k FROM {TARGET} WHERE k < 0") == []
