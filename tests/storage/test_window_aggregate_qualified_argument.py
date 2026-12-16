# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""An aggregate window whose argument names the source relation by its alias.

window_to_join lowers `agg(e) OVER (PARTITION BY c)` to a grouped copy of the window's
input joined back on c, and re-aliases every relation in that copy. The aggregate was
added to the copy AFTER the re-alias, so a qualified argument (`MAX(fl.score)`) still
named the old alias, which is not in the copy's scope:

    Dataset `fl` is referenced in the query, but it does not appear in a FROM or
    JOIN clause.

Over a view inside a CTE the same failure named the view's minted `$view-XXXX`. Seen
2026-12-16 in the Optyk template (`MAX(...) OVER (PARTITION BY fl.asset_id)` over the
`flaws` view), which had to read the view twice to get round it. An unqualified
argument, COUNT(*), and ranking windows (a different operator) were never affected.
"""

import pytest

import opteryx
from opteryx.connectors import register_workspace
from opteryx.connectors.local_store_connector import LocalStoreConnector

_OWNER_POLICY = [{"pattern": "*", "role": "owner"}]


@pytest.fixture
def session(tmp_path):
    register_workspace("ws", LocalStoreConnector, store_root=str(tmp_path))
    s = opteryx.session(user="olive", access_policies=_OWNER_POLICY)
    for sql in (
        "CREATE TABLE ws.findings (asset_id VARCHAR, score DOUBLE)",
        "INSERT INTO ws.findings VALUES ('a', 1.0), ('a', 2.0), ('b', 3.0), (NULL, 4.0)",
        "CREATE VIEW ws.flaws AS SELECT asset_id, score FROM ws.findings",
    ):
        list(s.execute_to_morsels(sql))
    return s


def _rows(session, sql):
    rows = []
    for morsel in session.execute_to_morsels(sql):
        if morsel is None:
            continue
        data = morsel.to_arrow().to_pydict()
        rows.extend(zip(*data.values()))
    return sorted(rows, key=repr)


_EXPECTED_MAX = sorted([("a", 2.0), ("a", 2.0), ("b", 3.0), (None, 4.0)], key=repr)
_EXPECTED_COUNT = sorted([("a", 2), ("a", 2), ("b", 1), (None, 1)], key=repr)


@pytest.mark.parametrize(
    "sql, expected",
    [
        # over a table, by alias
        (
            "SELECT fl.asset_id, MAX(fl.score) OVER (PARTITION BY fl.asset_id) AS m "
            "FROM ws.findings AS fl",
            _EXPECTED_MAX,
        ),
        # over a view, by alias
        (
            "SELECT fl.asset_id, MAX(fl.score) OVER (PARTITION BY fl.asset_id) AS m "
            "FROM ws.flaws AS fl",
            _EXPECTED_MAX,
        ),
        # over a view, windowed SELECT as its own CTE
        (
            "WITH w AS (SELECT fl.asset_id, MAX(fl.score) OVER (PARTITION BY fl.asset_id) AS m "
            "FROM ws.flaws AS fl) SELECT asset_id, m FROM w",
            _EXPECTED_MAX,
        ),
        # over a view, windowed SELECT as a derived table
        (
            "SELECT d.asset_id, d.m FROM (SELECT fl.asset_id, MAX(fl.score) "
            "OVER (PARTITION BY fl.asset_id) AS m FROM ws.flaws AS fl) AS d",
            _EXPECTED_MAX,
        ),
        # COUNT of a qualified column
        (
            "WITH w AS (SELECT fl.asset_id, COUNT(fl.score) OVER (PARTITION BY fl.asset_id) AS c "
            "FROM ws.flaws AS fl) SELECT asset_id, c FROM w",
            _EXPECTED_COUNT,
        ),
        # COUNT(*) beside a qualified argument, sharing one partition spec
        (
            "WITH w AS (SELECT fl.asset_id, COUNT(*) OVER (PARTITION BY fl.asset_id) AS c, "
            "MAX(fl.score) OVER (PARTITION BY fl.asset_id) AS m FROM ws.flaws AS fl) "
            "SELECT asset_id, c FROM w",
            _EXPECTED_COUNT,
        ),
        # OVER () — the ungrouped lowering
        (
            "SELECT fl.asset_id, MAX(fl.score) OVER () AS m FROM ws.flaws AS fl",
            sorted([("a", 4.0), ("a", 4.0), ("b", 4.0), (None, 4.0)], key=repr),
        ),
        # filtered input: the window sees only the rows WHERE kept
        (
            "SELECT fl.asset_id, MAX(fl.score) OVER (PARTITION BY fl.asset_id) AS m "
            "FROM ws.flaws AS fl WHERE fl.score < 2",
            [("a", 1.0)],
        ),
    ],
)
def test_qualified_aggregate_window_argument(session, sql, expected):
    assert _rows(session, sql) == expected


def test_view_read_once_then_windowed_and_joined(session):
    """The Optyk path_ratings shape: one read of the view, windowed in a CTE, joined back."""
    sql = """
    WITH ranked AS (
        SELECT fl.asset_id, fl.score,
               MAX(fl.score) OVER (PARTITION BY fl.asset_id) AS worst,
               COUNT(*) OVER (PARTITION BY fl.asset_id) AS n
        FROM ws.flaws AS fl
    )
    SELECT asset_id, worst, n FROM ranked WHERE score = worst
    """
    assert _rows(session, sql) == sorted([("a", 2.0, 2), ("b", 3.0, 1), (None, 4.0, 1)], key=repr)
