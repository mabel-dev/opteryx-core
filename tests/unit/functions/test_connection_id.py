"""
CONNECTION_ID() is the session's query id as a VARCHAR: the `query_id` the caller
gave the session, otherwise the one the session generated. It used to fold to NULL
in an embedded session (the generated id never reached the execution context) and
to fail planning when a caller supplied an id (a str held in an INT64 literal).
"""

import os
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import opteryx


def _col(session, sql):
    rows = []
    for morsel in session.execute_to_morsels(sql):
        if morsel is not None:
            rows.extend(morsel.column("x").to_pylist())
    return rows


def test_connection_id_is_the_generated_session_id():
    session = opteryx.session()
    assert _col(session, "SELECT CONNECTION_ID() AS x") == [session.query_id]
    assert len(session.query_id) == 32


def test_connection_id_is_the_supplied_query_id():
    session = opteryx.session(query_id="abc123")
    assert _col(session, "SELECT CONNECTION_ID() AS x") == ["abc123"]
    # It is a string, so string functions apply to it.
    assert _col(session, "SELECT UPPER(CONNECTION_ID()) AS x") == ["ABC123"]


def test_connection_id_empty_query_id_is_generated():
    session = opteryx.session(query_id="")
    (value,) = _col(session, "SELECT CONNECTION_ID() AS x")
    assert value == session.query_id and len(value) == 32


def test_connection_id_stable_within_session_distinct_across():
    first = opteryx.session()
    a = _col(first, "SELECT CONNECTION_ID() AS x")
    b = _col(first, "SELECT CONNECTION_ID() AS x FROM $planets WHERE id = 1")
    other = _col(opteryx.session(), "SELECT CONNECTION_ID() AS x")
    assert a == b
    assert a != other


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
