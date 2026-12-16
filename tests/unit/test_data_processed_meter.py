# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""The `data_processed` billing meter records dense LOGICAL bytes.

The commercial definition is the logical uncompressed bytes entering the
system: a zstd column bills its uncompressed bytes, a dictionary-encoded column
bills the equivalent dense bytes. The meter used to be `bytes_fetched` — the
COMPRESSED volume the rugo IO pipeline measured at transfer — which differs
from that definition by the whole compression ratio.

See opteryx/planner/data_processed.py for the definition and the plan-time
ruling these tests pin.
"""

import os
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import pytest

import opteryx
from opteryx.compiled.structures.memory_pool import flush_chunk_cache
from opteryx.managers.billing import BillingEventType
from opteryx.planner.data_processed import MINIMUM_BILLED_BYTES


def _run(sql: str):
    """Execute `sql` to exhaustion, return its telemetry."""
    session = opteryx.session()
    for _ in session.execute_to_morsels(sql):
        pass
    return session._telemetry


def test_meter_is_not_the_compressed_fetch_volume():
    """The regression this whole change exists for.

    A real parquet scan is compressed on disk, so the logical figure has to
    come out ABOVE the fetched one. Equality would mean the meter had silently
    gone back to reporting `bytes_fetched`.
    """
    # A chunk cache hit fetches nothing, so an earlier test's read of this file
    # would leave nothing to compare against - read it cold.
    flush_chunk_cache()
    telemetry = _run("SELECT * FROM testdata.astronauts")

    logical = telemetry.read_bytes
    fetched = telemetry._reading.get("io_bytes_fetched", 0)

    assert fetched > 0, "no IO measured — the scan did not read the file"
    assert logical > fetched, (
        f"logical bytes ({logical:,}) must exceed compressed bytes off storage "
        f"({fetched:,}); equal means the meter is reporting bytes_fetched again"
    )


def test_meter_is_dense_for_a_fixed_width_column():
    """A fixed-width column's dense size is exactly rows * itemsize.

    No estimation is involved, so this is an equality, not a bound — and it is
    the assertion that fails if the source order ever goes back to preferring
    the parquet footer's encoded size over the native width table.
    """
    # $planets.id is INT8 over 9 rows.
    session = opteryx.session()
    for _ in session.execute_to_morsels("SELECT id FROM $planets"):
        pass
    assert session._telemetry.read_bytes == 9 * 1


def test_projection_narrows_the_meter():
    """Only the columns the query REFERENCES are billed."""
    wide = _run("SELECT * FROM testdata.astronauts").read_bytes
    narrow = _run("SELECT name FROM testdata.astronauts").read_bytes

    assert 0 < narrow < wide


def test_a_predicate_does_not_reduce_the_meter():
    """Bytes ENTERING the system, so a filter that discards rows after they
    are read changes nothing. The scan's own statistics are narrowed by
    predicate selectivity on the way up the plan, which is exactly why the
    meter reads `scan_base_statistics` rather than `node.statistics`.
    """
    unfiltered = _run("SELECT id FROM $planets").read_bytes
    filtered = _run("SELECT id FROM $planets WHERE id > 6").read_bytes

    assert filtered == unfiltered


def test_a_filter_only_column_is_billed():
    """A column read solely to evaluate a predicate still enters the system."""
    projection_only = _run("SELECT id FROM $planets").read_bytes
    plus_predicate = _run(
        "SELECT id FROM $planets WHERE mean_temperature > 0"
    ).read_bytes

    assert plus_predicate > projection_only


def test_a_zero_projection_scan_bills_its_predicate_column_only():
    """`COUNT(*)` with a pushed predicate reads ONE column, not the schema.

    Projection pushdown empties the scan's column list for a `COUNT(*)`, and
    the referenced-column set used to bail on that empty projection before it
    read the predicates — so the read set could not be established and every
    column in the schema was costed. A filtered `COUNT(*)` billed exactly what
    `SELECT *` billed, for a read of one column.
    """
    whole = _run("SELECT * FROM testdata.astronauts").read_bytes
    one_column = _run("SELECT name FROM testdata.astronauts").read_bytes
    count_star = _run(
        "SELECT COUNT(*) FROM testdata.astronauts WHERE name = 'x'"
    ).read_bytes

    assert count_star == one_column, (
        f"filtered COUNT(*) billed {count_star:,}; the one column its predicate "
        f"reads is {one_column:,} and the whole 19-column relation is {whole:,}"
    )


def test_explain_bills_nothing():
    """EXPLAIN plans the query and describes it. Nothing is read or billed."""
    telemetry = _run("EXPLAIN SELECT * FROM testdata.astronauts")
    assert telemetry.read_bytes == 0
    assert telemetry.billing_bytes == 0


def test_one_row_reads_nothing_and_bills_the_minimum():
    """`$one_row` is the planner's stand-in for a statement with no FROM, and
    for a statistics-only answer. Nothing is read to produce it — but it is a
    dataset the plan scans, so it bills the per-dataset minimum."""
    for sql in ("SELECT 1", "SELECT COUNT(*) FROM testdata.astronauts"):
        telemetry = _run(sql)
        assert telemetry.read_bytes == 0, sql
        assert telemetry.billing_bytes == MINIMUM_BILLED_BYTES, sql


def test_a_small_scan_bills_the_minimum():
    """Under the minimum, a dataset bills the minimum; read_bytes stays honest."""
    telemetry = _run("SELECT id FROM $planets")
    assert telemetry.read_bytes == 9
    assert telemetry.billing_bytes == MINIMUM_BILLED_BYTES


def test_the_minimum_is_per_dataset_not_per_query():
    """Each distinct dataset bills at least the minimum, so a join of two small
    datasets bills two minimums."""
    joined = _run("SELECT * FROM testdata.astronauts CROSS JOIN $planets")
    assert joined.billing_bytes == 2 * MINIMUM_BILLED_BYTES


def test_the_minimum_is_per_dataset_not_per_read():
    """A relation read more than once bills its minimum once; the per-scan
    figures still sum to the bill, the first scan carrying the minimum."""
    single = _run("SELECT id FROM $planets")
    union = _run("SELECT id FROM $planets UNION ALL SELECT id FROM $planets")
    assert union.read_bytes == 2 * single.read_bytes
    assert union.billing_bytes == MINIMUM_BILLED_BYTES
    per_scan = sorted(union._reading["billing_bytes_by_scan"].values())
    assert per_scan == [single.read_bytes, MINIMUM_BILLED_BYTES - single.read_bytes]
    assert sum(per_scan) == union.billing_bytes

    self_join = _run("SELECT * FROM $planets AS a INNER JOIN $planets AS b ON a.id = b.id")
    assert self_join.billing_bytes == MINIMUM_BILLED_BYTES


def test_a_generator_bills_the_minimum():
    """GENERATE_SERIES / VALUES / FAKE read nothing from storage, but they are
    work the platform runs, so each bills the minimum."""
    telemetry = _run("SELECT * FROM GENERATE_SERIES(1, 10)")
    assert telemetry.read_bytes == 0
    assert telemetry.billing_bytes == MINIMUM_BILLED_BYTES


@pytest.mark.parametrize(
    "sql",
    ["SHOW COLUMNS FROM $planets", "SHOW VARIABLES", "SHOW FUNCTIONS"],
)
def test_show_bills_nothing(sql):
    """SHOW reports; it bills zero even where it scans (SHOW COLUMNS reads the
    relation it describes, SHOW VARIABLES scans `$variables`)."""
    assert _run(sql).billing_bytes == 0


def test_a_batch_bills_each_statement():
    """The minimum applies per statement; a batch bills the sum."""
    assert _run("SELECT 1; SELECT 2").billing_bytes == 2 * MINIMUM_BILLED_BYTES


def test_a_large_scan_bills_what_it_reads():
    """Above the minimum, billed and read are the same number."""
    import opteryx.planner.data_processed as data_processed

    original = data_processed.MINIMUM_BILLED_BYTES
    data_processed.MINIMUM_BILLED_BYTES = 1
    try:
        telemetry = _run("SELECT * FROM testdata.astronauts")
    finally:
        data_processed.MINIMUM_BILLED_BYTES = original
    assert telemetry.billing_bytes == telemetry.read_bytes > 0


@pytest.mark.parametrize(
    "statement_type, billed",
    [
        ("Query", MINIMUM_BILLED_BYTES),
        ("Analyze", MINIMUM_BILLED_BYTES),
        ("CreateView", MINIMUM_BILLED_BYTES),
        ("GrantAccess", MINIMUM_BILLED_BYTES),
        ("Explain", 0),
        ("Set", 0),
        ("ShowColumns", 0),
        ("ShowGrantsOn", 0),
    ],
)
def test_statement_type_decides_whether_a_statement_bills(statement_type, billed):
    """DDL bills at least the minimum even with no scan in its plan; EXPLAIN,
    SHOW and SET bill nothing. Exercised on a scan-free plan so only the
    statement floor is in play."""
    from opteryx.planner.data_processed import measure_data_processed

    captured = {}
    import opteryx.planner.data_processed as data_processed

    original = data_processed.record_data_processed

    def capture(telemetry, plan, shared_ctes=None, statement_type=None, **kwargs):
        captured["plan"] = plan
        return original(telemetry, plan, shared_ctes, statement_type, **kwargs)

    data_processed.record_data_processed = capture
    try:
        # ANALYZE plans to a lone Analyze node (no scan) before it is refused
        # for this storage backend - the plan is what is needed here.
        try:
            _run("ANALYZE TABLE $planets")
        except Exception:
            pass
    finally:
        data_processed.record_data_processed = original

    assert measure_data_processed(captured["plan"], None, statement_type) == (0, billed)


def test_a_shared_cte_is_billed_once():
    """A CTE referenced twice executes ONCE (its body is materialized off to
    the side, and its scans are not in the main plan graph). Billing it twice
    would charge for a read that never happens; billing it zero — the failure
    mode if the shared_ctes walk is dropped — would charge for none of it.
    """
    # The body's projection is narrowed to the column the outer query and the
    # join key actually need, so the comparison scan is that same one column —
    # NOT `SELECT name, year`, which the body no longer reads.
    direct = _run("SELECT name FROM testdata.astronauts").read_bytes
    shared = _run(
        "WITH c AS (SELECT name, year FROM testdata.astronauts) "
        "SELECT a.name FROM c a INNER JOIN c b ON a.name = b.name"
    ).read_bytes

    assert shared == direct, (
        f"shared CTE billed {shared:,}, one scan of the same columns is "
        f"{direct:,} — twice means the two refs were both billed, zero means "
        f"the shared_ctes walk was dropped"
    )


def test_each_leg_of_a_union_is_billed():
    """Two scans of the same relation read it twice and are billed twice.

    Compared against the one-column scan: projection pushdown reaches through
    each UNION leg, so each leg reads (and is billed for) only the column it
    selects. The meter reports what the engine reads.
    """
    one_column = _run("SELECT name FROM testdata.astronauts").read_bytes
    two_legs = _run(
        "SELECT name FROM testdata.astronauts "
        "UNION ALL SELECT name FROM testdata.astronauts"
    ).read_bytes

    assert two_legs == 2 * one_column


def test_billing_event_is_emitted_without_draining_the_result(monkeypatch):
    """The meter is a plan-time figure, so the event is emitted once execution
    is SUBMITTED — not once the result stream has been consumed. A caller that
    abandons the generator still bills; under the old runtime meter it did not.
    """
    events = []

    import opteryx.query_session as query_session

    monkeypatch.setattr(
        query_session,
        "write_billing_event",
        lambda **kwargs: events.append(kwargs),
    )

    session = opteryx.session()
    morsels = session.execute_to_morsels("SELECT * FROM testdata.astronauts")
    next(morsels)  # take ONE morsel, then walk away
    morsels.close()

    processed = [
        e
        for e in events
        if e["billing_event"] == BillingEventType.DATA_PROCESSED_BYTES
    ]
    assert len(processed) == 1, "expected exactly one DATA_PROCESSED_BYTES event"
    assert processed[0]["event_details"]["billing_bytes"] >= MINIMUM_BILLED_BYTES
    assert 0 < processed[0]["event_details"]["read_bytes"] < MINIMUM_BILLED_BYTES


@pytest.mark.parametrize("origin", [None, "trigger", "task"])
def test_billing_events_carry_the_origin(monkeypatch, origin):
    """Both events name what caused the run, so usage can be split into work
    people ran and work the platform ran for them. Caller SQL carries None
    rather than a default - absent IS the interactive case."""
    events = []

    import opteryx.query_session as query_session

    monkeypatch.setattr(
        query_session,
        "write_billing_event",
        lambda **kwargs: events.append(kwargs),
    )

    session = opteryx.session(origin=origin)
    for _ in session.execute_to_morsels("SELECT * FROM testdata.astronauts"):
        pass

    kinds = {e["billing_event"] for e in events}
    assert BillingEventType.QUERY_EXECUTION in kinds
    assert BillingEventType.DATA_PROCESSED_BYTES in kinds
    assert all(e["event_details"]["origin"] == origin for e in events)


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
