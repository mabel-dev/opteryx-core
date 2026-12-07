# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
ScalarSubqueryFoldStrategy on the production catalog path (tests/tools/local_catalog.py):
an uncorrelated scalar subquery the target's manifest answers exactly becomes a
literal while planning, so the outer scan prunes at plan time and `read_bytes`
falls to what a hand-written literal reads. Every refusal guard is shown NOT to
fold, by its EXPLAIN decision, and to still answer correctly.
docs/WATERMARK_PLAN_TIME_FOLD_DESIGN.md.
"""

import os
import sys

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "..", ".."))

import pytest

import opteryx
from opteryx import config
from opteryx.connectors import OpteryxConnector
from opteryx.connectors import register_workspace
from tests.tools.local_catalog import local_catalog_class

WS = "m1fold"
SRC = f"{WS}.c.src"
TGT = f"{WS}.c.tgt"
WATERMARK = f"SELECT COUNT(*) FROM {SRC} WHERE ingest_ms > ({{sub}})"


def _exec(sql):
    session = opteryx.session(user="tester")
    rows = [tuple(m[i]) for m in session.execute_to_morsels(sql) for i in range(m.num_rows)]
    telemetry = dict(session.telemetry)
    # Not in the telemetry dict: the billing event reads it off the object.
    telemetry["relations"] = list(session._telemetry.statement_relations)
    return rows, telemetry


def _decisions(telemetry):
    return [d["detail"] for d in telemetry.get("optimizer_decisions") or [] if d["label"] == "scalar subquery"]


@pytest.fixture(scope="module", autouse=True)
def _catalog(tmp_path_factory):
    register_workspace(WS, OpteryxConnector, catalog=local_catalog_class(str(tmp_path_factory.mktemp("m1"))))
    _exec(f"CREATE TABLE {SRC} AS SELECT CAST(g AS INT64) AS ingest_ms, CAST(g AS VARCHAR) AS payload, CAST(g AS FLOAT64) AS f FROM generate_series(1, 1000) AS g")
    for a, b in ((1001, 2000), (2001, 3000)):
        _exec(f"INSERT INTO {SRC} SELECT CAST(g AS INT64), CAST(g AS VARCHAR), CAST(g AS FLOAT64) FROM generate_series({a}, {b}) AS g")
    _exec(f"CREATE TABLE {TGT} AS SELECT CAST(g AS INT64) AS ingest_ms, CAST(g AS VARCHAR) AS payload, CAST(g AS FLOAT64) AS f FROM generate_series(1, 2500) AS g")
    _exec(f"CREATE TABLE {WS}.c.empty (ingest_ms INT64)")
    _exec(f"CREATE TABLE {WS}.c.del AS SELECT CAST(g AS INT64) AS ingest_ms FROM generate_series(1, 2500) AS g")
    _exec(f"DELETE FROM {WS}.c.del WHERE ingest_ms > 1200")


def test_watermark_folds_and_reads_what_the_literal_reads():
    folded_rows, folded = _exec(WATERMARK.format(sub=f"SELECT COALESCE(MAX(ingest_ms), 0) FROM {TGT}"))
    literal_rows, literal = _exec(f"SELECT COUNT(*) FROM {SRC} WHERE ingest_ms > 2500")
    _whole_rows, whole = _exec(f"SELECT COUNT(*) FROM {SRC} WHERE ingest_ms > -1")

    assert folded_rows == literal_rows == [(500,)]
    assert folded.get("optimization_scalar_subquery_folded") == 1
    assert _decisions(folded)[0].startswith(f"folded from manifest: MAX(ingest_ms) of {TGT} = 2500")
    # The meter: the folded watermark reads exactly what the literal reads, which is
    # one file of three - not the whole table it read before the fold.
    assert folded.get("read_bytes") == literal.get("read_bytes")
    assert folded.get("read_bytes") * 3 == whole.get("read_bytes")
    # The folded target still bills its minimum and is still named.
    assert folded.get("billing_bytes") == literal.get("billing_bytes") + 10_000_000
    assert TGT in folded.get("relations")


@pytest.mark.parametrize(
    "sub, expected",
    [
        (f"SELECT MIN(ingest_ms) + 2000 FROM {TGT}", 999),
        (f"SELECT COUNT(*) FROM {TGT}", 500),
        (f"SELECT COALESCE(MAX(ingest_ms), 0) FROM {WS}.c.empty", 3000),
        (f"SELECT MAX(ingest_ms) FROM {WS}.c.empty", 0),
    ],
)
def test_other_answerable_shapes_fold(sub, expected):
    rows, telemetry = _exec(WATERMARK.format(sub=sub))
    assert rows == [(expected,)]
    assert telemetry.get("optimization_scalar_subquery_folded") == 1, _decisions(telemetry)


@pytest.mark.parametrize(
    "sub, expected, reason",
    [
        # G1 - the manifest MAX is 2500, the live MAX is 1200.
        (f"SELECT COALESCE(MAX(ingest_ms), 0) FROM {WS}.c.del", 1800, "merge-on-read deletes"),
        # G5
        (f"SELECT MAX(ingest_ms) FROM {TGT} WHERE ingest_ms < 1000", 2001, "has a predicate"),
        # G6
        (f"SELECT MAX(t.ingest_ms) FROM {TGT} AS t WHERE t.ingest_ms = s.ingest_ms", 0, "correlated"),
        # G7
        (f"SELECT MAX(ingest_ms) FROM {TGT} GROUP BY payload LIMIT 1", None, "AggregateAndGroup"),
        # G8
        (f"SELECT MAX(ingest_ms) + CAST(RANDOM() * 0 AS INT64) FROM {TGT}", 500, "does not fold to a constant"),
        # G9 - a float's ordinal bound is not its value.
        (f"SELECT CAST(MAX(f) AS INT64) FROM {TGT}", 500, "not answered from statistics"),
    ],
)
def test_refusals_do_not_fold_and_stay_exact(sub, expected, reason):
    sql = WATERMARK.format(sub=sub).replace(f"FROM {SRC} ", f"FROM {SRC} AS s ")
    rows, telemetry = _exec(sql)
    if expected is not None:
        assert rows == [(expected,)]
    assert not telemetry.get("optimization_scalar_subquery_folded")
    assert any(reason in d for d in _decisions(telemetry)), _decisions(telemetry)


def test_disable_flag_stops_the_fold(monkeypatch):
    monkeypatch.setattr(config.features, "disable_scalar_subquery_fold", True)
    rows, telemetry = _exec(WATERMARK.format(sub=f"SELECT COALESCE(MAX(ingest_ms), 0) FROM {TGT}"))
    assert rows == [(500,)]
    assert not telemetry.get("optimization_scalar_subquery_folded")
    assert not _decisions(telemetry)
