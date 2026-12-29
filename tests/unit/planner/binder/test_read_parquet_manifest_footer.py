"""READ_PARQUET's manifest holds each file's row counts and footer statistics,
as a folder of Parquet files does. It used to hold paths and sizes only, so the
planner knew no row count, null count or distinct count for any column."""

import os
import sys
import uuid

sys.path.insert(1, os.path.join(sys.path[0], "../../../.."))

from draken.interop.vector_sequence import vector_from_sequence
from draken.morsels.morsel import Morsel
from opteryx.models import ExecutionContext
from opteryx.models import QueryTelemetry
from opteryx.planner.ast_rewriter import do_ast_rewriter
from opteryx.planner.binder import do_bind_phase
from opteryx.planner.logical_planner import LogicalPlanStepType
from opteryx.planner.logical_planner import do_logical_planning_phase
from opteryx.planner.plan_context import PlanContext
from opteryx.planner.plan_rewriter import do_plan_rewrite
from opteryx.planner.relation_resolver import do_resolve_relations
from opteryx.planner.sql_rewriter import do_sql_rewrite
from opteryx.third_party import sqloxide
from rugo.parquet import write_parquet


def _manifest(sql):
    plan_context = PlanContext()
    telemetry = QueryTelemetry.detached()
    ast = do_ast_rewriter(
        sqloxide.parse_sql(do_sql_rewrite(sql), _dialect="opteryx"), parameters=[]
    )[0]
    plan, _, ctes = do_logical_planning_phase(ast, plan_context=plan_context)
    plan = do_resolve_relations(plan, ctes, telemetry, plan_context=plan_context)
    plan = do_plan_rewrite(plan, telemetry, plan_context=plan_context)
    bound = do_bind_phase(
        plan,
        execution_context=ExecutionContext(),
        query_id=str(uuid.uuid4()),
        telemetry=telemetry,
        plan_context=plan_context,
    )
    (scan,) = [
        n for _, n in bound.nodes(True) if n.node_type == LogicalPlanStepType.FunctionDataset
    ]
    return scan.manifest.native


def test_read_parquet_manifest_holds_counts_and_footer_statistics(tmp_path):
    kinds = ["a", "b", "c"]
    morsel = Morsel.from_vectors(
        ["n", "kind"],
        [
            vector_from_sequence(list(range(300)), dtype="INT64"),
            vector_from_sequence(
                [kinds[i % 3] if i % 10 else None for i in range(300)], dtype="VARCHAR"
            ),
        ],
    )
    path = tmp_path / "t.parquet"
    path.write_bytes(write_parquet(morsel, max_rows_per_row_group=100))

    native = _manifest(f"SELECT n FROM READ_PARQUET('{path}')")

    assert native.record_count() == 300
    assert native.row_group_count() == 3
    n = native.cell(0, native.position_of("n"))["footer"]
    kind = native.cell(0, native.position_of("kind"))["footer"]
    assert (n["distinct_count"], n["null_count"], n["sum"]) == (300, 0, 44850)
    assert (n["bounds"]["min"], n["bounds"]["max"]) == (("int", 0), ("int", 299))
    assert (kind["distinct_count"], kind["null_count"]) == (3, 30)


def test_a_nested_column_does_not_sum_its_leaves_null_counts(tmp_path):
    """Each leaf of a nested column counts the rows that leaf is empty in; their sum read as
    28 nulls a row on a shredded VARIANT. A VARIANT's null rows are its `metadata` leaf's;
    a struct's are not stated by any one leaf."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    from rugo import jsonl

    lines = [
        '{"id": %d, "data": %s}' % (i, "null" if i % 4 == 0 else '{"a": "x%d", "b": %d}' % (i % 3, i))
        for i in range(100)
    ]
    (morsel,) = list(
        jsonl.read_jsonl("\n".join(lines).encode(), explicit_schema={"id": "INT64", "data": "VARIANT"})
    )
    variant = tmp_path / "v.parquet"
    variant.write_bytes(write_parquet(morsel))
    native = _manifest(f"SELECT id FROM READ_PARQUET('{variant}')")
    assert native.cell(0, native.position_of("data"))["footer"]["null_count"] == 25

    struct = tmp_path / "s.parquet"
    pq.write_table(
        pa.table({"s": [{"a": 1, "b": None}, None, {"a": None, "b": "x"}], "n": [1, None, 3]}), struct
    )
    native = _manifest(f"SELECT n FROM READ_PARQUET('{struct}')")
    assert native.cell(0, native.position_of("s"))["footer"]["null_count"] is None
    assert native.cell(0, native.position_of("n"))["footer"]["null_count"] == 1
