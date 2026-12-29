"""A `->>` path pushed into a Parquet scan takes the statistics of the shredded leaf it
reads: the footer's leaf entries (rugo AggregateColumnStats) become manifest columns named
by Parquet column path, and the pushed column a copy of its leaf's. Only where the leaf
holds every value the path has - a row whose value is another type sits in the sibling
`value` column, and the leaf's counts would then be short."""

import os
import sys
import uuid

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import pytest

from opteryx.models import ExecutionContext
from opteryx.models import QueryTelemetry
from opteryx.planner.ast_rewriter import do_ast_rewriter
from opteryx.planner.binder import do_bind_phase
from opteryx.planner.logical_planner import LogicalPlanStepType
from opteryx.planner.logical_planner import do_logical_planning_phase
from opteryx.planner.data_processed import _scan_bytes
from opteryx.planner.optimizer import do_optimizer
from opteryx.planner.optimizer.statistics_refresh import refresh_statistics
from opteryx.planner.optimizer.strategies.parquet_variant_extraction import _leaf_column
from opteryx.planner.plan_context import PlanContext
from opteryx.planner.plan_rewriter import do_plan_rewrite
from opteryx.planner.relation_resolver import do_resolve_relations
from opteryx.planner.sql_rewriter import do_sql_rewrite
from opteryx.third_party import sqloxide
from rugo import jsonl
from rugo.parquet import write_parquet


def _file(tmp_path, lines):
    (morsel,) = list(
        jsonl.read_jsonl(
            "\n".join(lines).encode(), explicit_schema={"id": "INT64", "data": "VARIANT"}
        )
    )
    path = tmp_path / "t.parquet"
    path.write_bytes(write_parquet(morsel))
    return path


def _optimized(sql):
    """(the optimized plan with refreshed statistics, its scan step's id, the plan context)."""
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
    optimized = refresh_statistics(do_optimizer(bound, telemetry, plan_context), plan_context)
    (scan,) = [
        nid
        for nid, n in optimized.nodes(True)
        if n.node_type in (LogicalPlanStepType.FunctionDataset, LogicalPlanStepType.Scan)
    ]
    return optimized, scan, plan_context


def _path_statistics(sql):
    """{pushed path column: its footer cell} from the optimized plan's scan manifest."""
    optimized, scan, _ = _optimized(sql)
    native = optimized[scan].manifest.native
    return {
        name: native.cell(0, native.position_of(name))["footer"]
        for name in native.columns
        if "->" in name
    }


def test_path_spec_to_leaf_column():
    assert _leaf_column("data->>'kind'") == "data.typed_value.kind.typed_value"
    assert (
        _leaf_column("data->'commit'->>'collection'")
        == "data.typed_value.commit.typed_value.collection.typed_value"
    )
    # JSON text out, a key the dotted name cannot hold, a key holding a quote
    for spec in ("data->'kind'", "data->>'a.b'", "data->>'it''s'", "data->>'a'->>'b'"):
        assert _leaf_column(spec) is None


def test_pushed_path_takes_its_leaf_statistics(tmp_path):
    kinds = ["a", "b", "c"]
    path = _file(
        tmp_path,
        [
            '{"id": %d, "data": {"kind": "%s", "n": %d%s}}'
            % (i, kinds[i % 3], i % 40, "" if i % 10 else ', "c": {"x": "v%d"}' % (i % 7))
            for i in range(200)
        ],
    )
    cells = _path_statistics(
        "SELECT data->>'kind' AS k, data->>'n' AS n, data->'c'->>'x' AS x, data->'c' AS c "
        f"FROM READ_PARQUET('{path}')"
    )
    by_leaf = {name.replace(" ", ""): cell for name, cell in cells.items()}

    kind = by_leaf["data->>'kind'"]
    assert (kind["distinct_count"], kind["distinct_estimate"], kind["null_count"]) == (3, 3, 0)
    n = by_leaf["data->>'n'"]
    assert (n["distinct_count"], n["null_count"]) == (40, 0)
    x = by_leaf["data->'c'->>'x'"]
    assert (x["distinct_count"], x["null_count"]) == (7, 180)
    # no bounds: a manifest bound prunes whole files
    assert kind["bounds"]["min"] is None and kind["sum"] is None
    # a path ending `->` returns JSON text: nothing carried
    assert "data->'c'" not in by_leaf


def test_a_leaf_that_does_not_hold_every_value_states_nothing(tmp_path):
    # `kind` is a number in one row: that row's value sits in the sibling `value` column.
    lines = ['{"id": %d, "data": {"kind": "k%d"}}' % (i, i % 4) for i in range(100)]
    lines.append('{"id": 100, "data": {"kind": 7}}')
    path = _file(tmp_path, lines)
    assert _path_statistics(f"SELECT data->>'kind' AS k FROM READ_PARQUET('{path}')") == {}


def _kinds_file(tmp_path):
    kinds = ["a", "b", "c"]
    return _file(
        tmp_path / "ds",
        ['{"id": %d, "data": {"kind": "%s"}}' % (i, kinds[i % 3]) for i in range(300)],
    )


@pytest.mark.parametrize("source", ["READ_PARQUET('{file}')", "'{folder}'"])
def test_an_estimate_reads_the_path_statistics(tmp_path, source):
    """The statistics reach an estimate, on a table scan and on READ_PARQUET alike: one
    group per distinct value, and an equality at the uniform rate, where both were the
    scan's row count and a tenth of it."""
    (tmp_path / "ds").mkdir()
    path = _kinds_file(tmp_path)
    relation = source.format(file=path, folder=path.parent)

    def rows(sql, step):
        optimized, _, plan_context = _optimized(sql)
        (nid,) = [nid for nid, n in optimized.nodes(True) if n.node_type == step]
        return plan_context.statistics.row_count(nid)

    grouped = f"SELECT data->>'kind' AS k, COUNT(*) FROM {relation} GROUP BY k"
    assert rows(grouped, LogicalPlanStepType.AggregateAndGroup) == 3
    filtered = f"SELECT id FROM {relation} WHERE data->>'kind' = 'a'"
    scan = LogicalPlanStepType.Scan if source.startswith("'") else LogicalPlanStepType.FunctionDataset
    assert rows(filtered, scan) == 100


def test_a_pushed_path_meters_the_column_it_is_read_from(tmp_path):
    (tmp_path / "ds").mkdir()
    folder = _kinds_file(tmp_path).parent

    def metered(sql):
        optimized, scan, plan_context = _optimized(sql)
        return _scan_bytes(optimized[scan], plan_context)

    whole = metered(f"SELECT data FROM '{folder}'")
    assert whole > 0
    assert metered(f"SELECT data, data->>'kind' AS k FROM '{folder}'") == whole
    # A path alone still reads the VARIANT column: it metered nothing on a table scan,
    # where READ_PARQUET metered the column.
    assert metered(f"SELECT data->>'kind' AS k FROM '{folder}'") == whole
    assert metered(f"SELECT id FROM '{folder}' WHERE data->>'kind' = 'a'") > whole
    file = next(folder.iterdir())
    assert metered(f"SELECT data->>'kind' AS k FROM READ_PARQUET('{file}')") == whole
