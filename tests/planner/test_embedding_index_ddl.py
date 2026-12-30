"""Parse and plan tests for CREATE EMBEDDING|TEXT INDEX / DROP [EMBEDDING|TEXT] INDEX.

sqlparser has no grammar for an embedding index, so the OpteryxDialect parses it
(`parse_index_ddl` in src/opteryx_dialect.rs) and hands it to the planner on the
reserved `__opteryx.index.*` transport inside `SetTblProperties`. Execution is
in tests/storage/test_embedding_column.py.
"""

import os
import sys

sys.path.insert(0, os.path.abspath(os.getcwd()))

import pytest

from opteryx.exceptions import UnsupportedSyntaxError
from opteryx.planner.logical_planner import do_logical_planning_phase
from opteryx.planner.logical_planner.logical_planner import LogicalPlanStepType
from opteryx.planner.plan_context import PlanContext
from opteryx.planner.sql_rewriter import do_sql_rewrite
from opteryx.third_party import sqloxide


def _parse(sql: str):
    return sqloxide.parse_sql(str(do_sql_rewrite(sql)), _dialect="opteryx")[0]


def _plan_node(sql: str):
    plan = do_logical_planning_phase(_parse(sql), plan_context=PlanContext())[0]
    node_ids = list(plan.nodes())
    assert len(node_ids) == 1, "embedding index DDL is one node"
    return plan[node_ids[0]]


def test_create_embedding_index():
    node = _plan_node("CREATE EMBEDDING INDEX body_vec ON ws.docs (body)")
    assert node.node_type == LogicalPlanStepType.CreateIndex
    assert node.relation_name == "ws.docs"
    assert node.index_name == "body_vec"
    assert node.column_name == "body"


def test_create_embedding_index_keywords_fold_and_names_keep_case():
    node = _plan_node("create embedding index Body_Vec on docs (Body);")
    assert node.node_type == LogicalPlanStepType.CreateIndex
    assert (node.relation_name, node.index_name, node.column_name) == ("docs", "Body_Vec", "Body")


def test_create_embedding_index_quoted_names():
    node = _plan_node('CREATE EMBEDDING INDEX "my index" ON docs ("the body")')
    assert (node.index_name, node.column_name) == ("my index", "the body")


@pytest.mark.parametrize(
    "sql",
    ["DROP EMBEDDING INDEX body_vec ON ws.docs", "DROP INDEX body_vec ON ws.docs"],
)
def test_drop_embedding_index(sql):
    node = _plan_node(sql)
    assert node.node_type == LogicalPlanStepType.DropIndex
    assert node.relation_name == "ws.docs"
    assert node.index_name == "body_vec"


@pytest.mark.parametrize(
    "sql, node_type, index_type",
    [
        ("CREATE TEXT INDEX text ON ws.docs (text)", LogicalPlanStepType.CreateIndex, "text"),
        ("DROP text INDEX text ON ws.docs", LogicalPlanStepType.DropIndex, "text"),
        ("DROP INDEX text ON ws.docs", LogicalPlanStepType.DropIndex, None),
        ("CREATE EMBEDDING INDEX text ON ws.docs (text)", LogicalPlanStepType.CreateIndex, "embedding"),
    ],
)
def test_the_index_type_reaches_the_plan(sql, node_type, index_type):
    node = _plan_node(sql)
    assert (node.node_type, node.index_name, node.index_type) == (node_type, "text", index_type)


@pytest.mark.parametrize(
    "sql",
    [
        "CREATE EMBEDDING INDEX v ON docs (a, b)",  # one text column
        "CREATE EMBEDDING INDEX v ON docs",  # no column
        "CREATE EMBEDDING INDEX v ON docs ()",
    ],
)
def test_malformed_create_is_a_parse_error(sql):
    with pytest.raises(Exception):
        _parse(sql)


def test_plain_create_index_is_not_ours():
    """No EMBEDDING: upstream's CREATE INDEX, which the planner does not plan."""
    parsed = _parse("CREATE INDEX v ON docs (body)")
    assert "CreateIndex" in parsed


def test_a_hand_written_transport_key_is_refused():
    with pytest.raises(UnsupportedSyntaxError, match="reserved"):
        _plan_node("ALTER TABLE docs SET TBLPROPERTIES ('__opteryx.index.action' = 'drop')")


@pytest.mark.parametrize("name", ["embedding_column", "EMBEDDING_IDENTITY"])
def test_tblproperties_route_is_gone(name):
    with pytest.raises(UnsupportedSyntaxError, match="CREATE EMBEDDING INDEX"):
        _plan_node(f"ALTER TABLE docs SET TBLPROPERTIES ('{name}' = 'body')")
    with pytest.raises(UnsupportedSyntaxError, match="CREATE EMBEDDING INDEX"):
        _plan_node(f"ALTER TABLE docs UNSET TBLPROPERTIES ('{name}')")
