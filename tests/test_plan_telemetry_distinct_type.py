from types import SimpleNamespace

from opteryx.models.physical_plan import PhysicalPlan
from opteryx.planner.plan_context import PlanContext
from opteryx.models.query_properties import QueryProperties
from opteryx.compiled.structures.plan_steps import DistinctStep
from opteryx.operators.catalog import get_registry
from opteryx.utils.plan_telemetry import _get_operator_label, collect_plan_telemetry


def test_plan_telemetry_marks_distinct_as_aggregate_rel():
    plan = PhysicalPlan(PlanContext())
    node = get_registry().create_step(
        "Distinct", QueryProperties(query_id="telemetry-distinct", variables={}), DistinctStep()
    )
    N1_nid = plan.add_node(node)

    collect_plan_telemetry(plan)

    assert N1_nid in node.telemetry.operations
    assert node.telemetry.operations[N1_nid]["type"] == "AggregateRel"


def test_every_native_operator_has_a_telemetry_name():
    # Kinds with a class of their own are scans and statements (SHOW, INSERT, ...).
    unnamed = [
        meta.kind
        for meta in get_registry().list()
        if meta.operator_class is None
        and not _get_operator_label(SimpleNamespace(kind=meta.kind, join_type="inner"))
    ]
    assert unnamed == []
