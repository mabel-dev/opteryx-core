"""A view reads the same whether or not the catalog recorded a row count for it, whatever
step heads its body."""

import pytest

import opteryx
from opteryx.connectors.capabilities.eidetic import ViewDefinition
from opteryx.managers import views as views_module


@pytest.mark.parametrize("last_row_count", [None, 3])
@pytest.mark.parametrize(
    "statement,expected",
    [
        ("SELECT id FROM $planets WHERE id < 4", [1, 2, 3]),
        ("SELECT id FROM $planets WHERE id < 4 ORDER BY id DESC", [1, 2, 3]),
        ("SELECT id FROM $planets WHERE id = 4 LIMIT 3", [4]),
        ("SELECT id FROM $planets ORDER BY id DESC LIMIT 3", [7, 8, 9]),
        ("SELECT DISTINCT id FROM $planets WHERE id < 4", [1, 2, 3]),
        ("SELECT id FROM $planets WHERE id < 3 UNION SELECT id FROM $planets WHERE id < 4", [1, 2, 3]),
        ("SELECT id FROM $planets WHERE id < 3 UNION ALL SELECT id FROM $planets WHERE id < 2", [1, 1, 2]),
    ],
)
def test_view_reads(monkeypatch, statement, expected, last_row_count):
    view = ViewDefinition(name="a_view", statement=statement, last_row_count=last_row_count)
    real_resolve = views_module.resolve_relation

    def resolve(relation, telemetry, catalog_cache=None, memo=None, *, plan_context):
        if relation == "a_view":
            return "view", views_module._view_plan_from_definition(view, plan_context=plan_context)
        return real_resolve(relation, telemetry, catalog_cache, memo=memo, plan_context=plan_context)

    monkeypatch.setattr(views_module, "resolve_relation", resolve)

    values = []
    for morsel in opteryx.session().execute_to_morsels("SELECT id FROM a_view"):
        morsel.materialize()
        values += morsel.column("id").to_pylist()
    assert sorted(values) == expected


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
