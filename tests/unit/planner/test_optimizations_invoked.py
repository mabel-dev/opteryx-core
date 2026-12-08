"""
The best way to test a SQL engine is to throw queries at it.

This asserts WHICH OPTIMIZER RULE FIRED for each statement — the second element of
each tuple is a telemetry flag, not a row count.

That distinction is why this file exists as Python rather than as a `.slt`: the
sqllogictest directives can assert a result shape, but they cannot see optimizer
telemetry. An earlier conversion to `shapes/optimizations_invoked.slt` read these
flags as row counts and emitted `query shape <n>` from them, which silently
replaced every optimizer assertion here with a result-shape assertion (several of
them wrong). The `.slt` is deleted; this is the coverage.
"""

import os
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))
import pytest

import opteryx
from opteryx.utils.formatter import format_sql
from tests import trunc_printable

# fmt:off
STATEMENTS = [
        ("SELECT * FROM $planets WHERE NOT id != 4", "optimization_boolean_rewrite_inversion"),
        ("SELECT * FROM $planets WHERE id = 4 + 4", "optimization_constant_fold_expression"),
        ("SELECT * FROM $planets WHERE id * 0 = 1", "optimization_constant_fold_reduce"),
        # $planets does not take a pushed LIMIT, so the Limit is parked above the scan:
        # `_relocated`, not `_pushdown` (which counts only a LIMIT the scan took).
        ("SELECT id ^ 1 = 1 FROM $planets LIMIT 10", "optimization_limit_relocated"),
        ("SELECT name FROM testdata.astronauts LIMIT 3", "optimization_limit_pushdown"),
        # `_into_scan`, not the bare `_pushdown` counter: this predicate reaches the
        # Parquet reader and the Filter node disappears entirely. The bare counter
        # never sees that — it counts predicates placed as Filter nodes elsewhere in
        # the plan, so for a fully-pushed scan predicate it stays at zero.
        ("SELECT name FROM testdata.astronauts WHERE name = 'Neil A. Armstrong'", "optimization_predicate_pushdown_into_scan"),
        ("SELECT name FROM $planets WHERE name LIKE '%'", "optimization_constant_fold_reduce"), # rewritten to `name is not null`
        ("SELECT name FROM $planets WHERE name ILIKE '%'", "optimization_constant_fold_reduce"), # rewritten to `name is not null`
        ("SELECT name FROM $planets WHERE name ILIKE '%th%'", "optimization_predicate_rewriter_replace_like_with_in_string"),
        ("SELECT name FROM $planets WHERE name LIKE '%a_s%'", "optimization_predicate_rewriter_like_to_tyran"),
        ("SELECT name FROM $planets WHERE name LIKE '%a%' OR name LIKE '%e%'", "optimization_predicate_rewriter_like_to_tyran"),
        ("SELECT name FROM $planets WHERE NOT name NOT ILIKE '%th%'", "optimization_boolean_rewrite_inversion"),
        ("SELECT * FROM $planets WHERE NOT name != 'Earth'", "optimization_boolean_rewrite_inversion"),
        ("SELECT CASE WHEN surface_pressure IS NULL THEN -100.00 ELSE surface_pressure END FROM $planets", "optimization_predicate_rewriter_case_to_ifnull"),
        # Projection is qualified rather than `SELECT *`: satellites and $planets
        # share `id`/`name`, and a result carrying two columns of one name is now
        # rejected (AmbiguousIdentifierError, see ExitNode). The join ordering under
        # test is unaffected by which columns are projected.
        ("SELECT satellites.name, $planets.name FROM testdata.satellites INNER JOIN $planets ON planetId = $planets.id", "optimization_inner_join_smallest_table_left"),
        ("SELECT name FROM testdata.astronauts WHERE 'MIT' = ANY(alma_mater) OR 'Stanford' = ANY(alma_mater) OR 'Harvard' = ANY(alma_mater)", "optimization_predicate_rewriter_anyeq_to_contains"),
        ("SELECT name FROM testdata.astronauts WHERE 'Apollo 13' = ANY(missions) AND 'Gemini 8' = ANY(missions)", "optimization_predicate_rewriter_anyeq_to_contains_all"),
        # New boolean simplification tests
        ("SELECT * FROM $planets WHERE id > 5 AND name = 'Earth' AND id < 10", "optimization_boolean_rewrite_and_flatten"),  # AND chain flattening
        # De Morgan's n-ary tests (NOT of multiple OR conditions) - creates multiple AND predicates for pushdown
        ("SELECT * FROM $planets WHERE NOT(id = 1 OR id = 2 OR id = 3)", "optimization_boolean_rewrite_demorgan_nary"),  # NOT(A OR B OR C) => A!=1 AND A!=2 AND A!=3
        ("SELECT * FROM $planets WHERE NOT(id = 1 OR id = 2 OR id = 3 OR id = 4)", "optimization_boolean_rewrite_demorgan_nary"),  # 4 conditions
        # The equality has been pushed INTO the parquet scan (no Filter node survives);
        # the strategy must read it from scan.predicates to strip `name` from the keys.
        ("SELECT name, birth_place, COUNT(*) FROM testdata.astronauts WHERE name = 'Neil A. Armstrong' GROUP BY name, birth_place", "optimization_filter_implied_group_key_reduction"),
        # Predicate compaction tests - multiple predicates on same column get compacted to most restrictive
        ("SELECT * FROM $planets WHERE id > 1 AND id > 3", "optimization_predicate_compaction"),  # id > 1 AND id > 3 => id > 3
        ("SELECT * FROM $planets WHERE id < 8 AND id < 5", "optimization_predicate_compaction"),  # id < 8 AND id < 5 => id < 5
        ("SELECT * FROM $planets WHERE id > 1 AND id < 8 AND id > 3 AND id < 7", "optimization_predicate_compaction"),  # Multiple bounds compacted
        # Correlated filters test - filters created based on join telemetry
        #("SELECT s.name FROM testdata.satellites s INNER JOIN $planets p ON s.planetId = p.id", "optimization_inner_join_correlated_filter"),  # Correlated filter on join
    ]
# fmt:on


@pytest.mark.parametrize("statement, flag", STATEMENTS)
def test_optimization_invoked(statement, flag):
    """
    Test an battery of statements
    """

    # The optimizer runs during planning, but the telemetry is only complete once
    # the plan has been executed — drain the morsels before reading it.
    session = opteryx.session(memberships=["Apollo 11", "opteryx"])
    for _ in session.execute_to_morsels(statement):
        pass
    telemetry = session.telemetry

    assert telemetry.get(flag) is not None, f"{flag} did not fire for `{statement}`"


if __name__ == "__main__":  # pragma: no cover
    import shutil
    print(f"RUNNING BATTERY OF {len(STATEMENTS)} OPTIMIZER TESTS")

    width = shutil.get_terminal_size((80, 20))[0] - 15
    for index, (statement, flag) in enumerate(STATEMENTS):
        print(
            f"\033[38;2;255;184;108m{(index + 1):04}\033[0m"
            f" {trunc_printable(format_sql(statement), width - 1)}",
            end="",
            flush=True,
        )
        test_optimization_invoked(statement, flag)
        print()

    print("✅ okay")
