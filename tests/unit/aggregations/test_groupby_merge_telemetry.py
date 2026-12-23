"""GROUP BY telemetry says how wide the finalize merge ran, what CPU it used, and
whether est_groups is only a lower bound (raw-mode and packed rows never reach the sketch)."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))

import pytest

import opteryx

ROWS = 6_000_000


def _groupby(key, aggregate="COUNT(*)"):
    session = opteryx.session()
    sql = f"SELECT {key} AS k, {aggregate} AS c FROM generate_series(1, {ROWS}) AS g GROUP BY {key}"
    groups = sum(m.num_rows for m in session.execute_to_morsels(sql))
    (diagnostics,) = session.telemetry["groupby_diagnostics"]
    return groups, diagnostics


@pytest.mark.parametrize("aggregate, switches", [("COUNT(*)", "pack_switches"), ("MAX(g)", "raw_switches")])
def test_near_unique_keys_flag_the_estimate_as_a_lower_bound(aggregate, switches):
    groups, gb = _groupby("g", aggregate)
    assert groups == ROWS
    assert gb[switches] > 0, gb
    assert gb["est_groups_is_lower_bound"] == 1, gb
    assert gb["est_groups"] < ROWS / 2, gb
    assert gb["merge_width"] >= 1, gb
    assert gb["merge_cpu_ns"] > 0, gb


def test_few_groups_merge_inline_with_a_complete_estimate():
    groups, gb = _groupby("g % 10")
    assert groups == 10
    assert gb["raw_switches"] == 0, gb
    assert gb["est_groups_is_lower_bound"] == 0, gb
    assert gb["est_groups"] == 10, gb
    assert gb["merge_width"] == 1, gb


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
