"""APPROX_COUNT_DISTINCT over strings hashes with Gryponyx, whose keys are random per
process: the estimate must stay near the truth under any keys, and skip NULLs."""

import os
import subprocess
import sys

import pytest

ROOT = os.path.join(os.path.dirname(__file__), "../..")

SCRIPT = """
import opteryx
def rows(sql):
    return [r for m in opteryx.session().execute_to_morsels(sql)
            for r in zip(*(m.column(c).to_pylist() for c in m.column_names))]
# short (inline) and long (> 12 B) values, each repeated, one row in eleven NULL
src = ("SELECT CASE WHEN v % 11 = 0 THEN NULL ELSE {p} || CAST(v % 20000 AS VARCHAR) END AS s, "
       "v % 2 AS g FROM generate_series(1, 100000) AS v")
for p in ("''", "'a prefix past twelve bytes '"):
    q = "SELECT {k}APPROX_COUNT_DISTINCT(s) AS a, COUNT(DISTINCT s) AS e FROM (" + src.format(p=p) + ") AS t"
    for *_, a, e in rows(q.format(k="")) + rows(q.format(k="g, ") + " GROUP BY g"):
        assert abs(a - e) <= e * 0.05, (p, a, e)
print("ok")
"""


@pytest.mark.parametrize("seed", ["1", "2", None])
def test_string_estimate_under_any_keys(seed):
    env = {k: v for k, v in os.environ.items() if k != "OPTERYX_KEY_SEED"}
    if seed is not None:
        env["OPTERYX_KEY_SEED"] = seed
    run = subprocess.run([sys.executable, "-c", SCRIPT], cwd=ROOT, env=env, capture_output=True, text=True)
    assert run.returncode == 0 and "ok" in run.stdout, run.stderr
