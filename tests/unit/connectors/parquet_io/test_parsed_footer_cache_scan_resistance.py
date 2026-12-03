"""A scan whose footers outgrow the parsed-footer cache keeps the ones that fit.

Under plain LRU, a scan walking more footers than the budget holds evicts each footer
it just cached to fit the next, so the next scan of the same files hits NOTHING
(2026-12-03, n4a: 1161 pypi_large footers vs 256 MB re-parsed on every warm run,
2.4 s of a 5 s point lookup). The cache now refuses a footer rather than evict the
scan's own, so the footers that fit stay and the next scan hits them.
"""

import json
import os
import subprocess
import sys
import textwrap

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "../../../.."))

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "../../../.."))


def _run(script, budget=None):
    env = dict(os.environ)
    if budget is not None:
        env["PARQUET_FOOTER_CACHE_BYTES"] = str(budget)
    result = subprocess.run([sys.executable, "-c", script], env=env, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    return json.loads(result.stdout.strip().splitlines()[-1])


def test_scan_larger_than_budget_keeps_the_footers_that_fit(tmp_path):
    paths = [str(tmp_path / f"part-{i}.parquet") for i in range(4)]
    prelude = textwrap.dedent(f"""
        import json
        import sys
        sys.path.insert(1, {REPO_ROOT!r})
        import opteryx
        from opteryx.connectors.parquet_io.pool_reader import ScanFooters
        from opteryx.connectors.parquet_io.pool_reader import native_scan_rejection
        from opteryx.connectors.parquet_io.pool_reader import parsed_footer_cache_stats
        paths = {paths!r}
    """)
    # Four files with identical footers, and the parsed size of one of them.
    one = _run(prelude + textwrap.dedent("""
        from rugo import parquet as rugo_parquet
        morsels = list(opteryx.session().execute_to_morsels("SELECT id AS c FROM $planets"))
        for path in paths:
            with open(path, "wb") as handle:
                handle.write(rugo_parquet.write_parquet(morsels[0]))
        assert native_scan_rejection(paths[:1], ["c"], ["int"], footers=ScanFooters()) is None
        print(json.dumps(parsed_footer_cache_stats()))
    """))
    footer_bytes = one["resident_bytes"]
    assert one["cached_paths"] == 1 and footer_bytes > 0

    # A budget for two of the four: two scans of all four files, one process.
    two_scans = _run(prelude + textwrap.dedent("""
        out = []
        for _ in range(2):
            assert native_scan_rejection(paths, ["c"], ["int"], footers=ScanFooters()) is None
            out.append(parsed_footer_cache_stats())
        print(json.dumps(out))
    """), budget=footer_bytes * 2 + footer_bytes // 2)
    first, second = two_scans

    assert first["lru_hits"] == 0
    assert first["cached_paths"] == 2
    assert first["scan_refused"] == 2
    # Plain LRU left the LAST two cached, and the second scan's in-order walk evicted
    # each before reaching it: zero hits. The first two stayed, so it hits them.
    assert second["lru_hits"] > first["lru_hits"]
    assert second["cached_paths"] == 2
    assert second["scan_refused"] == 4
