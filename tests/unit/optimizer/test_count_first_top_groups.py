"""
CountFirstTopGroupsStrategy: a top-N by COUNT(*) over very many groups counts first and
aggregates the winners only. It must give the answer the plain plan gives, and must leave
alone every query where it could lose a group, hide an error or not pay.
"""

import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import opteryx
from opteryx import config

from draken.draken_native import DrakenType
from draken.interop.vector_sequence import vector_from_sequence
from draken.morsels.morsel import Morsel
from rugo import parquet as rp

# Both files span the whole key range, which the planner reads as one file's count: half.
ROWS = 1_200_000
AGGREGATES = "SUM(v) AS s, AVG(v) AS a, MIN(big) AS lo, MAX(big) AS hi, COUNT(nk) AS n"


@pytest.fixture(scope="module")
def table(tmp_path_factory):
    # Keys 1, 2, 3 hold 400, 300 and 200 rows, split between two j's; the rest one each.
    keys = [1] * 400 + [2] * 300 + [3] * 200 + list(range(10, ROWS - 890))
    columns = [
        (b"k", keys, DrakenType.INT64),
        (b"j", [i % 2 for i in range(ROWS)], DrakenType.INT64),
        (b"few", [i % 7 for i in range(ROWS)], DrakenType.INT64),
        (b"v", [i % 97 - 40 for i in range(ROWS)], DrakenType.INT32),
        (b"big", [i * 1_000_003 for i in range(ROWS)], DrakenType.INT64),
        # NULL is the largest group, so losing it would show.
        (b"nk", [None if i < 900 else i for i in range(ROWS)], DrakenType.INT64),
        (b"t", [str(k) for k in keys], DrakenType.VARCHAR),
    ]
    folder = tmp_path_factory.mktemp("count_first")
    for part in range(2):
        morsel = Morsel.from_vectors(
            [name for name, _values, _type in columns],
            [vector_from_sequence(values[part::2], kind) for _name, values, kind in columns],
        )
        (folder / f"part-{part}.parquet").write_bytes(
            rp.write_parquet(morsel, max_rows_per_row_group=50_000)
        )
    return f"'{folder}'"


def _run(sql, disabled, monkeypatch):
    monkeypatch.setattr(config.features, "disable_count_first_top_groups", disabled)
    session = opteryx.session()
    rows = []
    for morsel in session.execute_to_morsels(sql):
        rows.extend(zip(*[morsel.column(c).to_pylist() for c in morsel.column_names]))
    return rows, session.telemetry.get("optimization_count_first_top_groups", 0)


APPLIED = [
    f"SELECT k, COUNT(*) AS c, {AGGREGATES} FROM {{t}} GROUP BY k ORDER BY c DESC LIMIT 3",
    f"SELECT k, few, COUNT(*) AS c, {AGGREGATES} FROM {{t}} GROUP BY k, few ORDER BY c DESC LIMIT 7",
    "SELECT SUM(v) AS s, k AS k1 FROM {t} GROUP BY k ORDER BY COUNT(*) DESC LIMIT 2",
    "SELECT x.k AS k, x.s AS s, y.s AS m FROM"
    " (SELECT k, COUNT(*) AS c, SUM(v) AS s FROM {t} GROUP BY k ORDER BY c DESC LIMIT 2) AS x"
    " INNER JOIN (SELECT k, COUNT(*) AS c, MIN(v) AS s FROM {t} GROUP BY k ORDER BY c DESC LIMIT 3) AS y"
    " ON x.k = y.k",
]


@pytest.mark.parametrize("sql", APPLIED)
def test_same_answer_when_applied(table, monkeypatch, sql):
    sql = sql.format(t=table)
    expected, unused = _run(sql, True, monkeypatch)
    actual, applied = _run(sql, False, monkeypatch)
    assert not unused and applied
    assert sorted(actual) == sorted(expected)


DECLINED = {
    "nullable key": "SELECT nk, COUNT(*) AS c, SUM(v) FROM {t} GROUP BY nk ORDER BY c DESC LIMIT 1",
    "sum could overflow": "SELECT k, COUNT(*) AS c, SUM(big) FROM {t} GROUP BY k ORDER BY c DESC LIMIT 1",
    "sum of an expression": "SELECT k, COUNT(*) AS c, SUM(v * v) FROM {t} GROUP BY k ORDER BY c DESC LIMIT 1",
    "expression over the groups": "SELECT k, COUNT(*) AS c, SUM(v) * 5 AS s FROM {t} GROUP BY k ORDER BY c DESC LIMIT 1",
    "filtered": "SELECT k, COUNT(*) AS c, SUM(v) FROM {t} WHERE v > -40 GROUP BY k ORDER BY c DESC LIMIT 1",
    "few groups": "SELECT few, COUNT(*) AS c, SUM(v) FROM {t} GROUP BY few ORDER BY c DESC LIMIT 1",
    "text key": "SELECT t, COUNT(*) AS c, SUM(v) FROM {t} GROUP BY t ORDER BY c DESC LIMIT 1",
    "having": "SELECT k, COUNT(*) AS c, SUM(v) FROM {t} GROUP BY k HAVING COUNT(*) < 350 ORDER BY c DESC LIMIT 2",
    "offset": "SELECT k, COUNT(*) AS c, SUM(v) FROM {t} GROUP BY k ORDER BY c DESC LIMIT 1 OFFSET 1",
    "ascending": "SELECT k, COUNT(*) AS c, SUM(v) AS s FROM {t} GROUP BY k ORDER BY c LIMIT 1",
    "by another aggregate": "SELECT k, COUNT(*) AS c, SUM(v) AS s, MAX(big) AS m FROM {t} GROUP BY k ORDER BY m DESC LIMIT 1",
    "counts only": "SELECT k, COUNT(*) AS c FROM {t} GROUP BY k ORDER BY c DESC LIMIT 3",
    "distinct": "SELECT k, COUNT(*) AS c, COUNT(DISTINCT v) FROM {t} GROUP BY k ORDER BY c DESC LIMIT 1",
}


def test_the_first_pass_reads_only_the_keys(table, monkeypatch):
    def read_bytes(disabled):
        monkeypatch.setattr(config.features, "disable_count_first_top_groups", disabled)
        session = opteryx.session()
        for _ in session.execute_to_morsels(
            f"SELECT k, COUNT(*) AS c, SUM(v) FROM {table} GROUP BY k ORDER BY c DESC LIMIT 1"
        ):
            pass
        return session.telemetry["read_bytes"]

    # k is 8 bytes and v is 4: the second read adds k alone.
    assert read_bytes(False) - read_bytes(True) == ROWS * 8


def test_an_error_in_a_losing_group_is_still_raised(table, monkeypatch):
    # MAX(big) * 10000000 fits INT64 for the winner (k = 1) and not for the later keys.
    sql = f"SELECT k, COUNT(*) AS c, MAX(big) * 10000000 AS m FROM {table} GROUP BY k ORDER BY c DESC LIMIT 1"
    for disabled in (True, False):
        with pytest.raises(Exception, match="(?i)overflow"):
            _run(sql, disabled, monkeypatch)


@pytest.mark.parametrize("why", DECLINED)
def test_declined(table, monkeypatch, why):
    _rows, applied = _run(DECLINED[why].format(t=table), False, monkeypatch)
    assert not applied


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-v"])
