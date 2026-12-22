"""
TIMESTAMP join keys compare as INSTANTS, whatever unit each side is stored at.

A key's hash, and the ASOF bisect, read the raw tick count, so one instant in [ms] and in
[us] was two different keys: every join between them silently matched nothing. Both sides
are now read at the finer unit - at the coarser one, 1.5ms would match 1ms. A DATE is
midnight of its day, as a WHERE comparison reads it.
"""

import datetime
import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import pyarrow as pa
import pyarrow.parquet as pq

import opteryx

PAIRS = [(a, b) for a in ("ms", "us", "ns") for b in ("ms", "us", "ns")]


def _at(*args):
    return datetime.datetime(*args)


OLD, NEW, LATER = _at(1969, 12, 31, 23, 59, 59, 999000), _at(2026, 1, 1), _at(2026, 1, 2)
FAR = _at(9999, 12, 31)   # beyond int64 nanoseconds
A = [OLD, NEW, _at(2026, 1, 3), None]
B = [LATER, NEW, OLD, None]


@pytest.fixture(scope="module")
def leg(tmp_path_factory):
    root = tmp_path_factory.mktemp("timestamp_units")
    made = []

    def write(values, unit):
        path = root / f"t{len(made)}"
        made.append(path)
        path.mkdir()
        kind = pa.date32() if unit == "date" else pa.timestamp(unit)
        table = {"k": pa.array(values, type=kind),
                 "v": pa.array(range(len(values)), type=pa.int64())}
        pq.write_table(pa.table(table), path / "part.parquet")
        return f"'{path}'"

    return write


def _rows(sql):
    out = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        out.extend(zip(*(morsel.column(name).to_pylist() for name in morsel.column_names)))
    return sorted(out, key=str)


@pytest.mark.parametrize("left,right", PAIRS)
def test_every_join_kind(leg, left, right):
    a, b = leg(A, left), leg(B, right)
    assert _rows(f"SELECT a.v, b.v AS w FROM {a} AS a INNER JOIN {b} AS b ON a.k = b.k") == [(0, 2), (1, 1)]
    assert _rows(f"SELECT a.v, b.v AS w FROM {a} AS a LEFT JOIN {b} AS b ON a.k = b.k") == [
        (0, 2), (1, 1), (2, None), (3, None)]
    assert _rows(f"SELECT v FROM {a} AS a WHERE k IN (SELECT k FROM {b} AS b)") == [(0,), (1,)]
    assert _rows(f"SELECT v FROM {a} AS a WHERE NOT EXISTS "
                 f"(SELECT 1 FROM {b} AS b WHERE b.k = a.k)") == [(2,), (3,)]
    assert len(_rows(f"SELECT k FROM {a} AS a INTERSECT SELECT k FROM {b} AS b")) == 3
    assert len(_rows(f"SELECT k FROM {a} AS a EXCEPT SELECT k FROM {b} AS b")) == 1


@pytest.mark.parametrize("left,right", PAIRS)
def test_asof(leg, left, right):
    a, b = leg(A, left), leg(B, right)
    # Match column: the latest b at or before a. OLD and NEW meet themselves, Jan 3 meets Jan 2.
    want = [(0, 2), (1, 1), (2, 0), (3, None)]
    assert _rows(f"SELECT a.v, b.v AS w FROM {a} AS a ASOF JOIN {b} AS b "
                 "MATCH_CONDITION (a.k >= b.k)") == want
    # ON column: the key alone decides, `0 >= 0` always holds.
    assert _rows(f"SELECT a.v, b.v AS w FROM (SELECT k, v, 0 AS m FROM {a} AS x) AS a ASOF JOIN "
                 f"(SELECT k, v, 0 AS m FROM {b} AS y) AS b MATCH_CONDITION (a.m >= b.m) ON a.k = b.k") == [
        (0, 2), (1, 1), (2, None), (3, None)]


@pytest.mark.parametrize("coarse,fine,close", [
    ("ms", "us", _at(2026, 1, 1, 0, 0, 0, 1)), ("ms", "ns", _at(2026, 1, 1, 0, 0, 0, 1))])
def test_the_finer_unit_decides(leg, coarse, fine, close):
    # One microsecond apart: equal only if the finer side were truncated.
    a, b = leg([NEW], coarse), leg([close], fine)
    assert _rows(f"SELECT a.v FROM {a} AS a INNER JOIN {b} AS b ON a.k = b.k") == []
    assert _rows(f"SELECT a.v FROM {b} AS a INNER JOIN {a} AS b ON a.k = b.k") == []


def test_band_join_equality_key(leg):
    a, b = leg([OLD, NEW, NEW], "ms"), leg([NEW, OLD, LATER], "us")
    sql = (f"SELECT a.v, b.v AS w FROM {a} AS a INNER JOIN {b} AS b "
           "ON a.k = b.k AND a.v >= b.v AND a.v <= b.v + 1")
    assert "Band Join" in str(_rows("EXPLAIN " + sql))
    assert _rows(sql) == [(1, 0)]


def test_an_instant_the_finer_unit_cannot_hold_fails_loud(leg):
    # Year 9999 in nanoseconds wraps to a wrong instant, which could match or sort wrongly.
    a, b = leg([NEW, FAR], "us"), leg([NEW], "ns")
    with pytest.raises(Exception, match="outside the range of the finer unit"):
        _rows(f"SELECT a.v FROM {b} AS b LEFT JOIN {a} AS a ON a.k = b.k")
    assert _rows(f"SELECT a.v FROM {a} AS a INNER JOIN {leg([FAR], 'ms')} AS b ON a.k = b.k") == [(1,)]


DAY1, DAY2 = datetime.date(2026, 1, 1), datetime.date(2026, 1, 2)
BEFORE_EPOCH = datetime.date(1969, 12, 31)
DATES = [DAY1, DAY2, BEFORE_EPOCH, None]
# Midnight of DAY1, noon of DAY2 (no DATE is equal to it), midnight before the epoch.
INSTANTS = [_at(2026, 1, 1), _at(2026, 1, 2, 12), _at(1969, 12, 31), None]


@pytest.mark.parametrize("unit", ["ms", "us", "ns"])
def test_a_date_is_midnight(leg, unit):
    d, t = leg(DATES, "date"), leg(INSTANTS, unit)
    for a, b in ((d, t), (t, d)):
        assert _rows(f"SELECT a.v, b.v AS w FROM {a} AS a INNER JOIN {b} AS b ON a.k = b.k") == [(0, 0), (2, 2)]
        assert _rows(f"SELECT a.v, b.v AS w FROM {a} AS a LEFT JOIN {b} AS b ON a.k = b.k") == [
            (0, 0), (1, None), (2, 2), (3, None)]
        assert _rows(f"SELECT v FROM {a} AS a WHERE k IN (SELECT k FROM {b} AS b)") == [(0,), (2,)]
        assert _rows(f"SELECT v FROM {a} AS a WHERE NOT EXISTS "
                     f"(SELECT 1 FROM {b} AS b WHERE b.k = a.k)") == [(1,), (3,)]
        assert len(_rows(f"SELECT k FROM {a} AS a INTERSECT SELECT k FROM {b} AS b")) == 3
        assert len(_rows(f"SELECT k FROM {a} AS a EXCEPT SELECT k FROM {b} AS b")) == 1
        assert _rows(f"SELECT a.v FROM {a} AS a INNER JOIN {b} AS b ON a.k = b.k "
                     "WHERE a.k = CAST('2026-01-01' AS DATE)") == [(0,)]


@pytest.mark.parametrize("unit", ["ms", "us", "ns"])
def test_asof_a_date_is_midnight(leg, unit):
    d, t = leg(DATES, "date"), leg(INSTANTS, unit)
    asof = "SELECT a.v, b.v AS w FROM {} AS a ASOF JOIN {} AS b MATCH_CONDITION (a.k {} b.k)"
    # Midnight of DAY2 is before its noon, so the latest instant at or before it is DAY1's.
    assert _rows(asof.format(d, t, ">=")) == [(0, 0), (1, 0), (2, 2), (3, None)]
    assert _rows(asof.format(t, d, ">=")) == [(0, 0), (1, 1), (2, 2), (3, None)]
    assert _rows(asof.format(d, t, "<")) == [(0, 1), (1, 1), (2, 0), (3, None)]


def test_a_date_the_unit_cannot_hold_fails_loud(leg):
    d = leg([DAY1, datetime.date(9999, 12, 31)], "date")
    with pytest.raises(Exception, match="outside the range of the timestamp unit"):
        _rows(f"SELECT d.v FROM {leg([NEW], 'ns')} AS t LEFT JOIN {d} AS d ON d.k = t.k")
    assert _rows(f"SELECT d.v FROM {d} AS d INNER JOIN {leg([FAR], 'us')} AS t ON d.k = t.k") == [(1,)]


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
