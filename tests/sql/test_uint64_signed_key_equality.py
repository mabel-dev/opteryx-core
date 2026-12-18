"""
UINT64 x signed integer keys, and DECIMAL128 keys, compare by VALUE.

A single fixed-width key is identified by its 64-bit hash, whose seed is the value
sign-extended (signed) or zero-extended (unsigned) to 64 bits. A UINT64 value
v >= 2^63 therefore has the seed of the INT64 value v - 2^64: 2^64-1 aliased -1 and
2^63 aliased -2^63 in every keyed join, set operation and IN-subquery. A
DECIMAL128 key's 64-bit hash aliased the same pairs (and more). The planner now
casts a UINT64 x signed key pair to DECIMAL(38,0), and every DECIMAL128 key takes
the exact 128-bit key id. Design: draken/docs/design/UINT64_SIGNED_KEY_EQUALITY.md
(the acceptance list in its §7 is what this file pins).

Every join-shaped query runs twice: on plain scans, where CorrelatedFilters pushes
each leg's statistics range onto the other and happens to remove the aliasing rows
from an INNER join, and with each leg behind a GROUP BY, which stops statistics
flowing so nothing can hide the bug.
"""

import decimal
import os
import sys

import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import pyarrow as pa
import pyarrow.parquet as pq

import opteryx

MAX_U = 2**64 - 1
TOP = 2**63           # smallest UINT64 with no INT64 equal
MIN_I = -(2**63)
MAX_I = 2**63 - 1

U_VALUES = [0, 5, MAX_I, TOP, MAX_U, None]
I_VALUES = [MIN_I, -1, 0, 5, MAX_I, None]
M = [0, 5, MAX_I]     # the values U and I share


@pytest.fixture(scope="module")
def data(tmp_path_factory):
    root = tmp_path_factory.mktemp("u64")

    def write(name, columns):
        path = root / name
        path.mkdir()
        arrays = {col: pa.array(vals, type=typ) for col, (typ, vals) in columns.items()}
        pq.write_table(pa.table(arrays), path / "part.parquet")
        return str(path)

    def key(name, typ, values):
        return write(name, {"k": (typ, values)})

    d = {
        "U": key("U", pa.uint64(), U_VALUES),
        "I": key("I", pa.int64(), I_VALUES),
        "Un": key("Un", pa.uint64(), [v for v in U_VALUES if v is not None]),
        "In": key("In", pa.int64(), [v for v in I_VALUES if v is not None]),
        "U2": key("U2", pa.uint64(), U_VALUES * 2),
        "I2": key("I2", pa.int64(), I_VALUES * 2),
        "U64s": key("U64s", pa.uint64(), [MAX_U, 5]),
        "Us": key("Us", pa.uint64(), [0, 5, MAX_I]),   # statistics prove max < 2^63
        "I8": key("I8", pa.int8(), [-1, 5]),
        "I16": key("I16", pa.int16(), [-1, 5]),
        "I32": key("I32", pa.int32(), [-1, 5]),
        "D": key("D", pa.decimal128(38, 0), [decimal.Decimal(v) for v in (
            MAX_U, -1, TOP, MIN_I, 5, 2**64 + (5 ^ 0x9E3779B97F4A7C15))]),
        # ASOF: the equality key in ON, the match column t
        "Ua": write("Ua", {"k": (pa.uint64(), [MAX_U, TOP, 5]), "t": (pa.int64(), [10, 10, 10])}),
        "Ib": write("Ib", {"k": (pa.int64(), [-1, MIN_I, 5]), "t": (pa.int64(), [5, 5, 5]),
                           "v": (pa.int64(), [1, 2, 3])}),
    }
    return d


def _rows(sql):
    out = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        columns = [morsel.column(name).to_pylist() for name in morsel.column_names]
        out.extend(zip(*columns))
    return [tuple(None if v is None else int(v) for v in row) for row in out]


def _sorted(rows):
    return sorted(rows, key=lambda r: tuple((v is not None, v) for v in r))


def _ks(rows):
    return _sorted(rows)


def _leg(path, form):
    if form == "plain":
        return f"'{path}'"
    return f"(SELECT k FROM '{path}' GROUP BY k)"


FORMS = ["plain", "grouped"]


# 1-6: IN, NOT IN, EXISTS, NOT EXISTS


@pytest.mark.parametrize("form", FORMS)
def test_in_signed_probe(data, form):
    rows = _rows(f"SELECT k FROM {_leg(data['I'], form)} AS i WHERE k IN (SELECT k FROM {_leg(data['U'], form)} AS u)")
    assert _ks(rows) == [(m,) for m in M]


@pytest.mark.parametrize("form", FORMS)
def test_in_unsigned_probe(data, form):
    rows = _rows(f"SELECT k FROM {_leg(data['U'], form)} AS u WHERE k IN (SELECT k FROM {_leg(data['I'], form)} AS i)")
    assert _ks(rows) == [(m,) for m in M]


@pytest.mark.parametrize("form", FORMS)
def test_not_in_signed_probe(data, form):
    rows = _rows(f"SELECT k FROM {_leg(data['I'], form)} AS i WHERE k NOT IN (SELECT k FROM {_leg(data['Un'], form)} AS u)")
    assert _ks(rows) == [(MIN_I,), (-1,)]


@pytest.mark.parametrize("form", FORMS)
def test_not_in_unsigned_probe(data, form):
    rows = _rows(f"SELECT k FROM {_leg(data['U'], form)} AS u WHERE k NOT IN (SELECT k FROM {_leg(data['In'], form)} AS i)")
    assert _ks(rows) == [(TOP,), (MAX_U,)]


@pytest.mark.parametrize("form", FORMS)
def test_exists(data, form):
    rows = _rows(f"SELECT i.k FROM {_leg(data['I'], form)} AS i WHERE EXISTS (SELECT 1 FROM {_leg(data['U'], form)} AS u WHERE u.k = i.k)")
    assert _ks(rows) == [(m,) for m in M]


@pytest.mark.parametrize("form", FORMS)
def test_not_exists(data, form):
    rows = _rows(f"SELECT i.k FROM {_leg(data['I'], form)} AS i WHERE NOT EXISTS (SELECT 1 FROM {_leg(data['U'], form)} AS u WHERE u.k = i.k)")
    assert _ks(rows) == [(None,), (MIN_I,), (-1,)]


# 7-10: INNER, LEFT, RIGHT, FULL

PAIRS = [(m, m) for m in M]


@pytest.mark.parametrize("form", FORMS)
@pytest.mark.parametrize("order", ["ui", "iu"])
def test_inner_join(data, form, order):
    u, i = _leg(data["U"], form), _leg(data["I"], form)
    if order == "ui":
        sql = f"SELECT u.k, i.k FROM {u} AS u INNER JOIN {i} AS i ON u.k = i.k"
    else:
        sql = f"SELECT u.k, i.k FROM {i} AS i INNER JOIN {u} AS u ON i.k = u.k"
    assert _sorted(_rows(sql)) == _sorted(PAIRS)


@pytest.mark.parametrize("form", FORMS)
def test_left_join(data, form):
    rows = _rows(f"SELECT u.k, i.k FROM {_leg(data['U'], form)} AS u LEFT JOIN {_leg(data['I'], form)} AS i ON u.k = i.k")
    assert _sorted(rows) == _sorted(PAIRS + [(TOP, None), (MAX_U, None), (None, None)])


@pytest.mark.parametrize("form", FORMS)
def test_right_join(data, form):
    rows = _rows(f"SELECT u.k, i.k FROM {_leg(data['U'], form)} AS u RIGHT JOIN {_leg(data['I'], form)} AS i ON u.k = i.k")
    assert _sorted(rows) == _sorted(PAIRS + [(None, MIN_I), (None, -1), (None, None)])


@pytest.mark.parametrize("form", FORMS)
def test_full_join(data, form):
    rows = _rows(f"SELECT u.k, i.k FROM {_leg(data['U'], form)} AS u FULL OUTER JOIN {_leg(data['I'], form)} AS i ON u.k = i.k")
    assert _sorted(rows) == _sorted(PAIRS + [(TOP, None), (MAX_U, None), (None, None),
                                             (None, MIN_I), (None, -1), (None, None)])


# 11-14: INTERSECT, EXCEPT and their ALL forms


@pytest.mark.parametrize("form", FORMS)
def test_intersect(data, form):
    rows = _rows(f"SELECT k FROM {_leg(data['I'], form)} AS i INTERSECT SELECT k FROM {_leg(data['U'], form)} AS u")
    assert _ks(rows) == [(None,)] + [(m,) for m in M]


@pytest.mark.parametrize("form", FORMS)
def test_except_signed_left(data, form):
    rows = _rows(f"SELECT k FROM {_leg(data['I'], form)} AS i EXCEPT SELECT k FROM {_leg(data['U'], form)} AS u")
    assert _ks(rows) == [(MIN_I,), (-1,)]


@pytest.mark.parametrize("form", FORMS)
def test_except_unsigned_left(data, form):
    rows = _rows(f"SELECT k FROM {_leg(data['U'], form)} AS u EXCEPT SELECT k FROM {_leg(data['I'], form)} AS i")
    assert _ks(rows) == [(TOP,), (MAX_U,)]


# The ALL forms keep multiplicity, so their legs are plain scans of doubled data: a
# GROUP BY would collapse the doubles. CorrelatedFilters does not touch set
# operations, so there is no statistics luck to defeat here.


def test_intersect_all(data):
    rows = _rows(f"SELECT k FROM '{data['I2']}' INTERSECT ALL SELECT k FROM '{data['U2']}'")
    assert _ks(rows) == _ks([(None,)] * 2 + [(m,) for m in M] * 2)


def test_except_all_signed_left(data):
    rows = _rows(f"SELECT k FROM '{data['I2']}' EXCEPT ALL SELECT k FROM '{data['U2']}'")
    assert _ks(rows) == _ks([(MIN_I,), (-1,)] * 2)


def test_except_all_unsigned_left(data):
    rows = _rows(f"SELECT k FROM '{data['U2']}' EXCEPT ALL SELECT k FROM '{data['I2']}'")
    assert _ks(rows) == _ks([(TOP,), (MAX_U,)] * 2)


# 15: GROUPJOIN shapes (aggregate over a join on the key)


@pytest.mark.parametrize("form", FORMS)
def test_groupjoin_organic(data, form):
    rows = _rows(f"SELECT u.k, COUNT(*) FROM {_leg(data['U'], form)} AS u JOIN {_leg(data['I'], form)} AS i ON u.k = i.k GROUP BY u.k")
    assert _sorted(rows) == [(m, 1) for m in M]


@pytest.mark.parametrize("form", FORMS)
def test_groupjoin_outer(data, form):
    rows = _rows(f"SELECT u.k, COUNT(i.k) FROM {_leg(data['U'], form)} AS u LEFT JOIN {_leg(data['I'], form)} AS i ON u.k = i.k GROUP BY u.k")
    assert _sorted(rows) == _sorted([(m, 1) for m in M] + [(TOP, 0), (MAX_U, 0), (None, 0)])


# 16: ASOF equality key (ASOF takes its equality keys in ON; USING is refused)


def test_asof_on_key(data):
    rows = _rows(f"SELECT a.k, b.v FROM '{data['Ua']}' AS a ASOF JOIN '{data['Ib']}' AS b "
                 f"MATCH_CONDITION(a.t >= b.t) ON a.k = b.k")
    assert _sorted(rows) == [(5, 3), (TOP, None), (MAX_U, None)]


# 17-19: UNION and keyed operators over it


def test_union(data):
    rows = _rows(f"SELECT k FROM '{data['U']}' UNION SELECT k FROM '{data['I']}'")
    assert _ks(rows) == [(None,), (MIN_I,), (-1,), (0,), (5,), (MAX_I,), (TOP,), (MAX_U,)]


def test_group_by_over_union_all(data):
    rows = _rows(f"SELECT k, COUNT(*) FROM (SELECT k FROM '{data['U']}' UNION ALL SELECT k FROM '{data['I']}') AS t GROUP BY k")
    assert _sorted(rows) == [(None, 2), (MIN_I, 1), (-1, 1), (0, 2), (5, 2), (MAX_I, 2), (TOP, 1), (MAX_U, 1)]


def test_count_distinct_over_union_all(data):
    rows = _rows(f"SELECT COUNT(DISTINCT k) FROM (SELECT k FROM '{data['U']}' UNION ALL SELECT k FROM '{data['I']}') AS t")
    assert rows == [(7,)]


# 20: narrow signed against UINT64


@pytest.mark.parametrize("narrow", ["I8", "I16", "I32"])
def test_narrow_signed_in(data, narrow):
    assert _ks(_rows(f"SELECT k FROM '{data[narrow]}' WHERE k IN (SELECT k FROM '{data['U64s']}')")) == [(5,)]


@pytest.mark.parametrize("narrow", ["I8", "I16", "I32"])
def test_narrow_signed_left_join(data, narrow):
    rows = _rows(f"SELECT n.k, u.k FROM {_leg(data[narrow], 'grouped')} AS n LEFT JOIN {_leg(data['U64s'], 'grouped')} AS u ON n.k = u.k")
    assert _sorted(rows) == [(-1, None), (5, 5)]


@pytest.mark.parametrize("narrow", ["I8", "I16", "I32"])
def test_narrow_signed_intersect(data, narrow):
    assert _ks(_rows(f"SELECT k FROM '{data[narrow]}' INTERSECT SELECT k FROM '{data['U64s']}'")) == [(5,)]


# 21: DECIMAL(38,0) keys of one type

D_VALUES = sorted([MAX_U, -1, TOP, MIN_I, 5, 2**64 + (5 ^ 0x9E3779B97F4A7C15)])


def test_decimal128_distinct(data):
    assert _ks(_rows(f"SELECT DISTINCT k FROM '{data['D']}'")) == [(v,) for v in D_VALUES]


def test_decimal128_group_by(data):
    rows = _rows(f"SELECT k, COUNT(*) FROM '{data['D']}' GROUP BY k")
    assert _sorted(rows) == [(v, 1) for v in D_VALUES]


def test_decimal128_count_distinct(data):
    assert _rows(f"SELECT COUNT(DISTINCT k) FROM '{data['D']}'") == [(6,)]


def test_decimal128_self_join(data):
    rows = _rows(f"SELECT a.k, b.k FROM {_leg(data['D'], 'grouped')} AS a JOIN {_leg(data['D'], 'grouped')} AS b ON a.k = b.k")
    assert _sorted(rows) == [(v, v) for v in D_VALUES]


# 22: ASOF MATCH_CONDITION, signed against unsigned. The bisect orders each side
# by its own type's sort key (signed: v ^ 2^63; unsigned: raw), so the two orders
# disagree at every width, not only for UINT64.


@pytest.mark.parametrize("a_type,b_type,b_values", [
    (pa.int64(), pa.uint32(), [5, 15, 25]),
    (pa.int32(), pa.uint8(), [5, 15, 25]),
    (pa.int64(), pa.uint64(), [5, 15, 25]),
    (pa.int64(), pa.uint64(), [5, 15, TOP]),
])
def test_asof_match_condition_signed_unsigned(tmp_path, a_type, b_type, b_values):
    def write(name, columns):
        path = tmp_path / name
        path.mkdir()
        pq.write_table(pa.table({c: pa.array(v, type=t) for c, (t, v) in columns.items()}),
                       path / "part.parquet")
        return str(path)

    a = write("a", {"t": (a_type, [10, 20, 30])})
    b = write("b", {"t": (b_type, b_values), "v": (pa.int64(), [1, 2, 3])})
    rows = _rows(f"SELECT a.t, b.v FROM '{a}' AS a ASOF JOIN '{b}' AS b MATCH_CONDITION(a.t >= b.t)")
    # b's third value is 25 or 2^63: 30 >= 25 matches it, 30 >= 2^63 does not
    expected_last = 3 if b_values[2] == 25 else 2
    assert _sorted(rows) == [(10, 1), (20, 2), (30, expected_last)]


# 24: the runtime min/max bound and key filter stay off for a UINT64 x signed key:
# the two sides' ordinal spaces differ.


def test_runtime_bound_not_wired(data):
    session = opteryx.session()
    sql = f"SELECT u.k FROM '{data['U']}' AS u INNER JOIN '{data['I']}' AS i ON u.k = i.k"
    for _ in session.execute_to_morsels(sql):
        pass
    assert session.telemetry.get("runtime_minmax_bounds_wired", 0) == 0


# The statistics gate: a UINT64 key whose scan statistics prove every value < 2^63
# meets no negative signed value, so the pair keeps its uncast 64-bit key.


def _join_key_targets(monkeypatch):
    from opteryx.managers.execution.compiler import _Compiler

    seen = []
    original = _Compiler._key_pair_target

    def spy(self, *args):
        result = original(self, *args)
        seen.append(None if result is None else str(result[1]))
        return result

    monkeypatch.setattr(_Compiler, "_key_pair_target", spy)
    return seen


@pytest.mark.parametrize("form", FORMS)
def test_statistics_below_sign_bit_needs_no_cast(data, form, monkeypatch):
    seen = _join_key_targets(monkeypatch)
    rows = _rows(f"SELECT u.k, i.k FROM {_leg(data['Us'], form)} AS u JOIN {_leg(data['I'], form)} AS i ON u.k = i.k")
    assert _sorted(rows) == _sorted(PAIRS)
    assert seen == [None]


def test_statistics_do_not_follow_a_union_identity(data, monkeypatch):
    # The UNION's output column keeps the left leg's identity (Us, max < 2^63) but
    # carries the right leg's 2^64-1 too: Us's statistics prove nothing about it.
    seen = _join_key_targets(monkeypatch)
    union = f"(SELECT k FROM (SELECT k FROM '{data['Us']}' UNION ALL SELECT k FROM '{data['U64s']}') AS t GROUP BY k)"
    rows = _rows(f"SELECT u.k, i.k FROM {union} AS u JOIN {_leg(data['I'], 'grouped')} AS i ON u.k = i.k")
    assert _sorted(rows) == _sorted(PAIRS)
    assert seen == ["DECIMAL(38, 0)"]
