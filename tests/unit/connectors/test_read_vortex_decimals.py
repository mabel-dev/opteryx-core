"""Vortex decimals read exactly: precision <= 18 as DECIMAL (int64), 19..38 as DECIMAL128.

Files are written by vortex-data, whose compressor picks the shapes covered here:
vortex.decimal_byte_parts over bit-packed parts, vortex.decimal, and the generic constant, dict,
sparse and masked arrays over a decimal. Checked through SQL and through rugo.vortex.read_vortex.
"""

import decimal
import os
import random
import sys

import pytest

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "..", "..", ".."))

import pyarrow as pa  # noqa: E402
import vortex as vx  # noqa: E402

import opteryx  # noqa: E402
from rugo import vortex as rv  # noqa: E402

pytestmark = pytest.mark.usefixtures("allow_local_reads")

N = 100_000
D = decimal.Decimal


def run(sql):
    rows = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        rows.extend(zip(*[morsel.column(n).to_pylist() for n in morsel.column_names]))
    return rows


def _random(precision, scale):
    rng = random.Random(precision * 100 + scale)
    top = 10**precision - 1
    return [None if i % 17 == 0 else D(rng.randint(-top, top)).scaleb(-scale) for i in range(N)]


def _fit(unscaled, p, s):
    # the unscaled value cut to p digits, so every shape fits every precision
    return D(abs(unscaled) % 10**p * (1 if unscaled >= 0 else -1)).scaleb(-s)


SHAPES = {
    "random": _random,
    "constant": lambda p, s: [_fit(1234, p, s)] * N,
    "low_cardinality": lambda p, s: [_fit(v, p, s) for v in random.Random(3).choices([150, -225, 9999, 1], k=N)],
    "mostly_null": lambda p, s: [_fit(777, p, s) if i % 1000 == 0 else None for i in range(N)],
    "all_null": lambda p, s: [None] * N,
}


def _key(v):
    return (v is None, v if v is not None else 0)


@pytest.mark.parametrize("precision,scale", [(1, 1), (5, 0), (9, 2), (18, 4), (19, 3), (38, 10)])
@pytest.mark.parametrize("shape", sorted(SHAPES))
def test_decimals_read_exactly(tmp_path, precision, scale, shape):
    values = SHAPES[shape](precision, scale)
    path = str(tmp_path / "d.vortex")
    vx.io.write(vx.array(pa.table({"d": pa.array(values, pa.decimal128(precision, scale))})), path)

    got = [row[0] for row in run(f"SELECT d FROM READ_VORTEX('{path}')")]
    assert sorted(got, key=_key) == sorted(values, key=_key)

    present = [v for v in values if v is not None]
    lo, hi, n = run(f"SELECT MIN(d), MAX(d), COUNT(d) FROM READ_VORTEX('{path}')")[0]
    assert (lo, hi, n) == ((min(present), max(present), len(present)) if present else (None, None, 0))

    with open(path, "rb") as f:
        batches = rv.read_vortex(f.read())["batches"]
    assert [v for batch in batches for v in batch[0].to_pylist()] == values


def test_a_decimal_wider_than_38_digits_is_refused_by_name(tmp_path):
    path = str(tmp_path / "wide.vortex")
    vx.io.write(vx.array(pa.table({"d": pa.array([D(1)], pa.decimal256(40, 0))})), path)
    with pytest.raises(Exception, match="precision 40 has no Draken type"):
        run(f"SELECT d FROM READ_VORTEX('{path}')")
