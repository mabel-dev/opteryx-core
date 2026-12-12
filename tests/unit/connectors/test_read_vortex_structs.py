"""READ_VORTEX of struct columns, and of lists holding structs, as NVARCHAR JSON text - the
rules Parquet's, Avro's and ORC's structs read by: fields in file order, a NULL field `null`, a
NULL row SQL NULL, NaN and the infinities `null`, decimals bare, dates and timestamps quoted
ISO 8601, binary quoted base64. Through rugo and through SQL, against what vortex-data reads
back; a struct holding a type not yet read is refused, naming the field."""

import base64
import datetime
import decimal
import json
import math
import os
import random
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import pyarrow as pa
import pytest
import vortex as vx

import opteryx
from opteryx.exceptions import NotSupportedError
from rugo import vortex as rv

N = 9_000


def _write(tmp_path, table: pa.Table) -> str:
    path = str(tmp_path / "structs.vortex")
    vx.io.write(vx.array(table), path)
    return path


def _rugo(path: str, column: str, rows_per_batch: int = 65536):
    got = []
    for batch in rv.read_vortex(open(path, "rb").read(), columns=[column], rows_per_batch=rows_per_batch)["batches"]:
        got.extend(batch[0].to_pylist())
    return got


def _sql(sql: str):
    rows = []
    for m in opteryx.session().execute_to_morsels(sql):
        rows.extend(zip(*[m.column(n).to_pylist() for n in m.column_names]))
    return rows


def _norm(v):
    """A value as the JSON rules render it, parsed back: key order kept, numbers exact."""
    if isinstance(v, dict):
        return [(k, _norm(x)) for k, x in v.items()]
    if isinstance(v, list):
        return [_norm(x) for x in v]
    if isinstance(v, float):
        return None if math.isnan(v) or math.isinf(v) else decimal.Decimal(repr(v))
    if isinstance(v, bytes):
        return base64.b64encode(v).decode()
    if isinstance(v, datetime.datetime):
        return v.replace(tzinfo=None).isoformat() + "+00:00"
    if isinstance(v, datetime.date):
        return v.isoformat()
    return v


def _parsed(texts):
    return [None if t is None else _norm(json.loads(t, parse_float=decimal.Decimal)) for t in texts]


def _expected(path: str, column: str):
    return [None if v is None else _norm(v) for v in vx.open(path).to_arrow().read_all().column(column).to_pylist()]


LEAVES = {
    "i8": (pa.int8(), lambda r: r.randint(-128, 127)),
    "i64": (pa.int64(), lambda r: r.randint(-(2**63), 2**63 - 1)),
    "u32": (pa.uint32(), lambda r: r.randint(0, 2**32 - 1)),
    "u64": (pa.uint64(), lambda r: r.randint(0, 2**64 - 1)),
    "f32": (pa.float32(), lambda r: r.choice([float("nan"), float("inf"), -0.0, r.randint(-4000, 4000) / 4])),
    "f64": (pa.float64(), lambda r: r.choice([float("nan"), float("-inf"), r.uniform(-1e9, 1e9)])),
    "b": (pa.bool_(), lambda r: r.random() < 0.5),
    "s": (pa.string(), lambda r: r.choice(["", "plain", 'quote " and \\ slash', "tab\there", "é ☃", "x" * 40])),
    "bin": (pa.binary(), lambda r: bytes(r.randint(0, 255) for _ in range(r.randint(0, 20)))),
    "d": (pa.date32(), lambda r: datetime.date(1970, 1, 1) + datetime.timedelta(days=r.randint(-30000, 30000))),
    "ts_us": (pa.timestamp("us"), lambda r: datetime.datetime(1970, 1, 1) + datetime.timedelta(microseconds=r.randint(-10**15, 10**15))),
    "ts_ms": (pa.timestamp("ms"), lambda r: datetime.datetime(1970, 1, 1) + datetime.timedelta(milliseconds=r.randint(-10**12, 10**12))),
    "ts_s": (pa.timestamp("s"), lambda r: datetime.datetime(1970, 1, 1) + datetime.timedelta(seconds=r.randint(-10**9, 10**9))),
    "dec9": (pa.decimal128(9, 2), lambda r: decimal.Decimal(r.randint(-10**8, 10**8)).scaleb(-2)),
    "dec38": (pa.decimal128(38, 5), lambda r: decimal.Decimal(r.randint(-10**37, 10**37)).scaleb(-5)),
}


def test_a_struct_of_every_leaf_type_reads_as_vortex_data_reads_it(tmp_path):
    rng = random.Random(7)
    typ = pa.struct([(name, t) for name, (t, _) in LEAVES.items()])
    rows = [
        None if i % 13 == 0 else {name: (None if rng.random() < 0.1 else make(rng)) for name, (_, make) in LEAVES.items()}
        for i in range(N)
    ]
    path = _write(tmp_path, pa.table({"s": pa.array(rows, typ)}))
    assert _parsed(_rugo(path, "s")) == _expected(path, "s")
    assert _parsed(_rugo(path, "s", rows_per_batch=777)) == _expected(path, "s")


def _nested_table(rng):
    inner = pa.struct([("x", pa.float64()), ("y", pa.list_(pa.int32())), ("z", pa.list_(pa.string(), 2))])
    s = pa.struct([("a", pa.int64()), ("b", pa.string()), ("c", inner), pa.field("n", pa.int8(), nullable=False)])
    kv = pa.struct([("k", pa.int64()), ("v", pa.string())])

    def opt(v, p=0.15):
        return None if rng.random() < p else v

    def inner_row(i):
        return opt({"x": opt(i / 4), "y": opt([opt(j) for j in range(i % 4)]), "z": opt([opt(f"z{i}"), "w"])})

    return pa.table({
        "s": pa.array([opt({"a": opt(i), "b": opt(f"b{i % 7}"), "c": inner_row(i), "n": i % 100}) for i in range(N)], s),
        "ls": pa.array([opt([opt({"k": j, "v": opt(str(j))}) for j in range(i % 4)]) for i in range(N)], pa.list_(kv)),
        "lls": pa.array([opt([opt([{"k": i, "v": None}] * (j % 3)) for j in range(i % 3)]) for i in range(N)], pa.list_(pa.list_(kv))),
        "fls": pa.array([opt([{"k": i, "v": "f"}, None]) for i in range(N)], pa.list_(kv, 2)),
    })


@pytest.mark.parametrize("column", ["s", "ls", "lls", "fls"])
def test_nested_structs_and_lists_of_structs(tmp_path, column):
    path = _write(tmp_path, _nested_table(random.Random(3)))
    assert _parsed(_rugo(path, column)) == _expected(path, column)
    assert _parsed(_rugo(path, column, rows_per_batch=777)) == _expected(path, column)


def test_struct_columns_that_are_all_null_or_all_the_same(tmp_path):
    typ = pa.struct([("a", pa.int64()), ("b", pa.list_(pa.string())), ("c", pa.struct([("d", pa.bool_())]))])
    same = {"a": 5, "b": ["p", None, "q"], "c": {"d": True}}
    path = _write(tmp_path, pa.table({
        "nulls": pa.array([None] * N, typ),
        "same": pa.array([same] * N, typ),
        "same_list": pa.array([[same, None]] * N, pa.list_(typ)),
    }))
    for column in ("nulls", "same", "same_list"):
        assert _parsed(_rugo(path, column)) == _expected(path, column), column


def test_struct_text_is_exactly_the_parquet_rendering(tmp_path):
    typ = pa.struct([
        ("i", pa.int64()), ("f", pa.float64()), ("s", pa.string()), ("bin", pa.binary()), ("d", pa.date32()),
        ("ts", pa.timestamp("us")), ("dec", pa.decimal128(9, 2)), ("l", pa.list_(pa.int64())), ("n", pa.struct([("m", pa.bool_())])),
    ])
    row = {"i": -3, "f": float("nan"), "s": 'a"b', "bin": b"\x00\xff", "d": datetime.date(2026, 12, 12),
           "ts": datetime.datetime(2026, 12, 12, 1, 2, 3, 4), "dec": decimal.Decimal("-1.50"), "l": [1, None], "n": None}
    path = _write(tmp_path, pa.table({"s": pa.array([row, None, {k: None for k in row}], typ)}))
    want = [
        '{"i":-3,"f":null,"s":"a\\"b","bin":"AP8=","d":"2026-12-12","ts":"2026-12-12T01:02:03.000004+00:00",'
        '"dec":-1.50,"l":[1,null],"n":null}',
        None,
        '{"i":null,"f":null,"s":null,"bin":null,"d":null,"ts":null,"dec":null,"l":null,"n":null}',
    ]
    assert _rugo(path, "s") == want
    assert [r[0] for r in _sql(f"SELECT s FROM READ_VORTEX('{path}')")] == want


def test_structs_work_in_sql(tmp_path):
    path = _write(tmp_path, _nested_table(random.Random(5)))
    table = vx.open(path).to_arrow().read_all()
    s = table.column("s").to_pylist()
    ls = table.column("ls").to_pylist()
    assert _sql(f"SELECT COUNT(*), COUNT(s), COUNT(ls) FROM READ_VORTEX('{path}')") == [
        (N, sum(v is not None for v in s), sum(v is not None for v in ls))
    ]
    want = sum(v["a"] for v in s if v is not None and v["b"] == "b3" and v["a"] is not None)
    assert _sql(f"SELECT SUM(CAST(s->>'a' AS INTEGER)) FROM READ_VORTEX('{path}') WHERE s->>'b' = 'b3'") == [(want,)]
    got = _sql(f"SELECT s, ls FROM READ_VORTEX('{path}')")
    assert _parsed([r[0] for r in got]) == [None if v is None else _norm(v) for v in s]
    assert _parsed([r[1] for r in got]) == [None if v is None else _norm(v) for v in ls]


@pytest.mark.parametrize(
    "array, refusal",
    [
        (pa.array([{"h": None}], pa.struct([("h", pa.float16())])), "struct field 'h': an f16 column has no Draken type"),
        (pa.array([{"m": [(1, 2)]}], pa.struct([("m", pa.map_(pa.int64(), pa.int64()))])), "struct field 'm': a map column is not implemented yet"),
    ],
    ids=["f16", "map"],
)
def test_struct_fields_not_yet_read_are_refused_by_name(tmp_path, array, refusal):
    path = _write(tmp_path, pa.table({"s": array}))
    with pytest.raises(NotSupportedError, match=f"column 's'.*{refusal}"):
        _sql(f"SELECT s FROM READ_VORTEX('{path}')")


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
