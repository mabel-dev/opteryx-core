"""READ_VORTEX of list columns (Vortex List / FixedSizeList) as ARRAY: every element type
draken's arrays carry, arrays of arrays, NULL rows, NULL elements and empty lists, through rugo
and through SQL, against what vortex-data reads back; the element types not yet read are
refused by name. (A list of structs reads as JSON text: test_read_vortex_structs.py.)"""

import datetime
import decimal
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

N = 20_000


def _values(element: pa.DataType, rng: random.Random):
    if pa.types.is_boolean(element):
        return lambda: rng.random() < 0.5
    if pa.types.is_floating(element):
        return lambda: rng.uniform(-1e6, 1e6) if element.bit_width == 64 else float(rng.randint(-1000, 1000)) / 4
    if pa.types.is_string(element):
        return lambda: f"w{rng.randint(0, 40)}" * rng.randint(0, 4)
    if pa.types.is_binary(element):
        return lambda: bytes(rng.randint(0, 255) for _ in range(rng.randint(0, 20)))
    info = (element.bit_width, pa.types.is_signed_integer(element))
    lo, hi = (-(2 ** (info[0] - 1)), 2 ** (info[0] - 1) - 1) if info[1] else (0, 2 ** info[0] - 1)
    return lambda: rng.randint(lo, hi)


def _rows(element: pa.DataType, seed: int):
    rng = random.Random(seed)
    value = _values(element, rng)

    def row(i):
        if i % 11 == 0:
            return None
        if i % 7 == 0:
            return []
        return [None if rng.random() < 0.1 else value() for _ in range(rng.randint(1, 6))]

    return [row(i) for i in range(N)]


ELEMENTS = [
    pa.int8(), pa.int16(), pa.int32(), pa.int64(),
    pa.uint8(), pa.uint16(), pa.uint32(), pa.uint64(),
    pa.float32(), pa.float64(), pa.bool_(), pa.string(), pa.binary(),
]


def _write(tmp_path, table: pa.Table) -> str:
    path = str(tmp_path / "lists.vortex")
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


def _expected(path: str, column: str):
    return vx.open(path).to_arrow().read_all().column(column).to_pylist()


@pytest.mark.parametrize("element", ELEMENTS, ids=str)
def test_a_list_of_each_element_type_reads_as_vortex_data_reads_it(tmp_path, element):
    path = _write(tmp_path, pa.table({"l": pa.array(_rows(element, 1), pa.list_(element))}))
    want = _expected(path, "l")
    assert _rugo(path, "l") == want
    assert _rugo(path, "l", rows_per_batch=777) == want   # batches that do not meet chunk edges
    got = [r[0] for r in _sql(f"SELECT l FROM READ_VORTEX('{path}')")]
    assert sorted(map(repr, got)) == sorted(map(repr, want))   # parallel units: compare as multisets


def test_arrays_of_arrays_and_fixed_size_lists(tmp_path):
    rng = random.Random(3)
    nested = [None if i % 9 == 0 else [None if j % 3 == 2 else [rng.randint(-9, 9) if j else None for _ in range(j)] for j in range(i % 4)] for i in range(N)]
    deep = [None if i % 5 == 0 else [[[i, j]] for j in range(i % 3)] for i in range(N)]
    fixed = [None if i % 13 == 0 else [float(i), None if i % 2 else -float(i), 0.5] for i in range(N)]
    path = _write(tmp_path, pa.table({
        "nested": pa.array(nested, pa.list_(pa.list_(pa.int32()))),
        "deep": pa.array(deep, pa.list_(pa.list_(pa.list_(pa.int64())))),
        "fixed": pa.array(fixed, pa.list_(pa.float64(), 3)),
    }))
    for column in ("nested", "deep", "fixed"):
        want = _expected(path, column)
        assert _rugo(path, column) == want, column
        got = [r[0] for r in _sql(f"SELECT {column} FROM READ_VORTEX('{path}')")]
        assert sorted(map(repr, got)) == sorted(map(repr, want)), column


def test_list_views_with_rows_out_of_order_and_overlapping(tmp_path):
    rng = random.Random(5)
    values = pa.array([None if v % 17 == 0 else f"v{v}" for v in range(5_000)], pa.string())
    offsets, sizes = [], []
    for i in range(N):
        offsets.append(rng.randint(0, 4_990))
        sizes.append(0 if i % 9 == 0 else rng.randint(0, 10))
    mask = pa.array([i % 8 == 0 for i in range(N)])
    view = pa.ListViewArray.from_arrays(pa.array(offsets, pa.int32()), pa.array(sizes, pa.int32()), values, mask=mask)
    ordered = [None if i % 8 == 0 else values[offsets[i]:offsets[i] + sizes[i]].to_pylist() for i in range(N)]
    path = _write(tmp_path, pa.table({"v": view}))
    want = _expected(path, "v")
    assert want == ordered
    assert _rugo(path, "v") == want
    assert _rugo(path, "v", rows_per_batch=333) == want
    got = [r[0] for r in _sql(f"SELECT v FROM READ_VORTEX('{path}')")]
    assert sorted(map(repr, got)) == sorted(map(repr, want))


def test_list_columns_that_are_all_null_all_empty_or_all_the_same(tmp_path):
    path = _write(tmp_path, pa.table({
        "nulls": pa.array([None] * N, pa.list_(pa.int64())),
        "empty": pa.array([[] for _ in range(N)], pa.list_(pa.string())),
        "same_strings": pa.array([["a", None, "a much longer string than twelve"]] * N, pa.list_(pa.string())),
        "same_ints": pa.array([[1, -2, 3]] * N, pa.list_(pa.int32())),
        "same_bools": pa.array([[True, False, None]] * N, pa.list_(pa.bool_())),
    }))
    assert _rugo(path, "nulls") == [None] * N
    assert _rugo(path, "empty") == [[]] * N
    for column in ("same_strings", "same_ints", "same_bools"):
        want = _expected(path, column)
        assert _rugo(path, column) == want, column
        assert [r[0] for r in _sql(f"SELECT {column} FROM READ_VORTEX('{path}')")] == want, column
    assert _sql(f"SELECT COUNT(*), COUNT(nulls) FROM READ_VORTEX('{path}')") == [(N, 0)]


def test_arrays_work_in_sql(tmp_path):
    path = _write(tmp_path, pa.table({
        "id": pa.array(range(N), pa.int64()),
        "tags": pa.array([[f"t{i % 3}", f"t{i % 5}"] if i % 4 else None for i in range(N)], pa.list_(pa.string())),
    }))
    assert _sql(f"SELECT tags FROM READ_VORTEX('{path}') WHERE id = 7") == [(["t1", "t2"],)]
    unnested = _sql(f"SELECT COUNT(*) FROM READ_VORTEX('{path}') CROSS JOIN UNNEST(tags) AS t")
    assert unnested == [(2 * sum(1 for i in range(N) if i % 4),)]
    assert _sql(f"SELECT COUNT(*) FROM READ_VORTEX('{path}') WHERE 't4' = ANY(tags)") == [(sum(1 for i in range(N) if i % 4 and i % 5 == 4),)]


@pytest.mark.parametrize(
    "array, refusal",
    [
        (pa.array([[datetime.date(2026, 12, 11)]], pa.list_(pa.date32())), "a list of 'vortex.date' values is not implemented yet"),
        (pa.array([[decimal.Decimal("1.25")]], pa.list_(pa.decimal128(9, 2))), "a list of decimal values is not implemented yet"),
    ],
    ids=["date", "decimal"],
)
def test_list_elements_not_yet_read_are_refused_by_name(tmp_path, array, refusal):
    path = _write(tmp_path, pa.table({"l": array}))
    with pytest.raises(NotSupportedError, match=f"column 'l'.*{refusal}"):
        _sql(f"SELECT l FROM READ_VORTEX('{path}')")


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
