"""
Parquet page search (docs/PARQUET_PAGE_SEARCH_DESIGN.md): `LIKE '%x%'` and
`NOT LIKE '%x%'` evaluated on raw page bytes must return exactly the rows a
per-value `x in value` returns.

The search runs over a PLAIN byte_array value region — [len32][bytes]... — as one
buffer, ignoring value boundaries, then maps each occurrence back to its value.
Its one way to be wrong is to accept an occurrence that is not wholly inside a
value: one that straddles two values, or that overlaps a 4-byte length prefix.
The oracle data here is built to make those false candidates COMMON rather than
rare:

  * values are drawn from a tiny alphabet ("a", "b", " ") so needles occur often
    and across boundaries;
  * value lengths are drawn from a set that includes 32, 97 and 98 — the length
    prefix of such a value starts with the byte " ", "a" or "b", so the prefix
    bytes themselves look like needle bytes. A search that forgets the boundary
    check matches inside prefixes.

Every file shape the decoder takes a different branch for is covered: PLAIN and
dictionary pages, a dictionary that spills to PLAIN mid-chunk, data page v1 and
v2, nullable and required columns, compressed and not, many small pages. Each
query is also run with another column projected and another conjunct, so the
rows the search keeps are checked to line up across columns.

Each fixture asserts the search actually ran (rugo's ps_* counters), so a change
that quietly disarmed it would fail here rather than pass by testing nothing.

`ILIKE '%x%'` / `NOT ILIKE` (docs/PARQUET_PAGE_SEARCH_CI_DESIGN.md) run the same
grid over mixed-case data with an ASCII case fold. The alphabet adds the bytes
either side of A-Z and a-z (@ [ ` {), which must NOT fold, and lengths whose
prefix byte is a letter of either case or one of those neighbours. The oracle is
the kernel's fold for the subject type: ASCII-only for VARCHAR, Unicode for
NVARCHAR, where only an all-ASCII needle may arm the search. The NVARCHAR subject
the scan can be handed is a VARIANT `->>` text path (a plain NVARCHAR column is
not pushed), so those cases run on a VARIANT column.
"""

import json
import os
import random
import sys
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(1, os.path.join(sys.path[0], "../../../.."))

import opteryx
from rugo import parquet as rugo_parquet
from opteryx.connectors import DiskConnector

N = 6_000
ALPHABET = "ab "
LENGTHS = [0, 1, 2, 3, 5, 32, 97, 98]
NEEDLES = ["a", "ab", "b a", "a ", " a", "aa", "bb ", "abab", "b" * 40, "ba" * 60]

_WS_COUNTER = [0]


CI_ALPHABET = "aAbB @[`{"
CI_LENGTHS = [0, 1, 2, 3, 32, 64, 65, 66, 91, 96, 97, 98, 123]
CI_NEEDLES = ["a", "B", "`", "{", "aB", "b A", "@", "[b", "AbAb", "B" * 30, "Ab" * 50]
# NVARCHAR (VARIANT path) values: mixed case plus a non-ASCII letter in both cases.
NV_ALPHABET = "aAbB @\u00e9\u00c9"


def _values(seed, null_rate, alphabet, lengths):
    rnd = random.Random(seed)
    out = []
    for _ in range(N):
        if null_rate and rnd.random() < null_rate:
            out.append(None)
            continue
        n = rnd.choice(lengths)
        out.append("".join(rnd.choice(alphabet) for _ in range(n)))
    return out


SHAPES = {
    # name: (write_table kwargs, null_rate, required)
    "plain_v1_snappy": (dict(use_dictionary=False, data_page_version="1.0", compression="snappy"), 0.15, False),
    "plain_v2_zstd": (dict(use_dictionary=False, data_page_version="2.0", compression="zstd"), 0.15, False),
    "plain_required": (dict(use_dictionary=False, compression="none"), 0.0, True),
    "plain_nullable_no_nulls": (dict(use_dictionary=False, compression="none"), 0.0, False),
    "dict_v1": (dict(use_dictionary=True, data_page_version="1.0", compression="snappy"), 0.15, False),
    "dict_v2_required": (dict(use_dictionary=True, data_page_version="2.0", compression="zstd"), 0.0, True),
    # Dictionary outgrows its page and spills to PLAIN inside the same chunk.
    "dict_spill": (dict(use_dictionary=True, dictionary_pagesize_limit=256, compression="none"), 0.15, False),
}


def _write(shape, alphabet, lengths):
    kwargs, null_rate, required = SHAPES[shape]
    seed = sum(map(ord, shape))
    vals = _values(seed, null_rate, alphabet, lengths)
    rnd = random.Random(seed + 1)
    tbl = pa.table(
        {
            "k": pa.array(range(N), type=pa.int64()),
            "s": pa.array(vals, type=pa.string()),
            "t": pa.array([rnd.choice(["x", "y", "z"]) for _ in range(N)], type=pa.string()),
        }
    )
    if required:
        fields = [f.with_nullable(False) if f.name == "s" else f for f in tbl.schema]
        tbl = tbl.cast(pa.schema(fields))
    _WS_COUNTER[0] += 1
    ws = f"ws_pagesearch_{_WS_COUNTER[0]}"
    tmp = tempfile.mkdtemp()
    data_dir = os.path.join(tmp, ws, "t")
    os.makedirs(data_dir)
    path = os.path.join(data_dir, "data.parquet")
    # Small pages: many per chunk, so whole-page discards and page boundaries occur.
    pq.write_table(tbl, path, row_group_size=2_500, data_page_size=2_048, **kwargs)

    encodings = set()
    md = pq.ParquetFile(path).metadata
    for rg in range(md.num_row_groups):
        encodings |= set(md.row_group(rg).column(1).encodings)
    if shape == "dict_spill":
        assert "RLE_DICTIONARY" in encodings and "PLAIN" in encodings, encodings
    elif kwargs["use_dictionary"]:
        assert "RLE_DICTIONARY" in encodings, encodings
    else:
        assert "RLE_DICTIONARY" not in encodings, encodings
    return tmp, ws, vals


def _query_decoded(tmp, ws, sql):
    """Rows of `sql`, and its scans' decode counters (io_scan_diagnostics `decode`) summed."""
    cwd = os.getcwd()
    os.chdir(tmp)
    try:
        opteryx.register_workspace(ws, DiskConnector)
        session = opteryx.session()
        rows = []
        for morsel in session.execute_to_morsels(sql.format(T=f"{ws}.t")):
            cols = [morsel.column(n).to_pylist() for n in morsel.column_names]
            rows.extend(zip(*cols))
        diags = session.telemetry["io_scan_diagnostics"]
        return rows, {k: sum(d["decode"][k] for d in diags) for k in diags[0]["decode"]}
    finally:
        os.chdir(cwd)


def _query(tmp, ws, sql):
    return _query_decoded(tmp, ws, sql)[0]


def _oracle(vals, needle, negate, t_filter=None, t_col=None, fold=None):
    """`fold` None = LIKE (exact); "ascii" = VARCHAR ILIKE; "unicode" = NVARCHAR ILIKE."""
    keep = []
    for k, v in enumerate(vals):
        if v is None:
            continue  # NULL [NOT] LIKE x is NULL: never kept
        if fold == "ascii":
            hit = needle.encode().lower() in v.encode().lower()
        elif fold == "unicode":
            hit = needle.lower() in v.lower()
        else:
            hit = needle in v
        if hit == negate:
            continue
        if t_filter is not None and t_col[k] != t_filter:
            continue
        keep.append(k)
    return keep


@pytest.fixture(scope="module", params=sorted(SHAPES))
def dataset(request):
    return (request.param,) + _write(request.param, ALPHABET, LENGTHS)


@pytest.fixture(scope="module", params=sorted(SHAPES))
def ci_dataset(request):
    return (request.param,) + _write(request.param, CI_ALPHABET, CI_LENGTHS)


@pytest.fixture(scope="module")
def nv_dataset():
    """A VARIANT column `data` whose `->>'s'` path (bound NVARCHAR) holds mixed-case
    text with a non-ASCII letter, written by rugo; `vals[k]` is row k's text."""
    vals = _values(sum(map(ord, "nvarchar")), 0.0, NV_ALPHABET, CI_LENGTHS)
    _WS_COUNTER[0] += 1
    ws = f"ws_pagesearch_{_WS_COUNTER[0]}"
    tmp = tempfile.mkdtemp()
    data_dir = os.path.join(tmp, ws, "t")
    os.makedirs(data_dir)
    src = os.path.join(tmp, "v.jsonl")
    with open(src, "w", encoding="utf-8") as f:
        f.write("\n".join(json.dumps({"k": k, "s": v}, ensure_ascii=False) for k, v in enumerate(vals)) + "\n")
    morsel = next(iter(opteryx.session().execute_to_morsels(
        f"SELECT data FROM READ_JSONL('{src}', as_variant => 'data')")))
    with open(os.path.join(data_dir, "data.parquet"), "wb") as f:
        f.write(rugo_parquet.write_parquet(morsel, max_rows_per_row_group=2_500))
    return tmp, ws, vals


@pytest.mark.parametrize("negate", [False, True], ids=["like", "not_like"])
@pytest.mark.parametrize("needle", NEEDLES)
def test_page_search_matches_per_value_oracle(dataset, needle, negate):
    shape, tmp, ws, vals = dataset
    op = "NOT LIKE" if negate else "LIKE"
    rows = _query(tmp, ws, f"SELECT k, s FROM {{T}} WHERE s {op} '%{needle}%' ORDER BY k")
    expected = _oracle(vals, needle, negate)
    assert [r[0] for r in rows] == expected, (shape, needle, op)
    # The surviving rows of the OTHER column must line up with the searched one.
    assert all(r[1] == vals[r[0]] for r in rows), (shape, needle, op)


@pytest.mark.parametrize("negate", [False, True], ids=["like", "not_like"])
def test_page_search_with_a_second_conjunct(dataset, negate):
    shape, tmp, ws, vals = dataset
    rnd = random.Random(sum(map(ord, shape)) + 1)
    t_col = [rnd.choice(["x", "y", "z"]) for _ in range(N)]
    op = "NOT LIKE" if negate else "LIKE"
    rows = _query(tmp, ws, f"SELECT k, t FROM {{T}} WHERE s {op} '%ab%' AND t = 'y' ORDER BY k")
    assert [r[0] for r in rows] == _oracle(vals, "ab", negate, "y", t_col), (shape, op)
    assert all(r[1] == "y" for r in rows)


def test_page_search_ran(dataset):
    """The search must actually have evaluated pages for this file shape —
    otherwise every oracle test above passes while testing nothing."""
    shape, tmp, ws, vals = dataset
    _, tel = _query_decoded(tmp, ws, "SELECT COUNT(*) FROM {T} WHERE s LIKE '%abab%'")
    assert tel["ps_pages"] > 0, (shape, tel)
    assert tel["ps_rows_out"] < tel["ps_rows_in"], (shape, tel)


def test_page_search_discards_pages_without_a_hit():
    """A needle present in one value only: every other PLAIN page is dropped
    whole, and the one row still comes back."""
    rnd = random.Random(3)
    vals = ["".join(rnd.choice("ab ") for _ in range(rnd.choice(LENGTHS))) for _ in range(N)]
    vals[4321] = "zzz-the-only-needle-zzz"
    tbl = pa.table({"k": pa.array(range(N), type=pa.int64()), "s": pa.array(vals, type=pa.string())})
    _WS_COUNTER[0] += 1
    ws = f"ws_pagesearch_{_WS_COUNTER[0]}"
    tmp = tempfile.mkdtemp()
    data_dir = os.path.join(tmp, ws, "t")
    os.makedirs(data_dir)
    pq.write_table(tbl, os.path.join(data_dir, "data.parquet"), use_dictionary=False,
                   row_group_size=N, data_page_size=2_048, compression="none")
    rows, tel = _query_decoded(tmp, ws, "SELECT k FROM {T} WHERE s LIKE '%the-only-needle%'")
    assert rows == [(4321,)]
    assert tel["ps_pages"] > 1, tel
    assert tel["ps_pages_discarded"] == tel["ps_pages"] - 1, tel


def _searched(tmp, ws, sql):
    """Rows of `sql` and whether the searched predicate reached the decoder: a
    page searched, or a dictionary's entries tested (a chunk whose dictionary
    has no passing entry is dropped whole, with no page searched)."""
    rows, tel = _query_decoded(tmp, ws, sql)
    return rows, tel["ps_pages"] + tel["ps_dict_entries"] > 0


def _lit(needle):
    """`needle` as SQL literal text that survives `_query`'s str.format."""
    return needle.replace("{", "{{").replace("}", "}}")


@pytest.mark.parametrize("negate", [False, True], ids=["ilike", "not_ilike"])
@pytest.mark.parametrize("needle", CI_NEEDLES)
def test_ci_page_search_matches_per_value_oracle(ci_dataset, needle, negate):
    shape, tmp, ws, vals = ci_dataset
    op = "NOT ILIKE" if negate else "ILIKE"
    rows, searched = _searched(tmp, ws, f"SELECT k, s FROM {{T}} WHERE s {op} '%{_lit(needle)}%' ORDER BY k")
    assert [r[0] for r in rows] == _oracle(vals, needle, negate, fold="ascii"), (shape, needle, op)
    assert all(r[1] == vals[r[0]] for r in rows), (shape, needle, op)
    assert searched, (shape, needle, op)


@pytest.mark.parametrize("negate", [False, True], ids=["ilike", "not_ilike"])
def test_ci_page_search_with_a_second_conjunct(ci_dataset, negate):
    shape, tmp, ws, vals = ci_dataset
    rnd = random.Random(sum(map(ord, shape)) + 1)
    t_col = [rnd.choice(["x", "y", "z"]) for _ in range(N)]
    op = "NOT ILIKE" if negate else "ILIKE"
    rows = _query(tmp, ws, f"SELECT k, t FROM {{T}} WHERE s {op} '%aB%' AND t = 'y' ORDER BY k")
    assert [r[0] for r in rows] == _oracle(vals, "aB", negate, "y", t_col, fold="ascii"), (shape, op)


def test_ci_varchar_non_ascii_needle_folds_ascii_only(ci_dataset):
    """VARCHAR folds ASCII only, so any needle arms the search: 'é' matches 'é'
    and never 'É'. The data here has no non-ASCII byte, so nothing matches."""
    shape, tmp, ws, vals = ci_dataset
    rows, searched = _searched(tmp, ws, "SELECT k FROM {T} WHERE s ILIKE '%a\u00e9%'")
    assert rows == [] and searched, shape


@pytest.mark.parametrize("negate", [False, True], ids=["ilike", "not_ilike"])
@pytest.mark.parametrize("needle", ["a", "B", "aB", "b A", "@", "A" * 30])
def test_ci_nvarchar_ascii_needle_is_searched(nv_dataset, needle, negate):
    """NVARCHAR folds Unicode; an all-ASCII needle is still exact under the ASCII
    byte fold (design §2), so the search arms and the answer is the Unicode one."""
    tmp, ws, vals = nv_dataset
    op = "NOT ILIKE" if negate else "ILIKE"
    rows, searched = _searched(tmp, ws, f"SELECT CAST(data->>'k' AS INTEGER) AS k FROM {{T}} WHERE data->>'s' {op} '%{_lit(needle)}%' ORDER BY k")
    assert [r[0] for r in rows] == _oracle(vals, needle, negate, fold="unicode"), (needle, op)
    assert searched, (needle, op)


@pytest.mark.parametrize("negate", [False, True], ids=["ilike", "not_ilike"])
@pytest.mark.parametrize("needle", ["\u00e9", "\u00c9", "a\u00c9"])
def test_ci_nvarchar_non_ascii_needle_declines(nv_dataset, needle, negate):
    """D3: a non-ASCII needle on NVARCHAR is declined (the byte fold cannot match
    'É' to 'é'); the kernel alone answers, with the Unicode fold."""
    tmp, ws, vals = nv_dataset
    op = "NOT ILIKE" if negate else "ILIKE"
    rows, searched = _searched(tmp, ws, f"SELECT CAST(data->>'k' AS INTEGER) AS k FROM {{T}} WHERE data->>'s' {op} '%{_lit(needle)}%' ORDER BY k")
    expected = _oracle(vals, needle, negate, fold="unicode")
    assert [r[0] for r in rows] == expected, (needle, op)
    assert not searched, (needle, op)
    assert expected, "the Unicode fold must find something here, or this tests nothing"


# ── String settlement (ParquetIOPipeline::set_string_settle) ──────────────────
# With the searched column filter-only and its conjunct the whole predicate, the
# search alone answers: the column is never materialised, the predicate never
# re-run. Every shape above, plus DELTA_BYTE_ARRAY, whose pages the search cannot
# decide — that row group must fall back to the ordinary prefilter.


def _settled(tmp, ws, sql):
    cwd = os.getcwd()
    os.chdir(tmp)
    try:
        opteryx.register_workspace(ws, DiskConnector)
        session = opteryx.session()
        rows = [r for m in session.execute_to_morsels(sql.format(T=f"{ws}.t"))
                for r in zip(*[m.column(n).to_pylist() for n in m.column_names])]
        return rows, sum(d.get("settled_rows", 0) for d in session.telemetry["io_scan_diagnostics"])
    finally:
        os.chdir(cwd)


@pytest.mark.parametrize("negate", [False, True], ids=["like", "not_like"])
@pytest.mark.parametrize("needle", NEEDLES)
def test_string_settlement_matches_per_value_oracle(dataset, needle, negate):
    shape, tmp, ws, vals = dataset
    op = "NOT LIKE" if negate else "LIKE"
    expected = _oracle(vals, needle, negate)
    rows, settled = _settled(tmp, ws, f"SELECT k FROM {{T}} WHERE s {op} '%{needle}%' ORDER BY k")
    assert [r[0] for r in rows] == expected, (shape, needle, op)
    assert settled == len(expected), (shape, needle, op, settled)
    rows, _ = _settled(tmp, ws, f"SELECT COUNT(*) FROM {{T}} WHERE s {op} '%{needle}%'")
    assert rows == [(len(expected),)], (shape, needle, op)


@pytest.mark.parametrize("negate", [False, True], ids=["ilike", "not_ilike"])
@pytest.mark.parametrize("needle", CI_NEEDLES)
def test_string_settlement_ci_matches_per_value_oracle(ci_dataset, needle, negate):
    shape, tmp, ws, vals = ci_dataset
    op = "NOT ILIKE" if negate else "ILIKE"
    expected = _oracle(vals, needle, negate, fold="ascii")
    rows, settled = _settled(tmp, ws, f"SELECT k FROM {{T}} WHERE s {op} '%{_lit(needle)}%' ORDER BY k")
    assert [r[0] for r in rows] == expected, (shape, needle, op)
    assert settled == len(expected), (shape, needle, op, settled)


@pytest.mark.parametrize("negate", [False, True], ids=["like", "not_like"])
def test_string_settlement_not_armed_when_the_column_is_read(dataset, negate):
    shape, tmp, ws, vals = dataset
    op = "NOT LIKE" if negate else "LIKE"
    rows, settled = _settled(tmp, ws, f"SELECT k, s FROM {{T}} WHERE s {op} '%ab%' ORDER BY k")
    assert [r[0] for r in rows] == _oracle(vals, "ab", negate), (shape, op)
    assert settled == 0, (shape, op)


@pytest.mark.parametrize("negate", [False, True], ids=["like", "not_like"])
def test_string_settlement_undecidable_pages_fall_back(negate):
    """DELTA_BYTE_ARRAY pages are not searched: no row group settles, and the
    ordinary prefilter still gives the oracle's rows."""
    vals = _values(7, 0.15, ALPHABET, LENGTHS)
    tbl = pa.table({"k": pa.array(range(N), type=pa.int64()), "s": pa.array(vals, type=pa.string())})
    _WS_COUNTER[0] += 1
    ws = f"ws_pagesearch_{_WS_COUNTER[0]}"
    tmp = tempfile.mkdtemp()
    data_dir = os.path.join(tmp, ws, "t")
    os.makedirs(data_dir)
    path = os.path.join(data_dir, "data.parquet")
    pq.write_table(tbl, path, use_dictionary=False, column_encoding={"s": "DELTA_BYTE_ARRAY"},
                   row_group_size=2_500, data_page_size=2_048, compression="none")
    assert "DELTA_BYTE_ARRAY" in pq.ParquetFile(path).metadata.row_group(0).column(1).encodings
    op = "NOT LIKE" if negate else "LIKE"
    rows, settled = _settled(tmp, ws, f"SELECT k FROM {{T}} WHERE s {op} '%ab%' ORDER BY k")
    assert [r[0] for r in rows] == _oracle(vals, "ab", negate), op
    assert settled == 0, op
