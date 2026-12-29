"""
Three-valued logic matrix: every predicate, in every position its value can be seen.

`NOT (s LIKE '%')` returned the rows where `s` IS NULL: constant folding had replaced
`s LIKE '%'` with `s IS NOT NULL`, which is FALSE where the LIKE is NULL. The two only
agree where NULL and FALSE are both "drop the row". Any rewrite can make that mistake, so
nothing here names a rewrite: predicates x positions x sources are generated, and the
expected rows come from the Kleene logic below, never from the engine.

Adding a predicate to `_predicates()` covers it in every position over every source.
"""

import datetime
import os
import re
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import pytest

import opteryx
from draken.interop import vector_from_sequence
from draken.morsels.morsel import Morsel
from rugo.parquet import write_parquet

# ── data ─────────────────────────────────────────────────────────────────────

_STRINGS = ["a", "", None, "ab", "ba", "bab", "A", "%", "_", None, "b", "a\nb"]
_INTS = [0, 1, None, -1, 2, None, 3, 4, 5, 1, None, 0]
_FLOATS = [0.0, 1.5, None, -1.0, 2.0, 4.5, None, 4.0, 1.5, 1.0, None, 0.0]
_BOOLS = [True, False, None, True, False, None, None, True, False, None, True, False]
_DATES = [None if i is None else datetime.date(2024, 1, 1) + datetime.timedelta(days=20 * i) for i in _INTS]

ROWS = [
    {"n": n, "s": s, "u": s, "i": i, "f": f, "b": b, "d": d}
    for n, (s, i, f, b, d) in enumerate(zip(_STRINGS, _INTS, _FLOATS, _BOOLS, _DATES))
]
_SQL_TYPES = {
    "n": "INTEGER", "s": "VARCHAR", "u": "NVARCHAR", "i": "INTEGER",
    "f": "FLOAT", "b": "BOOLEAN", "d": "DATE",
}


def _sql_literal(value):
    if value is None:
        return "NULL"
    if isinstance(value, (str, datetime.date)):
        return f"'{value}'"
    return str(value)


def _values_source():
    rows = ", ".join(
        "(" + ", ".join(_sql_literal(row[c]) for c in _SQL_TYPES) + ")" for row in ROWS
    )
    casts = ", ".join(f"CAST({c} AS {t}) AS {c}" for c, t in _SQL_TYPES.items())
    return f"(SELECT {casts} FROM (VALUES {rows}) AS v({', '.join(_SQL_TYPES)})) AS t"


def _write(path, rows, dictionary):
    kinds = {"n": "INT64", "s": "VARCHAR", "i": "INT64", "f": "FLOAT64", "b": "BOOL"}
    vectors = [vector_from_sequence([row[c] for row in rows], kind) for c, kind in kinds.items()]
    names = [c.encode() for c in kinds]
    path.write_bytes(bytes(write_parquet(Morsel.from_vectors(names, vectors), dictionary=dictionary)))


@pytest.fixture(scope="module")
def sources(tmp_path_factory):
    """VALUES; one Parquet file; and Parquet split so that some files are all-NULL and some
    NULL-free in every column, which is what lets statistics decide a whole file."""
    folder = tmp_path_factory.mktemp("three_valued")
    _write(folder / "plain.parquet", ROWS, False)
    _write(folder / "dict.parquet", ROWS, True)
    split = folder / "split"
    split.mkdir()
    for index, row in enumerate(ROWS):
        _write(split / f"part-{index}.parquet", [row], False)
    return {
        "values": _values_source(),
        "parquet": f"READ_PARQUET('{folder}/plain.parquet') AS t",
        "parquet_dict": f"READ_PARQUET('{folder}/dict.parquet') AS t",
        "parquet_split": f"READ_PARQUET('{split}/*.parquet') AS t",
    }


# ── the oracle: Kleene logic over None / True / False ────────────────────────


def _not(p):
    return None if p is None else not p


def _and(p, q):
    if p is False or q is False:
        return False
    return None if p is None or q is None else True


def _or(p, q):
    return _not(_and(_not(p), _not(q)))


def _strict(fn):
    """NULL if any argument is NULL, else fn: how every ordinary operator treats NULL."""
    return lambda *args: None if any(a is None for a in args) else fn(*args)


def _like(value, pattern, flags=0):
    regex = "".join(".*" if c == "%" else "." if c == "_" else re.escape(c) for c in pattern)
    return re.fullmatch(regex, value, flags | re.DOTALL) is not None


def _in(value, members):
    result = False
    for member in members:
        result = _or(result, None if value is None or member is None else value == member)
    return result


_COMPARISONS = {
    "=": lambda a, b: a == b, "!=": lambda a, b: a != b, "<": lambda a, b: a < b,
    "<=": lambda a, b: a <= b, ">": lambda a, b: a > b, ">=": lambda a, b: a >= b,
}
_PATTERNS = [
    "", "%", "%%", "%%%", "_", "%_", "_%", "a", "a%", "%a", "%a%", "%%a%%", "a%b", "_a", "%a%b%", "a_",
]


# ── predicates: (name, SQL, row -> None / True / False) ──────────────────────


def _predicates():
    cases = []

    def add(sql, fn):
        cases.append((sql, fn))

    for c in ("s", "u"):
        for pattern in _PATTERNS:
            if c == "u" and "_" in pattern:
                continue  # `_` over NVARCHAR is refused by the engine
            for op, flags in (("LIKE", 0), ("ILIKE", re.IGNORECASE)):
                match = _strict(lambda v, p=pattern, f=flags: _like(v, p, f))
                add(f"{c} {op} '{pattern}'", lambda r, c=c, m=match: m(r[c]))
                add(f"{c} NOT {op} '{pattern}'", lambda r, c=c, m=match: _not(m(r[c])))
        for value in ("", "a"):
            for op, compare in _COMPARISONS.items():
                fn = _strict(lambda v, x=value, k=compare: k(v.encode(), x.encode()))
                add(f"{c} {op} '{value}'", lambda r, c=c, f=fn: f(r[c]))
                add(f"'{value}' {op} {c}",
                    lambda r, c=c, x=value, k=compare: _strict(lambda v: k(x.encode(), v.encode()))(r[c]))
        for members in (("a",), ("a", ""), ("zz",)):
            sql = ", ".join(f"'{m}'" for m in members)
            add(f"{c} IN ({sql})", lambda r, c=c, m=members: _in(r[c], m))
            add(f"{c} NOT IN ({sql})", lambda r, c=c, m=members: _not(_in(r[c], m)))
        add(f"{c} LIKE 'a%' OR {c} LIKE '%'",
            lambda r, c=c: _strict(lambda v: True)(r[c]))
        add(f"{c} NOT LIKE 'a%' AND {c} NOT LIKE '%b'",
            lambda r, c=c: _strict(lambda v: not (v.startswith("a") or v.endswith("b")))(r[c]))
        add(f"{c} LIKE ANY ('%', 'a')", lambda r, c=c: _strict(lambda v: True)(r[c]))
        add(f"{c} NOT LIKE ALL ('%', 'a')", lambda r, c=c: _strict(lambda v: False)(r[c]))
        add(f"LENGTH({c}) = 0", lambda r, c=c: _strict(lambda v: v == "")(r[c]))
        add(f"LENGTH({c}) > 0", lambda r, c=c: _strict(lambda v: v != "")(r[c]))
        add(f"LENGTH({c}) >= 0", lambda r, c=c: _strict(lambda v: True)(r[c]))
    add("LOWER(s) = 'Ab'", lambda r: _strict(lambda v: False)(r["s"]))
    add("UPPER(s) = 'AB'", lambda r: _strict(lambda v: v.upper() == "AB")(r["s"]))
    for pattern in (".*", "^a", "b$", "a", "^$", "^a.*"):
        match = _strict(lambda v, p=pattern: re.search(p.replace("$", r"\Z"), v, re.DOTALL) is not None)
        add(f"s RLIKE '{pattern}'", lambda r, m=match: m(r["s"]))
        add(f"s NOT RLIKE '{pattern}'", lambda r, m=match: _not(m(r["s"])))

    for c in ("i", "f"):
        for value in ("1", "4.5", "4.0"):
            for op, compare in _COMPARISONS.items():
                fn = _strict(lambda v, x=float(value), k=compare: k(v, x))
                add(f"{c} {op} {value}", lambda r, c=c, f=fn: f(r[c]))
        for low, high in ((1, 3), (3, 1), (1, 1)):
            between = _strict(lambda v, a=low, b=high: a <= v <= b)
            add(f"{c} BETWEEN {low} AND {high}", lambda r, c=c, f=between: f(r[c]))
            add(f"{c} NOT BETWEEN {low} AND {high}", lambda r, c=c, f=between: _not(f(r[c])))
        add(f"{c} = {c}", lambda r, c=c: _strict(lambda v: True)(r[c]))
        add(f"{c} != {c}", lambda r, c=c: _strict(lambda v: False)(r[c]))
        add(f"{c} + 0 >= 1", lambda r, c=c: _strict(lambda v: v >= 1)(r[c]))
        add(f"{c} * 0 = 0", lambda r, c=c: _strict(lambda v: True)(r[c]))
        add(f"{c} * 1 = 1", lambda r, c=c: _strict(lambda v: v == 1)(r[c]))
        add(f"{c} = 1 OR {c} = 2", lambda r, c=c: _strict(lambda v: v in (1, 2))(r[c]))
        add(f"{c} > 0 AND {c} > 1", lambda r, c=c: _strict(lambda v: v > 1)(r[c]))
        add(f"{c} > 3 AND {c} < 1", lambda r, c=c: _strict(lambda v: False)(r[c]))
        add(f"{c} < 3 OR {c} >= 1", lambda r, c=c: _strict(lambda v: True)(r[c]))
        add(f"{c} = 1 AND {c} = 2", lambda r, c=c: _strict(lambda v: False)(r[c]))
        add(f"{c} != 1 OR {c} != 2", lambda r, c=c: _strict(lambda v: True)(r[c]))
        add(f"ABS({c}) >= 0", lambda r, c=c: _strict(lambda v: True)(r[c]))
    for members in ((1,), (1, 2, 3), (1, None), (99, None)):
        sql = ", ".join(_sql_literal(m) for m in members)
        add(f"i IN ({sql})", lambda r, m=members: _in(r["i"], m))
        add(f"i NOT IN ({sql})", lambda r, m=members: _not(_in(r["i"], m)))
    add("i = f", lambda r: _strict(lambda a, b: a == b)(r["i"], r["f"]))
    add("i < f", lambda r: _strict(lambda a, b: a < b)(r["i"], r["f"]))
    add("i = CAST(NULL AS INTEGER)", lambda r: None)
    add("i IS DISTINCT FROM 1", lambda r: r["i"] != 1)
    add("i IS NOT DISTINCT FROM 1", lambda r: r["i"] == 1)
    add("NULLIF(i, 1) = 2", lambda r: None if r["i"] in (None, 1) else r["i"] == 2)
    add("COALESCE(i, 1) = 1", lambda r: r["i"] in (None, 1))

    for c in ("s", "u", "i", "f", "b"):
        add(f"{c} IS NULL", lambda r, c=c: r[c] is None)
        add(f"{c} IS NOT NULL", lambda r, c=c: r[c] is not None)
    # a bare BOOLEAN column is refused as a WHERE clause, so it is always tested
    positive = _strict(lambda v: v > 0)
    add("b != FALSE", lambda r: r["b"])
    add("b != TRUE", lambda r: _not(r["b"]))
    add("b IS TRUE", lambda r: r["b"] is True)
    add("b IS NOT FALSE", lambda r: r["b"] is not False)
    add("b != FALSE AND i > 0", lambda r: _and(r["b"], positive(r["i"])))
    add("b != FALSE OR i > 0", lambda r: _or(r["b"], positive(r["i"])))
    add("b != FALSE OR 1 = 1", lambda r: True)
    add("b != FALSE AND 1 = 0", lambda r: False)
    add("b != FALSE AND 1 = 1", lambda r: r["b"])
    add("b != FALSE OR 1 = 0", lambda r: r["b"])
    add("s LIKE '%' AND i > 0",
        lambda r: _and(None if r["s"] is None else True, _strict(lambda v: v > 0)(r["i"])))
    add("s LIKE '%' OR i > 0",
        lambda r: _or(None if r["s"] is None else True, _strict(lambda v: v > 0)(r["i"])))
    return cases


# ── DATE has no Parquet writer kind here, so it is checked over VALUES only ──


def _date_predicates():
    day = datetime.date(2024, 1, 2)
    cases = [
        (f"d {op} CAST('2024-01-02' AS DATE)",
         lambda r, k=compare: _strict(lambda v: k(v, day))(r["d"]))
        for op, compare in _COMPARISONS.items()
    ]
    for op, compare in _COMPARISONS.items():
        cases.append((
            f"DATE_TRUNC('month', d) {op} CAST('2024-01-01' AS DATE)",
            lambda r, k=compare: _strict(lambda v: k(v.replace(day=1), datetime.date(2024, 1, 1)))(r["d"]),
        ))
        cases.append((
            f"DATE_TRUNC('month', d) {op} CAST('2024-01-02' AS DATE)",
            lambda r, k=compare: _strict(lambda v: k(v.replace(day=1), day))(r["d"]),
        ))
    return cases


# ── positions ────────────────────────────────────────────────────────────────

# As a value: p's TRUE / FALSE / NULL is read straight from the SELECT list.
VALUE_POSITIONS = {
    "{p}": lambda p: p,
    "NOT ({p})": _not,
    "NOT (NOT ({p}))": lambda p: p,
    "({p}) IS NULL": lambda p: p is None,
    "({p}) IS NOT NULL": lambda p: p is not None,
    "({p}) IS TRUE": lambda p: p is True,
    "({p}) IS NOT TRUE": lambda p: p is not True,
    "({p}) IS FALSE": lambda p: p is False,
    "({p}) IS NOT FALSE": lambda p: p is not False,
    "CASE WHEN {p} THEN 1 WHEN NOT ({p}) THEN 0 ELSE -1 END": lambda p: {True: 1, False: 0, None: -1}[p],
    "CASE WHEN NOT ({p}) THEN 1 ELSE 0 END": lambda p: int(p is False),
    "IIF(NOT ({p}), 1, 0)": lambda p: int(p is False),
}

# As a filter: only TRUE keeps the row. `q` is a second predicate with its own NULLs.
_Q = ("i > 1", lambda r: _strict(lambda v: v > 1)(r["i"]))
FILTER_POSITIONS = {
    **{sql: (lambda p, q, fn=fn: fn(p))
       for sql, fn in VALUE_POSITIONS.items() if not sql.startswith(("CASE", "IIF"))},
    "NOT (({p}) IS NULL)": lambda p, q: p is not None,
    "NOT (({p}) IS TRUE)": lambda p, q: p is not True,
    "({p}) AND {q}": _and,
    "({p}) OR {q}": _or,
    "NOT (({p}) AND {q})": lambda p, q: _not(_and(p, q)),
    "NOT (({p}) OR {q})": lambda p, q: _not(_or(p, q)),
    "NOT ({p}) AND NOT ({q})": lambda p, q: _and(_not(p), _not(q)),
    "NOT ({p}) OR NOT ({q})": lambda p, q: _or(_not(p), _not(q)),
    "NOT (NOT ({p}) OR {q})": lambda p, q: _and(p, _not(q)),
    "(({p}) AND {q}) IS NULL": lambda p, q: _and(p, q) is None,
    "CASE WHEN {p} THEN FALSE ELSE TRUE END": lambda p, q: p is not True,
    "CASE WHEN NOT ({p}) THEN TRUE ELSE FALSE END": lambda p, q: p is False,
}

SOURCES = ("values", "parquet", "parquet_dict", "parquet_split")


def _fetch(sql):
    return [tuple(m[i]) for m in opteryx.session().execute_to_morsels(sql) for i in range(m.num_rows)]


def _over(source, sql):
    """`u` is NVARCHAR, which the file does not hold: over Parquet it is a CAST of `s`."""
    if source == "values":
        return sql
    literals = re.split(r"('[^']*')", sql)
    return "".join(
        part if part.startswith("'") else re.sub(r"\bu\b", "CAST(s AS NVARCHAR)", part)
        for part in literals
    )


def _wrong_positions(sources, source, predicate, truth):
    """{position: (expected, got)} for every position whose answer is not the oracle's."""
    relation = sources[source]
    truths = [truth(row) for row in ROWS]
    others = [_Q[1](row) for row in ROWS]
    p = _over(source, predicate)
    wrong = {}

    def check(position, sql, expected):
        try:
            got = sorted(_fetch(sql), key=repr)
        except Exception as error:  # reported with every other position, then failed
            got = f"{type(error).__name__}: {error}"
        if got != sorted(expected, key=repr):
            wrong[position] = (expected, got)

    for shape, fn in FILTER_POSITIONS.items():
        condition = shape.format(p=p, q=_Q[0])
        kept = [fn(t, q) is True for t, q in zip(truths, others)]
        rows = [(row["n"],) for row, keep in zip(ROWS, kept) if keep]
        check(f"WHERE {shape}", f"SELECT n FROM {relation} WHERE {condition}", rows)
        if source != "values":
            continue  # only WHERE reaches a file scan; the rest runs above it
        check(f"HAVING {shape}",
              f"SELECT n FROM {relation} GROUP BY n, s, u, i, f, b, d HAVING {condition}", rows)
        check(f"SELECT p WHERE {shape}", f"SELECT n, {p} AS v FROM {relation} WHERE {condition}",
              [(row["n"], t) for row, t, keep in zip(ROWS, truths, kept) if keep])

    if source == "values":
        for shape, fn in VALUE_POSITIONS.items():
            value = shape.format(p=p)
            values = [fn(t) for t in truths]
            check(f"SELECT {shape}", f"SELECT n, {value} AS v FROM {relation}",
                  [(row["n"], v) for row, v in zip(ROWS, values)])
        check("GROUP BY p", f"SELECT {p} AS v, COUNT(*) AS c FROM {relation} GROUP BY {p}",
              [(v, truths.count(v)) for v in (True, False, None) if v in truths])
        check("COUNT(* WHERE NOT p)", f"SELECT COUNT(* WHERE NOT ({p})) AS c FROM {relation}",
              [(truths.count(False),)])
    return wrong


def _report(predicate, wrong):
    return f"{predicate}: {len(wrong)} positions wrong\n" + "\n".join(
        f"  {position}\n    expected {expected}\n    got      {got}"
        for position, (expected, got) in wrong.items()
    )


PREDICATES = _predicates()
_DATE_IDS = [sql for sql, _ in _date_predicates()]


@pytest.mark.parametrize("source", SOURCES)
@pytest.mark.parametrize("predicate, truth", PREDICATES, ids=[sql for sql, _ in PREDICATES])
def test_predicate_is_three_valued_everywhere(sources, source, predicate, truth):
    wrong = _wrong_positions(sources, source, predicate, truth)
    assert not wrong, _report(predicate, wrong)


@pytest.mark.parametrize("predicate, truth", _date_predicates(), ids=_DATE_IDS)
def test_date_predicate_is_three_valued_everywhere(sources, predicate, truth):
    wrong = _wrong_positions(sources, "values", predicate, truth)
    assert not wrong, _report(predicate, wrong)


@pytest.mark.parametrize("op", ["LIKE", "NOT LIKE", "ILIKE", "NOT ILIKE"])
@pytest.mark.parametrize("pattern", _PATTERNS)
def test_join_condition_is_three_valued(sources, pattern, op):
    """An INNER JOIN's ON conjuncts become Filter conditions, so they are rewritten as one."""
    left = sources["values"]
    right = f"(SELECT n AS m FROM {left}) AS r"
    for negated in (False, True):
        predicate = f"NOT (s {op} '{pattern}')" if negated else f"s {op} '{pattern}'"
        wants_match = ("NOT" in op) == negated
        flags = re.IGNORECASE if "ILIKE" in op else 0
        expected = [
            (row["n"],) for row in ROWS
            if row["s"] is not None and _like(row["s"], pattern, flags) == wants_match
        ]
        got = _fetch(f"SELECT n FROM {left} INNER JOIN {right} ON n = m AND {predicate}")
        assert sorted(got) == expected, predicate


# The subquery's rows decide UNKNOWN: a NULL among them, and no match, is NULL.
_SUBQUERIES = {
    "no NULL": ("r.i > 1", [2, 3, 4, 5]),
    "a NULL": ("r.i > 1 OR r.i IS NULL", [2, 3, 4, 5, None]),
    "empty": ("r.i > 100", []),
}


@pytest.mark.parametrize("source", ["values", "parquet"])
@pytest.mark.parametrize("contents", _SUBQUERIES)
@pytest.mark.parametrize("kind", ["IN", "EXISTS"])
def test_subquery_predicate_is_three_valued(sources, source, contents, kind):
    """`q` filters the IN's own key, so it must not be copied onto the subquery: that drops
    the NULL which makes `NOT (i IN (...))` UNKNOWN."""
    outer = sources[source]
    inner = outer[: -len("t")] + "r"
    where, members = _SUBQUERIES[contents]
    if kind == "IN":
        p = f"t.i IN (SELECT r.i FROM {inner} WHERE {where})"
        truths = [_in(row["i"], members) for row in ROWS]
    else:
        p = f"EXISTS (SELECT 1 FROM {inner} WHERE r.i = t.i AND ({where}))"
        truths = [_in(row["i"], members) is True for row in ROWS]

    wrong = {}
    for q, other in (("t.i > 1", _Q[1]), ("t.i <= 1", lambda r: _not(_Q[1](r)))):
        for shape, fn in FILTER_POSITIONS.items():
            expected = [(row["n"],) for row, t in zip(ROWS, truths) if fn(t, other(row)) is True]
            got = sorted(_fetch(f"SELECT t.n FROM {outer} WHERE {shape.format(p=p, q=q)}"))
            if got != expected:
                wrong[f"WHERE {shape} with q = {q}"] = (expected, got)
        expected = [(row["n"], t) for row, t in zip(ROWS, truths) if other(row) is True]
        got = sorted(_fetch(
            f"SELECT n, v FROM (SELECT t.n, t.i, {p} AS v FROM {outer}) AS t WHERE {q}"
        ))
        if got != expected:
            wrong[f"SELECT p, filtered above by {q}"] = (expected, got)
    assert not wrong, _report(f"{kind} over {contents}", wrong)


_BOOLEAN_TESTS = {
    "b = TRUE": lambda b: b,
    "TRUE = b": lambda b: b,
    "b != FALSE": lambda b: b,
    "b = FALSE": _not,
    "b != TRUE": _not,
}


@pytest.mark.parametrize("source", ["values", "parquet"])
@pytest.mark.parametrize("test", _BOOLEAN_TESTS)
@pytest.mark.parametrize("column", ["CAST(b AS BOOLEAN)", "(b)", "i > 1"])
def test_projected_boolean_filters(sources, source, test, column):
    """`alias = TRUE` is rewritten to the expression behind the alias. When that is a plain
    column the filter's root is a bare BOOLEAN column, which was refused."""
    value = (lambda row: _Q[1](row)) if column == "i > 1" else (lambda row: row["b"])
    relation = f"(SELECT {column} AS b, n FROM {sources[source]}) AS w"
    truths = [_BOOLEAN_TESTS[test](value(row)) for row in ROWS]
    for shape, want in ((test, True), (f"NOT ({test})", False), (f"NOT (NOT ({test}))", True)):
        expected = [(row["n"],) for row, t in zip(ROWS, truths) if t is want]
        assert sorted(_fetch(f"SELECT n FROM {relation} WHERE {shape}")) == expected, shape


# Keys the optimizer replaces with another expression: the key must stay the output column.
_FOLDED_KEYS = {
    "i = 1 OR i = 2": lambda i: None if i is None else i in (1, 2),
    "(i = 1 OR i = 2)": lambda i: None if i is None else i in (1, 2),
    "i = 1 OR i IN (2, 3)": lambda i: None if i is None else i in (1, 2, 3),
    "i > 1 AND 1 = 1": lambda i: None if i is None else i > 1,
    "i IS NOT DISTINCT FROM 1": lambda i: i == 1,
    "i IS DISTINCT FROM 1": lambda i: i != 1,
    "i + 0": lambda i: i,
    "(i)": lambda i: i,
    "((i))": lambda i: i,
}


@pytest.mark.parametrize("source", ["values", "parquet"])
@pytest.mark.parametrize("key", _FOLDED_KEYS)
def test_group_by_a_rewritten_key(sources, source, key):
    groups = [_FOLDED_KEYS[key](row["i"]) for row in ROWS]
    expected = sorted(((k, groups.count(k)) for k in set(groups)), key=repr)
    relation = sources[source]
    for sql in (
        f"SELECT {key} AS v, COUNT(*) AS c FROM {relation} GROUP BY {key}",
        f"SELECT {key} AS v, COUNT(*) AS c FROM {relation} GROUP BY 1",
        f"SELECT {key} AS v, COUNT(*) AS c FROM {relation} GROUP BY {key} HAVING COUNT(*) > 0",
        f"SELECT {key} AS v, COUNT(*) AS c FROM {relation} GROUP BY {key} ORDER BY {key}",
        f"SELECT v, c FROM (SELECT {key} AS v, COUNT(*) AS c FROM {relation} GROUP BY {key}) AS g",
    ):
        assert sorted(_fetch(sql), key=repr) == expected, sql


if __name__ == "__main__":  # pragma: no cover
    pytest.main([__file__, "-q"])
