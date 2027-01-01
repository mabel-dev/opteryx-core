"""
Run queries written by `llm_fuzz_generate.py` on Opteryx, DuckDB and DataFusion.

    python tests/fuzzing/llm_fuzz_replay.py cases.jsonl results.jsonl

Each result line is the case plus its `kind`:

  agree            all three answered alike
  split            Opteryx matches exactly one reference: the references disagree
  opteryx_alone    the references agree with each other and not with Opteryx
  opteryx_refused  Opteryx raised and a reference answered (split if it matches DataFusion only)
  all_differ       three different answers; check the query first
  all_refused      nobody ran it
  crash            Opteryx raised outside its rejection types, or the process died
  no_sql           the model returned no query

Rows are compared as multisets: row order under ORDER BY is not checked.
"""

import json
import multiprocessing
import os
import re
import sys
import tempfile
from collections import Counter

sys.path.insert(1, os.path.abspath(os.path.join(os.path.dirname(__file__), "../..")))

TABLES = ("t0", "t1", "t2")
TIMEOUT_SECONDS = 30

# Opteryx only casts to INT64/FLOAT64 and DataFusion only to BIGINT/DOUBLE, so the
# type name is translated per engine, as reference_grammar renders it per dialect.
# shortcut: also rewrites the words inside a string literal; parse if that ever shows up.
_TO_OPTERYX = {"BIGINT": "INT64", "DOUBLE": "FLOAT64"}
_TO_REFERENCE = {"INT64": "BIGINT", "FLOAT64": "DOUBLE"}


def translate(sql: str, names: dict) -> str:
    pattern = rf"\bAS\s+({'|'.join(names)})\b(?=\s*\))"
    return re.sub(pattern, lambda m: f"AS {names[m.group(1).upper()]}", sql, flags=re.IGNORECASE)


def kind_of(ours, duck, other) -> str:
    """Each argument is an engine's sorted canonical rows, or None if it refused."""
    from tests.fuzzing.reference_oracle import classify

    if ours is None and duck is None and other is None:
        return "all_refused"
    matches_duck = ours == duck
    # a DataFusion refusal is not support for an Opteryx refusal that DuckDB answered
    matches_other = ours == other and (ours is not None or matches_duck)
    kind = classify(matches_duck, matches_other, duck == other)
    if ours is None and kind != "split":
        return "opteryx_refused"
    return kind


def write_tables(directory: str) -> None:
    """Three small tables with NULLs and edge values; the same on every run."""
    import datetime
    import decimal
    import random

    import pyarrow  # test-only writer, as in reference_grammar
    import pyarrow.parquet

    rng = random.Random(7)

    def pick(pool):
        return None if rng.random() < 0.12 else rng.choice(pool)

    ids = list(range(1, 13))
    keys = [0, 1, 2, 3, 5, -1]
    strings = ["", "a", "A", "b", "abc", "Abc", "a b", "_a", "é", "z", "a%"]
    dates = [datetime.date(*d) for d in ((1969, 12, 31), (1970, 1, 1), (2000, 2, 29), (2020, 1, 1), (2020, 12, 31), (1900, 1, 1))]
    stamps = [
        datetime.datetime(1969, 12, 31, 23, 59, 59, 999999),
        datetime.datetime(1970, 1, 1),
        datetime.datetime(2000, 2, 29, 12, 0, 0, 1),
        datetime.datetime(2020, 1, 1, 1, 2, 3, 456789),
    ]
    floats = [0.0, -0.0, 0.5, 1.0, -1.5, 2.5, 3.0, 0.125, 64.0, -64.0, 1e9]
    amounts = [decimal.Decimal(v) for v in ("0", "1.250", "-2.500", "0.001", "3", "999999.999", "-0.500")]
    weights = [0, 1, -1, 7, 10, 100, 2**31, 2**53 + 1]
    pa = pyarrow
    int64, text = pa.int64(), pa.string()
    tables = {
        "t0": (40, [("id", int64, ids), ("k", int64, keys), ("v", pa.float64(), floats), ("s", text, strings), ("d", pa.date32(), dates), ("flag", pa.bool_(), [True, False])]),
        "t1": (25, [("id", int64, ids), ("k", int64, keys), ("amt", pa.decimal128(12, 3), amounts), ("s", text, strings), ("ts", pa.timestamp("us"), stamps)]),
        "t2": (8, [("k", int64, keys), ("name", text, strings), ("w", int64, weights)]),
    }
    for name, (rows, columns) in tables.items():
        os.makedirs(os.path.join(directory, name))
        data = pa.table({c: pa.array([pick(pool) for _ in range(rows)], t) for c, t, pool in columns})
        pyarrow.parquet.write_table(data, os.path.join(directory, name, f"{name}.parquet"))


def worker(pipe, directory: str) -> None:
    import duckdb

    from tests.fuzzing.reference_oracle import canonical
    from tests.fuzzing.reference_oracle import run_datafusion
    from tests.fuzzing.reference_oracle import run_opteryx

    os.chdir(directory)  # Opteryx resolves `FROM t0` to the directory t0/
    database = duckdb.connect()
    for name in TABLES:
        database.execute(f"CREATE VIEW {name} AS SELECT * FROM read_parquet('{name}/{name}.parquet')")
    paths = [(name, f"{name}/{name}.parquet") for name in TABLES]

    def rows(result):
        return sorted("(" + ", ".join(canonical(v, 10) for v in row) + ")" for row in result)

    while (message := pipe.recv()) is not None:
        sql = message.strip().rstrip(";")
        out = {}
        answers = {"opteryx": None, "duckdb": None, "datafusion": None}
        try:
            answers["duckdb"] = rows(database.sql(translate(sql, _TO_REFERENCE)).fetchall())
        except duckdb.Error as error:
            out["duckdb_error"] = f"{type(error).__name__}: {error}"[:400]
        other = run_datafusion(translate(sql, _TO_REFERENCE), paths)
        if other.error is None:
            answers["datafusion"] = rows(other.rows)
        else:
            out["datafusion_error"] = f"{type(other.error).__name__}: {other.error}"[:400]
        try:
            ours = run_opteryx(translate(sql, _TO_OPTERYX))
            if ours.error is None:
                answers["opteryx"] = rows(ours.rows)
            else:
                out["opteryx_error"] = f"{type(ours.error).__name__}: {ours.error}"[:400]
            out["kind"] = kind_of(answers["opteryx"], answers["duckdb"], answers["datafusion"])
        except Exception as error:  # outside the rejection types: a finding
            out["opteryx_error"] = f"{type(error).__name__}: {error}"[:400]
            out["kind"] = "crash"
        out.update({engine: answer for engine, answer in answers.items() if answer is not None})
        pipe.send(out)


def main() -> None:
    cases_path, results_path = sys.argv[1], sys.argv[2]
    with open(cases_path) as source:
        cases = [json.loads(line) for line in source]
    counts, ran_everywhere = Counter(), 0
    context = multiprocessing.get_context("spawn")  # a crash or hang costs one case
    with tempfile.TemporaryDirectory(prefix="opteryx_llm_") as directory, open(results_path, "w") as results:
        write_tables(directory)
        process = None
        for case in cases:
            result = {"kind": "no_sql"}
            if case["sql"]:
                if process is None:
                    pipe, child = context.Pipe()
                    process = context.Process(target=worker, args=(child, directory), daemon=True)
                    process.start()
                    child.close()
                pipe.send(case["sql"])
                try:
                    if not pipe.poll(TIMEOUT_SECONDS):
                        raise EOFError("timeout")
                    result = pipe.recv()
                except (EOFError, ConnectionResetError) as error:
                    process.join(2)
                    result = {"kind": "crash", "died": f"{error!r} exitcode={process.exitcode}"}
                    process.kill()
                    process = None
            counts[result["kind"]] += 1
            ran_everywhere += all(engine in result for engine in ("opteryx", "duckdb", "datafusion"))
            results.write(json.dumps({**case, **result}) + "\n")
            results.flush()
        if process is not None:
            pipe.send(None)
            process.join()
    for kind, count in counts.most_common():
        print(f"{count:5d}  {kind}")
    print(f"ran on all three: {ran_everywhere}/{len(cases)}")


if __name__ == "__main__":
    main()
