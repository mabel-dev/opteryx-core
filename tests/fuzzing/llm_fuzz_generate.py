"""
Ask a local LLM for SQL test queries, one request per case, and append them to a file.

Generation only: `llm_fuzz_replay.py` runs the file on Opteryx, DuckDB and DataFusion,
so a batch can be checked again, anywhere, without the model. Standard library only.

    LLM_URL=http://host:port LLM_KEY=... python tests/fuzzing/llm_fuzz_generate.py cases.jsonl [count]

LLM_URL is an OpenAI-compatible server (llama-server). Requests go one at a time, so
other users of the model are served between cases.
"""

import json
import os
import sys
import time
import urllib.request

# The tables `llm_fuzz_replay.py` writes; keep the two in step.
SHAPES = {
    "window": "window functions (OVER with PARTITION BY / ORDER BY / frames)",
    "cte": "one or more CTEs (WITH), possibly referenced more than once",
    "exists": "a correlated subquery using EXISTS or NOT EXISTS",
    "subquery": "IN / NOT IN (subquery) or a scalar subquery",
    "setop": "UNION, UNION ALL, INTERSECT or EXCEPT",
    "having": "GROUP BY an expression, with HAVING",
    "joins": "a join of all three tables, using a RIGHT or FULL join somewhere",
    "strings": "string functions (REPLACE, TRIM, CONCAT), concatenation and LIKE / ILIKE",
    "temporal": "date and timestamp functions, extraction, truncation or comparison",
    "aggregates": "less common aggregates: COUNT(DISTINCT), MEDIAN, CASE inside aggregates",
}

# Each request also has to use two of these, so one shape does not settle into one query.
FEATURES = (
    "ORDER BY over enough columns to leave no ties, with LIMIT and OFFSET",
    "GROUP BY ROLLUP",
    "DISTINCT inside a CTE that is read more than once",
    "a NULL literal in one UNION leg where another leg has a DECIMAL",
    "a window function over a GROUP BY result",
    "arithmetic on DECIMAL columns, including division",
    "a LEFT JOIN with an aggregate over an expression from the other side",
    "COALESCE or NULLIF over columns from two tables",
    "a negative number multiplied into an aggregate argument",
    "CAST to VARCHAR of a very small or very large number",
    "a CASE with no ELSE",
    "BETWEEN with bounds that can be NULL",
    "an empty result feeding an aggregate",
    "a derived table nested inside another derived table",
)

SYSTEM = """You write SQL test queries that look for bugs in a SQL engine by comparing its answers with other engines.
Tables (all columns nullable):
t0(id BIGINT, k BIGINT, v DOUBLE, s VARCHAR, d DATE, flag BOOLEAN)  -- 40 rows
t1(id BIGINT, k BIGINT, amt DECIMAL(12,3), s VARCHAR, ts TIMESTAMP)  -- 25 rows
t2(k BIGINT, name VARCHAR, w BIGINT)  -- 8 rows
id is 1..12 with repeats; k is in -1,0,1,2,3,5; s and name are short strings such as '', 'a', 'A', 'abc', 'a b', 'é', 'a%'.
Rules:
- Exactly one SELECT statement (WITH allowed), in standard SQL.
- The result must be deterministic: no random(), now() or current_date; no LIMIT unless ORDER BY makes a total order; every ORDER BY inside OVER (...) must end with enough columns that no two rows tie.
- Aim at edge cases: NULLs, empty groups, duplicates, empty inputs, mixed numeric types.
The engine under test does not support these, so do not write them:
- STDDEV (it means something different here).
- LENGTH, CHAR_LENGTH, UPPER or SUBSTRING on s or name (this engine counts bytes there).
- CAST of a DECIMAL or DOUBLE to an integer, and subtraction of dates or timestamps.
- VARIANCE, or YEAR()/MONTH()/DAY() (use EXTRACT).
- FILTER (WHERE ...): put a CASE inside the aggregate.
- A default argument to LAG or LEAD.
- NULLS FIRST or NULLS LAST inside OVER (...).
- A window function over joined tables: join in a subquery first.
- A correlated scalar subquery in the SELECT list.
- LEFT, RIGHT or FULL JOIN whose ON condition is not an equality.
- TIMESTAMP '...' literals: use CAST.
- Window frames on FIRST_VALUE or LAST_VALUE; RANGE frames with a numeric offset.
- Comparing a DECIMAL column with a non-integer literal without CAST.
In "assessment" say briefly which edge case you are targeting, then give the query in "sql"."""

# "assessment" comes first: without a free-text field ahead of it, Qwen4 replied empty.
SCHEMA = {
    "type": "object",
    "properties": {"assessment": {"type": "string"}, "sql": {"type": "string"}},
    "required": ["assessment", "sql"],
}


def features_for(i: int) -> list:
    """Two different features for request `i`; every one comes round before any repeats."""
    half = len(FEATURES) // 2
    return [FEATURES[i % half], FEATURES[half + (i + i // half) % half]]


def ask(url: str, key: str, model: str, shape: str, features: list, seed: int) -> dict:
    body = {
        "model": model,
        "temperature": 0.8,
        "seed": seed,
        "max_tokens": 900,
        "messages": [
            {"role": "system", "content": SYSTEM},
            {
                "role": "user",
                "content": f"Write a query using {SHAPES[shape]}. It must also use: {features[0]}; and {features[1]}.",
            },
        ],
        "response_format": {"type": "json_schema", "json_schema": {"name": "case", "strict": True, "schema": SCHEMA}},
    }
    request = urllib.request.Request(
        f"{url}/v1/chat/completions",
        json.dumps(body).encode(),
        {"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
    )
    start = time.time()
    with urllib.request.urlopen(request, timeout=600) as response:
        reply = json.load(response)
    case = {
        "model": model,
        "shape": shape,
        "features": features,
        "seed": seed,
        "seconds": round(time.time() - start, 2),
        "raw": reply["choices"][0]["message"]["content"],
        "sql": None,
    }
    # A reply cut off at max_tokens is not JSON; it is counted as "no_sql", not dropped.
    if reply["choices"][0]["finish_reason"] == "stop":
        case["sql"] = json.loads(case["raw"])["sql"]
    return case


def main() -> None:
    path = sys.argv[1]
    count = int(sys.argv[2]) if len(sys.argv) > 2 else 100
    url, key = os.environ["LLM_URL"], os.environ["LLM_KEY"]
    model = os.environ.get("LLM_MODEL", "qwen4-35b-a3b")
    first_seed = int(time.time())
    with open(path, "a") as out:
        for i in range(count):
            shape = list(SHAPES)[i % len(SHAPES)]
            out.write(json.dumps(ask(url, key, model, shape, features_for(i), first_seed + i)) + "\n")
            out.flush()
            if i % 10 == 9:
                print(f"{i + 1}/{count}", flush=True)


if __name__ == "__main__":
    main()
