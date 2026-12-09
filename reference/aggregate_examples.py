"""Worked examples for the aggregates reference page.

The aggregate counterpart of `reference/function_examples.py`, with the same
contract: `aggregate_catalog.py` attaches them to each entry of
`aggregates.json` as `examples`, the docs site renders them under the aggregate
on `/reference/sql/aggregates`, and `test_aggregate_catalog_examples_run` in
tests/unit/test_documentation.py executes every one and asserts the engine
still answers exactly `result` (rendered by `format_example_rows`: one string
per row, columns joined by ` | `).

Aggregate-specific rules on top of the ones in function_examples.py:

* A GROUP BY example needs an ORDER BY. Group output order is not defined, and
  a page whose rows come back in a different order is a failing test.
* ANY_VALUE picks an arbitrary member of the group, so its example uses groups
  of one, where there is only one answer to give.
* `$planets.gravity` is DECIMAL(3, 1), which MEDIAN, the STDDEV/VAR family and
  CORR refuse; cast it with `CAST(gravity AS FLOAT)`.
"""

from __future__ import annotations

from opteryx.expression.operator_catalog import ExampleDefinition as Example

AGGREGATE_EXAMPLES: dict[str, tuple[Example, ...]] = {
    "ANY_VALUE": (
        # Requires a GROUP BY; each group here has one member, so the answer is fixed.
        Example(
            sql=(
                "SELECT number_of_moons, ANY_VALUE(name)\n"
                "FROM $planets\n"
                "WHERE number_of_moons > 0\n"
                "GROUP BY number_of_moons\n"
                "ORDER BY number_of_moons\n"
                "LIMIT 3;"
            ),
            result=("1 | Earth", "2 | Mars", "5 | Pluto"),
        ),
    ),
    "APPROX_COUNT_DISTINCT": (
        Example(sql="SELECT APPROX_COUNT_DISTINCT(name) FROM $planets;", result=("9",)),
    ),
    "APPROX_PERCENTILE": (
        Example(sql="SELECT APPROX_PERCENTILE(number_of_moons, 0.5) FROM $planets;", result=("5.0",)),
    ),
    "ARRAY_AGG": (
        Example(
            sql=(
                "SELECT number_of_moons > 10 AS many_moons, ARRAY_AGG(name ORDER BY name)\n"
                "FROM $planets\n"
                "GROUP BY number_of_moons > 10\n"
                "ORDER BY many_moons;"
            ),
            result=(
                "false | ['Earth', 'Mars', 'Mercury', 'Pluto', 'Venus']",
                "true | ['Jupiter', 'Neptune', 'Saturn', 'Uranus']",
            ),
        ),
        Example(
            sql=(
                "SELECT id > 4 AS outer_planet, ARRAY_AGG(name ORDER BY name LIMIT 3)\n"
                "FROM $planets\n"
                "GROUP BY id > 4\n"
                "ORDER BY outer_planet;"
            ),
            result=(
                "false | ['Earth', 'Mars', 'Mercury']",
                "true | ['Jupiter', 'Neptune', 'Pluto']",
            ),
        ),
    ),
    "AVG": (
        # NULLs are left out of both the sum and the count.
        Example(
            sql=(
                "SELECT AVG(number_of_moons), AVG(NULLIF(number_of_moons, 0))\n"
                "FROM $planets;"
            ),
            result=("23.333333333333332 | 30.0",),
        ),
    ),
    "CIDR_AGG": (
        # 10.0.0.1 to 10.0.0.9 is covered by four aligned blocks.
        Example(
            sql=(
                "SELECT CIDR_AGG(CAST(ip AS IPV4))\n"
                "FROM (SELECT '10.0.0.' || CAST(id AS VARCHAR) AS ip FROM $planets) AS s;"
            ),
            result=("['10.0.0.1/32', '10.0.0.2/31', '10.0.0.4/30', '10.0.0.8/31']",),
        ),
        Example(
            sql=(
                "SELECT CIDR_AGG(CAST(ip AS IPV4))\n"
                "FROM (\n"
                "    SELECT '10.0.0.' || CAST(id - 1 AS VARCHAR) AS ip\n"
                "    FROM $planets\n"
                "    WHERE id <= 8\n"
                ") AS s;"
            ),
            result=("['10.0.0.0/29']",),
        ),
    ),
    "CORR": (
        Example(
            sql="SELECT ROUND(CORR(diameter, density), 3) FROM $planets;",
            result=("-0.716",),
        ),
    ),
    "COUNT": (
        # COUNT(*) counts rows; COUNT(expr) skips NULLs.
        Example(
            sql=(
                "SELECT\n"
                "    COUNT(*) AS planets,\n"
                "    COUNT(NULLIF(number_of_moons, 0)) AS with_moons\n"
                "FROM $planets;"
            ),
            result=("9 | 7",),
        ),
        Example(sql="SELECT COUNT(*) FROM $planets WHERE id > 100;", result=("0",)),
    ),
    "COUNT_DISTINCT": (
        # Mercury and Venus share 0 moons.
        Example(sql="SELECT COUNT_DISTINCT(number_of_moons) FROM $planets;", result=("8",)),
    ),
    "MAX": (
        Example(sql="SELECT MAX(gravity), MAX(name) FROM $planets;", result=("23.1 | Venus",)),
        # No rows gives NULL, not 0.
        Example(sql="SELECT MAX(number_of_moons) FROM $planets WHERE id > 100;", result=("NULL",)),
    ),
    "MEDIAN": (
        Example(sql="SELECT MEDIAN(number_of_moons) FROM $planets;", result=("5.0",)),
        # An even count interpolates between the middle two: 0, 0, 1, 2.
        Example(sql="SELECT MEDIAN(number_of_moons) FROM $planets WHERE id <= 4;", result=("0.5",)),
    ),
    "MIN": (
        Example(sql="SELECT MIN(gravity), MIN(name) FROM $planets;", result=("0.7 | Earth",)),
    ),
    "PERCENTILE_CONT": (
        Example(
            sql=(
                "SELECT PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY number_of_moons)\n"
                "FROM $planets;"
            ),
            result=("1.0",),
        ),
    ),
    "STDDEV": (
        # The POPULATION standard deviation - where PostgreSQL's STDDEV is the sample one.
        Example(
            sql="SELECT ROUND(STDDEV(CAST(gravity AS FLOAT)), 3) FROM $planets;",
            result=("6.037",),
        ),
    ),
    "STDDEV_POP": (
        Example(
            sql="SELECT ROUND(STDDEV_POP(CAST(gravity AS FLOAT)), 3) FROM $planets;",
            result=("6.037",),
        ),
    ),
    "STDDEV_SAMP": (
        Example(
            sql="SELECT ROUND(STDDEV_SAMP(CAST(gravity AS FLOAT)), 3) FROM $planets;",
            result=("6.403",),
        ),
        # One value has no sample deviation.
        Example(sql="SELECT STDDEV_SAMP(number_of_moons) FROM $planets WHERE id = 3;", result=("NULL",)),
    ),
    "SUM": (
        Example(
            sql=(
                "SELECT\n"
                "    number_of_moons > 10 AS many_moons,\n"
                "    COUNT(*),\n"
                "    SUM(number_of_moons)\n"
                "FROM $planets\n"
                "GROUP BY number_of_moons > 10\n"
                "ORDER BY many_moons;"
            ),
            result=("false | 5 | 8", "true | 4 | 202"),
        ),
        # No rows gives NULL, not 0.
        Example(sql="SELECT SUM(number_of_moons) FROM $planets WHERE id > 100;", result=("NULL",)),
    ),
    "VAR_POP": (
        Example(sql="SELECT ROUND(VAR_POP(number_of_moons), 2) FROM $planets;", result=("1002.22",)),
    ),
    "VAR_SAMP": (
        Example(sql="SELECT ROUND(VAR_SAMP(number_of_moons), 2) FROM $planets;", result=("1127.5",)),
    ),
}


def aggregate_examples_for(name: str) -> list[dict]:
    """The `examples` list exported for aggregate *name* - empty if it has none."""
    return [
        {"sql": example.sql, "result": list(example.result)}
        for example in AGGREGATE_EXAMPLES.get(name, ())
    ]


def check_aggregate_example_names(exported_names) -> None:
    """Fail the export if an example is keyed by a name the catalog does not publish."""
    unknown = sorted(set(AGGREGATE_EXAMPLES) - set(exported_names))
    if unknown:
        raise ValueError(
            f"reference/aggregate_examples.py has examples for unknown aggregates: {unknown}"
        )
