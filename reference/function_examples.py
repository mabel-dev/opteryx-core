"""Worked examples for the SQL function reference pages.

WHAT THIS IS
------------
The `## Examples` section of each page under docs.opteryx
`/reference/sql/functions/`. `reference/signatures.py` attaches them to each entry
of `function_signatures.json` as `examples`, the docs site copies that file into
`definitions/functions.json`, and its generator renders the SQL and the answer.

Every example here is EXECUTED by `test_function_catalog_examples_run` in
tests/unit/test_documentation.py, which asserts the engine still answers exactly
`result`. So a page cannot show an answer the engine does not give. Write the SQL,
run it, and paste what the engine said: `format_example_rows` in that test file
is the only renderer (one string per row, columns joined by ` | `).

They live here rather than on the registrars' `FunctionDefinition` for the same
reason the precedence table does: they are documentation, not something the
engine consults, and keeping them in plain Python means adding one does not need
a rebuild of the compiled function catalog.

HOW TO WRITE ONE
----------------
* Use `$planets` or literals. It is the one sample dataset every install has, so
  the query a reader copies is the query the test runs.
* Keep results to a handful of rows (`WHERE id <= 3`, `LIMIT`); the test fails a
  long result rather than truncating it, because a truncated result on the page is
  a wrong result.
* Show the behaviour a reader is most likely to trip on - NULL handling, type
  coercion - not just the happy path. CONCAT_WS is the model: its examples show a
  NULL value being skipped along with its separator.
* Key by the function's PUBLIC name as it appears in `function_signatures.json`.
  An unknown name fails the export, so a rename cannot orphan an example.
"""

from __future__ import annotations

from opteryx.expression.operator_catalog import ExampleDefinition as Example

FUNCTION_EXAMPLES: dict[str, tuple[Example, ...]] = {
    "CONCAT": (
        Example(
            sql=(
                "SELECT CONCAT(name, ' has ', CAST(number_of_moons AS VARCHAR), ' moons')\n"
                "FROM $planets\n"
                "WHERE id <= 3;"
            ),
            result=("Mercury has 0 moons", "Venus has 0 moons", "Earth has 1 moons"),
        ),
        # NULL arguments are skipped - where `'Opteryx' || NULL` is NULL.
        Example(sql="SELECT CONCAT('Opteryx', NULL, ' SQL');", result=("Opteryx SQL",)),
    ),
    "CONCAT_WS": (
        Example(
            sql="SELECT CONCAT_WS('-', '2026', '12', '08');",
            result=("2026-12-08",),
        ),
        Example(
            sql=(
                "SELECT CONCAT_WS(', ', name, CAST(number_of_moons AS VARCHAR))\n"
                "FROM $planets\n"
                "WHERE id <= 3;"
            ),
            result=("Mercury, 0", "Venus, 0", "Earth, 1"),
        ),
        # NULL values are skipped together with their separator - the reason to
        # reach for CONCAT_WS over `||`.
        Example(sql="SELECT CONCAT_WS('-', 'a', NULL, 'c');", result=("a-c",)),
        # An array is joined the same way - with ARRAY_AGG, one string per group.
        Example(sql="SELECT CONCAT_WS('/', SPLIT('a.b.c', '.'));", result=("a/b/c",)),
        Example(
            sql=(
                "SELECT\n"
                "    name,\n"
                "    CONCAT_WS(\n"
                "        ' / ',\n"
                "        name,\n"
                "        CASE WHEN number_of_moons > 0 THEN 'has moons' END\n"
                "    )\n"
                "FROM $planets\n"
                "WHERE id IN (2, 3);"
            ),
            result=("Venus | Venus", "Earth | Earth / has moons"),
        ),
    ),
    "INITCAP": (
        Example(sql="SELECT INITCAP('the quick brown fox');", result=("The Quick Brown Fox",)),
    ),
    "LEFT": (
        Example(
            sql="SELECT LEFT(name, 3) FROM $planets WHERE id <= 3;",
            result=("Mer", "Ven", "Ear"),
        ),
    ),
    "LENGTH": (
        Example(
            sql="SELECT name, LENGTH(name) FROM $planets WHERE id <= 3;",
            result=("Mercury | 7", "Venus | 5", "Earth | 5"),
        ),
        # Characters on NVARCHAR; VARCHAR is ASCII bytes, so non-ASCII text needs NVARCHAR.
        Example(sql="SELECT LENGTH(CAST('Zürich' AS NVARCHAR));", result=("6",)),
    ),
    "LEVENSHTEIN": (
        Example(sql="SELECT LEVENSHTEIN('Mars', 'Mercury');", result=("5",)),
        # Fuzzy matching a misspelt name.
        Example(
            sql="SELECT name FROM $planets WHERE LEVENSHTEIN(name, 'Satrun') <= 2;",
            result=("Saturn",),
        ),
    ),
    "LOWER": (
        Example(
            sql="SELECT LOWER(name) FROM $planets WHERE id <= 3;",
            result=("mercury", "venus", "earth"),
        ),
    ),
    "LPAD": (
        Example(
            sql="SELECT LPAD(CAST(id AS VARCHAR), 3, '0') FROM $planets WHERE id <= 3;",
            result=("001", "002", "003"),
        ),
    ),
    "LTRIM": (
        Example(sql="SELECT '[' || LTRIM('   Earth   ') || ']';", result=("[Earth   ]",)),
    ),
    "OCTET_LENGTH": (
        # Bytes, not characters: `ü` is two bytes in UTF-8.
        Example(sql="SELECT OCTET_LENGTH('Zürich');", result=("7",)),
    ),
    "POSITION": (
        # 1-based; 0 when the substring is not found.
        Example(
            sql="SELECT name, POSITION('r' IN name) FROM $planets WHERE id <= 4;",
            result=("Mercury | 3", "Venus | 0", "Earth | 3", "Mars | 3"),
        ),
    ),
    "REGEXP_REPLACE": (
        Example(
            sql="SELECT REGEXP_REPLACE(name, '[aeiou]', '_') FROM $planets WHERE id <= 3;",
            result=("M_rc_ry", "V_n_s", "E_rth"),
        ),
        Example(
            sql=(
                "SELECT REGEXP_REPLACE(name, '^(.)(.*)$', '\\2\\1')\n"
                "FROM $planets\n"
                "WHERE id <= 3;"
            ),
            result=("ercuryM", "enusV", "arthE"),
        ),
        Example(
            sql=(
                "SELECT REGEXP_REPLACE(name, '(?i)^m', '<\\0>')\n"
                "FROM $planets\n"
                "WHERE id IN (1, 2);"
            ),
            result=("<M>ercury", "Venus"),
        ),
    ),
    "REPLACE": (
        Example(
            sql="SELECT REPLACE(name, 'ur', 'UR') FROM $planets WHERE id IN (1, 7);",
            result=("MercURy", "Uranus"),
        ),
    ),
    "REVERSE": (
        Example(
            sql="SELECT REVERSE(name) FROM $planets WHERE id <= 3;",
            result=("yrucreM", "suneV", "htraE"),
        ),
    ),
    "RIGHT": (
        Example(
            sql="SELECT RIGHT(name, 3) FROM $planets WHERE id <= 3;",
            result=("ury", "nus", "rth"),
        ),
    ),
    "RPAD": (
        Example(
            sql="SELECT RPAD(name, 8, '.') FROM $planets WHERE id <= 3;",
            result=("Mercury.", "Venus...", "Earth..."),
        ),
    ),
    "RTRIM": (
        Example(sql="SELECT '[' || RTRIM('   Earth   ') || ']';", result=("[   Earth]",)),
    ),
    "SOUNDEX": (
        Example(
            sql="SELECT name, SOUNDEX(name) FROM $planets WHERE id <= 3;",
            result=("Mercury | M626", "Venus | V520", "Earth | E630"),
        ),
    ),
    "SPLIT": (
        Example(sql="SELECT SPLIT('2026-12-08', '-');", result=("['2026', '12', '08']",)),
    ),
    "SUBSTRING": (
        Example(
            sql="SELECT SUBSTRING(name, 1, 3) FROM $planets WHERE id <= 3;",
            result=("Mer", "Ven", "Ear"),
        ),
        Example(
            sql="SELECT SUBSTRING(name FROM 2 FOR 3) FROM $planets WHERE id <= 3;",
            result=("erc", "enu", "art"),
        ),
    ),
    "TO_ASCII": (
        Example(sql="SELECT TO_ASCII('A');", result=("65",)),
    ),
    "TO_CHAR": (
        Example(sql="SELECT TO_CHAR(72);", result=("H",)),
    ),
    "TRIM": (
        Example(sql="SELECT '[' || TRIM('   Earth   ') || ']';", result=("[Earth]",)),
        Example(sql="SELECT TRIM('x' FROM 'xxEarthxx');", result=("Earth",)),
    ),
    "UPPER": (
        Example(
            sql="SELECT UPPER(name) FROM $planets WHERE id <= 3;",
            result=("MERCURY", "VENUS", "EARTH"),
        ),
    ),
    # ---- numeric ---------------------------------------------------------------
    "ABS": (
        Example(sql="SELECT ABS(-7), ABS(3.5);", result=("7 | 3.5",)),
    ),
    "CEILING": (
        # Rounds toward positive infinity, so -2.1 goes UP to -2.
        Example(sql="SELECT CEILING(2.1), CEILING(-2.1);", result=("3.0 | -2.0",)),
        Example(
            sql="SELECT name, gravity, CEILING(gravity) FROM $planets WHERE id <= 3;",
            result=("Mercury | 3.7 | 4.0", "Venus | 8.9 | 9.0", "Earth | 9.8 | 10.0"),
        ),
    ),
    "FLOOR": (
        # Rounds toward negative infinity, so -2.1 goes DOWN to -3.
        Example(sql="SELECT FLOOR(2.9), FLOOR(-2.1);", result=("2.0 | -3.0",)),
        Example(
            sql="SELECT name, gravity, FLOOR(gravity) FROM $planets WHERE id <= 3;",
            result=("Mercury | 3.7 | 3.0", "Venus | 8.9 | 8.0", "Earth | 9.8 | 9.0"),
        ),
    ),
    "ROUND": (
        # Halves round away from zero, not to even.
        Example(sql="SELECT ROUND(2.5), ROUND(3.5), ROUND(-2.5);", result=("3.0 | 4.0 | -3.0",)),
        Example(sql="SELECT ROUND(3.14159, 2);", result=("3.14",)),
        Example(
            sql="SELECT name, ROUND(LOG(diameter, 10), 2) FROM $planets WHERE id <= 3;",
            result=("Mercury | 3.69", "Venus | 4.08", "Earth | 4.11"),
        ),
    ),
    "TRUNC": (
        # Toward zero - where FLOOR(-2.987) would be -3.
        Example(sql="SELECT TRUNC(2.987), TRUNC(-2.987);", result=("2.0 | -2.0",)),
        Example(sql="SELECT TRUNC(3.14159, 2);", result=("3.14",)),
        Example(
            sql="SELECT TRUNC(CAST('2026-12-08 14:35:12' AS TIMESTAMP), 'month');",
            result=("2026-12-01 00:00:00+00:00",),
        ),
        # A DATE comes back as the TIMESTAMP at the start of the unit.
        Example(
            sql="SELECT TRUNC(CAST('2026-12-08' AS DATE), 'year');",
            result=("2026-01-01 00:00:00+00:00",),
        ),
    ),
    "SIGN": (
        Example(sql="SELECT SIGN(-12), SIGN(0), SIGN(4.5);", result=("-1 | 0 | 1",)),
    ),
    "SQRT": (
        Example(sql="SELECT SQRT(16), SQRT(2);", result=("4.0 | 1.4142135623730951",)),
    ),
    "POWER": (
        Example(sql="SELECT POWER(2, 10), POWER(9, 0.5);", result=("1024.0 | 3.0",)),
        # The area of Earth's disc, in square kilometres.
        Example(
            sql=(
                "SELECT ROUND(PI() * POWER(diameter / 2, 2))\n"
                "FROM $planets\n"
                "WHERE name = 'Earth';"
            ),
            result=("127796483.0",),
        ),
    ),
    "LOG": (
        # The base is the SECOND argument, and it is required.
        Example(sql="SELECT LOG(100, 10), LOG(8, 2);", result=("2.0 | 3.0",)),
    ),
    "E": (
        Example(sql="SELECT E();", result=("2.718281828459045",)),
    ),
    "PI": (
        Example(sql="SELECT PI();", result=("3.141592653589793",)),
    ),
    "PHI": (
        Example(sql="SELECT PHI();", result=("1.618033988749895",)),
    ),
    # ---- conditional and NULL handling -----------------------------------------
    # The value is the session's id - generated unless the caller supplied one - so
    # the page can only show that there always is one.
    "CONNECTION_ID": (Example(sql="SELECT CONNECTION_ID() IS NOT NULL;", result=("true",)),),
    "COALESCE": (
        Example(sql="SELECT COALESCE(NULL, NULL, 'third', 'fourth');", result=("third",)),
        Example(
            sql=(
                "SELECT\n"
                "    name,\n"
                "    COALESCE(CASE WHEN number_of_moons > 0 THEN number_of_moons END, -1)\n"
                "FROM $planets\n"
                "WHERE id <= 4;"
            ),
            result=("Mercury | -1", "Venus | -1", "Earth | 1", "Mars | 2"),
        ),
        # The arguments share one result type: the INTEGER 1 comes back as a DOUBLE.
        Example(sql="SELECT COALESCE(NULL, 1, 2.5);", result=("1.0",)),
    ),
    "IFNULL": (
        Example(
            sql="SELECT IFNULL(NULL, 'default'), IFNULL('value', 'default');",
            result=("default | value",),
        ),
        Example(
            sql=(
                "SELECT\n"
                "    name,\n"
                "    IFNULL(CASE WHEN number_of_moons > 1 THEN 'many' END, 'few')\n"
                "FROM $planets\n"
                "WHERE id <= 4;"
            ),
            result=("Mercury | few", "Venus | few", "Earth | few", "Mars | many"),
        ),
    ),
    "IFNOTNULL": (
        # The opposite of IFNULL: the SECOND argument when the first is present.
        Example(
            sql="SELECT IFNOTNULL('x', 'present'), IFNOTNULL(NULL, 'present');",
            result=("present | NULL",),
        ),
    ),
    "NULLIF": (
        Example(sql="SELECT NULLIF(5, 5), NULLIF(5, 6);", result=("NULL | 5",)),
        # Turning a sentinel into NULL, so aggregates skip it.
        Example(
            sql="SELECT name, NULLIF(number_of_moons, 0) FROM $planets WHERE id <= 4;",
            result=("Mercury | NULL", "Venus | NULL", "Earth | 1", "Mars | 2"),
        ),
    ),
    "IIF": (
        Example(
            sql=(
                "SELECT name, IIF(number_of_moons > 0, 'has moons', 'no moons')\n"
                "FROM $planets\n"
                "WHERE id <= 4;"
            ),
            result=("Mercury | no moons", "Venus | no moons", "Earth | has moons", "Mars | has moons"),
        ),
    ),
    # ---- encoding and hashing --------------------------------------------------
    "BASE64_ENCODE": (
        Example(sql="SELECT BASE64_ENCODE('Opteryx');", result=("T3B0ZXJ5eA==",)),
    ),
    "BASE64_DECODE": (
        Example(sql="SELECT BASE64_DECODE('T3B0ZXJ5eA==');", result=("Opteryx",)),
        Example(sql="SELECT BASE64_DECODE(BASE64_ENCODE('round trip'));", result=("round trip",)),
    ),
    "BASE85_ENCODE": (
        # The RFC 1924 alphabet (Python's b85encode), not Adobe's Ascii85.
        Example(sql="SELECT BASE85_ENCODE('Opteryx');", result=("PjGZ)a(Q?",)),
    ),
    "BASE85_DECODE": (
        Example(sql="SELECT BASE85_DECODE('PjGZ)a(Q?');", result=("Opteryx",)),
    ),
    "HEX_ENCODE": (
        # Upper-case digits.
        Example(sql="SELECT HEX_ENCODE('Opteryx');", result=("4F707465727978",)),
    ),
    "HEX_DECODE": (
        Example(sql="SELECT HEX_DECODE('4F707465727978');", result=("Opteryx",)),
    ),
    "MD5": (
        Example(sql="SELECT MD5('Opteryx');", result=("b43353f0768d9acb0c6b9d5301485547",)),
        Example(
            sql="SELECT name, LEFT(MD5(name), 8) FROM $planets WHERE id <= 3;",
            result=("Mercury | 34dae487", "Venus | 0bdc508a", "Earth | 5cdd21c9"),
        ),
    ),
    "SHA1": (
        Example(sql="SELECT SHA1('Opteryx');", result=("f574eb6fb2355eb457c76bfd186b8bc525e5dbb1",)),
    ),
    "SHA224": (
        Example(
            sql="SELECT SHA224('Opteryx');",
            result=("6f6520176de3d1666ae7d37cfa50b7478e6601f4d1603576bdd5c733",),
        ),
    ),
    "SHA256": (
        Example(
            sql="SELECT SHA256('Opteryx');",
            result=("39a2b965b4ce4fefa1839a9c3b728ea09310604f98b8f2e5ea92b4d61d1a71db",),
        ),
    ),
    "SHA384": (
        Example(
            sql="SELECT SHA384('Opteryx');",
            result=(
                "1544191395ae67a65644b4a4fc2fd4a80278c2b1969a50274a968631a9945f48"
                "8e7a08b89fa05a460f35312e41a4986b",
            ),
        ),
    ),
    "SHA512": (
        Example(
            sql="SELECT SHA512('abc');",
            result=(
                "ddaf35a193617abacc417349ae20413112e6fa4e89a97ea20a9eeee64b55d39a"
                "2192992a274fc1a836ba3c23a3feebbd454d4423643ce80e2a9ac94fa54ca49f",
            ),
        ),
    ),
    "HASH": (
        Example(sql="SELECT HASH('Opteryx');", result=("8a7233d2e4d88932",)),
    ),
    # ---- date and time ---------------------------------------------------------
    "DATEDIFF": (
        Example(
            sql=(
                "SELECT DATEDIFF(\n"
                "    'days',\n"
                "    CAST('2026-01-01' AS DATE),\n"
                "    CAST('2026-12-08' AS DATE)\n"
                ");"
            ),
            result=("341",),
        ),
        # Boundaries crossed, not whole units elapsed: one day apart is one year.
        Example(
            sql=(
                "SELECT DATEDIFF(\n"
                "    'years',\n"
                "    CAST('2025-12-31' AS DATE),\n"
                "    CAST('2026-01-01' AS DATE)\n"
                ");"
            ),
            result=("1",),
        ),
        Example(
            sql=(
                "SELECT DATEDIFF(\n"
                "    'days',\n"
                "    CAST('2026-12-08' AS DATE),\n"
                "    CAST('2026-12-01' AS DATE)\n"
                ");"
            ),
            result=("-7",),
        ),
    ),
    "EXTRACT": (
        Example(
            sql=(
                "SELECT\n"
                "    EXTRACT(YEAR FROM CAST('2026-12-08' AS DATE)),\n"
                "    EXTRACT(QUARTER FROM CAST('2026-12-08' AS DATE));"
            ),
            result=("2026 | 4",),
        ),
        Example(
            sql="SELECT EXTRACT(EPOCH FROM CAST('2026-12-08 14:35:12' AS TIMESTAMP));",
            result=("1796740512",),
        ),
    ),
    "FORMAT_TIMESTAMP": (
        # The pattern comes FIRST.
        Example(
            sql=(
                "SELECT FORMAT_TIMESTAMP(\n"
                "    '%Y-%m-%d',\n"
                "    CAST('2026-12-08 14:35:12' AS TIMESTAMP)\n"
                ");"
            ),
            result=("2026-12-08",),
        ),
        Example(
            sql=(
                "SELECT FORMAT_TIMESTAMP(\n"
                "    '%A %d %B %Y, %H:%M',\n"
                "    CAST('2026-12-08 14:35:12' AS TIMESTAMP)\n"
                ");"
            ),
            result=("Tuesday 08 December 2026, 14:35",),
        ),
    ),
    "FROM_UNIXTIME": (
        Example(sql="SELECT FROM_UNIXTIME(0);", result=("1970-01-01 00:00:00+00:00",)),
        Example(sql="SELECT FROM_UNIXTIME(1796740512);", result=("2026-12-08 14:35:12+00:00",)),
    ),
    "UNIXTIME": (
        Example(
            sql="SELECT UNIXTIME(CAST('2026-12-08 14:35:12' AS TIMESTAMP));",
            result=("1796740512",),
        ),
    ),
    "TIME_BUCKET": (
        # Magnitude and unit first, the value last.
        Example(
            sql=(
                "SELECT TIME_BUCKET(\n"
                "    15,\n"
                "    'minute',\n"
                "    CAST('2026-12-08 14:35:12' AS TIMESTAMP)\n"
                ");"
            ),
            result=("2026-12-08 14:30:00+00:00",),
        ),
        # Weeks start on Monday: Tuesday 8 December falls in the week of the 7th.
        Example(
            sql="SELECT TIME_BUCKET(1, 'week', CAST('2026-12-08' AS DATE));",
            result=("2026-12-07 00:00:00+00:00",),
        ),
    ),
    "TIMEDIFF": (
        # Whole hours from the first value to the second.
        Example(
            sql=(
                "SELECT TIMEDIFF(\n"
                "    CAST('2026-12-08 09:00:00' AS TIMESTAMP),\n"
                "    CAST('2026-12-09 09:00:00' AS TIMESTAMP)\n"
                ");"
            ),
            result=("24",),
        ),
        # A part hour is dropped toward zero: 8 h 15 min is 8 one way, -8 the other.
        Example(
            sql=(
                "SELECT TIMEDIFF(\n"
                "    CAST('2026-12-08 09:15:00' AS TIMESTAMP),\n"
                "    CAST('2026-12-08 17:30:00' AS TIMESTAMP)\n"
                ");"
            ),
            result=("8",),
        ),
        Example(
            sql=(
                "SELECT TIMEDIFF(\n"
                "    CAST('2026-12-08 17:30:00' AS TIMESTAMP),\n"
                "    CAST('2026-12-08 09:15:00' AS TIMESTAMP)\n"
                ");"
            ),
            result=("-8",),
        ),
    ),
    # ---- arrays ----------------------------------------------------------------
    "GENERATE_SERIES": (
        Example(sql="SELECT GENERATE_SERIES(4);", result=("[1, 2, 3, 4]",)),
        Example(sql="SELECT GENERATE_SERIES(0, 20, 5);", result=("[0, 5, 10, 15, 20]",)),
        # A step pointing away from the stop gives an empty array, not an error.
        Example(sql="SELECT GENERATE_SERIES(5, 1);", result=("[]",)),
    ),
    "GREATEST": (
        # One ARRAY argument - not a list of values as in some other databases.
        Example(sql="SELECT GREATEST([3, 9, 1]);", result=("9",)),
    ),
    "LEAST": (
        Example(sql="SELECT LEAST([3, 9, 1]);", result=("1",)),
    ),
    "SORT": (
        Example(sql="SELECT SORT([3, 9, 1, 4]);", result=("[1, 3, 4, 9]",)),
        Example(
            sql="SELECT SORT(SPLIT('Venus,Earth,Mars', ','));",
            result=("['Earth', 'Mars', 'Venus']",),
        ),
    ),
    "TRANSFORM": (
        Example(
            sql="SELECT TRANSFORM(SPLIT('Venus,Earth,Mars', ','), LAMBDA x : UPPER(x));",
            result=("['VENUS', 'EARTH', 'MARS']",),
        ),
        Example(
            sql=(
                "SELECT name, TRANSFORM(SPLIT(name, 'a'), LAMBDA part : LENGTH(part))\n"
                "FROM $planets\n"
                "WHERE id <= 4;"
            ),
            result=("Mercury | [7]", "Venus | [5]", "Earth | [1, 3]", "Mars | [1, 2]"),
        ),
        # The body reads the row's other columns, not only the element.
        Example(
            sql=(
                "SELECT name, TRANSFORM(SPLIT('a,b', ','), LAMBDA x : x || '-' || name)\n"
                "FROM $planets\n"
                "WHERE id <= 2;"
            ),
            result=("Mercury | ['a-Mercury', 'b-Mercury']", "Venus | ['a-Venus', 'b-Venus']"),
        ),
    ),
    "FILTER": (
        Example(
            sql="SELECT FILTER(SPLIT('Venus,,Earth,,Mars', ','), LAMBDA x : x <> '');",
            result=("['Venus', 'Earth', 'Mars']",),
        ),
        Example(
            sql=(
                "SELECT name, FILTER(SPLIT(name, 'r'), LAMBDA part : LENGTH(part) > 1)\n"
                "FROM $planets\n"
                "WHERE id <= 4;"
            ),
            result=(
                "Mercury | ['Me', 'cu']",
                "Venus | ['Venus']",
                "Earth | ['Ea', 'th']",
                "Mars | ['Ma']",
            ),
        ),
    ),
    "ANY_MATCH": (
        Example(
            sql=(
                "SELECT name\n"
                "FROM $planets\n"
                "WHERE ANY_MATCH(SPLIT(name, 'r'), LAMBDA part : LENGTH(part) = 1);"
            ),
            result=("Mercury", "Mars", "Saturn", "Uranus"),
        ),
    ),
    "ALL_MATCH": (
        Example(
            sql=(
                "SELECT name, ALL_MATCH(SPLIT(name, 'r'), LAMBDA part : LENGTH(part) > 1)\n"
                "FROM $planets\n"
                "WHERE id <= 4;"
            ),
            result=("Mercury | false", "Venus | true", "Earth | true", "Mars | false"),
        ),
    ),
    # ---- other -----------------------------------------------------------------
    "HUMANIZE": (
        Example(sql="SELECT HUMANIZE(1234567);", result=("1.2 million",)),
        Example(sql="SELECT HUMANIZE(999);", result=("999",)),
        Example(
            sql=(
                "SELECT\n"
                "    HUMANIZE(1536, 'bytes'),\n"
                "    HUMANIZE(1234567, 'compact'),\n"
                "    HUMANIZE(3725, 'clock'),\n"
                "    HUMANIZE(0.256, 'percent'),\n"
                "    HUMANIZE(0.25, 'odds');"
            ),
            result=("1.5 KiB | 1.2M | 01:02:05 | 25.6% | 1 in 4",),
        ),
    ),
    "IP_TRUNC": (
        Example(
            sql="SELECT IP_TRUNC(CAST('192.168.17.42' AS IPV4), 24);",
            result=("192.168.17.0",),
        ),
    ),
    "JSONB_OBJECT_KEYS": (
        Example(
            sql="""SELECT JSONB_OBJECT_KEYS('{"name": "Earth", "moons": 1}');""",
            result=("['name', 'moons']",),
        ),
    ),
    "RANDOM_STRING": (
        # The bytes differ on every run; their count does not.
        Example(sql="SELECT OCTET_LENGTH(RANDOM_STRING(16));", result=("16",)),
    ),
    # --- Regular expressions ---------------------------------------------------
    "REGEXP_COUNT": (
        Example(sql="SELECT REGEXP_COUNT('banana', 'an');", result=("2",)),
        # Matches do not overlap: 'aa' fits twice in 'aaaa', not three times.
        Example(sql="SELECT REGEXP_COUNT('aaaa', 'aa');", result=("2",)),
        # Matching is case-sensitive, so the capital E of Earth is not counted.
        Example(
            sql=(
                "SELECT name, REGEXP_COUNT(name, '[aeiou]')\n"
                "FROM $planets\n"
                "WHERE id <= 4\n"
                "ORDER BY id;"
            ),
            result=("Mercury | 2", "Venus | 2", "Earth | 1", "Mars | 1"),
        ),
    ),
    "REGEXP_EXTRACT": (
        Example(sql="SELECT REGEXP_EXTRACT('order-4521-B', '[0-9]+');", result=("4521",)),
        # With a capture group, the group is returned rather than the whole match.
        Example(
            sql="SELECT REGEXP_EXTRACT('user@example.com', '@(.+)$');",
            result=("example.com",),
        ),
        Example(sql="SELECT REGEXP_EXTRACT('no digits', '[0-9]+');", result=("NULL",)),
    ),
    # --- The clock ---------------------------------------------------------------
    # The values change every run, so these show what holds for any run.
    "CURRENT_DATE": (
        Example(sql="SELECT CURRENT_DATE = CAST(CURRENT_TIMESTAMP AS DATE);", result=("true",)),
    ),
    "CURRENT_TIME": (
        Example(sql="SELECT CAST(CURRENT_TIME AS VARCHAR) LIKE '__:__:__%';", result=("true",)),
    ),
    "CURRENT_TIMESTAMP": (
        # NOW() is an alias, and every call in one query sees the same instant.
        Example(sql="SELECT NOW() = CURRENT_TIMESTAMP;", result=("true",)),
        Example(
            sql="SELECT CURRENT_TIMESTAMP > CAST('2020-01-01' AS TIMESTAMP);",
            result=("true",),
        ),
    ),
    "UTC_TIMESTAMP": (
        # Any timezone offset is within 14 hours of UTC.
        Example(
            sql="SELECT DATEDIFF('hours', UTC_TIMESTAMP(), NOW()) BETWEEN -14 AND 14;",
            result=("true",),
        ),
    ),
    # --- Session ---------------------------------------------------------------
    # Both depend on who runs the query and where, so the page can only show that
    # there is a value.
    "DATABASE": (Example(sql="SELECT DATABASE() IS NOT NULL;", result=("true",)),),
    "USER": (Example(sql="SELECT USER() IS NOT NULL;", result=("true",)),),
    # --- Random numbers -----------------------------------------------------------
    "RANDOM": (
        Example(sql="SELECT RANDOM() >= 0 AND RANDOM() < 1;", result=("true",)),
        # A fresh value for every row.
        Example(
            sql=(
                "SELECT COUNT(*), COUNT(DISTINCT n)\n"
                "FROM (SELECT RANDOM() AS n FROM $planets);"
            ),
            result=("9 | 9",),
        ),
    ),
    "NORMAL": (
        # Standard normal draws: the mean of 10,000 of them sits very close to 0.
        Example(
            sql=(
                "SELECT ABS(AVG(n)) < 0.5\n"
                "FROM (SELECT NORMAL() AS n FROM GENERATE_SERIES(1, 10000));"
            ),
            result=("true",),
        ),
    ),
}


def examples_for(name: str) -> list[dict]:
    """The `examples` list exported for function *name* - empty if it has none."""
    return [
        {"sql": example.sql, "result": list(example.result)}
        for example in FUNCTION_EXAMPLES.get(name, ())
    ]


def check_example_names(exported_names) -> None:
    """Fail the export if an example is keyed by a name the catalog does not publish."""
    unknown = sorted(set(FUNCTION_EXAMPLES) - set(exported_names))
    if unknown:
        raise ValueError(
            f"reference/function_examples.py has examples for unknown functions: {unknown}"
        )
