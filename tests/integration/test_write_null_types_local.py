"""A NULL written to a column is stored as that column's DECLARED type.

A bare NULL has a type of its own, and a file that carried it had an int32 column whatever
the table declared: an ARRAY column written that way made the whole table unreadable
(2026-12-30, `UPDATE ... SET tags = NULL`). Local disk, no GCS.
"""

import glob

import pytest

import opteryx
from tests.integration.test_merge_into_local import WORKSPACE
from tests.integration.test_merge_into_local import merge_env  # noqa: F401 - fixture
from tests.integration.test_merge_into_local import pytestmark  # noqa: F401

TABLE = f"{WORKSPACE}.col.nulls"

VALUES = {
    "INT8": "CAST(7 AS INT8)",
    "BIGINT": "7",
    "DOUBLE": "CAST(1.5 AS FLOAT64)",
    "DECIMAL(9, 2)": "CAST(1.25 AS DECIMAL(9, 2))",
    "BOOLEAN": "TRUE",
    "VARCHAR": "'word'",
    "NVARCHAR": "CAST('é' AS NVARCHAR)",
    "VARBINARY": "CAST('raw' AS VARBINARY)",
    "DATE": "CAST('2026-12-30' AS DATE)",
    "TIME": "CAST('10:11:12' AS TIME)",
    "TIMESTAMP": "CAST('2026-12-30 10:11:12' AS TIMESTAMP)",
    "ARRAY<VARCHAR>": "SPLIT('a|b', '|')",
    "ARRAY<NVARCHAR>": "SPLIT(CAST('é|b' AS NVARCHAR), '|')",
    "ARRAY<BIGINT>": "[1, 2]",
}
WRITES = {
    "update": f"UPDATE {TABLE} SET v = NULL WHERE id = 1",
    "merge": f"MERGE INTO {TABLE} AS t USING (SELECT 1 AS id) AS s ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = NULL",
    "merge insert": f"MERGE INTO {TABLE} AS t USING (SELECT 3 AS id) AS s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.id, NULL)",
    "insert select": f"INSERT INTO {TABLE} SELECT 3 AS id, NULL AS v",
    "insert values": f"INSERT INTO {TABLE} VALUES (3, NULL)",
}


def _run(sql):
    from opteryx_catalog.catalog.manifest import clear_parsed_manifest_cache

    clear_parsed_manifest_cache()
    return list(opteryx.session(user="tester").execute_to_morsels(sql))


def _column(name):
    return {i: v for m in _run(f"SELECT id, {name} FROM {TABLE}") for i, v in zip(m.column(b"id").to_pylist(), m.column(name.encode()).to_pylist())}


def _stored_types(tmp_path):
    """What `v` is in every data file of the table."""
    from rugo.parquet import read_metadata

    files = glob.glob(f"{tmp_path}/{WORKSPACE}/col/nulls/data/*.parquet")
    return [next(str(c.logical_type) for c in read_metadata(f).schema_columns if c.name == "v") for f in files]


@pytest.mark.parametrize("write", WRITES)
@pytest.mark.parametrize("declared", VALUES)
def test_a_null_is_stored_as_the_declared_type(merge_env, tmp_path, declared, write):
    if declared.startswith("ARRAY") and write == "merge insert":
        pytest.skip("MERGE refuses to insert into a table with an ARRAY column: CASE cannot blend one")
    _run(f"CREATE TABLE {TABLE} (id BIGINT, v {declared})")
    value = VALUES[declared]
    for row in (1, 2):  # a list literal can only be written in VALUES
        _run(f"INSERT INTO {TABLE} " + (f"VALUES ({row}, {value})" if value[0] == "[" else f"SELECT {row} AS id, {value} AS v"))
    before = _column("v")
    assert before[1] is not None

    _run(WRITES[write])

    expected = {1: None, 2: before[2]} if write in ("update", "merge") else before | {3: None}
    assert _column("v") == expected
    stored = _stored_types(tmp_path)
    assert len(stored) == 3 and len(set(stored)) == 1, stored
