"""Morsel.to_arrow() for IPV4 and UUID columns.

IPV4 exports as uint32 from the raw values (the same physical form the Parquet
writer emits); UUID exports as the arrow.uuid extension type over
fixed_size_binary(16) (the Parquet writer's FLBA(16) + UUID annotation). Neither
may go through to_pylist(), which renders dotted text / uuid.UUID.
PyArrow is used here only as the oracle.
"""
import os
import sys
import uuid

sys.path.insert(1, os.path.join(sys.path[0], "../../.."))

import pyarrow as pa

import opteryx

IP_BASE = 3232235776  # 192.168.1.0
UUID_PREFIX = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a1"  # + one digit = 36 chars


def _table(sql):
    tables = [m.to_arrow() for m in opteryx.session(user="t").execute_to_morsels(sql)]
    return pa.concat_tables(tables)


def test_ipv4_literal_to_arrow():
    col = _table("SELECT CAST('192.168.1.1' AS IPV4) AS ip").column("ip")
    assert col.type == pa.uint32()
    assert col.to_pylist() == [IP_BASE + 1]


def test_ipv4_column_with_nulls_to_arrow():
    col = _table(
        f"SELECT CASE WHEN id % 2 = 0 THEN CAST(id + {IP_BASE} AS IPV4) END AS ip "
        "FROM $planets ORDER BY id"
    ).column("ip")
    assert col.type == pa.uint32()
    assert col.to_pylist() == [IP_BASE + i if i % 2 == 0 else None for i in range(1, 10)]


def test_uuid_literal_to_arrow():
    text = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"
    col = _table(f"SELECT CAST('{text}' AS UUID) AS u").column("u")
    assert col.type == pa.uuid()
    assert col.to_pylist() == [uuid.UUID(text)]


def test_uuid_column_with_nulls_to_arrow():
    col = _table(
        f"SELECT CASE WHEN id % 2 = 0 THEN CAST('{UUID_PREFIX}' || CAST(id AS VARCHAR) AS UUID) END AS u "
        "FROM $planets ORDER BY id"
    ).column("u")
    assert col.type == pa.uuid()
    assert col.to_pylist() == [
        uuid.UUID(f"{UUID_PREFIX}{i}") if i % 2 == 0 else None for i in range(1, 10)
    ]


def test_null_uuid_and_ipv4_literals_to_arrow():
    table = _table("SELECT CAST(NULL AS UUID) AS u, CAST(NULL AS IPV4) AS ip")
    assert table.column("u").type == pa.uuid()
    assert table.column("ip").type == pa.uint32()
    assert table.column("u").to_pylist() == [None]
    assert table.column("ip").to_pylist() == [None]


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
