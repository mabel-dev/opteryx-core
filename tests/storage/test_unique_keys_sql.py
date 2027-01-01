# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""Unique keys declared on a table and never enforced, in the local store.

`ADD CONSTRAINT ... UNIQUE (column) NOT ENFORCED`. A foreign key on a column that has one is
one-to-one. The catalog's half is opteryx-catalog/tests/test_unique_keys.py.
"""

import pytest

import opteryx
from opteryx.connectors import connector_factory
from opteryx.connectors.local_store_connector import LocalStoreConnector
from opteryx.exceptions import ColumnNotFoundError
from opteryx.exceptions import UnsupportedSyntaxError

KEY = "ALTER TABLE ws.events ADD CONSTRAINT events_uk UNIQUE (customer) NOT ENFORCED"
LINK = (
    "ALTER TABLE ws.events ADD CONSTRAINT events_fk "
    "FOREIGN KEY (customer) REFERENCES ws.customers (id) NOT ENFORCED"
)


@pytest.fixture
def run(tmp_path):
    opteryx.register_workspace("ws", LocalStoreConnector, store_root=str(tmp_path))

    def run(statement):
        return list(opteryx.session().execute_to_morsels(statement))

    run("CREATE TABLE ws.events (id BIGINT, customer BIGINT)")
    run("CREATE TABLE ws.customers (id BIGINT, label VARCHAR)")
    return run


def store():
    return connector_factory("ws.events", telemetry=None)


def keys(table="ws.events"):
    return {k["constraint_name"]: k["column_name"] for k in store().list_unique_keys(table)}


def cardinality():
    (found,) = store().list_relationships("ws.events")
    return found["cardinality"]


def shown(run, table="ws.events"):
    (morsel,) = run(f"SHOW CREATE TABLE {table}")
    value = morsel.to_arrow().to_pydict()["create_statement"][0]
    return value.decode() if isinstance(value, bytes) else value


@pytest.mark.parametrize("first, second", [(KEY, LINK), (LINK, KEY)])
def test_a_foreign_key_on_a_unique_column_is_one_to_one(run, first, second):
    run(first)
    run(second)
    assert keys() == {"events_uk": "customer"}
    assert cardinality() == "one_to_one"
    run("ALTER TABLE ws.events DROP CONSTRAINT events_uk")
    assert (keys(), cardinality()) == ({}, "many_to_one")


def test_nothing_is_checked(run):
    run("INSERT INTO ws.events VALUES (1, 7), (2, 7)")
    run(KEY)
    run("INSERT INTO ws.events VALUES (3, 7)")
    (morsel,) = run("SELECT COUNT(*) AS n FROM ws.events")
    assert morsel.to_arrow().to_pydict()["n"] == [3]


@pytest.mark.parametrize(
    "columns",
    [
        "id BIGINT, customer BIGINT CONSTRAINT uk UNIQUE NOT ENFORCED",
        "id BIGINT, customer BIGINT, CONSTRAINT uk UNIQUE (customer) NOT ENFORCED",
    ],
)
def test_create_table_declares_one(run, columns):
    run(f"CREATE TABLE ws.made ({columns})")
    assert keys("ws.made") == {"uk": "customer"}


def test_show_create_table_recreates_it(run):
    run(KEY)
    run(LINK)
    statement = shown(run)
    assert "CONSTRAINT events_uk UNIQUE (customer) NOT ENFORCED" in statement
    run("DROP TABLE ws.events")
    run(statement.rstrip(";"))
    assert shown(run) == statement
    assert (keys(), cardinality()) == ({"events_uk": "customer"}, "one_to_one")


@pytest.mark.parametrize(
    "constraint, said",
    [
        ("CONSTRAINT uk UNIQUE (id)", "NOT ENFORCED"),
        ("CONSTRAINT uk UNIQUE (id) ENFORCED", "NOT ENFORCED"),
        ("UNIQUE (id) NOT ENFORCED", "constraint name"),
        ("CONSTRAINT uk UNIQUE (id, customer) NOT ENFORCED", "one column"),
        ("CONSTRAINT uk UNIQUE (ABS(id)) NOT ENFORCED", "one column"),
        ("CONSTRAINT uk UNIQUE (id DESC) NOT ENFORCED", "one column"),
        ("CONSTRAINT uk UNIQUE NULLS NOT DISTINCT (id) NOT ENFORCED", "NULLS"),
        ("CONSTRAINT uk UNIQUE (id) DEFERRABLE NOT ENFORCED", "DEFERRABLE"),
        ("CONSTRAINT uk PRIMARY KEY (id) NOT ENFORCED", "PRIMARY KEY"),
    ],
)
def test_what_is_refused(run, constraint, said):
    for statement in (
        f"ALTER TABLE ws.events ADD {constraint}",
        f"CREATE TABLE ws.made (id BIGINT, customer BIGINT, {constraint})",
    ):
        with pytest.raises(UnsupportedSyntaxError, match=said):
            run(statement)
    assert keys() == {} and not store().relation_exists("ws.made")


def test_a_column_level_one_must_say_not_enforced_and_be_named(run):
    for option, said in (("UNIQUE", "NOT ENFORCED"), ("UNIQUE NOT ENFORCED", "constraint name")):
        with pytest.raises(UnsupportedSyntaxError, match=said):
            run(f"CREATE TABLE ws.made (id BIGINT {option})")


def test_the_column_must_exist(run):
    with pytest.raises(ColumnNotFoundError):
        run("ALTER TABLE ws.events ADD CONSTRAINT uk UNIQUE (nothing) NOT ENFORCED")
    with pytest.raises(ColumnNotFoundError):
        run("CREATE TABLE ws.made (id BIGINT, CONSTRAINT uk UNIQUE (nothing) NOT ENFORCED)")


def test_one_name_is_one_constraint(run):
    run(KEY)
    with pytest.raises(ValueError, match="already exists"):
        run(KEY)
    with pytest.raises(ValueError, match="already exists"):
        run(LINK.replace("events_fk", "events_uk"))
    with pytest.raises(UnsupportedSyntaxError, match="more than one constraint"):
        run(
            "CREATE TABLE ws.made (id BIGINT CONSTRAINT c UNIQUE NOT ENFORCED, "
            "CONSTRAINT c FOREIGN KEY (id) REFERENCES ws.customers (id) NOT ENFORCED)"
        )


def test_drop_says_whether_there_was_one(run):
    run(KEY)
    parts = ["ws", "events"]
    assert store().drop_relationship(parts, "events_uk") is True
    assert store().drop_relationship(parts, "events_uk", if_exists=True) is False
    run("ALTER TABLE ws.events DROP CONSTRAINT IF EXISTS events_uk")
    with pytest.raises(ValueError, match="events_uk"):
        run("ALTER TABLE ws.events DROP CONSTRAINT events_uk")
    run(f"{KEY}".replace("ALTER TABLE ws.events", "ALTER TABLE IF EXISTS ws.nothing"))


def test_a_column_with_a_key_is_not_dropped(run):
    run(KEY)
    with pytest.raises(UnsupportedSyntaxError, match="events_uk"):
        run("ALTER TABLE ws.events DROP COLUMN customer")
    run("ALTER TABLE ws.events DROP CONSTRAINT events_uk")
    run("ALTER TABLE ws.events DROP COLUMN customer")


def test_a_renamed_column_keeps_its_constraints(run):
    run(KEY)
    run(LINK)
    run("ALTER TABLE ws.events RENAME COLUMN customer TO client")
    assert (keys(), cardinality()) == ({"events_uk": "client"}, "one_to_one")
    assert store().list_relationships("ws.events")[0]["column_name"] == "client"


def test_a_dropped_table_takes_its_keys(run):
    run(KEY)
    run("DROP TABLE ws.events")
    run("CREATE TABLE ws.events (id BIGINT, customer BIGINT)")
    assert keys() == {}
