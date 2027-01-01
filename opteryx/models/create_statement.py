# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Render the DDL that recreates an object, for `SHOW CREATE`.

A VIEW, a MATERIALIZED VIEW and a TASK each kept the statement that defined
them, so showing one is a read. A TABLE did not - its shape is the catalog's,
not a statement anybody stored - so its DDL is RECONSTRUCTED here from what the
catalog holds: columns, nullability, declared constraints and clustering.

The reconstruction is a statement that recreates the table's SHAPE. It is not
the statement that was typed, and two things follow from that which callers
should not be surprised by:

  - A table created by CTAS renders as an explicit-column CREATE TABLE. The
    defining query was never kept (unlike a materialized view's), so there is
    nothing else it could render as.
  - A column DEFAULT is never emitted. `ALTER TABLE ... ADD COLUMN ... DEFAULT`
    is a backfill value written into the rows that already existed, not stored
    state a later INSERT consults - so there is no default to show, and
    emitting one would assert a constraint the engine does not have.

Clustering is the reason this returns a SCRIPT rather than a statement:
`CREATE TABLE` has no CLUSTER BY clause to put it in (sqlparser gates that
grammar on the BigQuery and Generic dialects by concrete type, with no dialect
hook to opt into), so a clustered table recreates as a CREATE followed by an
ALTER. Constraints need no such split - CREATE TABLE takes them.
"""

from typing import Dict, List, Optional

# Quoting is by exception, not by default: a bare identifier reads better and is
# what the vast majority of names are. A name that would not survive a re-parse
# as a bare identifier is double-quoted, with embedded quotes doubled.
_BARE_IDENTIFIER_EXTRA = "_"


def _needs_quoting(name: str) -> bool:
    if not name:
        return True
    first = name[0]
    if not (first.isalpha() or first in _BARE_IDENTIFIER_EXTRA):
        return True
    return not all(char.isalnum() or char in _BARE_IDENTIFIER_EXTRA for char in name)


def quote_identifier(name: str) -> str:
    """A name, in the spelling that re-parses to the same name."""
    if _needs_quoting(name):
        return '"' + name.replace('"', '""') + '"'
    return name


def quote_qualified_name(name: str) -> str:
    """A dotted name, quoting each part that needs it.

    The parts are what the parser tokenised, so a name is split on dots the way
    it was written. A dataset name may itself contain a dot, which is why this
    is only ever used on names that arrived already split, or on names the
    reader typed.
    """
    return ".".join(quote_identifier(part) for part in name.split("."))


def _render_column(column) -> str:
    """`name TYPE [NOT NULL]` - the whole of what a column definition carries.

    The type is `str(ColumnType)`, which is draken's spelling and the same one
    a CAST target parses from (see logical_type.ColumnType.__str__): the two
    directions are pinned against each other by tests, so what is rendered here
    parses back to the type it came from.
    """
    rendered = f"  {quote_identifier(column.name)} {column.column_type}"
    if not column.nullable:
        rendered += " NOT NULL"
    return rendered


def _render_constraint(relationship: Dict) -> str:
    """An informational foreign key, in the spelling CREATE TABLE accepts.

    NOT ENFORCED is written out because it has to be: a bare FOREIGN KEY is an
    enforcing one, and the engine would refuse to re-parse this without it.
    """
    near = quote_identifier(relationship["column_name"])
    far_relation = ".".join(
        quote_identifier(part) for part in relationship["references_relation_parts"]
    )
    far = quote_identifier(relationship["references_column_name"])
    return (
        f"  CONSTRAINT {quote_identifier(relationship['constraint_name'])} "
        f"FOREIGN KEY ({near}) REFERENCES {far_relation} ({far}) NOT ENFORCED"
    )


def _render_unique_key(key: Dict) -> str:
    return (
        f"  CONSTRAINT {quote_identifier(key['constraint_name'])} "
        f"UNIQUE ({quote_identifier(key['column_name'])}) NOT ENFORCED"
    )


# The table properties SHOW CREATE TABLE re-issues, in this order: the ones
# `SET TBLPROPERTIES` takes. The embedding properties are rendered by
# CREATE EMBEDDING INDEX instead.
_RENDERED_PROPERTIES = ("search_column", "snapshot_retention_days")


def render_create_table(
    relation_name: str,
    schema,
    relationships: Optional[List[Dict]] = None,
    cluster_columns: Optional[List[str]] = None,
    properties: Optional[Dict[str, str]] = None,
    unique_keys: Optional[List[Dict]] = None,
) -> str:
    """The DDL that recreates a table's shape.

    One statement, then an ALTER when the table is clustered - see the module
    docstring for why clustering cannot ride along in the CREATE - an ALTER per
    settable table property (`SET TBLPROPERTIES`, which CREATE TABLE has no clause
    for either), and a CREATE INDEX for each search index column, which the
    system fills and so is never declared as a column. The embedding properties are
    the index's, so its statement carries them.
    """
    from opteryx.types.schema import search_index_type

    name = quote_qualified_name(relation_name)

    body = [_render_column(column) for column in schema.columns if not search_index_type(column)]
    body.extend(_render_unique_key(key) for key in unique_keys or [])
    body.extend(_render_constraint(relationship) for relationship in relationships or [])

    statements = ["CREATE TABLE {} (\n{}\n)".format(name, ",\n".join(body))]

    if cluster_columns:
        columns = ", ".join(quote_identifier(column) for column in cluster_columns)
        statements.append(f"ALTER TABLE {name} CLUSTER BY ({columns})")

    for key in _RENDERED_PROPERTIES:
        value = (properties or {}).get(key)
        if value is not None:
            quoted = str(value).replace("'", "''")
            statements.append(f"ALTER TABLE {name} SET TBLPROPERTIES ('{key}' = '{quoted}')")

    statements.extend(_index_statements(name, schema))

    return ";\n\n".join(statements) + ";"


def _index_statements(name: str, schema) -> List[str]:
    """A CREATE EMBEDDING|TEXT INDEX per search index column: the system fills the column, so
    it is never declared as one."""
    from opteryx.types.schema import search_index_type

    return [
        f"CREATE {search_index_type(column).upper()} INDEX {quote_identifier(column.name)} ON {name} "
        f"({quote_identifier(column.purpose['describes'])})"
        for column in schema.columns
        if search_index_type(column)
    ]


def render_create_view(view_name: str, statement: str) -> str:
    """The stored view body, in the statement that defines it.

    The body is rendered back verbatim rather than re-parsed and re-printed: it
    is what the author wrote, and normalising it would change a definition
    nobody asked to change.
    """
    return f"CREATE VIEW {quote_qualified_name(view_name)} AS\n{statement.strip().rstrip(';')};"


def render_create_materialized_view(relation_name: str, statement: str, schema) -> str:
    """The stored defining SELECT, in the statement that defines it, then its search indexes.

    Unlike a table's, this really was kept: CREATE MATERIALIZED VIEW is CTAS
    plus registration, and the registration records the defining query so a
    refresh can re-run it. A search index is not part of that query, so it
    follows as its own statement, as on a table.
    """
    name = quote_qualified_name(relation_name)
    statements = [f"CREATE MATERIALIZED VIEW {name} AS\n{statement.strip().rstrip(';')}"]
    statements.extend(_index_statements(name, schema))
    return ";\n\n".join(statements) + ";"


def render_create_task(task_name: str, statement: str) -> str:
    """The statement the task runs.

    The `ON <table>` clause is NOT rendered, and its absence is not a loss of
    fidelity: it never belonged to the task. It creates a TRIGGER alongside it,
    and the triggers on a table are shown by SHOW TRIGGERS FOR - so putting one
    here would either duplicate that or, when several tables trigger one task,
    have no single answer to give.
    """
    return f"CREATE TASK {quote_qualified_name(task_name)} AS\n{statement.strip().rstrip(';')};"


def render_create_trigger(
    trigger_name: str,
    table_name: str,
    target_task: str,
    event_kind: str,
    schedule: Optional[str] = None,
    time_zone: Optional[str] = None,
    window_source: Optional[str] = None,
    created_by: Optional[str] = None,
    runs_as: Optional[str] = None,
    suspended: bool = False,
    minimum_interval_seconds: Optional[int] = None,
) -> str:
    """The DDL that recreates a trigger, as a CREATE plus trailing ALTERs.

    Owner, suspend state and the minimum-firing-interval have no CREATE
    TRIGGER clause of their own - they are exclusively ALTER TRIGGER forms
    (see pre_parse's ALTER TRIGGER grammar) - so, mirroring how
    render_create_table emits a trailing ALTER for CLUSTER BY where CREATE
    TABLE has no clause for it, each is emitted as a trailing ALTER TRIGGER
    line, and only when it differs from what a fresh registration would set:
    owner defaults to the creator, suspend defaults to unsuspended, and the
    interval defaults to DEFAULT_MINIMUM_INTERVAL_SECONDS.
    """
    from opteryx.connectors.local_store_connector import DEFAULT_MINIMUM_INTERVAL_SECONDS

    name = quote_identifier(trigger_name)
    holder = quote_qualified_name(table_name)
    task = quote_qualified_name(target_task)

    if event_kind == "schedule":
        head = f"CREATE TRIGGER {name} ON SCHEDULE '{schedule}'"
        if time_zone:
            head += f" AT TIME ZONE '{time_zone}'"
        if window_source:
            head += f" OVER {quote_qualified_name(window_source)}"
    elif event_kind == "signal":
        head = f"CREATE TRIGGER {name} ON SIGNAL"
        if window_source:
            head += f" OVER {quote_qualified_name(window_source)}"
    else:
        head = f"CREATE TRIGGER {name} ON {holder}"

    statements = [f"{head} EXECUTE {task}"]

    if runs_as and runs_as != created_by:
        statements.append(f"ALTER TRIGGER {name} ON {holder} OWNER TO {quote_identifier(runs_as)}")
    if suspended:
        statements.append(f"ALTER TRIGGER {name} ON {holder} SUSPEND")
    if (
        minimum_interval_seconds is not None
        and minimum_interval_seconds != DEFAULT_MINIMUM_INTERVAL_SECONDS
    ):
        statements.append(
            f"ALTER TRIGGER {name} ON {holder} SET MINIMUM INTERVAL TO "
            f"{minimum_interval_seconds} SECONDS"
        )

    return ";\n\n".join(statements) + ";"


def render_create_property_graph(
    graph_name: str, vertex_tables: List[Dict], edge_tables: List[Dict], includes: List[List[str]]
) -> str:
    """The canonical CREATE PROPERTY GRAPH: what is stored, and what SHOW CREATE returns.

    Everything is written out - element names, keys, both endpoints of every edge,
    each label and every property - so a reader of this text (gqlparser's
    `parse_property_graph`, which lowers GQL against it) never needs a schema.

    Each element is a dict: `relation` (name parts), `name`, `key` (columns),
    `label`, `properties` ((column, property) pairs), and for an edge `source` and
    `destination`, each (key columns, vertex element name, referenced columns).

    `includes` (name parts per graph) is the exception: an included graph's element
    tables are NOT written out, because they are read from that graph each time this
    one is, so the reader has to fetch those definitions as well.
    """

    def columns(names) -> str:
        return "(" + ", ".join(quote_identifier(name) for name in names) + ")"

    def element(table: Dict, edge: bool) -> str:
        relation = ".".join(quote_identifier(part) for part in table["relation"])
        lines = [f"{relation} AS {quote_identifier(table['name'])} KEY {columns(table['key'])}"]
        if edge:
            for end in ("source", "destination"):
                key, vertex, references = table[end]
                lines.append(
                    f"{end.upper()} KEY {columns(key)} REFERENCES {quote_identifier(vertex)} {columns(references)}"
                )
        if table["properties"]:
            listed = ", ".join(
                quote_identifier(column)
                if column == name
                else f"{quote_identifier(column)} AS {quote_identifier(name)}"
                for column, name in table["properties"]
            )
            properties = f"PROPERTIES ({listed})"
        else:
            properties = "NO PROPERTIES"
        lines.append(f"LABEL {quote_identifier(table['label'])} {properties}")
        return "\n      ".join(lines)

    def section(title: str, tables: List[Dict], edge: bool) -> str:
        body = ",\n    ".join(element(table, edge) for table in tables)
        return f"  {title} (\n    {body}\n  )"

    sections = []
    if includes:
        names = ", ".join(".".join(quote_identifier(part) for part in parts) for parts in includes)
        sections.append(f"  INCLUDES {names}")
    if vertex_tables:
        sections.append(section("VERTEX TABLES", vertex_tables, False))
    if edge_tables:
        sections.append(section("EDGE TABLES", edge_tables, True))
    return f"CREATE PROPERTY GRAPH {quote_qualified_name(graph_name)}\n" + "\n".join(sections) + ";"
