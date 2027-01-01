# cython: language_level=3
# cython: nonecheck=False
# cython: cdivision=True
# cython: initializedcheck=False
# cython: infer_types=True
# cython: wraparound=False
# cython: boundscheck=False
# cython: optimize.use_switch=True
# cython: optimize.unpack_method_calls=True

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Show Create Node

This is a SQL Query Execution Plan Node.
"""

from typing import Generator, Optional
from opteryx.exceptions import DatasetNotFoundError, UnsupportedSyntaxError
from opteryx.models import QueryProperties

# BasePlanNode/JoinNode in scope via _operators.pyx include.


class ShowCreateNode(BasePlanNode):
    def __init__(self, properties: QueryProperties, step):
        BasePlanNode.__init__(self, properties, step, step.columns, step.pre_update_columns)

        self.object_type = step.object_type
        self.object_name = step.object_name
        # SHOW CREATE TRIGGER only: object_name is the HOLDER (the table), and
        # trigger_name is the trigger itself - a trigger name is only unique
        # per holder.
        self.trigger_name = step.trigger_name
        # Bound by visit_show, which authorizes the read first. Never derived
        # here - deriving it locally is what let this run unauthorized.
        self.connector = step.connector

    @property
    def name(self):  # pragma: no cover
        return "Show"

    @property
    def config(self):  # pragma: no cover
        return ""

    def _view_statement(self):
        from opteryx.connectors import TableType
        from opteryx.models.create_statement import render_create_view

        object_type, _ = self.connector.locate_object(self.object_name)
        if object_type != TableType.View:
            raise DatasetNotFoundError(dataset=self.object_name, connector="VIEW")

        view_definition = self.connector.get_view(self.object_name)
        return render_create_view(self.object_name, view_definition.statement)

    def _property_graph_statement(self):
        """The stored text IS the statement: canonical CREATE PROPERTY GRAPH, rendered
        when it was created (binder/property_graph.py)."""
        from opteryx.connectors import TableType

        if self.connector.locate_object(self.object_name)[0] != TableType.PropertyGraph:
            raise DatasetNotFoundError(dataset=self.object_name, connector="PROPERTY GRAPH")
        return self.connector.get_property_graph(self.object_name).statement

    def _table_statement(self):
        """Reconstruct a table's DDL - see opteryx.models.create_statement.

        A materialized view's backing store is a relation in every other
        respect, so `SHOW CREATE TABLE` would happily describe one as a table -
        producing a CREATE that recreates the storage and loses the view. It is
        turned away by name, pointing at the statement that answers.
        """
        from opteryx.models.create_statement import render_create_table

        if not self.connector.relation_exists(self.object_name):
            raise DatasetNotFoundError(dataset=self.object_name, connector="TABLE")
        if self.connector.is_materialized_view(self.object_name):
            raise UnsupportedSyntaxError(
                f"'{self.object_name}' is a materialized view, not a table; use "
                "'**SHOW CREATE MATERIALIZED VIEW**'."
            )

        return render_create_table(
            self.object_name,
            self.connector.relation_schema(self.object_name),
            relationships=self.connector.list_relationships(self.object_name),
            unique_keys=self.connector.list_unique_keys(self.object_name),
            cluster_columns=self.connector.cluster_by_columns(self.object_name),
            properties=self._table_properties(),
        )

    def _table_properties(self):
        """The table's properties, or none when its connector keeps none."""
        try:
            return self.connector.relation_properties(self.object_name)
        except NotImplementedError:
            return {}

    def _materialized_view_statement(self):
        from opteryx.models.create_statement import render_create_materialized_view

        if not self.connector.is_materialized_view(self.object_name):
            raise DatasetNotFoundError(dataset=self.object_name, connector="MATERIALIZED VIEW")
        return render_create_materialized_view(
            self.object_name,
            self.connector.materialized_view_definition(self.object_name),
            self.connector.relation_schema(self.object_name),
        )

    def _task_statement(self):
        from opteryx.models.create_statement import render_create_task

        if not self.connector.is_task(self.object_name):
            raise DatasetNotFoundError(dataset=self.object_name, connector="TASK")
        return render_create_task(
            self.object_name, self.connector.task_definition(self.object_name)
        )

    def _trigger_statement(self):
        from opteryx.models.create_statement import render_create_trigger

        trigger = next(
            (
                t
                for t in self.connector.list_triggers(self.object_name)
                if t.get("name") == self.trigger_name
            ),
            None,
        )
        if trigger is None:
            raise DatasetNotFoundError(dataset=self.trigger_name, connector="TRIGGER")

        return render_create_trigger(
            self.trigger_name,
            self.object_name,
            trigger.get("target-task") or trigger.get("target-view"),
            trigger.get("event-kind") or "commit",
            schedule=trigger.get("schedule"),
            time_zone=trigger.get("time-zone"),
            window_source=trigger.get("window-source"),
            created_by=trigger.get("created-by"),
            runs_as=trigger.get("runs-as"),
            suspended=trigger.get("suspended-at-ms") is not None,
            minimum_interval_seconds=trigger.get("minimum-interval-seconds"),
        )

    def execute(self, morsel):
        # Static dispatch on an object type the planner has already reduced to
        # one of five spellings - an unknown one cannot reach here.
        _STATEMENT_BUILDERS = {
            "TABLE": self._table_statement,
            "VIEW": self._view_statement,
            "MATERIALIZED VIEW": self._materialized_view_statement,
            "TASK": self._task_statement,
            "TRIGGER": self._trigger_statement,
            "PROPERTY GRAPH": self._property_graph_statement,
        }
        create_statement = _STATEMENT_BUILDERS[self.object_type]()

        # TABLE/VIEW/MATERIALIZED VIEW/TASK are named by object_name alone; a
        # trigger is named per holder, so the label is "<trigger> ON <holder>",
        # the same way DROP/ALTER TRIGGER name it in SQL.
        label = (
            f"{self.trigger_name} ON {self.object_name}"
            if self.object_type == "TRIGGER"
            else self.object_name
        )

        vectors = [
            vector_from_sequence([label], dtype=_draken_native.DrakenType.VARCHAR),
            vector_from_sequence([create_statement], dtype=_draken_native.DrakenType.VARCHAR),
        ]
        morsel = Morsel.from_vectors([label, "create_statement"], vectors)
        yield morsel
