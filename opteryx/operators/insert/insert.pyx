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
Insert Node

Streaming sink: consumes morsels from a child sub-plan, coalesces them into
row groups of streaming, target-sized data files (DataFileStream - never a file
per batch), then commits a single snapshot when EOS is received.
"""

from typing import Generator, Optional

# EOS sentinel in scope as _EOS_SENTINEL via the umbrella unit.
from opteryx.constants import QueryStatus
from opteryx.exceptions import md_code
from opteryx.models import NonTabularResult
from opteryx.models import QueryProperties
from opteryx.models import row_count_phrase
from opteryx.models import rows_message
from opteryx.types.schema import text_indexes

# BasePlanNode and Morsel in scope via _operators.pyx include (the latter
# cimported there from draken.morsels.morsel).

class InsertNode(BasePlanNode):
    def __init__(self, properties: QueryProperties, step):
        BasePlanNode.__init__(self, properties, step, step.columns, step.pre_update_columns)
        self.relation_name: str = step.relation_name
        self.connector = step.connector
        self.target_schema = step.target_schema
        self.column_mapping = step.column_mapping
        self.target_column_names = step.target_column_names

        self.create_target = bool(step.create_target)
        self.is_replace = bool(step.is_replace)
        self.is_noop = bool(step.is_noop)

        # CREATE MATERIALIZED VIEW: after the CTAS write commits, the target
        # is registered as an MV with its defining SQL (re-rendered from the
        # stashed AST) and the source tables the binder extracted.
        self.is_materialized_view = bool(step.is_materialized_view)
        self.defining_query = step.defining_query
        self.source_tables = step.source_tables

        # REFRESH MATERIALIZED VIEW desugars to a CoRTAS carrying this flag. It
        # is what lets the operator stamp the view's refresh state on success:
        # the worker only ever stamps trigger-fired refreshes, so without it a
        # manual refresh - the documented recovery path after a failed one -
        # would succeed while leaving `last-refreshed-at-ms` reading as though
        # it had never run.
        self.is_refresh = bool(step.is_refresh)

        # The provenance receipt and its producer, settled by the binder off
        # the bound Scan nodes (see `_read_sources` there). Passed to the
        # connector beside `author`; the connector decides what the store
        # accepts. `[]` here is an assertion the statement read no catalog
        # relation, and only the binder's walk may make it.
        # The connector API takes a list (None: not recorded); step lists are tuples.
        self.read_sources = None if step.read_sources is None else list(step.read_sources)
        self.produced_by = step.produced_by

        self._total_rows = 0
        self.result: Optional[NonTabularResult] = None

        # The embedding column, when the target has one (binder/relation.py
        # _embedding_fill): the native fill, and the plan whose rows seed its
        # carry-forward map - run by serial_engine before the first row is written.
        self.carry_plan = None
        embedder = None
        self._embedding_properties = None
        if step.embedding_fill is not None:
            from draken.ops.kernels._kernel_registry import lookup_kernel
            from opteryx.compiled.vector_ops.vector_ops import EmbeddingFill

            dimensions = step.embedding_fill[2]
            self._embedding_properties = {
                "embedding_column": step.embedding_fill[0],
                "embedding_identity": step.embedding_fill[3],
            }
            self.carry_plan = step.embedding_fill[4]
            embed_fn, _ = lookup_kernel("draken_embed")
            embedder = EmbeddingFill(dimensions, embed_fn)
        self._embedder = embedder

        # Rows become row groups of streaming, target-sized files - see
        # DataFileStream for the shape and for why never a file per batch.
        self._stream = DataFileStream(
            self.connector,
            self.relation_name,
            coalesce_rows=step.write_coalesce_rows,
            # A CTAS creating a relation that does not exist yet is the one
            # write whose target the store cannot look up while the files are
            # streaming - `create_relation` below runs only once they are all
            # durable. So the store is handed the schema it is about to be
            # created with, and derives from that what it would have read.
            # Every other write here has a registered target: a replace, and an
            # INSERT, both land on a relation that already exists.
            pending_schema=(
                self.target_schema if self.create_target and not self.is_replace else None
            ),
            embedding=step.embedding_fill,
            embedder=embedder,
            column_order=(
                None if self.target_schema is None
                else [c.name for c in self.target_schema.columns]
            ),
            text_indexes=() if self.target_schema is None else text_indexes(self.target_schema),
            schema=self.target_schema,
        )

    def carry(self, morsel):
        """Feed the carry-forward map one morsel of the carry plan: (source, embedding)."""
        names = morsel.column_names
        self._embedder.carry(morsel._cxx_column(names[0]), morsel._cxx_column(names[1]))

    @property
    def name(self):
        return "Insert"

    @property
    def config(self):
        return f"insert into {self.relation_name}"

    @property
    def _author(self):
        """The session user this write is attributed to, or None when unauthenticated.

        None is passed through rather than substituted, so a store that requires
        attribution rejects the write instead of recording an invented identity.
        """
        from opteryx.variables import resolve

        return resolve("external_user", self.properties.variables, None) or None

    @property
    def _commit_message(self):
        """What the snapshot history should say this write WAS, or None to let
        the store describe it however it describes the mechanism.

        Only the two statements that own a materialized view have something to
        add: without this a view's history reads as a run of anonymous appends
        and overwrites, indistinguishable from someone writing the backing table
        by hand. The message carries no identity - `author` is the attribution,
        and a principal named here would be whoever wrote this line rather than
        whoever ran the statement.

        A refresh is told only THAT a refresh ran: which source changed is known
        to the service that fired the trigger and never reaches the engine, so
        the message claims no more than the engine knows.

        CREATE OR REPLACE over a view that already exists gets no message - it
        replaces contents rather than populating them, so "initial population"
        would be false, and the store's own replace wording is at least true.
        """
        if self.is_refresh:
            return "materialized view refreshed"
        if self.is_materialized_view and not self.is_replace:
            return "initial population of materialized view"
        return None

    def _receipt(self):
        """What this statement did, named as the STATEMENT the reader wrote.

        One node serves INSERT, CTAS, CREATE MATERIALIZED VIEW and REFRESH, and
        they are four different sentences: "1,000 rows inserted into `x`" is
        true of all four and useful for only one. The flags already distinguish
        them for the commit message, so they distinguish the receipt too rather
        than a fifth field carrying the same fact.
        """
        # The count half only - the branches below have already named the
        # relation, and repeating it reads as two relations ("created table `x`,
        # 4 rows written to `x`").
        rows = row_count_phrase(self._total_rows, "written")
        if self.is_refresh:
            return f"materialized view {md_code(self.relation_name)} refreshed, {rows}"
        if self.is_materialized_view:
            return f"created materialized view {md_code(self.relation_name)}, {rows}"
        if self.is_replace:
            return f"replaced {md_code(self.relation_name)}, {rows}"
        if self.create_target:
            return f"created table {md_code(self.relation_name)}, {rows}"
        return rows_message(self._total_rows, "inserted", self.relation_name, preposition="into")

    def _push_impl(self, morsel):
        if self.is_noop:
            if morsel is _EOS_SENTINEL:
                self.result = NonTabularResult(
                    record_count=0,
                    status=QueryStatus.SQL_SUCCESS,
                    message=self._receipt(),
                )
            return

        if morsel is _EOS_SENTINEL:
            try:
                rows = self._stream.finish()
            except Exception:
                self._stream.abandon()
                raise
            # All files are durably written before any catalog mutation - a
            # mid-query failure above this point leaves the target relation
            # completely untouched, whether this is a fresh create or a replace.
            # A commit the store refuses removes the outputs before it raises.
            try:
                if self.is_materialized_view:
                    # A view the store can never register is refused HERE,
                    # before the commit, so nothing is published. Found only at
                    # registration, the refusal came after the backing table
                    # existed and left it behind as a plain table.
                    self.connector.validate_materialized_view(
                        self.relation_name, self.source_tables
                    )
                if self.is_replace:
                    self.connector.replace_relation(
                        self.relation_name, self.target_schema, rows,
                        author=self._author,
                        commit_message=self._commit_message,
                        read_sources=self.read_sources,
                        produced_by=self.produced_by,
                    )
                elif self.create_target:
                    # Created where its files already are, when the store chose
                    # that location (see DataFileStream.pending_location). A
                    # CTAS that wrote no file has none, and the store picks.
                    # One publish: the table appears with its rows or not at all.
                    located = (
                        {} if self._stream.pending_location is None
                        else {"location": self._stream.pending_location}
                    )
                    # A copy of an indexed table is indexed too: the schema has the
                    # column, and these properties pin its embedder, in this one publish.
                    if self._embedding_properties is not None:
                        located["properties"] = self._embedding_properties
                    self.connector.create_relation_with_rows(
                        self.relation_name, self.target_schema, rows,
                        author=self._author,
                        commit_message=self._commit_message,
                        read_sources=self.read_sources,
                        produced_by=self.produced_by,
                        **located,
                    )
                else:
                    self.connector.insert(
                        self.relation_name, rows, author=self._author,
                        read_sources=self.read_sources,
                        produced_by=self.produced_by,
                    )
            except Exception:
                self._stream.discard_outputs()
                raise
            if self.is_materialized_view:
                # Registration happens after the data commit, in the same
                # statement. A refusal the store could only make here (the
                # names-only rules were checked before the commit) fails the
                # statement, and a table this statement CREATED goes with it:
                # left behind it was a plain BASE TABLE under the view's name,
                # with no registration, that the next CREATE MATERIALIZED VIEW
                # then refused as an existing relation. A replace is not undone
                # - its previous contents are gone - and re-running CREATE OR
                # REPLACE MATERIALIZED VIEW repairs it.
                from opteryx.third_party import sqloxide

                defining_sql = sqloxide.ast_to_sql([{"Query": self.defining_query}])[0]
                try:
                    self.connector.register_materialized_view(
                        self.relation_name,
                        defining_sql,
                        self.source_tables,
                        author=self._author,
                    )
                except Exception as refusal:
                    if self.create_target and not self.is_replace:
                        try:
                            self.connector.drop_relation(
                                self.relation_name, if_exists=True, author=self._author
                            )
                        except Exception as cleanup:
                            # The refusal is the error the caller must see; the
                            # leftover is named beside it rather than hiding it.
                            refusal.add_note(
                                f"The backing table {self.relation_name} could not be "
                                f"removed and is left as a plain table: {cleanup}"
                            )
                    raise
            if self.is_refresh:
                # The refresh landed. Stamping here rather than in the worker
                # covers manual refreshes too - the worker only sees the
                # trigger-fired ones, and it is the failure path that needs it
                # (a refresh that dies cannot stamp its own state).
                self.connector.mark_materialized_view_refreshed(
                    self.relation_name, status="succeeded", author=self._author
                )
            self.result = NonTabularResult(
                record_count=self._total_rows,
                status=QueryStatus.SQL_SUCCESS,
                message=self._receipt(),
            )
            return

        if self.column_mapping is not None and self.target_column_names is not None:
            morsel = self._align_morsel(morsel)

        self._total_rows += len(morsel)
        try:
            self._stream.push(morsel)
        except Exception:
            self._stream.abandon()
            raise

    def _align_morsel(self, morsel):
        """Reorder columns to target-schema order and rename to target names.

        ``self.column_mapping[src_idx] = target_schema_idx``.
        """
        from opteryx.exceptions import InvalidInternalStateError

        n_target = len(self.target_column_names)
        src_for_target = [-1] * n_target
        for src_idx, tgt_idx in enumerate(self.column_mapping):
            src_for_target[tgt_idx] = src_idx
        if any(s < 0 for s in src_for_target):
            raise InvalidInternalStateError("INSERT column mapping is incomplete")

        source_names = morsel.column_names  # list[bytes]
        ordered_source_names = [source_names[s] for s in src_for_target]
        morsel = morsel.select(ordered_source_names)
        morsel = morsel.rename([n.encode("utf-8") if isinstance(n, str) else n
                                 for n in self.target_column_names])
        return morsel
