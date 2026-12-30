# cython: language_level=3

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Data File Stream

Row groups in, target-sized data files out. The one place every writing sink
(INSERT / CTAS, MERGE, OPTIMIZE) turns a morsel stream into files, so the shape
of what lands in storage is decided once:

  - the batcher coalesces arriving morsels into row-group-sized (65,536-row,
    rugo's DEFAULT_ROWS_PER_ROW_GROUP - the engine's measured best morsel
    size), byte-bounded batches (rows AND projected string-arena bytes - a row
    ceiling alone let a wide-row batch overflow Morsel.combine's uint32 arena
    in production);
  - each batch is ONE parquet row group of the OPEN file, written through the
    connector's streaming writer, which lays row groups out in column-major
    blocks of four (docs/PARQUET_GROUPED_COLUMN_MAJOR_DESIGN.md);
  - the file is closed and the next opened once its uncompressed size crosses
    `target_file_bytes` - TARGET_SIZE_BYTES, the size compaction's selection
    measures files against, in the same unit, so what a write produces is what
    a later OPTIMIZE leaves alone. A file may therefore end mid-block; a
    partial last block is legal and costs only a smaller fetch unit for its
    last rows.

⛔ Never a file per batch. That is what every sink did before this class: a
stream of 262,144-row batches through `write_morsel` was a stream of
262,144-row FILES, every one below the compaction sub-floor. INSERT and CTAS
manufactured the small-file problem and OPTIMIZE rewrote it into the same
shape nightly ("Compaction: 43 files -> 43 files", in production).

Failure leaves nothing behind. `abandon` aborts the open file (its upload never
becomes an object) and removes the files already closed; `discard_outputs`
removes the closed files after a commit the store refused. Both are
best-effort, because the failure that brought the caller here is the one worth
raising - what survives is an orphan the storage sweep can find.
"""

from rugo.parquet import DEFAULT_ROWS_PER_ROW_GROUP


def _type_chain(column):
    """A schema column's declared type as typed_null_columns.hpp takes it."""
    from opteryx.managers.execution.compiler import _element_chain
    from opteryx.managers.execution.compiler import _logical_tuple

    declared = column.column_type
    if declared is None or declared.physical is None:
        return []
    own = (int(declared.physical.value),) + (_logical_tuple(declared) or (0, 0, 0, 0, 0))
    return list(own) + _element_chain(declared)


class DataFileStream:
    def __init__(
        self,
        connector,
        relation_name,
        coalesce_rows=None,
        sorted_by=None,
        write_profile="fast",
        pending_schema=None,
        embedding=None,
        embedder=None,
        column_order=None,
        carry_text_column=None,
        text_indexes=(),
        schema=None,
    ):
        self.connector = connector
        # A table with an embedding column (RAG_EMBEDDING_COLUMN_DESIGN.md): `embedding`
        # is the binder's (source, column, dimensions, identity, carry plan), and every
        # file this stream writes says in its footer which embedder made its vectors.
        # `embedder` (an EmbeddingFill) fills the column for each row group, which is
        # then put in `column_order`, the relation's; None when the rows already carry
        # their vectors (compaction). `carry_text_column`: the rows arrive WITH the
        # column holding each row's OLD vector, and this column holding its OLD text
        # (MERGE / UPDATE); the pairs seed the carry map, then both are replaced.
        self.key_value_metadata = None
        self._embedder = embedder
        self._column_order = column_order
        self._carry_text_column = carry_text_column
        # (text column, index column) pairs: each index column is filled with the words of
        # its text, for every row written. Empty for compaction, which
        # carries the column and fills only what lacks it.
        self._text_indexes = text_indexes
        self._embedding_source = None
        self._embedding_column = None
        if embedding is not None:
            self._embedding_source, self._embedding_column, _, identity, _ = embedding
            self.key_value_metadata = {
                "opteryx.embedding.source": self._embedding_source,
                "opteryx.embedding.identity": identity,
                "opteryx.embedding.chunking": "none",
            }
        # The relation's declared types by column name, given to the untyped NULL columns
        # that arrive. None for compaction, whose rows come typed from files.
        self._declared = {} if schema is None else {
            c.name.encode(): _type_chain(c) for c in schema.columns
        }
        self.relation_name = relation_name
        # The schema the target is ABOUT to be created with, for a sink whose
        # relation does not exist yet (CTAS) - None for every write to one that
        # does. Passed straight through to each writer this stream opens; see
        # Writable.open_data_file_writer for what a store does with it.
        self.pending_schema = pending_schema
        # Where a store that chooses a pending relation's location put the first
        # file (its writer's `.location`), handed back for every later file and
        # to `create_relation` - so they agree without the store remembering.
        # None until a file is opened, and for a store that reports none.
        self.pending_location = None
        # The ordering claim written into every row group - the caller's
        # assertion that the rows it pushes are ordered on that column. None
        # unless the rows really are (a sort-aware OPTIMIZE); never verified.
        self.sorted_by = sorted_by
        self.write_profile = write_profile
        from opteryx.planner.compaction.constants import TARGET_SIZE_BYTES

        self.target_file_bytes = TARGET_SIZE_BYTES
        # Clamped to the writer's row-group size: a batch IS a row group, and a
        # larger row group than the measured best is a worse morsel for every
        # later read, so a SET past the ceiling gets the ceiling.
        rows = DEFAULT_ROWS_PER_ROW_GROUP if coalesce_rows is None else int(coalesce_rows)
        self.coalesce_rows = min(rows, DEFAULT_ROWS_PER_ROW_GROUP)
        self._batcher = MorselBatcher(self.coalesce_rows)
        self._writer = None
        self.rows = []   # one native file row per closed file

    def push(self, morsel):
        """Buffer a morsel by REFERENCE; write whole batches as they fill.

        References only, never an incremental concat per arrival: concatenating
        into a live accumulator re-copies the growing buffer on every morsel,
        which is quadratic in the number of morsels.
        """
        if self._declared:
            morsel = self._typed(morsel)
        for batch in self._batcher.push(morsel):
            self._write_batch(batch)

    def _typed(self, morsel):
        """The morsel with its untyped NULL columns given their declared types. Before
        the batcher: it joins morsels, and a column must have one type in all of them."""
        cdef cppvector[cppvector[int]] declared = [
            self._declared.get(name, []) for name in morsel.column_names
        ]
        cdef shared_ptr[CxxMorsel] arrived = morsel_to_cxx(<Morsel>morsel)
        cdef shared_ptr[CxxMorsel] typed
        cdef ErrCtx err
        with nogil:
            typed = type_null_columns(arrived, declared, err)
        if err.code != 0:
            raise ValueError(f"{self.relation_name}: {err.msg.decode()}")
        return morsel if typed == arrived else cxx_to_morsel(typed)

    def finish(self):
        """Write what the batcher holds, close the open file, and return every
        closed file as one batch of native file rows."""
        from opteryx.compiled.planner.native_manifest import concat_rows

        for batch in self._batcher.finish():
            self._write_batch(batch)
        self._close_writer()
        return concat_rows(self.rows)

    def abandon(self):
        """A failure landed mid-stream: leave nothing behind."""
        if self._writer is not None:
            writer, self._writer = self._writer, None
            try:
                writer.abort()
            except Exception:  # noqa: BLE001 - storage boundary, see module docstring
                pass
        self.discard_outputs()

    def discard_outputs(self):
        """Remove every closed file. For after a commit the store refused."""
        for row in self.rows:
            for path in row.file_paths():
                try:
                    self.connector.delete_data_file(self.relation_name, path)
                except Exception:  # noqa: BLE001 - storage boundary, see module docstring
                    pass
        self.rows = []

    def _write_batch(self, batch):
        if self._embedder is not None or self._text_indexes:
            from opteryx.compiled.vector_ops.vector_ops import index_terms

            if self._carry_text_column is not None:
                self._embedder.carry(
                    batch._cxx_column(self._carry_text_column),
                    batch._cxx_column(self._embedding_column),
                )
            filled = [column for _, column in self._text_indexes]
            if self._embedder is not None:
                filled.append(self._embedding_column)
            batch = batch.select([n for n in self._column_order if n not in filled])
            if self._embedder is not None:
                batch.append_vector(
                    self._embedding_column,
                    self._embedder.fill(batch._cxx_column(self._embedding_source)),
                )
            for source, column in self._text_indexes:
                batch.append_vector(column, index_terms(batch._cxx_column(source)))
            batch = batch.select(self._column_order)
        if self._writer is None:
            # Only sent once a writer has reported one: a connector written
            # before the parameter existed never sees it.
            located = (
                {} if self.pending_location is None
                else {"pending_location": self.pending_location}
            )
            if self.key_value_metadata is not None:
                located["key_value_metadata"] = self.key_value_metadata
            self._writer = self.connector.open_data_file_writer(
                self.relation_name,
                sorted_by=self.sorted_by,
                sorted_descending=False,
                write_profile=self.write_profile,
                pending_schema=self.pending_schema,
                **located,
            )
            if self.pending_schema is not None and self.pending_location is None:
                self.pending_location = getattr(self._writer, "location", None)
        self._writer.write_row_group(batch)
        if self._writer.uncompressed_size_in_bytes >= self.target_file_bytes:
            self._close_writer()

    def _close_writer(self):
        if self._writer is None:
            return
        writer, self._writer = self._writer, None
        self.rows.append(writer.close())
