# cython: language_level=3
# cython: boundscheck=False
# cython: wraparound=False

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Compaction Commit Node

The sink half of OPTIMIZE. Everything below it is an ordinary plan - a scan
pinned to the selected files, sorted when the plan is sort-aware - so this node
does only what the plan cannot: write the rewritten rows out, and swap them for
the files they replace in ONE snapshot.

Rows go through DataFileStream: row groups of streaming, target-sized files,
never a file per batch - see that module for why, and for the production
failure that made it so. What is particular to this sink: the ordering claim
(the sort-aware plan's primary key), the "storage" write profile (bytes a
compaction writes are read many times), and the whole-file retirement.

The whole pass holds the dataset's maintenance lease, claimed with the first rows.

Every data file is durably written before any catalog mutation, so a failure
before the commit leaves the relation completely untouched. Outputs are
removed when the commit refuses: only the writer knows their paths, and getting
this wrong is what leaked one orphaned output per timed-out pass under the
previous implementation.
"""

from typing import Optional

from opteryx.exceptions import md_code


class CompactionCommitNode(BasePlanNode):
    def __init__(self, properties: QueryProperties, step):
        BasePlanNode.__init__(self, properties, step, step.columns, step.pre_update_columns)
        self.relation_name: str = step.relation_name
        self.connector = step.connector
        # Manifest paths this pass replaces, stamped on the node by
        # CompactionPlanningStrategy. Empty means selection found nothing to do,
        # which is a successful no-op rather than a commit of nothing.
        self.retired_files = list(step.retired_files or [])
        # The snapshot selection was planned against. The catalog refuses the
        # commit if the relation has moved since, so a concurrent writer's work
        # is never erased by a pass that started before it landed.
        self.baseline_snapshot_id = step.baseline_snapshot_id
        self.baseline_schema_id = step.baseline_schema_id
        # The ordering claim written into every output row group - the primary
        # sort column for a sort-aware plan, None for a brute one. Stamped by
        # CompactionPlanningStrategy, which is the only thing that knows which
        # rule fired.
        self.sorted_by: Optional[str] = step.sorted_by
        self.result: Optional[NonTabularResult] = None
        self._lease = None
        self._text_indexes = step.text_indexes or ()
        # Per file the scan lists, (first row id, sequence number), when this relation's
        # rows keep an id as they move (constants/row_identity.py). Else None.
        self._row_lineage = step.row_lineage

        self._stream = DataFileStream(
            self.connector,
            self.relation_name,
            coalesce_rows=step.write_coalesce_rows,
            sorted_by=self.sorted_by,
            write_profile="storage",
            # Footer keys only: compaction carries the embedding column, never embeds.
            embedding=step.embedding_fill,
        )

    @property
    def name(self):  # pragma: no cover
        return "Compaction Commit"

    @property
    def config(self):  # pragma: no cover
        return f"{self.relation_name}, {len(self.retired_files)} files retired"

    @property
    def _author(self):
        from opteryx.variables import resolve

        return resolve("external_user", self.properties.variables, None) or None

    def _release_lease(self):
        if self._lease is not None:
            lease, self._lease = self._lease, None
            return lease.release()
        return True

    def _vacuum(self):
        """Remove the files the relation's current snapshot no longer references,
        on a connector that does that as part of OPTIMIZE; the statement-message
        suffix saying what was removed, or "" on one that does not."""
        if not self.connector.vacuums_on_optimize(self.relation_name):
            return ""
        removed = self.connector.vacuum_relation(self.relation_name)
        return (
            f"; removed {removed['data']:,} data, {removed['manifests']:,} manifest, "
            f"{removed['snapshots']:,} snapshot and {removed['tmp']:,} temporary file(s)"
        )

    def _fill_text_indexes(self, morsel):
        """Index every row of a pass over files written before a text index existed
        (CompactionPlanningStrategy says which indexes); any other pass carries the words."""
        from opteryx.compiled.vector_ops.vector_ops import index_terms

        for source, column in self._text_indexes:
            names = morsel.column_names
            morsel = morsel.select([n for n in names if n != column.encode()])
            morsel.append_vector(column, index_terms(morsel._cxx_column(source)))
            morsel = morsel.select(names)
        return morsel

    def _carry_row_lineage(self, morsel):
        """The rows with the id and the sequence number each already had, and without the
        columns that say where it was read from."""
        from opteryx.constants.row_identity import ROW_IDENTITY_COLUMNS
        from opteryx.constants.row_identity import ROW_LINEAGE_COLUMNS

        cdef list names = morsel.column_names
        cdef list at = [names.index(c.encode()) for c in ROW_LINEAGE_COLUMNS + ROW_IDENTITY_COLUMNS]
        cdef cppvector[int64_t] first_row_ids = [first for first, _ in self._row_lineage]
        cdef cppvector[int64_t] sequences = [sequence for _, sequence in self._row_lineage]
        cdef size_t row_id = at[0], sequence_at = at[1], file_at = at[2], ordinal_at = at[3]
        cdef shared_ptr[CxxMorsel] arrived = morsel_to_cxx(<Morsel>morsel)
        cdef shared_ptr[CxxMorsel] filled
        cdef ErrCtx err
        with nogil:
            filled = fill_row_lineage(arrived, first_row_ids, sequences, row_id, sequence_at,
                                      file_at, ordinal_at, err)
        if err.code != 0:
            raise RuntimeError(f"Compaction Commit: {self.relation_name}: {err.msg.decode()}")
        return cxx_to_morsel(filled)

    def _push_impl(self, morsel):
        if self._lease is None and self.retired_files:
            # Claimed with the first rows, before any output is written: another holder
            # refuses this compaction loudly, and none can start while this runs.
            self._lease = self.connector.claim_compaction_lease(
                self.relation_name, f"OPTIMIZE TABLE by {self._author}"
            )
        if morsel is not _EOS_SENTINEL:
            try:
                if self._row_lineage is not None:
                    morsel = self._carry_row_lineage(morsel)
                self._stream.push(self._fill_text_indexes(morsel))
            except Exception:
                self._stream.abandon()
                self._release_lease()
                raise
            return

        try:
            rows = self._stream.finish()
        except Exception:
            self._stream.abandon()
            self._release_lease()
            raise

        if not self.retired_files:
            if rows:
                # Rows arrived for a pass that retires nothing: the scan was
                # not narrowed to the selection. Committing would duplicate
                # every row; a quiet success would hide the planner bug.
                self._stream.discard_outputs()
                raise RuntimeError(
                    f"Compaction Commit: {self.relation_name} wrote "
                    f"{len(rows)} file(s) but retires none"
                )
            # Selection found nothing worth rewriting. A pass that did no
            # work is a success, and committing a snapshot describing
            # nothing would be a lie about what happened.
            #
            # The vacuum still runs: it is not a consequence of compacting, it is
            # what OPTIMIZE does on a relation that `vacuums_on_optimize`, and
            # the files a TRUNCATE or a REPLACE orphaned are exactly the ones a
            # pass with nothing to compact would otherwise never reclaim.
            self.result = NonTabularResult(
                record_count=0,
                status=QueryStatus.SQL_SUCCESS,
                message=f"nothing to compact in {md_code(self.relation_name)}{self._vacuum()}",
            )
            return

        try:
            self.connector.compaction_commit(
                self.relation_name,
                rows,
                self.retired_files,
                author=self._author,
                baseline_snapshot_id=self.baseline_snapshot_id,
                baseline_schema_id=self.baseline_schema_id,
            )
        except Exception:
            # The outputs are unreferenced by anything now, and only this
            # node knows their paths. Remove them before the error leaves,
            # then let it leave - a refused commit is a real failure and
            # must not be reported as a quiet no-op.
            self._stream.discard_outputs()
            self._release_lease()
            raise
        if not self._release_lease():
            raise RuntimeError(
                f"Compaction Commit: {self.relation_name} committed, but its maintenance lease had "
                "expired and been claimed again before it finished."
            )

        # Run after the commit, so the files this pass just retired are among the
        # ones removed. A failure here raises: the compaction is committed, the
        # statement is not reported as a success.
        vacuumed = self._vacuum()

        # Files, not rows. The count this statement is measured by is how many
        # objects the relation is now made of - that is what OPTIMIZE was run to
        # change - and calling them rows would report the one number a
        # compaction never moves.
        self.result = NonTabularResult(
            record_count=len(rows),
            status=QueryStatus.SQL_SUCCESS,
            message=(
                f"{len(rows):,} file(s) written to {md_code(self.relation_name)}, "
                f"{len(self.retired_files):,} retired{vacuumed}"
            ),
        )
