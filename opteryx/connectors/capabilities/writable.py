# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Marker mixin for connectors that support DDL/DML operations.
"""

from dataclasses import dataclass
from typing import Dict, List, Optional


@dataclass(frozen=True)
class EgressRefusal:
    """One source workspace refusing to let a copy of its data leave it.

    The engine's own type, built at the connector boundary from whatever the
    backing store reports - so a store's representation never travels into the
    engine, the same way `ViewDefinition` and `Manifest` are the engine's.

    Carries the remediation separately from the message because a caller
    composing several refusals wants to list what has to change without
    repeating a full sentence per workspace.
    """

    workspace: str
    remediation: str
    message: str


class Writable:
    """Marker mixin: connector supports DDL/DML.

    Connectors mixing this in must implement all methods below.
    The binder uses isinstance(connector, Writable) to gate CREATE / INSERT /
    DROP / TRUNCATE / CREATE OR REPLACE.
    """

    # Whether `replace_relation` can change the relation's schema, not just its
    # data. False by default: most write targets have no schema-evolution
    # primitive to fall back on (e.g. the catalog connector - see
    # relation_column_names), so REPLACE with a differently-shaped SELECT is
    # rejected at bind time rather than failing partway through a write.
    supports_schema_evolution_on_replace: bool = False

    def create_relation(
        self,
        relation_name: str,
        schema: "RelationDescriptor",
        author: Optional[str] = None,
        location: Optional[str] = None,
    ) -> None:
        """Create a new relation (table) with the given schema.

        Args:
            relation_name: Fully-qualified relation name (e.g., "schema.table")
            schema: RelationDescriptor defining the table structure
            author: session user this creation is attributed to. A store with no
                attribution concept ignores it; a store that requires one rejects
                None rather than inventing an identity.
            location: where a CTAS's data files were already written - the
                `.location` its pending writers reported. Only ever passed when a
                writer reported one, so a store whose writers report none never
                receives it.

        Raises:
            ValueError: If relation already exists
        """
        raise NotImplementedError

    def create_relation_with_rows(
        self,
        relation_name: str,
        schema: "RelationDescriptor",
        rows: "NativeManifest",
        author: Optional[str] = None,
        location: Optional[str] = None,
        commit_message: Optional[str] = None,
        read_sources: Optional[List[dict]] = None,
        produced_by: Optional[str] = None,
        properties: Optional[Dict[str, str]] = None,
    ) -> None:
        """Create a relation and commit `rows` as its first snapshot in ONE
        atomic publish (CREATE TABLE ... AS): the relation either appears with
        its data or does not appear at all. `create_relation` then `insert` is
        two commits, and a failure between them leaves an empty, visible
        relation whose name a retry finds taken.

        Arguments are those of `create_relation` and `insert`, and `properties`: the
        `embedding_column` and `embedding_identity` of a table whose schema has an
        embedding column (see `declare_embedding_column`), set in the same publish. Only
        passed for such a table.

        Raises:
            ValueError: If relation already exists
        """
        raise NotImplementedError

    def drop_relation(
        self, relation_name: str, if_exists: bool = False, author: Optional[str] = None
    ) -> None:
        """Drop a relation.

        Args:
            relation_name: Fully-qualified relation name
            if_exists: If True, do not raise error if relation doesn't exist
            author: session user the drop is attributed to. A catalog that
                tombstones the dropped relation records this as the dropper.

        Raises:
            ValueError: If relation doesn't exist and if_exists is False
        """
        raise NotImplementedError

    def truncate_relation(self, relation_name: str, author: Optional[str] = None) -> None:
        """Remove all rows from a relation.

        Args:
            relation_name: Fully-qualified relation name
            author: session user this truncation is attributed to (see create_relation)

        Raises:
            ValueError: If relation doesn't exist
        """
        raise NotImplementedError

    def relation_exists(self, relation_name: str) -> bool:
        """Check if a relation exists.

        Args:
            relation_name: Fully-qualified relation name

        Returns:
            True if relation exists, False otherwise
        """
        raise NotImplementedError

    def open_data_file_writer(
        self,
        relation_name: str,
        sorted_by: Optional[str] = None,
        sorted_descending: bool = False,
        write_profile: str = "fast",
        pending_schema=None,
        pending_location: Optional[str] = None,
        key_value_metadata: Optional[Dict[str, str]] = None,
    ):
        """Open ONE new data file for `relation_name`, to be written a row
        group at a time and registered by a later commit.

        `key_value_metadata` is written into the file's footer verbatim
        (`opteryx.embedding.*` for a table with an embedding column, RAG design
        §4.2); None writes none.

        Called before the relation is created/replaced in the store (see
        `create_relation`/`replace_relation`, deferred to EOS for atomicity) -
        a connector's write target for this must not depend on the relation
        already being registered there.

        `pending_schema` is how a store that cannot honour that on its own is
        told what it needs. A CTAS target does not exist in ANY form yet: a
        store that derives a relation's write location or its column ids from
        its registered entry has nothing to read, and asking it to read one
        anyway is how this failed - `DatasetNotFound` naming the table being
        created. So the CTAS sink passes the schema the relation is about to be
        created with, and a store that needs it derives both from that instead,
        by the same rules its create will use. It is None for every write to a
        relation that already exists (INSERT, MERGE, OPTIMIZE, CREATE OR
        REPLACE over an existing relation), and a store with nothing to derive
        - one whose layout follows from the name, like a directory on disk -
        ignores it.

        A store that chooses a not-yet-created relation's location itself (the
        catalog mints one per dataset) reports it on the handle as `.location`.
        The sink hands it back as `pending_location` for every later file of the
        statement and to `create_relation(location=...)`, so all of them agree
        without the store having to remember. It is only passed when a handle
        reported one.

        `write_profile` is "fast" (ingest and CTAS: the caller is waiting on
        the write) or "storage" (a rewrite that is read many times, so it may
        pay more at write time - OPTIMIZE).

        The handle returned has:
            write_row_group(morsel)      encode + stream one row group
            uncompressed_size_in_bytes   running total, in the manifest's unit,
                                         so a caller can roll files at a target
            close() -> NativeManifest    finish the file; it comes back as a
                                         native file row (a one-file
                                         NativeManifest carrying the file's
                                         statistics), so the commit does not
                                         read the file back
            abort()                      discard the file; no object remains

        `sorted_by` is the caller's claim that every row group it will write is
        ordered on that column - written into the file for readers to trust,
        never verified here. Pass it only when the rows really are sorted.

        This is the ONLY way a sink writes data: the per-morsel `write_morsel`
        it replaced wrote one file per call, so a stream of 262,144-row batches
        through it was a stream of 262,144-row files - the shape OPTIMIZE
        exists to remove. See operators/data_file_stream.
        """
        raise NotImplementedError(f"{self.__class__.__name__} cannot stream data files")

    def delete_data_file(self, relation_name: str, file_path: str) -> None:
        """Remove one data file a sink of THIS session wrote and could not
        commit - a refused commit or a failure mid-stream. Takes a path the
        caller just wrote and removes it; deliberately not a general delete.
        """
        raise NotImplementedError(f"{self.__class__.__name__} cannot remove data files")

    def insert(
        self,
        relation_name: str,
        rows: "NativeManifest",
        author: Optional[str] = None,
        commit_message: Optional[str] = None,
        read_sources: Optional[List[dict]] = None,
        produced_by: Optional[str] = None,
    ) -> None:
        """Commit pre-written data files into a new snapshot, appending to
        whatever the relation already contains.

        Caller must have already written parquet files into the relation
        folder.

        Args:
            relation_name: Fully-qualified relation name
            rows: the files to commit - one batch of native file rows (the
                data file writers' `close()` results, concatenated)
            author: session user this append is attributed to (see create_relation)
            commit_message: what the reader of the snapshot history should be
                told this append WAS. Carries no identity - attribution is
                `author`'s job, and a message that named a principal would
                record whoever wrote the code, not whoever ran the statement.
                None means the statement has nothing to add beyond the
                mechanism, and the store describes it however it describes any
                append.

            read_sources: THE PROVENANCE RECEIPT - every catalog relation the
                statement read, as `{dataset, snapshot-id, resolved-by}` with
                the dataset fully qualified, or `[]` for a statement that read
                no catalog relation (INSERT ... VALUES). The binder derives it
                from the bound Scan nodes; nothing at commit time can. `None`
                means "not reported" and the catalog treats it as a defect
                (alerted, audited, swept), so a Writable that reaches a catalog
                passes what it was given, never a default of its own.
            produced_by: `task:<name>` for a statement an EXECUTE expanded,
                `view:<name>` for a materialized view's population or refresh,
                None for a hand-run statement. Names the definition the
                commit's receipt should be checked against.

        Raises:
            ValueError: If relation doesn't exist
            ConcurrentModificationError: If relation was modified concurrently
        """
        raise NotImplementedError

    def merge_commit(
        self,
        relation_name: str,
        rows: "NativeManifest",
        delete_positions: "Dict[str, List[int]]",
        author: Optional[str] = None,
        commit_message: Optional[str] = None,
        operation: str = "merge",
        read_sources: Optional[List[dict]] = None,
        produced_by: Optional[str] = None,
        *,
        baseline_snapshot_id: Optional[int],
        baseline_schema_id: Optional[str] = None,
    ) -> None:
        """Commit pre-written data files AND row-level deletes as ONE snapshot.

        The write half of MERGE. A merge replaces a row by marking its old
        ordinal deleted and appending the replacement, so the two halves must
        share a snapshot: a reader that observed the append without the delete
        would see the row twice, and the delete without the append would see it
        not at all. `insert` cannot express this - its snapshot marks nothing
        deleted - which is why this is a separate method rather than a flag.

        Caller must have already written parquet files into the relation
        folder, exactly as for `insert`.

        Args:
            relation_name: Fully-qualified relation name
            rows: native file rows for the files to register. May be empty
                for a merge whose every arm deleted.
            delete_positions: data-file path -> file-local, zero-based row
                ordinals in physical row order. Paths are as they appear in the
                relation's CURRENT manifest. May be empty for a merge whose
                every arm inserted.
            author: session user this merge is attributed to (see create_relation)
            commit_message: what the snapshot history should say this merge WAS,
                or None to let the store describe the mechanism (see `insert`).
            operation: which STATEMENT this commit is - "merge", "update" or
                "delete". UPDATE and DELETE are MERGE with a degenerate source
                and land here through this same method, so without this the
                history could not tell a reader which one ran. It changes
                nothing about what is committed. A store is free to reject a
                word it does not know.
            baseline_snapshot_id: the snapshot of the relation this statement read,
                None if it had none. The commit is refused if any commit since may
                have changed or removed rows.
            baseline_schema_id: the schema it read them under. A store that changes a
                column without a new snapshot refuses the commit if one it read has.

        Raises:
            ValueError: If the relation doesn't exist, both arguments are empty,
                a named path is not in the current manifest, or an ordinal is
                out of range for its file. Any of these aborts the whole commit -
                a merge never lands partially.
            ConcurrentModificationError: If relation was modified concurrently
        """
        raise NotImplementedError

    def replace_relation(
        self,
        relation_name: str,
        schema: "RelationDescriptor",
        rows: "NativeManifest",
        author: Optional[str] = None,
        commit_message: Optional[str] = None,
        read_sources: Optional[List[dict]] = None,
        produced_by: Optional[str] = None,
    ) -> None:
        """Atomically replace all of a relation's data with the given files,
        as a single new snapshot (CREATE OR REPLACE ... AS SELECT).

        `schema` must match the relation's current schema - this does not
        evolve schema. Never deletes the old data files; the old snapshot's
        files are simply no longer referenced by the new snapshot (the same
        lineage-preserving model `insert`'s append uses, not DROP's tombstone
        mechanism).

        Args:
            relation_name: Fully-qualified relation name
            schema: RelationDescriptor the new data conforms to (unchanged from current)
            rows: native file rows for the files that become the relation's entire contents
            author: session user this replace is attributed to (see create_relation)
            commit_message: what the reader of the snapshot history should be told
                this replace WAS. None means the statement has nothing to add
                beyond the mechanism, and the store describes it however it
                describes any replace.

        Raises:
            ValueError: If relation doesn't exist
        """
        raise NotImplementedError

    def is_materialized_view(self, relation_name: str) -> bool:
        """Whether the named relation is the backing table of a materialized view.

        False by default: most write targets have no materialized-view concept,
        and DROP TABLE's type guard must be able to ask this of any Writable
        connector without an error.

        Args:
            relation_name: Fully-qualified relation name

        Returns:
            True if the relation is a materialized view, False otherwise
        """
        return False

    def validate_materialized_view(
        self, relation_name: str, source_tables: "List[str]"
    ) -> None:
        """Refuse a materialized view this store could never register, BEFORE its
        backing table is written.

        CREATE MATERIALIZED VIEW writes the backing table and then registers it, so
        a rule that registration enforces fires after the table exists. Every rule
        that can be judged from the names alone belongs here instead: the insert
        operator calls this before it commits the CTAS, and a refusal leaves
        nothing behind. `register_materialized_view` should still enforce the same
        rules (call this from it), because it is the store's contract and not every
        caller validates first.

        Raises:
            ValueError: the view can never be registered.
        """
        return None

    def register_materialized_view(
        self,
        relation_name: str,
        sql: str,
        source_tables: "List[str]",
        author: Optional[str] = None,
    ) -> None:
        """Register an already-created relation as a materialized view.

        Called at the end of the CTAS write path (the backing table and its
        data already exist) with the defining SELECT as text and the catalog
        tables it reads - a refresh trigger lands on each source.

        Args:
            relation_name: Fully-qualified name of the (existing) backing table
            sql: the defining SELECT, as executable text
            source_tables: fully-qualified names of every catalog table the SELECT reads
            author: session user the registration is attributed to

        Raises:
            ValueError: If the backing table doesn't exist or a source is invalid
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support CREATE MATERIALIZED VIEW"
        )

    def drop_materialized_view(
        self, relation_name: str, if_exists: bool = False, author: Optional[str] = None
    ) -> None:
        """Drop a materialized view: its refresh triggers, then its backing table.

        Args:
            relation_name: Fully-qualified relation name
            if_exists: If True, do not raise error if the relation doesn't exist
            author: session user the drop is attributed to

        Raises:
            ValueError: If the relation doesn't exist (and if_exists is False),
                or is not a materialized view
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support DROP MATERIALIZED VIEW"
        )

    def drop_secret(
        self,
        workspace_name: str,
        secret_name: str,
        author: Optional[str] = None,
        if_exists: bool = False,
    ) -> bool:
        """Remove a customer secret from a workspace. Returns whether one was removed.

        Raises ValueError when the secret does not exist and `if_exists` is
        False. CREATE SECRET has no counterpart here: it is performed by the
        platform at submission and never reaches an engine (jobs.opteryx
        docs/design/secrets.md §2.2).
        """
        raise NotImplementedError(f"{self.__class__.__name__} does not support DROP SECRET")

    def drop_trigger(
        self,
        relation_name: str,
        trigger_name: str,
        author: Optional[str] = None,
        missing_ok: bool = False,
    ) -> None:
        """Remove a trigger from the relation that carries it.

        Dropping a materialized view's refresh trigger orphans the view: it
        stays queryable but stops refreshing. That is the supported way to
        pause an MV; `information_schema.triggers` is where the absence shows.

        Args:
            relation_name: Fully-qualified name of the relation carrying the trigger
            trigger_name: Name of the trigger to remove
            author: session user the drop is attributed to
            missing_ok: If True, a missing trigger is not an error

        Raises:
            ValueError: If the trigger doesn't exist (and missing_ok is False)
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support DROP TRIGGER"
        )

    def list_triggers(self, relation_name: str) -> "List[dict]":
        """The triggers attached to a relation, as plain dicts (catalog field
        names: name, kind, target-view, statement-id, created-by,
        created-at-ms, last-fired-at-ms, last-fired-status).

        Empty by default: most write targets have no trigger concept.
        """
        return []

    def collection_exists(self, collection_name: str) -> bool:
        """Check if a collection exists.

        Args:
            collection_name: Fully-qualified collection name (e.g. "workspace.collection")

        Returns:
            True if the collection exists, False otherwise
        """
        raise NotImplementedError

    def create_collection(
        self, collection_name: str, if_not_exists: bool = False, author: Optional[str] = None
    ) -> None:
        """Create a collection.

        A collection owns no storage of its own - it is a namespace between a
        workspace and its relations - so this registers it and nothing more.
        Creating one is not a precondition for creating relations in it: a
        relation created in an unknown collection brings the collection into
        existence. This statement exists so a collection can be made ahead of
        its first relation, and so DROP COLLECTION has a counterpart.

        Args:
            collection_name: Fully-qualified collection name (e.g. "workspace.collection")
            if_not_exists: If True, an already-existing collection is not an error
            author: session user the creation is attributed to

        Raises:
            ValueError: If the collection already exists and if_not_exists is False
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support CREATE COLLECTION"
        )

    def drop_collection(
        self, collection_name: str, if_exists: bool = False, author: Optional[str] = None
    ) -> None:
        """Drop an empty collection.

        Args:
            collection_name: Fully-qualified collection name (e.g. "workspace.collection")
            if_exists: If True, do not raise error if collection doesn't exist
            author: session user the drop is attributed to

        Raises:
            ValueError: If collection doesn't exist and if_exists is False
            CollectionNotEmptyError: If the collection still contains datasets or views
        """
        raise NotImplementedError

    def rename_relation(
        self, relation_name: str, new_relation_name: str, author: Optional[str] = None
    ) -> None:
        """Rename a relation, keeping its data, schema and history.

        The two names always share a workspace (the logical planner rejects a
        cross-workspace rename), so a single connector handles both ends. The
        collection may differ - a rename doubles as a move between collections.
        Callers guarantee the source exists and the target does not.

        Args:
            relation_name: Fully-qualified current name
            new_relation_name: Fully-qualified new name, same workspace
            author: session user this rename is attributed to (see create_relation)

        Raises:
            ValueError: If the source doesn't exist or the target already does
        """
        raise NotImplementedError

    def add_column(
        self,
        relation_name: str,
        column_name: str,
        column_type: "ColumnType",
        nullable: bool = True,
        default: object = None,
        if_not_exists: bool = False,
        author: Optional[str] = None,
    ) -> None:
        """Add a column to a relation, without rewriting existing rows' data.

        `default` is a WRITE-TIME FILL VALUE, not a stored constraint: it is
        `None` (existing rows read back as NULL for the new column) or an
        already bind-time-validated literal (existing rows read back as that
        value), and nothing consults it again afterwards. Either way this is a
        metadata-scale change per row - a single repeated value, never one
        computed per row.

        Args:
            relation_name: Fully-qualified relation name
            column_name: Name of the new column
            column_type: Declared type of the new column
            nullable: Recorded on the column. Opteryx has no NULL constraints,
                so nothing enforces it - it is carried for the catalog's and
                readers' benefit only
            default: NULL, or the literal value existing rows should read back
            if_not_exists: If True, do not raise if the column already exists
            author: session user this change is attributed to (see create_relation)

        Raises:
            ValueError: If the relation doesn't exist, or the column already
                exists and if_not_exists is False
        """
        raise NotImplementedError

    def drop_column(
        self,
        relation_name: str,
        column_name: str,
        if_exists: bool = False,
        author: Optional[str] = None,
    ) -> None:
        """Drop a column from a relation, without rewriting other columns' data.

        Args:
            relation_name: Fully-qualified relation name
            column_name: Name of the column to remove
            if_exists: If True, do not raise if the column doesn't exist
            author: session user this change is attributed to (see create_relation)

        Raises:
            ValueError: If the relation doesn't exist, or the column doesn't
                exist and if_exists is False
        """
        raise NotImplementedError

    def rename_column(
        self,
        relation_name: str,
        old_column_name: str,
        new_column_name: str,
        author: Optional[str] = None,
    ) -> None:
        """Rename a column, without rewriting any column's data.

        The column keeps its identity (stable field-id, where the store has
        one) - only its name changes, so a value written under the old name
        reads back correctly under the new one.

        Args:
            relation_name: Fully-qualified relation name
            old_column_name: The column's current name
            new_column_name: The column's new name

        Raises:
            ValueError: If the relation doesn't exist, the source column
                doesn't exist, or the target name is already taken
        """
        raise NotImplementedError

    def alter_column_type(
        self,
        relation_name: str,
        column_name: str,
        new_type: "ColumnType",
        author: Optional[str] = None,
    ) -> None:
        """Widen a column's type, rewriting only that column's data.

        Callers guarantee `new_type` is already a bind-time-validated legal
        widening of the column's current type (see
        `opteryx.types.is_legal_widen`) - this method does not re-derive
        legality, only applies it. Every other column in every affected file
        is untouched.

        Args:
            relation_name: Fully-qualified relation name
            column_name: Name of the column to retype
            new_type: The new, wider type
            author: session user this change is attributed to (see create_relation)

        Raises:
            ValueError: If the relation or column doesn't exist
        """
        raise NotImplementedError

    def set_cluster_by(
        self, relation_name: str, cluster_columns: "List[str]", author: Optional[str] = None
    ) -> None:
        """Set the columns a relation should be sorted/clustered by.

        Declares intent for future compaction; it does not itself reorder any
        existing data files. Replaces the relation's entire clustering
        configuration rather than adding to it.

        Args:
            relation_name: Fully-qualified relation name
            cluster_columns: Clustering columns, in priority order
            author: session user this change is attributed to (see create_relation)
        """
        # Unlike the methods above, this default is reachable: a Writable
        # connector with no catalog (e.g. LocalStoreConnector) has nowhere to
        # persist a sort order, and must say so rather than silently doing
        # nothing. The message is part of the contract - callers match on it.
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support ALTER TABLE ... CLUSTER BY"
        )

    def set_relation_property(
        self, relation_name: str, name: str, value: str, author: Optional[str] = None
    ) -> None:
        """Set one named property of a relation (``ALTER TABLE ... SET TBLPROPERTIES``).

        The planner admits only the properties Opteryx reads (`search_column`,
        `snapshot_retention_days`), and the binder has validated the value:
        `search_column` against the relation's schema, `snapshot_retention_days` as a
        whole number of days. A catalog that keeps snapshot retention elsewhere (the
        Opteryx catalog's maintenance policy) writes it there, and reports it back
        through `relation_properties`.

        Args:
            relation_name: Fully-qualified relation name
            name: The property, already admitted by the planner
            value: Its value
            author: session user this change is attributed to (see create_relation)
        """
        # Reachable, like set_cluster_by: a Writable connector with no catalog has
        # nowhere to keep a property, and must say so rather than drop it.
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support ALTER TABLE ... SET TBLPROPERTIES"
        )

    def unset_relation_property(
        self, relation_name: str, name: str, author: Optional[str] = None
    ) -> bool:
        """Remove one named property of a relation (``ALTER TABLE ... UNSET TBLPROPERTIES``).

        Returns True if the property was there and is now gone, False if it was
        absent. The planner admits only the properties SET TBLPROPERTIES admits.
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support ALTER TABLE ... UNSET TBLPROPERTIES"
        )

    def relation_properties(self, relation_name: str) -> Dict[str, str]:
        """The relation's table properties (``ALTER TABLE ... SET TBLPROPERTIES``):
        `search_column`, `snapshot_retention_days`, `embedding_column`,
        `embedding_identity`. Empty when none are set."""
        raise NotImplementedError(
            f"{self.__class__.__name__} does not keep table properties"
        )

    def declare_embedding_column(
        self,
        relation_name: str,
        source_column: str,
        column_name: str,
        column_type: "ColumnType",
        identity: str,
        author: Optional[str] = None,
    ) -> None:
        """Declare the embedding column (``CREATE EMBEDDING INDEX <column_name> ON t
        (<source_column>)``, docs/RAG_EMBEDDING_COLUMN_DESIGN.md).

        Adds `column_name` (a VECTOR) to the schema with purpose
        ``{"type": "vector_index", "describes": source_column}`` and sets the
        properties `embedding_column` = `source_column` and `embedding_identity` =
        `identity`, the embedder every later write must have. Schema only: no data
        file is rewritten, and files written before read the column as NULL.
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support an embedding column"
        )

    def declare_text_index(
        self,
        relation_name: str,
        source_column: str,
        column_name: str,
        column_type: "ColumnType",
        author: Optional[str] = None,
    ) -> None:
        """Declare a text index (``CREATE TEXT INDEX <column_name> ON t (<source_column>)``):
        add `column_name` (a list of words) with purpose
        ``{"type": "text_index", "describes": source_column}``. Schema only: no data file is
        rewritten, and files written before read the column as NULL. `drop_column` removes it.
        """
        raise NotImplementedError(f"{self.__class__.__name__} does not support a text index")

    def drop_embedding_column(
        self, relation_name: str, column_name: str, author: Optional[str] = None
    ) -> None:
        """Remove the embedding column (``DROP EMBEDDING INDEX <column_name> ON t``): the
        column and the properties `embedding_column` and `embedding_identity` go in ONE
        snapshot, so no reader sees one without the others."""
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support an embedding column"
        )

    def declare_relationship(
        self,
        relation_parts: "List[str]",
        column_name: str,
        references_relation_parts: "List[str]",
        references_column_name: str,
        constraint_name: str,
        cardinality: str,
        author: Optional[str] = None,
    ) -> None:
        """Record that two columns hold corresponding values.

        `ALTER TABLE ... ADD CONSTRAINT ... FOREIGN KEY ... NOT ENFORCED`.
        Nothing is enforced, now or later: a write that breaks the relationship
        succeeds, and the engine never reads the declaration back to plan or
        rewrite a query. It is recorded for tooling and discovery.

        The store is the catalog's, and it is not a dataset: a `relationships`
        subcollection on the dataset document that declares it, beside
        `triggers`. It has no catalog entry of its own, appears in no listing,
        and cannot be named in a query - it is not in the SQL namespace at all.
        Both ends are guaranteed by the logical planner to be in the same
        workspace, which is what lets the near dataset's subcollection answer
        for the whole relationship.

        Implementations back this differently, which is the point of it being a
        capability: `OpteryxConnector` delegates to the catalog, which is where
        declared relationships actually live; `LocalStoreConnector` keeps a file
        beside the relation so the engine stays testable without one.

        Names arrive SPLIT, not dotted, and that is deliberate rather than
        stylistic: a dataset name may contain dots, and a dotted string has to
        be re-parsed by every consumer that reads it back. The parser tokenised
        the identifiers already; the split it made is the split that is stored.

        Args:
            relation_parts: the altered relation's name, as identifier parts
            column_name: its column, the near end of the relationship
            references_relation_parts: the referenced relation, as parts
            references_column_name: its column, the far end
            constraint_name: the handle DROP CONSTRAINT removes it by
            cardinality: what the statement says, never derived from the data. Listed
                as one_to_one where the near column has a unique key
            author: session user the declaration is attributed to (see
                create_relation)

        Raises:
            ValueError: if a constraint of that name already exists on the relation
        """
        # Reachable, like set_cluster_by below: a Writable connector with
        # nowhere to keep a per-workspace store must say so rather than accept
        # the statement and drop it. The message is part of the contract.
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support ALTER TABLE ... ADD CONSTRAINT"
        )

    def declare_unique_key(
        self,
        relation_parts: "List[str]",
        column_name: str,
        constraint_name: str,
        author: Optional[str] = None,
    ) -> None:
        """Record that a column holds no value twice.

        `ALTER TABLE ... ADD CONSTRAINT ... UNIQUE (column) NOT ENFORCED`. Nothing is
        checked, as for `declare_relationship`, and it is kept beside the relationships.
        While the column has one, a many_to_one relationship declared on it is listed as
        one_to_one, whichever of the two was declared first.

        Raises:
            ValueError: if a constraint of that name, of either kind, is on the relation
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support ALTER TABLE ... ADD CONSTRAINT"
        )

    def drop_relationship(
        self,
        relation_parts: "List[str]",
        constraint_name: str,
        if_exists: bool = False,
        author: Optional[str] = None,
    ) -> bool:
        """Remove one declared relationship or unique key by name.

        Returns True if one was removed, False if there was none and
        `if_exists` allowed that. Raises otherwise - a DROP that silently
        matched nothing would let a typo read as success.
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support ALTER TABLE ... DROP CONSTRAINT"
        )

    def relationships_through_column(
        self, relation_name: str, column_name: str
    ) -> "List[dict]":
        """Declared constraints that would point at nothing if a column went: relationships,
        and the unique keys on it (`kind="unique"`, outbound, with no `references`).

        Read at PLAN TIME by `ALTER TABLE ... DROP COLUMN`, so that someone is
        told before the damage rather than after it. Both directions are
        reported and they are not interchangeable to the caller:

          outbound (`inbound=False`) declared ON this relation, at this column.
            Its author is this relation's owner, so naming it back to them
            discloses nothing.
          inbound (`inbound=True`)   declared elsewhere, referencing this
            column. Its near end may be a dataset the caller holds no grant on,
            so a caller MUST NOT name these in a message or refuse on them -
            doing either discloses data the caller cannot read. They are here
            to be broken and to be notified about.

        Returns normalised dicts, because the two stores spell their rows
        differently and the binder should not have to know which it is talking
        to: `constraint_name`, `origin`, `status`, `kind`, `inbound`, and
        `references` (the far end, for display only).

        The default is "none", and unlike the methods above that is a truthful
        answer rather than a silent one: a connector with no relationship store
        has no relationships to break. A connector that DOES keep them must
        override this, or its columns become droppable without warning.
        """
        return []

    def break_relationships_through_column(
        self, relation_name: str, column_name: str, author: Optional[str] = None
    ) -> "List[dict]":
        """Mark broken every relationship that ran through a dropped column, and remove the
        unique keys on it.

        Called AFTER the column is gone, by whoever executed the drop. What
        reaches here is what the plan-time guard let through: proposals, and
        inbound references the dropper was deliberately not told about.

        BROKEN, NEVER DELETED. "This used to reference a column that no longer
        exists" is information, and removing the row would hide the problem
        instead of surfacing it. Returns what it broke so a caller can tell the
        people who asserted them.
        """
        return []

    def compaction_commit(
        self,
        relation_name: str,
        rows,
        retired_files,
        author: Optional[str] = None,
        baseline_snapshot_id: Optional[int] = None,
        commit_message: Optional[str] = None,
        baseline_schema_id: Optional[str] = None,
    ) -> None:
        """Retire whole data files and add their replacements as ONE snapshot.

        The commit half of OPTIMIZE. `rows` are outputs the caller has
        already written; `retired_files` are the manifest paths they replace.

        Overriding this is what DECLARES a connector able to compact — the
        binder refuses OPTIMIZE for any connector still carrying this base
        implementation, so the refusal lands before a scan runs rather than
        after one has been paid for.

        Args:
            relation_name: Fully-qualified relation name
            rows: native file rows for the files just written
            retired_files: manifest paths the new files replace
            author: session user this compaction is attributed to
            baseline_snapshot_id: snapshot the pass was planned against; a store
                that tracks snapshot identity refuses the commit if the relation
                has moved since. A store whose table engine reports no snapshot
                identity (`snapshot_id` is None) MAY ignore it, provided it
                enforces its own conflict check: every file in `retired_files`
                must still be live at commit, or the commit is refused
            commit_message: overrides the store's default message
            baseline_schema_id: the schema the pass read, as in `merge_commit`
        """
        # Reachable for the same reason as set_cluster_by: a connector with no
        # catalog has no file layout to compact.
        raise NotImplementedError(f"{self.__class__.__name__} does not support OPTIMIZE")

    def tracks_row_lineage(self, relation_name: str) -> bool:
        """Whether the relation's rows keep an id when they move to another file, so
        OPTIMIZE must carry it (constants/row_identity.py). A connector that answers True
        serves the ids as its table's `row_lineage()`."""
        return False

    def vacuums_on_optimize(self, relation_name: str) -> bool:
        """Whether OPTIMIZE of this relation also removes files it no longer needs
        (`vacuum_relation`). False by default: a connector with its own retention (the
        catalog's expiry and orphan quarantine) does not have OPTIMIZE delete files. A
        store that never deletes anything else answers True."""
        return False

    def vacuum_relation(self, relation_name: str) -> dict:
        """Remove the files the relation no longer needs: every one its current snapshot
        does not reference, or for an Iceberg table, those of its expired snapshots.

        The vacuum half of OPTIMIZE, run by the compaction sink on every pass
        (including one that found nothing to compact) when the connector answers
        `vacuums_on_optimize`. Returns the number of files removed, by kind.
        Errors raise.

        Args:
            relation_name: Fully-qualified relation name
        """
        raise NotImplementedError(f"{self.__class__.__name__} does not support vacuum")

    def claim_compaction_lease(self, relation_name: str, holder: str):
        """Claim the relation's maintenance lease for a compaction, refusing loudly while
        another holds it. Returns a handle with `renew()` and `release() -> bool`. Every
        connector that compacts (overrides `compaction_commit`) must provide one."""
        raise NotImplementedError(f"{self.__class__.__name__} does not support OPTIMIZE")

    def set_comment(self, object_name: str, comment: str, describer: Optional[str] = None) -> None:
        """Store a descriptive comment against a relation or view.

        Args:
            object_name: Fully-qualified relation or view name
            comment: The comment text
            describer: session user the description is attributed to
        """
        # Reachable for the same reason as set_cluster_by: a connector with no
        # catalog has nowhere to store a comment.
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support updating comments"
        )

    def set_workspace_property(
        self, workspace_name: str, property_name: str, value, author: Optional[str] = None
    ) -> None:
        """Set a property on the workspace itself, not on a relation within it.

        The property name has already been checked against Opteryx's supported
        set and its value coerced to the declared type (see
        logical_planner.WORKSPACE_PROPERTIES), so a connector receives only
        names it is expected to understand.

        Args:
            workspace_name: The workspace whose property is being set
            property_name: The property to set, e.g. "deletion_protection"
            value: The already-typed value to store
            author: session user this change is attributed to (see create_relation)
        """
        raise NotImplementedError

    def require_writes(self, name: str) -> None:
        """Raise `ReadOnlyConnectorError` if the workspace holding `name` is read-only.

        `Writable` says the connector CAN write; this says whether it may, here. Asked
        while the statement is planned, so a refused write never runs its query."""

    def check_iceberg_setting(self, workspace_name: str, property_name: str) -> None:
        """Raise unless `property_name`, `writes` or `expire_snapshots`, applies to
        `workspace_name` - it does only for a workspace connected to an Iceberg catalog."""
        from opteryx.exceptions import UnsupportedSyntaxError

        instead = {
            "writes": "Who may write to it is decided by its grants.",
            "expire_snapshots": "How long it keeps its history is set on each table.",
        }[property_name]
        raise UnsupportedSyntaxError(
            f"**{property_name}** can only be set on a workspace connected to an Iceberg catalog, "
            f"and `{workspace_name}` is not. {instead}"
        )

    def materialized_view_definition(self, relation_name: str) -> str:
        """The SELECT a materialized view is defined by, as executable text.

        `REFRESH MATERIALIZED VIEW` is planned by re-running this SELECT into
        the view's backing table, so the definition has to be readable at plan
        time. Read fresh rather than carried on the statement: a refresh runs
        the view's *current* definition, which is what makes redefining a view
        take effect on its next refresh rather than at some later moment nobody
        can name.

        Args:
            relation_name: Fully-qualified name of the materialized view

        Raises:
            ValueError: If the relation is not a materialized view, or is one
                with no recorded defining SQL.
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support REFRESH MATERIALIZED VIEW"
        )

    def is_task(self, relation_name: str) -> bool:
        """Whether `relation_name` names a task.

        Defaults to False so a store that has no concept of tasks answers the
        question rather than raising: "not a task here" is a complete answer.
        """
        return False

    def create_trigger(
        self,
        relation_name: str,
        trigger_name: str,
        task_name: str,
        author: Optional[str] = None,
        or_replace: bool = False,
        event_kind: str = "commit",
        schedule: Optional[str] = None,
        time_zone: Optional[str] = None,
        window_source: Optional[str] = None,
    ) -> None:
        """Attach a trigger to `relation_name` that runs `task_name`.

        A trigger is an EVENT plus the identity its unattended runs carry. The
        event decides what `relation_name` is: for a commit trigger (the
        default) it is the dataset whose user-created commits fire the trigger;
        for a schedule or signal trigger, which has no source dataset, it is the
        TASK itself - the trigger lives under what it fires, and `task_name` is
        the same name. A task holds at most one trigger of any kind.

        The binder has established the caller may automate `relation_name`; a
        trigger confers no authority of its own, so nothing here re-checks what
        the task may do - that was settled against the task's author when it was
        created.

        Args:
            relation_name: the holder - the dataset whose commits fire the
                trigger, or the task for a schedule or signal trigger
            trigger_name: name, unique per holder
            task_name: the task to run
            author: session user this is attributed to
            or_replace: repoint an existing trigger of this name rather than
                refusing
            event_kind: "commit" | "schedule" | "signal"
            schedule: five-field cron expression; schedule triggers only
            time_zone: IANA zone the schedule is read in; None means UTC
            window_source: dataset a schedule or signal run is windowed over,
                or None for a run with no window
        """
        raise NotImplementedError(f"{self.__class__.__name__} does not support **CREATE TRIGGER**")

    def set_trigger_owner(
        self,
        relation_name: str,
        trigger_name: str,
        new_owner: str,
        author: Optional[str] = None,
    ) -> None:
        """Repoint the identity an unattended run of this trigger executes as.

        The binder has established that the incoming owner is one who can be
        billed, and that the caller may write the table the trigger hangs off.
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support **ALTER TRIGGER ... OWNER TO**"
        )

    def set_trigger_suspended(
        self,
        relation_name: str,
        trigger_name: str,
        suspended: bool,
        author: Optional[str] = None,
    ) -> None:
        """Suspend or resume a trigger.

        A suspended trigger still exists and is still reached; it enqueues
        nothing. Deliberately distinct from dropping it - the suppression stays
        visible where an operator looks for why a table stopped updating.
        """
        raise NotImplementedError(f"{self.__class__.__name__} does not support **ALTER TRIGGER**")

    def set_trigger_minimum_interval(
        self,
        relation_name: str,
        trigger_name: str,
        seconds: int,
        author: Optional[str] = None,
    ) -> None:
        """Set the floor between two firings of a trigger; 0 removes it.

        The catalog enforces the floor at fire time with a transactional claim
        on the trigger's record, so two commits milliseconds apart cannot both
        fire. A store implementing this records the number; it does not fire.
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support **ALTER TRIGGER ... SET MINIMUM INTERVAL**"
        )

    def create_task(
        self,
        relation_name: str,
        statement: str,
        author: Optional[str] = None,
        or_replace: bool = False,
        writes: Optional[List[str]] = None,
        reads: Optional[List[str]] = None,
    ) -> None:
        """Register a task: a statement the platform runs on its own.

        The binder has already established that `author` could have run
        `statement` themselves, and that they may own a task at all. A store
        implementing this does not re-litigate either - it records what it is
        given, exactly as `create_relation` does.

        Args:
            relation_name: Fully-qualified task name
            statement: the SQL the task runs, with `:name` placeholders intact
            author: session user this registration is attributed to, and the
                identity the task will run as
            or_replace: replace an existing task of this name rather than
                refusing. The prior statement is kept as a version by stores
                that version them.
            writes: the relations whose contents `statement` writes, derived
                from its own AST by the planner. Recorded so a pipeline that
                passes through a task can be followed end to end - without it,
                a task is a graph node with edges only coming in. Written on
                EVERY registration, never carried from the previous one: it is
                a property of the statement, so a replaced statement must not
                leave the old answer standing.
            reads: the relations `statement` reads, derived by the same AST
                pass. The plan-level "what feeds the thing this task writes",
                answerable before it has ever run; what a run actually read is
                the receipt on the snapshot it committed. Same rule as
                `writes`: written on every registration, never carried.

        Raises:
            ValueError: If the task exists and `or_replace` is False
        """
        raise NotImplementedError(f"{self.__class__.__name__} does not support **CREATE TASK**")

    def drop_task(
        self, relation_name: str, if_exists: bool = False, author: Optional[str] = None
    ) -> None:
        """Drop a task. A task owns no storage, so nothing is reclaimed.

        Triggers that fire it are NOT swept: a trigger lives on the dataset that
        fires it, and reaching across to delete other datasets' documents from a
        drop is how a partial failure leaves a trigger nobody can see.

        Args:
            relation_name: Fully-qualified task name
            if_exists: If True, do not raise when the task does not exist
            author: session user the drop is attributed to
        """
        raise NotImplementedError(f"{self.__class__.__name__} does not support **DROP TASK**")

    def task_definition(self, relation_name: str) -> str:
        """The statement a task is recorded as, as executable text.

        `EXECUTE` is planned by binding the caller's arguments into this
        statement and planning the result, so the definition has to be readable
        at plan time. Read fresh rather than carried on the statement: a task
        runs its *current* definition, which is what makes redefining one take
        effect on its next execution rather than at some later moment nobody can
        name.

        Args:
            relation_name: Fully-qualified name of the task

        Raises:
            ValueError: If the relation is not a task, or is one with no
                recorded statement.
        """
        raise ValueError(f"{relation_name} is not a task")

    def task_writes(self, relation_name: str) -> List[str]:
        """The relations a task's statement writes, as recorded at registration.

        Derived from the task's own AST when it was created, never declared, so
        it cannot disagree with what the task will actually do. This is the gate
        LISTEN is decided on: a subscription reports that a dataset was
        refreshed or failed to, which is a fact about the dataset, so the people
        entitled to it are the people who can READ the dataset.

        Empty for a task that writes no relation contents, and for one
        registered before the field existed - a record that was never asked the
        question answers "nothing". The caller must treat empty as "no grant can
        admit a subscriber", never as "no grant is needed".

        Args:
            relation_name: Fully-qualified name of the task

        Raises:
            ValueError: If the relation is not a task.
        """
        raise NotImplementedError(f"{self.__class__.__name__} does not support **LISTEN**")

    def add_listener(self, relation_name: str, user: str, outcome: str) -> None:
        """Subscribe `user` to an object's run outcomes.

        `relation_name` is whatever a trigger targets - a task or a materialized
        view. The store resolves which, because a table, a view and a task share
        one namespace and the name identifies exactly one of them.

        An object holds ONE subscription per user. A second one is refused rather
        than merged - the caller is told what they already have, and given the
        UNLISTEN/LISTEN pair that changes it.

        Args:
            relation_name: Fully-qualified name of the task
            user: the subscriber, who is always the session user
            outcome: "ERROR", "SUCCESS" or "EVERYTHING"

        Raises:
            ValueError: If the user already listens to this task.
        """
        raise NotImplementedError(f"{self.__class__.__name__} does not support **LISTEN**")

    def drop_listener(self, relation_name: str, user: str) -> None:
        """Remove `user`'s subscription to a task.

        Raises when there is no subscription rather than deleting nothing: a
        delete that succeeds on zero rows tells someone they have unsubscribed
        from notifications they were never receiving.

        Args:
            relation_name: Fully-qualified name of the task
            user: the subscriber, who is always the session user

        Raises:
            ValueError: If the user does not listen to this task.
        """
        raise NotImplementedError(f"{self.__class__.__name__} does not support **UNLISTEN**")

    def list_listeners_for_user(self, user: str) -> "List[dict]":
        """Every subscription `user` holds - the rows behind SHOW LISTENERS.

        Self-scoped by construction: there is no form that lists another user's
        subscriptions, and no form that lists a task's subscribers, which would
        tell whoever asked who else is watching it.

        Defaults to an empty list rather than raising, so a store with no tasks
        answers the question: "you listen to nothing here" is a complete answer.
        """
        return []

    def materialized_view_sources(self, relation_name: str) -> List[str]:
        """The catalog tables a materialized view reads, as recorded at registration.

        Read from the record rather than recovered by re-planning the defining
        SELECT: the sources were resolved once, when the view was bound, and
        that list is what the view's refresh triggers were landed against.

        Needed wherever a view's sources must be judged without a plan in hand -
        `ALTER MATERIALIZED VIEW ... OWNER TO` has to know what the incoming
        owner would be refreshing before it pins them to it, and its statement
        has no SELECT subtree to walk.

        Args:
            relation_name: Fully-qualified name of the materialized view

        Raises:
            ValueError: If the relation is not a materialized view.
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support ALTER MATERIALIZED VIEW ... OWNER TO"
        )

    def set_materialized_view_owner(
        self, relation_name: str, new_owner: str, author: str = None
    ) -> None:
        """Repoint the `runs-as` of every refresh trigger of a materialized view.

        A view carries no identity of its own: each of its refresh triggers
        does, exactly as a task's trigger carries the identity of the run it
        starts. This moves all of them at once, so the view never refreshes as
        two identities; `set_trigger_owner` moves one. Redefining a view
        records a new statement author but leaves the triggers it already had
        alone, so editing someone's view does not silently make you
        responsible for it (nor hand your authority to whoever edits next).

        Args:
            relation_name: Fully-qualified name of the materialized view
            new_owner: The principal its refresh triggers should run as
            author: session user this change is attributed to
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support ALTER MATERIALIZED VIEW ... OWNER TO"
        )

    def set_materialized_view_suspended(
        self, relation_name: str, suspended: bool, author: str = None
    ) -> None:
        """Suspend or resume a materialized view's automatic refresh.

        The state belongs to the VIEW, not to the triggers that drive it. A view
        with four sources has four triggers, and suspending them individually could
        leave it refreshing from a subset of its sources - silently partial
        data. One flag cannot be partially applied.

        Args:
            relation_name: Fully-qualified name of the materialized view
            suspended: True to suspend refreshes, False to resume them
            author: session user this change is attributed to
        """
        raise NotImplementedError(
            f"{self.__class__.__name__} does not support ALTER MATERIALIZED VIEW ... SUSPEND"
        )

    def mark_materialized_view_refreshed(
        self, relation_name: str, status: str, author: str = None
    ) -> None:
        """Record that a materialized view's refresh completed.

        Called by the INSERT operator once a `REFRESH MATERIALIZED VIEW` write
        has committed, so a manual refresh stamps its own state. The failure
        path cannot be recorded from here for the obvious reason - a refresh
        that raised never reaches this call - so failures are stamped from
        outside the query, by the worker that ran it.

        Args:
            relation_name: Fully-qualified name of the materialized view
            status: The outcome to record, e.g. "succeeded"
            author: session user this refresh is attributed to
        """
        raise NotImplementedError

    def egress_verdict(
        self,
        target_relation: str,
        source_relations: "List[str]",
        secured: "Optional[str]" = None,
    ) -> "List[EgressRefusal]":
        """Every workspace that refuses this write, without refusing it here.

        Called at bind time by the INSERT/CTAS path, before anything is written,
        with the relation being written and every catalog relation the statement
        reads. The caller decides what to do with the refusals - see
        `_enforce_egress` in the binder, which reports all of them at once so
        that clearing egress across several workspaces is not a sequence of
        failed statements.

        The ONLY shape of this decision. There is deliberately no enforcing
        sibling: two methods would let a connector implement one and leave the
        other answering permissively, and the permissive answer here is the
        dangerous one.

        **An empty list means allowed.** A connector that cannot reach the
        decision at all must raise rather than return `[]`: "I could not ask"
        and "nothing objected" are different answers, and only one of them is
        safe to act on.

        **Empty by default, and that is not a gap.** Egress protection is a
        boundary between workspaces, and a connector with no workspace concept -
        a filesystem, a single-store backend - has no boundary to cross, so
        "nothing refuses" is the correct and complete answer. It would be wrong
        to make this `NotImplementedError` like its neighbours above: those
        describe capabilities a connector may genuinely lack.

        Args:
            target_relation: Fully-qualified relation being written
            source_relations: Fully-qualified names of the catalog relations the
                statement reads, non-catalog sources already filtered out.
            secured: The fully-qualified object performing the copy, when the
                statement is one - the task an EXECUTE expanded. A source
                workspace that has marked that object SECURE for this
                destination does not refuse. None for a statement typed by hand,
                which names nothing a source could have sanctioned.
        """
        return []

    def mark_workspace_secure(
        self,
        workspace_name: str,
        object_identifier: str,
        destinations: "List[str]",
        author: Optional[str] = None,
    ) -> None:
        """Sanction one object to copy `workspace_name`'s data into `destinations`.

        `workspace_name` is the SOURCE - the workspace whose egress protection
        this relaxes, for this one object only. The binder has already required
        the caller to own that workspace (`visit_alter_workspace_secure`); the
        connector records what it is given, as every other write here does.

        Args:
            workspace_name: the source workspace, whose data the object copies out
            object_identifier: fully-qualified task or materialized view
            destinations: workspace names the object may copy into; non-empty
            author: session user this change is attributed to
        """
        raise NotImplementedError

    def clear_workspace_secure(
        self, workspace_name: str, object_identifier: str, author: Optional[str] = None
    ) -> None:
        """Withdraw a sanction recorded by `mark_workspace_secure`."""
        raise NotImplementedError

    def relation_column_names(self, relation_name: str) -> "List[str]":
        """Return the relation's current column names only (not full type
        fidelity) - used to detect a schema-changing CREATE OR REPLACE before
        any data is written, since no schema-evolution primitive exists yet.

        Args:
            relation_name: Fully-qualified relation name

        Raises:
            ValueError: If relation doesn't exist
        """
        raise NotImplementedError

    def relation_column_types(self, relation_name: str) -> "Dict[str, ColumnType]":
        """Return the relation's current column name -> ColumnType mapping.

        Used at bind time by `ALTER COLUMN ... TYPE` to check the requested
        change against the column's actual current type before anything is
        written - the same "ask the connector, don't assume" posture as
        `relation_column_names`, just with the type fidelity that call
        deliberately drops.

        Args:
            relation_name: Fully-qualified relation name

        Raises:
            ValueError: If relation doesn't exist
        """
        raise NotImplementedError

    def relation_schema(self, relation_name: str) -> "RelationDescriptor":
        """Return the relation's current schema, whole.

        `relation_column_names` drops the types and `relation_column_types`
        drops nullability; `SHOW CREATE TABLE` needs both, in declaration order,
        because it renders a column definition rather than asking a question
        about one column. There is no truthful empty answer to this, so a
        connector that cannot produce a schema must say so rather than return an
        empty one - a CREATE TABLE with no columns is not a description of
        anything.

        Args:
            relation_name: Fully-qualified relation name

        Raises:
            ValueError: If relation doesn't exist
        """
        raise NotImplementedError

    def cluster_by_columns(self, relation_name: str) -> "List[str]":
        """The relation's clustering columns, in priority order.

        Empty is the truthful default here, unlike `relation_schema` above: a
        connector that cannot store a sort order (`set_cluster_by` raises for
        it) cannot have one to report, so "none" is an answer rather than a
        silence. A connector that DOES store one must override this, or a table
        recreated from `SHOW CREATE TABLE` would silently lose its layout.

        Args:
            relation_name: Fully-qualified relation name
        """
        return []

    def list_relationships(self, relation_name: str) -> "List[dict]":
        """Every relationship declared ON this relation, normalised.

        The outbound half of `relationships_through_column`, without the column
        filter: what `SHOW CREATE TABLE` re-renders as CONSTRAINT clauses.
        Inbound relationships - declared elsewhere, pointing here - are NOT
        returned, and that is not an omission: they belong to the CREATE of the
        relation that declared them, and their near end may be a dataset the
        caller holds no grant on.

        Keys, matching what the logical planner hands the write side:
        `constraint_name`, `column_name`, `references_relation_parts`,
        `references_column_name`, `cardinality`.

        Empty is truthful for the same reason as `cluster_by_columns`: a
        connector with no relationship store has no relationships.

        Args:
            relation_name: Fully-qualified relation name
        """
        return []

    def list_unique_keys(self, relation_name: str) -> "List[dict]":
        """The unique keys declared on this relation, as `constraint_name` and
        `column_name`, for `SHOW CREATE TABLE`."""
        return []


def build_column_donor(column_name: str, column_type: "ColumnType", value: object) -> bytes:
    """Build the one-row parquet file that describes a column being ADDed.

    `rugo.parquet.patch_columns(..., add=[...])` takes a new column's parquet
    annotation from a DONOR file rather than from a DrakenType -> parquet
    mapping of its own. This builds that donor: a single-column, single-row
    file holding `value` (or a NULL row when `value` is None), written
    uncompressed and without a dictionary so the patcher can lift the value
    straight out of the page.

    Going the long way round - through the real write path and back out of the
    file it produced - is deliberate. It means an ADDed column is annotated by
    exactly the code that would have written that same column in a CTAS, so the
    two cannot drift into disagreeing about widths, signedness, decimal
    precision/scale, or timestamp units.

    A literal the declared type cannot hold raises out of Draken's ingestion,
    which is the right place for it to fail: the value never reaches a file.

    Args:
        column_name: Name the new column will carry
        column_type: Declared type of the new column
        value: The fill value for existing rows, or None for NULL. A temporal
            arrives in a literal's native form: DATE as int days, TIMESTAMP and
            TIME as int microseconds.

    Returns:
        The donor parquet file's bytes.
    """
    import datetime
    from decimal import Decimal

    import rugo.parquet as _rugo_parquet
    from draken import draken_native as _draken
    from draken.interop.vector_sequence import vector_from_sequence
    from draken.morsels.morsel import Morsel

    from draken.draken_native import LogicalKind

    # The canonical TimestampUnit spelling, not a second copy of it - draken's
    # sequence constructors take the same "s"/"ms"/"us"/"ns" strings the SQL
    # surface uses.
    from opteryx.types.logical_type import _UNIT_TO_SQL

    physical = column_type.physical
    logical = column_type.logical
    values = [value]

    if logical is not None and logical.kind == LogicalKind.DECIMAL:
        # SQL exact-numeric literals bind as float64, so the value arriving here
        # is typically a float; Decimal(str(...)) reads the digits the user
        # wrote rather than the binary approximation of them.
        if value is not None and not isinstance(value, Decimal):
            values = [Decimal(str(value))]
        builder = (
            _draken.vector_decimal128_from_sequence
            if physical == _draken.DrakenType.DECIMAL128
            else _draken.vector_decimal_from_sequence
        )
        vector = builder(values, logical.precision, logical.scale)
    elif logical is not None and logical.kind == LogicalKind.TIMESTAMP:
        if value is not None:
            values = [datetime.datetime(1970, 1, 1) + datetime.timedelta(microseconds=value)]
        vector = _draken.vector_timestamp_from_sequence(
            values, _UNIT_TO_SQL[logical.unit], logical.offset_minutes
        )
    elif logical is not None and logical.kind == LogicalKind.TIME:
        if value is not None:
            values = [(datetime.datetime.min + datetime.timedelta(microseconds=value)).time()]
        vector = _draken.vector_time64_from_sequence(values, "us")
    elif physical == _draken.DrakenType.DATE32:
        from opteryx.types.timestamps._datetime_conversion import int64_days_to_date

        vector = vector_from_sequence(
            [None if value is None else int64_days_to_date(value)], dtype=physical
        )
    else:
        # Everything else is fully described by its physical type. IPV4 rides a
        # plain UINT32 here on purpose: parquet has no notion of it, and the
        # descriptor lives on the relation's schema, which the connector writes.
        vector = vector_from_sequence(values, dtype=physical)

    morsel = Morsel.from_vectors([column_name], [vector])
    return _rugo_parquet.write_parquet(
        morsel, compression="none", dictionary=False, bloom_filters=False
    )
