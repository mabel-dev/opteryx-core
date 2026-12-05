# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Base classes for connectors and table readers.

BaseConnector: Gateway interface for long-lived connectors (OpteryxConnector, FileSystemConnector)
BaseTable: Table reader interface for transient readers (OpteryxTable, FileSystemTable)
"""

from typing import Any, Dict, Iterable, Optional, Tuple

from draken.interop.vector_sequence import vector_from_sequence
from draken.morsels.morsel import Morsel

from opteryx.connectors import TableType
from opteryx.exceptions import DatasetNotFoundError
from opteryx.models import QueryTelemetry
from opteryx.types.schema import RelationDescriptor


class BaseConnector:
    """
    Base class for gateway connectors.

    Gateway connectors are long-lived, cached by storage configuration.
    They create transient table reader instances via table_engine().

    Examples: OpteryxConnector, FileSystemConnector
    """

    eidetic = False

    # Capability declarations - what the table readers created by this gateway support
    supports_diachronic = False  # Time-travel/temporal queries
    supports_version_travel = False  # VERSION AS OF <snapshot id / PREVIOUS>
    supports_predicate_pushdown = False  # Filter pushdown to storage
    supports_limit_pushdown = False  # Limit pushdown to storage
    # LIMIT pushed on top of a pushed predicate. Only a reader that counts the LIMIT
    # against rows that SURVIVED the pushed predicate may set this; a reader that caps
    # rows before filtering returns the wrong rows.
    supports_filtered_limit_pushdown = False
    supports_topn_pushdown = False  # ORDER BY ... LIMIT n honoured by the reader (see TopNPushable)
    supports_aggregate_pushdown = False  # one read = the complete aggregate (see AggregatePushable)
    supports_distinct_pushdown = False  # one read = deduplicated rows (see DistinctPushable)
    supports_statistics = False  # Statistics gathering
    supports_async = False  # Asynchronous reads
    requires_execution_context = False  # table_engine() needs the caller's ExecutionContext (e.g. for row-level permission filtering)
    requires_variables = False  # table_engine() takes the query's system variables (`variables=`)
    requires_original_case = False  # table_engine() needs the relation name as typed in SQL, before the binder's case-folding lowercases node.relation

    def supports_forking(self, relation_name: str) -> bool:
        """Whether `relation_name` can be the SOURCE of a CREATE TABLE ... CLONE.

        A fork creates a dataset whose first manifest lists the upstream's
        files, and registers itself on the upstream so expiration will not
        retire the snapshot those files belong to. Both halves are Opteryx
        snapshot-store mechanics: only the native metastore has a manifest of
        ours to borrow, and only it can promise those files will still be
        there. An Iceberg table's files are retired by the Iceberg catalog,
        which knows nothing of our forks; a Postgres relation has no manifest
        to borrow at all.

        False here, and for every connector that does not override it, so a
        source that cannot honestly support a fork is refused rather than
        producing one resting on files nothing has promised to keep.

        RESYNC and DETACH ask it of the FORK: a fork is made and maintained by
        the native metastore, so a relation held anywhere else cannot be one,
        and its connector has nothing to resync or detach.

        Answered PER RELATION rather than as a class attribute because one
        connector serves many workspaces and they need not share a metastore -
        OpteryxConnector fronts the native catalog for one workspace and an
        external metastore for the next.
        """
        return False

    @property
    def __mode__(self):  # pragma: no cover
        raise NotImplementedError("__mode__ not defined")

    @property
    def interal_only(self):
        return False

    def locate_object(self, name: str) -> Tuple[Optional[Any], Any]:
        """
        Determine if a name refers to a table, view, or doesn't exist.

        This method allows the query planner to determine object type before
        attempting to read it.

        Args:
            name: The fully qualified or relative name of the object

        Returns:
            Tuple of (TableType | None, metadata):
            - If object exists: (TableType.Table or TableType.View, metadata object)
            - If object doesn't exist: (None, None)

        Note:
            Default implementation returns None. Connectors that support views
            or have catalog capabilities should override this method.
        """
        return None, None

    def update_comment(self, object_name: str, comment: str, describer: str = "system"):
        """
        Update the comment/description for an object (table or view).

        Default implementation will locate the object and attempt to delegate
        to connector-specific comment/set methods if available.
        """
        # Determine object type first
        object_type, _ = self.locate_object(object_name)

        if object_type not in (TableType.View, TableType.Table):
            # Let callers decide how to handle missing objects
            raise DatasetNotFoundError(connector=self, dataset=object_name)

        # Prefer a generic `set_comment` if connector implements it
        if getattr(self, "set_comment", None) is not None:
            return self.set_comment(object_name, comment, describer=describer)

        raise NotImplementedError("Connector does not support updating comments for this object")

    def table_engine(self, name: str, **kwargs):  # pragma: no cover
        """
        Create a transient table reader for the specified dataset.

        Args:
            name: Dataset name/path
            **kwargs: Additional parameters (telemetry, etc.)

        Returns:
            A table reader instance (e.g., OpteryxTable, FileSystemTable)

        Note:
            Default implementation returns None. Gateway connectors must override
            this method to return appropriate table reader instances.
        """
        return None


class BaseTable:
    """
    Base class for transient table readers.

    Table readers are created per-query to read specific datasets.
    They have dataset, telemetry, and schema attributes, and implement
    the actual data reading logic.

    Examples: OpteryxTable, FileSystemTable, legacy monolithic connectors
    """

    # Capability declarations - what this table reader supports
    supports_diachronic = False  # Time-travel/temporal queries
    supports_version_travel = False  # VERSION AS OF <snapshot id / PREVIOUS>
    supports_predicate_pushdown = False  # Filter pushdown to storage
    supports_limit_pushdown = False  # Limit pushdown to storage
    # LIMIT pushed on top of a pushed predicate. Only a reader that counts the LIMIT
    # against rows that SURVIVED the pushed predicate may set this; a reader that caps
    # rows before filtering returns the wrong rows.
    supports_filtered_limit_pushdown = False
    supports_topn_pushdown = False  # ORDER BY ... LIMIT n honoured by the reader (see TopNPushable)
    supports_aggregate_pushdown = False  # one read = the complete aggregate (see AggregatePushable)
    supports_distinct_pushdown = False  # one read = deduplicated rows (see DistinctPushable)
    supports_statistics = False  # Statistics gathering
    supports_async = False  # Asynchronous reads
    requires_variables = False  # the binder hands the reader the query's system variables (`.variables`)
    # Serves `row_group_key_bounds`: per-row-group integer min/max (and proven distinct
    # count) of one column, from footers it has already parsed (GroupLimitKeyBoundStrategy).
    supports_row_group_key_bounds = False

    # This reader honours a SCAN-DECLARED DrakenType.TIMESTAMP64 on a column its
    # files store as INT64, emitting the int64 payload verbatim under a
    # TIMESTAMP64 tag (plus the unit descriptor). The temporal-ness comes from
    # SQL, not the file — see TimestampCastSinkStrategy, which retypes the scan
    # output for `<int64 column>::TIMESTAMP[unit]` and REQUIRES this capability.
    #
    # A reader that decodes exactly the type its footer declares must leave this
    # False: the strategy then leaves the cast alone (an unoptimised cast, never
    # a mistyped column). Declaring it without implementing the retag makes the
    # plan and the reader disagree about a column's type.
    supports_int64_timestamp_retag = False

    # How this reader's Avro / ORC data files are matched to the relation's columns.
    # True: by Iceberg id (`field-id` / `iceberg.id`), against the TABLE's schema (a
    # catalog table). False: by name, against the first file (a folder of .avro / .orc
    # files; for Avro, as READ_AVRO).
    data_files_match_field_ids = False

    def declared_nested_fields(self):
        """{field id: NestedField}: the shape this source declares for each nested column, which a scan
        verifies each data file against. None declared = {} (the file is the schema)."""
        return {}

    # For a reader with NO file manifest (a remote database, where the rows come
    # over a socket rather than from files the engine reads itself): the
    # operator-registry name of the physical scan node that serves it. The
    # physical planner dispatches manifest-backed scans on the dataset's file
    # format; this is the explicit route for everything else. None (the default)
    # means the reader is manifest-backed or internal, and the planner's other
    # branches apply. Naming a reader here is a promise that the plan compiler
    # has a native Source for it — see _compile_scan.
    scan_reader = None

    # This reader filters its own rows by the caller's access (information_schema
    # emits only rows about relations the caller may read), so the binder's
    # relation-level READ gate does not apply to it.
    self_governs_permissions = False

    # When the data this reader serves was committed (ms since epoch), for readers
    # backed by a commit log. None when there is no commit to name.
    dataset_committed_at = None

    @property
    def __mode__(self):  # pragma: no cover
        raise NotImplementedError("__mode__ not defined")

    def __init__(
        self,
        *,
        dataset: str = None,
        config: Dict[str, Any] = None,
        telemetry: QueryTelemetry,
        **kwargs,
    ) -> None:
        """
        Initialize the table reader with configuration.

        Args:
            dataset: The name of the dataset to read.
            config: Configuration information specific to the reader.
            telemetry: Query telemetry object
        """
        if config is None:
            self.config = {}
        else:
            self.config = config.copy()
        self.dataset = dataset
        self.schema: RelationDescriptor = None
        self.telemetry = telemetry
        self.pushed_predicates: list = []
        # Embedding index columns this query SEARCHES (COSINE / MATCH bound to them):
        # a file without one is then an error, not NULL (RAG design §6.3). Set by the binder.
        self.searched_embedding_indexes: set = set()

    def get_dataset_schema(self) -> RelationDescriptor:  # pragma: no cover
        """
        Retrieve the schema of a dataset.

        Returns:
            A RelationDescriptor describing the dataset.
        """
        raise NotImplementedError("Subclasses must implement get_dataset_schema method.")

    def get_declared_schema(self) -> RelationDescriptor:
        """
        Retrieve the relation's REGISTERED schema, independent of any snapshot.

        This is what a WRITE needs. An INSERT maps its source columns onto the
        target's declared columns and never reads the target's data, so it must
        not be gated on the target having any: a relation that exists but has
        never been committed to has a schema, and the first INSERT into it is
        exactly the statement that gives it data.

        For a reader whose schema is not versioned per snapshot this IS the
        schema `get_dataset_schema` returns, so that is the definition here. A
        reader that resolves its schema through a snapshot must override this
        and read the registered schema directly - see `OpteryxTable`.

        Returns:
            A RelationDescriptor describing the relation's declared schema.
        """
        return self.get_dataset_schema()

    def embedding_identity(self) -> str:
        """The embedder that made this table's embedding index (its `embedding_identity`
        table property).

        Asked only of a table whose schema holds an embedding index column, so a reader
        that can carry one must override this; any other reader reaching here is a bug.
        """
        raise NotImplementedError(f"{type(self).__name__} cannot carry an embedding index.")

    def get_dataset_metadata(self) -> Tuple[RelationDescriptor, Optional[Any]]:
        """
        Retrieve the dataset's schema and its Manifest (file list + statistics).

        A reader with no manifest returns its schema and None - the binder then
        binds the schema alone. Manifest-backed readers override this.
        """
        return self.get_dataset_schema(), None

    # Commit-log history for SHOW SNAPSHOTS / SHOW ALL SNAPSHOTS / SHOW LINEAGE /
    # SHOW SOURCES. None means this reader has NO commit log - distinct from an
    # empty history, and the Show visitor tells the two apart. Readers backed by a
    # commit log override these.
    def get_snapshots(self) -> Optional[list]:
        return None

    def get_all_snapshots(self) -> Optional[list]:
        return None

    def get_lineage(self) -> Optional[list]:
        return None

    def get_sources(self) -> Optional[list]:
        return None

    def read_dataset(self, **kwargs) -> Iterable:  # pragma: no cover
        """
        Read a dataset and return a reader object.

        Args:
            dataset_name: Name of the dataset.

        Returns:
            A reader object for iterating over the dataset.
        """
        raise NotImplementedError("Subclasses must implement read_dataset method.")
