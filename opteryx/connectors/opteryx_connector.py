# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Opteryx Connector - Refactored Architecture

Architecture:
- OpteryxConnector: Long-lived catalog gateway (handles catalog operations, views, introspection)
- OpteryxTable: Transient table-specific engine (handles data reading for one table)
"""

import logging
import threading
import time
from collections import OrderedDict
from typing import Any, Dict, List, Optional, Tuple

from opteryx.connectors import TableType

logger = logging.getLogger(__name__)

from opteryx.connectors.base.base_connector import BaseTable
from opteryx.connectors.capabilities import Diachronic, Eidetic, PredicatePushable, TopNPushable, Writable
from opteryx.connectors.capabilities.topn_pushable import single_physical_column_topn
from opteryx.connectors.capabilities.writable import EgressRefusal
from opteryx.connectors.manifest_disk_cache import CachingFileIO
from opteryx.connectors.manifest_disk_cache import manifest_cache_tiers
from opteryx.exceptions import (
    CollectionNotEmptyError,
    DatasetMetadataReadError,
    DatasetNotFoundError,
    DatasetReadError,
    InvalidInternalStateError,
    UnsupportedSyntaxError,
)
from opteryx.exceptions import md_code
from opteryx.models import Manifest
from opteryx.models.dataset_format import AVRO
from opteryx.models.dataset_format import ORC
from opteryx.models.dataset_format import manifest_format
from opteryx.types.logical_type import LogicalCategory
from opteryx.types.schema import TEXT_INDEX_PURPOSE
from opteryx.types.schema import is_vector_index
from opteryx.types.schema import SchemaColumn, RelationSchema, ColumnDescriptor, RelationDescriptor, NestedField


def _accepts_include_expired(loader) -> bool:
    """Whether this catalog's `load_dataset` can be asked for tombstones.

    `SHOW ALL SNAPSHOTS FOR` needs a catalog new enough to read expired
    snapshots, and a deployment can be mid-upgrade. Asked of the signature
    rather than caught as a TypeError from the call: a TypeError raised INSIDE
    the loader looks identical from out here, and reporting a real fault as
    "this catalog is too old" sends whoever reads it looking in the wrong
    place. A loader taking **kwargs is taken at its word.
    """
    import inspect

    try:
        parameters = inspect.signature(loader).parameters
    except (TypeError, ValueError):  # pragma: no cover - unintrospectable callable
        return True
    if "include_expired" in parameters:
        return True
    return any(p.kind is inspect.Parameter.VAR_KEYWORD for p in parameters.values())


def _table_properties(dataset) -> dict:
    """A dataset's properties, as it says them itself where it can: an Iceberg table's are
    not all spelled as the engine spells its own."""
    properties = getattr(dataset, "table_properties", None)
    return dataset.metadata.properties if properties is None else properties


class OpteryxTable(BaseTable, Diachronic, PredicatePushable, TopNPushable):
    """
    Plan-time table metadata provider for Opteryx tables.

    This is a transient object created per-table during planning that handles:
    - Schema resolution
    - Manifest building (file list + statistics)
    - Time-travel query resolution

    This class is PLAN-TIME ONLY - it does not perform any data reading.
    Execution uses generic filesystem readers based on file paths from the manifest.

    It derives ``BaseTable`` for the same reason every other table engine does:
    the optimizer probes capabilities off the table engine the binder puts on
    ``Scan.connector``, and ``BaseTable`` is where the full set of capability
    defaults lives. Declaring them by hand here instead left this class blind to
    every capability added later - which is exactly how it came to be missing
    ``supports_int64_timestamp_retag``.
    """

    __mode__ = "Blob"
    __type__ = "OPTERYX"
    __synchronousity__ = "asynchronous"

    # Capability declarations (for plan-time). Only the ones that differ from
    # the BaseTable defaults belong here.
    supports_diachronic = True  # Time-travel queries
    supports_version_travel = True  # VERSION AS OF <snapshot id / PREVIOUS>
    supports_statistics = True  # Manifest provides stats
    supports_predicate_pushdown = True  # Allow optimizer to push predicates to reader
    supports_limit_pushdown = True  # Allow optimizer to push LIMIT to OpteryxTable
    # Served by ParquetReadNode (see below), which consumes the single-key
    # top-N spec.
    supports_topn_pushdown = True
    # The reader that serves a catalog scan is not this class - it is chosen
    # from the manifest's file formats (physical_planner
    # `_scan_reader_for_manifest`): PARQUET, or AVRO (Iceberg Avro data files;
    # docs/ICEBERG_AVRO_ORC_DATA_FILES_DESIGN.md). The parquet reader is
    # ParquetReadNode, which honours a scan-declared TIMESTAMP64 on an
    # int64-stored column; this flag describes that reader only, and the Avro
    # reader decodes timestamps as the Avro schema declares them.
    supports_int64_timestamp_retag = True
    data_files_match_field_ids = True  # Iceberg Avro data files carry a field-id per field
    # Parquet data files' footers serve per-row-group key units at plan time
    # (GroupLimitKeyBoundStrategy); declined for AVRO / ORC in _declare_reader_capabilities.
    supports_row_group_key_bounds = True

    @property
    def schema_id(self):
        """The schema the relation is read under; None when it has no snapshot."""
        return None if self.snapshot is None else self.snapshot.schema_id

    def absent_column_values(self, names):
        """An Iceberg file may leave out a column it is partitioned by; its rows then hold
        the partition value. The Opteryx catalog's tables have no such files."""
        field_ids = {column.name: column.field_id for column in self.schema.columns}
        found = {name: self.table.partition_values(field_ids[name], self.snapshot.snapshot_id)
                 for name in names if name in field_ids}
        return {name: values for name, values in found.items() if values}

    def parquet_field_names(self):
        """An Iceberg column is its field id, whatever a file calls it: a rename changes no
        file. The Opteryx catalog's own files are rewritten with the new name, and it says
        nothing here."""
        mapping = getattr(self.table, "field_ids_by_file_name", None)
        if mapping is None:
            return None
        from opteryx.connectors.parquet_io.pool_reader import FieldNames

        names = {column.field_id: column.name for column in self.schema.columns}
        vectors = {
            column.name: column.column_type.logical.dimension
            for column in self.schema.columns
            if is_vector_index(column)
        }
        return FieldNames(names, mapping, vectors)

    def declared_nested_fields(self):
        """{field id: NestedField} for each nested column the catalog declared a shape for."""
        return {
            column.field_id: column.nested
            for column in self.schema.columns
            if column.nested is not None and column.field_id is not None
        }

    PUSHABLE_OPS: Dict[str, bool] = {
        "Eq": True,
        "NotEq": True,
        "Gt": True,
        "GtEq": True,
        "Lt": True,
        "LtEq": True,
        "Like": True,
        "NotLike": True,
        "ILike": True,
        "NotILike": True,
        "InStr": True,
        "NotInStr": True,
        "IInStr": True,
        "NotIInStr": True,
        "InList": True,
        "NotInList": True,
        "RLike": True,
        "NotRLike": True,
        # LIKE ANY / NOT LIKE ALL lower to draken_like_any (or, unanchored, to a
        # tyran RLIKE after pushdown) - the same c-native VM a Filter runs.
        "AnyOpLike": True,
        "AllOpNotLike": True,
        "Between": True,
        "IsNull": True,
        "IsNotNull": True,
        "IsEmpty": True,
        "IsNotEmpty": True,
    }

    def __init__(self, dataset: str, catalog, workspace: str, **kwargs):
        """
        Initialize the plan-time table metadata provider.

        Args:
            dataset: The table name (after catalog prefix is removed)
            catalog: The Opteryx Catalog instance
            workspace: The workspace name
            **kwargs: Additional parameters (telemetry, etc.)
        """
        # Resolved up front by the catalog resolution step, if available, so we
        # can skip the per-table catalog round trip below.
        prefetched_table = kwargs.pop("prefetched_table", None)
        # `workspace name -> catalog`, handed in by OpteryxConnector.table_engine
        # (its `_get_catalog`). A receipt names sources across workspace
        # boundaries (PROVENANCE_DESIGN.md S4.4), and `self.catalog` can only
        # answer for this table's own workspace; SHOW LINEAGE needs the others
        # to say whether a source snapshot still exists. Optional, because this
        # class is also constructed directly over one catalog, and then a
        # foreign source's existence is simply unknown rather than an error.
        catalog_resolver = kwargs.pop("catalog_resolver", None)

        Diachronic.__init__(self, **kwargs)
        PredicatePushable.__init__(self, **kwargs)

        self.dataset = dataset.replace("/", ".")
        self.catalog = catalog
        self.workspace = workspace
        self.telemetry = kwargs.get("telemetry")
        self._catalog_resolver = catalog_resolver
        # (dataset, snapshot_id) -> bool | None, for one statement: this object
        # is built per Scan per statement, so a cache on it lives exactly as
        # long as the SHOW LINEAGE that fills it. See `_source_snapshot_exists`.
        self._source_exists_cache: dict = {}

        # Initialize state
        self.snapshot_id = None
        self.snapshot = None
        self.dataset_committed_at = None
        self.schema = None
        self.manifest = None
        # Not set by BaseTable.__init__, which this class does not run: see BaseTable.
        self.searched_embedding_indexes: set = set()
        self.searched_text_indexes: set = set()

        # Load table from catalog
        from opteryx_catalog.exceptions import DatasetNotFound

        try:
            if prefetched_table is not None:
                self.table = prefetched_table
            else:
                self.table = self.catalog.load_dataset(self.dataset)
            self.snapshot = self.table.snapshot()
            self.snapshot_id = None if self.snapshot is None else self.snapshot.snapshot_id
        except DatasetNotFound as exc:
            # Only on the failure path, so a real read pays nothing: a property graph
            # shares the namespace, and "not found" would send the reader hunting a typo.
            # `table_engine` catches this and serves the graph's structure instead.
            if self.catalog.property_graph_exists(_collection_and_name(self.dataset)):
                from opteryx.connectors.property_graph_structure import PropertyGraphRelation

                raise PropertyGraphRelation(self.dataset) from exc
            raise DatasetNotFoundError(dataset=self.dataset, connector=self.__type__) from exc

    @property
    def filesystem(self):
        """The filesystem this table's data files must be read with, or None for the
        platform's own (`resolve_scan_filesystem`). An external catalog can vend a
        storage credential with a table; its dataset then supplies a filesystem
        holding that credential as `data_filesystem`."""
        return getattr(self.table, "data_filesystem", None)

    @property
    def storage_type(self):
        return getattr(self.filesystem, "storage_type", None)

    def can_push_topn(self, order_by) -> bool:
        return single_physical_column_topn(order_by)

    @staticmethod
    def _normalize_type(
        raw_type: Any, default: Optional[LogicalCategory] = LogicalCategory.VARCHAR
    ) -> Optional[LogicalCategory]:
        if isinstance(raw_type, LogicalCategory):
            return raw_type

        candidate = raw_type
        if getattr(raw_type, "name", None) is not None:
            candidate = raw_type.name
        elif getattr(raw_type, "value", None) is not None:
            candidate = raw_type.value

        if candidate is None:
            return default

        from opteryx.types.logical_type import try_parse_column_type

        parsed = try_parse_column_type(str(candidate))
        if parsed is not None:
            return parsed.category
        # DECIMAL and ARRAY are stored bare, their precision/scale and element
        # type in separate columns, so the bare name does not parse. They are
        # still those categories - defaulting them to VARCHAR here silently
        # turned every such column into a string.
        bare = str(candidate).upper()
        if bare in ("DECIMAL", "ARRAY"):
            return LogicalCategory(bare)
        return default

    @classmethod
    def _normalize_schema(
        cls, schema: Any, relation_name: Optional[str] = None
    ) -> RelationDescriptor:
        # A catalog describes its relations; it never hands over BOUND columns -
        # those carry identities minted in some other binding (architect ruling
        # 2026-09-26: no dual path). Read one through the generic branch below
        # and it has no `.type`, so it would come back silently as VARCHAR.
        if isinstance(schema, RelationSchema):
            raise DatasetReadError(
                f"The catalog described {relation_name or schema.name} with a bound "
                "RelationSchema; a catalog must describe relations with a "
                "RelationDescriptor."
            )
        if isinstance(schema, RelationDescriptor):
            if relation_name:
                schema.name = relation_name
            return schema

        # A catalog that hands over no schema, or something that is not one, is
        # refused here rather than read as "no columns": defaulting `.columns`
        # to empty turned a raw stored column LIST into a relation with zero
        # columns, so `SELECT *` bound nothing and a named column was "not
        # found" - the real failure surfaced three layers later.
        if schema is None:
            raise DatasetReadError(
                f"The catalog returned no schema for {relation_name or 'the dataset'}."
            )
        columns = []
        for column in schema.columns:
            if isinstance(column, SchemaColumn):
                raise DatasetReadError(
                    f"The catalog described column {column.name} of "
                    f"{relation_name or getattr(schema, 'name', 'dataset')} as a bound "
                    "SchemaColumn; a catalog must describe columns with a ColumnDescriptor."
                )
            if isinstance(column, ColumnDescriptor):
                normalized = column
            else:
                name = getattr(column, "name", None)
                if name is None and isinstance(column, dict):
                    name = column.get("name")
                if name is None:
                    raise DatasetReadError(
                        f"The catalog described a column of "
                        f"{relation_name or getattr(schema, 'name', 'dataset')} with no name."
                    )

                raw_type = getattr(column, "type", None)
                if raw_type is None and isinstance(column, dict):
                    raw_type = column.get("type")
                raw_element_type = getattr(column, "element_type", None)
                if raw_element_type is None and isinstance(column, dict):
                    raw_element_type = column.get("element_type") or column.get("element-type")
                raw_field_id = getattr(column, "id", None)
                if raw_field_id is None and isinstance(column, dict):
                    raw_field_id = column.get("id")

                from opteryx.types import logical_type as _lt
                from opteryx.types.logical_type import _CATEGORY_TO_CANONICAL
                from opteryx.types.logical_type import try_parse_column_type
                _ot = cls._normalize_type(raw_type, default=LogicalCategory.VARCHAR)
                _et = (cls._normalize_type(raw_element_type, default=None)
                       if raw_element_type is not None else None)
                _p = getattr(column, "precision", None)
                _s = getattr(column, "scale", None)
                # Take the stored name at face value FIRST, and only fall back to
                # the LogicalCategory round-trip when it isn't a name we can parse.
                #
                # The category round-trip is lossy for any type carrying
                # information the category cannot hold, and it is lossy in a
                # direction that silently WIDENS: IPv4's category is INTEGER
                # (deliberately — that is what makes ordering, grouping and joins
                # run on the raw uint32), and so is every unsigned width's, so
                # `IPV4`, `UINT32` and `UINT64` all came back out of
                # _CATEGORY_TO_CANONICAL as plain INT64. Descriptor destroyed,
                # scan retag never fires, addresses render as integers — and an
                # unsigned column silently becomes signed.
                #
                # Parsing the name directly is exact for all of those, and this
                # is behaviour-neutral for what the catalog stores TODAY:
                # `INTEGER`/`VARCHAR`/`TIMESTAMP`/`BOOLEAN`/`DOUBLE`/`BLOB` parse
                # to the same types the category path produced. It is what makes
                # a catalog that starts persisting exact type strings read back
                # correctly, with no second change needed here.
                #
                # DECIMAL and ARRAY deliberately fall THROUGH: the catalog stores
                # them bare, with precision/scale and element-type in separate
                # columns, so the bare names do not parse (that is why this uses
                # try_parse_column_type rather than the fail-loud entry point) and
                # the parameter-aware branches below are still the only correct
                # readers for them. A parameterized `DECIMAL(10, 2)` in the stored
                # name is handled by the parse and never reaches them.
                _raw_name = getattr(raw_type, "name", None) or (
                    str(raw_type) if raw_type is not None else None
                )
                _exact = try_parse_column_type(str(_raw_name)) if _raw_name is not None else None
                if _exact is not None:
                    _ct = _exact
                elif _ot == LogicalCategory.DECIMAL and _p is not None and _s is not None:
                    _ct = _lt.DECIMAL(_p, _s)
                elif _ot == LogicalCategory.ARRAY:
                    _elem = _CATEGORY_TO_CANONICAL.get(_et, _lt.VARIANT) if _et is not None else _lt.VARIANT
                    _ct = _lt.ARRAY(_elem)
                else:
                    _ct = _CATEGORY_TO_CANONICAL.get(_ot)
                # A catalog that declares a nested column's shape (Iceberg) hands it over as plain
                # tuples; this verifies data files against it (NestedField).
                raw_nested = getattr(column, "nested", None)
                if raw_nested is None and isinstance(column, dict):
                    raw_nested = column.get("nested")
                normalized = ColumnDescriptor(
                    name=name,
                    column_type=_ct,
                    nullable=getattr(column, "nullable", True),
                    field_id=raw_field_id,
                    nested=None if raw_nested is None else NestedField.from_tuple(raw_nested),
                    # An embedding column (docs/RAG_EMBEDDING_COLUMN_DESIGN.md) is told apart
                    # by this alone; dropping it would make it an ordinary, visible VECTOR.
                    purpose=column.get("purpose") if isinstance(column, dict) else column.purpose,
                )

            columns.append(normalized)

        return RelationDescriptor(
            name=relation_name or getattr(schema, "name", "dataset"), columns=columns
        )

    def get_dataset_schema(self) -> RelationDescriptor:
        """
        Get the dataset's column schema, without building a Manifest.

        Same schema `get_dataset_metadata` returns, resolved from the same snapshot,
        reached without the `table.scan()` that lists every data file and its
        per-column statistics. That scan is the expensive half of reading a catalog
        relation and it is worth skipping only for a caller that will never look at a
        file - the edit-time check, which stops at the end of binding.

        Every other caller wants `get_dataset_metadata`: a Scan bound through here
        carries no manifest, so it cannot be pruned, costed or turned into a physical
        plan.

        A relation with nothing committed resolves to no snapshot at all (see
        `_resolve_snapshot`) and is served its DECLARED schema. That branch is
        shared with `get_dataset_metadata` so the edit-time check and the run
        cannot disagree about whether such a relation is readable.

        Returns:
            RelationDescriptor
        """
        self._resolve_snapshot()
        if self.snapshot is None:
            self.dataset_committed_at = None
            return self.get_declared_schema()
        raw_schema = self.table.schema(self.snapshot.schema_id)
        self.schema = self._normalize_schema(raw_schema, relation_name=self.dataset)
        self.dataset_committed_at = self.snapshot.timestamp_ms
        return self.schema

    def get_declared_schema(self) -> RelationDescriptor:
        """The dataset's registered schema, read WITHOUT resolving a snapshot.

        Overrides `BaseTable.get_declared_schema` because this reader's schema
        is otherwise snapshot-scoped: every other schema path here goes through
        `_resolve_snapshot` and answers as of the snapshot it settles on. A
        write target has no snapshot to answer as of - a dataset created and not
        yet written to has a schema (`metadata.current_schema_id`) and zero
        snapshots, and reaching it through the snapshot-scoped path is what made
        the FIRST `INSERT INTO` a freshly-created relation impossible.

        Deliberately the CURRENT registered schema, not the current snapshot's:
        rows being inserted now must conform to the relation as it is declared
        now, not as it was at whatever commit the head points at.

        The read paths call this too, but only for a relation with nothing
        committed - where the declared schema is the only schema there is.

        Returns:
            RelationDescriptor
        """
        raw_schema = self.table.schema()
        if raw_schema is None:
            raise DatasetMetadataReadError(
                f"The dataset {self.dataset} has no registered schema."
            )
        self.schema = self._normalize_schema(raw_schema, relation_name=self.dataset)
        return self.schema

    def get_all_snapshots(self) -> list:
        """The same history plus the TOMBSTONES, for `SHOW ALL SNAPSHOTS FOR`.

        Expired snapshots are records of what is still restorable, not versions:
        their files are in the orphan quarantine or GCS soft-delete, reading one
        by id is refused everywhere, and the record itself is purged when the
        recovery window closes. The rows say so in `expired_at` and
        `is_queryable` - the two columns this form adds - rather than sitting
        in the list looking like history.

        Gated at MANIFEST (owner) by the binder, not READ like `get_snapshots`:
        what is asked here is what this relation is still holding in the restore
        window and how long it has, which is an operational question about the
        storage rather than a question about data the caller can already read.
        """
        return self._snapshot_rows(include_expired=True)

    def get_snapshots(self) -> list:
        """The relation's commit history, newest first, for `SHOW SNAPSHOTS FOR`.

        Rows are the `opteryx.models.snapshot_history` shape, not the catalog's
        `Snapshot` dataclass: normalizing HERE is what keeps that module free of
        any opteryx_catalog import, so the statement's output shape is defined
        once and a second connector with a commit log answers it by producing
        the same dicts.

        This reloads the dataset with `load_history=True` rather than reading
        `self.table`, which was loaded without it and therefore carries only the
        current snapshot - the same reload `_resolve_snapshot` performs for time
        travel. It is a second catalog round trip and it is the statement's whole
        result, so it is paid on this path only, never on a normal read.

        Ordering is decided here, once: `snapshots_to_morsel` emits rows in the
        order it receives them. Newest first, breaking ties on `snapshot_id` so
        two commits sharing a millisecond do not order arbitrarily between runs.

        Expired snapshots are absent - the catalog's loader tombstones them out
        of the history it returns. A TAGGED snapshot can never be one of them: a
        tag holds its snapshot from expiry, which is why the `tags` column is
        also the answer to "why is this old snapshot still here". The ALL form
        above is the one statement that sees them.
        """
        return self._snapshot_rows(include_expired=False)

    def _snapshot_rows(self, include_expired: bool) -> list:
        """The rows behind both SHOW SNAPSHOTS forms. One implementation, so the
        two cannot order, tag or count a history differently."""
        from opteryx.models.snapshot_history import SnapshotRows
        from opteryx.models.snapshot_history import normalize_snapshot

        if include_expired:
            # A deployment can be mid-upgrade: the engine has the statement and
            # the catalog cannot answer it. Refused, rather than quietly served
            # the live history under a statement that asked for more.
            if not _accepts_include_expired(self.catalog.load_dataset):
                from opteryx.exceptions import UnsupportedSyntaxError

                raise UnsupportedSyntaxError(
                    "`SHOW ALL SNAPSHOTS FOR` needs a catalog that can read expired "
                    "snapshots; this deployment's catalog cannot. `SHOW SNAPSHOTS FOR` "
                    "answers the live history."
                )
            dataset = self.catalog.load_dataset(
                self.dataset, load_history=True, include_expired=True
            )
        else:
            dataset = self.catalog.load_dataset(self.dataset, load_history=True)
        snapshots = list(dataset.snapshots())
        # Tombstones arrive in a list of their own and are merged only here: to
        # the catalog they are not history, and to this statement they are rows.
        expired = list(dataset.expired_snapshots()) if include_expired else []
        if not snapshots and not expired:
            return SnapshotRows((), include_expiry=include_expired)

        # The catalog's head pointer. `current`, not `latest`: a rollback moves
        # it BACKWARDS, so the snapshot it names is not necessarily the newest
        # one generated - the same reason the stored key has always been
        # `current-snapshot-id`.
        current_snapshot_id = dataset.metadata.current_snapshot_id
        ordered = sorted(
            snapshots + expired, key=lambda s: (s.timestamp_ms, s.snapshot_id), reverse=True
        )

        # Tags point AT snapshots, so they are grouped by target here rather than
        # read off each snapshot. One subcollection read for the whole statement,
        # on a path that is already doing a full history load.
        tags_by_snapshot: dict = {}
        for tag in self.catalog.list_tags(self.dataset):
            tags_by_snapshot.setdefault(tag["snapshot-id"], []).append(tag["name"])

        # `current` and `previous` are VIRTUAL tags: neither is in the tags
        # subcollection and neither pins anything, they simply name the snapshots
        # those two words resolve to today. They appear in this column because
        # that is where a reader looks to find out what a name resolves to, and
        # `VERSION AS OF current` reads exactly like `VERSION AS OF <any real
        # tag>`. They are added here, after the real tags, so no dataset can be
        # missing them and none can have two. `create_tag` refuses both names for
        # the same reason.
        #
        # `previous` is the previous version of the DATA, NOT the previous
        # snapshot: compaction and statistics refresh commit snapshots that
        # rewrite files without changing a row, and putting `previous` on one of
        # those would name a snapshot holding exactly the data an unqualified read
        # already returns - a time-travel answer indistinguishable from no time
        # travel at all. `previous_user_snapshot` walks past them, and is the SAME
        # resolver `VERSION AS OF PREVIOUS` reads through, so the name shown here
        # and the name written in SQL cannot drift apart.
        #
        # The dataset is already history-loaded, so that walk's parent hops are in
        # memory - this column costs no extra catalog round trip.
        previous_snapshot = dataset.previous_user_snapshot()
        previous_snapshot_id = (
            previous_snapshot.snapshot_id if previous_snapshot is not None else None
        )

        def _virtual_tags(snapshot_id: int) -> list:
            # Ordered, not sorted: `current` before `previous` reads as the
            # timeline does. The two cannot land on the same snapshot -
            # `previous_user_snapshot` begins its second walk at the parent of the
            # user commit the head rests on, so it can never return the head.
            names = []
            if current_snapshot_id is not None and snapshot_id == current_snapshot_id:
                names.append("current")
            if previous_snapshot_id is not None and snapshot_id == previous_snapshot_id:
                names.append("previous")
            return names

        return SnapshotRows(
            (
                normalize_snapshot(
                    snapshot,
                    current_snapshot_id,
                    tags=sorted(tags_by_snapshot.get(snapshot.snapshot_id, []))
                    + _virtual_tags(snapshot.snapshot_id),
                    include_expiry=include_expired,
                )
                for snapshot in ordered
            ),
            include_expiry=include_expired,
        )

    def get_lineage(self) -> list:
        """The relation's receipts, newest snapshot first, for `SHOW LINEAGE FOR`.

        Rows are the `opteryx.models.lineage_history` shape, normalized here
        for the reason `get_snapshots` normalizes: that module must not import
        opteryx_catalog. The same `load_history=True` reload, paid on this path
        only - the receipt is a field of each snapshot document, so listing
        them is the history load and nothing cheaper.

        Names are returned WHOLE. Elision is the binder's (visit_show_lineage):
        it has the session, this class does not, and a connector that decided
        what a caller may see would be a second permissions implementation.

        `source_exists` is resolved here, though, because it is a catalog
        question: does the snapshot the receipt names still exist in the
        workspace it names? Every distinct (dataset, snapshot) pair costs one
        lookup, once - see `_source_snapshot_exists`.
        """
        from opteryx.models.lineage_history import normalize_lineage

        dataset = self.catalog.load_dataset(self.dataset, load_history=True)
        snapshots = dataset.snapshots()
        if not snapshots:
            return []

        current_snapshot_id = dataset.metadata.current_snapshot_id
        # The same order as SHOW SNAPSHOTS, decided by the same key, so the two
        # statements list a history identically.
        ordered = sorted(
            snapshots, key=lambda s: (s.timestamp_ms, s.snapshot_id), reverse=True
        )

        rows = []
        for snapshot in ordered:
            rows.extend(normalize_lineage(snapshot, current_snapshot_id))
        for row in rows:
            if row["source_dataset"] is not None:
                row["source_exists"] = self._source_snapshot_exists(
                    row["source_dataset"], row["source_snapshot_id"]
                )
        return rows

    def _source_snapshot_exists(self, source: str, snapshot_id) -> Optional[bool]:
        """Whether `snapshot_id` of the fully-qualified `source` can still be
        read - True, False, or None for "could not look".

        None is an answer of its own and never a failure of the statement: the
        receipt is the history, and a source workspace that is unreachable, or
        one this connector cannot resolve a catalog for, must not take the
        history down with it. A source with no snapshot id was read before its
        first commit; there is no snapshot to look for, and None is the honest
        answer rather than False, which would say a version had expired.

        A source dataset that no longer exists is False, not None: the snapshot
        certainly cannot be read, and that is the fact the column reports.

        Cached per (dataset, snapshot) on this object. A receipt that names
        the same upstream at the same version across fifty commits - which is
        what a scheduled append against a slow-moving source looks like - is
        one catalog read, not fifty.
        """
        if snapshot_id is None:
            return None
        key = (source, snapshot_id)
        if key in self._source_exists_cache:
            return self._source_exists_cache[key]

        from opteryx_catalog.exceptions import DatasetNotFound

        workspace, _, relative = str(source).partition(".")
        verdict: Optional[bool]
        try:
            if workspace == self.workspace:
                catalog = self.catalog
            elif self._catalog_resolver is not None:
                catalog = self._catalog_resolver(workspace)
            else:
                catalog = None
            if catalog is None or not relative:
                verdict = None
            else:
                verdict = catalog.load_dataset(relative).snapshot(snapshot_id) is not None
        except DatasetNotFound:
            verdict = False
        except Exception:  # noqa: BLE001 - see docstring: unknown, never fatal
            verdict = None
        self._source_exists_cache[key] = verdict
        return verdict

    def get_sources(self) -> list:
        """The relation's standing source list, for `SHOW SOURCES FOR`.

        Rows are the `opteryx.models.source_list` shape. Read off the dataset
        this object already loaded - `sources` is maintained ON the dataset
        document precisely so that answering this costs one document read
        (PROVENANCE_DESIGN.md S2.2), so unlike the two history statements this
        one performs no reload.

        A dataset object with no `sources` attribute at all is one from a
        catalog older than the field. That is reported as an empty list with
        `complete` unknown (None), which is what it is: the catalog did not
        say, and a fabricated `false` would claim it had.

        Names are returned whole; elision is the binder's, as for lineage.
        """
        from opteryx.models.source_list import normalize_sources

        metadata = self.table.metadata
        names = getattr(metadata, "sources", None)
        complete = getattr(metadata, "sources_complete", None)
        return normalize_sources(list(names or []), complete)

    def _resolve_snapshot(self) -> None:
        """Settle which snapshot this read sees, honouring time travel.

        Sets `self.snapshot` and `self.snapshot_id`. Shared by the schema-only and
        the full-metadata reads so a statement cannot resolve to one snapshot when
        checked and a different one when run.
        """
        if self.version_tag is not None:
            # A tag is resolved by NAME, through the catalog, as one document get
            # by id - `tags/{name}` under the dataset. NOT by scanning any
            # in-memory tag map: that map is populated only by a history load, and
            # this path deliberately does not do one, so a scan would find nothing
            # and report every tag as unknown.
            #
            # A tag pins its snapshot from expiry for as long as it exists, so a
            # tag that resolves to a snapshot which then cannot be read is a BROKEN
            # PIN, not a stale reference to shrug at. Both failures below say what
            # they are and stop; neither falls back to current data, which would
            # answer a question about February with March's numbers.
            from opteryx_catalog.exceptions import TagNotFound

            if self.version_tag.lower() == "current":
                # The virtual tag. It names the head, which is where an
                # unqualified read already goes, so this resolves without a
                # catalog lookup and cannot fail the way a real tag can. It
                # exists so the name a reader sees in `SHOW SNAPSHOTS` is a name
                # they can also write - and `create_tag` refuses to let anything
                # take it, so no real tag can shadow this branch.
                self.snapshot = self.table.snapshot()
                if self.snapshot is None:
                    raise DatasetReadError(
                        f"The dataset {self.dataset} exists, but no data has been "
                        "committed to it yet."
                    )
                self.snapshot_id = self.snapshot.snapshot_id
                return

            try:
                snapshot_id = self.catalog.resolve_tag(self.dataset, self.version_tag)
            except TagNotFound as exc:
                # Translated at the boundary, as DatasetNotFound already is above:
                # a catalog exception type is not something a reader of SQL should
                # ever see. Deliberately does NOT list the tags that do exist -
                # someone who cannot see a dataset's tags must not learn them from
                # a failed guess.
                raise DatasetReadError(
                    f"No tag {self.version_tag} on {self.dataset}."
                ) from exc

            target = self.table.snapshot(snapshot_id)
            if target is None:
                raise DatasetReadError(
                    f"Tag {self.version_tag} of {self.dataset} names snapshot {snapshot_id}, "
                    "which could not be read. A tag holds its snapshot from expiry, so this "
                    "is a broken pin rather than an expired version."
                )

            self.snapshot_id = target.snapshot_id
            self.snapshot = target

        elif self.version is not None:
            # No history reload: the current snapshot is already in memory (set at
            # construction), and a snapshot fetched by id is a single targeted
            # lookup (Dataset.snapshot's own doc, not the whole history) - see
            # Dataset.snapshot in opteryx_catalog. VERSION AS OF never needs every
            # snapshot, only the one it names.
            current = self.table.snapshot()
            if current is None:
                raise DatasetReadError(
                    f"The dataset {self.dataset} exists, but no data has been committed to it yet."
                )

            if self.version == 0:
                # The rewriter's sentinel for VERSION AS OF PREVIOUS.
                #
                # NOT `current.parent_snapshot_id`. Somebody asking for the
                # previous version is asking about their DATA, and compaction
                # and statistics refresh commit snapshots that change no rows -
                # so the literal parent is routinely the same data this read
                # would return with no time-travel clause at all, which is the
                # one answer a time-travel read must never give. The catalog
                # walks past those; see `previous_user_snapshot`.
                previous = self.table.previous_user_snapshot()
                if previous is None:
                    raise DatasetReadError(
                        f"No previous version for {self.dataset} - snapshot "
                        f"{current.snapshot_id} is the earliest version of its data."
                    )
                target_id = previous.snapshot_id
            else:
                target_id = self.version

            target = self.table.snapshot(target_id)
            if target is None:
                raise DatasetReadError(
                    f"No snapshot {target_id} for dataset {self.dataset} - it may not exist, or may have expired."
                )

            self.snapshot_id = target.snapshot_id
            self.snapshot = target

        elif self.at_date is not None:
            # reload the dataset with history enabled
            self.table = self.catalog.load_dataset(self.dataset, load_history=True)
            snapshots = self.table.snapshots()

            if not snapshots:
                raise DatasetReadError("No data available for the specified date.")

            # Only the history the head can actually see. A rollback moves the
            # head backwards and leaves the snapshots it moved off live, so
            # without this a point-in-time read would happily return the version
            # that was rolled back - the one version the dataset's owner has
            # said nobody should be reading. Naming such a snapshot's id
            # explicitly still reads it: the version is retired, not hidden.
            #
            # The rule lives in the catalog (`visible_history`), with the
            # `last_user_snapshot` and expiration uses of it, so a rolled-off
            # snapshot cannot be invisible to one of them and visible to another.
            from opteryx_catalog.catalog.dataset import visible_history

            snapshots = visible_history(self.table.snapshot(), snapshots)
            if not snapshots:
                raise DatasetReadError("No data available for the specified date.")

            snapshots = sorted(snapshots, key=lambda s: s.timestamp_ms, reverse=False)

            # Honor dates before the first snapshot by rejecting them, but treat
            # dates after the newest snapshot as selecting the newest snapshot
            first_committed = snapshots[0].timestamp_ms
            last_committed = snapshots[-1].timestamp_ms

            at_ms = int(self.at_date.timestamp() * 1000)

            if at_ms < first_committed:
                # Point-in-time read is before our first snapshot — no data available then
                import datetime

                first_timestamp = datetime.datetime.fromtimestamp(first_committed / 1000)
                raise DatasetReadError(
                    f"No data available for the specified date - first available snapshot is {first_timestamp}."
                )
            elif at_ms > last_committed:
                # Point-in-time read after the newest snapshot — return the data
                # a read with no time-travel clause would return
                selected = snapshots[-1]
            else:
                selected = snapshots[0]
                for candidate in snapshots:
                    if candidate.timestamp_ms <= at_ms:
                        selected = candidate
                    else:
                        break

            self.snapshot_id = selected.snapshot_id
            self.snapshot = self.table.snapshot(self.snapshot_id)

            # Only reachable from this branch: a snapshot the history listed but
            # the catalog would not hand back. It is NOT the no-data case handled
            # below - falling through to that would answer a question about
            # February with "this relation has never been written to".
            if self.snapshot is None:
                raise DatasetMetadataReadError(
                    f"Snapshot {self.snapshot_id} of {self.dataset} is in the relation's "
                    "history but could not be read."
                )

        else:
            # No time-travel clause: the read sees the head.
            #
            # A relation with NO head has a registered schema and has never been
            # committed to. That is the ONLY thing zero snapshots can mean here:
            # `truncate()` appends a snapshot rather than clearing the chain, and
            # nothing in the catalog ever clears `current-snapshot-id`, so this
            # cannot be a half-written document or an expiry artefact - and a
            # relation that does not exist at all raised DatasetNotFound before
            # this reader was constructed.
            #
            # Such a relation reads as the schema it declares and no rows, which
            # is the answer a TRUNCATEd relation already gives (its snapshot
            # carries an empty manifest, and the scan serves that as one empty
            # morsel). Erring here instead made the two states differ by an
            # exception while being identical in data.
            #
            # `snapshot` and `snapshot_id` are left None rather than filled with
            # a fabricated Snapshot: the two readers below branch on that
            # explicitly, so nothing downstream resolves a schema, a scan or a
            # commit timestamp against a snapshot that does not exist.
            self.snapshot = self.table.snapshot()
            self.snapshot_id = None if self.snapshot is None else self.snapshot.snapshot_id

    def embedding_identity(self) -> str:
        """The `embedding_identity` table property, off the dataset already loaded."""
        return _table_properties(self.table)["embedding_identity"]

    def get_dataset_metadata(self) -> Tuple[RelationDescriptor, Manifest]:
        """
        Get dataset schema and build manifest from catalog.

        Returns both schema and manifest to make the dual purpose explicit.
        The manifest is the snapshot's opteryx manifest parquet
        (`manifest_bytes()`), decoded natively - every backend serves that
        format, opteryx-iceberg included.

        Returns:
            Tuple of (RelationDescriptor, Manifest)
        """
        self._resolve_snapshot()

        # bounds_are_ordinal is asked of the DATASET, never assumed here. This
        # connector serves every metastore opteryx-catalog's `Dataset` interface
        # covers, and the encoding travels with whoever produced the bounds:
        # reading real values as ordinals (or the reverse) prunes files that hold
        # matching rows. A dataset that declares nothing is an ERROR, not a
        # defaulting case: True and False are each silently wrong for one of the
        # two dialects.
        # It is demanded even of an empty relation: the declaration is a
        # property of the metastore implementation, not of whether it holds
        # data, so a backend missing it fails on the first READ rather than
        # silently waiting for the first commit to corrupt pruning.
        bounds_are_ordinal = self.table.bounds_are_ordinal
        if bounds_are_ordinal is None:
            raise DatasetReadError(
                f"{type(self.table).__name__} does not declare `bounds_are_ordinal`, so the "
                "encoding of its manifest min/max bounds is unknown. Implementations of "
                "opteryx-catalog's `Dataset` must set it (True for Vector.ordinalize() keys, "
                "False for real decoded values); guessing either way silently corrupts pruning."
            )

        if self.snapshot is None:
            # Nothing committed - see _resolve_snapshot. The relation is served
            # as declared with no files, which the scan turns into a single
            # empty morsel: the same result a TRUNCATEd relation gives through
            # its own empty manifest. There is no scan to run and no commit to
            # timestamp, so neither is invented. A relation with no committed
            # snapshot genuinely HAS no rows: authoritative.
            self.dataset_committed_at = None
            self.schema = self.get_declared_schema()
            self.manifest = Manifest(_empty_manifest(self.schema, bounds_are_ordinal), self.schema)
            return self.schema, self.manifest

        raw_schema = self.table.schema(self.snapshot.schema_id)
        self.schema = self._normalize_schema(raw_schema, relation_name=self.dataset)
        self.dataset_committed_at = self.snapshot.timestamp_ms

        self.manifest = Manifest(self._decoded_manifest(bounds_are_ordinal), self.schema)
        self._declare_reader_capabilities()
        return self.schema, self.manifest

    def row_lineage(self) -> Dict[str, Tuple[int, int]]:
        """{file path: (first row id, sequence number)} of the resolved snapshot's files,
        from a dataset that `tracks_row_lineage`."""
        return self.table.row_lineage(self.snapshot_id)

    def _declare_reader_capabilities(self) -> None:
        """Bind-time capability gating, per instance, once the snapshot's file format
        is known (the optimizer runs after this; FileSystemTable does the same).

        The class-level declarations above describe the parquet reader. An AVRO or ORC
        dataset is served by the Avro / ORC reader, which decodes every column it is
        asked for and honours none of them: no pushed predicate, limit or top-N, and no
        scan-declared timestamp retag. A pushed predicate or limit is REMOVED from the
        plan, so accepting one the reader would ignore silently returns wrong
        answers - they are declined here, which leaves a Filter / Limit above the
        scan. File-level pruning from the manifest is unaffected."""
        if manifest_format(self.manifest, dataset=self.dataset) not in (AVRO, ORC):
            return
        self.supports_predicate_pushdown = False
        self.supports_limit_pushdown = False
        self.supports_topn_pushdown = False
        self.supports_int64_timestamp_retag = False
        self.supports_row_group_key_bounds = False

    def row_group_key_bounds(self, column: str, paths, sizes):
        """Per-row-group ``(min, max, proven_distinct, non_null_rows)`` of one top-level
        integer column for each of `paths` - FileSystemTable.row_group_key_bounds'
        contract, read from the parquet data files' footers through the scan's own
        footer cache, so the scan that follows finds them already fetched."""
        from opteryx.connectors.filesystem_connector import parquet_key_unit
        from opteryx.connectors.parquet_io.pool_reader import row_group_int_bounds
        from opteryx.operators._operators import resolve_scan_filesystem
        from opteryx.operators._operators import scan_footer_bytes_cache

        paths = list(paths)
        filesystem, _ = resolve_scan_filesystem(self, paths)
        sized = {path: size for path, size in zip(paths, sizes, strict=True)}
        return [
            None if groups is None else [parquet_key_unit(*group) for group in groups]
            for groups in row_group_int_bounds(
                filesystem, paths, column, sized, scan_footer_bytes_cache(), self.parquet_field_names()
            )
        ]

    def _decoded_manifest(self, bounds_are_ordinal: bool):
        """The resolved snapshot's manifest parquet, decoded natively over the
        relation's schema, with its merge-on-read deletes resolved.

        Cached by the workspace, the manifest's location - written once per
        snapshot, never rewritten - and the layout it was decoded against. The
        workspace, because an external catalog says where its own manifests are: a
        hit is a read that was never made, so it must not answer for a manifest
        only another workspace has been allowed to open. And by who the dataset is
        read as, where it says (`read_as`): a workspace given a new credential must
        not be answered with what its old one opened. The bytes are read
        for the RESOLVED snapshot by its own id: asking for "current" again
        could meet a commit that landed since, pairing this snapshot's schema
        with the next one's files."""
        from opteryx.compiled.planner.native_manifest import decode_manifest_parquet

        columns = self.schema.columns
        names = tuple(column.name for column in columns)
        physical = tuple(column.column_type.physical for column in columns)
        position_of_field_id = {
            column.field_id: position
            for position, column in enumerate(columns)
            if column.field_id is not None
        }
        location = self.snapshot.manifest_list
        if not location:
            # a snapshot with no manifest is an empty dataset
            return _empty_manifest(self.schema, bounds_are_ordinal)

        key = (
            self.workspace,
            getattr(self.table, "read_as", None),
            location,
            names,
            physical,
            tuple(sorted(position_of_field_id.items())),
            bounds_are_ordinal,
        )
        native = _decoded_manifest_cache_get(key)
        if native is not None:
            return native

        data = self.table.manifest_bytes(self.snapshot.snapshot_id)
        if data is None:
            raise DatasetMetadataReadError(
                f"Snapshot {self.snapshot.snapshot_id} of {self.dataset} names the manifest "
                f"{location} but the catalog served none."
            )
        # Written by the commit that produced these files; they cannot
        # disagree with the data: authoritative.
        native = decode_manifest_parquet(
            data, names, physical, position_of_field_id, bounds_are_ordinal, True
        )

        protocols = {path.split("://")[0] for path in native.file_paths() if "://" in path}
        if len(protocols) > 1:
            raise DatasetReadError(
                f"Mixed protocols in manifest: {protocols}. All files must use the same protocol."
            )

        # Merge-on-read deletes: each delete-bearing file's row ordinals are
        # resolved NOW, at binding, from the dataset's sidecar(s), so the read
        # node subtracts them per row group with no further catalog round-trip.
        # Fail-closed on both sides: the dataset raises if a sidecar is
        # unreadable, and resolve_deletes for a file left without a vector.
        pending = native.unresolved_deletes()
        if pending:
            native.resolve_deletes(self.table.delete_vectors_for(pending))

        _decoded_manifest_cache_put(key, native)
        return native

# A compaction's sink renews only between its stages (no timer thread outlives a failed
# statement), so it claims a long lease; one that dies holds the table for an hour.
_COMPACTION_LEASE_SECONDS = 3600


class _MaintenanceLeaseHandle:
    """A claimed maintenance lease, for an operation the engine runs across many
    calls (a compaction's sink). `renew` extends it; `release` frees it and says whether
    this claim still held it."""

    def __init__(self, connector, relation_name: str, holder: str, operation: str):
        from opteryx_catalog.exceptions import MaintenanceLeaseHeld

        from opteryx.exceptions import ExecutionError

        workspace, relative_id = connector._parse_identifier(relation_name)
        self._catalog = connector._get_catalog(workspace)
        try:
            self._lease = self._catalog.claim_maintenance_lease(
                relative_id, holder=holder, operation=operation, ttl_seconds=_COMPACTION_LEASE_SECONDS
            )
        except MaintenanceLeaseHeld as exc:
            raise ExecutionError(str(exc)) from exc

    def renew(self) -> None:
        from opteryx_catalog.exceptions import MaintenanceLeaseLost

        from opteryx.exceptions import ExecutionError

        try:
            self._lease = self._catalog.renew_maintenance_lease(
                self._lease, ttl_seconds=_COMPACTION_LEASE_SECONDS
            )
        except MaintenanceLeaseLost as exc:
            raise ExecutionError(str(exc)) from exc

    def release(self) -> bool:
        return self._catalog.release_maintenance_lease(self._lease)


# Decoded catalog manifests, shared across queries (the connector is recreated
# per query). Keyed by workspace + manifest location + the layout decoded against; bounded
# by entry count AND by the manifests' own resident bytes
# (NativeManifest.resident_bytes), LRU eviction. An entry is only ever read: a
# Manifest narrows by COPYING (subset / with_paths), never in place.
_DECODED_MANIFESTS: "OrderedDict" = OrderedDict()
_DECODED_MANIFEST_COSTS: dict = {}
_DECODED_MANIFEST_MAX_ENTRIES = 32
_DECODED_MANIFEST_BUDGET_BYTES = 128 * 1024 * 1024
_DECODED_MANIFEST_LOCK = threading.Lock()


def _decoded_manifest_cache_get(key):
    with _DECODED_MANIFEST_LOCK:
        native = _DECODED_MANIFESTS.get(key)
        if native is not None:
            _DECODED_MANIFESTS.move_to_end(key)
        return native


def _decoded_manifest_cache_put(key, native) -> None:
    cost = native.resident_bytes()
    if cost > _DECODED_MANIFEST_BUDGET_BYTES:
        return  # served, never cached: one entry would own the budget
    with _DECODED_MANIFEST_LOCK:
        _DECODED_MANIFESTS[key] = native
        _DECODED_MANIFESTS.move_to_end(key)
        _DECODED_MANIFEST_COSTS[key] = cost
        while _DECODED_MANIFESTS and (
            len(_DECODED_MANIFESTS) > _DECODED_MANIFEST_MAX_ENTRIES
            or sum(_DECODED_MANIFEST_COSTS.values()) > _DECODED_MANIFEST_BUDGET_BYTES
        ):
            evicted, _ = _DECODED_MANIFESTS.popitem(last=False)
            _DECODED_MANIFEST_COSTS.pop(evicted)


def _empty_manifest(schema, bounds_are_ordinal: bool):
    """A NativeManifest with no files over `schema`: a relation with nothing
    committed, or a snapshot with no manifest. Authoritative - it genuinely
    has no rows."""
    from opteryx.compiled.planner.native_manifest import NativeManifestBuilder

    return NativeManifestBuilder(
        tuple(column.name for column in schema.columns),
        tuple(column.column_type.physical for column in schema.columns),
        bounds_are_ordinal,
        True,
    ).build({})


# `ALTER TABLE ... SET TBLPROPERTIES ('snapshot_retention_days' = 'N')` is the
# catalog's maintenance-policy key, not a property-map entry.
_SNAPSHOT_RETENTION_PROPERTY = "snapshot_retention_days"
_SNAPSHOT_RETENTION_POLICY_KEY = "retained-snapshot-age-days"


def _snapshot_retention(metadata) -> Optional[int]:
    """The dataset's snapshot retention in days, or None when it keeps only the
    current snapshot. Expiry reads None and 0 alike as current-only, and a negative
    value (set from Python) as unlimited, which is shown as it is stored."""
    policy = getattr(metadata, "maintenance_policy", None) or {}
    days = policy.get(_SNAPSHOT_RETENTION_POLICY_KEY)
    if days is None or days == 0:
        return None
    return int(days)


def _collection_and_name(relative_id: str) -> Tuple[str, str]:
    """`collection.name` -> (collection, name), name-last, as the catalog addresses
    views and property graphs (a collection may itself be dotted)."""
    collection, _, name = relative_id.rpartition(".")
    return collection, name


def _normalized_view_schema(stored, view_name: str) -> Optional[RelationDescriptor]:
    """A view's stored schema as an engine RelationDescriptor, or None.

    The catalog hands back its own dependency-free schema object - the same one
    `SimpleDataset.schema()` returns - so this is the identical normalization a
    dataset's schema gets, and a type means the same thing whichever of the two
    it was read from.

    None is a view registered before schemas were stored, not a view with no
    columns: nothing can be registered without binding, and a definition that
    bound produced at least one column.
    """
    if stored is None:
        return None
    return OpteryxTable._normalize_schema(stored, relation_name=view_name)


class OpteryxConnector(Eidetic, Writable, PredicatePushable):
    """
    Long-lived Opteryx catalog gateway supporting multiple catalogs.

    This connector handles:
    - Multi-catalog management (lazy instantiation)
    - Object introspection (locate_object)
    - View operations (create/drop/list views)
    - Factory method for creating table engines
    """

    eidetic = True

    # Capability declarations - what OpteryxTable readers support
    supports_diachronic = True  # Time-travel via OpteryxTable
    supports_version_travel = True  # VERSION AS OF <snapshot id / PREVIOUS>
    supports_predicate_pushdown = True  # Via FileSystemTable base
    supports_limit_pushdown = True  # Via FileSystemTable base
    supports_statistics = True  # Opteryx manifests provide stats
    requires_execution_context = True  # information_schema row-level permission filtering
    requires_original_case = False  # table_engine() takes the case-folded relation name
    requires_variables = False  # table_engine() does not take the query's system variables

    PUSHABLE_OPS: Dict[str, bool] = {
        "Eq": True,
        "NotEq": True,
        "Gt": True,
        "GtEq": True,
        "Lt": True,
        "LtEq": True,
        "Like": True,
        "NotLike": True,
        "ILike": True,
        "NotILike": True,
        "InStr": True,
        "NotInStr": True,
        "IInStr": True,
        "NotIInStr": True,
        "InList": True,
        "NotInList": True,
        "RLike": True,
        "NotRLike": True,
        "Between": True,
        "IsNull": True,
        "IsNotNull": True,
        "IsEmpty": True,
        "IsNotEmpty": True,
    }

    def __init__(self, *args, catalog=None, telemetry=None, **kwargs):
        """
        Initialize the Opteryx catalog connector.

        Args:
            catalog: Optional pre-configured catalog instance or catalog factory function
            **kwargs: Configuration (firestore_project, firestore_database, gcs_bucket, etc.)
        """
        Eidetic.__init__(self, **kwargs)
        PredicatePushable.__init__(self, **kwargs)

        self.telemetry = telemetry
        self.kwargs = kwargs
        self.kwargs.pop("connector", None)
        self.kwargs.pop("prefix", None)
        self.catalog_factory = catalog
        # The field-ids the catalog keys each data file this connector has
        # written (and not yet committed or deleted) by, by path: the commit
        # writes them into the manifest it hands the catalog (see
        # _catalog_manifest_bytes). This connector is shared across queries,
        # hence the lock.
        self._written_field_ids: dict = {}
        self._written_lock = threading.Lock()

    def _get_catalog(self, catalog_name: str):
        """
        Get or create a catalog instance for the specified catalog name.

        Args:
            catalog_name: The catalog name to connect to

        Returns:
            Opteryx Catalog instance
        """
        # Require a catalog factory/class/instance to be configured
        if self.catalog_factory is None:
            raise ValueError("Opteryx connector requires a catalog parameter")

        # Ensure we have a per-connector cache for instantiated catalogs
        if getattr(self, "_catalog_cache", None) is None:
            self._catalog_cache = {}
        # When each cached handle last passed the existence check (or was built through
        # it): `trust_cached_catalogs` reads this to decide whether a re-check is due.
        if getattr(self, "_catalog_verified_at", None) is None:
            self._catalog_verified_at = {}

        # Return cached instance when available - but not blindly. This
        # connector (and the module-level cache in
        # opteryx.connectors.connector_factory that hands connectors out) is
        # process-long-lived, keyed by workspace name for the life of the
        # process rather than per-query or per-request, and a production
        # deployment runs many such processes at once. The catalog's own
        # existence/deletion gate only ever runs in __init__ (see
        # opteryx_catalog.OpteryxCatalog.__init__), which a cache hit skips
        # entirely - so a workspace dropped by DROP WORKSPACE (run against
        # some OTHER process, or even this one before this fix) would stay
        # queryable from here indefinitely in every process that had already
        # cached it, forever bypassing the drop. A cache hit gets one cheap
        # re-check first: a single `$properties` doc read
        # (get_workspace_properties(), which deliberately does not itself
        # gate on deletion), not a full reconstruction. A cache miss already
        # goes through __init__'s gate for free below.
        #
        # An empty result means the `$properties` doc is gone - DROP
        # WORKSPACE removes it outright, it doesn't just flag it - and a
        # cache entry only exists because construction succeeded once
        # before, so "gone now" is unambiguous, not a workspace that merely
        # hasn't been provisioned yet.
        if catalog_name in self._catalog_cache:
            cached = self._catalog_cache[catalog_name]
            from opteryx.connectors import _trust_cached_catalogs

            max_age = _trust_cached_catalogs.get()
            if max_age is not None:
                # The caller opted into a bounded-staleness re-check (see
                # `trust_cached_catalogs`): the edit-time check never wants the
                # read below, and planning only once its window has passed -
                # otherwise a Firestore round trip per relation, up front, for
                # an answer that almost always comes back "still there".
                verified = self._catalog_verified_at.get(catalog_name)
                if verified is not None and time.monotonic() - verified < max_age:
                    return cached
            props_read_ok = True
            try:
                props = cached.get_workspace_properties()
                still_live = bool(props) and props.get("deleted-at-ms") is None
            except Exception:
                props_read_ok = False
                # A transient read failure here must not evict a perfectly
                # good cached handle over a blip - same conservative
                # direction the constructor's own read-failure handling
                # takes (opteryx_catalog.py: "don't fail catalog init on
                # transient Firestore errors, and don't claim a workspace is
                # missing when we simply couldn't look").
                still_live = True
            if still_live:
                # A failed read above also lands here (see its comment) - that is
                # not a verification, so it must not start a trust window.
                if props_read_ok:
                    self._catalog_verified_at[catalog_name] = time.monotonic()
                return cached
            del self._catalog_cache[catalog_name]
            self._catalog_verified_at.pop(catalog_name, None)

        factory = self.catalog_factory

        # If an instance (non-callable, non-class) was provided, cache and return it
        if not isinstance(factory, type) and not callable(factory):
            self._catalog_cache[catalog_name] = factory
            self._catalog_verified_at[catalog_name] = time.monotonic()
            return factory

        instance = None
        # If a class was provided, instantiate with workspace=catalog_name and allow exceptions to propagate
        if isinstance(factory, type):
            instance = factory(workspace=catalog_name, **self.kwargs)
        else:
            # Callable factory: call with workspace and let errors propagate
            instance = factory(workspace=catalog_name, **self.kwargs)

        # Serve manifest reads from the configured cache tiers (local disk, shared KV)
        # rather than re-fetching from object storage. We wrap the FileIO the catalog
        # chose for itself rather than constructing one, so the gcs/no-gcs decision stays
        # owned by the catalog. `io` is read when each Dataset is created, which happens
        # after this, so wrapping here takes effect.
        tiers = manifest_cache_tiers()
        if tiers:
            instance.io = CachingFileIO(instance.io, tiers)

        self._catalog_cache[catalog_name] = instance
        self._catalog_verified_at[catalog_name] = time.monotonic()
        return instance

    def _parse_identifier(self, name) -> Tuple[str, str]:
        """
        Parse a fully qualified name into catalog and relative identifier.

        Accepts either a string (e.g. 'benchmarks.clickbench.hits') or an
        identifier tuple/list returned by some catalog APIs (e.g. ('clickbench', 'hits')).

        Returns a tuple of (catalog_name, relative_identifier).
        """
        # If caller passed an identifier tuple/list (catalog APIs often use these),
        # treat it as a relative identifier and use the default catalog.
        if isinstance(name, (tuple, list)):
            if len(name) == 0:
                return "default", ""
            # Join tuple parts into a dot-separated relative id
            return "default", ".".join(map(str, name))

        # Otherwise expect a string
        parts = str(name).split(".", 1)
        if len(parts) == 2:
            return parts[0], parts[1]
        else:
            return "default", str(name)

    def _try_load_dataset(self, catalog, identifier):
        """
        Attempt to load an object as a dataset.

        Returns (found: bool, dataset_or_error_msg: Any).
        If found, returns (True, dataset_object).
        If not found, returns (False, error_message) for diagnostics.
        """
        from opteryx_catalog.exceptions import DatasetNotFound

        # Only "it is not there" means not-a-dataset; an outage or a corrupt entry
        # must surface, or CREATE VIEW would shadow a table it could not see.
        try:
            dataset = catalog.load_dataset(identifier)
            return True, dataset
        except DatasetNotFound as err:
            logger.debug(f"Not a dataset '{identifier}': {err}")
            return False, str(err)

    def _try_load_view(self, catalog, identifier):
        """
        Attempt to load an object as a view.

        Returns (found: bool, view_or_error_msg: Any).
        If found, returns (True, view_object).
        If not found, returns (False, error_message) for diagnostics.
        """
        from opteryx_catalog.exceptions import ViewNotFound

        try:
            view = catalog.load_view(identifier)
            return True, view
        except ViewNotFound as err:
            logger.debug(f"Not a view '{identifier}': {err}")
            return False, str(err)

    def locate_object(self, name: str) -> Tuple[Optional[TableType], any]:
        """
        Ask the connector if it knows about a specific object (table or view).

        Attempts to load the object as a dataset first, then as a view.
        The order matters: if both exist with the same name, dataset takes precedence.

        Args:
            name: The fully qualified table/view name (catalog.namespace.name)

        Returns:
            Tuple of (TableType | None, metadata):
            - If table exists: (TableType.Table, table metadata)
            - If view exists: (TableType.View, view metadata)
            - If nothing exists: (None, None)
        """
        # Parse catalog name and relative identifier
        catalog_name, relative_id = self._parse_identifier(name)
        catalog = self._get_catalog(catalog_name)

        # Try to load as dataset first (explicit attempt, logged on failure)
        found, result = self._try_load_dataset(catalog, relative_id)
        if found:
            return TableType.Table, result

        # Try to load as view (explicit attempt, logged on failure)
        found, result = self._try_load_view(catalog, relative_id)
        if found:
            return TableType.View, result

        # Last, a property graph: the third kind of object sharing the namespace.
        if catalog.property_graph_exists(_collection_and_name(relative_id)):
            return TableType.PropertyGraph, None

        # Not found as any type
        return None, None

    def table_engine(self, name: str, **kwargs):
        """
        Create a table-specific engine for reading data.

        Args:
            name: The fully qualified table name (catalog.namespace.name)
            **kwargs: Additional parameters (telemetry, etc.)

        Returns:
            OpteryxTable instance configured for the specific table, or an
            information_schema table reader when the relative identifier's
            first segment is the reserved `information_schema` schema name.
        """
        # Parse catalog name and relative identifier
        workspace, relative_id = self._parse_identifier(name)
        catalog = self._get_catalog(workspace)

        # Pop so it never reaches OpteryxTable below - only information_schema uses it.
        execution_context = kwargs.pop("execution_context", None)

        schema_segment, _, info_table_name = relative_id.partition(".")
        if schema_segment == "information_schema" and info_table_name:
            from opteryx.connectors.information_schema import build_information_schema_table

            return build_information_schema_table(
                info_table_name,
                catalog=catalog,
                workspace=workspace,
                telemetry=kwargs.get("telemetry"),
                execution_context=execution_context,
            )

        # A record prefetched by relation resolution comes from the workspace's VIEW
        # STORE, and only the native store's catalog records ARE the dataset
        # (`Metastore.serves_catalog_records`). An external metastore's workspace entry
        # is a listing with no snapshot and no files, and reading THAT as the relation
        # bound an empty one - so it is dropped and the table loads from this metastore.
        #
        # That is not true of a record this connector resolved itself. Where the view
        # store and the data connector are the same object, the prefetch is the dataset
        # `get_relation` already loaded from THIS catalog, and dropping it made the
        # binder re-load every table - once per scan node, so a CTE that names a table
        # the outer query also names paid the catalog round trip three times for one
        # statement. Two scans of one table in one query cannot legitimately see
        # different snapshots, so the loaded dataset is reused.
        if not catalog.serves_catalog_records and kwargs.get("prefetched_table") is not None:
            from opteryx.connectors import view_store_connector

            if view_store_connector(name, kwargs.get("telemetry")) is not self:
                kwargs.pop("prefetched_table", None)

        # Merge stored kwargs with provided kwargs (provided takes precedence)
        merged_kwargs = {**self.kwargs, **kwargs}
        # The table gets a way to reach OTHER workspaces' catalogs, for the one
        # question that crosses a boundary: whether a source a receipt names
        # still exists (SHOW LINEAGE). The resolver is this connector's own
        # `_get_catalog`, so those lookups share its cache and its liveness
        # re-check rather than constructing a second catalog handle.
        from opteryx.connectors.property_graph_structure import PropertyGraphRelation

        try:
            return OpteryxTable(
                dataset=relative_id,
                catalog=catalog,
                workspace=workspace,
                catalog_resolver=self._get_catalog,
                **merged_kwargs,
            )
        except PropertyGraphRelation:
            # A property graph holds no rows, but its name answers to a read with
            # its STRUCTURE - one row per element table. Decided only on the path
            # where the dataset load already missed, so a real table pays nothing.
            from opteryx.connectors.property_graph_structure import PropertyGraphStructureTable

            return PropertyGraphStructureTable(
                dataset=relative_id,
                catalog=catalog,
                workspace=workspace,
                telemetry=kwargs.get("telemetry"),
            )

    def get_relation(self, name: str):
        """Catalog resolution step: resolve a relation to its kind + payload in
        a single catalog round trip (one get_all over the dataset and view docs).

        Returns ('dataset', SimpleDataset), ('view', ViewDefinition) or
        (None, None). The dataset object can be handed back to table_engine via
        `prefetched_table=` so binding does not re-read the catalog.
        """
        from opteryx.connectors.capabilities.eidetic import ViewDefinition

        workspace, relative_id = self._parse_identifier(name)

        # information_schema is a reserved nested schema served by table_engine(),
        # not a catalog-stored dataset or view - skip the catalog round trip.
        if relative_id.partition(".")[0] == "information_schema":
            return None, None

        catalog = self._get_catalog(workspace)

        kind, obj = catalog.get_relation(relative_id)
        if kind == "view":
            return "view", ViewDefinition(
                name=obj.name,
                statement=obj.definition,
                owner=obj.metadata.author,
                last_row_count=obj.metadata.last_execution_records,
                schema=_normalized_view_schema(obj.metadata.schema, name),
            )
        if kind == "dataset":
            return "dataset", obj
        return None, None

    def get_relations(self, names):
        """The plural of `get_relation`: resolve several relations in as few catalog
        round trips as the catalog can do them in.

        Returns ``{name: (kind, payload)}`` in the same shapes `get_relation`
        answers with, and omits nothing - a name the catalog does not hold maps to
        ``(None, None)``, exactly as the singular call reports it.

        Names are grouped by WORKSPACE because a round trip is made to a catalog and
        one connector serves several. A catalog with no plural `get_relations` is
        asked one name at a time here, so it costs what it costs today and nothing
        upstream has to know which kind it is talking to.
        """
        from opteryx.connectors.capabilities.eidetic import ViewDefinition

        by_workspace: Dict[str, List[Tuple[str, str]]] = {}
        answers: Dict[str, Tuple] = {}
        for name in names:
            workspace, relative_id = self._parse_identifier(name)
            # Reserved nested schema served by table_engine(), not a catalog document
            # - the singular path skips the round trip for it and so does this.
            if relative_id.partition(".")[0] == "information_schema":
                answers[name] = (None, None)
                continue
            by_workspace.setdefault(workspace, []).append((name, relative_id))

        for workspace, pairs in by_workspace.items():
            catalog = self._get_catalog(workspace)
            plural = getattr(catalog, "get_relations", None)
            if plural is None:
                raw = {rel: catalog.get_relation(rel) for _name, rel in pairs}
            else:
                raw = plural([rel for _name, rel in pairs])
            for name, relative_id in pairs:
                kind, obj = raw.get(relative_id, (None, None))
                if kind == "view":
                    answers[name] = (
                        "view",
                        ViewDefinition(
                            name=obj.name,
                            statement=obj.definition,
                            owner=obj.metadata.author,
                            last_row_count=obj.metadata.last_execution_records,
                            schema=_normalized_view_schema(obj.metadata.schema, name),
                        ),
                    )
                elif kind == "dataset":
                    answers[name] = ("dataset", obj)
                else:
                    answers[name] = (None, None)
        return answers

    # Relation operations (Writable capability)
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
        """Open one streaming data file - see Writable.open_data_file_writer.

        The catalog owns the file's name, its storage stream and its manifest
        entry (`Dataset.open_data_file_writer`); this wraps that handle so the
        engine sees a native file row on close. The two write profiles are the
        catalog's own two option sets: "fast" for ingest and CTAS, "storage"
        for a compaction rewrite that is read many times.

        `pending_schema` names the CTAS case, where the dataset will not exist
        until this statement's files are all durable: the catalog opens the
        writer from the schema instead of from a registered dataset
        (`open_pending_data_file_writer`). Both the location and the field-ids
        it keys the file's statistics with are derived there, by the helpers
        `create_dataset` itself uses - deliberately NOT mirrored here, because
        a second copy of either formula in the engine drifts from the catalog's
        silently, and a file keyed by stale field-ids describes its columns
        under ids the finished dataset gives to other columns.

        The catalog chooses the location (a fresh one nothing can derive from
        the name) and the handle reports it as `.location`; `pending_location`
        hands it back for each later file of the same statement. It is only
        sent when there is one, so a catalog without the parameter still works.
        """
        from opteryx_catalog.iops.fileio import COMPACTION_WRITE_PARQUET_OPTIONS
        from opteryx_catalog.iops.fileio import WRITE_PARQUET_OPTIONS

        if write_profile == "fast":
            options = WRITE_PARQUET_OPTIONS
        elif write_profile == "storage":
            options = COMPACTION_WRITE_PARQUET_OPTIONS
        else:
            raise ValueError(
                f"open_data_file_writer: write_profile must be 'fast' or 'storage', "
                f"got {write_profile!r}"
            )

        # The per-column layout (PARQUET_WRITE_NARROW_CHUNK_BYTES, off by
        # default): the catalog hands `write_options` to rugo's
        # open_parquet_writer verbatim, so the engine adds the layout to a COPY
        # of the catalog's option set rather than the catalog growing a knob.
        from opteryx.connectors.parquet_io.parquet_writer import narrow_write_options

        layout = narrow_write_options()
        if layout:
            options = {**options, **layout}
        if key_value_metadata:
            options = {**options, "key_value_metadata": dict(key_value_metadata)}

        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        # statistics=False: the engine describes its own files natively
        # (_DataFileWriterHandle) and commits them as a manifest.
        if pending_schema is not None:
            located = {} if pending_location is None else {"location": pending_location}
            handle = catalog.open_pending_data_file_writer(
                relative_id,
                pending_schema,
                sorted_by=sorted_by,
                sorted_descending=sorted_descending,
                write_options=options,
                statistics=False,
                **located,
            )
        else:
            dataset = catalog.load_dataset(relative_id)
            handle = dataset.open_data_file_writer(
                sorted_by=sorted_by,
                sorted_descending=sorted_descending,
                write_options=options,
                statistics=False,
            )
        return _DataFileWriterHandle(handle, self)

    def _record_written(self, file_path: str, field_id_by_name: dict) -> None:
        with self._written_lock:
            self._written_field_ids[file_path] = field_id_by_name

    def _catalog_manifest_bytes(self, operation: str, rows) -> bytes:
        """The batch `rows` (native file rows, statistics computed as the files
        streamed out) as the manifest parquet the catalog commits, keyed by the
        field-ids the catalog gave the files, taken off the record.

        A file with no record came from somewhere other than
        open_data_file_writer, and that is a bug to name; files of one commit
        keyed by two different field-id maps describe two different schemas.
        """
        paths = rows.file_paths()
        with self._written_lock:
            missing = [path for path in paths if path not in self._written_field_ids]
            if missing:
                raise ValueError(
                    f"{operation}: {len(missing)} output file(s) were not written through "
                    f"open_data_file_writer ({missing[:3]})"
                )
            maps = [self._written_field_ids.pop(path) for path in paths]
        if any(field_ids != maps[0] for field_ids in maps[1:]):
            raise ValueError(f"{operation}: the output files are keyed by different field-ids")
        field_id_by_name = maps[0] if maps else {}
        return rows.to_parquet([field_id_by_name.get(name) for name in rows.columns])

    def delete_data_file(self, relation_name: str, file_path: str) -> None:
        """Remove one data file this session wrote, through the catalog's FileIO.

        For a writer cleaning up after a refused commit: the file is referenced
        by nothing, so leaving it is pure orphaned storage. Deliberately NOT a
        general delete — it takes a path the caller just wrote and removes it,
        which is the only case any operator has.
        """
        workspace, _ = self._parse_identifier(relation_name)
        self._get_catalog(workspace).io.delete(file_path)
        with self._written_lock:
            self._written_field_ids.pop(file_path, None)

    def create_relation(
        self,
        relation_name: str,
        schema,
        author: Optional[str] = None,
        location: Optional[str] = None,
    ) -> None:
        """Create a new dataset in the catalog.

        `location` is the one a CTAS's pending writers were given (their
        `.location`), so the dataset is created where its files already are. It
        is only sent when there is one: a plain CREATE TABLE has none, and the
        catalog mints a fresh location itself.
        """
        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        located = {} if location is None else {"location": location}
        catalog.create_dataset(relative_id, schema, author=author, **located)

    def create_relation_with_rows(
        self,
        relation_name: str,
        schema,
        rows,
        author: Optional[str] = None,
        location: Optional[str] = None,
        commit_message: Optional[str] = None,
        read_sources: Optional[list] = None,
        produced_by: Optional[str] = None,
        properties: Optional[Dict[str, str]] = None,
    ) -> None:
        """Create the dataset with `rows` as its first snapshot in one catalog
        transaction (see `create_dataset_with_files`): a CTAS whose commit fails
        leaves no dataset behind."""
        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        manifest = self._catalog_manifest_bytes("create table as", rows)
        located = {} if location is None else {"location": location}
        if properties is not None:
            located["properties"] = properties

        def _commit_create():
            return catalog.create_dataset_with_files(
                relative_id,
                schema,
                manifest=manifest,
                author=author,
                commit_message=commit_message,
                read_sources=None if read_sources is None else list(read_sources),
                produced_by=produced_by,
                **located,
            )

        self._commit_and_fire(relation_name, _commit_create, author)

    def drop_relation(
        self, relation_name: str, if_exists: bool = False, author: Optional[str] = None
    ) -> None:
        """Drop a dataset from the catalog.

        This removes the dataset's catalog entry and snapshot history; the data
        files it referenced are left in storage, and the catalog tombstones the
        location so the expiration job can reclaim them.
        """
        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)

        if not catalog.dataset_exists(relative_id):
            if if_exists:
                return
            raise DatasetNotFoundError(dataset=relation_name, connector=self.__class__.__name__)

        definitions = self._external_definitions(workspace)
        if definitions is None:
            catalog.drop_dataset(relative_id, author=author)
            return
        definitions.refuse_drop_of_external_table(relative_id)
        catalog.drop_dataset(relative_id, author=author)
        definitions.external_table_dropped(relative_id, author=author)

    def collection_exists(self, collection_name: str) -> bool:
        """Check if a collection exists in the catalog."""
        workspace, relative_id = self._parse_identifier(collection_name)
        catalog = self._get_catalog(workspace)
        return catalog.collection_exists(relative_id)

    def create_collection(
        self, collection_name: str, if_not_exists: bool = False, author: Optional[str] = None
    ) -> None:
        """Create a collection in the catalog.

        Existence is the catalog's to decide, in one atomic call - deliberately
        NOT a `collection_exists` check followed by a create. That would be a
        race.
        """
        workspace, relative_id = self._parse_identifier(collection_name)
        catalog = self._get_catalog(workspace)

        catalog.create_collection(relative_id, exists_ok=if_not_exists, author=author)

    def supports_forking(self, relation_name: str) -> bool:
        """Whether this relation's workspace is backed by the native metastore.

        THE METASTORE ANSWERS, NOT THIS CONNECTOR. This one class fronts the
        Opteryx catalog for one workspace and an external metastore - Iceberg,
        and whatever follows it - for the next, so the question has to be put
        to the store that actually holds the relation. See
        `BaseConnector.supports_forking` for why only the native store may say
        yes, and `Metastore.supports_forking` (opteryx-catalog) for the
        declaration itself.

        An implementation that does not declare it is an ERROR rather than a
        refusal: the same posture `bounds_are_ordinal` takes in
        `get_dataset_metadata`, and for the same reason - a store that has not
        said whether its files are ours to borrow has not been thought about,
        and guessing either way is worse than saying so.
        """
        workspace, _ = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        declared = getattr(catalog, "supports_forking", None)
        if declared is None:
            raise UnsupportedSyntaxError(
                f"{type(catalog).__name__} does not declare `supports_forking`, so whether "
                f"{md_code(relation_name)} can be cloned is unknown. Implementations of "
                "opteryx-catalog's `Metastore` must set it (True only for a store providing "
                "Opteryx snapshot and fork-registry mechanics)."
            )
        return bool(declared)

    def clone_relation(
        self,
        target_relation: str,
        source_relation: str,
        author: Optional[str] = None,
        snapshot_id: Optional[int] = None,
    ) -> int:
        """Create `target_relation` as a fork of `source_relation`, copying nothing.

        The target's first manifest lists the same files the source's listed, so
        the cost is one manifest whether the source is 3 MB or 3 TB, and every
        statistic in it was computed once - by the writer that had the bytes -
        rather than rediscovered by reading them all back.

        THE TARGET'S CATALOG DOES THE WORK. A fork is a write to the target and
        a read of the source, and the target's workspace is where the dataset
        document, the manifest and the storage all land; the source's workspace
        is reached for its entries and its `forks/` registry, which any handle
        in the same Firestore database can do (see `_foreign_dataset_doc_ref`).
        The alternative - the source's catalog writing into the target - would
        need a handle per source workspace and would re-run the constructor's
        gates for exactly the workspaces a clone most wants to read.
        """
        workspace, relative_target = self._parse_identifier(target_relation)
        catalog = self._get_catalog(workspace)
        # The source goes through unsplit: the planner hands over a fully
        # qualified name, and the catalog's own `_qualify` is the single place
        # a workspace is ever inferred for one that is not.
        catalog.clone_dataset(
            str(source_relation),
            relative_target,
            author=author,
            snapshot_id=snapshot_id,
        )
        return 1

    def clone_collection(
        self, target_collection: str, source_collection: str, author: Optional[str] = None
    ) -> int:
        """Fork every dataset in `source_collection` into `target_collection`.

        Returns the number of datasets forked, which is what the caller can go
        and look at - and is a count of datasets, never of rows: no rows were
        read to produce them.
        """
        workspace, relative_target = self._parse_identifier(target_collection)
        catalog = self._get_catalog(workspace)
        return catalog.clone_collection(
            str(source_collection), relative_target, author=author
        )

    def resync_relation(
        self, relation_name: str, author: Optional[str] = None, force: bool = False
    ) -> int:
        """Make a fork equal its upstream's current content again."""
        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        catalog.resync_fork(relative_id, author=author, force=force)
        return 1

    def detach_relation(self, relation_name: str, author: Optional[str] = None) -> int:
        """Materialise a fork's borrowed files and end the relationship."""
        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        result = catalog.detach_fork(relative_id, author=author)
        return int(result.get("files_copied", 0))

    def fork_state(self, relation_name: str) -> Optional[dict]:
        """How far a fork has diverged from its upstream, or None if not a fork.

        Both numbers are UPPER BOUNDS - see `SimpleDataset.fork_state`. A caller
        rendering them must say "at most N revisions", because a sequence number
        advances on every commit, maintenance included.
        """
        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        dataset = catalog.load_dataset(relative_id, load_history=True)
        if dataset is None:
            raise DatasetNotFoundError(
                dataset=relation_name, connector=self.__class__.__name__
            )
        return dataset.fork_state()

    def drop_collection(
        self, collection_name: str, if_exists: bool = False, author: Optional[str] = None
    ) -> None:
        """Drop an empty collection from the catalog.

        A collection owns no storage of its own, so unlike drop_relation this
        is not tombstoned - it either succeeds outright or is rejected because
        datasets/views remain in it.
        """
        from opteryx_catalog.exceptions import CollectionNotEmpty

        workspace, relative_id = self._parse_identifier(collection_name)
        catalog = self._get_catalog(workspace)

        if not catalog.collection_exists(relative_id):
            if if_exists:
                return
            raise DatasetNotFoundError(dataset=collection_name, connector=self.__class__.__name__)

        definitions = self._external_definitions(workspace)
        if definitions is not None and definitions.collection_holds_definitions(relative_id):
            raise CollectionNotEmptyError(collection_name)

        try:
            catalog.drop_collection(relative_id, author=author)
        except CollectionNotEmpty as exc:
            raise CollectionNotEmptyError(collection_name) from exc

    def truncate_relation(self, relation_name: str, author: Optional[str] = None) -> None:
        """Remove all rows from a dataset, retaining the dataset and its schema."""
        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        # Without commit_truncation the catalog never moves current-snapshot-id: OK, nothing removed.

        def _commit_truncate():
            dataset = catalog.load_dataset(relative_id)
            dataset.truncate(author=author, commit_truncation=True)
            return dataset

        self._commit_and_fire(relation_name, _commit_truncate, author)

    def set_cluster_by(
        self, relation_name: str, columns: List[str], author: Optional[str] = None
    ) -> None:
        """Set the dataset's clustering (sort-order) columns in the catalog.

        Replaces any previously configured sort order outright - CLUSTER BY
        re-declares the physical layout, it does not append to it.
        """
        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        catalog.update_dataset_sort_order(relative_id, columns, author=author)

    def set_relation_property(
        self, relation_name: str, name: str, value: str, author: Optional[str] = None
    ) -> None:
        """Set one dataset property in the catalog - see Writable.set_relation_property.

        `snapshot_retention_days` is the catalog's maintenance-policy key
        `retained-snapshot-age-days`, the one snapshot expiry reads, not an entry of
        the property map: written there, it is the same setting
        `update_dataset_maintenance_policy` makes from Python."""
        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        if name == _SNAPSHOT_RETENTION_PROPERTY:
            catalog.update_dataset_maintenance_policy(
                relative_id, {_SNAPSHOT_RETENTION_POLICY_KEY: int(value)}, author=author
            )
            return
        catalog.set_dataset_property(relative_id, name, value, author=author)

    def unset_relation_property(
        self, relation_name: str, name: str, author: Optional[str] = None
    ) -> bool:
        """Remove one dataset property in the catalog - see Writable.unset_relation_property.

        Unsetting `snapshot_retention_days` puts the catalog's default back
        (`retained-snapshot-age-days: None`, keep only the current snapshot); it was
        "set" when the policy held any other retention."""
        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        if name == _SNAPSHOT_RETENTION_PROPERTY:
            if _snapshot_retention(catalog.load_dataset(relative_id).metadata) is None:
                return False
            catalog.update_dataset_maintenance_policy(
                relative_id, {_SNAPSHOT_RETENTION_POLICY_KEY: None}, author=author
            )
            return True
        return catalog.unset_dataset_property(relative_id, name, author=author)

    def rename_relation(
        self, relation_name: str, new_relation_name: str, author: Optional[str] = None
    ) -> None:
        """Rename a dataset in the catalog, optionally moving it between collections.

        A metadata edit: the catalog moves the dataset's documents to the new
        name in one Firestore transaction and no data file moves. The dataset
        keeps its storage location, which is never derived from a name, so the
        vacated name cannot be bound to it again. Snapshot history survives.
        """
        workspace, relative_id = self._parse_identifier(relation_name)
        new_workspace, new_relative_id = self._parse_identifier(new_relation_name)
        if workspace != new_workspace:
            raise InvalidInternalStateError(
                f"rename_relation reached the connector with two workspaces "
                f"({workspace} -> {new_workspace}); the planner should have rejected this."
            )

        catalog = self._get_catalog(workspace)
        definitions = self._external_definitions(workspace)
        if definitions is None:
            catalog.rename_dataset(relative_id, new_relative_id, author=author)
            return
        definitions.refuse_rename_of_external_table(relative_id, new_relative_id)
        catalog.rename_dataset(relative_id, new_relative_id, author=author)
        if hasattr(definitions, "external_table_described"):
            definitions.external_table_renamed(relative_id, new_relative_id, author=author)
        else:  # a catalog that keeps no relationships of tables it does not hold
            definitions.external_table_renamed(relative_id)

    def set_workspace_property(
        self, workspace_name: str, property_name: str, value, author: Optional[str] = None
    ) -> None:
        """Set a property on the workspace's `$properties` document in the catalog.

        The catalog's setter merges, so sending the single changed property is
        enough - no read-modify-write here, and no window in which a concurrent
        change to a different property could be lost.
        """
        catalog = self._get_catalog(workspace_name)
        catalog.set_workspace_properties({property_name: value}, author=author)

    def require_writes(self, name: str) -> None:
        """Ask the metastore holding `name`, as `supports_forking` does: this one class
        fronts the Opteryx catalog and a connected Iceberg catalog alike. A metastore
        with no `require_writes` has no read-only state."""
        workspace, _ = self._parse_identifier(name)
        require = getattr(self._get_catalog(workspace), "require_writes", None)
        if require is not None:
            require()

    def check_iceberg_setting(self, workspace_name: str, property_name: str) -> None:
        """Read from the `catalog` block on the workspace's own `$properties`, beside
        which these properties are stored. A metastore that has no workspace properties - an
        Iceberg catalog registered in code, not connected - has nowhere to store it."""
        catalog = self._get_catalog(workspace_name)
        read = getattr(catalog, "get_workspace_properties", None)
        binding = (read() if read is not None else {}).get("catalog") or {}
        if binding.get("kind") != "iceberg":
            super().check_iceberg_setting(workspace_name, property_name)

    def drop_workspace(self, workspace_name: str, author: Optional[str] = None) -> None:
        """Permanently drop every dataset and view in the workspace, then the
        workspace itself. Refuses (raises) if deletion_protection is on -
        the catalog's own guard, checked inside OpteryxCatalog.drop_workspace,
        same gate `soft_delete_workspace` used to enforce.

        Evicts the connector's own cache entry for this workspace immediately
        rather than waiting for the next call's re-check (see _get_catalog) -
        this process's very next statement against the name should see it
        gone without a further round trip, even though other processes still
        need that re-check to catch up.
        """
        catalog = self._get_catalog(workspace_name)
        catalog.drop_workspace(author=author)
        self._catalog_cache.pop(workspace_name, None)
        self._catalog_verified_at.pop(workspace_name, None)

    def drop_secret(
        self,
        workspace_name: str,
        secret_name: str,
        author: Optional[str] = None,
        if_exists: bool = False,
    ) -> bool:
        """DROP SECRET - see `Writable.drop_secret`. The catalog owns the record."""
        catalog = self._get_catalog(workspace_name)
        drop = getattr(catalog, "drop_secret", None)
        if drop is None:
            raise NotImplementedError("this catalog does not hold secrets")
        try:
            from opteryx_catalog.secrets import SecretNotFound
        except ImportError:  # pragma: no cover - an older catalog has no secrets
            SecretNotFound = KeyError
        try:
            return drop(secret_name, author=author, if_exists=if_exists)
        except SecretNotFound as exc:
            raise ValueError(
                f"secret {workspace_name}.{secret_name} does not exist "
                "(use DROP SECRET IF EXISTS to make this quiet)"
            ) from exc

    def egress_verdict(
        self,
        target_relation: str,
        source_relations: "List[str]",
        secured: Optional[str] = None,
    ) -> "List[EgressRefusal]":
        """Which workspaces refuse to let this write copy their data out.

        The catalog owns the decision (`egress_protection` on the SOURCE
        workspace, which is on unless explicitly turned off); this method's job
        is to turn relation names into the workspaces they live in and ask.
        `enforce_egress_policy` is this plus a raise, inherited from `Writable`,
        so the resolution below happens in one place for both shapes.

        Sources in the target's own workspace are dropped before asking: a copy
        that stays inside one workspace is not egress, and it is by far the
        common case, so it must not cost a Firestore read. When nothing
        cross-workspace remains there is nothing to ask about at all.

        Any workspace's `$properties` is readable through any handle in the same
        Firestore database, so the target's catalog can answer for the sources
        without constructing a handle per source workspace - which would re-run
        the constructor's existence and soft-delete gates and raise for exactly
        the workspaces the question is about.
        """
        from opteryx.exceptions import EgressRestrictedError

        target_workspace, _ = self._parse_identifier(target_relation)

        source_workspaces = []
        for source in source_relations:
            source_workspace, _ = self._parse_identifier(source)
            if source_workspace == target_workspace:
                continue
            if source_workspace not in source_workspaces:
                source_workspaces.append(source_workspace)
        if not source_workspaces:
            return []

        # An Iceberg workspace's tables are in a catalog that knows no other workspace: its
        # own entry in the Opteryx catalog does. Where there is none, nobody can be asked.
        catalog = self._definitions_catalog(target_workspace)

        # Fail closed on a catalog too old to hold the gate. Raising rather than
        # returning no refusals: an empty verdict means "nothing objected", and
        # a version skew is "nobody could be asked" - reporting the second as
        # the first would turn it into an unenforced security control, the one
        # outcome worse than refusing a legitimate copy.
        verdict = getattr(catalog, "egress_verdict", None)
        if verdict is None and not getattr(catalog, "serves_catalog_records", True):
            raise EgressRestrictedError(
                f"Cannot write {target_relation} from another workspace's data: workspace "
                f"{target_workspace} has only the external catalog it is bound to, which "
                "cannot evaluate egress protection."
            )
        if verdict is None:
            raise EgressRestrictedError(
                f"Cannot write {target_relation} from another workspace's data: this "
                "deployment's opteryx-catalog is too old to evaluate egress protection. "
                "Upgrade opteryx-catalog, or run the statement within one workspace."
            )

        return [
            EgressRefusal(
                workspace=refusal.workspace,
                remediation=refusal.remediation,
                message=str(refusal),
            )
            for refusal in verdict(
                source_workspaces,
                target_workspace,
                f"write {target_relation}",
                secured=secured,
            )
        ]

    def mark_workspace_secure(
        self,
        workspace_name: str,
        object_identifier: str,
        destinations: "List[str]",
        author: Optional[str] = None,
    ) -> None:
        """Record a SECURE sanction on the SOURCE workspace's catalog entry.

        The handle is the source's, and the catalog only ever writes its own
        workspace's properties - which is what makes "only the source can
        sanction this" a fact about where the record lives rather than a check.
        """
        catalog = self._get_catalog(workspace_name)
        # Same skew posture as egress_verdict: a catalog without the SECURE API
        # cannot record the sanction, and a statement that reported success
        # while writing nothing would be the worst available outcome.
        mark = getattr(catalog, "mark_secure", None)
        if mark is None:
            raise NotImplementedError(
                f"Cannot mark {object_identifier} SECURE in {workspace_name}: this "
                "deployment's opteryx-catalog is too old to hold SECURE exemptions. "
                "Upgrade opteryx-catalog."
            )
        mark(object_identifier, destinations, author=author)

    def clear_workspace_secure(
        self, workspace_name: str, object_identifier: str, author: Optional[str] = None
    ) -> None:
        """Withdraw a SECURE sanction from the SOURCE workspace's catalog entry."""
        catalog = self._get_catalog(workspace_name)
        clear = getattr(catalog, "clear_secure", None)
        if clear is None:
            raise NotImplementedError(
                f"Cannot clear SECURE on {object_identifier} in {workspace_name}: this "
                "deployment's opteryx-catalog is too old to hold SECURE exemptions. "
                "Upgrade opteryx-catalog."
            )
        try:
            clear(object_identifier, author=author)
        except KeyError as exc:
            raise ValueError(
                f"{object_identifier} is not marked SECURE in workspace {workspace_name}"
            ) from exc

    def relation_exists(self, relation_name: str) -> bool:
        """Check whether a dataset exists in the catalog."""
        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        return catalog.dataset_exists(relative_id)


    # ── provenance ──────────────────────────────────────────────────────────

    def _provenance_kwargs(self, method, read_sources, produced_by) -> dict:
        """The receipt kwargs, or nothing, by what the catalog accepts.

        Engine and catalog deploy separately. A catalog older than the receipt
        has commit methods without these parameters, and a `TypeError` from a
        commit is a write that reported failure after its files landed - the
        worst available outcome. So the kwargs are passed only when the bound
        method takes them; otherwise they are dropped, the receipt is absent,
        and the CATALOG (once upgraded) is what reports the gap. Same posture
        as `mark_secure` above, decided per method rather than per module.
        """
        import inspect

        try:
            parameters = inspect.signature(method).parameters
        except (TypeError, ValueError):
            return {}
        kwargs = {}
        if "read_sources" in parameters:
            kwargs["read_sources"] = None if read_sources is None else list(read_sources)
        if "produced_by" in parameters:
            kwargs["produced_by"] = self._qualified_producer(produced_by)
        return kwargs

    def _qualified_producer(self, produced_by: Optional[str]) -> Optional[str]:
        """`task:<name>` / `view:<name>` with the name fully qualified. The
        binder sees the name as it was written, which may omit the workspace;
        the connector is where a workspace is known for certain."""
        if not produced_by:
            return None
        kind, _, name = produced_by.partition(":")
        if not name:
            return produced_by
        workspace, relative = self._parse_identifier(name)
        return f"{kind}:{workspace}.{relative}"

    def insert(
        self,
        relation_name: str,
        rows,
        author: Optional[str] = None,
        commit_message: Optional[str] = None,
        read_sources: Optional[list] = None,
        produced_by: Optional[str] = None,
    ) -> None:
        """Commit pre-written parquet files into the catalog as a new snapshot,
        appended to whatever the dataset already contains.

        `commit_message` is passed through as given, including None: the catalog
        composes its own default ("add files by <author>") for an append that
        has nothing more specific to say."""
        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        manifest = self._catalog_manifest_bytes("insert", rows)

        def _commit_add_files():
            dataset = catalog.load_dataset(relative_id)
            dataset.add_files(
                manifest=manifest,
                author=author,
                commit_message=commit_message,
                **self._provenance_kwargs(dataset.add_files, read_sources, produced_by),
            )
            return dataset

        self._commit_and_fire(relation_name, _commit_add_files, author)

    def _commit(self, relation_name: str, commit):
        """Run one catalog commit, translating a lost race into the engine's own error.

        The store's exception type never travels into the engine - the same
        boundary rule `EgressRefusal` follows. What reaches the caller says what
        happened to THEIR statement, not what the metastore called it.

        No retry here, by decision: whether the work survives a race depends on
        what won it (an append leaves row addresses valid, a compaction does
        not), and the caller re-running is always correct where the engine
        guessing is only sometimes. See ConcurrentModificationError.
        """
        from opteryx_catalog.exceptions import SnapshotRaceError

        from opteryx.exceptions import ConcurrentModificationError

        try:
            return commit()
        except SnapshotRaceError as err:
            raise ConcurrentModificationError(relation_name) from err

    @staticmethod
    def _refuse_columns_changed(dataset, schema_id: Optional[str], statement: str) -> None:
        """Refuse to commit rows read under a schema whose columns have changed since. The
        Opteryx catalog changes a column by a commit, which its own check sees; an Iceberg
        one changes it without."""
        refuse = getattr(dataset, "refuse_columns_changed_since", None)
        if refuse is not None and schema_id is not None:
            refuse(schema_id, statement)

    def merge_commit(
        self,
        relation_name: str,
        rows,
        delete_positions,
        author: Optional[str] = None,
        commit_message: Optional[str] = None,
        operation: str = "merge",
        read_sources: Optional[list] = None,
        produced_by: Optional[str] = None,
        *,
        baseline_snapshot_id: Optional[int],
        baseline_schema_id: Optional[str] = None,
    ) -> None:
        """Commit pre-written parquet files and row-level deletes as ONE snapshot.

        The write half of MERGE - see `Writable.merge_commit` for why the two
        halves cannot be two commits. `delete_positions` maps data-file paths as
        they appear in the current manifest to file-local row ordinals; those
        paths are the same strings the data file writer produced and the scan read
        back, so no translation happens here.

        `commit_message` is passed through as given, including None: the catalog
        composes its own default naming the file and row counts.

        `operation` names the statement - the catalog stamps it on the snapshot
        and the audit record, and validates it against its own vocabulary.

        The dataset is loaded afresh here, so the catalog's own pointer check covers only
        the time since this load. `baseline_snapshot_id`, the snapshot the statement read,
        is what covers the time since its scan, and `baseline_schema_id` the columns it had."""
        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        manifest = self._catalog_manifest_bytes("merge_commit", rows)

        def _commit_merge():
            dataset = catalog.load_dataset(relative_id)
            self._refuse_columns_changed(dataset, baseline_schema_id, operation.upper())
            dataset.merge_commit(
                manifest=manifest,
                positions=delete_positions,
                author=author,
                commit_message=commit_message,
                operation=operation,
                baseline_snapshot_id=baseline_snapshot_id,
                **self._provenance_kwargs(dataset.merge_commit, read_sources, produced_by),
            )
            return dataset

        self._commit_and_fire(relation_name, _commit_merge, author)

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

        The commit half of OPTIMIZE. `rows` are the outputs the sink already wrote; `retired_files` are the manifest paths they replace.

        Whole-file retirement rather than `merge_commit`'s row ordinals: a
        compaction pass replaces files wholesale, and expressing that as
        ordinals would mean naming every row. The catalog enforces the
        row-count invariant and raises rather than returning, so the caller
        can remove its outputs — see `Dataset.compaction_commit`.
        """
        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        manifest = self._catalog_manifest_bytes("compaction_commit", rows)

        def _commit_compaction():
            dataset = catalog.load_dataset(relative_id)
            self._refuse_columns_changed(dataset, baseline_schema_id, "OPTIMIZE")
            dataset.compaction_commit(
                manifest=manifest,
                retired_files=retired_files,
                author=author,
                baseline_snapshot_id=baseline_snapshot_id,
                commit_message=commit_message,
            )
            return dataset

        self._commit_and_fire(relation_name, _commit_compaction, author, user_created=False)

    def vacuums_on_optimize(self, relation_name: str) -> bool:
        """See Writable.vacuums_on_optimize. An Iceberg catalog's answer is its workspace's
        `expire_snapshots` property; the Opteryx catalog expires by itself."""
        workspace, _ = self._parse_identifier(relation_name)
        return getattr(self._get_catalog(workspace), "expires_on_optimize", False)

    def vacuum_relation(self, relation_name: str) -> dict:
        workspace, relative_id = self._parse_identifier(relation_name)
        return self._get_catalog(workspace).expire_snapshots(relative_id)

    def tracks_row_lineage(self, relation_name: str) -> bool:
        """See Writable.tracks_row_lineage. Asked of the dataset: this one class fronts the
        Opteryx catalog, whose rows have no ids, and Iceberg catalogs, whose rows do from
        format version 3 on."""
        workspace, relative_id = self._parse_identifier(relation_name)
        dataset = self._get_catalog(workspace).load_dataset(relative_id)
        return getattr(dataset, "tracks_row_lineage", False)

    def claim_compaction_lease(self, relation_name: str, holder: str):
        """The dataset's maintenance lease for a compaction: refused loudly while another
        holder has it. Returns a handle with `renew()` and `release()`."""
        return _MaintenanceLeaseHandle(self, relation_name, holder, "compaction")

    def replace_relation(
        self,
        relation_name: str,
        schema,
        rows,
        author: Optional[str] = None,
        commit_message: Optional[str] = None,
        read_sources: Optional[list] = None,
        produced_by: Optional[str] = None,
    ) -> None:
        """Atomically replace a dataset's entire contents with the given files,
        as a single new snapshot (CREATE OR REPLACE ... AS SELECT). Schema is
        unchanged - this does not evolve the dataset's schema.

        `commit_message` is passed through as given, including None: the catalog
        composes its own default ("truncate and add files by <author>") for a
        replace that has nothing more specific to say."""
        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        manifest = self._catalog_manifest_bytes("replace_relation", rows)

        def _commit_replace():
            dataset = catalog.load_dataset(relative_id)
            dataset.truncate_and_add_files(
                manifest=manifest,
                author=author,
                commit_message=commit_message,
                **self._provenance_kwargs(
                    dataset.truncate_and_add_files, read_sources, produced_by
                ),
            )
            return dataset

        self._commit_and_fire(relation_name, _commit_replace, author)

    def relation_column_names(self, relation_name: str):
        """Return the dataset's current column names only (not full type fidelity)."""
        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        schema = catalog.load_dataset(relative_id).schema()
        return [c.name for c in schema.columns]

    def relation_schema(self, relation_name: str) -> RelationDescriptor:
        """The dataset's current schema, whole - see Writable.relation_schema.

        Normalized on the way out, exactly as a scan normalizes it: the catalog
        stores a column's type as the STRING `str(ColumnType)` produces, and a
        caller rendering a column definition needs the object.
        """
        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        raw_schema = catalog.load_dataset(relative_id).schema()
        return OpteryxTable._normalize_schema(raw_schema, relation_name=relation_name)

    def cluster_by_columns(self, relation_name: str) -> List[str]:
        """The dataset's clustering columns - see Writable.cluster_by_columns.

        The stored value is read by opteryx.models.sort_order, which knows the
        three shapes it has been written in; resolving a field id or a position
        to a name needs the schema, so it is loaded alongside.
        """
        from opteryx.models.sort_order import sort_order_column_names

        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        dataset = catalog.load_dataset(relative_id)
        # An Iceberg order is not one of those shapes, and only its dataset can say how
        # much of it a list of columns expresses.
        columns = getattr(dataset, "cluster_by_columns", None)
        if columns is not None:
            return columns
        return sort_order_column_names(dataset.metadata.sort_orders, dataset.schema())

    def declare_embedding_column(
        self,
        relation_name: str,
        source_column: str,
        column_name: str,
        column_type,
        identity: str,
        author: Optional[str] = None,
    ) -> None:
        """Add the embedding column - see Writable.declare_embedding_column. The catalog
        adds the column (purpose vector_index) and sets `embedding_column` and
        `embedding_identity` in one update, rewriting no data file."""
        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        catalog.declare_embedding_column(
            relative_id, source_column, column_name, column_type, identity, author=author
        )

    def declare_text_index(
        self,
        relation_name: str,
        source_column: str,
        column_name: str,
        column_type,
        author: Optional[str] = None,
    ) -> None:
        """Add a text index column - see Writable.declare_text_index."""
        purpose = {"type": TEXT_INDEX_PURPOSE, "describes": source_column}
        column = {"name": column_name, "column_type": column_type, "purpose": purpose}
        self._alter_columns(relation_name, author, add=[column])

    def drop_embedding_column(
        self, relation_name: str, column_name: str, author: Optional[str] = None
    ) -> None:
        """Drop the embedding column - see Writable.drop_embedding_column. The catalog
        drops the column and unsets `embedding_column` and `embedding_identity` in one
        commit."""
        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        catalog.drop_embedding_column(relative_id, column_name, author=author)

    def relation_properties(self, relation_name: str) -> Dict[str, str]:
        """The dataset's table properties - see Writable.relation_properties. Includes
        `snapshot_retention_days` when the maintenance policy retains more than the
        current snapshot."""
        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        dataset = catalog.load_dataset(relative_id)
        properties = dict(_table_properties(dataset) or {})
        retention = _snapshot_retention(dataset.metadata)
        if retention is not None:
            properties[_SNAPSHOT_RETENTION_PROPERTY] = str(retention)
        return properties

    def list_relationships(self, relation_name: str) -> List[dict]:
        """Relationships declared ON this dataset - see Writable.list_relationships.

        Broken rows are skipped: one whose column was dropped is a record of
        what went wrong, not a declaration to re-issue.
        """
        workspace, relative_id, catalog = self._definitions(relation_name)
        declarations = []
        for relationship in catalog.list_relationships(relative_id):
            if relationship.get("status") == "broken":
                continue
            declarations.append(
                {
                    "constraint_name": relationship.get("name"),
                    "column_name": relationship.get("column"),
                    # The catalog stores the far end as collection + dataset,
                    # which is the split the parts list wants anyway.
                    "references_relation_parts": [
                        workspace,
                        relationship.get("references-collection"),
                        relationship.get("references-dataset"),
                    ],
                    "references_column_name": relationship.get("references-column"),
                    "cardinality": relationship.get("cardinality"),
                }
            )
        return declarations

    def list_unique_keys(self, relation_name: str) -> List[dict]:
        """Unique keys declared on this dataset - see Writable.list_unique_keys."""
        _, relative_id, catalog = self._definitions(relation_name)
        if not hasattr(catalog, "list_unique_keys"):  # an older catalog, which keeps none
            return []
        return [
            {"constraint_name": key["name"], "column_name": key["column"]}
            for key in catalog.list_unique_keys(relative_id)
        ]

    def relation_column_types(self, relation_name: str):
        """Return the dataset's current column name -> ColumnType mapping.

        The catalog stores each column's type as the STRING `str(ColumnType)`
        produces (`INT8`, `DECIMAL(10, 2)`, `TIMESTAMP[ms]`, `ARRAY<VARCHAR>`),
        so it is parsed back here rather than read off the schema column - which
        carries the spelling, not the object.
        """
        from opteryx.types.logical_type import parse_column_type

        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        schema = catalog.load_dataset(relative_id).schema()
        return {c.name: parse_column_type(c.type) for c in schema.columns}

    def _alter_columns(self, relation_name: str, author: Optional[str], **changes) -> None:
        """Change the relation's columns: a schema update for ADD with no DEFAULT,
        otherwise a rewrite of every data file to the new shape (`alter_columns`).

        The catalog owns this end to end - it holds the storage IO, the manifest
        writer and the snapshot commit, exactly as it does for `rename_relation`
        and compaction. Doing the file half here instead would mean a second
        implementation of the commit protocol living outside the catalog that
        defines it.
        """
        from opteryx.exceptions import UnsupportedSyntaxError

        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        dataset = catalog.load_dataset(relative_id)

        # Fail loudly on a catalog too old to carry column DDL, rather than
        # letting a bare AttributeError out. Same posture as `egress_verdict`.
        alter = getattr(dataset, "alter_columns", None)
        if alter is None:
            raise UnsupportedSyntaxError(
                "Cannot change this relation's columns: this deployment's "
                "opteryx-catalog is too old for column DDL. Upgrade opteryx-catalog."
            )

        self._commit(relation_name, lambda: alter(author=author, **changes))

    def add_column(
        self,
        relation_name: str,
        column_name: str,
        column_type,
        nullable: bool = True,
        default=None,
        if_not_exists: bool = False,
        author: Optional[str] = None,
    ) -> None:
        """Append a column. With no DEFAULT (or DEFAULT NULL) this is a SCHEMA
        UPDATE: no file is written, and files written before it read the column
        as NULL (architect, 2026-12-07). A non-null DEFAULT still rewrites every
        file with the value - its ruling is open.

        `nullable` is carried into the schema but enforces nothing, and no
        default is stored for later inserts to consult - a column DEFAULT here
        is only the value written into the file for the rows that already
        exist. See `Writable.add_column`.
        """
        from opteryx.connectors.capabilities.writable import build_column_donor

        if if_not_exists and column_name in self.relation_column_names(relation_name):
            return
        column = {"name": column_name, "column_type": column_type}
        if default is not None:
            column["donor"] = build_column_donor(column_name, column_type, default)
        self._alter_columns(relation_name, author, add=[column])

    def drop_column(
        self,
        relation_name: str,
        column_name: str,
        if_exists: bool = False,
        author: Optional[str] = None,
    ) -> None:
        """Remove a column without decoding the ones that stay."""
        if if_exists and column_name not in self.relation_column_names(relation_name):
            return
        self._alter_columns(relation_name, author, drop=[column_name])

        # The column is gone, so every relationship through it now points at
        # nothing. Marked broken, never deleted - the row is the record that
        # this column was depended on, and it is what an owner reads to find
        # out. The plan-time guard already refused the case worth refusing (an
        # asserted relationship declared HERE); what is left is proposals and
        # inbound references from datasets this caller may not be able to see.
        #
        # After the drop, not before: a break recorded against a column that
        # then failed to drop would be a lie about the data.
        # Non-fatal: the column is already gone, and raising here would fail a
        # statement that has in fact succeeded. What a failed sweep leaves is a
        # relationship still marked active against a column that no longer
        # exists - which is the state this whole check improves on, and which
        # `fsck` finds - rather than a half-applied DDL statement.
        try:
            self.break_relationships_through_column(relation_name, column_name, author=author)
        except Exception:  # noqa: BLE001
            logger.warning(
                "dropped %s.%s but could not mark the relationships through it broken; "
                "they now reference a column that does not exist",
                relation_name,
                column_name,
                exc_info=True,
            )

    def rename_column(
        self,
        relation_name: str,
        old_column_name: str,
        new_column_name: str,
        author: Optional[str] = None,
    ) -> None:
        """Rename a column, touching no data at all.

        Unlike renaming the RELATION - which moves every byte so the storage
        prefix keeps matching the name - this rewrites only each file's footer.
        """
        self._alter_columns(
            relation_name, author, rename={old_column_name: new_column_name}
        )

        # The constraints that name the column follow it. After the rename and non-fatal,
        # for the reasons `drop_column` gives.
        try:
            _, relative_id, catalog = self._definitions(relation_name)
            if hasattr(catalog, "constrained_column_renamed"):
                catalog.constrained_column_renamed(
                    relative_id, old_column_name, new_column_name, author=author
                )
        except Exception:  # noqa: BLE001
            logger.warning(
                "renamed %s.%s but could not rename it in the constraints that name it",
                relation_name,
                old_column_name,
                exc_info=True,
            )

    def alter_column_type(
        self, relation_name: str, column_name: str, new_type, author: Optional[str] = None
    ) -> None:
        """Re-declare a column as a wider type.

        The widening's legality was settled at bind time (`is_legal_widen`).
        Most of the lattice costs nothing on disk - parquet has no physical
        int8/int16, so INT8/INT16/INT32 all ride physical int32 - and only a
        widening to INT64/UINT64 re-encodes, and then only that column.
        """
        from opteryx.connectors.capabilities.writable import build_column_donor

        self._alter_columns(
            relation_name,
            author,
            retype={
                column_name: {
                    "column_type": new_type,
                    "donor": build_column_donor(column_name, new_type, None),
                }
            },
        )

    # ── what the workspace's own catalog entry keeps ───────────────────────────

    def _definitions(self, relation_name: str):
        """`(workspace, relative id, catalog)` for the catalog that holds this name's tasks,
        triggers and materialized-view registration.

        They are catalog TEXT, like views, so they are kept where views are
        (`view_store_connector`): in the workspace's own Opteryx catalog entry. For a
        workspace whose tables are Opteryx's that is the catalog its tables are in; for one
        bound to an Iceberg catalog it is not, and the Iceberg catalog has nowhere to put
        them. Where a deployment binds an external catalog and has no Opteryx catalog
        beside it, the external one is returned, and says what it does not support."""
        workspace, relative_id = self._parse_identifier(relation_name)
        return workspace, relative_id, self._definitions_catalog(workspace)

    def _definitions_catalog(self, workspace: str):
        catalog = self._get_catalog(workspace)
        if getattr(catalog, "serves_catalog_records", True):
            return catalog
        from opteryx.connectors import workspace_settings_connector

        store = workspace_settings_connector(workspace, self.telemetry)
        return catalog if store is self else store._get_catalog(workspace)

    def _writable_definitions(self, relation_name: str, statement: str):
        """`_definitions`, refusing a deployment that has no catalog to keep them in."""
        workspace, relative_id, catalog = self._definitions(relation_name)
        if not getattr(catalog, "serves_catalog_records", True):
            raise UnsupportedSyntaxError(
                f"**{statement}** needs an Opteryx catalog to keep its definition in, and "
                f"workspace **{workspace}** has only the external catalog it is bound to."
            )
        return workspace, relative_id, catalog

    def _external_definitions(self, workspace: str):
        """The catalog that keeps the definitions of a workspace whose tables are somewhere
        else, or None: its tables are in that same catalog, or there is no such catalog, or
        it is an older one that keeps nothing about tables it does not hold."""
        definitions = self._definitions_catalog(workspace)
        if definitions is self._get_catalog(workspace):
            return None
        return definitions if hasattr(definitions, "external_table_committed") else None

    def _commit_and_fire(
        self, relation_name: str, commit, author, user_created: bool = True
    ) -> None:
        """Run `commit`, which returns the dataset it wrote. Where the workspace's own
        catalog could not have seen that, tell it, so that it fires the table's triggers.
        The Opteryx catalog's datasets do this themselves."""
        workspace, relative_id = self._parse_identifier(relation_name)
        # Found first: failing to find it after the commit would report a write that landed
        # as one that failed. `external_table_committed` does not raise.
        definitions = self._external_definitions(workspace)
        dataset = self._commit(relation_name, commit)
        # None where the statement committed nothing, absent in an older catalog's dataset.
        version = getattr(dataset, "committed_version", None)
        if definitions is not None and version is not None:
            definitions.external_table_committed(
                relative_id,
                version,
                parent=dataset.committed_parent,
                author=author,
                user_created=user_created,
            )

    def is_materialized_view(self, relation_name: str) -> bool:
        """Whether the dataset carries the catalog's materialized-view marker."""
        workspace, relative_id, catalog = self._definitions(relation_name)

        # A catalog without the MV API (older library, or a test double) has
        # no materialized views - checked before importing the MV exception
        # types, which the older library does not define either.
        if getattr(catalog, "get_materialized_view", None) is None:
            return False

        from opteryx_catalog.exceptions import DatasetNotFound
        from opteryx_catalog.exceptions import MaterializedViewError

        try:
            catalog.get_materialized_view(relative_id)
        except (DatasetNotFound, MaterializedViewError):
            return False
        return True

    def create_task(
        self,
        relation_name: str,
        statement: str,
        author: Optional[str] = None,
        or_replace: bool = False,
        writes: Optional[List[str]] = None,
        reads: Optional[List[str]] = None,
    ) -> None:
        """Register a task in the catalog.

        The binder has already established that `author` could have run
        `statement` themselves and may own a task at all, so nothing here
        re-litigates either - this records what it is given, as every other
        connector write does.

        NO `runs_as` is passed, because a task carries no identity: it is stored
        SQL. `EXECUTE` runs it as the invoker, and an unattended run carries the
        TRIGGER's pinned owner, resolved from the trigger's own record when it
        fires. `author` is recorded for attribution, not authority.

        """
        try:
            from opteryx_catalog.exceptions import TaskAlreadyExists
        except ImportError:
            # An installed opteryx_catalog wheel that predates tasks - same
            # skew tolerance as drop_trigger below. The real TaskAlreadyExists
            # subclasses KeyError, so this stays correct once it arrives.
            TaskAlreadyExists = KeyError

        workspace, relative_id, catalog = self._writable_definitions(relation_name, "CREATE TASK")
        if self._external_definitions(workspace) is not None and self.relation_exists(relation_name):
            # The catalog below checks the names it keeps; this one it cannot see.
            raise ValueError(f"{relation_name} is already the name of a table")

        # `reads` is passed only to a catalog that takes it: it is the newer of
        # the two declarations, and a registration that failed on it would
        # refuse the task for the sake of a field the sweep can backfill.
        import inspect

        extra = {}
        try:
            if "reads" in inspect.signature(catalog.create_task).parameters:
                extra["reads"] = list(reads or [])
        except (TypeError, ValueError):
            pass

        try:
            catalog.create_task(
                relative_id,
                sql=statement,
                author=author,
                update_if_exists=or_replace,
                # Derived from the statement's own AST, so it cannot disagree
                # with it. Passed unconditionally - a catalog too old to accept
                # it raises here rather than recording a task whose outputs are
                # silently invisible to the workflow graph.
                writes=list(writes or []),
                **extra,
            )
        except TaskAlreadyExists as exc:
            raise ValueError(
                f"task {relation_name} already exists "
                "(use CREATE OR REPLACE TASK to redefine it)"
            ) from exc

    def alter_task_statement(
        self,
        relation_name: str,
        statement: str,
        author: Optional[str] = None,
        writes: Optional[List[str]] = None,
        reads: Optional[List[str]] = None,
    ) -> None:
        """ALTER TASK <name> AS <statement>: redefine the SQL body only.

        Routes to the catalog's own `alter_task_statement`, a method
        dedicated to this narrow edit rather than `create_task` called with
        a flag - see that method's docstring for why. A catalog that
        predates it (this connector installed against an older wheel) has
        no fallback: ALTER TASK is simply unavailable rather than degrading
        to a full CREATE OR REPLACE TASK, which would reset the trigger's
        due instant this statement exists to avoid resetting.
        """
        try:
            from opteryx_catalog.exceptions import TaskNotFound
        except ImportError:
            TaskNotFound = KeyError

        workspace, relative_id, catalog = self._definitions(relation_name)

        try:
            catalog.alter_task_statement(
                relative_id,
                sql=statement,
                author=author,
                writes=list(writes or []),
                reads=list(reads or []),
            )
        except TaskNotFound as exc:
            raise ValueError(f"task {relation_name} does not exist") from exc

    def drop_task(
        self, relation_name: str, if_exists: bool = False, author: Optional[str] = None
    ) -> None:
        """Drop a task from the catalog.

        The catalog's own `drop_task` returns quietly when the task is absent,
        so the not-found case is detected here rather than caught - that is what
        makes plain DROP TASK an error and DROP TASK IF EXISTS a no-op.
        """
        try:
            from opteryx_catalog.exceptions import TaskNotFound
        except ImportError:
            TaskNotFound = KeyError

        workspace, relative_id, catalog = self._definitions(relation_name)

        if not if_exists:
            try:
                catalog.get_task(relative_id)
            except TaskNotFound as exc:
                raise ValueError(
                    f"task {relation_name} does not exist "
                    "(use DROP TASK IF EXISTS to make this quiet)"
                ) from exc

        catalog.drop_task(relative_id, author=author)

    def task_writes(self, relation_name: str) -> List[str]:
        """The relations the task's statement writes, from its catalog record.

        Tasks only. A materialized view IS what it writes, so the binder never
        asks this of one - see `_bind_subscription`.
        """
        workspace, relative_id, catalog = self._definitions(relation_name)

        from opteryx_catalog.exceptions import TaskError
        from opteryx_catalog.exceptions import TaskNotFound

        try:
            record = catalog.get_task(relative_id)
        except (TaskNotFound, TaskError) as exc:
            raise ValueError(f"{relation_name} is not a task") from exc

        # Returned exactly as recorded. These are the names `plan_create_task`
        # derived from the statement's AST and `visit_create_task` checked WRITE
        # on, in that spelling - so checking READ on the same strings asks the
        # capability the same question it already answered once.
        return list(record.get("writes") or [])

    def add_listener(self, relation_name: str, user: str, outcome: str) -> None:
        """Record a subscription to a task's run outcomes."""
        from opteryx_catalog.exceptions import ListenerAlreadyExists

        workspace, relative_id, catalog = self._definitions(relation_name)

        try:
            catalog.add_listener(relative_id, user=user, outcome=outcome)
        except ListenerAlreadyExists as exc:
            # Rendered as the SQL that changes it. The statement knows both
            # halves - the task and the outcome just asked for - so it hands the
            # caller the pair to run rather than describing them.
            raise ValueError(
                f"You already listen to **{relation_name}**. A task has one "
                f"subscription per user; change it with: **UNLISTEN** "
                f"{relation_name}; **LISTEN TO** {relation_name} **FOR "
                f"{outcome}**"
            ) from exc

    def drop_listener(self, relation_name: str, user: str) -> None:
        """Remove a subscription to a task's run outcomes."""
        from opteryx_catalog.exceptions import ListenerNotFound

        workspace, relative_id, catalog = self._definitions(relation_name)

        try:
            catalog.drop_listener(relative_id, user=user)
        except ListenerNotFound as exc:
            raise ValueError(
                f"You do not listen to **{relation_name}**, so there is nothing "
                "to unlisten. **SHOW LISTENERS** lists what you do listen to."
            ) from exc

    def list_listeners_for_user(self, user: str) -> List[dict]:
        """The caller's own subscriptions in this connector's workspace."""
        catalog = self._definitions_catalog(self.workspace)

        # A catalog that predates listeners has none - the same skew tolerance
        # `is_task` applies to the task API itself.
        lister = getattr(catalog, "list_listeners_for_user", None)
        if lister is None:
            return []

        return [
            {
                "object_catalog": row.get("workspace"),
                "object_collection": row.get("collection"),
                "object_name": row.get("object"),
                "kind": row.get("kind"),
                "outcome": row.get("outcome"),
                "created_at": row.get("created-at-ms"),
            }
            for row in lister(user)
        ]

    def _holder_kwargs(self, relation_name: str) -> dict:
        """`{"holder_kind": "task"}` when `relation_name` is a task, else `{}`.

        The catalog keys a trigger on what HOLDS it: the dataset whose commits
        fire a commit trigger, or the task a schedule or signal trigger fires.
        Its trigger methods take `holder_kind` to say which, defaulting to a
        dataset - so the keyword is passed only when the holder is a task, and
        a dataset call keeps exactly the shape it had. That is what lets this
        connector sit in front of an older catalog, or a test double, that has
        never heard of task-held triggers.
        """
        return {"holder_kind": "task"} if self.is_task(relation_name) else {}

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
        """Attach a task trigger to its holder: the dataset whose commits fire
        it, or - for a schedule or signal trigger - the task itself."""
        from opteryx_catalog.exceptions import MaterializedViewError

        workspace, relative_id, catalog = self._writable_definitions(relation_name, "CREATE TRIGGER")

        holder = {}
        event = {}
        if event_kind != "commit":
            # No source dataset: the trigger lives under the task it fires. The
            # event keywords go only on this path, so a commit trigger's call is
            # byte-for-byte what it was before the other two events existed.
            holder = {"holder_kind": "task"}
            source = None
            if window_source:
                source_workspace, source = self._parse_identifier(window_source)
                if source_workspace != workspace:
                    # The binder refuses this first; kept here so the connector
                    # never lands a window it could not bind at fire time.
                    raise ValueError(
                        f"trigger {trigger_name} on {relation_name} cannot be windowed "
                        f"over {window_source}, which is in workspace {source_workspace}; "
                        "the window is read from a dataset in the task's own workspace"
                    )
            event = {
                "event_kind": event_kind,
                "schedule": schedule,
                "time_zone": time_zone,
                "window_source": source,
            }

        definitions = self._external_definitions(workspace)
        if definitions is not None:
            # A run made by a clock, a signal or a person is windowed up to the table's
            # current version, which that catalog has no way to look up.
            source = relative_id if event_kind == "commit" else event["window_source"]
            if source is not None:
                dataset = self._get_catalog(workspace).load_dataset(source)
                definitions.note_external_head(source, dataset.current_version)

        if or_replace:
            # `create_trigger` refuses to repoint an existing trigger, which is
            # right for the implicit MV path but is exactly what OR REPLACE asks
            # for. Drop first so the guard has nothing to refuse.
            catalog.drop_trigger(relative_id, trigger_name, author=author, missing_ok=True, **holder)

        try:
            catalog.create_trigger(
                relative_id,
                trigger_name,
                target_task=task_name,
                kind="task",
                author=author,
                **holder,
                **event,
            )
        except MaterializedViewError as exc:
            # The repoint guard, and the one-trigger rule. Surfaced as ValueError
            # so the statement reads as a caller error rather than an MV failure,
            # which it is not.
            raise ValueError(str(exc)) from exc

    def set_trigger_owner(
        self,
        relation_name: str,
        trigger_name: str,
        new_owner: str,
        author: Optional[str] = None,
    ) -> None:
        """Repoint the identity a trigger's unattended runs execute as."""
        from opteryx_catalog.exceptions import TriggerNotFound

        workspace, relative_id, catalog = self._definitions(relation_name)

        try:
            catalog.set_trigger_owner(
                relative_id,
                trigger_name,
                new_owner,
                author=author,
                **self._holder_kwargs(relation_name),
            )
        except TriggerNotFound as exc:
            raise ValueError(
                f"trigger {trigger_name} does not exist on {relation_name}"
            ) from exc

    def set_trigger_suspended(
        self,
        relation_name: str,
        trigger_name: str,
        suspended: bool,
        author: Optional[str] = None,
    ) -> None:
        """Suspend or resume a trigger, leaving it in place either way."""
        from opteryx_catalog.exceptions import TriggerNotFound

        workspace, relative_id, catalog = self._definitions(relation_name)

        try:
            catalog.set_trigger_suspended(
                relative_id,
                trigger_name,
                suspended,
                author=author,
                **self._holder_kwargs(relation_name),
            )
        except TriggerNotFound as exc:
            raise ValueError(
                f"trigger {trigger_name} does not exist on {relation_name}"
            ) from exc

    def set_trigger_minimum_interval(
        self,
        relation_name: str,
        trigger_name: str,
        seconds: int,
        author: Optional[str] = None,
    ) -> None:
        """Set the floor between two firings of a trigger in the catalog; 0 removes it."""
        from opteryx_catalog.exceptions import TriggerNotFound

        workspace, relative_id, catalog = self._definitions(relation_name)

        try:
            catalog.set_trigger_minimum_interval(relative_id, trigger_name, seconds, author=author)
        except TriggerNotFound as exc:
            raise ValueError(
                f"trigger {trigger_name} does not exist on {relation_name}"
            ) from exc

    def is_task(self, relation_name: str) -> bool:
        """Whether the catalog holds a task under this name."""
        workspace, relative_id, catalog = self._definitions(relation_name)

        # A catalog without the task API (older library, or a test double) has
        # no tasks - checked before importing the exception types, which the
        # older library does not define either.
        if getattr(catalog, "get_task", None) is None:
            return False

        from opteryx_catalog.exceptions import TaskError
        from opteryx_catalog.exceptions import TaskNotFound

        try:
            catalog.get_task(relative_id)
        except (TaskNotFound, TaskError):
            return False
        return True

    def task_definition(self, relation_name: str) -> str:
        """The task's current statement, from the catalog's statement record."""
        workspace, relative_id, catalog = self._definitions(relation_name)

        # A catalog without the task API has no tasks - see `is_task`.
        if getattr(catalog, "get_task", None) is None:
            raise ValueError(f"{relation_name} is not a task")

        from opteryx_catalog.exceptions import TaskError
        from opteryx_catalog.exceptions import TaskNotFound

        try:
            record = catalog.get_task(relative_id)
        except (TaskNotFound, TaskError) as exc:
            raise ValueError(f"{relation_name} is not a task") from exc

        sql = record.get("sql")
        if not sql:
            # Registered as a task but with no statement behind it - refuse
            # rather than execute nothing and report success.
            raise ValueError(
                f"task {relation_name} has no statement recorded; it cannot be "
                "executed. Recreate it with CREATE OR REPLACE TASK."
            )
        return sql

    def materialized_view_definition(self, relation_name: str) -> str:
        """The view's current defining SELECT, from the catalog's statement record."""
        workspace, relative_id, catalog = self._definitions(relation_name)

        from opteryx_catalog.exceptions import DatasetNotFound
        from opteryx_catalog.exceptions import MaterializedViewError

        try:
            record = catalog.get_materialized_view(relative_id)
        except (DatasetNotFound, MaterializedViewError) as exc:
            raise ValueError(f"{relation_name} is not a materialized view") from exc

        sql = record.get("sql")
        if not sql:
            # Registered as a view but with no statement behind it - refuse
            # rather than refresh it into an empty table.
            raise ValueError(
                f"materialized view {relation_name} has no defining SELECT recorded; "
                "it cannot be refreshed. Recreate it with CREATE OR REPLACE "
                "MATERIALIZED VIEW."
            )
        return sql

    def materialized_view_sources(self, relation_name: str) -> List[str]:
        """The view's recorded sources, from the same record the definition comes from."""
        workspace, relative_id, catalog = self._definitions(relation_name)

        from opteryx_catalog.exceptions import DatasetNotFound
        from opteryx_catalog.exceptions import MaterializedViewError

        try:
            record = catalog.get_materialized_view(relative_id)
        except (DatasetNotFound, MaterializedViewError) as exc:
            raise ValueError(f"{relation_name} is not a materialized view") from exc

        # The catalog spells this `source-tables`; the local store's sidecar
        # spells it `source_tables`. Each store's own spelling, read here.
        return list(record.get("source-tables") or [])

    def set_materialized_view_owner(
        self, relation_name: str, new_owner: str, author: str = None
    ) -> None:
        """Repoint `runs-as` on every refresh trigger of the view, in one catalog batch."""
        from opteryx_catalog.exceptions import MaterializedViewError

        workspace, relative_id, catalog = self._definitions(relation_name)
        try:
            catalog.set_materialized_view_owner(relative_id, new_owner, author=author)
        except MaterializedViewError as exc:
            raise ValueError(f"ALTER MATERIALIZED VIEW {relation_name} OWNER TO: {exc}") from exc

    def set_materialized_view_suspended(
        self, relation_name: str, suspended: bool, author: str = None
    ) -> None:
        """Suspend or resume the view's automatic refresh in the catalog."""
        from opteryx_catalog.exceptions import MaterializedViewError

        workspace, relative_id, catalog = self._definitions(relation_name)
        try:
            catalog.set_materialized_view_suspended(relative_id, suspended, author=author)
        except MaterializedViewError as exc:
            raise ValueError(f"ALTER MATERIALIZED VIEW {relation_name}: {exc}") from exc

    def mark_materialized_view_refreshed(
        self, relation_name: str, status: str, author: str = None
    ) -> None:
        """Stamp the view's refresh state after a successful manual refresh."""
        workspace, relative_id, catalog = self._definitions(relation_name)
        catalog.mark_materialized_view_refreshed(relative_id, status=status, author=author)

    def validate_materialized_view(self, relation_name: str, source_tables) -> None:
        """Refuse, before the backing table is written, a view whose sources lie
        in another workspace: refresh triggers only exist within the view's own.

        Checked here as well as in `register_materialized_view` because the CTAS
        commits first. A refusal found only at registration left a plain table
        behind, a BASE TABLE with no view registration (personal.ginny.fix_first,
        2026-12-16).
        """
        workspace, _, _ = self._writable_definitions(relation_name, "CREATE MATERIALIZED VIEW")
        for source in source_tables:
            source_workspace, _ = self._parse_identifier(source)
            if source_workspace != workspace:
                raise ValueError(
                    f"materialized view {relation_name} cannot read across workspaces "
                    f"(source {source} is in workspace {source_workspace}); refresh "
                    "triggers only exist within the MV's own workspace"
                )

    def register_materialized_view(
        self,
        relation_name: str,
        sql: str,
        source_tables,
        author: Optional[str] = None,
    ) -> None:
        """Register the (already-created) backing table as a materialized view.

        The catalog stores the defining SQL as a versioned statement, records
        the source list, and lands one refresh trigger on each source dataset.
        `update_if_exists=True` because this is the CoRTAS path's registration
        too - re-running the statement writes a new statement version and
        reconciles triggers against the new source list.

        Names are handed over fully qualified, which is how the catalog stores
        them. It accepts the workspace-relative form too, but stripping the
        workspace here would only put the ambiguity back: `a.b.c` cannot be read
        as a collection and a dotted dataset or as another workspace's table
        once the prefix is gone.
        """
        from opteryx_catalog.exceptions import MaterializedViewError

        self.validate_materialized_view(relation_name, source_tables)
        _, _, catalog = self._definitions(relation_name)

        try:
            catalog.create_materialized_view(
                relation_name,
                sql,
                list(source_tables),
                author=author,
                update_if_exists=True,
            )
        except MaterializedViewError as exc:
            raise ValueError(f"CREATE MATERIALIZED VIEW {relation_name}: {exc}") from exc

    def drop_materialized_view(
        self, relation_name: str, if_exists: bool = False, author: Optional[str] = None
    ) -> None:
        """Drop a materialized view: its refresh triggers, then its backing dataset."""
        from opteryx_catalog.exceptions import MaterializedViewError

        workspace, relative_id, catalog = self._definitions(relation_name)
        if self._external_definitions(workspace) is not None:
            if not self.is_materialized_view(relation_name):
                if if_exists and not self.relation_exists(relation_name):
                    return
                raise DatasetNotFoundError(
                    dataset=relation_name, connector=self.__class__.__name__
                )
            catalog.refuse_drop_of_external_table(relative_id)
            # The rows first: they are the drop that can be refused, and a view left whole is
            # better than a plain table under its name. Another engine may have dropped them.
            if self.relation_exists(relation_name):
                self._get_catalog(workspace).drop_dataset(relative_id, author=author)
            catalog.drop_materialized_view(relative_id, author=author)
            return

        if not catalog.dataset_exists(relative_id):
            if if_exists:
                return
            raise DatasetNotFoundError(dataset=relation_name, connector=self.__class__.__name__)

        try:
            catalog.drop_materialized_view(relative_id, author=author)
        except MaterializedViewError as exc:
            raise ValueError(
                f"{relation_name} is not a materialized view; use DROP TABLE or DROP VIEW"
            ) from exc

    def drop_trigger(
        self,
        relation_name: str,
        trigger_name: str,
        author: Optional[str] = None,
        missing_ok: bool = False,
    ) -> None:
        """Remove a trigger from the holder that carries it - a dataset, or a
        task for a schedule or signal trigger - delegating to the catalog. A
        missing trigger is translated into a clear ValueError unless missing_ok
        (IF EXISTS) - the catalog's own drop_trigger honours missing_ok, so that
        branch never raises."""
        try:
            from opteryx_catalog.exceptions import TriggerNotFound
        except ImportError:
            # An installed opteryx_catalog wheel that predates triggers (same
            # skew tolerance as information_schema._normalize_sort_order).
            # The real TriggerNotFound subclasses KeyError, so this stays
            # correct when the newer wheel arrives.
            TriggerNotFound = KeyError

        workspace, relative_id, catalog = self._definitions(relation_name)

        try:
            catalog.drop_trigger(
                relative_id,
                trigger_name,
                author=author,
                missing_ok=missing_ok,
                **self._holder_kwargs(relation_name),
            )
        except TriggerNotFound as exc:
            raise ValueError(
                f"trigger {trigger_name} does not exist on {relation_name} "
                "(use DROP TRIGGER IF EXISTS to make this quiet)"
            ) from exc

    def declare_relationship(
        self,
        relation_parts: List[str],
        column_name: str,
        references_relation_parts: List[str],
        references_column_name: str,
        constraint_name: str,
        cardinality: str,
        author: Optional[str] = None,
    ) -> None:
        """Record one declared, unenforced relationship, delegating to the catalog.

        The catalog holds it as a subcollection under the dataset the
        constraint is declared on - the same shape as triggers - so "what
        relates to this dataset" is a keyed read. Nothing is enforced: a write
        that breaks the relationship succeeds.

        Names arrive split and are rejoined only at this boundary, because the
        catalog's API takes an identifier. What the catalog then STORES is split
        again, into its own fields; the dotted form never reaches storage.
        """
        workspace, relative_id, catalog = self._writable_definitions(
            ".".join(relation_parts), "ADD CONSTRAINT"
        )
        definitions = self._external_definitions(workspace)
        if definitions is not None and not hasattr(definitions, "external_table_described"):
            raise UnsupportedSyntaxError(
                "**ADD CONSTRAINT** on a table in an external catalog needs a newer opteryx-catalog."
            )
        _, references_relative_id = self._parse_identifier(".".join(references_relation_parts))
        catalog.declare_relationship(
            relative_id,
            constraint_name,
            column_name,
            references_relative_id,
            references_column_name,
            cardinality,
            author=author,
        )

    def declare_unique_key(
        self,
        relation_parts: List[str],
        column_name: str,
        constraint_name: str,
        author: Optional[str] = None,
    ) -> None:
        """Record one declared, unenforced unique key - see Writable.declare_unique_key."""
        _, relative_id, catalog = self._writable_definitions(
            ".".join(relation_parts), "ADD CONSTRAINT"
        )
        if not hasattr(catalog, "declare_unique_key"):
            raise UnsupportedSyntaxError(
                "**ADD CONSTRAINT ... UNIQUE** needs a newer opteryx-catalog."
            )
        catalog.declare_unique_key(relative_id, constraint_name, column_name, author=author)

    def drop_relationship(
        self,
        relation_parts: List[str],
        constraint_name: str,
        if_exists: bool = False,
        author: Optional[str] = None,
    ) -> bool:
        """Remove one declared relationship or unique key by name, delegating to the catalog.

        A missing constraint is translated into a clear ValueError unless
        `if_exists`, in which case the catalog returns False and nothing is
        raised.
        """
        try:
            from opteryx_catalog.exceptions import ConstraintNotFound
        except ImportError:
            # An installed opteryx_catalog wheel that predates declared
            # relationships - same skew tolerance as drop_trigger above. The
            # real ConstraintNotFound subclasses KeyError, so this stays correct
            # when the newer wheel arrives.
            ConstraintNotFound = KeyError

        _, relative_id, catalog = self._writable_definitions(
            ".".join(relation_parts), "DROP CONSTRAINT"
        )
        try:
            return catalog.drop_relationship(
                relative_id, constraint_name, author=author, missing_ok=if_exists
            )
        except ConstraintNotFound as exc:
            raise ValueError(
                f"constraint {constraint_name} does not exist on {'.'.join(relation_parts)} "
                "(use DROP CONSTRAINT IF EXISTS to make this quiet)"
            ) from exc

    def relationships_through_column(
        self, relation_name: str, column_name: str
    ) -> List[dict]:
        """Declared relationships through one column, from the catalog.

        Normalised on the way out: the catalog stores hyphenated, split fields
        and the binder wants one flat shape it can read whichever connector
        answered. The far end is rejoined into a dotted string HERE and only
        for display - nothing reads it back, so the dots-in-names ambiguity the
        split storage exists to avoid is not reintroduced.

        Inbound rows are carried through with their flag intact and are NOT
        stripped: the binder needs to know they exist in order to not act on
        them, and dropping them here would make that decision unmakeable.
        """
        _, relative_id, catalog = self._definitions(relation_name)

        # A catalog wheel that predates §9's verification has no such method.
        # Same skew tolerance as drop_relationship: the drop then proceeds
        # unguarded, exactly as it did before this existed.
        lookup = getattr(catalog, "relationships_through_column", None)
        if lookup is None:
            return []

        rows = [
            {
                "constraint_name": key["constraint_name"],
                "origin": "asserted",
                "status": "active",
                "kind": "unique",
                "inbound": False,
                "references": None,
            }
            for key in self.list_unique_keys(relation_name)
            if key["column_name"] == column_name
        ]
        for row in lookup(relative_id, column_name):
            far = ".".join(
                part
                for part in (
                    row.get("references-collection"),
                    row.get("references-dataset"),
                    row.get("references-column"),
                )
                if part
            )
            rows.append(
                {
                    "constraint_name": row.get("name"),
                    "origin": row.get("origin"),
                    "status": row.get("status"),
                    "kind": row.get("kind"),
                    "inbound": bool(row.get("inbound")),
                    "references": far,
                }
            )
        return rows

    def break_relationships_through_column(
        self, relation_name: str, column_name: str, author: Optional[str] = None
    ) -> List[dict]:
        """Mark broken what the dropped column left pointing at nothing."""
        _, relative_id, catalog = self._definitions(relation_name)

        breaker = getattr(catalog, "break_relationships_through_column", None)
        if breaker is None:
            return []
        return breaker(relative_id, column_name, author=author)

    def resolve_named_version(self, relation_name: str, word: str) -> int:
        """The snapshot id `CURRENT` or `PREVIOUS` names for this relation, now.

        The public face of `_resolve_version_spec` for EXECUTE's symbolic
        arguments: same resolver, same virtual-tag semantics (`previous` is the
        previous version of the DATA, walking past compaction), but with tags
        excluded - a task argument names a moment, and a tag smuggled through
        here would be a value the argument's word does not say it is.
        """
        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        dataset = catalog.load_dataset(relative_id)
        return self._resolve_version_spec(
            catalog, dataset, relative_id, relation_name, word, allow_tag=False
        )

    def _resolve_version_spec(
        self,
        catalog,
        dataset,
        relative_id: str,
        relation_name: str,
        version_spec: Optional[str],
        allow_tag: bool,
    ) -> int:
        """The snapshot id a written version spec names.

        One resolver for every statement that names a version, so `CURRENT` and
        `PREVIOUS` cannot come to mean one thing on a read and another in DDL.
        The spellings are:

          <digits>    that snapshot id, verbatim
          current     the head - what an unqualified read returns
          previous    the previous VERSION OF THE DATA, which steps over the
                      compaction and statistics commits that changed no rows
          <name>      a tag, when `allow_tag` (rollback takes one, CREATE TAG
                      does not - a tag whose version is another tag is a copy
                      that silently stops tracking it)

        The four cases cannot collide: `current` and `previous` are names the
        catalog refuses to let a tag take, so a bare word is a tag name or it is
        nothing.
        """
        spec = (version_spec or "current").strip()

        if spec.isdigit():
            return int(spec)

        lowered = spec.lower()

        if lowered == "current":
            current = dataset.snapshot()
            if current is None:
                raise ValueError(
                    f"The dataset {relation_name} exists, but no data has been committed "
                    "to it yet, so there is no version to name."
                )
            return current.snapshot_id

        if lowered == "previous":
            if dataset.snapshot() is None:
                raise ValueError(
                    f"The dataset {relation_name} exists, but no data has been committed "
                    "to it yet, so there is no version to name."
                )
            previous = dataset.previous_user_snapshot()
            if previous is None:
                raise ValueError(
                    f"No previous version for {relation_name} - it is at the earliest "
                    "version of its data."
                )
            return previous.snapshot_id

        if not allow_tag:
            raise ValueError(
                f"'{spec}' is not a version. Write a snapshot id, CURRENT or PREVIOUS."
            )

        from opteryx_catalog.exceptions import TagNotFound

        try:
            return catalog.resolve_tag(relative_id, spec)
        except TagNotFound as exc:
            # Deliberately does NOT list the tags that do exist - somebody who
            # cannot see a dataset's tags must not learn them from a failed
            # guess. Same rule as the read path's tag resolution.
            raise ValueError(f"No tag {spec} on {relation_name}.") from exc

    def rollback_relation(
        self,
        relation_name: str,
        version_spec: str,
        author: Optional[str] = None,
    ) -> dict:
        """Move the relation's head to an older snapshot - `ROLLBACK TO VERSION`.

        Every unqualified read of the relation sees the head, so this restores
        that version of the data for everybody at once without moving a byte.
        Nothing is deleted: the snapshots it moves off stay readable by id and
        still appear in `SHOW SNAPSHOTS`, so the rollback is itself reversible
        by rolling forward to the id it moved off - which the catalog returns.

        Those snapshots are not PINNED, though. Ordinary retention still applies
        to them and they expire on schedule, after which the rollback can no
        longer be undone; a tag is what holds one indefinitely.
        """
        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        dataset = catalog.load_dataset(relative_id)

        snapshot_id = self._resolve_version_spec(
            catalog, dataset, relative_id, relation_name, version_spec, allow_tag=True
        )

        from opteryx_catalog.exceptions import DatasetLocked
        from opteryx_catalog.exceptions import SnapshotMissingError

        try:
            return catalog.rollback_dataset(relative_id, snapshot_id, author=author)
        except (SnapshotMissingError, DatasetLocked) as exc:
            # Translated at the boundary, as `create_tag` and `drop_tag` do: an
            # `opteryx_catalog.exceptions` class name is not something a reader
            # of SQL should be shown. The catalog's message already names the
            # snapshot and what is wrong with it, so it is kept verbatim rather
            # than reworded into a second place for that wording to drift.
            raise ValueError(str(exc)) from exc

    def create_tag(
        self,
        relation_name: str,
        tag_name: str,
        version_spec: str,
        author: Optional[str] = None,
    ) -> dict:
        """Bind a name to one snapshot and pin that snapshot from expiry.

        `version_spec` is what the reader wrote - a snapshot id, `current` or
        `previous` - and is resolved to an id HERE, where the catalog is, rather
        than in the planner. The resolution is deliberately identical to the read
        path's, so `CREATE TAG t AS OF VERSION PREVIOUS` names exactly the
        snapshot `VERSION AS OF PREVIOUS` would have read - including PREVIOUS
        meaning the previous VERSION OF THE DATA rather than the literal parent
        snapshot. See `_resolve_version_spec`.

        The tag stores an ID, never the word: a tag is immutable, and one holding
        the phrase "current" would silently mean something different tomorrow.
        """
        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        dataset = catalog.load_dataset(relative_id)

        snapshot_id = self._resolve_version_spec(
            catalog, dataset, relative_id, relation_name, version_spec, allow_tag=False
        )

        from opteryx_catalog.exceptions import SnapshotMissingError
        from opteryx_catalog.exceptions import TagError

        try:
            return catalog.create_tag(relative_id, tag_name, snapshot_id, author=author)
        except (TagError, SnapshotMissingError) as exc:
            # Translated at the boundary, like TagNotFound below and DatasetNotFound
            # above: an `opteryx_catalog.exceptions` class name is not something a
            # reader of SQL should ever be shown. The catalog's message is kept
            # verbatim - it already names the tag, the snapshot it holds, and what
            # to do about it, and rewording it here would be a second place for
            # that wording to drift. SnapshotMissingError is in the same list
            # because a version that does not resolve is the other way this
            # statement fails, and it must not be the one that leaks.
            raise ValueError(str(exc)) from exc

    def drop_tag(
        self,
        relation_name: str,
        tag_name: str,
        author: Optional[str] = None,
    ) -> None:
        """Remove a tag, releasing the snapshot it held.

        The snapshot returns to the ordinary retention rules at once, and expires
        on the next run if it is already past the window. That is the point of the
        statement, not a side effect of it.
        """
        from opteryx_catalog.exceptions import TagNotFound

        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)

        try:
            catalog.drop_tag(relative_id, tag_name, author=author)
        except TagNotFound as exc:
            raise ValueError(f"There is no tag {tag_name} on {relation_name}.") from exc

    def list_tags(self, relation_name: str) -> list:
        """The tags on a dataset, as the catalog's plain dicts."""
        workspace, relative_id = self._parse_identifier(relation_name)
        catalog = self._get_catalog(workspace)
        return catalog.list_tags(relative_id)

    def list_triggers(self, relation_name: str) -> list:
        """The triggers a holder carries - a dataset's, or a task's for a
        schedule or signal trigger - as the catalog's plain dicts."""
        workspace, relative_id, catalog = self._definitions(relation_name)
        return catalog.list_triggers(relative_id, **self._holder_kwargs(relation_name))

    # View operations (Eidetic capability)
    def get_view(self, view_name: str):
        """Retrieve the definition of the specified view."""
        from opteryx.connectors.capabilities.eidetic import ViewDefinition

        # Parse catalog name and relative identifier
        workspace, relative_id = self._parse_identifier(view_name)
        catalog = self._get_catalog(workspace)

        # Parse relative_id into collection and name
        # For "clickbench.q01": collection="clickbench", name="q01"
        parts = relative_id.split(".")
        name = parts[-1]
        collection = ".".join(parts[:-1])

        identifier = (collection, name)
        view = catalog.load_view(identifier)

        return ViewDefinition(
            name=view.name,
            statement=view.definition,
            owner=view.metadata.author,
            last_row_count=view.metadata.last_execution_records,
            schema=_normalized_view_schema(view.metadata.schema, view_name),
        )

    def list_views(self, prefix: str = None) -> list:
        """List all available views in the specified catalog and schema."""
        from opteryx.connectors.capabilities.eidetic import ViewDefinition

        # Determine namespace to list from
        namespace = prefix or "default"

        # Resolve catalog for namespace
        catalog = self._get_catalog(namespace)

        # Get view identifiers from catalog
        view_identifiers = catalog.list_views(namespace)

        # Load each view and convert to ViewDefinition
        views = []
        for identifier in view_identifiers:
            try:
                view = catalog.load_view(identifier)
                views.append(
                    ViewDefinition(
                        name=view.name,
                        statement=view.metadata.sql_text,
                        owner=view.metadata.author,
                        last_row_count=view.metadata.last_row_count,
                        schema=_normalized_view_schema(view.metadata.schema, view.name),
                    )
                )
            except (KeyError, AttributeError):
                # Skip views that can't be loaded or have missing attributes
                pass

        return views

    def create_view(
        self,
        view_name: str,
        statement: str,
        update_if_exists: bool = False,
        owner: str = None,
        schema: Optional[RelationDescriptor] = None,
    ):
        """Create a new view with the given name and definition.

        `schema` is the view's output columns as the binder resolved them from
        `statement` - recorded as catalog metadata, never read back to expand
        the view. The catalog stores it in its own column spelling, the same one
        a dataset's schema document uses.
        """
        # Parse view_name into workspace and relative identifier
        workspace, relative_id = self._parse_identifier(view_name)
        catalog = self._get_catalog(workspace)

        # Split relative identifier into collection and name for catalog
        parts = relative_id.split(".")
        name = parts[-1]
        collection = ".".join(parts[:-1])

        identifier = (collection, name)
        catalog.create_view(
            identifier=identifier,
            sql=statement,
            update_if_exists=update_if_exists,
            author=owner,
            schema=schema,
        )

    def drop_view(self, view_name: str, author: Optional[str] = None):
        """Drop the specified view."""
        # Parse view_name into workspace and relative identifier
        workspace, relative_id = self._parse_identifier(view_name)
        catalog = self._get_catalog(workspace)

        # Split relative identifier into collection and name for catalog
        parts = relative_id.split(".")
        name = parts[-1]
        collection = ".".join(parts[:-1])

        identifier = (collection, name)
        catalog.drop_view(identifier, author=author)

    # Property graph operations (Eidetic capability): canonical CREATE PROPERTY GRAPH
    # text, held by the catalog beside its views.
    def get_property_graph(self, graph_name: str):
        from opteryx.connectors.capabilities.eidetic import PropertyGraphDefinition

        workspace, relative_id = self._parse_identifier(graph_name)
        record = self._get_catalog(workspace).load_property_graph(_collection_and_name(relative_id))
        return PropertyGraphDefinition(
            name=graph_name,
            statement=record["statement"],
            owner=record.get("author"),
            description=record.get("description"),
        )

    def create_property_graph(
        self,
        graph_name: str,
        statement: str,
        update_if_exists: bool = False,
        owner: Optional[str] = None,
        vertex_tables: Optional[list] = None,
        edge_tables: Optional[list] = None,
        includes: Optional[list] = None,
    ):
        import inspect

        workspace, relative_id = self._parse_identifier(graph_name)
        catalog = self._get_catalog(workspace)
        # Engine and catalog deploy separately (see `_provenance_kwargs`): a
        # catalog older than the stored element tables takes only the text, and
        # the graph is still fully defined by it - the structure is for readers
        # that draw it, and is absent until the graph is next created or replaced.
        kwargs = {}
        try:
            accepts = inspect.signature(catalog.create_property_graph).parameters
        except (TypeError, ValueError):
            accepts = {}
        if vertex_tables is not None and "vertex_tables" in accepts and "edge_tables" in accepts:
            kwargs = {"vertex_tables": vertex_tables, "edge_tables": edge_tables or []}
            if "includes" in accepts:
                kwargs["includes"] = includes or []
            elif includes:
                # an older catalog refuses a structure whose edges end on another
                # graph's vertex tables; the text alone still defines the graph
                kwargs = {}
        catalog.create_property_graph(
            _collection_and_name(relative_id),
            statement,
            author=owner,
            update_if_exists=update_if_exists,
            **kwargs,
        )

    def drop_property_graph(self, graph_name: str, author: Optional[str] = None):
        workspace, relative_id = self._parse_identifier(graph_name)
        self._get_catalog(workspace).drop_property_graph(_collection_and_name(relative_id), author=author)

    def view_exists(self, view_name: str) -> bool:
        """Check if the specified view exists."""
        # Parse view_name into workspace and relative identifier
        workspace, relative_id = self._parse_identifier(view_name)
        catalog = self._get_catalog(workspace)

        # Split relative identifier into collection and name for catalog
        parts = relative_id.split(".")
        name = parts[-1]
        collection = ".".join(parts[:-1])

        identifier = (collection, name)
        return catalog.view_exists(identifier)

    def set_comment(self, object_name: str, comment: str, describer: str = "system"):
        """Set a comment on a view or table."""
        # Parse object_name into workspace and relative identifier
        workspace, relative_id = self._parse_identifier(object_name)
        catalog = self._get_catalog(workspace)

        # Split relative identifier into collection and name for catalog
        parts = relative_id.split(".")
        name = parts[-1]
        collection = ".".join(parts[:-1])

        identifier = (collection, name)

        object_name_type, _ = self.locate_object(object_name)
        if object_name_type == TableType.Table:
            # Update table comment
            catalog.update_dataset_description(
                identifier=identifier, description=comment, describer=describer
            )
            definitions = self._external_definitions(workspace)
            if definitions is not None and hasattr(definitions, "external_table_described"):
                definitions.external_table_described(relative_id, comment)
            return
        if object_name_type == TableType.View:
            # Update view comment
            catalog.update_view_description(
                identifier=identifier, description=comment, describer=describer
            )
            return

        raise DatasetNotFoundError(connector=self, dataset=object_name)


def _catalog_profile_config():
    """The catalog's content-profile pattern set (blob, splits, no_split_mask,
    version), or None when the installed catalog has none to give (no tyran
    there, or a catalog from before profile_config)."""
    try:
        from opteryx_catalog.catalog import content_types
    except ImportError:
        return None
    profile_config = getattr(content_types, "profile_config", None)
    return None if profile_config is None else profile_config()


class _DataFileWriterHandle:
    """The engine's view of one streaming data file (Writable.open_data_file_writer).

    Wraps the catalog's DataFileWriter opened WITHOUT statistics: the engine
    describes every file itself, natively (FileStats - the catalog manifest's
    full statistic set), as the row groups stream out. `close` answers with the
    native file row and records, on the connector, the field-ids the catalog
    keys this file's statistics by - which the commit writes into the manifest
    it hands the catalog.
    """

    def __init__(self, inner, connector):
        from opteryx.compiled.planner.native_manifest import FileStats

        self._inner = inner
        self._connector = connector
        self._stats = FileStats()
        # String columns get the catalog's content profile, computed here as
        # every other statistic is: the catalog keeps the pattern set and its
        # version (content_types.profile_config), so a file written here
        # profiles the same as one the catalog describes itself. Without it,
        # one engine-written file left a column's content type unknown.
        profile_config = _catalog_profile_config()
        if profile_config is not None:
            self._stats.set_pattern_profile(*profile_config)

    @property
    def file_path(self) -> str:
        return self._inner.data_path

    @property
    def location(self) -> Optional[str]:
        """The dataset location the catalog put this file under (None when the
        catalog's writer has none to report)."""
        return self._inner.location

    @property
    def uncompressed_size_in_bytes(self) -> int:
        return self._stats.uncompressed_size

    @property
    def record_count(self) -> int:
        return self._inner.record_count

    def write_row_group(self, morsel) -> None:
        # Statistics first: a column the kernels refuse is found before any
        # bytes of this row group are encoded or sent.
        self._stats.add_row_group(morsel)
        self._inner.write_row_group(morsel)

    def close(self):
        written = self._inner.close()
        self._connector._record_written(written.file_path, self._inner.field_id_by_name)
        return self._stats.file_row(
            written.file_path,
            "PARQUET",
            written.record_count,
            written.file_size_in_bytes,
            written.row_group_count,
            self._stats.uncompressed_size,
        )

    def abort(self) -> None:
        self._inner.abort()
