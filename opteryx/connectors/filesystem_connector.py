"""
Generic filesystem connector using Arrow FileSystem interface.

This provides a gateway connector (FileSystemConnector) and transient table reader
(FileSystemTable) following the same pattern as OpteryxConnector/OpteryxTable.
"""

import os
from typing import Dict, Generator, Optional, Tuple

from opteryx.connectors import TableType
from opteryx.connectors.base.base_connector import BaseConnector, BaseTable
from opteryx.connectors.capabilities import LimitPushable, PredicatePushable, TopNPushable
from opteryx.connectors.capabilities.topn_pushable import single_physical_column_topn
from opteryx.exceptions import (
    InvalidInternalStateError,
    DataError,
    DatasetNotFoundError,
    EmptyDatasetError,
    NotSupportedError,
    UnsupportedSyntaxError,
    UnsupportedTypeError,
    md_cause,
    md_code,
)
from opteryx.models.dataset_format import AVRO
from opteryx.models.dataset_format import JSONL
from opteryx.models.dataset_format import ORC
from opteryx.models.dataset_format import PARQUET
from opteryx.models.dataset_format import SCAN_READERS
from opteryx.models.dataset_format import SKENE
from opteryx.models.dataset_format import VORTEX
from opteryx.models.dataset_format import dataset_format
from opteryx.models.dataset_format import format_for_path
from opteryx.models.dataset_format import single_format
from opteryx.types.logical_type import LogicalCategory
from opteryx.types.schema import ColumnDescriptor
from opteryx.types.schema import RelationDescriptor

OS_SEP = os.sep

# Process-global manifest cache: dataset -> (signature, NativeManifest).
# The gateway connector is recreated per query, so the built manifest (list +
# stat + per-file footer-stats parse, ~5ms on a 99-file dataset) would otherwise
# be rebuilt every time. Keyed on a (name, size, mtime) file-set signature, so
# any add/remove/resize/rewrite changes the signature and the entry is rebuilt —
# a hit provably describes the current dataset, never a stale read. Bounded by
# entry count (manifests can be large); FIFO eviction — the working set of
# distinct datasets in a session is small.
_MANIFEST_CACHE: dict = {}
_MANIFEST_CACHE_MAX = 128

# Parsed parquet footer metadata (rugo ParquetMetadata — owned Python objects,
# no buffer views), keyed by (path, size, mtime) so any rewrite invalidates.
# A schema read that misses _SCHEMA_CACHE (below) builds its RelationDescriptor
# fresh from this parse (rugo_to_relation_schema). Only the file read and thrift
# parse are cached here; LRU, bounded.
_FOOTER_METADATA_CACHE: dict = {}
_FOOTER_METADATA_CACHE_MAX = 256

# The dataset schema, keyed by dataset and valid only for the SAME file-set
# signature the manifest cache uses, so it is never staler than the manifest.
# It is a RelationDescriptor: no identities to re-mint, since the binder mints
# every bound column in its own query. The cached value is still a TEMPLATE
# nobody holds - each hand-out is a `copy()`, so a holder adjusting what it was
# handed never reaches the cache. The entry also records the row estimate
# building the schema added to telemetry, which each hand-out adds again — a hit
# reports what a fresh read would. Bounded like the manifest cache; LRU.
_SCHEMA_CACHE: dict = {}
_SCHEMA_CACHE_MAX = _MANIFEST_CACHE_MAX



def _read_parquet_footer_envelope(filesystem, path: str, size: int) -> bytes:
    """`PAR1` + footer + length + `PAR1` for the Parquet file at `path` (`size`
    bytes), read with at most two ranged reads — the only bytes a schema needs."""
    from opteryx.connectors.parquet_io.pool_reader import footer_suffix_bytes

    if size < 12:
        raise DataError(f"{md_code(path)} is too small to be a Parquet file ({size} bytes).")
    # The native footer readers' own sizing rule, so this read and theirs agree.
    tail_len = min(size, footer_suffix_bytes(size))
    tail = bytes(filesystem.read_ranges(path, [(size - tail_len, tail_len)])[0])
    if len(tail) != tail_len or tail[-4:] != b"PAR1":
        raise DataError(f"{md_code(path)} does not end with a Parquet footer.")
    footer_len = int.from_bytes(tail[-8:-4], "little")
    need = footer_len + 8
    if need > size - 4:
        raise DataError(f"{md_code(path)} declares a {footer_len}-byte footer in a {size}-byte file.")
    if need > tail_len:
        tail = bytes(filesystem.read_ranges(path, [(size - need, need)])[0])
        if len(tail) != need:
            raise DataError(f"{md_code(path)}: short read of its {footer_len}-byte footer.")
    return b"PAR1" + tail[-need:]


def _refuse_vector_columns(schema: RelationDescriptor, blob_name: str) -> RelationDescriptor:
    """Vectors are made by the system, never brought in (architect ruling 2026-10-01): the
    only stored vectors a query reads are a table's embedding column, which the table's own
    writes fill. A skene file can still carry one, so a relation that does is refused here —
    at the one place a skene relation's schema enters a query — rather than letting a vector
    of unknown origin reach a projection, a filter or a client."""
    for column in schema.columns:
        if column.column_type.category == LogicalCategory.VECTOR:
            raise UnsupportedTypeError(
                f"Column {md_code(column.name)} of {md_code(blob_name)} is a VECTOR. Vectors are "
                "made by the system — only a table's embedding column holds them."
            )
    return schema


# skene StatFlag kStatMin | kStatMax (skene/include/skene/format.h): a row group's
# min/max ordinals are only meaningful when both are tracked.
_SKENE_STAT_MIN_MAX = 0b11


def _skene_node_count(node) -> int:
    """A schema node and every descendant: the width it takes in a row group's
    depth-first statistics list."""
    return 1 + sum(_skene_node_count(child) for child in node["children"])


def parquet_key_unit(lo, hi, num_rows, null_count):
    """A parquet row group as a key unit: (min, max, proven_distinct, non_null_rows).
    Parquet footers prove no distinct count; -1 rows where the null count is unrecorded."""
    return (lo, hi, 0, num_rows - null_count if null_count >= 0 and num_rows >= null_count else -1)


class FileSystemTable(BaseTable, PredicatePushable, LimitPushable, TopNPushable):
    """
    Transient table reader for filesystem-based datasets.

    Created per query to read a specific dataset. Holds reference to parent
    connector's filesystem for optimized I/O.
    """

    __mode__ = "Blob"
    __synchronousity__ = "synchronous"

    # Capability declarations. limit-pushdown and can_push are re-gated per
    # instance once the dataset's format is discovered (get_dataset_metadata):
    # only formats whose reader honors a pushed limit/predicate may accept one.
    supports_predicate_pushdown = True
    supports_limit_pushdown = True
    # NOT filtered-limit pushable. ParquetReadNode's own decrement is on emitted
    # (post-predicate) rows, but the scan is served by NativeParquetScanSource,
    # whose `row_limit` counts rows as they are CLAIMED, before the reader-side
    # predicate (native_parquet_scan_source.hpp, `row_limit`). Measured
    # 2026-09-14: `WHERE followers > 100 LIMIT 5` returned 3 rows. Until the
    # native source counts survivors, a LIMIT over a predicate stays above it.
    supports_filtered_limit_pushdown = False
    # ParquetReadNode consumes the single-key top-N spec (`topn_sort_name`).
    supports_topn_pushdown = True
    supports_async = True

    # Until discovery runs, assume parquet (the discovery default for an empty
    # dataset). get_dataset_metadata overwrites this per instance.
    dataset_file_format = PARQUET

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

    PUSHABLE_TYPES = {
        LogicalCategory.VARBINARY,
        LogicalCategory.BOOLEAN,
        LogicalCategory.FLOAT,
        LogicalCategory.INTEGER,
        LogicalCategory.VARCHAR,
        LogicalCategory.TIMESTAMP,
        LogicalCategory.DATE,
    }

    # SKENE's own set. Its reader-side filter runs the SAME c-native predicate VM
    # the engine's Filter operator runs (native_skene_scan_source.hpp), so the type
    # gate here describes an admission decision, not a reader limitation.
    #
    # DECIMAL is the difference, and it is not cosmetic: without it a mixed WHERE
    # (TPC-H Q06 — a DATE range AND a DECIMAL range AND a DECIMAL bound) SPLITS
    # into a pushed program plus a residual Filter, which is two filter passes
    # where one fused pass ran before. That split is the mechanism behind Q06's
    # measured loss on the plan-level-acceptance prototype. Decimal comparisons
    # reach the reader correctly because the predicate is lowered ONCE here, through
    # `_rewrite_decimal_compares` (an off-scale literal against a DECIMAL column is
    # rescaled at plan time) — the same lowering a Filter node gets.
    #
    # It is NOT widened to every LogicalCategory. A type admitted here CONSUMES the
    # Filter node, so admitting one the reader has not been exercised on converts a
    # missed optimization into a failed query; the remaining categories are a
    # follow-up with their own evidence, not an assumption.
    SKENE_PUSHABLE_TYPES = PUSHABLE_TYPES | {LogicalCategory.DECIMAL}

    def __init__(
        self,
        dataset: str,
        filesystem,
        storage_type: str,
        original_relation: Optional[str] = None,
        **kwargs,
    ):
        """
        Initialize the table reader for a specific dataset.

        Args:
            dataset: The dataset name/path (already lowercased by the binder's
                case-folding — see `original_relation`)
            filesystem: Reference to the filesystem from parent connector
            storage_type: Type identifier for telemetry (LOCAL, GCS, S3, etc.)
            original_relation: The relation exactly as typed in SQL, before the
                binder's `.lower()`. FileSystemConnector sets
                `requires_original_case = True`, so the binder always forwards
                this — filesystem paths are case-sensitive on Linux/POSIX, so
                the lowercased `dataset` would silently point at a different
                (usually nonexistent) path.
            **kwargs: Additional parameters passed to BaseTable
        """
        BaseTable.__init__(self, dataset=dataset, **kwargs)
        PredicatePushable.__init__(self, **kwargs)
        LimitPushable.__init__(self, **kwargs)

        if original_relation is not None:
            self.dataset = original_relation

        self.filesystem = filesystem
        self.__type__ = storage_type

        # Initialize counters for telemetry
        self.rows_seen = 0
        self.blobs_seen = 0

        # The name the reader WROTE, kept before `dataset` becomes a path. An error
        # names the relation the statement names: `testdata.flat.planets`, not
        # `testdata/flat/planets`, which is this connector's private spelling of it
        # and not a name the reader can act on - the same relation read through the
        # catalog is reported with dots. Held rather than reconstructed, because
        # after normalization a separator the connector introduced and one the
        # reader typed (`FROM 'data/file.parquet'`) are indistinguishable.
        self.relation_name = self.dataset

        # Normalize dataset path
        if self.dataset and OS_SEP not in self.dataset and "/" not in self.dataset:
            self.dataset = self.dataset.replace(".", OS_SEP)

    def row_group_key_bounds(self, column: str, paths, sizes):
        """Per-row-group ``(min, max, proven_distinct, non_null_rows)`` of one top-level
        integer column, for each of `paths` (parallel list).

        An entry is a list in row-group order, or ``None`` for a file whose row groups
        do not ALL carry integer statistics for the column - a partial list would let
        a caller reason about a subset of the file. ``proven_distinct`` is a count the
        footer PROVES (skene's exact row-group count), 0 where it only estimates or
        does not track one; parquet footers carry no such flag, so it is always 0
        there. ``non_null_rows`` is the footer's row count less its null count, -1
        where either is unrecorded.
        """
        sized = {path: size for path, size in zip(paths, sizes, strict=True)}
        if self.dataset_file_format == PARQUET:
            from opteryx.connectors.parquet_io.pool_reader import row_group_int_bounds

            return [
                None if groups is None else [parquet_key_unit(*group) for group in groups]
                for groups in row_group_int_bounds(self.filesystem, list(paths), column, sized)
            ]
        if self.dataset_file_format == SKENE:
            return [self._skene_row_group_key_bounds(column, path) for path in paths]
        if self.dataset_file_format == VORTEX:
            return [self._vortex_zone_key_bounds(column, path, sized[path]) for path in paths]
        raise RuntimeError(
            f"row_group_key_bounds is not served for {self.dataset_file_format} datasets; "
            "the caller must check supports_row_group_key_bounds"
        )

    def _vortex_zone_key_bounds(self, column: str, path: str, size: int):
        """A Vortex file's zones as its "row groups" (docs/VORTEX_FORMAT_PROPOSAL.md §9.13):
        each zone's (min, max, 0), or None when rugo reads no zone bounds for the column. A
        zone holding no value holds no key, so it is no witness and is left out. Vortex zone
        tables carry no distinct count, so none is proven."""
        from rugo.rugo_native import read_vortex_zone_key_bounds
        from rugo.rugo_native import vortex_zone_segments

        from opteryx.connectors.vortex_io import read_segments
        from opteryx.connectors.vortex_io import read_tail

        try:
            tail = read_tail(self.filesystem, path, size)
            segments = read_segments(self.filesystem, path, vortex_zone_segments(tail, size, column))
            zones = read_vortex_zone_key_bounds(tail, column, size, segments)
        except RuntimeError as err:
            raise DataError(f"The Vortex file {md_code(path)} could not be read. {md_cause(err)}") from err
        # shortcut: zone tables give no non-null count here, so zones claim no rows (-1);
        # upgrade when rugo reads zone row/null counts and a Vortex top-N needs them.
        return None if zones is None else [(lo, hi, 0, -1) for lo, hi in zones]

    def _skene_row_group_key_bounds(self, column: str, path: str):
        from skene import read_metadata as _skene_read_metadata

        file_obj = self.filesystem.open_input_file(path)
        try:
            metadata = _skene_read_metadata(file_obj.memoryview)
        finally:
            file_obj.close()
        # A row group's statistics list runs depth-first over the schema nodes,
        # children included, so a column's slot is the node count before it.
        slot = 0
        for node in metadata["columns"]:
            if node["name"] == column:
                break
            slot += _skene_node_count(node)
        else:
            return None
        groups = []
        for row_group in metadata["row_groups"]:
            stats = row_group["column_statistics"][slot]
            if stats is None or (stats["flags"] & _SKENE_STAT_MIN_MAX) != _SKENE_STAT_MIN_MAX:
                return None
            proven = stats["ndv"] if stats["ndv_exact"] else 0
            # shortcut: no non-null count is read here, so skene row groups claim no
            # rows (-1); upgrade when a skene ORDER BY ... LIMIT bound needs them.
            groups.append((stats["min_ordinal"], stats["max_ordinal"], proven, -1))
        return groups

    def can_push_topn(self, order_by) -> bool:
        return single_physical_column_topn(order_by)

    def can_push(self, operator, types: set = None, text_paths=frozenset()) -> bool:
        """Format-aware predicate gate.

        Accepting here has teeth: the pushdown strategy CONSUMES the Filter node,
        so a format that accepts a predicate its reader does not apply returns
        wrong answers silently. Every branch below is a statement about what that
        format's reader actually does.

        PARQUET takes PredicatePushable's generic gate against this class's
        PUSHABLE_OPS/TYPES.

        SKENE takes the same generic gate, against SKENE_PUSHABLE_TYPES — this
        instance's PUSHABLE_TYPES, re-gated per format in get_dataset_metadata
        alongside the limit gate. Its reader-side row filter runs inside
        NativeSkeneScanSource's decode workers and evaluates the SAME c-native
        predicate program the engine's Filter operator would have run, so what it
        can apply is what a Filter can apply.

        skene ALSO sets PUSHABLE_SCALAR_FUNCTIONS (same place, same reason): a
        scalar FUNCTION may sit anywhere in the predicate, so `LENGTH(URL) > 5`
        pushes. It was declined purely for being a COMPARISON over a FUNCTION,
        while `URL <> ''` — the same length-answerable test — pushed because
        predicate_rewriter had already normalised it into a UNARY_OPERATOR. That
        was a shape accident, not a capability boundary. PARQUET deliberately does
        NOT set it: its pushed predicate routes through `_native_scan_plan`, which
        REFUSES the scan on a program it cannot lower c-natively, so widening it
        changes which scans run at all and needs its own measurement.

        This REVERSES the earlier decline (architect ruling, 2026-08-21). That
        decline's rationale — "a reader-side row filter serializes work the
        parallel engine Filter does concurrently, +460ms across TPC-H SF1" — was
        measured against the compile-time materialized path, which no longer
        exists: the scan is now N workers claiming row groups off an atomic
        counter, and a filter on those workers serializes nothing. The ruling does
        not rest on a re-measurement either way — pushing selection and projection
        toward the scan is a rule applied without cost information to justify it.

        VORTEX takes the same generic gate as PARQUET (docs/VORTEX_FORMAT_PROPOSAL.md §9.8,
        the Parquet pattern): NativeVortexScanSource runs the pushed predicate over every
        morsel it emits, and the compiler arms every pushed predicate there or fails.

        JSONL delegates to JsonlPredicatePushable — the same (deliberately
        narrower) gate READ_JSONL uses, so a dataset scan and READ_JSONL over the
        same files push identically.

        Anything else declines: a declined predicate stays behind as a Filter
        node — a missed optimization, never a dropped predicate. File-level
        pruning is unaffected by the answer here either way; ManifestPruningStrategy
        prunes from `node.predicates` AND from parent Filter nodes, which it reads
        without consuming.
        """
        if self.dataset_file_format in (PARQUET, SKENE, VORTEX):
            return PredicatePushable.can_push(self, operator, types, text_paths)
        if self.dataset_file_format == JSONL:
            from opteryx.connectors.jsonl_io import JsonlPredicatePushable

            return JsonlPredicatePushable.can_push(JsonlPredicatePushable(), operator, types)
        return False

    @property
    def supports_int64_timestamp_retag(self) -> bool:
        """Format-aware declaration of the scan-declared INT64→TIMESTAMP64 retag.

        Per-format like can_push, and for the same reason: this one class fronts
        readers with genuinely different capabilities, so the capability has to
        be answered per instance, after get_dataset_metadata has discovered the
        format.

        PARQUET honours it: the footer gate admits a bare-int64 column asked for
        as TIMESTAMP (pool_reader.pyx, "R7b close-out") and build_temporal_column
        retags it from `logical_coerce`, which the compiler derives from the
        PLAN-declared type — so a scan retyped by TimestampCastSinkStrategy is
        picked up end to end.

        SKENE honours it: NativeSkeneScanSource and SkeneReadNode both allowlist
        exactly this one verbatim retag against the bind-time schema.

        JSONL does not: its reader types columns from the data it decodes, with
        no plan-declared retag path.
        """
        return self.dataset_file_format in (PARQUET, SKENE)

    def get_list_of_blob_names(self, prefix: str, predicates=None):
        """
        Get list of blob names (file paths) matching the prefix.

        Excludes the dataset manifest. It is itself a `.parquet` sitting in the
        tree it describes, and every discovery path here filters on that suffix —
        so without this it would be read back as a DATA file: its columns would
        become the dataset's schema, and its rows would be returned as results.
        This is the single funnel all discovery goes through (schema reads, the
        executor's file list, ANALYZE), so the exclusion lives here rather than
        being re-derived — and missed — at each call site.

        The list is SORTED. Filesystem enumeration order is unspecified (readdir
        order, object-store paging), and a dataset's bind-time schema is the first
        file's — so an unsorted listing let a folder of differing schemas bind to a
        different schema from run to run.

        Args:
            prefix: Directory/path prefix to list files from
            predicates: Optional predicates (not used for file listing)

        Returns:
            List of file paths, manifest excluded
        """
        from opteryx.models.manifest_io import is_dataset_manifest

        return [
            info.path for info in self._list_blob_infos(prefix) if not is_dataset_manifest(info.path)
        ]

    def _list_blob_infos(self, prefix: str) -> list:
        """ONE listing of `prefix`: every file — dataset manifest INCLUDED — with the
        size and modification time the listing itself carries, sorted by path (see
        `get_list_of_blob_names` for why the order matters). Callers that need sizes
        or mtimes take them from here instead of stat-ing the files again."""
        return sorted(
            self.filesystem.list_file_infos(prefix, recursive=True), key=lambda info: info.path
        )

    def read_blob(self, *, blob_name: str, just_schema=False, info=None):
        """
        Read a single blob using the filesystem.

        FileSystemConnector is a legacy path that is no longer used by the query executor.
        All parquet scans are routed to ParquetReadNode via the physical planner.

        For schema-only reads, this uses rugo to extract Parquet metadata without
        loading data.

        Args:
            blob_name: Path to the blob
            just_schema: If True, only return schema

        Returns:
            RelationDescriptor if just_schema=True

        Raises:
            UnsupportedSyntaxError: For data reads
        """
        if not just_schema:
            raise InvalidInternalStateError(
                "A Parquet read reached FileSystemConnector; all Parquet scans go "
                "through ParquetReadNode."
            )

        # Schema-only read using rugo metadata extraction
        from opteryx.connectors._rugo_schema import rugo_to_relation_schema

        try:
            from rugo.parquet import (
                read_metadata_from_memoryview,  # type: ignore[import]
            )
        except ImportError as e:
            raise RuntimeError(
                "rugo is required for schema-only reads but not available. "
                "Ensure rugo is compiled and in the Python path."
            ) from e

        try:
            # The parsed footer (owned Python objects) is cached by
            # (path, size, mtime); the RelationSchema is rebuilt fresh per
            # query — see _FOOTER_METADATA_CACHE for why both halves matter.
            if info is None:
                info = self.filesystem.get_file_info([blob_name])[0]
            cache_key = (
                blob_name,
                getattr(info, "size", None),
                getattr(info, "mtime", None),
            )
            rugo_metadata = _FOOTER_METADATA_CACHE.get(cache_key)
            if rugo_metadata is not None:
                # Refresh LRU position.
                _FOOTER_METADATA_CACHE.pop(cache_key, None)
                _FOOTER_METADATA_CACHE[cache_key] = rugo_metadata
                return rugo_to_relation_schema(rugo_metadata, schema_name=blob_name)

            # Only the footer is read: one ranged read of the file's tail, and a
            # second exact one when the footer is longer than that tail. A remote
            # file used to be fetched WHOLE here (open_input_stream is a
            # full-object GET on GCS/S3/HTTP) just to read its schema.
            rugo_metadata = read_metadata_from_memoryview(memoryview(
                _read_parquet_footer_envelope(self.filesystem, blob_name, info.size)))
            schema = rugo_to_relation_schema(rugo_metadata, schema_name=blob_name)
            if len(_FOOTER_METADATA_CACHE) >= _FOOTER_METADATA_CACHE_MAX:
                _FOOTER_METADATA_CACHE.pop(next(iter(_FOOTER_METADATA_CACHE)), None)
            _FOOTER_METADATA_CACHE[cache_key] = rugo_metadata
            return schema
        except Exception as e:
            if isinstance(e, UnsupportedSyntaxError):
                raise
            raise DataError(
                f"Unable to read Parquet metadata from {blob_name}: {type(e).__name__}: {e}"
            ) from e

    def _read_skene_schema(self, blob_name: str) -> RelationDescriptor:
        """Schema for a skene dataset, read exactly from the first file's footer."""
        from opteryx.connectors.skene_io import skene_metadata_to_schema
        from skene import SkeneError
        from skene import read_metadata as _skene_read_metadata

        # Same contract as the parquet path: the parsed footer (an owned dict,
        # no buffer views) is cached by (path, size, mtime) in
        # _FOOTER_METADATA_CACHE; the RelationSchema is rebuilt fresh per query.
        # Uncached, every skene query paid an mmap of the first file plus a full
        # footer parse (~16ms on the ClickBench mirror) at bind time.
        info = self.filesystem.get_file_info([blob_name])[0]
        cache_key = (
            blob_name,
            getattr(info, "size", None),
            getattr(info, "mtime", None),
        )
        metadata = _FOOTER_METADATA_CACHE.get(cache_key)
        if metadata is not None:
            # Refresh LRU position.
            _FOOTER_METADATA_CACHE.pop(cache_key, None)
            _FOOTER_METADATA_CACHE[cache_key] = metadata
            return _refuse_vector_columns(skene_metadata_to_schema(metadata, self.dataset), blob_name)

        file_obj = self.filesystem.open_input_file(blob_name)
        try:
            metadata = _skene_read_metadata(file_obj.memoryview)
        except SkeneError as err:
            raise DataError(f"The skene file {md_code(blob_name)} could not be read. {md_cause(err)}") from err
        finally:
            file_obj.close()
        if len(_FOOTER_METADATA_CACHE) >= _FOOTER_METADATA_CACHE_MAX:
            _FOOTER_METADATA_CACHE.pop(next(iter(_FOOTER_METADATA_CACHE)), None)
        _FOOTER_METADATA_CACHE[cache_key] = metadata
        return _refuse_vector_columns(skene_metadata_to_schema(metadata, self.dataset), blob_name)

    def _read_avro_schema(self, blob_name: str) -> RelationDescriptor:
        """Schema for a folder of Avro files, read from the first file's header alone."""
        from opteryx.connectors.avro_io import header_schema

        file_obj = self.filesystem.open_input_file(blob_name)
        try:
            _, columns = header_schema(file_obj.memoryview)
        except RuntimeError as err:
            raise DataError(f"The Avro file {md_code(blob_name)} could not be read. {md_cause(err)}") from err
        finally:
            file_obj.close()
        return RelationDescriptor(
            name=self.dataset,
            columns=[ColumnDescriptor(name=name, column_type=column_type) for name, column_type in columns],
        )

    def _read_orc_schema(self, blob_name: str) -> RelationDescriptor:
        """Schema for a folder of ORC files, read from the first file's footer alone."""
        from opteryx.connectors.orc_io import header_schema

        file_obj = self.filesystem.open_input_file(blob_name)
        try:
            columns = header_schema(file_obj.memoryview, md_code(blob_name))
        except RuntimeError as err:
            raise DataError(f"The ORC file {md_code(blob_name)} could not be read. {md_cause(err)}") from err
        finally:
            file_obj.close()
        return RelationDescriptor(
            name=self.dataset,
            columns=[ColumnDescriptor(name=name, column_type=column_type) for name, column_type in columns],
        )

    def _read_vortex_schema(self, blob_name: str) -> RelationDescriptor:
        """Schema for a folder of Vortex files, read from the first file's tail alone."""
        from opteryx.connectors.vortex_io import header_schema
        from opteryx.connectors.vortex_io import read_tail

        size = self.filesystem.get_file_info([blob_name])[0].size
        try:
            columns = header_schema(read_tail(self.filesystem, blob_name, size), size)
        except RuntimeError as err:
            raise DataError(f"The Vortex file {md_code(blob_name)} could not be read. {md_cause(err)}") from err
        return RelationDescriptor(
            name=self.dataset,
            columns=[ColumnDescriptor(name=name, column_type=column_type) for name, column_type in columns],
        )

    def _infer_jsonl_schema(self, blob_names: list) -> RelationDescriptor:
        """Schema for a JSONL dataset, inferred by decoding its first file that
        actually contains a record.

        JSONL has no cheap metadata path (rugo.jsonl.read_metadata fully
        decodes too), so this pays one decode at bind time — the same cost
        READ_JSONL's binder branch pays for the same reason, and bounded the
        same way: to the file's FIRST newline-aligned chunk rather than the
        whole file. Decoding the whole file materialised a vector for every row
        of every column purely to read the types back off it, so bind-time peak
        RSS grew with file size (~4.7MB per input MB) and a large enough blob
        could not be planned at all however cheap its execution.

        The bound is `iter_newline_chunks`' first chunk SPECIFICALLY, taken
        from the scan's own splitter so the two cannot drift, and NOT a smaller
        sample. rugo infers column TYPES from the whole buffer it is handed,
        not from the first `infer_sample_size` records (that governs the column
        SET) — a column of ints that becomes floats partway down a file decodes
        as INT64 from a short prefix and FLOAT64 from the whole file. Since
        JsonlReadNode validates every chunk's decoded types against the schema
        bound here, binding off anything other than the exact bytes of chunk 0
        would make that check fail on chunk 0 itself for such a file. Binding
        off chunk 0 makes them agree by construction. Cross-chunk drift within
        a blob still fails loud there, exactly as before.

        rugo yields NO morsel for a record-less file (zero bytes, or only
        blank/whitespace lines), so a bare `next()` used to leak a StopIteration
        out of read_dataset's generator as "RuntimeError: generator raised
        StopIteration" (PEP 479). Such a file is an empty relation, not a read
        failure — but it also has no schema to give, so it is SKIPPED as the
        schema source rather than defining a zero-column one. Binding zero
        columns off an empty first blob would make `SELECT *` over the dataset
        return nothing at all while other blobs held rows: a silent wrong
        answer where there used to be a loud crash. Only when EVERY blob is
        record-less is the dataset genuinely empty, and bound with no columns.
        This is the same rule READ_JSONL's binder branch applies to a glob's
        matched-file set.
        """
        from opteryx.connectors.jsonl_io import JSONL_SUPPORTED_TYPES
        from opteryx.connectors.jsonl_io import first_schema_chunk
        from opteryx.types.logical_type import column_type_from_vector
        from rugo.jsonl import read_jsonl as _rugo_read_jsonl

        sample_morsel = None
        for blob_name in blob_names:
            file_obj = self.filesystem.open_input_file(blob_name)
            try:
                schema_chunk, _, _ = first_schema_chunk(file_obj.memoryview, blob_name)
                if schema_chunk is None:
                    # Zero-byte blob: no chunk at all, so no schema to infer.
                    # Falls through to the record-less skip below, the same as a
                    # blob of nothing but blank lines.
                    sample_morsel = None
                else:
                    # No reader options are passed, exactly as before — this path
                    # has no READ_JSONL-style option syntax to resolve, so rugo's
                    # defaults apply. Only the buffer handed over has changed.
                    with _rugo_read_jsonl(schema_chunk) as reader:
                        sample_morsel = next(iter(reader), None)
            except RuntimeError as err:
                raise DataError(f"The JSONL file {md_code(blob_name)} could not be read. {md_cause(err)}") from err
            finally:
                file_obj.close()

            if sample_morsel is not None:
                break

        if sample_morsel is None:
            return RelationDescriptor(name=self.dataset, columns=[])

        schema_columns = []
        for raw_name in sample_morsel.column_names:
            name = raw_name.decode("utf-8") if isinstance(raw_name, bytes) else raw_name
            vector = sample_morsel.column(name.encode("utf-8"))
            if vector.type not in JSONL_SUPPORTED_TYPES:
                raise DataError(
                    f"JSONL dataset {self.dataset}: column '{name}' has inferred type "
                    f"{vector.type!r}, which the JSONL reader does not support."
                )
            schema_columns.append(
                ColumnDescriptor(
                    name=name,
                    column_type=column_type_from_vector(vector),
                )
            )
        return RelationDescriptor(name=self.dataset, columns=schema_columns)

    def read_dataset(
        self,
        columns: list = None,
        predicates: list = None,
        just_schema: bool = False,
        **kwargs,
    ) -> Generator[RelationDescriptor, None, None]:
        """
        Read the entire dataset from the filesystem.

        Args:
            columns: Columns to project
            predicates: Predicates to push down
            just_schema: If True, only return schema

        Yields:
            Morsel or schemas
        """
        if just_schema:
            from opteryx.models.manifest_io import is_dataset_manifest

            schema, estimated_rows = self._schema_from_listing(
                [
                    info
                    for info in self._list_blob_infos(self.dataset)
                    if not is_dataset_manifest(info.path)
                ]
            )
            if estimated_rows:
                self.telemetry.estimated_row_count += estimated_rows
            if schema is not None:
                yield schema
            return

        raise InvalidInternalStateError(
            "A Parquet read reached FileSystemConnector; all Parquet scans go through "
            "ParquetReadNode."
        )

    def _schema_from_listing(self, blob_infos: list) -> Tuple[Optional[RelationDescriptor], int]:
        """(schema, estimated_rows) from an already-made listing (manifest excluded);
        schema is None when the listing holds no file of the dataset's format.
        `estimated_rows` is the row estimate reading the schema produced, which the
        CALLER adds to telemetry — 0 when there is none."""
        blob_names = [info.path for info in blob_infos]
        # Single-format discovery: raises on a mixed listing, never drops files.
        dataset_fmt = dataset_format(blob_names, self.dataset) or PARQUET
        blob_infos = [info for info in blob_infos if format_for_path(info.path) == dataset_fmt]
        blob_names = [info.path for info in blob_infos]
        if not blob_names:
            return None, 0
        if dataset_fmt not in SCAN_READERS:
            # Refused here, by name: reaching the Parquet schema read below would report an
            # unreadable file instead of an unsupported format (as the physical planner says).
            raise UnsupportedSyntaxError(
                f"Dataset {self.dataset} is {dataset_fmt}, which has no scan reader. "
                f"Supported formats: {', '.join(sorted(SCAN_READERS))}."
            )

        if dataset_fmt == SKENE:
            # Skene's footer IS the schema — exact DrakenType + LogicalType per
            # column, no inference and no translation loss. Read from the first
            # file; every file is validated against it at read time
            # (SkeneReadNode's per-file name/type checks).
            return self._read_skene_schema(blob_names[0]), 0

        if dataset_fmt == AVRO:
            # An Avro file states its schema in its header, even with no records. The
            # relation is the FIRST file's (the listing is sorted), as READ_AVRO's
            # is; every file is read with that schema as its reader schema, so a file
            # whose schema evolved resolves onto it and one that cannot fails the
            # query naming it.
            return self._read_avro_schema(blob_names[0]), 0

        if dataset_fmt == ORC:
            # An ORC file states its schema in its footer, even with no rows. The
            # relation is the FIRST file's (the listing is sorted); every file is read
            # as it, by name.
            return self._read_orc_schema(blob_names[0]), 0

        if dataset_fmt == VORTEX:
            # A Vortex file states its schema in its tail, even with no rows. The relation is
            # the FIRST file's (the listing is sorted); every file is checked against it, by
            # name and type, when the scan is compiled.
            return self._read_vortex_schema(blob_names[0]), 0

        if dataset_fmt == JSONL:
            # JSONL carries no footer: the schema is inferred from the FIRST
            # file (architect decision 2026-08-07 — catalog-declared schema when
            # one exists, first-file inference as the fallback; filesystem
            # datasets have no declared schema, so this is the fallback path).
            # Every other file is validated against it at read time by
            # JsonlReadNode's per-file/per-chunk fail-loud checks. Record-less
            # blobs are skipped when choosing that first file — they have no
            # schema to give; see _infer_jsonl_schema.
            return self._infer_jsonl_schema(blob_names), 0

        # The schema is the FIRST file's (the listing is sorted).
        first = blob_infos[0]
        try:
            schema = self.read_blob(blob_name=first.path, just_schema=True, info=first)
        except Exception as err:
            raise DataError(f"Unable to read file {first.path}: {type(err).__name__}") from err
        blob_count = len(blob_names)
        if schema.row_count_metric and blob_count > 1:
            schema.row_count_estimate = schema.row_count_metric * blob_count
            schema.row_count_metric = None
            return schema, schema.row_count_estimate
        return schema, 0

    def get_dataset_schema(self) -> RelationDescriptor:
        """
        Retrieve the schema of the dataset.

        Returns:
            The schema of the dataset.
        """
        if self.schema:
            return self.schema

        for schema in self.read_dataset(just_schema=True):
            self.schema = schema
            break

        if self.schema is None:
            self._raise_no_schema()

        return self.schema

    def _raise_no_schema(self):
        if os.path.isdir(self.dataset):
            raise EmptyDatasetError(dataset=self.relation_name)
        raise DatasetNotFoundError(dataset=self.relation_name, connector=self.__type__)

    def _dataset_schema_for(self, blob_infos: list, signature: tuple) -> RelationDescriptor:
        """`get_dataset_schema` for a listing the caller already made (manifest
        excluded), served from `_SCHEMA_CACHE` when `signature` matches."""
        if self.schema:
            return self.schema
        cached = _SCHEMA_CACHE.get(self.dataset)
        if cached is not None and cached[0] == signature:
            _SCHEMA_CACHE.pop(self.dataset, None)
            _SCHEMA_CACHE[self.dataset] = cached
            self.schema = cached[1].copy()
            if cached[2]:
                self.telemetry.estimated_row_count += cached[2]
            return self.schema

        schema, estimated_rows = self._schema_from_listing(blob_infos)
        if schema is None:
            self._raise_no_schema()
        if estimated_rows:
            self.telemetry.estimated_row_count += estimated_rows
        if self.dataset not in _SCHEMA_CACHE and len(_SCHEMA_CACHE) >= _SCHEMA_CACHE_MAX:
            _SCHEMA_CACHE.pop(next(iter(_SCHEMA_CACHE)), None)
        _SCHEMA_CACHE[self.dataset] = (signature, schema.copy(), estimated_rows)
        self.schema = schema
        return schema

    def get_dataset_metadata(self) -> Tuple[RelationDescriptor, "Manifest"]:
        """
        Get dataset schema and build manifest from file metadata.

        Returns both schema and manifest to enable statistics-based optimizations.
        Manifest contains file-level statistics (record counts, bounds, etc.)
        extracted from file metadata without reading data.

        Returns:
            Tuple of (RelationDescriptor, Manifest)
        """
        from opteryx.models.manifest import Manifest
        from opteryx.models.manifest_io import DATASET_MANIFEST_NAME
        from opteryx.models.manifest_io import is_dataset_manifest

        # ONE listing serves everything below: the data files, the dataset
        # manifest's own entry, every size and mtime in the signature, and the
        # schema read. Nothing re-lists and nothing re-stats.
        # Format is discovered from the listing (datasets are single-format —
        # dataset_format raises on a mixed listing rather than dropping files);
        # an empty listing is an empty relation and defaults to PARQUET.
        manifest_path = os.path.join(self.dataset, DATASET_MANIFEST_NAME)
        listing = self._list_blob_infos(self.dataset)
        # One pass: each path's manifest test and suffix format, once — this runs on
        # every query that binds the dataset (MEASURED 2026-10-25: two format
        # passes and four list walks were ~50 us of a 100-file bind).
        blob_infos = []
        blob_formats = []
        manifest_infos = []
        for info in listing:
            if is_dataset_manifest(info.path):
                if info.path == manifest_path:
                    manifest_infos.append(info)
                continue
            blob_infos.append(info)
            blob_formats.append(format_for_path(info.path))
        dataset_fmt = single_format(blob_formats, self.dataset) or PARQUET
        data_infos = [info for info, fmt in zip(blob_infos, blob_formats) if fmt == dataset_fmt]
        data_names = [info.path for info in data_infos]
        # Bind-time capability gating (the optimizer runs after this): pushdown
        # a reader cannot honor must be DECLINED here, because a pushed limit or
        # predicate is REMOVED from the plan — accepting one the reader ignores
        # silently returns wrong answers. JsonlReadNode honors predicates
        # (rugo tuples, gated by can_push below) but not limits.
        self.dataset_file_format = dataset_fmt
        self.supports_limit_pushdown = dataset_fmt == PARQUET
        # Only ParquetReadNode reads the top-N stamp; skene/jsonl/csv ignore it.
        self.supports_topn_pushdown = dataset_fmt == PARQUET
        self.supports_row_group_key_bounds = dataset_fmt in (PARQUET, SKENE, VORTEX)
        if dataset_fmt == SKENE:
            # Per-instance, alongside the limit gate above and for the same reason:
            # one class fronts readers with genuinely different capabilities, and
            # PredicatePushable.can_push reads self.PUSHABLE_TYPES. skene's
            # reader-side filter runs the full c-native predicate VM, so DECIMAL is
            # admissible for it where it is not for the parquet reader's own gate —
            # see SKENE_PUSHABLE_TYPES.
            self.PUSHABLE_TYPES = self.SKENE_PUSHABLE_TYPES
            # Same reason, same per-instance placement: skene's reader-side filter
            # runs the engine's own predicate VM, so a scalar FUNCTION inside the
            # predicate is no harder for it than for a Filter node. The parquet
            # reader's own gate is left alone — see can_push.
            self.PUSHABLE_SCALAR_FUNCTIONS = True
        # The manifest's entry is in the signature alongside the data: ANALYZE
        # rewrites only the manifest, so a data-only signature would serve stale
        # sketches from cache forever.
        infos = data_infos + manifest_infos
        sizes = {i.path: i.size for i in infos}

        # File-set signature: any add/remove/resize/rewrite changes it, so a
        # cache hit provably describes the current dataset (no stale reads).
        signature = tuple(
            (i.path, i.size, i.mtime) for i in sorted(infos, key=lambda x: x.path)
        )
        schema = self._dataset_schema_for(blob_infos, signature)

        cached = _MANIFEST_CACHE.get(self.dataset)
        if cached is not None and cached[0] == signature:
            # Refresh LRU position (dicts preserve insertion order; eviction
            # below pops the oldest entry, so a re-insert on hit makes this a
            # true LRU rather than FIFO). A built NativeManifest is immutable -
            # every narrowing returns a new one - so the cached one is shared.
            _MANIFEST_CACHE.pop(self.dataset, None)
            _MANIFEST_CACHE[self.dataset] = cached
            return schema, Manifest(cached[1], schema)

        native = self._native_manifest(
            schema, dataset_fmt, data_names, sizes, manifest_path
        )
        if self.dataset not in _MANIFEST_CACHE and len(_MANIFEST_CACHE) >= _MANIFEST_CACHE_MAX:
            # FIFO evict the oldest entry to bound memory.
            _MANIFEST_CACHE.pop(next(iter(_MANIFEST_CACHE)), None)
        _MANIFEST_CACHE[self.dataset] = (signature, native)
        return schema, Manifest(native, schema)

    def _native_manifest(self, schema, dataset_fmt, data_names, sizes, manifest_path):
        """The dataset's files as a NativeManifest: each file described from its
        own footer (parquet's, natively; skene's, aggregated natively from its
        row groups), plus what the dataset's ANALYZE manifest adds when it
        describes exactly this file set. See get_dataset_metadata for why each
        source wins where it does."""
        from opteryx.compiled.planner.native_manifest import NativeManifestBuilder

        # An untyped column (a Vortex one the decoder does not decode) has no statistics: the
        # manifest, which finds a column by name, holds none for it.
        typed = [column for column in schema.columns if column.column_type is not None]
        names = tuple(column.name for column in typed)
        physical = tuple(column.column_type.physical for column in typed)
        analyzed = self._read_native_dataset_manifest(manifest_path, data_names, names, physical)
        # The sketch vectors' rows are positional to the manifest's rows, so an
        # analyzed dataset's files keep the manifest's order.
        ordered = data_names if analyzed is None else analyzed.file_paths()

        footers = []
        leaves = {}
        if dataset_fmt == PARQUET:
            from opteryx.connectors.parquet_io.pool_reader import fetch_column_stats_many

            try:
                # strict: the returned list is parallel to `ordered` by contract
                footers = list(
                    zip(ordered, fetch_column_stats_many(self.filesystem, ordered, sizes), strict=True)
                )
            except (OSError, ValueError, RuntimeError):
                # The C++ footer batch is all-or-nothing: one unreadable file
                # costs the whole set, and every file's counts stay UNKNOWN.
                footers = []
            # After the schema's columns, one per typed VARIANT leaf a footer states
            # statistics for, named by its Parquet column path (a pushed path takes
            # its statistics from its leaf: ParquetVariantExtractionStrategy).
            # shortcut: none for an ANALYZEd dataset (carry_analyzed needs the ANALYZE
            # manifest's own columns), upgrade when ANALYZE describes paths.
            if analyzed is None:
                for _, (_, _, column_stats) in footers:
                    leaves.update(column_stats.variant_leaves())

        builder = NativeManifestBuilder(
            names + tuple(leaves), physical + tuple(leaves.values()), analyzed is not None, True
        )
        rows = {}
        for path in ordered:
            rows[path] = builder.add_file(path, dataset_fmt, -1, sizes.get(path, 0))

        # Files whose own statistics wrote bounds / null counts: ANALYZE's do not replace them.
        file_bounded = False
        file_nulls = set()
        if dataset_fmt == SKENE:
            from opteryx.operators._operators import read_skene_footers

            # Native: each file's tail and footer only, and the opened readers stay
            # in the engine's reader cache for the scan. Local files only, as the
            # scan is.
            remote = [path for path in ordered if "://" in path]
            if remote:
                raise DataError(
                    f"The skene file {md_code(remote[0])} is not on local storage; "
                    "skene datasets are read from local storage only."
                )
            try:
                applied = read_skene_footers(
                    builder.borrowed_address(),
                    builder.physical,
                    [rows[path] for path in ordered],
                    list(ordered),
                )
            except ValueError as err:
                raise DataError(f"A skene file could not be read. {md_cause(err)}") from err
            for path, (any_bounds, any_nulls) in zip(ordered, applied, strict=True):
                file_bounded = file_bounded or any_bounds
                if any_nulls:
                    file_nulls.add(path)
            if file_bounded:
                builder.set_bounds_are_ordinal(True)
        elif dataset_fmt == VORTEX:
            file_bounded, file_nulls = self._vortex_file_stats(builder, names, rows, ordered, sizes)
        elif dataset_fmt == PARQUET:
            for path, (record_count, row_group_count, column_stats) in footers:
                builder.set_file_counts(rows[path], record_count, row_group_count)
                builder.set_footer(rows[path], column_stats)

        if analyzed is not None:
            for analyzed_row, path in enumerate(analyzed.file_paths()):
                builder.carry_analyzed(
                    rows[path],
                    analyzed,
                    analyzed_row,
                    bounds=not file_bounded,
                    null_counts=path not in file_nulls,
                )
        return builder.build({} if analyzed is None else analyzed.sketches)

    def _vortex_file_stats(self, builder, names, rows, ordered, sizes):
        """Each Vortex file's row count, and the min, max and null count of each column whose
        zone tables rugo reads (integers, dates, timestamps; docs/VORTEX_FORMAT_PROPOSAL.md
        §9.13), into the manifest as the file's own statistics. Bounds are stored integers
        (days, timestamp ticks), as Parquet's footers give them. (any bounds written, the paths
        whose null counts were written). Each file is read in ranges: its tail, and the zone tables
        of any column the tail's statistics do not cover (§9.17 R6)."""
        from rugo.rugo_native import read_vortex_file_stats
        from rugo.rugo_native import vortex_stats_segments

        from opteryx.connectors.vortex_io import read_segments
        from opteryx.connectors.vortex_io import read_tail

        position = {name: k for k, name in enumerate(names)}
        bounded, nulls = False, set()
        for path in ordered:
            size = sizes.get(path, 0)
            try:
                tail = read_tail(self.filesystem, path, size)
                segments = read_segments(self.filesystem, path, vortex_stats_segments(tail, size))
                stats = read_vortex_file_stats(tail, size, segments)
            except RuntimeError as err:
                raise DataError(f"The Vortex file {md_code(path)} could not be read. {md_cause(err)}") from err
            row = rows[path]
            builder.set_file_counts(row, stats["row_count"], None)
            for name, (low, high, null_count) in stats["columns"].items():
                k = position.get(name)
                if k is None:
                    continue
                if low is not None:
                    builder.set_int_bound(row, k, True, low)
                    builder.set_int_bound(row, k, False, high)
                    bounded = True
                if null_count is not None:
                    builder.set_counts(row, k, null_count=null_count)
                    nulls.add(path)
        return bounded, nulls

    def _read_native_dataset_manifest(self, manifest_path, data_names, names, physical):
        """ANALYZE's per-dataset manifest decoded natively over the schema, or
        None when there is none or it does not describe exactly `data_names`:
        a drifted manifest holds an incomplete picture, and an EXACT sketch
        count served from a partial file set would be a wrong answer."""
        from opteryx.compiled.planner.native_manifest import decode_manifest_parquet

        # No manifest is the norm (a dataset nobody has ANALYZE'd) — an explicit
        # check, not an exception, so a genuine read failure below stays visible.
        if not os.path.isfile(manifest_path):
            return None
        try:
            stream = self.filesystem.open_input_stream(manifest_path)
            payload = bytes(stream.memoryview)
            stream.close()
            analyzed = decode_manifest_parquet(payload, names, physical, {}, True, True)
        except (OSError, ValueError, RuntimeError):
            return None
        if set(analyzed.file_paths()) != set(data_names):
            return None
        return analyzed

class FileSystemConnector(BaseConnector):
    """
    Gateway connector for filesystem-based datasets.

    Long-lived connector cached by storage configuration. Creates transient
    FileSystemTable instances for each dataset query.

    Works with:
    - OpteryxLocalFileSystem (local storage)
    - OpteryxGcsFileSystem (Google Cloud Storage)
    - Any other Opteryx filesystem-compatible backend

    Note: Filesystems only support tables, not views.
    """

    __mode__ = "Blob"

    # Declare capabilities of FileSystemTable readers
    supports_predicate_pushdown = True
    supports_limit_pushdown = True
    supports_topn_pushdown = True

    # Filesystem paths are case-sensitive on Linux/POSIX; the binder's generic
    # case-folding (`node.relation.lower()`) would otherwise silently point
    # FileSystemTable at the wrong (usually nonexistent) path whenever the
    # FROM-clause path contains uppercase characters. Unlike MabelConnector's
    # opt-in `preserve_sql_case`, this is unconditional — there's no dataset
    # naming convention here to case-fold against.
    requires_original_case = True

    def __init__(self, filesystem, storage_type="FILESYSTEM", **kwargs):
        """
        Initialize the filesystem gateway connector.

        Args:
            filesystem: A filesystem instance (e.g., OpteryxLocalFileSystem)
            storage_type: Type identifier for telemetry (LOCAL, GCS, S3, etc.)
            **kwargs: Additional configuration parameters (ignored for gateway)
        """
        self.filesystem = filesystem
        self.storage_type = storage_type
        self.__type__ = storage_type

    def locate_object(self, name: str) -> Tuple[Optional[TableType], any]:
        """
        Determine if a name refers to a table (always tables for filesystems).

        Args:
            name: Dataset name

        Returns:
            (TableType.Table, None) - filesystems only support tables
        """
        return (TableType.Table, None)

    def table_engine(self, name: str, **kwargs):
        """
        Create a transient table reader for the specified dataset.

        Args:
            name: Dataset name/path
            **kwargs: Additional parameters (telemetry, etc.)

        Returns:
            FileSystemTable instance configured to read the dataset
        """
        # Extract telemetry from kwargs, default to None if not provided
        telemetry = kwargs.pop("telemetry", None)

        return FileSystemTable(
            dataset=name,
            filesystem=self.filesystem,
            storage_type=self.storage_type,
            telemetry=telemetry,
            **kwargs,
        )
