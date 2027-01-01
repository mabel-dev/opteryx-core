# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Local file-based storage connector implementing Writable interface.
"""

import contextlib
import fcntl
import json
import logging
import os
import time
import re
import shutil
from datetime import datetime, timezone
from typing import Dict, List, Optional, Tuple

import opteryx
from opteryx.connectors import TableType
from opteryx.connectors.base.base_connector import BaseConnector, BaseTable
from opteryx.connectors.capabilities import Eidetic
from opteryx.connectors.capabilities import Writable
from opteryx.connectors.capabilities.eidetic import PropertyGraphDefinition
from opteryx.connectors.capabilities.eidetic import ViewDefinition
from opteryx.exceptions import ColumnNotFoundError, ConcurrentModificationError, DatasetNotFoundError
from opteryx.exceptions import ExecutionError
from opteryx.models.dataset_descriptor import DatasetDescriptor
from opteryx.models.manifest import Manifest
from opteryx.types.schema import TEXT_INDEX_PURPOSE
from opteryx.types.schema import ColumnDescriptor
from opteryx.types.schema import RelationDescriptor
from opteryx.types.schema import VECTOR_INDEX_PURPOSE
from opteryx.types.schema import is_vector_index

logger = logging.getLogger(__name__)
from opteryx.utils import suggest_alternative, unique_id


def _now_utc_iso() -> str:
    """Get current UTC time as ISO 8601 string (microsecond precision)."""
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _view_schema_from_stored(stored) -> Optional[RelationDescriptor]:
    """Rebuild a stored view schema, or None for a view recorded without one.

    A view written before schemas were kept has no `schema` key at all, which is
    not the same as a view with no columns - the first is unknown, the second
    cannot happen (a definition that produced nothing would not have bound).
    """
    if stored is None:
        return None
    return RelationDescriptor.from_dict(stored)


def _ts_for_filename(iso: str) -> str:
    """Convert ISO 8601 timestamp to filename-safe format.

    Replaces : and . with - for use in filenames.
    """
    return iso.replace(":", "-").replace(".", "-")


# Capability mixins come BEFORE BaseConnector: BaseConnector defines the capability flags
# as False defaults, so a mixin listed after it is shadowed by MRO and its capability is
# silently OFF. That is what disabled views on this connector — CREATE VIEW wrote a
# view.json that could never be read back. See tests/unit/connectors/test_capability_flags.py.
# The floor between two firings of one trigger, in seconds, for a trigger
# registered without one. Mirrors `opteryx_catalog.DEFAULT_MINIMUM_INTERVAL_SECONDS`
# so a sidecar and a catalog record read the same for the same statement; the
# local store records it and does not fire, so nothing here enforces it.
DEFAULT_MINIMUM_INTERVAL_SECONDS = 120


def _schema_layout(schema: RelationDescriptor):
    """A relation's column names and physical types, in position order - the
    key every manifest statistic is stored under."""
    return (
        tuple(c.name for c in schema.columns),
        tuple(c.column_type.physical for c in schema.columns),
    )


def _assemble(schema: RelationDescriptor, carried=None, carried_positions=None, relocated=None, rows=None):
    """A snapshot's complete file list as native rows over `schema`: the
    `carried` rows first (column k taking their column `carried_positions[k]`;
    `relocated` gives each one a new (path, size) when its file was rewritten),
    then the new `rows`, re-keyed by column name. A new row over a column the
    relation does not have is refused - it would be statistics for nothing."""
    from opteryx.compiled.planner.native_manifest import NativeManifestBuilder

    names, physical = _schema_layout(schema)
    builder = NativeManifestBuilder(names, physical, True, True)
    if carried is not None:
        for source_row in range(len(carried)):
            row = builder.add_file_from(carried, source_row, carried_positions)
            if relocated is not None:
                path, size = relocated[source_row]
                builder.relocate_file(row, path, size)
    if rows is not None and len(rows):
        strangers = [name for name in rows.columns if name not in names]
        if strangers:
            raise ValueError(
                f"data files carry columns {strangers} that {schema.name} does not have"
            )
        index = {name: position for position, name in enumerate(rows.columns)}
        positions = [index.get(name) for name in names]
        for source_row in range(len(rows)):
            builder.add_file_from(rows, source_row, positions)
    return builder.build({})


def _read_snapshot(relation_dir: str, snapshot_name: Optional[str]) -> dict:
    """Read the snapshot commit-log pointer.

    Args:
        relation_dir: Path to relation directory
        snapshot_name: Filename of snapshot (e.g., "snapshot-2026-05-06T12-34-56-123456Z.json")

    Returns:
        Small dict: format_version, created_at, parent_snapshot, manifest_file
        (the sibling Parquet manifest's name; None entries have no manifest).

    Raises:
        FileNotFoundError: If snapshot doesn't exist
    """
    if snapshot_name is None:
        return {"manifest_file": None}
    snapshot_path = os.path.join(relation_dir, snapshot_name)
    with open(snapshot_path, "r") as f:
        return json.load(f)

def _read_current_rows(relation_dir: str, descriptor: DatasetDescriptor):
    """The dataset's current files as native rows over its schema (its
    snapshot's manifest, decoded natively), or None when the snapshot has
    no manifest. A manifest written before this store recorded ordinal
    bounds reads in the decoded dialect it was written in."""
    from opteryx.compiled.planner.native_manifest import decode_manifest_parquet

    snapshot = _read_snapshot(relation_dir, descriptor.current_snapshot)
    manifest_file = snapshot.get("manifest_file")
    if not manifest_file:
        return None
    with open(os.path.join(relation_dir, manifest_file), "rb") as f:
        manifest_bytes = f.read()
    names, physical = _schema_layout(descriptor.schema)
    return decode_manifest_parquet(
        manifest_bytes, names, physical, {}, snapshot.get("bounds_are_ordinal", False), True
    )


# Per-relation advisory locks, both in the relation's directory. A flock belongs to
# the open file description, so it conflicts with every other description of the
# file - another process's, and another connector's in this one - and the kernel
# drops it when the descriptor closes or the process dies: a crash cannot leave
# either stale. POSIX only; unreliable on network filesystems.
#
#   .commit.lock      held by every commit and by the vacuum, so a vacuum can never
#                     interleave with a commit's check-then-publish. The vacuum
#                     reads the live set AFTER taking it.
#   .compaction.lock  held for a whole OPTIMIZE pass, so two passes cannot run on
#                     one relation. Non-blocking: the second is refused.
COMMIT_LOCK = ".commit.lock"
COMPACTION_LOCK = ".compaction.lock"


def _flock(path: str, blocking: bool) -> int:
    """Take an exclusive flock on `path` (created if absent) and return the
    descriptor that holds it. Closing the descriptor releases the lock.
    A non-blocking claim on a held lock raises BlockingIOError."""
    fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX if blocking else fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BaseException:
        os.close(fd)
        raise
    return fd


@contextlib.contextmanager
def _commit_lock(relation_dir: str):
    fd = _flock(os.path.join(relation_dir, COMMIT_LOCK), blocking=True)
    try:
        yield
    finally:
        os.close(fd)


class _CompactionLease:
    """The handle `claim_compaction_lease` returns: an OPTIMIZE pass's hold on
    its relation. A flock does not expire, so `renew` has nothing to extend and
    the first `release` always reports the claim was still held. A second
    `release` holds nothing, closes nothing and reports False: closing the
    descriptor number again could close a file someone else has since opened."""

    def __init__(self, relation_dir: str, relation_name: str, holder: str):
        try:
            self._fd = _flock(os.path.join(relation_dir, COMPACTION_LOCK), blocking=False)
        except BlockingIOError as exc:
            raise ExecutionError(
                f"{relation_name} is already being compacted; {holder} was refused"
            ) from exc

    def renew(self) -> None:
        return None

    def release(self) -> bool:
        if self._fd < 0:
            return False
        fd, self._fd = self._fd, -1
        os.close(fd)
        return True


def _vacuum_kind(name: str) -> Optional[str]:
    """Which kind of store-owned file `name` is, or None for anything the vacuum
    must never touch (dataset.json, the locks, every record that is not a data
    file, manifest, snapshot pointer or the temporary of one)."""
    if name.endswith(".tmp"):
        if name.startswith(("data-", "manifest-", "snapshot-")) or name == "dataset.json.tmp":
            return "tmp"
        return None
    if name.startswith("data-") and name.endswith(".parquet"):
        return "data"
    if name.startswith("manifest-") and name.endswith(".parquet"):
        return "manifests"
    if name.startswith("snapshot-") and name.endswith(".json"):
        return "snapshots"
    return None


class LocalStoreConnector(Eidetic, Writable, BaseConnector):
    """Local file-based storage connector.

    Stores relations as JSON metadata + Parquet data files organized by relation name.
    Implements optimistic concurrency control for snapshot commits.

    Views are stored as a single JSON definition file at the same directory
    identity as a relation would use; a name is exclusively a table or a view.

    Filesystem layout:
        {store_root}/{schema}/{table}/dataset.json
        {store_root}/{schema}/{table}/snapshot-{ts}.json      (small pointer: see below)
        {store_root}/{schema}/{table}/manifest-{ts}.parquet   (the file list + stats)
        {store_root}/{schema}/{table}/data-{uuid}.parquet
        {store_root}/{schema}/{table}/.commit.lock            (see COMMIT_LOCK)
        {store_root}/{schema}/{table}/.compaction.lock        (see COMPACTION_LOCK)
        {store_root}/{schema}/{view}/view.json

    The manifest (file list + per-file stats/sketches) is a Parquet file in the
    SAME format opteryx_catalog's manifest is — see opteryx.models.manifest_io.
    One manifest format everywhere, read/written natively, no JSON-boxed file
    list. snapshot-{ts}.json is a tiny commit-log pointer only: format_version,
    created_at, parent_snapshot (unchanged OCC bookkeeping), and manifest_file
    (the sibling Parquet manifest's name).
    """

    __mode__ = "Blob"

    supports_predicate_pushdown = False
    supports_limit_pushdown = False
    # No Iceberg-style field-id lineage to preserve, unlike the catalog
    # connector - REPLACE can freely change schema here.
    supports_schema_evolution_on_replace = True
    # OPTIMIZE here compacts AND removes every file the current snapshot does not
    # reference: nothing else on this store ever deletes one (see vacuum_relation).
    def vacuums_on_optimize(self, relation_name: str) -> bool:
        return True

    def __init__(self, store_root: Optional[str] = None, **kwargs):
        """Initialize LocalStoreConnector.

        Args:
            store_root: Root directory for storage. Defaults to config.LOCAL_STORE_ROOT.
            **kwargs: Additional configuration parameters (telemetry, prefix, etc.)
                accepted from connector_factory and ignored. Matches the pattern
                used by FileSystemConnector — BaseConnector has no __init__.
        """
        self.store_root = store_root or opteryx.config.LOCAL_STORE_ROOT
        # For Stage 1, we don't implement read path
        self._pre_commit_recheck_hook = None

    def _validate_relation_name(self, relation_name: str) -> None:
        """Validate relation name format.

        Rejects empty parts, slashes, backslashes, or non-identifier characters.

        Args:
            relation_name: Relation name to validate

        Raises:
            ValueError: If relation name is invalid
        """
        if not relation_name:
            raise ValueError("invalid relation name: empty string")

        parts = relation_name.split(".")
        for part in parts:
            if not part:
                raise ValueError(f"invalid relation name: {relation_name}")
            if not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", part):
                raise ValueError(f"invalid relation name: {relation_name}")

    def _relation_dir(self, relation_name: str) -> str:
        """Compute directory path for a relation.

        Args:
            relation_name: Fully-qualified relation name (e.g., "a.b.c.events")

        Returns:
            Absolute or relative path to relation directory
        """
        parts = relation_name.split(".")
        return os.path.join(self.store_root, *parts)

    def _read_dataset_json(self, relation_dir: str) -> Optional[DatasetDescriptor]:
        """Read dataset.json from relation directory.

        Args:
            relation_dir: Path to relation directory

        Returns:
            DatasetDescriptor if dataset.json exists, None otherwise
        """
        dataset_path = os.path.join(relation_dir, "dataset.json")
        if not os.path.isfile(dataset_path):
            return None
        with open(dataset_path, "r") as f:
            data = json.load(f)
        return DatasetDescriptor.from_dict(data)

    def _current_file_count(self, relation_dir: str, descriptor: DatasetDescriptor) -> int:
        rows = _read_current_rows(relation_dir, descriptor)
        return 0 if rows is None else len(rows)

    def create_relation(
        self,
        relation_name: str,
        schema: RelationDescriptor,
        author: Optional[str] = None,
        location: Optional[str] = None,
    ) -> None:
        """Create a new relation.

        `author` is accepted for the Writable contract but not recorded - dataset.json
        carries no attribution field, unlike view.json's `owner`.

        Args:
            relation_name: Fully-qualified relation name
            schema: RelationDescriptor for the table
            author: session user, unused by this store
            location: unused - a relation's directory follows from its name, and
                this store's writers report no location, so it is never passed

        Raises:
            ValueError: If relation already exists or name is invalid
        """
        self._validate_relation_name(relation_name)
        relation_dir = self._relation_dir(relation_name)

        if os.path.isfile(os.path.join(relation_dir, "dataset.json")):
            raise ValueError(f"relation already exists: {relation_name}")
        self.assert_name_free(relation_name, "table")

        os.makedirs(relation_dir, exist_ok=True)

        descriptor = DatasetDescriptor(
            format_version=1,
            relation_name=relation_name,
            schema=schema,
            current_snapshot=None,
            created_at=_now_utc_iso(),
        )

        dataset_path = os.path.join(relation_dir, "dataset.json")
        tmp_path = dataset_path + ".tmp"
        with open(tmp_path, "w") as f:
            json.dump(descriptor.to_dict(), f)
        os.replace(tmp_path, dataset_path)

    def create_relation_with_rows(
        self,
        relation_name: str,
        schema: RelationDescriptor,
        rows,
        author: Optional[str] = None,
        location: Optional[str] = None,
        commit_message: Optional[str] = None,
        read_sources: Optional[list] = None,
        produced_by: Optional[str] = None,
        properties: Optional[Dict[str, str]] = None,
    ) -> None:
        """Create a relation holding `rows` as its first snapshot, atomically:
        dataset.json is written last, so a failure before it leaves no relation.

        `author`, `location`, `commit_message`, `read_sources` and `produced_by`
        are accepted for the Writable contract and unused here, for the reasons
        `create_relation` and `insert` give.
        """
        self._validate_relation_name(relation_name)
        relation_dir = self._relation_dir(relation_name)
        if os.path.isfile(os.path.join(relation_dir, "dataset.json")):
            raise ValueError(f"relation already exists: {relation_name}")
        self.assert_name_free(relation_name, "table")
        os.makedirs(relation_dir, exist_ok=True)
        descriptor = DatasetDescriptor(
            format_version=1,
            relation_name=relation_name,
            schema=schema,
            current_snapshot=None,
            created_at=_now_utc_iso(),
        )
        with _commit_lock(relation_dir):
            self._commit_locked(
                relation_name, _assemble(schema, rows=rows), schema=schema, creating=descriptor,
                properties=properties,
            )

    def drop_relation(
        self, relation_name: str, if_exists: bool = False, author: Optional[str] = None
    ) -> None:
        """Drop a relation.

        Args:
            relation_name: Fully-qualified relation name
            if_exists: If True, don't raise error if relation doesn't exist
            author: session user, unused by this store (see create_relation)

        Raises:
            ValueError: If relation doesn't exist and if_exists is False
        """
        self._validate_relation_name(relation_name)
        relation_dir = self._relation_dir(relation_name)

        if not os.path.isfile(os.path.join(relation_dir, "dataset.json")):
            if if_exists:
                return
            raise DatasetNotFoundError(
                dataset=relation_name, connector=self.__class__.__name__
            )

        shutil.rmtree(relation_dir)

    def truncate_relation(self, relation_name: str, author: Optional[str] = None) -> None:
        """Truncate a relation (remove all rows).

        Args:
            relation_name: Fully-qualified relation name
            author: session user, unused by this store (see create_relation)

        Raises:
            ValueError: If relation doesn't exist
        """
        self._validate_relation_name(relation_name)
        relation_dir = self._relation_dir(relation_name)

        if not os.path.isfile(os.path.join(relation_dir, "dataset.json")):
            raise DatasetNotFoundError(
                dataset=relation_name, connector=self.__class__.__name__
            )

        self._commit(relation_name, _assemble(self._read_dataset_json(relation_dir).schema))

    def relation_exists(self, relation_name: str) -> bool:
        """Check if a relation exists.

        Args:
            relation_name: Fully-qualified relation name

        Returns:
            True if relation exists, False otherwise
        """
        relation_dir = self._relation_dir(relation_name)
        return os.path.isfile(os.path.join(relation_dir, "dataset.json"))

    def _view_path(self, view_name: str) -> str:
        """Compute path to a view's definition file.

        Args:
            view_name: Fully-qualified view name (e.g., "a.b.c.my_view")

        Returns:
            Absolute or relative path to the view's view.json
        """
        return os.path.join(self._relation_dir(view_name), "view.json")

    def view_exists(self, view_name: str) -> bool:
        """Check if a view exists.

        Args:
            view_name: Fully-qualified view name

        Returns:
            True if the view exists, False otherwise
        """
        return os.path.isfile(self._view_path(view_name))

    def locate_object(self, name: str):
        """Determine if a name refers to a table or view managed by this connector."""
        if self.relation_exists(name):
            return (TableType.Table, None)
        if self.view_exists(name):
            return (TableType.View, None)
        if os.path.isfile(self._property_graph_path(name)):
            return (TableType.PropertyGraph, None)
        return (None, None)

    # Materialized view operations. The registration record (defining SQL,
    # source tables) is a sidecar file next to dataset.json - the backing
    # table is an ordinary relation in every other respect. This store has no
    # trigger machinery, so registration records the sources verbatim and
    # nothing ever fires; it exists so the MV statement surface is fully
    # exercisable without a remote catalog.
    def _mv_path(self, relation_name: str) -> str:
        return os.path.join(self._relation_dir(relation_name), "materialized_view.json")

    def is_materialized_view(self, relation_name: str) -> bool:
        return os.path.isfile(self._mv_path(relation_name))

    # `workspace.collection.<object>` is ONE namespace: a name identifies a
    # table, a view, a task or a property graph, never two of them. All the
    # sentinels sit in the same directory, so this is the list every creator checks.
    _NAME_SENTINELS = (
        ("dataset.json", "table"),
        ("view.json", "view"),
        ("task.json", "task"),
        ("property_graph.json", "property graph"),
    )

    def name_holder(self, relation_name: str) -> Optional[str]:
        """Which kind of object holds this name, or None if it is free."""
        relation_dir = self._relation_dir(relation_name)
        for sentinel, kind in self._NAME_SENTINELS:
            if os.path.isfile(os.path.join(relation_dir, sentinel)):
                return kind
        return None

    def assert_name_free(self, relation_name: str, kind: str) -> None:
        """Refuse the name if another KIND already holds it.

        The same-kind case is the creator's own business, which knows whether it
        is a replace; this answers only "is this name someone else's".
        """
        holder = self.name_holder(relation_name)
        if holder is not None and holder != kind:
            raise ValueError(
                f"{relation_name} already exists as a {holder}. Tables, views, tasks and "
                "property graphs share one namespace, so a name identifies exactly one of them."
            )

    def _task_path(self, relation_name: str) -> str:
        return os.path.join(self._relation_dir(relation_name), "task.json")

    def is_task(self, relation_name: str) -> bool:
        return os.path.isfile(self._task_path(relation_name))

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
        # `relation_name` is the HOLDER. For a commit trigger that is the dataset
        # whose commits fire it; for a schedule or signal trigger it is the task
        # itself, and the sidecar lands in the task's directory - the same
        # `triggers.json` shape, next to task.json instead of dataset.json. A
        # table, a view and a task share one directory per name, so nothing
        # here needs to know which kind of holder it was handed.
        triggers = self.list_triggers(relation_name)
        existing = next((t for t in triggers if t.get("name") == trigger_name), None)
        if event_kind != "commit":
            # THE ONE-TRIGGER RULE, as the catalog states it: a task has at most
            # one trigger, because its window is one sequence. A second trigger
            # under a task is refused whatever its name; the same name is a
            # repoint, judged below as a commit trigger's would be.
            held = next((t for t in triggers if t.get("name") != trigger_name), None)
            if held is not None:
                raise ValueError(
                    f"task {relation_name} is already fired by {held.get('name')} ON "
                    f"{relation_name}; a task has one trigger - its window is one "
                    "sequence."
                )
        if existing is not None:
            claimed = existing.get("target-task") or existing.get("target-view")
            if not or_replace and claimed != task_name:
                # Same guard the catalog applies: a blind overwrite would leave
                # the first target with no trigger and nothing to report it.
                raise ValueError(
                    f"trigger {trigger_name} on {relation_name} already runs {claimed}; "
                    f"refusing to repoint it at {task_name}"
                )
            triggers = [t for t in triggers if t.get("name") != trigger_name]
        triggers.append(
            {
                "name": trigger_name,
                "kind": "task",
                "target-task": task_name,
                "created-by": author,
                "created-at-ms": int(time.time() * 1000),
                # The identity an UNATTENDED run carries. Pinned to the author on
                # creation; moved only by ALTER TRIGGER ... OWNER TO.
                "runs-as": (existing or {}).get("runs-as") or author,
                "suspended-at-ms": (existing or {}).get("suspended-at-ms"),
                # The firing floor, with the catalog's default for a NEW trigger
                # and kept across re-registration, as the catalog keeps it.
                "minimum-interval-seconds": (existing or {}).get(
                    "minimum-interval-seconds", DEFAULT_MINIMUM_INTERVAL_SECONDS
                ),
                # The event. `kind` above keeps meaning what the trigger RUNS;
                # this is the separate axis of what fires it. A schedule is read
                # in UTC unless told otherwise, as the catalog defaults it.
                "event-kind": event_kind,
                "schedule": schedule if event_kind == "schedule" else None,
                "time-zone": (time_zone or "UTC") if event_kind == "schedule" else None,
                "window-source": window_source if event_kind != "commit" else None,
                # This store has no clock and nothing ever fires from it, so
                # the next occurrence is not computed - the catalog owns that.
                "next-due-at-ms": None,
            }
        )
        self._write_triggers(relation_name, triggers)

    def set_trigger_owner(
        self,
        relation_name: str,
        trigger_name: str,
        new_owner: str,
        author: Optional[str] = None,
    ) -> None:
        triggers = self.list_triggers(relation_name)
        target = next((t for t in triggers if t.get("name") == trigger_name), None)
        if target is None:
            raise ValueError(f"trigger not found: {trigger_name} on {relation_name}")
        target["runs-as"] = new_owner
        self._write_triggers(relation_name, triggers)

    def set_trigger_suspended(
        self,
        relation_name: str,
        trigger_name: str,
        suspended: bool,
        author: Optional[str] = None,
    ) -> None:
        triggers = self.list_triggers(relation_name)
        target = next((t for t in triggers if t.get("name") == trigger_name), None)
        if target is None:
            raise ValueError(f"trigger not found: {trigger_name} on {relation_name}")
        target["suspended-at-ms"] = int(time.time() * 1000) if suspended else None
        target["suspended-by"] = author if suspended else None
        self._write_triggers(relation_name, triggers)

    def set_trigger_minimum_interval(
        self,
        relation_name: str,
        trigger_name: str,
        seconds: int,
        author: Optional[str] = None,
    ) -> None:
        if isinstance(seconds, bool) or not isinstance(seconds, int) or seconds < 0:
            raise ValueError(f"minimum interval must be a non-negative number of seconds: {seconds!r}")
        triggers = self.list_triggers(relation_name)
        target = next((t for t in triggers if t.get("name") == trigger_name), None)
        if target is None:
            raise ValueError(f"trigger not found: {trigger_name} on {relation_name}")
        target["minimum-interval-seconds"] = seconds
        self._write_triggers(relation_name, triggers)

    def create_task(
        self,
        relation_name: str,
        statement: str,
        author: Optional[str] = None,
        or_replace: bool = False,
        writes: Optional[List[str]] = None,
        reads: Optional[List[str]] = None,
    ) -> None:
        self.assert_name_free(relation_name, "task")
        task_path = self._task_path(relation_name)
        if os.path.isfile(task_path) and not or_replace:
            raise ValueError(f"task already exists: {relation_name}")
        os.makedirs(os.path.dirname(task_path), exist_ok=True)
        existing = {}
        if os.path.isfile(task_path):
            with open(task_path) as f:
                existing = json.load(f)
        with open(task_path, "w") as f:
            # No `runs-as`: a task carries no identity. EXECUTE runs it as the
            # invoker, and an unattended run carries the TRIGGER's owner.
            #
            # `writes` is written from the incoming statement every time rather
            # than carried from `existing`: it describes THIS statement, so a
            # replacement that no longer writes must not inherit a target it no
            # longer has.
            # `reads` follows the same rule as `writes`: it describes THIS
            # statement, so it is never carried from `existing` either.
            json.dump(
                {
                    "sql": statement,
                    "author": author,
                    "writes": list(writes or []),
                    "reads": sorted(set(reads or [])),
                },
                f,
            )

    def _rewrite_task(self, relation_name: str, **fields) -> None:
        task_path = self._task_path(relation_name)
        if not os.path.isfile(task_path):
            raise ValueError(f"task not found: {relation_name}")
        with open(task_path) as f:
            record = json.load(f)
        record.update(fields)
        with open(task_path, "w") as f:
            json.dump(record, f)

    def alter_task_statement(
        self,
        relation_name: str,
        statement: str,
        author: Optional[str] = None,
        writes: Optional[List[str]] = None,
        reads: Optional[List[str]] = None,
    ) -> None:
        """ALTER TASK <name> AS <statement>: the SQL body only, via
        `_rewrite_task` - which raises if the task does not exist, since
        ALTER redefines something that exists rather than creating it.

        `author` is not written as the task's `author` field: unlike
        `create_task`, a redefinition should not read as a fresh creation.
        `writes`/`reads` follow `create_task`'s own rule - they describe THIS
        statement and are never carried from the prior one.
        """
        self._rewrite_task(
            relation_name,
            sql=statement,
            writes=list(writes or []),
            reads=sorted(set(reads or [])),
        )

    def drop_task(
        self, relation_name: str, if_exists: bool = False, author: Optional[str] = None
    ) -> None:
        task_path = self._task_path(relation_name)
        if not os.path.isfile(task_path):
            if if_exists:
                return
            raise ValueError(f"task not found: {relation_name}")
        os.remove(task_path)
        # Subscriptions go with the task: they are a property of it, and the
        # task is gone, so there is nothing left to notify about.
        listeners_path = self._listeners_path(relation_name)
        if os.path.isfile(listeners_path):
            os.remove(listeners_path)

    def task_definition(self, relation_name: str) -> str:
        task_path = self._task_path(relation_name)
        if not os.path.isfile(task_path):
            raise ValueError(f"{relation_name} is not a task")
        with open(task_path) as f:
            record = json.load(f)
        sql = record.get("sql")
        if not sql:
            raise ValueError(
                f"task {relation_name} has no statement recorded; it cannot be executed."
            )
        return sql

    def task_writes(self, relation_name: str) -> List[str]:
        """The relations the task's statement writes, as recorded at creation."""
        task_path = self._task_path(relation_name)
        if not os.path.isfile(task_path):
            raise ValueError(f"{relation_name} is not a task")
        with open(task_path) as f:
            record = json.load(f)
        return list(record.get("writes") or [])

    def _listeners_path(self, relation_name: str) -> str:
        # In the object's own directory, beside task.json or mv.json, so the
        # object's drop removes its subscriptions with it - the same containment
        # the catalog gets from a subcollection under the object's document. One
        # path for both kinds, because a task and a materialized view share the
        # one directory-per-name layout.
        return os.path.join(self._relation_dir(relation_name), "listeners.json")

    def _read_listeners(self, relation_name: str) -> dict:
        path = self._listeners_path(relation_name)
        if not os.path.isfile(path):
            return {}
        with open(path) as f:
            return json.load(f)

    def add_listener(self, relation_name: str, user: str, outcome: str) -> None:
        listeners = self._read_listeners(relation_name)
        if user in listeners:
            raise ValueError(
                f"You already listen to **{relation_name}**. A task has one "
                f"subscription per user; change it with: **UNLISTEN** "
                f"{relation_name}; **LISTEN TO** {relation_name} **FOR {outcome}**"
            )
        listeners[user] = {"outcome": outcome, "created-at-ms": int(time.time() * 1000)}
        with open(self._listeners_path(relation_name), "w") as f:
            json.dump(listeners, f)

    def drop_listener(self, relation_name: str, user: str) -> None:
        listeners = self._read_listeners(relation_name)
        if user not in listeners:
            raise ValueError(
                f"You do not listen to **{relation_name}**, so there is nothing "
                "to unlisten. **SHOW LISTENERS** lists what you do listen to."
            )
        del listeners[user]
        with open(self._listeners_path(relation_name), "w") as f:
            json.dump(listeners, f)

    def list_listeners_for_user(self, user: str) -> List[dict]:
        """Every subscription `user` holds under this store's root, of either kind.

        A walk, where the catalog uses one collection-group query: there is no
        index here to ask, and a local store is a development and test target
        rather than something serving a workspace of any size.
        """
        rows = []
        for directory, _dirs, files in os.walk(self.store_root):
            if "listeners.json" not in files:
                continue
            with open(os.path.join(directory, "listeners.json")) as f:
                listeners = json.load(f)
            record = listeners.get(user)
            if record is None:
                continue
            # The relation name is the path under the store root, so the first
            # part is the workspace and the last is the task; anything between
            # them is the collection, which is empty for `ws.<task>`.
            relative = os.path.relpath(directory, self.store_root).split(os.sep)
            rows.append(
                {
                    "workspace": relative[0],
                    "collection": ".".join(relative[1:-1]),
                    "object": relative[-1],
                    # Read back from the directory rather than stored, which the
                    # catalog does store: here the sentinel files ARE the record
                    # of what the name holds, and they are already open.
                    "kind": (
                        "task"
                        if "task.json" in files
                        else "materialized_view"
                    ),
                    "outcome": record.get("outcome"),
                    "created-at-ms": record.get("created-at-ms"),
                }
            )
        return rows

    def _read_mv_record(self, relation_name: str) -> Optional[dict]:
        mv_path = self._mv_path(relation_name)
        if not os.path.isfile(mv_path):
            return None
        with open(mv_path) as f:
            return json.load(f)

    def materialized_view_definition(self, relation_name: str) -> str:
        record = self._read_mv_record(relation_name)
        if record is None:
            raise ValueError(f"{relation_name} is not a materialized view")
        sql = record.get("sql")
        if not sql:
            raise ValueError(
                f"materialized view {relation_name} has no defining SELECT recorded; "
                "it cannot be refreshed."
            )
        return sql

    def materialized_view_sources(self, relation_name: str) -> List[str]:
        """The sidecar's recorded sources, mirroring the catalog's `source-tables`."""
        record = self._read_mv_record(relation_name)
        if record is None:
            raise ValueError(f"{relation_name} is not a materialized view")
        return list(record.get("source_tables") or [])

    def set_materialized_view_owner(
        self, relation_name: str, new_owner: str, author: str = None
    ) -> None:
        """Repoint `runs-as` on every refresh trigger of the view, mirroring the
        catalog: the view carries no identity, its refresh triggers do, and
        this is the convenience that moves all of them together."""
        record = self._read_mv_record(relation_name)
        if record is None:
            raise ValueError(f"{relation_name} is not a materialized view")
        moved = 0
        for source in record.get("source_tables") or []:
            triggers = self.list_triggers(source)
            for trigger in triggers:
                if (
                    trigger.get("kind") == "materialized_view_refresh"
                    and trigger.get("target-view") == relation_name
                ):
                    trigger["runs-as"] = new_owner
                    moved += 1
            if triggers:
                self._write_triggers(source, triggers)
        if not moved:
            raise ValueError(
                f"materialized view {relation_name} has no refresh trigger on any of its "
                "sources, so there is nothing to repoint; re-register it with "
                "CREATE OR REPLACE MATERIALIZED VIEW first"
            )

    def set_materialized_view_suspended(
        self, relation_name: str, suspended: bool, author: str = None
    ) -> None:
        """Record suspended state on the sidecar, mirroring the catalog's fields."""
        record = self._read_mv_record(relation_name)
        if record is None:
            raise ValueError(f"{relation_name} is not a materialized view")
        record["suspended-at-ms"] = int(time.time() * 1000) if suspended else None
        record["suspended-by"] = author if suspended else None
        with open(self._mv_path(relation_name), "w") as f:
            json.dump(record, f)

    def mark_materialized_view_refreshed(
        self, relation_name: str, status: str, author: str = None
    ) -> None:
        """Stamp refresh state onto the sidecar, mirroring the catalog's fields."""
        record = self._read_mv_record(relation_name)
        if record is None:
            raise ValueError(f"{relation_name} is not a materialized view")
        record["last-refreshed-at-ms"] = int(time.time() * 1000)
        record["last-refresh-status"] = status
        record["last-refresh-author"] = author
        with open(self._mv_path(relation_name), "w") as f:
            json.dump(record, f)

    # Trigger records mirror the catalog's: one refresh trigger per (source,
    # MV) pair, held in a `triggers.json` sidecar next to the SOURCE table's
    # dataset.json - the trigger hangs off the table whose commits would fire
    # it, not off the MV. A schedule or signal trigger has no such table and
    # hangs off the TASK it fires, so its sidecar sits next to task.json; the
    # path is the same function of the holder's name either way. Nothing in
    # this store ever fires them; they exist so the trigger statement surface
    # is fully exercisable without a remote catalog.
    def _triggers_path(self, relation_name: str) -> str:
        return os.path.join(self._relation_dir(relation_name), "triggers.json")

    @staticmethod
    def _mv_trigger_name(relation_name: str) -> str:
        """The auto-generated name of an MV's refresh trigger on a source -
        same convention as the catalog's, derived from the MV's name relative
        to its workspace (`refresh__<collection>__<dataset>`)."""
        relative = relation_name.split(".")[1:] or [relation_name]
        return "refresh__" + "__".join(relative)

    def list_triggers(self, relation_name: str) -> List[dict]:
        triggers_path = self._triggers_path(relation_name)
        if not os.path.isfile(triggers_path):
            return []
        with open(triggers_path) as f:
            return json.load(f)

    def _write_triggers(self, relation_name: str, triggers: List[dict]) -> None:
        triggers_path = self._triggers_path(relation_name)
        if not triggers:
            if os.path.isfile(triggers_path):
                os.remove(triggers_path)
            return
        tmp_path = triggers_path + ".tmp"
        with open(tmp_path, "w") as f:
            json.dump(triggers, f)
        os.replace(tmp_path, triggers_path)

    # --- declared relationships (ALTER TABLE ... ADD/DROP CONSTRAINT) --------
    #
    # Kept in the relation's OWN directory, beside triggers.json, mirroring the
    # catalog's relationships subcollection under the dataset document. That is
    # what makes "what relates to THIS dataset" a keyed read rather than a scan,
    # and it means a dropped relation takes its declarations with it.
    #
    # It is not a relation and cannot become one: this is a file, where a
    # dataset is a directory containing dataset.json, so no scan can resolve it.

    # JSON LINES, not a JSON document. The neighbouring triggers.json is an
    # array, but a relation carries a handful of triggers and may accumulate
    # relationships without limit; an array would mean rewriting the whole file
    # to add one row. It is also the row-oriented shape the catalog stores, so
    # the two do not diverge.
    _RELATIONSHIP_STORE_FILE = "relationships.jsonl"
    _UNIQUE_KEY_STORE_FILE = "unique_keys.jsonl"

    def _relationship_store_path(
        self, relation_parts: List[str], store: str = _RELATIONSHIP_STORE_FILE
    ) -> str:
        """Where this relation keeps the relationships, or the unique keys, declared ON it."""
        return os.path.join(self._relation_dir(".".join(relation_parts)), store)

    def _read_relationships(
        self, relation_parts: List[str], store: str = _RELATIONSHIP_STORE_FILE
    ) -> List[dict]:
        path = self._relationship_store_path(relation_parts, store)
        if not os.path.isfile(path):
            return []
        with open(path) as f:
            return [json.loads(line) for line in f if line.strip()]

    def _read_unique_keys(self, relation_parts: List[str]) -> List[dict]:
        return self._read_relationships(relation_parts, self._UNIQUE_KEY_STORE_FILE)

    def _append_relationship(
        self, relation_parts: List[str], row: dict, store: str = _RELATIONSHIP_STORE_FILE
    ) -> None:
        """Add one row without touching the ones already there."""
        path = self._relationship_store_path(relation_parts, store)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "a") as f:
            f.write(json.dumps(row) + "\n")

    def _rewrite_relationships(
        self, relation_parts: List[str], rows: List[dict], store: str = _RELATIONSHIP_STORE_FILE
    ) -> None:
        """Replace the whole store. Only a removal needs this; an add appends."""
        path = self._relationship_store_path(relation_parts, store)
        if not rows:
            if os.path.isfile(path):
                os.remove(path)
            return
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp_path = path + ".tmp"
        with open(tmp_path, "w") as f:
            for row in rows:
                f.write(json.dumps(row) + "\n")
        os.replace(tmp_path, path)

    def _require_new_constraint(self, relation_parts: List[str], constraint_name: str) -> None:
        # A constraint name is the only handle DROP CONSTRAINT has, so two of
        # them on one relation would make a drop ambiguous. Scoped to the
        # relation, not the workspace: two tables may each have an `owner_fk`.
        rows = self._read_relationships(relation_parts) + self._read_unique_keys(relation_parts)
        if any(row["constraint_name"] == constraint_name for row in rows):
            raise ValueError(
                f"constraint already exists: {constraint_name} on {'.'.join(relation_parts)}"
            )

    def declare_unique_key(
        self,
        relation_parts: List[str],
        column_name: str,
        constraint_name: str,
        author: Optional[str] = None,
    ) -> None:
        self._require_new_constraint(relation_parts, constraint_name)
        self._append_relationship(
            relation_parts,
            {
                "constraint_name": constraint_name,
                "column": column_name,
                "asserted_by": author,
                "asserted_at": datetime.now(timezone.utc).isoformat(),
            },
            self._UNIQUE_KEY_STORE_FILE,
        )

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
        self._require_new_constraint(relation_parts, constraint_name)
        self._append_relationship(
            relation_parts,
            {
                "relationship_id": unique_id(),
                "kind": "maps",
                "constraint_name": constraint_name,
                # Parts, never a dotted string - the whole reason names are
                # carried split from the parser down to here.
                "from_workspace": relation_parts[0],
                "from_relation": list(relation_parts),
                "from_column": column_name,
                "to_workspace": references_relation_parts[0],
                "to_relation": list(references_relation_parts),
                "to_column": references_column_name,
                "cardinality": cardinality,
                # Asserted by a person, never inferred, so no confidence and no
                # evidence - those belong to a proposal, which this is not.
                "origin": "asserted",
                "confidence": None,
                "evidence": None,
                "status": "active",
                "asserted_by": author,
                "asserted_at": datetime.now(timezone.utc).isoformat(),
                "verified_at": None,
            },
        )

    def drop_relationship(
        self,
        relation_parts: List[str],
        constraint_name: str,
        if_exists: bool = False,
        author: Optional[str] = None,
    ) -> bool:
        for store in (self._RELATIONSHIP_STORE_FILE, self._UNIQUE_KEY_STORE_FILE):
            rows = self._read_relationships(relation_parts, store)
            remaining = [row for row in rows if row["constraint_name"] != constraint_name]
            if len(remaining) < len(rows):
                self._rewrite_relationships(relation_parts, remaining, store)
                return True
        if if_exists:
            return False
        raise ValueError(f"There is no constraint {constraint_name} on {'.'.join(relation_parts)}.")

    def relationships_through_column(
        self, relation_name: str, column_name: str
    ) -> List[dict]:
        """Declared relationships through one column of this relation.

        OUTBOUND ONLY, and the omission is structural rather than an oversight.
        This store is one file per relation with no reverse index, so "what
        points AT this column" would mean walking every relation directory
        under the store root - the exact scan the catalog answers with one
        collection group query. The local store exists so the engine stays
        testable without a catalog, not to reproduce its indexes, and the cost
        of the gap is bounded: an inbound reference here is left stale, which
        is what the catalog did for everything until §9.
        """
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
        for row in self._read_relationships(relation_name.split(".")):
            if row.get("from_column") != column_name:
                continue
            rows.append(
                {
                    "constraint_name": row.get("constraint_name"),
                    "origin": row.get("origin"),
                    "status": row.get("status"),
                    "kind": row.get("kind"),
                    "inbound": False,
                    "references": ".".join(
                        list(row.get("to_relation") or []) + [str(row.get("to_column"))]
                    ),
                }
            )
        return rows

    def break_relationships_through_column(
        self, relation_name: str, column_name: str, author: Optional[str] = None
    ) -> List[dict]:
        """Mark broken - never remove - what a dropped column orphaned."""
        relation_parts = relation_name.split(".")
        rows = self._read_relationships(relation_parts)

        broken = []
        changed = False
        for row in rows:
            if row.get("from_column") != column_name or row.get("status") == "broken":
                continue
            row["status"] = "broken"
            row["broken_reason"] = "column-dropped"
            row["broken_detail"] = f"column {relation_name}.{column_name} was dropped"
            row["verified_at"] = datetime.now(timezone.utc).isoformat()
            changed = True
            broken.append(dict(row))
        if changed:
            self._rewrite_relationships(relation_parts, rows)

        keys = self._read_unique_keys(relation_parts)
        kept = [key for key in keys if key["column"] != column_name]
        if len(kept) < len(keys):
            self._rewrite_relationships(relation_parts, kept, self._UNIQUE_KEY_STORE_FILE)
        return broken

    def _rename_constrained_column(self, relation_name: str, column: str, new_column: str) -> None:
        """Make the constraints declared on this relation follow a renamed column. One
        declared elsewhere is left stale: see `relationships_through_column`."""
        relation_parts = relation_name.split(".")
        for store, field in (
            (self._RELATIONSHIP_STORE_FILE, "from_column"),
            (self._UNIQUE_KEY_STORE_FILE, "column"),
        ):
            rows = self._read_relationships(relation_parts, store)
            for row in rows:
                if row[field] == column:
                    row[field] = new_column
                if row.get("to_relation") == relation_parts and row["to_column"] == column:
                    row["to_column"] = new_column
            self._rewrite_relationships(relation_parts, rows, store)

    def drop_trigger(
        self,
        relation_name: str,
        trigger_name: str,
        author: Optional[str] = None,
        missing_ok: bool = False,
    ) -> None:
        self._validate_relation_name(relation_name)
        triggers = self.list_triggers(relation_name)
        remaining = [t for t in triggers if t.get("name") != trigger_name]
        if len(remaining) == len(triggers):
            if missing_ok:
                return
            raise ValueError(
                f"trigger {trigger_name} does not exist on {relation_name} "
                "(use DROP TRIGGER IF EXISTS to make this quiet)"
            )
        self._write_triggers(relation_name, remaining)

    def _land_refresh_trigger(
        self, source: str, mv_relation_name: str, author: Optional[str]
    ) -> None:
        """Upsert this MV's refresh trigger on one source table, with the same
        field names (kebab-case) the catalog stores."""
        name = self._mv_trigger_name(mv_relation_name)
        held = self.list_triggers(source)
        existing = next((t for t in held if t.get("name") == name), None)
        triggers = [t for t in held if t.get("name") != name]
        now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
        triggers.append(
            {
                "name": name,
                "kind": "materialized_view_refresh",
                "target-view": mv_relation_name,
                "statement-id": None,
                "created-by": author,
                # The identity an UNATTENDED refresh carries - the trigger's, as
                # a task trigger's is; the view has none. Pinned to the author
                # when the trigger is first landed and kept across
                # re-registration, so editing a view moves nothing. Moved by
                # ALTER MATERIALIZED VIEW ... OWNER TO (every refresh trigger
                # of the view) or ALTER TRIGGER ... OWNER TO (this one).
                "runs-as": (existing or {}).get("runs-as") or author,
                "created-at-ms": now_ms,
                "last-fired-at-ms": None,
                "last-fired-status": None,
                "minimum-interval-seconds": (existing or {}).get(
                    "minimum-interval-seconds", DEFAULT_MINIMUM_INTERVAL_SECONDS
                ),
            }
        )
        self._write_triggers(source, triggers)

    def register_materialized_view(
        self,
        relation_name: str,
        sql: str,
        source_tables: List[str],
        author: Optional[str] = None,
    ) -> None:
        self._validate_relation_name(relation_name)
        if not self.relation_exists(relation_name):
            raise ValueError(
                f"materialized view backing table does not exist: {relation_name}"
            )
        # Re-registration (CREATE OR REPLACE) reconciles triggers against the
        # new source list - a source no longer read must not keep firing.
        previous = self._read_mv_record(relation_name) or {}
        record = {
            "sql": sql,
            "source_tables": list(source_tables),
            "author": author,
            # No `runs-as`: exactly as the catalog, the view carries no
            # identity - each refresh trigger landed below does.
            "registered_at": _now_utc_iso(),
        }
        mv_path = self._mv_path(relation_name)
        tmp_path = mv_path + ".tmp"
        with open(tmp_path, "w") as f:
            json.dump(record, f)
        os.replace(tmp_path, mv_path)

        trigger_name = self._mv_trigger_name(relation_name)
        for source in source_tables:
            self._land_refresh_trigger(source, relation_name, author)
        for stale in set(previous.get("source_tables") or []) - set(source_tables):
            self.drop_trigger(stale, trigger_name, author=author, missing_ok=True)

    def drop_materialized_view(
        self, relation_name: str, if_exists: bool = False, author: Optional[str] = None
    ) -> None:
        self._validate_relation_name(relation_name)
        if not self.relation_exists(relation_name):
            if if_exists:
                return
            raise DatasetNotFoundError(
                dataset=relation_name, connector=self.__class__.__name__
            )
        if not self.is_materialized_view(relation_name):
            raise ValueError(
                f"{relation_name} is not a materialized view; "
                "use DROP TABLE or DROP VIEW"
            )
        # Subscriptions go with the object: it is gone, so there is nothing left
        # to notify about.
        listeners_path = self._listeners_path(relation_name)
        if os.path.isfile(listeners_path):
            os.remove(listeners_path)
        # A dropped MV takes its refresh triggers with it - they live on the
        # source tables, so remove them before the MV's own directory goes.
        record = self._read_mv_record(relation_name) or {}
        trigger_name = self._mv_trigger_name(relation_name)
        for source in record.get("source_tables") or []:
            self.drop_trigger(source, trigger_name, author=author, missing_ok=True)
        shutil.rmtree(self._relation_dir(relation_name))

    def table_engine(self, name: str, telemetry=None, **kwargs):
        """Create a transient table reader for the named relation."""
        return LocalStoreTable(
            dataset=name,
            store_root=self.store_root,
            telemetry=telemetry,
        )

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
        """Open one streaming parquet file in the relation's directory.

        Creates the directory if needed - this runs before create_relation/
        replace_relation (deferred to EOS for atomicity), so the relation's
        catalog entry (dataset.json) does not exist yet when the first morsel
        arrives. An empty directory with no dataset.json is invisible to
        relation_exists() and everything else, so this doesn't compromise
        atomicity - only a dataset.json write makes a relation "exist".

        `pending_schema` is ignored, and this store is why the contract can say
        a connector MAY ignore it: a directory's path follows from the relation
        name, and the per-file statistics are keyed by column name, so there is
        nothing about a not-yet-created relation left to derive.
        """
        from opteryx.connectors.parquet_io.parquet_writer import open_data_file_writer

        relation_dir = self._relation_dir(relation_name)
        os.makedirs(relation_dir, exist_ok=True)
        return open_data_file_writer(
            relation_dir,
            sorted_by=sorted_by,
            sorted_descending=sorted_descending,
            write_profile=write_profile,
            key_value_metadata=key_value_metadata,
        )

    def delete_data_file(self, relation_name: str, file_path: str) -> None:
        """Remove one data file a sink of this session wrote and could not commit."""
        os.remove(os.path.join(self._relation_dir(relation_name), file_path))

    def insert(
        self,
        relation_name: str,
        rows,
        author: Optional[str] = None,
        commit_message: Optional[str] = None,
        read_sources: Optional[list] = None,
        produced_by: Optional[str] = None,
    ) -> None:
        """Commit pre-written data files into a new snapshot.

        `read_sources` and `produced_by` are accepted and not stored: this
        store's snapshot records carry no author or message either (see
        `_commit`), and a receipt nobody can read back is not a receipt.

        Args:
            relation_name: Fully-qualified relation name
            rows: native file rows for the files to append to the relation
            author: session user, unused by this store (see create_relation)
            commit_message: what this append was, unused by this store - its
                snapshot records carry no author or message (see `_commit`)

        Raises:
            ValueError: If relation doesn't exist
            ConcurrentModificationError: If relation was modified concurrently
        """
        self._validate_relation_name(relation_name)
        relation_dir = self._relation_dir(relation_name)

        if not os.path.isfile(os.path.join(relation_dir, "dataset.json")):
            raise DatasetNotFoundError(
                dataset=relation_name, connector=self.__class__.__name__
            )

        # The current files, carried as they are, then the new ones
        base_descriptor = self._read_dataset_json(relation_dir)
        current = _read_current_rows(relation_dir, base_descriptor)
        schema = base_descriptor.schema
        self._commit(
            relation_name,
            _assemble(schema, carried=current, carried_positions=list(range(len(schema.columns))), rows=rows),
        )

    def replace_relation(
        self,
        relation_name: str,
        schema: RelationDescriptor,
        rows,
        author: Optional[str] = None,
        commit_message: Optional[str] = None,
        read_sources: Optional[list] = None,
        produced_by: Optional[str] = None,
    ) -> None:
        """Atomically replace a relation's entire contents with the given files,
        as a single new snapshot (CREATE OR REPLACE ... AS SELECT).

        Unlike the catalog connector, schema CAN change here - there's no
        Iceberg-style field-id lineage to preserve, so this is the path that
        exercises or_replace's schema-changing case in tests.

        Args:
            relation_name: Fully-qualified relation name
            schema: RelationDescriptor the new data conforms to (may differ from current)
            rows: native file rows for the files that become the relation's entire contents
            author: session user, unused by this store (see create_relation)
            commit_message: what this replace was, unused by this store - its
                snapshot records carry no author or message (see `_commit`)

        Raises:
            ValueError: If relation doesn't exist
            ConcurrentModificationError: If relation was modified concurrently
        """
        self._validate_relation_name(relation_name)
        relation_dir = self._relation_dir(relation_name)

        if not os.path.isfile(os.path.join(relation_dir, "dataset.json")):
            raise DatasetNotFoundError(
                dataset=relation_name, connector=self.__class__.__name__
            )

        self._commit(relation_name, _assemble(schema, rows=rows), schema=schema)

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

        The commit half of OPTIMIZE. This store has no snapshot identity (its
        table engine reports `snapshot_id` None), so `baseline_snapshot_id` is
        ignored and the conflict check is the real invariant instead: under the
        commit lock the current manifest is re-read and EVERY retired file must
        still be in it. Data files are immutable and uuid-named, so that is
        exactly "nothing the pass read has been replaced". A file a concurrent
        INSERT added is carried through; a concurrent TRUNCATE, REPLACE or
        rewrite of a retired file refuses the commit.

        `retired_files` arrive as the scan manifest names them: joined onto the
        relation's directory (see LocalStoreTable.get_dataset_metadata).

        Args:
            relation_name: Fully-qualified relation name
            rows: native file rows for the files just written
            retired_files: the scan manifest's paths for the files they replace
            author: unused by this store (see create_relation)
            baseline_snapshot_id: ignored, see above
            baseline_schema_id: ignored: a changed column rewrites the relation's files
            commit_message: unused by this store (see `_commit`)

        Raises:
            ConcurrentModificationError: a retired file is no longer current
        """
        self._validate_relation_name(relation_name)
        relation_dir = self._relation_dir(relation_name)

        # Before the lock: its file lives in the relation's directory
        if not os.path.isfile(os.path.join(relation_dir, "dataset.json")):
            raise DatasetNotFoundError(
                dataset=relation_name, connector=self.__class__.__name__
            )
        with _commit_lock(relation_dir):
            base_descriptor = self._read_dataset_json(relation_dir)
            if base_descriptor is None:
                raise DatasetNotFoundError(
                    dataset=relation_name, connector=self.__class__.__name__
                )
            current = _read_current_rows(relation_dir, base_descriptor)
            current_paths = [] if current is None else current.file_paths()
            position_of = {os.path.join(relation_dir, p): row for row, p in enumerate(current_paths)}
            stale = [p for p in retired_files if p not in position_of]
            if stale:
                raise ConcurrentModificationError(
                    relation_name,
                    message=(
                        f"{len(stale)} file(s) this compaction retires are no longer current "
                        f"({stale[:3]}). The relation changed under the pass; nothing was "
                        "written, and OPTIMIZE must be re-run."
                    ),
                )
            retired = set(retired_files)
            surviving = [
                row for row, p in enumerate(current_paths) if os.path.join(relation_dir, p) not in retired
            ]
            schema = base_descriptor.schema
            self._commit_locked(
                relation_name,
                _assemble(
                    schema,
                    carried=None if current is None else current.subset(surviving),
                    carried_positions=list(range(len(schema.columns))),
                    rows=rows,
                ),
            )

    def claim_compaction_lease(self, relation_name: str, holder: str):
        """Claim the relation's OPTIMIZE lease: a non-blocking flock held for the
        whole pass, refused loudly while another pass holds it."""
        self._validate_relation_name(relation_name)
        relation_dir = self._relation_dir(relation_name)
        if not os.path.isfile(os.path.join(relation_dir, "dataset.json")):
            raise DatasetNotFoundError(
                dataset=relation_name, connector=self.__class__.__name__
            )
        return _CompactionLease(relation_dir, relation_name, holder)

    def vacuum_relation(self, relation_name: str) -> Dict[str, int]:
        """Remove every store-owned file the current snapshot does not reference.

        Nothing else on this store deletes a data file, manifest or snapshot
        pointer, so a TRUNCATE, a CREATE OR REPLACE, a column rewrite or a failed
        write leaves them behind for good. There is no grace period: a file is
        removed because it is unreferenced, whatever its age. What keeps that
        safe is the commit lock - a commit takes it and, holding it, checks that
        every file it is about to publish exists (see `_commit_locked`) - and the
        live set being read after the vacuum has taken it. A write still in
        flight therefore does not corrupt the relation: its commit is refused,
        loudly, and its writer fails at close if its `.tmp` was removed.

        Live: `dataset.json`, the current snapshot pointer, the manifest it names
        and the data files in that manifest. Never touched: the locks, and any
        file that is not a data file, manifest, snapshot pointer or the
        temporary of one.

        Returns:
            files removed, by kind: data, manifests, snapshots, tmp

        Raises:
            DatasetNotFoundError: if the relation doesn't exist
        """
        self._validate_relation_name(relation_name)
        relation_dir = self._relation_dir(relation_name)
        removed = {"data": 0, "manifests": 0, "snapshots": 0, "tmp": 0}

        # Before the lock: its file lives in the relation's directory
        if not os.path.isfile(os.path.join(relation_dir, "dataset.json")):
            raise DatasetNotFoundError(
                dataset=relation_name, connector=self.__class__.__name__
            )
        with _commit_lock(relation_dir):
            descriptor = self._read_dataset_json(relation_dir)
            if descriptor is None:
                raise DatasetNotFoundError(
                    dataset=relation_name, connector=self.__class__.__name__
                )
            live = set()
            if descriptor.current_snapshot is not None:
                live.add(descriptor.current_snapshot)
                manifest_file = _read_snapshot(relation_dir, descriptor.current_snapshot).get(
                    "manifest_file"
                )
                if manifest_file:
                    live.add(manifest_file)
                current = _read_current_rows(relation_dir, descriptor)
                if current is not None:
                    live.update(current.file_paths())

            for name in os.listdir(relation_dir):
                kind = _vacuum_kind(name)
                if kind is None or name in live:
                    continue
                os.remove(os.path.join(relation_dir, name))
                removed[kind] += 1
        return removed

    def relation_column_names(self, relation_name: str) -> List[str]:
        """Return the relation's current column names only (not full type fidelity)."""
        relation_dir = self._relation_dir(relation_name)
        descriptor = self._read_dataset_json(relation_dir)
        if descriptor is None:
            raise DatasetNotFoundError(
                dataset=relation_name, connector=self.__class__.__name__
            )
        return [c.name for c in descriptor.schema.columns]

    def _patch_column(
        self,
        relation_name: str,
        new_columns: List,
        drop: Optional[List[str]] = None,
        rename: Optional[Dict[str, str]] = None,
        add: Optional[List[bytes]] = None,
        retype: Optional[Dict[str, bytes]] = None,
        keep: Optional[List[int]] = None,
        unset_properties: Tuple[str, ...] = (),
    ) -> None:
        """Rewrite every live file's SHAPE, then commit the new schema.

        Each file is patched by `rugo.parquet.patch_columns`, which copies the
        surviving columns' encoded pages byte-for-byte and writes a new footer -
        nothing is decoded, so the cost tracks bytes on disk rather than values
        stored.

        Patched files are written to NEW paths and only the new snapshot points
        at them. The originals stay where they are until the next OPTIMIZE,
        whose vacuum (see vacuum_relation) removes every file the current
        snapshot does not reference. This store reads only its current snapshot.

        `add` is a donor file per column being appended (see
        `build_column_donor`); the patcher synthesises each one's chunks as a
        single repeated value, so an added column costs a few bytes per row
        group whatever the row count.

        `retype` is a donor per column being re-declared. Free when parquet's
        physical type does not change; otherwise that ONE column is decoded and
        re-encoded and every other column is still copied verbatim.

        `keep` is the source position of each surviving column, in the new
        order, or None when positions are unchanged (a rename, or an add -
        appending shifts nothing). Manifest
        statistics for this store are keyed BY POSITION, so dropping a column
        shifts every later column's stats and they have to be remapped in step -
        leaving them alone would silently attribute one column's min/max to
        another.
        """
        import rugo.parquet as _rugo_parquet

        relation_dir = self._relation_dir(relation_name)
        descriptor = self._read_dataset_json(relation_dir)
        if descriptor is None:
            raise DatasetNotFoundError(
                dataset=relation_name, connector=self.__class__.__name__
            )

        current = _read_current_rows(relation_dir, descriptor)
        new_schema = RelationDescriptor(name=relation_name, columns=new_columns)
        # each surviving column's source position (statistics are keyed by
        # position, so a drop shifts every later column's); an added column
        # has none - its files record nothing for it yet
        if keep is None:
            carried_width = 0 if current is None else len(current.columns)
            positions = [k if k < carried_width else None for k in range(len(new_columns))]
        else:
            positions = list(keep)

        patched_files = []
        for path in ([] if current is None else current.file_paths()):
            source_path = os.path.join(relation_dir, path)
            with open(source_path, "rb") as f:
                patched = f.read()
            # A file written before an index was declared has no such column to drop.
            held = {
                column.name
                for column in _rugo_parquet.read_metadata_from_memoryview(
                    memoryview(patched)
                ).schema_columns
            }
            file_drop = [name for name in drop or [] if name in held]
            if file_drop or rename or add or retype:
                patched = _rugo_parquet.patch_columns(
                    patched, drop=file_drop or None, rename=rename, add=add, retype=retype
                )

            file_name = f"data-{unique_id()}.parquet"
            full_path = os.path.join(relation_dir, file_name)
            tmp_path = f"{full_path}.tmp"
            with open(tmp_path, "wb") as f:
                f.write(patched)
            os.replace(tmp_path, full_path)
            patched_files.append((file_name, os.path.getsize(full_path)))

        self._commit(
            relation_name,
            _assemble(
                new_schema,
                carried=current,
                carried_positions=positions,
                relocated=patched_files,
            ),
            schema=new_schema,
            unset_properties=unset_properties,
        )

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
        """Append a column, filling existing rows with one repeated value.

        `default` is the fill value written into the files now - NULL when
        none was given. Opteryx honours no defaults afterwards and has no NULL
        constraints, so nothing about it is stored: the only question it
        answers is what goes in the file for the rows that already exist.
        """
        from opteryx.connectors.capabilities.writable import build_column_donor

        self._validate_relation_name(relation_name)
        relation_dir = self._relation_dir(relation_name)
        descriptor = self._read_dataset_json(relation_dir)
        if descriptor is None:
            raise DatasetNotFoundError(
                dataset=relation_name, connector=self.__class__.__name__
            )

        columns = list(descriptor.schema.columns)
        if column_name in {c.name for c in columns}:
            if if_not_exists:
                return
            raise ValueError(
                f"cannot add {column_name} to {relation_name}: it already has a column "
                f"of that name"
            )

        # Only files need a donor - an empty relation is a pure schema change,
        # and building one for a type the patcher could not synthesise anyway
        # would refuse a statement that has no data to write.
        donors = None
        if self._current_file_count(relation_dir, descriptor):
            donors = [build_column_donor(column_name, column_type, default)]

        columns.append(
            ColumnDescriptor(
                name=column_name,
                column_type=column_type,
                nullable=nullable,
            )
        )
        # keep=None: appending shifts no existing column's position, so the
        # per-position manifest statistics stay attached to the right columns.
        self._patch_column(relation_name, new_columns=columns, add=donors)

    def set_relation_property(
        self, relation_name: str, name: str, value: str, author: Optional[str] = None
    ) -> None:
        """Set one table property in dataset.json - see Writable.set_relation_property."""
        self._validate_relation_name(relation_name)
        relation_dir = self._relation_dir(relation_name)
        with _commit_lock(relation_dir):
            descriptor = self._read_dataset_json(relation_dir)
            if descriptor is None:
                raise DatasetNotFoundError(
                    dataset=relation_name, connector=self.__class__.__name__
                )
            descriptor.properties[name] = value
            dataset_path = os.path.join(relation_dir, "dataset.json")
            with open(dataset_path + ".tmp", "w") as f:
                json.dump(descriptor.to_dict(), f)
            os.replace(dataset_path + ".tmp", dataset_path)

    def unset_relation_property(
        self, relation_name: str, name: str, author: Optional[str] = None
    ) -> bool:
        """Remove one table property from dataset.json - see Writable.unset_relation_property."""
        self._validate_relation_name(relation_name)
        relation_dir = self._relation_dir(relation_name)
        with _commit_lock(relation_dir):
            descriptor = self._read_dataset_json(relation_dir)
            if descriptor is None:
                raise DatasetNotFoundError(
                    dataset=relation_name, connector=self.__class__.__name__
                )
            if descriptor.properties.pop(name, None) is None:
                return False
            dataset_path = os.path.join(relation_dir, "dataset.json")
            with open(dataset_path + ".tmp", "w") as f:
                json.dump(descriptor.to_dict(), f)
            os.replace(dataset_path + ".tmp", dataset_path)
            return True

    def relation_properties(self, relation_name: str) -> Dict[str, str]:
        """The relation's table properties - see Writable.relation_properties."""
        self._validate_relation_name(relation_name)
        descriptor = self._read_dataset_json(self._relation_dir(relation_name))
        if descriptor is None:
            raise DatasetNotFoundError(
                dataset=relation_name, connector=self.__class__.__name__
            )
        return dict(descriptor.properties)

    def declare_embedding_column(
        self,
        relation_name: str,
        source_column: str,
        column_name: str,
        column_type,
        identity: str,
        author: Optional[str] = None,
    ) -> None:
        """Add the embedding column and its properties in ONE snapshot - see
        Writable.declare_embedding_column."""
        self._declare_index_column(
            relation_name,
            column_name,
            column_type,
            {"type": VECTOR_INDEX_PURPOSE, "describes": source_column},
            properties={"embedding_column": source_column, "embedding_identity": identity},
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
        self._declare_index_column(
            relation_name,
            column_name,
            column_type,
            {"type": TEXT_INDEX_PURPOSE, "describes": source_column},
        )

    def _declare_index_column(
        self,
        relation_name: str,
        column_name: str,
        column_type,
        purpose: Dict[str, str],
        properties: Optional[Dict[str, str]] = None,
    ) -> None:
        """Schema only: no file is touched, so the files already written have no such
        column and read it as NULL."""
        self._validate_relation_name(relation_name)
        relation_dir = self._relation_dir(relation_name)
        with _commit_lock(relation_dir):
            descriptor = self._read_dataset_json(relation_dir)
            if descriptor is None:
                raise DatasetNotFoundError(
                    dataset=relation_name, connector=self.__class__.__name__
                )
            columns = list(descriptor.schema.columns)
            if column_name in {c.name for c in columns}:
                raise ValueError(
                    f"cannot declare {column_name} on {relation_name}: it already has a "
                    "column of that name"
                )
            columns.append(
                ColumnDescriptor(
                    name=column_name,
                    column_type=column_type,
                    nullable=True,
                    purpose=purpose,
                )
            )
            new_schema = RelationDescriptor(name=relation_name, columns=columns)
            current = _read_current_rows(relation_dir, descriptor)
            carried_width = 0 if current is None else len(current.columns)
            self._commit_locked(
                relation_name,
                _assemble(
                    new_schema,
                    carried=current,
                    carried_positions=[k if k < carried_width else None for k in range(len(columns))],
                ),
                schema=new_schema,
                properties=properties,
            )

    def drop_embedding_column(
        self, relation_name: str, column_name: str, author: Optional[str] = None
    ) -> None:
        """Drop the embedding column and its two properties in ONE snapshot - see
        Writable.drop_embedding_column."""
        self._validate_relation_name(relation_name)
        descriptor = self._read_dataset_json(self._relation_dir(relation_name))
        if descriptor is None:
            raise DatasetNotFoundError(
                dataset=relation_name, connector=self.__class__.__name__
            )
        columns = list(descriptor.schema.columns)
        if not any(c.name == column_name and is_vector_index(c) for c in columns):
            raise ValueError(f"{relation_name} has no embedding column {column_name}")
        keep = [i for i, c in enumerate(columns) if c.name != column_name]
        self._patch_column(
            relation_name,
            new_columns=[columns[i] for i in keep],
            drop=[column_name],
            keep=keep,
            unset_properties=("embedding_column", "embedding_identity"),
        )

    def drop_column(
        self,
        relation_name: str,
        column_name: str,
        if_exists: bool = False,
        author: Optional[str] = None,
    ) -> None:
        """Remove a column without decoding the ones that stay."""
        self._validate_relation_name(relation_name)
        relation_dir = self._relation_dir(relation_name)
        descriptor = self._read_dataset_json(relation_dir)
        if descriptor is None:
            raise DatasetNotFoundError(
                dataset=relation_name, connector=self.__class__.__name__
            )

        columns = list(descriptor.schema.columns)
        names = [c.name for c in columns]
        if column_name not in names:
            if if_exists:
                return
            raise ColumnNotFoundError(
                column=column_name,
                dataset=relation_name,
                suggestion=suggest_alternative(column_name, names),
            )
        if len(columns) == 1:
            raise ValueError(
                f"cannot drop the last column of {relation_name}: a relation with no "
                "columns is not a relation"
            )

        keep = [i for i, c in enumerate(columns) if c.name != column_name]
        self._patch_column(
            relation_name,
            new_columns=[columns[i] for i in keep],
            drop=[column_name],
            keep=keep,
        )

        # After the patch, never before: a break recorded against a column that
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
        """Rename a column, touching no data at all."""
        import dataclasses

        self._validate_relation_name(relation_name)
        relation_dir = self._relation_dir(relation_name)
        descriptor = self._read_dataset_json(relation_dir)
        if descriptor is None:
            raise DatasetNotFoundError(
                dataset=relation_name, connector=self.__class__.__name__
            )

        columns = list(descriptor.schema.columns)
        names = [c.name for c in columns]
        if old_column_name not in names:
            raise ColumnNotFoundError(
                column=old_column_name,
                dataset=relation_name,
                suggestion=suggest_alternative(old_column_name, names),
            )
        if new_column_name in names:
            raise ValueError(
                f"cannot rename {old_column_name} to {new_column_name}: "
                f"{relation_name} already has a column called {new_column_name}"
            )

        new_columns = [
            dataclasses.replace(c, name=new_column_name) if c.name == old_column_name else c
            for c in columns
        ]
        self._patch_column(
            relation_name,
            new_columns=new_columns,
            rename={old_column_name: new_column_name},
        )
        self._rename_constrained_column(relation_name, old_column_name, new_column_name)

    def alter_column_type(
        self, relation_name: str, column_name: str, new_type, author: Optional[str] = None
    ) -> None:
        """Re-declare a column as a wider type.

        The widening's legality was settled at bind time (`is_legal_widen`), so
        this only has to make the files say the new type. Most of the lattice
        costs nothing on disk - INT8/INT16/INT32 all ride parquet's physical
        int32, and FLOAT32 is already written as float64 - so only the
        annotation changes and every page is copied verbatim. Widening to
        INT64/UINT64 does change the physical type, and then that one column is
        decoded and re-encoded while the rest of the file is still copied.
        """
        import dataclasses

        from opteryx.connectors.capabilities.writable import build_column_donor

        self._validate_relation_name(relation_name)
        relation_dir = self._relation_dir(relation_name)
        descriptor = self._read_dataset_json(relation_dir)
        if descriptor is None:
            raise DatasetNotFoundError(
                dataset=relation_name, connector=self.__class__.__name__
            )

        columns = list(descriptor.schema.columns)
        names = [c.name for c in columns]
        if column_name not in names:
            raise ColumnNotFoundError(
                column=column_name,
                dataset=relation_name,
                suggestion=suggest_alternative(column_name, names),
            )

        # Only files need a donor; on an empty relation this is a pure schema
        # change, the same posture add_column takes.
        donors = None
        if self._current_file_count(relation_dir, descriptor):
            donors = {column_name: build_column_donor(column_name, new_type, None)}

        new_columns = [
            dataclasses.replace(c, column_type=new_type) if c.name == column_name else c
            for c in columns
        ]
        # keep=None: retyping shifts no column's position. The retyped column's
        # own min/max bounds stay VALID under a widening - the value set is
        # unchanged and the ordering is the same in the wider domain - so they
        # are carried over rather than dropped.
        self._patch_column(relation_name, new_columns=new_columns, retype=donors)

    def relation_schema(self, relation_name: str) -> RelationDescriptor:
        """The relation's current schema, whole - see Writable.relation_schema."""
        relation_dir = self._relation_dir(relation_name)
        descriptor = self._read_dataset_json(relation_dir)
        if descriptor is None:
            raise DatasetNotFoundError(
                dataset=relation_name, connector=self.__class__.__name__
            )
        return descriptor.schema

    def list_relationships(self, relation_name: str) -> List[dict]:
        """Relationships declared ON this relation - see Writable.list_relationships.

        Broken rows are skipped: a relationship whose column was dropped is kept
        as a record of what went wrong, not as a declaration to re-issue, and
        rendering one into a CREATE TABLE would produce a statement that names a
        column the CREATE does not declare.
        """
        keyed = {key["column_name"] for key in self.list_unique_keys(relation_name)}
        declarations = []
        for row in self._read_relationships(relation_name.split(".")):
            if row.get("status") == "broken":
                continue
            declarations.append(
                {
                    "constraint_name": row["constraint_name"],
                    "column_name": row["from_column"],
                    "references_relation_parts": list(row["to_relation"]),
                    "references_column_name": row["to_column"],
                    "cardinality": "one_to_one"
                    if row["from_column"] in keyed and row.get("cardinality") == "many_to_one"
                    else row.get("cardinality"),
                }
            )
        return declarations

    def list_unique_keys(self, relation_name: str) -> List[dict]:
        """Unique keys declared on this relation - see Writable.list_unique_keys."""
        return [
            {"constraint_name": key["constraint_name"], "column_name": key["column"]}
            for key in self._read_unique_keys(relation_name.split("."))
        ]

    def relation_column_types(self, relation_name: str) -> Dict[str, "ColumnType"]:
        """Return the relation's current column name -> ColumnType mapping."""
        relation_dir = self._relation_dir(relation_name)
        descriptor = self._read_dataset_json(relation_dir)
        if descriptor is None:
            raise DatasetNotFoundError(
                dataset=relation_name, connector=self.__class__.__name__
            )
        return {c.name: c.column_type for c in descriptor.schema.columns}

    def _commit(
        self,
        relation_name: str,
        manifest,
        schema: Optional[RelationDescriptor] = None,
        unset_properties: Tuple[str, ...] = (),
    ) -> None:
        """Publish a new snapshot, holding the relation's commit lock throughout.

        See `_commit_locked` for the protocol; this is the entry point for every
        caller that does not already hold the lock.
        """
        with _commit_lock(self._relation_dir(relation_name)):
            self._commit_locked(relation_name, manifest, schema, unset_properties=unset_properties)

    def _commit_locked(
        self,
        relation_name: str,
        manifest,
        schema: Optional[RelationDescriptor] = None,
        creating: Optional["DatasetDescriptor"] = None,
        properties: Optional[Dict[str, str]] = None,
        unset_properties: Tuple[str, ...] = (),
    ) -> None:
        """Optimistic concurrency control commit protocol. The caller holds the
        relation's commit lock.

        Atomically updates the relation's current snapshot, guarding against concurrent
        modifications via re-check before the final dataset.json write.

        Refuses to publish a manifest that names a file which is not on disk. A
        write streams its data files into the relation's directory long before it
        commits, and the vacuum removes unreferenced files, so a file can be gone by
        the time its commit arrives; publishing it would leave a relation that fails
        at the next read.

        Args:
            relation_name: Fully-qualified relation name
            manifest: the new snapshot's complete file list, as a NativeManifest
                over the snapshot's schema (see `_assemble`)
            schema: Schema for the new snapshot; defaults to the relation's current
                schema (pass explicitly only when the schema is changing, e.g. REPLACE)
            creating: the descriptor of a relation being CREATED with this first
                snapshot (CREATE TABLE AS). There is no dataset.json yet: it is
                written last, so the relation appears with its data or not at all.
            properties: table properties to set with this snapshot, merged over the
                relation's own in the same descriptor write
            unset_properties: table properties to remove in the same descriptor write

        Raises:
            ConcurrentModificationError: If relation was modified concurrently, or a
                data file the manifest names is missing
        """
        relation_dir = self._relation_dir(relation_name)

        # Step 0: every file this snapshot will name must exist
        missing = [
            path
            for path in manifest.file_paths()
            if not os.path.isfile(os.path.join(relation_dir, path))
        ]
        if missing:
            raise ConcurrentModificationError(
                relation_name,
                message=(
                    f"{len(missing)} data file(s) this commit publishes are missing "
                    f"({missing[:3]}). An OPTIMIZE removes files no snapshot references; "
                    "nothing was written, and the statement must be re-run."
                ),
            )

        # Step 1: Read base descriptor and capture current snapshot
        dataset_path = os.path.join(relation_dir, "dataset.json")
        base_descriptor = creating if creating is not None else self._read_dataset_json(relation_dir)
        base_snapshot = base_descriptor.current_snapshot
        new_schema = schema if schema is not None else base_descriptor.schema

        # Step 2: Build the manifest Parquet (the file list + stats) and its
        # tiny commit-log pointer. created_at is shared between both filenames
        # so they visibly pair up on disk.
        created_at = _now_utc_iso()
        ts = _ts_for_filename(created_at)

        manifest_bytes = manifest.to_parquet()

        manifest_name = f"manifest-{ts}.parquet"
        counter = 1
        manifest_base = manifest_name
        while os.path.isfile(os.path.join(relation_dir, manifest_name)):
            manifest_name = f"{manifest_base[:-8]}-{counter}.parquet"
            counter += 1

        manifest_path = os.path.join(relation_dir, manifest_name)
        manifest_tmp = manifest_path + ".tmp"
        with open(manifest_tmp, "wb") as f:
            f.write(manifest_bytes)
        os.replace(manifest_tmp, manifest_path)

        new_snapshot_dict = {
            "format_version": 1,
            "created_at": created_at,
            "parent_snapshot": base_snapshot,
            "manifest_file": manifest_name,
            # the manifest's bounds are ordinal keys (the native writer's
            # dialect); a snapshot without this was written with decoded ones
            "bounds_are_ordinal": True,
        }

        # Step 3: Choose snapshot name with collision guard
        snapshot_name = f"snapshot-{ts}.json"
        counter = 1
        snapshot_base = snapshot_name
        while os.path.isfile(os.path.join(relation_dir, snapshot_name)):
            # Same-millisecond collision: append counter
            snapshot_name = f"{snapshot_base[:-5]}-{counter}.json"
            counter += 1

        # Step 4: Atomic snapshot write
        snapshot_path = os.path.join(relation_dir, snapshot_name)
        snapshot_tmp = snapshot_path + ".tmp"
        with open(snapshot_tmp, "w") as f:
            json.dump(new_snapshot_dict, f)
        os.replace(snapshot_tmp, snapshot_path)

        # Step 5: Call hook if present (for testing concurrent modification)
        if self._pre_commit_recheck_hook:
            self._pre_commit_recheck_hook()

        # Step 6: Re-check dataset.json before final write (a creation must still
        # find none: another CTAS may have published the name meanwhile)
        if creating is not None:
            moved = os.path.isfile(dataset_path)
        else:
            moved = self._read_dataset_json(relation_dir).current_snapshot != base_snapshot
        if moved:
            try:
                os.remove(snapshot_path)
            except OSError:
                pass
            try:
                os.remove(manifest_path)
            except OSError:
                pass
            raise ConcurrentModificationError(
                f"relation {relation_name} was modified concurrently"
            )

        # Step 7: Build and write new descriptor
        new_descriptor = DatasetDescriptor(
            format_version=base_descriptor.format_version,
            relation_name=base_descriptor.relation_name,
            schema=new_schema,
            current_snapshot=snapshot_name,
            created_at=base_descriptor.created_at,
            properties={
                k: v
                for k, v in {**base_descriptor.properties, **(properties or {})}.items()
                if k not in unset_properties
            },
        )

        # Step 8: Atomic descriptor write
        dataset_tmp = dataset_path + ".tmp"
        with open(dataset_tmp, "w") as f:
            json.dump(new_descriptor.to_dict(), f)
        os.replace(dataset_tmp, dataset_path)

    # View operations (Eidetic capability)

    def get_view(self, view_name: str) -> ViewDefinition:
        """Retrieve the definition of the specified view."""
        view_path = self._view_path(view_name)
        if not os.path.isfile(view_path):
            raise DatasetNotFoundError(dataset=view_name, connector=self.__class__.__name__)

        with open(view_path, "r") as f:
            data = json.load(f)
        return ViewDefinition(
            name=data["name"],
            statement=data["statement"],
            owner=data.get("owner"),
            last_row_count=data.get("last_row_count"),
            description=data.get("description"),
            describer=data.get("describer"),
            schema=_view_schema_from_stored(data.get("schema")),
        )

    def list_views(self, prefix: Optional[str] = None) -> List[ViewDefinition]:
        """List all views managed by this connector, optionally under a name prefix."""
        search_root = self.store_root if not prefix else self._relation_dir(prefix)
        if not os.path.isdir(search_root):
            return []

        views = []
        for dirpath, _dirnames, filenames in os.walk(search_root):
            if "view.json" not in filenames:
                continue
            with open(os.path.join(dirpath, "view.json"), "r") as f:
                data = json.load(f)
            views.append(
                ViewDefinition(
                    name=data["name"],
                    statement=data["statement"],
                    owner=data.get("owner"),
                    last_row_count=data.get("last_row_count"),
                    description=data.get("description"),
                    describer=data.get("describer"),
                    schema=_view_schema_from_stored(data.get("schema")),
                )
            )
        return views

    def create_view(
        self,
        view_name: str,
        statement: str,
        update_if_exists: bool = False,
        owner: Optional[str] = None,
        schema: Optional[RelationDescriptor] = None,
    ) -> None:
        """Create (or replace) a view definition.

        Args:
            view_name: Fully-qualified view name
            statement: SQL statement defining the view
            update_if_exists: If True, overwrite an existing view definition
            owner: Optional owner attribution
            schema: The view's output columns, named and typed, as the binder
                resolved them from `statement`. Recorded as metadata; the view
                is still expanded from `statement` when it is queried.

        Raises:
            ValueError: If the name is already used by a relation, or the view
                already exists and update_if_exists is False
        """
        self._validate_relation_name(view_name)
        relation_dir = self._relation_dir(view_name)
        view_path = os.path.join(relation_dir, "view.json")

        self.assert_name_free(view_name, "view")
        if os.path.isfile(view_path) and not update_if_exists:
            raise ValueError(f"view already exists: {view_name}")

        os.makedirs(relation_dir, exist_ok=True)

        definition = {
            "format_version": 1,
            "name": view_name,
            "statement": statement,
            "owner": owner,
            "last_row_count": None,
            "description": None,
            "describer": None,
            "schema": None if schema is None else schema.to_dict(),
            "created_at": _now_utc_iso(),
        }

        tmp_path = view_path + ".tmp"
        with open(tmp_path, "w") as f:
            json.dump(definition, f)
        os.replace(tmp_path, view_path)

    def drop_view(self, view_name: str, author: Optional[str] = None) -> None:
        """Drop the specified view.

        Args:
            view_name: Fully-qualified view name
            author: session user, unused by this store (see create_relation)

        Raises:
            ValueError: If the view doesn't exist
        """
        view_path = self._view_path(view_name)
        if not os.path.isfile(view_path):
            raise ValueError(f"view does not exist: {view_name}")

        os.remove(view_path)
        relation_dir = self._relation_dir(view_name)
        if not os.listdir(relation_dir):
            os.rmdir(relation_dir)

    # Property graph operations (Eidetic capability). A graph is its canonical
    # CREATE PROPERTY GRAPH text, kept beside the other name sentinels.

    def _property_graph_path(self, graph_name: str) -> str:
        return os.path.join(self._relation_dir(graph_name), "property_graph.json")

    def get_property_graph(self, graph_name: str) -> PropertyGraphDefinition:
        path = self._property_graph_path(graph_name)
        if not os.path.isfile(path):
            raise DatasetNotFoundError(dataset=graph_name, connector=self.__class__.__name__)
        with open(path, "r") as f:
            data = json.load(f)
        return PropertyGraphDefinition(
            name=data["name"],
            statement=data["statement"],
            owner=data.get("owner"),
            description=data.get("description"),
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
    ) -> None:
        """Create (or replace) a property graph's definition.

        The element tables and includes are accepted and not kept: this store has no reader
        that draws a graph, and the canonical text alone defines it.

        Raises:
            ValueError: If another kind of object holds the name, or the graph
                already exists and update_if_exists is False
        """
        self._validate_relation_name(graph_name)
        relation_dir = self._relation_dir(graph_name)
        path = os.path.join(relation_dir, "property_graph.json")

        self.assert_name_free(graph_name, "property graph")
        if os.path.isfile(path) and not update_if_exists:
            raise ValueError(f"property graph already exists: {graph_name}")

        os.makedirs(relation_dir, exist_ok=True)
        definition = {
            "format_version": 1,
            "name": graph_name,
            "statement": statement,
            "owner": owner,
            "description": None,
            "created_at": _now_utc_iso(),
        }
        tmp_path = path + ".tmp"
        with open(tmp_path, "w") as f:
            json.dump(definition, f)
        os.replace(tmp_path, path)

    def drop_property_graph(self, graph_name: str, author: Optional[str] = None) -> None:
        """Drop a property graph's definition; `author` is unused by this store.

        Raises:
            ValueError: If the property graph doesn't exist
        """
        path = self._property_graph_path(graph_name)
        if not os.path.isfile(path):
            raise ValueError(f"property graph does not exist: {graph_name}")
        os.remove(path)
        relation_dir = self._relation_dir(graph_name)
        if not os.listdir(relation_dir):
            os.rmdir(relation_dir)


class LocalStoreTable(BaseTable):
    """Transient reader for a LocalStoreConnector-managed relation."""

    __mode__ = "Blob"
    __synchronousity__ = "synchronous"

    supports_predicate_pushdown = False
    supports_limit_pushdown = False
    supports_async = False

    # This engine has no snapshot identity: snapshots here are named by file, not
    # numbered. OPTIMIZE's planner records this as the compaction's baseline, and
    # `compaction_commit` here checks that its retired files are still current instead.
    snapshot_id = None
    schema_id = None

    def __init__(self, dataset, store_root, telemetry=None, **kwargs):
        BaseTable.__init__(self, dataset=dataset, telemetry=telemetry, **kwargs)
        self.store_root = store_root
        self.__type__ = "LOCAL_STORE"
        self.schema = None
        self.manifest = None
        # The descriptor's table properties, read with the schema (get_dataset_metadata).
        self._properties = None

    def embedding_identity(self) -> str:
        """The `embedding_identity` table property, read with the schema."""
        return self._properties["embedding_identity"]

    def _relation_dir(self) -> str:
        parts = self.dataset.split(".")
        return os.path.join(self.store_root, *parts)

    def get_dataset_schema(self) -> RelationDescriptor:
        if self.schema is not None:
            return self.schema
        schema, _ = self.get_dataset_metadata()
        return schema

    def get_dataset_metadata(self):
        if self.schema is not None and self.manifest is not None:
            return self.schema, self.manifest

        relation_dir = self._relation_dir()
        dataset_path = os.path.join(relation_dir, "dataset.json")
        if not os.path.isfile(dataset_path):
            # Only on the failure path, so a real read pays nothing: a graph shares
            # the namespace, and "not found" would send the reader looking for a typo.
            if os.path.isfile(os.path.join(relation_dir, "property_graph.json")):
                from opteryx.exceptions import UnsupportedSyntaxError

                raise UnsupportedSyntaxError(
                    f"'{self.dataset}' is a property graph, not a table. Query it with GQL "
                    "(the gqlparser package lowers GQL to SQL over the graph's tables), or "
                    "read its tables directly."
                )
            raise DatasetNotFoundError(dataset=self.dataset, connector=self.__type__)

        with open(dataset_path, "r") as f:
            descriptor_dict = json.load(f)
        descriptor = DatasetDescriptor.from_dict(descriptor_dict)
        self.schema = descriptor.schema
        self._properties = descriptor.properties

        native = None
        if descriptor.current_snapshot is not None:
            native = _read_current_rows(relation_dir, descriptor)
        if native is None:
            native = _assemble(self.schema)
        else:
            # the manifest names each file relative to the relation's directory
            native = native.with_paths(
                [os.path.join(relation_dir, path) for path in native.file_paths()]
            )
        # read from the files' own footers
        self.manifest = Manifest(native, self.schema)
        return self.schema, self.manifest
