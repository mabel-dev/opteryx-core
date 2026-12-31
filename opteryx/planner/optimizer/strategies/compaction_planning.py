# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Optimization Rule - Compaction Planning

Type: Physical planning (reads manifest statistics; no plan-statistics cost model)
Goal: Decide which data files an OPTIMIZE rewrites, and whether it sorts them

`OPTIMIZE TABLE x` arrives as an ordinary plan — `SELECT * FROM x [ORDER BY <cluster
cols>]` under a CompactionCommit sink. This strategy picks the files the pass
rewrites by narrowing the scan's manifest to them, and removes the Order node when
the chosen rule is a brute (unsorted) merge.

Order:
    After:  nothing — it constructs its decision from the manifest rather than from
            what other strategies produced, so its position is arbitrary (D-11). It
            sits at position 2, after DecorrelateSubquery.
    Before: nothing depends on it. The pushdown strategies decline a plan carrying a
            CompactionCommit sink (`_STRATEGIES_SKIPPED_ON_COMPACTION`, D-10); that
            is a gate on them, not an ordering rule on this.

Rewrite:
    OPTIMIZE TABLE x                                       -- desugared to
    SELECT * FROM x ORDER BY <cluster cols>  -> CompactionCommit
    ->
    the same plan over a manifest holding only the chosen files; the ORDER BY is
    removed when the selected rule does not sort.

`OPTIMIZE TABLE x` arrives here already desugared into an ordinary plan —
`SELECT * FROM x [ORDER BY <cluster cols>]` under a CompactionCommit sink. This
strategy makes the two decisions the SQL could not:

  1. WHICH FILES the pass rewrites. Selection reads manifest statistics and
     narrows the scan's manifest to what it chose. That narrowing is the whole
     mechanism — there is no separate "pinned scan", just a manifest with fewer
     entries in it.
  2. WHETHER THE SORT IS NEEDED. The ORDER BY is emitted unconditionally by the
     desugar because the rule is not known until the manifest has been read.
     A brute plan never sorts, so its Order node is removed here.

WHY THIS IS AN OPTIMIZER STRATEGY. Choosing which files to merge is reasoning
over statistics — sizes, record counts, key ranges, delete debt — which is
planning, and contract §1 puts planning with the planner. It used to live in
opteryx-catalog's `DatasetCompactor`, where it could see none of the statistics
machinery the planner has. See `docs/COMPACTION_ENGINE_EXECUTION_DESIGN.md`.

⛔ THE SCAN MUST NOT BE NARROWED BY COLUMN. Compaction rewrites whole rows, so a
scan narrowed to the sort column silently drops every other column from the
rewritten files — and the row-count invariant does not catch it, because the
counts still match. Pushdown strategies decline a plan containing this sink
through their `should_i_run` gate (D-10).
"""

from typing import Optional

from draken.draken_native import DrakenType

from opteryx import config
from opteryx.planner.compaction import CompactionPlan
from opteryx.planner.compaction import SelectionOutcome
from opteryx.planner.compaction import compaction_files
from opteryx.planner.compaction import select_compaction_plan
from opteryx.planner.compaction import select_final_compaction_plan
from opteryx.planner.logical_planner import LogicalPlanStepType

from .optimization_strategy import OptimizationStrategy
from .optimization_strategy import OptimizerContext


def plan_has_compaction(plan) -> bool:
    """Whether this plan is an OPTIMIZE.

    The gate every pushdown strategy asks before running — see the module
    docstring for why narrowing a compaction scan is a data-loss bug rather
    than an optimization.
    """
    return (
        plan.has_step(LogicalPlanStepType.CompactionCommit)
    )


def _holds_floats(column_type) -> bool:
    """A FLOAT32/FLOAT64 column, or an ARRAY of them at any depth."""
    while column_type.element is not None:
        column_type = column_type.element
    return column_type.physical in (DrakenType.FLOAT32, DrakenType.FLOAT64)


def _source_below(plan, nid, wanted):
    """The first node of type `wanted` reachable downward from `nid`.

    Edges run child -> parent, so `ingoing_edges` walks toward the sources.
    """
    stack = [source for source, _, _ in plan.ingoing_edges(nid)]
    seen = set()
    while stack:
        current = stack.pop()
        if current in seen:
            continue
        seen.add(current)
        if plan[current].node_type == wanted:
            return current, plan[current]
        stack.extend(source for source, _, _ in plan.ingoing_edges(current))
    return None, None


class CompactionPlanningStrategy(OptimizationStrategy):
    """Select the files an OPTIMIZE pass rewrites."""

    def visit(self, node, context: OptimizerContext) -> OptimizerContext:
        # Decided globally in `complete`; nothing to accumulate on the way down.
        return context

    def should_i_run(self, plan) -> bool:
        return plan_has_compaction(plan)

    def complete(self, plan, context: OptimizerContext) -> object:
        for nid, sink in plan.steps_of((LogicalPlanStepType.CompactionCommit,)):
            scan_id, scan = _source_below(plan, nid, LogicalPlanStepType.Scan)
            if scan is None or scan.manifest is None:
                # No manifest means nothing committed. Not an error — an empty
                # relation has nothing to compact — but it must be said, not
                # inferred from an empty file list later.
                self.record_decision(
                    "compaction", f"declined: {sink.relation_name} has no committed snapshot"
                )
                continue

            manifest = scan.manifest
            sort_column = self._sort_column(sink, scan)
            files = compaction_files(manifest)
            self._measure_unsized_files(sink, scan, manifest, files)
            self._mark_layout_debt(sink, scan, manifest, files)
            key_ranges = (
                [(files[row], low, high) for row, low, high in manifest.file_key_ranges(sort_column)]
                if sort_column
                else None
            )

            # ⛔ KNOWN GAP: the delete-debt threshold is per-dataset overridable
            # in the catalog (`maintenance_policy["delete-debt-threshold"]`) and
            # the engine has no reader for maintenance policy at all, so every
            # dataset gets the default. A dataset that set its own threshold is
            # planned against the wrong one.
            result = self._select(sink, files, sort_column, key_ranges)

            if result.outcome is not SelectionOutcome.PLANNED:
                # Nothing to do. The sink retires no files and commits nothing,
                # which is a successful no-op rather than a failure.
                #
                # ⛔ THE SCAN IS NARROWED TO NOTHING, not left alone. A scan
                # still pointing at the full manifest would read the ENTIRE
                # relation to produce rows the sink then discards — so the
                # cheapest possible statement, "this dataset needs no work",
                # would be the most expensive one. This is what makes an
                # unnecessary OPTIMIZE free, and therefore what lets the
                # scheduled sweep submit without pre-checking.
                scan.manifest = manifest.subset([])
                plan[scan_id] = scan
                self._drop_order(plan, nid)
                self.record_decision(
                    "compaction",
                    f"no plan for {sink.relation_name}: {result.outcome.value} "
                    f"({result.detail})",
                )
                continue

            selected: CompactionPlan = result.plan
            positions = sorted(entry.row for entry in selected.files)

            # THE PIN. `subset` keeps the sketch vectors positionally aligned
            # with the surviving file list, which is why the file set is narrowed
            # through it rather than by rebuilding a Manifest.
            scan.manifest = manifest.subset(positions)

            # In SCAN order - the narrowed manifest's order.
            sink.retired_files = [files[row].file_path for row in positions]
            plan[scan_id] = scan
            sink.baseline_snapshot_id = scan.connector.snapshot_id
            sink.baseline_schema_id = scan.connector.schema_id
            if scan.emit_row_lineage:
                # In the order `$file` numbers the files: the whole list, before the pin.
                lineage = scan.connector.row_lineage()
                sink.row_lineage = [lineage[path] for path in scan.row_identity_files]
            # Filled for the whole pass when one of its files lacks the index, else carried.
            sink.text_indexes = [
                (source, column) for source, column in sink.text_indexes or ()
                if any(column not in entry.text_indexes_held for entry in selected.files)
            ]
            # The ordering claim the sink writes into its output files. Only a
            # sort-aware plan has one: its rows arrive through the Order node,
            # so every row group is ordered on the primary key. A brute plan's
            # rows arrive in whatever order the scan produced them, and
            # claiming otherwise would hand readers a false hint.
            sink.sorted_by = sort_column if selected.mode == "sort-aware" else None
            plan[nid] = sink

            if selected.mode == "brute":
                # A brute plan concatenates and never sorts; sorting it would be
                # wasted work on files chosen precisely because sorting them is
                # not worth it yet.
                self._drop_order(plan, nid)
            else:
                self._choose_merge(plan, nid, sink, scan, manifest, files, positions)

            self.record_decision(
                "compaction",
                f"{selected.strategy}/{selected.mode} on {sink.relation_name}: "
                f"{len(selected)} of {len(files)} files, "
                f"{selected.input_bytes >> 20} MB, -> {selected.expected_outputs} output(s), "
                f"reason {selected.reason}",
            )

        return plan

    def _select(self, sink, files, sort_column, key_ranges):
        """Selection over the relation's files.

        `OPTIMIZE TABLE x FINAL` (`sink.final`) selects one contiguous key window under
        COMPACTION_DISK_BYTES instead of one regular pass."""
        if sink.final:

            def select(members, ranges):
                return select_final_compaction_plan(
                    members, sort_column, ranges, disk_budget=config.COMPACTION_DISK_BYTES
                )
        else:

            def select(members, ranges):
                return select_compaction_plan(members, sort_column=sort_column, key_ranges=ranges)

        return select(files, key_ranges)

    def _measure_unsized_files(self, sink, scan, manifest, files) -> None:
        """Give each parquet file whose manifest row has no uncompressed size (NULL, or the
        0 the catalog's manifest encoder writes for one) the size its footer implies. Every sizing rule reads an unknown size as 0, so without this each
        pass over an Iceberg table, whose manifests record none, would select every file
        again, its own outputs included.

        A footer that cannot be read raises: a pass that guesses sizes rewrites the
        relation for nothing. A file of another format stays unknown, so it is merged into
        a parquet one, which has a size."""
        from opteryx.connectors.parquet_io.pool_reader import fetch_in_memory_sizes_many
        from opteryx.operators._operators import resolve_scan_filesystem
        from opteryx.operators._operators import scan_footer_bytes_cache

        unsized = [
            entry
            for entry, fmt in zip(files, manifest.file_formats(), strict=True)
            if not entry.uncompressed_size and str(fmt).upper() == "PARQUET"
        ]
        if not unsized:
            return
        paths = [entry.file_path for entry in unsized]
        on_disk = manifest.file_sizes()
        sizes = {entry.file_path: on_disk[entry.row] for entry in unsized if on_disk[entry.row] > 0}
        filesystem, _ = resolve_scan_filesystem(scan.connector, paths)
        measured = fetch_in_memory_sizes_many(
            filesystem, paths, sizes or None, scan_footer_bytes_cache()
        )
        for entry, size in zip(unsized, measured, strict=True):
            entry.uncompressed_size = size
        self.record_decision(
            "compaction",
            f"{len(unsized)} of {len(files)} file(s) of {sink.relation_name} sized from "
            "their footers",
        )

    def _mark_layout_debt(self, sink, scan, manifest, files) -> None:
        """Flag the parquet files compaction would write differently now
        (`CompactionFile.layout_stale`, rule D): without the per-column layout, when
        PARQUET_WRITE_NARROW_CHUNK_BYTES is on, without the current "storage" write
        profile, when the relation has a float column - the type that gains most from
        it (ALP), or without the column of a text index the relation has, which the
        rewrite fills.

        When none applies nothing is stale and no footer is read. Otherwise it is
        a batched footer acquisition over the relation's parquet files (the footer
        cache usually holds them: the scan that follows reads the same footers).
        None is a manifest fact, so this is the one place selection's inputs come
        from storage rather than the manifest.

        Fails OPEN: a footer that cannot be read leaves every file unflagged and
        says so, so a layout migration never blocks the compaction rules A-C."""
        check_layout = config.PARQUET_WRITE_NARROW_CHUNK_BYTES > 0
        check_profile = any(_holds_floats(column.column_type) for column in scan.schema.columns)
        text_indexes = [column for _, column in sink.text_indexes or ()]
        if not check_layout and not check_profile and not text_indexes:
            return
        from rugo.parquet import WRITE_PROFILE_KEY

        from opteryx.connectors.parquet_io.parquet_writer import NARROW_CHUNK_BYTES_KEY
        from opteryx.connectors.parquet_io.parquet_writer import layout_is_current
        from opteryx.connectors.parquet_io.parquet_writer import storage_profile_is_current
        from opteryx.connectors.parquet_io.pool_reader import fetch_column_stats_many
        from opteryx.connectors.parquet_io.pool_reader import fetch_footer_key_values_many
        from opteryx.operators._operators import resolve_scan_filesystem
        from opteryx.operators._operators import scan_footer_bytes_cache

        formats = list(manifest.file_formats())
        parquet = [entry for entry, fmt in zip(files, formats, strict=True)
                   if str(fmt).upper() == "PARQUET"]
        if not parquet:
            return
        paths = [entry.file_path for entry in parquet]
        sizes = {}
        for path, size in zip(manifest.get_file_paths(), manifest.file_sizes(), strict=True):
            if isinstance(size, int) and size > 0:
                sizes[path] = size
        try:
            filesystem, _ = resolve_scan_filesystem(scan.connector, paths)
            found = fetch_footer_key_values_many(
                filesystem, paths, [NARROW_CHUNK_BYTES_KEY, WRITE_PROFILE_KEY], sizes or None,
                scan_footer_bytes_cache())
            columns = (
                fetch_column_stats_many(filesystem, paths, sizes or None, scan_footer_bytes_cache())
                if text_indexes else ()
            )
        except Exception as exc:  # noqa: BLE001 - fail open, reported below
            self.record_decision(
                "compaction",
                f"layout debt not assessed on {sink.relation_name}: footers unreadable "
                f"({type(exc).__name__})",
            )
            return
        for entry, key_values in zip(parquet, found, strict=True):
            entry.layout_stale = not layout_is_current(key_values) or (
                check_profile and not storage_profile_is_current(key_values)
            )
        for entry, (rows, _, held) in zip(parquet, columns):
            held.bind_schema(text_indexes)
            # A column a file holds always has a size.
            entry.text_indexes_held = tuple(
                column for i, column in enumerate(text_indexes)
                if held.get_uncompressed_size(i) is not None
            )
            if rows and len(entry.text_indexes_held) < len(text_indexes):
                entry.layout_stale = True
        stale = sum(entry.layout_stale for entry in parquet)
        self.record_decision(
            "compaction",
            f"layout debt on {sink.relation_name}: {stale} of {len(parquet)} parquet "
            f"file(s) not written with the current "
            + " or ".join(
                ["narrow_chunk_bytes"] * check_layout + ["storage profile"] * check_profile
                + ["text index"] * bool(text_indexes)
            ),
        )

    def _choose_merge(self, plan, sink_nid, sink, scan, manifest, files, positions) -> None:
        """Merge the selected files instead of sorting them, when each is already
        sorted on the key (docs/COMPACTION_SORTED_MERGE_DESIGN.md).

        Eligible when: the ORDER BY is the one key; every selected file is parquet and
        its footer claims, in every row group, sorting on that key in the ORDER BY's
        direction and null placement; and one decoded row group per file fits
        SORTED_MERGE_BYTES. Read-ahead is 1 when two per file fit, else 0. The claim
        is not proof: the merge verifies it and fails the statement on a false one.
        Otherwise the pass sorts, and the reason is recorded."""
        from opteryx.connectors.parquet_io.pool_reader import row_group_sort_claims
        from opteryx.operators._operators import resolve_scan_filesystem
        from opteryx.operators._operators import scan_footer_bytes_cache

        order_id, order = _source_below(plan, sink_nid, LogicalPlanStepType.Order)
        name = sink.relation_name

        def sort(reason):
            self.record_decision("compaction", f"sort on {name}: {reason}")

        if order is None or len(order.order_by) != 1:
            return sort("the clustering key is not one column")
        _, ascending, nulls_first = order.order_by[0]
        column = self._sort_column(sink, scan)
        formats = list(manifest.file_formats())
        if any(str(formats[row]).upper() != "PARQUET" for row in positions):
            return sort("an input file is not parquet")
        paths = [files[row].file_path for row in positions]
        sizes = {}
        for path, size in zip(manifest.get_file_paths(), manifest.file_sizes(), strict=True):
            if isinstance(size, int) and size > 0:
                sizes[path] = size
        filesystem, _ = resolve_scan_filesystem(scan.connector, paths)
        claims = row_group_sort_claims(
            filesystem, paths, column, sizes or None, scan_footer_bytes_cache(),
            scan.connector.parquet_field_names())
        wanted = (not ascending, bool(nulls_first))
        unsorted = sum(1 for claim, _ in claims if claim != wanted)
        if unsorted:
            return sort(f"{unsorted} of {len(paths)} input file(s) not sorted on {column}")
        budget = config.SORTED_MERGE_BYTES
        if budget is None:
            budget = config._container_bytes() // 8
        resident = sum(biggest for _, biggest in claims)
        if resident > budget:
            return sort(
                f"{len(paths)} files' row groups ({resident >> 20} MB) exceed the merge "
                f"budget ({budget >> 20} MB)")
        order.sorted_merge_readahead = 1 if 2 * resident <= budget else 0
        plan[order_id] = order
        self.record_decision(
            "compaction",
            f"sorted merge on {name}: {len(paths)} files each sorted on {column}, "
            f"{resident >> 20} MB of row groups resident, read-ahead "
            f"{order.sorted_merge_readahead}, budget {budget >> 20} MB",
        )

    def _sort_column(self, sink, scan) -> Optional[str]:
        """The relation's primary sort key, or None when it has none.

        Asked of the connector, which is the same call `plan_optimize_table`
        made to emit the ORDER BY, so the column the plan sorts by and the
        column selection reasons about cannot diverge.
        """
        columns = sink.connector.cluster_by_columns(sink.relation_name)
        return columns[0] if columns else None

    def _drop_order(self, plan, sink_nid) -> None:
        """Remove the Order node feeding this sink, if there is one."""
        order_id, _ = _source_below(plan, sink_nid, LogicalPlanStepType.Order)
        if order_id is not None:
            plan.remove_node(order_id, heal=True)
