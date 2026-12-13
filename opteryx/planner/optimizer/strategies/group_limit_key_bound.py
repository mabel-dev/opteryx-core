# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Optimization Rule - Key Bound for GROUP BY / DISTINCT ... [ORDER BY k] LIMIT,
and for ORDER BY k LIMIT

Type: Heuristic (a PROOF from manifest min/max, row counts and histograms, and
      footer row groups; an estimated count never qualifies)
Goal: Read only the files, row groups and rows that can hold what a LIMIT returns

Order:
    After:  LimitElimination (a no-op LIMIT is already gone), the expression
            rewrites, and before anything touches the Scan — the proof requires a
            Scan with no predicate, limit or top-N spec.
    Before: PredicatePushdown (the `k <= T` Filter it adds is pushed to the scan),
            ManifestPruning and the reader's row-group pruning, which do the actual
            skipping.

Rewrite:
    SELECT k, COUNT(*) FROM t GROUP BY k LIMIT 10
    ->
    SELECT k, COUNT(*) FROM t WHERE k <= T GROUP BY k LIMIT 10
        -- T: a value the manifest proves at least 10 distinct keys lie at or below

    SELECT * FROM t ORDER BY k DESC LIMIT 200
    ->
    SELECT * FROM t WHERE k >= T ORDER BY k DESC LIMIT 200
        -- T: a value at least 200 non-null rows are proven to lie at or above

With no ORDER BY, ANY 10 groups are a correct answer, so the planner may choose
which. It chooses the ones a manifest can PROVE exist below a bound T, and adds
`k <= T` ahead of predicate pushdown so the ordinary manifest and row-group
pruning drop every file that cannot hold a qualifying key.

The proof. A file's min and max are values that exist in it. Collect the distinct
witness values across files; the K-th smallest (K = LIMIT + OFFSET) is T. At
least K distinct keys are <= T, so the filtered aggregate still produces >= K
groups. For integer keys a second proof competes: a file whose footers PROVE >= K
distinct values holds K keys within [min, max], so T may be that file's max
(the smaller proof wins; an estimated count never qualifies). The filter keeps EVERY row of each surviving key, so each group's
aggregates are complete - this is a choice of groups, never a partial count.

DISTINCT. A DISTINCT is a GROUP BY with no aggregates: >= K distinct values of one
DISTINCT column are >= K distinct rows, so the same proof holds for any bare column
it dedups on (its ON keys, else every column of the SELECT list below it).

ORDER BY. When the first ORDER BY key is a bare grouping/DISTINCT key k, the K rows
returned are no longer a choice: they are the K smallest (ASC) or largest (DESC)
k. The window is then ANCHORED at that end of the key space - [global min, T] or
[T, global max] - so it holds the K extreme keys, and since the filter keeps every
row of every key in it, the top K (ties and later sort keys included) are inside.
Strings take ASC only (a stored max may be truncated, so it is not a witness). If
NULLs sort first the NULL group belongs in the answer but `k <= T` drops it, so the
manifest must prove the key has no NULLs.

Row groups. For an integer key on a reader that serves them
(`supports_row_group_key_bounds`), the same proof is re-run with every surviving
file's ROW GROUPS as the witnesses and the T it yields replaces the file-level T when
tighter. When the files give no window at all (a single file, or fewer than K file
witnesses) every file's row groups are the witnesses. T stays a plan-time literal, so
the row filter and the scan's row-group pruning agree on it and every kept key keeps
all of its rows.

Strings. Stored string bounds may be truncated: a stored min is a byte PREFIX p
of the true min, so the true min is < inc(p) (p with its last byte bumped) - a
real value no greater than inc(p). Only mins are used as string witnesses, and
only a prefix-free set of them (a witness that is a prefix of another could be
the same true value), so the K witnesses are distinct real values all <= the
largest inc(p). Over-capturing is fine; the rule needs "at least K", never
"exactly K".

Abandoned - quickly, and silently (no behaviour changes) - unless ALL hold:
- Limit -> Project* -> [Order -> Project*] -> AggregateAndGroup | Distinct ->
  Project* -> Scan, nothing else between; a Filter, Join, HAVING or a second
  Distinct anywhere in that chain removes rows or groups and voids "at least K
  exist".
- The aggregate has plain GROUP BY keys (no grouping sets).
- With an Order, its first key is a bare grouping/DISTINCT key.
- The Scan has no predicate, limit or top-N spec, and its manifest is
  authoritative, has no deletes, and bounds the key for EVERY file with values.
- The key is an INTEGER, TIMESTAMP, DATE or string column (floats: NaN). A temporal
  key's bounds, footer statistics and literal are all its physical integer in the
  column's own unit - the decode never rescales (the Top-N runtime boundary's
  2026-10-12 admission). DATE takes file witnesses only: a DATE column's file may
  store int64 milliseconds, which its footer statistics would carry.
- At least K distinct provable witnesses exist, and the bound really prunes a
  file or a row group.

With no ORDER BY, or NULLs sorting last, NULL keys are irrelevant: the NULL group
is simply not one of the groups chosen, and the filter excludes it.

ORDER BY k LIMIT (no aggregate; docs/TOPN_KEY_BOUND_PREDICATE_DESIGN.md). The answer
is K ROWS, so the proof counts rows, not distinct keys: T is a value at least K
non-null rows are proven to lie at or beyond, and `k >= T` (DESC) / `k <= T` (ASC)
keeps every one of them, ties included. Two proofs compete and the tighter wins:
- the manifest's (Manifest.topn_row_bound, native): a file's non-null rows all lie
  within its bounds, and a histogram bin's rows lie within the catalog's stated
  error margin of it (opteryx_catalog `_redistribute_histograms` CONTRACT);
- the footers' (`row_group_key_bounds`, integer and TIMESTAMP keys): a row group's
  non-null rows all lie within its min/max. Read only for the files that reach the
  manifest's T - the files the scan will open anyway, whose footers it then finds
  cached.
The chain is Limit -> Project* -> Order -> Project* -> Scan. Strings: DESC
takes T = a stored MIN, a prefix no greater than the true min; ASC takes T =
inc(stored MAX), since a stored max may be a prefix truncated below the true max. The filter is pushed into the scan like any other, so
manifest pruning drops the files wholly beyond T, the reader skips the row groups and
filters the rows, and the HeapSort above still makes the final cut.
"""

from bisect import bisect_left
from bisect import bisect_right

from draken.draken_native import DrakenType
from opteryx.compiled.structures.expressions import Comparison
from opteryx.compiled.structures.plan_steps import FilterStep
from opteryx.expression import NodeType
from opteryx.planner import build_literal_node
from opteryx.planner.logical_planner import LogicalPlan
from opteryx.planner.logical_planner import LogicalPlanStepType
from opteryx.planner.logical_planner import PlanStep
from opteryx.types.logical_type import LogicalCategory

from .optimization_strategy import OptimizationStrategy
from .optimization_strategy import OptimizerContext

_STRING_CATEGORIES = (
    LogicalCategory.VARCHAR,
    LogicalCategory.NVARCHAR,
    LogicalCategory.VARBINARY,
)


# The value tags a manifest gives string bounds: text columns are "text", binary "bytes".
_STRING_TAGS = ("text", "bytes")


def _increment(prefix: bytes):
    """The smallest byte string greater than every string that starts with `prefix`,
    or None when there is none (all 0xFF)."""
    stripped = prefix.rstrip(b"\xff")
    if not stripped:
        return None
    return stripped[:-1] + bytes([stripped[-1] + 1])


def _integer_like(column_type) -> bool:
    """An integer, TIMESTAMP or DATE key: its bounds and literal are one integer space."""
    if column_type.category == LogicalCategory.INTEGER:
        return True
    return column_type.physical in (DrakenType.TIMESTAMP64, DrakenType.DATE32)


# Windows scored exactly by distinct files: only the best few by unit count.
_FINALISTS = 16


def _integer_window(units, k, within=None, anchor=None):
    """The best proven window ``[lower, upper]`` of an integer key, or None.

    `units` are ``(lo, hi, proven_distinct, file)`` - a file or a row group, with the
    min/max of values that EXIST in it, a distinct count its footer PROVES (0 when
    none), and the file it lives in. A window is sound when it holds at least K
    distinct keys, because the filter keeps every row of every key in it:
    - K consecutive distinct witnesses (unit mins and maxes) lie in
      [witness i, witness i+K-1] - a window from EITHER end of the key space or the
      middle, not only ``<= T``;
    - a unit whose footer proves >= K distinct values holds them in its own [lo, hi].
    The window touching the FEWEST FILES wins (then fewest units): that is the cost,
    and where witnesses cluster in a file or a layout is sorted it is far fewer than
    the K files a plain ``<= T`` reads. A unit is touched when its [lo, hi] overlaps
    the window. `within` ``(lower, upper)`` confines the search to a sub-window of an
    earlier answer (None = unbounded), which is what keeps the units seen a complete
    account of what the window touches. `anchor` "low"/"high" keeps only windows
    starting at the smallest / ending at the largest key (ORDER BY ASC / DESC).

    Returns ``(lower, upper, kept_units, kept_files)``."""
    witnesses = sorted({v for lo, hi, _p, _f in units for v in (lo, hi)})
    candidates = {(witnesses[i], witnesses[i + k - 1]) for i in range(len(witnesses) - k + 1)}
    candidates.update((lo, hi) for lo, hi, proven, _f in units if proven >= k)
    if within is not None:
        floor, ceiling = within
        candidates = {(a, b) for a, b in candidates if a >= floor and b <= ceiling}
    if anchor == "low":
        candidates = {(a, b) for a, b in candidates if a == witnesses[0]}
    elif anchor == "high":
        candidates = {(a, b) for a, b in candidates if b == witnesses[-1]}
    if not candidates:
        return None
    los = sorted(lo for lo, _hi, _p, _f in units)
    his = sorted(hi for _lo, hi, _p, _f in units)
    scored = sorted(
        ((bisect_right(los, b) - bisect_left(his, a), a, b) for a, b in candidates)
    )[:_FINALISTS]
    best = None
    for kept_units, a, b in scored:
        files = {f for lo, hi, _p, f in units if lo <= b and hi >= a}
        rank = (len(files), kept_units, b - a)
        if best is None or rank < best[0]:
            best = (rank, a, b, kept_units, len(files))
    _rank, a, b, kept_units, kept_files = best
    return a, b, kept_units, kept_files


def _string_bound(bounds, k):
    """(T, survivor_count) for a string key, or None."""
    if any(lo[0] not in _STRING_TAGS for lo, _hi in bounds):
        return None
    chosen = []
    for prefix in sorted({lo[1] for lo, _hi in bounds}):
        # sorted order: if any chosen witness is a prefix of this one, the LAST chosen is
        if chosen and prefix.startswith(chosen[-1]):
            continue
        chosen.append(prefix)
        if len(chosen) == k:
            break
    if len(chosen) < k:
        return None
    bound = _increment(chosen[-1])
    if bound is None:
        return None
    return bound, sum(1 for lo, _hi in bounds if lo[1] <= bound)


def _row_unit_bound(units, k, descending):
    """The tightest T at least k non-null rows of `units` ``(lo, hi, rows)`` are proven
    at or beyond: a unit's rows all lie within its [lo, hi]. None when they prove fewer."""
    ranked = sorted(
        ((lo if descending else hi), rows) for lo, hi, rows in units if rows is not None and rows > 0
    )
    if descending:
        ranked.reverse()
    proven = 0
    for edge, rows in ranked:
        proven += rows
        if proven >= k:
            return edge
    return None


class GroupLimitKeyBoundStrategy(OptimizationStrategy):
    """Bound the scanned keys of `GROUP BY k LIMIT n` / `ORDER BY k LIMIT n` by a proof."""

    def should_i_run(self, plan: LogicalPlan) -> bool:
        return any(
            node.limit is not None
            for _, node in plan.steps_of((LogicalPlanStepType.Limit,))
        )

    def _producer(self, plan, nid):
        ingoing = plan.ingoing_edges(nid)
        return ingoing[0][0] if len(ingoing) == 1 else None

    def _skip_projects(self, plan, nid):
        """nid, walking down through Project nodes; (nid, node) or (None, None)."""
        while nid is not None:
            node = plan[nid]
            if node is None:
                return None, None
            if node.node_type != LogicalPlanStepType.Project:
                return nid, node
            nid = self._producer(plan, nid)
        return None, None

    def _row_group_units(self, scan, manifest, name, bounds, floors, window):
        """Row-group units ``(lo, hi, proven, file)`` of the files `window` touches
        (None = every file), or None when the reader cannot describe row groups.

        A file whose row groups are not ALL described contributes its own min/max as
        one unit, as at file level. Files outside `window` are not read: a sub-window
        of it cannot touch them."""
        connector = scan.connector
        if connector is None or not connector.supports_row_group_key_bounds:
            return None
        if window is None:
            rows = list(range(len(bounds)))
        else:
            lower, upper = window
            rows = [row for row, (lo, hi) in enumerate(bounds) if lo[1] <= upper and hi[1] >= lower]
        paths = manifest.get_file_paths()
        sizes = manifest.file_sizes()
        described = connector.row_group_key_bounds(
            name, [paths[row] for row in rows], [sizes[row] for row in rows]
        )
        units = []
        for row, groups in zip(rows, described, strict=True):
            if groups is None:
                units.append((bounds[row][0][1], bounds[row][1][1], 0 if floors is None else floors[row], row))
                continue
            units.extend((lo, hi, proven, row) for lo, hi, proven, _rows in groups)
        return units

    def _integer_candidate(self, scan, manifest, name, physical, bounds, k, anchor):
        """(lower, upper, description, kept_files) for an integer key, or None.
        `lower` / `upper` is None when no file or row group sits wholly beyond it, so
        no filter is needed on that side."""
        floors = manifest.file_distinct_floors(name)
        units = [(lo[1], hi[1], 0 if floors is None else floors[row], row) for row, (lo, hi) in enumerate(bounds)]
        found = _integer_window(units, k, anchor=anchor)
        window = None if found is None else found[:2]
        text = None if found is None else f"{found[3]} of {len(bounds)} files"
        if physical not in (DrakenType.UINT64, DrakenType.DATE32):
            # no file window (a single file, or too few file witnesses): every file's
            # row groups are the witnesses
            row_groups = self._row_group_units(scan, manifest, name, bounds, floors, window)
            if row_groups is not None:
                refined = _integer_window(row_groups, k, within=window, anchor=anchor)
                if refined is not None and refined[:2] != window:
                    found, units = refined, row_groups
                    text = f"{refined[3]} of {len(bounds)} files, {refined[2]} of {len(row_groups)} row groups"
        if found is None:
            return None
        lower, upper, _kept_units, kept_files = found
        # judged against EVERY file as well as the units read: a file outside the
        # window is still a file the filter must exclude, whichever units the
        # refinement happened to read
        pruning_below = any(hi < lower for _lo, hi, _p, _f in units) or any(hi[1] < lower for _lo, hi in bounds)
        pruning_above = any(lo > upper for lo, _hi, _p, _f in units) or any(lo[1] > upper for lo, _hi in bounds)
        if not pruning_below and not pruning_above:
            return None
        return (lower if pruning_below else None), (upper if pruning_above else None), text, kept_files

    def visit(self, node: PlanStep, context: OptimizerContext) -> OptimizerContext:
        if node.node_type != LogicalPlanStepType.Limit:
            return context
        limit, offset = node.limit, node.offset
        if type(limit) is not int or limit <= 0 or (offset is not None and type(offset) is not int):
            return context
        k = limit + (offset or 0)

        plan = context.optimized_plan
        agg_nid, agg = self._skip_projects(plan, self._producer(plan, context.node_id))
        order = None
        if agg is not None and agg.node_type == LogicalPlanStepType.Order:
            order = agg
            agg_nid, agg = self._skip_projects(plan, self._producer(plan, agg_nid))
        if agg is None:
            return context
        if order is not None and agg.node_type == LogicalPlanStepType.Scan:
            return self._visit_rows(context, order, agg_nid, agg, k)
        if agg.node_type == LogicalPlanStepType.AggregateAndGroup:
            if agg.having_condition is not None or agg.grouping_sets is not None or not agg.groups:
                return context
            keys = agg.groups
        elif agg.node_type == LogicalPlanStepType.Distinct:
            if agg.on:
                keys = agg.on
            else:
                # no ON: it dedups on every column of the SELECT list directly below
                below = plan[self._producer(plan, agg_nid)]
                if below is None or below.node_type != LogicalPlanStepType.Project:
                    return context
                keys = below.columns
        else:
            return context

        anchor = None
        if order is not None:
            first, ascending, nulls_first = order.order_by[0]
            if first.node_type != NodeType.IDENTIFIER or first.schema_column is None:
                return context
            identity = first.schema_column.identity
            keys = [key for key in keys if key.schema_column is not None and key.schema_column.identity == identity]
            anchor = "low" if ascending else "high"

        scan_nid, scan = self._skip_projects(plan, self._producer(plan, agg_nid))
        if scan is None or scan.node_type != LogicalPlanStepType.Scan:
            return context
        if scan.predicates or scan.limit is not None or scan.topn_limit is not None:
            return context
        manifest = scan.manifest
        if manifest is None or not manifest.stats_are_authoritative or manifest.has_deletes():
            return context

        scan_identities = {c.identity for c in scan.schema.columns}
        best = None  # (kept files, key, lower, upper, description)
        for key in keys:
            if key.node_type != NodeType.IDENTIFIER or key.schema_column is None:
                continue
            if key.schema_column.identity not in scan_identities:
                continue
            column_type = key.schema_column.column_type
            category = column_type.category
            name = key.schema_column.name
            # NULLs first: the NULL group is in the answer and the filter would drop it
            if order is not None and nulls_first and manifest.get_total_null_count(name) != 0:
                continue
            bounds = manifest.file_value_bounds(name)
            if bounds is None:
                continue
            if _integer_like(column_type):
                if any(lo[0] != "int" or hi[0] != "int" for lo, hi in bounds):
                    continue
                found = self._integer_candidate(scan, manifest, name, column_type.physical, bounds, k, anchor)
            elif category in _STRING_CATEGORIES and anchor != "high":
                # _string_bound's `<= T` from the K smallest mins IS the low anchor
                strings = _string_bound(bounds, k)
                if strings is None or strings[1] >= len(bounds):
                    continue
                found = (None, strings[0], f"{strings[1]} of {len(bounds)} files", strings[1])
            else:
                continue
            if found is None:
                continue
            if best is None or found[3] < best[0]:
                best = (found[3], key, found[0], found[1], found[2])
        if best is None:
            return context

        _files, key, lower, upper, kept_text = best
        self._insert_bound(context, scan_nid, key, lower, upper)
        self.telemetry.increase("optimization_group_limit_key_bound")
        window = f"<= {upper}" if lower is None else f">= {lower}" if upper is None else f"in [{lower}, {upper}]"
        self.record_decision(
            "group-limit key bound",
            f"{key.schema_column.name} {window} keeps {kept_text} for {k} group(s)",
        )
        return context

    def _insert_bound(self, context, scan_nid, key, lower, upper):
        """`key >= lower` / `key <= upper` (a None side is left open) directly above the Scan."""
        for op, value in (("LtEq", upper), ("GtEq", lower)):
            if value is None:
                continue
            condition = Comparison(
                value=op,
                left=key,
                right=build_literal_node(
                    value, suggested_type=key.schema_column.column_type, plan_context=context.plan_context
                ),
                arena=context.plan_context.expressions,
            )
            filter_node = FilterStep(
                condition=condition,
                columns=[key],
                relations={key.source},
                all_relations={key.source},
            )
            context.optimized_plan.insert_node_after(filter_node, scan_nid)

    def _row_bound(self, scan, manifest, name, column_type, k, descending):
        """(T, description) for `ORDER BY name [DESC] LIMIT k` over `scan`, or None:
        at least k non-null rows proven at or beyond T, and T excluding a file or a
        row group."""
        bounds = manifest.file_value_bounds(name)
        integer = _integer_like(column_type)
        threshold = None
        proven = manifest.topn_row_bound(name, descending, k)
        if proven is not None and proven[0] == "value":
            threshold = proven[1]
        elif proven is not None and proven[0] == "file" and bounds is not None and descending:
            end = bounds[proven[1]][0]
            if end[0] in _STRING_TAGS:
                threshold = end[1]
        elif proven is not None and proven[0] == "file" and bounds is not None:
            # A stored max q may be a truncated prefix: its rows are only proven < inc(q),
            # and inc is not monotone in q ("ab" < "abc", inc "ac" > "abd"), so T is the
            # largest inc(q) over every file ranked at or before the proving one.
            edge = bounds[proven[1]][1]
            if edge[0] in _STRING_TAGS and all(hi[0] in _STRING_TAGS for _lo, hi in bounds):
                ups = [_increment(hi[1]) for _lo, hi in bounds if hi[1] <= edge[1]]
                if None not in ups:
                    threshold = max(ups)

        # footer row groups of the files that reach T (every file when there is none)
        units = None
        if integer and column_type.physical not in (DrakenType.UINT64, DrakenType.DATE32) and bounds is not None:
            if all(lo[0] == "int" and hi[0] == "int" for lo, hi in bounds):
                units = self._row_units(scan, manifest, name, bounds, threshold, descending)
        if units:
            footer_threshold = _row_unit_bound(units, k, descending)
            if footer_threshold is not None and (
                threshold is None or (footer_threshold > threshold if descending else footer_threshold < threshold)
            ):
                threshold = footer_threshold
        if threshold is None or bounds is None:
            return None

        def beyond(lo, hi):
            return hi < threshold if descending else lo > threshold

        comparable = [(lo[1], hi[1]) for lo, hi in bounds if type(lo[1]) is type(threshold) and type(hi[1]) is type(threshold)]
        if len(comparable) != len(bounds):
            return None
        dropped_files = sum(1 for lo, hi in comparable if beyond(lo, hi))
        dropped_groups = 0 if not units else sum(1 for lo, hi, _r in units if beyond(lo, hi))
        if dropped_files == 0 and dropped_groups == 0:
            return None
        text = f"keeps {len(bounds) - dropped_files} of {len(bounds)} files"
        if units:
            text += f", {len(units) - dropped_groups} of {len(units)} row groups read"
        return threshold, text

    def _row_units(self, scan, manifest, name, bounds, threshold, descending):
        """`(lo, hi, non_null_rows)` of the row groups of the files that reach
        `threshold` (all files when None), or None when the reader cannot describe
        them. A file whose row groups are not all described contributes nothing."""
        connector = scan.connector
        if connector is None or not connector.supports_row_group_key_bounds:
            return None
        rows = [
            row
            for row, (lo, hi) in enumerate(bounds)
            if threshold is None or (hi[1] >= threshold if descending else lo[1] <= threshold)
        ]
        paths = manifest.get_file_paths()
        sizes = manifest.file_sizes()
        described = connector.row_group_key_bounds(name, [paths[row] for row in rows], [sizes[row] for row in rows])
        units = []
        for groups in described:
            if groups is not None:
                units.extend((lo, hi, non_null) for lo, hi, _proven, non_null in groups)
        return units

    def _visit_rows(self, context, order, scan_nid, scan, k):
        """`ORDER BY k LIMIT n` straight over a Scan: bound the key by a row proof."""
        first, ascending, nulls_first = order.order_by[0]
        if first.node_type != NodeType.IDENTIFIER or first.schema_column is None:
            return context
        if scan.predicates or scan.limit is not None or scan.topn_limit is not None:
            return context
        connector = scan.connector
        if connector is None or not connector.supports_predicate_pushdown:
            return context
        manifest = scan.manifest
        if manifest is None or not manifest.stats_are_authoritative or manifest.has_deletes():
            return context
        if first.schema_column.identity not in {c.identity for c in scan.schema.columns}:
            return context
        column_type = first.schema_column.column_type
        if column_type is None or column_type.category == LogicalCategory.FLOAT:
            return context
        if not _integer_like(column_type) and column_type.category not in _STRING_CATEGORIES:
            return context
        name = first.schema_column.name
        # NULLs first: they are the answer, and the filter would drop them
        if nulls_first and manifest.get_total_null_count(name) != 0:
            return context
        descending = not ascending
        found = self._row_bound(scan, manifest, name, column_type, k, descending)
        if found is None:
            return context
        threshold, text = found
        self._insert_bound(
            context, scan_nid, first, threshold if descending else None, None if descending else threshold
        )
        self.telemetry.increase("optimization_topn_key_bound")
        self.record_decision(
            "top-n key bound", f"{name} {'>=' if descending else '<='} {threshold} {text} for {k} row(s)"
        )
        return context

    def complete(self, plan: LogicalPlan, context: OptimizerContext) -> LogicalPlan:
        return plan
