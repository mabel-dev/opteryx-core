# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
The plan compiler — the LAST Python before execution.

Walks a compiled physical plan and builds the native pipeline graph (``NativePlan``,
the Cython edge over the C++ ``Engine`` in ``src/cpp/engine/engine.hpp``). This is
PLANNING: every decision — pipeline decomposition, column indices, output names and
types, aggregate specs, join wiring — is made here, once, in Python. Execution is
then 100% native: ``native_plan_execute`` submits one detached native driver that
runs the whole graph and streams the terminal pipeline into a ``MorselQueue`` the
cursor drains.

There is NO fallback. A plan node (or node configuration) the native engine has no
operator for raises ``NotSupportedError`` HERE, at plan time, naming exactly what is
missing. That is the ratified cutover posture (see the ``engine_cutover_decisions``
memory): broken and honest while coverage burns down, never a silent second engine.

Special (non-relational) operations — EXPLAIN / SET / SHOW / INSERT / DDL — never
reach this module; ``managers/execution/__init__.py`` routes them to serial_engine.
"""

import threading

from draken.draken_native import DrakenType
from draken.draken_native import LogicalKind
from opteryx.compiled.platform import cpu_count  # HOST_CPU_COUNT-aware (draken/core/host_cpus.h)
from opteryx.constants import ResultType
from opteryx.exceptions import CidrAggTypeError
from opteryx.exceptions import InvalidFunctionParameterError
from opteryx.exceptions import InvalidInternalStateError
from opteryx.exceptions import MissingDependencyError
from opteryx.exceptions import NativeScanRefusedError
from opteryx.exceptions import UnsupportedSyntaxError
from opteryx.exceptions import NotSupportedError
from opteryx.exceptions import VariantKeyError
from opteryx.exceptions import compose
from opteryx.exceptions import md_code
from opteryx.exceptions import md_column
from opteryx.exceptions import md_syntax
from opteryx.expression import NodeType
from opteryx.expression import HIGHER_ORDER_FUNCTIONS
from opteryx.models import is_expression
from opteryx.models import rewrite_children
from opteryx.operators.window.helpers import FRAMED_AGGREGATE_FUNCTIONS
from opteryx.operators.window.helpers import WINDOW_FUNCTIONS
from opteryx.planner.logical_planner import LogicalPlanStepType
from opteryx.planner.reader_names import reports_written_names
from opteryx.utils.cancellation import cancellable
from opteryx.utils.cancellation import raise_if_cancelled

# Kind code -> function name, INVERTED from the single registry the plan node and the
# native sink already agree on — so an operand-type refusal here names the function the
# caller actually wrote, and a new framed aggregate cannot drift out of this mapping.
_FRAMED_KIND_NAMES = {code: name for name, code in FRAMED_AGGREGATE_FUNCTIONS.items()}
from opteryx.types.logical_type import rescale_decimal_literal as _rescale_decimal_literal
from opteryx.compiled.structures.expressions import And
from opteryx.compiled.structures.expressions import Cast
from opteryx.compiled.structures.expressions import Literal
from opteryx.compiled.structures.expressions import Function
from opteryx.compiled.structures.expressions import UnaryOperator

_QUEUE_DEPTH = 4

# Per-driver-thread engine pool cache. The engine pool is driven via
# submit_native + wait_native — and wait_native() is a POOL-GLOBAL barrier
# (BS::thread_pool::wait waits for EVERY task in the pool). That is only correct
# while a pool holds ONE query's tasks at a time, so the pool cannot be shared
# across concurrent queries. A thread-local cache preserves exactly that
# invariant: each driver thread reuses its own pool, and because a thread is
# occupied for the full duration of its query (the cursor blocks in out_q.get()
# until FINISHED), that pool only ever holds one query's tasks at a time — the
# same isolation a fresh-per-query pool gave, minus the per-query spawn/join of
# `dop` OS threads (~0.7ms at dop=16). The pool is returned to idle (not shut
# down) between queries and lives until its owning thread — or the interpreter —
# exits, when CppThreadPool.__dealloc__ joins its workers.
_engine_pool_tls = threading.local()


def _acquire_engine_pool(dop: int):
    """Return this driver thread's reusable engine pool for `dop` workers,
    constructing it on first use. Keyed by dop so a config change that alters the
    worker count yields a correctly-sized pool rather than a stale one."""
    from opteryx.compiled.thread_pool import CppThreadPool

    cache = getattr(_engine_pool_tls, "by_dop", None)
    if cache is None:
        cache = {}
        _engine_pool_tls.by_dop = cache
    pool = cache.get(dop)
    if pool is None:
        pool = CppThreadPool(dop, "engine")
        cache[dop] = pool
    return pool

_INT_TYPES = (
    DrakenType.INT8, DrakenType.INT16, DrakenType.INT32, DrakenType.INT64,
    # E33 — unsigned ints are aggregate/comparison operands the same way the
    # signed family is; the native engine's per-row read/emit paths (SUM/MIN/MAX,
    # GROUP BY / ORDER BY keys) already handle all eight widths correctly.
    DrakenType.UINT8, DrakenType.UINT16, DrakenType.UINT32, DrakenType.UINT64,
)
_NUMERIC_TYPES = _INT_TYPES + (DrakenType.FLOAT32, DrakenType.FLOAT64)


_oversubscribe_warned = False


def resolve_worker_count(requested) -> int:
    """Effective degree of parallelism. Unset/"auto" is softcoded — `max(2,
    cpu - 2, floor(0.8 * cpu))`, derived by `config.resolve_max_execution_workers` — while an
    explicit positive request is HONOURED EXACTLY (warned if oversubscribed, never
    silently reduced). DOP is a number, never a code-path selector. There is no cap
    (architect, 2026-09-23).

    `MAX_EXECUTION_WORKERS` reaches this function through the session variable; the
    defaults are read per session (see FromConfig in opteryx/variables.py), so a runtime
    change to the config attribute moves the next session."""
    from opteryx import config

    cpu = cpu_count() or 1
    if requested is None or requested <= 0:
        # Delegated, not repeated: `config.resolve_max_execution_workers` is the one
        # derivation of the auto branch, and the system-variable table applies the
        # SAME function so the row and the engine cannot disagree. Reachable only for
        # a caller with no session (EXPLAIN-only paths, direct-construction tests) —
        # a session arrives here already resolved, and re-entering as an explicit
        # positive request is idempotent.
        return config.resolve_max_execution_workers(requested)
    requested = int(requested)
    if requested > cpu:
        global _oversubscribe_warned
        if not _oversubscribe_warned:
            _oversubscribe_warned = True
            import warnings

            warnings.warn(
                f"MAX_EXECUTION_WORKERS={requested} exceeds {cpu} physical cores "
                f"(oversubscribed). Honouring the explicit request as set.",
                stacklevel=2,
            )
    return max(1, requested)


def _skene_row_group_count(manifest, file_count: int) -> int:
    """Row groups a skene scan will read — its work item count, not its file count.

    A .skene file holds up to 16 row groups and the scan claims row groups, so
    reporting the file count here would understate the work by the packing
    factor. The manifest knows because the connector reads every file's footer to
    build it (each file row's row_group_count).

    The fallback is the file count, and it is a FLOOR rather than a guess: every
    file holds at least one row group. It is only reachable from a manifest
    producer that reads no skene footer, of which there is none today — a skene
    manifest is built exactly one way (FileSystemConnector's SKENE branch).
    """
    if manifest is None:
        return file_count
    total = manifest.get_row_group_count()
    return total if total is not None else file_count


def _fold_skene_scan_facts(nplan, telemetry) -> None:
    """Copy each skene scan's RUN-TIME claim-builder numbers out of its plan:
    row-group counts into `native_scan_facts`, and the query-wide on-disk byte
    total into the `io_bytes_claimed` telemetry key.

    `scan_facts` is built during compilation, so it can only carry plan-time
    numbers. Skene's row-group skipping is decided in the Source's claim builder,
    from footer statistics the plan never reads — leaving the fact at its 0
    placeholder would report "pruned nothing" for a scan that skipped most of its
    work, which reads as the optimization not existing.

    Called once, after the driver is finished, which is what orders the Source's
    single write (inside its `call_once`) before this read. A plan whose scan never
    ran reports `row_group_counts is None` and is left alone rather than being
    stamped with a fabricated 0.
    """
    if telemetry is None:
        return
    # NOTE: no early return on an empty `plans`. A parquet-only query has no
    # skene plans at all, and the parquet fold at the bottom of this function
    # still has work to do — returning here would silently drop it.
    plans = getattr(nplan, "skene_scan_plans", None) or []

    # Query-wide physical read volume for skene, accumulated BEFORE the
    # native_scan_facts guard below: the facts dict is a per-node diagnostic and
    # may be absent, but the byte total is the figure the benchmark series
    # records and must not be suppressed by a missing diagnostic.
    #
    # `io_bytes_claimed`, NOT `io_bytes_fetched`: parquet's counter is measured
    # by the rugo IO pipeline at the point of TRANSFER, whereas skene mmaps the
    # file whole and the kernel faults pages in with no user-visible byte count.
    # This is instead the on-disk extent of the row groups the claim builder
    # claimed — what a ranged reader WOULD fetch. The two are close in spirit and
    # are not the same number, so they do not share a name and must not be summed
    # into one total. Each is comparable against its own history, not the other's.
    #
    # A plan that never ran reports None and contributes nothing, so a scan that
    # was optimized away is not stamped as having claimed 0 bytes.
    claimed = [
        value
        for value in (getattr(plan, "bytes_claimed_on_disk", None) for plan in plans)
        if value is not None
    ]
    if claimed:
        telemetry._reading["io_bytes_claimed"] = sum(claimed)

    # v3 skene reads are planned positional reads, so these are REAL counts:
    # chunk range requests, metadata requests (tail, footer, directory blocks),
    # and the bytes of both. The request count is what the column-major layout
    # exists to reduce (docs/SKENE_V3_FORMAT_DESIGN.md §12). A plan that never
    # ran reports None and contributes nothing.
    io_counts = [plan.io_counts for plan in plans if plan.io_counts is not None]
    if io_counts:
        telemetry._reading["io_skene_requests"] = sum(c[0] for c in io_counts)
        telemetry._reading["io_skene_metadata_requests"] = sum(c[1] for c in io_counts)
        telemetry._reading["io_skene_bytes_fetched"] = sum(c[2] for c in io_counts)

    # TOP-N RUNTIME BOUNDARY: how many boundaries this plan armed — recorded before
    # the facts guard below and only when non-zero, like runtime_minmax_bounds_wired,
    # so "never armed" stays distinguishable from "armed and skipped nothing".
    topn_armed = nplan.topn_boundary_scans
    if topn_armed:
        telemetry._reading["topn_runtime_boundaries_armed"] = len(topn_armed)

    facts = telemetry._reading.get("native_scan_facts")
    if not facts:
        return
    for plan in plans:
        identity = getattr(plan, "scan_identity", None)
        counts = getattr(plan, "row_group_counts", None)
        if identity is None or counts is None:
            continue
        entry = facts.get(identity)
        if entry is None:
            continue
        total, pruned = counts
        entry["row_groups_pruned"] = pruned
        # The claim builder counted the row groups it actually saw in the file
        # footers. That is a better number than the manifest's, and it is the
        # denominator `row_groups_pruned` is a fraction OF — reporting a pruned
        # count against a differently-derived total invites a nonsense ratio.
        entry["row_groups_read"] = total - pruned
        # The RUNTIME min/max join filter's share of that pruning, and ONLY its
        # marginal share: the plan-time CorrelatedFiltersStrategy already pushes
        # min/max range predicates onto this same scan, so a single number would
        # let the runtime filter take credit for what the pushed predicates were
        # already doing. Absent (not 0) when no bound was wired to this scan, so
        # "did not fire" stays distinguishable from "fired and pruned nothing".
        runtime_pruned = getattr(plan, "row_groups_pruned_at_runtime", None)
        if runtime_pruned is not None:
            entry["row_groups_pruned_runtime"] = runtime_pruned

    # READ_AVRO with a prefilter: how many batches were decoded each way (two-pass /
    # single-pass, native_avro_scan_source.hpp). Absent when no prefilter was armed or
    # the scan never ran (-1), so "not armed" stays distinguishable from "armed".
    for plan in nplan.avro_scan_plans:
        two, single = plan.two_pass_batches, plan.single_pass_batches
        entry = facts.get(plan.scan_identity)
        if entry is None or two < 0 or (two == 0 and single == 0):
            continue
        entry["avro_two_pass_batches"] = two
        entry["avro_single_pass_batches"] = single

    # An ORC scan with a prefilter: rows its second pass decoded (the other columns, for
    # the row groups holding survivors; native_orc_scan_source.hpp). Absent when no
    # prefilter was armed or the scan never ran.
    for plan in nplan.orc_scan_plans:
        entry = facts.get(plan.scan_identity)
        if entry is None:
            continue
        if plan.pass2_rows >= 0:
            entry["orc_pass2_rows"] = plan.pass2_rows
        # Stripes and row groups the WHERE's statistics tests skipped (§6.7); absent unarmed.
        if plan.stripes_pruned >= 0:
            entry["orc_stripes_pruned"] = plan.stripes_pruned
            entry["orc_row_groups_pruned"] = plan.row_groups_pruned
        # Top-N mode: rows the cut kept for pass 2 (docs/ORC_TOPN_LATE_MATERIALISATION_DESIGN.md).
        if plan.topn_kept_rows >= 0:
            entry["orc_topn_kept_rows"] = plan.topn_kept_rows

    # The parquet twin. Separate loop, not a shared one: the two plan types
    # report DIFFERENT things at compile time. A skene scan's `row_groups_pruned`
    # is unknown until the claim builder runs, so the fold above writes both
    # halves. A parquet scan's plan-time pruning is already stamped into the facts
    # by `_compile_scan` (splan.pruned_row_group_count is known before the run),
    # so the loops below only ADD each runtime mechanism's marginal share to it.
    #
    # `row_groups_read` / `parquet_rows_before_filter` are what the scan's
    # pipeline actually DECODED — not planned minus pruned. A LIMIT that halts
    # the pipeline, or a cancel, leaves planned row groups neither pruned nor
    # read; `row_groups_planned - row_groups_pruned_{runtime,topn,bloom} -
    # row_groups_read` is that unread remainder. The runtime pruning counts are
    # themselves walk-time: a unit the scan never walked to before it stopped is
    # not counted as pruned either.
    parquet_plans = getattr(nplan, "scan_plans", None)
    for plan in parquet_plans or []:
        entry = facts.get(plan.scan_identity)
        if entry is None:
            continue
        entry["row_groups_read"] = plan.row_groups_decoded
        entry["parquet_rows_before_filter"] = plan.rows_decoded
        # Runtime join KEY filter: rows tested / admitted in the decode workers.
        # Absent when no row met a key filter, so "not armed" never reads as "0 kept".
        key_filter_rows = plan.key_filter_rows
        if key_filter_rows is not None:
            entry["key_filter_rows_in"], entry["key_filter_rows_out"] = key_filter_rows
    for plan in parquet_plans or []:
        identity = getattr(plan, "scan_identity", None)
        if identity is None:
            continue
        runtime_pruned = getattr(plan, "runtime_pruned_row_groups", None)
        if runtime_pruned is None:
            # No bound was wired to this scan. Absent, not 0 — see above.
            continue
        entry = facts.get(identity)
        if entry is None:
            continue
        entry["row_groups_pruned_runtime"] = runtime_pruned
        entry["row_groups_pruned"] = entry.get("row_groups_pruned", 0) + runtime_pruned

    # The Top-N runtime boundary's share: row groups its consumer walked past
    # without submitting, counted AFTER plan-time and runtime-join pruning, so it is
    # this mechanism's marginal saving only (docs/TOPN_RUNTIME_BOUNDARY_DESIGN.md §7).
    # Present only for a scan a boundary was armed on — absent, not 0, otherwise.
    for identity, idx in topn_armed:
        entry = facts.get(identity)
        if entry is None:
            continue
        skipped = nplan.topn_boundary_skipped(idx)
        entry["row_groups_pruned_topn"] = skipped
        entry["row_groups_pruned"] = entry.get("row_groups_pruned", 0) + skipped

    # The remote bloom round's share: units the native scan walked past because a
    # landed bloom proved them empty — counted after plan-time pruning, so it is
    # this mechanism's marginal saving only. Absent (not 0) for a scan no probe was
    # planned for. Every entry of scan_plans is a NativeScanPlan.
    for plan in parquet_plans or []:
        bloom_pruned = plan.bloom_pruned_row_groups
        if bloom_pruned is None:
            continue
        entry = facts.get(plan.scan_identity)
        if entry is None:
            continue
        entry["row_groups_pruned_bloom"] = bloom_pruned
        entry["row_groups_pruned"] = entry.get("row_groups_pruned", 0) + bloom_pruned


def _and_conjuncts(node):
    """Flatten an ON tree's AND spine into its leaf conjuncts.

    Only the AND spine is walked: an OR anywhere in an ON clause is ONE leaf here,
    and — carrying no extractable equi key — is refused by the caller, which is the
    correct answer for it too.
    """
    from opteryx.expression import NodeType

    if node is None:
        return []
    if node.node_type == NodeType.AND:
        return _and_conjuncts(node.left) + _and_conjuncts(node.right)
    return [node]


# Said by CORR, MEDIAN and APPROX_PERCENTILE, which share one restriction: the sinks
# never descale DECIMAL's unscaled integer, so reading it as a raw double would
# compute the wrong numbers' statistics. One constant so the three cannot drift.
_NUMERIC_ONLY = (
    "Only numeric columns are accepted here - cast a DECIMAL column to "
    "`FLOAT64` first, for example `column::FLOAT64`"
)


def _type_name(schema_column, physical=None) -> str:
    """The reader-facing spelling of a column's type.

    `DrakenType.VARCHAR` is an internal enum's repr, and it was reaching people who
    had asked a question about their SQL. A ColumnType knows the canonical spelling
    INCLUDING any parameters (`DECIMAL(10, 2)`, `TIMESTAMP[ms]`), so it is preferred;
    the physical tag's own name is the fallback when no ColumnType is in hand.
    """
    column_type = schema_column.column_type if schema_column is not None else None
    if column_type is not None:
        # ColumnType's __str__ IS the canonical SQL type name - it delegates to
        # draken, which owns that mapping (see logical_type.py).
        return str(column_type)
    if physical is not None:
        return physical.name
    return "an unknown type"


def _residual_without_keyed_equalities(on_condition, left_relation_names,
                                       right_relation_names):
    """`on_condition` minus the Eq conjuncts that became hash-join keys, or None when
    nothing is left to check.

    The keyed equalities are decided by the key — equality downstream is 64-bit hash
    identity, which is the SAME rule a plain INNER join runs on and re-checking it
    per pair only makes nested_loop disagree with `inner` about cost, never about the
    answer.

    ⛔ Keyed-ness is re-derived per conjunct through `extract_join_fields`, the same
    function that built the key lists, rather than pattern-matched here. An Eq whose
    operand is an EXPRESSION is returned as `unkeyed` by that function and keys
    nothing, so dropping it would widen the join to the equi-only answer.
    """
    from opteryx.planner.binder.join_helpers import extract_join_fields

    remaining = []
    for conjunct in _and_conjuncts(on_condition):
        if conjunct.node_type == NodeType.COMPARISON_OPERATOR and conjunct.value == "Eq":
            left_fields, right_fields, unkeyed = extract_join_fields(
                conjunct, left_relation_names, right_relation_names
            )
            if left_fields and right_fields and not unkeyed:
                continue   # the key already decided this one
        remaining.append(conjunct)
    if not remaining:
        return None
    combined = remaining[0]
    for conjunct in remaining[1:]:
        combined = And(left=combined, right=conjunct, arena=combined.arena)
    return combined


def _live_positions(layout, live):
    """Positions of `layout` still wanted after the operator that owns `live`.

    `live` is a node's `pre_update_columns` — projection_pushdown's record of the
    active column set, snapshotted BEFORE the node's own columns are collected, so it
    never contains that operator's own working columns (join keys, ORDER BY keys,
    GROUP BY keys). That is the point: it is what survives once those columns' purpose
    is spent.

    Callers must not reach here with an empty `live`: empty means UNKNOWN, not
    "nothing is wanted", and dropping every column on an absent set would be a silent
    wrong answer. Asserted rather than defaulted, so a caller that forgets the guard
    fails loudly at plan time instead of quietly emitting nothing."""
    if not live:
        raise InvalidInternalStateError(
            "_live_positions called with an empty active-column set — empty means "
            "UNKNOWN, and the caller must keep every column rather than ask here"
        )
    return [i for i, identity in enumerate(layout) if identity in live]


# The synthetic GROUP BY ROLLUP key: which grouping set a result row belongs to, as a
# bitmask over the key list. Created by the native grouping-expand operator, so it is a
# stream identity the planner never mints and nothing below the aggregate can collide
# with. See src/cpp/engine/native_grouping_expand.hpp.
_GROUPING_ID_IDENTITY = "$grouping_id"


def _refuse_window_null_placement(order_by) -> None:
    """A window's sinks (WindowSink, FramedWindowSink, WindowTopKSink) implement only
    the default null placement — NULLS FIRST under ASC, NULLS LAST under DESC. The
    parser refuses any other placement in a written window, but a rewrite can still
    build a window from a query ORDER BY (decorrelation's ROW_NUMBER), so the sink
    boundary refuses it too rather than silently sorting NULLs the default way."""
    for _column, ascending, nulls_first in order_by:
        if bool(nulls_first) != bool(ascending):
            _unsupported(
                "NULLS FIRST/LAST other than the default in an ORDER BY evaluated as a window",
                "remove the NULLS clause, or order by an expression that maps NULL to a sentinel value",
            )


def _unsupported(what: str, remedy: str = None):
    """Refuse a query the engine cannot run, saying what and - where we know it - how.

    Reached from more than fifty gates, which makes this the most-read refusal in
    the system. It used to open with "native engine:" and close with "hard-cutover
    posture; coverage is being burned down" - a component name and a note to
    ourselves about the roadmap, neither of which is the reader's business or any
    help to them.

    `remedy` is separate from `what` so the advice is a sentence of its own rather
    than being welded onto the end of the description with a dash.
    """
    raise NotSupportedError(
        compose(
            f"{what} is not supported",
            remedy
            or "This query cannot run as written - it will need rewriting to avoid "
            "that construct",
        )
    )


_INT64_MAX = (1 << 63) - 1
_INT64_MIN = -(1 << 63)
# The Vortex two-pass scan's gates, skene's defaults (`_vortex_latmat_scan_plan`).
_VORTEX_LATMAT_MIN_DEFERRED = 8
_VORTEX_LATMAT_MAX_SELECTIVITY = 0.7


def _estimate_to_int64(value, what: str) -> int:
    """Planner estimates cross the native boundary as ``int64_t`` here.

    ``None`` means unknown and crosses as -1, the setters' sentinel. Anything
    else outside [0, INT64_MAX] is refused loudly: an estimator emitting more
    than ~9.2e18 rows (or a negative count) is always an estimator bug, never
    a real workload, and saturating it to INT64_MAX would hide the next such
    bug behind a plausible-looking plan. Before this guard, a 3.6e19 estimate
    (TPC-DS Q54, DNF selectivity) died in the setter's implicit coercion with
    a bare OverflowError naming neither the operator nor the number.
    """
    if value is None:
        return -1
    estimate = int(value)
    if estimate < 0 or estimate > _INT64_MAX:
        raise InvalidInternalStateError(
            compose(
                f"The planner's {what} is {md_code(estimate)}, which is "
                "outside the signed 64-bit range the engine carries estimates in",
                "An estimate this size is always a cost-estimator bug, never a "
                "real workload - the estimator needs fixing, not the query",
            )
        )
    return estimate


# Physical types the native scan reads through its plain "int" kind: every integer
# width and signedness, plus TIME32/TIME64 (parquet TIME binds to a TIME64 schema
# type but decodes as a plain int stream; `_time_coerce` has the native Source
# rescale and retag it TIME64).
_INT_KIND_TYPES = frozenset((
    DrakenType.INT8, DrakenType.INT16, DrakenType.INT32, DrakenType.INT64,
    DrakenType.UINT8, DrakenType.UINT16, DrakenType.UINT32, DrakenType.UINT64,
    DrakenType.TIME32, DrakenType.TIME64,
))


def _physical_type(schema_column):
    ct = schema_column.column_type if schema_column is not None else None
    return ct.physical if ct is not None else None


def _computed_array_subexpression(node, _depth=0):
    """The first COMPUTED (non-column, non-literal) ARRAY sub-expression in `node`,
    or None.

    An ARRAY's elements hang off the column owner, not off the 40-byte
    DrakenVector, so every element-reading op resolves them by column identity
    against the morsel - which a mid-expression intermediate does not have. The
    compiler materializes such an operand into its own column where it can
    (_hoist_array_operands), but the hoist only runs on the WHERE and HAVING
    predicates. Everywhere else the refusal stands, and the ARRAY is the reason -
    so name it, and name the rewrite that gives it the column it needs.
    """
    if node is None or _depth > 32:
        return None
    if node.node_type not in (
        NodeType.IDENTIFIER, NodeType.EVALUATED, NodeType.AGGREGATOR, NodeType.LITERAL
    ):
        sc = node.schema_column
        if sc is not None and _physical_type(sc) == DrakenType.ARRAY:
            return node
    for child in node.children():
        found = _computed_array_subexpression(child, _depth + 1)
        if found is not None:
            return found
    return None


def _predicate_remedy(expr):
    """The rewrite for a refused predicate, when we know one; None for the default.

    Only the computed-ARRAY case is answered here, because it is the only one where
    a mechanical rewrite is always available AND always equivalent: project the
    array in a subquery, filter outside it."""
    from opteryx.expression.formatter import format_expression

    array_node = _computed_array_subexpression(expr)
    if array_node is None:
        return None
    rendered = format_expression(array_node)
    return (
        f"{md_code(rendered)} builds an array mid-expression, and array element "
        "tests need it as a column. Project it in a subquery and filter outside "
        f"that subquery: {md_code(f'SELECT * FROM (SELECT *, {rendered} AS keys FROM ...) AS s WHERE ...')}"
    )


def _logical_tuple(ct):
    """(kind, unit, precision, scale, dimension) ints for a ColumnType's descriptor,
    or None when the type carries no logical type — same shape NativePlan's native
    calls (e.g. add_expr_project) already accept, so callers pass it straight through."""
    if ct is None or ct.logical is None:
        return None
    lg = ct.logical
    return (int(lg.kind.value), int(getattr(lg.unit, "value", 0)),
            int(lg.precision), int(lg.scale), int(getattr(lg, "dimension", 0) or 0))


def _scan_path_names(scan):
    """{column identity: path name} for the VARIANT paths pushed into this scan
    (ParquetVariantExtractionStrategy), {} when it has none. rugo is asked for such a
    column by that name - `data->'commit'->>'collection'` - not by the column's own."""
    step = scan.step
    if step.node_type not in (LogicalPlanStepType.FunctionDataset, LogicalPlanStepType.Scan):
        return {}
    return step.parquet_physical_by_identity or {}


def _reads_row_id(scan):
    """True when the scan reads `$row_id` (constants/row_identity)."""
    from opteryx.constants.row_identity import ROW_ID

    return any(c.schema_column is not None and c.schema_column.name == ROW_ID for c in scan.columns)


def _null_fill_type(sc):
    """(DrakenType int, logical tuple or None) of the all-NULL column the native parquet
    Source emits for `sc` from a file that does not hold it — the type it emits for
    `sc` from a file that does (see `_classify_scan_columns`) — or None when that type
    is the FILE's, not the schema's, so no fill can be typed without a file to read: an
    ARRAY whose element type the schema does not resolve. An ARRAY with a resolved
    element chain is filled with typed all-NULL rows built from it (the element chain
    rides with the fill)."""
    pt = _physical_type(sc)
    if pt is None:
        return None
    if pt == DrakenType.ARRAY:
        if not _element_chain(sc.column_type):
            return None
        return pt.value, _logical_tuple(sc.column_type)
    return pt.value, _logical_tuple(sc.column_type)


def _absent_values(connector, files, columns):
    """(values, value_of) for the native scans: what the rows of each of `files` hold in
    each of `columns` ((name, ColumnType)) when the file leaves the column out. `values` has
    one column of one row per distinct value, and `value_of[file][column]` is its index, or
    -1 for NULL."""
    from draken.interop.vector_sequence import vector_from_sequence
    from draken.morsels.morsel import Morsel

    held = {} if connector is None else connector.absent_column_values([name for name, _ in columns])
    vectors = []
    index: dict = {}
    value_of = [[-1] * len(columns) for _ in files]
    for k, (name, column_type) in enumerate(columns):
        by_file = held.get(name)
        if by_file is None:
            continue
        for f, path in enumerate(files):
            value = by_file.get(path)
            if value is None:
                continue
            # By its text: 0.0 equals -0.0, and NaN does not equal itself.
            key = (k, repr(value))
            if key not in index:
                index[key] = len(vectors)
                vectors.append(
                    vector_from_sequence([value], column_type.physical, column_type.logical))
            value_of[f][k] = index[key]
    return Morsel.from_vectors([str(i) for i in range(len(vectors))], vectors), value_of


def _empty_total(step, emitted, ordinals):
    """The rows GROUP BY ROLLUP answers over no input: one per grouping set that names no
    key (`ordinals`), with NULL keys, zero counts and every other aggregate NULL.
    `emitted` is the sink's output identities, in order."""
    from draken.interop.vector_sequence import vector_from_sequence
    from draken.morsels.morsel import Morsel

    types = {c.schema_column.identity: c.schema_column.column_type for c in step.groups}
    counts = set()
    for agg in step.aggregates:
        types[agg.schema_column.identity] = agg.schema_column.column_type
        if agg.value in ("COUNT", "APPROX_COUNT_DISTINCT"):
            counts.add(agg.schema_column.identity)
    vectors = []
    for identity in emitted:
        if identity == _GROUPING_ID_IDENTITY:
            vectors.append(vector_from_sequence(ordinals, DrakenType.INT64))
            continue
        column_type = types[identity]
        value = 0 if identity in counts else None
        vectors.append(vector_from_sequence(
            [value] * len(ordinals), column_type.physical, column_type.logical))
    return Morsel.from_vectors(list(emitted), vectors)


def _element_chain(ct):
    """An ARRAY ColumnType's element subtree, flattened for the native wire.

    SIX ints per nesting level — (physical type, kind, unit, precision, scale,
    dimension) — outermost element first, so ARRAY<VARCHAR> is one level and
    ARRAY<ARRAY<INT64>> is two. Empty for every non-ARRAY column.

    A zero-row ARRAY column is only well-formed with a child vector (buffers.h /
    vector_owner.h), and gather_rows builds one even when every row it is asked for
    is NULL — an all-NULL ARRAY half still emits a typed, empty child. Without the
    element type there is nothing to type that child as, which is what made a FULL
    OUTER join with an ARRAY in the probe payload unrunnable. An unresolved element
    type yields an empty chain here and the native side fails loud on it; it is never
    guessed. See ``engine.hpp::decode_elem_chain``."""
    chain = []
    while ct is not None and ct.physical == DrakenType.ARRAY:
        ct = ct.element
        if ct is None:
            break
        lg = _logical_tuple(ct) or (0, 0, 0, 0, 0)
        chain.extend((int(ct.physical.value),) + lg)
    return chain


# WP-11 logical-coercion packing — mirrors the LC_* enum in
# src/cpp/engine/native_parquet_scan_source.hpp exactly:
#   packed = kind | (unit << 4) | (precision << 8) | (scale << 16)
_LC_DECIMAL64 = 1
_LC_DATE = 3
_LC_TIMEOFDAYSTAMP = 4
# R6: ARRAY whose ELEMENT is a TIMESTAMP — the parquet list<timestamp> leaf decodes
# as physical int64 and the IPC wire format carries no logical type, so the CHILD
# vector needs the same unit-carrying retag the scalar case gets.
_LC_ARRAY_TIMESTAMP = 5
# IPV4 refines UINT32 rather than completing a parameterized physical type, so the
# wire carries a plain unsigned integer and nothing in the footer says "address".
# Without this retag a catalog-declared IPV4 column reaches execution as bare
# UINT32: it renders as an integer instead of dotted-decimal, and CIDR_AGG — which
# requires the descriptor — refuses it. See logical_type.h on why IPV4 is
# nonetheless carried rather than treated as droppable.
_LC_IPV4 = 6
# (Named TIMEOFDAY because <locale.h> defines LC_TIME as a macro / enum.)
# Parquet TIME: retagged TIME64 + LogicalKind.TIME, microseconds. The file stores
# ms / us / ns per file, so the native scan rescales from the file's own footer
# unit -- see ColumnOut::time_unit.
_LC_TIMEOFDAY = 7
# A parquet FINITE_VECTOR(n) of FLOAT16 -> VECTOR_FP16. The declared n rides bits
# [8:31] (no unit / precision / scale); the native decoder refuses a file whose own
# dimension differs (native_parquet_scan_source.hpp).
_LC_VECTOR_FP16 = 8
# Members of the three widening ladders (signed int / unsigned int / float). A
# declared type outside these is never a widening target — see `_widen_target`.
_WIDENABLE_PHYSICAL = frozenset((
    DrakenType.INT8, DrakenType.INT16, DrakenType.INT32, DrakenType.INT64,
    DrakenType.UINT8, DrakenType.UINT16, DrakenType.UINT32, DrakenType.UINT64,
    DrakenType.FLOAT32, DrakenType.FLOAT64,
))
# TimestampUnit enum-name → draken unit code (matches logical_type.h TimestampUnit).
_TS_UNIT_TO_INT = {"SECONDS": 0, "MILLISECONDS": 1, "MICROSECONDS": 2, "NANOSECONDS": 3}


def _ipv4_coerce(sc, pt):
    """Packed IPV4 retag for an integer read-set column (0 = none).

    Separate from `_wp11_logical_coerce` because an IPv4 column takes the ORDINARY
    int decode path — its footer annotation is `uint32`, and the native scan gate
    admits it as kind "int". Only the descriptor is added; the physical tag,
    width and decode are untouched."""
    if pt != DrakenType.UINT32:
        return 0
    ct = sc.column_type
    lg = ct.logical if ct is not None else None
    if lg is None or lg.kind != LogicalKind.IPV4:
        return 0
    return _LC_IPV4


def _time_coerce(sc, pt):
    """Packed TIME retag for a parquet TIME read-set column (0 = none).

    A TIME column takes the ordinary int decode path (the footer gate admits the
    `time[...]` annotation as kind "int"); the native Source then rescales the stored
    integers from the file's unit to microseconds and attaches the TIME descriptor."""
    if pt != DrakenType.TIME64:
        return 0
    return _LC_TIMEOFDAY


def _widen_target(sc, pt):
    """The declared numeric width the native Source should widen this column to
    (0 = no widening for it).

    A file may store a column NARROWER than the relation's schema declares — a
    legal schema evolution, and exactly what `ALTER COLUMN ... TYPE` leaves
    behind, since it rewrites no data. Uncoerced, those files' vectors reach the
    engine at the stored width and the first operation that has to put two files'
    columns together fails ("concat: all inputs must share one type").

    Only the TARGET is sent. Whether a given (stored, declared) pair is a legal
    widening is re-decided in the Source against the width that actually decoded
    — the plan cannot know it, since it varies per file. The policy both sides
    implement is `is_legal_widen`, the same predicate `ALTER COLUMN ... TYPE` is
    checked against: strictly up one ladder (signed int / unsigned int / float).

    0 for a column carrying a logical descriptor (DECIMAL, temporal, IPv4): the
    descriptor does not survive a width cast, which is why `is_legal_widen`
    refuses those too, and it is the same reasoning as the IPv4 decode guard."""
    if pt is None:
        return 0
    ct = sc.column_type
    if ct is None or ct.logical is not None:
        return 0
    if pt not in _WIDENABLE_PHYSICAL:
        return 0
    return pt.value


def _wp11_unit(sc):
    """draken unit code (0=s,1=ms,2=us,3=ns) for a TIMESTAMP read-set column, from
    its schema logical unit; defaults to microseconds."""
    ct = sc.column_type
    lg = ct.logical if ct is not None else None
    if lg is None or lg.unit is None:
        return 2
    return _TS_UNIT_TO_INT.get(lg.unit.name, 2)


def _r6_array_element_coerce(sc):
    """R6: packed logical-coercion for an ARRAY read-set column (0 = none).

    The ONLY element coercion the scan performs is ARRAY<TIMESTAMP>: the INT64
    leaf is retagged to TIMESTAMP64 with the ELEMENT's unit, because parquet stores
    a list<timestamp> leaf as physical int64 and the IPC list format carries no
    logical type. Every other element type (including ARRAY<DATE>, left as its raw
    int32 leaf) passes through untouched."""
    ct = sc.column_type
    element = ct.element if ct is not None else None
    if element is None or element.physical != DrakenType.TIMESTAMP64:
        return 0
    lg = element.logical
    unit = 2 if lg is None or lg.unit is None else _TS_UNIT_TO_INT.get(lg.unit.name, 2)
    return _LC_ARRAY_TIMESTAMP | (unit << 4)


def _wp11_logical_coerce(sc, pt):
    """WP-11: for a DECIMAL / DATE / TIMESTAMP read-set column, return
    ``(kind_str, is_int64_decimal, packed_logical_coerce)`` describing the native
    retag; return None for any other physical type, and None (fail-closed) for an
    int64-backed DECIMAL whose plan-time precision/scale is missing or out of the
    int64 range (>18) — the native decimal wire format carries no descriptor, so
    without a valid plan-time precision/scale the scan is refused.

    Parquet TIME is NOT handled here: it reaches the ordinary int path (see
    native_scan_rejection's "int" footer branch, which admits a time-annotated int
    column) and is retagged by `_time_coerce`.

    `kind_str` feeds native_scan_rejection's footer gate; `packed` feeds the native
    Source's build_column retag (LC_* packing)."""
    if pt == DrakenType.DATE32:
        return ("date", False, _LC_DATE)
    if pt == DrakenType.TIMESTAMP64:
        return ("timestamp", False, _LC_TIMEOFDAYSTAMP | (_wp11_unit(sc) << 4))
    if pt == DrakenType.DECIMAL:
        ct = sc.column_type
        lg = ct.logical if ct is not None else None
        if lg is None or lg.precision is None or lg.scale is None or lg.precision > 18:
            return None
        return ("decimal64", True,
                _LC_DECIMAL64 | (int(lg.precision) << 8) | (int(lg.scale) << 16))
    if pt == DrakenType.DECIMAL128:
        # Self-describing: rugo fills ColumnOut.dec_precision/dec_scale from the
        # footer, and build_column attaches the descriptor from those — no packing.
        return ("decimal128", False, 0)
    return None


def _keys_alike(left_ct, right_ct):
    """Do two key types hash equal values alike, and (an ASOF match column) order them
    alike? One physical type, and for DECIMAL one scale and for TIMESTAMP one unit: both
    read the raw integer."""
    if left_ct.physical != right_ct.physical:
        return False
    if left_ct.physical == DrakenType.TIMESTAMP64:
        return left_ct.logical.unit == right_ct.logical.unit
    if left_ct.physical not in (DrakenType.DECIMAL, DrakenType.DECIMAL128):
        return True
    return left_ct.logical.scale == right_ct.logical.scale


def _timestamp_key_type(left_ct, right_ct):
    """The TIMESTAMP two TIMESTAMP keys, or a TIMESTAMP and a DATE, are compared in; None
    for any other pair. The finer unit: the coarser would truncate, and match instants
    that differ. A DATE is midnight of its day, exact in every unit."""
    from opteryx.types.logical_type import TIMESTAMP

    physicals = {left_ct.physical, right_ct.physical}
    if physicals not in ({DrakenType.TIMESTAMP64}, {DrakenType.TIMESTAMP64, DrakenType.DATE32}):
        return None
    units = [ct.logical.unit for ct in (left_ct, right_ct) if ct.physical == DrakenType.TIMESTAMP64]
    return TIMESTAMP(max(units, key=lambda unit: unit.value))


def _join_numeric_target_type(left_type, right_type):
    """The common type two DIFFERENT numeric join-key categories are compared in,
    or None when no coercion applies (same category, or not both numeric)."""
    from opteryx.types.logical_type import LogicalCategory, find_compatible_type

    numeric_types = (LogicalCategory.INTEGER, LogicalCategory.FLOAT, LogicalCategory.DECIMAL)
    if left_type not in numeric_types or right_type not in numeric_types:
        return None
    if left_type == right_type:
        return None
    return find_compatible_type([left_type, right_type])


def _constant_replacements(condition):
    """Find IDENTIFIER == LITERAL predicates that force a column to be constant
    in every row surviving the filter.

    Descends through AND, NESTED and DNF only — OR, NOT, function calls, etc.
    terminate the walk on that branch. Returns a list of (identity, value) pairs;
    the identity is the morsel column key."""
    preds = []
    stack = [condition]
    while stack:
        n = stack.pop()
        nt = n.node_type
        if nt == NodeType.NESTED:
            if n.centre is not None:
                stack.append(n.centre)
            continue
        if nt == NodeType.AND:
            if n.left is not None:
                stack.append(n.left)
            if n.right is not None:
                stack.append(n.right)
            continue
        if nt == NodeType.DNF:
            # Despite the name, DNF here is a flat AND-list of sub-predicates
            # (each parameter is combined via and_vector) — the planner's
            # normalized form for multi-predicate filters.
            for sub in n.parameters or []:
                if sub is not None:
                    stack.append(sub)
            continue
        if nt != NodeType.COMPARISON_OPERATOR or n.value != "Eq":
            continue
        left = n.left
        right = n.right
        if left is None or right is None:
            continue
        if left.node_type == NodeType.IDENTIFIER and right.node_type == NodeType.LITERAL:
            ident_node, lit_node = left, right
        elif right.node_type == NodeType.IDENTIFIER and left.node_type == NodeType.LITERAL:
            ident_node, lit_node = right, left
        else:
            continue
        sc = ident_node.schema_column
        if sc is None:
            continue
        if lit_node.value is None:
            continue
        preds.append((sc.identity, lit_node.value))
    return preds


# Statistics coverage (P3, docs/MANIFEST_SUM_STATISTIC_DESIGN.md §7): the
# CoverageNeed codes of src/cpp/engine/stats_coverage.hpp.
_NEED_ROWS, _NEED_VALID, _NEED_SUM, _NEED_MIN, _NEED_MAX = range(5)
# native_parquet_scan_source.hpp LC_DATE: the one decode retag coverage admits.
_LC_DATE = 3


def _coverage_aggregates(aggregates):
    """What each aggregate of an ungrouped aggregate needs from a row group its
    scan's footer statistics cover: [(aggregate identity, need, operand physical
    name | None, operand DrakenType value | None)], or None when ANY aggregate
    cannot be answered from footer statistics - then no row group is covered and
    the scan reads everything pruning keeps.

    Answerable, and only these:
      COUNT(*)            rows;
      COUNT(col)          rows - nulls (any column type);
      SUM/AVG(col)        the exact integer sum (integer columns, every width
                          and sign - the engine's own int128 arithmetic);
      MIN/MAX(col)        the bounds, where the stored bound IS the value: the
                          signed integers, UINT8/16/32 and DATE32 - never UINT64
                          (sign-biased ordinal), floats (NaN), strings (prefix
                          ordinals) or temporal types with units.
    A column carrying a logical descriptor (IPV4 over UINT32) is not a plain
    integer and is refused, as is every DISTINCT but the distinct-invariant
    MIN/MAX.
    """
    from opteryx.expression import NodeType
    from opteryx.types.logical_type import DrakenType

    summable = {
        DrakenType.INT8, DrakenType.INT16, DrakenType.INT32, DrakenType.INT64,
        DrakenType.UINT8, DrakenType.UINT16, DrakenType.UINT32, DrakenType.UINT64,
    }
    ordered = {
        DrakenType.INT8, DrakenType.INT16, DrakenType.INT32, DrakenType.INT64,
        DrakenType.UINT8, DrakenType.UINT16, DrakenType.UINT32, DrakenType.DATE32,
    }
    request = []
    for agg in aggregates:
        func = agg.value
        sc = agg.schema_column
        params = agg.parameters or []
        if sc is None or sc.identity is None or len(params) != 1:
            return None
        distinct = agg.duplicate_treatment == "Distinct"
        operand = params[0]
        if func == "COUNT" and operand.node_type == NodeType.WILDCARD:
            if distinct:
                return None
            request.append((sc.identity, _NEED_ROWS, None, None))
            continue
        if operand.node_type != NodeType.IDENTIFIER:
            return None
        column = operand.schema_column
        if column is None or not column.name or column.column_type is None:
            return None
        column_type = column.column_type
        if func == "COUNT":
            if distinct:
                return None
            request.append((sc.identity, _NEED_VALID, column.name, column_type.physical.value))
            continue
        if column_type.logical is not None:
            return None
        if func in ("SUM", "AVG"):
            if distinct or column_type.physical not in summable:
                return None
            request.append((sc.identity, _NEED_SUM, column.name, column_type.physical.value))
            continue
        if func in ("MIN", "MAX"):
            if column_type.physical not in ordered:
                return None
            need = _NEED_MIN if func == "MIN" else _NEED_MAX
            request.append((sc.identity, need, column.name, column_type.physical.value))
            continue
        return None
    return request if request else None


def _coverage_group_keys(step):
    """The GROUP BY keys a statistics seed can name (P4): [(physical name,
    DrakenType value)] in the sink's key order (_group_by_identities), or None.

    A covered row group answers ONE group only when each key column holds a
    single value throughout it, read from its bounds - so every key must be a
    bare column whose stored bound IS the value: the signed integers, UINT8/16/32
    and DATE32 (never UINT64's sign-biased ordinal, floats, strings, or a logical
    descriptor). ROLLUP/CUBE/GROUPING SETS are refused: their extra grouping-set
    key has no statistics.
    """
    from opteryx.expression import NodeType
    from opteryx.types.logical_type import DrakenType

    if step.grouping_set_identities is not None:
        return None
    single_valued = {
        DrakenType.INT8, DrakenType.INT16, DrakenType.INT32, DrakenType.INT64,
        DrakenType.UINT8, DrakenType.UINT16, DrakenType.UINT32, DrakenType.DATE32,
    }
    by_identity = {}
    for group in step.groups:
        column = group.schema_column
        if group.node_type != NodeType.IDENTIFIER or column is None or not column.name:
            return None
        column_type = column.column_type
        if column_type is None or column_type.logical is not None:
            return None
        if column_type.physical not in single_valued:
            return None
        by_identity[column.identity] = (column.name, column_type.physical.value)
    return [by_identity[identity] for identity in _group_by_identities(step)]


def _coverage_seed_partials(request, partials, specs):
    """The covered row groups' partials, one per aggregate spec in spec order:
    [(rows, valid, sum, any_extreme, min, max, operand DrakenType | None)].
    `request` = [(aggregate identity, operand type)] parallel to `partials`.
    Every spec MUST have one - its covered row groups were never read."""
    by_identity = {
        identity: (*partial, operand_type)
        for (identity, operand_type), partial in zip(request, partials)
    }
    seeded = []
    for spec in specs:
        if spec[0] not in by_identity:
            raise InvalidInternalStateError(
                f"statistics seed has no partial for aggregate {spec[0]!r}, whose "
                "covered row groups were not read")
        seeded.append(by_identity[spec[0]])
    return seeded


def _group_by_identities(step):
    """A grouped aggregate's key identities: its GROUP BY expressions' identities,
    duplicates removed, in GROUP BY order. The native sink keys on them in this
    order, and GROUPING SETS masks number their bits by it."""
    return list(dict.fromkeys(group.schema_column.identity for group in step.groups))


def _grouping_set_masks(step, group_cols):
    """GROUP BY ROLLUP(...): one bitmask per grouping set over `group_cols`, bit k
    SET meaning key k is rolled up (NULL) in that set. None for a plain GROUP BY.

    The binder resolved the sets to key IDENTITIES. A key a set does not name is
    rolled up — including a key the set named that de-duplication collapsed away,
    which is why membership is tested by identity and not by position."""
    grouping_sets = step.grouping_set_identities
    if grouping_sets is None:
        return None
    masks = []
    for one_set in grouping_sets:
        named = set(one_set)
        masks.append(
            sum(
                1 << position
                for position, identity in enumerate(group_cols)
                if identity not in named
            )
        )
    return masks


def _distinct_on_identities(step):
    """DISTINCT ON's key identities, or None for a plain DISTINCT (every column)."""
    if not step.on:
        return None
    return [expression.schema_column.identity for expression in step.on]


# dtype -> (draken_native constant builder, lowest, highest literal it can hold).
_CONST_INTEGER_BUILDERS = {
    DrakenType.INT8: ("vector_int8_from_constant", -(1 << 7), (1 << 7) - 1),
    DrakenType.INT16: ("vector_int16_from_constant", -(1 << 15), (1 << 15) - 1),
    DrakenType.INT32: ("vector_int32_from_constant", -(1 << 31), (1 << 31) - 1),
    DrakenType.INT64: ("vector_from_constant", -(1 << 63), (1 << 63) - 1),
    DrakenType.UINT8: ("vector_uint8_from_constant", 0, (1 << 8) - 1),
    DrakenType.UINT16: ("vector_uint16_from_constant", 0, (1 << 16) - 1),
    DrakenType.UINT32: ("vector_uint32_from_constant", 0, (1 << 32) - 1),
    DrakenType.UINT64: ("vector_uint64_from_constant", 0, (1 << 64) - 1),
}


def _const_scalar_vector(dtype, value):
    """Build a length-1 constant-encoded Vector for an `IDENTIFIER = LITERAL`
    const-replacement column (see the FilterNode branch below). Returns None for a
    dtype/value combination this can't safely represent (temporal, decimal, a
    literal Python type that doesn't map onto dtype, etc.) — the caller skips the
    broadcast optimization for that column and it takes the ordinary gather path.

    Mirrors opteryx/operators/filter/filter.pyx's `_build_constant_vector_for_type`
    (same dispatch, same supported-type set) — that Cython copy is unreachable from
    the native engine's execution path (FilterNode.push is never called; only its
    plan-time attributes are read here), so this is deliberately NOT a shared
    import across the two — see the engine-cutover note this function was added
    alongside."""
    import draken.draken_native as _draken_native
    from draken.vectors.vector import Vector

    if dtype == DrakenType.BOOL:
        if not isinstance(value, bool):
            return None
        return Vector(_draken_native.vector_from_bool_constant(value, 1))
    integer = _CONST_INTEGER_BUILDERS.get(dtype)
    if integer is not None:
        # Every integer width, signed and unsigned: columns carry their REAL width
        # (a small id is INT8), so keying on INT64 alone silently disabled the
        # optimization for them. A literal outside the column's range can match no
        # row; it takes the ordinary path rather than being wrapped to fit.
        builder, low, high = integer
        if isinstance(value, bool) or not isinstance(value, int) or not low <= value <= high:
            return None
        return Vector(getattr(_draken_native, builder)(value, 1))
    if dtype == DrakenType.FLOAT64:
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return None
        return Vector(_draken_native.vector_float64_from_constant(float(value), 1))
    if dtype in (DrakenType.VARCHAR, DrakenType.NVARCHAR):
        if not isinstance(value, (str, bytes)):
            return None
        if isinstance(value, str):
            value = value.encode("utf-8")
        if dtype == DrakenType.NVARCHAR:
            return Vector(_draken_native.vector_nvarchar_from_constant(value, 1))
        return Vector(_draken_native.vector_varchar_from_constant(value, 1))
    if dtype == DrakenType.VARBINARY:
        if not isinstance(value, (str, bytes)):
            return None
        if isinstance(value, str):
            value = value.encode()
        return Vector(_draken_native.vector_varbinary_from_constant(value, 1))
    return None


class _Compiler:
    def __init__(self, plan, nplan, pool=None, warnings=None):
        self.plan = plan
        self.nplan = nplan
        # Things the person running the query should be told (collected at compile
        # time, where there is no telemetry; execute_native passes them on).
        self.warnings = warnings if warnings is not None else []
        # The query's PlanContext, carried by the physical plan: every column the
        # compiler mints goes in the same table planning used.
        self.plan_context = plan.plan_context
        # Gap #3 Phase 2b: the query's exec CppThreadPool, if constructed early
        # enough to be available at scan-compile time (see compile_to_native /
        # execute_native). Forwarded to open_native_scan_plan so the scan's decode
        # pool is SHARED with execution instead of a second, uncoordinated pool.
        # None is a fully supported value — every scan-opening call site falls back
        # to its own self-constructed pool, unchanged behaviour (EXPLAIN, tests that
        # compile a plan directly, any caller outside execute_native).
        self._pool = pool
        # True while compiling a recursive CTE's TERM: its pipelines are re-run pass after
        # pass by the engine's fixpoint loop, which a UNION inside it must not interleave
        # with, so its legs are not declared concurrent (see the UnionNode arm).
        self._in_recursive_term = False
        # Stream column types by identity (physical, and the full ColumnType), filled
        # as columns enter the layout (_remember_types, _add_computed).
        self._types: dict = {}
        self._cts: dict = {}
        self._names: dict = {}
        # E39 §8.4: identities PROVEN never NULL - a scan column declared non-null or
        # with a recorded NULL count of 0, carried only through operators that cannot
        # add a NULL (_track_non_null). A single fixed-width grouping key outside it
        # takes the 128-bit id, whose NULL id no value can have.
        self._non_null: set = set()
        # UINT64 scan columns whose statistics prove every value < 2^63 (_below_sign_bit)
        self._below_sign_bit_ids = None
        self._out_layouts: dict = {}
        # GROUP BY sinks by plan-node identity -> (sink pipeline, [aggregate output
        # identity per spec], [spec fn per spec], rows-preserving?). Read by the
        # HeapSort branch to arm the GROUP BY -> ORDER BY/LIMIT top-k fusion.
        self._groupby_sinks: dict = {}
        # Pipelines pinned to dop 1 ONLY to keep a sorted breaker's emit order (Sort,
        # HeapSort, Window, FramedWindow). A Sort/HeapSort consuming one lifts the pin
        # (_lift_order_pin); a LIMIT on one makes the order load-bearing and removes it.
        self._order_pins: set = set()
        # WP-INSTR (instrument 2): per-scan Source-type selection, keyed by scan
        # node identity: "NativeParquetScanSource" or "LatmatScanSource".
        self.scan_sources: dict = {}
        # Avro and ORC scan pipelines: p -> (emitted identities, their decoded column
        # names, the scan's row-number column), for _arm_two_pass_prefilter.
        self._two_pass_scan_columns: dict = {}
        # ORC scan pipelines: p -> (OrcScanPlan, scan), for _arm_orc_prune_terms.
        self._orc_scan_plans: dict = {}
        # WP-02: per-native-scan relocated residual filter, keyed by scan node
        # identity. When a pushed predicate is lowered to a c-native span and its
        # scan admitted natively, this carries the wiring from _native_scan_plan to
        # _compile_scan: (filter_bc, read_layout, emit_indices, emit_ids,
        # need_select). Built per execute() and discarded with the compiler — no
        # cross-query shared state.
        self._relocated_scan_filters: dict = {}
        # Range settlement: per native scan identity, the columns whose kind-6 int
        # ranges ARE the whole pushed predicate (range_conjuncts_exact), else
        # absent. _native_scan_plan -> _arm_scan_prefilter.
        self._range_settle_cols: dict = {}
        # String settlement: per native scan identity, the one column whose
        # string conjunct IS the whole pushed predicate, else absent.
        self._string_settle_cols: dict = {}
        # Per native scan identity, {column identity: the name rugo reads it by} for the
        # VARIANT paths pushed into it (`->>` and `::INT64`). _native_scan_plan ->
        # _arm_scan_prefilter, whose predicate columns are named the same way.
        self._scan_path_read_names: dict = {}
        # Row identity ($file / $ordinal, constants/row_identity.py) for a scan admitted
        # natively: its identity columns' (schema column, kind), appended by the Source
        # after the read set. _native_scan_plan -> _compile_scan, like the above.
        self._native_scan_row_identity: dict = {}
        # Projection nid -> the identity it also passes up: the stored row position an
        # ASOF build orders its ties by (_compile_asof_build).
        self._stored_position_through: dict = {}
        # scan identity -> (files, first position of each, the position column's
        # identity) for a scan asked for its rows' stored position by
        # _compile_asof_build. _native_scan_plan, _compile_scan.
        self._stored_positions: dict = {}
        # Schema evolution for a scan admitted natively: the projected columns each
        # file lacks and every projected column's declared type, for the Source to
        # fill the absent ones with NULL. _native_scan_plan -> _compile_scan.
        self._native_scan_absent: dict = {}
        # Statistics coverage (P3, docs/MANIFEST_SUM_STATISTIC_DESIGN.md §7): an
        # ungrouped aggregate directly over a scan registers what it needs by the
        # scan's identity before compiling it; the scan's plan answers the row
        # groups its footer statistics cover and leaves the seed here for the
        # aggregate to be built with.
        self._coverage_requests: dict = {}
        self._coverage_seeds: dict = {}
        # Per-native-scan plan-time facts, keyed by scan node identity
        # (row_groups_read/files_read/…), harvested into telemetry and overlaid by
        # plan_telemetry.py — the ParquetReadNode plan node never executes.
        self.scan_facts: dict = {}
        # Per-scan residual-reason code, keyed by scan node identity: the stable
        # string for WHICH `_native_scan_plan` guard declined the scan. Named in
        # the refusal `_compile_scan` raises when neither native Source admits it.
        self.scan_residual_reasons: dict = {}
        # Wall time (ns) spent inside open_native_scan_plan's cold-cache footer
        # fetch/parse, summed across every scan this compile touches. This is
        # network IO, not plan compilation — execute_native subtracts it out of
        # time_engine_compile and reports it separately (time_engine_footer_fetch)
        # so "compile" stops silently meaning "compile plus however many blobs'
        # footers were uncached."
        self.footer_fetch_ns = 0
        # Shared CTE result buffers: cte_key -> (buffer handle, body output
        # layout). Written by compile_to_native when it lowers each shared body
        # (producer pipelines, created BEFORE the main plan's so run()'s
        # creation-order execution fills every buffer before anything reads it);
        # read by the CteRefNode arm of compile_node. The dict OBJECT is shared
        # between the body compilers and the main compiler.
        self.cte_buffers: dict = {}
        # RUNTIME MIN/MAX JOIN FILTER (docs/RUNTIME_MINMAX_FILTER_DESIGN.md):
        # pipeline index -> {column identity: physical in-file name} for every
        # pipeline whose SOURCE is a native skene scan. A join uses this to ask
        # whether its probe leg bottoms out in a scan that has not started yet
        # and whose row-group statistics a bound could be tested against.
        #
        # Keyed on the PIPELINE, not the scan node, deliberately: what makes the
        # bound reachable is that the probe operator sits in the same pipeline as
        # the scan, so no breaker (aggregate, sort, CTE buffer) separates them.
        # A probe pipeline absent from this map is refused, which is also what
        # excludes a probe leg reading a shared CTE — those bodies are compiled
        # and RUN before every join build, so their scan is already finished.
        # NOT shared with the CTE body compilers (unlike cte_buffers): a body's
        # pipelines belong to a different compile and must not be wired here.
        self.skene_scan_pipelines: dict = {}
        # The parquet twin of skene_scan_pipelines: pipeline index -> (identity ->
        # physical column name, NativeScanPlan). The barrier argument is the same
        # one, and for the same reason: a probe leg with its own breaker, or one
        # reading a shared CTE, sources from a BUFFER rather than from a scan, so
        # it is simply absent from this map and refused. The NativeScanPlan rides
        # along because the Source writes its marginal-prune counter into it.
        self.parquet_scan_pipelines: dict = {}
        # pipeline index -> (identity -> decoded column index, scan identity) for every
        # one-pass native Vortex scan: what a Top-N boundary arms on (`_arm_topn_boundary`).
        self.vortex_scan_pipelines: dict = {}
        # pipeline index -> scan identity for every two-pass Vortex scan: its pass 1 is the
        # Top-N boundary's producer and consumer (`_arm_topn_boundary`).
        self.vortex_latmat_scan_pipelines: dict = {}
        # Runtime min/max join filters: resolved ONCE per compile through the
        # variable chain (default -> env -> SET), not read from `config` at each
        # decision, so a `SET disable_runtime_minmax_join_filter` on this session
        # actually takes effect and `SHOW VARIABLES` cannot advertise a value the
        # compiler is not using. Every plan node shares one QueryProperties, so
        # any node's `.properties.variables` is this query's — the same lookup
        # execute_native makes for `max_execution_workers`.
        from opteryx import config as _config
        from opteryx.variables import resolve as _resolve_variable

        _first_nid = next(iter(plan.nodes()), None)
        _variables = (
            plan[_first_nid].properties.variables
            if _first_nid is not None
            else None
        )
        self.runtime_minmax_enabled: bool = not _resolve_variable(
            "disable_runtime_minmax_join_filter",
            _variables,
            _config.DISABLE_RUNTIME_MINMAX_JOIN_FILTER,
        )
        # Statistics coverage (P3): resolved through the same variable chain.
        self.statistics_coverage_enabled: bool = not _resolve_variable(
            "disable_statistics_coverage",
            _variables,
            _config.DISABLE_STATISTICS_COVERAGE,
        )
        # How many (join, key column) runtime bounds this compile armed. A
        # plan-time fact, folded into telemetry so "the filter did not fire" is
        # distinguishable from "the filter fired and pruned nothing".
        self.runtime_bounds_wired: int = 0
        # Top-N runtime boundary (docs/TOPN_RUNTIME_BOUNDARY_DESIGN.md): resolved once
        # per compile through the same variable chain, for the same reason.
        self.topn_boundary_enabled: bool = not _resolve_variable(
            "disable_topn_runtime_boundary",
            _variables,
            _config.DISABLE_TOPN_RUNTIME_BOUNDARY,
        )
        # pipeline index -> scan identity, for every two-pass latmat parquet scan.
        # The latmat twin of parquet_scan_pipelines, for the one consumer that needs
        # it: a HeapSort compiled over this pipeline can only arm the latmat
        # boundary if the pipeline's source IS that scan.
        self.latmat_scan_pipelines: dict = {}

    # ---- expression lowering ------------------------------------------------------
    # Expressions are lowered ONCE, at plan time, to the phase-9 flat bytecode whose
    # compute instructions carry C kernel fn pointers, then resolved against the
    # stream layout (column indices, bind-time literal vectors). Only all-c-native
    # programs are admitted — anything else fails loud here, before execution.

    def _rewrite_between(self, expr):
        """PLAN-TIME tree rewrite: BETWEEN(operand; lower, upper) becomes
        AND(operand >= lower, operand <= upper) (bounds' inclusivity respected).

        Delegates to the canonical `expand_between` — `lower()` applies the same
        rewrite unconditionally, so this call is only needed to run it BEFORE
        `_rewrite_decimal_compares`, which must see the expanded compares to
        rescale decimal bounds."""
        from opteryx.compiled.expression.compiled_expression import expand_between

        return expand_between(expr)

    def _rewrite_case(self, expr):
        """PLAN-TIME tree rewrite: CASE becomes a right-folded IF_THEN_ELSE chain.

        Delegates to the canonical `expand_case` — `lower()` applies the same
        rewrite unconditionally, so this call is only needed to run it BEFORE
        `_rewrite_decimal_compares`, which must see the expanded tree."""
        from opteryx.compiled.expression.compiled_expression import expand_case

        return expand_case(expr)

    def _rewrite_decimal_compares(self, expr):
        """PLAN-TIME literal rescale: `decimal_col <op> numeric_literal` becomes a
        same-type, same-scale compare by quantizing the literal to the column's
        declared scale (the raw int64 domain then orders correctly — the compare
        kernel's contract). INEXACT ordering bounds (folded double noise such as
        0.06 - 0.01 = 0.049999...) are rounded DIRECTION-AWARE — exact, because
        column values are integer multiples of 10^-scale (col >= 0.049999...
        iff unscaled >= ceil(bound * 10^scale)). Inexact Eq/NotEq are skipped
        and stay loud. DECIMAL128 columns are not rewritten (the constant would
        materialize at the int64 tier)."""
        import decimal as _dec


        if not is_expression(expr):
            return expr
        if expr.node_type == NodeType.COMPARISON_OPERATOR:
            new = None
            for a, col, lit in (("left", expr.left, expr.right), ("right", expr.right, expr.left)):
                if col is None or lit is None:
                    continue
                if lit.node_type != NodeType.LITERAL:
                    continue
                sc = col.schema_column
                ct = sc.column_type if sc is not None else None
                if (ct is None or ct.logical is None
                        or getattr(ct.physical, "name", "") != "DECIMAL"):
                    continue
                v = lit.value
                if isinstance(v, bool) or not isinstance(v, (int, float, _dec.Decimal)):
                    continue
                # `str()` first, for floats too. Python's float repr is
                # shortest-roundtrip, so it recovers the decimal the user actually
                # WROTE for a source literal, and keeps the noise for a genuinely
                # computed one:
                #
                #   typed    9.8        -> '9.8'                  (on a scale-1 gridline)
                #   computed 0.06-0.01  -> '0.049999999999999996' (not on a scale-2 one)
                #
                # Taking the exact binary rational instead made every source decimal
                # literal look inexact — `Decimal(9.8)` is 9.80000000000000071 — so the
                # direction-aware branch below fired on literals it was never meant for
                # and rounded the bound to the NEXT gridline: `gravity < 9.8` became
                # `gravity < 9.9` and returned the 9.8 row. `<` and `<=` gave identical
                # answers, and `<`/`=`/`>` over a NULL-free column summed to MORE than
                # the table (the 9.8 row landed in both `<` and `=`) — trichotomy broken.
                #
                # This does NOT weaken the folded-double case the rounding exists for:
                # that value's shortest repr is still off-gridline (see above), so the
                # branch still fires and still rounds direction-aware.
                #
                # It is a mitigation, not the root fix. Opteryx types `9.8` and `9.8e0`
                # both as FLOAT64, where the SQL standard makes the first an EXACT
                # numeric literal (DECIMAL) and only the second approximate. Fixing that
                # removes the float from this path altogether — tracked separately.
                # The rule itself lives in types/logical_type.py, shared with
                # Manifest's bound pruning — a pruner that rounded a boundary
                # literal differently from this rewrite would drop a file or row
                # group whose rows this predicate then keeps. `None` back means the
                # literal cannot be put on the column's scale gridline without
                # changing what it matches (an inexact Eq/NotEq): leave it alone
                # and let the kernel fail loud, exactly as before.
                #
                # The op passed is the effective one on the COLUMN, swapped when
                # the literal is the left operand.
                eff = expr.value if a == "left" else {
                    "Lt": "Gt", "Gt": "Lt", "LtEq": "GtEq", "GtEq": "LtEq"}.get(
                        expr.value, expr.value)
                rescaled = _rescale_decimal_literal(ct, v, eff)
                if rescaled is None:
                    continue
                # The literal need not FIT the column's declared precision:
                # `gravity DECIMAL(3,1) = 999` is a perfectly legal predicate that
                # simply matches nothing. Stamping the column's ColumnType on an
                # out-of-range literal made the constant materialiser raise
                # OverflowError("decimal: value exceeds declared precision") and
                # killed the whole query — an unrunnable predicate, not a wrong
                # answer, but still a valid query refused.
                #
                # Only SCALE carries the kernel contract (equal scale => the raw
                # int64 domain orders correctly); precision is a declared width.
                # So widen precision just enough to hold the literal and keep the
                # scale, which leaves the compare exact. Past the int64 tier's 18
                # digits we skip instead: DECIMAL128 here would break the
                # same-tier assumption this rewrite is built on (see docstring).
                _scale = int(ct.logical.scale)
                _unscaled = abs(int(rescaled.scaleb(_scale)))
                _needed_p = len(str(_unscaled))
                if _needed_p <= int(ct.logical.precision):
                    _lit_type = ct
                elif _needed_p <= 18:
                    from opteryx.types import logical_type as _lt
                    _lit_type = _lt.DECIMAL(_needed_p, _scale)
                else:
                    continue
                nl = Literal(value=rescaled, type=_lit_type, arena=self.plan_context.expressions)
                if new is None:
                    new = expr
                # The literal is the side opposite the column.
                if a == "left":
                    new = new.with_fields(right=nl)
                else:
                    new = new.with_fields(left=nl)
            return new if new is not None else expr
        return rewrite_children(expr, self._rewrite_decimal_compares)

    def _bind_precomputed_subexpressions(self, expr, layout):
        """Return `expr` with every sub-expression the stream ALREADY CARRIES replaced
        by a reference to that column, as a COPY — the caller's tree is not touched.

        A filter predicate is lowered against the layout it sits on, and a computed
        sub-expression whose identity is already IN that layout has a value there; the
        lowering has no reason to recompute it, and above an aggregate it CANNOT — the
        operands are gone. `GROUP BY UPPER(name) HAVING CASE WHEN UPPER(name) > 'A' ...`
        is the shape: `UPPER(name)` is the group key, the aggregate emits it, and the
        Filter that stayed above the Project (pushdown moves a plain compare below the
        aggregate, but not a CASE) asked to rebuild it from a `name` the aggregate had
        legitimately dropped — "references a column the stream does not carry".

        This is THE rule for "this expression is now a column" (architect ruling
        2026-09-25): the array hoist and the JSON-extraction fusion materialize an
        operand and simply grow the layout; every lowering against that layout then
        reads the column instead of recomputing it. The reference is an EVALUATED
        node — the type that lowers to BC_LOAD_COL against its own identity.

        A NEW node, never a mutation: the group key, the projection's copy of the same
        expression and this predicate can be ONE object (the logical planner shares them
        deliberately), and stamping EVALUATED onto it would tell the Project that
        computes the column to load a column that does not exist yet.

        Substituted only when the stream column is the expression's own TYPE. An
        identity in the layout is not always the same value: the binder reuses a raw
        column's identity for some casts (`EventTime::TIMESTAMP[s]`, see
        _add_computed), and loading the raw column there would answer wrongly.
        Computing is always correct, so a type mismatch just keeps the computation.

        Identifiers and already-EVALUATED nodes are left alone — they lower to a column
        load already — and so is anything not in the layout.
        """
        if not is_expression(expr):
            return expr
        if expr.node_type in (
            NodeType.IDENTIFIER, NodeType.EVALUATED, NodeType.AGGREGATOR, NodeType.LITERAL
        ):
            return expr
        sc = expr.schema_column
        if (
            sc is not None
            and sc.identity is not None
            and sc.identity in layout
            and self._stream_type_matches(sc)
        ):
            from opteryx.compiled.structures.expressions import Evaluated
            from opteryx.expression.formatter import format_expression

            return Evaluated(
                value=format_expression(expr),
                schema_column=sc,
                alias=expr.alias,
                query_column=expr.query_column,
                arena=self.plan_context.expressions,
            )

        return rewrite_children(
            expr, lambda child: self._bind_precomputed_subexpressions(child, layout)
        )

    def _stream_type_matches(self, schema_column):
        """Whether the stream's column under `schema_column.identity` carries the
        declared type (physical and logical) — unknown on either side counts as a
        match, the same test _add_computed applies to a colliding identity."""
        declared = schema_column.column_type
        if declared is None:
            return True
        stream_pt = self._layout_type(None, schema_column.identity)
        if stream_pt is not None and declared.physical is not None and declared.physical != stream_pt:
            return False
        stream_ct = self._cts.get(schema_column.identity)
        if stream_ct is not None and declared.logical is not None and stream_ct.logical is not None:
            return str(stream_ct.logical) == str(declared.logical)
        return True

    def _lower_bytecode(self, expr):
        """Lower `expr` to a `CompiledBytecode` through the standard plan-time
        rewrites (CASE→IF_THEN_ELSE, BETWEEN→compares, decimal-literal rescale).
        Does NOT gate on c-nativeness — the caller decides whether a non-c-native
        program is a hard error (`_lower_expression`) or a fail-closed signal
        (`_native_scan_plan`, WP-02)."""
        from opteryx.compiled.expression.compiled_expression import build_bytecode
        from opteryx.compiled.expression.compiled_expression import lower

        return build_bytecode(lower(
            self._rewrite_decimal_compares(self._rewrite_between(
                self._rewrite_case(expr)))))

    def _as_mask(self, expr):
        """`expr` as a filter root. A bare BOOLEAN column is a load, which may arrive
        dict- or constant-shaped, not a mask; `IS TRUE` of it is one and keeps the same
        rows. The optimizer leaves this root behind (`alias = TRUE` over a plain column,
        `NOT NOT (x IN (subquery))`)."""
        while expr.node_type == NodeType.NESTED:
            expr = expr.centre
        column = expr.schema_column
        if (
            expr.node_type in (NodeType.IDENTIFIER, NodeType.EVALUATED)
            and column.column_type is not None
            and column.column_type.physical == DrakenType.BOOL
        ):
            return UnaryOperator(
                value="IsTrue",
                centre=expr,
                schema_column=column,
                arena=self.plan_context.expressions,
            )
        return expr

    def _lower_expression(self, expr, what):
        # Every caller lowers a BOOLEAN predicate (WHERE / HAVING / nested-loop
        # `on`) that is handed to add_expr_filter. Admit exactly what the engine's
        # filter admits: bytecode_is_c_native_predicate — every op c-native AND a
        # bool-mask-final program. That is STRICTLY broader than is_all_c_native,
        # which additionally forbids BC_C_NATIVE_DESC (DECIMAL / TIMESTAMP64 cast)
        # results because it ALSO gates the GIL evaluate_c_native path, which has no
        # descriptor re-attachment point. Inside a predicate a DESC result is only
        # consumed by a compare that folds it RAW and yields a bool mask — the
        # descriptor is never surfaced — so `col::TIMESTAMP[s] >= <ts>` is safe and
        # correct here even though it is not is_all_c_native. (The engine's own
        # add_expr_filter enforces this same bytecode_is_c_native_predicate gate.)
        #
        # On refusal, name the OPERATION and the sub-expression it sits in, the way
        # the projection gate already does (_add_computed). "a filter predicate
        # outside the c-native kernel set ... it will need rewriting to avoid that
        # construct" named no construct and no rewrite, so every refusal here read
        # identically and left the reader nothing to act on.
        from opteryx.expression.formatter import format_expression
        from opteryx.operators._operators import bytecode_is_c_native_predicate
        from opteryx.operators._operators import bytecode_non_c_native_op

        bc = self._lower_bytecode(self._as_mask(expr))
        if not bytecode_is_c_native_predicate(bc):
            # The gate has two independent halves; say which one said no rather than
            # blaming an operation when the program was in fact non-bool-final.
            offending_op = bytecode_non_c_native_op(bc)
            if offending_op:
                _unsupported(
                    f"{offending_op} in {what} {md_code(format_expression(expr))}, "
                    "outside the c-native kernel set,",
                    _predicate_remedy(expr),
                )
            _unsupported(
                f"{what} that does not produce a true/false result "
                f"({md_code(format_expression(expr))})",
                f"Wrap it as {md_code('<expression> IS TRUE')} to make the "
                "true/false test explicit",
            )
        return bc

    def _lower_scan_predicate(self, predicates):
        """Lower a scan-PUSHED predicate — the ONE admission point for the
        plans that consume one (`_native_scan_plan`'s relocated ExprFilter and both
        latmat pass-1 spans).

        Those gate c-nativeness themselves and DECLINE to a broader path when
        it fails — that is a routing decision, not a refusal. Bool-finalness is not
        routable: every path that consumes a predicate needs a mask, so a program
        that does not end in one is unrunnable everywhere and belongs to the user as
        a refusal here. It used to reach `add_expr_filter`, which re-tested the same
        thing and raised a raw ValueError saying the compiler should have rejected it
        earlier — or, on the latmat path, reached `_ensure_dense_bitmap_c`, which
        reads a non-mask result's bytes AS a bitmap and answers wrongly in silence.

        What lands here is NOT a non-boolean WHERE clause — `visit_filter` already
        refuses those by declared type, naming the expression. It is an expression
        the binder typed BOOLEAN whose final opcode is not one of the recognised mask
        producers, i.e. a bool-returning kernel not yet marked BC_RESULT_WRAP_AS_BOOL
        (COALESCE/IFNULL over BOOLEAN branches, today). `IS TRUE` over the same
        expression is a real remedy — it appends a BC_UNARY_OP, which IS a mask — so
        the message offers it, but as an instruction rather than as a rewritten
        query: `format_expression` renders the plan's spelling, not the user's (the
        pushed predicate is post-rewrite, so a COALESCE comes back as an IFNULL), and
        that is fine for locating the clause but not for pasting back in."""
        from opteryx.expression import format_expression
        from opteryx.operators._operators import bytecode_is_bool_final

        root = self._compose_predicate_nodes(predicates)
        bc = self._lower_bytecode(self._as_mask(root))
        if not bytecode_is_bool_final(bc):
            _unsupported(
                f"filtering on {md_code(format_expression(root))} directly",
                "Make the condition explicit - compare the expression, or add "
                f"{md_code('IS TRUE')} to it",
            )
        return bc

    def _compose_predicate_nodes(self, predicates):
        """AND-compose a list of pushed predicate nodes into one right-leaning tree.

        The SOLE composer for a pushed predicate: every consumer lowers this same
        tree through `_lower_scan_predicate`. The scan used to re-compose and re-lower
        the predicate itself at execute() time, skipping the rewrite chain — which
        silently returned wrong rows for off-scale decimal compares. `predicates`
        is non-empty (the caller guards)."""
        from opteryx.expression.formatter import ExpressionColumn
        from opteryx.types import logical_type as _lt

        columns = self.plan_context.columns
        nodes = [p.copy() for p in predicates if p is not None]
        root = nodes.pop()
        while nodes:
            right = nodes.pop()
            root = And(
                left=root,
                right=right,
                schema_column=columns.computed(ExpressionColumn, "", column_type=_lt.BOOLEAN),
                arena=self.plan_context.expressions,
            )
        return root

    def _resolve_const_replacements(self, condition, layout):
        """Resolve a filter condition's `IDENTIFIER = LITERAL` const-replacements
        (see `_constant_replacements`) against this pipeline's layout.

        Returns parallel (const_col_idx, const_scalar_vecs) lists for
        NativePlan.add_expr_filter: a column proven constant on every surviving row
        is broadcast O(1) from the scalar Vector instead of being gathered and
        discarded. A replacement is skipped (falls through to the ordinary gather,
        same answer, just without the optimization) when its column isn't in this
        layout or `_const_scalar_vector` doesn't support the concrete
        type/literal combination (temporal, decimal, etc.)."""
        replacements = _constant_replacements(condition)
        if not replacements:
            return [], []
        const_col_idx = []
        const_scalar_vecs = []
        for identity, value in replacements:
            if identity not in layout:
                continue
            dtype = self._layout_type(None, identity)
            if dtype is None:
                continue
            vec = _const_scalar_vector(dtype, value)
            if vec is None:
                continue
            const_col_idx.append(layout.index(identity))
            const_scalar_vecs.append(vec)
        return const_col_idx, const_scalar_vecs

    # Functions that CONSUME an ARRAY operand. SORT/GREATEST/LEAST read it
    # element-wise and need the child vector; LENGTH reads only the offsets. Both
    # still require a COLUMN operand — see _hoist_array_operands for why the second
    # case is not an exception.
    _ARRAY_CONSUMING_FNS = {"SORT", "GREATEST", "LEAST", "LENGTH"}

    # Comparison operators that CONSUME an ARRAY operand element-wise, mapped to the
    # side that operand sits on. Side-specific by necessity, not tidiness: `@>`/`@>>`
    # carry an ARRAY-typed *literal* needle set on the right, so a both-sides probe
    # would hoist that literal into a column and destroy the bind-time
    # membership-blob lowering it is supposed to feed.
    #
    #   AnyOp* / AllOp*    `item <op> ANY(arr)` — array on the RIGHT.
    #   AtArrow            `arr @> (…)`  contains-any; array on the LEFT.
    #   ArrayContainsAll   `arr @>> (…)` contains-all; array on the LEFT.
    _ARRAY_CONSUMING_COMPARISONS = {
        **{
            f"{quantifier}{comparison}": "right"
            for quantifier in ("AnyOp", "AllOp")
            for comparison in ("Eq", "NotEq", "Lt", "LtEq", "Gt", "GtEq")
        },
        "AtArrow": "left",
        "ArrayContainsAll": "left",
    }

    def _hoist_array_operands(self, p, eval_nodes, layout):
        """Materialize a COMPUTED ARRAY operand into its own ExprProject column, then
        point the consuming op at that column. Covers SORT/GREATEST/LEAST/LENGTH, the
        `arr[i]` subscript, and the containment comparisons (`= ANY`, `@>`, `@>>`).

        Two independent reasons an ARRAY operand must be a column, not an intermediate:

        1. Element access. An ARRAY's elements hang off the column owner's
           child_owner, not off the 40-byte DrakenVector, so the VM resolves them by
           column identity against the morsel (cxx_column_child_vec). An arena
           intermediate has neither identity nor owner, so there is nothing to
           resolve — hence the bind-time gate demanding a plain column.

        2. Child ownership, which binds even LENGTH (whose kernel needs no child).
           c_execute_dv_inner carries a produced ARRAY's element vector out in a
           SINGLE out_child slot, on the standing invariant that an ARRAY is only ever
           a program's FINAL result (evaluation.pyx). Compiling LENGTH(SPLIT(x)) as one
           program breaks that: SPLIT sets out_child, LENGTH then returns INT64, and
           the stale child gets adopted onto an INT64 column. Splitting the program in
           two restores the invariant exactly — SPLIT's ARRAY is terminal in its own
           program, and LENGTH's operand is a column.

        Projecting the inner array gives it what it lacked: an ExprProject output column
        adopts the ARRAY child (native_expression.hpp), so it is indistinguishable from a
        native ARRAY column. The operand is then flipped to EVALUATED — the node type
        that lowers to BC_LOAD_COL against its own already-bound identity.

        Same shape as _project_agg_operands, which hoists SUM(a * b) for the same
        reason: the consumer takes a column, so give it one."""
        for node_ in eval_nodes or []:
            layout = self._hoist_array_in_tree(p, node_, layout)
        return layout

    def _array_operand_of(self, node):
        """The ARRAY-typed operand this node consumes, or None if it consumes none."""
        if node.node_type == NodeType.FUNCTION:
            params = node.parameters or []
            if (node.value or "").upper() in HIGHER_ORDER_FUNCTIONS:
                # The array argument of TRANSFORM: its elements are reached through the
                # column's child, so a computed array becomes a column first.
                if params[0].node_type == NodeType.LITERAL:
                    return None
                return params[0]
            if (node.value or "").upper() == "CONCAT_WS" and len(params) == 2:
                # CONCAT_WS(separator, array). The two-string form lands here too and
                # is dropped by the caller, which hoists only ARRAY operands.
                return None if params[1].node_type == NodeType.LITERAL else params[1]
            if (node.value or "").upper() in self._ARRAY_CONSUMING_FNS and len(params) == 1:
                # A LITERAL array binds straight to the kernel (the reducer reads its
                # child off the literal); projecting it would make a constant-shaped
                # ARRAY column, which has no dense materialization.
                if params[0].node_type == NodeType.LITERAL:
                    return None
                return params[0]
            return None
        if node.node_type == NodeType.EXTRACTION_OPERATOR and node.value == "MapAccess":
            return node.left
        if node.node_type == NodeType.COMPARISON_OPERATOR:
            side = self._ARRAY_CONSUMING_COMPARISONS.get(node.value)
            if side is None:
                return None
            operand = node.left if side == "left" else node.right
            # A LITERAL array is not a per-row array and has no column to become:
            # `x = ANY([1,2,3])` lowers to draken_in_list, and a fully-literal
            # comparison constant-folds. Hoisting either would replace a bind-time
            # answer with a materialized column. Only a COMPUTED array needs this.
            if operand is None or operand.node_type == NodeType.LITERAL:
                return None
            return operand
        return None

    def _hoist_array_in_tree(self, p, node, layout):
        """Depth-first: inner arrays hoist before the outer ones that read them, so
        SORT(SORT(SPLIT(x)))[0] resolves one level at a time. Returns the grown
        layout.

        `centre` is walked, not just left/right/parameters: NOT, IS NULL, IS NOT
        NULL, IS TRUE/FALSE and BitwiseNot hang their single operand off `centre`.
        Omitting it made the hoist blind to every array operand under one, so
        `WHERE SPLIT(x,'.')[0] IS NOT NULL` was refused ("a subscript ... outside
        the c-native kernel set") while the identical `= 'M'` compare ran - and
        `LENGTH(SPLIT(x,'.')) IS NOT NULL` was worse, reaching the engine and dying
        at err_op=-97 on the stale out_child this hoist exists to prevent."""
        if node is None or node.node_type == NodeType.LAMBDA:
            # A LAMBDA body runs over the element domain, not the stream: an array
            # inside it is not a stream column (docs/ARRAY_LAMBDA_DESIGN.md §8).
            return layout
        sc = node.schema_column
        if sc is not None and sc.identity is not None and sc.identity in layout:
            # Already a column in the incoming stream, at ANY depth: an aggregate
            # under post-aggregate arithmetic (`SUM(LENGTH(SPLIT(x))) + 1`), or a
            # GROUP BY ALL key re-read in the final projection (it shares the AST
            # node with the key computed pre-aggregate). Descending would chase an
            # inner ARRAY operand back to a source column the stream has already
            # dropped. Same check _add_computed's compile loop applies per node.
            return layout
        for child in node.children():
            layout = self._hoist_array_in_tree(p, child, layout)

        operand = self._array_operand_of(node)
        if operand is None:
            return layout
        if operand.node_type in (
            NodeType.IDENTIFIER, NodeType.EVALUATED, NodeType.AGGREGATOR
        ):
            return layout   # already lowers to BC_LOAD_COL — nothing to hoist
        sc = operand.schema_column
        if sc is None or sc.identity is None:
            return layout   # unbound: leave it for the gate to reject, don't guess
        if _physical_type(sc) != DrakenType.ARRAY:
            return layout   # not an array operand — LENGTH(string), str[i], and the
            # literal-array forms all land here and are unaffected

        if sc.identity not in layout:
            layout = self._add_computed(p, [operand], layout)
        # Projected under its own identity: every lowering against this layout now
        # reads it as a column (_bind_precomputed_subexpressions).
        return layout

    # `->` and `->>`. MapAccess is excluded: it is INTEGER-keyed subscripting, not a
    # JSON path, and does not go through the JSON parse this fusion exists to share.
    _JSON_EXTRACT_OPS = frozenset({"Arrow", "LongArrow"})
    _JSON_SOURCE_TYPES = frozenset({
        DrakenType.VARCHAR, DrakenType.NVARCHAR, DrakenType.VARBINARY, DrakenType.VARIANT,
    })

    def _collect_json_extractions(self, node, layout, groups):
        """Depth-first: record every `->`/`->>` whose operand is a column the stream
        already carries, keyed by that operand's identity, then by the extraction's
        own identity (two Node objects for the same expression — the WHERE copy and
        the SELECT copy — share an identity and want ONE output column between them).

        Descends into an extraction's own operand, so the inner half of a chained
        `(x -> 'a') -> 'b'` can still group with other extractions on `x`. The outer
        half is skipped this pass: its operand is not in `layout` yet."""
        if node is None:
            return
        for child in node.children():
            self._collect_json_extractions(child, layout, groups)

        if node.node_type != NodeType.EXTRACTION_OPERATOR:
            return
        if node.value not in self._JSON_EXTRACT_OPS:
            return

        left = node.left
        if left is None or left.node_type not in (
            NodeType.IDENTIFIER, NodeType.EVALUATED, NodeType.AGGREGATOR
        ):
            return   # not a plain column — nothing to share a parse against
        src_sc = left.schema_column
        if src_sc is None or src_sc.identity is None or src_sc.identity not in layout:
            return
        if _physical_type(src_sc) not in self._JSON_SOURCE_TYPES:
            return   # binder should have rejected this; don't guess, just don't fuse

        out_sc = node.schema_column
        if out_sc is None or out_sc.identity is None:
            return   # unbound — leave it for the normal path to handle or reject
        if node.right is None or node.right.value is None:
            return   # pathless — the normal lowering raises on this, not us

        groups.setdefault(src_sc.identity, {}).setdefault(
            out_sc.identity, {"nodes": [], "op": node.value, "path": node.right.value}
        )["nodes"].append(node)

    def _fuse_json_extractions(self, p, eval_nodes, layout):
        """Compute 2+ `->`/`->>` on the same column with ONE parse per row.

        Parsing dominates JSON extraction — navigation and emit are noise beside it —
        so N extractions on one column cost N parses today and barely more than one
        fused. This appends a JsonExtractMultiOperator producing all N columns, then
        rewrites each extraction node to EVALUATED so it reads its column, exactly as
        _hoist_array_operands does for ARRAY operands.

        Scope is deliberately ONE compile point: only extractions that would already
        run together, over the same rows, are fused. Nothing moves across an
        operator, so this can only ever do strictly less work — never the same
        extraction on more rows than before. Returns the grown layout."""
        groups = {}
        for node_ in eval_nodes or []:
            self._collect_json_extractions(node_, layout, groups)

        layout = list(layout)
        for src_identity, by_out in groups.items():
            fusable = [(out_id, info) for out_id, info in by_out.items()
                       if out_id not in layout]
            # Materialize whenever the fused operator replaces MORE THAN ONE parse.
            # That is two distinct paths sharing one parse of the document — and
            # ALSO a single path whose extraction appears more than once in this
            # predicate. The repeats share ONE out-identity (they are the same
            # bound expression), which is why they collapse to a single entry in
            # `by_out`, but the lowerer emits one extract instruction per textual
            # occurrence: `x->>'k' LIKE 'a%' OR x->>'k' LIKE 'b%' OR ...` costs N
            # parses per row. Counting distinct paths instead of extractions
            # skipped exactly that shape.
            extraction_count = sum(len(info["nodes"]) for _out_id, info in fusable)
            if extraction_count < 2:
                continue   # nothing to share — the normal path is fine

            from draken.ops.kernels._kernel_registry import alloc_extraction_ctx
            from opteryx.compiled.expression.compiled_expression import (
                _KernelContextWrapper,
            )

            ctx_ptrs = []
            holders = []
            names = []
            for out_id, info in fusable:
                # A collapsed chain's path is its steps as a tuple (collapse_json_chains).
                path = info["path"]
                inner = ()
                if type(path) is tuple:
                    inner, path = path[: len(path) - 1], path[len(path) - 1]
                nav = path if isinstance(path, bytes) else str(path).encode("utf-8")
                # BC_EXTR_JSON_PTR = 3 (`->`), BC_EXTR_JSON_KEY = 4 (`->>`) —
                # compiled_expression.pxd's BCExtractionOpCode. Same allocator the
                # single-extraction bind uses, so there is no second bind-time path
                # for a JSON path to be resolved by.
                sub_op = 3 if info["op"] == "Arrow" else 4
                ctx_ptr = alloc_extraction_ctx(sub_op, nav, 0, inner)
                if ctx_ptr is None:
                    raise NotSupportedError(
                        "Memory could not be allocated to read this JSON path. "
                        "Selecting fewer JSON fields in one query may let it run."
                    )
                ctx_ptrs.append(ctx_ptr)
                holders.append(_KernelContextWrapper(ctx_ptr))
                names.append(out_id)

            self.nplan.add_json_extract_multi(
                p, layout.index(src_identity), ctx_ptrs, names, holders
            )
            layout.extend(names)

            # Projected under their own identities: the predicate's lowering reads
            # them as columns (_bind_precomputed_subexpressions), the same handover a
            # materialized ARRAY operand gets.

        return layout

    def _add_computed(self, p, eval_nodes, layout):
        """Append one ExprProject per computed expression (bind order preserved —
        later programs may reference earlier outputs). DECIMAL/TIMESTAMP results
        get their plan-declared logical descriptor re-attached natively at the
        operator boundary. Returns the grown layout.

        Every computed column KEEPS its result's encoding at the projection boundary
        (architect, 2026-10-19: "keep compressed as long as possible"): a dict/constant
        result stays compressed for every downstream operator, all of which must read
        it through the uniform data[selection[i]] contract (§11). The one exception is
        an ARRAY result — the shape-preserving copy has no ARRAY path — which is
        force-densified, decided here at plan time from the declared type."""
        from opteryx.expression import should_evaluate
        from opteryx.expression.evaluator import compile_eval_nodes
        from opteryx.expression.formatter import format_expression
        from opteryx.operators._operators import bytecode_non_c_native_op
        from opteryx.operators._operators import bytecode_ops_all_c_native

        layout = self._hoist_array_operands(p, eval_nodes, layout)
        # NOT fused here — deliberately. _fuse_json_extractions is called from the
        # FilterNode path only; see the note on that call site for the measurement
        # that decided it. Fusing a PROJECTION's extractions measured SLOWER at the
        # degrees of parallelism we actually run at (+6.7% at dop 8, +8.3% at dop 16
        # over 1M rows), even though it does a quarter of the parsing: the unfused
        # form spreads its extra parses across workers, while the fused operator's
        # per-morsel cost does not amortize once the query is scan-bound. It only
        # wins where there is nothing to parallelize into (-47.7% at dop 1).

        # Same plan-time tree rewrites the filter path gets (CASE→IF_THEN_ELSE,
        # BETWEEN→compares, decimal literal rescale) — applied BEFORE lowering.
        eval_nodes = [self._rewrite_decimal_compares(self._rewrite_between(
            self._rewrite_case(node_))) for node_ in eval_nodes]

        ct_by_identity = {}
        node_by_identity = {}
        for node_ in eval_nodes:
            sc = node_.schema_column
            if sc is not None and sc.identity is not None:
                ct_by_identity[sc.identity] = sc.column_type
                node_by_identity[sc.identity] = node_

        layout = list(layout)

        # Settle what the stream ALREADY carries before building any bytecode.
        # This used to be a `continue` inside the compile loop below, which meant
        # `compile_eval_nodes` had already lowered and built every node — including
        # the ones about to be skipped. That is not merely wasted work: a node whose
        # value is already in the stream is not required to be fully bound, because
        # the binder resolves a repeated expression to the EXISTING column and stops
        # (binder.py's "early exit for calculated columns" — it leaves the children
        # unbound on purpose, since nothing is going to evaluate them). Building
        # bytecode for one of those reaches an IDENTIFIER with no schema_column and
        # dies. `SELECT id + 1 AS u FROM $planets ORDER BY id + 1` was exactly that:
        # the sort key resolves to the projection's own output column, and trying to
        # recompute it raised
        #   ValueError: compiled_expression: IDENTIFIER node missing schema_column
        # `should_evaluate` is applied here so this pre-pass sees exactly the node
        # set the compile loop used to see, and no more.
        pending = []
        for node_ in eval_nodes:
            if not should_evaluate(node_):
                continue
            sc = node_.schema_column
            identity = sc.identity if sc is not None else None
            if identity is None or identity not in layout:
                pending.append(node_)
                continue
            # The stream already carries this identity — legal ONLY when it is
            # the same-typed column (an earlier program's output, or a plain
            # passthrough). When the binder assigns a COMPUTED node the same
            # identity as a raw column of a DIFFERENT type (observed:
            # `SELECT EventTime, EventTime::TIMESTAMP[s]` — the cast shares
            # the raw column's identity but declares unit=us while the stream
            # carries unit=s), silently skipping the computation displayed the
            # raw values under the computed descriptor = WRONG ANSWER. Fail
            # loud on descriptor mismatch instead.
            declared = ct_by_identity.get(identity)
            stream_lt = self._layout_type(None, identity)
            if declared is not None and stream_lt is not None:
                declared_pt = declared.physical
                if declared_pt is not None and declared_pt != stream_lt:
                    _unsupported(
                        "a computed column whose identity collides with a "
                        "differently-typed stream column (binder identity reuse)")
            declared_lg = declared.logical if declared is not None else None
            stream_ct = self._cts.get(identity)
            if declared_lg is not None and stream_ct is not None:
                stream_lg = stream_ct.logical
                if stream_lg is not None and str(stream_lg) != str(declared_lg):
                    _unsupported(
                        "a computed column whose identity collides with a "
                        "same-physical, different-descriptor stream column "
                        "(binder identity reuse)")

        # Anything the stream already carries — an ARRAY operand hoisted above, an
        # earlier program's output — is read as that column, not recomputed. The
        # roots themselves are not in the layout (settled just above).
        pending = [
            rewrite_children(
                node_, lambda child: self._bind_precomputed_subexpressions(child, layout)
            )
            for node_ in pending
        ]
        for identity, bc in compile_eval_nodes(pending):
            if not bytecode_ops_all_c_native(bc):
                # Name the expression AND the operation inside it. The refusal is
                # correct either way, but "a computed expression outside the
                # c-native kernel set" alone gave the reader nothing to act on —
                # not which of a SELECT's expressions, and not which part of it.
                _offender = node_by_identity.get(identity)
                _where = (
                    f" in `{format_expression(_offender)}`" if _offender is not None else ""
                )
                _unsupported(
                    f"{bytecode_non_c_native_op(bc)}{_where}, "
                    "outside the c-native kernel set,")
            logical = None
            ct = ct_by_identity.get(identity)
            if ct is not None and ct.logical is not None:
                lg = ct.logical
                # dimension completes the descriptor channel: a computed VECTOR column
                # (EMBED) carries its width here and nowhere else — the physical
                # DrakenVector has no field for it, and a VECTOR_FP16 whose owner has
                # no width is a hard error at the first read.
                logical = (int(lg.kind.value), int(getattr(lg.unit, "value", 0)),
                           int(lg.precision), int(lg.scale),
                           int(getattr(lg, "dimension", 0) or 0))
            if ct is not None:
                self._types[identity] = ct.physical
                self._cts[identity] = ct
            self.nplan.add_expr_project(
                p, bc, layout, identity, logical,
                preserve_shape=(ct is None or ct.physical != DrakenType.ARRAY))
            layout.append(identity)
        return layout

    # ---- aggregate parsing --------------------------------------------------------

    # AggSpec2.col_idx sentinels — MUST match src/cpp/engine/native_group_sinks.hpp's
    # kAggNoOperand / kAggWholeRow exactly (named there for the same reason: a bare
    # -1/-2 is never left for a future reader to decode). Never a real column index.
    _AGG_NO_OPERAND = -1   # CountStar: no operand column
    _AGG_WHOLE_ROW = -2    # CountDistinct: dedup over every column (COUNT(DISTINCT *))

    _AGG_FNS = {"COUNT", "SUM", "AVG", "MIN", "MAX", "ARRAY_AGG", "STDDEV", "MEDIAN",
                "ANY_VALUE", "APPROX_COUNT_DISTINCT", "APPROX_PERCENTILE", "CORR",
                "CIDR_AGG", "STDDEV_POP", "STDDEV_SAMP", "VAR_POP", "VAR_SAMP",
                "PERCENTILE_CONT"}
    # The exact-quantile family: one native aggregate (AggFn::Quantile), MEDIAN being
    # PERCENTILE_CONT(0.5). Specs of it over the same column share one buffer.
    _QUANTILE_FUNCS = frozenset({"MEDIAN", "PERCENTILE_CONT"})
    # STDDEV_POP is a pure alias for STDDEV (population stddev, N denominator);
    # STDDEV_SAMP/VAR_POP/VAR_SAMP are real new finalizations, but all five
    # accumulate the identical Σx/Σx²/count lanes (agg2_update_stddev in
    # native_group_sinks.hpp) and share its DECIMAL rejection below.
    _STDDEV_FAMILY_FUNCS = frozenset(
        {"STDDEV", "STDDEV_POP", "STDDEV_SAMP", "VAR_POP", "VAR_SAMP"}
    )
    # DISTINCT cannot change these answers (an extreme, any member, a set union, a
    # distinct-count sketch), so the modifier is dropped rather than implemented.
    _DISTINCT_INVARIANT_FUNCS = frozenset(
        {"MIN", "MAX", "ANY_VALUE", "CIDR_AGG", "APPROX_COUNT_DISTINCT"}
    )
    # DISTINCT dedups the operand in the native sink (AggSpec2::distinct_operand —
    # mirrors agg_fn_takes_distinct_operand). COUNT and ARRAY_AGG have their own
    # DISTINCT paths; CORR and APPROX_PERCENTILE refuse it.
    _DISTINCT_OPERAND_FUNCS = frozenset({"SUM", "AVG", "MEDIAN"}) | _STDDEV_FAMILY_FUNCS
    # MEDIAN is numeric-only (native_group_sinks.hpp's median_operand_supported) —
    # narrower than _AGG_OPERAND_TYPES (which also allows DECIMAL/BOOL/temporal for
    # SUM/AVG/MIN/MAX/STDDEV). Matches the legacy Cython median collectors exactly.
    _MEDIAN_OPERAND_TYPES = _NUMERIC_TYPES
    # GROUP BY MIN + MAX over one column share one record (docs/GROUPBY_MINMAX_PAIR_DESIGN.md)
    # for these types only — mirrors native_group_sinks.hpp minmax_pair_type_ok (the
    # order key inverts to the value). Floats stay two specs.
    _MINMAX_PAIR_TYPES = frozenset(_INT_TYPES + (
        DrakenType.DATE32, DrakenType.TIMESTAMP64, DrakenType.TIME32, DrakenType.TIME64,
        DrakenType.DECIMAL, DrakenType.BOOL,
    ))
    _AGG_OPERAND_TYPES = _NUMERIC_TYPES + (
        DrakenType.DECIMAL, DrakenType.DECIMAL128, DrakenType.DATE32,
        DrakenType.TIMESTAMP64, DrakenType.TIME32, DrakenType.TIME64,
        DrakenType.BOOL,
    )
    # ARRAY_AGG copies values instead of ordering/summing them, so it takes the
    # string family on top of the scalar-aggregate set. Mirrors the sink's
    # aa_operand_supported() — keep the two in step.
    _ARRAY_AGG_OPERAND_TYPES = _AGG_OPERAND_TYPES + (
        DrakenType.VARCHAR, DrakenType.NVARCHAR, DrakenType.VARBINARY,
    )
    # GROUP BY / DISTINCT / ORDER BY / PARTITION BY key types — mirrors
    # sort_key_type_supported() in src/cpp/engine/native_sort.hpp exactly
    # (native_group_sinks.hpp's key_append/key_append_phys reuse the same
    # header's gather_elem_size() for the identical purpose, over the same
    # excluded set). ARRAY, INTERVAL, VARIANT, NULL, VECTOR_FP16
    # are excluded: unhashable/unorderable as a plain key, and today they only
    # fail loud deep in the native sink/sort with a generic RuntimeError.
    # Catching it HERE, at plan time, names the actual column and type.
    _KEY_COLUMN_TYPES = _NUMERIC_TYPES + (
        DrakenType.DECIMAL, DrakenType.DECIMAL128,
        DrakenType.DATE32, DrakenType.TIMESTAMP64, DrakenType.TIME32, DrakenType.TIME64,
        DrakenType.BOOL,
        DrakenType.VARCHAR, DrakenType.NVARCHAR, DrakenType.VARBINARY,
        DrakenType.UUID,
    )
    # E39 key identity width: a single fixed-width key of 8 B or less is its 64-bit
    # draken hash (a bijection of the value, so exact); a string key, a DECIMAL128 key
    # (its 64-bit hash folds 128 bits: 2^64-1 and -1 collide; architect 2026-12-18,
    # reopening E39 §8.2), a UUID key (uuid_fold is not injective) or any multi-column
    # key is the 128-bit id. A single key of unknown type takes the 128-bit id, which is
    # exact for every type — the 64-bit path refuses a string, UUID or DECIMAL128 key at
    # run time. Where NULL
    # keys meet each other (grouping, DISTINCT, set operations) a single key not
    # proven non-null (_non_null) is 128-bit too: the 64-bit NULL hash is also some
    # value's hash (§8.4). An equi-join never matches a NULL key: null_keys=False.
    _KEY_ID_WIDE_TYPES = (
        DrakenType.VARCHAR, DrakenType.NVARCHAR, DrakenType.VARBINARY, DrakenType.VARIANT,
        DrakenType.DECIMAL128, DrakenType.UUID,
    )

    def _key_pack_types(self, key_ids):
        # E39 section 10: the key columns' types, from which draken lays out a packed id
        # for a fixed-width key set of 16 B or less (it folds anything else). Empty when
        # a type is unknown: the sink folds. Single-input sinks only; joins keep the fold
        # until their pair widths are set at plan time (section 8.12).
        types = [self._layout_type(None, identity) for identity in key_ids]
        return [] if any(t is None for t in types) else [int(t.value) for t in types]

    def _key_id_wide(self, key_ids, null_keys=True):
        # No key (an unkeyed band join) is one group: the 64-bit path, as before.
        if len(key_ids) != 1:
            return len(key_ids) > 1
        key_type = self._layout_type(None, key_ids[0])
        return (key_type is None or key_type in self._KEY_ID_WIDE_TYPES
                or (null_keys and key_ids[0] not in self._non_null))

    # WindowTopKSink's ORDER BY key: sort_num_key()'s fixed-width numeric path
    # (native_group_sinks.hpp) — _KEY_COLUMN_TYPES minus the string family and
    # DECIMAL128 (both need the row-comparator machinery WindowSink's full sort
    # already has; WindowTopKSink deliberately doesn't reimplement it). A query
    # outside this set still gets WindowTopKFusionStrategy's filter-fusion win via
    # the ordinary WindowSink path — it just skips this sink specifically.
    _TOPK_FAST_KEY_TYPES = tuple(
        t for t in _KEY_COLUMN_TYPES
        if t not in (DrakenType.VARCHAR, DrakenType.NVARCHAR, DrakenType.VARBINARY,
                     DrakenType.DECIMAL128, DrakenType.UUID)
    )
    # Kind code from the window-function registry (opteryx/operators/window/helpers.py)
    _RANK_ROW_NUMBER = WINDOW_FUNCTIONS["ROW_NUMBER"]

    def _check_key_type(self, what, name, pt):
        if pt is None or pt in self._KEY_COLUMN_TYPES:
            return
        if pt == DrakenType.VARIANT:
            # Backstop only — the binder (visit_distinct / visit_aggregate_and_group)
            # already rejects a VARIANT key at bind time, before the optimizer or
            # this compiler ever run. This catches any plan-construction path that
            # bypasses normal binding; the message lives once, on the exception.
            raise VariantKeyError(what, name)
        _unsupported(
            f"{md_syntax(what)} on {md_column(name)} (type "
            f"{md_code(pt.name if pt is not None else 'unknown')})",
        )

    @staticmethod
    def _array_agg_options(agg):
        """ARRAY_AGG's DISTINCT / ORDER BY / LIMIT modifiers, as the sink's spec wants
        them. The binder has already rejected ORDER BY on anything but the aggregated
        column, so `order` is at most one entry here.

        No memory guard travels in the spec: ARRAY_AGG's retained bytes are bounded by
        a global budget the sink owns natively (kArrayAggBudgetBytes), not by anything
        planning decides per query."""
        order = agg.order
        descending = False
        if order:
            if len(order) != 1:
                _unsupported("ARRAY_AGG ordered by more than one column")
            # order entries are (node, ascending: bool)
            descending = not bool(order[0][1])
        limit = agg.limit
        if limit is not None:
            limit = int(limit)
            if limit < 0:
                _unsupported("ARRAY_AGG with a negative LIMIT")
        return {
            "distinct": agg.duplicate_treatment == "Distinct",
            "ordered": bool(order),
            "descending": descending,
            "limit": limit,
        }

    def _project_agg_operands(self, p, aggregates, layout):
        """Aggregate operands that are computed expressions (SUM(a * b)) become
        ExprProject columns first; the sink then aggregates a plain column."""
        computed = []
        for agg in aggregates:
            params = agg.parameters or []
            if agg.value in ("APPROX_PERCENTILE", "PERCENTILE_CONT"):
                # 2 params: the column expression + a percentile literal —
                # only params[0] is a projectable operand.
                if len(params) != 2:
                    continue
                operands = [params[0]]
            elif agg.value == "CORR":
                # 2 params, BOTH operand columns (the only two-column aggregate)
                # — both are projectable.
                if len(params) != 2:
                    continue
                operands = list(params)
            elif len(params) == 1:
                operands = [params[0]]
            else:
                continue
            for operand in operands:
                if operand.node_type in (NodeType.WILDCARD, NodeType.IDENTIFIER):
                    continue
                sc = operand.schema_column
                if sc is not None and sc.identity is not None and sc.identity not in layout:
                    computed.append(operand)
        if computed:
            layout = self._add_computed(p, computed, layout)
        return layout

    def _pair_minmax(self, specs, minmax_specs):
        """Pair the first plain MIN with the first plain MAX over each pairable column:
        the earlier spec owns the record (minmax_partner -2), the later names it."""
        by_col = {}
        for pos, fn, idx, pt in minmax_specs:
            if pt in self._MINMAX_PAIR_TYPES:
                by_col.setdefault(idx, {}).setdefault(fn, pos)
        for both in by_col.values():
            if len(both) != 2:
                continue
            owner, partner = sorted(both.values())
            specs[owner] = (*specs[owner], {"minmax_partner": -2})
            specs[partner] = (*specs[partner], {"minmax_partner": owner})

    def _parse_aggregates(self, aggs, layout, grouped=True, pair_minmax=False):
        """Any mix of COUNT(*) / COUNT(col) / SUM / AVG / MIN / MAX / ARRAY_AGG over
        plain columns. Returns [(identity, fn, operand_idx | -1[, options]), ...] in
        output order. ``grouped`` is False for the ungrouped sink, which ARRAY_AGG
        cannot use. ``pair_minmax`` is True for the GROUP BY sink only (never the
        ungrouped sink or a groupjoin): MIN and MAX over one column share a record."""
        if not aggs:
            _unsupported("an aggregate node with no aggregates")
        specs = []
        # Plain (non-DISTINCT) MIN/MAX specs: (position, fn, operand idx, physical type).
        minmax_specs = []
        # Exact-quantile buffers: operand column index -> position of the spec that
        # owns that column's buffer. Every later non-DISTINCT MEDIAN/PERCENTILE_CONT
        # over the same column reads it instead of buffering the column again
        # (AggSpec2::quantile_owner) — `p50, p90, p99 of one column` holds the values
        # once. Positions are the native spec indices: specs is passed in order.
        quantile_buffers = {}
        for agg in aggs:
            func = agg.value
            sc = agg.schema_column
            if sc is None or sc.identity is None:
                _unsupported("an aggregate without a bound schema column")
            if func not in self._AGG_FNS:
                _unsupported(f"the aggregate function {func}")
            params = agg.parameters or []
            percentile = None
            descending = False
            if func == "MEDIAN":
                percentile = 0.5
            elif func == "PERCENTILE_CONT":
                # PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY expr [DESC]) — the builder
                # lowers it to parameters [expr, p] with the direction on `order`
                # (logical_planner_builders._ordered_set_aggregate).
                if len(params) != 2 or not agg.order or len(agg.order) != 1:
                    _unsupported("PERCENTILE_CONT without its fraction and its "
                                 "WITHIN GROUP (ORDER BY ...) operand")
                pct_node = params[1]
                if pct_node.node_type != NodeType.LITERAL:
                    _unsupported("PERCENTILE_CONT fraction must be a literal")
                percentile = float(pct_node.value)
                if not (0.0 <= percentile <= 1.0):
                    _unsupported("PERCENTILE_CONT fraction must be between 0 and 1")
                descending = not agg.order[0][1]
                params = [params[0]]
            elif func == "APPROX_PERCENTILE":
                # APPROX_PERCENTILE(expr, percentile) — a second, query-time-
                # constant argument (not a second operand column — CORR is the
                # only aggregate with one of those). Matches the legacy Cython
                # _extract_percentile_option validation exactly.
                if len(params) != 2:
                    _unsupported("APPROX_PERCENTILE requires two arguments: the "
                                 "column and the percentile")
                pct_node = params[1]
                if pct_node.node_type != NodeType.LITERAL:
                    _unsupported("APPROX_PERCENTILE percentile argument must be a "
                                 "literal")
                percentile = float(pct_node.value)
                if not (0.0 <= percentile <= 1.0):
                    _unsupported("APPROX_PERCENTILE percentile must be between 0.0 "
                                 "and 1.0")
            elif func == "CORR":
                # CORR(x, y) — the only aggregate with a second operand COLUMN
                # (AggSpec2.col_idx2 in the native sink).
                if len(params) != 2:
                    _unsupported("CORR requires two arguments: the x and y columns")
            elif len(params) != 1:
                _unsupported(f"{func} with {len(params)} parameters")
            operand = params[0]
            distinct = agg.duplicate_treatment == "Distinct"
            if distinct and func in self._DISTINCT_INVARIANT_FUNCS:
                # Duplicates cannot change the answer — lower as the plain aggregate.
                distinct = False
            if distinct and func not in self._DISTINCT_OPERAND_FUNCS and func not in (
                    "COUNT", "ARRAY_AGG"):
                _unsupported(f"{func}(DISTINCT ...)")
            if func == "COUNT" and operand.node_type == NodeType.WILDCARD:
                if distinct:
                    # COUNT(DISTINCT *): whole-row dedup — the native sink
                    # key_appends EVERY stream column (same as plain SELECT
                    # DISTINCT's empty on_idx path), so every column must
                    # clear the same key-type gate DISTINCT/GROUP BY do.
                    for identity in layout:
                        self._check_key_type(
                            "COUNT(DISTINCT *)", self._layout_name(identity),
                            self._layout_type(None, identity))
                    wide = self._key_id_wide(list(layout))
                    specs.append((sc.identity, "CountDistinct", self._AGG_WHOLE_ROW,
                                  {"value_wide": wide}))
                    continue
                specs.append((sc.identity, "CountStar", self._AGG_NO_OPERAND))
                continue
            psc = operand.schema_column
            if psc is None:
                _unsupported(f"{func} over an unbound operand")
            if psc.identity not in layout:
                _unsupported(f"{func} over a column the engine could not resolve here")
            idx = layout.index(psc.identity)
            pt = _physical_type(psc)
            if func == "CIDR_AGG":
                # Works grouped AND ungrouped — collapsing a whole address column
                # to one CIDR list is the primary use. Its state is a Roaring
                # bitmap held in a side-vector parallel to the ungrouped sink's
                # cells (the shape MEDIAN/HLL/t-digest already use), so nothing
                # has to fit in the fixed-width AggCell.
                #
                # The operand must carry the IPV4 descriptor, not merely be
                # UINT32: that descriptor is the only thing separating an address
                # from any other 32-bit unsigned number, and folding ids or counts
                # into network ranges would be a well-formed, confident, wrong
                # answer. The native sink refuses too; rejecting here as well
                # means the author gets a plan-time error naming the column
                # instead of an engine error partway through the run.
                #
                # CidrAggTypeError, not _unsupported: this is a permanent type
                # restriction, and NotSupportedError's "not supported yet ...
                # coverage is being burned down" told the reader to wait for a
                # feature that is never coming. The message lives on the exception
                # so it cannot drift from the sink's backstop copy.
                ct = psc.column_type
                logical = ct.logical if ct is not None else None
                if pt != DrakenType.UINT32 or logical is None or logical.kind != LogicalKind.IPV4:
                    # The operand kind picks the message's rationale and its fix —
                    # only the text and integer families have a cast to IPV4 at all
                    # (casts.pyx's IPV4 target), so anything else must not be told
                    # to use one. See CidrAggTypeError.
                    if pt in _INT_TYPES:
                        kind = CidrAggTypeError.INTEGER
                    elif pt in (DrakenType.VARCHAR, DrakenType.NVARCHAR,
                                DrakenType.VARBINARY):
                        kind = CidrAggTypeError.TEXT
                    else:
                        kind = CidrAggTypeError.OTHER
                    raise CidrAggTypeError(psc.name,
                                           str(ct) if ct is not None else None,
                                           operand_kind=kind)
                specs.append((sc.identity, "CidrAgg", idx))
                continue
            if func == "ARRAY_AGG":
                # Grouped-only: an ARRAY_AGG list is per group, and the ungrouped
                # sink's fixed-width AggCell has nowhere to put one. The binder
                # rejects this first; this is the engine's own gate.
                if not grouped:
                    _unsupported("ARRAY_AGG without a GROUP BY")
                if pt not in self._ARRAY_AGG_OPERAND_TYPES:
                    _unsupported(
                        f"{md_syntax('ARRAY_AGG')} over a column of type "
                        f"{md_code(_type_name(psc, pt))}"
                    )
                specs.append((sc.identity, "ArrayAgg", idx, self._array_agg_options(agg)))
                continue
            if func == "CORR":
                # Both operands numeric-only — same restriction (and reasoning)
                # as MEDIAN: no DECIMAL descale, never a mis-scaled answer.
                # Mirrors the sink's corr_capture_meta gate.
                if pt not in self._MEDIAN_OPERAND_TYPES:
                    _unsupported(
                        f"{md_syntax('CORR')} over a column of type {md_code(_type_name(psc, pt))}",
                        _NUMERIC_ONLY,
                    )
                operand2 = params[1]
                psc2 = operand2.schema_column
                if psc2 is None:
                    _unsupported("CORR over an unbound operand")
                if psc2.identity not in layout:
                    _unsupported("CORR over a column the engine could not resolve here")
                idx2 = layout.index(psc2.identity)
                pt2 = _physical_type(psc2)
                if pt2 not in self._MEDIAN_OPERAND_TYPES:
                    _unsupported(
                        f"{md_syntax('CORR')} over a column of type {md_code(_type_name(psc2, pt2))}",
                        _NUMERIC_ONLY,
                    )
                specs.append((sc.identity, "Corr", idx, {"col_idx2": idx2}))
                continue
            if func == "COUNT":
                # COUNT(DISTINCT col) dedups on serialized VALUE bytes in the
                # sinks — silently lowering it as plain COUNT was a wrong answer.
                if distinct:
                    # E39: a string operand dedups on 128-bit value ids.
                    specs.append((sc.identity, "CountDistinct", idx,
                                  {"value_wide": self._key_id_wide([layout[idx]], null_keys=False)}))
                else:
                    specs.append((sc.identity, "Count", idx))
                continue
            if func == "APPROX_COUNT_DISTINCT":
                # Same as COUNT(DISTINCT col): hashes the operand (draken's own
                # hash, any type), so it bypasses the numeric/string operand-type
                # gate below entirely — not just the string subset ANY_VALUE/MIN/
                # MAX get.
                specs.append((sc.identity, "ApproxCountDistinct", idx))
                continue
            if func == "APPROX_PERCENTILE":
                if pt not in self._MEDIAN_OPERAND_TYPES:
                    # Numeric-only, same restriction as MEDIAN (its exact sibling)
                    # — matches the legacy t-digest collector's contract.
                    _unsupported(
                        f"{md_syntax('APPROX_PERCENTILE')} over a "
                        f"{md_code(_type_name(psc, pt))} column",
                        _NUMERIC_ONLY,
                    )
                specs.append((sc.identity, "ApproxPercentile", idx,
                             {"percentile": percentile}))
                continue
            if pt not in self._AGG_OPERAND_TYPES:
                # MIN/MAX/ANY_VALUE over strings: the sinks keep a parallel
                # byte-lexicographic extreme (agg2_update_str) — ANY_VALUE reuses
                # that same lane (see AggFn::AnyValue) — SUM/AVG over strings
                # stays rejected.
                _string_minmax = func in ("MIN", "MAX", "ANY_VALUE") and pt in (
                    DrakenType.VARCHAR, DrakenType.NVARCHAR, DrakenType.VARBINARY)
                # UUID: MIN/MAX/ANY_VALUE ride the DECIMAL128 extreme lanes as an
                # order key (native_group_sinks.hpp agg2_read_i128); no SUM/AVG.
                _uuid_minmax = func in ("MIN", "MAX", "ANY_VALUE") and pt == DrakenType.UUID
                if not _string_minmax and not _uuid_minmax:
                    _unsupported(
                        f"{md_syntax(func)} over a column of type {md_code(_type_name(psc, pt))}"
                    )
            if func in self._STDDEV_FAMILY_FUNCS and pt in (
                    DrakenType.DECIMAL, DrakenType.DECIMAL128):
                # The sink never descales DECIMAL's unscaled integer for the
                # STDDEV family — reading it as a raw double would compute the
                # wrong numbers' variance. CAST to FLOAT64 first (same posture as
                # the sink's own fail-loud guard — this is just the friendlier
                # plan-time version).
                _unsupported(
                    f"{md_syntax(func)} over a column of type {md_code(_type_name(psc, pt))}",
                    f"Cast the column to {md_code('FLOAT64')} first, for example "
                    f"{md_code(f'{func}(column::FLOAT64)')}",
                )
            if func in self._QUANTILE_FUNCS:
                if pt not in self._MEDIAN_OPERAND_TYPES:
                    # MEDIAN/PERCENTILE_CONT are numeric-only — narrower than the
                    # generic operand-type gate above (which already let
                    # DECIMAL/BOOL/temporal through for SUM/AVG/MIN/MAX/STDDEV).
                    # Matches the sinks' median_operand_supported exactly.
                    _unsupported(
                        f"{md_syntax(func)} over a column of type {md_code(_type_name(psc, pt))}",
                        _NUMERIC_ONLY,
                    )
                options = {"percentile": percentile, "quantile_descending": descending,
                           "quantile_owner": -1}
                if distinct:
                    # MEDIAN(DISTINCT x) buffers the deduped values, which are not
                    # the column's values — it never shares a buffer.
                    options["distinct_operand"] = True
                else:
                    owner = quantile_buffers.setdefault(idx, len(specs))
                    if owner != len(specs):
                        options["quantile_owner"] = owner
                specs.append((sc.identity, "Quantile", idx, options))
                continue
            fn = {"SUM": "Sum", "AVG": "Avg", "MIN": "Min", "MAX": "Max",
                  "STDDEV": "Stddev", "STDDEV_POP": "Stddev",
                  "STDDEV_SAMP": "StddevSamp", "VAR_POP": "VarPop",
                  "VAR_SAMP": "VarSamp", "ANY_VALUE": "AnyValue"}[func]
            if distinct:
                # Dedups the operand exactly as COUNT(DISTINCT col) does (draken
                # value hash, NULLs excluded) — see AggSpec2::distinct_operand.
                specs.append((sc.identity, fn, idx, {"distinct_operand": True}))
                continue
            if fn in ("Min", "Max"):
                minmax_specs.append((len(specs), fn, idx, pt))
            specs.append((sc.identity, fn, idx))
        if pair_minmax:
            self._pair_minmax(specs, minmax_specs)
        # Each aggregate's OUTPUT identity and its bind-time result type, folded
        # into the same identity -> (physical type, ColumnType) tracking every
        # other branch uses - the window branch and GROUPING() already do this.
        # An aggregate node carries no `columns`, so without this its outputs are
        # known NOWHERE in the compiler's type maps, and every consumer that
        # cannot learn the type from data has to guess. `_payload_types` guessed
        # VARCHAR, which the FULL OUTER tail then used to type its NULL pad.
        # Placed after the loop: it reads `schema_column` unguarded, and the loop
        # is what proved every aggregate has one.
        self._remember_types(aggs)
        return specs

    def _agg_operand_types(self, specs, aggs):
        """Each aggregate's plan-known operand type, as the physical DrakenType (int)
        and logical tuple the native sinks take. ``specs`` are ``_parse_aggregates``'s,
        one per entry of ``aggs``."""
        types, logical = [], []
        for spec, agg in zip(specs, aggs, strict=True):
            if spec[2] < 0:   # COUNT(*) / COUNT(DISTINCT *): no single operand
                types.append(DrakenType.INT64.value)
                logical.append(None)
                continue
            psc = agg.parameters[0].schema_column
            pt = _physical_type(psc)
            if pt is None:
                _unsupported("an aggregate operand with no resolved type")
            types.append(pt.value)
            logical.append(_logical_tuple(psc.column_type))
        return types, logical

    # ---- node dispatch --------------------------------------------------------------

    def compile_node(self, nid):
        """Compile the subplan rooted at ``nid``. Returns ``(pipeline_idx, layout)``
        where layout is the identity list of the pipeline's stream, in column order."""
        p, layout = self._compile_node_kind(nid)
        self._track_non_null(nid, layout)
        self._out_layouts[nid] = list(layout)
        return p, layout

    # Joins whose output rows never carry a NULL the inputs did not: a row is a match,
    # or a probe row kept or dropped whole.
    _NULL_PRESERVING_JOINS = frozenset((
        "inner", "cross", "nested_loop", "inner not-distinct", "left semi", "left anti",
        "left anti null-aware", "left semi not-distinct", "left anti not-distinct",
        "left existence", "left existence anti",
    ))

    def _track_non_null(self, nid, layout):
        node = self.plan[nid]
        if node.is_scan:
            manifest = node.manifest
            for col in node.columns or []:
                sc = col.schema_column
                if not sc.nullable or (manifest is not None
                                       and manifest.get_total_null_count(sc.name) == 0):
                    self._non_null.add(sc.identity)
            return
        if node.kind == "UnionNode":
            legs = [self._out_layouts[provider] for provider, _t, _l in self.plan.ingoing_edges(nid)]
            for i, identity in enumerate(layout):
                if all(leg[i] in self._non_null for leg in legs):
                    self._non_null.add(identity)
            return
        if node.kind == "ScalarGuardNode":
            # no row in -> one all-NULL row out
            self._non_null.difference_update(layout)
            return
        # UNNEST pads only its own new element column, never an input column.
        if (node.is_join and node.kind != "UnnestJoinNode"
                and node.join_type not in self._NULL_PRESERVING_JOINS):
            # An outer (or asof/band) join pads with NULLs: only the LEFT leg of a
            # "left outer" is preserved; any other padding join preserves no leg.
            left_leg, _right_leg = self.plan.legs(nid)
            kept = set(self._out_layouts[left_leg]) if node.join_type == "left outer" else set()
            self._non_null.difference_update(i for i in layout if i not in kept)

    def _compile_node_kind(self, nid):
        raise_if_cancelled()
        node = self.plan[nid]
        if len(list(self.plan.outgoing_edges(nid))) > 1:
            _unsupported(
                "a query shape that feeds one intermediate result into more than one place"
            )
        kind = node.kind

        if kind == "CteRefNode":
            # One reference to a shared CTE: a pipeline over the body's result
            # buffer (filled by the producer pipeline compile_to_native created
            # first), selecting the body's output columns and renaming them to
            # THIS reference's identities. Each reference gets its own pipeline
            # — BufferSource claims morsels per-run (its cursor lives in the
            # pipeline run's GlobalSourceState), so N references read the one
            # materialized result N times without re-executing the body.
            step = node.step
            entry = self.cte_buffers.get(step.cte_key)
            if entry is None:
                _unsupported(
                    f"a CTE reference ({step.cte_name}) whose shared body was not compiled"
                )
            buf, body_layout = entry
            mapping = step.cte_column_map or {}
            out_ids = []
            indices = []
            for col in node.columns or []:
                identity = col.schema_column.identity
                body_identity = mapping.get(identity)
                if body_identity is None or body_identity not in body_layout:
                    _unsupported(
                        f"a CTE reference column the shared body does not carry"
                    )
                out_ids.append(identity)
                indices.append(body_layout.index(body_identity))
            p = self.nplan.new_pipeline()
            self.nplan.set_current_identity(node.identity)
            self.nplan.set_current_display_name(kind)
            self.nplan.set_buffer_source(p, buf)
            self.nplan.add_select(p, indices, out_ids)
            self._remember_types(node.columns)
            return p, out_ids

        if node.is_scan:
            # `nid` so a scan can inspect what CONSUMES it — the skene and Vortex two-pass
            # paths read their predicate and top-n spec off the Filter/HeapSort above,
            # because unlike parquet a skene scan carries no pushed predicate. See
            # _latmat_consumers.
            return self._compile_scan(node, kind, nid)

        in_edges = list(self.plan.ingoing_edges(nid))

        if kind == "FilterNode":
            child = self.plan[in_edges[0][0]] if len(in_edges) == 1 else None
            (p, layout) = self._compile_only_child(in_edges, kind, node)
            # A computed ARRAY operand inside the predicate (e.g. `SPLIT(x)[i] = ...`)
            # needs the same materialize-and-reference hoist projections get — see
            # _hoist_array_operands. Narrow back to the original layout afterward: the
            # hoisted column is a filter-internal helper, not something anything above
            # the filter asked for.
            from opteryx.compiled.expression.compiled_expression import collapse_json_chains

            # Chains first, so `x->'a'->>'b'` and `x->'a'->>'c'` fuse as two paths over
            # one parse of `x` — not as one `x->'a'` whose result each parses again.
            condition = collapse_json_chains(node.step.condition, frozenset(layout))
            hoisted_layout = self._hoist_array_operands(p, [condition], list(layout))
            # A predicate with 2+ `->`/`->>` on one column (the shape jsonbench Q3/Q4/Q5
            # have) parses each document once per extraction. Fuse them to one parse;
            # the narrow-back below drops the helper columns again, so nothing above
            # the filter sees them.
            #
            # THE FILTER PATH ONLY. Measured over 1M Bluesky rows, fusion here is
            # -3.9%/-4.3% at dop 8 and -5.6% at dop 16; doing the same to a
            # PROJECTION's extractions measured +6.7%/+8.3% at those same degrees of
            # parallelism (see the note in _add_computed). The difference is what the
            # produced columns are for: here they are consumed by the predicate and
            # discarded at the narrow-back, so the fused operator replaces work the
            # filter program was doing anyway. Do not add the projection call site
            # back without re-measuring at the dop we actually run at — the kernel
            # being 2.6x faster in isolation is NOT sufficient evidence, and was
            # exactly what made the projection version look like a free win.
            hoisted_layout = self._fuse_json_extractions(p, [condition], hoisted_layout)
            # Anything the stream already carries is LOADED, not recomputed — see
            # _bind_precomputed_subexpressions. Last, so it sees the columns the two
            # hoists above added as well as the ones the child produced.
            predicate = self._bind_precomputed_subexpressions(condition, hoisted_layout)
            bc = self._lower_expression(predicate, "a filter predicate")
            topn = (self._orc_topn_spec(p, in_edges[0][1])
                    if child is not None and child.kind == "OrcReadNode" else None)
            if (child is not None and child.kind in ("AvroReadNode", "OrcReadNode")
                    and hoisted_layout == layout
                    and self._arm_two_pass_prefilter(p, predicate, bc, topn)):
                return p, layout
            const_col_idx, const_scalar_vecs = self._resolve_const_replacements(condition, hoisted_layout)
            self.nplan.add_expr_filter(p, bc, hoisted_layout, const_col_idx, const_scalar_vecs)
            if hoisted_layout != layout:
                indices = [hoisted_layout.index(identity) for identity in layout]
                self.nplan.add_select(p, indices, list(layout))
            return p, layout

        if kind == "ProjectionNode":
            (p, layout) = self._compile_only_child(in_edges, kind, node)
            # Computed expressions come from the FULL projection list — hoisted
            # internal-only columns (a fused Project's shared subexpression, computed
            # once and referenced by 2+ of this node's own columns — see
            # project_fusion.py) first so dependents can load them, then the SELECT
            # columns, then any ORDER BY keys the planner routed through this node
            # (`passthrough_columns`: computed and emitted for a consumer above, then
            # dropped at the Exit).
            step = node.step
            emitted = list(step.columns or []) + list(step.passthrough_columns or [])
            proj_exprs = list(step.hoisted_columns or []) + emitted
            eval_nodes = [col for col in proj_exprs
                          if col.node_type != NodeType.IDENTIFIER]
            if eval_nodes:
                layout = self._add_computed(p, eval_nodes, layout)
            out_ids = [col.schema_column.identity for col in emitted]
            if nid in self._stored_position_through:
                out_ids.append(self._stored_position_through[nid])
            for identity in out_ids:
                if identity not in layout:
                    _unsupported("projecting a column the engine could not resolve here")
            indices = [layout.index(identity) for identity in out_ids]
            self.nplan.add_select(p, indices, out_ids)
            return p, out_ids

        if kind == "UngroupedAggregateNode":
            aggregates = node.step.aggregates or []
            scan_identity = None
            if self.statistics_coverage_enabled and len(in_edges) == 1:
                child = self.plan[in_edges[0][0]]
                if child.is_scan:
                    request = _coverage_aggregates(aggregates)
                    if request is not None:
                        scan_identity = child.identity
                        self._coverage_requests[scan_identity] = (request, [])
            (p, layout) = self._compile_only_child(in_edges, kind, node)
            layout = self._project_agg_operands(p, aggregates, layout)
            specs = self._parse_aggregates(aggregates, layout, grouped=False)
            seed = None
            if scan_identity is not None:
                self._coverage_requests.pop(scan_identity, None)
                covered = self._coverage_seeds.pop(scan_identity, None)
                if covered is not None:
                    request, partials = covered
                    seed = _coverage_seed_partials(request, partials, specs)
            buf = self.nplan.new_buffer()
            self.nplan.set_agg_sink(p, specs, buf, seed,
                                    *self._agg_operand_types(specs, aggregates), False)
            p2 = self.nplan.new_pipeline()
            self.nplan.set_buffer_source(p2, buf)
            out_layout = [spec[0] for spec in specs]
            return p2, out_layout

        if kind == "GroupedAggregateHashedNode" and node.step.groupjoin is not None:
            return self._compile_groupjoin_organic(node)

        if kind == "GroupedAggregateHashedNode":
            # Statistics coverage (P4): registered before the scan below compiles -
            # it classifies its row groups at plan time, folding each covered one
            # that holds a single group into that group's seed.
            scan_identity = None
            coverage_keys = None
            # A zero-key GROUP BY (every key a pruned constant) takes no seed: its
            # sink must SEE a row to know the one group exists (see below).
            if self.statistics_coverage_enabled and len(in_edges) == 1 and node.step.groups:
                child = self.plan[in_edges[0][0]]
                if child.is_scan:
                    coverage_keys = _coverage_group_keys(node.step)
                    request = None
                    if coverage_keys is not None:
                        request = _coverage_aggregates(
                            [agg for agg in node.step.aggregates or [] if agg.value != "GROUPING"])
                    if request is not None:
                        scan_identity = child.identity
                        self._coverage_requests[scan_identity] = (request, coverage_keys)
            (p, layout) = self._compile_only_child(in_edges, kind, node)
            covered = None
            if scan_identity is not None:
                self._coverage_requests.pop(scan_identity, None)
                covered = self._coverage_seeds.pop(scan_identity, None)
            step = node.step
            group_cols = _group_by_identities(step)
            having = step.having_condition
            if not group_cols:
                # Every GROUP BY key was a constant, pruned by the aggregate binder:
                # ONE group over all rows. The ungrouped sink computes it; its
                # zero-key flag makes empty input emit zero rows (the GROUP BY rule),
                # not one. The constant key column is projected above, as written.
                if step.grouping_set_identities is not None:
                    _unsupported("a GROUP BY ROLLUP/CUBE/GROUPING SETS over only constants")
                raw_aggs = step.aggregates or []
                layout = self._project_agg_operands(p, raw_aggs, layout)
                # No aggregates (`SELECT 1 k FROM t GROUP BY 1`): the sink still
                # emits the one group as a zero-column row, or nothing for no rows.
                specs = (self._parse_aggregates(raw_aggs, layout, grouped=False)
                         if raw_aggs else [])
                buf = self.nplan.new_buffer()
                self.nplan.set_agg_sink(p, specs, buf, None,
                                        *self._agg_operand_types(specs, raw_aggs), True)
                p2 = self.nplan.new_pipeline()
                self.nplan.set_buffer_source(p2, buf)
                out_layout = [spec[0] for spec in specs]
                # Not a hash GROUP BY sink: registered unarmed, top-k fusion has
                # nothing to cut in a single group.
                self._groupby_sinks[node.identity] = (
                    p, [], [], False, frozenset(out_layout))
                self._apply_having(p2, having, out_layout)
                return p2, out_layout
            # GROUP BY over a computed key (SUBSTRING(...), REGEXP_REPLACE(...)):
            # project the key expression to a stream column first, then group on it.
            computed_keys = []
            group_key_names = {}
            for grp in step.groups:
                sc = grp.schema_column
                if sc is not None and sc.identity is not None:
                    group_key_names[sc.identity] = sc.name
                if grp.node_type in (NodeType.IDENTIFIER,
                                                       NodeType.WILDCARD):
                    continue
                if sc is not None and sc.identity is not None and sc.identity not in layout:
                    computed_keys.append(grp)
            if computed_keys:
                # Computed GROUP BY keys keep their compressed shape (as every
                # computed column does) — the group/distinct sink keys each physical
                # unique once (native_group_sinks.hpp).
                layout = self._add_computed(p, computed_keys, layout)
            key_idx = []
            for key_identity in group_cols:
                if key_identity not in layout:
                    _unsupported("a GROUP BY key the engine could not resolve here")
                self._check_key_type(
                    "GROUP BY", group_key_names.get(key_identity) or key_identity,
                    self._layout_type(None, key_identity))
                key_idx.append(layout.index(key_identity))
            # GROUP BY with NO aggregate functions is a DISTINCT over the keys —
            # route to the DistinctSink (emits the distinct key rows unchanged).
            raw_aggs = step.aggregates or []
            set_masks = _grouping_set_masks(step, group_cols)
            # GROUPING(col) is not a per-group REDUCTION (it has no entry in
            # AGGREGATORS / _AGG_FNS) — it is a lookup against the grouping set
            # that produced the row, so it is split out here and lowered
            # separately below, once grouping_id is known to be emitted.
            # `group_cols` (unmutated at this point) is the SAME list, in the
            # SAME order, _grouping_set_masks built the masks' bits from, so a
            # key's position in it here IS its bit position in every entry of
            # set_masks.
            grouping_calls = [agg for agg in raw_aggs if agg.value == "GROUPING"]
            aggs = [agg for agg in raw_aggs if agg.value != "GROUPING"]
            grouping_bits = []
            for call in grouping_calls:
                if not set_masks:
                    raise InvalidInternalStateError(
                        "GROUPING() reached the physical compiler without a GROUP "
                        "BY ROLLUP/CUBE/GROUPING SETS in scope — this should have "
                        "been refused at bind time."
                    )
                operand = call.parameters[0]
                identity = operand.schema_column.identity if operand.schema_column is not None else None
                if identity is None or identity not in group_cols:
                    _unsupported(
                        "GROUPING() over a column that is not a GROUP BY key of "
                        "this query")
                bit_pos = group_cols.index(identity)
                # $grouping_id carries the grouping SET's ordinal (its position in
                # set_masks), not the mask itself — two different sets can share one
                # mask (ROLLUP(a, a)'s first two), and the ordinal is what keeps them
                # apart (see GroupingExpandOperator). So the bit can't be recovered by
                # shifting grouping_id directly; precompute it per ordinal instead —
                # one 0/1 entry per grouping set — and hand the native side a lookup
                # table, not a shift amount.
                bit_by_ordinal = [(mask >> bit_pos) & 1 for mask in set_masks]
                grouping_bits.append((call.schema_column.identity, bit_by_ordinal))
            if grouping_bits:
                # Registers each GROUPING() output identity's type (INT64) for
                # _layout_type/_check_key_type, same as _add_computed does for a
                # computed column — without it, e.g. `ORDER BY GROUPING(x)`
                # resolves to an unknown type and skips its key-type gate.
                self._remember_types(grouping_calls)
            if not aggs:
                if set_masks:
                    # A no-aggregate GROUP BY is a DISTINCT over the keys, and the
                    # DistinctSink has no key beyond the columns themselves — it would
                    # collapse two grouping sets that produce the same key row (the
                    # rolled-up NULLs of `(a)` and of `()`) into one, losing a row the
                    # standard says is there. Refused rather than answered wrongly.
                    _unsupported(
                        "GROUP BY ROLLUP with no aggregate function",
                        "add an aggregate, or list the grouping columns without ROLLUP",
                    )
                if having is not None:
                    _unsupported("a HAVING on a no-aggregate GROUP BY")
                buf = self.nplan.new_buffer()
                # No-aggregate GROUP BY routes to the DistinctSink — the group
                # count estimate is the distinct-count estimate here.
                ndv_estimate = node.group_count_estimate
                self.nplan.set_distinct_sink(
                    p, key_idx, buf,
                    _estimate_to_int64(ndv_estimate, "group-count estimate for GROUP BY"),
                    self._key_id_wide([layout[i] for i in key_idx]),
                    self._key_pack_types([layout[i] for i in key_idx]))
                p2 = self.nplan.new_pipeline()
                self.nplan.set_buffer_source(p2, buf)
                # Registered with no aggregate specs: a HeapSort above finds nothing
                # to rank, so the top-k fusion stays unarmed (every GROUP BY is
                # registered — an absent entry is a compile-order bug).
                self._groupby_sinks[node.identity] = (
                    p, [], [], True, frozenset(layout))
                return p2, list(layout)
            layout = self._project_agg_operands(p, raw_aggs, layout)
            specs = self._parse_aggregates(aggs, layout, pair_minmax=True)
            key_emit = self._group_key_emit(node, group_cols, having)
            # Planner NDV estimate for the grouped keys (physical planner, execution_estimates.py);
            # -1 = unknown. Gates the sink's per-partition parvi front maps.
            ndv_estimate = node.group_count_estimate
            if set_masks:
                # GROUP BY ROLLUP(...): expand each morsel into one morsel per grouping
                # set — keys the set does not name masked to NULL, plus the grouping_id
                # key — and let an ORDINARY grouped aggregate consume the result. The
                # sink is not told that grouping sets exist; below it, the scan and the
                # joins still run exactly once.
                #
                # This must come AFTER _project_agg_operands and _parse_aggregates: both
                # index into `layout`, and everything here only APPENDS, so every index
                # resolved above stays valid.
                #
                # The expand masks a COPY of each key (zero-copy) and the sink groups
                # on the copies: an aggregate over a key (`SUM(k) ... ROLLUP(k)`) reads
                # the rows' values in every set, not the rolled-up NULL.
                keys = [layout[i] for i in key_idx]
                copies = list(range(len(layout), len(layout) + len(keys)))
                self.nplan.add_select(p, list(range(len(layout))) + key_idx, list(layout) + keys)
                self.nplan.add_grouping_expand(p, copies, set_masks, _GROUPING_ID_IDENTITY)
                # a rolled-up key is NULL in its subtotal rows
                self._non_null.difference_update(keys)
                layout = list(layout) + keys + [_GROUPING_ID_IDENTITY]
                key_idx = copies + [len(layout) - 1]
                # grouping_id is a KEY, not a passenger: without it the rolled-up NULLs
                # of two different sets are one group. Emitted only when a GROUPING()
                # call needs to read it back post-aggregate (see below) — otherwise the
                # sink still has to hash it to keep the sets apart, which costs its
                # hash and nothing else.
                group_cols = list(group_cols) + [_GROUPING_ID_IDENTITY]
                key_emit = list(key_emit) + [bool(grouping_bits)]
                if ndv_estimate is not None:
                    # Every set gets its own groups, so the group count is up to the
                    # per-set estimate times the number of sets. Under-stating it here
                    # would gate the sink's small-map front onto a map that overflows.
                    ndv_estimate = int(ndv_estimate) * len(set_masks)
            buf = self.nplan.new_buffer()
            self.nplan.set_groupby_sink(
                p, key_idx, group_cols, key_emit, specs, buf,
                _estimate_to_int64(ndv_estimate, "group-count estimate for GROUP BY"),
                self._key_id_wide([layout[i] for i in key_idx]),
                self._key_pack_types([layout[i] for i in key_idx]))
            if set_masks:
                # A set naming no key has its row even over no input at all.
                every_key = (1 << (len(group_cols) - 1)) - 1
                totals = [ordinal for ordinal, mask in enumerate(set_masks) if mask == every_key]
                if totals:
                    emitted = [i for i, emit in zip(group_cols, key_emit) if emit]
                    emitted += [spec[0] for spec in specs]
                    self.nplan.set_groupby_empty_total(
                        p, _empty_total(step, emitted, totals))
            if node.group_key_ranges is not None and not set_masks:
                # Manifest bounds per key: the sink's direct-array layout hint (it
                # range-checks every morsel, so a bound is never trusted for results).
                bounds, total_rows = node.group_key_ranges
                by_identity = {
                    grp.schema_column.identity: bound
                    for grp, bound in zip(step.groups, bounds)
                    if grp.schema_column is not None
                }
                self.nplan.set_groupby_key_ranges(
                    p, [by_identity.get(identity) for identity in group_cols],
                    -1 if total_rows is None else int(total_rows))
            if covered is not None:
                request, groups = covered
                seeded = []
                operand_types = []
                for key, partials in groups:
                    entries = _coverage_seed_partials(request, partials, specs)
                    operand_types = [entry[6] for entry in entries]
                    seeded.append((key, [entry[:6] for entry in entries]))
                self.nplan.set_groupby_seed(
                    p, [key_type for _name, key_type in coverage_keys], seeded, operand_types)
            p2 = self.nplan.new_pipeline()
            self.nplan.set_buffer_source(p2, buf)
            out_layout = [identity for identity, emit in zip(group_cols, key_emit) if emit]
            out_layout += [spec[0] for spec in specs]
            if grouping_bits:
                # One GroupingBitOperator per GROUPING() call — same "one op per
                # computed expression, appended in order" shape as _add_computed —
                # reading the sink's now-emitted $grouping_id key back as a plain
                # post-aggregate column.
                gid_idx = out_layout.index(_GROUPING_ID_IDENTITY)
                for out_identity, bit_by_ordinal in grouping_bits:
                    self.nplan.add_grouping_bit(p2, gid_idx, bit_by_ordinal, out_identity)
                    out_layout.append(out_identity)
                # $grouping_id itself is internal-only — nothing above this node can
                # name it — so drop it before returning the layout upward.
                keep = [i for i, identity in enumerate(out_layout)
                       if identity != _GROUPING_ID_IDENTITY]
                self.nplan.add_select(p2, keep, [out_layout[i] for i in keep])
                out_layout = [out_layout[i] for i in keep]
            # Rows-preserving: every group the sink emits reaches the node above —
            # no HAVING filter, no ROLLUP expansion/GROUPING() ops — which is what
            # lets a HeapSort above cut the groups inside the sink (top-k fusion).
            self._groupby_sinks[node.identity] = (
                p, [spec[0] for spec in specs], [spec[1] for spec in specs],
                having is None and not set_masks, frozenset(out_layout))
            # Without ROLLUP the sink's output IS out_layout, so HAVING can run inside
            # its finalize: rejected groups never reach (or spill from) the buffer.
            self._apply_having(p2, having, out_layout, sink_pipeline=None if set_masks else p)
            return p2, out_layout

        if kind == "DistinctNode":
            (p, layout) = self._compile_only_child(in_edges, kind, node)
            on = _distinct_on_identities(node.step)
            on_exprs = node.step.on or []
            indexes = self.plan_context.search_index_columns
            if not on and any(identity in indexes for identity in layout):
                # `SELECT DISTINCT * ... WHERE MATCH(...)`: the filter's index column is no
                # value of the row, so it is not compared.
                keep = [i for i, identity in enumerate(layout) if identity not in indexes]
                layout = [layout[i] for i in keep]
                self.nplan.add_select(p, keep, layout)
            # Friendly name per key identity (e.g. "payload -> status_code") for
            # error messages — mirrors GROUP BY's group_key_names above; without
            # it a computed key falls back to its opaque internal identity.
            on_key_names = {}
            for expr in on_exprs:
                sc = expr.schema_column
                if sc is not None and sc.identity is not None:
                    on_key_names[sc.identity] = sc.name
            if on:
                # DISTINCT ON over a computed expression (e.g. `payload->'x'`,
                # `UPPER(url)`): project the key expression to a stream column
                # first, then dedup on it — mirrors GroupedAggregateHashedNode's
                # computed_keys handling above.
                computed_keys = []
                for expr in on_exprs:
                    sc = expr.schema_column
                    if expr.node_type in (NodeType.IDENTIFIER,
                                                             NodeType.WILDCARD):
                        continue
                    if sc is not None and sc.identity is not None and sc.identity not in layout:
                        computed_keys.append(expr)
                if computed_keys:
                    layout = self._add_computed(p, computed_keys, layout)
            on_idx = []
            if on:
                for identity in on:
                    if identity not in layout:
                        _unsupported("a DISTINCT ON column the engine could not resolve here")
                    self._check_key_type(
                        "DISTINCT ON", on_key_names.get(identity) or self._layout_name(identity),
                        self._layout_type(None, identity))
                    on_idx.append(layout.index(identity))
            else:
                # Empty on_idx means the native DistinctSink dedups on EVERY
                # column of the stream (native_group_sinks.hpp DistinctSink:
                # "empty = all columns") — plain `SELECT DISTINCT ...` (no ON)
                # takes this path, so every stream column is a key and must be
                # checked here too, not just an explicit DISTINCT ON list.
                for identity in layout:
                    self._check_key_type(
                        "DISTINCT", self._layout_name(identity),
                        self._layout_type(None, identity))
            buf = self.nplan.new_buffer()
            # Planner NDV estimate for the dedup keys (physical planner, execution_estimates.py);
            # -1 = unknown. Gates the sink's parvi front set.
            ndv_estimate = node.group_count_estimate
            key_ids = [layout[i] for i in on_idx] if on_idx else list(layout)
            self.nplan.set_distinct_sink(
                p, on_idx, buf,
                _estimate_to_int64(ndv_estimate, "distinct-count estimate for DISTINCT"),
                self._key_id_wide(key_ids), self._key_pack_types(key_ids))
            p2 = self.nplan.new_pipeline()
            self.nplan.set_buffer_source(p2, buf)
            return p2, layout

        if kind == "SortNode":
            (p, layout) = self._compile_only_child(in_edges, kind, node)
            self._lift_order_pin(p)
            spec, sink_layout = self._sort_spec(p, node.step.order_by, layout)
            emit, layout = self._emit_subset(node, sink_layout)
            spec, emit, _ = self._narrow_sink_input(p, sink_layout, spec, emit)
            buf = self.nplan.new_buffer()
            self.nplan.set_sort_sink(p, spec, buf, emit)
            p2 = self.nplan.new_pipeline()
            self.nplan.set_buffer_source(p2, buf)
            # Order-sensitive from here to the queue: one worker preserves the
            # sorted morsel order end to end.
            self.nplan.set_pipeline_dop(p2, 1)
            self._order_pins.add(p2)
            return p2, layout

        if kind == "SortedMergeNode":
            # A sort-aware OPTIMIZE over files each sorted on the key: the scan's
            # pipeline merges its files instead of feeding a sort
            # (docs/COMPACTION_SORTED_MERGE_DESIGN.md). The engine refuses any child
            # but a bare native parquet scan; the key must be a column it reads.
            (p, layout) = self._compile_only_child(in_edges, kind, node)
            if any(col.node_type != NodeType.IDENTIFIER for col, _a, _n in node.step.order_by):
                _unsupported("a sorted merge on a computed key")
            spec, layout = self._sort_spec(p, node.step.order_by, layout)
            self.nplan.set_sorted_merge_source(p, spec, int(node.step.sorted_merge_readahead))
            self._order_pins.add(p)
            return p, layout

        if kind == "HeapSortNode":
            (p, layout) = self._compile_only_child(in_edges, kind, node)
            self._lift_order_pin(p)
            limit = node.step.limit
            if limit is None or int(limit) < 0:
                _unsupported("a HeapSort without a positive LIMIT")
            spec, sink_layout = self._sort_spec(p, node.step.order_by, layout)
            emit, layout = self._emit_subset(node, sink_layout)
            spec, emit, _ = self._narrow_sink_input(p, sink_layout, spec, emit)
            self._arm_groupby_topk(in_edges[0][0], node.step.order_by, int(limit))
            buf = self.nplan.new_buffer()
            self.nplan.set_topn_sink(p, spec, int(limit), buf, emit)
            self._arm_topn_boundary(p, in_edges[0][0], node, int(limit))
            p2 = self.nplan.new_pipeline()
            self.nplan.set_buffer_source(p2, buf)
            self.nplan.set_pipeline_dop(p2, 1)
            self._order_pins.add(p2)
            return p2, layout

        if kind == "WindowNode":
            (p, layout) = self._compile_only_child(in_edges, kind, node)
            step = node.step
            partition_by = list(step.partition_by or [])
            order_by = list(step.order_by or [])
            window_fn_nodes = list(step.window_functions or [])
            part_cols = [col.schema_column.identity for col in partition_by]
            _refuse_window_null_placement(order_by)
            order_cols = [col.schema_column.identity for col, _asc, _nf in order_by]
            order_asc = [bool(asc) for _col, asc, _nf in order_by]
            # (kind code, output identity, argument identity or None, offset). The
            # argument is set only for the kinds that read a value from another row
            # (GATHERED_FUNCTIONS); `offset` is the kind's single constant integer
            # parameter — LAG/LEAD's row shift, NTILE's bucket count, NTH_VALUE's
            # 1-based position — and unused otherwise.
            funcs = [
                (
                    WINDOW_FUNCTIONS[fn_kind],
                    output_identity,
                    None if arg is None else arg.schema_column.identity,
                    int(offset),
                )
                for fn_kind, output_identity, arg, offset in window_fn_nodes
            ]
            if not funcs:
                _unsupported("a window node with no functions")
            # PARTITION BY / ORDER BY over a computed key (CAST(...), arithmetic,
            # etc.), and a window-function ARGUMENT that is itself an expression: project
            # each to a stream column first, then resolve by identity — mirrors
            # GroupedAggregateHashedNode's computed_keys and _sort_spec's
            # `computed` handling above.
            computed = [col for col in partition_by
                        if col.node_type != NodeType.IDENTIFIER]
            computed += [col for col, _asc, _nf in order_by
                         if col.node_type != NodeType.IDENTIFIER]
            computed += [arg for _k, _o, arg, _off in window_fn_nodes
                         if arg is not None and arg.node_type != NodeType.IDENTIFIER]
            if computed:
                layout = self._add_computed(p, computed, layout)
            # sort_spec = partition keys (ASC) then order keys (their direction);
            # the WindowSink assigns ranks per partition over that ordering.
            sort_spec = []
            for identity in part_cols:
                if identity not in layout:
                    _unsupported("a PARTITION BY column the engine could not resolve here")
                self._check_key_type(
                    "PARTITION BY", self._layout_name(identity),
                    self._layout_type(None, identity))
                sort_spec.append((layout.index(identity), True, True))
            for identity, asc in zip(order_cols, order_asc):
                if identity not in layout:
                    _unsupported("a window ORDER BY column the engine could not resolve here")
                self._check_key_type(
                    "window ORDER BY", self._layout_name(identity),
                    self._layout_type(None, identity))
                # Default placement only — _refuse_window_null_placement above.
                sort_spec.append((layout.index(identity), bool(asc), bool(asc)))
            fn_kinds = [int(k) for k, _out, _arg, _off in funcs]
            fn_names = [out for _k, out, _arg, _off in funcs]
            fn_offsets = [int(off) for _k, _out, _arg, off in funcs]
            # A navigation function's argument is a VALUE column, not a sort key:
            # it joins the sink's READ set (it must be buffered and survive input
            # narrowing) but never `sort_spec`, and key-type checking does not
            # apply — any gatherable type is legal.
            fn_args = []
            for _k, _out, arg_identity, _off in funcs:
                if arg_identity is None:
                    fn_args.append(-1)
                else:
                    if arg_identity not in layout:
                        _unsupported("a window function argument the engine could not resolve here")
                    fn_args.append(layout.index(arg_identity))
            # Set only by WindowTopKFusionStrategy — a fused `WHERE <rank> <= K`.
            top_k = -1 if step.top_k is None else int(step.top_k)

            # WindowTopKFusionStrategy's fused `rank <= K`, restricted to the shape
            # WindowTopKSink actually implements: a single ROW_NUMBER (not RANK/
            # DENSE_RANK — ties need every row's exact rank first, see WindowSink),
            # a single ORDER BY column of a fixed-width key type. Anything else
            # still gets the top_k win via WindowSink's post-rank filter, just not
            # this sink's O(n log K)-instead-of-O(n log n) win.
            use_topk_sink = (
                top_k >= 1
                and len(funcs) == 1
                and fn_kinds[0] == self._RANK_ROW_NUMBER
                and len(order_cols) == 1
                and self._layout_type(None, order_cols[0]) in self._TOPK_FAST_KEY_TYPES
            )
            buf = self.nplan.new_buffer()
            if use_topk_sink:
                part_idx = [idx for idx, _asc, _nf in sort_spec[: len(part_cols)]]
                order_idx, order_asc0, _order_nf0 = sort_spec[len(part_cols)]
                wide = self._key_id_wide(list(part_cols))
                self.nplan.set_window_topk_sink(
                    p, part_idx, order_idx, bool(order_asc0), top_k, fn_names[0], buf, wide,
                    self._key_pack_types(list(part_cols)))
                p2 = self.nplan.new_pipeline()
                self.nplan.set_buffer_source(p2, buf)
                # No dop=1 pin: WindowTopKSink never produces a globally sorted
                # stream the way WindowSink does (each partition is independently
                # ranked), and ROW_NUMBER's OVER carries no outer ordering promise
                # — nothing downstream relies on this pipeline's emit order.
                # No emit subset: WindowTopKSink is a different sink with its own
                # streaming materialization, untouched by this work.
                return p2, list(layout) + list(fn_names)

            # PARTITION BY / ORDER BY keys are spent once the ranks are assigned —
            # drop any the plan above does not read, over the INPUT layout only (the
            # window-function columns are appended after the gather, so they are not
            # in `emit`). A window function's argument column is READ at finalize, so it rides
            # through the narrowing via `extra_read` even when nothing above emits it.
            sink_layout = layout
            emit, layout = self._emit_subset(node, sink_layout)
            sort_spec, emit, fn_args = self._narrow_sink_input(
                p, sink_layout, sort_spec, emit, fn_args)
            self.nplan.set_window_sink(p, sort_spec, len(part_cols),
                                       fn_kinds, fn_names, fn_args, fn_offsets,
                                       top_k, buf, emit)
            p2 = self.nplan.new_pipeline()
            self.nplan.set_buffer_source(p2, buf)
            self.nplan.set_pipeline_dop(p2, 1)   # emits sorted — preserve the order
            self._order_pins.add(p2)
            return p2, list(layout) + list(fn_names)

        if kind == "FramedWindowNode":
            (p, layout) = self._compile_only_child(in_edges, kind, node)
            step = node.step
            partition_by = list(step.partition_by or [])
            order_by = list(step.order_by or [])
            part_cols = [col.schema_column.identity for col in partition_by]
            _refuse_window_null_placement(order_by)
            order_cols = [col.schema_column.identity for col, _asc, _nf in order_by]
            order_asc = [bool(asc) for _col, asc, _nf in order_by]
            # (kind code, output identity, argument expression or None, frame). The
            # argument stays an EXPRESSION: a computed one is projected to a stream
            # column below, same as the ranking window's navigation argument.
            funcs = [
                (FRAMED_AGGREGATE_FUNCTIONS[fn_kind], output_identity, arg, frame)
                for fn_kind, output_identity, arg, frame in step.window_functions or []
            ]
            if not funcs:
                _unsupported("a framed window node with no functions")
            if not order_cols:
                _unsupported("a window FRAME with no ORDER BY")

            # PARTITION BY / ORDER BY over a computed key, and a computed function
            # ARGUMENT (`SUM(a + b) OVER (...)`): project each to a stream column
            # first, then resolve by identity — mirrors WindowNode's identical need.
            computed = [col for col in partition_by if col.node_type != NodeType.IDENTIFIER]
            computed += [col for col, _asc, _nf in order_by if col.node_type != NodeType.IDENTIFIER]
            computed += [
                arg for _k, _out, arg, _frame in funcs
                if arg is not None and arg.node_type != NodeType.IDENTIFIER
            ]
            if computed:
                layout = self._add_computed(p, computed, layout)

            sort_spec = []
            for identity in part_cols:
                if identity not in layout:
                    _unsupported("a PARTITION BY column the engine could not resolve here")
                self._check_key_type(
                    "PARTITION BY", self._layout_name(identity),
                    self._layout_type(None, identity))
                sort_spec.append((layout.index(identity), True, True))
            for identity, asc in zip(order_cols, order_asc):
                if identity not in layout:
                    _unsupported("a window ORDER BY column the engine could not resolve here")
                self._check_key_type(
                    "window ORDER BY", self._layout_name(identity),
                    self._layout_type(None, identity))
                # Default placement only — _refuse_window_null_placement above.
                sort_spec.append((layout.index(identity), bool(asc), bool(asc)))

            # Each function's OUTPUT identity was pre-minted at plan time and its
            # true ColumnType resolved at bind time (`_aggregate_return_type`, off
            # the bound argument) — carried on the step's `outputs`
            # SchemaColumns (`window_functions` only has the bare identity). Folded
            # into the same identity -> (physical type, ColumnType) tracking every
            # other branch uses (`_layout_type`/`self._cts`), rather than a
            # bespoke lookup just for this node.
            for _kind, sc, _params, _frame in step.outputs or []:
                if sc.column_type is not None:
                    self._types[sc.identity] = sc.column_type.physical
                    self._cts[sc.identity] = sc.column_type

            fn_args = []
            for _kind_code, _out_identity, arg_node, _frame in funcs:
                if arg_node is None:
                    fn_args.append(-1)
                    continue
                arg_identity = arg_node.schema_column.identity
                if arg_identity not in layout:
                    _unsupported("a window function argument the engine could not resolve here")
                arg_idx = layout.index(arg_identity)
                arg_type = self._layout_type(None, arg_identity)
                if arg_type not in self._AGG_OPERAND_TYPES:
                    # Same split the plain (unframed) aggregate gate above makes, in
                    # the same words: MIN/MAX have a byte-lexicographic string order
                    # (framed_cmp_str, native_window_frame.hpp) and COUNT only reads
                    # validity, so both take the string family; SUM/AVG over a string
                    # have no meaning and are rejected here BY NAME AND TYPE.
                    #
                    # This branch used to fall through to `_check_key_type`, whose
                    # `_KEY_COLUMN_TYPES` admits the whole string family — so
                    # `SUM(varchar) OVER (ORDER BY ...)` returned garbage and
                    # `AVG(varchar) OVER (...)` segfaulted, while MIN/MAX returned
                    # the current row on every row. `_check_key_type` stays as the
                    # tail for genuinely unorderable types (ARRAY/INTERVAL/VARIANT),
                    # which is the job it was written for.
                    _fn_name = _FRAMED_KIND_NAMES[int(_kind_code)]
                    _string_arg = _fn_name in ("MIN", "MAX", "COUNT") and arg_type in (
                        DrakenType.VARCHAR, DrakenType.NVARCHAR, DrakenType.VARBINARY)
                    if not _string_arg:
                        if arg_type in self._KEY_COLUMN_TYPES:
                            _unsupported(
                                f"{md_syntax(_fn_name)} over a column of type "
                                f"{md_code(_type_name(arg_node.schema_column, arg_type))} "
                                f"in a window {md_syntax('FRAME')}"
                            )
                        self._check_key_type(
                            "window aggregate", self._layout_name(arg_identity), arg_type)
                fn_args.append(arg_idx)

            py_funcs = []
            for (_kind_code, out_identity, arg_node, frame), arg_idx in zip(funcs, fn_args):
                out_type = self._layout_type(None, out_identity)
                if out_type is None:
                    _unsupported("a window aggregate output the engine could not type here")
                out_logical = _logical_tuple(self._cts.get(out_identity))
                py_funcs.append((
                    int(_kind_code), out_identity, arg_idx, int(out_type.value), out_logical, frame
                ))

            sink_layout = layout
            emit, layout = self._emit_subset(node, sink_layout)
            sort_spec, emit, fn_args = self._narrow_sink_input(
                p, sink_layout, sort_spec, emit, fn_args)
            for i, (_kc, out_identity, _arg_idx, _ot, _ol, _fr) in enumerate(py_funcs):
                py_funcs[i] = (_kc, out_identity, fn_args[i], _ot, _ol, _fr)
            buf = self.nplan.new_buffer()
            self.nplan.set_framed_window_sink(p, sort_spec, len(part_cols), py_funcs, buf, emit)
            p2 = self.nplan.new_pipeline()
            self.nplan.set_buffer_source(p2, buf)
            self.nplan.set_pipeline_dop(p2, 1)   # emits sorted — preserve the order
            self._order_pins.add(p2)
            return p2, list(layout) + [out_identity for _kc, out_identity, _a, _ot, _ol, _fr in py_funcs]

        if kind == "ScalarGuardNode":
            # Runtime cardinality guard on an uncorrelated scalar subquery
            # (decorrelate_subquery's ScalarSubqueryGuard step). The decision
            # needs the WHOLE subquery result — the zero-row case must be told
            # apart from "no morsel yet" — so the leg is materialized into a
            # buffer (an ordinary breaker) and read back through the engine's
            # ScalarGuardSource: >1 row raises SQL's cardinality violation as a
            # DataError, 0 rows emits one all-NULL row, 1 row passes through.
            # Types are handed down plan-side for the NULL row, same plumbing
            # (and reason) as set_unmatched_build_source: they must not be
            # learned from a stream that legitimately carries nothing.
            (p, layout) = self._compile_only_child(in_edges, kind, node)
            buf = self.nplan.new_buffer()
            self.nplan.set_buffer_append_sink(p, buf)
            types, logical, element = self._payload_types(in_edges[0][0], layout)
            p2 = self.nplan.new_pipeline()
            self.nplan.set_current_identity(node.identity)
            self.nplan.set_current_display_name(node.kind)
            self.nplan.set_scalar_guard_source(p2, buf, list(layout),
                                               types, logical, element)
            # At most one row can flow — nothing to parallelise.
            self.nplan.set_pipeline_dop(p2, 1)
            return p2, layout

        if kind == "LimitNode":
            (p, layout) = self._compile_only_child(in_edges, kind, node)
            # "First N of the stream" is only deterministic when one worker claims
            # morsels in stream order — LIMIT pins its pipeline to dop 1 (halt stops
            # the source early, so this is bounded work, not a full serial scan).
            self.nplan.set_pipeline_dop(p, 1)
            self._order_pins.discard(p)   # the first N depend on the order — keep the pin
            # No limit (OFFSET-only) and no offset are both None.
            limit = node.step.limit
            offset = node.step.offset
            self.nplan.add_limit(
                p,
                None if offset is None else int(offset),
                None if limit is None else int(limit),
            )
            return p, layout

        if kind == "UnionNode":
            # Positional alignment (mirrors UnionNode._push_impl): each leg's first
            # N columns become the union's column_ids; legs stream into ONE shared
            # buffer (UNION ALL — any DISTINCT sits above as its own node).
            ids = [column.schema_column.identity for column in node.columns]
            if not ids:
                _unsupported("a UNION with no output columns")
            if len(in_edges) < 2:
                _unsupported(f"a UNION with {len(in_edges)} legs")
            # One buffer per leg, read back in leg order: the legs run at the same time,
            # and a single shared buffer would hand the union's rows out in the order the
            # legs happened to finish. Each leg's pipelines are the ones created while it
            # compiles - contiguous, in dependency order, and ending in the pipeline that
            # appends to the leg's buffer - which is exactly the range the engine runs
            # concurrently with the other legs' (a leg shares nothing with its siblings but
            # read-only inputs, a shared CTE's finished buffer).
            leg_buffers = []
            leg_ranges = []
            for provider, _target, _label in in_edges:
                first = self.nplan.pipeline_count()
                (lp, llayout) = self.compile_node(provider)
                if len(llayout) < len(ids):
                    _unsupported("a UNION leg narrower than the union schema")
                if lp != self.nplan.pipeline_count() - 1:
                    _unsupported("a UNION leg whose head pipeline is not the last it created")
                leg_buf = self.nplan.new_buffer()
                # The per-leg align/append is this UNION's plumbing — attribute it here,
                # not to the leg whose identity compile_node just left current.
                self.nplan.set_current_identity(node.identity)
                self.nplan.set_current_display_name(node.kind)
                self.nplan.add_select(lp, list(range(len(ids))), ids)
                self.nplan.set_buffer_append_sink(lp, leg_buf)
                leg_buffers.append(leg_buf)
                leg_ranges.append((first, lp))
            if not self._in_recursive_term:
                self.nplan.add_concurrent_span(leg_ranges)
            self.nplan.set_current_identity(node.identity)
            self.nplan.set_current_display_name(node.kind)
            p2 = self.nplan.new_pipeline()
            self.nplan.set_concat_buffer_source(p2, leg_buffers)
            # The output keeps the left leg's identities but carries the coerced type.
            self._remember_types(node.columns)
            return p2, ids

        if kind == "UnnestJoinNode":
            return self._compile_unnest(in_edges, node)

        if node.is_join:
            return self._compile_join(nid, node)

        _unsupported(f"the {kind} operator")

    def _group_key_emit(self, node, group_cols, having):
        """One flag per GROUP BY key: does anything above the aggregate read its VALUES?

        Grouping identity in the native sink is the 64-bit key hash — the same contract
        DISTINCT uses — so a key nothing above reads still has to be HASHED to separate
        the groups, but its values never have to be stored. A False here kills the
        per-group key store's copy of that column (`GBPartition::keycols`), not merely
        the output column: the store is what makes the extra key expensive, and the
        extra key is precisely what drives the group count.

        `pre_update_columns` is snapshotted BEFORE this node's own columns are
        collected, so it is exactly "what is still wanted after the grouping" and never
        contains the GROUP BY keys themselves. Empty means UNKNOWN — keep everything.

        HAVING is the one thing that is live but not in that set: predicate_pushdown
        folds it ONTO this node, so it is part of the node's own columns, and
        `_apply_having` lowers it over the aggregate's OUTPUT layout. A key referenced
        only there (`HAVING COUNT(*) > 1 OR l_orderkey > 5` — the AND form gets pushed
        below the aggregate instead) is still live at that point and must be emitted.
        """
        from opteryx.expression import get_all_nodes_of_type

        live = set(node.pre_update_columns)
        if not live:
            return [True] * len(group_cols)
        if having is not None:
            live.update(
                reference.schema_column.identity
                for reference in get_all_nodes_of_type(having, (NodeType.IDENTIFIER,))
                if reference.schema_column is not None
            )
        emitted = set(_live_positions(group_cols, live))
        return [position in emitted for position in range(len(group_cols))]

    def _apply_having(self, p, having, layout, sink_pipeline=None):
        """HAVING rides ON the grouped aggregate step (`having_condition` — there
        is NO separate FilterNode in the plan). Silently ignoring it returned
        UNFILTERED groups — a wrong answer. Lower it as a post-aggregate c-native
        filter over the aggregate's output layout (group keys + agg result
        columns).

        `sink_pipeline` names a GROUP BY sink whose output layout is `layout`: the
        filter then runs inside its finalize, before the output buffer. A HAVING that
        needs a computed ARRAY operand hoisted into its own column cannot (the hoist is
        an operator, and the sink runs none), so it filters after the buffer instead."""
        if having is None:
            return
        # Same computed-ARRAY-operand hoist as the FilterNode branch (see
        # compile_node) — HAVING lowers through the identical _lower_expression
        # gate, so it needs the identical fix. Narrow back afterward; callers don't
        # capture a returned layout from this method, so `layout` must stay accurate
        # for whatever runs after add_expr_filter on this same pipeline.
        hoisted_layout = self._hoist_array_operands(p, [having], list(layout))
        # The group keys the aggregate emitted are columns now; read them as columns.
        having = self._bind_precomputed_subexpressions(having, hoisted_layout)
        bc = self._lower_expression(having, "a HAVING predicate")
        if sink_pipeline is not None and hoisted_layout == layout:
            self.nplan.set_groupby_having(sink_pipeline, bc, list(layout))
            return
        self.nplan.add_expr_filter(p, bc, hoisted_layout)
        if hoisted_layout != layout:
            indices = [hoisted_layout.index(identity) for identity in layout]
            self.nplan.add_select(p, indices, list(layout))

    def _emit_subset(self, node, layout):
        """The EMIT set for a sort/window sink, plus the layout it produces.

        Returns ``(emit, layout)`` where ``emit`` is ``None`` (emit every column) or
        the list of `layout` positions still wanted above this node, in order.

        These operators buffer their input, build keys from it, order it, and then
        materialize the result with a row gather. The gather is the expensive half —
        a two-pass arena rebuild per string column — so the ORDER BY / PARTITION BY
        key has to be dropped HERE, the moment the permutation exists. A select above
        the sink would only free a buffer that had already been built and paid for.

        Reading the key and emitting it are separate questions: the sort spec still
        indexes the full input layout, and the sink still reads the key off the
        buffered input, so a key excluded here is sorted on exactly as before.

        An empty `pre_update_columns` means UNKNOWN, not "nothing is wanted", so it
        keeps every column. An empty RESULT is different and is honoured: a
        `COUNT(*)` over an ordered subquery genuinely wants zero columns out."""
        live = node.pre_update_columns
        if not live:
            return None, layout
        emit = _live_positions(layout, live)
        if len(emit) == len(layout):
            return None, layout      # nothing dead — stay on the untouched path
        return emit, [layout[i] for i in emit]

    def _narrow_sink_input(self, p, layout, spec, emit, extra_read=None):
        """Drop what a sort/window sink would BUFFER for nothing, before it buffers it.

        ``extra_read`` names layout positions the sink READS beyond the sort keys —
        a window function's argument column — which must survive the narrowing and
        be remapped like the spec. It is returned remapped as the third element;
        ``None`` in, ``None`` out.

        `_emit_subset` above stops a spent column being MATERIALIZED into the output.
        This stops a different column being HELD AT ALL. These sinks are breakers:
        every input morsel is retained until finalize, so a column that is neither a
        sort key (the READ set) nor in `emit` (the EMIT set) is kept alive for the
        whole query and then dropped. The clearest case is a semi-join probe key —
        the probe stream is not narrowed by the join, so the key rides into the sort
        with no reader left.

        A select AFTER the sink cannot fix this and a narrower emit set cannot
        either: the memory is spent at sink time. ColumnSelectOperator can, and is
        the right tool — it is zero-copy (it moves the column's shared owner), so
        this costs one pointer copy per kept column per morsel and lets the dead
        column's buffers go as each morsel passes through.

        Returns the remapped ``(spec, emit)``, both indexing the NARROWED input. The
        layout the sink PRODUCES is unchanged — `emit` still names the same
        identities in the same order — so callers keep using `_emit_subset`'s layout.

        ``emit is None`` means the live set is unknown, and unknown means keep
        everything: with no EMIT set there is no column this can prove dead."""
        extra = [i for i in (extra_read or []) if i >= 0]
        if emit is None:
            return spec, emit, extra_read
        keep = sorted({idx for idx, _ascending, _nulls_first in spec} | set(emit) | set(extra))
        if len(keep) == len(layout):
            return spec, emit, extra_read
        self.nplan.add_select(p, keep, [layout[i] for i in keep])
        position = {old: new for new, old in enumerate(keep)}
        return ([(position[idx], ascending, nulls_first) for idx, ascending, nulls_first in spec],
                [position[i] for i in emit],
                None if extra_read is None
                else [position[i] if i >= 0 else i for i in extra_read])

    # Aggregates whose grouped result the GROUP BY sink can rank in place (their emit
    # is a pure read of the lanes). MEDIAN / APPROX_* / ARRAY_AGG / CIDR_AGG are not
    # ranked there — an ORDER BY on one simply leaves the fusion unarmed.
    _TOPK_RANKABLE_AGG_FNS = frozenset({
        "CountStar", "Count", "CountDistinct", "Sum", "Avg", "Min", "Max", "AnyValue",
        "Stddev", "StddevSamp", "VarPop", "VarSamp", "Corr",
    })

    # Integer widths whose +/- an integer literal below 2**31 binds INT64 and so cannot
    # overflow (|operand| < 2**32, |literal| < 2**31, exact result < 2**33).
    _TOPK_NARROW_INT_TYPES = frozenset({
        DrakenType.INT8, DrakenType.INT16, DrakenType.INT32,
        DrakenType.UINT8, DrakenType.UINT16, DrakenType.UINT32,
    })

    def _projection_cannot_raise(self, col, gb_outputs):
        """True when the projection column ``col`` is provably unable to raise, from
        plan-time types alone (docs/GROUPBY_TOPK_THROUGH_PROJECTION_DESIGN.md §4).

        The one accepted shape: ``<GROUP BY output of an integer type of at most 32
        bits> +/- <integer literal below 2**31 in magnitude>`` (either order) whose
        resolved type is INT64. The exact result stays below 2**33, so it cannot
        overflow INT64; there is no division, cast or function call. Anything else
        (INT64 operands, ``*``, ``/``, CAST, any function, nesting, a non-key column)
        returns False and leaves the top-k fusion unarmed, because evaluating it on
        fewer rows could stop raising an error the unfused plan raises."""
        if col.node_type != NodeType.BINARY_OPERATOR or col.value not in ("Plus", "Minus"):
            return False
        if _physical_type(col.schema_column) != DrakenType.INT64:
            return False
        operand, literal = col.left, col.right
        if operand is None or literal is None:
            return False
        if operand.node_type == NodeType.LITERAL:
            operand, literal = literal, operand
        if operand.node_type != NodeType.IDENTIFIER or literal.node_type != NodeType.LITERAL:
            return False
        if operand.schema_column is None or operand.schema_column.identity not in gb_outputs:
            return False
        if _physical_type(operand.schema_column) not in self._TOPK_NARROW_INT_TYPES:
            return False
        if literal.value is None or _physical_type(literal.schema_column) != DrakenType.INT64:
            return False
        return -(1 << 31) < literal.value < (1 << 31)

    def _arm_groupby_topk(self, child_nid, order_by, limit):
        """GROUP BY -> ORDER BY <aggregate> LIMIT k fusion
        (docs/GROUPBY_TOPK_FUSION_DESIGN.md).

        When the HeapSort's input is a GROUP BY reached through nothing but pure
        column selects, and its ORDER BY leads with that GROUP BY's aggregates, the
        GROUP BY sink is told to emit only each hash partition's top ``limit`` groups.
        The HeapSort itself is compiled unchanged and still produces the exact
        answer; this only shrinks what reaches it, sparing the key gather and emit
        of every group that cannot win.

        A plan-SHAPE decision, made once here. Every condition is about correctness:
        * rows-preserving GROUP BY (no HAVING, no ROLLUP) — cutting groups before a
          HAVING could keep ones it removes and drop ones it keeps;
        * nothing in between EVALUATES anything that can raise: every projection
          column is a GROUP BY output already in the stream (the binder resolves a
          repeated expression — `COUNT(*)`, a computed key — to that column, and
          `_add_computed` skips it), a literal, or a computation provably unable to
          raise (`_projection_cannot_raise`: narrow-integer key +/- a small integer
          literal, which binds INT64). Any other computation evaluated on fewer rows
          could stop raising an error the unfused plan raises;
        * the ORDER BY's LEADING keys are rankable aggregates of that GROUP BY
          (matched by identity — `ORDER BY COUNT(*)` binds to the aggregate's own
          output); if it continues past them (onto a group key or an expression),
          groups tied with the k-th on the leading keys are all kept and the
          HeapSort breaks the tie.
        """
        if limit <= 0:
            return
        chain = []
        nid = child_nid
        node = self.plan[nid]
        while node.kind == "ProjectionNode":
            chain.append(node.step)
            edges = list(self.plan.ingoing_edges(nid))
            if len(edges) != 1:
                return
            nid = edges[0][0]
            node = self.plan[nid]
        if node.kind != "GroupedAggregateHashedNode":
            return
        entry = self._groupby_sinks.get(node.identity)
        if entry is None:
            raise InvalidInternalStateError(
                "GROUP BY top-k fusion: the GROUP BY below this HeapSort was not "
                "registered when it compiled")
        gb_pipeline, spec_identities, spec_fns, rows_preserving, gb_outputs = entry
        if not rows_preserving:
            return
        for step in chain:
            projected = (list(step.hoisted_columns or []) + list(step.columns or [])
                         + list(step.passthrough_columns or []))
            for col in projected:
                if col.node_type == NodeType.LITERAL:
                    continue
                if col.schema_column is not None and col.schema_column.identity in gb_outputs:
                    continue
                if self._projection_cannot_raise(col, gb_outputs):
                    continue
                return
        keys = []
        for col, ascending, nulls_first in order_by:
            if col.schema_column is None:
                break
            identity = col.schema_column.identity
            if identity not in spec_identities:
                break
            spec_index = spec_identities.index(identity)
            if spec_fns[spec_index] not in self._TOPK_RANKABLE_AGG_FNS:
                break
            keys.append((spec_index, bool(ascending), bool(nulls_first)))
        if not keys:
            return
        self.nplan.set_groupby_topk(gb_pipeline, keys, limit, len(keys) < len(order_by))

    def _sort_spec(self, p, order_by, layout):
        if not order_by:
            _unsupported("an ORDER BY with no keys")
        computed = [col for col, _asc, _nf in order_by
                    if col.node_type != NodeType.IDENTIFIER]
        if computed:
            layout = self._add_computed(p, computed, layout)
        spec = []
        for col, ascending, nulls_first in order_by:
            identity = col.schema_column.identity
            if identity not in layout:
                _unsupported("an ORDER BY key the engine could not resolve here")
            self._check_key_type(
                "ORDER BY", col.schema_column.name or identity,
                self._layout_type(None, identity))
            spec.append((layout.index(identity), bool(ascending), bool(nulls_first)))
        return spec, layout

    def _compile_only_child(self, in_edges, kind, node):
        if len(in_edges) != 1:
            _unsupported(f"a {kind} with {len(in_edges)} inputs")
        result = self.compile_node(in_edges[0][0])
        # The child's own compile stamped ITS identity as current; restore this node's
        # so the operators/sink this branch is about to build are attributed here.
        self.nplan.set_current_identity(node.identity)
        self.nplan.set_current_display_name(node.kind)
        return result

    @staticmethod
    def _parquet_field_names(scan):
        """See BaseTable.parquet_field_names; a function over files has no table to ask."""
        return None if scan.connector is None else scan.connector.parquet_field_names()

    @staticmethod
    def _declared_nested_shapes(scan, read_scs):
        """{column name: NestedField.flatten()} for each projected column the scan's source declared a
        nested shape for (a catalog table), which every data file is verified against."""
        if scan.connector is None:
            return None
        declared = scan.connector.declared_nested_fields()
        if not declared:
            return None
        shapes = {
            sc.name: declared[sc.field_id].flatten()
            for sc in read_scs
            if sc.field_id is not None and sc.field_id in declared
        }
        return shapes or None

    def _classify_scan_columns(self, read_scs):
        """Per-column native-decode classification for a scan read-set.

        Returns ``(kinds, string_types, decimal_columns, logical_coerce,
        widen_types, bad_type)``, the five plan-time arrays the native Source
        needs (all parallel to ``read_scs``) plus, on refusal, the offending DrakenType's NAME (or "NONE"
        when the column carries no physical tag at all) so the caller can record a
        `non_admissible_kind:<T>` residual. ``bad_type`` is None on success.

        Shared by `_native_scan_plan` (one read-set) and `_latmat_scan_plan` (which
        classifies its pass-1 and pass-2 read-sets separately) so the two cannot
        disagree about what a column decodes to.
        """
        kinds = []
        string_types = []
        # WP-11: parallel to read_scs. decimal_columns[i]=1 routes an int64-backed
        # DECIMAL DK_POOL column to the native decimal decoder; logical_coerce[i]
        # packs the DATE/TIMESTAMP/TIME/DECIMAL retag kind + unit / precision-scale
        # (LC_* packing mirrored from native_parquet_scan_source.hpp). 0 = none.
        decimal_columns = []
        # The DECLARED numeric width, for a column whose type is a plain integer or
        # float width (0 = no widening). A file may store the column narrower — a
        # legal schema evolution, and what ALTER COLUMN ... TYPE leaves behind since
        # it rewrites nothing — and the native Source coerces those to this width so
        # every file in the relation presents one type. A column carrying a logical
        # descriptor (DECIMAL, temporal, IPv4) gets 0: the descriptor does not
        # survive a width cast, which is why `is_legal_widen` refuses those too.
        widen_types = []
        logical_coerce = []
        for sc in read_scs:
            pt = _physical_type(sc)
            coerce = _wp11_logical_coerce(sc, pt)
            # WP-11: parquet TIME binds to a TIME64 schema type. It decodes
            # through the int path (the "int" footer gate admits the time[...]
            # logical annotation); `_time_coerce` then has the native Source rescale
            # it to microseconds and emit TIME64 + LogicalKind.TIME.
            if pt in _INT_KIND_TYPES:
                # Every integer width, signed and unsigned. The schema declares the
                # column's REAL width now (see _rugo_schema._integer_column_type),
                # so this can no longer key on INT64 alone — a narrow column would
                # otherwise fail the scan closed as non-admissible. The native
                # Source decodes each width exactly (DK_INT8/16/32, DK_UINT8/16/32/64)
                # and the "int" footer gate admits the whole int/uint logical family.
                # A plain integer is qualified with its DECLARED width ("int:int8"):
                # the gate admits a file stored at that width or narrower (the
                # Source widens it, `widen_types`) and refuses a wider one, which
                # nothing here can narrow. TIME and IPv4 (descriptor-carrying, no
                # widen target) stay bare.
                widen = _widen_target(sc, pt)
                kinds.append(f"int:{pt.name.lower()}" if widen else "int")
                string_types.append(0)
                decimal_columns.append(0)
                widen_types.append(widen)
                logical_coerce.append(_ipv4_coerce(sc, pt) or _time_coerce(sc, pt))
            elif pt == DrakenType.FLOAT32:
                kinds.append("float32")
                string_types.append(0)
                decimal_columns.append(0)
                widen_types.append(_widen_target(sc, pt))
                logical_coerce.append(0)
            elif pt == DrakenType.FLOAT64:
                kinds.append("float64")
                string_types.append(0)
                decimal_columns.append(0)
                widen_types.append(_widen_target(sc, pt))
                logical_coerce.append(0)
            elif pt in (DrakenType.VARCHAR, DrakenType.NVARCHAR, DrakenType.VARBINARY,
                        DrakenType.VARIANT):
                # WP-01: string columns decode natively (DK_VARCHAR / DK_VARCHAR_DICT
                # / DK_POOL string). Carry the declared physical type so the native
                # Source tags each vector with it.
                # VARIANT is German-string storage holding JSON text (buffers.h), so
                # it is a string column here, tagged VARIANT like every other.
                kinds.append("varchar")
                string_types.append(pt.value)
                widen_types.append(0)
                decimal_columns.append(0)
                logical_coerce.append(0)
            elif pt == DrakenType.UUID:
                # FLBA(16) + UUID → DK_UUID / DK_UUID_DICT, self-describing (no
                # descriptor); the footer gate admits only a uuid-annotated FLBA(16).
                kinds.append("uuid")
                string_types.append(0)
                widen_types.append(0)
                decimal_columns.append(0)
                logical_coerce.append(0)
            elif pt == DrakenType.INTERVAL:
                # FLBA(12) + INTERVAL → DK_INTERVAL / DK_INTERVAL_DICT, self-describing;
                # the footer gate admits only an interval-annotated FLBA(12).
                kinds.append("interval")
                string_types.append(0)
                widen_types.append(0)
                decimal_columns.append(0)
                logical_coerce.append(0)
            elif pt == DrakenType.BOOL:
                # WP-11: BOOLEAN → DK_BOOL dense, self-describing (no descriptor).
                kinds.append("bool")
                string_types.append(0)
                widen_types.append(0)
                decimal_columns.append(0)
                logical_coerce.append(0)
            elif pt == DrakenType.VECTOR_FP16:
                # D-7: FINITE_VECTOR(n) of FLOAT16. Repetition levels route it to
                # DK_POOL; rugo serializes it already in VECTOR_FP16 layout (wire tag
                # 27). The footer gate admits only `vector_fp16(n)` at the declared n.
                lg = sc.column_type.logical
                dim = int(lg.dimension) if lg is not None and lg.dimension else 0
                if dim <= 0 or dim > 0x7FFFFF:
                    return kinds, string_types, decimal_columns, logical_coerce, widen_types, pt.name
                kinds.append(f"vector_fp16:{dim}")
                string_types.append(0)
                widen_types.append(0)
                decimal_columns.append(0)
                logical_coerce.append(_LC_VECTOR_FP16 | (dim << 8))
            elif pt == DrakenType.ARRAY:
                # R6: a parquet LIST column. The decode worker finishes it (DK_LIST) and
                # `array_columns` (built by the caller from the same read_scs order)
                # marks it. The element type comes from the file, so nothing needs
                # packing for it — except ARRAY<TIMESTAMP>, whose int64 leaf needs the
                # unit-carrying retag.
                kinds.append("array")
                string_types.append(0)
                widen_types.append(0)
                decimal_columns.append(0)
                logical_coerce.append(_r6_array_element_coerce(sc))
            elif coerce is not None:
                # WP-11: DECIMAL / DATE / TIMESTAMP / TIME. `coerce` is (kind_str,
                # is_int64_decimal, packed) — None here means the logical descriptor
                # was missing/out-of-range, so fail the scan closed (below).
                kind_str, is_int64_decimal, packed = coerce
                if pt in (DrakenType.DECIMAL, DrakenType.DECIMAL128):
                    # The footer gate admits only files whose decimal is EXACTLY
                    # the declared one: neither decimal path rescales, so another
                    # precision/scale would be read under the declared descriptor
                    # (int64-backed) or mix descriptors in one column (int128).
                    lg = sc.column_type.logical
                    if lg is None or lg.precision is None or lg.scale is None:
                        return kinds, string_types, decimal_columns, logical_coerce, widen_types, pt.name
                    kind_str = f"{kind_str}:decimal({int(lg.precision)},{int(lg.scale)})"
                kinds.append(kind_str)
                string_types.append(0)
                widen_types.append(0)
                decimal_columns.append(1 if is_int64_decimal else 0)
                logical_coerce.append(packed)
            else:
                # R6: a read-set column (projected OR role-3 filter-only) of a
                # not-yet-admissible kind fails the whole scan closed. Deliberate
                # strict check: role-3 columns must also be native-admissible.
                # Carry the offending DrakenType so R6 can be sub-censused by type.
                # `pt` is the column's physical type; it is None when the column's
                # ColumnType carries no physical tag at all, so guard the lookup.
                #
                # ARRAY used to be the dominant reason code here and is now CLOSED
                # (see the DrakenType.ARRAY branch above). What still lands here is
                # STRUCT/MAP (`json`-annotated), a DECIMAL or temporal column whose
                # logical descriptor is missing/out of range (`_wp11_logical_coerce`
                # returning None), and anything else with no native decode.
                return kinds, string_types, decimal_columns, logical_coerce, widen_types, (
                    pt.name if pt is not None else "NONE")
        return kinds, string_types, decimal_columns, logical_coerce, widen_types, None

    def _skene_scan_plan(self, scan):
        """Plan-time setup for the zero-Python skene Source.

        Returns `(SkeneScanPlan, filter_bc | None, read_layout, emit_ids)`, or None
        when this scan is not a shape the native Source serves — today only the
        zero-projection, zero-predicate (bare COUNT(*)) case, which needs the
        materialized path's genuine zero-column morsel. Declining is a fallback to
        a slower CORRECT path, never a wrong answer.

        The scan's READ SET is the projection plus any column only a pushed
        predicate touches (`_skene_scan_config` builds it, projection first). The
        Source decodes the read set, filters it, then emits `emit_indices` — so a
        predicate-only column never leaves the scan and no downstream Select is
        needed.

        `filter_bc` is the PUSHED predicate. `FileSystemTable.can_push` accepts for
        skene (architect ruling, 2026-08-21), which means the pushdown strategy
        CONSUMED the Filter node: nothing above this scan re-applies the predicate,
        so lowering it here is a correctness obligation, not an optimization. It is
        lowered through `_lower_expression` — the same admission gate
        `add_expr_filter` enforces for a Filter node — so a predicate that can be a
        Filter can be a reader-side filter, and there is no shape that pushes but
        cannot then run. (`_lower_scan_predicate` is deliberately NOT used: its
        three consumers all DECLINE to a broader path on a non-c-native program,
        and this one has no broader path to decline to.)

        `retag_units` is the ONE sanctioned type divergence between the plan and
        a skene footer: a column the plan declares TIMESTAMP64 may be stored as
        INT64, because TimestampCastSinkStrategy sank a `col::TIMESTAMP[unit]`
        into the scan and the temporal-ness comes from SQL, not the file. The
        entry carries the unit for that column (draken's code, as `_wp11_unit`)
        and -1 for every other column, so the Source can permit exactly this
        retag and keep failing loud on every other mismatch.
        """
        from opteryx.operators._operators import SkeneScanPlan
        from opteryx.connectors.skene_io import resolve_skene_coalesce_tuning

        read_columns = scan.skene_read_schema_columns or []
        predicates = list(scan.predicates or [])
        if not read_columns:
            # No projection AND no predicate columns == bare COUNT(*). A pushed
            # predicate always contributes its columns to the read set, so this
            # cannot be a case of silently dropping one.
            if predicates:
                raise RuntimeError(
                    "compiler: skene scan carries pushed predicates but an empty "
                    "read set — _skene_scan_config must add every predicate "
                    "column, and the materialized path cannot apply a predicate"
                )
            return None

        read_layout = [sc.identity for sc in read_columns]
        emit_ids = [col.schema_column.identity for col in (scan.columns or [])]
        emit_indices = [read_layout.index(identity) for identity in emit_ids]
        filter_bc = None
        zone_terms = []
        if predicates:
            filter_bc = self._lower_expression(
                self._compose_predicate_nodes(predicates), "a WHERE predicate"
            )
            # ROW-GROUP zone map. A .skene file footer carries per-row-group
            # min/max ordinals, so a row group provably holding no matching row is
            # never decoded. The terms are resolved by the Manifest, which owns the
            # ordinal dialect and every soundness rule around it; the Source does
            # integer comparisons and nothing else.
            #
            # These terms are an OPTIMIZATION on top of the reader-side filter, not
            # a substitute for it: a surviving row group is still filtered row by
            # row, so a term this cannot express costs a decode and never an
            # answer. Absent for a manifest whose bounds are not ordinal — and a
            # skene manifest's always are (FileSystemConnector's SKENE branch).
            manifest = scan.manifest
            if manifest is not None:
                # By PHYSICAL name: the Source matches these against each file's
                # own footer schema, which is file-named. `sc.name` is the same
                # spelling `read_columns` uses.
                zone_terms = manifest.ordinal_zone_map_terms(predicates, plan_context=self.plan_context)
        # Columns the optimizer proved are read ONLY through length-answerable
        # operations (LengthOnlyColumnStrategy). This is the identity -> positional
        # translation point — identities do not cross the native boundary — and it
        # is over the READ SET, so a predicate-only column is covered too. skene
        # stores a string column's slots and its long-form payload arena in
        # SEPARATE sections, so honouring this is not a cheaper copy: the arena is
        # never decoded, never copied and never faulted in. No kill switch of its
        # own: FEATURE_DISABLE_LENGTH_ONLY_COLUMN unregisters the strategy, so the
        # annotation is simply absent and this list is all zeros.
        _length_only_ids = scan._length_only_columns or frozenset()
        length_only = [1 if sc.identity in _length_only_ids else 0 for sc in read_columns]
        splan = SkeneScanPlan(
            list(scan.skene_files),
            [sc.name for sc in read_columns],
            read_layout,
            [sc.column_type.physical.value for sc in read_columns],
            [
                _wp11_unit(sc) if sc.column_type.physical == DrakenType.TIMESTAMP64 else -1
                for sc in read_columns
            ],
            emit_indices,
            zone_terms,
            length_only,
            resolve_skene_coalesce_tuning(scan.properties.variables),
        )
        splan.scan_identity = scan.identity
        # Statistics coverage (P3), decided HERE at plan time: the row groups an
        # ungrouped aggregate above can be answered for from footer statistics
        # are classified now and skipped by the Source's claim builder. skene's
        # one retag is TIMESTAMP-over-INT64 (retag_units), which moves no value
        # coverage admits, but is refused for the same reason as parquet's.
        coverage, coverage_request = self._coverage_for_scan(
            scan, predicates,
            {sc.name for sc in read_columns if sc.column_type.physical == DrakenType.TIMESTAMP64})
        if coverage is not None:
            splan.plan_coverage(coverage)
            if splan.covered_row_groups:
                self._coverage_seeds[scan.identity] = (coverage_request, splan.coverage_seed)
        return splan, filter_bc, read_layout, emit_ids

    def _latmat_consumers(self, nid, has_pushed_predicate):
        """The residual Filter chain and the HeapSort sitting directly above the
        scan at ``nid``, or None when the plan is not that shape. Used by the skene and
        Vortex two-pass Sources.

        Shape: ``SkeneReadNode | VortexReadNode -> FilterNode* -> HeapSortNode``. The chain is 0..N
        Filters. ZERO is now the ordinary case: `FileSystemTable.can_push` accepts
        for skene (architect ruling, 2026-08-21), so the pushdown strategy CONSUMES
        the Filter and the predicate arrives on `scan.predicates` instead — which
        is why ``has_pushed_predicate`` is required to accept an empty chain.
        Accepting it unconditionally would admit an unfiltered
        ``ORDER BY ... LIMIT`` scan as a two-pass shape with no predicate to
        evaluate. 1..N Filters still occur, for conjuncts the connector declined
        (SplitConjunctivePredicatesStrategy makes one Filter per conjunct;
        PredicateOrderingStrategy may merge them back into one AND tree — both
        shapes are accepted). Anything else between the scan and the sort (a
        Projection, a second consumer, a Join) declines.

        A residual Filter that is left here STAYS in the plan and re-runs; a pushed
        predicate does not exist anywhere else, so pass 1 applying it is the only
        thing that applies it. Both are composed into the pass-1 program by
        `_skene_latmat_scan_plan`. This is the physical plan, so what it reads is
        FINAL — no optimizer strategy can rewrite it afterwards."""
        filters = []
        node_id = nid
        while True:
            out_edges = list(self.plan.outgoing_edges(node_id))
            # plan edges are (source, target, relationship).
            if len(out_edges) != 1:
                return None
            node_id = out_edges[0][1]
            consumer = self.plan[node_id]
            if consumer is None:
                return None
            consumer_kind = consumer.kind
            if consumer_kind == "FilterNode":
                filters.append(consumer)
                continue
            if consumer_kind == "HeapSortNode" and (filters or has_pushed_predicate):
                return filters, consumer
            return None

    def _skene_latmat_scan_plan(self, scan, nid):
        """Plan-time setup for the two-pass late-materialization skene Source
        (`NativeSkeneLatmatScanSource`), or None when this scan is not that shape.

        The shape is `SELECT <wide> FROM t WHERE <pred> ORDER BY <col> LIMIT n` — the
        parquet path's R3 (`fused_topn`), which is the whole of skene's ClickBench
        deficit (Q24: 7755ms skene against 787ms parquet on the same data, measured
        2026-08-08). Pass 1 decodes only the predicate columns plus the sort key for
        every file; pass 2 decodes the full projection for just the files still
        holding a top-n candidate.

        This is a DIFFERENT saving from the single-pass Source's reader-side filter,
        and the two compose. The reader-side filter saves the engine Filter's work;
        late materialization saves DECODE work — the 104 columns Q24 never looks at,
        for the 99M rows it discards. Both routes now take their predicate from the
        same place: `scan.predicates` (pushed — `can_push` accepts for skene since
        the 2026-08-21 ruling) plus any residual Filter the connector declined,
        which `_latmat_consumers` reads off the plan above the scan.

        Safety. Pass 1 drops a row only if it fails the predicate or is strictly
        worse than the n-th best surviving sort key (the downstream TopNSink would
        have dropped that one). A residual Filter left in the plan re-runs over the
        survivors and cannot change the answer. A PUSHED conjunct has no such
        backstop — pass 1 is the only thing that applies it — which is why the
        program below composes the pushed conjuncts and the residual ones together
        and why an inadmissible one must DECLINE (falling through to the single-pass
        Source, which applies it) rather than be skipped.

        Gates, and why each one is here:
          * `skene_late_materialization_min_deferred_columns` — the projection has to
            be materially wider than the pass-1 set. This is what keeps two passes
            away from the narrow-projection shapes (Q25/26/27, one projected column),
            where deferring buys nothing and costs a second open. It also bounds the
            downside: pass 2 re-decodes the pass-1 columns as part of the projection,
            so the worst case is one full scan PLUS pass 1 — capped at the pass-1
            columns' share, which this gate keeps small.
          * `skene_late_materialization_max_selectivity` — mirrors the parquet gate.
            A weak predicate makes two passes cost more than one, and it is also what
            bounds pass 1's live set (one sort key + one row position per survivor,
            held across the barrier until the boundary is known).

        There is no runtime abandon-after-N: the native parquet Source has
        none either, and skene's per-file barrier has no incremental point at which
        to abandon. The two plan-time gates above are the guards, and the bounded
        worst case above is why that is enough.

        Declining is a fallback to the ordinary single-pass native skene Source doing
        exactly the work it does today — never a wrong answer.

        Returns a tuple of everything `_compile_scan` needs, or None."""
        from opteryx import config
        from opteryx.expression import get_all_nodes_of_type
        from opteryx.expression.evaluator.evaluation import Pass1PredResolver
        from opteryx.operators._operators import SkeneLatmatScanPlan
        from opteryx.connectors.skene_io import resolve_skene_coalesce_tuning
        from opteryx.operators._operators import bytecode_is_all_c_native
        from opteryx.planner.optimizer.strategies.split_conjunctive_predicates import (
            _inner_split,
        )
        from opteryx.variables import resolve as _resolve_var

        if not config.features.skene_late_materialization:
            return None
        read_columns = scan.skene_read_schema_columns or []
        if not read_columns:
            # Zero-projection (COUNT(*)) — nothing to defer, and it needs the
            # materialized path's genuine zero-column morsel anyway.
            return None
        manifest = scan.manifest
        if manifest is None or manifest.get_file_count() == 0:
            return None

        pushed = list(scan.predicates or [])
        shape = self._latmat_consumers(nid, bool(pushed))
        if shape is None:
            return None
        filter_nodes, heapsort = shape

        # ── the top-n spec, read off the HeapSort ──────────────────────────────────
        # Same deliberately narrow scope as TopNScanPushdownStrategy: one ORDER BY
        # key, and it must be a plain column reference this scan emits.
        limit = heapsort.step.limit
        order_by = heapsort.step.order_by or []
        if limit is None or int(limit) <= 0 or len(order_by) != 1:
            return None
        sort_expression, ascending, nulls_first = order_by[0]
        if sort_expression.node_type != NodeType.IDENTIFIER:
            return None
        sort_sc = sort_expression.schema_column
        if sort_sc is None:
            return None
        read_by_identity = {sc.identity: sc for sc in read_columns}
        if sort_sc.identity not in read_by_identity:
            return None
        # No plan-time check that the sort key's type is one draken can build a sort
        # key from: the HeapSort directly above sorts the SAME column with the SAME
        # `build_sort_keys`, so a key type this Source could not reduce on is a query
        # that already fails at the TopNSink. Duplicating `sort_key_type_supported`
        # here would add a list that can drift, to gate a case that cannot arise.

        # ── the predicate ──────────────────────────────────────────────────────────
        # Pushed conjuncts FIRST (they have no Filter left to fall back on), then
        # whatever the connector declined and is still a Filter node above.
        predicates = pushed + [node.step.condition for node in filter_nodes]
        # Every column the predicate touches must be a column this scan reads —
        # otherwise pass 1 cannot evaluate it (a hoisted/computed operand lands as an
        # EVALUATED node referring to a column that only exists above the scan).
        # Checked before resolving, so an inadmissible shape DECLINES rather than
        # raising out of Pass1PredResolver's identity lookup.
        for pred in predicates:
            for reference in get_all_nodes_of_type(
                pred, (NodeType.IDENTIFIER, NodeType.EVALUATED)
            ):
                referenced_sc = reference.schema_column
                if referenced_sc is None or referenced_sc.identity not in read_by_identity:
                    return None

        # Pass 1 evaluates the predicate through opteryx_pass1_predicate_eval's C ABI
        # — the same entry the parquet latmat Source uses — which runs the c-native
        # bytecode VM and nothing else. Not lowerable → decline, single pass.
        filter_bc = self._lower_scan_predicate(predicates)
        if not bytecode_is_all_c_native(filter_bc):
            return None

        # ── the pass-1 column set: the predicate's columns, plus the sort key ───────
        # Pass1PredResolver owns the literal vectors + col_idx arrays the C ABI
        # dereferences; the NativePlan holds it for the run (see
        # set_skene_latmat_scan_source). `col_names` are PHYSICAL (in-file) names, in
        # the order the ctx's col_idx expects.
        resolver = Pass1PredResolver(
            filter_bc,
            {sc.identity: sc.name for sc in read_columns},
            {sc.identity: sc.column_type.physical.value for sc in read_columns},
        )
        p1_names = list(resolver.col_names)
        if not p1_names:
            return None
        read_by_name = {sc.name: sc for sc in read_columns}
        p1_scs = [read_by_name[name] for name in p1_names]
        if sort_sc.name not in p1_names:
            p1_names.append(sort_sc.name)
            p1_scs.append(sort_sc)
        p1_index_by_name = {name: i for i, name in enumerate(p1_names)}
        pred_col_to_p1 = [p1_index_by_name[name] for name in resolver.col_names]

        # ── the gates ──────────────────────────────────────────────────────────────
        query_variables = scan.properties.variables
        deferred = [sc for sc in read_columns if sc.name not in p1_index_by_name]
        min_deferred = int(_resolve_var(
            "skene_late_materialization_min_deferred_columns",
            query_variables,
            config.SKENE_LATE_MATERIALIZATION_MIN_DEFERRED_COLUMNS,
        ))
        # At least one deferred column is a hard floor whatever the knob says: with
        # none, pass 2 reads exactly what pass 1 read and the split is pure loss.
        if len(deferred) < max(1, min_deferred):
            return None

        # Estimate each CONJUNCT on its own and combine multiplicatively. Splitting
        # is not optional: SplitConjunctivePredicatesStrategy breaks a WHERE into one
        # Filter node per conjunct, but PredicateOrderingStrategy merges them back
        # into a single AND tree — and estimate_selectivity returns its 1.0 "unknown"
        # default for an AND node, which would decline every multi-conjunct query
        # here. `_inner_split` is the one existing definition of that split, imported
        # rather than re-written so the two cannot disagree about what a conjunct is.
        # estimate_selectivity never raises and never returns None (it degrades
        # through stat tiers to a constant), so there is nothing to guard.
        selectivity = 1.0
        for pred in predicates:
            for conjunct in _inner_split(pred):
                selectivity *= manifest.estimate_selectivity(conjunct)
        if selectivity > _resolve_var(
            "skene_late_materialization_max_selectivity",
            query_variables,
            config.SKENE_LATE_MATERIALIZATION_MAX_SELECTIVITY,
        ):
            return None

        # ROW-GROUP zone map, from the SAME conjunct set pass 1 evaluates. Pruning
        # on a RESIDUAL conjunct is sound as well as on a pushed one: the residual
        # Filter above still runs, so a row group its bounds exclude holds no row
        # that survives to the answer either way. The terms are a conjunction and
        # every conjunct here is ANDed into the effective WHERE.
        zone_terms = manifest.ordinal_zone_map_terms(predicates, plan_context=self.plan_context)

        # Columns the optimizer proved are read ONLY through length-answerable
        # operations (LengthOnlyColumnStrategy), as the identity -> positional
        # translation the native boundary needs. Resolved TWICE because this Source
        # has two column sets, and the two are worth very different amounts:
        #
        #   pass 1  the predicate's columns + the sort key, decoded for EVERY row
        #           group. A predicate-only string column (`WHERE Referer <> ''`,
        #           Referer read nowhere else) is the whole prize here — skene keeps
        #           a string column's slots and its payload arena in separate
        #           sections, so the arena is never decoded, copied or faulted in.
        #   pass 2  the projection, decoded only for the row groups that still hold
        #           a top-n candidate. Sound for the same reason and near worthless
        #           in practice: a PROJECTED column is a raw use, so it is not
        #           eligible, and what is left is the predicate-only columns for a
        #           handful of surviving row groups.
        #
        # The sort key can never carry the flag — `ORDER BY col` is a raw use, which
        # disqualifies the column — and must never carry it, because build_sort_keys
        # (draken/morsels/sort.hpp) reads a string key's payload with no per-slot
        # elision check. SkeneLatmatScanPlan is given `sort_p1_index` so it refuses
        # the plan outright rather than trusting that argument.
        #
        # No kill switch of its own: FEATURE_DISABLE_LENGTH_ONLY_COLUMN unregisters
        # the strategy, so the annotation is simply absent and both lists are zeros.
        _length_only_ids = scan._length_only_columns or frozenset()
        p1_length_only = [1 if sc.identity in _length_only_ids else 0 for sc in p1_scs]
        out_length_only = [
            1 if sc.identity in _length_only_ids else 0 for sc in read_columns
        ]

        splan = SkeneLatmatScanPlan(
            list(scan.skene_files),
            p1_names,
            [sc.column_type.physical.value for sc in p1_scs],
            [
                _wp11_unit(sc) if sc.column_type.physical == DrakenType.TIMESTAMP64 else -1
                for sc in p1_scs
            ],
            [sc.name for sc in read_columns],
            [sc.identity for sc in read_columns],
            [sc.column_type.physical.value for sc in read_columns],
            [
                _wp11_unit(sc) if sc.column_type.physical == DrakenType.TIMESTAMP64 else -1
                for sc in read_columns
            ],
            pred_col_to_p1,
            zone_terms,
            p1_length_only,
            out_length_only,
            p1_index_by_name[sort_sc.name],
            resolve_skene_coalesce_tuning(scan.properties.variables),
        )
        splan.scan_identity = scan.identity
        return (splan, resolver, p1_index_by_name[sort_sc.name], bool(ascending),
                bool(nulls_first), int(limit), len(p1_names))

    def _native_scan_plan(self, scan):
        """Plan-time setup for the zero-Python scan Source (NativeParquetScanSource)
        when this scan is PROVABLY within its scope, else None with the reason in
        `scan_residual_reasons` — `_compile_scan` then raises NativeScanRefusedError
        (no trampoline fallback, ruled 2026-10-03). This is a static physical-plan
        choice made once here, from schema + footer metadata; there is no runtime
        fallback (an unsupported column kind reaching the native Source is a gate
        bug and fails the query loud).

        Scope: local files, plus remote files the connector's filesystem can sign or
        bearer-authenticate (the C++ fetches carry no auth of their own); the column
        kinds `_classify_scan_columns` admits; and the footer gate
        (native_scan_rejection) proves every column of every row group eligible — a
        column a file lacks (schema evolution) is recorded and read as NULL from
        that file (`_null_fill_type`). A scan-pushed LIMIT is enforced natively
        (R2, below). A scan-fused TopN hint (R3) is admitted (see below) — it is
        ignored, not honoured, because the real sort/limit already happens in a
        downstream native operator regardless of scan source.

        WP-02 — pushed predicates: the per-row residual is RELOCATED to a native
        downstream ExprFilter (see `_compile_scan`) instead of blocking admission.
        The scan reads the READ-SET (projected ∪ predicate-input columns) so a
        role-3 filter-only column is decoded and available to the filter, and
        EMITS only the projection (via a trailing Select when read-set ⊋ emit-set).
        Row-group / bloom PRUNING stays at the scan — the
        `extract_predicate_stats` triples are passed to `open_native_scan_plan`.
        A predicate that does not lower to a c-native span fails CLOSED (returns
        None → the scan is refused).

        A2 — zero-projection COUNT(*) WITH a pushed predicate: emit-set is empty
        (`scan.columns` is `[]`), read-set is role-3 predicate columns only. This
        is the WP-02 read-set ⊋ emit-set degenerate case at its limit (emit-set =
        ∅): the trailing Select's `indices`/`names` are both empty, which
        `ColumnSelectOperator` already handles — it emits a genuine zero-column
        morsel carrying the post-filter row count in `zero_col_rows`, the same
        contract `UngroupedAggSink`'s CountStar already reads. No engine change
        needed; only this guard had to stop bailing early. The bare
        `COUNT(*)` no-predicate shape never reaches this method — it is rewritten
        to a manifest-count literal upstream by `StatisticsOnlyResponseStrategy`
        — so a zero-projection scan with NO predicate reaching here is one the
        rewrite could not answer; it is answered from footer row counts with
        zero-column morsels (R1, below)."""
        from opteryx import config
        from opteryx.connectors.parquet_io.pool_reader import native_scan_rejection
        from opteryx.connectors.parquet_io.io_tuning import resolve_coalesce_tuning
        from opteryx.connectors.parquet_io.io_tuning import resolve_fetch_ahead
        from opteryx.connectors.parquet_io.io_tuning import resolve_fetch_ahead_gate
        from opteryx.connectors.parquet_io.io_tuning import resolve_http_tuning
        from opteryx.connectors.parquet_io.io_tuning import resolve_in_flight_limit
        from opteryx.connectors.parquet_io.pool_reader import ScanFooters
        from opteryx.connectors.parquet_io.pool_reader import open_native_scan_plan
        from opteryx.connectors.parquet_io.pool_reader import range_conjuncts_exact
        from opteryx.connectors.parquet_io.predicates import extract_predicate_stats
        from opteryx.operators._operators import resolve_scan_filesystem
        from opteryx.operators._operators import scan_footer_bytes_cache
        from opteryx.expression import get_all_nodes_of_type
        from opteryx.operators._operators import bytecode_is_all_c_native
        from opteryx.variables import resolve as _resolve_var

        # R1 (CLOSED 2026-10-04): a zero-projection, no-predicate scan (a COUNT(*)
        # shape the statistics-only rewrite could not answer) plans with an empty
        # read set; NativeParquetScanSource answers it from the footer row counts
        # with zero-column morsels — no column IO, no decode.
        # R2 (CLOSED): a scan-pushed LIMIT is now enforced natively —
        # NativeParquetScanSource carries `row_limit`, claims each morsel's share
        # under its global mutex, truncates the morsel that crosses the boundary,
        # and stops submitting new row-group work once the quota is met (so a
        # `LIMIT 10` over a large file no longer runs the prefetch window across
        # the whole scan). This is a correctness obligation, not just an I/O win:
        # LimitPushdownStrategy REMOVES the Limit node when it pushes into a scan,
        # so nothing downstream truncates. Row identity is unspecified for a
        # LIMIT without ORDER BY, so no guarantee is lost.
        # R3 (fused_topn) — CLOSED. `scan._topn_sort_name`/`_topn_limit` is a
        # decode-skip HINT: the downstream HeapSortNode always compiles to a real
        # native `set_topn_sink` operator (see the HeapSortNode branch below in
        # `_compile_scan`) that performs the actual sort/limit/tie-break/null-order
        # generically over the incoming layout, independent of which scan Source
        # feeds it. So the hint never changes WHICH rows reach the client — only
        # how much gets decoded to find them.
        #
        # With NO predicate, no late-materialization happens (it requires a pushed
        # WHERE — see `_latmat_scan_plan`), so a plain single-pass native scan is
        # exactly equivalent; that sub-case was admitted by A3.
        #
        # WITH a predicate the decode-skip is load-bearing — ClickBench Q24
        # (`SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT
        # 10`) reads only the predicate + sort-key columns for the whole table,
        # then the other ~100 columns for the handful of survivors; ignoring the
        # hint and single-passing it measured ~400% slower on Q24. That shape is
        # now handled NATIVELY, by LatmatScanSource, and is routed BEFORE this
        # method (`_compile_scan` → `_latmat_scan_plan`), so it never reaches
        # here. What still arrives here carrying a topn hint AND a predicate is
        # the set of shapes `_latmat_scan_plan` declined (no pass-2-only columns,
        # or the manifest selectivity estimate says the predicate does not prune
        # enough) — two passes would not pay, so the single-pass scan runs them.
        manifest = scan.manifest
        if manifest is None:
            # R7a: no manifest at all. Structurally defensive — a bind that never
            # read one (see the schema_only bind, which sets manifest=None ON
            # PURPOSE) tells us nothing about what the connector holds, so there is
            # no file list to plan a native scan from; the scan is refused.
            self.scan_residual_reasons[scan.identity] = "no_manifest"
            return None
        # A ZERO-FILE manifest is NOT the R7a case and must not be conflated with
        # it: "we did not read a manifest" and "we read one and it proves there is
        # nothing to read" are different answers. Pruning that eliminates every
        # file is a SUCCESS — the scan's whole answer is "no rows" — and bouncing
        # it to the per-morsel Python trampoline made the best-pruned queries in
        # the battery the only ones that left the native path. The native scan
        # plans over an empty path list: `native_scan_rejection`'s "every column of
        # every file" loops are vacuously true, `open_native_scan_plan` builds zero
        # work items, and the Source reports exhaustion on its first pull. The
        # downstream native operators see an input that produced no morsels, which
        # is exactly what they see when a predicate filters every row of every file
        # — a shape they already handle.
        #
        # Reachable since 2026-09-14: predicate_bounds.hpp derives bounds for IS
        # NULL / IS NOT NULL (via per-file null counts) and other non-canonical
        # shapes, so `... WHERE <never-null col> IS NULL` now prunes to zero files.
        # Before that no battery query could prune this hard and the conflation was
        # unreachable, which is why it survived this long.

        predicates = scan.predicates

        # WP-02 fail-closed gate: lower the AND-composed pushed predicate to a
        # c-native span. Not lowerable → None → the scan is refused;
        # `bytecode_is_all_c_native` is the only "not lowerable" signal. (A non-bool-final
        # predicate raises out of `_lower_scan_predicate` and never reaches this
        # routing decision — there is no path it could be routed TO.)
        filter_bc = None
        if predicates:
            filter_bc = self._lower_scan_predicate(predicates)
            if not bytecode_is_all_c_native(filter_bc):
                # R4: pushed predicate does not lower to a c-native span
                self.scan_residual_reasons[scan.identity] = "unlowerable_predicate"
                return None

        # Read-set = projected columns (in scan.columns order), then predicate-only
        # (role-3) columns appended. Deduped by identity; a pushed predicate on a
        # projected column resolves to the same schema_column identity, so it is
        # not re-added.
        read_scs = [col.schema_column for col in scan.columns]
        seen = {sc.identity for sc in read_scs}
        if predicates:
            for pred in predicates:
                for ident in get_all_nodes_of_type(pred, select_nodes=(NodeType.IDENTIFIER,)):
                    sc = ident.schema_column
                    if sc is None:
                        continue
                    # NOTE (was "R5 / WP-11 fail-closed"): a BOOL column used as a
                    # predicate input used to fail the whole scan closed here
                    # (`bool_predicate_input`), because draken_compare_dv's type
                    # switch had no DRAKEN_BOOL branch — every bool comparison
                    # declined to nullptr, which on the relocated ExprFilter (no
                    # fallback) raised err_op=11. draken/ops/bool_compare.h now
                    # supplies that branch: BOOL is BIT-PACKED, so it needs its own
                    # kernel rather than a fixed-width instantiation, reading
                    # bit `selection[i]` of the bitmap for every logical row (the
                    # uniform §11 access contract, no shape discriminant) with
                    # FALSE < TRUE ordering and NULL-if-either-operand-NULL. So a
                    # BOOL predicate input is admitted, same as a projected one.
                    # NOTE (was "A2 fail-closed"): a DATE32/TIMESTAMP64 predicate input
                    # used to fail the scan closed here, on the premise that the
                    # relocated ExprFilter's kernel could not evaluate a temporal
                    # vector (err_op=11). That premise no longer holds —
                    # draken_compare_dv handles DATE32 and TIMESTAMP64 (same-domain),
                    # and draken_temporal_cmp handles the mixed DATE-vs-TIMESTAMP /
                    # unit-mismatched cases by promoting both sides to nanoseconds. The
                    # relocated filter runs the SAME bytecode VM, so temporal predicate
                    # inputs are admitted. (Row-group PRUNING still declines a
                    # cross-domain temporal compare — see `_temporal_domain_mismatch` in
                    # connectors/parquet_io/predicates.py — so pruning stays sound and
                    # the residual filter produces the answer.)
                    if sc.identity not in seen:
                        seen.add(sc.identity)
                        read_scs.append(sc)

        paths = manifest.get_file_paths()
        file_sizes = {}
        files = getattr(manifest, "files", None)
        if files:
            for entry in files:
                size = getattr(entry, "file_size_in_bytes", None)
                if isinstance(size, int) and size > 0:
                    file_sizes.setdefault(entry.file_path, size)
        # Resolved once and shared by the gate and the plan below: the filesystem
        # supplies the signed-URL rewrite that makes a remote (gs://) scan eligible,
        # and the connector type picks the IO worker budget.
        filesystem, connector_type = resolve_scan_filesystem(scan.connector, paths)
        # CAST(<path> AS INT64) read straight from the shredded integer leaf, where every
        # file's footer proves no row can need the cast (docs/parquet_variant_path_read_design.md
        # §5): the scan emits the CAST's own column in place of the text path, and the CAST
        # above reads it (_bind_precomputed_subexpressions). Anywhere unproven, nothing changes.
        typed_names = {}
        typed = (scan.step.parquet_typed_paths
                 if scan.step.node_type in (LogicalPlanStepType.FunctionDataset, LogicalPlanStepType.Scan)
                 else None)
        candidates = {sc.identity: typed[sc.identity] for sc in read_scs if typed and sc.identity in typed}
        if candidates:
            from opteryx.compiled.structures.expressions import LogicalColumn
            from opteryx.connectors.parquet_io.pool_reader import typed_paths_proven

            proven = typed_paths_proven(filesystem, paths, [name for _, name in candidates.values()],
                                        file_sizes or None, scan_footer_bytes_cache(),
                                        self._parquet_field_names(scan))
            swap = {pid: cast_sc for pid, (cast_sc, name) in candidates.items() if name in proven}
            if swap:
                # The scan's emitted columns are derived from scan.columns throughout, so the
                # swap is made there too: every later derivation sees the CAST's column.
                read_scs = [swap.get(sc.identity, sc) for sc in read_scs]
                scan.columns = [
                    LogicalColumn(node_type=NodeType.IDENTIFIER, source_column=swap[col.schema_column.identity].name,
                                  schema_column=swap[col.schema_column.identity],
                                  arena=self.plan_context.expressions)
                    if col.schema_column.identity in swap else col
                    for col in scan.columns
                ]
        if typed:
            # Swapped now or by an earlier plan of this scan: read by its `::INT64` name.
            by_cast = {cast_sc.identity: name for cast_sc, name in typed.values()}
            typed_names = {sc.identity: by_cast[sc.identity] for sc in read_scs if sc.identity in by_cast}

        # Row identity is not read from the file: the Source appends it after the read
        # set (set_native_scan_row_identity), so it leaves the columns rugo decodes.
        identity_scs = []
        is_table = scan.step.node_type == LogicalPlanStepType.Scan
        _files, _bases, position = self._stored_positions.get(scan.identity, (None, None, None))
        if position is not None or (is_table and scan.step.row_identity_files is not None):
            from opteryx.constants.row_identity import ROW_ID
            from opteryx.constants.row_identity import ROW_IDENTITY_FILE
            from opteryx.constants.row_identity import ROW_IDENTITY_ORDINAL

            # kind: 0 $file, 1 $ordinal, 2 $row_id (set_native_scan_row_identity).
            identity_kind = {ROW_IDENTITY_FILE: 0, ROW_IDENTITY_ORDINAL: 1, ROW_ID: 2}
            # Only a table reserves these names: READ_PARQUET's files may hold a `$file`.
            identity_scs = [sc for sc in read_scs if sc.name in identity_kind
                            and (is_table or sc.identity == position)]
            if identity_scs:
                identity_ids = {sc.identity for sc in identity_scs}
                read_scs = [sc for sc in read_scs if sc.identity not in identity_ids]
                if predicates and any(
                    ident.schema_column is not None and ident.schema_column.identity in identity_ids
                    for pred in predicates
                    for ident in get_all_nodes_of_type(pred, select_nodes=(NodeType.IDENTIFIER,))
                ):
                    # A pushed predicate on the row address: nothing pushes one today.
                    self.scan_residual_reasons[scan.identity] = "row_identity_predicate"
                    return None
                self._native_scan_row_identity[scan.identity] = [
                    (sc, identity_kind[sc.name]) for sc in identity_scs
                ]
        kinds, string_types, decimal_columns, logical_coerce, widen_types, bad_type = (
            self._classify_scan_columns(read_scs))
        if bad_type is not None:
            self.scan_residual_reasons[scan.identity] = "non_admissible_kind:" + bad_type
            return None
        # R6: which read columns are ARRAY (parquet LIST). Parallel to read_scs, and
        # exactly the columns the loop above classified kind "array" — the native
        # Source needs the positional flag because all three pool shapes (decimal /
        # varchar / array) arrive as an indistinguishable DK_POOL blob.
        array_columns = [1 if _physical_type(sc) == DrakenType.ARRAY else 0 for sc in read_scs]
        # Columns the optimizer proved are read ONLY through length-answerable
        # operations (LengthOnlyColumnStrategy) — the decoder records each value's
        # length but skips copying long-value payloads, which nothing reads.
        # Parallel to read_scs; all-zero when nothing qualifies. This is the
        # identity -> positional translation point (identities do not cross the
        # native boundary), mirroring array_columns above.
        _length_only_ids = scan._length_only_columns or frozenset()
        length_only_columns = [1 if sc.identity in _length_only_ids else 0 for sc in read_scs]
        # A pushed VARIANT path is read by its path name, and the footer gate decides it
        # per file from how that file holds the path's base column (kind "path").
        path_names = {**_scan_path_names(scan), **typed_names}
        self._scan_path_read_names[scan.identity] = path_names
        names = [path_names.get(sc.identity, sc.name) for sc in read_scs]
        gate_kinds = ["path" if sc.identity in path_names else kind
                      for sc, kind in zip(read_scs, kinds)]
        absent = {}
        footers = ScanFooters(self._parquet_field_names(scan))
        rejection = native_scan_rejection(paths, names, gate_kinds, file_sizes or None,
                                          filesystem=filesystem,
                                          footer_bytes_cache=scan_footer_bytes_cache(),
                                          absent=absent,
                                          declared_shapes=self._declared_nested_shapes(scan, read_scs),
                                          footers=footers)
        # A file written before a search index existed holds none of it (vectors, words). Its
        # rows read as NULL, which a search ranks last and never matches, so a search over
        # a table with such files can miss rows. That is warned about, once per index,
        # not refused: the answer is useful, just possibly incomplete (RAG design §6.3).
        # Any other read (a write carrying the index forward, a SELECT) reads NULL quietly.
        if absent and scan.connector is not None:
            unindexed: dict = {}
            for path, missing in absent.items():
                for k in missing:
                    name = read_scs[k].name
                    if name in scan.connector.searched_embedding_indexes:
                        unindexed.setdefault((name, "embedding"), set()).add(path)
                    elif name in scan.connector.searched_text_indexes:
                        unindexed.setdefault((name, "text"), set()).add(path)
            for (index_name, index_type), files in sorted(unindexed.items()):
                message = (
                    f"Not all rows have the `{index_name}` {index_type} index ({len(files)} of "
                    f"{len(paths)} file(s) were written before it was created), so search "
                    "results may be incomplete. "
                    + (
                        "`OPTIMIZE TABLE` indexes them."
                        if index_type == "text"
                        else "Rewriting those rows embeds them (a materialized view's REFRESH does)."
                    )
                )
                if message not in self.warnings:
                    self.warnings.append(message)
        if rejection is not None:
            # R7b: the footer gate (native_scan_rejection) rejected the scan — a row
            # group whose types are not all eligible, or a remote path the filesystem
            # can neither sign nor authenticate by bearer header (its fetch would 401
            # at execution time). Signed or bearer remote paths ARE admitted. The
            # gate's own reason (column, kind, file) rides on the code.
            self.scan_residual_reasons[scan.identity] = "footer_gate: " + rejection
            return None
        if absent:
            # Schema evolution: a projected column some file does not hold (added after
            # the file was written) is read as NULL from that file. The Source fills it
            # at the column's declared type, so a type only a file could decide refuses.
            fill = [_null_fill_type(sc) for sc in read_scs]
            for path, missing in absent.items():
                for k in missing:
                    if fill[k] is None:
                        self.scan_residual_reasons[scan.identity] = (
                            f"footer_gate: column '{names[k]}' is not in {path}, and its "
                            f"type ({_physical_type(read_scs[k]).name}) cannot be filled "
                            "with NULL — the file decides it")
                        return None
        # Pruning triples. Only pruning; the
        # per-row residual is the relocated ExprFilter, not the scan.
        # A pushed path's values are no chunk's own, so a predicate reading one ends range
        # settlement and coverage. It still prunes: rugo tests it on the path's destination
        # leaf in the row groups where the field's `value` holds nothing
        # (docs/parquet_variant_path_read_design.md §6b), asked for by the path's name.
        stat_predicates = [
            node for node in predicates or []
            if not any(ident.schema_column is not None and ident.schema_column.identity in path_names
                       for ident in get_all_nodes_of_type(node, select_nodes=(NodeType.IDENTIFIER,)))
        ]
        pruning = extract_predicate_stats(list(predicates)) if predicates else None
        if pruning:
            by_name = {sc.name: path_names[sc.identity] for sc in read_scs if sc.identity in path_names}

            def _as_text(value):
                # A path's leaf statistics decode as str (a UTF-8 string leaf); its literal
                # arrives as the NVARCHAR bytes, which would compare as unequal types.
                if type(value) is bytes:
                    return value.decode("utf-8")
                if type(value) in (list, tuple):
                    return type(value)(_as_text(v) for v in value)
                return value

            pruning = [
                (by_name[column], op, _as_text(value)) if column in by_name else (column, op, value)
                for column, op, value in pruning
            ]
        if predicates and len(stat_predicates) == len(predicates):
            # Range settlement's plan-time proof, node by node: every pushed node
            # must extract to int range triples (a node extract_predicate_stats
            # drops, or one that extracts to anything else, ends it).
            per_node = [extract_predicate_stats([node]) for node in predicates]
            if all(per_node):
                settle_cols = range_conjuncts_exact([t for ts in per_node for t in ts])
                if settle_cols:
                    self._range_settle_cols[scan.identity] = settle_cols
            # String settlement's proof: ONE pushed node the page search decides
            # exactly — case-sensitive bytes, or the ASCII fold where that is the
            # kernel's own (VARCHAR / VARBINARY, not NVARCHAR). An IN list settles
            # only when every member is a string: the search holds nothing else.
            if len(predicates) == 1 and len(per_node[0]) == 1:
                col, op, needle = per_node[0][0]
                if op in ("Eq", "InList"):
                    members = needle if op == "InList" else [needle]
                    settles = bool(members) and all(type(m) in (str, bytes) for m in members)
                else:
                    settles = bool(needle) and (
                        op in ("InStr", "NotInStr", "_STARTS_WITH", "_ENDS_WITH")
                        or (op in ("IInStr", "NotIInStr")
                            and _physical_type(next(sc for sc in read_scs if sc.name == col)).name
                            in ("VARCHAR", "VARBINARY")))
                if settles:
                    self._string_settle_cols[scan.identity] = {col}
        # LC_DATE (3, native_parquet_scan_source.hpp) only re-TAGS the stored int32
        # day count as DATE32 - the value is the footer's. Every other retag moves
        # the value (timestamp units, DECIMAL scale) or carries a descriptor.
        # (`widen_types` is every column's declared type, not a flag, and widening
        # an integer keeps its value - so it never disqualifies a column.)
        # A scan addressing rows emits every row it reads: none is answered from statistics.
        coverage, coverage_request = (None, None) if identity_scs else self._coverage_for_scan(
            scan, predicates,
            {sc.name for sc, retag in zip(read_scs, logical_coerce)
             if (retag and (retag & 0xF) != _LC_DATE) or sc.identity in path_names})
        # This relation's validated `WITH(name = value)` settings (None when it
        # carries none) and the session's variables — the two layers the IO
        # resolvers below merge, hint first.
        _scan_vars = scan.properties.variables
        _scan_overrides = scan.scan_overrides
        splan = open_native_scan_plan(
            paths,
            names,
            # Remote scans are admitted now that the gate accepts signable paths, so the
            # worker budget branches on the connector type — a remote scan (GCS, S3) is latency-bound and wants the wider budget.
            decode_workers=_resolve_var(
                "parquet_gcs_io_workers",
                scan.properties.variables,
                config.PARQUET_GCS_IO_WORKERS,
            ) if connector_type in ("GCS", "GS", "S3") else config.resolve_parquet_local_io_workers(
                _resolve_var(
                    "parquet_local_io_workers",
                    scan.properties.variables,
                    config.PARQUET_LOCAL_IO_WORKERS,
                ),
            ),
            predicates=pruning or None,
            file_sizes=file_sizes or None,
            string_types=string_types,
            decimal_columns=decimal_columns,
            array_columns=array_columns,
            logical_coerce=logical_coerce,
            widen_types=widen_types,
            declared_shapes=self._declared_nested_shapes(scan, read_scs),
            length_only_columns=length_only_columns,
            # Gap #3 Phase 2b Step 2: the query's exec pool is SHARED with this scan's
            # decode work (one CPU budget, decode tagged high-priority). The reentrant-
            # pool deadlock this originally hit (an exec worker blocking in
            # wait_and_get_result for a decode task on the same pool, with no free
            # worker to run it) is fixed in ParquetIOPipeline by the help-loop: a
            # blocked puller decodes a pending item itself instead of waiting. See
            # docs/DUCKDB_GAP3_DECODE_BUDGET_PLAN.md §Phase 2b Step 2.
            # Gap #3 Phase 2b Step 2 — pool sharing DISABLED (2026-07-07). Passing
            # self._pool here shares the exec pool with this scan's decode work. It
            # was measured neutral-to-slightly-negative on every real payload (positive
            # only under absurd decode-worker over-provisioning; -68% at DOP=1) — the
            # premise (decode contending for cores) does not hold: decode is either
            # memory-bandwidth-bound or idle, never a core hog. So sharing is off.
            # This is the safe first step of reverting the whole Phase 2b arc; the C++
            # plumbing (io_pipeline.hpp help-loop, Step 1/2) is a separate revert,
            # entangled with pre-existing uncommitted work, pending a git-diff carve.
            # See docs/DUCKDB_GAP3_DECODE_BUDGET_PLAN.md.
            pool=None,
            # Signs gs:// paths into the fetch URLs the C++ pipeline resolves. The
            # gate above already proved every path is local or signable.
            filesystem=filesystem,
            footer_bytes_cache=scan_footer_bytes_cache(),
            # Remote fetch-ahead depth (0 = off). Session-settable so a production
            # A/B needs no redeploy; the plan reports the depth it actually runs
            # in io_scan_diagnostics (`fetch_ahead_depth`).
            fetch_ahead=resolve_fetch_ahead(_scan_vars, _scan_overrides),
            # How many remote FETCH BLOCKS this scan must submit before that depth
            # is armed at all — a separate knob from the depth, so either can be
            # swept without moving the other.
            fetch_ahead_min_blocks=resolve_fetch_ahead_gate(
                _scan_vars, _scan_overrides),
            # The remote decode width the depth is validated against — on EVERY
            # scan, local ones included, so a mis-set depth raises everywhere. Not
            # `decode_workers`: a local scan's width scales with the host and never
            # pairs with the fetch pool.
            remote_decode_workers=_resolve_var(
                "parquet_gcs_io_workers",
                scan.properties.variables,
                config.PARQUET_GCS_IO_WORKERS,
            ),
            # Per-scan IO shaping. Resolved here, per scan, rather than left to
            # the pipeline's compiled-in defaults: until this was plumbed the
            # native path ignored every one of these SETs while the trampoline
            # honoured them, so one query tuned differently depending on which
            # path it took. `_scan_overrides` is this relation's validated
            # `WITH(name = value)` settings and outranks the session's SET.
            in_flight_limit_override=resolve_in_flight_limit(
                _scan_vars, _scan_overrides),
            http_tuning=resolve_http_tuning(_scan_vars, _scan_overrides),
            coalesce_tuning=resolve_coalesce_tuning(_scan_vars, _scan_overrides),
            coverage=coverage,
            footers=footers,
        )
        self.footer_fetch_ns += splan.footer_fetch_ns
        if absent:
            # Keyed by FETCH path — the work items' (and so the results') file key.
            files, flags = [], []
            for path, missing in absent.items():
                files.append(splan.fetch_paths.get(path, path))
                flags.append([1 if k in missing else 0 for k in range(len(read_scs))])
            # A column no file lacks is never filled; its type slot is 0 (not a
            # DrakenType) and the Source builds nothing for it.
            self._native_scan_absent[scan.identity] = (
                files, flags,
                [0 if f is None else f[0] for f in fill],
                [None if f is None else f[1] for f in fill],
                [_element_chain(sc.column_type) for sc in read_scs],
                *_absent_values(scan.connector, list(absent),
                                [(name, sc.column_type) for name, sc in zip(names, read_scs)]))
        if coverage is not None and splan.covered_items:
            # (request, seed): the aggregate above shapes the seed - ungrouped, one
            # partial per aggregate; grouped, (key tuple, partials) per group.
            self._coverage_seeds[scan.identity] = (coverage_request, splan.coverage_seed)

        if filter_bc is not None:
            # Wire the relocated residual for _compile_scan. The native Source emits
            # the read-set in `names` order; read_layout is the parallel identities.
            # Row identity follows the read set (the Source appends it).
            read_layout = [sc.identity for sc in read_scs] + [sc.identity for sc in identity_scs]
            emit_ids = [col.schema_column.identity for col in scan.columns]
            emit_indices = [read_layout.index(identity) for identity in emit_ids]
            # Projected columns lead read_layout, so read-set ⊋ emit-set iff there
            # are appended role-3 columns — then a Select narrows back; else the
            # Select would be the identity permutation and is elided (§3). Row
            # identity moved behind the read set needs the Select to put it back.
            need_select = read_layout != emit_ids
            self._relocated_scan_filters[scan.identity] = (
                filter_bc, read_layout, emit_indices, emit_ids, need_select, read_scs)
        return splan

    def _coverage_for_scan(self, scan, predicates, retagged):
        """The statistics-coverage request for this scan, or (None, None).

        Returns ``(coverage, request)``: ``coverage`` = (terms, needs, key
        names) for open_native_scan_plan, ``request`` = [(aggregate identity,
        operand DrakenType value)] parallel to the needs. Refused - no row group
        is then answered from statistics, pruning is untouched - when no
        aggregate directly above asked, the scan carries a LIMIT or merge-on-read deletes
        (footer statistics count the deleted rows), any conjunct of its predicate
        has no exact term (coverage_terms.py), or any column involved is in
        `retagged` - the physical names whose decode moves the stored value
        (each Source's own retags) - since its footer values are then not the
        values the scan emits.
        """
        from opteryx.connectors.parquet_io.coverage_terms import extract_coverage_terms

        registered = self._coverage_requests.get(scan.identity)
        if registered is None or scan.limit is not None:
            return None, None
        if scan.manifest is not None and scan.manifest.has_deletes():
            return None, None
        wanted, keys = registered
        terms = extract_coverage_terms(predicates)
        if terms is None:
            return None, None
        involved = {name for name, _op, _ords in terms}
        involved.update(name for _identity, _need, name, _type in wanted if name is not None)
        involved.update(name for name, _type in keys)
        if involved & retagged:
            return None, None
        needs = [(need, name) for _identity, need, name, _type in wanted]
        request = [(identity, operand_type) for identity, _need, _name, operand_type in wanted]
        return (terms, needs, [name for name, _type in keys]), request

    def _arm_scan_prefilter(self, p, splan, filter_bc, read_layout, read_scs,
                            scan_identity, emit_indices) -> bool:
        """Scan prefilter (docs/PARQUET_SELECTIVE_DECODE_DESIGN.md §2.1): make the
        native parquet scan apply its pushed predicate on the decode workers —
        predicate columns decode first, the others only for survivors — instead
        of a relocated ExprFilter. Returns False (and arms nothing) when the
        predicate cannot run there: a predicate column whose type lives in a
        logical descriptor (pass1_worker_predicate_admissible), so the caller
        keeps the ExprFilter. A plan-time decision; nothing is decided at run
        time. Measured 2026-09-28: removing this costs JOB 14.5%, ClickBench 2.3%."""
        from opteryx.connectors.parquet_io.pass1_predicate_gate import (
            pass1_worker_predicate_admissible,
        )
        from opteryx.expression.evaluator.evaluation import Pass1PredResolver
        from opteryx.expression.evaluator.evaluation import get_pass1_eval_fn_ptr

        # A pushed VARIANT path is named as rugo reads it (`data->'commit'->>'collection'`), which
        # is the name its column carries in the decoded row group.
        path_names = self._scan_path_read_names.get(scan_identity, {})
        identity_to_physical = {sc.identity: path_names.get(sc.identity, sc.name) for sc in read_scs}
        identity_to_type = {sc.identity: sc.column_type.physical.value for sc in read_scs}
        resolver = Pass1PredResolver(filter_bc, identity_to_physical, identity_to_type)
        sc_by_name = {identity_to_physical[sc.identity]: sc for sc in read_scs}
        pred_scs = [sc_by_name[n] for n in resolver.col_names]
        if not pass1_worker_predicate_admissible(
            [sc.column_type for sc in pred_scs if sc.identity not in path_names],
            [sc.column_type for sc in pred_scs if sc.identity in path_names],
        ):
            return False
        # The resolver owns the ctx the workers dereference; the NativePlan holds it.
        self.nplan.held.append(resolver)
        splan.set_scan_prefilter(get_pass1_eval_fn_ptr(), resolver.ctx_ptr(),
                                 resolver.col_names)
        pred_names = set(resolver.col_names)
        is_pred = [identity_to_physical[sc.identity] in pred_names for sc in read_scs]
        self.nplan.set_native_scan_prefilter(p, filter_bc, read_layout, is_pred)
        # Range settlement: the predicate IS the int ranges over exactly these
        # columns (_native_scan_plan), and none of them is emitted — so a row
        # group / page the statistics prove ALL-PASS needs neither decoded.
        # String settlement: likewise, with the page search deciding the one column.
        emitted = set(emit_indices)
        filter_only = not any(is_pred[k] and k in emitted for k in range(len(read_scs)))
        if filter_only and self._range_settle_cols.get(scan_identity) == pred_names:
            splan.set_range_settle()
        elif filter_only and self._string_settle_cols.get(scan_identity) == pred_names:
            splan.set_string_settle()
        return True

    def _latmat_scan_plan(self, scan):
        """R3 (`fused_topn`) plan-time setup for the two-pass late-materialization
        native Source (`LatmatScanSource`), or None when this scan is not that shape.

        The shape is `WHERE <pushed predicate> ORDER BY <col> LIMIT n` fused into a
        parquet scan — `TopNScanPushdownStrategy` stamps `_topn_sort_name` /
        `_topn_limit` / `_topn_descending` on it. Pass 1 reads the predicate columns
        plus the sort key for the whole table; the survivors are reduced to the
        top-n boundary; pass 2 reads the remaining projected columns masked to just
        those rows. It replaces the trampoline's `_run_pass1` / `_apply_topn` /
        `_combine_pass1_pass2_row_group`, which drove this same algorithm from Python.

        Returning None is safe: every shape refused here falls through to the
        ordinary single-pass native scan, which gives the same answer in one pass.
        The selectivity gate is one such refusal, because a weak predicate makes two passes
        cost more than one (and it is also what bounds pass-1's live survivor set).

        Returns a tuple of everything `_compile_scan` needs, or None.
        """
        from opteryx import config
        from opteryx.connectors.parquet_io.pass1_predicate_gate import (
            pass1_worker_predicate_admissible,
        )
        from opteryx.connectors.parquet_io.pool_reader import native_scan_rejection
        from opteryx.connectors.parquet_io.io_tuning import resolve_coalesce_tuning
        from opteryx.connectors.parquet_io.io_tuning import resolve_fetch_ahead
        from opteryx.connectors.parquet_io.io_tuning import resolve_fetch_ahead_gate
        from opteryx.connectors.parquet_io.io_tuning import resolve_http_tuning
        from opteryx.connectors.parquet_io.io_tuning import resolve_in_flight_limit
        from opteryx.connectors.parquet_io.pool_reader import ScanFooters
        from opteryx.connectors.parquet_io.pool_reader import open_native_scan_plan
        from opteryx.connectors.parquet_io.predicates import extract_predicate_stats
        from opteryx.expression import get_all_nodes_of_type
        from opteryx.expression.evaluator.evaluation import Pass1PredResolver
        from opteryx.expression.evaluator.evaluation import get_pass1_eval_fn_ptr
        from opteryx.operators._operators import bytecode_is_all_c_native
        from opteryx.operators._operators import resolve_scan_filesystem
        from opteryx.operators._operators import scan_footer_bytes_cache
        from opteryx.variables import resolve as _resolve_var

        sort_name = scan._topn_sort_name
        topn_limit = scan._topn_limit
        predicates = scan.predicates
        if sort_name is None or topn_limit is None or not predicates:
            return None
        if not config.features.parquet_late_materialization:
            return None
        manifest = scan.manifest
        if manifest is None or manifest.get_file_count() == 0:
            return None
        if not scan.columns:
            return None

        # ── the pass-1 / pass-2 column split (by physical name, as the scan reads) ──
        projected_scs = [col.schema_column for col in scan.columns]
        projected_by_name = {sc.name: sc for sc in projected_scs}
        if sort_name not in projected_by_name:
            # TopNScanPushdownStrategy only stamps a HeapSort reading DIRECTLY from
            # this scan, so the sort key must be one of the columns the scan emits —
            # otherwise the HeapSort has nothing to sort on. A scan that reached here
            # without it means that invariant broke upstream; fail loud rather than
            # quietly planning a scan whose top-n reduction has no key.
            raise RuntimeError(
                "compiler: scan carries a fused top-N hint on column "
                f"{sort_name!r}, which is not in the scan's projection — the "
                "TopNScanPushdownStrategy invariant (HeapSort reads directly from "
                "this scan) does not hold"
            )

        p1_scs = []
        p1_seen = set()
        for pred in predicates:
            for ident in get_all_nodes_of_type(pred, select_nodes=(NodeType.IDENTIFIER,)):
                sc = ident.schema_column
                if sc is None or sc.name in p1_seen:
                    continue
                p1_seen.add(sc.name)
                p1_scs.append(sc)
        if not p1_scs:
            return None
        if sort_name not in p1_seen:
            p1_seen.add(sort_name)
            p1_scs.append(projected_by_name[sort_name])
        p2_scs = [sc for sc in projected_scs if sc.name not in p1_seen]
        if not p2_scs:
            # Nothing left for pass 2 to fetch — one pass reads everything anyway.
            return None

        # ── the selectivity gate ────────────────────────────────────────────────────
        # `predicates` is a list of separately-pushed conjuncts (implicitly ANDed),
        # so each is estimated on its own and combined multiplicatively — passing the
        # list to estimate_selectivity would silently return the 1.0 "unknown"
        # default. estimate_selectivity never raises and never returns None (it
        # degrades through stat tiers to a constant), so there is nothing to guard.
        selectivity = 1.0
        for pred in predicates:
            selectivity *= manifest.estimate_selectivity(pred)
        if selectivity > _resolve_var(
            "parquet_late_materialization_max_selectivity",
            scan.properties.variables,
            config.PARQUET_LATE_MATERIALIZATION_MAX_SELECTIVITY,
        ):
            return None

        # ── the predicate must lower to a c-native span ─────────────────────────────
        # Pass 1 evaluates it through opteryx_pass1_predicate_eval's C ABI (the same
        # entry rugo's decode workers already call), which runs the c-native bytecode
        # VM and nothing else. Not lowerable → None → `_native_scan_plan` records the
        # `unlowerable_predicate` (R4) residual on the ordinary path.
        filter_bc = self._lower_scan_predicate(predicates)
        if not bytecode_is_all_c_native(filter_bc):
            return None

        p1_kinds, p1_string_types, p1_decimals, p1_coerce, _p1_widen, bad = (
            self._classify_scan_columns(p1_scs))
        if bad is not None:
            self.scan_residual_reasons[scan.identity] = "non_admissible_kind:" + bad
            return None
        p2_kinds, p2_string_types, p2_decimals, p2_coerce, _p2_widen, bad = (
            self._classify_scan_columns(p2_scs))
        if bad is not None:
            self.scan_residual_reasons[scan.identity] = "non_admissible_kind:" + bad
            return None

        p1_names = [sc.name for sc in p1_scs]
        p2_names = [sc.name for sc in p2_scs]
        paths = manifest.get_file_paths()
        file_sizes = {}
        files = getattr(manifest, "files", None)
        if files:
            for entry in files:
                size = getattr(entry, "file_size_in_bytes", None)
                if isinstance(size, int) and size > 0:
                    file_sizes.setdefault(entry.file_path, size)
        filesystem, connector_type = resolve_scan_filesystem(scan.connector, paths)
        # One gate over BOTH read-sets: every column either pass touches has to be
        # provably decodable, and schema evolution disqualifies the scan outright.
        footers = ScanFooters(self._parquet_field_names(scan))
        rejection = native_scan_rejection(paths, p1_names + p2_names, p1_kinds + p2_kinds,
                                          file_sizes or None, filesystem=filesystem,
                                          footer_bytes_cache=scan_footer_bytes_cache(),
                                          declared_shapes=self._declared_nested_shapes(scan, list(p1_scs) + list(p2_scs)),
                                          footers=footers)
        if rejection is not None:
            self.scan_residual_reasons[scan.identity] = "footer_gate: " + rejection
            return None

        decode_workers = _resolve_var(
            "parquet_gcs_io_workers",
            scan.properties.variables,
            config.PARQUET_GCS_IO_WORKERS,
        ) if connector_type in ("GCS", "GS", "S3") else config.resolve_parquet_local_io_workers(
            _resolve_var(
                "parquet_local_io_workers",
                scan.properties.variables,
                config.PARQUET_LOCAL_IO_WORKERS,
            ),
        )
        # Per-scan IO shaping — resolved ONCE and applied to both passes, so the
        # two plans for one scan cannot disagree about how to fetch.
        # `_scan_overrides` is this relation's validated `WITH(name = value)`
        # settings and outranks the session's SET.
        _scan_vars = scan.properties.variables
        _scan_overrides = scan.scan_overrides
        fetch_ahead = resolve_fetch_ahead(_scan_vars, _scan_overrides)
        fetch_ahead_gate = resolve_fetch_ahead_gate(_scan_vars, _scan_overrides)
        # What the depth is validated against on every scan (see the single-pass
        # site): the remote decode width, never this scan's own local width.
        remote_decode_workers = _resolve_var(
            "parquet_gcs_io_workers",
            scan.properties.variables,
            config.PARQUET_GCS_IO_WORKERS,
        )
        in_flight_override = resolve_in_flight_limit(_scan_vars, _scan_overrides)
        http_tuning = resolve_http_tuning(_scan_vars, _scan_overrides)
        coalesce_tuning = resolve_coalesce_tuning(_scan_vars, _scan_overrides)
        # Row-group pruning triples — identical to the single-pass path, applied to
        # BOTH plans so the two agree on which row groups exist. Pass 2 re-submits
        # only the row groups pass 1 leaves standing, so its own work-item list is
        # unused at run time; its footer map and pipeline are what matter.
        pruning = extract_predicate_stats(predicates) or None
        def _open(names, scs, string_types, decimals, coerce, preds):
            return open_native_scan_plan(
                paths,
                names,
                decode_workers=decode_workers,
                predicates=preds,
                file_sizes=file_sizes or None,
                string_types=string_types,
                decimal_columns=decimals,
                array_columns=[1 if _physical_type(sc) == DrakenType.ARRAY else 0
                               for sc in scs],
                logical_coerce=coerce,
                declared_shapes=self._declared_nested_shapes(scan, scs),
                length_only_columns=[
                    1 if sc.identity in (scan._length_only_columns
                                         or frozenset()) else 0 for sc in scs],
                pool=None,
                fetch_ahead=fetch_ahead,
                fetch_ahead_min_blocks=fetch_ahead_gate,
                remote_decode_workers=remote_decode_workers,
                in_flight_limit_override=in_flight_override,
                http_tuning=http_tuning,
                coalesce_tuning=coalesce_tuning,
                filesystem=filesystem,
                footer_bytes_cache=scan_footer_bytes_cache(),
                footers=footers,
            )

        p1_plan = _open(p1_names, p1_scs, p1_string_types, p1_decimals, p1_coerce, pruning)
        # Pass 2 must NOT re-prune: its work items come from pass 1's survivors, and a
        # second pruning pass would only cost footer work for a list nothing reads.
        p2_plan = _open(p2_names, p2_scs, p2_string_types, p2_decimals, p2_coerce, None)
        self.footer_fetch_ns += p1_plan.footer_fetch_ns + p2_plan.footer_fetch_ns

        # ── the pushed pass-1 predicate ────────────────────────────────────────────
        # Pass1PredResolver turns the lowered bytecode into the Pass1PredCtx the C ABI
        # reads, and OWNS the literal vectors + col_idx arrays the worker dereferences
        # — the NativePlan holds it for the run (see set_latmat_scan_source).
        identity_to_physical = {sc.identity: sc.name for sc in p1_scs}
        identity_to_type = {sc.identity: sc.column_type.physical.value for sc in p1_scs}
        resolver = Pass1PredResolver(filter_bc, identity_to_physical, identity_to_type)
        p1_index_by_name = {name: i for i, name in enumerate(p1_names)}
        pred_col_to_p1 = [p1_index_by_name[n] for n in resolver.col_names]
        # Hand it to rugo as well, so the match runs on the decode workers (in
        # parallel, nogil) for the column shapes rugo can view without a copy. When it
        # declines, LatmatScanSource runs the identical program itself — same ctx,
        # same bytecode, same answer.
        #
        # rugo's view is tagged from the decoded buffers, so the resolver carries the
        # plan's type per column and the eval entry stamps it before running — the
        # worker sees the same operands this thread's fallback would. Not handed over
        # at all when a predicate column's type does not fit in a DrakenVector
        # (DECIMAL scale, TIMESTAMP unit). See pass1_predicate_gate.
        _p1_sc_by_name = {sc.name: sc for sc in p1_scs}
        if pass1_worker_predicate_admissible(
            _p1_sc_by_name[n].column_type for n in resolver.col_names
        ):
            p1_plan.set_pass1_predicate(get_pass1_eval_fn_ptr(), resolver.ctx_ptr(),
                                        resolver.col_names)

        # ── output assembly ───────────────────────────────────────────────────────
        p2_index_by_name = {name: i for i, name in enumerate(p2_names)}
        out_from_p1 = []
        out_from_p2 = []
        for sc in projected_scs:
            if sc.name in p1_index_by_name:
                out_from_p1.append(p1_index_by_name[sc.name])
                out_from_p2.append(-1)
            else:
                out_from_p1.append(-1)
                out_from_p2.append(p2_index_by_name[sc.name])
        emit_ids = [sc.identity for sc in projected_scs]
        return (p1_plan, p2_plan, resolver, pred_col_to_p1,
                p1_index_by_name[sort_name],
                not bool(scan._topn_descending),
                bool(scan._topn_nulls_first),
                int(topn_limit), out_from_p1, out_from_p2, emit_ids)

    def _compile_scan(self, scan, kind, nid):
        # Tag the scan Source (and any materialized buffer source) with the scan node's
        # identity so its per-operator readings attribute back to the ReadRel node.
        self.nplan.set_current_identity(scan.identity)
        self.nplan.set_current_display_name(scan.kind)
        # ReaderNode = the generic non-parquet connector scan ($planets and the other
        # sample/virtual/in-memory relations). Its content is fully read either way
        # (no native streaming exists for it); materializing at plan time keeps
        # execution 100%% native.
        # JsonlReadNode (READ_JSONL, Stage 1): no native JSONL scan source exists
        # yet either, so it goes through the same materialize-at-compile-time path
        # -- read_morsels() streams newline-chunk Morsels out of rugo, and every
        # one is buffered here before native execution starts (same legitimacy as
        # the virtual datasets above; true native streaming is a later stage).
        # CsvReadNode (READ_CSV): same story, except read_morsels() yields one
        # whole-file Morsel per file rather than one per newline-chunk -- rugo's
        # CSV reader has no chunked entry point (see CsvReadNode's docstring).
        if kind == "SkeneReadNode":
            # The composed `WHERE ... ORDER BY ... LIMIT` shape over a wide
            # projection gets the two-pass late-materialization Source. Tried
            # FIRST — it is a strictly narrower shape than the single-pass path
            # below, and when it declines the scan falls through to that path,
            # which is exactly the work skene does today. The Filter node above
            # STAYS in the plan (it is the correctness backstop, and it is why
            # this needs no change to skene's predicate-pushdown decline). See
            # `_skene_latmat_scan_plan`.
            lat = self._skene_latmat_scan_plan(scan, nid)
            if lat is not None:
                from opteryx.expression.evaluator.evaluation import get_pass1_eval_fn_ptr

                (lat_plan, resolver, sort_p1_index, sort_ascending, sort_nulls_first,
                 topn_limit, p1_column_count) = lat
                self.scan_sources[scan.identity] = "NativeSkeneLatmatScanSource"
                manifest = scan.manifest
                file_count = manifest.get_file_count() if manifest is not None else 0
                row_group_count = _skene_row_group_count(manifest, file_count)
                record_count = (
                    manifest.get_record_count() if manifest is not None else None
                )
                self.scan_facts[scan.identity] = {
                    # Pass 1 reads every row group; pass 2 re-reads only the ones
                    # still holding a top-n candidate. This counts the pass-1
                    # sweep — the work the scan is responsible for — the same
                    # number the single-pass path reports for the same query.
                    "files_read": file_count,
                    # Both overwritten by `_fold_skene_scan_facts` once the driver
                    # is done — row-group skipping is a run-time decision here too.
                    "row_groups_read": row_group_count,
                    "row_groups_pruned": 0,
                    # Pass 1 sweeps every row group it CLAIMS and applies the
                    # predicate, so rows-in is the manifest's record count across the
                    # surviving files — the same plan-time number the single-pass
                    # path reports for the same query. It overstates by whatever the
                    # zone map skipped, which `row_groups_pruned` below is the
                    # honest record of.
                    "parquet_rows_before_filter": record_count or 0,
                    # The WIDEST read: pass 2's full projection. Pass 1 reads only
                    # `p1_column_count` of these, which is the whole point — one
                    # number cannot say both, and the projection is what the
                    # single-pass path would have decoded for every row.
                    "columns_read": len(scan.skene_read_schema_columns or []),
                }
                p = self.nplan.new_pipeline()
                self.nplan.set_skene_latmat_scan_source(
                    p, lat_plan, get_pass1_eval_fn_ptr(), resolver.ctx_ptr(),
                    resolver, sort_p1_index, sort_ascending, sort_nulls_first, topn_limit)
                self._remember_types(scan.columns)
                # This Source emits the READ SET (projection ∪ predicate-only
                # columns). A pushed predicate can add a column nobody projects, so
                # narrow back — unlike the single-pass Source, which does it inside
                # itself, this is a Select. It runs on top-n survivors only (a
                # handful of rows), so the operator is not worth avoiding here, and
                # the alternative would be a second emit-mapping in the two-pass C++.
                read_layout = [sc.identity for sc in scan.skene_read_schema_columns]
                emit_ids = [col.schema_column.identity for col in (scan.columns or [])]
                if read_layout != emit_ids:
                    self.nplan.add_select(
                        p, [read_layout.index(identity) for identity in emit_ids],
                        emit_ids)
                return p, emit_ids
            # Zero-Python skene Source: workers claim ROW GROUPS from an atomic
            # counter and decode them independently (skene::read_morsel is a
            # pure function over a buffer). Replaces the compile-time
            # materialized path, which decoded every file serially on the
            # driver thread and held the whole read set resident.
            plan = self._skene_scan_plan(scan)
            if plan is not None:
                splan, filter_bc, read_layout, emit_ids = plan
                self.scan_sources[scan.identity] = "NativeSkeneScanSource"
                manifest = scan.manifest
                file_count = manifest.get_file_count() if manifest is not None else 0
                record_count = (
                    manifest.get_record_count() if manifest is not None else None
                )
                self.scan_facts[scan.identity] = {
                    "files_read": file_count,
                    # A .skene file holds up to 16 row groups, so this is NOT
                    # file_count — it is the manifest's row group total, which is
                    # also the scan's work item count. Files pruned at plan time
                    # are already absent from the manifest, hence 0 pruned HERE:
                    # the manifest pruning strategy reports what it dropped, and
                    # counting it twice would double-report.
                    "row_groups_read": _skene_row_group_count(manifest, file_count),
                    # Row-group SKIPPING happens at RUN time, in the Source's
                    # claim builder, off each file's footer statistics — so this
                    # placeholder is overwritten by `_fold_skene_scan_facts` once
                    # the driver is done. FILE-level pruning is separate, already
                    # applied at plan time, and already reflected in the manifest
                    # counts above; this is never a stand-in for it.
                    "row_groups_pruned": 0,
                    # Rows fed INTO the scan, before its reader-side predicate. With
                    # a pushed predicate that is no longer the same as rows out, so
                    # it is the manifest's record count across the surviving files —
                    # the plan-time number, exactly as the parquet Source reports
                    # `splan.surviving_row_count`. 0 when nothing is pushed
                    # (rows-in == rows-out) or the manifest cannot say.
                    "parquet_rows_before_filter": (
                        record_count if filter_bc is not None and record_count else 0
                    ),
                    # The read set, which is what the Source decodes — projection
                    # plus predicate-only columns, not just the projection.
                    "columns_read": len(scan.skene_read_schema_columns or []),
                }
                if splan.coverage_seed is not None:
                    # P3: decided at plan time, so recorded here - the claim
                    # builder never sees these row groups. Unlike parquet (where
                    # coverage runs over the row groups pruning KEPT), skene's runs
                    # before its zone/runtime pruning, so the disjoint count here
                    # includes row groups a zone term would also have dropped.
                    self.scan_facts[scan.identity]["row_groups_answered_from_statistics"] = splan.covered_row_groups
                    self.scan_facts[scan.identity]["row_groups_disjoint_by_statistics"] = splan.coverage_disjoint_row_groups
                p = self.nplan.new_pipeline()
                self.nplan.set_native_skene_scan_source(p, splan, filter_bc, read_layout)
                # RUNTIME MIN/MAX JOIN FILTER: record what this pipeline's SOURCE
                # is, so a join compiled later can ask whether its probe leg
                # bottoms out in a skene scan and, if so, which FILE column a
                # probe-key identity names. Keyed by pipeline index; a pipeline
                # absent from this map has a source that is not a skene scan
                # (a buffer, a parquet scan, the materialized path), which is the
                # conservative refusal the eligibility test needs.
                self.skene_scan_pipelines[p] = {
                    sc.identity: sc.name for sc in scan.skene_read_schema_columns
                }
                self._remember_types(scan.columns)
                # The Source emits the PROJECTION: it applies the pushed predicate
                # over the read set and drops predicate-only columns itself, so
                # there is no relocated filter and no trailing Select here.
                return p, emit_ids
            # Zero-projection (COUNT(*)) and anything else the native Source
            # declines fall through to the materialized path below, which
            # handles the zero-column morsel shape.
            return self._compile_materialized_source(scan)
        if kind == "PostgresReadNode":
            return self._compile_postgres_scan(scan)
        if kind == "JsonlReadNode":
            return self._compile_jsonl_scan(scan)
        if (
            kind in ("AvroReadNode", "OrcReadNode")
            and scan.manifest is not None
            and scan.manifest.has_deletes()
        ):
            # Only the parquet Source has a row admission: these would return the
            # deleted rows.
            raise NotSupportedError(
                f"Reading {scan.relation} is not supported: it has merge-on-read deletes, "
                "which are only applied to Parquet data files"
            )
        if kind == "AvroReadNode":
            return self._compile_avro_scan(scan)
        if kind == "OrcReadNode":
            return self._compile_orc_scan(scan)
        if kind == "VortexReadNode":
            return self._compile_vortex_scan(scan, nid)
        if (
            kind == "FunctionDatasetNode"
            and scan.function == "GENERATE_SERIES"
            # An untyped column (the binder could not type the arguments) goes to the
            # materialised path, which refuses the series by name.
            and scan.columns[0].schema_column.column_type is not None
            and scan.columns[0].schema_column.column_type.physical == DrakenType.INT64
        ):
            return self._compile_integer_series(scan)
        if kind in ("FunctionDatasetNode", "ReaderNode", "CsvReadNode"):
            return self._compile_materialized_source(scan)
        if kind != "ParquetReadNode":
            _unsupported(f"the {kind} source")
        # R3: the composed `WHERE ... ORDER BY ... LIMIT` shape gets the two-pass
        # late-materialization Source. Tried FIRST — it is a strictly narrower shape
        # than the single-pass path below, and when it declines the scan falls through
        # to that path. See `_latmat_scan_plan`.
        # Merge-on-read deletes: the single-pass native Source applies them as a
        # row admission (DeleteAdmission — deleted rows are never decoded). The
        # two-pass latmat Source has no admission, so it declines them.
        # A search of an embedding index embeds the query here, in the process that runs
        # it, so this process's embedder must be the one the index was built with. Checked
        # at compile, not bind: a process that only binds (jobs' check) embeds nothing.
        if scan.connector is not None and scan.connector.searched_embedding_indexes:
            from opteryx.types.vectors.embedding_capability import active_embedding_capability

            pinned = scan.connector.embedding_identity()
            installed = active_embedding_capability().identity
            if installed != pinned:
                raise MissingDependencyError(
                    pinned,
                    hint=f"{scan.relation}'s embedding index was made by `{pinned}`, and this "
                    f"process has `{installed}` installed. Searching it needs the same embedder: "
                    "load it at startup (load_qwen3_capability, OPTERYX_QWEN3_MODEL_DIR).",
                )
        _scan_manifest = scan.manifest
        _scan_has_deletes = _scan_manifest is not None and _scan_manifest.has_deletes()
        # Row identity runs single-pass (constants/row_identity.py): the two-pass latmat
        # Source renumbers rows between its passes.
        _row_identity = scan.identity in self._stored_positions or (
            scan.step.node_type == LogicalPlanStepType.Scan
            and (scan.step.emit_row_identity or _reads_row_id(scan))
        )
        # A pushed VARIANT path reads through the single-pass Source: the two-pass split
        # is made by chunk name, and a path is not one.
        lat = (None if (_scan_has_deletes or _row_identity
                        or _scan_path_names(scan))
               else self._latmat_scan_plan(scan))
        if lat is not None:
            (p1_plan, p2_plan, resolver, pred_col_to_p1, sort_p1_index, sort_ascending,
             sort_nulls_first, topn_limit, out_from_p1, out_from_p2, emit_ids) = lat
            from opteryx.expression.evaluator.evaluation import get_pass1_eval_fn_ptr
            self.scan_sources[scan.identity] = "LatmatScanSource"
            manifest = scan.manifest
            # `row_groups_read` / `parquet_rows_before_filter` are RUN-TIME and are
            # written by `_fold_skene_scan_facts` from pass 1's pipeline; the plan's
            # own counts are kept under explicitly plan-time names.
            p1_plan.scan_identity = scan.identity
            self.scan_facts[scan.identity] = {
                "files_read": manifest.get_file_count() if manifest is not None else 0,
                "row_groups_planned": p1_plan.row_group_count,
                "row_groups_pruned": p1_plan.pruned_row_group_count,
                "parquet_rows_planned": p1_plan.surviving_row_count,
                # Both passes' column sets — what the scan actually decodes, though
                # pass 2's columns are only decoded for the top-n candidate rows.
                "columns_read": len(out_from_p1),
            }
            p = self.nplan.new_pipeline()
            self.nplan.set_latmat_scan_source(
                p, p1_plan, p2_plan, get_pass1_eval_fn_ptr(), resolver.ctx_ptr(),
                resolver, pred_col_to_p1, sort_p1_index, sort_ascending, sort_nulls_first,
                topn_limit, out_from_p1, out_from_p2, emit_ids)
            self.latmat_scan_pipelines[p] = scan.identity
            self._remember_types(scan.columns)
            # The predicate is fully applied in pass 1, and the Source emits the
            # projection directly — no relocated ExprFilter, no trailing Select.
            return p, emit_ids
        splan = self._native_scan_plan(scan)
        if splan is not None:
            # Zero-Python Source: workers pull decoded row groups straight from
            # the rugo IO pipeline (no per-morsel attach).
            self.scan_sources[scan.identity] = "NativeParquetScanSource"
            manifest = scan.manifest
            reloc = self._relocated_scan_filters.get(scan.identity)
            self.scan_facts[scan.identity] = {
                "files_read": manifest.get_file_count() if manifest is not None else 0,
                # PLAN-TIME: row groups the plan scheduled after plan-time pruning,
                # and their rows. The RUN-TIME `row_groups_read` and
                # `parquet_rows_before_filter` (what the scan actually decoded) are
                # written by `_fold_skene_scan_facts` from the scan's pipeline.
                "row_groups_planned": splan.row_group_count,
                # WP-02: pushed-predicate min/max + bloom pruning at plan time.
                "row_groups_pruned": splan.pruned_row_group_count,
                "parquet_rows_planned": splan.surviving_row_count,
                # Read-set width (projected ∪ role-3 filter-only), not just the
                # projection — that is what the native Source actually decodes.
                "columns_read": len(reloc[1]) if reloc is not None else len(scan.columns),
            }
            if splan.coverage_seed is not None:
                # P3: row groups answered from footer statistics (never read) and
                # row groups the exact coverage terms proved empty beyond pruning.
                self.scan_facts[scan.identity]["row_groups_answered_from_statistics"] = splan.covered_items
                self.scan_facts[scan.identity]["row_groups_disjoint_by_statistics"] = splan.coverage_disjoint_items
            p = self.nplan.new_pipeline()
            # R2: a scan-pushed LIMIT is enforced BY the scan — LimitPushdownStrategy
            # removes the Limit node from the plan when it pushes (limit_pushdown.py
            # `_apply_to_scan`), so no downstream LimitOperator truncates. Pushdown
            # only fires with no pushed predicate and no OFFSET.
            self.nplan.set_native_scan_source(p, splan, scan.limit)
            absent = self._native_scan_absent.get(scan.identity)
            if absent is not None:
                self.nplan.set_native_scan_absent_columns(p, *absent)
            row_identity = self._native_scan_row_identity.get(scan.identity)
            if row_identity:
                # `$file` is a file's index in the target's UNPRUNED list - the one the
                # write sink maps it back through - never its position in this scan's
                # (possibly pruned) manifest.
                if scan.identity in self._stored_positions:
                    target_files, bases, _position = self._stored_positions[scan.identity]
                else:
                    target_files, bases = scan.step.row_identity_files, scan.step.row_id_bases
                if target_files is None:
                    raise InvalidInternalStateError(
                        f"the row-identity scan of {scan.relation} carries no target file list")
                index_of = {path: i for i, path in enumerate(target_files)}
                scanned = manifest.get_file_paths()
                if any(kind == 2 for _sc, kind in row_identity) and bases is None:
                    raise UnsupportedSyntaxError(
                        f"`$row_id` cannot be read from {scan.relation}: its manifest does "
                        "not record every file's row count, so a row's position is unknown")
                unlisted = [path for path in scanned if path not in index_of]
                if unlisted:
                    raise InvalidInternalStateError(
                        f"the row-identity scan of {scan.relation} reads {len(unlisted)} "
                        f"file(s) its target file list does not hold, e.g. {unlisted[0]}")
                self.nplan.set_native_scan_row_identity(
                    p,
                    [splan.fetch_paths.get(path, path) for path in scanned],
                    [index_of[path] for path in scanned],
                    [bases[index_of[path]] if bases is not None else 0 for path in scanned],
                    [kind for _sc, kind in row_identity],
                    [sc.name for sc, _kind in row_identity],
                )
            if _scan_has_deletes:
                self._arm_delete_admission(p, splan, manifest)
            if scan.step.node_type == LogicalPlanStepType.Scan and scan.step.row_id_range is not None:
                self._arm_row_range_admission(p, splan, scan, manifest, _scan_has_deletes)
            # RUNTIME MIN/MAX JOIN FILTER (parquet): same record, same purpose and
            # same refusal semantics as skene_scan_pipelines above. The projection
            # is the right key set: a probe-side join key must be emitted by the
            # scan for the join to read it, so a key that is not here is not a key
            # this scan could serve. `sc.name` is the PHYSICAL (in-file) name —
            # the same thing the latmat plan passes as `col_names`.
            splan.scan_identity = scan.identity
            self.parquet_scan_pipelines[p] = (
                {
                    col.schema_column.identity: col.schema_column.name
                    for col in (scan.columns or [])
                },
                splan,
            )
            self._remember_types(scan.columns)
            if reloc is None:
                emit_ids = [col.schema_column.identity for col in scan.columns]
                if row_identity:
                    # The Source emits row identity after the read set: Select it back
                    # into the projection's order.
                    identity_ids = {sc.identity for sc, _kind in row_identity}
                    emitted = [i for i in emit_ids if i not in identity_ids] + [
                        sc.identity for sc, _kind in row_identity]
                    if emitted != emit_ids:
                        self.nplan.add_select(p, [emitted.index(i) for i in emit_ids], emit_ids)
                return p, emit_ids
            # WP-02: the native Source emits the read-set; apply the relocated
            # residual filter natively over that layout, then Select back to the
            # projection (drops role-3 filter-only columns). The identity Select is
            # elided when read-set == emit-set (need_select False).
            filter_bc, read_layout, emit_indices, emit_ids, need_select, read_scs = reloc
            # Deletes decode through row masks; the worker prefilter's survivor gather
            # assumes full-length predicate columns, so it is not armed there - the
            # relocated filter runs as a native ExprFilter instead.
            if (_scan_has_deletes
                    or not self._arm_scan_prefilter(p, splan, filter_bc, read_layout, read_scs,
                                                    scan.identity, emit_indices)):
                self.nplan.add_expr_filter(p, filter_bc, read_layout)
            if need_select:
                self.nplan.add_select(p, emit_indices, emit_ids)
            return p, emit_ids
        # No Python trampoline fallback (ruled 2026-10-03): a parquet scan neither
        # native Source admits is REFUSED, naming the residual reason, until that
        # reason is closed natively.
        raise NativeScanRefusedError(
            str(scan.relation), self.scan_residual_reasons.get(scan.identity, "unrecorded"))

    def _arm_delete_admission(self, p, splan, manifest):
        """Give a delete-bearing native scan its merge-on-read deletes as a row
        admission (delete_admission.hpp): every delete-bearing file's deleted
        ordinals, keyed by the fetch path its work items use."""
        from opteryx.operators._operators import DeleteAdmissionHandle

        handle = DeleteAdmissionHandle(manifest.native.borrowed_address(), splan.fetch_paths)
        self.nplan.set_native_scan_admission(p, handle.address(), handle)

    def _arm_row_range_admission(self, p, splan, scan, manifest, has_deletes):
        """Admit only the rows whose `$row_id` is in the scan's `row_id_range`
        (RowIdPagingStrategy) as a row admission (row_range_admission.hpp)."""
        from opteryx.operators._operators import RowRangeAdmissionHandle

        if has_deletes:
            raise InvalidInternalStateError(
                f"the scan of {scan.relation} has a $row_id range and merge-on-read deletes; "
                "RowIdPagingStrategy pages only a relation with no deletes")
        bases = scan.step.row_id_bases
        index_of = {path: i for i, path in enumerate(scan.step.row_identity_files)}
        files = [
            (splan.fetch_paths.get(path, path), bases[index_of[path]])
            for path in manifest.get_file_paths()
        ]
        lo, hi = scan.step.row_id_range
        handle = RowRangeAdmissionHandle(files, lo, hi)
        self.nplan.set_native_scan_admission(p, handle.address(), handle)

    def _compile_join(self, nid, node):
        """Hash joins via the generalized native join (keys of any supported type,
        matched on a 64-bit or 128-bit key id, see _key_id_wide; INNER / LEFT OUTER / FULL OUTER / SEMI / null-aware
        ANTI modes). The PROBE side is always the streamed side; for LEFT OUTER the
        plan's preserved (left) leg maps to the probe so unmatched rows emit with
        NULL build payload. FULL OUTER = LEFT OUTER probing (with build-side match
        tracking) plus a tail pipeline whose UnmatchedBuildSource emits the build
        rows no probe matched, NULL-padded — both legs append into one shared
        buffer, the engine's UNION plumbing. CROSS = a zero-key inner join (every
        build row shares one empty key → cartesian). nested_loop = an equi-join
        with a residual `on` predicate applied as a post-join filter."""
        join_type = node.join_type
        if node.step.groupjoin is not None:
            return self._compile_groupjoin_outer(nid, node)
        if join_type == "asof":
            return self._compile_asof_join(nid, node)
        if join_type == "band":
            return self._compile_band_join(nid, node)
        # THREE key rules live here and none of them is interchangeable with another;
        # each disagrees with the others only on NULL, which is why substituting one
        # for another is a silent wrong answer rather than an error.
        #   "left anti null-aware" (NOT IN)   — one NULL on the build side makes every
        #                                        comparison UNKNOWN, emptying the result.
        #   "left anti" / "left semi"          — NOT EXISTS / EXISTS: a NULL key simply
        #                                        matches nothing.
        #   "* not-distinct"                   — INTERSECT / EXCEPT, and the INNER join an
        #                                        aggregate window is rewritten to: NULL is
        #                                        a VALUE that equals itself (IS NOT
        #                                        DISTINCT FROM).
        # Mapping the first two onto each other made NOT EXISTS emit nothing whenever
        # the inner key held a single NULL. Using either in place of the third made
        # `A EXCEPT A` non-empty on any nullable column. See native_join2.hpp's JoinMode.
        #
        # The EXISTENCE-FLAG pair reuses the Semi/Anti key rules unchanged and differs
        # only in the EMIT: every probe row survives and the verdict is appended as a
        # BOOL column (SemiAntiProbeOperator::emit_existence). They are separate
        # join_type strings rather than a flag on "left semi"/"left anti" precisely so
        # that every optimizer strategy switching on the type keeps treating them as
        # unknown: a rewrite that assumes "left semi" REMOVES rows is a wrong answer
        # when applied to a join that keeps them all.
        modes = {"inner": 0, "left outer": 1, "left semi": 2,
                 "left anti null-aware": 3, "left anti": 4,
                 "cross": 0, "nested_loop": 0, "full outer": 5,
                 "left semi not-distinct": 6, "left anti not-distinct": 7,
                 "left existence": 2, "left existence anti": 4,
                 "inner not-distinct": 9}
        if join_type not in modes:
            _unsupported(f"a {join_type} join")
        mode = modes[join_type]
        # The EXISTENCE-FILTER family: every mode that emits probe rows rather than
        # joined rows. Named once because five separate decisions below key off it
        # (residual handling, build payload, emit narrowing, probe payload, return
        # shape) and a mode missing from any ONE of them is silently compiled as an
        # inner join — it would emit pair rows and the wrong cardinality.
        semi_anti_modes = (2, 3, 4, 6, 7)
        # The existence flag's output identity — the BOOL column the probe appends
        # after the emitted probe columns, which the projection above reads. None for
        # every filtering mode.
        existence_column = node.step.existence_column \
            if join_type in ("left existence", "left existence anti") else None
        if join_type in ("left existence", "left existence anti") and existence_column is None:
            _unsupported("an existence join with no output column to flag into")
        existence_name = existence_column.schema_column.identity \
            if existence_column is not None else None
        # UNKNOWN is a NULL in the flag (projected IN / NOT IN); EXISTS is two-valued.
        existence_three_valued = bool(node.step.existence_three_valued)
        is_cross = join_type == "cross"
        # Legs by label; plan.legs refuses a join whose legs are not labelled
        # (architect ruling 2026-09-27: nothing reads a leg from edge order).
        left_leg, right_leg = self.plan.legs(nid)
        legs = {"left": left_leg, "right": right_leg}

        left_cols = list(node.step.left_columns or [])
        right_cols = list(node.step.right_columns or [])
        # A pure theta nested_loop join (e.g. `ON a > b`, no equi conjunct at all) has
        # no columns to key on — extract_join_fields only ever populates left_columns/
        # right_columns from Eq conjuncts (opteryx/planner/binder/join_helpers.py), so
        # this is the same zero-key shape CROSS already uses (every build row shares
        # one empty key -> every probe row matches every build row); the nested_loop
        # residual filter below then narrows that cartesian product down to the real
        # theta predicate. A MIXED equi+theta join still has real keys here and takes
        # the normal keyed path, with the untouched theta conjunct applied as the same
        # residual filter.
        # A SEMI/ANTI with a residual and no key (`x IN (SELECT <outer value> FROM t)`)
        # is the same shape: every pair is a candidate and the residual decides.
        keyless_existence = (
            mode in (2, 4) and node.step.residual is not None and not left_cols and not right_cols
        )
        zero_key = is_cross or keyless_existence or (
            join_type == "nested_loop" and not left_cols and not right_cols
        )
        if zero_key:
            left_cols, right_cols = [], []
        elif not left_cols or len(left_cols) != len(right_cols):
            _unsupported("a join without aligned key lists")

        # A nested_loop node carries an `on` COMPARISON referencing BOTH legs — it
        # cannot be a pre-scan filter. Applied as a post-join filter over the
        # combined layout below (fails loud if not c-native).
        #
        # ⛔ Only the conjuncts the KEY did not already decide. `on` is equi conjuncts
        # PLUS whatever could not be keyed, and re-checking a keyed equality per pair
        # is work the hash key has already done — join_algorithm's own docstring calls
        # it "an extra, wholly redundant residual re-check of the equi condition it
        # already keyed on". It is not free: an absorbed band join re-compared a
        # VARCHAR key on every one of 26M emitted pairs.
        #
        # A conjunct is dropped ONLY if it is exactly the shape `extract_join_fields`
        # turns into a key pair. An Eq with an expression operand is NOT keyed (it
        # comes back as `unkeyed`) and must stay, or the join silently widens.
        residual = node.step.on if join_type == "nested_loop" else None
        if residual is not None and left_cols and right_cols:
            residual = _residual_without_keyed_equalities(
                residual, node.step.left_relation_names or [], node.step.right_relation_names or []
            )

        # A SEMI/ANTI node may carry a CORRELATED NON-EQUALITY residual, split off the
        # EXISTS subquery by decorrelate_subquery, post-bind (TPC-H Q21). Unlike nested_loop's,
        # this one CANNOT be a post-join filter: SEMI/ANTI emit probe rows already
        # collapsed to existence, so the predicate has to gate the existence test
        # inside the probe. It therefore needs the build payload the plain SEMI/ANTI
        # path deliberately drops.
        filter_residual = node.step.residual if mode in semi_anti_modes else None

        # Every conjunct of the ON clause must be evaluated by SOMETHING.
        #
        # `left_cols`/`right_cols` are populated only from Eq conjuncts spanning the
        # two legs (binder/join_helpers.extract_join_fields), so a theta conjunct —
        # `a.x > b.y` — leaves no trace in them. INNER re-plans such a join as
        # `nested_loop` and applies the whole ON as a post-join residual filter, so it
        # is honoured there. Every OTHER join type kept its own join_type, had no
        # residual channel, and SILENTLY DROPPED the conjunct — returning, exactly, the
        # answer to the equi-only join:
        #
        #   planets JOIN satellites ON planets.id = satellites.planetId
        #                          AND planets.mass > satellites.radius
        #                     engine   truth
        #     INNER               156     156
        #     LEFT                179     161   <- the equi-only LEFT join's answer
        #     FULL                179     182
        #     LEFT SEMI             7       4
        #     LEFT ANTI             2       5
        #
        # and it was invisible to the join-algebra oracles because dropping the
        # conjunct UNIFORMLY leaves the identities intact (SEMI + ANTI still equalled
        # |planets|). Per architect ruling only INNER supports a theta conjunct; the
        # rest refuse. A bare theta ON already refused here ("aligned key lists") — the
        # loud path and the silent one sat next to each other.
        on_condition = node.step.on
        if on_condition is not None and residual is None and filter_residual is None:
            unkeyed = len(_and_conjuncts(on_condition)) - len(left_cols)
            if unkeyed > 0:
                # Deliberately NOT named by `join_type`: a user-written RIGHT JOIN
                # arrives here as "left outer" (the planner swaps the legs), so
                # echoing it would tell the user their query says something it does
                # not. State the rule instead.
                _unsupported(
                    f"an ON clause with {unkeyed} condition(s) that are not an equality "
                    "between the two relations, on a join that is not an INNER join "
                    "(INNER is the only join type that supports a non-equality join "
                    "condition)"
                )

        # RIGHT SEMI / RIGHT ANTI: the same answer with the legs exchanged, taken when
        # JoinAlgorithmStrategy found the leg this join would otherwise MATERIALISE to
        # be far larger than the one it streams. The rule below pins the emitted leg to
        # the probe, which also pins the other leg into the hash table — two decisions
        # that only look like one. See native_join2.hpp's Join2MarkSink.
        #
        # Restricted to plain Semi (2) and plain Anti (4). AntiNullAware and the
        # NotDistinct set-operation modes read their answer from a property of the
        # BUILD side, and exchanging the legs changes which relation that property
        # describes — a wrong answer, not a slower one.
        # Never for the existence flag: the swapped path emits the BUILD leg, and the
        # flag is a value ON the probe leg's rows. Exchanging the legs would emit the
        # wrong relation entirely, not merely a different plan for the same answer.
        if mode in (2, 4) and existence_name is None \
                and node.step.swap_build_side:
            return self._compile_swapped_semi_anti(
                node, legs, mode, left_cols, right_cols, filter_residual
            )

        # LEFT OUTER with the legs EXCHANGED — the preserved LEFT leg BUILDS and the
        # right leg streams past it, emitting the same rows by a different
        # materialisation (native_join2.hpp's JoinMode::RightOuter). Taken only when
        # JoinAlgorithmStrategy set the flag, which is also where the two prices are
        # owned: the exchange is BLOCKING, and a LIMIT above it cannot short-circuit
        # the probe. Raised to mode 8 HERE rather than in `modes` above because it is
        # not a join TYPE the parser can produce — no SQL spells it — it is a physical
        # choice about an ordinary "left outer".
        #
        # Never with a residual: `residual` is lowered against the (build, probe) pair
        # layout, and exchanging the legs reverses that layout. Equi-only is the shape
        # the flag is granted for, and this is the second lock on it.
        swap_left_outer = (
            mode == 1
            and bool(node.step.swap_build_side)
            and residual is None
            and bool(left_cols)
        )
        if swap_left_outer:
            mode = 8

        # INNER / CROSS: build = left leg (CROSS builds right for the scalar side).
        # LEFT OUTER / SEMI / ANTI: the LEFT leg is the preserved/filtered side —
        # it must be the PROBE; the RIGHT leg builds the table.
        # RIGHT OUTER (mode 8): the exchange — the preserved LEFT leg builds instead.
        if is_cross:
            build_id, probe_id = legs["right"], legs["left"]
            build_keys, probe_keys = [], []
        elif mode in (0, 8, 9):
            build_id, probe_id = legs["left"], legs["right"]
            build_keys, probe_keys = left_cols, right_cols
        else:
            build_id, probe_id = legs["right"], legs["left"]
            build_keys, probe_keys = right_cols, left_cols

        # RIGHT / FULL OUTER JOIN ... USING (and NATURAL): each merged column is
        # COALESCE(left key, right key), emitted BY THE JOIN (binder/join.py mints its
        # identity). On probe-emitted rows that is the probe key — matched rows have
        # equal keys, unmatched rows a NULL build half — so the probe key is listed a
        # second time in the probe payload under the merged identity. On the rows the
        # unmatched-build tail emits the probe half is NULL, so the tail fills that
        # slot from the build key instead (UnmatchedBuildSource::fill_from_build).
        # Keys are matched as an unordered pair: RIGHT OUTER arrives here with its
        # legs swapped (join_rewriter), which reverses left/right but not the pair.
        # Resolved from the PRE-coercion key lists — the merged column carries the
        # key's own value, never a synthetic CAST.
        merged_specs = []   # (merged identity, build key identity, probe key identity)
        for merged_identity, key_a, key_b in (node.step.using_merged or []):
            if mode not in (0, 1, 5, 8, 9):
                _unsupported("a merged USING column on a join that does not emit rows "
                             "from both sides")
            match = [k for k in range(len(build_keys))
                     if {build_keys[k], probe_keys[k]} == {key_a, key_b}]
            if len(match) != 1:
                _unsupported("a merged USING column whose keys are not a join key pair")
            k = match[0]
            merged_specs.append((merged_identity, build_keys[k], probe_keys[k]))

        # Keys whose two sides disagree on numeric category get a materialized CAST
        # column so both sides hash the same representation (see _join_key_coercions).
        build_coercions, probe_coercions = self._join_key_coercions(
            node, build_keys, probe_keys)

        bp, blayout = self.compile_node(build_id)
        self.nplan.set_current_identity(node.identity)  # own the build sink + probe below
        self.nplan.set_current_display_name(node.kind)
        # `blayout` is the leg's real output; `bkeyout` may carry extra synthetic cast
        # columns at the end. Payload/output use the former, key indices the latter.
        bkeyout, build_keys = self._coerce_join_keys(bp, blayout, build_keys, build_coercions)
        build_key_idx = []
        for identity in build_keys:
            if identity not in bkeyout:
                _unsupported("a build-side join key the engine could not resolve here")
            build_key_idx.append(bkeyout.index(identity))
        ref = self.nplan.new_join2_ref(self._key_id_wide(build_keys, null_keys=mode in (6, 7, 9)))
        # A join KEY column's purpose is spent the moment it is hashed. The build sink
        # reads its keys off the input morsel at sink time and retains only
        # `payload_col_idx` (equality downstream is 64-bit hash identity, never a value
        # comparison), so a key excluded from the payload is released with the morsel —
        # the operator already implements "kill it when its purpose is spent". What
        # defeated it was this compiler handing it EVERY column as payload, so the pair
        # width was carried to the top of the plan and dropped by the Exit select: 235
        # of the 498 columns joins emit across the 22 TPC-H queries were dead, and the
        # gather is the expensive half (~4.7ns/row for a fixed-width column, ~122ns/row
        # for a VARCHAR, at 15M output rows).
        #
        # `pre_update_columns` is snapshotted BEFORE this join's own columns are
        # collected, so it holds exactly what is still wanted AFTER the join and never
        # the keys the join itself needs — the two are separate sets and the key
        # indices below are untouched (they address `bkeyout`/`pkeyout`, not payload).
        #
        # One shape keeps the full width: a SEMI/ANTI correlated residual, lowered
        # against `blayout + playout` INSIDE the probe, which is a layout this pruning
        # does not build and cannot narrow.
        #
        # A nested_loop residual used to keep it too, and that was over-broad. The
        # residual is an `add_expr_filter` over `out_layout` — the RETAINED lists — so
        # what it needs is its OWN operand columns, not every column of both legs.
        #
        # Measured on a 6.1bn-pair absorbed band join, single-variable:
        #     301.7s  neither fix
        #     213.3s  residual stripped of keyed equalities only
        #     159.3s  both
        # so this pruning is worth 1.34x on top of the residual fix, NOT redundant
        # with it. ⛔ It contributes NOTHING when `live` is empty (a COUNT(*) with no
        # surviving payload keeps `prune_payload` False either way) — do not re-test
        # it on such a query and conclude it is dead, which is a mistake already made
        # once here.
        live = node.pre_update_columns
        # ⛔ UNION, not replacement: a residual operand that nothing above the join
        # wants is still read PER PAIR, so dropping it would be a compile failure at
        # best and the wrong column at worst.
        residual_live = set()
        if residual is not None:
            from opteryx.expression import get_all_nodes_of_type

            residual_live = {
                reference.schema_column.identity
                for reference in get_all_nodes_of_type(residual, (NodeType.IDENTIFIER,))
                if reference.schema_column is not None
            }
        # `live` empty means UNKNOWN (see _live_positions), never "nothing is wanted",
        # so an unknown live set still disables pruning — a residual's operands alone
        # are NOT a safe stand-in for it.
        prune_payload = bool(live) and filter_residual is None
        payload_live = live | residual_live
        # SEMI/ANTI emit probe rows only — no build payload needed, UNLESS a
        # correlated residual has to read build-side columns to decide existence.
        semi_no_payload = mode in semi_anti_modes and filter_residual is None
        if semi_no_payload:
            build_payload = []
            build_types, build_logical, build_element = [], [], []
        else:
            build_payload = _live_positions(blayout, payload_live) if prune_payload \
                else list(range(len(blayout)))
            build_types, build_logical, build_element = self._payload_types(
                build_id, [blayout[i] for i in build_payload])
        # The unmatched-build tail copies each merged column's BUILD key out of the
        # build half, so it must be retained even when nothing above wants it.
        if mode in (5, 8):
            for _, build_key, _ in merged_specs:
                position = blayout.index(build_key)
                if position not in build_payload:
                    build_payload.append(position)
                    build_types, build_logical, build_element = self._payload_types(
                        build_id, [blayout[i] for i in build_payload])
        # `join_output_rows_estimate` (physical planner, execution_estimates.py) is how many rows this
        # join is expected to EMIT — the one number the build sink cannot measure for
        # itself when it decides whether consolidating its retained payload beats
        # re-copying it per output row. -1 means unknown, which keeps the sink on its
        # existing gather; never fabricate a number here.
        est_rows = node.join_output_rows_estimate
        # The set-operation key rule has to be given to BOTH halves. The probe derives
        # it from `mode`, but the build sink never sees the mode — and it is the build
        # side that decides whether a NULL-keyed row enters the table at all. Passing
        # it here (rather than letting the sink default) is what keeps the two in step:
        # a build that drops NULL keys under a not-distinct probe would lose every NULL
        # row silently, which is the original bug wearing a different hat.
        null_equal = mode in (6, 7, 9)
        self.nplan.set_join2_build_sink(bp, build_key_idx, build_payload, ref,
                                        build_types, build_logical, build_element,
                                        mode in (5, 8),  # build side preserved: track matches
                                        _estimate_to_int64(
                                            est_rows,
                                            f"output-row estimate for the {join_type} join"),
                                        null_equal)

        # NOT IN with more than one key is a correlated one: decorrelation writes the
        # membership pair first, the correlation pairs after it.
        if mode == 3 and len(build_key_idx) > 1:
            self.nplan.set_join2_correlated_not_in(bp)

        pp, playout = self.compile_node(probe_id)
        self.nplan.set_current_identity(node.identity)  # probe op belongs to the join
        self.nplan.set_current_display_name(node.kind)
        pkeyout, probe_keys = self._coerce_join_keys(pp, playout, probe_keys, probe_coercions)
        probe_key_idx = []
        for identity in probe_keys:
            if identity not in pkeyout:
                _unsupported("a probe-side join key the engine could not resolve here")
            probe_key_idx.append(pkeyout.index(identity))
        # RUNTIME MIN/MAX JOIN FILTER. Here, not earlier, because eligibility
        # depends on what the probe leg compiled to — and the probe leg cannot be
        # compiled first (compile order is run order, and the build must run
        # first, which is the very property that makes the bound safe).
        # `probe_keys` is post-coercion, so a synthetic CAST key is not a scanned
        # column and is refused inside.
        # A join whose match costs more than a hash miss — a SEMI join, or any
        # residual condition — gains from a scan-side key filter even as the first
        # join over the scan's rows (NativeParquetScanSource::arm_key_filters).
        costly_match = mode == 2 or residual is not None or filter_residual is not None
        self._wire_runtime_bounds(bp, pp, mode, build_keys, probe_keys,
                                  existence_name, costly_match=costly_match)
        probe_payload = _live_positions(playout, payload_live) if prune_payload \
            else list(range(len(playout)))
        # SEMI/ANTI EMIT set. An existence filter emits surviving PROBE rows, so its
        # payload is not the question — what it re-gathers is. Its probe key is read
        # on every row and, unless something above also selects it, is wanted by
        # nothing once `survivors` exists: the join is where it dies, one operator
        # earlier than the sort/window fix could kill it.
        #
        # This is deliberately NOT gated on `prune_payload`. That gate exists because
        # a residual reads the unpruned PAIR layout — a different set, built by
        # build_output from `probe_payload`, which stays full width below. Narrowing
        # what the filter OUTPUTS cannot affect what the residual READS.
        #
        # None = emit everything (unknown live set, or nothing dead — the latter
        # keeps the untouched path rather than paying for an identity subset).
        semi_emit = None
        if mode in semi_anti_modes and live:
            semi_emit = _live_positions(playout, live)
            if len(semi_emit) == len(playout):
                semi_emit = None
        # "Emit everything" emits the probe STREAM, and a cross-type key widened that
        # stream: _coerce_join_keys appended its CAST column(s) after the leg's real
        # columns, past the end of `playout`. Emitted, the CAST rode out under no
        # identity, and the next operator's first computed column — placed at
        # index len(playout) by the layout — physically read it: `SELECT r0.year,
        # (r0.gender > 'syny') AS f ... LEFT ANTI JOIN ... ON r0.year = r1.radius`
        # answered f = 2004.0, the year cast to DOUBLE. Narrow back to the leg's own
        # columns whenever the stream is wider than the layout.
        if mode in semi_anti_modes and semi_emit is None and len(pkeyout) != len(playout):
            semi_emit = list(range(len(playout)))
        semi_layout = list(playout) if semi_emit is None \
            else [playout[i] for i in semi_emit]
        if filter_residual is not None:
            # The residual reads one column from each side, so the probe needs the
            # FULL probe payload as well as the build payload retained above. It is
            # lowered against the pair layout the probe materializes internally —
            # build payload first, then probe payload — the same order
            # Join2ProbeOperator::build_output emits.
            pair_layout = list(blayout) + list(playout)
            bc = self._lower_expression(
                filter_residual, "a correlated EXISTS residual condition"
            )
            self.nplan.add_join2_probe_residual(pp, ref, probe_key_idx, probe_payload,
                                                mode, bc, pair_layout, semi_emit,
                                                existence_name, existence_three_valued)
            if existence_name is not None:
                return pp, semi_layout + [existence_name]   # rows kept, verdict appended
            return pp, semi_layout            # existence filter — probe rows, narrowed
        # Merged USING columns ride at the END of the probe payload: the probe key
        # again, labelled with the merged identity (see merged_specs above).
        merged_probe_positions = [playout.index(probe_key) for _, _, probe_key in merged_specs]
        emitted_probe_payload = probe_payload + merged_probe_positions
        self.nplan.add_join2_probe(pp, ref, probe_key_idx,
                                   [] if mode in semi_anti_modes else emitted_probe_payload,
                                   mode, semi_emit, existence_name, existence_three_valued)
        if existence_name is not None:
            return pp, semi_layout + [existence_name]       # rows kept, verdict appended
        if mode in semi_anti_modes:
            return pp, semi_layout            # existence filter — probe rows, narrowed
        # Join2ProbeOperator emits build payload columns first, then probe payload — in
        # payload-index order, so the output layout is the two RETAINED lists.
        out_layout = ([blayout[i] for i in build_payload]
                      + [playout[j] for j in probe_payload]
                      + [merged for merged, _, _ in merged_specs])
        if residual is not None:
            # nested_loop residual `on` predicate over the combined layout. Lower
            # it (fails loud if not c-native), resolve column refs against the
            # joined stream, and append a filter to the probe pipeline.
            bc = self._lower_expression(residual, "a nested-loop join condition")
            self.nplan.add_expr_filter(pp, bc, out_layout)
        if mode in (5, 8):
            # BUILD-PRESERVED tail, for both modes that preserve the build side:
            # FULL OUTER, and the exchanged LEFT OUTER (mode 8), which reaches this
            # with the SAME shape — it differs only in whether the probe also emitted
            # its misses, a decision already made inside the probe operator.
            #
            # The probe leg and the unmatched-build leg stream into ONE shared buffer
            # (the UNION plumbing). The tail pipeline is created AFTER the probe
            # pipeline — pipelines run in creation order, so by the time
            # UnmatchedBuildSource pulls, every probe worker has finished and the
            # matched[] flags are complete.
            probe_types, probe_logical, probe_element = self._payload_types(
                probe_id, [playout[j] for j in emitted_probe_payload])
            # (probe payload slot of the merged column, build payload column of its
            # build key) — the tail copies the latter into the former.
            fill_from_build = [
                (len(probe_payload) + m, build_payload.index(blayout.index(build_key)))
                for m, (_, build_key, _) in enumerate(merged_specs)
            ]
            buf = self.nplan.new_buffer()
            self.nplan.set_buffer_append_sink(pp, buf)
            tail = self.nplan.new_pipeline()
            self.nplan.set_current_identity(node.identity)
            self.nplan.set_current_display_name(node.kind)
            self.nplan.set_unmatched_build_source(tail, ref, probe_types, probe_logical,
                                                  probe_element, fill_from_build)
            self.nplan.set_buffer_append_sink(tail, buf)
            p2 = self.nplan.new_pipeline()
            self.nplan.set_buffer_source(p2, buf)
            return p2, out_layout
        return pp, out_layout

    # ---- GROUPJOIN (docs/GROUPJOIN_DESIGN.md; native_groupjoin.hpp) -----------------
    #
    # Lowers a GroupJoinStrategy annotation to three pipelines — build, accumulate,
    # emit — the same sequencing the RIGHT SEMI exchange relies on (pipelines run in
    # creation order). The plan's nodes are unchanged; the annotated pair compiles
    # here instead of as a join followed by a GROUP BY.

    def _wire_groupjoin(self, owner, join_node, build_id, stream_id, build_keys,
                        stream_keys, payload_ids, aggregates, per_key, multiply_d,
                        unmatched, prefilter=True, null_equal=False):
        build_co, stream_co = self._join_key_coercions(join_node, build_keys, stream_keys)
        bp, blayout = self.compile_node(build_id)
        self.nplan.set_current_identity(owner.identity)
        self.nplan.set_current_display_name("GroupJoinNode")
        bkeyout, bkeys = self._coerce_join_keys(bp, blayout, build_keys, build_co)
        build_key_idx = []
        for identity in bkeys:
            if identity not in bkeyout:
                _unsupported("a groupjoin build key the engine could not resolve here")
            build_key_idx.append(bkeyout.index(identity))
        # None = the build leg's whole output (the outer-leg form: everything the plan
        # above may read from O travels on the emitted rows).
        if payload_ids is None:
            payload_ids = list(blayout)
        for identity in payload_ids:
            if identity not in blayout:
                _unsupported("a groupjoin build column the engine could not resolve here")
        build_payload = [blayout.index(identity) for identity in payload_ids]
        types, logical, element = self._payload_types(build_id, list(payload_ids))
        ref = self.nplan.new_join2_ref(self._key_id_wide(bkeys, null_keys=null_equal))
        # track_matches retains the NULL-keyed build rows a LEFT form must still emit.
        # `null_equal`: an "inner not-distinct" join (an aggregate window's partition
        # join) — NULL keys enter the table and match; the stream sink and the SEMI
        # prefilter below must use the same rule.
        self.nplan.set_join2_build_sink(bp, build_key_idx, build_payload, ref,
                                        types, logical, element,
                                        unmatched != 0, -1, null_equal)

        sp, slayout = self.compile_node(stream_id)
        self.nplan.set_current_identity(owner.identity)
        self.nplan.set_current_display_name("GroupJoinNode")
        skeyout, skeys = self._coerce_join_keys(sp, slayout, stream_keys, stream_co)
        stream_key_idx = []
        for identity in skeys:
            if identity not in skeyout:
                _unsupported("a groupjoin stream key the engine could not resolve here")
            stream_key_idx.append(skeyout.index(identity))
        # An EXPRESSION operand would otherwise be computed on every streamed row,
        # matched or not (TPC-H Q12: 15M rows computed, 312K used — 1.237x slower
        # fused). A SEMI probe against the same build table first keeps only rows
        # that match, so the projection below runs on exactly the joined rows; the
        # accumulate sink then probes those again for their slot.
        if prefilter and any(agg.parameters and agg.parameters[0].node_type
                             not in (NodeType.IDENTIFIER, NodeType.WILDCARD)
                             for agg in aggregates):
            self.nplan.add_join2_probe(sp, ref, stream_key_idx,
                                       list(range(len(skeyout))), 6 if null_equal else 2)
        oplayout = self._project_agg_operands(sp, aggregates, skeyout)
        specs = self._parse_aggregates(aggregates, oplayout)
        if len(specs) != len(aggregates):
            _unsupported("a groupjoin aggregate list the engine could not lower one-to-one")
        operand_types, operand_logical = self._agg_operand_types(specs, aggregates)
        gj = self.nplan.new_groupjoin_state(ref, specs, operand_types, operand_logical)
        self.nplan.set_groupjoin_accum_sink(sp, gj, stream_key_idx, null_equal)

        ep = self.nplan.new_pipeline()
        self.nplan.set_current_identity(owner.identity)
        self.nplan.set_current_display_name("GroupJoinNode")
        self.nplan.set_groupjoin_source(ep, gj, per_key, multiply_d, unmatched)
        self._remember_types(aggregates)
        return ep, list(payload_ids) + [spec[0] for spec in specs]

    def _compile_groupjoin_organic(self, node):
        """`Γ_k;F(R ⋈ S)` with k = R's join key: one row per distinct build key, the
        partials multiplied by the key's build multiplicity. Replaces the join AND the
        GROUP BY."""
        ann = node.step.groupjoin
        join_nid = ann["join"]
        join_node = self.plan[join_nid]
        left_leg, right_leg = self.plan.legs(join_nid)
        left_cols = list(join_node.step.left_columns or [])
        right_cols = list(join_node.step.right_columns or [])
        if ann["build"] == "left":
            build_id, stream_id, build_keys, stream_keys = left_leg, right_leg, left_cols, right_cols
        else:
            build_id, stream_id, build_keys, stream_keys = right_leg, left_leg, right_cols, left_cols
        if list(ann["keys"]) != build_keys:
            raise InvalidInternalStateError(
                "groupjoin annotation's build keys no longer match the join it names")
        aggregates = list(node.step.aggregates or [])
        ep, layout = self._wire_groupjoin(
            node, join_node, build_id, stream_id, build_keys, stream_keys,
            list(ann["payload"]), aggregates, ann["per_key"], ann["multiply_d"],
            ann["unmatched"], ann["prefilter"])
        having = node.step.having_condition
        if ann["per_key"]:
            # Registered unarmed: no GROUP BY sink exists for a HeapSort to cut.
            self._groupby_sinks[node.identity] = (ep, [], [], False, frozenset(layout))
            self._apply_having(ep, having, layout)
            return ep, layout

        # PER ROW: one partial (F¹) per build row, re-aggregated by an ordinary GROUP
        # BY over the build-side group columns (F²: counts and sums add, extremes
        # fold). A streamed join-key group column is its build-side equal, re-labelled.
        alias = dict(ann["alias"])
        group_ids = _group_by_identities(node.step)
        if alias:
            indices = list(range(len(layout))) + [layout.index(alias[g]) for g in alias]
            layout = layout + list(alias)
            self.nplan.add_select(ep, indices, layout)
        # The source emits payload then one partial per aggregate; the alias select
        # only appended, so the partials keep their positions.
        partial_ids = layout[len(ann["payload"]):len(ann["payload"]) + len(aggregates)]
        fold = {"CountStar": "Sum", "Count": "Sum", "Sum": "Sum", "Min": "Min",
                "Max": "Max", "AnyValue": "AnyValue"}
        specs = []
        for identity, agg in zip(partial_ids, aggregates):
            fn = self._groupjoin_partial_fn(agg)
            if fn not in fold:
                raise InvalidInternalStateError(
                    f"groupjoin per-row partial {fn} has no re-aggregation")
            specs.append((identity, fold[fn], layout.index(identity)))
        key_idx = []
        for gid in group_ids:
            if gid not in layout:
                _unsupported("a groupjoin GROUP BY key the engine could not resolve here")
            key_idx.append(layout.index(gid))
        buf = self.nplan.new_buffer()
        self.nplan.set_groupby_sink(
            ep, key_idx, group_ids, [True] * len(group_ids), specs, buf,
            _estimate_to_int64(node.group_count_estimate, "group-count estimate for GROUP BY"),
            self._key_id_wide(list(group_ids)), self._key_pack_types(list(group_ids)))
        p2 = self.nplan.new_pipeline()
        self.nplan.set_buffer_source(p2, buf)
        out_layout = list(group_ids) + [spec[0] for spec in specs]
        self._groupby_sinks[node.identity] = (
            ep, [spec[0] for spec in specs], [spec[1] for spec in specs],
            having is None, frozenset(out_layout))
        self._apply_having(p2, having, out_layout, sink_pipeline=ep)
        return p2, out_layout

    @staticmethod
    def _groupjoin_partial_fn(agg):
        if agg.value == "COUNT":
            operand = (agg.parameters or [None])[0]
            return "CountStar" if operand is not None and operand.node_type == NodeType.WILDCARD else "Count"
        return {"SUM": "Sum", "MIN": "Min", "MAX": "Max", "ANY_VALUE": "AnyValue"}.get(agg.value, agg.value)

    def _compile_groupjoin_outer(self, nid, node):
        """`O ⋈_k Π*(Γ_k;F(S [⋉ reducer]))`: build O, stream S, emit every O row with
        its key's aggregate. The Projects between the join and the aggregate are
        evaluated over the emitted rows; a nested_loop residual becomes a filter."""
        ann = node.step.groupjoin
        step = node.step
        outer_id = ann["outer_leg"]
        agg_node = self.plan[ann["aggregate"]]
        aggregates = list(agg_node.step.aggregates or [])
        outer_keys = list(ann["outer_keys"])
        stream_keys = list(ann["stream_keys"])
        residual = None
        if node.join_type == "nested_loop":
            residual = _residual_without_keyed_equalities(
                step.on, step.left_relation_names or [], step.right_relation_names or [])
        # Payload: O's whole output. Narrowing it to what the plan above reads is a
        # separate optimisation (the join path's `pre_update_columns` pruning).
        ep, layout = self._wire_groupjoin(
            node, node, outer_id, ann["stream"], outer_keys, stream_keys, None,
            aggregates, False, False, ann["unmatched"],
            null_equal=node.join_type == "inner not-distinct")
        # The aggregate's GROUP BY keys are S columns; every emitted row is a MATCHED
        # row (INNER only — GroupJoinStrategy), where they equal O's keys, so they are
        # O's key columns re-labelled.
        if ann["unmatched"] != 0:
            raise InvalidInternalStateError(
                "outer-leg groupjoin annotated on a non-INNER join")
        indices = list(range(len(layout))) + [layout.index(k) for k in outer_keys]
        layout = layout + stream_keys
        self.nplan.add_select(ep, indices, layout)
        for project_nid in reversed(list(ann["projects"])):
            pstep = self.plan[project_nid].step
            emitted = list(pstep.columns or []) + list(pstep.passthrough_columns or [])
            exprs = list(pstep.hoisted_columns or []) + emitted
            eval_nodes = [col for col in exprs if col.node_type != NodeType.IDENTIFIER]
            if eval_nodes:
                layout = self._add_computed(ep, eval_nodes, layout)
        if residual is not None:
            bc = self._lower_expression(residual, "a nested-loop join condition")
            self.nplan.add_expr_filter(ep, bc, layout)
        return ep, layout

    def _compile_swapped_semi_anti(self, node, legs, mode, left_cols, right_cols,
                                   filter_residual):
        """RIGHT SEMI / RIGHT ANTI — build the LEFT leg, stream the right one.

        Three pipelines, and their ORDER is the mechanism, not a detail: pipelines run
        in creation order, so the build is complete before the stream marks against it,
        and the stream is complete before the source reads the marks. This mirrors how
        the FULL OUTER tail above is sequenced, for the same reason.

            build   left leg  -> Join2BuildSink(track_matches=True)
            stream  right leg -> Join2MarkSink            (emits nothing)
            emit              -> SemiAntiBuildSource(emit_matched)

        The emitted rows are identical to the LEFT form's; what changes is which leg is
        materialised, that nothing emits until the stream is drained, and that rows
        arrive in build order. JoinAlgorithmStrategy owns those consequences — by the
        time we are here the decision is made.
        """
        build_id, probe_id = legs["left"], legs["right"]
        build_keys, probe_keys = left_cols, right_cols

        build_coercions, probe_coercions = self._join_key_coercions(
            node, build_keys, probe_keys)
        bp, blayout = self.compile_node(build_id)
        self.nplan.set_current_identity(node.identity)
        self.nplan.set_current_display_name(node.kind)
        bkeyout, build_keys = self._coerce_join_keys(bp, blayout, build_keys, build_coercions)
        build_key_idx = []
        for identity in build_keys:
            if identity not in bkeyout:
                _unsupported("a build-side join key the engine could not resolve here")
            build_key_idx.append(bkeyout.index(identity))
        ref = self.nplan.new_join2_ref(self._key_id_wide(build_keys, null_keys=mode in (6, 7, 9)))

        # Both payloads stay FULL WIDTH, the same call the LEFT form makes whenever a
        # correlated residual exists and for the same reason: the residual is lowered
        # against the pair layout, so narrowing either half moves the indices it reads.
        # The cost is different here and much smaller — this build side is the SMALL
        # leg (that is why the swap was taken), and the streamed side retains nothing
        # at all, so its width is per-morsel work rather than a resident table.
        # Narrowing to `live` U `residual reads` is a real optimisation, and a separate
        # one; doing it inline here would be a column-index bug waiting to happen.
        build_payload = list(range(len(blayout)))
        build_types, build_logical, build_element = self._payload_types(
            build_id, list(blayout))
        # track_matches=True is the whole mechanism: it allocates the matched[] flags
        # the mark sink writes and the source reads. est_output_rows stays unknown —
        # payload consolidation is a fan-out trade, and an existence filter has none.
        self.nplan.set_join2_build_sink(bp, build_key_idx, build_payload, ref,
                                        build_types, build_logical, build_element,
                                        True, -1, False)

        sp, playout = self.compile_node(probe_id)
        self.nplan.set_current_identity(node.identity)
        self.nplan.set_current_display_name(node.kind)
        pkeyout, probe_keys = self._coerce_join_keys(sp, playout, probe_keys, probe_coercions)
        probe_key_idx = []
        for identity in probe_keys:
            if identity not in pkeyout:
                _unsupported("a streamed-side join key the engine could not resolve here")
            probe_key_idx.append(pkeyout.index(identity))
        probe_payload = list(range(len(playout)))
        # RUNTIME MIN/MAX JOIN FILTER on the STREAMED leg — the large one, which
        # is why the swap was taken. Sound for BOTH semi and anti here, unlike the
        # un-swapped forms: the streamed leg emits nothing at all (Join2MarkSink),
        # and a streamed row outside the build key range can mark nothing either
        # way. What is emitted is the BUILD leg, which no bound touches.
        #
        # Mode is passed as INNER's code because that is what this allow-list
        # means — "a streamed row that cannot match cannot affect the answer" —
        # and it is true here for mode 4 (anti) as well, which the un-swapped
        # allow-list correctly refuses.
        self._wire_runtime_bounds(bp, sp, 0, build_keys, probe_keys, None)

        if filter_residual is None:
            self.nplan.set_join2_mark_sink(sp, ref, probe_key_idx, probe_payload)
        else:
            # Pair layout is build payload then streamed payload — the order
            # Join2ProbeOperator::build_output emits, which Join2MarkSink reuses.
            bc = self._lower_expression(
                filter_residual, "a correlated EXISTS residual condition"
            )
            self.nplan.set_join2_mark_sink(sp, ref, probe_key_idx, probe_payload,
                                           bc, list(blayout) + list(playout))

        ep = self.nplan.new_pipeline()
        self.nplan.set_current_identity(node.identity)
        self.nplan.set_current_display_name(node.kind)
        # SEMI emits the build rows that were matched; ANTI the ones that were not.
        self.nplan.set_semi_anti_build_source(ep, ref, mode == 2)
        return ep, list(blayout)

    # ---- implicit numeric join-key coercion ---------------------------------------
    #
    # A join keys on COLUMNS, by index — the native build sink and probe hash the raw
    # buffers. So two keys of different physical types never match: INT64 `2` and
    # FLOAT64 `2.0` hash differently and the probe finds nothing. Left unhandled that
    # is a SILENT WRONG ANSWER (`k IN (SELECT k)` returned no rows; `NOT IN` returned
    # rows it should have excluded), which is why the coercion happens here rather
    # than being left to the operator.
    #
    # The fix materializes a CAST column on whichever side is narrower and keys on
    # THAT, so both sides hash the same representation. The synthetic column is
    # internal to the join: it is appended after the leg's real columns and excluded
    # from the payload and the output layout, so `SELECT *` is unchanged.
    #
    # SCOPE — the decision keys off PHYSICAL type, not category, with one verified
    # exception:
    #
    #   * INTEGER x INTEGER is left alone. All 64 signed/unsigned width mixes
    #     (int8..int64 x uint8..uint64) already join correctly — the native key hash
    #     canonicalises integer width — and `test_join_key_integer_widths_interoperate`
    #     pins that, so this exception cannot rot silently into a wrong answer.
    #   * FLOAT32 x FLOAT64 is NOT the same story and IS coerced: floats are hashed at
    #     their stored width, so the two never match. Same category, still broken.
    #   * DECIMAL is coerced on SCALE as well as physical type (`_keys_alike`): the
    #     hash reads the unscaled integer, so 1.00 and 1.0000 never matched.
    #   * TIMESTAMP is coerced on UNIT, for the same reason as DECIMAL's scale, and a
    #     DATE against a TIMESTAMP is midnight of its day.
    #   * Every other key (string, TIME) is untouched.

    _JOIN_CAST_TARGETS = {
        "FLOAT": "DOUBLE",
        "INTEGER": "INTEGER",
        "DECIMAL": "DECIMAL",
        "TIMESTAMP": "TIMESTAMP",
    }

    def _join_key_coercions(self, node, build_keys, probe_keys):
        """``(build_coercions, probe_coercions)``: two lists PARALLEL to ``build_keys``
        and ``probe_keys``, each entry None or (bound IDENTIFIER node, cast target
        name, target type) for a key whose pair would hash differently. Read off
        ``node.on``'s bound schema columns, so it does not depend on either leg having
        compiled.

        Per POSITION, never per identity: a coercion belongs to a key PAIR. One column
        can key two pairs - `o.k = j.id AND o.k = j.avg`, which a correlated scalar
        subquery `o.k = (SELECT AVG(..) .. WHERE id = o.k)` decorrelates into - and
        only the INT-vs-FLOAT pair needs `o.k` cast. Keyed by identity, the cast
        leaked onto the INT-vs-INT pair too, which then hashed FLOAT64 against INT64,
        matched nothing, and returned zero rows."""
        from opteryx.expression import NodeType, get_all_nodes_of_type

        build_coercions = [None] * len(build_keys)
        probe_coercions = [None] * len(probe_keys)
        on = node.step.on
        if on is None or not build_keys:
            return build_coercions, probe_coercions

        by_identity = {}
        for comparison in get_all_nodes_of_type(on, (NodeType.COMPARISON_OPERATOR,)):
            if comparison.value != "Eq":
                continue
            for side in (comparison.left, comparison.right):
                if side is None or side.node_type != NodeType.IDENTIFIER:
                    continue
                schema_column = side.schema_column
                if schema_column is not None:
                    by_identity[schema_column.identity] = side

        for position, (build_identity, probe_identity) in enumerate(zip(build_keys, probe_keys)):
            build_node = by_identity.get(build_identity)
            probe_node = by_identity.get(probe_identity)
            if build_node is None or probe_node is None:
                continue
            build_ct = build_node.schema_column.column_type
            probe_ct = probe_node.schema_column.column_type
            pair = self._key_pair_target(build_identity, build_ct, probe_identity, probe_ct)
            if pair is None:
                continue
            target_name, target = pair
            if not _keys_alike(build_ct, target):
                build_coercions[position] = (build_node, target_name, target)
            if not _keys_alike(probe_ct, target):
                probe_coercions[position] = (probe_node, target_name, target)
        return build_coercions, probe_coercions

    def _key_pair_target(self, build_identity, build_ct, probe_identity, probe_ct):
        """``(cast target name, target type)`` both sides of one equality key pair
        are hashed as, or None when the pair already hashes the same values alike.

        Integer pairs need no cast - the 64-bit key hash extends every integer to
        64 bits - except UINT64 against a signed integer, where UINT64 v >= 2^63
        hashes as v - 2^64: that pair is cast to DECIMAL(38, 0)
        (`uint64_signed_key_type`), unless the scan statistics prove the UINT64
        side never reaches 2^63 (`_below_sign_bit`)."""
        from opteryx.types.logical_type import LogicalCategory
        from opteryx.types.logical_type import find_compatible_type as _lt_find_compatible
        from opteryx.types.logical_type import uint64_signed_key_type
        from opteryx.types.type_unification import decimal_key_type

        if build_ct is None or probe_ct is None:
            return None
        if _keys_alike(build_ct, probe_ct):
            return None
        timestamp = _timestamp_key_type(build_ct, probe_ct)
        if timestamp is not None:
            return "TIMESTAMP", timestamp
        numeric = (LogicalCategory.INTEGER, LogicalCategory.FLOAT, LogicalCategory.DECIMAL)
        build_category, probe_category = build_ct.category, probe_ct.category
        if build_category not in numeric or probe_category not in numeric:
            return None                                   # out of scope, unchanged
        if build_category == LogicalCategory.INTEGER == probe_category:
            target = uint64_signed_key_type(build_ct, probe_ct)
            unsigned = build_identity if build_ct.physical == DrakenType.UINT64 else probe_identity
            if target is None or self._below_sign_bit(unsigned):
                return None
        elif LogicalCategory.FLOAT not in (build_category, probe_category):
            target = decimal_key_type(build_ct, probe_ct)
        elif build_category == probe_category:
            # Same category, different width — only FLOAT reaches here. Widen both
            # sides to the category's widest so the narrow side is promoted rather
            # than the wide one truncated.
            target = _lt_find_compatible([build_category, probe_category])
        else:
            target = _join_numeric_target_type(build_category, probe_category)
        if target is None:
            return None
        target_name = self._JOIN_CAST_TARGETS.get(target.category.name)
        if target_name is None:
            _unsupported(
                "a join between %s and %s keys" % (build_category.name, probe_category.name))
        return target_name, target

    def _below_sign_bit(self, identity):
        """True when authoritative scan statistics prove the UINT64 column
        ``identity`` holds no value >= 2^63 - so its 64-bit key hash cannot meet a
        negative signed value's. No statistics, stale statistics, or a column no scan
        of this plan produces (a computed or renamed column): False. A UNION's output
        reuses its left leg's identities while carrying every leg's values, so no
        UNION output identity qualifies."""
        if self._below_sign_bit_ids is None:
            self._below_sign_bit_ids = set()
            union_ids = set()
            for _nid, step in self.plan.nodes(data=True):
                if step.kind == "UnionNode":
                    union_ids.update(col.schema_column.identity for col in step.columns or [])
                manifest = step.manifest if step.is_scan else None
                if manifest is None or not manifest.stats_are_authoritative:
                    continue
                for col in step.columns or []:
                    sc = col.schema_column
                    if sc.column_type is None or sc.column_type.physical != DrakenType.UINT64:
                        continue
                    bounds = manifest.min_max(sc.name)
                    if bounds is not None and bounds[1] is not None and bounds[1] < 2**63:
                        self._below_sign_bit_ids.add(sc.identity)
            self._below_sign_bit_ids -= union_ids
        return identity in self._below_sign_bit_ids

    def _asof_match_coercions(self, node):
        """Key-coercion entries for an ASOF MATCH_CONDITION whose two sides differ.

        An ASOF match column is a join key by another name, and it has the identical
        failure mode `_join_key_coercions` exists for: the ASOF bisect orders rows by
        `sort_num_key`, which normalises each column by ITS OWN physical type — a
        sign-flip for signed ints, the IEEE order transform for doubles. Each encoding
        is order-preserving on its own and the two are NOT comparable to each other,
        so a cross-type MATCH_CONDITION emitted matches that violated the condition
        the user wrote:

          satellites AS a ASOF JOIN planets AS b MATCH_CONDITION(a.id < b.orbital_velocity)
            -> 173 of 177 matched rows had a.id >= b.orbital_velocity

        Same-type match columns were, and are, correct. Rather than refuse the
        cross-type form this reuses the coercion the equi-key path already ratified:
        CAST the narrower side and order on that, so both sides normalise through one
        encoding.

        Returns {identity: (key_node, target_name, target_ct)}; the call site hands
        `_coerce_join_keys` the one entry per side it takes (an ASOF join has a single
        match column on each side, so there is no pair for an identity to leak into).
        """
        from opteryx.types.logical_type import INT64
        from opteryx.types.logical_type import LogicalCategory

        left_identity = node.step.asof_left_column
        right_identity = node.step.asof_right_column
        left_ct = self._asof_column_type(node, left_identity)
        right_ct = self._asof_column_type(node, right_identity)
        if _keys_alike(left_ct, right_ct):
            return {}
        numeric = (LogicalCategory.INTEGER, LogicalCategory.FLOAT, LogicalCategory.DECIMAL)
        left_category, right_category = left_ct.category, right_ct.category
        timestamp = _timestamp_key_type(left_ct, right_ct)
        if timestamp is None and (left_category not in numeric or right_category not in numeric):
            # No coercion exists for this pair, so the two sides would be ordered
            # through different normalisations and the join would emit matches that
            # violate the MATCH_CONDITION. REFUSE rather than answer wrongly.
            _unsupported(
                "an ASOF join whose MATCH_CONDITION compares %s to %s (only numeric, DATE "
                "and TIMESTAMP match columns are coerced; CAST one side explicitly)"
                % (left_category.name, right_category.name)
            )
        from opteryx.types.logical_type import find_compatible_type as _lt_find_compatible
        from opteryx.types.logical_type import uint64_signed_key_type
        from opteryx.types.type_unification import decimal_key_type

        if timestamp is not None:
            target = timestamp
        elif left_category == LogicalCategory.INTEGER == right_category:
            # sort_num_key orders signed integers as v ^ 2^63 and unsigned ones raw,
            # so a signed x unsigned pair orders through two encodings at every
            # width. Same-signedness pairs share one and need no cast.
            unsigned = (DrakenType.UINT8, DrakenType.UINT16, DrakenType.UINT32, DrakenType.UINT64)
            if (left_ct.physical in unsigned) == (right_ct.physical in unsigned):
                return {}
            target = uint64_signed_key_type(left_ct, right_ct) or INT64
        elif LogicalCategory.FLOAT not in (left_category, right_category):
            target = decimal_key_type(left_ct, right_ct)
        elif left_category == right_category:
            target = _lt_find_compatible([left_category, right_category])
        else:
            target = _join_numeric_target_type(left_category, right_category)
        if target is None:
            return {}
        target_name = self._JOIN_CAST_TARGETS.get(target.category.name)
        if target_name is None:
            _unsupported(
                "an ASOF join between %s and %s match columns"
                % (left_category.name, right_category.name)
            )

        coercions = {}
        for identity, column_type in ((left_identity, left_ct), (right_identity, right_ct)):
            if _keys_alike(column_type, target):
                continue
            coercions[identity] = (self._key_node(identity, column_type), target_name, target)
        return coercions

    def _asof_column_type(self, node, identity):
        """The ColumnType of an ASOF match or ON column: its compiled stream's where
        that is recorded (scans, unions), else the type the binder gave it - a computed
        column has only that. Both legs must have compiled."""
        from opteryx.expression import NodeType, get_all_nodes_of_type

        column_type = self._cts.get(identity)
        if column_type is not None:
            return column_type
        for condition in (node.step.asof_condition, node.step.on):
            for column in get_all_nodes_of_type(condition, (NodeType.IDENTIFIER,)):
                sc = column.schema_column
                if sc.identity == identity and sc.column_type is not None:
                    return sc.column_type
        # Uncoerced, two types that differ would answer wrongly without a word.
        _unsupported("an ASOF join on a column whose type the compiler cannot resolve")

    def _asof_key_coercions(self, node, build_keys, probe_keys):
        """`_join_key_coercions` for an ASOF join's ON keys: the same per-pair rule
        (`_key_pair_target`) over `_asof_column_type`'s types."""
        build_coercions = [None] * len(build_keys)
        probe_coercions = [None] * len(probe_keys)
        for position, (build_identity, probe_identity) in enumerate(zip(build_keys, probe_keys)):
            build_ct = self._asof_column_type(node, build_identity)
            probe_ct = self._asof_column_type(node, probe_identity)
            pair = self._key_pair_target(build_identity, build_ct, probe_identity, probe_ct)
            if pair is None:
                continue
            target_name, target = pair
            if not _keys_alike(build_ct, target):
                build_coercions[position] = (self._key_node(build_identity, build_ct), target_name, target)
            if not _keys_alike(probe_ct, target):
                probe_coercions[position] = (self._key_node(probe_identity, probe_ct), target_name, target)
        return build_coercions, probe_coercions

    def _key_node(self, identity, column_type):
        """An IDENTIFIER for a key the plan already bound, read under its stream type."""
        from opteryx.compiled.structures.expressions import LogicalColumn
        from opteryx.expression import NodeType

        name = self._names.get(identity)
        return LogicalColumn(
            NodeType.IDENTIFIER,
            name,
            schema_column=self.plan_context.columns.reference(
                identity, name if name is not None else "join key", column_type
            ),
            arena=self.plan_context.expressions,
        )

    def _coerce_join_keys(self, p, layout, keys, coercions):
        """Append a CAST column for every key in ``keys`` that needs coercing.

        ``coercions`` is PARALLEL to ``keys`` (see _join_key_coercions): entry i is
        None or the cast for key i. Returns ``(grown_layout, keys)`` where ``keys``
        names the columns to hash — the synthetic identity where one was minted, the
        original otherwise. The caller keeps the PRE-growth layout for payload/output
        purposes."""
        if len(coercions) != len(keys):
            raise InvalidInternalStateError(
                "join key coercions are not parallel to the join keys"
            )
        if not any(coercions):
            return layout, keys
        from opteryx.expression import NodeType
        from opteryx.planner import build_literal_node
        from opteryx.types.schema import FunctionColumn

        layout = list(layout)
        out_keys = []
        # The same column cast to the same target at two positions is ONE column.
        minted = {}
        for identity, entry in zip(keys, coercions):
            if entry is None or identity not in layout:
                out_keys.append(identity)
                continue
            key_node, target_name, target_ct = entry
            if (identity, target_ct) in minted:
                out_keys.append(minted[(identity, target_ct)])
                continue
            schema_column = self.plan_context.columns.computed(
                FunctionColumn,
                "%s::%s(join key)" % (self._layout_name(identity), target_name),
                column_type=target_ct,
                aliases=[],
            )
            # A DECIMAL cast is parameterized: the kernel reads (precision, scale)
            # off the CAST node's `parameters`, exactly as the SQL path supplies them
            # for `CAST(x AS DECIMAL(p, s))`. Minting the node with no parameters
            # made every implicit DECIMAL join-key coercion — any equi-join pairing a
            # DECIMAL column with an INTEGER or FLOAT one — die at plan time with
            # `ValueError: CAST to DECIMAL requires (precision, scale)`. The target
            # ColumnType already carries the descriptor; hand it down rather than
            # letting it stop at the type object.
            cast_parameters = []
            if target_ct.logical is not None and target_name == "DECIMAL":
                cast_parameters = [
                    build_literal_node(int(target_ct.logical.precision), plan_context=self.plan_context),
                    build_literal_node(int(target_ct.logical.scale), plan_context=self.plan_context),
                ]
            cast_node = Cast(
                value=target_name,
                left=key_node,
                parameters=cast_parameters,
                schema_column=schema_column,
                arena=self.plan_context.expressions,
            )
            layout = self._add_computed(p, [cast_node], layout)
            if schema_column.identity not in layout:
                _unsupported("an implicit join-key cast the projection layer declined")
            minted[(identity, target_ct)] = schema_column.identity
            out_keys.append(schema_column.identity)
        return layout, out_keys

    def _compile_unnest(self, in_edges, node):
        """CROSS JOIN UNNEST (single input): expand the source ARRAY column into one
        row per element via the native UnnestOperator, which repeats each parent row
        by its array length and appends the flattened element under the target
        identity.

        Row-count semantics (NULL/empty arrays, INNER vs OUTER) are draken's rule,
        stated in full above cxx_unnest in draken/draken_native.cpp. This compiler
        does not restate it and must not encode an assumption about it."""
        step = node.step
        source = step.unnest_column
        if source is None:
            _unsupported("a CROSS JOIN UNNEST without a source")
        # The unnested column may arrive parenthesised.
        if source.node_type == NodeType.NESTED:
            source = source.centre
        target_identity = step.unnest_target.schema_column.identity

        if step.unnest_function == "CIDR_UNNEST":
            return self._compile_resumable_unnest(
                in_edges, node, source, target_identity, self.nplan.add_cidr_unnest)
        if source.schema_column is not None and (
                _physical_type(source.schema_column) == DrakenType.VARIANT):
            return self._compile_resumable_unnest(
                in_edges, node, source, target_identity, self.nplan.add_variant_unnest)

        if source.node_type == NodeType.LITERAL:
            return self._compile_unnest_literal(in_edges, node, source, target_identity)

        source_sc = source.schema_column
        if source_sc is None:
            _unsupported("a CROSS JOIN UNNEST source column without a bound identity")

        (p, layout) = self._compile_only_child(in_edges, "UnnestJoinNode", node)
        array_identity = source_sc.identity
        if array_identity not in layout:
            # A COMPUTED source (UNNEST(SPLIT(name,'a'))): nothing projected it, so the
            # stream genuinely does not carry it — the operator addresses its array by
            # COLUMN INDEX and flattens the child off that column's owner, neither of
            # which an arena intermediate has. Project it first and the operator gets
            # the plain column it requires; an ExprProject output adopts the ARRAY child
            # (native_expression.hpp), so it is indistinguishable from a native ARRAY
            # column here. Mirrors _project_agg_operands and the SORT operand hoist.
            #
            # A non-c-native source still fails, one level down, inside _add_computed's
            # own gate — which is the honest place for it to fail.
            if _physical_type(source_sc) != DrakenType.ARRAY:
                _unsupported("a CROSS JOIN UNNEST over a source that is not an array")
            layout = self._add_computed(p, [source], layout)
            if array_identity not in layout:
                _unsupported("a CROSS JOIN UNNEST source array the engine could not resolve here")

        # Prune dead parent columns before the fan-out replicates them (see
        # _narrow_unnest_input). Must run AFTER the computed-source hoist above, or
        # the array column it just added would not be in the layout being narrowed.
        layout = self._narrow_unnest_input(p, layout, node, keep_identities=(array_identity,))
        array_idx = layout.index(array_identity)

        # Drop the consumed source array unless something ABOVE the unnest still
        # reads it (`pre_update_columns` is projection_pushdown's liveness set).
        # Dropping matters: a replicated ARRAY column cannot pass through a
        # downstream gather_rows join/sort. Keeping it is required by `SELECT *`.
        # An empty/absent liveness set means "unknown" — keep, never lose a column.
        needed = node.pre_update_columns
        drop_source = bool(needed) and array_identity not in needed

        # A WHERE on the unnested column, folded here by predicate_pushdown. The
        # native operator evaluates it over the array's CHILD vector before the
        # fan-out, so the rows it rejects are never built — an unnest explodes, and a
        # filter above it pays for every row it is about to throw away.
        #
        # The program is resolved against the ONE-COLUMN layout `[target_identity]`
        # because that is what the child vector is presented as. predicate_pushdown
        # only folds predicates reading nothing but the target, so nothing else can
        # need resolving; if that ever changes, _resolve_bc_for_layout fails loudly on
        # the unresolvable identity rather than reading a wrong column.
        folded = list(step.filter_conditions or [])
        bytecode = None
        if folded:

            condition = folded[0]
            for extra in folded[1:]:
                conjunction = And(arena=self.plan_context.expressions)
                conjunction.left = condition
                conjunction.right = extra
                condition = conjunction
            bytecode = self._lower_expression(
                condition, "a filter pushed into a CROSS JOIN UNNEST")

        # Work out the output layout BEFORE deciding on the pushed DISTINCT — the
        # precondition is a statement about that layout.
        new_layout = list(layout)
        if drop_source:
            new_layout[array_idx] = target_identity
        else:
            new_layout.append(target_identity)

        # PUSHED DISTINCT (distinct_pushdown set the intent; this is the veto).
        # Honoured ONLY when the target is the sole column leaving the unnest: with
        # any other column present, two rows sharing a target value are DIFFERENT
        # rows and dropping one deletes a distinct result. The optimizer cannot make
        # this test — a no-ON Distinct dedups on whatever reaches it, which its
        # `.columns` does not describe — so the check belongs here, against the real
        # layout, and a flag that fails it is silently and correctly ignored.
        #
        # The Distinct node is NOT removed. This is a per-worker pre-reduction that
        # shrinks what the DistinctSink has to dedup; only the sink dedups ACROSS
        # workers.
        distinct_target = (
            bool(step.distinct_target)
            and len(new_layout) == 1
            and new_layout[0] == target_identity
        )

        if bytecode is not None or distinct_target:
            self.nplan.add_unnest_filtered(p, array_idx, target_identity, drop_source,
                                           bytecode, [target_identity], distinct_target)
        else:
            self.nplan.add_unnest(p, array_idx, target_identity, drop_source)
        return p, new_layout

    def _narrow_unnest_input(self, p, layout, node, keep_identities=()):
        """Drop parent columns the fan-out would replicate for nothing, BEFORE it fans out.

        CROSS JOIN UNNEST does not expand, it EXPLODES: rows out is the SUM of the
        array lengths. A parent column that nothing above the unnest reads is still
        replicated across every expanded row and then discarded by the Project above,
        so the waste is paid at the EXPANDED row count. A select placed AFTER the
        unnest cannot recover it — the copies have already been built.

        `drop_source` (below) already removes the consumed source ARRAY. This removes
        the parent's OTHER dead columns, which `drop_source` never covered. The
        clearest case is a COMPUTED source, `UNNEST(SPLIT(s, ','))`: `s` is live
        BELOW the unnest because SPLIT reads it, and dead ABOVE it, so projection
        pushdown cannot prune it at the scan the way it prunes an unread column out
        of a plain `UNNEST(arr)`. Measured on this corpus that is one ~24-byte VARCHAR
        replicated across 1.7M expanded rows to be thrown away.

        `keep_identities` are columns the OPERATOR still needs — the source array.
        They are live by definition but are deliberately absent from
        `pre_update_columns`, which is snapshotted before the node's own columns are
        collected precisely so it holds what survives once those columns' purpose is
        spent.

        `ColumnSelectOperator` is zero-copy (it moves each kept column's shared
        owner), so on the no-dead-column path this costs nothing and is skipped
        outright.

        An empty `pre_update_columns` means UNKNOWN, not "nothing is wanted", so it
        keeps every column — never lose a column to an assumption."""
        live = node.pre_update_columns
        if not live:
            return layout
        keep = [
            i for i, identity in enumerate(layout)
            if identity in live or identity in keep_identities
        ]
        if len(keep) == len(layout):
            return layout      # nothing dead — stay on the untouched path
        narrowed = [layout[i] for i in keep]
        self.nplan.add_select(p, keep, narrowed)
        return narrowed

    def _compile_resumable_unnest(self, in_edges, node, source, target_identity, add_operator):
        """CROSS JOIN CIDR_UNNEST (text CIDR blocks into one IPV4 row each) and CROSS JOIN
        UNNEST over a VARIANT (a JSON list into one VARIANT row per item). Both expand one
        input row in bounded batches; ``add_operator`` is the NativePlan method that adds
        the one in hand.

        There is deliberately NO literal variant to mirror _compile_unnest_literal.
        A literal source is projected as a constant column and expanded through the
        same streaming operator, because the plan-time route is wrong twice for a CIDR:
        it would need an arbitrary size limit (a literal /0 is 4.3 billion addresses
        materialized during compilation), and vector_from_sequence cannot attach
        the IPV4 descriptor — so the column would DECLARE IPV4 while carrying a
        bare integer vector, render as numbers, and be refused by CIDR_AGG.
        """
        source_sc = source.schema_column
        if source_sc is None:
            _unsupported(f"a CROSS JOIN {node.step.unnest_function} source without a bound identity")

        (p, layout) = self._compile_only_child(in_edges, "UnnestJoinNode", node)
        source_identity = source_sc.identity
        if source_identity not in layout:
            # Literal or computed source: nothing projected it, and the operator
            # addresses its source by COLUMN INDEX. Project it first — the same
            # hoist the array form does one branch down.
            layout = self._add_computed(p, [source], layout)
            if source_identity not in layout:
                _unsupported(f"a CROSS JOIN {node.step.unnest_function} source the engine "
                             "could not resolve here")

        # Same fan-out prune as the array form — and CIDR_UNNEST is the extreme of
        # the shape, expanding one row to a whole subnet.
        layout = self._narrow_unnest_input(p, layout, node, keep_identities=(source_identity,))
        source_idx = layout.index(source_identity)

        # Same liveness rule as the array form: drop the consumed source only when
        # projection_pushdown proves nothing above reads it. Absent set == unknown,
        # so keep it — never lose a column to an assumption.
        needed = node.pre_update_columns
        drop_source = bool(needed) and source_identity not in needed

        add_operator(p, source_idx, target_identity, drop_source)
        new_layout = list(layout)
        if drop_source:
            new_layout[source_idx] = target_identity
        else:
            new_layout.append(target_identity)
        return p, new_layout

    def _compile_unnest_literal(self, in_edges, node, source, target_identity):
        """CROSS JOIN UNNEST over a LITERAL array (`T CROSS JOIN UNNEST((a,b,c)) AS x`).
        The literal is a PLAN CONSTANT: materialize its elements once, here, into a
        one-column morsel (the same legitimacy as `_compile_materialized_source`'s
        virtual datasets) and let the native operator tile it across the input rows.
        Unlike the column form there is no source ARRAY column to consume, so the
        target column is APPENDED to the layout."""
        from draken.interop.vector_sequence import vector_from_sequence
        from draken.morsels.morsel import Morsel

        # A bare scalar is a one-element array.
        values = list(source.value) if type(source.value) is tuple else [source.value]
        physical = _physical_type(node.step.unnest_target.schema_column)
        if physical is None or physical == DrakenType.VARIANT:
            _unsupported("a CROSS JOIN UNNEST over a literal array of untyped elements")
        # A DECIMAL element is built at its own precision/scale.
        logical = node.step.unnest_target.schema_column.column_type.logical

        literal_morsel = Morsel.from_vectors(
            [target_identity], [vector_from_sequence(values, dtype=physical, logical=logical)])

        (p, layout) = self._compile_only_child(in_edges, "UnnestJoinNode", node)

        # This form never had a `drop_source` at all — it only ever APPENDS, so
        # every parent column rode the fan-out regardless of whether anything read
        # it. There is no source array to exempt here, so the keep-set is purely
        # what is live above.
        layout = self._narrow_unnest_input(p, layout, node)

        self.nplan.add_unnest_literal(p, literal_morsel, target_identity)
        return p, list(layout) + [target_identity]

    def _compile_asof_build(self, nid):
        """Compile an ASOF's build leg: ``(pipeline, layout, position)``.

        Of the build rows tied on the match column the last in STORED order wins (ruled
        2026-12-22). When the leg is a stored parquet table or READ_PARQUET (its files in
        path order), read through nothing but filters and projections, its scan is asked
        for each row's `$row_id` and ``position`` is that column's identity in ``layout``;
        it belongs to the join, not to the leg's output. For any other leg ``position`` is
        None and the last tied row to ARRIVE wins: the last in order for an ORDER BY,
        whose rows arrive sorted; unspecified for a join, an aggregate, a UNION, a CTE used
        more than once or another file format, whose rows arrive in no fixed order."""
        projections = []
        at = nid
        while self.plan[at].kind in ("FilterNode", "ProjectionNode"):
            if self.plan[at].kind == "ProjectionNode":
                projections.append(at)
            ((at, _target, _role),) = self.plan.ingoing_edges(at)
        scan = self.plan[at]
        if scan.kind != "ParquetReadNode" or scan.manifest is None:
            return *self.compile_node(nid), None

        from opteryx.constants.row_identity import ROW_ID
        from opteryx.compiled.structures.expressions import LogicalColumn
        from opteryx.types.logical_type import ColumnType

        step = scan.step
        files = bases = None
        if step.node_type == LogicalPlanStepType.Scan:
            files, bases = step.row_identity_files, step.row_id_bases
        if files is None:
            files = tuple(scan.manifest.get_file_paths())
        if bases is None and not (
                step.node_type == LogicalPlanStepType.Scan and _reads_row_id(scan)):
            # Only the ORDER is read, so a file whose row count is unknown needs no exact
            # base: each file starts past any row the one before it could hold.
            bases = tuple(i << 40 for i in range(len(files)))
        position = self.plan_context.columns.relation_column(
            step.alias, ROW_ID, column_type=ColumnType(physical=DrakenType.INT64),
            nullable=False, origin=[step.alias])
        scan.columns = list(scan.columns) + [
            LogicalColumn(node_type=NodeType.IDENTIFIER, source_column=ROW_ID,
                          schema_column=position, arena=self.plan_context.expressions)]
        self._stored_positions[scan.identity] = (files, bases, position.identity)
        self._stored_position_through.update((p, position.identity) for p in projections)
        pipeline, layout = self.compile_node(nid)
        # The plan is left as it was found.
        scan.columns = [c for c in scan.columns if c.schema_column.identity != position.identity]
        return pipeline, layout, position.identity

    def _compile_asof_join(self, nid, node):
        """ASOF JOIN: LEFT-preserving nearest-match by the MATCH_CONDITION column
        within optional USING equi partitions (mirrors the legacy operator's bisect
        semantics). LEFT leg = probe/preserved, RIGHT leg = build; per probe row
        exactly one build match (or NULL build payload), the last in stored order of
        those tied (`_compile_asof_build`)."""
        asof_left = node.step.asof_left_column
        asof_right = node.step.asof_right_column
        asof_op = node.step.asof_op
        op_codes = {"GtEq": 0, "Gt": 1, "LtEq": 2, "Lt": 3}
        if asof_left is None or asof_right is None or asof_op not in op_codes:
            _unsupported("an ASOF join without a supported MATCH_CONDITION")
        left_cols = list(node.step.left_columns or [])
        right_cols = list(node.step.right_columns or [])
        if len(left_cols) != len(right_cols):
            _unsupported("an ASOF join with unaligned USING key lists")
        left_leg, right_leg = self.plan.legs(nid)
        legs = {"left": left_leg, "right": right_leg}

        # BOTH legs are compiled before anything is wired. The match-column coercion
        # below reads each side's ColumnType out of the compiler's identity->type map,
        # which is populated as a node compiles — computing it any earlier saw an
        # empty map and silently coerced nothing.
        bp, blayout, position = self._compile_asof_build(legs["right"])
        for identity in right_cols:
            if identity not in blayout:
                _unsupported("an ASOF build-side key the engine could not resolve here")
        if asof_right not in blayout:
            _unsupported("an ASOF match column the build stream does not carry")

        pp, playout = self.compile_node(legs["left"])
        for identity in left_cols:
            if identity not in playout:
                _unsupported("an ASOF probe-side key the engine could not resolve here")
        if asof_left not in playout:
            _unsupported("an ASOF match column the probe stream does not carry")

        # A cross-type MATCH_CONDITION orders the two sides through different
        # normalisations and silently emits matches that violate it — see
        # _asof_match_coercions. The CAST columns are appended AFTER each leg's real
        # columns, so `blayout`/`playout` (payload and output) stay untouched and only
        # the match-column index moves onto the coerced column.
        # The ON keys take the equi-join key rule (_key_pair_target), cast the same way.
        build_co, probe_co = self._asof_key_coercions(node, right_cols, left_cols)
        bkeyout, build_keys = self._coerce_join_keys(bp, blayout, right_cols, build_co)
        pkeyout, probe_keys = self._coerce_join_keys(pp, playout, left_cols, probe_co)
        build_key_idx = [bkeyout.index(identity) for identity in build_keys]
        probe_key_idx = [pkeyout.index(identity) for identity in probe_keys]
        coercions = self._asof_match_coercions(node)
        bmatchout, (asof_right,) = self._coerce_join_keys(
            bp, bkeyout, [asof_right], [coercions.get(asof_right)])
        pmatchout, (asof_left,) = self._coerce_join_keys(
            pp, pkeyout, [asof_left], [coercions.get(asof_left)])

        ref = self.nplan.new_join2_ref(self._key_id_wide(probe_keys, null_keys=False))
        self.nplan.set_current_identity(node.identity)  # own the asof build sink + probe
        self.nplan.set_current_display_name(node.kind)
        # `blayout` is the leg's REAL output and the stored position its ties are ordered
        # by, which stops here; `bmatchout` may carry a synthetic cast
        # column at the end. Payload and output use the former — letting the cast
        # column into the payload would emit a column the declared output layout does
        # not have, shifting every column after it — and only the match-column INDEX
        # uses the latter, because the sink reads that one off the INPUT morsel.
        payload = [identity for identity in blayout if identity != position]
        build_types, build_logical, build_element = self._payload_types(
            legs["right"], payload)
        # The match column's type AFTER coercion decides how the native bisect orders
        # keys (64-bit numeric / DECIMAL128 / string-family). It is passed explicitly
        # rather than read out of `build_types`, because a coerced match column is a
        # synthetic CAST appended past the payload and has no entry there.
        asof_type = self._layout_type(self.plan[legs["right"]], asof_right)
        if asof_type is None:
            _unsupported("an ASOF match column whose type the compiler cannot resolve")
        asof_est_rows = node.join_output_rows_estimate
        self.nplan.set_asof_build_sink(bp, build_key_idx,
                                       [blayout.index(identity) for identity in payload],
                                       bmatchout.index(asof_right), ref,
                                       build_types, build_logical, build_element,
                                       asof_type.value,
                                       _estimate_to_int64(
                                           asof_est_rows,
                                           "output-row estimate for the asof join"),
                                       -1 if position is None else bmatchout.index(position))
        self.nplan.set_current_identity(node.identity)  # probe op belongs to the join
        self.nplan.set_current_display_name(node.kind)
        self.nplan.add_asof_probe(pp, ref, probe_key_idx, list(range(len(playout))),
                                  pmatchout.index(asof_left), op_codes[asof_op])
        # AsofProbeOperator emits build payload columns first, then probe payload —
        # the SYNTHETIC cast columns are excluded from both, so `SELECT *` is
        # unchanged by the coercion.
        return pp, payload + list(playout)

    def _compile_band_join(self, nid, node):
        """BAND JOIN: an INNER equi-join that additionally emits only the build rows
        whose band column falls between two per-probe-row bounds.

        LEFT leg = build (matching `_compile_join`'s INNER rule, so the side
        JoinAlgorithmStrategy chose to build is the side that gets sorted); RIGHT leg =
        probe. Per probe row the output is a contiguous RUN of build rows, which is
        what separates this from ASOF's exactly-one.

        The build sink is `set_asof_build_sink` unchanged — capturing and sorting a
        per-equi-group order key is the same job for both — so everything specific to
        the band is on the probe.
        """
        band_column = node.step.band_column
        band_lower = node.step.band_lower
        band_upper = node.step.band_upper
        if band_column is None or (band_lower is None and band_upper is None):
            _unsupported("a band join without a band column and at least one bound")
        # No equi keys = one group holding the whole build side (an unkeyed band).
        left_cols = list(node.step.left_columns or [])
        right_cols = list(node.step.right_columns or [])
        if len(left_cols) != len(right_cols):
            _unsupported("a band join without aligned equi-key lists")

        left_leg, right_leg = self.plan.legs(nid)
        legs = {"left": left_leg, "right": right_leg}

        bp, blayout = self.compile_node(legs["left"])
        for identity in left_cols:
            if identity not in blayout:
                _unsupported("a band build-side key the engine could not resolve here")
        if band_column not in blayout:
            _unsupported("a band column the build stream does not carry")

        pp, playout = self.compile_node(legs["right"])
        for identity in right_cols:
            if identity not in playout:
                _unsupported("a band probe-side key the engine could not resolve here")

        # The equality keys take the INNER join's coercions. The CAST columns grow only
        # the key layouts; `blayout`/`playout` stay the payload and the output.
        build_co, probe_co = self._join_key_coercions(node, left_cols, right_cols)
        bkeyout, build_keys = self._coerce_join_keys(bp, blayout, left_cols, build_co)
        pkeyout, probe_keys = self._coerce_join_keys(pp, playout, right_cols, probe_co)
        build_key_idx = [bkeyout.index(identity) for identity in build_keys]
        probe_key_idx = [pkeyout.index(identity) for identity in probe_keys]

        # The two bounds become real probe columns. A bare identifier bound is
        # already one; anything else is appended by `_add_computed` AFTER the leg's
        # real columns, so `playout` — the payload and the declared output — is
        # untouched and only the bound INDICES address the grown layout. Letting a
        # synthetic column into the payload would emit a column the output layout
        # does not have and shift every column after it. Same rule, and same reason,
        # as the coercion casts in `_compile_asof_join`.
        bound_layout = list(pkeyout)
        bound_idx = []
        for bound in (band_lower, band_upper):
            if bound is None:
                bound_idx.append(-1)   # one-sided band: this end is unbounded
                continue
            schema_column = bound.schema_column
            if schema_column is None:
                _unsupported("a band bound the compiler cannot identify")
            identity = schema_column.identity
            if identity not in bound_layout:
                bound_layout = self._add_computed(pp, [bound], bound_layout)
            if identity not in bound_layout:
                _unsupported("a band bound the projection layer declined")
            bound_idx.append(bound_layout.index(identity))

        band_type = self._layout_type(self.plan[legs["left"]], band_column)
        if band_type is None:
            _unsupported("a band column whose type the compiler cannot resolve")

        ref = self.nplan.new_join2_ref(self._key_id_wide(build_keys, null_keys=False))
        self.nplan.set_current_identity(node.identity)  # own the build sink + probe
        self.nplan.set_current_display_name(node.kind)
        build_types, build_logical, build_element = self._payload_types(
            legs["left"], blayout)
        self.nplan.set_asof_build_sink(bp, build_key_idx, list(range(len(blayout))),
                                       blayout.index(band_column), ref,
                                       build_types, build_logical, build_element,
                                       band_type.value,
                                       _estimate_to_int64(
                                           node.join_output_rows_estimate,
                                           "output-row estimate for the band join"))
        self.nplan.set_current_identity(node.identity)  # probe op belongs to the join
        self.nplan.set_current_display_name(node.kind)
        self.nplan.add_band_probe(pp, ref, probe_key_idx, list(range(len(playout))),
                                  bound_idx[0], bound_idx[1],
                                  bool(node.step.band_lower_closed),
                                  bool(node.step.band_upper_closed))
        self._wire_band_runtime_bounds(bp, pp, band_type, band_lower, band_upper)
        # Build payload first, then probe payload — the same emit order every
        # Join2ProbeOperator uses. The synthetic bound columns are in neither.
        return pp, list(blayout) + list(playout)

    def _compile_postgres_scan(self, scan):
        """A PostgreSQL-bound relation: build the scan statement from what the
        planner decided (projection, pushed predicates, pushed LIMIT, top-N spec,
        absorbed aggregate or DISTINCT), pin it in
        a PostgresScanPlan and give the pipeline a NativePostgresScanSource. The
        Source streams the server's binary rows into morsels on a worker thread;
        nothing here runs during execution."""
        from opteryx.connectors.postgres_connector import POSTGRES_SCAN_BATCH_ROWS
        from opteryx.connectors.postgres_connector import build_scan_statement
        from opteryx.operators._operators import PostgresScanPlan

        table = scan.connector
        columns = list(scan.columns or [])
        pushed_groups = list(scan.pushed_groups or [])
        pushed_aggregates = scan.pushed_aggregates
        topn_limit = scan.topn_limit if scan.topn_order_by else None
        statement = build_scan_statement(
            table,
            columns,
            scan.predicates,
            scan.limit,
            order_by=scan.topn_order_by,
            topn_limit=topn_limit,
            groups=pushed_groups if pushed_aggregates is not None else None,
            aggregates=None if pushed_aggregates is None else list(pushed_aggregates),
            distinct=bool(scan.pushed_distinct),
        )
        # The statement describes what it returns (`emit`): a relation column
        # under its own OID, or an aggregate under the OID its spelling casts to.
        # The plan is built from that, never from re-deriving OIDs by column name
        # here — `count(*)` has no column to look up.
        identities = [column.identity for column in statement.emit]
        # A top-N's LIMIT is also a row cap on the stream, same as a pushed LIMIT.
        row_limit = scan.limit if scan.limit is not None else topn_limit
        plan = PostgresScanPlan(
            table.connection_config,
            statement.sql,
            statement.params,
            identities,
            [column.oid for column in statement.emit],
            [column.physical for column in statement.emit],
            [column.precision for column in statement.emit],
            [column.scale for column in statement.emit],
            POSTGRES_SCAN_BATCH_ROWS,
            row_limit,
            statement.zero_columns,
            # Which record the OIDs above came from, so a wire mismatch names
            # the thing that is actually wrong - see the check in
            # native_postgres_scan_source.hpp.
            table.schema_from_catalog,
        )
        plan.scan_identity = scan.identity
        scan.scan_plan = plan
        self.scan_sources[scan.identity] = "NativePostgresScanSource"
        # The scan_facts shape is the parquet/skene one so the post-run fold
        # reads it uniformly; a server stream has no files or row groups.
        #
        # `remote_sql` is the statement this scan actually sends to the server,
        # with its `$n` parameters alongside. It is a plan-time fact of the scan
        # — the one piece of this node's work that happens somewhere we cannot
        # otherwise see — so it belongs on the node's telemetry row, the same
        # channel the parquet scan uses to report what it read. Parameters are
        # carried separately rather than interpolated: the statement stays the
        # literal text sent on the wire, and a reader who wants to replay it has
        # the bindings without the connector having to re-quote anything.
        self.scan_facts[scan.identity] = {
            "files_read": 0,
            "row_groups_read": 0,
            "row_groups_pruned": 0,
            "parquet_rows_before_filter": 0,
            "columns_read": len(statement.emit),
            "remote_sql": statement.sql,
            "remote_sql_parameters": list(statement.params),
        }
        p = self.nplan.new_pipeline()
        self.nplan.set_native_postgres_scan_source(p, plan)
        self._remember_types(scan.columns)
        if pushed_aggregates is not None:
            # The stream carries the aggregate outputs under the AGGREGATOR
            # nodes' own identities and bound types; register them the way a
            # local aggregate's outputs would be.
            self._remember_types(pushed_groups)
            self._remember_types(pushed_aggregates)
        return p, identities

    def _compile_jsonl_scan(self, scan):
        """READ_JSONL / JSONL dataset scans: a JsonlScanPlan and a NativeJsonlScanSource.

        The Source decodes newline-aligned chunks on its own decode pool while
        execution consumes them (architect rulings 2026-10-01: own pool, chunk order
        not guaranteed, errors fail fast mid-execution). Everything it needs is fixed
        here, once: the files, the physical columns to decode (each once — one can
        feed several identities), the bind-time schema pinned onto every chunk, the
        pushed predicates and the READ_JSONL options, built into rugo's ParseContext
        by the same code read_jsonl uses, and where each file is read from — local
        paths are mapped, http(s) URLs and public gs:// / s3:// objects are fetched
        with no credentials (JsonlReadNode.native_scan_locations)."""
        from opteryx import config
        from opteryx.connectors.jsonl_io import DEFAULT_CHUNK_SIZE
        from opteryx.operators._operators import JsonlScanPlan
        from rugo.rugo_native import jsonl_is_nested_column
        from rugo.rugo_native import prepare_jsonl_context

        expected = scan.columns or []
        physical = list(scan.jsonl_physical_columns)
        zero_columns = not physical
        # One decoded column per distinct physical name, in first-seen order; every
        # expected column emits the decoded column its physical name reads.
        decode_names = list(dict.fromkeys(physical))
        decode_index = {name: i for i, name in enumerate(decode_names)}
        identities = [col.schema_column.identity for col in expected]
        context = prepare_jsonl_context(
            columns=physical,
            predicates=scan.jsonl_predicates,
            # A zero-column scan pins nothing: no column of the file reaches the result.
            explicit_schema=None if zero_columns else scan.pinned_schema(),
            fail_on_error=scan.jsonl_fail_on_error,
            infer_sample_size=scan.jsonl_infer_sample_size,
            intern_nested_text=not config.features.disable_jsonl_nested_dict,
            whole_record=scan.jsonl_whole_record,
        )
        urls, auth = scan.native_scan_locations()
        plan = JsonlScanPlan(
            context,
            list(scan.jsonl_files),
            urls,
            auth,
            decode_names,
            [jsonl_is_nested_column(name) for name in decode_names],
            identities,
            [decode_index[name] for name in physical],
            zero_columns,
            DEFAULT_CHUNK_SIZE,
            # The Source's own decode pool: every core (architect, 2026-10-05,
            # replacing the 2026-10-01 "every core but two") — decode is the scan's
            # critical path and the engine's workers sit idle waiting on it. Not the
            # parquet IO derivation's 80%-of-host branch.
            max(1, cpu_count() or 1),
        )
        plan.scan_identity = scan.identity
        self.scan_sources[scan.identity] = "NativeJsonlScanSource"
        # The scan_facts shape is the parquet/skene one so the post-run fold reads
        # it uniformly; a JSONL scan has files but no row groups.
        self.scan_facts[scan.identity] = {
            "files_read": len(scan.jsonl_files),
            "row_groups_read": 0,
            "row_groups_pruned": 0,
            "parquet_rows_before_filter": 0,
            "columns_read": len(decode_names),
        }
        p = self.nplan.new_pipeline()
        self.nplan.set_native_jsonl_scan_source(p, plan)
        self._remember_types(scan.columns)
        return p, identities

    def _orc_topn_spec(self, p, filter_nid):
        """The top-N an ORC scan's prefilter can take on (docs/ORC_TOPN_LATE_MATERIALISATION_DESIGN.md),
        or None: the Filter at `filter_nid`, directly over the scan in pipeline `p`, has ONE
        consumer, a HeapSort (an ORDER BY fused with a positive LIMIT and no OFFSET; through at
        most a Projection that only selects columns) whose every
        key is a plain column the scan emits. Returns (limit, [(emit index, ascending,
        nulls_first)], key identities). The HeapSort stays in the plan and makes the final
        cut; the scan only drops rows strictly worse than its n-th best."""
        out_edges = list(self.plan.outgoing_edges(filter_nid))
        if len(out_edges) != 1:
            return None
        consumer = self.plan[out_edges[0][1]]
        # A Projection that only selects columns (an explicit SELECT list) keeps rows one
        # for one and computes nothing that could fail on a row the cut drops: it may sit
        # between the Filter and the HeapSort. Anything it computes declines.
        if consumer is not None and consumer.kind == "ProjectionNode":
            step = consumer.step
            selected = (list(step.hoisted_columns or []) + list(step.columns or [])
                        + list(step.passthrough_columns or []))
            if any(col.node_type != NodeType.IDENTIFIER for col in selected):
                return None
            out_edges = list(self.plan.outgoing_edges(out_edges[0][1]))
            if len(out_edges) != 1:
                return None
            consumer = self.plan[out_edges[0][1]]
        if consumer is None or consumer.kind != "HeapSortNode":
            return None
        limit = consumer.step.limit
        order_by = consumer.step.order_by or []
        if limit is None or int(limit) <= 0 or not order_by:
            return None
        identities = self._two_pass_scan_columns[p][0]
        keys, key_identities = [], []
        for expression, ascending, nulls_first in order_by:
            if expression.node_type != NodeType.IDENTIFIER or expression.schema_column is None:
                return None
            identity = expression.schema_column.identity
            if identity not in identities:
                return None
            keys.append((identities.index(identity), bool(ascending), bool(nulls_first)))
            key_identities.append(identity)
        return int(limit), keys, key_identities

    def _arm_two_pass_prefilter(self, p, predicate, bc, topn=None) -> bool:
        """Avro / ORC scan prefilter (docs/AVRO_READER_DESIGN.md §26,
        docs/ORC_READER_DESIGN.md §6.6): the WHERE directly over the scan in pipeline `p`
        runs inside the scan, which decodes the predicate's columns for every row and
        the others only for the survivors (the Avro scan may choose single-pass per
        batch). The Filter is then not compiled. Decided here, once, at plan time;
        nothing is decided at run time. False (nothing armed) when the predicate reads a
        column the scan does not decode."""
        from opteryx.expression import get_all_nodes_of_type

        identities, physical, row_column = self._two_pass_scan_columns[p]
        read = {
            ident.schema_column.identity
            for ident in get_all_nodes_of_type(predicate, select_nodes=(NodeType.IDENTIFIER,))
        }
        if not read or not read <= set(identities):
            return False
        # Top-N: its ORDER BY keys are decoded in pass 1 too, for the cut.
        if topn is not None:
            read = read | set(topn[2])
        pass1_names = {physical[k] for k, identity in enumerate(identities) if identity in read}
        decode_names = list(dict.fromkeys(physical))
        # The pass-1 morsel the scan builds: every emitted pass-1 column, emit order,
        # then the row number (the Source's kPrefilterRowColumn).
        pass1_layout = [
            identity for k, identity in enumerate(identities) if physical[k] in pass1_names
        ] + [row_column]
        self.nplan.set_native_two_pass_scan_prefilter(
            p, bc, pass1_layout, list(identities) + [row_column],
            [name in pass1_names for name in decode_names],
        )
        if p in self._orc_scan_plans:
            self._arm_orc_prune_terms(p, predicate, decode_names)
            if topn is not None:
                self._orc_scan_plans[p][0].set_topn(topn[0], topn[1])
        return True

    def _arm_orc_prune_terms(self, p, predicate, decode_names) -> None:
        """The WHERE's conjuncts an ORC scan can test against its stripe and row group
        statistics (docs/ORC_READER_DESIGN.md §6.7): `column op literal`, BETWEEN and IN over
        an integer or DATE column, found by the parquet pruning's own extractor. Anything
        else is not pruned by; the prefilter still runs the whole predicate, so a term only
        ever skips rows the predicate would have dropped."""
        import datetime

        from opteryx.connectors.parquet_io.predicates import extract_predicate_stats

        plan, scan = self._orc_scan_plans[p]
        physical = list(scan.orc_physical_columns)
        by_name: dict = {}
        for k, col in enumerate(scan.columns or []):
            by_name.setdefault(col.schema_column.name, set()).add(physical[k])
        dtypes = {reader[0]: reader[2] for reader in scan.orc_reader_columns}
        ints = {DrakenType.INT8.value, DrakenType.INT16.value, DrakenType.INT32.value, DrakenType.INT64.value}
        date = DrakenType.DATE32.value
        epoch = datetime.date(1970, 1, 1)
        ops = {"Eq": 0, "NotEq": 1, "Gt": 2, "GtEq": 3, "Lt": 4, "LtEq": 5, "InList": 6}

        def stored(value, dtype):
            # The column's stored integer for a literal, or None when it has none.
            if dtype in ints:
                if type(value) is int and -(2**63) <= value < 2**63:
                    return value
                return None
            if dtype == date:
                if type(value) is datetime.datetime and value.tzinfo is None and value.time() == datetime.time.min:
                    return (value.date() - epoch).days
                if type(value) is datetime.date:
                    return (value - epoch).days
            return None

        conjuncts, stack = [], [predicate]
        while stack:
            node = stack.pop()
            if node.node_type == NodeType.AND:
                stack.extend((node.left, node.right))
            elif node.node_type == NodeType.DNF:   # despite the name, the engine's n-ary AND
                stack.extend(node.parameters)
            elif node.node_type in (NodeType.COMPARISON_OPERATOR, NodeType.BETWEEN):
                # The extractor reads these; any other conjunct is simply not pruned by.
                conjuncts.append(node)
        terms = []
        for name, op, value in extract_predicate_stats(conjuncts):
            targets = by_name.get(name, set())
            if len(targets) != 1 or op not in ops:
                continue
            target = next(iter(targets))
            dtype = dtypes.get(target)
            values = list(value) if op == "InList" else [value]
            converted = [stored(v, dtype) for v in values]
            if not converted or any(v is None for v in converted):
                continue
            terms.append((decode_names.index(target), ops[op], converted))
        if terms:
            plan.set_prune_terms(terms)

    @staticmethod
    def _set_absent_values(plan, scan, files, physical, decode_names):
        """Give an Avro or ORC `plan` the values of the columns its files may leave out.
        `physical` names the decoded column behind each scan column. Which files do leave
        one out is known only when they are opened, so the values of every file are given."""
        columns = {name: column.schema_column for name, column in zip(physical, scan.columns or [])}
        values, value_of = _absent_values(
            scan.connector, files,
            [(columns[name].name, columns[name].column_type) for name in decode_names])
        if values.num_columns:
            plan.set_absent_values(values, value_of)

    def _compile_avro_scan(self, scan):
        """READ_AVRO: an AvroScanPlan and a NativeAvroScanSource.

        The Source's own decode pool claims batches (runs of whole Avro blocks) across
        every file and decodes them through rugo's C++ Avro reader while execution
        consumes them. Fixed here, once: the files and
        where each is read from (AvroReadNode.native_scan_locations — the READ_JSONL
        rules), the reader schema every file is read as (the first file's writer
        schema, so evolved files resolve onto the bound relation), and the top-level
        fields to decode — each once, though one can feed several identities. A
        zero-column projection (COUNT(*)) decodes nothing: the row counts come from the
        block headers."""
        from opteryx.operators._operators import AvroScanPlan

        urls, auth = scan.native_scan_locations()
        expected = scan.columns or []
        physical = list(scan.avro_physical_columns)
        zero_columns = not physical
        decode_names = list(dict.fromkeys(physical))
        decode_index = {name: i for i, name in enumerate(decode_names)}
        identities = [col.schema_column.identity for col in expected]
        plan = AvroScanPlan(
            list(scan.avro_files),
            urls,
            scan.avro_reader_schema,
            decode_names,
            identities,
            [decode_index[name] for name in physical],
            zero_columns,
            # The Source's own decode pool, as the JSONL Source's: every core. The unit
            # of work is a batch of whole blocks, so even one file uses the whole pool.
            max(1, cpu_count() or 1),
            # A catalog table's files are matched to the table's columns by field id.
            scan.avro_require_field_ids,
            auth,
        )
        self._set_absent_values(plan, scan, scan.avro_files, physical, decode_names)
        plan.scan_identity = scan.identity
        self.scan_sources[scan.identity] = "NativeAvroScanSource"
        self.scan_facts[scan.identity] = {
            "files_read": len(scan.avro_files),
            "row_groups_read": 0,
            "row_groups_pruned": 0,
            "parquet_rows_before_filter": 0,
            "columns_read": len(decode_names),
        }
        p = self.nplan.new_pipeline()
        self.nplan.set_native_avro_scan_source(p, plan)
        self._two_pass_scan_columns[p] = (identities, physical, b"$avro_record")
        self._remember_types(scan.columns)
        return p, identities

    def _compile_orc_scan(self, scan):
        """An ORC scan: an OrcScanPlan and a NativeOrcScanSource.

        The Source's own decode pool claims stripes across every file and decodes them
        through rugo's C++ ORC reader while execution consumes them. Fixed here, once:
        the files and where each is read from (local, or a gs:// / s3:// URL with the
        credential the platform filesystem declares - AvroReadNode's twin
        `native_scan_locations`), the reader columns every file is read as,
        and the columns to decode - each once, though one can feed several identities. A
        zero-column projection (COUNT(*)) decodes nothing: the row counts come from the
        stripe footers."""
        from opteryx.operators._operators import OrcScanPlan

        urls, auth = scan.native_scan_locations()
        expected = scan.columns or []
        physical = list(scan.orc_physical_columns)
        zero_columns = not physical
        decode_names = list(dict.fromkeys(physical))
        decode_index = {name: i for i, name in enumerate(decode_names)}
        identities = [col.schema_column.identity for col in expected]
        plan = OrcScanPlan(
            list(scan.orc_files),
            urls,
            auth,
            list(scan.orc_reader_columns),
            decode_names,
            identities,
            [decode_index[name] for name in physical],
            zero_columns,
            scan.orc_match_by_id,
            max(1, cpu_count() or 1),
        )
        self._set_absent_values(plan, scan, scan.orc_files, physical, decode_names)
        plan.scan_identity = scan.identity
        self.scan_sources[scan.identity] = "NativeOrcScanSource"
        self.scan_facts[scan.identity] = {
            "files_read": len(scan.orc_files),
            "row_groups_read": 0,
            "row_groups_pruned": 0,
            "parquet_rows_before_filter": 0,
            "columns_read": len(decode_names),
        }
        p = self.nplan.new_pipeline()
        self.nplan.set_native_orc_scan_source(p, plan)
        self._two_pass_scan_columns[p] = (identities, physical, b"$orc_row")
        self._orc_scan_plans[p] = (plan, scan)
        self._remember_types(scan.columns)
        return p, identities

    def _compile_vortex_scan(self, scan, nid):
        """A Vortex scan: a VortexScanPlan and a NativeVortexScanSource
        (docs/VORTEX_FORMAT_PROPOSAL.md §9.8, the Parquet pattern).

        Building the plan maps every file and parses its tail, checking each projected column
        is present with the first file's type. Execution's workers claim row-range units and
        decode them inline. The optimizer's pushed predicate is applied as Parquet's is: the
        Source emits the read set (projected columns, then the predicate's other columns), a
        relocated native ExprFilter runs the predicate over it, and a Select narrows back to
        the projection. A predicate that does not lower to a c-native program refuses the
        scan, as it does for Parquet - it is never dropped. A zero-column scan (COUNT(*) with
        no predicate) emits each unit's row count and decodes nothing."""
        from opteryx.expression import get_all_nodes_of_type
        from opteryx.operators._operators import bytecode_is_all_c_native

        if scan.limit is not None:
            raise InvalidInternalStateError("A LIMIT reached a Vortex scan, which does not accept one.")
        lat = self._vortex_latmat_scan_plan(scan, nid)
        if lat is not None:
            from opteryx.expression.evaluator.evaluation import get_pass1_eval_fn_ptr

            plan, resolver = lat
            self.scan_sources[scan.identity] = "NativeVortexLatmatScanSource"
            self.scan_facts[scan.identity] = {
                "files_read": len(scan.vortex_files),
                # pass 1's units and the rows the zone bounds left it; pass 2 re-reads only
                # the zones holding a top-n candidate
                "row_groups_read": plan.pass1.unit_count,
                "row_groups_pruned": 0,
                "parquet_rows_before_filter": plan.pass1.total_rows - plan.pass1.rows_pruned,
                "columns_read": plan.pass2.column_count,
            }
            p = self.nplan.new_pipeline()
            self.nplan.set_vortex_latmat_scan_source(
                p, plan, get_pass1_eval_fn_ptr(), resolver.ctx_ptr(), resolver)
            self.vortex_latmat_scan_pipelines[p] = scan.identity
            self._remember_types(scan.columns)
            return p, [col.schema_column.identity for col in scan.columns]
        predicates = list(scan.predicates or [])
        filter_bc = None
        if predicates:
            filter_bc = self._lower_scan_predicate(predicates)
            if not bytecode_is_all_c_native(filter_bc):
                raise NativeScanRefusedError(str(scan.relation), "unlowerable_predicate")

        # Read set: the projection, then any column only the predicate reads, by identity.
        read_scs = [col.schema_column for col in scan.columns]
        seen = {sc.identity for sc in read_scs}
        for pred in predicates:
            for ident in get_all_nodes_of_type(pred, select_nodes=(NodeType.IDENTIFIER,)):
                sc = ident.schema_column
                if sc is not None and sc.identity not in seen:
                    seen.add(sc.identity)
                    read_scs.append(sc)
        read_layout = [sc.identity for sc in read_scs]
        plan = self._vortex_scan_plan_for(scan, read_scs, 65536, predicates)
        plan.scan_identity = scan.identity
        self.scan_sources[scan.identity] = "NativeVortexScanSource"
        self.scan_facts[scan.identity] = {
            "files_read": len(scan.vortex_files),
            "row_groups_read": plan.unit_count,
            "row_groups_pruned": 0,
            # the rows the zone bounds left to read
            "parquet_rows_before_filter": plan.total_rows - plan.rows_pruned,
            "columns_read": plan.column_count,
        }
        p = self.nplan.new_pipeline()
        self.nplan.set_native_vortex_scan_source(p, plan)
        decode_names = list(dict.fromkeys(sc.name for sc in read_scs))
        self.vortex_scan_pipelines[p] = (
            {sc.identity: decode_names.index(sc.name) for sc in read_scs}, scan.identity)
        self._remember_types(scan.columns)
        for sc in read_scs:
            if sc.column_type is not None:
                self._types[sc.identity] = sc.column_type.physical
                self._cts[sc.identity] = sc.column_type
        emit_ids = [col.schema_column.identity for col in scan.columns]
        if filter_bc is not None:
            self.nplan.add_expr_filter(p, filter_bc, read_layout)
        if read_layout != emit_ids:
            self.nplan.add_select(p, [read_layout.index(identity) for identity in emit_ids], emit_ids)
        return p, emit_ids

    def _vortex_scan_plan_for(self, scan, scs, unit_rows, prune_predicates):
        """A VortexScanPlan decoding the columns `scs` (each file column once, though several
        identities may read it) and emitting them under their identities, with the zone prune
        terms of `prune_predicates`; no columns is a zero-column (COUNT(*)) scan."""
        from opteryx import config
        from opteryx.operators._operators import VortexScanPlan

        urls, auth = scan.native_scan_locations()
        # the range coalescer's bounds are Parquet's (one coalescer, rugo/src/_range_coalesce.hpp)
        coalesce = (
            float(config.PARQUET_IO_COALESCE_WASTE_RATIO),
            int(config.PARQUET_IO_COALESCE_MAX_BYTES),
            int(config.PARQUET_IO_COALESCE_GAP_BYTES),
        )
        # An untyped column is one the decoder does not decode (vortex_io.header_schema binds it
        # so a query not reading it runs). This query reads it: refuse with rugo's reason, read
        # from the first file's tail by a plan over that column alone.
        for sc in scs:
            if sc.column_type is None:
                probe = VortexScanPlan(
                    list(scan.vortex_files[:1]), urls[:1], list(scan.vortex_file_sizes[:1]),
                    list(scan.vortex_file_versions[:1]), auth,
                    coalesce, [sc.name], [sc.identity], [0], [0], [0], False, unit_rows, [])
                refusal = probe.column_refusal(0)
                if not refusal:
                    raise InvalidInternalStateError(
                        f"Vortex column '{sc.name}' is untyped but rugo decodes it.")
                raise NotSupportedError(
                    f"Cannot read column '{sc.name}' of the Vortex file "
                    f"{md_code(scan.vortex_files[0])}: {refusal}."
                )
        _kinds, string_types, _decimals, logical_coerce, _widen, bad_type = self._classify_scan_columns(scs)
        if bad_type is not None:
            raise NativeScanRefusedError(str(scan.relation), f"non_admissible_kind:{bad_type}")
        decode_names = list(dict.fromkeys(sc.name for sc in scs))
        decode_index = {name: i for i, name in enumerate(decode_names)}
        first = {}
        for i, sc in enumerate(scs):
            first.setdefault(sc.name, i)
        return VortexScanPlan(
            list(scan.vortex_files),
            urls,
            list(scan.vortex_file_sizes),
            list(scan.vortex_file_versions),
            auth,
            coalesce,
            decode_names,
            [sc.identity for sc in scs],
            [decode_index[sc.name] for sc in scs],
            [string_types[first[name]] for name in decode_names],
            [logical_coerce[first[name]] for name in decode_names],
            not scs,
            unit_rows,
            self._vortex_prune_terms(prune_predicates, scs, decode_index),
        )

    def _vortex_latmat_scan_plan(self, scan, nid):
        """A VortexLatmatScanPlan and the Pass1PredResolver its predicate runs through, or None
        when this scan is not `SELECT <wide> FROM t WHERE <pred> ORDER BY <col> LIMIT n`
        (ClickBench Q23; docs/VORTEX_FORMAT_PROPOSAL.md §9.14). Pass 1 decodes the predicate's
        columns and the sort key and keeps the top-n survivors; pass 2 decodes the projection
        for the zones holding them (native_vortex_latmat_scan_source.hpp).

        The predicate is the pushed conjuncts plus any residual Filter above (the residual
        Filter stays and re-runs over the survivors). Pass 1 is the only thing applying a
        pushed conjunct, so a predicate it cannot evaluate declines to the one-pass Source,
        which applies it. The gates are skene's, for skene's reasons (`_skene_latmat_scan_plan`):
        at least `_VORTEX_LATMAT_MIN_DEFERRED` projected columns left for pass 2, and an
        estimated selectivity at most `_VORTEX_LATMAT_MAX_SELECTIVITY`."""
        from opteryx.expression import get_all_nodes_of_type
        from opteryx.expression.evaluator.evaluation import Pass1PredResolver
        from opteryx.operators._operators import VortexLatmatScanPlan
        from opteryx.operators._operators import bytecode_is_all_c_native
        from opteryx.planner.optimizer.strategies.split_conjunctive_predicates import _inner_split

        out_scs = [col.schema_column for col in (scan.columns or [])]
        manifest = scan.manifest
        if not out_scs or manifest is None:
            return None
        pushed = list(scan.predicates or [])
        shape = self._latmat_consumers(nid, bool(pushed))
        if shape is None:
            return None
        filter_nodes, heapsort = shape
        limit = heapsort.step.limit
        order_by = heapsort.step.order_by or []
        if limit is None or int(limit) <= 0 or len(order_by) != 1:
            return None
        sort_expression, ascending, nulls_first = order_by[0]
        if sort_expression.node_type != NodeType.IDENTIFIER or sort_expression.schema_column is None:
            return None
        by_identity = {sc.identity: sc for sc in out_scs}
        sort_sc = by_identity.get(sort_expression.schema_column.identity)
        if sort_sc is None:
            return None

        predicates = pushed + [node.step.condition for node in filter_nodes]
        # A pushed predicate may read columns nobody projects; a residual one reads projected ones.
        for pred in predicates:
            for reference in get_all_nodes_of_type(pred, (NodeType.IDENTIFIER, NodeType.EVALUATED)):
                sc = reference.schema_column
                if sc is None:
                    return None
                by_identity.setdefault(sc.identity, sc)
        filter_bc = self._lower_scan_predicate(predicates)
        if not bytecode_is_all_c_native(filter_bc):
            return None
        resolver = Pass1PredResolver(
            filter_bc,
            {identity: sc.name for identity, sc in by_identity.items()},
            {identity: sc.column_type.physical.value for identity, sc in by_identity.items()},
        )
        p1_names = list(resolver.col_names)
        if not p1_names:
            return None
        by_name = {sc.name: sc for sc in by_identity.values()}
        if sort_sc.name not in p1_names:
            p1_names.append(sort_sc.name)
        p1_scs = [sort_sc if name == sort_sc.name else by_name[name] for name in p1_names]

        if len({sc.name for sc in out_scs} - set(p1_names)) < _VORTEX_LATMAT_MIN_DEFERRED:
            return None
        selectivity = 1.0
        for pred in predicates:
            for conjunct in _inner_split(pred):
                selectivity *= manifest.estimate_selectivity(conjunct)
        if selectivity > _VORTEX_LATMAT_MAX_SELECTIVITY:
            return None

        pass1 = self._vortex_scan_plan_for(scan, p1_scs, 65536, predicates)
        pass2 = self._vortex_scan_plan_for(scan, out_scs, 65536, [])
        plan = VortexLatmatScanPlan(
            pass1, pass2, [p1_names.index(name) for name in resolver.col_names],
            p1_names.index(sort_sc.name), bool(ascending), bool(nulls_first), int(limit))
        plan.scan_identity = scan.identity
        return plan, resolver

    def _vortex_prune_terms(self, predicates, read_scs, decode_index) -> list:
        """The pushed conjuncts a Vortex scan tests against its columns' zone bounds
        (docs/VORTEX_FORMAT_PROPOSAL.md §9.11): `column op literal`, BETWEEN and IN over an
        integer, DATE or TIMESTAMP column, found by the parquet pruning's own extractor, as
        (decode index, rugo::vortex::PruneOp code, [stored int64]). Anything else is not pruned
        by; the relocated filter still runs the whole predicate, so a term only drops zones
        whose rows it would have dropped."""
        import datetime

        from opteryx.connectors.parquet_io.predicates import extract_predicate_stats

        physical = {sc.name: sc.column_type.physical.value for sc in read_scs if sc.column_type is not None}
        # A timestamp's ticks per microsecond, as a fraction (num, den), by its own unit.
        per_us = {3: (1000, 1), 2: (1, 1), 1: (1, 1000), 0: (1, 1_000_000)}   # by _wp11_unit's code
        ticks = {
            sc.name: per_us[_wp11_unit(sc)]
            for sc in read_scs
            if sc.column_type is not None and sc.column_type.physical == DrakenType.TIMESTAMP64
        }
        ints = {
            t.value
            for t in (DrakenType.INT8, DrakenType.INT16, DrakenType.INT32, DrakenType.INT64,
                      DrakenType.UINT8, DrakenType.UINT16, DrakenType.UINT32)
        }
        date, timestamp = DrakenType.DATE32.value, DrakenType.TIMESTAMP64.value
        epoch = datetime.datetime(1970, 1, 1)
        ops = {"Eq": 0, "NotEq": 1, "Gt": 2, "GtEq": 3, "Lt": 4, "LtEq": 5, "InList": 6}

        def stored(value, dtype, name):
            # The column's stored integer for a literal (a timestamp in its own unit), or None
            # when it has none exactly. A temporal literal the extractor gives as an integer is
            # already in the column's raw domain (its _temporal_domain_mismatch declines others).
            if dtype not in ints and dtype not in (date, timestamp):
                return None
            if type(value) is int:
                return value if -(2**63) <= value < 2**63 else None
            if dtype in ints:
                return None
            if type(value) is datetime.date:
                value = datetime.datetime.combine(value, datetime.time.min)
            if type(value) is not datetime.datetime or value.tzinfo is not None:
                return None
            if dtype == date:
                return (value - epoch).days if value.time() == datetime.time.min else None
            num, den = ticks[name]
            us = (value - epoch) // datetime.timedelta(microseconds=1)
            return us * num // den if us * num % den == 0 else None

        conjuncts, stack = [], list(predicates)
        while stack:
            node = stack.pop()
            if node.node_type == NodeType.AND:
                stack.extend((node.left, node.right))
            elif node.node_type == NodeType.DNF:   # despite the name, the engine's n-ary AND
                stack.extend(node.parameters)
            elif node.node_type in (NodeType.COMPARISON_OPERATOR, NodeType.BETWEEN):
                conjuncts.append(node)
        terms = []
        for name, op, value in extract_predicate_stats(conjuncts):
            if op not in ops or name not in decode_index:
                continue
            values = list(value) if op == "InList" else [value]
            converted = [stored(v, physical.get(name), name) for v in values]
            if converted and all(v is not None for v in converted):
                terms.append((decode_index[name], ops[op], converted))
        return terms

    def _compile_integer_series(self, node):
        """GENERATE_SERIES over integers: a plan constant held as (start, step, count) and
        streamed by the native RangeSource in 64k-row morsels - the series is never built.
        The planner's only jobs are the extent and proving every value fits INT64."""
        from opteryx.utils import series

        start, step, count = series.integer_series_extent(
            *series.integer_series_arguments(*[arg.value for arg in node.args])
        )
        last = start + (count - 1) * step if count else start
        if not (_INT64_MIN <= min(start, last) and max(start, last) <= _INT64_MAX):
            raise InvalidFunctionParameterError(
                "GENERATE_SERIES values must fit in a 64-bit integer; "
                f"this series runs from {start} to {last}."
            )
        identity = node.columns[0].schema_column.identity
        p = self.nplan.new_pipeline()
        self.nplan.set_range_source(p, start, step, count, identity)
        self._remember_types(node.columns)
        return p, [identity]

    def _compile_materialized_source(self, node):
        """Virtual datasets ($planets, VALUES, GENERATE_SERIES, READ_CSV/READ_JSONL):
        their content is a PLAN CONSTANT — materialize it once, here, at
        compile time into a native buffer. Execution reads the buffer natively; no
        Python runs. (Same legitimacy as bind-time literal materialization.)"""
        buf = self.nplan.new_buffer()
        expected = [col.schema_column.identity for col in (node.columns or [])]
        morsel_names = None
        for morsel in node.read_morsels():
            self.nplan.add_buffer_morsel(buf, morsel)
            if morsel_names is None:
                # Raw names — identities are bytes plan-wide; keep them comparable.
                morsel_names = list(morsel.column_names)
        # The materialized morsel's own column order IS the stream layout (it may
        # legitimately differ from the plan's projection list order); every plan
        # column must be present in it — anything extra is simply never selected.
        layout = morsel_names or expected or []
        missing = [identity for identity in expected if identity not in layout]
        if missing:
            _unsupported(f"a virtual dataset missing plan columns {missing}")
        if not layout and expected:
            # An empty layout while the plan still expects columns is a real defect —
            # the source produced nothing the plan can read from. (Unreachable via
            # `layout`'s own definition above, which falls back to `expected`; kept as
            # a guard so a future change to that fallback cannot pass silently.)
            _unsupported("a zero-column virtual dataset")
        # An empty layout with NOTHING expected is the legal zero-projection shape —
        # bare `COUNT(*)` over READ_CSV/READ_JSONL, whose scan nodes emit genuine
        # zero-column morsels carrying their row count in `zero_col_rows` (see
        # csv_read.pyx / jsonl_read.pyx). BufferSource hands those morsels through
        # verbatim and CxxMorsel::num_rows() reads `zero_col_rows` when there are no
        # columns, so the downstream UngroupedAggSink CountStar sees the right count —
        # the same contract `_compile_scan`'s parquet path already relies on when it
        # returns an empty layout for a zero-projection scan.
        #
        # The other materialized sources ($planets, VALUES, GENERATE_SERIES) never
        # reach here with an empty layout: they ignore the projection and materialize
        # every column, so a zero-projection query over them arrives with a NON-empty
        # layout and is reduced to zero columns by the downstream Select instead.
        p = self.nplan.new_pipeline()
        self.nplan.set_buffer_source(p, buf)
        self._remember_types(node.columns)
        return p, layout

    # ---- identity -> physical type tracking ------------------------------------

    # ---- runtime min/max join filter ------------------------------------------------
    #
    # docs/RUNTIME_MINMAX_FILTER_DESIGN.md. A join's build side runs to completion
    # before its probe side starts (Engine::run executes pipelines strictly in
    # creation order, and the compiler creates the build leg's pipelines first),
    # so the OBSERVED ordinal range of the build keys is known before the probe
    # scan enumerates a single row group. Handing that range to the scan's
    # row-group zone map skips row groups that provably hold no matching row —
    # data never read, not rows discarded after reading.
    #
    # EVERYTHING that makes this sound is decided HERE, in Python, in the one
    # place that knows the join mode and the column types. The native side turns
    # a filled bound into two ordinary zone terms and does integer comparisons;
    # it re-decides nothing. That is the same division `ordinal_zone_map_terms`
    # imposes on plan-time terms, and for the same reason: a second site deciding
    # comparability would be a second ordinal dialect.

    # Join modes whose probe rows are EMITTED ONLY WHEN THEY MATCH — the only
    # modes a probe-side bound may prune. This is an ALLOW-LIST on purpose.
    #
    #   0 INNER  — unmatched probe rows are dropped anyway.
    #   2 SEMI   — emits probe rows with >= 1 match.
    #
    # Every other mode is a WRONG ANSWER, not a slower one, and several of them
    # look identical in shape:
    #   1 LEFT OUTER / 5 FULL OUTER  — the probe is the PRESERVED side.
    #   4 ANTI / 3 ANTI_NULL_AWARE   — these emit exactly the probe rows that do
    #                                  NOT match, i.e. precisely what a bound
    #                                  would prune.
    #   6/7/9 not-distinct (INTERSECT/EXCEPT, window partition join) — NULL is a matchable VALUE, and
    #                                  skene's statistics are over NON-NULL values
    #                                  only, so a row group whose non-null values
    #                                  fall outside the bound can still hold NULL
    #                                  rows that legitimately match.
    #   existence flag modes         — every probe row is emitted with a verdict
    #                                  appended; they reuse mode 2/4 codes, so
    #                                  they are excluded by `existence_name`
    #                                  at the call site, NOT by this set.
    _RUNTIME_BOUND_MODES = (0, 2)

    # Top-N runtime boundary type allow-list (docs/TOPN_RUNTIME_BOUNDARY_DESIGN.md §6,
    # D6): the types whose footer statistic and decoded value land on the SAME draken
    # ordinal. Every refusal costs a read, never an answer.
    _TOPN_BOUNDARY_TYPES = frozenset({
        DrakenType.INT8, DrakenType.INT16, DrakenType.INT32, DrakenType.INT64,
        DrakenType.UINT8, DrakenType.UINT16, DrakenType.UINT32,
        DrakenType.DATE32, DrakenType.TIMESTAMP64,
    })

    def _topn_boundary_type_ok(self, schema_column):
        """True when a Top-N's leading key can be tested against parquet footer
        statistics in draken's ordinal space (§6 conditions 4 and 5).

        * The type is on `_TOPN_BOUNDARY_TYPES`. Refused, and why: FLOAT32/64
          (NaN is highest to the sort, invisible to parquet's min/max);
          TIME32 / TIME64 (not decoded as a temporal type from a scan — see
          `_wp11_logical_coerce`); DECIMAL / DECIMAL128 (scale; no ordinal kernel);
          strings (no parquet stat converter); BOOL (admissible, pointless).
        * TIMESTAMP64 is admitted (2026-10-12). The native scans — the only
          consumers a boundary arms on — never rescale a timestamp: LC_TIMESTAMP
          is a bit-REINTERPRET of the stored int64 that attaches the DECLARED unit
          (pool_reader.pyx's footer gate, native_parquet_scan_source.hpp
          build_column). So the decoded value IS the footer's int64 whatever the
          two units are, and draken ordinalizes TIMESTAMP64 with INT64's kernel
          (ops/hash.h) while stat_bytes_to_ordinal widens the int64 statistic the
          same way. Refusing it cost ClickBench Q23/Q24/Q26 ~5x once the corpus
          declared EventTime as TIMESTAMP instead of INT64.
        * UINT64 is refused too, because of width widening. A file may store the
          column narrower than declared and the Source widens it losslessly — which
          keeps the VALUE, and for every other integer type the ORDINAL, since both
          sides are a plain widen. UINT64 alone ordinalizes through a sign-bit bias
          (ordinalize_scalar_u64), while a narrower unsigned footer statistic is only
          widened (stat_bytes_to_ordinal), so the two would be in different spaces.
          Admitting it needs the consumer to know the declared type.
        * The decode does not otherwise change the value: `logical_coerce` must be 0,
          except DATE32's LC_DATE retag and TIMESTAMP64's LC_TIMESTAMP retag (any
          unit), which preserve it — a 32-bit DATE is retagged only, a 64-bit one is
          cast to 32 bits, and either way the day count the footer records is the
          day count decoded; a timestamp is retagged only. (`widen_types` is not
          tested: it is the DECLARED width for every integer column, not a flag that
          widening happens — see the UINT64 note for why widening is sound here.)
          `_classify_scan_columns` is the SAME classifier the scan's own plan used,
          so the two cannot disagree.
        """
        column_type = schema_column.column_type
        if column_type is None:
            return False
        physical = column_type.physical
        if physical not in self._TOPN_BOUNDARY_TYPES:
            return False
        (_kinds, _string_types, _decimals, logical_coerce, _widen_types,
         bad_type) = self._classify_scan_columns([schema_column])
        if bad_type is not None:
            return False
        coerce = logical_coerce[0]
        if physical == DrakenType.TIMESTAMP64:
            # The packing carries the declared unit above the kind (LC_* packing);
            # the retag is unit-blind to the value, so only the kind is tested.
            return (coerce & 0xF) == _LC_TIMEOFDAYSTAMP
        allowed_coerce = _LC_DATE if physical == DrakenType.DATE32 else 0
        return coerce in (0, allowed_coerce)

    def _lift_order_pin(self, p):
        """A Sort/HeapSort re-orders its whole input, so a dop-1 pin on ``p`` that only
        kept an upstream breaker's sorted emit order buys nothing: run ``p`` at the
        engine's dop (0 = no override). Ties may now arrive in a different order, which
        SQL leaves unspecified."""
        if p in self._order_pins:
            self._order_pins.discard(p)
            self.nplan.set_pipeline_dop(p, 0)

    def _arm_topn_boundary(self, p, child_nid, node, limit):
        """Arm the Top-N runtime boundary for the HeapSort `node` just compiled
        into pipeline `p`, or do nothing. Returns nothing; a HeapSort that cannot
        use it is compiled exactly as before.

        All necessary (docs/TOPN_RUNTIME_BOUNDARY_DESIGN.md §6):

        1. The HeapSort reads DIRECTLY from the scan: its child IS the node that
           sources pipeline `p`, and the optimizer stamped `topn_boundary_key` on
           it (TopNScanPushdownStrategy, which requires that adjacency). Every row
           the Top-N sees therefore came from this scan with its key unchanged.
        2. The pipeline's source is a native single-pass parquet scan, a two-pass
           latmat parquet scan, or a native one-pass or two-pass Vortex scan (its units'
           zone bounds are the statistics). Skene is not in v1 (D2).
        3. The leading key is a direct column of the scan's read set.
        4-5. Its type and decode pass `_topn_boundary_type_ok`.
        6. 1 <= LIMIT <= 2**32 - 1, the tracker's counting range.
        """
        if not self.topn_boundary_enabled:
            return
        if limit < 1 or limit > 0xFFFFFFFF:
            return
        latmat_identity = self.latmat_scan_pipelines.get(p)
        parquet_entry = self.parquet_scan_pipelines.get(p)
        vortex_entry = self.vortex_scan_pipelines.get(p)
        vortex_latmat_identity = self.vortex_latmat_scan_pipelines.get(p)
        if latmat_identity is not None:
            scan_identity = latmat_identity
        elif vortex_latmat_identity is not None:
            scan_identity = vortex_latmat_identity
        elif parquet_entry is not None:
            scan_identity = parquet_entry[1].scan_identity
        elif vortex_entry is not None:
            scan_identity = vortex_entry[1]
        else:
            return
        child = self.plan[child_nid]
        if child is None or child.identity != scan_identity:
            return
        # A Scan or a READ_PARQUET FunctionDataset carries the stamp (the only kinds
        # that source a parquet or Vortex pipeline); anything else sourcing it is a planner bug.
        if child.step.node_type not in (LogicalPlanStepType.Scan,
                                        LogicalPlanStepType.FunctionDataset):
            raise InvalidInternalStateError(
                "Top-N runtime boundary: a parquet pipeline sourced by neither a Scan "
                "nor a FunctionDataset"
            )
        key = child.step.topn_boundary_key
        if key is None:
            return
        schema_column, ascending, nulls_first = key
        # The stamp describes this HeapSort's leading key; a disagreement is a
        # planner bug, and arming on it would test the wrong column or direction.
        lead_expression, lead_ascending, lead_nulls_first = node.step.order_by[0]
        if (lead_expression.node_type != NodeType.IDENTIFIER
                or lead_expression.schema_column.identity != schema_column.identity
                or bool(lead_ascending) != ascending
                or bool(lead_nulls_first) != nulls_first):
            raise InvalidInternalStateError(
                "Top-N runtime boundary: the scan's topn_boundary_key does not describe "
                "the HeapSort that reads from it"
            )
        if not self._topn_boundary_type_ok(schema_column):
            return
        if latmat_identity is not None:
            self.nplan.arm_latmat_topn_boundary(p, ascending, scan_identity)
            return
        if vortex_latmat_identity is not None:
            self.nplan.arm_vortex_latmat_topn_boundary(p, ascending, scan_identity)
            return
        if vortex_entry is not None:
            column = vortex_entry[0].get(schema_column.identity)
            if column is not None:
                self.nplan.arm_vortex_topn_boundary(p, column, ascending, nulls_first, scan_identity)
            return
        physical = parquet_entry[0].get(schema_column.identity)
        if physical is None:
            return
        self.nplan.arm_parquet_topn_boundary(p, physical, ascending, nulls_first,
                                             scan_identity)

    def _runtime_bound_type_ok(self, build_identity, probe_identity):
        """True when the two sides' values are comparable IN DRAKEN'S ORDINAL
        SPACE, which is what the file statistics are written in.

        Deliberately narrow (design note D6). An ordinal is monotone, so
        excluding a row group whose whole non-null range sits outside the build
        range is sound for any type where the two sides ordinalize through the
        SAME mapping. The refusals below are the cases where they might not:

        * DECIMAL — the ordinal is the RAW UNSCALED mantissa (draken's
          ops/ordinalize.h), so two DECIMALs only compare at equal scale. The
          binder normally aligns them; this does not assume it did.
        * TIMESTAMP64 / TIME32 / TIME64 — the unit lives in a logical
          descriptor and two different units ordinalize into different spaces.
          Same physical type is not enough.
        * FLOAT32 / FLOAT64 — a float equi-join key is pathological, and NaN's
          relationship to bounds is a rule that lives elsewhere
          (`_nan_invisible_to_bounds`). Not worth reasoning about for a shape
          nobody writes.
        * DECIMAL128 / ARRAY / VARIANT / VECTOR_FP16 / NULL — no ordinal exists
          (draken deliberately has no DECIMAL128 ordinalize kernel).

        Refusing costs a read; it never costs an answer."""
        from opteryx.types.logical_type import DrakenType

        build_ct = self._cts.get(build_identity)
        probe_ct = self._cts.get(probe_identity)
        if build_ct is None or probe_ct is None:
            return False
        build_pt = build_ct.physical
        probe_pt = probe_ct.physical
        if build_pt != probe_pt:
            # A cross-type pair reaches the join through a synthetic CAST key,
            # which is not a scanned column and is refused at the call site
            # anyway. Refuse here too rather than rely on that.
            return False
        allowed = (
            DrakenType.INT8, DrakenType.INT16, DrakenType.INT32, DrakenType.INT64,
            DrakenType.UINT8, DrakenType.UINT16, DrakenType.UINT32, DrakenType.UINT64,
            DrakenType.DATE32, DrakenType.BOOL,
            DrakenType.VARCHAR, DrakenType.NVARCHAR, DrakenType.VARBINARY,
        )
        if build_pt not in allowed:
            return False
        # Same physical type is enough for every entry above: none of them
        # carries a logical parameter that changes the ordinal. (DATE32 is bare
        # days-since-epoch; the string family packs the first 8 content bytes.)
        return True

    def _wire_runtime_bounds(self, build_pipeline, probe_pipeline, mode,
                             build_keys, probe_keys, existence_name, costly_match=False):
        """Arm runtime min/max capture for whichever key columns of this join can
        actually prune the probe scan. Returns the number of bounds wired (0 when
        nothing was eligible, which leaves both sides byte-for-byte unchanged).

        Five conditions, all necessary:

        1. The mode emits probe rows only when they match (`_RUNTIME_BOUND_MODES`),
           and is not an existence-flag join (those keep every probe row).
        2. The probe pipeline's SOURCE is a native skene scan OR a native parquet
           scan. This single test also excludes every case where the barrier does
           not hold: a probe leg with its own breaker sources from a buffer, and a
           probe leg reading a SHARED CTE sources from a buffer whose body already
           ran (CTE bodies are compiled — and therefore run — before every join
           build). That argument is about what a pipeline's SOURCE is, not about
           which format it reads, so it carries over to parquet unchanged.

           The two-pass latmat sources (parquet and skene) are deliberately NOT
           here: they are absent from both maps by construction, so they refuse
           without needing a test.
        3. The probe key is a DIRECT column of that scan's read set. A coerced or
           computed key has no scanned column whose statistics could be tested.
        4. The two sides' types are comparable in draken's ordinal space.
        5. The probe pipeline was created AFTER the build pipeline. Pipelines run
           in creation order, so this IS the barrier the whole feature rests on:
           it is what makes the bound complete before the probe scan enumerates a
           row group. The compiler's own structure already guarantees it (the
           build leg is compiled first, and compile order is creation order), so
           this is a cheap restatement of a load-bearing invariant rather than a
           case that is expected to fire.
        """
        if not self.runtime_minmax_enabled:
            return 0
        if mode not in self._RUNTIME_BOUND_MODES or existence_name is not None:
            return 0
        if probe_pipeline <= build_pipeline:
            return 0
        # Skene first, then parquet: a pipeline is in at most one of these maps
        # (its source is one Source), so the order is presentation, not precedence.
        scan_columns = self.skene_scan_pipelines.get(probe_pipeline)
        parquet_plan = None
        if not scan_columns:
            parquet_entry = self.parquet_scan_pipelines.get(probe_pipeline)
            if parquet_entry is not None:
                scan_columns, parquet_plan = parquet_entry
        if not scan_columns:
            return 0
        if len(build_keys) != len(probe_keys):
            return 0
        slots = []
        wired = 0
        for build_identity, probe_identity in zip(build_keys, probe_keys):
            physical = scan_columns.get(probe_identity)
            if physical is None or not self._runtime_bound_type_ok(
                    build_identity, probe_identity):
                slots.append(-1)
                continue
            bound_idx = self.nplan.new_runtime_bound()
            if parquet_plan is None:
                self.nplan.add_skene_runtime_bound(probe_pipeline, bound_idx, physical)
            else:
                self.nplan.add_parquet_runtime_bound(
                    probe_pipeline, bound_idx, physical, parquet_plan)
            slots.append(bound_idx)
            wired += 1
        if wired == 0:
            return 0
        # Only now is the capture armed on the build sink — so a join whose probe
        # cannot use a bound pays nothing for one.
        self.nplan.set_join2_bound_slots(build_pipeline, slots)
        self.runtime_bounds_wired += wired
        self._wire_runtime_key_filter(build_pipeline, probe_pipeline, build_keys,
                                      probe_keys, slots, scan_columns, parquet_plan,
                                      costly_match)
        return wired

    def _wire_band_runtime_bounds(self, build_pipeline, probe_pipeline, band_type,
                                  band_lower, band_upper):
        """Arm a ONE-SIDED runtime bound from a band join's build side to its probe
        scan. A probe row matches only if lower <= band <= upper for some build row,
        so a probe column that IS the upper bound must be >= the build's band MIN,
        and one that IS the lower bound must be <= its MAX. Row groups outside that
        half-line hold no row that can match. Comparisons are closed either way: a
        strict band only loses the pruning of a group touching the edge value.

        The `_wire_runtime_bounds` conditions, restated for the band: a band join is
        always INNER (drops unmatched probe rows); the probe pipeline's source is a
        native parquet or skene scan created after the build; the bound is a DIRECT
        column of that scan; the build band column and it are ordinal-comparable.
        `_recognize_band` already requires the band column and each bound to carry the
        SAME ColumnType; the band column is usually a derived value with no `_cts`
        entry, so its resolved physical `band_type` is checked against the probe's.
        This is what lets a decorrelated `col > (SELECT MAX(...))` watermark prune
        its scan: the subquery is the one-row build side (JoinAlgorithmStrategy)."""
        if not self.runtime_minmax_enabled or probe_pipeline <= build_pipeline:
            return 0
        scan_columns = self.skene_scan_pipelines.get(probe_pipeline)
        parquet_plan = None
        if not scan_columns:
            parquet_entry = self.parquet_scan_pipelines.get(probe_pipeline)
            if parquet_entry is not None:
                scan_columns, parquet_plan = parquet_entry
        if not scan_columns:
            return 0
        # runtime_bound.hpp: 1 = keep the build MIN only, 2 = keep the MAX only.
        slots = []
        for bound, ends in ((band_upper, 1), (band_lower, 2)):
            if bound is None or bound.schema_column is None:
                continue
            identity = bound.schema_column.identity
            physical = scan_columns.get(identity)
            probe_ct = self._cts.get(identity)
            if (physical is None or probe_ct is None or probe_ct.physical != band_type
                    or not self._runtime_bound_type_ok(identity, identity)):
                continue
            bound_idx = self.nplan.new_runtime_bound()
            self.nplan.set_runtime_bound_ends(bound_idx, ends)
            if parquet_plan is None:
                self.nplan.add_skene_runtime_bound(probe_pipeline, bound_idx, physical)
            else:
                self.nplan.add_parquet_runtime_bound(
                    probe_pipeline, bound_idx, physical, parquet_plan)
            slots.append(bound_idx)
        if not slots:
            return 0
        self.nplan.set_band_bound_slots(build_pipeline, slots)
        self.runtime_bounds_wired += len(slots)
        return len(slots)

    def _wire_runtime_key_filter(self, build_pipeline, probe_pipeline, build_keys,
                                 probe_keys, slots, scan_columns, parquet_plan,
                                 costly_match):
        """Arm the runtime join KEY filter beside the bound just wired
        (src/cpp/engine/runtime_key_filter.hpp; docs/VELOX_BORROW_PLAN.md item 1):
        the build side's key hashes, tested per row in the probe scan's decode
        workers so a row no build key can match is never decoded for its other
        columns. Same eligibility as the bound — this is only reached after
        `_wire_runtime_bounds` accepted the key — plus three conditions of its own:

        1. A NATIVE PARQUET probe scan. (Skene is the spill format.)
        2. A single-column join key: the join hashes a multi-column key as one
           mixed value, which the scan cannot reproduce from one column.
        3. Not BOOL: two values cannot reject anything worth a test.

        Each filter carries its join's POSITION over the scan's rows: how many join
        probes the probe pipeline already holds when it is wired (compile order is the
        order the rows meet the joins). The Source tests the filters in that order and
        drops a scan's filter set when it is only the first join's (see
        NativeParquetScanSource::arm_key_filters for why).

        The filter only ever admits a SUPERSET of the join's matches, so an unbuilt
        or unpublished filter — and every decline in the workers — admits every row."""
        if parquet_plan is None or len(build_keys) != 1 or slots[0] < 0:
            return
        position = self.nplan.join_probes_in_pipeline(probe_pipeline)
        probe_ct = self._cts.get(probe_keys[0])
        if probe_ct is None or probe_ct.physical == DrakenType.BOOL:
            return
        slot = self.nplan.new_runtime_key_filter()
        self.nplan.add_parquet_key_filter(probe_pipeline, slot,
                                          scan_columns[probe_keys[0]],
                                          probe_ct.physical.value, position,
                                          costly_match)
        self.nplan.set_join2_key_filter_slot(build_pipeline, slot)

    def _remember_types(self, columns):
        for col in columns or []:
            sc = col.schema_column
            if sc.column_type is not None:
                self._types[sc.identity] = sc.column_type.physical
                self._cts[sc.identity] = sc.column_type
            if sc.name is not None:
                self._names[sc.identity] = sc.name

    def _payload_types(self, node_id, layout):
        """Physical DrakenType (int) + logical tuple + ARRAY element chain for each
        identity in ``layout``, for the native join build sinks
        (``set_join2_build_sink``/``set_asof_build_sink``) and the FULL OUTER tail
        source (``set_unmatched_build_source``): the compiler already knows every
        payload column's type from binding — same source/shape as
        ``compile_to_native``'s ``final_types``/``final_logical`` — so it hands the
        type down instead of the C++ build sink ever needing to learn it from data.
        That learn-from-first-morsel path never runs when the side genuinely streams
        zero rows (a filtered-to-empty subquery), which is exactly the shape that
        broke LEFT OUTER's unmatched-row emit, and it never runs AT ALL for the FULL
        OUTER tail's probe half, which retains no probe morsel to learn from."""
        node = self.plan[node_id]
        by_identity = {}
        for col in node.columns:
            if col.schema_column is not None:
                by_identity[col.schema_column.identity] = col.schema_column.column_type
        types, logical, element = [], [], []
        for identity in layout:
            ct = by_identity.get(identity) or self._cts.get(identity)
            pt = ct.physical if ct is not None else self._types.get(identity)
            # When a build-payload column's type is unresolvable here (e.g. an
            # aggregate output whose result type the binder never threaded into the
            # compiler's type maps), the value defaults to VARCHAR. The native build
            # sink treats these plan types as a fallback ONLY: it learns each payload
            # column's real type from the first non-empty morsel (Join2BuildSink),
            # so a wrong default here cannot mis-materialize a non-empty build side.
            types.append(pt.value if pt is not None else DrakenType.VARCHAR.value)
            logical.append(_logical_tuple(ct))
            element.append(_element_chain(ct))
        return types, logical, element

    def _layout_type(self, node, identity):
        if identity in self._types:
            return self._types[identity]
        # Fall back to the node's own column bindings.
        if node is not None:
            for col in node.columns:
                sc = col.schema_column
                if sc is not None and sc.identity == identity:
                    return _physical_type(sc)
        return None

    def _layout_name(self, identity):
        """User-facing column name for an identity, when known — used only to name
        the offending column in a plan-time NotSupportedError; falls back to the
        (opaque) identity when no scan/materialized-source column recorded a name
        for it (e.g. a computed key with no simple source column)."""
        return self._names.get(identity, identity)


@reports_written_names
def compile_to_native(plan, pool=None, warnings=None, write_spec=None):
    """Compile ``plan`` into a runnable ``(NativePlan, PyMorselQueue, scan_sources)``.
    ``scan_sources`` maps each parquet scan node identity to the Source it was wired
    to ("NativeParquetScanSource" or "LatmatScanSource") — WP-INSTR instrument 2.
    Raises ``NotSupportedError`` at once — before anything runs — for any shape the
    native engine has no operator for.

    ``pool``: the query's exec CppThreadPool (Gap #3 Phase 2b), if the caller
    constructed it before compiling — see execute_native. None (the default) is
    fully supported: every scan falls back to its own self-constructed decode pool,
    identical to pre-Phase-2b behaviour.

    ``write_spec``: a ResultWriteSpec (opteryx/models/result_write.py) makes the
    terminal sink the parquet result writer, and the queue returned a PyChunkQueue
    of its events, in place of the PyMorselQueue of result morsels."""
    from opteryx.compiled.morsel_queue import PyChunkQueue
    from opteryx.compiled.morsel_queue import PyMorselQueue
    from opteryx.operators._operators import NativePlan

    exit_id = plan.exit_point()
    exit_node = plan[exit_id]
    if exit_node.kind != "ExitNode":
        _unsupported(f"a plan headed by {exit_node.kind}")

    nplan = NativePlan()
    compiler = _Compiler(plan, nplan, pool=pool, warnings=warnings)

    # Shared CTE bodies FIRST, in dependency order: run() executes pipelines in
    # creation order, so every body's buffer is fully materialized before any
    # pipeline that reads it exists. Each body is a plan of its own (no Exit);
    # its head streams into a buffer-append sink, and the CteRefNode arm of
    # compile_node wires each reference to that buffer.
    # Recursive-CTE metadata: the anchor/term legs sit in shared_ctes (anchor
    # immediately before term); the compile below turns each pair into the
    # engine's fixpoint — anchor appends into DELTA, the term's pipelines form
    # the LoopSpan (its self-reference reads WORKING), and every outer reference
    # reads the accumulated RESULT. See docs/RECURSIVE_CTE_DESIGN.md §3.
    recursive_meta = plan.plan_context.recursive_ctes
    leg_roles = {}
    for rkey, meta in recursive_meta.items():
        leg_roles[meta["anchor_key"]] = (rkey, "anchor", meta)
        leg_roles[meta["term_key"]] = (rkey, "term", meta)
    recursive_state: dict = {}  # rcte_key -> plan-time buffer/layout facts

    for cte_key, body_plan in plan.plan_context.physical_shared_ctes.items():
        body_compiler = _Compiler(body_plan, nplan, pool=pool, warnings=compiler.warnings)
        role = leg_roles.get(cte_key)
        if role is not None and role[1] == "term":
            # The term's self-reference must read the WORKING frontier, never
            # the RESULT it is accumulating into — an OVERRIDDEN copy of the
            # buffer registry, never the shared dict itself.
            state = recursive_state[role[0]]
            body_compiler._in_recursive_term = True
            body_compiler.cte_buffers = dict(compiler.cte_buffers)
            body_compiler.cte_buffers[role[0]] = (state["working"], state["layout"])
            state["first"] = nplan.pipeline_count()
        else:
            body_compiler.cte_buffers = compiler.cte_buffers
        body_pipeline, body_layout = body_compiler.compile_node(body_plan.exit_point())

        if role is None:
            buf = nplan.new_buffer()
            nplan.set_buffer_append_sink(body_pipeline, buf)
            compiler.cte_buffers[cte_key] = (buf, list(body_layout))
        elif role[1] == "anchor":
            rkey, _, meta = role
            delta = nplan.new_scratch_buffer()
            working = nplan.new_scratch_buffer()
            result = nplan.new_buffer()
            nplan.set_buffer_append_sink(body_pipeline, delta)
            recursive_state[rkey] = {
                "delta": delta,
                "working": working,
                "result": result,
                "layout": list(body_layout),
            }
        else:
            rkey, _, meta = role
            state = recursive_state[rkey]
            # The fixpoint appends positionally into one set of buffers; the
            # binder proved the types line up, this proves the widths did not
            # drift between bind and compile.
            if len(body_layout) != len(state["layout"]):
                _unsupported(
                    f"a recursive CTE whose term produces {len(body_layout)} columns "
                    f"against an anchor of {len(state['layout'])}"
                )
            if body_pipeline != nplan.pipeline_count() - 1:
                # The span is [first, term-head]; run() jumps back over exactly
                # that range, so the term's sink pipeline must be the last one
                # its compile created.
                _unsupported("a recursive term whose head pipeline is not its last")
            nplan.set_buffer_append_sink(body_pipeline, state["delta"])
            from opteryx import config as _config

            nplan.add_loop_span(
                state["first"],
                body_pipeline,
                state["working"],
                state["delta"],
                state["result"],
                bool(meta.get("distinct")),
                int(_config.MAX_RECURSION_ITERATIONS),
                meta.get("name") or rkey,
                body_compiler._key_id_wide(list(body_layout)),
            )
            compiler.cte_buffers[rkey] = (state["result"], state["layout"])
        # fold the body's plan-time facts into the facts this compile returns
        compiler.scan_sources.update(body_compiler.scan_sources)
        compiler.scan_facts.update(body_compiler.scan_facts)
        compiler.footer_fetch_ns += body_compiler.footer_fetch_ns
        compiler.runtime_bounds_wired += body_compiler.runtime_bounds_wired

    in_edges = list(plan.ingoing_edges(exit_id))
    if len(in_edges) != 1:
        _unsupported(f"an Exit with {len(in_edges)} inputs")
    p, layout = compiler.compile_node(in_edges[0][0])
    nplan.set_current_identity(exit_node.identity)  # exit select + queue sink
    nplan.set_current_display_name(exit_node.kind)

    # A write sink's Exit carries a CAST to the target's declared type where the
    # source column's type differs (binder relation._conform_written_columns).
    computed = [column for column in exit_node.columns
                if column.node_type != NodeType.IDENTIFIER]
    if computed:
        layout = compiler._add_computed(p, computed, layout)

    # Exit semantics: select the output columns (identities) in order, renamed to
    # their output names (aliases).
    final_names = [column.alias for column in exit_node.columns]
    indices = []
    for column in exit_node.columns:
        identity = column.schema_column.identity
        if identity not in layout:
            _unsupported("an output column the engine could not resolve here")
        indices.append(layout.index(identity))
    nplan.add_select(p, indices, final_names)

    final_types = []
    final_logical = []
    final_elements = []
    for col in exit_node.columns:
        ct = col.schema_column.column_type
        pt = ct.physical if ct is not None else None
        final_types.append(pt.value if pt is not None else DrakenType.VARCHAR.value)
        final_logical.append(_logical_tuple(ct))
        final_elements.append(_element_chain(ct))
    nplan.set_final_schema(final_names, final_types, final_logical, final_elements)

    if write_spec is None:
        out_q = PyMorselQueue(_QUEUE_DEPTH)
        nplan.set_queue_sink(p, out_q)
    else:
        out_q = PyChunkQueue(_QUEUE_DEPTH)
        nplan.set_parquet_sink(
            p, out_q, write_spec.path_prefix, write_spec.path_suffix, write_spec.id_width,
            write_spec.row_group_rows, write_spec.row_group_bytes, write_spec.file_bytes,
            write_spec.chunk_bytes,
        )
    return (nplan, out_q, compiler.scan_sources, compiler.scan_facts,
            compiler.footer_fetch_ns, compiler.runtime_bounds_wired)


def compile_materialized_to_native(morsels, columns, write_spec):
    """Compile an already-materialized result into the parquet result writer: the
    rows of a statement that is not a native data pipeline (EXPLAIN, SHOW, a
    statistics-only answer) or a receipt's none (SET, DDL, INSERT, MERGE,
    OPTIMIZE). Same return shape as ``compile_to_native`` with ``write_spec``.

    The rows are a plan constant by now, as a virtual dataset's are
    (``_Compiler._compile_materialized_source``): they cross into a native buffer
    once, here, and the same sink that writes every SELECT writes them - one
    writer, so files, chunks and manifest.parquet cannot differ by statement kind.
    No rows means no file opens and Done carries a manifest of no files, exactly
    as a SELECT that returns nothing does.

    ``columns``: the result's (name, ColumnType) pairs, in order. DOP 1: the rows'
    order is the result's order, and one writer keeps it."""
    from opteryx.compiled.morsel_queue import PyChunkQueue
    from opteryx.operators._operators import NativePlan

    nplan = NativePlan()
    buf = nplan.new_buffer()
    for morsel in morsels:
        nplan.add_buffer_morsel(buf, morsel)
    p = nplan.new_pipeline()
    nplan.set_buffer_source(p, buf)
    nplan.set_pipeline_dop(p, 1)
    names = [name for name, _ in columns]
    nplan.set_final_schema(
        names,
        [column_type.physical.value for _, column_type in columns],
        [_logical_tuple(column_type) for _, column_type in columns],
        [_element_chain(column_type) for _, column_type in columns],
    )
    out_q = PyChunkQueue(_QUEUE_DEPTH)
    nplan.set_parquet_sink(
        p, out_q, write_spec.path_prefix, write_spec.path_suffix, write_spec.id_width,
        write_spec.row_group_rows, write_spec.row_group_bytes, write_spec.file_bytes,
        write_spec.chunk_bytes,
    )
    return nplan, out_q, {}, {}, 0, 0


def execute_native(plan, telemetry=None, trace_sink=None, admit_to_chunk_cache=True,
                   measure_operator_cpu=False, *, cancel, write_spec=None,
                   materialized=None):
    """THE data executor: compile to the native pipeline graph and run it. Returns the
    ``(generator, ResultType)`` contract the cursor consumes. The generator drains the
    engine's output queue; the engine runs on its own native driver + worker pool.

    ``admit_to_chunk_cache``: False for a statement whose scans must never fill the
    cross-query chunk cache whatever the session says - OPTIMIZE (data-file
    compaction) reads every row of the files it is about to replace. Same effect as
    ``SET chunk_cache_admit = false``: the cache is flushed and nothing is admitted.

    ``measure_operator_cpu``: record each operator's CPU time (``cpu_time`` in
    ``native_op_stats``). EXPLAIN ANALYZE only — the per-thread CPU clock it reads
    twice per operator call is a real syscall on x86; every other query reports
    wall time (``execution_time``) and per-pipeline CPU only.

    ``trace_sink``: an optional opteryx.models.trace_bundle.TraceBundle. When
    tracing is armed (config.OPTERYX_TRACE), the drained span blob and symbol
    tables are written onto it at teardown — NOT onto ``telemetry`` (see
    TraceBundle's docstring for why trace data must not live in telemetry).

    ``cancel``: the session's CancelToken. Raised before this starts, the statement
    never compiles; raised during the run, the engine stops at its next morsel and
    the generator raises QueryCancelledError.

    ``write_spec``: write the result as parquet (compile_to_native); the generator
    then yields PyChunkQueue items instead of morsels.

    ``materialized``: ``(morsels, columns)`` of a result that is already built
    (compile_materialized_to_native) - written in place of compiling ``plan``,
    which then supplies only the statement's session variables. Needs
    ``write_spec``."""
    from opteryx import config
    from opteryx.exceptions import QueryCancelledError

    if cancel.cancelled:
        raise QueryCancelledError("The query was cancelled.")
    from opteryx.compiled.morsel_queue import MQ_FINISHED
    from opteryx.operators._operators import NativeErrorSlot
    from opteryx.operators._operators import build_terminal_exc
    from opteryx.operators._operators import native_plan_execute
    from opteryx.operators._operators import native_plan_execute_chunks
    from opteryx.compiled.structures.memory_pool import process_memory_charged
    from opteryx.compiled.structures.memory_pool import process_memory_peak
    from opteryx.compiled.structures.memory_pool import reset_process_memory_peak
    from opteryx.compiled.structures.memory_pool import io_budget_stats
    from opteryx.compiled.structures.memory_pool import io_request_stats
    from opteryx.compiled.structures.memory_pool import reset_io_request_peak
    from opteryx.compiled.structures.memory_pool import reset_io_budget_peak
    from opteryx.compiled.structures.memory_pool import flush_chunk_cache
    from opteryx.compiled.structures.memory_pool import chunk_cache_stats
    from opteryx.compiled.structures.memory_pool import slab_pool_stats
    from opteryx.operators._operators import native_trace_drain
    from opteryx.operators._operators import native_trace_drain_file_symbols
    from opteryx.operators._operators import native_trace_host_info
    from opteryx.operators._operators import native_trace_set_enabled
    from opteryx.operators._operators import native_trace_start_query
    from opteryx.variables import resolve as _resolve_var

    import time as _t

    # Every physical node in `plan` shares the SAME QueryProperties instance (each
    # was built via `creator(logical_node, query_properties, registry)` in
    # create_physical_plan), so any one node's `.properties.variables` is this
    # query's resolved session variables. `plan.nodes()` yields ids; take the first.
    _first_nid = next(iter(plan.nodes()), None)
    _query_variables = (
        plan[_first_nid].properties.variables if _first_nid is not None else None
    )
    dop = resolve_worker_count(
        _resolve_var("max_execution_workers", _query_variables, config.MAX_EXECUTION_WORKERS)
    )

    # Gap #3 Phase 2b: the exec pool is now constructed BEFORE compilation (moved
    # up from after) so it can be handed to compile_to_native and shared with any
    # parquet scan's decode pool, instead of the scan self-constructing its own
    # uncoordinated one. dop does not depend on the compiled plan — only on config
    # and cpu count — so this reorder changes nothing about what dop resolves to.
    #
    # The pool is thread-local and REUSED across queries on this driver thread
    # (see _acquire_engine_pool): first query on a thread pays the spawn, every
    # subsequent one skips it — and skips the join at teardown too (~0.7ms/query
    # at dop=16). _pool_create_ns therefore reads ~0 after the first query, which
    # is the point.
    _pool0 = _t.perf_counter_ns()
    pool = _acquire_engine_pool(dop)
    _pool_create_ns = _t.perf_counter_ns() - _pool0

    # Native plan compilation (the _Compiler walk + bytecode lowering + operator
    # instantiation) runs synchronously here, in the execution phase but BEFORE the
    # driver generator produces anything — so it is inside time_executing yet
    # invisible to time_engine_generator_total. Cost is ~independent of row count,
    # so it dominates cheap queries. Timed as an always-on driver span.
    #
    # compile_to_native also does cold-cache footer fetch/parse for every native
    # parquet scan it touches (open_native_scan_plan) — real network IO, not plan
    # compilation, and on a large/uncached file set it can dominate this whole
    # span (one serial round-trip per uncached file). compiler.footer_fetch_ns
    # carries that cost back out so it's subtracted below: time_engine_compile
    # reports actual compile cost, and time_engine_footer_fetch reports the IO
    # separately instead of one hiding inside the other's name.
    _compile0 = _t.perf_counter_ns()
    # The engine's own cancel checks start with the run; compiling can take minutes on a
    # cold scan of many files, so it answers to the same token at its own checkpoints.
    _compile_warnings: list = []
    with cancellable(cancel):
        if materialized is not None:
            if write_spec is None:
                raise InvalidInternalStateError("a materialized result is written, never streamed")
            (nplan, out_q, scan_sources, scan_facts,
             _footer_fetch_ns, _runtime_bounds_wired) = compile_materialized_to_native(
                *materialized, write_spec)
        else:
            (nplan, out_q, scan_sources, scan_facts,
             _footer_fetch_ns, _runtime_bounds_wired) = compile_to_native(
                plan, pool=pool, warnings=_compile_warnings, write_spec=write_spec)
    if telemetry is not None:
        for _warning in _compile_warnings:
            telemetry.add_message(_warning)
    nplan.set_measure_operator_cpu(measure_operator_cpu)
    nplan.set_cancel(cancel)
    _compile_ns = _t.perf_counter_ns() - _compile0 - _footer_fetch_ns
    # WP-INSTR instrument 2: which Source each parquet scan selected (a plan-time
    # fact — recorded whether or not the GIL instrumentation is armed; the dict is
    # tiny and costs nothing to attach).
    if telemetry is not None:
        telemetry._reading["native_engine_engaged"] = 1
        telemetry._reading["native_engine_dop"] = dop
        telemetry._reading["scan_sources"] = dict(scan_sources)
        # RUNTIME MIN/MAX JOIN FILTER: how many (join, key column) bounds this
        # plan armed. A plan-time fact, recorded only when non-zero so it never
        # adds noise to the overwhelming majority of plans that arm none. Read
        # alongside each scan's `row_groups_pruned_runtime` fact: this says the
        # filter was WIRED, that says what it was WORTH.
        if _runtime_bounds_wired:
            telemetry._reading["runtime_minmax_bounds_wired"] = _runtime_bounds_wired
        # Native-scan plan-time facts (files/row-groups/columns read), keyed by
        # scan identity — overlaid onto the scan's sensor row by plan_telemetry.py to
        # replace the always-zero ScanReadings fields on the native path.
        if scan_facts:
            telemetry._reading["native_scan_facts"] = dict(scan_facts)

    # docs/EXECUTION_TRACING_DESIGN.md: arm native span recording for this run when
    # the caller gave us somewhere to put the result (trace_sink) — recording
    # with nowhere to drain to would just be wasted work. The `trace` session
    # variable decision (opteryx/variables.py; defaults to OPTERYX_TRACE, settable
    # per-statement via `SET trace TO ...`) already happened in query_session's
    # _inner_execute: trace_sink is None here unless that check passed, so this
    # is the only gate needed. Runtime-gated (the bridge's g_trace_enabled), not
    # compile-time — off by default costs one predicted atomic-load branch per
    # span site and nothing else.
    trace_enabled = trace_sink is not None

    # Completion + terminal-error coordination is fully native: the detached driver
    # signals completion by finishing ``out_q`` (its last act) and records any terminal
    # error in this native ``errslot`` (a C int + std::string, no Python object touched
    # from the driver thread). No ``threading.Event`` and no borrowed error list.
    errslot = NativeErrorSlot()

    def generator():
        # Always-on driver-span instrumentation. time_executing (measured around
        # the whole generator in query_session) spans regions no operator counter
        # covers: submit, first-morsel latency, cumulative queue-wait, the
        # consumer's between-pull work (downstream of the yield), and teardown.
        # perf_counter_ns is ~tens of ns; called O(1) per query + 2x per morsel,
        # so it is noise. Keys are time_engine_* so as_dict auto-converts to s.
        import time as _t

        _gen_start = _t.perf_counter_ns()
        _queue_wait_ns = 0
        _consumer_ns = 0
        _first_morsel_ns = 0
        _got_first = False
        # Did we drain the queue all the way to its native FINISHED signal? If so, the
        # driver is provably done (finish() is its last act) and teardown needs no
        # further wait. If we broke out early (consumer abandon / GeneratorExit), we
        # must wait for the driver's finish() natively before teardown (see finally).
        _saw_finished = False

        _trace_query_seq = 0
        if trace_enabled:
            # Bump the generation and arm the gate BEFORE the driver submits — every
            # worker must see the new generation/enabled flag before it starts
            # recording.
            _trace_query_seq = native_trace_start_query()
            native_trace_set_enabled(True)
        # Chunk cache (C7): `chunk_cache_admit = false` (compaction-style jobs) flushes
        # the cache and keeps this statement's scans from filling it. Set on every
        # scan plan before the engine submits a single row group.
        _chunk_cache_admit = admit_to_chunk_cache and bool(
            _resolve_var("chunk_cache_admit", _query_variables, True)
        )
        if not _chunk_cache_admit:
            flush_chunk_cache()
        # Scan resistance is native, at fill time: a scan fills while the bytes it
        # has put in the cache fit the cache's limit (decode_column.cpp claim).
        for _sp in nplan.scan_plans:
            _sp.set_chunk_cache_admit(_chunk_cache_admit)
        # ORC scans cache whole decompressed streams (docs/ORC_CHUNK_CACHE_DESIGN.md); they
        # admit unless `chunk_cache_admit` is off, with no per-scan fill cap.
        for _op in nplan.orc_scan_plans:
            _op.set_chunk_cache_admit(_chunk_cache_admit)
        # Process memory account: the peak is per query from here.
        reset_process_memory_peak()
        reset_io_budget_peak()
        reset_io_request_peak()
        _t0 = _t.perf_counter_ns()
        if write_spec is None:
            handle = native_plan_execute(pool, nplan, dop, out_q, errslot)
        else:
            handle = native_plan_execute_chunks(pool, nplan, dop, out_q, errslot)
        _submit_ns = _t.perf_counter_ns() - _t0
        try:
            while True:
                _g0 = _t.perf_counter_ns()
                item = out_q.get()
                _g1 = _t.perf_counter_ns()
                _queue_wait_ns += _g1 - _g0
                if not _got_first:
                    # First morsel out of the queue: submit + engine spin-up +
                    # source setup (footer fetch etc.) latency to first output.
                    _first_morsel_ns = _g1 - _gen_start
                    _got_first = True
                if item is None or item is MQ_FINISHED:
                    # MQ_FINISHED is the driver's native completion signal (its last
                    # act) — reaching it proves every worker joined, so teardown skips
                    # the wait below. (None = queue already closed, which we only do in
                    # our own finally, so it is not expected mid-loop.)
                    _saw_finished = item is MQ_FINISHED
                    break
                _y0 = _t.perf_counter_ns()
                yield item
                # Wall time the consumer spent before pulling the next morsel —
                # generator is suspended here, so this is downstream-of-yield work
                # (materialize, GCS part uploads, etc.) that also lands in
                # time_executing despite the engine being idle.
                _consumer_ns += _t.perf_counter_ns() - _y0
        finally:
            # Close first (unblocks any backpressured producer put), then wait for the
            # driver to stop touching the pool before tearing the pool down. Native
            # scan plans (rugo IO pipelines the Source borrows) are only safe to
            # close once the driver — and therefore every engine worker — is done.
            out_q.close()
            _tw0 = _t.perf_counter_ns()
            # Normal path: we already drained to MQ_FINISHED, so the driver is proven
            # done — no wait. Abandon path (GeneratorExit / early break): close() above
            # fast-stopped the producer; wait natively for the driver to unwind
            # eng.run() (every worker joined) and call finish() before tearing down the
            # pool and scans. This is the native replacement for the old done.wait().
            if not _saw_finished:
                out_q.wait_finished()
            _done_wait_ns = _t.perf_counter_ns() - _tw0
            # Drain every scan's IO pipeline (cancel + wait for in-flight tickets,
            # nothing freed) BEFORE the diagnostics harvest below: a remote bloom
            # round can still be in flight after its scan finished, and its GETs
            # are only counted when they land. Counted in close_scans time.
            _tc0 = _t.perf_counter_ns()
            nplan.drain_scan_plans()
            _drain_scans_ns = _t.perf_counter_ns() - _tc0
            _io_diags: list = []
            # Skene row-group SKIPPING is a run-time decision (the Source's claim
            # builder reads each file's footer statistics), so unlike parquet's
            # plan-time pruning its count does not exist when scan_facts is built.
            # Fold it in here, at the same "driver is done, counters are final"
            # point the operator stats below use.
            _fold_skene_scan_facts(nplan, telemetry)
            # The driver is done, so every operator's counters are final: harvest the
            # per-operator telemetry and fold it onto the session telemetry, keyed by
            # plan-node identity (plan_telemetry's get_node_stats reads it back for the
            # ``operations`` breakdown). Several native operators/sources/sinks can
            # share one identity: either a sequential chain within one pipeline (a
            # scan with its residual filter relocated onto it, WP-02 — source ->
            # operator -> operator, each stage feeding the next), or independent
            # pipelines fanning into a shared buffer (each UNION leg tags its own
            # pipeline's select+append-sink with the union node's identity, then the
            # buffer-reading pipeline that follows also carries it). In both shapes
            # collect_op_stats (engine.hpp) emits rows in pipeline-creation / role
            # order, so the LAST row for an identity is always the terminal stage —
            # its records_in/records_out/bytes_in/bytes_out are the node's real
            # input/output (summing them, as before, double-counts every
            # intermediate stage's output as if it were additional data). calls/
            # execution_time/cpu_time genuinely are additive work done across every
            # stage (chain or fan-in), so those keep being summed.
            _th0 = _t.perf_counter_ns()
            if telemetry is not None:
                op_stats: dict = {}
                for row in nplan.collect_op_stats():
                    ident = row["identity"]
                    if not ident:
                        continue
                    agg = op_stats.get(ident)
                    if agg is None:
                        op_stats[ident] = {
                            "records_in": row["records_in"],
                            "records_out": row["records_out"],
                            "bytes_in": row["bytes_in"],
                            "bytes_out": row["bytes_out"],
                            "calls": row["calls"],
                            "execution_time": row["execution_time"],
                            # Breaker cost. Additive like calls/execution_time: a
                            # combine runs once per WORKER, and an identity spanning
                            # two pipelines genuinely paid both. Zero except on sinks.
                            "combine_time": row["combine_time"],
                            "finalize_time": row["finalize_time"],
                            # dop is a property of the PIPELINE, so every row for one
                            # identity within a pipeline carries the same value; an
                            # identity spanning two pipelines (UNION legs, a buffer
                            # continuation) takes the max — the widest parallelism the
                            # node actually ran at. Never summed: it is a width, not work.
                            "dop": row["dop"],
                        }
                        if measure_operator_cpu:
                            op_stats[ident]["cpu_time"] = row["cpu_time"]
                    else:
                        # records_out/bytes_out: last-row-wins is correct — the
                        # terminal stage's OUTPUT is the node's real output.
                        # records_in/bytes_in: a "source" row structurally has no
                        # input (a Source has no upstream — see executor.hpp) so
                        # its 0 must not clobber a real reading an earlier
                        # sink/operator row already captured for this identity
                        # (DISTINCT/GROUP BY/SORT: the sink measures real input,
                        # then a later buffer-reading pipeline carries the SAME
                        # identity as a "source" continuation).
                        if row["role"] != "source":
                            agg["records_in"] = row["records_in"]
                            agg["bytes_in"] = row["bytes_in"]
                        agg["records_out"] = row["records_out"]
                        agg["bytes_out"] = row["bytes_out"]
                        agg["calls"] += row["calls"]
                        agg["execution_time"] += row["execution_time"]
                        if measure_operator_cpu:
                            agg["cpu_time"] += row["cpu_time"]
                        agg["combine_time"] += row["combine_time"]
                        agg["finalize_time"] += row["finalize_time"]
                        agg["dop"] = max(agg["dop"], row["dop"])
                telemetry._reading["native_op_stats"] = op_stats
                # Per-pipeline wall/CPU. Pipelines run one at a time (engine.hpp's
                # run()), so cpu_time/wall_time is the mean cores that pipeline kept
                # busy — the only reading that can show the pool standing idle, which
                # a per-operator stat structurally cannot.
                telemetry._reading["native_pipeline_stats"] = nplan.collect_pipeline_stats()
                # Recursive fixpoint readings (WITH RECURSIVE): passes run and the
                # UNION visited-set size, keyed by the CTE's declared name. Empty
                # for every query with no LoopSpan; EXPLAIN ANALYZE renders it.
                loop_stats = nplan.collect_loop_stats()
                if loop_stats:
                    telemetry._reading["recursive_loop_stats"] = loop_stats
            _harvest_ns = _t.perf_counter_ns() - _th0
            if trace_enabled:
                # Drain after every worker has joined — the same precondition
                # collect_op_stats relies on below, so this reads finalized arenas.
                # Disarm before draining is unnecessary (drain doesn't race new
                # spans: no worker is running), but disarm promptly regardless so a
                # pooled worker picking up the NEXT (untraced) query's first task
                # can't record into a stale generation before that query arms its
                # own start_query().
                native_trace_set_enabled(False)
                _trace_blob, _trace_truncated = native_trace_drain(_trace_query_seq)
                if trace_sink is not None:
                    trace_sink.blob = _trace_blob
                    trace_sink.node_symbols = nplan.collect_trace_symbols()
                    trace_sink.file_symbols = native_trace_drain_file_symbols()
                    trace_sink.truncated = _trace_truncated
                    trace_sink.host_info = native_trace_host_info()
                if _trace_truncated and telemetry is not None:
                    # Truncation is a fact about how the query ran (a warning),
                    # not trace payload — reported through telemetry.messages
                    # like any other execution warning, not onto trace_sink.
                    telemetry.add_message(
                        "trace truncated: a worker exceeded its span arena "
                        "capacity (OPTERYX_TRACE_ARENA_SPANS) — timeline is incomplete"
                    )
            if telemetry is not None:
                # READ_JSONL(..., as_variant, ignore_errors): records nested deeper than a
                # VARIANT holds were skipped. Each scan's count is final once run() returns
                # (its Source state is torn down at the end of its pipeline).
                for _jp in nplan.jsonl_scan_plans:
                    if _jp.records_too_deep > 0:
                        telemetry.add_message(
                            f"READ_JSONL skipped {_jp.records_too_deep} record(s) nested deeper "
                            "than 1024 levels, the most a VARIANT can hold"
                        )
            _ts0 = _t.perf_counter_ns()
            # Return the thread-local engine pool to idle for the NEXT query on
            # this thread — do NOT shut it down (which would join its `dop` worker
            # threads, ~0.7ms at dop=16, only to respawn them next query). By this
            # point the driver has signalled FINISHED (normal path) or
            # out_q.wait_finished() confirmed it unwound (abandon path), so
            # eng.run() has returned and every worker task this query submitted is
            # complete — the pool holds nothing and is safe to hand to the next
            # query. The pool's workers are joined only when its owning thread (or
            # the interpreter) exits, via CppThreadPool.__dealloc__.
            _shutdown_ns = _t.perf_counter_ns() - _ts0
            # Per-scan IO-pipeline diagnostics (GCS/HTTP request count, retries,
            # latency histogram, worker_blocked_ns) — the scan network visibility.
            # Native scan plans are read here BEFORE close_scan_plans tears their
            # pipelines down, into one io_scan_diagnostics list.
            if telemetry is not None:
                # Process memory account (draken/core/mem_account.h): the most
                # charged at once during this query, and what is still charged
                # at teardown (a value that keeps growing across queries is an
                # alloc/free pairing leak in the account).
                telemetry._reading["memory_charged_peak_bytes"] = process_memory_peak()
                telemetry._reading["memory_charged_end_bytes"] = process_memory_charged()
                # Process IO budget: the budget, and the most every scan's pipeline
                # held together during this query.
                _io = io_budget_stats()
                telemetry._reading["io_budget_bytes"] = _io["budget"]
                telemetry._reading["io_held_peak_bytes"] = _io["peak"]
                # Process request cap, and the most reads every scan had in flight together.
                _rq = io_request_stats()
                telemetry._reading["io_requests_cap"] = _rq["cap"]
                telemetry._reading["io_requests_peak"] = _rq["peak"]
                # Chunk cache (C7), process-lifetime counters as of this query's end.
                _cc = chunk_cache_stats()
                for _k in ("bytes", "entries", "hits", "misses", "inserts", "refused",
                           "evictions", "give_way_bytes", "probation_bytes", "promotions",
                           "remembered_hits", "compressed_bytes", "compressed_hits", "swaps",
                           "limit", "compress_rate_max", "pressure_samples"):
                    telemetry._reading[f"chunk_cache_{_k}"] = _cc[_k]
                # Slab pool (draken/core/slab_pool.h), process-lifetime counters as of
                # this query's end: what is faulted (charged), how much of it idles in
                # the free runs, and the fault / give-back traffic so far.
                _sp = slab_pool_stats()
                for _k in ("faulted_bytes", "in_use_bytes", "free_faulted_bytes", "class_slabs",
                           "acquires", "faults", "give_backs", "huge_pages"):
                    telemetry._reading[f"slab_pool_{_k}"] = _sp[_k]
                # Per-join build-side consolidation decisions. Same harvest point and
                # the same reason as the scan diagnostics below: a native decision made
                # once at finalize, which nothing in the plan can show. Consolidation
                # picks whether the probe emits its build half as codes over one shared
                # block or re-gathers a physical value per OUTPUT row (8-13x on a
                # string-carrying payload), and it turns on the join's cardinality
                # ESTIMATE — so a bad estimate silently switches the fast path off and
                # a byte-identical plan runs 4x slower with nothing to point at.
                # Unconditional (unlike the IO block): a join that DECLINED is exactly
                # the case worth reporting, so an empty-looking row is the payload.
                _join_builds = nplan.collect_join2_build_stats()
                if _join_builds:
                    telemetry._reading["join_build_diagnostics"] = _join_builds
                # Per groupjoin: actual streamed / matched / emitted rows — the
                # measured selectivities the plan-time decision can be checked against.
                _groupjoins = nplan.collect_groupjoin_stats()
                if _groupjoins:
                    telemetry._reading["groupjoin_diagnostics"] = _groupjoins
                # Per GROUP BY / DISTINCT operator: phase timers and the adaptive
                # decisions it took (groupby_tel.hpp), one row per operator.
                # A spilling query must be VISIBLY a spilling query (spill_store.hpp).
                _spill = nplan.collect_spill_stats()
                if any(_spill.values()):
                    telemetry._reading["spill"] = _spill
                _groupbys = nplan.collect_groupby_stats()
                if _groupbys:
                    telemetry._reading["groupby_diagnostics"] = _groupbys

                _scan_plans = getattr(nplan, "scan_plans", None)
                if _scan_plans:
                    for _sp in _scan_plans:
                        _diag = _sp.diagnostics()
                        if _diag:
                            _io_diags.append(_diag)
                if _io_diags:
                    telemetry._reading["io_scan_diagnostics"] = _io_diags
                    # The scan's true IO volume, measured at transfer by the rugo IO
                    # pipeline: COMPRESSED bytes off storage. Diagnostic only — it is
                    # NOT the billing meter and must not be folded into
                    # `billing_bytes`, which bills dense LOGICAL bytes measured at
                    # plan time (planner/data_processed.py). The two differ by the
                    # whole compression ratio, and this counter used to be the meter.
                    telemetry._reading["io_bytes_fetched"] = sum(
                        d.get("bytes_fetched", 0) for d in _io_diags
                    )
                    telemetry._reading["io_http_request_count"] = sum(
                        d.get("http_request_count", 0) for d in _io_diags
                    )
                    telemetry._reading["io_http_retries"] = sum(
                        d.get("http_retries", 0) for d in _io_diags
                    )
                    # Scan MemoryPools: reserved at plan time vs peak actually held.
                    # Summed over scans; only native scan plans report them.
                    _pool_diags = [d for d in _io_diags if "scan_pool_reserved_bytes" in d]
                    if _pool_diags:
                        for _k in ("scan_pool_reserved_bytes", "scan_pool_peak_used_bytes",
                                   "scan_pool_failed_reservations"):
                            telemetry._reading[_k] = sum(d[_k] for d in _pool_diags)
                    # ns → auto-converted to seconds in as_dict (time_ prefix).
                    telemetry._reading["time_engine_io_worker_blocked"] = sum(
                        d.get("worker_blocked_ns", 0) for d in _io_diags
                    )
                    # Footer caches (see footer_remote_cache.py). Each key is surfaced only
                    # when at least one scan this query reported it — the -1 "not
                    # applicable" sentinel is dropped by IpcRowGroupSource.diagnostics()
                    # rather than summed as 0, so an all-local query doesn't misreport
                    # "0 hits" as a failing cache.
                    #
                    # Read the two together. `footer_process_cache_hits` alone (no remote
                    # pair) means a warm process served every footer in-process and the
                    # remote tier was never needed. A remote pair with 0 hits and non-zero
                    # misses means footers WERE fetched from origin — either a cold shared
                    # tier or no tier configured at all.
                    _footer_diags = [d for d in _io_diags if "footer_cache_hits" in d]
                    if _footer_diags:
                        telemetry._reading["footer_cache_hits"] = sum(
                            d["footer_cache_hits"] for d in _footer_diags
                        )
                        telemetry._reading["footer_cache_misses"] = sum(
                            d["footer_cache_misses"] for d in _footer_diags
                        )
                    _process_diags = [
                        d for d in _io_diags if "footer_process_cache_hits" in d
                    ]
                    if _process_diags:
                        telemetry._reading["footer_process_cache_hits"] = sum(
                            d["footer_process_cache_hits"] for d in _process_diags
                        )
                    # Local disk tier (footer_disk_cache.py), between the two above.
                    _disk_diags = [d for d in _io_diags if "footer_disk_cache_hits" in d]
                    if _disk_diags:
                        telemetry._reading["footer_disk_cache_hits"] = sum(
                            d["footer_disk_cache_hits"] for d in _disk_diags
                        )
            _tc0 = _t.perf_counter_ns()
            nplan.close_scan_plans()
            _close_scans_ns = _drain_scans_ns + _t.perf_counter_ns() - _tc0
            del handle

            if telemetry is not None:
                _gen_total_ns = _t.perf_counter_ns() - _gen_start
                # Portion of the generator's wall span NOT in the queue-wait,
                # consumer, or teardown buckets — i.e. residual driver overhead
                # between accounted spans (loop bookkeeping, native_plan_execute
                # handle, etc.). Clamped at 0 to absorb clock jitter.
                _accounted = (
                    _queue_wait_ns + _consumer_ns + _done_wait_ns
                    + _harvest_ns + _shutdown_ns + _close_scans_ns
                )
                _residual_ns = _gen_total_ns - _accounted
                if _residual_ns < 0:
                    _residual_ns = 0
                r = telemetry._reading
                # Pre-driver, per-query fixed costs (measured in execute_native's
                # body, outside the generator span above).
                r["time_engine_compile"] = _compile_ns
                r["time_engine_footer_fetch"] = _footer_fetch_ns
                r["time_engine_pool_create"] = _pool_create_ns
                r["time_engine_generator_total"] = _gen_total_ns
                r["time_engine_submit"] = _submit_ns
                r["time_engine_first_morsel"] = _first_morsel_ns
                r["time_engine_queue_wait"] = _queue_wait_ns
                r["time_engine_consumer_downstream"] = _consumer_ns
                r["time_engine_teardown_done_wait"] = _done_wait_ns
                r["time_engine_teardown_harvest"] = _harvest_ns
                r["time_engine_teardown_shutdown"] = _shutdown_ns
                r["time_engine_teardown_close_scans"] = _close_scans_ns
                r["time_engine_residual"] = _residual_ns

            # Terminal error (if any) is raised on THIS consumer thread — the
            # legitimate result-marshaling edge — built from the native errslot the
            # driver populated before it finished the queue. build_terminal_exc prefers
            # a scan's stashed rich exception, else a RuntimeError from code+msg.
            _terminal_exc = build_terminal_exc(nplan, errslot)
            if _terminal_exc is not None:
                raise _terminal_exc

    return generator(), ResultType.TABULAR
