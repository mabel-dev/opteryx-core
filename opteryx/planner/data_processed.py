# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""The `data_processed` meter — the quantity DATA_PROCESSED_BYTES bills on.

COMMERCIAL DEFINITION (product owner, 2026-08-24): the customer pays for the
LOGICAL UNCOMPRESSED BYTES ENTERING THE SYSTEM. A zstd-compressed column bills
its uncompressed bytes; a dictionary-encoded column bills the equivalent DENSE
bytes. Encoding is the engine's business, not the customer's.

That definition rules out both numbers this meter used to carry:

  * `bytes_fetched` (rugo's IO pipeline, `io_pipeline.hpp`) is COMPRESSED bytes
    measured at transfer. It is the right number for diagnosing IO and the
    wrong one for an invoice — it differs from the definition by the whole
    compression ratio.
  * the parquet footer's `total_uncompressed_size` is the decompressed size of
    the ENCODED pages. It fixes the compression half and leaves the dictionary
    half broken: a dict-encoded column reports its dictionary page plus its
    bit-packed indices, which is nowhere near its dense size. It is not even a
    bound — a PLAIN-encoded string column carries a 4-byte length per value and
    reports ABOVE dense.

A column with neither a fixed width nor ANALYZE'd string stats still falls back
to that footer figure (see ColumnStats::total_bytes), so ANALYZE is what
makes a variable-width column's billing figure correct rather than approximate.

So the meter is computed here instead, at PLAN TIME, from the per-column dense
widths the estimator already derives (`ColumnStats::total_bytes`, whose
source order is dense-first precisely so this can read it).

WHY PLAN TIME. jobs.opteryx enforces usage limits at submit time and must
charge the same number this bills, or enforcement and invoicing diverge (see
jobs.opteryx docs/design/billing-enforcement.md). A runtime meter cannot be
quoted before the query runs, so the two would be different quantities by
construction. Emitting the plan-time figure makes them ONE number. It also
means a query that is abandoned mid-stream still bills — the work was
committed when the plan was accepted.

The cost of that choice, stated plainly: run-time reductions the plan cannot
see are still billed. Skene row-group skipping is decided by the Source at run
time, and dynamic filters narrow nothing at plan time. The customer is charged
for those rows. Plan-time file/manifest pruning IS reflected, because the
pruned Manifest is what the scan carries by then.

WHAT IS COUNTED. Per Scan, the pre-filter relation: its base statistics
(src/cpp/planner/statistics_refresh.hpp `scan_base_statistics`: rows after
manifest pruning, before any predicate) summed over the columns the
query REFERENCES — the projection plus any column a pushed predicate reads.
Nothing else in the plan contributes: bytes materialised by a join, an
aggregate or a sort are work the engine does, not data entering the system.


READ_* FUNCTIONS (architect, 2026-12-27) read the customer's own files, with no
manifest to size them, so the binder measures them (binder/read_sizes.py):

  * READ_JSONL and READ_CSV bill the WHOLE uncompressed text of every file,
    whichever columns are referenced: the text has to be read to find any of
    them. A plain file's size is exact. A compressed file's is not known until
    it is decompressed, so its compressed size is scaled by the ratio of the
    first chunk of the first such file, which planning decompresses anyway:
    exact for one file that fits in the chunk, otherwise an ESTIMATE.
  * READ_PARQUET bills the referenced columns as a Scan does, from every file's
    footer. A path taken out of a VARIANT bills the VARIANT column.
  * READ_ORC, READ_AVRO and READ_VORTEX bill the referenced columns, from the
    first file scaled to the size of all the files. ORC states the bytes of its
    strings. What a file does not state - ORC's arrays and nested columns, and
    every variable-width column of Avro and Vortex - planning finds by decoding
    the first file's first rows and scaling up (architect, 2026-12-27): exact
    for a file of up to 65,536 rows (in ORC, of one stripe), otherwise an
    ESTIMATE.

NOT READ, and deliberately:
  * the other FunctionDatasets (VALUES, FAKE, GENERATE_SERIES, UNNEST) — generated
    in-process, nothing enters from storage. Reads zero (it is still BILLED —
    see below). These operators used to add their materialised in-memory size
    to the same counter, mixing a second quantity into it.
  * `$one_row` — the one-row stand-in the planner substitutes for a statement
    with no FROM clause (`SELECT 1`) and for a statistics-only answer
    (`SELECT COUNT(*)` served from the manifest). Nothing is read to produce
    it, so it reads zero; it is a dataset the plan scans, so it is BILLED.
  * a scalar subquery answered from the manifest while planning
    (ScalarSubqueryFoldStrategy) - its scan is gone from the plan, so it reads
    zero, and it is BILLED and listed in the relations like `$one_row`.
  * the row address columns a scan computes - `$row_id`, and the `$file` and
    `$ordinal` UPDATE, DELETE, MERGE and OPTIMIZE address rows by
    (constants/row_identity.py). They are positions the scan counts out, not
    data in any file, so sorting or filtering on one adds nothing: only the
    stored columns read beside it count.
  * a Scan with no files left: every file pruned away, or a relation holding
    none. The optimizer's statistics never state zero rows (they assume a
    million instead, so a join above is not estimated away); that is an
    estimate, not a reading, and must not be metered. It is still a dataset the
    query names, so it is BILLED the minimum.
  * a column with no size signal at all (variable-width, no ANALYZE, no
    manifest size). It contributes nothing rather than a fabricated width; the
    scan's other columns still count.

Virtual datasets that ARE relations the user named ($planets, $satellites,
$missions) DO count. They are datasets with rows and columns that the query
reads, and the fact that the bytes come from process memory rather than a
bucket is an implementation detail of where we keep them.

TWO FIGURES: READ AND BILLED (opteryx.app#588, 2026-12-02)
-----------------------------------------------------------
The per-query fee was retired on 2026-12-01; this floor replaces it. Every
query costs the platform something to run even when it reads nothing, so:

  * `read_bytes`    — the measurement above. What entered the system.
  * `billing_bytes` — what is CHARGED, and what every enforcement and
                      invoicing consumer reads. Kept under its existing name so
                      each of them (the billing event, the jobs estimate and
                      allowance check, usage settlement, the billing views)
                      receives the billed figure without a change.

The billed figure, per statement:

  * EXPLAIN, SHOW (every Show* statement) and SET bill ZERO. They plan or
    report; they do not run work on anyone's data. SHOW COLUMNS scans the
    relation it describes, and SHOW VARIABLES scans `$variables`, so this is
    decided by the STATEMENT TYPE, not by what the plan contains.
  * CREATE TABLE | COLLECTION ... CLONE bills ZERO (architect, 2026-12-31): making
    a clone is free, and from then on it is an ordinary dataset. Its statement
    type is an ordinary CREATE's, so this one is decided by the plan's clone step.
  * Otherwise each DISTINCT RELATION bills max(MINIMUM_BILLED_BYTES, the sum
    of its scans' read bytes), and each FunctionDataset bills
    max(MINIMUM_BILLED_BYTES, its read bytes). The minimum is per dataset, not per query and not
    per read (architect, 2026-12-16): a five-way join of five datasets bills
    at least five minimums, while a self-join, a self-UNION, a recursive CTE
    or a quantified graph pattern that reads one relation many times bills
    its minimum once and every further read at what it reads. This is the
    published rule, "a minimum of 10 MB for each dataset a query reads".
    `$one_row` is a dataset like any other here, which is what makes
    `SELECT 1` and a manifest-answered `COUNT(*)` cost the minimum.
  * The statement as a whole bills at least MINIMUM_BILLED_BYTES. A SELECT
    always has a scan or a generator, so this only moves DDL and DML whose
    plan has neither (CREATE VIEW, GRANT, DROP TABLE, ...).

The per-node billed figures sum to the node part of the statement's bill, so
EXPLAIN's per-scan `billed_bytes` still adds up to the query's: a relation's
first scan carries any top-up to its minimum, its other scans bill what they
read.

UNBILLED WORKSPACES
-------------------
A session may name workspaces whose data is free to read
(`opteryx.session(unbilled_workspaces=...)`). Which ones is a commercial
decision made by the service that opens the session; the engine only applies
it:

  * A Scan of a catalog dataset in one of those workspaces bills ZERO, with no
    per-dataset minimum. It still READS what it reads: `read_bytes` is a
    measurement, not a charge, and is unchanged.
  * The statement minimum still applies when anything else in the statement is
    billed, so a join of a free dataset with a private one bills the private
    side, and at least the minimum.
  * A statement whose every metered node is free bills ZERO.

Only a scan whose connector carries a resolved workspace can be free.
`$one_row`, virtual datasets and generated rows name no workspace and are
billed as above, so a statistics-only answer (`$one_row` standing in for the
scan) bills the minimum even over a free dataset.
"""

from typing import Iterable
from typing import Optional

from opteryx.constants.row_identity import ROW_ID
from opteryx.constants.row_identity import ROW_IDENTITY_COLUMNS
from opteryx.expression import NodeType
from opteryx.expression import get_all_nodes_of_type
from opteryx.planner.logical_planner import LogicalPlan
from opteryx.planner.logical_planner import LogicalPlanStepType

__all__ = [
    "MINIMUM_BILLED_BYTES",
    "data_processed_by_scan",
    "is_unbilled_statement",
    "iter_scan_nodes",
    "measure_data_processed",
    "plan_relations",
    "record_data_processed",
]


# The least any billed dataset (and any billed statement) is charged: 10 MB,
# decimal like the GB the rate card prices in. In line with other platforms'
# per-query and per-table minimums.
MINIMUM_BILLED_BYTES = 10_000_000

# The planner's one-row stand-in for a statement with no FROM clause, and for a
# statistics-only answer. Nothing is read to produce it.
_ONE_ROW = "$one_row"

# Statements that bill nothing. Matched on the parsed statement's type (the
# AST's top-level key), plus every type starting "Show".
_UNBILLED_STATEMENTS = frozenset({"Explain", "ExplainTable", "Set", "Use"})

# Columns a scan computes rather than reads. They are in a Scan's schema only when
# the binder recorded `row_identity_files` on it; without that, a column of one of
# these names is a stored one, and is read.
_ROW_ADDRESS_COLUMNS = ROW_IDENTITY_COLUMNS + (ROW_ID,)

_UNBILLED_NODE_TYPES = frozenset(
    {
        LogicalPlanStepType.Explain,
        LogicalPlanStepType.CloneRelation,
        LogicalPlanStepType.CloneCollection,
    }
)
_METERED_NODE_TYPES = frozenset({LogicalPlanStepType.Scan, LogicalPlanStepType.FunctionDataset})


def is_unbilled_statement(statement_type: Optional[str]) -> bool:
    """True for a statement that bills zero: EXPLAIN, any SHOW, SET.

    `None` (a caller-supplied logical plan with no SQL, e.g. OData) is a query
    and is billed.
    """
    if not statement_type:
        return False
    return statement_type in _UNBILLED_STATEMENTS or statement_type.startswith("Show")


def _is_unbilled_plan(plan: LogicalPlan) -> bool:
    """A plan that bills zero because of a step in it: EXPLAIN, for a caller that has no
    statement type (a logical plan submitted without SQL), and CLONE, whose statement type
    is the CREATE it is spelled with."""
    return any(node.node_type in _UNBILLED_NODE_TYPES for _, node in plan.nodes(True))


def _function_bytes(node) -> int:
    """Logical bytes a FunctionDataset reads: a READ_*'s files, else nothing."""
    if node.whole_file_bytes is not None:
        return node.whole_file_bytes
    if node.column_bytes is None:
        return 0
    paths = node.parquet_physical_by_identity or {}
    referenced = list(node.columns or ()) + get_all_nodes_of_type(
        list(node.predicates or ()), (NodeType.IDENTIFIER,)
    )
    # A path pushed into a VARIANT is a column of its own, named `<column>-><path>`.
    names = {
        paths[c.schema_column.identity].split("->", 1)[0]
        if c.schema_column.identity in paths
        else c.schema_column.name
        for c in referenced
    }
    return sum(node.column_bytes.get(name, 0) for name in names)


def _scan_bytes(node, plan_context) -> int:
    """Dense logical bytes read by one metered node. For a Scan: its base statistics (the
    query's memo, shared with the statistics refresh) summed over the columns
    with a known size. A column with no signal contributes nothing — see the
    module docstring; it is not an excuse to abandon the whole scan, and it is
    not a licence to invent a width. Row address columns are computed by the
    scan, not read, and are left out."""
    if node.node_type == LogicalPlanStepType.FunctionDataset:
        return _function_bytes(node)
    if node.relation == _ONE_ROW:
        return 0
    # No files is nothing to read. Asked of the file list, not the record count: a
    # manifest may carry 0 for a count nobody took (READ_* over a file).
    if node.manifest is not None and node.manifest.get_file_count() == 0:
        return 0
    computed = () if node.row_identity_files is None else _ROW_ADDRESS_COLUMNS
    # So is a path pushed into a VARIANT: the scan computes it from the column it reads,
    # which is read - and billed, as _function_bytes bills it - though the query no
    # longer names it.
    paths = node.parquet_physical_by_identity or {}
    computed += tuple(c.name for c in node.schema.columns if c.identity in paths)
    sources = tuple({spec.split("->", 1)[0] for spec in paths.values()})
    return plan_context.statistics.scan_read_bytes(node, computed, sources)


def normalise_workspaces(workspaces: Optional[Iterable[str]]) -> frozenset:
    """The unbilled-workspace set as the meter compares it: lower-cased names.

    Workspace names are case-insensitive identifiers and a connector reports
    the RESOLVED name, so both sides are compared lower-cased.
    """
    if not workspaces:
        return frozenset()
    return frozenset(w.lower() for w in workspaces if w)


def _scan_workspace(node) -> Optional[str]:
    """The workspace a Scan read, lower-cased, or None when it read none.

    Only a catalog-backed connector carries a resolved workspace. Every other
    source - a file, a virtual dataset, `$one_row`, a FunctionDataset - has no
    workspace and so can never be unbilled.
    """
    if getattr(node, "relation", None) == _ONE_ROW:
        return None
    workspace = getattr(getattr(node, "connector", None), "workspace", None)
    return workspace.lower() if isinstance(workspace, str) and workspace else None


def _is_unbilled_node(node, unbilled_workspaces: frozenset) -> bool:
    return bool(unbilled_workspaces) and _scan_workspace(node) in unbilled_workspaces


def _billed_bytes(node, read: int, unbilled_workspaces: frozenset = frozenset()) -> int:
    """What one metered node bills: zero for a scan of an unbilled workspace,
    otherwise the larger of its read bytes and the minimum."""
    if _is_unbilled_node(node, unbilled_workspaces):
        return 0
    return max(MINIMUM_BILLED_BYTES, read)


def _iter_nodes(plan: LogicalPlan, shared_ctes: Optional[dict], node_types):
    """Every node of `node_types` this plan runs, once each.

    `shared_ctes` is the plan's materialized-CTE bodies. Their nodes are NOT in
    the main graph — the body executes once off to the side — so they must be
    walked explicitly or a CTE over a large table bills nothing. Yielded once
    each, which is also how often they run, however many refs point at them.

    Yields nothing for an EXPLAIN. It plans the query and then describes it:
    nothing is read, nothing is billed, and nothing is recorded as having been
    touched. Checked on the whole forest rather than the exit point alone —
    Explain sits ABOVE Exit, so an exit-point test would miss it.
    """
    from opteryx.planner.relation_resolver import iter_plan_forest

    for _, node in plan.nodes(True):
        if node.node_type == LogicalPlanStepType.Explain:
            return

    seen_plans: set = set()

    def _walk(one_plan):
        # iter_plan_forest covers plans embedded in node properties (expression
        # subqueries hold whole plans off to the side) and dedupes by object
        # identity — one expression object is routinely reachable from several
        # nodes, and counting its plan twice would double-bill it.
        for sub_plan in iter_plan_forest(one_plan):
            if id(sub_plan) in seen_plans:
                continue
            seen_plans.add(id(sub_plan))
            for _, node in sub_plan.nodes(True):
                if node.node_type in node_types:
                    yield node

    yield from _walk(plan)
    for body in (shared_ctes or {}).values():
        if isinstance(body, LogicalPlan):
            yield from _walk(body)


def iter_scan_nodes(plan: LogicalPlan, shared_ctes: Optional[dict] = None):
    """Every Scan node this plan reads, once each.

    The traversal both the meter and `plan_relations` run on (the meter also
    walks FunctionDataset nodes, which name no relation). They MUST see the
    same scans: a bill that counts a CTE body and a relation list that does
    not (or the reverse) describes two different queries, and whichever
    consumer joins them later has no way to tell which is wrong. Sharing the
    walk makes that class of disagreement unrepresentable rather than merely
    unlikely.

    Includes the scans of subqueries answered from the manifest at plan time
    (`_folded_scans`): gone from the plan, still datasets the query read.
    """
    yield from _iter_nodes(plan, shared_ctes, (LogicalPlanStepType.Scan,))
    yield from _folded_scans(plan)


def _folded_scans(plan: LogicalPlan) -> list:
    """Scans ScalarSubqueryFoldStrategy answered from the manifest. Each read
    nothing and bills the minimum, like the `$one_row` a direct statistics-only
    answer leaves (docs/WATERMARK_PLAN_TIME_FOLD_DESIGN.md D9). None for an
    EXPLAIN, which touches nothing."""
    if _is_unbilled_plan(plan):
        return []
    return plan.plan_context.folded_scans


def _scan_relation(node) -> Optional[str]:
    """The name a Scan node read, as a consumer outside the engine can use it.

    For a catalog-backed scan that is `workspace.collection.dataset` — assembled
    from the connector rather than from `node.relation`, because what the user
    typed may be unqualified (the workspace comes from the session, not the
    statement) and an unqualified name cannot be joined back to a catalog
    entry. The connector holds the resolved workspace and the catalog-relative
    identifier, which are exactly the two halves of the identifier
    `catalog.load_dataset()` takes.

    Every other connector yields `node.relation` as bound: lower-cased, and
    whatever the user named. Their `dataset` attribute is a filesystem path by
    then, not an identifier, so it is deliberately not used.

    `$one_row` yields None. It is the planner's one-row stand-in for a
    statement with no FROM clause, not a relation anyone named.
    """
    relation = node.relation
    if not relation or relation == _ONE_ROW:
        return None

    connector = node.connector
    workspace = getattr(connector, "workspace", None)
    dataset = getattr(connector, "dataset", None)
    if workspace and dataset:
        return f"{workspace}.{dataset}"
    return str(relation)


def plan_relations(plan: LogicalPlan, shared_ctes: Optional[dict] = None) -> list:
    """The relations this plan reads, sorted, deduplicated.

    Recorded so that consumers of the billing event can attribute a query to
    the things it touched without re-binding the SQL. That question has exactly
    one correct answer and the engine already knows it here; recovering it
    downstream would mean a second implementation of name resolution that can
    disagree with this one.

    Sorted because the list is compared and grouped downstream, and a set's
    iteration order would make two identical queries produce two different
    payloads. Deduplicated because a self-join reads one relation, twice — the
    count of scans is a plan property, not a usage fact.
    """
    return sorted(
        {
            name
            for name in (
                _scan_relation(node) for node in iter_scan_nodes(plan, shared_ctes)
            )
            if name
        }
    )


def _meter_nodes(
    plan: LogicalPlan, shared_ctes: Optional[dict], unbilled_workspaces: frozenset = frozenset()
):
    """(node, read, billed, free) for every metered node: each Scan and
    FunctionDataset. `free` is True for a scan of an unbilled workspace.

    The minimum is per distinct relation: the scans of one relation share it,
    and its first scan carries the top-up. A node naming no relation
    (`$one_row`, a FunctionDataset) is a dataset of its own."""
    metered = [
        (node, read, _scan_relation(node) if node.node_type == LogicalPlanStepType.Scan else None)
        for node, read in [
            (node, _scan_bytes(node, plan.plan_context))
            for node in _iter_nodes(plan, shared_ctes, _METERED_NODE_TYPES)
        ]
        + [(node, 0) for node in _folded_scans(plan)]
    ]

    relation_reads: dict = {}
    for _, read, relation in metered:
        if relation is not None:
            relation_reads[relation] = relation_reads.get(relation, 0) + read

    for node, read, relation in metered:
        free = _is_unbilled_node(node, unbilled_workspaces)
        if relation is None:
            billed = _billed_bytes(node, read, unbilled_workspaces)
        elif relation in relation_reads:
            total = relation_reads.pop(relation)
            billed = _billed_bytes(node, total, unbilled_workspaces) - (0 if free else total - read)
        else:
            billed = 0 if free else read
        yield node, read, billed, free


def data_processed_by_scan(
    plan: LogicalPlan,
    shared_ctes: Optional[dict] = None,
    unbilled_workspaces: Optional[Iterable[str]] = None,
) -> dict:
    """`{node.uuid: (read_bytes, billed_bytes)}` for every metered node.

    Same walk and same per-node figures `measure_data_processed` sums — keyed
    by `node.uuid`, which `create_physical_plan` copies from the logical node
    onto the compiled operator. That shared key is what lets a consumer keyed
    by the physical plan (e.g. `plan_telemetry.py`) look up the SAME number the
    bill was computed from, rather than a second, disagreeing estimate.

    NOT `node.identity`: an identity is minted by the OPERATOR's constructor,
    so a logical node has none, and this walk runs on the final LOGICAL plan —
    before physical planning. `uuid` is minted with the logical node and
    carried forward, so it exists at both ends of the join.

    One entry per NODE, so two scans of the same relation (the legs of a
    self-UNION) keep their own entries — each is a separate node, and each is
    what EXPLAIN draws.
    """
    unbilled = normalise_workspaces(unbilled_workspaces)
    return {
        node.uuid: (read, billed)
        for node, read, billed, _ in _meter_nodes(plan, shared_ctes, unbilled)
    }


def measure_data_processed(
    plan: LogicalPlan,
    shared_ctes: Optional[dict] = None,
    statement_type: Optional[str] = None,
    unbilled_workspaces: Optional[Iterable[str]] = None,
) -> tuple:
    """`(read_bytes, billed_bytes)` for one planned statement.

    Call on the FINAL optimized logical plan: manifest pruning, projection
    pushdown and predicate pushdown all change the answer, and all of them run
    inside the optimizer.

    Each scan's base statistics come from the query's memo
    (`PlanContext.statistics`), so this walk is effectively free when the
    optimizer has already costed the same scans.

    Summed over every node the walk yields, NOT over a dict keyed by node — two
    Scan nodes can legitimately read the same relation (each leg of a
    self-UNION), and each read is billed; only the minimum is shared.

    `unbilled_workspaces` makes scans of those workspaces free; a statement
    whose every metered node is free bills zero (see the module docstring).
    """
    unbilled = normalise_workspaces(unbilled_workspaces)
    read = 0
    billed = 0
    metered = 0
    free = 0
    for _, node_read, node_billed, node_free in _meter_nodes(plan, shared_ctes, unbilled):
        read += node_read
        billed += node_billed
        metered += 1
        free += node_free
    if is_unbilled_statement(statement_type) or _is_unbilled_plan(plan):
        return int(read), 0
    if metered and free == metered:
        return int(read), 0
    return int(read), int(max(MINIMUM_BILLED_BYTES, billed))


def record_data_processed(
    telemetry,
    plan: LogicalPlan,
    shared_ctes: Optional[dict] = None,
    statement_type: Optional[str] = None,
    unbilled_workspaces: Optional[Iterable[str]] = None,
) -> None:
    """Record one planned statement's meter readings on `telemetry`.

    The planner calls this once per statement, on the final logical plan. Kept
    here rather than in the (compiled) planner so a change to what is billed is
    a change to this file alone.

    `billing_bytes` and `read_bytes` are INCREASED, not assigned: a
    semicolon-separated batch plans each statement through here and the session
    emits one DATA_PROCESSED_BYTES event for the batch. The per-node maps and
    the relation list describe the plan, and follow the existing conventions
    (per-node maps are the last statement's; relations are unioned).
    """
    read, billed = measure_data_processed(plan, shared_ctes, statement_type, unbilled_workspaces)
    telemetry.increase("read_bytes", read)
    telemetry.increase("billing_bytes", billed)

    by_node = data_processed_by_scan(plan, shared_ctes, unbilled_workspaces)
    unbilled = is_unbilled_statement(statement_type) or _is_unbilled_plan(plan)
    telemetry._reading["read_bytes_by_scan"] = {uuid: r for uuid, (r, _) in by_node.items()}
    telemetry._reading["billing_bytes_by_scan"] = {
        uuid: (0 if unbilled else b) for uuid, (_, b) in by_node.items()
    }
    telemetry.add_relations(plan_relations(plan, shared_ctes))
