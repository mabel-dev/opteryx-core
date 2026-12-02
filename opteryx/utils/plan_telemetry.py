from opteryx.models import PhysicalPlan
from opteryx.compiled.structures.plan_steps import steps_with
from opteryx.operators.catalog import OperatorCategory, get_registry


def _get_logical_node_type(node):
    # Helper function to get logical node type using catalog category or name heuristics
    try:
        # First, try to use catalog metadata for reliable type detection
        registry = get_registry()
        metadata = registry.get_by_kind(node.kind)
        if metadata:
            # Some operators share the SET_OP category but represent
            # different logical relations. Distinct is semantically an
            # aggregate-style deduplication, not a union.
            if metadata.name == "Distinct":
                return "AggregateRel"
            if metadata.name == "Union":
                return "UnionRel"
            category = metadata.category
            category_map = {
                OperatorCategory.SCAN: "ReadRel",
                OperatorCategory.JOIN: "JoinRel",
                OperatorCategory.AGGREGATE: "AggregateRel",
                OperatorCategory.PROJECT: "ProjectRel",
                OperatorCategory.FILTER: "FilterRel",
                OperatorCategory.LIMIT: "LimitRel",
                OperatorCategory.SORT: "SortRel",
                OperatorCategory.SET_OP: "SetRel",
                OperatorCategory.DDL: "DDLRel",
                OperatorCategory.IO: "IRel",
            }
            return category_map.get(category)

        # Fall back to name-based heuristics for operators not in catalog
        if node.is_scan:
            return "ReadRel"
        if node.is_join:
            return "JoinRel"

        candidate = node.name or node.node_type
        if candidate is None:
            return None
        s = str(candidate).lower()
        if "aggregate" in s or "group" in s or "distinct" in s:
            return "AggregateRel"
        if "project" in s or "projection" in s:
            return "ProjectRel"
        if "filter" in s or "where" in s:
            return "FilterRel"
        if "limit" in s:
            return "LimitRel"
        if "sort" in s or "order" in s:
            return "SortRel"
        if "union" in s:
            return "UnionRel"
        if "exit" in s:
            return "ExitRel"
        # default: title-case the candidate and append Rel
        token = str(candidate)
        token = token.replace(" ", "_").replace("-", "_")
        token = token[0].upper() + token[1:] if token else token
        return f"{token}Rel"
    except (AttributeError, ValueError, TypeError):
        return None


def _node_predicates(node):
    """The filter terms a node applies, one entry per ANDed term.

    The two node kinds that filter store it differently: a read node carries
    pushed-down predicates in `predicates`, already split into terms by the
    planner, while a FILTER carries a single expression tree (its step's
    `condition`) that may itself be a conjunction. Splitting the latter with the
    planner's own splitter — rather than a second implementation here — means
    both arrive downstream in the same shape, and a nested `(a AND b)` is
    unwrapped the way the planner unwraps it.
    """
    if node.kind == "FilterNode":
        return _split_conjuncts(node.step.condition)
    predicates = _reader_predicates(node)
    if predicates:
        return list(predicates)
    return []


def _reader_predicates(node):
    """A read node's pushed-down predicates, or None for any other node.

    Read from the node's Scan / FunctionDataset step, which is where the reader
    copies them from. A NullReaderNode keeps none of its own, so its step's are
    not reported.
    """
    if (
        node.is_scan
        and node.kind != "NullReaderNode"
        and node.step.node_type in steps_with("predicates")
    ):
        return node.step.predicates
    return None


def _split_conjuncts(expression):
    """One entry per ANDed term of an expression tree, or [] for None.

    Shared by the FILTER's `filter` and a join's `on`: both arrive as a single
    tree that may itself be a conjunction, and both should reach a consumer as
    the terms they are made of.
    """
    if expression is None:
        return []
    try:
        from opteryx.expression import NodeType
        from opteryx.planner.optimizer.strategies.split_conjunctive_predicates import (
            _inner_split,
        )

        # NodeType.DNF is, despite the name, this engine's n-ary AND — its
        # `parameters` ARE the conjuncts (see expression/__init__.pyx), and
        # it's the shape a multi-term WHERE actually reaches the physical
        # FILTER in. An OR keeps its own node type and is deliberately left
        # whole: it is one term, and splitting it would misrepresent a
        # disjunction as a conjunction.
        if expression.node_type == NodeType.DNF:
            return list(expression.parameters or [expression])
        return _inner_split(expression)
    except Exception:  # pragma: no cover - never let telemetry break the query
        # Unsplit is still correct, just one long term instead of several.
        return [expression]


def _join_condition(node):
    """A join's equality terms, one entry per ANDed term.

    `on` is the condition as written and is the truth when present. Joins the
    planner builds from column lists instead (an inner join lowered from USING,
    or rewritten by the optimizer) carry no `on`, so the keys are paired back
    up positionally — `left_columns[i]` is joined to `right_columns[i]` by
    construction, which is the same pairing the compiler hashes on.
    """
    from opteryx.expression import format_expression

    # A CROSS JOIN UNNEST has one input and no condition.
    if node.kind == "UnnestJoinNode":
        return []
    step = node.step
    terms = _format_expressions(_split_conjuncts(step.on))
    if terms:
        return terms
    # A cross join has no key columns to pair.
    if node.kind == "CrossJoinNode":
        return []

    left = list(step.left_columns or [])
    right = list(step.right_columns or [])
    if not left or len(left) != len(right):
        return []
    return [
        f"{format_expression(l)} = {format_expression(r)}" for l, r in zip(left, right)
    ]


# Which input leg each join materialises, mirroring _compile_join's own rules
# (managers/execution/compiler.py). A consumer cannot derive this: the leg
# labels are on the edges, but the INNER-vs-everything-else rule and the
# JoinAlgorithmStrategy swap that flips SEMI/ANTI live here, in plan-land.
# Absent for any join shape not listed — an unknown build side is better said
# by silence than by a guess, since naming the wrong leg inverts the reading.
def _join_legs(node):
    """(build_leg, probe_leg) as "left"/"right", or None when not determined."""
    kind = node.kind
    join_type = str(node.join_type or "")

    # ASOF and band joins sort and materialise the LEFT leg; a cross join
    # builds the RIGHT one (the scalar side).
    if kind in ("AsofJoinNode", "BandJoinNode"):
        return "left", "right"
    if join_type == "cross":
        return "right", "left"
    if join_type in ("inner", "inner not-distinct"):
        return "left", "right"
    # SEMI / ANTI normally build the right leg like every other filtering join,
    # but JoinAlgorithmStrategy can swap them to build the left instead — and
    # then the compiler runs a different pipeline shape entirely.
    if join_type in ("left semi", "left anti") and node.step.swap_build_side:
        return "left", "right"
    if join_type.startswith("left ") or join_type.endswith(" outer"):
        return "right", "left"
    return None


def _limit_of(node):
    """The row limit an operator reports: a LIMIT's (infinite when OFFSET-only),
    a sort & limit's, or a scan's pushed limit."""
    if node.kind == "LimitNode":
        return float("inf") if node.step.limit is None else node.step.limit
    if node.kind == "HeapSortNode":
        return -1 if node.step.limit is None else node.step.limit
    if node.is_scan and node.step.node_type in steps_with("limit"):
        return node.step.limit
    return None


def _format_expressions(expressions):
    """Render a node's expression list, one entry per expression.

    Used for every list a node exposes — a read node's pushed-down predicate
    terms, an aggregate's functions and its grouping keys. Emitted as a list
    rather than a pre-joined string because the entries ARE the structure,
    and a consumer can't recover them from a joined string: " AND " also
    appears inside string literals and BETWEEN, and a comma appears inside
    any two-argument function call. A reader wanting one line can always
    join them; a reader wanting one entry per row can only do that if they
    arrive separately.
    """
    from opteryx.expression import format_expression

    parts = []
    for expression in expressions:
        rendered = str(format_expression(expression)).strip()
        if rendered:
            parts.append(rendered)
    return parts


def _describe_columns(node):
    """Per-column name/type/pass-through detail for a Project node.

    ``config`` already carries these names, but only as one comma-joined
    string — a consumer can't recover a column's type from it, and a name
    that itself contains a comma (a two-argument function call, say) can't
    even be split back out reliably. This emits the same list structurally,
    with the resolved type the binder attached to each column.

    Two kinds of column are described, because a Project emits both:

    * the projection — the query's output row;
    * ``passthrough_columns`` — computed and emitted for a consumer above
      (ORDER BY, HAVING), then dropped at the Exit node. They are part of
      what this operator produces, so counting only the projection
      understates its work; they are flagged rather than silently merged so
      a reader can tell which columns survive into the result.

    ``hoisted_columns`` are deliberately excluded: those are computed for
    this node's own internal use and never emitted at all.

    Pass-through columns are read from the Project step, because the node's
    `columns` deliberately hold only the output projection.
    """
    from opteryx.expression import format_expression

    projection = list(node.columns)
    passthrough = []
    if node.kind == "ProjectionNode":
        passthrough = list(node.step.passthrough_columns or [])
    if not projection and not passthrough:
        return []

    details = []
    for column, is_passthrough in [(c, False) for c in projection] + [
        (c, True) for c in passthrough
    ]:
        name = str(format_expression(column))
        detail = {"name": name, "passthrough": is_passthrough}
        # `column_type` is the attribute on both SchemaColumn (a plain
        # identifier) and ExpressionColumn (a computed column), and its str()
        # is the display form a reader expects — "VARCHAR", or a fully
        # parameterised "DECIMAL(22, 1)".
        schema_column = column.schema_column
        column_type = schema_column.column_type if schema_column is not None else None
        if column_type is not None:
            detail["type"] = str(column_type)
        details.append(detail)
    return details


# Exact, architect-specified display label per operator CLASS — distinct from
# _get_logical_node_type's coarse category bucket, which can't tell a Parquet
# scan from a function scan, or a hashed group-by from a plain aggregate.
_OPERATOR_LABELS = {
    "ParquetReadNode": "TABLE SCAN",
    "ReaderNode": "SCAN",
    "NullReaderNode": "SCAN",
    "CsvReadNode": "CSV SCAN",
    "JsonlReadNode": "JSONL SCAN",
    "AvroReadNode": "AVRO SCAN",
    "OrcReadNode": "ORC SCAN",
    "SkeneReadNode": "SKENE SCAN",
    "PostgresReadNode": "POSTGRES SCAN",
    "FunctionDatasetNode": "FUNCTION SCAN",
    # A multiply-referenced CTE is materialized once and read back by one of
    # these per reference (see cte_ref.pyx). It is registered in the SCAN
    # category, so without a label of its own it reported as a bare "SCAN" —
    # indistinguishable from reading a table, which is the one thing it is
    # not. A CTE referenced once never reaches here: the planner inlines it,
    # and the read that remains is the real relation's.
    "CteRefNode": "CTE SCAN",
    "FilterNode": "FILTER",
    "ProjectionNode": "PROJECT",
    "WindowNode": "WINDOW",
    # "AGGREGATE", not "HASHED AGGREGATE": hashed is how this operator groups,
    # not what it does, and it is the only grouped aggregate there is — so the
    # qualifier distinguished it from nothing while reading as jargon.
    "GroupedAggregateHashedNode": "AGGREGATE",
    "UngroupedAggregateNode": "UNGROUPED AGGREGATE",
    "DistinctNode": "DISTINCT",
    "SortNode": "SORT",
    # A heap sort IS a top-N — it exists only because a LIMIT sits above an
    # ORDER BY. Naming both halves says what the operator did; "heap" named
    # the data structure it used to do it.
    "HeapSortNode": "SORT & LIMIT",
    "LimitNode": "LIMIT",
    # The join KIND is what a reader needs ("is this the inner join I wrote?");
    # hashing is the strategy, and the only one this operator has.
    "DrakenInnerJoinNode": "INNER JOIN",
    "NestedLoopJoinNode": "THETA JOIN",
    "AsofJoinNode": "ASOF JOIN",
    "CrossJoinNode": "CROSS JOIN",
    "UnnestJoinNode": "UNNEST JOIN",
    "ExitNode": "EXIT",
}

# OuterJoinNode/FilterJoinNode carry their variant in a dynamic self.join_type
# instead of a fixed class-level one — spelled out to match the parenthetical
# convention (e.g. "OUTER JOIN (LEFT OUTER)", "FILTER JOIN (LEFT ANTI NULL-AWARE)").
_OUTER_JOIN_DIRECTIONS = {
    "left outer": "LEFT OUTER",
    "right outer": "RIGHT OUTER",
    "full outer": "FULL OUTER",
}
_FILTER_JOIN_DIRECTIONS = {
    "left semi": "LEFT SEMI",
    "left anti": "LEFT ANTI",
    "left anti null-aware": "LEFT ANTI NULL-AWARE",
    "left semi not-distinct": "LEFT SEMI (NULL=NULL)",
    "left anti not-distinct": "LEFT ANTI (NULL=NULL)",
}
_EXISTENCE_JOIN_DIRECTIONS = {
    "left existence": "EXISTS",
    "left existence anti": "NOT EXISTS",
}


def _get_operator_label(node):
    class_name = node.kind
    if class_name == "OuterJoinNode":
        direction = _OUTER_JOIN_DIRECTIONS.get(node.join_type, node.join_type)
        return f"OUTER JOIN ({direction})"
    if class_name == "FilterJoinNode":
        direction = _FILTER_JOIN_DIRECTIONS.get(node.join_type, node.join_type)
        return f"FILTER JOIN ({direction})"
    if class_name == "ExistenceJoinNode":
        direction = _EXISTENCE_JOIN_DIRECTIONS.get(node.join_type, node.join_type)
        return f"EXISTENCE JOIN ({direction})"
    if class_name == "DrakenInnerJoinNode" and node.join_type == "inner not-distinct":
        return "INNER JOIN (NULL=NULL)"
    return _OPERATOR_LABELS.get(class_name)


def collect_plan_telemetry(plan: PhysicalPlan) -> dict:
    """Build the per-node stats (keyed by node UID) and edge list for a plan.

    This is the definitive per-node/edge record: native op stats overlaid onto
    the plan-node identity, harvested after the run. As a side effect it
    populates ``node.telemetry.operations`` and the shared ``telemetry.edges``
    list — the structured source consumers read.

    Returns ``node_stats_by_nid`` for callers that read the per-node numbers
    directly (EXPLAIN ANALYZE's TEXT tree, the benchmark harnesses).
    """

    def get_node_stats(plan: PhysicalPlan):
        stats = []
        for nid, node in plan.nodes(True):
            if node.is_not_explained:
                continue
            node_stat = {
                "identity": node.identity,
                "records_in": node.records_in,
                "bytes_in": node.bytes_in,
                "records_out": node.records_out,
                "bytes_out": node.bytes_out,
                "calls": node.calls,
            }
            # Add sensor readings from the node
            sensors = node.sensors()
            node_stat.update(sensors)

            # Native-engine per-operator telemetry, harvested after the run and keyed by
            # plan-node identity (execute_native). The plan-node Python objects never
            # execute on the native path — the C++ Engine does — so their own counters
            # stay zero; overlay the real readings here.
            native_stats = node.telemetry._reading.get("native_op_stats")
            if native_stats:
                native = native_stats.get(node.identity)
                if native:
                    node_stat.update(native)
                    # self_time == execution_time on the native path: the executor times
                    # each operator's own call (the recursive downstream forward is
                    # excluded), so there is no separate downstream component to subtract.
                    # execution_time/self_time are WALL time (may include a blocked wait,
                    # e.g. a scan's get_morsel() pull) summed across every dop worker
                    # thread — not comparable to time_taken_s. cpu_time_ms is the CPU
                    # actually consumed (CLOCK_THREAD_CPUTIME_ID), also thread-summed,
                    # which is near-zero for an operator that's mostly blocked waiting.
                    # Measured for EXPLAIN ANALYZE runs only (execute_native's
                    # measure_operator_cpu); absent, not 0, for every other query.
                    node_stat["self_time"] = native["execution_time"]
                    if "cpu_time" in native:
                        node_stat["cpu_time_ms"] = native["cpu_time"] / 1_000_000
                    # Degree of parallelism the node's pipeline ran at. A width, not
                    # a duration — never summed, and meaningful next to cpu_time_ms
                    # (cpu/wall against dop is what shows a parked pool).
                    node_stat["dop"] = native.get("dop", 0)
                    # Breaker cost — combine() + finalize(), the two Sink calls that
                    # run after the morsels stop. Until 2026-08-25 these were timed by
                    # nothing and their cost was attributable to no plan node at all.
                    # Reported as one `merge_time` because they are one question
                    # ("what did the breaker cost after the stream ended"); the split
                    # stays available in native_op_stats for anyone who needs it.
                    node_stat["combine_time"] = native.get("combine_time", 0)
                    node_stat["finalize_time"] = native.get("finalize_time", 0)
                    node_stat["merge_time"] = (
                        native.get("combine_time", 0) + native.get("finalize_time", 0)
                    )

            # Add telemetry-specific readings for reader nodes
            if node.is_scan:
                # These may already be present from sensors() (self.readings).
                # Only fall back to the connector-level telemetry object when
                # sensors() gave nothing, so a real reading is never clobbered
                # back to 0. Bytes are deliberately absent from this
                # fallback: the shared telemetry's only byte totals are query-wide
                # (`billing_bytes`, plan-time logical; `io_bytes_fetched`, compressed
                # IO), so neither can stand in for one node's bytes. Every scan node
                # records its own into readings.
                for _k in ("rows_read", "blobs_read", "columns_read"):
                    if not node_stat.get(_k):
                        node_stat[_k] = getattr(node.telemetry, _k, 0)
                # columns_read has no reading of its own — default to the READ
                # SET: the projection PLUS any column only a pushed predicate
                # names (native scans override it from scan_facts below, and
                # that is the same set they report). The projection alone is
                # not the read set — `SELECT COUNT(*) ... WHERE x = 1` projects
                # nothing and still decodes `x`, which reported as "0 columns
                # read" for a scan that read one.
                if not node_stat.get("columns_read"):
                    from opteryx.expression import NodeType
                    from opteryx.expression import get_all_nodes_of_type

                    read_set = {
                        col.schema_column.identity
                        for col in (node.columns or [])
                        if col.schema_column is not None
                    }
                    for predicate in _node_predicates(node):
                        for ident in get_all_nodes_of_type(
                            predicate, (NodeType.IDENTIFIER,)
                        ):
                            if ident.schema_column is not None:
                                read_set.add(ident.schema_column.identity)
                    if read_set:
                        node_stat["columns_read"] = len(read_set)

                # Native scan path: the C++ engine scanned, not the plan node.
                # Overlay the real values: plan-time facts (files/row-groups/columns)
                # harvested by identity, and rows/bytes from the native op-stat
                # counters already overlaid onto this row above.
                native_scan_facts = node.telemetry._reading.get("native_scan_facts")
                if native_scan_facts:
                    facts = native_scan_facts.get(node.identity)
                    if facts:
                        node_stat["files_read"] = facts["files_read"]
                        # A blob == a file for the parquet scan; mirror files_read.
                        node_stat["blobs_read"] = facts["files_read"]
                        node_stat["row_groups_read"] = facts["row_groups_read"]
                        node_stat["row_groups_pruned"] = facts["row_groups_pruned"]
                        # PLAN-TIME counts (native parquet scans), kept apart from the
                        # run-time row_groups_read / parquet_rows_before_filter: the
                        # row groups the plan scheduled after plan-time pruning, and
                        # their rows. Absent for scans that do not report them.
                        for key in ("row_groups_planned", "parquet_rows_planned"):
                            if key in facts:
                                node_stat[key] = facts[key]
                        # RUNTIME MIN/MAX JOIN FILTER: present only when a bound
                        # was wired to THIS scan, and then only its marginal
                        # share of `row_groups_pruned` (the plan-time correlated
                        # filter pushes range predicates onto the same scan, so
                        # one combined number would misattribute its work).
                        # Absent stays absent — "did not fire" is not "pruned 0".
                        if "row_groups_pruned_runtime" in facts:
                            node_stat["row_groups_pruned_runtime"] = facts[
                                "row_groups_pruned_runtime"
                            ]
                        # READ_AVRO prefilter: batches decoded two-pass / single-pass
                        # (native_avro_scan_source.hpp); ORC prefilter: rows its second
                        # pass decoded, stripes / row groups its statistics skipped
                        # (native_orc_scan_source.hpp). Present only when armed.
                        for key in ("avro_two_pass_batches", "avro_single_pass_batches", "orc_pass2_rows",
                                    "orc_stripes_pruned", "orc_row_groups_pruned", "orc_topn_kept_rows"):
                            if key in facts:
                                node_stat[key] = facts[key]
                        # TOP-N RUNTIME BOUNDARY: same contract — present only when
                        # a boundary was armed on THIS scan, and then only the row
                        # groups it skipped that no earlier pruning had dropped.
                        if "row_groups_pruned_topn" in facts:
                            node_stat["row_groups_pruned_topn"] = facts[
                                "row_groups_pruned_topn"
                            ]
                        # REMOTE BLOOM ROUND: same contract — present only when a
                        # probe was planned for THIS scan, and then only the row
                        # groups its landed blooms let the scan walk past.
                        if "row_groups_pruned_bloom" in facts:
                            node_stat["row_groups_pruned_bloom"] = facts[
                                "row_groups_pruned_bloom"
                            ]
                        # RUNTIME JOIN KEY FILTER: rows tested / admitted per row in
                        # the decode workers. Present only when rows met one.
                        for key in ("key_filter_rows_in", "key_filter_rows_out"):
                            if key in facts:
                                node_stat[key] = facts[key]
                        # Statistics coverage (P3): row groups answered from their
                        # footer statistics and never read, and row groups its exact
                        # terms proved empty - present only when coverage was asked
                        # of this scan, so "not asked" stays distinct from "0".
                        for key in ("row_groups_answered_from_statistics",
                                    "row_groups_disjoint_by_statistics"):
                            if key in facts:
                                node_stat[key] = facts[key]
                        # Approximate vector search (D2): present only on the scan of
                        # one. `vector_files_exact` is the files the index does not
                        # cover yet, searched exactly (ruled 2026-10-03).
                        for key, name in (("files_indexed", "vector_files_indexed"),
                                          ("files_exact", "vector_files_exact"),
                                          ("clusters_probed", "vector_clusters_probed"),
                                          ("index_bytes_read", "vector_index_bytes_read"),
                                          ("index_requests", "vector_index_requests"),
                                          ("candidates", "vector_candidates"),
                                          ("rows_exact", "vector_rows_exact"),
                                          ("nprobe", "vector_nprobe")):
                            if key in facts:
                                node_stat[name] = facts[key]
                        node_stat["parquet_rows_before_filter"] = facts["parquet_rows_before_filter"]
                        node_stat["columns_read"] = facts["columns_read"]
                        # No pushed predicates on the native path → every column
                        # read is a projection column, none read only for filtering.
                        node_stat["parquet_projection_columns_read"] = facts["columns_read"]
                        node_stat["rows_read"] = node_stat.get("records_out", 0)
                        node_stat["bytes_processed"] = node_stat.get("bytes_out", 0)
                        # A remote scan (PostgreSQL) does its reading on a server,
                        # where none of the counters above can see it. The statement
                        # it sent is the only record of what that work was, so it is
                        # reported on the node's row. Absent for file scans — there
                        # is no remote statement to state.
                        if "remote_sql" in facts:
                            node_stat["remote_sql"] = facts["remote_sql"]
                            node_stat["remote_sql_parameters"] = facts[
                                "remote_sql_parameters"
                            ]

            # Operator config — the per-node human-readable summary each operator
            # already exposes for diagnostics (the FILTER's predicate expression,
            # the LIMIT's "N OFFSET M", the PROJECT's column list, the SORT's
            # order-by keys, ...). It's the one field that tells a reader what a
            # node is actually configured to do, so surface it for every operator.
            # The .config properties are cheap string builders but marked no-cover
            # and a few import/format lazily, so guard against a raising one rather
            # than dropping the whole node's telemetry.
            try:
                config = node.config
            except Exception:  # pragma: no cover - never let one node's config break telemetry
                config = None
            if config:
                node_stat["config"] = str(config)

            # Add node-specific attributes
            if node.columns:
                node_stat["columns"] = len(node.columns)
            # Only Project nodes: every operator has a column list, but this is
            # the one whose whole job is choosing and shaping them, and emitting
            # per-column detail for a wide scan would bloat the telemetry for no
            # reader. `columns` above stays the output-projection count it has
            # always been; the pass-through columns are additional entries here.
            if _get_logical_node_type(node) == "ProjectRel":
                column_details = _describe_columns(node)
                if column_details:
                    node_stat["column_details"] = column_details
            limit = _limit_of(node)
            if limit is not None:
                node_stat["limit"] = limit
            if _reader_predicates(node):
                node_stat["has_filters"] = True
            # `has_filters` says only that a predicate exists; this says what
            # it is, one entry per ANDed term. Emitted for every node that
            # filters — a FILTER, and a read node with predicates pushed into
            # it. A FILTER's `config` is its predicate too, but as one joined
            # string that can't be split back apart; a read node's `config` is
            # the dataset, so there the expression has nowhere else to appear.
            predicates = _node_predicates(node)
            if predicates:
                filters = _format_expressions(predicates)
                if filters:
                    node_stat["filters"] = filters
            # A LIMIT's `config` reads "N OFFSET M" — one string a consumer
            # has to parse to get either number back. `limit` is emitted
            # above; this is its other half. Emitted even when zero, so the
            # absence of an offset is stated rather than inferred from a
            # missing key.
            if node.kind == "LimitNode":
                node_stat["offset"] = 0 if node.step.offset is None else node.step.offset
            # An aggregate's two lists, kept apart: the functions it computes
            # and the keys it groups by are different things, and its
            # `config` ("AGGREGATE (...) GROUP BY (...)") runs them together
            # into one string. Absent on an ungrouped aggregate, which has
            # functions but no keys.
            if node.kind in ("UngroupedAggregateNode", "GroupedAggregateHashedNode"):
                aggregates = _format_expressions(node.step.aggregates or [])
                if aggregates:
                    node_stat["aggregates"] = aggregates
            if node.kind == "GroupedAggregateHashedNode":
                groups = _format_expressions(node.step.groups)
                if groups:
                    node_stat["groups"] = groups
            # A sort's keys, one entry per key with its direction — the same
            # split-them-out reasoning as the aggregate's two lists above. The
            # `config` string ("ORDER = a DESC, b ASC") runs them together, and
            # a key can itself contain a comma (a two-argument function call),
            # so it cannot be split back apart reliably.
            order_by = []
            if node.kind in ("SortNode", "HeapSortNode"):
                order_by = node.step.order_by or []
            if order_by:
                from opteryx.expression import format_expression

                keys = []
                for column, ascending, nulls_first in order_by:
                    rendered = str(format_expression(column)).strip()
                    if rendered:
                        # The placement is named only when it is not the default
                        # (NULLS FIRST under ASC, NULLS LAST under DESC).
                        placement = ""
                        if bool(nulls_first) != bool(ascending):
                            placement = " NULLS FIRST" if nulls_first else " NULLS LAST"
                        keys.append(f"{rendered} {'ASC' if ascending else 'DESC'}{placement}")
                if keys:
                    node_stat["sort_keys"] = keys
            # A join's condition and which leg it materialises. `config` is no
            # substitute for either: on an inner join it is the strategy name
            # ("draken+carchar"), and no operator's config states its build
            # side at all.
            if node.is_join:
                condition = _join_condition(node)
                if condition:
                    node_stat["join_on"] = condition
                legs = _join_legs(node)
                if legs:
                    node_stat["build_leg"], node_stat["probe_leg"] = legs
            if node.is_scan:
                # The denominator for `columns_read`: how many columns the
                # relation has, so a reader can see the projection pushdown as
                # a ratio ("2 of 13") rather than a bare count that could mean
                # anything without knowing the table's width.
                schema = node.step.schema if node.step.node_type in steps_with("schema") else None
                schema_columns = getattr(schema, "columns", None)
                if schema_columns:
                    node_stat["columns_total"] = len(schema_columns)

            # Field dedup (architect decision): the scan-specific readings duplicate
            # the generic operator counters. Collapse each pair onto the generic
            # survivor — backfilling it from the deprecated field when the survivor
            # is unset (a scan is a source: records_in/bytes_in are 0, so they take
            # the scanned rows/bytes) — then drop the deprecated names.
            #   rows_read       → records_in   (unless parquet_rows_before_filter says better)
            #   bytes_processed → bytes_in     (unless read_bytes_by_scan says better)
            #   files_read      → blobs_read
            #
            # A scan node's "in" side is a SOURCE — it has no upstream — so
            # `records_out`/`bytes_out` are the only real readings the engine
            # produces for it, and both the native and trampoline paths derive
            # `rows_read`/`bytes_processed` from those same output counters
            # above. Left alone, that makes "in" a bare copy of "out": never
            # the actual post-pruning, pre-filter count a reader would expect
            # on the left of a TABLE SCAN. Two better numbers already exist and
            # are preferred here when present:
            #   records_in ← parquet_rows_before_filter (rows of the row groups
            #     the scan actually read, pre reader-side-filter — run time for
            #     the native parquet scans; 0/absent when nothing was read)
            #   bytes_in   ← read_bytes_by_scan[node.uuid] (the SAME
            #     dense-logical bytes the DATA_PROCESSED_BYTES meter measures for
            #     this scan, plan-time — not the generic rows*columns*8
            #     estimate every other operator's bytes_in/out use)
            _pre_filter_rows = node_stat.get("parquet_rows_before_filter")
            if _pre_filter_rows:
                node_stat["records_in"] = _pre_filter_rows
            if "rows_read" in node_stat:
                if not node_stat.get("records_in"):
                    node_stat["records_in"] = node_stat["rows_read"]
                node_stat.pop("rows_read", None)
            # bytes_in is what the scan READ; billed_bytes beside it is what it is
            # CHARGED (read bytes with the per-dataset minimum applied - see
            # planner/data_processed.py). Both from the same plan-time walk.
            _read_bytes_by_scan = node.telemetry._reading.get("read_bytes_by_scan")
            _scan_read_bytes = (
                _read_bytes_by_scan.get(node.uuid) if _read_bytes_by_scan else None
            )
            if _scan_read_bytes is not None:
                node_stat["bytes_in"] = _scan_read_bytes
            _billing_bytes_by_scan = node.telemetry._reading.get("billing_bytes_by_scan")
            _scan_billed_bytes = (
                _billing_bytes_by_scan.get(node.uuid) if _billing_bytes_by_scan else None
            )
            if _scan_billed_bytes is not None:
                node_stat["billed_bytes"] = _scan_billed_bytes
            if "bytes_processed" in node_stat:
                if not node_stat.get("bytes_in"):
                    node_stat["bytes_in"] = node_stat["bytes_processed"]
                node_stat.pop("bytes_processed", None)
            if "files_read" in node_stat:
                if not node_stat.get("blobs_read"):
                    node_stat["blobs_read"] = node_stat["files_read"]
                node_stat.pop("files_read", None)
            # downstream_time is dead on the native path (self_time == execution_time)
            # and only ever nonzero under EXPLAIN ANALYZE tracing — drop it here.
            node_stat.pop("downstream_time", None)

            stats.append(node_stat)
        return stats

    node_stats = {x["identity"]: x for x in get_node_stats(plan)}

    # ExitNode is an internal engine relation, not a user-facing operator — it
    # carries no useful telemetry of its own (a pure pass-through) and every
    # consumer (EXPLAIN's own tree builder, Studio's operator-tree renderer)
    # already splices it out and treats its child as the root. Drop it (and
    # the edge into it) from the structured telemetry entirely, rather than
    # emitting it for every consumer to filter back out.
    exit_nids = {nid for nid, node in plan.nodes(True) if node.kind == "ExitNode"}

    # Planner row-count estimates, recorded by StatisticsRefreshVisitor.
    # _record_telemetry against the LOGICAL plan's nids — the physical plan is
    # keyed by the same nids (see create_physical_plan), so this joins directly.
    # Overlaying them here makes each operator's telemetry record carry BOTH the
    # planner's estimate and the runtime actual (records_out, from the native
    # op-stat harvest above) — the estimate-vs-actual pairing the q-error
    # harness reads. A node refresh never reached simply has no est_rows key:
    # absence means "no estimate was made", never "estimated zero".
    _any_node_telemetry = next((node.telemetry for _, node in plan.nodes(True)), None)
    est_by_nid = {
        entry["nid"]: entry
        for entry in (
            (_any_node_telemetry._reading.get("estimated_row_counts") or [])
            if _any_node_telemetry is not None
            else []
        )
    }

    # Store detailed stats in telemetry operations with node UID as key and type as field
    for nid, node in plan.nodes(True):
        if not node.is_not_explained and nid not in exit_nids:
            stat = node_stats.get(node.identity)
            if stat:
                est = est_by_nid.get(nid)
                if est is not None:
                    stat["est_rows"] = est["row_count"]
                    stat["est_rows_kind"] = est["row_count_kind"]
                # Add node type to the stat dictionary
                node_type = _get_logical_node_type(node)
                if node_type:
                    stat["type"] = node_type
                # Exact operator display label (TABLE SCAN, HASH JOIN, etc.) —
                # separate from the coarse "type" category bucket above.
                operator_label = _get_operator_label(node)
                if operator_label:
                    stat["operator"] = operator_label
                # Remove identity field - it's redundant with the key
                stat.pop("identity", None)
                # Use node UID (nid) as the key
                node.telemetry.operations[nid] = stat

    # Build a structured edge list so consumers can reconstruct the plan DAG.
    # Direction: from = producer, to = consumer.
    _raw_edges = list(plan.edges())

    excluded_nodes = []
    _any_telemetry = None
    for nid, node in plan.nodes(True):
        if node.is_not_explained:
            excluded_nodes.append(nid)
            continue
        node_stats[nid] = node_stats.pop(node.identity, None)
        if _any_telemetry is None:
            _any_telemetry = node.telemetry

    # Write the edge list to telemetry now that excluded_nodes is finalised
    if _any_telemetry is not None:
        _any_telemetry.edges = [
            {"from": s, "to": t, **(({"leg": r.name.lower()}) if r is not None else {})}
            for s, t, r in _raw_edges
            if s not in excluded_nodes and t not in excluded_nodes and t not in exit_nids
        ]

    return node_stats
