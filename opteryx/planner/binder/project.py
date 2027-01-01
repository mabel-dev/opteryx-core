# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

from collections import Counter
from typing import Optional
from typing import Tuple

from opteryx.compiled.structures.expressions import expressions_with
from opteryx.compiled.structures.plan_steps import PlanStep
from opteryx.exceptions import UnexpectedDatasetReferenceError
from opteryx.exceptions import UnsupportedSyntaxError
from opteryx.expression import NodeType
from opteryx.managers.virtual_datasets import derived
from opteryx.models import LogicalColumn
from opteryx.planner.binder.binder import inner_binder, merge_schemas
from opteryx.planner.binder.binding_context import BindingContext
from opteryx.planner.logical_planner import LogicalPlanStepType
from opteryx.planner.reader_names import restore_written_names
from opteryx.planner.reader_names import written_name
from opteryx.planner.relation_resolver import SYNTHETIC_ALIAS_PREFIXES
from opteryx.types.schema import RelationSchema
from opteryx.models import current_name_of
from opteryx.compiled.structures.plan_steps import steps_with


def _excepted_names(except_columns) -> set:
    """The names in a wildcard's EXCEPT list, as written."""
    return {column.source_column for column in except_columns or ()}


def _excepted_identities(schema, excepted: set) -> set:
    """The columns an EXCEPT list removes: every one of the name, and of two that differ
    only in case the one a reference spelled so would read."""
    removed = set()
    for written in excepted:
        referenced = schema.find_reference(written, written.lower())
        if referenced is not None:
            removed.update(c.identity for c in schema.columns if c.name == referenced.name)
    return removed


def _refuse_unknown_except_names(unknown: set, available: list) -> None:
    from opteryx.exceptions import ColumnNotFoundError

    if len(unknown) > 1:
        names = ", ".join(f"'{name}'" for name in sorted(unknown))
        raise ColumnNotFoundError(
            message=f"EXCEPT references multiple columns that cannot be found - {names}"
        )
    if unknown:
        from opteryx.utils import suggest_alternative

        (name,) = unknown
        message = f"EXCEPT references column that cannot be found - '{name}'."
        suggestion = suggest_alternative(name, candidates=available)
        if suggestion is not None:
            message += f" Did you mean '{suggestion}'?."
        raise ColumnNotFoundError(message=message)


def visit_exit(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    # The derived schema is cleared at the END of this visitor, not the start.
    #
    # It used to be popped here, before the columns below were bound. That is exactly the
    # schema an EXIT column may need: an aggregate registers itself in `$derived` (see
    # binder.visit_aggregate), and binding an unbound expression column appends to it (see
    # binder.inner_binder). Clearing it first meant such a column could neither be resolved
    # against it nor added to it -- it died with `KeyError: '$derived'`.
    #
    # SQL never hit this: the SQL planner's EXIT columns are already-bound identifiers, so
    # they short-circuit. A plan built directly against the logical planner -- which is what
    # the OData service does -- can carry a raw aggregate node on the EXIT, and does.

    def _output_name_for_projection(proj_col, schema_col):
        """User-visible name for an explicitly-projected column."""
        if proj_col.alias:
            return proj_col.alias
        if proj_col.query_column:
            return str(proj_col.query_column)
        if current_name_of(proj_col):
            return current_name_of(proj_col)
        return schema_col.name

    output_columns = []
    qualified_outputs = {}  # output index -> the qualified name `t.col` it was written as
    collision_qualified = set()  # names qualified only because their bare names collide

    # Internal working columns a bare `*` must not expand into — today, the window
    # columns QUALIFY appended so its Filter had something to read (see the QUALIFY
    # hoist in logical_planner). They are minted, random per execution, and no reader
    # named them; a wildcard expands the relations in scope, and the Window node's
    # output relation is one of them, so without this they rode out to the caller.
    hidden_columns = (
        set(node.hidden_columns or ()) if node.node_type in steps_with("hidden_columns") else set()
    )

    for column in node.columns:
        if column.node_type == NodeType.WILDCARD:
            # Wildcard expansion — schema-driven. Each SCHEMA COLUMN produces exactly
            # one output column, deduped on (identity, name) rather than identity
            # alone: the same schema can be reachable under more than one
            # `context.schemas` key (shared/view schemas) and must expand once, but a
            # derived relation legitimately holds two DISTINCT columns over one
            # underlying identity — `SELECT id AS x, id` names two columns, and
            # visit_subquery emits both (see binder/subquery.py). Deduping on identity
            # alone dropped every copy after the first, so wrapping a query in a
            # derived table silently lost a column.
            if column.value is not None:
                # Qualified wildcard: only columns whose origin matches the qualifier.
                qualifier = column.value[0]
                excepted = _excepted_names(column.except_columns)
                seen_identities = set()
                for schema in context.schemas.values():
                    removed = _excepted_identities(schema, excepted)
                    for schema_col in schema.columns:
                        if (schema_col.identity, schema_col.name) in seen_identities:
                            continue
                        if schema_col.identity in context.invisible_identities:
                            continue
                        if schema_col.identity in removed:
                            # still in scope if ORDER BY or a later output reads it
                            continue
                        origin = schema_col.origin
                        # Case-folded: `origin` holds the relation's own-cased alias
                        # (from dataset.py/subquery.py), `qualifier` is the user's
                        # typed qualifier - same fold as `_candidates` in binder.py.
                        if origin and qualifier.lower() in (o.lower() for o in origin):
                            output_columns.append(
                                LogicalColumn(
                                    node_type=NodeType.IDENTIFIER,
                                    source_column=schema_col.name,
                                    source=None,
                                    alias=schema_col.name,
                                    schema_column=schema_col,
                                    arena=context.plan_context.expressions,
                                )
                            )
                            seen_identities.add((schema_col.identity, schema_col.name))
            else:
                # Bare wildcard: every column from every relation schema. `$derived` is
                # excluded — it's scratch space for computed expressions bound elsewhere
                # (e.g. ORDER BY LENGTH(name) with no explicit Project step), never a
                # real relation `*` should expand into.
                seen_identities = set()
                # what the Project of a `* EXCEPT (...)` carries only for ORDER BY to read
                project = project_below(self.graph, node) if column.except_columns else None
                carried = (
                    {c.schema_column.identity for c in project.passthrough_columns}
                    if project is not None
                    else set()
                )
                expanded = []
                for name, schema in context.schemas.items():
                    if name == "$derived":
                        continue
                    for schema_col in schema.columns:
                        if schema_col.name in hidden_columns or schema_col.identity in carried:
                            continue
                        if schema_col.identity in context.invisible_identities:
                            continue
                        if (schema_col.identity, schema_col.name) in seen_identities:
                            continue
                        expanded.append((name, schema_col))
                        seen_identities.add((schema_col.identity, schema_col.name))

                # Over a join, relations can share a column name. A bare reference to
                # such a name is ambiguous and is refused by the binder, but `*` names
                # no column - it asks for all of them - so it must not fail. Qualify
                # each colliding column with the relation it came from, exactly as an
                # explicit `SELECT a.id, b.id` would be named. Non-colliding columns
                # keep their bare names. The single coalesced column of a USING /
                # NATURAL JOIN belongs to no one relation and stays bare. `origin` alone
                # cannot tell it apart: a subquery's column has the relations inside the
                # subquery as origins too, so the relation exposing it is asked for first.
                name_counts = Counter(schema_col.name for _, schema_col in expanded)
                for exposed_by, schema_col in expanded:
                    output_name = schema_col.name
                    origin = schema_col.origin
                    # Not for a subquery's own columns: it drops the qualifier again, and a
                    # name two of them share would then resolve to the first without a word.
                    relation = (
                        written_name(restore_written_names(exposed_by, context.plan_context))
                        if node.node_type == LogicalPlanStepType.Exit
                        else None
                    )
                    if relation is None and origin and len(origin) == 1:
                        relation = restore_written_names(origin[0], context.plan_context)
                    if name_counts[schema_col.name] > 1 and relation is not None:
                        output_name = f"{relation}.{schema_col.name}"
                        collision_qualified.add(output_name)
                    output_columns.append(
                        LogicalColumn(
                            node_type=NodeType.IDENTIFIER,
                            source_column=schema_col.name,
                            source=None,
                            alias=output_name,
                            schema_column=schema_col,
                            arena=context.plan_context.expressions,
                        )
                    )
            continue

        # Explicit projection: emit one output per `node.columns` entry, even when
        # multiple entries resolve to the same underlying schema_column (identity).
        # Earlier nodes may have folded same-identity columns into one — EXIT
        # unfolds them back into the user's distinct output names.
        new_col, _ = inner_binder(column, context)
        schema_col = new_col.schema_column
        column_name = _output_name_for_projection(new_col, schema_col)
        # An un-aliased qualified reference (`t.col`) is named `col`, as in standard
        # SQL. Only if that bare name collides with another output does it keep its
        # qualified name (below) — duplicate output names are refused, because results
        # are written to parquet, which reads columns back by name.
        # Matched on the display name the builder wrote (`compound_identifier`): planner
        # rewrites also emit sourced identifiers (a window's `$win_` reference) whose
        # display name is something else and must stand.
        # A set-op leg's (or view's) relations are re-aliased to a minted `$union-`/`$view-`
        # name after the reader wrote them, so there the written qualifier no longer
        # equals `source` - only the column part of the display name can be matched.
        if (
            new_col.node_type == NodeType.IDENTIFIER
            and not new_col.alias
            and new_col.source
            and (
                column_name == f"{new_col.source}.{new_col.source_column}"
                or (
                    new_col.source.startswith(SYNTHETIC_ALIAS_PREFIXES)
                    and column_name.endswith(f".{new_col.source_column}")
                )
            )
        ):
            qualified_outputs[len(output_columns)] = column_name
            column_name = new_col.source_column
        column_name = restore_written_names(column_name, context.plan_context)
        output_columns.append(
            LogicalColumn(
                node_type=NodeType.IDENTIFIER,
                source_column=column_name,
                source=None,
                alias=column_name,
                schema_column=schema_col,
                arena=context.plan_context.expressions,
            )
        )

    # Same rule `*` follows over a join: a colliding name is qualified.
    name_counts = Counter(c.alias for c in output_columns)
    for index, qualified_name in qualified_outputs.items():
        if name_counts[output_columns[index].alias] > 1:
            collision_qualified.add(qualified_name)
            output_columns[index] = LogicalColumn(
                node_type=NodeType.IDENTIFIER,
                source_column=qualified_name,
                source=None,
                alias=qualified_name,
                schema_column=output_columns[index].schema_column,
                arena=context.plan_context.expressions,
            )

    node.columns = output_columns
    context.plan_context.collision_qualified_outputs = frozenset(collision_qualified)

    context.schemas["$derived"] = derived.schema()

    return node, context


def refuse_collision_qualified_names(names, plan_context, statement: str) -> None:
    """A stored relation (CTAS, CREATE VIEW) never takes a name visit_exit qualified only
    to break a collision: `a.id` is a display disambiguation, not a column name."""
    from opteryx.exceptions import AmbiguousIdentifierError

    stored = sorted(n for n in names if n in plan_context.collision_qualified_outputs)
    if stored:
        bare = sorted({n.rsplit(".", 1)[-1] for n in stored})
        raise AmbiguousIdentifierError(
            message=f"{statement} would store column(s) `{'`, `'.join(stored)}`: more than one "
            f"output column is named `{'`, `'.join(bare)}`. Give each a distinct name with **AS**."
        )


def project_below(graph, node: PlanStep) -> Optional[PlanStep]:
    """The bound Project of the SELECT that `node` (its DISTINCT, ORDER BY or outermost step)
    belongs to, or None: a bare `SELECT *` has no Project."""
    nid = next(nid for nid, step in graph.nodes(True) if step is node)
    while True:
        nid = graph.ingoing_edges(nid)[0][0]
        step = graph[nid]
        if step.node_type == LogicalPlanStepType.Project:
            return step
        if step.node_type not in (
            LogicalPlanStepType.Distinct,
            LogicalPlanStepType.Filter,
            LogicalPlanStepType.Limit,
            LogicalPlanStepType.Order,
        ):
            return None


def visit_project(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    columns = []
    projected_column_count = 0

    # Internal working columns a bare `*` must not expand into — see the note in
    # visit_exit. A bare `SELECT *` builds no Project at all (see logical_planner),
    # so this branch is reached only via `SELECT * EXCEPT (...)`, which leaks the
    # same column by the same route.
    hidden_columns = (
        set(node.hidden_columns or ()) if node.node_type in steps_with("hidden_columns") else set()
    )

    # Handle wildcards, including qualified wildcards.
    for column in list(node.columns):
        if column.node_type != NodeType.WILDCARD:
            columns.append(column)
        elif column.value is None:
            # we're just a wildcard (not qualified), we're probably here because of an EXCEPT modifier
            excepted = _excepted_names(node.except_columns)
            removed_names = set()
            all_columns = []
            # the single coalesced column of a USING join is in both relations' schemas
            seen_columns = set()

            for name, schema in list(context.schemas.items()):
                if name == "$derived":
                    continue
                relation_columns = []
                removed = _excepted_identities(schema, excepted)
                for schema_column in schema.columns:
                    if schema_column.name in hidden_columns:
                        continue
                    if schema_column.identity in context.invisible_identities:
                        continue
                    if schema_column.identity in removed:
                        removed_names.add(schema_column.name.lower())
                        continue

                    all_columns.append(schema_column.name)
                    relation_columns.append(schema_column)
                    if (schema_column.identity, schema_column.name) in seen_columns:
                        continue
                    seen_columns.add((schema_column.identity, schema_column.name))

                    column_reference = LogicalColumn(
                        node_type=NodeType.IDENTIFIER,  # column type
                        source_column=schema_column.name,  # the source column
                        source=name,  # the source relation
                        schema_column=schema_column,
                        arena=context.plan_context.expressions,
                    )
                    columns.append(column_reference)
                if name.startswith("$shared") and f"^{name}#" in schema.name:
                    context.schemas.pop(name)

                context.schemas[name] = schema.with_columns(relation_columns)

            _refuse_unknown_except_names(
                {name for name in excepted if name.lower() not in removed_names}, all_columns
            )

        else:
            # Handle qualified wildcards
            # Ensure column.value is a list/tuple for qualified references
            table_name = (
                column.value[0] if isinstance(column.value, (list, tuple)) else column.value
            )

            found_match = False
            excepted = _excepted_names(column.except_columns)
            matched_columns = []
            shared_schema_names = []
            table_name_lower = table_name.lower()

            # Two passes. `canonical_name` — the re-key target below
            # (`context.schemas[canonical_name]`) and the `source` stamped onto
            # every matched column — must be SETTLED before any column is built:
            # it defaults to the qualifier as typed (the qualified-path/shared
            # cases aren't a relation ALIAS, so there's no other-cased spelling to
            # prefer) but an exact alias match overwrites it with the schema's OWN
            # key, so a case-folded qualifier (`p.*` against `FROM t P`) re-keys
            # onto the EXISTING "P" entry instead of adding a second "p" one - two
            # entries for one relation would then both satisfy `_candidates`'s
            # case-insensitive match and every later reference would misreport as
            # ambiguous. Doing this within a single pass would stamp `source` from
            # whatever `canonical_name` happened to be BEFORE the exact match was
            # found, if a qualified/shared match was iterated first.
            canonical_name = table_name
            for name in context.schemas:
                if name.lower() == table_name_lower:
                    canonical_name = name
                    break

            for name, schema in list(context.schemas.items()):
                # Check if this schema matches the qualified wildcard. Case-folded
                # for the same reason as `_candidates` in binder.py — a relation
                # alias is an unquoted SQL identifier. Match by:
                # 1. Exact key match (e.g., "supplier" == "supplier")
                # 2. Ends with .table_name (e.g., "testdata.tpch_001.supplier" ends with ".supplier")
                # 3. Shared schema pattern (e.g., "$view-ABC" with matching schema.name)
                name_lower = name.lower()
                is_exact_match = name_lower == table_name_lower
                is_qualified_match = name_lower.endswith(f".{table_name_lower}") or (
                    name.startswith("$view") and schema.name.endswith(f"/{table_name}.parquet")
                )
                is_shared_match = (
                    name.startswith("$shared")
                    and f"^{table_name_lower}#" in schema.name.lower()
                )

                if is_exact_match or is_qualified_match or is_shared_match:
                    found_match = True
                    # Expand all columns from this schema
                    removed = _excepted_identities(schema, excepted)
                    for schema_column in schema.columns:
                        if schema_column.identity in context.invisible_identities:
                            continue
                        matched_columns.append(schema_column)
                        if schema_column.identity in removed:
                            continue
                        column_reference = LogicalColumn(
                            node_type=NodeType.IDENTIFIER,  # column type
                            source_column=schema_column.name,  # the source column
                            source=canonical_name,  # the source relation
                            schema_column=schema_column,
                            arena=context.plan_context.expressions,
                        )
                        columns.append(column_reference)

                    # Track shared schemas for cleanup after loop
                    if is_shared_match:
                        shared_schema_names.append(name)

            if not found_match:
                raise UnexpectedDatasetReferenceError(dataset=table_name)

            available = [schema_column.name for schema_column in matched_columns]
            available_lower = {name.lower() for name in available}
            _refuse_unknown_except_names(
                {name for name in excepted if name.lower() not in available_lower}, available
            )

            # Clean up shared schemas after processing
            for shared_name in shared_schema_names:
                context.schemas.pop(shared_name)

            # Update the schema mapping. Excepted columns stay in it: ORDER BY and the
            # columns after the wildcard can still name them.
            if matched_columns:
                context.schemas[canonical_name] = RelationSchema(
                    name=canonical_name, columns=matched_columns
                )

    projected_column_count = len(columns)
    if projected_column_count == 0:
        raise UnsupportedSyntaxError(
            "**EXCEPT** removes every column, which leaves nothing to return. "
            "Keep at least one column."
        )

    # Pass-through columns (ORDER BY / HAVING expressions not in the SELECT list) bind
    # in the same scope as the projection so they resolve against the same schemas and
    # survive the schema trim below; they are split back out after binding and emitted
    # by the Project operator, then dropped at the Exit node.
    for column in list(node.passthrough_columns):
        if column.node_type != NodeType.WILDCARD:
            columns.append(column)
            continue
        raise UnsupportedSyntaxError(
            "**ORDER BY** and **HAVING** do not support wildcard projections."
        )

    # Bind the local columns to physical columns
    bound_columns, group_contexts = zip(*(inner_binder(col, context) for col in columns))
    node.columns = list(bound_columns)
    bound_columns = list(node.columns)
    node.columns = list(bound_columns[:projected_column_count])
    # `SELECT t.* ... ORDER BY id`: only now is it known that the wildcard includes `id`.
    projected_identities = {column.schema_column.identity for column in node.columns}
    node.passthrough_columns = [
        column
        for column in bound_columns[projected_column_count:]
        if column.schema_column.identity not in projected_identities
    ]
    context.schemas = merge_schemas(*[ctx.schemas for ctx in group_contexts])

    # Check for duplicates.
    # Two columns sharing the same underlying identity are still distinct
    # outputs when their user-visible names differ — e.g. `SELECT a AS x, a AS y`,
    # or `SELECT supp_nation, cust_nation` over a self-join where both resolve
    # to the same `n_name` identity. We compare on (identity, lower(name)) so
    # case-variant references like `SELECT id, ID` are still flagged.
    def _output_key(c):
        name = c.alias or (c.value if type(c) in expressions_with("value") else None)
        if isinstance(name, str):
            name = name.lower()
        elif isinstance(name, (list, dict, set)):
            # An unaliased literal uses its VALUE as its display name, and an ARRAY /
            # VECTOR / STRUCT literal's value is a Python container — unhashable, so the
            # duplicate-name set below raised TypeError instead of doing its job. repr()
            # is stable within a query and keeps distinct literals distinct.
            # Unreachable today: the parenthesised-values guard in logical_planner refuses
            # such a column before binding. Defensive, so that lifting that guard (which
            # needs constant ARRAY/VECTOR materialization) surfaces the real limitation
            # instead of a TypeError from a name-collision check.
            name = repr(name)
        return (c.schema_column.identity, name)

    top_level_columns = list(node.columns) + list(node.passthrough_columns)
    all_top_level_identities = [c.schema_column.identity for c in top_level_columns]
    # O(1) membership + identity→first-node-column map so the schema trimming
    # below is O(n) rather than O(n²) in projection width (wide SELECTs of
    # computed columns — e.g. ClickBench Q30's 90 SUM(col±k) — were dominated by
    # these scans during binding).
    all_top_level_identity_set = set(all_top_level_identities)
    first_node_column_by_identity = {}
    for _n in top_level_columns:
        first_node_column_by_identity.setdefault(_n.schema_column.identity, _n)
    all_top_level_keys = [_output_key(c) for c in top_level_columns]
    if len(set(all_top_level_keys)) != len(all_top_level_keys):
        from collections import Counter

        from opteryx.exceptions import AmbiguousIdentifierError

        duplicates = [
            key for key, count in Counter(all_top_level_keys).items() if count > 1
        ]
        # Report the DISPLAY name, not the raw value: a duplicated literal column
        # (`SELECT 1, 1`) has a non-str value, and joining those raised
        # `TypeError: sequence item 0: expected str instance` — the ambiguity
        # error replaced by a crash that names no column at all.
        matches = sorted(
            {str(c.alias or (c.value if type(c) in expressions_with("value") else None))
             for c in node.columns
             if _output_key(c) in duplicates}
        )
        raise AmbiguousIdentifierError(
            message=f"Query result contains multiple instances of the same column(s) - `{'`, `'.join(matches)}`"
        )

    # Remove columns not being projected from the schemas, and remove empty schemas.
    #
    # `retained_columns` are read STRUCTURALLY by an operator below rather than named
    # by this projection — today, a CROSS JOIN UNNEST source, whose array lengths ARE
    # the output row count. `SELECT 1 FROM t CROSS JOIN UNNEST(arr) AS v` projects a
    # literal and references no column, so the plain top-level test drops `arr` and
    # leaves the unnest with no source. Keeping them here only widens the schema; the
    # `columns` list below is still built from top-level columns alone, so nothing
    # extra is projected. See BindingContext.retained_columns.
    keep_identities = all_top_level_identity_set | context.retained_columns
    columns = []
    for relation, schema in list(context.schemas.items()):
        # Only a minted column can be kept (it was referenced), so a lazily bound
        # scan is trimmed without minting the rest of it.
        schema_columns = [
            column for column in schema.minted_columns() if column.identity in keep_identities
        ]
        if len(schema_columns) == 0:
            context.schemas.pop(relation)
        else:
            for column in schema_columns:
                # for each column in the schema, find the (first) node column with
                # the same identity via the prebuilt map (was a linear scan).
                node_column = first_node_column_by_identity.get(column.identity)
                # publish any AS alias: a new ALIAS slot carrying the name, swapped
                # into this scope and onto the projected expression (a slot has one
                # name set - architect ruling 2026-09-27)
                if node_column and node_column.alias and node_column.alias not in column.all_names:
                    renamed = context.plan_context.columns.alias(
                        column,
                        column.name,
                        aliases=[*(column.aliases or []), node_column.alias],
                        origin=column.origin,
                    )
                    schema_columns = [
                        renamed if candidate is column else candidate
                        for candidate in schema_columns
                    ]
                    node_column.schema_column = renamed
            # update the schema with columns we have references to, removing redundant
            # columns - re-bound wherever it is shared (the Scan below reads it)
            context.rebind_schema(schema, schema.with_columns(schema_columns))
            schema_column_identities = {i.identity for i in schema_columns}
            for column in top_level_columns:
                if column.schema_column.identity in schema_column_identities:
                    columns.append(column)

    # We always have a $derived schema, even if it's empty
    if "$derived" in context.schemas:
        derived_schema = context.schemas.pop("$derived")
        # A Project stacked on another (the OData service plans `compute(...)` then
        # `groupby` then a Project of its outputs) finds the first one's `$project`
        # here, already trimmed to what this Project keeps by the loop above. MERGE
        # into it: assigning replaced it, and a column the first Project computed and
        # this one kept could no longer be named above it (ORDER BY, the EXIT).
        earlier_project = context.schemas.pop("$project", None)
        project_columns = derived_schema.columns
        if earlier_project is not None:
            derived_identities = {column.identity for column in derived_schema.columns}
            project_columns = tuple(
                column for column in earlier_project.columns if column.identity not in derived_identities
            ) + tuple(derived_schema.columns)
        context.schemas["$project"] = derived_schema
        context.rebind_schema(derived_schema, derived_schema.replace(name="$project", columns=project_columns))
    if "$derived" not in context.schemas:
        context.schemas["$derived"] = derived.schema()

    # update the columns attribute, preserving order
    bound_columns = {c.schema_column.identity: c for c in columns}
    # A bare scalar subquery projected directly (`SELECT (SELECT ...) AS x`) binds
    # via bind_correlated_subquery, which — deliberately — leaves its schema_column
    # pointing at the identity the SUBQUERY's OWN inner scope minted, not one
    # registered in any of `context.schemas` here: most subqueries are consumed as
    # an operand inside a larger bound expression (`x < (SELECT ...)`), and that
    # outer expression is what mints the identity that matters, so leaking the
    # subquery's internal identity outward would be wrong for that (the common)
    # case. When the SUBQUERY node IS the top-level column, though, nothing else
    # mints an identity for it, and the lookup below KeyErrors. It never needs
    # resolving against `context.schemas` — decorrelation (`_output_column` in
    # decorrelate_subquery.py) rederives the true value column from the
    # subquery's own plan directly — so it is enough to let it stand in for
    # itself here.
    # A bare OUTER column in a subquery's SELECT list (`SELECT t0.k FROM t2`) is in
    # no schema of this scope either; decorrelation replaces or refuses it.
    for column in top_level_columns:
        if column.node_type == NodeType.SUBQUERY or (
            column.node_type == NodeType.IDENTIFIER and column.is_outer_reference
        ):
            bound_columns.setdefault(column.schema_column.identity, column)
    # A derived relation (subquery, CTE) builds its schema from the columns in scope, so a
    # projected scalar subquery has to be one of them or the boundary drops it.
    scalar_values = [c.schema_column for c in top_level_columns if c.node_type == NodeType.SUBQUERY]
    if scalar_values:
        schema = context.schemas.get("$project")
        if schema is None:
            context.schemas["$project"] = RelationSchema(name="$project", columns=scalar_values)
        else:
            context.rebind_schema(schema, schema.with_columns([*schema.columns, *scalar_values]))
    node.columns = [bound_columns[c.schema_column.identity] for c in node.columns]
    node.passthrough_columns = [bound_columns[c.schema_column.identity] for c in node.passthrough_columns]

    return node, context
