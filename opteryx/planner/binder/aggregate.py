# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

from typing import Tuple

from draken.draken_native import DrakenType

from opteryx.compiled.structures.expressions import expressions_with
from opteryx.compiled.structures.plan_steps import PlanStep
from opteryx.compiled.structures.plan_steps import steps_with
from opteryx.exceptions import NotSupportedError
from opteryx.exceptions import UnsupportedSyntaxError
from opteryx.exceptions import compose
from opteryx.exceptions import md_code
from opteryx.exceptions import md_column
from opteryx.exceptions import md_syntax
from opteryx.exceptions import VariantKeyError
from opteryx.expression import NodeType
from opteryx.expression import get_all_nodes_of_type
from opteryx.managers.virtual_datasets import derived
from opteryx.models import LogicalColumn
from opteryx.planner.binder.binder import inner_binder
from opteryx.planner.binder.binder import locate_identifier_in_loaded_schemas
from opteryx.planner.binder.binding_context import BindingContext
from opteryx.models import current_name_of


def _reject_variant_key(what: str, expr) -> None:
    """Fail fast, at bind time, on a GROUP BY / DISTINCT [ON] key that resolves to
    VARIANT (dynamic JSON — the `->` operator's result). This is a permanent
    restriction (no fixed hash/compare for a value whose shape varies row to row),
    not a coverage gap — catching it here, before the optimizer or native compiler
    do any work, is strictly earlier than the native compiler's own backstop check
    (managers/execution/compiler.py's _check_key_type)."""
    sc = expr.schema_column
    ct = sc.column_type if sc is not None else None
    if ct is not None and ct.physical == DrakenType.VARIANT:
        from opteryx.expression import format_expression

        name = sc.name or format_expression(expr)
        raise VariantKeyError(what, name)


def _reject_array_count_distinct(agg) -> None:
    """Fail fast, at bind time, on COUNT(DISTINCT <ARRAY>) and
    APPROX_COUNT_DISTINCT(<ARRAY>). Both dedup on draken's value hash, and
    hash_shaped has no ARRAY form — the query used to die inside a pipeline worker
    as an internal fault (and, before the executor converted worker exceptions,
    silently returned an empty result). Refused here, in the same words the native
    compiler uses for a DISTINCT / GROUP BY / COUNT(DISTINCT *) on an ARRAY, until
    ARRAY value hashing exists."""
    if agg.value == "COUNT":
        if type(agg) not in expressions_with("duplicate_treatment"):
            return
        if agg.duplicate_treatment != "Distinct":
            return
        what = "COUNT(DISTINCT)"
    elif agg.value == "APPROX_COUNT_DISTINCT":
        what = "APPROX_COUNT_DISTINCT"
    else:
        return
    if not agg.parameters:
        return
    operand = agg.parameters[0]
    if operand.node_type == NodeType.WILDCARD:
        return
    sc = operand.schema_column
    ct = sc.column_type if sc is not None else None
    if ct is not None and ct.physical == DrakenType.ARRAY:
        from opteryx.expression import format_expression

        name = sc.name or format_expression(operand)
        raise NotSupportedError(
            compose(
                f"{md_syntax(what)} on {md_column(name)} (type "
                f"{md_code('ARRAY')}) is not supported",
                "This query cannot run as written - it will need rewriting to avoid "
                "that construct",
            )
        )


def visit_aggregate_and_group(
    self, node: PlanStep, context: BindingContext
) -> Tuple[PlanStep, BindingContext]:
    """
    Handles the binding logic for aggregate and group nodes.

    This function maps the field to the existing schema fields, disposes of the existing
    schemas, and replaces it with a new '$group-by' schema.

    Parameters:
        node: Node
            The node containing the aggregate and group data.
        context: Optional[Dict[str, Any]]
            The current binding context, defaults to None.

    Returns:
        Tuple[Node, Dict[str, Any]]
        The modified node and the updated context.
    """
    # Refuse a name written unqualified above the grouping that more than one input
    # relation has, before the trim below leaves only the grouped one.
    if node.node_type in steps_with("read_names"):
        for name in node.read_names or ():
            locate_identifier_in_loaded_schemas(name, context.schemas)

    tmp_aggregates: tuple = tuple()
    if node.aggregates:
        tmp_aggregates, _ = zip(
            *(inner_binder(aggregate, context) for aggregate in node.aggregates)
        )
        for aggregate in tmp_aggregates:
            _reject_array_count_distinct(aggregate)
        # Deduplicate aggregates by schema_column.identity
        aggregates_by_identity = {
            agg.schema_column.identity: agg
            for agg in tmp_aggregates
            if agg.schema_column.identity is not None
        }
        node.aggregates = list(aggregates_by_identity.values())

    # We're going to trim down the schemas to just the columns used in the GROUP BY.
    # 1) the easy one - the columns explictly in the GROUP BY
    columns_to_keep = set()
    if node.groups:
        tmp_groups, _ = zip(*(inner_binder(group, context) for group in node.groups))
        for col in tmp_groups:
            _reject_variant_key("GROUP BY", col)
        columns_to_keep = {col.schema_column.identity for col in tmp_groups}
        if node.grouping_sets is not None:
            # GROUP BY ROLLUP(...) arrives with its sets as POSITIONS into `groups`
            # (the only handle the logical planner has, pre-binding). Resolve them to
            # column IDENTITIES here, while the bound keys are still positionally
            # aligned with what the planner indexed: the very next statement drops
            # literal keys, and the physical node de-duplicates the key list, so a
            # position means something different on the other side of either.
            node.grouping_set_identities = [
                tuple(tmp_groups[position].schema_column.identity for position in one_set)
                for one_set in node.grouping_sets
            ]
    # GROUPING(col): requires GROUP BY ROLLUP/CUBE/GROUPING SETS in scope, and its
    # argument must be one of THIS query's GROUP BY keys. Checked here, once the
    # bound key set is known, rather than left to reach the physical compiler with
    # a lookup it has no way to resolve.
    _grouping_calls = [agg for agg in node.aggregates if agg.value == "GROUPING"]
    if _grouping_calls:
        if (
            not node.groups
            or node.node_type not in steps_with("grouping_sets")
            or node.grouping_sets is None
        ):
            raise UnsupportedSyntaxError(
                "**GROUPING**() requires **GROUP BY ROLLUP** (or **CUBE** / **GROUPING "
                "SETS**) — a plain **GROUP BY** has one grouping set, so no key is ever "
                "rolled up."
            )
        for _call in _grouping_calls:
            _operand = _call.parameters[0]
            _operand_sc = _operand.schema_column
            _identity = _operand_sc.identity if _operand_sc is not None else None
            if _identity is None or _identity not in columns_to_keep:
                from opteryx.expression import format_expression

                raise UnsupportedSyntaxError(
                    f"**GROUPING**({format_expression(_operand)}) — "
                    f"{format_expression(_operand)} is not a **GROUP BY** key of this query."
                )
    # remove literals in the GROUP BY clause, they form one group - except under grouping
    # sets, where a constant key is NULL in the sets that roll it up
    if not (node.node_type in steps_with("grouping_sets") and node.grouping_sets is not None):
        node.groups = [g for g in node.groups if g.node_type != NodeType.LITERAL]
    # 2) the columns referenced in the SELECT
    identifier_columns = get_all_nodes_of_type(
        node.aggregates + node.groups, select_nodes=(NodeType.IDENTIFIER,)
    )
    # COUNT(DISTINCT *): whole-row dedup needs the VALUE of every column in
    # scope, unlike COUNT(*) which needs none — a WILDCARD operand is never an
    # IDENTIFIER, so the walk above sees no dependency and the trim below (and
    # the optimizer's projection pushdown, which reads node.columns too) would
    # otherwise prune every source column out from under the dedup key. Retain
    # them the same way a bare `SELECT *` does (project.py's wildcard
    # expansion): one bound IDENTIFIER per schema column, deduped by identity.
    if any(
        agg.value == "COUNT"
        and type(agg) in expressions_with("duplicate_treatment")
        and agg.duplicate_treatment == "Distinct"
        and agg.parameters
        and agg.parameters[0].node_type == NodeType.WILDCARD
        for agg in node.aggregates
    ):
        seen_identities = {col.schema_column.identity for col in identifier_columns}
        for schema_name, schema in context.schemas.items():
            if schema_name == "$derived":
                continue
            for schema_col in schema.columns:
                if schema_col.identity in seen_identities:
                    continue
                identifier_columns.append(
                    LogicalColumn(
                        node_type=NodeType.IDENTIFIER,
                        source_column=schema_col.name,
                        source=None,
                        alias=schema_col.name,
                        schema_column=schema_col,
                        arena=context.plan_context.expressions,
                    )
                )
                seen_identities.add(schema_col.identity)
    node.columns = list(node.aggregates) + identifier_columns
    # Every column reaching here has been through the binder, so an unbound one is an
    # internal fault, not a user error — but reading `.identity` off it blindly reported
    # that fault as `AttributeError: 'NoneType' object has no attribute 'identity'`,
    # naming nothing the reader could act on and looking, to anything catching broadly,
    # like a crash rather than a query that never ran. Name the expression instead.
    for column in node.columns:
        if column.schema_column is None:
            from opteryx.exceptions import InvalidInternalStateError
            from opteryx.expression import format_expression

            raise InvalidInternalStateError(
                f"Aggregate could not resolve `{format_expression(column)}` - "
                "this is an error binding the query, please report it."
            )
    all_identifiers = [column.schema_column.identity for column in node.columns]
    columns_to_keep = columns_to_keep.union(all_identifiers)
    # Columns an operator BELOW reads structurally rather than by name — today, a
    # CROSS JOIN UNNEST source. `SELECT COUNT(*) FROM t CROSS JOIN UNNEST(arr) AS v`
    # names no column, so without this the trim below drops `arr` and the unnest is
    # left with no source. See BindingContext.retained_columns.
    columns_to_keep = columns_to_keep.union(context.retained_columns)

    for name, schema in list(context.schemas.items()):
        # Only a minted column can be kept (it was referenced), so a lazily bound
        # scan is trimmed without minting the rest of it.
        schema_columns = [column for column in schema.minted_columns() if column.identity in columns_to_keep]
        if schema_columns:
            context.rebind_schema(schema, schema.with_columns(schema_columns))
        else:
            context.schemas.pop(name)

    for array_agg in [agg for agg in tmp_aggregates if agg.value == "ARRAY_AGG"]:
        if not node.groups:
            raise UnsupportedSyntaxError(
                "ARRAY_AGG requires a **GROUP BY** clause, and cannot **GROUP BY** a literal value."
            )
        if array_agg.order:
            if len(array_agg.order) > 1:
                raise UnsupportedSyntaxError("ARRAY_AGG can only **ORDER BY** the aggregated column.")
            if current_name_of(array_agg.order[0][0]) != current_name_of(array_agg.parameters[0]):
                raise UnsupportedSyntaxError("ARRAY_AGG can only **ORDER BY** the aggregated column.")

    for any_value in [agg for agg in tmp_aggregates if agg.value == "ANY_VALUE"]:
        if not node.groups:
            raise UnsupportedSyntaxError(
                "ANY_VALUE requires a **GROUP BY** clause, and cannot **GROUP BY** a literal value."
            )

    # we should always have a derived schema
    if "$derived" not in context.schemas:
        context.schemas["$derived"] = derived.schema()

    # the aggregates and any calculated expressions in the SELECT should be in $derived
    derived_schema = context.schemas["$derived"]
    context.rebind_schema(
        derived_schema,
        derived_schema.with_columns(
            derived_schema.columns + tuple(col.schema_column for col in node.aggregates)
        ),
    )
    node.schema = context.schemas["$derived"]
    return node, context


# Alias for backward compatibility
visit_aggregate = visit_aggregate_and_group


def visit_distinct(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    from opteryx.planner.binder.project import project_below

    node.columns = []
    project = None if node.on else project_below(self.graph, node)
    if project is not None and project.passthrough_columns:
        # The ORDER BY value is ambiguous once rows collapse into a DISTINCT group. Checked
        # here, not in the planner, because a wildcard's columns are known only once bound.
        raise UnsupportedSyntaxError(
            "With **SELECT DISTINCT**, everything in **ORDER BY** must also appear "
            "in the **SELECT** list - otherwise the rows being ordered are not the "
            "rows being returned. Add the expression to the **SELECT** list, or drop "
            "**DISTINCT**."
        )
    if node.on:
        # Bind the local columns to physical columns
        bound_on, group_contexts = zip(*(inner_binder(col, context) for col in node.on))
        node.on = list(bound_on)
        for col in node.on:
            _reject_variant_key("DISTINCT ON", col)
        from opteryx.planner.binder.binder import merge_schemas

        context.schemas = merge_schemas(*[ctx.schemas for ctx in group_contexts])
        node.columns = get_all_nodes_of_type(node.on, (NodeType.IDENTIFIER,))

    return node, context
