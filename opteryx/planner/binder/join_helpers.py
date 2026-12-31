# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Join helper functions shared by the binder and join visitor.

Isolated here to break the circular import between common.py (which imports join.py)
and join.py (which needs these functions from common.py).
"""

from typing import TYPE_CHECKING, Dict, List, Optional, Set, Tuple

from opteryx.compiled.structures.expressions import Expression
from opteryx.compiled.structures.expressions import expressions_with
from opteryx.exceptions import (
    AmbiguousIdentifierError,
    ColumnNotFoundError,
    InvalidInternalStateError,
    UnsupportedSyntaxError,
    compose,
    md_code,
    md_syntax,
)
from opteryx.expression import NodeType, get_all_nodes_of_type
from opteryx.expression.formatter import format_expression
from opteryx.models import LogicalColumn
from opteryx.planner.expression_traits import has_volatile_function
from opteryx.types.logical_type import (
    LogicalCategory, _NUMERIC_TYPES, _TEMPORAL_TYPES, _LARGE_OBJECT_TYPES, _STRING_TYPES,
)
from opteryx.compiled.structures.expressions import And
from opteryx.compiled.structures.expressions import Comparison

# Node types that can never be materialised as a column on ONE join leg, whatever
# the relation-name arithmetic says: an aggregate is not a per-row value, a
# subquery is a plan rather than an expression, and a wildcard is not one value.
_UNHOISTABLE_NODE_TYPES = (NodeType.AGGREGATOR, NodeType.SUBQUERY, NodeType.WILDCARD)

if TYPE_CHECKING:  # pragma: no cover
    from opteryx.types.schema import RelationSchema


def _is_numeric_join_coercible(left_type, right_type) -> bool:
    """Return True when join-side implicit numeric coercion is safe."""
    if left_type in (LogicalCategory.BOOLEAN, LogicalCategory.NULL) or right_type in (
        LogicalCategory.BOOLEAN,
        LogicalCategory.NULL,
    ):
        return False
    return left_type in (LogicalCategory.INTEGER, LogicalCategory.FLOAT, LogicalCategory.DECIMAL) and right_type in (
        LogicalCategory.INTEGER,
        LogicalCategory.FLOAT,
        LogicalCategory.DECIMAL,
    )


def _unparenthesised(node: Expression) -> Expression:
    """`node` without its parentheses: `(p.id)` is still the column `p.id`."""
    while node.node_type == NodeType.NESTED:
        node = node.centre
    return node


def get_mismatched_condition_column_types(
    node: Expression, relaxed: bool = False, allow_numeric_join_coercion: bool = False
) -> dict:
    """
    Checks that the types of the fields involved a comparison are the same on both sides.

    Parameters:
        node: Node
            The condition node representing the condition.

    Returns:
        a dictionary describing the columns
    """
    if node.node_type in (NodeType.AND, NodeType.OR, NodeType.XOR):
        left_mismatches = get_mismatched_condition_column_types(
            node.left, relaxed, allow_numeric_join_coercion
        )
        right_mismatches = get_mismatched_condition_column_types(
            node.right, relaxed, allow_numeric_join_coercion
        )
        return left_mismatches or right_mismatches

    elif node.node_type == NodeType.COMPARISON_OPERATOR:
        if node.value in (
            "Arrow",
            "LongArrow",
            "AtQuestion",
            "AtArrow",
            # IPv4 CIDR containment is INHERENTLY mixed-type: an address operand
            # (INTEGER category) against a CIDR string. Matching operand types
            # would be the bug here, not the exemption.
            "IPContainedBy",
            "IPContains",
        ) or node.value.startswith(("AllOp", "AnyOp")):
            return None  # Some ops are meant to have different types
        left_type = node.left.schema_column.category if node.left.schema_column else None
        left_display_ct = (
            node.left.schema_column.column_type if node.left.schema_column else None
        )
        if node.value in ("InList", "NotInList"):
            # The right side is an ARRAY literal; the type that must agree with
            # the left operand is the array's ELEMENT type, not LC.ARRAY itself.
            # Without this, a mistyped IN-list (`int_col IN ('Earth')`) sails
            # through here and is only caught later — or not at all — by
            # kernel strictness deep in execution (see the architect's report:
            # rewrite_in_to_eq's single-member IN retype is the only remaining
            # guard, and a looser kernel would turn this into silent wrong rows).
            right_ct = node.right.type if type(node.right) in expressions_with("type") else None
            right_type = right_ct.element.category if right_ct is not None and right_ct.element is not None else None
            right_display_ct = right_ct.element if right_ct is not None else None
        else:
            right_type = node.right.schema_column.category if node.right.schema_column else None
            right_display_ct = (
                node.right.schema_column.column_type if node.right.schema_column else None
            )

        if left_type and right_type and left_type != right_type:
            if (
                allow_numeric_join_coercion
                and _unparenthesised(node.left).node_type == NodeType.IDENTIFIER
                and _unparenthesised(node.right).node_type == NodeType.IDENTIFIER
                and _is_numeric_join_coercible(left_type, right_type)
            ):
                return None
            if (
                relaxed
                and (left_type in _NUMERIC_TYPES and right_type in _NUMERIC_TYPES)
                or (left_type in _TEMPORAL_TYPES and right_type in _TEMPORAL_TYPES)
                or (left_type in _NUMERIC_TYPES and right_type in _TEMPORAL_TYPES)
                or (left_type in _TEMPORAL_TYPES and right_type in _NUMERIC_TYPES)
                or (left_type in _LARGE_OBJECT_TYPES and right_type in _LARGE_OBJECT_TYPES)
                or (left_type in _STRING_TYPES and right_type in _STRING_TYPES)
                or (left_type is None or right_type is None)
            ):
                return None
            if left_type == LogicalCategory.NULL or right_type == LogicalCategory.NULL:
                return None  # None comparisons are allowed
            if (
                node.left.node_type == NodeType.COMPARISON_OPERATOR
                or node.right.node_type == NodeType.COMPARISON_OPERATOR
                or node.left.node_type == NodeType.BINARY_OPERATOR
                or node.right.node_type == NodeType.BINARY_OPERATOR
                or node.left.node_type == NodeType.EXTRACTION_OPERATOR
                or node.right.node_type == NodeType.EXTRACTION_OPERATOR
            ):
                return None  # it's compound so don't make a decision here
            # Prefer the full ColumnType string (e.g. "IPV4") over the bare
            # LogicalCategory name (e.g. "INTEGER") — IPV4 is a UINT32 refined
            # by a logical descriptor, so its category alone under-reports the
            # type and misleads the user about what column they're looking at.
            return {
                "left_column": _operand_label(node.left),
                "left_type": str(left_display_ct) if left_display_ct is not None else left_type.name,
                "left_node": node.left,
                "right_column": _operand_label(node.right),
                "right_type": str(right_display_ct)
                if right_display_ct is not None
                else right_type.name,
                "right_node": node.right,
            }

    return None  # if we reach here, it means we didn't find any inconsistencies


def extract_join_fields(
    condition_node: Expression,
    left_relation_names: List[str],
    right_relation_names: List[str],
) -> Tuple[List, List, List[Expression]]:
    """
    Extracts join fields from a condition node that may have multiple ANDed conditions.

    Parameters:
        condition_node: Node
            The condition node in the join clause.
        left_relation_names: List[str]
            Names of the left relations.
        right_relation_names: List[str]
            Names of the right relations.

    Returns:
        Tuple[List, List, List[Node]]
            The identities participating in the join from the left and right
            tables, followed by the Eq conjuncts that could NOT be turned into a
            key pair because an operand is an expression rather than a column.

    That third list is a RETURN VALUE and not an exception on purpose. An
    expression operand is not a permanent rejection — `JoinKeyMaterializationStrategy`
    turns one into a real key by projecting it as a column on its own leg — so the
    callers need to tell "cannot be a key here" from "cannot be a key at all", and
    they each answer it differently: the binder rejects only what nothing can hoist,
    the pushdown strategies decline the conversion and leave a Filter in place. It
    was previously signalled by raising `UnsupportedSyntaxError`, which those
    strategies caught to steer themselves — control flow through an exception, which
    the engineering contract bans, and which cannot carry the "hoistable?" answer
    anyway.
    """
    left_fields = []
    right_fields = []
    unkeyed: List[Expression] = []

    if condition_node.node_type == NodeType.AND:
        left_fields_1, right_fields_1, unkeyed_1 = extract_join_fields(
            condition_node.left, left_relation_names, right_relation_names
        )
        left_fields_2, right_fields_2, unkeyed_2 = extract_join_fields(
            condition_node.right, left_relation_names, right_relation_names
        )

        left_fields.extend(left_fields_1)
        left_fields.extend(left_fields_2)

        right_fields.extend(right_fields_1)
        right_fields.extend(right_fields_2)

        unkeyed.extend(unkeyed_1)
        unkeyed.extend(unkeyed_2)

    elif condition_node.node_type == NodeType.COMPARISON_OPERATOR and condition_node.value == "Eq":
        if any(
            [
                condition_node.left.node_type not in (NodeType.IDENTIFIER, NodeType.LITERAL),
                condition_node.right.node_type not in (NodeType.IDENTIFIER, NodeType.LITERAL),
            ]
        ):
            return left_fields, right_fields, [condition_node]
        # A key pairs two column references; a literal side names no relation.
        if (
            condition_node.left.node_type == NodeType.IDENTIFIER
            and condition_node.right.node_type == NodeType.IDENTIFIER
        ):
            if (
                condition_node.left.source in left_relation_names
                and condition_node.right.source in right_relation_names
            ):
                left_fields.append(condition_node.left.schema_column.identity)
                right_fields.append(condition_node.right.schema_column.identity)
            elif (
                condition_node.left.source in right_relation_names
                and condition_node.right.source in left_relation_names
            ):
                right_fields.append(condition_node.left.schema_column.identity)
                left_fields.append(condition_node.right.schema_column.identity)

    return left_fields, right_fields, unkeyed


def _operand_label(operand) -> str:
    """How a type-mismatch message names one side of a comparison: `source.name`
    for a column reference (`name` for a lambda's parameter, which has no source),
    the expression itself for anything else."""
    if operand.node_type == NodeType.IDENTIFIER:
        if operand.source is None:
            return operand.value
        return f"{operand.source}.{operand.value}"
    if operand.node_type == NodeType.SUBQUERY:
        return "subquery"
    return format_expression(operand)


def _identifier_leg(
    identifier: Expression, left_relation_names: List[str], right_relation_names: List[str]
) -> Optional[str]:
    """Which join leg a bound IDENTIFIER belongs to, or None if neither.

    `.source` is the alias the identifier was WRITTEN with and is what
    `extract_join_fields` matches on, so it is what a hoist decision has to agree
    with. `schema_column.origin` is the fallback for an identifier that resolved
    without being qualified in the SQL.
    """
    candidates: Set[str] = set()
    if identifier.source is not None:
        candidates.add(identifier.source)
    schema_column = identifier.schema_column
    origin = schema_column.origin if schema_column is not None else None
    if origin:
        candidates.update(origin)
    if not candidates:
        return None
    if candidates <= set(left_relation_names or ()):
        return "left"
    if candidates <= set(right_relation_names or ()):
        return "right"
    return None


def hoistable_operand_leg(
    expression: Expression, left_relation_names: List[str], right_relation_names: List[str]
) -> Optional[str]:
    """The join leg `expression` could be materialised on as a column, or None.

    THE ONE DEFINITION of "this ON-clause operand can become a join key". The
    Binder asks it to decide whether to reject the query; JoinKeyMaterializationStrategy
    asks it to decide what to project. They must not drift: a Binder that accepts
    what the strategy will not hoist leaks a generic "unaligned key lists" refusal
    from the compiler instead of a message naming the operand.

    None covers three different "no"s the callers do not need to tell apart:
    nothing to hoist (a bare column or literal), not a deterministic per-row
    function of one leg, or it straddles both legs — which is a theta condition,
    not a key.
    """
    if expression is None:
        return None
    if expression.node_type in (NodeType.IDENTIFIER, NodeType.LITERAL):
        return None  # already a key, or contributes none — nothing to project
    if expression.schema_column is None:
        return None  # unbound: no identity to key the materialised column by
    if get_all_nodes_of_type(expression, _UNHOISTABLE_NODE_TYPES):
        return None
    if has_volatile_function(expression):
        # Projecting it changes evaluation from once-per-pair to once-per-row.
        # Same posture as constant folding and group-key reduction: never
        # relocate an expression whose value is not a function of its inputs.
        return None

    identifiers = get_all_nodes_of_type(expression, (NodeType.IDENTIFIER,))
    if not identifiers:
        return None  # a constant expression names no leg and keys nothing

    legs = {_identifier_leg(identifier, left_relation_names, right_relation_names) for identifier in identifiers}
    if len(legs) != 1:
        return None
    return legs.pop()


def band_operand_leg(
    expression: Expression, left_relation_names: List[str], right_relation_names: List[str]
) -> Optional[str]:
    """The single join leg `expression` reads from, or None if it is not exactly one.

    The BAND-bound counterpart to `hoistable_operand_leg`, and deliberately not the
    same function: that one answers "what would I have to PROJECT", so it returns
    None for a bare IDENTIFIER (nothing to project) and for a LITERAL (names no leg).
    A band bound asks a different question — "whose rows does this value depend on"
    — and `l.event_time <= f.flow_start` has a bare identifier as its bound. Reusing
    `hoistable_operand_leg` here would refuse the motivating shape.

    A constant bound returns None on purpose: `l.event_time <= TIMESTAMP '...'` is a
    single-relation filter that belongs on the scan, not a band across a join.

    Everything `hoistable_operand_leg` refuses for soundness is refused here too and
    for the same reasons — an aggregate is not a per-row value, and a volatile
    function evaluated once per probe row instead of once per pair is a different
    query.
    """
    if expression is None:
        return None
    if get_all_nodes_of_type(expression, _UNHOISTABLE_NODE_TYPES):
        return None
    if has_volatile_function(expression):
        return None
    identifiers = get_all_nodes_of_type(expression, (NodeType.IDENTIFIER,))
    if not identifiers:
        return None
    legs = {
        _identifier_leg(identifier, left_relation_names, right_relation_names)
        for identifier in identifiers
    }
    if len(legs) != 1:
        return None
    return legs.pop()


def plan_join_key_hoists(
    conjunct: Expression, left_relation_names: List[str], right_relation_names: List[str]
) -> Optional[List[Tuple[Expression, str]]]:
    """How an Eq conjunct carrying expression operand(s) could become an equi-join key.

    Returns the (expression, leg) pairs to materialise — one entry when a single
    operand is an expression, two when both are — or None when no projection makes
    this conjunct a key. Never returns an empty list: a conjunct with nothing to
    hoist is already a key and never reaches here.

    Both operands must land on OPPOSITE legs. `CAST(p.a) = CAST(p.b)` is hoistable
    twice over and still not a join key — it is a filter on one leg — and folding it
    into the key lists would pair a leg with itself.
    """
    if conjunct.node_type != NodeType.COMPARISON_OPERATOR or conjunct.value != "Eq":
        return None
    if conjunct.left is None or conjunct.right is None:
        return None

    legs: List[str] = []
    hoists: List[Tuple[Expression, str]] = []
    for operand in (conjunct.left, conjunct.right):
        if operand.node_type == NodeType.IDENTIFIER:
            leg = _identifier_leg(operand, left_relation_names, right_relation_names)
            if leg is None:
                return None
            legs.append(leg)
            continue
        leg = hoistable_operand_leg(operand, left_relation_names, right_relation_names)
        if leg is None:
            return None
        legs.append(leg)
        hoists.append((operand, leg))

    if set(legs) != {"left", "right"} or not hoists:
        return None
    return hoists


def reject_unhoistable_join_operands(
    unkeyed: List[Expression], left_relation_names: List[str], right_relation_names: List[str]
) -> None:
    """Raise for any Eq conjunct in `unkeyed` that no projection can turn into a key.

    Conjuncts that CAN be hoisted are left alone — JoinKeyMaterializationStrategy
    projects them onto their leg and rebuilds the key lists. This is the Binder's
    half of that split, and it is where the message lands because the Binder is the
    last phase that still sits next to the user's SQL.
    """
    for conjunct in unkeyed:
        if plan_join_key_hoists(conjunct, left_relation_names, right_relation_names) is not None:
            continue

        offenders = [
            operand
            for operand in (conjunct.left, conjunct.right)
            if operand is not None
            and operand.node_type not in (NodeType.IDENTIFIER, NodeType.LITERAL)
        ]

        # Report the reason this operand is not a key, not the generic one. The
        # four are genuinely different problems with four different fixes, and a
        # message that names the wrong one sends the user to rewrite the part of
        # their query that was fine.
        for operand in offenders:
            rendered = md_code(format_expression(operand))
            if get_all_nodes_of_type(operand, _UNHOISTABLE_NODE_TYPES):
                raise UnsupportedSyntaxError(
                    compose(
                        f"A {md_syntax('JOIN')} condition joins values row by row, and "
                        f"{rendered} has no per-row value",
                        f"Compute it in a subquery or {md_syntax('CTE')} and join on the "
                        f"resulting column",
                    )
                )
            if has_volatile_function(operand):
                raise UnsupportedSyntaxError(
                    compose(
                        f"A {md_syntax('JOIN')} condition needs a key that is the same "
                        f"every time it is read, and {rendered} is not",
                        "Materialise the value before the join if you need to join on it",
                    )
                )

        # Every operand could be computed on SOME leg, so what is wrong is where
        # they land: either an operand draws on both relations, or both operands
        # draw on the same one. Neither is an equi-join key, and neither is fixed
        # by projecting it — the condition belongs in WHERE.
        straddling = [
            md_code(format_expression(operand))
            for operand in offenders
            if hoistable_operand_leg(operand, left_relation_names, right_relation_names) is None
        ]
        if straddling:
            raise UnsupportedSyntaxError(
                compose(
                    f"A {md_syntax('JOIN')} key is computed from one side of the join, "
                    f"and {' and '.join(straddling)} draws on both",
                    f"A condition spanning both relations goes in {md_syntax('WHERE')}, "
                    f"not {md_syntax('ON')}",
                )
            )
        raise UnsupportedSyntaxError(
            compose(
                f"A {md_syntax('JOIN')} matches one relation against the other, and both "
                f"sides of "
                f"{md_code(format_expression(conjunct))} come from the same relation",
                f"A condition over a single relation goes in {md_syntax('WHERE')}, not "
                f"{md_syntax('ON')}",
            )
        )


def locate_using_column(
    schemas: Dict[str, "RelationSchema"], relation_names: List[str], field: str, side: str
) -> Tuple[str, object]:
    """Find the ONE column named `field` on a join leg, for USING / NATURAL JOIN.

    Returns `(schema_key, schema_column)`: the key in `schemas` that holds it, and
    the column itself.

    Two places can hold it:

      * a relation named on the leg, in its own schema; or
      * the merged column of a USING / NATURAL JOIN lower down the leg. That column
        was taken OUT of its relations' schemas and lives in a `$shared-*` schema,
        which is not named on the leg - it belongs to the leg when every relation it
        was merged from is on it (`origin`). Without this, `a JOIN b USING (id)
        JOIN c USING (id)` could not see the `id` the first join produced.

    Two DISTINCT columns (different identities) is ambiguous and raises - e.g. the
    left input of `a JOIN b ON a.id = b.id NATURAL JOIN c` carries both a.id and
    b.id, and which one the join pairs on is undefined; standard SQL refuses it.
    The same identity reachable twice (a subquery alongside the scans beneath it) is
    one column, not two.
    """
    leg = set(relation_names)
    found: List[Tuple[str, object]] = []
    seen_identities: Set[bytes] = set()

    def _consider(schema_key: str, schema) -> None:
        schema_column = schema.column(field)
        if schema_column is None or schema_column.identity in seen_identities:
            return
        schema.refuse_shared_name(field)
        seen_identities.add(schema_column.identity)
        found.append((schema_key, schema_column))

    for relation_name in relation_names:
        schema = schemas.get(relation_name)
        if schema is not None:
            _consider(relation_name, schema)
    for schema_key, schema in schemas.items():
        if not schema_key.startswith("$shared-"):
            continue
        schema_column = schema.column(field)
        if schema_column is None:
            continue
        origin = schema_column.origin
        if origin and set(origin) <= leg:
            _consider(schema_key, schema)

    if len(found) > 1:
        holders = [key if not key.startswith("$shared-") else "/".join(col.origin)
                   for key, col in found]
        raise AmbiguousIdentifierError(
            message=f"Column '{field}' appears more than once in the {side} side of a "
            f"**JOIN ... USING** or **NATURAL JOIN** (in `{holders[0]}` and "
            f"`{holders[1]}`), so which one to join on is ambiguous. Use "
            f"**JOIN ... ON** and name the columns explicitly."
        )
    if not found:
        raise ColumnNotFoundError(
            message=f"JOIN ... USING references column '{field}', which is not present "
            f"in the {side} side of the join."
        )
    return found[0]


def convert_using_to_on(
    using_fields: Set[str],
    left_relation_names: List[str],
    right_relation_names: List[str],
    schemas: Dict[str, "RelationSchema"],
    *,
    arena,
) -> Expression:
    """
    Converts USING fields to the equivalent ON condition.

    Each field is equated ONCE, between the relation on the left leg that actually
    holds it and the relation on the right leg that actually holds it. A leg can
    name more than one relation - a NATURAL JOIN or USING whose left input is the
    RESULT of a preceding join names every relation beneath it - and a given field
    lives in only one of them.

    This used to loop over the left x right product, rebuilding the full set of
    conditions for every pair and appending each to an `all_conditions` list that
    was then thrown away: the function returned `conditions[0]`, the leftover local
    from the LAST pair. On a multi-relation leg that silently discarded every
    other relation's conjuncts, and asked for columns off relations that never had
    them - `a.p = b.r NATURAL JOIN c` on {q, s} built `b.q = c.q` and raised
    ColumnNotFoundError naming a column the user never wrote.

    `schemas` is the binding context's schema map; a relation name with no schema
    in it is skipped rather than raising, matching `_pop_using_column`.

    Parameters:
        using_fields: Set[str]
            Common fields to join on.
        left_relation_names: List[str]
            Names of the relations on the left leg.
        right_relation_names: List[str]
            Names of the relations on the right leg.
        schemas: Dict[str, RelationSchema]
            Schemas for every relation in scope, used to place each field.

    Returns:
        Node
            The condition node representing the ON clause.
    """

    def _relation_holding(field: str, relation_names: List[str], side: str) -> str:
        # The ON names the column by a relation ON THE LEG - that is what
        # extract_join_fields sides it by. A merged USING column lives in a
        # `$shared-*` schema, so it is named by one of the relations it was merged
        # from, which resolves to it through `origin`.
        schema_key, schema_column = locate_using_column(schemas, relation_names, field, side)
        if schema_key in relation_names:
            return schema_key
        return schema_column.origin[0]

    # Sorted, not set-iteration order: the conjuncts are built into the plan, and a
    # set of strings does not iterate in a stable order between runs.
    conditions = []
    for field in sorted(using_fields):
        condition = Comparison(
            value="Eq",
            do_not_create_column=True,
            arena=arena,
        )
        condition.left = LogicalColumn(
            node_type=NodeType.IDENTIFIER,
            source=_relation_holding(field, left_relation_names, "left"),
            source_column=field,
            arena=arena,
        )
        condition.right = LogicalColumn(
            node_type=NodeType.IDENTIFIER,
            source=_relation_holding(field, right_relation_names, "right"),
            source_column=field,
            arena=arena,
        )
        conditions.append(condition)

    if not conditions:
        raise InvalidInternalStateError(
            "A JOIN ... USING was built with no columns to join on."
        )

    # Fold into a balanced tree of ANDed conditions
    while len(conditions) > 1:
        folded = []
        for i in range(0, len(conditions), 2):
            if i + 1 < len(conditions):
                and_node = And(do_not_create_column=True, arena=arena)
                and_node.left = conditions[i]
                and_node.right = conditions[i + 1]
                folded.append(and_node)
            else:
                folded.append(conditions[i])
        conditions = folded

    return conditions[0]
