# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Parquet row-group predicate evaluation — Phase 1: min/max statistics pruning.

Uses the column-level min/max values recorded in the Parquet footer to decide
whether a row group can be skipped entirely *before* issuing any I/O for its
column chunks.

Design contract
---------------
- **Fail open**: if statistics are absent, the row group is kept.
- **No false negatives**: a row group is only pruned when it is *impossible*
  for any value in [col_min, col_max] to satisfy the predicate.  In the
  presence of null values this is still safe because null comparisons are
  false in SQL, so a row that would have matched is never a null row.
- **[col_min, col_max] does not contain NaN.**  Parquet excludes NaN from
  min/max by spec (rugo's own writer skips it —
  ``rugo/src/parquet/_parquet_writer.hpp``) while draken ranks NaN ABOVE every
  value (architect-locked 2026-05-22, ``draken/ops/float_ops.h``).  A NaN is
  therefore a real, matchable value of a FLOAT column that the bounds cannot
  see, and the operators whose prune test rests on the upper bound are declined
  for float columns — see :func:`_nan_invisible_to_bounds`.
- Type errors or unsupported operators silently suppress pruning for that
  predicate — correctness over performance.
- Column-op-literal comparisons, ``BETWEEN`` and ``IN (literal, ...)`` (all
  AND-combined) are handled.  OR clauses and non-literal expressions are passed
  through untouched (i.e. row group is not pruned for them).
"""

from __future__ import annotations

import datetime
import decimal
from typing import Any
from typing import List
from typing import Optional
from typing import Tuple

# Supported comparison operators (as used in NodeType.COMPARISON_OPERATOR nodes).
_PRUNABLE_OPS = frozenset({"Eq", "NotEq", "Gt", "GtEq", "Lt", "LtEq"})

# Physical types whose stored representation is a bare temporal integer whose
# meaning depends on a domain: DATE32 stores days, TIMESTAMP64 stores unit-scaled
# ticks (s/ms/us/ns), TIME32/TIME64 store time-of-day ticks. Row-group pruning
# compares these raw integers directly, so two temporal operands are only
# order-comparable when they share both the physical type and (where applicable)
# the unit.
_TEMPORAL_PHYSICALS = None  # lazily populated from DrakenType on first use

# Physical types that can hold a NaN. NaN is a VALUE (validity bit set), ranked
# above every finite and ±inf by draken's total order, but Parquet deliberately
# leaves it out of min/max — so for these columns [col_min, col_max] is not the
# column's value range and the ops below cannot be decided from it.
_FLOAT_PHYSICALS = None  # lazily populated from DrakenType on first use

# Ops whose prune test asserts something about values ABOVE col_max, or asserts
# that the group is a single value. A NaN row satisfies every one of them while
# sitting outside the bounds:
#   Gt/GtEq    NaN > v and NaN >= v are TRUE for every non-NaN v, so
#              `col_max <= v` does not prove "nothing matches".
#   NotEq      `col_min == col_max == v` proves every NON-NaN value is v; a NaN
#              in the same group still satisfies `NaN != v`.
#   NotInList  same shape as NotEq.
# The remaining ops are sound on a float column: a NaN row never satisfies
# `< v`, `<= v`, `= v` or `IN (...)` for non-NaN v, so pruning them by the
# bounds over the non-NaN values is exactly right. A NaN *literal* is refused
# separately (`_nan_literal`) — the bounds say nothing about it in any direction.
_NAN_UNSOUND_OPS = frozenset({"Gt", "GtEq", "NotEq", "NotInList"})


def _temporal_physicals():
    """The lazily-built `_TEMPORAL_PHYSICALS` frozenset (see its comment above)."""
    global _TEMPORAL_PHYSICALS
    if _TEMPORAL_PHYSICALS is None:
        from opteryx.types.logical_type import DrakenType

        _TEMPORAL_PHYSICALS = frozenset(
            {
                DrakenType.DATE32,
                DrakenType.TIMESTAMP64,
                DrakenType.TIME32,
                DrakenType.TIME64,
            }
        )
    return _TEMPORAL_PHYSICALS


def _temporal_domain_mismatch(col_node, literal_node) -> bool:
    """True when *col* and *literal* are both temporal but occupy different raw
    domains — DATE32 (days) vs TIMESTAMP64 (microseconds), or two TIMESTAMP64s
    with different units.

    Row-group pruning compares a column's raw decoded min/max against the
    literal's raw materialised value. Those integers are only order-comparable
    within one domain: DATE32 stores days, TIMESTAMP64[us] stores microseconds,
    etc. A cross-domain raw compare silently prunes the wrong row groups (a bare
    DATE column vs a ``::TIMESTAMP`` literal pruned every row group -> 0 rows).
    When the domains differ we decline the pushdown; the residual native filter
    (``draken_temporal_cmp``, which promotes both sides to nanoseconds) then
    produces the correct answer.
    """
    _temporal_physicals()

    col_sc = col_node.schema_column
    col_ct = col_sc.column_type if col_sc is not None else None
    lit_ct = literal_node.type
    # An IN-list literal is typed as the ARRAY of its elements
    # (ARRAY<TIMESTAMP[us]>, stamped by the binder / predicate rewriter); the
    # domain question is about the ELEMENT, so unwrap it — the ARRAY wrapper's
    # own physical (DRAKEN_ARRAY) is never temporal and would wave a
    # unit-mismatched temporal IN list straight into the raw bounds compare.
    if lit_ct is not None and lit_ct.element is not None:
        lit_ct = lit_ct.element
    if col_ct is None or lit_ct is None:
        return False

    col_phys = col_ct.physical
    lit_phys = lit_ct.physical
    if col_phys not in _TEMPORAL_PHYSICALS or lit_phys not in _TEMPORAL_PHYSICALS:
        return False  # not both temporal — not a temporal-domain question
    if col_phys != lit_phys:
        return True  # e.g. DATE32 (days) vs TIMESTAMP64 (ticks)

    # Same physical type: only the unit can still differ (TIMESTAMP64/TIME*).
    col_logical = col_ct.logical
    lit_logical = lit_ct.logical
    col_unit = col_logical.unit if col_logical is not None else None
    lit_unit = lit_logical.unit if lit_logical is not None else None
    return col_unit != lit_unit

def _nan_invisible_to_bounds(col_node, op: str) -> bool:
    """True when *op* cannot be decided from *col*'s min/max because the column
    may hold a NaN that those bounds do not cover.

    Only FLOAT32/FLOAT64 can hold a NaN, so only they are affected — every other
    column's min/max really does bound its values. When the column's type cannot
    be read we answer True: "correctness over performance" means an unprovable
    column is treated as possibly-float rather than assumed safe.

    This is why `WHERE f > c` no longer prunes row groups on a float column. It
    is not a heuristic that can be tuned away — a Parquet footer written to spec
    does not record whether the chunk held a NaN, so there is nothing to consult.
    Recording a NaN count at write time is what would give the pruning back.
    """
    if op not in _NAN_UNSOUND_OPS:
        return False

    global _FLOAT_PHYSICALS
    if _FLOAT_PHYSICALS is None:
        from opteryx.types.logical_type import DrakenType

        _FLOAT_PHYSICALS = frozenset({DrakenType.FLOAT32, DrakenType.FLOAT64})

    col_sc = col_node.schema_column
    col_ct = col_sc.column_type if col_sc is not None else None
    if col_ct is None:
        return True  # type unreadable — cannot prove the column is NaN-free
    return col_ct.physical in _FLOAT_PHYSICALS


def _nan_literal(value: Any) -> bool:
    """True when *value* is a NaN, or is a list/tuple/set containing one.

    A NaN literal is outside [col_min, col_max] in the same way a NaN value is,
    so no bound test can decide a predicate against it — in EITHER direction.
    `col = NaN` matches only the NaN rows the bounds cannot see, and `col <= NaN`
    matches EVERY row because NaN is the top of the order. Refusing the whole
    triple keeps that reasoning in one place rather than resting on Python's IEEE
    comparisons happening to return False and so happening to fail open.
    """
    if isinstance(value, float):
        return value != value  # only NaN is not equal to itself
    if isinstance(value, (list, tuple, set)):
        return any(isinstance(v, float) and v != v for v in value)
    return False


_INVERT_OP = {
    "Gt": "Lt",
    "GtEq": "LtEq",
    "Lt": "Gt",
    "LtEq": "GtEq",
    "Eq": "Eq",
    "NotEq": "NotEq",
}


_DECLINE = object()


def _decimal_bound_literal(col_node, value: Any) -> Any:
    """`value` in the domain a DECIMAL column's decoded bounds live in, or _DECLINE.

    rugo decodes DECIMAL statistics to exact `decimal.Decimal` (`decode_value`),
    but a decimal-point literal arrives as a Python float, and a float compares
    against a Decimal by its exact binary value: 7.70 is 7.7000000000000001776...,
    which is ABOVE a row group's `Decimal('7.70')` max, so `d = 7.70` pruned the
    one row group holding the value. The literal is taken as `Decimal(str(value))`
    - the same reading `rescale_decimal_literal` gives the predicate the engine
    actually runs (shortest-roundtrip repr recovers the decimal as written) - so
    the pruner and the filter agree on what the literal means. No rounding is
    needed for soundness: the column's values lie on its scale grid, and an exact
    comparison against an exact literal never excludes a value the filter keeps.

    DECIMAL128 declines: the engine's decimal-literal rewrite does not cover it,
    so there is no established reading of the literal to agree with, and a pruner
    that guesses differently from the filter drops rows. Declining only loses
    pruning. Non-DECIMAL columns pass through unchanged.
    """
    col_sc = col_node.schema_column
    col_ct = col_sc.column_type if col_sc is not None else None
    physical = getattr(getattr(col_ct, "physical", None), "name", "")
    if physical == "DECIMAL128":
        return _DECLINE
    if physical != "DECIMAL":
        return value
    if isinstance(value, bool):
        return _DECLINE
    if isinstance(value, decimal.Decimal):
        return value
    if isinstance(value, (int, float)):
        return decimal.Decimal(str(value))
    return _DECLINE


def extract_predicate_stats(conditions) -> List[Tuple[str, str, Any]]:
    """Convert pushed-down condition Nodes to ``(col_name, op, value)`` triples.

    Only simple ``identifier op literal`` comparisons are extracted.
    Unsupported predicates are silently dropped — the caller must *not*
    assume the returned list covers every condition.

    Args:
        conditions: List of ``Node`` objects from ``ParquetReadNode.predicates``.

    Returns:
        ``[(column_name, operator, literal_value), ...]`` where *column_name*
        matches the physical Parquet column name (not the identity alias).
    """
    if not conditions:
        return []
    result = []
    for node in conditions:
        between_stats = _try_extract_between(node)
        if between_stats:
            result.extend(between_stats)
            continue
        in_stat = _try_extract_in(node)
        if in_stat is not None:
            result.append(in_stat)
            continue
        func_stat = _try_extract_str_func(node)
        if func_stat is not None:
            result.append(func_stat)
            continue
        stat = _try_extract(node)
        if stat is not None:
            result.append(stat)
    return result


def _try_extract_str_func(node) -> Optional[Tuple[str, str, Any]]:
    """Return ``(col_name, "_STARTS_WITH"/"_ENDS_WITH"/"InStr"/"NotInStr"/"IInStr"/"NotIInStr",
    pattern_bytes)`` for a LIKE/ILIKE-rewritten string-match FUNCTION node, or None.

    These are the case-sensitive prefix/suffix/substring predicates the optimizer
    produces from ``col LIKE 'p%'`` / ``'%s'`` / ``'%x%'``, and ``col NOT LIKE
    '%x%'``. They are pure per-value predicates, so the dictionary decode-skip
    can evaluate them against the unique values, and the parquet page search
    (docs/PARQUET_PAGE_SEARCH_DESIGN.md) on raw page bytes. Used only by those
    two; ``_rg_passes_predicates_native`` and ``row_group_may_satisfy`` ignore
    these op tags (fail-open).

    ``IInStr`` / ``NotIInStr`` (``ILIKE '%x%'``) are searched with an ASCII case
    fold on bytes (docs/PARQUET_PAGE_SEARCH_CI_DESIGN.md §2), so the needle leaves
    here ASCII-lowercased. That is the kernel's own fold for a VARCHAR/VARBINARY
    subject; for NVARCHAR (a Unicode fold) it is exact only for an all-ASCII
    needle, so a non-ASCII needle on NVARCHAR, or any other subject type, is
    declined. The ``_CI_*`` affix variants are not extracted.
    """
    if node is None:
        return None

    from opteryx.expression import NodeType

    if node.value not in ("_STARTS_WITH", "_ENDS_WITH", "InStr", "NotInStr", "IInStr", "NotIInStr"):
        return None
    # Two node shapes carry the same rewritten predicate, and BOTH have to be
    # read here. The optimizer's LIKE rewrite emits a COMPARISON_OPERATOR with
    # left/right (and `parameters` None); a FUNCTION node with two parameters is
    # the other spelling. Matching only FUNCTION silently returned [] for every
    # `col LIKE '%x%'`, which left `predicates` empty at the scan and so left the
    # dictionary decode-skip (and the bloom decode-skip that shares the same
    # `dict_preds_` guard) permanently disarmed — an optimization that looked
    # wired end-to-end but could never fire.
    if node.node_type == NodeType.FUNCTION:
        params = node.parameters
        if not params or len(params) != 2:
            return None
        col_node, pat_node = params[0], params[1]
    elif node.node_type == NodeType.COMPARISON_OPERATOR:
        col_node, pat_node = node.left, node.right
        if col_node is None or pat_node is None:
            return None
    else:
        return None
    if col_node.node_type != NodeType.IDENTIFIER or pat_node.node_type != NodeType.LITERAL:
        return None
    col_sc = col_node.schema_column
    if col_sc is None:
        return None
    col_name = col_sc.name
    if not col_name:
        return None
    if node.value in ("IInStr", "NotIInStr"):
        needle = pat_node.value
        if type(needle) is str:
            needle = needle.encode("utf-8")
        if type(needle) is not bytes:
            return None
        # The fold is chosen by the subject's planned type: no type, no proof.
        if col_sc.column_type is None:
            return None
        subject = col_sc.column_type.physical.name
        if subject not in ("VARCHAR", "VARBINARY", "NVARCHAR"):
            return None
        if subject == "NVARCHAR" and not needle.isascii():
            return None
        # bytes.lower() folds A-Z only: the ASCII fold the page search applies.
        return (col_name, node.value, needle.lower())
    return (col_name, node.value, pat_node.value)


def _try_extract_in(node) -> Optional[Tuple[str, str, Any]]:
    """Return ``(col_name, "InList"/"NotInList", [values])`` for an IN node, or None.

    Only ``identifier IN (literal, literal, ...)`` is extracted: the right-hand
    side must be a single LITERAL whose value is a concrete list/tuple/set of
    scalars. Anything else (subquery IN, expression IN) is skipped.
    """
    if node is None:
        return None

    from opteryx.expression import NodeType

    if node.node_type != NodeType.COMPARISON_OPERATOR:
        return None
    op = node.value
    if op not in ("InList", "NotInList"):
        return None

    left, right = node.left, node.right
    if left is None or right is None:
        return None
    if left.node_type != NodeType.IDENTIFIER or right.node_type != NodeType.LITERAL:
        return None

    col_sc = left.schema_column
    if col_sc is None:
        return None
    col_name = col_sc.name
    if not col_name:
        return None

    # Decline a cross-domain temporal IN list (e.g. DATE column IN (::TIMESTAMP,
    # ...)) — the raw min/max compare would be domain-blind; residual filter runs.
    if _temporal_domain_mismatch(left, right):
        return None
    # A temporal column whose IN-list element type is unknowable (no literal
    # type, or an ARRAY<VARIANT> stamp) cannot be PROVEN same-domain, and the
    # raw bounds compare is only sound inside one domain — decline; the
    # residual filter (unit-converted in_list blob) answers correctly.
    # _temporal_domain_mismatch cannot cover this: it answers False when either
    # side's type is missing, which is right for its Eq/BETWEEN callers (their
    # scalar literals always carry a type) but not for a membership list.
    col_ct = col_sc.column_type
    if col_ct is not None and col_ct.physical in _temporal_physicals():
        lit_ct = right.type
        elem_ct = getattr(lit_ct, "element", None) if lit_ct is not None else None
        if elem_ct is None or elem_ct.physical not in _temporal_physicals():
            return None

    # NotInList on a float column, or any IN list carrying a NaN, cannot be
    # decided by the bounds — see `_nan_invisible_to_bounds`.
    if _nan_invisible_to_bounds(left, op):
        return None

    values = right.value
    if not isinstance(values, (list, tuple, set)):
        return None
    if _nan_literal(values):
        return None

    normalized = []
    for value in values:
        if isinstance(value, datetime.date) and not isinstance(value, datetime.datetime):
            value = datetime.datetime.combine(value, datetime.time.min)
        value = _decimal_bound_literal(left, value)
        if value is _DECLINE:
            return None  # one unreadable member makes the whole list unprovable
        normalized.append(value)

    return (col_name, op, normalized)


def _try_extract_between(node) -> List[Tuple[str, str, Any]]:
    """Decompose a BETWEEN node into two GtEq/LtEq triples for row-group pruning."""
    if node is None:
        return []

    from opteryx.expression import NodeType

    if node.node_type != NodeType.BETWEEN:
        return []
    if node.left is None or node.right is None or node.centre is None:
        return []
    if node.left.node_type != NodeType.IDENTIFIER:
        return []
    if node.right.node_type != NodeType.LITERAL or node.centre.node_type != NodeType.LITERAL:
        return []

    col_sc = node.left.schema_column
    if col_sc is None:
        return []
    col_name = col_sc.name
    if not col_name:
        return []

    # Decline the whole BETWEEN if either bound is a cross-domain temporal literal
    # (e.g. DATE column BETWEEN two ``::TIMESTAMP`` bounds) — same reasoning as
    # `_try_extract`; the residual native filter still evaluates it correctly.
    if _temporal_domain_mismatch(node.left, node.right) or _temporal_domain_mismatch(
        node.left, node.centre
    ):
        return []

    lower_inclusive, upper_inclusive = node.value  # (bool, bool)
    lower_op = "GtEq" if lower_inclusive else "Gt"
    upper_op = "LtEq" if upper_inclusive else "Lt"

    lower_val = node.right.value
    upper_val = node.centre.value
    if isinstance(lower_val, datetime.date) and not isinstance(lower_val, datetime.datetime):
        lower_val = datetime.datetime.combine(lower_val, datetime.time.min)
    if isinstance(upper_val, datetime.date) and not isinstance(upper_val, datetime.datetime):
        upper_val = datetime.datetime.combine(upper_val, datetime.time.min)

    if _nan_literal(lower_val) or _nan_literal(upper_val):
        return []

    lower_val = _decimal_bound_literal(node.left, lower_val)
    upper_val = _decimal_bound_literal(node.left, upper_val)
    if lower_val is _DECLINE or upper_val is _DECLINE:
        return []

    # The arms are independent conjuncts, so they are declined independently. On
    # a float column the lower arm (Gt/GtEq) is the unsound one — a NaN row is
    # >= every bound — while the upper arm still prunes correctly, because a NaN
    # is never <= a non-NaN bound. BETWEEN therefore keeps half its pruning on
    # floats rather than losing all of it.
    stats = []
    if not _nan_invisible_to_bounds(node.left, lower_op):
        stats.append((col_name, lower_op, lower_val))
    if not _nan_invisible_to_bounds(node.left, upper_op):
        stats.append((col_name, upper_op, upper_val))
    return stats


def _try_extract(node) -> Optional[Tuple[str, str, Any]]:
    """Return ``(col_name, op, value)`` for a simple comparison Node, or None."""
    if node is None:
        return None

    # Import here to avoid circular imports at module load time.
    from opteryx.expression import NodeType

    if node.node_type != NodeType.COMPARISON_OPERATOR:
        return None

    op = node.value
    if op not in _PRUNABLE_OPS:
        return None

    left, right = node.left, node.right
    if left is None or right is None:
        return None

    # Normalise so the identifier is always on the left.
    if left.node_type == NodeType.IDENTIFIER and right.node_type == NodeType.LITERAL:
        pass  # already normalised
    elif right.node_type == NodeType.IDENTIFIER and left.node_type == NodeType.LITERAL:
        left, right = right, left
        op = _INVERT_OP.get(op, op)
    else:
        return None  # not a col-op-literal — skip

    col_sc = left.schema_column
    if col_sc is None:
        return None
    col_name = col_sc.name
    if not col_name:
        return None

    # A DATE column vs a ``::TIMESTAMP`` literal (or unit-mismatched temporals)
    # cannot be pruned by a raw min/max compare — decline and let the residual
    # native filter handle it (see `_temporal_domain_mismatch`).
    if _temporal_domain_mismatch(left, right):
        return None

    value = right.value

    # Normalise datetime.date to datetime.datetime so comparisons with rugo's
    # microsecond-epoch timestamps don't blow up on mixed-type ordering.
    if isinstance(value, datetime.date) and not isinstance(value, datetime.datetime):
        value = datetime.datetime.combine(value, datetime.time.min)

    # A NaN the bounds cannot see would satisfy this op, or the literal is itself
    # a NaN — either way min/max cannot disprove the predicate.
    if _nan_invisible_to_bounds(left, op) or _nan_literal(value):
        return None

    value = _decimal_bound_literal(left, value)
    if value is _DECLINE:
        return None

    return (col_name, op, value)


def _can_prune_rowgroup(op: str, value: Any, col_min: Any, col_max: Any) -> bool:
    """Return True when the predicate *definitely* has no matching rows in [col_min, col_max].

    Pruning semantics (rg values in closed interval [col_min, col_max]):

    +--------+-----------------------------------------+
    | op     | prune when                              |
    +========+=========================================+
    | Gt     | col_max <= value  (nothing > value)     |
    | GtEq   | col_max <  value  (nothing >= value)    |
    | Lt     | col_min >= value  (nothing < value)     |
    | LtEq   | col_min >  value  (nothing <= value)    |
    | Eq     | value < col_min or value > col_max      |
    | NotEq  | col_min == col_max == value (all equal) |
    | InList | no list value in [col_min, col_max]     |
    | NotInList | col_min == col_max and it is excluded|
    +--------+-----------------------------------------+

    For ``InList``/``NotInList`` ``value`` is the list of candidate literals.

    Every row of this table assumes the row group's values all lie in
    ``[col_min, col_max]``. That assumption is FALSE for a float column holding a
    NaN, and it is not restored here — the unsound ``(column, op)`` pairs never
    reach this function because :func:`_nan_invisible_to_bounds` refuses to emit
    a triple for them at extraction. The rule is stated once, there, so that this
    evaluator and its Cython twin (``_rg_passes_predicates_native`` in
    ``pool_reader.pyx``) cannot disagree about it.
    """
    if col_min is None or col_max is None:
        return False
    try:
        if op == "Eq":
            return value < col_min or value > col_max
        if op == "NotEq":
            return col_min == col_max == value
        if op == "Gt":
            return col_max <= value
        if op == "GtEq":
            return col_max < value
        if op == "Lt":
            return col_min >= value
        if op == "LtEq":
            return col_min > value
        if op == "InList":
            # Prune only when *no* candidate value can fall in [col_min, col_max].
            # An empty list matches nothing, so any() is False -> prune.
            return not any(col_min <= v <= col_max for v in value)
        if op == "NotInList":
            # Safe to prune only when the whole group is a single value that the
            # exclusion list removes (mirrors NotEq).
            return col_min == col_max and col_min in value
    except TypeError:
        # Incomparable types (incl. a NULL in the IN list) — don't prune.
        pass
    return False


def row_group_may_satisfy(rg_meta: dict, predicates: List[Tuple[str, str, Any]]) -> bool:
    """Return True if the row group *may* contain rows that satisfy all predicates.

    Returns False (prune) when any single AND predicate can be definitively
    disproved by the column's min/max statistics.

    Args:
        rg_meta: Row group metadata dict as returned by rugo (contains
                 ``"columns"`` list, each with ``"name"``, ``"min"``, ``"max"``).
        predicates: ``[(col_name, op, value), ...]`` from
                    :func:`extract_predicate_stats`.

    Returns:
        ``False`` if the row group can be skipped, ``True`` if it must be read.
    """
    if not predicates:
        return True

    # Build col_name → stats for O(1) lookup.
    col_by_name = {col["name"]: col for col in rg_meta.get("columns", [])}

    for col_name, op, value in predicates:
        col_stats = col_by_name.get(col_name)
        if col_stats is None:
            continue  # column not present in this file — fail open
        if _can_prune_rowgroup(op, value, col_stats.get("min"), col_stats.get("max")):
            return False  # pruned

    return True
