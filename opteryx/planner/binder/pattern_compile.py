"""
Bind-time compilation of RLIKE / NOT RLIKE patterns.

The draken RLIKE kernel accepts only a pre-compiled blob as its pattern; there is
no runtime regex interpreter to fall back to. Compiling the pattern is therefore a
LOWERING, not an optimization, and it lives in the binder, which every query
passes through. It used to live in PredicateRewriteStrategy, and turning that
strategy off (`disable_predicate_rewrite`) handed the raw regex text to the scan's
predicate kernel, so every RLIKE failed with a kernel error.
"""

import re

from opteryx.exceptions import NotSupportedError
from opteryx.expression import NodeType
from opteryx.types import logical_type as _lt


def fresh_literal(literal, *, plan_context):
    """A NEW literal node with `literal`'s fields and its OWN ConstantColumn.

    `build_literal_node(value, identity_of=X)` retypes `X.schema_column` in place,
    and a literal's ConstantColumn can be shared between nodes. Handing it this copy
    instead keeps the original untouched while the rebuilt literal keeps its display
    name.
    """
    name = literal.schema_column.name if literal.schema_column is not None else None
    return literal.replace(schema_column=plan_context.columns.constant(name))


def like_to_regex(pattern: bytes) -> bytes:
    """A SQL LIKE pattern as the tyran regex that matches the same strings.

    LIKE matches the whole value; `%` is any run of bytes, newlines included, and
    `_` is one byte (the byte semantics of LIKE over VARCHAR). tyran parses
    Latin-1, so `\\xHH` is exactly byte HH. A leading or trailing `%` drops the
    anchor on that side instead of becoming `.*`, which keeps the required
    literal at the edge where tyran's prefilters look for it. Returned without
    flags: the caller puts `(?s)` in front.
    """
    pattern = re.sub(rb"%+", b"%", pattern)
    anchor_start = not pattern.startswith(b"%")
    anchor_end = not pattern.endswith(b"%")
    body = pattern[(0 if anchor_start else 1) :]
    body = body if anchor_end else body[:-1]
    out = [b"^"] if anchor_start else []
    for byte in body:
        if byte == 0x25:  # %
            out.append(b".*")
        elif byte == 0x5F:  # _
            out.append(b".")
        elif 0x30 <= byte <= 0x39 or 0x41 <= byte <= 0x5A or 0x61 <= byte <= 0x7A:
            out.append(bytes((byte,)))
        else:
            out.append(b"\\x%02x" % byte)
    if anchor_end:
        out.append(b"$")
    return b"".join(out)


def compile_rlike_pattern(predicate, *, plan_context) -> None:
    """RLike/NotRLike with a literal pattern: compile the pattern with tyran at
    bind time (RE2's parser only) and make the compiled program the node's
    pattern operand.

    The node being bound is updated IN PLACE, never replaced: the plan step that
    owns it (a projection list, a filter) keeps its own reference, and a
    replacement node would leave that reference pointing at an unbound node —
    `SELECT name RLIKE 'u'` then fails with "an output column the engine could not
    resolve". Only the operand is swapped; the original pattern literal is never
    overwritten, so anything else holding it still sees the regex text.

    A non-literal pattern, or one tyran refuses (lookaround, backreferences,
    Unicode classes), raises NotSupportedError here.
    """
    if predicate.value not in ("RLike", "NotRLike"):
        raise AssertionError(f"compile_rlike_pattern called on {predicate.value}")
    if predicate.right.node_type != NodeType.LITERAL:
        raise NotSupportedError(
            "**RLIKE**/REGEXP_LIKE requires a constant pattern — "
            f"got a non-literal expression for {predicate.value}."
        )

    # Already compiled: the pattern operand IS the blob. Compiling it again would
    # read the blob's bytes as a regex. A node is bound more than once when a
    # plan is re-bound (views, CTE bodies).
    if predicate.right.rlike_compiled:
        return

    pattern_value = predicate.right.value
    if pattern_value is None:
        # A typed NULL pattern: draken_rlike answers NULL for every row when its
        # blob operand is NULL, so the pattern becomes a NULL of the blob's type.
        compiled_blob = None
    elif isinstance(pattern_value, str):
        pattern_value = pattern_value.encode("utf8")
    elif not isinstance(pattern_value, bytes):
        raise NotSupportedError(
            f"**RLIKE**/REGEXP_LIKE pattern must be a string constant, got {type(pattern_value)!r}."
        )

    if pattern_value is not None:
        # tyran compiles it for matching only: a literal program, a byte-DFA
        # table, or its general matcher (docs/TYRAN_REGEX_ENGINE_DESIGN.md).
        import tyran

        try:
            compiled_blob = tyran.compile(pattern_value, match_only=True)
        except ValueError as err:
            raise NotSupportedError(
                f"**RLIKE**/REGEXP_LIKE pattern {pattern_value!r} is refused: {err}"
            ) from err

    from opteryx.planner import build_literal_node

    blob = build_literal_node(
        compiled_blob,
        identity_of=fresh_literal(predicate.right, plan_context=plan_context),
        suggested_type=_lt.VARBINARY,
        plan_context=plan_context,
    )
    blob.rlike_compiled = True
    predicate.right = blob
