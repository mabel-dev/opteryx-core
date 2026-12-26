"""
Bind-time compilation of RLIKE / NOT RLIKE patterns and of REGEXP_REPLACE /
REGEXP_EXTRACT / REGEXP_COUNT calls.

The draken regex kernels accept only a pre-compiled blob as their pattern; there is
no runtime regex interpreter to fall back to. Compiling the pattern is therefore a
LOWERING, not an optimization, and it lives in the binder, which every query
passes through. It used to live in PredicateRewriteStrategy, and turning that
strategy off (`disable_predicate_rewrite`) handed the raw regex text to the scan's
predicate kernel, so every RLIKE failed with a kernel error. The REGEXP_* functions
were compiled there too, which also left them without a kernel in the steps that
rewrite never visits (ORDER BY, JOIN ... ON, PARTITION BY).
"""

import re

from opteryx.exceptions import InvalidFunctionParameterError
from opteryx.exceptions import NotSupportedError
from opteryx.exceptions import UnsupportedSyntaxError
from opteryx.expression import NodeType
from opteryx.expression import format_expression
from opteryx.types import logical_type as _lt


# Each regex function, and the internal function whose kernel takes its compiled program.
TYRAN_FUNCTIONS = {
    "REGEXP_REPLACE": "_TYRAN_REPLACE",
    "REGEXP_EXTRACT": "_TYRAN_EXTRACT",
    "REGEXP_COUNT": "_TYRAN_COUNT",
}


def fresh_literal(literal, *, plan_context):
    """A NEW literal node with `literal`'s fields and its OWN ConstantColumn.

    `build_literal_node(value, identity_of=X)` retypes `X.schema_column` in place,
    and a literal's ConstantColumn can be shared between nodes. Handing it this copy
    instead keeps the original untouched while the rebuilt literal keeps its display
    name.
    """
    name = literal.schema_column.name if literal.schema_column is not None else None
    return literal.replace(schema_column=plan_context.columns.constant(name))


def like_to_regex(pattern: bytes, literal_at=frozenset()) -> bytes:
    """A SQL LIKE pattern as the tyran regex that matches the same strings.

    LIKE matches the whole value; `%` is any run of bytes, newlines included, and
    `_` is one byte (the byte semantics of LIKE over VARCHAR), except at the
    offsets in `literal_at`, where an ESCAPE made them text. tyran parses
    Latin-1, so `\\xHH` is exactly byte HH. A leading or trailing `%` drops the
    anchor on that side instead of becoming `.*`, which keeps the required
    literal at the edge where tyran's prefilters look for it. Returned without
    flags: the caller puts `(?s)` in front.
    """
    out = []
    for offset, byte in enumerate(pattern):
        if byte == 0x25 and offset not in literal_at:  # %
            if not out or out[-1] != b".*":
                out.append(b".*")
        elif byte == 0x5F and offset not in literal_at:  # _
            out.append(b".")
        elif 0x30 <= byte <= 0x39 or 0x41 <= byte <= 0x5A or 0x61 <= byte <= 0x7A:
            out.append(bytes((byte,)))
        else:
            out.append(b"\\x%02x" % byte)
    if out == [b".*"]:
        return b""
    if out and out[0] == b".*":
        del out[0]
    else:
        out.insert(0, b"^")
    if out[-1] == b".*":
        del out[-1]
    else:
        out.append(b"$")
    return b"".join(out)


def unescape_like(pattern: bytes, escape: bytes):
    """A LIKE pattern with its ESCAPE characters removed, and the offsets in the
    result where a `%` or `_` is text rather than a wildcard."""
    out = bytearray()
    literal_at = set()
    offset = 0
    while offset < len(pattern):
        if pattern.startswith(escape, offset):
            offset += len(escape)
            if pattern.startswith(escape, offset):
                if escape in (b"%", b"_"):
                    literal_at.add(len(out))
                out += escape
                offset += len(escape)
                continue
            if pattern[offset : offset + 1] not in (b"%", b"_"):
                raise UnsupportedSyntaxError(
                    "In a **LIKE** pattern the `ESCAPE` character must be followed by `%`, `_` "
                    "or itself. To match the escape character as text, write it twice."
                )
            literal_at.add(len(out))
        out.append(pattern[offset])
        offset += 1
    return bytes(out), literal_at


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
    if predicate.right.compiled_from is not None:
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
    blob.compiled_from = format_expression(predicate.right)
    predicate.right = blob


def _utf8_bytes(value):
    return value.encode("utf8") if isinstance(value, str) else value


def compile_regexp_call(function, resolved, *, telemetry, plan_context) -> None:
    """REGEXP_REPLACE / REGEXP_EXTRACT / REGEXP_COUNT, its operands bound: compile
    the constant pattern (and replacement template) with tyran and make the node a
    call to its _TYRAN_* function. Updated IN PLACE, for compile_rlike_pattern's
    reason. A NULL operand becomes a NULL program, which answers NULL for every row.
    """
    from opteryx.planner import build_literal_node
    from opteryx.planner.optimizer.strategies.constant_folding import fold_constants

    name = resolved.function_definition.name
    subject = function.parameters[0]
    # Folded here because the optimizer's folding runs after binding: `'a' || 'b'`
    # is a constant pattern.
    operands = [
        fold_constants(operand, telemetry, plan_context=plan_context)
        for operand in function.parameters[1:]
    ]
    for i, operand in enumerate(operands, start=1):
        if operand.node_type != NodeType.LITERAL:
            raise InvalidFunctionParameterError(
                f"**{name}** argument {i + 1} (`{resolved.selected_overload.parameters[i].name}`) "
                "could not be reduced to a constant when the query was planned. It is compiled "
                "once for the whole column, so it cannot be a column, and not every constant "
                "expression can be evaluated that early; write the value as a literal."
            )

    values = [operand.value for operand in operands]
    program = None
    group = 0
    if None not in values:
        import tyran

        template = None
        if name == "REGEXP_REPLACE":
            template = _utf8_bytes(values[1])
        try:
            program = tyran.compile(_utf8_bytes(values[0]), template)
        except ValueError as err:
            raise InvalidFunctionParameterError(str(err), function=name) from err
        regex = tyran.Regex(program)

        if name == "REGEXP_EXTRACT":
            telemetry.optimization_regex_extract_to_tyran += 1
            # no group named: the first capture group, else the whole match
            group = values[1] if len(values) == 2 else min(regex.group_count, 1)
            if type(group) is not int or not 0 <= group <= regex.group_count:
                raise InvalidFunctionParameterError(
                    f"group must be an integer from 0 to {regex.group_count}, the pattern's "
                    f"capture groups; got {group!r}",
                    function=name,
                )
        elif name == "REGEXP_COUNT":
            telemetry.optimization_regex_count_to_tyran += 1
        # one counter per tier, so EXPLAIN says when the slow path runs
        elif regex.tier == "literal":
            telemetry.optimization_regex_replace_to_tyran_literal += 1
        elif regex.tier == "class-run":
            telemetry.optimization_regex_replace_to_tyran_class_run += 1
        elif regex.tier == "steps":
            telemetry.optimization_regex_replace_to_tyran_steps += 1
        else:
            telemetry.optimization_regex_replace_to_tyran_general += 1

    blob = build_literal_node(
        program,
        identity_of=fresh_literal(operands[0], plan_context=plan_context),
        suggested_type=_lt.VARBINARY,
        plan_context=plan_context,
    )
    if program is not None:
        # The group stays a parameter of its own.
        sources = operands[:1] if name == "REGEXP_EXTRACT" else operands
        blob.compiled_from = ",".join(format_expression(operand) for operand in sources)
    parameters = [subject, blob]
    if name == "REGEXP_EXTRACT":
        parameters.append(
            build_literal_node(group, suggested_type=_lt.INT64, plan_context=plan_context)
        )
    function.value = TYRAN_FUNCTIONS[name]
    function.parameters = parameters
