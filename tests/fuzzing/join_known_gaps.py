"""The join fuzzer's defect register.

WHAT THIS IS, AND WHAT IT IS NOT
--------------------------------
A register of engine defects the fuzzer has already found and reported. It is NOT
an allowlist of "errors that are fine", and it is NOT a way to make an inconvenient
failure go away.

The difference is enforced, not asserted. Every entry carries a minimal `repro` that
`test_sql_fuzzer_join.py::test_registered_defect_still_reproduces` executes on every
run and requires to STILL FAIL in the recorded way. So:

  * while a defect is open, the fuzzer does not spend every run re-reporting it;
  * the moment it is fixed the register goes RED and the entry must be deleted,
    which puts the construct straight back into ordinary fuzzing;
  * and an entry cannot be added without a repro that demonstrably fails.

A WRONG ANSWER IS NEVER ABSORBED. The join-algebra identities and the two
metamorphic oracles raise `AssertionError`, which nothing here matches: there is no
entry, and no possible entry, that can silence one. The gate this register gives is
"no NEW failure classes", over a fuzzer whose wrong-answer detection is untouched.

Deliberately kept to defects that are NOT the join fuzzer's to fix. Everything the
join rewrite itself found — the FULL OUTER ARRAY probe payload, the DECIMAL join-key
coercion, ILIKE on VARBINARY — was fixed rather than registered, and is pinned by a
`test_regression_*` in the fuzzer module.

THE HONEST LIMITATION: signature matching is by message substring, so a genuinely
new bug producing an already-registered message would be absorbed into that entry's
count rather than failing the run. Signatures are kept as narrow as the engine's
messages allow, and per-entry hit counts are printed at the end of every run so a
class that suddenly gets much louder is visible.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import List
from typing import Optional


@dataclass(frozen=True)
class RegisteredDefect:
    id: str
    repro: str
    #: Exception class NAME (matched by name so the register need not import every
    #: Opteryx exception type).
    error_type: str
    #: Substring the exception message must contain. "" matches on type alone.
    signature: str
    detail: str


REGISTER: List[RegisteredDefect] = [
    # ─────────────────────────────────────────────────────────────────────────
    # WRONG ANSWER — no exception, just the wrong rows. Absorbed by NOTHING: the
    # `match()` below refuses AssertionError outright, so an oracle violation is
    # always fatal. A WrongAnswer entry is documentation plus a structural
    # exclusion, and is pinned by its own `test_wrong_answer_*` test.
    # ─────────────────────────────────────────────────────────────────────────
    # `asof-using-an-array-key-drops-every-row` was registered here. CLOSED by
    # removing the syntax: ASOF takes its equality keys in ON (architect,
    # 2026-10-10), where an ARRAY key is refused by the type check, and
    # `ASOF ... USING` is refused outright.
    # ─────────────────────────────────────────────────────────────────────────
    # RATIFIED REFUSALS — pinned so they are asserted rather than assumed, and go
    # red if someone implements them without telling the fuzzer.
    # ─────────────────────────────────────────────────────────────────────────
    RegisteredDefect(
        id="theta-join-on-decimal-is-refused",
        repro=(
            "SELECT COUNT(*) FROM testdata.fuzzing.mixed AS a INNER JOIN "
            "testdata.fuzzing.mixed AS b ON a.d_value > b.d_null"
        ),
        error_type="UnsupportedSyntaxError",
        signature="JOINs on DECIMAL types only supports Equals and Not Equals",
        detail=(
            "NOT A DEFECT as far as this fuzzer is concerned — a deliberate binder "
            "refusal (opteryx/planner/binder/join.py), pinned so it is asserted "
            "rather than assumed.\n"
            "A non-equality ON condition on a DECIMAL column is rejected; the same "
            "shape on FLOAT runs. An EQUALITY on DECIMAL runs, and so does an ASOF "
            "MATCH_CONDITION on a DECIMAL column — that takes a different path.\n"
            "The generator declines DECIMAL for theta conjuncts (_theta_conjunct) and "
            "only there, naming this entry. Delete both together if the restriction "
            "is ever lifted."
        ),
    ),
    RegisteredDefect(
        id="right-semi-and-right-anti-are-refused",
        repro=(
            "SELECT COUNT(*) FROM testdata.planets AS r0 RIGHT SEMI JOIN "
            "testdata.satellites AS r1 ON r0.id = r1.planetId"
        ),
        error_type="UnsupportedSyntaxError",
        signature="RIGHT SEMI **JOIN** not supported",
        detail=(
            "NOT A DEFECT — a ratified refusal, pinned so the fuzzer asserts it.\n"
            "`RIGHT SEMI JOIN` and `RIGHT ANTI JOIN` are rejected by the planner with "
            "'use LEFT variations only'. They are pure operand swaps — "
            "`A RIGHT SEMI JOIN B ON p` is exactly `B LEFT SEMI JOIN A ON p`, which "
            "the engine runs — so this is a dialect gap, not a capability gap, and "
            "per architect ruling (2026-08-08) the refusal stands.\n"
            "This entry exists so the refusal cannot change silently: if RIGHT mark "
            "joins are ever implemented this test goes RED, and the fix is to delete "
            "the entry and add them to `_JOIN_TYPES` in the fuzzer — where a comment "
            "points back here."
        ),
    ),
]

_BY_ID = {defect.id: defect for defect in REGISTER}
if len(_BY_ID) != len(REGISTER):
    raise AssertionError("duplicate id in the defect register")


def match(error: BaseException) -> Optional[RegisteredDefect]:
    """The register entry this exception belongs to, if any.

    An `AssertionError` can never match: no entry names that type, because every
    oracle violation in this fuzzer raises one and absorbing a wrong answer is the
    one thing this register must never do.
    """
    name = type(error).__name__
    if name == "AssertionError":
        return None
    message = str(error)
    for defect in REGISTER:
        if defect.error_type != name:
            continue
        if defect.signature and defect.signature not in message:
            continue
        return defect
    return None
