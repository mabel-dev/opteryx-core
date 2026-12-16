import gc
from typing import Any, Generator

from opteryx import config
from opteryx.exceptions import InvalidInternalStateError

from .serial_engine import ResultType
from .serial_engine import execute as serial_execute
from .serial_engine import is_special_op

def _with_optional_gc_disabled(
    results: Generator[Any, None, None],
) -> Generator[Any, None, None]:
    """Wrap result iteration with optional GC disable/restore for diagnostics."""
    if not config.OPTERYX_DISABLE_GC_DURING_QUERY:
        yield from results
        return

    gc_was_enabled = gc.isenabled()
    if gc_was_enabled:
        gc.disable()

    try:
        yield from results
    finally:
        if gc_was_enabled:
            gc.enable()


def execute(plan, telemetry, trace_sink=None, *, cancel, write_spec=None):
    # trace_sink: an optional opteryx.models.trace_bundle.TraceBundle the native
    # engine populates as a side effect of teardown, when tracing is armed — see
    # docs/EXECUTION_TRACING_DESIGN.md. Deliberately NOT part of telemetry (see
    # TraceBundle's docstring for why); only execute_native's data pipeline path
    # produces spans, so it is the only branch below that receives it.
    # write_spec: a ResultWriteSpec (opteryx/models/result_write.py) - write the
    # result as parquet natively (Session.query_to_parquet); a data pipeline only.

    # Check if this plan has a statistics-only result (no execution needed)
    stats_result = getattr(plan, "_statistics_only_result", None)
    if stats_result is not None:
        # Return a generator that yields just the result (no EOS)
        def statistics_only_generator():
            yield stats_result

        results, result_type = statistics_only_generator(), ResultType.TABULAR
        return _with_optional_gc_disabled(results), result_type

    # Validate query plan to ensure it's acyclic
    if not plan.is_acyclic():
        raise InvalidInternalStateError("Query plan is cyclic, cannot execute.")

    # Shared CTE bodies are plans in their own right.
    for body in plan.plan_context.physical_shared_ctes.values():
        if not body.is_acyclic():
            raise InvalidInternalStateError("Shared CTE body plan is cyclic, cannot execute.")

    # Triage by plan head. Non-pipeline special operations (EXPLAIN / SET / SHOW /
    # INSERT / DDL) run on serial_engine — they have no morsel pipeline to drive
    # and never parallelise. EVERY data pipeline (SELECT and friends) is compiled to
    # the native pipeline-graph engine (src/cpp/engine/) and runs 100% natively —
    # THE data executor, no second engine, no fallback. A plan the native engine has
    # no operator for raises NotSupportedError at compile time (hard-cutover posture;
    # see the engine_cutover_decisions memory).
    if is_special_op(plan[plan.exit_point()]):
        if write_spec is not None:
            from opteryx.exceptions import UnsupportedSyntaxError

            raise UnsupportedSyntaxError(
                "query_to_parquet writes the result of a query; EXPLAIN, SHOW, SET, "
                "INSERT and DDL statements cannot be written."
            )
        results, result_type = serial_execute(plan, telemetry=telemetry, cancel=cancel)
    else:
        from .compiler import execute_native

        results, result_type = execute_native(
            plan, telemetry=telemetry, trace_sink=trace_sink, cancel=cancel,
            write_spec=write_spec,
        )

    if result_type == ResultType.TABULAR:
        return _with_optional_gc_disabled(results), result_type

    # The one place every non-tabular result passes through, and it runs once
    # per STATEMENT - so this is where a statement's receipt ("14 rows deleted
    # in `x`") is surfaced. Not in the session: `_execute_statements` returns
    # only the LAST statement's result, so a receipt read there would be the
    # only one a semicolon-separated batch ever reported. `telemetry.messages`
    # accumulates across the batch and carries all of them.
    #
    # `results` is a NonTabularResult on every branch above - there is no
    # shape to test for, and an operator that produced nothing to say leaves
    # `message` as None rather than inventing a sentence.
    if results.message is not None:
        telemetry.add_message(results.message)
    return results, result_type
