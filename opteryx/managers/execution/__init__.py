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
    # result as parquet natively (Session.query_to_parquet). Every statement kind
    # is written: a data pipeline by its own compiled plan, anything else through
    # `_write_materialized`.

    # Check if this plan has a statistics-only result (no execution needed)
    stats_result = getattr(plan, "_statistics_only_result", None)
    if stats_result is not None and write_spec is not None:
        return _write_materialized(
            plan, [stats_result], ResultType.TABULAR, telemetry, trace_sink, cancel, write_spec
        )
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
        results, result_type = serial_execute(plan, telemetry=telemetry, cancel=cancel)
        if write_spec is not None:
            return _write_materialized(
                plan, results, result_type, telemetry, trace_sink, cancel, write_spec
            )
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


def _write_materialized(plan, results, result_type, telemetry, trace_sink, cancel, write_spec):
    """Write a result that is not a native data pipeline's through the parquet
    result writer (compiler.compile_materialized_to_native), so query_to_parquet
    takes every statement kind (ruled 2026-12-17).

    EXPLAIN and SHOW have run by now and their rows are built: they are written
    as any result is. A receipt (SET, DDL, INSERT, MERGE, OPTIMIZE) has no rows:
    nothing is written but the empty manifest, its message joins the telemetry as
    a streamed statement's does, and its count is the statement's row count.

    What the session needs and the engine's Done does not carry - the columns,
    and a receipt's count - is left on the plan as `materialized_write`, beside
    `_statistics_only_result`, for Session._stream_parquet."""
    from draken.morsels.morsel import Morsel

    from opteryx import EOS
    from opteryx.models import NonTabularResult
    from opteryx.types.logical_type import column_type_from_vector

    from .compiler import execute_native

    morsels = []
    columns = []
    receipt_rows = None
    if result_type == ResultType.NON_TABULAR:
        if not isinstance(results, NonTabularResult):
            raise InvalidInternalStateError(
                f"a non-tabular statement returned {type(results).__name__}, not a receipt"
            )
        if results.message is not None:
            telemetry.add_message(results.message)
        receipt_rows = results.record_count
    else:
        for item in results:
            if item is None or item is EOS:
                continue
            if not isinstance(item, Morsel):
                raise InvalidInternalStateError(
                    f"a tabular statement yielded {type(item).__name__}, not a morsel"
                )
            item.materialize()
            morsels.append(item)
        if morsels:
            first = morsels[0]
            for name in first.column_names:
                columns.append(
                    (
                        name.decode("utf-8") if isinstance(name, bytes) else name,
                        column_type_from_vector(first.column(name)),
                    )
                )

    plan.materialized_write = (columns, receipt_rows)
    generator, _ = execute_native(
        plan,
        telemetry=telemetry,
        trace_sink=trace_sink,
        cancel=cancel,
        write_spec=write_spec,
        materialized=(morsels, columns),
    )
    return _with_optional_gc_disabled(generator), ResultType.TABULAR
