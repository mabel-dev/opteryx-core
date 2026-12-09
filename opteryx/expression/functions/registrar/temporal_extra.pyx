from typing import List

from opteryx.expression.functions import (
    FunctionDefinition,
    FunctionOverload,
    KernelSpec,
    LifecycleSpec,
    ParameterSpec,
    ReturnSpec,
)


def get_builtin_temporal_extra_functions() -> List[FunctionDefinition]:
    """Temporal functions with parameter-dependent return types.

    The actual kernel implementations live in the `implementations.temporal`
    module.

    EXTRACT's return type used to be computed by a resolver over the `part`
    literal, for parts that produced a `double` (`julian`) or a `date` (`date`).
    Neither part exists: the `part` domain below is CLOSED, and every part in it
    returns an INT64, so the resolver only hid a fixed type behind a function
    call. It is declared fixed here instead.
    """
    # Local import to avoid heavy top-level imports / circular deps.

    return [
        FunctionDefinition(
            name="EXTRACT",
            aliases=(),
            category="temporal",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Extract a part from a date/timestamp.",
            documentation=(
                "Extracts a named part from a date or timestamp. The supported parts are "
                "year, quarter, month, day, hour, minute, second and epoch - the list is "
                "closed, and a part outside it is refused. From a TIME: hour, minute, "
                "second, millisecond and microsecond."
            ),
            overloads=(
                FunctionOverload(
                    id="EXTRACT_2",
                    parameters=(
                        ParameterSpec(
                            name="part",
                            type_family="string",
                            constant_only=True,
                            # The parts draken_date_part actually implements
                            # (_EXTRACT_PARTS in compiled_expression.pyx), plus
                            # `epoch`. This IS the closed set, and it is enforced:
                            # `week`, `dow`, `doy`, `julian` and `date` are NOT
                            # among them, and each is refused at plan time.
                            #
                            # `epoch` has no draken_date_part part id and never
                            # reaches that kernel — EXTRACT(EPOCH FROM x) is
                            # normalised to UNIXTIME(x) while the logical plan is
                            # built, which is the same value and is native. It is
                            # in the domain because it is accepted SQL, not
                            # because the kernel answers it.
                            domain=(
                                "year", "quarter", "month", "day",
                                "hour", "minute", "second", "epoch",
                            ),
                            documentation=(
                                "The part to extract. Sub-day parts (hour, minute, second) "
                                "require a TIMESTAMP operand — over a DATE the kernel refuses "
                                "them ('sub-day part of a DATE'), so a DATE operand accepts "
                                "only year, quarter, month, day and epoch. `epoch` is Unix "
                                "epoch SECONDS as an INTEGER, identical to TO_UNIXTIME."
                            ),
                        ),
                        ParameterSpec(
                            name="date", type_family="datetime", excludes=("TIME", "INTERVAL")
                        ),
                    ),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_INT64),
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=4761.27,
                    ),
                ),
                FunctionOverload(
                    id="EXTRACT_time",
                    parameters=(
                        ParameterSpec(
                            name="part",
                            type_family="string",
                            constant_only=True,
                            # A TIME has no date, so only its time-of-day fields.
                            # millisecond/microsecond are the fraction of the second
                            # as a field (BigQuery), as second is the whole seconds.
                            domain=("hour", "minute", "second", "millisecond", "microsecond"),
                            documentation=(
                                "The part to extract from a TIME: hour (0-23), minute (0-59), "
                                "second (0-59), millisecond (0-999) or microsecond (0-999999), "
                                "the last two being the fraction of the second."
                            ),
                        ),
                        ParameterSpec(name="time", type_family="time"),
                    ),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_INT64),
                    kernel=KernelSpec(
                        engine="draken",
                        id="time",
                        cost_us_per_million=4761.27,
                    ),
                ),
            ),
        ),
    ]
