from opteryx.expression.functions import ParameterSpec

# Use package-level helper to construct concise FunctionDefinition entries.
# LogicalCategory imported via __init__.pyx (textually included); canonical ColumnTypes also in scope.


def get_builtin_temporal_functions() -> list:
    """Full temporal function set (registrar entries)."""

    # Parameter shortcuts
    _part = ParameterSpec(
        name="part",
        type_family="string",
        constant_only=True,
        # DATEDIFF's unit set — verified against the engine, not copied from the
        # prose. It is WIDER than TRUNC's and TIME_BUCKET's (millisecond and
        # microsecond are differences, not truncation boundaries), which is
        # exactly why the domain belongs on the parameter and not in a shared
        # "date parts" paragraph.
        # Singular and plural, as _DIFF_PARTS in compiled_expression.pyx reads them.
        domain=(
            "year", "years", "quarter", "quarters", "month", "months",
            "week", "weeks", "day", "days", "hour", "hours",
            "minute", "minutes", "second", "seconds",
            "millisecond", "milliseconds", "microsecond", "microseconds",
        ),
    )
    # `datetime`, not `temporal`: every kernel below takes DATE or TIMESTAMP
    # only, and `temporal` would bind TIME/INTERVAL straight into a raw
    # kernel TypeError.
    _not_calendar = ("TIME", "INTERVAL")
    _date = ParameterSpec(name="date", type_family="datetime", excludes=_not_calendar)
    # A TIME is read as the instant on 1970-01-01, so only time-of-day work applies.
    _time = ParameterSpec(name="time", type_family="time")

    # Implementations are provided by the temporal implementation module.

    # TIME_BUCKET's width, shared by its two overloads.
    _magnitude = ParameterSpec(
        name="magnitude",
        type_family="numeric",
        # A bucket WIDTH: a whole number of `units`, at least one.
        # `numeric` alone made -125533.0000 a legal argument, and the
        # engine then answered with a raw
        # `TypeError: Failed to extract integer scalar from constant
        # vector` for the DECIMAL and a bare "outside the c-native
        # kernel set" refusal for the negative. A FLOAT magnitude IS
        # accepted (2.0 buckets by 2), so the exclusion is DECIMAL
        # specifically, not "non-integer".
        minimum=1,
        excludes=("DECIMAL",),
    )
    # Units inside one day, the only ones a TIME takes (it has no date).
    _time_units = ("hour", "hours", "minute", "minutes", "second", "seconds")

    return [
        FunctionDefinition(
            name="TIME_BUCKET",
            aliases=(),
            category="misc",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Bucket date into fixed-width intervals.",
            documentation=(
                "Floors a DATE or TIMESTAMP to the start of its fixed-width bucket, giving a "
                "TIMESTAMP. A TIME is bucketed by second, minute or hour from midnight and "
                "stays a TIME."
            ),
            overloads=(
                FunctionOverload(
                    id="TIME_BUCKET_default",
                    parameters=(
                        _magnitude,
                        ParameterSpec(
                            name="units",
                            type_family="string",
                            constant_only=True,
                            # Singular and plural, as _BUCKET_UNITS in
                            # compiled_expression.pyx reads them.
                            domain=(
                                "year", "years", "quarter", "quarters", "month", "months",
                                "week", "weeks", "day", "days", "hour", "hours",
                                "minute", "minutes", "second", "seconds",
                            ),
                        ),
                        _date,
                    ),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_TIMESTAMP()),
                    kernel=KernelSpec(engine="draken", id="default", cost_us_per_million=1.08),
                ),
                FunctionOverload(
                    id="TIME_BUCKET_time",
                    parameters=(
                        _magnitude,
                        ParameterSpec(
                            name="units", type_family="string", constant_only=True, domain=_time_units
                        ),
                        _time,
                    ),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_TIME()),
                    kernel=KernelSpec(engine="draken", id="time", cost_us_per_million=1.08),
                ),
            ),
        ),
        FunctionDefinition(
            name="DATEDIFF",
            aliases=("DATE_DIFF",),
            category="misc",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Difference between two dates in the specified unit.",
            documentation=(
                "The difference from start to end (end minus start) in the given part, as an "
                "INTEGER, over two DATE or TIMESTAMP values, or two TIME values in parts up to "
                "hour. A TIME has no day, so 23:00 to 01:30 is a negative difference, never "
                "the next day."
            ),
            overloads=(
                FunctionOverload(
                    id="DATEDIFF_default",
                    parameters=(
                        _part, _date,
                        ParameterSpec(name="end", type_family="datetime", excludes=_not_calendar),
                    ),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_INT64),
                    kernel=KernelSpec(engine="draken", id="default", cost_us_per_million=2280.32),
                ),
                FunctionOverload(
                    id="DATEDIFF_time",
                    parameters=(
                        ParameterSpec(
                            name="part",
                            type_family="string",
                            constant_only=True,
                            # Parts up to hour: a TIME has no day to count.
                            domain=(
                                "hour", "hours", "minute", "minutes", "second", "seconds",
                                "millisecond", "milliseconds", "microsecond", "microseconds",
                            ),
                        ),
                        ParameterSpec(name="start", type_family="time"),
                        ParameterSpec(name="end", type_family="time"),
                    ),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_INT64),
                    kernel=KernelSpec(engine="draken", id="time", cost_us_per_million=2280.32),
                ),
            ),
        ),
        FunctionDefinition(
            name="TIMEDIFF",
            aliases=("TIME_DIFF",),
            category="misc",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Whole hours from time1 to time2.",
            documentation=(
                "Gives the whole hours from time1 to time2 (time2 minus time1) as an "
                "INTEGER: positive when time2 is later, negative when it is earlier. A "
                "part hour is dropped toward zero, so swapping the arguments only flips "
                "the sign - 8 hours 15 minutes is 8 one way and -8 the other. Takes two "
                "DATE or TIMESTAMP values, or two TIME values; a TIME has no day, so "
                "23:00 to 01:00 is -22. For other units use DATEDIFF."
            ),
            overloads=(
                FunctionOverload(
                    id="TIMEDIFF_default",
                    parameters=(
                        ParameterSpec(
                            name="time1", type_family="datetime", excludes=_not_calendar,
                            documentation="The start: a DATE or TIMESTAMP.",
                        ),
                        ParameterSpec(
                            name="time2", type_family="datetime", excludes=_not_calendar,
                            documentation="The end: a DATE or TIMESTAMP.",
                        ),
                    ),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_INT64),
                    kernel=KernelSpec(engine="draken", id="default", cost_us_per_million=2331.70),
                ),
                FunctionOverload(
                    id="TIMEDIFF_time",
                    parameters=(
                        ParameterSpec(name="time1", type_family="time", documentation="The start: a TIME."),
                        ParameterSpec(name="time2", type_family="time", documentation="The end: a TIME."),
                    ),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_INT64),
                    kernel=KernelSpec(engine="draken", id="time", cost_us_per_million=2331.70),
                ),
            ),
        ),
        FunctionDefinition(
            name="FORMAT_TIMESTAMP",
            aliases=("FORMAT_DATE",),
            category="misc",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Format date/timestamp as string (BigQuery FORMAT_TIMESTAMP/FORMAT_DATE convention: pattern first).",
            documentation=(
                "Formats a DATE, TIMESTAMP or TIME with a strftime pattern, pattern first. "
                "`%f` is the microseconds, six digits. A TIME takes only time-of-day "
                "specifiers (%H %k %I %l %M %S %f %p %P %T %R %r %X); a date specifier is "
                "refused."
            ),
            overloads=(
                FunctionOverload(
                    id="FORMAT_TIMESTAMP_default",
                    parameters=(ParameterSpec(name="pattern", type_family="string", constant_only=True), _date),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_VARCHAR),
                    kernel=KernelSpec(engine="draken", id="default", cost_us_per_million=33455.82),
                ),
                FunctionOverload(
                    id="FORMAT_TIMESTAMP_time",
                    parameters=(ParameterSpec(name="pattern", type_family="string", constant_only=True), _time),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_VARCHAR),
                    kernel=KernelSpec(engine="draken", id="time", cost_us_per_million=33455.82),
                ),
            ),
        ),
        _make(
            "FROM_UNIXTIME",
            _CT_TIMESTAMP(),
            (
                ParameterSpec(
                    name="ts",
                    type_family="numeric",
                    # Epoch SECONDS. The kernel's own limit is far wider (~year
                    # 294247, where the microsecond tick stops fitting int64),
                    # but a TIMESTAMP outside year 1..9999 cannot be materialised
                    # at all — it surfaced as a raw
                    # `ValueError: year must be in 1..9999`. These are the exact
                    # inclusive endpoints of that window.
                    minimum=-62135596800,
                    maximum=253402300799,
                ),
            ),
            cost=685.61,
            summary="Convert Unix timestamp to TIMESTAMP.",
        ),
        FunctionDefinition(
            name="UNIXTIME",
            aliases=("TO_UNIXTIME",),
            category="misc",
            volatility="immutable",
            deterministic=True,
            lifecycle=LifecycleSpec(status="active"),
            summary="Convert TIMESTAMP to Unix epoch seconds.",
            documentation=(
                "Converts a DATE or TIMESTAMP to whole Unix epoch seconds as an INTEGER; "
                "sub-second detail is discarded. With no argument, gives the epoch "
                "seconds at which the query's connection was opened - the same value as "
                "UNIXTIME(NOW())."
            ),
            overloads=(
                FunctionOverload(
                    id="UNIXTIME_default",
                    parameters=(_date,),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_INT64),
                    kernel=KernelSpec(
                        engine="draken",
                        id="default",
                        cost_us_per_million=517.15,
                    ),
                ),
                # Never executed: the binder folds a zero-argument call to a
                # constant (constant.pyx, fixed_value_function) before overload
                # resolution. Declared so the catalog, and so the docs, know it.
                FunctionOverload(
                    id="UNIXTIME_0",
                    parameters=(),
                    return_spec=ReturnSpec(mode="fixed", fixed_type=_CT_INT64),
                    kernel=KernelSpec(
                        engine="draken",
                        id="zero_arg",
                        cost_us_per_million=1.0,
                    ),
                ),
            ),
        ),
    ]
