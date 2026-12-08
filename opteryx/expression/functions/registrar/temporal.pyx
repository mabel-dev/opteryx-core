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

    # Implementations are provided by the temporal implementation module.

    return [
        _make(
            "TIME_BUCKET",
            _CT_TIMESTAMP(),
            (
                ParameterSpec(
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
                ),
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
            summary="Bucket date into fixed-width intervals.",
            cost=1.08,
        ),
        _make(
            "DATEDIFF",
            _CT_INT64,
            (_part, _date, ParameterSpec(name="end", type_family="datetime", excludes=_not_calendar)),
            aliases=("DATE_DIFF",),
            cost=2280.32,
            summary="Difference between two dates in the specified unit.",
        ),
        _make(
            "TIMEDIFF",
            _CT_INT64,
            (
                ParameterSpec(
                    name="time1", type_family="datetime", excludes=_not_calendar,
                    documentation="The start: a DATE or TIMESTAMP.",
                ),
                ParameterSpec(
                    name="time2", type_family="datetime", excludes=_not_calendar,
                    documentation="The end: a DATE or TIMESTAMP.",
                ),
            ),
            aliases=("TIME_DIFF",),
            cost=2331.70,
            summary="Whole hours from time1 to time2.",
            documentation=(
                "Gives the whole hours from time1 to time2 (time2 minus time1) as an "
                "INTEGER: positive when time2 is later, negative when it is earlier. A "
                "part hour is dropped toward zero, so swapping the arguments only flips "
                "the sign - 8 hours 15 minutes is 8 one way and -8 the other. Takes "
                "DATE or TIMESTAMP values, not TIME. For other units use DATEDIFF."
            ),
        ),
        _make(
            "FORMAT_TIMESTAMP",
            _CT_VARCHAR,
            (ParameterSpec(name="pattern", type_family="string", constant_only=True), _date),
            aliases=("FORMAT_DATE",),
            cost=33455.82,
            summary="Format date/timestamp as string (BigQuery FORMAT_TIMESTAMP/FORMAT_DATE convention: pattern first).",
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
