"""Dict vector builders refuse codes and validity lists that do not fit the vector."""

import datetime
from decimal import Decimal

import pytest

from draken import draken_native

BUILDERS = [
    (draken_native.vector_from_dict, [1, 2], {}),
    (draken_native.vector_from_bool_dict, [True, False], {}),
    (draken_native.vector_int8_from_dict, [1, 2], {}),
    (draken_native.vector_float64_from_dict, [1.0, 2.0], {}),
    (draken_native.vector_timestamp_from_dict, [datetime.datetime(2026, 1, 1), datetime.datetime(2026, 1, 2)], {}),
    (draken_native.vector_date32_from_dict, [datetime.date(2026, 1, 1), datetime.date(2026, 1, 2)], {}),
    (draken_native.vector_time64_from_dict, [datetime.time(1), datetime.time(2)], {}),
    (draken_native.vector_decimal_from_dict, [Decimal("1"), Decimal("2")], {"precision": 5, "scale": 0}),
    (draken_native.vector_interval_from_dict, [(1, 0), (2, 0)], {}),
]


@pytest.mark.parametrize("build, values, kwargs", BUILDERS)
def test_valid_dict_builds(build, values, kwargs):
    assert len(build(values, [0, 1, 1], [True, True, False], **kwargs)) == 3


@pytest.mark.parametrize("build, values, kwargs", BUILDERS)
def test_code_past_the_dictionary_is_refused(build, values, kwargs):
    with pytest.raises(IndexError, match="outside a dictionary of 2"):
        build(values, [0, 2], **kwargs)


def test_null_row_code_is_checked_too():
    with pytest.raises(IndexError):
        draken_native.vector_from_dict([1], [0, 1], [True, False])


@pytest.mark.parametrize("flags", [[True], [True, True, True]])
@pytest.mark.parametrize("build, values, kwargs", BUILDERS)
def test_validity_list_must_match_the_codes(build, values, kwargs, flags):
    with pytest.raises(ValueError, match="for 2 codes"):
        build(values, [0, 1], flags, **kwargs)
