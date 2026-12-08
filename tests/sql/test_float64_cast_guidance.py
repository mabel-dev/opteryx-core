"""DOUBLE is not a cast target, so no error or doc may tell a reader to write it.

CAST targets are canonical-only (the ruling that removed DOUBLE, DOUBLE PRECISION,
BLOB and STRUCT): `CAST(x AS DOUBLE)` is refused and points at FLOAT64. The
STDDEV/VAR/CORR/MEDIAN DECIMAL refusals used to say "cast to DOUBLE", sending the
reader straight into that second refusal. These tests pin both halves: the
refused spellings name FLOAT64, and the advice the aggregates give is runnable.

Run as a script (CLAUDE.md §10) or under pytest.
"""

import os
import sys

sys.path.insert(1, os.path.join(os.path.dirname(__file__), "..", ".."))

import pytest

import opteryx
from draken.draken_native import DrakenType
from opteryx.exceptions import NotSupportedError
from opteryx.exceptions import SqlError


def _run(sql, colname="x"):
    physical = None
    values = []
    for morsel in opteryx.session().execute_to_morsels(sql):
        column = morsel.column(colname)
        physical = column.type
        values.extend(column.to_pylist())
    return physical, values


def _error(sql, error=SqlError):
    with pytest.raises(error) as err:
        _run(sql)
    return str(err.value)


FORMS = [
    "CAST(gravity AS {t})",
    "TRY_CAST(gravity AS {t})",
    "gravity::{t}",
]


@pytest.mark.parametrize("form", FORMS)
@pytest.mark.parametrize("spelling", ["DOUBLE", "DOUBLE PRECISION"])
def test_double_spellings_are_refused_and_name_float64(form, spelling):
    message = _error(f"SELECT {form.format(t=spelling)} AS x FROM $planets")
    assert "`FLOAT64`" in message, message


@pytest.mark.parametrize("form", FORMS)
def test_float64_works_in_every_cast_form(form):
    physical, values = _run(f"SELECT {form.format(t='FLOAT64')} AS x FROM $planets")
    assert physical == DrakenType.FLOAT64, physical
    assert values[0] == 3.7, values[:3]


@pytest.mark.parametrize(
    "call",
    ["STDDEV({c})", "VAR_POP({c})", "MEDIAN({c})", "CORR({c}, {c})"],
)
def test_decimal_refusal_advice_is_runnable(call):
    message = _error(f"SELECT {call.format(c='gravity')} AS x FROM $planets", NotSupportedError)
    assert "DOUBLE" not in message, message
    assert "FLOAT64" in message, message
    # The advice, taken as written, runs.
    _run(f"SELECT {call.format(c='gravity::FLOAT64')} AS x FROM $planets")


def test_function_cast_hint_names_float64():
    message = _error("SELECT ROUND(name, 2) AS x FROM $planets")
    assert "`name::FLOAT64`" in message, message


if __name__ == "__main__":
    raise SystemExit(pytest.main([__file__, "-q"]))
