# cython: language_level=3
# cython: nonecheck=False
# cython: cdivision=True
# cython: initializedcheck=False
# cython: infer_types=True
# cython: wraparound=False
# cython: boundscheck=False
# cython: optimize.use_switch=True
# cython: optimize.unpack_method_calls=True

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Blob Reader Node

This is a SQL Query Execution Plan Node.

This Node creates datasets based on function calls like VALUES and UNNEST.
"""

import datetime
import time
from numbers import Integral
from typing import Generator

from opteryx.expression import NodeType
from opteryx.models import QueryProperties
from opteryx.utils import series
import draken.draken_native as _draken_native
from opteryx.types.logical_type import LogicalCategory, ColumnType
from opteryx.types import logical_type as _lt
from draken.interop.vector_sequence import vector_from_sequence

# Python type → DrakenType for vector_from_sequence dtype inference.
# Replaces PYTHON_TO_SQL_MAP (which returns LogicalCategory) on this path.
import datetime as _dt
import decimal as _decimal
_PYTHON_TO_DRAKEN = {
    type(None): _draken_native.DrakenType.NULL,
    bool: _draken_native.DrakenType.BOOL,
    int: _draken_native.DrakenType.INT64,
    float: _draken_native.DrakenType.FLOAT64,
    str: _draken_native.DrakenType.VARCHAR,
    bytes: _draken_native.DrakenType.VARBINARY,
    bytearray: _draken_native.DrakenType.VARBINARY,
    memoryview: _draken_native.DrakenType.VARBINARY,
    _dt.date: _draken_native.DrakenType.DATE32,
    _dt.time: _draken_native.DrakenType.TIME64,
    _dt.datetime: _draken_native.DrakenType.TIMESTAMP64,
    _dt.timedelta: _draken_native.DrakenType.INTERVAL,
    _decimal.Decimal: _draken_native.DrakenType.DECIMAL,
    list: _draken_native.DrakenType.ARRAY,
    tuple: _draken_native.DrakenType.ARRAY,
    dict: _draken_native.DrakenType.NVARCHAR,
    set: _draken_native.DrakenType.ARRAY,
}

_EPOCH_DATE = datetime.date(1970, 1, 1)
_EPOCH_DT = datetime.datetime(1970, 1, 1)


def _column_metadata(columns):
    column_names = []
    column_types = []
    column_logicals = []

    for column in columns:
        column_names.append(column.schema_column.identity)
        ct = column.schema_column.column_type
        column_types.append(ct.physical if ct is not None else None)
        # DECIMAL's precision/scale - vector_from_sequence builds no DECIMAL without it.
        column_logicals.append(ct.logical if ct is not None else None)

    return column_names, column_types, column_logicals


def _as_list(values):
    if values is None:
        return []
    if getattr(values, "to_pylist", None) is not None:
        return values.to_pylist()
    if getattr(values, "tolist", None) is not None:
        return values.tolist()
    if isinstance(values, list):
        return values
    if isinstance(values, tuple):
        return list(values)
    return list(values)


def _resolve_column_dtype(dtype, values):
    """Resolve the DrakenType to hand to vector_from_sequence.

    _column_metadata produces DrakenType (via column_type.physical) or None.
    For None (unknown type), infer the element type from the first non-null
    value so non-integer literals build a correctly typed vector instead of
    defaulting to INT64 and mis-casting. An empty/all-null sequence yields
    None (INT64 all-null column).
    """
    if dtype is not None:
        return dtype
    for value in values:
        if value is not None:
            return _PYTHON_TO_DRAKEN.get(type(value))
    return None


def _build_morsel_from_columns(column_names, column_types, column_logicals, column_values):
    vectors = []
    for index, _ in enumerate(column_names):
        raw_dtype = column_types[index] if index < len(column_types) else None
        values = column_values[index] if index < len(column_values) else []
        dtype = _resolve_column_dtype(raw_dtype, values)
        vectors.append(vector_from_sequence(values, dtype=dtype, logical=column_logicals[index]))
    return Morsel.from_vectors(column_names, vectors)


def _restore_temporal_series_args(args):
    restored_args = []

    for arg in args:
        _arg_cat = arg.type.category if isinstance(arg.type, ColumnType) else arg.type
        if _arg_cat == LogicalCategory.DATE and isinstance(arg.value, Integral):
            restored_args.append(
                arg.replace(value=_EPOCH_DATE + datetime.timedelta(days=int(arg.value)))
            )
            continue

        if _arg_cat == LogicalCategory.TIMESTAMP and isinstance(arg.value, Integral):
            restored_args.append(
                arg.replace(value=_EPOCH_DT + datetime.timedelta(microseconds=int(arg.value)))
            )
            continue

        restored_args.append(arg)

    return restored_args


def _generate_series(step):
    column_names, column_types, column_logicals = _column_metadata(step.columns)
    value_array = _as_list(series.generate_series(*_restore_temporal_series_args(step.args)))
    return _build_morsel_from_columns(column_names, column_types, column_logicals, [value_array])


def _unnest(step):
    """unnest converts an list into rows"""
    if step.args[0].node_type == NodeType.NESTED:
        list_items = [step.args[0].centre.value]
    else:
        list_items = step.args[0].value

    column_names, column_types, column_logicals = _column_metadata(step.columns)
    return _build_morsel_from_columns(column_names, column_types, column_logicals, [_as_list(list_items)])


# A temporal literal carries its PHYSICAL value — `CAST('2026-10-01' AS DATE)` folds
# to the int 20727 tagged DATE32, a TIMESTAMP to epoch units, a TIME to units since
# midnight — which is what _materialise_constant_literal builds a constant from. The
# sequence constructors vector_from_sequence dispatches to want datetime objects
# instead, so every temporal cell in VALUES failed ("element must be
# datetime.datetime or None, got int"). Build these columns the way the constant path
# does: an integer vector of the physical values, reinterpreted as the temporal type,
# with the column's logical descriptor (unit, offset) attached. The integer width is
# the one each reinterpret accepts.
_TEMPORAL_FROM_PHYSICAL = {
    _draken_native.DrakenType.TIMESTAMP64: (
        _draken_native.vector_int64_from_sequence,
        _draken_native.vector_reinterpret_as_timestamp64,
    ),
    _draken_native.DrakenType.DATE32: (
        _draken_native.vector_int32_from_sequence,
        _draken_native.vector_reinterpret_as_date32,
    ),
    _draken_native.DrakenType.TIME64: (
        _draken_native.vector_int64_from_sequence,
        _draken_native.vector_reinterpret_as_time64,
    ),
}


def _temporal_vector(column, literals):
    """The VALUES column `column` as a temporal vector built from its literals'
    physical values. Every non-NULL literal must carry exactly the column's type —
    the physical value only means anything in its own unit, so a literal in another
    unit (or a value not in physical form) would be read at the wrong scale. That is
    a planner fault, raised rather than guessed around."""
    from opteryx.exceptions import InvalidInternalStateError

    column_type = column.schema_column.column_type
    make_ints, reinterpret = _TEMPORAL_FROM_PHYSICAL[column_type.physical]
    values = []
    for literal in literals:
        if literal.value is None:
            values.append(None)
            continue
        if literal.type != column_type or not isinstance(literal.value, Integral):
            raise InvalidInternalStateError(
                f"VALUES column `{column.schema_column.name}` is {column_type}, but a "
                f"row carries {literal.value!r} typed {literal.type} — a temporal "
                "VALUES cell must arrive as a physical value of the column's own type."
            )
        values.append(int(literal.value))
    vector = reinterpret(make_ints(values))
    if column_type.logical is not None:
        _draken_native.vector_attach_logical_type(vector, column_type.logical)
    return vector


def _values(step):
    column_names, column_types, column_logicals = _column_metadata(step.columns)
    vectors = []
    for index, column in enumerate(step.columns):
        # The binder has refused ragged rows, so every row has this cell.
        literals = [row[index] for row in step.values]
        if column_types[index] in _TEMPORAL_FROM_PHYSICAL:
            vectors.append(_temporal_vector(column, literals))
            continue
        values = [literal.value for literal in literals]
        if column_types[index] == _draken_native.DrakenType.ARRAY:
            # String literals are held as bytes, which the ARRAY builder would infer
            # as VARBINARY; build the child at the column's declared leaf type.
            leaf = column.schema_column.column_type.element
            depth = 1
            while leaf.physical == _draken_native.DrakenType.ARRAY:
                leaf = leaf.element
                depth += 1
            vectors.append(_draken_native.vector_array_from_sequence(
                values, element_type=leaf.physical, nesting_depth=depth))
            continue
        dtype = _resolve_column_dtype(column_types[index], values)
        # A DECIMAL column is built at its own precision/scale (`logical`).
        vectors.append(vector_from_sequence(values, dtype=dtype, logical=column_logicals[index]))
    return Morsel.from_vectors(column_names, vectors)




DATASET_FUNCTIONS = {
    "GENERATE_SERIES": _generate_series,
    "UNNEST": _unnest,
    "VALUES": _values,
}


cdef class FunctionDatasetNode(ReaderNode):
    # `alias` is a ReaderNode field; `columns`/`step` are BasePlanNode fields.
    cdef public object function
    cdef public object args

    def __init__(self, properties: QueryProperties, step):
        """A FunctionDataset step (VALUES / UNNEST / GENERATE_SERIES)."""
        ReaderNode.__init__(self, properties, step)
        self.function = step.function
        self.args = step.args or []

    @property
    def config(self):  # pragma: no cover
        from opteryx.expression import format_expression

        if self.function == "GENERATE_SERIES":
            return f"GENERATE SERIES ({', '.join(format_expression(arg) for arg in self.args)}){' AS ' + self.alias if self.alias else ''}"
        if self.function == "VALUES":
            return f"VALUES (({', '.join([str(c) for c in self.columns])}) x {0 if self.step.values is None else self.step.values} AS {self.alias})"
        if self.function == "UNNEST":
            return f"UNNEST ({', '.join(format_expression(arg) for arg in self.args)}{' AS ' + (self.step.unnest_target or '')})"

    @property
    def name(self):  # pragma: no cover
        return "Dataset Constructor"

    @property
    def can_push_selection(self):
        return False

    def read_morsels(self):
        """Source-side morsel iterator driven by the push pipeline engine."""
        start_time = time.time_ns()
        result_morsel = DATASET_FUNCTIONS[self.function](self.step)
        self.readings["time_evaluate_dataset"] += time.time_ns() - start_time

        self.readings["columns_read"] += len(result_morsel.column_names)
        self.readings["rows_read"] += result_morsel.num_rows
        self.readings["bytes_processed"] += result_morsel.nbytes

        yield result_morsel
