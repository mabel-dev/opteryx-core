from typing import Callable, Dict, NamedTuple, Optional, Tuple

from opteryx.exceptions import (
    IncorrectTypeError,
    InvalidInternalStateError,
    NotSupportedError,
    UnsupportedSyntaxError,
    compose,
    md_code,
)
from opteryx.expression import NodeType
from opteryx.expression.operator_catalog import is_known_operator
from opteryx.planner.logical_planner.logical_planner_builders import IS_JSON_OPERATORS
from opteryx.types.logical_type import LogicalCategory as OT
from opteryx.types.logical_type import LogicalCategory as LC
from opteryx.types.logical_type import (
    ColumnType,
    BOOLEAN as _B, INT64 as _I, FLOAT64 as _F,
    VARCHAR as _S, NVARCHAR as _N, VARBINARY as _V,
    INTERVAL as _G, VARIANT as _A,
    TIMESTAMP, DECIMAL, TIME,
)
from opteryx.utils.sql import convert_camel_to_sql_case

def _category_name(category) -> str:
    """The reader-facing spelling of a category.

    A LogicalCategory stringifies as `LogicalCategory.INTEGER`, which names an
    internal enum at someone who asked about their SQL. `.name` is the SQL spelling.
    """
    return category.name if isinstance(category, LC) else str(category)


# Phase 3: OPERATOR_MAP is now authored directly on LogicalCategory (LC) keys.
# Integer widths collapse to LC.INTEGER, floats to LC.FLOAT, JSONB/STRUCT to
# LC.NVARCHAR — the map carries 343 entries. The count is asserted by
# test_operator_map_entry_count_is_accurate (tests/planner/test_operator_map.py)
# rather than maintained by hand: it had drifted through at least three changes
# (330 was stale before the ILIKE VARBINARY rows were added, and stale again by 13
# after the six mixed StringConcat rows were removed), and a comment nobody can
# trust is worse than no comment. The derivation step (old _CATEGORY_OPERATOR_MAP)
# is deleted; this IS the map. The human-authorable source is now stable since
# logical categories don't change with Draken enum churn.
#
# result_type field: ColumnType instances (Phase 2 migration complete).
# DECIMAL(_D) and TIMESTAMP(_T) are placeholders; determine_type() may refine
# these via compute_result_logical_type when both operand types are known.


class OperatorMapType(NamedTuple):
    result_type: Optional[ColumnType]
    operation_function: Optional[Callable] = None
    cost_estimate: float = 100.0


OMT = OperatorMapType

# Parameterized placeholders for the map table; determine_type() refines as needed.
_D = DECIMAL(38, 18)
_T = TIMESTAMP()
_TM = TIME()

# fmt: off
OPERATOR_MAP: Dict[Tuple[LC, LC, str], OperatorMapType] = {
    (LC.ARRAY       , LC.ARRAY       , 'ArrayContainsAll'        ): OMT(_B, None, 100.0),
    (LC.ARRAY       , LC.ARRAY       , 'AtArrow'                 ): OMT(_B, None, 100.0),
    (LC.ARRAY       , LC.INTEGER     , 'MapAccess'               ): OMT(None, None, 100.0),
    (LC.BOOLEAN     , LC.ARRAY       , 'InList'                  ): OMT(_B, None, 100.0),
    (LC.BOOLEAN     , LC.ARRAY       , 'NotInList'               ): OMT(_B, None, 100.0),
    (LC.BOOLEAN     , LC.BOOLEAN     , 'And'                     ): OMT(_B, None, 100.0),
    (LC.BOOLEAN     , LC.BOOLEAN     , 'Eq'                      ): OMT(_B, None, 100.0),
    (LC.BOOLEAN     , LC.BOOLEAN     , 'NotEq'                   ): OMT(_B, None, 100.0),
    (LC.BOOLEAN     , LC.BOOLEAN     , 'Or'                      ): OMT(_B, None, 100.0),
    (LC.DATE        , LC.ARRAY       , 'InList'                  ): OMT(_B, None, 100.0),
    (LC.DATE        , LC.ARRAY       , 'NotInList'               ): OMT(_B, None, 100.0),
    (LC.DATE        , LC.DATE        , 'Eq'                      ): OMT(_B, None, 100.0),
    (LC.DATE        , LC.DATE        , 'Gt'                      ): OMT(_B, None, 100.0),
    (LC.DATE        , LC.DATE        , 'GtEq'                    ): OMT(_B, None, 100.0),
    (LC.DATE        , LC.DATE        , 'Lt'                      ): OMT(_B, None, 100.0),
    (LC.DATE        , LC.DATE        , 'LtEq'                    ): OMT(_B, None, 100.0),
    (LC.DATE        , LC.DATE        , 'Minus'                   ): OMT(_G, None, 100.0),
    (LC.DATE        , LC.DATE        , 'NotEq'                   ): OMT(_B, None, 100.0),
    (LC.DATE        , LC.INTERVAL    , 'Minus'                   ): OMT(_T, None, 100.0),
    (LC.DATE        , LC.INTERVAL    , 'Plus'                    ): OMT(_T, None, 100.0),
    (LC.DATE        , LC.TIMESTAMP   , 'Eq'                      ): OMT(_B, None, 100.0),
    (LC.DATE        , LC.TIMESTAMP   , 'Gt'                      ): OMT(_B, None, 100.0),
    (LC.DATE        , LC.TIMESTAMP   , 'GtEq'                    ): OMT(_B, None, 100.0),
    (LC.DATE        , LC.TIMESTAMP   , 'Lt'                      ): OMT(_B, None, 100.0),
    (LC.DATE        , LC.TIMESTAMP   , 'LtEq'                    ): OMT(_B, None, 100.0),
    (LC.DATE        , LC.TIME        , 'Plus'                    ): OMT(_T, None, 100.0),
    (LC.DATE        , LC.TIMESTAMP   , 'Minus'                   ): OMT(_G, None, 100.0),
    (LC.DATE        , LC.TIMESTAMP   , 'NotEq'                   ): OMT(_B, None, 100.0),
    (LC.DECIMAL     , LC.ARRAY       , 'InList'                  ): OMT(_B, None, 100.0),
    (LC.DECIMAL     , LC.ARRAY       , 'NotInList'               ): OMT(_B, None, 100.0),
    (LC.DECIMAL     , LC.DECIMAL     , 'Divide'                  ): OMT(_F, None, 100.0),
    (LC.DECIMAL     , LC.DECIMAL     , 'Eq'                      ): OMT(_B, None, 100.0),
    (LC.DECIMAL     , LC.DECIMAL     , 'Gt'                      ): OMT(_B, None, 100.0),
    (LC.DECIMAL     , LC.DECIMAL     , 'GtEq'                    ): OMT(_B, None, 100.0),
    (LC.DECIMAL     , LC.DECIMAL     , 'Lt'                      ): OMT(_B, None, 100.0),
    (LC.DECIMAL     , LC.DECIMAL     , 'LtEq'                    ): OMT(_B, None, 100.0),
    (LC.DECIMAL     , LC.DECIMAL     , 'Minus'                   ): OMT(_D, None, 100.0),
    (LC.DECIMAL     , LC.DECIMAL     , 'Multiply'                ): OMT(_D, None, 100.0),
    (LC.DECIMAL     , LC.DECIMAL     , 'NotEq'                   ): OMT(_B, None, 100.0),
    (LC.DECIMAL     , LC.DECIMAL     , 'Plus'                    ): OMT(_D, None, 100.0),
    (LC.DECIMAL     , LC.FLOAT       , 'Divide'                  ): OMT(_F, None, 100.0),
    (LC.DECIMAL     , LC.FLOAT       , 'Eq'                      ): OMT(_B, None, 100.0),
    (LC.DECIMAL     , LC.FLOAT       , 'Gt'                      ): OMT(_B, None, 100.0),
    (LC.DECIMAL     , LC.FLOAT       , 'GtEq'                    ): OMT(_B, None, 100.0),
    (LC.DECIMAL     , LC.FLOAT       , 'Lt'                      ): OMT(_B, None, 100.0),
    (LC.DECIMAL     , LC.FLOAT       , 'LtEq'                    ): OMT(_B, None, 100.0),
    (LC.DECIMAL     , LC.FLOAT       , 'Minus'                   ): OMT(_F, None, 100.0),
    (LC.DECIMAL     , LC.FLOAT       , 'Multiply'                ): OMT(_F, None, 100.0),
    (LC.DECIMAL     , LC.FLOAT       , 'NotEq'                   ): OMT(_B, None, 100.0),
    (LC.DECIMAL     , LC.FLOAT       , 'Plus'                    ): OMT(_F, None, 100.0),
    (LC.DECIMAL     , LC.INTEGER     , 'Divide'                  ): OMT(_F, None, 100.0),
    (LC.DECIMAL     , LC.INTEGER     , 'Eq'                      ): OMT(_B, None, 100.0),
    (LC.DECIMAL     , LC.INTEGER     , 'Gt'                      ): OMT(_B, None, 100.0),
    (LC.DECIMAL     , LC.INTEGER     , 'GtEq'                    ): OMT(_B, None, 100.0),
    (LC.DECIMAL     , LC.INTEGER     , 'Lt'                      ): OMT(_B, None, 100.0),
    (LC.DECIMAL     , LC.INTEGER     , 'LtEq'                    ): OMT(_B, None, 100.0),
    (LC.DECIMAL     , LC.INTEGER     , 'Minus'                   ): OMT(_D, None, 100.0),
    (LC.DECIMAL     , LC.INTEGER     , 'Multiply'                ): OMT(_D, None, 100.0),
    (LC.DECIMAL     , LC.INTEGER     , 'NotEq'                   ): OMT(_B, None, 100.0),
    (LC.DECIMAL     , LC.INTEGER     , 'Plus'                    ): OMT(_D, None, 100.0),
    (LC.FLOAT       , LC.ARRAY       , 'InList'                  ): OMT(_B, None, 100.0),
    (LC.FLOAT       , LC.ARRAY       , 'NotInList'               ): OMT(_B, None, 100.0),
    (LC.FLOAT       , LC.DECIMAL     , 'Divide'                  ): OMT(_F, None, 100.0),
    (LC.FLOAT       , LC.DECIMAL     , 'Eq'                      ): OMT(_B, None, 100.0),
    (LC.FLOAT       , LC.DECIMAL     , 'Gt'                      ): OMT(_B, None, 100.0),
    (LC.FLOAT       , LC.DECIMAL     , 'GtEq'                    ): OMT(_B, None, 100.0),
    (LC.FLOAT       , LC.DECIMAL     , 'Lt'                      ): OMT(_B, None, 100.0),
    (LC.FLOAT       , LC.DECIMAL     , 'LtEq'                    ): OMT(_B, None, 100.0),
    (LC.FLOAT       , LC.DECIMAL     , 'Minus'                   ): OMT(_F, None, 100.0),
    (LC.FLOAT       , LC.DECIMAL     , 'Multiply'                ): OMT(_F, None, 100.0),
    (LC.FLOAT       , LC.DECIMAL     , 'NotEq'                   ): OMT(_B, None, 100.0),
    (LC.FLOAT       , LC.DECIMAL     , 'Plus'                    ): OMT(_F, None, 100.0),
    (LC.FLOAT       , LC.FLOAT       , 'Divide'                  ): OMT(_F, None, 100.0),
    (LC.FLOAT       , LC.FLOAT       , 'Eq'                      ): OMT(_B, None, 100.0),
    (LC.FLOAT       , LC.FLOAT       , 'Gt'                      ): OMT(_B, None, 100.0),
    (LC.FLOAT       , LC.FLOAT       , 'GtEq'                    ): OMT(_B, None, 100.0),
    (LC.FLOAT       , LC.FLOAT       , 'Lt'                      ): OMT(_B, None, 100.0),
    (LC.FLOAT       , LC.FLOAT       , 'LtEq'                    ): OMT(_B, None, 100.0),
    (LC.FLOAT       , LC.FLOAT       , 'Minus'                   ): OMT(_F, None, 100.0),
    (LC.FLOAT       , LC.FLOAT       , 'Multiply'                ): OMT(_F, None, 100.0),
    (LC.FLOAT       , LC.FLOAT       , 'NotEq'                   ): OMT(_B, None, 100.0),
    (LC.FLOAT       , LC.FLOAT       , 'Plus'                    ): OMT(_F, None, 100.0),
    (LC.FLOAT       , LC.INTEGER     , 'Divide'                  ): OMT(_F, None, 100.0),
    (LC.FLOAT       , LC.INTEGER     , 'Eq'                      ): OMT(_B, None, 100.0),
    (LC.FLOAT       , LC.INTEGER     , 'Gt'                      ): OMT(_B, None, 100.0),
    (LC.FLOAT       , LC.INTEGER     , 'GtEq'                    ): OMT(_B, None, 100.0),
    (LC.FLOAT       , LC.INTEGER     , 'Lt'                      ): OMT(_B, None, 100.0),
    (LC.FLOAT       , LC.INTEGER     , 'LtEq'                    ): OMT(_B, None, 100.0),
    (LC.FLOAT       , LC.INTEGER     , 'Minus'                   ): OMT(_F, None, 100.0),
    (LC.FLOAT       , LC.INTEGER     , 'Modulo'                  ): OMT(_F, None, 100.0),
    (LC.FLOAT       , LC.INTEGER     , 'Multiply'                ): OMT(_F, None, 100.0),
    (LC.FLOAT       , LC.INTEGER     , 'NotEq'                   ): OMT(_B, None, 100.0),
    (LC.FLOAT       , LC.INTEGER     , 'Plus'                    ): OMT(_F, None, 100.0),
    (LC.INTEGER     , LC.ARRAY       , 'InList'                  ): OMT(_B, None, 100.0),
    (LC.INTEGER     , LC.ARRAY       , 'NotInList'               ): OMT(_B, None, 100.0),
    (LC.INTEGER     , LC.DECIMAL     , 'Divide'                  ): OMT(_F, None, 100.0),
    (LC.INTEGER     , LC.DECIMAL     , 'Eq'                      ): OMT(_B, None, 100.0),
    (LC.INTEGER     , LC.DECIMAL     , 'Gt'                      ): OMT(_B, None, 100.0),
    (LC.INTEGER     , LC.DECIMAL     , 'GtEq'                    ): OMT(_B, None, 100.0),
    (LC.INTEGER     , LC.DECIMAL     , 'Lt'                      ): OMT(_B, None, 100.0),
    (LC.INTEGER     , LC.DECIMAL     , 'LtEq'                    ): OMT(_B, None, 100.0),
    (LC.INTEGER     , LC.DECIMAL     , 'Minus'                   ): OMT(_D, None, 100.0),
    (LC.INTEGER     , LC.DECIMAL     , 'Multiply'                ): OMT(_D, None, 100.0),
    (LC.INTEGER     , LC.DECIMAL     , 'NotEq'                   ): OMT(_B, None, 100.0),
    (LC.INTEGER     , LC.DECIMAL     , 'Plus'                    ): OMT(_D, None, 100.0),
    (LC.INTEGER     , LC.FLOAT       , 'Divide'                  ): OMT(_F, None, 100.0),
    (LC.INTEGER     , LC.FLOAT       , 'Eq'                      ): OMT(_B, None, 100.0),
    (LC.INTEGER     , LC.FLOAT       , 'Gt'                      ): OMT(_B, None, 100.0),
    (LC.INTEGER     , LC.FLOAT       , 'GtEq'                    ): OMT(_B, None, 100.0),
    (LC.INTEGER     , LC.FLOAT       , 'Lt'                      ): OMT(_B, None, 100.0),
    (LC.INTEGER     , LC.FLOAT       , 'LtEq'                    ): OMT(_B, None, 100.0),
    (LC.INTEGER     , LC.FLOAT       , 'Minus'                   ): OMT(_F, None, 100.0),
    (LC.INTEGER     , LC.FLOAT       , 'Multiply'                ): OMT(_F, None, 100.0),
    (LC.INTEGER     , LC.FLOAT       , 'NotEq'                   ): OMT(_B, None, 100.0),
    (LC.INTEGER     , LC.FLOAT       , 'Plus'                    ): OMT(_F, None, 100.0),
    (LC.INTEGER     , LC.INTEGER     , 'BitwiseAnd'              ): OMT(_I, None, 100.0),
    (LC.INTEGER     , LC.INTEGER     , 'BitwiseOr'               ): OMT(_I, None, 100.0),
    (LC.INTEGER     , LC.INTEGER     , 'BitwiseXor'              ): OMT(_I, None, 100.0),
    (LC.INTEGER     , LC.INTEGER     , 'Divide'                  ): OMT(_F, None, 100.0),
    (LC.INTEGER     , LC.INTEGER     , 'Eq'                      ): OMT(_B, None, 100.0),
    (LC.INTEGER     , LC.INTEGER     , 'Gt'                      ): OMT(_B, None, 100.0),
    (LC.INTEGER     , LC.INTEGER     , 'GtEq'                    ): OMT(_B, None, 100.0),
    (LC.INTEGER     , LC.INTEGER     , 'Lt'                      ): OMT(_B, None, 100.0),
    (LC.INTEGER     , LC.INTEGER     , 'LtEq'                    ): OMT(_B, None, 100.0),
    (LC.INTEGER     , LC.INTEGER     , 'Minus'                   ): OMT(_I, None, 100.0),
    (LC.INTEGER     , LC.INTEGER     , 'Modulo'                  ): OMT(_I, None, 100.0),
    (LC.INTEGER     , LC.INTEGER     , 'Multiply'                ): OMT(_I, None, 100.0),
    (LC.INTEGER     , LC.INTEGER     , 'MyIntegerDivide'         ): OMT(_I, None, 100.0),
    (LC.INTEGER     , LC.INTEGER     , 'NotEq'                   ): OMT(_B, None, 100.0),
    (LC.INTEGER     , LC.INTEGER     , 'Plus'                    ): OMT(_I, None, 100.0),
    (LC.INTEGER     , LC.INTEGER     , 'ShiftLeft'               ): OMT(_I, None, 100.0),
    # IPv4 CIDR containment (`addr <<= '10.0.0.0/8'`, `'10.0.0.0/8' >>= addr`).
    # Keyed on INTEGER because IPv4's category IS INTEGER — the address is a
    # uint32 and the descriptor that marks it as an address is not visible to
    # LogicalCategory. A plain integer column therefore also binds here; the
    # kernel reads it as an address, which is the only meaning `<<=` has.
    (LC.INTEGER     , LC.VARCHAR     , 'IPContainedBy'           ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.INTEGER     , 'IPContains'              ): OMT(_B, None, 100.0),
    (LC.INTEGER     , LC.INTEGER     , 'ShiftRight'              ): OMT(_I, None, 100.0),
    # No INTERVAL - DATE/TIMESTAMP: an interval minus an instant means nothing (the
    # Python evaluator answered it as instant - interval). Refused, ruled 2026-11-02.
    (LC.INTERVAL    , LC.DATE        , 'Plus'                    ): OMT(_T, None, 100.0),
    (LC.UUID        , LC.ARRAY       , 'InList'                  ): OMT(_B, None, 100.0),
    (LC.UUID        , LC.ARRAY       , 'NotInList'               ): OMT(_B, None, 100.0),
    (LC.UUID        , LC.UUID        , 'Eq'                      ): OMT(_B, None, 100.0),
    (LC.UUID        , LC.UUID        , 'Gt'                      ): OMT(_B, None, 100.0),
    (LC.UUID        , LC.UUID        , 'GtEq'                    ): OMT(_B, None, 100.0),
    (LC.UUID        , LC.UUID        , 'Lt'                      ): OMT(_B, None, 100.0),
    (LC.UUID        , LC.UUID        , 'LtEq'                    ): OMT(_B, None, 100.0),
    (LC.UUID        , LC.UUID        , 'NotEq'                   ): OMT(_B, None, 100.0),
    (LC.INTERVAL    , LC.INTERVAL    , 'Eq'                      ): OMT(_B, None, 100.0),
    (LC.INTERVAL    , LC.INTERVAL    , 'Gt'                      ): OMT(_B, None, 100.0),
    (LC.INTERVAL    , LC.INTERVAL    , 'GtEq'                    ): OMT(_B, None, 100.0),
    (LC.INTERVAL    , LC.INTERVAL    , 'Lt'                      ): OMT(_B, None, 100.0),
    (LC.INTERVAL    , LC.INTERVAL    , 'LtEq'                    ): OMT(_B, None, 100.0),
    (LC.INTERVAL    , LC.INTERVAL    , 'Minus'                   ): OMT(_G, None, 100.0),
    (LC.INTERVAL    , LC.INTERVAL    , 'NotEq'                   ): OMT(_B, None, 100.0),
    (LC.INTERVAL    , LC.INTERVAL    , 'Plus'                    ): OMT(_G, None, 100.0),
    # INTERVAL × number (either order), INTERVAL ÷ number: Postgres semantics, the
    # fractional month spilling into the sub-month part at 30 days (interval_scale).
    # number ÷ INTERVAL is meaningless and stays absent.
    (LC.INTERVAL    , LC.INTEGER     , 'Multiply'                ): OMT(_G, None, 100.0),
    (LC.INTERVAL    , LC.FLOAT       , 'Multiply'                ): OMT(_G, None, 100.0),
    (LC.INTEGER     , LC.INTERVAL    , 'Multiply'                ): OMT(_G, None, 100.0),
    (LC.FLOAT       , LC.INTERVAL    , 'Multiply'                ): OMT(_G, None, 100.0),
    (LC.INTERVAL    , LC.INTEGER     , 'Divide'                  ): OMT(_G, None, 100.0),
    (LC.INTERVAL    , LC.FLOAT       , 'Divide'                  ): OMT(_G, None, 100.0),
    (LC.INTERVAL    , LC.TIME        , 'Plus'                    ): OMT(_TM, None, 100.0),
    (LC.INTERVAL    , LC.TIMESTAMP   , 'Plus'                    ): OMT(_T, None, 100.0),
    (LC.NVARCHAR    , LC.ARRAY       , 'InList'                  ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.ARRAY       , 'NotInList'               ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.INTEGER     , 'MapAccess'               ): OMT(_N, None, 100.0),
    (LC.NVARCHAR    , LC.NVARCHAR    , 'Arrow'                   ): OMT(_A, None, 100.0),
    (LC.NVARCHAR    , LC.NVARCHAR    , 'AtQuestion'              ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.NVARCHAR    , 'Eq'                      ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.NVARCHAR    , 'Gt'                      ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.NVARCHAR    , 'GtEq'                    ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.NVARCHAR    , 'ILike'                   ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.NVARCHAR    , 'Like'                    ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.NVARCHAR    , 'LongArrow'               ): OMT(_N, None, 100.0),
    (LC.NVARCHAR    , LC.NVARCHAR    , 'Lt'                      ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.NVARCHAR    , 'LtEq'                    ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.NVARCHAR    , 'NotEq'                   ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.NVARCHAR    , 'NotILike'                ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.NVARCHAR    , 'NotLike'                 ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.NVARCHAR    , 'NotRLike'                ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.NVARCHAR    , 'RLike'                   ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.NVARCHAR    , 'StringConcat'            ): OMT(_N, None, 100.0),
    (LC.NVARCHAR    , LC.VARBINARY   , 'Arrow'                   ): OMT(_A, None, 100.0),
    (LC.NVARCHAR    , LC.VARBINARY   , 'AtQuestion'              ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.VARBINARY   , 'Eq'                      ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.VARBINARY   , 'Gt'                      ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.VARBINARY   , 'GtEq'                    ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.VARBINARY   , 'ILike'                   ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.VARBINARY   , 'Like'                    ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.VARBINARY   , 'LongArrow'               ): OMT(_N, None, 100.0),
    (LC.NVARCHAR    , LC.VARBINARY   , 'Lt'                      ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.VARBINARY   , 'LtEq'                    ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.VARBINARY   , 'NotEq'                   ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.VARBINARY   , 'NotILike'                ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.VARBINARY   , 'NotLike'                 ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.VARBINARY   , 'NotRLike'                ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.VARBINARY   , 'RLike'                   ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.VARCHAR     , 'Arrow'                   ): OMT(_A, None, 100.0),
    (LC.NVARCHAR    , LC.VARCHAR     , 'AtQuestion'              ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.VARCHAR     , 'Eq'                      ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.VARCHAR     , 'Gt'                      ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.VARCHAR     , 'GtEq'                    ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.VARCHAR     , 'ILike'                   ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.VARCHAR     , 'Like'                    ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.VARCHAR     , 'LongArrow'               ): OMT(_N, None, 100.0),
    (LC.NVARCHAR    , LC.VARCHAR     , 'Lt'                      ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.VARCHAR     , 'LtEq'                    ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.VARCHAR     , 'NotEq'                   ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.VARCHAR     , 'NotILike'                ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.VARCHAR     , 'NotLike'                 ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.VARCHAR     , 'NotRLike'                ): OMT(_B, None, 100.0),
    (LC.NVARCHAR    , LC.VARCHAR     , 'RLike'                   ): OMT(_B, None, 100.0),
    (LC.TIME        , LC.ARRAY       , 'InList'                  ): OMT(_B, None, 100.0),
    (LC.TIME        , LC.ARRAY       , 'NotInList'               ): OMT(_B, None, 100.0),
    (LC.TIME        , LC.DATE        , 'Plus'                    ): OMT(_T, None, 100.0),
    (LC.TIME        , LC.INTERVAL    , 'Minus'                   ): OMT(_TM, None, 100.0),
    (LC.TIME        , LC.INTERVAL    , 'Plus'                    ): OMT(_TM, None, 100.0),
    (LC.TIME        , LC.TIME        , 'Minus'                   ): OMT(_G, None, 100.0),
    (LC.TIME        , LC.TIME        , 'Eq'                      ): OMT(_B, None, 100.0),
    (LC.TIME        , LC.TIME        , 'Gt'                      ): OMT(_B, None, 100.0),
    (LC.TIME        , LC.TIME        , 'GtEq'                    ): OMT(_B, None, 100.0),
    (LC.TIME        , LC.TIME        , 'Lt'                      ): OMT(_B, None, 100.0),
    (LC.TIME        , LC.TIME        , 'LtEq'                    ): OMT(_B, None, 100.0),
    (LC.TIME        , LC.TIME        , 'NotEq'                   ): OMT(_B, None, 100.0),
    (LC.TIMESTAMP   , LC.ARRAY       , 'InList'                  ): OMT(_B, None, 100.0),
    (LC.TIMESTAMP   , LC.ARRAY       , 'NotInList'               ): OMT(_B, None, 100.0),
    (LC.TIMESTAMP   , LC.DATE        , 'Eq'                      ): OMT(_B, None, 100.0),
    (LC.TIMESTAMP   , LC.DATE        , 'Gt'                      ): OMT(_B, None, 100.0),
    (LC.TIMESTAMP   , LC.DATE        , 'GtEq'                    ): OMT(_B, None, 100.0),
    (LC.TIMESTAMP   , LC.DATE        , 'Lt'                      ): OMT(_B, None, 100.0),
    (LC.TIMESTAMP   , LC.DATE        , 'LtEq'                    ): OMT(_B, None, 100.0),
    (LC.TIMESTAMP   , LC.DATE        , 'Minus'                   ): OMT(_G, None, 100.0),
    (LC.TIMESTAMP   , LC.DATE        , 'NotEq'                   ): OMT(_B, None, 100.0),
    (LC.TIMESTAMP   , LC.INTERVAL    , 'Minus'                   ): OMT(_T, None, 100.0),
    (LC.TIMESTAMP   , LC.INTERVAL    , 'Plus'                    ): OMT(_T, None, 100.0),
    (LC.TIMESTAMP   , LC.TIMESTAMP   , 'Eq'                      ): OMT(_B, None, 100.0),
    (LC.TIMESTAMP   , LC.TIMESTAMP   , 'Gt'                      ): OMT(_B, None, 100.0),
    (LC.TIMESTAMP   , LC.TIMESTAMP   , 'GtEq'                    ): OMT(_B, None, 100.0),
    (LC.TIMESTAMP   , LC.TIMESTAMP   , 'Lt'                      ): OMT(_B, None, 100.0),
    (LC.TIMESTAMP   , LC.TIMESTAMP   , 'LtEq'                    ): OMT(_B, None, 100.0),
    (LC.TIMESTAMP   , LC.TIMESTAMP   , 'Minus'                   ): OMT(_G, None, 100.0),
    (LC.TIMESTAMP   , LC.TIMESTAMP   , 'NotEq'                   ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.ARRAY       , 'InList'                  ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.ARRAY       , 'NotInList'               ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.INTEGER     , 'MapAccess'               ): OMT(_V, None, 100.0),
    (LC.VARBINARY   , LC.NVARCHAR    , 'Arrow'                   ): OMT(_A, None, 100.0),
    (LC.VARBINARY   , LC.NVARCHAR    , 'AtQuestion'              ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.NVARCHAR    , 'Eq'                      ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.NVARCHAR    , 'Gt'                      ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.NVARCHAR    , 'GtEq'                    ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.NVARCHAR    , 'ILike'                   ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.NVARCHAR    , 'Like'                    ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.NVARCHAR    , 'LongArrow'               ): OMT(_N, None, 100.0),
    (LC.VARBINARY   , LC.NVARCHAR    , 'Lt'                      ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.NVARCHAR    , 'LtEq'                    ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.NVARCHAR    , 'NotEq'                   ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.NVARCHAR    , 'NotILike'                ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.NVARCHAR    , 'NotLike'                 ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.NVARCHAR    , 'NotRLike'                ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.NVARCHAR    , 'RLike'                   ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.VARBINARY   , 'Arrow'                   ): OMT(_A, None, 100.0),
    (LC.VARBINARY   , LC.VARBINARY   , 'AtQuestion'              ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.VARBINARY   , 'Eq'                      ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.VARBINARY   , 'Gt'                      ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.VARBINARY   , 'GtEq'                    ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.VARBINARY   , 'ILike'                   ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.VARBINARY   , 'Like'                    ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.VARBINARY   , 'LongArrow'               ): OMT(_N, None, 100.0),
    (LC.VARBINARY   , LC.VARBINARY   , 'Lt'                      ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.VARBINARY   , 'LtEq'                    ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.VARBINARY   , 'NotEq'                   ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.VARBINARY   , 'NotILike'                ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.VARBINARY   , 'NotLike'                 ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.VARBINARY   , 'NotRLike'                ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.VARBINARY   , 'RLike'                   ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.VARBINARY   , 'StringConcat'            ): OMT(_V, None, 100.0),
    (LC.VARBINARY   , LC.VARCHAR     , 'Arrow'                   ): OMT(_A, None, 100.0),
    (LC.VARBINARY   , LC.VARCHAR     , 'AtQuestion'              ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.VARCHAR     , 'Eq'                      ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.VARCHAR     , 'Gt'                      ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.VARCHAR     , 'GtEq'                    ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.VARCHAR     , 'ILike'                   ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.VARCHAR     , 'Like'                    ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.VARCHAR     , 'LongArrow'               ): OMT(_N, None, 100.0),
    (LC.VARBINARY   , LC.VARCHAR     , 'Lt'                      ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.VARCHAR     , 'LtEq'                    ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.VARCHAR     , 'NotEq'                   ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.VARCHAR     , 'NotILike'                ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.VARCHAR     , 'NotLike'                 ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.VARCHAR     , 'NotRLike'                ): OMT(_B, None, 100.0),
    (LC.VARBINARY   , LC.VARCHAR     , 'RLike'                   ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.ARRAY       , 'InList'                  ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.ARRAY       , 'NotInList'               ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.INTEGER     , 'MapAccess'               ): OMT(_S, None, 100.0),
    (LC.VARCHAR     , LC.NVARCHAR    , 'Arrow'                   ): OMT(_A, None, 100.0),
    (LC.VARCHAR     , LC.NVARCHAR    , 'AtQuestion'              ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.NVARCHAR    , 'Eq'                      ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.NVARCHAR    , 'Gt'                      ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.NVARCHAR    , 'GtEq'                    ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.NVARCHAR    , 'ILike'                   ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.NVARCHAR    , 'Like'                    ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.NVARCHAR    , 'LongArrow'               ): OMT(_N, None, 100.0),
    (LC.VARCHAR     , LC.NVARCHAR    , 'Lt'                      ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.NVARCHAR    , 'LtEq'                    ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.NVARCHAR    , 'NotEq'                   ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.NVARCHAR    , 'NotILike'                ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.NVARCHAR    , 'NotLike'                 ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.NVARCHAR    , 'NotRLike'                ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.NVARCHAR    , 'RLike'                   ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.VARBINARY   , 'Arrow'                   ): OMT(_A, None, 100.0),
    (LC.VARCHAR     , LC.VARBINARY   , 'AtQuestion'              ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.VARBINARY   , 'Eq'                      ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.VARBINARY   , 'Gt'                      ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.VARBINARY   , 'GtEq'                    ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.VARBINARY   , 'ILike'                   ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.VARBINARY   , 'Like'                    ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.VARBINARY   , 'LongArrow'               ): OMT(_N, None, 100.0),
    (LC.VARCHAR     , LC.VARBINARY   , 'Lt'                      ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.VARBINARY   , 'LtEq'                    ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.VARBINARY   , 'NotEq'                   ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.VARBINARY   , 'NotILike'                ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.VARBINARY   , 'NotLike'                 ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.VARBINARY   , 'NotRLike'                ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.VARBINARY   , 'RLike'                   ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.VARCHAR     , 'Arrow'                   ): OMT(_A, None, 100.0),
    (LC.VARCHAR     , LC.VARCHAR     , 'AtQuestion'              ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.VARCHAR     , 'Eq'                      ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.VARCHAR     , 'Gt'                      ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.VARCHAR     , 'GtEq'                    ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.VARCHAR     , 'ILike'                   ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.VARCHAR     , 'Like'                    ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.VARCHAR     , 'LongArrow'               ): OMT(_N, None, 100.0),
    (LC.VARCHAR     , LC.VARCHAR     , 'Lt'                      ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.VARCHAR     , 'LtEq'                    ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.VARCHAR     , 'NotEq'                   ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.VARCHAR     , 'NotILike'                ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.VARCHAR     , 'NotLike'                 ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.VARCHAR     , 'NotRLike'                ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.VARCHAR     , 'RLike'                   ): OMT(_B, None, 100.0),
    (LC.VARCHAR     , LC.VARCHAR     , 'StringConcat'            ): OMT(_S, None, 100.0),
    (LC.VARIANT     , LC.NVARCHAR    , 'Arrow'                   ): OMT(_A, None, 100.0),
    (LC.VARIANT     , LC.NVARCHAR    , 'AtQuestion'              ): OMT(_B, None, 100.0),
    (LC.VARIANT     , LC.NVARCHAR    , 'LongArrow'               ): OMT(_N, None, 100.0),
    (LC.VARIANT     , LC.VARCHAR     , 'Arrow'                   ): OMT(_A, None, 100.0),
    (LC.VARIANT     , LC.VARCHAR     , 'AtQuestion'              ): OMT(_B, None, 100.0),
    (LC.VARIANT     , LC.VARCHAR     , 'LongArrow'               ): OMT(_N, None, 100.0),
    (LC.VECTOR      , LC.INTEGER     , 'MapAccess'               ): OMT(_F, None, 100.0),
}
# fmt: on

for _, _, _operator_name in OPERATOR_MAP:
    if not is_known_operator(_operator_name):
        raise InvalidInternalStateError(
            f"Operator map contains unknown operator \'{_operator_name}\'."
        )


# Static LogicalCategory → LogicalCategory projection for operator-map dispatch.
# Alias members (DOUBLE, BLOB, STRUCT, JSONB) removed in Phase 4 — the enum
# no longer carries them, so no mapping entry is needed.
_SQL_TO_LC: Dict[OT, LC] = {
    OT.BOOLEAN: LC.BOOLEAN,
    OT.INTEGER: LC.INTEGER,
    OT.FLOAT: LC.FLOAT,
    OT.DECIMAL: LC.DECIMAL,
    OT.VARCHAR: LC.VARCHAR,
    OT.NVARCHAR: LC.NVARCHAR,
    OT.VARBINARY: LC.VARBINARY,
    OT.DATE: LC.DATE,
    OT.TIME: LC.TIME,
    OT.TIMESTAMP: LC.TIMESTAMP,
    OT.INTERVAL: LC.INTERVAL,
    OT.ARRAY: LC.ARRAY,
    OT.VECTOR: LC.VECTOR,
    OT.VARIANT: LC.VARIANT,
    OT.NULL: LC.NULL,
}

# The string family, for the StringConcat NULL-operand rule in determine_type.
#
# StringConcat is HOMOGENEOUS-ONLY: both operands must be the SAME member of this
# family. Only the three matching pairs (VARCHAR||VARCHAR, NVARCHAR||NVARCHAR,
# VARBINARY||VARBINARY) are in OPERATOR_MAP above; the six mixed pairs are
# deliberately absent, so determine_type's map-miss raises IncorrectTypeError —
# the same class `id || ''` gets. Ruled by the architect 2026-08-09; recorded as
# RATIFIED/string-concatenation-requires-homogeneous-string-types in
# tests/fuzzing/single_table_known_gaps.py.
#
# The six mixed pairs were present and typed (VARBINARY dominant, else NVARCHAR),
# which made the binder promise a result the engine could not produce: the kernel
# gate is `lt_is_string && lt == rt` (draken/ops/kernels/binop_dispatch.cpp), so a
# mixed pair had no kernel. A mixed COLUMN pair reached the plan compiler and was
# refused as "outside the c-native kernel set" — "not built yet" for something we
# had decided not to build. A mixed pair of LITERALS was worse: constant folding
# ran it through the Python coercion closure in expression/evaluator/arithmetic.pyx,
# which stringified a VARBINARY Vector's Python repr into the answer, leaking a
# heap address into user data. Removing these rows closes both at the binder.
_STRING_CATEGORIES = frozenset({LC.VARCHAR, LC.NVARCHAR, LC.VARBINARY})

# Operand categories `IS [NOT] JSON` accepts — see determine_type. `None` is an
# unresolved operand and is left to the kernel, which fails loud.
#
# The untyped NULL literal is NOT here: `NULL IS JSON` is a type error, exactly
# as `NULL IS TRUE` and `~NULL` already are. A NULL that arrived through a typed
# column or a CAST is admitted and answers FALSE — the predicate is total, the
# bare literal simply has no operand type to test.
_IS_JSON_OPERAND_CATEGORIES = frozenset(
    {LC.VARCHAR, LC.NVARCHAR, LC.VARBINARY, LC.VARIANT, None}
)


def _is_internal_operator(operator: str) -> bool:
    return operator.startswith(("AnyOp", "AllOp")) or operator in {
        "InSubQuery",
        "NotInSubQuery",
    }


# shortcut: the comparisons known to return BOOLEAN; the operator catalog records no
# result type — derive this from it if it ever does.
_BOOLEAN_COMPARISONS = frozenset(
    {
        "Eq", "NotEq", "Lt", "LtEq", "Gt", "GtEq", "InList", "NotInList",
        "Like", "NotLike", "ILike", "NotILike", "RLike", "NotRLike",
        "AtArrow", "ArrayContainsAll", "AtQuestion", "IPContainedBy", "IPContains",
        "AnyOpEq", "AnyOpNotEq", "AnyOpLt", "AnyOpLtEq", "AnyOpGt", "AnyOpGtEq",
        "AllOpEq", "AllOpNotEq", "AllOpLt", "AllOpLtEq", "AllOpGt", "AllOpGtEq",
    }
)
_NULL_ADOPTING_OPERATORS = frozenset(
    {
        "Plus", "Minus", "Multiply", "Divide", "Modulo", "MyIntegerDivide",
        "BitwiseAnd", "BitwiseOr", "BitwiseXor", "ShiftLeft", "ShiftRight",
    }
)


def null_operand_adopts(operator, null_node, other_ct):
    """The type an untyped NULL literal operand of arithmetic or bitwise *operator*
    takes from the other operand — `x + NULL` is NULL typed as x — or None when it
    takes none: not such an operator, not a NULL literal, or no same-type entry for
    the pair to use."""
    if operator not in _NULL_ADOPTING_OPERATORS or null_node.node_type != NodeType.LITERAL:
        return None
    if null_node.type is None or null_node.type.category != OT.NULL:
        return None
    if other_ct is None or other_ct.category == OT.NULL:
        return None
    category = _SQL_TO_LC.get(other_ct.category, other_ct.category)
    if OPERATOR_MAP.get((category, category, operator)) is None:
        return None
    return other_ct


def determine_type(node):
    """Return the ColumnType for the expression rooted at *node*, or None when unknown."""
    from opteryx.types.logical_type import BOOLEAN, INT64, FLOAT64
    from opteryx.types.type_unification import compute_result_logical_type

    if node.node_type in (
        NodeType.UNARY_OPERATOR,
        NodeType.AND,
        NodeType.OR,
        NodeType.NOT,
        NodeType.XOR,
    ):
        if (
            node.node_type == NodeType.UNARY_OPERATOR
            and node.value in ("IsTrue", "IsFalse", "IsNotTrue", "IsNotFalse")
            and node.centre.schema_column.category not in (OT.BOOLEAN, None)
        ):
            raise IncorrectTypeError(
                f"Expected a BOOLEAN value for {convert_camel_to_sql_case(node.value)}, but received {node.centre.schema_column.category}."
            )
        if node.node_type == NodeType.UNARY_OPERATOR and node.value in IS_JSON_OPERATORS:
            # `IS [NOT] JSON` tests JSON TEXT. VARIANT is admitted because it is
            # string-arena backed JSON text with the same slot layout, so
            # `(doc -> 'a') IS JSON` composes; the kernel reads all four the same
            # way. Anything else has no document to be well-formed. NULL passes
            # (an untyped NULL literal) — the predicate is total and answers FALSE.
            operand_category = node.centre.schema_column.category
            if operand_category not in _IS_JSON_OPERAND_CATEGORIES:
                raise IncorrectTypeError(
                    f"Expected JSON text (VARCHAR, NVARCHAR, VARBINARY or VARIANT) "
                    f"for {convert_camel_to_sql_case(node.value)}, but received "
                    f"{operand_category}."
                )
            return BOOLEAN
        if node.node_type == NodeType.UNARY_OPERATOR and node.value == "BitwiseNot":
            operand_type = node.centre.schema_column.category
            if operand_type not in (OT.INTEGER, None):
                raise IncorrectTypeError(
                    f"Expected an INTEGER value for bitwise NOT (~), but received {operand_type}."
                )
            return INT64
        return BOOLEAN
    if node.node_type == NodeType.NESTED:
        return determine_type(node.centre)
    if node.node_type == NodeType.WILDCARD:
        return None
    if node.node_type == NodeType.EXPRESSION_LIST:
        return node.parameters[-1].type  # ColumnType | None
    if node.node_type == NodeType.LITERAL:
        return node.type  # ColumnType

    if node.node_type == NodeType.COMPARISON_OPERATOR and node.value in (
        "NotInSubQuery",
        "InSubQuery",
    ):
        return BOOLEAN

    if node.schema_column:
        return node.schema_column.column_type  # ColumnType | None

    # Get left/right ColumnTypes
    left_ct = None
    right_ct = None
    if node.left is not None:
        if node.left.node_type == NodeType.LITERAL:
            left_ct = node.left.type
        elif node.left.schema_column:
            left_ct = node.left.schema_column.column_type

    if node.right is not None:
        if node.right.node_type == NodeType.LITERAL:
            right_ct = node.right.type
        elif node.right.schema_column:
            right_ct = node.right.schema_column.column_type

    # Extract LogicalCategory for operator map lookup
    left_lc = left_ct.category if left_ct is not None else None
    right_lc = right_ct.category if right_ct is not None else None

    operator = node.value
    if not is_known_operator(operator) and not _is_internal_operator(operator):
        raise UnsupportedSyntaxError(f"Unsupported operator \'{operator}\'.")

    # StringConcat with an untyped NULL operand. `x || NULL` (and `NULL || x`) is
    # NULL for every row, but it is still a STRING-typed expression — the result
    # adopts the string operand's type. Without this, the generic NULL early-return
    # below leaves the column untyped (None). The old Python concat closure got away
    # with that (it emitted VARCHAR data under an untyped column), but the native
    # kernel cannot: an untyped result gives it no type to stamp on the output, and
    # the closure is not a fallback the native engine can reach.
    # NULL || NULL stays untyped — there is no string operand whose type to adopt.
    if operator == "StringConcat":
        if left_lc == OT.NULL and right_lc in _STRING_CATEGORIES:
            return right_ct
        if right_lc == OT.NULL and left_lc in _STRING_CATEGORIES:
            return left_ct
        if left_lc == OT.NULL and right_lc == OT.NULL:
            # `NULL || NULL` has NO string operand whose type the result could
            # adopt, and the native kernel refuses it for that reason
            # (binop_dispatch.cpp: "NULL || NULL falls through to the loud error").
            # It only ever "worked" because constant folding evaluated it through
            # the Python concat closure, which picked VARCHAR out of the air — the
            # same invented-answer path that leaked a Vector repr for VARBINARY.
            # With that closure deleted the refusal is correct, but it surfaced as
            # an internal NotImplementedError wrapped in "the query could not be
            # planned". Refuse it HERE instead, at the binder, in the same class
            # and shape as every other untypable concat.
            from opteryx.expression import format_expression

            raise IncorrectTypeError(
                compose(
                    f"{md_code(format_expression(node))} cannot be evaluated, because "
                    f"neither side has a string type to give the result",
                    f"Give one side a type, for example "
                    f"{md_code('NULL::VARCHAR || NULL')}",
                )
            )

    # `x = NULL` is NULL for every row, but a BOOLEAN null: untyped it was refused as
    # a CAST source, sort key or DISTINCT key. Which ops apply is checked elsewhere.
    if operator in _BOOLEAN_COMPARISONS and OT.NULL in (left_lc, right_lc):
        return BOOLEAN

    # The binder retypes an untyped NULL literal operand to the other side's type
    # (null_operand_adopts); what reaches here still untyped is refused by name.
    if operator in _NULL_ADOPTING_OPERATORS and OT.NULL in (left_lc, right_lc):
        from opteryx.expression import format_expression

        if left_lc == right_lc:
            raise IncorrectTypeError(
                compose(
                    f"{md_code(format_expression(node))} cannot be evaluated, because "
                    f"neither side has a type to give the result",
                    f"Give one side a type, for example {md_code('NULL::INTEGER + NULL')}",
                )
            )
        typed_ct = right_ct if left_lc == OT.NULL else left_ct
        if typed_ct is not None:
            raise IncorrectTypeError(
                compose(
                    f"{md_code(format_expression(node))} cannot be evaluated, because "
                    f"the NULL has no type and {md_code(_category_name(typed_ct.category))} "
                    f"does not work with this operator against its own type",
                    f"Cast the NULL to the type you mean, for example {md_code('NULL::INTERVAL')}",
                )
            )

    if left_lc is None or left_lc == OT.NULL:
        return None
    if right_lc is None or right_lc == OT.NULL:
        return None

    # `doc @? path` resolves its path ONCE at bind time — into RFC 6901 tokens
    # stored in the extraction_ctx the kernel reads (draken_json_path_exists). A
    # path that varies per row has no such bind-time resolution and no kernel; it
    # is a capability we have not built, not a typing error.
    #
    # Refuse it HERE, where the operand shapes are still visible and the message can
    # name the requirement. Left to fall through, it types cleanly, reaches the plan
    # compiler with no lowering, and dies as "a comparison ... outside the c-native
    # kernel set" — which tells the reader nothing about what to change.
    if operator == "AtQuestion" and (
        node.right is None or node.right.node_type != NodeType.LITERAL
    ):
        from opteryx.expression import format_expression

        raise UnsupportedSyntaxError(
            compose(
                f"{md_code(format_expression(node))} cannot be evaluated, because the "
                f"path on the right of {md_code('@?')} must be a literal - it is "
                f"resolved once when the query is planned, not per row",
                "Write the path as a literal, for example "
                + md_code("doc @? '$.contact.email'"),
            )
        )

    # Subscripting a VARIANT is ambiguous - the value may be an array (index it),
    # a string (take a character), or neither - and the answer differs per row, so
    # there is no single correct reading. Require the intent to be spelled out with
    # a cast rather than picking one silently.
    if operator == "MapAccess" and left_lc == OT.VARIANT:
        from opteryx.expression import format_expression

        raise IncorrectTypeError(
            f"Unable to perform `{format_expression(node)}` because subscripting a VARIANT "
            "is ambiguous - it may hold an array, a string, or neither, and which it is can "
            "differ per row. Cast it to the type you mean first, for example "
            "`(value::VARCHAR)[0]` to index the JSON text."
        )

    # MapAccess special case: ARRAY<T>[index] → T
    if (
        operator == "MapAccess"
        and left_lc in (OT.ARRAY, OT.VECTOR)
        and right_lc == OT.INTEGER
    ):
        sc = node.left.schema_column
        if sc is not None and sc.column_type is not None and sc.column_type.element is not None:
            if sc.column_type.element.category == OT.ARRAY:
                # the subscript kernel has no ARRAY-element case (draken extraction.cpp)
                from opteryx.expression import format_expression

                raise NotSupportedError(
                    f"`{format_expression(node)}` subscripts an ARRAY of ARRAY, which is not "
                    "supported yet."
                )
            return sc.column_type.element  # already ColumnType
        if left_lc == OT.VECTOR:
            return FLOAT64
        return None

    # Dispatch on LogicalCategory via the operator map
    left_category = _SQL_TO_LC.get(left_lc, left_lc)
    right_category = _SQL_TO_LC.get(right_lc, right_lc)
    result = OPERATOR_MAP.get((left_category, right_category, operator))

    if result is None:
        from opteryx.expression import format_expression

        raise IncorrectTypeError(
            compose(
                f"{md_code(format_expression(node))} cannot be evaluated, because "
                f"{md_code(_category_name(left_lc))} and "
                f"{md_code(_category_name(right_lc))} do not work together with this "
                f"operator",
                f"Casting one side to match the other with "
                f"{md_code('CAST(column AS type)')} usually resolves it",
            )
        )

    result_ct = result.result_type  # ColumnType | None
    if result_ct is None:
        return None

    result_cat = result_ct.category

    # For parameterized types, compute_result_logical_type may refine the placeholder.
    if result_cat == OT.DECIMAL and left_ct is not None and right_ct is not None:
        try:
            return compute_result_logical_type(left_ct, right_ct, operator, OT.DECIMAL)
        except Exception:
            return result_ct  # placeholder DECIMAL(38, 18)
    if result_cat == OT.INTEGER and left_ct is not None and right_ct is not None:
        # Binary bitwise ops are WIDTH-PRESERVING, not width-widening. draken's
        # int_bitwise requires both operands to share one physical type and returns
        # that same type, so `int8_col ^ 1` is INT8 -> INT8 -> INT8. The arithmetic
        # lattice in _int_result_type is wrong here: it sees INT8 against the
        # literal's natural INT64 and widens to INT64, so the binder DECLARED INT64
        # while the kernel EMITTED INT8. Nothing reconciled the two, and the
        # divergence surfaced one level up: the enclosing comparison read the
        # declared INT64, concluded its own literal already matched and needed no
        # coercion, and draken_compare_dv (identical-type only) then met an INT8
        # vector against an INT64 literal at runtime and failed with a bare
        # `err_op=11` and no message. `id ^ 1 = 1` was unrunnable for every narrow
        # int width while `CAST(id AS INTEGER) ^ 1 = 1` worked.
        #
        # The width the kernel actually produces is the NON-LITERAL operand's: the
        # plan compiler materialises an integer literal in the column's physical type
        # (_coerce_literal_physical) precisely so the identical-type kernel can fire.
        # That coercion is value-exact only — a literal too wide for the column is
        # left alone, the operand types then differ, and _c_native_binop refuses the
        # expression at plan time, so the declared type never gets used. Two
        # non-literal operands of differing widths are refused the same way.
        #
        # BitwiseNot is NOT here: it genuinely widens (`~int8_col` is INT64) and its
        # INT64 declaration is already true.
        if operator in ("BitwiseOr", "BitwiseAnd", "BitwiseXor"):
            left_is_literal = node.left is not None and node.left.node_type == NodeType.LITERAL
            right_is_literal = node.right is not None and node.right.node_type == NodeType.LITERAL
            if right_is_literal and not left_is_literal:
                return left_ct
            if left_is_literal and not right_is_literal:
                return right_ct
            if left_ct.physical == right_ct.physical:
                return left_ct
            return result_ct  # mismatched widths — refused downstream, declaration moot
        try:
            return compute_result_logical_type(left_ct, right_ct, operator, OT.INTEGER)
        except NotImplementedError:
            return result_ct  # placeholder INT64 — genuinely unresolvable operand pairing
    if result_cat == OT.FLOAT and left_ct is not None and right_ct is not None:
        try:
            return compute_result_logical_type(left_ct, right_ct, operator, OT.FLOAT)
        except Exception:
            return result_ct  # placeholder FLOAT64
    if result_cat == OT.TIMESTAMP:
        if left_ct is not None and right_ct is not None:
            # Unguarded: for TIMESTAMP the callee resolves through the canonical
            # table or returns lt.TIMESTAMP(), so it has no raising path here.
            # Anything that does escape is a real defect and must not be masked
            # into a placeholder DECLARED type — that divergence is only ever
            # found later, at the kernel, as a bare error code.
            return compute_result_logical_type(left_ct, right_ct, operator, OT.TIMESTAMP)
        return result_ct  # placeholder TIMESTAMP() — an operand type is unknown

    return result_ct  # non-parameterized: return the ColumnType singleton directly
