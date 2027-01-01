# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

import datetime
import fnmatch
from typing import Tuple

from draken.draken_native import DrakenType

from opteryx.compiled.structures.plan_steps import PlanStep
from opteryx.exceptions import (
    AmbiguousDatasetError,
    InvalidFunctionParameterError,
    InvalidInternalStateError,
    UnsupportedSyntaxError,
    compose,
    md_cause,
    md_code,
    md_syntax,
    md_table,
)
from opteryx.expression import NodeType
from opteryx.models import LogicalColumn
from opteryx.planner.binder.binding_context import BindingContext
from opteryx.types.logical_type import (
    LogicalCategory,
    ColumnType,
    _NUMERIC_TYPES,
    _TEMPORAL_TYPES,
    column_type_from_vector,
)
from opteryx.types import logical_type as _lt
from opteryx.types.schema import RelationSchema
from opteryx.types.schema import search_index_type
from opteryx.utils import random_string

# JSONL columns rugo's decoder can currently produce that READ_JSONL knows how to
# describe as a ColumnType.
#
# ARRAY: rugo's parse_array_column (rugo/src/jsonl/core/column_builder.cpp) only
# produces a DRAKEN_ARRAY vector for a uniform, scalar-element JSON array (e.g.
# ["en"], [1, 2, 3]) -- non-uniform/nested arrays fall back to raw-text VARCHAR,
# which is already covered above. column_type_from_vector (opteryx/types/
# logical_type.py) is the sanctioned reconstructor for ARRAY<element> and is used
# below in place of the bare ColumnType(physical) construction; it degrades a
# parameterized or nested element to ARRAY<VARIANT> rather than guessing, which
# rugo's JSONL sampling never produces here in practice (its element is always a
# plain scalar), but the fallback still applies uniformly if that ever changes.
#
# VARIANT: a nested JSON object column (rugo's parse_objects=True default, see
# docs/json_variant_type_plan.md -- VARIANT is already a fully-wired, extraction-
# only physical type: unparameterized, so column_type_from_vector's plain
# `ColumnType(physical)` fallback is already correct for it with no new branch.
# Every place VARIANT is invalid (CAST, GROUP BY/DISTINCT/ORDER BY keys, ARRAY_AGG,
# comparison/arithmetic operators, [i] subscript) already raises a clear error
# (VariantKeyError / operator_map misses) regardless of which reader produced the
# column, so no JSONL-specific enforcement belongs here -- only `->`/`->>` (and
# CAST of the *extracted* NVARCHAR text) are how a VARIANT column is meant to be
# used, same as a VARIANT produced by any other path.
# The reader's capability declaration lives with the reader glue
# (opteryx/connectors/jsonl_io) — shared with the filesystem connector's
# JSONL-dataset schema inference so the two gates cannot drift.
from opteryx.connectors.jsonl_io import JSONL_SUPPORTED_TYPES as _JSONL_SUPPORTED_TYPES

# Bind-time JSONL schema inference decodes exactly the first chunk the SCAN will
# decode; taken from the scan's own splitter so the two cannot drift. See the call
# site in the READ_JSONL branch for why it must be this chunk and not a smaller one.
from opteryx.connectors.jsonl_io import first_schema_chunk as _first_schema_chunk
from opteryx.planner.binder.read_sizes import column_bytes
from opteryx.planner.binder.read_sizes import extension
from opteryx.planner.binder.read_sizes import text_file_bytes
from opteryx.planner.binder.read_sizes import unsized

# CSV columns rugo's decoder can currently produce (rugo's sniff_csv_column_types
# only widens INT64 -> FLOAT64 -> VARCHAR -- no BOOL, unlike JSONL, since CSV has
# no native boolean literal syntax to sniff).
_CSV_SUPPORTED_TYPES = {
    DrakenType.INT64,
    DrakenType.FLOAT64,
    DrakenType.VARCHAR,
    DrakenType.NULL,
}

# Bare-path dataset function glob support (READ_JSONL, READ_PARQUET): a path
# containing any of these characters is treated as a pattern rather than an
# exact path.
_GLOB_METACHARACTERS = frozenset("*?[")

# The options each file-reading dataset function accepts, in the order they are
# offered as examples in error messages (so the first entry should be the one a
# user most often reaches for). These are the ONLY names accepted -- the reader
# parameters they translate to (rugo's `fail_on_error`, `has_header`, `delimiter`)
# are deliberately not aliases, so writing one is an unrecognized option and the
# "did you mean" hint below points at the SQL spelling.
_READ_JSONL_OPTIONS = ("ignore_errors", "infer_sample_size", "credentials", "as_variant")
_READ_CSV_OPTIONS = (
    "ignore_errors",
    "separator",
    "has_header_row",
    "infer_sample_size",
    "credentials",
)
# READ_PARQUET reads its schema from the file and has nothing to configure; its one
# option names the stored secret to read a private bucket with.
_READ_PARQUET_OPTIONS = ("credentials",)
# READ_AVRO, likewise: the schema is in the file's header.
_READ_AVRO_OPTIONS = ("credentials",)
# READ_ORC, likewise: the schema is in the file's footer.
_READ_ORC_OPTIONS = ("credentials",)
# READ_VORTEX, likewise: the schema is in the file's tail.
_READ_VORTEX_OPTIONS = ("credentials",)


def _is_glob_pattern(path: str) -> bool:
    # In an http(s) URL '?' opens the query string and '#' the fragment -- neither is
    # part of the object path, so `...file.parquet?authuser=0` is one exact file, not
    # a glob. Only the path portion is checked.
    if path.startswith(("http://", "https://")):
        path = path.split("#", 1)[0].split("?", 1)[0]
    return any(ch in path for ch in _GLOB_METACHARACTERS)


def _option_name_of(node) -> str:
    """The option name an `option = value` positional argument was written with, or "".

    `READ_JSONL('f.jsonl', ignore_errors = true)` does NOT parse as a named
    argument -- sqlparser only produces `FunctionArg::Named` for the `=>` form, so
    the `=` form arrives as an ordinary *positional* expression: a COMPARISON_OPERATOR
    'Eq' node over an unqualified identifier and a value. Recognising that shape is
    the only way to tell the user their operator (not their option) was the mistake.
    A qualified left side (`t.ignore_errors`) is not an option spelling, so it
    returns "" and falls through to the generic positional-argument error.
    """
    if node.node_type != NodeType.COMPARISON_OPERATOR or node.value != "Eq":
        return ""
    left = node.left
    if left is None or left.node_type != NodeType.IDENTIFIER or left.source is not None:
        return ""
    return left.source_column


def _validate_reader_options(function: str, args: list, named_args: dict, options: tuple) -> None:
    """Reject anything after the path that is not a recognized `option => value`.

    Every file-reading dataset function (READ_JSONL/READ_CSV/READ_PARQUET) takes
    exactly one positional argument -- the path -- and its options by name. Before
    this check, only `named_args` was validated, so a mis-typed *operator*
    (`ignore_errors = true`) landed in `args` instead and was silently discarded:
    the query bound clean and read with the default. Options that quietly do
    nothing are worse than options that don't exist, so every surplus argument is
    an error here, and the message names which of the two mistakes was made --
    wrong operator, unrecognized name, or both -- with a `suggest_alternative`
    hint whenever the name is a near miss.
    """
    from opteryx.utils import suggest_alternative

    def _unrecognized(name: str, operator_also_wrong: bool) -> str:
        # A reader with no options at all can never have a "did you mean" or an
        # operator hint -- there is no spelling of this that would have worked.
        if not options:
            return f"{function} does not take options; received '{name}'."
        message = f"{function} received an unrecognized option '{name}'."
        suggestion = suggest_alternative(name, options)
        if suggestion:
            message += f" Did you mean '{suggestion}'?"
        else:
            message += f" Valid options are: {', '.join(sorted(options))}."
        if operator_also_wrong:
            message += (
                f" Options are also passed with '=>', not '=' "
                f"(e.g. {suggestion or options[0]} => ...)."
            )
        return message

    for extra in args[1:]:
        if extra.node_type == NodeType.NESTED:
            extra = extra.centre
        name = _option_name_of(extra)
        if name and name in options:
            raise InvalidFunctionParameterError(
                f"{function} option '{name}' must be passed with '=>', not '=' -- "
                f"write {function}(..., {name} => ...)."
            )
        if name:
            raise InvalidFunctionParameterError(_unrecognized(name, operator_also_wrong=True))
        raise InvalidFunctionParameterError(
            f"{function} takes a single positional argument (the path); options must be "
            f"named with '=>' (e.g. {function}(..., {options[0]} => ...))."
            if options
            else f"{function} takes a single positional argument (the path) and no options."
        )

    for name in named_args:
        if name not in options:
            raise InvalidFunctionParameterError(_unrecognized(name, operator_also_wrong=False))


def _refuse_local_read(function: str, path: str, protocol: str) -> None:
    """SECURITY: any SQL text can name any READ_* path, and a local one reads this
    server's own files (its environment, its keys). Refused unless the deployment
    opts in with ALLOW_LOCAL_READS; private-network HTTP hosts are refused by the
    same flag natively at connect time (HttpClient deny_private_addresses)."""
    from opteryx import config

    if protocol in ("", "file") and not config.ALLOW_LOCAL_READS:
        raise PermissionError(
            f"{function}('{path}'): reading local files is disabled. Set the "
            "ALLOW_LOCAL_READS=1 environment variable to allow it (local development "
            "and tests), or read from gs://, s3:// or a public http(s):// URL."
        )


def _read_credential(function: str, path: str, protocol: str, named_args: dict, context):
    """The stored secret a READ_* names with `credentials =>`, resolved - or None.

    jobs.opteryx docs/design/secrets.md §8.2. Opt-in per call and never inferred:
    a path that happens to fall under some secret's SCOPE does not pick that
    secret up, because then the credential used would depend on which secrets
    happen to exist. The value is a string literal NAMING a secret
    (`'<workspace>.<name>'`), never the secret itself, so the statement carries
    nothing to redact.

    Resolution is the deployment's (opteryx.managers.secrets): with no resolver
    registered this refuses rather than reading anonymously or with this
    process's own credentials.
    """
    if "credentials" not in named_args:
        return None
    arg = named_args["credentials"]
    if arg.node_type == NodeType.NESTED:
        arg = arg.centre
    if arg.node_type != NodeType.LITERAL or type(arg.value) is not bytes:
        raise InvalidFunctionParameterError(
            f"{function} option 'credentials' must be a string literal naming a secret, "
            "e.g. credentials => 'analytics.billing_reader'. It has to be a literal "
            "value, not a column, an expression or a parameter."
        )
    if protocol not in ("gs", "s3"):
        raise InvalidFunctionParameterError(
            f"{function} option 'credentials' applies to gs:// and s3:// paths only."
        )

    from opteryx.managers.secrets import resolve_secret

    try:
        credential = resolve_secret(context.execution_context, arg.text(), path)
    except ValueError as err:
        raise InvalidFunctionParameterError(f"{function}: {err}") from None
    if credential.scheme != protocol:
        raise PermissionError(
            f"{function}: secret {credential.reference} is a {credential.kind} secret and "
            f"cannot read {protocol}:// paths."
        )
    _check_credential_scope(function, credential, [path])
    return credential


def _check_credential_scope(function: str, credential, files) -> None:
    """Every path a credentialed read resolves must be under the secret's SCOPE (§4.1).

    Run on the literal path and again on every file a glob expanded to, before a
    byte is fetched. The filesystem checks again on every access; this is the
    check that fails the statement at bind time with a message naming the file.
    """
    if credential is None:
        return
    for file in files:
        if not credential.admits(file):
            raise PermissionError(
                f"{function}: '{file}' is outside the SCOPE of secret {credential.reference}."
            )


def _credentialed_filesystem(credential, protocol: str):
    from opteryx.connectors.io_systems.credentialed_filesystem import credentialed_filesystem

    return credentialed_filesystem(credential, protocol)


def _resolve_glob_files(path: str, filesystem) -> dict:
    """Expand a bare dataset function's glob pattern into {matched file path: size in
    bytes}, in path order.

    Splits ``path`` at the first glob metacharacter into a metacharacter-free
    base directory (everything before the last '/' preceding that
    metacharacter) and lists files under it via the filesystem's
    ``list_file_infos(base_dir, recursive=True)`` -- the same directory-listing
    mechanism Parquet's catalog/ad-hoc directory fan-out uses, but implemented
    independently here since a bare dataset function has no connector/manifest
    object of its own yet. Candidates are then filtered with ``fnmatch.fnmatch``
    against the full pattern.

    Returns matches sorted lexicographically by path -- this is the
    documented, deterministic multi-file order: the first file (post-sort) is
    the one bind-time schema resolution reads.

    Note: fnmatch's ``*`` matches ``/`` too (it is not path-aware like
    ``pathlib.Path.glob``), so a single ``*`` segment already spans
    directories under a recursive listing -- e.g. ``logs/*.jsonl`` can match
    files nested below ``logs/``, and ``logs/**/*.jsonl`` behaves the same as
    ``logs/*.jsonl``. This is a direct consequence of using ``fnmatch`` as
    directed rather than a hand-rolled path-aware matcher.
    """
    # A filesystem with no listing (http(s): there is no directory to list) cannot
    # expand a glob. Said plainly here, once for every reader, rather than escaping
    # as an AttributeError on `list_file_infos`.
    if not hasattr(filesystem, "list_file_infos"):
        from opteryx.exceptions import NotSupportedError

        scheme = path.split("://")[0] if "://" in path else "this"
        raise NotSupportedError(
            f"{md_code(path)}: glob patterns are not supported for {scheme}:// paths. "
            "Name the file exactly."
        )
    first_meta = min(path.index(ch) for ch in _GLOB_METACHARACTERS if ch in path)
    prefix = path[:first_meta]
    base_dir = prefix.rsplit("/", 1)[0] if "/" in prefix else ""
    candidates = filesystem.list_file_infos(base_dir, recursive=True)
    return dict(sorted((c.path, c.size) for c in candidates if fnmatch.fnmatch(c.path, path)))


def _bare_reader_source(function: str, example: str, node, context, options):
    """The front half every bare file-reading function shares (READ_AVRO, READ_ORC): the literal
    path argument, the scheme rules, the filesystem it is read through, and the matched files.
    Returns (path, files, sizes, filesystem, credential); `sizes` is a glob's {file: bytes}, as
    listed, and empty for a path named exactly.

    THE RULE (docs/ANONYMOUS_REMOTE_READS_DESIGN.md §0): a bare function NEVER uses the platform's
    credentials. A user-supplied gs:// / s3:// path is read - and, for a glob, LISTED - through the
    anonymous filesystems, with no credential at all; the store's own ACL decides, and a bucket that
    does not allow anonymous listing fails the query saying so. Only `credentials =>` reads with a
    credential, and that is the CUSTOMER's stored secret, scope-checked per file."""
    from opteryx.connectors.io_systems import create_filesystem
    from opteryx.exceptions import DatasetNotFoundError

    path_arg = node.args[0] if node.args else None
    if path_arg is not None and path_arg.node_type == NodeType.NESTED:
        path_arg = path_arg.centre
    if (
        path_arg is None
        or path_arg.node_type != NodeType.LITERAL
        or type(path_arg.value) is not bytes
    ):
        raise InvalidFunctionParameterError(
            f"{function} requires a single string literal path, e.g. {function}('{example}')."
        )
    path = path_arg.text()
    named_args = node.named_args or {}
    _validate_reader_options(function, node.args, named_args, options)

    protocol = path.split("://")[0] if "://" in path else ""
    is_glob = _is_glob_pattern(path)
    # The READ_JSONL scheme rules, for the same reasons (see that branch).
    if protocol == "gcs":
        raise InvalidFunctionParameterError(
            f"{function}('{path}'): 'gcs://' is not a supported scheme; use 'gs://'."
        )
    if protocol == "file":
        raise InvalidFunctionParameterError(
            f"{function}('{path}'): 'file://' is not a supported scheme; use the local path."
        )

    _refuse_local_read(function, path, protocol)

    credential = _read_credential(function, path, protocol, named_args, context)
    if credential is not None:
        filesystem = _credentialed_filesystem(credential, protocol)
    elif protocol == "gs":
        from opteryx.connectors.io_systems.anonymous_gcs_filesystem import (
            anonymous_gcs_filesystem,
        )

        filesystem = anonymous_gcs_filesystem()
    elif protocol == "s3":
        from opteryx.connectors.io_systems.anonymous_s3_filesystem import (
            anonymous_s3_filesystem,
        )

        filesystem = anonymous_s3_filesystem()
    else:
        filesystem = create_filesystem(protocol)

    sizes = _resolve_glob_files(path, filesystem) if is_glob else {}
    if is_glob and not sizes:
        raise DatasetNotFoundError(connector=function, dataset=path)
    files = list(sizes) if is_glob else [path]
    _check_credential_scope(function, credential, files)
    return path, files, sizes, filesystem, credential


# How each rejected argument shape is named back to the writer. Naming the shape
# they wrote is the whole value of the message -- "was given a subquery" tells them
# which of the two remedies below applies, "invalid argument" does not.
_UNNEST_ARGUMENT_SHAPES = {
    NodeType.SUBQUERY: "a subquery",
    NodeType.IDENTIFIER: "a column reference",
    NodeType.FUNCTION: "a function call",
    NodeType.LITERAL: "a single value",
}

_UNNEST_REMEDY = (
    f"Write the values out, {md_code('UNNEST((1, 2, 3)) AS x')}; to expand an array a query "
    f"produces, join to it instead: "
    f"{md_code('SELECT x FROM (SELECT ARRAY_AGG(c) AS a FROM t) AS s CROSS JOIN UNNEST(s.a) AS x')}."
)


def _validate_unnest_argument(node: PlanStep) -> None:
    """`FROM UNNEST(...)` builds a relation out of a literal array -- nothing else.

    It is a SOURCE: there is no input stream here to resolve a column reference, a
    function call or a subquery against, so the argument has to carry its own
    values. `_unnest` (opteryx/operators/function_dataset/function_dataset.pyx)
    reads `args[0].value` and iterates it as an array, and every other shape
    reaches it as something it will iterate anyway -- a string splits into its
    characters, an int raises a bare TypeError, and a subquery hands it a
    LogicalPlan whose `Graph.__getitem__` returns None rather than raising, so
    the legacy `__getitem__` iteration protocol walks it forever and the query
    hangs allocating instead of failing.

    Refused here because the binder is where the shape is already known -- by
    read_morsels the plan is built and the only thing left to do is run it. This
    mirrors the CROSS JOIN UNNEST route, which already refuses a source it cannot
    resolve (opteryx/managers/execution/compiler.py::_compile_unnest).
    """
    if len(node.args) != 1:
        raise InvalidFunctionParameterError(
            f"{md_syntax('UNNEST')} in the {md_syntax('FROM')} clause takes exactly one array, "
            f"{len(node.args)} arguments were given. {_UNNEST_REMEDY}"
        )

    argument = node.args[0]
    # A parenthesised single value -- UNNEST((1)) -- is a one-row relation; _unnest
    # wraps `centre.value` itself rather than iterating it.
    if argument.node_type == NodeType.NESTED:
        return
    if argument.node_type == NodeType.LITERAL and isinstance(argument.value, (list, tuple)):
        return

    raise InvalidFunctionParameterError(
        f"{md_syntax('UNNEST')} in the {md_syntax('FROM')} clause builds a relation from a "
        f"literal array, and was given "
        f"{_UNNEST_ARGUMENT_SHAPES.get(argument.node_type, 'an expression')}. {_UNNEST_REMEDY}"
    )


def _reject_ragged_values(node: PlanStep) -> None:
    """Every row of a VALUES list must be as wide as the first, and the column list
    must name exactly that many columns — all of them, or (from the logical planner,
    which then supplies `column_1` .. `column_n`) none.

    None of this was checked. A short row was padded with NULL and a long one
    truncated, silently — `VALUES (1, 'x'), (2)` answered (2, NULL) where the standard
    and DuckDB refuse it. A column list narrower than the rows silently dropped the
    unnamed columns, and a short FIRST row, or a column list wider than the rows, died
    at execution as a bare IndexError."""
    from opteryx.exceptions import SqlError

    if not node.values:
        return
    width = len(node.values[0])
    for number, row in enumerate(node.values[1:], start=2):
        if len(row) != width:
            raise SqlError(
                f"Every row of a {md_syntax('VALUES')} list must have the same number of "
                f"values - row 1 has {width} and row {number} has {len(row)}."
            )
    if len(node.column_aliases) != width:
        raise SqlError(
            f"The {md_syntax('VALUES')} list names {len(node.column_aliases)} column"
            f"{'s' if len(node.column_aliases) != 1 else ''} "
            f"({', '.join(md_code(alias) for alias in node.column_aliases)}) but each row "
            f"has {width} value{'s' if width != 1 else ''}. Name every column, or none "
            f"(they are then {md_code('column_1')}, {md_code('column_2')}, ...)."
        )


def _constant_values_cell(cell, context: BindingContext):
    """A VALUES cell as the single literal it reduces to.

    Everything that reads VALUES - this visitor's column types, INSERT's type checks,
    the materialiser - reads each cell as a Literal. A cell that is an expression
    (`CAST('1.5' AS DECIMAL(20,2))`, which the planner leaves to the native cast
    kernel) died there with "'Cast' object has no attribute 'type'". So it is bound and
    folded natively here, as SET's value is (set_ops.visit_set); anything that does not
    reduce to one value is refused."""
    from opteryx.compiled.planner.binder_core import inner_binder
    from opteryx.expression.formatter import format_expression
    from opteryx.planner.optimizer.strategies.constant_folding import fold_constants

    if cell.node_type == NodeType.LITERAL:
        return cell
    bound, _ = inner_binder(cell, context)
    folded = fold_constants(bound, context.telemetry, plan_context=context.plan_context)
    while folded.node_type == NodeType.NESTED:
        folded = folded.centre
    if folded.node_type != NodeType.LITERAL:
        raise UnsupportedSyntaxError(
            f"A {md_syntax('VALUES')} list holds values that can be worked out before the "
            f"query runs, but `{format_expression(cell)}` does not reduce to a single value."
        )
    return folded


def _values_column_type(cells):
    """The type of a VALUES column: the type that represents EVERY row's cell.

    It was the FIRST row's type, so `VALUES (CAST('1.25' AS DECIMAL(10,2))),
    (99999999999999999999)` typed the column DECIMAL(10,2) and the second row was then
    refused as unrepresentable. A VALUES column hands back one row's value, which is a
    SELECTION - the rule CASE resolves its branches by (binder.py), applied the same way:
    identical types stand, a DECIMAL/INTEGER mix takes compute_selection_result_type,
    and anything else find_compatible_type (which refuses an incompatible mix). A NULL
    cell belongs to any type, so it does not decide one."""
    from opteryx.exceptions import IncompatibleTypesError
    from opteryx.planner.binder.binder import _CASE_BLEND_FAMILIES
    from opteryx.types.type_unification import compute_selection_result_type

    decided = [cell for cell in cells if cell.value is not None]
    if not decided:
        return cells[0].type
    types = [cell.type for cell in decided]
    if all(ct == types[0] for ct in types):
        return types[0]
    # Only within one CASE family (all string, all numeric/DECIMAL, all DATE, ...):
    # across families there is no value-preserving type, and a temporal cell's
    # physical value converted to VARCHAR read back as a wrong string ('20455').
    families = {
        next((id(f) for f in _CASE_BLEND_FAMILIES if ct.category in f), None) for ct in types
    }
    if len(families) != 1 or None in families:
        raise IncompatibleTypesError(
            message=(
                f"A {md_syntax('VALUES')} column holds {types[0]} in one row and "
                f"{next(ct for ct in types if ct != types[0])} in another - every row of a "
                "column must share a compatible type (all BOOLEAN, all string, all "
                "numeric/DECIMAL, all DATE or TIMESTAMP, or all TIME). Use CAST to align them."
            )
        )
    unified = compute_selection_result_type([(cell.type, cell.value) for cell in decided])
    return unified if unified is not None else _lt.find_compatible_type(types)


def _conform_values_cells(cells, column_type) -> None:
    """Each cell's value AS its column's (unified) type, as CASE conforms its literal
    branches (binder.py): the column is built from the values, so a cell of another
    type - `7` in a DECIMAL(3,1) column, `1` in a VARCHAR one - must be converted to the
    column's type, never handed to its builder as-is. A value that does not convert
    fails in parse_value, as it would in CASE."""
    from opteryx.types.literal_values import native_literal_value
    from opteryx.types.scalars.value_parsing import parse_value

    for cell in cells:
        if cell.value is None or cell.type == column_type:
            continue
        value = cell.value
        if (
            cell.type.category == LogicalCategory.DATE
            and column_type.category == LogicalCategory.TIMESTAMP
        ):
            value = datetime.date(1970, 1, 1) + datetime.timedelta(days=value)  # held as days
        cell.value = native_literal_value(parse_value(column_type.category, value), column_type)
        cell.type = column_type


def visit_function_dataset(
    self, node: PlanStep, context: BindingContext
) -> Tuple[PlanStep, BindingContext]:
    # We need to build the schema and add it to the schema collection.
    # Default: no connector, so predicate_pushdown's FunctionDataset sink treats
    # this node as not-predicate-pushable (`if not node.connector`). Overridden
    # below only for READ_JSONL and READ_PARQUET, which have a real backing
    # reader to push into.
    node.connector = None
    if node.function == "VALUES":
        _reject_ragged_values(node)
        node.values = [
            tuple(_constant_values_cell(cell, context) for cell in row) for row in node.values
        ]
        relation_name = node.alias or f"$values-{random_string()}"
        types = {}
        element_types = {}
        if len(node.values) > 0:
            for i, column in enumerate(node.column_aliases):
                value = node.values[0][i]
                column_type = _values_column_type([row[i] for row in node.values])
                types[column] = column_type
                _conform_values_cells([row[i] for row in node.values], column_type)
                # Phase 2: element is embedded in ARRAY/VECTOR ColumnType.
                _val_cat = value.type.category if isinstance(value.type, ColumnType) else value.type
                if _val_cat in (LogicalCategory.ARRAY, LogicalCategory.VECTOR):
                    _elem = value.type.element if isinstance(value.type, ColumnType) else None
                    if _elem is None:
                        schema_column = value.schema_column
                        if schema_column is not None and isinstance(schema_column.column_type, ColumnType):
                            _elem = schema_column.column_type.element
                    element_types[column] = _elem
        def _build_value_column(column):
            ct = types.get(column)  # ColumnType or None
            if isinstance(ct, ColumnType):
                return context.plan_context.columns.relation_column(
                    relation_name, column, column_type=ct
                )
            from opteryx.types import logical_type as _lt2
            return context.plan_context.columns.relation_column(
                relation_name, column, column_type=_lt2.NULL
            )
        columns = [
            LogicalColumn(
                node_type=NodeType.IDENTIFIER,
                source_column=column,
                source=relation_name,
                schema_column=_build_value_column(column),
                arena=context.plan_context.expressions,
            )
            for column in node.column_aliases
        ]
        schema = RelationSchema(
            name=relation_name,
            columns=[c.schema_column for c in columns],
        )
        context.schemas[relation_name] = schema
        node.columns = columns
        node.schema = schema
    elif node.function == "UNNEST":
        # this is strictly SELECT * FROM UNNEST(literal) AS alias(column)
        _validate_unnest_argument(node)
        relation_name = node.alias

        # The column is typed by what the literal declares - its ARRAY's element type,
        # or a single parenthesised value's own type - never guessed from the Python
        # values (a string literal holds bytes).
        source = node.args[0].centre if node.args[0].node_type == NodeType.NESTED else node.args[0]
        source_type = source.type
        element_type = (
            source_type.element
            if source_type is not None and source_type.category == LogicalCategory.ARRAY
            else source_type
        )
        columns = [
            LogicalColumn(
                node_type=NodeType.IDENTIFIER,
                source_column=node.unnest_target,
                source=relation_name,
                schema_column=context.plan_context.columns.relation_column(
                    relation_name,
                    node.unnest_target,
                    origin=[relation_name],
                    column_type=element_type,
                ),
                arena=context.plan_context.expressions,
            )
        ]
        schema = RelationSchema(name=relation_name, columns=[c.schema_column for c in columns])
        context.schemas[relation_name] = schema
        node.columns = columns
        node.schema = schema
    elif node.function == "GENERATE_SERIES":
        element_type = None
        first_arg = node.args[0]
        if first_arg.node_type == NodeType.NESTED:
            first_arg = first_arg.centre
        # Phase 2: first_arg.type is ColumnType; compare via .category
        first_arg_cat = first_arg.type.category if isinstance(first_arg.type, ColumnType) else first_arg.type
        if first_arg_cat is not None and first_arg_cat in _NUMERIC_TYPES:
            arg_cts = {n.type for n in node.args}
            arg_cats = {t.category if isinstance(t, ColumnType) else t for t in arg_cts}
            if len(arg_cts) == 1:
                element_type = list(arg_cts)[0]  # ColumnType
            elif arg_cats == {LogicalCategory.INTEGER, LogicalCategory.FLOAT}:
                element_type = _lt.FLOAT64
            else:
                raise InvalidFunctionParameterError(
                    "GENERATE_SERIES for numbers takes 1 (stop), 2 (start, stop) or 3 (start, stop, interval) parameters. Write `GENERATE_SERIES(10)`, `GENERATE_SERIES(1, 10)` or `GENERATE_SERIES(1, 10, 2)`."
                )
        if first_arg_cat is not None and first_arg_cat in _TEMPORAL_TYPES:
            element_type = _lt.TIMESTAMP()

        node.relation_name = node.alias
        # The column is named by the alias THE USER DECLARED, captured at plan
        # time (logical_planner stamps `series_column`) — never the live alias,
        # which rename_relations rewrites when a CTE or view body is spliced.
        series_column = node.series_column
        if series_column is None:
            raise InvalidInternalStateError(
                "GENERATE_SERIES reached the binder without its declared column "
                "name — the logical planner stamps `series_column` at creation."
            )
        _gs_schema_col = context.plan_context.columns.relation_column(
            node.relation_name,
            series_column,
            column_type=element_type if isinstance(element_type, ColumnType) else None,
            origin=[node.relation_name],
        )
        columns = [
            LogicalColumn(
                node_type=NodeType.IDENTIFIER,
                source_column=series_column,
                source=node.relation_name,
                schema_column=_gs_schema_col,
                arena=context.plan_context.expressions,
            )
        ]
        schema = RelationSchema(
            name=node.relation_name,
            columns=[c.schema_column for c in columns],
        )
        context.schemas[node.relation_name] = schema
        node.columns = columns
        node.schema = schema
    elif node.function == "READ_JSONL":
        from opteryx.connectors.io_systems import create_filesystem
        from opteryx.exceptions import DatasetNotFoundError
        from opteryx.exceptions import DatasetReadError
        from opteryx.exceptions import NotSupportedError
        from rugo.jsonl import read_jsonl as _rugo_read_jsonl

        path_arg = node.args[0] if node.args else None
        if path_arg is not None and path_arg.node_type == NodeType.NESTED:
            path_arg = path_arg.centre
        if (
            path_arg is None
            or path_arg.node_type != NodeType.LITERAL
            or type(path_arg.value) is not bytes
        ):
            raise InvalidFunctionParameterError(
                "READ_JSONL requires a single string literal path, "
                "e.g. READ_JSONL('file.jsonl')."
            )
        path = path_arg.text()

        # Validate READ_JSONL's named options (Stage 3). Only `ignore_errors`
        # and `infer_sample_size` are wired through to rugo. A
        # user-written `explicit_schema` is not: the scan node pins the schema
        # it resolved from chunk 0 onto every chunk itself (see the module
        # docstring in opteryx/connectors/jsonl_io/__init__.py), and letting a
        # user override that at the READ_JSONL surface is a separate feature
        # with its own type-name validation. It fails loud with a distinct
        # error rather than being silently ignored or treated as a typo. Any
        # other key is an unrecognized option.
        named_args = node.named_args or {}

        def _literal_value(key):
            arg = named_args[key]
            if arg.node_type == NodeType.NESTED:
                arg = arg.centre
            return arg

        # `explicit_schema` is checked against every spelling the user could have
        # written -- `=>` (named_args) and `=` (a positional Eq expression) -- so the
        # documented gap reports itself either way rather than the second form
        # reporting a wrong operator for an option that would fail regardless.
        written_options = set(named_args)
        for extra in node.args[1:]:
            written_options.add(
                _option_name_of(extra.centre if extra.node_type == NodeType.NESTED else extra)
            )
        if "explicit_schema" in written_options:
            raise NotSupportedError(
                "READ_JSONL('explicit_schema=...') is not supported: the schema is "
                "resolved from the first file's first chunk and pinned onto every "
                "chunk; a user-declared override is not wired to READ_JSONL."
            )
        _validate_reader_options("READ_JSONL", node.args, named_args, _READ_JSONL_OPTIONS)

        if "ignore_errors" in named_args:
            arg = _literal_value("ignore_errors")
            if arg.node_type != NodeType.LITERAL or not isinstance(arg.value, bool):
                raise InvalidFunctionParameterError(
                    "READ_JSONL option 'ignore_errors' must be a boolean literal. It has to be a literal value, not a column or an expression."
                )
            fail_on_error = not arg.value
        else:
            fail_on_error = True

        # `infer_sample_size` sets how many leading records are read to decide BOTH the
        # column set (the union of their keys, first-seen order) and each column's type.
        # NDJSON is not required to be homogeneous, so a key absent from record 0 but
        # present in record 3 is still a column at the default of 5; a key that first
        # appears only past the window is not visible at all. There is no free choice of
        # default here -- some number has to be picked, and 5 is it.
        if "infer_sample_size" in named_args:
            arg = _literal_value("infer_sample_size")
            if (
                arg.node_type != NodeType.LITERAL
                or isinstance(arg.value, bool)
                or not isinstance(arg.value, int)
            ):
                raise InvalidFunctionParameterError(
                    "READ_JSONL option 'infer_sample_size' must be an integer literal. It has to be a literal value, not a column or an expression."
                )
            # Rejected here rather than left to rugo's own guard so the error names the SQL
            # option the user actually wrote instead of the reader's parameter.
            if arg.value <= 0:
                raise InvalidFunctionParameterError(
                    "READ_JSONL option 'infer_sample_size' must be greater than 0; "
                    f"received {arg.value}."
                )
            infer_sample_size = arg.value
        else:
            infer_sample_size = 5

        # `as_variant => 'data'`: one VARIANT column, `data`, holding each record's whole
        # text — no key is split out (JSONBench's one-column load). Nothing is inferred,
        # so the inference options mean nothing beside it and are refused.
        whole_record = None
        if "as_variant" in named_args:
            arg = _literal_value("as_variant")
            if arg.node_type != NodeType.LITERAL or type(arg.value) is not bytes or not arg.value:
                raise InvalidFunctionParameterError(
                    "READ_JSONL option 'as_variant' must be a non-empty string literal, the "
                    "name of the column, e.g. READ_JSONL('file.jsonl', as_variant => 'data')."
                )
            whole_record = arg.text()
            if "infer_sample_size" in named_args:
                raise InvalidFunctionParameterError(
                    "READ_JSONL option 'infer_sample_size' cannot be used with 'as_variant': "
                    "the record is read whole, so there is no schema to infer."
                )

        # Resolve the filesystem the same way Parquet scans do (protocol prefix
        # of the path -> opteryx.connectors.io_systems.create_filesystem). There
        # is no connector object yet for a bare file-path dataset function.
        protocol = path.split("://")[0] if "://" in path else ""
        is_glob = _is_glob_pattern(path)

        # "gcs://" is not a recognized scheme here -- reject it outright rather than
        # treating it as an alias for "gs://". (create_filesystem's own protocol_map
        # treats "gs"/"gcs" as equivalent for other, authorization-checked callers,
        # but the native Parquet scan gate (pool_reader.native_scan_rejection) only
        # recognizes the literal "gs://" prefix as remote and mis-detects "gcs://"
        # as local, so admitting it here for a bare dataset function is a trap, not
        # a convenience.)
        if protocol == "gcs":
            raise InvalidFunctionParameterError(
                f"READ_JSONL('{path}'): 'gcs://' is not a supported scheme; use 'gs://'."
            )
        # "file://" is not an alias for a local path: the local filesystem does not
        # strip it, so it used to fail opening the literal string. Refused outright,
        # before any filesystem is touched — name the local path itself.
        if protocol == "file":
            raise InvalidFunctionParameterError(
                f"READ_JSONL('{path}'): 'file://' is not a supported scheme; use the local path."
            )

        # SECURITY: unlike visit_scan (catalog-backed table scans, gated by
        # can_perform_action before any connector is opened), READ_JSONL is a bare
        # dataset function -- any SQL text that can reach the binder can name any
        # path. create_filesystem("gs") authenticates with this PROCESS's own
        # ambient service-account credentials (opteryx.connectors.io_systems.
        # gcs_filesystem.get_storage_credentials -> google.auth.default()), not
        # anything scoped to the requesting user, so it must never be used for a
        # user-supplied gs:// path here. Instead READ_JSONL always does a plain,
        # unauthenticated HTTPS GET (anonymous_gcs_filesystem) -- never a signed URL,
        # never the ambient bearer token. GCS's own object-level IAM decides the
        # outcome: a public object (e.g. gs://opteryx/...) is read; a private one
        # (e.g. gs://opteryx_data/...) 403s from GCS itself, not from any allow/deny
        # decision Opteryx makes. A glob pattern LISTS the prefix, and that is tried
        # anonymously too (anonymous_gcs_filesystem.list_files: no Authorization header);
        # a bucket that does not allow anonymous listing fails the query saying so and is
        # NEVER retried with a credential (docs/ANONYMOUS_REMOTE_READS_DESIGN.md). This does
        # not touch create_filesystem itself, so catalog-backed GCS read paths (visit_scan)
        # are unaffected; READ_PARQUET, READ_CSV and READ_AVRO below follow the same rule.
        _refuse_local_read("READ_JSONL", path, protocol)
        credential = _read_credential("READ_JSONL", path, protocol, named_args, context)
        if credential is not None:
            # A customer's own credential: listing is the store's to allow, so
            # globs work here - each expanded file is checked against SCOPE below.
            filesystem = _credentialed_filesystem(credential, protocol)
        elif protocol == "gs":
            from opteryx.connectors.io_systems.anonymous_gcs_filesystem import (
                anonymous_gcs_filesystem,
            )

            filesystem = anonymous_gcs_filesystem()
        elif protocol == "s3":
            # SECURITY: the S3 twin of the gs:// branch above, for the same reason -
            # create_filesystem("s3") signs with this process's own AWS credential
            # chain. See anonymous_s3_filesystem's docstring.
            from opteryx.connectors.io_systems.anonymous_s3_filesystem import (
                anonymous_s3_filesystem,
            )

            filesystem = anonymous_s3_filesystem()
        else:
            filesystem = create_filesystem(protocol)

        # Stage 4: glob support. A non-glob path is just a matched-file list of
        # length 1 -- there is no separate single-file code path, so Stages
        # 1-3's behavior for an exact path cannot diverge from this one.
        listed = _resolve_glob_files(path, filesystem) if is_glob else {}
        if is_glob and not listed:
            raise DatasetNotFoundError(connector="READ_JSONL", dataset=path)
        jsonl_files = list(listed) if is_glob else [path]
        _check_credential_scope("READ_JSONL", credential, jsonl_files)

        # Bind-time schema is resolved from the first matched file that actually
        # CONTAINS A RECORD (matches sorted lexicographically by path above);
        # every other matched file's decoded columns/types are validated against
        # this same schema at execution time (JsonlReadNode.read_morsels), the
        # identical fail-loud-on-mismatch policy already applied across chunks of
        # a single file.
        #
        # A record-less file -- zero bytes, or nothing but blank/whitespace lines
        # -- carries no schema to infer: rugo yields NO morsel at all for it, so
        # `next(iter(reader))` used to leak a bare StopIteration out of the
        # binder (surfacing as "RuntimeError: generator raised StopIteration",
        # PEP 479). Such a file is a legitimately empty relation, not a read
        # failure, so it is SKIPPED as a schema source rather than being allowed
        # to define one.
        #
        # Skipping matters beyond tidiness: with zero columns bound,
        # read_morsels' zero-column branch deliberately suppresses the per-file
        # schema-drift checks (nothing is projected, so nothing can disagree), so
        # binding zero columns off an empty FIRST file would make a glob silently
        # return column-less rows for every other matched file. Skipping keeps
        # the schema coming from a file that has one.
        sample_morsel = None
        schema_source_path = jsonl_files[0]
        size_samples = {}  # read_sizes.text_file_bytes

        # A whole-record read has its schema already: nothing is sampled.
        for candidate_path in jsonl_files if whole_record is None else ():
            file_obj = filesystem.open_input_file(candidate_path)
            try:
                # rugo.jsonl.read_metadata()'s type inference is a no-op today (the
                # 'schema' dict it returns is never populated in
                # rugo/src/jsonl/_jsonl_reader.pxi -> every column reports "object"),
                # so the real per-column DrakenType is read off an actual decode
                # instead -- there is no metadata-only path that reports types.
                #
                # That decode is bounded to the file's FIRST newline-aligned chunk
                # rather than the whole file. Decoding the whole file materialised a
                # vector for every row of every column purely to read the types back
                # off the result: ~450MB of peak RSS and half the wall time on a
                # 100MB file, and unbounded -- peak grew with file size, so a large
                # enough file could not be planned at all, however cheap its
                # execution.
                #
                # The bound is `iter_newline_chunks`' first chunk SPECIFICALLY, not
                # a smaller sample, and it is taken from that function rather than
                # recomputed here so the two cannot drift. rugo's inferred column
                # TYPES come from the whole buffer it is handed, not from the first
                # `infer_sample_size` records (that governs the column SET) -- a
                # column of ints that turns into floats halfway down a file decodes
                # as INT64 from a short prefix and FLOAT64 from the whole file. Since
                # read_morsels validates every chunk's decoded types against the
                # schema bound here, binding off anything OTHER than the exact bytes
                # of chunk 0 would make that check fail on chunk 0 itself for such a
                # file. Binding off chunk 0 makes them agree by construction.
                #
                # This does not make cross-chunk type drift safe -- a file whose
                # later chunks decode differently still fails loud there, exactly as
                # it did before this change; it just no longer fails on the first
                # chunk for a file that used to read fine.
                #
                # The resolved options are honored here too -- e.g. ignore_errors
                # must apply to this bind-time sample read, not just per-chunk
                # decode, or a malformed file would still fail loud at bind time
                # regardless of the option. A malformed record beyond chunk 0 is now
                # caught by that chunk's decode at execution time instead, under the
                # same fail_on_error policy and with the same error.
                #
                # A compressed file binds off the first chunk of its decompressed
                # stream — the same chunk the native Source's streaming decompressor
                # cuts first (see first_schema_chunk).
                schema_chunk, bytes_in, bytes_out = _first_schema_chunk(
                    file_obj.memoryview, candidate_path
                )
                listed[candidate_path] = len(file_obj.memoryview)
                if bytes_out:
                    size_samples.setdefault(extension(candidate_path), (bytes_in, bytes_out))
                if schema_chunk is None:
                    # Zero-byte file: no chunk at all, so no schema to infer. Handled
                    # as the record-less case below, the same as a file of blank lines.
                    candidate_morsel = None
                else:
                    with _rugo_read_jsonl(
                        schema_chunk,
                        fail_on_error=fail_on_error,
                        infer_sample_size=infer_sample_size,
                    ) as reader:
                        candidate_morsel = next(iter(reader), None)
            except RuntimeError as err:
                raise DatasetReadError(f"The JSONL file {md_code(candidate_path)} could not be read. {md_cause(err)}") from err
            finally:
                file_obj.close()

            if candidate_morsel is not None:
                sample_morsel = candidate_morsel
                schema_source_path = candidate_path
                break

        # Every matched file is record-less: the relation is genuinely empty and
        # binds with ZERO columns -- `SELECT *` over it returns no rows, and
        # naming a column fails loud with ColumnNotFoundError. This is exactly
        # what READ_CSV already binds for the same input (rugo.csv returns a
        # zero-column morsel rather than yielding nothing), so the two readers
        # agree on what an empty file means.
        if whole_record is not None:
            physical_names = [whole_record]
        elif sample_morsel is None:
            physical_names = []
        else:
            physical_names = [
                name.decode("utf-8") if isinstance(name, bytes) else name
                for name in sample_morsel.column_names
            ]

        if node.column_aliases:
            # READ_JSONL('...') AS alias(col1, col2, ...) -- renaming columns via
            # the alias's own column list (`node.column_aliases`) -- is not
            # supported: nothing maps the names onto the file's columns, so it is
            # refused here rather than silently ignored. `AS alias` (a
            # plain relation rename, no column list) is unaffected.
            raise NotSupportedError(
                f"READ_JSONL('{path}') AS alias(...) is not supported -- only "
                "AS alias (renaming the relation, not its columns) is. Use a "
                "**SELECT** ... AS new_name wrapper to rename individual columns."
            )
        external_names = physical_names

        relation_name = node.alias

        schema_columns = []
        for physical_name, external_name in zip(physical_names, external_names):
            if whole_record is not None:
                schema_columns.append(
                    context.plan_context.columns.relation_column(
                        relation_name, external_name, column_type=_lt.VARIANT, origin=[relation_name]
                    )
                )
                continue
            vector = sample_morsel.column(physical_name.encode("utf-8"))
            physical_type = vector.type
            if physical_type not in _JSONL_SUPPORTED_TYPES:
                raise NotSupportedError(
                    f"READ_JSONL column '{physical_name}' has inferred type "
                    f"{physical_type!r}, which Stage 1 does not support (only "
                    "INT64/UINT64/FLOAT64/BOOL/VARCHAR/NULL/ARRAY/VARIANT are supported)."
                )
            schema_columns.append(
                context.plan_context.columns.relation_column(
                    relation_name,
                    external_name,
                    column_type=column_type_from_vector(vector),
                    origin=[relation_name],
                )
            )

        schema = RelationSchema(name=relation_name, columns=schema_columns)
        context.schemas[relation_name] = schema

        # node.columns is deliberately left unset here (matching visit_scan's Scan
        # nodes, which never set it at bind time either): ProjectionPushdownStrategy
        # populates it for the first time from `node.schema.columns` filtered to
        # what's actually referenced above this node. Setting it here to the full
        # column list would make that same strategy's generic "collect this node's
        # own `.columns` as used identities" step (which runs before the
        # Scan/FunctionDataset pruning branch, for every node type) see every
        # column as already "used", defeating pruning for this node before it can
        # ever run.
        node.schema = schema
        # Carried for the physical operator (JsonlReadNode): the source path and
        # the file's own (pre-alias) column order/names, so decoded chunks can be
        # re-identified against the pruned `node.columns` the optimizer produces
        # (by identity, via jsonl_physical_by_identity below -- a positional zip
        # against this list would go stale once columns are pruned/reordered).
        node.dataset = path
        # Stage 4: the resolved, sorted, non-empty list of files this READ_JSONL
        # reads -- length 1 for a plain (non-glob) path, so JsonlReadNode has a
        # single fan-out loop rather than a separate single-file code path.
        node.jsonl_files = jsonl_files
        try:
            node.whole_file_bytes = text_file_bytes(filesystem, jsonl_files, listed, size_samples)
        except RuntimeError as err:
            raise DatasetReadError(f"A JSONL file of {md_code(path)} could not be read. {md_cause(err)}") from err
        node.jsonl_physical_columns = physical_names
        # Resolved READ_JSONL options (Stage 3), carried for the physical
        # operator (JsonlReadNode) to pass through to every chunk's decode.
        node.jsonl_fail_on_error = fail_on_error
        node.jsonl_infer_sample_size = infer_sample_size
        node.jsonl_whole_record = whole_record
        # identity -> pre-alias physical (JSON key) name. Stable across projection
        # pushdown pruning `node.columns` (SchemaColumn objects/identities are
        # reused, never re-minted, by that pass) -- physical_planner uses this to
        # recover the correct physical names for whatever subset of `node.columns`
        # survives optimization, and to translate pushed predicates' IDENTIFIER
        # operands into rugo's physical-name predicate tuples.
        node.jsonl_physical_by_identity = {
            schema_column.identity: physical_name
            for physical_name, schema_column in zip(physical_names, schema_columns)
        }
        # Enables predicate pushdown (opteryx/planner/optimizer/strategies/
        # predicate_pushdown.py's _handle_predicates gates on `node.connector`
        # being truthy and PredicatePushable-capable) for a plain col-OP-literal
        # comparison a rugo predicate tuple can express; see JsonlPredicatePushable
        # for exactly what shapes that covers.
        from opteryx.connectors.jsonl_io import JsonlPredicatePushable

        node.connector = JsonlPredicatePushable()
        if credential is not None:
            # Carried for the reader, which otherwise re-derives an anonymous
            # filesystem from the path's scheme. Not `.filesystem`: that names a
            # catalog connector's, whose remote files the reader refuses.
            node.connector.credentialed_filesystem = filesystem
    elif node.function == "READ_AVRO":
        from opteryx.connectors.avro_io import header_schema
        from rugo.rugo_native import read_avro_sample
        from opteryx.exceptions import DatasetReadError
        from opteryx.exceptions import NotSupportedError

        path, avro_files, listed, filesystem, credential = _bare_reader_source(
            "READ_AVRO", "file.avro", node, context, _READ_AVRO_OPTIONS
        )

        # The relation schema is the FIRST file's (matches sorted by path), read from its
        # header alone. Every file is then read with that schema as its READER schema,
        # so a file whose schema evolved resolves onto it — a field it lacks is NULL or
        # its default, an int widens to a long — and one that cannot fails the query
        # naming the file (docs/AVRO_READER_DESIGN.md §19.3). Unlike JSONL, an Avro file
        # with no records still states its schema, so no file is skipped.
        file_obj = filesystem.open_input_file(avro_files[0])
        try:
            reader_schema, columns = header_schema(file_obj.memoryview)
            first_rows, sampled_sizes = read_avro_sample(file_obj.memoryview, unsized(columns))
            first_size = len(file_obj.memoryview)
        except RuntimeError as err:
            raise DatasetReadError(
                f"The Avro file {md_code(avro_files[0])} could not be read. {md_cause(err)}"
            ) from err
        finally:
            file_obj.close()

        if node.column_aliases:
            raise NotSupportedError(
                f"READ_AVRO('{path}') AS alias(...) is not supported -- only AS alias "
                "(renaming the relation, not its columns) is. Use a **SELECT** ... AS "
                "new_name wrapper to rename individual columns."
            )

        relation_name = node.alias
        schema_columns = [
            context.plan_context.columns.relation_column(
                relation_name, name, column_type=column_type, origin=[relation_name]
            )
            for name, column_type in columns
        ]
        schema = RelationSchema(name=relation_name, columns=schema_columns)
        context.schemas[relation_name] = schema

        # node.columns is left unset, as for READ_JSONL: projection pushdown fills it.
        node.schema = schema
        node.dataset = path
        node.avro_files = avro_files
        node.column_bytes = column_bytes(
            schema_columns,
            first_rows,
            sampled_sizes,
            first_size,
            sum(listed.values()) or first_size,
        )
        node.avro_physical_columns = [name for name, _ in columns]
        node.avro_physical_by_identity = {
            schema_column.identity: name
            for (name, _), schema_column in zip(columns, schema_columns)
        }
        node.avro_reader_schema = reader_schema
        # With `credentials`, the reader reads each file through this filesystem
        # (AvroReadNode.native_scan_locations); otherwise it re-derives the anonymous
        # one from the path's scheme.
        node.avro_credentialed_filesystem = filesystem if credential is not None else None
        # No predicate is pushed into the reader (Avro has no statistics), so no
        # connector: every predicate stays a Filter above the scan.
    elif node.function == "READ_ORC":
        from opteryx.connectors.orc_io import header_schema
        from opteryx.connectors.orc_io import reader_columns
        from rugo.rugo_native import read_orc_metadata
        from rugo.rugo_native import read_orc_sample
        from opteryx.exceptions import DatasetReadError
        from opteryx.exceptions import NotSupportedError

        path, orc_files, listed, filesystem, credential = _bare_reader_source(
            "READ_ORC", "file.orc", node, context, _READ_ORC_OPTIONS
        )

        # The relation schema is the FIRST file's footer (matches sorted by path), and every file is
        # then read as it, matched by name: a column a later file lacks is NULL, a narrower integer
        # or float widens, and a file that cannot be read that way fails the query naming it
        # (docs/ORC_READER_DESIGN.md). An ORC file states its schema even with no rows.
        file_obj = filesystem.open_input_file(orc_files[0])
        try:
            columns = header_schema(file_obj.memoryview, md_code(orc_files[0]))
            first_metadata = read_orc_metadata(file_obj.memoryview)
            value_sizes = {
                c["name"]: c["value_bytes"]
                for c in first_metadata["columns"]
                if c["value_bytes"] is not None
            }
            value_sizes.update(
                read_orc_sample(
                    file_obj.memoryview,
                    [name for name in unsized(columns) if name not in value_sizes],
                )
            )
            first_size = len(file_obj.memoryview)
        except RuntimeError as err:
            raise DatasetReadError(
                f"The ORC file {md_code(orc_files[0])} could not be read. {md_cause(err)}"
            ) from err
        finally:
            file_obj.close()

        if node.column_aliases:
            raise NotSupportedError(
                f"READ_ORC('{path}') AS alias(...) is not supported -- only AS alias "
                "(renaming the relation, not its columns) is. Use a **SELECT** ... AS "
                "new_name wrapper to rename individual columns."
            )

        relation_name = node.alias
        schema_columns = [
            context.plan_context.columns.relation_column(
                relation_name, name, column_type=column_type, origin=[relation_name]
            )
            for name, column_type in columns
        ]
        schema = RelationSchema(name=relation_name, columns=schema_columns)
        context.schemas[relation_name] = schema

        # node.columns is left unset, as for READ_AVRO: projection pushdown fills it.
        node.schema = schema
        node.dataset = path
        node.orc_files = orc_files
        node.column_bytes = column_bytes(
            schema_columns,
            first_metadata["num_rows"],
            value_sizes,
            first_size,
            sum(listed.values()) or first_size,
        )
        node.orc_physical_columns = [name for name, _ in columns]
        node.orc_physical_by_identity = {
            schema_column.identity: name
            for (name, _), schema_column in zip(columns, schema_columns)
        }
        node.orc_reader_columns = reader_columns(path, schema_columns, match_by_id=False)
        # With `credentials`, the reader reads each file through this filesystem
        # (OrcReadNode.native_scan_locations); otherwise it re-derives the anonymous one from the
        # path's scheme. No predicate is pushed into the reader, so no connector.
        node.orc_credentialed_filesystem = filesystem if credential is not None else None
    elif node.function == "READ_VORTEX":
        from opteryx.connectors.io_systems._file_info import pinned_version
        from opteryx.connectors.vortex_io import VortexPredicatePushable
        from opteryx.connectors.vortex_io import header_schema
        from opteryx.connectors.vortex_io import read_tail
        from opteryx.connectors.vortex_io import read_segments
        from rugo.rugo_native import read_vortex_sample
        from rugo.rugo_native import vortex_sample_segments
        from opteryx.exceptions import DatasetReadError
        from opteryx.exceptions import NotSupportedError

        path, vortex_files, _, filesystem, credential = _bare_reader_source(
            "READ_VORTEX", "file.vortex", node, context, _READ_VORTEX_OPTIONS
        )

        # The relation schema is the FIRST file's tail (matches sorted by path), read in ranges as
        # a Vortex folder's is; the native scan checks every file holds each projected column with
        # that type, and fails the query naming the file that does not. A column rugo does not
        # decode binds untyped and is refused only by a scan that reads it. Each file's size is
        # fixed here: a remote file's tail is read from its end.
        # So is its version: a file rewritten before the query's last read of it fails the query.
        try:
            file_infos = filesystem.get_file_info(vortex_files)
            vortex_file_sizes = [info.size for info in file_infos]
            vortex_file_versions = [pinned_version(info) for info in file_infos]
            tail = read_tail(
                filesystem, vortex_files[0], vortex_file_sizes[0], vortex_file_versions[0]
            )
            columns = header_schema(tail, vortex_file_sizes[0])
            sampled_columns = unsized(columns)
            wanted = vortex_sample_segments(tail, vortex_file_sizes[0], sampled_columns)
            first_rows, sampled_sizes = read_vortex_sample(
                tail,
                vortex_file_sizes[0],
                read_segments(filesystem, vortex_files[0], wanted, vortex_file_versions[0]),
                sampled_columns,
            )
        except RuntimeError as err:
            raise DatasetReadError(
                f"The Vortex file {md_code(vortex_files[0])} could not be read. {md_cause(err)}"
            ) from err

        if node.column_aliases:
            raise NotSupportedError(
                f"READ_VORTEX('{path}') AS alias(...) is not supported -- only AS alias "
                "(renaming the relation, not its columns) is. Use a **SELECT** ... AS "
                "new_name wrapper to rename individual columns."
            )

        relation_name = node.alias
        schema_columns = [
            context.plan_context.columns.relation_column(
                relation_name, name, column_type=column_type, origin=[relation_name]
            )
            for name, column_type in columns
        ]
        schema = RelationSchema(name=relation_name, columns=schema_columns)
        context.schemas[relation_name] = schema

        # node.columns is left unset, as for READ_ORC: projection pushdown fills it.
        node.schema = schema
        node.dataset = path
        node.vortex_files = vortex_files
        node.vortex_file_sizes = vortex_file_sizes
        node.vortex_file_versions = vortex_file_versions
        node.column_bytes = column_bytes(
            schema_columns,
            first_rows,
            sampled_sizes,
            vortex_file_sizes[0],
            sum(vortex_file_sizes),
        )
        # With `credentials`, the native scan reads each file through a URL signed with this
        # filesystem (VortexReadNode.native_scan_locations); otherwise it re-derives the anonymous
        # one from the path's scheme.
        node.vortex_credentialed_filesystem = filesystem if credential is not None else None
        # Predicates push as they do for a folder of .vortex files; the native scan applies them.
        node.connector = VortexPredicatePushable()
    elif node.function == "READ_PARQUET":
        from opteryx.connectors._rugo_schema import rugo_to_relation_schema
        from opteryx.connectors.filesystem_connector import FileSystemTable
        from opteryx.connectors.io_systems import create_filesystem
        from opteryx.connectors.io_systems._file_info import pinned_version
        from opteryx.connectors.parquet_io import fetch_column_stats_many
        from opteryx.exceptions import DatasetNotFoundError
        from opteryx.exceptions import DatasetReadError
        from opteryx.exceptions import NotSupportedError
        from opteryx.compiled.planner.native_manifest import NativeManifestBuilder
        from opteryx.models.manifest import Manifest
        from rugo.parquet import read_metadata_from_memoryview

        path_arg = node.args[0] if node.args else None
        if path_arg is not None and path_arg.node_type == NodeType.NESTED:
            path_arg = path_arg.centre
        if (
            path_arg is None
            or path_arg.node_type != NodeType.LITERAL
            or type(path_arg.value) is not bytes
        ):
            raise InvalidFunctionParameterError(
                "READ_PARQUET requires a single string literal path, "
                "e.g. READ_PARQUET('file.parquet')."
            )
        path = path_arg.text()

        # Unlike READ_JSONL, Parquet's schema is unambiguous (read straight off the
        # file's own footer, not inferred from sample rows), so there is nothing
        # analogous to Stage 3's ignore_errors/infer_sample_size to
        # configure -- any option but `credentials` (which names a secret to read a
        # private bucket with, not a parse setting) is a mistake, not a typo to
        # silently ignore, in either spelling.
        _validate_reader_options(
            "READ_PARQUET", node.args, node.named_args or {}, _READ_PARQUET_OPTIONS
        )

        protocol = path.split("://")[0] if "://" in path else ""
        is_glob = _is_glob_pattern(path)

        # "gcs://" is not a recognized scheme -- see the identical check/comment on
        # the READ_JSONL branch above (pool_reader's native scan gate only matches
        # the literal "gs://" prefix and mis-detects "gcs://" as a local path).
        if protocol == "gcs":
            raise InvalidFunctionParameterError(
                f"READ_PARQUET('{path}'): 'gcs://' is not a supported scheme; use 'gs://'."
            )

        # SECURITY: identical reasoning and mechanism to READ_JSONL's gs:// handling
        # above -- READ_PARQUET is equally a bare dataset function with no
        # can_perform_action authorization layer, so it must never use this
        # process's ambient/platform GCS credentials for a user-supplied path.
        _refuse_local_read("READ_PARQUET", path, protocol)
        credential = _read_credential(
            "READ_PARQUET", path, protocol, node.named_args or {}, context
        )
        if credential is not None:
            # Held by the FileSystemTable below, which is what the scan router
            # (parquet_read.resolve_scan_filesystem) reads - so the scan uses this
            # filesystem and never builds one from the path's scheme.
            filesystem = _credentialed_filesystem(credential, protocol)
            storage_type = "GCS" if protocol == "gs" else "S3"
        elif protocol == "gs":
            from opteryx.connectors.io_systems.anonymous_gcs_filesystem import (
                anonymous_gcs_filesystem,
            )

            filesystem = anonymous_gcs_filesystem()
            storage_type = "GCS"
        elif protocol == "s3":
            # SECURITY: the S3 twin of the gs:// branch above, for the same reason -
            # create_filesystem("s3") signs with this process's own AWS credential
            # chain. See anonymous_s3_filesystem's docstring.
            from opteryx.connectors.io_systems.anonymous_s3_filesystem import (
                anonymous_s3_filesystem,
            )

            filesystem = anonymous_s3_filesystem()
            storage_type = "S3"
        else:
            filesystem = create_filesystem(protocol)
            storage_type = {"http": "HTTP", "https": "HTTP"}.get(protocol, "LOCAL")

        # Bind-time file resolution: a non-glob path is just a matched-file list of
        # length 1, mirroring READ_JSONL's Stage 4 design so the two cases can never
        # diverge. A glob's candidates are filtered to '.parquet' (the same silent
        # non-parquet-file exclusion FileSystemConnector already applies to ordinary
        # directory-backed Parquet datasets -- not a stricter policy invented here).
        if is_glob:
            parquet_files = [
                f for f in _resolve_glob_files(path, filesystem) if f.lower().endswith(".parquet")
            ]
            if not parquet_files:
                raise DatasetNotFoundError(connector="READ_PARQUET", dataset=path)
        else:
            parquet_files = [path]
        _check_credential_scope("READ_PARQUET", credential, parquet_files)

        try:
            file_infos = filesystem.get_file_info(parquet_files)
        except RuntimeError as err:
            raise DatasetReadError(f"Unable to read {md_code(path)}. {md_cause(err)}") from err
        # SECURITY + CORRECTNESS: a READ_* path is the CUSTOMER's object - mutable,
        # and readable only with the caller's own credential. Every Parquet cache tier
        # (parsed/bytes/disk/shared footers, the chunk cache) keys a file by path, so
        # record the version THIS caller's authorised HEAD just observed: its presence
        # on the filesystem makes pool_reader key every tier by (path, version) for
        # this scan. A cached entry is then served only for the exact object version
        # this caller proved it can read - never a rewritten file's stale footer or
        # bytes, never another tenant's object at a reused path. Every read of the file
        # in this query, the schema's first, must then come from that version, or the
        # query fails. A store that sent no version header falls back to the HEAD's size
        # (weak, but never shared with a different-size object).
        filesystem.object_versions = {
            f: pinned_version(info) for f, info in zip(parquet_files, file_infos)
        }

        # Bind-time schema comes from the first file's own footer (Parquet's schema
        # is embedded and unambiguous, unlike READ_JSONL's sample-row inference) --
        # a real rugo metadata read, same primitive FileSystemTable.read_blob(...,
        # just_schema=True) uses for catalog/ad-hoc Parquet scans.
        schema_source_path = parquet_files[0]
        stream = filesystem.open_input_stream(
            schema_source_path, version=filesystem.object_versions[schema_source_path]
        )
        try:
            rugo_metadata = read_metadata_from_memoryview(stream.memoryview)
        except RuntimeError as err:
            raise DatasetReadError(f"The Parquet file {md_code(schema_source_path)} could not be read. {md_cause(err)}") from err
        finally:
            stream.close()

        relation_name = node.alias
        physical_schema = rugo_to_relation_schema(rugo_metadata, schema_name=relation_name)
        physical_names = [c.name for c in physical_schema.columns]

        if node.column_aliases:
            # See the identical check/comment on the READ_JSONL branch above --
            # AS alias(col1, col2, ...) column renaming is not supported; AS
            # alias (relation rename only) is unaffected.
            raise NotSupportedError(
                f"READ_PARQUET('{path}') AS alias(...) is not supported -- only "
                "AS alias (renaming the relation, not its columns) is. Use a "
                "**SELECT** ... AS new_name wrapper to rename individual columns."
            )
        external_names = physical_names

        schema_columns = [
            context.plan_context.columns.relation_column(
                relation_name,
                external_name,
                column_type=physical_column.column_type,
                origin=[relation_name],
            )
            for physical_column, external_name in zip(physical_schema.columns, external_names)
        ]
        schema = RelationSchema(name=relation_name, columns=schema_columns)
        context.schemas[relation_name] = schema

        # Manifest: each file with its row counts and its own footer statistics, as a
        # folder of Parquet files gets them (FileSystemTable._native_manifest).
        # Every file's footer, for the meter. The scan reads the same ones and finds them cached.
        try:
            footers = fetch_column_stats_many(
                filesystem,
                parquet_files,
                {f: info.size for f, info in zip(parquet_files, file_infos) if info.size},
            )
        except RuntimeError as err:
            raise DatasetReadError(
                f"A Parquet file of {md_code(path)} could not be read. {md_cause(err)}"
            ) from err
        encoded_sizes = dict.fromkeys(physical_names, 0)
        for _, _, column_stats in footers:
            column_stats.bind_schema(physical_names)
            for position, name in enumerate(physical_names):
                encoded_sizes[name] += column_stats.get_uncompressed_size(position) or 0
        node.column_bytes = column_bytes(
            schema_columns, sum(rows for rows, _, _ in footers), encoded_sizes
        )
        # After the schema's columns, one per typed VARIANT leaf a footer states
        # statistics for, named by its Parquet column path: a path pushed into the
        # scan takes its statistics from its leaf (ParquetVariantExtractionStrategy).
        leaves = {}
        for _, _, column_stats in footers:
            leaves.update(column_stats.variant_leaves())
        builder = NativeManifestBuilder(
            tuple(column.name for column in schema.columns) + tuple(leaves),
            tuple(column.column_type.physical for column in schema.columns) + tuple(leaves.values()),
            False,
            True,
        )
        for f, info, (record_count, row_group_count, column_stats) in zip(
            parquet_files, file_infos, footers, strict=True
        ):
            row = builder.add_file(f, "PARQUET", -1, info.size or 0)
            builder.set_file_counts(row, record_count, row_group_count)
            builder.set_footer(row, column_stats)
        manifest = Manifest(builder.build({}), schema)

        # node.connector is a real FileSystemTable (not just a predicate-pushdown
        # capability marker the way JsonlPredicatePushable is for READ_JSONL) --
        # this READ_PARQUET reuses the existing native ParquetReadNode wholesale
        # (physical_planner._create_function_dataset_node), which reads
        # connector.filesystem/.storage_type/.dataset directly, exactly as it does
        # for a catalog-backed or ad-hoc-registered Scan.
        table = FileSystemTable(
            dataset=path,
            filesystem=filesystem,
            storage_type=storage_type,
            telemetry=context.telemetry,
        )
        table.schema = schema

        # node.columns deliberately left unset -- see the identical comment on the
        # READ_JSONL branch above; ProjectionPushdownStrategy populates it later.
        node.schema = schema
        node.manifest = manifest
        node.dataset = path
        node.connector = table
    elif node.function == "READ_CSV":
        from opteryx.connectors.csv_io import CsvPredicatePushable
        from opteryx.connectors.csv_io import read_csv_file
        from opteryx.connectors.io_systems import create_filesystem
        from opteryx.exceptions import DatasetNotFoundError
        from opteryx.exceptions import DatasetReadError
        from opteryx.exceptions import NotSupportedError

        path_arg = node.args[0] if node.args else None
        if path_arg is not None and path_arg.node_type == NodeType.NESTED:
            path_arg = path_arg.centre
        if (
            path_arg is None
            or path_arg.node_type != NodeType.LITERAL
            or type(path_arg.value) is not bytes
        ):
            raise InvalidFunctionParameterError(
                "READ_CSV requires a single string literal path, "
                "e.g. READ_CSV('file.csv')."
            )
        path = path_arg.text()

        # Validate READ_CSV's named options. `separator`/`has_header_row` map
        # directly to rugo's own `delimiter`/`has_header` params; `ignore_errors`/
        # `infer_sample_size` map to rugo's `fail_on_error` (inverted, the same
        # translation READ_JSONL's `ignore_errors` gets above) / `infer_sample_size`.
        named_args = node.named_args or {}

        def _literal_value(key):
            arg = named_args[key]
            if arg.node_type == NodeType.NESTED:
                arg = arg.centre
            return arg

        _validate_reader_options("READ_CSV", node.args, named_args, _READ_CSV_OPTIONS)

        if "separator" in named_args:
            arg = _literal_value("separator")
            if (
                arg.node_type != NodeType.LITERAL
                or type(arg.value) is not bytes
                or len(arg.text()) != 1
            ):
                raise InvalidFunctionParameterError(
                    "READ_CSV option 'separator' must be a single-character string literal. It has to be a literal value, not a column or an expression."
                )
            separator = arg.text()
        else:
            separator = ","

        if "has_header_row" in named_args:
            arg = _literal_value("has_header_row")
            if arg.node_type != NodeType.LITERAL or not isinstance(arg.value, bool):
                raise InvalidFunctionParameterError(
                    "READ_CSV option 'has_header_row' must be a boolean literal. It has to be a literal value, not a column or an expression."
                )
            has_header_row = arg.value
        else:
            has_header_row = True

        if "ignore_errors" in named_args:
            arg = _literal_value("ignore_errors")
            if arg.node_type != NodeType.LITERAL or not isinstance(arg.value, bool):
                raise InvalidFunctionParameterError(
                    "READ_CSV option 'ignore_errors' must be a boolean literal. It has to be a literal value, not a column or an expression."
                )
            fail_on_error = not arg.value
        else:
            fail_on_error = True

        if "infer_sample_size" in named_args:
            arg = _literal_value("infer_sample_size")
            if (
                arg.node_type != NodeType.LITERAL
                or isinstance(arg.value, bool)
                or not isinstance(arg.value, int)
                or arg.value <= 0
            ):
                raise InvalidFunctionParameterError(
                    "READ_CSV option 'infer_sample_size' must be a positive integer literal. It has to be a literal value, not a column or an expression."
                )
            infer_sample_size = arg.value
        else:
            infer_sample_size = 5

        # Resolve the filesystem the same way READ_JSONL/READ_PARQUET do (protocol
        # prefix of the path -> opteryx.connectors.io_systems.create_filesystem).
        protocol = path.split("://")[0] if "://" in path else ""
        is_glob = _is_glob_pattern(path)

        # "gcs://" is not a recognized scheme -- see the identical check/comment on
        # the READ_JSONL branch above.
        if protocol == "gcs":
            raise InvalidFunctionParameterError(
                f"READ_CSV('{path}'): 'gcs://' is not a supported scheme; use 'gs://'."
            )

        # SECURITY: identical reasoning and mechanism to READ_JSONL's gs:// handling
        # above -- READ_CSV is equally a bare dataset function with no
        # can_perform_action authorization layer, so it must never use this
        # process's ambient/platform GCS credentials for a user-supplied path.
        _refuse_local_read("READ_CSV", path, protocol)
        credential = _read_credential("READ_CSV", path, protocol, named_args, context)
        if credential is not None:
            filesystem = _credentialed_filesystem(credential, protocol)
        elif protocol == "gs":
            from opteryx.connectors.io_systems.anonymous_gcs_filesystem import (
                anonymous_gcs_filesystem,
            )

            filesystem = anonymous_gcs_filesystem()
        elif protocol == "s3":
            # SECURITY: the S3 twin of the gs:// branch above, for the same reason -
            # create_filesystem("s3") signs with this process's own AWS credential
            # chain. See anonymous_s3_filesystem's docstring.
            from opteryx.connectors.io_systems.anonymous_s3_filesystem import (
                anonymous_s3_filesystem,
            )

            filesystem = anonymous_s3_filesystem()
        else:
            filesystem = create_filesystem(protocol)

        # Stage 4-equivalent glob support, mirroring READ_JSONL: a non-glob path
        # is just a matched-file list of length 1, so there is no separate
        # single-file code path.
        listed = _resolve_glob_files(path, filesystem) if is_glob else {}
        if is_glob and not listed:
            raise DatasetNotFoundError(connector="READ_CSV", dataset=path)
        csv_files = list(listed) if is_glob else [path]
        _check_credential_scope("READ_CSV", credential, csv_files)

        # Bind-time schema: a real, full rugo.csv.read_csv() pass over the first
        # matched file that actually CONTAINS A RECORD. Unlike READ_JSONL's cheap
        # first-chunk peek, this reads the whole file -- rugo.csv has no chunked
        # entry point to sample from cheaply (see opteryx.connectors.csv_io's
        # module docstring), and unlike Parquet there is no embedded footer schema
        # to read instead. The same file is read again at execution time by
        # CsvReadNode; this double-read is an accepted v1 cost, not an oversight.
        #
        # A record-less file has no schema to give: a zero-byte file has no columns
        # at all (rugo refuses it, so it is skipped before the decode), and a
        # header-only file has names but no values, so its types are only the
        # sniffer's defaults. Either is skipped as a schema source for the same
        # reason READ_JSONL skips its record-less files: binding off an empty FIRST
        # file would give every other matched file the wrong schema.
        sample_morsel = None
        schema_source_path = csv_files[0]
        size_samples = {}  # read_sizes.text_file_bytes

        for candidate_path in csv_files:
            file_obj = filesystem.open_input_file(candidate_path)
            try:
                candidate_data = file_obj.memoryview
                listed[candidate_path] = len(candidate_data)
                if len(candidate_data) == 0:
                    continue
                _, bytes_in, bytes_out = _first_schema_chunk(candidate_data, candidate_path)
                if bytes_out:
                    size_samples.setdefault(extension(candidate_path), (bytes_in, bytes_out))
                candidate_morsel = read_csv_file(
                    candidate_data,
                    candidate_path,
                    delimiter=separator,
                    has_header=has_header_row,
                    fail_on_error=fail_on_error,
                    infer_sample_size=infer_sample_size,
                )
            except RuntimeError as err:
                raise DatasetReadError(f"The CSV file {md_code(candidate_path)} could not be read. {md_cause(err)}") from err
            finally:
                file_obj.close()

            if candidate_morsel.num_rows > 0:
                sample_morsel = candidate_morsel
                schema_source_path = candidate_path
                break

        # Every matched file is record-less -- a genuinely empty relation, bound
        # with zero columns. Matches READ_JSONL's identical case above.
        if sample_morsel is None:
            physical_names = []
        else:
            physical_names = [
                name.decode("utf-8") if isinstance(name, bytes) else name
                for name in sample_morsel.column_names
            ]

        if node.column_aliases:
            # See the identical check/comment on the READ_JSONL branch above --
            # AS alias(col1, col2, ...) column renaming is not supported; AS
            # alias (relation rename only) is unaffected.
            raise NotSupportedError(
                f"READ_CSV('{path}') AS alias(...) is not supported -- only "
                "AS alias (renaming the relation, not its columns) is. Use a "
                "**SELECT** ... AS new_name wrapper to rename individual columns."
            )
        external_names = physical_names

        relation_name = node.alias

        schema_columns = []
        for physical_name, external_name in zip(physical_names, external_names):
            vector = sample_morsel.column(physical_name.encode("utf-8"))
            physical_type = vector.type
            if physical_type not in _CSV_SUPPORTED_TYPES:
                raise NotSupportedError(
                    f"READ_CSV column '{physical_name}' has inferred type "
                    f"{physical_type!r}, which is not supported (only "
                    "INT64/FLOAT64/VARCHAR/NULL are supported)."
                )
            schema_columns.append(
                context.plan_context.columns.relation_column(
                    relation_name,
                    external_name,
                    column_type=ColumnType(physical=physical_type),
                    origin=[relation_name],
                )
            )

        schema = RelationSchema(name=relation_name, columns=schema_columns)
        context.schemas[relation_name] = schema

        # node.columns deliberately left unset -- see the identical comment on the
        # READ_JSONL branch above; ProjectionPushdownStrategy populates it later.
        node.schema = schema
        # Carried for the physical operator (CsvReadNode): the source path(s) and
        # the file's own (pre-alias) column order/names, mirroring READ_JSONL's
        # jsonl_files/jsonl_physical_columns.
        node.dataset = path
        node.csv_files = csv_files
        try:
            node.whole_file_bytes = text_file_bytes(filesystem, csv_files, listed, size_samples)
        except RuntimeError as err:
            raise DatasetReadError(f"A CSV file of {md_code(path)} could not be read. {md_cause(err)}") from err
        node.csv_physical_columns = physical_names
        # Resolved READ_CSV options, carried for the physical operator to pass
        # through to every file's decode.
        node.csv_separator = separator
        node.csv_has_header_row = has_header_row
        node.csv_fail_on_error = fail_on_error
        node.csv_infer_sample_size = infer_sample_size
        # identity -> pre-alias physical (CSV header) name -- see the identical
        # jsonl_physical_by_identity comment on the READ_JSONL branch above.
        node.csv_physical_by_identity = {
            schema_column.identity: physical_name
            for physical_name, schema_column in zip(physical_names, schema_columns)
        }
        # Enables predicate pushdown for a plain col-OP-literal comparison a
        # rugo predicate tuple can express; see CsvPredicatePushable.
        node.connector = CsvPredicatePushable()
        if credential is not None:
            node.connector.credentialed_filesystem = filesystem
    else:
        raise UnsupportedSyntaxError(f"{node.function} cannot be used in place of a table. It returns a value, not a set of rows, so it belongs in the **SELECT** list rather than the **FROM** clause.")
    return node, context


def _mark_invisible(schema, described, context: BindingContext, table) -> None:
    """A table's search index columns are invisible: out of `*`, selectable by name. Each is
    also recorded against the text column it describes, so COSINE / MATCH over that column
    read it (RAG design §6.2); `table` names the embedder that made an embedding."""
    for described_column in described.columns:
        index_type = search_index_type(described_column)
        if index_type is None:
            continue
        index_column = schema.column(described_column.name)
        context.invisible_identities.add(index_column.identity)
        source = schema.column(described_column.purpose["describes"])
        context.search_indexes[source.identity] = (index_type, index_column, table)
        context.plan_context.search_index_columns[index_column.identity] = (source, index_column)


def visit_scan(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    import time as _bind_time

    from opteryx.connectors import connector_factory
    from opteryx.exceptions import DatabaseError
    from opteryx.managers.permissions import can_perform_action

    # Captured before the case-fold below so connectors that opt in via
    # requires_original_case (e.g. MabelConnector's preserve_sql_case) can
    # recover exactly what the user typed - once .lower() runs, the original
    # casing is gone for good.
    original_relation = node.relation
    node.relation = node.relation.lower()

    # Resolve a well-known dataset's alias to its canonical name here, before any
    # connector, catalog or telemetry work — so the rest of the engine only ever
    # sees one name for one relation. Today that is `$no_table` -> `$one_row`.
    from opteryx.connectors.virtual_data_connector import canonical_dataset_name

    canonical = canonical_dataset_name(node.relation)
    if canonical != node.relation:
        # An unaliased `FROM $no_table` carries the typed name as its alias too,
        # which would print as "$one_row AS $no_table" and leak the old name into
        # the plan anyway. The alias is only rewritten when it IS the old name —
        # an alias the user actually chose is theirs and is left alone.
        if node.alias == node.relation:
            node.alias = canonical
        node.relation = canonical

    # Internal-only relations back a dedicated SQL surface and must not be
    # addressable by name. `internal_relation` is set by the planner that owns the
    # surface (e.g. plan_show_variables) and is never set from user SQL, so this
    # rejects the typed form without blocking the sanctioned one. Checked before
    # any connector/catalog work so a rejected scan costs nothing.
    from opteryx.connectors.virtual_data_connector import INTERNAL_ONLY_SURFACES

    if node.relation in INTERNAL_ONLY_SURFACES and not node.internal_relation:
        # Name the surface that replaces the one they typed. A generic "use SHOW
        # VARIABLES" would send a `$user` caller to the wrong statement.
        surface = INTERNAL_ONLY_SURFACES[node.relation]
        raise UnsupportedSyntaxError(
            f"'{node.relation}' cannot be queried directly; use `{surface}`."
        )

    # Case-folded: a relation alias is an unquoted SQL identifier, so `FROM t P, t
    # p` collides exactly as `FROM t p, t p` does — the same fold `locate_identifier`
    # applies when resolving a reference (binder.py's `_candidates`). Without this,
    # two same-name-different-case aliases would both register and a later
    # case-insensitive reference to either would find both, raising
    # AmbiguousIdentifierError somewhere downstream instead of this clearer error here.
    if node.alias and node.alias.lower() in {r.lower() for r in context.relations}:
        raise AmbiguousDatasetError(dataset=node.alias)

    # External-IO instrumentation for the binder (a big, mostly-invisible chunk of
    # time_planning_binder for catalog datasets): connector/catalog resolution and
    # the dataset metadata fetch (schema + footer stats over GCS/Firestore) are the
    # per-query network cost paid before any data reads. Accumulated across scans;
    # time_ prefix → as_dict reports seconds.
    _bind_connector0 = _bind_time.monotonic_ns()

    # Get connector gateway (cached by prefix)
    gateway = connector_factory(node.relation, telemetry=context.telemetry)

    # Extract the dataset name (remove prefix if configured)
    dataset_name = node.relation

    if (
        node.version is not None or node.version_tag is not None
    ) and not gateway.supports_version_travel:
        raise UnsupportedSyntaxError(
            f"VERSION AS OF is not supported for {node.relation} - it requires a "
            "connector with snapshot-based time travel."
        )

    # Create table-specific engine
    engine_kwargs = {}
    if gateway.requires_variables:
        engine_kwargs["variables"] = context.execution_context.variables
    if gateway.supports_diachronic:
        engine_kwargs["at_date"] = node.at_date
        engine_kwargs["version"] = node.version
        engine_kwargs["version_tag"] = node.version_tag
    if gateway.requires_execution_context:
        engine_kwargs["execution_context"] = context.execution_context
    if gateway.requires_original_case:
        engine_kwargs["original_relation"] = original_relation

    # Reuse the dataset resolved by the catalog resolution step, if present, so
    # table_engine doesn't re-read the catalog. Absent → normal binding path.
    resolved_dataset = node.resolved_dataset
    if resolved_dataset is not None:
        engine_kwargs["prefetched_table"] = resolved_dataset

    node.connector = gateway.table_engine(
        dataset_name, telemetry=context.telemetry, **engine_kwargs
    )
    if context.telemetry is not None:
        context.telemetry.time_binding_connector += (
            _bind_time.monotonic_ns() - _bind_connector0
        )

    # ensure this user can read the table. Relations that govern their own
    # per-row permissions (e.g. information_schema, which filters each row it
    # emits by the caller's READ access to the underlying table) opt out of
    # this relation-level gate rather than being blocked from the metadata
    # view entirely.
    if not node.connector.self_governs_permissions:
        if not can_perform_action(context.execution_context, node.relation, action="READ"):
            # A view is expanded before it reaches here, so the relation being
            # refused can be one the caller never wrote. Name the view they did
            # write, or the refusal reads as being about a table they have never
            # heard of - see relation_resolver, which stamps `via_view`.
            via_view = node.via_view
            if via_view:
                raise PermissionError(
                    f"View {via_view} reads {node.relation}, which the user does not "
                    "have permission to read"
                )
            raise PermissionError(f"User does not have permission to read {node.relation}")

    # SHOW MANIFEST FOR exposes file paths/layout, not just data — stricter
    # than READ, and independent of self_governs_permissions (no connector
    # self-governs manifest access the way information_schema self-governs
    # per-row READ).
    if node.for_manifest_only:
        if not can_perform_action(context.execution_context, node.relation, action="MANIFEST"):
            raise PermissionError(
                f"User does not have permission to view the manifest for {node.relation}"
            )

    # SHOW ALL SNAPSHOTS FOR is held to the same owner-tier gate, for a related
    # reason: the rows it adds are expired snapshots, which describe what this
    # relation is still holding in the restore window and for how long. That is
    # a question about the storage and its retention, not about data the caller
    # can already read - and acting on the answer (restoring one) is the
    # owner's to do. The plain SHOW SNAPSHOTS FOR stays at READ.
    #
    # It reuses the MANIFEST action rather than introducing one: the action
    # vocabulary is closed (opteryx.managers.permissions), a capability maps an
    # unknown action to no roles at all, and a name this engine invented would
    # therefore refuse every caller - including owners - until every deployed
    # capability shipped it. Splitting them later is a capability change, not
    # an engine one.
    if node.history_view == "snapshots_all":
        if not can_perform_action(context.execution_context, node.relation, action="MANIFEST"):
            raise PermissionError(
                f"User does not have permission to view expired snapshots for {node.relation}"
            )

    if node.connector.requires_variables:
        node.connector.variables = context.execution_context.variables
    if gateway.supports_diachronic:
        node.connector.start_date = node.start_date
        node.connector.end_date = node.end_date
    _bind_meta0 = _bind_time.monotonic_ns()
    try:
        # Get dataset schema and build manifest (if supported by connector)
        # For Opteryx catalog connectors, this creates a Manifest with file-level stats
        #
        # A schema-only bind takes the first branch instead, when the connector has one:
        # the Manifest is the file list and per-column statistics for the WHOLE relation
        # and it is the larger of binding's two cloud reads. Nothing before the optimizer
        # reads it, so a caller that stops at the end of binding pays for it and throws
        # it away. `node.manifest` stays None and every later stage that needs one is
        # unreachable from here - see BindingContext.schema_only.
        if node.for_snapshots_only and not context.schema_only:
            # SHOW SNAPSHOTS / LINEAGE / SOURCES FOR: the commit history (or, for
            # SOURCES, the dataset's standing source list) is the result. Neither
            # the Manifest (binding's expensive half) nor the relation's own
            # column schema is read — this Scan contributes the history and
            # nothing else, so the schema it carries is the history's, which is
            # also what the Show node above it emits.
            #
            # Reading the dataset schema here would not just be wasted work, it
            # would be WRONG for a relation with nothing committed: resolving a
            # schema needs a snapshot to resolve it against, and a relation that
            # has never been written to has none. That is an empty history — the
            # accurate answer to this statement — not a failure to read one.
            #
            # A schema_only bind falls through to the branch below instead and
            # leaves `context.snapshots` empty; the Show visitor then refuses
            # rather than reporting an empty history, which would read as "this
            # relation has never been written to".
            #
            # `history_view` (set by the planner, see _plan_show_history) picks
            # which reading of the history the connector is asked for. The three
            # are different loads with different shapes, and the statement that
            # will consume the answer is the only thing that knows which one it
            # wants - so the choice is made once, there, and honoured here.
            from opteryx.models.lineage_history import lineage_output_schema
            from opteryx.models.snapshot_history import snapshots_output_schema
            from opteryx.models.source_list import sources_output_schema

            load_history, output_schema = {
                "snapshots": (lambda table: table.get_snapshots(), snapshots_output_schema),
                # The live history plus the tombstones, in the wider shape that
                # can say which is which - SHOW ALL SNAPSHOTS FOR, gated above.
                "snapshots_all": (
                    lambda table: table.get_all_snapshots(),
                    lambda relation: snapshots_output_schema(relation, include_expiry=True),
                ),
                "lineage": (lambda table: table.get_lineage(), lineage_output_schema),
                "sources": (lambda table: table.get_sources(), sources_output_schema),
            }[node.history_view or "snapshots"]

            node.manifest = None
            # None (no commit log on this connector) is NOT an empty history, and
            # the Show visitor tells the two apart. Storing the absence keeps
            # that distinction rather than flattening it to "no rows".
            context.snapshots[node.alias] = load_history(node.connector)
            node.schema = context.plan_context.columns.bind_relation(
                output_schema(node.alias), node.alias
            )
        elif context.schema_only:
            described = node.connector.get_dataset_schema()
            node.schema = context.plan_context.columns.bind_relation(described, node.alias)
            node.manifest = None
            _mark_invisible(node.schema, described, context, node.connector)
        else:
            # A reader with no manifest returns (schema, None) - see
            # BaseTable.get_dataset_metadata.
            described, node.manifest = node.connector.get_dataset_metadata()
            node.schema = context.plan_context.columns.bind_relation_lazily(described, node.alias)
            _mark_invisible(node.schema, described, context, node.connector)
            if node.manifest is not None:
                # The manifest was built over the source's DESCRIPTION; its
                # statistics are keyed by BOUND column identity and projection
                # pushdown prunes it together with the scan's schema, so it reads
                # the bound schema from here on - the same object the scan holds.
                # Each connector builds its Manifest per call, so nothing shared
                # is rebound.
                from opteryx.models.manifest import Manifest

                node.manifest = Manifest(node.manifest.native, node.schema)
            # Propagate dataset commit timestamp from the connector to the
            # logical node so it becomes available to physical nodes
            # (and ultimately shown as `committed_at` in telemetry).
            dc = node.connector.dataset_committed_at
            if dc is not None:
                node.dataset_committed_at = dc
        # Physical row address, for a Scan the planner asked to emit one (MERGE).
        # These columns are not in the relation's schema and are not read from
        # the data file - the scan synthesizes them (see constants/row_identity).
        # Appended before origin stamping below so they carry the alias like any
        # other column and resolve through the ordinary identifier path.
        if node.emit_row_identity:
            from opteryx.constants.row_identity import ROW_IDENTITY_FILE
            from opteryx.constants.row_identity import ROW_IDENTITY_ORDINAL

            # `manifest is None` means "no file list" only when one was READ. A
            # schema-only bind deliberately does not read one (see the branch
            # above), so the same None there says nothing about the connector -
            # reading it as "not catalog-backed" refused every UPDATE, DELETE and
            # MERGE the checker was shown, including on relations that address
            # rows perfectly well when the statement is actually run.
            if node.manifest is None and not context.schema_only:
                # No manifest means no file list, and without one an ordinal
                # addresses nothing. Refusing here beats emitting a column of
                # coordinates that point at no file.
                if node.row_identity_statement is None:
                    from opteryx.exceptions import InvalidInternalStateError

                    raise InvalidInternalStateError(
                        f"Scan of {node.relation} was asked for row identity without "
                        "recording which statement asked for it"
                    )
                statement = md_syntax(node.row_identity_statement)
                raise UnsupportedSyntaxError(
                    compose(
                        f"{md_table(node.relation)} cannot provide row identity - its "
                        "connector reports no manifest, so a row has no addressable "
                        "file and ordinal",
                        f"{statement} requires a catalog-backed target",
                    )
                )
            extended = node.schema.with_columns(node.schema.columns + (
                context.plan_context.columns.relation_column(
                    node.alias,
                    ROW_IDENTITY_FILE,
                    column_type=ColumnType(physical=DrakenType.INT64),
                    nullable=False,
                    origin=[node.alias],
                ),
                context.plan_context.columns.relation_column(
                    node.alias,
                    ROW_IDENTITY_ORDINAL,
                    column_type=ColumnType(physical=DrakenType.INT64),
                    nullable=False,
                    origin=[node.alias],
                ),
            ))
            if node.emit_row_lineage:
                # Stored columns, though not the relation's: read from a file that holds
                # them and NULL from one that does not.
                from opteryx.constants.row_identity import ROW_LINEAGE_COLUMNS

                extended = extended.with_columns(extended.columns + tuple(
                    context.plan_context.columns.relation_column(
                        node.alias,
                        name,
                        column_type=ColumnType(physical=DrakenType.INT64),
                        nullable=True,
                        origin=[node.alias],
                    )
                    for name in ROW_LINEAGE_COLUMNS
                ))
            # The manifest reads the scan's schema: both move to the extended one.
            if node.manifest is not None:
                from opteryx.models.manifest import Manifest

                node.manifest = Manifest(node.manifest.native, extended)
                # `$file` indexes THIS list, recorded now - before manifest pruning
                # drops files from the scan - and the write sink maps the index back
                # through the same tuple (visit_merge). A second manifest read, or the
                # scan's pruned list, numbers the files differently and addresses the
                # wrong file.
                node.row_identity_files = tuple(node.manifest.get_file_paths())
            node.schema = extended

        # `$row_id` (constants/row_identity): offered, invisible to `*`, on a session
        # opened with row_id=True. Projection pushdown drops it when nothing reads it.
        if context.execution_context.row_id and node.manifest is not None:
            from opteryx.constants.row_identity import ROW_ID

            row_id_column = context.plan_context.columns.relation_column(
                node.alias,
                ROW_ID,
                column_type=ColumnType(physical=DrakenType.INT64),
                nullable=False,
                origin=[node.alias],
            )
            node.schema = node.schema.with_columns(node.schema.columns + (row_id_column,))
            from opteryx.models.manifest import Manifest

            node.manifest = Manifest(node.manifest.native, node.schema)
            context.invisible_identities.add(row_id_column.identity)
            if node.row_identity_files is None:
                node.row_identity_files = tuple(node.manifest.get_file_paths())
            counts = node.manifest.record_counts()
            if any(count is None for count in counts):
                node.row_id_bases = None
            else:
                bases, at = [], 0
                for count in counts:
                    bases.append(at)
                    at += count
                node.row_id_bases = tuple(bases)

        context.schemas[node.alias] = node.schema

        if context.schema_only:
            # What the relation HAS, recorded before anything narrows it.
            #
            # `node.schema` is the same object as `context.schemas[alias]`, and
            # binding an aggregate or a projection replaces its `columns` with just
            # the ones that survive (visit_aggregate_and_group, visit_project). So by
            # the time binding returns, a Scan's schema describes what the statement
            # USED, not what the relation offers - `SELECT COUNT(*) FROM t GROUP BY a`
            # leaves a one-column `t` behind.
            #
            # For the reader being offered completions that is the wrong set, and
            # wrong in the direction that hides the columns they have not typed yet.
            # The schema is re-bound rather than mutated, so holding this one keeps
            # the full width.
            node.unpruned_columns = list(node.schema.columns)

        context.manifests[node.alias] = node.manifest
        context.relations[node.alias] = node.connector.__mode__
    except DatabaseError as err:
        raise err
    except Exception as e:
        from opteryx.exceptions import DatasetMetadataReadError

        raise DatasetMetadataReadError(f"Cannot read information for dataset '{node.relation}': {e}") from e
    finally:
        if context.telemetry is not None:
            context.telemetry.time_binding_metadata += (
                _bind_time.monotonic_ns() - _bind_meta0
            )

    # A bound Scan reads its whole schema until something proves otherwise. Narrowing
    # that set is ProjectionPushdownStrategy's job and it overwrites this wholesale;
    # supplying the full width HERE is what makes that strategy an optimization rather
    # than a load-bearing planning stage. Without it, `Scan.columns` stayed None all the
    # way to the physical planner whenever pushdown didn't run (its kill-switch set, per
    # opteryx/config.py) and every query died — the pass that PRUNES columns was also
    # the only pass that RESOLVED them.
    #
    # Every other node type the pushdown pass writes `.columns` onto (Subquery, Union,
    # Join, the READ_* FunctionDatasets) already arrives here carrying a column list, so
    # Scan was the only hole.
    # A lazily bound scan learns its columns as the query references them; its
    # column list is written when binding finishes (binder.finish_lazy_scans).
    if node.schema is not None and node.schema.is_lazy:
        return node, context
    node.columns = [
        LogicalColumn(
            node_type=NodeType.IDENTIFIER,
            source_column=column.name,
            source=(column.origin[0] if column.origin else None),
            schema_column=column,
            arena=context.plan_context.expressions,
        )
        for column in node.schema.columns
    ]

    return node, context
