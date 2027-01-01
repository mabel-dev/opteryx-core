"""
Function catalog: centralized registry of function definitions, overloads,
kernels, and metadata."""

from dataclasses import dataclass
from itertools import permutations
from typing import Any, Callable, Dict, Literal, Optional, Tuple

from opteryx.compiled.structures.expressions import Expression
from opteryx.compiled.structures.expressions import expressions_with
from opteryx.exceptions import compose, did_you_mean, md_code, md_syntax
from opteryx.types.logical_type import ColumnType, LogicalCategory, _NUMERIC_TYPES, _TEMPORAL_TYPES


#: Parameter families for an array of one string type, and that type.
_STRING_ARRAY_FAMILIES = {
    "array<varchar>": LogicalCategory.VARCHAR,
    "array<nvarchar>": LogicalCategory.NVARCHAR,
    "array<varbinary>": LogicalCategory.VARBINARY,
}


def _element_category(node) -> Optional[LogicalCategory]:
    """The category of an ARRAY node's elements, None when the schema does not say."""
    schema_column = node.schema_column
    column_type = schema_column.column_type if schema_column is not None else None
    element = column_type.element if column_type is not None else None
    return element.category if element is not None else None


def resolve_node_type(node) -> Tuple[Optional[LogicalCategory], Optional[LogicalCategory]]:
    """Return the logical category carried by a node (and no element category)."""
    schema_column = node.schema_column
    if schema_column is not None and schema_column.category is not None:
        return schema_column.category, None
    _raw_type = node.type if type(node) in expressions_with("type") else None
    return (_raw_type.category if isinstance(_raw_type, ColumnType) else _raw_type), None


#: Largest arity the transposed-argument check will permute. The search is
#: factorial, so it is bounded rather than trusted to stay small; 5 is 120
#: orderings on an error path that has already failed to resolve, and every
#: function whose argument order is unusual enough to be transposed has far
#: fewer arguments than that.
_MAX_TRANSPOSITION_ARGC = 5


@dataclass(frozen=True)
class ParameterSpec:
    """Specification for a single function parameter.

    VALUE CONSTRAINTS (`minimum`, `maximum`, `value_format`, `element_of`,
    `excludes`) are DECLARATIVE ONLY. Nothing in overload resolution, binding or
    execution reads them: they exist so that
    `reference/function_signatures.json` states restrictions the `type_family`
    cannot express, instead of leaving them in prose or in nothing at all.

    They were added because a type-directed generator reading only the catalog
    produced calls that satisfied every declared type and then died inside a
    kernel with a raw Python exception — `TO_CHAR(-303083)`, `TIME_BUCKET(-125533.0, ...)`,
    `JSONB_OBJECT_KEYS('delta')`. Each of those is a real, deliberate engine
    rule; none of them was recorded. A rule that the catalog does not carry is
    a rule every consumer has to rediscover.

    Keeping them declarative is the point: the kernel is still the enforcer, so
    a constraint stated here can be stale but can never make the engine wrong.

    `domain` is the exception: it is ENFORCED, when the expression is lowered to
    bytecode (compiled_expression.pyx, beside `constant_only`) — which constant
    folding also does before it calls a kernel — so a value outside the set is
    refused at plan time with InvalidFunctionParameterError. A `domain` must
    therefore be exactly the set the lowering accepts, and requires
    `constant_only`.
    """

    name: str
    type_family: str  # exact, numeric, temporal, array<any>, any, etc.
    optional: bool = False
    variadic: bool = False
    constant_only: bool = False
    null_handling: Literal["strict", "passthrough", "unknown"] = "strict"
    documentation: str = ""
    #: The complete set of legal values, for a parameter whose domain is an
    #: enumeration rather than a type — a date part, a format mode. Compared
    #: case-insensitively, which is how the engine reads them; spelled lower
    #: case here. ENFORCED (see above).
    domain: Tuple[str, ...] = ()
    #: Inclusive bounds on the VALUE (not the width of its type). `minimum=1` on
    #: TIME_BUCKET's magnitude, the year 1..9999 epoch window on FROM_UNIXTIME.
    minimum: Optional[float] = None
    maximum: Optional[float] = None
    #: The value must be well formed in this format, which no type expresses:
    #: "json", "base64", "base85", "hex", "regex".
    value_format: Optional[str] = None
    #: This parameter's type must be the ELEMENT type of the named sibling
    #: parameter. The engine exposes no schema that records an array's element
    #: type, so without this the relationship is invisible.
    #: NOTE: currently declared by NO registered function — its only three users
    #: (ARRAY_CONTAINS/_ANY/_ALL) were removed in favour of the `= ANY` / `@>` /
    #: `@>>` operators, which are comparisons and carry no ParameterSpec.
    element_of: Optional[str] = None
    #: Canonical types.json spellings that `type_family` nominally covers but
    #: the implementation rejects. `excludes=("DECIMAL",)` on the null-conditional
    #: family is the difference between "any type" and what draken can blend.
    excludes: Tuple[str, ...] = ()


@dataclass(frozen=True)
class ResolvedArg:
    """Result of resolving one argument node during binding."""

    node: Expression
    inferred_type: Any  # ColumnType or None
    coercion_cost: float = 0.0


@dataclass(frozen=True)
class FunctionResolutionContext:
    """Runtime environment for type resolution and overload matching."""

    schema: Dict[str, Any]  # available column types
    bound_args: Dict[int, ResolvedArg]  # previously bound arguments


@dataclass(frozen=True)
class ReturnSpec:
    """Specification for a function's return type."""

    mode: Literal["fixed", "same_as_arg", "resolver"]
    fixed_type: Optional[Any] = None  # ColumnType
    arg_index: Optional[int] = None
    # resolver receives the bound arg nodes and returns ColumnType.
    # May return (ColumnType, ColumnType) tuple for typed arrays: (array_type, element_type).
    resolver: Optional[Callable[[list], Any]] = None


_UNSET = object()


@dataclass(frozen=True)
class KernelSpec:
    """Specification for a function kernel implementation."""

    # NOTE: no null_policy. It was declared here (compress/passthru/bypass/...),
    # validated, normalized, and exported into reference/function_signatures.json —
    # and read by NOTHING. It described no behaviour: every kernel's real null
    # semantics live in the kernel itself, so a declaration that disagreed with its
    # kernel (as the since-removed ARRAY_CONTAINS_ANY/ALL functions' "passthru"
    # did — the kernel answers FALSE for a null row, not null) was silently
    # misleading rather than wrong-in-a-way-anything-would-catch. Removed
    # 2026-07-16 (architect).
    id: str  # kernel identifier, e.g., "integer_integer" or "polymorphic"
    engine: Literal["draken"] | object = _UNSET
    cost_us_per_million: float = 0.0  # measured cost per million rows

    def __post_init__(self):
        if self.engine is _UNSET:
            raise ValueError("KernelSpec.engine is required and must be one of ('draken').")


@dataclass(frozen=True)
class LifecycleSpec:
    """Lifecycle management for a function (deprecation, removal, etc.)."""

    status: Literal["active", "deprecated", "experimental", "removed"]
    introduced: Optional[str] = None  # e.g., "v0.1"
    deprecated_in: Optional[str] = None
    remove_after: Optional[str] = None
    replacement: Optional[str] = None  # recommended replacement function name


@dataclass(frozen=True)
class FunctionOverload:
    """A single overload (callable form) of a function."""

    id: str
    parameters: Tuple[ParameterSpec, ...]
    return_spec: ReturnSpec
    kernel: KernelSpec
    #: True when the `any`-typed parameters must all resolve to ONE shared type,
    #: which a per-parameter type family cannot say. COALESCE/IFNULL/IFNOTNULL/
    #: NULLIF/IIF each type their branches `any` and then reject a mix — see
    #: `_check_blend_compatible` in the registrar package. Parameters with a
    #: concrete family (IIF's BOOLEAN condition) are not part of the shared set.
    #: Declarative only; that function is still the enforcer.
    homogeneous: bool = False


@dataclass(frozen=True)
class FunctionDefinition:
    """Definition of a single logical function with all overloads and metadata."""

    name: str
    aliases: Tuple[str, ...]  # e.g., ("UPPER", "UPPERCASE")
    category: str  # "string", "numeric", "temporal", "aggregate", etc.
    volatility: Literal["immutable", "stable", "volatile"]
    deterministic: bool  # if false, cannot be constant-folded
    lifecycle: LifecycleSpec
    documentation: str  # long-form description, examples, notes
    summary: str  # one-line summary for signature help
    overloads: Tuple[FunctionOverload, ...]
    pushdown_safe: bool = False  # safe for remote connector pushdown
    foldable: bool = False  # enables constant folding (requires immutable + deterministic)


@dataclass(frozen=True)
class ResolvedFunction:
    """Output of overload resolution; used by binder and executor."""

    function_definition: FunctionDefinition
    selected_overload: FunctionOverload
    resolved_args: Dict[int, ResolvedArg]  # per-argument resolution with inferred types
    inferred_return_type: Any  # ColumnType or None
    inferred_element_type: Optional[Any] = None  # ColumnType; set for ARRAY<X> return types


class FunctionCatalog:
    """Centralized registry of function definitions and resolution logic."""

    def __init__(self) -> None:
        """Initialize catalog and load builtin functions."""
        self._functions: Dict[str, FunctionDefinition] = {}
        self._aliases: Dict[str, str] = {}  # alias -> canonical name
        # Bumped by every register(): readers holding a derived snapshot of the
        # catalog (the planner's native function cost table) rebuild on change.
        self.version: int = 0

        # Load builtin functions
        self._load_builtin_functions()

    def _load_builtin_functions(self) -> None:
        """Load all builtin function definitions into the catalog."""
        from opteryx.expression.functions.registrar import get_builtin_functions

        for func_def in get_builtin_functions():
            self.register(func_def)

    def register(self, func_def: FunctionDefinition) -> None:
        """Register a function definition and its aliases.

        Args:
            func_def: FunctionDefinition to register.

        Raises:
            ValueError: If function already registered or alias conflicts.
        """
        if func_def.name in self._functions:
            raise ValueError(f"Function '{func_def.name}' already registered.")

        self._functions[func_def.name] = func_def
        self.version += 1

        # Register aliases
        for alias in func_def.aliases:
            if alias in self._aliases or alias in self._functions:
                raise ValueError(f"Alias '{alias}' conflicts with existing function or alias.")
            self._aliases[alias] = func_def.name

    def resolve(
        self,
        name: str,
        arg_nodes: list[Expression],
        context: Optional[FunctionResolutionContext] = None,
    ) -> Optional[ResolvedFunction]:
        """Resolve a function call to a specific overload with inferred return type.

        Resolution algorithm:
        1. Resolve alias to canonical name.
        2. Filter overloads by arity (accounting for optional/variadic params).
        3. Score remaining overloads by type family compatibility.
        4. Select overload with lowest total score; error if ambiguous.
        5. Infer return type from ReturnSpec.
        6. Return ResolvedFunction.

        Args:
            name: Function name (can be alias; will be resolved to canonical).
            arg_nodes: List of argument AST nodes.
            context: Binding context with schema and other metadata.

        Returns:
            ResolvedFunction with selected overload and inferred return type, or None if not found.

        Raises:
            TypeError: If function is found but no overload matches the call arity.
            TypeError: If multiple overloads tie and cannot be auto-ranked.
        """
        # 1. Resolve alias to canonical name
        canonical = self._aliases.get(name, name)
        func_def = self._functions.get(canonical)
        if func_def is None:
            return None

        argc = len(arg_nodes)

        # 2. Filter overloads by arity
        candidates: list[FunctionOverload] = []
        for overload in func_def.overloads:
            params = overload.parameters
            if not params:
                if argc == 0:
                    candidates.append(overload)
                continue

            required = sum(1 for p in params if not p.optional and not p.variadic)
            has_variadic = any(p.variadic for p in params)
            max_params = float("inf") if has_variadic else len(params)

            if required <= argc <= max_params:
                candidates.append(overload)

        if not candidates:
            raise TypeError(
                f"Function '{canonical}' does not accept {argc} argument(s). "
                f"Available overload(s): {[o.id for o in func_def.overloads]}"
            )

        # 3+4. Score by type family and select best match.
        # Scoring: exact type match = 0, family match = 1, "any" param = 2, no match = inf.
        # For Phase 1 nodes without type info, all args score as "any" (score 2 per param).
        # TODO Phase 2+: use resolved arg types from context for precise scoring.
        _INF = float("inf")

        def _is_numeric_type(type_: Optional[LogicalCategory]) -> bool:
            return isinstance(type_, LogicalCategory) and type_ in _NUMERIC_TYPES

        def _score_parameter(node, type_family: str) -> float:
            if type_family == "any":
                return 2.0

            node_type, _ = resolve_node_type(node)

            # An UNRESOLVED type (None) is not a type judgement — it is an
            # identifier the binder has not typed yet. It must stay compatible
            # with everything or nothing would bind.
            if node_type is None:
                return 0.0

            # An untyped NULL literal is a type judgement, and the answer is
            # "no type". It used to score 0.0 here on the belief that these
            # "yield NULL at runtime" — they do not. The kernels are strict:
            # scoring 0.0 selected an overload and handed the untyped NULL to a
            # native kernel, which rejected it with its own internal message
            # (`draken_octet_length: string input required` and 30+ others).
            # Scoring _INF instead routes it to the mismatch path below, which
            # names the argument and the cast that fixes it, at plan time.
            #
            # `any`-family parameters returned above and are unaffected, so
            # COALESCE/IFNULL and friends still take a bare NULL.
            if node_type == LogicalCategory.NULL:
                # ...except for the three single-string-type families, where an
                # untyped NULL is legal and must be TRANSPARENT to selection. The
                # `||` these desugar into has a dedicated NULL-operand rule
                # (operator_map.determine_type, binop_string_concat_null): `x ||
                # NULL` is NULL of x's type. Scoring _INF here would have made
                # `CONCAT(name, NULL)` unresolvable while `name || NULL` kept
                # working — the two spellings disagreeing about NULL, which is
                # exactly what one-overload-per-string-type was meant to end.
                # Scoring 0.0 lets the NON-NULL operands pick the overload. When
                # every operand is NULL all three tie and resolution reports an
                # ambiguity naming the casts, which is the honest answer: an
                # all-NULL concat has no string type to return.
                if type_family in ("varchar", "nvarchar", "varbinary"):
                    return 0.0
                return _INF

            if type_family == "array":
                return 0.0 if node_type == LogicalCategory.ARRAY else _INF
            # An array of ONE string type (CONCAT_WS(separator, array)). An element
            # type the schema does not give is taken as VARCHAR first; the kernel
            # checks the elements it is handed.
            if type_family in _STRING_ARRAY_FAMILIES:
                if node_type != LogicalCategory.ARRAY:
                    return _INF
                element = _element_category(node)
                if element is None or element == LogicalCategory.NULL:
                    return 0.0 if type_family == "array<varchar>" else 0.5
                return 0.0 if element == _STRING_ARRAY_FAMILIES[type_family] else _INF
            if type_family == "numeric":
                return 0.0 if _is_numeric_type(node_type) else _INF
            if type_family == "integer":
                if node_type == LogicalCategory.INTEGER:
                    return 0.0
                return 1.0 if _is_numeric_type(node_type) else _INF
            if type_family == "boolean":
                return 0.0 if node_type == LogicalCategory.BOOLEAN else _INF
            if type_family == "string":
                if node_type == LogicalCategory.VARCHAR or node_type == LogicalCategory.NVARCHAR:
                    return 0.0
                return 1.0 if node_type == LogicalCategory.VARBINARY else _INF
            # The three string types as SEPARATE families. `string` above is the
            # permissive family — it takes any of them, which is right for a
            # function that treats bytes as bytes (LENGTH, REVERSE). These are for
            # a function whose operands must all be ONE string type and whose
            # return type follows that type, which `string` cannot express because
            # it collapses the three. CONCAT/CONCAT_WS are declared with one
            # overload per family for exactly that reason; see
            # RATIFIED/string-concatenation-requires-homogeneous-string-types.
            # Exact-match only: a near-miss must score _INF so the overload is
            # REJECTED rather than ranked, otherwise mixed operands would resolve
            # to whichever overload happened to score lowest.
            if type_family == "varchar":
                return 0.0 if node_type == LogicalCategory.VARCHAR else _INF
            if type_family == "nvarchar":
                return 0.0 if node_type == LogicalCategory.NVARCHAR else _INF
            if type_family == "varbinary":
                return 0.0 if node_type == LogicalCategory.VARBINARY else _INF
            if type_family == "temporal":
                return 0.0 if isinstance(node_type, LogicalCategory) and node_type in _TEMPORAL_TYPES else _INF
            # DATE or TIMESTAMP — the operand set of every calendar kernel
            # (DATEDIFF, EXTRACT, FORMAT_TIMESTAMP, TIME_BUCKET, UNIXTIME...).
            # `temporal` also admits TIME and INTERVAL, which those kernels do
            # not take: declared as `temporal`, `UNIXTIME(time_col)` bound
            # cleanly and then died in the kernel with a raw TypeError.
            if type_family == "datetime":
                return 0.0 if node_type == LogicalCategory.DATE or node_type == LogicalCategory.TIMESTAMP else _INF
            if type_family == "date":
                return 0.0 if node_type == LogicalCategory.DATE else _INF
            if type_family == "timestamp":
                return 0.0 if node_type == LogicalCategory.TIMESTAMP else _INF
            if type_family == "interval":
                return 0.0 if node_type == LogicalCategory.INTERVAL else _INF
            if type_family == "time":
                return 0.0 if node_type == LogicalCategory.TIME else _INF
            # A stored embedding (an embedding index column). VECTOR is not a type SQL can
            # spell, so this is reached by the binder's rewrite of a text column to its
            # index, or by naming the index column.
            if type_family == "vector":
                return 0.0 if node_type == LogicalCategory.VECTOR else _INF

            return 1.0

        def _score_overload(overload: FunctionOverload, nodes=None) -> float:
            # `nodes` defaults to the call's arguments in the order they were
            # written; the transposition check below scores permutations of them
            # through this same function so the two paths cannot disagree about
            # what "matches" means.
            if nodes is None:
                nodes = arg_nodes
            params = overload.parameters
            if not params:
                return 0.0
            total = 0.0
            param_iter = iter(params)
            current_param = next(param_iter, None)
            for node in nodes:
                if current_param is None:
                    return _INF  # too many args for non-variadic
                param_score = _score_parameter(node, current_param.type_family)
                if param_score == _INF:
                    return _INF
                total += param_score
                if not current_param.variadic:
                    current_param = next(param_iter, None)
            return total

        scored = sorted(candidates, key=_score_overload)
        best_score = _score_overload(scored[0])

        if best_score == _INF:
            # Every candidate was rejected on type family — build per-argument details.
            _FAMILY_TO_CAST = {
                "string": "VARCHAR",
                "varchar": "VARCHAR",
                "nvarchar": "NVARCHAR",
                "varbinary": "VARBINARY",
                "numeric": "FLOAT64",
                "integer": "INTEGER",
                "boolean": "BOOLEAN",
                "temporal": "TIMESTAMP",
                "datetime": "TIMESTAMP",
                "date": "DATE",
                "timestamp": "TIMESTAMP",
                "interval": "INTERVAL",
                "time": "TIME",
                "array": "ARRAY<VARCHAR>",
            }
            # Families whose name is not a type a reader could write.
            _FAMILY_DISPLAY = {"datetime": "DATE or TIMESTAMP"}
            # Source types with NO cast into the family. Suggesting one sends the
            # reader to a second error: TIME and INTERVAL have no conversion to a
            # calendar instant, so `time_col::TIMESTAMP` is refused too.
            _NO_CAST_INTO = {
                "datetime": (LogicalCategory.TIME, LogicalCategory.INTERVAL),
            }

            def _family_name(family: str) -> str:
                return _FAMILY_DISPLAY.get(family, family.upper())

            selected_for_error = scored[0]

            def _render_arg(node, index: int) -> str:
                """How the argument was written, for naming it back to the reader.

                Literals carry their rendered spelling on `schema_column.name`
                (`'hour'`, `TIMESTAMP '2020-01-01T00:00:00.000000'`), so one
                accessor covers both columns and constants.
                """
                name = node.schema_column.name if node.schema_column is not None else None
                if name:
                    return name
                return node.value if type(node) in expressions_with("value") else f"arg{index + 1}"

            def _type_name(node) -> str:
                node_type, _ = resolve_node_type(node)
                if node_type is None:
                    return "UNKNOWN"
                return str(node_type.value).upper()

            mismatches = []
            param_iter = iter(selected_for_error.parameters)
            current_param = next(param_iter, None)
            for i, node in enumerate(arg_nodes):
                if current_param is None:
                    break
                if _score_parameter(node, current_param.type_family) == _INF:
                    node_type, _ = resolve_node_type(node)
                    cast_type = _FAMILY_TO_CAST.get(current_param.type_family)

                    # An array where the overload takes strings, on a function that
                    # also takes a whole array: casting the array is not the remedy.
                    if node_type == LogicalCategory.ARRAY and any(
                        p.type_family in _STRING_ARRAY_FAMILIES
                        for o in func_def.overloads
                        for p in o.parameters
                    ):
                        element = _element_category(node)
                        held = "" if element is None else f"<{element.value}>"
                        if argc > 2:
                            remedy = (
                                "an array is joined on its own, as "
                                f"`{canonical}(separator, array)`, not with other values."
                            )
                        else:
                            remedy = (
                                f"`{canonical}(separator, array)` needs elements that are "
                                "strings of the separator's type - cast the values as they are "
                                "collected, for example `ARRAY_AGG(CAST(value AS VARCHAR))`."
                            )
                        mismatches.append(
                            f"arg{i + 1} ('{_render_arg(node, i)}'): got ARRAY{held}; {remedy}"
                        )
                        if not current_param.variadic:
                            current_param = next(param_iter, None)
                        continue

                    # A bare NULL has no name and no value to quote - rendering
                    # it through the column-name path gives "use `None::VARCHAR`".
                    # It also needs a different fix from a mistyped column: the
                    # literal must be given a type, not the expression rewritten.
                    if node_type == LogicalCategory.NULL:
                        cast_hint = (
                            f" - an untyped NULL has no type to match; write "
                            f"`CAST(NULL AS {cast_type})`."
                            if cast_type
                            else " - an untyped NULL has no type to match; CAST it to the type you mean."
                        )
                        mismatches.append(
                            f"arg{i + 1} (NULL): expected "
                            f"{_family_name(current_param.type_family)}{cast_hint}"
                        )
                    else:
                        col_name = _render_arg(node, i)
                        if node_type in _NO_CAST_INTO.get(current_param.type_family, ()):
                            cast_hint = f" - {node_type.value} cannot be cast to {_family_name(current_param.type_family)}."
                        elif cast_type:
                            cast_hint = f" - use `{col_name}::{cast_type}`."
                        else:
                            cast_hint = "."
                        mismatches.append(
                            f"arg{i + 1} ('{col_name}'): expected {_family_name(current_param.type_family)}, got {node_type.value}{cast_hint}"
                        )
                if not current_param.variadic:
                    current_param = next(param_iter, None)

            # A call whose arguments are ALL (or mostly) mistyped is usually one
            # transposition, not N independent type errors. Every per-argument
            # cast built above is well-formed on its own and the SET of them is
            # nonsense - `TIME_BUCKET(flow_start, 1, 'hour')` is told to write
            # `'hour'::TIMESTAMP`, which cannot be part of any working query, and
            # a reader who does not already know the signature is led away from
            # the fix. Where some permutation of the SUPPLIED arguments satisfies
            # a signature, that permutation IS the remedy, so the casts are
            # SUPPRESSED rather than appended: in this case they are misleading,
            # not merely redundant.
            #
            # This runs only on the error path, only when several arguments have
            # already failed, and only for small arities - the factorial is over
            # at most `_MAX_TRANSPOSITION_ARGC` arguments.
            reordered = self._detect_transposition(
                arg_nodes, candidates, len(mismatches), _score_overload, _INF
            )
            if reordered is not None:
                overload, permutation = reordered
                signature = f"{canonical}({', '.join(p.name for p in overload.parameters)})"
                expected = ", ".join(_family_name(p.type_family) for p in overload.parameters)
                supplied = ", ".join(_type_name(node) for node in arg_nodes)
                call = (
                    f"{canonical}("
                    + ", ".join(str(_render_arg(arg_nodes[i], i)) for i in permutation)
                    + ")"
                )
                raise TypeError(
                    compose(
                        f"{md_syntax(canonical)} arguments appear to be in the wrong order",
                        f"{md_code(signature)} expects ({expected}) but was supplied ({supplied})",
                        did_you_mean(call),
                    )
                )

            raise TypeError(f"{canonical} " + "; ".join(mismatches))

        tied = [o for o in scored if abs(_score_overload(o) - best_score) < 1e-9]

        if len(tied) > 1:
            options = "\n  ".join(
                f"- ({', '.join(p.type_family for p in o.parameters)}) "
                f"-> {o.return_spec.fixed_type}"
                for o in tied
            )
            raise TypeError(
                f"Ambiguous function call: {canonical}({', '.join(str(n.type if type(n) in expressions_with('type') else '?') for n in arg_nodes)}) matches:\n  {options}\n"
                "Please use explicit CAST to disambiguate."
            )

        selected = scored[0]

        # 5. Infer return type from ReturnSpec.
        # For each arg node, prefer schema_column.type (set by binder after recursive bind)
        # over node.type (set at parse time; may be None for identifiers until bound).
        def _node_type(node):
            # Returns ColumnType (Phase 5: lifted from LogicalCategory).
            sc = node.schema_column
            if sc is not None:
                return sc.column_type  # ColumnType or None
            # Only a literal carries a parse-time type; anything else is unbound.
            return node.type if type(node) in expressions_with("type") else None

        return_spec = selected.return_spec
        resolved_args = {
            i: ResolvedArg(node=node, inferred_type=_node_type(node))
            for i, node in enumerate(arg_nodes)
        }

        inferred_element_type: Optional[Any] = None  # ColumnType
        if return_spec.mode == "fixed":
            inferred_type = return_spec.fixed_type
        elif return_spec.mode == "same_as_arg":
            idx = return_spec.arg_index or 0
            inferred_type = resolved_args[idx].inferred_type if idx in resolved_args else None
        elif return_spec.mode == "resolver" and return_spec.resolver is not None:
            raw = return_spec.resolver(arg_nodes)
            if isinstance(raw, tuple):
                inferred_type, inferred_element_type = raw
            else:
                inferred_type = raw
        else:
            inferred_type = None

        # 6. Return ResolvedFunction
        return ResolvedFunction(
            function_definition=func_def,
            selected_overload=selected,
            resolved_args=resolved_args,
            inferred_element_type=inferred_element_type,
            inferred_return_type=inferred_type,
        )

    def _detect_transposition(
        self, arg_nodes, candidates, mismatch_count: int, score_overload, inf: float
    ):
        """Find a reordering of the SUPPLIED arguments that satisfies a signature.

        Returns `(overload, permutation)` for the first ordering that resolves, or
        None. `permutation[i]` is the index of the supplied argument that belongs
        in position `i`.

        Only called once a call has already failed to resolve, and only when the
        MAJORITY of arguments were rejected: a single bad argument is a genuine
        type error whose cast suggestion is the right remedy, and offering a
        reorder for it would be the same misdirection in the other direction.
        Scoring goes through the caller's `score_overload` so that "this ordering
        would have worked" means exactly what resolution means by it.
        """
        argc = len(arg_nodes)
        if mismatch_count < 2 or 2 * mismatch_count <= argc:
            return None
        if argc > _MAX_TRANSPOSITION_ARGC:
            return None

        identity = tuple(range(argc))
        for overload in candidates:
            params = overload.parameters
            # A variadic parameter absorbs any number of arguments, so "a
            # different order" is not a statement about it; an arity that does
            # not match exactly is a different error than a transposition.
            if len(params) != argc or any(p.variadic for p in params):
                continue
            for permutation in permutations(identity):
                if permutation == identity:
                    continue
                if score_overload(overload, [arg_nodes[i] for i in permutation]) < inf:
                    return overload, permutation
        return None

    def get_definition(self, name: str) -> Optional[FunctionDefinition]:
        """Get function definition by name (or alias).

        Args:
            name: Function name or alias.

        Returns:
            FunctionDefinition or None if not found.
        """
        canonical = self._aliases.get(name, name)
        return self._functions.get(canonical)

    def get_cost(self, func_name: str, kernel_id: Optional[str] = None) -> Optional[float]:
        """Get cost estimate for a function kernel.

        Args:
            func_name: Function name.
            kernel_id: Specific kernel ID. If None, use default.

        Returns:
            Cost in microseconds per million rows, or None if not found.
        """
        func_def = self.get_definition(func_name)
        if not func_def:
            return None

        if kernel_id is None:
            # Use first overload's kernel cost as default
            if func_def.overloads:
                return func_def.overloads[0].kernel.cost_us_per_million
            return None

        # Find overload with matching kernel ID
        for overload in func_def.overloads:
            if overload.kernel.id == kernel_id:
                return overload.kernel.cost_us_per_million

        return None

    def list_functions(
        self,
        include_deprecated: bool = False,
        category: Optional[str] = None,
    ) -> list[FunctionDefinition]:
        """List all registered functions.

        Args:
            include_deprecated: If False, exclude functions with status="deprecated".
            category: If specified, only return functions matching this category.

        Returns:
            List of FunctionDefinition objects.
        """
        result = []
        for func_def in self._functions.values():
            if not include_deprecated and func_def.lifecycle.status == "deprecated":
                continue
            if category is not None and func_def.category != category:
                continue
            result.append(func_def)
        return result


# Global catalog singleton
_CATALOG: Optional[FunctionCatalog] = None


def get_catalog() -> FunctionCatalog:
    """Get or create the global function catalog."""
    global _CATALOG
    if _CATALOG is None:
        _CATALOG = FunctionCatalog()
    return _CATALOG


def is_function(name: str) -> bool:
    """Check if the given name is a valid function name."""
    upper_name = name.upper()
    if upper_name.startswith("_"):
        return False
    return get_catalog().get_definition(upper_name) is not None


def functions() -> list[str]:
    """Return a list of all available function names."""
    return [f.name for f in get_catalog().list_functions() if not f.name.startswith("_")]
