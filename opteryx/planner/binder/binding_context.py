# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

from dataclasses import dataclass
from dataclasses import field
from typing import Any
from typing import Dict
from typing import FrozenSet
from typing import List
from typing import Set
from typing import Tuple

from opteryx.compiled.structures.plan_steps import steps_with
from opteryx.managers.virtual_datasets import derived
from opteryx.models import ExecutionContext
from opteryx.models import QueryTelemetry
from opteryx.models.manifest import Manifest

# The step kinds that hold a schema / a manifest, resolved on first use (the step
# types resolve lazily: the logical planner imports the plan steps).
_MANIFEST_STEPS = None


@dataclass
class BindingContext:
    """
    Holds the context needed for the binding phase of the query engine.

    Attributes:
        schemas: Dict[str, Any]
            Data schemas available during the binding phase.
        manifests: Dict[str, Any]
            Bound Manifest objects, keyed by relation alias — populated by
            visit_scan alongside `schemas` and consumed by visit_show_manifest
            (SHOW MANIFEST FOR). Not deep-copied like `schemas`: a Manifest
            holds native draken vector handles that read-only consumers share
            rather than clone.
        snapshots: Dict[str, Any]
            Bound commit histories, keyed by relation alias — populated by
            visit_scan ONLY for a Scan the planner marked `for_snapshots_only`
            (SHOW SNAPSHOTS / LINEAGE / SOURCES FOR) and consumed by the
            matching visit_show_* visitor. Which READING of the history is held
            - the snapshots, the receipts, or the standing source list - is the
            Scan's `history_view`; one statement has one Scan, so the alias
            never holds two. Unlike `manifests`, an ordinary Scan leaves
            nothing here: a relation's history is a second catalog round trip
            that no other statement reads, so it is fetched where it is the
            answer and nowhere else.
        query_id: str
            Query ID.
        connection: ExecutionContext
            Query execution context.
        relations: Set
            Relations involved in the current query.
        schema_only: bool
            Bind names and types, and read NOTHING a name cannot be resolved
            without. A scan then takes the connector's schema alone and leaves
            `manifests` empty, rather than building the Manifest - the file list
            and per-column statistics for the whole relation.

            Set only by the edit-time check path, which stops at the end of
            binding: everything that consumes a Manifest (statistics, manifest
            pruning, the physical planner's reader choice) runs after that point,
            so on that path the Manifest is fetched and then discarded. It is the
            larger of the two cloud reads binding performs.

            A statement that cannot be bound without a Manifest - SHOW MANIFEST
            FOR is the only one - fails loud here rather than binding against a
            Manifest that isn't there.

        outer_schemas: Dict[str, Any]
            Schemas of the ENCLOSING query scope, for resolving correlated
            references from inside a subquery. Empty for a top-level query.

            SQL resolves an unqualified name against the innermost scope that
            provides it, falling outwards. `schemas` is the innermost scope;
            `outer_schemas` is consulted ONLY when a name is not found there,
            so this is strictly additive — it can never change how an
            already-resolvable name binds, only make a previously
            unresolvable one bind (and be tagged as correlated).
    """

    schemas: Dict[str, Any]
    query_id: str
    execution_context: ExecutionContext
    relations: Dict[str, str]
    telemetry: QueryTelemetry
    # The query's PlanContext. Every column the binder mints — a relation's bound
    # columns, a computed expression's column — is minted in its ColumnTable.
    # Shared by reference into every copied and child scope: one query, one table.
    plan_context: Any
    outer_schemas: Dict[str, Any] = field(default_factory=dict)
    # Boundary schemas of shared (materialize-once) CTE bodies, keyed by cte_key.
    # Populated by do_bind_phase after binding each body, BEFORE any plan that
    # references it binds; read by visit_materialized_cte_ref. The dict OBJECT is
    # shared by every context derived from this one (copy/open_correlated_scope):
    # a reference inside an expression subquery binds under a child scope and
    # must see the same registry. Read-only for consumers.
    shared_cte_schemas: Dict[str, Any] = field(default_factory=dict)
    # Expressions the binder bound by REUSING an already-computed column (the
    # found-column path in inner_binder): post_bind hands each later repeat of the
    # same column its own copy of the first occurrence instead. Keyed by id() with
    # the expression held, so an id cannot be reused while the bind runs. Binder
    # bookkeeping, never a node attribute. Shared by reference, like
    # shared_cte_schemas, with every context derived from this one.
    reused_expressions: Dict[int, Any] = field(default_factory=dict)
    manifests: Dict[str, Any] = field(default_factory=dict)
    snapshots: Dict[str, Any] = field(default_factory=dict)
    schema_only: bool = False
    # Column identities that must survive the bind-time schema narrowing even though
    # no SELECT / GROUP BY / aggregate operand names them.
    #
    # The narrowing in aggregate.py and project.py keeps only the columns the
    # projection or aggregation references, which is right for every column whose
    # only role is to be SELECTed. It is wrong for a column an OPERATOR reads
    # structurally: `CROSS JOIN UNNEST(arr)` determines the ROW COUNT from `arr`, so
    # `SELECT COUNT(*) FROM t CROSS JOIN UNNEST(arr) AS v` names no column at all and
    # the narrowing dropped `arr` — leaving the compiler with an unnest whose source
    # is not in the stream, which it correctly refused.
    #
    # Populated bottom-up (the binder visits the unnest before the aggregate above
    # it), so by the time a narrowing site runs, every unnest beneath it is recorded.
    retained_columns: Set[Any] = field(default_factory=set)
    # Every step this bind has bound that carries a schema (steps_with("schema")),
    # shared by reference with every context derived from this one. RelationSchema
    # is immutable (architect ruling 2026-09-28): binding RE-BINDS a scope's schema,
    # and a step that holds the schema being replaced is re-bound with it - see
    # rebind_schema.
    schema_steps: List[Any] = field(default_factory=list)
    # Identities of INVISIBLE columns: a table's search index columns,
    # which a wildcard does not expand into but a name selects (RAG design §6.2).
    # Added by the scan that binds one; removed by a subquery whose output names it,
    # since a derived relation that selected it by name holds it as an ordinary
    # column. Shared by reference with every context derived from this one.
    invisible_identities: Set[bytes] = field(default_factory=set)
    # A text column's search index, by the TEXT column's identity: its type ("embedding" or
    # "text"), the index column (bound) and the scan's table reader, which names the
    # embedder an embedding was built with. MATCH over the text column binds to either
    # index, COSINE to an embedding (RAG design §6.2).
    # Added by the scan that binds one. Shared by reference like invisible_identities.
    search_indexes: Dict[bytes, Tuple[str, Any, Any]] = field(default_factory=dict)
    # Inside a LAMBDA body: the identities of the parameters in scope (every nesting
    # level), and the enclosing row scope's `$derived` / `$project`. A body
    # sub-expression that reads no parameter is a row value, and reuses the row's
    # column for it from these (binder_core.inner_binder) - over a GROUP BY that is
    # the only way to read a group-key expression, whose operands are gone. Never
    # used for name lookup: an outer alias stays invisible to the body.
    lambda_parameters: FrozenSet[Any] = frozenset()
    lambda_outer_schemas: Dict[str, Any] = field(default_factory=dict)

    def rebind_schema(self, old, new) -> None:
        """Replace schema `old` by `new` everywhere this bind shares it: this
        scope's and the enclosing scope's schemas, the bound manifests over it,
        and every bound step holding it (a Scan's manifest re-bound with it).

        By object IDENTITY, which is exactly the sharing an in-place edit reached
        before schemas were immutable: a branch binds against its own copy
        (RelationSchema.branch_copy), so a branch's re-bind never reaches the
        scan it was copied from."""
        global _MANIFEST_STEPS
        if old is new:
            return
        # Values are replaced in place - no key is added or removed - so the
        # scopes are walked directly rather than through a copy of their items.
        for scope in (self.schemas, self.outer_schemas):
            for key, schema in scope.items():
                if schema is old:
                    scope[key] = new
        rebound: Dict[int, Any] = {}

        def _rebound(manifest):
            existing = rebound.get(id(manifest))
            if existing is None:
                existing = Manifest(manifest.native, new)
                rebound[id(manifest)] = existing
            return existing

        for key, manifest in self.manifests.items():
            if manifest is not None and manifest.schema is old:
                self.manifests[key] = _rebound(manifest)
        if _MANIFEST_STEPS is None:
            _MANIFEST_STEPS = steps_with("manifest")
        for step in self.schema_steps:
            if step.schema is old:
                step.schema = new
            if step.node_type in _MANIFEST_STEPS:
                manifest = step.manifest
                if manifest is not None and manifest.schema is old:
                    step.manifest = _rebound(manifest)

    @classmethod
    def initialize(
        cls, query_id: str, execution_context=None, schema_only: bool = False, *, plan_context
    ) -> "BindingContext":
        """
        Initialize a new BindingContext with the given query ID and connection.

        Parameters:
            query_id: str
                Query ID.
            execution_context: Any, optional
                Database connection, defaults to None.
            schema_only: bool, optional
                Skip the per-relation Manifest read; see the class docstring.
            plan_context: PlanContext
                The query's planning context; its ColumnTable mints every column.

        Returns:
            A new BindingContext instance.
        """
        return cls(
            schemas={"$derived": derived.schema()},  # Replace with the actual schema
            query_id=query_id,
            execution_context=execution_context,
            relations={},
            telemetry=QueryTelemetry(query_id),
            plan_context=plan_context,
            schema_only=schema_only,
        )

    def copy(self) -> "BindingContext":
        """
        Create a deep copy of this BindingContext.

        Returns:
            A new BindingContext instance with copied attributes.
        """
        # One shared memo for the whole scope copy: a column object referenced
        # from two schemas must copy to the SAME new object (deepcopy's memo
        # gave the same guarantee; branch_copy is the cheap explicit version).
        memo: Dict[int, Any] = {}
        return BindingContext(
            schemas={name: schema.branch_copy(memo) for name, schema in self.schemas.items()},
            query_id=self.query_id,
            execution_context=self.execution_context,
            relations={k: v for k, v in self.relations.items()},
            telemetry=self.telemetry,
            plan_context=self.plan_context,
            shared_cte_schemas=self.shared_cte_schemas,
            reused_expressions=self.reused_expressions,
            # NOT deep-copied: the outer scope is read-only from in here, and
            # copying it would detach resolved columns from the outer query's
            # own schema objects (identity comparisons downstream rely on
            # those being the same objects).
            outer_schemas=self.outer_schemas,
            manifests={k: v for k, v in self.manifests.items()},
            snapshots={k: v for k, v in self.snapshots.items()},
            schema_only=self.schema_only,
            retained_columns=set(self.retained_columns),
            schema_steps=self.schema_steps,
            invisible_identities=self.invisible_identities,
            search_indexes=self.search_indexes,
            lambda_parameters=self.lambda_parameters,
            lambda_outer_schemas=self.lambda_outer_schemas,
        )

    def open_lambda_scope(self, parameter_identity) -> "BindingContext":
        """
        Return a context for binding a LAMBDA's body (docs/ARRAY_LAMBDA_DESIGN.md).

        The body sees this scope's RELATIONS, so it can capture their columns, but
        not its `$derived` / `$project`: a body's sub-expressions are computed per
        ELEMENT, so `x + 1` inside a lambda must never reuse - or be reused as - an
        outer `x + 1` that names the same text, and its derived columns must not
        leak out. The body gets its own empty `$derived` instead.

        The row scope's `$derived` / `$project` are kept aside in
        `lambda_outer_schemas`, for the one reuse that is correct: a body
        sub-expression that reads no lambda parameter is a row value.
        """
        return BindingContext(
            schemas={
                **{
                    name: schema
                    for name, schema in self.schemas.items()
                    if name not in ("$derived", "$project")
                },
                "$derived": derived.schema(),
            },
            query_id=self.query_id,
            execution_context=self.execution_context,
            relations=self.relations,
            telemetry=self.telemetry,
            plan_context=self.plan_context,
            outer_schemas=self.outer_schemas,
            shared_cte_schemas=self.shared_cte_schemas,
            reused_expressions=self.reused_expressions,
            manifests=self.manifests,
            snapshots=self.snapshots,
            schema_only=self.schema_only,
            retained_columns=self.retained_columns,
            schema_steps=self.schema_steps,
            invisible_identities=self.invisible_identities,
            search_indexes=self.search_indexes,
            lambda_parameters=self.lambda_parameters | {parameter_identity},
            # A nested lambda keeps the ROW scope: its parent's own `$derived` is
            # per-element, not a row value.
            lambda_outer_schemas=(
                self.lambda_outer_schemas
                if self.lambda_parameters
                else {
                    name: schema
                    for name, schema in self.schemas.items()
                    if name in ("$derived", "$project")
                }
            ),
        )

    def open_correlated_scope(self) -> "BindingContext":
        """
        Return a context for binding a nested subquery.

        The subquery starts with an empty local scope (its own FROM clause
        populates it) and sees THIS context's schemas as the enclosing scope,
        so a correlated reference resolves outwards and is tagged.

        Enclosing scopes nest: an inner subquery sees its parent's locals
        layered over whatever its parent could already see.
        """
        return BindingContext(
            schemas={"$derived": derived.schema()},
            query_id=self.query_id,
            execution_context=self.execution_context,
            relations={},
            telemetry=self.telemetry,
            plan_context=self.plan_context,
            outer_schemas={**self.outer_schemas, **self.schemas},
            shared_cte_schemas=self.shared_cte_schemas,
            reused_expressions=self.reused_expressions,
            schema_only=self.schema_only,
            schema_steps=self.schema_steps,
            invisible_identities=self.invisible_identities,
            search_indexes=self.search_indexes,
        )
