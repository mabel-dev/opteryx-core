# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""The Session - the object a query is executed on.

Session replaced the DBAPI Connection and Cursor pair, which no longer exist:
it owns the `ExecutionContext` the Connection used to hold (planners read it as
`connection.context`), and it is what a statement is executed on. Build one with
`opteryx.session()` rather than by importing this module.

`execute_to_morsels()` is the execution surface. It streams Draken morsels as the
engine produces them - there is no materialized result object, and no fetch*()
methods, so a caller which needs the whole result assembles it (see
`tests/helpers.py`, or `opteryx/__main__.py` for the command line's version).

What the session reports about a result - `rowcount`, `column_names`,
`description`, `query_status` - describes the last statement executed on it, and
`rowcount` is only knowable once that statement's stream has been read to the end.
"""

import logging
import re
import time
from typing import TYPE_CHECKING, Any, Dict, Iterable, Iterator, List, Optional, Tuple, Union

if TYPE_CHECKING:  # pragma: no cover - the planner is imported lazily at call time
    from opteryx.planner.query_check import QueryCheck

from opteryx.utils import random_string

logger = logging.getLogger(__name__)

from opteryx import EOS, config, utils
from opteryx.constants import QueryStatus, ResultType
from opteryx.exceptions import (
    ExecutionError,
    InconsistentSchemaError,
    InvalidCursorStateError,
    InvalidInternalStateError,
    MissingSqlStatement,
    ProgrammingError,
    ResultTooLargeError,
    SqlError,
    UnsupportedSyntaxError,
    compose,
    md_cause,
    md_code,
)
from opteryx.managers.billing import DEFAULT_BILLING_ACCOUNT, BillingEventType, write_billing_event
from opteryx.variables import resolve as _resolve_var
from opteryx.models import ExecutionContext, QueryTelemetry, TraceBundle
from opteryx.models.dataframe import DataFrame
from opteryx.types.logical_type import LogicalCategory
from opteryx.types.schema import ColumnDescriptor, RelationDescriptor
from opteryx.utils import sql

_CAMEL_SPLIT_RE = re.compile(r"[A-Z][a-z]*|[0-9]+")

# The operator kinds implemented by ReaderNode (opteryx/operators/read/read.pyx)
# and its subclasses — the only physical nodes with a `plan_config()`.
_READER_KINDS = frozenset(
    {
        "ReaderNode",
        "ParquetReadNode",
        "JsonlReadNode",
        "SkeneReadNode",
        "PostgresReadNode",
        "CsvReadNode",
        "AvroReadNode",
        "FunctionDatasetNode",
    }
)


class Session(DataFrame):
    """Session is the canonical execution object, and replaces Connection+Cursor.

    It subclasses `DataFrame` for the result metadata (schema, description,
    column names) and sets up the `ExecutionContext` that planners expect on
    `connection.context`.
    """

    def __init__(
        self,
        *,
        user: Optional[str] = None,
        memberships: Optional[Iterable[str]] = None,
        entitlements: Optional[Iterable[str]] = None,
        schema: Optional[str] = None,
        access_policies: Optional[Iterable[dict]] = None,
        billing_account: Optional[str] = None,
        workspace: Optional[str] = None,
        query_id: Optional[str] = None,
        origin: Optional[str] = None,
        unbilled_workspaces: Optional[Iterable[str]] = None,
        row_id: bool = False,
        **kwargs,
    ):
        # reject removed parameters explicitly
        if "io_trace_file" in kwargs:
            raise TypeError(
                "io_trace_file argument has been removed; events are recorded in "
                "memory and exposed via session.trace()"
            )
        # input validation consistent with the old Connection
        if memberships and not all(isinstance(v, str) for v in memberships):
            raise ProgrammingError("Session memberships must all be strings.")
        if entitlements and not all(isinstance(v, str) for v in entitlements):
            raise ProgrammingError("Session entitlements must all be strings.")
        if user and not isinstance(user, str):
            raise ProgrammingError("A Session user must be a string.")
        if access_policies and not all(isinstance(v, dict) for v in access_policies):
            raise ProgrammingError("Session access_policies must all be dictionaries.")
        if billing_account and not isinstance(billing_account, str):
            raise ProgrammingError("A Session billing_account must be a string.")
        if workspace and not isinstance(workspace, str):
            raise ProgrammingError("A Session workspace must be a string.")
        if origin and not isinstance(origin, str):
            raise ProgrammingError("A Session origin must be a string.")
        if isinstance(unbilled_workspaces, str):
            # A bare string would iterate as its characters, each one a
            # "workspace" - refuse it rather than bill something unintended.
            raise ProgrammingError("Session unbilled_workspaces must be a collection of strings.")
        # Materialised once: a generator would be spent by the check below.
        unbilled_workspaces = tuple(unbilled_workspaces or ())
        if unbilled_workspaces and not all(
            isinstance(v, str) and v for v in unbilled_workspaces
        ):
            raise ProgrammingError("Session unbilled_workspaces must all be non-empty strings.")
        if type(row_id) is not bool:
            raise ProgrammingError("Session row_id must be True or False.")
        from opteryx.planner.data_processed import normalise_workspaces
        if memberships is None:
            # `public` — the group every caller is in by virtue of being a caller.
            # NOT a product/tenant name: a caller who supplied no memberships holds
            # only the universal one, and the default must not read as membership of
            # anything more specific than that.
            memberships = ["public"]
        if access_policies is None:
            access_policies = [{"pattern": "*", "role": "owner"}]
        if not billing_account:
            billing_account = DEFAULT_BILLING_ACCOUNT

        # An EMPTY id is not an id: QueryTelemetry is a registry keyed by this
        # value, so passing "" through would alias this session's readings onto
        # the same shared instance as every other session that did the same.
        # Treat it exactly like the id that wasn't supplied at all.
        self._query_id = query_id if query_id else random_string(32)

        # Provide execution context expected by planner & execution code
        self.context = ExecutionContext(
            # The session's id, generated or supplied: CONNECTION_ID() reads it here.
            query_id=self._query_id,
            user=user,
            access_policies=access_policies,
            schema=schema,
            memberships=memberships,
            # NOT defaulted like `memberships` above: an unsupplied entitlement list
            # means "holds none", never a house default.
            entitlements=entitlements,
            billing_account=billing_account,
            # NOT defaulted: an unsupplied workspace means "this execution is not
            # on behalf of one workspace", which is the normal case for caller
            # SQL. Defaulting it would assert a single target where there is none.
            workspace=workspace,
            # NOT defaulted, for the same reason: absent means caller SQL.
            origin=origin or None,
            unbilled_workspaces=normalise_workspaces(unbilled_workspaces),
            row_id=row_id,
        )

        # Initialize cursor-like state (merged from previous Cursor implementation)
        self.arraysize = 1
        self._query_planner = None
        self._collected_stats = None
        self._plan = None
        self._telemetry = QueryTelemetry(self._query_id)
        self._trace = TraceBundle()
        # Set fresh per STATEMENT in _inner_execute (not once per _execute_statements()
        # batch) — the `trace` session variable (opteryx/variables.py) can be changed
        # by a `SET trace TO ...` earlier in the same semicolon-separated batch, so
        # this must not be a __init__-time or once-per-batch snapshot. False here is
        # just the pre-first-statement default.
        self._trace_armed = False
        self._query_status = QueryStatus._UNDEFINED
        self._result_type = ResultType._UNDEFINED
        self._rowcount = None
        self._description: Optional[Tuple[Tuple[Any, ...], ...]] = None
        self._owns_connection = False
        self._closed = False
        self._executed = False
        # Native cancel request shared with every run this session starts; cancel()
        # may be called from any thread while a statement runs.
        from opteryx.operators._operators import CancelToken

        self._cancel = CancelToken()

        DataFrame.__init__(self, rows=[], schema=[])

    @property
    def query_id(self) -> str:
        return self._query_id

    @property
    def cancel_token(self):
        return self._cancel

    def cancel(self) -> None:
        """Stop the running statement: it ends with QueryCancelledError at its next
        morsel. Safe from any thread. The session runs no further statements."""
        self._cancel.cancel()

    def _inner_execute(
        self,
        operation: str,
        params: Union[Iterable, Dict, None] = None,
        visibility_filters: Optional[Dict[str, Any]] = None,
        source: Optional[str] = None,
        source_offset: int = 0,
        write_spec=None,
    ) -> Any:
        from opteryx.managers.execution import execute
        from opteryx.planner import query_planner

        if not operation:  # pragma: no cover
            raise MissingSqlStatement("SQL provided was empty. Provide a statement to run.")

        start = time.time_ns()
        try:
            self._plan = query_planner(
                operation=operation,
                parameters=params,
                visibility_filters=visibility_filters,
                execution_context=self.context,
                query_id=self.query_id,
                telemetry=self._telemetry,
                source=source,
                source_offset=source_offset,
            )
        except RuntimeError as err:  # pragma: no cover
            # ExecutionError, not SqlError: the planner failed, which is not the same
            # as the statement being wrong, and SqlError told the reader their SQL was
            # at fault. The query id goes in its own clause rather than glued into the
            # sentence in brackets - it is the thing to quote when reporting this.
            raise ExecutionError(
                compose(
                    "The query could not be planned",
                    md_cause(err),
                    f"Quote {md_code(self.query_id)} if you report this",
                )
            ) from err
        finally:
            self._telemetry.time_planning += time.time_ns() - start

        # Planning time is the tree's strongest feature, so this goes after it is
        # recorded. `source` (the whole submitted text) for the statement verb: the
        # tree was fitted one row per job, keyed on the job's text.
        from opteryx.planner.time_estimate import record_time_estimate

        record_time_estimate(self._telemetry, source or operation)

        # Read fresh per statement (not once per _execute_statements() batch): a
        # `SET trace TO true` earlier in the same semicolon-separated batch must
        # be visible to this statement's execute() call, not just to the next
        # batch — see docs/EXECUTION_TRACING_DESIGN.md.
        self._trace.reset()
        self._trace_armed = bool(self.context.variables["trace"])
        results = execute(
            self._plan,
            telemetry=self._telemetry,
            trace_sink=self._trace if self._trace_armed else None,
            cancel=self._cancel,
            write_spec=write_spec,
        )

        write_billing_event(
            billing_event=BillingEventType.QUERY_EXECUTION,
            billing_account=self.context.billing_account,
            # The identity this session runs as. Not the same question as
            # `billing_account`, which is who pays for what it does - a
            # materialized view refresh acts as its owner and bills the target
            # workspace's account.
            actor=self.context.user,
            workspace=self.context.workspace,
            event_details={
                "user": self.context.user,
                "query_id": self.query_id,
                "query": operation,
                # What caused this run, when the platform ran it for something
                # (a trigger, a task, an index refresh); None for caller SQL.
                # In the event body rather than beside `actor`, so the billing
                # ingest carries it with no schema change.
                "origin": self.context.origin,
                # THIS statement's relations, not the batch's. `operation` here
                # is one statement's text (`_execute_statements` splits before
                # calling), and this event is emitted once per statement, so the
                # cumulative reading would attribute earlier statements' tables
                # to this one.
                "relations": list(self._telemetry.statement_relations),
            },
        )

        return results

    def _emit_processed_bytes_billing(self, operation: str) -> None:
        """Emit the DATA_PROCESSED_BYTES billing event.

        Emitted once execution has been SUBMITTED, not once it has finished.
        ``billing_bytes`` is a plan-time figure — the dense logical bytes the
        final plan will read, measured in ``plan_query`` (see
        planner/data_processed.py) — so it is complete the moment planning is,
        and waiting for the result stream to drain would only delay it.

        Two consequences, both intended. A query whose result stream is
        abandoned mid-flight still bills; the work was committed when the plan
        was accepted. And this is the same number jobs.opteryx quotes at submit
        time, which is the point: enforcement and invoicing charge one figure
        rather than two that differ by the compression ratio.
        """
        write_billing_event(
            billing_event=BillingEventType.DATA_PROCESSED_BYTES,
            billing_account=self.context.billing_account,
            actor=self.context.user,
            workspace=self.context.workspace,
            event_details={
                "user": self.context.user,
                "query_id": self.query_id,
                "query": operation,
                "origin": self.context.origin,
                "billing_bytes": self._telemetry.billing_bytes,
                # What was actually read, before the per-dataset minimum. Carried
                # for analysis (how much of the bill is the floor); `billing_bytes`
                # is the one figure anything charges on.
                "read_bytes": self._telemetry.read_bytes,
                # The relations that figure was measured over. Emitted here as
                # well as on QUERY_EXECUTION deliberately: this is the event
                # carrying the volume, so a consumer attributing bytes to
                # tables reads one row rather than joining two on `query_id`.
                #
                # The CUMULATIVE reading, unlike QUERY_EXECUTION's: one of these
                # is emitted per execute(), and `billing_bytes` beside it is
                # likewise the whole batch's. The two halves of this event
                # describe the same scope.
                "relations": sorted(self._telemetry.relations),
            },
        )

    def _execute_statements(
        self,
        operation: str,
        params: Optional[Iterable] = None,
        visibility_filters: Optional[Dict[str, Any]] = None,
        write_spec=None,
    ):
        self._telemetry.reset()
        self._telemetry.start_time = time.time_ns()

        if getattr(operation, "decode", None) is not None:
            operation = operation.decode()

        # The statement is handed on exactly as it was written - comments, line breaks
        # and all. Everything downstream that reports a position (the parse-error
        # formatter, the binder pointing at a column) quotes it back at the reader, so
        # normalising it here would be normalising away the thing being pointed at.
        statements = sql.split_sql_statements(operation)

        if len(statements) == 0:
            raise MissingSqlStatement("No statement found. Provide a statement to run.")

        if len(statements) > 1 and params is not None and not isinstance(params, dict) and params:
            raise UnsupportedSyntaxError(
                "Batched queries cannot be parameterized with parameter lists, use named parameters."
            )

        results = None
        for index, statement in enumerate(statements):
            results = self._inner_execute(
                statement.text,
                params,
                visibility_filters,
                source=operation,
                source_offset=statement.offset,
                # A batch writes its LAST statement's result, as execute() returns
                # only the last; the ones before it run as they always have.
                write_spec=write_spec if index == len(statements) - 1 else None,
            )
            if index < len(statements) - 1:
                for _ in results:
                    pass

        # we only return the last result set
        return results

    def execute_logical_plan(self, logical_plan, **kwargs):
        """
        Execute a logical plan by delegating to the planner module. qid, telemetry
        and connection are optional to support external callers that only have a
        logical plan (eg. OData service).
        """
        from opteryx import planner

        return planner.execute_logical_plan(logical_plan, **kwargs)

    def check(
        self,
        operation: str,
        params: Optional[Iterable] = None,
        visibility_filters: Optional[Dict[str, Any]] = None,
        catalog_cache=None,
    ) -> "QueryCheck":
        """Check a statement without running it, for an editor to draw on.

        Plans as far as the end of binding - so every name is resolved and every type
        settled - and returns what that found: a positioned error to underline, the
        result shape, and the relations and columns in scope for completion. Reads the
        catalog and nothing else. Cheap enough to call as the statement is typed.

        It is a superset of `opteryx.analyze_query`: everything that reports about the
        statement itself - type, relations named, parameters needed, permission tier -
        comes back too, from the same single parse, and survives a failed bind.

        The check runs AS THIS SESSION'S USER. Permission gates are evaluated live on
        every call, so completion offers only relations this user may read, and a
        statement they may not run reports that rather than checking out clean.

        Errors are returned, not raised: a statement being wrong is the expected case
        while it is being written. Only errors ABOUT THE STATEMENT come back that way
        (a `SqlError`, or the permission refusal); a catalog that is unreachable still
        raises, because that is not something the reader can fix by typing.

        Parameters:
            operation: one SQL statement. Not a batch - a batch's later statements can
                depend on what its earlier ones create, and this runs none of them.
            params: parameters, if the statement is parameterized. Binding needs them:
                an unsupplied `:name` is itself a reportable error.
            visibility_filters: row-level filters, as `execute` takes them.
            catalog_cache: an optional `opteryx.CatalogCache`. Holds each relation's
                catalog lookup for its TTL so a burst of keystrokes costs one round
                trip per relation rather than one per call. Entries can be up to that
                stale; see CatalogCache for why that is fine here and nowhere else.

        Returns:
            QueryCheck

        Example:
            session = opteryx.session(user="alice", memberships=["finance"])
            cache = opteryx.CatalogCache(ttl=60)
            result = session.check("SELECT nam FROM $planets", catalog_cache=cache)
            result.ok             # False
            result.position       # SourcePosition(1, 8, 1, 11, 7, 10)
            result.query_type     # 'Query' - known even though it did not bind
        """
        self._ensure_open()

        from opteryx.planner.query_check import check_statement

        if not operation:
            raise MissingSqlStatement("SQL provided was empty. Provide a statement to check.")

        # Its own timing window, for the same reason plan() takes one: the readings
        # are per-operation, and a check must not report the previous statement's.
        self._telemetry.reset()
        start = time.time_ns()
        self._telemetry.start_time = start
        try:
            return check_statement(
                operation=operation,
                execution_context=self.context,
                query_id=self.query_id,
                telemetry=self._telemetry,
                parameters=params,
                visibility_filters=visibility_filters,
                catalog_cache=catalog_cache,
            )
        finally:
            self._telemetry.time_planning += time.time_ns() - start
            self._telemetry.end_time = time.time_ns()

    def plan(
        self,
        operation: str,
        params: Optional[Iterable] = None,
        visibility_filters: Optional[Dict[str, Any]] = None,
    ) -> dict:
        self._ensure_open()

        from opteryx.planner import query_planner

        # Planning a statement is a whole operation, so it opens and closes its own
        # timing window exactly as _execute_statements() does, and resets first for
        # the same reason: the readings are per-operation and a plan() following an
        # execute() on this session would otherwise report that execute's timings as
        # part of its own. The window closes below rather than here, so `time_total`
        # covers the whole call and `time_planning` remains the planner's slice of it.
        self._telemetry.reset()
        start = time.time_ns()
        self._telemetry.start_time = start
        # A plan from here is never run (see `planning_only`): a write into an embedding
        # table plans without its embedder installed, which a service estimating what a
        # worker will run does not have.
        from opteryx.types.vectors.embedding_capability import planning_only

        with planning_only():
            physical_plan = query_planner(
                operation=operation,
                parameters=params,
                visibility_filters=visibility_filters,
                execution_context=self.context,
                query_id=self.query_id,
                telemetry=self._telemetry,
            )
        self._telemetry.time_planning += time.time_ns() - start

        # Temporarily set the plan so we can use _get_plan_dict
        old_plan = self._plan
        self._plan = physical_plan
        plan_dict = self._get_plan_dict()
        self._plan = old_plan

        self._telemetry.end_time = time.time_ns()
        return plan_dict

    @property
    def result_type(self) -> ResultType:
        return self._result_type

    @property
    def query_status(self) -> QueryStatus:
        return self._query_status

    @property
    def rowcount(self) -> int:
        """
        The number of rows the last statement produced.

        A tabular result only has a row count once it has been read to the end -
        the engine streams, so until the last morsel has been handed over the
        number does not exist to report. Asking early is an error rather than a
        count of what has been delivered so far, which reads like a total and
        isn't one.
        """
        if self._result_type == ResultType.TABULAR:
            if not self._executed:
                raise InvalidCursorStateError(
                    "Row count is not known until the result has been read - "
                    "consume execute_to_morsels() before asking for it."
                )
            return self._rowcount
        if self._result_type == ResultType.NON_TABULAR:
            return self._rowcount
        raise InvalidCursorStateError("Session not in valid state to return a row count.")

    @property
    def description(self) -> Optional[Tuple[Tuple[Any, ...], ...]]:
        """DBAPI-compatible column description metadata."""
        return self._description

    def _get_plan_dict(self) -> Optional[dict]:
        """
        Generate the plan dictionary representation.

        Returns:
            A dictionary with nodes and edges representing the query plan, or None if no plan exists.
        """

        # build a JSON representation
        def _humanize_physical_type(class_name: str) -> str:
            # Remove common suffix
            if class_name.endswith("Node"):
                class_name = class_name[: -len("Node")]
            # Split CamelCase into words
            parts = _CAMEL_SPLIT_RE.findall(class_name)
            # Normalize last token 'Read' -> 'reader'
            if parts and parts[-1].lower() == "read":
                parts[-1] = "reader"
            return " ".join(p.lower() for p in parts)

        nodes = []
        for nid, node in self._plan.nodes(data=True):
            # friendly/logical type: prefer Substrait-like names for common kinds
            def _logical_rel_name(node):
                try:
                    if node.is_scan:
                        return "ReadRel"
                    if node.is_join:
                        return "JoinRel"
                    # fall back to name-based heuristics
                    candidate = node.name or node.node_type
                    if candidate is None:
                        return None
                    s = str(candidate).lower()
                    if "aggregate" in s or "group" in s or "distinct" in s:
                        return "AggregateRel"
                    if "project" in s or "projection" in s:
                        return "ProjectRel"
                    if "filter" in s or "where" in s:
                        return "FilterRel"
                    if "limit" in s:
                        return "LimitRel"
                    if "sort" in s or "order" in s:
                        return "SortRel"
                    if "union" in s:
                        return "UnionRel"
                    if "exit" in s:
                        return "ExitRel"
                    # default: title-case the candidate and append Rel
                    token = str(candidate)
                    token = token.replace(" ", "_").replace("-", "_")
                    token = token[0].upper() + token[1:] if token else token
                    return f"{token}Rel"
                except (AttributeError, TypeError, KeyError) as err:
                    logger.debug(f"Could not determine logical relation type: {err}")
                    return None
                except Exception as err:
                    logger.warning(f"Unexpected error determining logical relation type: {err}")
                    return None

            logical_type = _logical_rel_name(node)

            # physical implementation type (operator kind -> human readable)
            try:
                class_name = node.kind
                physical_type = _humanize_physical_type(class_name)
            except (AttributeError, TypeError) as err:
                logger.debug(f"Could not determine physical type, falling back to __class__: {err}")
                physical_type = str(getattr(node, "__class__", type(node)))
            except Exception as err:
                logger.warning(f"Unexpected error determining physical type: {err}")
                physical_type = str(getattr(node, "__class__", type(node)))

            # config / plan_config
            # Try primary config source first, fallback to direct config attribute
            try:
                config_val = (
                    node.plan_config()
                    if node.kind in _READER_KINDS
                    else node.config
                )
            except (AttributeError, TypeError, ValueError) as err:
                logger.debug(f"plan_config() failed, attempting fallback: {err}")
                # Fallback: try direct config attribute
                try:
                    cfg_str = node.config
                except Exception as fallback_err:
                    logger.debug(f"Fallback config extraction also failed: {fallback_err}")
                    cfg_str = None
                config_val = {"_plan_error": str(err), "config": cfg_str}
            except Exception as err:
                logger.warning(f"Unexpected error extracting config: {err}")
                try:
                    cfg_str = node.config
                except Exception as fallback_err:
                    logger.debug(f"Fallback config extraction failed: {fallback_err}")
                    cfg_str = None
                config_val = {"_plan_error": str(err), "config": cfg_str}

            node_entry = {
                "rel_id": nid,
                "type": logical_type,
                "physical_type": physical_type,
                "config": config_val,
            }
            nodes.append(node_entry)

        edges = [
            {"source": s, "target": t, "relation": (r.name.lower() if r is not None else None)}
            for s, t, r in self._plan.edges()
        ]

        return {
            "nodes": nodes,
            "edges": edges,
            "exit_points": list(self._plan.get_exit_points()),
        }

    @property
    def telemetry(self) -> Dict[str, Any]:
        """Gets the execution telemetry as a dictionary."""
        # Closing the timing window is this property's job, and it is what makes it
        # the only sanctioned way to read telemetry: `as_dict()` refuses to report a
        # `time_total` for a window still open. The engine streams, so there is no
        # earlier point that knows the query is over - it is over when someone asks
        # for the readings.
        if self._telemetry.end_time == 0:
            self._telemetry.end_time = time.time_ns()

        # Populate per-node/edge telemetry from the plan (operations + edges).
        # This is the definitive structured record.
        if self._plan is not None:
            from opteryx.utils.plan_telemetry import collect_plan_telemetry

            collect_plan_telemetry(self._plan)

        return self._telemetry.as_dict()

    def __repr__(self):  # pragma: no cover - helpful for debugging
        return f"<opteryx.Session (QID:{self.query_id})>"

    def __bool__(self):
        """
        Truthy if executed, Falsy if not executed or error
        """
        return self._executed and not self._closed

    def _ensure_open(self):
        if self._closed:
            raise InvalidCursorStateError("Session is closed.")

    @staticmethod
    def _schema_to_description(schema: Optional[RelationDescriptor]):
        if schema is None or not schema.columns:
            return None
        description: List[Tuple[Any, ...]] = []
        for column in schema.columns:
            description.append(
                (
                    column.name,
                    column.category,
                    None,
                    None,
                    None,
                    None,
                    column.nullable,
                )
            )
        return tuple(description)

    def execute_to_morsels(
        self,
        operation: str,
        params: Optional[Iterable] = None,
        max_size: int = 65_536,
        visibility_filters: Optional[Dict[str, Any]] = None,
    ):
        """Execute a SQL operation and stream Draken Morsels.

        Each yielded morsel holds at most ``max_size`` rows. Morsels are yielded as
        the engine produced them and split only when larger - never merged. The
        engine already sizes its morsels (64k rows is the measured sweet spot for
        the join / group-by internals), so re-batching at this boundary bought the
        caller nothing and cost a slice plus a concat of every row: 2.2 s of a
        2.3 s wide SELECT, single-threaded, after the engine had finished. The
        cap exists for callers that need a smaller bound, not as a target.

        This is a *Draken-native* API: it avoids converting morsels to Arrow (or
        any other intermediate format) except when absolutely required.

        Planning and execution are lazy - nothing runs until the returned generator
        is iterated. What this call does DO immediately is check the session is open
        and clear what the last statement left behind, so a session holding a
        generator it has not started cannot answer questions about a result which
        does not exist yet with the previous statement's numbers.
        """
        self._ensure_open()
        # A statement supersedes the one before it the moment it is submitted, not
        # when its first morsel arrives: `rowcount`, the schema behind
        # `column_names`/`description`, and `query_status` all describe the LAST
        # statement, and until this one produces its own they must describe nothing.
        # The schema in particular is only rebuilt when there isn't one, so without
        # clearing it a reused session reports its FIRST query's columns forever.
        self._executed = False
        self._rowcount = None
        self._schema = RelationDescriptor(name="table", columns=[])
        self._description = None
        self._query_status = QueryStatus._UNDEFINED
        self._result_type = ResultType._UNDEFINED
        return self._stream_morsels(operation, params, max_size, visibility_filters)

    def _stream_morsels(
        self,
        operation: str,
        params: Optional[Iterable],
        max_size: int,
        visibility_filters: Optional[Dict[str, Any]],
    ):
        """The generator behind `execute_to_morsels` - see it for the contract."""
        from draken.morsels.morsel import Morsel

        from opteryx.types.logical_type import column_type_from_vector

        def _schema_from_morsel(morsel: Morsel):
            columns = []
            for name in morsel.column_names:
                col_name = name.decode("utf-8") if isinstance(name, bytes) else name
                # A vector's DrakenType tag is only half of its type — the unit of a
                # TIMESTAMP, the (precision, scale) of a DECIMAL and the IPv4-ness of a
                # UINT32 all live on the descriptor beside it. `column_type_from_vector`
                # is the single reconstructor for that pair; keeping a local
                # tag->type map here is what let the result schema report a bare
                # UINT32 for an address column (and, via its VARCHAR default, a
                # STRING for every unsigned integer column).
                ct = column_type_from_vector(morsel.column(name))
                columns.append(ColumnDescriptor(name=col_name, column_type=ct))
            return RelationDescriptor(name="table", columns=columns)

        start = time.time_ns()
        results = self._execute_statements(operation, params, visibility_filters)
        if results is None:
            self._telemetry.time_executing += time.time_ns() - start
            return
        result_data, self._result_type = results

        # Billed here, BEFORE the result stream is consumed: the meter is a
        # plan-time figure and `_execute_statements` has planned every statement
        # in the batch by now (execute() is lazy, so nothing has been drained).
        # This is the only DATA_PROCESSED_BYTES emit — one event per execute()
        # call, whatever shape the result takes below.
        self._emit_processed_bytes_billing(operation)

        # Handle non-tabular results (DDL statements)
        if self._result_type == ResultType.NON_TABULAR:
            from opteryx.models import NonTabularResult
            if isinstance(result_data, NonTabularResult):
                self._rowcount = result_data.record_count
                self._query_status = result_data.status
            self._executed = True
            elapsed = time.time_ns() - start
            self._telemetry.time_executing += elapsed - self._telemetry.time_planning
            return

        # Runtime backstop for `sql_select_limit`. The plan-time guard only fires when
        # every input has real statistics AND the estimate is high enough; this counts
        # what is actually DELIVERED, so it also catches a result the estimate was too
        # low to predict. One add and one compare PER MORSEL (not per row), at the
        # boundary where morsels already cross into Python — no per-row cost.
        row_budget = _resolve_var("sql_select_limit", self.context.variables, 0)
        delivered_rows = 0

        def _yield_morsel(morsel: Morsel):
            nonlocal delivered_rows
            if not getattr(self._schema, "columns", None):
                self._schema = _schema_from_morsel(morsel)
                self._description = self._schema_to_description(self._schema)
                self._query_status = QueryStatus.SQL_SUCCESS
            delivered_rows += morsel.num_rows
            if row_budget and delivered_rows > row_budget:
                # Raise rather than truncate: handing back the first N rows of a
                # larger result is a wrong answer the caller cannot detect.
                raise ResultTooLargeError(rows=delivered_rows, limit=row_budget)
            yield morsel

        # Cap only, no merge (see execute_to_morsels). MorselBatcher's merging
        # belongs to the write path, where a batch IS a row group; here a morsel
        # that fits passes through untouched and one that doesn't is split.
        def _capped(morsel: Morsel):
            n = morsel.num_rows
            if n <= max_size:
                yield morsel
                return
            offset = 0
            while offset < n:
                take = min(max_size, n - offset)
                yield morsel.slice(offset, take)
                offset += take

        last_empty_morsel = None
        saw_nonzero_rows = False

        for item in result_data if getattr(result_data, "__iter__", None) is not None else [result_data]:
            if item is None or item is EOS:
                continue

            if isinstance(item, Morsel):
                # Cursor is the sole shim: a Cxx-backed morsel from the engine
                # becomes PyObject here, once, at the user boundary.
                item.materialize()
                morsels = [item]

            for morsel in morsels:
                if morsel.num_rows == 0:
                    # The engine's courtesy empty-result morsel (engine.hpp's
                    # `run()`): a query that legitimately returns zero rows still
                    # carries its output schema on one such morsel. Hold onto it
                    # in case the whole result turns out empty -- don't yield it
                    # if real data shows up later in the stream.
                    last_empty_morsel = morsel
                    continue
                saw_nonzero_rows = True
                for piece in _capped(morsel):
                    yield from _yield_morsel(piece)

        if not saw_nonzero_rows and last_empty_morsel is not None:
            yield from _yield_morsel(last_empty_morsel)

        # The result has been delivered in full, so the rows counted for the
        # `sql_select_limit` backstop above are also the query's row count. It is
        # only knowable here: the engine streams, so nothing before the last
        # morsel knows how many rows there were.
        self._rowcount = delivered_rows
        self._executed = True
        elapsed = time.time_ns() - start
        self._telemetry.time_executing += elapsed - self._telemetry.time_planning

    def query_to_parquet(
        self,
        operation: str,
        path_template: str,
        params: Optional[Iterable] = None,
        visibility_filters: Optional[Dict[str, Any]] = None,
        *,
        row_group_rows: int = 65_536,
        row_group_bytes: int = 64 << 20,
        file_bytes: int = 256 << 20,
        chunk_bytes: int = 16 << 20,
    ):
        """Execute one query and write its result as parquet natively: yields
        FileStart / Chunk / FileEnd events and, last, Done with manifest.parquet
        (opteryx/models/result_write.py). Everything but the IO is native - the
        caller uploads each chunk unchanged. File `i` goes to `path_template` with
        `{file_id}` (optionally `{file_id:04d}`) set to `i`; the manifest lists those
        paths. Lazy, as execute_to_morsels: nothing runs until iterated. An engine
        error raises from the iteration; files already closed are the caller's to
        remove.

        Every statement kind is written. EXPLAIN and SHOW are written as any
        result is. A receipt (SET, DDL, INSERT, MERGE, OPTIMIZE) yields only Done,
        with no files, `schema` [] and `rows` its record count. A batch writes its
        last statement's result."""
        from opteryx.models.result_write import ResultWriteSpec

        self._ensure_open()
        spec = ResultWriteSpec.from_template(
            path_template, row_group_rows, row_group_bytes, file_bytes, chunk_bytes
        )
        self._executed = False
        self._rowcount = None
        self._schema = RelationDescriptor(name="table", columns=[])
        self._description = None
        self._query_status = QueryStatus._UNDEFINED
        self._result_type = ResultType._UNDEFINED
        return self._stream_parquet(operation, params, visibility_filters, spec)

    def _stream_parquet(self, operation, params, visibility_filters, spec):
        """The generator behind `query_to_parquet` - see it for the contract."""
        from opteryx.models.result_write import Chunk
        from opteryx.models.result_write import Done
        from opteryx.models.result_write import FileEnd
        from opteryx.models.result_write import FileStart

        start = time.time_ns()
        results = self._execute_statements(operation, params, visibility_filters, spec)
        result_data, self._result_type = results
        self._emit_processed_bytes_billing(operation)

        paths = {}
        files = []
        done = None
        for item in result_data:
            kind = item[0]
            if kind == 1:
                yield Chunk(item[1], memoryview(item[2]))
            elif kind == 0:
                paths[item[1]] = item[2]
                yield FileStart(item[1], item[2])
            elif kind == 2:
                end = FileEnd(item[1], paths[item[1]], item[2], item[3], item[4], item[5])
                files.append(end)
                yield end
            else:
                done = item
        if done is None:
            raise InvalidInternalStateError("query_to_parquet: the engine finished without a manifest")

        # A result written from materialized rows (EXPLAIN, SHOW, a receipt) has
        # no Exit to read its columns from; execute() left them, and a receipt's
        # count, on the plan (managers/execution._write_materialized).
        materialized = getattr(self._plan, "materialized_write", None)
        rows = done[2]
        if materialized is not None:
            schema, receipt_rows = materialized
            if receipt_rows is not None:
                rows = receipt_rows
        else:
            exit_node = self._plan[self._plan.exit_point()]
            schema = [(column.alias, column.schema_column.column_type) for column in exit_node.columns]
        self._rowcount = rows
        self._executed = True
        self._query_status = QueryStatus.SQL_SUCCESS
        elapsed = time.time_ns() - start
        self._telemetry.time_executing += elapsed - self._telemetry.time_planning
        # FileEnds of different workers arrive interleaved; Done lists the files
        # in the manifest's order (close order, R8)
        order = {file_id: k for k, file_id in enumerate(done[3])}
        files.sort(key=lambda f: order[f.file_id])
        yield Done(memoryview(done[1]), files, schema, rows, self.telemetry)

    @property
    def messages(self) -> List[str]:
        return self._telemetry.messages

    @property
    def reads(self) -> Dict[str, list]:
        """What the statement(s) executed on this session read, off the BOUND plan.

        `scanned_relations` - every relation scanned, as bound; pass it through
        `opteryx.planner.binder.relation.egress_sources` for the ones a copy of
        the result would be egress-checked on. `read_sources` - the provenance
        receipt (`{dataset, snapshot-id, resolved-by}` per catalog relation).

        For a caller that persists a result and may copy it into a dataset
        later (worker.opteryx's SAVE RESULTS): that copy is the CTAS of this
        statement, so it is gated and receipted on exactly what the CTAS's
        binder would have seen. Copies, so the caller cannot edit the readings.
        """
        return {
            "scanned_relations": list(self._telemetry.scanned_relations),
            "read_sources": [dict(entry) for entry in self._telemetry.read_sources],
        }

    # ------------------------------------------------------------------
    @property
    def trace_armed(self) -> bool:
        """Whether tracing was armed for the last statement executed on this
        session — i.e. whether :meth:`trace` will return a bundle rather than
        raise.

        Arming is a per-statement fact read from the `trace` session variable
        (see ``_inner_execute``), which is USER-owned and settable with `SET
        trace TO ...`. ``OPTERYX_TRACE`` only supplies its default, so a caller
        that wants to persist a trace must branch on this, not on the
        environment: the two disagree whenever a query sets the variable, and a
        caller keyed on the env var either calls :meth:`trace` on an unarmed
        query (RuntimeError) or discards a bundle the engine already paid to
        record.
        """
        return self._trace_armed

    def trace(self) -> Tuple[bytes, Dict[int, str], Dict[int, str], str, bool]:
        """Return this query's raw native execution trace: ``(blob,
        node_symbols, file_symbols, host_info, truncated)``.

        ``blob`` is a packed array of fixed-layout span records (see
        ``opteryx.tracing`` / docs/EXECUTION_TRACING_DESIGN.md); ``node_symbols``
        resolves a span's ``node_id`` to its plan-node identity, ``file_symbols``
        resolves a span's ``file_id`` to a file path. ``host_info`` is an
        ``"arch=...;host=..."`` identity of the process that captured this
        trace, so two trace bundles can be compared honestly (e.g. telling a
        genuine perf difference apart from an ARM-vs-x86 difference) without
        out-of-band knowledge of where each one ran. ``truncated`` is True when
        some worker's span arena (``OPTERYX_TRACE_ARENA_SPANS``) filled up
        mid-query — every downstream number (file/row/byte counts, concurrency,
        throughput, …) is then a floor, not a true total, and WHICH spans got
        dropped is a scheduling race, so the undercount varies run to run even
        for an identical query. A caller that ignores this flag will see
        numbers that look plausible but silently aren't the whole picture.
        Deliberately returned raw, not interpreted — a caller that only needs
        to persist the trace (e.g. alongside a query's results) pays no
        per-span Python object cost, and a caller that wants to look at it
        calls ``opteryx.tracing.interpret_trace`` (or ``opteryx.tracing.parse_spans``
        for the unresolved fields).

        Raises ``RuntimeError`` if tracing was not armed for this query — check
        :attr:`trace_armed` first rather than inferring arming from
        ``OPTERYX_TRACE``, which is only the default for a per-query variable.
        """
        if not self._trace_armed:
            raise RuntimeError(
                "Execution tracing not enabled for this query "
                "(SET trace TO true, or set OPTERYX_TRACE=1)"
            )
        return (
            self._trace.blob,
            self._trace.node_symbols,
            self._trace.file_symbols,
            self._trace.host_info,
            self._trace.truncated,
        )

    def close(self):
        if self._closed:
            return
        self._cursor = iter(())
        self._description = None
        self._closed = True
