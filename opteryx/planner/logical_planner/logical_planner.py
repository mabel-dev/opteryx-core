# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""
Converts the AST to a logical query plan.

The plan does not try to be efficient or clever, at this point it is only trying to be correct.
"""

import copy
import fnmatch
import re
import time
from enum import Enum, auto
from typing import Dict, List, Optional, Tuple

from opteryx.compiled.planner.plan_graph import EdgeRole
from opteryx.compiled.structures.expressions import Expression
from opteryx.compiled.structures.expressions import expressions_with
from opteryx.exceptions import (
    AmbiguousIdentifierError,
    ColumnNotFoundError,
    InvalidInternalStateError,
    NotSupportedError,
    PermissionsError,
    SqlError,
    UnnamedColumnError,
    UnsupportedSyntaxError,
    compose,
    did_you_mean,
    md_code,
    md_column,
    md_syntax,
)
from opteryx.expression import NodeType, format_expression, get_all_nodes_of_type
from opteryx.expression import lambda_parameter_references
from opteryx.models import LogicalColumn
from opteryx.models import is_expression
from opteryx.compiled.structures.expressions import And
from opteryx.compiled.structures.expressions import Or
from opteryx.compiled.structures.expressions import Wildcard
from opteryx.compiled.structures.expressions import Comparison
from opteryx.compiled.structures.expressions import Literal
from opteryx.operators.window.helpers import FRAME_BOUND_KIND
from opteryx.operators.window.helpers import FRAME_UNITS
from opteryx.operators.window.helpers import FRAMED_AGGREGATE_FUNCTIONS
from opteryx.operators.window.helpers import WINDOW_FUNCTIONS
from opteryx.planner import build_literal_node
from opteryx.planner.logical_planner import logical_planner_builders
from opteryx.planner.logical_planner.logical_planner_rewriter import decompose_aggregates
from opteryx.compiled.planner.plan_graph import STEP_KIND_SLOTS
from opteryx.compiled.planner.plan_graph import PlanGraph
from opteryx.types import logical_type as _plt
from opteryx.types.logical_type import ColumnType, LogicalCategory
from opteryx.utils import dnf, random_string, suggest_alternative
from opteryx.compiled.structures.plan_steps import PlanStep
from opteryx.compiled.structures.plan_steps import step_classes
from opteryx.compiled.structures.plan_steps import steps_with
from opteryx.compiled.structures.plan_steps import AddColumnStep
from opteryx.compiled.structures.plan_steps import AddRelationshipStep
from opteryx.compiled.structures.plan_steps import AggregateAndGroupStep
from opteryx.compiled.structures.plan_steps import AggregateStep
from opteryx.compiled.structures.plan_steps import AlterColumnTypeStep
from opteryx.compiled.structures.plan_steps import AlterMaterializedViewOwnerStep
from opteryx.compiled.structures.plan_steps import AlterMaterializedViewSuspendedStep
from opteryx.compiled.structures.plan_steps import AlterRelationStep
from opteryx.compiled.structures.plan_steps import AlterTaskStep
from opteryx.compiled.structures.plan_steps import AlterTriggerMinimumIntervalStep
from opteryx.compiled.structures.plan_steps import AlterTriggerOwnerStep
from opteryx.compiled.structures.plan_steps import AlterTriggerSuspendedStep
from opteryx.compiled.structures.plan_steps import AlterViewStep
from opteryx.compiled.structures.plan_steps import AlterWorkspaceSecureStep
from opteryx.compiled.structures.plan_steps import AlterWorkspaceStep
from opteryx.compiled.structures.plan_steps import AnalyzeStep
from opteryx.compiled.structures.plan_steps import CallProcedureStep
from opteryx.compiled.structures.plan_steps import CloneCollectionStep
from opteryx.compiled.structures.plan_steps import CloneRelationStep
from opteryx.compiled.structures.plan_steps import CommentStep
from opteryx.compiled.structures.plan_steps import CompactionCommitStep
from opteryx.compiled.structures.plan_steps import CreateCollectionStep
from opteryx.compiled.structures.plan_steps import CreateRelationStep
from opteryx.compiled.structures.plan_steps import CreateTagStep
from opteryx.compiled.structures.plan_steps import CreateTaskStep
from opteryx.compiled.structures.plan_steps import CreateTriggerStep
from opteryx.compiled.structures.plan_steps import CreatePropertyGraphStep
from opteryx.compiled.structures.plan_steps import CreateViewStep
from opteryx.compiled.structures.plan_steps import DetachRelationStep
from opteryx.compiled.structures.plan_steps import DistinctStep
from opteryx.compiled.structures.plan_steps import DropCollectionStep
from opteryx.compiled.structures.plan_steps import DropColumnStep
from opteryx.compiled.structures.plan_steps import DropRelationStep
from opteryx.compiled.structures.plan_steps import DropRelationshipStep
from opteryx.compiled.structures.plan_steps import DropSecretStep
from opteryx.compiled.structures.plan_steps import ServiceAccountStep
from opteryx.compiled.structures.plan_steps import DropTagStep
from opteryx.compiled.structures.plan_steps import SetPropertyStep
from opteryx.compiled.structures.plan_steps import CreateIndexStep
from opteryx.compiled.structures.plan_steps import DropIndexStep
from opteryx.compiled.structures.plan_steps import UnsetPropertyStep
from opteryx.compiled.structures.plan_steps import DropTaskStep
from opteryx.compiled.structures.plan_steps import DropTriggerStep
from opteryx.compiled.structures.plan_steps import DropPropertyGraphStep
from opteryx.compiled.structures.plan_steps import DropViewStep
from opteryx.compiled.structures.plan_steps import DropWorkspaceStep
from opteryx.compiled.structures.plan_steps import ExceptStep
from opteryx.compiled.structures.plan_steps import ExitStep
from opteryx.compiled.structures.plan_steps import ExplainStep
from opteryx.compiled.structures.plan_steps import FilterStep
from opteryx.compiled.structures.plan_steps import FramedWindowStep
from opteryx.compiled.structures.plan_steps import FunctionDatasetStep
from opteryx.compiled.structures.plan_steps import InsertStep
from opteryx.compiled.structures.plan_steps import IntersectStep
from opteryx.compiled.structures.plan_steps import JoinStep
from opteryx.compiled.structures.plan_steps import LimitStep
from opteryx.compiled.structures.plan_steps import ListenStep
from opteryx.compiled.structures.plan_steps import OrderStep
from opteryx.compiled.structures.plan_steps import ProjectStep
from opteryx.compiled.structures.plan_steps import RenameColumnStep
from opteryx.compiled.structures.plan_steps import RenameRelationStep
from opteryx.compiled.structures.plan_steps import ResyncRelationStep
from opteryx.compiled.structures.plan_steps import RollbackRelationStep
from opteryx.compiled.structures.plan_steps import ScanStep
from opteryx.compiled.structures.plan_steps import SetStep
from opteryx.compiled.structures.plan_steps import ShowColumnsStep
from opteryx.compiled.structures.plan_steps import ShowManifestStep
from opteryx.compiled.structures.plan_steps import ShowStep
from opteryx.compiled.structures.plan_steps import SubqueryStep
from opteryx.compiled.structures.plan_steps import TruncateRelationStep
from opteryx.compiled.structures.plan_steps import UnionStep
from opteryx.compiled.structures.plan_steps import UnlistenStep
from opteryx.compiled.structures.plan_steps import UnnestStep
from opteryx.compiled.structures.plan_steps import WindowStep


class LogicalPlanStepType(int, Enum):
    Project = auto()  # field selection
    Filter = auto()  # tuple filtering
    Union = auto()  # appending relations (UNION/UNION ALL)
    Intersect = auto()  # set intersection (INTERSECT/INTERSECT ALL)
    Except = auto()  # set difference (EXCEPT/EXCEPT ALL)
    Explain = auto()  # EXPLAIN
    Join = auto()  # all joins
    Unnest = auto()  # UNNEST
    #    Containment = auto() # IN (maybe also EXISTS?)
    AggregateAndGroup = auto()  # group by
    Aggregate = auto()
    Scan = auto()  # read a dataset
    Show = auto()  # show a variable
    ShowColumns = auto()  # SHOW COLUMNS
    ShowManifest = auto()  # SHOW MANIFEST FOR <table>
    ShowSnapshots = auto()  # SHOW SNAPSHOTS FOR <table>
    ShowLineage = auto()  # SHOW LINEAGE FOR <table> - the receipts (provenance)
    ShowSources = auto()  # SHOW SOURCES FOR <table> - the standing source list
    Set = auto()  # set a variable
    Limit = auto()  # limit and offset
    Order = auto()  # order by
    Distinct = auto()
    Exit = auto()
    HeapSort = auto()

    # Runtime cardinality guard on an uncorrelated scalar subquery: >1 row is
    # SQL's cardinality violation, 0 rows yields NULL. Inserted by
    # decorrelate_subquery (post-bind) at the subquery's exit whenever plan
    # structure cannot prove the exactly-one-row property statically.
    ScalarSubqueryGuard = auto()

    Subquery = auto()
    # Leaf reference to a multiply-referenced CTE whose body executes ONCE (the
    # body plan lives in `plan_context.shared_ctes`, keyed by this node's `cte_key`).
    # Inserted by the Relation Resolver when a CTE is referenced >= 2 times;
    # single-reference CTEs are still spliced inline. Each reference mints its
    # own column identities at bind time (`cte_column_map`: ref identity ->
    # body output identity), which is what keeps a CTE self-join two distinct
    # relations over one materialized result.
    MaterializedCteRef = auto()
    Window = auto()  # OVER (PARTITION BY ...) — rewritten to join by plan rewriter
    FramedWindow = auto()  # SUM/COUNT/AVG/MIN/MAX OVER (... ROWS/RANGE BETWEEN ...) — native sink, never rewritten
    FunctionDataset = auto()  # Unnest, GenerateSeries, values + Fake

    CreateView = auto()
    AlterView = auto()
    DropView = auto()
    CreatePropertyGraph = auto()  # SQL/PGQ; catalog text like a view
    DropPropertyGraph = auto()
    Analyze = auto()
    Comment = auto()  # COMMENT ON VIEW/TABLE

    CreateRelation = auto()
    DropRelation = auto()
    TruncateRelation = auto()
    AlterRelation = auto()
    RenameRelation = auto()
    CreateTag = auto()
    DropTag = auto()
    RollbackRelation = auto()
    AddColumn = auto()
    DropColumn = auto()
    RenameColumn = auto()
    AlterColumnType = auto()
    AddRelationship = auto()
    DropRelationship = auto()
    CompactionCommit = auto()
    Insert = auto()
    Merge = auto()

    CreateCollection = auto()
    DropCollection = auto()
    AlterWorkspace = auto()
    AlterWorkspaceSecure = auto()
    DropWorkspace = auto()

    DropTrigger = auto()
    CreateTrigger = auto()
    AlterTriggerSuspended = auto()
    AlterTriggerMinimumInterval = auto()
    CreateTask = auto()
    DropTask = auto()
    AlterTask = auto()
    AlterTriggerOwner = auto()
    AlterMaterializedViewOwner = auto()
    AlterMaterializedViewSuspended = auto()

    GrantAccess = auto()
    RevokeAccess = auto()
    ShowGrantsOn = auto()
    ShowEffectiveGrantsOn = auto()

    Listen = auto()
    Unlisten = auto()

    CallProcedure = auto()  # CALL <procedure>(<literals>)

    CloneRelation = auto()  # CREATE TABLE <target> CLONE <upstream>
    CloneCollection = auto()  # CREATE COLLECTION <target> CLONE <source>
    ResyncRelation = auto()  # ALTER TABLE <fork> RESYNC [FORCE]
    DetachRelation = auto()  # ALTER TABLE <fork> DETACH
    DropSecret = auto()  # DROP SECRET [IF EXISTS] <name> IN <workspace>
    SetProperty = auto()  # ALTER TABLE <t> SET TBLPROPERTIES ('<settable property>' = '<value>')
    UnsetProperty = auto()  # ALTER TABLE <t> UNSET TBLPROPERTIES [IF EXISTS] ('<settable property>')
    CreateIndex = auto()  # CREATE EMBEDDING|TEXT INDEX <name> ON <t> (<text column>)
    DropIndex = auto()  # DROP [EMBEDDING|TEXT] INDEX <name> ON <t>
    ServiceAccount = auto()  # CREATE/DROP/ALTER/COMMENT ON SERVICE ACCOUNT, SHOW SERVICE ACCOUNTS, SHOW CREDENTIALS FOR


# The native plan graph counts steps per kind in a fixed number of slots
# (kStepKindSlots, src/cpp/planner/_plan_graph.hpp); a kind past them could never be
# put into a plan, so the enum outgrowing them is refused here, at load.
if max(LogicalPlanStepType) >= STEP_KIND_SLOTS:
    raise InvalidInternalStateError(
        f"LogicalPlanStepType has a kind ({max(LogicalPlanStepType).name} = {max(LogicalPlanStepType).value}) "
        f"outside the plan graph's {STEP_KIND_SLOTS} kind slots; raise kStepKindSlots in _plan_graph.hpp."
    )


class LogicalPlan(PlanGraph):
    """A logical plan: typed plan steps in the query's native plan graph, counted
    by step kind (PlanGraph.has_step / steps_of)."""

    def __init__(self, plan_context):
        super().__init__(plan_context, step_kinds=True)


def _set_operation_leg_columns(leg_plan: LogicalPlan) -> Optional[list]:
    """The columns one leg of a set operation projects — its own EXIT node's columns.

    Every leg plan ends in an EXIT whose `columns` are that leg's declared projection:
    a plain SELECT sets it in inner_query_planner, and a NESTED set operation recurses
    through plan_query, which sets its own. So this is the leg's true output list at
    any nesting depth, syntactically, before any schema is fetched.

    "The first Project node in the leg's graph" is NOT the same thing, and was the bug
    this replaces: `SELECT id FROM (SELECT id, name FROM $planets) AS x UNION ALL
    SELECT id FROM $planets` has two Project nodes in its left leg, and graph order put
    the SUBQUERY's (id, name) first — so the union declared two columns for a leg that
    projects one, and the query died at compile time with "a UNION leg narrower than
    the union schema", blaming the leg for the union's own declaration.

    Returns None when the leg has no single locatable exit, or an exit with no columns.
    """
    return leg_plan[leg_plan.exit_point()].columns or None


def _close_set_operation_leg(plan: LogicalPlan, exit_nid: str, *, plan_context) -> None:
    """Take a set-operation leg's EXIT off, leaving the leg a projection of its own.

    A bare `SELECT *` builds no Project, and a leg without one states neither its column
    order (a UNION matches by position) nor a place for the CAST to the union's type: the
    EXIT becomes that Project.
    """
    exit_columns = plan[exit_nid].columns
    bare_star = (
        len(exit_columns) == 1
        and exit_columns[0].node_type == NodeType.WILDCARD
        and exit_columns[0].value is None
        and exit_columns[0].except_columns is None
    )
    below = plan.ingoing_edges(exit_nid)[0][0]
    while plan[below].node_type in (
        LogicalPlanStepType.Order,
        LogicalPlanStepType.Limit,
        LogicalPlanStepType.Distinct,
    ):
        below = plan.ingoing_edges(below)[0][0]
    # A nested set operation's EXIT is a bare star too; its own legs already project.
    if not bare_star or plan[below].node_type in (
        LogicalPlanStepType.Union,
        LogicalPlanStepType.Intersect,
        LogicalPlanStepType.Except,
    ):
        plan.remove_node(exit_nid, heal=True)
        return
    project_step = ProjectStep()
    project_step.columns = [Wildcard(arena=plan_context.expressions)]
    project_step.passthrough_columns = []
    project_step.hidden_columns = plan[exit_nid].hidden_columns
    plan[exit_nid] = project_step


def _name_leg_columns_apart(leg_plan: LogicalPlan) -> None:
    """A later leg of a set operation lends the result no names, so two of its columns
    sharing one (`SELECT NULL, NULL`) is not the ambiguity it is in a result."""
    seen: set = set()
    for column in _set_operation_leg_columns(leg_plan) or []:
        if column.node_type == NodeType.WILDCARD:
            continue
        name = (column.alias or format_expression(column)).lower()
        if name in seen:
            column.alias = f"$leg_{random_string(8)}"
        seen.add(name)


def _set_operation_leg_arity(leg_plan: LogicalPlan) -> Optional[int]:
    """How many columns one leg of a set operation projects, or None when only the
    binder can say.

    None means "not knowable here", never "no columns": a wildcard stands for however
    many columns the relation turns out to have, which is the binder's business
    (`_validate_set_operation_types` counts those from the bound schemas). A leg with
    no locatable single exit is unknown for the same reason. Callers must treat None as
    "do not check", never as zero.
    """
    columns = _set_operation_leg_columns(leg_plan)
    if columns is None:
        return None
    if any(column.node_type == NodeType.WILDCARD for column in columns):
        return None
    return len(columns)


def _depth_first_children(sub_plan: LogicalPlan) -> Tuple[int, Dict[int, List[int]]]:
    """The sub-plan as a depth-first tree from its exit point: `(root, children)`,
    `children` mapping each visited node id to the ids first reached through it.

    A node reachable along two paths belongs to the first path the walk takes
    (ingoing edges in order, children before siblings) and appears under that
    parent only — the shape the sub-plan walkers below prune over.
    """
    root = sub_plan.exit_point()
    children: Dict[int, List[int]] = {}
    visited = {root}

    def visit(nid: int) -> None:
        reached: List[int] = []
        children[nid] = reached
        for source, _, _ in sub_plan.ingoing_edges(nid):
            if source not in visited:
                visited.add(source)
                reached.append(source)
                visit(source)

    visit(root)
    return root, children


def get_subplan_schemas(sub_plan: LogicalPlan) -> List[str]:
    """
    Collects all schema aliases used within a given sub-plan.

    This function traverses the sub-plan graph to collect aliases, including those from subqueries.
    Aliases define the schemas used at exit and entry points of the sub-plan.

    Parameters:
        sub_plan: LogicalPlan
            The sub-plan object representing a branch of the logical plan.

    Returns:
        List[str]:
            A sorted list of unique schema aliases found within the sub-plan.
    """

    root, children = _depth_first_children(sub_plan)

    def collect_aliases(nid: int) -> List[str]:
        """The schema aliases of `nid` and the part of the tree below it."""
        current_node = sub_plan[nid]

        # Start with the alias of the current node, if it exists
        aliases = (
            [current_node.alias]
            if current_node.node_type in steps_with("alias") and current_node.alias
            else []
        )

        # If this node is a subquery, stop traversal here
        if current_node.node_type == LogicalPlanStepType.Subquery:
            return aliases

        # A nested set-op (this branch is itself `a UNION b`, e.g. a 3+-leg chained
        # UNION ALL) only keeps its LEFT side's schema entries alive in
        # context.schemas once bound -- visit_union/visit_intersect/visit_except
        # (opteryx/planner/binder/set_ops.py) explicitly pop the right side's
        # entries once folded into the left. Descending into both children here
        # would collect the right side's leaf aliases too, and the outer set-op
        # would later try to resolve those against context.schemas after they're
        # gone (KeyError). current_node.left_relation_names was already computed
        # by this exact function for the inner set-op (set inside plan_query
        # right after inner_query_planner returns it), so reuse it instead of
        # re-deriving from raw graph children -- correct by induction at any
        # nesting depth.
        if current_node.node_type in (
            LogicalPlanStepType.Union,
            LogicalPlanStepType.Intersect,
            LogicalPlanStepType.Except,
        ):
            return aliases + list(current_node.left_relation_names or [])

        # Recursively collect aliases from children
        for child in children[nid]:
            aliases.extend(collect_aliases(child))

        return aliases

    aliases = collect_aliases(root)

    # Return sorted list of unique aliases
    return sorted(set(aliases))


def get_subplan_reads(sub_plan: LogicalPlan) -> List[str]:
    """The uuids of the Scan and FunctionDataset nodes under a join leg — the seed
    of a Join's `left_readers` / `right_readers`.

    What a reader list holds by the time the optimizer sees it is WIDER than what
    this function puts there, and consumers must dispatch on the node type:

    - Scan / FunctionDataset — from here.
    - MaterializedCteRef — added by `join_leg_preprocess` (relation_resolver).
    - Subquery — a CTE or view reference is still a Scan when this runs; `_splice`
      (relation_resolver) turns it into a Subquery boundary that KEEPS the Scan's
      uuid, so the uuid stays listed. `join_leg_preprocess` then adds the body's own
      Scans alongside it. This entry is load-bearing: the body's Scans are renamed
      (`$view-XXXX`), so the boundary is the only reader carrying the alias the
      leg's columns name — correlated_filters places its Filter above it.

    A listed uuid may also no longer be in the plan (Subquery boundaries are
    removed during optimization), and the optimizer rewrites that rebuild these
    lists (`_collect_scan_uuids`) list Scans only.
    """

    root, children = _depth_first_children(sub_plan)

    def collect_reads(nid: int) -> List[str]:
        current_node = sub_plan[nid]

        # If this node is a subquery, stop traversal here
        if current_node.node_type in (
            LogicalPlanStepType.Scan,
            LogicalPlanStepType.FunctionDataset,
        ):
            return [current_node.uuid]

        readers = []
        # Recursively collect aliases from children
        for child in children[nid]:
            readers.extend(collect_reads(child))

        return readers

    readers = collect_reads(root)

    # Return sorted list of unique aliases
    return sorted(set(readers))


"""
CLAUSE PLANNERS
"""


def _query_body(branch):
    """Find the Query a statement runs, unwrapping the statements that wrap one.

    A statement that wraps a query carries the WITH clause on the INNER query, not on
    itself. Looking for `with` on the outer node found nothing, so the CTEs were silently
    dropped and the query failed with "dataset '<cte name>' could not be found":

        EXPLAIN WITH c AS (...) SELECT * FROM c     -- query is under Explain.statement
        INSERT INTO t WITH c AS (...) SELECT * FROM c   -- query is under Insert.source
    """
    if "Explain" in branch:
        branch = branch["Explain"]["statement"]
    elif "Insert" in branch:
        branch = branch["Insert"]["source"]
    return branch.get("Query", branch)


def _apply_column_aliases(column_aliases: list, columns: list, relation: str) -> None:
    """Apply a relation's column-alias list — the `(a, b)` in `WITH t(a, b) AS (...)` and in
    `FROM (SELECT ...) AS t(a, b)`.

    The names rename the relation's OUTPUT columns positionally.

    Applied HERE, at the point the relation's plan is built, and not later at the splice: the
    Relation Resolver copies a CTE's plan per reference, and `LogicalColumn.copy()` takes
    no memo, so after a copy the head's view of the projection is a set of DISTINCT
    objects from the Project node's. Renaming those renamed nothing the query could see.
    At this point `columns` is still the very list the Project node holds.
    """
    from opteryx.expression import NodeType

    if not column_aliases:
        return

    columns = columns or []

    # `WITH t(a, b) AS (SELECT * FROM ...)` — a wildcard body has no projection list to
    # line the names up against until binding resolves the schema. Refuse, rather than
    # drop the names on the floor, which is what used to happen.
    if not columns or any(column.node_type == NodeType.WILDCARD for column in columns):
        raise UnsupportedSyntaxError(
            f"Relation '{relation}' declares column aliases over a wildcard projection. "
            "Name the columns in the body instead of using `SELECT *`."
        )

    if len(column_aliases) != len(columns):
        raise UnsupportedSyntaxError(
            f"Relation '{relation}' declares {len(column_aliases)} column alias(es) "
            f"but its body produces {len(columns)} column(s)."
        )

    for column, alias in zip(columns, column_aliases):
        column.alias = alias


class RecursiveCteDefinition:
    """A `WITH RECURSIVE` CTE split at its topmost `UNION [ALL]` into an anchor
    plan and a recursive-term plan (docs/RECURSIVE_CTE_DESIGN.md). Carried through
    the CTE scope dict to the relation resolver, which resolves each leg and hands
    the pair to the fixpoint machinery — the definition itself is never spliced."""

    __slots__ = ("anchor", "term", "distinct", "name")

    def __init__(self, anchor, term, distinct: bool, name: str):
        self.anchor = anchor
        self.term = term
        self.distinct = distinct
        self.name = name


def _plan_cte_leg(query_ast, leg_body, column_aliases, alias, *, plan_context):
    """Plan one leg of a recursive CTE as its own query (the leg inherits the
    CTE query's non-body siblings, which extract-time validation has already
    required to be empty), strip its exit, and apply the declared column
    aliases to its output projection."""
    leg_plan = plan_query({**query_ast, "body": leg_body}, plan_context=plan_context)
    head = leg_plan.exit_point()
    output_columns = leg_plan[head].columns
    leg_plan.remove_node(head, True)
    _apply_column_aliases(column_aliases, output_columns, alias)
    return leg_plan


def _scans_of(plan, relation_name):
    return [
        node
        for _nid, node in plan.nodes(True)
        if node.node_type == LogicalPlanStepType.Scan and node.relation == relation_name
    ]


def _extract_recursive_cte(_ast, alias, column_aliases, *, plan_context):
    """Split one CTE under `WITH RECURSIVE` at its topmost UNION [ALL], or return
    None when the body never references itself (RECURSIVE is permission, not
    obligation — such a CTE plans as an ordinary one). Everything this fixpoint
    cannot run yet is rejected HERE, loudly, by name."""
    query_ast = _ast["query"]
    body = query_ast.get("body") or {}
    setop = body.get("SetOperation")

    def _references_self(leg_body, *, plan_context):
        return bool(_scans_of(plan_query({**query_ast, "body": leg_body}, plan_context=plan_context), alias))

    if setop is None or setop.get("op") != "Union":
        if _references_self(body, plan_context=plan_context):
            raise UnsupportedSyntaxError(
                f"Recursive CTE '{alias}' must be `<anchor> UNION ALL <recursive term>`; "
                "the self-reference belongs in the recursive term."
            )
        return None  # not self-referencing — an ordinary CTE under the RECURSIVE keyword

    if not _references_self(setop["right"], plan_context=plan_context):
        if _references_self(setop["left"], plan_context=plan_context):
            raise UnsupportedSyntaxError(
                f"Recursive CTE '{alias}' references itself in the anchor term. "
                "Only the term after UNION ALL may reference the CTE."
            )
        return None  # a plain UNION CTE that happens to sit under WITH RECURSIVE

    if query_ast.get("with") is not None:
        raise UnsupportedSyntaxError(
            f"Recursive CTE '{alias}' declares a nested WITH inside its body; "
            "declare the extra CTEs in the outer WITH instead."
        )
    if query_ast.get("order_by") is not None or query_ast.get("limit_clause") is not None:
        raise UnsupportedSyntaxError(
            f"Recursive CTE '{alias}' carries ORDER BY / LIMIT on its body; "
            "apply them in the query that reads the CTE instead."
        )
    # UNION (distinct) dedups every emitted row against the fixpoint's whole
    # history — the engine's persistent visited set — which is also what makes
    # traversal of a CYCLIC graph terminate. UNION ALL appends unconditionally
    # and relies on the iteration ceiling for cyclic input.
    distinct = setop.get("set_quantifier") != "All"

    anchor = _plan_cte_leg(query_ast, setop["left"], column_aliases, alias, plan_context=plan_context)
    if _scans_of(anchor, alias):
        raise UnsupportedSyntaxError(
            f"Recursive CTE '{alias}' references itself in the anchor term. "
            "Only the term after UNION ALL may reference the CTE."
        )
    term = _plan_cte_leg(query_ast, setop["right"], column_aliases, alias, plan_context=plan_context)
    return RecursiveCteDefinition(anchor=anchor, term=term, distinct=distinct, name=alias)


def extract_ctes(with_clause, *, plan_context):
    ctes = {}
    if with_clause:
        recursive = bool(with_clause.get("recursive"))
        for _ast in with_clause["cte_tables"]:
            alias = _ast.get("alias")["name"]["value"]
            column_aliases = [
                col["name"]["value"] for col in (_ast.get("alias").get("columns") or [])
            ]
            if recursive:
                definition = _extract_recursive_cte(_ast, alias, column_aliases, plan_context=plan_context)
                if definition is not None:
                    ctes[alias] = definition
                    continue
            # Plan the whole Query node, not just its `body`. ORDER BY / LIMIT / OFFSET
            # are siblings of `body` in the AST and it is plan_query that hoists them
            # into it. Planning `body` alone silently discarded them, so the LIMIT in
            # `WITH c AS (SELECT ... LIMIT 3)` was dropped and the CTE returned every
            # row — while the identical inline derived table honoured it. This is the
            # same entry point the derived-table path uses (create_node_relation), so
            # the two forms now converge on the same logical plan.
            logical_plan = plan_query(_ast["query"], plan_context=plan_context)
            # CTEs don't have an exit node. Its columns ARE the CTE's output
            # projection — the same list object the Project node holds — so read them
            # before it goes. The node left at the head is whatever the body ends with,
            # and for a body with ORDER BY or LIMIT that is an Order/Limit node, which
            # carries no columns of its own.
            plan_head = logical_plan.exit_point()
            output_columns = logical_plan[plan_head].columns
            logical_plan.remove_node(plan_head, True)

            # `WITH t(a, b) AS (...)` renames the CTE's output columns. The names were
            # previously parsed and dropped, so the rename silently did nothing and the
            # body's own column names leaked out.
            _apply_column_aliases(column_aliases, output_columns, alias)

            ctes[alias] = logical_plan
    return ctes


def _plan_scoped_query(query: dict, with_clause: dict, *, plan_context) -> LogicalPlan:
    """Plan a query carrying a WITH clause that is not the statement's own.

    A WITH on a derived table, a CTE body, a set-operation leg or a CTAS source was
    never read - only the statement's own query had its CTEs extracted - so every
    reference to one failed with "dataset '<cte name>' could not be found".

    Its CTEs are visible only inside this query. Each gets a name nothing else in
    the statement can spell, every reference within this query (its body, its sibling
    CTEs, and WITH clauses nested deeper, already hoisted) is renamed to it, and the
    definitions join the statement's CTE scope, where the Relation Resolver finds
    them like any other. A reference outside this query keeps its name, so it still
    reaches the outer CTE or dataset it meant. The Scan's alias is left as written.
    """
    from opteryx.planner.relation_resolver import iter_plan_forest

    hoisted = plan_context.nested_ctes
    already_hoisted = len(hoisted)
    ctes = extract_ctes(with_clause, plan_context=plan_context)
    plan = plan_query({**query, "with": None}, plan_context=plan_context)

    scoped_names = {name: f"$with-{random_string(8)}-{name}" for name in ctes}
    in_scope = [plan, *list(hoisted.values())[already_hoisted:]]
    for definition in ctes.values():
        if isinstance(definition, RecursiveCteDefinition):
            in_scope.extend((definition.anchor, definition.term))
        else:
            in_scope.append(definition)
    for member in in_scope:
        for sub_plan in iter_plan_forest(member):
            for _nid, node in sub_plan.nodes(True):
                if node.node_type == LogicalPlanStepType.Scan and node.relation in scoped_names:
                    node.relation = scoped_names[node.relation]

    for name, definition in ctes.items():
        hoisted[scoped_names[name]] = definition
    return plan


def extract_value(clause, *, plan_context):
    if len(clause) == 1:
        return logical_planner_builders.build(clause[0], plan_context=plan_context)
    return [logical_planner_builders.build(token, plan_context=plan_context) for token in clause]


def extract_variable(clause):
    if len(clause) == 1:
        return clause[0]["Identifier"]["value"]
    return [token["Identifier"]["value"] for token in clause]


def extract_simple_filter(filters, identifier: str = "Name", *, plan_context):
    if "Like" in filters:
        left = LogicalColumn(node_type=NodeType.IDENTIFIER, source_column=identifier, arena=plan_context.expressions)
        right = Literal(
            type=_plt.VARCHAR, value=filters["Like"].encode("utf-8"), arena=plan_context.expressions
        )
        root = Comparison(
            value="ILike",  # we're case insensitive for SHOW filters
            left=left,
            right=right,
            arena=plan_context.expressions,
        )
        return root
    if "Where" in filters:
        root = logical_planner_builders.build(filters["Where"], plan_context=plan_context)
        return root


def _table_name(branch):
    keys = ("Table", "Derived")
    for key in keys:
        if key in branch["relation"]:
            break
    if branch["relation"][key]["alias"]:
        return branch["relation"][key]["alias"]["name"]["value"]
    return ".".join(part["Identifier"]["value"] for part in branch["relation"][key]["name"])


def _strip_on_nesting(node):
    """`_strip_outer_nesting` for a JOIN's ON, whose conjuncts are each a condition of
    their own: `(a = b) AND (c = d)` is `a = b AND c = d`. An OR below an AND keeps its
    parentheses, which its rendering needs.
    """
    node = _strip_outer_nesting(node)
    if node.node_type == NodeType.AND:
        left = _strip_on_nesting(node.left)
        if left.node_type != NodeType.OR:
            node.left = left
        right = _strip_on_nesting(node.right)
        if right.node_type != NodeType.OR:
            node.right = right
    return node


def _strip_outer_nesting(node):
    """Drop redundant `NESTED` wrappers from the OUTERMOST node of a clause expression.

    Parentheses parse to a `NESTED` wrapper, and that wrapper is part of the
    expression's rendering — which IS its identity (the binder resolves an
    expression by looking its rendering up in the schemas). So `(id + 1)` and
    `id + 1` were two different columns, and `SELECT (id + 1) AS u ... GROUP BY
    id + 1` planned an aggregate emitting one identity under a projection asking
    for the other; the compiler then tried to recompute the projection from `id`,
    which the aggregate no longer carries.

    Strip only at the TOP. Inside an expression the wrapper is load-bearing:
    `BINARY_OPERATOR` renders without parentheses of its own, so `(id + 2) * 3`
    and `id + (2 * 3)` are told apart by nothing else, and collapsing them onto
    one identity is a wrong answer, not a naming wrinkle. At the top of a clause
    expression there is no enclosing operator, so the parentheses cannot be
    disambiguating anything and dropping them is provably meaning-preserving.

    This must happen BEFORE binding. Doing it afterwards — as the optimizer does
    for ORDER BY and GROUP BY in constant_folding.py — is too late: both nodes
    have already been minted their own separate identities, which is the divergence
    itself.

    The alias rides down onto the centre, because the binder names a projection
    from the outermost node.

    Applied at every clause top: SELECT, WHERE, GROUP BY, HAVING, QUALIFY,
    ORDER BY, DISTINCT ON, JOIN ON / ASOF, and a window's PARTITION BY and
    ORDER BY. Uniformly, not only where a break was observed — a clause that
    tolerates the wrapper today does so by accident of what its consumers happen
    to look through, and each one that does not was its own distinct failure:
    ORDER BY raised the compiler KeyError, a window's PARTITION BY raised
    `'NoneType' object has no attribute 'lower'`, and `JOIN ... ON (a = b)`
    reported "INNER JOIN has no valid conditions, did you mean CROSS JOIN?".
    """
    if not is_expression(node):
        return node
    while node.node_type == NodeType.NESTED and node.centre is not None:
        centre = node.centre
        if node.alias and not centre.alias:
            centre.alias = node.alias
        node = centre
    return node


def _expand_grouping_elements(elements: list):
    """Lower a GROUP BY list containing grouping constructs into `(keys, grouping_sets)`.

    `keys` is the flat, de-duplicated list of key expressions in first-appearance order —
    exactly the shape a plain GROUP BY produces, so everything downstream of here treats
    it identically. `grouping_sets` is a list of index tuples into `keys`, one per set;
    a key whose index is absent from a set is NULL for that set's rows.

    The GROUP BY list is a sequence of grouping ELEMENTS combined by CROSS PRODUCT — the
    standard's rule, and the reason `GROUP BY a, ROLLUP(b, c)` means
    `(a,b,c), (a,b), (a)` rather than anything simpler. A plain expression is the element
    that denotes exactly one set (itself), which is why a GROUP BY with no construct in
    it falls out of the same code as a single set over all its keys.

    De-duplication is by rendered expression, qualifiers included (`t.k` and `u.k` are
    two columns), so `ROLLUP(a, a)` collapses to one key column with the sets still
    distinct by depth. Two spellings of one column (`k`, `t.k`) are collapsed by the binder.
    """
    key_positions: dict = {}
    keys: list = []

    def _position(expr):
        rendered = format_expression(expr, qualify=True).lower()
        if rendered not in key_positions:
            key_positions[rendered] = len(keys)
            keys.append(expr)
        return key_positions[rendered]

    # Each element contributes its list of alternative sets; the running product is the
    # concatenation of one alternative from each element, in element order.
    combined: list = [[]]
    for element in elements:
        if isinstance(element, logical_planner_builders.GroupingConstruct):
            alternatives = element.grouping_sets()
        else:
            alternatives = [[element]]
        combined = [prefix + alternative for prefix in combined for alternative in alternatives]

    # Positions, not expressions: the aggregate masks key COLUMNS, and two spellings that
    # render the same are one column. Repeats WITHIN a set collapse — grouping by `a`
    # twice is grouping by `a` once — but DUPLICATE SETS are kept. `ROLLUP(a, a)` denotes
    # `(a,a), (a), ()`, whose first two sets group identically yet are still two sets, and
    # the standard says each set contributes its own rows. Collapsing them dropped three
    # rows of a seven-row answer.
    grouping_sets = [
        tuple(dict.fromkeys(_position(expr) for expr in one_set)) for one_set in combined
    ]

    return keys, grouping_sets


def _refuse_aggregates_before_grouping(condition: Expression, clause: str = "**WHERE**") -> None:
    """Refuse an aggregate or window function written in a WHERE or ON condition.

    Both run before grouping and before windows are computed, so neither has a
    value there. Left in place they reach the compiler, which fails with an
    internal error. A subquery's own aggregates are not visited.
    """
    for node in get_all_nodes_of_type(condition, select_nodes=(NodeType.AGGREGATOR,)):
        if node.over is not None:
            raise UnsupportedSyntaxError(
                f"`{node.value}` is a window function, which cannot be used in {clause} - "
                f"rows are filtered before windows are computed. Move the condition to "
                f"**QUALIFY**, for example `QUALIFY ROW_NUMBER() OVER (ORDER BY id) = 1`."
            )
        raise UnsupportedSyntaxError(
            f"`{format_expression(node)}` is an aggregate with no per-row value, so it cannot "
            f"be used in {clause} - rows are filtered before they are grouped. To filter groups, "
            f"use **HAVING** after **GROUP BY**; to compare each row with a total, use a "
            f"subquery, for example `WHERE id = (SELECT MAX(id) FROM ...)`."
        )


def _validate_where_clause_expression(
    node: Expression,
    clause_label: str = "WHERE clause",
    example_prefix: str = "WHERE ",
    *,
    under_not: bool = False,
) -> None:
    """Validate that a WHERE clause (or JOIN ON condition) is a boolean VALUE
    EXPRESSION.

    RULING 2026-08-10 (architect). "Is this boolean?" is a TYPE question, and it is
    NOT answered here — `binder/filter.py::visit_filter` answers it against real bound
    types and names the offender ("condition `arr_int[0]` returns INTEGER instead of
    BOOLEAN"). This function answers only the SHAPE question: is this the kind of
    expression that can carry a predicate at all? Splitting it that way is what makes
    the answer independent of which node kind produced the boolean — before the split,
    `WHERE IIF(c, TRUE, FALSE)` was admitted and the identical `WHERE (CASE WHEN c THEN
    TRUE ELSE FALSE END)` was refused, which is the one answer that cannot be explained
    to a user.

    Admitted: every VALUE EXPRESSION — comparisons, IS-forms, AND/OR/XOR/NOT,
    functions, binary/unary operators, CASE, CAST, and `->`/`->>`/`[i]` extraction.
    A CASE is admitted on its own merits: used as a switch it is a multi-branch form
    with no comparison spelling, and the optimizer already treats single-branch CASE
    and IIF as one expression (predicate_rewriter's CASE -> IIF rewrite).

    Refused, each for its OWN reason and with its own message:

    - Bare LITERAL — a bare-literal conjunct (`ON a.x = b.y AND FALSE`) has no column
      to key a join on and no column for a Filter step to reference, so predicate
      pushdown has nowhere to route it and would silently drop it between planning and
      execution. Also very nearly always a typo.
    - Bare IDENTIFIER — `WHERE some_column` is nearly always a typo for a comparison.
      This is a deliberate dialect deviation from SQL's boolean-column rule, and it is
      about TYPOS, not about booleans: it is why admitting CASE alongside it is
      consistent rather than contradictory (a CASE is not a plausible slip).
    - AGGREGATOR / SUBQUERY — not value expressions in this position. An aggregate
      belongs in HAVING; a bare subquery needs an operator to say how to compare it.

    `under_not` only picks the remedy shown for a bare column: under a NOT the clause
    is not bare, so suggesting `WHERE col = value` would misdirect.
    """
    if node is None:
        return

    node_type = node.node_type

    # Allowed: comparison operators and boolean functions
    if node_type == NodeType.COMPARISON_OPERATOR:
        return
    if node_type == NodeType.FUNCTION:
        # Function result validity checked at evaluation time
        return

    # Allowed: IS TRUE/FALSE/NULL
    if node_type == NodeType.UNARY_OPERATOR and (
        node.value
        in (
            "IsTrue",
            "IsNotTrue",
            "IsFalse",
            "IsNotFalse",
            "IsNull",
            "IsNotNull",
        )
        # IS [NOT] JSON is likewise a boolean test over one operand.
        or node.value in logical_planner_builders.IS_JSON_OPERATORS
    ):
        return

    # Allowed: logical operators applied to valid expressions
    if node_type in (NodeType.AND, NodeType.OR, NodeType.XOR):
        _validate_where_clause_expression(node.left, clause_label, example_prefix)
        _validate_where_clause_expression(node.right, clause_label, example_prefix)
        return

    # NOT is allowed if applied to a valid boolean expression
    if node_type == NodeType.NOT:
        _validate_where_clause_expression(
            node.centre, clause_label, example_prefix, under_not=True
        )
        return

    # Allowed: nested expressions
    if node_type == NodeType.NESTED:
        _validate_where_clause_expression(
            node.centre, clause_label, example_prefix, under_not=under_not
        )
        return

    # Binary/unary operators that might return boolean (like LIKE)
    if node_type == NodeType.BINARY_OPERATOR:
        # These are validated at evaluation time
        return
    if node_type == NodeType.UNARY_OPERATOR:
        # Unary operators like NOT on columns (validated at evaluation)
        return

    # Allowed: the remaining VALUE EXPRESSIONS. None of these is a plausible typo and
    # each has a bound type, so the boolean question is the binder's to answer — see
    # the RULING above. CASE reaches execution as a c-native draken_if_then_else chain
    # (compiler._rewrite_case), whose BOOLEAN result is flagged BC_RESULT_WRAP_AS_BOOL
    # and so satisfies the filter's bool-mask contract.
    if node_type in (NodeType.CASE, NodeType.CAST, NodeType.EXTRACTION_OPERATOR):
        return

    # Disallowed: bare literals
    if node_type == NodeType.LITERAL:
        raise UnsupportedSyntaxError(
            compose(
                f"{clause_label} cannot be a bare literal ({md_code(node.value)})",
                f"Compare something instead, for example "
                f"{md_code(f'{example_prefix}column = value')} or "
                f"{md_code(f'{example_prefix}column IS TRUE')}",
            )
        )

    # Disallowed: bare identifiers (column names without comparison)
    if node_type == NodeType.IDENTIFIER:
        # Under a NOT the clause is not bare, so `WHERE col = value` is not the
        # remedy — it would misdirect the reader to a shape they did not write.
        if under_not:
            raise UnsupportedSyntaxError(
                compose(
                    f"{clause_label} cannot filter on a bare column name "
                    f"({md_column(node.value)}) — negating it does not make it a test",
                    f"Test it explicitly, for example "
                    f"{md_code(f'{example_prefix}{node.value} IS FALSE')} or "
                    f"{md_code(f'{example_prefix}{node.value} != value')}",
                )
            )
        raise UnsupportedSyntaxError(
            compose(
                f"{clause_label} cannot be a bare column name ({md_column(node.value)})",
                f"Say what to compare it to, for example "
                f"{md_code(f'{example_prefix}{node.value} = value')} or "
                f"{md_code(f'{example_prefix}{node.value} IS TRUE')}",
            )
        )

    # Disallowed: an aggregate is not a row-level test — it belongs in HAVING.
    if node_type == NodeType.AGGREGATOR:
        raise UnsupportedSyntaxError(
            compose(
                f"{clause_label} cannot contain the aggregate {md_code(node.value)}",
                f"{clause_label} tests one row at a time, so it cannot see a group. "
                f"Filter groups with {md_code('HAVING')} instead",
            )
        )

    # WILDCARD gets no arm here: the parser refuses `*` in a WHERE/ON position
    # before this function is reached (every spelling — bare, qualified, under a
    # NOT, inside an AND — is a QueryParseError), so an arm for it would be dead.

    # Disallowed: a subquery in this position needs an operator to say how to compare.
    if node_type == NodeType.SUBQUERY:
        raise UnsupportedSyntaxError(
            compose(
                f"{clause_label} cannot be a bare subquery",
                f"Say how to compare it, for example "
                f"{md_code(f'{example_prefix}column IN (SELECT ...)')} or "
                f"{md_code(f'{example_prefix}EXISTS (SELECT ...)')}",
            )
        )

    # Any other node type in WHERE/ON is unsupported. Reaching here means a node kind
    # that is not a value expression at all — name the rule, not the node.
    raise UnsupportedSyntaxError(
        compose(
            f"{clause_label} must be an expression that is true or false for each row",
            f"{md_code(format_expression(node))} is not a value that can be tested. Use "
            f"a comparison, an {md_code('IS')} test, or an expression that returns a "
            f"boolean",
        )
    )


def _find_base_scan(plan: LogicalPlan) -> "PlanStep":
    """Refuse a window with no base table, or with more than one, while the clause that
    wrote it is still in hand.

    Validation only — the returned Scan is discarded. The rewriter copies the whole
    sub-plan below the Window node instead (window_to_join._rewrite_one_window), which is
    the window's real input, WHERE included.

    This runs at LOGICAL PLANNING time, before the Relation Resolver expands CTEs and
    views, so it counts a CTE reference as the one Scan it is at this point. A derived
    table is one relation too, however many tables its body joins: the walk from the
    plan's head stops at the first relation on every path and never looks inside
    a Subquery, which is the same boundary `window_to_join._source_relation` draws after
    resolution. Counting every Scan in the plan refused a derived table the identical
    body written as a CTE was allowed.
    """
    scans = []
    pending = [plan.exit_point()]
    while pending:
        nid = pending.pop()
        node = plan[nid]
        if node.node_type in (
            LogicalPlanStepType.Scan,
            LogicalPlanStepType.Subquery,
            LogicalPlanStepType.FunctionDataset,  # VALUES, GENERATE_SERIES, ...
        ):
            scans.append(node)
            continue
        pending.extend(producer for producer, _, _ in plan.ingoing_edges(nid))
    if not scans:
        raise UnsupportedSyntaxError(
            "Window functions require a base table — cannot be used without a **FROM** clause. Add a **FROM** clause naming the relation the window should run over."
        )
    if len(scans) > 1:
        raise UnsupportedSyntaxError(
            "Window functions over multiple joined tables are not yet supported. Compute the window in a subquery over a single relation, then join to that result."
        )
    return scans[0]


def _enclosing_aggregator(tree, target, nearest=None):
    """The aggregate or window call `target` is written INSIDE, or None.

    Two shapes are forbidden by the standard and both arrive here, told apart by
    whether the returned node carries an `over`:

    * `SUM(COUNT(*) OVER ())` - an aggregate's argument cannot contain a window;
    * `SUM(COUNT(*) OVER ()) OVER ()` - window calls cannot be nested.

    Both were made reachable by the window hoist: the inner window is lifted out
    and the enclosing call is left over its output column, which is a plan the
    engine can build. They are refused rather than planned.

    Ancestry, not co-occurrence, is what separates these from the window-BESIDE-
    aggregate case (`SELECT COUNT(*), COUNT(*) OVER ()`), which is a different
    arrangement with the opposite remedy - so this walks for a strict ancestor
    rather than asking whether both are present.

    The NEAREST enclosing call is returned, not the outermost: it is the call that
    directly holds the window and therefore the one that cannot hold it. In
    `SUM(SUM(COUNT(*) OVER ()) OVER ()) OVER ()` the middle window is the honest
    complaint, and it renders without having to splice two levels at once.
    Matching is by IDENTITY, for the reason `_replace_node` matches that way.

    Ranking functions need no special handling: they take no arguments, so one can
    never BE an ancestor - which is also why the outer half of an argument nesting
    is always an aggregate window.

    Call this before the hoist mutates anything. The aggregate-window branch clears
    `over` on the nodes it processes, which would make an already-hoisted window
    look like a plain aggregate to a later window in the same expression.
    """
    if tree is None:
        return None
    if tree is target:
        return nearest
    if tree.node_type == NodeType.AGGREGATOR:
        nearest = tree

    for _child in tree.children():
        found = _enclosing_aggregator(_child, target, nearest)
        if found is not None:
            return found
    return None


def _rendered_window(window, *, plan_context) -> str:
    """A window's display form, rendered from its own OVER spec.

    The loop below renders the same thing from the spec nodes it has already built
    (`_window_display_name`); this builds them itself, because the refusals that
    need it fire BEFORE the loop reaches the window - refusing on the pristine tree
    is the whole point (see `_enclosing_aggregator`). Only refusal paths call it, so
    the duplicate build costs nothing on a statement that runs.

    A malformed spec is rendered, not validated: a nested `ROW_NUMBER() OVER ()` is
    named as written and refused for the nesting, which is the structural problem -
    adding the ORDER BY it is missing would not make it legal.

    Windows nested inside this one are rendered too, recursively. `format_expression`
    sees no OVER anywhere - the spec is the parser's dict, not a child node - so
    without this a doubly-nested window rendered as `SUM(COUNT(*)) OVER ()`, which is
    not what the caller wrote and is not even the same statement. Substituting mutates
    the subtree, which is sound only because every caller raises.
    """
    if window.alias:
        return window.alias
    for _nested in get_all_nodes_of_type(window, select_nodes=(NodeType.AGGREGATOR,)):
        if _nested is window or _nested.over is None:
            continue
        _nested_display = _rendered_window(_nested, plan_context=plan_context)
        _nested_ref = LogicalColumn(node_type=NodeType.IDENTIFIER, source_column=_nested_display, arena=plan_context.expressions)
        _nested_ref.query_column = _nested_display
        _replace_node(window, _nested, _nested_ref)
    _partition_by, _order_by = _window_spec_nodes(window.over, plan_context=plan_context)
    return _window_display_name(window, _partition_by, _order_by)


def _refuse_nested_window(tree, window, *, plan_context) -> None:
    """Refuse a window written inside an aggregate's or another window's argument.

    Both halves are named as the CALLER wrote them. That is the whole reason this
    refuses here instead of letting the window-beside-aggregate guard downstream
    catch it: by then the window has been hoisted, and `format_expression` renders
    the enclosing call around the minted `$win_<random>` join key - a column the
    caller never wrote, different on every execution. `format_expression` has no
    OVER to render either (the spec lives on the parser's dict), so the window is
    swapped for a column carrying its display form and the enclosing call rendered
    around that. The swap mutates in place, which is sound ONLY because this raises
    on the next statement: nothing downstream ever sees the tree.
    """
    _enclosing = _enclosing_aggregator(tree, window)
    if _enclosing is None:
        return

    _window_display = _rendered_window(window, plan_context=plan_context)
    _display_ref = LogicalColumn(node_type=NodeType.IDENTIFIER, source_column=_window_display, arena=plan_context.expressions)
    _display_ref.query_column = _window_display
    _replace_node(_enclosing, window, _display_ref)

    if _enclosing.over is None:
        raise UnsupportedSyntaxError(
            compose(
                f"Window function {md_code(_window_display)} cannot appear inside the "
                f"aggregate {md_code(format_expression(_enclosing))}",
                "The window produces one value per row and the aggregate collapses "
                "them, so the window cannot be computed over the aggregated result",
                "Compute the window in a subquery and aggregate its result",
            )
        )

    # Window inside a window. Chaining the two across a subquery is the rewrite, and it
    # is advised unconditionally: it used to be offered only when the inner window was a
    # ranking one, because an aggregate window over a subquery computing an aggregate
    # window died with "an aggregate Window node was left below a window chain" — that
    # was a plan-rewrite ordering defect, since fixed (window_to_join
    # `_innermost_chain_first`), and all four combinations run.
    raise UnsupportedSyntaxError(
        compose(
            f"Window function {md_code(_window_display)} cannot appear inside the window "
            f"function {md_code(_rendered_window(_enclosing, plan_context=plan_context))}",
            "Window functions cannot be nested — each is computed over the rows of its "
            "own window, so neither can be the input to the other",
            "Compute the inner window in a subquery and apply the outer window to its result",
        )
    )


def _refuse_window_in_window_spec(spec_nodes: list, clause: str, *, plan_context) -> None:
    """Refuse a window function written in a PARTITION BY or a window's ORDER BY.

    The other half of "window functions cannot be nested", and it is invisible to
    `_refuse_nested_window`: the spec is not part of the expression tree, it is the
    parser's `over` dict hanging off the node, so a window in it is reached by no
    walk of the projection. It arrived at the binder as a bare function call and was
    reported as a MISSING COLUMN — "Column *COUNT* cannot be found" for
    `OVER (PARTITION BY COUNT(*) OVER ())`, which names something the caller did not
    write and points them at a table that was never the problem.

    Called with the spec nodes already built, which is the first point at which the
    nested window exists as a node; `build` carries its `over` through, so the same
    test identifies it.
    """
    for _spec_node in spec_nodes:
        for _node in get_all_nodes_of_type(_spec_node, select_nodes=(NodeType.AGGREGATOR,)):
            if _node.over is None:
                continue
            raise UnsupportedSyntaxError(
                compose(
                    f"Window function {md_code(_rendered_window(_node, plan_context=plan_context))} cannot appear in "
                    f"the {md_syntax(clause)} of an {md_syntax('over')} (...) clause",
                    "Window functions cannot be nested — the window spec is computed "
                    "before the window it defines",
                    f"Compute the inner window in a subquery and {clause.lower()} its result",
                )
            )


def _window_name(identifier: dict) -> str:
    """The written form of a window name, from the parser's identifier."""
    return identifier["value"]


def _lookup_named_window(identifier: dict, definitions: dict):
    """The WINDOW clause definition `identifier` refers to.

    Window names are matched case-insensitively, as identifiers are everywhere else
    in the engine (see `ColumnNotFoundError` on why casing is never the cause).
    """
    written = _window_name(identifier)
    definition = definitions.get(written.lower())
    if definition is None:
        raise SqlError(
            compose(
                f"Window {md_column(written)} is not defined",
                did_you_mean(
                    suggest_alternative(written, [_written for _written, _ in definitions.values()])
                ),
                f"Define it in a {md_syntax('window')} clause, for example "
                f"{md_code(f'WINDOW {written} AS (PARTITION BY column)')}, or write the "
                f"specification inline in the {md_syntax('over')} clause",
            )
        )
    return definition[1]


def _extend_named_window(identifier: dict, spec: dict, definitions: dict) -> dict:
    """Resolve `OVER (w ...)` — a named window extended by an inline specification.

    Standard SQL calls this inherit-and-extend and it is deliberately one-way: the
    referencing specification may ADD an ORDER BY and a frame to what the named window
    supplies, and may not replace anything it already has. The three refusals below are
    exactly the cases where a replacement was asked for.

    Until this existed the `window_name` on an inline spec was read by nothing, so
    `SUM(mass) OVER (w)` computed an unpartitioned window: nine rows carrying one global
    total, with the PARTITION BY the caller wrote in the WINDOW clause discarded. That
    was the worse half of the named-window defect — a bare `OVER w` at least collapsed
    the row count, this one kept the shape and changed only the values.
    """
    base = _lookup_named_window(identifier, definitions)
    written = _window_name(identifier)

    if spec["partition_by"]:
        raise UnsupportedSyntaxError(
            compose(
                f"Cannot override the {md_syntax('partition by')} of window "
                f"{md_column(written)}",
                "A named window is inherited and extended, not replaced — the "
                "referencing specification may only add an ORDER BY and a frame",
                f"Write the specification inline as {md_code('OVER (PARTITION BY ...)')}, "
                f"or define a second window in the {md_syntax('window')} clause",
            )
        )
    if base["order_by"] and spec["order_by"]:
        raise UnsupportedSyntaxError(
            compose(
                f"Cannot override the {md_syntax('order by')} of window "
                f"{md_column(written)}",
                "A named window is inherited and extended, not replaced — an ORDER BY "
                "can only be added to a named window that does not already have one",
                f"Write the specification inline as {md_code('OVER (PARTITION BY ... ORDER BY ...)')}, "
                f"or define a second window in the {md_syntax('window')} clause",
            )
        )
    if base["window_frame"] is not None:
        raise UnsupportedSyntaxError(
            compose(
                f"Window {md_column(written)} cannot be extended because it has a frame",
                "A frame is the last thing a window specification can gain, so a window "
                "that already has one has nothing left to inherit and extend",
                f"Reference it whole as {md_code(f'OVER {written}')}, or define a second "
                f"window in the {md_syntax('window')} clause",
            )
        )

    return {
        "window_name": None,
        "partition_by": base["partition_by"],
        "order_by": base["order_by"] or spec["order_by"],
        "window_frame": spec["window_frame"],
    }


def _named_window_definitions(select_branch: dict) -> dict:
    """The statement's WINDOW clause, resolved to a name -> specification map.

    A definition may itself extend an earlier one (`WINDOW w AS (PARTITION BY x), v AS
    (w ORDER BY y)`), so definitions are resolved in the order they were written and each
    sees only the ones before it. That ordering is the whole cycle guard: a definition
    cannot name itself or anything later, so a chain cannot close.
    """
    definitions: dict = {}
    for _identifier, _spec in select_branch.get("named_window") or []:
        written = _window_name(_identifier)
        key = written.lower()
        if key in definitions:
            raise SqlError(
                compose(
                    f"Window {md_column(written)} is defined more than once",
                    f"Each name in a {md_syntax('window')} clause defines one window",
                    "Give the second window a different name",
                )
            )
        spec = _spec["WindowSpec"]
        if spec["window_name"] is not None:
            spec = _extend_named_window(spec["window_name"], spec, definitions)
        definitions[key] = (written, spec)
    return definitions


def _resolved_over(over, definitions: dict):
    """One `over` value, with any reference to a named window substituted out.

    Everything downstream — the ranking/navigation refusals, the framed-aggregate
    restriction, `_window_spec_nodes`, `_build_window_frame` — reads the parser's inline
    spec dict. Rather than teach each of them a second spelling, the named spelling stops
    existing here: by the time the projection is built there are only inline specs, so
    every rule already enforced for one applies unchanged to the other.

    The two references are not the same thing. `OVER w` uses the named window WHOLE, so
    it takes the definition verbatim — a frame on it included. `OVER (w ...)` extends it,
    which is what `_extend_named_window` constrains.
    """
    if not isinstance(over, dict):
        return over
    if "NamedWindow" in over:
        return {"WindowSpec": _lookup_named_window(over["NamedWindow"], definitions)}
    if "WindowSpec" in over:
        spec = over["WindowSpec"]
        if spec["window_name"] is not None:
            return {
                "WindowSpec": _extend_named_window(spec["window_name"], spec, definitions)
            }
    return over


def _substitute_named_windows(branch, definitions: dict) -> None:
    """Rewrite every `over` in one query block, in place.

    Walks the raw AST rather than the built nodes because that is the only place the
    named spelling exists: `logical_planner_builders` carries an `over` onto the node
    only when it is an inline `WindowSpec`, and a `NamedWindow` was dropped there
    silently. Doing it on the AST also reaches every clause at once — projection,
    QUALIFY, HAVING and the statement's ORDER BY are all built from this branch.

    A nested `Select` or `Query` is a query block of its own and carries its own WINDOW
    clause scope, so the walk stops at one rather than resolving an inner reference
    against the outer statement's definitions. Its own call to `inner_query_planner`
    resolves it.
    """
    # The parsed AST is plain dicts and lists around scalars; most of its nodes are
    # scalars, so only a container is stepped into (no call per scalar).
    if type(branch) is list:
        for item in branch:
            kind = type(item)
            if kind is dict or kind is list:
                _substitute_named_windows(item, definitions)
        return
    if type(branch) is not dict:
        return
    # Only existing keys are re-assigned, which a dict allows while it is iterated.
    for key, value in branch.items():
        kind = type(value)
        if kind is dict:
            if key == "Select" or key == "Query":
                continue
            if key == "over":
                branch[key] = _resolved_over(value, definitions)
                continue
            _substitute_named_windows(value, definitions)
        elif kind is list:
            if key == "Select" or key == "Query":
                continue
            _substitute_named_windows(value, definitions)


def _resolve_named_windows(ast_branch: dict) -> None:
    """Resolve the query block's WINDOW clause into the windows that reference it.

    Runs before anything is built. A named window that reached the hoist unresolved did
    not look like a window at all — `over` was never set — so `SUM(mass) OVER w` was
    planned as an ordinary aggregate and nine rows collapsed to one global total, with no
    error and no trace of the PARTITION BY the caller wrote.
    """
    definitions = _named_window_definitions(ast_branch["Select"])
    for key, value in ast_branch.items():
        if key == "Select":
            for _clause, _value in value.items():
                _substitute_named_windows(_value, definitions)
        else:
            _substitute_named_windows(value, definitions)


def _refuse_window_in_having(having, *, plan_context) -> None:
    """Refuse a window function written in HAVING.

    Standard SQL does not allow one there, and the reason is the evaluation order it
    fixes: HAVING filters GROUPS, and window functions are computed AFTER grouping and
    its filter. A window in HAVING asks to filter on a value that does not exist yet, so
    there is no semantics to implement — refusing is the fix, not a gap.

    It had no guard because the hoist walks the PROJECTION (and the windows QUALIFY
    borrows into it), and HAVING is neither. Its aggregates are collected straight into
    `_aggregates` further down, and nothing on that path reads `over` — so the spec was
    DISCARDED and the window silently became a plain aggregate:
    `SELECT COUNT(*) FROM $planets HAVING COUNT(*) OVER () > 100` computed `COUNT(*)`,
    compared 9 > 100, and returned no rows. No error, and an answer that looks right.
    A GROUP BY beside it did not help — that combination is refused everywhere else, but
    the guard for it never saw HAVING either.

    Called with the HAVING tree freshly built, which is while `over` is still on the node.

    A ranking function is caught whether or not it carries an OVER: it is window-only
    wherever it is written, and a bare `RANK()` in HAVING was reported as
    "the aggregate function ROW_NUMBER is not supported", which names it as the one thing
    it is not. It is rendered as WRITTEN — with its spec if it has one, bare if it does
    not — rather than being given an `OVER ()` the caller did not type.
    """
    for _node in get_all_nodes_of_type(having, select_nodes=(NodeType.AGGREGATOR,)):
        _is_window = _node.over is not None
        if not _is_window and _node.value not in _RANKING_FUNCTIONS:
            continue
        _display = _rendered_window(_node, plan_context=plan_context) if _is_window else format_expression(_node)
        raise UnsupportedSyntaxError(
            compose(
                f"Window function {md_code(_display)} cannot appear in {md_syntax('having')}",
                f"{md_syntax('having')} filters groups, and window functions are computed "
                "after grouping — so the window's value does not exist yet when the filter "
                "runs",
                f"Filter on a window function's output with {md_syntax('qualify')}",
            )
        )


def _refuse_window_group_key(key, window_outputs: set, position: int = 0, *, plan_context) -> None:
    """Refuse a window function used as a GROUP BY key.

    Standard SQL does not allow one, for the same evaluation-order reason HAVING does
    not (`_refuse_window_in_having` above): grouping happens FIRST and window functions
    are computed over the grouped result, so a window's value does not exist yet when
    the grouping runs. There is no semantics to implement — refusing is the fix, not a
    gap. DuckDB refuses it too, as "GROUP BY clause cannot contain window functions".

    The message it replaces named the wrong thing entirely. `GROUP BY <window>` fell
    through to the window-over-grouped-result lowering, which rebased the window's own
    ORDER BY over the grouped rows, found that column was not a group key, and reported
    the STANDARD's other rule:

        SELECT NTILE(4) OVER (ORDER BY gravity) AS decile, COUNT(*)
        FROM $planets GROUP BY decile
        -> Column 'gravity' must appear in the `GROUP BY` clause ...

    `gravity` is not what the caller got wrong, adding it to the GROUP BY does not help,
    and the advice to wrap it in `MIN()` produces a different query. This is the same
    defect ORDER BY had before the hoist covered it (see the note at the ORDER BY hoist,
    which was refused with "Column 'name' must appear in the `GROUP BY` clause" for the
    same reason); GROUP BY was the remaining clause without a guard.

    Two shapes reach here, and both are refused:

    * a window written DIRECTLY in GROUP BY, which is still a raw AGGREGATOR carrying
      its `over` — GROUP BY is not run through `_hoist_windows`, so nothing has
      rewritten it. Without this it reached the compiler as "a GROUP BY key the engine
      could not resolve here", which names nothing.
    * a key that RESOLVED to a window's output, by alias (`GROUP BY decile`) or by
      position (`GROUP BY 1`). The hoist has already replaced the window with an
      identifier reference to its minted output column, so the test is the one
      `_group_by_all_keys` uses for the same question — deliberately the same set and
      the same walk, so the two cannot decide it differently. Walking every identifier
      also catches an EXPRESSION over a window output (`GROUP BY decile + 1`), which is
      no more groupable than the output itself.

    `position` is the 1-based SELECT position when the key came from one, so the message
    can name what the caller actually wrote rather than an alias they never typed.
    """
    def _refuse(display: str, is_reference: bool = False) -> None:
        # A position is named the way the aggregate refusal beside this one names it —
        # `GROUP BY 1` is a spelling the caller can see in their own query, whereas the
        # expression it resolved to may be one they never wrote.
        # Four sentences, written out rather than assembled from fragments. An ALIAS
        # is not itself a window function, it NAMES one, and a position is named the
        # way the aggregate refusal beside this one names it — `GROUP BY 1` is a
        # spelling the caller can see in their own query, whereas the expression it
        # resolved to may be one they never wrote.
        if position and is_reference:
            _what = (
                f"{md_syntax('group by')} position {position} refers to "
                f"{md_code(display)}, a window function's output, in the "
                f"{md_syntax('select')} list"
            )
        elif position:
            _what = (
                f"{md_syntax('group by')} position {position} refers to the window "
                f"function {md_code(display)} in the {md_syntax('select')} list"
            )
        elif is_reference:
            _what = (
                f"{md_code(display)} is a window function's output and cannot be a "
                f"{md_syntax('group by')} key"
            )
        else:
            _what = (
                f"Window function {md_code(display)} cannot be a "
                f"{md_syntax('group by')} key"
            )
        raise UnsupportedSyntaxError(
            compose(
                _what,
                f"{md_syntax('group by')} groups the rows FIRST and a window function is "
                "computed over the grouped result — so the window's value does not exist "
                "yet when the grouping runs",
                f"Compute the window in a subquery and {md_syntax('group by')} its result",
            )
        )

    for _node in get_all_nodes_of_type(key, select_nodes=(NodeType.AGGREGATOR,)):
        _is_window = _node.over is not None
        if not _is_window and _node.value not in _RANKING_FUNCTIONS:
            continue
        # Rendered as WRITTEN — with its spec if it has one, bare if it does not —
        # rather than being given an `OVER ()` the caller did not type.
        _refuse(_rendered_window(_node, plan_context=plan_context) if _is_window else format_expression(_node))

    if not window_outputs:
        return

    for _identifier in get_all_nodes_of_type(key, select_nodes=(NodeType.IDENTIFIER,)):
        if (_identifier.source_column or "") not in window_outputs:
            continue
        # The name the caller WROTE. `source_column` is the minted `$win_` alias for an
        # unaliased window — random per execution, and a column nobody typed.
        _refuse(_identifier.query_column or _identifier.source_column, is_reference=True)


def _replace_node(tree, target, replacement):
    """Swap `target` for `replacement` inside an expression tree, by IDENTITY.

    Matching on identity rather than on value is deliberate: a query may filter on
    two window functions that render identically, and a value-based match would
    rewrite whichever came first for both. It walks every child, the same set
    `get_all_nodes_of_type` walks, so any node that walker can reach, this one can
    rewrite.
    """
    if tree is None:
        return None
    if tree is target:
        return replacement

    tree.map_children(lambda child: _replace_node(child, target, replacement))
    return tree


_FRAME_UNITS_NAMES = {_v: _k for _k, _v in FRAME_UNITS.items()}
_FRAME_BOUND_NAMES = {_v: _k for _k, _v in FRAME_BOUND_KIND.items()}


def _render_frame_bound(kind_code: int, offset: int) -> str:
    _name = _FRAME_BOUND_NAMES[kind_code]
    if _name == "UNBOUNDED_PRECEDING":
        return "UNBOUNDED PRECEDING"
    if _name == "PRECEDING":
        return f"{offset} PRECEDING"
    if _name == "CURRENT_ROW":
        return "CURRENT ROW"
    if _name == "FOLLOWING":
        return f"{offset} FOLLOWING"
    return "UNBOUNDED FOLLOWING"


def _render_frame_clause(frame: tuple) -> str:
    _units, _start_kind, _start_offset, _end_kind, _end_offset = frame
    return (
        f"{_FRAME_UNITS_NAMES[_units]} BETWEEN {_render_frame_bound(_start_kind, _start_offset)} "
        f"AND {_render_frame_bound(_end_kind, _end_offset)}"
    )


def _window_display_name(
    function_node, partition_by: list, window_order_by: list, frame: Optional[tuple] = None
) -> str:
    """The user-facing name of an unaliased window function — what it renders to.

    Every unaliased projection expression is named by its rendering (see the binder's
    `query_column = alias or format_expression(...)`), and a window function is no
    different. It is rendered HERE rather than in `format_expression` because the OVER
    clause only exists as the parser's dict on the node; by the time the plan is built
    the spec has been lifted onto the Window node and `over` is cleared. The spec is
    part of what the column IS — two windows over the same aggregate but different
    partitions (or, for a framed aggregate, different FRAMES) are two different
    columns — so it is rendered too, and is also the dedup key `_hoist_windows` mints
    against: leaving the frame out of it would fold `SUM(x) OVER (... ROWS BETWEEN
    UNBOUNDED PRECEDING AND CURRENT ROW)` and the same aggregate with a different
    frame onto the SAME minted column.

    `partition_by` and `window_order_by` are the already-built nodes, not the parser's
    branches; `window_order_by` is a list of (expression, ascending, nulls_first).
    A window only ever holds the default null placement (`_window_spec_nodes` refuses
    any other), so the placement adds nothing to the name.
    """
    _parts = []
    if partition_by:
        _parts.append("PARTITION BY " + ", ".join(format_expression(pb) for pb in partition_by))
    if window_order_by:
        _parts.append(
            "ORDER BY "
            + ", ".join(
                format_expression(_col) + ("" if _ascending else " DESC")
                for _col, _ascending, _nulls_first in window_order_by
            )
        )
    if frame is not None:
        _parts.append(_render_frame_clause(frame))
    return f"{format_expression(function_node)} OVER ({' '.join(_parts)})"


# The window-function registry (opteryx/operators/window/helpers.py) is the
# source of truth for which functions route down the ranking-window branch.
_RANKING_FUNCTIONS = tuple(WINDOW_FUNCTIONS)


def _window_spec_nodes(over: Optional[dict], *, plan_context) -> Tuple[list, list]:
    """An OVER clause's PARTITION BY and its ORDER BY, built into expression nodes.

    The WINDOW's own ORDER BY is a different thing from the statement-level ORDER BY,
    and the two are built from the same builders — so they are built in one place and
    handed back named apart, rather than by a loop variable that can shadow the other.
    """
    _over = over or {}
    _partition_by = [
        _strip_outer_nesting(logical_planner_builders.build(pb, plan_context=plan_context))
        for pb in _over.get("partition_by", [])
    ]
    for item in _over.get("order_by", []):
        logical_planner_builders.refuse_non_default_nulls(item["options"], "a window's **ORDER BY**")
    _window_order_by = []
    for item in _over.get("order_by", []):
        _ascending = logical_planner_builders.sort_is_ascending(item["options"])
        _window_order_by.append(
            (
                _strip_outer_nesting(logical_planner_builders.build(item["expr"], plan_context=plan_context)),
                _ascending,
                logical_planner_builders.sort_nulls_first(item["options"], _ascending),
            )
        )
    return _partition_by, _window_order_by


_FRAME_BOUND_RANK = {
    "UNBOUNDED_PRECEDING": 0,
    "PRECEDING": 1,
    "CURRENT_ROW": 2,
    "FOLLOWING": 3,
    "UNBOUNDED_FOLLOWING": 4,
}


def _frame_offset_literal(expr_dict, *, plan_context) -> int:
    """A window FRAME's PRECEDING/FOLLOWING offset — a non-negative integer literal,
    the same requirement LAG/LEAD's row offset already enforces (no column reference:
    the frame shape must be known before any row is read)."""
    node = logical_planner_builders.build(expr_dict, plan_context=plan_context)
    offset = node.value if node.node_type == NodeType.LITERAL else None
    if offset is None or isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
        raise UnsupportedSyntaxError(
            "A window **FRAME**'s **PRECEDING**/**FOLLOWING** offset must be a non-negative integer literal."
        )
    return offset


def _parse_frame_bound(bound, *, plan_context) -> Tuple[str, int]:
    """One frame bound (the parser's `start_bound`/`end_bound`) to (kind name, offset)."""
    if bound == "CurrentRow":
        return "CURRENT_ROW", 0
    if isinstance(bound, dict):
        if "Preceding" in bound:
            value = bound["Preceding"]
            return ("UNBOUNDED_PRECEDING", 0) if value is None else ("PRECEDING", _frame_offset_literal(value, plan_context=plan_context))
        if "Following" in bound:
            value = bound["Following"]
            return ("UNBOUNDED_FOLLOWING", 0) if value is None else ("FOLLOWING", _frame_offset_literal(value, plan_context=plan_context))
    raise InvalidInternalStateError(f"unrecognised window frame bound: {bound!r}")


def _build_window_frame(over: dict, has_order_by: bool, *, plan_context) -> Optional[tuple]:
    """A window's FrameSpec as (units, start_kind, start_offset, end_kind, end_offset)
    — engine kind codes (FRAME_UNITS / FRAME_BOUND_KIND, native_window_frame.hpp's
    mirror) — or None when the window has no ORDER BY and therefore no per-row
    ordering to frame: it stays on the whole-partition broadcast-join path
    (window_to_join.py), unchanged from before this function existed.

    A frame clause REQUIRES an ORDER BY — the same rule Postgres/DuckDB enforce for
    an explicit ROWS/RANGE clause, and there is no real query this refuses: a frame
    with no ordering has no "current row" to be relative to. An ORDER BY with NO
    explicit frame gets the standard's default frame, RANGE UNBOUNDED PRECEDING AND
    CURRENT ROW — the shape a bare `SUM(x) OVER (ORDER BY d)` means.
    """
    frame = over.get("window_frame")
    if not has_order_by:
        if frame is not None:
            raise UnsupportedSyntaxError(
                "A window **FRAME** (**ROWS**/**RANGE BETWEEN** ...) requires an **ORDER BY** in its **OVER** (...) clause."
            )
        return None
    if frame is None:
        units, start_kind, start_offset, end_kind, end_offset = (
            "RANGE",
            "UNBOUNDED_PRECEDING",
            0,
            "CURRENT_ROW",
            0,
        )
    else:
        units_name = frame.get("units")
        if units_name not in ("Rows", "Range"):
            raise UnsupportedSyntaxError(
                f"Window **FRAME** unit {md_code(str(units_name))} is not supported. Use **ROWS** or **RANGE**."
            )
        units = "ROWS" if units_name == "Rows" else "RANGE"
        start_kind, start_offset = _parse_frame_bound(frame["start_bound"], plan_context=plan_context)
        end_bound = frame.get("end_bound")
        end_kind, end_offset = ("CURRENT_ROW", 0) if end_bound is None else _parse_frame_bound(end_bound, plan_context=plan_context)
        if units == "RANGE" and (
            start_kind in ("PRECEDING", "FOLLOWING") or end_kind in ("PRECEDING", "FOLLOWING")
        ):
            raise UnsupportedSyntaxError(
                "**RANGE** frames with a numeric **PRECEDING**/**FOLLOWING** offset are not "
                "supported — only **UNBOUNDED PRECEDING**, **CURRENT ROW** and **UNBOUNDED "
                "FOLLOWING**. Use **ROWS** instead."
            )
        start_rank = _FRAME_BOUND_RANK[start_kind]
        end_rank = _FRAME_BOUND_RANK[end_kind]
        inverted = start_rank > end_rank
        if not inverted and start_rank == end_rank == _FRAME_BOUND_RANK["PRECEDING"]:
            inverted = start_offset < end_offset
        if not inverted and start_rank == end_rank == _FRAME_BOUND_RANK["FOLLOWING"]:
            inverted = start_offset > end_offset
        if inverted:
            raise UnsupportedSyntaxError(
                "A window **FRAME**'s start bound cannot come after its end bound."
            )
    return (
        FRAME_UNITS[units],
        FRAME_BOUND_KIND[start_kind],
        start_offset,
        FRAME_BOUND_KIND[end_kind],
        end_offset,
    )


def _hoist_windows(
    item,
    window_specs: list,
    ranking_specs: list,
    minted: dict,
    newly_minted: list,
    *,
    plan_context,
):
    """Lift every window function out of `item`, leaving a reference to its output.

    A window function does not have to BE the item — it can sit inside a larger
    expression (`COUNT(*) OVER (PARTITION BY gravity) + 0`). Every window in the item's
    tree is hoisted out and replaced by a reference to the Window node's output, leaving
    the residual expression to be computed ABOVE the window; a top-level window is the
    degenerate case of the same rewrite, where the window IS the tree and `_replace_node`
    returns the reference.

    Testing only the item itself was a SILENT WRONG ANSWER: a nested window kept `over`
    set, fell through to the aggregate walk, and was computed as a plain aggregate with
    its OVER spec discarded, so `COUNT(*) OVER (PARTITION BY gravity) + 0` collapsed nine
    rows to one global count.

    A ranking function is a candidate even with NO over clause, so the missing-OVER
    refusal fires wherever it is written; a nested `ROW_NUMBER() + 1` used to die with an
    internal IndexError instead.

    `minted` maps a window's canonical rendering to the (internal alias, display name)
    already minted for it, so the SAME window written twice is computed once and every
    reference reads the one column. The case that needs it is a projection window
    repeated in the statement-level ORDER BY: two spellings of one column, which without
    this became two Window outputs and rode a duplicate through the Project.

    Newly minted internal aliases are appended to `newly_minted`. A caller hoisting from a
    clause whose windows are NOT in the SELECT list (QUALIFY, ORDER BY) uses them to keep
    those columns out of a wildcard's expansion.

    Returns the rewritten item.
    """
    # One entry per node OBJECT: a lowering may share a child (NULLIF's IIF(a = b, NULL, a)),
    # and `_replace_node` rewrites every occurrence at once.
    _windows = list(
        {
            id(_node): _node
            for _node in get_all_nodes_of_type(item, select_nodes=(NodeType.AGGREGATOR,))
            if _node.over is not None or _node.value in _RANKING_FUNCTIONS
        }.values()
    )
    if not _windows:
        return item

    # A window written inside another call — an aggregate's argument or another window's
    # — is refused BEFORE anything below mutates. The loop clears `over` on each aggregate
    # window it processes and splices it out of the tree; after either, a second window in
    # the same expression can no longer see what it was written inside, and an
    # already-hoisted window reads as a plain aggregate.
    #
    # A clause that borrows its windows into the projection one at a time (QUALIFY) must
    # ALSO run this over its own predicate, where the enclosing call still is — by the
    # time a borrowed window arrives here it is a bare node with its context left behind.
    for _window in _windows:
        _refuse_nested_window(item, _window, plan_context=plan_context)

    # (reference, minted alias) per hoisted window. The references are built carrying the
    # window's DISPLAY form and re-pointed at their minted aliases once the residual
    # expression has been rendered — see the naming note at the end of this function.
    _hoisted: list = []
    for _window in _windows:
        _over = _window.over
        _user_alias = _window.alias
        _is_ranking = _window.value in _RANKING_FUNCTIONS
        if _is_ranking:
            if _over is None:
                raise UnsupportedSyntaxError(
                    f"{_window.value}() is a window function and requires an **OVER** (...) clause. Add one, for example `ROW_NUMBER() OVER (PARTITION BY column)`."
                )
            if not _over.get("order_by"):
                raise UnsupportedSyntaxError(
                    f"{_window.value}() requires an **ORDER BY** in its **OVER** (...) clause. Add one, for example `OVER (ORDER BY column)`."
                )
            if _over.get("window_frame") is not None:
                raise UnsupportedSyntaxError(
                    "Window frame specifications (**ROWS**/**RANGE BETWEEN**) are not supported "
                    f"for {_window.value}() — ranking and navigation window functions are always "
                    "computed over the whole ordered partition."
                )
        elif (_over.get("order_by") or _over.get("window_frame") is not None) and (
            _window.value not in FRAMED_AGGREGATE_FUNCTIONS
        ):
            raise UnsupportedSyntaxError(
                f"{_window.value}() cannot be used with a window **ORDER BY** or **FRAME** — only "
                f"{', '.join(sorted(FRAMED_AGGREGATE_FUNCTIONS))} support a running/framed window. "
                "Use **PARTITION BY** only, or compute the running aggregate in a subquery."
            )
        _partition_by, _window_order_by = _window_spec_nodes(_over, plan_context=plan_context)
        # A window in the SPEC is invisible to `_refuse_nested_window` — the spec is the
        # parser's dict, not part of the expression tree — so it is tested here, where it
        # has just become nodes.
        _refuse_window_in_window_spec(_partition_by, "PARTITION BY", plan_context=plan_context)
        _refuse_window_in_window_spec([_col for _col, _asc, _nf in _window_order_by], "ORDER BY", plan_context=plan_context)

        # A framed aggregate window's FrameSpec — see `_build_window_frame`. None
        # (including for every ranking/navigation window) means "no ORDER BY, no
        # frame": the whole-partition broadcast-join path, unchanged.
        _frame = None if _is_ranking else _build_window_frame(_over, bool(_window_order_by), plan_context=plan_context)

        # Rendered before anything is mutated — the aggregate path clears `over`, and the
        # spec is part of what the column IS. Deliberately alias-independent, because this
        # is also the dedup key: `w OVER (...)` written in ORDER BY is the same column as
        # `w OVER (...) AS x` written in the SELECT list.
        _canonical = _window_display_name(_window, _partition_by, _window_order_by, _frame)
        _already = minted.get(_canonical)
        if _already is None:
            # Two different names for two different jobs: `_win_alias` is the INTERNAL
            # identity — it names the Window node's output column and the references to it
            # — while `_win_display` is what the caller sees. Collapsing them put the
            # minted `$win_...` in the result (and it is random per execution, so callers
            # could not even rely on it).
            # Never the user's alias: `SUM(id) OVER () AS s` over a relation with a
            # column `s` would make the two indistinguishable.
            _win_alias = f"$win_{random_string(6)}"
            _win_display = _user_alias or _canonical
            if _is_ranking:
                # `parameters` is empty for the ranking three; LAG/LEAD carry
                # (argument expression[, offset literal]) — arity and offset were
                # validated by the builder.
                ranking_specs.append(
                    (_window.value, _partition_by, _window_order_by, _win_alias,
                     list(_window.parameters or []))
                )
            else:
                # `_win_alias` names the aggregate inside the CTE the window rewrite builds
                # (unframed) or the FramedWindow node's output (framed), and the reference
                # to it, so it must be minted and must stay on the window node; only the
                # OUTER reference carries the display name.
                _window.alias = _win_alias
                _window.query_column = _win_alias
                _window.over = None  # clear so it acts as a plain aggregate inside the CTE
                window_specs.append((_window, _partition_by, _window_order_by, _frame))
            minted[_canonical] = (_win_alias, _win_display)
            newly_minted.append(_win_alias)
        else:
            _win_alias, _win_display = _already

        _ref = LogicalColumn(
            node_type=NodeType.IDENTIFIER,
            source_column=_win_display,
            alias=_user_alias,
            arena=plan_context.expressions,
        )
        _ref.query_column = _win_display
        item = _replace_node(item, _window, _ref)
        _hoisted.append((_ref, _win_alias))

    # Naming: an unaliased item is named by its rendering, and the binder honours a
    # `query_column` set here (see `binder.py`). A reference left in place of a hoisted
    # window renders as its MINTED alias, which is random per execution — so the residual
    # expression is rendered while the references still carry the window's display form,
    # and that rendering is pinned as the item's name BEFORE they are re-pointed at the
    # aliases they must resolve against. Order matters: render, then re-point. A top-level
    # window skips the render — the reference already carries the display name as its
    # query_column.
    if item.query_column is None:
        item.query_column = format_expression(item)
    for _ref, _minted_alias in _hoisted:
        _ref.source_column = _minted_alias
    return item


# The relation the aggregate step is presented as when a window is computed OVER the
# grouped result. Minted, never typed.
GROUPED_AGGREGATE_ALIAS_PREFIX = "$grouped-"


def _qualified_name(node):
    """`source.name` for the expressions that carry one (a column reference, a
    function or aggregate call), else None."""
    if node.node_type in _QUALIFIED_NAME_TYPES:
        return node.qualified_name
    return None


_QUALIFIED_NAME_TYPES = frozenset({NodeType.IDENTIFIER, NodeType.FUNCTION, NodeType.AGGREGATOR})


def _source_column(node):
    """The column a column reference names, else None."""
    if node.node_type == NodeType.IDENTIFIER:
        return node.source_column
    return None

# The expression types that record where they were written (`span`).
_SPANNED_NODE_TYPES = frozenset({NodeType.IDENTIFIER, NodeType.FUNCTION, NodeType.AGGREGATOR})


def _outermost_aggregates(tree) -> list:
    """Every aggregate call in `tree` that is NOT written inside another aggregate.

    `get_all_nodes_of_type` returns the nested ones too, and for the aggregate step
    below the grouped result they are the wrong answer: the inner call of
    `SUM(SUM(x))` is the group-level aggregate and the outer one is the window over
    those group results, so registering both would compute `SUM(x)` twice and give
    the second copy no meaning.
    """
    if not is_expression(tree):
        return []
    if tree.node_type == NodeType.AGGREGATOR:
        return [tree]
    found: list = []
    for _child in tree.children():
        found.extend(_outermost_aggregates(_child))
    return found


def _grouped_output_name(node) -> str:
    """The name the grouped result exposes `node` under.

    The grouped rows become a RELATION (a Subquery node, see the lowering in
    `inner_query_planner`), so every group key and every aggregate needs a name the
    expressions above the grouping can address it by.

    That name is the SCHEMA column's, which is not the caller's alias: `visit_project`
    records an `AS` as an extra alias on the schema column rather than renaming it, and
    the boundary (`visit_subquery`) publishes `schema_column.name` and drops the
    aliases. So `SUM(x) AS revenue` is addressed across the boundary as `SUM(x)`, and
    the alias is re-applied ABOVE it — the reference the caller's expression is rewritten
    to carries `AS revenue`, so the output column is still named `revenue`.
    """
    if node.node_type == NodeType.IDENTIFIER:
        return node.source_column
    return format_expression(node)


class _BySpelling:
    """What each rendered expression stands for. Looked up as written first, and then
    ignoring case - noted in `case_folded_matches`, because in a relation holding both
    `Id` and `id` the two are different columns."""

    def __init__(self, plan_context):
        self._exact: dict = {}
        self._folded: dict = {}
        self._matches = plan_context.case_folded_matches

    def add(self, text: str, value) -> None:
        self._exact.setdefault(text, value)
        self._folded.setdefault(text.lower(), (text, value))

    def names(self, text: str) -> bool:
        return text.lower() in self._folded

    def get(self, text: str):
        if text in self._exact:
            return self._exact[text]
        spelled, value = self._folded.get(text.lower(), (None, None))
        if spelled is not None:
            self._matches.add((text, spelled))
        return value


def _grouped_identity(node) -> str:
    """`node` with its qualifiers: a rendering drops them, and `SUM(a.id)` is not `SUM(b.id)`."""
    _identifiers = get_all_nodes_of_type(node, select_nodes=(NodeType.IDENTIFIER,))
    return " ".join([format_expression(node)] + [_i.qualified_name or "" for _i in _identifiers])


def _grouped_name(names, node):
    """The grouped column a computed expression stands for, its qualified spelling first."""
    return names.get(_grouped_identity(node)) or names.get(format_expression(node))


def _grouped_reference_keys(node) -> tuple:
    """The spellings an expression above the grouping may use to name `node`.

    An identifier is indexed by its bare column name as well as by its rendering,
    because the two are not the same string once an alias is involved: `i_class AS c`
    RENDERS as `c` (an identifier renders as its `current_name`) while the GROUP BY
    that named it wrote `i_class`. Indexing only one of them left the other spelling
    unmatched and the column unresolvable above the boundary.
    """
    _keys = [format_expression(node)]
    if node.node_type == NodeType.IDENTIFIER and node.source_column:
        _keys.append(node.source_column)
    return tuple(_keys)


def _refuse_ungrouped_column(column: str, where: str, grouped: bool) -> None:
    """The standard's rule, for a column read above a grouping that did not group by it.

    One wording for every clause that reads the grouped rows. `where` names the place the
    caller wrote the column (`the **ORDER BY** clause`, `a window's **PARTITION BY**`),
    because the column alone does not tell them which mention to fix. `column` is the
    display form the caller wrote, never the minted `$win_` name. Without a GROUP BY the
    aggregate leaves one row, so the remedy is to add one rather than to extend it.
    """
    from opteryx.exceptions import SqlError

    _remedy = "add it to the **GROUP BY** list" if grouped else "add a **GROUP BY** clause naming it"
    raise SqlError(
        f"Column {md_code(column)} in {where} must appear in the **GROUP BY** clause or must "
        f"be part of an aggregate function. Either {_remedy}, or add an aggregation such as "
        f"`MIN({column})`."
    )


def _rebase_over_aggregate(
    tree, names: _BySpelling, skipped: set, passthrough: set, memo: dict, where: str, grouped: bool
):
    """Re-point an expression written over the PRE-aggregation rows at the grouped rows.

    Everything above the grouping — the SELECT list, HAVING, QUALIFY, ORDER BY, and a
    window's own PARTITION BY / ORDER BY / arguments — is written in terms of the
    source columns, but it runs over the grouped result, which is a relation exposing
    one column per group key and one per aggregate. Each group key and each aggregate
    is swapped for a reference to that column; everything else is left alone and
    rebuilt above it, so `SUM(x) * 100 / SUM(SUM(x)) OVER (...)` keeps its arithmetic
    and only its operands move.

    References are UNQUALIFIED on purpose. The window rewrite copies the window's
    source sub-plan and renames every relation in it (`window_to_join.rename_relations`)
    but does NOT remap the window aggregate's own operands — a qualified reference
    inside one therefore names a relation that no longer exists in the copy. An
    unqualified one resolves by name in both scopes.

    `skipped` holds the ids of the hoisted window nodes themselves: QUALIFY still
    carries the original node in its predicate (it is re-pointed at the window's output
    later, by identity), and it is the window, not a group-level aggregate.

    `passthrough` holds the lower-cased names that resolve ABOVE the grouping rather
    than against it — a window's output column, and a SELECT alias an ORDER BY names.
    Every OTHER unmatched identifier is a column read at a level where it does not
    exist, which is the standard's GROUP BY rule and is refused as such.

    `memo` maps `id(node)` to what that node was rewritten to, so a node reachable from
    two places — a HAVING aggregate is both inside the condition and in the Project's
    pass-through list — is rewritten to the SAME reference object in both, as it was
    the same object before.
    """
    if not is_expression(tree):
        return tree
    if id(tree) in skipped:
        return tree
    _cached = memo.get(id(tree))
    if _cached is not None:
        return _cached

    _name = None
    if tree.node_type == NodeType.IDENTIFIER and tree.source_column:
        _name = names.get(tree.source_column)
    if _name is None:
        _name = _grouped_name(names, tree)

    if _name is not None:
        _reference = LogicalColumn(
            node_type=NodeType.IDENTIFIER,
            source_column=_name,
            alias=tree.alias,
            span=tree.span if tree.node_type in _SPANNED_NODE_TYPES else None,
            arena=tree.arena,
        )
        # The name the CALLER sees is what they would get without a window, not the
        # grouped relation's internal column name: `k` for `a.k`, `SUM(a.x)` qualified.
        _written = tree.query_column or format_expression(
            tree, tree.node_type != NodeType.IDENTIFIER
        )
        # The same strip the Project applies (binder/project.py).
        if tree.node_type == NodeType.IDENTIFIER and _written == f"{tree.source}.{tree.source_column}":
            _written = tree.source_column
        _reference.query_column = _written
        memo[id(tree)] = _reference
        return _reference

    if tree.node_type == NodeType.LAMBDA:
        # A lambda's parameter is an element of its array, not a column of the row: its
        # references are left as they are, and the rest of the body is rebased.
        skipped.update(lambda_parameter_references(tree))

    if tree.node_type == NodeType.AGGREGATOR:
        # Every aggregate above the grouping is registered as one of its outputs before
        # this runs. One that is not means the collection missed a clause, which is a
        # planning fault and not something the caller can act on.
        raise InvalidInternalStateError(
            f"aggregate `{format_expression(tree)}` is not an output of the grouping it "
            "is computed by"
        )

    if tree.node_type == NodeType.IDENTIFIER:
        # Not a group key. A window's output and a SELECT alias both resolve above the
        # grouping and are left where they are; anything else is a column read at a
        # level where only the group keys and the aggregates exist.
        if (tree.source_column or "").lower() in passthrough:
            return tree
        _refuse_ungrouped_column(tree.query_column or tree.source_column, where, grouped)

    tree.map_children(
        lambda _child: _rebase_over_aggregate(
            _child, names, skipped, passthrough, memo, where, grouped
        )
    )
    memo[id(tree)] = tree
    return tree


def _refuse_ungrouped_select_expression(
    projection: list, order_by: list, groups: list, window_outputs: set
) -> None:
    """Refuse a SELECT or ORDER BY expression that a grouped row has no single value for.

    Every SELECT item over a GROUP BY must be, or be built only from, group keys,
    aggregates and literals. An item that equals a key's rendering is that key
    (`GROUP BY LEFT(name, 1)` serves `SELECT LEFT(name, 1)`); otherwise it is walked, and
    any column reached that is not itself a key is ungrouped. `SELECT LEFT(name, 2) ...
    GROUP BY LEFT(name, 1)` reaches `name`, which is not a key: the grouping dropped it,
    and the compiler would be asked to recompute `LEFT(name, 2)` from a column the
    aggregate no longer carries.
    """
    _key_renderings = {format_expression(_key).lower() for _key in groups}
    # A bare identifier naming a SELECT alias resolves against the Project's own output
    # (`COUNT(*) AS c, c + c`), so it is not a column of the grouped source.
    _aliases = {(_column.alias or "").lower() for _column in projection if _column.alias}
    _key_columns = [
        ((_key.source_column or "").lower(), _key.source)
        for _key in groups
        if _key.node_type == NodeType.IDENTIFIER
    ]

    # A lambda's parameter is an element of its array, not a column of the row.
    _lambda_parameters = set()

    def _walk(_node, _clause):
        if _node.node_type in (NodeType.AGGREGATOR, NodeType.LITERAL):
            return
        if format_expression(_node).lower() in _key_renderings:
            return
        if _node.node_type == NodeType.LAMBDA:
            _lambda_parameters.update(lambda_parameter_references(_node))
        if _node.node_type == NodeType.IDENTIFIER:
            if id(_node) in _lambda_parameters:
                return
            _name = (_node.source_column or "").lower()
            if _name in window_outputs or _name in _aliases:
                return
            if any(
                _name == _key_name and (_source is None or _node.source is None or _source == _node.source)
                for _key_name, _source in _key_columns
            ):
                return
            _refuse_ungrouped_column(
                format_expression(_node), f"the **{_clause}** clause", bool(groups)
            )
        for _child in _node.children():
            _walk(_child, _clause)

    for _column in projection:
        _walk(_column, "SELECT")
    for _column in order_by:
        _walk(_column, "ORDER BY")


def _bare_names_read(trees) -> set:
    """The unqualified column names written anywhere in `trees`, lambda parameters aside."""
    names = set()
    for tree in trees:
        if tree is None:
            continue
        lambda_parameters = lambda_parameter_references(tree)
        names.update(
            node.source_column
            for node in get_all_nodes_of_type(tree, select_nodes=(NodeType.IDENTIFIER,))
            if node.source is None and id(node) not in lambda_parameters
        )
    return names


def _group_by_all_keys(projection: list, window_outputs: set) -> list:
    """The keys `GROUP BY ALL` stands for — every projection expression that is neither
    an aggregate nor a window's output.

    A window is computed AFTER the grouping, so its value cannot be a grouping key. The
    hoist has already replaced each window with an identifier reference to its output
    column, and an identifier is exactly what this collects — so without the second test
    `SELECT k, COUNT(*) OVER () FROM t GROUP BY ALL` grouped by a column that does not
    exist until after the grouping.
    """
    _keys = []
    for _column in projection:
        if get_all_nodes_of_type(_column, select_nodes=(NodeType.AGGREGATOR,)):
            continue
        if window_outputs and any(
            (_identifier.source_column or "") in window_outputs
            for _identifier in get_all_nodes_of_type(_column, select_nodes=(NodeType.IDENTIFIER,))
        ):
            continue
        _keys.append(_column)
    return _keys


# ── Table hints: `SELECT ... FROM rel WITH(HINT, ...)` ──────────────────────
#
# Every hint is currently PARSED AND IGNORED — nothing in the engine reads
# `node.hints`; the only consumer is the logical-plan renderer, which echoes it
# back. This set exists so that a hint the engine has never heard of FAILS
# rather than being silently swallowed: a typo'd hint that is quietly dropped
# measures exactly like a hint that does nothing, which is indistinguishable
# from a knob that does not work.
#
# These two names are the historical vocabulary and are accepted for
# compatibility. When hints become load-bearing, a name joins this set at the
# same time as the code that honours it — never before.
TABLE_HINTS = frozenset({"NO_CACHE", "NO_PARTITION"})


def _parse_table_hints(with_hints: list, relation_name: str, *, plan_context) -> tuple:
    """Extract and validate the `WITH(...)` hints on a table factor.

    Returns ``(hints, settings)``:

    * ``hints`` — bare legacy names (`NO_CACHE`), parsed and ignored.
    * ``settings`` — ``{variable_name: literal_node}`` for the `key = value`
      form, naming a PER-SCAN variable (`WITH(parquet_io_fetch_ahead=128)`).

    Only the NAME is checked here, against the per-scan vocabulary. PERMISSION
    and type are checked in the physical planner, where the session's variables
    container is in scope — a hint runs the same `check_settable` gate as SET,
    so it can never be a way around it.

    The vocabulary is the variable names themselves, not short aliases: an alias
    table is one more thing to drift out of step with `SHOW VARIABLES`.
    """
    from opteryx.connectors.parquet_io.io_tuning import PER_SCAN_VARIABLES

    hints = []
    settings = {}
    for hint in with_hints:
        identifier = hint.get("Identifier")
        if identifier is not None:
            name = identifier["value"].upper()
            if name in TABLE_HINTS:
                hints.append(name)
                continue
            if name.lower() in PER_SCAN_VARIABLES:
                example = md_syntax("WITH(" + name.lower() + " = <value>)")
                raise UnsupportedSyntaxError(
                    compose(
                        f"Query hint {md_column(identifier['value'])} needs a value",
                        f"write it as {example}",
                    )
                )
            raise UnsupportedSyntaxError(
                compose(
                    f"Query hint {md_column(identifier['value'])} is not supported",
                    did_you_mean(
                        suggest_alternative(name, set(TABLE_HINTS) | PER_SCAN_VARIABLES)
                    ),
                    f"supported hints are {', '.join(md_code(h) for h in sorted(TABLE_HINTS))} "
                    f"and the per-scan settings {md_syntax('SHOW VARIABLES')} lists",
                )
            )

        binary_op = hint.get("BinaryOp")
        left = None if binary_op is None else binary_op.get("left", {}).get("Identifier")
        if binary_op is None or left is None or binary_op.get("op") != "Eq":
            raise UnsupportedSyntaxError(
                compose(
                    f"Unrecognised hint on {md_column(relation_name)}",
                    f"hints are a bare name or {md_syntax('name = value')}",
                )
            )

        name = left["value"].lower()
        if name not in PER_SCAN_VARIABLES:
            if name.upper() in TABLE_HINTS:
                example = md_syntax("WITH(" + name.upper() + ")")
                raise UnsupportedSyntaxError(
                    compose(
                        f"Query hint {md_column(left['value'])} does not take a value",
                        f"write it as {example}",
                    )
                )
            raise UnsupportedSyntaxError(
                compose(
                    f"{md_column(left['value'])} cannot be set on a single relation",
                    did_you_mean(suggest_alternative(name, PER_SCAN_VARIABLES)),
                    "only per-scan IO settings can be set with a hint; a setting "
                    f"that sizes shared engine resources is set with {md_syntax('SET')}",
                )
            )
        if name in settings:
            raise UnsupportedSyntaxError(
                f"Query hint {md_column(left['value'])} is set more than once "
                f"on {md_column(relation_name)}"
            )
        settings[name] = logical_planner_builders.build(binary_op["right"], plan_context=plan_context)
    return hints, settings


def _limit_value(ast, clause: str, *, plan_context):
    """LIMIT/OFFSET value from its AST: a literal, optionally parenthesised."""
    if ast is None:
        return None
    node = logical_planner_builders.build(ast, plan_context=plan_context)
    while node.node_type == NodeType.NESTED:
        node = node.centre
    if node.node_type != NodeType.LITERAL:
        raise UnsupportedSyntaxError(f"{clause} must be a literal value.")
    return node.value


def _build_order_by(order_by: dict, *, plan_context) -> list:
    """ORDER BY items from their AST as (expression, ascending, nulls_first).

    The null placement is resolved to an explicit bool here (the default when no NULLS
    clause is written), never left for a later stage to infer from the direction."""
    items = []
    for item in order_by["kind"]["Expressions"]:
        ascending = logical_planner_builders.sort_is_ascending(item["options"])
        items.append(
            (
                _strip_outer_nesting(logical_planner_builders.build(item["expr"], plan_context=plan_context)),
                ascending,
                logical_planner_builders.sort_nulls_first(item["options"], ascending),
            )
        )
    return items


def set_operation_sort_position(key, names: List[str]) -> int:
    """The 1-based output column of a set operation that an ORDER BY key names or counts to."""
    if key.node_type == NodeType.LITERAL:
        position = int(key.value)
        if not 1 <= position <= len(names):
            raise UnsupportedSyntaxError(
                f"**ORDER BY** position {position} is out of range — the set operation returns "
                f"{len(names)} column(s). Positions count those columns and start at 1."
            )
        return position

    wanted = key.source_column
    matches = [i for i, name in enumerate(names, start=1) if name.lower() == wanted.lower()]
    if not matches:
        raise ColumnNotFoundError(
            message=f"Cannot **ORDER BY** `{wanted}`: it is not an output column of the set operation. "
            "The result of a **UNION**, **INTERSECT** or **EXCEPT** can only be ordered by the "
            "columns it returns, named by its first **SELECT**: "
            f"{', '.join(f'`{name}`' for name in names)}."
        )
    if len(matches) > 1:
        raise AmbiguousIdentifierError(
            message=f"Cannot **ORDER BY** `{wanted}`: the set operation returns more than one column "
            "of that name. Use the column's position, or give each a distinct name with **AS**."
        )
    return matches[0]


def _set_operation_order_step(order_by: dict, output_columns, *, plan_context) -> OrderStep:
    """The sort over a set operation's result.

    Only the result's own columns are in scope, by name or by position. The keys become
    positions here, while the columns still have the names this query gave them (a CTE's
    column list renames them next). The binder turns a position into its column
    (binder/order.py), and a name too when a `SELECT *` leg leaves the list unknown."""
    names = None
    if not any(column.node_type == NodeType.WILDCARD for column in output_columns):
        names = [
            column.alias
            or (column.source_column if column.node_type == NodeType.IDENTIFIER else format_expression(column))
            for column in output_columns
        ]
    keys = []
    for key, ascending, nulls_first in _build_order_by(order_by, plan_context=plan_context):
        is_name = key.node_type == NodeType.IDENTIFIER and key.source is None
        is_position = (
            key.node_type == NodeType.LITERAL
            and key.type is not None
            and key.type.category == LogicalCategory.INTEGER
        )
        if not (is_name or is_position):
            written = key.query_column or format_expression(key)
            raise UnsupportedSyntaxError(
                f"Cannot **ORDER BY** `{written}` here. The result of a **UNION**, "
                "**INTERSECT** or **EXCEPT** can only be ordered by one of its output columns, by "
                "name or by position. Add the expression to every **SELECT** with an alias, or put "
                "the set operation in a subquery and order that."
            )
        if names is not None:
            position = set_operation_sort_position(key, names)
            key = Literal(value=position, type=_plt.INT64, arena=plan_context.expressions)
        keys.append((key, ascending, nulls_first))
    order_step = OrderStep()
    order_step.order_by = keys
    order_step.set_operation_columns = output_columns
    return order_step


def _unwrap_parenthesised_query(root_node: dict) -> dict:
    """`(SELECT ...) ORDER BY x LIMIT n` as `SELECT ... ORDER BY x LIMIT n`, and the same
    for a parenthesised set operation.

    The clauses written outside the parentheses sit on the outer query, whose body is the
    inner query and not the SELECT or set operation itself. FETCH is refused here because
    this sees every nesting level, and merging the levels would lose it."""
    if root_node.get("fetch") is not None:
        raise UnsupportedSyntaxError(
            "**FETCH** to limit number of returned records not supported, use **LIMIT** instead."
        )
    inner = root_node["body"].get("Query")
    if inner is None:
        return root_node
    inner = _unwrap_parenthesised_query(inner)
    order_by, limit_clause = root_node.get("order_by"), root_node.get("limit_clause")
    if (order_by or limit_clause) and inner.get("limit_clause"):
        raise UnsupportedSyntaxError(
            "Cannot apply **ORDER BY**, **LIMIT** or **OFFSET** to a parenthesised query that has "
            "its own **LIMIT** or **OFFSET**. Put the parenthesised query in a subquery: "
            "`SELECT * FROM (...) AS s`."
        )
    return {
        **inner,
        "order_by": order_by or inner.get("order_by"),
        "limit_clause": limit_clause or inner.get("limit_clause"),
    }


def _is_plain_values(query: dict) -> bool:
    """A VALUES list with nothing else on the query, which a VALUES step holds whole. With a
    clause on it, it is planned as a query (`_values_as_select`) so the clause is applied."""
    return "Values" in query["body"] and not (
        query.get("with") or query.get("order_by") or query.get("limit_clause") or query.get("fetch")
    )


def _values_as_select(ast_branch: dict) -> dict:
    """`VALUES (1, 2)` as `SELECT column_1, column_2 FROM (VALUES (1, 2))`.

    The columns are named, not `*`, so ORDER BY can take a position and a set operation can
    count them."""
    values = ast_branch["Values"]
    width = len(values["rows"][0]["content"])
    return {
        **{key: clause for key, clause in ast_branch.items() if key != "Values"},
        "Select": {
            "projection": [
                {"UnnamedExpr": {"Identifier": {"value": f"column_{i}", "quote_style": None}}}
                for i in range(1, width + 1)
            ],
            "from": [
                {
                    "relation": {
                        "Derived": {"subquery": {"body": {"Values": values}}, "alias": None}
                    },
                    "joins": [],
                }
            ],
            "group_by": {"Expressions": ([], [])},
        },
    }


def _projection_except_columns(projection):
    """`SELECT * EXCEPT (...)`: the EXCEPT list rides on a leading WILDCARD, the only
    expression that has one. The list of a `t.* EXCEPT (...)` belongs to that wildcard alone
    and the binder reads it from there."""
    head = projection[0]
    if head.node_type != NodeType.WILDCARD or head.value is not None:
        return None
    return head.except_columns


def inner_query_planner(ast_branch: dict, *, plan_context) -> LogicalPlan:
    if "Query" in ast_branch:
        # Sometimes we get a full query plan here (e.g. when queries in set
        # functions are in parenthesis)
        return plan_query(ast_branch, plan_context=plan_context)

    # Handle nested SetOperations (chained UNION/INTERSECT/EXCEPT)
    if "SetOperation" in ast_branch:
        # Recursively call plan_query to handle the nested set operation
        return plan_query({"Query": {"body": ast_branch}}, plan_context=plan_context)

    if "Values" in ast_branch:
        ast_branch = _values_as_select(ast_branch)

    inner_plan = LogicalPlan(plan_context)
    step_id = None

    # The WINDOW clause is resolved into the windows that reference it BEFORE anything is
    # built, so from here on the named spelling does not exist and every rule written for
    # an inline OVER (...) applies to it unchanged.
    _resolve_named_windows(ast_branch)

    # TOP used?
    if ast_branch["Select"].get("top") is not None:
        raise UnsupportedSyntaxError(
            "**SELECT** TOP to limit number of returned records not supported, use **LIMIT** instead."
        )

    # from
    _relations = ast_branch["Select"].get("from", [])

    # Process first relation if any
    if len(_relations) > 0:
        step_id, sub_plan = create_node_relation(_relations[0], plan_context=plan_context)
        inner_plan.absorb(sub_plan)

        # If there are multiple relations, build sequential binary implicit cross joins
        # This converts FROM A, B, C into A CROSS JOIN B CROSS JOIN C
        if len(_relations) > 1:
            for i in range(1, len(_relations)):
                # Process the next relation
                right_step_id, right_sub_plan = create_node_relation(_relations[i], plan_context=plan_context)

                # Get relation names BEFORE adding right_sub_plan to inner_plan
                left_relation_names = get_subplan_schemas(inner_plan)
                left_readers = get_subplan_reads(inner_plan)
                right_relation_names = get_subplan_schemas(right_sub_plan)
                right_readers = get_subplan_reads(right_sub_plan)

                # Create binary cross join node
                join_step = JoinStep()
                join_step.type = "cross join"
                join_step.implied_join = True
                join_step.left_relation_names = left_relation_names
                join_step.left_readers = left_readers
                join_step.right_relation_names = right_relation_names
                join_step.right_readers = right_readers

                # For compatibility with binder's fallback extraction (if left_relation_names not set)
                # Don't set readers to avoid triggering the >2 relations check in the binder
                join_step.relation_names = [left_relation_names, right_relation_names]

                # Add the right sub_plan to inner_plan
                inner_plan.absorb(right_sub_plan)

                # Add join node and wire it
                join_step_id = inner_plan.add_node(join_step)
                inner_plan.add_edge(step_id, join_step_id, EdgeRole.LEFT)
                inner_plan.add_edge(right_step_id, join_step_id, EdgeRole.RIGHT)

                # Update step_id for next iteration
                step_id = join_step_id

    # If there's no relations, use $one_row
    if len(_relations) == 0:
        step_id, sub_plan = create_node_relation(
            {
                "relation": {
                    "Table": {
                        "name": [{"Identifier": {"value": "$one_row"}}],
                        "args": None,
                        "alias": None,
                        "with_hints": [],
                    }
                }
            },
            plan_context=plan_context,
        )
        inner_plan.absorb(sub_plan)

    # selection
    _selection = _strip_outer_nesting(
        logical_planner_builders.build(ast_branch["Select"].get("selection"), plan_context=plan_context)
    )
    if _selection:
        if len(_relations) == 0:
            raise UnsupportedSyntaxError("Statement has a **WHERE** clause but no **FROM** clause.")
        _validate_where_clause_expression(_selection)
        _refuse_aggregates_before_grouping(_selection)
        selection_step = FilterStep()
        selection_step.condition = _selection
        previous_step_id, step_id = step_id, inner_plan.add_node(selection_step)
        if previous_step_id is not None:
            inner_plan.add_edge(previous_step_id, step_id)

    # `SELECT DISTINCT (a, b)` is the DISTINCT ON mistake: give that hint before the tuple
    # builder refuses `(a, b)`'s columns with its generic literal-list message.
    if ast_branch["Select"].get("distinct") == "Distinct" and any(
        "Tuple" in (item.get("UnnamedExpr") or item.get("ExprWithAlias", {}).get("expr") or {})
        for item in ast_branch["Select"].get("projection") or []
    ):
        raise UnsupportedSyntaxError(
            "A value list cannot be projected in the **SELECT** clause — did you mean **DISTINCT ON**(cols) cols **FROM** ?"
        )

    # groups
    _projection = [
        _strip_outer_nesting(p)
        for p in (logical_planner_builders.build(ast_branch["Select"].get("projection"), plan_context=plan_context) or [])
    ]
    if len(_projection) > 1 and any(
        p.node_type == NodeType.WILDCARD and p.value is None for p in _projection
    ):
        from opteryx.exceptions import SqlError

        raise SqlError("`SELECT *` cannot coexist with additional columns. List the columns you want explicitly, or use `SELECT *` on its own.")

    if len(_projection) > 1 and any(p.node_type == NodeType.WILDCARD for p in _projection[1:]):
        from opteryx.exceptions import SqlError

        raise SqlError(
            "Qualified wild cards (`table.*`) must be the first column when used with additional columns. Move it to the start of the projection."
        )

    # A SELECT-list EXISTS / IN is NOT refused here. Which shapes are supported
    # cannot be decided before binding — the answer turns on whether the subquery
    # correlates, and on what it correlates BY, neither of which is knowable until
    # every name has been resolved. DecorrelateSubqueryStrategy decides it on the
    # bound plan (an existence join for the shapes it can lower, one explicit
    # refusal for the rest), exactly as it already did for a SELECT-list scalar
    # subquery.

    # Detect window functions (AGGREGATOR nodes with an OVER clause) before aggregate extraction.
    # Replace each window function in _projection with a plain column reference to its output alias,
    # so the regular aggregate path does not see them. Window logical nodes are inserted here so
    # they sit between the scan/filter chain and the project, ready for the plan rewriter.
    # aggregate windows: (agg_node, partition_by_nodes, window_order_by_pairs|None, frame|None).
    # order_by/frame are None for a whole-partition window (window_to_join broadcasts it);
    # set for a framed aggregate (FramedWindow node, native_window_frame.hpp).
    _window_specs: list = []
    # ranking windows: (kind, partition_by_nodes, order_by_pairs, win_alias)
    _ranking_specs: list = []
    # QUALIFY is filtering on a window function's OUTPUT, so its window functions
    # have to be computed before the filter can run. They ride into `_projection`
    # here so the detection loop below treats them exactly like a window function
    # the user selected — same alias minting, same Window node, same grouping by
    # partition spec. The loop replaces each with an identifier reference, and
    # `_qualify` is then re-pointed at those references so the Filter reads the
    # computed column rather than re-evaluating the window.
    #
    # This mirrors HAVING (see `_having_passthrough` below): a clause may name
    # something the SELECT list does not, the extra columns ride through the
    # Project as pass-throughs, and the Exit node prunes them back to the SELECT
    # list so they never reach the caller.
    #
    # Until this existed, `ast_branch["Select"]["qualify"]` was read by nothing:
    # the clause parsed, bound, and then vanished, so QUALIFY silently returned
    # the unfiltered relation.
    _qualify = _strip_outer_nesting(
        logical_planner_builders.build(ast_branch["Select"].get("qualify"), plan_context=plan_context)
    )
    _qualify_window_slots: list = []  # (index into _projection, original node)
    # The minted names of window columns a clause OTHER than the SELECT list needed —
    # QUALIFY's and ORDER BY's. Removing them from `_projection` is enough for a
    # projection that NAMES its columns, but a wildcard is expanded from the schemas in
    # scope at bind time — and the Window node's output relation is one of them. These
    # names travel to the Project and Exit nodes so their wildcard expansion can skip a
    # column no reader asked for and could not name if they wanted to (it is random per
    # execution). Only what each clause NEWLY minted goes in: a window that dedups onto
    # one the caller also SELECTED must not hide the selected column.
    _hidden_window_columns: list = []
    if _qualify is not None:
        _qualify_windows = [
            _node
            for _node in get_all_nodes_of_type(_qualify, select_nodes=(NodeType.AGGREGATOR,))
            if _node.over is not None
        ]
        # ... or on one the SELECT list named: `SUM(x) OVER () AS total ... QUALIFY total > 1`.
        _window_aliases = {
            _column.alias.lower()
            for _column in _projection
            if _column.alias
            and any(
                _node.over is not None
                for _node in get_all_nodes_of_type(_column, select_nodes=(NodeType.AGGREGATOR,))
            )
        }
        if not _qualify_windows and not (
            _window_aliases & {_name.lower() for _name in _bare_names_read([_qualify])}
        ):
            raise UnsupportedSyntaxError(
                "**QUALIFY** filters on a window function, but this one contains none. "
                "Use **WHERE** to filter on plain columns, or **HAVING** to filter a grouped "
                "result."
            )
        _projection_length_without_qualify = len(_projection)
        for _window_function in _qualify_windows:
            # Ancestry has to be read from the PREDICATE, not from the projection slot
            # below: only the window itself is borrowed into `_projection`, so a
            # `QUALIFY SUM(COUNT(*) OVER ()) > 1` arrives at the loop as a bare window
            # with the aggregate left behind here. Nothing saw that aggregate — it was
            # never collected into `_aggregates` either — and the statement planned,
            # then died in the engine with a raw KeyError naming a `$derived_` column.
            _refuse_nested_window(_qualify, _window_function, plan_context=plan_context)
            _qualify_window_slots.append((len(_projection), _window_function))
            _projection.append(_window_function)
    _qualify_slot_indices = {_slot for _slot, _ in _qualify_window_slots}
    # One shared `minted` map for the whole statement: the SAME window written twice — in
    # the SELECT list and again in QUALIFY or ORDER BY — is ONE column, computed once,
    # with every reference reading it. Without it the second spelling minted a second
    # Window output and rode a duplicate through the Project.
    _minted: dict = {}
    for _i, proj_col in enumerate(_projection):
        # Only the aliases THIS clause newly minted are hidden. A QUALIFY window that
        # dedups onto a window the caller also SELECTED must not hide the selected one.
        _newly_minted: list = []
        _projection[_i] = _hoist_windows(
            proj_col,
            _window_specs,
            _ranking_specs,
            _minted,
            _newly_minted, plan_context=plan_context)
        if _i in _qualify_slot_indices:
            _hidden_window_columns.extend(_newly_minted)
    # Collect aggregates in projection (SELECT) order. get_all_nodes_of_type uses a
    # LIFO stack, so passing the whole projection list scrambles cross-column order;
    # for the ungrouped Aggregate operator that order leaks straight to the output
    # columns. Walking each projection column in turn preserves left-to-right order
    # (the binder dedups by identity afterwards).
    _aggregates = []
    for _proj_col in _projection:
        _aggregates.extend(get_all_nodes_of_type(_proj_col, select_nodes=(NodeType.AGGREGATOR,)))
    _aggregates, _projection = decompose_aggregates(_aggregates, _projection)

    # ORDER BY is BUILT here, ahead of the aggregate step below, for the same reason
    # HAVING is (see the note on the next block): `GROUP BY k ORDER BY COUNT(*) DESC`
    # sorts on an aggregate that is never selected, so that aggregate has to reach
    # `_aggregates` before the aggregate step is constructed or nothing computes it.
    # Only the BUILD moves up — the "which ORDER BY columns aren't in the projection"
    # reconciliation still runs further down, next to the Project it feeds, and it
    # already hoists an unselected aggregate as a pass-through column once the value
    # actually exists.
    _order_by = ast_branch.get("order_by")
    _order_by_columns_not_in_projection: list = []
    _order_by_columns: list = []
    if _order_by and _order_by.get("kind") and _order_by["kind"].get("Expressions"):
        _order_by = _build_order_by(_order_by, plan_context=plan_context)
        # Resolve positional ORDER BY (SQL-92): an integer literal refers to the
        # 1-based position in the SELECT list. Replace it with the projection
        # expression so downstream stages see a normal column reference.
        # Any other literal (string, float, NULL, ...) is rejected.
        #
        # A wildcard (`*`, `t.*`, `* EXCEPT (...)`) is the case this cannot do here: it is
        # one WILDCARD placeholder, not the columns it will expand to, so neither its own
        # positions nor those of the columns written after it are known until the source
        # schema is bound. The literal is left in place (flagged) and resolved against the
        # expanded columns instead, in `binder/order.py`.
        _has_wildcard_projection = any(
            column.node_type == NodeType.WILDCARD for column in _projection
        )
        rewritten = []
        for expr, ascending, nulls_first in _order_by:
            if expr.node_type == NodeType.LITERAL:
                _expr_cat = expr.type.category if isinstance(expr.type, ColumnType) else expr.type
                if _expr_cat != LogicalCategory.INTEGER:
                    raise UnsupportedSyntaxError("Cannot **ORDER BY** constant values. Order by a column, or by an expression over one.")
                position = int(expr.value)
                if position < 1:
                    raise UnsupportedSyntaxError(
                        f"**ORDER BY** position {position} is out of range — **SELECT** has {len(_projection)} column(s). Positions count the **SELECT** columns and start at 1."
                    )
                if _has_wildcard_projection:
                    expr.is_wildcard_order_position = True
                elif position > len(_projection):
                    raise UnsupportedSyntaxError(
                        f"**ORDER BY** position {position} is out of range — **SELECT** has {len(_projection)} column(s). Positions count the **SELECT** columns and start at 1."
                    )
                else:
                    expr = _projection[position - 1]
            rewritten.append((expr, ascending, nulls_first))
        _order_by = rewritten

        # A window in ORDER BY is LEGAL SQL — windows are computed before the sort, so
        # ordering on one is well defined — and it is hoisted here exactly as QUALIFY's
        # are: the Window node computes the column below the Order step, and the ORDER BY
        # is re-pointed at it.
        #
        # Until this ran, an ORDER BY window fell through to the aggregate walk below and
        # was collected as a PLAIN aggregate with its OVER discarded. That made the
        # statement look like an aggregate query, so
        # `SELECT name FROM $planets ORDER BY ROW_NUMBER() OVER (ORDER BY id)` was refused
        # with "Column 'name' must appear in the `GROUP BY` clause" — naming a column the
        # caller had no way to act on, for a rule that was never the problem.
        #
        # The shared `_minted` map is what makes the same window written in BOTH the
        # SELECT list and ORDER BY one column rather than two, and it is keyed on the
        # canonical rendering rather than the alias, so `w OVER (...) AS x` in the SELECT
        # list and a verbatim `w OVER (...)` in ORDER BY meet. That case used to produce
        # the most misleading message of the lot: the beside-aggregate refusal, naming the
        # ALIAS as the window and the window as the aggregate.
        #
        # Newly minted columns ride to the Project as pass-throughs — the reconciliation
        # further down finds them exactly as it finds any other ORDER BY column the
        # projection does not name — and are hidden at the Exit so they never reach the
        # caller. A window that dedups onto a SELECTED one mints nothing, so it is neither
        # passed through nor hidden; it is already in the projection.
        _hoisted_order_by = []
        for _expr, _ascending, _nulls_first in _order_by:
            _newly_minted: list = []
            _expr = _hoist_windows(
                _expr,
                _window_specs,
                _ranking_specs,
                _minted,
                _newly_minted, plan_context=plan_context)
            _hidden_window_columns.extend(_newly_minted)
            _hoisted_order_by.append((_expr, _ascending, _nulls_first))
        _order_by = _hoisted_order_by
        _order_by_columns = [exp[0] for exp in _order_by]

    # An aggregate in ORDER BY that the SELECT list does not name is still an
    # aggregate the aggregate step must produce (`GROUP BY k ORDER BY MIN(x)`).
    # The pass-through hoist further down already carries the VALUE up to the Order
    # node; without this it would carry a value nothing ever computed, and the
    # binder would fail on the pruned operand column instead.
    for _order_column in _order_by_columns:
        for _aggregate in get_all_nodes_of_type(
            _order_column, select_nodes=(NodeType.AGGREGATOR,)
        ):
            _aggregates.append(_aggregate)

    # HAVING is BUILT here, not at its position in the plan further down, because a
    # HAVING clause may reference aggregates and group keys that never appear in the
    # SELECT list — `GROUP BY k HAVING SUM(x) > 1` with neither SUM(x) nor k selected
    # is valid SQL-92 and is exactly what canonical TPC-H Q18 does. Two things follow:
    #
    #   1. those aggregates must join `_aggregates` so the aggregate step below
    #      actually COMPUTES them (otherwise nothing produces the value, and the
    #      binder prunes the operand column out of the schema entirely), and
    #   2. the expressions must ride through the Project as pass-through columns,
    #      because the HAVING Filter sits ABOVE the Project. The Exit node prunes back
    #      to the SELECT list, so they never reach the output row.
    #
    # Collected AFTER decompose_aggregates: decomposition rewrites the projection list
    # only, so a decomposed HAVING aggregate would leave the condition tree referencing
    # an expression that nothing computes. Undecomposed aggregates over expressions are
    # supported by the aggregate operator directly.
    _having = _strip_outer_nesting(
        logical_planner_builders.build(ast_branch["Select"].get("having"), plan_context=plan_context)
    )
    _having_passthrough: list = []
    if _having:
        # Before the aggregates are collected (below, once the group keys are resolved) —
        # that walk cannot tell a window from a plain aggregate, and appending one to
        # `_aggregates` is what silently threw its OVER spec away.
        _refuse_window_in_having(_having, plan_context=plan_context)
    # Taken now: a bare `k` here is later swapped for the group key it spells.
    _having_names = _bare_names_read([_having])

    _groups = logical_planner_builders.build(ast_branch["Select"].get("group_by"), plan_context=plan_context)[0]

    # GROUP BY ROLLUP(...) — lower the construct to the flat key list plus an explicit
    # list of GROUPING SETS over it, before any of the rewriting below runs. The flat
    # list then takes exactly the same path a plain GROUP BY does (nesting strip,
    # positional/alias resolution, binding), and `_grouping_sets` indexes into it
    # positionally — every rewrite below replaces list members in place, so the indices
    # stay valid.
    #
    # The sets are the representation the aggregate carries all the way to the native
    # compiler. It is deliberately the general form (an arbitrary list of key subsets),
    # not a rollup prefix-chain: CUBE and GROUPING SETS are the same object with a
    # different set list, so adding them is a builder change, not a redesign.
    _grouping_sets = None
    if isinstance(_groups, list) and any(
        isinstance(g, logical_planner_builders.GroupingConstruct) for g in _groups
    ):
        _groups, _grouping_sets = _expand_grouping_elements(_groups)

    if isinstance(_groups, list):
        # Both sides of the match have to be stripped, or the projection and the
        # group key still disagree — `SELECT (id + 1) ... GROUP BY id + 1` is the
        # case where only one side carries the wrapper.
        _groups = [_strip_outer_nesting(g) for g in _groups]

    # Resolve positional and aliased GROUP BY into the actual projection
    # expression, mirroring the ORDER BY resolution below:
    #
    #  * a bare positive integer is a 1-based position into the SELECT list
    #    (`GROUP BY 1` = the 1st output column). This is the de-facto convention
    #    across the analytical-engine cohort — Dremio, Trino, DuckDB, ClickHouse
    #    (ClickHouse flipped its default TO positional in 22.7). It is not in
    #    SQL-92 (ordinals there are an ORDER BY feature), but the whole peer set
    #    adopted it, so Opteryx matches. A position that lands on an aggregate is
    #    rejected, same as those engines ("aggregates are not allowed in GROUP BY").
    #  * a bare identifier matching an output alias refers to that projection
    #    expression (Postgres/DuckDB precedence — the output alias wins over a
    #    same-named source column).
    #
    # The substitution must happen HERE, before the binder's schema-pruning
    # (opteryx/planner/binder/aggregate.py) runs — otherwise a computed
    # expression's (e.g. CASE) inner columns get pruned from the schema as unused
    # and a later ColumnNotFoundError follows.
    # `_minted` is complete by here — the projection and ORDER BY hoists above are the
    # only writers — so the window outputs are known, which the GROUP BY resolution
    # immediately below needs (a key may resolve to one) as well as the HAVING
    # resolution and the windowed-grouping branch further down.
    _window_output_aliases = {_name for _pair in _minted.values() for _name in _pair}

    if isinstance(_groups, list) and _groups:
        _rewritten_groups = []
        for _group_expr in _groups:
            if _group_expr.node_type == NodeType.LITERAL:
                _expr_cat = (
                    _group_expr.type.category
                    if isinstance(_group_expr.type, ColumnType)
                    else _group_expr.type
                )
                if _expr_cat == LogicalCategory.INTEGER:
                    _position = int(_group_expr.value)
                    if _position < 1 or _position > len(_projection):
                        raise UnsupportedSyntaxError(
                            f"**GROUP BY** position {_position} is out of range — **SELECT** has {len(_projection)} column(s). Positions count the **SELECT** columns and start at 1."
                        )
                    _target = _projection[_position - 1]
                    # A window is tested BEFORE the aggregate: the hoist has already
                    # replaced a window with an identifier reference, but a FRAMED or
                    # whole-partition aggregate window is still an AGGREGATOR node here,
                    # and reporting that as "an aggregate in the SELECT list" would name
                    # the wrong rule for it.
                    _refuse_window_group_key(_target, _window_output_aliases, _position, plan_context=plan_context)
                    if get_all_nodes_of_type(_target, select_nodes=(NodeType.AGGREGATOR,)):
                        raise UnsupportedSyntaxError(
                            f"**GROUP BY** position {_position} refers to an aggregate in the **SELECT** "
                            "list — aggregates cannot appear in **GROUP BY**."
                        )
                    _group_expr = _target
            elif _group_expr.node_type == NodeType.IDENTIFIER:
                _alias_match = next(
                    (
                        p
                        for p in _projection
                        if p.alias and p.alias.lower() == (_group_expr.source_column or "").lower()
                    ),
                    None,
                )
                if _alias_match is not None:
                    _group_expr = _alias_match
            # On the RESOLVED key, so one call covers all three spellings: a window
            # written directly in GROUP BY (unchanged by the arms above), one reached
            # through an output alias, and one reached by position (already refused
            # above, with its position named).
            _refuse_window_group_key(_group_expr, _window_output_aliases, plan_context=plan_context)
            _rewritten_groups.append(_group_expr)
        _groups = _rewritten_groups

    if _grouping_sets is not None:
        # A constant key is NULL in the sets that roll it up, so a SELECT item writing the
        # same constant has to BE the key: each written literal binds its own identity.
        _constants = {
            format_expression(_column): _column
            for _column in _projection
            if not get_all_nodes_of_type(_column, select_nodes=(NodeType.IDENTIFIER, NodeType.AGGREGATOR))
        }
        _groups = [_constants.get(format_expression(_key), _key) for _key in _groups]


    # ---- HAVING, resolved against the group keys ------------------------------------
    #
    # Deferred to HERE, below the GROUP BY resolution, because a HAVING sub-expression
    # has to be matched against the FINAL key list — positions and aliases resolved —
    # and that list did not exist at the point HAVING was built.
    #
    # `GROUP BY UPPER(name) HAVING UPPER(name) > 'A'` is standard SQL: HAVING may name a
    # grouping EXPRESSION, not just an alias for one. It was refused, because the
    # pass-through walk below saw only the bare identifier `name` at the leaf and asked
    # the Project ABOVE the aggregate to carry it — a column the aggregate legitimately
    # does not emit. The compiler then failed with "projecting a column the engine could
    # not resolve here", naming nothing. Worse, `GROUP BY UPPER(name) HAVING name > 'A'`
    # — which is NOT legal, `name` surviving neither grouping nor aggregation — produced
    # the identical message, so the legal query and the illegal one were indistinguishable.
    #
    # An identifier inside a grouping expression is consumed by the GROUPING, exactly as
    # one inside an aggregate is consumed by the AGGREGATE, and the existing
    # `_aggregate_operands` skip is the precedent this mirrors. What rides through the
    # Project is the KEY EXPRESSION, which the aggregate does emit — never its leaves.
    if _having:
        _projection_aliases = {p.alias.lower() for p in _projection if p.alias}
        _seen_expressions = {format_expression(p) for p in _projection}
        _seen_expressions.update(
            _qualified_name(p) for p in _projection if _qualified_name(p)
        )

        _having_aggregates = get_all_nodes_of_type(
            _having, select_nodes=(NodeType.AGGREGATOR,)
        )

        # Identifiers INSIDE an aggregate are pre-aggregation operands (SUM(x) consumes
        # raw x) — hoisting them past the aggregate step is meaningless and they must be
        # skipped. Only bare identifiers (group keys) are pass-through candidates.
        _aggregate_operands = {
            id(identifier)
            for aggregate in _having_aggregates
            for identifier in get_all_nodes_of_type(
                aggregate, select_nodes=(NodeType.IDENTIFIER,)
            )
        }

        for _aggregate in _having_aggregates:
            # The binder dedups the aggregate list by schema_column.identity, so an
            # aggregate already named in the SELECT is not computed twice.
            _aggregates.append(_aggregate)
            _key = format_expression(_aggregate)
            if _key not in _seen_expressions:
                _seen_expressions.add(_key)
                _having_passthrough.append(_aggregate)

        # The grouping keys, by rendering. `format_expression` is the expression identity
        # this function already matches on (`_seen_expressions`, and the pass-through
        # dedup further down) — one convention, not a second one invented here.
        #
        # GROUP BY ALL stands for the projection expressions that are neither aggregates
        # nor window outputs, and HAVING may name one of those the same way. Derived here
        # for MATCHING only — `_groups` stays WILDCARD and is resolved in its own place
        # below, so there is still one resolution of ALL, not two.
        if _groups == NodeType.WILDCARD:
            _explicit_groups = _group_by_all_keys(_projection, _window_output_aliases)
        elif isinstance(_groups, list):
            _explicit_groups = list(_groups)
        else:
            _explicit_groups = []
        # Resolve to the PROJECTION's node where the SELECT list carries the same
        # expression, and to the GROUP BY's node otherwise.
        #
        # `GROUP BY UPPER(name)` and `SELECT UPPER(name) AS u` are two AST objects for
        # one expression, and they bind to two different identities. Which one HAVING
        # must share depends on where its Filter ends up: pushed BELOW the aggregate
        # (legal for a key, and what predicate_pushdown does with a simple compare) the
        # group key's identity is what the stream carries; left ABOVE the Project — a
        # CASE, which pushdown does not move — only the projection's is. Binding to the
        # group key and being left above the Project asked the compiler to recompute
        # `UPPER(name)` from a `name` the aggregate had dropped, and it failed with
        # "references a column the stream does not carry".
        #
        # Preferring the projection is safe for both: a projected key is emitted by the
        # Project, and pushdown simply declines to move a predicate it cannot resolve
        # below. An unprojected key keeps the GROUP BY's node and rides through as a
        # pass-through column below.
        _projection_by_rendering = _BySpelling(plan_context)
        for _column in _projection:
            _projection_by_rendering.add(format_expression(_column), _column)
        _group_key_renderings = _BySpelling(plan_context)
        for _key in _explicit_groups:
            _rendering = format_expression(_key)
            _projected = _projection_by_rendering.get(_rendering)
            _group_key_renderings.add(_rendering, _key if _projected is None else _projected)

        # Largest-first, and SUBSTITUTING: the whole `UPPER(name)` matches before its
        # leaf `name` is reached, and the matched subtree is REPLACED by the group key's
        # own Node - the same object the GROUP BY (and, where it is selected, the
        # projection) holds. Sharing the object is what makes it resolve: HAVING's copy
        # of the expression is a separate AST node that nothing else binds, so leaving it
        # in place bound nothing and failed with "IDENTIFIER node missing schema_column".
        # One object reachable from two clauses is the same rule `_rebase_memo` keeps for
        # everything computed above the grouping.
        _matched_keys: list = []

        def _substitute_group_keys(_node):
            if not is_expression(_node):
                return _node
            if _node.node_type == NodeType.AGGREGATOR:
                # its operands are read below the grouping, not from it
                return _node
            _rendering = format_expression(_node)
            _key_node = _group_key_renderings.get(_rendering)
            if _key_node is not None:
                _matched_keys.append((_rendering, _key_node))
                return _key_node
            # Every child, the same set `get_all_nodes_of_type` walks: a walker that
            # knows a smaller set silently stops matching inside whatever it skips — a
            # CASE branch here would have left its `UPPER(name)` unresolved and then had
            # the leaf rejected as ungrouped, which is a WRONG error on a legal query.
            _node.map_children(_substitute_group_keys)
            return _node

        _having = _substitute_group_keys(_having)

        # Everything the substituted keys consume. Collected AFTER the rewrite, off the
        # keys themselves, so the leaf-identifier walk below cannot mistake a grouping
        # operand for an ungrouped column.
        _grouped_operands = {
            id(_inner)
            for _rendering, _key_node in _matched_keys
            for _inner in get_all_nodes_of_type(_key_node, select_nodes=(NodeType.IDENTIFIER,))
        }
        _grouped_operands.update(id(_key_node) for _rendering, _key_node in _matched_keys)

        # A matched key that the SELECT list does not already carry rides through the
        # Project as the KEY, so the Filter above can read the column the aggregate
        # emitted. `GROUP BY UPPER(name) HAVING UPPER(name) > 'A'` with no `UPPER(name)`
        # selected is the case this exists for.
        for _rendering, _key_node in _matched_keys:
            if _rendering not in _seen_expressions:
                _seen_expressions.add(_rendering)
                _having_passthrough.append(_key_node)

        # A lambda's parameter is an element of its array, not a column of the row.
        _lambda_parameters = lambda_parameter_references(_having)
        for _identifier in get_all_nodes_of_type(_having, select_nodes=(NodeType.IDENTIFIER,)):
            if id(_identifier) in _aggregate_operands or id(_identifier) in _grouped_operands:
                continue
            if id(_identifier) in _lambda_parameters:
                continue
            # A bare identifier naming a SELECT alias (`SUM(q) AS x ... HAVING x > 300`)
            # resolves against the Project's own output — the Project creates it, so it
            # must not be hoisted from below it.
            if (_identifier.source_column or "").lower() in _projection_aliases:
                continue
            # Under an EXPLICIT GROUP BY, an identifier left over here survives neither
            # the grouping nor an aggregate, so there is no value for it in a grouped
            # row - `GROUP BY UPPER(name) HAVING name > 'A'`. That is a bind error, and
            # naming the column is the whole point: it used to be hoisted into the
            # Project and reported by the compiler as an unresolvable column, in the same
            # words the LEGAL form above got.
            if _explicit_groups:
                _display = format_expression(_identifier)
                raise UnsupportedSyntaxError(
                    f"Column {md_code(_display)} in **HAVING** is not grouped and is not "
                    "aggregated, so a grouped row has no single value for it. Add it to "
                    f"**GROUP BY**, wrap it in an aggregate, or filter on it in **WHERE** "
                    "(which runs before the grouping)."
                )
            _key = format_expression(_identifier)
            if _key not in _seen_expressions:
                _seen_expressions.add(_key)
                _having_passthrough.append(_identifier)

    # ---- a window computed OVER the grouped result -----------------------------------
    #
    # `SELECT k, SUM(x), SUM(SUM(x)) OVER (PARTITION BY k) ... GROUP BY k` is standard
    # SQL and the common analytics idiom: GROUP BY collapses the rows, the aggregates are
    # computed per group, and the window then runs over the GROUPED rows — an aggregate
    # nested inside a window's argument being the group-level aggregate, and the window's
    # own call the aggregate over those group results.
    #
    # Both arrangements were refused, and for a real reason: the Window step is planned
    # UNDER the aggregate step, so the window would have been computed over the rows the
    # aggregate collapses and could never see the aggregated result. A bare aggregate
    # with no GROUP BY is the same wall (it is still one group), and so is a window
    # borrowed into the projection by QUALIFY or by ORDER BY.
    #
    # The fix is the plan shape the refusals used to ADVISE the caller to write by hand:
    # aggregate first, present the grouped rows as a relation, and run the windows over
    # it —
    #
    #     <source> -> Aggregate[AndGroup] -> Project -> Subquery -> Window(s) -> ...
    #
    # The Subquery is not decoration. `window_to_join` copies the sub-plan below the
    # Window node as the window's input and needs it to expose exactly ONE relation name
    # (`_source_relation`) to rebuild the outer leg of its join as a qualified wildcard.
    # An aggregate over a join exposes none, so the boundary is what makes the grouped
    # rows addressable — and it is also what lets a window run over a multi-table join
    # at all, which `_find_base_scan` refuses in every other arrangement.
    #
    # Everything above the grouping is then re-pointed at that relation's columns
    # (`_rebase_over_aggregate`), because past the boundary the source columns are gone
    # and only the group keys and the aggregates have names.
    # Grouping drops every column that is not a key, so `k` over `GROUP BY a.k` would
    # bind to the survivor although `b` has a `k` too. The binder checks these names
    # while both are still in scope. SELECT items read the source; the later clauses
    # may name a SELECT alias instead.
    _aliases = {_column.alias.lower() for _column in _projection if _column.alias}
    _output_names = {
        (_column.alias or _source_column(_column) or "").lower() for _column in _projection
    }
    _later = [_qualify]
    for _agg_node, _partition_by, _wob, _frame in _window_specs:
        _later.extend(_agg_node.parameters or [])
        _later.extend(_partition_by)
        _later.extend(_column for _column, _ascending, _nulls_first in _wob or [])
    for _kind, _partition_by, _window_order_by, _win_alias, _params in _ranking_specs:
        _later.extend(_partition_by)
        _later.extend(_column for _column, _ascending, _nulls_first in _window_order_by)
        _later.extend(_params or [])
    _read_names = _bare_names_read(_projection)
    _read_names.update(
        _name
        for _name in _having_names | _bare_names_read(_later)
        if _name.lower() not in _aliases
    )
    _read_names.update(
        _name
        for _name in _bare_names_read(_order_by_columns)
        if _name.lower() not in _output_names
    )
    _read_names = sorted(_read_names)

    if (_window_specs or _ranking_specs) and (
        (_groups is not None and _groups != []) or _aggregates
    ):
        if _groups is not None and _groups != []:
            if any(p.node_type == NodeType.WILDCARD for p in _projection):
                raise UnsupportedSyntaxError(
                    "`SELECT *` cannot be used with **GROUP BY** — did you mean `GROUP BY ALL`?"
                )
            if _groups == NodeType.WILDCARD:
                _groups = _group_by_all_keys(_projection, _window_output_aliases)
        _grouped_keys = list(_groups) if isinstance(_groups, list) else []

        # The hoisted window nodes themselves. They are aggregates by node type, and
        # QUALIFY still holds the original object in its predicate, so they have to be
        # told apart from the group-level aggregates rather than walked into. A ranking
        # window is here too — it is not in `_window_specs`, but `RANK()` is an
        # AGGREGATOR node and collecting it as a group-level aggregate reported it as
        # "the aggregate function RANK is not supported".
        _hoisted_windows = {id(_agg_node) for _agg_node, _partition_by, _wob, _frame in _window_specs}
        _hoisted_windows.update(id(_original) for _slot, _original in _qualify_window_slots)

        # The aggregates the grouping must compute, gathered from every clause that can
        # hold one. `_aggregates` already carries the SELECT list's, HAVING's and ORDER
        # BY's; what it cannot carry is an aggregate written inside a WINDOW, because the
        # hoist spliced the window out of the projection before the collection walk ran —
        # so `SUM(SUM(x)) OVER (...)`'s inner SUM was computed by nothing at all.
        _window_operands: list = []
        for _agg_node, _partition_by, _wob, _frame in _window_specs:
            _window_operands.extend(_agg_node.parameters or [])
            _window_operands.extend(_partition_by)
            if _wob:
                _window_operands.extend(_column for _column, _ascending, _nulls_first in _wob)
        for _kind, _partition_by, _window_order_by, _win_alias, _params in _ranking_specs:
            _window_operands.extend(_partition_by)
            _window_operands.extend(_column for _column, _ascending, _nulls_first in _window_order_by)
            _window_operands.extend(_params or [])
        for _operand in _window_operands:
            _aggregates.extend(_outermost_aggregates(_operand))
        # A plain aggregate in QUALIFY (`QUALIFY RANK() OVER (...) = 1 AND SUM(x) > 5`).
        # Its Filter sits above the windows but BELOW the Project, so it reads the
        # grouped relation directly and needs no pass-through — only computing.
        for _aggregate in _outermost_aggregates(_qualify):
            if id(_aggregate) not in _hoisted_windows:
                _aggregates.append(_aggregate)

        # One aggregate, however many times it is written. `SUM(x) AS revenue` in the
        # SELECT list, a bare `SUM(x)` inside a window's argument and a third in HAVING
        # are ONE grouped column that all three read. The aliases are re-applied above
        # it, on the references, so which spelling wins here does not name anything.
        _grouped_aggregates: list = []
        _seen_identities: set = set()
        for _aggregate in _aggregates:
            _identity = _grouped_identity(_aggregate)
            if _identity not in _seen_identities:
                _seen_identities.add(_identity)
                _grouped_aggregates.append(_aggregate)

        # The columns the grouped relation exposes, and the spellings that reach each.
        # A literal group key is dropped: it forms one group and names no column (the
        # binder strips it from `groups` for the same reason). Under grouping sets it is a
        # column, NULL where rolled up.
        # shortcut: there every equal literal above the grouping reads that column; match
        # by node if a query ever writes the constant for another purpose.
        _grouped_columns: list = [
            _key
            for _key in _grouped_keys
            if _grouping_sets is not None or _key.node_type != NodeType.LITERAL
        ] + _grouped_aggregates
        _grouped_names = _BySpelling(plan_context)
        _grouped_taken: set = set()
        # What the Project below the boundary emits, and the names the boundary publishes.
        # A computed column crosses under a plain name: its rendering here drops the
        # qualifiers the bound column's name keeps (`MIN(id)` / `MIN(t.id)`), and the
        # boundary reads a dot in a name as a qualifier. The references above keep the
        # caller's spelling (`query_column`).
        _grouped_outputs: list = []
        _boundary_names: list = []
        for _column in _grouped_columns:
            _output_name = _grouped_output_name(_column)
            if _column.node_type != NodeType.IDENTIFIER:
                _output_name = f"$grouped_{random_string(8)}"
                _grouped_outputs.append(_column.replace(alias=_output_name))
            else:
                _grouped_outputs.append(_column)
            _boundary_names.append(_output_name)
            if _output_name in _grouped_taken:
                raise UnsupportedSyntaxError(
                    compose(
                        f"The grouped result has two columns named {md_code(_output_name)}",
                        "A window is computed over the grouped rows, which makes them a "
                        "relation — and a relation cannot hold two columns of one name",
                        f"Name one of them differently with {md_syntax('as')}",
                    )
                )
            _grouped_taken.add(_output_name)
            for _key in _grouped_reference_keys(_column):
                _grouped_names.add(_key, _output_name)
            if _column.node_type != NodeType.IDENTIFIER:
                _grouped_names.add(_grouped_identity(_column), _output_name)

        # A SELECT alias standing for a group key or an aggregate reaches the grouped
        # relation too. HAVING is planned BELOW the boundary (see the note where its
        # Filter is emitted), which is below the Project that creates the alias, so
        # `SUM(q) AS x ... HAVING x > 300` has to resolve `x` to the column `SUM(q)`
        # rather than to a name that does not exist yet. Registered only where the
        # projection IS one of the grouped columns, and never over an existing key — a
        # real column of that name outranks an alias of it.
        for _column in _projection:
            if not _column.alias:
                continue
            if _grouped_names.names(_column.alias):
                continue
            _target = None
            if _column.node_type == NodeType.IDENTIFIER and _column.source_column:
                _target = _grouped_names.get(_column.source_column)
            if _target is None:
                _target = _grouped_name(_grouped_names, _column)
            if _target is not None:
                _grouped_names.add(_column.alias, _target)

        # Names that resolve ABOVE the grouping rather than against it: a window's
        # output column, and a SELECT alias the statement's ORDER BY names (the Project
        # creates it, and the Order node sits above the Project).
        _above_grouping = {_alias.lower() for _alias in _window_output_aliases}
        _above_grouping.update(p.alias.lower() for p in _projection if p.alias)

        # Re-point everything computed ABOVE the grouping. One memo across the whole
        # statement, so a node reachable from two clauses stays one object.
        _rebase_memo: dict = {}

        _grouped = bool(_grouped_keys)

        def _rebase(_node, _where):
            return _rebase_over_aggregate(
                _node, _grouped_names, _hoisted_windows, _above_grouping, _rebase_memo,
                _where, _grouped,
            )

        _IN_PARTITION_BY = "a window's **PARTITION BY**"
        _IN_WINDOW_ORDER_BY = "a window's **ORDER BY**"
        _IN_WINDOW_ARGUMENT = "a window function's arguments"
        for _index, _column in enumerate(_projection):
            # A computed column is named by its text, which has to be read before the
            # grouped references replace parts of it. One reading a window's output is
            # left to the binder: that part has no written text.
            _written = None
            if (
                not _column.alias
                and _column.node_type not in (NodeType.IDENTIFIER, NodeType.WILDCARD)
                and not any(
                    _i.source_column in _window_output_aliases
                    for _i in get_all_nodes_of_type(_column, select_nodes=(NodeType.IDENTIFIER,))
                )
            ):
                _written = format_expression(_column, True)
            _projection[_index] = _rebase(_column, "the **SELECT** clause")
            if _written and _projection[_index].node_type != NodeType.IDENTIFIER:
                _projection[_index].alias = _written
        _having = _rebase(_having, "the **HAVING** clause")
        _qualify = _rebase(_qualify, "the **QUALIFY** clause")
        if isinstance(_order_by, list):
            _order_by = [
                (_rebase(_expression, "the **ORDER BY** clause"), _ascending, _nulls_first)
                for _expression, _ascending, _nulls_first in _order_by
            ]
            _order_by_columns = [_item[0] for _item in _order_by]
        for _index, (_agg_node, _partition_by, _wob, _frame) in enumerate(_window_specs):
            _agg_node.parameters = [
                _rebase(_parameter, _IN_WINDOW_ARGUMENT) for _parameter in (_agg_node.parameters or [])
            ]
            _rebased_wob = (
                [(_rebase(_column, _IN_WINDOW_ORDER_BY), _ascending, _nulls_first)
                 for _column, _ascending, _nulls_first in _wob]
                if _wob else _wob
            )
            _window_specs[_index] = (
                _agg_node, [_rebase(_pb, _IN_PARTITION_BY) for _pb in _partition_by], _rebased_wob, _frame
            )
        for _index, (
            _kind,
            _partition_by,
            _window_order_by,
            _win_alias,
            _params,
        ) in enumerate(_ranking_specs):
            _ranking_specs[_index] = (
                _kind,
                [_rebase(_pb, _IN_PARTITION_BY) for _pb in _partition_by],
                [(_rebase(_column, _IN_WINDOW_ORDER_BY), _ascending, _nulls_first)
                 for _column, _ascending, _nulls_first in _window_order_by],
                _win_alias,
                [_rebase(_parameter, _IN_WINDOW_ARGUMENT) for _parameter in (_params or [])],
            )

        # The grouping computes the very objects the Project emits: a copy bound apart
        # from its original can become a second column nothing computes.
        _grouped_aggregates = _grouped_outputs[len(_grouped_outputs) - len(_grouped_aggregates):]

        if _grouped_keys:
            _grouped_step = AggregateAndGroupStep()
            # Under grouping sets no key was dropped above, so the outputs lead with them;
            # a constant key must be the very object the Project emits, like an aggregate.
            _grouped_step.groups = (
                _grouped_keys if _grouping_sets is None else _grouped_outputs[: len(_grouped_keys)]
            )
            _grouped_step.aggregates = _grouped_aggregates
            _grouped_step.projection = list(_grouped_outputs)
            # None = one set over every key (a plain GROUP BY) — see the note on the
            # ungrouped-window-free path below.
            _grouped_step.grouping_sets = _grouping_sets
            _grouped_step.read_names = _read_names
        else:
            # No GROUP BY: one group holding every row, and the UNGROUPED node is the one
            # that promises exactly one row out for any input. `AggregateAndGroup` over an
            # empty key list makes no such promise, and the window above reads that one
            # row as its whole partition.
            _grouped_step = AggregateStep()
            _grouped_step.groups = []
            _grouped_step.aggregates = _grouped_aggregates
        previous_step_id, step_id = step_id, inner_plan.add_node(_grouped_step)
        inner_plan.add_edge(previous_step_id, step_id)

        # A Project between the aggregate and the boundary. The aggregate's outputs live
        # in `$derived` until a Project renames them to `$project`, and the Subquery's
        # `visit_exit` pops `$derived` — without this the aggregate columns never appear
        # in the boundary's schema at all (the same requirement `window_to_join` has when
        # it builds its own aggregate CTE).
        _grouped_project = ProjectStep()
        _grouped_project.columns = _grouped_outputs
        _grouped_project.passthrough_columns = []
        _grouped_project.except_columns = None
        previous_step_id, step_id = step_id, inner_plan.add_node(_grouped_project)
        inner_plan.add_edge(previous_step_id, step_id)

        if _having:
            # HAVING is planned INSIDE the boundary, below the windows — SQL evaluates it
            # before window functions, so the window runs over the groups that SURVIVED
            # it. Left in its usual place above the Project (which is above the windows)
            # it filtered nothing the window had not already counted:
            # `GROUP BY k HAVING SUM(id) > 4` with `SUM(SUM(id)) OVER ()` answered the
            # total over ALL groups, 45 where DuckDB and the standard say 35.
            #
            # It reads the Project's output, which is the same scope it reads today, and
            # its aggregates and group keys are all grouped columns — so unlike the
            # un-windowed path it needs no pass-through columns above.
            _having_step = FilterStep()
            _having_step.condition = _having
            previous_step_id, step_id = step_id, inner_plan.add_node(_having_step)
            inner_plan.add_edge(previous_step_id, step_id)
            _having = None
            _having_passthrough = []

        _grouped_relation = SubqueryStep()
        _grouped_relation.alias = f"{GROUPED_AGGREGATE_ALIAS_PREFIX}{random_string(6)}"
        # Named one by one: a wildcard would publish each computed column under its
        # bound rendering instead.
        _grouped_relation.columns = [
            LogicalColumn(
                node_type=NodeType.IDENTIFIER,
                source_column=_name,
                arena=plan_context.expressions,
            )
            for _name in _boundary_names
        ]
        previous_step_id, step_id = step_id, inner_plan.add_node(_grouped_relation)
        inner_plan.add_edge(previous_step_id, step_id)

        # The grouping has been planned. Emptied so the aggregate steps further down do
        # not plan it a second time, above the windows this time.
        _groups = []
        _aggregates = []
        _grouped_window_source = True
    else:
        _grouped_window_source = False

    if _window_specs:
        if not _grouped_window_source:
            # Refuse a window with no base table, or with more than one, while the clause
            # that wrote it is still in hand. The scan itself is NOT captured: the rewriter
            # copies the whole sub-plan below the Window node instead, which is both the
            # window's real input (WHERE included) and the post-resolution shape of it.
            #
            # Skipped over a grouped result: the boundary above IS the single relation
            # this is checking for, however many tables the grouping read.
            _find_base_scan(inner_plan)

        # Whole-partition aggregate windows (no ORDER BY/FRAME) still take the
        # broadcast-join lowering (window_to_join.py, unchanged). A framed one
        # (ORDER BY and/or FRAME present) needs a genuinely ordered, per-row
        # computation instead — see FramedWindowSink — and is built below.
        _unframed_specs = [
            (_agg_node, _partition_by)
            for _agg_node, _partition_by, _wob, _frame in _window_specs
            if _frame is None
        ]
        _framed_specs = [
            (_agg_node, _partition_by, _wob, _frame)
            for _agg_node, _partition_by, _wob, _frame in _window_specs
            if _frame is not None
        ]

        if _unframed_specs:
            # Group by distinct partition spec; same partition → one Window node
            # (shared CTE).
            _by_partition: dict = {}
            for _agg_node, _partition_by in _unframed_specs:
                _key = tuple(
                    (pb.source_column if type(pb) in expressions_with("source_column") else None)
                    or (pb.value if type(pb) in expressions_with("value") else None)
                    or format_expression(pb)
                    for pb in _partition_by
                )
                if _key not in _by_partition:
                    _by_partition[_key] = (_partition_by, [])
                _by_partition[_key][1].append(_agg_node)
            for _key, (_partition_by, _agg_nodes) in _by_partition.items():
                _window_step = WindowStep()
                _window_step.aggregates = _agg_nodes
                _window_step.partition_by = _partition_by
                previous_step_id, step_id = step_id, inner_plan.add_node(_window_step)
                inner_plan.add_edge(previous_step_id, step_id)

        if _framed_specs:
            # FramedWindowSink has no DISTINCT framing: its function tuples carry
            # (kind, out, arg, frame) only, so the modifier would vanish here and a
            # plain running aggregate would be returned in its place. Refuse it
            # while the aggregate node still says DISTINCT. (The unframed path above
            # is fine — window_to_join lowers it through the regular aggregate,
            # which honours DISTINCT.)
            for _agg_node, _partition_by, _wob, _frame in _framed_specs:
                if _agg_node.duplicate_treatment == "Distinct":
                    raise NotSupportedError(
                        compose(
                            f"{md_syntax(f'{_agg_node.value}(DISTINCT ...) OVER (ORDER BY ...)')}"
                            " is not supported - a window with an ORDER BY or frame "
                            "cannot aggregate DISTINCT values",
                            f"{md_syntax(f'{_agg_node.value}(DISTINCT ...) OVER ()')} and "
                            f"{md_syntax('OVER (PARTITION BY ...)')} without an "
                            f"{md_syntax('ORDER BY')} are supported",
                        )
                    )

            # Group by distinct PARTITION BY + window ORDER BY: functions that share
            # both need only one sorted pass (FramedWindowSink computes every one of
            # them from it), even when their FRAMES differ — the frame is per
            # function, the sort is per (partition, order).
            _by_fspec: dict = {}
            for _agg_node, _partition_by, _wob, _frame in _framed_specs:
                _pkey = tuple(format_expression(pb) for pb in _partition_by)
                _okey = tuple((format_expression(c), bool(a), bool(nf)) for c, a, nf in _wob)
                _spec_key = (_pkey, _okey)
                if _spec_key not in _by_fspec:
                    _by_fspec[_spec_key] = (_partition_by, _wob, [])
                _by_fspec[_spec_key][2].append((_agg_node, _frame))
            for _spec_key, (_partition_by, _wob, _outs) in _by_fspec.items():
                _win_rel = f"$framedwindow-{random_string(6)}"
                # INT64 is a placeholder: the true output type depends on the
                # aggregate AND its argument's type (SUM(int) is INT64, SUM(float)
                # is FLOAT64, AVG is always FLOAT64, SUM/MIN/MAX(DECIMAL128) stays
                # DECIMAL128, ...) and is not resolved until binding — the framed
                # window binder retypes the column there (ColumnTable.retype),
                # mirroring how the ranking window binder settles LAG/LEAD's.
                _outputs = [
                    (
                        _agg_node.value,
                        plan_context.columns.relation_column(
                            _win_rel, _agg_node.alias, column_type=_plt.INT64
                        ),
                        list(_agg_node.parameters or []),
                        _frame,
                    )
                    for _agg_node, _frame in _outs
                ]
                _win_step = FramedWindowStep()
                _win_step.partition_by = _partition_by
                _win_step.order_by = _wob
                _win_step.outputs = _outputs
                _win_step.output_relation = _win_rel
                _win_step.columns = []
                previous_step_id, step_id = step_id, inner_plan.add_node(_win_step)
                inner_plan.add_edge(previous_step_id, step_id)

    if _ranking_specs:
        # Group ranking functions that share the same PARTITION BY + ORDER BY into a
        # single Window node (one sort serves all of them).
        # `_window_order_by` here is the WINDOW's ORDER BY, deliberately NOT named
        # `_order_by`: the statement-level ORDER BY is built above this point, and a
        # loop variable of that name would silently overwrite it for everything
        # downstream (it did — `RANK() OVER(ORDER BY id)` lost the statement's ORDER BY).
        _by_spec: dict = {}
        for _kind, _partition_by, _window_order_by, _win_alias, _params in _ranking_specs:
            _pkey = tuple(format_expression(pb) for pb in _partition_by)
            _okey = tuple((format_expression(c), bool(a), bool(nf)) for c, a, nf in _window_order_by)
            _spec_key = (_pkey, _okey)
            if _spec_key not in _by_spec:
                _by_spec[_spec_key] = (_partition_by, _window_order_by, [])
            _by_spec[_spec_key][2].append((_kind, _win_alias, _params))
        for _spec_key, (_partition_by, _window_order_by, _outs) in _by_spec.items():
            _win_rel = f"$window-{random_string(6)}"
            # INT64 is the true type for the ranking functions. For LAG/LEAD it is a
            # placeholder: the output's type is the ARGUMENT's, which is not resolved
            # until binding — the window binder retypes the column there.
            _outputs = [
                (
                    _kind,
                    plan_context.columns.relation_column(
                        _win_rel, _win_alias, column_type=_plt.INT64
                    ),
                    _params,
                )
                for _kind, _win_alias, _params in _outs
            ]
            _win_step = WindowStep()
            _win_step.partition_by = _partition_by
            _win_step.order_by = _window_order_by
            _win_step.outputs = _outputs
            _win_step.output_relation = _win_rel
            _win_step.columns = []
            previous_step_id, step_id = step_id, inner_plan.add_node(_win_step)
            inner_plan.add_edge(previous_step_id, step_id)

    if _qualify is not None:
        # The detection loop replaced each of QUALIFY's window functions with an
        # identifier reference to the Window node's output. Point the predicate at
        # those references, by object IDENTITY — the same node object sits in both
        # `_projection` and the predicate tree, so a value-based match could
        # rewrite the wrong one when a query filters on two windows that render
        # identically.
        for _slot, _original in _qualify_window_slots:
            _qualify = _replace_node(_qualify, _original, _projection[_slot])

        qualify_step = FilterStep()
        qualify_step.condition = _qualify
        qualify_step.select_items = [_column for _column in _projection if _column.alias]
        previous_step_id, step_id = step_id, inner_plan.add_node(qualify_step)
        inner_plan.add_edge(previous_step_id, step_id)

        # Drop the window columns QUALIFY borrowed. They were only ever in
        # `_projection` to make the detection loop build a Window node for them;
        # the Filter above reads the Window's output directly, and the Project is
        # ABOVE the Filter, so removing them here keeps them out of the caller's
        # result without keeping them out of the filter's input. Leaving them in
        # returned an extra column nobody asked for — `SELECT name ... QUALIFY
        # ROW_NUMBER() OVER (...) = 1` answered two columns.
        #
        # Removing them only covers a projection that NAMES its columns. A wildcard
        # names none of them and is expanded at bind time from the relations in
        # scope — which include the Window node's output relation (a ranking window)
        # or the aggregate CTE the window-to-join rewrite builds — so `SELECT *`
        # picked the minted column straight back up. The names to skip were recorded
        # during the hoist, from what each clause NEWLY minted: reading them back off
        # the slots here would hide a window the caller also SELECTED, in the case
        # where QUALIFY's window dedups onto that one.
        del _projection[_projection_length_without_qualify:]

    if _groups is not None and _groups != []:
        if any(p.node_type == NodeType.WILDCARD for p in _projection):
            raise UnsupportedSyntaxError(
                "`SELECT *` cannot be used with **GROUP BY** — did you mean `GROUP BY ALL`?"
            )
        # WILDCARD is used to represent GROUP BY ALL, we group by all columns in the projection
        # which aren't aggregates
        if _groups == NodeType.WILDCARD:
            _groups = _group_by_all_keys(_projection, _window_output_aliases)

        _refuse_ungrouped_select_expression(
            _projection, _order_by_columns, _groups, _window_output_aliases
        )

        group_step = AggregateAndGroupStep()
        group_step.groups = _groups
        group_step.read_names = _read_names
        group_step.aggregates = _aggregates
        group_step.projection = _projection
        # None = one set over every key (a plain GROUP BY). Otherwise the explicit set
        # list, as index tuples into `groups` — see `_expand_grouping_elements`.
        group_step.grouping_sets = _grouping_sets
        previous_step_id, step_id = step_id, inner_plan.add_node(group_step)
        if previous_step_id is not None:
            inner_plan.add_edge(previous_step_id, step_id)
    # aggregates
    elif len(_aggregates) > 0:
        aggregate_step = AggregateStep()
        aggregate_step.groups = _groups
        aggregate_step.aggregates = _aggregates

        _refuse_ungrouped_select_expression(
            _projection, _order_by_columns, [], _window_output_aliases
        )

        previous_step_id, step_id = step_id, inner_plan.add_node(aggregate_step)
        if previous_step_id is not None:
            inner_plan.add_edge(previous_step_id, step_id)

    # projection
    project_step = None
    if not (
        len(_projection) == 1
        and _projection[0].node_type == NodeType.WILDCARD
        and _projection[0].except_columns is None
        and _projection[0].value is None
    ):
        for column in _projection:
            if (
                column.node_type == NodeType.LITERAL
                # A typed NULL is never a parenthesised value list — `(a, b)` always
                # carries values. `CAST(NULL AS ARRAY<E>)` folds to a NULL literal that
                # must keep ARRAY<E> (nothing downstream could recover the element type
                # otherwise), which gives it category ARRAY and would trip this refusal.
                # Exempted narrowly by absence of a value, NOT by widening the category
                # test: an array literal that HAS values still cannot be projected (its
                # materialization is broken three separate ways), and this guard is what
                # keeps that a clean error instead of a TypeError or an empty array.
                and column.value is not None
                and column.type is not None
                and column.type.category
                in (
                    LogicalCategory.ARRAY,
                    LogicalCategory.VECTOR,
                )
            ):
                if ast_branch["Select"].get("distinct"):
                    raise UnsupportedSyntaxError(
                        "A value list cannot be projected in the **SELECT** clause — did you mean **DISTINCT ON**(cols) cols **FROM** ?"
                    )
                # Names BOTH spellings: the message used to say "parenthesised"
                # at a caller who had typed `SELECT ['a','b']`, sending them to
                # look for parentheses they had not used.
                raise UnsupportedSyntaxError(
                    "A literal list cannot be projected in the **SELECT** clause, in either "
                    "`['a', 'b']` or `('a', 'b')` form. Use `UNNEST(('a', 'b'))` in the "
                    "**FROM** clause to build a relation from literals."
                )

        # ORDER BY needing to be able to order by columns not in the projection
        # whilst being able to order by aliases created by the projection means
        # we need to do specific checks
        if _order_by_columns:
            # An alias is matched ignoring case. A column or an expression is matched as
            # written: `Id` and `id` may be two columns, and where they are one the binder
            # drops the second.
            projection_aliases_lower = {
                proj_col.alias.lower() for proj_col in _projection if proj_col.alias
            }
            projection_qualified_names = {
                _qualified_name(proj_col) for proj_col in _projection if _qualified_name(proj_col)
            }
            projection_expressions = {
                format_expression(proj_col)
                for proj_col in _projection
                if proj_col.node_type != NodeType.IDENTIFIER
            }
            projection_source_columns = {
                _source_column(proj_col) for proj_col in _projection if _source_column(proj_col)
            }

            # Remove columns from ORDER BY that are directly in the projection, aliased, or have the same expression
            _order_by_columns_not_in_projection = [
                ord_col
                for ord_col in _order_by_columns
                # a position names an output column, so there is nothing to carry
                if not (ord_col.node_type == NodeType.LITERAL and ord_col.is_wildcard_order_position)
                and (
                    _qualified_name(ord_col) not in projection_qualified_names
                    # A bare column name stands for a SELECT item only when written
                    # bare: `a2.flag` is not `a1.flag`. The binder drops a carried
                    # column that turns out to be projected.
                    and (
                        (ord_col.node_type == NodeType.IDENTIFIER and ord_col.source)
                        or (
                            (_source_column(ord_col) or "").lower() not in projection_aliases_lower
                            and _source_column(ord_col) not in projection_source_columns
                        )
                    )
                    and format_expression(ord_col) not in projection_expressions
                )
            ]

            # Remove columns from ORDER BY that match the source of a wildcard in the projection
            if _projection_except_columns(_projection) is None:
                for proj_col in [pc for pc in _projection if pc.node_type == NodeType.WILDCARD]:
                    _excepted = {c.source_column.lower() for c in proj_col.except_columns or ()}
                    _order_by_columns_not_in_projection = [
                        ord_col
                        for ord_col in _order_by_columns_not_in_projection
                        if (getattr(ord_col, "source", None) or "").lower() != (proj_col.value[0] or "").lower()
                        or ord_col.source_column.lower() in _excepted
                    ]

        project_step = ProjectStep()
        project_step.columns = _projection
        project_step.passthrough_columns = _order_by_columns_not_in_projection
        project_step.except_columns = _projection_except_columns(_projection)
        project_step.hidden_columns = _hidden_window_columns
        previous_step_id, step_id = step_id, inner_plan.add_node(project_step)
        if previous_step_id is not None:
            inner_plan.add_edge(previous_step_id, step_id)

    # `SELECT * EXCEPT (...)` already returns every plain column it can be ordered by; an
    # expression over them still has to be computed and carried through.
    if project_step and project_step.except_columns and _order_by_columns_not_in_projection:
        _excepted = {c.source_column.lower() for c in project_step.except_columns}
        if any(
            identifier.source_column.lower() in _excepted
            for identifier in get_all_nodes_of_type(
                _order_by_columns_not_in_projection, (NodeType.IDENTIFIER,)
            )
        ):
            raise UnsupportedSyntaxError(
                "Cannot **ORDER BY** columns excluded by the **EXCEPT** clause in the projection."
            )
        project_step.passthrough_columns = [
            col
            for col in _order_by_columns_not_in_projection
            if col.node_type != NodeType.IDENTIFIER
        ]

    # HAVING expressions absent from the SELECT list ride through the Project so the
    # Filter above it can read them. Appended AFTER the EXCEPT/ORDER BY reconciliation
    # above — that block clears the ORDER BY pass-throughs, which must not take the
    # HAVING ones with it (the query is unexecutable without them).
    #
    # Deduped against the ORDER BY pass-throughs already present: `HAVING SUM(x) > 1
    # ORDER BY SUM(x)` hoists the same expression from both clauses, and emitting it
    # twice trips the binder's duplicate-output check (AmbiguousIdentifierError).
    if project_step is not None and _having_passthrough:
        _existing = list(project_step.passthrough_columns or [])
        _existing_keys = {format_expression(c) for c in _existing}
        for _column in _having_passthrough:
            if format_expression(_column) not in _existing_keys:
                _existing_keys.add(format_expression(_column))
                _existing.append(_column)
        project_step.passthrough_columns = _existing

    # having
    if _having:
        having_step = FilterStep()
        having_step.condition = _having
        previous_step_id, step_id = step_id, inner_plan.add_node(having_step)
        if previous_step_id is not None:
            inner_plan.add_edge(previous_step_id, step_id)

    # distinct
    if ast_branch["Select"].get("distinct"):
        distinct_step = DistinctStep()
        if isinstance(ast_branch["Select"]["distinct"], dict):
            distinct_step.on = [
                _strip_outer_nesting(c)
                for c in logical_planner_builders.build(ast_branch["Select"]["distinct"]["On"], plan_context=plan_context)
            ]
        previous_step_id, step_id = step_id, inner_plan.add_node(distinct_step)
        if previous_step_id is not None:
            inner_plan.add_edge(previous_step_id, step_id)

    # order
    if _order_by:
        order_step = OrderStep()
        order_step.order_by = _order_by
        previous_step_id, step_id = step_id, inner_plan.add_node(order_step)
        if previous_step_id is not None:
            inner_plan.add_edge(previous_step_id, step_id)

    # limit/offset
    _limit = ast_branch.get("limit")
    _offset = ast_branch.get("offset")
    if _limit or _offset:
        limit_step = LimitStep()
        limit_step.limit = _limit_value(_limit, "LIMIT", plan_context=plan_context)
        limit_step.offset = _limit_value(_offset, "OFFSET", plan_context=plan_context)
        previous_step_id, step_id = step_id, inner_plan.add_node(limit_step)
        if previous_step_id is not None:
            inner_plan.add_edge(previous_step_id, step_id)

    # add the exit node
    exit_node = ExitStep()
    exit_node.columns = _projection
    exit_node.hidden_columns = _hidden_window_columns
    previous_step_id, step_id = step_id, inner_plan.add_node(exit_node)
    if previous_step_id is not None:
        inner_plan.add_edge(previous_step_id, step_id)

    return inner_plan


"""
STATEMENT PLANNERS
"""


def process_join_tree(join: dict, *, plan_context) -> PlanStep:
    """
    Processes a join tree from the AST and returns a PlanStep representing the join.
    """

    def extract_join_type(join: dict) -> str:
        """
        Extracts the type of the join from the AST node representing the join.
        """
        join_operator = join["join_operator"]

        if join_operator == {"Join": "Natural"}:
            return "natural join"
        elif join_operator == "CrossJoin":
            return "cross join"
        elif join_operator == {"Join": "None"}:
            return "cross join"

        join_operator = next(iter(join["join_operator"]))

        return {
            "Anti": "left anti",  # ANTI JOIN is a LEFT ANTI JOIN
            "AsOf": "asof",
            "FullOuter": "full outer",
            "Join": "inner",
            "Inner": "inner",
            "LeftAnti": "left anti",
            "Left": "left outer",
            "LeftOuter": "left outer",
            "LeftSemi": "left semi",
            "RightAnti": "right anti",  # not supported
            "Right": "right outer",
            "RightOuter": "right outer",
            "RightSemi": "right semi",  # not supported
            "Semi": "left semi",  # SEMI JOIN is a LEFT SEMI JOIN
            "CrossJoin": "cross join",  # should never match, here for completeness
            "Natural": "natural join",  # should never match, here for completeness
        }.get(join_operator)

    def extract_join_condition(join: dict, *, plan_context) -> Tuple[Optional[str], Optional[List[str]]]:
        """
        Extracts the join's limiting condition from the AST node representing the join.
        """
        join_operator = join["join_operator"]
        if not isinstance(join_operator, dict):
            return None, None

        join_on = None
        join_using = None

        join_operator = next(iter(join_operator))
        join_condition = next(iter(join["join_operator"][join_operator]))
        if join_condition == "On":
            join_on = _strip_on_nesting(
                logical_planner_builders.build(
                    join["join_operator"][join_operator][join_condition],
                    plan_context=plan_context,
                )
            )
            # A conjunct with no column reference at all (a bare literal like
            # `AND FALSE`, anywhere in the AND-tree) has no join key to extract
            # and no column for a Filter step to carry it on — the optimizer's
            # predicate-pushdown machinery has nowhere to route it and silently
            # drops it between planning and execution. Reject at plan time
            # instead, mirroring the same rule already enforced for WHERE.
            _validate_where_clause_expression(
                join_on, clause_label="JOIN condition", example_prefix="ON "
            )
            _refuse_aggregates_before_grouping(join_on, "a **JOIN** condition")
        if join_condition == "Using":
            join_using = [
                logical_planner_builders.build(identifier[0], plan_context=plan_context)
                for identifier in join["join_operator"][join_operator][join_condition]
            ]

        return join_on, join_using

    def create_unnest_node(join: dict, join_step: PlanStep, function: str = "UNNEST", *, plan_context) -> PlanStep:
        """
        Extracts information for an UNNEST dataset from the AST node representing the join.

        Shared by UNNEST (expand an ARRAY column) and CIDR_UNNEST (expand a CIDR
        block into one row per address). Both are the same PLAN shape — one value
        per parent row fanning out to many rows — and differ only in the expansion
        rule, so they share this node type rather than adding a second one. A
        distinct LogicalPlanStepType would need a matching `visit_` in the binder
        or it would silently pass through unbound, and the three optimizer
        strategies that treat Unnest as a barrier want identical treatment for
        both. `unnest_function` is what the binder and compiler branch on.
        """
        if join_step.type != "cross join":
            raise UnsupportedSyntaxError(f"**JOIN** on {function} only supported for CROSS joins. Write it as a **CROSS JOIN**.")
        unnest_column = logical_planner_builders.build(join["relation"]["Table"]["args"]["args"][0], plan_context=plan_context)
        if join["relation"]["Table"].get("alias") is None:
            raise UnnamedColumnError(
                f"Column created by {function} has no name, use AS to name the column."
            )
        unnest_alias = join["relation"]["Table"]["alias"]["name"]["value"]

        # An UNNEST JOIN is its own step: a NEW Unnest carrying the join's type.
        return UnnestStep(
            type=join_step.type,
            unnest_column=unnest_column,
            unnest_alias=unnest_alias,
            unnest_function=function,
            alias=f"$unnest-{random_string(6)}",
        )

    join_step = JoinStep()

    join_step.type = extract_join_type(join)

    if join_step.type in ("right semi", "right anti"):
        raise UnsupportedSyntaxError(
            f"{join_step.type.upper()} **JOIN** not supported, use LEFT variations only."
        )

    if join_step.type == "asof":
        asof_payload = join["join_operator"]["AsOf"]
        join_step.asof_condition = _strip_outer_nesting(
            logical_planner_builders.build(asof_payload["match_condition"], plan_context=plan_context)
        )
        constraint = asof_payload.get("constraint", "None")
        if isinstance(constraint, dict) and "On" in constraint:
            join_step.on = _strip_on_nesting(
                logical_planner_builders.build(constraint["On"], plan_context=plan_context)
            )
        elif isinstance(constraint, dict) and "Using" in constraint:
            # ASOF takes its equality keys in ON (architect, 2026-10-10). USING was
            # accepted without being designed, and it bypassed the type check ON
            # applies: `USING (arr_str)` on an ARRAY column answered 0 rows where
            # `ON a.arr_str = b.arr_str` is refused.
            raise UnsupportedSyntaxError(
                "**ASOF JOIN** takes its equality keys in **ON**, not **USING**. "
                "Write `MATCH_CONDITION(...) ON left.key = right.key`."
            )
    else:
        join_step.on, join_step.using = extract_join_condition(join, plan_context=plan_context)

    if not join_step.on and not join_step.using and join_step.type in ("left outer", "right outer"):
        raise UnsupportedSyntaxError(
            f"{join_step.type.upper()} **JOIN** must have an ON or **USING** clause. Add `ON left.key = right.key`, or `USING (key)` when both sides name the column the same way."
        )

    # JOIN UNNEST needs to be handled differently
    if "Table" in join.get("relation", {}):
        relation_name = ".".join(
            logical_planner_builders.build(p, plan_context=plan_context).value for p in join["relation"]["Table"]["name"]
        )
        if relation_name.upper() in ("UNNEST", "CIDR_UNNEST"):
            join_step = create_unnest_node(join, join_step, relation_name.upper(), plan_context=plan_context)

    return join_step


def create_node_relation(relation: dict, *, plan_context):
    # A GRAPH_TABLE is planned as the subquery its pattern lowers to; from here
    # on it IS that subquery. Every FROM item and every join's right side comes
    # through this function, so this is the one place it has to happen.
    from opteryx.planner.graph_table import expand_graph_table

    relation = expand_graph_table(relation, plan_context)

    sub_plan = LogicalPlan(plan_context)
    root_node = None

    relation_name = None
    if "Table" in relation["relation"]:
        # Planner-synthesized relations (no FROM, rewrites) carry no `sample` key.
        sample = relation["relation"]["Table"].get("sample")
        if sample is not None:
            # Parsed but never planned: refuse it rather than silently return every row.
            keyword = "SAMPLE" if next(iter(sample.values()))["modifier"] == "Sample" else "TABLESAMPLE"
            raise UnsupportedSyntaxError(
                f"**{keyword}** is not supported. For a fixed number of random rows use "
                "`ORDER BY RANDOM() LIMIT n`; for roughly a fraction of rows use "
                "`WHERE RANDOM() < fraction`."
            )
        relation_name = ".".join(
            logical_planner_builders.build(p, plan_context=plan_context).value for p in relation["relation"]["Table"]["name"]
        )

    if "Derived" in relation["relation"]:
        if relation["relation"]["Derived"]["subquery"]:
            subquery = relation["relation"]["Derived"]
            derived_query = _unwrap_parenthesised_query(subquery["subquery"])
            if not _is_plain_values(derived_query):
                # SUBQUERY nodes wrap other queries and the result is available as a relation in
                # the parent query.
                subquery_step = SubqueryStep()
                if subquery["alias"] is None:
                    subquery_step.alias = f"$subquery-{random_string(6)}"
                else:
                    subquery_step.alias = subquery["alias"]["name"]["value"]
                step_id = sub_plan.add_node(subquery_step)

                subquery_plan = plan_query(subquery["subquery"], plan_context=plan_context)
                exit_node = subquery_plan.exit_point()
                subquery_step.columns = subquery_plan[exit_node].columns
                if subquery["alias"] is not None:
                    _apply_column_aliases(
                        [col["name"]["value"] for col in subquery["alias"]["columns"]],
                        subquery_step.columns,
                        subquery_step.alias,
                    )
                subquery_plan.remove_node(exit_node, heal=True)

                sub_plan.absorb(subquery_plan)
                subquery_entry_id = subquery_plan.exit_point()
                sub_plan.add_edge(subquery_entry_id, step_id)

                root_node = step_id
                relation["step_id"] = step_id
            else:
                # VALUES nodes are where the relation is defined within the SQL statement.
                # e.g. SELECT * FROM (VALUES(1),(2)) AS numbers (number)
                #
                # We have the name of the relation (alias), the column names (columns) and the
                # values in each row (values)
                values_step = FunctionDatasetStep(
                    function="VALUES"
                )
                alias = subquery["alias"]
                values_step.alias = (
                    f"$values-{random_string(6)}" if alias is None else alias["name"]["value"]
                )
                values_step.values = [
                    tuple(logical_planner_builders.build(value, plan_context=plan_context) for value in row["content"])
                    for row in derived_query["body"]["Values"]["rows"]
                ]
                # Either every column is named or none is. With no column list the
                # columns are `column_1` .. `column_n`, n from the first row; the
                # binder holds every row, and a column list, to that width.
                values_step.column_aliases = tuple(
                    col["name"]["value"] for col in (alias["columns"] if alias else ())
                ) or tuple(
                    f"column_{i}" for i in range(1, len(values_step.values[0]) + 1)
                )
                step_id = sub_plan.add_node(values_step)
                root_node = step_id
        else:  # pragma: no cover
            raise NotImplementedError(relation["relation"]["Derived"])

    elif "Table" not in relation["relation"]:
        # Every FROM item below is a `Table` (a named relation, possibly with args).
        # Anything else is a table factor we have no lowering for. Say so, rather
        # than indexing ["Table"] on it and surfacing a raw KeyError: the statement
        # parsed fine, so this is unsupported syntax, not an internal fault.
        factor = next(iter(relation["relation"]))
        if factor == "NestedJoin":
            raise UnsupportedSyntaxError(
                "Parenthesised joins in **FROM** are not supported. Write the joins "
                "in sequence without the brackets - Opteryx associates them to the "
                "left, which is what the brackets would mean here anyway."
            )
        raise UnsupportedSyntaxError(
            f"**{factor}** is not a supported **FROM** item."
        )

    elif relation["relation"]["Table"]["args"]:
        # If we have args, we're a function dataset (like UNNEST)
        function = relation["relation"]["Table"]
        function_name = relation_name.upper()

        # READ_JSONL/READ_PARQUET/READ_CSV/READ_AVRO/READ_ORC/READ_VORTEX derive their column names from the file's
        # schema at bind time (not yet implemented), so unlike UNNEST/VALUES/
        # GENERATE_SERIES they don't require an AS alias(columns) clause to name
        # their output columns.
        # GENERATE_SERIES is likewise exempt: with no alias its relation and its one
        # column are both named `generate_series`, as DuckDB names them.
        requires_column_alias = function_name not in (
            "READ_JSONL", "READ_PARQUET", "READ_CSV", "READ_AVRO", "READ_ORC", "READ_VORTEX",
            "GENERATE_SERIES",
        )

        if function["alias"] is None and requires_column_alias:
            from opteryx.exceptions import UnnamedColumnError

            raise UnnamedColumnError(
                f"Column or Relation created by {function_name} has no name, use AS to give it a name."
            )

        # A function dataset is COMPUTED, not read from files, so it has no
        # reader to honour a per-scan IO setting. Validate the hints here too —
        # without this, `WITH(anything)` on a function dataset was discarded
        # silently, garbage included.
        function_step_hints, function_step_settings = _parse_table_hints(
            function["with_hints"], relation_name,
            plan_context=plan_context,
        )
        if function_step_settings:
            names = ", ".join(md_column(name) for name in sorted(function_step_settings))
            raise UnsupportedSyntaxError(
                compose(
                    f"{names} cannot be set on {md_column(relation_name)}",
                    f"{md_syntax(function_name)} computes its rows rather than "
                    "reading them, so it has no IO to shape",
                )
            )

        function_step = FunctionDatasetStep(
            function=function_name
        )
        function_step.hints = function_step_hints
        if function_name == "UNNEST":
            function_step.alias = f"$unnest-{random_string(6)}"
            function_step.relation = function_step.alias
            function_step.unnest_target = function["alias"]["name"]["value"]
        elif function_name == "GENERATE_SERIES" and function["alias"] is None:
            function_step.alias = "generate_series"
            function_step.series_column = "generate_series"
        elif function["alias"] is not None:
            function_step.alias = function["alias"]["name"]["value"]
            if function_name == "GENERATE_SERIES":
                # Ruled (2026-08-22): the table form exposes ONE column NAMED BY
                # ITS ALIAS; there is no `AS name(column)` form. Refuse it here —
                # binding the alias as the column regardless used to surface as a
                # baffling ColumnNotFoundError on the name the user declared.
                if function["alias"]["columns"]:
                    raise UnsupportedSyntaxError(
                        "GENERATE_SERIES exposes one column, named by its alias — "
                        "there is no `AS name(column)` form. Write `AS gx` and "
                        "reference `gx`."
                    )
                # The column name is captured HERE, at declaration, because a
                # CTE/view splice renames `alias` for uniqueness
                # (rename_relations) and the column name must not follow it —
                # re-deriving it from the live alias at bind time is what broke
                # every CTE over GENERATE_SERIES.
                function_step.series_column = function_step.alias
        else:
            # An unaliased file reader. Named here, not at bind: a set operation or join
            # collects the names of its legs' relations while the plan is being built.
            function_step.alias = f"${function_name.lower()}-{random_string(6)}"

        args = []
        named_args = {}
        for arg in function["args"]["args"]:
            if "Named" in arg:
                named = arg["Named"]
                named_args[named["name"]["value"]] = logical_planner_builders.build(named["arg"], plan_context=plan_context)
            else:
                args.append(logical_planner_builders.build(arg, plan_context=plan_context))
        function_step.args = args
        function_step.named_args = named_args
        if function["alias"] is not None:
            function_step.column_aliases = tuple(
                col["name"]["value"] for col in function["alias"]["columns"]
            )

        step_id = sub_plan.add_node(function_step)
        root_node = step_id
        relation["step_id"] = step_id
    else:
        # SCAN nodes are where we read relations; these can be from memory, disk or a remote
        # system. This has many physical implementations but at this point all we have is the
        # name/location of the relation (relation), what the relation is called inside the
        # query (alias) and if there are any hints (hints)
        from_step = ScanStep()
        table = relation["relation"]["Table"]
        from_step.relation = relation_name
        from_step.alias = (
            from_step.relation if table["alias"] is None else table["alias"]["name"]["value"]
        )
        from_step.hints, from_step.hint_settings = _parse_table_hints(
            table["with_hints"], relation_name, plan_context=plan_context)

        # Extract and validate AT / VERSION clause if present
        version_clause = table.get("version")
        if version_clause is not None:
            # Three forms, three destinations, decided once: a TAG names a
            # snapshot the catalog resolves by name, VERSION AS OF names one
            # directly, and everything else is a point in time. The tag test
            # comes first because its clause arrives as `AT(TAG => ...)` - the
            # rewriter's carrier for a name the VERSION AS OF grammar cannot
            # hold - and would otherwise fall through to the timestamp arm and
            # be reported as a bad date.
            if logical_planner_builders.is_tag_clause(version_clause):
                from_step.version_tag = logical_planner_builders.extract_timetravel_tag(
                    version_clause
                )
            elif logical_planner_builders.is_version_as_of_clause(version_clause):
                from_step.version = logical_planner_builders.extract_timetravel_version(
                    version_clause,
                    plan_context=plan_context,
                )
            else:
                from_step.at_date = logical_planner_builders.extract_timetravel_timestamp(
                    version_clause,
                    plan_context=plan_context,
                )

        step_id = sub_plan.add_node(from_step)

        if table["alias"] is not None and table["alias"]["columns"]:
            # `t AS p(a, b)` is `(SELECT * FROM t) AS p(a, b)`. The table's columns are not
            # known until it is bound, so visit_subquery applies the names.
            from_step.alias = from_step.relation
            subquery_step = SubqueryStep()
            subquery_step.alias = table["alias"]["name"]["value"]
            subquery_step.columns = [Wildcard(arena=plan_context.expressions)]
            subquery_step.column_aliases = tuple(
                col["name"]["value"] for col in table["alias"]["columns"]
            )
            scan_id, step_id = step_id, sub_plan.add_node(subquery_step)
            sub_plan.add_edge(scan_id, step_id)

        root_node = step_id
        relation["step_id"] = step_id

    # joins
    _joins = relation.get("joins", [])
    for join in _joins:
        # this is the convention: select * from LEFT join RIGHT

        join_step = process_join_tree(join, plan_context=plan_context)

        if join_step.node_type == LogicalPlanStepType.Unnest:
            # UNNEST joins don't have a LEFT and RIGHT side
            join_step_id = sub_plan.add_node(join_step)
            sub_plan.add_edge(root_node, join_step_id, EdgeRole.LEFT)
            root_node = join_step_id
            continue

        right_node_id, right_plan = create_node_relation(join, plan_context=plan_context)

        # add the left and right relation names - we sometimes need these later
        join_step.left_relation_names = get_subplan_schemas(sub_plan)
        join_step.left_readers = get_subplan_reads(sub_plan)
        join_step.right_relation_names = get_subplan_schemas(right_plan)
        join_step.right_readers = get_subplan_reads(right_plan)

        # add the right side of the join
        sub_plan.absorb(right_plan)

        join_step_id = sub_plan.add_node(join_step)

        # add the from table as the left side of the join
        sub_plan.add_edge(root_node, join_step_id, EdgeRole.LEFT)
        sub_plan.add_edge(right_node_id, join_step_id, EdgeRole.RIGHT)

        root_node = join_step_id

    return root_node, sub_plan


def plan_explain(statement, *, plan_context, **kwargs) -> LogicalPlan:
    plan = LogicalPlan(plan_context)
    explain_node = ExplainStep()
    explain_node.analyze = statement["Explain"]["analyze"]
    # The tabular operator tree is the only EXPLAIN output. Any other FORMAT
    # the parser accepts (e.g. TREE) is refused rather than silently answered
    # with the tree.
    explain_format = statement["Explain"].get("format")
    if explain_format is not None:
        requested = str(explain_format.get("Keyword")).upper()
        if requested != "TEXT":
            raise UnsupportedSyntaxError(f"{requested} format is not supported")

    explain_id = plan.add_node(explain_node)

    # The explained statement is not necessarily a SELECT. Dispatch it through
    # the same builder table the top level uses rather than assuming plan_query:
    # `EXPLAIN INSERT ...` and `EXPLAIN MERGE ...` have no query `body` to read
    # and used to die on a raw KeyError deep inside plan_query, naming nothing.
    inner = statement["Explain"]["statement"]
    inner_root = next(iter(inner))
    if explain_node.analyze and inner_root != "Query":
        # ANALYZE gets its numbers by RUNNING the statement. For anything that
        # writes, that would make an EXPLAIN mutate the table - a surprise no
        # plan-inspection command should be able to spring. Refused rather than
        # silently executed, and rather than silently reporting nothing.
        raise UnsupportedSyntaxError(
            f"**EXPLAIN ANALYZE** cannot be used on a **{inner_root.upper()}** "
            "statement: ANALYZE measures a statement by running it, and this one "
            "writes. Use **EXPLAIN** without **ANALYZE** to see the plan."
        )
    builder = QUERY_BUILDERS.get(inner_root)
    if builder is None:
        raise UnsupportedSyntaxError(
            f"**EXPLAIN** does not support **{inner_root.upper()}** statements."
        )
    sub_plan = builder(inner, plan_context=plan_context)
    sub_plan_id = sub_plan.exit_point()
    plan.absorb(sub_plan)
    plan.add_edge(sub_plan_id, explain_id)

    return plan


def plan_query(statement: dict, *, plan_context) -> LogicalPlan:
    """ """

    root_node = statement
    if "Query" in root_node:
        root_node = root_node["Query"]

    with_clause = root_node.get("with")
    if with_clause and with_clause is not plan_context.statement_with:
        return _plan_scoped_query(root_node, with_clause, plan_context=plan_context)

    unwrapped = _unwrap_parenthesised_query(root_node)
    if unwrapped is not root_node:
        return plan_query(unwrapped, plan_context=plan_context)

    # set operations (UNION, INTERSECT, EXCEPT)
    if "SetOperation" in root_node["body"]:
        set_operation = root_node["body"]["SetOperation"]

        op_type = set_operation["op"]
        if op_type == "Union":
            set_op_node = UnionStep()
        elif op_type == "Intersect":
            set_op_node = IntersectStep()
        elif op_type == "Except":
            set_op_node = ExceptStep()
        else:
            raise UnsupportedSyntaxError(f"Unsupported SET operator '{op_type}'. **UNION**, **UNION ALL**, **EXCEPT** and **INTERSECT** are the supported forms.")

        set_op_node.modifier = (
            None if set_operation["set_quantifier"] == "None" else set_operation["set_quantifier"]
        )
        plan = LogicalPlan(plan_context)
        step_id = plan.add_node(set_op_node)
        head_nid = step_id

        left_plan = inner_query_planner(set_operation["left"], plan_context=plan_context)
        from opteryx.planner.relation_resolver import UNION_ALIAS_PREFIX
        from opteryx.planner.relation_resolver import rename_relations

        left_plan = rename_relations(left_plan, prefix=UNION_ALIAS_PREFIX, plan_context=plan_context)
        plan.absorb(left_plan)
        subquery_entry_id = left_plan.exit_point()
        # Legs are labelled at creation (architect ruling 2026-09-27): EXCEPT and
        # INTERSECT are not symmetric, and a UNION's output columns are its LEFT
        # leg's. The heal below carries the label onto the leg's real input.
        plan.add_edge(subquery_entry_id, step_id, EdgeRole.LEFT)
        _close_set_operation_leg(plan, subquery_entry_id, plan_context=plan_context)

        right_plan = inner_query_planner(set_operation["right"], plan_context=plan_context)

        # Both sides must present the same number of columns. The binder checks this
        # too (binder/set_ops.py `_validate_set_operation_types`), but only UNION ever
        # reaches it: plan_rewriter rewrites non-wildcard INTERSECT/EXCEPT into semi-
        # and anti-joins BEFORE binding, and that rewrite builds its ON condition from
        # the LEFT side's column names alone — so a wider right side simply had its
        # extra columns ignored, and `SELECT id FROM $planets INTERSECT SELECT id, name
        # FROM $planets` answered 9 rows instead of refusing.
        #
        # Checking here rather than in the two rewrite strategies keeps ONE rule for
        # all three operators, and puts it where the node still exists whatever runs
        # later. The binder's check is not redundant: it is the only one that can count
        # a WILDCARD leg, which is exactly what this cannot (see
        # `_set_operation_leg_arity` — None is "ask the binder", not zero).
        left_arity = _set_operation_leg_arity(left_plan)
        right_arity = _set_operation_leg_arity(right_plan)
        if left_arity is not None and right_arity is not None and left_arity != right_arity:
            # Same class and wording as the binder's check, so one rule reads as one
            # rule no matter which phase catches it.
            raise ValueError(
                f"{op_type.upper()}: column count mismatch — left has {left_arity}, right has {right_arity}"
            )

        _name_leg_columns_apart(right_plan)
        right_plan = rename_relations(right_plan, prefix=UNION_ALIAS_PREFIX, plan_context=plan_context)
        plan.absorb(right_plan)
        subquery_entry_id = right_plan.exit_point()
        plan.add_edge(subquery_entry_id, step_id, EdgeRole.RIGHT)
        _close_set_operation_leg(plan, subquery_entry_id, plan_context=plan_context)

        # UNION ALL
        if set_op_node.modifier != "All":
            distinct = DistinctStep()
            head_nid, step_id = step_id, plan.add_node(distinct)
            plan.add_edge(head_nid, step_id)

        # A set operation's output shape is its LEFT leg's — taken from that leg's own
        # EXIT node, which is what the leg declares it projects. This used to take the
        # first Project node found in the leg's GRAPH, which is a different node as
        # soon as the leg contains a subquery: `SELECT id FROM (SELECT id, name FROM
        # $planets) AS x UNION ALL ...` picked the subquery's two columns for a leg
        # that projects one, and the query died at compile time with "a UNION leg
        # narrower than the union schema" — the union's own declaration blamed on the
        # leg. See `_set_operation_leg_columns`.
        #
        # A BARE wildcard: `value` MUST be None. A non-None `value` marks a QUALIFIED
        # wildcard (`rel.*`) and binder.visit_exit then expands only columns whose
        # origin matches `value[0]` — `(None,)` matches no relation, so the EXIT bound
        # to zero columns and the set operation failed with that same misleading error.
        # Reached when the left leg declares no columns at all.
        columns = _set_operation_leg_columns(left_plan) or [Wildcard(arena=plan_context.expressions)]

        # order
        if root_node.get("order_by"):
            order_step = _set_operation_order_step(
                root_node["order_by"], columns, plan_context=plan_context
            )
            head_nid, step_id = step_id, plan.add_node(order_step)
            plan.add_edge(head_nid, step_id)

        # limit/offset
        if root_node.get("limit_clause"):
            _limit = root_node["limit_clause"].get("LimitOffset", {}).get("limit")
            _offset = root_node["limit_clause"].get("LimitOffset", {}).get("offset")

            if _offset:
                _offset = _offset.get("value")
            if _limit or _offset:
                limit_step = LimitStep()
                limit_step.limit = _limit_value(_limit, "LIMIT", plan_context=plan_context)
                limit_step.offset = _limit_value(_offset, "OFFSET", plan_context=plan_context)
                head_nid, step_id = step_id, plan.add_node(limit_step)
                if head_nid is not None:
                    plan.add_edge(head_nid, step_id)

        # add the exit node
        exit_node = ExitStep()
        exit_node.columns = columns
        head_nid, step_id = step_id, plan.add_node(exit_node)
        if head_nid is not None:
            plan.add_edge(head_nid, step_id)

        # The SAME frozen list as the EXIT's: the binder publishes the set op's settled
        # columns to the steps sharing it (binder/set_ops.py _steps_sharing_columns).
        set_op_node.columns = exit_node.columns
        set_op_node.left_relation_names = get_subplan_schemas(left_plan)
        set_op_node.right_relation_names = get_subplan_schemas(right_plan)

        return plan

    # we do some minor AST rewriting
    if root_node.get("limit_clause"):
        root_node["body"]["limit"] = root_node["limit_clause"].get("LimitOffset", {}).get("limit")
        root_node["body"]["offset"] = root_node["limit_clause"].get("LimitOffset", {}).get("offset")
    root_node["body"]["order_by"] = root_node.get("order_by", None)

    planned_query = inner_query_planner(root_node["body"], plan_context=plan_context)

    # DEBUG: print("LOGICAL PLAN")
    # DEBUG: print(planned_query.draw())

    return planned_query


def plan_set_variable(statement, *, plan_context, **kwargs):
    root_node = "SingleAssignment"
    statement = statement["Set"]
    plan = LogicalPlan(plan_context)
    set_step = SetStep(
        variable=extract_variable(statement[root_node]["variable"]),
        value=extract_value(statement[root_node]["values"], plan_context=plan_context),
    )
    plan.add_node(set_step)
    return plan


def plan_show_columns(statement, *, plan_context, **kwargs):
    root_node = "ShowColumns"
    plan = LogicalPlan(plan_context)

    from_step = ScanStep()
    table = statement[root_node]["show_options"]["show_in"]["parent_name"]
    from_step.relation = ".".join(part["Identifier"]["value"] for part in table)
    from_step.alias = from_step.relation
    step_id = plan.add_node(from_step)

    show_step = ShowColumnsStep()
    show_step.extended = statement[root_node]["extended"]
    show_step.full = statement[root_node]["full"]
    show_step.relation = from_step.relation
    previous_step_id, step_id = step_id, plan.add_node(show_step)
    plan.add_edge(previous_step_id, step_id)

    _filter = statement[root_node]["show_options"].get("filter_position")
    if _filter:
        _filter = _filter["Suffix"]
        filter_node = FilterStep()
        filter_node.condition = extract_simple_filter(_filter, "name", plan_context=plan_context)
        previous_step_id, step_id = step_id, plan.add_node(filter_node)
        plan.add_edge(previous_step_id, step_id)
        raise UnsupportedSyntaxError(
            compose(
                f"{md_syntax('SHOW COLUMNS')} cannot be filtered with a "
                f"{md_syntax('WHERE')} clause",
                f"List the columns with {md_syntax('SHOW COLUMNS FROM')} and the table "
                f"name, then filter the result by wrapping it as a subquery",
            )
        )

    return plan


def _plan_virtual_dataset_scan(
    relation: str, internal_relation: bool, *, plan_context, condition=None
) -> LogicalPlan:
    """`SELECT * FROM <virtual dataset> [WHERE <condition>]`, built by the planner
    rather than typed.

    Shared by the `SHOW` forms that are just a wildcard read of a virtual dataset,
    so `SHOW VARIABLES` and `SHOW USER` cannot drift into producing different plan
    shapes for the same job. `condition`, when given, is planned as a Filter
    between the scan and the exit (`SHOW FUNCTIONS LIKE '...'`).
    """
    plan = LogicalPlan(plan_context)

    from_step = ScanStep()
    from_step.relation = relation
    from_step.alias = relation
    # For a relation in INTERNAL_ONLY_DATASETS, binder.visit_scan rejects the scan
    # unless this flag marks it as planner-built rather than user-typed.
    from_step.internal_relation = internal_relation
    step_id = plan.add_node(from_step)

    if condition is not None:
        filter_node = FilterStep()
        filter_node.condition = condition
        previous_step_id, step_id = step_id, plan.add_node(filter_node)
        plan.add_edge(previous_step_id, step_id)

    exit_node = ExitStep()
    # A BARE wildcard: `value` must be None. A non-None `value` marks a QUALIFIED
    # wildcard (`rel.*`) and binder.visit_exit then expands only columns whose
    # origin matches `value[0]` — so `(None,)` silently expands to nothing.
    exit_node.columns = [Wildcard(arena=plan_context.expressions)]
    previous_step_id, step_id = step_id, plan.add_node(exit_node)
    plan.add_edge(previous_step_id, step_id)

    return plan


def _plan_show_manifest(table_name: str, *, plan_context) -> LogicalPlan:
    """`SHOW MANIFEST FOR <table>` — Scan (bound for permission/manifest loading
    only, never read) -> ShowManifest (materializes the already-bound Manifest).

    No Exit node: this mirrors plan_show_columns exactly, not
    _plan_virtual_dataset_scan — ShowManifest is a non-pipeline special op
    answered directly from binder-attached metadata (serial_engine.py calls
    `head_node(None)`), not a normal Scan of real row data run through the
    native pipeline. An Exit node here would make Exit the plan's head, which
    is not a special op, and misroute the whole query into the native
    compiler, which has no operator for ShowManifestNode.

    `SHOW` has no WHERE/column-list grammar in the first place, so there is
    no filter/projection this builder needs to guard against.
    """
    plan = LogicalPlan(plan_context)

    from_step = ScanStep()
    from_step.relation = table_name
    from_step.alias = table_name
    from_step.hints = []
    # binder.visit_scan reads this to (a) additionally require the owner-only
    # MANIFEST permission beside the normal READ gate and (b) never compile a
    # real file scan for this Scan — the bound Manifest IS the answer.
    from_step.for_manifest_only = True
    step_id = plan.add_node(from_step)

    show_step = ShowManifestStep()
    show_step.relation = table_name
    previous_step_id, step_id = step_id, plan.add_node(show_step)
    plan.add_edge(previous_step_id, step_id)

    return plan


# The three statements answered from a relation's commit history rather than
# its rows: `SHOW <word> FOR <table>` -> (the Show node above the Scan, the
# view of the history the Scan is asked to load - see `history_view` below).
_HISTORY_STATEMENTS = {
    "SNAPSHOTS": (LogicalPlanStepType.ShowSnapshots, "snapshots"),
    # The receipts: what each commit read, and at which version
    # (opteryx-catalog PROVENANCE_DESIGN.md S6.1).
    "LINEAGE": (LogicalPlanStepType.ShowLineage, "lineage"),
    # The standing list: what the current content is built from. Not a
    # history at all - it is a field on the dataset document - but it is
    # answered through the same Scan shape because that shape is what binds a
    # relation for its metadata without reading its rows.
    "SOURCES": (LogicalPlanStepType.ShowSources, "sources"),
}


def _plan_show_history(
    table_name: str, word: str, include_expired: bool = False, *, plan_context
) -> LogicalPlan:
    """`SHOW [ALL] SNAPSHOTS|LINEAGE|SOURCES FOR <table>` — Scan (bound for the
    commit history only, never read) -> ShowSnapshots / ShowLineage /
    ShowSources.

    Same plan shape and the same no-Exit-node reasoning as _plan_show_manifest
    above: a special op answered from what the binder attached, kept off the
    native compiler, which has no operator for any of the three Show nodes.

    It differs from SHOW MANIFEST in what the Scan below is asked for. The
    Manifest is already loaded by an ordinary bind, so that statement consumes
    state the Scan would have produced anyway; a relation's snapshot history is
    NOT, and `for_snapshots_only` makes the connector fetch it (a second catalog
    round trip) while skipping the manifest read the Scan would otherwise do.
    `history_view` says WHICH reading of it the statement wants, so the Scan
    loads that one and the Show node above consumes exactly that.
    """
    node_type, history_view = _HISTORY_STATEMENTS[word]
    # The ALL form is a different view of the same history, not a different
    # statement: same node, same Scan shape, a wider load and a wider output.
    # Naming it here is what makes the binder gate it at MANIFEST and hand the
    # connector the loader that reads tombstones.
    if include_expired:
        history_view = "snapshots_all"
    plan = LogicalPlan(plan_context)

    from_step = ScanStep()
    from_step.relation = table_name
    from_step.alias = table_name
    from_step.hints = []
    # binder.visit_scan reads this to (a) load the commit history in place of the
    # Manifest and (b) never compile a real file scan for this Scan — the history
    # IS the answer. Unlike for_manifest_only it adds no permission beyond READ:
    # a snapshot row is commit metadata about a relation the caller can already
    # read, and exposes no file paths or storage layout. The receipts and the
    # source list are held to the same bar for the same reason, with the names
    # they carry elided per name where the caller cannot READ them (S4.4) -
    # that is done where the rows are consumed, not by a stricter gate here.
    from_step.for_snapshots_only = True
    from_step.history_view = history_view
    step_id = plan.add_node(from_step)

    show_step = step_classes()[node_type]()
    show_step.relation = table_name
    # Carried on the Show node as well as the Scan: the Scan's copy picks the
    # loader, this one picks the output schema, and both being the same value
    # from the same place is what stops the rows and the schema disagreeing
    # about which shape the statement is.
    show_step.history_view = history_view
    previous_step_id, step_id = step_id, plan.add_node(show_step)
    plan.add_edge(previous_step_id, step_id)

    return plan


def _plan_show_triggers(table_name: str, *, plan_context) -> LogicalPlan:
    """`SHOW TRIGGERS FOR <holder>` — desugars to
    `SELECT * FROM <workspace>.information_schema.triggers
     WHERE trigger_holder = '<collection.name>'`.

    The holder is what the trigger hangs off: a dataset for a commit trigger,
    the task itself for a schedule or signal trigger. A commit trigger's holder
    IS its `event_object_table`, so for a table this reads exactly as it did;
    for a task it lists the trigger the task is fired by.

    Not a virtual dataset like SHOW USER/GRANTS: those read only session
    variables, while triggers live in the workspace's catalog, which is only
    reachable through the workspace's connector — i.e. through an
    information_schema scan. The table name supplies the workspace, which is
    why the bare `SHOW TRIGGERS` form is rejected in plan_show_variables (the
    planner has no session default workspace to scan).

    The filter lands on `trigger_holder`, a pushable key column of the
    triggers reader, so the predicate-pushdown pass turns it into skipped
    catalog round trips rather than a post-hoc row filter.
    """
    workspace, _, relative = table_name.partition(".")
    if not relative:
        raise UnsupportedSyntaxError(
            "`SHOW TRIGGERS FOR <table>` requires a workspace-qualified table "
            "or task name, e.g. `SHOW TRIGGERS FOR opteryx.test.pypi`."
        )
    relation = f"{workspace}.information_schema.triggers"

    plan = LogicalPlan(plan_context)

    from_step = ScanStep()
    from_step.relation = relation
    from_step.alias = relation
    from_step.hints = []
    step_id = plan.add_node(from_step)

    filter_node = FilterStep()
    filter_node.condition = build_expression_tree(
        relation, [("trigger_holder", "Eq", relative)], plan_context=plan_context
    )
    previous_step_id, step_id = step_id, plan.add_node(filter_node)
    plan.add_edge(previous_step_id, step_id)

    exit_node = ExitStep()
    exit_node.columns = [Wildcard(arena=plan_context.expressions)]
    previous_step_id, step_id = step_id, plan.add_node(exit_node)
    plan.add_edge(previous_step_id, step_id)

    return plan


def plan_show_functions(statement, *, plan_context, **kwargs):
    """SHOW FUNCTIONS [LIKE '<pattern>' | ILIKE '<pattern>' | WHERE <condition>]

    A wildcard read of `$functions` (name, kind, summary), which is
    INTERNAL_ONLY_DATASETS: this statement is its only surface. The rows come
    from the engine's own registries; see
    opteryx/managers/virtual_datasets/functions_data.py.

    LIKE matches the function name case-insensitively, as every SHOW filter here
    does (extract_simple_filter), so ILIKE is the same filter under its other
    spelling. WHERE filters on any column, `WHERE kind = 'window'` for one.
    """
    filters = statement["ShowFunctions"].get("filter")
    condition = None
    if filters:
        if "ILike" in filters:
            filters = {"Like": filters["ILike"]}
        if "Like" not in filters and "Where" not in filters:
            example = md_code("SHOW FUNCTIONS LIKE 'DATE%'")
            raise UnsupportedSyntaxError(
                compose(
                    f"{md_syntax('SHOW FUNCTIONS')} takes a {md_syntax('LIKE')} pattern or a "
                    f"{md_syntax('WHERE')} clause",
                    f"Write {example}",
                )
            )
        condition = extract_simple_filter(filters, "name", plan_context=plan_context)
    return _plan_virtual_dataset_scan(
        "$functions", internal_relation=True, plan_context=plan_context, condition=condition
    )


def plan_show_variables(statement, *, plan_context, **kwargs):
    """SHOW VARIABLES, SHOW USER, SHOW GRANTS, SHOW MANIFEST FOR — planned from
    the parser's generic `ShowVariable` catch-all.

    The parser folds every bare `SHOW <words>` form it does not recognise as
    its own statement into a single `ShowVariable` node carrying the trailing
    words: `SHOW VARIABLES` gives an empty list, `SHOW USER` gives ["USER"],
    `SHOW TIME ZONE` gives ["TIME", "ZONE"], `SHOW MANIFEST FOR a.b.c` gives
    ["MANIFEST", "FOR", "a", "b", "c"] (the parser's `parse_identifiers` drops
    the `.` tokens between identifiers, not just whitespace, so a dotted name
    arrives as separate words to rejoin — see sqlparser's `parse_identifiers`).
    So this one builder is the front door for every form the parser did not
    recognise, and it has to name the ones that are ours.

    `SHOW VARIABLES LIKE '<pattern>'` parses to ["LIKE"] with the pattern
    DISCARDED by the parser, so it cannot be honoured here — it is rejected
    rather than silently answered with the unfiltered list, which would be a
    wrong answer wearing the shape of a right one.
    """
    root_node = "ShowVariable"

    parts = statement[root_node]["variable"]
    words = [part["value"].upper() for part in parts]
    if not words:
        # `$variables` is INTERNAL_ONLY_DATASETS: SHOW VARIABLES is its only surface.
        return _plan_virtual_dataset_scan("$variables", internal_relation=True, plan_context=plan_context)
    if words == ["USER"]:
        # `$user` is INTERNAL_ONLY_DATASETS on the same rule as `$variables`:
        # SHOW USER is its only surface.
        return _plan_virtual_dataset_scan("$user", internal_relation=True, plan_context=plan_context)
    if words == ["GRANTS"]:
        # `$grants` is INTERNAL_ONLY_DATASETS on the same rule: SHOW GRANTS is
        # its only surface. It reports the session's own policies and confers
        # nothing; grant administration is the separate `GRANT`/`REVOKE`/
        # `SHOW GRANTS ON` surface, intercepted pre-parse and never routed here.
        return _plan_virtual_dataset_scan("$grants", internal_relation=True, plan_context=plan_context)
    if words == ["LIKE"]:
        # The parser discards the pattern, so we cannot apply it.
        raise UnsupportedSyntaxError(
            "Opteryx does not support `SHOW VARIABLES LIKE`; use `SHOW VARIABLES`."
        )
    if words[0] == "MANIFEST":
        if len(words) < 3 or words[1] != "FOR":
            raise UnsupportedSyntaxError(
                "`SHOW MANIFEST FOR <table>` requires a table name, e.g. "
                "`SHOW MANIFEST FOR opteryx.test.pypi`."
            )
        # Original case preserved for the table's identifier segments -- only
        # the MANIFEST/FOR control words above were matched via the uppercased
        # `words` list; catalog/schema/table names are case-sensitive.
        table_name = ".".join(part["value"] for part in parts[2:])
        return _plan_show_manifest(table_name, plan_context=plan_context)
    if words[0] == "ALL":
        # `SHOW ALL SNAPSHOTS FOR <table>`: the live history AND the tombstones
        # expiration has retired but not yet purged. sqlparser hands `ALL`
        # through as a plain word here, so this needs no grammar of its own.
        #
        # SNAPSHOTS only. There is nothing for ALL to mean on the other two:
        # LINEAGE is per-commit receipts (the receipts of expired commits go
        # with them) and SOURCES is a field on the dataset, not a history.
        if len(words) < 2 or words[1] != "SNAPSHOTS":
            raise UnsupportedSyntaxError(
                "`SHOW ALL` is only supported for snapshots: "
                "`SHOW ALL SNAPSHOTS FOR <table>`."
            )
        if len(words) < 4 or words[2] != "FOR":
            raise UnsupportedSyntaxError(
                "`SHOW ALL SNAPSHOTS FOR <table>` requires a table name, e.g. "
                "`SHOW ALL SNAPSHOTS FOR opteryx.test.pypi`."
            )
        # Original case preserved, as for SHOW MANIFEST FOR above.
        table_name = ".".join(part["value"] for part in parts[3:])
        return _plan_show_history(table_name, "SNAPSHOTS", include_expired=True, plan_context=plan_context)
    if words[0] in _HISTORY_STATEMENTS:
        if len(words) < 3 or words[1] != "FOR":
            # Bare SHOW SNAPSHOTS / LINEAGE / SOURCES has nothing to enumerate
            # for the same reason bare SHOW TRIGGERS does not: a commit history
            # belongs to one relation, and the planner has no session default
            # workspace to sweep for relations to list one for.
            raise UnsupportedSyntaxError(
                f"`SHOW {words[0]} FOR <table>` requires a table name, e.g. "
                f"`SHOW {words[0]} FOR opteryx.test.pypi`."
            )
        # Original case preserved, as for SHOW MANIFEST FOR above.
        table_name = ".".join(part["value"] for part in parts[2:])
        return _plan_show_history(table_name, words[0], plan_context=plan_context)
    if words[0] == "TRIGGERS":
        if len(words) < 3 or words[1] != "FOR":
            # Bare SHOW TRIGGERS cannot be answered: triggers live in a
            # workspace's catalog and the planner has no session default
            # workspace, so there is nothing to enumerate. The FOR form names
            # the workspace via the table.
            raise UnsupportedSyntaxError(
                "`SHOW TRIGGERS` requires a table: `SHOW TRIGGERS FOR <table>`. "
                "To list every trigger in a workspace, query "
                "`SELECT * FROM <workspace>.information_schema.triggers`."
            )
        # Original case preserved, as for SHOW MANIFEST FOR above.
        table_name = ".".join(part["value"] for part in parts[2:])
        return _plan_show_triggers(table_name, plan_context=plan_context)
    raise UnsupportedSyntaxError(
        f"Opteryx does not support 'SHOW {' '.join(words)}'; "
        "supported forms are `SHOW VARIABLES`, `SHOW USER`, `SHOW GRANTS`, "
        "`SHOW TRIGGERS FOR <table>`, `SHOW MANIFEST FOR <table>`, "
        "`SHOW SNAPSHOTS FOR <table>`, `SHOW ALL SNAPSHOTS FOR <table>`, "
        "`SHOW LINEAGE FOR <table>`, and `SHOW SOURCES FOR <table>`."
    )


def plan_show_create_query(statement, *, plan_context, **kwargs):
    root_node = "ShowCreate"
    plan = LogicalPlan(plan_context)
    show_step = ShowStep()
    # sqlparser spells these `Table`/`View`; MATERIALIZED VIEW and TASK arrive
    # from pre-parse, which has no ShowCreateObject to spell them with (see
    # _intercept_show_create).
    _OBJECT_TYPES = {
        "TABLE": "TABLE",
        "VIEW": "VIEW",
        "MATERIALIZEDVIEW": "MATERIALIZED VIEW",
        "TASK": "TASK",
        "TRIGGER": "TRIGGER",
        "PROPERTYGRAPH": "PROPERTY GRAPH",
    }
    obj_type = statement[root_node]["obj_type"].upper()
    if obj_type not in _OBJECT_TYPES:
        # Rejected here, by name, rather than at execution time. sqlparser also
        # parses FUNCTION, PROCEDURE and EVENT; Opteryx has none of the three as
        # an object with a definition to show.
        raise UnsupportedSyntaxError(
            f"Opteryx does not support '**SHOW CREATE** {obj_type}'; the object types "
            "with a definition to show are **TABLE**, **VIEW**, **MATERIALIZED VIEW**, "
            "**TASK**, **TRIGGER** and **PROPERTY GRAPH**."
        )
    show_step.object_type = _OBJECT_TYPES[obj_type]
    show_step.object_name = extract_variable(statement[root_node]["obj_name"])
    if isinstance(show_step.object_name, list):
        show_step.object_name = ".".join(show_step.object_name)
    if obj_type == "TRIGGER":
        trigger_name = statement[root_node].get("trigger_name")
        show_step.trigger_name = trigger_name["value"] if trigger_name else None
    plan.add_node(show_step)
    return plan


def plan_create_view(statement, *, plan_context, **kwargs):
    """
    Create a logical plan for CREATE VIEW statement.

    CREATE VIEW view_name AS query

    Note: The query is stored as text, not planned. It will be planned
    when the view is referenced in a query.
    """
    root_node = "CreateView"
    plan = LogicalPlan(plan_context)

    create_view_node = CreateViewStep()

    # Extract view name
    view_name_parts = statement[root_node]["name"]
    create_view_node.view_name = extract_variable(view_name_parts)
    if isinstance(create_view_node.view_name, list):
        create_view_node.view_name = ".".join(create_view_node.view_name)

    # Extract OR REPLACE flag
    create_view_node.or_replace = statement[root_node].get("or_replace", False)
    # Extract IF NOT EXISTS flag (materialized views reject this below, plain
    # views honor it as an idempotent no-op when the view already exists)
    create_view_node.if_not_exists = statement[root_node].get("if_not_exists", False)
    if create_view_node.or_replace and create_view_node.if_not_exists:
        # Alternatives, not a combinable pair: OR REPLACE always redefines, IF
        # NOT EXISTS only ever no-ops. Matches CREATE TABLE/TASK/TRIGGER.
        raise UnsupportedSyntaxError(
            "**CREATE VIEW** cannot combine **OR REPLACE** and **IF NOT EXISTS** - "
            "the first always redefines, the second only ever no-ops."
        )

    # CREATE MATERIALIZED VIEW is not a view at all: it is CTAS plus
    # registration. The SELECT executes now and its result is written as a
    # backing table; the defining query is stashed on the Insert node so the
    # insert operator can register the MV (defining SQL, source tables,
    # refresh triggers) at the end of its catalog mutation. Registration is
    # deliberately NOT a second plan node - the serial engine assumes
    # InsertNode is the plan head.
    if statement[root_node].get("materialized", False):
        if statement[root_node].get("if_not_exists", False):
            raise UnsupportedSyntaxError(
                "**CREATE MATERIALIZED VIEW** does not support IF NOT **EXISTS**; "
                "use **CREATE OR REPLACE** MATERIALIZED VIEW."
            )
        if statement[root_node].get("columns"):
            raise UnsupportedSyntaxError(
                "**CREATE MATERIALIZED VIEW** cannot specify column definitions; "
                "the columns come from the **SELECT**. Name them with **AS** in the **SELECT** instead."
            )
        return _plan_ctas(
            relation_name=create_view_node.view_name,
            if_not_exists=False,
            query_ast=statement[root_node]["query"],
            or_replace=create_view_node.or_replace,
            is_materialized_view=True, plan_context=plan_context)

    # Extract columns (if specified)
    columns = statement[root_node].get("columns")
    if columns:
        cols = []
        for col in columns:
            # Accept several AST shapes for an identifier
            try:
                if isinstance(col, dict) and "Identifier" in col:
                    cols.append(col["Identifier"]["value"])
                elif isinstance(col, dict) and "name" in col:
                    name = col["name"]
                    if isinstance(name, dict) and "Identifier" in name:
                        cols.append(name["Identifier"]["value"])
                    elif isinstance(name, str):
                        cols.append(name)
                    else:
                        # fallback to the first string value in the dict
                        for v in col.values():
                            if isinstance(v, str):
                                cols.append(v)
                                break
                elif isinstance(col, str):
                    cols.append(col)
                else:
                    # generic fallback
                    cols.append(str(col))
            except Exception:
                raise KeyError("Unexpected column AST format in CREATE VIEW")
        create_view_node.columns = cols
    else:
        create_view_node.columns = None

    # Store the query as the AST - we'll need it to reconstruct the SQL or re-parse later
    create_view_node.query = statement[root_node]["query"]

    # Add the CreateView node
    plan.add_node(create_view_node)

    return plan


def plan_alter_view(statement, *, plan_context, **kwargs):
    """
    Create a logical plan for ALTER VIEW statement (UpdateView).

    ALTER VIEW view_name AS query

    Note: The query is stored as text, not planned. It will be planned
    when the view is referenced in a query.
    """
    root_node = "AlterView"
    plan = LogicalPlan(plan_context)

    alter_view_node = AlterViewStep()

    # Extract view name
    view_name_parts = statement[root_node]["name"]
    alter_view_node.view_name = extract_variable(view_name_parts)
    if isinstance(alter_view_node.view_name, list):
        alter_view_node.view_name = ".".join(alter_view_node.view_name)

    # Extract columns (if specified)
    columns = statement[root_node].get("columns")
    if columns:
        cols = []
        for col in columns:
            try:
                if isinstance(col, dict) and "Identifier" in col:
                    cols.append(col["Identifier"]["value"])
                elif isinstance(col, dict) and "name" in col:
                    name = col["name"]
                    if isinstance(name, dict) and "Identifier" in name:
                        cols.append(name["Identifier"]["value"])
                    elif isinstance(name, str):
                        cols.append(name)
                    else:
                        for v in col.values():
                            if isinstance(v, str):
                                cols.append(v)
                                break
                elif isinstance(col, str):
                    cols.append(col)
                else:
                    cols.append(str(col))
            except Exception:
                raise KeyError("Unexpected column AST format in ALTER VIEW")
        alter_view_node.columns = cols
    else:
        alter_view_node.columns = None

    # Store the query as the AST - we'll need it to reconstruct the SQL or re-parse later
    alter_view_node.query = statement[root_node]["query"]

    # Add the AlterView node
    plan.add_node(alter_view_node)

    return plan


def plan_alter_table(statement, *, plan_context, **kwargs):
    """
    Create a logical plan for ALTER TABLE statement.

    ALTER TABLE [IF EXISTS] table_name CLUSTER BY (column [, column ...])
    ALTER TABLE [IF EXISTS] table_name RENAME TO new_table_name
    ALTER TABLE [IF EXISTS] table_name ADD COLUMN [IF NOT EXISTS] name type [DEFAULT <literal>]
    ALTER TABLE [IF EXISTS] table_name DROP COLUMN [IF EXISTS] name
    ALTER TABLE [IF EXISTS] table_name RENAME COLUMN old_name TO new_name
    ALTER TABLE [IF EXISTS] table_name ALTER COLUMN name TYPE type
    ALTER TABLE [IF EXISTS] table_name CREATE TAG name [AS OF VERSION id|CURRENT|PREVIOUS]
    ALTER TABLE [IF EXISTS] table_name DROP TAG name
    ALTER TABLE [IF EXISTS] table_name ROLLBACK TO VERSION id|tag|PREVIOUS
    ALTER TABLE [IF EXISTS] table_name ADD CONSTRAINT name
        {FOREIGN KEY (column) REFERENCES table (column) | UNIQUE (column)} NOT ENFORCED
    ALTER TABLE [IF EXISTS] table_name DROP CONSTRAINT [IF EXISTS] name
    """
    root_node = "AlterTable"
    plan = LogicalPlan(plan_context)

    alter_statement = statement[root_node]

    # Extract table name
    relation_name_parts = alter_statement["name"]
    relation_name = extract_variable(relation_name_parts)
    if isinstance(relation_name, list):
        relation_name = ".".join(relation_name)

    if_exists = alter_statement.get("if_exists", False)

    operations = alter_statement.get("operations") or []
    if len(operations) != 1:
        raise UnsupportedSyntaxError(
            "Opteryx only supports a single **ALTER TABLE** operation per statement. Split the changes into one statement each."
        )
    operation = operations[0]

    if "ClusterBy" in operation:
        cluster_columns = []
        for expr in operation["ClusterBy"]["exprs"]:
            if "Identifier" not in expr:
                raise UnsupportedSyntaxError(
                    "CLUSTER BY only supports column names, not expressions. Cluster on a column; if you need the expression, store it as a column first."
                )
            cluster_columns.append(expr["Identifier"]["value"])

        alter_relation_node = AlterRelationStep()
        alter_relation_node.relation_name = relation_name
        alter_relation_node.cluster_columns = cluster_columns
        alter_relation_node.if_exists = if_exists

        plan.add_node(alter_relation_node)
        return plan

    if "RenameTable" in operation:
        new_name = extract_variable(operation["RenameTable"]["table_name"]["To"])
        if isinstance(new_name, list):
            new_name = ".".join(new_name)

        # A rename may move the relation between collections but never between
        # workspaces: the two would live in different catalogs, and moving data
        # across them is a copy, not a rename. Rejected here rather than left
        # for a connector to discover half way through.
        if relation_name.split(".", 1)[0] != new_name.split(".", 1)[0]:
            raise UnsupportedSyntaxError(
                f"RENAME TO cannot move a relation between workspaces "
                f"({relation_name} -> {new_name}); the workspace must be unchanged. Rename it within its own workspace."
            )
        if relation_name == new_name:
            raise UnsupportedSyntaxError(
                f"RENAME TO target is the same as the source ({relation_name}). Choose a different name for the target."
            )

        rename_relation_node = RenameRelationStep()
        rename_relation_node.relation_name = relation_name
        rename_relation_node.new_relation_name = new_name
        rename_relation_node.if_exists = if_exists

        plan.add_node(rename_relation_node)
        return plan

    if "AddColumn" in operation:
        from opteryx.exceptions import SqlError as _SqlError
        from opteryx.planner.logical_planner.logical_planner_builders import (
            build as build_expression,
        )
        from opteryx.planner.logical_planner.logical_planner_builders import (
            column_type_from_ast,
        )

        add_op = operation["AddColumn"]
        if add_op.get("column_position") is not None:
            raise UnsupportedSyntaxError(
                "**ALTER TABLE ... ADD COLUMN ... FIRST/AFTER** is not supported. A new column is always appended."
            )

        column_def = add_op["column_def"]
        column_name = column_def["name"]["value"]

        try:
            column_type = column_type_from_ast(column_def, plan_context=plan_context)
        except (_SqlError, ValueError) as err:
            raise UnsupportedSyntaxError(
                f"unsupported column type in **ALTER TABLE ... ADD COLUMN** for '{column_name}': {err}"
            ) from err

        col_nullable = True
        default_value = None
        for opt in column_def.get("options", []) or []:
            option = opt.get("option")
            if option == "NotNull":
                col_nullable = False
            elif option == "Null":
                continue
            elif isinstance(option, dict) and "Default" in option:
                default_expr = build_expression(option["Default"], plan_context=plan_context)
                if default_expr is None or default_expr.node_type != NodeType.LITERAL:
                    raise UnsupportedSyntaxError(
                        "**ALTER TABLE ... ADD COLUMN ... DEFAULT** only supports literal "
                        "values, not expressions - a default that isn't a constant would "
                        "need evaluating once per existing row, which this statement never does."
                    )
                # A temporal literal holds its physical int (days / us), the same
                # value an INTEGER literal holds - so the donor can only read it
                # right if the literal IS that temporal type, as INSERT requires.
                temporal = (LogicalCategory.DATE, LogicalCategory.TIMESTAMP, LogicalCategory.TIME)
                default_category = default_expr.type.category
                if (
                    column_type.category in temporal
                    and default_category != LogicalCategory.NULL
                    and default_category != column_type.category
                ):
                    raise UnsupportedSyntaxError(
                        f"**ALTER TABLE ... ADD COLUMN** DEFAULT for '{column_name}' is "
                        f"{default_expr.type}, which is not compatible with {column_type}. "
                        f"Use CAST(... AS {column_type}) instead."
                    )
                default_value = default_expr.value
            else:
                raise UnsupportedSyntaxError(
                    f"**ALTER TABLE ... ADD COLUMN** does not support column option: {option}"
                )

        add_column_node = AddColumnStep()
        add_column_node.relation_name = relation_name
        add_column_node.if_exists = if_exists
        add_column_node.column_name = column_name
        add_column_node.column_type = column_type
        add_column_node.nullable = col_nullable
        add_column_node.default = default_value
        add_column_node.if_not_exists = add_op.get("if_not_exists", False)

        plan.add_node(add_column_node)
        return plan

    if "DropColumn" in operation:
        drop_op = operation["DropColumn"]
        drop_behavior = drop_op.get("drop_behavior")
        if drop_behavior is not None:
            raise UnsupportedSyntaxError(
                f"**ALTER TABLE ... DROP COLUMN ... {drop_behavior.upper()}** is not supported."
            )

        # The dialect's grammar only accepts one column per DROP COLUMN today, but
        # the AST always carries a list (`column_names`) - guard rather than assume,
        # so a future grammar change that allows `DROP COLUMN a, b` fails loud here
        # instead of silently dropping only the first name.
        column_names = drop_op.get("column_names") or []
        if len(column_names) != 1:
            raise UnsupportedSyntaxError(
                "**ALTER TABLE ... DROP COLUMN** supports a single column name. Split "
                "multiple drops into one statement each."
            )

        drop_column_node = DropColumnStep()
        drop_column_node.relation_name = relation_name
        drop_column_node.if_exists = if_exists
        drop_column_node.column_name = column_names[0]["value"]
        drop_column_node.column_if_exists = drop_op.get("if_exists", False)

        plan.add_node(drop_column_node)
        return plan

    if "RenameColumn" in operation:
        rename_op = operation["RenameColumn"]

        rename_column_node = RenameColumnStep()
        rename_column_node.relation_name = relation_name
        rename_column_node.if_exists = if_exists
        rename_column_node.column_name = rename_op["old_column_name"]["value"]
        rename_column_node.new_column_name = rename_op["new_column_name"]["value"]

        plan.add_node(rename_column_node)
        return plan

    if "AlterColumn" in operation:
        from opteryx.exceptions import SqlError as _SqlError
        from opteryx.planner.logical_planner.logical_planner_builders import (
            column_type_from_ast,
        )

        alter_col_op = operation["AlterColumn"]
        column_name = alter_col_op["column_name"]["value"]
        column_op = alter_col_op.get("op") or {}
        # These three parse, and each would be silently inert if accepted.
        # Opteryx stores no column default to consult on a later INSERT and has
        # no NULL constraints: a DEFAULT is only ever the value ADD COLUMN
        # writes into the file for the rows that already exist. Refuse rather
        # than record state nothing reads.
        #
        # NOTE the two AST shapes - SetDefault arrives as a dict, DropDefault
        # and SetNotNull as bare strings - so a dict-only membership test would
        # catch the first and silently miss the other two.
        _INERT_COLUMN_OPS = {
            "SetDefault": "SET DEFAULT",
            "DropDefault": "DROP DEFAULT",
            "SetNotNull": "SET NOT NULL",
            "DropNotNull": "DROP NOT NULL",
        }
        op_key = column_op if isinstance(column_op, str) else next(iter(column_op), None)
        if op_key in _INERT_COLUMN_OPS:
            raise UnsupportedSyntaxError(
                f"**ALTER TABLE ... ALTER COLUMN ... {_INERT_COLUMN_OPS[op_key]}** is not "
                "supported. Opteryx honours no column defaults and enforces no NULL "
                "constraints - a DEFAULT is only the value **ADD COLUMN** writes into "
                "existing rows, so there is nothing for this to change."
            )
        if not isinstance(column_op, dict) or "SetDataType" not in column_op:
            raise UnsupportedSyntaxError(
                "Opteryx only supports '**ALTER TABLE** ... ALTER COLUMN ... TYPE ...'."
            )
        set_type_op = column_op["SetDataType"]
        if set_type_op.get("using") is not None:
            raise UnsupportedSyntaxError(
                "**ALTER TABLE ... ALTER COLUMN ... TYPE ... USING** is not supported. "
                "A supported type change is always a lossless widening, which never needs "
                "a transform expression."
            )

        try:
            new_column_type = column_type_from_ast(set_type_op, plan_context=plan_context)
        except (_SqlError, ValueError) as err:
            raise UnsupportedSyntaxError(
                f"unsupported column type in **ALTER TABLE ... ALTER COLUMN ... TYPE** for '{column_name}': {err}"
            ) from err

        alter_column_type_node = AlterColumnTypeStep()
        alter_column_type_node.relation_name = relation_name
        alter_column_type_node.if_exists = if_exists
        alter_column_type_node.column_name = column_name
        alter_column_type_node.new_column_type = new_column_type

        plan.add_node(alter_column_type_node)
        return plan

    if "AddConstraint" in operation:
        return _plan_add_constraint(
            operation["AddConstraint"], relation_name, relation_name_parts, if_exists,
            plan_context=plan_context,
        )

    if "DropConstraint" in operation:
        drop_op = operation["DropConstraint"]
        drop_behavior = drop_op.get("drop_behavior")
        if drop_behavior is not None:
            raise UnsupportedSyntaxError(
                f"**ALTER TABLE ... DROP CONSTRAINT ... {drop_behavior.upper()}** is not "
                "supported. A declared constraint is referenced by nothing, so there is "
                "nothing for CASCADE or RESTRICT to decide."
            )

        drop_relationship_node = DropRelationshipStep()
        drop_relationship_node.relation_name = relation_name
        drop_relationship_node.relation_parts = _identifier_parts(relation_name_parts)
        drop_relationship_node.if_exists = if_exists
        drop_relationship_node.constraint_name = drop_op["name"]["value"]
        drop_relationship_node.constraint_if_exists = drop_op.get("if_exists", False)

        plan.add_node(drop_relationship_node)
        return plan

    if "SetTblProperties" in operation:
        return _plan_reserved_property_ddl(
            operation["SetTblProperties"].get("table_properties") or [],
            relation_name,
            if_exists,
            plan_context=plan_context,
        )

    raise UnsupportedSyntaxError(
        "Opteryx only supports '**ALTER TABLE** ... CLUSTER BY (...)', "
        "'**ALTER TABLE** ... RENAME TO ...', '**ALTER TABLE** ... ADD COLUMN ...', "
        "'**ALTER TABLE** ... DROP COLUMN ...', '**ALTER TABLE** ... RENAME COLUMN ... TO ...', "
        "'**ALTER TABLE** ... ALTER COLUMN ... TYPE ...', "
        "'**ALTER TABLE** ... CREATE TAG ...', '**ALTER TABLE** ... DROP TAG ...', "
        "'**ALTER TABLE** ... ROLLBACK TO VERSION ...', "
        "'**ALTER TABLE** ... ADD CONSTRAINT ... FOREIGN KEY ... REFERENCES ... NOT ENFORCED', "
        "'**ALTER TABLE** ... ADD CONSTRAINT ... UNIQUE (...) NOT ENFORCED' "
        "and '**ALTER TABLE** ... DROP CONSTRAINT ...'."
    )


def _identifier_parts(clause) -> list:
    """The parts of a dotted name, taken from the AST rather than re-split from text.

    `extract_variable` collapses a one-part name to a bare string, which every
    other caller wants and this one must not have: a relationship is stored as
    split parts (workspace, collection, dataset), never as a dotted string,
    because a dotted string has to be re-parsed by every consumer and they do
    not all agree where the boundaries are. The parser already knows - it
    tokenised the identifiers - so the split is taken from it once, here, and
    never recovered from a joined string afterwards.
    """
    return [token["Identifier"]["value"] for token in clause]


# The other constraint kinds sqlparser can hand us. Only the informational foreign key
# and unique key are admitted; the rest are named here so the refusal can say what was written
# rather than "unsupported constraint".
_CONSTRAINT_SPELLINGS = {
    "PrimaryKey": "PRIMARY KEY",
    "Check": "CHECK",
    "Index": "INDEX",
    "FulltextOrSpatial": "FULLTEXT/SPATIAL",
}
_ACCEPTED_CONSTRAINTS = (
    "Opteryx enforces no constraints, so it accepts only informational ones, which are "
    "recorded and never checked: '**FOREIGN KEY** (column) **REFERENCES** table (column) "
    "**NOT ENFORCED**' and '**UNIQUE** (column) **NOT ENFORCED**'."
)


# Column-definition options sqlparser can hand us. `CREATE TABLE` declares a
# name, a type, nullability and informational constraints - nothing else - so
# every other option is refused by name here. They used to be dropped on the
# floor: the column loop scanned for NotNull and discarded the rest, so an
# inline REFERENCES, a PRIMARY KEY or a DEFAULT was accepted and recorded
# nowhere.
#
# NOTE the two AST shapes - NotNull and Null arrive as bare strings, the rest as
# single-key dicts - so a dict-only test would miss the two that are strings.
_UNSUPPORTED_COLUMN_OPTIONS = {
    "PrimaryKey": (
        "**PRIMARY KEY**",
        "Opteryx enforces no constraints, so it would promise uniqueness the engine never checks.",
    ),
    "Check": (
        "**CHECK**",
        "Opteryx enforces no constraints, so nothing would ever evaluate it.",
    ),
    "Default": (
        "**DEFAULT**",
        "Opteryx stores no column default to consult on a later **INSERT** - a DEFAULT is only "
        "the value **ALTER TABLE ... ADD COLUMN** writes into the rows that already exist.",
    ),
    "Comment": (
        "a column **COMMENT**",
        "Opteryx comments tables and views, not columns; use '**COMMENT ON TABLE** ... IS ...'.",
    ),
    "Collation": (
        "**COLLATE**",
        "Opteryx has one collation and no way to record another.",
    ),
}


def _read_column_options(column_name: str, options, relation_name: str, relation_parts):
    """Return `(nullable, declarations)` for one column definition.

    NOT NULL is honoured, NULL is the default said out loud, a named REFERENCES
    is an informational foreign key, a named UNIQUE an informational unique key,
    and everything else is refused by name -
    recording state nothing reads is what this exists to stop.
    """
    nullable = True
    declarations = []
    for option in options or []:
        key = option.get("option")
        key = key if isinstance(key, str) else next(iter(key), None)
        if key == "NotNull":
            nullable = False
            continue
        if key == "Null":
            continue
        if key == "ForeignKey":
            # The column-level spelling puts the constraint name on the OPTION
            # (`a INT CONSTRAINT fk REFERENCES ...`), not inside the ForeignKey
            # payload where the table-level spelling keeps it - so it is read
            # here and handed to the validator, which is otherwise identical.
            declarations.append(
                _validate_foreign_key(
                    option["option"]["ForeignKey"],
                    stem="CREATE TABLE ... CONSTRAINT",
                    relation_name=relation_name,
                    relation_parts=relation_parts,
                    constraint_name=option.get("name"),
                    near_column=column_name,
                )
            )
            continue
        if key == "Unique":
            declarations.append(
                _validate_unique_key(
                    option["option"]["Unique"],
                    stem="CREATE TABLE ... CONSTRAINT",
                    relation_parts=relation_parts,
                    constraint_name=option.get("name"),
                    near_column=column_name,
                )
            )
            continue
        spelling, reason = _UNSUPPORTED_COLUMN_OPTIONS.get(key, (f"**{key}**", ""))
        raise UnsupportedSyntaxError(
            f"**CREATE TABLE** does not support {spelling} on column '{column_name}'. "
            f"{reason}".strip()
        )
    return nullable, declarations


def _reject_duplicate_constraint_names(declarations) -> None:
    """Refuse two constraints of the same name in one CREATE TABLE.

    The store rejects a repeated name, but only when it is written - and these
    are written one at a time after the table exists, so the second would fail
    with the table already created and the first declaration already recorded.
    Caught here, nothing has happened yet.
    """
    seen = set()
    for declaration in declarations:
        name = declaration["constraint_name"]
        if name in seen:
            raise UnsupportedSyntaxError(
                f"**CREATE TABLE** declares more than one constraint named '{name}'. A "
                "constraint name is the handle **DROP CONSTRAINT** removes it by, so it has "
                "to name one of them."
            )
        seen.add(name)


def _read_table_constraints(create_stmt, relation_name: str, relation_parts):
    """Read the table-level constraint clause of a CREATE TABLE.

    Both forms parse one and neither ever read it, so a declared FOREIGN KEY was
    accepted and stored nowhere. Informational foreign and unique keys are recorded
    by the statement that declares them; every other constraint kind stays refused
    for the reason ADD CONSTRAINT refuses it - the engine enforces nothing.
    """
    declarations = []
    for constraint in create_stmt.get("constraints") or []:
        kind = next(iter(constraint), None) if isinstance(constraint, dict) else constraint
        if kind == "Unique":
            declarations.append(
                _validate_unique_key(
                    constraint["Unique"],
                    stem="CREATE TABLE ... CONSTRAINT",
                    relation_parts=relation_parts,
                )
            )
            continue
        if kind != "ForeignKey":
            spelling = _CONSTRAINT_SPELLINGS.get(kind, kind)
            raise UnsupportedSyntaxError(
                f"**CREATE TABLE ... {spelling}** is not supported. {_ACCEPTED_CONSTRAINTS}"
            )
        declarations.append(
            _validate_foreign_key(
                constraint["ForeignKey"],
                stem="CREATE TABLE ... CONSTRAINT",
                relation_name=relation_name,
                relation_parts=relation_parts,
            )
        )
    return declarations


def _require_informational(constraint, *, stem: str, form: str, reason: str, not_valid) -> None:
    """Refuse a FOREIGN KEY or UNIQUE that does not say, and only say, NOT ENFORCED."""
    # `enforced` is False only for an explicit NOT ENFORCED. It is None when the
    # clause was omitted entirely (a plain, enforcing constraint) and True for
    # an explicit ENFORCED - both of which promise validation that never happens.
    characteristics = constraint.get("characteristics") or {}
    if characteristics.get("enforced") is not False:
        raise UnsupportedSyntaxError(
            f"**{stem} ... {form}** must say **NOT ENFORCED**. "
            f"Opteryx never validates a {reason}, so "
            "an enforcing constraint would promise behaviour the engine does not have. "
            "NOT ENFORCED is not a default; it has to be written."
        )

    for spelling, key in (("DEFERRABLE", "deferrable"), ("INITIALLY", "initially")):
        if characteristics.get(key) is not None:
            raise UnsupportedSyntaxError(
                f"**{stem} ... {spelling}** is not supported. It says "
                "when a constraint is checked, and this one is never checked."
            )

    if not_valid:
        raise UnsupportedSyntaxError(
            f"**{stem} ... NOT VALID** is not supported. It means "
            "'do not check the rows already here, but check the ones to come', and nothing "
            "is ever checked."
        )


def _require_constraint_name(name, *, stem: str) -> str:
    if name is None:
        raise UnsupportedSyntaxError(
            f"**{stem}** requires a constraint name - it is the only "
            "handle **DROP CONSTRAINT** has on it afterwards."
        )
    return name["value"] if isinstance(name, dict) else name


def _validate_unique_key(
    unique,
    *,
    stem: str,
    relation_parts,
    not_valid=None,
    constraint_name=None,
    near_column: Optional[str] = None,
):
    """Validate an informational unique key, for whichever statement declared it.

    Returns the same declaration a foreign key does, with no far end. Arguments as
    `_validate_foreign_key`.
    """
    _require_informational(
        unique,
        stem=stem,
        form="UNIQUE",
        reason="unique key - a write that repeats a value succeeds",
        not_valid=not_valid,
    )
    # How nulls compare, and how an index is built and what it carries: there is no
    # comparison and no index.
    for spelling, written in (
        ("NULLS [NOT] DISTINCT", unique.get("nulls_distinct") not in (None, "None")),
        ("INCLUDE", unique.get("include")),
        (
            "index options",
            unique.get("index_name") or unique.get("index_type") or unique.get("index_options"),
        ),
    ):
        if written:
            raise UnsupportedSyntaxError(
                f"**{stem} ... UNIQUE** does not support {spelling}. Opteryx records that "
                "the column holds no value twice, and builds and compares nothing."
            )

    name = _require_constraint_name(constraint_name or unique.get("name"), stem=stem)

    column_name = near_column
    if near_column is None and len(unique.get("columns") or []) == 1:
        entry = unique["columns"][0]
        ordered = any(value is not None for value in entry["column"]["options"].values())
        if not ordered and entry.get("operator_class") is None:
            column_name = entry["column"]["expr"].get("Identifier", {}).get("value")
    if column_name is None:
        raise UnsupportedSyntaxError(
            f"**{stem} ... UNIQUE** takes the name of one column. A composite key, an "
            "expression and a sort order are not supported."
        )

    return {
        "constraint_name": name,
        "column_name": column_name,
        "relation_parts": relation_parts,
        "references_relation_name": None,
        "references_relation_parts": None,
        "references_column_name": None,
        "cardinality": None,
    }


def _validate_foreign_key(
    foreign_key,
    *,
    stem: str,
    relation_name: str,
    relation_parts,
    not_valid=None,
    constraint_name=None,
    near_column: Optional[str] = None,
):
    """Validate an informational foreign key, for whichever statement declared it.

    `ALTER TABLE ... ADD CONSTRAINT` and `CREATE TABLE ... CONSTRAINT` accept the
    same one form and refuse the same everything-else, so the rules live here
    once and each caller passes the `stem` its messages name. Splitting them
    would be how the two statements come to disagree about what a foreign key is.

    `near_column` is for the column-level spelling, where the near end is the
    column being defined rather than a parenthesised list.
    """
    _require_informational(
        foreign_key,
        stem=stem,
        form="FOREIGN KEY",
        reason="foreign key - a write that breaks one succeeds",
        not_valid=not_valid,
    )

    for spelling, key in (
        ("ON DELETE", "on_delete"),
        ("ON UPDATE", "on_update"),
        ("MATCH", "match_kind"),
    ):
        if foreign_key.get(key) is not None:
            raise UnsupportedSyntaxError(
                f"**{stem} ... FOREIGN KEY ... {spelling}** is not "
                "supported. A NOT ENFORCED foreign key is a declaration, not a rule, so there "
                "is no referential action to take and no matching to do."
            )

    if foreign_key.get("index_name") is not None:
        raise UnsupportedSyntaxError(
            f"**{stem} ... FOREIGN KEY** does not support an index "
            "name. Opteryx builds no index for a declared relationship."
        )

    name = _require_constraint_name(constraint_name or foreign_key.get("name"), stem=stem)

    columns = foreign_key.get("columns") or []
    referred_columns = foreign_key.get("referred_columns") or []
    if near_column is not None:
        # The column-level spelling names its near end by position, so a
        # parenthesised list here would be a second, contradicting answer.
        column_name = near_column
        if columns:
            raise UnsupportedSyntaxError(
                f"**{stem}** on a column does not take a column list - the "
                "column it is written on is the near end of the relationship."
            )
    elif len(columns) == 1:
        column_name = columns[0]["value"]
    else:
        column_name = None
    if column_name is None or len(referred_columns) != 1:
        raise UnsupportedSyntaxError(
            f"**{stem} ... FOREIGN KEY** supports one column on each "
            "side. What is recorded is that two columns hold corresponding values; a "
            "composite key is a different shape and is not supported."
        )

    foreign_table_parts = _identifier_parts(foreign_key["foreign_table"])

    # A relationship never leaves its workspace. The declaration is stored in the
    # near dataset's workspace and nowhere else, so a far end outside it would be
    # a row describing something the workspace does not contain - and the
    # visibility model builds the read projection from one workspace's datasets,
    # which cannot decide whether the reader may see a dataset in another. Same
    # boundary RENAME TO enforces above, for the same reason: the two would live
    # in different catalogs.
    if relation_parts[0] != foreign_table_parts[0]:
        raise UnsupportedSyntaxError(
            f"**{stem} ... REFERENCES** cannot cross workspaces "
            f"({relation_name} -> {'.'.join(foreign_table_parts)}); a declared relationship "
            "is held in the workspace of the table it is declared on, so both ends must be "
            "in that workspace."
        )

    return {
        "constraint_name": name,
        "column_name": column_name,
        "relation_parts": relation_parts,
        # The dotted spelling exists only for the interfaces that take one - the
        # connector factory and the permissions matcher. The parts are what is
        # stored; nothing downstream re-splits this string.
        "references_relation_name": ".".join(foreign_table_parts),
        "references_relation_parts": foreign_table_parts,
        "references_column_name": referred_columns[0]["value"],
        # What the FK form says by itself. The store makes it one_to_one where the near
        # column has a unique key (Writable.declare_unique_key); nothing looks at the data.
        "cardinality": "many_to_one",
    }


def _plan_add_constraint(add_op, relation_name: str, relation_name_parts, if_exists: bool, *, plan_context):
    """`ALTER TABLE ... ADD CONSTRAINT ... {FOREIGN KEY ... | UNIQUE ...} NOT ENFORCED`.

    Opteryx enforces no constraints, and for that reason ADD CONSTRAINT was
    refused outright: accepting one would imply behaviour the engine does not
    have. Exactly one form escapes that argument, and it is the one the SQL
    standard added for it. `NOT ENFORCED` says on its face that nothing is
    checked, so accepting it promises nothing - it records a declaration that
    two columns hold corresponding values, or that one holds no value twice, for
    tooling and discovery. A write that breaks it still succeeds.

    A unique key is the same step with no `references_*`.

    Everything else stays refused, and `NOT ENFORCED` is never defaulted: a
    bare FOREIGN KEY or UNIQUE is an enforcing one, and silently reading it as
    informational is exactly the implied behaviour this refuses to imply.
    """
    constraint = add_op.get("constraint")
    kind = next(iter(constraint), None) if isinstance(constraint, dict) else constraint

    if kind == "Unique":
        declaration = _validate_unique_key(
            constraint["Unique"],
            stem="ALTER TABLE ... ADD CONSTRAINT",
            relation_parts=_identifier_parts(relation_name_parts),
            not_valid=add_op.get("not_valid"),
        )
    elif kind == "ForeignKey":
        declaration = _validate_foreign_key(
            constraint["ForeignKey"],
            stem="ALTER TABLE ... ADD CONSTRAINT",
            relation_name=relation_name,
            relation_parts=_identifier_parts(relation_name_parts),
            not_valid=add_op.get("not_valid"),
        )
    else:
        spelling = _CONSTRAINT_SPELLINGS.get(kind, kind)
        raise UnsupportedSyntaxError(
            f"**ALTER TABLE ... ADD CONSTRAINT ... {spelling}** is not supported. "
            f"{_ACCEPTED_CONSTRAINTS}"
        )
    relation_parts = declaration["relation_parts"]

    add_relationship_node = AddRelationshipStep()
    add_relationship_node.relation_name = relation_name
    add_relationship_node.relation_parts = relation_parts
    add_relationship_node.if_exists = if_exists
    add_relationship_node.constraint_name = declaration["constraint_name"]
    add_relationship_node.column_name = declaration["column_name"]
    # The dotted spelling exists only for the interfaces that take one - the
    # connector factory and the permissions matcher. The parts are what is
    # stored; nothing downstream re-splits this string.
    add_relationship_node.references_relation_name = declaration["references_relation_name"]
    add_relationship_node.references_relation_parts = declaration["references_relation_parts"]
    add_relationship_node.references_column_name = declaration["references_column_name"]
    add_relationship_node.cardinality = declaration["cardinality"]

    plan = LogicalPlan(plan_context)
    plan.add_node(add_relationship_node)
    return plan


# Reserved property-key prefix. Keys under it are an INTERNAL transport between
# `OpteryxDialect::parse_statement` and this module, never a spelling a reader may
# use - see `_plan_reserved_property_ddl`.
_RESERVED_PROPERTY_PREFIX = "__opteryx."
_TAG_ACTION_KEY = "__opteryx.tag.action"
_TAG_NAME_KEY = "__opteryx.tag.name"
_TAG_VERSION_KEY = "__opteryx.tag.version"
_ROLLBACK_VERSION_KEY = "__opteryx.rollback.version"
_UNSET_PROPERTY_KEY = "__opteryx.unset.property"
_UNSET_IF_EXISTS_KEY = "__opteryx.unset.if_exists"
_INDEX_ACTION_KEY = "__opteryx.index.action"
_INDEX_NAME_KEY = "__opteryx.index.name"
_INDEX_COLUMN_KEY = "__opteryx.index.column"
_INDEX_TYPE_KEY = "__opteryx.index.type"
# The table properties a reader may set, each named here on purpose: a property
# store that took any key would be one nothing reads and every typo lands in.
# `embedding_column` / `embedding_identity` are written only by CREATE EMBEDDING INDEX.
# `snapshot_retention_days` is not kept in the property map at all: the catalog keeps
# it in the dataset's maintenance policy (`retained-snapshot-age-days`), which is what
# snapshot expiry reads; the connector routes it there.
_SETTABLE_PROPERTIES = ("search_column", "snapshot_retention_days")
# Properties whose value is a whole number, so `= 60` is as good as `= '60'`.
_NUMERIC_PROPERTIES = ("snapshot_retention_days",)


def _refuse_embedding_property(name: str) -> None:
    """The embedding index owns these two properties; naming the statement that does is
    kinder than listing what TBLPROPERTIES does take."""
    if name.lower() in ("embedding_column", "embedding_identity"):
        raise UnsupportedSyntaxError(
            f"'{name}' is set by an embedding index, not by TBLPROPERTIES. Write "
            "`CREATE EMBEDDING INDEX <name> ON <table> (<text column>)`, or "
            "`DROP EMBEDDING INDEX <name> ON <table>` to remove it."
        )


def _plan_reserved_property_ddl(properties, relation_name: str, if_exists: bool, *, plan_context):
    """`ALTER TABLE ... CREATE TAG` / `DROP TAG` / `ROLLBACK TO VERSION`.

    All three arrive as table properties.

    The dialect parses tag DDL itself - sqlparser has no grammar for it - but it
    cannot invent an AST node, so it hands the parsed result over inside
    `SetTblProperties` under reserved keys. This is the only reader of that
    transport.

    A statement the dialect built and one a reader typed by hand are told apart by
    the SHAPE of the key, not by trusting the prefix: the dialect emits an
    unquoted identifier containing dots, which reader text cannot produce (a bare
    key cannot contain a dot, and a quoted key arrives carrying its quote style).
    A reserved key that came from reader text is refused outright, so tag DDL has
    exactly one spelling rather than a documented one and a discoverable one.
    """
    values = {}
    settable = []
    for entry in properties:
        key_value = entry.get("KeyValue") if isinstance(entry, dict) else None
        if key_value is None:
            continue
        key = key_value["key"]
        name = key["value"]
        if not name.startswith(_RESERVED_PROPERTY_PREFIX):
            settable.append((name, key_value["value"]))
            continue
        if key.get("quote_style") is not None:
            raise UnsupportedSyntaxError(
                f"'{name}' is a reserved internal property name and cannot be set. "
                "To tag a snapshot write '**ALTER TABLE** ... CREATE TAG ...'."
            )
        values[name] = key_value["value"]["Value"]["value"]["SingleQuotedString"]

    plan = LogicalPlan(plan_context)

    if settable:
        if values:
            raise UnsupportedSyntaxError(
                "**ALTER TABLE ... SET TBLPROPERTIES** cannot be combined with tag or rollback DDL."
            )
        if len(settable) != 1:
            raise UnsupportedSyntaxError(
                "**ALTER TABLE ... SET TBLPROPERTIES** sets one property per statement."
            )
        (name, value), = settable
        _refuse_embedding_property(name)
        if name.lower() not in _SETTABLE_PROPERTIES:
            raise UnsupportedSyntaxError(
                f"'{name}' is not a property **ALTER TABLE ... SET TBLPROPERTIES** supports. Settable properties: "
                + ", ".join(f"'{p}'" for p in _SETTABLE_PROPERTIES)
                + "."
            )
        literal = value.get("Value", {}).get("value") if isinstance(value, dict) else None
        if (
            name.lower() in _NUMERIC_PROPERTIES
            and isinstance(literal, dict)
            and "Number" in literal
        ):
            # sqlparser carries a number as its source text (with a "long" flag), so
            # it reaches the binder as the same string the quoted form would.
            number = literal["Number"]
            literal = {"SingleQuotedString": str(number[0] if isinstance(number, (list, tuple)) else number)}
        if not isinstance(literal, dict) or "SingleQuotedString" not in literal:
            raise UnsupportedSyntaxError(
                f"The value of '{name}' is a quoted string, for example "
                f"`SET TBLPROPERTIES ('{name}' = "
                + ("'60'" if name.lower() in _NUMERIC_PROPERTIES else "'body'")
                + ")`."
            )
        node = SetPropertyStep()
        node.relation_name = relation_name
        node.if_exists = if_exists
        node.property_name = name.lower()
        node.property_value = literal["SingleQuotedString"]
        plan.add_node(node)
        return plan

    if _UNSET_PROPERTY_KEY in values:
        name = values[_UNSET_PROPERTY_KEY]
        _refuse_embedding_property(name)
        if name.lower() not in _SETTABLE_PROPERTIES:
            raise UnsupportedSyntaxError(
                f"'{name}' is not a property **ALTER TABLE ... UNSET TBLPROPERTIES** supports. "
                "Properties: " + ", ".join(f"'{p}'" for p in _SETTABLE_PROPERTIES) + "."
            )
        node = UnsetPropertyStep()
        node.relation_name = relation_name
        node.if_exists = if_exists
        node.property_name = name.lower()
        node.property_if_exists = values[_UNSET_IF_EXISTS_KEY] == "true"
        plan.add_node(node)
        return plan

    if _INDEX_ACTION_KEY in values:
        if values[_INDEX_ACTION_KEY] == "create":
            node = CreateIndexStep()
            node.column_name = values[_INDEX_COLUMN_KEY]
        else:
            node = DropIndexStep()
        node.relation_name = relation_name
        node.index_name = values[_INDEX_NAME_KEY]
        node.index_type = values.get(_INDEX_TYPE_KEY)  # a plain DROP INDEX names no type
        plan.add_node(node)
        return plan

    if _ROLLBACK_VERSION_KEY in values:
        node = RollbackRelationStep()
        # Carried as text for the same reason CreateTag's is: `current`,
        # `previous` and a tag name are all instructions to go and ask the
        # catalog something, and a planner that resolved them would be reading
        # the catalog to build a plan that then reads it again.
        node.version_spec = values[_ROLLBACK_VERSION_KEY]
        node.relation_name = relation_name
        node.if_exists = if_exists
        plan.add_node(node)
        return plan

    if _TAG_ACTION_KEY not in values:
        raise UnsupportedSyntaxError(
            "**ALTER TABLE ... SET TBLPROPERTIES** is not supported."
        )

    if values[_TAG_ACTION_KEY] == "create":
        node = CreateTagStep()
        # Carried as text, not resolved here: CURRENT and PREVIOUS name a snapshot
        # the catalog has to be asked for, and a planner that resolved them would
        # be reading the catalog to build a plan that then reads it again.
        node.version_spec = values[_TAG_VERSION_KEY]
    else:
        node = DropTagStep()

    node.relation_name = relation_name
    node.if_exists = if_exists
    node.tag_name = values[_TAG_NAME_KEY]

    plan.add_node(node)
    return plan


def _parse_boolean_workspace_property(name: str, value):
    """ON/OFF/TRUE/FALSE -> bool, for a boolean-typed workspace property."""
    if isinstance(value, dict) and "Identifier" in value:
        token = value["Identifier"]["value"].upper()
        if token == "ON":
            return True
        if token == "OFF":
            return False
    if isinstance(value, dict) and "Value" in value:
        literal = value["Value"]["value"]
        if isinstance(literal, dict) and "Boolean" in literal:
            return literal["Boolean"]

    raise UnsupportedSyntaxError(
        f"Workspace property '{name}' is a boolean; use ON, OFF, TRUE or FALSE."
    )


# The workspace properties Opteryx will set, each with the parser that turns its
# AST value into the stored value. A property absent from this map is rejected at
# plan time - an unrecognised name must not be written through to the catalog,
# where a typo would silently become a new, meaningless property.
WORKSPACE_PROPERTIES = {
    "deletion_protection": _parse_boolean_workspace_property,
    # Refuses automated copies of this workspace's data INTO ANOTHER workspace
    # (CTAS, materialized-view refresh). Like deletion_protection it is ON unless
    # explicitly turned off, so this entry is what gives a workspace's owners
    # any way to opt out at all: without it `ALTER WORKSPACE ... SET
    # egress_protection` is rejected here as an unknown property, and the
    # catalog's default stands with no route to clear it.
    "egress_protection": _parse_boolean_workspace_property,
    # Whether the platform keeps this workspace's data compacted. UNLIKE its
    # two siblings this is not stored on the workspace: it is the presence or
    # absence of a WRITE grant held by the platform's maintenance identity, and
    # the executor routes it to the permissions capability instead of the
    # settings connector. It is listed here because this map is what decides
    # which property names `ALTER WORKSPACE ... SET` will accept at all, and
    # what type each one takes - both of which are true of this one too.
    #
    # The property exists so that turning maintenance on is a setting rather
    # than an access-list entry naming an identity the workspace's owner has
    # never heard of. The grant underneath is unchanged; what changes is that
    # nobody has to know it is a grant.
    "maintenance": _parse_boolean_workspace_property,
    # Whether this workspace appears in dataset LISTINGS - the OData service
    # document, and so every catalog tree drawn from it. Off means "readable,
    # but not worth putting in front of everyone": a library namespace whose
    # contents are forked once and would otherwise sit in every account's
    # catalog forever.
    #
    # NOT A PERMISSION, and the one thing to be clear about when reaching for
    # it: an unlisted workspace is still queryable by name, still appears in
    # information_schema, and is still named in provenance. Who may read it is
    # decided by grants and nowhere else.
    "listed": _parse_boolean_workspace_property,
    # Whether Opteryx may write to the Iceberg catalog this workspace is connected
    # to. OFF unless an owner turns it on: the lake is the customer's. The binder
    # refuses it for a workspace with no Iceberg catalog, where it would be stored
    # and mean nothing (`Writable.check_iceberg_setting`).
    "writes": _parse_boolean_workspace_property,
    # Whether OPTIMIZE also removes the expired snapshots of this workspace's Iceberg
    # tables and deletes the files only they used, which cannot be undone. OFF unless an
    # owner turns it on, and it does nothing unless `writes` is on too. For an Iceberg
    # workspace only, as `writes` is.
    "expire_snapshots": _parse_boolean_workspace_property,
}


def plan_alter_workspace(statement, *, plan_context, **kwargs):
    """
    Create a logical plan for ALTER WORKSPACE statement.

    ALTER WORKSPACE workspace SET property TO value

    The parser has no WORKSPACE object type, so the SQL rewriter
    (sql_rewriter.rewrite_alter_workspace) turns this into ALTER FUNCTION,
    which parses to the same `<name> SET <property> TO <value>` shape.
    """
    root_node = "AlterFunction"
    plan = LogicalPlan(plan_context)

    alter_statement = statement[root_node]

    workspace_name = extract_variable(alter_statement["function"]["name"])
    if isinstance(workspace_name, list):
        workspace_name = ".".join(workspace_name)
    if "." in workspace_name:
        raise UnsupportedSyntaxError(
            f"ALTER WORKSPACE names a workspace, not a relation within one (got '{workspace_name}'). Give the workspace name on its own."
        )

    operation = alter_statement.get("operation") or {}
    actions = (operation.get("Actions") or {}).get("actions") or []
    if len(actions) != 1 or "Set" not in actions[0]:
        raise UnsupportedSyntaxError(
            "Opteryx only supports 'ALTER WORKSPACE <workspace> SET <property> TO <value>'."
        )

    action = actions[0]["Set"]

    property_name = extract_variable(action["name"])
    if isinstance(property_name, list):
        property_name = ".".join(property_name)
    property_name = property_name.lower()

    parser = WORKSPACE_PROPERTIES.get(property_name)
    if parser is None:
        supported = ", ".join(sorted(WORKSPACE_PROPERTIES))
        raise UnsupportedSyntaxError(
            f"'{property_name}' is not a settable workspace property. Supported: {supported}."
        )

    values = action["value"].get("Values") or []
    if len(values) != 1:
        raise UnsupportedSyntaxError(
            f"Workspace property '{property_name}' takes a single value. Give exactly one value."
        )

    alter_workspace_node = AlterWorkspaceStep()
    alter_workspace_node.workspace_name = workspace_name
    alter_workspace_node.property_name = property_name
    alter_workspace_node.property_value = parser(property_name, values[0])

    plan.add_node(alter_workspace_node)

    return plan


def plan_alter_workspace_secure(statement, *, plan_context, **kwargs) -> LogicalPlan:
    """ALTER WORKSPACE <source> SET SECURE <object> TO <ws>[, ...] | DROP SECURE <object>.

    Synthesized by pre-parse. The SECURE flag sanctions ONE object - a task, a
    materialized view - to copy this workspace's data into the named destination
    workspaces despite `egress_protection`. It is a statement on the SOURCE
    workspace, gated on owning it, because the source is whose data leaves and
    the property being relaxed is the source's.

    Validated here, before anything is bound: an unqualified object would be
    completed against SOME workspace, and the only candidate - the source - is
    the wrong one (the object typically lives elsewhere), so it is refused rather
    than guessed. Destinations are workspace names; the source naming itself is
    refused because a copy that stays inside one workspace is never egress.
    """
    root = "AlterWorkspaceSecure"
    body = statement[root]

    workspace_name = body["workspace"]["value"]
    secure_object = _aside_object_name(body["object"])
    destinations = body["destinations"]
    if destinations is not None:
        destinations = [part["value"] for part in destinations]

    if secure_object.count(".") < 2:
        raise UnsupportedSyntaxError(
            f"**SECURE** names a fully-qualified object, as <workspace>.<collection>.<name>; "
            f"got '{secure_object}'. The object usually lives in a different workspace "
            f"from '{workspace_name}', so a short name cannot be completed safely."
        )

    if destinations is not None:
        unique = []
        for destination in destinations:
            if destination.lower() == workspace_name.lower():
                raise UnsupportedSyntaxError(
                    f"'{workspace_name}' cannot be a **SECURE** destination for its own data: "
                    "a copy that stays inside one workspace is not egress and is never refused."
                )
            if destination not in unique:
                unique.append(destination)
        destinations = unique

    node = AlterWorkspaceSecureStep()
    node.workspace_name = workspace_name
    node.secure_object = secure_object
    # None means DROP SECURE - withdraw the sanction.
    node.secure_destinations = destinations

    plan = LogicalPlan(plan_context)
    plan.add_node(node)
    return plan


def plan_create_collection(statement, *, plan_context, **kwargs):
    """
    Create a logical plan for CREATE COLLECTION statement.

    CREATE COLLECTION [IF NOT EXISTS] [workspace].[collection]

    Rewritten to CREATE SCHEMA by the SQL rewriter
    (sql_rewriter.rewrite_create_collection) since the parser has no COLLECTION
    object type of its own. `CREATE SCHEMA` spelled directly lands here too -
    the same aliasing DROP SCHEMA already has for DROP COLLECTION.
    """
    root_node = "CreateSchema"
    plan = LogicalPlan(plan_context)

    create_statement = statement[root_node]

    schema_name = create_statement["schema_name"]
    # The parser wraps the name; `Simple` is the only form a collection name can
    # take (an unqualified or dotted identifier).
    if not isinstance(schema_name, dict) or "Simple" not in schema_name:
        raise UnsupportedSyntaxError("CREATE COLLECTION expects a collection name. Write `CREATE COLLECTION <workspace>.<collection>`.")

    collection_name = extract_variable(schema_name["Simple"])
    if isinstance(collection_name, list):
        collection_name = ".".join(collection_name)

    # A collection lives inside exactly one workspace, so its name is always
    # `workspace.collection`. Rejected here rather than left for a connector to
    # discover, where a bare name would resolve to some default workspace and
    # silently create the collection somewhere the caller did not name.
    if collection_name.count(".") != 1:
        raise UnsupportedSyntaxError(
            f"CREATE COLLECTION names a collection as '<workspace>.<collection>' "
            f"(got '{collection_name}')."
        )

    # CLONE: fork every dataset in the source collection into this one
    # (FORKS_DESIGN.md S8.4). The parser carries it on CreateSchema exactly as
    # it does on CreateTable, so this is the same statement one level up - and
    # it is what makes "give me a copy of that sample" one statement rather
    # than one per table.
    clone_parts = create_statement.get("clone")
    if clone_parts is not None:
        source_collection = extract_variable(clone_parts)
        if isinstance(source_collection, list):
            source_collection = ".".join(source_collection)
        if str(source_collection).count(".") != 1:
            raise UnsupportedSyntaxError(
                f"**CREATE COLLECTION** ... **CLONE** names a collection as "
                f"{md_code('<workspace>.<collection>')} (got {md_code(str(source_collection))})."
            )
        if source_collection == collection_name:
            raise UnsupportedSyntaxError(
                f"Cannot clone {md_code(collection_name)} onto itself."
            )
        clone_node = CloneCollectionStep()
        clone_node.collection_name = collection_name
        clone_node.source_collection = source_collection
        plan.add_node(clone_node)
        return plan

    create_collection_node = CreateCollectionStep()
    create_collection_node.collection_name = collection_name
    create_collection_node.if_not_exists = create_statement.get("if_not_exists", False)

    plan.add_node(create_collection_node)

    return plan


def plan_drop(statement, *, plan_context, **kwargs):
    """
    Create a logical plan for DROP statement (VIEW or TABLE).

    DROP VIEW [IF EXISTS] view_name
    DROP TABLE [IF EXISTS] table_name
    """
    root_node = "Drop"
    plan = LogicalPlan(plan_context)

    drop_statement = statement[root_node]
    object_type = drop_statement.get("object_type")

    # The parser accepts these modifiers for every DROP form; Opteryx implements
    # none of them. Accepting them silently is worse than rejecting them: a
    # `DROP COLLECTION ... CASCADE` that quietly did not cascade reads as a
    # successful recursive drop, and `RESTRICT`/`PURGE` promise a guarantee about
    # dependants and storage reclamation that nothing here honours.
    for modifier in ("cascade", "restrict", "purge", "temporary"):
        if drop_statement.get(modifier, False):
            raise UnsupportedSyntaxError(
                f"Opteryx does not support `{modifier.upper()}` on DROP statements. Drop the object without the modifier."
            )

    if object_type == "View":
        # DROP VIEW path (unchanged)
        drop_view_node = DropViewStep()

        # Extract view names (can drop multiple views)
        names = drop_statement["names"]
        view_names = []
        for name_parts in names:
            view_name = extract_variable(name_parts)
            if isinstance(view_name, list):
                view_name = ".".join(view_name)
            view_names.append(view_name)

        drop_view_node.view_names = view_names

        # Extract IF EXISTS flag
        drop_view_node.if_exists = drop_statement.get("if_exists", False)

        plan.add_node(drop_view_node)
        return plan

    elif object_type == "Table":
        # DROP TABLE path (new)
        drop_relation_node = DropRelationStep()

        # Extract table names (can drop multiple tables)
        names = drop_statement["names"]
        relation_names = []
        for name_parts in names:
            relation_name = extract_variable(name_parts)
            if isinstance(relation_name, list):
                relation_name = ".".join(relation_name)
            relation_names.append(relation_name)

        drop_relation_node.relation_names = relation_names

        # Extract IF EXISTS flag
        drop_relation_node.if_exists = drop_statement.get("if_exists", False)

        plan.add_node(drop_relation_node)
        return plan

    elif object_type == "MaterializedView":
        # DROP MATERIALIZED VIEW - same node shape as DROP TABLE (the MV's
        # backing store is a dataset), flagged so execution routes to the
        # connector's MV drop (which also removes the refresh triggers from
        # every source dataset) and so the type guards can point a plain
        # DROP TABLE at the right statement, and vice versa.
        drop_relation_node = DropRelationStep()

        names = drop_statement["names"]
        relation_names = []
        for name_parts in names:
            relation_name = extract_variable(name_parts)
            if isinstance(relation_name, list):
                relation_name = ".".join(relation_name)
            relation_names.append(relation_name)

        drop_relation_node.relation_names = relation_names
        drop_relation_node.is_materialized_view = True
        drop_relation_node.if_exists = drop_statement.get("if_exists", False)

        plan.add_node(drop_relation_node)
        return plan

    elif object_type == "Schema":
        # DROP COLLECTION path — rewritten to DROP SCHEMA by the SQL rewriter
        # (sql_rewriter.rewrite_drop_collection) since the parser has no
        # COLLECTION object type of its own.
        drop_collection_node = DropCollectionStep()

        names = drop_statement["names"]
        collection_names = []
        for name_parts in names:
            collection_name = extract_variable(name_parts)
            if isinstance(collection_name, list):
                collection_name = ".".join(collection_name)
            collection_names.append(collection_name)

        drop_collection_node.collection_names = collection_names
        drop_collection_node.if_exists = drop_statement.get("if_exists", False)

        plan.add_node(drop_collection_node)
        return plan

    else:
        raise UnsupportedSyntaxError(f"DROP {object_type} is not supported")


def plan_drop_workspace(statement, *, plan_context, **kwargs):
    """
    Create a logical plan for DROP WORKSPACE statement.

    DROP WORKSPACE [IF EXISTS] workspace

    The parser has no WORKSPACE object type, so the SQL rewriter
    (sql_rewriter._rewrite_object_types) turns this into DROP FUNCTION -
    same trick ALTER WORKSPACE uses via ALTER FUNCTION (see
    plan_alter_workspace). Unlike DROP TABLE/VIEW/SCHEMA, DROP FUNCTION is
    its own top-level statement shape in the parser's AST (`DropFunction`,
    not the generic `Drop` object_type dispatch plan_drop handles), keyed by
    `func_desc` (a list of `{name, args}`) rather than `names` - hence a
    dedicated plan function instead of another branch in plan_drop.
    """
    root_node = "DropFunction"
    plan = LogicalPlan(plan_context)

    drop_statement = statement[root_node]

    func_descs = drop_statement.get("func_desc") or []
    if len(func_descs) != 1:
        raise UnsupportedSyntaxError("DROP WORKSPACE takes exactly one workspace name.")

    workspace_name = extract_variable(func_descs[0]["name"])
    if isinstance(workspace_name, list):
        workspace_name = ".".join(workspace_name)
    if "." in workspace_name:
        raise UnsupportedSyntaxError(
            f"DROP WORKSPACE names a workspace, not a relation within one (got '{workspace_name}'). Give the workspace name on its own."
        )

    drop_workspace_node = DropWorkspaceStep()
    drop_workspace_node.workspace_name = workspace_name
    drop_workspace_node.if_exists = drop_statement.get("if_exists", False)

    plan.add_node(drop_workspace_node)

    return plan


# The two SYMBOLIC argument values EXECUTE accepts, and the only two: the
# virtual-tag vocabulary the rest of the engine already speaks. `CURRENT` is
# the head; `PREVIOUS` is the previous version of the DATA, stepping over the
# compaction and statistics commits that changed no rows (the same
# `previous_user_snapshot` walk `VERSION AS OF PREVIOUS` reads through).
#
# These exist for ATTENDED runs only, and by the invoker's explicit choice.
# The firing path never uses them - it binds the literal ids of the commit that
# fired, because an unattended window must mean the same thing however late the
# worker runs it. A person typing CURRENT is standing there choosing "the head,
# now", and answers for it - which is what makes live resolution legitimate
# here and a race everywhere else. They are resolved to REAL snapshot ids at
# plan time (never to the engine's `VERSION AS OF 0` sentinel, whose
# resolve-at-read behaviour is the exact race the task design removes).
_SYMBOLIC_VERSION_WORDS = ("CURRENT", "PREVIOUS")


class _SymbolicVersion(str):
    """Marker: an argument that names a snapshot symbolically, not a value."""


def _execute_argument_value(expr: dict, argument_name: str):
    """The constant behind one `USING <value> AS <name>` argument.

    Task arguments are constants - the firing path binds a snapshot id, not an
    expression for the engine to evaluate - so anything that is not a literal is
    refused here. Letting a column reference through would fail much later, at
    the parameter binder, naming the placeholder it could not fill rather than
    the argument that could not be read.

    Two bare words are admitted as SYMBOLIC values rather than refused as
    identifiers - see `_SYMBOLIC_VERSION_WORDS`. Exactly two: they are the
    virtual-tag vocabulary, and one vocabulary means no aliases.
    """
    from opteryx.exceptions import UnsupportedSyntaxError

    identifier = expr.get("Identifier")
    if isinstance(identifier, dict):
        word = str(identifier.get("value", "")).upper()
        if word in _SYMBOLIC_VERSION_WORDS:
            return _SymbolicVersion(word)

    unary = expr.get("UnaryOp")
    if unary is not None and unary.get("op") in ("Minus", "Plus"):
        inner = _execute_argument_value(unary["expr"], argument_name)
        if not isinstance(inner, (int, float)) or isinstance(inner, bool):
            raise UnsupportedSyntaxError(
                f"**EXECUTE** argument `{argument_name}` applies a sign to a value "
                "that is not a number."
            )
        return -inner if unary["op"] == "Minus" else inner

    value = expr.get("Value")
    literal = value.get("value") if isinstance(value, dict) else None
    if literal is None:
        raise UnsupportedSyntaxError(
            f"**EXECUTE** argument `{argument_name}` is not a constant. **USING** "
            "takes literal values: a task's arguments are bound when it is fired, "
            "not evaluated against a relation."
        )
    if literal == "Null":
        return None
    if "Number" in literal:
        number = literal["Number"][0]
        return float(number) if any(c in number for c in ".eE") else int(number)
    if "Boolean" in literal:
        return literal["Boolean"]
    for quoted in ("SingleQuotedString", "DoubleQuotedString", "EscapedStringLiteral"):
        if quoted in literal:
            return literal[quoted]
    raise UnsupportedSyntaxError(
        f"**EXECUTE** argument `{argument_name}` is a literal that cannot be bound "
        "to a task parameter."
    )


# The two names a trigger-fired run binds - `_fire_task` writes
# `USING <parent> AS parent_version, <current> AS current_version` - and
# therefore the names by which a recorded statement declares itself WINDOWED. A
# task that reads either one processes the delta of one commit rather than
# rescanning, which is why running it by hand without saying which delta is
# refused below rather than defaulted.
# Ordered parent-then-current, the order `_fire_task` writes them and the only
# order a window reads in - a suggested spelling that came out alphabetical
# would tell someone to type their window backwards.
WINDOW_PARAMETERS = ("parent_version", "current_version")


def _placeholder_sites(node, in_version_of=False, relation=None, sites=None):
    """Where each `:name` placeholder sits in a parsed statement.

    Returns `{name: {"total": n, "version_of": n, "relations": {..}}}` -
    everything `_resolve_symbolic_versions` needs to decide whether a symbolic
    argument is usable: symbols only mean something in `VERSION AS OF` position,
    and only when every such position names ONE relation.
    """
    if sites is None:
        sites = {}
    if isinstance(node, list):
        for child in node:
            _placeholder_sites(child, in_version_of, relation, sites)
        return sites
    if not isinstance(node, dict):
        return sites

    if "Table" in node and isinstance(node["Table"], dict):
        table = node["Table"]
        name = ".".join(
            part["Identifier"]["value"]
            for part in (table.get("name") or [])
            if isinstance(part, dict) and "Identifier" in part
        )
        for key, child in table.items():
            _placeholder_sites(child, key == "version", name or relation, sites)
        return sites

    if "Placeholder" in node:
        raw = node["Placeholder"]
        raw = raw.get("value") if isinstance(raw, dict) else raw
        name = str(raw).lstrip(":?")
        entry = sites.setdefault(name, {"total": 0, "version_of": 0, "relations": set()})
        entry["total"] += 1
        if in_version_of:
            entry["version_of"] += 1
            if relation:
                entry["relations"].add(relation)
        return sites

    for child in node.values():
        _placeholder_sites(child, in_version_of, relation, sites)
    return sites


def _resolve_symbolic_versions(parsed: dict, arguments: dict) -> dict:
    """Turn CURRENT/PREVIOUS arguments into real snapshot ids, at plan time.

    A symbol names a snapshot OF something, and an EXECUTE argument is just a
    name - so the something is read from where the task's own statement puts the
    placeholder. That is only well-defined when every use is a `VERSION AS OF`
    position and all of them name one relation; anything else is refused with
    the reason, not guessed at.

    Resolution goes through the connector's own virtual-tag semantics, so
    PREVIOUS here is exactly what `VERSION AS OF PREVIOUS` would read: the
    previous version of the DATA, stepping over compaction and statistics
    commits that changed no rows. The ids bound are real and literal - the plan
    that runs is indistinguishable from one the user typed with numbers, and
    nothing resolves later.
    """
    from opteryx.connectors import connector_factory
    from opteryx.exceptions import UnsupportedSyntaxError

    sites = _placeholder_sites(parsed)
    resolved = dict(arguments)
    for name, value in arguments.items():
        if not isinstance(value, _SymbolicVersion):
            continue
        site = sites.get(name)
        if site is None or site["version_of"] == 0:
            raise UnsupportedSyntaxError(
                f"**{value}** only means something in a **VERSION AS OF** position, "
                f"and the task never uses `:{name}` there. Pass a literal value."
            )
        if site["total"] != site["version_of"]:
            raise UnsupportedSyntaxError(
                f"the task uses `:{name}` outside **VERSION AS OF** as well, where "
                f"**{value}** has no meaning. Pass a literal snapshot id."
            )
        if len(site["relations"]) != 1:
            raise UnsupportedSyntaxError(
                f"`:{name}` time-travels more than one relation, so **{value}** is "
                "ambiguous - it would name a different snapshot for each. Pass a "
                "literal snapshot id."
            )
        (relation,) = site["relations"]
        connector = connector_factory(relation, telemetry=None)
        if not getattr(connector, "supports_version_travel", False):
            raise UnsupportedSyntaxError(
                f"{relation} does not support version travel, so **{value}** cannot "
                "be resolved against it."
            )
        try:
            resolved[name] = connector.resolve_named_version(relation, str(value))
        except ValueError as exc:
            raise UnsupportedSyntaxError(str(exc)) from exc
    return resolved


def plan_execute(statement, *, plan_context, **kwargs):
    """Plan `EXECUTE <task> USING <value> AS <name>, ...`.

    Desugars to the task's own recorded statement, with the `USING` arguments
    bound to its named placeholders, and plans that through the same builder
    table the top level uses. A task is therefore any statement the engine can
    already plan, and executing one grants nothing the author of that statement
    did not already have.

    The statement is read here, at plan time, rather than carried on the
    EXECUTE: a task runs its CURRENT definition, so redefining one takes effect
    on its next execution rather than at some later moment nobody can point to.
    This mirrors `plan_refresh_materialized_view`, for the same reason.

    Binding goes through `parameter_dict_binder` - the same path a user's own
    parameterized query takes - so arguments are substituted into the AST only
    after it has been parsed, and an argument can never change how the task's
    SQL parses.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import UnsupportedSyntaxError
    from opteryx.planner.ast_rewriter import parameter_dict_binder
    from opteryx.third_party import sqloxide

    execute = statement["Execute"]

    # Forms of EXECUTE that other dialects give the keyword and this one does
    # not implement. Refused by name rather than ignored: silently dropping
    # `INTO` or `IMMEDIATE` would run something other than what was written.
    if execute.get("immediate"):
        raise UnsupportedSyntaxError(
            "**EXECUTE IMMEDIATE** is not supported. **EXECUTE** runs a task recorded "
            "in the catalog: **EXECUTE** <task> [**USING** <value> **AS** <name>, ...]."
        )
    if execute.get("into"):
        raise UnsupportedSyntaxError(
            "**EXECUTE ... INTO** is not supported; a task writes to the target its "
            "own statement names."
        )
    if execute.get("output") or execute.get("default"):
        raise UnsupportedSyntaxError(
            "**EXECUTE ... OUTPUT** and **EXECUTE ... DEFAULT** are not supported."
        )
    name_parts = execute.get("name") or []
    if not name_parts:
        raise UnsupportedSyntaxError(
            "**EXECUTE** requires the name of a task: **EXECUTE** <task> "
            "[**USING** <value> **AS** <name>, ...]."
        )

    # `EXECUTE IMMEDIATE 'sql'` and `EXECUTE TASK t` both PARSE, because neither
    # word is a keyword to this dialect - each is taken as the object name, with
    # what follows read as a positional argument. Left alone they would be
    # refused for the wrong reason, several words away from the one at fault, so
    # each is named here. (`immediate` above is the flag a dialect that does know
    # the keyword would set; this dialect never does, and both are checked so
    # neither arrangement can pass silently.)
    if len(name_parts) == 1 and execute.get("parameters") and not execute.get("has_parentheses"):
        noise_word = name_parts[0]["Identifier"]["value"].upper()
        if noise_word == "IMMEDIATE":
            raise UnsupportedSyntaxError(
                "**EXECUTE IMMEDIATE** is not supported. **EXECUTE** runs a task "
                "recorded in the catalog: **EXECUTE** <task> [**USING** <value> "
                "**AS** <name>, ...]."
            )
        if noise_word == "TASK":
            raise UnsupportedSyntaxError(
                "There is no **TASK** keyword in **EXECUTE**; it would be read as the "
                "task's own name. Write **EXECUTE** <task> [**USING** <value> **AS** "
                "<name>, ...]."
            )

    if execute.get("parameters"):
        raise UnsupportedSyntaxError(
            "**EXECUTE** takes named arguments: **USING** <value> **AS** <name>. "
            "Positional arguments are not supported - a task's parameters are matched "
            "by name, so their order carries no meaning."
        )

    relation_name = ".".join(part["Identifier"]["value"] for part in name_parts)

    arguments: dict = {}
    for argument in execute.get("using") or []:
        alias = argument.get("alias")
        if alias is None:
            raise UnsupportedSyntaxError(
                "every **USING** argument must be named: **USING** <value> **AS** "
                "<name>. A task's parameters are matched by name, never by position."
            )
        argument_name = alias["value"]
        if argument_name in arguments:
            raise UnsupportedSyntaxError(
                f"**EXECUTE** argument `{argument_name}` is given more than once."
            )
        arguments[argument_name] = _execute_argument_value(argument["expr"], argument_name)

    connector = connector_factory(relation_name, telemetry=None)
    if not isinstance(connector, Writable):
        raise UnsupportedSyntaxError(
            f"{relation_name} is not a task; **EXECUTE** only runs tasks."
        )

    # No `is_task` first: it reads the same catalog record this does.
    try:
        task_sql = connector.task_definition(relation_name)
    except ValueError as exc:
        raise UnsupportedSyntaxError(str(exc)) from exc

    parsed = sqloxide.parse_sql(task_sql, _dialect="opteryx")
    if len(parsed) != 1:
        raise UnsupportedSyntaxError(
            f"the recorded statement of task {relation_name} is not a single "
            "statement; it cannot be executed."
        )

    # A WINDOWED task run by hand must say which window. There is no default,
    # and specifically not (mark, head): the unattended window is bound from the
    # commit that fired the task, and a hand-run that quietly took "everything
    # since the last success" would be an unlogged catch-up - it consumes ground
    # the next triggered run then skips as superseded, or widens over, with
    # nothing recording that a person took it. The names it wants are the names
    # its own statement uses, so they are read back out and quoted.
    if not arguments:
        used = _placeholder_sites(parsed[0])
        wanted = [name for name in WINDOW_PARAMETERS if name in used]
        if wanted:
            raise UnsupportedSyntaxError(
                f"task {relation_name} consumes a window ("
                + ", ".join(f"`:{name}`" for name in wanted)
                + ") and no **USING** was given. There is no default window - an "
                "unattended run binds one from the commit that fired it, and "
                "guessing one here would make a hand-run a catch-up nothing "
                f"recorded. Name it: **EXECUTE** {relation_name} **USING** "
                + ", ".join(f"<value> **AS** {name}" for name in wanted)
                + "."
            )

    if any(isinstance(v, _SymbolicVersion) for v in arguments.values()):
        arguments = _resolve_symbolic_versions(parsed[0], arguments)

    bound = parameter_dict_binder(parsed[0], arguments)

    inner_root = next(iter(bound))
    if inner_root == "Execute":
        # A task that runs a task is a chain this planner would have to follow at
        # plan time, with no bound on its length and a cycle indistinguishable
        # from a long chain. Refused at one level rather than defended at N.
        raise UnsupportedSyntaxError(
            f"task {relation_name} is recorded as an **EXECUTE**; a task cannot run "
            "another task."
        )
    builder = QUERY_BUILDERS.get(inner_root)
    if builder is None:
        raise UnsupportedSyntaxError(
            f"task {relation_name} is recorded as a **{inner_root.upper()}** "
            "statement, which cannot be executed."
        )
    plan = builder(bound, plan_context=plan_context)

    # The write this task expands to carries the task's identity, so the egress
    # gate can ask whether a source workspace has marked THIS task SECURE. The
    # expanded statement is otherwise indistinguishable from the same INSERT
    # typed by hand - and a hand-typed copy names no object a source could have
    # sanctioned, which is exactly why the exemption is object-level and why it
    # rides on EXECUTE rather than on the statement text.
    for _, node in plan.nodes(True):
        if node.node_type in (LogicalPlanStepType.Insert, LogicalPlanStepType.Merge):
            # Merge as well as Insert: a task recorded as MERGE, UPDATE or DELETE
            # lands through the merge sink, and its snapshot's `produced-by`
            # must name the task the same way an INSERT task's does.
            node.executing_task = relation_name
    return plan


def plan_refresh_materialized_view(statement, *, plan_context, **kwargs):
    """Plan REFRESH MATERIALIZED VIEW <name>.

    Desugars to the view's own defining SELECT written back over its backing
    table - which is exactly what a refresh is. Reusing `_plan_ctas` rather than
    building a bespoke operator means a refresh inherits the CoRTAS write path
    unchanged: files written durably first, then a single
    `truncate_and_add_files` snapshot commit, so a refresh is atomic and a
    failed one leaves the previous contents in place.

    What changes versus the old arrangement is who says it. The refresh used to
    BE a `CREATE OR REPLACE TABLE ... AS`, composed by whoever fired it; now
    that statement is an internal detail of this one, and a user-written CTAS
    is refused against a materialized view (see `_reject_materialized_view_target`).
    The statement names the intent, and the intent is the only route in.

    The definition is read here, at plan time, rather than carried on the
    statement: a refresh runs the view's CURRENT definition, so redefining a
    view takes effect on its next refresh rather than at some later moment
    nobody can point to.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import UnsupportedSyntaxError
    from opteryx.third_party import sqloxide

    relation_name = _aside_object_name(statement["RefreshMaterializedView"]["name"])

    connector = connector_factory(relation_name, telemetry=None)
    if not isinstance(connector, Writable) or not connector.is_materialized_view(relation_name):
        raise UnsupportedSyntaxError(
            f"{relation_name} is not a materialized view; **REFRESH MATERIALIZED VIEW** "
            "only refreshes materialized views. A table's contents are changed with "
            "**INSERT** or **CREATE OR REPLACE TABLE**."
        )

    try:
        defining_sql = connector.materialized_view_definition(relation_name)
    except ValueError as exc:
        raise UnsupportedSyntaxError(str(exc)) from exc

    parsed = sqloxide.parse_sql(defining_sql, _dialect="opteryx")
    if len(parsed) != 1 or "Query" not in parsed[0]:
        raise UnsupportedSyntaxError(
            f"the recorded definition of materialized view {relation_name} is not a "
            "single **SELECT**; it cannot be refreshed."
        )

    return _plan_ctas(
        relation_name,
        if_not_exists=False,
        query_ast=parsed[0],
        or_replace=True,
        is_refresh=True, plan_context=plan_context)


def _plan_ctas(
    relation_name,
    if_not_exists,
    query_ast,
    or_replace=False,
    is_materialized_view=False,
    is_refresh=False,
    *,
    plan_context,
):
    """Plan CREATE TABLE ... AS SELECT.

    Builds: SELECT subtree (Exit-headed, kept - not stripped) → InsertNode
    (create_target=True). Mirrors plan_insert's SELECT-source branch: keeping
    the Exit node is what makes serial_engine.py route this onto execute_native
    (the native engine) instead of the legacy push-pipeline, which cannot drive
    an InsertNode sink attached anywhere else. Target schema is derived at bind
    time from the SELECT's exit columns.
    """
    plan = LogicalPlan(plan_context)

    # Snapshot the defining query BEFORE planning it - plan_query annotates
    # the AST dicts in place, and sqloxide.ast_to_sql rejects the mutated
    # shape when the insert operator re-renders it at registration time.
    defining_query = copy.deepcopy(query_ast) if is_materialized_view else None

    source_plan = plan_query(query_ast, plan_context=plan_context)
    exit_node_id = source_plan.exit_point()
    plan.absorb(source_plan)
    source_tail_id = exit_node_id

    insert_step = InsertStep()
    insert_step.relation_name = relation_name
    insert_step.values_feeder = None
    insert_step.source_tail_id = source_tail_id
    insert_step.explicit_columns = None
    insert_step.create_target = True
    insert_step.if_not_exists = if_not_exists
    insert_step.or_replace = or_replace
    insert_step.is_materialized_view = is_materialized_view
    # Marks the one write that is ALLOWED to target an existing materialized
    # view. Every other route to writing one is refused at bind time, so this
    # flag is the whole difference between a sanctioned refresh and a CTAS that
    # would quietly turn a view into a table.
    insert_step.is_refresh = is_refresh
    if is_materialized_view:
        # The defining query, kept as AST so the insert operator can re-render
        # it to SQL (sqloxide.ast_to_sql) for the catalog registration - the
        # same trick view_management uses for CREATE VIEW.
        insert_step.defining_query = defining_query

    insert_id = plan.add_node(insert_step)
    plan.add_edge(source_tail_id, insert_id)
    return plan


def _plan_clone(create_statement, target_name: str, clone_parts, *, plan_context):
    """Plan `CREATE TABLE <target> CLONE <upstream>`.

    A fork: the target's first manifest names the upstream's files, so nothing
    is read, copied or recomputed. The engine's part is naming the two ends and
    refusing the combinations that cannot mean anything; the catalog does the
    rest (FORKS_DESIGN.md S4).

    Reached from `plan_create_table` rather than given a statement of its own
    because the vendored parser already produces this shape - `CreateTable`
    with a `clone` field - so there is no grammar to add, no `pre_parse`
    intercept, and no new verb for the classifier, autocomplete or `SHOW
    CREATE` to learn.
    """
    source_name = extract_variable(clone_parts)
    if isinstance(source_name, list):
        source_name = ".".join(source_name)

    # Every one of these describes the shape of a table this statement is
    # defining. A clone defines none of it - it adopts the upstream's schema,
    # whole - so accepting them would mean silently ignoring what was written.
    for option in ["external", "temporary", "transient", "volatile", "iceberg", "or_replace"]:
        if create_statement.get(option):
            raise UnsupportedSyntaxError(
                f"**CREATE TABLE** ... **CLONE** does not take {option.upper().replace('_', ' ')}: "
                "a clone takes the schema and contents of the dataset it clones."
            )
    if create_statement.get("columns"):
        raise UnsupportedSyntaxError(
            "**CREATE TABLE** ... **CLONE** cannot declare columns - it takes the "
            "schema of the dataset it clones."
        )
    if create_statement.get("query") is not None:
        raise UnsupportedSyntaxError(
            "**CREATE TABLE** takes **CLONE** or **AS SELECT**, not both. **CLONE** copies "
            "a dataset by reference; **AS SELECT** runs a query and writes its rows."
        )

    if str(target_name).count(".") < 1 or str(source_name).count(".") < 1:
        raise UnsupportedSyntaxError(
            "**CREATE TABLE** ... **CLONE** names datasets, which are always at least "
            f"{md_code('<collection>.<dataset>')} "
            f"(got {md_code(str(target_name))} and {md_code(str(source_name))})."
        )

    plan = LogicalPlan(plan_context)
    clone_node = CloneRelationStep()
    clone_node.relation_name = target_name
    clone_node.source_relation = source_name
    clone_node.if_not_exists = bool(create_statement.get("if_not_exists", False))
    plan.add_node(clone_node)
    return plan


def plan_resync_relation(statement, *, plan_context, **kwargs):
    """Plan `ALTER TABLE <fork> RESYNC [FORCE]`.

    Synthesized by pre_parse - the parser's ALTER TABLE grammar has no such
    clause, and unlike the tag DDL there is nothing to smuggle through
    `SetTblProperties` because the statement carries no arguments.

    Whether the dataset IS a fork, whether it is behind, and whether FORCE is
    needed are all settled by the catalog at execution: each is a fact about
    two datasets' current snapshots, which a planner would have to read the
    catalog to learn and which could change between then and the commit.
    """
    load_statement = statement["ResyncRelation"]
    relation_name = _aside_object_name(load_statement["relation"])
    if str(relation_name).count(".") < 1:
        raise UnsupportedSyntaxError(
            f"**ALTER TABLE** ... **RESYNC** names a dataset, which is always at least "
            f"{md_code('<collection>.<dataset>')} (got {md_code(str(relation_name))})."
        )

    plan = LogicalPlan(plan_context)
    node = ResyncRelationStep()
    node.relation_name = relation_name
    node.force = bool(load_statement.get("force", False))
    plan.add_node(node)
    return plan


def plan_detach_relation(statement, *, plan_context, **kwargs):
    """Plan `ALTER TABLE <fork> DETACH`.

    The one fork statement that moves bytes - it copies everything the fork
    borrowed into the fork's own storage - which is why it is written out
    rather than happening implicitly on the first write to a fork.
    """
    load_statement = statement["DetachRelation"]
    relation_name = _aside_object_name(load_statement["relation"])
    if str(relation_name).count(".") < 1:
        raise UnsupportedSyntaxError(
            f"**ALTER TABLE** ... **DETACH** names a dataset, which is always at least "
            f"{md_code('<collection>.<dataset>')} (got {md_code(str(relation_name))})."
        )

    plan = LogicalPlan(plan_context)
    node = DetachRelationStep()
    node.relation_name = relation_name
    plan.add_node(node)
    return plan


def plan_create_table(statement, *, plan_context, **kwargs):
    """
    Create a logical plan for CREATE TABLE statement.

    CREATE TABLE [IF NOT EXISTS] table_name (
        column_name column_type [NOT NULL],
        ...
    )

    Maps sqloxide column types to LogicalCategory and constructs a RelationDescriptor.
    """
    from opteryx.types.schema import ColumnDescriptor
    from opteryx.types.schema import RelationDescriptor

    root_node = "CreateTable"
    plan = LogicalPlan(plan_context)

    create_table_node = CreateRelationStep()

    # Extract table name
    table_name_parts = statement[root_node]["name"]
    create_table_node.relation_name = extract_variable(table_name_parts)
    if isinstance(create_table_node.relation_name, list):
        create_table_node.relation_name = ".".join(create_table_node.relation_name)

    # Extract IF NOT EXISTS flag
    create_table_node.if_not_exists = statement[root_node].get("if_not_exists", False)

    relation_parts = _identifier_parts(table_name_parts)

    # CLONE path. Settled before the constraints are read, because a clone
    # declares no columns and therefore has nothing for a near end to point at -
    # and because every other option below is about a table whose shape this
    # statement is defining, which a clone's is not: it takes the upstream's.
    clone_parts = statement[root_node].get("clone")
    if clone_parts is not None:
        return _plan_clone(
            statement[root_node],
            target_name=create_table_node.relation_name,
            clone_parts=clone_parts,
            plan_context=plan_context,
        )

    relationships = _read_table_constraints(
        statement[root_node], create_table_node.relation_name, relation_parts
    )

    # CTAS path
    query_ast = statement[root_node].get("query")
    if query_ast is not None:
        # Check for unsupported options (or_replace is handled below, CTAS-only)
        for option in ["external", "temporary", "transient", "volatile", "iceberg"]:
            if statement[root_node].get(option):
                raise UnsupportedSyntaxError(f"**CREATE TABLE** option not supported: {option}")
        column_defs = statement[root_node].get("columns", [])
        if column_defs:
            raise UnsupportedSyntaxError("**CREATE TABLE** AS **SELECT** cannot specify column definitions. The column names and types come from the **SELECT**.")
        if relationships:
            # Not a silent drop and not an oversight: a CTAS plan is headed by an
            # Insert sink, and its columns are not known until the SELECT binds,
            # so there is nothing here to check a near end against. Declare it
            # once the table exists.
            raise UnsupportedSyntaxError(
                "**CREATE TABLE** AS **SELECT** cannot declare a **CONSTRAINT** - the columns "
                "come from the **SELECT** and are not known until it is bound. Declare it "
                "afterwards with '**ALTER TABLE** ... ADD CONSTRAINT ... **NOT ENFORCED**'."
            )
        return _plan_ctas(
            relation_name=create_table_node.relation_name,
            if_not_exists=create_table_node.if_not_exists,
            query_ast=query_ast,
            or_replace=statement[root_node].get("or_replace", False), plan_context=plan_context)

    # Check for unsupported options (plain CREATE TABLE form — or_replace not supported here)
    for option in ["or_replace", "external", "temporary", "transient", "volatile", "iceberg"]:
        if statement[root_node].get(option):
            raise UnsupportedSyntaxError(f"**CREATE TABLE** option not supported: {option}")

    # Parse columns
    columns = []
    column_defs = statement[root_node].get("columns", [])
    if not column_defs:
        raise UnsupportedSyntaxError("**CREATE TABLE** requires at least one column. List at least one column with its type.")

    for col_def in column_defs:
        col_name = col_def["name"]["value"]

        # ONE vocabulary: a declared column type resolves exactly as a CAST target
        # does (logical_planner_builders.column_type_from_ast). This used to be a
        # hand-written sqlparser-key → name map living only here, which is how DDL
        # came to reject NVARCHAR, VARBINARY, DECIMAL, TIME, INTERVAL, IPV4,
        # TIMESTAMP[unit] and every exact integer width — while silently widening
        # TINYINT/SMALLINT to INTEGER and REAL to DOUBLE (§14).
        from opteryx.planner.logical_planner.logical_planner_builders import (
            column_type_from_ast,
        )

        from opteryx.exceptions import SqlError as _SqlError

        try:
            sql_type_ct = column_type_from_ast(col_def, plan_context=plan_context)
        except (_SqlError, ValueError) as err:
            raise UnsupportedSyntaxError(
                f"unsupported column type in **CREATE TABLE** for '{col_name}': {err}"
            ) from err

        col_nullable, col_relationships = _read_column_options(
            col_name, col_def.get("options"), create_table_node.relation_name, relation_parts
        )
        relationships.extend(col_relationships)

        flat_col = ColumnDescriptor(name=col_name, column_type=sql_type_ct, nullable=col_nullable)
        columns.append(flat_col)


    # The table being created, as a description for the store: nothing is bound.
    schema = RelationDescriptor(name=create_table_node.relation_name, columns=columns)
    create_table_node.schema = schema
    # Declared here, written by the operator after the relation exists - the
    # store hangs off the dataset document, so there is nothing to hang one on
    # until then. The binder authorizes each far end and checks both columns,
    # exactly as it does for ALTER TABLE ... ADD CONSTRAINT.
    create_table_node.relationships = relationships
    _reject_duplicate_constraint_names(relationships)

    plan.add_node(create_table_node)
    return plan


def plan_truncate(statement, *, plan_context, **kwargs):
    """
    Create a logical plan for TRUNCATE TABLE statement.

    TRUNCATE [TABLE] table_name [IF EXISTS]
    """
    root = "Truncate"
    truncate_stmt = statement[root]

    if not truncate_stmt.get("table"):
        raise UnsupportedSyntaxError("**TRUNCATE** without TABLE keyword is not supported. Write `TRUNCATE TABLE <table>`.")

    table_names = truncate_stmt.get("table_names", [])
    if len(table_names) != 1:
        raise UnsupportedSyntaxError("**TRUNCATE** supports a single table name. Truncate one table per statement.")

    # Extract table name
    name_parts = table_names[0].get("name", [])
    relation_name = ".".join(p["Identifier"]["value"] for p in name_parts)

    plan = LogicalPlan(plan_context)
    node = TruncateRelationStep()
    node.relation_name = relation_name
    node.if_exists = truncate_stmt.get("if_exists", False)

    plan.add_node(node)
    return plan


def plan_optimize_table(statement, *, plan_context, **kwargs):
    """
    Create a logical plan for OPTIMIZE statement.

    OPTIMIZE TABLE table_name [FINAL]

    Opteryx only supports this form: the TABLE keyword is required (unlike
    Databricks, which allows `OPTIMIZE table_name`), and strategy is
    auto-detected from the table's stored CLUSTER BY / sort order, same as
    the scheduled compaction job. FINAL (ClickHouse's spelling for "merge
    harder") asks for the aggressive pass - see
    `opteryx.planner.compaction.selection.select_final_compaction_plan`.
    ClickHouse's ON CLUSTER/PARTITION/DEDUPLICATE and Databricks's
    WHERE/ZORDER BY are all parsed by the grammar but have no equivalent here
    yet, so they are rejected rather than silently ignored.
    """
    root = "OptimizeTable"
    optimize_stmt = statement[root]

    if not optimize_stmt.get("has_table_keyword"):
        raise UnsupportedSyntaxError(
            "**OPTIMIZE** without the TABLE keyword is not supported. Write `OPTIMIZE TABLE <table>`."
        )

    for clause, label in (
        ("on_cluster", "ON CLUSTER"),
        ("partition", "PARTITION"),
        ("deduplicate", "DEDUPLICATE"),
        ("predicate", "WHERE"),
        ("zorder", "ZORDER BY"),
    ):
        if optimize_stmt.get(clause):
            raise UnsupportedSyntaxError(
                f"**OPTIMIZE** does not support {label}. Only `OPTIMIZE TABLE <table> [FINAL]` is supported."
            )

    relation_name = extract_variable(optimize_stmt["name"])
    if isinstance(relation_name, list):
        relation_name = ".".join(relation_name)

    # OPTIMIZE desugars to `SELECT * FROM <relation>` with a compaction sink on
    # top - the shape DELETE and UPDATE already use (merge_desugar._attach_sink).
    #
    # WHY DESUGAR RATHER THAN SYNTHESIZE THE SCAN IN THE OPTIMIZER: the scan has
    # to be FULLY bound - schema, manifest, connector, commit timestamp, origin
    # stamping - and the binder is the only thing that does all of that. Emitting
    # the shape here means the binder binds this scan through exactly the path it
    # binds every other one. An optimizer building a Scan itself would be
    # reproducing that list from memory, and a half-bound node does not fail at
    # the optimizer - it fails, or silently mis-types, much later.
    #
    # WHICH FILES the scan reads is still the optimizer's decision:
    # CompactionPlanningStrategy narrows this scan's manifest to the selected
    # ones. The wildcard is load-bearing - compaction rewrites whole rows, so
    # every column must be read.
    from opteryx.planner.logical_planner.merge_desugar import _attach_sink
    from opteryx.planner.logical_planner.merge_desugar import _select_over
    from opteryx.planner.logical_planner.merge_desugar import _stamp_target_scan
    from opteryx.planner.logical_planner.merge_desugar import _writable_target

    table_factor = {
        "Table": {
            "name": [{"Identifier": {"value": part}} for part in relation_name.split(".")],
            "alias": None,
            "args": None,
            "with_hints": [],
        }
    }

    target = _writable_target(relation_name, "OPTIMIZE", kwargs.get("telemetry"))

    # A table's index column is invisible to `*`, and compaction must carry it: so a
    # table that has one names every column, in schema order (RAG design §5.2).
    from opteryx.types.schema import search_index_type

    _columns = target.relation_schema(relation_name).columns
    lineage = target.tracks_row_lineage(relation_name)
    if any(search_index_type(c) for c in _columns):
        names = [c.name for c in _columns]
        if lineage:  # the scan adds these below, and only `*` takes them in by itself
            from opteryx.constants.row_identity import ROW_IDENTITY_COLUMNS
            from opteryx.constants.row_identity import ROW_LINEAGE_COLUMNS

            names += ROW_IDENTITY_COLUMNS + ROW_LINEAGE_COLUMNS
        projection = [{"UnnamedExpr": {"Identifier": {"value": name}}} for name in names]
    else:
        projection = [{"Wildcard": {}}]
    query = _select_over(projection, table_factor, None, None)

    # ORDER BY the relation's clustering columns, when it has any. Emitted here,
    # in SQL, so the binder resolves it exactly as it resolves any other ORDER BY
    # - the alternative is an optimizer synthesizing a bound sort expression,
    # which is the half-bound-node trap.
    #
    # Emitted UNCONDITIONALLY and removed later when it turns out not to be
    # needed: whether a pass sorts depends on which rule selection picks, and
    # that is not known until the optimizer has read the manifest. Removing a
    # node is safe and routine; adding a correctly-bound one is not.
    # CompactionPlanningStrategy drops it for a brute plan, which never sorts.
    _sort_columns = target.cluster_by_columns(relation_name)
    if _sort_columns:
        query["Query"]["order_by"] = {
            "kind": {
                "Expressions": [
                    {
                        "expr": {"Identifier": {"value": column}},
                        "options": {"sort": None, "nulls_first": None},
                        "with_fill": None,
                    }
                    for column in _sort_columns
                ]
            },
            "interpolate": None,
        }

    plan = plan_query(query, plan_context=plan_context)
    if lineage:
        # Rows keep their ids when they move. The scan adds the columns the sink needs to
        # carry them, and `*` takes in every column the scan has.
        _stamp_target_scan(plan, relation_name, relation_name, "OPTIMIZE TABLE", lineage=True)

    sink = CompactionCommitStep()
    sink.relation_name = relation_name
    sink.final = bool(optimize_stmt.get("include_final"))
    return _attach_sink(plan, sink)


def plan_insert(statement, *, plan_context, **kwargs):
    """
    Create a logical plan for INSERT statement.

    Supports:
      INSERT INTO table_name [(c1, c2, ...)] VALUES (v1, v2), ...
      INSERT INTO table_name [(c1, c2, ...)] SELECT ...
    """
    root = "Insert"
    insert_stmt = statement[root]

    if insert_stmt.get("overwrite"):
        raise UnsupportedSyntaxError("**INSERT OVERWRITE** is not supported. **TRUNCATE** the table first, then **INSERT** into it.")

    body = insert_stmt["source"]["body"]

    # Target relation name
    table_name_parts = insert_stmt["table"]["TableName"]
    relation_name = ".".join(logical_planner_builders.build(p, plan_context=plan_context).value for p in table_name_parts)

    # Explicit column list (may be empty/None). sqloxide represents each column
    # reference as a compound-identifier part list; a plain (non-dotted) column
    # name is a single-element list wrapping an {"Identifier": {"value": ...}}.
    explicit_columns = []
    for col in insert_stmt.get("columns") or []:
        if (
            isinstance(col, list)
            and len(col) == 1
            and isinstance(col[0], dict)
            and "Identifier" in col[0]
        ):
            explicit_columns.append(col[0]["Identifier"]["value"])
        else:
            raise UnsupportedSyntaxError(
                f"Unsupported column reference in **INSERT** column list: {col}"
            )
    explicit_columns_tuple = tuple(explicit_columns) if explicit_columns else None

    plan = LogicalPlan(plan_context)

    if _is_plain_values(insert_stmt["source"]):
        # VALUES source — mirror the existing FromClause VALUES path.
        values_step = FunctionDatasetStep(
            function="VALUES"
        )
        values_step.alias = f"$insert_values-{random_string(6)}"
        values_step.values = [
            tuple(logical_planner_builders.build(value, plan_context=plan_context) for value in row["content"])
            for row in body["Values"]["rows"]
        ]
        # Generate placeholder column names. These will be replaced by visit_insert
        # with the actual column names from the target relation's schema.
        if values_step.values:
            num_cols = len(values_step.values[0])
            values_step.column_aliases = tuple(f"$col{i}" for i in range(num_cols))
        else:
            values_step.column_aliases = ()

        values_id = plan.add_node(values_step)

        # An Exit over the VALUES rows, as the SELECT source has: the sub-plan below
        # the Insert is then Exit-headed and runs on the native engine like any other
        # (execute_native takes nothing else). visit_insert rebinds the feeder to the
        # target's columns and rebinds this Exit's columns with it.
        exit_step = ExitStep()
        exit_step.columns = [Wildcard(arena=plan_context.expressions)]
        exit_id = plan.add_node(exit_step)
        plan.add_edge(values_id, exit_id)

        insert_step = InsertStep()
        insert_step.relation_name = relation_name
        insert_step.values_feeder = values_step
        insert_step.source_tail_id = exit_id
        insert_step.explicit_columns = explicit_columns_tuple
        insert_id = plan.add_node(insert_step)
        plan.add_edge(exit_id, insert_id)
    else:
        # SELECT source — plan the sub-query and keep its Exit node (it already
        # carries the correct final_columns/final_names from schema binding),
        # attaching the Insert sink onto it rather than stripping it. This
        # mirrors plan_explain's pattern and keeps the SELECT subplan genuinely
        # Exit-headed, which execute_native requires to run it on the native
        # engine instead of the legacy push-pipeline.
        source_plan = plan_query(insert_stmt["source"], plan_context=plan_context)
        exit_node_id = source_plan.exit_point()

        plan.absorb(source_plan)
        source_tail_id = exit_node_id

        insert_step = InsertStep()
        insert_step.relation_name = relation_name
        insert_step.values_feeder = None
        insert_step.source_tail_id = source_tail_id
        insert_step.explicit_columns = explicit_columns_tuple
        insert_id = plan.add_node(insert_step)
        plan.add_edge(source_tail_id, insert_id)

    return plan


def plan_analyze_query(statement, *, plan_context, **kwargs) -> LogicalPlan:
    root = "Analyze"

    if not statement[root]["has_table_keyword"]:
        raise UnsupportedSyntaxError("**ANALYZE** without TABLE keyword is not supported. Write `ANALYZE TABLE <table>`.")

    plan = LogicalPlan(plan_context)
    analyze_node = AnalyzeStep()
    analyze_node.action = "analyze_table"
    analyze_node.table_name = ".".join(
        part["Identifier"]["value"] for part in statement[root]["table_name"]
    )
    # FOR COLUMNS <list> scopes the analysis; empty list = whole table.
    # NB: not `.columns` — that attribute is reserved by the binder for
    # projection columns (post_bind expects bound column objects there).
    analyze_node.analyze_columns = [c["value"] for c in statement[root].get("columns") or []]

    analyze_id = plan.add_node(analyze_node)

    return plan


def plan_drop_statistics(statement, *, plan_context, **kwargs) -> LogicalPlan:
    """DROP STATISTICS ON t [FOR COLUMNS …] — synthesized by the planner's
    pre-parse interception (no native sqlparser grammar). Reuses the Analyze
    logical node / Table Management physical node, dispatching on `action`."""
    root = "DropStatistics"
    plan = LogicalPlan(plan_context)
    node = AnalyzeStep()
    node.action = "drop_statistics"
    node.table_name = _aside_object_name(statement[root]["table_name"])
    node.analyze_columns = list(statement[root].get("columns") or [])

    node_id = plan.add_node(node)

    return plan


def resolve_slot_value(value, slot: str) -> str:
    """Read a VALUE slot from the aside parser at plan time.

    A value slot (`src/aside/cursor.rs`, `ValueSlot`) arrives either as the
    literal the grammar read, or - where the reader wrote a placeholder - as
    the `{"Placeholder": ":name"}` node, which the AST rewriter replaces with
    the bound value before the planner sees it. An UNBOUND placeholder arrives
    here still a Placeholder (the rewriter does no work when no parameters were
    supplied) and fails with the same error any other unbound placeholder
    raises. It is never used as data: that is the whole point of routing these
    slots through the rewriter.

    Lived in `opteryx/planner/pre_parse.py` until that module was deleted, and
    its companion `_slot_value` went with it - the classification it did by
    regex is `ValueSlot::classify` now.

    Parameters:
        value: the slot, as it stands on the statement.
        slot:  what the slot is, for the error message.

    Returns:
        The string the statement should act on.
    """
    from opteryx.exceptions import ParameterError

    if isinstance(value, str):
        return value
    if "Placeholder" in value:
        raise ParameterError(
            "Unresolved parameter in query. Supply a value for every placeholder in the statement."
        )
    literal = value.get("Value")
    if isinstance(literal, dict) and "SingleQuotedString" in literal:
        return literal["SingleQuotedString"]
    raise ParameterError(
        f"The {slot} must be a string; the value supplied for its placeholder is not one."
    )


def _aside_object_name(parts) -> str:
    """Join an `ObjectName` from the aside parser back into a dotted name.

    The aside parser (`src/aside/`) returns names as sqlparser's own
    `ObjectName` - a list of `Identifier` parts - rather than as the flat string
    the regex layer captured. That is the whole point of it: a part can be
    backtick-quoted (`my-task`) or a `@@name` the AST rewriter has already
    resolved, neither of which survived the regex. Joining happens here, once
    the parts are final.
    """
    return ".".join(part["Identifier"]["value"] for part in parts)


def _reject_pronouns_in_task_body(task_sql: str, what: str) -> None:
    """Refuse the `$me` pronoun inside a task's body.

    A task's body is stored as TEXT and re-parsed when it fires, by a session
    that is not this one. Resolving `$me` here and storing the resolved text
    would pin the author's identity into a statement whose whole point is to
    run later as somebody else; storing it UNRESOLVED would leave the meaning
    to whoever re-parses it. Neither is a thing to choose silently, so v1
    refuses and says to write the name out.

    Matched on the TEXT, because the body is text here - it never becomes an
    AST in this process, which is exactly why the rewriter cannot reach it.
    Word-boundary matched so a column called `sum_me` is not mistaken for one;
    a backtick-quoted `` `$me` `` is a name the reader escaped and is left
    alone, the same rule the rewriter applies.

    The task's own name and its `ON <table>` are ordinary `ObjectName`s and DO
    resolve - they are read now, not later. See
    `docs/ASIDE_PARSER_DESIGN.md` §9.1.
    """
    import re as _re

    from opteryx.exceptions import UnsupportedSyntaxError
    from opteryx.planner.ast_rewriter.relation_pronouns import PRONOUNS

    for pronoun in PRONOUNS:
        if not _re.search(rf"(?<![`\w]){_re.escape(pronoun)}\b", task_sql, _re.IGNORECASE):
            continue
        raise UnsupportedSyntaxError(
            f"{md_code(pronoun)} cannot be used inside the statement a task runs, so "
            f"{md_code(what)} cannot be created. A task runs later, as the principal "
            f"its trigger names, so a pronoun in its body has no one answer. Write "
            f"the name out in full."
        )


def plan_create_property_graph(statement, *, plan_context, **kwargs) -> LogicalPlan:
    """CREATE [OR REPLACE] PROPERTY GRAPH [IF NOT EXISTS] <name> ... - from the aside parser.

    The parsed definition is carried as-is; the binder validates it against the
    element tables and renders the canonical text that is stored
    (docs/PROPERTY_GRAPH_DESIGN.md §2). Nothing about it is planned: a graph is
    catalog text, as a view is.
    """
    root = "CreatePropertyGraph"
    body = statement[root]
    plan = LogicalPlan(plan_context)
    plan.add_node(
        CreatePropertyGraphStep(
            graph_name=_aside_object_name(body["name"]),
            or_replace=body["or_replace"],
            if_not_exists=body["if_not_exists"],
            definition=body,
        )
    )
    return plan


def plan_drop_property_graph(statement, *, plan_context, **kwargs) -> LogicalPlan:
    """DROP PROPERTY GRAPH [IF EXISTS] <name> - from the aside parser."""
    body = statement["DropPropertyGraph"]
    plan = LogicalPlan(plan_context)
    plan.add_node(
        DropPropertyGraphStep(graph_name=_aside_object_name(body["name"]), if_exists=body["if_exists"])
    )
    return plan


def plan_create_task(statement, *, plan_context, **kwargs) -> LogicalPlan:
    """CREATE [OR REPLACE] TASK <name> AS <statement> — synthesized by pre-parse.

    The statement is parsed here - so a task that is not valid SQL is refused at
    creation rather than discovered when it fires, by which time the failure is a
    job nobody is watching and a derived table quietly going stale.

    It is deliberately NOT planned. A task's statement carries `:name`
    placeholders that are bound when it is EXECUTEd, and planning refuses an
    unbound placeholder ("Unresolved parameter in query") - so demanding a full
    plan here would reject exactly the parameterised tasks the design exists to
    support. Binding dummy values to get past that would be worse: they would
    decide types and constant-fold, so the thing checked would not be the thing
    that runs.

    The relations are read off the AST for the same reason. A task runs as a
    pinned identity, so `CREATE TASK` is "create a thing that executes as
    principal X"; what it reads and writes is what lets the binder insist the
    AUTHOR could have run it themselves.
    """
    from opteryx.exceptions import UnsupportedSyntaxError
    from opteryx.third_party import sqloxide
    from opteryx.utils.query_parser import _extract_tables_from_ast
    from opteryx.utils.query_parser import extract_write_targets

    root = "CreateTask"
    task_sql = statement[root]["statement"]
    task_name = _aside_object_name(statement[root]["name"])
    _reject_pronouns_in_task_body(task_sql, task_name)

    parsed = sqloxide.parse_sql(task_sql, _dialect="opteryx")
    if len(parsed) != 1:
        raise UnsupportedSyntaxError(
            f"A task runs ONE statement; this defines it with {len(parsed)}. "
            "Create a task per statement."
        )

    inner = parsed[0]
    inner_root = next(iter(inner))
    if inner_root in ("CreateTask", "DropTask", "Execute"):
        # A task that creates, drops or runs a task is a chain the planner would
        # have to follow, unbounded, with a cycle indistinguishable from a long
        # chain. Refused at one level rather than defended at N - the same rule
        # `plan_execute` applies.
        raise UnsupportedSyntaxError(
            f"A task cannot be defined as a **{inner_root.upper()}** statement; a "
            "task may not create, drop or run another task."
        )
    if inner_root not in QUERY_BUILDERS:
        raise UnsupportedSyntaxError(
            f"A task cannot be defined as a **{inner_root.upper()}** statement."
        )

    node = CreateTaskStep()
    node.task_name = task_name
    node.statement = task_sql
    node.or_replace = statement[root].get("or_replace", False)
    node.if_not_exists = statement[root].get("if_not_exists", False)
    # The dataset whose commits fire this task, if one was named. The trigger is
    # created alongside the task, the way a view's are - see the note on
    # `_CREATE_TASK_RE` for why it is declared rather than derived.
    on_table = statement[root].get("table")
    node.on_table = _aside_object_name(on_table) if on_table else None

    # Where it writes, separated from what it reads: a target needs WRITE and the
    # sources need only READ, so folding them together would demand read access
    # on a table a write-only grant covers.
    #
    # This is also what the task RECORDS as its `writes`, which is what lets a
    # pipeline be followed through a task rather than ending at it. Derived here
    # rather than declared, so it cannot disagree with the statement: a
    # `CREATE OR REPLACE` that repoints the task re-derives it in the same breath.
    targets = extract_write_targets(inner)
    node.target_tables = targets
    node.source_tables = [r for r in _extract_tables_from_ast(inner) if r not in targets]

    plan = LogicalPlan(plan_context)
    plan.add_node(node)
    return plan


def plan_drop_task(statement, *, plan_context, **kwargs) -> LogicalPlan:
    """DROP TASK [IF EXISTS] <name> — synthesized by pre-parse.

    A task owns no storage, so dropping one reclaims nothing and there is
    nothing for CASCADE or RESTRICT to decide. Triggers that fire it are left
    alone deliberately: they live on the datasets that fire them, and sweeping
    other datasets' documents from this statement is how a partial failure
    leaves a trigger nobody can see.
    """
    root = "DropTask"
    node = DropTaskStep()
    node.task_name = _aside_object_name(statement[root]["name"])
    node.if_exists = statement[root].get("if_exists", False)

    plan = LogicalPlan(plan_context)
    plan.add_node(node)
    return plan


def plan_alter_task(statement, *, plan_context, **kwargs) -> LogicalPlan:
    """ALTER TASK <name> AS <statement> — synthesized by pre-parse.

    The narrow form: it redefines what a task runs and nothing else. Unlike
    CREATE OR REPLACE TASK it may not carry `ON <table>` - it cannot repoint
    or create the trigger that fires the task, and cannot silently create the
    task either (see visit_alter_task). That is deliberate: a schedule
    trigger's next-due instant is recomputed on every registration a full
    CREATE OR REPLACE TASK makes (see opteryx-catalog's create_task), because
    the due instant is a function of the schedule and now - but this
    statement never touches the trigger at all, so a SQL-body-only edit
    cannot reset a clock it structurally cannot see.

    Parsed and bounded exactly as plan_create_task parses and bounds a fresh
    definition - see that docstring for why.
    """
    from opteryx.exceptions import UnsupportedSyntaxError
    from opteryx.third_party import sqloxide
    from opteryx.utils.query_parser import _extract_tables_from_ast
    from opteryx.utils.query_parser import extract_write_targets

    root = "AlterTask"
    task_sql = statement[root]["statement"]
    task_name = _aside_object_name(statement[root]["name"])
    _reject_pronouns_in_task_body(task_sql, task_name)

    parsed = sqloxide.parse_sql(task_sql, _dialect="opteryx")
    if len(parsed) != 1:
        raise UnsupportedSyntaxError(
            f"A task runs ONE statement; this redefines it with {len(parsed)}. "
            "Alter a task per statement."
        )

    inner = parsed[0]
    inner_root = next(iter(inner))
    if inner_root in ("CreateTask", "DropTask", "Execute"):
        raise UnsupportedSyntaxError(
            f"A task cannot be defined as a **{inner_root.upper()}** statement; a "
            "task may not create, drop or run another task."
        )
    if inner_root not in QUERY_BUILDERS:
        raise UnsupportedSyntaxError(
            f"A task cannot be defined as a **{inner_root.upper()}** statement."
        )

    node = AlterTaskStep()
    node.task_name = task_name
    node.statement = task_sql

    targets = extract_write_targets(inner)
    node.target_tables = targets
    node.source_tables = [r for r in _extract_tables_from_ast(inner) if r not in targets]

    plan = LogicalPlan(plan_context)
    plan.add_node(node)
    return plan


def plan_create_trigger(statement, *, plan_context, **kwargs) -> LogicalPlan:
    """CREATE [OR REPLACE] TRIGGER <name> ON <table> EXECUTE <task>, and the
    ON SCHEDULE / ON SIGNAL forms — synthesized by pre-parse.

    Standalone triggers exist because a task's firing condition is not always
    derivable from the task: a task may be fired by a dataset it does not read,
    by a clock, by a signal, or by nothing at all. A task has at most one
    trigger (the catalog's one-trigger rule - its window is one sequence), so
    this statement is also where that one firing condition is chosen. A
    materialized view's triggers ARE derived, and stay that way - this
    statement does not touch them.

    `table_name` is the HOLDER the trigger lives under: the dataset whose
    commits fire it, or - for a schedule or signal trigger, which has no source
    dataset - the task itself. `event_kind` says which; `schedule`, `time_zone`
    and `window_source` describe the event and are None where the form has no
    such clause.
    """
    root = "CreateTrigger"
    window_source = statement[root].get("window_source")
    node = CreateTriggerStep()
    node.trigger_name = statement[root]["name"]["value"]
    node.table_name = _aside_object_name(statement[root]["table"])
    node.task_name = _aside_object_name(statement[root]["task"])
    node.or_replace = statement[root].get("or_replace", False)
    node.if_not_exists = statement[root].get("if_not_exists", False)
    node.event_kind = statement[root].get("event_kind") or "commit"
    node.schedule = statement[root].get("schedule")
    node.time_zone = statement[root].get("time_zone")
    node.window_source = _aside_object_name(window_source) if window_source else None

    plan = LogicalPlan(plan_context)
    plan.add_node(node)
    return plan


def plan_alter_trigger_owner(statement, *, plan_context, **kwargs) -> LogicalPlan:
    """ALTER TRIGGER <name> ON <table> OWNER TO <principal>|CURRENT_USER.

    The identity an UNATTENDED run executes as. It is the trigger's rather than
    the task's because that is exactly what separates unattended from attended:
    a person running `EXECUTE` runs it as themselves and answers for it, so
    there is nothing to pin. A trigger fires with nobody present.
    """
    root = "AlterTriggerOwner"
    node = AlterTriggerOwnerStep()
    node.trigger_name = statement[root]["name"]["value"]
    node.table_name = _aside_object_name(statement[root]["table"])
    node.owner_is_current_user = statement[root].get("owner_is_current_user", False)
    node.new_owner = (
        None
        if node.owner_is_current_user
        else resolve_slot_value(statement[root]["new_owner"], "new owner")
    )

    plan = LogicalPlan(plan_context)
    plan.add_node(node)
    return plan


def plan_alter_trigger_suspended(statement, *, plan_context, **kwargs) -> LogicalPlan:
    """ALTER TRIGGER <name> ON <table> SUSPEND|RESUME — synthesized by pre-parse.

    A suspended trigger still exists and still records that it was reached; it
    just enqueues nothing. That is deliberately different from dropping it: the
    suppression stays visible where an operator looks for why a table stopped
    updating.
    """
    root = "AlterTriggerSuspended"
    node = AlterTriggerSuspendedStep()
    node.trigger_name = statement[root]["name"]["value"]
    node.table_name = _aside_object_name(statement[root]["table"])
    node.suspended = statement[root]["suspended"]

    plan = LogicalPlan(plan_context)
    plan.add_node(node)
    return plan


def plan_alter_trigger_minimum_interval(statement, *, plan_context, **kwargs) -> LogicalPlan:
    """ALTER TRIGGER <name> ON <table> SET MINIMUM INTERVAL TO <n> [SECONDS|MINUTES]
    — synthesized by pre-parse, which has already reduced the value to seconds.

    The floor between two firings of the trigger. Enforced by the catalog at
    fire time with a transactional claim, so two commits milliseconds apart
    cannot both fire; a commit inside the floor is recorded as `throttled`.
    0 removes the floor.
    """
    root = "AlterTriggerMinimumInterval"
    node = AlterTriggerMinimumIntervalStep()
    node.trigger_name = statement[root]["name"]["value"]
    node.table_name = _aside_object_name(statement[root]["table"])
    node.minimum_interval_seconds = int(statement[root]["minimum_interval_seconds"])

    plan = LogicalPlan(plan_context)
    plan.add_node(node)
    return plan


def plan_drop_trigger(statement, *, plan_context, **kwargs) -> LogicalPlan:
    """DROP TRIGGER [IF EXISTS] <name> ON <table> — synthesized by the planner's
    pre-parse interception (OpteryxDialect has no native sqlparser grammar for
    trigger statements). The table is required: trigger names are only unique
    per dataset, and it is the permission target (WRITE) the binder checks."""
    root = "DropTrigger"
    plan = LogicalPlan(plan_context)
    node = DropTriggerStep()
    node.trigger_name = statement[root]["name"]["value"]
    node.table_name = _aside_object_name(statement[root]["table"])
    node.if_exists = statement[root].get("if_exists", False)

    plan.add_node(node)

    return plan


def plan_alter_materialized_view_owner(statement, *, plan_context, **kwargs) -> LogicalPlan:
    """ALTER MATERIALIZED VIEW <name> OWNER TO <principal> — synthesized by the
    planner's pre-parse interception.

    Unlike REFRESH, this does not desugar into a CTAS: nothing is read and
    nothing is written but `runs-as` on each of the view's refresh triggers -
    all of them at once, which is the point of naming the view rather than a
    trigger - so it gets its own node, its own binder visitor, and its own
    permission check."""
    root = "AlterMaterializedViewOwner"
    plan = LogicalPlan(plan_context)
    node = AlterMaterializedViewOwnerStep()
    node.relation_name = _aside_object_name(statement[root]["name"])
    new_owner = statement[root]["owner"]
    # None is CURRENT_USER, which names no principal to resolve; anything else is
    # either the literal written or the value bound to its placeholder.
    node.new_owner = (
        None if new_owner is None else resolve_slot_value(new_owner, "new owner")
    )
    node.owner_is_current_user = statement[root].get("current_user", False)

    plan.add_node(node)

    return plan


def plan_alter_materialized_view_suspended(statement, *, plan_context, **kwargs) -> LogicalPlan:
    """ALTER MATERIALIZED VIEW <name> SUSPEND | RESUME — synthesized pre-parse.

    Suspends automatic refresh without removing the machinery that performs it.
    Dropping the view's triggers was previously the only way to stop it
    refreshing, and left no way to tell "deliberately off" from "quietly
    broken"."""
    root = "AlterMaterializedViewSuspended"
    plan = LogicalPlan(plan_context)
    node = AlterMaterializedViewSuspendedStep()
    node.relation_name = _aside_object_name(statement[root]["name"])
    node.suspended = statement[root]["suspended"]

    plan.add_node(node)

    return plan


# The object kinds the grant surface speaks, each an ARITY assertion on the
# name and a mapping to the pattern the permissions capability stores:
# (segments required, pattern template). A DATASET names three parts exactly;
# a WORKSPACE grant covers the whole subtree, so it maps to `w.*` rather than
# the bare name.
_GRANT_OBJECT_KINDS = {
    "workspace": (1, "{name}.*"),
    "collection": (2, "{name}.*"),
    "dataset": (3, "{name}"),
}


def _grant_object_pattern(object_kind: str, object_name: str) -> str:
    """Map a statement's `<kind> <object>` to the pattern the capability speaks.

    The kind is an arity assertion, checked here rather than guessed around: a
    DATASET with two name parts is an error naming what a dataset looks like,
    never a silent reinterpretation as a collection.
    """
    segments, template = _GRANT_OBJECT_KINDS[object_kind]
    if object_name.count(".") != segments - 1:
        shapes = {
            "workspace": "one part, e.g. `opteryx`",
            "collection": "two parts, e.g. `opteryx.ops`",
            "dataset": "three parts, e.g. `opteryx.ops.audit_log`",
        }
        raise UnsupportedSyntaxError(
            f"A {object_kind.upper()} is named with {shapes[object_kind]} - "
            f"'{object_name}' does not name a {object_kind}."
        )
    return template.format(name=object_name)


def _plan_grant_statement(statement, root: str, node_type, *, plan_context) -> LogicalPlan:
    plan = LogicalPlan(plan_context)
    node = step_classes()[node_type]()
    node.object_kind = statement[root]["object_kind"]
    # The object and the principal are value slots: either the literal the
    # pre-parse grammar captured, or the value bound to the placeholder written
    # there. An unbound placeholder raises here rather than becoming a principal
    # or an object named ":whatever".
    node.object_name = resolve_slot_value(statement[root]["object_name"], "granted object")
    node.pattern = _grant_object_pattern(node.object_kind, node.object_name)
    node.role = statement[root]["role"]
    node.principal = resolve_slot_value(statement[root]["principal"], "principal")

    plan.add_node(node)

    return plan


def plan_grant_access(statement, *, plan_context, **kwargs) -> LogicalPlan:
    """GRANT <role> ON <kind> <object> TO USER <user> — synthesized pre-parse.

    Adds exactly ONE policy; the permissions capability owns every rule (owner
    authority, no self-service, conflict refusal, audit). The binder gates it
    for pre-flight; the statement applies at execution."""
    return _plan_grant_statement(statement, "GrantAccess", LogicalPlanStepType.GrantAccess, plan_context=plan_context)


def plan_revoke_access(statement, *, plan_context, **kwargs) -> LogicalPlan:
    """REVOKE <role> ON <kind> <object> FROM USER <user> — synthesized pre-parse.

    Deletes exactly ONE policy, resolved 1:1 by (principal, pattern, role) —
    access held through a policy at a different level is reported, never
    narrowed and never silently left in place."""
    return _plan_grant_statement(statement, "RevokeAccess", LogicalPlanStepType.RevokeAccess, plan_context=plan_context)


def _plan_grant_listing(statement, root: str, node_type, effective: bool, *, plan_context) -> LogicalPlan:
    """The shared plan for the two grant listings.

    They differ in one property - `effective` - which selects which question
    the operator asks the capability. Everything else (the object-kind arity
    map, the pattern, the owner gate the binder applies, the four columns) is
    the same by construction, which is the point: the two statements are two
    questions about one object, not two features.
    """
    plan = LogicalPlan(plan_context)
    node = step_classes()[node_type]()
    node.object_kind = statement[root]["object_kind"]
    node.object_name = resolve_slot_value(statement[root]["object_name"], "granted object")
    node.pattern = _grant_object_pattern(node.object_kind, node.object_name)
    node.effective = effective

    plan.add_node(node)

    return plan


def plan_show_grants_on(statement, *, plan_context, **kwargs) -> LogicalPlan:
    """SHOW GRANTS ON <kind> <object> — synthesized pre-parse.

    Lists the stored policies AT an object, one row per policy - the console's
    access-list screen as SQL, and 1:1 with what a GRANT or REVOKE there would
    act on. Owner-gated on the same authority a GRANT there would need: who may
    see the grants is who may change them."""
    return _plan_grant_listing(
        statement, "ShowGrantsOn", LogicalPlanStepType.ShowGrantsOn, effective=False,
        plan_context=plan_context,
    )


def plan_show_effective_grants_on(statement, *, plan_context, **kwargs) -> LogicalPlan:
    """SHOW EFFECTIVE GRANTS ON <kind> <object> — synthesized pre-parse.

    Lists every stored policy that COVERS the object - the one attached to it
    plus the collection and workspace policies above it - so a dataset
    reachable only through the workspace owner's `w.*` names that owner rather
    than returning nothing. Same columns and same owner gate as SHOW GRANTS ON;
    on a WORKSPACE the two return the same rows, since a workspace listing is
    already every policy at every level."""
    return _plan_grant_listing(
        statement,
        "ShowEffectiveGrantsOn",
        LogicalPlanStepType.ShowEffectiveGrantsOn,
        effective=True,
        plan_context=plan_context,
    )


def plan_listen(statement, *, plan_context, **kwargs) -> LogicalPlan:
    """LISTEN TO <task> [FOR ...] — synthesized pre-parse.

    Subscribes the SESSION USER to a task's run outcomes; there is no form that
    subscribes anyone else, because a subscription is a claim on someone's
    attention and one person does not make it for another. The subscriber is
    therefore not carried on the node - the operator takes it from the execution
    context, which is the only place it can honestly come from.
    """
    root = "Listen"
    node = ListenStep()
    node.task_name = _aside_object_name(statement[root]["name"])
    # Already resolved to one of ERROR/SUCCESS/EVERYTHING by pre-parse; a
    # missing FOR clause arrives as EVERYTHING rather than as None.
    node.outcome = statement[root]["outcome"]

    plan = LogicalPlan(plan_context)
    plan.add_node(node)
    return plan


def plan_unlisten(statement, *, plan_context, **kwargs) -> LogicalPlan:
    """UNLISTEN <task> — synthesized pre-parse.

    Removes the session user's own subscription, whole. There is no FOR clause:
    changing which outcomes you hear about is UNLISTEN then LISTEN TO, which is
    also what the duplicate-LISTEN refusal hands the caller.
    """
    root = "Unlisten"
    node = UnlistenStep()
    node.task_name = _aside_object_name(statement[root]["name"])

    plan = LogicalPlan(plan_context)
    plan.add_node(node)
    return plan


def plan_show_listeners(statement, *, plan_context, **kwargs) -> LogicalPlan:
    """SHOW LISTENERS — recognized, and refused pending an architect ruling.

    The statement names no object, and `information_schema` in this engine is
    always WORKSPACE-QUALIFIED: every reader of it is built by
    `OpteryxConnector.table_engine()` for one workspace, and `information_schema
    .listeners` unqualified resolves to a workspace literally called
    `information_schema`. There is no session current-workspace to fall back on
    - `execution_context.schema` is carried for `current_schema()` and routes
    nothing - and `SHOW TASKS`, which would have had the same problem, does not
    exist.

    So there is nothing for a bare SHOW LISTENERS to read. Refused by name,
    naming the form that works, rather than shipped as a keyword that resolves
    to a baffling "dataset information_schema/listeners cannot be found" - and
    rather than quietly given a workspace slot the architect did not rule.

    The table itself is delivered and is the surface today; see
    docs/LISTEN_SQL_DESIGN.md §4.
    """
    from opteryx.exceptions import UnsupportedSyntaxError

    raise UnsupportedSyntaxError(
        "**SHOW LISTENERS** cannot yet name the workspace to read, so it lists "
        "nothing. Your subscriptions are in **information_schema.listeners**, "
        "qualified with the workspace: **SELECT** * **FROM** "
        "<workspace>.information_schema.listeners."
    )


def build_expression_tree(relation, dnf_list, *, plan_context):
    """
    Recursively build an expression tree from a DNF-like list structure.
    The structure can include:
      - Flat clauses (list of tuples) -> AND of predicates
      - OR groups (list of clauses) -> OR of them
      - Mixed (some tuples, some nested lists) -> AND between flat predicates and subgroup
      - Factored form [common, [or_clauses]] -> (common AND (OR ...))
    """

    # Unwrap redundant single nesting
    while isinstance(dnf_list, list) and len(dnf_list) == 1 and isinstance(dnf_list[0], list):
        dnf_list = dnf_list[0]

    # --- Case: Factored form [common_clause, [or_clauses]] ---
    if (
        isinstance(dnf_list, list)
        and len(dnf_list) == 2
        and isinstance(dnf_list[0], list)
        and isinstance(dnf_list[1], list)
        and all(isinstance(c, list) for c in dnf_list[1])
    ):
        common_clause, or_clauses = dnf_list
        left = build_expression_tree(relation, common_clause, plan_context=plan_context)
        right = build_expression_tree(relation, or_clauses, plan_context=plan_context)
        return And(left=left, right=right, arena=plan_context.expressions)

    # --- Case: flat clause (AND of tuples) ---
    if all(isinstance(x, tuple) for x in dnf_list):
        and_node = None
        for identifier, operator, value in dnf_list:
            if identifier is True or identifier is False:
                left_node = build_literal_node(identifier, plan_context=plan_context)
            else:
                left_node = LogicalColumn(
                    NodeType.IDENTIFIER, source_column=identifier, source=relation, 
                arena=plan_context.expressions)
            comparison_node = Comparison(
                value=operator,
                left=left_node,
                right=build_literal_node(value, plan_context=plan_context),
                arena=plan_context.expressions,
            )
            if operator.startswith("AnyOp"):
                comparison_node.left, comparison_node.right = (
                    comparison_node.right,
                    comparison_node.left,
                )
            and_node = (
                comparison_node
                if and_node is None
                else And(left=and_node, right=comparison_node, arena=plan_context.expressions)
            )
        return and_node

    # --- Case: OR group (list of clauses, each clause = list of tuples) ---
    if all(isinstance(x, list) and all(isinstance(p, tuple) for p in x) for x in dnf_list):
        or_node = None
        for clause in dnf_list:
            clause_node = build_expression_tree(relation, clause, plan_context=plan_context)
            or_node = (
                clause_node
                if or_node is None
                else Or(left=or_node, right=clause_node, arena=plan_context.expressions)
            )
        return or_node

    # --- Case: Mixed: some flat predicates and some nested groups ---
    if any(isinstance(x, tuple) for x in dnf_list) and any(isinstance(x, list) for x in dnf_list):
        flat_preds = [x for x in dnf_list if isinstance(x, tuple)]
        subgroups = [x for x in dnf_list if isinstance(x, list)]
        left = build_expression_tree(relation, flat_preds, plan_context=plan_context)
        right = build_expression_tree(relation, subgroups, plan_context=plan_context)
        return And(left=left, right=right, arena=plan_context.expressions)

    # --- Case: fallback, treat as OR of subgroups ---
    if isinstance(dnf_list, list):
        or_node = None
        for subgroup in dnf_list:
            subgroup_node = build_expression_tree(relation, subgroup, plan_context=plan_context)
            or_node = (
                subgroup_node
                if or_node is None
                else Or(left=or_node, right=subgroup_node, arena=plan_context.expressions)
            )
        return or_node

    raise ValueError(f"Unsupported DNF structure: {dnf_list}")


def plan_comment(statement, *, plan_context, **kwargs):
    """
    Create a logical plan for a COMMENT ON TABLE/VIEW statement.

    COMMENT [ IF EXISTS ] ON { TABLE | VIEW } object_name IS 'comment_text'
    """
    root_node = "Comment"
    plan = LogicalPlan(plan_context)

    comment_node = CommentStep()

    # Extract object name (e.g., workspace.collection.view)
    object_name_parts = statement[root_node]["object_name"]
    object_name = extract_variable(object_name_parts)
    if isinstance(object_name, list):
        object_name = ".".join(object_name)
    comment_node.object_name = object_name

    # TABLE and VIEW are the two object types Opteryx has anything to comment ON.
    # The rest of sqlparser's CommentObject parses cleanly and has to be turned away
    # by name here - COMMENT ON COLUMN in particular used to reach the operator, where
    # it failed as a missing *dataset* named `ws.collection.table.column`.
    #
    # These arrive as themselves. An earlier sqlparser had no TABLE or VIEW branch in
    # `parse_comment`, so the SQL rewriter rewrote both to EXTENSION on the way past and
    # this checked for that; sqlparser gained CommentObject::Table and ::View, which made
    # the rewrite a downgrade of a correct parse rather than a workaround for a missing
    # one, and it has been deleted.
    object_type = statement[root_node].get("object_type")
    if object_type not in ("Table", "View"):
        raise UnsupportedSyntaxError(
            f"Opteryx does not support '**COMMENT ON** {str(object_type).upper()}'; "
            "comments can be set on a TABLE or a VIEW."
        )
    comment_node.object_type = object_type

    # Extract the comment text
    comment_node.comment = statement[root_node].get("comment", "")

    # Extract IF EXISTS flag
    comment_node.if_exists = statement[root_node].get("if_exists", False)

    # Add the Comment node
    plan.add_node(comment_node)

    return plan


from opteryx.planner.logical_planner.merge_desugar import plan_delete  # noqa: E402
from opteryx.planner.logical_planner.merge_desugar import plan_merge  # noqa: E402
from opteryx.planner.logical_planner.merge_desugar import plan_update  # noqa: E402

def plan_call(statement, *, plan_context, **kwargs) -> LogicalPlan:
    """Plan `CALL <procedure>(<literal>, ...)`.

    CALL runs a procedure the HOST PROCESS registered (see `opteryx.procedures`), and
    it is the only way to reach one. A procedure is side-effecting, so it is a
    statement and never an expression: as a function it would be constant-folded at
    plan time, duplicated by common-subexpression elimination and evaluated once per
    row per morsel, making the number of times the side effect happens a property of
    the data rather than of the statement. As a statement it runs exactly once and no
    optimizer strategy can see it.

    Arguments must be LITERALS. A procedure is planned with no relation beneath it, so
    a column reference has nothing to resolve against; refusing it here names the
    argument at fault instead of failing later with an unbound identifier.

    The procedure is resolved at plan time so an unknown name or a wrong argument count
    fails before anything runs, and re-resolved at execution by name - the plan carries
    the name, not the callable, so nothing live is pinned into it.
    """
    from opteryx.procedures import get_procedure

    call = statement["Call"]

    # sqlparser reuses its Function node for CALL, so this branch can carry
    # function-call syntax that means nothing for a procedure - a procedure yields no
    # rows, so there is nothing to window over, filter or order. Each form is refused
    # by name rather than parsed and dropped: silently ignoring OVER would run
    # something other than what was written.
    if call.get("over") is not None:
        raise UnsupportedSyntaxError(
            f"{md_syntax('CALL')} does not take an {md_syntax('OVER')} clause; "
            "a procedure returns no rows to window over."
        )
    if call.get("filter") is not None:
        raise UnsupportedSyntaxError(
            f"{md_syntax('CALL')} does not take a {md_syntax('FILTER')} clause."
        )
    if call.get("within_group"):
        raise UnsupportedSyntaxError(
            f"{md_syntax('CALL')} does not take a {md_syntax('WITHIN GROUP')} clause."
        )
    if call.get("null_treatment") is not None:
        raise UnsupportedSyntaxError(
            f"{md_syntax('CALL')} does not take {md_syntax('IGNORE NULLS')} or "
            f"{md_syntax('RESPECT NULLS')}."
        )

    name_parts = call.get("name") or []
    if not name_parts:
        raise UnsupportedSyntaxError(
            f"{md_syntax('CALL')} requires the name of a procedure: "
            f"{md_code('CALL <procedure>(<value>, ...)')}."
        )
    procedure_name = ".".join(
        logical_planner_builders.build(part, plan_context=plan_context).value for part in name_parts
    ).upper()

    arguments = []
    args_branch = call.get("args")
    if args_branch not in (None, "None"):
        argument_list = args_branch["List"]
        if argument_list.get("duplicate_treatment") is not None:
            raise UnsupportedSyntaxError(
                f"{md_syntax('CALL')} does not take {md_syntax('DISTINCT')} or "
                f"{md_syntax('ALL')} before its arguments."
            )
        clauses = argument_list.get("clauses")
        if clauses:
            # Named rather than enumerated. sqlparser carries every in-argument
            # clause in this one list, and 0.63 added a third reachable one (the
            # aggregate filter, `WHERE`) to the ORDER BY and LIMIT this message
            # used to list - which then described the wrong syntax back to the
            # user. Reading the clause off the branch cannot fall out of step
            # with what sqlparser actually produces.
            found = sorted(clauses[0])[0] if isinstance(clauses[0], dict) else clauses[0]
            raise UnsupportedSyntaxError(
                f"{md_syntax('CALL')} does not take a {md_code(found)} clause "
                f"inside its arguments."
            )
        arguments = [logical_planner_builders.build(a, plan_context=plan_context) for a in argument_list["args"]]

    values = []
    for position, argument in enumerate(arguments, start=1):
        if argument.node_type != NodeType.LITERAL:
            raise UnsupportedSyntaxError(
                compose(
                    f"Argument {position} of {md_code(procedure_name)} is "
                    f"{md_code(format_expression(argument))}, which is not a literal",
                    f"{md_syntax('CALL')} runs a procedure on its own, with no relation "
                    "beneath it, so an argument cannot reference a column. Pass a value.",
                )
            )
        # A procedure is host Python: a string argument reaches it as text.
        values.append(argument.text() if type(argument.value) is bytes else argument.value)

    procedure = get_procedure(procedure_name)
    if procedure is None:
        # Deliberately does NOT list what IS registered: procedures are host-registered
        # and this engine exposes no discovery surface for them, so an error message is
        # not the place to become one.
        raise UnsupportedSyntaxError(
            f"Unknown procedure {md_code(procedure_name)}."
        )
    if len(values) != len(procedure.parameters):
        raise UnsupportedSyntaxError(
            f"{md_code(procedure_name)} takes {len(procedure.parameters)} argument(s) "
            f"({', '.join(procedure.parameters) or 'none'}); {len(values)} given."
        )

    node = CallProcedureStep()
    node.procedure_name = procedure_name
    node.arguments = values

    plan = LogicalPlan(plan_context)
    plan.add_node(node)
    return plan


_SECRET_WORKSPACE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _secret_workspace(ident: dict) -> str:
    """The workspace an `IN <workspace>` clause names, refused unless it is a
    plain identifier - it is interpolated into SQL by `plan_show_secrets`."""
    workspace = ident["value"]
    if not _SECRET_WORKSPACE.match(workspace):
        raise UnsupportedSyntaxError(f"'{workspace}' is not a workspace name.")
    return workspace


def plan_drop_secret(statement, *, plan_context, **kwargs) -> LogicalPlan:
    """DROP SECRET [IF EXISTS] <name> IN <workspace> (docs: jobs.opteryx secrets.md §2.4).

    Carries no value, so unlike CREATE SECRET it goes the ordinary route
    through the engine and the workspace's settings connector.
    """
    root = "DropSecret"
    node = DropSecretStep()
    node.secret_name = statement[root]["name"]["value"].lower()
    node.workspace_name = _secret_workspace(statement[root]["workspace"])
    node.if_exists = bool(statement[root].get("if_exists", False))
    plan = LogicalPlan(plan_context)
    plan.add_node(node)
    return plan


def plan_show_secrets(statement, *, plan_context, **kwargs) -> LogicalPlan:
    """SHOW SECRETS IN <workspace> - a read of `<workspace>.information_schema.secrets`.

    Planned as that query rather than as an operator of its own, so the
    statement and the relation cannot drift apart on what is shown or who may
    see it: the table holds the gate (workspace ALTER) and never sees key
    material, which the catalog strips before returning a record.
    """
    from opteryx.third_party import sqloxide

    workspace = _secret_workspace(statement["ShowSecrets"]["workspace"])
    parsed = sqloxide.parse_sql(
        "SELECT secret_name, secret_type, scope, created_by, created_at, updated_by, "
        "updated_at, last_used_at, use_count "
        f"FROM {workspace}.information_schema.secrets ORDER BY secret_name",
        _dialect="opteryx",
    )
    return plan_query(parsed[0], plan_context=plan_context)


def plan_service_account(statement, *, plan_context, **kwargs) -> LogicalPlan:
    """The service-account statements - synthesized pre-parse (src/aside/service_account.rs).

    CREATE / DROP / COMMENT ON SERVICE ACCOUNT, ALTER SERVICE ACCOUNT ... ADD
    FEDERATED CREDENTIAL | DROP CREDENTIAL, SHOW SERVICE ACCOUNTS and SHOW
    CREDENTIALS FOR SERVICE ACCOUNT all plan to one step carrying the request
    the service-accounts capability is handed. The translation of `branch` and
    `workflow` into the claims an identity service matches happens HERE, at
    planning, so a statement the translation refuses never reaches execution -
    and so a deployment that performs the statement outside the engine (from
    `request_for`) is refused identically.
    """
    from opteryx.managers.service_accounts import request_for

    request = request_for(statement)
    node = ServiceAccountStep()
    node.operation = request["operation"]
    node.request = request

    plan = LogicalPlan(plan_context)
    plan.add_node(node)
    return plan


QUERY_BUILDERS = {
    "Analyze": plan_analyze_query,
    # synthesized pre-parse, like DropTrigger and RefreshMaterializedView
    "AlterMaterializedViewOwner": plan_alter_materialized_view_owner,
    "AlterMaterializedViewSuspended": plan_alter_materialized_view_suspended,
    "DropStatistics": plan_drop_statistics,
    "DropTrigger": plan_drop_trigger,
    # CREATE SECRET is deliberately absent - see do_logical_planning_phase.
    "DropSecret": plan_drop_secret,
    "CreateServiceAccount": plan_service_account,
    "DropServiceAccount": plan_service_account,
    "CommentOnServiceAccount": plan_service_account,
    "AddFederatedCredential": plan_service_account,
    "DropServiceAccountCredential": plan_service_account,
    "ShowServiceAccounts": plan_service_account,
    "ShowServiceAccountCredentials": plan_service_account,
    "ShowSecrets": plan_show_secrets,
    # CREATE/DROP TASK — synthesized pre-parse; sqlparser has no TASK object
    # type, unlike EXECUTE which it parses natively.
    "CreateTrigger": plan_create_trigger,
    "AlterTriggerOwner": plan_alter_trigger_owner,
    "AlterTriggerSuspended": plan_alter_trigger_suspended,
    "AlterTriggerMinimumInterval": plan_alter_trigger_minimum_interval,
    "CreateTask": plan_create_task,
    "DropTask": plan_drop_task,
    "AlterTask": plan_alter_task,
    # LISTEN/UNLISTEN/SHOW LISTENERS — synthesized pre-parse. sqlparser HAS a
    # LISTEN grammar and it is deliberately unused; see pre_parse for why.
    "Listen": plan_listen,
    "Unlisten": plan_unlisten,
    "ShowListeners": plan_show_listeners,
    "Comment": plan_comment,
    # CALL <procedure>(...) - sqlparser parses this natively, on the same branch
    # shape as a function call. The procedure is host-registered; see opteryx.procedures.
    "Call": plan_call,
    # EXECUTE <task> USING ... — sqlparser parses this natively, so unlike
    # RefreshMaterializedView it needs no pre-parse interception.
    "Execute": plan_execute,
    "Explain": plan_explain,
    "Query": plan_query,
    "Set": plan_set_variable,
    "ShowColumns": plan_show_columns,
    "ShowCreate": plan_show_create_query,
    "ShowFunctions": plan_show_functions,
    "ShowVariable": plan_show_variables,  # generic SHOW handler; only SHOW VARIABLES is supported
    # "Use": plan_use
    "CreateSchema": plan_create_collection,  # CREATE COLLECTION, rewritten by the SQL rewriter
    "CreateView": plan_create_view,
    "AlterView": plan_alter_view,
    "CreatePropertyGraph": plan_create_property_graph,  # aside parser
    "DropPropertyGraph": plan_drop_property_graph,  # aside parser
    "AlterTable": plan_alter_table,
    "AlterFunction": plan_alter_workspace,  # ALTER WORKSPACE, rewritten by the SQL rewriter
    # ALTER WORKSPACE ... SET|DROP SECURE - synthesized pre-parse; the rewriter
    # leaves these two forms alone because they have no ALTER FUNCTION shape.
    "AlterWorkspaceSecure": plan_alter_workspace_secure,
    "DropFunction": plan_drop_workspace,  # DROP WORKSPACE, rewritten by the SQL rewriter
    "Drop": plan_drop,  # handles DROP VIEW and DROP TABLE
    "CreateTable": plan_create_table,
    # Fork statements - synthesized pre-parse (CREATE TABLE ... CLONE needs no
    # intercept: the vendored parser already produces it).
    "ResyncRelation": plan_resync_relation,
    "DetachRelation": plan_detach_relation,
    "Truncate": plan_truncate,
    "OptimizeTable": plan_optimize_table,
    "Insert": plan_insert,
    "Merge": plan_merge,
    # UPDATE and DELETE are MERGE with a degenerate source - same action
    # codes, same row addresses, same sink (see merge_desugar).
    "Update": plan_update,
    "Delete": plan_delete,
    "RefreshMaterializedView": plan_refresh_materialized_view,  # synthesized pre-parse
    # grant administration — synthesized pre-parse; the permissions capability
    # owns every rule, the engine parses, gates, and hands off
    "GrantAccess": plan_grant_access,
    "RevokeAccess": plan_revoke_access,
    "ShowGrantsOn": plan_show_grants_on,
    "ShowEffectiveGrantsOn": plan_show_effective_grants_on,
    # LOAD SAMPLE — synthesized pre-parse; the parser has no LOAD statement.
}


# The glob metacharacters that make a visibility-filter key a PATTERN rather than a
# relation name. A key holding none of these is only ever matched by exact lookup, so
# a caller passing no patterns pays one dict hit per scan, as before.
VISIBILITY_PATTERN_CHARACTERS = ("*", "?", "[")


def _insert_visibility_filter(logical_plan, nid, node, filter_dnf, telemetry, *, plan_context) -> None:
    """Insert the Filter node `filter_dnf` describes directly above the scan at `nid`.

    Called once per matching key, so a scan covered by several keys ends up under
    several stacked Filter nodes - which is the conjunction, without needing to
    combine the DNFs themselves.
    """
    if filter_dnf == []:
        # TODO: This is a hack to make sure that an empty list of filters
        # means that the relation should not be visible
        expression_tree = Comparison(
            value="Eq",
            left=build_literal_node(True, plan_context=plan_context),
            right=build_literal_node(False, plan_context=plan_context),
            arena=plan_context.expressions,
        )

        # If the filter is an empty list, it means that the relation should not be visible
        filter_node = FilterStep(
            condition=expression_tree,  # Use the built expression tree
            all_relations={node.relation, node.alias},
        )
        logical_plan.insert_node_after(filter_node, nid)
        telemetry.visibility_filters_blank_condition_added += 1
    if filter_dnf:
        # Do some basic simplification early, less binding etc to do if we can
        # eliminate some elements from the tree now
        start = time.monotonic_ns()
        filter_dnf = dnf.simplify_dnf(filter_dnf)
        telemetry.time_rewriting_visibility_filters += time.monotonic_ns() - start
        # Apply the transformation from DNF to an expression tree
        expression_tree = build_expression_tree(node.alias, filter_dnf, plan_context=plan_context)

        filter_node = FilterStep(
            condition=expression_tree,  # Use the built expression tree
            all_relations={node.relation, node.alias},
        )

        logical_plan.insert_node_after(filter_node, nid)
        telemetry.visibility_filters_condition_added += 1


def _compaction_is_filtered(relation: str) -> PermissionsError:
    """The error a row-filtered OPTIMIZE is refused with.

    Returned rather than raised so the two call sites read as `raise` and the
    message lives in one place. See `apply_visibility_filters` for why this
    refuses instead of exempting.
    """
    return PermissionsError(
        f"**OPTIMIZE** is not permitted on {md_code(relation)}: row-level "
        "visibility filters apply to it for this caller, and compaction rewrites "
        "every row it reads. Running it filtered would rewrite the relation with "
        "only the visible rows and retire the files holding the rest. A caller "
        "with the entitlement that lifts row-level filtering can compact it."
    )


def _replacement_is_filtered(target: str) -> PermissionsError:
    """The error a row-filtered caller replacing a row-filtered relation gets.

    See `apply_visibility_filters` for why this refuses instead of exempting.
    """
    return PermissionsError(
        f"{md_code(target)} cannot be built, refreshed or replaced by this caller: "
        "row-level visibility filters apply to it for them, and the statement writes "
        "its whole contents. Written under the filter it would hold only the caller's "
        "rows, and every other reader would find theirs missing. Run it as an identity "
        "the filters do not apply to."
    )


def _filter_key_matches(relation, visibility_filters: dict, pattern_keys) -> bool:
    """Whether any visibility filter key (exact or pattern) covers `relation`.

    A key whose value is `None` is "no filter" and does not count; `[]` is the
    deny-all and does.
    """
    if relation is None:
        return False
    if visibility_filters.get(relation) is not None:
        return True
    return any(
        visibility_filters[key] is not None and fnmatch.fnmatchcase(relation, key)
        for key in pattern_keys
    )


def apply_visibility_filters(
    logical_plan: LogicalPlan, visibility_filters: dict, telemetry,
    *,
    plan_context,
) -> LogicalPlan:
    """Attach the caller's row-level filters to the scans they cover.

    Keys are matched two ways: as an exact relation name, and - for keys holding a
    glob metacharacter - as an fnmatch pattern over the relation name. A scan gets
    EVERY key that matches it, not the first, and the matches are conjunctive: each
    becomes its own Filter node, so the rows served are the ones passing all of them.
    The most restrictive key therefore always wins, and a pattern can only narrow
    what an exact key already allowed - never widen it.

    Patterns exist so a caller can scope a whole namespace ("platform.*") instead of
    enumerating the relations in it. Enumeration is fail-open - a relation nobody
    remembered to add is served unfiltered, silently - and a namespace that keeps
    growing is precisely where that goes wrong. A pattern makes the default the other
    way round: a new relation under a covered namespace is filtered the moment it
    exists, and one that cannot carry the filter's column fails to bind rather than
    serving rows it should not.

    ⛔ EVERY SCAN IN THE FOREST, not just the plan graph. A subquery in an expression
    (scalar, `IN`, `EXISTS`) holds its plan as that expression's value, so a walk of
    `logical_plan` alone never meets its scans: until 2026-12-25 they were served
    unfiltered, and `SELECT (SELECT ... FROM x)` read every other caller's rows.

    Matching is case-sensitive (`fnmatchcase`, not `fnmatch`, whose case folding is
    platform-dependent) because relation names are.

    ⛔ A FILTERED COMPACTION PLAN IS REFUSED, not filtered. `OPTIMIZE TABLE x`
    desugars to `SELECT * FROM x` under a CompactionCommit sink, so without this
    it looks like an ordinary read and picks up the caller's filters - but its
    rows are not served to anyone, they are REWRITTEN BACK, while the sink
    retires the whole input files. A filter here does not hide rows, it DELETES
    them: every row the caller may not see is dropped from the rewritten file and
    the file that held it is retired in the same snapshot. Observed on
    `platform.billing.*`, the one namespace carrying a filter - an OPTIMIZE
    billed to the house account read only `billing_account = 'opteryx'` and would
    have rewritten 57,469 rows as 44,377. The catalog's row-count invariant
    refused all three commits; nothing else stood between the filter and
    rewritten billing history.

    REFUSED RATHER THAN EXEMPTED, deliberately. Exempting would silently hand
    every OPTIMIZE caller a full-table read of a relation they are only allowed
    part of, and make row-level security depend on which statement you wrapped
    the scan in. Refusing fails closed: a caller who may not see the whole
    relation may not rewrite it either. A caller who MAY see all of it arrives
    here with no filters at all - `data_admin` lifts them at the front door - so
    the exempt path needs no special case, and the only statement this rejects is
    one that would have destroyed data.

    Same category as the optimizer's `_STRATEGIES_SKIPPED_ON_COMPACTION` (D-10) -
    a compaction scan must not be narrowed, by column OR by row - and stated
    here, once, rather than at the binder's two call sites, so a third caller
    cannot miss it.

    ⛔ A FILTERED CALLER MAY NOT REPLACE A ROW-FILTERED RELATION, for the same
    reason. `CREATE MATERIALIZED VIEW`, `REFRESH MATERIALIZED VIEW` and `CREATE OR
    REPLACE TABLE ... AS` write the whole contents of a relation OTHER callers then
    read through their own filter. Written under the caller's filter it holds only
    the caller's rows and every other reader silently finds nothing. Observed on
    `platform.billing.charges_daily_*`: after their refresh triggers moved to an
    identity billed to the house account (Sep 2026), every refresh rebuilt them
    with `billing_account = 'opteryx'` only, and every tenant's charges read as
    zero for two months without an error anywhere.

    Decided on the TARGET alone, not on which sources are filtered: this function
    sees one plan at a time, and a source inside a shared CTE body is in another, so
    a test on the scans misses it. A relation in an unfiltered namespace (a user's
    own rollup of their billing rows) has no other readers to short-change, so
    writing it is just a filtered read and proceeds as one.
    """
    from opteryx.planner.relation_resolver import iter_plan_forest

    pattern_keys = [
        key
        for key in visibility_filters
        if any(character in key for character in VISIBILITY_PATTERN_CHARACTERS)
    ]

    is_compaction = any(
        node.node_type == LogicalPlanStepType.CompactionCommit
        for _, node in logical_plan.nodes(True)
    )

    for _, node in logical_plan.nodes(True):
        if (
            node.node_type == LogicalPlanStepType.Insert
            and (node.is_refresh or node.is_materialized_view or node.or_replace)
            and _filter_key_matches(node.relation_name, visibility_filters, pattern_keys)
        ):
            raise _replacement_is_filtered(node.relation_name)

    # Collected first: inserting a filter changes the plans being walked.
    for member in list(iter_plan_forest(logical_plan)):
        for nid, node in list(member.nodes(True)):
            if node.node_type == LogicalPlanStepType.Scan:
                # `None` is "no filter for this relation" and is not a match, which is
                # what keeps an unlisted relation unfiltered. `[]` IS a match - it is
                # the deny-all - so this cannot be a truthiness test.
                filter_dnf = visibility_filters.get(node.relation)
                if filter_dnf is not None:
                    if is_compaction:
                        raise _compaction_is_filtered(node.relation)
                    _insert_visibility_filter(member, nid, node, filter_dnf, telemetry, plan_context=plan_context)

                # A scan with no relation name (a subquery, a function scan) has nothing
                # for a pattern to match against; the exact lookup above already covers
                # anything keyed on it.
                if node.relation is None:
                    continue

                for key in pattern_keys:
                    if key != node.relation and fnmatch.fnmatchcase(node.relation, key):
                        pattern_dnf = visibility_filters[key]
                        if pattern_dnf is not None:
                            if is_compaction:
                                raise _compaction_is_filtered(node.relation)
                            _insert_visibility_filter(
                                member, nid, node, pattern_dnf, telemetry,
                                plan_context=plan_context,
                            )
    return logical_plan


def do_logical_planning_phase(parsed_statement: dict, *, plan_context) -> tuple:
    # The sqlparser ast is an array of asts

    statement_type = next(iter(parsed_statement))
    if statement_type not in QUERY_BUILDERS:
        from opteryx.exceptions import UnsupportedSyntaxError
        from opteryx.utils.sql import convert_camel_to_sql_case

        # SAVE RESULTS is parsed and classified here but executed by the service
        # that owns the results bucket — the engine does not know its results are
        # written to one, so it cannot be the thing that copies them. Reaching the
        # planner means whoever dispatched the statement did not recognize it,
        # which is a deployment skew rather than a statement the platform lacks:
        # say so, instead of "Opteryx does not support SAVE RESULTS", which sends
        # the reader looking for a missing feature.
        if statement_type == "SaveResults":
            raise UnsupportedSyntaxError(
                "**SAVE RESULTS** is run by the platform, not by the query engine. "
                "Reaching the engine means the service that dispatched it does not "
                "recognize the statement - check that it is up to date."
            )
        # CREATE SECRET is the same shape and for a stronger reason: it carries a
        # credential, and jobs.opteryx performs it at submission precisely so the
        # value never travels through a job document to reach an engine
        # (docs/design/secrets.md §2.2). The refusal names nothing from the
        # statement.
        if statement_type == "CreateSecret":
            raise UnsupportedSyntaxError(
                "**CREATE SECRET** is run by the platform at submission, not by the "
                "query engine. Reaching the engine means the service that dispatched "
                "it does not recognize the statement - check that it is up to date."
            )
        raise UnsupportedSyntaxError(
            f"Opteryx does not support '{convert_camel_to_sql_case(statement_type)}' type queries."
        )
    # CTEs are Common Table Expressions, they're variations of subqueries. The
    # statement's own WITH keeps its names; any other WITH met while planning is
    # hoisted under scope-unique names (_plan_scoped_query) and joins the same scope.
    plan_context.statement_with = _query_body(parsed_statement).get("with")
    plan_context.nested_ctes = {}
    ctes = extract_ctes(plan_context.statement_with, plan_context=plan_context)
    plan = QUERY_BUILDERS[statement_type](parsed_statement, plan_context=plan_context)
    ctes.update(plan_context.nested_ctes)
    return plan, parsed_statement, ctes
