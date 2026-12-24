# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""Common utilities and dispatcher for the BinderVisitor pattern."""

import re
from functools import lru_cache
from typing import Tuple

from opteryx.compiled.structures.plan_steps import PlanStep
from opteryx.planner.binder.aggregate import visit_aggregate_and_group, visit_distinct
from opteryx.planner.binder.binding_context import BindingContext
from opteryx.planner.binder.dataset import visit_function_dataset, visit_scan
from opteryx.planner.binder.filter import visit_filter
from opteryx.planner.binder.join import visit_join
from opteryx.planner.binder.order import visit_order
from opteryx.planner.binder.project import visit_exit, visit_project
from opteryx.planner.binder.set_ops import visit_except, visit_intersect, visit_set, visit_union, visit_unnest
from opteryx.planner.binder.window import visit_window
from opteryx.planner.binder.framed_window import visit_framed_window as _visit_framed_window
from opteryx.planner.binder.subquery import visit_comment, visit_materialized_cte_ref, visit_subquery
from opteryx.compiled.planner.binder_core import traverse
from opteryx.planner.binder.property_graph import visit_create_property_graph, visit_drop_property_graph
from opteryx.planner.binder.view import (
    visit_alter_view,
    visit_create_view,
    visit_drop_view,
    visit_show,
    visit_show_columns,
    visit_show_manifest,
    visit_show_snapshots,
    visit_show_lineage,
    visit_show_sources,
)
from opteryx.planner.binder.relation import (
    visit_add_column,
    visit_add_relationship,
    visit_drop_relationship,
    visit_alter_column_type,
    visit_alter_materialized_view_owner,
    visit_alter_materialized_view_suspended,
    visit_alter_relation,
    visit_alter_workspace,
    visit_alter_workspace_secure,
    visit_analyze,
    visit_create_collection,
    visit_clone_collection,
    visit_clone_relation,
    visit_create_relation,
    visit_detach_relation,
    visit_drop_collection,
    visit_drop_column,
    visit_drop_relation,
    visit_resync_relation,
    visit_create_tag,
    visit_drop_tag,
    visit_set_property,
    visit_unset_property,
    visit_create_embedding_index,
    visit_drop_embedding_index,
    visit_rollback_relation,
    visit_drop_trigger,
    visit_create_task,
    visit_alter_task,
    visit_create_trigger,
    visit_alter_trigger_suspended,
    visit_alter_trigger_minimum_interval,
    visit_drop_task,
    visit_listen,
    visit_unlisten,
    visit_alter_trigger_owner,
    visit_drop_workspace,
    visit_drop_secret,
    visit_compaction_commit,
    visit_rename_column,
    visit_rename_relation,
    visit_truncate_relation,
    visit_insert,
    visit_merge,
    visit_grant_access,
    visit_revoke_access,
    visit_show_grants_on,
    visit_show_effective_grants_on,
    visit_service_account,
)
from opteryx.planner.logical_planner import LogicalPlan

# Re-exported for backward compatibility with external callers (e.g. predicate_pushdown.py)
from opteryx.planner.binder.join_helpers import (  # noqa: F401
    convert_using_to_on,
    extract_join_fields,
    get_mismatched_condition_column_types,
)

CAMEL_TO_SNAKE = re.compile(r"(?<!^)(?=[A-Z])")

# Logical plan node types that legitimately need no binding: they carry no
# relation name to authorize and no columns to resolve, taking their schema
# from the node below them.
#
# This list is exhaustive by design. A node type that is neither here nor
# served by a visit_ method is a bug, and visit_node raises rather than passing
# it through - an unbound node is an unauthorized one, which is how ANALYZE,
# DROP STATISTICS and SHOW CREATE VIEW each shipped with no permission check.
NO_BINDER_REQUIRED = frozenset(
    {
        "Explain",  # wraps an already-bound subplan
        "Limit",  # row count only
        "HeapSort",  # rewritten from Order + Limit, both bound
        # CALL carries a procedure name and literal argument VALUES, both resolved by
        # `plan_call` against the procedure registry. There is no relation beneath it
        # and no identifier in it, so there is nothing for the binder to bind.
        "CallProcedure",
    }
)

# The statements that change a workspace's stored data, by the step attribute that
# names what each one writes. A connector may be `Writable` for a workspace that is
# not: the same class fronts the Opteryx catalog and a connected Iceberg catalog its
# owner has left read-only. `visit_node` asks once the step is bound - after the
# permission checks, and before any of the statement's query has run.
#
# Tasks, triggers and materialized view settings are not here: they are records kept
# about data, not writes to it, and the statement a task runs is checked when it runs.
WRITE_TARGETS = {
    "Analyze": "table_name",
    "Comment": "object_name",
    "CreateRelation": "relation_name",
    "CloneRelation": "relation_name",
    "CloneCollection": "collection_name",
    "ResyncRelation": "relation_name",
    "DetachRelation": "relation_name",
    "TruncateRelation": "relation_name",
    "AlterRelation": "relation_name",
    "RenameRelation": "relation_name",
    "RollbackRelation": "relation_name",
    "CreateTag": "relation_name",
    "DropTag": "relation_name",
    "AddColumn": "relation_name",
    "DropColumn": "relation_name",
    "RenameColumn": "relation_name",
    "AlterColumnType": "relation_name",
    "AddRelationship": "relation_name",
    "DropRelationship": "relation_name",
    "SetProperty": "relation_name",
    "UnsetProperty": "relation_name",
    "CreateEmbeddingIndex": "relation_name",
    "DropEmbeddingIndex": "relation_name",
    "CompactionCommit": "relation_name",
    "Insert": "relation_name",
    "Merge": "relation_name",
    "CreateCollection": "collection_name",
}
# DROP names several things, each with its own connector.
WRITES_BY_CONNECTOR = frozenset({"DropRelation", "DropCollection"})


def _require_writes(node: PlanStep, node_type: str) -> None:
    from opteryx.connectors.capabilities import Writable

    if node_type in WRITES_BY_CONNECTOR:
        targets = node.connectors.items()
    elif node_type in WRITE_TARGETS:
        targets = ((getattr(node, WRITE_TARGETS[node_type]), node.connector),)
    else:
        return
    for name, connector in targets:
        if isinstance(connector, Writable):
            connector.require_writes(name)


@lru_cache(maxsize=128)
def node_type_to_method_name(node_type: str) -> str:
    return f"visit_{CAMEL_TO_SNAKE.sub('_', node_type).lower()}"


class BinderVisitor:
    """
    The BinderVisitor visits each node in the query plan and adds catalogue information
    to each node. This includes:

    - identifiers, bound from the schemas
    - functions and aggregators, bound from the function catalogue
    - variables, bound from the variables collection

    """

    # The plan being traversed, set by traverse() so handlers (visit_insert, the set
    # operations, the relation collectors) can reach already-bound nodes by id. None
    # until a traversal starts - a handler called outside one sees that, explicitly.
    graph = None

    def visit_node(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
        """
        Visits a given node and returns a new node and context after binding catalog information.

        Parameters:
            node: Node
                The query plan node to visit.
            context: BindingContext
                The current binding context.

        Returns:
            Tuple[Node, BindingContext]
            The node and context after binding.
        """
        node_type = node.node_type.name  # type: ignore
        visit_method_name = node_type_to_method_name(node_type)
        visit_method = getattr(self, visit_method_name, None)
        if visit_method is None:
            if node_type not in NO_BINDER_REQUIRED:
                from opteryx.exceptions import InvalidInternalStateError

                raise InvalidInternalStateError(
                    f"Logical plan node '{node_type}' reached the Binder with no visitor. "
                    "Add a visit_ method for it, or add it to NO_BINDER_REQUIRED if it "
                    "genuinely needs no binding - a node type must not acquire a "
                    "silent pass-through by omission."
                )
            return node, context
        node, context = visit_method(node, context)
        _require_writes(node, node_type)
        return node, context

    def visit_aggregate_and_group(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_aggregate_and_group(self, node, context)

    # Aggregate nodes without grouping delegate to the group handler
    visit_aggregate = visit_aggregate_and_group

    def visit_distinct(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_distinct(self, node, context)

    def visit_filter(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
        return visit_filter(self, node, context)

    def visit_order(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
        return visit_order(self, node, context)

    def visit_join(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
        return visit_join(self, node, context)

    def visit_exit(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
        return visit_exit(self, node, context)

    def visit_project(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_project(self, node, context)

    def visit_scan(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
        return visit_scan(self, node, context)

    def visit_function_dataset(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_function_dataset(self, node, context)

    def visit_set(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
        return visit_set(self, node, context)

    def visit_union(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
        return visit_union(self, node, context)

    def visit_intersect(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_intersect(self, node, context)

    def visit_except(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
        return visit_except(self, node, context)

    def visit_unnest(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
        return visit_unnest(self, node, context)

    def visit_window(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
        return visit_window(self, node, context)

    def visit_framed_window(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
        return _visit_framed_window(self, node, context)

    def visit_show(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
        return visit_show(self, node, context)

    def visit_analyze(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
        return visit_analyze(self, node, context)

    def visit_show_columns(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_show_columns(self, node, context)

    def visit_show_manifest(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_show_manifest(self, node, context)

    def visit_show_snapshots(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_show_snapshots(self, node, context)

    def visit_show_lineage(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_show_lineage(self, node, context)

    def visit_show_sources(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_show_sources(self, node, context)

    def visit_create_view(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_create_view(self, node, context)

    def visit_alter_view(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_alter_view(self, node, context)

    def visit_drop_view(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_drop_view(self, node, context)

    def visit_create_property_graph(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_create_property_graph(self, node, context)

    def visit_drop_property_graph(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_drop_property_graph(self, node, context)

    def visit_create_relation(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_create_relation(self, node, context)

    def visit_drop_relation(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_drop_relation(self, node, context)

    def visit_clone_relation(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_clone_relation(self, node, context)

    def visit_clone_collection(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_clone_collection(self, node, context)

    def visit_resync_relation(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_resync_relation(self, node, context)

    def visit_detach_relation(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_detach_relation(self, node, context)

    def visit_create_collection(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_create_collection(self, node, context)

    def visit_drop_collection(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_drop_collection(self, node, context)

    def visit_drop_trigger(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_drop_trigger(self, node, context)

    def visit_create_trigger(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_create_trigger(self, node, context)

    def visit_alter_trigger_suspended(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_alter_trigger_suspended(self, node, context)

    def visit_alter_trigger_minimum_interval(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_alter_trigger_minimum_interval(self, node, context)

    def visit_create_task(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_create_task(self, node, context)

    def visit_alter_task(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_alter_task(self, node, context)

    def visit_alter_trigger_owner(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_alter_trigger_owner(self, node, context)

    def visit_drop_task(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_drop_task(self, node, context)

    def visit_listen(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
        return visit_listen(self, node, context)

    def visit_unlisten(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
        return visit_unlisten(self, node, context)

    def visit_create_tag(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_create_tag(self, node, context)

    def visit_drop_tag(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_drop_tag(self, node, context)

    def visit_set_property(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_set_property(self, node, context)

    def visit_unset_property(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_unset_property(self, node, context)

    def visit_rollback_relation(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_rollback_relation(self, node, context)

    def visit_create_embedding_index(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_create_embedding_index(self, node, context)

    def visit_drop_embedding_index(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_drop_embedding_index(self, node, context)

    def visit_alter_materialized_view_owner(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_alter_materialized_view_owner(self, node, context)

    def visit_alter_materialized_view_suspended(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_alter_materialized_view_suspended(self, node, context)

    def visit_grant_access(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_grant_access(self, node, context)

    def visit_revoke_access(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_revoke_access(self, node, context)

    def visit_show_grants_on(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_show_grants_on(self, node, context)

    def visit_show_effective_grants_on(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_show_effective_grants_on(self, node, context)

    def visit_service_account(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_service_account(self, node, context)

    def visit_truncate_relation(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_truncate_relation(self, node, context)

    def visit_alter_relation(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_alter_relation(self, node, context)

    def visit_rename_relation(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_rename_relation(self, node, context)

    def visit_add_column(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_add_column(self, node, context)

    def visit_drop_column(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_drop_column(self, node, context)

    def visit_rename_column(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_rename_column(self, node, context)

    def visit_add_relationship(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_add_relationship(self, node, context)

    def visit_drop_relationship(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_drop_relationship(self, node, context)

    def visit_alter_column_type(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_alter_column_type(self, node, context)

    def visit_compaction_commit(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_compaction_commit(self, node, context)

    def visit_alter_workspace(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_alter_workspace(self, node, context)

    def visit_alter_workspace_secure(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_alter_workspace_secure(self, node, context)

    def visit_drop_workspace(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_drop_workspace(self, node, context)

    def visit_drop_secret(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_drop_secret(self, node, context)

    def visit_insert(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_insert(self, node, context)

    def visit_merge(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_merge(self, node, context)

    def visit_comment(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_comment(self, node, context)

    def visit_materialized_cte_ref(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_materialized_cte_ref(self, node, context)

    def visit_subquery(
        self, node: PlanStep, context: BindingContext
    ) -> Tuple[PlanStep, BindingContext]:
        return visit_subquery(self, node, context)

    def traverse(
        self, graph: LogicalPlan, node: str, context: BindingContext
    ) -> Tuple[LogicalPlan, BindingContext]:
        return traverse(self, graph, node, context)
