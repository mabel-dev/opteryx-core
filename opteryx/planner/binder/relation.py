# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

from typing import Optional
from typing import Tuple

from opteryx.compiled.structures.plan_steps import PlanStep
from opteryx.compiled.structures.plan_steps import steps_with
from opteryx.exceptions import ColumnNotFoundError
from opteryx.planner.binder.binding_context import BindingContext
from opteryx.utils import suggest_alternative


def visit_create_relation(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """
    Bind the CREATE TABLE node to determine which connector should handle
    storing the table.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_action

    node.connector = connector_factory(node.relation_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.relation_name} does not support CREATE TABLE"
        )

    # Same tier as CTAS's fresh-create branch in visit_insert - creating a
    # brand-new relation requires writer or owner, checked here rather than
    # left to the connector (some connectors, e.g. the catalog, auto-vivify
    # the workspace/collection on first write with no gate of their own).
    if not can_perform_action(context.execution_context, node.relation_name, action="CREATE"):
        raise PermissionError(
            f"User does not have permission to create table {node.relation_name}"
        )

    # A CONSTRAINT declared in the CREATE carries the same two obligations
    # ALTER TABLE ... ADD CONSTRAINT carries, and for the same reasons - see
    # visit_add_relationship. The far end is gated at READ so nobody declares
    # relationships into data they have never seen, and both columns are checked
    # because this is the only validation point the store has.
    #
    # The near end differs in one way: the table does not exist yet, so its
    # columns are the ones this statement declares rather than the ones a
    # connector reports.
    declared_columns = {column.name for column in node.schema.columns}
    for relationship in node.relationships or []:
        if relationship["column_name"] not in declared_columns:
            raise ColumnNotFoundError(
                column=relationship["column_name"],
                dataset=node.relation_name,
                suggestion=suggest_alternative(relationship["column_name"], sorted(declared_columns)),
            )

        references_relation_name = relationship["references_relation_name"]
        if references_relation_name is None:  # a unique key has no far end
            continue
        if not can_perform_action(
            context.execution_context, references_relation_name, action="READ"
        ):
            raise PermissionError(
                f"User does not have permission to read {references_relation_name}, so it "
                f"cannot be referenced by a constraint on {node.relation_name}"
            )

        references_connector = connector_factory(
            references_relation_name, telemetry=context.telemetry
        )
        _require_column(
            references_connector, references_relation_name, relationship["references_column_name"]
        )

    node.columns = []
    return node, context


def visit_clone_relation(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """
    Bind CREATE TABLE <target> CLONE <upstream>.

    Four gates (FORKS_DESIGN.md S4.1, plus the metastore gate):

    * CREATE on the target - the same tier as any other CREATE TABLE, and first,
      so a caller who may not write the target learns that rather than being
      able to probe another workspace's protection state with a clone they were
      never going to be allowed to make;
    * READ on the upstream - a fork exposes nothing a `SELECT *` would not,
      so it is a read-tier act and not an owner-tier one;
    * EGRESS out of the upstream's workspace, which is the gate that actually
      decides whether forking is allowed at all.

    THE EGRESS CHECK IS THE POINT. A fork is exactly the standing, systematic
    copy that `egress_protection` exists to stop - a full mirror of someone
    else's data, kept off the back of a single `reader` grant - so it is
    refused while the upstream's workspace protects egress. No SECURE exemption
    applies: SECURE sanctions a NAMED OBJECT (a task, a materialized view), and
    a hand-run CLONE is not one, so the only way to open a workspace to forks
    is for its owner to turn the guard off deliberately.

    The fourth gate is not about permission at all: the upstream must be held
    in an Opteryx metastore, because a fork borrows its manifest - and so must
    the target, because only that metastore can create a fork. Both are checked
    after the permission gates and before egress, so that a caller who may not
    read the upstream learns that, rather than the shape of a workspace they
    have no grant on.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import EgressRestrictedError
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.exceptions import UnsupportedSyntaxError
    from opteryx.managers.permissions import can_perform_action
    from opteryx.exceptions import md_code

    node.connector = connector_factory(node.relation_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.relation_name} does not support CREATE TABLE ... CLONE"
        )

    if not can_perform_action(context.execution_context, node.relation_name, action="CREATE"):
        raise PermissionError(
            f"User does not have permission to create table {node.relation_name}"
        )

    if not can_perform_action(context.execution_context, node.source_relation, action="READ"):
        raise PermissionError(
            f"User does not have permission to read {node.source_relation}, so it cannot "
            "be cloned"
        )

    # ONLY AN OPTERYX-BACKED RELATION CAN BE FORKED. A clone borrows the
    # upstream's manifest entries and pins the snapshot they came from against
    # expiration, and both are mechanics of our own snapshot store: an Iceberg
    # or Postgres relation is governed by its own catalog, which has never
    # promised to keep anything for us, so a fork of one would name files that
    # can vanish underneath it. The connector puts the question to the
    # metastore actually holding the relation, because one connector fronts the
    # native catalog for one workspace and an external store for the next - see
    # `BaseConnector.supports_forking`.
    source_connector = connector_factory(node.source_relation, telemetry=context.telemetry)
    if not source_connector.supports_forking(node.source_relation):
        raise UnsupportedSyntaxError(
            f"{md_code(node.source_relation)} is not held in an Opteryx metastore, so it "
            "cannot be cloned - **CLONE** borrows the upstream's own manifest, which only "
            "an Opteryx-backed relation has. Copy it with **CREATE TABLE** ... "
            "**AS SELECT** instead."
        )

    # The TARGET too: the fork is created by the native metastore, which writes
    # its manifest and registers it on the upstream, so a target held anywhere
    # else has no clone operation to call.
    if not node.connector.supports_forking(node.relation_name):
        raise UnsupportedSyntaxError(
            f"{md_code(node.relation_name)} is not held in an Opteryx metastore, so a "
            "fork cannot be created there - **CLONE** makes a dataset that borrows its "
            "upstream's manifest, which only an Opteryx-backed relation can do. Copy it "
            "with **CREATE TABLE** ... **AS SELECT** instead."
        )

    refusals = node.connector.egress_verdict(node.relation_name, [node.source_relation])
    if refusals:
        raise EgressRestrictedError(refusals[0].message)

    node.columns = []
    return node, context


def visit_clone_collection(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """
    Bind CREATE COLLECTION <target> CLONE <source>.

    The table-level clone's gates, one level up: CREATE on the target
    collection, READ on the source collection, and egress out of the source's
    workspace. Per-dataset READ is settled at execution, where the source's
    contents are known - a collection's membership is not something the binder
    can enumerate without a catalog listing it would then have to repeat.

    The source's metastore is gated here exactly as it is for a single
    relation: a collection is not a thing that can be forked in its own right,
    it is a set of datasets each of which is forked, so a collection in a
    workspace whose relations cannot be cloned cannot be cloned either.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import EgressRestrictedError
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.exceptions import UnsupportedSyntaxError
    from opteryx.exceptions import md_code
    from opteryx.managers.permissions import can_perform_action

    node.connector = connector_factory(node.collection_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.collection_name} does not support CREATE COLLECTION ... CLONE"
        )

    if not can_perform_action(context.execution_context, node.collection_name, action="CREATE"):
        raise PermissionError(
            f"User does not have permission to create collection {node.collection_name}"
        )

    if not can_perform_action(context.execution_context, node.source_collection, action="READ"):
        raise PermissionError(
            f"User does not have permission to read {node.source_collection}, so it cannot "
            "be cloned"
        )

    # See visit_clone_relation: every dataset in the collection would be forked
    # the same way, and a workspace whose relations have no manifest of ours has
    # nothing for any of them to borrow.
    source_connector = connector_factory(node.source_collection, telemetry=context.telemetry)
    if not source_connector.supports_forking(node.source_collection):
        raise UnsupportedSyntaxError(
            f"{md_code(node.source_collection)} is not held in an Opteryx metastore, so it "
            "cannot be cloned - **CLONE** borrows each dataset's own manifest, which only "
            "an Opteryx-backed relation has."
        )

    # And the target collection, as for a single relation: every fork lands
    # there, and only the native metastore can create one.
    if not node.connector.supports_forking(node.collection_name):
        raise UnsupportedSyntaxError(
            f"{md_code(node.collection_name)} is not held in an Opteryx metastore, so forks "
            "cannot be created there - **CLONE** makes datasets that borrow their "
            "upstream's manifests, which only an Opteryx-backed collection can hold."
        )

    refusals = node.connector.egress_verdict(node.collection_name, [node.source_collection])
    if refusals:
        raise EgressRestrictedError(refusals[0].message)

    node.columns = []
    return node, context


def visit_resync_relation(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """
    Bind ALTER TABLE <fork> RESYNC [FORCE].

    ALTER on the fork, and nothing on the upstream. That asymmetry is
    deliberate: the reader was authorized to copy the upstream's data once,
    when the fork was created, and resyncing re-reads the same relationship
    rather than establishing a new one. Re-checking egress here would let an
    upstream owner strand existing forks in a half-updated state by turning
    the guard back on - which stops NEW forks, as it should, and should not
    reach inside ones already made.

    Whether the dataset is a fork at all, and whether FORCE was needed, are
    settled at execution: both are facts about two datasets' current snapshots.
    Whether it COULD be one is settled here - see the metastore gate below.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.exceptions import UnsupportedSyntaxError
    from opteryx.exceptions import md_code
    from opteryx.managers.permissions import can_perform_action

    node.connector = connector_factory(node.relation_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.relation_name} does not support ALTER TABLE ... RESYNC"
        )

    if not can_perform_action(context.execution_context, node.relation_name, action="ALTER"):
        raise PermissionError(
            f"User does not have permission to alter {node.relation_name}"
        )

    # ONLY AN OPTERYX-BACKED RELATION CAN BE A FORK. CLONE refuses any other
    # source (visit_clone_relation), so a relation held anywhere else was never
    # made by one - and its connector has no fork operations to call. Checked
    # after the permission gate, as CLONE's is, so a caller who may not alter
    # the relation learns that rather than where it is held.
    if not node.connector.supports_forking(node.relation_name):
        raise UnsupportedSyntaxError(
            f"{md_code(node.relation_name)} is not held in an Opteryx metastore, so it "
            "cannot be a fork - **RESYNC** acts on a dataset made by **CREATE TABLE** ... "
            "**CLONE**, which only an Opteryx-backed relation can be."
        )

    node.columns = []
    return node, context


def visit_detach_relation(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """
    Bind ALTER TABLE <fork> DETACH.

    Same gate as RESYNC, and for the same reason - it changes only the fork.
    DETACH copies the upstream's bytes into the caller's own storage, which
    sounds like egress; it is not. Those bytes are already in a dataset this
    caller owns and can read, and the copy makes the caller pay for storage
    they were getting for free. Refusing it would leave a fork permanently
    unable to stand on its own.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.exceptions import UnsupportedSyntaxError
    from opteryx.exceptions import md_code
    from opteryx.managers.permissions import can_perform_action

    node.connector = connector_factory(node.relation_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.relation_name} does not support ALTER TABLE ... DETACH"
        )

    if not can_perform_action(context.execution_context, node.relation_name, action="ALTER"):
        raise PermissionError(
            f"User does not have permission to alter {node.relation_name}"
        )

    # The same metastore gate as RESYNC's, for the same reason.
    if not node.connector.supports_forking(node.relation_name):
        raise UnsupportedSyntaxError(
            f"{md_code(node.relation_name)} is not held in an Opteryx metastore, so it "
            "cannot be a fork - **DETACH** acts on a dataset made by **CREATE TABLE** ... "
            "**CLONE**, which only an Opteryx-backed relation can be."
        )

    node.columns = []
    return node, context


def visit_drop_relation(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """
    Bind the DROP TABLE node to determine which connectors should handle
    removing the tables.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_action

    node.connectors = {}
    for relation_name in node.relation_names:
        connector = connector_factory(relation_name, telemetry=context.telemetry)
        if not isinstance(connector, Writable):
            raise ReadOnlyConnectorError(
                f"connector for {relation_name} does not support DROP TABLE"
            )

        # Ensure this user can drop the table - DROP is owner-only, a writer cannot
        if not can_perform_action(context.execution_context, relation_name, action="DROP"):
            raise PermissionError(f"User does not have permission to drop table {relation_name}")

        node.connectors[relation_name] = connector

    node.columns = []
    return node, context


def visit_create_collection(
    self, node: PlanStep, context: BindingContext
) -> Tuple[PlanStep, BindingContext]:
    """
    Bind the CREATE COLLECTION node to determine which connector should handle
    creating the collection.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_action

    node.connector = connector_factory(node.collection_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.collection_name} does not support CREATE COLLECTION"
        )

    # Creating a collection risks nothing existing, so this is the fresh-create
    # tier a writer holds - NOT the owner tier DROP COLLECTION requires, which
    # exists because dropping destroys. An owner policy covering the workspace
    # (e.g. "workspace.*") matches a 2-part collection name via fnmatch.
    if not can_perform_action(context.execution_context, node.collection_name, action="CREATE"):
        raise PermissionError(
            f"User does not have permission to create collection {node.collection_name}"
        )

    node.columns = []
    return node, context


def visit_drop_collection(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """
    Bind the DROP COLLECTION node to determine which connectors should handle
    removing the collections.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_action

    node.connectors = {}
    for collection_name in node.collection_names:
        connector = connector_factory(collection_name, telemetry=context.telemetry)
        if not isinstance(connector, Writable):
            raise ReadOnlyConnectorError(
                f"connector for {collection_name} does not support DROP COLLECTION"
            )

        # Same tier as DROP TABLE/VIEW - a writer's per-relation grant does not
        # extend to removing the collection itself, only an owner may. An
        # owner policy pattern covering the whole workspace (e.g. "workspace.*")
        # already matches a 2-part collection name via fnmatch, so no new
        # permission mechanism is needed for "owner of the workspace."
        if not can_perform_action(context.execution_context, collection_name, action="DROP"):
            raise PermissionError(
                f"User does not have permission to drop collection {collection_name}"
            )

        node.connectors[collection_name] = connector

    node.columns = []
    return node, context


def visit_alter_relation(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """
    Bind the ALTER TABLE ... CLUSTER BY node to determine which connector
    should handle persisting the new sort order.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_action

    node.connector = connector_factory(node.relation_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.relation_name} does not support ALTER TABLE"
        )

    # Same tier as DROP - ALTER changes the relation's physical layout, not
    # just its contents, so a writer cannot do it, only an owner can.
    if not can_perform_action(context.execution_context, node.relation_name, action="ALTER"):
        raise PermissionError(
            f"User does not have permission to alter table {node.relation_name}"
        )

    _reject_materialized_view_target(node, "**ALTER TABLE ... CLUSTER BY**")

    node.columns = []
    return node, context


def visit_rename_relation(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """
    Bind the ALTER TABLE ... RENAME TO node to determine which connector should
    handle moving the relation.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_action

    node.connector = connector_factory(node.relation_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.relation_name} does not support ALTER TABLE"
        )

    # A rename destroys the source name and creates the target one, so it is
    # gated at both ends: owner on the source (same tier as DROP - the old
    # relation stops existing under that name) and the fresh-create tier on the
    # target, so a writer cannot move a relation into a collection they have no
    # grant on. The workspace is guaranteed unchanged by the logical planner, so
    # both names resolve through the same connector.
    if not can_perform_action(context.execution_context, node.relation_name, action="ALTER"):
        raise PermissionError(
            f"User does not have permission to rename table {node.relation_name}"
        )
    if not can_perform_action(context.execution_context, node.new_relation_name, action="CREATE"):
        raise PermissionError(
            f"User does not have permission to rename table to {node.new_relation_name}"
        )

    _reject_materialized_view_target(node, "**ALTER TABLE ... RENAME TO**")

    node.columns = []
    return node, context


def visit_add_column(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """
    Bind the ALTER TABLE ... ADD COLUMN node to determine which connector
    should handle adding the column.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_action

    node.connector = connector_factory(node.relation_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.relation_name} does not support ALTER TABLE"
        )

    # Same tier as CLUSTER BY/RENAME TO - a column ADD changes what the relation
    # fundamentally is, not just its contents, so a writer cannot do it, only an
    # owner can.
    if not can_perform_action(context.execution_context, node.relation_name, action="ALTER"):
        raise PermissionError(
            f"User does not have permission to alter table {node.relation_name}"
        )

    _reject_materialized_view_target(node, "**ALTER TABLE ... ADD COLUMN**")

    node.columns = []
    return node, context


def visit_drop_column(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """
    Bind the ALTER TABLE ... DROP COLUMN node to determine which connector
    should handle removing the column.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_action

    node.connector = connector_factory(node.relation_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.relation_name} does not support ALTER TABLE"
        )

    if not can_perform_action(context.execution_context, node.relation_name, action="ALTER"):
        raise PermissionError(
            f"User does not have permission to alter table {node.relation_name}"
        )

    _reject_materialized_view_target(node, "**ALTER TABLE ... DROP COLUMN**")
    _guard_indexed_column(node, "drop")
    _guard_relationships_through_dropped_column(node, context)

    node.columns = []
    return node, context


def visit_rename_column(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """
    Bind the ALTER TABLE ... RENAME COLUMN node to determine which connector
    should handle renaming the column.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_action

    node.connector = connector_factory(node.relation_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.relation_name} does not support ALTER TABLE"
        )

    if not can_perform_action(context.execution_context, node.relation_name, action="ALTER"):
        raise PermissionError(
            f"User does not have permission to alter table {node.relation_name}"
        )

    _reject_materialized_view_target(node, "**ALTER TABLE ... RENAME COLUMN**")
    _guard_indexed_column(node, "rename")

    node.columns = []
    return node, context


def visit_add_relationship(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """Bind `ALTER TABLE ... ADD CONSTRAINT ... {FOREIGN KEY ... | UNIQUE ...} NOT ENFORCED`.

    A unique key is the near half of what follows: it names no second dataset.

    This is the first statement in the engine that names two datasets, so it is
    the first that has to authorize two, and the two ends are not the same
    question.

    The near (altered) dataset is gated at ALTER - owner - which is the tier
    every statement that changes a dataset's metadata already uses, CLUSTER BY
    among them. Nothing new.

    The far (referenced) dataset is gated at READ, and that check has no
    precedent here: no other DDL statement reaches a second dataset at all. It
    is a correctness control, not a confidentiality one - you had to know the far
    dataset's name to type the statement, so refusing it conceals nothing. What
    it stops is somebody declaring relationships into data they have never seen,
    which produces confident garbage and puts the far dataset's name in front of
    everyone who can read the near one. Grants are per-dataset, so owning the
    near table says nothing about being able to read the far one even though the
    logical planner has already confined both to the same workspace.

    Both columns are checked to exist. A declaration naming a column that is not
    there is not a relationship, and this statement is the only validation point
    the store has - the store is not writable any other way.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_action

    node.connector = connector_factory(node.relation_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.relation_name} does not support ALTER TABLE"
        )

    if not can_perform_action(context.execution_context, node.relation_name, action="ALTER"):
        raise PermissionError(
            f"User does not have permission to alter table {node.relation_name}"
        )

    if node.references_relation_name is not None and not can_perform_action(
        context.execution_context, node.references_relation_name, action="READ"
    ):
        raise PermissionError(
            f"User does not have permission to read {node.references_relation_name}, so it "
            f"cannot be referenced by a constraint on {node.relation_name}"
        )

    _reject_materialized_view_target(node, "**ALTER TABLE ... ADD CONSTRAINT**")

    # IF EXISTS makes a missing TABLE a no-op, and a relation that is not there
    # has no columns to check. Without this the column check below would report
    # the very absence the statement asked to tolerate, and it would report it
    # as the connector's "relation does not exist", not as anything a reader
    # could act on. The far end is not checked either - there is no declaration
    # to validate when nothing is being declared - but both permission gates
    # above have already been answered, since what the caller may do does not
    # depend on what happens to exist.
    if node.if_exists and not node.connector.relation_exists(node.relation_name):
        node.columns = []
        return node, context

    _require_column(node.connector, node.relation_name, node.column_name)

    if node.references_relation_name is not None:
        # Read-only is enough for the far end: nothing is written there.
        references_connector = connector_factory(
            node.references_relation_name, telemetry=context.telemetry
        )
        _require_column(
            references_connector, node.references_relation_name, node.references_column_name
        )

    node.columns = []
    return node, context


def visit_drop_relationship(
    self, node: PlanStep, context: BindingContext
) -> Tuple[PlanStep, BindingContext]:
    """Bind `ALTER TABLE ... DROP CONSTRAINT`.

    One end only: the constraint is named, not the dataset it referenced, and
    removing a declaration discloses nothing about the far side. Owner on the
    near dataset, the same tier that added it.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_action

    node.connector = connector_factory(node.relation_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.relation_name} does not support ALTER TABLE"
        )

    if not can_perform_action(context.execution_context, node.relation_name, action="ALTER"):
        raise PermissionError(
            f"User does not have permission to alter table {node.relation_name}"
        )

    _reject_materialized_view_target(node, "**ALTER TABLE ... DROP CONSTRAINT**")

    node.columns = []
    return node, context


def _require_column(connector, relation_name: str, column_name: str) -> None:
    """Refuse a relationship end that names a column the dataset does not have."""
    column_types = connector.relation_column_types(relation_name)
    if column_name not in column_types:
        raise ColumnNotFoundError(
            column=column_name,
            dataset=relation_name,
            suggestion=suggest_alternative(column_name, list(column_types)),
        )


def visit_alter_column_type(
    self, node: PlanStep, context: BindingContext
) -> Tuple[PlanStep, BindingContext]:
    """
    Bind the ALTER TABLE ... ALTER COLUMN ... TYPE node: resolve the connector,
    and reject an illegal type change before anything is written.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.exceptions import UnsupportedSyntaxError
    from opteryx.managers.permissions import can_perform_action
    from opteryx.types import is_legal_widen

    node.connector = connector_factory(node.relation_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.relation_name} does not support ALTER TABLE"
        )

    if not can_perform_action(context.execution_context, node.relation_name, action="ALTER"):
        raise PermissionError(
            f"User does not have permission to alter table {node.relation_name}"
        )

    _reject_materialized_view_target(node, "**ALTER TABLE ... ALTER COLUMN ... TYPE**")
    _guard_indexed_column(node, "change the type of")

    current_types = node.connector.relation_column_types(node.relation_name)
    if node.column_name not in current_types:
        raise ColumnNotFoundError(
            column=node.column_name,
            dataset=node.relation_name,
            suggestion=suggest_alternative(node.column_name, list(current_types)),
        )
    node.current_column_type = current_types[node.column_name]

    if not is_legal_widen(node.current_column_type, node.new_column_type):
        raise UnsupportedSyntaxError(
            f"**ALTER TABLE ... ALTER COLUMN ... TYPE** cannot change '{node.column_name}' "
            f"from {node.current_column_type} to {node.new_column_type} - only a lossless "
            "widening within the same type family is supported (e.g. INT32 to INT64)."
        )

    node.columns = []
    return node, context


def visit_analyze(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """
    Bind the ANALYZE TABLE / DROP STATISTICS node.

    Both statements share the Analyze node, dispatching on `action`, so they
    share this binder and its permission tier.

    ANALYZE is gated at WRITE, the same tier as OPTIMIZE: it recomputes metadata
    the optimizer plans from, losslessly, and declares no new structure - so the
    platform's maintenance identities (writer) can keep statistics fresh.
    DROP STATISTICS stays at ALTER (owner): it destroys that metadata outright.
    Until this existed neither statement was authorized at all - the Analyze
    node had no visitor, and a node type with no visitor is silently passed
    through by BinderVisitor.visit_node.
    """
    from opteryx.connectors import connector_factory
    from opteryx.managers.permissions import can_perform_action

    analyzing = node.action == "analyze_table"
    verb = "analyze" if analyzing else "drop statistics on"
    required = "WRITE" if analyzing else "ALTER"

    if not can_perform_action(context.execution_context, node.table_name, action=required):
        raise PermissionError(f"User does not have permission to {verb} table {node.table_name}")

    node.connector = connector_factory(node.table_name, telemetry=context.telemetry)

    node.columns = []
    return node, context


def visit_alter_materialized_view_owner(
    self, node: PlanStep, context: BindingContext
) -> Tuple[PlanStep, BindingContext]:
    """Bind ALTER MATERIALIZED VIEW ... OWNER TO ...

    Two identities decide a materialized view, and this statement moves one of
    them without touching the other, so it owes both an answer.

    Definition-time: whoever authors a view must be able to run the query it is
    defined by, or authoring becomes a way to read what you could not read
    directly. `visit_insert` enforces that against the caller on every
    registration.

    Execution-time: a TRIGGERED refresh runs as the `runs-as` pinned on the
    TRIGGER that fired it, judged on that principal's own grants and inheriting
    nothing from the view's author - a refresh that borrowed its author's
    authority would be a deputy acting beyond its own. The view itself carries
    no identity: it is stored SQL, like a task, and a `REFRESH MATERIALIZED
    VIEW` statement submitted by a person runs as that person and is assessed
    on their own merits. So nothing in this engine reads `runs-as`; it only
    writes it, and this is what writes it.

    Where it writes it: on EVERY refresh trigger of the view, at once. A view
    with N sources has N triggers, and this statement is the convenience that
    keeps them agreeing - the connector repoints all of them in one batch, so
    the view never refreshes as two identities depending on which source was
    written to last. `ALTER TRIGGER ... OWNER TO` moves one of them and stays
    available; this is N of those under one gate.

    So this statement asks three things. The incoming owner must be an identity
    this deployment is willing to pin work on at all - a platform identity is
    not an account and is billed to nobody, so a trigger pinned to one refreshes
    for free forever, which no reading check would ever catch. AND the caller
    must hold workspace owner,
    deliberately stricter than the view itself: a workspace owner can already
    grant themselves anything in the workspace and so escalates nothing by
    transferring, where a mere relation owner could borrow authority they do
    not have. AND the incoming owner must independently be able to read every
    source - without which a transfer is a way to aim somebody else's authority
    at data, or to leave a view whose triggered refresh can only ever fail.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import InvalidInternalStateError
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_action
    from opteryx.managers.permissions import can_perform_workspace_action
    from opteryx.managers.permissions import can_principal_own_materialized_view
    from opteryx.managers.permissions import can_principal_perform_action

    node.connector = connector_factory(node.relation_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.relation_name} does not support ALTER MATERIALIZED VIEW"
        )

    # AUTOMATE, on the workspace: the owner is the identity every refresh
    # trigger of the view runs as, so moving it re-pins what the view's
    # automation may do - the same act as ALTER TRIGGER ... OWNER TO on each of
    # them, and gated at the same tier.
    workspace = node.relation_name.split(".", 1)[0]
    if not can_perform_workspace_action(context.execution_context, workspace, action="AUTOMATE"):
        raise PermissionError(
            f"User does not have permission to change the owner of {node.relation_name} "
            f"(owner of workspace {workspace} required)"
        )

    # CURRENT_USER names the executing session, which the session-scoped gate
    # answers exactly - and the principal it resolves to is not known here, only
    # when the statement executes.
    owner = node.new_owner
    if node.owner_is_current_user:
        owner = context.execution_context.user or "CURRENT_USER"

    # Asked of the RESOLVED owner, so `CURRENT_USER` is judged as the principal
    # it names rather than exempted for having been spelled differently. A rule
    # that turns on how an identity was written is not a rule.
    #
    # This is not a reading question and the source loop below cannot stand in
    # for it: the identities refused here can typically read a great deal. What
    # they cannot do is pay. They are the platform's own automation - identities
    # rather than accounts, with no billing account behind them - so a trigger
    # pinned to one refreshes on a schedule forever and lands on nobody's bill.
    # Users and service accounts are both costed (a service account cannot exist
    # without a billing account seat), which is why they are not refused here.
    if not can_principal_own_materialized_view(owner):
        raise PermissionError(
            f"{owner} cannot be made the owner of {node.relation_name}. It is a platform "
            "identity rather than an account, so work it performs is billed to nobody - "
            "and a materialized view's refresh triggers run as their owner. Transfer the "
            "view to a user or to a service account, both of which carry a billing account."
        )

    sources = node.connector.materialized_view_sources(node.relation_name)
    if not sources:
        # `visit_insert` refuses to register a view with no catalog sources, so a
        # registered view that reports none is a record that cannot be true - not
        # a view that genuinely reads nothing. Deliberately NOT PermissionError:
        # nothing was denied here, the check could not be run at all, and a gate
        # that answers "allowed" because it found nothing to look at is exactly
        # the hole this whole check exists to close.
        raise InvalidInternalStateError(
            f"materialized view {node.relation_name} has no source tables recorded, so "
            f"there is nothing to establish that {owner} can read what it reads. Its "
            "registration record is incomplete; re-register it with CREATE OR REPLACE "
            "MATERIALIZED VIEW before transferring it."
        )

    for source in sources:
        if node.owner_is_current_user:
            permitted = can_perform_action(context.execution_context, source, action="READ")
        else:
            permitted = can_principal_perform_action(node.new_owner, source, action="READ")
        if not permitted:
            raise PermissionError(
                f"{owner} does not have permission to read {source}, a source of "
                f"{node.relation_name} (read required). A triggered refresh runs as its "
                "trigger's owner and inherits nothing from whoever transferred it, so an "
                "owner that cannot read a source is a view that can never refresh itself."
            )

    node.columns = []
    return node, context


def visit_alter_materialized_view_suspended(
    self, node: PlanStep, context: BindingContext
) -> Tuple[PlanStep, BindingContext]:
    """Bind ALTER MATERIALIZED VIEW ... SUSPEND | RESUME.

    AUTOMATE on the view. Suspending borrows nobody's authority, but whether a
    relation acts on its own is the owner's decision in both directions: RESUME
    turns automation back on, and the tier that may switch it on is the tier
    that may switch it off. A writer may replace the view's contents by hand;
    deciding whether it refreshes itself is not the same question.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_action

    node.connector = connector_factory(node.relation_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.relation_name} does not support ALTER MATERIALIZED VIEW"
        )

    if not can_perform_action(context.execution_context, node.relation_name, action="AUTOMATE"):
        raise PermissionError(
            f"User does not have permission to suspend or resume {node.relation_name} "
            "(owner required)"
        )

    node.columns = []
    return node, context


def visit_create_task(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """Bind CREATE TASK.

    A task is stored SQL and nothing more - it carries NO identity. A person
    running it with EXECUTE runs it as themselves; an unattended run carries the
    TRIGGER's pinned owner. Both are gated again at execution, against whoever
    the run actually is, and nothing here replaces that.

    What this adds is an AUTHORING bound: a task may only do what its author
    could do at the moment they wrote it. Execution-time checks alone are not
    enough, because the principal a task runs as need not be the one who last
    edited it. A trigger pins its owner on creation and keeps it across edits,
    so with only a WRITE-on-the-name gate, anyone holding write on that name
    could rewrite the statement and have it fire under the trigger owner's
    authority - the editor supplying the instructions and a higher-privileged
    principal supplying the permissions. That is a confused deputy, and it is
    created by the EDIT, which is why the check belongs here.

    So the author must independently be able to READ every source and WRITE the
    target, checked on every registration rather than only the first - a
    `CREATE OR REPLACE` that repoints a task is exactly the case that matters.

    Deliberately NOT a durable guarantee: the author's grants may be revoked
    later while the task remains, and the task will still run as whoever the
    trigger names. That is accepted - this bounds what can be AUTHORED, not what
    remains true forever. Execution-time checks are what cover the rest.

    Also gated: the write this statement performs, registering an object under
    this name. `ON <table>` additionally lands a trigger, checked below at the
    same tier CREATE TRIGGER is.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_action
    from opteryx.managers.permissions import can_principal_own_materialized_view

    node.connector = connector_factory(node.task_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.task_name} does not support CREATE TASK"
        )

    # AUTOMATE on the task's name, not WRITE: a task is a statement the platform
    # runs on its own, unattended, as a pinned identity, on the owner's compute.
    # That is a decision about what the workspace DOES by itself, which is the
    # owner's to make - a writer fills relations; a writer does not decide what
    # runs without them.
    if not can_perform_action(context.execution_context, node.task_name, action="AUTOMATE"):
        raise PermissionError(
            f"User does not have permission to create task {node.task_name} (owner required)"
        )

    # THE AUTHORING BOUND. `plan_create_task` reads these off the task's AST for
    # exactly this check. Sources need only READ and a target needs WRITE -
    # folding them together would demand read access on a table a write-only
    # grant covers, the same split `visit_insert` makes for a materialized view.
    #
    # `target_tables` is a LIST because TRUNCATE names several; every other write
    # form names one. It covers every statement that changes a relation's
    # contents - INSERT, CTAS, UPDATE, DELETE, MERGE, TRUNCATE - which it did not
    # always: while the derivation read only INSERT's target, the target of an
    # UPDATE or a MERGE fell through into `source_tables` and was checked at READ,
    # leaving this bound armed for one statement form out of six.
    #
    # Virtual and information_schema relations are skipped: they are not catalog
    # objects, carry no grants to check, and are governed by their own visibility
    # rules at execution. Skipped explicitly rather than silently - a task that
    # reads only these is bounded by nothing here, which is correct, because
    # there is no authority to borrow.
    for source in node.source_tables or []:
        if source.startswith("$") or "information_schema" in source.split("."):
            continue
        if not can_perform_action(context.execution_context, source, action="READ"):
            raise PermissionError(
                f"User does not have permission to read {source}, a source of task "
                f"{node.task_name} (read required). A task may only do what its "
                "author could do: an unattended run carries the trigger's owner, so "
                "authoring one that reads what you cannot would borrow their authority."
            )

    for target in node.target_tables or []:
        if not can_perform_action(context.execution_context, target, action="WRITE"):
            raise PermissionError(
                f"User does not have permission to write {target}, a target "
                f"of task {node.task_name} (write required). A task may only do what its "
                "author could do."
            )

    # `ON <table>` lands a trigger on that dataset, whose unattended runs will
    # carry THIS author's identity - so it takes both of CREATE TRIGGER's gates:
    # AUTOMATE on the table, and an author who can be billed. One statement must
    # not do by implication what the explicit statement would refuse.
    if node.on_table:
        if not can_perform_action(context.execution_context, node.on_table, action="AUTOMATE"):
            raise PermissionError(
                f"User does not have permission to create a trigger on table "
                f"{node.on_table}, which would fire {node.task_name}"
            )
        author = context.execution_context.user
        if not can_principal_own_materialized_view(author):
            raise PermissionError(
                f"{author} cannot own the trigger this statement creates. It is a "
                "platform identity rather than an account, so work it performs is "
                "billed to nobody - and a trigger runs its task as its owner."
            )

    node.columns = []
    return node, context


def visit_alter_task(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """Bind ALTER TASK <name> AS <statement>.

    Same authoring bound as CREATE TASK (see visit_create_task) - an author
    may only do what they could do at the moment they redefine the task -
    but with no `ON <table>` arm: this form cannot touch a trigger, so there
    is nothing here for CREATE TASK's trigger-adjacent AUTOMATE-on-the-table
    check to gate.

    Unlike CREATE OR REPLACE TASK, this must NOT silently create: a name
    that is not yet a task is refused here, by name, rather than quietly
    becoming one - `ALTER` redefines something that exists.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import DatasetNotFoundError
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_action

    node.connector = connector_factory(node.task_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(f"connector for {node.task_name} does not support ALTER TASK")

    if not node.connector.is_task(node.task_name):
        raise DatasetNotFoundError(connector=node.connector, dataset=node.task_name)

    if not can_perform_action(context.execution_context, node.task_name, action="AUTOMATE"):
        raise PermissionError(
            f"User does not have permission to alter task {node.task_name} (owner required)"
        )

    for source in node.source_tables or []:
        if source.startswith("$") or "information_schema" in source.split("."):
            continue
        if not can_perform_action(context.execution_context, source, action="READ"):
            raise PermissionError(
                f"User does not have permission to read {source}, a source of task "
                f"{node.task_name} (read required). A task may only do what its "
                "author could do: an unattended run carries the trigger's owner, so "
                "authoring one that reads what you cannot would borrow their authority."
            )

    for target in node.target_tables or []:
        if not can_perform_action(context.execution_context, target, action="WRITE"):
            raise PermissionError(
                f"User does not have permission to write {target}, a target "
                f"of task {node.task_name} (write required). A task may only do what its "
                "author could do."
            )

    node.columns = []
    return node, context


def _trigger_work_relations(visitor, connector, trigger: dict, context) -> Tuple[list, list]:
    """`(sources, targets)` for the work a trigger fires.

    A trigger points at one of two things and the catalog records which: a TASK
    (`target-task`), whose stored statement is re-read and its relations taken
    off the AST exactly as `plan_create_task` takes them; or a materialized VIEW
    (`target-view`), whose sources the catalog already records and whose target
    is the view itself.

    The task's statement is parsed here rather than planned, for the reason
    `plan_create_task` gives: it may carry `:name` placeholders that only bind at
    EXECUTE, and planning would refuse them.
    """
    from opteryx.exceptions import InvalidInternalStateError
    from opteryx.third_party import sqloxide
    from opteryx.utils.query_parser import _extract_tables_from_ast
    from opteryx.utils.query_parser import extract_write_targets

    target_task = trigger.get("target-task")
    if target_task:
        task_sql = connector.task_definition(target_task)
        parsed = sqloxide.parse_sql(task_sql, _dialect="opteryx")
        inner = parsed[0]
        # The SAME derivation `plan_create_task` records as the task's `writes`,
        # called rather than restated - two spellings of "what does this write"
        # would drift, and the one that drifts low is a gate that stops checking.
        # Read from the statement and not from the recorded `writes`, because a
        # task registered before that field existed has none.
        targets = extract_write_targets(inner)
        sources = [
            relation
            for relation in _extract_tables_from_ast(inner)
            if relation not in targets
            and not relation.startswith("$")
            and "information_schema" not in relation.split(".")
        ]
        return sources, targets

    target_view = trigger.get("target-view")
    if target_view:
        return list(connector.materialized_view_sources(target_view) or []), [target_view]

    # A trigger record naming neither is one whose work cannot be established, so
    # there is nothing to check an incoming owner against. Deliberately NOT
    # treated as "allowed": a gate that passes because it found nothing to look
    # at is the hole the check exists to close.
    raise InvalidInternalStateError(
        "trigger record names neither a target task nor a target view, so there is "
        "nothing to establish what its owner would be running."
    )


def visit_alter_trigger_owner(
    self, node: PlanStep, context: BindingContext
) -> Tuple[PlanStep, BindingContext]:
    """Bind ALTER TRIGGER ... OWNER TO.

    The owner is the identity an UNATTENDED run carries. A person running
    `EXECUTE` runs the task as themselves and answers for it; a trigger fires
    with nobody present, so it must name whose authority it uses - and one task
    fired by two triggers can legitimately run as two different principals.

    Three gates, matching the materialized view's:

    - WRITE on the TABLE the trigger hangs off, matching creation: landing or
      changing a trigger is an update to that table.
    - The incoming owner must be able to PAY. Platform identities are refused,
      which is a billing question rather than a permissions one - they can read
      a great deal but carry no billing account, so work pinned to one runs on a
      schedule forever and lands on nobody's bill.
    - The incoming owner must independently be able to do what the task DOES -
      READ its sources and WRITE its target. Without this, a caller holding only
      write on the table can aim a task at a higher-privileged principal and have
      it run with that principal's authority, which is the escalation `CREATE
      TASK`'s authoring bound and `CREATE TRIGGER`'s pin-to-author close on the
      other two paths. It also refuses a transfer that would leave a trigger only
      able to fail, the same reason the view's owner-change checks its sources.

    Asked of the RESOLVED owner, so CURRENT_USER is judged as the principal it
    names rather than exempted for having been spelled differently.

    `table_name` is the trigger's HOLDER: the dataset for a commit trigger, the
    task itself for a schedule or signal trigger. A task shares its namespace
    with tables, so the same AUTOMATE grant governs either, and the trigger is
    read back off whichever the connector says the name is.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_action
    from opteryx.managers.permissions import can_principal_own_materialized_view
    from opteryx.managers.permissions import can_principal_perform_action

    node.connector = connector_factory(node.table_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.table_name} does not support ALTER TRIGGER"
        )

    if not can_perform_action(context.execution_context, node.table_name, action="AUTOMATE"):
        raise PermissionError(
            f"User does not have permission to alter a trigger on table {node.table_name} "
            "(owner required)"
        )

    owner = context.execution_context.user if node.owner_is_current_user else node.new_owner
    if not can_principal_own_materialized_view(owner):
        raise PermissionError(
            f"{owner} cannot be made the owner of trigger {node.trigger_name}. It is a "
            "platform identity rather than an account, so work it performs is billed to "
            "nobody - and a trigger runs its task as its owner. Transfer it to a user or "
            "to a service account, both of which carry a billing account."
        )

    # What the trigger actually fires, and what that work touches. Read off the
    # trigger's own record rather than taken from the statement: the caller names
    # a trigger, not a task, and the binding between them is the catalog's.
    trigger = next(
        (t for t in node.connector.list_triggers(node.table_name) if t.get("name") == node.trigger_name),
        None,
    )
    if trigger is None:
        raise ColumnNotFoundError(
            f"trigger {node.trigger_name} was not found on {node.table_name}, so there is "
            f"nothing to establish that {owner} can perform the work it fires."
        )

    sources, targets = _trigger_work_relations(self, node.connector, trigger, context)

    # Asked of the incoming owner's OWN grants, inheriting nothing from the caller
    # - a deputy that borrowed the transferrer's authority would be the very thing
    # this gate exists to stop.
    for source in sources:
        if node.owner_is_current_user:
            permitted = can_perform_action(context.execution_context, source, action="READ")
        else:
            permitted = can_principal_perform_action(owner, source, action="READ")
        if not permitted:
            raise PermissionError(
                f"{owner} does not have permission to read {source}, which trigger "
                f"{node.trigger_name} reads when it fires (read required). An unattended "
                "run carries the trigger's owner and inherits nothing from whoever "
                "transferred it."
            )

    for target in targets:
        if node.owner_is_current_user:
            permitted = can_perform_action(context.execution_context, target, action="WRITE")
        else:
            permitted = can_principal_perform_action(owner, target, action="WRITE")
        if not permitted:
            raise PermissionError(
                f"{owner} does not have permission to write {target}, which trigger "
                f"{node.trigger_name} writes when it fires (write required)."
            )

    node.resolved_owner = owner

    node.columns = []
    return node, context


def visit_drop_task(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """Bind DROP TASK.

    Gated at AUTOMATE on the task itself, symmetric with creation. Not the DROP
    tier a table's would be - a task owns no storage and can be registered again
    - but not WRITE either: what runs on its own in a workspace is the owner's
    to decide, on the way out as on the way in.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_action

    node.connector = connector_factory(node.task_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.task_name} does not support DROP TASK"
        )

    if not can_perform_action(context.execution_context, node.task_name, action="AUTOMATE"):
        raise PermissionError(
            f"User does not have permission to drop task {node.task_name} (owner required)"
        )

    node.columns = []
    return node, context


def _bind_subscription(node: PlanStep, context: BindingContext, statement: str) -> PlanStep:
    """Shared binding for LISTEN TO and UNLISTEN.

    **LISTEN is a READ activity** (architect ruling 2026-09-02). The gate is
    whether the caller can see the relation the subscribed object AFFECTS - not
    AUTOMATE over it. A subscription reports that a dataset was refreshed or
    failed to be; that is a fact about the dataset, so the people entitled to it
    are the people who can read the dataset. Gating on AUTOMATE instead would
    mean the only people who can be told a table is stale are the people who own
    the automation, and so already knew where to look.

    **The object is whatever a TRIGGER TARGETS** - a task it runs with EXECUTE,
    or a materialized view it refreshes. The two fire paths share the suspension
    check, the egress enforcement, the required `runs-as` and the dispatch
    contract, differing only in the statement they build, so they share one
    subscription concept. Which kind a name is never has to be written down: a
    table, a view and a task share one namespace, so the name identifies exactly
    one of them.

    What each affects differs, and the view is the easier half:

    - a TASK affects its recorded `writes`, derived from its own AST at
      registration and never declared, so it cannot disagree with what the task
      does. Every relation named there is required, not any: a notification
      about a task writing A and B is a fact about both. An empty `writes` is
      refused - there is nothing to gate on, so no grant admits a subscriber.
    - a MATERIALIZED VIEW *is* what it writes, so the gate is READ on the view
      and there is nothing to look up.

    Checked HERE and once. The ruling is "at point of creation", so the grant is
    not re-evaluated at delivery - a user whose READ is later revoked keeps
    receiving notifications until they UNLISTEN or the object is dropped.
    Bounded by the payload being status only, and recorded in
    docs/LISTEN_SQL_DESIGN.md §6; REVOKE does not sweep subscriptions.

    The refusal deliberately does NOT distinguish "no such object" from "you
    cannot see what it writes". Distinguishing them makes LISTEN a probe: a
    caller with no grants could enumerate which names exist by reading which
    refusal came back.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_action

    node.connector = connector_factory(node.task_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.task_name} does not support {statement}"
        )

    # One refusal for every way this can fail to be something the caller may
    # subscribe to. Built once and raised from several places, so the branches
    # cannot drift apart into a distinguishable pair.
    def _refuse():
        return PermissionError(
            f"Nothing named {node.task_name} that you can subscribe to. "
            f"**{statement}** takes a task or a materialized view, and needs read "
            "access to what it writes - a subscription reports that a dataset was "
            "refreshed or failed to be, which is a fact about that dataset."
        )

    if node.connector.is_task(node.task_name):
        node.object_kind = "task"
        written = node.connector.task_writes(node.task_name)
        if not written:
            # Nothing to gate on, so no grant admits a subscriber. The specific
            # reason is given only to someone who already knows the task exists
            # - an owner - because saying "this task records no writes" to
            # anyone else confirms the name, which is the leak `_refuse` closes.
            if can_perform_action(context.execution_context, node.task_name, action="AUTOMATE"):
                raise PermissionError(
                    f"Task {node.task_name} records no relations that it writes, so "
                    f"there is no read grant that admits a subscriber and **{statement}** "
                    "cannot be authorized. A task registered before writes were "
                    "recorded answers this way; **CREATE OR REPLACE TASK** re-derives "
                    "it from the statement."
                )
            raise _refuse()
    elif node.connector.is_materialized_view(node.task_name):
        # A view IS what it writes. No `writes` record to read, and the
        # empty-writes case above cannot arise.
        node.object_kind = "materialized_view"
        written = [node.task_name]
    else:
        # A table, a plain view, or nothing at all. Nothing fires any of them, so
        # a subscription could never be delivered.
        raise _refuse()

    for relation in written:
        if not can_perform_action(context.execution_context, relation, action="READ"):
            raise _refuse()

    # The subscriber is the session user and can be nobody else - there is no
    # syntax that names a principal. Stashed for the operator, which runs where
    # there is no BindingContext to read it from.
    node.execution_context = context.execution_context
    node.columns = []
    return node


def visit_listen(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """Bind LISTEN TO <object> [FOR ...]. READ-gated on what the object writes."""
    return _bind_subscription(node, context, "LISTEN TO"), context


def visit_unlisten(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """Bind UNLISTEN <task>.

    Identically gated to LISTEN. Not weakened to "anyone may stop listening":
    an ungated UNLISTEN answers whether a task exists, by refusing differently
    for a name that does and one that does not - the same probe the shared
    refusal closes. Someone who can no longer read what the task writes and
    wants to stop being notified is the one case this costs, and DROP TASK and
    the notification itself both still reach them.
    """
    return _bind_subscription(node, context, "UNLISTEN"), context


def visit_create_trigger(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """Bind CREATE TRIGGER.

    Two gates. AUTOMATE on the HOLDER the trigger hangs off - the table whose
    commits fire it, or the task itself for a schedule or signal trigger -
    symmetric with `visit_drop_trigger`. Not WRITE: an INSERT is over when it
    finishes, while a trigger is a standing commitment that fires on every
    commit (or tick, or signal), unattended, as a pinned identity, on the
    owner's compute, and can write elsewhere and fire further triggers. That
    decides what the holder DOES to the world, not what is in it, which puts it
    with GRANT rather than with INSERT. And the author must be a principal who
    can be BILLED, because the trigger's unattended runs execute as its owner
    and the owner pins to the author here. This is where authority is actually
    conferred - a task is just stored SQL, and a person running EXECUTE answers
    for themselves - so this is where the gate lives.

    What the task may do is NOT re-checked: its statement is gated by the binder
    at execution, against the owner, every time it fires. A creation-time copy
    of that check would go stale the moment the owner's grants changed.

    A schedule or signal trigger takes two more, in `_bind_task_held_trigger`:
    its `OVER` table, if any, must exist in the task's own workspace; and
    without one the task must be windowless, because a clock has no commit to
    bind `:parent_version` and `:current_version` from.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_action
    from opteryx.managers.permissions import can_principal_own_materialized_view

    event_kind = node.event_kind or "commit"
    holder_noun = "table" if event_kind == "commit" else "task"

    node.connector = connector_factory(node.table_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.table_name} does not support CREATE TRIGGER"
        )

    if not can_perform_action(context.execution_context, node.table_name, action="AUTOMATE"):
        raise PermissionError(
            f"User does not have permission to create a trigger on {holder_noun} "
            f"{node.table_name} (owner required)"
        )

    author = context.execution_context.user
    if not can_principal_own_materialized_view(author):
        raise PermissionError(
            f"{author} cannot own trigger {node.trigger_name}. It is a platform "
            "identity rather than an account, so work it performs is billed to "
            "nobody - and a trigger runs its task as its owner."
        )

    if event_kind != "commit":
        _bind_task_held_trigger(node, event_kind)

    node.columns = []
    return node, context


def _bind_task_held_trigger(node: PlanStep, event_kind: str) -> None:
    """The checks a schedule or signal trigger takes beyond a commit trigger's.

    The holder is the task (`node.table_name` and `node.task_name` are the same
    name), so it must BE a task. The window is the decision: a commit-fired run
    binds `:parent_version` and `:current_version` from the commit, and a clock
    or a signal has no commit.

    - With `OVER <table>`, the run is windowed over that dataset's head at fire
      time. The dataset must exist, and in the task's own workspace: the window
      is read from the catalog the trigger lives in, and a task may not read
      across workspaces unattended any more than an MV may.
    - Without it, the task's statement may not consume a window at all. Checked
      here, at arming, against the recorded statement - so nothing is stored
      that could only ever fail - and again at fire time by the dispatcher,
      because the statement can be replaced after the trigger is armed.
    """
    from opteryx.exceptions import DatasetNotFoundError
    from opteryx.exceptions import UnsupportedSyntaxError
    from opteryx.planner.logical_planner.logical_planner import WINDOW_PARAMETERS
    from opteryx.planner.logical_planner.logical_planner import _placeholder_sites
    from opteryx.third_party import sqloxide

    spelled = "ON SCHEDULE" if event_kind == "schedule" else "ON SIGNAL"
    task = node.table_name

    if not node.connector.is_task(task):
        raise UnsupportedSyntaxError(
            f"{task} is not a task. A trigger **{spelled}** fires a task and lives "
            "under it, so **EXECUTE** must name one."
        )

    window_source = node.window_source
    if window_source:
        task_workspace = task.partition(".")[0]
        source_workspace = window_source.partition(".")[0]
        if source_workspace != task_workspace:
            raise UnsupportedSyntaxError(
                f"**OVER** {window_source} is in workspace {source_workspace}, and "
                f"task {task} is in {task_workspace}. The window a trigger binds is "
                "read from a dataset in the task's own workspace; a run may not be "
                "windowed over another workspace's data."
            )
        if not node.connector.relation_exists(window_source):
            raise DatasetNotFoundError(connector=node.connector, dataset=window_source)
        return

    # THE WINDOWLESS CHECK. The same reading `plan_execute` makes of a hand-run
    # with no USING: the statement's own placeholders say whether it wants a
    # window, and which names. Parsed rather than planned, because a statement
    # with placeholders only binds at EXECUTE and planning would refuse it.
    try:
        task_sql = node.connector.task_definition(task)
    except ValueError as exc:
        raise UnsupportedSyntaxError(str(exc)) from exc
    parsed = sqloxide.parse_sql(task_sql, _dialect="opteryx")
    used = _placeholder_sites(parsed[0]) if parsed else {}
    wanted = [name for name in WINDOW_PARAMETERS if name in used]
    if wanted:
        raise UnsupportedSyntaxError(
            f"task {task} consumes a window ("
            + ", ".join(f"`:{name}`" for name in wanted)
            + f"), and a trigger **{spelled}** with no **OVER** has no commit to "
            "bind one from. Either name the dataset the run is windowed over - "
            f"**OVER** <table> - or remove "
            + " and ".join(f"`:{name}`" for name in wanted)
            + " from the task's statement."
        )


def visit_alter_trigger_suspended(
    self, node: PlanStep, context: BindingContext
) -> Tuple[PlanStep, BindingContext]:
    """Bind ALTER TRIGGER ... SUSPEND|RESUME. Same tier as creating one: AUTOMATE
    on the holder - the table for a commit trigger, the task for a schedule or
    signal trigger, which share a namespace and so a grant."""
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_action

    node.connector = connector_factory(node.table_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.table_name} does not support ALTER TRIGGER"
        )

    if not can_perform_action(context.execution_context, node.table_name, action="AUTOMATE"):
        raise PermissionError(
            f"User does not have permission to alter a trigger on table {node.table_name} "
            "(owner required)"
        )

    node.columns = []
    return node, context


def visit_alter_trigger_minimum_interval(
    self, node: PlanStep, context: BindingContext
) -> Tuple[PlanStep, BindingContext]:
    """Bind ALTER TRIGGER ... SET MINIMUM INTERVAL TO. Same tier as suspending
    one: AUTOMATE on the table, because how often unattended work may run is a
    decision about what the table does to the world, not about what is in it."""
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_action

    node.connector = connector_factory(node.table_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.table_name} does not support ALTER TRIGGER"
        )

    if not can_perform_action(context.execution_context, node.table_name, action="AUTOMATE"):
        raise PermissionError(
            f"User does not have permission to alter a trigger on table {node.table_name} "
            "(owner required)"
        )

    node.columns = []
    return node, context


def visit_drop_trigger(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """
    Bind the DROP TRIGGER node to determine which connector should handle
    removing the trigger. `table_name` is the holder: a table for a commit
    trigger, the task itself for a schedule or signal trigger.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_action

    node.connector = connector_factory(node.table_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.table_name} does not support DROP TRIGGER"
        )

    # AUTOMATE on the holder the trigger hangs off - symmetric with creation, and
    # checked on the source table (or the task) rather than the trigger's target
    # because that is where the trigger lives and whose event it answers to. A
    # task shares the namespace with tables, so the same grant governs either.
    if not can_perform_action(context.execution_context, node.table_name, action="AUTOMATE"):
        raise PermissionError(
            f"User does not have permission to drop a trigger on table {node.table_name} "
            "(owner required)"
        )

    node.columns = []
    return node, context


def _bind_snapshot_ddl(self, node: PlanStep, context: BindingContext, statement: str):
    """Shared binding for CREATE TAG, DROP TAG and ROLLBACK TO VERSION.

    All three are ALTER TABLE statements about one relation, and all three are
    gated at the same tier as every other ALTER. A tag pins its snapshot's
    storage indefinitely and the pinned bytes are charged, so creating one
    commits the relation's owner to an open-ended cost, and dropping one is how
    data stops being kept. A rollback replaces what every reader of the relation
    sees. None of these is a writer's call.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.exceptions import UnsupportedSyntaxError
    from opteryx.managers.permissions import can_perform_action

    node.connector = connector_factory(node.relation_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.relation_name} does not support {statement}"
        )
    if not node.connector.supports_version_travel:
        # These statements all name snapshots. A store with no snapshots has
        # nothing to tag and nothing to roll back to, and saying so here beats a
        # connector failing later on a method it has no business having.
        raise UnsupportedSyntaxError(
            f"{statement} is not supported for {node.relation_name} - it requires a "
            "connector with snapshot-based time travel."
        )

    if not can_perform_action(context.execution_context, node.relation_name, action="ALTER"):
        raise PermissionError(
            f"User does not have permission to alter table {node.relation_name}"
        )

    node.columns = []
    return node, context



def visit_create_tag(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """Bind ALTER TABLE ... CREATE TAG."""
    return _bind_snapshot_ddl(self, node, context, "**ALTER TABLE ... CREATE TAG**")


def visit_drop_tag(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """Bind ALTER TABLE ... DROP TAG."""
    return _bind_snapshot_ddl(self, node, context, "**ALTER TABLE ... DROP TAG**")


# The longest snapshot retention SQL may set, in days: ten years. Retention is a
# promise to keep every snapshot's files, so an unbounded value is storage that is
# never reclaimed; anything longer is a decision for the catalog's own API, not a
# template line.
SNAPSHOT_RETENTION_DAYS_MAX = 3650


def _snapshot_retention_days(value: str) -> str:
    """`snapshot_retention_days` is a whole number of days, 1 to
    SNAPSHOT_RETENTION_DAYS_MAX. Returned in canonical form (`'060'` is `'60'`)."""
    from opteryx.exceptions import UnsupportedSyntaxError

    text = value.strip()
    if not text.isdigit() or not 1 <= int(text) <= SNAPSHOT_RETENTION_DAYS_MAX:
        raise UnsupportedSyntaxError(
            f"'snapshot_retention_days' is a whole number of days from 1 to "
            f"{SNAPSHOT_RETENTION_DAYS_MAX}, not '{value}'. To keep only the current "
            "snapshot, write `ALTER TABLE <table> UNSET TBLPROPERTIES ('snapshot_retention_days')`."
        )
    return str(int(text))


def visit_set_property(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """Bind ALTER TABLE ... SET TBLPROPERTIES ('<property>' = '<value>').

    Same tier as CLUSTER BY: a property changes how the relation is served, not its rows.
    `search_column` names the column text search (OData `$search`) matches against, so it
    must exist and hold text; it is stored with the column's canonical spelling.
    `snapshot_retention_days` is how many days of snapshots the catalog keeps for time
    travel; the owner tier holds it because shortening it gives history away for good.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_action

    statement = "**ALTER TABLE ... SET TBLPROPERTIES**"
    node.connector = connector_factory(node.relation_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(f"connector for {node.relation_name} does not support {statement}")
    if not can_perform_action(context.execution_context, node.relation_name, action="ALTER"):
        raise PermissionError(f"User does not have permission to alter table {node.relation_name}")
    # Allowed on a materialized view: see `_reject_materialized_view_target`.

    if node.property_name == "snapshot_retention_days":
        node.property_value = _snapshot_retention_days(node.property_value)
    else:
        schema = node.connector.relation_schema(node.relation_name)
        node.property_value = _text_column(node, schema, node.property_value, "search").name

    node.columns = []
    return node, context


def _text_column(node: PlanStep, schema, name: str, purpose: str):
    """The column `name` names in `schema`, which must hold text."""
    from opteryx.exceptions import UnsupportedSyntaxError
    from opteryx.types.logical_type import LogicalCategory

    column = next((c for c in schema.columns if c.name.lower() == name.lower()), None)
    if column is None:
        raise UnsupportedSyntaxError(f"{node.relation_name} has no column `{name}` to {purpose}.")
    if column.column_type.category not in (LogicalCategory.VARCHAR, LogicalCategory.NVARCHAR):
        raise UnsupportedSyntaxError(
            f"Only text can be used to {purpose}: `{column.name}` is {column.column_type}, not VARCHAR."
        )
    return column


def visit_unset_property(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """Bind ALTER TABLE ... UNSET TBLPROPERTIES [IF EXISTS] ('<property>'): the same tier
    and the same properties as SET."""
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_action

    statement = "**ALTER TABLE ... UNSET TBLPROPERTIES**"
    node.connector = connector_factory(node.relation_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(f"connector for {node.relation_name} does not support {statement}")
    if not can_perform_action(context.execution_context, node.relation_name, action="ALTER"):
        raise PermissionError(f"User does not have permission to alter table {node.relation_name}")

    node.columns = []
    return node, context


def _bind_index_ddl(node: PlanStep, context: BindingContext, statement: str):
    """Shared tier for CREATE / DROP INDEX: the table's own ALTER permission, as
    for every other schema change. Returns the table's schema."""
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import DatasetNotFoundError
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_action

    node.connector = connector_factory(node.relation_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(f"connector for {node.relation_name} does not support {statement}")
    if not can_perform_action(context.execution_context, node.relation_name, action="ALTER"):
        raise PermissionError(f"User does not have permission to alter table {node.relation_name}")
    # Allowed on a materialized view, as SET TBLPROPERTIES ('embedding_column') was.
    if not node.connector.relation_exists(node.relation_name):
        raise DatasetNotFoundError(connector=node.connector.__class__.__name__, dataset=node.relation_name)
    node.columns = []
    return node.connector.relation_schema(node.relation_name)


def visit_create_index(
    self, node: PlanStep, context: BindingContext
) -> Tuple[PlanStep, BindingContext]:
    """Bind CREATE EMBEDDING|TEXT INDEX <name> ON <table> (<text column>)
    (docs/RAG_EMBEDDING_COLUMN_DESIGN.md §5.1). The index IS a column named <name>."""
    schema = _bind_index_ddl(node, context, f"**CREATE {node.index_type.upper()} INDEX**")
    verb = "embed" if node.index_type == "embedding" else "index"
    node.column_name = _text_column(node, schema, node.column_name, verb).name
    _check_index_declaration(node, schema)
    return node, context


def visit_drop_index(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """Bind DROP [EMBEDDING|TEXT] INDEX <name> ON <table>: <name> must be a search index of
    the table, of the type named if one is; the operator drops all of it in one step."""
    from opteryx.exceptions import UnsupportedSyntaxError
    from opteryx.types.schema import search_index_type

    schema = _bind_index_ddl(node, context, "**DROP INDEX**")
    index = next(
        (c for c in schema.columns if search_index_type(c) and c.name.lower() == node.index_name.lower()),
        None,
    )
    if index is None or node.index_type not in (None, search_index_type(index)):
        wanted = "index" if node.index_type is None else f"{node.index_type} index"
        raise UnsupportedSyntaxError(f"{node.relation_name} has no {wanted} `{node.index_name}`.")
    node.index_name = index.name
    node.index_type = search_index_type(index)
    return node, context


def _check_index_declaration(node: PlanStep, schema) -> None:
    """CREATE EMBEDDING|TEXT INDEX: a text column has one search index, of either type, and a
    table has one embedding index. An embedding index pins the embedder installed NOW, so it
    must be a real one (docs/RAG_EMBEDDING_COLUMN_DESIGN.md §5.1)."""
    from opteryx.exceptions import MissingDependencyError
    from opteryx.exceptions import UnsupportedSyntaxError
    from opteryx.types.schema import is_vector_index
    from opteryx.types.schema import search_index_type
    from opteryx.types.vectors.embedding_capability import CORE_EMBEDDING_IDENTITY
    from opteryx.types.vectors.embedding_capability import active_embedding_capability

    embedding = node.index_type == "embedding"
    declared = [c for c in schema.columns if is_vector_index(c)]
    if embedding and declared:
        raise UnsupportedSyntaxError(
            f"{node.relation_name} already has an embedding index, `{declared[0].name}` "
            f"(of `{declared[0].purpose['describes']}`); a table has one."
        )
    for column in schema.columns:
        index_type = search_index_type(column)
        if index_type and column.purpose["describes"] == node.column_name:
            raise UnsupportedSyntaxError(
                f"`{node.column_name}` of {node.relation_name} already has the {index_type} index "
                f"`{column.name}`; a column has one search index. Drop it first with "
                f"`DROP {index_type.upper()} INDEX {column.name} ON {node.relation_name}`."
            )
    if any(c.name.lower() == node.index_name.lower() for c in schema.columns):
        raise UnsupportedSyntaxError(
            f"{node.relation_name} already has a column `{node.index_name}`; an index "
            "is a column, so its name must be free."
        )
    if embedding and active_embedding_capability().identity == CORE_EMBEDDING_IDENTITY:
        raise MissingDependencyError(
            "Qwen3-Embedding-0.6B",
            hint="creating an embedding index pins the embedder loaded in this "
            "process, and only the static-hash core is loaded - call "
            "opteryx.types.vectors.embedding_capability.load_qwen3_capability() at "
            "startup (see OPTERYX_QWEN3_MODEL_DIR).",
        )


def _guard_indexed_column(node: PlanStep, verb: str) -> None:
    """Refuse DROP / RENAME / ALTER TYPE of the text a search index describes (RESTRICT),
    and of the index's own column: only DROP INDEX removes all of an index together."""
    from opteryx.exceptions import UnsupportedSyntaxError
    from opteryx.types.schema import search_index_type

    if not node.connector.relation_exists(node.relation_name):
        return  # IF EXISTS / not-found is the operator's to answer
    for column in node.connector.relation_schema(node.relation_name).columns:
        index_type = search_index_type(column)
        if index_type is None:
            continue
        drop_index = f"`DROP {index_type.upper()} INDEX {column.name} ON {node.relation_name}`"
        if column.name.lower() == node.column_name.lower():
            raise UnsupportedSyntaxError(
                f"cannot {verb} `{node.column_name}` of {node.relation_name}: it is the column of "
                f"the {index_type} index. Remove it with {drop_index}."
            )
        if column.purpose["describes"].lower() == node.column_name.lower():
            raise UnsupportedSyntaxError(
                f"cannot {verb} `{node.column_name}` of {node.relation_name}: the {index_type} "
                f"index `{column.name}` describes it. Drop it first with {drop_index}."
            )


def visit_rollback_relation(
    self, node: PlanStep, context: BindingContext
) -> Tuple[PlanStep, BindingContext]:
    """Bind ALTER TABLE ... ROLLBACK TO VERSION."""
    return _bind_snapshot_ddl(self, node, context, "**ALTER TABLE ... ROLLBACK TO VERSION**")


def visit_alter_workspace(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """
    Bind the ALTER WORKSPACE ... SET node to determine which connector should
    handle persisting the workspace property.
    """
    from opteryx.connectors import workspace_settings_connector
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_workspace_action

    # The SETTINGS connector, not the data one: these properties live in the
    # opteryx catalog entry whatever the workspace's data is bound to.
    node.connector = workspace_settings_connector(
        node.workspace_name, telemetry=context.telemetry
    )
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.workspace_name} does not support ALTER WORKSPACE"
        )

    # Owner of the whole workspace - a grant covering only part of it is not
    # enough, since these properties govern the workspace entire (see
    # can_perform_workspace_action for why this is not can_perform_action).
    if not can_perform_workspace_action(
        context.execution_context, node.workspace_name, action="ALTER"
    ):
        raise PermissionError(
            f"User does not have permission to alter workspace {node.workspace_name}"
        )

    # These mean something only for a workspace connected to an Iceberg catalog.
    if node.property_name in ("writes", "expire_snapshots"):
        node.connector.check_iceberg_setting(node.workspace_name, node.property_name)

    # Stashed for the operator, as visit_grant_access does: `maintenance` is
    # applied through the permissions capability rather than written to the
    # workspace record, and the capability needs the acting identity at
    # execution time, where there is no BindingContext to read it from.
    node.execution_context = context.execution_context

    node.columns = []
    return node, context


def visit_alter_workspace_secure(
    self, node: PlanStep, context: BindingContext
) -> Tuple[PlanStep, BindingContext]:
    """
    Bind ALTER WORKSPACE <source> SET SECURE ... | DROP SECURE ...

    The same gate as the property form, and deliberately so: SECURE relaxes the
    SOURCE workspace's egress protection for one object, so it is the source's
    owner who decides - exactly the principal `SET egress_protection TO OFF`
    demands. A gate on anything less (writer on the object, owner of the
    destination) would let the party the protection protects against grant
    themselves the exemption, and the rule would become advisory.
    """
    from opteryx.connectors import workspace_settings_connector
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_workspace_action

    # The SETTINGS connector: the sanction lives beside egress_protection in the
    # opteryx catalog entry, whatever the workspace's data is bound to.
    node.connector = workspace_settings_connector(
        node.workspace_name, telemetry=context.telemetry
    )
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.workspace_name} does not support ALTER WORKSPACE"
        )

    if not can_perform_workspace_action(
        context.execution_context, node.workspace_name, action="ALTER"
    ):
        raise PermissionError(
            f"User does not have permission to alter workspace {node.workspace_name}"
        )

    node.columns = []
    return node, context


def visit_drop_workspace(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """
    Bind the DROP WORKSPACE node to determine which connector should handle
    the drop, same shape as visit_alter_workspace.
    """
    from opteryx.connectors import workspace_settings_connector
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_workspace_action

    # Settings connector, same reasoning as ALTER WORKSPACE. Dropping an
    # externally-bound workspace unlinks it - the catalog decides that, from
    # the binding it can see on the workspace's own `$properties`.
    node.connector = workspace_settings_connector(
        node.workspace_name, telemetry=context.telemetry
    )
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.workspace_name} does not support DROP WORKSPACE"
        )

    # Owner of the whole workspace, same tier as ALTER WORKSPACE - opteryx_access's
    # ACTION_ROLES already requires "owner" for DROP, same as it does for a
    # relation-level DROP TABLE/VIEW; this just applies it at workspace scope.
    if not can_perform_workspace_action(
        context.execution_context, node.workspace_name, action="DROP"
    ):
        raise PermissionError(
            f"User does not have permission to drop workspace {node.workspace_name}"
        )

    node.columns = []
    return node, context


def visit_drop_secret(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """
    Bind DROP SECRET [IF EXISTS] <name> IN <workspace> (jobs.opteryx
    docs/design/secrets.md §2.4, §9).

    Secrets live in the opteryx catalog whatever the workspace's data is bound
    to, so this routes through the SETTINGS connector, as ALTER/DROP WORKSPACE
    do. The gate is the workspace-level right to manage secrets, which for v1
    is `ALTER` on the whole workspace - the right `ALTER WORKSPACE` holds, owner
    of `ws.*`. Not a new action: opteryx-access's vocabulary is closed, and an
    action every capability does not yet ship refuses everyone. Not AUTOMATE
    either: `automation_admin` confers AUTOMATE, and a bot entitled to run a
    workspace's pipelines is not thereby entitled to its credentials.
    """
    from opteryx.connectors import workspace_settings_connector
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_workspace_action

    node.connector = workspace_settings_connector(
        node.workspace_name, telemetry=context.telemetry
    )
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.workspace_name} does not support DROP SECRET"
        )

    if not can_perform_workspace_action(
        context.execution_context, node.workspace_name, action="ALTER"
    ):
        raise PermissionError(
            f"User does not have permission to manage secrets in workspace {node.workspace_name}"
        )

    node.columns = []
    return node, context


def visit_truncate_relation(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """
    Bind the TRUNCATE TABLE node to determine which connector should handle
    truncating the table.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_action

    node.connector = connector_factory(node.relation_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.relation_name} does not support TRUNCATE TABLE"
        )

    # TRUNCATE is a bulk row delete - same tier as DELETE.
    if not can_perform_action(context.execution_context, node.relation_name, action="DELETE"):
        raise PermissionError(
            f"User does not have permission to truncate table {node.relation_name}"
        )

    _reject_materialized_view_target(node, "**TRUNCATE TABLE**")

    node.columns = []
    return node, context


def visit_compaction_commit(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """Bind the compaction sink.

    The read half - which relation, what schema, which files - was desugared
    into an ordinary `SELECT *` by `plan_optimize_table` and binds like any
    other scan. This binds only the SINK: who may rewrite the relation's files.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.managers.permissions import can_perform_action

    node.connector = connector_factory(node.relation_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.relation_name} does not support OPTIMIZE"
        )

    # Overriding `compaction_commit` is how a connector declares it can compact.
    # Checked HERE so a connector with no catalog refuses before the scan runs,
    # rather than after a full read and sort have been paid for. Identity
    # comparison against the base rather than `hasattr`: every Writable has the
    # attribute, and what matters is whether this one replaced it.
    if type(node.connector).compaction_commit is Writable.compaction_commit:
        raise NotImplementedError(
            f"{type(node.connector).__name__} does not support OPTIMIZE"
        )

    # OPTIMIZE rewrites files losslessly and declares no new structure - same
    # trust tier as INSERT/UPDATE, not the owner-only tier ALTER TABLE uses.
    if not can_perform_action(context.execution_context, node.relation_name, action="WRITE"):
        raise PermissionError(
            f"User does not have permission to optimize table {node.relation_name}"
        )

    # NOT refused for a materialized view, unlike every other table modifier.
    # OPTIMIZE compacts the files a relation's rows already live in; it is
    # lossless and declares no new structure, so the view still holds exactly
    # what its SELECT produced. Physical maintenance, not a write.

    # Bind-time capture, as visit_insert does: the sink reads it from its own
    # parameters rather than touching session variables mid-execution.
    node.write_coalesce_rows = context.execution_context.variables["write_coalesce_rows"]
    from opteryx.types.schema import text_indexes

    schema = node.connector.relation_schema(node.relation_name)
    node.embedding_fill = _embedding_fill(node, schema, context, embeds=False)
    node.text_indexes = text_indexes(schema)

    node.columns = []
    return node, context


def _types_compatible(src, tgt) -> bool:
    """Permitted source→target type relationships for INSERT.

    Strict: exact match, NULL into anything, or INTEGER → DOUBLE widening.
    Unresolved literal types (None) are permitted at bind time —
    runtime catches real mismatches.
    """
    from opteryx.types.logical_type import LogicalCategory, ColumnType

    # Normalize ColumnType → LogicalCategory for comparison.
    src_lc = src.category if isinstance(src, ColumnType) else src
    tgt_lc = tgt.category if isinstance(tgt, ColumnType) else tgt

    if src_lc == tgt_lc:
        return True
    if src_lc == LogicalCategory.NULL:
        return True
    if src_lc is None:
        return True
    if src_lc == LogicalCategory.INTEGER and tgt_lc == LogicalCategory.FLOAT:
        return True
    return False


def _replace_compatible(src, tgt) -> bool:
    """`_types_compatible`, and one string type for the other: a replace has always taken it."""
    from opteryx.types.logical_type import LogicalCategory

    strings = {LogicalCategory.VARCHAR, LogicalCategory.NVARCHAR}
    return _types_compatible(src, tgt) or {src.category, tgt.category} <= strings


def _conform_written_columns(feeder, target_types, plan_context) -> None:
    """CAST each column a write sink receives to the type its target column DECLARES.

    `_types_compatible` only compares CATEGORIES, so an INSERT/MERGE/UPDATE writing
    `moons + 1` (INT64) into an INT8 column, or `gravity + 1` (DECIMAL(21,1)) into a
    DECIMAL(3,1) column, passed the bind and the sink then wrote the expression's
    type into the file. A relation whose files disagree with its schema is read
    back wrong (the scan decodes each file at its own width) and refused by
    OPTIMIZE's concat.

    The CAST is the ordinary checked one: a value the declared type cannot hold
    (out of range, or more decimal places than the scale) fails the statement
    before anything is committed - it is never wrapped or rounded.

    `feeder` is the source sub-plan's Exit; its columns are positional with
    `target_types` (None = leave as is). The CAST is inserted fully bound, as
    set-op leg coercion does (`_cast_leg_columns_to`), and the compiler's Exit
    evaluates it. NULL-typed sources are left alone: there is no value to convert,
    and DataFileStream gives an untyped NULL column its declared type.
    """
    from opteryx.planner.binder.binder import _bound_cast_node
    from opteryx.types.logical_type import LogicalCategory

    columns = list(feeder.columns)
    changed = False
    for index, target in enumerate(target_types):
        if target is None:
            continue
        column = columns[index]
        current = column.schema_column.column_type
        if current is None or current.category == LogicalCategory.NULL or current == target:
            continue
        columns[index] = _bound_cast_node(column, target, plan_context=plan_context)
        changed = True
    if changed:
        feeder.columns = columns


def _guard_relationships_through_dropped_column(node, context) -> None:
    """Refuse or warn when `DROP COLUMN` would leave a relationship pointing at
    nothing.

    WARN AT PLAN TIME, because telling someone before the damage beats
    recording it after. Until this existed a dropped column silently orphaned
    every relationship through it: the rows stayed `active`, the projection
    kept emitting them, and a BI client kept being handed a NavigationProperty
    onto a column that no longer existed.

    Two outcomes, and the split is by `origin`:

      ASSERTED  -> REFUSED. A person declared this, and the column it runs
                   through is the entire content of the declaration. Dropping
                   the column does not falsify the claim, it makes it
                   unstatable - so the right answer is not to record a broken
                   row, it is to make the person retract the claim first. This
                   is `RESTRICT` semantics, and it is the same shape as
                   `drop_dataset` refusing while a materialized view reads the
                   dataset. It does NOT contradict "nothing is enforced, ever"
                   (§6.1): that rule is about DML, a write whose VALUES break a
                   relationship, which still succeeds. This is DDL removing the
                   object a declaration names. A unique key is refused the same way.

      INFERRED  -> WARNED. A proposal is a machine's guess that nobody has
                   answered. Blocking a schema change on one would let the
                   inference job veto DDL, which is a much worse failure than
                   losing a proposal - and the proposal is not lost, it is
                   marked broken after the drop.

    INBOUND REFERENCES NEITHER REFUSE NOR APPEAR IN THE MESSAGE, and that is a
    visibility rule, not an oversight. A relationship declared on another
    dataset that points at this column belongs to someone who may hold a grant
    this caller does not - naming it here would disclose the existence, name
    and shape of data they cannot read, which is exactly what §8.2 constructs
    the projection to prevent. Refusing on one would disclose it just as
    surely, by making the drop fail for a reason the caller cannot see, and it
    would also let any workspace member block another team's schema change by
    declaring a constraint at it. So inbound references are broken after the
    fact and their owners are told through their own catalog.
    """
    from opteryx.exceptions import UnsupportedSyntaxError

    # visit_drop_column refused any connector that is not Writable, and Writable
    # declares relationships_through_column (default: none to break).
    try:
        through = node.connector.relationships_through_column(node.relation_name, node.column_name)
    except Exception as err:  # noqa: BLE001
        # The check is advisory and the drop is the user's statement, so a
        # store that cannot answer must not block it. It must not pass
        # silently either - a guard that fails open without saying so is worse
        # than no guard, because the absence of a warning starts to mean
        # something it does not.
        context.telemetry.add_message(
            f"could not check which relationships run through {node.relation_name}."
            f"{node.column_name} ({type(err).__name__}); they may be left broken"
        )
        return

    outbound = [row for row in through if not row.get("inbound")]
    asserted = [row for row in outbound if row.get("origin") == "asserted"]
    if asserted:
        names = ", ".join(sorted(str(row.get("constraint_name")) for row in asserted))
        raise UnsupportedSyntaxError(
            f"{node.relation_name}.{node.column_name} is referenced by declared "
            f"constraint(s) {names}, which would be left pointing at nothing. "
            f"Remove them first with **ALTER TABLE {node.relation_name} DROP "
            "CONSTRAINT <name>**, then drop the column."
        )

    proposals = [row for row in outbound if row.get("origin") != "asserted"]
    if proposals:
        context.telemetry.add_message(
            f"dropping {node.relation_name}.{node.column_name} breaks "
            f"{len(proposals)} suggested relationship(s); they will be marked "
            "broken rather than removed"
        )


def _reject_materialized_view_target(node, statement: str) -> None:
    """Refuse a table modifier aimed at a materialized view.

    A materialized view is not a table. Its contents are not something anyone
    writes - they are derived, by definition, from its SELECT. A statement that
    wrote to one directly would either be silently discarded by the next
    refresh or, worse, survive and leave the view disagreeing with its own
    definition, which is the state the whole construct exists to prevent.

    So every table modifier is refused here and the error names the statement
    that does mean something: change the definition, refresh it, or drop it.
    `DROP TABLE` is refused in the same spirit, one layer down in
    relation_management, where the drop path already had the type guard.

    Exactly five statements may land on a view, and each is allowed for its own
    reason rather than by omission:

      CREATE MATERIALIZED VIEW   it defines the view (carries
                                 `is_materialized_view`, checked by its caller)
      REFRESH MATERIALIZED VIEW  it rebuilds the view from that definition
                                 (carries `is_refresh`, likewise)
      DROP MATERIALIZED VIEW     it removes the view (typed one layer down, in
                                 relation_management)
      OPTIMIZE                   it compacts files losslessly and changes no
                                 contents, so there is nothing a REFRESH could
                                 discard (see visit_compaction_commit)
      SET TBLPROPERTIES          it changes how the view is served (its
                                 search column), not its rows, so likewise
                                 nothing for a REFRESH to discard (ruled
                                 2026-12-03; see visit_set_property)

    Everything else - DDL and mutation alike, including MERGE, UPDATE and
    DELETE - is refused. A statement added here that mutates a relation and is
    not on that list must call this.
    """
    from opteryx.exceptions import UnsupportedSyntaxError

    if not node.connector.is_materialized_view(node.relation_name):
        return
    raise UnsupportedSyntaxError(
        f"{node.relation_name} is a materialized view, not a table - {statement} "
        "cannot write to one. Its contents come from its defining **SELECT**: "
        "change them with **CREATE OR REPLACE MATERIALIZED VIEW**, rebuild them "
        "with **REFRESH MATERIALIZED VIEW**, or remove it with "
        "**DROP MATERIALIZED VIEW**."
    )


def _scanned_relations(visitor, context) -> list:
    """Every relation the statement's bound SELECT subtree reads, first-seen order.

    Taken off the plan rather than re-parsed out of the SQL: each Scan node
    already names the relation it reads, and by bind time views and CTEs have
    been resolved to what is actually scanned - so this sees through an
    indirection that text matching would miss.

    A subquery embedded in an expression (`WHERE x IN (SELECT ...)`, `EXISTS
    (...)`, a scalar subquery) carries its own LogicalPlan as the `value` of a
    NodeType.SUBQUERY node hanging off the owning node's properties - e.g. a
    Filter's `.condition`. It is not spliced into this graph until
    decorrelation runs in the optimizer, well after binding calls this, so a
    plain node walk misses any relation scanned only inside one. Each node's
    expression properties are searched for embedded subqueries too, recursing
    into their sub-plans, with the same walk relation_resolver's CTE/view
    expansion already relies on to find them.
    """
    return scanned_relations(visitor.graph)


def _bound_scans(graph):
    """Every Scan node of a bound plan, main graph first: the one walk behind
    `scanned_relations`, `read_sources` and `read_commits`.

    Two places hold Scans outside the graph's own nodes. A subquery in an
    expression carries its plan as a SUBQUERY node's `value` until decorrelation
    splices it in. A CTE referenced more than once, and every recursive CTE's
    anchor and term, is a body in `plan_context.shared_ctes`, run off to the
    side (relation_resolver `_finalize_cte_sharing`). Missing those bodies left
    a materialized view with no refresh trigger, and no workspace or egress
    check, on any table read only through such a CTE.
    """
    from opteryx.planner.logical_planner import LogicalPlanStepType
    from opteryx.planner.relation_resolver import _expression_subqueries

    def _walk(plan):
        if plan is None:
            return
        for _, plan_node in plan.nodes(True):
            if plan_node.node_type == LogicalPlanStepType.Scan:
                yield plan_node
            for subquery in _expression_subqueries(plan_node):
                yield from _walk(subquery.value)

    yield from _walk(graph)
    for body in graph.plan_context.shared_ctes.values():
        yield from _walk(body)


def scanned_relations(graph) -> list:
    """`_scanned_relations` over a bound plan graph rather than a visitor.

    Public so the planner can record the same list for every statement
    (`QueryTelemetry.add_reads`), not only for writes: a SELECT's result can be
    copied into a dataset later (jobs.opteryx's SAVE RESULTS), and that copy
    has to be judged against the relations THIS walk sees - the bound plan,
    before the optimizer can replace a scan with a statistics-only `$one_row`
    and hide the relation it answered from.
    """
    relations: list = []
    for scan in _bound_scans(graph):
        if scan.relation not in relations:
            relations.append(scan.relation)
    return relations


# How a scan's snapshot was chosen, as the receipt spells it (opteryx_catalog's
# `RESOLVED_BY`). One name per branch of `OpteryxTable._resolve_snapshot`, read
# off the same attributes that branch read - so the receipt cannot say
# `version` about a read the connector resolved as the head.
def _resolved_by(table) -> str:
    version_tag = table.version_tag
    if version_tag is not None:
        return "current" if str(version_tag).lower() == "current" else "tag"
    version = table.version
    if version is not None:
        return "previous" if version == 0 else "version"
    if table.at_date is not None:
        return "date"
    return "current"


def _read_sources(visitor, context) -> list:
    """THE RECEIPT (opteryx-catalog PROVENANCE_DESIGN.md S3): every catalog
    relation the statement's bound subtree reads, with the snapshot it resolved
    to and how.

    The same walk as `_scanned_relations`, over the same Scan nodes, reading
    what binding already settled: `OpteryxTable._resolve_snapshot` pinned
    `snapshot_id` per relation and the scan reads exactly that id, so this is a
    by-product of binding and costs no lookup. The name comes from the table
    (`workspace` + `dataset`), never from `node.relation`, which is the name as
    written and may be unqualified.

    A Scan whose connector is not a catalog table - `$planets`,
    `information_schema`, Mabel, the filesystem and local stores, a CTE
    reference - is not a catalog relation and produces no entry. So a statement
    that reads none returns `[]`, which is the assertion "this read no catalog
    relation", and only this walk may make it.

    A relation with a schema and no commits has `snapshot_id` None; it is still
    recorded, with a null version, because the statement did read it.
    """
    return read_sources(visitor.graph)


def read_sources(graph) -> list:
    """`_read_sources` over a bound plan graph rather than a visitor.

    Public for the same reason as `scanned_relations`: the planner records the
    receipt for EVERY statement, so a SELECT's result saved into a dataset
    later carries the same provenance a CTAS of that SELECT would have.
    """
    from opteryx.connectors.opteryx_connector import OpteryxTable

    entries: list = []
    seen: set = set()
    for scan in _bound_scans(graph):
        table = scan.connector
        if isinstance(table, OpteryxTable):
            name = f"{table.workspace}.{table.dataset}"
            key = (name, table.snapshot_id)
            if key not in seen:
                seen.add(key)
                entries.append(
                    {
                        "dataset": name,
                        "snapshot-id": table.snapshot_id,
                        "resolved-by": _resolved_by(table),
                    }
                )
    return entries


def read_commits(graph) -> dict:
    """When each catalog relation the bound plan reads was committed, as
    `{"<workspace>.<dataset>": epoch_ms}`.

    The same walk as `read_sources`, but NOT part of the receipt: that is
    persisted as provenance and says which version was read, not when it was
    written. This is for a caller that wants to tell its reader how fresh the
    answer is (the OData service's `X-Dataset-LastModified` on row responses)
    without a second catalog read - the binder resolved the snapshot already.
    A relation with nothing committed has no time and is left out; one read at
    two versions reports the newer.
    """
    from opteryx.connectors.opteryx_connector import OpteryxTable

    commits: dict = {}
    for scan in _bound_scans(graph):
        table = scan.connector
        if isinstance(table, OpteryxTable) and table.dataset_committed_at is not None:
            name = f"{table.workspace}.{table.dataset}"
            commits[name] = max(commits.get(name, 0), table.dataset_committed_at)
    return commits


def _produced_by(node) -> Optional[str]:
    """What made this commit, for the snapshot's `produced-by`: the task an
    EXECUTE expanded (stamped by `plan_execute`), or the view a CREATE
    MATERIALIZED VIEW / REFRESH is populating. None for a hand-run statement -
    the one provenance field where absent is a state, not a bug. The connector
    qualifies the name; the binder only knows it as written."""
    task = node.executing_task if node.node_type in steps_with("executing_task") else None
    if task:
        return f"task:{task}"
    if (node.node_type in steps_with("is_refresh") and node.is_refresh) or (
        node.node_type in steps_with("is_materialized_view") and node.is_materialized_view
    ):
        return f"view:{node.relation_name}"
    return None


def _enforce_egress(visitor, node, context) -> None:
    """Refuse a write that would copy a protected workspace's data elsewhere.

    Applied to **every** write that reads catalog relations - CTAS, CREATE OR
    REPLACE, CREATE MATERIALIZED VIEW, and plain INSERT ... SELECT - not only
    to CTAS. Covering CTAS alone would not be a control: the same copy is two
    statements away (`CREATE TABLE mine.x AS SELECT ... LIMIT 0`, then
    `INSERT INTO mine.x SELECT ...`), and a boundary with a two-statement
    bypass teaches people to route around it rather than respect it.

    A materialized view's refresh is covered by the same call, because a
    refresh is not a statement of its own: `trigger_firing._fire_refresh`
    submits `CREATE OR REPLACE TABLE <view> AS <sql>`, which arrives here as an
    ordinary CTAS. The catalog checks the same boundary again at fire time,
    before the refresh job is written - two independent checks on the same
    setting, which is deliberate for a protection that can be switched on long
    after the view was created.

    Called after the target's permission check in both paths, so a caller who
    may not write the target learns that first and cannot use this to probe
    another workspace's protection state.

    Non-catalog sources are dropped: `$planets`, `information_schema`, and
    anything behind a non-Writable connector belong to no workspace, so they
    cannot leave one.
    """
    from opteryx.exceptions import EgressRestrictedError

    sources = egress_sources(_scanned_relations(visitor, context), context.telemetry)
    if not sources:
        return

    # The object doing the copying, when the statement IS one: a task expanded by
    # EXECUTE stamps its own identifier on the write (plan_execute), and that is
    # what a source workspace can have marked SECURE. A statement typed by hand
    # names nothing, so None - the exemption is object-level on purpose.
    refusals = node.connector.egress_verdict(
        node.relation_name, sources, secured=node.executing_task
    )
    if not refusals:
        return
    raise EgressRestrictedError(egress_refusal_message(node.relation_name, refusals))


def egress_sources(relations, telemetry=None) -> list:
    """The relations, of those a statement scanned, that belong to a workspace
    and so can be copied OUT of one - what the egress gate asks about.

    Non-catalog sources are dropped: `$planets`, `information_schema`, and
    anything behind a non-Writable connector belong to no workspace, so they
    cannot leave one.

    Public because it is not only the binder's question. A SELECT's result
    saved into a dataset afterwards (jobs.opteryx's SAVE RESULTS) is the same
    copy as the CTAS of that SELECT, and must be refused by the same rule - so
    that path filters the relations the statement recorded through THIS
    function rather than a second reading of which connectors count.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable

    sources = []
    for relation in relations:
        if relation.startswith("$") or "information_schema" in relation.split("."):
            continue
        gateway = connector_factory(relation, telemetry=telemetry)
        if isinstance(gateway, Writable) and relation not in sources:
            sources.append(relation)
    return sources


def egress_refusal_message(target_relation: str, refusals) -> str:
    """The text a refused write raises with, for one refusal or several.

    One refusal reads as the catalog wrote it. Several are composed here
    rather than reported one at a time: a join across three protected
    workspaces would otherwise take three attempts to discover, and someone
    asking for access needs to ask once.

    Takes anything with `workspace`, `remediation` and a message (`.message`,
    or its `str()`): the engine's `EgressRefusal`, or opteryx-catalog's own,
    which a caller holding a catalog handle gets back directly. Shared so a
    save of a result is refused in the same words as the CTAS it is equal to.
    """
    if len(refusals) == 1:
        refusal = refusals[0]
        return getattr(refusal, "message", None) or str(refusal)

    workspaces = ", ".join(f"'{refusal.workspace}'" for refusal in refusals)
    remediations = " ".join(refusal.remediation for refusal in refusals)
    return (
        f"Cannot write {target_relation}: it would copy data out of workspaces "
        f"{workspaces}, which restrict egress. Clear them with: {remediations}"
    )


def visit_insert(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """
    Bind the INSERT node:
    - resolve target connector, must be Writable
    - read target schema from connector
    - resolve source columns (VALUES feeder or bound SELECT tail)
    - resolve target column order (schema order or explicit list)
    - validate column count and per-column type compatibility
    - record column_mapping for the InsertNode to permute morsels at write time
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import (
        ReadOnlyConnectorError,
        DatasetNotFoundError,
        UnsupportedSyntaxError,
        InvalidInternalStateError,
    )
    from opteryx.expression import NodeType
    from opteryx.managers.permissions import can_perform_action
    from opteryx.models import LogicalColumn
    from opteryx.types.schema import ColumnDescriptor
    from opteryx.types.schema import RelationDescriptor
    from opteryx.types.schema import RelationSchema

    from opteryx.types.logical_type import LogicalCategory

    node.connector = connector_factory(node.relation_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.relation_name} does not support INSERT"
        )

    # The receipt and its producer, for EVERY write - INSERT ... VALUES lands
    # `[]`, a CTAS over $planets lands `[]`, a task run lands its task. Taken
    # here, once the SELECT subtree below is bound and before the target's own
    # checks, so no early return past this point commits without one.
    node.read_sources = _read_sources(self, context)
    node.produced_by = _produced_by(node)

    create_target = node.create_target
    if_not_exists = node.if_not_exists
    or_replace = node.or_replace
    is_materialized_view = node.is_materialized_view

    # Bind-time capture, same reasoning as match_threshold: the InsertNode reads
    # this once from its own parameters rather than the native write path
    # touching session variables mid-execution.
    node.write_coalesce_rows = context.execution_context.variables["write_coalesce_rows"]

    if is_materialized_view:
        # The MV target: AUTOMATE, the owner tier. A materialized view is
        # automation in disguise - registering one lands a refresh trigger on
        # every source it reads, and from then on it rebuilds itself,
        # unattended, as a pinned identity, on the owner's compute. A writer who
        # wants derived data creates a plain view or a CTAS by hand; turning
        # that into something that refreshes itself is exactly the moment an
        # owner should be asked. (REFRESH of an existing view stays writer-tier:
        # the decision to have it was taken, and authorized, here.)
        if not can_perform_action(context.execution_context, node.relation_name, action="AUTOMATE"):
            raise PermissionError(
                f"User does not have permission to create materialized view "
                f"{node.relation_name} (owner required)"
            )

        # Source-table extraction: the bound SELECT subtree already knows every
        # relation it scans - collect them from the Scan nodes rather than
        # re-parsing the SQL. Every scanned relation must be catalog-resident:
        # a virtual dataset ($planets), information_schema, or a non-catalog
        # source could never fire the MV's refresh.
        source_tables = []
        for relation in _scanned_relations(self, context):
            gateway = connector_factory(relation, telemetry=context.telemetry)
            if (
                relation.startswith("$")
                or "information_schema" in relation.split(".")
                or not isinstance(gateway, Writable)
            ):
                raise UnsupportedSyntaxError(
                    f"Materialized view source '{relation}' is not a catalog table; "
                    "an MV can only read catalog tables - commits to them are what "
                    "fire its refresh."
                )
            source_tables.append(relation)

        if not source_tables:
            raise UnsupportedSyntaxError(
                "A materialized view needs at least one catalog table as a source - "
                "nothing could ever fire its refresh."
            )

        # Sources need only READ: if you can read a table you may derive from
        # it, provided you can write where the result lands. Requiring write
        # here would mean no view could ever be built over data you are only
        # permitted to read, which is most of what views are for.
        #
        # This check runs on EVERY registration, not just the first, and it runs
        # against whoever is executing - so an editor can never repoint a view
        # at sources they could not have read themselves. That is what keeps a
        # pinned `runs-as` owner from turning edits into a confused deputy.
        for source in source_tables:
            if not can_perform_action(context.execution_context, source, action="READ"):
                raise PermissionError(
                    f"User does not have permission to read materialized view "
                    f"source {source} (read required)"
                )

        node.source_tables = source_tables

    # The write is aimed at an existing materialized view. Allowed only for the
    # two statements that own one: CREATE (OR REPLACE) MATERIALIZED VIEW, and
    # REFRESH MATERIALIZED VIEW, which reaches the binder as a CTAS carrying
    # `is_refresh`. Everything else - plain CTAS, CREATE OR REPLACE TABLE,
    # INSERT - is refused, whether or not the target exists yet.
    if not is_materialized_view and not node.is_refresh:
        _reject_materialized_view_target(
            node, "**CREATE TABLE ... AS SELECT**" if create_target else "**INSERT**"
        )

    if create_target:
        node.is_replace = False
        existing_column_names = None
        kept_index_columns = []
        if node.connector.relation_exists(node.relation_name):
            if if_not_exists:
                node.is_noop = True
                node.columns = []
                node.target_schema = None
                node.column_mapping = None
                node.target_column_names = None
                return node, context
            if not or_replace:
                raise ValueError(
                    f"relation already exists: {node.relation_name} "
                    "(CTAS does not append to existing relations; use INSERT)"
                )
            # CREATE OR REPLACE on an existing relation has the same blast
            # radius as DROP (the old relation's data/history is gone) - reuse
            # that tier rather than inventing a new one.
            #
            # Materialized views are the exception, because their contents are
            # derived and rebuildable rather than authored. CREATE OR REPLACE
            # MATERIALIZED VIEW was already authorized at AUTOMATE by the
            # `is_materialized_view` branch above (owner tier, like DROP, so
            # nothing is lost by not asking DROP as well), and REFRESH
            # MATERIALIZED VIEW arrives here carrying `is_refresh` and takes the
            # lower REFRESH tier.
            if node.is_refresh:
                if not can_perform_action(
                    context.execution_context, node.relation_name, action="REFRESH"
                ):
                    raise PermissionError(
                        f"User does not have permission to refresh materialized view "
                        f"{node.relation_name}"
                    )
            elif not is_materialized_view and not can_perform_action(
                context.execution_context, node.relation_name, action="DROP"
            ):
                raise PermissionError(
                    f"User does not have permission to replace table {node.relation_name}"
                )
            node.is_replace = True
            # The index columns are the table's, not the SELECT's: a replace
            # keeps them, filled again from their source (RAG design §5.2).
            from opteryx.types.schema import search_index_type

            existing_schema = node.connector.relation_schema(node.relation_name)
            existing_column_names = [
                c.name for c in existing_schema.columns if not search_index_type(c)
            ]
            kept_index_columns = [c for c in existing_schema.columns if search_index_type(c)]
        elif not is_materialized_view and not can_perform_action(
            context.execution_context, node.relation_name, action="CREATE"
        ):
            # A materialized view was authorized at AUTOMATE above - the owner
            # tier, which CREATE is within - so it is not asked again here, the
            # same way the replace branch does not ask DROP for one. One gate
            # per statement for the MV target, on both paths.
            raise PermissionError(
                f"User does not have permission to create table {node.relation_name}"
            )

        # After the target's permission check, before any schema work: the
        # source workspaces have to agree to the copy as well as the caller
        # being allowed to write the target.
        _enforce_egress(self, node, context)

        if self.graph is None or node.source_tail_id is None:
            raise InvalidInternalStateError(
                "visit_insert: CTAS requires graph and source_tail_id"
            )
        feeder = self.graph[node.source_tail_id]
        if not feeder.columns:
            raise InvalidInternalStateError(
                "visit_insert: CTAS source feeder has no bound columns"
            )

        from opteryx.planner.binder.project import refuse_collision_qualified_names

        refuse_collision_qualified_names(
            [src_col.alias for src_col in feeder.columns],
            context.plan_context,
            "**CREATE TABLE ... AS SELECT**",
        )

        target_columns = []
        seen_names = {}
        for src_col in feeder.columns:
            sc = src_col.schema_column
            target_name = (
                src_col.alias
                or (sc.name if sc is not None else None)
                or src_col.source_column
            )
            if not target_name:
                raise InvalidInternalStateError(
                    "CTAS source column has no resolvable name"
                )
            # Disambiguate duplicates: SELECT 1, 1 → 1, 1_1
            if target_name in seen_names:
                seen_names[target_name] += 1
                target_name = f"{target_name}_{seen_names[target_name]}"
            else:
                seen_names[target_name] = 0
            if sc.category is None or sc.category == LogicalCategory.NULL:
                raise UnsupportedSyntaxError(
                    f"CTAS column '{target_name}' has unresolved type; "
                    "specify the **SELECT**'s column types explicitly"
                )
            # A description of the relation being created, handed to the store -
            # never bound into this plan, so nothing is minted for it.
            flat = ColumnDescriptor(
                name=target_name,
                column_type=sc.column_type,
                nullable=sc.nullable,
            )
            target_columns.append(flat)

        if (
            existing_column_names is not None
            and not node.connector.supports_schema_evolution_on_replace
        ):
            # Schema-preserving REPLACE only for connectors that can't evolve
            # schema (e.g. the catalog connector has no public primitive to
            # write a new schema version outside create_dataset's internal
            # path) - a changed column set fails loud here rather than
            # silently committing data the declared schema can't describe.
            new_names = [c.name for c in target_columns]
            if set(new_names) != set(existing_column_names) or len(new_names) != len(
                existing_column_names
            ):
                raise UnsupportedSyntaxError(
                    f"**CREATE OR REPLACE** {node.relation_name}: the **SELECT**'s columns "
                    f"({new_names}) differ from the existing relation's columns "
                    f"({existing_column_names}) - schema-changing REPLACE is not yet supported"
                )
            # The relation keeps its declared types, so the files must hold them, as an
            # INSERT's do. A SELECT's types can change under an unchanged statement: an
            # engine release that settles an expression as INT64 and not FLOAT64 made the
            # next REFRESH of a view write a file its own schema could not read.
            declared = {c.name: c for c in existing_schema.columns}
            for column in target_columns:
                if not _replace_compatible(column.column_type, declared[column.name].column_type):
                    statement = (
                        "**REFRESH MATERIALIZED VIEW**" if node.is_refresh else "**CREATE OR REPLACE**"
                    )
                    raise UnsupportedSyntaxError(
                        f"{statement} {node.relation_name}: column `{column.name}` is "
                        f"{declared[column.name].column_type} and the **SELECT** now gives "
                        f"{column.column_type}, which cannot be stored in it. Drop and create "
                        "it again to change the type."
                    )
            target_columns = [declared[c.name] for c in target_columns]
            _conform_written_columns(
                feeder, [c.column_type for c in target_columns], context.plan_context
            )

        written_names = [c.name for c in target_columns]
        texts = {
            name: src_col.schema_column.identity
            for name, src_col in zip(written_names, feeder.columns)
        }
        pinned = None
        if not node.is_replace and not is_materialized_view:
            kept_index_columns, pinned = _index_of_a_copy(self.graph, node, texts, context)
        for index in kept_index_columns:
            if index.purpose["describes"] not in written_names:
                raise UnsupportedSyntaxError(
                    f"**CREATE OR REPLACE** {node.relation_name}: the **SELECT** has no column "
                    f"`{index.purpose['describes']}`, the source of the {search_index_type(index)} "
                    f"index `{index.name}`."
                )
            if index.name in written_names:
                raise UnsupportedSyntaxError(
                    f"**CREATE OR REPLACE** {node.relation_name}: `{index.name}` is the column of "
                    f"the {search_index_type(index)} index; it is filled on every write and takes no value from "
                    "the **SELECT**."
                )
        target_schema = RelationDescriptor(
            name=node.relation_name,
            columns=target_columns + kept_index_columns,
        )
        node.target_schema = target_schema
        node.column_mapping = list(range(len(target_columns)))
        node.target_column_names = written_names
        # A replace by a copy takes the copied table's vectors over its own: they are the
        # vectors of the text being written.
        node.embedding_fill = _embedding_fill(
            node,
            target_schema,
            context,
            carry=node.is_replace,
            copied=_copied_embedding(self.graph, texts, target_schema, context),
            pinned=pinned,
        )
        node.columns = []
        return node, context

    if not node.connector.relation_exists(node.relation_name):
        raise DatasetNotFoundError(connector=node.connector, dataset=node.relation_name)

    # Appending rows to an existing relation - same tier as CREATE VIEW/COMMENT.
    if not can_perform_action(context.execution_context, node.relation_name, action="WRITE"):
        raise PermissionError(
            f"User does not have permission to insert into {node.relation_name}"
        )

    # INSERT ... SELECT copies just as durably as CTAS does - see _enforce_egress
    # on why covering only the CREATE path would not be a boundary. A VALUES
    # insert scans nothing and drops straight through.
    _enforce_egress(self, node, context)

    # Read the existing relation's schema through the connector-agnostic table
    # engine, not _relation_dir/_read_dataset_json, which are
    # LocalStoreConnector-only private filesystem helpers. Catalog-backed
    # connectors (e.g. OpteryxConnector) have no such attributes, so calling
    # them here crashed unconditionally on every non-local deployment:
    # AttributeError: 'OpteryxConnector' object has no attribute '_relation_dir'.
    #
    # The DECLARED schema, not the current snapshot's - see
    # BaseTable.get_declared_schema. This used to read get_dataset_metadata(),
    # which resolves a snapshot before it reads anything and so refused every
    # relation with nothing committed to it: the FIRST insert into a
    # freshly-created table could never run, and no SQL-driven pipeline could
    # bootstrap its own tables. An INSERT never reads the target's data - it
    # discarded that manifest, having paid a full table.scan() of every data
    # file and its statistics to build it.
    table = node.connector.table_engine(node.relation_name, telemetry=context.telemetry)
    target_schema = table.get_declared_schema()  # RelationDescriptor

    node.target_schema = target_schema
    node.columns = []  # binder convention; INSERT produces no output columns

    # ---- 1. Source column count and types ----
    values_node = node.values_feeder  # set for VALUES path; None for SELECT
    if values_node is not None:
        if not values_node.values:
            raise UnsupportedSyntaxError("**INSERT** **VALUES** requires at least one row")
        source_column_count = len(values_node.values[0])
        # The VALUES columns' types, unified over every row when the feeder was
        # bound (dataset._values_column_type) - not the first row's alone.
        source_types = [c.schema_column.column_type for c in values_node.columns]
        # Validate all rows have the same column count.
        for row in values_node.values:
            if len(row) != source_column_count:
                raise UnsupportedSyntaxError(
                    f"**INSERT** row has {len(row)} values, expected {source_column_count}"
                )
    else:
        if self.graph is None or node.source_tail_id is None:
            raise InvalidInternalStateError(
                "visit_insert: SELECT path requires graph and source_tail_id"
            )
        feeder = self.graph[node.source_tail_id]
        if not feeder.columns:
            raise InvalidInternalStateError(
                "visit_insert: source feeder has no bound columns"
            )
        source_column_count = len(feeder.columns)
        source_types = [c.schema_column.column_type for c in feeder.columns]

    # ---- 2. Target column order (schema order, or explicit list order) ----
    # A table's index columns are the system's to fill (RAG design §9): they take
    # no value from the statement, and naming one is refused.
    from opteryx.types.schema import search_index_type

    written_columns = [c for c in target_schema.columns if not search_index_type(c)]
    explicit_columns = node.explicit_columns
    if explicit_columns is None:
        target_columns_in_order = list(written_columns)
    else:
        schema_by_name = {c.name: c for c in written_columns}
        target_columns_in_order = []
        for cname in explicit_columns:
            index = next(
                (c for c in target_schema.columns if search_index_type(c) and c.name == cname), None
            )
            if index is not None:
                raise UnsupportedSyntaxError(
                    f"`{cname}` is the {search_index_type(index)} index of `{index.purpose['describes']}`; "
                    "it is filled on every write and takes no value from **INSERT**."
                )
            if cname not in schema_by_name:
                raise ColumnNotFoundError(
                    column=cname,
                    dataset=node.relation_name,
                    suggestion=suggest_alternative(cname, list(schema_by_name)),
                )
            target_columns_in_order.append(schema_by_name[cname])
        if len(target_columns_in_order) != len(written_columns):
            raise UnsupportedSyntaxError(
                f"**INSERT** explicit column list must list all target columns "
                f"(target has {len(written_columns)}, got {len(target_columns_in_order)}). "
                "Partial column inserts are not yet supported."
            )

    # ---- 3. Validate count and per-column types ----
    if source_column_count != len(target_columns_in_order):
        raise UnsupportedSyntaxError(
            f"**INSERT** row has {source_column_count} values, "
            f"expected {len(target_columns_in_order)} (target table: {node.relation_name})"
        )

    for src_idx, target_col in enumerate(target_columns_in_order):
        src_type = source_types[src_idx]
        if not _types_compatible(src_type, target_col.category):
            raise UnsupportedSyntaxError(
                f"**INSERT** type mismatch on column '{target_col.name}': "
                f"source {src_type} is not compatible with target {target_col.column_type}"
            )

    # ---- 4. Build column mapping (source idx → target schema idx) ----
    schema_index_by_name = {c.name: i for i, c in enumerate(written_columns)}
    column_mapping = [
        schema_index_by_name[target_columns_in_order[src_idx].name]
        for src_idx in range(source_column_count)
    ]
    node.column_mapping = column_mapping
    node.target_column_names = [c.name for c in written_columns]
    copied = None
    if values_node is None:
        texts = {
            target_col.name: feeder.columns[src_idx].schema_column.identity
            for src_idx, target_col in enumerate(target_columns_in_order)
        }
        copied = _copied_embedding(self.graph, texts, target_schema, context)
    node.embedding_fill = _embedding_fill(node, target_schema, context, copied=copied)

    # ---- 4b. SELECT source: write the DECLARED types, not the expression's ----
    # (the VALUES feeder is rebound to the target's columns in step 5 instead)
    if values_node is None:
        _conform_written_columns(
            feeder,
            [c.column_type for c in target_columns_in_order],
            context.plan_context,
        )

    # ---- 5. VALUES feeder mutation: replace placeholder columns ----
    # The downstream FunctionDataset has been bound with placeholder column
    # names (`$col0`, ...). Replace those with LogicalColumns matching the
    # user-listed target order so the source pipeline carries meaningful
    # names; the InsertNode will permute to schema order at write time.
    if values_node is not None:
        target_relation_name = values_node.alias
        # The target's columns are DESCRIPTIONS; the VALUES rows become bound
        # columns of the feeder, minted in this query in the user-listed order.
        bound_target = context.plan_context.columns.bind_relation(
            RelationDescriptor(name=target_relation_name, columns=target_columns_in_order),
            target_relation_name,
        )
        columns = [
            LogicalColumn(
                node_type=NodeType.IDENTIFIER,
                source_column=col.name,
                source=target_relation_name,
                schema_column=col,
                arena=context.plan_context.expressions,
            )
            for col in bound_target.columns
        ]
        values_node.columns = columns
        schema = RelationSchema(
            name=target_relation_name,
            columns=[c.schema_column for c in columns],
        )
        context.schemas[target_relation_name] = schema
        # The Exit above the feeder was bound (post-order, before this node) to the
        # placeholder columns just replaced: give it the same columns, in the shape
        # visit_exit produces, so it selects what the feeder now emits.
        if self.graph is None or node.source_tail_id is None:
            raise InvalidInternalStateError(
                "visit_insert: VALUES path requires graph and source_tail_id"
            )
        self.graph[node.source_tail_id].columns = [
            LogicalColumn(
                node_type=NodeType.IDENTIFIER,
                source_column=col.name,
                source=None,
                alias=col.name,
                schema_column=col,
                arena=context.plan_context.expressions,
            )
            for col in bound_target.columns
        ]

    return node, context


def _index_of_a_copy(graph, node: PlanStep, texts: dict, context: BindingContext):
    """([embedding column], embedder identity) for the table a CREATE TABLE ... AS makes, when
    the SELECT copies the whole of a table that has an embedding index; else ([], None).

    Without it the new table would have the text and no index, and indexing it means
    embedding every row again. Where the text of an indexed column is copied and the index
    cannot be, the statement says so. `texts` is as `_copied_embedding` takes it."""
    from opteryx.types.schema import VECTOR_INDEX_PURPOSE
    from opteryx.types.schema import ColumnDescriptor
    from opteryx.types.vectors.embedding_capability import active_embedding_capability
    from opteryx.types.vectors.embedding_capability import is_planning_only

    for name, identity in texts.items():
        index_type, index, table = context.search_indexes.get(identity, (None, None, None))
        if index_type != "embedding":
            continue
        pinned = table.embedding_identity()
        if _whole_table_scan(graph) is None:
            reason = (
                "only a copy of the whole table keeps it. To keep it, copy the whole table and "
                "then **DELETE** the rows that are not wanted"
            )
        elif index.name in texts:
            reason = f"the **SELECT** has a column `{index.name}` of its own"
        elif (
            not (context.schema_only or is_planning_only())
            and active_embedding_capability().identity != pinned
        ):
            reason = f"it was made with `{pinned}`, which this process has not loaded"
        else:
            column = ColumnDescriptor(
                name=index.name,
                column_type=index.column_type,
                nullable=True,
                purpose={"type": VECTOR_INDEX_PURPOSE, "describes": name},
            )
            return [column], pinned
        context.telemetry.add_message(
            f"the embedding index `{index.name}` was not copied to {node.relation_name}: {reason}"
        )
        break
    return [], None


def _whole_table_scan(graph):
    """The one Scan of a write whose SELECT is every row of one table, in any order. Else None."""
    from opteryx.planner.logical_planner import LogicalPlanStepType

    copies = {
        LogicalPlanStepType.Scan,
        LogicalPlanStepType.Project,
        LogicalPlanStepType.Order,
        LogicalPlanStepType.Exit,
        LogicalPlanStepType.Insert,
    }
    steps = [step for _, step in graph.nodes(True)]
    scans = [step for step in steps if step.node_type == LogicalPlanStepType.Scan]
    if len(scans) != 1 or any(step.node_type not in copies for step in steps):
        return None
    return scans[0]


def _copied_embedding(graph, texts: dict, target_schema, context: BindingContext):
    """(relation, its text column, its embedding column, table) when a write copies the whole of
    one table, and the text the target's index describes comes from a column that has an
    embedding index there too. Else None.

    `texts` is {target column: the identity of the SELECT's column written to it}. Only a
    whole table, because every vector of it is read before the first row is written: an
    INSERT that keeps a few rows of a large table is quicker to embed them."""
    from opteryx.types.schema import is_vector_index

    described = [c.purpose["describes"] for c in target_schema.columns if is_vector_index(c)]
    if len(described) != 1:
        return None
    index_type, index, table = context.search_indexes.get(texts[described[0]], (None, None, None))
    if index_type != "embedding":
        return None
    scan = _whole_table_scan(graph)
    if scan is None:
        return None
    text, _ = context.plan_context.search_index_columns[index.identity]
    return scan.relation, text, index, table


def _embedding_fill(
    node: PlanStep, target_schema, context: BindingContext, carry: bool = False,
    embeds: bool = True, copied=None, pinned=None,
):
    """What a write to `target_schema` must fill (RAG_EMBEDDING_COLUMN_DESIGN.md §5.2), or None
    when the table has no embedding column.

    A tuple: (source column, embedding column, dimensions, identity, carry plan). The
    installed embedder must be the one the table pinned (`embedding_identity`), else the
    write is refused here - never NULL vectors, never another embedder's. `carry` says the
    write replaces the relation's files, so their vectors are reused for unchanged text:
    the carry plan is `SELECT <source>, <embedding> FROM <relation>`, planned here with the
    statement and run natively before the write (serial_engine). `copied` is the table the
    write copies (`_copied_embedding`), whose vectors are reused the same way, before the
    relation's own, if the embedder this one pins made them. None when there is neither:
    INSERT appends, and a new table has no files.
    `pinned` is the identity of a table being created, which has no properties to read yet.
    `embeds` False is compaction: it carries every vector through and never embeds, so it
    needs no embedder - only the pinned identity, for the files it writes.
    """
    from opteryx.exceptions import MissingDependencyError
    from opteryx.exceptions import UnsupportedSyntaxError
    from opteryx.types.schema import is_vector_index
    from opteryx.types.vectors.embedding_capability import active_embedding_capability
    from opteryx.types.vectors.embedding_capability import is_planning_only

    embeddings = [c for c in target_schema.columns if is_vector_index(c)]
    if not embeddings:
        return None
    if len(embeddings) != 1:
        raise UnsupportedSyntaxError(
            f"{node.relation_name} has {len(embeddings)} embedding columns; a table has one."
        )
    embedding = embeddings[0]
    if pinned is None:
        pinned = node.connector.relation_properties(node.relation_name).get("embedding_identity")
    if pinned is None:
        raise UnsupportedSyntaxError(
            f"{node.relation_name} has the embedding column `{embedding.name}` but no "
            "`embedding_identity` property; it cannot be written."
        )
    dimensions = embedding.column_type.logical.dimension
    if not embeds:
        return (embedding.purpose["describes"], embedding.name, dimensions, pinned, None)
    # The installed embedder matters only where the write RUNS. A process that only plans
    # (`planning_only`: Session.plan) or only checks (`schema_only`: Session.check) never
    # embeds a row, so it plans against the pinned identity without loading the model.
    # The process that runs the write still has to have it, and binds through here again.
    if not (context.schema_only or is_planning_only()):
        installed = active_embedding_capability()
        if installed.identity != pinned:
            raise MissingDependencyError(
                pinned,
                hint=f"{node.relation_name} embeds `{embedding.purpose['describes']}` with "
                f"`{pinned}`, and this process has `{installed.identity}` installed. A write "
                "to it needs the same embedder: load it at startup "
                "(load_qwen3_capability, OPTERYX_QWEN3_MODEL_DIR).",
            )
        if dimensions != installed.dimensions:
            raise UnsupportedSyntaxError(
                f"`{embedding.name}` is {embedding.column_type}, and `{pinned}` produces "
                f"{installed.dimensions} dimensions."
            )
    carries = None
    if carry:
        carries = (node.relation_name, embedding.purpose["describes"], embedding.name)
    if copied is not None:
        relation, text, index, table = copied
        if index.column_type == embedding.column_type and table.embedding_identity() == pinned:
            carries = (relation, text.name, index.name)
    carry_plan = None
    if carries is not None:
        from opteryx.models.create_statement import quote_identifier
        from opteryx.planner import query_planner

        relation, text_name, embedding_name = carries
        carry_plan = query_planner(
            operation=(
                f"SELECT {quote_identifier(text_name)}, {quote_identifier(embedding_name)} "
                f"FROM {relation}"
            ),
            parameters=None,
            visibility_filters=None,
            execution_context=context.execution_context,
            query_id=context.query_id,
            telemetry=context.telemetry,
        )
    return (
        embedding.purpose["describes"],
        embedding.name,
        dimensions,
        pinned,
        carry_plan,
    )


def _target_row_identity_scan(graph, relation_name: str) -> PlanStep:
    """The one Scan in `graph` asked for row identity - the MERGE / UPDATE / DELETE
    target (merge_desugar stamps exactly one). It was bound before this sink
    (post-order), so its file list and snapshot are settled."""
    from opteryx.exceptions import InvalidInternalStateError
    from opteryx.planner.logical_planner import LogicalPlanStepType

    targets = [
        plan_node
        for _, plan_node in graph.nodes(True)
        if plan_node.node_type == LogicalPlanStepType.Scan and plan_node.emit_row_identity
    ]
    if len(targets) != 1:
        raise InvalidInternalStateError(
            f"the write sink for {relation_name} expected exactly one Scan addressing rows, "
            f"found {len(targets)}"
        )
    return targets[0]


def visit_merge(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """Bind the MERGE node.

    The join, the action chain and the blended columns were already desugared
    into an ordinary SELECT by `plan_merge` and bound like any other, so this
    binds only the SINK: who may write, what shape the rows must have, and
    whether the statement is inside the row cap.
    """
    from opteryx.connectors import connector_factory
    from opteryx.connectors.capabilities import Writable
    from opteryx.exceptions import InvalidInternalStateError
    from opteryx.exceptions import ReadOnlyConnectorError
    from opteryx.exceptions import UnsupportedSyntaxError
    from opteryx.managers.permissions import can_perform_action
    from opteryx.planner.logical_planner.merge_desugar import MERGE_ACTION_COLUMN
    from opteryx.planner.logical_planner.merge_desugar import MERGE_FILE_COLUMN
    from opteryx.planner.logical_planner.merge_desugar import MERGE_ORDINAL_COLUMN
    from opteryx.planner.logical_planner.merge_desugar import MERGE_EMBEDDING_TEXT_COLUMN

    node.connector = connector_factory(node.relation_name, telemetry=context.telemetry)
    if not isinstance(node.connector, Writable):
        raise ReadOnlyConnectorError(
            f"connector for {node.relation_name} does not support MERGE"
        )

    # The receipt, as for INSERT. The target is a Scan in the desugared SELECT,
    # so it records itself at the version that was matched against - which is
    # exactly what re-deriving a MERGE needs.
    node.read_sources = _read_sources(self, context)
    node.produced_by = _produced_by(node)

    # Bind-time capture, as visit_insert does: the sink reads it from its own
    # parameters rather than touching session variables mid-execution.
    node.write_coalesce_rows = context.execution_context.variables["write_coalesce_rows"]

    # MERGE both deletes and appends, so it needs the same authority as any
    # other write to the relation - no more, and no less.
    if not can_perform_action(context.execution_context, node.relation_name, action="WRITE"):
        raise PermissionError(
            f"User does not have permission to merge into {node.relation_name}"
        )

    # A MERGE's INSERT arm (and an UPDATE's rewritten rows) copies source data
    # into the target just as durably as INSERT ... SELECT does - see
    # _enforce_egress on why covering only some write paths is not a boundary.
    # UPDATE and DELETE desugar to this node, so this one call covers all three.
    _enforce_egress(self, node, context)

    # `statement_name` is set by every builder that produces this node
    # (plan_merge, plan_update, plan_delete). None means a fourth builder
    # appeared without setting it, which would put the word "None" in a user's
    # error - fail on the invariant instead of papering over it.
    if not node.statement_name:
        raise InvalidInternalStateError(
            "visit_merge: the merge sink node does not name its statement"
        )
    # Refused before any manifest is read. Writing to a view would either be
    # discarded by the next REFRESH or survive and leave the view disagreeing
    # with its own definition - see _reject_materialized_view_target.
    _reject_materialized_view_target(node, f"**{node.statement_name}**")

    # Read the target's schema through the connector-agnostic table engine, as
    # visit_insert does — the gateway connector has no schema of its own.
    table = node.connector.table_engine(node.relation_name, telemetry=context.telemetry)
    target_schema, _target_manifest = table.get_dataset_metadata()
    node.target_schema = target_schema
    # The embedding column: merge_desugar projects each rewritten row's old vector and,
    # after the control columns, its old text; the sink carries the one where the other
    # is unchanged and embeds the rest. A DELETE appends no row: no embedder needed.
    node.embedding_fill = _embedding_fill(
        node, target_schema, context, embeds=bool(node.target_column_names)
    )
    # The ordered data-file list the sink maps `$merge_file` through. It IS the
    # target scan's own list (ScanStep.row_identity_files, recorded when the scan was
    # bound, before pruning) - not a second read of the manifest. A second read could
    # meet a commit that landed in between, and the scan's pruned list numbers its
    # files differently: either way the index addresses the wrong file and the
    # statement deletes rows it never matched.
    # It is unset only when the bind read no manifest (a schema-only bind), where nothing
    # executes and the empty list is never indexed.
    target_scan = _target_row_identity_scan(self.graph, node.relation_name)
    node.file_paths = target_scan.row_identity_files or ()
    # The commit is refused if rows changed since THIS snapshot, not since the commit began.
    node.baseline_snapshot_id = target_scan.connector.snapshot_id
    node.baseline_schema_id = target_scan.connector.schema_id
    node.columns = []  # binder convention; MERGE produces no output columns

    # ---- output shape -----------------------------------------------------
    # `plan_merge` built the projection as the target's columns in schema order
    # followed by the three control columns, so the sink can split by position
    # rather than by name. Verify that here: a drift between the desugar and the
    # sink would write the right values into the wrong columns.
    feeder = self.graph[node.source_tail_id]
    if not feeder.columns:
        raise InvalidInternalStateError("visit_merge: source feeder has no bound columns")

    # `column.alias` is the output name — the same field ExitNode derives its
    # `final_names` from. NOT `schema_column.name`, which on a computed column
    # is the rendered expression text rather than anything the desugar chose.
    produced = [c.alias for c in feeder.columns]
    expected = list(node.target_column_names) + [
        MERGE_ACTION_COLUMN,
        MERGE_FILE_COLUMN,
        MERGE_ORDINAL_COLUMN,
    ]
    if node.embedding_fill is not None and node.target_column_names:
        expected.append(MERGE_EMBEDDING_TEXT_COLUMN)
    if produced != expected:
        raise InvalidInternalStateError(
            "visit_merge: merge projection does not match the target's columns "
            f"(produced {produced}, expected {expected})"
        )

    target_by_name = {c.name: c for c in target_schema.columns}
    for index, column_name in enumerate(node.target_column_names):
        target_column = target_by_name.get(column_name)
        if target_column is None:  # pragma: no cover - names come from the schema
            raise InvalidInternalStateError(
                f"visit_merge: target has no column {column_name}"
            )
        produced_category = feeder.columns[index].schema_column.category
        if not _types_compatible(produced_category, target_column.category):
            raise UnsupportedSyntaxError(
                f"**MERGE INTO** type mismatch on column '{column_name}': "
                f"{produced_category} is not compatible with target "
                f"{target_column.category}"
            )

    # Both arms (and UPDATE, which desugars here) write the DECLARED types; the
    # three control columns after the target's are left as they are.
    _conform_written_columns(
        feeder,
        [target_by_name[name].column_type for name in node.target_column_names],
        context.plan_context,
    )

    return node, context


def _bind_grant_administration(node: PlanStep, context: BindingContext, action: str) -> PlanStep:
    """Shared binding for GRANT, REVOKE and SHOW GRANTS ON.

    The bind-time gate is the same question the capability's apply/list path
    asks again authoritatively at execution — asked here too so a pre-flight
    bind (the jobs API checks permissions before queueing) refuses a statement
    the caller could never run, instead of queueing it to fail later. Both
    reads go to the one registered capability, so they cannot disagree.

    No connector is bound: nothing here reads or writes data, and whether the
    named object exists is the policy service's caller-side concern (see
    opteryx-access grants.py — deliberately not a permissions question).

    The execution context is stashed on the node because the apply happens at
    EXECUTION time, where the operator has no BindingContext — the capability
    needs the acting identity to hold the authority check, the no-self-service
    rule, and the audit record to.
    """
    from opteryx.managers.permissions import can_perform_action
    from opteryx.managers.permissions import can_perform_workspace_action

    if node.object_kind == "workspace":
        # A bare workspace name is not a relation — `can_perform_action` reads
        # a dotless name as a local table and short-circuits, so the
        # workspace-level check is its own gate, exactly as ALTER WORKSPACE's.
        permitted = can_perform_workspace_action(
            context.execution_context, node.object_name, action=action
        )
    else:
        permitted = can_perform_action(
            context.execution_context, node.object_name, action=action
        )
    if not permitted:
        raise PermissionError(
            f"User does not have permission to administer grants on "
            f"{node.object_kind} {node.object_name} (owner required)"
        )

    node.execution_context = context.execution_context
    node.columns = []
    return node


def visit_grant_access(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """Bind GRANT <role> ON <kind> <object> TO USER <user>. Owner-gated."""
    return _bind_grant_administration(node, context, "GRANT"), context


def visit_revoke_access(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """Bind REVOKE <role> ON <kind> <object> FROM USER <user>. Owner-gated."""
    return _bind_grant_administration(node, context, "REVOKE"), context


def visit_show_grants_on(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """Bind SHOW GRANTS ON <kind> <object>.

    Gated at GRANT — the same authority a mutation needs, deliberately: who
    may see the grants on an object is who may change them (architect ruling
    2026-08-27). A weaker read-tier gate would let a reader enumerate who else
    holds what.
    """
    return _bind_grant_administration(node, context, "GRANT"), context


def visit_service_account(self, node: PlanStep, context: BindingContext) -> Tuple[PlanStep, BindingContext]:
    """Bind a service-account statement.

    Nothing to resolve and no gate here: a service account is not a relation
    and no workspace policy covers it. Who may create one, manage one, or see
    one is the identity service's rule, held by the registered capability at
    execution - asking the permissions capability here would answer a question
    about data for a statement that touches none. The execution context is
    stashed because the capability needs the acting identity and the operator
    has no BindingContext.
    """
    node.execution_context = context.execution_context
    node.columns = []
    return node, context


def visit_show_effective_grants_on(
    self, node: PlanStep, context: BindingContext
) -> Tuple[PlanStep, BindingContext]:
    """Bind SHOW EFFECTIVE GRANTS ON <kind> <object>.

    Identically gated to SHOW GRANTS ON, and not weakened because it reports
    MORE: it names every principal who can reach the object, which is strictly
    more of the thing the owner gate exists to protect.
    """
    return _bind_grant_administration(node, context, "GRANT"), context
