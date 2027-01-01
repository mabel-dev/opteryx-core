"""Helpers for exporting SQL clause and statement capabilities."""

from __future__ import annotations

import json
from collections import OrderedDict
from pathlib import Path
from typing import Any

CLAUSE_DEFINITIONS = {
    "alter_table": {
        "canonical_name": "ALTER TABLE",
        "planner_entry": "plan_alter_table",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "ALTER TABLE [IF EXISTS] table_name ADD COLUMN [IF NOT EXISTS] column_name data_type [DEFAULT literal]",
            "ALTER TABLE [IF EXISTS] table_name DROP COLUMN [IF EXISTS] column_name",
            "ALTER TABLE [IF EXISTS] table_name RENAME COLUMN column_name TO new_column_name",
            "ALTER TABLE [IF EXISTS] table_name ALTER COLUMN column_name TYPE data_type",
            "ALTER TABLE [IF EXISTS] table_name CLUSTER BY (column, ...)",
            "ALTER TABLE [IF EXISTS] table_name RENAME TO new_table_name",
            "ALTER TABLE [IF EXISTS] table_name CREATE TAG tag_name [AS OF VERSION snapshot_id | CURRENT | PREVIOUS]",
            "ALTER TABLE [IF EXISTS] table_name DROP TAG tag_name",
            "ALTER TABLE [IF EXISTS] table_name ADD CONSTRAINT constraint_name FOREIGN KEY (column) REFERENCES table_name (column) NOT ENFORCED",
            "ALTER TABLE [IF EXISTS] table_name ADD CONSTRAINT constraint_name UNIQUE (column) NOT ENFORCED",
            "ALTER TABLE [IF EXISTS] table_name DROP CONSTRAINT [IF EXISTS] constraint_name",
        ],
        "summary": (
            "Change a table's columns, its clustering columns, its name, the "
            "tags naming its snapshots, or the relationships declared on it."
        ),
        "documentation": (
            "ADD/DROP/RENAME COLUMN and ALTER COLUMN ... TYPE change the table's "
            "shape, rewriting each data file's footer and copying the columns they "
            "do not touch byte-for-byte. ADD COLUMN ... DEFAULT fills the rows that "
            "already exist with a literal; it is a backfill value, not stored state "
            "a later INSERT consults. ALTER COLUMN ... TYPE only widens within a "
            "type family. CLUSTER BY records the columns a catalog-backed table is "
            "sorted by, in priority order. RENAME TO renames the relation and may "
            "move it between collections. CREATE TAG binds a name to one snapshot "
            "and holds that snapshot - and every file it references - from "
            "expiry until the tag is dropped; the version defaults to CURRENT, "
            "the name may be quoted or bare and folds to lowercase, and the "
            "storage a tag pins is charged. DROP TAG releases it, which returns "
            "the snapshot to the ordinary retention rules at once. ADD CONSTRAINT "
            "records an informational foreign key: a declaration that one column holds "
            "values corresponding to another, which nothing enforces and nothing plans "
            "from. DROP CONSTRAINT removes one by name."
        ),
        "notes": (
            "One operation per statement. CLUSTER BY takes column names, not "
            "expressions. RENAME TO cannot cross workspaces. DROP COLUMN takes one "
            "column and rejects CASCADE/RESTRICT. ADD COLUMN accepts only a literal "
            "DEFAULT, and rejects FIRST/AFTER - a new column is always appended. "
            "The two guards are independent: IF EXISTS on the ALTER makes a missing "
            "TABLE a no-op, IF NOT EXISTS on ADD COLUMN (and IF EXISTS on DROP "
            "COLUMN) makes an already-settled COLUMN a no-op, which is what makes a "
            "migration script re-runnable. "
            "ALTER COLUMN ... TYPE rejects narrowing, integer-to-float, "
            "cross-family changes, no-ops and USING. SET DEFAULT, DROP DEFAULT and SET "
            "NOT NULL are rejected at plan time - the engine enforces no constraints, so "
            "accepting them would imply behaviour it does not have. ADD CONSTRAINT admits "
            "two forms on that same reasoning: 'FOREIGN KEY (column) REFERENCES "
            "table (column) NOT ENFORCED' and 'UNIQUE (column) NOT ENFORCED', which say on "
            "their face that nothing is checked and so imply nothing. The first records that "
            "two columns hold corresponding values and the second that a column holds no "
            "value twice, for tooling and discovery; a write that breaks one still "
            "succeeds, and the engine never uses either to plan or rewrite a "
            "query. A foreign key on a column with a unique key is listed as one_to_one, "
            "and any other as many_to_one. NOT ENFORCED is never defaulted - a bare FOREIGN "
            "KEY or UNIQUE is an enforcing one and stays rejected, as do PRIMARY KEY and "
            "CHECK, along with ON "
            "DELETE/ON UPDATE/MATCH, DEFERRABLE and NOT VALID. The constraint must be "
            "named (DROP CONSTRAINT has no other handle) and takes one column, on each "
            "side of a foreign key. A column with either on it cannot be dropped, and a "
            "renamed one keeps them. DROP CONSTRAINT removes it by name and rejects CASCADE/RESTRICT."
        ),
    },
    "alter_view": {
        "canonical_name": "ALTER VIEW",
        "planner_entry": "plan_alter_view",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["ALTER VIEW view_name AS query"],
        "summary": "Alter a view definition.",
        "documentation": "The logical planner stores the replacement query and view metadata.",
        "notes": "Supports optional column lists.",
    },
    "alter_workspace": {
        "canonical_name": "ALTER WORKSPACE",
        "planner_entry": "plan_alter_workspace",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "ALTER WORKSPACE workspace SET property TO value",
            "ALTER WORKSPACE source SET SECURE object TO workspace [, workspace ...]",
            "ALTER WORKSPACE source DROP SECURE object",
        ],
        "summary": "Set a protection property on a workspace itself, or sanction one object's copy out of it.",
        "documentation": (
            "Sets one of the properties in WORKSPACE_PROPERTIES on the workspace's catalog "
            "entry. Two are protections and both default to ON: deletion_protection refuses "
            "deletion of the workspace, egress_protection refuses automated copies of its "
            "data into another workspace. `listed` also defaults to ON and is NOT a "
            "protection: turning it off keeps the workspace out of dataset listings - the "
            "OData service document, and so every catalog tree drawn from it - without "
            "changing who may read anything in it. An unlisted workspace is still queryable "
            "by name, still in information_schema, and still named in provenance; it is for "
            "a library namespace whose contents would otherwise sit in every account's "
            "catalog forever. `writes` defaults to OFF and applies only to a workspace "
            "connected to an Iceberg catalog: while it is off every statement that would "
            "change that catalog is refused at plan time, before its query runs. "
            "Values are ON/OFF (TRUE/FALSE accepted). "
            "SET SECURE is the narrow exemption from egress_protection: it sanctions ONE "
            "fully-qualified task or materialized view to copy the source workspace's data "
            "into the named destination workspaces, leaving the lock on for everything else; "
            "DROP SECURE withdraws it. Both SECURE forms are synthesized by pre-parse rather "
            "than rewritten to ALTER FUNCTION, and the record lives on the SOURCE workspace."
        ),
        "notes": (
            "Names a workspace, never a relation within one; a qualified name is rejected. "
            "An unrecognised property name is rejected at plan time, and so is `writes` on a "
            "workspace that is not connected to an Iceberg catalog. Requires a connector "
            "with a catalog to store the property in. SECURE: the object must be fully "
            "qualified, destinations are workspace names, the source cannot be its own "
            "destination, and the sanction applies only to the object named - a hand-typed "
            "copy names no object and is never exempt."
        ),
    },
    "alter_materialized_view_owner": {
        "canonical_name": "ALTER MATERIALIZED VIEW ... OWNER TO",
        "planner_entry": "plan_alter_materialized_view_owner",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["ALTER MATERIALIZED VIEW view_name OWNER TO principal"],
        "summary": "Change who owns a materialized view.",
        "documentation": (
            "Synthesized by the planner's pre-parse interception (no native sqlparser "
            "grammar). Nothing is read and nothing is written but one field on the view's "
            "record, so it gets its own node, its own binder visitor, and its own "
            "permission check - unlike REFRESH, this does not desugar into a CTAS."
        ),
        "notes": (
            "Distinct from AlterMaterializedViewSuspended, which starts/stops refresh "
            "rather than reassigning ownership."
        ),
    },
    "alter_materialized_view_suspended": {
        "canonical_name": "ALTER MATERIALIZED VIEW ... SUSPEND / RESUME",
        "planner_entry": "plan_alter_materialized_view_suspended",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "ALTER MATERIALIZED VIEW view_name SUSPEND",
            "ALTER MATERIALIZED VIEW view_name RESUME",
        ],
        "summary": "Suspend or resume a materialized view's automatic refresh.",
        "documentation": (
            "Suspends automatic refresh without removing the machinery that performs it. "
            "Dropping the view's triggers was previously the only way to stop it "
            "refreshing, and left no way to tell 'deliberately off' from 'quietly broken'."
        ),
        "notes": "Synthesized by the planner's pre-parse interception (no native sqlparser grammar).",
    },
    "alter_service_account": {
        "canonical_name": "ALTER SERVICE ACCOUNT",
        "planner_entry": "plan_service_account",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "ALTER SERVICE ACCOUNT account_name ADD FEDERATED CREDENTIAL PROVIDER 'provider' SUBJECT 'subject' [LABEL 'label'] [WITH (key = 'value', ...)]",
            "ALTER SERVICE ACCOUNT account_name DROP CREDENTIAL 'credential_id'",
        ],
        "summary": "Add or remove a credential on a service account.",
        "documentation": (
            "ADD FEDERATED CREDENTIAL trusts a workload identity: a GitHub Actions "
            "workflow or a Google service account exchanges the token its platform "
            "mints for an Opteryx token as this account, with no stored secret. "
            "PROVIDER 'github' takes a numeric repository id as SUBJECT, 'github-org' "
            "a numeric organization id (the repository_owner_id claim), 'google' the "
            "service account's numeric sub. LABEL is a readable name, never matched. "
            "WITH pins claims exactly: ref, job_workflow_ref and environment for GitHub, "
            "email for Google. Two spellings are translated: branch = 'main' is "
            "ref = 'refs/heads/main', and workflow = '<owner>/<repo>/<path>@main' is "
            "job_workflow_ref = '<owner>/<repo>/<path>@refs/heads/main' (a full "
            "@refs/... is kept). They are different claims: on a reusable workflow, "
            "workflow pins the called file, branch the calling repository's ref - "
            "which for a pull request is refs/pull/<n>/merge. Returns the new "
            "credential_id. DROP CREDENTIAL revokes one credential, federated or "
            "PAT, by the id SHOW CREDENTIALS FOR SERVICE ACCOUNT lists."
        ),
        "notes": (
            "Available only where the deployment registers a service-accounts "
            "capability (opteryx.register_service_accounts_capability); embedded and "
            "CLI sessions refuse the statement. On the Opteryx platform jobs.opteryx "
            "performs it at submission with the caller's own credentials against "
            "authenticate.opteryx.app, which holds every rule: the account is created "
            "on the caller's billing account (none is refused), and only its creator "
            "or a billing admin may manage it or its credentials."
            " A workflow without @<branch>, branch with a full ref, branch or "
            "workflow on a non-GitHub credential, and a translated key beside the "
            "claim it translates to are refused at planning. Creating PATs is not "
            "offered: a secret would land in a query result."
        ),
    },
    "alter_task": {
        "canonical_name": "ALTER TASK ... AS",
        "planner_entry": "plan_alter_task",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["ALTER TASK task_name AS statement"],
        "summary": "Redefine what a task runs, and nothing else.",
        "documentation": (
            "Synthesized by the planner's pre-parse interception (no native sqlparser "
            "grammar). Narrow by design: it redefines the task's statement only, and takes "
            "no ON table clause - it cannot repoint or create the trigger that fires the "
            "task. CREATE OR REPLACE TASK resets a schedule trigger's next-due instant on "
            "every registration, even one that only changes the SQL body; a statement that "
            "cannot see the trigger at all cannot reset a clock it never touches, which is "
            "the reason this form exists rather than sending every SQL-only edit through "
            "CREATE OR REPLACE TASK."
        ),
        "notes": (
            "Unlike CREATE OR REPLACE TASK, this does not create: a name that is not "
            "already a task is refused, not silently registered. Who a task runs as, and "
            "whether it runs, still belong to the trigger: ALTER TRIGGER ... OWNER TO, "
            "... SUSPEND/RESUME, ... SET MINIMUM INTERVAL TO."
        ),
    },
    "alter_trigger_minimum_interval": {
        "canonical_name": "ALTER TRIGGER ... SET MINIMUM INTERVAL TO",
        "planner_entry": "plan_alter_trigger_minimum_interval",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "ALTER TRIGGER trigger_name ON table_name SET MINIMUM INTERVAL TO n [SECONDS|MINUTES]"
        ],
        "summary": "Set the floor between two firings of a trigger.",
        "documentation": (
            "Synthesized by the planner's pre-parse interception (no native sqlparser "
            "grammar). A trigger fires at most once per interval: the first commit in a "
            "burst fires, and a commit inside the interval after it is recorded on the "
            "trigger as throttled and enqueues nothing. New triggers get 120 seconds; "
            "this is how an existing trigger acquires a floor, and TO 0 removes one."
        ),
        "notes": (
            "The value is a literal whole number, not a placeholder. SECONDS is the "
            "default unit; MINUTES is converted to seconds. Spelled MINIMUM in full. "
            "Requires AUTOMATE on the table, as SUSPEND does."
        ),
    },
    "alter_trigger_owner": {
        "canonical_name": "ALTER TRIGGER ... OWNER TO",
        "planner_entry": "plan_alter_trigger_owner",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "ALTER TRIGGER trigger_name ON table_name OWNER TO principal",
            "ALTER TRIGGER trigger_name ON table_name OWNER TO CURRENT_USER",
        ],
        "summary": "Change the identity a trigger's unattended runs carry.",
        "documentation": (
            "Synthesized by the planner's pre-parse interception (no native sqlparser "
            "grammar). A trigger pins the identity an unattended run carries on creation "
            "and keeps it across a CREATE OR REPLACE; this is the only way to move it. "
            "Requires AUTOMATE on the table (the same tier trigger creation takes) and that "
            "the new owner can be billed for the work it authorizes."
        ),
        "notes": "CURRENT_USER resolves to the session identity at bind time.",
    },
    "alter_trigger_suspended": {
        "canonical_name": "ALTER TRIGGER ... SUSPEND / RESUME",
        "planner_entry": "plan_alter_trigger_suspended",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "ALTER TRIGGER trigger_name ON table_name SUSPEND",
            "ALTER TRIGGER trigger_name ON table_name RESUME",
        ],
        "summary": "Pause or resume a trigger's unattended firing.",
        "documentation": (
            "Synthesized by the planner's pre-parse interception (no native sqlparser "
            "grammar). Suspends firing without removing the trigger, which is what makes "
            "'deliberately off' distinguishable from 'quietly broken' - the same reasoning "
            "as ALTER MATERIALIZED VIEW SUSPEND, on the trigger rather than the view."
        ),
        "notes": "Requires AUTOMATE on the table.",
    },
    "refresh_materialized_view": {
        "canonical_name": "REFRESH MATERIALIZED VIEW",
        "planner_entry": "plan_refresh_materialized_view",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["REFRESH MATERIALIZED VIEW view_name"],
        "summary": "Rebuild a materialized view from its defining SELECT.",
        "documentation": (
            "Re-runs the view's current definition and replaces its contents, reusing the "
            "CREATE OR REPLACE TABLE AS write path so the swap is atomic. Views also refresh "
            "automatically when a source table takes a user write; this statement is for "
            "rebuilding after a failed refresh or a redefinition."
        ),
        "notes": (
            "Takes no options. Refused if the target is not a materialized view. A "
            "materialized view is not a table: CTAS, INSERT, TRUNCATE and ALTER TABLE are "
            "all refused against one."
        ),
    },
    "analyze_table": {
        "canonical_name": "ANALYZE TABLE",
        "planner_entry": "plan_analyze_query",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["ANALYZE TABLE table_name"],
        "summary": "Collect table statistics.",
        "documentation": "Requires the TABLE keyword and a table name.",
        "notes": "ANALYZE without TABLE is rejected.",
    },
    "comment_on": {
        "canonical_name": "COMMENT ON",
        "planner_entry": "plan_comment",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "COMMENT ON TABLE object_name IS 'comment'",
            "COMMENT ON VIEW object_name IS 'comment'",
        ],
        "summary": "Add or update object comments.",
        "documentation": (
            "TABLE and VIEW are the only object types Opteryx has anything to "
            "comment on. Every other CommentObject sqlparser accepts - COLUMN, "
            "EXTENSION, and the rest - parses and is then turned away by name in "
            "plan_comment."
        ),
        "notes": (
            "Supports IF EXISTS. An EXTENSION form was listed here while the SQL "
            "rewriter normalized TABLE and VIEW to EXTENSION before parsing; "
            "sqlparser gained CommentObject::Table and ::View, the rewrite was "
            "deleted, and the planner now rejects EXTENSION outright."
        ),
    },
    "comment_on_service_account": {
        "canonical_name": "COMMENT ON SERVICE ACCOUNT",
        "planner_entry": "plan_service_account",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "COMMENT ON SERVICE ACCOUNT account_name IS 'comment'",
            "COMMENT ON SERVICE ACCOUNT account_name IS NULL",
        ],
        "summary": "Set or clear a service account's description.",
        "documentation": (
            "Replaces the description; IS NULL clears it. Any member of the "
            "account's billing account may change it: it grants nothing."
        ),
        "notes": (
            "Available only where the deployment registers a service-accounts "
            "capability (opteryx.register_service_accounts_capability); embedded and "
            "CLI sessions refuse the statement. On the Opteryx platform jobs.opteryx "
            "performs it at submission with the caller's own credentials against "
            "authenticate.opteryx.app, which holds every rule: the account is created "
            "on the caller's billing account (none is refused), and only its creator "
            "or a billing admin may manage it or its credentials."
        ),
    },
    "create_collection": {
        "canonical_name": "CREATE COLLECTION",
        "planner_entry": "plan_create_collection",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["CREATE COLLECTION [IF NOT EXISTS] workspace.collection"],
        "summary": "Create a collection inside a workspace.",
        "documentation": (
            "The SQL rewriter turns this into CREATE SCHEMA, which the parser has a "
            "grammar for; CREATE SCHEMA spelled directly lands on the same builder."
        ),
        "notes": (
            "The name is always two parts, workspace.collection; a bare or three-part "
            "name is rejected at plan time. Creating a collection is optional - one "
            "comes into existence with the first relation placed in it."
        ),
    },
    "create_embedding_index": {
        "canonical_name": "CREATE EMBEDDING INDEX",
        "planner_entry": "plan_alter_table",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "CREATE EMBEDDING INDEX index_name ON table_name (column_name)",
        ],
        "summary": "Index a text column so it can be searched by meaning.",
        "documentation": (
            "Adds an invisible column called index_name holding an embedding of each row's "
            "text, left out of SELECT * and filled as rows are written. Search it with MATCH ... AGAINST."
        ),
        "notes": (
            "Requires ALTER on the table. The column must be VARCHAR or NVARCHAR. A table has "
            "one embedding index, and a column has one search index, of either type. The index "
            "keeps the embedder it was created with. Rows written before the index are not "
            "embedded until their text is written again; OPTIMIZE TABLE does not embed them. "
            "There is no IF NOT EXISTS."
        ),
    },
    "create_materialized_view": {
        "canonical_name": "CREATE MATERIALIZED VIEW",
        "planner_entry": "plan_create_view",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["CREATE [OR REPLACE] MATERIALIZED VIEW view_name AS query"],
        "summary": "Create a self-refreshing materialized view.",
        "documentation": (
            "Planned as CTAS plus registration: the query runs now and its result is "
            "written as a backing table, and refresh triggers are registered on every "
            "source table so commits to them re-run the query."
        ),
        "notes": (
            "IF NOT EXISTS and explicit column lists are rejected; use CREATE OR "
            "REPLACE, and name columns with AS in the SELECT."
        ),
    },
    "create_secret": {
        "canonical_name": "CREATE SECRET",
        # Classified by the engine but never planned or executed by it: jobs.opteryx
        # performs it at submission so the value never reaches a job document, the
        # worker or a plan (jobs.opteryx docs/design/secrets.md §2.2).
        "planner_entry": None,
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "CREATE [OR REPLACE] SECRET [IF NOT EXISTS] secret_name IN workspace (TYPE 'secret_type', option value, ...)",
        ],
        "summary": "Store a write-only credential in a workspace.",
        "documentation": (
            "Recognised by the aside parser. Types: gcs_service_account (KEY, SCOPE), "
            "aws_access_key (ACCESS_KEY_ID, SECRET_ACCESS_KEY, optional SESSION_TOKEN and "
            "REGION, SCOPE) and http_endpoint (URL, optional HEADER_AUTHORIZATION, "
            "HEADER_X_API_KEY, HEADER_X_AUTH_TOKEN). Each value is a :name parameter or a "
            "string literal; a literal is lifted out of the statement before it is stored "
            "or logged. Use the secret with READ_PARQUET / READ_JSONL / READ_CSV / READ_AVRO / READ_ORC "
            "/ READ_VORTEX credentials => 'workspace.secret_name'."
        ),
        "notes": (
            "Write-only: no statement returns a value. Requires ALTER on the whole "
            "workspace. SCOPE is a prefix on a bucket boundary, not a glob. OR REPLACE and "
            "IF NOT EXISTS are alternatives, never combined. Must be the only statement "
            "in its request."
        ),
    },
    "create_service_account": {
        "canonical_name": "CREATE SERVICE ACCOUNT",
        "planner_entry": "plan_service_account",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "CREATE SERVICE ACCOUNT [IF NOT EXISTS] account_name [COMMENT 'description']",
        ],
        "summary": "Create a machine identity on the caller's billing account.",
        "documentation": (
            "Creates a service account: a principal that GRANT ... TO USER can name and "
            "that a federated credential can authenticate as. The name is one "
            "identifier - shared with every other account, first-come, "
            "case-insensitive, 4-64 characters starting with a letter - and is stored "
            "lowercase. IF NOT EXISTS succeeds quietly only when the account already "
            "exists on the caller's own billing account; a name held elsewhere is "
            "still refused. Returns client_id and status (created or exists)."
        ),
        "notes": (
            "Available only where the deployment registers a service-accounts "
            "capability (opteryx.register_service_accounts_capability); embedded and "
            "CLI sessions refuse the statement. On the Opteryx platform jobs.opteryx "
            "performs it at submission with the caller's own credentials against "
            "authenticate.opteryx.app, which holds every rule: the account is created "
            "on the caller's billing account (none is refused), and only its creator "
            "or a billing admin may manage it or its credentials."
        ),
    },
    "create_table": {
        "canonical_name": "CREATE TABLE",
        "planner_entry": "plan_create_table",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "CREATE TABLE [IF NOT EXISTS] table_name (column_name column_type [NOT NULL] [CONSTRAINT constraint_name {REFERENCES table_name (column) | UNIQUE} NOT ENFORCED], ...)",
            "CREATE TABLE [IF NOT EXISTS] table_name (column_name column_type, ..., CONSTRAINT constraint_name {FOREIGN KEY (column) REFERENCES table_name (column) | UNIQUE (column)} NOT ENFORCED)",
            "CREATE [OR REPLACE] TABLE table_name AS query",
        ],
        "summary": "Create a table, optionally from a query result.",
        "documentation": (
            "The explicit-column form builds a RelationSchema, resolving each declared "
            "type exactly as a CAST target resolves, and records any declared "
            "constraints once the relation exists. The AS query form (CTAS) plans the "
            "SELECT and attaches an Insert sink, deriving the target schema at bind time."
        ),
        "notes": (
            "OR REPLACE applies to the CTAS form only. EXTERNAL, TEMPORARY, TRANSIENT, "
            "VOLATILE and ICEBERG are rejected, as is a column list on a CTAS. A column "
            "declares a name, a type, nullability and informational foreign and unique keys "
            "and nothing else: DEFAULT, PRIMARY KEY, CHECK, COLLATE and a column "
            "COMMENT are each refused by name - they parse, and none of them has anywhere "
            "to be stored. A CONSTRAINT takes the same two forms ALTER TABLE ... ADD "
            "CONSTRAINT takes, validated by the same rules and stored in the same place: "
            "named, one column each side, NOT ENFORCED written out, both ends of a foreign "
            "key in one workspace. Both columns are checked and the referenced relation is gated at "
            "READ. The CTAS form cannot carry one - its columns are not known until the "
            "SELECT binds - and clustering has no CREATE TABLE spelling at all, so a table "
            "with a sort order is recreated as a CREATE followed by an ALTER TABLE ... "
            "CLUSTER BY."
        ),
    },
    "create_task": {
        "canonical_name": "CREATE TASK",
        "planner_entry": "plan_create_task",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "CREATE [OR REPLACE] TASK [IF NOT EXISTS] task_name [ON table_name] AS statement"
        ],
        "summary": "Register a statement the platform runs on its own.",
        "documentation": (
            "Synthesized by the planner's pre-parse interception - sqlparser has no TASK "
            "object type at all. A task is stored SQL and carries no identity of its own: "
            "EXECUTE runs it as the invoker, and an unattended run carries the trigger's "
            "pinned owner. ON table_name additionally creates a commit trigger on that "
            "table in the same statement, the way CREATE MATERIALIZED VIEW does; omit it "
            "and the task is defined but nothing fires it, which is what a backfill or a "
            "replay is - EXECUTE by hand, on purpose."
        ),
        "notes": (
            "OR REPLACE and IF NOT EXISTS are alternatives, never combined - the first "
            "always redefines, the second only ever no-ops. The statement is parsed but "
            "not planned at creation time (its :name placeholders bind only at EXECUTE), "
            "so a task that is not valid SQL is refused now, but one that reads or writes "
            "the author does not have grants for is checked on every registration - see "
            "ALTER TASK for redefining the statement without touching the trigger."
        ),
    },
    "create_text_index": {
        "canonical_name": "CREATE TEXT INDEX",
        "planner_entry": "plan_alter_table",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "CREATE TEXT INDEX index_name ON table_name (column_name)",
        ],
        "summary": "Index a text column so its words can be searched.",
        "documentation": (
            "Adds an invisible column called index_name holding each row's words, left out of "
            "SELECT * and filled as rows are written. Search it with MATCH ... AGAINST and rank "
            "with BM25."
        ),
        "notes": (
            "Requires ALTER on the table. The column must be VARCHAR or NVARCHAR, and a column "
            "has one search index, of either type. Only the first 16 characters of a word are "
            "indexed and searched. Rows written before the index are not found until "
            "OPTIMIZE TABLE fills them in. There is no IF NOT EXISTS."
        ),
    },
    "create_trigger": {
        "canonical_name": "CREATE TRIGGER",
        "planner_entry": "plan_create_trigger",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "CREATE [OR REPLACE] TRIGGER [IF NOT EXISTS] trigger_name ON table_name EXECUTE task_name",
            "CREATE [OR REPLACE] TRIGGER [IF NOT EXISTS] trigger_name ON SCHEDULE 'cron' [AT TIME ZONE 'zone'] [OVER table_name] EXECUTE task_name",
            "CREATE [OR REPLACE] TRIGGER [IF NOT EXISTS] trigger_name ON SIGNAL [OVER table_name] EXECUTE task_name",
        ],
        "summary": "Attach a firing condition to a task, or a table's commits.",
        "documentation": (
            "Synthesized by the planner's pre-parse interception - the dialect has no "
            "native sqlparser grammar for trigger statements. A trigger is an event plus "
            "the identity its unattended runs carry. ON table_name fires on a commit to "
            "that table, and the trigger lives under it. ON SCHEDULE and ON SIGNAL have no "
            "source table, so the trigger lives under the TASK it fires instead; OVER "
            "table_name supplies the window such a run has no commit to provide. A task "
            "holds at most one trigger, whatever its kind."
        ),
        "notes": (
            "OR REPLACE and IF NOT EXISTS are alternatives, never combined. OVER and AT "
            "TIME ZONE are rejected on the commit form - a commit supplies its own window "
            "and happens in no time zone. The cron expression takes five whitespace-"
            "separated fields; a malformed one is refused at plan time."
        ),
    },
    "create_view": {
        "canonical_name": "CREATE VIEW",
        "planner_entry": "plan_create_view",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["CREATE [OR REPLACE] VIEW [IF NOT EXISTS] view_name AS query"],
        "summary": "Create a view.",
        "documentation": "The query body is stored for later planning when the view is referenced.",
        "notes": (
            "Supports OR REPLACE and optional column lists. IF NOT EXISTS is a true "
            "idempotent no-op when the view already exists, leaving its stored definition "
            "untouched; OR REPLACE and IF NOT EXISTS are alternatives, never combined."
        ),
    },
    "delete": {
        "canonical_name": "DELETE",
        "planner_entry": "plan_delete",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["DELETE FROM table_name [AS alias] [WHERE predicate]"],
        "summary": "Mark the rows a predicate names as deleted.",
        "documentation": (
            "MERGE INTO with a degenerate source: no join, so every scanned row the "
            "WHERE keeps is acted on. Merge-on-read - each acted-on row's (file, "
            "ordinal) address is marked deleted in one snapshot and no data file is "
            "written at all. The statement projects no payload columns, so the scan "
            "reads only the columns the predicate needs plus the row address. "
            "Omitting WHERE deletes every row. A DELETE that matches nothing "
            "commits nothing rather than writing a snapshot describing no change."
        ),
        "notes": (
            "One relation only: USING, joins and the multi-table `DELETE a, b FROM` "
            "form are rejected. RETURNING, OUTPUT, ORDER BY and LIMIT are rejected - "
            "the statement reports a row count, and there is no ordered or bounded "
            "delete. The target must be a catalog-backed relation, because a row "
            "without a file and ordinal has no address to mark."
        ),
    },
    "distinct": {
        "canonical_name": "DISTINCT",
        "planner_entry": "plan_query",
        "scope": "query_modifier",
        "status": "supported",
        "syntax_forms": ["SELECT DISTINCT ...", "DISTINCT ON (...) ..."],
        "summary": "Deduplicate result rows.",
        "documentation": "Distinct can be pushed down in some planner paths and appears as a logical plan node.",
        "notes": "DISTINCT ON is rendered but may be planner-specific.",
    },
    "drop_collection": {
        "canonical_name": "DROP COLLECTION",
        "planner_entry": "plan_drop",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["DROP COLLECTION [IF EXISTS] workspace.collection"],
        "summary": "Drop an empty collection.",
        "documentation": (
            "The SQL rewriter turns this into DROP SCHEMA; plan_drop routes the Schema "
            "object type to a DropCollection node."
        ),
        "notes": (
            "The collection must already be empty - the drop never cascades. CASCADE, "
            "RESTRICT and PURGE are rejected rather than accepted and ignored."
        ),
    },
    "drop_index": {
        "canonical_name": "DROP INDEX",
        "planner_entry": "plan_alter_table",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "DROP INDEX index_name ON table_name",
            "DROP EMBEDDING INDEX index_name ON table_name",
            "DROP TEXT INDEX index_name ON table_name",
        ],
        "summary": "Drop a search index.",
        "documentation": (
            "Removes the index and its invisible column. The text it was made from is kept."
        ),
        "notes": (
            "Requires ALTER on the table. Naming the type is optional; when it is named, the "
            "index must be of that type. There is no IF EXISTS."
        ),
    },
    "drop_materialized_view": {
        "canonical_name": "DROP MATERIALIZED VIEW",
        "planner_entry": "plan_drop",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["DROP MATERIALIZED VIEW [IF EXISTS] view_name"],
        "summary": "Drop a materialized view.",
        "documentation": (
            "Builds the same DropRelation node as DROP TABLE, flagged so execution "
            "routes to the connector's materialized-view drop, which also removes the "
            "refresh triggers from every source table."
        ),
        "notes": (
            "DROP TABLE against a materialized view is rejected, and this statement "
            "against a plain table is rejected, each pointing at the other."
        ),
    },
    "drop_secret": {
        "canonical_name": "DROP SECRET",
        "planner_entry": "plan_drop_secret",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "DROP SECRET [IF EXISTS] secret_name IN workspace",
            "DROP SECRET [IF EXISTS] secret_name FROM workspace",
        ],
        "summary": "Remove a stored secret from a workspace.",
        "documentation": "Recognised by the aside parser; IN and FROM are both accepted.",
        "notes": (
            "Requires ALTER on the whole workspace. Dropping a secret does not revoke the "
            "credential at its source."
        ),
    },
    "drop_service_account": {
        "canonical_name": "DROP SERVICE ACCOUNT",
        "planner_entry": "plan_service_account",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "DROP SERVICE ACCOUNT [IF EXISTS] account_name",
        ],
        "summary": "Delete a service account and every credential on it.",
        "documentation": (
            "Deletes the account and all its credentials, so nothing can "
            "authenticate as it again. Its grants are NOT removed: they are policies "
            "written against the name, and a new account taking the name would "
            "inherit them. REVOKE them first."
        ),
        "notes": (
            "Available only where the deployment registers a service-accounts "
            "capability (opteryx.register_service_accounts_capability); embedded and "
            "CLI sessions refuse the statement. On the Opteryx platform jobs.opteryx "
            "performs it at submission with the caller's own credentials against "
            "authenticate.opteryx.app, which holds every rule: the account is created "
            "on the caller's billing account (none is refused), and only its creator "
            "or a billing admin may manage it or its credentials."
        ),
    },
    "drop_statistics": {
        "canonical_name": "DROP STATISTICS",
        "planner_entry": "plan_drop_statistics",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "DROP STATISTICS ON table_name",
            "DROP STATISTICS ON table_name FOR COLUMNS column_name, ...",
        ],
        "summary": "Discard collected table statistics.",
        "documentation": (
            "Synthesized by the planner's pre-parse interception (no native sqlparser "
            "grammar). Reuses the ANALYZE logical node / Table Management physical node, "
            "dispatching on action."
        ),
        "notes": (
            "FOR COLUMNS restricts the drop to the named columns; without it every "
            "column's statistics are dropped."
        ),
    },
    "drop_table": {
        "canonical_name": "DROP TABLE",
        "planner_entry": "plan_drop",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["DROP TABLE [IF EXISTS] table_name"],
        "summary": "Drop a table.",
        "documentation": "Supports dropping one or more tables with optional IF EXISTS.",
        "notes": (
            "CASCADE, RESTRICT and PURGE are rejected rather than accepted and ignored."
        ),
    },
    "drop_task": {
        "canonical_name": "DROP TASK",
        "planner_entry": "plan_drop_task",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["DROP TASK [IF EXISTS] task_name"],
        "summary": "Remove a task.",
        "documentation": (
            "Synthesized by the planner's pre-parse interception (no native sqlparser "
            "grammar). A task owns no storage, so dropping one reclaims nothing and there "
            "is nothing for CASCADE or RESTRICT to decide."
        ),
        "notes": (
            "Triggers that fire the task are left alone deliberately: they live on the "
            "datasets that fire them, not on the task, and sweeping other datasets' "
            "records from this statement is how a partial failure leaves a trigger "
            "nobody can see."
        ),
    },
    "drop_trigger": {
        "canonical_name": "DROP TRIGGER",
        "planner_entry": "plan_drop_trigger",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["DROP TRIGGER [IF EXISTS] trigger_name ON table_name"],
        "summary": "Remove a refresh trigger from a table.",
        "documentation": (
            "Synthesized by the planner's pre-parse interception; the dialect has no "
            "native sqlparser grammar for trigger statements."
        ),
        "notes": (
            "The table is required: trigger names are unique only per dataset, and the "
            "table is the permission target. The materialized view stays queryable but "
            "stops refreshing."
        ),
    },
    "drop_view": {
        "canonical_name": "DROP VIEW",
        "planner_entry": "plan_drop_view",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["DROP VIEW [IF EXISTS] view_name"],
        "summary": "Drop a view.",
        "documentation": "Supports dropping one or more views with optional IF EXISTS and CASCADE/RESTRICT flags.",
        "notes": "Only DROP VIEW is accepted by this planner path.",
    },
    "drop_workspace": {
        "canonical_name": "DROP WORKSPACE",
        "planner_entry": "plan_drop_workspace",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["DROP WORKSPACE [IF EXISTS] workspace"],
        "summary": "Drop a workspace.",
        "documentation": (
            "The parser has no WORKSPACE object type, so the SQL rewriter turns this into "
            "DROP FUNCTION - the same trick ALTER WORKSPACE uses via ALTER FUNCTION."
        ),
        "notes": (
            "Names a workspace, never a relation within one; a qualified (dotted) name is "
            "rejected. Subject to the workspace's deletion_protection property, set via "
            "ALTER WORKSPACE."
        ),
    },
    "clone_collection": {
        "canonical_name": "CREATE COLLECTION ... CLONE",
        "planner_entry": "plan_create_collection",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["CREATE COLLECTION collection_name CLONE source_collection"],
        "summary": "Fork every dataset in a collection into a new one, copying no data.",
        "documentation": (
            "The table-level clone applied across a collection, so a set of related "
            "datasets can be forked in one statement rather than one per table. Each "
            "dataset becomes a fork exactly as CREATE TABLE ... CLONE would make it."
        ),
        "notes": (
            "Refused wholesale if any one dataset would be refused - the membership is "
            "read and every target name checked before the first fork is created, "
            "because a half-cloned collection is a state nobody can act on. Views are "
            "not cloned: a view is a query over names, and copying one where those names "
            "mean something else would silently read the wrong data."
        ),
    },
    "clone_table": {
        "canonical_name": "CREATE TABLE ... CLONE",
        "planner_entry": "_plan_clone",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["CREATE TABLE table_name CLONE source_table"],
        "summary": "Create a dataset as a fork of another, copying no data.",
        "documentation": (
            "A fork: the new dataset's first manifest lists the same files the source's "
            "manifest listed, so nothing is read, copied or recomputed and the cost is "
            "the same whether the source holds a megabyte or a terabyte. What lands is "
            "an ordinary dataset - it can be queried, written to, time-travelled and "
            "dropped - and writes to it land in its own storage, never touching the "
            "files it borrowed. The source records that the fork exists and will not "
            "expire the snapshot it rests on."
        ),
        "notes": (
            "Requires READ on the source and CREATE on the target. A fork out of another "
            "workspace is refused while that workspace has egress_protection on, and no "
            "SECURE exemption applies - SECURE sanctions a named task or materialized "
            "view, not a hand-run statement. Cannot be combined with AS SELECT, column "
            "definitions or OR REPLACE: a clone takes the source's schema whole. The "
            "source must be a dataset with a manifest, so a table projected from an "
            "external catalog cannot be cloned - use CREATE TABLE AS SELECT."
        ),
    },
    "resync_table": {
        "canonical_name": "ALTER TABLE ... RESYNC",
        "planner_entry": "plan_resync_relation",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["ALTER TABLE table_name RESYNC [FORCE]"],
        "summary": "Make a fork equal its upstream's current contents again.",
        "documentation": (
            "Replaces a fork's contents with its source's, as they are now, moving no "
            "data - the same borrow the original clone made. Manual only: nothing "
            "resyncs a fork on a schedule, because a fork that refreshed itself would be "
            "a materialized view, which already exists and has different guarantees."
        ),
        "notes": (
            "Refused without FORCE when the fork has commits of its own since it was last "
            "in sync - those are what would be superseded. FORCE discards nothing "
            "physically: the superseded commits stay readable through time travel until "
            "the fork's own retention retires them. Refused when the fork is already up "
            "to date, rather than committing a snapshot that changed nothing."
        ),
    },
    "detach_table": {
        "canonical_name": "ALTER TABLE ... DETACH",
        "planner_entry": "plan_detach_relation",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["ALTER TABLE table_name DETACH"],
        "summary": "Turn a fork into an ordinary dataset by copying what it borrowed.",
        "documentation": (
            "The one fork statement that moves data: every file the fork borrowed is "
            "copied into its own storage, its manifest is rewritten to name the copies, "
            "and the relationship ends. Afterwards it is an ordinary dataset and its "
            "former source owes it nothing - which is what lets that source be renamed "
            "or dropped."
        ),
        "notes": (
            "Only the current snapshot's files are copied. Older snapshots of the fork "
            "keep naming the source's paths and may stop resolving once the source moves "
            "on, which is the trade DETACH makes. The copied files are "
            "stored as the caller's own from then on; the fork was already billed for "
            "its full size, so its storage bill does not change."
        ),
    },
    "explain": {
        "canonical_name": "EXPLAIN",
        "planner_entry": "plan_explain",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["EXPLAIN [ANALYZE] query"],
        "summary": "Explain a query plan.",
        "documentation": "Renders the plan as a tabular operator tree; ANALYZE adds runtime statistics.",
        "notes": "Any FORMAT other than TEXT is refused.",
    },
    "from": {
        "canonical_name": "FROM",
        "planner_entry": "plan_query",
        "scope": "query_clause",
        "status": "supported",
        "syntax_forms": ["FROM relation"],
        "summary": "Select a data source.",
        "documentation": "The planner builds scans, joins, subqueries, and function datasets from FROM sources.",
        "notes": "Implicit cross joins are supported through relation lists.",
    },
    "group_by": {
        "canonical_name": "GROUP BY",
        "planner_entry": "plan_query",
        "scope": "query_clause",
        "status": "supported",
        "syntax_forms": ["GROUP BY expr", "GROUP BY ALL"],
        "summary": "Group rows by expression.",
        "documentation": "Supports the GROUP BY ALL rewrite path via wildcard projection handling.",
        "notes": "The logical planner rewrites wildcard grouping into explicit projection columns.",
    },
    "grant": {
        "canonical_name": "GRANT",
        "planner_entry": "plan_grant_access",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "GRANT READER | WRITER | OWNER ON WORKSPACE workspace_name TO USER user_name",
            "GRANT READER | WRITER | OWNER ON COLLECTION collection_name TO USER user_name",
            "GRANT READER | WRITER | OWNER ON DATASET dataset_name TO USER user_name",
        ],
        "summary": "Grant a role on a workspace, collection, or dataset to a user.",
        "documentation": (
            "Adds exactly one access policy: the named role, on the named object, to "
            "the named user. The object kind asserts the name's shape - a WORKSPACE "
            "is one part, a COLLECTION two, a DATASET three - and a grant at a level "
            "covers everything below it. Roles are ranked (owner > writer > reader). "
            "The caller must hold OWNER covering the object; nobody can grant "
            "themselves access (ask another owner), which is also what stops the "
            "last owner being removed. Granting a role already conferred by an "
            "equal-or-broader policy is refused as redundant; granting onto an "
            "existing policy on the same object is refused - change a grant by "
            "REVOKE then GRANT. Every applied grant is audited."
        ),
        "notes": (
            "Available only where the deployment registers a policy service; "
            "embedded and CLI sessions refuse the statement. Personal spaces and "
            "public cannot be granted on. The principal is always TO USER - roles "
            "and groups are not grantable."
        ),
    },
    "having": {
        "canonical_name": "HAVING",
        "planner_entry": "plan_query",
        "scope": "query_clause",
        "status": "supported",
        "syntax_forms": ["HAVING predicate"],
        "summary": "Filter grouped results.",
        "documentation": "HAVING predicates are preserved in the logical plan and later optimized.",
        "notes": "Aggregate references in HAVING are handled by planner rewrite paths.",
    },
    "insert": {
        "canonical_name": "INSERT",
        "planner_entry": "plan_insert",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "INSERT INTO table_name [(column, ...)] VALUES (value, ...)",
            "INSERT INTO table_name [(column, ...)] SELECT ...",
        ],
        "summary": "Add rows to a table.",
        "documentation": (
            "The VALUES form feeds a VALUES function dataset into an Insert sink; the "
            "SELECT form plans the query and attaches the sink to its Exit node."
        ),
        "notes": (
            "INSERT OVERWRITE is rejected; TRUNCATE the table first. An explicit column "
            "list must name every column in the target relation."
        ),
    },
    "merge": {
        "canonical_name": "MERGE",
        "planner_entry": "plan_merge",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            # Each arm is bracketed as the optional clause it is. Not cosmetic:
            # run together, "THEN DELETE WHEN NOT MATCHED" reads as one
            # contiguous keyword run to anything scanning this for the
            # operations a statement has - which is how the docs' coverage
            # check came to demand a clause that does not exist.
            "MERGE INTO target AS t USING source AS s ON predicate "
            "[WHEN MATCHED [AND predicate] THEN UPDATE SET column = expression, ...] "
            "[WHEN MATCHED [AND predicate] THEN DELETE] "
            "[WHEN NOT MATCHED [AND predicate] THEN INSERT (column, ...) VALUES (expression, ...)]",
        ],
        "summary": "Apply a set of changes to a table in one atomic statement.",
        "documentation": (
            "Desugars to a single LEFT JOIN with the SOURCE on the left, so a row is "
            "matched exactly when the ON condition is true. One CASE chain over the "
            "arm conditions produces both the action code and every output column, so "
            "classification and blending run natively in the projection. Merge-on-read: "
            "a replaced row's old version is marked deleted by its (file, ordinal) "
            "address and its replacement appended, both landing in ONE snapshot. Rows "
            "no arm claims cost nothing - they are not read past the join, not "
            "rewritten, and contribute no delete position."
        ),
        "notes": (
            "Arm order is significant: within each population the first arm whose "
            "condition holds wins. Both relations must be aliased. Multi-column ON "
            "conditions are supported. WHEN NOT MATCHED BY "
            "SOURCE is rejected. The USING side must be a table. A target row matched "
            "by more than one source row raises a cardinality violation before anything "
            "is committed."
        ),
    },
    "limit": {
        "canonical_name": "LIMIT",
        "planner_entry": "plan_query",
        "scope": "query_clause",
        "status": "supported",
        "syntax_forms": ["LIMIT n"],
        "summary": "Limit the number of rows.",
        "documentation": "The planner also carries OFFSET together with LIMIT in limit_clause metadata.",
        "notes": "Used by file-pruning and pushdown optimizers.",
    },
    "offset": {
        "canonical_name": "OFFSET",
        "planner_entry": "plan_query",
        "scope": "query_clause",
        "status": "supported",
        "syntax_forms": ["OFFSET n"],
        "summary": "Skip rows before returning results.",
        "documentation": "OFFSET is parsed as part of the limit clause.",
        "notes": "Usually paired with LIMIT.",
    },
    "optimize_table": {
        "canonical_name": "OPTIMIZE TABLE",
        "planner_entry": "plan_optimize_table",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["OPTIMIZE TABLE table_name"],
        "summary": "Compact a table's data files.",
        "documentation": (
            "The TABLE keyword is required (unlike Databricks, which allows OPTIMIZE "
            "table_name without it), and strategy is auto-detected from the table's "
            "stored CLUSTER BY / sort order, same as the scheduled compaction job."
        ),
        "notes": (
            "ClickHouse's ON CLUSTER/PARTITION/FINAL/DEDUPLICATE and Databricks's "
            "WHERE/ZORDER BY are all parsed by the grammar but rejected at plan time - "
            "there is no equivalent yet."
        ),
    },
    "order_by": {
        "canonical_name": "ORDER BY",
        "planner_entry": "plan_query",
        "scope": "query_clause",
        "status": "supported",
        "syntax_forms": ["ORDER BY expr"],
        "summary": "Sort the result set.",
        "documentation": "The planner rejects literal ORDER BY expressions and supports alias-aware rewriting.",
        "notes": "Order-by columns may be injected before projection.",
    },
    "over": {
        "canonical_name": "OVER",
        "planner_entry": "plan_query",
        # Not a clause of the query - a clause of a projection item, which is why
        # it needs a scope of its own rather than being filed as a query_clause.
        "scope": "expression_clause",
        "status": "supported",
        "syntax_forms": [
            "ranking_function() OVER (ORDER BY expr [ASC|DESC] [, ...])",
            "ranking_function() OVER (PARTITION BY expr [, ...] ORDER BY expr [ASC|DESC] [, ...])",
            "navigation_function(expr [, offset]) OVER ([PARTITION BY expr [, ...]] ORDER BY expr [ASC|DESC] [, ...])",
            "aggregate(expr) OVER ()",
            "aggregate(expr) OVER (PARTITION BY expr [, ...])",
            "aggregate(expr) OVER (ORDER BY expr [ASC|DESC] [, ...])",
            "aggregate(expr) OVER ([PARTITION BY expr [, ...]] ORDER BY expr [ASC|DESC] [, ...] [ROWS|RANGE BETWEEN ...])",
            "window_function(...) OVER window_name",
            "window_function(...) OVER (window_name [ORDER BY expr [ASC|DESC] [, ...]] [ROWS|RANGE BETWEEN ...])",
        ],
        "summary": "Compute a value across a window of rows without collapsing them.",
        "documentation": (
            "OVER turns a call into a window function: it is evaluated over a window "
            "of rows and returns one value per input row, unlike GROUP BY which "
            "collapses them. The two window forms take DIFFERENT window specs. Ranking "
            "functions - ROW_NUMBER, RANK, DENSE_RANK, NTILE, PERCENT_RANK, CUME_DIST "
            "- navigation functions - LAG, LEAD - and value functions - FIRST_VALUE, "
            "LAST_VALUE, NTH_VALUE - REQUIRE an ORDER BY inside OVER (...), take an "
            "optional PARTITION BY, and refuse a frame: they are always computed over "
            "the whole ordered partition. Aggregate windows take an optional PARTITION "
            "BY and accept `OVER ()`; they ALSO accept an ORDER BY, which makes a "
            "running aggregate, and a frame, which makes a moving one - but only for "
            "AVG, COUNT, MAX, MIN and SUM, the five aggregates with a running/framed "
            "implementation. Every other aggregate refuses both. The window functions "
            "themselves, and which aggregates are legal in which aggregate-window "
            "form, are in windows.json. The specification may be written INLINE, as "
            "above, or NAMED once in the statement's WINDOW clause and referenced by "
            "name - `OVER w`, and `OVER (w ORDER BY ...)` to inherit it and extend it. "
            "The two spellings are the same window: the name is resolved into the "
            "specification before the statement is planned, so every rule here applies "
            "to both, and a named and an inline spelling of one specification are "
            "computed once. See the WINDOW clause."
        ),
        "notes": (
            "A frame specification (ROWS/RANGE BETWEEN) is supported on aggregate "
            "windows over AVG, COUNT, MAX, MIN and SUM, and rejected everywhere else - "
            "on every ranking, navigation and value function, and on every other "
            "aggregate. A frame requires an ORDER BY in the same OVER (...); an ORDER "
            "BY with no explicit frame gets the standard's default, RANGE UNBOUNDED "
            "PRECEDING AND CURRENT ROW. GROUPS units are not supported, and a RANGE "
            "frame takes only UNBOUNDED PRECEDING, CURRENT ROW and UNBOUNDED FOLLOWING "
            "- a numeric PRECEDING/FOLLOWING offset needs ROWS. A window function "
            "cannot be "
            "combined with GROUP BY in the same statement, nor with a plain aggregate "
            "beside it (`SELECT COUNT(*), COUNT(*) OVER () FROM t`) - a bare aggregate "
            "is still a group, and the window would be computed over the rows it "
            "collapses. It does not have to be a "
            "whole projection item - it may sit inside a larger expression, as in "
            "`COUNT(*) OVER (PARTITION BY gravity) + 0` or "
            "`mass / SUM(mass) OVER ()`, and the expression around it is computed over "
            "the window's output one row at a time. The exception is an aggregate's "
            "ARGUMENT: `SUM(COUNT(*) OVER ())` is forbidden by the standard and is "
            "rejected, with the reverse remedy of the case above - compute the window "
            "in a subquery and aggregate its result. Windows cannot be nested inside "
            "one another either, in the argument or in the OVER spec - "
            "`SUM(COUNT(*) OVER ()) OVER ()` and "
            "`SUM(mass) OVER (PARTITION BY COUNT(*) OVER ())` are both rejected; chain "
            "them across a subquery instead. It may appear in the SELECT list, in "
            "QUALIFY, or as an ORDER BY sort key - windows are computed before the sort, "
            "and a column used only to sort does not reach the caller. HAVING is rejected "
            "at plan time and always will be: the standard forbids it, because HAVING "
            "filters groups and windows are computed after grouping, so the value does "
            "not exist yet. Filter on a window's output with QUALIFY."
        ),
    },
    "revoke": {
        "canonical_name": "REVOKE",
        "planner_entry": "plan_revoke_access",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "REVOKE READER | WRITER | OWNER ON WORKSPACE workspace_name FROM USER user_name",
            "REVOKE READER | WRITER | OWNER ON COLLECTION collection_name FROM USER user_name",
            "REVOKE READER | WRITER | OWNER ON DATASET dataset_name FROM USER user_name",
        ],
        "summary": "Revoke a granted role on a workspace, collection, or dataset from a user.",
        "documentation": (
            "Deletes exactly one access policy: the one granting exactly this role, "
            "on exactly this object, to this user. Resolution is strictly one-to-one "
            "- access held through a policy at a different level cannot be revoked "
            "by naming something narrower. Revoking READER on a dataset from a user "
            "whose read comes from a workspace-level policy is an error naming that "
            "policy and its level, never a silent no-op and never a narrowing of "
            "the broader grant. The caller must hold OWNER covering the object, and "
            "nobody can revoke their own access. Every applied revoke is audited."
        ),
        "notes": (
            "Available only where the deployment registers a policy service; "
            "embedded and CLI sessions refuse the statement. There is no ALTER for "
            "grants - change a user's role with REVOKE then GRANT."
        ),
    },
    "qualify": {
        "canonical_name": "QUALIFY",
        "planner_entry": "plan_query",
        "scope": "query_clause",
        "status": "supported",
        "syntax_forms": ["QUALIFY predicate"],
        "summary": "Filter rows on the result of a window function.",
        "documentation": (
            "QUALIFY is to window functions what HAVING is to aggregates - it filters "
            "AFTER the windows are computed. Each window function in the predicate is "
            "appended to the projection and computed by the same Window node a selected "
            "window function would use, and the predicate is then re-pointed at that "
            "computed column so the window is evaluated once rather than re-derived. "
            "The appended columns ride through the Project as pass-throughs and the "
            "Exit node prunes them, so they never reach the caller."
        ),
        "notes": (
            "The predicate must contain at least one window function; one that does not "
            "is rejected at plan time - use WHERE to filter plain columns and HAVING to "
            "filter a grouped result. Both window forms are accepted, so "
            "`QUALIFY COUNT(*) OVER () > 5` and "
            "`QUALIFY ROW_NUMBER() OVER (ORDER BY column) <= 3` are both valid. The "
            "window rules themselves are on the OVER clause."
        ),
    },
    "select": {
        "canonical_name": "SELECT",
        "planner_entry": "plan_query",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["SELECT ..."],
        "summary": "Project query results.",
        "documentation": "SELECT drives the main query planning path.",
        "notes": "Supports DISTINCT and set operations via the query planner.",
    },
    "set": {
        "canonical_name": "SET",
        "planner_entry": "plan_set_variable",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["SET variable = value"],
        "summary": "Assign a session variable.",
        "documentation": "The logical planner has a dedicated SET node for variable assignment.",
        "notes": "This is a statement-level capability, not a clause.",
    },
    "show_service_account_credentials": {
        "canonical_name": "SHOW CREDENTIALS",
        "planner_entry": "plan_service_account",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "SHOW CREDENTIALS FOR SERVICE ACCOUNT account_name",
        ],
        "summary": "List a service account's credentials, never their secrets.",
        "documentation": (
            "One row per credential, federated and PAT alike: credential_id, type, "
            "provider, subject, label, constraints (key=value pairs), description, "
            "created_at, expires_at, last_used_at. The credential_id is what DROP "
            "CREDENTIAL takes."
        ),
        "notes": (
            "Available only where the deployment registers a service-accounts "
            "capability (opteryx.register_service_accounts_capability); embedded and "
            "CLI sessions refuse the statement. On the Opteryx platform jobs.opteryx "
            "performs it at submission with the caller's own credentials against "
            "authenticate.opteryx.app, which holds every rule: the account is created "
            "on the caller's billing account (none is refused), and only its creator "
            "or a billing admin may manage it or its credentials."
        ),
    },
    "show_columns": {
        "canonical_name": "SHOW COLUMNS",
        "planner_entry": "plan_show_columns",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["SHOW COLUMNS FROM relation"],
        "summary": "Show table columns.",
        "documentation": "The planner creates SHOW COLUMNS nodes and optionally applies filters.",
        "notes": "Filtering SHOW COLUMNS is currently rejected.",
    },
    "show_create": {
        "canonical_name": "SHOW CREATE",
        "planner_entry": "plan_show_create_query",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "SHOW CREATE TABLE object_name",
            "SHOW CREATE VIEW object_name",
            "SHOW CREATE MATERIALIZED VIEW object_name",
            "SHOW CREATE TASK object_name",
            "SHOW CREATE TRIGGER trigger_name ON table_name",
        ],
        "summary": "Show the DDL that creates an object.",
        "documentation": (
            "One row, naming the object and the statement that creates it. A VIEW, a "
            "MATERIALIZED VIEW and a TASK each kept the statement that defined them, so "
            "showing one returns that statement verbatim rather than a re-printed "
            "normalisation of it. A TABLE kept none - its shape is the catalog's, not a "
            "statement anybody stored - so its DDL is RECONSTRUCTED from the columns, "
            "their nullability, the constraints declared on it and its clustering. The "
            "reconstruction recreates the table's shape and is not the statement that was "
            "typed: a table created by CTAS renders as an explicit-column CREATE TABLE, "
            "because the defining query was never kept. Column types are rendered in the "
            "canonical spelling a CAST target parses from, so precision, timestamp unit and "
            "array element survive the round trip. A TRIGGER kept only its own fields - "
            "target, event and schedule - and none of owner, suspend state or minimum "
            "interval has a CREATE TRIGGER clause of its own (they are exclusively ALTER "
            "TRIGGER forms), so a trigger whose owner or suspend state or interval differs "
            "from what a fresh registration would set renders as the CREATE plus trailing "
            "ALTER TRIGGER statements for each, the way a clustered table's does for "
            "CLUSTER BY."
        ),
        "notes": (
            "A clustered table returns TWO statements - a CREATE TABLE followed by an "
            "ALTER TABLE ... CLUSTER BY - because CREATE TABLE has no CLUSTER BY clause to "
            "carry it. Constraints need no such split: CREATE TABLE takes them. A column "
            "DEFAULT is never rendered, because none is stored - ADD COLUMN ... DEFAULT is "
            "a backfill value, not state a later INSERT consults. A task's ON clause is not "
            "rendered either: it creates a trigger rather than belonging to the task, and "
            "SHOW CREATE TRIGGER / SHOW TRIGGERS FOR show those. MATERIALIZED VIEW, TASK "
            "and TRIGGER are recognised before the parser - sqlparser's ShowCreateObject "
            "has no per-object hook for MATERIALIZED VIEW or TASK at all, and while it does "
            "list a TRIGGER variant, it has no ON table_name clause to go with Opteryx's "
            "per-table trigger scoping, so that form is intercepted too. Naming an object "
            "of the wrong kind is not found rather than answered from whatever holds the "
            "name. FUNCTION, PROCEDURE and EVENT parse and are refused: Opteryx has no such "
            "object to define."
        ),
    },
    "show_grants": {
        "canonical_name": "SHOW GRANTS",
        "planner_entry": "plan_show_variables",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["SHOW GRANTS"],
        "summary": "List the current session's own grants.",
        "documentation": (
            "Reached through the parser's generic SHOW catch-all (ShowVariable, words == "
            '["GRANTS"]) and answered from the $grants internal-only virtual dataset. '
            "One row per grant the session holds - implicit grants first, in the order "
            "they are evaluated - with the pattern, the object level it addresses "
            "(workspace, collection, or dataset), the role, and the actions that role "
            "confers. Reports and confers nothing: the session's policies are issued "
            "at construction. To list who holds what on an object, use SHOW GRANTS ON."
        ),
        "notes": "$grants is INTERNAL_ONLY_DATASETS; SHOW GRANTS is its only surface.",
    },
    "show_grants_on": {
        "canonical_name": "SHOW GRANTS ON",
        "planner_entry": "plan_show_grants_on",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "SHOW GRANTS ON WORKSPACE workspace_name",
            "SHOW GRANTS ON COLLECTION collection_name",
            "SHOW GRANTS ON DATASET dataset_name",
        ],
        "summary": "List the grants held on a workspace, collection, or dataset.",
        "documentation": (
            "One row per stored policy - the user it is granted to, its pattern, the "
            "object level that pattern addresses, and the role - ordered by user. "
            "SHOW GRANTS ON WORKSPACE lists every policy in the workspace at every "
            "level; naming a COLLECTION or DATASET lists only the policies at "
            "exactly that object, one-to-one with what GRANT and REVOKE there act "
            "on (a broader covering grant is shown by SHOW EFFECTIVE GRANTS ON, "
            "and by the workspace listing). "
            "The caller must hold OWNER covering the object: who may see the "
            "grants on an object is who may change them."
        ),
        "notes": (
            "Available only where the deployment registers a policy service; "
            "embedded and CLI sessions refuse the statement. For the session's own "
            "grants, use bare SHOW GRANTS."
        ),
    },
    "show_effective_grants_on": {
        "canonical_name": "SHOW EFFECTIVE GRANTS ON",
        "planner_entry": "plan_show_effective_grants_on",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "SHOW EFFECTIVE GRANTS ON WORKSPACE workspace_name",
            "SHOW EFFECTIVE GRANTS ON COLLECTION collection_name",
            "SHOW EFFECTIVE GRANTS ON DATASET dataset_name",
        ],
        "summary": "List every grant that reaches a workspace, collection, or dataset.",
        "documentation": (
            "The same four columns as SHOW GRANTS ON - the user, the pattern, the "
            "object level that pattern addresses, and the role - but one row per "
            "policy that COVERS the object rather than per policy stored at it. A "
            "dataset with no grants of its own that sits under a workspace owner's "
            "grant lists that owner, and the pattern and level columns say which "
            "policy reaches it. One row per covering policy, not per user: a user "
            "may reach an object through several, and which one grants the access "
            "is what has to change to remove it. Naming a WORKSPACE returns what "
            "SHOW GRANTS ON WORKSPACE returns, since a workspace listing is already "
            "every policy at every level; the two differ only for a COLLECTION or a "
            "DATASET. The caller must hold OWNER covering the object, exactly as "
            "for SHOW GRANTS ON."
        ),
        "notes": (
            "Coverage is decided by the permissions capability with the same matcher "
            "that decides real queries, so the listing cannot report access the "
            "engine would not grant. Available only where the deployment registers a "
            "policy service."
        ),
    },
    "show_manifest": {
        "canonical_name": "SHOW MANIFEST",
        "planner_entry": "plan_show_variables",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["SHOW MANIFEST FOR table_name"],
        # FOR is grammar-mandatory, not an optional suffix: the bare canonical
        # name still parses (via the parser's generic SHOW catch-all) but is
        # always rejected at plan time, so it must not be offered on its own
        # as if it were a runnable statement. See generate_sql_language.py.
        "bare_form_rejected": True,
        "summary": "Inspect a relation's file-level manifest and per-file statistics.",
        "documentation": (
            "Reached through the parser's generic SHOW catch-all and planned as a "
            "Scan bound for its manifest alone - the relation's data files are never "
            "read. One row per file, carrying the file's path and format, its record "
            "count and sizes, and the per-column statistics the planner prunes with: "
            "null counts, min/max bounds positional by field id, string length "
            "bounds, and the internal sketches. The manifest is metadata binding "
            "already loads for query planning, so answering costs no extra read."
        ),
        "notes": (
            "Requires the owner-only MANIFEST permission on top of READ - it exposes "
            "file paths and storage layout, not just data, which is stricter than "
            "the tier that can SELECT from the relation. Bare SHOW MANIFEST is "
            "rejected; name the relation with FOR. Always returns the whole "
            "manifest - there is no WHERE or column list, and the result is not a "
            "subquery source. A connector that exposes no file-level metadata "
            "reports that rather than an empty manifest. It cannot be answered by "
            "the edit-time check, which does not read a manifest."
        ),
    },
    "show_secrets": {
        "canonical_name": "SHOW SECRETS",
        "planner_entry": "plan_show_secrets",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["SHOW SECRETS IN workspace", "SHOW SECRETS FROM workspace"],
        # See show_manifest's bare_form_rejected note above.
        "bare_form_rejected": True,
        "summary": "List a workspace's secrets, never their values.",
        "documentation": (
            "Planned as a read of the workspace's information_schema.secrets: name, type, "
            "scope, who created and last replaced it and when, last attempted use and "
            "use count."
        ),
        "notes": (
            "Requires ALTER on the whole workspace; without it the statement is refused "
            "rather than returning no rows."
        ),
    },
    "show_service_accounts": {
        "canonical_name": "SHOW SERVICE ACCOUNTS",
        "planner_entry": "plan_service_account",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "SHOW SERVICE ACCOUNTS",
        ],
        "summary": "List the service accounts on the caller's billing account.",
        "documentation": (
            "One row per account: client_id, description, contact, contact_stale, "
            "created_by, status, created_at. contact_stale marks a contact no longer "
            "on the billing account."
        ),
        "notes": (
            "Available only where the deployment registers a service-accounts "
            "capability (opteryx.register_service_accounts_capability); embedded and "
            "CLI sessions refuse the statement. On the Opteryx platform jobs.opteryx "
            "performs it at submission with the caller's own credentials against "
            "authenticate.opteryx.app, which holds every rule: the account is created "
            "on the caller's billing account (none is refused), and only its creator "
            "or a billing admin may manage it or its credentials."
        ),
    },
    "show_snapshots": {
        "canonical_name": "SHOW SNAPSHOTS",
        "planner_entry": "plan_show_variables",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "SHOW SNAPSHOTS FOR table_name",
            "SHOW ALL SNAPSHOTS FOR table_name",
        ],
        # See show_manifest's bare_form_rejected note above.
        "bare_form_rejected": True,
        "summary": "List the commit history of a catalog-backed table.",
        "documentation": (
            "Reached through the parser's generic SHOW catch-all and planned as a "
            "Scan bound for the commit history alone - the relation's data and its "
            "manifest are never read. One row per live snapshot, newest first, "
            "carrying the snapshot's identity, its author and operation, and the "
            "added/deleted/total record, file and byte counts the catalog recorded "
            "with it. Gated at READ, the same tier as selecting from the table: a "
            "snapshot row is commit metadata, and exposes no file paths or storage "
            "layout."
        ),
        "notes": (
            "Bare SHOW SNAPSHOTS is rejected - a commit history belongs to one "
            "relation and there is no session default workspace to sweep. Only "
            "connectors that keep a commit log answer it; others report that they "
            "have no snapshot history rather than an empty one. Expired snapshots "
            "are not listed - the catalog retires them from the history it returns. "
            "SHOW ALL SNAPSHOTS FOR lists them as well, for as long as their "
            "tombstones survive the recovery window, with expired_at and "
            "is_queryable columns saying which rows those are and that the data "
            "behind them cannot be queried. That form is gated at MANIFEST "
            "(owner), not READ: what "
            "it adds is what the table is still holding in the restore window "
            "rather than data the caller can already read."
        ),
    },
    "show_triggers": {
        "canonical_name": "SHOW TRIGGERS",
        "planner_entry": "plan_show_variables",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["SHOW TRIGGERS FOR table_name"],
        # See show_manifest's bare_form_rejected note above.
        "bare_form_rejected": True,
        "summary": "List the refresh triggers attached to a table.",
        "documentation": (
            "Reached through the parser's generic SHOW catch-all and planned as a "
            "filtered scan of the workspace's information_schema.triggers."
        ),
        "notes": (
            "Bare SHOW TRIGGERS is rejected - there is no session default workspace to "
            "enumerate; name the table with FOR, or query information_schema.triggers."
        ),
    },
    "show_user": {
        "canonical_name": "SHOW USER",
        "planner_entry": "plan_show_variables",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["SHOW USER"],
        "summary": "Show the current session's user identity.",
        "documentation": (
            "Reached through the parser's generic SHOW catch-all (ShowVariable, words == "
            '["USER"]) and answered from the $user internal-only virtual dataset.'
        ),
        "notes": "$user is INTERNAL_ONLY_DATASETS; SHOW USER is its only surface.",
    },
    "show_variables": {
        "canonical_name": "SHOW VARIABLES",
        "planner_entry": "plan_show_variables",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["SHOW VARIABLES"],
        "summary": "List the current session's variables.",
        "documentation": (
            "Reached through the parser's generic SHOW catch-all (ShowVariable with an "
            "empty word list) and answered from the $variables internal-only virtual "
            "dataset."
        ),
        "notes": (
            "$variables is INTERNAL_ONLY_DATASETS; SHOW VARIABLES is its only surface. "
            "SHOW VARIABLES LIKE '<pattern>' parses but the pattern is discarded by the "
            "parser, so it is rejected rather than silently answered with the unfiltered "
            "list."
        ),
    },
    "top": {
        "canonical_name": "TOP",
        "planner_entry": "plan_query",
        "scope": "query_clause",
        "status": "unsupported",
        "syntax_forms": ["SELECT TOP n ..."],
        "summary": "Legacy limit syntax.",
        "documentation": "Rejected by the planner; use LIMIT instead.",
        "notes": "The logical planner emits an UnsupportedSyntaxError.",
    },
    "truncate_table": {
        "canonical_name": "TRUNCATE TABLE",
        "planner_entry": "plan_truncate",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": ["TRUNCATE TABLE [IF EXISTS] table_name"],
        "summary": "Remove every row from a table, keeping the table and its schema.",
        "documentation": "Builds a TruncateRelation node carrying the relation name.",
        "notes": (
            "The TABLE keyword is required, and a single table name is accepted per "
            "statement."
        ),
    },
    "union": {
        "canonical_name": "UNION",
        "planner_entry": "plan_query",
        "scope": "set_operation",
        "status": "supported",
        "syntax_forms": ["UNION", "UNION ALL"],
        "summary": "Combine result sets.",
        "documentation": "The logical planner supports UNION and applies DISTINCT unless ALL is specified.",
        "notes": "Set operations are routed through the Union logical node.",
    },
    "update": {
        "canonical_name": "UPDATE",
        "planner_entry": "plan_update",
        "scope": "statement",
        "status": "supported",
        "syntax_forms": [
            "UPDATE table_name [AS alias] SET column = expression, ... [WHERE predicate]"
        ],
        "summary": "Replace the rows a predicate names with a modified version.",
        "documentation": (
            "MERGE INTO with a degenerate source, taking the same action as MERGE's "
            "UPDATE arm: each acted-on row is retired by its (file, ordinal) address "
            "and a replacement appended, both in ONE snapshot. There is no in-place "
            "mutation. The replacement is the old row with the SET columns "
            "substituted, so an assignment may read the value it replaces "
            "(`SET revision = revision + 1`) and a column the SET list omits keeps "
            "its old value. Rebuilding a whole row from a partial SET list is why "
            "the scan projects every column of the target."
        ),
        "notes": (
            "One relation only: UPDATE ... FROM and joins are rejected - an update "
            "that reads a second relation is a MERGE INTO. RETURNING, OUTPUT, LIMIT "
            "and the OR conflict clause are rejected. An assignment to a column the "
            "target does not have is rejected rather than ignored. Column names are "
            "matched case-insensitively. Omitting WHERE updates every row. An UPDATE "
            "that matches nothing commits nothing."
        ),
    },
    "version_as_of": {
        "canonical_name": "VERSION AS OF",
        "planner_entry": "visit_scan",
        # Attaches to one relation in FROM, not to the query as a whole - there is
        # no query_clause/expression_clause scope that fits, so this gets its own,
        # same reasoning as "over" above.
        "scope": "relation_clause",
        "status": "supported",
        "syntax_forms": [
            "relation VERSION AS OF snapshot_id",
            "relation VERSION AS OF PREVIOUS",
            "relation VERSION AS OF tag",
            "relation TIMESTAMP AS OF timestamp_expression",
        ],
        "summary": "Query a catalog-backed table as of a snapshot, a tag or a point in time.",
        "documentation": (
            "VERSION AS OF takes a literal snapshot id. VERSION AS OF PREVIOUS is "
            "rewritten, before the statement reaches the parser, to the snapshot "
            "immediately before the current one. TIMESTAMP AS OF takes an expression "
            "that resolves to a timestamp before the query runs - a literal like "
            "'2024-01-01', or NOW() combined with an INTERVAL - and the binder "
            "resolves it to the snapshot that was current at that instant. "
            "VERSION AS OF <tag> reads the snapshot a tag names; the name may be "
            "written quoted or bare, folds to lowercase, and is resolved through "
            "the catalog. A tag holds its snapshot from expiry for as long as it "
            "exists, so a tagged version stays readable where a bare snapshot id "
            "eventually will not."
        ),
        "notes": (
            "Only a connector with snapshot-based time travel accepts either form; "
            "against any other connector both are rejected at bind time. VERSION AS "
            "OF 0 is rejected outright - 0 is the sentinel PREVIOUS rewrites to, so a "
            "literal 0 would be indistinguishable from it. FOR SYSTEM_TIME AS OF is "
            "not accepted; use TIMESTAMP AS OF. VERSION AS OF CURRENT is refused on a "
            "read - a relation with no version clause already reads the current "
            "version, and CURRENT is accepted only when creating a tag."
        ),
    },
    "where": {
        "canonical_name": "WHERE",
        "planner_entry": "plan_query",
        "scope": "query_clause",
        "status": "supported",
        "syntax_forms": ["WHERE predicate"],
        "summary": "Filter rows.",
        "documentation": "WHERE conditions are rewritten into filters and may be optimized or pushed down.",
        "notes": "Predicate pushdown and boolean simplification operate on WHERE clauses.",
    },
    "window": {
        "canonical_name": "WINDOW",
        "planner_entry": "plan_query",
        "scope": "query_clause",
        "status": "supported",
        "syntax_forms": [
            "WINDOW name AS (window_specification)",
            "WINDOW name AS (window_specification) [, name AS (window_specification) ...]",
            "WINDOW name AS (other_name [ORDER BY expr [ASC|DESC] [, ...]] [ROWS|RANGE BETWEEN ...])",
        ],
        "summary": "Name a window specification once and reference it from OVER.",
        "documentation": (
            "WINDOW defines named window specifications for the query block it is "
            "written in, so a specification used by several window functions is written "
            "once. A name is referenced from OVER in two ways: `OVER w` uses the named "
            "window WHOLE, and `OVER (w ...)` INHERITS it and extends it. Names are "
            "resolved into the specifications they stand for before the statement is "
            "planned, so a named window is not a second kind of window - it is the same "
            "window, and every rule the OVER clause states applies to it unchanged. Two "
            "spellings of one specification are also the same COLUMN: "
            "`SUM(x) OVER w, SUM(x) OVER (PARTITION BY k)` over `WINDOW w AS (PARTITION "
            "BY k)` is computed once. Names are matched case-insensitively, as "
            "identifiers are everywhere else. The clause is written after HAVING and "
            "before QUALIFY."
        ),
        "notes": (
            "Inheriting and extending is one-way: the referencing specification may ADD "
            "an ORDER BY and a frame to what the named window supplies, and may not "
            "replace anything it already has. Three cases are rejected at plan time - a "
            "PARTITION BY on the referencing specification, an ORDER BY on it when the "
            "named window already has one, and a reference that extends a named window "
            "carrying a FRAME, which has nothing left to gain. `OVER w` is not subject "
            "to any of these: it uses the window whole, frame included. A definition may "
            "itself extend an EARLIER definition in the same clause, and only an earlier "
            "one - a name cannot refer to itself or to one defined after it, so a chain "
            "cannot close. A name defined twice is rejected, as is a reference to a name "
            "that is not defined. Each query block has its own WINDOW clause: a "
            "subquery neither sees nor is seen by the definitions around it."
        ),
    },
    "with": {
        "canonical_name": "WITH",
        "planner_entry": "extract_ctes",
        "scope": "query_clause",
        "status": "supported",
        "syntax_forms": [
            "WITH cte AS (...)",
            "WITH RECURSIVE cte (columns) AS (anchor UNION ALL recursive_term)",
        ],
        "summary": "Define common table expressions, including recursive ones.",
        "documentation": (
            "CTEs are extracted before query planning and tracked as subplans. A CTE "
            "referenced more than once is materialized once and shared by every "
            "reference. WITH RECURSIVE defines a fixpoint: the body must be an anchor "
            "term and a recursive term joined by UNION or UNION ALL, where only the "
            "recursive term references the CTE (exactly once). The engine evaluates "
            "semi-naively - each pass sees only the previous pass's rows - and "
            "accumulates the result. UNION deduplicates every emitted row against the "
            "whole history, which is what makes traversal of a cyclic graph "
            "terminate; UNION ALL appends unconditionally and is bounded by the "
            "MAX_RECURSION_ITERATIONS ceiling (default 1000), which fails loudly "
            "rather than truncating. The recursive term may not apply aggregation, "
            "window functions, ORDER BY or LIMIT over the self-reference, may only "
            "reach it through INNER joins, and both terms must produce the same "
            "column count and types (add explicit CASTs where they differ). Mutual "
            "recursion is not supported. Result order is unspecified without an "
            "ORDER BY in the reading query."
        ),
        "notes": "Used for recursive and non-recursive CTE support.",
    },
}


def export_clauses_catalog() -> OrderedDict[str, dict[str, Any]]:
    exported: dict[str, dict[str, Any]] = {}
    for name in sorted(CLAUSE_DEFINITIONS):
        exported[name] = CLAUSE_DEFINITIONS[name]

    ordered = OrderedDict()
    for name in sorted(exported):
        ordered[name] = exported[name]
    return ordered


def write_clauses_catalog(path: str | Path) -> None:
    output_path = Path(path)
    output_path.write_text(
        json.dumps(export_clauses_catalog(), indent=4) + "\n",
        encoding="utf8",
    )
