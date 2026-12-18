# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""The service-accounts capability - machine identities, and who administers them.

    CREATE SERVICE ACCOUNT [IF NOT EXISTS] <name> [COMMENT '<text>']
    DROP SERVICE ACCOUNT [IF EXISTS] <name>
    COMMENT ON SERVICE ACCOUNT <name> IS '<text>' | NULL
    ALTER SERVICE ACCOUNT <name> ADD FEDERATED CREDENTIAL
        PROVIDER '<provider>' SUBJECT '<subject>' [LABEL '<label>']
        [WITH (<key> = '<value>', ...)]
    ALTER SERVICE ACCOUNT <name> DROP CREDENTIAL '<credential id>'
    SHOW SERVICE ACCOUNTS
    SHOW CREDENTIALS FOR SERVICE ACCOUNT <name>

The engine has no identities. A service account is held by the deployment's
identity service, belongs to a billing account rather than to a workspace, and
every rule about it - who may create one, who may manage it, what a provider's
subject looks like, which claims it can pin - is that service's. So the engine
ships a capability that refuses, exactly as `PermitAll` refuses GRANT, and a
deployment that has an identity service registers one over it:

    opteryx.register_service_accounts_capability(capability)

What the engine DOES own is the statement: its grammar (the aside parser), and
the one translation it makes on the way through - `branch` and `workflow` in a
credential's `WITH` list, spellings of the `ref` and `job_workflow_ref` claims
that are hard to get wrong (`normalize_constraints`). Everything the capability
receives is already translated, so two deployments cannot read `branch = 'main'`
two ways.

`request_for(statement)` turns a parsed statement into the request a capability
is handed, and `perform(capability, request)` runs one and returns its rows in
the columns this module fixes (`RESULT_COLUMNS`). The operator uses both. So
does a deployment that performs these statements OUTSIDE the engine - jobs.opteryx
runs them at submission, where the caller's own credentials are in hand - so the
rows a caller sees are the same shape whichever path ran the statement.

A capability provides:

    create_service_account(ctx, name, comment, if_not_exists) -> dict
    drop_service_account(ctx, name, if_exists) -> dict
    comment_on_service_account(ctx, name, comment) -> dict
    add_federated_credential(ctx, name, provider, subject, label, constraints) -> dict
    drop_credential(ctx, name, credential_id) -> dict
    list_service_accounts(ctx) -> list[dict]
    list_credentials(ctx, name) -> list[dict]

Each returns rows keyed by the column names in `RESULT_COLUMNS` for its
operation; a key it leaves out is null. Refusals are raised, never returned.
"""

from typing import Any
from typing import Dict
from typing import List
from typing import Tuple

from opteryx.exceptions import InvalidConfigurationError
from opteryx.exceptions import UnsupportedSyntaxError

__all__ = (
    "OPERATIONS",
    "RESULT_COLUMNS",
    "active_service_accounts_capability",
    "normalize_constraints",
    "perform",
    "register_service_accounts_capability",
    "request_for",
)

# The parsed statement's key -> the operation a capability performs.
OPERATIONS = {
    "CreateServiceAccount": "create_service_account",
    "DropServiceAccount": "drop_service_account",
    "CommentOnServiceAccount": "comment_on_service_account",
    "AddFederatedCredential": "add_federated_credential",
    "DropServiceAccountCredential": "drop_credential",
    "ShowServiceAccounts": "list_service_accounts",
    "ShowServiceAccountCredentials": "list_credentials",
}

# The statement each operation is, as a person wrote it - for messages.
_STATEMENTS = {
    "create_service_account": "CREATE SERVICE ACCOUNT",
    "drop_service_account": "DROP SERVICE ACCOUNT",
    "comment_on_service_account": "COMMENT ON SERVICE ACCOUNT",
    "add_federated_credential": "ALTER SERVICE ACCOUNT ... ADD FEDERATED CREDENTIAL",
    "drop_credential": "ALTER SERVICE ACCOUNT ... DROP CREDENTIAL",
    "list_service_accounts": "SHOW SERVICE ACCOUNTS",
    "list_credentials": "SHOW CREDENTIALS FOR SERVICE ACCOUNT",
}

# (column, type) for each operation's result. VARCHAR unless said otherwise.
# Fixed here rather than by the capability so the same statement returns the
# same columns in every deployment and through every path that runs it.
RESULT_COLUMNS: Dict[str, Tuple[Tuple[str, str], ...]] = {
    "create_service_account": (("client_id", "VARCHAR"), ("status", "VARCHAR")),
    "drop_service_account": (("client_id", "VARCHAR"), ("status", "VARCHAR")),
    "comment_on_service_account": (("client_id", "VARCHAR"), ("status", "VARCHAR")),
    "add_federated_credential": (
        ("client_id", "VARCHAR"),
        ("credential_id", "VARCHAR"),
        ("provider", "VARCHAR"),
        ("subject", "VARCHAR"),
        ("label", "VARCHAR"),
        ("constraints", "VARCHAR"),
        ("audience", "VARCHAR"),
    ),
    "drop_credential": (
        ("client_id", "VARCHAR"),
        ("credential_id", "VARCHAR"),
        ("status", "VARCHAR"),
    ),
    "list_service_accounts": (
        ("client_id", "VARCHAR"),
        ("description", "VARCHAR"),
        ("contact", "VARCHAR"),
        ("contact_stale", "BOOLEAN"),
        ("created_by", "VARCHAR"),
        ("status", "VARCHAR"),
        ("created_at", "VARCHAR"),
    ),
    "list_credentials": (
        ("credential_id", "VARCHAR"),
        ("type", "VARCHAR"),
        ("provider", "VARCHAR"),
        ("subject", "VARCHAR"),
        ("label", "VARCHAR"),
        ("constraints", "VARCHAR"),
        ("description", "VARCHAR"),
        ("created_at", "VARCHAR"),
        ("expires_at", "VARCHAR"),
        ("last_used_at", "VARCHAR"),
    ),
}

_REQUIRED_MEMBERS = tuple(OPERATIONS.values())

# The GitHub providers: the only ones with a branch or a workflow to pin. Known
# here only for the two spellings below - which providers exist, and which
# claims each takes, stays the identity service's to decide.
_GITHUB_PROVIDERS = frozenset({"github", "github-org"})


class NoServiceAccounts:
    """The intrinsic capability: there is no identity service, so every statement is refused.

    Not a placeholder. An embedded or CLI session has no billing account to own
    a service account, no token service to mint one a credential, and nothing
    that would ever authenticate as it - a CREATE that "succeeded" here would be
    fake green. Loud refusal, never a no-op.
    """

    name = "no-service-accounts"

    def _refuse(self, operation: str):
        raise InvalidConfigurationError(
            config_item="service_accounts_capability",
            provided_value=self.name,
            valid_value_description=(
                f"a deployment identity service. {_STATEMENTS[operation]} creates or reads "
                "machine identities, which this engine does not hold: it is available only "
                "where the deployment registers a service-accounts capability "
                "(register_service_accounts_capability()). Embedded and CLI sessions refuse it."
            ),
        )

    def create_service_account(self, execution_context, name, comment, if_not_exists):
        self._refuse("create_service_account")

    def drop_service_account(self, execution_context, name, if_exists):
        self._refuse("drop_service_account")

    def comment_on_service_account(self, execution_context, name, comment):
        self._refuse("comment_on_service_account")

    def add_federated_credential(self, execution_context, name, provider, subject, label, constraints):
        self._refuse("add_federated_credential")

    def drop_credential(self, execution_context, name, credential_id):
        self._refuse("drop_credential")

    def list_service_accounts(self, execution_context):
        self._refuse("list_service_accounts")

    def list_credentials(self, execution_context, name):
        self._refuse("list_credentials")


_CORE = NoServiceAccounts()
_active = _CORE


def register_service_accounts_capability(capability) -> None:
    """Install `capability` as the one that performs the service-account statements.

    Raises:
        InvalidConfigurationError: if `capability` is missing a required member.
    """
    global _active

    missing = [member for member in _REQUIRED_MEMBERS if getattr(capability, member, None) is None]
    if missing:
        raise InvalidConfigurationError(
            config_item="service_accounts_capability",
            provided_value=type(capability).__name__,
            valid_value_description=(
                f"an object providing {', '.join(_REQUIRED_MEMBERS)} - this one is "
                f"missing {', '.join(missing)}."
            ),
        )
    _active = capability


def active_service_accounts_capability():
    """The capability that performs service-account statements now."""
    return _active


def _reset_service_accounts_capability() -> None:
    """Back to the intrinsic capability (tests)."""
    global _active
    _active = _CORE


def _refuse(message: str):
    raise UnsupportedSyntaxError(message)


def _branch_ref(value: str) -> str:
    branch = value.strip()
    if not branch:
        _refuse("`branch` names a branch, e.g. `branch = 'main'`; it cannot be empty.")
    if branch.startswith("refs/"):
        _refuse(
            f"`branch = '{branch}'` is already a full ref. `branch` takes a branch name "
            f"(`branch = 'main'`); to pin a full ref, write `ref = '{branch}'`."
        )
    return f"refs/heads/{branch}"


def _workflow_ref(value: str) -> str:
    workflow = value.strip()
    path, at, ref = workflow.rpartition("@")
    if not at or not path or not ref.strip():
        _refuse(
            f"`workflow = '{workflow}'` does not say which branch or tag of the workflow "
            "file runs, and the claim is matched exactly, so it would never match. Write "
            "`<owner>/<repo>/.github/workflows/<file>@<branch>`, e.g. "
            "`workflow = 'mabel-dev/opteryx.app/.github/workflows/scan.yaml@main'`."
        )
    ref = ref.strip()
    if not ref.startswith("refs/"):
        ref = f"refs/heads/{ref}"
    return f"{path}@{ref}"


def normalize_constraints(provider: str, constraints) -> Dict[str, str]:
    """The claims a credential pins, with `branch` and `workflow` translated.

    `branch = 'main'` is the `ref` claim `refs/heads/main`; `workflow =
    '<path>@main'` is the `job_workflow_ref` claim `<path>@refs/heads/main`
    (a full `@refs/...` is kept as written). They are different claims: on a
    reusable workflow, `workflow` pins the called file and its ref, `branch`
    the CALLING repository's ref - which for a pull request is
    `refs/pull/<n>/merge`, so pinning a branch there refuses every PR run.

    Every other key passes through, lowercased, for the identity service to
    accept or refuse - which claims a provider issues is its to say.
    """
    provider = (provider or "").strip().lower()
    pairs = constraints.items() if isinstance(constraints, dict) else (
        (c["key"], c["value"]) for c in constraints or ()
    )
    out: Dict[str, str] = {}
    for key, value in pairs:
        key = str(key).strip().lower()
        if key in ("branch", "workflow"):
            if provider not in _GITHUB_PROVIDERS:
                _refuse(
                    f"`{key}` is a GitHub claim; a '{provider}' credential has no branch "
                    "or workflow to pin."
                )
            claim = "ref" if key == "branch" else "job_workflow_ref"
            if claim in out:
                _refuse(f"`{key}` and `{claim}` pin the same claim; give one of them.")
            out[claim] = _branch_ref(value) if key == "branch" else _workflow_ref(value)
            continue
        if key in out:
            spelling = "branch" if key == "ref" else "workflow"
            _refuse(f"`{spelling}` and `{key}` pin the same claim; give one of them.")
        out[key] = str(value)
    return out


def _account_name(ident: Dict[str, Any]) -> str:
    # Account names are case-insensitive and stored lowercase by the identity
    # service; lowercasing here makes the name in the result match it.
    return str(ident["value"]).strip().lower()


def request_for(statement: Dict[str, Any]) -> Dict[str, Any]:
    """The request one parsed service-account statement makes of a capability.

    `statement` is one entry of the parser's output (`{"CreateServiceAccount":
    {...}}`). Returns `{"operation": ..., "arguments": {...}}`, the arguments
    being exactly the keyword arguments of that capability method after the
    execution context. Raises UnsupportedSyntaxError for a statement the
    translation refuses.
    """
    key = next(iter(statement))
    operation = OPERATIONS.get(key)
    if operation is None:
        raise ValueError(f"{key} is not a service-account statement")
    body = statement[key] or {}

    if operation == "create_service_account":
        arguments = {
            "name": _account_name(body["name"]),
            "comment": body.get("comment"),
            "if_not_exists": bool(body.get("if_not_exists")),
        }
    elif operation == "drop_service_account":
        arguments = {"name": _account_name(body["name"]), "if_exists": bool(body.get("if_exists"))}
    elif operation == "comment_on_service_account":
        arguments = {"name": _account_name(body["name"]), "comment": body.get("comment")}
    elif operation == "add_federated_credential":
        provider = str(body["provider"]).strip().lower()
        subject = str(body["subject"]).strip()
        if not provider:
            _refuse("A federated credential needs a PROVIDER, e.g. `PROVIDER 'github-org'`.")
        if not subject:
            _refuse("A federated credential needs a SUBJECT - the id the provider issues.")
        arguments = {
            "name": _account_name(body["name"]),
            "provider": provider,
            "subject": subject,
            "label": body.get("label"),
            "constraints": normalize_constraints(provider, body.get("constraints") or []),
        }
    elif operation == "drop_credential":
        credential_id = str(body["credential_id"]).strip()
        if not credential_id:
            _refuse(
                "DROP CREDENTIAL takes the credential's id, as SHOW CREDENTIALS FOR SERVICE "
                "ACCOUNT lists it."
            )
        arguments = {"name": _account_name(body["name"]), "credential_id": credential_id}
    elif operation == "list_service_accounts":
        arguments = {}
    else:  # list_credentials
        arguments = {"name": _account_name(body["name"])}

    return {"operation": operation, "arguments": arguments}


def perform(capability, request: Dict[str, Any], execution_context=None) -> Tuple[
    Tuple[Tuple[str, str], ...], List[Dict[str, Any]]
]:
    """Run `request` against `capability`; return `(columns, rows)`.

    Rows are projected onto the operation's columns: a key the capability did
    not return is None, and one it returned beyond them is dropped, so the
    columns never depend on what a capability happened to send back.
    """
    operation = request["operation"]
    method = getattr(capability, operation)
    result = method(execution_context, **request["arguments"])
    if result is None:
        rows = []
    elif isinstance(result, dict):
        rows = [result]
    else:
        rows = list(result)
    columns = RESULT_COLUMNS[operation]
    projected = []
    for row in rows:
        row = row if isinstance(row, dict) else {}
        out = {}
        for name, column_type in columns:
            value = row.get(name)
            if value is None:
                out[name] = None
            elif column_type == "BOOLEAN":
                out[name] = bool(value)
            elif isinstance(value, dict):
                # A credential's constraints: rendered as `key=value` pairs, in
                # key order, so the column is stable and readable.
                out[name] = ", ".join(f"{k}={v}" for k, v in sorted(value.items()))
            else:
                out[name] = str(value)
        projected.append(out)
    return columns, projected
