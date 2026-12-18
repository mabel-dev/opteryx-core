"""CREATE / DROP / COMMENT ON / ALTER SERVICE ACCOUNT and their listings.

The engine parses, translates and hands off: every rule about an identity -
who may create one, who may manage it, what a provider's subject looks like,
which claims it can pin - is the deployment's identity service's, reached
through the registered service-accounts capability. These tests pin the seam:
the aside grammar (src/aside/service_account.rs), the `branch` / `workflow`
translation (opteryx.managers.service_accounts), the request each statement
hands the capability, the columns it returns, and the loud refusal when no
capability is registered (embedded and CLI sessions).
"""

import os
import sys

sys.path.insert(1, os.path.join(sys.path[0], "../.."))

import pytest

import opteryx
from opteryx.exceptions import InvalidConfigurationError
from opteryx.exceptions import UnsupportedSyntaxError
from opteryx.managers import service_accounts
from opteryx.managers.service_accounts import normalize_constraints
from opteryx.managers.service_accounts import perform
from opteryx.managers.service_accounts import request_for
from opteryx.planner import parse_statement

FIDES_WORKFLOW = "mabel-dev/opteryx.app/.github/workflows/fides_scan.yaml"


def parse_one(sql):
    _clean_sql, statements = parse_statement(sql, telemetry=None)
    [statement] = statements
    return statement


def request(sql):
    return request_for(parse_one(sql))


class RecordingCapability:
    """Records every call and answers with canned rows."""

    name = "recording-service-accounts"

    def __init__(self):
        self.calls = []

    def create_service_account(self, ctx, name, comment, if_not_exists):
        self.calls.append(("create", ctx.user, name, comment, if_not_exists))
        return {"client_id": name, "status": "created"}

    def drop_service_account(self, ctx, name, if_exists):
        self.calls.append(("drop", ctx.user, name, if_exists))
        return {"client_id": name, "status": "dropped"}

    def comment_on_service_account(self, ctx, name, comment):
        self.calls.append(("comment", ctx.user, name, comment))
        return {"client_id": name, "status": "updated"}

    def add_federated_credential(self, ctx, name, provider, subject, label, constraints):
        self.calls.append(("add", ctx.user, name, provider, subject, label, constraints))
        return {
            "client_id": name,
            "credential_id": "fc_123",
            "provider": provider,
            "subject": subject,
            "label": label,
            "constraints": constraints,
            "audience": "https://authenticate.opteryx.app",
            "not_a_column": "dropped",
        }

    def drop_credential(self, ctx, name, credential_id):
        self.calls.append(("drop_credential", ctx.user, name, credential_id))
        return {"client_id": name, "credential_id": credential_id, "status": "revoked"}

    def list_service_accounts(self, ctx):
        self.calls.append(("list", ctx.user))
        return [
            {"client_id": "optyk_opteryx_ci", "description": "Fides", "contact": "justin",
             "contact_stale": False, "created_by": "justin", "status": "active",
             "created_at": "2026-12-18T00:00:00+00:00"},
            {"client_id": "scanbot", "contact_stale": True},
        ]

    def list_credentials(self, ctx, name):
        self.calls.append(("list_credentials", ctx.user, name))
        return [{"credential_id": "fc_123", "type": "federated", "provider": "github-org",
                 "subject": "84202451", "constraints": {"ref": "refs/heads/main"}}]


@pytest.fixture
def install():
    def _install(capability):
        service_accounts.register_service_accounts_capability(capability)
        return capability

    yield _install
    service_accounts._reset_service_accounts_capability()


def _run(sql, user="alice"):
    session = opteryx.session(user=user)
    return list(session.execute_to_morsels(sql))


# --- grammar


def test_every_form_parses_to_its_own_statement():
    cases = {
        "CREATE SERVICE ACCOUNT optyk_opteryx_ci": "CreateServiceAccount",
        "CREATE SERVICE ACCOUNT IF NOT EXISTS ci COMMENT 'Fides scan uploads'": "CreateServiceAccount",
        "DROP SERVICE ACCOUNT ci": "DropServiceAccount",
        "DROP SERVICE ACCOUNT IF EXISTS ci": "DropServiceAccount",
        "COMMENT ON SERVICE ACCOUNT ci IS 'x'": "CommentOnServiceAccount",
        "COMMENT ON SERVICE ACCOUNT ci IS NULL": "CommentOnServiceAccount",
        "ALTER SERVICE ACCOUNT ci ADD FEDERATED CREDENTIAL PROVIDER 'github' SUBJECT '1'": "AddFederatedCredential",
        "ALTER SERVICE ACCOUNT ci DROP CREDENTIAL 'fc_1'": "DropServiceAccountCredential",
        "SHOW SERVICE ACCOUNTS": "ShowServiceAccounts",
        "SHOW CREDENTIALS FOR SERVICE ACCOUNT ci": "ShowServiceAccountCredentials",
    }
    for sql, key in cases.items():
        assert next(iter(parse_one(sql))) == key, sql
        assert next(iter(parse_one(sql.lower()))) == key, sql


def test_neighbouring_statements_are_left_to_their_own_grammars():
    # COMMENT ON, SHOW, CREATE, DROP and ALTER all have other owners; only the
    # SERVICE ACCOUNT forms are claimed here.
    assert next(iter(parse_one("COMMENT ON TABLE t IS 'x'"))) == "Comment"
    assert next(iter(parse_one("SHOW GRANTS"))) != "ShowServiceAccounts"
    assert next(iter(parse_one("DROP TABLE t"))) == "Drop"
    assert next(iter(parse_one("SHOW SECRETS IN ws"))) == "ShowSecrets"


def test_the_full_fides_statement_parses():
    statement = parse_one(
        "ALTER SERVICE ACCOUNT optyk_opteryx_ci ADD FEDERATED CREDENTIAL "
        "PROVIDER 'github-org' SUBJECT '84202451' LABEL 'mabel-dev' "
        f"WITH (workflow = '{FIDES_WORKFLOW}@main')"
    )["AddFederatedCredential"]
    assert statement["name"]["value"] == "optyk_opteryx_ci"
    assert statement["provider"] == "github-org"
    assert statement["subject"] == "84202451"
    assert statement["label"] == "mabel-dev"
    assert statement["constraints"] == [{"key": "workflow", "value": f"{FIDES_WORKFLOW}@main"}]


def test_a_bare_numeric_subject_is_carried_as_text():
    statement = parse_one(
        "ALTER SERVICE ACCOUNT ci ADD FEDERATED CREDENTIAL PROVIDER 'github-org' SUBJECT 84202451"
    )
    assert statement["AddFederatedCredential"]["subject"] == "84202451"


@pytest.mark.parametrize(
    "sql",
    [
        "CREATE SERVICE ACCOUNT ws.ci",  # an account is not a dotted name
        "CREATE SERVICE ACCOUNT ci COMMENT",
        "CREATE SERVICE ACCOUNT ci extra",
        "DROP SERVICE ACCOUNT",
        "COMMENT ON SERVICE ACCOUNT ci 'x'",
        "ALTER SERVICE ACCOUNT ci",
        "ALTER SERVICE ACCOUNT ci ADD FEDERATED CREDENTIAL SUBJECT '1'",
        "ALTER SERVICE ACCOUNT ci ADD FEDERATED CREDENTIAL PROVIDER 'github' SUBJECT '1' WITH (ref)",
        "ALTER SERVICE ACCOUNT ci ADD FEDERATED CREDENTIAL PROVIDER 'github' SUBJECT '1' WITH (ref = 'a', ref = 'b')",
        "ALTER SERVICE ACCOUNT ci ADD FEDERATED CREDENTIAL PROVIDER :p SUBJECT '1'",
        "ALTER SERVICE ACCOUNT ci DROP CREDENTIAL",
        "SHOW CREDENTIALS FOR ci",
        "SHOW SERVICE ACCOUNTS ci",
    ],
)
def test_malformed_forms_are_refused_with_the_grammar(sql):
    with pytest.raises(Exception) as err:
        parse_one(sql)
    assert "Expected" in str(err.value) or "once" in str(err.value), str(err.value)


# --- translation


def test_branch_becomes_the_ref_claim():
    assert normalize_constraints("github", {"branch": "main"}) == {"ref": "refs/heads/main"}
    assert normalize_constraints("github-org", {"BRANCH": "release/1.2"}) == {
        "ref": "refs/heads/release/1.2"
    }


def test_workflow_becomes_the_job_workflow_ref_claim():
    assert normalize_constraints("github-org", {"workflow": f"{FIDES_WORKFLOW}@main"}) == {
        "job_workflow_ref": f"{FIDES_WORKFLOW}@refs/heads/main"
    }
    # A full ref after the @ is kept as written: tags, or a branch spelled out.
    assert normalize_constraints("github", {"workflow": f"{FIDES_WORKFLOW}@refs/tags/v2"}) == {
        "job_workflow_ref": f"{FIDES_WORKFLOW}@refs/tags/v2"
    }


def test_branch_and_workflow_are_separate_claims():
    # On a reusable workflow, the workflow's ref and the caller's branch differ;
    # neither is inferred from the other.
    assert normalize_constraints(
        "github-org", {"workflow": f"{FIDES_WORKFLOW}@main", "branch": "develop"}
    ) == {
        "job_workflow_ref": f"{FIDES_WORKFLOW}@refs/heads/main",
        "ref": "refs/heads/develop",
    }


def test_raw_claims_pass_through():
    assert normalize_constraints(
        "github", {"ref": "refs/tags/v1", "environment": "prod", "Job_Workflow_Ref": "x@refs/heads/y"}
    ) == {"ref": "refs/tags/v1", "environment": "prod", "job_workflow_ref": "x@refs/heads/y"}
    assert normalize_constraints("google", {"email": "svc@p.iam.gserviceaccount.com"}) == {
        "email": "svc@p.iam.gserviceaccount.com"
    }


@pytest.mark.parametrize(
    "provider, constraints, says",
    [
        ("github", {"branch": "refs/heads/main"}, "ref = 'refs/heads/main'"),
        ("github", {"branch": " "}, "cannot be empty"),
        ("github", {"branch": "main", "ref": "refs/heads/main"}, "same claim"),
        ("github", {"ref": "refs/heads/main", "branch": "main"}, "same claim"),
        ("github", {"workflow": FIDES_WORKFLOW}, "never match"),
        ("github", {"workflow": f"{FIDES_WORKFLOW}@"}, "never match"),
        ("github", {"workflow": "@main"}, "never match"),
        ("github", {"workflow": f"{FIDES_WORKFLOW}@main", "job_workflow_ref": "x"}, "same claim"),
        ("google", {"branch": "main"}, "GitHub claim"),
        ("google", {"workflow": f"{FIDES_WORKFLOW}@main"}, "GitHub claim"),
    ],
)
def test_translation_refusals_say_what_to_write(provider, constraints, says):
    with pytest.raises(UnsupportedSyntaxError) as err:
        normalize_constraints(provider, constraints)
    assert says in str(err.value)


def test_requests_carry_translated_lowercased_arguments():
    assert request("CREATE SERVICE ACCOUNT IF NOT EXISTS Optyk_Opteryx_CI COMMENT 'Fides'") == {
        "operation": "create_service_account",
        "arguments": {"name": "optyk_opteryx_ci", "comment": "Fides", "if_not_exists": True},
    }
    assert request(
        "ALTER SERVICE ACCOUNT ci ADD FEDERATED CREDENTIAL PROVIDER 'GitHub-Org' "
        "SUBJECT '84202451' WITH (branch = 'main')"
    ) == {
        "operation": "add_federated_credential",
        "arguments": {
            "name": "ci",
            "provider": "github-org",
            "subject": "84202451",
            "label": None,
            "constraints": {"ref": "refs/heads/main"},
        },
    }
    assert request("COMMENT ON SERVICE ACCOUNT ci IS NULL")["arguments"] == {
        "name": "ci",
        "comment": None,
    }
    assert request("SHOW SERVICE ACCOUNTS") == {
        "operation": "list_service_accounts",
        "arguments": {},
    }


def test_a_refused_translation_fails_at_planning():
    with pytest.raises(UnsupportedSyntaxError):
        _run(
            "ALTER SERVICE ACCOUNT ci ADD FEDERATED CREDENTIAL PROVIDER 'google' "
            "SUBJECT '1' WITH (branch = 'main')"
        )


# --- execution through the capability


def test_statements_reach_the_capability_as_the_caller(install):
    capability = install(RecordingCapability())
    _run("CREATE SERVICE ACCOUNT optyk_opteryx_ci COMMENT 'Fides scan uploads'")
    _run(
        "ALTER SERVICE ACCOUNT optyk_opteryx_ci ADD FEDERATED CREDENTIAL PROVIDER 'github-org' "
        f"SUBJECT '84202451' LABEL 'mabel-dev' WITH (workflow = '{FIDES_WORKFLOW}@main')"
    )
    _run("ALTER SERVICE ACCOUNT optyk_opteryx_ci DROP CREDENTIAL 'fc_123'")
    _run("COMMENT ON SERVICE ACCOUNT optyk_opteryx_ci IS 'renamed'")
    _run("DROP SERVICE ACCOUNT IF EXISTS optyk_opteryx_ci")
    assert capability.calls == [
        ("create", "alice", "optyk_opteryx_ci", "Fides scan uploads", False),
        ("add", "alice", "optyk_opteryx_ci", "github-org", "84202451", "mabel-dev",
         {"job_workflow_ref": f"{FIDES_WORKFLOW}@refs/heads/main"}),
        ("drop_credential", "alice", "optyk_opteryx_ci", "fc_123"),
        ("comment", "alice", "optyk_opteryx_ci", "renamed"),
        ("drop", "alice", "optyk_opteryx_ci", True),
    ]


def test_add_returns_the_credential_id(install):
    install(RecordingCapability())
    [morsel] = _run(
        "ALTER SERVICE ACCOUNT ci ADD FEDERATED CREDENTIAL PROVIDER 'github' SUBJECT '1' "
        "WITH (branch = 'main', environment = 'prod')"
    )
    assert morsel.column_names == [
        b"client_id", b"credential_id", b"provider", b"subject", b"label", b"constraints", b"audience"
    ]
    [row] = [tuple(r) for r in morsel]
    assert row == (
        "ci", "fc_123", "github", "1", None, "environment=prod, ref=refs/heads/main",
        "https://authenticate.opteryx.app",
    )


def test_listings_return_fixed_columns(install):
    install(RecordingCapability())
    [morsel] = _run("SHOW SERVICE ACCOUNTS")
    assert morsel.column_names == [
        b"client_id", b"description", b"contact", b"contact_stale", b"created_by", b"status", b"created_at"
    ]
    rows = [tuple(r) for r in morsel]
    assert rows[0][:4] == ("optyk_opteryx_ci", "Fides", "justin", False)
    # A key the capability left out is null rather than absent.
    assert rows[1] == ("scanbot", None, None, True, None, None, None)

    [morsel] = _run("SHOW CREDENTIALS FOR SERVICE ACCOUNT ci")
    assert morsel.column_names[0] == b"credential_id"
    [row] = [tuple(r) for r in morsel]
    assert row[:6] == ("fc_123", "federated", "github-org", "84202451", None, "ref=refs/heads/main")


def test_perform_is_the_same_path_outside_the_engine():
    # What a deployment that performs these at submission (jobs.opteryx) calls:
    # the same request, the same columns, no session involved.
    capability = RecordingCapability()

    class Ctx:
        user = "alice"

    columns, rows = perform(capability, request("SHOW SERVICE ACCOUNTS"), Ctx())
    assert [name for name, _ in columns][:2] == ["client_id", "description"]
    assert rows[1]["contact_stale"] is True


def test_a_capability_missing_a_member_is_refused_at_registration():
    class Partial:
        def create_service_account(self, *a):  # pragma: no cover
            pass

    with pytest.raises(InvalidConfigurationError):
        service_accounts.register_service_accounts_capability(Partial())


# --- with no capability, every statement is refused


@pytest.mark.parametrize(
    "sql",
    [
        "CREATE SERVICE ACCOUNT ci",
        "DROP SERVICE ACCOUNT ci",
        "COMMENT ON SERVICE ACCOUNT ci IS 'x'",
        "ALTER SERVICE ACCOUNT ci ADD FEDERATED CREDENTIAL PROVIDER 'github' SUBJECT '1'",
        "ALTER SERVICE ACCOUNT ci DROP CREDENTIAL 'fc_1'",
        "SHOW SERVICE ACCOUNTS",
        "SHOW CREDENTIALS FOR SERVICE ACCOUNT ci",
    ],
)
def test_embedded_sessions_refuse_every_statement(sql):
    with pytest.raises(InvalidConfigurationError) as err:
        _run(sql)
    assert "Embedded and CLI sessions refuse it" in str(err.value)


def test_analyze_query_classifies_the_statements():
    info = opteryx.analyze_query("CREATE SERVICE ACCOUNT ci")
    assert info["query_type"] == "CreateServiceAccount"
    assert info["is_ddl"] is True and info["is_read"] is False and info["tables"] == []
    info = opteryx.analyze_query("SHOW SERVICE ACCOUNTS")
    assert info["query_type"] == "ShowServiceAccounts"
    assert info["is_ddl"] is False and info["is_mutation"] is False


if __name__ == "__main__":  # pragma: no cover
    from tests import run_tests

    run_tests()
